
using Kommander.Data;
using Kommander.Time;

namespace Kommander.WAL;

/// <summary>
/// Write-Ahead Log abstraction for Raft log storage.
///
/// <para><b>Concurrency contract:</b></para>
/// <list type="bullet">
///   <item>All methods must be safe to call from multiple threads concurrently on the same instance.</item>
///   <item>Reads for a given partition must observe all writes that completed before the read began.</item>
///   <item><see cref="Write"/> is atomic per partition: either all logs in a single partition's batch are
///         persisted or none are. Cross-partition atomicity is adapter-specific (RocksDB provides a single
///         atomic write batch; SQLite commits per shard database).</item>
///   <item>Log ordering within a partition is determined by <see cref="RaftLog.Id"/>, not insertion order.
///         Adapters must return logs sorted by id ascending on all read paths.</item>
///   <item><see cref="GetCurrentTerm"/> returns the <see cref="RaftLog.Term"/> of the log entry with the
///         highest <see cref="RaftLog.Id"/> for the partition, not the global maximum term.</item>
///   <item><see cref="GetLastCheckpoint"/> returns -1 when no committed checkpoint exists.</item>
/// </list>
///
/// <para><b>Per-adapter thread-safety notes:</b></para>
/// <list type="bullet">
///   <item><b>RocksDbWAL</b>: Concurrent reads and writes are safe. RocksDB's internal locking serializes
///         write batches. Iterators and write batches are per-call and must not be shared across threads.</item>
///   <item><b>SqliteWAL</b>: Uses a per-partition exclusive <c>lock</c> that serializes all operations —
///         reads and writes — for that partition. <see cref="Microsoft.Data.Sqlite.SqliteConnection"/>
///         wraps a single <c>sqlite3*</c> handle and is not safe for concurrent command execution, so
///         concurrent reads on the same partition are not permitted. Cross-partition operations can
///         overlap freely because each partition has its own connection and lock.</item>
///   <item><b>InMemoryWAL</b>: Uses a single global <see cref="System.Threading.ReaderWriterLockSlim"/>. Suitable
///         for tests; does not persist checkpoints or removable log counts.</item>
/// </list>
/// </summary>
public interface IWAL : IDisposable
{
    /// <summary>
    /// Reads all logs for <paramref name="partitionId"/> starting from (and including) the last committed
    /// checkpoint. Returns logs sorted by id ascending.
    /// </summary>
    public List<RaftLog> ReadLogs(int partitionId);

    /// <summary>
    /// Reads up to <paramref name="maxEntries"/> logs for <paramref name="partitionId"/> with id ≥
    /// <paramref name="startLogIndex"/>, sorted ascending. The storage engine must stop reading after
    /// <paramref name="maxEntries"/> rows so that callers far behind the leader do not read the entire
    /// remaining tail only to discard most of it in memory.
    /// </summary>
    public List<RaftLog> ReadLogsRange(int partitionId, long startLogIndex, int maxEntries = int.MaxValue);

    /// <summary>
    /// Like <see cref="ReadLogsRange(int, long, int)"/> but additionally stops once adding the next
    /// entry would push the accumulated payload bytes (sum of <see cref="RaftLog.LogData"/> lengths)
    /// past <paramref name="maxBytes"/>. The result always contains at least one entry when one
    /// exists at or above <paramref name="startLogIndex"/>, so a single entry larger than the budget
    /// still ships and convergence never stalls on it.
    /// <para>
    /// This is the allocation bound for the leader-backfill read: an entry-count cap alone lets a
    /// large-payload workload materialize tens of megabytes per batch on the heartbeat path.
    /// </para>
    /// <para>The default implementation ignores <paramref name="maxBytes"/> and applies only the
    /// entry bound, which keeps external backends source-compatible; the built-in backends override
    /// it and enforce the budget during the scan, before payloads are materialized where the storage
    /// layout allows it.</para>
    /// </summary>
    public List<RaftLog> ReadLogsRange(int partitionId, long startLogIndex, int maxEntries, long maxBytes)
        => ReadLogsRange(partitionId, startLogIndex, maxEntries);

    /// <summary>
    /// Returns the <see cref="RaftLog.Term"/> of the single entry whose id equals
    /// <paramref name="logIndex"/>, or <c>-1</c> if no entry with that exact id exists.
    /// <para>
    /// This is the scalar term-lookup surface behind the follower Log Matching Property check and the
    /// leader backfill anchor. Unlike <see cref="ReadLogsRange"/> with a limit of 1, backends must not
    /// materialize the entry's payload or a full <see cref="RaftLog"/> merely to return one term — a
    /// point key/row lookup is expected. All entry types (Proposed, Committed, RolledBack, checkpoints)
    /// are considered, since the anchor entry may still be uncommitted.
    /// </para>
    /// <para>The default implementation delegates to <see cref="ReadLogsRange"/> (limit 1) with the exact
    /// same <c>id == logIndex ? term : -1</c> semantics, so non-durable adapters and test fakes need no
    /// override; the durable backends override it with a direct lookup.</para>
    /// </summary>
    public long GetTermAt(int partitionId, long logIndex)
    {
        List<RaftLog> entries = ReadLogsRange(partitionId, logIndex, 1);
        return entries.Count > 0 && entries[0].Id == logIndex ? entries[0].Term : -1;
    }

    /// <summary>
    /// Returns the <see cref="RaftLog.Term"/> and the <see cref="RaftLog.Time"/> of the single entry whose
    /// id equals <paramref name="logIndex"/>, or <c>(-1, HLCTimestamp.Zero)</c> if no entry with that exact
    /// id exists. Same lookup and the same "absent" semantics as <see cref="GetTermAt"/>, plus the HLC
    /// timestamp the entry was stamped with.
    /// <para>
    /// <b>Why restore needs the time.</b> A restore read narrowed by the application-durability floor
    /// starts ABOVE the floor entry, so the floor entry and everything below it are not read. Committed
    /// entry timestamps rise with the log index, so the floor entry carries the largest timestamp of the
    /// prefix the read skips. Its time is therefore the clock floor for that prefix. Without it, the
    /// restore could only merge the persisted HLC floor, which the write path keeps up to 10 s AHEAD of
    /// the newest entry, and every restart moved the node clock (and, through Raft messages, the whole
    /// cluster) up to 10 s ahead of real time. A clock that runs ahead ends HLC-measured application
    /// leases early.
    /// </para>
    /// <para>The default implementation delegates to <see cref="ReadLogsRange"/> (limit 1), like
    /// <see cref="GetTermAt"/>, so non-durable adapters and test fakes need no override; the durable
    /// backends override it with a point lookup that does not read the payload.</para>
    /// </summary>
    public (long Term, HLCTimestamp Time) GetTermAndTimeAt(int partitionId, long logIndex)
    {
        List<RaftLog> entries = ReadLogsRange(partitionId, logIndex, 1);
        return entries.Count > 0 && entries[0].Id == logIndex
            ? (entries[0].Term, entries[0].Time)
            : (-1, HLCTimestamp.Zero);
    }

    /// <summary>
    /// True when every synced <see cref="Write(List{ValueTuple{int, List{RaftLog}}}, bool)"/> of this
    /// store goes through one log and waits for one fsync at a time, whatever partitions it carries:
    /// two synced writes issued together do not run in parallel, the second waits for the first.
    ///
    /// <para><b>Why the scheduler asks.</b> On such a store a synced write started while another one
    /// is in progress gains nothing, and it fixes its content too early: the partitions of the write
    /// in progress come back a moment after it ends and then wait for a whole sync they could have
    /// shared. <see cref="IO.FairWalScheduler"/> therefore holds the next synced write of such a store
    /// until the one in progress ends and its partitions are back, when it has reason to expect them
    /// (<see cref="RaftConfiguration.WalGroupCommitReturnWindow"/>).</para>
    ///
    /// <para>False, the default, for a store that has no fsync to share
    /// (<see cref="InMemoryWAL"/>, test fakes) or that syncs partitions independently
    /// (<see cref="SqliteWAL"/>, one fsync per shard): holding a write there would only add latency.
    /// A timing hint and nothing else: it never changes what is written, synced or acknowledged.</para>
    /// </summary>
    public bool SerializesSyncedWrites => false;

    /// <summary>
    /// Persists <paramref name="logs"/>. Atomic per partition. Overwrites any existing entry with the same
    /// (partitionId, id) key.
    /// </summary>
    public RaftOperationStatus Write(List<(int, List<RaftLog>)> logs);

    /// <summary>
    /// Persists <paramref name="logs"/> like <see cref="Write(List{ValueTuple{int, List{RaftLog}}})"/>, but
    /// when <paramref name="sync"/> is <see langword="false"/> the batch is written <b>without forcing its
    /// own fsync</b>, so it rides the next durable (sync) write rather than paying a fsync of its own.
    /// <para>
    /// This is the storage primitive behind the single-fsync commit fast path
    /// (<see cref="RaftConfiguration.WalSingleFsyncCommit"/>): the per-entry <c>Committed</c> marker is
    /// written sync-off because the entry it commits is already quorum-durable from its propose fsync, so
    /// losing the marker on a crash is recoverable by reconstruction (it never loses acknowledged data).
    /// <c>CommittedCheckpoint</c> and any first-durability write (proposed entries, and a <c>Committed</c>
    /// row the node has never held — see <see cref="Data.WALWriteOperation.RequiresSync"/>) must still be
    /// written with <paramref name="sync"/> = <see langword="true"/>.
    /// </para>
    /// <para>The default implementation ignores <paramref name="sync"/> and delegates to the durable
    /// <see cref="Write(List{ValueTuple{int, List{RaftLog}}})"/>, which is correct for non-durable adapters
    /// (<see cref="InMemoryWAL"/>, test fakes) that never fsync. Durable backends override it.</para>
    /// </summary>
    public RaftOperationStatus Write(List<(int, List<RaftLog>)> logs, bool sync) => Write(logs);

    /// <summary>
    /// <see cref="Write(List{ValueTuple{int, List{RaftLog}}}, bool)"/> that also records, per partition
    /// and <b>atomically with the rows</b>, the <b>acknowledged-presence watermark</b>: the highest id
    /// the partition will have reported as contiguously, durably held once this batch has landed
    /// (<see cref="Data.WALWriteOperation.AcknowledgedPresence"/>, folded per partition by the
    /// scheduler in submission order). A batch may carry a watermark for a partition it stages no
    /// rows for (the scheduler's regression correction after a failed write).
    /// <para><b>Why it exists.</b> With <c>syncWrites</c> an acknowledged entry is fsynced, so a short
    /// record at the tail of the engine's log was never acknowledged. The watermark is the durable
    /// statement of what the node promised: a restore whose contiguous frontier falls below it has lost
    /// acknowledged entries and must not vote or lead until the leader has replicated past it
    /// (<see cref="Data.RaftPartitionStorageState.LostAcknowledgedEntries"/>). Written in the same
    /// batch as the rows it describes, it costs no fsync of its own.</para>
    /// <para><b>What it cannot see.</b> Because it lands in the same batch, and every column family of
    /// a RocksDB engine shares one log file, a log truncated <em>after</em> its fsync removes the
    /// watermark together with the rows it covers, and the surviving watermark always matches the
    /// surviving rows. That shape is detected by the backend's sync ledger instead
    /// (<see cref="GetLostSyncedWritesReason"/>); the watermark covers the shapes where the rows are
    /// removed but the metadata survives (a damaged or restored shard, the API-level fault injections).</para>
    /// <para>The value is <b>assigned</b>, not maximised: the scheduler folds operations in
    /// per-partition FIFO order and the Raft layer's presence frontier only ever moves down through
    /// a correction the backend must honour. Every path that removes rows must clamp the watermark
    /// to what survives (truncation, a truncating snapshot install, partition deletion), or the next
    /// restore reports a loss that never happened.</para>
    /// <para>The default ignores the watermark, which keeps external and non-durable backends
    /// source-compatible: their <see cref="GetAcknowledgedPresence"/> answers -1 and the check is
    /// inert. <see cref="RocksDbWAL"/> overrides all three members.</para>
    /// </summary>
    public RaftOperationStatus Write(List<(int, List<RaftLog>)> logs, bool sync, IReadOnlyDictionary<int, long>? acknowledgedPresence)
        => Write(logs, sync);

    /// <summary>
    /// The persisted acknowledged-presence watermark for <paramref name="partitionId"/> (see the
    /// three-argument <see cref="Write(List{ValueTuple{int, List{RaftLog}}}, bool, IReadOnlyDictionary{int, long})"/>),
    /// or -1 when none was recorded — a fresh partition, a backend that keeps none, or a WAL written
    /// before the watermark existed, all of which disable the lost-entries check for that restore.
    /// </summary>
    public long GetAcknowledgedPresence(int partitionId) => -1;

    /// <summary>
    /// Overwrites the acknowledged-presence watermark for <paramref name="partitionId"/> outside a
    /// row batch. Two callers: the restore that <em>accepts</em> a loss
    /// (<see cref="LostAcknowledgedEntriesPolicy.AcceptAndLog"/>) lowers it to what the disk holds so
    /// the next restart does not re-flag the same loss, and tests. Durable like any metadata write.
    /// Returns <see langword="false"/> when the backend rejected the write; the default succeeds
    /// without recording anything.
    /// </summary>
    public bool SetAcknowledgedPresence(int partitionId, long value) => true;

    /// <summary>
    /// Non-null once the backend has <b>fail-stopped</b>: it met a storage fault it must not try to
    /// recover from — a <c>Corruption</c> status (a damaged SST or log file) — and now refuses every
    /// write while still serving reads of intact data. The Raft layer polls this on its tick: a
    /// partition on a fail-stopped engine steps down if it leads and neither votes, campaigns nor
    /// acknowledges (<see cref="Data.RaftPartitionStorageState.EngineFailed"/>). The string is the
    /// engine's own message, which names the damaged file. Permanent for the process. Default null
    /// (never fail-stops), which is right for backends that have no such fault class.
    /// </summary>
    public string? GetFailStopReason() => null;

    /// <summary>
    /// Non-null while <paramref name="partitionId"/> has not reconciled a <b>lost-synced-writes</b>
    /// verdict: at its last open the backend found, from a record it keeps outside its log (the sync
    /// ledger of <see cref="RocksDbWAL"/>), that the log replayed short of writes it had fsynced — a
    /// log file truncated or lost after its fsync, which the engine opens as if the lost records had
    /// never existed. Every partition on the engine is suspect, because the lost tail may have held
    /// any partition's rows, watermark, term or vote; the string is the backend's reason, naming the
    /// sequences. The Raft layer quarantines the partition like a watermark loss
    /// (<see cref="Data.RaftPartitionStorageState.LostAcknowledgedEntries"/>) until a leader has
    /// reconciled its log, then calls <see cref="MarkLostSyncedWritesReconciled"/> so the next restart
    /// does not report the same event again. The verdict is persisted by the backend, so a crash
    /// before the reconciliation re-quarantines. Default null: the backend keeps no such record.
    /// </summary>
    public string? GetLostSyncedWritesReason(int partitionId) => null;

    /// <summary>
    /// Records, durably, that <paramref name="partitionId"/> reconciled the current lost-synced-writes
    /// verdict (see <see cref="GetLostSyncedWritesReason"/>). Returns <see langword="false"/> when the
    /// backend could not persist it; the caller keeps the quarantine and retries. Default succeeds.
    /// </summary>
    public bool MarkLostSyncedWritesReconciled(int partitionId) => true;

    /// <summary>Returns the largest log id persisted for <paramref name="partitionId"/>, or 0 if empty.</summary>
    public long GetMaxLog(int partitionId);

    /// <summary>
    /// Returns the <see cref="RaftLog.Term"/> of the log entry with the highest id for
    /// <paramref name="partitionId"/>, or 0 if no logs exist.
    /// </summary>
    public long GetCurrentTerm(int partitionId);

    /// <summary>
    /// Returns the last checkpoint, or -1 if there is none: the highest
    /// <see cref="RaftLogType.CommittedCheckpoint"/> whose whole prefix this store held as committed,
    /// rolled back or compacted when a checkpoint landed. The restore, the apply path and compaction
    /// trust it as a certificate for that prefix. So a checkpoint row can stand above it: one that
    /// landed over a missing id, or over a row still <see cref="RaftLogType.Proposed"/> here, certifies
    /// nothing until a later checkpoint finds the prefix resolved.
    /// </summary>
    public long GetLastCheckpoint(int partitionId);

    /// <summary>
    /// The partition's compaction floor: every id below it was removed by compaction (or is
    /// logically deleted), and no id at or above it was. 0 when nothing has been compacted, and 0
    /// from a backend that does not record its floor across a restart — the caller then learns
    /// nothing, never something wrong.
    /// <para>Compaction only ever runs below a durable checkpoint, so the floor certifies its whole
    /// prefix as committed and applied — the same certificate a checkpoint row carries, and one that
    /// survives the row: a crash can revert the checkpoint's commit marker inside the fsync window
    /// while the compaction that trusted it has already deleted every earlier checkpoint. A restore
    /// that reads only the rows then reconstructs a frontier of 0 for a log it holds through the
    /// floor, and its leader re-seeds it by snapshot for entries it never lacked.</para>
    /// </summary>
    public long GetCompactionFloor(int partitionId) => 0;

    /// <summary>
    /// Tells the store that every id through <paramref name="logIndex"/> is committed, whatever type
    /// its row has on disk. The last checkpoint may then rise over a <see cref="RaftLogType.Proposed"/>
    /// row at or below it, which it must not do otherwise.
    ///
    /// <para><b>Who calls it.</b> A restore that starts above the last checkpoint because the
    /// application reported a durable position there
    /// (<see cref="IApplicationDurabilityProvider"/>). A crash can take the commit marker of a row the
    /// application already holds, and the leader never sends that row again, so it stays
    /// <c>Proposed</c> for as long as the store keeps it. Without this call no later checkpoint could
    /// rise over it and compaction would stop.</para>
    ///
    /// <para>Kept in memory only: each restart asks the application again. A truncation lowers it,
    /// because a row written later at a truncated id is a new row. Default: ignored, for a store that
    /// does not read row types.</para>
    /// </summary>
    public void CertifyResolvedThrough(int partitionId, long logIndex) { }

    /// <summary>
    /// Checks the persisted last checkpoint against the rows below it, and lowers it when it covers a
    /// row that is still unresolved. Returns the last checkpoint that holds after the check. The
    /// restore calls it before it reads the log.
    ///
    /// <para><b>Why.</b> Earlier releases raised the last checkpoint over any present row, so a store
    /// they wrote can certify a <see cref="RaftLogType.Proposed"/> row as committed. A restart that
    /// trusts it skips the row for good. The check lowers the last checkpoint to the highest
    /// checkpoint row below the unresolved one, or to the end of the compacted prefix when none is
    /// left: the value the store would hold if it had never been raised. The leader then sends the
    /// row again.</para>
    ///
    /// <para>Two kinds of unresolved row are left alone: one at or below
    /// <paramref name="certifiedThrough"/> (the application already holds it), and one below an
    /// installed snapshot boundary (the snapshot covers it). A store that this release wrote from the
    /// start never needs the repair. Default: no check.</para>
    /// </summary>
    public long RepairLastCheckpoint(int partitionId, long certifiedThrough) => GetLastCheckpoint(partitionId);

    /// <summary>
    /// Returns the total number of persisted log rows for the partition.
    /// Unlike <see cref="ReadLogsRange"/>, this is not capped by a range limit.
    /// </summary>
    public int CountPersistedLogs(int partitionId);

    /// <summary>
    /// Returns the number of persisted log rows with id strictly below the partition's
    /// last committed checkpoint. Returns 0 when no checkpoint exists.
    /// </summary>
    public int CountRemovableLogs(int partitionId);

    public string? GetMetaData(string key);

    /// <summary>
    /// Persists one metadata key. Returns <see langword="false"/> when the backend could not persist it:
    /// a storage failure must surface as a status here and never as a native exception, because this
    /// primitive backs <see cref="PersistHardState"/> on the election path, where an escaping exception
    /// abandons the election attempt half-way (term bumped, no vote recorded, nothing sent).
    /// </summary>
    public bool SetMetaData(string key, string value);

    /// <summary>
    /// Persists per-partition Raft hard state — the current term and the endpoint this node last granted
    /// its vote to in that term. Stored via the metadata primitive under a per-partition key because the
    /// backend is shared across partitions.
    /// <para><b>Durability:</b> a durable backend must fsync this write before returning
    /// <see langword="true"/> (under its configured <c>syncWrites</c>): the caller sends the vote reply,
    /// or solicits votes for the new term, only after this returns, and a vote that reaches the candidate
    /// but not the disk lets the node grant a <em>second</em> candidate the same term after a power loss —
    /// two leaders in one term, and committed entries overwritten. Elections are rare, so one fsync per
    /// vote is cheap. <see cref="RocksDbWAL"/> writes it with its sync write options; the write used to
    /// ride the next log fsync, which is the gap this closes. With <c>syncWrites</c> off the whole log
    /// already accepts loss of the last unflushed writes, and so does the hard state. Both fields are
    /// written as ONE metadata value so a crash can never tear the term away from the vote. Default
    /// implementation works for every backend whose <see cref="SetMetaData"/> is durable; no backend
    /// override is required.</para>
    /// <para>Returns <see langword="false"/> when the write failed. The caller must then treat the term
    /// or vote as NOT durable: an election must not solicit votes on a term it could not record, and a
    /// vote must not be sent when the grant could not be recorded.</para>
    /// </summary>
    public bool PersistHardState(int partitionId, long currentTerm, string? votedFor)
        => SetMetaData(RaftHardStateCodec.Key(partitionId), RaftHardStateCodec.Encode(currentTerm, votedFor));

    /// <summary>
    /// Reads the persisted hard state for <paramref name="partitionId"/>. Returns <see langword="false"/>
    /// when none has been written yet (fresh node, or a legacy WAL predating hard state), in which case
    /// the caller falls back to inferring the term from the log tail. <paramref name="votedFor"/> is
    /// <see langword="null"/> when the persisted vote is empty (term adopted without a granted vote).
    /// </summary>
    public bool TryGetHardState(int partitionId, out long currentTerm, out string? votedFor)
        => RaftHardStateCodec.TryDecode(GetMetaData(RaftHardStateCodec.Key(partitionId)), out currentTerm, out votedFor);

    /// <summary>
    /// Persists the partition's durable HLC high-water mark: an upper bound (in HLC physical
    /// milliseconds) on every timestamp this partition has written to its log. Stored via the
    /// metadata primitive under a per-partition key. On restore the node merges this bound into its
    /// hybrid logical clock BEFORE it can mint new timestamps, so a restart after a clock
    /// correction can never mint a timestamp that predates entries the log already holds — even
    /// when compaction or a narrowed restore read removed the entries that carried the maximum
    /// timestamp. The writer persists the bound with slack ahead of the observed maximum, so this
    /// is written once per slack window, not per entry.
    /// <para>Durability rides the backend's fsync cadence like <see cref="PersistHardState"/>; the
    /// restore path additionally merges the maximum timestamp actually read back, so a lost tail
    /// write is covered by the entries themselves.</para>
    /// </summary>
    public bool PersistHlcFloor(int partitionId, long floorL) =>
        SetMetaData(HlcFloorKey(partitionId), floorL.ToString());

    /// <summary>
    /// Reads the persisted HLC high-water mark for <paramref name="partitionId"/>, or 0 when none
    /// has been written yet (fresh node, or a legacy WAL predating the floor).
    /// </summary>
    public long GetHlcFloor(int partitionId) =>
        long.TryParse(GetMetaData(HlcFloorKey(partitionId)), out long floorL) && floorL > 0 ? floorL : 0;

    /// <summary>
    /// Metadata key of the persisted HLC floor (<see cref="PersistHlcFloor"/>). Shared with the backends
    /// because <see cref="DeletePartitionWAL"/> must remove exactly the key the floor is stored under.
    /// </summary>
    internal static string HlcFloorKey(int partitionId) => $"raft_hlcfloor_p{partitionId}";

    /// <param name="compactNumberEntries">Maximum entries removed per internal delete batch.</param>
    /// <param name="maxTotalEntries">
    /// When set, removes up to this many entries in one storage transaction by issuing
    /// multiple internal batches of <paramref name="compactNumberEntries"/>. When <see langword="null"/>,
    /// only one batch is removed. A backend whose deletion is a single floor advance rather than
    /// row-at-a-time work (<see cref="RocksDbWAL"/>) treats the cap as a bound on the removed-count
    /// scan only and removes everything below <paramref name="lastCheckpoint"/> in one pass; the
    /// returned count is still exact.
    /// </param>
    public (RaftOperationStatus Status, int Removed) CompactLogsOlderThan(
        int partitionId,
        long lastCheckpoint,
        int compactNumberEntries,
        int? maxTotalEntries = null);

    /// <summary>
    /// Permanently removes all WAL entries for the given partition id.
    /// Safe to call multiple times (idempotent): calling on an already-deleted
    /// or non-existent partition returns <see cref="RaftOperationStatus.Success"/>.
    /// Must not touch any other partition's data.
    /// <para><b>The HLC floor goes with the entries.</b> The implementation must also remove the
    /// partition's persisted HLC floor (metadata key <c>raft_hlcfloor_p{partitionId}</c>, see
    /// <see cref="PersistHlcFloor"/>). The floor runs up to 10 s ahead of the newest entry, and a restore
    /// merges it into the node clock when the log does not hold the entry that wrote it. That covers a log
    /// that <em>lost</em> entries. After a reclaim the log is empty on purpose, so a floor left behind
    /// covers nothing: when the node hosts the partition again, it only moves the node clock, and through
    /// Raft messages every node's clock, ahead of real time, and HLC-measured application leases end
    /// early. No bound is lost: the node clock already covers everything this process observed, the
    /// partitions the node still holds restore their own bounds, and a replica that is added again merges
    /// the sender's clock before it writes an entry or installs a snapshot.</para>
    /// <para><b>The hard state stays.</b> The term and vote (<see cref="PersistHardState"/>) must survive:
    /// a node that hosts the partition again and forgot its vote could vote twice in one term.</para>
    /// </summary>
    RaftOperationStatus DeletePartitionWAL(int partitionId);

    /// <summary>
    /// Deletes all log entries for <paramref name="partitionId"/> whose id is strictly greater than
    /// <paramref name="afterLogId"/>. Called by the follower path after a successful append to discard
    /// any conflicting tail left over from a previous term's replication.
    /// Idempotent: no-op when no entries exist beyond <paramref name="afterLogId"/>.
    /// </summary>
    RaftOperationStatus TruncateLogsAfter(int partitionId, long afterLogId);

    /// <summary>
    /// Atomically deletes all log entries for <paramref name="partitionId"/> whose id is strictly
    /// greater than <paramref name="afterLogId"/> and returns the partition's max log id as observed
    /// <b>after</b> the deletion.
    /// <para>
    /// The delete and the max-log read are performed under a <b>single</b> acquisition of the backend's
    /// per-partition (or per-shard) write guard, so no concurrent write to the same partition can be
    /// interleaved between them. This is what makes the hole-repair frontier reported to the leader
    /// exact: a separate <c>TruncateLogsAfter</c> followed by <c>GetMaxLog</c> would expose a window in
    /// which a concurrent <c>FollowerAppend</c> (running on the WAL scheduler, a different thread pool
    /// from the read scheduler that drives repair) re-grows the tail and corrupts the reported max.
    /// </para>
    /// <para>Returns <c>(Success, 0)</c> when the partition has no entries after truncation.</para>
    /// </summary>
    (RaftOperationStatus Status, long MaxLogId) TruncateLogsAfterAndGetMax(int partitionId, long afterLogId);

    /// <summary>
    /// Deletes only the <b>unresolved</b> (<see cref="RaftLogType.Proposed"/> /
    /// <see cref="RaftLogType.ProposedCheckpoint"/>) log entries for <paramref name="partitionId"/> whose id
    /// is strictly greater than <paramref name="afterLogId"/>, leaving every resolved
    /// (Committed / RolledBack / their checkpoints) entry in place.
    /// <para>
    /// This is the follower-append tail cleanup and MUST NOT remove resolved entries. A blanket
    /// <see cref="TruncateLogsAfter"/> here is unsafe: the propose/commit broadcast ships entries
    /// unanchored (prevLogIndex=0) and out of order, so a low-max-id append can complete <em>after</em>
    /// higher committed entries have already landed. Deleting those committed entries loses
    /// quorum-acknowledged data, and — because the in-memory commit frontier advanced over them on
    /// enqueue and is never rolled back — leaves the follower reporting a committed frontier above a
    /// physical hole, which the leader reads as "caught up" and never backfills: a permanently divergent
    /// replica. Only genuinely conflicting tail is uncommitted, so restricting the delete to unresolved
    /// entries preserves the intended previous-term conflict cleanup while keeping resolved data (and the
    /// commit frontier, which only ever counts resolved ids) consistent with the durable log.
    /// </para>
    /// <para>Runs under the same per-partition write guard as <see cref="TruncateLogsAfter"/> and
    /// <see cref="Write(List{ValueTuple{int, List{RaftLog}}}, bool)"/>. Idempotent; a no-op when no
    /// unresolved entry exists beyond <paramref name="afterLogId"/>.</para>
    /// <para>The default delegates to the blanket <see cref="TruncateLogsAfter"/> for simple/test fakes
    /// that do not distinguish entry types; the production backends
    /// (<see cref="InMemoryWAL"/>, <see cref="SqliteWAL"/>, <see cref="RocksDbWAL"/>) override it to filter
    /// by type. A fake that never exercises the out-of-order committed-tail path is unaffected either way.</para>
    /// </summary>
    RaftOperationStatus TruncateProposedLogsAfter(int partitionId, long afterLogId)
        => TruncateLogsAfter(partitionId, afterLogId);

    /// <summary>
    /// Atomically installs a snapshot boundary for <paramref name="partitionId"/>: writes (upserts) a
    /// <see cref="RaftLogType.CommittedCheckpoint"/> entry at <paramref name="snapshotIndex"/> carrying
    /// <paramref name="lastIncludedTerm"/>, and — when the local entry at that index has a term that does
    /// <b>not</b> match <paramref name="lastIncludedTerm"/> (a conflicting entry, or none at all) —
    /// discards the entire suffix above the index. When the stored term already matches, the suffix above
    /// the boundary is <b>retained</b> (Raft log matching: a matching entry implies the suffix is
    /// consistent), and only the checkpoint marker is stamped at the boundary.
    /// <para>The retain-vs-truncate decision is derived <b>internally</b> from the stored term at
    /// <paramref name="snapshotIndex"/> so the read and the mutation are one atomic step — callers do not
    /// pass it. <paramref name="sync"/> selects the backend's durable fsync (<see langword="true"/>) or
    /// fast path (<see langword="false"/>); a snapshot boundary is normally installed with
    /// <c>sync: true</c>. Returns the operation status and whether the suffix was truncated.</para>
    /// <para>This <b>default implementation</b> is a non-atomic composition of <see cref="GetTermAt"/>,
    /// <see cref="TruncateLogsAfter"/> and <see cref="Write(List{ValueTuple{int, List{RaftLog}}}, bool)"/>
    /// intended for non-durable test fakes; the three durable backends override it with a single atomic
    /// transaction/batch honouring their <c>syncWrites</c> contract.</para>
    /// </summary>
    (RaftOperationStatus Status, bool SuffixTruncated) InstallSnapshotBoundary(
        int partitionId, long snapshotIndex, long lastIncludedTerm, bool sync)
    {
        long localTerm = GetTermAt(partitionId, snapshotIndex);
        bool suffixTruncated = false;

        if (localTerm != lastIncludedTerm)
        {
            RaftOperationStatus truncateStatus = TruncateLogsAfter(partitionId, snapshotIndex);
            if (truncateStatus != RaftOperationStatus.Success)
                return (truncateStatus, false);
            suffixTruncated = true;
        }

        RaftLog checkpoint = new()
        {
            Id = snapshotIndex,
            Term = lastIncludedTerm,
            Type = RaftLogType.CommittedCheckpoint,
        };

        RaftOperationStatus writeStatus = Write([(partitionId, [checkpoint])], sync);
        return (writeStatus, suffixTruncated);
    }
}