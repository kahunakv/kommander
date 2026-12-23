
using System.Buffers;
using System.Diagnostics;
using Kommander.Diagnostics;
using System.Runtime.CompilerServices;
using System.Runtime.InteropServices;
using System.Text;
using Google.Protobuf;
using Kommander.Data;
using Kommander.Logging;
using Kommander.Time;
using Kommander.WAL.Protos;
using RocksDbSharp;
using System.Collections.Concurrent;
using Microsoft.Extensions.Logging;

namespace Kommander.WAL;

/// <summary>
/// The RocksDbWAL class provides an implementation of a Write-Ahead Log (WAL) using RocksDB as the storage backend.
/// It supports functionality for reading, writing, compacting, and managing log metadata in a partitioned setup.
/// </summary>
public class RocksDbWAL : IWAL, IDisposable
{
    /// <summary>
    /// A static, reusable instance of <see cref="WriteOptions"/> configured to enable synchronous operations.
    /// This ensures data integrity by guaranteeing that write operations are fully persisted to disk
    /// before returning, at the potential cost of reduced write performance.
    /// </summary>
    private static readonly WriteOptions SynchronousWriteOptions = new WriteOptions().SetSync(true);

    private static readonly WriteOptions NonSynchronousWriteOptions = new WriteOptions().SetSync(false);

    /// <summary>
    /// Specifies the version of the format used for the RocksDb Write-Ahead Log (WAL) implementation.
    /// This constant is used to ensure compatibility by identifying the version of the metadata structure
    /// and log format maintained within the storage system.
    /// </summary>
    private const string FormatVersion = "2.0.0";

    /// <summary>
    /// Specifies the maximum number of shards supported by the Write-Ahead Log (WAL) implementation,
    /// representing the logical partitions used for segregating and managing log entries efficiently.
    ///
    /// Each shard represent a column family in RocksDB, allowing for concurrent access and
    /// concurrent compaction of the memtables in each shard.
    /// </summary>
    private const int MaxShards = 8;

    /// <summary>
    /// Specifies the fixed width, in bytes, used for encoding and storing
    /// unique identifiers within the Write-Ahead Log (WAL).
    /// This value is utilized to ensure consistent byte representation of IDs
    /// across various operations, such as reading, writing, and seeking log entries.
    ///
    /// This shouldn't be changed without a proper migration plan, as it would break the ordering of the logs.
    /// </summary>
    private const int IdWidth = 20;

    /// <summary>
    /// Specifies the fixed width, in bytes, used for encoding partition IDs into
    /// RocksDB keys. The width keeps all keys for a partition contiguous and
    /// lexicographically sorted by log ID within that partition.
    /// </summary>
    private const int PartitionIdWidth = 10;

    private const int LogKeyWidth = PartitionIdWidth + 1 + IdWidth;

    private const byte LogKeySeparator = (byte)':';

    private const byte PartitionUpperBoundSeparator = (byte)';';

    /// <summary>
    /// Represents a RocksDB instance used as the underlying storage engine
    /// for write-ahead logging (WAL). Provides efficient operations for
    /// persisting and retrieving logs with support for multiple column
    /// families and partitioning.
    ///
    /// <para>Not <c>readonly</c>: <see cref="ReopenEngine"/> replaces the instance when RocksDB latches
    /// a storage error it cannot clear on its own (see the engine-recovery region). Every access runs
    /// under the read side of <see cref="engineGuard"/>; the swap runs under its write side, which is
    /// what makes the replacement safe against in-flight iterators and writes.</para>
    /// </summary>
    private RocksDb db;

    /// <summary>
    /// Cached handle to the <c>metadata</c> column family. Resolved once at construction so the hot
    /// checkpoint-lookup / checkpoint-persist paths never re-resolve it per call. Re-resolved by
    /// <see cref="ReopenEngine"/>, because a handle belongs to the engine instance that issued it.
    /// </summary>
    private ColumnFamilyHandle metadataColumnFamily;

    private readonly string path;
    
    private readonly string revision;

    /// <summary>
    /// The options the engine was opened with, kept so that a recovery reopen uses exactly the
    /// configuration the constructor chose (shared block cache and write-buffer manager included).
    /// </summary>
    private readonly DbOptions dbOptions;

    /// <summary>Column-family descriptors the engine was opened with; see <see cref="dbOptions"/>.</summary>
    private readonly ColumnFamilies columnFamilies;

    /// <summary>The on-disk directory of this engine: <c>{path}/{revision}</c>.</summary>
    private readonly string enginePath;

    /// <summary>
    /// The sync ledger beside the engine (<see cref="RocksDbSyncLedger"/>): attests, outside the
    /// engine's own log, the highest sequence a synchronous write of this process completed. Opened
    /// with the engine, verified against it at every open and reopen, and written after every
    /// synchronous write once <see cref="syncLedgerReady"/> is set.
    /// </summary>
    private readonly RocksDbSyncLedger syncLedger;

    /// <summary>
    /// Watches every replay of the engine's log files and tells the sync-ledger check how far the
    /// replay was unbroken. See <see cref="RocksDbReplayWitness"/>. It is part of
    /// <see cref="dbOptions"/>, so it lives until the engine is closed for the last time.
    /// </summary>
    private readonly RocksDbReplayWitness replayWitness;

    /// <summary>
    /// True when this engine writes over obsolete log files in place of new ones, and therefore opened
    /// with point-in-time recovery. See <see cref="RocksDbWalTuning.RecycledLogFiles"/>.
    /// </summary>
    internal bool ReusesLogFiles { get; }

    /// <summary>
    /// False until the constructor has bound the ledger to the engine (adopted or initialised it).
    /// The synchronous writes the constructor itself issues (format version, identity) are covered
    /// by the binding, which attests the whole replayed sequence.
    /// </summary>
    private volatile bool syncLedgerReady;

    /// <summary>
    /// Metadata key holding this engine directory's identity: a GUID written once, at the first open
    /// that found none. The sync ledger records it, so a ledger copied from another directory is
    /// recognised and reset instead of believed.
    /// </summary>
    private const string EngineIdentityKey = "raft_engine_identity";

    /// <summary>
    /// The hard-state ledger beside the engine (<see cref="RocksDbHardStateLedger"/>): the last term
    /// and vote per partition, appended after every <see cref="PersistHardState"/> and merged back
    /// into the engine at open where it is ahead — the vote a truncated log forgot.
    /// </summary>
    private readonly RocksDbHardStateLedger hardStateLedger;

    /// <summary>
    /// Metadata key of the persisted lost-synced-writes verdict: "<c>id\nreason</c>". Written when the
    /// sync ledger is found ahead of the engine at open, and never removed: each partition records the
    /// id it reconciled under <see cref="ReconciledKey"/>, so a restart before the reconciliation
    /// re-quarantines and a later event (a higher id) quarantines again.
    /// </summary>
    private const string LostSyncedWritesKey = "raft_lost_synced_writes";

    /// <summary>The id of the current lost-synced-writes verdict, or -1 when the engine never reached one. Cached from <see cref="LostSyncedWritesKey"/>.</summary>
    private long lostSyncedWritesVerdict = -1;

    /// <summary>The reason text of the current verdict; see <see cref="lostSyncedWritesVerdict"/>.</summary>
    private string? lostSyncedWritesReason;
    
    private readonly ConcurrentDictionary<int, Lazy<ColumnFamilyHandle>> families = new();

    /// <summary>
    /// Guards the compound read-modify-write operations against appends. The truncate/boundary ops
    /// (<c>TruncateLogsAfter</c>, <c>TruncateProposedLogsAfter</c>, <c>InstallSnapshotBoundary</c>)
    /// enumerate suffix keys and then delete them in a later batch — an append landing between the scan
    /// and the batch would survive the truncation. Those ops run on the read scheduler while appends run
    /// on the WAL write scheduler, so they are NOT otherwise mutually excluded.
    ///
    /// <para>A reader/writer lock rather than a mutex so that plain appends (the hot path) hold only the
    /// READ lock and may overlap: RocksDB is internally thread-safe per operation and its WriteThread
    /// coalesces concurrent synced writes into one write group with a single fsync — a mutex here would
    /// serialize the fsyncs and defeat group commit across scheduler workers. The scan+delete ops take the
    /// WRITE lock, preserving the original exclusion. Appends that carry a <c>CommittedCheckpoint</c> also
    /// take the WRITE lock: they read-modify-write the persisted last-checkpoint metadata
    /// (<c>GetLastCheckpointFromMeta</c> + <c>Math.Max</c> staged into the batch), and two overlapping
    /// same-partition checkpoint writers could otherwise regress the recorded id if their <c>db.Write</c>
    /// calls complete out of order. Checkpoints are rare (once per checkpoint interval), so the hot append
    /// path keeps full concurrency, as long as the exclusive hold stays short: it must never grow with the
    /// number of rows since the last checkpoint (see <see cref="WalkCheckpointPrefix"/>).</para>
    /// </summary>
    private readonly ReaderWriterLockSlim writeGuard = new(LockRecursionPolicy.NoRecursion);

    // ── Persisted compaction floor (logical deletion of the compacted prefix) ────────────────────
    //
    // Field finding (2026-09-10 write probes and tuning experiments): after the commit
    // frontier removed the second full-payload write, the Raft log still paid one full compaction
    // rewrite per flushed byte, and no memtable/L0 sizing changed it. The cause is the range
    // tombstone itself. A tombstone written by the compaction pass covers keys that live in OLDER
    // files, so every L0 file's key range starts below its own first entry and overlaps every other
    // file of the partition. RocksDB then cannot trivially move L0 files into the base level (it
    // must merge), each L0→base compaction reads and rewrites the whole live window, and
    // DeleteFilesInRange — which only drops files that lie ENTIRELY below its bound — never
    // qualifies an L0 file, because each one straddles the floor. Under a starved shared
    // WriteBufferManager (every production flush was "Write Buffer Manager"-forced at ~6 MB) the
    // entries also flushed long before their tombstone arrived, so almost nothing died in memory.
    //
    // The layout here removes the cross-file tombstone. Compaction persists a per-partition
    // COMPACTION FLOOR (metadata key raft_compaction_floor_p{id}): every row with id < floor is
    // logically deleted, and every read path clamps at it. Physical reclamation is whole-file:
    // with no cross-file tombstones, an append-only partition produces strictly non-overlapping
    // SST files, RocksDB moves them from L0 to the base level as a metadata-only trivial move, and
    // the floor-anchored DeleteFilesInRange drops each file once the floor passes its largest key.
    // No log row is ever rewritten by compaction. The pass still writes a range tombstone, but
    // CONFINED to the span of the active memtable (see ConfinedTombstoneStart): entries that die
    // while still in memory are dropped at flush and never reach disk, and because the tombstone
    // starts at or above the memtable's own first entry it never widens the flushed file's key
    // range below its first row, so the non-overlap property (and the trivial move) is preserved.
    //
    // Rules that keep the logical floor exact:
    //  * Only CompactLogsOlderThan raises it, and only to a value <= its lastCheckpoint argument, so
    //    the checkpoint row (and everything above) stays visible. It is persisted in the same batch
    //    as the confined tombstone, BEFORE DeleteFilesInRange runs, so a crash between the two
    //    leaves files that the next pass drops again — never a file dropped ahead of its floor.
    //  * TruncateLogsAfter clamps it to afterLogId + 1 and InstallSnapshotBoundary to the boundary
    //    index, so a row later written at a truncated id can never sit below the floor and read as
    //    absent. DeletePartitionWAL deletes the key; ReopenEngine clears the cache.
    //  * A CF shared by several partitions (partition ids congruent modulo MaxShards) cannot use
    //    whole-file drops for one partition's dead prefix — the files hold the other partitions'
    //    live rows — so the pass writes the full-range tombstone there, exactly as before.
    //  * An older binary ignores the key and reads the dead-but-present rows as ordinary log rows.
    //    They are genuine, applied entries below a durable checkpoint, so that is merely retention,
    //    not corruption; its own compaction pass tombstones them normally. No format bump.

    /// <summary>Cache for <see cref="CompactionFloorKey"/>; key bytes are immutable once built.</summary>
    private readonly ConcurrentDictionary<int, byte[]> compactionFloorKeys = new();

    /// <summary>
    /// In-memory copy of the persisted compaction floor per partition (0 = nothing compacted).
    /// Raised only after the advancing batch was applied; lowered exactly under the exclusive
    /// write guard by the truncation paths; cleared by <see cref="ReopenEngine"/>.
    /// </summary>
    private readonly ConcurrentDictionary<int, long> compactionFloorCache = new();

    /// <summary>
    /// Shard-row bytes written since the metadata column family was last flushed by
    /// <see cref="NoteShardBytesWritten"/>; compared against <see cref="metadataFlushEveryBytes"/>.
    /// </summary>
    private long shardBytesSinceMetadataFlush;

    /// <summary>
    /// Shard-row bytes after which the metadata CF is flushed so RocksDB can release its
    /// write-ahead log files. The metadata CF receives one tiny put per Raft batch (the commit
    /// frontier) and one per compaction pass (the floor) and never fills its memtable on its own,
    /// yet a write-ahead log stays alive until EVERY column family with data in it has flushed —
    /// so without this the metadata memtable pinned every log since its last flush (measured:
    /// 454 MB of <c>.log</c> for 3 MB of SST after 150 s locally; 2.5–3.5 GB per node against
    /// 0.2–0.9 GB live in the k175 probes), growing the on-disk log and restart replay without
    /// bound. One shard flush unit (<c>ShardWriteBufferSizeBytes × ShardMinWriteBufferNumberToMerge</c>)
    /// keeps the alive logs at about two units. The flush is asynchronous (a memtable switch plus
    /// a background job writing a few-KB SST) and touches no shard memtable.
    ///
    /// <para>This cadence is the proactive half; the hard bound is RocksDB's
    /// <c>max_total_wal_size</c>, set from <see cref="RocksDbWalTuning.MaxTotalWalSizeFlushUnits"/>
    /// in the same unit. A shard CF that only ever sees a trickle (the meta-partition's shard on a
    /// one-partition cluster) pins logs exactly the way the metadata CF did, and no per-CF cadence
    /// here can tell a trickle shard from a busy one that just flushed; the cap can, because
    /// RocksDB flushes only the families holding the oldest alive log. See
    /// <see cref="GetAliveWriteAheadLogBytes"/> for the gauge that watches the result.</para>
    /// </summary>
    private readonly long metadataFlushEveryBytes;

    /// <summary>
    /// Headroom subtracted from the active-memtable span when confining a compaction tombstone.
    /// <c>rocksdb.num-entries-active-mem-table</c> counts every memtable insertion, including the
    /// tombstones and point deletes this WAL writes, so the span it implies can reach a few ids
    /// below the memtable's first row; starting the tombstone this many ids higher keeps it from
    /// covering a key that lives in an already-flushed file (which would make the next flushed
    /// file overlap that file and cost one real compaction). Entries left uncovered by the margin
    /// simply flush and are reclaimed by the whole-file drop instead.
    /// </summary>
    private const long ConfinedTombstoneMargin = 64;

    /// <summary>
    /// Test-only hook fired inside <see cref="InstallSnapshotBoundary"/> after the suffix scan and while
    /// <see cref="writeGuard"/> is held, immediately before the batch write. Lets a concurrency test prove a
    /// racing append is excluded by the guard. Null (no-op) in production.
    /// </summary>
    internal Action? OnAfterBoundaryScanForTesting;

    /// <summary>
    /// Test-only hook fired at the start of every commit-frontier advance attempt, with the partition
    /// and the marker id, after the advance read the frontier and while it holds the partition's
    /// <see cref="commitFrontierLocks"/> entry. Lets a concurrency test hold one advance while another
    /// commit of the same partition, or a partition delete, races it. Null (no-op) in production.
    /// </summary>
    internal Action<int, long>? OnCommitFrontierAdvanceForTesting;

    /// <summary>
    /// Test-only hook fired after the engine applied a batch and before the sync ledger attests it. A
    /// throw from it models a ledger that fails: the rows are on disk and the write reports a failure.
    /// Null (no-op) in production.
    /// </summary>
    internal Action? OnBatchLandedForTesting;

    private readonly ILogger<IRaft> logger;

    private readonly WriteOptions writeOptions;

    private readonly bool syncWrites;

    private readonly IMonotonicTickSource tickSource;

    internal bool SyncWritesEnabled => syncWrites;

    /// <inheritdoc/>
    /// <remarks>
    /// Every column family shares the engine's one log, and the engine's write thread runs one write
    /// group at a time: a synced write issued while another is in progress waits for that fsync and
    /// then pays its own. With <c>syncWrites</c> off no write waits for an fsync, so there is nothing
    /// to share and the answer is false.
    /// </remarks>
    public bool SerializesSyncedWrites => syncWrites;

    /// <summary>For tests: number of <c>db.Write</c> calls issued by the last compaction call.</summary>
    internal int LastCompactionWriteCount { get; private set; }

    /// <summary>
    /// For tests: number of <c>Committed</c> markers this instance absorbed into the persisted
    /// commit frontier instead of rewriting the full entry. Incremented only after the absorbing
    /// batch was applied, so the count never runs ahead of durable state.
    /// </summary>
    internal long CommitMarkersAbsorbed { get; private set; }

    private long markerHeadersPrefetched;

    /// <summary>
    /// For tests: number of marker-target row headers this instance read through the batched
    /// MultiGet prefetch of the group-commit path (see <see cref="PrefetchMarkerHeaders"/>). Lets a
    /// test prove that the batched path ran, not only that the frontier decisions came out right.
    /// </summary>
    internal long MarkerHeadersPrefetched => Interlocked.Read(ref markerHeadersPrefetched);

    private long checkpointIdsLookedUp;

    /// <summary>
    /// For tests: number of ids that the prefix check of a checkpoint looked up in the log. The check
    /// holds the exclusive side of <see cref="writeGuard"/>, so this count is what every other append
    /// waits for, and unlike a duration it is the same on every machine.
    /// </summary>
    internal long CheckpointIdsLookedUp => Interlocked.Read(ref checkpointIdsLookedUp);

    /// <summary>
    /// Opens a RocksDB WAL at <paramref name="path"/>/<paramref name="revision"/>.
    ///
    /// <para>
    /// When <paramref name="sharedResources"/> is non-null, the block cache and WriteBufferManager it
    /// carries are applied to this database before <c>RocksDb.Open</c> — the block cache to every column
    /// family, the WBM to the <see cref="DbOptions"/> — so this WAL shares a unified memory budget with
    /// any other database that received the same bundle. The bundle is <em>borrowed</em>: this constructor
    /// does not take ownership and must not dispose it; the caller owns the bundle's lifetime.
    /// </para>
    ///
    /// <para>
    /// When <paramref name="sharedResources"/> is null, behavior is byte-for-byte identical to the
    /// no-arg default: no block cache is configured and RocksDB's built-in defaults apply.
    /// </para>
    ///
    /// <para>
    /// <paramref name="tuning"/> sizes the shard column families (see <see cref="RocksDbWalTuning"/>);
    /// null applies <see cref="RocksDbWalTuning.Default"/>. Throws
    /// <see cref="ArgumentOutOfRangeException"/> when the tuning violates the stall-lock guard
    /// (<c>ShardMaxWriteBufferNumber &lt;= ShardMinWriteBufferNumberToMerge</c>) — that
    /// configuration write-stalls on every memtable rotation, which is worse than any sizing it
    /// could buy.
    /// </para>
    /// </summary>
    public RocksDbWAL(
        string path,
        string revision,
        ILogger<IRaft> logger,
        bool syncWrites = true,
        RocksDbSharedResources? sharedResources = null,
        IMonotonicTickSource? tickSource = null,
        RocksDbWalTuning? tuning = null)
    {
        // Validated before the path is composed below: the revision is a single directory name under
        // the WAL path, and a separator or relative segment would silently open the database
        // somewhere else entirely.
        WalStoragePaths.ValidateRevision(revision, nameof(revision));

        tuning ??= RocksDbWalTuning.Default;
        if (tuning.ShardMaxWriteBufferNumber <= tuning.ShardMinWriteBufferNumberToMerge)
            throw new ArgumentOutOfRangeException(nameof(tuning),
                $"ShardMaxWriteBufferNumber ({tuning.ShardMaxWriteBufferNumber}) must exceed " +
                $"ShardMinWriteBufferNumberToMerge ({tuning.ShardMinWriteBufferNumberToMerge}); " +
                "a flush waits for the merge quorum, so the writer needs one memtable above it.");
        if (tuning.MaxTotalWalSizeFlushUnits < 0)
            throw new ArgumentOutOfRangeException(nameof(tuning),
                $"MaxTotalWalSizeFlushUnits ({tuning.MaxTotalWalSizeFlushUnits}) must be 0 (RocksDB default) or a positive number of flush units.");
        if (tuning.RecycledLogFiles < 0)
            throw new ArgumentOutOfRangeException(nameof(tuning),
                $"RecycledLogFiles ({tuning.RecycledLogFiles}) must be 0 (no reuse of log files) or a positive number of files.");

        this.path = path;
        this.revision = revision;
        this.logger = logger;
        this.syncWrites = syncWrites;
        this.metadataFlushEveryBytes = Math.Max(1, tuning.ShardWriteBufferSizeBytes * tuning.ShardMinWriteBufferNumberToMerge);
        this.writeOptions = syncWrites ? SynchronousWriteOptions : NonSynchronousWriteOptions;
        this.tickSource = tickSource ?? SystemMonotonicTickSource.Instance;

        string completePath = $"{path}/{revision}";
        ReusesLogFiles = CanReuseLogFiles(completePath, tuning);

        DbOptions dbOptions = new DbOptions()
            .SetCreateIfMissing(true)
            .SetCreateMissingColumnFamilies(true)
            .SetAllowConcurrentMemtableWrite(true)
            // A torn record at the tail of the RocksDB log is the normal residue of an unclean
            // shutdown: the process died between the write syscall and its completion, so the last
            // record is short. Recovery.AbsoluteConsistency refuses to open on it, which turns a
            // single SIGKILL into a permanently unopenable data directory — the node crash-loops,
            // stays a voter that never returns, and the next fault takes the cluster below quorum.
            //
            // TolerateCorruptedTailRecords drops that record and opens. (RocksDB's own default is
            // kPointInTimeRecovery, which also stops at a torn tail but reports a truncated header as
            // a corruption that higher layers then have to prove harmless; this mode is the one whose
            // tolerance matches exactly what a crash can leave.) Dropping the record loses nothing
            // that was promised: with syncWrites the fsync completes before the caller is
            // acknowledged, so a record that is short was never acknowledged. Restore then rebuilds
            // commitIndex from the contiguous committed prefix and the leader re-supplies the rest —
            // the input this mode hands it is exactly what that path expects. With syncWrites off
            // there is no such guarantee, but that configuration already accepts the loss of writes
            // the operating system had not flushed, and a WAL that cannot open at all is the worse
            // outcome there too.
            //
            // The reuse of log files needs the other mode, PointInTime. A reused file has old records
            // after its last new one, and TolerateCorruptedTailRecords cannot tell them from damage, so
            // RocksDB turns the reuse off under it. PointInTime stops the replay at the first record it
            // cannot read, wherever that record is, and opens. So with reuse, a damaged record in the
            // live log no longer fails the open: the sync ledger sees that the replay ended below the
            // attested sequence, and quarantines every partition on the engine. If a table file already
            // holds rows from after the damage, RocksDB refuses the open in this mode too.
            //
            // RocksDB has one open defect with reuse (its disabled test RecycleMultipleWalsCrash): after
            // a crash, the replay drops a later log if the sequence numbers have a gap between two
            // logs. Only file ingestion makes such a gap, so this WAL must never ingest a file.
            //
            // What follows describes TolerateCorruptedTailRecords, the mode without reuse.
            // This is not a blanket "ignore corruption". What the mode tolerates is a TRUNCATED tail:
            // a record header or body cut short by the end of the file. A checksum mismatch — a bit
            // flip, a shuffled block — anywhere in the file, the last record included, is reported as
            // corruption and the open fails in this mode too (log_reader.cc reports kBadRecordChecksum
            // unconditionally for non-recycled logs; Recovery.SkipAnyCorruptedRecords is the mode that
            // would swallow it, and it is not used here). The one case the mode cannot tell from a torn
            // write is a file truncated AFTER its fsync: the engine opens short and the node would
            // believe its shorter log. Nothing inside that log can expose it — the acknowledged-presence
            // watermark and the hard state share the log with the rows and are cut with them — so the
            // sync ledger beside the engine (RocksDbSyncLedger) attests the last synced sequence from
            // outside the log, and an open whose replay stops below it quarantines every partition on the engine.
            .SetWalRecoveryMode(ReusesLogFiles ? Recovery.PointInTime : Recovery.TolerateCorruptedTailRecords)
            .SetRecycleLogFileNum(ReusesLogFiles ? (ulong)tuning.RecycledLogFiles : 0);

        // Record the number and synced size of every closed write-ahead log in the MANIFEST and verify
        // them at open: a log file that is missing, or shorter than the size it was synced at, fails the
        // open with a Corruption status instead of replaying short and silently losing the rows it held.
        // Only CLOSED logs are tracked (RocksDB does not record the live log's synced size, for
        // performance), so the active log's tail is covered by the sync ledger (RocksDbSyncLedger),
        // not by this. Enabling it on an existing directory is safe: tracking starts with the
        // next log the engine closes, and untracked logs are simply not verified.
        //
        // The check also holds for a reused file. The MANIFEST records the bytes that the engine wrote
        // to this log, not the size of the file, and the check fails only a file shorter than that. A
        // file that is longer, because it still has old records at its end, passes.
        Native.Instance.rocksdb_options_set_track_and_verify_wals_in_manifest(dbOptions.Handle, 1);

        // One MANIFEST record for each older log, not one for each synced write. A full memtable starts
        // a new log, and the older log stays open until its rows are in an SST. With a merge quorum of
        // two that is one whole memtable later. Every synced write syncs all the logs in the engine's
        // sync list, and records each older one in the MANIFEST with an fsync of its own. By default the
        // engine removes an older log from that list only after something closed the file, and a synced
        // write does not close it. The same record then went out with every synced write: three fsyncs
        // in place of two for about half of all log bytes, and a Raft round 1.7 times as long.
        //
        // With this option the engine removes an older log when its recorded size is its full size. The
        // first synced write after the new log starts does that. The protection above does not change,
        // because the record is the same and the older log gets no more rows.
        //
        // The other effect of the option is that a RocksDB checkpoint can link a log that is still open
        // for write, which some file systems do not support. This WAL takes no RocksDB checkpoint.
        // RocksDB marks the option as deprecated. If a later version removes it, the binding call below
        // does not compile, and TestRocksDbClosedLogTracking shows if the replacement is correct.
        Native.Instance.rocksdb_options_set_background_close_inactive_wals(dbOptions.Handle, 1);

        // Bound on the alive write-ahead logs. Without it a column family that never fills its
        // memtable (a trickle shard) pins every log written after its first unflushed row until
        // the process exits — see RocksDbWalTuning.MaxTotalWalSizeFlushUnits for the measurement
        // and the sizing rule. RocksDB reacts to the cap by flushing only the families whose
        // unflushed data reaches the oldest alive log, so at two or more flush units a single
        // busy shard keeps its own flush cadence and only the pinning families are flushed.
        if (tuning.MaxTotalWalSizeFlushUnits > 0)
        {
            long cap = checked(metadataFlushEveryBytes * tuning.MaxTotalWalSizeFlushUnits);
            dbOptions.SetMaxTotalWalSize((ulong)cap);
        }

        // When sharing resources, apply the WBM to the DbOptions before opening. The block cache is
        // applied per-CF below. Both must be set before RocksDb.Open — they cannot be changed afterward.
        if (sharedResources is not null)
            Native.Instance.rocksdb_options_set_write_buffer_manager(
                dbOptions.Handle, sharedResources.WriteBufferManagerHandle);

        // One shared BlockBasedTableOptions referencing the shared block cache, applied to every CF so
        // none are excluded from the shared budget. When sharedResources is null, CFs keep defaults.
        //
        // Write-buffer sizing when sharing: this WAL has ~10 CFs. With the WBM bounding total memtable
        // memory across all sharing databases, per-CF write_buffer_size × max_write_buffer_number × CF
        // count should be a modest fraction of memtableBudgetBytes to leave headroom for the host DB.
        // The default tuning (64 MB write_buffer_size, 4 max_write_buffer_number on the 8 shard CFs;
        // RocksDB defaults elsewhere) gives ~2.3 GB across 10 CFs on paper — far above any typical WBM
        // budget, but only actively-written CFs materialize memtables (typically 1–2 shards) and an
        // over-budget WBM flushes early, which degrades the flush-unit sizing back toward the old
        // behavior instead of growing memory. Hosts sharing a WBM should size the budget (or pass a
        // smaller RocksDbWalTuning), or accept frequent cross-CF/cross-DB flush coupling.
        // Index and filter blocks are charged to the shared cache rather than pinned in the table
        // readers. RocksDB's default (cache_index_and_filter_blocks = false) keeps them outside every
        // budget, resident per open SST, so they grow with the engine's live SST bytes and no cache
        // size bounds them: measured at ~8.9% of live SST bytes on this WAL's shape (3.0 MB of table
        // readers per 33.5 MB of SST), which at soak scale is gigabytes. CamusDB's fault soaks
        // lost two nodes to container OOM with ~3 GB of native memory per node that a 768 MiB shared
        // budget did not touch; this is the allocation that was missing from the budget.
        //
        // Only on the shared path, deliberately. A host that injects RocksDbSharedResources has sized
        // a budget and wants everything charged against it. With no shared resources the CFs keep
        // RocksDB's defaults, including its small default block cache, and charging index/filter blocks
        // into that would thrash rather than bound anything.
        //
        // L0's blocks are pinned inside the cache so the level consulted on every lookup cannot be
        // evicted out from under the read path — the same pairing Kahuna's KV backend uses.
        BlockBasedTableOptions? sharedBbto = sharedResources is not null
            ? new BlockBasedTableOptions()
                .SetBlockCache(sharedResources.BlockCache)
                .SetCacheIndexAndFilterBlocks(true)
                .SetPinL0FilterAndIndexBlocksInCache(true)
            : null;

        // More compaction/flush workers than the RocksDB default of 2: with ten column families on
        // a multi-core host, two background jobs cannot drain L0 under sustained log append, and
        // the resulting l0-file-count slowdowns land directly in the Raft quorum path (measured as
        // "Stalling writes because we have 20 level-0 files" on all three nodes of the 2026-09-09
        // write probe). Threads are lazy in RocksDB, so an idle deployment pays nothing.
        Native.Instance.rocksdb_options_set_max_background_jobs(
            dbOptions.Handle, Math.Clamp(Environment.ProcessorCount / 2, 2, 8));

        ColumnFamilies columnFamilies = new()
        {
            { "default", ApplyCfOptions(new(), sharedBbto) },
            { "metadata", ApplyCfOptions(new(), sharedBbto) }
        };

        for (int i = 0; i < MaxShards; i++)
            columnFamilies.Add("shard" + i, ApplyShardCfOptions(new(), sharedBbto, tuning));

        bool firstTime = !Directory.Exists(completePath);

        // Created here, restricted to the owning user, rather than left to RocksDb.Open: the engine
        // creates and rotates many files inside this directory, so restricting the directory itself
        // is what actually covers the replicated state at rest. Must run before Open, and the
        // firstTime probe above must run before this, since creating the directory would answer it.
        WalStoragePaths.EnsureDirectory(completePath);

        this.dbOptions = dbOptions;
        this.columnFamilies = columnFamilies;
        enginePath = completePath;
        replayWitness = new RocksDbReplayWitness(dbOptions);

        try
        {
            replayWitness.BeginOpen(completePath);
            db = RocksDb.Open(dbOptions, completePath, columnFamilies);
        }
        catch (Exception ex)
        {
            replayWitness.Dispose();

            if (!IsCorruption(ex))
                throw;

            // The open found damage the engine's own checks catch — a block checksum that does not
            // match, an SST shorter than the MANIFEST recorded, a closed write-ahead log that is
            // missing or short. Nothing here may be repaired in place: the node refuses to start on
            // partial data, and the message names the file so the operator can move the directory
            // aside and let the node rebuild from its peers. One Critical line, then the exception the
            // host already treats as a failed start.
            KommanderMetrics.RecordWalEngineFailStop();
            logger.LogCritRocksDbWalOpenCorruption(completePath, ex.Message);
            throw;
        }

        metadataColumnFamily = db.GetColumnFamily("metadata");

        WarnIfSharedBudgetStarvesFlushUnit(sharedResources, tuning);

        RocksDbSyncLedger.ReadStatus ledgerStatus;
        RocksDbSyncLedger.Record ledgerRecord;
        RocksDbSyncLedger openedSyncLedger;
        RocksDbHardStateLedger openedHardStateLedger;
        try
        {
            openedSyncLedger = RocksDbSyncLedger.Open(completePath, out ledgerStatus, out ledgerRecord);
        }
        catch
        {
            db.Dispose();
            replayWitness.Dispose();
            throw;
        }

        try
        {
            openedHardStateLedger = RocksDbHardStateLedger.Open(completePath);
        }
        catch
        {
            openedSyncLedger.Dispose();
            db.Dispose();
            replayWitness.Dispose();
            throw;
        }

        syncLedger = openedSyncLedger;
        hardStateLedger = openedHardStateLedger;

        try
        {
            // How far the engine replayed an unbroken log, read before any write of this open: the
            // sync ledger is compared with exactly this.
            long replayed = replayWitness.ReplayedThrough((long)db.GetLatestSequenceNumber());

            string? currentVersion = firstTime ? null : GetMetaData("version");

            // The ledger proves the directory was initialised, so a missing format version means the
            // live log was emptied or lost after its records were synced — not an older layout.
            bool directoryErased = !firstTime && currentVersion is null && ledgerStatus == RocksDbSyncLedger.ReadStatus.Valid;

            if (!firstTime && !directoryErased && !string.Equals(currentVersion, FormatVersion, StringComparison.Ordinal))
            {
                throw new InvalidOperationException(
                    $"RocksDB WAL format version '{currentVersion ?? "<missing>"}' is not compatible with '{FormatVersion}'. " +
                    "Create a fresh WAL directory or migrate the existing data before opening it."
                );
            }

            if (firstTime || directoryErased)
                SetMetaData("version", FormatVersion);

            LoadLostSyncedWritesVerdict();
            RestoreHardStateFromLedger();
            BindSyncLedger(ledgerStatus, in ledgerRecord, replayed, directoryErased);
        }
        catch
        {
            hardStateLedger.Dispose();
            syncLedger.Dispose();
            db.Dispose();
            replayWitness.Dispose();
            throw;
        }

        // Registered (weakly) for the raft.wal.delayed_write_rate / raft.wal.write_stalled gauges,
        // so an engine-level write stall in the Raft path is visible in ordinary node telemetry
        // rather than only inside the RocksDB LOG file.
        //
        // Must stay the last statement. Every catch above disposes the engine without marking it
        // closed, and the registry keeps the abandoned instance reachable until the next garbage
        // collection: registered any earlier, a metrics read in that window calls into the freed
        // native handle and the process dies with SIGSEGV.
        KommanderMetrics.RegisterWalEngine(this);
    }

    /// <summary>
    /// Decides, before the engine opens, if this open may use the reuse of log files and the recovery
    /// mode that comes with it (see <see cref="RocksDbWalTuning.RecycledLogFiles"/>). That mode opens
    /// over damage in place of a failed open, so it is safe only when a sync ledger can report the
    /// damage. A directory that has logs but no readable ledger opens in the strict mode once. That
    /// open replays the logs into table files and creates the ledger, so the next open can reuse logs.
    ///
    /// <para><b>Two cases stay open, and both need an operator who changes the ledger file.</b> A ledger
    /// copied from another engine passes this check, because the identity that would refuse it is inside
    /// the engine. A deleted ledger selects the strict mode, but that mode reads damage in a log that the
    /// reuse wrote as the end of the log, so it opens too. In both cases the open resets or creates the
    /// ledger with a log line, and damage in the live log is not reported.</para>
    /// </summary>
    private bool CanReuseLogFiles(string directory, RocksDbWalTuning tuning)
    {
        if (tuning.RecycledLogFiles == 0 || !syncWrites)
            return false;

        if (!Directory.Exists(directory) || !Directory.EnumerateFiles(directory, "*.log").Any() || RocksDbSyncLedger.HasRecord(directory))
            return true;

        logger.LogInfoRocksDbWalLogReuseDeferred(directory);
        return false;
    }

    // ── Engine recovery after a latched storage error ────────────────────────────────────────────
    //
    // Field incident (2026-09-01): the data volume filled, the operator freed space while the process
    // kept running, and the node never recovered. Every election attempt failed inside PersistHardState
    // with the SAME RocksDB error naming the SAME WAL file, for many minutes, until a process restart.
    //
    // RocksDB keeps one background-error status per engine. A failed WAL *append* ("While appending
    // to file") is a recoverable error: the engine's built-in SstFileManager polls free space and
    // resumes the engine on its own once space is back (measured at ~5 s on this binding). A failed
    // WAL *file creation* is different. The memtable switch that every flush performs opens a fresh
    // log file, and "While open a file for appending" is that open. RocksDB classifies a failure there
    // as an unrecoverable memtable error: automatic recovery never runs for it, and even a manual
    // resume is refused. From then on every write returns the cached status without touching the
    // disk, which is why the error kept naming a log file long after the space was freed. Under a
    // full disk the switch is reached from ordinary load (a memtable fills, or the shared
    // write-buffer manager asks for a flush), so the latch is the expected end state of any
    // sustained ENOSPC episode, not a rare corner.
    //
    // The only way out is to close the engine and open it again. That is safe: every acknowledged
    // sync write is already fsynced, and un-synced records were handed to the operating system on
    // append (RocksDB flushes its writer buffer per record), so a same-process reopen replays the log
    // files from disk or page cache and loses nothing that was acknowledged. The failed batch itself
    // was already reported as Errored, and the Raft layer regressed its frontiers for it
    // (RaftWriteAhead.RegressFrontiersAfterFailedWriteAsync).
    //
    // Detection does not parse error strings. After a write-path failure the WAL asks two questions:
    //   1. Does the filesystem accept writes now?  A probe file: create, write, fsync, delete.
    //   2. Does the engine accept writes now?      A canary put into the metadata column family.
    // "Filesystem yes, engine no" is a latched engine, and only then is it reopened. A still-full
    // disk fails question 1, so the WAL keeps reporting Errored and the Raft layer keeps retrying on
    // its own cadence. An engine that resumed by itself passes question 2 and is left alone. The
    // reopen runs under the exclusive side of engineGuard, so no iterator, read, or write can touch
    // the handle being replaced. Every write-path entry point retries its operation once after a
    // successful recovery; all of them are idempotent upserts or deletes, so the retry is safe.

    /// <summary>
    /// Fences the engine handle: every public operation holds the read side for its duration, and
    /// <see cref="ReopenEngine"/> / <see cref="Dispose"/> take the write side. The policy is
    /// <see cref="LockRecursionPolicy.NoRecursion"/> — an audit of every <see cref="AcquireEngine"/>
    /// caller found no nested acquisition (compositions such as
    /// <see cref="TruncateLogsAfterAndGetMax"/> take and release the lease once per step,
    /// sequentially), so a nested acquire can only be a future bug, and this policy fails it fast
    /// with a <see cref="LockRecursionException"/> instead of silently re-entering — the safer
    /// default for a fence that guards a native handle. The policies measure within half a
    /// nanosecond of each other per enter/exit pair (see <c>WalEngineFenceBenchmarks</c>), so the
    /// choice is about the failure mode, not cost.
    /// </summary>
    private readonly ReaderWriterLockSlim engineGuard = new(LockRecursionPolicy.NoRecursion);

    /// <summary>
    /// True while <see cref="db"/> is not a usable handle: after <see cref="Dispose"/>, and between a
    /// close and a successful reopen when the reopen itself failed. Public operations throw a
    /// <see cref="RaftException"/> in that state; the next write-path failure retries the reopen.
    /// </summary>
    private volatile bool engineClosed;

    /// <summary>The on-disk directory of this engine: <c>{path}/{revision}</c>. Exposed for tests.</summary>
    internal string EnginePath => enginePath;

    /// <summary>
    /// False once the engine handle is no longer usable; see <see cref="engineClosed"/>. The gauge
    /// readers touch the native handle whenever this is true. Exposed for tests.
    /// </summary>
    internal bool IsEngineOpen => !engineClosed;

    /// <summary>The exception of the most recent write-path failure; consumed by <see cref="TryRecoverEngineAfterFailure"/>.</summary>
    private Exception? lastStorageFailure;

    private long lastProbeTicks;

    /// <summary>Consecutive write-path failures since the last success; drives the sustained-failure log cadence.</summary>
    private int failureStreak;

    private long failureStreakStartTicks;

    private long lastFailureLogTicks;

    /// <summary>Number of successful engine reopens performed by recovery. Exposed for tests.</summary>
    internal int EngineReopenCount { get; private set; }

    /// <summary>
    /// The <c>Corruption</c> failure this engine fail-stopped on, or <see langword="null"/> while it
    /// is healthy. Set exactly once (compare-exchange from null) by <see cref="LatchCorruption"/> and
    /// never cleared: a damaged SST or log file is not something a reopen repairs — the ENOSPC
    /// recovery reopened on it, hit the damage again on the next compaction, and looped every probe
    /// interval with only Warning lines. While set, every write-path entry point fails fast through
    /// <see cref="AcquireEngineForWrite"/> and <see cref="TryRecoverEngineAfterFailure"/> refuses to
    /// probe or reopen; reads of intact blocks keep working (RocksDB verifies every block it returns).
    /// </summary>
    private Exception? corruptionFailure;

    /// <summary>
    /// For tests: metadata puts this instance issued with its synchronous write options — the
    /// hard-state (term, vote) and HLC-floor writes. Pins that a vote is fsynced before its reply leaves.
    /// </summary>
    internal long SyncMetadataWrites => Interlocked.Read(ref syncMetadataWrites);

    private long syncMetadataWrites;

    /// <summary>Message of the most recent write-path failure, or <see langword="null"/>. Exposed for tests.</summary>
    internal string? LastStorageFailureMessage => Volatile.Read(ref lastStorageFailure)?.Message;

    /// <summary>Metadata key the engine canary writes. Its value carries no meaning.</summary>
    private static readonly byte[] EngineCanaryKey = "kommander_engine_canary"u8.ToArray();

    /// <summary>
    /// Name of the filesystem probe file, created inside the engine directory so the probe measures the
    /// volume the log actually lives on. RocksDB ignores files whose names it does not recognise, and
    /// the probe is deleted right after it is written in any case.
    /// </summary>
    private const string SpaceProbeFileName = ".kommander-space-probe";

    /// <summary>
    /// Bytes the filesystem probe writes. Large enough that a volume with a few stray free blocks does
    /// not pass, small enough that a probe is cheap; RocksDB itself needs far more than this to flush,
    /// so a passing probe followed by a failing reopen is still handled (the reopen retries later).
    /// </summary>
    private const int SpaceProbeBytes = 64 * 1024;

    /// <summary>Minimum spacing between filesystem probes, so a flood of failing writers does not flood the disk with probes.</summary>
    private static readonly TimeSpan ProbeInterval = TimeSpan.FromSeconds(1);

    /// <summary>Cadence of the "still failing" warning while writes keep failing.</summary>
    private static readonly TimeSpan SustainedFailureLogInterval = TimeSpan.FromSeconds(30);

    /// <summary>
    /// Read-side lease on <see cref="engineGuard"/>, released by <c>using</c>. A <c>struct</c> so the hot
    /// paths pay no allocation for the fence.
    /// </summary>
    private readonly struct EngineLease : IDisposable
    {
        private readonly ReaderWriterLockSlim guard;

        public EngineLease(ReaderWriterLockSlim guard)
        {
            this.guard = guard;
            guard.EnterReadLock();
        }

        public void Dispose() => guard.ExitReadLock();
    }

    /// <summary>
    /// Takes the read-side lease and verifies the engine is open. Throws when it is closed so a caller
    /// never touches a disposed handle; write-path entry points catch this like any other failure and
    /// route it into recovery, read paths let it propagate to their caller.
    /// </summary>
    private EngineLease AcquireEngine()
    {
        EngineLease lease = new(engineGuard);

        if (!engineClosed)
            return lease;

        lease.Dispose();
        throw new RaftException(
            $"RocksDB WAL at '{enginePath}' is closed after a storage failure and has not been reopened yet; "
            + "the next write retries the reopen.");
    }

    /// <summary>
    /// Records a write-path failure. The first failure of a streak logs a warning; later ones log again
    /// every <see cref="SustainedFailureLogInterval"/> with the streak's duration so an operator can see a
    /// disk that stays full, without one line per failed batch.
    /// </summary>
    private void NoteStorageFailure(Exception ex)
    {
        Volatile.Write(ref lastStorageFailure, ex);

        long now = tickSource.GetTimestamp();
        int streak = Interlocked.Increment(ref failureStreak);

        if (streak == 1)
        {
            Volatile.Write(ref failureStreakStartTicks, now);
            Volatile.Write(ref lastFailureLogTicks, now);

            logger.LogWarning(
                "RocksDB WAL at '{Path}' rejected a write: {Message}. Raft frontiers regress to the durable log; the WAL probes the filesystem on each failure and reopens the engine once space is back",
                enginePath, ex.Message);
            return;
        }

        long lastLog = Volatile.Read(ref lastFailureLogTicks);

        if (tickSource.GetElapsedTime(lastLog, now) < SustainedFailureLogInterval)
            return;

        Volatile.Write(ref lastFailureLogTicks, now);

        logger.LogWarning(
            "RocksDB WAL at '{Path}' has rejected writes for {Duration} ({Count} failures); last error: {Message}",
            enginePath, tickSource.GetElapsedTime(Volatile.Read(ref failureStreakStartTicks), now), streak, ex.Message);
    }

    /// <summary>Closes a failure streak. One volatile read on the hot path when there is no streak.</summary>
    private void NoteStorageSuccess()
    {
        if (Volatile.Read(ref failureStreak) == 0)
            return;

        int streak = Interlocked.Exchange(ref failureStreak, 0);

        if (streak == 0)
            return;

        if (logger.IsEnabled(LogLevel.Information))
        {
            logger.LogInfoRocksDbWalAcceptsWritesAgain(
                enginePath, streak, tickSource.GetElapsedTime(Volatile.Read(ref failureStreakStartTicks), tickSource.GetTimestamp()));
        }
    }

    /// <summary>
    /// Called by every write-path entry point after its core returned <see cref="RaftOperationStatus.Errored"/>.
    /// Returns <see langword="true"/> when the caller should retry its operation once: the engine was
    /// reopened, or it turned out to accept writes again on its own. Returns <see langword="false"/> when
    /// the failure was not a storage fault, when the filesystem still refuses writes, when the probe is
    /// rate-limited, or when the reopen failed.
    /// <para>Must be called WITHOUT the engine lease held: it takes the write side of
    /// <see cref="engineGuard"/> to swap the handle.</para>
    /// </summary>
    private bool TryRecoverEngineAfterFailure()
    {
        Exception? failure = Volatile.Read(ref lastStorageFailure);

        // Fail-stopped: a Corruption status is damage, not a transient fault. Probing the filesystem
        // would pass, the reopen would succeed (the open verifies sizes and identities, not every
        // block), and the next compaction or read would hit the same damaged block — the loop the
        // ENOSPC recovery turned into when it classified every RocksDbException the same way.
        if (Volatile.Read(ref corruptionFailure) is not null)
            return false;

        if (IsCorruption(failure))
        {
            LatchCorruption(failure!);
            return false;
        }

        // A managed exception (a bug, an invalid argument) is not a storage fault; reopening the engine
        // for it would hide the bug behind a recovery log line. A closed engine always qualifies.
        if (failure is not RocksDbException && !engineClosed)
            return false;

        if (!FilesystemAcceptsWrites())
            return false;

        engineGuard.EnterWriteLock();
        try
        {
            if (!engineClosed && EngineAcceptsWrites())
            {
                logger.LogInfoRocksDbWalResumedOnItsOwn(enginePath);
                return true;
            }

            return ReopenEngine(failure);
        }
        finally
        {
            engineGuard.ExitWriteLock();
        }
    }

    /// <summary>
    /// Question 1 of recovery: can the volume take a small durable write right now? Rate-limited to one
    /// probe per <see cref="ProbeInterval"/> across all failing callers; a rate-limited call answers
    /// <see langword="false"/> and the next failure asks again.
    /// </summary>
    private bool FilesystemAcceptsWrites()
    {
        long now = tickSource.GetTimestamp();
        long last = Volatile.Read(ref lastProbeTicks);

        if (last != 0 && tickSource.GetElapsedTime(last, now) < ProbeInterval)
            return false;

        if (Interlocked.CompareExchange(ref lastProbeTicks, now, last) != last)
            return false;

        string probePath = Path.Combine(enginePath, SpaceProbeFileName);

        try
        {
            using (FileStream stream = new(probePath, FileMode.Create, FileAccess.Write, FileShare.None, bufferSize: 1))
            {
                stream.Write(new byte[SpaceProbeBytes]);
                stream.Flush(flushToDisk: true);
            }

            return true;
        }
        catch (IOException)
        {
            return false;
        }
        catch (UnauthorizedAccessException)
        {
            return false;
        }
        finally
        {
            try { File.Delete(probePath); }
            catch (IOException) { }
            catch (UnauthorizedAccessException) { }
        }
    }

    /// <summary>
    /// Question 2 of recovery: does the engine accept a durable write right now? A latched engine returns
    /// its cached error without touching the disk. Must hold the write side of <see cref="engineGuard"/>.
    /// </summary>
    private bool EngineAcceptsWrites()
    {
        try
        {
            PutAttested(EngineCanaryKey, BitConverter.GetBytes(tickSource.GetTimestamp()), metadataColumnFamily, SynchronousWriteOptions);
            return true;
        }
        catch (RocksDbException)
        {
            return false;
        }
        catch (IOException)
        {
            // The sync ledger could not attest the canary: the volume is not taking durable writes.
            return false;
        }
    }

    /// <summary>
    /// Closes the current engine and opens a fresh one on the same directory with the same options. Must
    /// hold the write side of <see cref="engineGuard"/>. When the open fails the WAL stays closed
    /// (<see cref="engineClosed"/>): operations throw or return Errored, and the next write-path failure
    /// runs this again. There is no way to keep the old handle as a fallback, because RocksDB's directory
    /// lock permits one open engine per directory per process.
    /// </summary>
    private bool ReopenEngine(Exception? cause)
    {
        if (!engineClosed)
        {
            engineClosed = true;

            // Column-family handles belong to the engine instance that issued them.
            families.Clear();

            // The cached commit frontiers and compaction floors describe the engine instance being
            // closed; the reopened engine reloads them from its metadata CF, which reflects exactly
            // what was replayed.
            commitFrontierCache.Clear();
            frontierProvenRows.Clear();
            compactionFloorCache.Clear();
            ackedPresenceCache.Clear();
            maxLogCache.Clear();

            try
            {
                db.Dispose();
            }
            catch (Exception ex)
            {
                logger.LogWarning("RocksDB WAL at '{Path}': close before reopen reported {Message}", enginePath, ex.Message);
            }
        }

        try
        {
            replayWitness.BeginOpen(enginePath);
            db = RocksDb.Open(dbOptions, enginePath, columnFamilies);
            metadataColumnFamily = db.GetColumnFamily("metadata");
            engineClosed = false;
            EngineReopenCount++;

            // The reopened engine replayed its files again, and the ledger's attestation must still
            // be covered: a volume that lost synced writes while the process ran shows here.
            VerifySyncLedgerAfterReopen();

            KommanderMetrics.RecordWalEngineReopen(succeeded: true);

            logger.LogWarning(
                "RocksDB WAL at '{Path}' was reopened to clear a latched storage error (reopen #{Count}); the error was: {Message}",
                enginePath, EngineReopenCount, cause?.Message ?? "<engine closed>");

            return true;
        }
        catch (Exception ex)
        {
            KommanderMetrics.RecordWalEngineReopen(succeeded: false);

            // An open that fails on Corruption fails the same way every time; stop retrying it.
            if (IsCorruption(ex))
                LatchCorruption(ex);
            else
                logger.LogCritRocksDbWalReopenFailed(enginePath, ex.Message);

            return false;
        }
    }

    // ── Fail-stop on Corruption ───────────────────────────────────────────────────────────────────
    //
    // RocksDB reports a damaged block, SST or log file as a Status whose code is Corruption. The C API
    // exposes a status to managed code only as its string, and Status::ToString() always begins with
    // the code's name followed by ": " ("Corruption: block checksum mismatch: ..."), so the prefix is
    // the one classification available through the binding. It is checked with an ordinal prefix
    // match and nowhere else — the ENOSPC recovery above deliberately parses nothing, and this is the
    // single exception, kept to one method.
    //
    // What fail-stop means here: writes fail fast without touching the engine (AcquireEngineForWrite),
    // the recovery path neither probes nor reopens, and reads keep working because every block RocksDB
    // returns is checksum-verified — a read that reaches damage throws its own Corruption, which also
    // latches. The Raft layer sees the latch through IWAL.GetFailStopReason on its tick: a partition
    // on this engine steps down if it leads and neither votes, campaigns nor acknowledges. The latch
    // is per process; the repair is the operator's (move the directory aside, let the node rebuild).

    /// <summary>True when <paramref name="ex"/> is a storage-engine failure whose status code is <c>Corruption</c>.</summary>
    private static bool IsCorruption(Exception? ex) =>
        ex is RocksDbException or RocksDbSharpException
        && ex.Message.StartsWith("Corruption:", StringComparison.Ordinal);

    /// <summary>
    /// Records the fail-stop once (the first <c>Corruption</c> wins; later ones are the same damage seen
    /// again) with one Critical line naming the engine directory and the engine's message, which names
    /// the damaged file. Idempotent and lock-free, so it is safe from any read or write path.
    /// </summary>
    private void LatchCorruption(Exception failure)
    {
        if (Interlocked.CompareExchange(ref corruptionFailure, failure, null) is not null)
            return;

        KommanderMetrics.RecordWalEngineFailStop();
        logger.LogCritRocksDbWalCorruptionFailStop(enginePath, failure.Message);
    }

    /// <summary>
    /// Exception filter for the read entry points: latches a <c>Corruption</c> seen on a read and
    /// returns <see langword="false"/>, so the exception propagates to the caller unchanged (the
    /// handler never runs, the stack is not reset). A read that reached damage is the same evidence a
    /// write would be; letting it pass unobserved left the engine serving writes over a file it had
    /// just proven damaged.
    /// </summary>
    private bool LatchIfCorruption(Exception ex)
    {
        if (IsCorruption(ex))
            LatchCorruption(ex);

        return false;
    }

    /// <summary>
    /// The write-path twin of <see cref="AcquireEngine"/>: additionally refuses the lease while the
    /// engine is fail-stopped on <c>Corruption</c>. Thrown as a <see cref="RaftException"/> so the
    /// write cores, which catch every exception, report <see cref="RaftOperationStatus.Errored"/>
    /// without touching the engine; the sustained-failure log then names the latch at its own cadence.
    /// </summary>
    private EngineLease AcquireEngineForWrite()
    {
        Exception? corruption = Volatile.Read(ref corruptionFailure);
        if (corruption is not null)
        {
            throw new RaftException(
                $"RocksDB WAL at '{enginePath}' is fail-stopped on a storage corruption and refuses writes: {corruption.Message}");
        }

        return AcquireEngine();
    }

    /// <inheritdoc/>
    string? IWAL.GetFailStopReason() => Volatile.Read(ref corruptionFailure)?.Message;

    /// <summary>Test-visible fail-stop reason, mirroring <see cref="IWAL.GetFailStopReason"/>.</summary>
    internal string? FailStopReason => Volatile.Read(ref corruptionFailure)?.Message;

    // ── Sync ledger and hard-state ledger: lost synced writes ─────────────────────────────────
    //
    // Every column family shares one RocksDB log, and the engine records a log's synced size only
    // once that log is closed. A live log truncated after its fsync therefore replays short and opens
    // clean, and every proof kept inside the log — the acknowledged-presence watermark, the term and
    // the vote — is cut with the rows it was meant to protect. The kommander-jepsen lost-tail run of
    // 2026-11-04 showed the consequence: four partitions reported Healthy after losing 24 to 44
    // acknowledged entries each, the node granted a second vote in a term it had already led, and two
    // leaders committed different values at 146 indices.
    //
    // Two files beside the engine keep the proofs outside the log. RocksDbSyncLedger attests, after
    // every synchronous write and before that write is reported successful, the sequence of the batch;
    // at open, a ledger ahead of what the engine replayed is the evidence, recorded as a persisted
    // verdict that quarantines every partition on the engine (IWAL.GetLostSyncedWritesReason) until a
    // leader has reconciled it. RocksDbHardStateLedger holds the last term and vote per partition and
    // is merged back into the engine at open where it is ahead, so the quarantine can never lift onto
    // a forgotten vote. The engine itself keeps running: its files are consistent, only stale, and the
    // repair is replication from a leader — which is why this is a quarantine and not the Corruption
    // fail-stop (a damaged block is not repaired by replication; a lost tail is).

    /// <summary>
    /// Writes <paramref name="batch"/> and, when <paramref name="options"/> are the synchronous options,
    /// attests the batch's last sequence in the sync ledger before returning. Every engine write goes
    /// through here or through <see cref="PutAttested"/> / <see cref="RemoveAttested"/>, so no
    /// synchronous write escapes the ledger. A ledger failure throws <see cref="IOException"/>, which
    /// the write cores report as a failed write: the rows are on disk, but the promise they would back
    /// is not covered, so the caller must not make it — the same outcome as a crash between the fsync
    /// and the reply, which every caller already handles.
    /// </summary>
    private void WriteAttested(WriteBatch batch, WriteOptions options)
    {
        db.Write(batch, options);
        OnBatchLandedForTesting?.Invoke();

        if (ReferenceEquals(options, SynchronousWriteOptions))
            AttestBatch(batch);
    }

    /// <summary>A single put through <see cref="WriteAttested"/> when synchronous; a plain put otherwise.</summary>
    private void PutAttested(ReadOnlySpan<byte> key, ReadOnlySpan<byte> value, ColumnFamilyHandle columnFamily, WriteOptions options)
    {
        if (!ReferenceEquals(options, SynchronousWriteOptions))
        {
            db.Put(key, value, columnFamily, options);
            return;
        }

        using WriteBatch batch = new();
        batch.Put(key, value, cf: columnFamily);
        WriteAttested(batch, options);
    }

    /// <summary>A single delete through <see cref="WriteAttested"/> when synchronous; a plain delete otherwise.</summary>
    private void RemoveAttested(byte[] key, ColumnFamilyHandle columnFamily, WriteOptions options)
    {
        if (!ReferenceEquals(options, SynchronousWriteOptions))
        {
            db.Remove(key, cf: columnFamily, writeOptions: options);
            return;
        }

        using WriteBatch batch = new();
        batch.Delete(key, cf: columnFamily);
        WriteAttested(batch, options);
    }

    /// <summary>
    /// Attests the last sequence of a batch the engine has just written synchronously. The sequence is
    /// read from the batch's own header, which RocksDB fills in during the write (a fixed64 sequence
    /// followed by a fixed32 count), never from the engine's latest sequence: a concurrent
    /// <em>unsynced</em> write may have raised that past what this fsync covered, and attesting it would
    /// make the next open report a loss that never happened. Inert until the constructor has bound the
    /// ledger; the binding attests everything written before it.
    /// </summary>
    private void AttestBatch(WriteBatch batch)
    {
        if (!syncLedgerReady)
            return;

        IntPtr header = Native.Instance.rocksdb_writebatch_data(batch.Handle, out UIntPtr size);
        if ((ulong)size < 12)
            return;

        long first = Marshal.ReadInt64(header);
        int count = Marshal.ReadInt32(header, 8);
        if (count <= 0)
            return;

        syncLedger.Attest(first + count - 1);
    }

    /// <summary>
    /// Binds the sync ledger to the engine at open. A ledger that belongs to this engine and attests no
    /// more than the engine replayed unbroken is adopted; one ahead of that is the lost-synced-writes
    /// verdict (<see cref="RecordLostSyncedWritesVerdict"/>) and is reset to the engine afterwards;
    /// one from another engine is reset; a missing one is created. <paramref name="replayed"/> is the
    /// sequence through which the engine replayed an unbroken log
    /// (<see cref="RocksDbReplayWitness.ReplayedThrough"/>), before any write of this open.
    /// </summary>
    private void BindSyncLedger(RocksDbSyncLedger.ReadStatus status, in RocksDbSyncLedger.Record record, long replayed, bool directoryErased)
    {
        Guid? engineIdentity = ReadEngineIdentity();

        switch (status)
        {
            case RocksDbSyncLedger.ReadStatus.Valid when engineIdentity is not null && record.Identity != engineIdentity.Value:
                logger.LogWarnRocksDbWalSyncLedgerForeign(enginePath, syncLedger.FilePath, record.Identity, engineIdentity.Value);
                syncLedger.Initialize(engineIdentity.Value, (long)db.GetLatestSequenceNumber(), afterGeneration: record.Generation);
                break;

            case RocksDbSyncLedger.ReadStatus.Valid when directoryErased || engineIdentity is null || record.Sequence > replayed:
            {
                // Writes the ledger attested are not in the files the engine replayed. A ledger over a
                // directory without an identity is the same event (the ledger is created only after the
                // identity's synced put), and so is a directory whose format version is gone.
                string detail = directoryErased
                    ? "; the format version and the engine identity written at the first open are gone as well"
                    : engineIdentity is null ? "; the engine identity this ledger was created for is gone as well" : "";
                detail += replayWitness.DescribeHole();

                RecordLostSyncedWritesVerdict(record.Sequence, replayed, detail);

                engineIdentity ??= WriteEngineIdentity();
                syncLedger.Initialize(engineIdentity.Value, (long)db.GetLatestSequenceNumber(), afterGeneration: record.Generation);
                break;
            }

            case RocksDbSyncLedger.ReadStatus.Valid:
                syncLedger.Adopt(in record);

                // Everything the engine replayed came from the disk, so it is durable now, and so are
                // the writes of this open; attesting it also covers writes a previous process life
                // never synced but that reached the disk.
                syncLedger.Attest((long)db.GetLatestSequenceNumber());
                break;

            case RocksDbSyncLedger.ReadStatus.Unreadable:
                logger.LogWarnRocksDbWalSyncLedgerUnreadable(enginePath, syncLedger.FilePath);
                goto default;

            default:
            {
                engineIdentity ??= WriteEngineIdentity();
                long latest = (long)db.GetLatestSequenceNumber();
                syncLedger.Initialize(engineIdentity.Value, latest);
                logger.LogInfoRocksDbWalSyncLedgerCreated(enginePath, syncLedger.FilePath, latest);
                break;
            }
        }

        syncLedgerReady = true;
    }

    /// <summary>
    /// Persists the lost-synced-writes verdict (a new id above the previous one, so partitions that
    /// reconciled an earlier event are quarantined again) with one Critical line naming the two
    /// sequences. The engine keeps accepting writes: the Raft layer quarantines each partition and
    /// lifts it once a leader has reconciled the log (<see cref="MarkLostSyncedWritesReconciled"/>).
    /// </summary>
    private void RecordLostSyncedWritesVerdict(long attested, long replayed, string detail)
    {
        long verdict = Math.Max(lostSyncedWritesVerdict, 0) + 1;
        string reason =
            $"the write-ahead log lost synced writes: the sync ledger '{syncLedger.FilePath}' attests sequence {attested} as durable, " +
            $"but the engine replayed an unbroken log only through sequence {replayed} ({attested - replayed} synced operations are missing or follow a gap{detail}). " +
            "A log file was truncated, damaged or lost after its fsync, and the rows, watermarks, terms and votes it carried are gone with it";

        if (!SetMetaData(LostSyncedWritesKey, $"{verdict}\n{reason}"))
            throw new RaftException($"RocksDB WAL at '{enginePath}' could not record its lost-synced-writes verdict; the open is refused.");

        Volatile.Write(ref lostSyncedWritesReason, reason);
        Volatile.Write(ref lostSyncedWritesVerdict, verdict);

        KommanderMetrics.RecordWalLostSyncedWrites();
        logger.LogCritRocksDbWalLostSyncedWrites(enginePath, syncLedger.FilePath, attested, replayed, attested - replayed, detail, verdict);
    }

    /// <summary>Loads a verdict persisted by an earlier open, so partitions that never reconciled it stay quarantined.</summary>
    private void LoadLostSyncedWritesVerdict()
    {
        string? raw = GetMetaData(LostSyncedWritesKey);
        if (raw is null)
            return;

        int newline = raw.IndexOf('\n');
        if (newline < 0 || !long.TryParse(raw.AsSpan(0, newline), out long verdict))
            return;

        lostSyncedWritesReason = raw[(newline + 1)..];
        lostSyncedWritesVerdict = verdict;
    }

    private static string ReconciledKey(int partitionId) => $"raft_reconciled_lost_synced_writes_p{partitionId}";

    /// <inheritdoc/>
    public string? GetLostSyncedWritesReason(int partitionId)
    {
        long verdict = Volatile.Read(ref lostSyncedWritesVerdict);
        if (verdict < 0)
            return null;

        string? reconciled = GetMetaData(ReconciledKey(partitionId));
        if (reconciled is not null && long.TryParse(reconciled, out long done) && done >= verdict)
            return null;

        return Volatile.Read(ref lostSyncedWritesReason);
    }

    /// <inheritdoc/>
    public bool MarkLostSyncedWritesReconciled(int partitionId)
    {
        long verdict = Volatile.Read(ref lostSyncedWritesVerdict);
        return verdict < 0 || SetMetaData(ReconciledKey(partitionId), verdict.ToString());
    }

    /// <summary>
    /// Re-runs the ledger comparison after <see cref="ReopenEngine"/> replayed the files again. A loss
    /// found here happened while the process ran, on a volume that already failed once: that is a
    /// storage fault to fail-stop on, not a stale directory to reconcile.
    /// </summary>
    private void VerifySyncLedgerAfterReopen()
    {
        long attested = syncLedger.AttestedSequence;
        long replayed = replayWitness.ReplayedThrough((long)db.GetLatestSequenceNumber());

        if (attested <= replayed)
            return;

        LatchCorruption(new RaftException(
            $"the write-ahead log lost synced writes while the process ran: the sync ledger '{syncLedger.FilePath}' attests sequence {attested} " +
            $"as durable, but the engine reopened after a storage failure replayed an unbroken log only through sequence {replayed}{replayWitness.DescribeHole()}. " +
            "This node must not vote or lead from this directory: move it aside and let the node rebuild from its peers."));
    }

    /// <inheritdoc/>
    /// <remarks>
    /// The engine's put first (synchronous under <c>syncWrites</c>), then the hard-state ledger's
    /// record and its fsync. Reported durable only when both landed: a vote the ledger does not hold
    /// is a vote a truncated log can forget, which is exactly the double vote this guards against.
    /// </remarks>
    public bool PersistHardState(int partitionId, long currentTerm, string? votedFor)
    {
        if (!SetMetaData(RaftHardStateCodec.Key(partitionId), RaftHardStateCodec.Encode(currentTerm, votedFor)))
            return false;

        try
        {
            hardStateLedger.Append(partitionId, currentTerm, votedFor);
            return true;
        }
        catch (Exception ex)
        {
            logger.LogError("PersistHardState({PartitionId}, {Term}, {VotedFor}): the hard-state ledger rejected the record: {Message}",
                partitionId, currentTerm, votedFor, ex.Message);
            return false;
        }
    }

    /// <summary>
    /// Writes back, at open, every partition's hard state that the hard-state ledger holds ahead of the
    /// engine: a higher term, or a vote in the same term that the engine lacks. The ledger is appended
    /// only after the engine's put returned, so it is ahead only when the engine lost that put. Runs
    /// before the Raft layer reads the hard state, and before the sync ledger is bound, so the
    /// write-back is attested with everything else this open wrote.
    /// </summary>
    private void RestoreHardStateFromLedger()
    {
        foreach ((int partitionId, RocksDbHardStateLedger.Entry entry) in hardStateLedger.Snapshot())
        {
            bool has = RaftHardStateCodec.TryDecode(GetMetaData(RaftHardStateCodec.Key(partitionId)), out long engineTerm, out string? engineVote);

            bool ahead = !has
                || entry.Term > engineTerm
                || (entry.Term == engineTerm && engineVote is null && entry.VotedFor is not null);

            if (!ahead)
                continue;

            if (!SetMetaData(RaftHardStateCodec.Key(partitionId), RaftHardStateCodec.Encode(entry.Term, entry.VotedFor)))
                throw new RaftException($"RocksDB WAL at '{enginePath}' could not restore the hard state of partition {partitionId} from the hard-state ledger; the open is refused.");

            logger.LogWarnRocksDbWalHardStateRestored(enginePath, partitionId, entry.Term, entry.VotedFor, has ? engineTerm : -1, engineVote);
        }
    }

    private Guid? ReadEngineIdentity() =>
        GetMetaData(EngineIdentityKey) is { } text && Guid.TryParseExact(text, "N", out Guid identity) ? identity : null;

    private Guid WriteEngineIdentity()
    {
        Guid identity = Guid.NewGuid();

        if (!SetMetaData(EngineIdentityKey, identity.ToString("N")))
            throw new RaftException($"RocksDB WAL at '{enginePath}' could not write its engine identity; the open is refused.");

        return identity;
    }

    /// <summary>Test seam: the sequence the sync ledger attests as durable.</summary>
    internal long SyncLedgerAttestedSequence => syncLedger.AttestedSequence;

    /// <summary>Test seam: the sync ledger file's path.</summary>
    internal string SyncLedgerPath => syncLedger.FilePath;

    /// <summary>Test seam: the hard-state ledger file's path.</summary>
    internal string HardStateLedgerPath => hardStateLedger.FilePath;

    /// <summary>Test seam: the id of the current lost-synced-writes verdict, or -1.</summary>
    internal long LostSyncedWritesVerdict => Volatile.Read(ref lostSyncedWritesVerdict);

    /// <summary>Test seam: the engine's latest sequence number.</summary>
    internal long EngineLatestSequence
    {
        get
        {
            using EngineLease lease = AcquireEngine();
            return (long)db.GetLatestSequenceNumber();
        }
    }

    /// <summary>
    /// Bytes/second RocksDB is currently throttling writers to, or 0 when no slowdown is active.
    /// Read from the engine's <c>rocksdb.actual-delayed-write-rate</c> property for the stall
    /// gauge; never throws — a closed or failing engine reports 0 (no stall evidence, not "healthy").
    /// </summary>
    internal long GetActualDelayedWriteRate() => ReadIntegerProperty("rocksdb.actual-delayed-write-rate");

    /// <summary>1 while RocksDB has stopped writes entirely (the hard stall), else 0. See <see cref="GetActualDelayedWriteRate"/>.</summary>
    internal long GetIsWriteStopped() => ReadIntegerProperty("rocksdb.is-write-stopped");

    /// <summary>
    /// Bytes of write-ahead <c>.log</c> files currently in the engine directory, fed to
    /// <c>raft.wal.alive_log_bytes</c>. RocksDB exposes no property for this, so the directory is
    /// summed on each observation (a handful of files). Under the cap from
    /// <see cref="RocksDbWalTuning.MaxTotalWalSizeFlushUnits"/> the value oscillates below the
    /// cap plus the log in flight; a value that climbs linearly with ingest means a column family
    /// is pinning logs and the cap is off. Never throws: a missing directory or a file RocksDB
    /// deleted mid-enumeration reports what was summed so far, and a closed engine reports the
    /// files still on disk (they are what a reopen will replay).
    /// </summary>
    internal long GetAliveWriteAheadLogBytes()
    {
        long total = 0;

        try
        {
            foreach (FileInfo file in new DirectoryInfo(enginePath).EnumerateFiles("*.log", SearchOption.TopDirectoryOnly))
            {
                try
                {
                    // On Windows the enumeration fills the length from the directory entry, and NTFS
                    // updates that entry only when the file is closed: the log that the engine is
                    // appending to, which is the one that grows, read as 0 bytes. Refresh asks for
                    // the file's own attributes, which hold the current length. Elsewhere the
                    // length is read from the file on first use, so there is nothing to refresh.
                    if (OperatingSystem.IsWindows())
                        file.Refresh();

                    total += file.Length;
                }
                catch (IOException)
                {
                    // Deleted between enumeration and stat: it is no longer alive.
                }
            }
        }
        catch (Exception)
        {
            // An unreadable directory has no alive-log evidence to report.
        }

        return total;
    }

    /// <summary>
    /// Total live SST bytes across the shard column families (the Raft-log CFs). On an
    /// append-then-delete log this should track the retained window, not grow without bound; a
    /// value far above the live-entry count means dead files are not being reclaimed — the L6
    /// non-reclaim <see cref="DropFullyDeadFiles"/> targets. Fed to <c>raft.wal.shard_live_sst_bytes</c>.
    /// </summary>
    internal long GetShardLiveSstBytes() => SumShardProperty("rocksdb.live-sst-files-size");

    /// <summary>
    /// Total SST files in the bottom level (L6) across the shard CFs, fed to
    /// <c>raft.wal.shard_l6_files</c>. On the append-then-delete log this is the count that stayed
    /// flat at ~12 files / 844 MB through a write probe while the data below the floor was dead —
    /// the signal that whole-file drops were not landing.
    /// </summary>
    internal long GetShardLevel6FileCount() => SumShardProperty("rocksdb.num-files-at-level6");

    /// <summary>
    /// Total SST files in L0 across the shard CFs, fed to <c>raft.wal.shard_l0_files</c>. Under the
    /// floor layout L0 files are moved to the base level (not rewritten) once
    /// <see cref="RocksDbWalTuning.ShardLevel0FileNumCompactionTrigger"/> of them accumulate and are
    /// dropped whole from there, so this should oscillate below the trigger; a value that climbs
    /// toward the slowdown trigger means moves are not happening (overlapping files — a shared
    /// shard, or a burst of truncations) and the engine is compacting for real.
    /// </summary>
    internal long GetShardLevel0FileCount() => SumShardProperty("rocksdb.num-files-at-level0");

    /// <summary>
    /// Bytes held by this engine's open table readers across every column family
    /// (<c>rocksdb.estimate-table-readers-mem</c>): per-SST index blocks, filter blocks and the
    /// reader objects themselves.
    ///
    /// <para><b>Whether this memory is bounded depends on how the engine was opened.</b> Under a
    /// <see cref="RocksDbSharedResources"/> bundle the WAL sets <c>cache_index_and_filter_blocks</c>,
    /// so index and filter blocks are charged to the shared block cache and this figure stays small.
    /// Without one the CFs keep RocksDB's default of false: the blocks are pinned in the table
    /// readers for every open SST, bounded by nothing, and grow with live SST bytes — measured at
    /// ~8.9% of them on this WAL's shape. That is how it was found (CamusDB fault soaks:
    /// ~3 GB of native memory per node that a 768 MiB shared budget did not move, because
    /// at the time this allocation was outside the budget on both paths).</para>
    ///
    /// <para>Read it next to <see cref="GetBlockCacheUsageBytes"/> and
    /// <see cref="GetMemtableMemoryBytes"/>: those three plus the managed heap account for most of
    /// a node's resident set, and only this one is unbounded by configuration today.</para>
    ///
    /// Fed to <c>raft.wal.table_readers_memory</c>.
    /// </summary>
    internal long GetTableReadersMemoryBytes() => SumAllColumnFamilyProperty("rocksdb.estimate-table-readers-mem");

    /// <summary>
    /// Bytes of memtable memory across every column family (<c>rocksdb.cur-size-all-mem-tables</c>),
    /// including the immutable memtables still awaiting flush. Bounded by the shared
    /// WriteBufferManager when the host injects one, so this is the half of the native footprint a
    /// budget does control. Fed to <c>raft.wal.memtable_memory</c>.
    /// </summary>
    internal long GetMemtableMemoryBytes() => SumAllColumnFamilyProperty("rocksdb.cur-size-all-mem-tables");

    /// <summary>
    /// Bytes resident in the block cache backing this engine (<c>rocksdb.block-cache-usage</c>).
    /// Read once at the database level rather than summed per column family: the cache is shared by
    /// every CF — and, under <see cref="RocksDbSharedResources"/>, by the host's other databases too
    /// — so each CF reports the same whole-cache figure and summing would multiply it by the CF
    /// count. Fed to <c>raft.wal.block_cache_usage</c>.
    /// </summary>
    internal long GetBlockCacheUsageBytes() => ReadIntegerProperty("rocksdb.block-cache-usage");

    /// <summary>
    /// Bytes in the block cache that cannot be evicted (<c>rocksdb.block-cache-pinned-usage</c>) —
    /// blocks held by live iterators and, where a build enables it, pinned index/filter blocks. A
    /// pinned figure approaching the cache budget means the cache cannot make room and reads will
    /// go to disk regardless of its size. Database-level for the same reason as
    /// <see cref="GetBlockCacheUsageBytes"/>. Fed to <c>raft.wal.block_cache_pinned_usage</c>.
    /// </summary>
    internal long GetBlockCachePinnedUsageBytes() => ReadIntegerProperty("rocksdb.block-cache-pinned-usage");

    /// <summary>
    /// Logs once, at open, when a shared WriteBufferManager budget cannot hold the flush unit the
    /// shard tuning asks for. RocksDB flushes whichever memtable is oldest in the database that
    /// trips the budget, and this WAL trips it far more often than a co-hosted store (one write per
    /// Raft batch), so an undersized budget quietly replaces the configured 64 MB × merge-2 unit
    /// with a few-megabyte one — every flush in the 2026-09-10 write probes was budget-forced at
    /// ~6 MB. The floor layout keeps write amplification at ~1 regardless, but entries that would
    /// have died in memory then reach disk once; the operator should know which regime they run in.
    /// </summary>
    private void WarnIfSharedBudgetStarvesFlushUnit(RocksDbSharedResources? sharedResources, RocksDbWalTuning tuning)
    {
        if (sharedResources is null)
            return;

        long budget;
        try
        {
            budget = (long)(ulong)Native.Instance.rocksdb_write_buffer_manager_buffer_size(sharedResources.WriteBufferManagerHandle);
        }
        catch (Exception)
        {
            return;
        }

        // One flush unit for a single active shard plus one memtable of headroom for whatever
        // shares the budget; below this the shard memtable is flushed on the budget's cadence,
        // never on its own size.
        long flushUnit = tuning.ShardWriteBufferSizeBytes * tuning.ShardMinWriteBufferNumberToMerge;
        long needed = flushUnit + tuning.ShardWriteBufferSizeBytes;

        if (budget > 0 && budget < needed)
            logger.LogWarning(
                "RocksDB WAL at '{Path}': the shared memtable budget ({BudgetMb} MB) is below the shard flush unit plus headroom ({NeededMb} MB); RocksDB will flush the Raft log on the budget's cadence instead of at {FlushUnitMb} MB, so entries that would die in memory reach disk once. Raise the shared memtable budget or lower the shard write-buffer tuning",
                enginePath, budget >> 20, needed >> 20, flushUnit >> 20);
    }

    private long ReadIntegerProperty(string property)
    {
        if (engineClosed)
            return 0;

        try
        {
            using EngineLease lease = AcquireEngine();
            return long.TryParse(db.GetProperty(property), out long value) ? value : 0;
        }
        catch (Exception)
        {
            return 0;
        }
    }

    /// <summary>
    /// Sums a per-CF integer RocksDB property over the shard column families. A closed/failing
    /// engine reports 0 (no reclaim evidence, not "healthy"), like the stall readers above.
    /// </summary>
    /// <summary>
    /// Sums a per-CF integer RocksDB property over <b>every</b> column family this engine opens —
    /// <c>default</c>, <c>metadata</c> and the eight shards — rather than the shards alone, because
    /// the memory properties are asked as "what does this engine hold", and index/filter memory for
    /// the metadata CF counts against the same container. A closed or failing engine reports 0, like
    /// the readers above; a CF that cannot be resolved contributes 0 rather than failing the sum.
    /// </summary>
    private long SumAllColumnFamilyProperty(string property)
    {
        if (engineClosed)
            return 0;

        try
        {
            using EngineLease lease = AcquireEngine();
            long sum = 0;

            foreach (string name in AllColumnFamilyNames())
            {
                try
                {
                    ColumnFamilyHandle cf = db.GetColumnFamily(name);
                    if (long.TryParse(db.GetProperty(property, cf), out long value))
                        sum += value;
                }
                catch (Exception)
                {
                    // A CF the engine no longer exposes holds no memory this sum can attribute.
                }
            }

            return sum;
        }
        catch (Exception)
        {
            return 0;
        }
    }

    /// <summary>Every column-family name this engine opens, in <see cref="OpenEngine"/>'s order.</summary>
    private static IEnumerable<string> AllColumnFamilyNames()
    {
        yield return "default";
        yield return "metadata";

        for (int i = 0; i < MaxShards; i++)
            yield return "shard" + i;
    }

    private long SumShardProperty(string property)
    {
        if (engineClosed)
            return 0;

        try
        {
            using EngineLease lease = AcquireEngine();
            long sum = 0;
            for (int i = 0; i < MaxShards; i++)
            {
                ColumnFamilyHandle cf = db.GetColumnFamily("shard" + i);
                if (long.TryParse(db.GetProperty(property, cf), out long value))
                    sum += value;
            }
            return sum;
        }
        catch (Exception)
        {
            return 0;
        }
    }

    /// <summary>
    /// Test-only: forces a memtable switch on every column family that holds data, which makes RocksDB
    /// create a fresh WAL file. On a full volume that creation fails and the engine latches the
    /// unrecoverable error this recovery region exists for. Throws the engine's error to the caller.
    /// </summary>
    internal void FlushMemTablesForTesting() => FlushMemTablesForTesting(wait: false);

    /// <summary>
    /// Test seam: flushes only the metadata column family, synchronously — the flush
    /// <see cref="NoteShardBytesWritten"/> schedules in production. It closes the live log for the
    /// metadata CF while the shard rows stay in it, which is the shape the lost-tail tests need.
    /// </summary>
    internal void FlushMetadataForTesting()
    {
        using EngineLease lease = AcquireEngine();

        FlushOptions flushOptions = new();
        Native.Instance.rocksdb_flushoptions_set_wait(flushOptions.Handle, 1);
        Native.Instance.rocksdb_flush_cf(db.Handle, flushOptions.Handle, metadataColumnFamily.Handle);
    }

    /// <summary>
    /// Test-only flush with an explicit wait flag. <paramref name="wait"/> = true blocks until the
    /// memtables are written as SST files, so a test can then read file-level stats
    /// (<see cref="GetShardLiveSstBytes"/>) deterministically; the default (false) preserves the
    /// fire-and-forget switch the ENOSPC recovery tests rely on.
    /// </summary>
    internal void FlushMemTablesForTesting(bool wait)
    {
        using EngineLease lease = AcquireEngine();
        FlushOptions flushOptions = new();
        Native.Instance.rocksdb_flushoptions_set_wait(flushOptions.Handle, (byte)(wait ? 1 : 0));

        Native.Instance.rocksdb_flush_cf(db.Handle, flushOptions.Handle, metadataColumnFamily.Handle);
        Native.Instance.rocksdb_flush_cf(db.Handle, flushOptions.Handle, db.GetColumnFamily("default").Handle);

        for (int i = 0; i < MaxShards; i++)
            Native.Instance.rocksdb_flush_cf(db.Handle, flushOptions.Handle, db.GetColumnFamily("shard" + i).Handle);
    }

    /// <summary>
    /// Test-only: creates a RocksDB checkpoint of the engine at <paramref name="directory"/> without a
    /// memtable flush, so the checkpoint must take its rows from the write-ahead logs. Kommander takes
    /// no engine checkpoint in production. The seam proves that a checkpoint stays correct while an
    /// older log is open.
    /// </summary>
    internal void CreateCheckpointForTesting(string directory)
    {
        using EngineLease lease = AcquireEngine();
        using Checkpoint checkpoint = db.Checkpoint();
        checkpoint.Save(directory, ulong.MaxValue);
    }

    /// <summary>
    /// Retrieves the column family handle for the specified partition ID from the internal collection,
    /// creating and storing it lazily if it does not already exist.
    /// </summary>
    /// <param name="partitionId">
    /// The ID of the partition for which the column family handle is to be retrieved.
    /// </param>
    /// <returns>
    /// The instance of <see cref="ColumnFamilyHandle"/> corresponding to the specified partition.
    /// </returns>
    private ColumnFamilyHandle GetColumnFamily(int partitionId)
    {
        Lazy<ColumnFamilyHandle> lazy = families.GetOrAdd(partitionId, GetColumnFamilyHandle);
        return lazy.Value;
    }

    /// <summary>
    /// Retrieves a lazy-loaded column family handle for the specified partition ID.
    /// </summary>
    /// <param name="arg">
    /// The ID of the partition for which the column family handle is to be retrieved.
    /// </param>
    /// <returns>
    /// A lazy-loaded instance of <see cref="ColumnFamilyHandle"/> corresponding to the specified partition.
    /// </returns>
    private Lazy<ColumnFamilyHandle> GetColumnFamilyHandle(int arg)
    {
        return new(() =>
        {
            int shardId = arg % MaxShards;
            return db.GetColumnFamily("shard" + shardId);
        });
    }

    /// <summary>
    /// Reads all logs from the Write-Ahead Log (WAL) for the specified partition.
    /// </summary>
    /// <param name="partitionId">
    /// The ID of the partition from which to read the logs.
    /// </param>
    /// <returns>
    /// A list of <see cref="RaftLog"/> instances representing the logs read from the specified partition.
    /// </returns>
    public List<RaftLog> ReadLogs(int partitionId)
    {
        try
        {
            using EngineLease lease = AcquireEngine();

            List<RaftLog> result = [];

            ColumnFamilyHandle columnFamilyHandle = GetColumnFamily(partitionId);

            // O(1) point lookup — the replay floor is persisted in the metadata CF and kept in sync with every
            // checkpoint write, so restore no longer pays a reverse scan of the post-checkpoint tail.
            long lastCheckpoint = GetLastCheckpointFromMeta(partitionId);

            long commitFrontier = GetCommitFrontier(partitionId);

            // Bounded at the partition so the step past its last row stops there, even when a run of
            // tombstones (a truncated suffix) lies beyond it. Async I/O: restore replays the whole tail.
            using BoundedIterator bounded = NewPartitionBoundedIterator(columnFamilyHandle, partitionId, asyncIO: true);
            Iterator iterator = bounded.Iterator!;

            // Rows below the compaction floor are logically deleted even where they are still physically
            // present (the floor layout reclaims whole files, not rows), so the read starts at the floor.
            long startLogId = Math.Max(Math.Max(0, lastCheckpoint), GetCompactionFloor(partitionId));
            Span<byte> seekKey = stackalloc byte[LogKeyWidth];
            BuildLogKey(seekKey, partitionId, startLogId);
            iterator.Seek(seekKey);

            Span<byte> partitionPrefix = stackalloc byte[PartitionPrefixWidth];
            BuildPartitionPrefix(partitionPrefix, partitionId);

            while (!IteratorEnded(iterator))
            {
                if (!iterator.GetKeySpan().StartsWith(partitionPrefix))
                    break;

                ReadLogFromWire(iterator.GetValueSpan(), out RaftLogWireView view);

                if (view.Partition != partitionId || view.Id < lastCheckpoint)
                {
                    iterator.Next();
                    continue;
                }

                result.Add(ToRaftLog(view, commitFrontier));

                iterator.Next();
            }

            return result;
        }
        catch (Exception ex) when (LatchIfCorruption(ex))
        {
            throw;
        }
    }

    /// <summary>
    /// Reads up to <paramref name="maxEntries"/> logs for <paramref name="partitionId"/> with id ≥
    /// <paramref name="startLogIndex"/>, sorted ascending. The iterator stops advancing once
    /// <paramref name="maxEntries"/> rows have been read so large tails are not scanned in full.
    /// </summary>
    public List<RaftLog> ReadLogsRange(int partitionId, long startLogIndex, int maxEntries = int.MaxValue)
        => ReadLogsRange(partitionId, startLogIndex, maxEntries, long.MaxValue);

    /// <summary>
    /// Byte-budgeted range read. The budget is checked against <c>view.Log.Length</c> BEFORE
    /// <see cref="ToRaftLog"/> materializes the payload, so an over-budget entry costs a wire-view
    /// decode but never a managed copy — the point of the budget is to bound that allocation.
    /// </summary>
    public List<RaftLog> ReadLogsRange(int partitionId, long startLogIndex, int maxEntries, long maxBytes)
    {
        try
        {
            using EngineLease lease = AcquireEngine();

            // Presize when the caller supplied a sane bound (the common case: a bounded backfill batch),
            // so a full batch does not walk the doubling sequence. An unbounded/absurd limit falls back
            // to the default growth rather than reserving for entries that may not exist.
            List<RaftLog> result = maxEntries is > 0 and <= 1024 ? new(maxEntries) : [];

            ColumnFamilyHandle columnFamilyHandle = GetColumnFamily(partitionId);

            long commitFrontier = GetCommitFrontier(partitionId);

            // Bounded at the partition (see ReadLogs). Async I/O: a backfill batch usually reads a lagging
            // follower's range, which is often cold in SST files rather than in the memtable.
            using BoundedIterator bounded = NewPartitionBoundedIterator(columnFamilyHandle, partitionId, asyncIO: true);
            Iterator iterator = bounded.Iterator!;

            // Clamped at the compaction floor: a backfill request for ids below it reads exactly what
            // it read when those rows were physically deleted — nothing — so the caller's
            // "compacted, needs a snapshot" decision is unchanged by the floor layout.
            Span<byte> seekKey = stackalloc byte[LogKeyWidth];
            BuildLogKey(seekKey, partitionId, Math.Max(Math.Max(0, startLogIndex), GetCompactionFloor(partitionId)));
            iterator.Seek(seekKey);

            Span<byte> partitionPrefix = stackalloc byte[PartitionPrefixWidth];
            BuildPartitionPrefix(partitionPrefix, partitionId);

            long payloadBytes = 0;

            while (!IteratorEnded(iterator))
            {
                if (!iterator.GetKeySpan().StartsWith(partitionPrefix))
                    break;

                ReadLogFromWire(iterator.GetValueSpan(), out RaftLogWireView view);

                if (view.Partition != partitionId || view.Id < startLogIndex)
                {
                    iterator.Next();
                    continue;
                }

                // At-least-one-entry rule: the budget stops a batch, never the first entry —
                // an entry larger than the whole budget must still ship or the follower stalls.
                if (result.Count > 0 && payloadBytes + view.Log.Length > maxBytes)
                    break;

                payloadBytes += view.Log.Length;
                result.Add(ToRaftLog(view, commitFrontier));

                iterator.Next();

                if (result.Count >= maxEntries)
                    break;
            }

            return result;
        }
        catch (Exception ex) when (LatchIfCorruption(ex))
        {
            throw;
        }
    }

    /// <summary>
    /// Writes a set of logs to the Write-Ahead Log (WAL) for the specified partitions.
    /// </summary>
    /// <param name="logs">
    /// A list of tuples where each tuple contains a partition ID (int) and a list of
    /// <see cref="RaftLog"/> instances to be written to that partition.
    /// </param>
    /// <returns>
    /// Returns a <see cref="RaftOperationStatus"/> indicating the status of the write operation:
    /// <see cref="RaftOperationStatus.Success"/> if the operation succeeds,
    /// <see cref="RaftOperationStatus.Errored"/> if there is an issue during the operation.
    /// </returns>
    public RaftOperationStatus Write(List<(int, List<RaftLog>)> logs) => Write(logs, sync: true);

    /// <inheritdoc/>
    /// <remarks>
    /// When <paramref name="sync"/> is <see langword="false"/> the batch is written with
    /// <see cref="NonSynchronousWriteOptions"/> (<c>SetSync(false)</c>), so RocksDB appends it to the WAL
    /// without an fsync; the next <c>SetSync(true)</c> write flushes the shared WAL up to and including it,
    /// making prior sync-off writes durable. When this instance was constructed with <c>syncWrites=false</c>
    /// every write is already non-sync, so <paramref name="sync"/> has no additional effect.
    /// </remarks>
    public RaftOperationStatus Write(List<(int, List<RaftLog>)> logs, bool sync) => Write(logs, sync, acknowledgedPresence: null);

    /// <inheritdoc/>
    /// <remarks>
    /// The acknowledged-presence watermarks are staged into the same <see cref="WriteBatch"/> as the
    /// rows (and the frontier and checkpoint puts), so they land atomically with the entries they
    /// describe and cost no write of their own. See the persisted acknowledged-presence region.
    /// </remarks>
    public RaftOperationStatus Write(List<(int, List<RaftLog>)> logs, bool sync, IReadOnlyDictionary<int, long>? acknowledgedPresence)
    {
        RaftOperationStatus status = WriteCore(logs, sync, acknowledgedPresence);

        if (status == RaftOperationStatus.Errored && TryRecoverEngineAfterFailure())
            status = WriteCore(logs, sync, acknowledgedPresence);

        if (status == RaftOperationStatus.Success)
            NoteStorageSuccess();

        return status;
    }

    /// <summary>
    /// The body of <see cref="Write(List{ValueTuple{int, List{RaftLog}}}, bool)"/>, run under the engine
    /// lease. Never reopens the engine itself: a failure is recorded and reported as Errored, and the
    /// public wrapper decides about recovery after the lease is released.
    /// </summary>
    private RaftOperationStatus WriteCore(List<(int, List<RaftLog>)> logs, bool sync, IReadOnlyDictionary<int, long>? acknowledgedPresence)
    {
        WriteOptions effectiveOptions = sync ? writeOptions : NonSynchronousWriteOptions;

        // Checkpoint-bearing batches read-modify-write the persisted last-checkpoint metadata and must be
        // fully exclusive; plain appends only need exclusion against the scan+delete ops, so they share
        // the read lock and keep RocksDB's group commit across workers — see writeGuard.
        bool exclusive = ContainsCommittedCheckpoint(logs);

        // Committed markers advance the frontier: see commitFrontierLocks.
        int[]? advancing = PartitionsWithCommitMarkers(logs);

        try
        {
            using EngineLease lease = AcquireEngineForWrite();

            if (exclusive)
                writeGuard.EnterWriteLock();
            else
                writeGuard.EnterReadLock();

            int frontierLocksHeld = 0;

            void ReleaseFrontierLocks()
            {
                while (frontierLocksHeld > 0)
                    Monitor.Exit(CommitFrontierLock(advancing![--frontierLocksHeld]));
            }

            try
            {
            if (advancing is not null)
            {
                for (; frontierLocksHeld < advancing.Length; frontierLocksHeld++)
                    Monitor.Enter(CommitFrontierLock(advancing[frontierLocksHeld]));
            }

            if (acknowledgedPresence is null && logs is [{ Item2.Count: 1 } _]) // fast path
            {
                RaftLog log = logs[0].Item2[0];
                int partitionId = logs[0].Item1;

                ColumnFamilyHandle columnFamilyHandle = GetColumnFamily(partitionId);

                if (log.Type == RaftLogType.CommittedCheckpoint)
                {
                    // Promote the single-put fast path to a 2-op batch so the log entry and the persisted
                    // last-checkpoint id land atomically (RocksDB applies a batch all-or-nothing). A
                    // late/duplicate lower checkpoint never regresses the recorded id.
                    long currentFloor = GetLastCheckpointFromMeta(partitionId);

                    using WriteBatch checkpointBatch = new();
                    PutLogToBatch(checkpointBatch, partitionId, log, columnFamilyHandle);

                    // The persisted id is a COMMITTED/COMPACTED certificate for its whole prefix (restore
                    // frontier seeding, the drain's compacted-below-floor skip, and compaction all trust it),
                    // so it may only advance over ids that are present and resolved here. A checkpoint row
                    // that lands over a replication gap must land as a plain row: raising the id across the
                    // gap certified entries this node never held, the applier then skipped them as
                    // "compacted", and compaction erased them before they were ever delivered. Raising it over
                    // a row whose commit marker this node lost made the next restart skip that row for good.
                    if (log.Id > currentFloor)
                        StageLastCheckpointAdvance(
                            checkpointBatch, partitionId, columnFamilyHandle, currentFloor, log.Id,
                            GetCommitFrontier(partitionId), new Dictionary<long, RaftLogType> { [log.Id] = log.Type });

                    WriteAttested(checkpointBatch, effectiveOptions);
                    NoteRowLanded(partitionId, log.Id, log.Type);
                    RaiseMaxLogCache(partitionId, log.Id);

                    return RaftOperationStatus.Success;
                }

                if (log.Type == RaftLogType.Committed)
                {
                    long frontier = GetCommitFrontier(partitionId);

                    // Duplicate marker for an id the durable frontier already certifies: nothing to write.
                    if (log.Id <= frontier)
                        return RaftOperationStatus.Success;

                    long passedCheckpoint = -1;
                    (long advanced, bool absorbed) = TryAdvanceFrontierFor(
                        partitionId, columnFamilyHandle, frontier, log, stagedRows: null, ref passedCheckpoint);

                    if (absorbed)
                    {
                        // The whole commit is one small metadata put instead of a full-payload row
                        // rewrite — the write-amplification fix this frontier exists for.
                        PutAttested(CommitFrontierKey(partitionId), Encoding.UTF8.GetBytes(advanced.ToString()),
                                    metadataColumnFamily, effectiveOptions);
                        NoteFrontierAdvance(partitionId, frontier, advanced, passedCheckpoint);
                        CommitMarkersAbsorbed++;
                        return RaftOperationStatus.Success;
                    }

                    if (advanced > frontier)
                    {
                        // Partial catch-up: the marker still writes its full row, but the certified
                        // prefix advance is persisted alongside it so re-anchoring converges. The row
                        // stands above the new frontier, which proves nothing about it.
                        using WriteBatch commitBatch = new();
                        PutLogToBatch(commitBatch, partitionId, log, columnFamilyHandle);
                        PutCommitFrontierToBatch(commitBatch, partitionId, advanced);
                        WriteAttested(commitBatch, effectiveOptions);
                        NoteFrontierAdvance(partitionId, frontier, advanced, passedCheckpoint);
                        RaiseMaxLogCache(partitionId, log.Id);
                        return RaftOperationStatus.Success;
                    }

                    // No advance (unresolved gap / divergent term / absent row): plain full-row write.
                }

                Span<byte> buffer = stackalloc byte[LogKeyWidth];
                BuildLogKey(buffer, partitionId, log.Id);

                // RocksDB copies the value synchronously inside Put, so the rented/stack buffer is safe to
                // release as soon as the call returns. The stackalloc is evaluated only when nothing was
                // rented (?? short-circuits), so small and large messages never both reserve a buffer.
                // Serialization is hand-rolled straight from the RaftLog — see MeasureLogEntry.
                int size = MeasureLogEntry(partitionId, log, out int logTypeByteCount);
                byte[]? rented = size > StackallocThreshold ? ArrayPool<byte>.Shared.Rent(size) : null;
                Span<byte> valueBuffer = (rented ?? stackalloc byte[StackallocThreshold])[..size];
                try
                {
                    WriteLogEntry(valueBuffer, partitionId, log, logTypeByteCount);
                    PutAttested(buffer, valueBuffer, columnFamilyHandle, effectiveOptions);
                }
                finally
                {
                    if (rented is not null)
                        ArrayPool<byte>.Shared.Return(rented);
                }

                NoteRowLanded(partitionId, log.Id, log.Type);
                NoteShardBytesWritten(size);
                RaiseMaxLogCache(partitionId, log.Id);

                return RaftOperationStatus.Success;
            }
            
            Dictionary<ColumnFamilyHandle, Dictionary<int, List<RaftLog>>> plan = new();

            // Highest CommittedCheckpoint id seen per partition in this batch; used to stage the persisted
            // last-checkpoint update into the SAME WriteBatch as the log puts (atomic).
            Dictionary<int, long> checkpointMaxByPartition = new();

            // Types staged in THIS batch per checkpoint-bearing partition. The walk that decides the
            // last-checkpoint advance below reads the CF with an iterator, which cannot see rows still
            // staged in the write batch, so a staged id counts with its staged type (the last one wins,
            // as it does in the write batch). Collected only on the (rare, exclusive) checkpoint path
            // to keep the plain-append path allocation-free.
            Dictionary<int, Dictionary<long, RaftLogType>>? stagedTypesByPartition = exclusive ? new() : null;

            // Copy-on-second-sight: a partition that appears exactly once (the overwhelmingly common
            // shape of a scheduler group batch) stores the CALLER'S list in the plan directly — the
            // plan is only read below, and the caller owns the batch until Write returns. Only when
            // the same partition appears again is an owned merged copy materialized; ownedLists
            // (reference-identity set, lazily allocated) records which stored lists we own.
            HashSet<List<RaftLog>>? ownedLists = null;

            foreach ((int partitionId, List<RaftLog> raftLog) log in logs)
            {
                ColumnFamilyHandle columnFamilyHandle = GetColumnFamily(log.partitionId);

                foreach (RaftLog entry in log.raftLog)
                {
                    if (entry.Type == RaftLogType.CommittedCheckpoint &&
                        entry.Id > checkpointMaxByPartition.GetValueOrDefault(log.partitionId, -1))
                        checkpointMaxByPartition[log.partitionId] = entry.Id;

                    if (stagedTypesByPartition is not null)
                    {
                        if (!stagedTypesByPartition.TryGetValue(log.partitionId, out Dictionary<long, RaftLogType>? staged))
                            stagedTypesByPartition[log.partitionId] = staged = [];
                        staged[entry.Id] = entry.Type;
                    }
                }

                if (plan.TryGetValue(columnFamilyHandle, out Dictionary<int, List<RaftLog>>? raftLogsPerPartition))
                {
                    if (raftLogsPerPartition.TryGetValue(log.partitionId, out List<RaftLog>? raftLogs))
                    {
                        ownedLists ??= [];
                        if (!ownedLists.Contains(raftLogs))
                        {
                            List<RaftLog> owned = new(raftLogs.Count + log.raftLog.Count);
                            owned.AddRange(raftLogs);
                            raftLogsPerPartition[log.partitionId] = owned;
                            ownedLists.Add(owned);
                            raftLogs = owned;
                        }

                        raftLogs.AddRange(log.raftLog);
                    }
                    else
                        raftLogsPerPartition.Add(log.partitionId, log.raftLog);
                }
                else
                {
                    raftLogsPerPartition = new() { { log.partitionId, log.raftLog } };
                    plan.Add(columnFamilyHandle, raftLogsPerPartition);
                }
            }
            
            using WriteBatch writeBatch = new();

            // Frontier advances computed while staging (absorbed commit markers + checkpoint seeds),
            // applied to the cache only after db.Write succeeds. Lazily allocated: a propose-only
            // batch (the hot leader path) never touches it.
            Dictionary<int, long>? frontierAdvances = null;
            long markersAbsorbedThisCall = 0;
            long shardBytesStaged = 0;

            // Highest id staged as a row per partition (absorbed markers stage no row), for the
            // max-log cache raise after the batch lands.
            Dictionary<int, long>? stagedMaxByPartition = null;

            // What each partition's part of the batch changes about the rows its frontier proves, noted
            // once the batch lands. Null for the common append, whose rows all stand above the frontier.
            List<LandedRows>? landed = null;

            foreach ((ColumnFamilyHandle key, Dictionary<int, List<RaftLog>> raftLogs) in plan)
            {
                foreach (KeyValuePair<int, List<RaftLog>> kv in raftLogs)
                {
                    int partitionId = kv.Key;
                    long frontier = GetCommitFrontier(partitionId);
                    long pendingFrontier = frontier;

                    long passedCheckpoint = -1;
                    long lowestStaged = long.MaxValue;

                    // Rows staged in THIS batch, with their types: the frontier probes read the CF,
                    // which cannot see rows still staged in the write batch, so staged rows count via
                    // this map. A later staging of the same id replaces its type, mirroring RocksDB's
                    // last-put-wins within a batch.
                    Dictionary<long, RaftLogType>? stagedRows = null;

                    // One batched read of the markers' target headers instead of a point read per marker.
                    using MarkerHeaderPrefetch? prefetched = PrefetchMarkerHeaders(partitionId, key, kv.Value, frontier);

                    foreach (RaftLog log in kv.Value)
                    {
                        if (log.Type == RaftLogType.Committed)
                        {
                            // Marker already certified by the (pending) frontier: nothing to stage.
                            if (log.Id <= pendingFrontier)
                                continue;

                            (long advanced, bool absorbed) = TryAdvanceFrontierFor(
                                partitionId, key, pendingFrontier, log, stagedRows, ref passedCheckpoint, prefetched);
                            pendingFrontier = advanced;
                            if (absorbed)
                            {
                                markersAbsorbedThisCall++;
                                continue;
                            }
                        }

                        shardBytesStaged += PutLogToBatch(writeBatch, partitionId, log, key);

                        stagedMaxByPartition ??= new();
                        if (log.Id > stagedMaxByPartition.GetValueOrDefault(partitionId, -1))
                            stagedMaxByPartition[partitionId] = log.Id;

                        (stagedRows ??= [])[log.Id] = log.Type;
                        lowestStaged = Math.Min(lowestStaged, log.Id);
                    }

                    if (pendingFrontier > frontier)
                        (frontierAdvances ??= new())[partitionId] = pendingFrontier;

                    if (pendingFrontier > frontier || lowestStaged <= frontier)
                        (landed ??= []).Add(new LandedRows(partitionId, frontier, pendingFrontier, passedCheckpoint, stagedRows));
                }
            }

            // Stage the persisted last-checkpoint update for any partition that committed a checkpoint in
            // this batch, so it is durable atomically with the log entries. An out-of-order lower
            // checkpoint cannot regress the recorded id. The advance stops at the first id that is absent
            // or unresolved here (see the fast-path comment): the row itself still lands, and a later
            // checkpoint re-attempts the advance.
            foreach ((int partitionId, long batchMaxCheckpoint) in checkpointMaxByPartition)
            {
                long currentFloor = GetLastCheckpointFromMeta(partitionId);
                if (batchMaxCheckpoint <= currentFloor)
                    continue;

                // The frontier this batch is about to persist covers the markers it absorbed, which
                // stage no row of their own.
                long frontier = frontierAdvances is not null && frontierAdvances.TryGetValue(partitionId, out long advanced)
                    ? advanced
                    : GetCommitFrontier(partitionId);

                StageLastCheckpointAdvance(
                    writeBatch, partitionId, GetColumnFamily(partitionId), currentFloor, batchMaxCheckpoint,
                    frontier, stagedTypesByPartition![partitionId]);
            }

            if (frontierAdvances is not null)
            {
                foreach ((int partitionId, long value) in frontierAdvances)
                    PutCommitFrontierToBatch(writeBatch, partitionId, value);
            }

            // The acknowledged-presence watermarks land in the same batch as the rows they describe, so
            // "this node reported id N as durably held" and "the row for N is on disk" become true in
            // one atomic step — a torn tail can lose both or neither. That same atomicity is why the
            // watermark cannot expose a truncation of the live log by itself (the cut takes both); the
            // sync ledger attests this batch's sequence from outside the log right after the write.
            if (acknowledgedPresence is not null)
            {
                foreach ((int partitionId, long value) in acknowledgedPresence)
                {
                    if (value >= 0)
                        PutAckedPresenceToBatch(writeBatch, partitionId, value);
                }
            }

            WriteAttested(writeBatch, effectiveOptions);

            if (landed is not null)
            {
                foreach (LandedRows rows in landed)
                    NoteFrontierAdvance(rows.PartitionId, rows.From, rows.To, rows.PassedCheckpoint);

                // The rows are noted under one frontier lock at a time, after the locks of the advances
                // are released: a partition here can sort below one that is still locked. The write guard
                // stays held, so no checkpoint reads the proof in between.
                ReleaseFrontierLocks();

                foreach (LandedRows rows in landed)
                {
                    if (rows.Rows is not null)
                        NoteRowsLanded(rows.PartitionId, rows.Rows);
                }
            }

            if (acknowledgedPresence is not null)
            {
                foreach ((int partitionId, long value) in acknowledgedPresence)
                {
                    if (value >= 0)
                        ackedPresenceCache[partitionId] = value;
                }
            }

            if (stagedMaxByPartition is not null)
            {
                foreach ((int partitionId, long value) in stagedMaxByPartition)
                    RaiseMaxLogCache(partitionId, value);
            }

            CommitMarkersAbsorbed += markersAbsorbedThisCall;

            NoteShardBytesWritten(shardBytesStaged);

            return RaftOperationStatus.Success;
            }
            catch
            {
                // The batch can be on disk although the write failed (the sync ledger refused it), and
                // nothing then says which rows it left at or below a frontier.
                ReleaseFrontierLocks();

                foreach ((int partitionId, List<RaftLog> _) in logs)
                    ForgetProvenRows(partitionId);

                throw;
            }
            finally
            {
                ReleaseFrontierLocks();

                if (exclusive)
                    writeGuard.ExitWriteLock();
                else
                    writeGuard.ExitReadLock();
            }
        }
        catch (Exception ex)
        {
            logger.LogError("Error during write: {Message}\n{StackTrace}", ex.Message, ex.StackTrace);

            NoteStorageFailure(ex);
            return RaftOperationStatus.Errored;
        }
    }

    /// <summary>
    /// True when any entry in the batch is a <see cref="RaftLogType.CommittedCheckpoint"/>. Such batches
    /// read-modify-write the persisted last-checkpoint metadata inside <see cref="Write(List{ValueTuple{int, List{RaftLog}}}, bool)"/>
    /// and must therefore hold the exclusive side of <see cref="writeGuard"/>; plain appends share the read lock.
    /// </summary>
    private static bool ContainsCommittedCheckpoint(List<(int, List<RaftLog>)> logs)
    {
        foreach ((int _, List<RaftLog> raftLogs) in logs)
        {
            foreach (RaftLog log in raftLogs)
            {
                if (log.Type == RaftLogType.CommittedCheckpoint)
                    return true;
            }
        }

        return false;
    }

    /// <summary>
    /// Adds a serialized RaftLogMessage to the write batch within a specified column family.
    /// </summary>
    /// <param name="writeBatch">
    /// The write batch object used to batch database operations.
    /// </param>
    /// <param name="message">
    /// The RaftLogMessage instance containing the details to be added to the batch.
    /// </param>
    /// <param name="columnFamilyHandle">
    /// The handle to the column family in which the record should be stored.
    /// </param>
    // ── Hand-rolled RaftLogMessage writer ─────────────────────────────────────
    //
    // The append hot paths serialize each entry directly from the RaftLog into the destination
    // span, mirroring the hand-rolled reader (ReadLogFromWire). Going through the generated
    // serializer allocated a RaftLogMessage plus a ByteString wrapper per appended entry solely to
    // flatten it. Byte identity with RaftLogMessage.WriteTo is guaranteed by construction —
    // protobuf's canonical encoding writes fields in ascending field-number order with minimal
    // varints — and pinned by RocksDbSerializeAllocationTests' byte-identity cases.
    //
    // Presence rules match the message the old code built:
    //  * proto3 scalars (1,2,3,4,7,8,9) are omitted when zero;
    //  * `optional` logType (5) / log (6) use explicit presence — written, even when empty,
    //    iff the corresponding RaftLog reference is non-null;
    //  * negative int32s (1,4,7) sign-extend to 64 bits (10-byte varints), like the generated code.

    /// <summary>
    /// Serialized size of the <c>RaftLogMessage</c> encoding of (<paramref name="partitionId"/>,
    /// <paramref name="log"/>), exactly matching the generated <c>CalculateSize</c>.
    /// <paramref name="logTypeByteCount"/> carries the UTF-8 length of <c>LogType</c> (-1 when
    /// absent) so <see cref="WriteLogEntry"/> does not measure the string twice.
    /// </summary>
    internal static int MeasureLogEntry(int partitionId, RaftLog log, out int logTypeByteCount)
    {
        int size = 0;

        if (partitionId != 0)
            size += 1 + VarintSize((ulong)(long)partitionId);
        if (log.Id != 0)
            size += 1 + VarintSize((ulong)log.Id);
        if (log.Term != 0)
            size += 1 + VarintSize((ulong)log.Term);
        if ((int)log.Type != 0)
            size += 1 + VarintSize((ulong)(long)(int)log.Type);

        logTypeByteCount = -1;
        if (log.LogType is not null)
        {
            logTypeByteCount = Encoding.UTF8.GetByteCount(log.LogType);
            size += 1 + VarintSize((ulong)logTypeByteCount) + logTypeByteCount;
        }

        if (log.LogData is not null)
            size += 1 + VarintSize((ulong)log.LogData.Length) + log.LogData.Length;

        if (log.Time.N != 0)
            size += 1 + VarintSize((ulong)(long)log.Time.N);
        if (log.Time.L != 0)
            size += 1 + VarintSize((ulong)log.Time.L);
        if (log.Time.C != 0)
            size += 1 + VarintSize(log.Time.C);

        return size;
    }

    /// <summary>
    /// Writes the canonical protobuf encoding of (<paramref name="partitionId"/>, <paramref name="log"/>)
    /// into <paramref name="destination"/>, which must be exactly <see cref="MeasureLogEntry"/> bytes.
    /// All field tags are single-byte (fields 1–9). <paramref name="logTypeByteCount"/> must be the
    /// value returned by <see cref="MeasureLogEntry"/> for the same log.
    /// </summary>
    internal static void WriteLogEntry(Span<byte> destination, int partitionId, RaftLog log, int logTypeByteCount)
    {
        int pos = 0;

        if (partitionId != 0)
        {
            destination[pos++] = 0x08; // field 1, varint
            WriteVarint(destination, ref pos, (ulong)(long)partitionId);
        }

        if (log.Id != 0)
        {
            destination[pos++] = 0x10; // field 2, varint
            WriteVarint(destination, ref pos, (ulong)log.Id);
        }

        if (log.Term != 0)
        {
            destination[pos++] = 0x18; // field 3, varint
            WriteVarint(destination, ref pos, (ulong)log.Term);
        }

        if ((int)log.Type != 0)
        {
            destination[pos++] = 0x20; // field 4, varint
            WriteVarint(destination, ref pos, (ulong)(long)(int)log.Type);
        }

        if (log.LogType is not null)
        {
            destination[pos++] = 0x2A; // field 5, length-delimited
            WriteVarint(destination, ref pos, (ulong)logTypeByteCount);
            pos += Encoding.UTF8.GetBytes(log.LogType, destination[pos..]);
        }

        if (log.LogData is not null)
        {
            destination[pos++] = 0x32; // field 6, length-delimited
            WriteVarint(destination, ref pos, (ulong)log.LogData.Length);
            log.LogData.CopyTo(destination[pos..]);
            pos += log.LogData.Length;
        }

        if (log.Time.N != 0)
        {
            destination[pos++] = 0x38; // field 7, varint
            WriteVarint(destination, ref pos, (ulong)(long)log.Time.N);
        }

        if (log.Time.L != 0)
        {
            destination[pos++] = 0x40; // field 8, varint
            WriteVarint(destination, ref pos, (ulong)log.Time.L);
        }

        if (log.Time.C != 0)
        {
            destination[pos++] = 0x48; // field 9, varint
            WriteVarint(destination, ref pos, log.Time.C);
        }
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private static int VarintSize(ulong value)
    {
        int size = 1;
        while (value >= 0x80)
        {
            size++;
            value >>= 7;
        }

        return size;
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private static void WriteVarint(Span<byte> destination, ref int pos, ulong value)
    {
        while (value >= 0x80)
        {
            destination[pos++] = (byte)(value | 0x80);
            value >>= 7;
        }

        destination[pos++] = (byte)value;
    }

    /// <summary>
    /// Serializes (<paramref name="partitionId"/>, <paramref name="log"/>) via the hand-rolled
    /// writer and stages it into <paramref name="writeBatch"/> — the allocation-free counterpart of
    /// <see cref="PutToBatch"/> used by the append hot paths, so no RaftLogMessage/ByteString
    /// intermediates exist per entry. WriteBatch.Put copies the value synchronously, so the
    /// rented/stack buffer is safe to release as soon as the call returns.
    /// </summary>
    private static int PutLogToBatch(WriteBatch writeBatch, int partitionId, RaftLog log, ColumnFamilyHandle columnFamilyHandle)
    {
        Span<byte> keyBuffer = stackalloc byte[LogKeyWidth];
        BuildLogKey(keyBuffer, partitionId, log.Id);

        int size = MeasureLogEntry(partitionId, log, out int logTypeByteCount);
        byte[]? rented = size > StackallocThreshold ? ArrayPool<byte>.Shared.Rent(size) : null;
        Span<byte> valueBuffer = (rented ?? stackalloc byte[StackallocThreshold])[..size];
        try
        {
            WriteLogEntry(valueBuffer, partitionId, log, logTypeByteCount);
            writeBatch.Put(keyBuffer, valueBuffer, cf: columnFamilyHandle);
        }
        finally
        {
            if (rented is not null)
                ArrayPool<byte>.Shared.Return(rented);
        }

        return size;
    }

    /// <summary>
    /// Accounts shard-row bytes just written and, once a flush unit has accumulated, flushes the
    /// metadata column family (asynchronously) so RocksDB can release the write-ahead logs its
    /// tiny, never-full memtable would otherwise pin — see <see cref="metadataFlushEveryBytes"/>.
    /// Called with the engine lease held. A flush that cannot be scheduled is logged at Debug and
    /// retried at the next threshold; it affects disk footprint and restart replay, never data.
    /// </summary>
    private void NoteShardBytesWritten(long bytes)
    {
        if (bytes <= 0)
            return;

        long total = Interlocked.Add(ref shardBytesSinceMetadataFlush, bytes);
        if (total < metadataFlushEveryBytes)
            return;

        if (Interlocked.CompareExchange(ref shardBytesSinceMetadataFlush, 0, total) != total)
            return;

        try
        {
            FlushOptions flushOptions = new();
            Native.Instance.rocksdb_flushoptions_set_wait(flushOptions.Handle, 0);
            Native.Instance.rocksdb_flush_cf(db.Handle, flushOptions.Handle, metadataColumnFamily.Handle);
        }
        catch (Exception ex)
        {
            if (logger.IsEnabled(LogLevel.Debug))
                logger.LogDebug("RocksDB WAL at '{Path}': metadata flush to release write-ahead logs could not be scheduled: {Message}", enginePath, ex.Message);
        }
    }

    private static void PutToBatch(WriteBatch writeBatch, RaftLogMessage message, ColumnFamilyHandle columnFamilyHandle)
    {
        Span<byte> buffer = stackalloc byte[LogKeyWidth];
        BuildLogKey(buffer, message.Partition, message.Id);

        // WriteBatch.Put copies the value synchronously, so the rented/stack buffer is safe to release
        // as soon as the call returns. The stackalloc is evaluated only when nothing was rented
        // (?? short-circuits), so small and large messages never both reserve a buffer.
        int size = message.CalculateSize();
        byte[]? rented = size > StackallocThreshold ? ArrayPool<byte>.Shared.Rent(size) : null;
        Span<byte> valueBuffer = (rented ?? stackalloc byte[StackallocThreshold])[..size];
        try
        {
            SerializeInto(message, valueBuffer);
            writeBatch.Put(buffer, valueBuffer, cf: columnFamilyHandle);
        }
        finally
        {
            if (rented is not null)
                ArrayPool<byte>.Shared.Return(rented);
        }
    }

    /// <summary>
    /// Retrieves the maximum log ID from the Write-Ahead Log (WAL) for the specified partition.
    /// </summary>
    /// <param name="partitionId">
    /// The ID of the partition from which to retrieve the maximum log ID.
    /// </param>
    /// <returns>
    /// The ID of the maximum log stored in the specified partition. Returns 0 if no logs exist for the partition.
    /// </returns>
    public long GetMaxLog(int partitionId)
    {
        try
        {
            using EngineLease lease = AcquireEngine();

            long floor = GetCompactionFloor(partitionId);

            if (maxLogCache.TryGetValue(partitionId, out PartitionMaxLog? cached))
                return ClampMaxLogAtFloor(Volatile.Read(ref cached.Value), floor);

            // A miss computes the value under the EXCLUSIVE guard: no append can land rows between the
            // scan and the store (an append raises the cached value only after its own rows landed, and
            // only when a value is cached), and no truncation can remove rows between them. The scan is
            // the reverse seek this method always ran; it is now paid once per invalidation instead of
            // once per call — see maxLogCache.
            writeGuard.EnterWriteLock();
            try
            {
                if (maxLogCache.TryGetValue(partitionId, out cached))
                    return ClampMaxLogAtFloor(cached.Value, floor);

                long max = ScanMaxLogId(partitionId);
                maxLogCache[partitionId] = new PartitionMaxLog(max);
                return ClampMaxLogAtFloor(max, floor);
            }
            finally
            {
                writeGuard.ExitWriteLock();
            }
        }
        catch (Exception ex) when (LatchIfCorruption(ex))
        {
            throw;
        }
    }

    /// <summary>
    /// The highest physically present log id of a partition (0 when it holds no row), found with a
    /// reverse seek from the partition's upper bound. Not clamped at the compaction floor; callers do
    /// that at read time. Must run where no append or truncation can interleave — see
    /// <see cref="GetMaxLog"/>.
    /// </summary>
    private long ScanMaxLogId(int partitionId)
    {
        ColumnFamilyHandle columnFamilyHandle = GetColumnFamily(partitionId);

        using Iterator? iterator = db.NewIterator(cf: columnFamilyHandle);
        SeekToLastPartitionKey(iterator, partitionId);

        // The key alone carries the id, so the last key in the partition answers this without reading
        // (and copying) a single value.
        return !IteratorEnded(iterator) && KeyBelongsToPartition(iterator.GetKeySpan(), partitionId)
            ? ParseLogIdFromKey(iterator.GetKeySpan())
            : 0;
    }

    /// <summary>
    /// A last key below the compaction floor means every row of the partition is logically deleted —
    /// the same answer a physically emptied partition gives.
    /// </summary>
    private static long ClampMaxLogAtFloor(long id, long floor) => id >= floor ? id : 0;

    // ── Cached max log id ─────────────────────────────────────────────────────────────────────
    //
    // GetMaxLog used to answer every call with a reverse seek from the partition's upper bound. A
    // reverse seek must step back over every tombstone above the last live row before it can
    // answer, and a truncating snapshot install leaves exactly such a run above its boundary (one
    // point tombstone per deleted suffix row). On the restarted node of the Caraxes bank-leader-kill
    // run the follower's Log Matching check calls this once per AppendEntries, and each call cost
    // ~190 ms of tombstone skipping — the partition executor processed five appends a second, which
    // is far below the leader's ingest, so the node could never catch up by backfill. The cache
    // answers from memory; the reverse seek runs once per invalidation.
    //
    // Rules that keep the value exact:
    //  * A value exists only after ScanMaxLogId computed it under the exclusive guard; an absent
    //    entry means "unknown" and is never seeded by an append (an append knows its own rows, not
    //    the rows already on disk).
    //  * Every successful append RAISES the value (monotonic; concurrent appends race with a CAS)
    //    after its rows landed and while it still holds the shared guard, so a scan under the
    //    exclusive guard either sees the rows or runs after the raise.
    //  * The truncation paths, which run under the exclusive guard, SET the value when they know
    //    the new max exactly (a boundary install that removed the suffix leaves the boundary row as
    //    the max) and REMOVE it when they do not (the surviving max after a truncation is below the
    //    cut and unknown without a scan). The partition wipe removes it; ReopenEngine clears all.
    //  * The compaction floor never touches it: the clamp happens at read time, as before.

    /// <summary>One partition's cached highest physically present log id. See the region comment.</summary>
    private sealed class PartitionMaxLog
    {
        public long Value;

        public PartitionMaxLog(long value) => Value = value;
    }

    private readonly ConcurrentDictionary<int, PartitionMaxLog> maxLogCache = new();

    /// <summary>
    /// Raises the cached max log id of <paramref name="partitionId"/> to at least <paramref name="id"/>
    /// after rows through that id landed durably. A partition without a cached value stays unknown.
    /// </summary>
    private void RaiseMaxLogCache(int partitionId, long id)
    {
        if (id <= 0 || !maxLogCache.TryGetValue(partitionId, out PartitionMaxLog? entry))
            return;

        long current = Volatile.Read(ref entry.Value);
        while (current < id)
        {
            long seen = Interlocked.CompareExchange(ref entry.Value, id, current);
            if (seen == current)
                return;
            current = seen;
        }
    }

    /// <summary>
    /// Records that the highest physically present id of <paramref name="partitionId"/> is exactly
    /// <paramref name="id"/>. Exclusive-guard paths only.
    /// </summary>
    private void SetMaxLogCache(int partitionId, long id) => maxLogCache[partitionId] = new PartitionMaxLog(id);

    /// <summary>
    /// Forgets the cached max log id of <paramref name="partitionId"/>; the next <see cref="GetMaxLog"/>
    /// recomputes it. Used when a mutation may have lowered the max to a value it did not observe.
    /// </summary>
    private void InvalidateMaxLogCache(int partitionId) => maxLogCache.TryRemove(partitionId, out _);

    /// <summary>
    /// Retrieves the current term of the specified partition by examining the last log entry.
    /// </summary>
    /// <param name="partitionId">
    /// The ID of the partition for which to retrieve the current term.
    /// </param>
    /// <returns>
    /// The current term of the specified partition, or 0 if no logs are found.
    /// </returns>
    /// <summary>
    /// Point lookup of a single entry's term by exact id. Builds the fixed-width log key and issues a
    /// direct <c>db.Get</c> instead of creating an iterator, then parses only the protobuf message to
    /// read <c>Term</c> — it does not build a <see cref="RaftLog"/> or copy the entry's payload
    /// <c>LogData</c>. Returns -1 when the key is absent (or, defensively, when the stored message does
    /// not match the requested partition/id). A further optimization — a protobuf wire scan that reads
    /// the <c>term</c> field and skips the payload <c>ByteString</c> entirely — is left as a
    /// benchmark-gated follow-up.
    /// </summary>
    public long GetTermAt(int partitionId, long logIndex)
    {
        try
        {
            using EngineLease lease = AcquireEngine();

            ColumnFamilyHandle columnFamilyHandle = GetColumnFamily(partitionId);

            // Below the compaction floor the row is logically gone whether or not its file was dropped yet.
            if (logIndex < GetCompactionFloor(partitionId))
                return -1;

            Span<byte> key = stackalloc byte[LogKeyWidth];
            BuildLogKey(key, partitionId, logIndex);

            // Point lookup on the exact key: a hit is unambiguously the entry for (partitionId, logIndex),
            // so no field re-validation is needed. The span-deserializer overload hands ReadTermFromWire
            // the value directly in RocksDB's native buffer — the previous byte[] Get copied the FULL
            // serialized message (multi-megabyte payload included) into managed memory just to read the
            // `term` varint near the front. The Found flag disambiguates a missing key from a stored
            // term of 0 (the deserializer only runs on a hit; a miss yields the tuple's default).
            (bool found, long term) = db.Get(key, TermSpanDeserializer.Instance, cf: columnFamilyHandle);
            return found ? term : -1;
        }
        catch (Exception ex) when (LatchIfCorruption(ex))
        {
            throw;
        }
    }

    /// <summary>
    /// Point lookup of a single entry's term and HLC timestamp by exact id (see
    /// <see cref="IWAL.GetTermAndTimeAt"/>). Same key, compaction-floor rule and corruption latch as
    /// <see cref="GetTermAt"/>; the value is decoded in RocksDB's buffer by
    /// <see cref="ReadTermAndTimeFromWire"/>, which skips the payload, so the lookup does not copy it.
    /// Restore calls it once for each narrowed partition, so its cost is one point read.
    /// </summary>
    public (long Term, HLCTimestamp Time) GetTermAndTimeAt(int partitionId, long logIndex)
    {
        try
        {
            using EngineLease lease = AcquireEngine();

            ColumnFamilyHandle columnFamilyHandle = GetColumnFamily(partitionId);

            if (logIndex < GetCompactionFloor(partitionId))
                return (-1, HLCTimestamp.Zero);

            Span<byte> key = stackalloc byte[LogKeyWidth];
            BuildLogKey(key, partitionId, logIndex);

            (bool found, long term, HLCTimestamp time) = db.Get(key, TermAndTimeSpanDeserializer.Instance, cf: columnFamilyHandle);
            return found ? (term, time) : (-1, HLCTimestamp.Zero);
        }
        catch (Exception ex) when (LatchIfCorruption(ex))
        {
            throw;
        }
    }

    /// <summary>
    /// Cached singleton that reads the <c>term</c> and time fields from the value span in place via
    /// <see cref="ReadTermAndTimeFromWire"/>. The Found flag tells a missing key from a stored entry.
    /// </summary>
    private sealed class TermAndTimeSpanDeserializer : ISpanDeserializer<(bool Found, long Term, HLCTimestamp Time)>
    {
        public static readonly TermAndTimeSpanDeserializer Instance = new();

        public (bool Found, long Term, HLCTimestamp Time) Deserialize(ReadOnlySpan<byte> buffer)
        {
            ReadTermAndTimeFromWire(buffer, out long term, out HLCTimestamp time);
            return (true, term, time);
        }
    }

    /// <summary>
    /// Reads the <c>term</c> (3), <c>timeNode</c> (7), <c>timePhysical</c> (8) and <c>timeCounter</c> (9)
    /// varint fields of a serialized <c>RaftLogMessage</c> and skips every other field, the payload
    /// included, without allocating. Absent fields keep the proto3 default (<c>0</c>), which is the stored
    /// value for an entry written with a zero term or a zero timestamp (a snapshot boundary row, for
    /// example).
    /// </summary>
    private static void ReadTermAndTimeFromWire(ReadOnlySpan<byte> data, out long term, out HLCTimestamp time)
    {
        term = 0;
        int timeNode = 0;
        long timePhysical = 0;
        uint timeCounter = 0;

        int pos = 0;
        while (pos < data.Length)
        {
            ulong tag = ReadVarint(data, ref pos);
            int fieldNumber = (int)(tag >> 3);
            int wireType = (int)(tag & 0x7);

            if (wireType == 0)
            {
                ulong value = ReadVarint(data, ref pos);

                switch (fieldNumber)
                {
                    case 3: term = (long)value; break;
                    case 7: timeNode = (int)value; break;
                    case 8: timePhysical = (long)value; break;
                    case 9: timeCounter = (uint)value; break;
                }

                continue;
            }

            bool stop = false;
            switch (wireType)
            {
                case 1: pos += 8; break;                                              // 64-bit
                case 2: SkipLengthDelimited(data, ref pos); break;                    // length-delimited (skip payload)
                case 5: pos += 4; break;                                              // 32-bit
                default: stop = true; break;                                          // unknown wire type — keep what was read
            }

            if (stop)
                break;
        }

        time = new(timeNode, timePhysical, timeCounter);
    }

    /// <summary>
    /// Cached singleton (allocating one per call would defeat the point) that reads only the
    /// <c>term</c> field from the value span in place via <see cref="ReadTermFromWire"/>.
    /// </summary>
    private sealed class TermSpanDeserializer : ISpanDeserializer<(bool Found, long Term)>
    {
        public static readonly TermSpanDeserializer Instance = new();

        public (bool Found, long Term) Deserialize(ReadOnlySpan<byte> buffer) => (true, ReadTermFromWire(buffer));
    }

    /// <summary>
    /// Reads only the <c>term</c> field (field 3, varint) from a serialized <c>RaftLogMessage</c>,
    /// skipping every other field — crucially the length-delimited <c>log</c> payload (field 6) —
    /// without allocating. Returns the proto3 default (<c>0</c>) when the field is absent, which is the
    /// correct value for an entry whose term is 0 (proto3 omits default-valued fields on the wire). The
    /// caller has already established, via the exact-key <c>db.Get</c> hit, that the entry exists.
    /// </summary>
    private static long ReadTermFromWire(ReadOnlySpan<byte> data)
    {
        int pos = 0;
        while (pos < data.Length)
        {
            ulong tag = ReadVarint(data, ref pos);
            int fieldNumber = (int)(tag >> 3);
            int wireType = (int)(tag & 0x7);

            if (fieldNumber == 3 && wireType == 0) // term
                return (long)ReadVarint(data, ref pos);

            switch (wireType)
            {
                case 0: ReadVarint(data, ref pos); break;                             // varint
                case 1: pos += 8; break;                                              // 64-bit
                case 2: SkipLengthDelimited(data, ref pos); break;                    // length-delimited (skip payload)
                case 5: pos += 4; break;                                              // 32-bit
                default: return 0;                                                    // unknown wire type — treat as default
            }
        }

        return 0; // term field omitted => proto3 default
    }

    /// <summary>
    /// Reads the scalar "header" fields of a serialized <c>RaftLogMessage</c> — <c>partition</c> (1),
    /// <c>id</c> (2), <c>term</c> (3) and <c>type</c> (4) — without allocating and without materializing
    /// the length-delimited <c>logType</c> (5) / <c>log</c> (6) fields, which are skipped by advancing
    /// past their declared length. Scan cost is therefore bounded by the number of fields, not by the
    /// payload size, so a backwards scan over a partition with multi-megabyte entries no longer allocates
    /// (and copies) one <c>ByteString</c> per entry visited.
    ///
    /// Absent fields yield the proto3 default (<c>0</c>), which is the correct value for an entry that
    /// genuinely stored 0. Use this only where the payload is not needed; callers that must return a
    /// <see cref="RaftLog"/> go through <see cref="ReadLogFromWire"/>, which decodes every field.
    /// </summary>
    private static void ReadHeaderFromWire(ReadOnlySpan<byte> data, out int partition, out long id, out long term, out int type)
    {
        partition = 0;
        id = 0;
        term = 0;
        type = 0;

        int pos = 0;
        while (pos < data.Length)
        {
            ulong tag = ReadVarint(data, ref pos);
            int fieldNumber = (int)(tag >> 3);
            int wireType = (int)(tag & 0x7);

            if (wireType == 0)
            {
                long value = (long)ReadVarint(data, ref pos);

                switch (fieldNumber)
                {
                    case 1: partition = (int)value; break;
                    case 2: id = value; break;
                    case 3: term = value; break;
                    case 4: type = (int)value; break;
                }

                continue;
            }

            switch (wireType)
            {
                case 1: pos += 8; break;                                              // 64-bit
                case 2: SkipLengthDelimited(data, ref pos); break;                    // length-delimited (skip payload)
                case 5: pos += 4; break;                                              // 32-bit
                default: return;                                                      // unknown wire type — stop, keep defaults
            }
        }
    }

    /// <summary>
    /// A borrowed, non-owning view over a serialized <c>RaftLogMessage</c>. The two length-delimited
    /// fields point straight into the caller's buffer (a live RocksDB iterator value), so a view is only
    /// valid until that buffer moves — it must be converted with <see cref="ToRaftLog"/>, which performs
    /// the single unavoidable payload copy, before <c>iterator.Next()</c> is called.
    /// </summary>
    private ref struct RaftLogWireView
    {
        public int Partition;
        public long Id;
        public long Term;
        public int Type;
        public ReadOnlySpan<byte> LogType;
        public ReadOnlySpan<byte> Log;
        public bool HasLog;
        public int TimeNode;
        public long TimePhysical;
        public uint TimeCounter;
    }

    /// <summary>
    /// Decodes every field of a serialized <c>RaftLogMessage</c> into a <see cref="RaftLogWireView"/>
    /// without allocating. This is the read-path counterpart to <see cref="ReadHeaderFromWire"/>: it
    /// replaces <see cref="Unserializer"/> on the hot range-scan path, where going through the generated
    /// parser allocated a <c>RaftLogMessage</c>, a <c>ByteString</c> wrapper and a fresh <c>logType</c>
    /// string for every entry visited — overhead that dwarfed the payload for small entries and was
    /// paid again on each re-read of an overlapping follower backfill range.
    ///
    /// <para>Decoding is deliberately separated from materialization so that callers can apply their
    /// partition/id filter against the view and skip non-matching entries without ever copying a
    /// payload.</para>
    ///
    /// <para>Absent fields keep their proto3 default, matching the generated parser: in particular an
    /// unset <c>logType</c> (5) yields <see cref="string.Empty"/>, not <see langword="null"/>, because
    /// the generated property substitutes the default for a missing value.</para>
    /// </summary>
    /// <exception cref="InvalidDataException">
    /// The value is truncated or otherwise malformed. The generated parser signalled this by throwing
    /// <c>InvalidProtocolBufferException</c>; corrupt entries must keep failing loudly rather than being
    /// silently decoded to defaults, which would present a torn entry as a legitimate log record.
    /// </exception>
    private static void ReadLogFromWire(ReadOnlySpan<byte> data, out RaftLogWireView view)
    {
        view = default;

        int pos = 0;
        while (pos < data.Length)
        {
            ulong tag = ReadVarint(data, ref pos);
            int fieldNumber = (int)(tag >> 3);
            int wireType = (int)(tag & 0x7);

            switch (wireType)
            {
                case 0: // varint
                {
                    ulong value = ReadVarint(data, ref pos);

                    switch (fieldNumber)
                    {
                        case 1: view.Partition = (int)value; break;
                        case 2: view.Id = (long)value; break;
                        case 3: view.Term = (long)value; break;
                        case 4: view.Type = (int)value; break;
                        case 7: view.TimeNode = (int)value; break;
                        case 8: view.TimePhysical = (long)value; break;
                        case 9: view.TimeCounter = (uint)value; break;
                    }

                    break;
                }

                case 2: // length-delimited
                {
                    int length = (int)ReadVarint(data, ref pos);
                    if (length < 0 || pos + length > data.Length)
                        throw new InvalidDataException($"Truncated RaftLogMessage: field {fieldNumber} declares {length} bytes but only {data.Length - pos} remain.");

                    switch (fieldNumber)
                    {
                        case 5: view.LogType = data.Slice(pos, length); break;
                        case 6: view.Log = data.Slice(pos, length); view.HasLog = true; break;
                    }

                    pos += length;
                    break;
                }

                case 1: // 64-bit
                    if (pos + 8 > data.Length)
                        throw new InvalidDataException("Truncated RaftLogMessage: incomplete 64-bit field.");
                    pos += 8;
                    break;

                case 5: // 32-bit
                    if (pos + 4 > data.Length)
                        throw new InvalidDataException("Truncated RaftLogMessage: incomplete 32-bit field.");
                    pos += 4;
                    break;

                default:
                    throw new InvalidDataException($"Malformed RaftLogMessage: unsupported wire type {wireType} for field {fieldNumber}.");
            }
        }
    }

    /// <summary>
    /// Materializes <paramref name="view"/> into a <see cref="RaftLog"/>, copying the payload out of the
    /// borrowed buffer. This copy is unavoidable — <see cref="RaftLog.LogData"/> is a <c>byte[]</c> that
    /// outlives the iterator position the bytes came from — and after this change it is the only
    /// per-entry allocation on the range-scan path apart from the <see cref="RaftLog"/> itself, since
    /// <c>logType</c> is served from <see cref="InternLogType"/>'s cache.
    /// <para>
    /// <paramref name="commitFrontier"/> derives the EFFECTIVE type: a <see cref="RaftLogType.Proposed"/>
    /// row at or below the frontier reads as <see cref="RaftLogType.Committed"/>, because the frontier
    /// is where the commit was persisted (see the commit-frontier region) — the row itself was
    /// deliberately not rewritten. Every other type carries its own on-disk value.
    /// </para>
    /// </summary>
    private static RaftLog ToRaftLog(in RaftLogWireView view, long commitFrontier)
    {
        RaftLogType type = (RaftLogType)view.Type;
        if (type == RaftLogType.Proposed && view.Id <= commitFrontier)
            type = RaftLogType.Committed;

        return new()
        {
            Id = view.Id,
            Term = view.Term,
            Type = type,
            Time = new(view.TimeNode, view.TimePhysical, view.TimeCounter),
            LogType = InternLogType(view.LogType),
            LogData = view.HasLog ? (view.Log.IsEmpty ? [] : view.Log.ToArray()) : null
        };
    }

    /// <summary>
    /// The per-thread cache used by <see cref="InternLogType"/>. Log types form a tiny closed set (a
    /// handful of operation names for the whole cluster), so a short linear scan comparing raw UTF-8
    /// bytes resolves nearly every entry without decoding a new string. Kept <c>[ThreadStatic]</c>
    /// rather than shared because range scans run concurrently on the read scheduler's worker threads
    /// and a shared cache would need locking to publish entries safely.
    /// </summary>
    [ThreadStatic]
    private static (byte[] Utf8, string Value)[]? logTypeCache;

    /// <summary>The number of populated slots in <see cref="logTypeCache"/>.</summary>
    [ThreadStatic]
    private static int logTypeCacheCount;

    /// <summary>The next slot <see cref="InternLogType"/> will write, wrapping round-robin once the cache is full.</summary>
    [ThreadStatic]
    private static int logTypeCacheCursor;

    /// <summary>The maximum number of distinct log types cached per thread before slots are recycled.</summary>
    private const int LogTypeCacheSize = 8;

    /// <summary>
    /// Returns the string form of a UTF-8 <c>logType</c>, reusing a previously decoded instance whenever
    /// the same bytes are seen again. A range scan over a partition is overwhelmingly homogeneous in log
    /// type, so this turns one string allocation per entry into one per distinct type per thread.
    /// A miss costs an extra <c>byte[]</c> for the cached key; with more than
    /// <see cref="LogTypeCacheSize"/> live types the oldest slot is recycled rather than growing.
    /// </summary>
    private static string InternLogType(ReadOnlySpan<byte> utf8)
    {
        if (utf8.IsEmpty)
            return "";

        (byte[] Utf8, string Value)[] cache = logTypeCache ??= new (byte[], string)[LogTypeCacheSize];

        for (int i = 0; i < logTypeCacheCount; i++)
        {
            if (utf8.SequenceEqual(cache[i].Utf8))
                return cache[i].Value;
        }

        string value = Encoding.UTF8.GetString(utf8);

        cache[logTypeCacheCursor] = (utf8.ToArray(), value);
        logTypeCacheCursor = (logTypeCacheCursor + 1) % LogTypeCacheSize;
        if (logTypeCacheCount < LogTypeCacheSize)
            logTypeCacheCount++;

        return value;
    }

    /// <summary>
    /// Advances <paramref name="pos"/> past a length-delimited field: its varint length, then that many
    /// bytes. The length is read into a local first: in <c>pos += (int)ReadVarint(data, ref pos)</c>, C#
    /// reads <c>pos</c> before the call advances it, so the skip lands short by the length's own bytes
    /// and the payload is parsed as fields, which can overwrite the header values decoded before it. A
    /// length past the end of the buffer ends the scan, as a truncated field leaves nothing to read.
    /// </summary>
    private static void SkipLengthDelimited(ReadOnlySpan<byte> data, ref int pos)
    {
        ulong length = ReadVarint(data, ref pos);
        pos = length > (ulong)(data.Length - pos) ? data.Length : pos + (int)length;
    }

    /// <summary>Decodes a base-128 varint at <paramref name="pos"/>, advancing it past the value.</summary>
    private static ulong ReadVarint(ReadOnlySpan<byte> data, ref int pos)
    {
        ulong result = 0;
        int shift = 0;
        while (pos < data.Length)
        {
            byte b = data[pos++];
            result |= (ulong)(b & 0x7F) << shift;
            if ((b & 0x80) == 0)
                break;
            shift += 7;
        }

        return result;
    }

    public long GetCurrentTerm(int partitionId)
    {
        try
        {
            using EngineLease lease = AcquireEngine();

            ColumnFamilyHandle columnFamilyHandle = GetColumnFamily(partitionId);

            using Iterator? iterator = db.NewIterator(cf: columnFamilyHandle);
            SeekToLastPartitionKey(iterator, partitionId);

            if (!IteratorEnded(iterator) && KeyBelongsToPartition(iterator.GetKeySpan(), partitionId)
                && ParseLogIdFromKey(iterator.GetKeySpan()) >= GetCompactionFloor(partitionId))
            {
                ReadHeaderFromWire(iterator.GetValueSpan(), out _, out _, out long term, out _);
                return term;
            }

            return 0;
        }
        catch (Exception ex) when (LatchIfCorruption(ex))
        {
            throw;
        }
    }

    /// <summary>
    /// Retrieves the last checkpoint log index from the specified partition.
    /// </summary>
    /// <param name="partitionId">
    /// The ID of the partition for which to retrieve the last checkpoint.
    /// </param>
    /// <returns>
    /// The log index of the last checkpoint for the specified partition.
    /// </returns>
    public long GetLastCheckpoint(int partitionId)
    {
        using EngineLease lease = AcquireEngine();

        return GetLastCheckpointFromMeta(partitionId);
    }

    /// <inheritdoc/>
    public int CountPersistedLogs(int partitionId)
    {
        try
        {
            using EngineLease lease = AcquireEngine();

            ColumnFamilyHandle columnFamilyHandle = GetColumnFamily(partitionId);

            // A maintenance scan over the whole partition: bounded at the partition, async I/O, and no
            // block-cache fill, so a count never evicts the tail blocks the hot paths read.
            using BoundedIterator bounded = NewPartitionBoundedIterator(
                columnFamilyHandle, partitionId, asyncIO: true, fillCache: false);
            Iterator iterator = bounded.Iterator!;
            Span<byte> seekKey = stackalloc byte[LogKeyWidth];
            BuildLogKey(seekKey, partitionId, GetCompactionFloor(partitionId));
            iterator.Seek(seekKey);

            int count = 0;

            Span<byte> partitionPrefix = stackalloc byte[PartitionPrefixWidth];
            BuildPartitionPrefix(partitionPrefix, partitionId);

            // Counting only needs partition membership, which the key prefix already establishes — no value read.
            while (!IteratorEnded(iterator) && iterator.GetKeySpan().StartsWith(partitionPrefix))
            {
                count++;
                iterator.Next();
            }

            return count;
        }
        catch (Exception ex) when (LatchIfCorruption(ex))
        {
            throw;
        }
    }

    /// <inheritdoc/>
    public int CountRemovableLogs(int partitionId)
    {
        try
        {
            using EngineLease lease = AcquireEngine();

            long lastCheckpoint = GetLastCheckpointFromMeta(partitionId);

            if (lastCheckpoint <= 0)
                return 0;

            ColumnFamilyHandle columnFamilyHandle = GetColumnFamily(partitionId);

            // Bounded at the checkpoint: only the rows below it are removable, so the scan never reads
            // the live tail. Async I/O and no block-cache fill, as in CountPersistedLogs.
            using BoundedIterator bounded = NewBoundedIterator(
                columnFamilyHandle, partitionId, lastCheckpoint, asyncIO: true, fillCache: false);
            Iterator iterator = bounded.Iterator!;
            Span<byte> seekKey = stackalloc byte[LogKeyWidth];
            BuildLogKey(seekKey, partitionId, GetCompactionFloor(partitionId));
            iterator.Seek(seekKey);

            int count = 0;

            Span<byte> partitionPrefix = stackalloc byte[PartitionPrefixWidth];
            BuildPartitionPrefix(partitionPrefix, partitionId);

            while (!IteratorEnded(iterator) && iterator.GetKeySpan().StartsWith(partitionPrefix))
            {
                if (ParseLogIdFromKey(iterator.GetKeySpan()) >= lastCheckpoint)
                    break;

                count++;
                iterator.Next();
            }

            return count;
        }
        catch (Exception ex) when (LatchIfCorruption(ex))
        {
            throw;
        }
    }

    /// <summary>
    /// Retrieves metadata value associated with the specified key from the database.
    /// </summary>
    /// <param name="key">
    /// The key for which the metadata value is to be retrieved.
    /// </param>
    /// <returns>
    /// The metadata value as a string if the key exists; otherwise, null.
    /// </returns>
    public string? GetMetaData(string key)
    {
        try
        {
            using EngineLease lease = AcquireEngine();

            byte[] value = db.Get(Encoding.UTF8.GetBytes(key), cf: metadataColumnFamily);

            return value is not null ? Encoding.UTF8.GetString(value) : null;
        }
        catch (Exception ex) when (LatchIfCorruption(ex))
        {
            throw;
        }
    }

    /// <summary>
    /// Sets a metadata key-value pair in the underlying storage.
    /// </summary>
    /// <param name="key">
    /// The key of the metadata to set.
    /// </param>
    /// <param name="value">
    /// The value of the metadata to associate with the specified key.
    /// </param>
    /// <returns>
    /// A boolean indicating whether the metadata was successfully set.
    /// </returns>
    public bool SetMetaData(string key, string value)
    {
        bool ok = SetMetaDataCore(key, value);

        if (!ok && TryRecoverEngineAfterFailure())
            ok = SetMetaDataCore(key, value);

        if (ok)
            NoteStorageSuccess();

        return ok;
    }

    /// <summary>
    /// Body of <see cref="SetMetaData"/> under the engine lease. This backs Raft hard-state persistence on
    /// the election path (<see cref="IWAL.PersistHardState"/>), so a storage failure must surface as
    /// <see langword="false"/> and never as a native exception escaping into the partition executor: the
    /// election code decides what to do with a vote it could not make durable.
    /// </summary>
    private bool SetMetaDataCore(string key, string value)
    {
        try
        {
            using EngineLease lease = AcquireEngineForWrite();

            // Written with the instance's sync options (an fsync of its own under syncWrites), not the
            // default non-sync options this used to ride the next log fsync with. The caller is the
            // election path: a vote reply leaves, and a candidate solicits votes, only after this
            // returns, and a vote that reached the candidate but not the disk let a node grant a second
            // candidate the same term after a power loss — two leaders in one term. Metadata writes are
            // rare (one per vote, one per term adoption, one per HLC slack window), so the fsync is cheap.
            PutAttested(Encoding.UTF8.GetBytes(key), Encoding.UTF8.GetBytes(value), metadataColumnFamily, writeOptions);

            if (syncWrites)
                Interlocked.Increment(ref syncMetadataWrites);

            return true;
        }
        catch (Exception ex)
        {
            logger.LogError("Error during SetMetaData({Key}): {Message}", key, ex.Message);

            NoteStorageFailure(ex);
            return false;
        }
    }

    /// <summary>
    /// Builds the metadata-CF key that stores the id of the highest <see cref="RaftLogType.CommittedCheckpoint"/>
    /// entry for a partition. Mirrors the per-partition hard-state key convention
    /// (<c>raft_hardstate_p{id}</c>).
    /// </summary>
    private byte[] LastCheckpointKey(int partitionId) =>
        // Cached: this key is rebuilt (interpolated string + UTF-8 encode) on every checkpoint
        // read/write and inside every ReadLogs restore; the partition set is small and stable.
        lastCheckpointKeys.GetOrAdd(partitionId, static pid => Encoding.UTF8.GetBytes($"raft_last_checkpoint_p{pid}"));

    /// <summary>Cache for <see cref="LastCheckpointKey"/>; key bytes are immutable once built.</summary>
    private readonly ConcurrentDictionary<int, byte[]> lastCheckpointKeys = new();

    /// <summary>
    /// Reads the persisted last-checkpoint id for <paramref name="partitionId"/> as an O(1) point lookup
    /// in the metadata CF. Returns <c>-1</c> when no checkpoint has ever been recorded for the partition
    /// (fresh partition, or one whose recorded checkpoint was truncated away). This is the authoritative
    /// source — there is no reverse-scan fallback (backwards compatibility with stores that predate the
    /// key is out of scope, and the key is maintained atomically with every checkpoint mutation).
    /// </summary>
    private long GetLastCheckpointFromMeta(int partitionId)
    {
        byte[] value = db.Get(LastCheckpointKey(partitionId), cf: metadataColumnFamily);

        return value is not null && long.TryParse(Encoding.UTF8.GetString(value), out long id) ? id : -1;
    }

    /// <summary>
    /// Stages the persisted last-checkpoint id for <paramref name="partitionId"/> into
    /// <paramref name="writeBatch"/> so it is applied atomically with the log mutation in the same
    /// <see cref="WriteBatch"/> (RocksDB applies a batch all-or-nothing). Every checkpoint write funnels
    /// through here so the persisted value can never drift from the log.
    /// </summary>
    private void PutLastCheckpointToBatch(WriteBatch writeBatch, int partitionId, long value) =>
        writeBatch.Put(LastCheckpointKey(partitionId), Encoding.UTF8.GetBytes(value.ToString()), cf: metadataColumnFamily);

    /// <summary>
    /// Decides how far the persisted last checkpoint may rise for a batch that carries a checkpoint row
    /// at <paramref name="checkpointId"/>, and stages the new value into <paramref name="writeBatch"/>.
    /// It may rise over an id only when the id is present and resolved: in the column family, or staged
    /// in the same batch (<paramref name="staged"/>). See <see cref="CheckpointPrefixScan"/> for the
    /// rule and for why it takes the highest certified checkpoint row below
    /// <paramref name="checkpointId"/> when the prefix of the newest one is not resolved yet.
    ///
    /// <para><paramref name="commitFrontier"/> is the persisted commit frontier that holds after the
    /// batch: a <c>Proposed</c> row at or below it is a committed entry whose marker was absorbed (see
    /// the commit-frontier region), so it counts as resolved.</para>
    ///
    /// <para>A current checkpoint of <c>-1</c> (never recorded) anchors the walk at id 1. That is
    /// deliberately strict: nothing else attests where the log's compacted prefix ended, so a partition
    /// whose checkpoint metadata was truncated away withholds advances (and logs) rather than certifying
    /// an unknown prefix. Runs under the exclusive write guard (checkpoint batches only), so the walk
    /// cannot race appends, and every append of the engine waits for it: see
    /// <see cref="WalkCheckpointPrefix"/> for how it avoids a read of the whole interval.</para>
    /// </summary>
    private void StageLastCheckpointAdvance(
        WriteBatch writeBatch,
        int partitionId,
        ColumnFamilyHandle columnFamilyHandle,
        long currentCheckpoint,
        long checkpointId,
        long commitFrontier,
        Dictionary<long, RaftLogType> staged)
    {
        CheckpointPrefixScan scan = new(currentCheckpoint, resolvedThrough.GetValueOrDefault(partitionId, -1));

        // Rows below the compaction floor are logically absent even while their file is still on
        // disk — identical to the answer the physical delete used to give for the same span.
        if (scan.NextId >= GetCompactionFloor(partitionId))
            WalkCheckpointPrefix(ref scan, partitionId, columnFamilyHandle, checkpointId, commitFrontier, staged);

        if (scan.HighestCertified > currentCheckpoint)
            PutLastCheckpointToBatch(writeBatch, partitionId, scan.HighestCertified);

        if (scan.NextId <= checkpointId)
            logger.LogWarnLastCheckpointWithheld(
                partitionId, checkpointId, scan.NextId, scan.StopReason, Math.Max(scan.HighestCertified, currentCheckpoint));
    }

    /// <summary>
    /// Feeds <paramref name="scan"/> the rows up to <paramref name="checkpointId"/>, each with the type
    /// it will have once the current batch lands.
    ///
    /// <para>These are every row since the last checkpoint, which can be a million rows and more, and the
    /// caller holds the exclusive write guard. A walk that read them all stopped the appends of every
    /// partition for 0.2 s at 571,300 entries, and for up to 0.7 s on a busy node. So the rows that the
    /// commit frontier proves (see <see cref="ProvenRows"/>) pass without a read, and only the others are
    /// read: usually the few above the frontier.</para>
    ///
    /// <para>The proof is about the rows before the batch, so the rows of the batch inside the proven
    /// span count too. When they leave the answer open, the span is read.</para>
    /// </summary>
    private void WalkCheckpointPrefix(
        ref CheckpointPrefixScan scan,
        int partitionId,
        ColumnFamilyHandle columnFamilyHandle,
        long checkpointId,
        long commitFrontier,
        Dictionary<long, RaftLogType> staged)
    {
        if (frontierProvenRows.TryGetValue(partitionId, out ProvenRows proof))
        {
            // The proof ends at the frontier as it is before the batch, which is what the cache holds.
            long first = Math.Max(proof.Above + 1, scan.NextId);
            long last = Math.Min(GetCommitFrontier(partitionId), checkpointId);

            if (first <= last && TryGetProvenHighestCheckpoint(proof, first, last, staged, out long highestCheckpoint))
            {
                WalkRows(ref scan, partitionId, columnFamilyHandle, first - 1, commitFrontier, staged);
                if (scan.NextId < first)
                    return;

                scan.PassProvenRows(last, highestCheckpoint);
            }
        }

        WalkRows(ref scan, partitionId, columnFamilyHandle, checkpointId, commitFrontier, staged);
    }

    /// <summary>
    /// Finds the highest checkpoint row in [<paramref name="first"/>, <paramref name="last"/>], a span
    /// that <paramref name="proof"/> covers, as the walk would find it with the rows of the batch
    /// (<paramref name="staged"/>) in place. The result is below <paramref name="first"/> when the span
    /// has none.
    ///
    /// <para>Returns false when the answer needs a read: the highest checkpoint row that the proof knows
    /// stands above the span, the batch replaces that row with another type, or the batch puts a
    /// <c>ProposedCheckpoint</c> row in the span, which can stop the walk. A <c>Proposed</c> row there
    /// stops nothing, because it stands at or below the frontier and reads as committed.</para>
    /// </summary>
    private static bool TryGetProvenHighestCheckpoint(
        ProvenRows proof, long first, long last, Dictionary<long, RaftLogType> staged, out long highestCheckpoint)
    {
        highestCheckpoint = proof.HighestCheckpoint;
        if (highestCheckpoint > last)
            return false;

        long stagedHighest = -1;
        bool highestReplaced = false;

        foreach ((long id, RaftLogType type) in staged)
        {
            if (id < first || id > last)
                continue;

            if (type == RaftLogType.ProposedCheckpoint)
                return false;

            if (type == RaftLogType.CommittedCheckpoint)
                stagedHighest = Math.Max(stagedHighest, id);
            else if (id == highestCheckpoint)
                highestReplaced = true;
        }

        if (highestReplaced && stagedHighest < highestCheckpoint)
            return false;

        highestCheckpoint = Math.Max(highestCheckpoint, stagedHighest);
        return true;
    }

    /// <summary>
    /// Reads the rows from the next id of <paramref name="scan"/> through <paramref name="last"/> and
    /// feeds them to it, until it refuses one. The rows do not fill the block cache: nothing reads them
    /// again soon, and the first walk after an open can be long enough to evict the blocks of the tail.
    /// </summary>
    private void WalkRows(
        ref CheckpointPrefixScan scan,
        int partitionId,
        ColumnFamilyHandle columnFamilyHandle,
        long last,
        long commitFrontier,
        Dictionary<long, RaftLogType> staged)
    {
        if (scan.NextId > last)
            return;

        // Bounded at the last id: the scan needs nothing above it, and the step past the last
        // verified row must not pay for whatever lies there (after a truncating snapshot install
        // that is a run of point tombstones the length of the deleted suffix).
        using BoundedIterator bounded = NewBoundedIterator(columnFamilyHandle, partitionId, last + 1, fillCache: false);
        Iterator iterator = bounded.Iterator!;
        Span<byte> seekKey = stackalloc byte[LogKeyWidth];
        BuildLogKey(seekKey, partitionId, scan.NextId);
        iterator.Seek(seekKey);

        while (scan.NextId <= last)
        {
            long expected = scan.NextId;
            Interlocked.Increment(ref checkpointIdsLookedUp);

            while (!IteratorEnded(iterator) && KeyBelongsToPartition(iterator.GetKeySpan(), partitionId)
                   && ParseLogIdFromKey(iterator.GetKeySpan()) < expected)
                iterator.Next();

            bool stored = !IteratorEnded(iterator) && KeyBelongsToPartition(iterator.GetKeySpan(), partitionId)
                          && ParseLogIdFromKey(iterator.GetKeySpan()) == expected;

            // A staged row replaces the stored one when the batch lands, so it answers first.
            if (!staged.TryGetValue(expected, out RaftLogType type))
            {
                if (!stored)
                    return;

                ReadHeaderFromWire(iterator.GetValueSpan(), out _, out _, out _, out int storedType);
                type = (RaftLogType)storedType;
            }

            if (type == RaftLogType.Proposed && expected <= commitFrontier)
                type = RaftLogType.Committed;

            if (!scan.Visit(expected, type))
                return;
        }
    }

    /// <summary>
    /// Ids the Raft layer certified as committed whatever their stored type says, per partition. See
    /// <see cref="CertifyResolvedThrough"/>. Read under the exclusive side of <see cref="writeGuard"/>
    /// (checkpoint batches); written under either side.
    /// </summary>
    private readonly ConcurrentDictionary<int, long> resolvedThrough = new();

    /// <inheritdoc/>
    public void CertifyResolvedThrough(int partitionId, long logIndex) =>
        resolvedThrough.AddOrUpdate(partitionId, logIndex, (_, current) => Math.Max(current, logIndex));

    /// <summary>
    /// Lowers the certified prefix to a truncation cut: a row written later at a truncated id is a new
    /// row. Runs under the exclusive side of <see cref="writeGuard"/>.
    /// </summary>
    private void ClampResolvedThrough(int partitionId, long afterLogId)
    {
        if (resolvedThrough.TryGetValue(partitionId, out long certified) && certified > afterLogId)
            resolvedThrough[partitionId] = afterLogId;
    }

    /// <inheritdoc/>
    /// <remarks>
    /// Rows at or below the persisted commit frontier are resolved by definition, and the frontier
    /// normally stands at the last checkpoint, so the usual check reads no row at all.
    /// </remarks>
    public long RepairLastCheckpoint(int partitionId, long certifiedThrough)
    {
        // The usual answer, without the write guard. A fail-stopped engine still answers it: the restore
        // goes on to report the fail-stop itself.
        using (EngineLease readLease = AcquireEngine())
        {
            long recorded = GetLastCheckpointFromMeta(partitionId);
            if (recorded <= 0 || Math.Max(GetCommitFrontier(partitionId), certifiedThrough) >= recorded - 1)
                return recorded;
        }

        try
        {
            using EngineLease lease = AcquireEngineForWrite();

            writeGuard.EnterWriteLock();
            try
            {
                long lastCheckpoint = GetLastCheckpointFromMeta(partitionId);
                long compactionFloor = GetCompactionFloor(partitionId);
                long resolved = Math.Max(Math.Max(GetCommitFrontier(partitionId), compactionFloor - 1), certifiedThrough);

                if (lastCheckpoint <= 0 || resolved >= lastCheckpoint - 1)
                    return lastCheckpoint;

                ColumnFamilyHandle columnFamilyHandle = GetColumnFamily(partitionId);
                long unresolved = -1;
                long firstStored = -1;
                long boundary = -1;

                using (BoundedIterator bounded = NewBoundedIterator(columnFamilyHandle, partitionId, lastCheckpoint + 1))
                {
                    Iterator iterator = bounded.Iterator!;
                    Span<byte> seekKey = stackalloc byte[LogKeyWidth];
                    BuildLogKey(seekKey, partitionId, Math.Max(compactionFloor, 0));
                    iterator.Seek(seekKey);

                    if (!IteratorEnded(iterator) && KeyBelongsToPartition(iterator.GetKeySpan(), partitionId))
                        firstStored = ParseLogIdFromKey(iterator.GetKeySpan());

                    BuildLogKey(seekKey, partitionId, Math.Max(resolved + 1, 0));
                    iterator.Seek(seekKey);

                    for (; !IteratorEnded(iterator) && KeyBelongsToPartition(iterator.GetKeySpan(), partitionId); iterator.Next())
                    {
                        long id = ParseLogIdFromKey(iterator.GetKeySpan());
                        ReadLogFromWire(iterator.GetValueSpan(), out RaftLogWireView view);

                        // An installed snapshot boundary covers every row below it: forget what was found.
                        if (CheckpointPrefixScan.IsInstalledBoundary((RaftLogType)view.Type, view.TimePhysical, view.TimeCounter))
                        {
                            unresolved = -1;
                            boundary = id;
                        }
                        else if (unresolved < 0 && CheckpointPrefixScan.IsUnresolved((RaftLogType)view.Type))
                            unresolved = id;
                    }
                }

                if (unresolved < 0)
                    return lastCheckpoint;

                // No checkpoint row is left below it: the compacted prefix is then all that is certified.
                long repaired = Math.Max(boundary, ScanHighestCheckpointAtMost(partitionId, columnFamilyHandle, unresolved - 1));
                if (repaired < 0)
                    repaired = firstStored - 1;
                if (repaired <= 0)
                    repaired = -1;

                using WriteBatch repairBatch = new();
                if (repaired > 0)
                    PutLastCheckpointToBatch(repairBatch, partitionId, repaired);
                else
                    DeleteLastCheckpointFromBatch(repairBatch, partitionId);

                // The frontier may have passed absent ids that only the old last checkpoint certified.
                ForgetProvenRows(partitionId);
                WriteAttested(repairBatch, writeOptions);

                logger.LogWarnLastCheckpointRepaired(partitionId, lastCheckpoint, unresolved, repaired);

                return repaired;
            }
            finally
            {
                writeGuard.ExitWriteLock();
            }
        }
        catch (Exception ex)
        {
            logger.LogError("RepairLastCheckpoint({PartitionId}): {Message}", partitionId, ex.Message);

            NoteStorageFailure(ex);
            return GetLastCheckpoint(partitionId);
        }
    }

    /// <summary>
    /// Stages deletion of the persisted last-checkpoint id (equivalent to "no checkpoint", i.e. a future
    /// read returns <c>-1</c>) into <paramref name="writeBatch"/>. Used when a truncation removes the last
    /// remaining checkpoint entry.
    /// </summary>
    private void DeleteLastCheckpointFromBatch(WriteBatch writeBatch, int partitionId) =>
        writeBatch.Delete(LastCheckpointKey(partitionId), cf: metadataColumnFamily);

    // ── Persisted commit frontier ────────────────────────────────────────────────────────────────
    //
    // Field finding (2026-09-09 write probe): every committed entry crossed the RocksDB WAL twice —
    // once as its Proposed row, once as the byte-identical full row rewritten with Type=Committed —
    // which made the commit path responsible for roughly half of this database's WAL bytes. The
    // commit carries one bit of information, so it is persisted as one small metadata value instead:
    // a per-partition COMMIT FRONTIER, the highest id F such that every row with id <= F is
    // resolved. A Proposed row with id <= F reads as Committed (see ToRaftLog); rows above F carry
    // their own on-disk type, exactly as before.
    //
    // Safety properties, all load-bearing:
    //  * The frontier only advances over rows that are durably present with the SAME term as the
    //    commit marker (probed via a point header read, or staged as Proposed in the same
    //    WriteBatch, which lands atomically with the frontier put). A divergent-term row, an
    //    absent row (backfill first-writes), a rollback, or a commit over an unresolved gap still
    //    writes the full row, so nothing is ever representable only in memory.
    //  * Same-partition Write calls are serialized FIFO by FairWalScheduler (single writer per
    //    partition), so the read-modify-write of the frontier never races another Write. The
    //    truncation/boundary paths mutate it under the exclusive side of writeGuard, which Write's
    //    shared side already excludes.
    //  * Truncations CLAMP the frontier to the surviving prefix. Without the clamp, a fresh
    //    Proposed row later written at a truncated id would read as Committed.
    //  * The frontier NEVER certifies a Proposed row it did not row-verify: reads of rows below a
    //    checkpoint (or a snapshot boundary) keep their on-disk type exactly as before. Nodes whose
    //    history began with a snapshot or backfill re-anchor through the bounded catch-up walk in
    //    TryAdvanceFrontierFor, which passes only row-resolved entries and compacted ids the
    //    persisted checkpoint certifies — see its summary.
    //  * So the frontier also proves which rows are PRESENT, and a checkpoint relies on it instead of
    //    a read of its whole interval. That holds only for the advances that this instance made: see
    //    ProvenRows for what ends it.
    //  * An older binary that ignores the frontier key reads absorbed entries as Proposed. That is
    //    the conservative direction: restore reconstructs a lower commit frontier and the leader
    //    re-supply / current-term re-commit paths deliver the entries, the same recovery the
    //    two-fsync follower crash case already relies on. No format-version bump is needed —
    //    absence of the key degrades to the pre-frontier behavior.
    //
    // The absorb fast path applies to plain Committed markers only. CommittedCheckpoint rows keep
    // the full-row path (they are rare and anchor recovery); rollbacks keep full rows (rare).

    /// <summary>
    /// Bound on the gap the frontier may verify row-by-row when a commit lands above F+1. A
    /// transient reorder of the commit broadcast leaves a short run of full-row Committed entries;
    /// probing them lets the frontier re-chain instead of stalling until the next checkpoint. A
    /// gap larger than this writes the full row (safe fallback), so the per-marker probe cost
    /// stays bounded.
    /// </summary>
    private const int FrontierCatchUpBound = 64;

    /// <summary>Cache for <see cref="CommitFrontierKey"/>; key bytes are immutable once built.</summary>
    private readonly ConcurrentDictionary<int, byte[]> commitFrontierKeys = new();

    /// <summary>
    /// In-memory copy of the persisted commit frontier per partition. Raised only AFTER the
    /// advancing batch was applied (never ahead of durable state), set exactly under the exclusive
    /// write guard by the truncation paths, and cleared by <see cref="ReopenEngine"/> so a reopened
    /// engine reloads from metadata.
    /// </summary>
    private readonly ConcurrentDictionary<int, long> commitFrontierCache = new();

    /// <summary>
    /// One lock per partition's commit frontier. An advance reads the frontier, probes the rows above
    /// it and puts the new value unconditionally; two advances of the same partition that overlap
    /// under the shared side of <see cref="writeGuard"/> could land in the opposite order, leaving the
    /// LOWER value durable (both acknowledged, with sync on), so after a reopen the markers the higher
    /// one absorbed read back as Proposed. A write holds the lock of every partition it carries
    /// Committed markers for, in ascending partition order, from the frontier read through the write
    /// and the cache raise. The paths that lower the frontier hold the exclusive side of the guard,
    /// which no advance can overlap; <see cref="DeletePartitionWAL"/> takes the lock for its write.
    /// </summary>
    private readonly ConcurrentDictionary<int, object> commitFrontierLocks = new();

    /// <summary>Returns the lock that serializes the commit-frontier advances of a partition.</summary>
    private object CommitFrontierLock(int partitionId) =>
        commitFrontierLocks.GetOrAdd(partitionId, static _ => new object());

    /// <summary>
    /// The partitions whose commit frontier a write may advance (those with a Committed marker), in
    /// ascending order so writes that lock several take them in one global order; null when none.
    /// </summary>
    private static int[]? PartitionsWithCommitMarkers(List<(int, List<RaftLog>)> logs)
    {
        List<int>? partitions = null;

        foreach ((int partitionId, List<RaftLog> raftLogs) in logs)
        {
            foreach (RaftLog log in raftLogs)
            {
                if (log.Type != RaftLogType.Committed)
                    continue;

                partitions ??= [];
                if (!partitions.Contains(partitionId))
                    partitions.Add(partitionId);

                break;
            }
        }

        if (partitions is null)
            return null;

        partitions.Sort();
        return partitions.ToArray();
    }

    /// <summary>Builds the metadata-CF key that stores the commit frontier for a partition.</summary>
    private byte[] CommitFrontierKey(int partitionId) =>
        commitFrontierKeys.GetOrAdd(partitionId, static pid => Encoding.UTF8.GetBytes($"raft_commit_frontier_p{pid}"));

    /// <summary>
    /// Returns the commit frontier for <paramref name="partitionId"/> (0 = nothing certified),
    /// loading it from the metadata CF on first use.
    /// </summary>
    private long GetCommitFrontier(int partitionId)
    {
        if (commitFrontierCache.TryGetValue(partitionId, out long cached))
            return cached;

        byte[] value = db.Get(CommitFrontierKey(partitionId), cf: metadataColumnFamily);
        long persisted = value is not null && long.TryParse(Encoding.UTF8.GetString(value), out long id) ? id : 0;

        return commitFrontierCache.TryAdd(partitionId, persisted) ? persisted : commitFrontierCache[partitionId];
    }

    /// <summary>Stages a commit-frontier put so it lands atomically with the batch's row mutations.</summary>
    private void PutCommitFrontierToBatch(WriteBatch writeBatch, int partitionId, long value) =>
        writeBatch.Put(CommitFrontierKey(partitionId), Encoding.UTF8.GetBytes(value.ToString()), cf: metadataColumnFamily);

    /// <summary>
    /// Records a frontier advance after the write that carries it landed: the frontier moved from
    /// <paramref name="from"/> to <paramref name="to"/>, and <paramref name="passedCheckpoint"/> is the
    /// highest checkpoint row that the advance read on its way (-1 for none). Does nothing when the
    /// frontier did not move. Runs under the partition's <see cref="commitFrontierLocks"/> entry.
    ///
    /// <para>The cached frontier only rises here, so it can never certify more than the value that was
    /// just made durable. Only the first advance records where the proof starts (see
    /// <see cref="ProvenRows"/>); each later one continues from the end of the previous one.</para>
    /// </summary>
    private void NoteFrontierAdvance(int partitionId, long from, long to, long passedCheckpoint)
    {
        if (to <= from)
            return;

        if (!frontierProvenRows.TryGetValue(partitionId, out ProvenRows proof))
            frontierProvenRows[partitionId] = new ProvenRows(from, passedCheckpoint);
        else if (passedCheckpoint > proof.HighestCheckpoint)
            frontierProvenRows[partitionId] = proof with { HighestCheckpoint = passedCheckpoint };

        commitFrontierCache.AddOrUpdate(partitionId, static (_, v) => v, static (_, old, v) => Math.Max(old, v), to);
    }

    /// <summary>
    /// What the commit frontier F of one partition proves about the rows below it, so that a checkpoint
    /// does not have to read them. Every id above both <paramref name="Above"/> and the last checkpoint,
    /// up to F, has a row, and the type that a read returns for that row is resolved (a <c>Proposed</c>
    /// row at or below F reads as <c>Committed</c>). <paramref name="HighestCheckpoint"/> is the highest
    /// of these ids whose row is a <c>CommittedCheckpoint</c>. Without one, it is a value at or below
    /// <paramref name="Above"/> or the last checkpoint.
    ///
    /// <para><b>Why it holds.</b> An advance reads each row that it passes, and it passes an id without a
    /// row only at or below the last checkpoint (see <see cref="TryAdvanceFrontierFor"/>). The first
    /// advance since the open records the frontier it started from as <paramref name="Above"/>. Nothing
    /// on disk says how a persisted frontier got to its value: an older release, a truncation or a
    /// boundary can leave it above ids without a row.</para>
    ///
    /// <para><b>What ends it.</b></para>
    /// <list type="bullet">
    ///   <item>A truncation, a boundary install or a repair that lowers the last checkpoint, the
    ///     compaction floor or the frontier. An absent id that the frontier passed can then stand above
    ///     the last checkpoint, and the highest checkpoint row can be gone. The proof ends before the
    ///     batch is written, because a batch can land and still report a failure (the sync ledger), and
    ///     the retry then finds no row to delete and no checkpoint to lower.</item>
    ///   <item>A row that lands at or below F and that is a <c>ProposedCheckpoint</c>, which reads as
    ///     unresolved at any id, or that replaces the highest checkpoint row with another type.</item>
    ///   <item>A write that reports a failure, for each of its partitions, because its rows can be on disk.</item>
    ///   <item>A partition delete, and a reopen of the engine.</item>
    /// </list>
    ///
    /// <para>The loss of a proof costs reads and nothing else: the next checkpoint reads the rows that the
    /// frontier covered until then, and the next advance starts a new proof.</para>
    /// </summary>
    private readonly record struct ProvenRows(long Above, long HighestCheckpoint);

    /// <summary>
    /// What one partition's part of a batch did to its commit frontier, kept until the batch lands. The
    /// frontier moves from <paramref name="From"/> to <paramref name="To"/> (equal when it does not
    /// move). <paramref name="PassedCheckpoint"/> is the highest checkpoint row that the advances read on
    /// their way (-1 for none). <paramref name="Rows"/> holds the rows that the batch puts, with their types.
    /// </summary>
    private readonly record struct LandedRows(
        int PartitionId, long From, long To, long PassedCheckpoint, Dictionary<long, RaftLogType>? Rows);

    /// <summary>
    /// The proof of each partition whose frontier advanced since the engine was opened: see
    /// <see cref="ProvenRows"/>. Changed under the partition's <see cref="commitFrontierLocks"/> entry,
    /// and read under the exclusive side of <see cref="writeGuard"/>, where no write runs. Like the
    /// probes of the frontier, it relies on the single writer per partition that the WAL scheduler gives.
    /// </summary>
    private readonly ConcurrentDictionary<int, ProvenRows> frontierProvenRows = new();

    /// <summary>
    /// Ends the proof of a partition. Callers that hold a frontier lock of another partition must release
    /// it first: see <see cref="commitFrontierLocks"/> for the lock order.
    /// </summary>
    private void ForgetProvenRows(int partitionId)
    {
        lock (CommitFrontierLock(partitionId))
            frontierProvenRows.TryRemove(partitionId, out _);
    }

    /// <summary>
    /// Updates the proof after one row landed outside a frontier advance. The common append lands above
    /// the frontier, takes no lock and changes nothing.
    /// </summary>
    private void NoteRowLanded(int partitionId, long id, RaftLogType type)
    {
        if (id > GetCommitFrontier(partitionId))
            return;

        lock (CommitFrontierLock(partitionId))
            NoteRowBelowFrontier(partitionId, id, type);
    }

    /// <summary>
    /// Updates the proof after a batch put <paramref name="rows"/> for the partition, once the frontier
    /// advance of the batch is noted.
    /// </summary>
    private void NoteRowsLanded(int partitionId, Dictionary<long, RaftLogType> rows)
    {
        lock (CommitFrontierLock(partitionId))
        {
            long frontier = GetCommitFrontier(partitionId);

            foreach ((long id, RaftLogType type) in rows)
            {
                if (id <= frontier)
                    NoteRowBelowFrontier(partitionId, id, type);
            }
        }
    }

    /// <summary>
    /// Updates the proof for one row that landed at or below the frontier: a checkpoint row can be the new
    /// highest one, and any other row can end the proof. Runs under the partition's
    /// <see cref="commitFrontierLocks"/> entry.
    /// </summary>
    private void NoteRowBelowFrontier(int partitionId, long id, RaftLogType type)
    {
        if (!frontierProvenRows.TryGetValue(partitionId, out ProvenRows proof) || id <= proof.Above)
            return;

        if (type == RaftLogType.CommittedCheckpoint)
        {
            if (id > proof.HighestCheckpoint)
                frontierProvenRows[partitionId] = proof with { HighestCheckpoint = id };
        }
        else if (type == RaftLogType.ProposedCheckpoint || id == proof.HighestCheckpoint)
            frontierProvenRows.TryRemove(partitionId, out _);
    }

    // ── Persisted acknowledged presence ──────────────────────────────────────────────────────────
    //
    // Per partition, the highest id this node will have reported as contiguously, durably held once
    // the batch carrying the value has landed — the Raft layer's presence frontier projected over the
    // batch (RaftWriteAhead.ProjectPresenceAfter), folded per partition in FIFO order by the scheduler
    // and staged into the SAME WriteBatch as the rows. It is the durable record of what this node
    // promised its leader. A restore whose reconstructed contiguous frontier falls below it has lost
    // acknowledged entries (a synced tail truncated after its fsync, which TolerateCorruptedTailRecords
    // cannot tell from a torn write) and the partition is quarantined instead of voting from the
    // shorter log — see RaftPartitionStorageState.LostAcknowledgedEntries.
    //
    // Invariants the lost-entries check depends on:
    //  * The value is ASSIGNED, never maximised. In FIFO order it is non-decreasing except across a
    //    regression (a failed write), which the Raft layer corrects with an operation that carries the
    //    lowered value; a max() would discard that correction and the next restore would report a loss
    //    that never happened.
    //  * Every path that removes rows clamps it to what survives: TruncateLogsAfter and the proposed-
    //    only sweep clamp to the cut, a truncating snapshot install sets it to the boundary (a retained
    //    one raises it to the boundary, which the certified checkpoint row covers), and
    //    DeletePartitionWAL removes it. Same batch as the deletes, so clamp and removal are atomic.
    //  * It is never raised above a value the Raft layer supplied: the projection is conservative
    //    (ids buffered over a gap are not counted until the gap fills), so a false "loss" cannot come
    //    from the backend over-promising.
    //  * -1 (absent) disables the check: a fresh partition, or a directory written before the key
    //    existed. The first batch that carries a value turns it on. No format-version bump: an older
    //    binary ignores the key, which is the conservative direction.

    /// <summary>Cache for <see cref="AckedPresenceKey"/>; key bytes are immutable once built.</summary>
    private readonly ConcurrentDictionary<int, byte[]> ackedPresenceKeys = new();

    /// <summary>
    /// In-memory copy of the persisted acknowledged-presence watermark per partition (-1 = none).
    /// Assigned only AFTER the carrying batch was applied, set exactly under the exclusive write guard
    /// by the clamping paths, and cleared by <see cref="ReopenEngine"/> so a reopened engine reloads
    /// from metadata.
    /// </summary>
    private readonly ConcurrentDictionary<int, long> ackedPresenceCache = new();

    /// <summary>Builds the metadata-CF key that stores the acknowledged-presence watermark for a partition.</summary>
    private byte[] AckedPresenceKey(int partitionId) =>
        ackedPresenceKeys.GetOrAdd(partitionId, static pid => Encoding.UTF8.GetBytes($"raft_acked_presence_p{pid}"));

    /// <summary>
    /// Returns the acknowledged-presence watermark for <paramref name="partitionId"/> (-1 = none
    /// recorded), loading it from the metadata CF on first use. Engine lease held by the caller.
    /// </summary>
    private long GetAckedPresence(int partitionId)
    {
        if (ackedPresenceCache.TryGetValue(partitionId, out long cached))
            return cached;

        byte[] value = db.Get(AckedPresenceKey(partitionId), cf: metadataColumnFamily);
        long persisted = value is not null && long.TryParse(Encoding.UTF8.GetString(value), out long id) ? id : -1;

        return ackedPresenceCache.TryAdd(partitionId, persisted) ? persisted : ackedPresenceCache[partitionId];
    }

    /// <summary>Stages an acknowledged-presence put so it lands atomically with the batch's other mutations.</summary>
    private void PutAckedPresenceToBatch(WriteBatch writeBatch, int partitionId, long value) =>
        writeBatch.Put(AckedPresenceKey(partitionId), Encoding.UTF8.GetBytes(value.ToString()), cf: metadataColumnFamily);

    /// <inheritdoc/>
    public long GetAcknowledgedPresence(int partitionId)
    {
        try
        {
            using EngineLease lease = AcquireEngine();
            return GetAckedPresence(partitionId);
        }
        catch (Exception ex) when (LatchIfCorruption(ex))
        {
            throw;
        }
    }

    /// <inheritdoc/>
    /// <remarks>
    /// Taken under the exclusive side of <see cref="writeGuard"/>: an assignment from outside a batch
    /// must not interleave with a batch staging the same partition's watermark, or the two could land
    /// in the opposite order and leave the higher value durable.
    /// </remarks>
    public bool SetAcknowledgedPresence(int partitionId, long value)
    {
        bool ok = SetAcknowledgedPresenceCore(partitionId, value);

        if (!ok && TryRecoverEngineAfterFailure())
            ok = SetAcknowledgedPresenceCore(partitionId, value);

        if (ok)
            NoteStorageSuccess();

        return ok;
    }

    private bool SetAcknowledgedPresenceCore(int partitionId, long value)
    {
        try
        {
            using EngineLease lease = AcquireEngineForWrite();

            writeGuard.EnterWriteLock();
            try
            {
                if (value < 0)
                    RemoveAttested(AckedPresenceKey(partitionId), metadataColumnFamily, writeOptions);
                else
                    PutAttested(AckedPresenceKey(partitionId), Encoding.UTF8.GetBytes(value.ToString()), metadataColumnFamily, writeOptions);

                ackedPresenceCache[partitionId] = Math.Max(value, -1);
                return true;
            }
            finally
            {
                writeGuard.ExitWriteLock();
            }
        }
        catch (Exception ex)
        {
            logger.LogError("SetAcknowledgedPresence({PartitionId}, {Value}): {Message}", partitionId, value, ex.Message);

            NoteStorageFailure(ex);
            return false;
        }
    }

    /// <summary>Builds the metadata-CF key that stores the compaction floor for a partition.</summary>
    private byte[] CompactionFloorKey(int partitionId) =>
        compactionFloorKeys.GetOrAdd(partitionId, static pid => Encoding.UTF8.GetBytes($"raft_compaction_floor_p{pid}"));

    /// <summary>
    /// Returns the compaction floor for <paramref name="partitionId"/> — rows with a smaller id are
    /// logically deleted (0 = nothing compacted) — loading it from the metadata CF on first use.
    /// See the persisted-compaction-floor region for the design.
    /// </summary>
    private long GetCompactionFloor(int partitionId)
    {
        if (compactionFloorCache.TryGetValue(partitionId, out long cached))
            return cached;

        byte[] value = db.Get(CompactionFloorKey(partitionId), cf: metadataColumnFamily);
        long persisted = value is not null && long.TryParse(Encoding.UTF8.GetString(value), out long id) ? id : 0;

        return compactionFloorCache.TryAdd(partitionId, persisted) ? persisted : compactionFloorCache[partitionId];
    }

    /// <summary>Stages a compaction-floor put so it lands atomically with the batch's other mutations.</summary>
    private void PutCompactionFloorToBatch(WriteBatch writeBatch, int partitionId, long value) =>
        writeBatch.Put(CompactionFloorKey(partitionId), Encoding.UTF8.GetBytes(value.ToString()), cf: metadataColumnFamily);

    /// <summary>Test-only view of the persisted compaction floor.</summary>
    internal long GetCompactionFloorForTesting(int partitionId)
    {
        using EngineLease lease = AcquireEngine();
        return GetCompactionFloor(partitionId);
    }

    /// <inheritdoc />
    long IWAL.GetCompactionFloor(int partitionId)
    {
        using EngineLease lease = AcquireEngine();
        return GetCompactionFloor(partitionId);
    }

    /// <summary>
    /// Reads only the header of the row at (<paramref name="partitionId"/>, <paramref name="logId"/>)
    /// via <see cref="HeaderSpanDeserializer"/>. Returns <c>Found=false</c> when the key is absent.
    /// When <paramref name="prefetched"/> holds <paramref name="logId"/>, its batched read answers
    /// instead of a point read; an id it does not hold falls back to the point read.
    /// </summary>
    private (bool Found, long Term, int Type) ProbeRowHeader(
        int partitionId, ColumnFamilyHandle cf, long logId, MarkerHeaderPrefetch? prefetched = null)
    {
        if (logId < GetCompactionFloor(partitionId))
            return default;

        if (prefetched is not null && prefetched.TryGet(logId, out (bool Found, long Term, int Type) header))
            return header;

        Span<byte> key = stackalloc byte[LogKeyWidth];
        BuildLogKey(key, partitionId, logId);
        return db.Get(key, HeaderSpanDeserializer.Instance, cf: cf);
    }

    /// <summary>
    /// Decides how far the frontier may advance for the plain <see cref="RaftLogType.Committed"/>
    /// marker <paramref name="log"/>, walking upward from <paramref name="pendingFrontier"/>.
    /// <c>Absorbed</c> is <see langword="true"/> when the walk reached <c>log.Id</c> itself — the
    /// marker then needs no row write at all. A partial advance (the walk certified part of the
    /// gap before stopping or exhausting its budget) is still returned and persisted, so a node
    /// re-anchoring after a snapshot or backfill converges across batches instead of never.
    ///
    /// <para>The walk may pass an id only on evidence that keeps every read byte-identical:</para>
    /// <list type="bullet">
    ///   <item>A durably present row of a RESOLVED type (Committed / RolledBack / either
    ///     checkpoint), or a resolution staged in the current batch (it lands atomically with the
    ///     frontier put). Never a Proposed row — that is precisely the state the frontier would
    ///     re-type, and only the absorb of its own marker may certify it.</item>
    ///   <item>An ABSENT id at or below the persisted last-checkpoint id: the checkpoint only
    ///     advances over a verified-present prefix, so absence there means compaction removed a
    ///     certified entry. Passing an absent id transforms no row. Absent spans are crossed with
    ///     one iterator hop, so a compacted multi-million-entry prefix costs O(1), not O(n).</item>
    /// </list>
    ///
    /// <para>The target row itself must be durably present with the marker's term as
    /// Proposed/Committed (or staged as Proposed in this batch); a divergent term or an absent row
    /// (a backfill first-write) refuses the absorb and the full row is written, as before.</para>
    ///
    /// <para><paramref name="stagedRows"/> holds the rows staged earlier in the same batch, with their
    /// types. <paramref name="passedCheckpoint"/> rises to each checkpoint row above the last checkpoint
    /// that the walk reads on its way, for the proof that a later checkpoint uses
    /// (<see cref="ProvenRows"/>).</para>
    ///
    /// <para><paramref name="prefetched"/> only changes how the point probes read, never what they
    /// decide: see <see cref="PrefetchMarkerHeaders"/>.</para>
    /// </summary>
    private (long NewFrontier, bool Absorbed) TryAdvanceFrontierFor(
        int partitionId,
        ColumnFamilyHandle cf,
        long pendingFrontier,
        RaftLog log,
        Dictionary<long, RaftLogType>? stagedRows,
        ref long passedCheckpoint,
        MarkerHeaderPrefetch? prefetched = null)
    {
        OnCommitFrontierAdvanceForTesting?.Invoke(partitionId, log.Id);

        long target = log.Id;
        long advanced = pendingFrontier;

        if (advanced < target - 1)
        {
            long certifiedFloor = GetLastCheckpointFromMeta(partitionId);
            long compactionFloor = GetCompactionFloor(partitionId);
            int steps = 0;

            // Two probes, chosen by where the walk stands relative to the certified checkpoint.
            //
            // AT OR BELOW the certified floor the walk needs "the next physically present id", so it
            // may hop over a compacted-certified absent span in one step. That is an iterator seek —
            // but one whose upper bound is the floor itself (BoundedIterator), so it can never run
            // into whatever sits above the checkpoint.
            //
            // ABOVE the floor the walk only ever asks "is the row at exactly F+1 present, and is it
            // resolved?", which a point read answers without touching any neighbouring key.
            //
            // The old walk used one unbounded iterator for both and paid for it after every
            // truncating snapshot install: the install deletes the whole suffix above the boundary
            // with one point tombstone per row, the frontier then sits exactly at the boundary, and
            // each commit marker's seek at boundary+1 had to skip every one of those tombstones
            // before RocksDB could report the next live key — O(deleted suffix) per marker, O(markers
            // × suffix) per group batch. On the restarted leader of the Caraxes bank-leader-kill run
            // (~130k tombstones, thousands of markers per batch) that was minutes of CPU per batch:
            // no write completed, the queue saturated, and the node voted in every election it could
            // not append for. Seeking at the compaction floor makes every dead-but-present row below
            // it read as absent, exactly as before.
            BoundedIterator certified = default;

            // Allocated once, outside the loop: a stackalloc inside a loop grows the frame on every
            // pass (CA2014). The seek below runs only when the iterator is first created.
            Span<byte> seekKey = stackalloc byte[LogKeyWidth];

            try
            {
                while (advanced < target - 1 && steps < FrontierCatchUpBound)
                {
                    steps++;
                    long next = advanced + 1;

                    // Rows staged in the current WriteBatch are invisible to the engine.
                    if (stagedRows is not null && stagedRows.TryGetValue(next, out RaftLogType stagedType))
                    {
                        if (CheckpointPrefixScan.IsUnresolved(stagedType))
                            return (advanced, false);

                        advanced = next;
                        continue;
                    }

                    if (next <= certifiedFloor)
                    {
                        long seekFrom = Math.Max(next, compactionFloor);

                        Iterator span;
                        if (!certified.IsCreated)
                        {
                            certified = NewBoundedIterator(cf, partitionId, certifiedFloor + 1);
                            span = certified.Iterator!;
                            BuildLogKey(seekKey, partitionId, seekFrom);
                            span.Seek(seekKey);
                        }
                        else
                        {
                            // The walk only moves up, so the persisted iterator only ever moves forward.
                            span = certified.Iterator!;
                            while (!IteratorEnded(span) && ParseLogIdFromKey(span.GetKeySpan()) < seekFrom)
                                span.Next();
                        }

                        // The upper bound makes "nothing left below the floor" read as invalid, which is
                        // the same answer the unbounded seek gave when the next live key sat above it.
                        long present = !IteratorEnded(span) && KeyBelongsToPartition(span.GetKeySpan(), partitionId)
                            ? ParseLogIdFromKey(span.GetKeySpan())
                            : long.MaxValue;

                        if (present > next)
                        {
                            // One hop over the whole compacted-certified absent span.
                            advanced = Math.Min(present - 1, Math.Min(certifiedFloor, target - 1));
                            continue;
                        }

                        ReadHeaderFromWire(span.GetValueSpan(), out _, out _, out _, out int presentType);
                        if (!IsResolvedRowType(presentType))
                            return (advanced, false);

                        advanced = next;
                        continue;
                    }

                    (bool found, _, int rowType) = ProbeRowHeader(partitionId, cf, next, prefetched);
                    if (!found || !IsResolvedRowType(rowType))
                        return (advanced, false);

                    if (rowType == (int)RaftLogType.CommittedCheckpoint)
                        passedCheckpoint = Math.Max(passedCheckpoint, next);

                    advanced = next;
                }
            }
            finally
            {
                certified.Dispose();
            }

            if (advanced < target - 1)
                return (advanced, false);
        }

        if (stagedRows is not null && stagedRows.TryGetValue(target, out RaftLogType targetStaged)
            && CheckpointPrefixScan.IsUnresolved(targetStaged))
            return (target, true);

        (bool targetFound, long term, int targetType) = ProbeRowHeader(partitionId, cf, target, prefetched);
        if (targetFound && term == log.Term
            && targetType is (int)RaftLogType.Proposed or (int)RaftLogType.Committed)
            return (target, true);

        return (advanced, false);
    }

    /// <summary>True for the row types the commit frontier may absorb: a resolved entry of any kind.</summary>
    private static bool IsResolvedRowType(int type) =>
        type is (int)RaftLogType.Committed
             or (int)RaftLogType.CommittedCheckpoint
             or (int)RaftLogType.RolledBack
             or (int)RaftLogType.RolledBackCheckpoint;

    /// <summary>
    /// Keys per MultiGet when <see cref="PrefetchMarkerHeaders"/> reads marker targets. Each value a
    /// MultiGet finds is a full row (payload included) that stays pinned until the call returns, so
    /// this bounds the memory one call holds. It also keeps the packed keys on the stack
    /// (128 × <see cref="LogKeyWidth"/> bytes).
    /// </summary>
    private const int MarkerHeaderReadBatchSize = 128;

    /// <summary>
    /// Reads the row headers that the frontier probes of one partition's slice of a group batch will
    /// ask for, as batched MultiGets: the target row of each <see cref="RaftLogType.Committed"/>
    /// marker above the durable <paramref name="frontier"/>. A group batch can carry thousands of
    /// markers, and each one used to cost a separate native point read. MultiGet shares the
    /// per-call work (superversion, filter and index checks per file) and, where the native library
    /// has io_uring, reads the data blocks of one file in parallel.
    ///
    /// <para><b>Why the decisions do not change.</b> The prefetch is only a cache for
    /// <see cref="ProbeRowHeader"/>; <see cref="TryAdvanceFrontierFor"/> runs the same checks in the
    /// same order. The probes already read the column family before <c>db.Write</c>, so they never
    /// saw rows staged in this batch; the staged sets cover those, as before, and they are checked
    /// before any probe. The prefetch only moves the read point to the start of the slice, which
    /// is still inside the same Write call. The set of prefetched ids does not affect correctness
    /// either: an id that was not prefetched falls back to a point read, and a prefetched id that
    /// no probe asks for costs only its read.</para>
    ///
    /// <para><b>Which ids.</b> Markers whose Proposed row is staged earlier in the same slice are left
    /// out: the walk accepts them from the staged set and never probes them (the leader often
    /// writes a proposal and its commit marker in one group batch). Ids below the compaction floor
    /// are left out, because the probe answers them without a read. Returns <see langword="null"/>
    /// when fewer than two ids remain: one MultiGet key gains nothing over one point read.</para>
    /// </summary>
    private MarkerHeaderPrefetch? PrefetchMarkerHeaders(
        int partitionId, ColumnFamilyHandle cf, List<RaftLog> logs, long frontier)
    {
        // Cheap first pass with no allocation: the hot propose-only leader batch has no markers.
        int candidates = 0;
        foreach (RaftLog log in logs)
        {
            if (log.Type == RaftLogType.Committed && log.Id > frontier)
                candidates++;
        }

        if (candidates < 2)
            return null;

        long compactionFloor = GetCompactionFloor(partitionId);
        long[] ids = ArrayPool<long>.Shared.Rent(candidates);
        int count = 0;
        HashSet<long>? proposedAhead = null;

        foreach (RaftLog log in logs)
        {
            if (log.Type is RaftLogType.Proposed or RaftLogType.ProposedCheckpoint)
                (proposedAhead ??= []).Add(log.Id);
            else if (log.Type == RaftLogType.Committed && log.Id > frontier && log.Id >= compactionFloor
                     && (proposedAhead is null || !proposedAhead.Contains(log.Id)))
                ids[count++] = log.Id;
        }

        // Sorted and de-duplicated: TryGet binary-searches the ids, and a duplicate key would only
        // repeat a read.
        Array.Sort(ids, 0, count);
        int distinct = 0;
        for (int i = 0; i < count; i++)
        {
            if (distinct == 0 || ids[distinct - 1] != ids[i])
                ids[distinct++] = ids[i];
        }

        if (distinct < 2)
        {
            ArrayPool<long>.Shared.Return(ids);
            return null;
        }

        MarkerHeaderPrefetch prefetch = new(ids, distinct);

        try
        {
            Span<byte> packedKeys = stackalloc byte[MarkerHeaderReadBatchSize * LogKeyWidth];
            Span<int> keyLengths = stackalloc int[MarkerHeaderReadBatchSize];
            keyLengths.Fill(LogKeyWidth);

            for (int start = 0; start < distinct; start += MarkerHeaderReadBatchSize)
            {
                int chunk = Math.Min(MarkerHeaderReadBatchSize, distinct - start);

                for (int i = 0; i < chunk; i++)
                    BuildLogKey(packedKeys.Slice(i * LogKeyWidth, LogKeyWidth), partitionId, ids[start + i]);

                MarkerHeaderVisitor visitor = new(prefetch, start);
                db.MultiGet(packedKeys[..(chunk * LogKeyWidth)], keyLengths[..chunk], ref visitor, cf: cf);
            }
        }
        catch
        {
            prefetch.Dispose();
            throw;
        }

        Interlocked.Add(ref markerHeadersPrefetched, distinct);
        return prefetch;
    }

    /// <summary>
    /// The row headers <see cref="PrefetchMarkerHeaders"/> read for a sorted set of ids. An id in the
    /// set with no stored row reads as <c>Found=false</c>, exactly as a point probe of an absent key
    /// does; an id outside the set is not answered, so the probe falls back to a point read. Owns
    /// pooled arrays: dispose it when the slice is staged.
    /// </summary>
    private sealed class MarkerHeaderPrefetch : IDisposable
    {
        private long[]? ids;
        private (bool Found, long Term, int Type)[]? headers;
        private readonly int count;

        public MarkerHeaderPrefetch(long[] ids, int count)
        {
            this.ids = ids;
            this.count = count;
            headers = ArrayPool<(bool Found, long Term, int Type)>.Shared.Rent(count);

            // A rented array holds stale entries; a key the MultiGet does not find must read as absent.
            headers.AsSpan(0, count).Clear();
        }

        /// <summary>Records the header of the row at position <paramref name="position"/> of the sorted ids.</summary>
        public void Set(int position, long term, int type) => headers![position] = (true, term, type);

        public bool TryGet(long logId, out (bool Found, long Term, int Type) header)
        {
            int position = Array.BinarySearch(ids!, 0, count, logId);
            if (position < 0)
            {
                header = default;
                return false;
            }

            header = headers![position];
            return true;
        }

        public void Dispose()
        {
            if (ids is not null)
            {
                ArrayPool<long>.Shared.Return(ids);
                ids = null;
            }

            if (headers is not null)
            {
                ArrayPool<(bool Found, long Term, int Type)>.Shared.Return(headers);
                headers = null;
            }
        }
    }

    /// <summary>
    /// Decodes each row a marker-header MultiGet finds in place over the pinned native value (no
    /// payload copy) and records it at its position in the sorted ids: <c>offset</c> is the
    /// position of the chunk's first key.
    /// </summary>
    private readonly struct MarkerHeaderVisitor : IMultiGetValueVisitor
    {
        private readonly MarkerHeaderPrefetch prefetch;
        private readonly int offset;

        public MarkerHeaderVisitor(MarkerHeaderPrefetch prefetch, int offset)
        {
            this.prefetch = prefetch;
            this.offset = offset;
        }

        public void OnValue(int index, ReadOnlySpan<byte> value)
        {
            ReadHeaderFromWire(value, out _, out _, out long term, out int type);
            prefetch.Set(offset + index, term, type);
        }
    }

    /// <summary>
    /// An iterator with an exclusive upper bound on the log key, plus the objects the bound's
    /// lifetime depends on. RocksDB stores the bound as a slice into the read-options object, which
    /// the iterator keeps a pointer to, so both the options and the key bytes must outlive the
    /// iterator; the key is allocated on the pinned heap so the slice can never dangle.
    ///
    /// <para><b>Why a bound at all.</b> A seek that lands inside a run of point tombstones cannot
    /// return until the engine has skipped every one of them to find the next live key — an
    /// unbounded seek pays for the whole run even when the caller only cares about a single id.
    /// The bound stops the skip the moment it passes the caller's range. <c>default</c> is the
    /// not-created state (<see cref="IsCreated"/> false), so a walk that never reaches the span
    /// the iterator serves allocates nothing.</para>
    /// </summary>
    /// <summary>
    /// True when <paramref name="iterator"/> has no current entry, after checking WHY. A RocksDB
    /// iterator that reaches a damaged block does not throw: it becomes invalid and parks the
    /// <c>Corruption</c> status on itself, so a scan that only tested <c>Valid()</c> ended early and
    /// returned a short result as if the log ended there — a restore read an empty log from a damaged
    /// SST and treated it as a fresh partition. Every scan in this file ends through this check, which
    /// rethrows a parked error as the engine's own exception: the read entry points latch it
    /// (<see cref="LatchIfCorruption"/>), the write cores report it as Errored and latch through
    /// recovery. One native call per scan end, nothing per entry.
    /// </summary>
    private static bool IteratorEnded(Iterator iterator)
    {
        if (iterator.Valid())
            return false;

        // The binding exposes no Status() on Iterator; the native getter throws the engine's own
        // exception when the iterator parked an error, and returns quietly at a normal end.
        Native.Instance.rocksdb_iter_get_error(iterator.Handle);
        return true;
    }

    private readonly struct BoundedIterator : IDisposable
    {
        public readonly Iterator? Iterator;
        private readonly ReadOptions options;
        private readonly byte[] bound;

        public BoundedIterator(Iterator iterator, ReadOptions options, byte[] bound)
        {
            Iterator = iterator;
            this.options = options;
            this.bound = bound;
        }

        public bool IsCreated => Iterator is not null;

        public void Dispose()
        {
            Iterator?.Dispose();

            // The options (and the bound they point at) must not be collected before the iterator.
            GC.KeepAlive(options);
            GC.KeepAlive(bound);
        }
    }

    /// <summary>
    /// Creates an iterator over <paramref name="cf"/> that stops at the log key of
    /// (<paramref name="partitionId"/>, <paramref name="upperIdExclusive"/>): keys at or above it are
    /// never visited, and the tombstones there are never skipped over.
    /// See <see cref="NewScanReadOptions"/> for <paramref name="asyncIO"/> and <paramref name="fillCache"/>.
    /// </summary>
    private BoundedIterator NewBoundedIterator(
        ColumnFamilyHandle cf, int partitionId, long upperIdExclusive, bool asyncIO = false, bool fillCache = true)
    {
        byte[] bound = GC.AllocateUninitializedArray<byte>(LogKeyWidth, pinned: true);
        BuildLogKey(bound, partitionId, upperIdExclusive);

        ReadOptions options = NewScanReadOptions(bound, asyncIO, fillCache);
        return new BoundedIterator(db.NewIterator(cf, options), options, bound);
    }

    /// <summary>
    /// Creates an iterator over <paramref name="cf"/> bounded at the partition's upper-bound key,
    /// so a scan of one partition's tail never walks into the next partition of a shared shard,
    /// and the step past the partition's last row never skips the tombstones beyond it.
    /// See <see cref="NewScanReadOptions"/> for <paramref name="asyncIO"/> and <paramref name="fillCache"/>.
    /// </summary>
    private BoundedIterator NewPartitionBoundedIterator(
        ColumnFamilyHandle cf, int partitionId, bool asyncIO = false, bool fillCache = true)
    {
        byte[] bound = GC.AllocateUninitializedArray<byte>(PartitionIdWidth + 1, pinned: true);
        BuildPartitionUpperBoundKey(bound, partitionId);

        ReadOptions options = NewScanReadOptions(bound, asyncIO, fillCache);
        return new BoundedIterator(db.NewIterator(cf, options), options, bound);
    }

    /// <summary>
    /// Read options for a bounded iterator.
    ///
    /// <para><paramref name="asyncIO"/> is for scans that walk many rows: restore replay, backfill
    /// range reads and the maintenance counts. RocksDB then issues its own readahead without
    /// blocking the scan on each block miss, and a seek can read the first block of each level in
    /// parallel. The reads go through io_uring only where the native library has it (the Linux glibc
    /// build); elsewhere RocksDB falls back to synchronous reads, so the option is safe on every
    /// platform. The gain is smaller than with direct reads, because this WAL does not use direct
    /// reads and the OS page cache already reads ahead for sequential scans. Short walks of one or
    /// two blocks keep it off: they never reach the readahead threshold.</para>
    ///
    /// <para><paramref name="fillCache"/> false is for scans of rows that no hot path reads again,
    /// such as the dead prefix a compaction pass counts. Those blocks must not evict the
    /// recent-tail blocks that the commit probes and backfill reads depend on.</para>
    /// </summary>
    private static ReadOptions NewScanReadOptions(byte[] upperBound, bool asyncIO, bool fillCache)
    {
        ReadOptions options = new ReadOptions().SetIterateUpperBound(upperBound);

        if (asyncIO)
            options.SetAsyncIO(true);

        if (!fillCache)
            options.SetFillCache(false);

        return options;
    }

    /// <summary>
    /// Test-only: forces the shard CF holding <paramref name="partitionId"/> to compact its whole
    /// key range down to the bottom level — a real merge, so a test can check what a (full-range)
    /// tombstone does to rows under compaction, or exercise <see cref="DropFullyDeadFiles"/> against
    /// bottom-level files without waiting for the background trivial move.
    /// </summary>
    internal void CompactShardToBottomForTesting(int partitionId)
    {
        using EngineLease lease = AcquireEngine();
        ColumnFamilyHandle cf = GetColumnFamily(partitionId);
        Native.Instance.rocksdb_compact_range_cf(
            db.Handle, cf.Handle, (byte[]?)null, UIntPtr.Zero, (byte[]?)null, UIntPtr.Zero);
    }

    /// <summary>
    /// Test-only: rewrites the persisted commit frontier to model a crash that lost the frontier
    /// put (the counterpart of demoting on-disk commit rows back to Proposed — under the frontier
    /// design the marker's durability lives in the metadata key, so a faithful crash simulation
    /// must regress both). A value &lt;= 0 removes the key entirely.
    /// </summary>
    internal void RegressCommitFrontierForTesting(int partitionId, long value)
    {
        using EngineLease lease = AcquireEngine();

        if (value <= 0)
            RemoveAttested(CommitFrontierKey(partitionId), metadataColumnFamily, writeOptions);
        else
            PutAttested(CommitFrontierKey(partitionId), Encoding.UTF8.GetBytes(value.ToString()),
                        metadataColumnFamily, writeOptions);

        commitFrontierCache[partitionId] = Math.Max(value, 0);
        ForgetProvenRows(partitionId);
    }

    /// <summary>
    /// Cached singleton reading the header fields (term, type) of a row value in place, used by
    /// the frontier probes. <c>Found</c> disambiguates a missing key (the deserializer only runs
    /// on a hit).
    /// </summary>
    private sealed class HeaderSpanDeserializer : ISpanDeserializer<(bool Found, long Term, int Type)>
    {
        public static readonly HeaderSpanDeserializer Instance = new();

        public (bool Found, long Term, int Type) Deserialize(ReadOnlySpan<byte> buffer)
        {
            ReadHeaderFromWire(buffer, out _, out _, out long term, out int type);
            return (true, term, type);
        }
    }

    /// <summary>
    /// Bounded reverse scan for the highest <see cref="RaftLogType.CommittedCheckpoint"/> id whose id is
    /// <c>≤ upperIdInclusive</c>, or <c>-1</c> if none. Used ONLY on the rare truncation-adjustment path
    /// (a truncation that removes the recorded checkpoint) to recompute the surviving checkpoint — it is
    /// never on the restore/read hot path, which is the whole point of persisting the id. Cost is O(entries
    /// between <paramref name="upperIdInclusive"/> and the surviving checkpoint), same as the old
    /// GetLastCheckpoint scan but confined to an operation that essentially never fires for committed data.
    /// </summary>
    private long ScanHighestCheckpointAtMost(int partitionId, ColumnFamilyHandle columnFamilyHandle, long upperIdInclusive)
    {
        long floor = GetCompactionFloor(partitionId);

        using Iterator? iterator = db.NewIterator(cf: columnFamilyHandle);
        SeekToLastPartitionKey(iterator, partitionId);

        while (!IteratorEnded(iterator) && KeyBelongsToPartition(iterator.GetKeySpan(), partitionId))
        {
            long id = ParseLogIdFromKey(iterator.GetKeySpan());
            if (id < floor)
                break;

            if (id <= upperIdInclusive)
            {
                ReadHeaderFromWire(iterator.GetValueSpan(), out _, out _, out _, out int type);
                if (type == (int)RaftLogType.CommittedCheckpoint)
                    return id;
            }

            iterator.Prev();
        }

        return -1;
    }

    /// <inheritdoc/>
    public RaftOperationStatus DeletePartitionWAL(int partitionId)
    {
        RaftOperationStatus status = DeletePartitionWALCore(partitionId);

        if (status == RaftOperationStatus.Errored && TryRecoverEngineAfterFailure())
            status = DeletePartitionWALCore(partitionId);

        if (status == RaftOperationStatus.Success)
            NoteStorageSuccess();

        return status;
    }

    private RaftOperationStatus DeletePartitionWALCore(int partitionId)
    {
        try
        {
            using EngineLease lease = AcquireEngineForWrite();

            ColumnFamilyHandle columnFamilyHandle = GetColumnFamily(partitionId);

            // One range tombstone covers the partition's entire key span instead of one point
            // tombstone per entry: a wipe of a large partition previously staged millions of
            // tombstones that each had to flush and compact. The iterator probe below only decides
            // whether any log row exists at all (to pick the batch vs standalone metadata delete).
            using WriteBatch writeBatch = new();

            using (Iterator? iterator = db.NewIterator(cf: columnFamilyHandle))
            {
                Span<byte> seekKey = stackalloc byte[LogKeyWidth];
                BuildLogKey(seekKey, partitionId, 0);
                iterator.Seek(seekKey);

                Span<byte> partitionPrefix = stackalloc byte[PartitionPrefixWidth];
                BuildPartitionPrefix(partitionPrefix, partitionId);

                if (!IteratorEnded(iterator) && iterator.GetKeySpan().StartsWith(partitionPrefix))
                {
                    byte[] rangeBegin = new byte[LogKeyWidth];
                    BuildLogKey(rangeBegin, partitionId, 0);

                    // ';' sorts above the ':' separator, so this bound is exclusive-above every
                    // possible log key of the partition and below every key of the next partition.
                    byte[] rangeEnd = new byte[PartitionIdWidth + 1];
                    BuildPartitionUpperBoundKey(rangeEnd, partitionId);

                    writeBatch.DeleteRange(rangeBegin, (ulong)rangeBegin.Length, rangeEnd, (ulong)rangeEnd.Length, columnFamilyHandle);
                }
            }

            // Always drop the persisted last-checkpoint id and commit frontier too: wiping the partition
            // must not leave a stale replay floor — or a stale frontier that would certify rows a reused
            // partition id later writes — for the next occupant (there is no scan fallback to correct
            // either). Batch them with the log deletes when there are any, else delete them standalone.
            // The compaction floor goes too: a reused partition id may start writing from low ids
            // again, and a stale (higher) floor would hide — and leak — those new entries.
            // Under the partition's frontier lock: an advance that read the old frontier must not put
            // it back (into the durable key or the cache) after the delete — see commitFrontierLocks.
            lock (CommitFrontierLock(partitionId))
            {
                // The acknowledged-presence watermark goes too: the partition is wiped on purpose, and a
                // stale watermark would make the next occupant of the id restore as a loss. The HLC floor
                // goes for the same reason: over an empty log the restore merges it, and the node clock
                // jumps up to 10 s ahead (see IWAL.DeletePartitionWAL). One batch whether or not rows were
                // staged: the metadata deletes are the same either way.
                writeBatch.Delete(LastCheckpointKey(partitionId), cf: metadataColumnFamily);
                writeBatch.Delete(CommitFrontierKey(partitionId), cf: metadataColumnFamily);
                writeBatch.Delete(CompactionFloorKey(partitionId), cf: metadataColumnFamily);
                writeBatch.Delete(AckedPresenceKey(partitionId), cf: metadataColumnFamily);
                writeBatch.Delete(Encoding.UTF8.GetBytes(ReconciledKey(partitionId)), cf: metadataColumnFamily);
                writeBatch.Delete(Encoding.UTF8.GetBytes(IWAL.HlcFloorKey(partitionId)), cf: metadataColumnFamily);
                ForgetProvenRows(partitionId);
                WriteAttested(writeBatch, writeOptions);

                compactionFloorCache.TryRemove(partitionId, out _);
                commitFrontierCache.TryRemove(partitionId, out _);
                ackedPresenceCache.TryRemove(partitionId, out _);
            }

            resolvedThrough.TryRemove(partitionId, out _);
            InvalidateMaxLogCache(partitionId);

            return RaftOperationStatus.Success;
        }
        catch (Exception ex)
        {
            logger.LogError("Error during DeletePartitionWAL({PartitionId}): {Message}", partitionId, ex.Message);

            NoteStorageFailure(ex);
            return RaftOperationStatus.Errored;
        }
    }

    /// <inheritdoc/>
    public RaftOperationStatus TruncateLogsAfter(int partitionId, long afterLogId)
    {
        RaftOperationStatus status = TruncateLogsAfterCore(partitionId, afterLogId);

        if (status == RaftOperationStatus.Errored && TryRecoverEngineAfterFailure())
            status = TruncateLogsAfterCore(partitionId, afterLogId);

        if (status == RaftOperationStatus.Success)
            NoteStorageSuccess();

        return status;
    }

    private RaftOperationStatus TruncateLogsAfterCore(int partitionId, long afterLogId)
    {
        try
        {
            using EngineLease lease = AcquireEngineForWrite();

            writeGuard.EnterWriteLock();
            try
            {
            ColumnFamilyHandle columnFamilyHandle = GetColumnFamily(partitionId);

            // Staged directly into the batch — see DeletePartitionWAL for the rationale.
            using WriteBatch writeBatch = new();
            int staged = 0;

            using (Iterator? iterator = db.NewIterator(cf: columnFamilyHandle))
            {
                Span<byte> seekKey = stackalloc byte[LogKeyWidth];
                BuildLogKey(seekKey, partitionId, afterLogId + 1);
                iterator.Seek(seekKey);

                Span<byte> partitionPrefix = stackalloc byte[PartitionPrefixWidth];
                BuildPartitionPrefix(partitionPrefix, partitionId);

                while (!IteratorEnded(iterator) && iterator.GetKeySpan().StartsWith(partitionPrefix))
                {
                    writeBatch.Delete(iterator.GetKeySpan(), cf: columnFamilyHandle);
                    staged++;
                    iterator.Next();
                }
            }

            // Clamp the commit frontier to the truncation boundary, even when no row was staged:
            // rows the frontier certified may already be gone (compaction can leave the frontier
            // above the surviving tail), and a fresh Proposed row later written at a truncated id
            // must never read as Committed through a stale frontier. Staged into the same batch so
            // the clamp and the deletes land atomically.
            long clampedFrontier = Math.Max(afterLogId, 0);
            bool clampFrontier = GetCommitFrontier(partitionId) > clampedFrontier;
            if (clampFrontier)
                PutCommitFrontierToBatch(writeBatch, partitionId, clampedFrontier);

            // Same for the compaction floor: rows written later at ids above afterLogId must not sit
            // below it and read as compacted. afterLogId + 1 keeps every surviving row's status.
            long clampedFloor = Math.Max(afterLogId + 1, 0);
            bool clampFloor = GetCompactionFloor(partitionId) > clampedFloor;
            if (clampFloor)
                PutCompactionFloorToBatch(writeBatch, partitionId, clampedFloor);

            // The acknowledged-presence watermark clamps to the cut too: rows above afterLogId are
            // removed by this node's own decision (a conflicting tail, a hole repair), not lost, and a
            // watermark left above the surviving log would make the next restore report a loss.
            long clampedAck = Math.Max(afterLogId, 0);
            bool clampAck = GetAckedPresence(partitionId) > clampedAck;
            if (clampAck)
                PutAckedPresenceToBatch(writeBatch, partitionId, clampedAck);

            // If the truncation removes the recorded checkpoint (it sits above afterLogId), recompute
            // the surviving checkpoint id (highest CommittedCheckpoint ≤ afterLogId, or -1) and adjust
            // the persisted value in the SAME batch. There is no scan fallback, so this must be exact.
            // Committed checkpoints are effectively never truncated, so this reverse scan almost never
            // runs and never touches the restore hot path.
            bool lowerCheckpoint = staged > 0 && GetLastCheckpointFromMeta(partitionId) > afterLogId;
            if (lowerCheckpoint)
            {
                long surviving = ScanHighestCheckpointAtMost(partitionId, columnFamilyHandle, afterLogId);
                if (surviving < 0)
                    DeleteLastCheckpointFromBatch(writeBatch, partitionId);
                else
                    PutLastCheckpointToBatch(writeBatch, partitionId, surviving);
            }

            // The frontier may have passed absent ids that only the old checkpoint or the old floor
            // answered for, and the highest checkpoint row of the proof can stand above the cut.
            if (lowerCheckpoint || clampFloor || clampFrontier)
                ForgetProvenRows(partitionId);

            if (staged > 0 || clampFrontier || clampFloor || clampAck)
                WriteAttested(writeBatch, writeOptions);

            // Rows above the cut are gone; the surviving max is somewhere at or below it.
            if (staged > 0)
                InvalidateMaxLogCache(partitionId);

            ClampResolvedThrough(partitionId, afterLogId);

            // Exact set (not a raise): truncation is the one path allowed to LOWER the frontier.
            // Runs under the exclusive writeGuard, so no concurrent Write can interleave a raise.
            if (clampFrontier)
                commitFrontierCache[partitionId] = clampedFrontier;

            if (clampFloor)
                compactionFloorCache[partitionId] = clampedFloor;

            if (clampAck)
                ackedPresenceCache[partitionId] = clampedAck;

            return RaftOperationStatus.Success;
            }
            finally
            {
                writeGuard.ExitWriteLock();
            }
        }
        catch (Exception ex)
        {
            logger.LogError("TruncateLogsAfter({PartitionId}, {AfterLogId}): {Message}", partitionId, afterLogId, ex.Message);

            NoteStorageFailure(ex);
            return RaftOperationStatus.Errored;
        }
    }

    /// <inheritdoc/>
    public RaftOperationStatus TruncateProposedLogsAfter(int partitionId, long afterLogId)
    {
        RaftOperationStatus status = TruncateProposedLogsAfterCore(partitionId, afterLogId);

        if (status == RaftOperationStatus.Errored && TryRecoverEngineAfterFailure())
            status = TruncateProposedLogsAfterCore(partitionId, afterLogId);

        if (status == RaftOperationStatus.Success)
            NoteStorageSuccess();

        return status;
    }

    private RaftOperationStatus TruncateProposedLogsAfterCore(int partitionId, long afterLogId)
    {
        // A follower append that extends the tail has nothing above its cut. The scheduler runs this
        // before every follower append batch, and the sweep below takes the EXCLUSIVE guard (stalling
        // every other partition's write on the shared engine) and opens an iterator only to find no
        // row. A cached max log id is exact whenever this runs: only the WAL scheduler writes log
        // rows, it raises the cache before the partition's previous batch completes, and it never has
        // two batches of one partition in flight — so a cached max at or below the cut proves the
        // sweep empty. An absent cache (unknown) takes the sweep.
        if (maxLogCache.TryGetValue(partitionId, out PartitionMaxLog? knownMax) && Volatile.Read(ref knownMax.Value) <= afterLogId)
            return RaftOperationStatus.Success;

        try
        {
            using EngineLease lease = AcquireEngineForWrite();

            writeGuard.EnterWriteLock();
            try
            {
                ColumnFamilyHandle columnFamilyHandle = GetColumnFamily(partitionId);

                // A Proposed row at or below the commit frontier is effectively COMMITTED (the commit
                // was persisted as the frontier instead of a row rewrite) — deleting it would silently
                // lose a committed entry. The frontier check therefore joins the type check below.
                long commitFrontier = GetCommitFrontier(partitionId);

                // Staged directly into the batch — see DeletePartitionWAL for the rationale. This runs
                // once per follower group batch in steady state, so the per-key byte[] churn mattered.
                using WriteBatch writeBatch = new();
                int staged = 0;

                // Highest id above the cut that survives this sweep (a resolved row, or a Proposed
                // row at or below the frontier), or -1 when none does: the exact max after the sweep
                // whenever it is above the cut.
                long survivingAbove = -1;

                // Bounded at the partition's upper bound so a shared shard's next partition is never
                // walked; the tail above the cut itself is scanned in full, as it must be.
                using (BoundedIterator bounded = NewPartitionBoundedIterator(columnFamilyHandle, partitionId))
                {
                    Iterator iterator = bounded.Iterator!;
                    Span<byte> seekKey = stackalloc byte[LogKeyWidth];
                    BuildLogKey(seekKey, partitionId, afterLogId + 1);
                    iterator.Seek(seekKey);

                    Span<byte> partitionPrefix = stackalloc byte[PartitionPrefixWidth];
                    BuildPartitionPrefix(partitionPrefix, partitionId);

                    while (!IteratorEnded(iterator) && iterator.GetKeySpan().StartsWith(partitionPrefix))
                    {
                        // Only unresolved (Proposed / ProposedCheckpoint) entries are removable; resolved
                        // entries are quorum-agreed and load-bearing for the commit frontier.
                        ReadHeaderFromWire(iterator.GetValueSpan(), out _, out _, out _, out int type);
                        long id = ParseLogIdFromKey(iterator.GetKeySpan());
                        if (type is (int)RaftLogType.Proposed or (int)RaftLogType.ProposedCheckpoint
                            && id > commitFrontier)
                        {
                            writeBatch.Delete(iterator.GetKeySpan(), cf: columnFamilyHandle);
                            staged++;
                        }
                        else if (id > survivingAbove)
                            survivingAbove = id;

                        iterator.Next();
                    }
                }

                if (staged > 0)
                {
                    // A Proposed row removed inside the acknowledged prefix breaks the contiguity this
                    // node promised; clamp the watermark to the cut in the same batch. In steady state
                    // the cut sits at or above the watermark (the scheduler clamps it to the accepted
                    // floor) and this is a no-op.
                    long clampedAck = Math.Max(afterLogId, 0);
                    bool clampAck = GetAckedPresence(partitionId) > clampedAck;
                    if (clampAck)
                        PutAckedPresenceToBatch(writeBatch, partitionId, clampedAck);

                    WriteAttested(writeBatch, writeOptions);

                    if (clampAck)
                        ackedPresenceCache[partitionId] = clampedAck;

                    // The sweep visited every row above the cut, so it knows the new max exactly
                    // whenever a row up there survived; otherwise the max is at or below the cut and
                    // the next GetMaxLog recomputes it (its reverse seek then crosses only the
                    // tombstones this sweep just staged).
                    if (maxLogCache.TryGetValue(partitionId, out PartitionMaxLog? cachedMax) && cachedMax.Value > afterLogId)
                    {
                        if (survivingAbove > 0)
                            SetMaxLogCache(partitionId, survivingAbove);
                        else
                            InvalidateMaxLogCache(partitionId);
                    }
                }

                // No last-checkpoint adjustment: this only removes unresolved (Proposed / ProposedCheckpoint)
                // entries, and a CommittedCheckpoint is resolved — so the recorded checkpoint is never among
                // the deleted keys. They all stand above the frontier, so what it proves holds too.
                return RaftOperationStatus.Success;
            }
            finally
            {
                writeGuard.ExitWriteLock();
            }
        }
        catch (Exception ex)
        {
            logger.LogError("TruncateProposedLogsAfter({PartitionId}, {AfterLogId}): {Message}", partitionId, afterLogId, ex.Message);

            NoteStorageFailure(ex);
            return RaftOperationStatus.Errored;
        }
    }

    /// <inheritdoc/>
    /// <remarks>
    /// The delete and the max-read are two distinct operations. The delete (<see cref="TruncateLogsAfter"/>)
    /// is held under <see cref="writeGuard"/> so it does not interleave with a concurrent append; the max-read
    /// that follows is a consistent point read. Holes are effectively absent on the fsync-paced persistent
    /// path (the storm this repair targets is in-memory only), so this method almost never fires on RocksDB.
    /// </remarks>
    public (RaftOperationStatus Status, long MaxLogId) TruncateLogsAfterAndGetMax(int partitionId, long afterLogId)
    {
        RaftOperationStatus status = TruncateLogsAfter(partitionId, afterLogId);
        if (status != RaftOperationStatus.Success)
            return (status, 0);

        return (status, GetMaxLog(partitionId));
    }

    /// <inheritdoc/>
    /// <remarks>
    /// The suffix deletes and the checkpoint put are staged into a single <see cref="WriteBatch"/> and
    /// applied with one <c>db.Write</c>, so the boundary install is atomic (RocksDB applies a batch
    /// all-or-nothing). Durability follows <paramref name="sync"/>: <c>sync:true</c> uses the instance's
    /// sync write options, else the non-sync options. This op dispatches on the read scheduler, NOT the WAL
    /// write scheduler, so the single-writer invariant does not exclude concurrent appends; the read of the
    /// boundary term + the suffix enumeration + the batch write are therefore held under <see cref="writeGuard"/>
    /// (shared with <c>Write</c> and <c>TruncateLogsAfter</c>) so an append cannot land between the scan and
    /// the delete batch and survive the truncation.
    /// </remarks>
    public (RaftOperationStatus Status, bool SuffixTruncated) InstallSnapshotBoundary(
        int partitionId, long snapshotIndex, long lastIncludedTerm, bool sync)
    {
        (RaftOperationStatus Status, bool SuffixTruncated) result = InstallSnapshotBoundaryCore(partitionId, snapshotIndex, lastIncludedTerm, sync);

        if (result.Status == RaftOperationStatus.Errored && TryRecoverEngineAfterFailure())
            result = InstallSnapshotBoundaryCore(partitionId, snapshotIndex, lastIncludedTerm, sync);

        if (result.Status == RaftOperationStatus.Success)
            NoteStorageSuccess();

        return result;
    }

    private (RaftOperationStatus Status, bool SuffixTruncated) InstallSnapshotBoundaryCore(
        int partitionId, long snapshotIndex, long lastIncludedTerm, bool sync)
    {
        WriteOptions effectiveOptions = sync ? writeOptions : NonSynchronousWriteOptions;

        try
        {
            using EngineLease lease = AcquireEngineForWrite();

            writeGuard.EnterWriteLock();
            try
            {
            ColumnFamilyHandle columnFamilyHandle = GetColumnFamily(partitionId);

            byte[] boundaryKey = new byte[LogKeyWidth];
            BuildLogKey(boundaryKey, partitionId, snapshotIndex);
            byte[]? existing = snapshotIndex < GetCompactionFloor(partitionId) ? null : db.Get(boundaryKey, cf: columnFamilyHandle);
            long localTerm = existing is null ? -1 : ReadTermFromWire(existing);

            using WriteBatch writeBatch = new();

            bool suffixTruncated = false;
            if (localTerm != lastIncludedTerm)
            {
                // Staged directly into the batch — see DeletePartitionWAL for the rationale.
                int staged = 0;
                using (BoundedIterator bounded = NewPartitionBoundedIterator(columnFamilyHandle, partitionId))
                {
                    Iterator iterator = bounded.Iterator!;
                    Span<byte> seekKey = stackalloc byte[LogKeyWidth];
                    BuildLogKey(seekKey, partitionId, snapshotIndex + 1);
                    iterator.Seek(seekKey);

                    Span<byte> partitionPrefix = stackalloc byte[PartitionPrefixWidth];
                    BuildPartitionPrefix(partitionPrefix, partitionId);

                    while (!IteratorEnded(iterator) && iterator.GetKeySpan().StartsWith(partitionPrefix))
                    {
                        writeBatch.Delete(iterator.GetKeySpan(), cf: columnFamilyHandle);
                        staged++;
                        iterator.Next();
                    }
                }

                suffixTruncated = staged > 0;
            }

            // The snapshot replaces every row below the boundary that never resolved here, so drop them:
            // an unresolved row under a last checkpoint then only ever means a checkpoint that was raised
            // wrongly (see RepairLastCheckpoint). Rows through the commit frontier are resolved.
            long firstUnattested = Math.Max(GetCommitFrontier(partitionId) + 1, GetCompactionFloor(partitionId));
            if (firstUnattested < snapshotIndex)
            {
                using BoundedIterator below = NewBoundedIterator(columnFamilyHandle, partitionId, snapshotIndex);
                Iterator iterator = below.Iterator!;
                Span<byte> seekKey = stackalloc byte[LogKeyWidth];
                BuildLogKey(seekKey, partitionId, firstUnattested);

                for (iterator.Seek(seekKey);
                     !IteratorEnded(iterator) && KeyBelongsToPartition(iterator.GetKeySpan(), partitionId);
                     iterator.Next())
                {
                    ReadHeaderFromWire(iterator.GetValueSpan(), out _, out _, out _, out int type);
                    if (CheckpointPrefixScan.IsUnresolved((RaftLogType)type))
                        writeBatch.Delete(iterator.GetKeySpan(), cf: columnFamilyHandle);
                }
            }

            // Upsert the checkpoint marker at the boundary index (same key overwrites any existing entry).
            RaftLogMessage checkpoint = new()
            {
                Partition = partitionId,
                Id = snapshotIndex,
                Term = lastIncludedTerm,
                Type = (int)RaftLogType.CommittedCheckpoint,
            };
            PutToBatch(writeBatch, checkpoint, columnFamilyHandle);

            // Persist the new last-checkpoint id atomically with the boundary install. When the suffix was
            // truncated, every entry above snapshotIndex (including any higher checkpoint) is gone, so the
            // new max is exactly snapshotIndex. When the suffix was retained, a higher checkpoint may still
            // exist above the boundary, so keep the greater of the existing recorded id and snapshotIndex.
            long newCheckpoint = suffixTruncated
                ? snapshotIndex
                : Math.Max(GetLastCheckpointFromMeta(partitionId), snapshotIndex);
            PutLastCheckpointToBatch(writeBatch, partitionId, newCheckpoint);

            // When the suffix was truncated, every row above the boundary is gone, so a higher
            // commit frontier must CLAMP to the boundary — a fresh Proposed row later written at a
            // truncated id must never read as Committed through the stale frontier. The frontier is
            // deliberately NOT raised to the boundary: it only ever certifies rows it row-verified,
            // and a raise would re-type any Proposed residue below the boundary on read.
            long currentFrontier = GetCommitFrontier(partitionId);
            bool clampFrontier = suffixTruncated && currentFrontier > snapshotIndex;
            if (clampFrontier)
                PutCommitFrontierToBatch(writeBatch, partitionId, snapshotIndex);

            // The boundary row itself must be readable, so a compaction floor above it clamps to the
            // boundary — whether or not a suffix was removed. The floor is deliberately not RAISED to
            // the boundary: rows below it stay for the ordinary compaction pass, exactly as before.
            bool clampFloor = GetCompactionFloor(partitionId) > snapshotIndex;
            if (clampFloor)
                PutCompactionFloorToBatch(writeBatch, partitionId, snapshotIndex);

            // The boundary is a certified checkpoint: it attests its whole prefix as durably held, and
            // the Raft layer seeds its presence frontier to it (SeedCommitFrontierFromSnapshot), so the
            // acknowledged-presence watermark rises to the boundary. A truncating install removed every
            // row above it, so a higher watermark clamps to it — the rows were discarded, not lost.
            long currentAck = GetAckedPresence(partitionId);
            long newAck = suffixTruncated ? snapshotIndex : Math.Max(currentAck, snapshotIndex);
            bool setAck = newAck != currentAck;
            if (setAck)
                PutAckedPresenceToBatch(writeBatch, partitionId, newAck);

            // A boundary that truncates can remove the highest checkpoint row of the proof, and a lower
            // floor uncovers compacted ids. The unresolved rows deleted below the boundary stand above the
            // frontier, which proves nothing about them.
            if (suffixTruncated || clampFloor)
                ForgetProvenRows(partitionId);

            OnAfterBoundaryScanForTesting?.Invoke();

            WriteAttested(writeBatch, effectiveOptions);

            if (clampFrontier)
                commitFrontierCache[partitionId] = snapshotIndex;

            if (clampFloor)
                compactionFloorCache[partitionId] = snapshotIndex;

            if (setAck)
                ackedPresenceCache[partitionId] = newAck;

            // With the suffix gone the boundary row is the partition's max, exactly; with the suffix
            // retained the boundary row can only raise a known max.
            if (suffixTruncated)
            {
                SetMaxLogCache(partitionId, snapshotIndex);
                ClampResolvedThrough(partitionId, snapshotIndex);
            }
            else
                RaiseMaxLogCache(partitionId, snapshotIndex);

            return (RaftOperationStatus.Success, suffixTruncated);
            }
            finally
            {
                writeGuard.ExitWriteLock();
            }
        }
        catch (Exception ex)
        {
            logger.LogError("InstallSnapshotBoundary({PartitionId}, {SnapshotIndex}): {Message}",
                partitionId, snapshotIndex, ex.Message);

            NoteStorageFailure(ex);
            return (RaftOperationStatus.Errored, false);
        }
    }

    /// <summary>
    /// Compacts and removes logs in the Write-Ahead Log (WAL) for a specific partition that are older than the given checkpoint.
    /// </summary>
    /// <param name="partitionId">
    /// The ID of the partition whose logs are to be compacted.
    /// </param>
    /// <param name="lastCheckpoint">
    /// The log index up to which logs will be considered for compaction. Logs with an ID less than this checkpoint will be removed.
    /// </param>
    /// <param name="compactNumberEntries">
    /// The maximum number of entries removed per internal iterator batch when building the write batch.
    /// </param>
    /// <param name="maxTotalEntries">
    /// When set, multiple internal batches are accumulated into one <c>db.Write</c> so a compaction
    /// pass costs a single fsync.
    /// </param>
    /// <returns>
    /// A tuple of <see cref="RaftOperationStatus"/> and the number of entries removed.
    /// </returns>
    public (RaftOperationStatus Status, int Removed) CompactLogsOlderThan(
        int partitionId,
        long lastCheckpoint,
        int compactNumberEntries,
        int? maxTotalEntries = null)
    {
        (RaftOperationStatus Status, int Removed) result = CompactLogsOlderThanCore(partitionId, lastCheckpoint, compactNumberEntries, maxTotalEntries);

        if (result.Status == RaftOperationStatus.Errored && TryRecoverEngineAfterFailure())
            result = CompactLogsOlderThanCore(partitionId, lastCheckpoint, compactNumberEntries, maxTotalEntries);

        if (result.Status == RaftOperationStatus.Success)
            NoteStorageSuccess();

        return result;
    }

    private (RaftOperationStatus Status, int Removed) CompactLogsOlderThanCore(
        int partitionId,
        long lastCheckpoint,
        int compactNumberEntries,
        int? maxTotalEntries)
    {
        int passCap = maxTotalEntries ?? compactNumberEntries;

        try
        {
            using EngineLease lease = AcquireEngineForWrite();

            ColumnFamilyHandle columnFamilyHandle = GetColumnFamily(partitionId);

            // No last-checkpoint update: the floor only ever advances to a value <= lastCheckpoint, so
            // the recorded checkpoint id (which is >= lastCheckpoint) always stays readable.
            long floor = GetCompactionFloor(partitionId);
            int removed = 0;

            // lastCheckpoint is the caller's EFFECTIVE retention floor (checkpoint composed with the
            // durability, hold and live-replica floors), and the persisted floor advances straight to
            // it: logical deletion costs one metadata put however many rows it covers, and the whole-
            // file drop below is anchored at it, so reclaim never lags the floor by more than the
            // files still in L0. The IWAL cap therefore bounds only the WORK of the counting scan
            // here, not the deletion — at the shipped cadence (one pass per ~1,000 Raft batches of
            // ~100 entries) a cap-bounded floor fell behind ingest by ~8x on the 2026-09-10 k175
            // probe and the log grew without bound; the RocksDB conformance subclass documents the
            // relaxed cap.
            long newFloor = Math.Max(floor, lastCheckpoint);

            // Removed = rows physically present in [floor, newFloor): counted exactly up to the cap,
            // and beyond the cap by arithmetic (ids are contiguous per partition), so a large backlog
            // costs O(cap) iterator steps instead of one step per dead row.
            //
            // Bounded at the new floor: the count needs nothing at or above it, so the step past the
            // last counted row never reads the live tail. The rows it reads are about to die, so they
            // must not fill the block cache; async I/O because a pass can walk up to the cap.
            using BoundedIterator bounded = NewBoundedIterator(
                columnFamilyHandle, partitionId, newFloor, asyncIO: true, fillCache: false);
            Iterator iterator = bounded.Iterator!;
            Span<byte> seekKey = stackalloc byte[LogKeyWidth];
            BuildLogKey(seekKey, partitionId, floor);
            iterator.Seek(seekKey);

            Span<byte> partitionPrefix = stackalloc byte[PartitionPrefixWidth];
            BuildPartitionPrefix(partitionPrefix, partitionId);

            long lastCountedId = -1;
            while (!IteratorEnded(iterator) && iterator.GetKeySpan().StartsWith(partitionPrefix) && removed < passCap)
            {
                long id = ParseLogIdFromKey(iterator.GetKeySpan());
                if (id >= newFloor)
                    break;

                lastCountedId = id;
                removed++;
                iterator.Next();
            }

            if (removed == passCap && !IteratorEnded(iterator) && iterator.GetKeySpan().StartsWith(partitionPrefix)
                && ParseLogIdFromKey(iterator.GetKeySpan()) < newFloor)
            {
                long remainder = newFloor - 1 - lastCountedId;
                removed = (int)Math.Min(int.MaxValue, removed + Math.Max(0, remainder));
            }

            if (newFloor > floor)
            {
                using WriteBatch writeBatch = new();
                PutCompactionFloorToBatch(writeBatch, partitionId, newFloor);

                // The tombstone that lets rows die in memory. Confined to the active memtable's span
                // when this partition owns the column family, so the flushed file's key range never
                // reaches below its own first row and L0 files stay non-overlapping (trivial moves,
                // whole-file drops). A shared column family gets the full range instead: its files
                // can never be dropped whole for one partition, so the rows must be tombstoned to
                // die at all.
                long tombstoneStart = ShardHoldsOtherPartitions(columnFamilyHandle, partitionId)
                    ? floor
                    : Math.Max(floor, ConfinedTombstoneStart(columnFamilyHandle, partitionId));

                if (tombstoneStart < newFloor)
                {
                    byte[] rangeBegin = new byte[LogKeyWidth];
                    BuildLogKey(rangeBegin, partitionId, tombstoneStart);
                    byte[] rangeEnd = new byte[LogKeyWidth];
                    BuildLogKey(rangeEnd, partitionId, newFloor);
                    writeBatch.DeleteRange(rangeBegin, (ulong)rangeBegin.Length, rangeEnd, (ulong)rangeEnd.Length, columnFamilyHandle);
                }

                // The floor is durable before any file below it is dropped (see the region comment).
                WriteAttested(writeBatch, writeOptions);
                compactionFloorCache[partitionId] = newFloor;
                LastCompactionWriteCount = 1;

                if (removed > 0)
                    logger.LogDebugRemovedFromWal(removed, partitionId);
            }
            else
            {
                LastCompactionWriteCount = 0;
            }

            // Runs on every pass, not only on an advancing one: files below an unchanged floor may
            // have been moved out of L0 since the last pass and are droppable now.
            DropFullyDeadFiles(columnFamilyHandle, partitionId, newFloor);

            return (RaftOperationStatus.Success, removed);
        }
        catch (Exception ex)
        {
            logger.LogError("Error during compact: {Message}", ex.Message);

            NoteStorageFailure(ex);
            return (RaftOperationStatus.Errored, 0);
        }
    }
    
    /// <summary>
    /// Asks RocksDB to physically delete SST files that lie ENTIRELY within the dead prefix
    /// <c>[key(partition, 0), key(partition, compactionFloor − 1)]</c> — dead data reclaimed with
    /// zero compaction rewrite, which is what is meant to remove the bulk of the log's L5/L6 write
    /// amplification. The bound is the compaction FLOOR (every id below it is retention-eligible),
    /// not the last id this pass happened to tombstone: <c>DeleteFilesInRange</c> drops whole files
    /// and needs no tombstone, so anchoring at the floor reclaims files a cap-bounded pass never
    /// tombstoned. The exclusive-of-floor upper bound (<c>floor − 1</c>) keeps the file holding the
    /// first surviving entry (id == floor) untouched. Files that straddle the bound, or that also
    /// hold another partition's keys (shard CFs are shared across partitions), are left to normal
    /// compaction.
    ///
    /// <para><b>Level 0.</b> RocksDB's <c>DeleteFilesInRange</c> considers levels 1 and below only.
    /// The floor layout makes that sufficient: with no cross-file tombstones the partition's files
    /// do not overlap, so once <see cref="RocksDbWalTuning.ShardLevel0FileNumCompactionTrigger"/>
    /// of them sit in L0 RocksDB moves them to the base level as a metadata-only trivial move
    /// (measured: zero compaction bytes, files keep their numbers), and the next pass drops them
    /// here. Files that straddle the bound (the one holding the floor row) or that also hold
    /// another partition's keys are left to normal compaction.</para>
    ///
    /// <para><b>Failures are surfaced, not swallowed.</b> A native error here means the reclaim did
    /// not happen and the dead prefix stays on disk until a later pass succeeds — the rows are
    /// logically gone through the floor regardless, so the pass itself still succeeds. It is
    /// logged at Warning with the RocksDB message so the condition is visible in a run's logs.</para>
    /// </summary>
    private void DropFullyDeadFiles(ColumnFamilyHandle columnFamilyHandle, int partitionId, long compactionFloor)
    {
        // Need at least id 1 strictly below the floor for there to be anything to drop.
        if (compactionFloor < 2)
            return;

        byte[] rangeBegin = new byte[LogKeyWidth];
        BuildLogKey(rangeBegin, partitionId, 0);
        byte[] rangeEnd = new byte[LogKeyWidth];
        BuildLogKey(rangeEnd, partitionId, compactionFloor - 1);

        IntPtr errptr = IntPtr.Zero;
        Native.Instance.rocksdb_delete_file_in_range_cf(
            db.Handle, columnFamilyHandle.Handle,
            rangeBegin, (UIntPtr)rangeBegin.Length,
            rangeEnd, (UIntPtr)rangeEnd.Length,
            out errptr);

        if (errptr != IntPtr.Zero)
        {
            string message = global::System.Runtime.InteropServices.Marshal.PtrToStringAnsi(errptr) ?? "<unknown>";
            Native.Instance.rocksdb_free(errptr);
            logger.LogWarning(
                "DeleteFilesInRange for partition {PartitionId} below floor {Floor} failed: {Message}; the dead prefix stays on disk until a later pass reclaims it",
                partitionId, compactionFloor, message);
        }
    }

    /// <summary>
    /// True when the shard column family physically holds a key of any partition other than
    /// <paramref name="partitionId"/> — two seeks, no value reads. Decided from the data rather
    /// than from the partitions this process has touched, so a partition that exists on disk but
    /// was never accessed still counts. Dead-but-present rows of a wiped partition count too,
    /// which errs toward the full-range tombstone (safe, merely slower) until they compact away.
    /// </summary>
    private bool ShardHoldsOtherPartitions(ColumnFamilyHandle columnFamilyHandle, int partitionId)
    {
        using Iterator iterator = db.NewIterator(cf: columnFamilyHandle);

        Span<byte> partitionPrefix = stackalloc byte[PartitionPrefixWidth];
        BuildPartitionPrefix(partitionPrefix, partitionId);

        iterator.SeekToFirst();
        if (!IteratorEnded(iterator) && !iterator.GetKeySpan().StartsWith(partitionPrefix))
            return true;

        Span<byte> upperBoundKey = stackalloc byte[PartitionIdWidth + 1];
        BuildPartitionUpperBoundKey(upperBoundKey, partitionId);
        iterator.Seek(upperBoundKey);

        return !IteratorEnded(iterator);
    }

    /// <summary>
    /// Lowest id a compaction tombstone may start at without reaching below the active memtable:
    /// <c>head − entries-in-active-memtable + 1 + <see cref="ConfinedTombstoneMargin"/></c>. The
    /// partition owns the column family (checked by the caller), so the active memtable's entries
    /// are its newest rows and the arithmetic is exact up to the margin. A property read failure
    /// yields <see cref="long.MaxValue"/> — no tombstone at all, which is safe: the rows flush and
    /// the whole-file drop reclaims them — rather than an unconfined tombstone that would make the
    /// flushed file overlap its predecessors and forfeit the trivial move.
    /// </summary>
    private long ConfinedTombstoneStart(ColumnFamilyHandle columnFamilyHandle, int partitionId)
    {
        if (!long.TryParse(db.GetProperty("rocksdb.num-entries-active-mem-table", columnFamilyHandle), out long activeEntries))
            return long.MaxValue;

        using Iterator iterator = db.NewIterator(cf: columnFamilyHandle);
        SeekToLastPartitionKey(iterator, partitionId);

        if (IteratorEnded(iterator) || !KeyBelongsToPartition(iterator.GetKeySpan(), partitionId))
            return long.MaxValue;

        long head = ParseLogIdFromKey(iterator.GetKeySpan());
        return Math.Max(0, head - activeEntries + 1 + ConfinedTombstoneMargin);
    }

    /// <summary>
    /// Test-only: the live SST files of the shard column family holding <paramref name="partitionId"/>,
    /// with the id span and the on-disk size of each, so a test can prove that files reach the base
    /// level with the numbers they were flushed under (moved, not rewritten), that no two files of
    /// the partition overlap, and that a whole-file drop reclaims exactly the dropped files' bytes
    /// (files of equal row counts are not equal in size, so byte accounting must be per file). Read
    /// through RocksDB's live-files metadata; names are relative (e.g. <c>/000012.sst</c>).
    /// </summary>
    internal List<(string Name, int Level, long SmallestId, long LargestId, long SizeBytes)> GetShardLiveFilesForTesting(int partitionId)
    {
        using EngineLease lease = AcquireEngine();

        string shardName = "shard" + (partitionId % MaxShards);
        List<(string, int, long, long, long)> result = [];

        IntPtr files = Native.Instance.rocksdb_livefiles(db.Handle);
        try
        {
            int count = Native.Instance.rocksdb_livefiles_count(files);
            for (int i = 0; i < count; i++)
            {
                string? cfName = global::System.Runtime.InteropServices.Marshal.PtrToStringAnsi(Native.Instance.rocksdb_livefiles_column_family_name(files, i));
                if (!string.Equals(cfName, shardName, StringComparison.Ordinal))
                    continue;

                string name = global::System.Runtime.InteropServices.Marshal.PtrToStringAnsi(Native.Instance.rocksdb_livefiles_name(files, i)) ?? "";
                int level = Native.Instance.rocksdb_livefiles_level(files, i);

                IntPtr smallestPtr = Native.Instance.rocksdb_livefiles_smallestkey(files, i, out UIntPtr smallestLen);
                IntPtr largestPtr = Native.Instance.rocksdb_livefiles_largestkey(files, i, out UIntPtr largestLen);

                byte[] smallest = new byte[(int)smallestLen];
                global::System.Runtime.InteropServices.Marshal.Copy(smallestPtr, smallest, 0, smallest.Length);
                byte[] largest = new byte[(int)largestLen];
                global::System.Runtime.InteropServices.Marshal.Copy(largestPtr, largest, 0, largest.Length);

                long smallestId = smallest.Length == LogKeyWidth && KeyBelongsToPartition(smallest, partitionId) ? ParseLogIdFromKey(smallest) : -1;
                long largestId = largest.Length == LogKeyWidth && KeyBelongsToPartition(largest, partitionId) ? ParseLogIdFromKey(largest) : -1;

                long sizeBytes = (long)Native.Instance.rocksdb_livefiles_size(files, i);

                result.Add((name, level, smallestId, largestId, sizeBytes));
            }
        }
        finally
        {
            Native.Instance.rocksdb_livefiles_destroy(files);
        }

        return result;
    }

    /// <summary>
    /// The largest serialized message size that is serialized onto a <c>stackalloc</c> buffer before
    /// falling back to an <see cref="ArrayPool{T}"/> rental. Bounds stack usage on the write path while
    /// keeping the common (small) entry copy-free of any managed allocation.
    /// </summary>
    private const int StackallocThreshold = 256;

    /// <summary>
    /// Serializes <paramref name="message"/> into <paramref name="destination"/>, which must be exactly
    /// <see cref="MessageExtensions.CalculateSize"/> bytes long (sized by the caller). The bytes produced
    /// are byte-for-byte identical to the previous <c>MemoryStream.ToArray()</c> path — Protobuf writes a
    /// canonical encoding regardless of the sink — so on-disk format is unchanged.
    /// </summary>
    private static void SerializeInto(RaftLogMessage message, Span<byte> destination)
    {
        message.WriteTo(destination);
    }

    /// <summary>
    /// Applies a shared <see cref="BlockBasedTableOptions"/> to <paramref name="cfOptions"/> when
    /// <paramref name="sharedBbto"/> is non-null, then returns <paramref name="cfOptions"/>. A no-op
    /// when <paramref name="sharedBbto"/> is null so the caller does not need a branch at each CF site.
    /// </summary>
    private static ColumnFamilyOptions ApplyCfOptions(ColumnFamilyOptions cfOptions, BlockBasedTableOptions? sharedBbto)
    {
        if (sharedBbto is not null)
            cfOptions.SetBlockBasedTableFactory(sharedBbto);
        return cfOptions;
    }

    /// <summary>
    /// Options for the shard column families, which hold the append-then-die log rows. On the
    /// RocksDB defaults (trigger 4 / slowdown 20 / stop 36) the log's write rate outran L0
    /// compaction and RocksDB throttled the Raft writer; the raised L0 triggers give the (now
    /// larger) background pool headroom before a slowdown. The write-buffer sizing widens the
    /// flush unit so an entry and the range tombstone that kills it co-reside and are dropped at
    /// flush — the CF-sizing lever against the compaction rewrite of floor-held entries measured
    /// in a write probe (compaction wrote 3.7x the flushed bytes). All values come from
    /// <see cref="RocksDbWalTuning"/>, which documents the reasoning and the memory envelope.
    /// </summary>
    private static ColumnFamilyOptions ApplyShardCfOptions(
        ColumnFamilyOptions cfOptions, BlockBasedTableOptions? sharedBbto, RocksDbWalTuning tuning)
    {
        ApplyCfOptions(cfOptions, sharedBbto);
        cfOptions.SetWriteBufferSize((ulong)tuning.ShardWriteBufferSizeBytes);
        cfOptions.SetMinWriteBufferNumberToMerge(tuning.ShardMinWriteBufferNumberToMerge);
        cfOptions.SetMaxWriteBufferNumber(tuning.ShardMaxWriteBufferNumber);
        cfOptions.SetLevel0FileNumCompactionTrigger(tuning.ShardLevel0FileNumCompactionTrigger);
        cfOptions.SetLevel0SlowdownWritesTrigger(tuning.ShardLevel0SlowdownWritesTrigger);
        cfOptions.SetLevel0StopWritesTrigger(tuning.ShardLevel0StopWritesTrigger);

        // Layout knobs (inert at the defaults, kept for probes): the floor layout no longer needs
        // them — files move out of L0 without rewrite and are dropped whole — but a probe can still
        // change the base-level size or switch to universal to compare.
        if (tuning.ShardMaxBytesForLevelBase > 0)
            cfOptions.SetMaxBytesForLevelBase((ulong)tuning.ShardMaxBytesForLevelBase);
        if (tuning.ShardUniversalCompaction)
            cfOptions.SetCompactionStyle(Compaction.Universal);

        return cfOptions;
    }

    private static void BuildLogKey(Span<byte> result, int partitionId, long logId)
    {
        if (result.Length != LogKeyWidth)
            throw new ArgumentException($"RocksDB WAL log keys must be {LogKeyWidth} bytes.", nameof(result));

        ToDecimalBytes(result[..PartitionIdWidth], partitionId);
        result[PartitionIdWidth] = LogKeySeparator;
        ToDecimalBytes(result[(PartitionIdWidth + 1)..], logId);
    }

    private static void BuildPartitionUpperBoundKey(Span<byte> result, int partitionId)
    {
        if (result.Length != PartitionIdWidth + 1)
            throw new ArgumentException($"RocksDB WAL partition upper-bound keys must be {PartitionIdWidth + 1} bytes.", nameof(result));

        ToDecimalBytes(result[..PartitionIdWidth], partitionId);
        result[PartitionIdWidth] = PartitionUpperBoundSeparator;
    }

    /// <summary>
    /// Decodes the log id from a fixed-width WAL key without touching the stored value. The key is
    /// authoritative for both partition and id — <see cref="BuildLogKey"/> derives it from the message's
    /// own <c>Partition</c>/<c>Id</c> on every write — so scans that need only those two fields can skip
    /// reading (and copying out of native memory) the entry's value entirely.
    /// </summary>
    private static long ParseLogIdFromKey(ReadOnlySpan<byte> key)
    {
        long id = 0;

        for (int i = PartitionIdWidth + 1; i < key.Length; i++)
            id = (id * 10) + (key[i] - (byte)'0');

        return id;
    }

    /// <summary>Width of the partition prefix of a log key: the padded partition id plus separator.</summary>
    private const int PartitionPrefixWidth = PartitionIdWidth + 1;

    /// <summary>
    /// Fills <paramref name="prefix"/> (exactly <see cref="PartitionPrefixWidth"/> bytes) with the
    /// partition's log-key prefix. Per-entry scan loops build this once before the loop and compare
    /// with <c>StartsWith</c> directly — the prefix is loop-invariant, and rebuilding it per scanned
    /// entry (as <see cref="KeyBelongsToPartition"/> does) costs a 10-byte fill + digit loop each time.
    /// </summary>
    private static void BuildPartitionPrefix(Span<byte> prefix, int partitionId)
    {
        ToDecimalBytes(prefix[..PartitionIdWidth], partitionId);
        prefix[PartitionIdWidth] = LogKeySeparator;
    }

    private static bool KeyBelongsToPartition(ReadOnlySpan<byte> key, int partitionId)
    {
        Span<byte> prefix = stackalloc byte[PartitionPrefixWidth];
        BuildPartitionPrefix(prefix, partitionId);

        return key.StartsWith(prefix);
    }

    private static void SeekToLastPartitionKey(Iterator iterator, int partitionId)
    {
        Span<byte> upperBoundKey = stackalloc byte[PartitionIdWidth + 1];
        BuildPartitionUpperBoundKey(upperBoundKey, partitionId);

        iterator.Seek(upperBoundKey);

        if (!IteratorEnded(iterator))
            iterator.Prev();
        else
            iterator.SeekToLast();
    }

    /// <summary>
    /// Converts the specified long value into its decimal representation as a sequence of ASCII bytes
    /// and stores it into the provided span buffer. The resulting buffer is left-padded with '0'
    /// characters to reach a fixed width.
    ///
    /// This ensures the logs will be written and ordered in lexicographical order.
    /// </summary>
    /// <param name="result">
    /// The span of bytes where the decimal ASCII representation will be stored. The span must
    /// have sufficient space to accommodate the fixed width.
    /// </param>
    /// <param name="value">
    /// The long value to be converted into its decimal ASCII byte representation.
    /// </param>
    private static void ToDecimalBytes(Span<byte> result, long value)
    {
        // 1) Pre‑fill with ASCII '0'
        for (int i = 0; i < result.Length; i++)
            result[i] = (byte)'0';

        // 2) Write digits right‑to‑left
        int pos = result.Length - 1;
        do
        {
            result[pos--] = (byte)('0' + (value % 10));
            value /= 10;
        }
        while (value > 0);        
    }

    public void Dispose()
    {
        GC.SuppressFinalize(this);

        engineGuard.EnterWriteLock();
        try
        {
            if (!engineClosed)
            {
                engineClosed = true;
                db.Dispose();
            }
        }
        finally
        {
            engineGuard.ExitWriteLock();
        }

        replayWitness.Dispose();
        hardStateLedger.Dispose();
        syncLedger.Dispose();
        writeGuard.Dispose();
        engineGuard.Dispose();
    }
}
