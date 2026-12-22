
using System.Buffers;
using System.Diagnostics;
using Kommander.Data;
using Kommander.Diagnostics;
using Kommander.Logging;
using Kommander.Support.Collections;
using Kommander.System;
using Kommander.Time;
using Kommander.WAL;
using Kommander.WAL.Data;
using Microsoft.Extensions.Logging;

namespace Kommander;

/// <summary>
/// Manages the write-ahead log (WAL) for a Raft partition. Provides functionality for
/// recovering logs, proposing new operations, committing or rolling back changes,
/// and managing Raft log compaction.
/// </summary>
public sealed class RaftWriteAhead
{
    private readonly RaftManager manager;

    private readonly Action<RaftWalCompletion> onComplete;

    private readonly RaftPartition partition;

    private readonly IWAL walAdapter;

    private readonly ILogger<IRaft> logger;

    /// <summary>
    /// A private dictionary to store and manage collections of <see cref="RaftLog"/> objects
    /// categorized by their respective actions (<see cref="RaftLogAction"/>). This dictionary
    /// is utilized to track operations such as propose, commit, and rollback for logs during
    /// the write-ahead process in the Raft consensus algorithm.
    ///
    /// By grouping logs based on their actions we can enqueue the write operations in the
    /// persistence (rocksdb or sqlite) in a more efficient way.
    /// </summary>
    private readonly SmallDictionary<RaftLogAction, List<RaftLog>> plan = new(3);

    /// <summary>
    /// The order <see cref="EnqueueProposeOrCommit"/> flattens the write plan: proposes first,
    /// resolutions last, so within one physical batch the resolved row state always wins over a
    /// stale duplicate Proposed copy of the same id (last put wins). See the note at the flatten
    /// loop for why iterating the reused dictionary directly was order-nondeterministic.
    /// </summary>
    private static readonly RaftLogAction[] PlanFlattenOrder =
        [RaftLogAction.Propose, RaftLogAction.Rollback, RaftLogAction.Commit];
    
    private readonly int compactEveryOperations;
    
    private readonly int compactNumberEntries;

    private readonly int maxEntriesPerCompaction;

    private bool recovered;

    // ── Soft restore floor (the "soft checkpoint") ───────────────────────────────────────────────
    // A durable CommittedCheckpoint (the HARD checkpoint) is the compaction anchor: entries below
    // it are removed, so it must stay conservative (it is fenced by the application-durability
    // floor and by follower retention). The application-durability floor itself, however, can sit
    // far ABOVE the last hard checkpoint — exactly the state a blocked compaction leaves behind —
    // and every entry at or below that floor is already durably applied by the application.
    // Redelivering those entries on restore is pure replay cost: it made cold-restart time
    // proportional to workload runtime instead of to the application's flush lag.
    //
    // The three fields below carry the floor from LoadRestoreLogsAsync (phase 1) to
    // CompleteRestoreAsync (phase 2). They are written once in phase 1 and read once in phase 2;
    // the executor handoff between the phases orders the accesses.
    //
    // restoreDeliveryFloor: committed CONSUMER entries with id <= this are not redelivered via
    // OnLogRestored. System-partition coordinator entries are exempt — the coordinator rebuilds
    // its in-memory state (roster, partition map) from replay, and the application floor says
    // nothing about that state. -1 = no floor (no provider, or "no opinion").
    private long restoreDeliveryFloor = -1;

    // restoreSoftFloorIndex/Term: when > 0, the restore read was NARROWED to start at
    // restoreSoftFloorIndex + 1 and the frontier scan must be seeded as if a CommittedCheckpoint
    // sat at this position — the floor certifies its whole prefix committed (the application can
    // only durably apply entries that were delivered as committed, and delivery is contiguous).
    // Only set when the WAL was proven to still hold the entry at the floor, so the (term, index)
    // freshness pair advertised after restore describes a real on-disk entry.
    private long restoreSoftFloorIndex = -1;

    private long restoreSoftFloorTerm;

    // The HLC timestamp of the entry at restoreSoftFloorIndex, read with its term. The narrowed read
    // starts above the floor entry, so without this value the restore would not see the newest
    // timestamp of the prefix the read skips (committed entry timestamps rise with the log index, so
    // the floor entry carries it). CompleteRestoreAsync counts it in the restored maximum.
    private HLCTimestamp restoreSoftFloorTime = HLCTimestamp.Zero;

    /// <summary>
    /// The backend's compaction floor as read in restore Phase 1 (0 when nothing was compacted or the
    /// backend does not record it). Ids below it were compacted under a durable checkpoint, so the
    /// frontier scan in <see cref="CompleteRestoreAsync"/> may start from floor - 1 — the one
    /// certificate that survives a crash which reverts the checkpoint row's own commit marker.
    /// </summary>
    private long restoreCompactionFloor;

    /// <summary>
    /// The application's durable floor as the provider reported it in Phase 1 (-1 = none / no
    /// opinion), carried to Phase 2 for the storage verdict.
    /// </summary>
    private long restoreDurablyApplied = -1;

    /// <summary>
    /// Set in Phase 1 when the application's durable floor sits below the backend's compaction floor:
    /// the entries in (floor, compactionFloor) that the application still needs were compacted, so
    /// Phase 2 refuses consumer replay (delivering the surviving suffix onto a store missing its
    /// prefix would corrupt the application's state) and the state machine holds live applies and
    /// asks the leader for a snapshot — see <see cref="RaftPartitionStorageState.ApplicationFloorBelowCompaction"/>.
    /// System-coordinator entries are exempt: the coordinator rebuilds from replay and the
    /// checkpoint snapshot, and the application floor says nothing about them.
    /// </summary>
    private bool restoreApplicationFloorBelowCompaction;

    /// <summary>
    /// What the restore concluded about this partition's storage, for the state machine to act on
    /// (<see cref="GetRestoreStorageVerdict"/>). <see cref="RaftRestoreStorageVerdict.None"/> until
    /// Phase 2 has run. Written once on the executor, read once by the state machine right after.
    /// </summary>
    private RaftRestoreStorageVerdict restoreStorageVerdict = RaftRestoreStorageVerdict.None;

    private long proposeIndex = 1;

    private long commitIndex = 1;

    // Out-of-order resolved (Committed/RolledBack) ids buffered until the gap below them fills,
    // so the follower's commit frontier (commitIndex) only ever advances over a contiguous prefix.
    // The unanchored live-propose broadcast delivers entries out of order under load; without this
    // buffer the frontier either overshoots a hole (applying entries before their predecessors,
    // which slows WriteOperationCompleted) or — if advanced only on an exact match — freezes at the
    // first reordered entry. Touched only on the partition's serialized executor path.
    private readonly SortedSet<long> pendingResolved = new();

    /// <summary>Throttle for <see cref="LogStaleProposedSkipped"/>: executor thread only.</summary>
    private long lastStaleProposedLogTicks;
    private int suppressedStaleProposedLogs;

    /// <summary>
    /// Running count of stale-duplicate skips since this instance was constructed, as opposed to
    /// the per-window <see cref="suppressedStaleProposedLogs"/> which resets on every emitted line.
    /// Surfaced through <see cref="GetStaleProposedSkippedCount"/> so a harness can read the total
    /// rather than reconstructing it by parsing throttled log lines — "fired occasionally" versus
    /// "fired constantly" is the distinction that matters, and only a running total answers it from
    /// a single observation. In memory, so it starts again at zero on every restart: it is a floor,
    /// not a lifetime total, and the log lines are the record that survives a crash. Written on the
    /// executor thread, read from arbitrary threads; see the accessor for the read discipline.
    /// </summary>
    private long staleProposedSkipped;

    // Reused across follower appends to collect this batch's resolved ids; applied to the frontier
    // only after the WAL enqueue succeeds, so a backpressure rejection needs no frontier rollback.
    private readonly List<long> resolvedThisBatch = [];

    // ── Durable HLC high-water mark ──────────────────────────────────────────────────────────────
    // Cached copy of the persisted per-partition HLC floor (see IWAL.PersistHlcFloor). The write
    // paths keep the persisted bound HlcFloorSlackMs AHEAD of the maximum entry timestamp they
    // observe, so persistence costs one metadata write per slack window rather than one per entry.
    // On restore the node clock is floored before anything can mint new timestamps — without this,
    // a node restarted after a clock correction minted timestamps BELOW entries it had just restored
    // (reproduced on all three backends in the 2026-09-09 HLC drift review), and downstream
    // consumers ordering by HLC then rejected newer mutations. The restore merges the exact maximum
    // timestamp it read back, not this padded bound: the bound runs up to HlcFloorSlackMs ahead of
    // real time, and merging it moved the node clock (and through Raft messages every node's clock)
    // that far ahead on each restart, which ended HLC-measured application leases early (Kahuna DST
    // lock-mutual-exclusion). The bound is merged only as a logged fallback, when the read lacks the
    // observation that wrote it (see CompleteRestoreAsync). Touched only on the partition's
    // serialized executor path.
    private long persistedHlcFloorL;

    /// <summary>
    /// How far the persisted HLC bound runs ahead of the entry timestamp that wrote it. The restore
    /// fallback merges that bound, so this is also the largest lead over the wall clock that a healthy
    /// node can have. <see cref="RaftConfiguration.Validate"/> refuses a
    /// <see cref="RaftConfiguration.MaxClockOffset"/> that is not above it: a smaller limit would refuse
    /// the messages of a healthy node after that fallback.
    /// </summary>
    internal const long HlcFloorSlackMs = 10_000;

    /// <summary>
    /// Advances the durable HLC high-water mark when an observed entry timestamp reaches the
    /// persisted bound. A failed metadata write is tolerated: the cache stays behind, so the next
    /// write retries, and the restore path independently merges the timestamps it reads back.
    /// </summary>
    private void RecordHlcHighWater(long observedL)
    {
        if (observedL <= 0 || observedL < persistedHlcFloorL)
            return;

        long target = observedL + HlcFloorSlackMs;

        // Queued on the WAL scheduler, never written inline: the metadata write is cheap only while the
        // engine answers, and written on the executor it held the partition for the length of a device
        // stall once per slack window — the 15 s ReplicateLogs and 16 s AppendLogs dispatches of the
        // CamusDB slow-disk runs, during which the node could neither heartbeat nor learn a new leader.
        // The cache advances at enqueue (the scheduler is per-partition FIFO, so the bound is durable no
        // later than the entries queued after it); a failed write regresses it through
        // NoteHlcFloorWriteFailed so the next observation retries, and the restore path independently
        // merges the timestamps it reads back. A full queue simply defers the write to the next call.
        WALWriteOperation operation = new(
            onComplete,
            Interlocked.Increment(ref walOperationSequence),
            WALWriteOperationType.HlcFloor,
            (partition.PartitionId, []),
            metadataValue: target);

        try
        {
            manager.WalScheduler.Enqueue(operation);
        }
        catch (WAL.IO.BackpressureExceededException)
        {
            return;
        }

        persistedHlcFloorL = target;
    }

    /// <summary>
    /// Regresses the cached HLC high-water bound after the queued write for <paramref name="target"/>
    /// failed, so the next observed timestamp above the previous bound retries the write.
    /// </summary>
    public void NoteHlcFloorWriteFailed(long target)
    {
        if (target > 0 && persistedHlcFloorL >= target)
            persistedHlcFloorL = target - HlcFloorSlackMs;
    }

    /// <summary>
    /// Floors the node clock at restore from <paramref name="restoredMax"/>, the newest timestamp the
    /// restore read returned (the soft-floor entry included), and from the cached persisted bound
    /// <see cref="persistedHlcFloorL"/> (<c>F</c>). Called on the executor before replay and before
    /// the partition serves.
    /// <para>
    /// <b>Why the exact maximum and not <c>F</c>.</b> <c>F</c> was written as <c>o + HlcFloorSlackMs</c>
    /// by an observed entry timestamp <c>o</c>, and every later observation stayed below <c>F</c>. So
    /// <c>F</c> runs up to 10 s ahead of the newest entry, and of real time. The clock is shared by
    /// every partition of the node and every Raft message carries it, so merging <c>F</c> moved the whole
    /// cluster up to 10 s ahead on each restart, and application leases measured on the HLC ended that
    /// much early (Kahuna DST: a second lock owner while the first lease was still valid in real time).
    /// </para>
    /// <para>
    /// <b>Why <c>R &gt;= o</c> is enough.</b> The restore read holds the newest durable entry of the log:
    /// compaction keeps the checkpoint row and everything above it, and a narrowed read adds the
    /// soft-floor entry's time. Committed entry timestamps rise with the log index (each leader's clock
    /// covers the entries it holds when it stamps a new one: appends and backfill merge the sender's
    /// clock before they write, and a snapshot install merges the sender's clock too). So <c>R</c> is the
    /// newest timestamp of every entry the node holds, and <c>R &gt;= o</c> shows the read did not lose the
    /// entry that wrote <c>F</c>.
    /// </para>
    /// <para>
    /// <b>Fallback.</b> <c>R &lt; o</c> means the observation that wrote <c>F</c> is not in the read: an
    /// empty log, a log that holds only a snapshot boundary row (written with a zero timestamp), or a
    /// tail that was truncated or lost. Then <c>F</c> is the only bound that covers what the node held,
    /// so it is merged as before, at the cost of the 10 s jump, with a warning and a metric. A log that
    /// the node emptied on purpose does not come here: <see cref="IWAL.DeletePartitionWAL"/> removes
    /// <c>F</c> with the entries, so a partition the node hosts again restores without a bound. The cache
    /// keeps <c>F</c> either way, so the write path writes no new bound until an observation reaches it.
    /// </para>
    /// <para>
    /// <b>No limit here.</b> <see cref="RaftConfiguration.MaxClockOffset"/> does not apply to the local
    /// log. A merged value that is past the limit suspends the limit on this node, see
    /// <see cref="Kommander.Time.ClockOffsetMonitor.NoteRestoredClock"/>.
    /// </para>
    /// </summary>
    private void MergeRestoredHlcFloor(HLCTimestamp restoredMax)
    {
        long floorL = persistedHlcFloorL;
        long floorObservationL = floorL - HlcFloorSlackMs;

        if (floorL > 0 && restoredMax.L < floorObservationL)
        {
            manager.Logger.LogWarnRestoreHlcFloorFallback(
                manager.LocalEndpoint, partition.PartitionId, restoredMax.L, floorL, HlcFloorSlackMs);
            KommanderMetrics.RecordRestoreHlcFloorFallback(partition.PartitionId);
            manager.HybridLogicalClock.ReceiveEvent(manager.LocalNodeId, new HLClockMessage(floorL, 0u));
            manager.ClockMonitor.NoteRestoredClock(floorL);
            return;
        }

        if (restoredMax.L > 0)
        {
            manager.HybridLogicalClock.ReceiveEvent(manager.LocalNodeId, new HLClockMessage(restoredMax.L, restoredMax.C));
            manager.ClockMonitor.NoteRestoredClock(restoredMax.L);
        }
    }

    // ── Contiguous-presence frontier ─────────────────────────────────────────────────────────────
    // The next slot after the largest id L such that every id through L is durably present in the
    // WAL (any entry type — Proposed, Committed, RolledBack, checkpoints). Unlike the raw max id
    // (Keys.Max), this can never overshoot a hole: the unanchored live-propose broadcast can write
    // a lone high entry over a gap on a behind follower, and the raw max would then advertise log
    // freshness this node does not have. Election freshness (Raft §5.4.1) assumes the candidate's
    // index describes a contiguous log — comparing raw max ids lets a node with holes win an
    // election while missing committed entries, and then serve with an incomplete consumer
    // projection. Advanced on the partition's serialized executor path, like commitIndex.
    private long presentIndex = 1;

    /// <summary>Term of the entry at the presence frontier (<see cref="presentIndex"/> − 1), so a
    /// candidate advertises a (term, index) pair that describes the same log position. 0 when the
    /// frontier has no entry (empty log).</summary>
    private long presentTerm;

    // ── Durable presence and the published commit index ───────────────────────────────────
    // commitIndex and presentIndex above advance at ENQUEUE time (the scheduler is per-partition
    // FIFO, so an accepted write lands before anything enqueued after it) and are regressed by
    // RegressFrontiersAfterFailedWriteAsync when the write later fails. That is right for the
    // consumers INSIDE the replication protocol — election freshness, heartbeat acks, the apply
    // bound — which must see a failed range as missing so the leader re-ships it. It is wrong for
    // anything outside the protocol: a follower that reported "committed through 1" while entry 1
    // was still queued and then "committed through 0" after the disk refused it told an observer
    // that an acknowledged entry was un-committed (the nightly search's committed-ids-monotonic
    // finding, GA run 34577216505, every night from 2026-09-06). The truth is that entry 1 was
    // committed cluster-wide but never held here, so this node's Raft commitIndex — the
    // min(leaderCommit, last entry it HOLDS) of §5.3 — never covered it.
    //
    // durablePresentIndex is the presence frontier advanced only on a SUCCESSFUL completion
    // (MarkDurablyWritten), gap-buffered like presentIndex. publishedCommitIndex is the high-water
    // mark of min(commitIndex, durablePresentIndex, publishHoldFloor): it covers an id only once
    // this node both knows the id resolved and holds that entry on disk (a row of the same id from
    // an older term does not count; see the publish holds below), and it never moves backwards
    // within one process lifetime (a restore re-derives it from the disk, which is the one
    // legitimate reset). It is
    // what GetDurableCommitIndex publishes to IRaft.GetCommitIndex and the partition view; the
    // protocol paths keep reading GetCommitIndex. Single writer: the partition executor.
    private long durablePresentIndex = 1;

    private readonly SortedSet<long> pendingDurable = new();

    // ── Publish holds ──────────────────────────────────────────────────────────────────────
    // durablePresentIndex counts a row by its id only, so it cannot see that a queued write
    // REPLACES the row it already counted. A follower that holds a deposed leader's Proposed rows
    // at 9 and 10 keeps them inside durablePresentIndex; when the new leader's rows for 9 and 10
    // arrive typed Committed, the enqueue advances commitIndex over them at once, and the minimum
    // of the two frontiers then published 10 while the disk still held the old term at 9 and the
    // replacement waited in the WAL queue (Kahuna simulation, seed 906, slow log in Blocking mode:
    // committed index 9 disagreed across nodes). A logical-latency store lands a queued write at
    // once, so no simulation reached the window; a real disk holds it open for the replacement's
    // whole write.
    //
    // A publish hold closes it: each follower append records, under its operation id, the lowest
    // id it writes that this node had not resolved before the batch, and publishedCommitIndex may
    // not cover that id until the operation completes (ReleasePublishHold, called by the
    // completion router for a success or a failure). The follower cannot tell a divergent row
    // from a re-shipped copy of the same entry without a read, so every such append holds,
    // commit markers over present Proposed rows included: on a follower the published index
    // moves when the marker write completes rather than when it is queued. A first write needs
    // no hold (durablePresentIndex already waits for it), but it is held too, because whether an
    // earlier queued write put a row at the id is not always visible here: a failed write
    // regresses presentIndex below rows that later writes queued. Ids resolved before the batch
    // are not held: a re-ship of a resolved row writes the entry the node already published, and
    // holding it would stall the published index behind every overlapping backfill.
    //
    // The hold is a separate cap rather than a lowered durablePresentIndex on purpose. A
    // completion re-certifies only the ids its own write carried, so a lowered frontier would stop
    // at the first id above the replaced row that the batch did not re-write, and the frontier the
    // follower reports to its leader (GetDurableCommitFrontier) would drop with it. The leader's
    // own paths take no hold: a leader commits at the propose quorum and writes its marker over
    // the same entry later by design. Single writer: the partition executor.
    private readonly Dictionary<long, long> publishHolds = new();

    // Lowest id in publishHolds (exclusive cap on publishedCommitIndex), long.MaxValue when empty.
    private long publishHoldFloor = long.MaxValue;

    // ── Durable resolution ─────────────────────────────────────────────────────────────────
    // durablePresentIndex certifies that a ROW is on disk. It says nothing about whether the row's
    // RESOLUTION is: with WalSingleFsyncCommit a Committed marker over a present Proposed row is
    // written sync-off and rides the next synced write on the partition, and a crash before that
    // write returns the row to Proposed. The follower's reported durable frontier used to be
    // min(commitIndex, durablePresentIndex), where commitIndex is in-memory knowledge, so it
    // reported an id as committed-and-durable while the only committed copy was in memory. The
    // leader then compacted through that id (retention holds at the report + 1), and after the
    // crash the node held the id as Proposed above its restored commit frontier. The leader's
    // backfill anchored on the compacted id carries prevLogTerm = -1, which the follower accepts
    // only inside its committed prefix, so the batch was rejected and re-shipped forever (found
    // when the simulation stopped sharing RaftLog objects between nodes).
    //
    // durableResolvedIndex is the exclusive frontier of resolutions known to be on disk: advanced
    // by a synced write that carried resolved rows, and by any synced write for the resolutions
    // that rode sync-off before it (ridingResolvedIndex). A synced write on the partition makes
    // every earlier write on it durable — the single-fsync contract — and completions arrive in
    // per-partition FIFO order. A synced write on ANOTHER partition also flushes these rows on a
    // shared-WAL backend, but this node cannot see it, so the frontier waits for its own
    // partition's next synced write: the safe direction, since a low report only makes the leader
    // keep more of its log. Single writer: the partition executor.
    //
    // The high-water alone is not enough, because resolutions do not always land in id order. A
    // follower that holds 6 as Proposed can receive the marker for 7 first (or a synced propose
    // above it) and the marker for 6 only later, when the leader re-commits an inherited entry or
    // fills a hole: 7's resolution is then on disk under a synced write and 6's rides sync-off
    // BELOW the frontier. A frontier that only ever advanced counted 6 as durable, the follower
    // reported 7, and the crash returned 6 to Proposed with the leader's retention already past it
    // (GA nightly run 36551556947, seed 7923056534695766174, rule reported-durable-survives-crash).
    // ridingResolvedFloor is the lowest id resolved by a sync-off write since the partition's last
    // synced write (long.MaxValue when none is waiting): the reported frontier is bounded by it
    // until that carrier completes, whatever the high-water says.
    private long durableResolvedIndex = 1;

    private long ridingResolvedIndex = 1;

    private long ridingResolvedFloor = long.MaxValue;

    // ── Written resolution ─────────────────────────────────────────────────────────────────
    // commitIndex advances when a resolution is ENQUEUED, and durableResolvedIndex is a high-water
    // mark over resolutions that COMPLETED. Together they over-reported: a follower holding 1 as
    // Proposed receives the row for 2 typed Committed first (a synced first write), then the
    // marker for 1. The marker closes the gap, so commitIndex covers 1 and 2 while the marker
    // still waits in the WAL queue; the synced write for 2 then completes and lifts the high-water
    // past 1. The riding floor cannot help, because it only learns of a sync-off marker when that
    // marker's own completion arrives. The follower reported 2, and a crash before the marker was
    // written restored 1 as Proposed with a commit frontier of 0 (FINDING 9: found by the TLA+
    // model in formal/tla, config Current before this change, and reached by the deterministic
    // simulation on seed 20261022).
    //
    // writtenResolvedIndex is the gap-buffered frontier of resolutions whose write COMPLETED,
    // synced or not: an id counts only once its own resolution reached the store. It bounds the
    // reported frontier beside the synced high-water and the riding floor, which still decide
    // whether a written resolution is on disk. It never certifies an id from a span alone
    // (RaftWalCompletion.ResolvedSparseLogIds). Single writer: the partition executor.
    private long writtenResolvedIndex = 1;

    private readonly SortedSet<long> pendingWrittenResolved = new();

    // The highest row id of any type the last restore read from the disk. Rows written before this
    // process started are not reported through MarkResolutionWritten, so GetReadableResolvedHighWater
    // must cover them from here: a resolved row restored above a hole becomes deliverable once the
    // hole is filled, however low the rows written since then are.
    private long restoredMaxLogId;

    private long publishedCommitIndex = 1;

    // Out-of-order present ids (with their terms) buffered until the gap below them fills — the
    // presence analog of pendingResolved.
    private readonly SortedDictionary<long, long> pendingPresent = new();

    // High-water mark of ids ever buffered in pendingPresent, maintained on insert and never
    // lowered. Feeds the accepted-id floor stamped on follower-append operations: a stale-high
    // value only raises the floor, which suppresses deletions — always the safe direction.
    private long pendingPresentHighWater = -1;

    private int operations;

    private long walOperationSequence;

    private int compactionInFlight;

    /// <summary>
    /// Application-supplied floor: compaction will not truncate committed entries at or above this
    /// id, even when the checkpoint has advanced past it. Used to retain a WAL tail for
    /// point-in-time recovery. Default <see cref="long.MaxValue"/> means no extra retention
    /// (truncate to checkpoint). A value &lt;= 0 is normalized to <see cref="long.MaxValue"/>
    /// (no protection), NOT to 0 — a zero floor would suppress all compaction by collapsing
    /// <c>effectiveFloor</c> to 0 and triggering the early-return, which is never the desired
    /// behaviour when a caller has not yet computed its protected index.
    /// </summary>
    private long minRetainIndex = long.MaxValue;

    /// <summary>
    /// Registry of active composable retention holds, keyed by an opaque monotonically-increasing
    /// token so that multiple holds may sit at the same index without colliding. Guarded by
    /// <see cref="holdsLock"/>. The effective hold floor (min over the values, or
    /// <see cref="long.MaxValue"/> when empty) is republished to <see cref="holdFloor"/> after every
    /// mutation so the compaction pass can read it lock-free.
    /// <para>
    /// This is the composable counterpart to <see cref="minRetainIndex"/>: several independent
    /// consumers (PITR horizon, backup capture, …) each hold a floor and the WAL retains down to the
    /// minimum of all of them. In-memory only — resets on process restart, same durability contract
    /// as <see cref="minRetainIndex"/>.
    /// </para>
    /// </summary>
    private readonly Dictionary<long, long> retentionHolds = new();

    private readonly object holdsLock = new();

    private long nextHoldToken;

    /// <summary>
    /// Cached minimum of <see cref="retentionHolds"/> (<see cref="long.MaxValue"/> when no holds are
    /// active). Published with a volatile write under <see cref="holdsLock"/> and read lock-free by
    /// <see cref="RunCompactionPassAsync"/>, mirroring the volatile-floor pattern of
    /// <see cref="minRetainIndex"/>.
    /// </summary>
    private long holdFloor = long.MaxValue;

    /// <summary>
    /// Live-replica retention floor as last published by the leader's heartbeat round: the lowest
    /// log index a live, acking follower still needs, or <see cref="long.MaxValue"/> when no
    /// follower constrains retention. See <see cref="SetLiveReplicaRetentionFloor"/>. Volatile
    /// pattern as <see cref="minRetainIndex"/>.
    /// </summary>
    private long liveReplicaRetentionFloor = long.MaxValue;

    /// <summary>
    /// When <see cref="liveReplicaRetentionFloor"/> was last published (monotonic ticks; 0 = never).
    /// A value older than <see cref="liveReplicaFloorStalenessTicks"/> is ignored by compaction:
    /// the publisher runs only on an active leader's heartbeat round, so expiry — rather than a
    /// clear-on-step-down hook at every leader→follower transition site — is what keeps a
    /// stepped-down, quiesced, or crashed-mid-publish leader from pinning retention forever.
    /// </summary>
    private long liveReplicaFloorPublishedTicks;

    /// <summary>
    /// The leader's rate-scaled live-replica budget, published with <see cref="liveReplicaRetentionFloor"/>
    /// (0 = no rate evidence: the configured count applies alone). Clamped again at use by
    /// <see cref="LiveReplicaRetentionBudget.Compose"/>, so a value from a stale configuration cannot
    /// exceed the current cap.
    /// </summary>
    private long liveReplicaRetentionBudget;

    /// <summary>
    /// Staleness bound for the published live-replica floor: ten heartbeat intervals, floored at
    /// 30 s. An active leader republishes every round, so a fresh value is always present where the
    /// hold matters; anything older means the publisher stopped. Not readonly only for
    /// <see cref="SetLiveReplicaFloorStalenessForTesting"/>.
    /// </summary>
    private long liveReplicaFloorStalenessTicks;

    /// <summary>Test-only: overrides the staleness bound so expiry is testable without waiting 30 s.</summary>
    internal void SetLiveReplicaFloorStalenessForTesting(TimeSpan window) =>
        liveReplicaFloorStalenessTicks = (long)(window.TotalSeconds * Stopwatch.Frequency);

    // Test-only handle for WaitForCompactionIdleAsync; not a production synchronization point.
    private Task? compactionPassTask;

    private int compactionPassCount;

    private int effectiveCompactionPassCount;

    /// <summary>
    /// 1 once the "compaction has no checkpoint to compact to" line has been logged for this
    /// partition. Rearmed (back to 0) as soon as a pass observes a checkpoint, so the message is
    /// one-shot per stall rather than one-shot per process — a partition that checkpoints and then
    /// stops checkpointing reports again instead of staying silent for the process lifetime.
    /// </summary>
    private int awaitingFirstCheckpointReported;

    /// <summary>
    /// Rate-limits the durability-floor clamp Warning per streak instead of per pass. Touched only
    /// from <see cref="RunCompactionPassAsync"/>, which the in-flight flag serializes.
    /// </summary>
    private readonly DurabilityClampReporter durabilityClampReporter;

    /// <summary>
    /// Constructor
    /// </summary>
    /// <param name="manager"></param>
    /// <param name="onComplete">
    /// Callback invoked by the scheduler when a WAL write completes (or errors).
    /// Must not block; the owning partition executor routes the completion back
    /// to <see cref="RaftPartitionStateMachine.CompleteWalOperationAsync"/>.
    /// </param>
    /// <param name="partition"></param>
    /// <param name="walAdapter"></param>
    public RaftWriteAhead(RaftManager manager, Action<RaftWalCompletion> onComplete, RaftPartition partition, IWAL walAdapter)
    {
        this.manager = manager;
        this.onComplete = onComplete;
        this.logger = manager.Logger;
        this.partition = partition;
        this.walAdapter = walAdapter;
        
        this.compactEveryOperations = manager.Configuration.CompactEveryOperations;
        this.compactNumberEntries = manager.Configuration.GetEffectiveCompactNumberEntries();
        this.maxEntriesPerCompaction = manager.Configuration.GetEffectiveMaxEntriesPerCompaction();
        this.operations = compactEveryOperations > 0 ? compactEveryOperations : 0;
        this.liveReplicaFloorStalenessTicks = (long)(Math.Max(
            30_000, 10 * manager.Configuration.HeartbeatInterval.TotalMilliseconds) * Stopwatch.Frequency / 1000);
        this.durabilityClampReporter = new DurabilityClampReporter(
            (long)(manager.Configuration.CompactionDurabilityClampReportInterval.TotalSeconds
                   * manager.Configuration.TickSource.Frequency));
    }

    /// <summary>
    /// Publishes the live-replica retention floor (see <see cref="Scheduling.IRaftWalFacade.SetLiveReplicaRetentionFloor"/>).
    /// Called from the leader's heartbeat round on the partition executor; read lock-free by
    /// <see cref="RunCompactionPassAsync"/>. Values &lt;= 0 are normalized to
    /// <see cref="long.MaxValue"/> (no protection), mirroring <see cref="SetMinRetainIndex"/>.
    /// The publish timestamp is written after the floor, so a torn observation errs toward
    /// treating the value as stale — never toward applying a stale one as fresh.
    /// </summary>
    public void SetLiveReplicaRetentionFloor(long floor) => SetLiveReplicaRetentionFloor(floor, 0);

    /// <summary>
    /// Publishes the live-replica retention floor together with the leader's rate-scaled budget (see
    /// <see cref="Scheduling.IRaftWalFacade.SetLiveReplicaRetentionFloor(long, long)"/>). Same ordering
    /// contract as the one-argument form: both values are written before the publish timestamp.
    /// </summary>
    public void SetLiveReplicaRetentionFloor(long floor, long budget)
    {
        Volatile.Write(ref liveReplicaRetentionFloor, floor <= 0 ? long.MaxValue : floor);
        Volatile.Write(ref liveReplicaRetentionBudget, Math.Max(0, budget));
        Volatile.Write(ref liveReplicaFloorPublishedTicks, manager.Configuration.TickSource.GetTimestamp());
    }

    /// <summary>
    /// Called after a commit or follower-append WAL operation persists successfully.
    /// Each operation decrements the counter by one (not per log entry in the batch).
    /// When the counter reaches zero, starts a compaction pass without waiting for it.
    /// </summary>
    public void NotifyCommitted()
    {
        if (compactEveryOperations <= 0)
            return;

        int remaining = Interlocked.Decrement(ref operations);

        if (remaining <= 0)
        {
            Interlocked.Exchange(ref operations, compactEveryOperations);
            Compact();
        }
    }

    /// <summary>
    /// Phase 1 of the nonblocking restore: reads all persisted log entries from WAL
    /// storage through the I/O scheduler.  Returns the raw list so the caller can
    /// deliver it back to the partition executor for replay under the single-owner
    /// guarantee (correctness rule 1).
    /// <para>
    /// When an <see cref="IApplicationDurabilityProvider"/> is configured, the floor it reports
    /// re-anchors the read in both directions. A floor <b>below</b> the last checkpoint widens the
    /// read down to <c>floor + 1</c>, so committed entries the application has not durably applied
    /// are redelivered on replay. A floor <b>above</b> the checkpoint is a <b>soft checkpoint</b>:
    /// entries at or below it are already durably applied by the application, so (on non-system
    /// partitions, and only when the WAL still holds the entry at the floor) the read is
    /// <b>narrowed</b> to start at <c>floor + 1</c> and <see cref="CompleteRestoreAsync"/> seeds
    /// the frontier scan from the floor. Unlike the hard checkpoint, the soft floor removes
    /// nothing: the skipped prefix stays in the WAL for follower backfill and compaction keeps its
    /// own conservative fences. This bounds cold-restart replay by the application's flush lag
    /// instead of by workload runtime.
    /// </para>
    /// <para>
    /// The system partition is never narrowed: the system coordinator rebuilds its in-memory
    /// roster/partition-map from replayed <c>_RaftSystem</c> entries, and the application floor
    /// certifies nothing about coordinator state.
    /// </para>
    /// </summary>
    public async ValueTask<IReadOnlyList<RaftLog>> LoadRestoreLogsAsync()
    {
        if (recovered)
            return [];

        // Consulted before the read: at restart the provider must answer from the application's
        // durable storage, so there is nothing to "re-assert" first (unlike the in-memory
        // SetMinRetainIndex/AcquireRetentionHold floors, which reset on restart).
        long durablyApplied = manager.Configuration.ApplicationDurabilityProvider
            ?.GetDurablyAppliedIndex(partition.PartitionId) ?? -1;

        long lastCheckpoint = -1;
        long replayFloor = -1;
        long softFloorTerm = -1;
        HLCTimestamp softFloorTime = HLCTimestamp.Zero;

        List<RaftLog> logs = await manager.ReadScheduler.EnqueueTask(partition.PartitionId, () =>
        {
            restoreCompactionFloor = walAdapter.GetCompactionFloor(partition.PartitionId);

            // Before anything reads the last checkpoint: a store written by an earlier release can hold
            // one that covers a row this node never learned was committed, and everything below trusts
            // it (see IWAL.RepairLastCheckpoint). An entry the application already holds needs no
            // repair, except on the system partition, where the application floor certifies nothing
            // about the coordinator.
            long certifiedByApplication = partition.PartitionId == RaftSystemConfig.SystemPartition ? -1 : durablyApplied;
            lastCheckpoint = walAdapter.RepairLastCheckpoint(partition.PartitionId, certifiedByApplication);

            if (durablyApplied < 0)
                return walAdapter.ReadLogs(partition.PartitionId);

            replayFloor = durablyApplied + 1;

            // Floor below the checkpoint: widen. Unbounded range read from the floor — the same
            // seek-from-id path the backends already implement, returning every entry (any type)
            // with id >= replayFloor.
            if (lastCheckpoint > 0 && replayFloor < lastCheckpoint)
                return walAdapter.ReadLogsRange(partition.PartitionId, replayFloor);

            // Floor above the checkpoint (including "no checkpoint at all", the state a
            // durability-fenced compaction leaves behind): narrow the read to the tail above the
            // soft floor. Requires proof that the entry AT the floor is still durably present —
            // its term seeds the post-restore freshness pair — otherwise fall through to the
            // conservative full read (the WAL and the application have diverged; frontier
            // reconstruction then proceeds from what the WAL actually holds). Any entry type
            // counts: a durably applied entry can persist as Proposed when a crash dropped its
            // commit marker (lazy markers on the single-fsync path; the asynchronous commit
            // broadcast on a follower), yet the application floor proves it committed. The floor
            // entry's timestamp is read with its term: the read skips the floor entry, and its time is
            // the newest of the skipped prefix, so the HLC restore below counts it.
            if (durablyApplied > 0
                && durablyApplied > lastCheckpoint
                && partition.PartitionId != RaftSystemConfig.SystemPartition)
            {
                (softFloorTerm, softFloorTime) = walAdapter.GetTermAndTimeAt(partition.PartitionId, durablyApplied);
                if (softFloorTerm > 0)
                {
                    // The rows through the floor are committed even when a crash took their markers, and
                    // the leader never sends them again. Tell the store, or the first unresolved one
                    // would hold every later checkpoint back.
                    walAdapter.CertifyResolvedThrough(partition.PartitionId, durablyApplied);
                    return walAdapter.ReadLogsRange(partition.PartitionId, replayFloor);
                }

                softFloorTerm = -1;
                softFloorTime = HLCTimestamp.Zero;
            }

            // Historical checkpoint-anchored read (also the no-provider path above): with no
            // checkpoint, ReadLogs reads from the beginning.
            return walAdapter.ReadLogs(partition.PartitionId);
        }).ConfigureAwait(false);

        // Committed consumer entries at or below the floor are durably applied and are not
        // redelivered, on every read path (the widened and narrowed reads exclude them by
        // construction; the full reads skip them at delivery).
        restoreDeliveryFloor = durablyApplied;
        restoreDurablyApplied = durablyApplied;

        // The application needs every committed entry above its floor; the compaction floor says
        // every id below it is gone. durablyApplied + 1 == compactionFloor is the boundary: the
        // first entry the application lacks is the first one the WAL still holds. Below that the
        // WAL cannot supply what the application lacks (its store was wiped, restored from an
        // older copy, or rolled back — compaction itself is fenced at the provider's floor, so a
        // monotonic provider never gets here), and replaying the surviving suffix would apply it
        // onto a store missing its prefix. A floor of -1 is "no opinion" by the provider contract
        // and is not a claim about the store; a provider for an empty store must answer 0.
        if (durablyApplied >= 0 && durablyApplied + 1 < restoreCompactionFloor)
        {
            restoreApplicationFloorBelowCompaction = true;
            KommanderMetrics.RecordApplicationFloorBelowCompaction(partition.PartitionId);
            manager.Logger.LogCritApplicationFloorBelowCompaction(
                manager.LocalEndpoint, partition.PartitionId, durablyApplied, restoreCompactionFloor,
                "This replica will not campaign and asks its leader for a whole-partition snapshot, the only repair; "
                + "it keeps voting, since its Raft log is complete. With no peer to ask (a single-voter partition) it "
                + "stays unavailable until the application store is restored from a backup.");
        }

        if (softFloorTerm > 0)
        {
            restoreSoftFloorIndex = durablyApplied;
            restoreSoftFloorTerm = softFloorTerm;
            restoreSoftFloorTime = softFloorTime;
            manager.Logger.LogInfoRestoreNarrowedBySoftFloor(
                manager.LocalEndpoint, partition.PartitionId, durablyApplied, lastCheckpoint, logs.Count);
            KommanderMetrics.RecordRestoreNarrowedBySoftFloor(partition.PartitionId);
        }
        else if (durablyApplied > 0 && durablyApplied > lastCheckpoint
                 && partition.PartitionId != RaftSystemConfig.SystemPartition)
        {
            manager.Logger.LogWarnRestoreSoftFloorEntryMissing(
                manager.LocalEndpoint, partition.PartitionId, durablyApplied, lastCheckpoint);
        }

        if (replayFloor > 0 && lastCheckpoint > 0 && replayFloor < lastCheckpoint)
            manager.Logger.LogInfoRestoreWidenedByDurabilityFloor(manager.LocalEndpoint, partition.PartitionId, replayFloor, lastCheckpoint);

        if (logs.Count > 0)
            manager.Logger.LogInfoRecoveredLogs(manager.LocalEndpoint, partition.PartitionId, logs.Count);

        return logs;
    }

    /// <summary>
    /// Phase 2 of the nonblocking restore: replays the loaded log entries by invoking
    /// the application replication callbacks and updating the WAL commit index.
    /// Must be called on the partition executor thread (single-owner guarantee).
    /// For P0, each entry is dispatched by log type: <c>_RaftSystem</c> entries go to
    /// <c>InvokeSystemLogRestored</c>; all other types go to <c>InvokeLogRestored</c>
    /// (consumer).  After replay completes, P0 fires both <c>InvokeSystemRestoreFinished</c>
    /// and <c>InvokeRestoreFinished</c> so the coordinator and the consumer each observe
    /// restore completion; non-P0 partitions fire only <c>InvokeRestoreFinished</c>.
    /// </summary>
    public async ValueTask CompleteRestoreAsync(IReadOnlyList<RaftLog> logs)
    {
        if (recovered)
            return;

        recovered = true;

        manager.InvokeRestoreStarted(partition.PartitionId);

        // ── Reconstruct the commit frontier ───────────────────────────────────────────────
        // logs is sorted ascending by id and begins at the last durable CommittedCheckpoint — or
        // below it, at the application-durability floor + 1, when a configured
        // IApplicationDurabilityProvider reported a floor under the checkpoint — or ABOVE it, at
        // the soft-checkpoint floor + 1, when the floor sits over the checkpoint and the read was
        // narrowed (see LoadRestoreLogsAsync; the seed below re-anchors the scan for that case).
        // Extra pre-checkpoint entries never move the frontier: they sit below the checkpoint,
        // which certifies its whole prefix and jumps the contiguous frontier over them regardless.
        // We scan once to derive the quantities used below.
        long maxLogId = 0;                // highest durable id (any type) — the propose cursor floor
        long contiguousCommitted = 0;     // highest id of an unbroken committed prefix
        long contiguousCommittedTerm = 0; // term of the entry at contiguousCommitted
        long contiguousPresent = 0;       // highest id of an unbroken present prefix (any type)
        long contiguousPresentTerm = 0;   // term of the entry at contiguousPresent
        bool any = false;

        // A narrowed read (soft checkpoint, see LoadRestoreLogsAsync) starts ABOVE the floor, so
        // the scan would never chain from id 1 (or from a checkpoint entry — none is in the read).
        // Seed every cursor as if a CommittedCheckpoint sat at the floor: the application's durable
        // floor certifies its whole prefix committed, exactly the certificate a checkpoint entry
        // carries, and the floor entry's term was proven on-disk before narrowing was chosen.
        if (restoreSoftFloorIndex > 0)
        {
            maxLogId = restoreSoftFloorIndex;
            contiguousCommitted = restoreSoftFloorIndex;
            contiguousCommittedTerm = restoreSoftFloorTerm;
            contiguousPresent = restoreSoftFloorIndex;
            contiguousPresentTerm = restoreSoftFloorTerm;
            any = true;
        }

        // The compaction floor certifies its whole prefix too: compaction only ever runs below a
        // durable checkpoint, and it is the one certificate that survives the checkpoint row. A crash
        // can revert that row's commit marker inside the fsync window after the compaction that
        // trusted it already removed every earlier checkpoint; the scan below then finds no
        // certified row to jump from, chains nothing (the first retained id is not 1), and
        // reconstructs a frontier of 0 for a log this node holds through the floor. It then reports
        // that frontier, the leader anchors a backfill at 1 below its own floor, and the node is
        // re-seeded by a snapshot for entries it never lacked (the DST restart-under-load scenario;
        // the Caraxes bank-leader-kill shape from the restart side). Seeded with term 0: the entry
        // at floor - 1 is gone, so its term is unknown, and a zero term is "no evidence" to every
        // term-monotonicity guard downstream.
        long compactionCertified = restoreCompactionFloor - 1;
        if (compactionCertified > 0 && compactionCertified > contiguousPresent)
        {
            maxLogId = Math.Max(maxLogId, compactionCertified);
            contiguousCommitted = compactionCertified;
            contiguousCommittedTerm = 0;
            contiguousPresent = compactionCertified;
            contiguousPresentTerm = 0;
            any = true;

            if (manager.Logger.IsEnabled(LogLevel.Information))
                manager.Logger.LogInformation(
                    "[{Endpoint}/{Partition}] Restore frontier scan seeded at the compaction floor: ids through {Certified} were compacted under a durable checkpoint, so the scan chains from there instead of from 0",
                    manager.LocalEndpoint, partition.PartitionId, compactionCertified);
        }

        // The persisted last-checkpoint id only advances over a prefix whose every id is present and
        // resolved (see CheckpointPrefixScan), and LoadRestoreLogsAsync lowered one that an earlier
        // release raised over an unresolved row. A CommittedCheckpoint ROW above this id therefore
        // landed over a replication gap, or over a row whose commit this node never learned: it
        // certifies nothing here, and letting it jump the frontiers would advertise election freshness
        // for — and mark as applied — entries this node does not hold or never delivered. Such a row
        // extends the chains only contiguously, like any other entry.
        long certifiedCheckpointFloor = await GetLastCheckpointAsync().ConfigureAwait(false);

        // The certificate can outlive its row: a repaired last checkpoint stands at the end of the
        // compacted prefix when no checkpoint row is left there, and a store that does not record its
        // compaction floor gives the seed above nothing. The rows that follow it directly still chain
        // from it. Term 0 for the reason given above.
        if (certifiedCheckpointFloor > contiguousPresent && logs.Count > 0 && logs[0].Id == certifiedCheckpointFloor + 1)
        {
            maxLogId = Math.Max(maxLogId, certifiedCheckpointFloor);
            contiguousCommitted = certifiedCheckpointFloor;
            contiguousCommittedTerm = 0;
            contiguousPresent = certifiedCheckpointFloor;
            contiguousPresentTerm = 0;
            any = true;
        }

        // Maximum HLC timestamp across every restored entry (any type): Proposed entries carry
        // emitted timestamps too, so they participate in the clock floor below. A narrowed read starts
        // above the soft-floor entry, so that entry's timestamp (read with its term in Phase 1) seeds
        // the maximum: it is the newest timestamp of the prefix the read skipped.
        HLCTimestamp maxRestoredTime = restoreSoftFloorIndex > 0 ? restoreSoftFloorTime : HLCTimestamp.Zero;

        foreach (RaftLog log in logs)
        {
            any = true;
            if (log.Id > maxLogId)
                maxLogId = log.Id;

            if (log.Time.L > maxRestoredTime.L || (log.Time.L == maxRestoredTime.L && log.Time.C > maxRestoredTime.C))
                maxRestoredTime = log.Time;

            // A checkpoint certifies its whole prefix (it is the durable recovery anchor), so it
            // may jump the presence frontier — but only when the persisted floor covers it (see
            // above); every other type only extends an unbroken run — a missing id (e.g. a hole
            // left by an out-of-order append) stops it, exactly like the committed frontier below.
            // A TERM INVERSION stops the run the same way a hole does: a valid Raft log is
            // term-monotonic, so a row whose term sits below its predecessor's is a deposed
            // leader's orphan the pre-crash run had refused to absorb (see IsTermInverted) —
            // chaining over it here would re-poison the frontier a restart is rebuilding.
            if (log.Type == RaftLogType.CommittedCheckpoint && log.Id <= certifiedCheckpointFloor
                ? log.Id > contiguousPresent
                : log.Id == contiguousPresent + 1
                  && (log.Term <= 0 || contiguousPresentTerm <= 0 || log.Term >= contiguousPresentTerm))
            {
                contiguousPresent = log.Id;
                contiguousPresentTerm = log.Term;
            }

            switch (log.Type)
            {
                case RaftLogType.CommittedCheckpoint:
                    // A checkpoint certifies the whole prefix ≤ its id is committed (it is the durable
                    // recovery anchor), so it may jump the contiguous frontier — again only when the
                    // persisted last checkpoint attests its prefix was present and resolved; a row
                    // above that extends the chain contiguously like a plain Committed entry,
                    // including the term-inversion stop below (a certified checkpoint was verified at
                    // land time and is exempt).
                    if (log.Id <= certifiedCheckpointFloor
                        ? log.Id > contiguousCommitted
                        : log.Id == contiguousCommitted + 1
                          && (log.Term <= 0 || contiguousCommittedTerm <= 0 || log.Term >= contiguousCommittedTerm))
                    {
                        contiguousCommitted = log.Id;
                        contiguousCommittedTerm = log.Term;
                    }
                    break;

                case RaftLogType.Committed:
                    // Extend the contiguous prefix only across an unbroken run; a gap — a Proposed entry
                    // whose commit marker was lost in a crash, or any missing id — stops it. A term
                    // inversion stops it too (same rule as the presence chain above): a committed-typed
                    // row carrying an older term than its predecessor was a deposed leader's optimistic
                    // marker, never a quorum commit of the surviving chain.
                    if (log.Id == contiguousCommitted + 1
                        && (log.Term <= 0 || contiguousCommittedTerm <= 0 || log.Term >= contiguousCommittedTerm))
                    {
                        contiguousCommitted = log.Id;
                        contiguousCommittedTerm = log.Term;
                    }
                    break;

                case RaftLogType.Proposed:
                case RaftLogType.ProposedCheckpoint:
                case RaftLogType.RolledBack:
                case RaftLogType.RolledBackCheckpoint:
                    break;

                default:
                    throw new NotImplementedException();
            }
        }

        // The on-disk entry types are not a reliable committed/uncommitted boundary after a crash,
        // in EITHER commit mode — so the reconstruction below is deliberately identical for
        // WalSingleFsyncCommit on and off. On the single-fsync fast path the per-entry Committed
        // marker is written lazily, so a crash can leave a durable Proposed prefix whose markers
        // were lost. On the two-fsync path the LEADER's marker is durable before the client ack,
        // but a FOLLOWER learns commits through the asynchronous commit broadcast: a kill between
        // the entry write and the marker write leaves acknowledged entries Proposed on its disk,
        // and out-of-order broadcast delivery can persist markers with unresolved holes below
        // them. An earlier two-fsync branch here anchored the frontier at the LAST durable marker
        // and discarded the Proposed tail; on a follower with a marker hole that certified
        // entries as committed which restore never applied and nothing ever re-supplied — a
        // silent, permanent applied-state hole that surfaced as lost acknowledged writes when
        // the node was later elected (the fsync-gate kill soak's broken bank invariant).
        // Reconstruct conservatively:
        //   commitIndex  = highest CONTIGUOUS committed prefix + 1 (the safe lower bound). Entries
        //                  above the first gap are NOT treated as committed here; the true frontier
        //                  above this is re-supplied by the leader on reconnect (follower) or by
        //                  re-commit once a current-term entry commits on election (leader).
        //   proposeIndex = maxLogId + 1, so the durable Proposed tail is PRESERVED — a later propose
        //                  never reuses its ids, which would overwrite an acked-but-unmarked
        //                  entry (data loss). Recovery never treats that tail as committed, so an
        //                  unacknowledged-but-not-durable write is never promoted.
        commitIndex = contiguousCommitted + 1;
        proposeIndex = maxLogId + 1;
        restoredMaxLogId = maxLogId;

        // Presence frontier: the last id of the unbroken durable prefix (any type), independent of
        // the commit-marker reconstruction above. With no entries, mirror the commit frontier (a
        // term of 0 makes the freshness comparison fall back to index-only, the legacy ordering).
        presentIndex = any ? contiguousPresent + 1 : commitIndex;
        presentTerm = any ? contiguousPresentTerm : 0;

        // ── Floor the frontier at the durable checkpoint ─────────────────────────────────
        // A durable checkpoint certifies its whole prefix as committed, so no reconstruction may
        // publish a frontier below it. The scans above depend on the checkpoint LOG ENTRY being in
        // the restore read; when it is absent — a fully compacted partition whose boundary survives
        // only in backend metadata, or a truncated tail — an empty or short list reconstructs a
        // near-zero frontier. The node then reports commit frontier 0 in every ack, the leader
        // anchors backfill at 1 below its own compaction floor, and only a snapshot install can
        // repair it (the "anchored at 1" producer in the Caraxes soak wedge). Seeding from the
        // recorded boundary — exactly what a snapshot install would do — makes the restored node
        // report the truth instead. Runs before replay: entries below the boundary are certified
        // committed, so replaying them under the raised frontier is correct.
        long restoredCheckpoint = certifiedCheckpointFloor;
        if (restoredCheckpoint > 0 && commitIndex <= restoredCheckpoint)
        {
            long checkpointTerm = await GetAnyTermAtAsync(restoredCheckpoint).ConfigureAwait(false);
            manager.Logger.LogWarnRestoreFrontierBelowCheckpoint(
                manager.LocalEndpoint, partition.PartitionId, commitIndex - 1, restoredCheckpoint);
            SeedCommitFrontierFromSnapshot(restoredCheckpoint, Math.Max(checkpointTerm, 0));
        }

        // ── Lost acknowledged entries ─────────────────────────────────────────────────────
        // The backend persisted, in the same batch as every row write, the contiguous frontier this
        // node went on to acknowledge to its leader (IWAL.Write, three-argument overload). Every
        // seed above only raises the reconstructed frontier over certified prefixes, so after them
        // presentIndex - 1 is the most the disk can attest. A watermark above it means rows this
        // node promised as durably held — and the leader may have counted toward a commit — are not
        // here: a synced tail truncated after its fsync, which the engine opens short as if it were a
        // torn write. Voting from this log could elect a candidate that lacks a committed entry
        // (Alagappan et al., FAST 2018), so the state machine quarantines the partition from the
        // verdict below — unless the operator accepted the loss, in which case the watermark is
        // rewritten to the surviving log so the next restart does not re-flag the same loss.
        long acknowledgedThrough = walAdapter.GetAcknowledgedPresence(partition.PartitionId);
        long presentThrough = presentIndex - 1;
        RaftPartitionStorageState verdictState = RaftPartitionStorageState.Healthy;

        long logTermBar = -1;
        string? lostSyncedReason = null;

        if (walAdapter.GetFailStopReason() is not null)
        {
            // The engine fail-stopped at open (a Corruption status). Nothing this partition could
            // append, vote or promise would become durable, so the verdict is the fail-stop from the
            // first executor turn — not left to the tick, which would leave a vote window between the
            // restore and the first storage observation.
            verdictState = RaftPartitionStorageState.EngineFailed;
        }
        else if (walAdapter.GetLostSyncedWritesReason(partition.PartitionId) is { } lostSynced)
        {
            // ── Lost synced writes ────────────────────────────────────────────────────────────
            // The backend's record outside its log (the sync ledger) attested writes the log no
            // longer holds: a file truncated or lost after its fsync, which the engine opened as if
            // the records had never existed. The watermark comparison below cannot see this shape —
            // the watermark landed in the same batch as the rows and was cut with them, so the
            // surviving watermark always matches the surviving rows. Every partition on the engine
            // is suspect: the lost tail may have held this partition's rows, its commit markers, or
            // the vote it granted (the hard state is restored from its own ledger by the backend).
            // The surviving log is a stale prefix, so the quarantine cannot end at a watermark; it
            // ends once a leader has replicated past the surviving frontier or appended an entry from
            // a term above the frontier's term, either of which proves the log is that leader's
            // prefix, and the partition then records the reconciliation so the next restart does not
            // report the same event again.
            bool accepted = manager.Configuration.LostAcknowledgedEntriesPolicy == LostAcknowledgedEntriesPolicy.AcceptAndLog;
            KommanderMetrics.RecordLostAcknowledgedEntries(partition.PartitionId, accepted);

            if (accepted)
            {
                manager.Logger.LogCritLostSyncedWrites(
                    manager.LocalEndpoint, partition.PartitionId, presentThrough, presentTerm, lostSynced,
                    "LostAcknowledgedEntriesPolicy is AcceptAndLog: the loss is accepted, the reconciliation is recorded, and the "
                    + "partition runs normally from the surviving log.");

                if (!walAdapter.MarkLostSyncedWritesReconciled(partition.PartitionId))
                    manager.Logger.LogWarning(
                        "[{Endpoint}/{Partition}] Could not record the lost-synced-writes reconciliation; the next restart reports the same loss again",
                        manager.LocalEndpoint, partition.PartitionId);
            }
            else
            {
                verdictState = RaftPartitionStorageState.LostAcknowledgedEntries;
                logTermBar = Math.Max(presentTerm, 0);
                lostSyncedReason = lostSynced;
                manager.Logger.LogCritLostSyncedWrites(
                    manager.LocalEndpoint, partition.PartitionId, presentThrough, presentTerm, lostSynced,
                    "This partition will neither vote nor campaign until a leader has replicated past the surviving frontier or "
                    + "appended an entry from a newer term; it keeps acknowledging what it really holds, so with a replication "
                    + "factor above one the repair is automatic. A single-voter partition stays leaderless until the operator "
                    + "restores the data or sets LostAcknowledgedEntriesPolicy to AcceptAndLog.");
            }
        }
        else if (acknowledgedThrough > presentThrough)
        {
            bool accepted = manager.Configuration.LostAcknowledgedEntriesPolicy == LostAcknowledgedEntriesPolicy.AcceptAndLog;
            KommanderMetrics.RecordLostAcknowledgedEntries(partition.PartitionId, accepted);

            if (accepted)
            {
                manager.Logger.LogCritLostAcknowledgedEntries(
                    manager.LocalEndpoint, partition.PartitionId, acknowledgedThrough, presentThrough,
                    "LostAcknowledgedEntriesPolicy is AcceptAndLog: the loss is accepted, the watermark is rewritten to the "
                    + "surviving log, and the partition runs normally. The acknowledged entries above it are gone on this node.");

                if (!walAdapter.SetAcknowledgedPresence(partition.PartitionId, presentThrough))
                    manager.Logger.LogWarning(
                        "[{Endpoint}/{Partition}] Could not rewrite the acknowledged-presence watermark to {Present}; the next restart reports the same loss again",
                        manager.LocalEndpoint, partition.PartitionId, presentThrough);
            }
            else
            {
                verdictState = RaftPartitionStorageState.LostAcknowledgedEntries;
                manager.Logger.LogCritLostAcknowledgedEntries(
                    manager.LocalEndpoint, partition.PartitionId, acknowledgedThrough, presentThrough,
                    "This partition will neither vote nor campaign until the leader has replicated past the watermark (or a "
                    + "snapshot install covers it); it keeps acknowledging what it really holds, so with a replication factor "
                    + "above one the repair is automatic. A single-voter partition stays leaderless until the operator "
                    + "restores the data or sets LostAcknowledgedEntriesPolicy to AcceptAndLog.");
            }
        }
        else if (restoreApplicationFloorBelowCompaction)
            verdictState = RaftPartitionStorageState.ApplicationFloorBelowCompaction;

        restoreStorageVerdict = new RaftRestoreStorageVerdict(
            verdictState, acknowledgedThrough, presentThrough, restoreDurablyApplied, restoreCompactionFloor,
            ApplicationReplayRefused: restoreApplicationFloorBelowCompaction,
            LogTermBar: logTermBar,
            Reason: lostSyncedReason);

        // ── Seed the durable frontier and the published commit index from the disk ──────────
        // Everything reconstructed above was read from the disk, so it IS the durable state: the
        // durable presence frontier starts at the contiguous present prefix, and the published
        // commit index is re-derived rather than high-watered. A restart is the one event that may
        // legitimately lower what this node publishes (lazy commit markers lost in a crash); the
        // leader re-supplies the tail, and the simulation's monotonicity oracle resets on a crash
        // for the same reason.
        pendingDurable.Clear();
        durablePresentIndex = presentIndex;

        // No write of this process is queued at a restore, and every row read above is the one the
        // disk holds, so nothing is held.
        publishHolds.Clear();
        publishHoldFloor = long.MaxValue;

        Volatile.Write(ref publishedCommitIndex, Math.Min(commitIndex, durablePresentIndex));

        // The restored commit frontier was read from resolved rows on the disk, so every
        // resolution under it is durable by construction, and nothing written before this process
        // started is still waiting for a carrier.
        durableResolvedIndex = commitIndex;
        ridingResolvedIndex = commitIndex;
        ridingResolvedFloor = long.MaxValue;
        pendingWrittenResolved.Clear();
        writtenResolvedIndex = commitIndex;

        // The model's restore chains from id 1 over the disk alone. A floor that seeds the scan
        // (checkpoint, compaction, application soft floor) is outside it, so the trace stops there.
        if (manager.Configuration.WalTraceSink is not null)
        {
            if (restoreSoftFloorIndex > 0 || restoreCompactionFloor > 1 || certifiedCheckpointFloor > 0)
                TraceUnsupported("restore seeded from a floor");
            else
                TraceFrontiers(WalTraceEventKind.Restore);
        }

        // ── Restore the HLC floor before anything can mint a timestamp ────────────────────
        // Merge the newest restored entry timestamp into the node clock NOW — before the replay
        // callbacks run and before this partition publishes service. The clock initializes from the
        // physical clock alone, so a restart after a wall-clock correction otherwise mints timestamps
        // that predate the entries just restored: Raft term/index ordering stays correct while
        // HLC-ordering consumers reject newer mutations. ReceiveEvent is the standard monotonic
        // merge, so concurrent live receives during restore stay safe.
        persistedHlcFloorL = walAdapter.GetHlcFloor(partition.PartitionId);
        MergeRestoredHlcFloor(maxRestoredTime);

        // ── Replay the committed prefix to the application ─────────────────────────────────
        // Apply only committed data entries strictly below the reconstructed frontier. Checkpoints carry
        // no application payload (their state is restored via the snapshot transfer); entries at or above
        // the frontier are deferred to leader re-supply / re-commit.
        long softFloorSkipped = 0;
        long replayRefused = 0;

        foreach (RaftLog log in logs)
        {
            // P0 checkpoint entries may carry a serialized system-configuration snapshot
            // (RaftSystemConfig.CheckpointLogType). Deliver it in log order so the coordinator
            // rebuilds the membership roster and partition map even when compaction removed the
            // original config delta entries below this checkpoint; deltas above it are replayed
            // afterwards and overwrite snapshot values in commit order. Payload-free checkpoints
            // (older WALs, non-P0 partitions) fall through to the skip below, as before.
            if (log.Type == RaftLogType.CommittedCheckpoint
                && partition.PartitionId == RaftSystemConfig.SystemPartition
                && log.LogType == RaftSystemConfig.CheckpointLogType
                && log.LogData is { Length: > 0 })
            {
                try
                {
                    await manager.InvokeSystemLogRestored(partition.PartitionId, log).ConfigureAwait(false);
                }
                catch (Exception ex)
                {
                    manager.Logger.LogError("[{Endpoint}/{PartitionId}] {Message}\n{Stacktrace}", manager.LocalEndpoint, partition.PartitionId, ex.Message, ex.StackTrace);
                }

                continue;
            }

            if (log.Type != RaftLogType.Committed || log.Id >= commitIndex)
                continue;

            // Promotion-barrier no-ops are consensus-internal (see RaftSystemConfig
            // .LeadershipBarrierLogType): they persist in the WAL like any committed entry but
            // must never reach a consumer, on restore or anywhere else.
            if (log.LogType == RaftSystemConfig.LeadershipBarrierLogType)
                continue;

            // Application floor below the compaction floor (see LoadRestoreLogsAsync): the consumer
            // is missing entries the WAL no longer holds, so nothing is delivered to it — a suffix
            // applied onto a store without its prefix is a corrupt store, and only the leader's
            // snapshot can repair it. Coordinator entries on the system partition still replay.
            if (restoreApplicationFloorBelowCompaction
                && !(partition.PartitionId == RaftSystemConfig.SystemPartition && log.LogType == RaftSystemConfig.RaftLogType))
            {
                replayRefused++;
                continue;
            }

            // Soft restore floor: the application durably applied every committed entry at or
            // below the floor, so consumer redelivery is skipped. The narrowed read excludes these
            // entries by construction; this filter covers the full-read paths (the system
            // partition, and the WAL-diverged fallback). System coordinator entries are exempt:
            // the coordinator's in-memory state is rebuilt only from replay.
            if (log.Id <= restoreDeliveryFloor
                && !(partition.PartitionId == RaftSystemConfig.SystemPartition && log.LogType == RaftSystemConfig.RaftLogType))
            {
                softFloorSkipped++;
                continue;
            }

            try
            {
                if (partition.PartitionId == RaftSystemConfig.SystemPartition && log.LogType == RaftSystemConfig.RaftLogType)
                {
                    if (!await manager.InvokeSystemLogRestored(partition.PartitionId, log).ConfigureAwait(false))
                        manager.InvokeReplicationError(partition.PartitionId, log);
                }
                else
                {
                    if (!await manager.InvokeLogRestored(partition.PartitionId, log).ConfigureAwait(false))
                        manager.InvokeReplicationError(partition.PartitionId, log);
                }
            }
            catch (Exception ex)
            {
                manager.Logger.LogError("[{Endpoint}/{PartitionId}] {Message}\n{Stacktrace}", manager.LocalEndpoint, partition.PartitionId, ex.Message, ex.StackTrace);

                manager.InvokeReplicationError(partition.PartitionId, log);
            }
        }

        if (softFloorSkipped > 0)
            manager.Logger.LogInfoRestoreSkippedBelowSoftFloor(
                manager.LocalEndpoint, partition.PartitionId, softFloorSkipped, restoreDeliveryFloor);

        if (replayRefused > 0)
            manager.Logger.LogWarning(
                "[{Endpoint}/{Partition}] Restore refused consumer replay of {Count} committed entries: the application floor {DurablyApplied} is below the compaction floor {CompactionFloor}, so the consumer waits for the leader's snapshot",
                manager.LocalEndpoint, partition.PartitionId, replayRefused, restoreDurablyApplied, restoreCompactionFloor);

        if (partition.PartitionId == RaftSystemConfig.SystemPartition)
        {
            // Fire both signals so the system coordinator and the consumer each learn
            // restore is complete. For non-P0 partitions only the consumer signal fires.
            manager.InvokeSystemRestoreFinished(partition.PartitionId);
            manager.InvokeRestoreFinished(partition.PartitionId);
        }
        else
            manager.InvokeRestoreFinished(partition.PartitionId);
    }

    /// <summary>
    /// Proposes a batch of logs in the current term for processing by the Raft consensus protocol.
    /// Logs are assigned unique indices and associated with the current term, then enqueued for replication.
    /// </summary>
    /// <param name="contextSelf"></param>
    /// <param name="term">
    ///     The current term in the Raft consensus protocol used to associate with the logs.
    /// </param>
    /// <param name="logs">
    ///     A list of logs to be proposed. If the list is null or empty, the method will return immediately with a success status and no index update.
    /// </param>
    /// <returns>
    /// A tuple containing the operation status and the index of the last proposed log.
    /// If the proposal succeeds, the status will be <see cref="RaftOperationStatus.Success"/> and the index will reflect the latest proposed index.
    /// If the operation fails, the status will indicate the specific error, and the index will return as -1.
    /// </returns>
    /// <exception cref="Exception">
    /// May be thrown for unexpected errors during the proposal process or queuing for replication.
    /// </exception>
    public Task<(RaftOperationStatus, long)> Propose(long term, List<RaftLog>? logs)
    {
        if (logs is null || logs.Count == 0)
            return Task.FromResult((RaftOperationStatus.Success, -1L));

        WALWriteOperation operation = EnqueuePropose(term, logs, default, false);

        // Synchronous: EnqueuePropose hands off to the WAL scheduler without awaiting. No async
        // state machine or extra Task.FromResult round-trip — just wrap the already-known result.
        return Task.FromResult((RaftOperationStatus.Pending, operation.LogIndex));
    }

    /// <summary>
    /// Returns <paramref name="logs"/> in ascending <see cref="RaftLog.Id"/> order. The common
    /// case — input already non-decreasing (callers build batches in id order, and freshly
    /// proposed logs share a placeholder id) — returns the original list with no allocation. Only
    /// when the input is genuinely out of order does it fall back to a stably sorted copy.
    /// <para>
    /// The fallback uses <see cref="Enumerable.OrderBy{TSource,TKey}(IEnumerable{TSource},Func{TSource,TKey})"/>,
    /// which is a stable sort: entries with equal ids keep their relative order. This is
    /// load-bearing on the propose path, where unassigned entries can share a placeholder id and
    /// must retain insertion order so they receive sequential indices deterministically. The
    /// already-sorted check uses a strict <c>&gt;</c> comparison, so equal-id runs are treated as
    /// sorted and likewise keep their original order — identical to the stable sort. The result is
    /// only read by callers, never structurally mutated.
    /// </para>
    /// <remarks>
    /// Exposed as <see langword="internal"/> (not <see langword="private"/>) so the
    /// <c>Kommander.MicroBenchmarks</c> project can measure the allocation-free fast path against
    /// the previous <c>OrderBy(...).ToArray()</c> cost on real code.
    /// </remarks>
    internal static IReadOnlyList<RaftLog> OrderById(List<RaftLog> logs)
    {
        for (int i = 1; i < logs.Count; i++)
        {
            if (logs[i - 1].Id > logs[i].Id)
                return logs.OrderBy(static log => log.Id).ToArray();
        }

        return logs;
    }

    public WALWriteOperation EnqueuePropose(long term, List<RaftLog> logs, HLCTimestamp timestamp, bool autoCommit)
    {
        IReadOnlyList<RaftLog> ordered = OrderById(logs);
        int count = ordered.Count;

        // Index-allocation invariant (Raft §5.3): a leader appends only at lastLogIndex + 1.
        // An allocator at or below the highest durably present id would stamp this proposal onto
        // an index that is already occupied — the reissued slot then commits a second value at
        // the same index on whichever replicas happen to have a hole there (the Log Matching
        // violation of Jepsen run 31805148040). The monotonic follower arms and the promotion
        // seeding should make this unreachable; if it fires anyway, self-heal past the presence
        // frontier and say so loudly rather than issue a colliding id.
        if (presentIndex >= 0 && proposeIndex < presentIndex)
        {
            logger.LogError("[{Endpoint}/{Partition}] Propose allocator at {ProposeIndex} is BELOW the presence frontier {PresentIndex} — refusing to reissue occupied indices; skipping forward.",
                manager.LocalEndpoint, partition.PartitionId, proposeIndex, presentIndex);
            proposeIndex = presentIndex;
        }

        // Snapshot mutable state before mutation so we can roll back atomically if the scheduler
        // rejects the operation (e.g. BackpressureExceededException). The id/term snapshots use
        // pooled value buffers (no GC references): rented and returned within this call, never
        // exposed, so they add no steady-state allocation on the propose hot path.
        long savedProposeIndex = proposeIndex;
        long[] savedIds   = ArrayPool<long>.Shared.Rent(count);
        long[] savedTerms = ArrayPool<long>.Shared.Rent(count);

        try
        {
            for (int i = 0; i < count; i++)
            {
                RaftLog log = ordered[i];
                savedIds[i]   = log.Id;
                savedTerms[i] = log.Term;
                log.Id   = proposeIndex++;
                log.Term = term;
            }

            WALWriteOperation operation = new(
                onComplete,
                Interlocked.Increment(ref walOperationSequence),
                WALWriteOperationType.LeaderPropose,
                (partition.PartitionId, logs),
                timestamp,
                term: term,
                autoCommit: autoCommit,
                logIndex: proposeIndex,
                acknowledgedPresence: ProjectPresenceAfter(ordered)
            );

            try
            {
                manager.WalScheduler.Enqueue(operation);
            }
            catch
            {
                // Restore all mutations so the caller observes no state change.
                proposeIndex = savedProposeIndex;
                for (int i = 0; i < count; i++)
                {
                    ordered[i].Id   = savedIds[i];
                    ordered[i].Term = savedTerms[i];
                }
                throw;
            }

            // Enqueue succeeded: the proposed entries are on their way to durable storage, so the
            // presence frontier advances over them. A leader writes sequential ids, but a node
            // that recently followed can still carry a hole below — the frontier buffers over it.
            for (int i = 0; i < count; i++)
                AdvancePresenceFrontier(ordered[i].Id, ordered[i].Term);

            // The ticket is the maximum timestamp of the batch (each entry's Time is stamped from
            // it); keep the durable HLC high-water mark ahead of it.
            RecordHlcHighWater(timestamp.L);

            // Count the durable phase from the producer side (inert unless instrumentation
            // is enabled): one LeaderPropose enqueue per single-round committed write.
            WalPhaseInstrumentation.RecordEnqueued(WALWriteOperationType.LeaderPropose);

            TraceFrontiers(WalTraceEventKind.Frontiers);

            return operation;
        }
        finally
        {
            ArrayPool<long>.Shared.Return(savedIds);
            ArrayPool<long>.Shared.Return(savedTerms);
        }
    }

    /// <summary>
    /// Commits a list of Raft log entries by updating their type to indicate they are committed.
    /// Processes the logs in ascending order of their IDs and updates the commit index.
    /// </summary>
    /// <param name="logs">
    /// A list of Raft log entries to commit. If null or empty, the method returns success with a commit index of -1.
    /// </param>
    /// <returns>
    /// A tuple containing the operation status and the last committed log index.
    /// The operation status is an instance of <see cref="RaftOperationStatus"/> indicating success or failure.
    /// If the operation fails, the commit index will be -1.
    /// </returns>
    public Task<(RaftOperationStatus, long)> Commit(List<RaftLog>? logs)
    {
        if (logs is null || logs.Count == 0)
            return Task.FromResult((RaftOperationStatus.Success, -1L));

        long lastCommitIndex = -1;
        IReadOnlyList<RaftLog> ordered = OrderById(logs);
        int count = ordered.Count;
        RaftLogType[] savedTypes = ArrayPool<RaftLogType>.Shared.Rent(count);

        try
        {
            for (int i = 0; i < count; i++)
            {
                RaftLog log = ordered[i];
                savedTypes[i] = log.Type;

                switch (log.Type)
                {
                    case RaftLogType.Proposed:
                        log.Type = RaftLogType.Committed;
                        lastCommitIndex = log.Id;
                        break;

                    case RaftLogType.ProposedCheckpoint:
                        log.Type = RaftLogType.CommittedCheckpoint;
                        lastCommitIndex = log.Id;
                        break;

                    case RaftLogType.Committed:
                    case RaftLogType.CommittedCheckpoint:
                    case RaftLogType.RolledBack:
                    case RaftLogType.RolledBackCheckpoint:
                    default:
                        break;
                }
            }

            try
            {
                WALWriteOperation operation = EnqueueCommitPrepared(logs, lastCommitIndex);

                // Gap-buffered, post-enqueue frontier advance — same rationale as EnqueueCommit:
                // the frontier must never certify past an unresolved id.
                for (int i = 0; i < count; i++)
                {
                    if (savedTypes[i] is RaftLogType.Proposed or RaftLogType.ProposedCheckpoint)
                        AdvanceCommitFrontier(ordered[i].Id);
                }

                return Task.FromResult((RaftOperationStatus.Pending, operation.LogIndex));
            }
            catch
            {
                for (int i = 0; i < count; i++)
                    ordered[i].Type = savedTypes[i];
                throw;
            }
        }
        finally
        {
            ArrayPool<RaftLogType>.Shared.Return(savedTypes);
        }
    }

    public WALWriteOperation EnqueueCommit(List<RaftLog> logs)
    {
        long lastCommitIndex = -1;
        IReadOnlyList<RaftLog> ordered = OrderById(logs);
        int count = ordered.Count;
        RaftLogType[] savedTypes = ArrayPool<RaftLogType>.Shared.Rent(count);

        try
        {
            for (int i = 0; i < count; i++)
            {
                RaftLog log = ordered[i];
                savedTypes[i] = log.Type;

                switch (log.Type)
                {
                    case RaftLogType.Proposed:
                        log.Type = RaftLogType.Committed;
                        lastCommitIndex = log.Id;
                        break;

                    case RaftLogType.ProposedCheckpoint:
                        log.Type = RaftLogType.CommittedCheckpoint;
                        lastCommitIndex = log.Id;
                        break;
                }
            }

            try
            {
                WALWriteOperation operation = EnqueueCommitPrepared(logs, lastCommitIndex);

                // Advance the frontier only AFTER a successful enqueue, and only through the
                // gap-buffered path. The old arms jumped the frontier monotonically to the highest
                // committed id, which certified a "committed through N" that skipped every
                // unresolved id below N — on a node whose log has a hole (the poisoned-quorum
                // shape), a promotion-barrier no-op commit then poisoned the commit frontier past
                // the hole, and every later promotion refused forever on a committed drain that
                // could never reach it (the Jepsen majority-hole leaderless wedge, run
                // 32690955741). AdvanceCommitFrontier keeps the two properties the old
                // comment wanted — a lower id never drags the frontier backwards (below-frontier
                // ids are ignored, so the inherited-tail re-commit stays a no-op) — while an
                // over-gap id is buffered until the gap resolves instead of certifying it away.
                // Ascending order (OrderById) keeps the buffered drain cheap.
                for (int i = 0; i < count; i++)
                {
                    if (savedTypes[i] is RaftLogType.Proposed or RaftLogType.ProposedCheckpoint)
                        AdvanceCommitFrontier(ordered[i].Id);
                }

                TraceFrontiers(WalTraceEventKind.Frontiers);

                return operation;
            }
            catch
            {
                for (int i = 0; i < count; i++)
                    ordered[i].Type = savedTypes[i];
                throw;
            }
        }
        finally
        {
            ArrayPool<RaftLogType>.Shared.Return(savedTypes);
        }
    }

    private WALWriteOperation EnqueueCommitPrepared(List<RaftLog> logs, long lastCommitIndex)
    {
        // Markers over present rows: the presence frontier does not move, and the batch carries the
        // frontier as it stands so the watermark is refreshed by every batch, not only by appends.
        WALWriteOperation operation = new(
            onComplete,
            Interlocked.Increment(ref walOperationSequence),
            WALWriteOperationType.LeaderCommit,
            (partition.PartitionId, logs),
            logIndex: lastCommitIndex,
            acknowledgedPresence: presentIndex - 1
        );

        manager.WalScheduler.Enqueue(operation);

        // The second durable phase of a committed write: pairs with the LeaderPropose
        // enqueue above, so enqueues-per-write ≈ 2 confirms the two-fsync structure.
        WalPhaseInstrumentation.RecordEnqueued(WALWriteOperationType.LeaderCommit);

        return operation;
    }

    /// <summary>
    /// Rolls back a list of Raft logs by updating their types to indicate a rollback operation
    /// and processing them through the Write-Ahead Log (WAL) adapter.
    /// </summary>
    /// <param name="logs">
    /// A list of Raft logs to be rolled back. If the list is null or empty, no rollback is performed.
    /// </param>
    /// <returns>
    /// A tuple containing the operation status and the index of the last processed log:
    /// - <see cref="RaftOperationStatus.Success"/> and -1 if the rollback is completed successfully or no logs were provided.
    /// - The relevant <see cref="RaftOperationStatus"/> and -1 in case of an error.
    /// </returns>
    public Task<(RaftOperationStatus, long)> Rollback(List<RaftLog>? logs)
    {
        if (logs is null || logs.Count == 0)
            return Task.FromResult((RaftOperationStatus.Success, -1L));

        IReadOnlyList<RaftLog> ordered = OrderById(logs);
        int count = ordered.Count;
        RaftLogType[] savedTypes = ArrayPool<RaftLogType>.Shared.Rent(count);

        try
        {
            for (int i = 0; i < count; i++)
            {
                RaftLog log = ordered[i];
                savedTypes[i] = log.Type;

                switch (log.Type)
                {
                    case RaftLogType.Proposed:
                    {
                        log.Type = RaftLogType.RolledBack;
                    }
                    break;

                    case RaftLogType.ProposedCheckpoint:
                    {
                        log.Type = RaftLogType.RolledBackCheckpoint;
                    }
                    break;
                }
            }

            try
            {
                WALWriteOperation operation = EnqueueRollbackPrepared(logs);

                // Same rollback-resolves-the-frontier rule as EnqueueRollback.
                for (int i = 0; i < count; i++)
                {
                    if (savedTypes[i] is RaftLogType.Proposed or RaftLogType.ProposedCheckpoint)
                        AdvanceCommitFrontier(ordered[i].Id);
                }

                return Task.FromResult((RaftOperationStatus.Pending, operation.LogIndex));
            }
            catch
            {
                for (int i = 0; i < count; i++)
                    ordered[i].Type = savedTypes[i];
                throw;
            }
        }
        finally
        {
            ArrayPool<RaftLogType>.Shared.Return(savedTypes);
        }
    }

    public WALWriteOperation EnqueueRollback(List<RaftLog> logs)
    {
        IReadOnlyList<RaftLog> ordered = OrderById(logs);
        int count = ordered.Count;
        RaftLogType[] savedTypes = ArrayPool<RaftLogType>.Shared.Rent(count);

        try
        {
            for (int i = 0; i < count; i++)
            {
                RaftLog log = ordered[i];
                savedTypes[i] = log.Type;

                switch (log.Type)
                {
                    case RaftLogType.Proposed:
                        log.Type = RaftLogType.RolledBack;
                        break;

                    case RaftLogType.ProposedCheckpoint:
                        log.Type = RaftLogType.RolledBackCheckpoint;
                        break;
                }
            }

            try
            {
                WALWriteOperation operation = EnqueueRollbackPrepared(logs);

                // A rollback RESOLVES its ids, exactly like a commit — the frontier tracks the
                // resolved prefix, not the committed one (the follower append path already counts
                // RolledBack rows in resolvedThisBatch). Under the old monotonic EnqueueCommit
                // jump this advance was implicit: the next commit above a rolled-back band jumped
                // the frontier over it. With the gap-buffered commit advance, skipping rollbacks
                // here left the leader's frontier stuck below every rolled-back id forever while
                // the apply path advanced over the resolved band — the CommitMonotonicity
                // commit-below-applied violations of CI run 33195170707 (Scenario08/09 pause
                // chaos, where proposal-timeout rollbacks are constant).
                for (int i = 0; i < count; i++)
                {
                    if (savedTypes[i] is RaftLogType.Proposed or RaftLogType.ProposedCheckpoint)
                        AdvanceCommitFrontier(ordered[i].Id);
                }

                TraceFrontiers(WalTraceEventKind.Frontiers);

                return operation;
            }
            catch
            {
                for (int i = 0; i < count; i++)
                    ordered[i].Type = savedTypes[i];
                throw;
            }
        }
        finally
        {
            ArrayPool<RaftLogType>.Shared.Return(savedTypes);
        }
    }

    private WALWriteOperation EnqueueRollbackPrepared(List<RaftLog> logs)
    {
        WALWriteOperation operation = new(
            onComplete,
            Interlocked.Increment(ref walOperationSequence),
            WALWriteOperationType.LeaderRollback,
            (partition.PartitionId, logs),
            acknowledgedPresence: presentIndex - 1
        );

        manager.WalScheduler.Enqueue(operation);

        return operation;
    }

    /// <summary>
    /// Retrieves the highest log index recorded in the Write-Ahead Log (WAL) for a specific partition.
    /// This method queries the WAL adapter and returns the maximum log index for the partition.
    /// </summary>
    /// <returns>
    /// The maximum log index currently recorded for the specified partition.
    /// </returns>
    public async Task<long> GetMaxLog()
    {
        return await manager.ReadScheduler.EnqueueTask(
            partition.PartitionId,
            (walAdapter, partition.PartitionId),
            static s => s.walAdapter.GetMaxLog(s.PartitionId)
        ).ConfigureAwait(false);
    }

    /// <summary>
    /// Returns the highest log id known to be committed, read from the in-memory
    /// <c>commitIndex</c> (which is the next-commit slot, so the committed id is one less).
    /// Unlike <see cref="GetMaxLog"/> this excludes proposed-but-uncommitted tail entries,
    /// so the leader can seed its backfill cursor on election without shipping uncommitted logs.
    /// Synchronous: it reads an in-memory counter, no WAL/scheduler round-trip.
    /// <para>This is the PROTOCOL-facing frontier: it advances when a write is accepted, before the
    /// write lands, and <see cref="RegressFrontiersAfterFailedWriteAsync"/> lowers it when the
    /// write fails. Anything that reports a commit index to an observer outside the replication
    /// protocol must read <see cref="GetDurableCommitIndex"/> instead.</para>
    /// </summary>
    public long GetCommitIndex() => commitIndex - 1;

    /// <summary>
    /// Records that an incoming Proposed/ProposedCheckpoint row was skipped because its id is
    /// already resolved locally (the stale-duplicate guard). Observability requested by the
    /// index-reissue investigation: the skip is the only trace that a stale duplicate arrived,
    /// and it is exactly the event that used to regress the propose allocator — so it must be
    /// visible in a run's logs, throttled to one line a second.
    /// </summary>
    private void LogStaleProposedSkipped(long id)
    {
        // Counted before the throttle: the log line is sampled, the counter is not.
        staleProposedSkipped++;

        long now = manager.Configuration.TickSource.GetTimestamp();

        if (lastStaleProposedLogTicks != 0 && (now - lastStaleProposedLogTicks) < global::System.Diagnostics.Stopwatch.Frequency)
        {
            suppressedStaleProposedLogs++;
            return;
        }

        if (logger.IsEnabled(LogLevel.Information))
            logger.LogInformation("[{Endpoint}/{Partition}] Skipped stale Proposed duplicate of resolved id {Id} (suppressedSinceLastLine={Suppressed})",
                manager.LocalEndpoint, partition.PartitionId, id, suppressedStaleProposedLogs);

        lastStaleProposedLogTicks = now;
        suppressedStaleProposedLogs = 0;
    }

    /// <summary>
    /// Number of incoming <c>Proposed</c>/<c>ProposedCheckpoint</c> rows this partition has refused
    /// to write because their id was already resolved locally — the stale-duplicate guard — since
    /// this partition last started.
    /// </summary>
    /// <remarks>
    /// <para>A non-zero count is NOT a fault: under a partition a deposed leader keeps broadcasting
    /// in-flight proposals and the heartbeat-driven proposal retry can race its own commit, so
    /// duplicates of resolved ids arrive legitimately. What the number is for is telling apart
    /// "fired occasionally" from "fired constantly" when a hole-below-the-frontier defect is being
    /// chased — those point at opposite causes.</para>
    /// <para><b>Zero is not evidence the guard never fired.</b> The count is in memory and restarts
    /// at zero with the process, so under a crash-fault workload a node that skipped duplicates and
    /// was then killed reports 0 — measured on the Jepsen kill jobs, where this reads BELOW the
    /// number of log lines the same run emitted. Treat it as a floor since the last start. The
    /// throttled <c>"Skipped stale Proposed duplicate"</c> log lines are the record that survives a
    /// restart; this counter is the one that is cheap to read.</para>
    /// <para>Read with <see cref="Volatile.Read(ref long)"/> because the writer is the partition
    /// executor thread and callers (diagnostics endpoints, tests) are not; the value is monotonic
    /// between restarts, so a slightly stale read only ever under-reports.</para>
    /// </remarks>
    public long GetStaleProposedSkippedCount() => Volatile.Read(ref staleProposedSkipped);

    /// <summary>
    /// Seeds the propose-id ALLOCATOR at promotion: a new leader appends at
    /// <c>lastLogIndex + 1</c> (Raft §5.3), so the allocator is set to exactly
    /// <paramref name="nextId"/> — one above the promotion-time presence frontier / commit
    /// frontier maximum. Both directions matter: a follower stint can leave the allocator LOW
    /// (an unresolved prior-term band moved it backwards before the arms became monotonic, or
    /// legitimately when the band was the tail) — stamping from there reissues durably occupied
    /// indices and commits two values at one index; and stale high proposes later truncated away
    /// can leave it HIGH — stamping from there opens a permanent hole below the new entry. The
    /// promotion hole-gate has already proven the log contiguous through the seed point, which is
    /// what makes the exact (non-monotonic) set safe HERE and nowhere else.
    /// </summary>
    public void SeedProposeAllocator(long nextId)
    {
        proposeIndex = nextId;
    }

    /// <summary>
    /// Advances the contiguous commit frontier to absorb a resolved (Committed/RolledBack) id.
    /// An id below the frontier is a duplicate replay (ignored); an id above it sits over an
    /// unfilled gap and is buffered until the gap closes; an id that fills the next slot advances
    /// the frontier and then drains any buffered successors that have now become contiguous.
    /// </summary>
    private void AdvanceCommitFrontier(long id)
    {
        if (id < commitIndex)
            return;

        if (id > commitIndex)
        {
            pendingResolved.Add(id);
            return;
        }

        commitIndex = id + 1;

        while (pendingResolved.Count > 0)
        {
            long next = pendingResolved.Min;
            if (next < commitIndex)
            {
                pendingResolved.Remove(next);   // stale duplicate already covered by the frontier
                continue;
            }
            if (next > commitIndex)
                break;                          // gap remains: stop draining

            pendingResolved.Remove(next);
            commitIndex = next + 1;
        }

        RefreshPublishedCommitIndex();
    }

    /// <summary>
    /// Returns the highest log id known to be durably present with no holes below it (any entry
    /// type). This is the log position a node may advertise for election freshness: unlike
    /// <see cref="GetMaxLog"/>, it can never overshoot a gap left by an out-of-order append, so a
    /// node missing a committed range cannot look fresher than a node that actually holds it.
    /// Synchronous: reads an in-memory counter, no WAL/scheduler round-trip.
    /// </summary>
    public long GetPresentIndex() => presentIndex - 1;

    /// <summary>
    /// Age of the oldest write this partition has handed to the WAL scheduler that the storage engine has
    /// not yet answered (queued or in flight); 0 when nothing is pending. See
    /// <see cref="WAL.IO.IRaftWalScheduler.GetPartitionOldestPendingWriteAgeMs"/>.
    /// </summary>
    public double GetOldestPendingWriteAgeMs() => manager.WalScheduler.GetPartitionOldestPendingWriteAgeMs(partition.PartitionId);

    /// <summary>
    /// True when this node holds durable entries buffered ABOVE an unfilled gap — the lone-high
    /// shape the unanchored live-propose broadcast leaves on a behind follower. A node in this
    /// state knows its own log is missing a range some peer may hold; the election path uses it
    /// to defer candidacy to a known fresher voter instead of churning elections it would refuse
    /// at the promotion gates. Synchronous: reads an in-memory collection count.
    /// </summary>
    public bool HasPresenceGap() => pendingPresent.Count > 0;

    /// <summary>
    /// Returns the term of the log entry at <see cref="GetPresentIndex"/> — the pair a candidate
    /// or voter uses for the Raft §5.4.1 comparison. 0 when the log is empty at the frontier.
    /// </summary>
    public long GetPresentTerm() => presentTerm;

    /// <summary>
    /// Advances the contiguous presence frontier to absorb a durably written entry (any type).
    /// The presence analog of <see cref="AdvanceCommitFrontier"/>: an id below the frontier is a
    /// duplicate re-ship (ignored), an id above it sits over an unfilled gap and is buffered with
    /// its term until the gap closes, and an id that fills the next slot advances the frontier and
    /// drains any buffered successors that have become contiguous.
    /// <para>Term-inversion guard: an entry whose term is BELOW the frontier term is never
    /// absorbed. A valid Raft log is term-monotonic, so such an entry is provably an orphan a
    /// deposed leader wrote over a gap before a newer-term chain filled the prefix under it.
    /// Absorbing it makes the log read "contiguous" through a stale row, which then passes the
    /// promotion hole gate and gets committed by the inherited-tail drain — committing a deposed
    /// leader's entry that quorum never accepted (nightly DST seed 745773478048735981: committed
    /// index 5 at term 1 above index 4 at term 6).</para>
    /// </summary>
    /// <summary>
    /// True when this node has accepted a row for <paramref name="id"/> into its log: below the
    /// contiguous presence frontier, or buffered above a gap. Judged from the enqueue-time
    /// bookkeeping, never from a disk read: an accepted write that is still queued counts as held,
    /// because anything enqueued behind it on the same partition lands after it. The safe error is
    /// the false negative (an extra fsync); a false positive would let a first write skip its fsync.
    /// </summary>
    private bool IsHeld(long id) => id < presentIndex || pendingPresent.ContainsKey(id);

    /// <summary>
    /// The contiguous presence frontier this partition will have once <paramref name="logs"/> and
    /// everything queued before them have landed — the value every log-carrying WAL operation carries
    /// as <see cref="WALWriteOperation.AcknowledgedPresence"/>, so the backend can persist what this
    /// node is about to acknowledge in the same batch as the rows. A dry run of
    /// <see cref="AdvancePresenceFrontier"/> over the batch, with two deliberate omissions that keep
    /// it conservative: ids buffered over a gap are not counted (the live drain absorbs them once the
    /// gap fills; counting them here could claim an id the batch does not make contiguous), and the
    /// term-inversion guard stops the run exactly where the live path refuses the entry. Never
    /// exceeds the frontier the live path reaches, so a watermark can never report a loss that did
    /// not happen; a lower value only narrows what the check can detect, which is the safe error.
    /// Called before the operation is queued — enqueue can throw, and the live advance runs only
    /// after it succeeded — so it must not mutate anything. Executor thread, like every reader of
    /// the presence fields.
    /// </summary>
    private long ProjectPresenceAfter(IReadOnlyList<RaftLog> logs)
    {
        long next = presentIndex;
        long nextTerm = presentTerm;

        for (int i = 0; i < logs.Count; i++)
        {
            RaftLog log = logs[i];

            if (log.Id < next)
            {
                // An overwrite of the frontier entry refreshes the term the next step compares
                // against, exactly as the live path does.
                if (log.Id == next - 1)
                    nextTerm = log.Term;
                continue;
            }

            if (log.Id > next)
                continue;                   // over a gap: buffered live, not counted here

            if (log.Term > 0 && nextTerm > 0 && log.Term < nextTerm)
                break;                      // the live path refuses this entry (IsTermInverted)

            next = log.Id + 1;
            nextTerm = log.Term;
        }

        return next - 1;
    }

    /// <summary>
    /// Queues a correction of the persisted acknowledged-presence watermark to <paramref name="value"/>
    /// after a failed write regressed the presence frontier. Operations queued between the failed
    /// write and its completion carried a projection that counted the failed range; they land before
    /// this one in the partition's FIFO, and this one assigns the regressed value behind them. A full
    /// queue only logs: the hazard is a crash before a later batch records the regressed frontier,
    /// which would report the failed range as lost acknowledged entries — a liveness cost (a
    /// quarantine the leader's re-ship lifts), never a safety one.
    /// </summary>
    private void EnqueueAcknowledgedPresenceCorrection(long value)
    {
        WALWriteOperation operation = new(
            onComplete,
            Interlocked.Increment(ref walOperationSequence),
            WALWriteOperationType.AcknowledgedPresence,
            (partition.PartitionId, []),
            metadataValue: value);

        try
        {
            manager.WalScheduler.Enqueue(operation);
        }
        catch (WAL.IO.BackpressureExceededException ex)
        {
            logger.LogWarnAcknowledgedPresenceCorrectionNotQueued(manager.LocalEndpoint, partition.PartitionId, value, ex.Message);
        }
    }

    private void AdvancePresenceFrontier(long id, long term)
    {
        if (id < presentIndex)
        {
            // An already-present id can be re-written — a divergent tail entry replaced after a
            // term change, or an anchored repair re-shipping the frontier entry. An overwrite of
            // the frontier entry itself must refresh the advertised term so the (term, index)
            // freshness pair keeps describing the real entry.
            if (id == presentIndex - 1)
                presentTerm = term;
            return;
        }

        if (id > presentIndex)
        {
            pendingPresent[id] = term;
            if (id > pendingPresentHighWater)
                pendingPresentHighWater = id;
            return;
        }

        if (IsTermInverted(id, term))
            return;

        presentIndex = id + 1;
        presentTerm = term;

        DrainPendingPresent();
    }

    /// <summary>
    /// True when absorbing (<paramref name="id"/>, <paramref name="term"/>) at the presence
    /// frontier would place an older term above a newer one — the impossible-log shape the
    /// term-inversion guard refuses. Zero terms are exempt: a legacy row or an empty-log frontier
    /// carries no term evidence, and refusing on it would wedge legitimate absorption.
    /// The refused entry is dropped from frontier bookkeeping only — the physical row stays on
    /// disk until the promotion gate's orphaned-tail truncation or a conflicting overwrite
    /// removes it — so the node simply keeps advertising the frontier below the orphan and can
    /// never count it as part of the contiguous log.
    /// </summary>
    private bool IsTermInverted(long id, long term)
    {
        if (term <= 0 || presentTerm <= 0 || term >= presentTerm)
            return false;

        logger.LogWarning(
            "[{Endpoint}/{Partition}] Refusing to absorb entry {Id} at term {Term} over frontier term {PresentTerm}: an older term above a newer one is a deposed leader's orphan — leaving the presence frontier at {PresentIndex}.",
            manager.LocalEndpoint, partition.PartitionId, id, term, presentTerm, presentIndex - 1);

        return true;
    }

    /// <summary>
    /// Undoes the optimistic frontier advance for a WAL write that COMPLETED with a failure
    /// (e.g. a full disk). The enqueue paths advance the presence/commit frontiers as soon as the
    /// scheduler accepts an operation — correct in the steady state — but a write that later
    /// fails leaves the frontiers certifying entries that are not on disk. That is a Raft §5.4.1
    /// safety hazard: the node advertises election freshness for entries it does not hold, can
    /// win an election with a short log, and acks heartbeats with a commit frontier the leader
    /// then trusts to skip backfill.
    ///
    /// <para><b>The commit clamp goes to the failed range's lowest id.</b> Reporting too low a commit
    /// frontier is safe: the leader sees the low ack and sends the range again, and the re-enqueue
    /// advances the frontier. A leader writes its own failed commit markers again (see
    /// <c>LogApplicator.RewriteUnwrittenMarkersAsync</c>).</para>
    ///
    /// <para><b>The presence clamp goes to the lowest id the disk really lacks.</b> Reporting too low a
    /// presence frontier is NOT safe. The promotion gate reads rows above the frontier as orphans
    /// behind a hole, and after its grace it truncates them. A commit marker rewrites a row that an
    /// earlier write already stored, so a failed marker loses nothing; counted as a lost row on both
    /// followers of a dead leader, it made the new leader delete an entry that the old one had
    /// acknowledged to its client. So each entry of the failed write
    /// (<paramref name="failedEntries"/>) is compared with the disk. The disk holds it when the stored
    /// row has the same id and the same term, or when it was compacted below the last checkpoint. A
    /// first write that failed left no row, and a failed replacement left another term's row: both
    /// still lower the frontier. Without the entries, or when the read fails, the whole range counts
    /// as lost.</para>
    ///
    /// <para>The propose ALLOCATOR (<c>proposeIndex</c>) is deliberately NOT regressed: it must
    /// stay monotonic (see <see cref="SeedProposeAllocator"/>) or a later propose reissues ids a
    /// pipelined sibling already occupies. The failed ids become a hole this node's frontiers now
    /// truthfully report.</para>
    ///
    /// <para>Runs on the partition's serialized executor path — the single writer of the frontier
    /// fields — like every other frontier mutation. The WAL term read for the regressed freshness
    /// pair degrades to 0 (the "empty log" term) on any read failure, which only makes this node
    /// less electable, never more.</para>
    /// </summary>
    public async ValueTask RegressFrontiersAfterFailedWriteAsync(
        long minLogIndex, long maxLogIndex, bool regressPresence, bool regressCommit, (long Id, long Term)[]? failedEntries = null)
    {
        if (minLogIndex < 0)
            return;

        if (maxLogIndex < minLogIndex)
            maxLogIndex = minLogIndex;

        HashSet<long>? heldOnDisk = regressPresence && failedEntries is not null
            ? await FindEntriesHeldOnDiskAsync(failedEntries).ConfigureAwait(false)
            : null;

        // Drop the failed range from the over-gap buffers first, so a buffered id can never
        // re-certify an entry the disk refused when the frontier later drains over it.
        for (long id = minLogIndex; id <= maxLogIndex; id++)
        {
            if (regressPresence && (heldOnDisk is null || !heldOnDisk.Contains(id)))
                pendingPresent.Remove(id);
            if (regressCommit)
                pendingResolved.Remove(id);
        }

        bool commitRegressed = regressCommit && commitIndex > minLogIndex;
        if (commitRegressed)
            commitIndex = minLogIndex;

        long lowestLost = minLogIndex;
        if (heldOnDisk is not null)
        {
            lowestLost = long.MaxValue;
            foreach ((long id, _) in failedEntries!)
            {
                if (id < lowestLost && !heldOnDisk.Contains(id))
                    lowestLost = id;
            }
        }

        bool presenceRegressed = regressPresence && presentIndex > lowestLost;
        if (presenceRegressed)
        {
            presentIndex = lowestLost;

            // The entry now at the frontier is the durable one below the failed range; re-read
            // its term so the advertised (term, index) freshness pair describes a real on-disk
            // entry instead of the entry that failed to persist.
            long termAtFrontier = 0;
            if (lowestLost - 1 > 0)
            {
                try
                {
                    long storedTerm = await GetAnyTermAtAsync(lowestLost - 1).ConfigureAwait(false);
                    if (storedTerm > 0)
                        termAtFrontier = storedTerm;
                }
                catch (Exception ex)
                {
                    logger.LogWarning(
                        "[{Endpoint}/{Partition}] Could not re-read the term at {Index} after a failed WAL write; advertising term 0 at the regressed frontier: {Message}",
                        manager.LocalEndpoint, partition.PartitionId, lowestLost - 1, ex.Message);
                }
            }

            presentTerm = termAtFrontier;

            // Operations queued before this failure was known carried the optimistic frontier into
            // the persisted acknowledged-presence watermark; put the regressed value behind them.
            EnqueueAcknowledgedPresenceCorrection(presentIndex - 1);
        }

        if (commitRegressed || presenceRegressed)
            TraceFrontiers(WalTraceEventKind.Frontiers);

        if (commitRegressed || presenceRegressed)
            logger.LogError(
                "[{Endpoint}/{Partition}] WAL write of range [{Min},{Max}] failed after the frontiers advanced optimistically; regressed commit frontier to {CommitIndex} and presence frontier to {PresentIndex} so this node stops advertising entries that are not on disk",
                manager.LocalEndpoint, partition.PartitionId, minLogIndex, maxLogIndex, commitIndex - 1, presentIndex - 1);
    }

    /// <summary>
    /// The ids of <paramref name="entries"/> that the disk holds although the write that carried them
    /// failed: the stored row has the same term, or the id was compacted below the last checkpoint.
    /// A read failure answers none, which lowers the frontier as if every entry were lost.
    ///
    /// <para>Reads the store and not a frontier field, because <c>durablePresentIndex</c> counts ids
    /// and not terms: it cannot tell a commit marker from the replacement of another term's row. A
    /// later write of the same partition can land before this read; what it stored is on disk too, so
    /// the answer stays true.</para>
    /// </summary>
    private async ValueTask<HashSet<long>> FindEntriesHeldOnDiskAsync((long Id, long Term)[] entries)
    {
        try
        {
            return await manager.ReadScheduler.EnqueueTask(
                partition.PartitionId,
                (walAdapter, partition.PartitionId, entries),
                static s =>
                {
                    HashSet<long> held = [];
                    long lastCheckpoint = -1;

                    foreach ((long id, long term) in s.entries)
                    {
                        long stored = s.walAdapter.GetTermAt(s.PartitionId, id);

                        if (stored == -1)
                        {
                            if (lastCheckpoint < 0)
                                lastCheckpoint = Math.Max(s.walAdapter.GetLastCheckpoint(s.PartitionId), 0);
                            if (id < lastCheckpoint)
                                held.Add(id);
                        }
                        else if (stored == term)
                            held.Add(id);
                    }

                    return held;
                }).ConfigureAwait(false);
        }
        catch (Exception ex)
        {
            logger.LogWarning(
                "[{Endpoint}/{Partition}] Could not read the entries of a failed WAL write back; counting all of them as lost: {Message}",
                manager.LocalEndpoint, partition.PartitionId, ex.Message);
            return [];
        }
    }

    /// <summary>
    /// Reports the raw frontier fields after an event to the test-only trace sink (see
    /// <see cref="IWalTraceSink"/>); one null check when tracing is off. Executor thread, like every
    /// writer of these fields, except the compaction pass, which reports only that it ran.
    /// </summary>
    private void TraceFrontiers(WalTraceEventKind kind, long min = -1, long max = -1, long[]? sparseIds = null, bool synced = false)
    {
        IWalTraceSink? sink = manager.Configuration.WalTraceSink;
        if (sink is null)
            return;

        WalTraceFrontiers frontiers = new(
            commitIndex, presentIndex, durablePresentIndex, durableResolvedIndex,
            ridingResolvedIndex, ridingResolvedFloor, writtenResolvedIndex, GetDurableCommitFrontier());

        sink.Record(new(partition.PartitionId, kind, frontiers, Synced: synced, Min: min, Max: max, SparseIds: sparseIds));
    }

    private void TraceUnsupported(string detail) =>
        manager.Configuration.WalTraceSink?.Record(new(partition.PartitionId, WalTraceEventKind.Unsupported, Detail: detail));

    /// <summary>
    /// Records that a WAL write COMPLETED successfully, so every id it carried is on disk, and
    /// advances the durable presence frontier over those ids. The success-side twin of
    /// <see cref="RegressFrontiersAfterFailedWriteAsync"/>, and called from the same place: the
    /// completion router, before any fence can discard the completion — a write that reached the
    /// disk is a fact about this node's disk whatever term submitted it or whether anything still
    /// tracks it, and a fenced success that skipped this would pin the published commit index
    /// below the real one for the rest of the run.
    ///
    /// <para><paramref name="sparseLogIds"/> is null when the write filled
    /// [<paramref name="minLogIndex"/>, <paramref name="maxLogIndex"/>] contiguously, and the exact
    /// ascending ids otherwise; the frontier must never certify an id from a span alone, because
    /// the skipped id's own write may have been the one that failed. Gap-buffered like the
    /// optimistic frontiers: completions arrive in per-partition FIFO order, but a batch written
    /// over a hole (the unanchored live-propose broadcast) must not certify the hole. Ids at or
    /// below the frontier are re-writes (commit markers over present rows, or the replacement of a
    /// divergent row) and are ignored here: the frontier counts rows by id, and the publish hold
    /// that the write took at enqueue (<see cref="ReleasePublishHold"/>) is what keeps a replaced
    /// row from being published. Runs on the partition executor, the single writer of the
    /// frontier fields.</para>
    /// </summary>
    public void MarkDurablyWritten(long minLogIndex, long maxLogIndex, long[]? sparseLogIds)
    {
        if (sparseLogIds is not null)
        {
            foreach (long id in sparseLogIds)
                AdvanceDurablePresence(id);
        }
        else
        {
            if (minLogIndex < 0 || maxLogIndex < minLogIndex)
                return;

            for (long id = Math.Max(minLogIndex, durablePresentIndex); id <= maxLogIndex; id++)
                AdvanceDurablePresence(id);
        }

        RefreshPublishedCommitIndex();

        TraceFrontiers(WalTraceEventKind.Durable, minLogIndex, maxLogIndex, sparseLogIds);
    }

    /// <summary>
    /// The commit index this node PUBLISHES outside the replication protocol
    /// (<see cref="IRaft.GetCommitIndex"/>, the partition view): the highest id that is both
    /// resolved and durably held here, never lower than a value returned earlier in this process
    /// lifetime. "Held" means the resolved entry itself: while a follower's queued write replaces
    /// the row at an id (a deposed leader's tail), a publish hold keeps the index below that id, so
    /// an observer that reads rows up to it never reads the replaced entry.
    /// <see cref="GetCommitIndex"/> is the protocol-facing frontier instead: it advances
    /// when a write is accepted and the failed-write repair lowers it, which is what the leader's
    /// re-ship needs to see and what an observer must not. Safe to read from any thread: one
    /// volatile field, written only on the partition executor and only upwards.
    /// </summary>
    public long GetDurableCommitIndex() => Volatile.Read(ref publishedCommitIndex) - 1;

    /// <summary>
    /// See <see cref="Scheduling.IRaftWalFacade.GetReadableResolvedHighWater"/>: the highest resolved
    /// row written by a successful completion (or installed as a snapshot boundary) in this process,
    /// or the highest row restored from disk. Executor thread only.
    /// </summary>
    public long GetReadableResolvedHighWater() => Math.Max(ridingResolvedIndex - 1, restoredMaxLogId);

    /// <summary>
    /// The frontier a follower REPORTS to its leader as durable: the highest id that is both resolved
    /// (<see cref="GetCommitIndex"/>) and durably present with no hole below it, read fresh rather than
    /// high-watered. It differs from both frontiers it is built from on purpose. The protocol frontier
    /// advances when an append is accepted into the WAL queue, so a follower whose disk has stopped
    /// answering keeps advertising every entry it has queued — the leader's retention floor then
    /// followed a position the follower did not hold and compaction removed the range its backfill
    /// needed (a CamusDB slow-disk run). The published index is monotone for observers, so it would
    /// hide the failed-write regression the leader's re-ship must see. The resolved part counts only
    /// resolutions whose own write completed (FINDING 9) and that a synced write carried (FINDING 7,
    /// FINDING 8). Executor thread only.
    /// </summary>
    public long GetDurableCommitFrontier() =>
        Math.Min(Math.Min(Math.Min(commitIndex, writtenResolvedIndex), durablePresentIndex), DurableResolvedFrontier()) - 1;

    /// <summary>
    /// Highest id below which every resolution has been written by a successful completion, with
    /// no hole (see the field comment on <c>writtenResolvedIndex</c>). Test-visible for the same
    /// reason as <see cref="GetDurablePresentIndex"/>.
    /// </summary>
    public long GetWrittenResolvedIndex() => writtenResolvedIndex - 1;

    /// <summary>
    /// Highest id below which every resolution is known to be on disk: the synced high-water,
    /// capped by the lowest resolution still riding sync-off. Test-visible for the same reason as
    /// <see cref="GetDurablePresentIndex"/>.
    /// </summary>
    public long GetDurableResolvedIndex() => DurableResolvedFrontier() - 1;

    // Exclusive: every resolution under it is on disk. The cap is what makes an out-of-order
    // sync-off marker count against the frontier instead of hiding under the high-water.
    private long DurableResolvedFrontier() => Math.Min(durableResolvedIndex, ridingResolvedFloor);

    /// <summary>
    /// Records a successful write that carried resolved rows spanning
    /// <paramref name="resolvedMinLogIndex"/>..<paramref name="resolvedMaxLogIndex"/> (-1 for none)
    /// in a batch that was, or was not, fsynced. A synced write makes its own resolutions durable
    /// and every resolution that rode sync-off before it on this partition, so it also clears the
    /// riding floor. A sync-off write only queues its resolutions until then, and lowers the floor
    /// to its lowest id when that id sits under the synced high-water: the marker is NOT on disk,
    /// whatever was synced above it. See the field comment on <c>durableResolvedIndex</c> for why
    /// the reported frontier needs both. Executor thread only.
    /// </summary>
    public void MarkResolutionWritten(long resolvedMinLogIndex, long resolvedMaxLogIndex, bool synced) =>
        MarkResolutionWritten(resolvedMinLogIndex, resolvedMaxLogIndex, null, synced);

    /// <summary>
    /// <see cref="MarkResolutionWritten(long, long, bool)"/> with the exact resolved ids when they do
    /// not fill [<paramref name="resolvedMinLogIndex"/>, <paramref name="resolvedMaxLogIndex"/>]
    /// (<see cref="RaftWalCompletion.ResolvedSparseLogIds"/>); null means they do. The written
    /// resolution frontier advances over exactly those ids, gap-buffered, before the synced
    /// high-water and the riding floor are updated. Executor thread only.
    /// </summary>
    public void MarkResolutionWritten(long resolvedMinLogIndex, long resolvedMaxLogIndex, long[]? resolvedSparseLogIds, bool synced)
    {
        if (resolvedSparseLogIds is not null)
        {
            foreach (long id in resolvedSparseLogIds)
                AdvanceWrittenResolution(id);
        }
        else if (resolvedMinLogIndex >= 0 && resolvedMaxLogIndex >= resolvedMinLogIndex)
        {
            for (long id = Math.Max(resolvedMinLogIndex, writtenResolvedIndex); id <= resolvedMaxLogIndex; id++)
                AdvanceWrittenResolution(id);
        }

        if (resolvedMaxLogIndex >= 0 && resolvedMaxLogIndex + 1 > ridingResolvedIndex)
            ridingResolvedIndex = resolvedMaxLogIndex + 1;

        if (synced)
        {
            if (ridingResolvedIndex > durableResolvedIndex)
                durableResolvedIndex = ridingResolvedIndex;

            ridingResolvedFloor = long.MaxValue;
            TraceFrontiers(WalTraceEventKind.Resolution, resolvedMinLogIndex, resolvedMaxLogIndex, resolvedSparseLogIds, synced: true);
            return;
        }

        if (resolvedMinLogIndex >= 0 && resolvedMinLogIndex < ridingResolvedFloor)
            ridingResolvedFloor = resolvedMinLogIndex;

        TraceFrontiers(WalTraceEventKind.Resolution, resolvedMinLogIndex, resolvedMaxLogIndex, resolvedSparseLogIds, synced: false);
    }

    private void AdvanceWrittenResolution(long id)
    {
        if (id < writtenResolvedIndex)
            return;

        if (id > writtenResolvedIndex)
        {
            pendingWrittenResolved.Add(id);
            return;
        }

        writtenResolvedIndex = id + 1;
        DrainPendingWrittenResolved();
    }

    /// <summary>
    /// Drops buffered written resolutions already covered by the frontier, then absorbs any that
    /// have become contiguous. Shared by the completion advance and the snapshot seed.
    /// </summary>
    private void DrainPendingWrittenResolved()
    {
        while (pendingWrittenResolved.Count > 0)
        {
            long next = pendingWrittenResolved.Min;
            if (next < writtenResolvedIndex)
            {
                pendingWrittenResolved.Remove(next);
                continue;
            }
            if (next > writtenResolvedIndex)
                break;

            pendingWrittenResolved.Remove(next);
            writtenResolvedIndex = next + 1;
        }
    }

    /// <summary>
    /// Highest id durably present with no hole below it, as certified by successful completions
    /// only. Test-visible so the gating can be asserted without a scheduler round-trip.
    /// </summary>
    public long GetDurablePresentIndex() => durablePresentIndex - 1;

    private void AdvanceDurablePresence(long id)
    {
        if (id < durablePresentIndex)
            return;

        if (id > durablePresentIndex)
        {
            pendingDurable.Add(id);
            return;
        }

        durablePresentIndex = id + 1;
        DrainPendingDurable();
    }

    /// <summary>
    /// Drops buffered durable ids already covered by the frontier, then absorbs any that have
    /// become contiguous. Shared by the completion advance and the snapshot seed.
    /// </summary>
    private void DrainPendingDurable()
    {
        while (pendingDurable.Count > 0)
        {
            long next = pendingDurable.Min;
            if (next < durablePresentIndex)
            {
                pendingDurable.Remove(next);
                continue;
            }
            if (next > durablePresentIndex)
                break;

            pendingDurable.Remove(next);
            durablePresentIndex = next + 1;
        }
    }

    /// <summary>
    /// Raises the published commit index to min(commitIndex, durablePresentIndex,
    /// publishHoldFloor) when that is higher. Called after every advance of either frontier and
    /// after a publish hold is released; never lowers the value, which is the whole point (see the
    /// field comment). A hold only stops an advance: it cannot take back a value already published,
    /// which is why the hold is taken before the enqueue path moves the commit frontier. The
    /// volatile write pairs with the volatile read in <see cref="GetDurableCommitIndex"/> so a
    /// foreign thread never sees a torn or stale-low value.
    /// </summary>
    private void RefreshPublishedCommitIndex()
    {
        long candidate = Math.Min(Math.Min(commitIndex, durablePresentIndex), publishHoldFloor);
        if (candidate > publishedCommitIndex)
            Volatile.Write(ref publishedCommitIndex, candidate);
    }

    /// <summary>
    /// Records that the follower append <paramref name="operationId"/> writes
    /// <paramref name="lowestId"/> and nothing lower that this node had not resolved before it, so
    /// the published commit index stays below <paramref name="lowestId"/> until the operation
    /// completes. See the field comment on <c>publishHolds</c>. Executor thread only.
    /// </summary>
    private void AddPublishHold(long operationId, long lowestId)
    {
        publishHolds[operationId] = lowestId;
        if (lowestId < publishHoldFloor)
            publishHoldFloor = lowestId;
    }

    /// <summary>
    /// Releases the publish hold of the WAL operation <paramref name="operationId"/>, if it took
    /// one, and lets the published commit index advance again.
    /// <para>
    /// The completion router calls this for every completion, success or failure, and AFTER the
    /// completion's own frontier updates. The order matters on a failure: the failed-write repair
    /// lowers the commit frontier below the range whose replacement never landed, and a release
    /// before that repair would let the refresh cover the old row the disk still holds. On a
    /// success, <see cref="MarkDurablyWritten"/> runs first and the refresh here is the one that
    /// moves the published index. An unknown id is a no-op: most operations take no hold.
    /// Executor thread only.
    /// </para>
    /// </summary>
    public void ReleasePublishHold(long operationId)
    {
        if (publishHolds.Count == 0 || !publishHolds.Remove(operationId, out long releasedId))
            return;

        if (releasedId == publishHoldFloor)
        {
            long floor = long.MaxValue;
            foreach (long heldId in publishHolds.Values)
            {
                if (heldId < floor)
                    floor = heldId;
            }

            publishHoldFloor = floor;
        }

        RefreshPublishedCommitIndex();
    }

    /// <summary>
    /// Lowest id a queued follower append holds the published commit index below, or -1 when no
    /// hold is active. Test-visible for the same reason as <see cref="GetDurablePresentIndex"/>.
    /// </summary>
    public long GetPublishHoldFloor() => publishHoldFloor == long.MaxValue ? -1 : publishHoldFloor;

    /// <summary>
    /// Seeds the in-memory commit/propose frontier to a freshly installed snapshot boundary at
    /// <paramref name="snapshotIndex"/>. A snapshot means every id through the boundary is durably committed
    /// (the prefix is compacted away), so the frontier — which a fresh or lagging follower otherwise leaves at
    /// its stale value — must jump to it. Without this, <see cref="GetCommitIndex"/> reports a value below the
    /// boundary (the compacted prefix reads as an unfilled gap), which stalls both consumer delivery
    /// (<c>DrainCommittedAppliesAsync</c> bounds on the frontier) and the follower's backfill-progress report.
    /// Any over-gap ids buffered in <c>pendingResolved</c> that the boundary now covers are drained. Runs on the
    /// partition executor, the single writer of these fields.
    /// </summary>
    /// <summary>
    /// Advances the in-memory commit frontier over a §5.4.2-proven inherited entry at delivery
    /// time, ahead of its lazy durable re-commit marker (see
    /// <see cref="Scheduling.IRaftWalFacade.MarkInheritedCommitted"/>). Monotonic and gap-buffered
    /// like every resolution: the later re-commit enqueue's own advance is then a no-op.
    /// </summary>
    public void MarkInheritedCommitted(long id)
    {
        AdvanceCommitFrontier(id);
        TraceFrontiers(WalTraceEventKind.Frontiers);
    }

    /// <summary>
    /// Absorbs a prefix that is proven resolved by OTHER bookkeeping (the applied cursor, capped by
    /// contiguous presence) into the commit frontier, then drains any buffered resolutions that
    /// became contiguous. Called at promotion: a follower stint can leave the in-memory frontier
    /// below ids the node has already delivered — the applied cursor only ever advances over
    /// delivered or resolution-visited rows, so applied∧present ⇒ resolved — and a LEADER never
    /// receives the re-ship/backfill that heals a follower's frontier, so without this the
    /// promotion freezes the dip for the whole tenure: every new commit buffers above the
    /// phantom gap, the advertised frontier pins, and the CommitMonotonicity oracle fires (CI run
    /// 33195170707). The old monotonic <see cref="EnqueueCommit"/> jump absorbed such prefixes
    /// implicitly; the gap-buffered frontier needs the explicit, bounded reconciliation. Never
    /// moves the frontier backwards, and callers must never pass an id beyond the contiguous
    /// presence frontier.
    /// </summary>
    public void AbsorbResolvedPrefix(long throughId)
    {
        if (throughId + 1 <= commitIndex)
            return;

        commitIndex = throughId + 1;

        while (pendingResolved.Count > 0 && pendingResolved.Min < commitIndex)
            pendingResolved.Remove(pendingResolved.Min);
        while (pendingResolved.Count > 0 && pendingResolved.Min == commitIndex)
        {
            long next = pendingResolved.Min;
            pendingResolved.Remove(next);
            commitIndex = next + 1;
        }

        RefreshPublishedCommitIndex();
        TraceFrontiers(WalTraceEventKind.Frontiers);
    }

    public void SeedCommitFrontierFromSnapshot(long snapshotIndex, long snapshotTerm = 0, bool suffixTruncated = false)
    {
        TraceUnsupported("snapshot-boundary seed");

        // A truncating install just removed every WAL row above the boundary, so any bookkeeping
        // buffered above it — resolutions, presence, durability — describes rows that no longer
        // exist. Purge it BEFORE the drains below, or the seed itself absorbs the stale ids and
        // certifies a commit frontier over entries the truncation deleted (a deposed leader's
        // optimistically-resolved tail is exactly what such buffers hold at this point). Mirrors
        // the cleanup TruncateLogsAfterAsync performs for the log-hole repair truncation.
        if (suffixTruncated)
        {
            while (pendingResolved.Count > 0 && pendingResolved.Max > snapshotIndex)
                pendingResolved.Remove(pendingResolved.Max);
            while (pendingDurable.Count > 0 && pendingDurable.Max > snapshotIndex)
                pendingDurable.Remove(pendingDurable.Max);
            while (pendingWrittenResolved.Count > 0 && pendingWrittenResolved.Max > snapshotIndex)
                pendingWrittenResolved.Remove(pendingWrittenResolved.Max);
            if (writtenResolvedIndex > snapshotIndex + 1)
                writtenResolvedIndex = snapshotIndex + 1;
            while (pendingPresent.Count > 0)
            {
                long maxPending = -1;
                foreach (KeyValuePair<long, long> kv in pendingPresent)
                    maxPending = kv.Key;        // SortedDictionary: last key is the maximum
                if (maxPending <= snapshotIndex)
                    break;
                pendingPresent.Remove(maxPending);
            }

            if (presentIndex > snapshotIndex + 1)
            {
                presentIndex = snapshotIndex + 1;
                presentTerm = snapshotTerm;
            }
            if (durablePresentIndex > snapshotIndex + 1)
                durablePresentIndex = snapshotIndex + 1;
        }

        long target = snapshotIndex + 1;
        if (target > commitIndex)
            commitIndex = target;
        if (target > proposeIndex)
            proposeIndex = target;

        // The snapshot boundary certifies its whole prefix, so the presence frontier jumps too —
        // otherwise a snapshot-installed follower would advertise a stale (pre-snapshot) log
        // position for election freshness and could never be elected despite being caught up.
        if (target > presentIndex)
        {
            presentIndex = target;
            presentTerm = snapshotTerm;
        }

        // Drop buffered resolved ids now covered by the boundary, then absorb any that have become contiguous.
        while (pendingResolved.Count > 0 && pendingResolved.Min < commitIndex)
            pendingResolved.Remove(pendingResolved.Min);
        while (pendingResolved.Count > 0 && pendingResolved.Min == commitIndex)
        {
            long next = pendingResolved.Min;
            pendingResolved.Remove(next);
            commitIndex = next + 1;
        }

        DrainPendingPresent();

        // The boundary is installed durably (sync: true) before this runs, so the durable presence
        // frontier jumps with the optimistic one. Mirrors presentIndex exactly: neither is lowered
        // when the install truncated a conflicting suffix, and the published commit index is bound
        // by commitIndex there anyway.
        if (target > durablePresentIndex)
            durablePresentIndex = target;
        DrainPendingDurable();

        // The boundary is a durable committed checkpoint, so it resolves its whole prefix on disk,
        // and its synced install carried every marker that was riding sync-off before it.
        if (target > durableResolvedIndex)
            durableResolvedIndex = target;
        if (target > ridingResolvedIndex)
            ridingResolvedIndex = target;
        ridingResolvedFloor = long.MaxValue;
        if (target > writtenResolvedIndex)
            writtenResolvedIndex = target;
        DrainPendingWrittenResolved();

        RefreshPublishedCommitIndex();
    }

    /// <summary>
    /// Drops buffered present ids already covered by the frontier, then absorbs any that have
    /// become contiguous. Shared by the snapshot seed and (indirectly) the frontier advance.
    /// <para>A buffered entry that fails the term-inversion guard (see
    /// <see cref="IsTermInverted"/>) is removed from the buffer without being absorbed: it was
    /// written over a gap by a leader whose term is older than the chain that later filled the
    /// gap, so no valid log contains it above the frontier entry. The frontier stops below it and
    /// the leader's backfill (or the promotion gate's orphaned-tail truncation) repairs the disk.</para>
    /// </summary>
    private void DrainPendingPresent()
    {
        while (pendingPresent.Count > 0)
        {
            long next = -1;
            long nextTerm = 0;
            foreach (KeyValuePair<long, long> kv in pendingPresent)
            {
                next = kv.Key;
                nextTerm = kv.Value;
                break;                          // SortedDictionary: first key is the minimum
            }

            if (next < presentIndex)
            {
                pendingPresent.Remove(next);
                continue;
            }
            if (next > presentIndex)
                break;

            if (IsTermInverted(next, nextTerm))
            {
                pendingPresent.Remove(next);
                continue;
            }

            pendingPresent.Remove(next);
            presentIndex = next + 1;
            presentTerm = nextTerm;
        }
    }

    /// <summary>
    /// Removes every log entry with id &gt; <paramref name="afterLogId"/> and returns the
    /// post-truncation max log id.
    /// <para>
    /// Atomicity is provided by the WAL backend, not by the scheduler: this calls the single
    /// <see cref="IWAL.TruncateLogsAfterAndGetMax"/> operation, which performs the delete and the
    /// max-read under one acquisition of the backend's per-partition write guard. Scheduling it on the
    /// <see cref="IRaftReadScheduler"/> only serializes it against other reads; it does <b>not</b>
    /// exclude the WAL-scheduler write path (a separate thread pool), so the backend-level guard is
    /// what prevents a concurrent <c>FollowerAppend</c> from re-growing the tail between the two steps.
    /// </para>
    /// <para>No-op-safe: if <paramref name="afterLogId"/> is at or above the current max, the
    /// log is unchanged and the current max is returned.</para>
    /// </summary>
    public async ValueTask<long> TruncateLogsAfterAsync(long afterLogId)
    {
        TraceUnsupported("suffix truncation");

        long maxLogId = await manager.ReadScheduler.EnqueueTask(
            partition.PartitionId,
            (walAdapter, partition.PartitionId, afterLogId),
            static s =>
            {
                (RaftOperationStatus _, long m) = s.walAdapter.TruncateLogsAfterAndGetMax(s.PartitionId, s.afterLogId);
                return m;
            }).ConfigureAwait(false);

        // The truncation removed every WAL entry above afterLogId, so any buffered out-of-order
        // resolution above it now points at an absent entry. Drop them; the leader's contiguous
        // backfill re-delivers (and re-buffers) the gap. Safe to mutate here without a lock: the
        // repair caller runs inside the partition's serialized executor message, so no concurrent
        // FollowerAppend is touching pendingResolved.
        while (pendingResolved.Count > 0 && pendingResolved.Max > afterLogId)
            pendingResolved.Remove(pendingResolved.Max);

        // Same for the presence frontier: clamp it to the truncation boundary and drop buffered
        // ids above it. The term at the new frontier is re-read from the surviving entry so the
        // advertised (term, index) pair stays consistent — truncation is a rare repair path, so
        // the extra read is not a hot-path cost.
        while (pendingPresent.Count > 0)
        {
            long maxPending = -1;
            foreach (KeyValuePair<long, long> kv in pendingPresent)
                maxPending = kv.Key;            // SortedDictionary: last key is the maximum
            if (maxPending <= afterLogId)
                break;
            pendingPresent.Remove(maxPending);
        }

        if (presentIndex > afterLogId + 1)
        {
            presentIndex = Math.Max(afterLogId, 0) + 1;
            presentTerm = afterLogId > 0 ? await GetAnyTermAtAsync(afterLogId).ConfigureAwait(false) : 0;
            if (presentTerm < 0)
                presentTerm = 0;                // boundary entry compacted/absent: legacy index-only ordering
        }

        // The durable presence frontier tracks the disk, and the disk just lost everything above
        // afterLogId. The published commit index is NOT lowered: a truncation only ever removes an
        // uncommitted suffix (the log-hole repair fences a truncation that would reach the
        // advertised commit frontier), so min(commitIndex, durablePresentIndex) is unchanged
        // whenever the fence held, and a high-water mark must not be the thing that reports it.
        while (pendingDurable.Count > 0 && pendingDurable.Max > afterLogId)
            pendingDurable.Remove(pendingDurable.Max);
        if (durablePresentIndex > afterLogId + 1)
            durablePresentIndex = Math.Max(afterLogId, 0) + 1;

        // Resolved rows above afterLogId are gone too, so their written resolutions are no longer
        // in the store.
        while (pendingWrittenResolved.Count > 0 && pendingWrittenResolved.Max > afterLogId)
            pendingWrittenResolved.Remove(pendingWrittenResolved.Max);
        if (writtenResolvedIndex > afterLogId + 1)
            writtenResolvedIndex = Math.Max(afterLogId, 0) + 1;

        return maxLogId;
    }

    /// <summary>
    /// Atomically installs a snapshot boundary: stamps a durable <c>CommittedCheckpoint</c> at
    /// <paramref name="snapshotIndex"/> with term <paramref name="lastIncludedTerm"/>, retaining the
    /// suffix above it when the stored term matches and truncating it when it conflicts. Delegates the
    /// atomicity to the single backend <see cref="IWAL.InstallSnapshotBoundary"/> op and installs durably
    /// (<c>sync: true</c>) — a snapshot boundary is a committed-state boundary and must survive a crash.
    /// <para>Scheduled on the read thread so it serializes against reads; the backend's per-partition
    /// guard is what excludes the WAL-scheduler write path, exactly as <see cref="TruncateLogsAfterAsync"/>
    /// relies on. Returns whether the suffix was truncated.</para>
    /// </summary>
    public async ValueTask<(RaftOperationStatus Status, bool SuffixTruncated)> InstallSnapshotBoundaryAsync(
        long snapshotIndex, long lastIncludedTerm)
    {
        TraceUnsupported("snapshot boundary install");

        return await manager.ReadScheduler.EnqueueTask(
            partition.PartitionId,
            (walAdapter, partition.PartitionId, snapshotIndex, lastIncludedTerm),
            static s => s.walAdapter.InstallSnapshotBoundary(
                s.PartitionId, s.snapshotIndex, s.lastIncludedTerm, sync: true)
        ).ConfigureAwait(false);
    }

    /// <summary>
    /// Returns the id of the last <c>CommittedCheckpoint</c> WAL entry for this partition, or
    /// -1 when no checkpoint exists.  Scheduled on the read thread so it does not race with WAL writes.
    /// </summary>
    public async ValueTask<long> GetLastCheckpointAsync()
    {
        return await manager.ReadScheduler.EnqueueTask(
            partition.PartitionId,
            (walAdapter, partition.PartitionId),
            static s => s.walAdapter.GetLastCheckpoint(s.PartitionId)
        ).ConfigureAwait(false);
    }

    /// <summary>
    /// Retrieves the current term of the Raft log for the specified partition.
    /// This term represents the latest term recognized by the Write-Ahead Log (WAL).
    /// </summary>
    /// <returns>
    /// A task that represents the asynchronous operation. The task result contains the current term of the Raft log.
    /// </returns>
    public async Task<long> GetCurrentTerm()
    {
        return await manager.ReadScheduler.EnqueueTask(
            partition.PartitionId,
            (walAdapter, partition.PartitionId),
            static s => s.walAdapter.GetCurrentTerm(s.PartitionId)
        ).ConfigureAwait(false);
    }

    /// <summary>
    /// Persists this partition's Raft hard state <c>(currentTerm, votedFor)</c> via the backend's metadata
    /// store, namespaced by partition. Durability rides the backend's existing WAL fsync cadence (no
    /// dedicated fsync) per the chosen lighter guarantee, so the very last write can be lost on power
    /// failure. The metadata call is a fast, internally-synchronized in-process write, so it runs inline on
    /// the partition executor rather than through the I/O scheduler.
    /// <para>Returns <see langword="false"/> when the backend rejected the write (see
    /// <see cref="IWAL.PersistHardState"/>); the caller must not act on a term or vote it could not record.</para>
    /// </summary>
    public bool PersistHardState(long currentTerm, string? votedFor) =>
        walAdapter.PersistHardState(partition.PartitionId, currentTerm, votedFor);

    /// <summary>
    /// Queues the hard-state write <c>(currentTerm, votedFor)</c> on the WAL scheduler instead of running it
    /// on the caller's thread: the metadata write is "fast" only while the storage engine answers, and on a
    /// stalled disk the synchronous form held the partition executor for the length of the stall — a node
    /// that had just stepped down for that stall could not vote for, or even learn, its successor until its
    /// disk healed (a CamusDB slow-disk run: <c>RequestVote took 10807ms</c>). The completion arrives through the
    /// ordinary WAL completion path with the operation's term, so it is term-fenced like any other write.
    /// Throws <see cref="WAL.IO.BackpressureExceededException"/> when the partition's queue is full.
    /// </summary>
    public WALWriteOperation EnqueueHardState(long currentTerm, string? votedFor)
    {
        WALWriteOperation operation = new(
            onComplete,
            Interlocked.Increment(ref walOperationSequence),
            WALWriteOperationType.HardState,
            (partition.PartitionId, []),
            term: currentTerm,
            votedFor: votedFor);

        manager.WalScheduler.Enqueue(operation);
        return operation;
    }

    /// <summary>
    /// The storage verdict the last restore reached (see <see cref="RaftRestoreStorageVerdict"/>);
    /// <see cref="RaftRestoreStorageVerdict.None"/> before Phase 2 has run. Read by the state machine
    /// right after <see cref="CompleteRestoreAsync"/>, on the same executor turn.
    /// </summary>
    public RaftRestoreStorageVerdict GetRestoreStorageVerdict() => restoreStorageVerdict;

    /// <summary>
    /// The backend's fail-stop reason (<see cref="IWAL.GetFailStopReason"/>), or null while it is
    /// healthy. One volatile read; polled by the state machine's tick.
    /// </summary>
    public string? GetStorageFailStopReason() => walAdapter.GetFailStopReason();

    /// <summary>
    /// Records in the backend that this partition reconciled the lost-synced-writes verdict its restore
    /// reported (<see cref="IWAL.MarkLostSyncedWritesReconciled"/>). Called by the state machine when
    /// the quarantine lifts; false means the record did not land and the quarantine stays.
    /// </summary>
    public bool MarkLostSyncedWritesReconciled() => walAdapter.MarkLostSyncedWritesReconciled(partition.PartitionId);

    /// <summary>
    /// Reads this partition's persisted hard state, or <see langword="null"/> when none has been written
    /// yet (fresh node or legacy WAL). Used on restore to seed <c>currentTerm</c> and the vote record
    /// instead of inferring the term from the log tail.
    /// </summary>
    public (long CurrentTerm, string? VotedFor)? LoadHardState() =>
        walAdapter.TryGetHardState(partition.PartitionId, out long term, out string? votedFor)
            ? (term, votedFor)
            : null;

    /// <summary>
    /// Processes a list of Raft log entries by proposing or committing them based on their type and ID.
    /// This method validates the logs, ensures ordering, handles outdated logs, and performs necessary actions
    /// such as proposing, committing, or skipping logs as required. This is typically used by replica nodes.
    /// <para><b>First-durability rule.</b> A <c>Committed</c> or <c>CommittedCheckpoint</c> row this node
    /// does not yet hold (above the contiguous presence frontier and not buffered over a gap) is its
    /// first durable write, not a commit marker, so the batch is flagged
    /// <see cref="WALWriteOperation.RequiresSync"/> and the scheduler's lazy-marker fast path must
    /// fsync it. Presence is judged at enqueue time: a Proposed write for the same id that is still
    /// queued precedes this batch in the partition's FIFO, so a marker behind it correctly rides that
    /// write's fsync. Without the flag a follower whose propose broadcast arrived after the leader
    /// committed the entry (the responder queue ships the leader's log instances, which the commit
    /// path retypes in place) wrote the row sync-off, reported it durably present, and lost it on the
    /// next crash — the leader's silent-peer retention floor had already compacted past it, and the
    /// restart that should have been a backfill needed a snapshot (GA flake in
    /// <c>TestRestartUnderLoadScenarios</c>: "compacted through 21 past the silent node's prefix 20").</para>
    /// </summary>
    /// <param name="logs">
    /// A list of Raft log entries to be processed. The logs can be of various types, including proposed or committed logs.
    /// If the list is null or empty, no operations are performed, and a success status with an index of -1 is returned.
    /// </param>
    /// <returns>
    /// A tuple containing the operation status and the highest index reached during the process.
    /// The operation status indicates whether the process succeeded, encountered errors, or other specific conditions.
    /// The index represents the maximum of the propose or commit index after processing.
    /// </returns>
    /// <exception cref="NotImplementedException">
    /// Thrown if execution reaches functionality that has not yet been implemented.
    /// </exception>
    public WALWriteOperation? EnqueueProposeOrCommit(List<RaftLog>? logs, HLCTimestamp timestamp = default, string? endpoint = null, long term = -1)
    {
        if (logs is null || logs.Count == 0)
            return null;

        bool allOutdated = true;

        IReadOnlyList<RaftLog> orderedLogs = OrderById(logs);

        foreach (RaftLog log in orderedLogs)
        {
            switch (log.Type)
            {
                case RaftLogType.Proposed or RaftLogType.ProposedCheckpoint when log.Id < (proposeIndex - 1): 
                    /*logger.LogWarning(
                        "[{Endpoint}/{Partition}] Proposed log #{Id} is not the expected #{ProposeIndex}",
                        manager.LocalEndpoint, 
                        partition.PartitionId, 
                        log.Id, 
                        proposeIndex
                    );*/
                    break;
                
                case RaftLogType.Committed or RaftLogType.CommittedCheckpoint when log.Id < (commitIndex - 1):
                    /*logger.LogWarning(
                        "[{Endpoint}/{Partition}] Committed log #{Id} is not the expected #{CommitIndex}",
                        manager.LocalEndpoint, 
                        partition.PartitionId, 
                        log.Id, 
                        commitIndex
                    );*/
                    break;
                
                default:
                    allOutdated = false;
                    break;
            }
        }

        if (allOutdated)
        {
            /*logger.LogWarning(
                "[{Endpoint}/{Partition}] All replicated indexes are included already in the log Min={Min} Max={Max}",
                manager.LocalEndpoint, 
                partition.PartitionId,
                logs.Min(log => log.Id),
                logs.Max(log => log.Id)
            );
            
            return (RaftOperationStatus.Success, Math.Min(proposeIndex, commitIndex));*/
        }
        
        // Snapshot proposeIndex before the mutation loop so a backpressure rejection from
        // WalScheduler.Enqueue can be rolled back. The commit frontier is intentionally NOT
        // advanced in the loop: resolved ids are collected and applied only after a successful
        // enqueue (below), so a rejection needs no frontier rollback.
        long savedProposeIndex = proposeIndex;

        resolvedThisBatch.Clear();

        // Set when a resolved-type row in this batch is not yet held here (see the summary).
        bool requiresSync = false;

        // Reuse internal lists
        foreach (KeyValuePair<RaftLogAction, List<RaftLog>> keyValue in plan)
            keyValue.Value.Clear();

        foreach (RaftLog log in orderedLogs)
        {
            switch (log.Type)
            {
                case RaftLogType.Proposed: /* when log.Id >= proposeIndex: */
                {
                    // A locally RESOLVED id must never be written as Proposed again. Resolution
                    // (commit or rollback) is terminal; the only sender of a Proposed copy for a
                    // resolved id is a stale duplicate — a deposed leader's in-flight broadcast or
                    // a proposal retry that raced its own commit. Writing it would regress the
                    // on-disk row from Committed back to Proposed while the in-memory frontier
                    // (which never re-reads rows) stays past it — and the write pipeline's
                    // post-append TruncateProposedLogsAfter then silently DELETES the regressed
                    // row, leaving a permanent hole below the advertised frontier: the follower
                    // reports itself caught up, the leader never backfills, and the apply drain
                    // blocks on the absent row forever (the Jepsen frozen-replica residue).
                    // Checks both the contiguous frontier and the resolved-above-gap buffer, so a
                    // resolved-but-buffered id is protected too.
                    if (log.Id < commitIndex || pendingResolved.Contains(log.Id))
                    {
                        LogStaleProposedSkipped(log.Id);
                        break;
                    }

                    if (plan.TryGetValue(RaftLogAction.Propose, out List<RaftLog> proposeActions))
                        proposeActions.Add(log);
                    else
                        plan.Add(RaftLogAction.Propose, [log]);

                    logger.LogDebugProposedLogs(manager.LocalEndpoint, partition.PartitionId, log.Id);

                    // MONOTONIC, never a plain assignment: proposeIndex is the id ALLOCATOR the
                    // node stamps client writes from when it is (or becomes) leader. A low-id
                    // Proposed row — an unresolved band from an earlier term, a stale duplicate
                    // that predates the resolved-id guard — must never drag it backwards: a
                    // regressed allocator makes a later leader reissue indices that are already
                    // durably occupied elsewhere, committing two different values at one index
                    // (the Jepsen Log Matching violation, run 31805148040 p2/211..218). Every
                    // sibling frontier in this file is monotonic; this was the one that was not.
                    if (log.Id + 1 > proposeIndex)
                        proposeIndex = log.Id + 1;
                }
                break;

                case RaftLogType.RolledBack: /* when log.Id >= proposeIndex: */
                {
                    if (plan.TryGetValue(RaftLogAction.Rollback, out List<RaftLog> rollbackActions))
                        rollbackActions.Add(log);
                    else
                        plan.Add(RaftLogAction.Rollback, [log]);

                    logger.LogDebugRolledbackLog(manager.LocalEndpoint, partition.PartitionId, log.Id);

                    resolvedThisBatch.Add(log.Id);
                }
                break;    

                case RaftLogType.Committed: /* when log.Id >= commitIndex: */
                {
                    if (plan.TryGetValue(RaftLogAction.Commit, out List<RaftLog> commitActions))
                        commitActions.Add(log);
                    else
                        plan.Add(RaftLogAction.Commit, [log]);
                
                    logger.LogDebugCommittedLogs(manager.LocalEndpoint, partition.PartitionId, log.Id);

                    resolvedThisBatch.Add(log.Id);

                    if (!IsHeld(log.Id))
                        requiresSync = true;
                }
                break;    

                case RaftLogType.ProposedCheckpoint: /* when log.Id >= proposeIndex: */
                {
                    // Same resolved-id guard as the Proposed case above: a resolved checkpoint id
                    // must never regress to ProposedCheckpoint on disk.
                    if (log.Id < commitIndex || pendingResolved.Contains(log.Id))
                    {
                        LogStaleProposedSkipped(log.Id);
                        break;
                    }

                    if (plan.TryGetValue(RaftLogAction.Propose, out List<RaftLog> proposeActions))
                        proposeActions.Add(log);
                    else
                        plan.Add(RaftLogAction.Propose, [log]);

                    logger.LogDebugProposedCheckpointLog(manager.LocalEndpoint, partition.PartitionId, log.Id);

                    // Monotonic for the same reason as the Proposed arm above.
                    if (log.Id + 1 > proposeIndex)
                        proposeIndex = log.Id + 1;
                } 
                break;

                case RaftLogType.RolledBackCheckpoint: /* when log.Id >= commitIndex: */
                {
                    if (plan.TryGetValue(RaftLogAction.Rollback, out List<RaftLog> rollbackActions))
                        rollbackActions.Add(log);
                    else
                        plan.Add(RaftLogAction.Rollback, [log]);

                    logger.LogDebugRolledBackCheckpointLog(manager.LocalEndpoint, partition.PartitionId, log.Id);

                    resolvedThisBatch.Add(log.Id);
                } 
                break;

                case RaftLogType.CommittedCheckpoint: /* when log.Id >= commitIndex:*/
                {
                    if (plan.TryGetValue(RaftLogAction.Commit, out List<RaftLog> commitActions))
                        commitActions.Add(log);
                    else
                        plan.Add(RaftLogAction.Commit, [log]);

                    logger.LogDebugCommittedCheckpointLog(manager.LocalEndpoint, partition.PartitionId, log.Id);

                    resolvedThisBatch.Add(log.Id);

                    // Never a lazy marker today (the scheduler syncs every checkpoint row), flagged
                    // anyway so the rule does not depend on that detail.
                    if (!IsHeld(log.Id))
                        requiresSync = true;
                } 
                break;

                default:
                    break;
            }
        }

        List<RaftLog> logsToWrite = new(orderedLogs.Count);

        // Track the maximum id while flattening the plan groups so we avoid a second
        // LINQ Max() pass over logsToWrite. The max over the concatenated groups equals
        // the max over logsToWrite, so logIndex is identical to the previous code.
        long maxLogId = -1;

        // Maximum entry timestamp in this batch, for the durable HLC high-water mark: a follower's
        // entries carry the LEADER's timestamps, and they must be covered by this node's floor too.
        long maxBatchTimeL = 0;

        // EXPLICIT flatten order — proposes first, resolutions last. The physical write applies
        // the flattened list in order and the last put for a key wins, so when one batch carries
        // both a (stale duplicate) Proposed copy and the resolution of the same id, the resolved
        // row must be what lands. Iterating `plan` directly made the order an accident of which
        // action key was inserted first in this instance's lifetime (keys are never removed from
        // the reused dictionary) — a partition whose first-ever batch was a commit marker would
        // flatten Commit before Propose forever, letting a same-batch duplicate leave the row
        // Proposed, where the post-append truncation can silently delete it.
        foreach (RaftLogAction action in PlanFlattenOrder)
        {
            if (!plan.TryGetValue(action, out List<RaftLog> group))
                continue;

            for (int i = 0; i < group.Count; i++)
            {
                RaftLog log = group[i];
                logsToWrite.Add(log);
                if (log.Id > maxLogId)
                    maxLogId = log.Id;
                if (log.Time.L > maxBatchTimeL)
                    maxBatchTimeL = log.Time.L;
            }
        }

        if (logsToWrite.Count == 0)
            return null;

        // Accepted-id floor for the scheduler's proposed-tail truncation: everything at or below
        // the contiguous presence frontier, everything ever buffered over a gap, and this batch
        // itself has been accepted by this process — a commit-marker re-ship or a late proposal
        // retry whose own max id sits BELOW these rows must not delete them (they may already back
        // quorum acks; the frontiers certifying them are never re-read from disk). Computed on the
        // partition's serialized executor path, the single writer of the presence fields.
        long acceptedFloor = Math.Max(presentIndex - 1, Math.Max(pendingPresentHighWater, maxLogId));

        WALWriteOperation operation = new(
            onComplete,
            Interlocked.Increment(ref walOperationSequence),
            WALWriteOperationType.FollowerAppend,
            (partition.PartitionId, logsToWrite),
            timestamp,
            endpoint,
            term,
            logIndex: maxLogId,
            truncateFloor: acceptedFloor,
            requiresSync: requiresSync,
            acknowledgedPresence: ProjectPresenceAfter(logsToWrite)
        );

        try
        {
            manager.WalScheduler.Enqueue(operation);
        }
        catch
        {
            proposeIndex = savedProposeIndex;
            throw;
        }

        // Enqueue succeeded. Before the commit frontier moves over this batch, hold the published
        // index below the lowest id the batch writes that was not resolved before it: the row the
        // disk holds there may be another term's entry until this write lands (see the field
        // comment on publishHolds). Read before AdvanceCommitFrontier, which changes the answer.
        long lowestUnresolved = long.MaxValue;
        foreach (RaftLog log in logsToWrite)
        {
            if (log.Id < lowestUnresolved && log.Id >= commitIndex && !pendingResolved.Contains(log.Id))
                lowestUnresolved = log.Id;
        }

        if (lowestUnresolved != long.MaxValue)
            AddPublishHold(operation.OperationId, lowestUnresolved);

        // Advance the commit frontier over this batch's resolved ids. Ascending
        // order (orderedLogs is sorted) keeps the drain cheap; AdvanceCommitFrontier still buffers
        // any id that sits above an unfilled gap so the frontier never overshoots a hole.
        foreach (long id in resolvedThisBatch)
            AdvanceCommitFrontier(id);

        // Every written entry (any type) is now durably present; the presence frontier likewise
        // buffers over any gap, so a lone high entry from the unanchored live-propose broadcast
        // never inflates this node's advertised log freshness.
        foreach (RaftLog log in logsToWrite)
            AdvancePresenceFrontier(log.Id, log.Term);

        RecordHlcHighWater(maxBatchTimeL);

        // Follower-side durable phase. Followers fsync on the propose quorum's critical
        // path, so this phase's latency is measured symmetrically with the leader's.
        WalPhaseInstrumentation.RecordEnqueued(WALWriteOperationType.FollowerAppend);

        TraceFrontiers(WalTraceEventKind.Frontiers);

        return operation;
    }

    public Task<(RaftOperationStatus, long)> ProposeOrCommit(List<RaftLog>? logs)
    {
        WALWriteOperation? operation = EnqueueProposeOrCommit(logs);
        return Task.FromResult(operation is null
            ? (RaftOperationStatus.Success, Math.Max(proposeIndex, commitIndex))
            : (RaftOperationStatus.Pending, operation.LogIndex));
    }

    /// <summary>
    /// Retrieves a range of log entries from the Write-Ahead Log (WAL) starting from the specified log index.
    /// </summary>
    /// <param name="startLogIndex">
    /// The index of the first log entry to be retrieved. Only log entries from this index onward will be returned.
    /// </param>
    /// <returns>
    /// A task that represents the asynchronous operation. The task result contains a list of <see cref="RaftLog"/> objects
    /// corresponding to the logs retrieved from the specified range.
    /// </returns>
    /// <exception cref="RaftException">
    /// Thrown if the thread pool is not started or disposed while attempting to retrieve logs asynchronously.
    /// </exception>
    public async Task<List<RaftLog>> GetRange(long startLogIndex)
    {
        return await manager.ReadScheduler.EnqueueTask(
            partition.PartitionId,
            (walAdapter, partition.PartitionId, startLogIndex),
            static s => s.walAdapter.ReadLogsRange(s.PartitionId, s.startLogIndex)
        ).ConfigureAwait(false);
    }

    /// <summary>
    /// Returns the term of the single entry at <paramref name="logIndex"/>, or <c>-1</c> if
    /// no entry with that id exists.  All entry types (Proposed, Committed, etc.) are included
    /// so a Log Matching Property check is correct even when the anchor entry is uncommitted.
    /// </summary>
    public async ValueTask<long> GetAnyTermAtAsync(long logIndex)
    {
        // Scalar term lookup: the backend reads a single term (point key/row) instead of
        // materializing a full RaftLog and its payload just to discard everything but Term.
        return await manager.ReadScheduler.EnqueueTask(
            partition.PartitionId,
            (walAdapter, partition.PartitionId, logIndex),
            static s => s.walAdapter.GetTermAt(s.PartitionId, s.logIndex)
        ).ConfigureAwait(false);
    }

    /// <summary>
    /// Reads up to <paramref name="maxEntries"/> committed log entries with id ≥
    /// <paramref name="startLogIndex"/>, sorted ascending. The bound is pushed to the storage
    /// engine so that a follower far behind the leader does not cause a full tail scan.
    /// Uncommitted (proposed/rolled-back) entries within the returned batch are filtered out.
    ///
    /// <para><b>Compaction floor handling:</b> if the leader has already compacted past
    /// <paramref name="startLogIndex"/>, the requested prefix no longer exists, so this method
    /// returns an empty list rather than a batch that would advance the follower over a gap.
    /// The leader never ships a non-contiguous range — log-shipping always starts at the
    /// follower's <c>lastCommitIndexes + 1</c>, which keeps the follower's log contiguous by
    /// construction (the follower append path does not itself enforce a prev-entry match).
    /// On the empty result, <c>SendHeartbeat</c> initiates a snapshot transfer to the follower
    /// (when a state-machine transfer is registered and a checkpoint exists); the follower then
    /// resumes normal log shipping from the snapshot index.</para>
    /// </summary>
    public async ValueTask<List<RaftLog>> GetRangeAsync(long startLogIndex, int maxEntries)
    {
        List<RaftLog> all = await manager.ReadScheduler.EnqueueTask(
            partition.PartitionId,
            (walAdapter, partition.PartitionId, startLogIndex, maxEntries),
            static s => s.walAdapter.ReadLogsRange(s.PartitionId, s.startLogIndex, s.maxEntries)
        ).ConfigureAwait(false);

        // Filter out any uncommitted entries (proposed/rolled-back) within the bounded batch.
        // The storage layer already capped the row count, so no further size check is needed.
        // `all` is a fresh list uniquely owned by this call (every backend's ReadLogsRange
        // materializes a new list, and the RaftLog references it holds are not mutated here), so
        // compact the committed entries in place with a write index and trim the tail — this
        // returns the same list and backing array instead of allocating a second List<RaftLog>.
        int write = 0;
        for (int read = 0; read < all.Count; read++)
        {
            RaftLog log = all[read];
            if (log.Type != RaftLogType.Committed && log.Type != RaftLogType.CommittedCheckpoint)
                continue;
            if (write != read)
                all[write] = log;
            write++;
        }
        if (write < all.Count)
            all.RemoveRange(write, all.Count - write);
        return all;
    }

    /// <summary>
    /// Reads up to <paramref name="maxEntries"/> log entries of ANY type (Proposed,
    /// Committed, RolledBack, etc.) with id ≥ <paramref name="startLogIndex"/>.
    /// Unlike <see cref="GetRangeAsync"/>, Proposed/RolledBack entries are not filtered out.
    /// </summary>
    public async ValueTask<List<RaftLog>> GetRangeAllTypesAsync(long startLogIndex, int maxEntries)
    {
        return await manager.ReadScheduler.EnqueueTask(
            partition.PartitionId,
            (walAdapter, partition.PartitionId, startLogIndex, maxEntries),
            static s => s.walAdapter.ReadLogsRange(s.PartitionId, s.startLogIndex, s.maxEntries)
        ).ConfigureAwait(false);
    }

    /// <summary>
    /// Byte-budgeted variant of <see cref="GetRangeAllTypesAsync(long, int)"/>: the storage engine
    /// also stops once adding the next entry would exceed <paramref name="maxBytes"/> of payload,
    /// while always returning at least one entry when one exists. Bounds the materialized
    /// allocation of the leader-backfill read, which an entry count alone does not.
    /// </summary>
    public async ValueTask<List<RaftLog>> GetRangeAllTypesAsync(long startLogIndex, int maxEntries, long maxBytes)
    {
        return await manager.ReadScheduler.EnqueueTask(
            partition.PartitionId,
            (walAdapter, partition.PartitionId, startLogIndex, maxEntries, maxBytes),
            static s => s.walAdapter.ReadLogsRange(s.PartitionId, s.startLogIndex, s.maxEntries, s.maxBytes)
        ).ConfigureAwait(false);
    }

    /// <summary>
    /// Starts log compaction for this partition if no pass is already running.
    /// Returns immediately without waiting for the pass to finish.
    /// <para>
    /// The overlap skip is logged at Trace: it is a silent return that fires often under load, and
    /// "the trigger fired but no pass ran" is otherwise indistinguishable from "the trigger never
    /// fired" when diagnosing a WAL that is not shrinking.
    /// </para>
    /// </summary>
    public void Compact()
    {
        if (Interlocked.CompareExchange(ref compactionInFlight, 1, 0) != 0)
        {
            logger.LogTraceCompactionAlreadyInFlight(manager.LocalEndpoint, partition.PartitionId);
            return;
        }

        compactionPassTask = RunCompactionPassAsync();
    }

    /// <summary>
    /// Waits for the in-flight compaction pass to complete. For tests only.
    /// </summary>
    internal Task WaitForCompactionIdleAsync() => compactionPassTask ?? Task.CompletedTask;

    /// <summary>
    /// Number of compaction passes that actually started. For tests only.
    /// </summary>
    internal int CompactionPassCount => Volatile.Read(ref compactionPassCount);

    /// <summary>
    /// Number of invoked passes that got past both retention gates and reached
    /// <c>CompactLogsOlderThan</c>. The difference against <see cref="CompactionPassCount"/> is the
    /// invoked-vs-effective gap that makes a stalled checkpoint visible. For tests only; the same
    /// split is published as the <c>raft.wal.compaction_passes_total</c> metric.
    /// </summary>
    internal int EffectiveCompactionPassCount => Volatile.Read(ref effectiveCompactionPassCount);

    /// <summary>
    /// Sets the minimum WAL index that compaction must not truncate below, regardless of the
    /// checkpoint position. Used by point-in-time recovery consumers to protect a retained tail.
    /// <para>
    /// This setter is synchronous and thread-safe via a volatile write; after it returns the next
    /// compaction pass observes the new value without any scheduling round-trip.
    /// </para>
    /// <para>
    /// Values &lt;= 0 are normalized to <see cref="long.MaxValue"/> (no protection). This prevents
    /// a caller that has not yet computed its protected index (e.g. first tick, empty PITR window)
    /// from accidentally disabling compaction by passing 0.
    /// </para>
    /// <para>
    /// The floor is in-memory and resets to <see cref="long.MaxValue"/> on process restart.
    /// Consumers must re-assert it after every node start before relying on PITR for that node.
    /// </para>
    /// </summary>
    public void SetMinRetainIndex(long index) =>
        Volatile.Write(ref minRetainIndex, index <= 0 ? long.MaxValue : index);

    /// <summary>
    /// Acquires a composable retention hold: the WAL retains committed entries down to
    /// <paramref name="index"/> for this partition until the returned handle is disposed. Unlike
    /// <see cref="SetMinRetainIndex"/> (a single last-writer-wins floor), any number of holds may be
    /// active at once and the effective floor is the <b>minimum</b> across all of them, so
    /// independent consumers never clobber one another. <see cref="SetMinRetainIndex"/> remains an
    /// orthogonal floor composed in as the degenerate single-value case.
    /// <para>
    /// Semantics: N concurrent holds ⇒ floor = min(index over holds); disposing one recomputes the
    /// floor to the min of the rest; zero holds ⇒ no hold protection (<see cref="long.MaxValue"/>).
    /// An <paramref name="index"/> &lt;= 0 is normalized to <see cref="long.MaxValue"/> (a hold that
    /// contributes no protection), mirroring <see cref="SetMinRetainIndex"/>.
    /// </para>
    /// <para>
    /// Thread-safe and synchronous: the recomputed floor is published with a volatile write before
    /// the call returns, so the next compaction pass observes it with no scheduling round-trip.
    /// In-memory — resets on process restart; consumers must re-assert holds after every node start.
    /// </para>
    /// <para>
    /// <see cref="IDisposable.Dispose"/> on the returned handle is idempotent: it releases exactly
    /// one hold and repeated calls are no-ops.
    /// </para>
    /// </summary>
    public IDisposable AcquireRetentionHold(long index)
    {
        long normalized = index <= 0 ? long.MaxValue : index;

        long token;
        lock (holdsLock)
        {
            token = nextHoldToken++;
            retentionHolds[token] = normalized;
            RecomputeHoldFloorLocked();
        }

        return new RetentionHold(this, token);
    }

    /// <summary>
    /// Releases the hold identified by <paramref name="token"/> and republishes the hold floor.
    /// Idempotent — a token already removed (or never present) is ignored. Invoked only from
    /// <see cref="RetentionHold.Dispose"/>.
    /// </summary>
    private void ReleaseRetentionHold(long token)
    {
        lock (holdsLock)
        {
            if (retentionHolds.Remove(token))
                RecomputeHoldFloorLocked();
        }
    }

    /// <summary>
    /// Recomputes <see cref="holdFloor"/> as the minimum of the active holds (<see cref="long.MaxValue"/>
    /// when none) and publishes it with a volatile write. Caller must hold <see cref="holdsLock"/>.
    /// </summary>
    private void RecomputeHoldFloorLocked()
    {
        long min = long.MaxValue;
        foreach (long held in retentionHolds.Values)
        {
            if (held < min)
                min = held;
        }

        Volatile.Write(ref holdFloor, min);
    }

    /// <summary>Current retention floor. Diagnostics/tests only; <see cref="long.MaxValue"/> means unset.</summary>
    internal long MinRetainIndex => Volatile.Read(ref minRetainIndex);

    /// <summary>
    /// Live-replica retention floor as last published (before the budget clamp and the staleness
    /// check applied at compaction time). Diagnostics/tests only; <see cref="long.MaxValue"/> means
    /// no follower constrains retention.
    /// </summary>
    internal long LiveReplicaRetentionFloor => Volatile.Read(ref liveReplicaRetentionFloor);

    /// <summary>
    /// The live-replica retention budget as last published with the floor (see
    /// <see cref="SetLiveReplicaRetentionFloor(long, long)"/>), or 0 once the publication is older than the
    /// staleness window — the same window compaction applies, so a successor never inherits what a leader
    /// that stopped beating long ago was holding.
    /// </summary>
    internal long GetFreshLiveReplicaRetentionBudget()
    {
        long publishedTicks = Volatile.Read(ref liveReplicaFloorPublishedTicks);
        if (publishedTicks == 0
            || manager.Configuration.TickSource.GetTimestamp() - publishedTicks > liveReplicaFloorStalenessTicks)
            return 0;

        return Volatile.Read(ref liveReplicaRetentionBudget);
    }

    /// <summary>
    /// Effective retention floor actually applied by compaction (before composing with the
    /// checkpoint): the minimum of the legacy <see cref="SetMinRetainIndex"/> floor and the
    /// min-of-holds floor. <see cref="long.MaxValue"/> means no extra retention. Diagnostics/tests only.
    /// </summary>
    internal long EffectiveRetentionFloor => Math.Min(Volatile.Read(ref minRetainIndex), Volatile.Read(ref holdFloor));

    /// <summary>
    /// Handle returned by <see cref="AcquireRetentionHold"/>. Disposing releases exactly one hold;
    /// the <see cref="Interlocked.Exchange(ref int, int)"/> guard makes repeated disposal a no-op so
    /// a double-dispose can never release a later hold that happens to reuse bookkeeping.
    /// </summary>
    private sealed class RetentionHold : IDisposable
    {
        private readonly RaftWriteAhead owner;
        private readonly long token;
        private int disposed;

        public RetentionHold(RaftWriteAhead owner, long token)
        {
            this.owner = owner;
            this.token = token;
        }

        public void Dispose()
        {
            if (Interlocked.Exchange(ref disposed, 1) == 0)
                owner.ReleaseRetentionHold(token);
        }
    }

    /// <summary>
    /// Feeds one effective pass to <see cref="durabilityClampReporter"/> and logs whatever it asks
    /// for: one line when a clamp streak starts, at most one per report interval while it lasts
    /// (wording "blocked … may be stalled" only once the floor has stopped moving for a whole
    /// interval), and one when it clears.
    /// </summary>
    private void ReportDurabilityClamp(bool clamped, long durabilityFloor, long lastCheckpoint, int removedTotal)
    {
        Time.IMonotonicTickSource tickSource = manager.Configuration.TickSource;

        DurabilityClampReporter.Outcome outcome = durabilityClampReporter.Observe(
            clamped, durabilityFloor, tickSource.GetTimestamp());

        if (outcome.Kind == DurabilityClampReporter.Report.None)
            return;

        long durablyApplied = durabilityFloor == long.MaxValue ? -1 : durabilityFloor - 1;
        long lag = durabilityFloor == long.MaxValue ? 0 : Math.Max(0, lastCheckpoint - durabilityFloor);
        long streakSeconds = (long)tickSource.GetElapsedTime(0, outcome.StreakElapsedTicks).TotalSeconds;

        switch (outcome.Kind)
        {
            case DurabilityClampReporter.Report.StreakStarted:
                logger.LogWarnCompactionClampedByDurabilityFloor(
                    manager.LocalEndpoint,
                    partition.PartitionId,
                    durablyApplied,
                    lastCheckpoint,
                    lag,
                    (long)manager.Configuration.CompactionDurabilityClampReportInterval.TotalSeconds);
                break;

            case DurabilityClampReporter.Report.Stalled:
                logger.LogWarnCompactionBlockedByDurabilityFloor(
                    manager.LocalEndpoint,
                    partition.PartitionId,
                    durablyApplied,
                    lastCheckpoint,
                    lag,
                    (long)tickSource.GetElapsedTime(0, outcome.FloorUnchangedTicks).TotalSeconds,
                    outcome.ClampedPasses);
                break;

            case DurabilityClampReporter.Report.Reminder:
                logger.LogWarnCompactionStillClampedByDurabilityFloor(
                    manager.LocalEndpoint,
                    partition.PartitionId,
                    outcome.Stalled ? "blocked" : "clamped",
                    durablyApplied,
                    lastCheckpoint,
                    lag,
                    outcome.FloorAdvanceSinceLastReport,
                    outcome.PassesSinceLastReport,
                    outcome.ClampedPasses,
                    streakSeconds);
                break;

            case DurabilityClampReporter.Report.StreakEnded:
                logger.LogInfoCompactionDurabilityClampCleared(
                    manager.LocalEndpoint,
                    partition.PartitionId,
                    outcome.ClampedPasses,
                    streakSeconds,
                    durablyApplied,
                    lastCheckpoint,
                    removedTotal);
                break;
        }
    }

    /// <summary>
    /// Runs one compaction pass: resolves the truncation floor, then drains removable entries below
    /// it. Never throws — a failed pass is logged and the in-flight flag released.
    /// <para>
    /// The floor is <c>min(lastCheckpoint, minRetainIndex, holdFloor, durabilityFloor)</c>, so a
    /// pass can legitimately do nothing. Every such outcome is reported: the two gates log at Debug
    /// and count into <c>raft.wal.compaction_passes_total</c> under their own <c>outcome</c> tag,
    /// and the no-checkpoint gate additionally emits one Information line per stall. This is
    /// deliberate — both gates used to return above the first log statement, which made a WAL that
    /// never shrinks produce no evidence at any level, so "the trigger never fired", "nothing has
    /// checkpointed", and "a retention floor is holding" were indistinguishable in a post-mortem.
    /// </para>
    /// </summary>
    private async Task RunCompactionPassAsync()
    {
        Interlocked.Increment(ref compactionPassCount);

        try
        {
            long lastCheckpoint = await manager.ReadScheduler.EnqueueTask(partition.PartitionId, () =>
                walAdapter.GetLastCheckpoint(partition.PartitionId)
            ).ConfigureAwait(false);

            if (lastCheckpoint <= 0)
            {
                KommanderMetrics.RecordCompactionPass(partition.PartitionId, KommanderMetrics.CompactionOutcome.NoCheckpoint);
                logger.LogDebugCompactionSkippedNoCheckpoint(manager.LocalEndpoint, partition.PartitionId, lastCheckpoint);

                // One line per stall at Information: the Debug line above can fire on every commit,
                // but a deployment whose application never checkpoints needs exactly one visible
                // statement that compaction is gated on something other than CompactEveryOperations.
                if (Interlocked.Exchange(ref awaitingFirstCheckpointReported, 1) == 0)
                    logger.LogInfoCompactionAwaitingFirstCheckpoint(manager.LocalEndpoint, partition.PartitionId);

                return;
            }

            // A checkpoint exists again: rearm the one-shot so a later stall is reported rather
            // than swallowed by the flag set during an earlier one.
            Volatile.Write(ref awaitingFirstCheckpointReported, 0);

            // Application-durability floor: entries the application has not durably applied must
            // never be truncated, even below the checkpoint — restart replay needs them (see
            // LoadRestoreLogsAsync). CompactLogsOlderThan deletes strictly below its floor, so
            // durablyApplied + 1 fences exactly the unapplied suffix while still allowing the
            // durably-applied prefix (id <= durablyApplied) to be removed. Applies on leaders and
            // followers alike, including the startup window before the consumer's first flush tick
            // (the provider reads its persisted floor, so nothing needs re-asserting).
            long durabilityFloor = long.MaxValue;

            IApplicationDurabilityProvider? durabilityProvider = manager.Configuration.ApplicationDurabilityProvider;
            if (durabilityProvider is not null)
            {
                long durablyApplied = durabilityProvider.GetDurablyAppliedIndex(partition.PartitionId);
                if (durablyApplied >= 0)
                {
                    durabilityFloor = durablyApplied + 1;
                    KommanderMetrics.RecordDurabilityFloorLag(
                        partition.PartitionId,
                        Math.Max(0, lastCheckpoint - durabilityFloor));
                }
            }

            // Live-replica lag budget: while a live, acking follower's replicated position sits
            // below the checkpoint AND within the configured budget, hold the floor at that
            // position so ordinary backfill can still serve the follower. Compacting past a
            // responsive replica forces it into snapshot dependence, and a leader that does so on
            // its ordinary cadence re-creates the below-floor condition faster than any snapshot
            // rescue can repair it — the rescue then loops forever (the Caraxes
            // rescue loop). The budget bounds the retention: a follower more
            // than lagBudget entries behind is beyond what backfill catch-up can plausibly close
            // before the next pass and is left to the snapshot path, so a slow-forever replica
            // cannot grow the WAL without bound. The staleness window bounds trust in the
            // publisher: only an active leader keeps the value fresh.
            //
            // The budget is the leader's rate-scaled one (LiveReplicaRetentionBudget): the configured
            // count, raised to the entries committed within CompactionLiveReplicaLagWindow up to
            // CompactionLiveReplicaLagCap. A count alone shrank in time as the write rate rose, and a
            // 30-second kill at the round-cost write rate fell below it into a snapshot.
            long liveReplicaFloor = long.MaxValue;
            long countBudget = manager.Configuration.CompactionLiveReplicaLagBudget;
            if (countBudget > 0)
            {
                long publishedTicks = Volatile.Read(ref liveReplicaFloorPublishedTicks);
                long publishedFloor = Volatile.Read(ref liveReplicaRetentionFloor);
                long publishedBudget = Volatile.Read(ref liveReplicaRetentionBudget);
                if (publishedTicks != 0
                    && manager.Configuration.TickSource.GetTimestamp() - publishedTicks <= liveReplicaFloorStalenessTicks
                    && publishedFloor < lastCheckpoint)
                {
                    long lagBudget = LiveReplicaRetentionBudget.Compose(
                        countBudget, publishedBudget, manager.Configuration.CompactionLiveReplicaLagCap);
                    liveReplicaFloor = Math.Max(publishedFloor, lastCheckpoint - lagBudget);
                    KommanderMetrics.RecordCompactionHeldByLiveReplica(
                        partition.PartitionId, lastCheckpoint - liveReplicaFloor, lagBudget);
                }
            }

            // Compose the legacy single floor with the min-of-holds floor, the
            // application-durability floor, and the live-replica floor: compaction must retain
            // below whichever protected index is lowest across all consumers. The lattice computes
            // the effective floor and the name of the floor it came from from one comparison
            // chain, and asserts that the result is a lower bound on all five.
            long retainIndexFloor = Volatile.Read(ref minRetainIndex);
            long activeHoldFloor = Volatile.Read(ref holdFloor);

            CompactionFloorLattice floors = CompactionFloorLattice.Compose(
                lastCheckpoint,
                durabilityFloor,
                activeHoldFloor,
                retainIndexFloor,
                liveReplicaFloor,
                partition.PartitionId,
                manager.LocalEndpoint);

            long effectiveFloor = floors.Effective;

            if (effectiveFloor <= 0)
            {
                KommanderMetrics.RecordCompactionPass(partition.PartitionId, KommanderMetrics.CompactionOutcome.FloorNotPositive);

                if (logger.IsEnabled(LogLevel.Debug))
                    logger.LogDebugCompactionSkippedFloorNotPositive(
                        manager.LocalEndpoint,
                        partition.PartitionId,
                        effectiveFloor,
                        floors.Source,
                        lastCheckpoint,
                        retainIndexFloor,
                        activeHoldFloor,
                        durabilityFloor);

                return;
            }

            Interlocked.Increment(ref effectiveCompactionPassCount);
            KommanderMetrics.RecordCompactionPass(partition.PartitionId, KommanderMetrics.CompactionOutcome.Effective);

            logger.LogInfoCompactionStarted(manager.LocalEndpoint, partition.PartitionId, effectiveFloor);

            // Scheduled on ReadScheduler, not WalScheduler — compaction deletes must not
            // contend with the write path on the WAL scheduler.
            // All drain batches run inside a single WAL compaction call so durable backends
            // commit one transaction / db.Write per pass instead of one per batch.
            int removedTotal = await manager.ReadScheduler.EnqueueTask(partition.PartitionId, () =>
            {
                (RaftOperationStatus status, int removed) = walAdapter.CompactLogsOlderThan(
                    partition.PartitionId,
                    effectiveFloor,
                    compactNumberEntries,
                    maxEntriesPerCompaction);

                return status == RaftOperationStatus.Success ? removed : 0;
            }).ConfigureAwait(false);

            if (removedTotal > 0)
                TraceUnsupported("compaction");

            logger.LogInfoCompactionFinished(manager.LocalEndpoint, partition.PartitionId, removedTotal, effectiveFloor);

            // A clamped pass that removed nothing has fully drained the durably-applied prefix and
            // is now waiting on the application's flusher. The metric counts every such pass; the
            // log line is rate-limited per streak (see DurabilityClampReporter) because on a loaded
            // follower this is the steady state of a flusher that lags but keeps moving, and only
            // a floor that stops moving is the stall the Warning was written for.
            bool clamped = floors.IsClampedByDurabilityFloor && removedTotal == 0;
            if (clamped)
                KommanderMetrics.RecordCompactionBlockedByDurabilityFloor(partition.PartitionId);

            ReportDurabilityClamp(clamped, durabilityFloor, lastCheckpoint, removedTotal);
        }
        catch (Exception ex)
        {
            KommanderMetrics.RecordCompactionPass(partition.PartitionId, KommanderMetrics.CompactionOutcome.Failed);

            logger.LogError(
                ex,
                "[{Endpoint}/{Partition}] Compaction failed",
                manager.LocalEndpoint,
                partition.PartitionId);
        }
        finally
        {
            Interlocked.Exchange(ref compactionInFlight, 0);
        }
    }
}
