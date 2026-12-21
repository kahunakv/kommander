using Kommander.Data;
using Kommander.Scheduling;
using Kommander.System;
using Kommander.WAL.Data;
using Microsoft.Extensions.Logging;

namespace Kommander.Consensus;

/// <summary>
/// Delivery of committed log entries to the application consumer, and the ordering rules that make
/// that delivery exactly-once and gap-free.
///
/// <para><b>The invariant this type exists to hold.</b> The applied cursor may only advance over
/// entries that were actually delivered. Two situations threaten that. A WAL hole or a still-Proposed
/// entry inside a committed range means the next id is not deliverable yet — the drain STOPS rather
/// than advancing past it, deliberately trading a stall for a silent permanent hole. And with
/// pipelined proposals, quorum acks complete in network order, not log order, so a later batch can
/// commit while an earlier one is still in flight; delivering it immediately would advance the
/// cursor over the in-flight entry and the exactly-once guard would then suppress that entry's own
/// delivery forever. Such batches are parked and flushed in id order as the blocking proposals
/// resolve.</para>
///
/// <para>Both rules are fixed Jepsen findings (a Log Matching violation and a leader-only applied
/// hole). Do not "optimize" a stall into an advance.</para>
///
/// <para><b>Concurrency.</b> Invoked only on the partition executor thread; holds no locks by
/// design.</para>
/// </summary>
internal sealed class LogApplicator
{
    private readonly IRaftPartitionHost host;
    private readonly IRaftWalFacade wal;
    private readonly RaftPartitionCoreState coreState;
    private readonly ProposalRegistry proposals;
    private readonly ReadIndexCoordinator readIndex;
    private readonly ILogger<IRaft> logger;

    /// <summary>
    /// Test hook: while set, this node delivers nothing to the consumer and its apply cursor does
    /// not move. Written from the caller's thread and read on the executor turn, hence volatile.
    ///
    /// <para><b>Delivery and cursor are held together, deliberately.</b> Suppressing only the
    /// consumer callback while letting <see cref="RaftPartitionCoreState.LastAppliedIndex"/> advance
    /// would make this node advertise applied progress it never made — a read-index confirmation, a
    /// compaction fence or a backfill report derived from that cursor would then be a lie, and the
    /// test cell would prove nothing. Every path that could advance the cursor is gated with the
    /// delivery it belongs to.</para>
    ///
    /// <para>Replication, acks, the commit frontier and elections are untouched: the entries are
    /// committed and durable in this node's WAL, and only the consumer has not seen them.</para>
    ///
    /// <para><b>Who delivers on resume.</b> A follower reads the held entries back from the log.
    /// A leader keeps each batch it commits during the hold in <see cref="deferredLeaderApplies"/>
    /// (see <see cref="ApplyOrDeferLeaderBatchAsync"/>) and the resume flushes them, because a
    /// leader that commits at quorum has the entry committed before its commit marker is readable.
    /// A long hold on a leader therefore keeps the committed payloads in memory until the resume or
    /// a term change.</para>
    /// </summary>
    private volatile bool consumerAppliesHeld;

    /// <summary>
    /// Whether consumer delivery is currently held on this node. Read by the follower append path,
    /// which delivers entries inline rather than through this type.
    /// </summary>
    public bool ConsumerAppliesHeld => consumerAppliesHeld;

    /// <summary>
    /// Holds or resumes consumer delivery. Resuming does not itself drain — the caller runs the
    /// drain on the executor turn so the accumulated entries are delivered in log id order. Held in
    /// production by a follower waiting to be re-seeded (see <see cref="IRaft.RequestReseedAsync"/>):
    /// its apply cursor must not move past the checkpoint the leader takes for it, or the install
    /// would be refused as an import below the cursor.
    /// </summary>
    public void SetConsumerAppliesHeld(bool held) => consumerAppliesHeld = held;

    /// <summary>The test hooks' name for <see cref="SetConsumerAppliesHeld"/>.</summary>
    public void SetConsumerAppliesHeldForTesting(bool held) => SetConsumerAppliesHeld(held);

    public LogApplicator(
        IRaftPartitionHost host,
        IRaftWalFacade wal,
        RaftPartitionCoreState coreState,
        ProposalRegistry proposals,
        ReadIndexCoordinator readIndex,
        ILogger<IRaft> logger)
    {
        this.host = host;
        this.wal = wal;
        this.coreState = coreState;
        this.proposals = proposals;
        this.readIndex = readIndex;
        this.logger = logger;
    }

    /// <summary>
    /// Delivers every committed WAL entry from <c>LastAppliedIndex + 1</c> through
    /// <paramref name="upToIndex"/> (inclusive) to the consumer via
    /// <see cref="ApplyLogToConsumerAsync"/>.  Reads the WAL in bounded batches to
    /// avoid loading the full tail into memory.
    ///
    /// <para>Reads ALL entry types so that resolved-but-not-committed entries (rolled back)
    /// advance the cursor instead of reading as gaps — a committed-only read made every
    /// rolled-back id in the range look absent and withheld the drain forever behind it.
    /// Only <c>Committed</c> entries are delivered (<see cref="ApplyLogToConsumerAsync"/>
    /// filters); checkpoints and rolled-back entries just advance the cursor.</para>
    ///
    /// <para>Returns <see langword="false"/> when the drain could not reach
    /// <paramref name="upToIndex"/>: an id absent above the snapshot floor, an unresolved
    /// (<c>Proposed</c>) entry inside the resolved range (its commit marker not yet visible), or
    /// a missing tail. On the follower path this is routine — reads race the write queue and the
    /// leader's re-ship/backfill retries the drain — but at promotion (after the WAL write queue
    /// is fenced) it means the projection genuinely cannot cover the frontier and the caller must
    /// not serve. A no-op returning <see langword="true"/> when <see cref="RaftPartitionCoreState.LastAppliedIndex"/>
    /// already covers <paramref name="upToIndex"/>.</para>
    ///
    /// <para><paramref name="trustReadableBound"/> must be <see langword="false"/> for a caller that
    /// retries the drain inside ONE executor operation (the promotion). The bound that lets a drain
    /// answer "not covered" without reading (<see cref="IRaftWalFacade.GetReadableResolvedHighWater"/>)
    /// moves only when a WAL completion is routed, and routing a completion is an executor operation
    /// queued behind that caller: the bound cannot move while the caller waits on it. A promotion that
    /// trusted it waited out its whole barrier timeout for a commit marker that was already readable,
    /// whenever the marker's completion was still queued when the election was won — a leadership
    /// transfer issued right after a write — and was then refused, with the partition executor held
    /// for the full timeout. Such a caller reads the log on every attempt instead: the rows become
    /// readable when the write scheduler lands them, which needs no executor turn.</para>
    ///
    /// <para><b>Floor before range.</b> An absent id is accepted as compacted only on a checkpoint
    /// floor read BEFORE the range read that found it absent (see <see cref="FloorCertifiesGap"/>).
    /// The backends write a batch's rows and the floor it raises in one atomic step, so a floor read
    /// first covers only ids that a later range read sees, unless compaction removed them. A floor
    /// read after the range read can cover rows the range read missed: a backfill batch that closes
    /// a gap under a checkpoint row lands between the two reads, raises the floor over the gap, and
    /// the drain would advance the cursor over entries it never delivered. So a gap that only a
    /// later floor read covers is read again under that floor.</para>
    /// </summary>
    public async Task<bool> DrainCommittedAppliesAsync(long upToIndex, bool skipGaps = false, bool trustReadableBound = true)
    {
        if (upToIndex < 0 || coreState.LastAppliedIndex >= upToIndex)
            return true;

        // Applies held (test hook): nothing is delivered and the cursor does not move, so the range
        // is genuinely not covered. Reporting false is the honest answer and is exactly what a
        // withheld drain already reports; the caller's retry delivers everything once applies resume.
        if (consumerAppliesHeld)
            return false;

        const int BatchSize = 512;
        long from = coreState.LastAppliedIndex + 1;

        // Nothing readable can deliver the next id: no resolved row at or above it has been written
        // in this process, and none was on disk at restore (IRaftWalFacade.GetReadableResolvedHighWater).
        // The read below would find it Proposed or absent and withhold, which is the answer given here
        // without reading. This is the steady state under pipelined writes: the protocol commit
        // frontier advances when a commit is queued, so after a follower's completion delivers its own
        // batch the frontier already covers commits still in the write queue, and every completion paid
        // a 512-row WAL read for nothing — about nine rows read per row committed on a busy follower,
        // and half of the cluster's allocation. skipGaps keeps the read: it advances over Proposed rows.
        // So does a caller that holds the executor across its retries: the bound is raised by routed
        // completions, which cannot run until that caller returns.
        if (trustReadableBound && !skipGaps && from > wal.GetReadableResolvedHighWater())
            return false;

        // The highest checkpoint floor read before the latest range read, or -1 when none was read.
        // Only this value may classify an id the range read found absent (see the summary).
        long floorBeforeRead = -1;

        while (true)
        {
            while (from <= upToIndex)
            {
                // No more rows than the range holds: a short range (the follower apply lane's bounded turn,
                // a tick retry one batch behind) read 512 rows to deliver a few. Rows past the target are
                // only ever used to stop, so reading fewer changes no decision below.
                int readCount = (int)Math.Min(BatchSize, upToIndex - from + 1);
                List<RaftLog> batch = await wal.GetRangeAllTypesAsync(from, readCount).ConfigureAwait(false);
                if (batch.Count == 0)
                    break;

                bool readAgain = false;

                foreach (RaftLog log in batch)
                {
                    // A row past the target does NOT prove the range below it is covered: with the
                    // expected next id still queued in the WAL write scheduler (invisible to this
                    // backend read), the first visible row can sit above the target — returning
                    // "covered" here skipped the classification below and reported success over an
                    // undelivered range. Stop and let the exit checks classify the remainder (gap →
                    // withhold and retry; covered → true).
                    if (log.Id > upToIndex)
                    {
                        from = upToIndex + 1;           // terminate the outer loop; exit checks decide
                        break;
                    }
                    if (log.Id <= coreState.LastAppliedIndex)
                        continue;                       // already applied (defensive; the read starts at 'from')
                    if (log.Id != coreState.LastAppliedIndex + 1 && !skipGaps)
                    {
                        // The expected next id (coreState.LastAppliedIndex+1) is absent from the range. Classify by
                        // the snapshot floor rather than by "does an entry exist" — the in-memory commit frontier
                        // (upToIndex) can transiently lead the durable WAL (a write still queued in the WAL
                        // scheduler, or an entry that hole-repair truncated after the frontier overshot it), so an
                        // absent id is ambiguous on its own:
                        //   * expected ABOVE the floor → a real gap (unapplied write lag OR a truncated hole). Both
                        //     are re-shipped by the leader's backfill, so WITHHOLD and let a later drain deliver the
                        //     id and the tail in order. Delivering past it would skip it permanently.
                        //   * expected AT/BELOW the floor, or the -1/0 pre-restore sentinel (below the first log id):
                        //     the id was compacted by a snapshot or never existed. Not a gap — ACCEPT this entry as
                        //     the next contiguous delivery (the cursor advances to it below). The certificate ends
                        //     AT the floor: accepting an entry above floor+1 would advance the cursor across the
                        //     uncertified absent range (floor, entry) and permanently skip committed entries that
                        //     backfill delivers later — so that shape withholds too.
                        // With skipGaps (a sole voter proceeding past an unrecoverable gap), every present
                        // entry is delivered regardless of holes.
                        long expected = coreState.LastAppliedIndex + 1;
                        if (!FloorCertifiesGap(expected, log.Id, floorBeforeRead))
                        {
                            long floor = await wal.GetLastCheckpointAsync().ConfigureAwait(false);
                            if (!FloorCertifiesGap(expected, log.Id, floor))
                                return false;

                            // This floor was read after the range read, so the batch that raised it can hold
                            // the rows the range read missed. Read the range again under it. The floor read now
                            // precedes every later range read in this call. Each read again needs a higher
                            // floor than the last one, so the reads end.
                            floorBeforeRead = floor;
                            readAgain = true;
                            break;
                        }
                    }

                    // An unresolved entry inside the resolved range: its commit (or rollback) marker has
                    // not landed in the backend yet. Withhold — delivering past it would skip it, and
                    // advancing the cursor over it would mark it applied without delivery. With skipGaps
                    // the marker is unrecoverable (no peer will re-commit it for a sole voter mid-tenure);
                    // the entry stays undelivered but the cursor moves on.
                    if (log.Type is RaftLogType.Proposed or RaftLogType.ProposedCheckpoint)
                    {
                        if (!skipGaps)
                            return false;

                        if (log.Id > coreState.LastAppliedIndex)
                            coreState.LastAppliedIndex = log.Id;
                        continue;
                    }

                    await ApplyLogToConsumerAsync(log).ConfigureAwait(false);
                }

                long next = coreState.LastAppliedIndex + 1;
                if (readAgain)
                {
                    from = next;
                    continue;
                }

                if (next <= from)   // guard: coreState.LastAppliedIndex did not advance past 'from' — would loop forever
                    break;
                from = next;
            }

            // The loop can exit with the range uncovered (an empty batch: the tail of the range is
            // absent). A missing tail above the floor is a gap exactly like an interior hole — and a
            // "covered" verdict may only rest on the floor's certificate up to the floor itself, so a
            // target past the floor with an absent tail is a gap too.
            if (coreState.LastAppliedIndex >= upToIndex || skipGaps)
                return true;

            long tailExpected = coreState.LastAppliedIndex + 1;
            if (FloorCertifiesTail(tailExpected, upToIndex, floorBeforeRead))
                return true;

            long tailFloor = await wal.GetLastCheckpointAsync().ConfigureAwait(false);
            if (!FloorCertifiesTail(tailExpected, upToIndex, tailFloor))
                return false;

            // Same hazard as an interior gap: the tail rows and the floor that covers them can land
            // between the last range read and this floor read. Read the tail again under this floor.
            floorBeforeRead = tailFloor;
            from = tailExpected;
        }
    }

    /// <summary>
    /// Whether the checkpoint floor <paramref name="floor"/> certifies that the absent ids from
    /// <paramref name="expected"/> up to the present id <paramref name="present"/> (exclusive) were
    /// compacted, so the drain may accept <paramref name="present"/> as the next entry. An
    /// <paramref name="expected"/> at or below 0 is the pre-restore sentinel below the first log id,
    /// which no floor needs to certify. The certificate ends at the floor: a present id above
    /// <c>floor + 1</c> sits past an uncertified absent range.
    ///
    /// <para>Sound only for a floor read before the range read that found the ids absent (see the
    /// summary of <see cref="DrainCommittedAppliesAsync"/>).</para>
    /// </summary>
    private static bool FloorCertifiesGap(long expected, long present, long floor) =>
        expected <= 0 || (expected <= floor && present <= floor + 1);

    /// <summary>
    /// Whether the checkpoint floor <paramref name="floor"/> certifies that every absent id from
    /// <paramref name="expected"/> through <paramref name="upToIndex"/> was compacted, so a drain whose
    /// range tail is absent still covers its target. Same sentinel and same read-order condition as
    /// <see cref="FloorCertifiesGap"/>.
    /// </summary>
    private static bool FloorCertifiesTail(long expected, long upToIndex, long floor) =>
        expected <= 0 || (expected <= floor && upToIndex <= floor);

    /// <summary>
    /// Releases the read-index and local-application waiters the applied cursor now covers. For a
    /// path that advances the cursor itself rather than through <see cref="ApplyLogToConsumerAsync"/>
    /// (the follower's inline fast path).
    /// </summary>
    public void CompleteApplyWaiters() => readIndex.CompleteApplyWaiters();

    /// <summary>
    /// Delivers a single committed WAL entry to the consumer state machine and
    /// advances <see cref="RaftPartitionCoreState.LastAppliedIndex"/>.
    ///
    /// <para>Skips entries whose <see cref="RaftLog.Type"/> is not
    /// <see cref="RaftLogType.Committed"/> (e.g. <c>CommittedCheckpoint</c>), but
    /// still advances the cursor so they are not re-read on subsequent drain calls.</para>
    /// </summary>
    public async Task ApplyLogToConsumerAsync(RaftLog log)
    {
        // Applies held: deliver nothing and leave the cursor where it is, so this node advertises no
        // progress it did not make. The entry stays pending only if something keeps it for the
        // resume: a follower reads it back from the log (its tick retries the drain), and a leader
        // parks the batch before it gets here (ApplyOrDeferLeaderBatchAsync), because its resume
        // can run before the entry's commit marker is readable.
        if (consumerAppliesHeld)
            return;

        // Deliver each committed index to the consumer at most once. The cursor still advances below for
        // any id past the frontier (including CommittedCheckpoint entries, which are not delivered), but a
        // re-delivery of an already-applied index — which the follower path can see because the leader
        // re-sends committed entries (commit broadcast + backfill/idle re-ship) — must not reach the
        // consumer twice. See CompleteFollowerAppend for the primary site this guards.
        // Promotion-barrier no-ops are consensus-internal: never delivered, cursor still advances.
        if (log.Type == RaftLogType.Committed && log.Id > coreState.LastAppliedIndex
            && log.LogType != RaftSystemConfig.LeadershipBarrierLogType)
        {
            try
            {
                bool ok;
                if (host.PartitionId == RaftSystemConfig.SystemPartition && log.LogType == RaftSystemConfig.RaftLogType)
                    ok = await host.InvokeSystemReplicationReceived(host.PartitionId, log).ConfigureAwait(false);
                else
                    ok = await host.InvokeReplicationReceived(host.PartitionId, log).ConfigureAwait(false);

                if (!ok)
                    host.InvokeReplicationError(host.PartitionId, log);
            }
            catch (Exception ex)
            {
                // A throwing consumer bypasses the false-return InvokeReplicationError path;
                // catch here to ensure the error is always reported and the drain continues.
                logger.LogError("[{LocalEndpoint}/{PartitionId}/{State}] Consumer threw during apply of log {LogId}: {Message}\n{Stacktrace}",
                    host.LocalEndpoint, host.PartitionId, coreState.NodeState, log.Id, ex.Message, ex.StackTrace);
                host.InvokeReplicationError(host.PartitionId, log);
            }
        }

        if (log.Id > coreState.LastAppliedIndex)
            coreState.LastAppliedIndex = log.Id;

        readIndex.CompleteApplyWaiters();
    }

    /// <summary>
    /// Applies inherited Proposed entries from a prior term in the gap
    /// [<paramref name="from"/>, <paramref name="upToIndex"/>] to the consumer state
    /// machine.  Called at the head of <see cref="CompleteLeaderCommit"/> to deliver
    /// entries that are committed by quorum (the new leader won election with this log)
    /// but have no local proposal waiter and were never touched by
    /// <see cref="CompleteFollowerAppend"/>.
    ///
    /// <para>Only entries from a strictly older term (<see cref="RaftLog.Term"/> &lt;
    /// <c>CurrentTerm</c>) are delivered; current-term Proposed entries are in-flight
    /// writes that have not yet reached quorum and must not be applied prematurely.</para>
    ///
    /// <para>Reads the WAL via <see cref="IRaftWalFacade.GetRangeAllTypesAsync"/> so that
    /// Proposed entries (whose lazy-commit markers may be absent after a crash on the
    /// single-fsync fast path) are visible.</para>
    ///
    /// <para><b>Delivery contract:</b> consumers only ever observe entries with
    /// <see cref="RaftLogType.Committed"/>. An inherited prior-term entry whose WAL record still
    /// reads Proposed is delivered as a normalized <b>copy</b> with the type rewritten to
    /// Committed: delivering the raw WAL instance leaks internal commit bookkeeping and makes the
    /// applied metadata differ from nodes that received the same entry through the commit
    /// broadcast. The drain never stamps the WAL instance itself — the durable re-commit enqueue
    /// (<see cref="EnqueueInheritedRecommitMarkers"/> → <c>EnqueueCommit</c>) is the single
    /// authority that stamps final types.</para>
    ///
    /// <para><b>Gap contract:</b> returns <see cref="InheritedDrainStatus.Hole"/> when an id in the
    /// range is absent above the snapshot floor — a WAL hole. Advancing over it (the old behavior)
    /// would silently skip entries that may be committed elsewhere and mark them applied forever,
    /// leaving the consumer projection permanently incomplete on this node. The caller must not
    /// treat a <c>Hole</c> drain as proof of projection completeness (the barrier completion
    /// reverts the promotion). Ids at/below the floor were compacted and are accepted, exactly as
    /// in <see cref="DrainCommittedAppliesAsync"/>, and only on a floor read before the range read
    /// that found them absent (the "floor before range" rule there).</para>
    ///
    /// <para><b>In-flight contract:</b> returns <see cref="InheritedDrainStatus.BlockedByInFlight"/>
    /// (without advancing the cursor) when it reaches a current-term <c>Proposed</c> entry. That is
    /// not an inherited orphan but a pipelined proposal still awaiting quorum, and its own
    /// commit/rollback completion delivers it. Advancing the cursor over it here would make that
    /// later delivery hit the exactly-once guard in <see cref="ApplyLogToConsumerAsync"/> and skip
    /// the entry permanently — the leader-only applied-sequence hole found by Jepsen. This applies
    /// even with <paramref name="skipGaps"/>: a sole voter's in-flight proposals still resolve via
    /// self-quorum, so they must not be advanced over either. That includes a proposal registered
    /// while the partition had more voters, which the leader tick completes
    /// (<see cref="ReplicationAckProcessor.AlignUnresolvedProposalsAsync"/>).</para>
    /// </summary>
    public async Task<InheritedDrainStatus> DrainInheritedAppliesAsync(long from, long upToIndex, bool skipGaps = false)
    {
        // Applies held (test hook). BlockedByInFlight rather than Hole on purpose: it is the outcome
        // that tells the caller "defer, do not step down", which matches a paused consumer exactly —
        // the entries are durable and will be delivered on resume. Reporting a Hole would step a
        // leader down, and the hook must not touch elections.
        if (consumerAppliesHeld && from <= upToIndex)
            return InheritedDrainStatus.BlockedByInFlight;

        const int BatchSize = 512;
        long expected = from;

        // Prior-term entries this drain advances over while they are still Proposed on disk. The
        // drain treats them as committed (delivers them to the consumer; the caller serves reads
        // from that state), so their WAL records must be committed DURABLY as well — collected here
        // and re-committed at every exit. Leaving them Proposed is not merely a restart hazard: the
        // backfill read (GetRangeAsync) filters uncommitted entries, so a leader whose inherited
        // range is Proposed on disk silently ships followers an anchored batch that SKIPS that
        // range — the batch lands above the followers' gap, no frontier ever advances, and the
        // partition wedges with no error anywhere (the Jepsen one-stuck-entry shape).
        List<RaftLog>? recommit = null;

        // The highest checkpoint floor read before the latest range read, or -1 when none was read.
        // Only this value may classify an id the range read found absent (see DrainCommittedAppliesAsync).
        long floorBeforeRead = -1;

        while (true)
        {
            while (from <= upToIndex)
            {
                List<RaftLog> batch = await wal.GetRangeAllTypesAsync(from, BatchSize).ConfigureAwait(false);
                if (batch.Count == 0)
                    break;

                bool readAgain = false;

                foreach (RaftLog log in batch)
                {
                    // A row past the range does NOT prove the range was covered: with the expected
                    // next id still queued in the WAL write scheduler (invisible to this backend
                    // read), the first visible row can sit above upToIndex — returning Covered here
                    // let the barrier completion apply its batch and jump the cursor over an entry
                    // that was never delivered and never re-committed. Nothing ever revisits it: the
                    // consumer projection silently misses a committed entry for the whole tenure, and
                    // the (gap-aware) commit frontier pins below it while applied marches on — the
                    // CommitMonotonicity violations of CI run 33195170707. Fall through to the exit
                    // checks, which classify the unvisited remainder (hole → the caller's retry loop
                    // re-reads after the queued write lands; covered → Covered).
                    if (log.Id > upToIndex)
                    {
                        from = upToIndex + 1;           // terminate the outer loop; exit checks decide
                        break;
                    }

                    if (log.Id > expected && !skipGaps && !FloorCertifiesGap(expected, log.Id, floorBeforeRead))
                    {
                        // Same certificate bound as the committed drain: the floor certifies only ids at
                        // or below itself, so an entry above floor+1 sits past an uncertified absent
                        // range and is a hole even when 'expected' is under the floor.
                        long floor = await wal.GetLastCheckpointAsync().ConfigureAwait(false);
                        if (!FloorCertifiesGap(expected, log.Id, floor))
                        {
                            // Throttled: the promotion paths retry this drain every 2ms for up to the
                            // barrier timeout, and an unthrottled line per attempt wrote ~4.4k
                            // identical lines per episode in the Jepsen stores.
                            if (ShouldLogDrainHole())
                                logger.LogError("[{LocalEndpoint}/{PartitionId}/{State}] Inherited-entry drain found a WAL hole: expected {Expected}, next present {Present} (floor {Floor}) (suppressedSinceLastLine={Suppressed}).",
                                    host.LocalEndpoint, host.PartitionId, coreState.NodeState, expected, log.Id, floor, TakeSuppressedDrainHoleLogs());
                            EnqueueInheritedRecommitMarkers(recommit);
                            return InheritedDrainStatus.Hole;
                        }

                        // The floor covers the absent ids, but it was read after the range read, so the
                        // batch that raised it can hold the rows the range read missed. Read the range
                        // again under it (see DrainCommittedAppliesAsync).
                        floorBeforeRead = floor;
                        readAgain = true;
                        break;
                    }

                    // A current-term unresolved entry is a pipelined proposal still in flight, not an
                    // inherited orphan: stop without advancing the cursor over it (see the in-flight
                    // contract in the summary). The caller defers its batch until this entry resolves.
                    if (log.Type is RaftLogType.Proposed or RaftLogType.ProposedCheckpoint && log.Term >= coreState.CurrentTerm)
                    {
                        EnqueueInheritedRecommitMarkers(recommit);
                        return InheritedDrainStatus.BlockedByInFlight;
                    }

                    expected = log.Id + 1;

                    // Advancing over a prior-term Proposed entry commits it (Raft §5.4.2: the
                    // current-term commit above it proves the prefix); record it for the durable
                    // re-commit. Includes prior-term barrier no-ops — never delivered, but the durable
                    // frontier must still pass them. The in-memory frontier advances HERE, at the
                    // proof point: waiting for the batched re-commit enqueue at drain exit leaves the
                    // applied cursor ahead of the advertised commit frontier for the whole delivery
                    // window (a confirmed commit-below-applied inversion to the chaos oracle under
                    // load), and permanently if that enqueue hits backpressure.
                    if (log.Type is RaftLogType.Proposed or RaftLogType.ProposedCheckpoint)
                    {
                        (recommit ??= []).Add(log);
                        wal.MarkInheritedCommitted(log.Id);
                    }
                    else
                    {
                        // Already durably resolved on disk (Committed / RolledBack / checkpoint) — but
                        // possibly NOT yet absorbed by the in-memory frontier: a follower stint can
                        // miss a resolution's bookkeeping (its re-ship heals a follower, but a leader
                        // is never backfilled). This drain advances the applied cursor over the row,
                        // so the frontier must absorb the same resolution or it pins below the cursor
                        // for the whole tenure while every new commit buffers above the phantom gap
                        // (the mid-tenure CommitMonotonicity shape of CI run 33195170707). Gap-buffered
                        // and idempotent: ids at/below the frontier are ignored.
                        wal.MarkInheritedCommitted(log.Id);
                    }

                    // Apply committed entries and inherited Proposed entries (prior term only).
                    // Skip current-term Proposed entries — they are in-flight proposals.
                    // Promotion-barrier no-ops (including a prior term's, from a promotion that died
                    // before committing its barrier) are consensus-internal and never delivered.
                    bool deliver = (log.Type == RaftLogType.Committed ||
                                   (log.Type == RaftLogType.Proposed && log.Term < coreState.CurrentTerm))
                                   && log.LogType != RaftSystemConfig.LeadershipBarrierLogType;

                    // Exactly-once: only deliver entries past the applied frontier (the cursor advances below).
                    if (deliver && log.Id > coreState.LastAppliedIndex)
                    {
                        // Consumers must only ever observe Committed entries. An inherited prior-term
                        // entry is committed by this drain (§5.4.2), but its WAL record still reads
                        // Proposed until the durable re-commit lands; delivering the WAL instance as-is
                        // leaks that internal state — nodes that receive the same entry through the
                        // commit broadcast observe Committed, so per-node applied metadata diverges
                        // (the Scenario09 applied-prefix divergence). Deliver a normalized copy; the
                        // WAL instance is stamped only by the durable re-commit enqueue, not here.
                        RaftLog delivery = log.Type == RaftLogType.Proposed
                            ? new RaftLog { Id = log.Id, Type = RaftLogType.Committed, Term = log.Term, Time = log.Time, LogType = log.LogType, LogData = log.LogData }
                            : log;

                        try
                        {
                            bool ok;
                            if (host.PartitionId == RaftSystemConfig.SystemPartition && log.LogType == RaftSystemConfig.RaftLogType)
                                ok = await host.InvokeSystemReplicationReceived(host.PartitionId, delivery).ConfigureAwait(false);
                            else
                                ok = await host.InvokeReplicationReceived(host.PartitionId, delivery).ConfigureAwait(false);

                            if (!ok)
                                host.InvokeReplicationError(host.PartitionId, delivery);
                        }
                        catch (Exception ex)
                        {
                            logger.LogError("[{LocalEndpoint}/{PartitionId}/{State}] Consumer threw during inherited-entry apply of log {LogId}: {Message}\n{Stacktrace}",
                                host.LocalEndpoint, host.PartitionId, coreState.NodeState, log.Id, ex.Message, ex.StackTrace);
                            host.InvokeReplicationError(host.PartitionId, delivery);
                        }
                    }

                    if (log.Id > coreState.LastAppliedIndex)
                        coreState.LastAppliedIndex = log.Id;
                }

                long next = coreState.LastAppliedIndex + 1;
                if (readAgain)
                {
                    from = expected;
                    continue;
                }

                if (next <= from)   // guard: no progress (e.g. all entries were checkpoints or wrong term)
                    break;
                from = next;
            }

            // The loop can also exit without reaching upToIndex (an empty batch: the whole tail of the
            // range is absent). A missing tail above the floor is a hole exactly like an interior gap,
            // and so is a target past the floor's certificate with the tail absent.
            if (expected > upToIndex || skipGaps || FloorCertifiesTail(expected, upToIndex, floorBeforeRead))
                break;

            long tailFloor = await wal.GetLastCheckpointAsync().ConfigureAwait(false);
            if (!FloorCertifiesTail(expected, upToIndex, tailFloor))
            {
                EnqueueInheritedRecommitMarkers(recommit);

                // Same 1s throttle as the interior-gap line above (the 2ms retry loops).
                if (ShouldLogDrainHole())
                    logger.LogError("[{LocalEndpoint}/{PartitionId}/{State}] Inherited-entry drain missing the range tail: expected through {UpToIndex}, present through {Expected} (floor {Floor}) (suppressedSinceLastLine={Suppressed}).",
                        host.LocalEndpoint, host.PartitionId, coreState.NodeState, upToIndex, expected - 1, tailFloor, TakeSuppressedDrainHoleLogs());
                return InheritedDrainStatus.Hole;
            }

            // The tail rows and the floor that covers them can land between the last range read and
            // this floor read. Read the tail again under this floor.
            floorBeforeRead = tailFloor;
            from = expected;
        }

        EnqueueInheritedRecommitMarkers(recommit);
        readIndex.CompleteApplyWaiters();
        return InheritedDrainStatus.Covered;
    }

    /// <summary>Monotonic tick of the last drain-hole error line, for the 1s log throttle.</summary>
    private long lastDrainHoleLogTicks;

    /// <summary>Drain-hole error lines suppressed since the last one written.</summary>
    private long suppressedDrainHoleLogs;

    /// <summary>
    /// 1-per-second throttle for the drain-hole error lines: the promotion paths retry the
    /// inherited drain every 2ms for up to the barrier timeout, and logging every attempt wrote
    /// thousands of identical lines per episode. Runs on the partition's serialized executor path,
    /// so plain fields suffice.
    /// </summary>
    private bool ShouldLogDrainHole()
    {
        long now = host.GetMonotonicTimestamp();

        if (lastDrainHoleLogTicks != 0 && (now - lastDrainHoleLogTicks) < global::System.Diagnostics.Stopwatch.Frequency)
        {
            suppressedDrainHoleLogs++;
            return false;
        }

        lastDrainHoleLogTicks = now;
        return true;
    }

    /// <summary>Returns and resets the suppressed-line count for inclusion in the next line.</summary>
    private long TakeSuppressedDrainHoleLogs()
    {
        long suppressed = suppressedDrainHoleLogs;
        suppressedDrainHoleLogs = 0;
        return suppressed;
    }

    /// <summary>
    /// Durably commits inherited prior-term entries the drain advanced over: writes their commit
    /// markers via <see cref="IRaftWalFacade.EnqueueCommit"/> so the on-disk log converges with the
    /// in-memory decision that they are committed. Without this, the entries stay Proposed on disk:
    /// a leader crash re-loses the applied projection they back, and — worse — the backfill read
    /// filters them out, so followers missing the range are shipped anchored batches that silently
    /// skip it and the partition wedges (see the note at the collection site). Lazy like all commit
    /// markers on the single-fsync path: the enqueue is not awaited for durability, and a
    /// backpressure rejection only records the ids for <see cref="RewriteUnwrittenMarkersAsync"/> —
    /// delivery already happened, so failing the drain over it would be strictly worse. Returns
    /// false on such a rejection.
    ///
    /// OWNERSHIP: the list is handed to the WAL operation, which holds the REFERENCE until a
    /// worker thread serializes it later — the caller must neither clear nor reuse it after this
    /// call. An earlier version called <c>inherited.Clear()</c> here "for safety": the async write
    /// then drained an empty payload, wrote nothing, and completed Success — the re-commit logged
    /// as done while the rows stayed <c>Proposed</c> on disk, which is exactly the silent
    /// leader-side wedge observed in Jepsen run 31766873204 (n3/p2, rows 180..181, 4.7k backfill
    /// refusals). Every drain exit returns immediately after calling this, so no double-enqueue
    /// is possible without the clear.
    /// </summary>
    private bool EnqueueInheritedRecommitMarkers(List<RaftLog>? inherited)
    {
        if (inherited is null || inherited.Count == 0)
            return true;

        try
        {
            WALWriteOperation operation = wal.EnqueueCommit(inherited);

            RaftPendingWalOperation pending = proposals.RentPending();
            pending.IsInheritedRecommit = true;
            proposals.TrackPending(operation.OperationId, pending);

            if (logger.IsEnabled(LogLevel.Information))
                logger.LogInformation("[{LocalEndpoint}/{PartitionId}/{State}] Durably re-committing {Count} inherited or unmarked entries ({First}..{Last})",
                    host.LocalEndpoint, host.PartitionId, coreState.NodeState, inherited.Count, inherited[0].Id, inherited[^1].Id);

            return true;
        }
        catch (Exception ex)
        {
            logger.LogWarning("[{LocalEndpoint}/{PartitionId}/{State}] Could not enqueue durable re-commit of {Count} inherited entries ({Message}) — the on-disk range stays Proposed and unbackfillable until this leader's next successful write retries it.",
                host.LocalEndpoint, host.PartitionId, coreState.NodeState, inherited.Count, ex.Message);

            foreach (RaftLog log in inherited)
                unwrittenMarkers.Add(log.Id);

            return false;
        }
    }

    /// <summary>
    /// Ids of committed entries whose commit marker this leader tried to write and could not. See
    /// <see cref="RewriteUnwrittenMarkersAsync"/>. Ids only: the rows are read back from the log, so a
    /// disk that stays full does not pin payloads here.
    /// </summary>
    private readonly SortedSet<long> unwrittenMarkers = [];

    /// <summary>Whether a commit marker of this leader failed and was not written again yet.</summary>
    public bool HasUnwrittenMarkers => unwrittenMarkers.Count > 0;

    /// <summary>
    /// Records the entries of a commit-marker write that failed after their commit took effect.
    /// </summary>
    public void NoteUnwrittenMarkers(RaftWalCompletion completion)
    {
        foreach ((long id, _) in completion.FailedEntries ?? [])
            unwrittenMarkers.Add(id);
    }

    /// <summary>
    /// Writes the commit markers that failed earlier again. The completion router calls it on a leader
    /// after a successful write, which is the sign that the store accepts writes again.
    ///
    /// <para><b>Why a leader must do this itself.</b> A follower's lost marker heals when the leader
    /// sends the entry again, but nobody sends a leader its own entries, and its applied cursor has
    /// already passed them, so no drain returns to them. The row stays <c>Proposed</c> on the leader's
    /// disk for the rest of its term. Three things then break: the leader cannot send the entry to a
    /// follower that lacks it (the backfill read skips uncommitted rows), its commit frontier stays
    /// below the entry, and its last checkpoint cannot rise over an unresolved row, so its log is
    /// never compacted.</para>
    ///
    /// <para>Every recorded id was committed before its marker failed, and a committed entry is never
    /// replaced, so a row that still reads <c>Proposed</c> there is that entry. A row that resolved in
    /// the meantime is skipped. A marker that fails again is recorded again, and waits for the next
    /// successful write, so a store that keeps refusing writes causes no loop.</para>
    /// </summary>
    public async Task RewriteUnwrittenMarkersAsync()
    {
        const int BatchSize = 512;

        while (unwrittenMarkers.Count > 0)
        {
            long from = unwrittenMarkers.Min;
            List<RaftLog> batch = await wal.GetRangeAllTypesAsync(from, BatchSize).ConfigureAwait(false);

            List<RaftLog>? rewrite = null;
            foreach (RaftLog log in batch)
            {
                if (log.Type is RaftLogType.Proposed or RaftLogType.ProposedCheckpoint && unwrittenMarkers.Contains(log.Id))
                    (rewrite ??= []).Add(log);
            }

            // Everything the read covered is settled: written again below, resolved, or gone. A
            // rejected enqueue records its ids again, and ends this attempt.
            long through = batch.Count == 0 ? long.MaxValue : batch[^1].Id;
            unwrittenMarkers.RemoveWhere(id => id <= through);

            if (!EnqueueInheritedRecommitMarkers(rewrite))
                return;
        }
    }

    /// <summary>
    /// The leader's delivery of a batch (committed or rolled-back entries) that has no unapplied
    /// entry below it: applies the batch, then flushes the parked batches that it unblocked.
    ///
    /// <para><b>While consumer applies are held the batch is parked, not dropped.</b> The hold
    /// delivers nothing and does not move the cursor, so the resume must find the batch somewhere,
    /// and on a leader that commits at quorum (<see cref="RaftConfiguration.WalSingleFsyncCommit"/>)
    /// the log is not that place. The entry is committed before its commit marker is written. A
    /// resume that runs before the marker's completion is routed reads nothing: the readable bound
    /// of <see cref="DrainCommittedAppliesAsync"/> is still below the entry, and the row still reads
    /// <c>Proposed</c>. Nothing delivers the entry later either: the marker's completion starts no
    /// drain, and the tick's drain retry excludes leaders. An idle leader then kept its applied
    /// position below its commit frontier until the next write, and each leadership confirmation
    /// waited that long. Parked here, the batch is delivered by the resume from memory
    /// (<see cref="FlushDeferredLeaderAppliesAsync"/>), in id order, and no second delivery path
    /// runs on the leader.</para>
    ///
    /// <para>Only a batch directly above the cursor takes the parked branch here. A later batch of
    /// the same hold finds an unapplied entry below it, and its caller parks it on
    /// <see cref="InheritedDrainStatus.BlockedByInFlight"/>.</para>
    /// </summary>
    public async ValueTask ApplyOrDeferLeaderBatchAsync(long minLogIndex, List<RaftLog> logs)
    {
        if (consumerAppliesHeld)
        {
            DeferLeaderApplies(minLogIndex, logs);
            return;
        }

        foreach (RaftLog log in logs)
            await ApplyLogToConsumerAsync(log).ConfigureAwait(false);

        await FlushDeferredLeaderAppliesAsync().ConfigureAwait(false);
    }

    /// <summary>
    /// Parks a leader batch (committed or rolled-back entries) that cannot be delivered yet: its
    /// completion arrived while an earlier current-term proposal was still unresolved below it, or
    /// while consumer applies were held. Flushed in id order by
    /// <see cref="FlushDeferredLeaderAppliesAsync"/> once the applied cursor reaches the batch.
    /// Copies the list: proposals and their pending-operation envelopes are pooled, so retaining
    /// <c>proposal.Logs</c> itself would alias a buffer that gets recycled. The <see cref="RaftLog"/>
    /// instances are safe to retain (not pooled), and <see cref="RaftWriteAhead.EnqueueCommit"/> /
    /// <c>EnqueueRollback</c> already stamped their final types, so a later flush delivers (or
    /// advances over) them correctly.
    /// </summary>
    public void DeferLeaderApplies(long minLogIndex, List<RaftLog> logs)
    {
        if (deferredLeaderAppliesTerm != coreState.CurrentTerm)
        {
            deferredLeaderApplies.Clear();
            deferredLeaderAppliesTerm = coreState.CurrentTerm;
        }

        deferredLeaderApplies[minLogIndex] = new List<RaftLog>(logs);

        if (logger.IsEnabled(LogLevel.Debug))
            logger.LogDebug("[{LocalEndpoint}/{PartitionId}/{State}] Deferring apply of batch starting at {MinLogIndex}: {Reason} (applied cursor {LastApplied}).",
                host.LocalEndpoint, host.PartitionId, coreState.NodeState, minLogIndex,
                consumerAppliesHeld ? "consumer applies are held" : "an earlier proposal below it is still in flight",
                coreState.LastAppliedIndex);
    }

    /// <summary>
    /// Delivers deferred out-of-order leader batches that have become contiguous with the applied
    /// cursor, in id order. Called wherever the leader path advances the cursor (commit and
    /// rollback completions): the batch just applied may have been the in-flight blocker that
    /// earlier out-of-order completions deferred behind. Per-log exactly-once is preserved by the
    /// cursor guard inside <see cref="ApplyLogToConsumerAsync"/>. Clears the buffer wholesale when
    /// the term has moved on — the WAL-based drains own delivery after a step-down, and a stale
    /// rolled-back range could since have been re-proposed at the same ids.
    /// </summary>
    public async ValueTask FlushDeferredLeaderAppliesAsync()
    {
        if (deferredLeaderApplies.Count == 0)
            return;

        // Applies held: the parked batches stay parked and are flushed on resume. That includes the
        // batches that were committed during the hold (ApplyOrDeferLeaderBatchAsync), which the
        // resume cannot always read back from the log.
        if (consumerAppliesHeld)
            return;

        if (deferredLeaderAppliesTerm != coreState.CurrentTerm)
        {
            deferredLeaderApplies.Clear();
            return;
        }

        while (deferredLeaderApplies.Count > 0)
        {
            KeyValuePair<long, List<RaftLog>> next = deferredLeaderApplies.First();
            if (next.Key > coreState.LastAppliedIndex + 1)
                break;

            deferredLeaderApplies.Remove(next.Key);

            foreach (RaftLog log in next.Value)
                await ApplyLogToConsumerAsync(log).ConfigureAwait(false);
        }
    }

    /// <summary>
    /// Leader batches whose WAL completion arrived while an earlier current-term proposal was
    /// still unresolved below them, keyed by the batch's lowest log id. With pipelined proposals,
    /// quorum acks complete in network order, not log order: a later proposal can commit while an
    /// earlier one is still in flight. Delivering the later batch immediately would advance
    /// <see cref="RaftPartitionCoreState.LastAppliedIndex"/> over the in-flight entry, and the exactly-once guard in
    /// <see cref="ApplyLogToConsumerAsync"/> would then suppress that entry's own delivery forever —
    /// a permanent hole in the leader's applied sequence (the Jepsen Log Matching violation).
    /// Batches parked here are flushed in id order by <see cref="FlushDeferredLeaderAppliesAsync"/>
    /// as the blocking proposals resolve (commit or rollback).
    ///
    /// <para>Also holds every batch the leader commits or rolls back while consumer applies are
    /// held (<see cref="ApplyOrDeferLeaderBatchAsync"/>); the resume flushes those.</para>
    /// </summary>
    private readonly SortedDictionary<long, List<RaftLog>> deferredLeaderApplies = [];

    /// <summary>
    /// Term the entries in <see cref="deferredLeaderApplies"/> were deferred in. A term change
    /// invalidates the buffer: after a step-down the WAL-based drains (follower append or the next
    /// promotion) own in-order delivery, and a rolled-back id from the stale tenure could be
    /// re-proposed with a different payload, so flushing stale advance-only ranges would skip real
    /// entries. Checked lazily on every defer/flush rather than at each of the many
    /// leader→follower transition sites.
    /// </summary>
    private long deferredLeaderAppliesTerm = -1;
}
