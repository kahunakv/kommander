using System.Diagnostics;
using Kommander.Communication.Grpc;
using Kommander.Data;
using Kommander.Diagnostics;
using Kommander.Logging;
using Kommander.Scheduling;
using Kommander.System;
using Kommander.Time;
using Microsoft.Extensions.Logging;

namespace Kommander.Consensus;

/// <summary>
/// The leader's outbound AppendEntries path: enqueueing a batch to one peer, and reading the
/// bounded committed range that brings a lagging peer forward.
///
/// <para><b>Why the saturation check lives here.</b> This type is the single choke point every
/// entry-carrying batch passes through — the heartbeat round, the ack fast-path re-supply, and the
/// forced heartbeat after every leadership publication all funnel into it. The observed saturation
/// storm was driven by election churn rather than by a timer, so a throttle attached to the
/// heartbeat interval would not have caught it.</para>
///
/// <para><b>The anchor-contiguity refusal is load-bearing.</b> An anchored batch asserts, through
/// its <c>(prevLogIndex, prevLogTerm)</c> pair, that its entries immediately follow the anchor.
/// When the WAL read comes back starting above the anchor, no committed entry sits there, and
/// shipping it anyway lands the batch over the follower's gap, advances nothing, and repeats
/// forever with no error surfacing anywhere — the observed Jepsen wedge. Refusing and routing to a
/// snapshot is the correct response; do not "fix" the refusal by relaxing the anchor.</para>
///
/// <para><b>Concurrency.</b> Invoked only on the partition executor thread; holds no locks by
/// design.</para>
/// </summary>
internal sealed class BackfillSender
{
    private readonly IRaftPartitionHost host;
    private readonly IRaftWalFacade wal;
    private readonly RaftPartitionCoreState coreState;
    private readonly ReplicationTracker tracker;
    private readonly NonContiguousBackfillTracker backfillTracker;
    private readonly SnapshotSender snapshotSender;
    private readonly RaftPartitionLogThrottle logThrottle;
    private readonly ILogger<IRaft> logger;

    public BackfillSender(
        IRaftPartitionHost host,
        IRaftWalFacade wal,
        RaftPartitionCoreState coreState,
        ReplicationTracker tracker,
        NonContiguousBackfillTracker backfillTracker,
        SnapshotSender snapshotSender,
        RaftPartitionLogThrottle logThrottle,
        ILogger<IRaft> logger)
    {
        this.host = host;
        this.wal = wal;
        this.coreState = coreState;
        this.tracker = tracker;
        this.backfillTracker = backfillTracker;
        this.snapshotSender = snapshotSender;
        this.logThrottle = logThrottle;
        this.logger = logger;
    }

    /// <summary>
    /// Appends logs to a specific node in the cluster.
    /// <paramref name="prevLogIndex"/> and <paramref name="prevLogTerm"/> are the Log Matching
    /// anchors: the id and term of the entry immediately preceding the first entry in
    /// <paramref name="logs"/>.  Both default to 0 (no anchor check) for live proposals where the
    /// leader knows the follower is in sync; they are set for backfill batches so a divergent
    /// follower can reject with <see cref="RaftOperationStatus.LogMismatch"/> and enable leader-side
    /// backtracking via <c>nextIndex</c>. An EMPTY heartbeat carries them too — the leader's own log
    /// tail (<c>HeartbeatDriver</c>): the follower's Log Matching check skips entry-less appends, and
    /// a follower quarantined by a lost-synced-writes verdict reads the pair as evidence that its
    /// frontier is the leader's whole log.
    /// </summary>
    /// <param name="node"></param>
    /// <param name="timestamp"></param>
    /// <param name="logs"></param>
    /// <param name="prevLogIndex">Id of the entry immediately before the first entry in <paramref name="logs"/>; 0 skips the check.</param>
    /// <param name="prevLogTerm">Term of the entry at <paramref name="prevLogIndex"/>; 0 when index is 0.</param>
    /// <returns>False when entries were withheld from a saturated peer and nothing was enqueued.</returns>
    public bool AppendLogToNode(
        RaftNode node,
        HLCTimestamp timestamp,
        List<RaftLog>? logs,
        long prevLogIndex = 0,
        long prevLogTerm = 0,
        bool quiesce = false,
        AppendLogsGrpcLogCache? grpcLogCache = null)
    {
        AppendLogsRequest request;

        if (logs is null || logs.Count == 0)
            request = new(host.PartitionId, coreState.CurrentTerm, timestamp, host.LocalEndpoint)
            {
                Quiesce = quiesce,
                PrevLogIndex = prevLogIndex,
                PrevLogTerm = prevLogTerm,
            };
        else if (snapshotSender.TryGetSeedingIndex(node.Endpoint, out long seedingIndex))
        {
            // A snapshot transfer to this peer is in flight: it is exporting, receiving chunks, or running the
            // install, which holds its partition executor. Nothing entry-carrying can be applied there before
            // the install ends, so an entry sent now either waits behind the install in the peer's queue
            // (two million of them, in a CamusDB fault soak, on a node that then ran out of memory) or is
            // refused as FollowerInstallingSnapshot. The log is held from the seeding index by the
            // heartbeat round, so once the install lands the same entries ship contiguously from the
            // installed boundary. Quorum is unaffected, as for a saturated peer.
            KommanderMetrics.RecordSeedingPeerSendSkipped(host.PartitionId);

            if (logger.IsEnabled(LogLevel.Debug))
                logger.LogDebugSendSkippedForSeedingPeer(host.LocalEndpoint, host.PartitionId, coreState.NodeState, node.Endpoint, seedingIndex);

            return false;
        }
        else if (tracker.IsBackfillPaused(node.Endpoint))
        {
            // The peer reported a saturated WAL queue within the backoff window. A live entry sent now is
            // either rejected outright (more saturation acks, more churn) or accepted once the queue has
            // a slot and lands ABOVE the entries the rejections left out — a hole the peer then reports
            // as LogMismatch and the leader must backfill from the log. Sending nothing entry-carrying
            // while the pause lasts lets the queue drain, and the heartbeat round's anchored backfill
            // then closes the gap contiguously. Quorum is unaffected: the peer stays in the expected
            // set and simply does not ack, exactly as when its append was rejected.
            if (logger.IsEnabled(LogLevel.Debug))
                logger.LogDebug(
                    "[{LocalEndpoint}/{PartitionId}/{State}] Skipping live entries for {Endpoint}: its WAL queue reported saturated; backfill resumes after the backoff",
                    host.LocalEndpoint, host.PartitionId, coreState.NodeState, node.Endpoint);
            return false;
        }
        else
        {
            request = new(host.PartitionId, coreState.CurrentTerm, timestamp, host.LocalEndpoint, logs, prevLogIndex, prevLogTerm)
            {
                Quiesce = quiesce,
                GrpcLogCache = grpcLogCache,
            };

            if (logger.IsEnabled(LogLevel.Debug))
                logger.LogDebug(
                    "[{LocalEndpoint}/{PartitionId}/{State}] Enqueued entries for {Endpoint} {Timestamp} PrevLogIndex={PrevLogIndex} Logs={Logs}",
                    host.LocalEndpoint,
                    host.PartitionId,
                    coreState.NodeState,
                    node.Endpoint,
                    timestamp,
                    prevLogIndex,
                    string.Join(',', logs.Select(x => x.Id.ToString()))
                );
        }

        // Every AppendLogs carries the floor, heartbeat or batch: a follower applies the latest one it
        // accepted, and its hold must not depend on which kind of message happened to arrive last.
        if (coreState.NodeState == RaftNodeState.Leader && coreState.ReplicatedRetentionTerm == coreState.CurrentTerm)
        {
            request.RetentionFloor = coreState.ReplicatedRetentionFloor;
            request.RetentionBudget = coreState.ReplicatedRetentionBudget;
        }

        host.EnqueueResponse(node.Endpoint, new(RaftResponderRequestType.AppendLogs, node, request));
        return true;
    }

    /// <summary>
    /// Ships a live commit or rollback broadcast of <paramref name="logs"/> to every peer, and
    /// records each delivery against the peer's resolutions in flight
    /// (<see cref="ReplicationTracker.AreResolutionsInFlight"/>) so the ack fast path does not
    /// re-ship what is already on its way.
    /// </summary>
    public void BroadcastResolution(HLCTimestamp ticketId, List<RaftLog> logs)
    {
        AppendLogsGrpcLogCache? grpcLogCache = logs.Count > 0 ? new() : null;
        bool contiguous = TryGetContiguousRange(logs, out long minId, out long maxId);
        long nowTicks = contiguous ? host.GetMonotonicTimestamp() : 0;

        // Every peer (voters and learners): host.Nodes already excludes self.
        foreach (RaftNode node in RaftPeers.Each(host.Nodes))
        {
            if (AppendLogToNode(node, ticketId, logs, grpcLogCache: grpcLogCache) && contiguous)
                tracker.RecordResolutionShipped(node.Endpoint, minId, maxId, nowTicks);
        }
    }

    /// <summary>
    /// Records <paramref name="logs"/> as in flight to every peer from the moment their commit marker
    /// is queued at quorum, before <see cref="BroadcastResolution"/> ships it on the commit's completion.
    /// <c>LocalCommittedIndex</c> covers the batch from quorum on (the single-fsync fast path), and the
    /// slower follower's propose ack lands in that window far more often than after the broadcast: without
    /// this the ack path still re-supplied most batches. A commit write that fails never broadcasts; its
    /// record ages out like any unanswered shipment.
    /// </summary>
    public void RecordResolutionQueued(List<RaftLog> logs)
    {
        if (!TryGetContiguousRange(logs, out long minId, out long maxId))
            return;

        long nowTicks = host.GetMonotonicTimestamp();
        foreach (RaftNode node in RaftPeers.Each(host.Nodes))
            tracker.RecordResolutionShipped(node.Endpoint, minId, maxId, nowTicks);
    }

    /// <summary>
    /// The id range of a proposal batch when it is one contiguous run. A proposal's ids are distinct
    /// (<c>RaftWriteAhead.EnqueuePropose</c> assigns them sequentially), so a min-to-max span of exactly
    /// Count ids is one run; anything else is not recorded, because the coverage walk reads a shipment as
    /// its whole id range.
    /// </summary>
    private static bool TryGetContiguousRange(List<RaftLog> logs, out long minId, out long maxId)
    {
        minId = long.MaxValue;
        maxId = -1;
        for (int i = 0; i < logs.Count; i++)
        {
            long id = logs[i].Id;
            if (id < minId)
                minId = id;
            if (id > maxId)
                maxId = id;
        }

        return logs.Count > 0 && minId >= 0 && maxId - minId + 1 == logs.Count;
    }

    /// <summary>
    /// Reads a bounded committed range for <paramref name="node"/> from the WAL and ships it via
    /// <see cref="AppendLogToNode"/> with the correct Log Matching anchors.
    /// Returns <see cref="BackfillSendResult.Sent"/> when at least one entry was shipped; otherwise
    /// the specific reason nothing was sent. The reaction by cause happens HERE, not at a call
    /// site: <see cref="BackfillSendResult.CompactionFloor"/> and the deliberate
    /// <see cref="BackfillSendResult.NonContiguous"/> refusal escalate to a snapshot transfer via
    /// <see cref="EscalateRefusalToSnapshotAsync"/> before they return, while
    /// <see cref="BackfillSendResult.SaturationPaused"/> simply waits — a saturated follower is not
    /// below the floor, and shipping it a full snapshot only adds load. Callers may still branch on
    /// the result for their own flow, but no caller is responsible for the rescue.
    /// </summary>
    /// <param name="node">The peer to send the batch to.</param>
    /// <param name="followerMaxLog">The highest committed index the leader believes the follower holds;
    /// used as the fallback start when <c>nextIndex</c> has not been backtracked below it.</param>
    /// <param name="timestamp">HLC timestamp to stamp the outbound request.</param>
    /// <param name="anchorToFollowerFrontier">
    /// Ignores <c>nextIndex</c> and starts the batch at <paramref name="followerMaxLog"/> + 1.
    /// Required by the fast-path re-supply of a <b>regressed</b> follower: <c>nextIndex</c> is
    /// derived from the monotonic <c>matchIndex</c> and so still points above the frontier the
    /// follower just reported, which is precisely the range that must be re-shipped.
    /// </param>
    /// <param name="round">
    /// Optional per-round memo (see <see cref="BackfillRoundBatches"/>). When supplied, a range already
    /// read in this heartbeat round is reused instead of being re-read and re-decoded from the WAL for
    /// each follower anchored at the same index — the common shape of a multi-follower catch-up. Pass
    /// <see langword="null"/> from one-off call sites, where there is nothing to share with.
    /// </param>
    public async Task<BackfillSendResult> TrySendBackfillBatchAsync(
        RaftNode node,
        long followerMaxLog,
        HLCTimestamp timestamp,
        bool anchorToFollowerFrontier = false,
        BackfillRoundBatches? round = null)
    {
        // Saturation backoff. This peer refused a batch because its WAL queue was full, and it
        // needs an interval in which to drain before another one arrives. Checked here rather
        // than at the call sites because this is the single choke point every entry-carrying
        // batch passes through — the heartbeat round, the ack fast-path re-supply, and the
        // forced heartbeat that follows every leadership publication all funnel into it. That
        // last one matters: the observed storm was driven by election churn, not by a timer, so
        // a throttle attached to the heartbeat interval would not have caught it.
        if (tracker.IsBackfillPaused(node.Endpoint))
            return BackfillSendResult.SaturationPaused;

        // A transfer in flight to this peer. The batch could not be applied before the install it ends in,
        // and its read is the WAL range read this method exists to avoid for a peer that cannot take it;
        // the escalation below would find the transfer already pending and do nothing either.
        if (snapshotSender.TryGetSeedingIndex(node.Endpoint, out _))
        {
            KommanderMetrics.RecordSeedingPeerSendSkipped(host.PartitionId);
            return BackfillSendResult.SaturationPaused;
        }

        // Reported durable-write stall. The peer's acks say its storage engine has stopped answering:
        // an entry-carrying batch shipped now can only sit in its WAL queue (or be refused as
        // saturated), and the refusal path below must not be reached at all — a snapshot cannot
        // land on a stalled disk either, and buffering one is what killed a follower six seconds
        // after its heal (a CamusDB slow-disk run). Wait, as for a saturated peer: the retention floor holds
        // its durable position, so once the disk answers the same batch ships from the log. The
        // anchored repair paths wait too — they are also entry-carrying, and the peer's next
        // rejection re-records the note once it is writing again.
        if (tracker.IsReportingWalStall(node.Endpoint, out long stallAgeMs, out TimeSpan stalledFor))
        {
            KommanderMetrics.RecordBackfillWalStallPause(host.PartitionId);
            logThrottle.LogBackfillWalStallPaused(node.Endpoint, stallAgeMs, stalledFor);
            return BackfillSendResult.SaturationPaused;
        }

        // Outbound-queue saturation. Unlike the ack-driven pause above, this gate needs no reply
        // from the peer: a follower that stopped draining entirely (SIGSTOP pause, dead network)
        // never acks, so the ack-driven pause never engages, and every heartbeat used to read a
        // fresh full batch from the WAL and stack it onto the peer's outbound queue behind all the
        // previous ones. The queue byte-cap would drop the batch anyway; checking here skips the
        // WAL read and the batch materialization altogether. SaturationPaused deliberately does
        // not escalate to a snapshot: the peer is not below the compaction floor, it is just not
        // consuming, and a snapshot transfer would only add to the unsent backlog.
        if (host.IsOutboundQueueSaturated(node.Endpoint))
            return BackfillSendResult.SaturationPaused;

        // No-progress pacing. A follower whose reported commit frontier is stuck — a lost lazy
        // commit marker below the leader's monotonic matchIndex — acknowledges every duplicate
        // batch with Success and the same frontier, and on the single-fsync path each such ack
        // funnels right back into this method: unpaced, the pair ping-pongs at network speed
        // forever, reading a WAL range per iteration on the shared read scheduler with zero
        // progress, zero writes, and zero log lines. The probe self-heals on any frontier
        // advance; while a fruitless streak stands, further batches wait out an exponential
        // pause (heartbeat-interval base, capped) BEFORE the WAL read is issued.
        //
        // The anchored repair paths are EXEMPT. anchorToFollowerFrontier marks the heartbeat's
        // regressed-frontier and mismatch-anchored repairs: both are take-once notes acted on at
        // most once per heartbeat interval, so they cannot self-excite — and both exist precisely
        // to converge a peer whose frontier is not advancing. Pausing them consumed the note and
        // shipped nothing, deferring the repair to whenever the peer's NEXT rejection re-recorded
        // it AND the pause window had expired; under a restart-heavy fault profile that starved
        // meta-partition repair for whole fault cycles (the Jepsen 1.3.4 regression). The streak
        // still records these ships, so a peer that stays stuck even against anchored repair still
        // warns and still paces the unanchored paths.
        long reportedFrontier = tracker.GetCommitFrontierOrDefault(node.Endpoint, -1);
        ReplicationTracker.BackfillProgress progress = tracker.ObserveBackfillProgress(node.Endpoint, reportedFrontier);

        if (!anchorToFollowerFrontier && progress.FruitlessShips > 0)
        {
            TimeSpan pause = NoProgressPause(progress.FruitlessShips);
            if (pause > TimeSpan.Zero
                && RaftMonotonic.Elapsed(progress.LastShipTicks, host.GetMonotonicTimestamp()) < pause)
            {
                KommanderMetrics.RecordBackfillNoProgressPause(host.PartitionId);
                logThrottle.LogBackfillNoProgressPaused(node.Endpoint, progress.FruitlessShips, pause, reportedFrontier);
                return BackfillSendResult.NoProgressPaused;
            }
        }

        // Anchor fallback. nextIndex derives from the monotonic matchIndex, which a transiently
        // overshooting frontier report can pin ABOVE the entry the follower actually needs; every
        // batch anchored there is a duplicate the follower acknowledges without progress. After
        // the configured number of fruitless ships, anchor at the reported frontier instead: that
        // re-ships the first entry the follower has not committed — including its commit marker,
        // the piece a marker-loss wedge is missing. Anchoring low only costs redundant idempotent
        // entries; anchoring high costs convergence.
        bool reanchorAtReportedFrontier = !anchorToFollowerFrontier
            && host.Configuration.BackfillNoProgressAnchorFallbackShips > 0
            && reportedFrontier >= 0
            && progress.FruitlessShips >= host.Configuration.BackfillNoProgressAnchorFallbackShips;

        long from;
        if (anchorToFollowerFrontier)
            from = followerMaxLog + 1;
        else if (reanchorAtReportedFrontier)
        {
            from = reportedFrontier + 1;

            // Observability: without this line a partition can re-anchor for a whole run with no
            // evidence anywhere below the 4-ship Warning — the gap that kept the Jepsen 1.3.4
            // analysis at "hypothesis". Bounded: a re-anchored attempt on this path is itself
            // paced by the no-progress pause, so the volume cannot exceed the ship rate.
            if (logger.IsEnabled(LogLevel.Debug))
                logger.LogDebug(
                    "[{LocalEndpoint}/{PartitionId}/{State}] Backfill anchor fallback for {Endpoint}: fruitlessShips={FruitlessShips}, anchoring at reported frontier {Frontier} instead of nextIndex",
                    host.LocalEndpoint, host.PartitionId, coreState.NodeState,
                    node.Endpoint, progress.FruitlessShips, reportedFrontier);
        }
        else if (tracker.TryGetNextIndex(node.Endpoint, out long ni) && ni <= coreState.LocalCommittedIndex)
            from = ni;
        else
            from = followerMaxLog + 1;

        long prevIdx = from - 1;

        if (round is not null && round.TryGet(from, out BackfillRoundBatches.Batch? cached))
        {
            if (cached!.Logs.Count == 0)
            {
                // A memoized refusal is still a refusal for THIS follower: it must escalate to the
                // snapshot fallback exactly like the follower that triggered the original read —
                // under the same exemption for a peer that already reports holding the refused range.
                bool peerPastRefusedRange = cached.EmptyResult == BackfillSendResult.NonContiguous
                    && cached.FirstAvailableId > 0
                    && PeerReportsHolding(node.Endpoint, cached.FirstAvailableId - 1);

                if (cached.EmptyResult != BackfillSendResult.SaturationPaused && !peerPastRefusedRange)
                {
                    SnapshotTransferTrigger trigger = cached.EmptyResult == BackfillSendResult.NonContiguous
                        ? SnapshotTransferTrigger.NonContiguousBackfill
                        : SnapshotTransferTrigger.EmptyBackfillRead;
                    await EscalateRefusalToSnapshotAsync(node, trigger, from, cached.FirstAvailableId).ConfigureAwait(false);
                }
                return cached.EmptyResult;
            }

            logger.LogDebugBackfilling(host.LocalEndpoint, host.PartitionId, coreState.NodeState, cached.Logs.Count, node.Endpoint, from, prevIdx, coreState.LocalCommittedIndex);

            backfillTracker.ClearIfCovered(node.Endpoint, from, "a contiguous batch was shipped at or below the episode anchor");
            AppendLogToNode(node, timestamp, cached.Logs, prevIdx, cached.PrevTerm, grpcLogCache: cached.GrpcLogCache);
            tracker.RecordAnchorShip(node.Endpoint, prevIdx, anchorCompacted: prevIdx > 0 && cached.PrevTerm < 0);
            await RecordShippedAsync(node, reportedFrontier, from, cached.Logs[^1].Id).ConfigureAwait(false);
            return BackfillSendResult.Sent;
        }

        // Read the log AS STORED (all row types), not just committed rows. Classic AppendEntries
        // ships any entry from the leader's log and signals commitment separately; here the row
        // types themselves are the commit signal, and shipping a Proposed or RolledBack row simply
        // reproduces the leader's bookkeeping on the follower (the planner has an arm for every
        // type). Filtering to committed rows made the leader's uncommitted inherited tail
        // unshippable, which deadlocked promotions under the over-gap ack gate: the barrier could
        // not commit until the followers' gaps were filled, and the gap rows could not ship until
        // the barrier's commit re-committed them. It also mis-routed the "Proposed run at the
        // anchor" case into the snapshot fallback. Quorum integrity is unaffected: backfill acks
        // carry the backfill timestamp, never a proposal ticket, so a shipped Proposed row still
        // gains quorum credit only through the proposal-retry re-ack (gated on contiguous
        // presence).
        List<RaftLog> backfill = await wal.GetRangeAllTypesAsync(
            from,
            host.Configuration.MaxBackfillEntriesPerRound,
            host.Configuration.MaxBackfillBytesPerRound).ConfigureAwait(false);

        if (backfill.Count == 0)
        {
            // Memoize the empty result as well: every follower anchored here would otherwise repeat the
            // same read before falling through to the snapshot path.
            round?.Add(from, backfill, 0);
            await EscalateRefusalToSnapshotAsync(node, SnapshotTransferTrigger.EmptyBackfillRead, from).ConfigureAwait(false);
            return BackfillSendResult.CompactionFloor;
        }

        // Anchor-contiguity guard: an anchored batch asserts, via (prevIdx, prevTerm), that its
        // entries IMMEDIATELY follow the anchor. The read came back with a first id ABOVE `from`,
        // so no committed entry exists at the anchor — shipping it anchored at from-1 would land it
        // over the follower's gap, advance nothing, and repeat forever with no error anywhere (the
        // observed Jepsen wedge). With the all-types read above, a Proposed run at the anchor now
        // ships instead of tripping this guard; the remaining cause is a row genuinely absent at
        // `from` — a compaction floor above the anchor (the peer is below the floor and only a
        // snapshot can seed it), or a truncated hole. The reported message carries the anchor, the
        // first id, and the last checkpoint so a reader can tell. Refuse to ship: NonContiguous
        // deliberately routes the heartbeat path to its snapshot fallback.
        //
        // The condition must stay visible, but "never suppress" was previously implemented as "warn
        // on every heartbeat forever", which buries the signal where the repair never lands.
        // ReportNonContiguousBackfillAsync scopes it to one Warning per episode and keeps the live
        // condition queryable through GetBackfillStatuses — the SnapshotSender discipline, applied
        // to the refusal that routes into it.
        if (backfill[0].Id != from)
        {
            await backfillTracker.ReportAsync(node.Endpoint, from, backfill[0].Id).ConfigureAwait(false);
            round?.Add(from, [], 0, BackfillSendResult.NonContiguous, backfill[0].Id);

            // A snapshot is the repair for a peer that sits BELOW what this log can serve. When the
            // peer's own freshest report already reaches the first entry available here, the
            // refused anchor is merely stale — nextIndex was set from an older ack than the one the
            // retention floor followed (see HeartbeatDriver.PublishLiveReplicaRetentionFloor) — and
            // the next round, anchored at the fresher report, ships normally. Escalating on that
            // shape sent a full snapshot to a follower that was one entry behind.
            if (!PeerReportsHolding(node.Endpoint, backfill[0].Id - 1))
                await EscalateRefusalToSnapshotAsync(node, SnapshotTransferTrigger.NonContiguousBackfill, from, backfill[0].Id).ConfigureAwait(false);
            else if (logger.IsEnabled(LogLevel.Debug))
                logger.LogDebug(
                    "[{LocalEndpoint}/{PartitionId}/{State}] Not escalating the refused backfill for {Endpoint} (anchored at {From}, first available {FirstId}) to a snapshot: the peer's latest report already covers the refused range; re-anchoring next round",
                    host.LocalEndpoint, host.PartitionId, coreState.NodeState, node.Endpoint, from, backfill[0].Id);

            return BackfillSendResult.NonContiguous;
        }

        // -1 when the anchor is below this leader's compaction floor: the batch starts at the first
        // retained entry, and the entry under it is the one compaction removed. That is not a refusal —
        // every entry the follower needs is still here. The follower accepts a -1 anchor inside its
        // own committed prefix (see FollowerAppendHandler). An anchor above the follower's
        // committed frontier is still rejected there; the anchor fallback then re-anchors at the
        // frontier the follower reported, and a frontier below the floor takes the NonContiguous
        // refusal above into the snapshot rescue.
        long prevTerm = prevIdx > 0 ? await wal.GetAnyTermAtAsync(prevIdx).ConfigureAwait(false) : 0;

        BackfillRoundBatches.Batch? shared = round?.Add(from, backfill, prevTerm);

        logger.LogDebugBackfilling(host.LocalEndpoint, host.PartitionId, coreState.NodeState, backfill.Count, node.Endpoint, from, prevIdx, coreState.LocalCommittedIndex);

        backfillTracker.ClearIfCovered(node.Endpoint, from, "a contiguous batch was shipped at or below the episode anchor");
        AppendLogToNode(node, timestamp, backfill, prevIdx, prevTerm, grpcLogCache: shared?.GrpcLogCache);
        tracker.RecordAnchorShip(node.Endpoint, prevIdx, anchorCompacted: prevIdx > 0 && prevTerm < 0);
        await RecordShippedAsync(node, reportedFrontier, from, backfill[^1].Id).ConfigureAwait(false);
        return BackfillSendResult.Sent;
    }

    /// <summary>
    /// Fruitless-ship count at which a no-progress episode logs its one Warning (and counts one
    /// episode metric). By this point the anchor fallback has already re-anchored at the reported
    /// frontier and the batch still produced no advance, so the follower cannot be converged by
    /// log shipping alone — an operator-relevant condition, not a transient.
    /// </summary>
    private const int NoProgressWarnShips = 4;

    /// <summary>
    /// The pause owed after <paramref name="fruitlessShips"/> consecutive ships without frontier
    /// progress: heartbeat-interval base, doubling per fruitless ship, capped by configuration.
    /// A zero heartbeat interval disables the pacing (test configurations).
    /// </summary>
    private TimeSpan NoProgressPause(int fruitlessShips)
    {
        TimeSpan basePause = host.Configuration.HeartbeatInterval;
        if (basePause <= TimeSpan.Zero)
            return TimeSpan.Zero;

        double pauseMs = basePause.TotalMilliseconds * Math.Pow(2, Math.Min(fruitlessShips - 1, 20));

        TimeSpan cap = host.Configuration.BackfillNoProgressPauseCap;
        if (cap > TimeSpan.Zero && pauseMs > cap.TotalMilliseconds)
            pauseMs = cap.TotalMilliseconds;

        return TimeSpan.FromMilliseconds(pauseMs);
    }

    /// <summary>
    /// Records a shipped batch against the peer's convergence probe and, when a fruitless streak
    /// crosses <see cref="NoProgressWarnShips"/>, logs the episode's single Warning, counts it, and
    /// escalates to a snapshot transfer.
    ///
    /// <para><b>Why the escalation.</b> By this point the anchor fallback has already re-anchored
    /// at the frontier the peer itself reported and the batch still produced no advance, so log
    /// shipping demonstrably cannot converge this peer — whatever it holds below its reported
    /// frontier is not a log this leader can repair entry by entry. Pacing alone left such a peer
    /// stranded for the rest of the run: after one leader's transfer failed and a new leader took
    /// over, the new leader's WAL still served the anchored range (the stuck peer's own position
    /// pinned its retention floor), so no refusal ever reached the snapshot path and the learner
    /// stayed at frontier 0 (2026-09-19). A snapshot re-seeds the peer's state from the leader's
    /// last checkpoint; the transfer is paced by the sender's failure backoff and bounded by its
    /// convergence breaker, and it is a no-op when no checkpoint exists to export from.</para>
    ///
    /// <para><b>What counts as "no advance".</b> The streak grows only while none of the peer's
    /// reported frontiers moves: commit, durable, and — for a ship that could have extended it —
    /// contiguous presence (<see cref="ReplicationTracker.RecordBackfillShip"/>). A follower closing
    /// a hole under a live stream that keeps landing above the hole reports a pinned commit frontier
    /// for as long as the hole is open; judged on that frontier alone, the probe escalated a
    /// converging follower four ships after it resumed and re-seeded it three times for one 30-s
    /// pause (a CamusDB fault soak).</para>
    ///
    /// <para><b>A freshly seeded follower gets a grace.</b> An install hands the follower the lag
    /// the leader accrued while exporting, sending and importing it; a second install inside the
    /// time it needs to close that lag can only repeat the first. The escalation — not the pacing,
    /// not the Warning — is deferred for <see cref="RaftConfiguration.BackfillSeededCatchUpGraceCap"/>
    /// at most (see <see cref="IsInsideSeededCatchUpGrace"/>).</para>
    ///
    /// <para><b>A follower whose commit frontier reaches the checkpoint is not seeded.</b> The
    /// escalation holds the transfer (<see cref="PeerReportsCommittedThrough"/>) and says so once per
    /// episode, so an episode that ends without a transfer-start line still explains itself. The
    /// follower's durable frontier does not count against it: judged on that frontier, a follower
    /// resuming from a 30-s pause with 73,000 unflushed entries was seeded with a snapshot it skipped
    /// on arrival (CamusDB fault soak inst5, 2026-11-06).</para>
    /// </summary>
    private async Task RecordShippedAsync(RaftNode node, long reportedFrontier, long anchor, long lastShippedId)
    {
        int fruitlessShips = tracker.RecordBackfillShip(node.Endpoint, reportedFrontier, lastShippedId);

        if (fruitlessShips < NoProgressWarnShips)
            return;

        bool deferred = IsInsideSeededCatchUpGrace(node.Endpoint, out TimeSpan graceRemaining, out TimeSpan sinceSeed, out long seededLag, out long seededIndex);

        if (tracker.TryMarkBackfillNoProgressWarned(node.Endpoint))
        {
            KommanderMetrics.RecordBackfillNoProgressEpisode(host.PartitionId);
            if (deferred)
                logger.LogWarning(
                    "[{LocalEndpoint}/{PartitionId}/{State}] Backfill to {Endpoint} shipped {Ships} consecutive batches without any of its reported frontiers advancing ({Positions}); batches are now paced and anchored at the frontier (last anchor {Anchor}). It was seeded by a snapshot at index {SeededIndex} {SinceSeed:F0} s ago with a lag of {Lag} entries, so a further snapshot is deferred for {Remaining:F0} s while it closes that lag from the log",
                    host.LocalEndpoint, host.PartitionId, coreState.NodeState,
                    node.Endpoint, fruitlessShips, PeerPositions(node.Endpoint), anchor,
                    seededIndex, sinceSeed.TotalSeconds, seededLag, graceRemaining.TotalSeconds);
            else
                logger.LogWarning(
                    "[{LocalEndpoint}/{PartitionId}/{State}] Backfill to {Endpoint} shipped {Ships} consecutive batches without any of its reported frontiers advancing ({Positions}); batches are now paced and anchored at the frontier (last anchor {Anchor}), and the peer is offered a snapshot unless it already reaches the checkpoint",
                    host.LocalEndpoint, host.PartitionId, coreState.NodeState,
                    node.Endpoint, fruitlessShips, PeerPositions(node.Endpoint), anchor);
        }

        if (deferred)
        {
            KommanderMetrics.RecordBackfillNoProgressEscalationDeferred(host.PartitionId);
            return;
        }

        await EscalateRefusalToSnapshotAsync(node, SnapshotTransferTrigger.NoProgressProbe, anchor, fruitlessShips: fruitlessShips).ConfigureAwait(false);
    }

    /// <summary>
    /// Whether the no-progress probe must hold its escalation for <paramref name="endpoint"/> because
    /// a snapshot install was confirmed for it recently. The grace is
    /// <see cref="RaftConfiguration.BackfillNoProgressPauseCap"/> plus the time the follower needs to
    /// close the lag the install handed it (the leader's commit index at the install minus the
    /// installed index) at the commit rate this leader has sustained since the install, the whole
    /// bounded by <see cref="RaftConfiguration.BackfillSeededCatchUpGraceCap"/>. A rate that cannot
    /// be measured yet (under a second since the install) or a leader that has committed nothing
    /// since count as the bound: the cost of deferring a snapshot the follower turns out to need is
    /// a few minutes inside the retention window its own position holds; the cost of not deferring
    /// was an export, a transfer and a 90%-of-memory import that repeated the one before.
    /// A lapsed grace forgets the install record.
    /// </summary>
    private bool IsInsideSeededCatchUpGrace(string endpoint, out TimeSpan remaining, out TimeSpan sinceSeed, out long lag, out long seededIndex)
    {
        remaining = TimeSpan.Zero;
        sinceSeed = TimeSpan.Zero;
        lag = 0;
        seededIndex = -1;

        if (!tracker.TryGetSnapshotSeed(endpoint, out ReplicationTracker.SnapshotSeed seed))
            return false;

        TimeSpan cap = host.Configuration.BackfillSeededCatchUpGraceCap;
        if (cap <= TimeSpan.Zero)
        {
            tracker.ClearSnapshotSeed(endpoint);
            return false;
        }

        seededIndex = seed.Index;
        lag = Math.Max(0, seed.LeaderCommitIndex - seed.Index);
        sinceSeed = Stopwatch.GetElapsedTime(seed.Ticks, host.GetMonotonicTimestamp());
        if (sinceSeed < TimeSpan.Zero)
            sinceSeed = TimeSpan.Zero;

        TimeSpan catchUp;
        if (lag == 0)
            catchUp = TimeSpan.Zero;
        else
        {
            long committedSince = coreState.LocalCommittedIndex - seed.LeaderCommitIndex;
            double seconds = sinceSeed.TotalSeconds;
            if (seconds >= 1 && committedSince > 0)
            {
                double needed = lag / (committedSince / seconds);
                catchUp = needed >= cap.TotalSeconds ? cap : TimeSpan.FromSeconds(needed);
            }
            else
                catchUp = cap;
        }

        TimeSpan pauseCap = host.Configuration.BackfillNoProgressPauseCap;
        if (pauseCap < TimeSpan.Zero)
            pauseCap = TimeSpan.Zero;

        TimeSpan grace = pauseCap + catchUp;
        if (sinceSeed >= grace)
        {
            tracker.ClearSnapshotSeed(endpoint);
            return false;
        }

        remaining = grace - sinceSeed;
        return true;
    }

    /// <summary>
    /// The peer's reported positions for a log line: its commit frontier, durable frontier and
    /// contiguous presence frontier, each "none" when it has reported no such value.
    /// </summary>
    private string PeerPositions(string endpoint)
    {
        long commit = tracker.GetCommitFrontierOrDefault(endpoint, -1);
        string durable = tracker.TryGetDurableFrontier(endpoint, out long d) && d > 0 ? d.ToString() : "none";
        string present = tracker.TryGetPresenceFrontier(endpoint, out long p, out _) ? p.ToString() : "none";
        return $"peer commit {(commit >= 0 ? commit.ToString() : "none")}, durable {durable}, present {present}";
    }

    /// <summary>
    /// The leader's own bounds for a log line: its last checkpoint and the live-replica retention
    /// floor it is publishing this term ("none" when nothing constrains compaction, "unpublished"
    /// before its first heartbeat round of the term).
    /// </summary>
    private string LeaderBounds(long lastCheckpoint)
    {
        string floor;
        if (coreState.ReplicatedRetentionTerm != coreState.CurrentTerm)
            floor = "unpublished";
        else if (coreState.ReplicatedRetentionFloor == long.MaxValue || coreState.ReplicatedRetentionFloor <= 0)
            floor = "none";
        else
            floor = $"{coreState.ReplicatedRetentionFloor} (budget {coreState.ReplicatedRetentionBudget})";

        return $"leader checkpoint {lastCheckpoint}, retention floor {floor}";
    }

    /// <summary>
    /// True when the peer's freshest reported position — its durable frontier when it reports one,
    /// else its protocol commit frontier — is at or above <paramref name="index"/>, i.e. the peer
    /// itself attests to holding every entry through it. Rejection-ack raw maxima are deliberately
    /// not consulted: they sit above holes.
    /// </summary>
    private bool PeerReportsHolding(string endpoint, long index)
    {
        if (tracker.TryGetDurableFrontier(endpoint, out long durable) && durable > 0)
            return durable >= index;

        long committed = tracker.GetCommitFrontierOrDefault(endpoint, -1);
        return committed > 0 && committed >= index;
    }

    /// <summary>
    /// True when the peer's gap-aware commit frontier reaches <paramref name="index"/>: every entry
    /// through it is committed there and deliverable, so a snapshot taken at the index carries nothing
    /// the peer lacks. That frontier is the one report which proves it, and it is consulted alone.
    ///
    /// <para><b>The durable frontier must not be required as well.</b> It is the peer's synced
    /// position, built to trail its commit frontier by whatever its disk has not flushed yet (that lag
    /// is what keeps WAL retention off queued writes, see <see cref="ReplicationTracker"/>), and a
    /// snapshot cannot move it: the peer's disk does, and the install would need that same disk. When
    /// this method also demanded the durable frontier, a follower resuming from a 30-s pause with its
    /// commit and presence frontiers 73,000 entries past the checkpoint and its durable frontier 25
    /// entries under it was sent a NoProgressProbe snapshot it skipped on arrival as already covered by
    /// its apply cursor (CamusDB fault soak inst5, Kommander 1.13.4, 2026-11-06). The gate had the
    /// peer's positions in hand and started the export anyway.</para>
    ///
    /// <para><b>The presence frontier must not stand in for the commit frontier.</b> A peer that holds a
    /// range whose commit markers it lost (a restart) reports presence above the index and commit below
    /// it; the markers under the retention floor cannot be shipped, so for that peer the snapshot is the
    /// repair. Stricter than <see cref="PeerReportsHolding"/> in that sense: holding is not committing.</para>
    /// </summary>
    private bool PeerReportsCommittedThrough(string endpoint, long index)
    {
        long committed = tracker.GetCommitFrontierOrDefault(endpoint, -1);
        return committed > 0 && committed >= index;
    }

    /// <summary>
    /// Escalates one refused backfill attempt to a snapshot transfer (or records that no snapshot
    /// can be produced).
    ///
    /// <para><b>Why this lives at the choke point and not at a call site.</b> The escalation used to
    /// run only inside <c>HeartbeatDriver.SendHeartbeat</c>. The ack fast-path re-supply calls this
    /// sender too and discarded its result, so a peer whose refusals all arrived through acks was
    /// never offered a snapshot: the Caraxes soak wedged a healthy 3-voter cluster permanently that
    /// way — 24,253 refusals, zero snapshot attempts. Escalating here makes
    /// a refusal without an escalation impossible, from every present and future caller.</para>
    ///
    /// <para><b>Cost and pacing.</b> <see cref="SnapshotSender.CanAttempt"/> is checked first, so a
    /// refusal during an in-flight transfer or inside a failure backoff window costs two dictionary
    /// lookups and no WAL read. Only a compaction floor above zero escalates: a refusal caused by an
    /// uncommitted run on an uncompacted WAL has nothing to snapshot from and is repaired by the
    /// inherited-tail re-commit instead.</para>
    /// </summary>
    /// <summary>
    /// Escalates a follower that keeps refusing batches anchored on an entry this leader compacted.
    /// See <see cref="ReplicationTracker.RecordCompactedAnchorRefusal"/> for why no batch can repair
    /// it. The snapshot gates of <see cref="EscalateRefusalToSnapshotAsync"/> apply unchanged: a
    /// reported disk stall defers it, the sender's in-flight guard and backoff pace it, and a
    /// leader with no checkpoint has nothing to send.
    /// </summary>
    public Task EscalateCompactedAnchorRefusalAsync(RaftNode node, long anchor) =>
        EscalateRefusalToSnapshotAsync(node, SnapshotTransferTrigger.CompactedAnchorRefusal, anchor);

    /// <param name="node">The peer to seed.</param>
    /// <param name="trigger">Which path is escalating; carried on the transfer-start line and the snapshot status.</param>
    /// <param name="anchor">The anchor the refused or fruitless batch was read from.</param>
    /// <param name="firstAvailable">For a non-contiguous refusal, the first entry the read returned (-1 otherwise).</param>
    /// <param name="fruitlessShips">For the no-progress probe, the streak length (0 otherwise).</param>
    private async Task EscalateRefusalToSnapshotAsync(RaftNode node, SnapshotTransferTrigger trigger, long anchor, long firstAvailable = -1, int fruitlessShips = 0)
    {
        if (coreState.NodeState != RaftNodeState.Leader)
            return;

        // Never ship a snapshot to a peer whose disk is reporting a stall: the transfer cannot be
        // installed until the disk answers, so every chunk is buffered on the follower for the
        // length of the stall — the memory that OOM-killed a CamusDB follower in a slow-disk run, six
        // seconds after its heal, with the install still unwritten. The refusal is not lost: the
        // peer is below the floor, and the next refused heartbeat after its stall clears escalates. Also
        // reached from the memoized round batch, hence checked here rather than by the caller.
        if (tracker.IsReportingWalStall(node.Endpoint, out long stallAgeMs, out TimeSpan stalledFor))
        {
            KommanderMetrics.RecordSnapshotDeferredForWalStall(host.PartitionId);

            if (tracker.TryMarkWalStallSnapshotDeferralWarned(node.Endpoint))
                logger.LogWarning(
                    "[{LocalEndpoint}/{PartitionId}/{State}] Deferring the snapshot transfer to {Endpoint}: it sits below the WAL compaction floor but reports a durable-write stall of {AgeMs} ms (for {StalledFor:F1} s so far). A transfer cannot be installed until its disk answers and would only be buffered there; it is retried on the first refused heartbeat after the stall clears",
                    host.LocalEndpoint, host.PartitionId, coreState.NodeState, node.Endpoint, stallAgeMs, stalledFor.TotalSeconds);
            else if (logger.IsEnabled(LogLevel.Debug))
                logger.LogDebug(
                    "[{LocalEndpoint}/{PartitionId}/{State}] Snapshot transfer to {Endpoint} still deferred: durable-write stall {AgeMs} ms",
                    host.LocalEndpoint, host.PartitionId, coreState.NodeState, node.Endpoint, stallAgeMs);

            return;
        }

        if (!snapshotSender.CanAttempt(node.Endpoint))
            return;

        long lastCheckpoint = await wal.GetLastCheckpointAsync().ConfigureAwait(false);
        if (lastCheckpoint <= 0)
            return;

        // A snapshot at the checkpoint repairs a peer that is missing something at or below it. A peer
        // whose own commit frontier already reaches the checkpoint holds everything the snapshot would
        // carry, so the transfer can only cost: a whole-partition export here, every chunk on the wire,
        // and an install the receiver has to recognise as redundant. The streaks behind an escalation
        // are built from acks that lag exactly such a peer — a follower delivering a large backfill in
        // one executor turn stops acknowledging while it does, and a follower resuming from a pause
        // answers every batch shipped during it with the frontier it had before — so without this check
        // a follower far past the checkpoint gets a snapshot. Whatever still keeps it from converging
        // lies above the checkpoint, where the log is retained and shipping it is the repair, or on its
        // own disk, which no snapshot can flush: the peer's durable frontier is deliberately not part of
        // this test (see PeerReportsCommittedThrough). The hold is counted, and for the no-progress probe
        // it is logged once per episode: the episode's Warning promised a snapshot "unless the peer
        // already reaches the checkpoint", and the log must say which it was.
        if (PeerReportsCommittedThrough(node.Endpoint, lastCheckpoint))
        {
            KommanderMetrics.RecordSnapshotWithheldPeerReachesCheckpoint(host.PartitionId);

            if (trigger == SnapshotTransferTrigger.NoProgressProbe && logger.IsEnabled(LogLevel.Information) && tracker.TryMarkBackfillNoProgressCheckpointHoldLogged(node.Endpoint))
                logger.LogInformation(
                    "[{LocalEndpoint}/{PartitionId}/{State}] No snapshot for {Endpoint} after {Ships} fruitless batches (last anchor {Anchor}): its commit frontier already reaches this leader's checkpoint {Checkpoint} ({Positions}), so a transfer would carry nothing it lacks. What keeps it from converging is above the checkpoint, where the log is the repair, or on its own disk, which no snapshot can flush",
                    host.LocalEndpoint, host.PartitionId, coreState.NodeState, node.Endpoint, fruitlessShips, anchor, lastCheckpoint, PeerPositions(node.Endpoint));
            else if (logger.IsEnabled(LogLevel.Debug))
                logger.LogDebug(
                    "[{LocalEndpoint}/{PartitionId}/{State}] Not escalating {Trigger} to a snapshot for {Endpoint}: its commit frontier already reaches the checkpoint {Checkpoint} ({Positions})",
                    host.LocalEndpoint, host.PartitionId, coreState.NodeState, trigger, node.Endpoint, lastCheckpoint, PeerPositions(node.Endpoint));

            return;
        }

        bool p0System = host.PartitionId == RaftSystemConfig.SystemPartition && host.SystemStateTransfer is not null;
        if (host.PartitionStateTransfer is not null || host.StateMachineTransfer is not null || p0System)
        {
            // The in-flight guard inside TrySend prevents duplicate transfers; the postToExecutor
            // callback advances the follower's recorded frontier once it confirms installation.
            // LastIncludedTerm is the term at the checkpoint index (may be -1 when compacted away,
            // in which case the receiver falls back to its own matching rules).
            long lastIncludedTerm = await wal.GetAnyTermAtAsync(lastCheckpoint).ConfigureAwait(false);
            snapshotSender.TrySend(node, lastCheckpoint, coreState.CurrentTerm, lastIncludedTerm, trigger, EscalationDetail(node.Endpoint, trigger, anchor, firstAvailable, fruitlessShips, lastCheckpoint));
        }
        else
        {
            // The follower needs a snapshot and none can be produced. Record the condition (one
            // Warning per episode, queryable via GetSnapshotStatuses) so an operator can see it
            // and register a transfer — a silent skip here is how a peer gets stranded with no
            // evidence anywhere.
            snapshotSender.ReportUnproducible(node);
        }
    }

    /// <summary>
    /// Called when a follower has acknowledged (or rejected) an AppendLogs request.
    /// On <see cref="RaftOperationStatus.Success"/> advances <c>matchIndex</c> and
    /// <c>nextIndex</c> for the peer and immediately ships the next bounded backfill
    /// batch if the follower is still behind, so convergence does not wait a full heartbeat
    /// interval per batch.
    /// On <see cref="RaftOperationStatus.LogMismatch"/> backtracks <c>nextIndex</c> using
    /// <c>max(1, min(nextIndex-1, followerMax+1))</c>, which always steps back
    /// at least one position even when the follower's max equals the anchor we sent.
    /// </summary>
    /// <param name="endpoint"></param>
    /// <param name="timestamp"></param>
    /// <param name="status"></param>
    /// <param name="committedIndex"></param>
    /// <param name="responseTerm">
    /// The term the acknowledging follower stamped on its reply. A follower ACK is only meaningful to
    /// the node that is currently the leader of that term; a delayed ACK from an earlier term must not
    /// repopulate progress/backfill/startCommitIndexes state after a step-down or term change. A value
    /// &lt; 0 means "not set" (legacy / in-process / test callers) and bypasses the fence, mirroring
    /// <see cref="CompleteWalOperationAsync"/>.
    /// </param>
    /// <summary>
    /// The numbers that justify an escalation, for the transfer-start line: what the trigger saw
    /// (the anchor, the first entry the read returned, the fruitless streak), the peer's reported
    /// positions, and the leader's own bounds. Built only once the escalation has passed every gate
    /// and a transfer is about to start, so a refusal storm costs no string.
    /// </summary>
    private string EscalationDetail(string endpoint, SnapshotTransferTrigger trigger, long anchor, long firstAvailable, int fruitlessShips, long lastCheckpoint)
    {
        string cause = trigger switch
        {
            SnapshotTransferTrigger.NonContiguousBackfill =>
                $"the backfill anchored at {anchor} could only be read from {firstAvailable}: no entry exists at the anchor on this leader",
            SnapshotTransferTrigger.EmptyBackfillRead =>
                $"the backfill anchored at {anchor} read nothing: this leader's log holds nothing it can ship from there",
            SnapshotTransferTrigger.NoProgressProbe =>
                $"{fruitlessShips} consecutive batches (last anchor {anchor}) were acknowledged without any of the peer's reported frontiers advancing; the log serves the anchor, shipping does not move the peer",
            SnapshotTransferTrigger.CompactedAnchorRefusal =>
                $"the peer keeps rejecting batches anchored at {anchor}, an entry this leader compacted, so no batch can carry a verifiable anchor",
            _ => trigger.ToString(),
        };

        return $"{cause}; {PeerPositions(endpoint)}; {LeaderBounds(lastCheckpoint)}";
    }

    /// <summary>
    /// True when at least one peer is a voter. Replaces LINQ <c>Any</c> with a plain loop on
    /// paths that run per propose/commit — the capturing lambda allocated a closure per call.
    /// </summary>
    public bool HasVoterPeer()
    {
        IReadOnlyList<RaftNode> nodes = host.Nodes;
        for (int i = 0; i < nodes.Count; i++)
        {
            if (host.IsVoter(nodes[i].Endpoint))
                return true;
        }

        return false;
    }
}
