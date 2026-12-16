using System.Diagnostics;
using Kommander.Communication.Grpc;
using Kommander.Data;
using Kommander.Diagnostics;
using Kommander.Logging;
using Kommander.Scheduling;
using Kommander.System;
using Kommander.Time;
using Kommander.WAL.Data;
using Microsoft.Extensions.Logging;

namespace Kommander.Consensus;

/// <summary>
/// The second half of every write: routing a durable WAL completion back to whichever operation
/// enqueued it — a leader propose, commit or rollback, or a follower append.
///
/// <para><b>Why writes are split in two.</b> The partition executor is single-threaded, so the
/// enqueue side cannot wait for durability without stalling the very acks the write needs to reach
/// quorum. The pending-operation record carries the reply correlation across the gap, and this type
/// is where the ticket is finally resolved and committed entries are delivered.</para>
///
/// <para><b>Fences, not assertions.</b> Completions can arrive for a superseded term, the wrong
/// partition, an inverted range, or an operation that no longer exists — all normal after a
/// step-down. Each is discarded rather than trusted; a stale completion that slipped through would
/// advance the commit frontier on behalf of a term this node no longer leads.</para>
///
/// <para><b>The follower ack reports the gap-aware commit frontier, never the raw batch max.</b>
/// The unanchored live-propose path can leave a lone high entry over a hole, and advertising that
/// id would make the leader read the follower as caught up and stop repairing the missing prefix —
/// a permanently stranded replica. Pinned by
/// <c>TestFollowerAckReportsCommitFrontier</c>.</para>
///
/// <para><b>Concurrency.</b> Invoked only on the partition executor thread; holds no locks by
/// design.</para>
/// </summary>
internal sealed class WalCompletionRouter
{
    private readonly IRaftPartitionHost host;
    private readonly IRaftWalFacade wal;
    private readonly RaftPartitionCoreState coreState;
    private readonly ProposalRegistry proposals;
    private readonly LogApplicator applier;
    private readonly FollowerApplyLane applyLane;
    private readonly BackfillSender sender;
    private readonly IRaftOperationReplySink replySink;
    private readonly ILogger<IRaft> logger;

    /// <summary>
    /// Abandons an unpublished promotion when its barrier cannot complete. Injected because the
    /// revert is a leadership transition owned by the core, not a completion concern.
    /// </summary>
    private readonly Func<string, Task> revertUnpublishedPromotionAsync;

    /// <summary>
    /// Completes a proposal whose quorum was just reached (<see cref="ReplicationAckProcessor.CompleteQuorum"/>).
    /// Needed here for a proposal fanned out before its local write: when both followers ack first, it is
    /// the leader's own propose completion that makes the quorum.
    /// </summary>
    private readonly Func<RaftProposalQuorum, HLCTimestamp, long, bool> completeQuorum;

    public WalCompletionRouter(
        IRaftPartitionHost host,
        IRaftWalFacade wal,
        RaftPartitionCoreState coreState,
        ProposalRegistry proposals,
        LogApplicator applier,
        FollowerApplyLane applyLane,
        BackfillSender sender,
        IRaftOperationReplySink replySink,
        ILogger<IRaft> logger,
        Func<string, Task> revertUnpublishedPromotionAsync,
        Func<RaftProposalQuorum, HLCTimestamp, long, bool> completeQuorum)
    {
        this.host = host;
        this.wal = wal;
        this.coreState = coreState;
        this.proposals = proposals;
        this.applier = applier;
        this.applyLane = applyLane;
        this.sender = sender;
        this.replySink = replySink;
        this.logger = logger;
        this.revertUnpublishedPromotionAsync = revertUnpublishedPromotionAsync;
        this.completeQuorum = completeQuorum;
    }

    private void CompleteReply(ulong? correlationId, RaftResponse response)
    {
        if (correlationId is not null)
            replySink.TryComplete(correlationId.Value, response);
    }

    public async Task CompleteWalOperationAsync(RaftWalCompletion? completion)
    {
        if (completion is null)
            return;

        // ── Partition fence ────────────────────────────────────────────────────
        // A completion for a different partition must never drive our state machine.
        // This can happen during the transition period if a completion is mis-routed.
        if (completion.PartitionId != host.PartitionId)
        {
            logger.LogWarning(
                "[{LocalEndpoint}/{PartitionId}/{State}] WAL completion for partition {CompletionPartition} delivered to partition {HostPartition}; discarding stale completion.",
                host.LocalEndpoint, host.PartitionId, coreState.NodeState,
                completion.PartitionId, host.PartitionId);
            KommanderMetrics.StaleCompletionsTotal.Add(1,
                new KeyValuePair<string, object?>("reason", "partition_mismatch"));
            return;
        }

        // ── Durable presence advance ───────────────────────────────────────────
        // The success-side twin of the failed-write repair below, and before the fences for the
        // same reason: a write that reached the disk is a fact about this node's disk whatever
        // term submitted it or whether anything still tracks it. The published commit index
        // (IRaftWalFacade.GetDurableCommitIndex) is gated on this frontier, so a fenced success
        // that skipped it would pin what this node publishes below the truth for the rest of the
        // run. Reads the written ids, not MaxLogIndex, whose meaning varies by operation type.
        if (completion.Status == RaftOperationStatus.Success && completion.MinLogIndex >= 0)
        {
            wal.MarkDurablyWritten(completion.MinLogIndex, completion.WrittenMaxLogIndex, completion.SparseLogIds);

            // The resolution twin: a commit marker that rode sync-off is written but not yet on
            // disk, so it must not count toward the frontier this node reports as durable — even
            // when it lands below resolutions an earlier synced write already carried. The exact
            // resolved ids go with it, because the written resolution frontier must not certify an
            // id from the span alone.
            wal.MarkResolutionWritten(
                completion.ResolvedMinLogIndex, completion.ResolvedMaxLogIndex,
                completion.ResolvedSparseLogIds, completion.Synced);
        }

        // ── Failed-write frontier repair ───────────────────────────────────────
        // Runs BEFORE the term and pending fences: a failed WAL write is a fact about this
        // node's disk regardless of which term submitted it or whether the operation is still
        // tracked. The enqueue path advanced the presence/commit frontiers optimistically when
        // this operation was queued; on failure they must stop certifying the failed range
        // (election freshness and heartbeat acks read them), so the repair cannot live in a
        // handler a fence might discard on the way there.
        if (completion.Status != RaftOperationStatus.Success && completion.MinLogIndex >= 0)
        {
            // Only the frontiers this op's enqueue path actually advanced: proposes advance
            // presence (new rows), commits advance the commit frontier (resolutions), follower
            // appends advance both; rollbacks re-write already-present ids and advance neither. A
            // follower append can carry commit markers over rows that are already on disk, so the repair
            // gets the exact entries and lowers presence only below one the disk lacks.
            (bool regressPresence, bool regressCommit) = completion.OperationType switch
            {
                WALWriteOperationType.LeaderPropose => (true, false),
                WALWriteOperationType.LeaderCommit => (false, true),
                WALWriteOperationType.FollowerAppend => (true, true),
                _ => (false, false)
            };

            if (regressPresence || regressCommit)
                await wal.RegressFrontiersAfterFailedWriteAsync(
                    completion.MinLogIndex, completion.MaxLogIndex, regressPresence, regressCommit, completion.FailedEntries).ConfigureAwait(false);
        }

        // ── Publish hold release ───────────────────────────────────────────────
        // A follower append held the published commit index below the lowest unresolved id it
        // writes, because the disk can hold another term's row there until the write lands. The
        // write has now landed or failed. Released AFTER both blocks above: on a failure the repair
        // has lowered the commit frontier, so the refresh cannot cover the row the disk still
        // holds; on a success the durable advance is already recorded. Before the fences, for the
        // reason the durable advance gives: a hold that a fenced completion never released would
        // pin the published index for the rest of the run.
        wal.ReleasePublishHold(completion.OperationId);

        // ── Term fence ─────────────────────────────────────────────────────────
        // A completion submitted when the node was in an earlier term must not
        // advance state after a leadership or followership change.  Term -1 means
        // "not set" (legacy / test paths) and bypasses the fence.
        //
        // The fence discards the STATE transition, never the CLIENT. The pending entry
        // carries the reply correlation of the Ask that submitted the operation, and this
        // completion is that operation's only completion — dropping the entry without
        // answering orphans the caller forever, because the propose path has no other
        // resolution channel and callers above have no timeout of their own. That orphan
        // was the Caraxes run-H stall: a leader deposed by post-SIGSTOP term confusion
        // fenced its in-flight proposes here, every caller behind them hung with no
        // response and no timeout, and the closed-loop workload starved the whole cluster
        // while health stayed green. Fail the reply with ProposalOutcomeUnknown so the caller
        // learns the outcome is indeterminate (the entry is appended and may still commit via
        // the next leader's §5.4.2 inherited commit) and can retry against the current leader.
        if (completion.Term >= 0 && completion.Term != coreState.CurrentTerm)
        {
            logger.LogWarning(
                "[{LocalEndpoint}/{PartitionId}/{State}] WAL completion for term {CompletionTerm} delivered in term {CurrentTerm}; discarding stale completion (op {OperationId}).",
                host.LocalEndpoint, host.PartitionId, coreState.NodeState,
                completion.Term, coreState.CurrentTerm, completion.OperationId);
            if (proposals.TryTakePending(completion.OperationId, out Scheduling.RaftPendingWalOperation? stalePending))
            {
                CompleteReply(stalePending.ReplyCorrelationId, new(RaftResponseType.None, RaftOperationStatus.ProposalOutcomeUnknown, 0L));
                proposals.ReturnPending(stalePending);
            }
            KommanderMetrics.StaleCompletionsTotal.Add(1,
                new KeyValuePair<string, object?>("reason", "term_mismatch"));
            return;
        }

        // ── Log-range validation ───────────────────────────────────────────────
        // Same no-orphan rule as the term fence: the malformed envelope is discarded,
        // but its pending entry must still answer the caller — this is the operation's
        // only completion.
        if (completion.MinLogIndex >= 0 && completion.MaxLogIndex >= 0 && completion.MinLogIndex > completion.MaxLogIndex)
        {
            logger.LogWarning(
                "[{LocalEndpoint}/{PartitionId}/{State}] WAL completion op {OperationId} has inverted log range [{Min},{Max}]; discarding.",
                host.LocalEndpoint, host.PartitionId, coreState.NodeState,
                completion.OperationId, completion.MinLogIndex, completion.MaxLogIndex);
            if (proposals.TryTakePending(completion.OperationId, out Scheduling.RaftPendingWalOperation? invalidPending))
            {
                CompleteReply(invalidPending.ReplyCorrelationId, new(RaftResponseType.None, RaftOperationStatus.Errored, 0L));
                proposals.ReturnPending(invalidPending);
            }
            return;
        }

        // ── Pending-operation fence ────────────────────────────────────────────
        // Use the envelope OperationId (authoritative) as the lookup key.
        // All operation types that carry per-operation data in pending (leader and
        // follower paths) require the pending entry: a completion for an operation
        // that was never registered — or was already processed — must not drive
        // further state transitions; that would create orphaned proposals and
        // mis-routed client replies.  Only Compaction is fire-and-forget.
        bool found = proposals.TryTakePending(completion.OperationId, out RaftPendingWalOperation? pending);

        if (!found && completion.OperationType is
            WALWriteOperationType.LeaderPropose or
            WALWriteOperationType.LeaderCommit or
            WALWriteOperationType.LeaderRollback or
            WALWriteOperationType.FollowerAppend)
        {
            logger.LogWarning(
                "[{LocalEndpoint}/{PartitionId}/{State}] WAL completion op {OperationId} ({Type}) is not in pendingWalOperations; discarding unknown/superseded completion.",
                host.LocalEndpoint, host.PartitionId, coreState.NodeState,
                completion.OperationId, completion.OperationType);
            return;
        }

        // ── Min-log cross-check against pending entry ──────────────────────────
        // The envelope's MinLogIndex is the minimum of what the WAL PLANNED (FairWalScheduler builds
        // the completion over op.Logs), while pending.Logs is the batch as RECEIVED. The two differ
        // legitimately: RaftWriteAhead.EnqueueProposeOrCommit skips a stale Proposed copy of an id
        // this node already resolved, which is exactly what a proposal retry or an overlapping
        // backfill batch carries after a gap. Requiring equality treated every such batch as a
        // mix-up and discarded its completion: the follower never acked it, never ran the fast-path
        // apply, and the leader kept backfilling a peer whose acks it would never see (Caraxes
        // bank-rebase soaks: dozens of these discards per minute on every follower, each a lost
        // quorum ack). A genuine mix-up is an envelope whose min sits BELOW anything the batch
        // carried, or names an id the batch never held — only that is discarded.
        if (pending?.Logs is { Count: > 0 } pendingLogs && completion.MinLogIndex >= 0)
        {
            // Indexed loop, not Enumerable.Min: this runs on every WAL completion (propose,
            // commit, rollback, follower append) and the LINQ path boxes the list enumerator.
            long actualMin = pendingLogs[0].Id;
            bool envelopeMinInBatch = pendingLogs[0].Id == completion.MinLogIndex;
            for (int i = 1; i < pendingLogs.Count; i++)
            {
                if (pendingLogs[i].Id < actualMin)
                    actualMin = pendingLogs[i].Id;
                if (pendingLogs[i].Id == completion.MinLogIndex)
                    envelopeMinInBatch = true;
            }

            if (completion.MinLogIndex < actualMin || !envelopeMinInBatch)
            {
                logger.LogWarning(
                    "[{LocalEndpoint}/{PartitionId}/{State}] WAL completion op {OperationId} min-log-index mismatch: envelope {EnvelopeMin} is not an id of the pending batch (batch min {ActualMin}); discarding.",
                    host.LocalEndpoint, host.PartitionId, coreState.NodeState,
                    completion.OperationId, completion.MinLogIndex, actualMin);
                // The pending entry was already taken above; this is its only completion, so
                // the caller must be answered before the entry is dropped (no-orphan rule).
                CompleteReply(pending?.ReplyCorrelationId, new(RaftResponseType.None, RaftOperationStatus.Errored, 0L));
                if (pending is not null)
                    proposals.ReturnPending(pending);
                return;
            }
        }

        // ── Commit markers that failed earlier ─────────────────────────────────
        // This store accepted a write again, so a leader writes the markers it lost. Before the
        // dispatch on purpose: the completion of a checkpoint's propose enqueues the checkpoint's own
        // marker, and the last checkpoint rises only when the markers below it are in the log first.
        if (applier.HasUnwrittenMarkers
            && completion.Status == RaftOperationStatus.Success
            && completion.MinLogIndex >= 0
            && coreState.NodeState == RaftNodeState.Leader)
            await applier.RewriteUnwrittenMarkersAsync().ConfigureAwait(false);

        switch (completion.OperationType)
        {
            case WALWriteOperationType.LeaderPropose:
                await CompleteLeaderPropose(completion, pending).ConfigureAwait(false);
                break;

            case WALWriteOperationType.LeaderCommit:
                await CompleteLeaderCommit(completion, pending).ConfigureAwait(false);
                break;

            case WALWriteOperationType.LeaderRollback:
                await CompleteLeaderRollback(completion, pending).ConfigureAwait(false);
                break;

            case WALWriteOperationType.FollowerAppend:
                await CompleteFollowerAppend(completion, pending).ConfigureAwait(false);
                break;

            case WALWriteOperationType.HardState:
                await CompleteHardState(completion, pending).ConfigureAwait(false);
                break;

            case WALWriteOperationType.HlcFloor:
                if (completion.Status != RaftOperationStatus.Success)
                {
                    logger.LogWarning(
                        "[{LocalEndpoint}/{PartitionId}/{State}] HLC high-water write for {Value} was rejected by the storage engine ({Status}); the bound stays in memory and the next observation retries",
                        host.LocalEndpoint, host.PartitionId, coreState.NodeState, completion.MetadataValue, completion.Status);
                    wal.NoteHlcFloorWriteFailed(completion.MetadataValue);
                }
                break;

            case WALWriteOperationType.AcknowledgedPresence:
                // Fire-and-forget like the HLC floor: the correction exists to keep a crash from
                // reporting a failed range as lost acknowledged entries, so a rejected one is worth a
                // line — the next log-carrying batch on the partition records the frontier anyway.
                if (completion.Status != RaftOperationStatus.Success)
                    logger.LogWarning(
                        "[{LocalEndpoint}/{PartitionId}/{State}] Acknowledged-presence correction was rejected by the storage engine ({Status}); the next batch on this partition records the frontier",
                        host.LocalEndpoint, host.PartitionId, coreState.NodeState, completion.Status);
                break;

            case WALWriteOperationType.Compaction:
            default:
                CompleteReply(pending?.ReplyCorrelationId, RaftResponseStatic.NoneResponse);
                break;
        }

        // Return the drained metadata object to the pool. Only reached on the main completion path
        // (rare error early-returns above simply let their entry be collected); the entry was already
        // removed from the dictionary at the fence above, and each op completes once, so there is no
        // double-return. The Complete* handlers have finished reading `pending` by here.
        if (found && pending is not null)
            proposals.ReturnPending(pending);
    }

    /// <summary>
    /// Completes a hard-state write. The term and vote were adopted in memory when the write was queued;
    /// what waited for durability is the continuation the pending record carries (a vote reply must not
    /// leave this node before the vote is on disk, or a crash could let it vote twice in the term). A
    /// failed write runs the continuation with false so the vote is withheld; a fire-and-forget adoption
    /// write only logs its failure, exactly as the synchronous path tolerated it.
    /// </summary>
    private async Task CompleteHardState(RaftWalCompletion completion, RaftPendingWalOperation? pending)
    {
        bool persisted = completion.Status == RaftOperationStatus.Success;

        if (!persisted)
            logger.LogWarning(
                "[{LocalEndpoint}/{PartitionId}/{State}] Hard-state write for term {Term} was rejected by the storage engine ({Status}); the term stays adopted in memory{Vote}",
                host.LocalEndpoint, host.PartitionId, coreState.NodeState, completion.Term, completion.Status,
                pending?.OnHardStatePersisted is null ? "" : " and the vote that waited on it is withheld");

        if (pending?.OnHardStatePersisted is { } continuation)
            await continuation(persisted).ConfigureAwait(false);
    }

    /// <summary>
    /// Completes a leader propose WAL write by broadcasting the proposed entries to all peers.
    /// <para>
    /// The live-replication broadcast deliberately carries no Log Matching anchors. A follower that
    /// is transiently behind (e.g. a node still catching up during a concurrent join) would reject
    /// an anchored live proposal with <see cref="RaftOperationStatus.LogMismatch"/>, but the
    /// live-proposal quorum path has no recovery for a rejected proposal — it simply never reaches
    /// quorum and times out (<c>ProposalTimeout</c>), and under load this livelocks. Log Matching is
    /// therefore enforced only on the backfill path, which has <c>nextIndex</c> backtracking to
    /// recover; the leader never ships a non-contiguous live batch, so contiguity holds by
    /// construction on this path.
    /// </para>
    /// </summary>
    private async Task CompleteLeaderPropose(RaftWalCompletion completion, RaftPendingWalOperation? pending)
    {
        RoundStageInstrumentation.Record(RoundStage.LeaderWalCompletion, completion.DurableStageTicks);
        long fanoutStartTicks = RoundStageInstrumentation.Stamp();

        HLCTimestamp ticketId = pending?.TicketId ?? HLCTimestamp.Zero;
        List<RaftLog> logs = pending?.Logs ?? [];
        bool autoCommit = pending?.AutoCommit ?? false;

        // Fanned out when the write was queued (RaftConfiguration.FanOutBeforeLocalWrite): the peers
        // have the batch already, and all that is left is the leader's own vote.
        if (pending is { FannedOutBeforeWrite: true, Proposal: { } fannedOut })
        {
            await CompleteProposeFannedOutEarly(completion, pending, fannedOut, ticketId).ConfigureAwait(false);
            return;
        }

        if (completion.Status != RaftOperationStatus.Success)
        {
            // The promotion-barrier no-op failed to even persist locally: the barrier can never
            // commit, so the unpublished leadership must be abandoned rather than held open.
            if (coreState.LeadershipBarrierTicket != HLCTimestamp.Zero && ticketId == coreState.LeadershipBarrierTicket && coreState.NodeState == RaftNodeState.Leader)
                await revertUnpublishedPromotionAsync($"barrier propose failed ({completion.Status})").ConfigureAwait(false);

            CompleteReply(pending?.ReplyCorrelationId, new(RaftResponseType.None, completion.Status, ticketId));
            return;
        }

        // Leader-state fence. The term fence upstream only catches step-downs that bumped the
        // term; a voluntary same-term step-down (leadership transfer, step-down notice) leaves
        // the term unchanged, so a propose completion racing it lands here with this node already
        // a Follower. Running the fan-out anyway would broadcast AppendLogs from a non-leader —
        // peers adopt the sender as the term's leader again, its acks are then dropped by the
        // ack processor's leader fence ("Ignoring stale CompleteAppendLogs", on repeat in the
        // Caraxes run-H logs), and the proposal can never resolve because the transfer already
        // cleared the quorum ledger. Answer the caller and stop; same no-orphan rule as the
        // fences in CompleteWalOperationAsync.
        if (coreState.NodeState != RaftNodeState.Leader)
        {
            logger.LogWarning(
                "[{LocalEndpoint}/{PartitionId}/{State}] Propose completion for ticket {Ticket} landed after a same-term step-down; failing the caller instead of fanning out.",
                host.LocalEndpoint, host.PartitionId, coreState.NodeState, ticketId);
            CompleteReply(pending?.ReplyCorrelationId, new(RaftResponseType.None, RaftOperationStatus.ProposalOutcomeUnknown, 0L));
            return;
        }

        // StartTicks = the local registration tick. Retry/prune ages measure against it (monotonic),
        // while the HLC ticket stays the proposal's identity — an HLC age freezes under skew.
        RaftProposalQuorum proposalQuorum = RaftProposalQuorumPool.Rent(logs, autoCommit, ticketId, host.GetMonotonicTimestamp());

        // Register the local leader as a voter participant and mark it completed immediately.
        // Must be done via AddExpectedNodeCompletion so MarkNodeCompleted (which now only
        // updates existing keys) correctly counts the self-vote in the quorum denominator.
        proposalQuorum.AddExpectedNodeCompletion(host.LocalEndpoint);
        proposalQuorum.MarkNodeCompleted(host.LocalEndpoint);

        AppendLogsGrpcLogCache? grpcLogCache = logs.Count > 0 ? new() : null;

        // Recorded while the loop already visits every peer, so the single-voter check below
        // does not re-scan host.Nodes with a closure-allocating LINQ Any on every propose.
        bool hasVoterPeer = false;

        foreach (RaftNode node in host.Nodes)
        {
            if (node.Endpoint == host.LocalEndpoint)
                throw new RaftException("Corrupted nodes");

            // Learners receive log entries for catch-up but must not count toward quorum.
            // Only add voters to the quorum set; AppendLogToNode is called for all nodes.
            if (host.IsVoter(node.Endpoint))
            {
                hasVoterPeer = true;
                proposalQuorum.AddExpectedNodeCompletion(node.Endpoint);
            }
            sender.AppendLogToNode(node, ticketId, logs, grpcLogCache: grpcLogCache);
        }

        if (!proposals.TryAdd(ticketId, proposalQuorum))
        {
            CompleteReply(pending?.ReplyCorrelationId, new(RaftResponseType.None, RaftOperationStatus.Errored, HLCTimestamp.Zero));
            return;
        }

        // Round stages (off by default). Stamped after TryAdd: an ack cannot find the proposal
        // before this point, so the stamp is in place before the replication stage can end.
        if (fanoutStartTicks != 0)
        {
            long fanoutDoneTicks = RoundStageInstrumentation.Stamp();
            RoundStageInstrumentation.Record(RoundStage.LeaderFanout, fanoutStartTicks, fanoutDoneTicks);
            proposalQuorum.FanoutStageTicks = fanoutDoneTicks;
        }

        if (logger.IsEnabled(LogLevel.Debug))
            logger.LogDebugProposedLogs(host.LocalEndpoint, host.PartitionId, coreState.NodeState, ticketId, string.Join(',', logs.Select(x => x.Id.ToString())));

        bool singleVoterCommitsAtQuorum = false;

        // Single-voter leader (no voter peers): the self-completion above already satisfies
        // quorum, but no voter ack will arrive to drive CompleteAppendLogsAsync. Drive the
        // Completed → (auto)commit transition here. Guarded to voter-only peers so learner-only
        // peers (which never ack for quorum) don't silently prevent single-voter commit.
        if (!hasVoterPeer)
        {
            proposalQuorum.SetState(RaftProposalState.Completed);

            if (!autoCommit)
            {
                // Manual two-phase: the public ReplicateLogs(autoCommit:false) caller awaits the
                // propose phase on this waiter, and the multi-voter path releases it from
                // ReplicationAckProcessor.CompleteQuorum when the quorum ack lands. Here the
                // self-vote is the whole quorum, so this completion IS propose-quorum-durable and
                // the release belongs here: no ack will ever arrive to do it. Without it the
                // ticket sits Completed in the registry and the caller blocks until
                // ProposalTimeout (the event-driven wait no longer polls CheckTicketCompletion,
                // which reported {AutoCommit:false, Completed} as Committed and so masked this on
                // the old poll path). The later CommitLogs/RollbackLogs fire
                // CompleteWaiterOnSuccess/FailWaiter again; both are no-ops on a completed waiter,
                // exactly as on the multi-voter path.
                logger.LogInfoProposalNoAutoCommit(host.LocalEndpoint, host.PartitionId, coreState.NodeState, ticketId);
                proposals.CompleteWaiterOnSuccess(proposalQuorum, proposalQuorum.LastLogIndex, ProposalReplySite.ManualProposeQuorum);
            }
            else
            {
                // A single-voter leader is its own quorum, so the propose fsync that just
                // completed already made the entry quorum-durable: the fast path applies here too.
                proposals.TryReleaseTicketOnQuorumDurable(proposalQuorum);

                WALWriteOperation commitOperation = wal.EnqueueCommit(proposalQuorum.Logs);
                Scheduling.RaftPendingWalOperation pendingFollowUpCommit = proposals.RentPending();
                pendingFollowUpCommit.Proposal = proposalQuorum;
                pendingFollowUpCommit.TicketId = ticketId;

                // Same as the multi-voter quorum step: on the fast path the commit takes effect in
                // this operation, and the marker write only records it in the store.
                singleVoterCommitsAtQuorum = proposals.CommitsAtQuorum(proposalQuorum);
                pendingFollowUpCommit.CommittedAtQuorum = singleVoterCommitsAtQuorum;

                proposals.TrackPending(commitOperation.OperationId, pendingFollowUpCommit);
            }
        }

        // The caller is answered before the commit is applied, as it was when the apply waited for
        // the marker: the answer names the ticket, and the ticket is already released.
        CompleteProposeAccepted(pending?.ReplyCorrelationId, proposalQuorum, ticketId);

        if (singleVoterCommitsAtQuorum)
            await CommitAtQuorumAsync(proposalQuorum, ticketId).ConfigureAwait(false);
    }

    /// <summary>
    /// Answers the caller of an accepted proposal with its ticket and with the task that completes
    /// when the ticket is released.
    ///
    /// <para><b>Why the waiter travels with the answer.</b> The caller used to learn only the ticket
    /// here and then ask the executor for the waiter (<c>GetTicketWaiterTask</c>): a second request
    /// per proposal, which waited in the client queue behind whatever this turn went on to do. On a
    /// single-voter partition this turn releases the ticket and then applies the batch, so the caller
    /// learned of a release 0.7 ms after it happened (0.99 ms round, 110 entries). The waiter is
    /// taken here, in the turn that knows the proposal is registered, and the caller resumes when
    /// the ticket is released.</para>
    ///
    /// <para>The task belongs to this ticket for good: a pooled proposal that is reused gets a new
    /// one, and the old one is completed first.</para>
    /// </summary>
    private void CompleteProposeAccepted(ulong? correlationId, RaftProposalQuorum proposal, HLCTimestamp ticketId)
    {
        if (correlationId is null)
            return;

        // Round stages (off by default): marked before the answer, because the caller's continuation
        // may run at once on another thread and take this stamp.
        RoundStageInstrumentation.MarkWaiterFetched(host.PartitionId, ticketId);

        CompleteReply(correlationId, new(RaftResponseType.None, RaftOperationStatus.Success, ticketId, proposal.WaiterSource?.Task));
    }

    /// <summary>
    /// Completes the leader's own write of a proposal that was sent to the peers when the write was
    /// queued (<see cref="LogReplicator"/>, <see cref="RaftConfiguration.FanOutBeforeLocalWrite"/>).
    /// A durable write counts the leader's vote, and completes the quorum when the followers' acks
    /// came first. The caller's <c>ReplicateLogs</c> is answered here, as on the serial path.
    ///
    /// <para><b>Answers that differ from the serial path.</b> A failed local write, or a completion
    /// that finds the proposal no longer registered (a step-down cleared it) or this node no longer
    /// leading, is answered <see cref="RaftOperationStatus.ProposalOutcomeUnknown"/>: the peers may
    /// hold the batch, and a later leader can commit it (Raft §5.4.2). A failed proposal is dropped
    /// from the registry so no ack can complete it.</para>
    /// </summary>
    private async Task CompleteProposeFannedOutEarly(RaftWalCompletion completion, RaftPendingWalOperation pending, RaftProposalQuorum proposal, HLCTimestamp ticketId)
    {
        // The registry holds the proposal until a demotion clears it; after that the pooled object
        // may serve another ticket, so identity, not just presence, decides.
        bool registered = proposals.TryGet(ticketId, out RaftProposalQuorum? current) && ReferenceEquals(current, proposal);

        if (completion.Status != RaftOperationStatus.Success)
        {
            logger.LogWarning(
                "[{LocalEndpoint}/{PartitionId}/{State}] Local propose write for ticket {Ticket} failed ({Status}) after the batch was sent to the peers; the outcome is unknown to the caller.",
                host.LocalEndpoint, host.PartitionId, coreState.NodeState, ticketId, completion.Status);

            if (registered && proposals.TryRemove(ticketId, proposal))
                proposals.FailWaiter(proposal, RaftProposalTicketState.NotFound, -1);

            CompleteReply(pending.ReplyCorrelationId, new(RaftResponseType.None, RaftOperationStatus.ProposalOutcomeUnknown, ticketId));
            return;
        }

        if (coreState.NodeState != RaftNodeState.Leader || !registered)
        {
            logger.LogWarning(
                "[{LocalEndpoint}/{PartitionId}/{State}] Propose completion for ticket {Ticket} landed after a step-down; the batch was already sent to the peers, so the outcome is unknown to the caller.",
                host.LocalEndpoint, host.PartitionId, coreState.NodeState, ticketId);
            CompleteReply(pending.ReplyCorrelationId, new(RaftResponseType.None, RaftOperationStatus.ProposalOutcomeUnknown, 0L));
            return;
        }

        proposal.MarkLocalDurable(host.LocalEndpoint);

        bool commitsAtQuorum = proposal.State == RaftProposalState.Incomplete && proposal.HasQuorum()
            && completeQuorum(proposal, ticketId, RoundStageInstrumentation.Stamp());

        // The caller is answered before the commit is applied, as it was when the apply waited for
        // the marker: the answer names the ticket, and the ticket is already released.
        CompleteProposeAccepted(pending.ReplyCorrelationId, proposal, ticketId);

        if (commitsAtQuorum)
            await CommitAtQuorumAsync(proposal, ticketId).ConfigureAwait(false);
    }

    /// <summary>
    /// Commits the proposal locally and broadcasts the committed entries to all peers.
    /// <para>
    /// The commit broadcast deliberately carries no Log Matching anchors: it re-ships ids that
    /// were already validated and accepted by each follower during the (anchored) propose, so a
    /// per-commit anchor adds no safety. It would, however, force a WAL term read
    /// (<c>GetAnyTermAtAsync</c>) on this hot completion path before fan-out, which stalls commit
    /// propagation under load and caused proposal timeouts. Divergence is detected and repaired on
    /// the propose and backfill paths, which remain anchored.
    /// </para>
    /// <para>
    /// Also applies every committed consumer entry to the local consumer state machine via
    /// <see cref="ApplyLogToConsumerAsync"/>. Followers receive these via
    /// <see cref="CompleteFollowerAppend"/>; the leader must apply them through the same path so
    /// its consumer projection stays consistent. This covers entries inherited from a prior term
    /// that have no local proposal waiter on this node and would otherwise be silently absent
    /// from the leader's consumer state.
    /// </para>
    /// <para>
    /// Applies are strictly in log order, exactly like the follower path. Pipelined proposals
    /// reach quorum in network order, so this completion can arrive while an earlier proposal is
    /// still in flight below it; the batch is then deferred (<see cref="DeferLeaderApplies"/>)
    /// rather than applied, because applying it would advance the cursor over the in-flight entry
    /// and permanently suppress its later delivery. The blocker's own completion flushes deferred
    /// batches in order via <see cref="FlushDeferredLeaderAppliesAsync"/>. A batch that commits
    /// while consumer applies are held is deferred the same way, and the resume flushes it
    /// (<see cref="LogApplicator.ApplyOrDeferLeaderBatchAsync"/>).
    /// </para>
    /// <para>
    /// Leader-state fenced like <see cref="CompleteLeaderPropose"/>: a completion that lands after
    /// a step-down answers its caller with <c>ProposalOutcomeUnknown</c> and fans out nothing, because a
    /// non-leader's broadcast carries the term this node holds at fan-out time and can depose the
    /// term's real leader (the zombie same-term broadcast).
    /// </para>
    /// </summary>
    private async Task CompleteLeaderCommit(RaftWalCompletion completion, RaftPendingWalOperation? pending)
    {
        // Inherited-tail re-commit (see EnqueueInheritedRecommitMarkers): no proposal ticket, no
        // client waiter, no commit broadcast — the markers are lazy durability for entries already
        // committed and applied. Success needs nothing further; failure only means the on-disk
        // range stays Proposed (and therefore unbackfillable) until the next successful write
        // retries it, which is worth a log line but must not run the ordinary null-proposal failure
        // handling below (that path can revert an armed promotion).
        if (pending is { IsInheritedRecommit: true })
        {
            if (completion.Status != RaftOperationStatus.Success)
            {
                applier.NoteUnwrittenMarkers(completion);
                logger.LogWarning("[{LocalEndpoint}/{PartitionId}/{State}] Durable re-commit of inherited entries failed ({Status}) — the range stays Proposed on disk and cannot be backfilled until this leader's next successful write retries it.",
                    host.LocalEndpoint, host.PartitionId, coreState.NodeState, completion.Status);
            }
            return;
        }

        // The commit took effect when the propose quorum became durable (the single-fsync fast
        // path): the entries are applied and the resolution is on its way to the peers. All that is
        // left of this operation is the marker write, and a marker is bookkeeping. One that failed
        // leaves the rows Proposed in this store, exactly as a marker lost to a crash does, and the
        // commit stands: a quorum holds the entries. Nobody sends a leader its own entries again, so
        // it writes the marker again itself (LogApplicator.RewriteUnwrittenMarkersAsync).
        if (pending is { CommittedAtQuorum: true })
        {
            if (completion.Status != RaftOperationStatus.Success)
            {
                applier.NoteUnwrittenMarkers(completion);
                logger.LogWarning(
                    "[{LocalEndpoint}/{PartitionId}/{State}] Commit marker write for ticket {Ticket} failed ({Status}) after the commit took effect at quorum; entries up to {MaxLogIndex} stay Proposed in this store until the next successful write",
                    host.LocalEndpoint, host.PartitionId, coreState.NodeState, pending.TicketId, completion.Status, completion.MaxLogIndex);
            }
            return;
        }

        RaftProposalQuorum? proposal = pending?.Proposal;
        HLCTimestamp ticketId = pending?.TicketId ?? HLCTimestamp.Zero;

        if (completion.Status != RaftOperationStatus.Success || proposal is null)
        {
            logger.LogWarning("[{LocalEndpoint}/{PartitionId}/{State}] Couldn't commit proposal {Timestamp}", host.LocalEndpoint, host.PartitionId, coreState.NodeState, ticketId);

            // A failed commit of the promotion-barrier no-op means this leader can never prove its
            // consumer projection complete: revert instead of holding unpublished leadership open.
            if (coreState.LeadershipBarrierTicket != HLCTimestamp.Zero && ticketId == coreState.LeadershipBarrierTicket && coreState.NodeState == RaftNodeState.Leader)
                await revertUnpublishedPromotionAsync($"barrier commit failed ({completion.Status})").ConfigureAwait(false);

            CompleteReply(pending?.ReplyCorrelationId, new(RaftResponseType.None, completion.Status, 0));
            return;
        }

        await ApplyLeaderCommitAsync(proposal, ticketId, completion.MinLogIndex, completion.MaxLogIndex, pending?.ReplyCorrelationId).ConfigureAwait(false);
    }

    /// <summary>
    /// The leader's commit of a proposal on the single-fsync fast path, run when its propose quorum
    /// became durable instead of when its commit marker is written. Must be called on the partition
    /// executor, in the operation that made the quorum, after the marker write was enqueued with
    /// <see cref="RaftPendingWalOperation.CommittedAtQuorum"/> set.
    ///
    /// <para><b>Why not at the marker.</b> Propose-quorum-durable is the Raft commit point, and the
    /// fast path already releases the caller's ticket and advances the commit index there. The
    /// consumer, though, was told only when the marker write completed. A marker write that waits
    /// behind another partition's sync then held back the apply, the commit broadcast and the
    /// applied frontier for a whole sync, and everything that reads up to the commit index (a
    /// leadership confirmation, a linearizable read) waited that long on every call.</para>
    ///
    /// <para><b>What does not change.</b> The steps, their order, and the in-order apply discipline
    /// are those of <see cref="CompleteLeaderCommit"/>: this runs the same code
    /// (<see cref="ApplyLeaderCommitAsync"/>). Proposals still commit in the order their quorums
    /// complete, which is the order their markers were enqueued and completed in before. The marker
    /// is still written, and every durable frontier still moves only when it is.</para>
    /// </summary>
    internal Task CommitAtQuorumAsync(RaftProposalQuorum proposal, HLCTimestamp ticketId)
    {
        List<RaftLog> logs = proposal.Logs;

        // What the marker's completion reports as its span: the lowest id the batch carries, and
        // the proposal's last index.
        long minLogIndex = -1;
        for (int i = 0; i < logs.Count; i++)
        {
            if (minLogIndex < 0 || logs[i].Id < minLogIndex)
                minLogIndex = logs[i].Id;
        }

        return ApplyLeaderCommitAsync(proposal, ticketId, minLogIndex, proposal.LastLogIndex, replyCorrelationId: null);
    }

    /// <summary>
    /// The effect of a leader commit: fence on leadership, mark the proposal committed, send the
    /// resolution to the peers, deliver inherited entries below the batch, apply the batch in log
    /// order, and publish leadership when the proposal is the promotion barrier. Shared by the
    /// marker's completion (<see cref="CompleteLeaderCommit"/>) and the commit at quorum
    /// (<see cref="CommitAtQuorumAsync"/>); see the former for the reasoning behind each step.
    /// </summary>
    private async Task ApplyLeaderCommitAsync(RaftProposalQuorum proposal, HLCTimestamp ticketId, long minLogIndex, long maxLogIndex, ulong? replyCorrelationId)
    {
        // Leader-state fence — the commit-side twin of the fence in CompleteLeaderPropose. The
        // upstream term fence cannot catch this: commit operations are enqueued without a term
        // (EnqueueCommit takes none, so completion.Term is -1), and a same-term step-down leaves
        // the term unchanged anyway. Running the fan-out as a non-leader broadcasts AppendLogs
        // stamped with whatever term this node holds NOW — peers treat AppendLogs as
        // authoritatively identifying that term's leader and depose the real one (the Caraxes
        // run-J split-brain: a SIGSTOPed leader resumed, adopted the new term from the elected
        // leader's traffic, then its queued commit completions fanned out under the adopted term
        // and the elected leader abdicated inside its own term). Skipping the local applies here
        // is safe: the batch is durably committed in this WAL, so the follower path's
        // DrainCommittedAppliesAsync delivers it on the next received append, and a later
        // promotion's inherited drain covers the leader path. Same no-orphan rule as every fence:
        // answer the caller before returning.
        if (coreState.NodeState != RaftNodeState.Leader)
        {
            logger.LogWarning(
                "[{LocalEndpoint}/{PartitionId}/{State}] Commit completion for ticket {Ticket} landed after a step-down; failing the caller instead of fanning out.",
                host.LocalEndpoint, host.PartitionId, coreState.NodeState, ticketId);
            CompleteReply(replyCorrelationId, new(RaftResponseType.None, RaftOperationStatus.ProposalOutcomeUnknown, 0L));
            return;
        }

        proposal.SetState(RaftProposalState.Committed);

        // The frontier advances before anyone can learn that the entry is committed. The lease
        // path of a leadership confirmation runs off this thread (TryConfirmLeadershipFast and
        // WaitForAppliedFrontierAsync in RaftPartitionStateMachine): it reads this frontier, then
        // the applied frontier, and confirms when the second covers the first. That is a proof
        // that every acknowledged entry is applied only while no caller holds an acknowledgement
        // for an entry above the frontier. The waiter's continuation runs on another thread as
        // soon as it completes, so answering first left a window in which a caller confirmed on
        // the old frontier and read a state without its own entry (Kahuna, WalSingleFsyncCommit
        // off). The entry is committed here on every path, so the advance publishes nothing
        // early; a confirmation that reads the new frontier waits for the apply below, which is
        // the correct answer. Same order as ProposalRegistry.TryReleaseTicketOnQuorumDurable.
        if (maxLogIndex > coreState.LocalCommittedIndex)
            coreState.LocalCommittedIndex = maxLogIndex;

        // Unblock event-driven waiters on the public write path. If TryReleaseTicketOnQuorumDurable
        // already fired on the fast path (WalSingleFsyncCommit + autoCommit), TrySetResult is a no-op.
        proposals.CompleteWaiterOnSuccess(proposal, maxLogIndex, ProposalReplySite.CommitCompletion);
        HLCTimestamp currentTime = host.HybridLogicalClock.TrySendOrLocalEvent(host.LocalNodeId);

        // Send committed entries to ALL peers (voters + learners). proposal.Nodes only tracks
        // quorum voters; learners were excluded from quorum but still need log delivery so their
        // WAL stays in sync.
        sender.BroadcastResolution(ticketId, proposal.Logs);

        // Apply any inherited Proposed entries (from a prior term) that sit between the
        // last-applied cursor and this commit batch. These are entries proposed by the
        // previous leader, held as Proposed in our WAL, and now committed by quorum.
        // They have no local proposal waiter and were never delivered via CompleteFollowerAppend,
        // so the leader's consumer would silently miss them without this drain.
        long inheritedEnd = minLogIndex - 1;
        InheritedDrainStatus drainStatus = InheritedDrainStatus.Covered;
        if (inheritedEnd >= 0 && inheritedEnd > coreState.LastAppliedIndex)
        {
            // Reads race the WAL write queue on the leader too: with pipelined proposals, an
            // earlier entry (or its commit marker) can still sit in the write scheduler when this
            // completion's drain reads the backend, and the absent id is indistinguishable from a
            // real hole. Retry until the writes land and the drain covers the range, bounded by
            // the barrier timeout — stepping down on a transient read gap would churn leadership
            // under ordinary pipelined load. The loop exits as soon as the range is covered (or
            // the drain hits a current-term in-flight proposal, which retrying cannot resolve),
            // so the common case adds no latency.
            // Same bounds as the promotion drain: a sole voter only needs its own write queue to
            // drain, so its bound is short; with voter peers the full barrier timeout is worth
            // spending before stepping down.
            bool drainHasVoterPeers = sender.HasVoterPeer();
            TimeSpan inheritedDrainBound = drainHasVoterPeers ? host.Configuration.LeadershipBarrierTimeout : TimeSpan.FromMilliseconds(250);
            // Deliberately the PROCESS clock, not host.GetMonotonicTimestamp(). This bound is a
            // watchdog on a spin loop, and the loop's own wait below is Task.Delay — real time. A
            // watchdog measured on an injectable clock can be frozen by whoever injects it, and a
            // frozen watchdog is not a watchdog: the loop would burn real time forever while its
            // deadline never arrives. Deadline and wait must read the same clock.
            // Kept on real time on purpose under deterministic simulation too: the loop waits for
            // write-ahead-log writes to land, and a driver completes those by pumping the
            // write-ahead log, not by moving time. A tick-source wait here would let a frozen
            // simulated clock hold the executor for ever.
            long drainStartTicks = Stopwatch.GetTimestamp();

            while ((drainStatus =
                       await applier.DrainInheritedAppliesAsync(coreState.LastAppliedIndex + 1, inheritedEnd).ConfigureAwait(false)) == InheritedDrainStatus.Hole)
            {
                if (Stopwatch.GetElapsedTime(drainStartTicks) > inheritedDrainBound)
                {
                    // Same sole-voter escape as the promotion drain: with no voter peer to defer
                    // to, stepping down just re-elects this node into the same gap forever. The
                    // gap is unrecoverable either way — keep serving and say so loudly.
                    if (!drainHasVoterPeers)
                    {
                        logger.LogError("[{LocalEndpoint}/{PartitionId}/{State}] Inherited-entry drain incomplete with no voter peers to defer to — proceeding as sole voter; entries in the gap are unrecoverable.",
                            host.LocalEndpoint, host.PartitionId, coreState.NodeState);

                        // Deliver everything this survivor DOES hold past the gap, so only the
                        // genuinely absent entries are lost rather than the whole suffix. The
                        // skip-gaps drain still stops at a current-term in-flight proposal
                        // (self-quorum resolves those), so it reports Covered or BlockedByInFlight.
                        drainStatus = await applier.DrainInheritedAppliesAsync(coreState.LastAppliedIndex + 1, inheritedEnd, skipGaps: true).ConfigureAwait(false);
                    }

                    break;
                }

                await Task.Delay(2).ConfigureAwait(false);
            }
        }

        // Apply committed consumer entries to the local state machine. Mirrors the apply loop
        // in CompleteFollowerAppend so the leader's consumer projection stays in sync — including
        // its in-order discipline:
        //   * Covered — the cursor is contiguous up to this batch: apply it, then flush any
        //     out-of-order batches that deferred behind an entry this batch just resolved. While
        //     consumer applies are held the batch is deferred instead, so that the resume delivers
        //     it: with a commit at quorum the resume can run before this batch's commit marker is
        //     readable, and nothing else delivers the entry on an idle leader
        //     (LogApplicator.ApplyOrDeferLeaderBatchAsync).
        //   * BlockedByInFlight — an earlier pipelined proposal is still awaiting quorum below
        //     this batch. Applying now would advance the cursor over that entry and its own
        //     completion would then be suppressed by the exactly-once guard, silently skipping a
        //     committed, client-acknowledged write on the leader alone (the Jepsen hole). Defer
        //     this batch; the blocker's completion flushes it in order.
        //   * Hole — delivering would advance the cursor over withheld entries and orphan them
        //     permanently: skip; this leader steps down below and the next leader (or a later
        //     drain) delivers everything in order.
        switch (drainStatus)
        {
            case InheritedDrainStatus.Covered:
                await applier.ApplyOrDeferLeaderBatchAsync(minLogIndex, proposal.Logs).ConfigureAwait(false);
                break;

            case InheritedDrainStatus.BlockedByInFlight:
                applier.DeferLeaderApplies(minLogIndex, proposal.Logs);
                break;
        }

        if (logger.IsEnabled(LogLevel.Debug))
            logger.LogDebugCommittedLogs(
                host.LocalEndpoint,
                host.PartitionId,
                coreState.NodeState,
                ticketId,
                string.Join(',', proposal.Logs.Select(x => x.Id.ToString())),
                (currentTime - proposal.StartTimestamp).TotalMilliseconds
            );

        // Nothing on this leader reads the entries again: the commit marker is written or its write
        // is queued with its own reference to them, the resolution is on its way to every peer, and
        // the local applies ran or were deferred from a copy. The record stays registered for its ticket window with only the last index, so the
        // window stops pinning every settled payload: at kilobyte values and thousands of proposals
        // a second those entries were the largest surviving population on the leader's heap.
        proposal.ReleaseEntries();

        wal.NotifyCommitted();

        // Promotion barrier: this commit's inherited drain (above) has applied every prior-term
        // entry below the barrier no-op, so the consumer projection is now provably complete —
        // publish leadership. Fenced on state and term so a stale barrier completion from a
        // superseded promotion can never publish. An incomplete inherited drain (a WAL hole in the
        // inherited range) disproves projection completeness: publishing anyway would serve an
        // arbitrary missing committed range for the whole tenure (a leader is never backfilled),
        // so revert and let a node with a contiguous log win the next term.
        if (coreState.LeadershipBarrierTicket != HLCTimestamp.Zero && ticketId == coreState.LeadershipBarrierTicket)
        {
            coreState.LeadershipBarrierTicket = HLCTimestamp.Zero;

            if (coreState.NodeState == RaftNodeState.Leader && coreState.CurrentTerm == coreState.LeadershipBarrierTerm)
            {
                // BlockedByInFlight cannot legitimately happen here (the barrier is the first
                // proposal of the term, so nothing current-term sits below it), but if it ever
                // does the projection is just as unproven as with a hole: revert either way.
                if (drainStatus != InheritedDrainStatus.Covered)
                {
                    await revertUnpublishedPromotionAsync("inherited-entry drain could not cover the pre-barrier range").ConfigureAwait(false);
                }
                else
                {
                    host.Leader = host.LocalEndpoint;

                    if (logger.IsEnabled(LogLevel.Information))
                        logger.LogInformation("[{LocalEndpoint}/{PartitionId}/{State}] Promotion barrier committed at {Ticket}; leadership published",
                            host.LocalEndpoint, host.PartitionId, coreState.NodeState, ticketId);

                    await host.InvokeLeaderChanged(host.PartitionId, host.LocalEndpoint).ConfigureAwait(false);
                }
            }
        }
        else if (drainStatus == InheritedDrainStatus.Hole && coreState.NodeState == RaftNodeState.Leader)
        {
            // A hole below an ORDINARY commit is equally disqualifying: this leader's consumer
            // projection cannot cover the committed range and it is never backfilled, so every
            // grant it serves is minted from incomplete state. Ignoring the incomplete drain here
            // (while the batch apply advanced the cursor) is what silently orphaned the whole
            // inherited range. Step down; the entries this commit made durable are quorum-safe and
            // the next leader delivers them in order. BlockedByInFlight deliberately does NOT step
            // down: it is routine pipelining, and its batch was deferred above, not orphaned.
            logger.LogError("[{LocalEndpoint}/{PartitionId}/{State}] Inherited-entry drain incomplete on a leader commit — stepping down.",
                host.LocalEndpoint, host.PartitionId, coreState.NodeState);
            await revertUnpublishedPromotionAsync("inherited-entry drain incomplete on a leader commit").ConfigureAwait(false);
        }

        CompleteReply(replyCorrelationId, new(RaftResponseType.None, RaftOperationStatus.Success, maxLogIndex));
    }

    /// <summary>
    /// Rolls back the proposal locally and broadcasts the rolled-back entries to all peers.
    /// Like <see cref="CompleteLeaderCommit"/>, this delivery carries no Log Matching anchors:
    /// it targets ids the follower already saw during the anchored propose, and adding a WAL term
    /// read on this completion path would stall propagation. LMP remains enforced on propose/backfill.
    /// Leader-state fenced like <see cref="CompleteLeaderCommit"/>: after a step-down the caller is
    /// answered with <c>ProposalOutcomeUnknown</c> and nothing is fanned out.
    /// </summary>
    private async Task CompleteLeaderRollback(RaftWalCompletion completion, RaftPendingWalOperation? pending)
    {
        RaftProposalQuorum? proposal = pending?.Proposal;
        HLCTimestamp ticketId = pending?.TicketId ?? HLCTimestamp.Zero;

        // A rolled-back promotion barrier (however it got here — the barrier is auto-commit and
        // internal, but a rollback request by ticket id is possible) can never publish leadership.
        if (coreState.LeadershipBarrierTicket != HLCTimestamp.Zero && ticketId == coreState.LeadershipBarrierTicket && coreState.NodeState == RaftNodeState.Leader)
            await revertUnpublishedPromotionAsync("barrier proposal rolled back").ConfigureAwait(false);

        if (completion.Status != RaftOperationStatus.Success || proposal is null)
        {
            logger.LogWarning("[{LocalEndpoint}/{PartitionId}/{State}] Couldn't rollback proposal {Timestamp}", host.LocalEndpoint, host.PartitionId, coreState.NodeState, ticketId);
            CompleteReply(pending?.ReplyCorrelationId, new(RaftResponseType.None, completion.Status, 0));
            return;
        }

        // Leader-state fence — mirrors CompleteLeaderCommit (and CompleteLeaderPropose): rollback
        // operations are enqueued without a term, so only this state check stops a stepped-down
        // node from fanning out AppendLogs stamped with a term it since adopted but never won.
        // The rolled-back range needs no local repair here: rollback markers are durably in this
        // WAL, and the applied-cursor advance over them is re-derived by any later drain.
        if (coreState.NodeState != RaftNodeState.Leader)
        {
            logger.LogWarning(
                "[{LocalEndpoint}/{PartitionId}/{State}] Rollback completion for ticket {Ticket} landed after a step-down; failing the caller instead of fanning out.",
                host.LocalEndpoint, host.PartitionId, coreState.NodeState, ticketId);
            CompleteReply(pending?.ReplyCorrelationId, new(RaftResponseType.None, RaftOperationStatus.ProposalOutcomeUnknown, 0L));
            return;
        }

        proposal.SetState(RaftProposalState.RolledBack);
        // Signal failure to any event-driven waiter so the public write path is unblocked
        // immediately rather than waiting for the proposal to expire from activeProposals.
        proposals.FailWaiter(proposal, RaftProposalTicketState.NotFound, -1);

        // Same as CompleteLeaderCommit: deliver rollback to all peers, not just quorum voters.
        sender.BroadcastResolution(ticketId, proposal.Logs);

        // Resolve the rolled-back range for apply ordering. Rolled-back ids are advance-only for
        // the applied cursor (ApplyLogToConsumerAsync never delivers non-Committed types), and a
        // pipelined batch that committed out of order above this range may be parked in
        // deferredLeaderApplies waiting for it — without this, that batch would only flush when a
        // later commit's inherited drain happened to read the rollback markers back from the WAL.
        // Uses the same drain gate as CompleteLeaderCommit so the pre-first-id sentinel and
        // compacted prefixes are classified by the snapshot floor, not by naive contiguity, but
        // with a single attempt and no step-down: a rollback is not a serving decision, so on
        // Hole (a write still queued behind the read) we simply leave the range for a later
        // commit's retrying drain instead of stalling this completion.
        // Term-fenced by CompleteWalOperationAsync, so a stale tenure's rollback never runs this.
        if (coreState.NodeState == RaftNodeState.Leader && proposal.Logs.Count > 0 && completion.MinLogIndex >= 0)
        {
            long rolledBackInheritedEnd = completion.MinLogIndex - 1;
            InheritedDrainStatus rollbackDrainStatus = InheritedDrainStatus.Covered;
            if (rolledBackInheritedEnd >= 0 && rolledBackInheritedEnd > coreState.LastAppliedIndex)
                rollbackDrainStatus = await applier.DrainInheritedAppliesAsync(coreState.LastAppliedIndex + 1, rolledBackInheritedEnd).ConfigureAwait(false);

            switch (rollbackDrainStatus)
            {
                case InheritedDrainStatus.Covered:
                    // Deferred while consumer applies are held, like a commit: the cursor advance
                    // over the rolled-back ids then waits for the resume in the same buffer and
                    // the same order as the commits around it.
                    await applier.ApplyOrDeferLeaderBatchAsync(completion.MinLogIndex, proposal.Logs).ConfigureAwait(false);
                    break;

                case InheritedDrainStatus.BlockedByInFlight:
                    applier.DeferLeaderApplies(completion.MinLogIndex, proposal.Logs);
                    break;
            }
        }

        if (logger.IsEnabled(LogLevel.Debug))
            logger.LogDebugRolledbackLogs(
                host.LocalEndpoint,
                host.PartitionId,
                coreState.NodeState,
                ticketId,
                string.Join(',', proposal.Logs.Select(x => x.Id.ToString()))
            );

        // Same as the commit completion: the rollback marker is durable and broadcast, so the
        // entries are released and the record answers its ticket from the retained last index.
        proposal.ReleaseEntries();

        CompleteReply(pending?.ReplyCorrelationId, new(RaftResponseType.None, RaftOperationStatus.Success, completion.MaxLogIndex));
    }

    /// <summary>
    /// Finalises a follower append after the WAL write completes. Dispatches each committed
    /// log entry to the appropriate callback: entries on P0 with <c>LogType == "_RaftSystem"</c>
    /// go to <c>InvokeSystemReplicationReceived</c> (system coordinator); all other entries —
    /// including non-system types on P0 — go to <c>InvokeReplicationReceived</c> (consumer).
    /// This type-based routing is what allows P0 to host consumer data alongside coordinator
    /// entries without any WAL format change.
    ///
    /// <para>With <see cref="RaftConfiguration.FollowerApplyInOwnTurn"/> (the default, not on P0)
    /// the delivery happens after the ack, in <see cref="FollowerApplyLane"/> turns; otherwise here,
    /// before it.</para>
    /// </summary>
    private async Task CompleteFollowerAppend(RaftWalCompletion completion, RaftPendingWalOperation? pending)
    {
        RoundStageInstrumentation.Record(RoundStage.FollowerWalCompletion, completion.DurableStageTicks);
        long ackStartTicks = RoundStageInstrumentation.Stamp();

        string endpoint = pending!.Endpoint ?? "";
        long leaderTerm = completion.Term;
        HLCTimestamp timestamp = pending.Timestamp;
        // Report the WAL's gap-aware commit frontier, NOT the raw batch max (completion.MaxLogIndex).
        // The unanchored live-propose path (prevLogIndex==0) can write a lone high entry over a gap on
        // a behind follower without an LMP check, leaving a hole. GetMaxLog (Keys.Max) would then
        // advertise that high id as the follower's progress, the leader's backfill gate would see the
        // follower as caught up (coreState.LocalCommittedIndex - reported == 0), and the missing prefix would
        // never be repaired — a stable non-contiguous log. GetCommitIndex stops at the hole, so the
        // leader keeps matchIndex/nextIndex behind it and backfills the prefix forward until the log
        // is contiguous. This drives only backfill/nextIndex bookkeeping (not quorum commit, which is
        // the propose-ticket path), and mirrors the gap-aware heartbeat-ack report at the fast path.
        long committedIndex = completion.Status == RaftOperationStatus.Success ? wal.GetCommitIndex() : -1;

        // Deliver after the ack, in the lane's own turns (RaftConfiguration.FollowerApplyInOwnTurn):
        // the consumer's callbacks for this batch then no longer hold the executor while the next
        // proposal's append waits behind them. The ack carries no applied position, so it is the same.
        bool applyAfterAck = completion.Status == RaftOperationStatus.Success && applyLane.Enabled;

        if (completion.Status == RaftOperationStatus.Success && !applyAfterAck)
        {
            // Exactly-once, IN-ORDER apply, bounded by the WAL's gap-aware committed frontier
            // (committedIndex = GetCommitIndex). Contract: deliver every committed id exactly once, in order,
            // never over a hole. The unanchored live-propose broadcast ships prevLogIndex=0, so a behind
            // follower can persist a high committed entry before its prefix exists; the commit frontier buffers
            // that id over the gap (AdvanceCommitFrontier), so committedIndex stops below the hole and it is
            // withheld until backfill fills the prefix.
            //
            // Fast path (no WAL read): deliver the contiguous committed prefix straight from this batch. This
            // is the steady-state case — entries arrive in order and this delivers them without a scheduler
            // round-trip. Stops at the first id that is not exactly frontier+1, is beyond the committed
            // frontier, or is not yet committed (Proposed) — anything the batch cannot deliver in order.
            foreach (RaftLog log in pending.Logs ?? [])
            {
                // Applies held (test hook): deliver nothing and leave the cursor where it is, so the
                // entries stay pending in the log. The slow drain below withholds for the same
                // reason, while the ack, the commit frontier and the notification are untouched.
                if (applier.ConsumerAppliesHeld)
                    break;
                if (log.Id != coreState.LastAppliedIndex + 1 || log.Id > committedIndex)
                    break;
                if (log.Type == RaftLogType.Committed)
                {
                    // Promotion-barrier no-ops are consensus-internal: skip delivery, advance cursor.
                    if (log.LogType != RaftSystemConfig.LeadershipBarrierLogType)
                    {
                        if (host.PartitionId == RaftSystemConfig.SystemPartition && log.LogType == RaftSystemConfig.RaftLogType)
                        {
                            if (!await host.InvokeSystemReplicationReceived(host.PartitionId, log).ConfigureAwait(false))
                                host.InvokeReplicationError(host.PartitionId, log);
                        }
                        else if (!await host.InvokeReplicationReceived(host.PartitionId, log).ConfigureAwait(false))
                            host.InvokeReplicationError(host.PartitionId, log);
                    }
                }
                else if (log.Type != RaftLogType.CommittedCheckpoint)
                    break;                          // Proposed/other non-committed entry: not deliverable yet.
                coreState.LastAppliedIndex = log.Id;          // advance over delivered entries and skipped checkpoints
            }

            // The loop advanced the cursor itself, so it releases the waiters it now covers. Without
            // this a follower's ConfirmLocalApplicationAsync waiter stayed parked over a covered index
            // until some later drain delivered through ApplyLogToConsumerAsync, or timed out.
            applier.CompleteApplyWaiters();

            // Slow path (rare): the committed frontier is still ahead of the applied cursor — a hole just
            // filled, so entries buffered by earlier out-of-order batches (no longer in this batch) became
            // deliverable. Drain them from the WAL in order. A no-op when the fast path already caught up.
            if (committedIndex > coreState.LastAppliedIndex)
                await applier.DrainCommittedAppliesAsync(committedIndex).ConfigureAwait(false);
        }

        if (completion.Status == RaftOperationStatus.Success)
            wal.NotifyCommitted();

        // ── Quorum-integrity gate (the §5.4.1 dual) ──────────────────────────────────────
        // The leader counts a Success ack toward propose quorum (ReplicationAckProcessor →
        // proposal.MarkNodeCompleted) with no further proof, while election freshness advertises
        // only the CONTIGUOUS presence frontier. An entry this node persisted ABOVE a gap (the
        // unanchored live-propose broadcast writes over gaps by design) is therefore one this
        // node can never defend in an election: a candidate without the entry out-advertises this
        // node, wins the term, and overwrites the entry that this ack helped commit — while the
        // old leader has already applied it (the Scenario09 applied-prefix hole). A batch that is
        // not contiguously grounded must NOT ack Success: report LogMismatch with the presence
        // frontier instead, which keeps the ack out of quorum accounting AND anchors the leader's
        // backfill at exactly the gap. The buffered entries stay in the WAL; once backfill fills
        // the gap, the proposal retry's duplicate re-ack (gated the same way in
        // FollowerAppendHandler) supplies the quorum ack that this one withheld.
        RaftOperationStatus ackStatus = completion.Status;
        long ackIndex = committedIndex;
        if (completion.Status == RaftOperationStatus.Success && pending.Logs is { Count: > 0 })
        {
            long maxBatchId = -1;
            foreach (RaftLog log in pending.Logs)
            {
                if (log.Id > maxBatchId)
                    maxBatchId = log.Id;
            }

            long presentIndex = wal.GetPresentIndex();
            if (presentIndex >= 0 && maxBatchId > presentIndex)
            {
                logger.LogWarning("[{LocalEndpoint}/{PartitionId}/{State}] Withholding Success ack for batch through {MaxBatchId}: presence frontier {PresentIndex} does not cover it (batch landed over a gap) — reporting LogMismatch so the leader backfills.",
                    host.LocalEndpoint, host.PartitionId, coreState.NodeState, maxBatchId, presentIndex);
                ackStatus = RaftOperationStatus.LogMismatch;
                ackIndex = presentIndex;
            }
        }

        if (!string.IsNullOrEmpty(endpoint))
        {
            host.EnqueueResponse(endpoint, new(
                RaftResponderRequestType.CompleteAppendLogs,
                new(endpoint),
                FollowerAcks.Build(host, wal, leaderTerm, timestamp, ackStatus, ackIndex)
            ));

            RoundStageInstrumentation.Record(RoundStage.FollowerAck, ackStartTicks);
        }

        if (applyAfterAck)
            applyLane.Accept(pending.Logs);

        CompleteReply(pending.ReplyCorrelationId, RaftResponseStatic.NoneResponse);
    }
}
