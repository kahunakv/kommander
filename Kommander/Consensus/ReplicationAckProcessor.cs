using Kommander.Data;
using Kommander.Diagnostics;
using Kommander.Logging;
using Kommander.Scheduling;
using Kommander.Time;
using Kommander.WAL.Data;
using Microsoft.Extensions.Logging;

namespace Kommander.Consensus;

/// <summary>
/// The leader's handling of one follower's AppendEntries acknowledgement: term fencing, progress
/// advance or backtrack, quorum accounting, and the immediate follow-on backfill.
///
/// <para><b>The committedIndex field is overloaded and that is the trap this type exists around.</b>
/// On a Success ack it carries the follower's gap-aware committed frontier; on a rejection it
/// carries the follower's raw max log id, which sits arbitrarily far ABOVE the frontier whenever the
/// log has an uncommitted or non-contiguous tail — exactly the state of a follower that needs
/// backfilling. Folding a rejection's value into the reported-frontier map pins an over-estimate no
/// later truthful report can correct, and the peer is then never backfilled however far behind it
/// is. Only Success acks may reach <c>SetCommitFrontier</c>, and they do so last-writer-wins so a
/// crash-restarted peer can lower it and become visible as behind again.</para>
///
/// <para><b>A higher response term deposes this leader</b> (Raft §5.1) and is handled before the
/// term fence, which would otherwise discard the ack as "not my term" and learn nothing. This is the
/// only repair channel for a per-partition term wedge.</para>
///
/// <para><b>Concurrency.</b> Invoked only on the partition executor thread; holds no locks by
/// design.</para>
/// </summary>
internal sealed class ReplicationAckProcessor
{
    private readonly IRaftPartitionHost host;
    private readonly IRaftWalFacade wal;
    private readonly RaftPartitionCoreState coreState;
    private readonly ReplicationTracker tracker;
    private readonly ProposalRegistry proposals;
    private readonly ReadIndexCoordinator readIndex;
    private readonly BackfillSender sender;
    private readonly ElectionCoordinator election;

    /// <summary>Where a peer's reported running install is remembered, so retention holds from it and the next transfer waits for it.</summary>
    private readonly SnapshotSender snapshotSender;

    private readonly RaftPartitionLogThrottle logThrottle;
    private readonly ILogger<IRaft> logger;

    /// <summary>Fails and drops in-flight proposals when a higher term forces a step-down.</summary>
    private readonly Action failAllActiveProposalWaiters;

    /// <summary>
    /// Scratch buffer for <see cref="AlignUnresolvedProposalsAsync"/>, which runs on every leader
    /// tick. Executor thread only, cleared after each use so it retains no proposal.
    /// </summary>
    private readonly List<(HLCTimestamp Ticket, RaftProposalQuorum Proposal)> alignScratch = [];

    public ReplicationAckProcessor(
        IRaftPartitionHost host,
        IRaftWalFacade wal,
        RaftPartitionCoreState coreState,
        ReplicationTracker tracker,
        ProposalRegistry proposals,
        ReadIndexCoordinator readIndex,
        BackfillSender sender,
        ElectionCoordinator election,
        SnapshotSender snapshotSender,
        RaftPartitionLogThrottle logThrottle,
        ILogger<IRaft> logger,
        Action failAllActiveProposalWaiters)
    {
        this.host = host;
        this.wal = wal;
        this.coreState = coreState;
        this.tracker = tracker;
        this.proposals = proposals;
        this.readIndex = readIndex;
        this.sender = sender;
        this.election = election;
        this.snapshotSender = snapshotSender;
        this.logThrottle = logThrottle;
        this.logger = logger;
        this.failAllActiveProposalWaiters = failAllActiveProposalWaiters;
    }

    public async ValueTask CompleteAppendLogsAsync(string endpoint, HLCTimestamp timestamp, RaftOperationStatus status, long committedIndex, long responseTerm = -1, long durableIndex = -1, long walStallMs = 0, long presentIndex = -1, long presentTerm = -1, long seedIndex = 0)
    {
        long ackStartTicks = RoundStageInstrumentation.Stamp();

        // ── Raft §5.1: a response stamped with a HIGHER term deposes us ─────────────────────────
        // Terms only enter a node through elections, so a higher response term proves a newer term
        // exists — this leader (or candidate) is stale and must step down and adopt it BEFORE the
        // fence below, which would discard the ack as "not my term" and learn nothing.
        //
        // This is the only repair channel for a per-partition term wedge (the Jepsen frozen-frontier
        // stall): a follower whose term was bumped by a failed election rejects every AppendLogs with
        // LeaderInOldTerm carrying its higher term, while pre-vote (correctly) keeps it from winning
        // an election against our still-healthy quorum — so without this step-down the leader ships
        // backfill forever, the follower rejects it forever, and that partition's replica on the
        // bumped node never commits another entry. Stepping down lets the next election converge the
        // term (either we re-win at a higher term and re-ship, or the bumped node's log wins).
        // Mirrors the higher-voteTerm adoption in VoteAsync: bookkeeping is gated on state, the term
        // adoption is not, and the adopted term is persisted with no vote so a crash cannot regress it.
        // Membership-fenced like inbound AppendLogs: only a committed roster member can depose a
        // leader, so an endpoint outside membership cannot churn leadership with a fabricated term.
        if (responseTerm > coreState.CurrentTerm && host.IsMember(endpoint))
        {
            bool stepDown = coreState.NodeState != RaftNodeState.Follower;

            logger.LogWarning(
                "[{LocalEndpoint}/{PartitionId}/{State}] Stepping down on higher-term append ack from {Endpoint}: responseTerm={ResponseTerm} coreState.CurrentTerm={CurrentTerm} Status={Status}",
                host.LocalEndpoint, host.PartitionId, coreState.NodeState, endpoint, responseTerm, coreState.CurrentTerm, status);

            if (stepDown)
            {
                coreState.NodeState = RaftNodeState.Follower;
                host.Leader = "";
                tracker.ClearAll();
                coreState.ResetLocalCommittedIndexOnDemotion();
                failAllActiveProposalWaiters();
            }

            coreState.CurrentTerm = responseTerm;
            election.ResetPreVoteRound();

            if (stepDown)
                await host.InvokeLeaderChanged(host.PartitionId, "").ConfigureAwait(false);

            // A rejected write is tolerated here: the higher term stays adopted in memory and no vote was
            // recorded in it, so a crash that regresses the term cannot produce a double vote.
            if (!await election.PersistHardStateNonBlockingAsync(coreState.CurrentTerm, null).ConfigureAwait(false))
            {
                logger.LogWarnHardStateNotPersisted(
                    host.LocalEndpoint, host.PartitionId, coreState.NodeState, coreState.CurrentTerm, null,
                    "higher-term adoption on an append ack", "The term is adopted in memory only.");
            }

            return;
        }

        // ── Leader + term fence ──────────────────────────────────────────────────
        // Reject a stale ACK BEFORE any mutation (HLC receive, node activity, commit/backfill cursors,
        // matchIndex/nextIndex, startCommitIndexes). Without this, a delayed old-term ACK could make an
        // outdated follower look caught-up — e.g. appear eligible for a leadership transfer — or perturb
        // a later term's catch-up. responseTerm < 0 preserves the previous behaviour for callers that do
        // not stamp a term.
        if (responseTerm >= 0 && (coreState.NodeState != RaftNodeState.Leader || responseTerm != coreState.CurrentTerm))
        {
            logger.LogWarning(
                "[{LocalEndpoint}/{PartitionId}/{State}] Ignoring stale CompleteAppendLogs from {Endpoint}: responseTerm={ResponseTerm} coreState.CurrentTerm={CurrentTerm}",
                host.LocalEndpoint, host.PartitionId, coreState.NodeState, endpoint, responseTerm, coreState.CurrentTerm);
            KommanderMetrics.StaleCompletionsTotal.Add(1,
                new KeyValuePair<string, object?>("reason", "append_ack_term_mismatch"));
            return;
        }

        // Clock fence, before the merge and before any cursor moves. An ack normally carries back the
        // timestamp this leader sent, which is at or below its clock and always passes. The higher-term
        // branch above stays ahead of it: it merges no clock, and it is the only way a stale leader
        // learns a newer term from a follower.
        if (host.RefusesClockOf(endpoint, timestamp, PeerClockFence.AppendAck))
            return;

        HLCTimestamp currentTime = host.HybridLogicalClock.ReceiveEvent(host.LocalNodeId, timestamp);

        if (endpoint != host.LocalEndpoint)
            host.UpdateLastNodeActivity(endpoint, host.PartitionId, currentTime);

        // Check-quorum contact. The fences above guarantee that a term-stamped ack reaching this point
        // was produced by a peer that adopted this node as the leader of its current term, and it answers
        // whatever this leader sent it: that is the reachability check-quorum measures, regardless of what
        // the ack says about the batch. Counting only Success acks (as this used to) made a leader that
        // was mid-repair step down as "isolated" while every follower was answering it in its own term:
        // a freshly promoted leader whose barrier append lands over a gap on its followers gets
        // LogMismatch back, the backfill that fixes it rides the next heartbeat tick, and the followers'
        // Success acks land only after their fsync — past a two-heartbeat window on a loaded runner
        // (RecoveryReSupplyClusterTests under GA load). The two rejections that deny the leader's claim
        // rather than the batch are excluded: LogsFromAnotherLeader (the peer does not count this node
        // as its leader) and LeaderInOldTerm (the peer is on a newer term; the higher-term branch above
        // is where a member's copy of it is handled).
        if (responseTerm >= 0 && endpoint != host.LocalEndpoint
            && status is not (RaftOperationStatus.LogsFromAnotherLeader or RaftOperationStatus.LeaderInOldTerm))
            readIndex.RecordVoterAck(endpoint, host.GetMonotonicTimestamp());

        // Two facts about the peer's DISK, valid on every term-fenced ack whatever its status: the
        // durable contiguous frontier (the only evidence WAL retention may hold on — see
        // ReplicationTracker.durableFrontiers) and the age of its oldest unanswered write. A stall
        // episode is logged twice, on entry and on exit, never per ack.
        tracker.SetDurableFrontier(endpoint, durableIndex);
        RecordPeerWalStall(endpoint, walStallMs, committedIndex, durableIndex);

        // A third fact about the peer's log, also valid whatever the status: how far it holds
        // entries contiguously. The anchored hole repair needs it when the hole sits in this
        // leader's uncommitted inherited tail, above every commit frontier (HeartbeatDriver).
        tracker.SetPresenceFrontier(endpoint, presentIndex, presentTerm);

        // A fourth fact, about whole-partition installs (CompleteAppendLogsRequest.SeedIndex; 0 from
        // peers that predate it). While an install holds the peer's executor it refuses entry-carrying
        // appends and names the install: retention holds from that boundary on whichever node leads,
        // and the next transfer to the peer waits for the install instead of exporting another. A peer
        // that recently landed an install names its boundary on every positional ack: a leader that did
        // not send it (the successor of the one that did) records it as the peer's snapshot seed, so the
        // lag the install handed the peer stays exempt from the retention budget clamp while it closes
        // it, and no second snapshot is offered inside the seeded grace. Without this a successor
        // elected right after a long install started from a fresh tracker, clamped the peer's need to
        // the rate budget, and re-installed it (CamusDB fault soak, 2026-11-05).
        if (seedIndex > 0 && endpoint != host.LocalEndpoint)
        {
            if (status == RaftOperationStatus.FollowerInstallingSnapshot)
                snapshotSender.NoteFollowerInstalling(endpoint, seedIndex);
            else
                tracker.NoteReportedSnapshotSeed(endpoint, seedIndex, coreState.LocalCommittedIndex);
        }

        // A position at or past a remembered install's boundary means the peer holds that boundary:
        // the install is moot, and holding retention from it would only keep entries for nothing.
        if (durableIndex > 0)
            snapshotSender.ForgetInstallsCoveredBy(endpoint, durableIndex);
        if (status == RaftOperationStatus.Success && committedIndex > 0)
            snapshotSender.ForgetInstallsCoveredBy(endpoint, committedIndex);

        // Hand the same two facts to readers outside the executor (IRaft.GetFollowerProgress): an
        // application waiting on this follower can then see, without a scheduler round-trip, that its
        // durable frontier is far below the commit index or that its disk is stalled, and stop waiting.
        // Leader-only, like the tracker it mirrors; the protocol frontier is the one recorded so far
        // (this ack's own Success advance folds below), which is at most one ack behind.
        if (coreState.NodeState == RaftNodeState.Leader && endpoint != host.LocalEndpoint)
        {
            host.PublishFollowerProgress(new RaftFollowerProgress(
                endpoint,
                coreState.CurrentTerm,
                durableIndex,
                tracker.GetCommitFrontierOrDefault(endpoint, -1),
                coreState.LocalCommittedIndex,
                walStallMs,
                tracker.IsReportingWalStall(endpoint),
                host.GetMonotonicTimestamp()));
        }
        
        // LogMismatch: the follower's log diverges at the prevLogIndex we sent.
        // committedIndex carries the follower's local max log at the time of rejection.
        // Backtrack formula: max(1, min(nextIndex[peer]-1, committedIndex+1)).
        // Taking min ensures we step back at least one position even when the follower's
        // max equals the anchor we just tried, preventing a livelock on repeated rejection
        // at the same anchor point.
        if (status == RaftOperationStatus.LogMismatch)
        {
            long currentNext  = tracker.GetNextIndexOrDefault(endpoint, committedIndex + 2);
            long backtracked  = Math.Max(1, Math.Min(currentNext - 1, committedIndex + 1));
            tracker.SetNextIndex(endpoint, backtracked);

            // The rejection attests to the highest id the peer holds: its raw max (or contiguous
            // anchor) in committedIndex, plus its presence and durable reports when it carries them.
            // Progress recorded above all of them is stale: the peer's log shrank — a member
            // restarted with an empty log under the same endpoint, which the roster never re-admits
            // and so never resets. Lower the records so no repair is anchored above what the peer
            // holds (the previous incarnation's presence frontier raised every hole repair above a
            // blank peer, forever), and so the snapshot rescue no longer believes the peer holds a
            // range it lost. The regression note makes the next heartbeat re-ship from the reported
            // position, exempt from no-progress pacing, exactly as a crash-restart that lost its
            // commit markers is re-supplied.
            long attestedMax = Math.Max(committedIndex, Math.Max(presentIndex, durableIndex));
            if (coreState.NodeState == RaftNodeState.Leader && committedIndex >= 0 && tracker.LowerProgressTo(endpoint, attestedMax))
            {
                tracker.RecordRegressedFrontier(endpoint, committedIndex);

                logger.LogInfoRegressedFollowerFrontierLowered(host.LocalEndpoint, host.PartitionId, coreState.NodeState, endpoint, committedIndex);
            }

            // Anchored-repair note: the reported anchor is the peer's contiguous position, so the
            // next heartbeat ships an anchored batch from exactly there (SendHeartbeat's mismatch
            // trigger). This is the only repair driver when the missing range is part of the
            // leader's UNCOMMITTED inherited tail — the committed-gap backfill triggers all
            // measure zero in that state (both committed frontiers match), and without a driver a
            // new leader's promotion barrier that landed above the peer's gap can never gather
            // quorum under the over-gap ack gate. Paced through the heartbeat, never inline.
            if (coreState.NodeState == RaftNodeState.Leader && committedIndex >= 0)
                tracker.RecordMismatchAnchor(endpoint, committedIndex);

            // A rejection of a batch anchored on an entry this leader compacted cannot be repaired
            // by any batch: the follower accepts such an anchor only inside its committed prefix,
            // and the leader no longer has the anchor entry to send. Without this, the note above
            // re-sent the same batch on every heartbeat forever. Two refusals in a
            // row, so that one reordered stale rejection does not cost a snapshot.
            if (coreState.NodeState == RaftNodeState.Leader)
            {
                (int refusals, long anchor) = tracker.RecordCompactedAnchorRefusal(endpoint, durableIndex);
                if (refusals >= CompactedAnchorRefusalsBeforeSnapshot)
                {
                    RaftNode? node = FindNode(endpoint);
                    if (node is not null)
                    {
                        if (refusals == CompactedAnchorRefusalsBeforeSnapshot)
                            logger.LogWarnCompactedAnchorRefused(host.LocalEndpoint, host.PartitionId, coreState.NodeState, endpoint, anchor, refusals);

                        await sender.EscalateCompactedAnchorRefusalAsync(node, anchor).ConfigureAwait(false);
                    }
                }
            }

            logger.LogDebugBacktrackingNextIndex(
                host.LocalEndpoint,
                host.PartitionId,
                coreState.NodeState,
                endpoint,
                currentNext,
                backtracked,
                committedIndex
            );

            return;
        }

        if (committedIndex > 0)
        {
            tracker.AdvanceStartCommitIndex(endpoint, committedIndex);

            logger.LogTraceSuccessfullyCompletedLogs(host.LocalEndpoint, host.PartitionId, coreState.NodeState, endpoint, timestamp, committedIndex, (currentTime - timestamp).TotalMilliseconds);
        }

        if (status != RaftOperationStatus.Success)
        {
            // A saturated follower is the one rejection that must change the leader's behaviour
            // rather than just its logs. Every other status here is a condition the next batch
            // might resolve; this one is the follower saying it has no room, so re-sending
            // immediately is what keeps it from ever having room. Pause entry-carrying backfill
            // to this peer for a window and let its queue drain.
            // A follower whose partition executor is held by a snapshot install refuses entry-carrying
            // appends the same way, for the same reason: nothing it is sent can be applied until the
            // install ends, and queueing it there is what ran a follower out of memory mid-install. The
            // pause renews on every refusal, so it lasts as long as the install does; the install's own
            // completion then advances this peer's cursors to the installed boundary, and the heartbeat
            // round's anchored backfill resumes from there.
            if (status is RaftOperationStatus.FollowerWalSaturated or RaftOperationStatus.FollowerInstallingSnapshot)
                tracker.PauseBackfill(endpoint, host.Configuration.FollowerSaturationBackoff);

            logThrottle.LogFailedAppendAck(status, endpoint, timestamp, committedIndex);

            return;
        }

        // Record the follower's self-reported commit frontier — SUCCESS acks only. The
        // committedIndex field is overloaded: on Success it carries the follower's gap-aware
        // committed frontier (or -1: "nothing committed" on the single-fsync path, "no report"
        // from a legacy-path heartbeat ack), while rejection acks reuse the same field for the
        // follower's raw max log id (the LogMismatch backtrack anchor, the saturation report).
        // A raw max log sits arbitrarily far ABOVE the committed frontier whenever the log has
        // an uncommitted or non-contiguous tail — precisely the state of a follower whose
        // frontier stalled behind a lost commit marker while the unanchored live-propose
        // broadcast keeps growing its log. Folding a rejection's value into this map therefore
        // pinned an over-estimate that no later truthful (lower) report could correct, so
        // SendHeartbeat computed followerGap ≈ 0 and never backfilled the peer: its commit
        // frontier stalled forever while its log grew (the Jepsen stranded-replica findings).
        //
        // The update is last-writer-wins, not monotonic, for the same reason. The follower is
        // the only authority on its own frontier, and a genuine regression (crash-restart that
        // lost lazy commit markers) must be able to LOWER the record so the gap becomes visible
        // to the heartbeat backfill gate again. A reordered stale ack can transiently lower it
        // too — that costs one redundant, idempotent backfill batch and self-corrects on the
        // peer's next ack, whereas refusing lower reports cost a permanently stranded replica.
        // -1 is recorded only as an initial seed: a fresh follower must still enter the map so
        // SendHeartbeat's TryGetValue lag check sees it at all, but a legacy heartbeat ack's
        // "no report" must not erase a real frontier already recorded from an append ack.
        if (committedIndex >= 0 || !tracker.HasCommitFrontier(endpoint))
            tracker.SetCommitFrontier(endpoint, committedIndex);

        // Feed the backfill-convergence probe. This ack is the only EVIDENCE about whether the
        // batches already shipped to this peer helped: a frontier above the one at the last ship
        // drops the probe, a frontier at or below it proves the outstanding ship(s) fruitless and
        // grows the streak — once, however many ships or acks pile up. Ships themselves no longer
        // grow it (a peer that is dead or restarting answers nothing, and pacing it on silence
        // starved its repair the moment it returned). Must run BEFORE the fast-path re-supplies
        // below, so the streak this ack proves paces this ack's own follow-on batch — that
        // ordering is what breaks the network-speed ping-pong after a single fruitless ship.
        if (committedIndex >= 0)
        {
            tracker.RecordBackfillAckFrontier(endpoint, committedIndex);
            tracker.ClearCompactedAnchorIfCovered(endpoint, committedIndex);
            tracker.PruneResolutionShipments(endpoint, committedIndex);
        }

        // Same-term success acks double as leadership proof for the read-index confirmation round
        // (the check-quorum contact was recorded above, for every same-term reply). Only term-stamped
        // acks count — an unstamped (-1) ack passed the term fence above by default and could belong
        // to an earlier stint of this node's leadership.
        if (responseTerm >= 0 && endpoint != host.LocalEndpoint && coreState.NodeState == RaftNodeState.Leader)
            await readIndex.RegisterAckAsync(endpoint).ConfigureAwait(false);

        // Everything below this guard derives replication progress from committedIndex, so it
        // requires an actual report. A Success ack with committedIndex < 0 carries NO frontier
        // information — current followers report their true frontier on every Success ack in both
        // commit modes, but a peer from a release whose two-fsync heartbeat ack still reports -1
        // can share the cluster during a rolling upgrade. Feeding the -1 through the progress math
        // fabricated a catch-up target out of nothing: right after an election win the optimistic
        // seed holds matchIndex = 0, a -1 report left newMatchIndex at 0, nextIndex became
        // 0 + 1 = 1, and the eager fast path below shipped a backfill anchored at 1 for a peer
        // whose real frontier was millions of entries higher. On a compacted WAL that anchor can
        // never be served, so every leadership change on a busy partition produced a refused
        // batch and then a full snapshot transfer to an in-sync voter (the Caraxes "anchored at
        // 1" soak finding) — and before the refusals escalated at the choke point, a permanently
        // wedged cluster. A no-report ack must leave matchIndex, nextIndex, the fast-path
        // triggers and the regression detection untouched; the -1 frontier seed above is still
        // recorded so quiescence counts the peer as contacted, and the proposal quorum
        // accounting below still runs.
        if (committedIndex >= 0)
        {
            // Success: advance matchIndex and nextIndex for this peer so the backfill loop
            // knows the follower has caught up to at least committedIndex. matchIndex stays monotonic
            // (a stale in-flight ack must not drag a peer's recorded progress backwards), so the prior
            // value is captured first — it is the only evidence of a genuine frontier regression, which
            // the fast-path re-supply below keys on.
            // newMatchIndex mirrors matchIndex[endpoint] locally — this method previously re-read the
            // dictionary up to four more times below (a string hash + compare each) for a value fully
            // determined right here on the highest-frequency inbound message a leader handles.
            bool hadMatchIndex = tracker.TryGetMatchIndex(endpoint, out long priorMatchIndex);
            long newMatchIndex = priorMatchIndex;
            if (!hadMatchIndex || committedIndex > priorMatchIndex)
            {
                newMatchIndex = committedIndex;
                tracker.SetMatchIndex(endpoint, committedIndex);
            }
            tracker.SetNextIndex(endpoint, newMatchIndex + 1);

            // Both re-supply branches below skip a peer whose whole gap is already in flight to it as
            // live commit or rollback broadcasts, queued at quorum or shipped
            // (ReplicationTracker.AreResolutionsInFlight). That is the steady state of the slower
            // follower: its propose ack reports a frontier one batch below the commit this leader
            // has just made, and a re-supply then read and shipped that batch a second time on
            // every proposal. A broadcast that does not land ages out after HeartbeatInterval and
            // the re-supply runs again; the heartbeat's own backfill triggers are not gated.
            long ackTicks = host.GetMonotonicTimestamp();

            // Immediately ship the next bounded batch only while an active catch-up is in progress,
            // so a multi-batch backfill converges without stalling a full heartbeat per batch. This
            // must honour the same BackfillThreshold gate as the heartbeat path: a follower lagging by
            // ≤ threshold is intentionally not actively backfilled (small lag rides on normal
            // replication), and eagerly catching it up here would, e.g., make a barely-behind node look
            // fresh enough to receive a leadership transfer it should not.
            if (coreState.NodeState == RaftNodeState.Leader
                && host.Configuration.BackfillEnabled
                && coreState.LocalCommittedIndex - newMatchIndex > host.Configuration.BackfillThreshold
                && !ResolutionsInFlight(endpoint, newMatchIndex, ackTicks))
            {
                RaftNode? behindNode = RaftPeers.FindByEndpoint(host.Nodes, endpoint);
                if (behindNode is not null)
                    await sender.TrySendBackfillBatchAsync(behindNode, committedIndex, host.HybridLogicalClock.TrySendOrLocalEvent(host.LocalNodeId)).ConfigureAwait(false);
            }

            // Far-behind re-supply: a follower whose reported frontier trails the leader by more
            // than BackfillThreshold is streamed forward here on its own ack (anchored normally via
            // nextIndex), so a multi-batch catch-up converges without stalling a heartbeat per batch. This
            // mirrors the eager catch-up above but keys on the reported committed frontier rather than
            // matchIndex. Runs in both commit modes: a follower can lose commit markers in a crash
            // on either path, and this ack is its report of that state.
            if (coreState.NodeState == RaftNodeState.Leader
                && host.Configuration.BackfillEnabled
                && committedIndex >= 0
                && coreState.LocalCommittedIndex - committedIndex > host.Configuration.BackfillThreshold
                && !ResolutionsInFlight(endpoint, committedIndex, ackTicks))
            {
                RaftNode? behindNode2 = RaftPeers.FindByEndpoint(host.Nodes, endpoint);
                if (behindNode2 is not null)
                    await sender.TrySendBackfillBatchAsync(behindNode2, committedIndex, host.HybridLogicalClock.TrySendOrLocalEvent(host.LocalNodeId)).ConfigureAwait(false);
            }

            // Commit-frontier REGRESSION detection (crash-restart signature) — detection only; the repair
            // is done by SendHeartbeat, not here. A follower that restarted after losing its lazy commit
            // markers reports a frontier BELOW what the leader's monotonic matchIndex already recorded.
            //
            // This must NOT re-ship inline. An earlier version did, and it livelocked the cluster under load:
            // the anchored re-supply issues a WAL read plus an AppendLogs on the hot per-ack path, and when
            // it fires on a peer that is NOT genuinely crash-restarted — a reordered ack during ordinary
            // catch-up can transiently satisfy the "below matchIndex" test — the anchored batch fights the
            // in-flight forward catch-up (log-hole truncate → re-replicate) and starves the executor enough
            // to stall elections. So detection is split from action:
            //   * Here (cheap, per ack): if the ack looks like a genuine regression, RECORD the reported
            //     frontier. If instead the ack shows the peer at/above its recorded match (normal progress),
            //     CLEAR any pending note — a transient reordering self-heals before the next heartbeat and
            //     never triggers a re-supply.
            //   * In SendHeartbeat (paced, once per interval): act on any note still standing.
            // The "was caught up" clause (priorMatchIndex within BackfillThreshold of coreState.LocalCommittedIndex)
            // excludes a still-climbing joining/far-behind follower, whose low acks are catch-up, not
            // regression — those are handled by the threshold paths above.
            if (coreState.NodeState == RaftNodeState.Leader && committedIndex >= 0)
            {
                bool frontierRegressed = hadMatchIndex
                    && committedIndex < priorMatchIndex
                    && priorMatchIndex >= coreState.LocalCommittedIndex - host.Configuration.BackfillThreshold;

                if (frontierRegressed)
                    tracker.RecordRegressedFrontier(endpoint, committedIndex);
                else if (committedIndex >= newMatchIndex)
                    tracker.ClearRegressedFrontier(endpoint);
            }
        }

        if (!proposals.TryGet(timestamp, out RaftProposalQuorum? proposal))
            return;

        if (proposal.State != RaftProposalState.Incomplete)
            return;

        proposal.MarkNodeCompleted(endpoint);

        if (!proposal.HasQuorum())
        {
            logger.LogInfoProposalPartiallyCompletedAt(host.LocalEndpoint, host.PartitionId, coreState.NodeState, timestamp, (currentTime - proposal.StartTimestamp).TotalMilliseconds);
            return;
        }

        logger.LogInfoProposalCompletedAt(host.LocalEndpoint, host.PartitionId, coreState.NodeState, timestamp, (currentTime - proposal.StartTimestamp).TotalMilliseconds);

        if (CompleteQuorum(proposal, timestamp, ackStartTicks) && CommitAtQuorum is { } commitAtQuorum)
            await commitAtQuorum(proposal, timestamp).ConfigureAwait(false);
    }

    /// <summary>
    /// Runs the leader's commit of a fast-path proposal when its propose quorum became durable
    /// (<see cref="WalCompletionRouter.CommitAtQuorumAsync"/>). Set once, by the state machine, after
    /// the completion router exists. While it is null <see cref="CompleteQuorum"/> never reports a
    /// commit at quorum, and the commit takes effect at the marker's completion as it did before.
    /// </summary>
    internal Func<RaftProposalQuorum, HLCTimestamp, Task>? CommitAtQuorum { get; set; }

    /// <summary>
    /// Aligns every proposal that is short of quorum with the current voters of the partition, and
    /// completes the ones whose quorum then holds. Runs on the leader tick.
    ///
    /// <para><b>Reason.</b> A proposal is registered with the voters of that moment, and an ack is
    /// what completes it. When voters leave the replica set (or the roster) first, the acks that the
    /// old majority needs never arrive. A partition trimmed to one voter then keeps the proposal
    /// pending for the rest of the term while later proposals commit above it. The leader applies
    /// nothing above a pending entry, so its applied frontier stays below its commit frontier, no
    /// leadership confirmation completes, and each replica change is refused, including the one that
    /// adds the replicas back.</para>
    ///
    /// <para><b>Safety.</b> The entry commits when a majority of the current voters holds it, which is
    /// the rule every later proposal already follows. Each proposal is counted by its own acks: a
    /// later commit is no proof for an earlier entry, because a follower can acknowledge an entry
    /// above a hole in its log.</para>
    ///
    /// <para><b>Placement.</b> The heartbeat retry cannot host this step: a leader without peers sends
    /// no heartbeat, and that is the leader that needs it. The tick is also often enough to drop the
    /// ack of a voter that left before a new voter can be promoted in its place.</para>
    /// </summary>
    public ValueTask AlignUnresolvedProposalsAsync() =>
        proposals.HasUnresolvedProposal() ? AlignUnresolvedProposalsCoreAsync() : ValueTask.CompletedTask;

    private async ValueTask AlignUnresolvedProposalsCoreAsync()
    {
        long term = coreState.CurrentTerm;

        try
        {
            proposals.CollectUnresolved(alignScratch);

            foreach ((HLCTimestamp ticket, RaftProposalQuorum proposal) in alignScratch)
            {
                // A commit below can step this leader down. The demotion fails every waiter and
                // clears the registry, and a pooled proposal may then serve another ticket.
                if (coreState.NodeState != RaftNodeState.Leader || coreState.CurrentTerm != term
                    || !proposals.TryGet(ticket, out RaftProposalQuorum? current) || !ReferenceEquals(current, proposal))
                    break;

                if (!proposal.AlignVoters(host, out List<string>? removed, out List<string>? added))
                    continue;

                bool hasQuorum = proposal.HasQuorum();

                if (logger.IsEnabled(LogLevel.Information))
                    logger.LogInfoProposalVotersChanged(
                        host.LocalEndpoint, host.PartitionId, coreState.NodeState, ticket,
                        proposal.Logs.Count > 0 ? proposal.Logs[0].Id : -1,
                        removed is null ? "none" : string.Join(',', removed),
                        added is null ? "none" : string.Join(',', added),
                        hasQuorum);

                if (hasQuorum && CompleteQuorum(proposal, ticket, quorumStartTicks: 0) && CommitAtQuorum is { } commitAtQuorum)
                    await commitAtQuorum(proposal, ticket).ConfigureAwait(false);
            }
        }
        finally
        {
            alignScratch.Clear();
        }
    }

    /// <summary>
    /// The step a proposal takes once <see cref="RaftProposalQuorum.HasQuorum"/> first holds: mark it
    /// Completed, release the caller (the manual two-phase propose, or the single-fsync fast path),
    /// and enqueue the commit marker. Reached from the follower ack that made the quorum, from the
    /// leader tick when a change of the voters made it
    /// (<see cref="AlignUnresolvedProposalsAsync"/>), or — for a proposal fanned out before its local
    /// write — from the leader's own propose completion when the followers' acks got there first
    /// (<see cref="WalCompletionRouter"/>).
    /// </summary>
    /// <param name="quorumStartTicks">Round-stage stamp of the step that made the quorum (0 when stages are off).</param>
    /// <returns>
    /// True when the proposal took the single-fsync fast path and its commit marker was enqueued as
    /// bookkeeping only: the caller must then run <see cref="CommitAtQuorum"/> for it, in the same
    /// executor operation, so the commit takes effect now and not when the marker is written.
    /// </returns>
    public bool CompleteQuorum(RaftProposalQuorum proposal, HLCTimestamp timestamp, long quorumStartTicks)
    {
        proposal.SetState(RaftProposalState.Completed);

        // Round stages (off by default): the step that made the quorum ends the replication stage.
        if (quorumStartTicks != 0)
        {
            RoundStageInstrumentation.Record(RoundStage.LeaderReplication, proposal.FanoutStageTicks);
            RoundStageInstrumentation.Record(RoundStage.LeaderAck, quorumStartTicks);
        }

        // Observability (off in production): report the acknowledgements that carried this proposal to commit
        // quorum — the local leader (a voter, implicitly durable) plus every registered voter that acked.
        // Learner acks never appear here (learners are not registered in the quorum). A live quorum-discipline
        // checker uses these to verify each commit had a voter majority and no learner was counted.
        if (host.CommitAckObservationEnabled)
        {
            long committedId = proposal.LastLogIndex;
            int votersTotal = host.Nodes.Count(n => host.IsVoter(n.Endpoint)) + 1; // +1 for the local leader
            List<RaftCommitAckObservation> acks =
            [
                new(host.PartitionId, committedId, coreState.CurrentTerm, host.LocalEndpoint, host.IsVoter(host.LocalEndpoint), votersTotal),
            ];
            foreach (string acker in proposal.CompletedEndpoints())
                acks.Add(new RaftCommitAckObservation(host.PartitionId, committedId, coreState.CurrentTerm, acker, host.IsVoter(acker), votersTotal));
            host.ObserveCommitAcks(acks);
        }

        if (!proposal.AutoCommit)
        {
            logger.LogInfoProposalNoAutoCommit(host.LocalEndpoint, host.PartitionId, coreState.NodeState, timestamp);
            // Manual two-phase: the public ReplicateLogs(autoCommit:false) caller awaits the
            // propose phase, which succeeds here on propose-quorum-durable (the explicit commit
            // comes later via CommitLogs, whose result returns through the reply-correlation path,
            // not this waiter). CheckTicketCompletion historically reported {AutoCommit:false,
            // Completed} as Committed, so complete the waiter the same way — otherwise the caller
            // blocks until the 10 s timeout. CompleteLeaderCommit/Rollback fire TrySetResult again
            // later; both are idempotent no-ops once this has run.
            proposals.CompleteWaiterOnSuccess(proposal, proposal.LastLogIndex, ProposalReplySite.ManualProposeQuorum);
            return false;
        }

        // Single-fsync fast path: release the client ticket on propose-quorum-durable,
        // ahead of the commit fsync below. No-op unless WalSingleFsyncCommit is on.
        proposals.TryReleaseTicketOnQuorumDurable(proposal);

        WALWriteOperation operation = wal.EnqueueCommit(proposal.Logs);
        sender.RecordResolutionQueued(proposal.Logs);
        Scheduling.RaftPendingWalOperation pendingAutoCommit = proposals.RentPending();
        pendingAutoCommit.Proposal = proposal;
        pendingAutoCommit.TicketId = timestamp;

        // On the fast path the commit takes effect now: the caller applies the entries and sends
        // the resolution in this same operation, and the marker write that was just enqueued only
        // records the commit in the store.
        bool commitsAtQuorum = CommitAtQuorum is not null && proposals.CommitsAtQuorum(proposal);
        pendingAutoCommit.CommittedAtQuorum = commitsAtQuorum;

        proposals.TrackPending(operation.OperationId, pendingAutoCommit);

        return commitsAtQuorum;
    }

    /// <summary>
    /// Rejections in a row of batches anchored on a compacted entry before the leader escalates to
    /// a snapshot. Two, not one: a single reordered rejection from an earlier batch must not cost a
    /// whole-partition transfer, and the snapshot sender's own pacing covers everything after.
    /// </summary>
    private const int CompactedAnchorRefusalsBeforeSnapshot = 2;

    private bool ResolutionsInFlight(string endpoint, long frontier, long nowTicks)
    {
        if (!tracker.AreResolutionsInFlight(endpoint, frontier, coreState.LocalCommittedIndex, nowTicks, host.Configuration.HeartbeatInterval))
            return false;

        KommanderMetrics.RecordResupplySkippedInFlight(host.PartitionId);
        return true;
    }

    private RaftNode? FindNode(string endpoint)
    {
        IReadOnlyList<RaftNode> nodes = host.Nodes;
        for (int i = 0; i < nodes.Count; i++)
        {
            if (nodes[i].Endpoint == endpoint)
                return nodes[i];
        }

        return null;
    }

    private void RecordPeerWalStall(string endpoint, long walStallMs, long committedIndex, long durableIndex)
    {
        switch (tracker.RecordWalStallReport(endpoint, walStallMs))
        {
            case ReplicationTracker.WalStallTransition.Began:
                logger.LogWarning(
                    "[{LocalEndpoint}/{PartitionId}/{State}] Peer {Endpoint} reports a durable-write stall: its oldest pending WAL write has been unanswered by its storage engine for {AgeMs} ms (durable frontier {DurableIndex}, protocol frontier {CommitIndex}, committed here {LocalCommitted}). Entry-carrying backfill and snapshot transfers to it are deferred while the stall persists — neither can land until its disk answers — and WAL retention is held at its durable frontier within CompactionLiveReplicaLagBudget",
                    host.LocalEndpoint, host.PartitionId, coreState.NodeState, endpoint, walStallMs, durableIndex, committedIndex, coreState.LocalCommittedIndex);
                break;

            case ReplicationTracker.WalStallTransition.Ended:
                logger.LogWarning(
                    "[{LocalEndpoint}/{PartitionId}/{State}] Peer {Endpoint} no longer reports a durable-write stall (durable frontier {DurableIndex}, {Behind} entries behind the committed index); backfill and snapshot transfers to it resume",
                    host.LocalEndpoint, host.PartitionId, coreState.NodeState, endpoint, durableIndex, Math.Max(0, coreState.LocalCommittedIndex - Math.Max(durableIndex, 0)));
                break;
        }
    }
}
