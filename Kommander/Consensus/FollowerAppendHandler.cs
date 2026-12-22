using Kommander.Data;
using Kommander.Diagnostics;
using Kommander.Logging;
using Kommander.Scheduling;
using Kommander.Time;
using Kommander.WAL.Data;
using Microsoft.Extensions.Logging;

namespace Kommander.Consensus;

/// <summary>
/// The follower side of AppendEntries: term and membership validation, leader adoption, the Log
/// Matching check, and enqueueing the batch to the WAL.
///
/// <para><b>The rejection carries this node's term, not an echo of the sender's.</b> It is the only
/// channel through which a deposed leader can learn a higher term exists — pre-vote correctly stops
/// the bumped node from winning an election against a healthy quorum, so without this the leader
/// ships batches forever while this replica's frontier stays frozen (the Jepsen per-partition term
/// wedge).</para>
///
/// <para><b>The Log Matching classification order is load-bearing.</b> Term match is tested BEFORE
/// the hole test, because a shared <c>-1</c> term is a snapshot boundary whose term is unknown after
/// compaction, not a hole. Testing the hole first misreads that boundary and truncates the batch the
/// leader just shipped, which it re-ships and the follower re-truncates forever — a livelock that
/// strands the follower exactly one entry below the boundary. The stale-read guard before the
/// truncate exists for the same reason: the truncate is irreversible, so a queued-but-unread append
/// must never look like a hole.</para>
///
/// <para><b>A leader-compacted anchor inside the committed prefix matches.</b> A backfill batch that
/// starts at the leader's first retained entry carries <c>prevLogTerm = -1</c>, because the anchor is
/// the one entry the leader compacted. When that anchor lies at or below this node's committed
/// frontier, Leader Completeness makes the prefixes agree, so the batch is accepted. Rejecting it as
/// divergence looped forever: the leader's read had succeeded, so it recorded no refusal, started
/// no snapshot, and re-shipped the same batch on every heartbeat. Above the committed
/// frontier a <c>-1</c> anchor proves nothing and is still rejected.</para>
///
/// <para><b>An anchor this node compacted matches for the same reason.</b> The two nodes compact on
/// their own cadence, so the follower can delete the anchor row while the leader still holds it: a
/// checkpoint row certifies a prefix that is contiguous on disk before this node commits it, and
/// compaction then runs past the commit frontier row. The local term reads <c>-1</c>, and the
/// stale-read guard took that for a queued append and refused the batch on every heartbeat, forever
/// (nightly DST run 49818436341). An anchor that both the commit frontier and the contiguous presence
/// frontier cover is accepted without its term; an anchor that only one of them covers is not.</para>
///
/// <para><b>A heartbeat ack re-raises the hole report until the hole is repaired.</b> The
/// entry-carrying paths report a hole only at the moment a batch lands over it, and that edge
/// signal dies with the leadership that heard it. The heartbeat branch therefore sends a second,
/// LogMismatch-status response — alongside the normal Success ack, never instead of it — while
/// durable entries sit buffered above the contiguous presence frontier, so a standing hole
/// reaches whichever node leads now regardless of elections in between.</para>
///
/// <para><b>The report is debounced to holes whose repair anchor is STUCK.</b> Under load a
/// presence gap is routinely transient: appends ride multiple in-flight paths, so entries can
/// enqueue out of arrival order and the gap closes milliseconds later on its own. Reporting such
/// a gap makes the leader regress the peer's nextIndex and ship an anchored backfill batch that
/// duplicates entries already in flight — pure waste, per beat. The report therefore fires only
/// when the same anchor stood with a gap at the previous heartbeat ack too: a frontier that is
/// advancing repairs itself, a frontier that is pinned is the genuine hole this path exists for.
/// A pre-existing hole still reaches a NEW leader on its first beat (the stuck state carries
/// across elections, because it is follower-local); only a freshly formed hole waits one extra
/// beat before its first report.</para>
///
/// <para><b>The hole repair never deletes below the advertised commit frontier.</b> The blanket
/// truncation is licensed by one premise: a row above an unfilled gap cannot have earned quorum
/// credit here, so this node's advertised frontier stays below the gap. The committed-frontier
/// fence tests that premise instead of assuming it — a frontier that reaches the anchor means the
/// node advertises a prefix it does not hold, and the repair falls back to a backfill anchored at
/// the contiguous presence frontier.</para>
///
/// <para><b>Concurrency.</b> Invoked only on the partition executor thread; holds no locks by
/// design.</para>
/// </summary>
internal sealed class FollowerAppendHandler
{
    private readonly IRaftPartitionHost host;
    private readonly IRaftWalFacade wal;
    private readonly RaftPartitionCoreState coreState;
    private readonly ProposalRegistry proposals;
    private readonly RaftPartitionLogThrottle logThrottle;
    private readonly IRaftOperationReplySink replySink;
    private readonly ILogger<IRaft> logger;

    /// <summary>
    /// Adopts the sender as this term's leader and takes the durable step-down. Injected because the
    /// transition spans election, proposal and replication state; the same delegate serves the
    /// snapshot-install path so the two can never drift apart.
    /// </summary>
    private readonly Func<string, long, Task> adoptLeaderAsync;

    public FollowerAppendHandler(
        IRaftPartitionHost host,
        IRaftWalFacade wal,
        RaftPartitionCoreState coreState,
        ProposalRegistry proposals,
        RaftPartitionLogThrottle logThrottle,
        IRaftOperationReplySink replySink,
        ILogger<IRaft> logger,
        Func<string, long, Task> adoptLeaderAsync)
    {
        this.host = host;
        this.wal = wal;
        this.coreState = coreState;
        this.proposals = proposals;
        this.logThrottle = logThrottle;
        this.replySink = replySink;
        this.logger = logger;
        this.adoptLeaderAsync = adoptLeaderAsync;
    }

    /// <summary>
    /// Presence-frontier anchor observed with a standing gap at the previous heartbeat ack, or -1
    /// when the log was contiguous then. The heartbeat hole report fires only when the current
    /// anchor equals this value — a gap whose frontier is advancing is in-flight reordering that
    /// repairs itself, and reporting it would regress the peer's nextIndex and trigger a redundant
    /// anchored backfill (see the class remarks). Executor thread only; deliberately NOT reset on
    /// leader changes, so a hole that pre-dates an election is reported to the new leader on its
    /// first beat.
    /// </summary>
    private long lastHeartbeatGapAnchor = -1;

    private void CompleteReply(ulong? correlationId, RaftResponse response)
    {
        if (correlationId is not null)
            replySink.TryComplete(correlationId.Value, response);
    }

    public async Task AppendLogsCoreAsync(
        string endpoint,
        long leaderTerm,
        HLCTimestamp timestamp,
        List<RaftLog>? logs,
        long prevLogIndex = 0,
        long prevLogTerm = 0,
        ulong? replyCorrelationId = null,
        bool quiesce = false,
        long retentionFloor = 0,
        long retentionBudget = 0
    )
    {
        long appendStartTicks = logs is { Count: > 0 } ? RoundStageInstrumentation.Stamp() : 0;

        if (coreState.CurrentTerm > leaderTerm)
        {
            logger.LogWarning("[{LocalEndpoint}/{PartitionId}/{State}] Received logs from a leader {Endpoint} with old ReceivedTerm={Term} CurrentTerm={CurrentTerm}. Ignoring...", host.LocalEndpoint, host.PartitionId, coreState.NodeState, endpoint, leaderTerm, coreState.CurrentTerm);

            // The rejection carries THIS node's coreState.CurrentTerm (not an echo of the sender's stale term):
            // it is the only channel through which a deposed leader can learn a higher term exists.
            // A node whose term was bumped by a failed election rejects every AppendLogs here — before
            // the WAL is ever touched — so if this reply echoed the stale term, the sender would keep
            // shipping batches forever ("send=True" every round) while this node's committed frontier
            // stays frozen, and pre-vote (correctly) prevents the higher term from propagating by
            // election against a healthy leader. Raft §5.1 closes the loop on the receiving side:
            // CompleteAppendLogsAsync steps down and adopts any response term above its own.
            host.EnqueueResponse(endpoint, new(
                RaftResponderRequestType.CompleteAppendLogs, 
                new(endpoint), 
                FollowerAcks.Build(host, wal, coreState.CurrentTerm, timestamp, RaftOperationStatus.LeaderInOldTerm, -1)
            ));
            
            return;
        }

        // Vacated-leadership fence, for the quiesce marker only. The sender itself stated, on the
        // vote path, that it leads no term up to this one (RaftPartitionCoreState.NoteNotLeading):
        // it restarted, or it stepped down, after it sent this marker. One leader per term and no
        // way back into a term a node left as a follower make that statement final, so this is a
        // delayed message of a leadership that ended.
        //
        // Only the marker is refused. Every other effect of a late append is bounded, which is why
        // Raft tolerates late appends at all: an entry is a real entry of that term, and a refreshed
        // election timer costs one timeout. A marker is not bounded. It tells this follower to stop
        // timing its leader and to trust SWIM, and SWIM reports the restarted node Alive. In Jepsen
        // lost-tail run 45829910335 a marker stayed in the dead leader's TCP send buffer through a
        // network isolation and arrived five seconds after that leader had restarted into a storage
        // quarantine. Two followers accepted it, went quiet, and denied every pre-vote of the two
        // voters that held the full log; the quarantined node could not campaign, and the partition
        // had no leader for the rest of the run.
        //
        // A marker carries no entries, so dropping it loses nothing. No reply: the sender already
        // knows it does not lead, and an ack would only say that this follower still listens to it.
        if (quiesce && coreState.IsKnownNotLeading(endpoint, leaderTerm))
        {
            logger.LogWarnIgnoringQuiesceMarkerFromVacatedLeader(
                host.LocalEndpoint, host.PartitionId, coreState.NodeState, endpoint, leaderTerm);

            return;
        }

        // Membership fence: a valid AppendEntries authoritatively identifies a term's leader, but only a
        // committed roster member can legitimately be one. Without this, any endpoint reachable through
        // the transport (e.g. registered in the transport map before joining membership) could be adopted
        // as leader merely by sending logs with a fresh term, churning an established partition's
        // leadership. Skipped for the already-accepted leader so a roster snapshot that briefly lags a
        // role change cannot make a follower reject its real leader.
        if (host.Leader != endpoint && !host.IsMember(endpoint))
        {
            logger.LogWarning("[{LocalEndpoint}/{PartitionId}/{State}] Ignoring AppendLogs from non-member {Endpoint} Term={Term}", host.LocalEndpoint, host.PartitionId, coreState.NodeState, endpoint, leaderTerm);

            host.EnqueueResponse(endpoint, new(
                RaftResponderRequestType.CompleteAppendLogs,
                new(endpoint),
                FollowerAcks.Build(host, wal, leaderTerm, timestamp, RaftOperationStatus.LogsFromAnotherLeader, -1)
            ));

            return;
        }

        // One-leader-per-term fence (Raft §5.2). While this node holds Leader state for leaderTerm,
        // its election quorum proves no other node can legitimately lead the same term, so an
        // equal-term AppendLogs from another endpoint is a protocol violation — not a leadership
        // announcement — and adopting the sender would abdicate real leadership and orphan the
        // term's in-flight replication. The observed source is a zombie broadcast: a deposed peer
        // whose queued WAL commit completion fanned out AppendLogs stamped with a term it adopted
        // but never won (a Caraxes split-brain: the resumed node adopted the new term from
        // the elected leader's own traffic, then re-broadcast under it, and the elected leader
        // stepped down inside its own term). The fence deliberately covers ONLY the Leader state:
        // a follower's host.Leader legitimately lags one term behind (the vote path adopts a higher
        // term while keeping old leader knowledge until the winner's first AppendLogs), so for a
        // follower a same-term sender that conflicts with host.Leader is usually the real new
        // leader announcing itself and must still be adopted below.
        if (coreState.NodeState == RaftNodeState.Leader && coreState.CurrentTerm == leaderTerm)
        {
            logger.LogWarning(
                "[{LocalEndpoint}/{PartitionId}/{State}] Rejecting AppendLogs from {Endpoint} claiming leadership of our own term {Term} — one leader per term; not adopting.",
                host.LocalEndpoint, host.PartitionId, coreState.NodeState, endpoint, leaderTerm);

            host.EnqueueResponse(endpoint, new(
                RaftResponderRequestType.CompleteAppendLogs,
                new(endpoint),
                FollowerAcks.Build(host, wal, coreState.CurrentTerm, timestamp, RaftOperationStatus.LogsFromAnotherLeader, -1)
            ));

            return;
        }

        // Clock fence: the timestamp would move this node's clock past MaxClockOffset. The whole message
        // is refused here, ahead of the leader adoption, the merge and the write (see PeerClockFence for
        // why the merge alone must never be skipped). No reply: to the sender this is a lost message, so
        // a leader with a fast clock loses its quorum contact and steps down, and this follower's election
        // timer, which only an accepted append resets, replaces it.
        //
        // A quiesced follower has no such timer. It trusts SWIM, and SWIM reports the sender Alive. If it
        // stayed quiesced, a range whose leader's clock went wrong would keep a leader that nobody
        // listens to. So the refusal ends quiescence.
        if (host.RefusesClockOf(endpoint, timestamp, PeerClockFence.Append))
        {
            coreState.SetQuiesced(false);
            return;
        }

        // leaderTerm >= coreState.CurrentTerm is guaranteed here (the coreState.CurrentTerm > leaderTerm case returned
        // above). A valid AppendEntries authoritatively identifies the single leader of leaderTerm,
        // so adopt it regardless of whom we voted for this term. Granting a vote to a candidate does
        // not make it the leader: under a vote split a different candidate can win the term with
        // another quorum, so gating leader acceptance on our vote record (expectedLeaders) would
        // make this follower reject the real leader forever and wedge the partition. expectedLeaders
        // must constrain voting only, never leader acceptance.
        if (host.Leader != endpoint || coreState.CurrentTerm != leaderTerm || coreState.NodeState != RaftNodeState.Follower)
        {
            // Identical to the snapshot-install adoption, and deliberately the same call: both are
            // leader RPCs that authoritatively identify the term's leader, so they must take exactly
            // the same durable step-down. Keeping two copies in step by hand is how one of them drifts.
            await adoptLeaderAsync(endpoint, leaderTerm).ConfigureAwait(false);
        }

        coreState.LastHeartbeat = host.HybridLogicalClock.ReceiveEvent(host.LocalNodeId, timestamp);
        // A received AppendLogs (heartbeat or real batch) is the primary "we heard from the leader"
        // signal. Anchor the monotonic shadow to local now so the follower election gate measures the
        // silence interval on the local clock — this is the exact site whose HLC subtraction used to
        // freeze the timeout for the length of a leader's clock skew.
        coreState.LastHeartbeatTicks = host.GetMonotonicTimestamp();
        // Leader contact proper: the sender passed every fence above, so it IS the term's leader.
        // Recorded even when the batch below is refused (LogMismatch, RestoreInProgress...) — a
        // refusal still proves the leader is alive, and this tick only releases the recent-vote
        // cooldown in favour of the standard election timer.
        coreState.LastLeaderContactTicks = coreState.LastHeartbeatTicks;
        // A quiesce-flagged message tells us to stop expecting heartbeats and gate elections
        // on SWIM liveness instead.  Any non-quiesce AppendLogs (real logs or normal heartbeat)
        // wakes us back up by clearing the flag.
        coreState.SetQuiesced(quiesce);

        // Hold this node's WAL compaction where the leader holds its own. The leader keeps the log
        // for a replica that is behind; without the same hold here, this node compacts to its
        // checkpoint and, if it leads next, cannot serve that replica from the log — the leader
        // change turns a catch-up by backfill into a whole-partition snapshot. Applied from every
        // accepted AppendLogs, so it stays fresh while the leader beats and goes stale (the WAL
        // ignores it) when the leader stops. Zero is no statement: a leader that predates the field,
        // or one that has not computed a floor in its term yet, leaves the last floor in place.
        if (retentionFloor > 0)
            wal.SetLiveReplicaRetentionFloor(retentionFloor, retentionBudget);

        // ── Pre-restore fence ─────────────────────────────────────────────────────────────
        // Until Phase 2 of the restore has run, every frontier below is at its init: the contiguous
        // presence frontier is 0, the commit frontier is 0, and the WAL's in-memory bookkeeping has
        // not been reconstructed from disk. The term and leader adoption above still happen (the
        // leader must be able to teach a restarting node its term, and the ack keeps the peer
        // counted as reachable), but nothing here may act on, write over, or REPORT that state:
        //
        //   * An entry-carrying batch is refused with RestoreInProgress and no position. Accepting
        //     it would enqueue rows over a frontier of 1 whose bookkeeping the restore is about to
        //     replace wholesale, and its completion would ack a presence frontier of 0.
        //   * A heartbeat is acked with NO position (-1) and NO hole report. On the Caraxes
        //     bank-leader-kill restart the pre-restore heartbeat ack reported commit index 0 and the
        //     buffered live entries above it raised "Log hole above contiguous frontier 0"; the
        //     leader anchored its backfill at 1, could not serve it below its compaction floor, and
        //     escalated to a full snapshot transfer three seconds before the restore finished with
        //     the node's real frontier at 5,460,763 — millions of entries above the floor. The
        //     leader treats -1 as "no report" and leaves every cursor where it was; the first ack
        //     after the restore carries the truth.
        //
        // The restore itself is Phase 1 (a WAL read) plus Phase 2 on this executor, so the window is
        // the read's length — seconds on a large log — and a leader with quorum elsewhere loses
        // nothing by waiting for it, exactly as it did while the node was down.
        if (!coreState.Restored)
        {
            bool entryCarrying = logs is { Count: > 0 };
            coreState.AppendsAnsweredBeforeRestore++;

            if (entryCarrying)
                logThrottle.LogAppendRefusedBeforeRestore(endpoint, logs!.Count);

            host.EnqueueResponse(endpoint, new(
                RaftResponderRequestType.CompleteAppendLogs,
                new(endpoint),
                FollowerAcks.BuildWithoutPosition(host, leaderTerm, timestamp,
                    entryCarrying ? RaftOperationStatus.RestoreInProgress : RaftOperationStatus.Success)
            ));

            CompleteReply(replyCorrelationId, entryCarrying ? RaftResponseStatic.RestoreInProgressResponse : RaftResponseStatic.NoneResponse);
            return;
        }

        // ── Lost-synced-writes quarantine: the leader's frontier as evidence ──────────────
        // An empty heartbeat carries the leader's own contiguous frontier in the Log Matching pair
        // (HeartbeatDriver). While this partition is quarantined by its storage's lost-synced-writes
        // verdict, a frontier equal to ours proves — by the Log Matching Property — that our log is
        // the leader's whole log, stale prefix or not, so the quarantine may lift without waiting
        // for a write to pass the stale frontier. A leader that predates the field sends 0 and
        // proves nothing; the frontier and term conditions still lift the quarantine then.
        if (coreState.LostSyncedWritesTermBar >= 0
            && logs is not { Count: > 0 }
            && prevLogIndex > 0
            && prevLogIndex == wal.GetPresentIndex()
            && prevLogTerm == wal.GetPresentTerm())
        {
            coreState.LostSyncedWritesLeaderConfirmed = true;
        }

        // Log Matching Property check: the follower must hold an entry at prevLogIndex whose
        // term equals prevLogTerm before it can safely append the incoming batch.
        //
        // Mismatch classification:
        //   * localTermAtPrev < 0 — hole: no entry exists at prevLogIndex. Holes arise because the
        //     live-propose path ships prevLogIndex=0 and skips contiguity, so an out-of-order batch
        //     can leave a gap below prevLogIndex on the follower. The repair truncates the orphaned
        //     tail above the gap so the leader heals it in one forward backfill pass instead of
        //     walking nextIndex down one slot at a time. This is safe by construction: a hole at
        //     prevLogIndex proves the committed prefix ends below it, so the truncated tail is
        //     necessarily uncommitted. The committed-frontier fence checks that construction holds
        //     before the delete and falls back to a backfill repair when it does not.
        //   * localTermAtPrev >= 0 && localTermAtPrev != prevLogTerm — genuine term divergence: an
        //     entry exists but belongs to a different term. The existing backtrack path is used
        //     unchanged; the leader decrements nextIndex and retries with an earlier anchor.
        //
        // GetAnyTermAtAsync is used (not GetRangeAsync) so that a Proposed-but-uncommitted entry at
        // prevLogIndex is matched correctly; GetRangeAsync filters uncommitted entries.
        if (prevLogIndex > 0 && logs is not null && logs.Count > 0)
        {
            long localMaxLog = await wal.GetMaxLogAsync().ConfigureAwait(false);

            if (prevLogIndex > localMaxLog)
            {
                // Follower is simply behind the leader's append point (prevLogIndex is ahead of our
                // tail). Backfill backtracks nextIndex and catches it up — benign and noisy under
                // high write concurrency, so this stays at Debug. Genuine divergence (a term mismatch
                // at an existing entry) is the Warning below.
                logger.LogDebugLogMatchingFollowerBehind(host.LocalEndpoint, host.PartitionId, coreState.NodeState, endpoint, prevLogIndex, localMaxLog);

                host.EnqueueResponse(endpoint, new(
                    RaftResponderRequestType.CompleteAppendLogs,
                    new(endpoint),
                    FollowerAcks.Build(host, wal, leaderTerm, timestamp, RaftOperationStatus.LogMismatch, localMaxLog)
                ));
                return;
            }

            long localTermAtPrev = await wal.GetAnyTermAtAsync(prevLogIndex).ConfigureAwait(false);

            // Classify the anchor by TERM MATCH first, before the hole test. A shared value — including
            // -1 == -1 — is a match and falls through to append. The -1 == -1 case is a snapshot boundary: the
            // follower's entry at prevLogIndex is a CommittedCheckpoint whose term is unknown after compaction
            // (LastIncludedTerm can be -1), and the leader anchors on its own equally-compacted boundary, so the
            // snapshot-covered prefix already agrees. Testing the hole (localTermAtPrev < 0) BEFORE the match
            // would misread that -1 boundary term as a hole and truncate the just-shipped anchored backfill,
            // which the leader re-ships and the follower re-truncates forever — a live-lock that strands the
            // follower exactly one entry below the boundary (and its consumer's applied prefix with it).
            // Leader-compacted anchor inside this follower's committed prefix. The
            // leader ships prevLogTerm = -1 when the anchor entry is below its own compaction floor:
            // a backfill batch that starts at the leader's first retained entry is anchored on the
            // one entry it no longer holds. The live-replica retention hold produces exactly that
            // shape — it keeps a lagging follower's position + 1 and compacts the position — and so
            // can any other floor. Treating it as term divergence rejected the batch; the batch read
            // on the leader had succeeded, so no refusal was recorded and no snapshot was started,
            // and the leader re-shipped the same batch on every heartbeat, forever.
            //
            // Accepting it is sound only inside the committed prefix. The leader compacts committed
            // entries only, and by Leader Completeness a committed entry here at the same index is
            // the entry the leader compacted, so the shared prefix through prevLogIndex already
            // agrees — the argument the -1 == -1 snapshot-boundary match above rests on. An anchor
            // ABOVE the committed frontier gets no such guarantee and still takes the divergence
            // path below. GetCommitIndex is the protocol frontier the committed-frontier fence
            // reads too: it only advances on the leader's commit instruction, contiguously, and it
            // regresses when a write fails.
            bool anchorCompactedOnLeader = prevLogTerm < 0
                && localTermAtPrev >= 0
                && prevLogIndex <= wal.GetCommitIndex();

            // Anchor compacted HERE, the mirror of the case above: the leader still holds the entry
            // and ships its real term, and this node has no row to compare it with. The same argument
            // makes it a match. This node committed prevLogIndex, so by Leader Completeness the
            // leader's entry at that index is the entry this node held. The term is not evidence that
            // is missing; it is evidence that is not needed.
            //
            // BOTH frontiers must cover the anchor. The commit frontier proves the prefix agrees. The
            // presence frontier proves this node held the row, so the absent row is a compacted one
            // (or one whose append is still queued, and this batch is queued behind it). A commit
            // frontier that covers a row the presence frontier does not is the broken state the
            // committed-frontier fence below exists to report, and it must still reach that fence.
            bool anchorCompactedHere = localTermAtPrev < 0
                && prevLogIndex <= wal.GetCommitIndex()
                && prevLogIndex <= wal.GetPresentIndex();

            if (localTermAtPrev != prevLogTerm && !anchorCompactedOnLeader && !anchorCompactedHere)
            {
                if (localTermAtPrev < 0)
                {
                    // Stale-read guard: the backend reads race the WAL write queue, so an entry whose
                    // physical append is still queued reads as absent (-1) — a FALSE hole. The presence
                    // frontier advances at enqueue time and is contiguous, so it covering prevLogIndex
                    // proves an entry exists there; truncating on that stale read would enqueue the
                    // delete BEHIND the pending append and discard a possibly-committed entry. Report
                    // "behind" instead and let the leader retry against the durable log. Unreachable
                    // under strict per-partition write FIFO (the prevLogIndex > localMaxLog pre-check
                    // fires first) — kept as defense in depth because the truncate is irreversible.
                    // Only an anchor ABOVE the commit frontier gets here: below it, an absent row is a
                    // compacted one, no retry brings it back, and anchorCompactedHere accepted it.
                    long presentIndexAtAnchor = wal.GetPresentIndex();
                    if (presentIndexAtAnchor >= prevLogIndex)
                    {
                        if (logger.IsEnabled(LogLevel.Debug))
                            logger.LogDebug("[{LocalEndpoint}/{PartitionId}/{State}] False-hole read at prevLogIndex={PrevLogIndex} (presence frontier {PresentIndex} covers it; append still queued) — deferring to backfill retry instead of truncating.",
                                host.LocalEndpoint, host.PartitionId, coreState.NodeState, prevLogIndex, presentIndexAtAnchor);
                        host.EnqueueResponse(endpoint, new(
                            RaftResponderRequestType.CompleteAppendLogs,
                            new(endpoint),
                            FollowerAcks.Build(host, wal, leaderTerm, timestamp, RaftOperationStatus.LogMismatch, localMaxLog)
                        ));
                        return;
                    }

                    // Committed-frontier fence (defense in depth; the truncate below is irreversible).
                    // The safety argument for the blanket truncation rests on ONE premise: the rows above
                    // the gap never earned quorum credit here, so this node's own advertised commit
                    // frontier stays below prevLogIndex. Two mechanisms hold that premise up — the commit
                    // frontier only ever advances contiguously (AdvanceCommitFrontier buffers an over-gap
                    // id instead of jumping it), and the over-gap ack gate withholds the Success ack that
                    // would let a row above a gap count toward propose quorum. A frontier that reaches
                    // prevLogIndex means one of them failed: the node advertises a resolved prefix
                    // covering an id it does not hold, a leader may have counted a row that is about to be
                    // deleted, and the premise no longer licenses the delete. Refuse, alarm, and report
                    // the contiguous presence frontier so the leader's anchored backfill repairs the hole
                    // from BELOW instead — non-destructive, and it converges: once the backfill closes the
                    // gap the anchor matches and this branch is not reached again.
                    long advertisedCommitFrontier = wal.GetCommitIndex();
                    if (advertisedCommitFrontier >= prevLogIndex)
                    {
                        long repairAnchor = presentIndexAtAnchor >= 0 ? presentIndexAtAnchor : localMaxLog;
                        logger.LogError("[{LocalEndpoint}/{PartitionId}/{State}] Refusing log-hole repair from {Endpoint} at prevLogIndex={PrevLogIndex}: the advertised commit frontier {Frontier} covers the hole, so the truncation could delete a Committed row this node already acked. Reporting LogMismatch anchored at {Anchor} for a backfill repair instead.",
                            host.LocalEndpoint, host.PartitionId, coreState.NodeState, endpoint, prevLogIndex, advertisedCommitFrontier, repairAnchor);
                        host.EnqueueResponse(endpoint, new(
                            RaftResponderRequestType.CompleteAppendLogs,
                            new(endpoint),
                            FollowerAcks.Build(host, wal, leaderTerm, timestamp, RaftOperationStatus.LogMismatch, repairAnchor)
                        ));
                        return;
                    }

                    // Hole: no entry exists at prevLogIndex even though prevLogIndex <= localMaxLog, so the
                    // follower's log has an internal gap. This proves the follower's truly committed prefix ends
                    // below prevLogIndex: the leader commits contiguously, so no entry above an unfilled gap can
                    // have been quorum-committed — any entry sitting above the gap is an orphan delivered out of
                    // order by the unanchored live-propose broadcast. Truncating that orphaned tail (everything
                    // after prevLogIndex-1) can therefore never discard committed data — the fence above proves
                    // the advertised frontier agrees. Reporting the post-truncation max lets the leader heal
                    // the gap in one forward backfill pass instead of walking nextIndex down one slot at a time.
                    long newMax = await wal.TruncateLogsAfterAsync(prevLogIndex - 1).ConfigureAwait(false);
                    logger.LogWarning("[{LocalEndpoint}/{PartitionId}/{State}] Log-hole repair from {Endpoint}: prevLogIndex={PrevLogIndex} truncated to newMax={NewMax}", host.LocalEndpoint, host.PartitionId, coreState.NodeState, endpoint, prevLogIndex, newMax);
                    host.EnqueueResponse(endpoint, new(
                        RaftResponderRequestType.CompleteAppendLogs,
                        new(endpoint),
                        FollowerAcks.Build(host, wal, leaderTerm, timestamp, RaftOperationStatus.LogMismatch, newMax)
                    ));
                    return;
                }

                // Genuine term divergence: entry exists at prevLogIndex but belongs to a
                // different term. Leader backtracks nextIndex and retries with an earlier anchor.
                logger.LogWarning("[{LocalEndpoint}/{PartitionId}/{State}] Log Matching rejection from {Endpoint}: prevLogIndex={PrevLogIndex} localTerm={LocalTerm} != prevLogTerm={PrevLogTerm}", host.LocalEndpoint, host.PartitionId, coreState.NodeState, endpoint, prevLogIndex, localTermAtPrev, prevLogTerm);
                host.EnqueueResponse(endpoint, new(
                    RaftResponderRequestType.CompleteAppendLogs,
                    new(endpoint),
                    FollowerAcks.Build(host, wal, leaderTerm, timestamp, RaftOperationStatus.LogMismatch, localMaxLog)
                ));
                return;
            }

            // Anchor-contiguity check (AppendEntries semantics: entries[] immediately follows
            // prevLogIndex). A matching anchor proves the shared prefix through prevLogIndex —
            // nothing more. A batch whose first entry sits ABOVE prevLogIndex+1 would be written
            // over a gap the anchor never vouched for; accepting it strands this follower's commit
            // frontier below the gap while its log grows (the Jepsen one-stuck-entry wedge) with
            // no signal anywhere. Only the backfill path sends anchored batches and it sends them
            // contiguous by construction, so this firing means the sender's read skipped entries
            // it believes committed but holds uncommitted — reject loudly and let it repair.
            // The unanchored live-propose broadcast (prevLogIndex == 0) is exempt by the enclosing
            // guard: out-of-order lone-high deliveries are its documented, frontier-buffered shape.
            long firstIncomingId = long.MaxValue;
            foreach (RaftLog incoming in logs)
            {
                if (incoming.Id < firstIncomingId)
                    firstIncomingId = incoming.Id;
            }

            if (firstIncomingId != prevLogIndex + 1)
            {
                logger.LogWarning("[{LocalEndpoint}/{PartitionId}/{State}] Non-contiguous anchored batch from {Endpoint}: prevLogIndex={PrevLogIndex} but first entry is {FirstId} — rejecting.",
                    host.LocalEndpoint, host.PartitionId, coreState.NodeState, endpoint, prevLogIndex, firstIncomingId);
                host.EnqueueResponse(endpoint, new(
                    RaftResponderRequestType.CompleteAppendLogs,
                    new(endpoint),
                    FollowerAcks.Build(host, wal, leaderTerm, timestamp, RaftOperationStatus.LogMismatch, localMaxLog)
                ));
                return;
            }
        }

        if (logs is not null && logs.Count > 0)
        {
            if (logger.IsEnabled(LogLevel.Debug))
                logger.LogDebugReceivedLogs(
                    host.LocalEndpoint,
                    host.PartitionId,
                    coreState.NodeState,
                    endpoint,
                    leaderTerm,
                    timestamp,
                    string.Join(',', logs.Select(x => x.Id.ToString()))
                );

            WALWriteOperation? operation;

            try
            {
                operation = wal.EnqueueProposeOrCommit(logs, timestamp, endpoint, leaderTerm);
            }
            catch (WAL.IO.BackpressureExceededException ex)
            {
                // The WAL queue for this partition is full, so these entries were not
                // accepted. Answer the leader instead of letting the exception escape to
                // the executor's catch-all: an unanswered append is indistinguishable from
                // a dropped message, so the leader re-sends on its next tick with no idea
                // the follower is saturated — and each escaped exception also costs a
                // logged stack trace, which is I/O this node is already short of.
                //
                // Reporting the local max lets the leader anchor its next attempt without
                // walking nextIndex backwards, exactly as the Log Matching rejections above
                // do. nextIndex is deliberately not advanced by this status on the leader,
                // so the retry rides the normal heartbeat/backfill cadence rather than
                // spinning against a queue that never gets a chance to drain.
                long saturatedMax = await wal.GetMaxLogAsync().ConfigureAwait(false);

                logThrottle.LogWalSaturated(endpoint, ex.CurrentDepth, saturatedMax);

                host.EnqueueResponse(endpoint, new(
                    RaftResponderRequestType.CompleteAppendLogs,
                    new(endpoint),
                    FollowerAcks.Build(host, wal, leaderTerm, timestamp, RaftOperationStatus.FollowerWalSaturated, saturatedMax)
                ));
                return;
            }

            if (operation is not null)
            {
                Scheduling.RaftPendingWalOperation pendingAppend = proposals.RentPending();
                pendingAppend.ReplyCorrelationId = replyCorrelationId;
                pendingAppend.Logs = logs;
                pendingAppend.Endpoint = endpoint;
                pendingAppend.Timestamp = timestamp;
                proposals.TrackPending(operation.OperationId, pendingAppend);
                RoundStageInstrumentation.Record(RoundStage.FollowerAppend, appendStartTicks);
                return;
            }

            // Duplicate batch: the WAL planned nothing because every entry is already present (or
            // already resolved) locally. Do NOT stay silent — the proposal-retry path re-sends a
            // batch whose original ack may have been lost in a fault window, and without a fresh
            // ack the leader can never credit this peer and the proposal can never reach quorum.
            // Durability gate: re-ack only when the batch's max id is already durable in the
            // backend (GetMaxLogAsync reads durable rows, and the per-partition write FIFO means
            // everything below it landed too). If the original append is still queued, its own
            // completion will carry the ack — re-acking early would claim a durability the disk
            // does not yet have, and the single-fsync ticket releases on propose-quorum-DURABLE.
            long alreadyHeldMax = -1;
            foreach (RaftLog held in logs)
            {
                if (held.Id > alreadyHeldMax)
                    alreadyHeldMax = held.Id;
            }

            long durableMax = await wal.GetMaxLogAsync().ConfigureAwait(false);
            long presentIndexAtReack = wal.GetPresentIndex();
            if (durableMax >= alreadyHeldMax && (presentIndexAtReack < 0 || presentIndexAtReack >= alreadyHeldMax))
            {
                host.EnqueueResponse(endpoint, new(
                    RaftResponderRequestType.CompleteAppendLogs,
                    new(endpoint),
                    FollowerAcks.Build(host, wal, leaderTerm, timestamp, RaftOperationStatus.Success, wal.GetCommitIndex())
                ));
            }
            else if (durableMax >= alreadyHeldMax)
            {
                // Held above a gap: durable but not contiguously grounded. Same quorum-integrity
                // gate as the completion ack in CompleteFollowerAppend — a Success re-ack here
                // would count toward quorum for entries this node cannot defend in an election
                // (freshness advertises only the contiguous presence frontier). Report LogMismatch
                // anchored at the presence frontier so the leader backfills the gap; the retry
                // after that repair re-acks Success through the branch above.
                host.EnqueueResponse(endpoint, new(
                    RaftResponderRequestType.CompleteAppendLogs,
                    new(endpoint),
                    FollowerAcks.Build(host, wal, leaderTerm, timestamp, RaftOperationStatus.LogMismatch, presentIndexAtReack)
                ));
            }

            CompleteReply(replyCorrelationId, RaftResponseStatic.NoneResponse);
            return;
        }
        
        // A heartbeat ack carries the follower's TRUE committed frontier, in both commit modes.
        // This is the "leader's leaderCommit on reconnect" feedback channel: a follower whose
        // commit frontier regressed on restart (commit markers lost in a crash — lazy markers on
        // the single-fsync path, the asynchronous commit broadcast on the two-fsync path — then
        // reconstructed conservatively) advertises the lower value so the leader can re-supply
        // the still-committed tail. An earlier version reported -1 here with WalSingleFsyncCommit
        // off, which left the regression permanently invisible on an idle partition: the damaged
        // follower kept acking, stayed in quorum and stayed election-eligible while silently
        // missing acknowledged entries.
        long reportedCommittedIndex = wal.GetCommitIndex();

        host.EnqueueResponse(endpoint, new(
            RaftResponderRequestType.CompleteAppendLogs,
            new(endpoint),
            FollowerAcks.Build(host, wal, leaderTerm, timestamp, RaftOperationStatus.Success, reportedCommittedIndex)
        ));

        // Level-triggered hole report (without it, a hole smaller than BackfillThreshold was
        // never repaired). The over-gap ack gate and the duplicate re-ack both report LogMismatch
        // only at the moment an entry-carrying batch lands over the gap — an EDGE signal, and it
        // dies with the leadership that heard it: the reproduction lost three leaders right after
        // the fault, so each report was either term-fenced away at a deposed leader or wiped by
        // its step-down ClearAll, and no later trigger could see the hole (the committed gap sat
        // under BackfillThreshold, and to every later leader the entries were merely-restored
        // state, which LiveCommitFloor deliberately confines). The hole itself is a LEVEL
        // condition this node reads for free — durable entries buffered above the contiguous
        // presence frontier — so re-raise the anchored-repair note on every heartbeat until the
        // gap closes: a standing hole reaches whichever node leads now on its first beat (a
        // freshly formed one waits a single confirmation beat, per the debounce below), and the
        // mismatch-note trigger it feeds is gated on neither BackfillThreshold nor
        // LiveCommitFloor. Sent IN ADDITION to the Success ack above, never instead of it: the
        // Success ack must keep feeding the frontier report, read-index confirmation and
        // check-quorum recency, so a holed follower stays a live quorum member while it heals.
        if (wal.HasPresenceGap())
        {
            long holeAnchor = Math.Max(0, wal.GetPresentIndex());

            // Debounce: report only an anchor that is STUCK — the same frontier stood under a gap
            // at the previous heartbeat ack. An advancing frontier is in-flight reordering healing
            // itself; reporting it would regress this peer's nextIndex at the leader and trigger a
            // redundant anchored backfill per beat (see the class remarks). A genuinely pinned
            // anchor fires from the second beat on, and keeps firing every beat until repaired.
            bool anchorStuck = holeAnchor == lastHeartbeatGapAnchor;
            lastHeartbeatGapAnchor = holeAnchor;

            if (anchorStuck)
            {
                logThrottle.LogHeartbeatHoleReport(endpoint, holeAnchor);

                host.EnqueueResponse(endpoint, new(
                    RaftResponderRequestType.CompleteAppendLogs,
                    new(endpoint),
                    FollowerAcks.Build(host, wal, leaderTerm, timestamp, RaftOperationStatus.LogMismatch, holeAnchor)
                ));
            }
        }
        else
            lastHeartbeatGapAnchor = -1;

        CompleteReply(replyCorrelationId, RaftResponseStatic.NoneResponse);
    }
}
