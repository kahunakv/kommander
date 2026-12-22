
using Kommander;
using Kommander.Data;
using Kommander.Gossip;
using Kommander.Scheduling;
using Kommander.System;
using Kommander.Tests.Scheduler;
using Kommander.Time;
using Kommander.WAL.Data;
using Kommander.WAL.IO;
using Microsoft.Extensions.Logging.Abstractions;
using System.Diagnostics;

namespace Kommander.Tests.Scheduling;

/// <summary>
/// <see cref="RaftPartitionStateMachine"/> is usable without Nixie.
/// </summary>
public class TestRaftPartitionStateMachine
{
    [Fact]
    public void CanInstantiateWithoutNixie()
    {
        FakePartitionHost host = new();
        FakeWalFacade wal = new();
        CapturingReplySink sink = new();

        RaftPartitionStateMachine sm = new(host, wal, sink, NullLogger<IRaft>.Instance);

        Assert.Equal(RaftNodeState.Follower, sm.NodeState);
        Assert.Equal(0L, sm.CurrentTerm);
    }

    [Fact]
    public void CheckTicketCompletion_UnknownTicket_ReturnsNotFound()
    {
        FakePartitionHost host = new();
        FakeWalFacade wal = new();
        CapturingReplySink sink = new();
        RaftPartitionStateMachine sm = new(host, wal, sink, NullLogger<IRaft>.Instance);

        (RaftProposalTicketState state, long commitIndex) = sm.CheckTicketCompletion(HLCTimestamp.Zero);

        Assert.Equal(RaftProposalTicketState.NotFound, state);
        Assert.Equal(-1L, commitIndex);
    }

    [Fact]
    public void ReceiveHandshake_RecordsRemoteIndexInStateMachine()
    {
        FakePartitionHost host = new();
        FakeWalFacade wal = new();
        CapturingReplySink sink = new();
        RaftPartitionStateMachine sm = new(host, wal, sink, NullLogger<IRaft>.Instance);

        sm.ReceiveHandshake(remoteNodeId: 2, endpoint: "node-b", remoteMaxLogId: 42);

        // Handshake is accepted without throwing; internal index tracking is private.
        Assert.Equal(RaftNodeState.Follower, sm.NodeState);
    }

    [Fact]
    public async Task ForceLeaderForTestingAsync_SingleNode_BecomesLeaderImmediately()
    {
        FakePartitionHost host = new() { NodesOverride = [] };
        FakeWalFacade wal = new();
        CapturingReplySink sink = new();
        RaftPartitionStateMachine sm = new(host, wal, sink, NullLogger<IRaft>.Instance);

        await sm.ForceLeaderForTestingAsync(replyCorrelationId: 7);

        Assert.Equal(RaftNodeState.Leader, sm.NodeState);
        Assert.Equal(host.LocalEndpoint, host.Leader);
        Assert.Collection(host.LeaderChanges,
            leader => Assert.Equal(string.Empty, leader),
            leader => Assert.Equal(host.LocalEndpoint, leader));
        Assert.Collection(sink.Completed, reply =>
        {
            Assert.Equal((ulong)7, reply.Id);
            Assert.Equal(RaftOperationStatus.Success, reply.Response.Status);
        });
    }

    /// <summary>
    /// The propose path snapshots each log's <c>Type</c>/<c>Time</c>
    /// before mutating them to <c>(Proposed, currentTime)</c>, and must restore every entry exactly if
    /// <c>wal.EnqueuePropose</c> throws (e.g. <see cref="BackpressureExceededException"/>). This pins that
    /// atomic rollback so the pooled-buffer refactor (replacing the <c>ToArray</c> + 2× <c>ConvertAll</c>
    /// snapshot) cannot silently break it.
    /// </summary>
    [Fact]
    public async Task ReplicateLogs_WhenEnqueueProposeThrows_RestoresEveryLogTypeAndTime()
    {
        FakePartitionHost host = new() { NodesOverride = [] };
        ToggleThrowWalFacade wal = new();
        CapturingReplySink sink = new();
        RaftPartitionStateMachine sm = new(host, wal, sink, NullLogger<IRaft>.Instance);

        await sm.ForceLeaderForTestingAsync(replyCorrelationId: 1);
        Assert.Equal(RaftNodeState.Leader, sm.NodeState);

        // Distinct pre-propose Type/Time per entry (none of them Proposed/currentTime) so a misplaced or
        // missing restore is detectable.
        HLCTimestamp t1 = new(5, 1000, 1);
        HLCTimestamp t2 = new(5, 2000, 2);
        HLCTimestamp t3 = new(5, 3000, 3);
        List<RaftLog> logs =
        [
            new() { Id = 10, Term = 7, Type = RaftLogType.Committed, Time = t1, LogType = "a" },
            new() { Id = 11, Term = 7, Type = RaftLogType.CommittedCheckpoint, Time = t2, LogType = "b" },
            new() { Id = 12, Term = 7, Type = RaftLogType.ProposedCheckpoint, Time = t3, LogType = "c" },
        ];

        wal.ThrowOnPropose = true;

        Assert.Throws<BackpressureExceededException>(() => sm.ReplicateLogs(logs, autoCommit: false));

        // Every entry's Type and Time must be exactly what it was before the failed propose attempt.
        Assert.Equal(RaftLogType.Committed, logs[0].Type);
        Assert.Equal(t1, logs[0].Time);
        Assert.Equal(RaftLogType.CommittedCheckpoint, logs[1].Type);
        Assert.Equal(t2, logs[1].Time);
        Assert.Equal(RaftLogType.ProposedCheckpoint, logs[2].Type);
        Assert.Equal(t3, logs[2].Time);
    }

    /// <summary>
    /// Regression: a peer advertising a higher (possibly uncommitted) handshake max must NOT
    /// suppress this node's election. The old global <c>AmIOutdatedAsync</c> veto compared the local
    /// WAL max against the maximum ever recorded in the never-pruned <c>startCommitIndexes</c>, so a
    /// peer that once handshook at index 42 and then failed/left permanently blocked every election —
    /// even with a valid surviving quorum. The veto is removed: candidate eligibility is now decided
    /// per-voter by the RequestVote log-freshness check, so this node campaigns normally.
    /// </summary>
    [Fact]
    public async Task ForceLeaderForTestingAsync_NotVetoedByStaleHandshakeMax()
    {
        FakePartitionHost host = new();
        FakeWalFacade wal = new();
        CapturingReplySink sink = new();
        RaftPartitionStateMachine sm = new(host, wal, sink, NullLogger<IRaft>.Instance);

        // A peer handshakes with a much higher max than our local WAL (which is empty).
        sm.ReceiveHandshake(remoteNodeId: 2, endpoint: "node-b", remoteMaxLogId: 42);

        await sm.ForceLeaderForTestingAsync(replyCorrelationId: 9);

        // Previously suppressed (Follower + ReplicationFailed); now the node campaigns and requests votes.
        Assert.Equal(RaftNodeState.Candidate, sm.NodeState);
        Assert.Equal(string.Empty, host.Leader);
        Assert.Contains(host.EnqueuedResponses, message => message.Type == RaftResponderRequestType.RequestVotes);
        Assert.Collection(sink.Completed, reply =>
        {
            Assert.Equal((ulong)9, reply.Id);
            Assert.Equal(RaftOperationStatus.Pending, reply.Response.Status);
        });
    }

    /// <summary>
    /// Regression: <c>CompleteAppendLogsAsync</c> must fence a follower ACK on
    /// (nodeState == Leader &amp;&amp; responseTerm == currentTerm) BEFORE any mutation. A delayed old-term
    /// ACK must be dropped so it cannot repopulate follower progress / backfill cursors (which could,
    /// e.g., make an outdated follower look transfer-eligible). We observe the fence through
    /// <c>UpdateLastNodeActivity</c> — the first mutation past the fence. A <c>responseTerm</c> of -1
    /// (legacy / in-process callers that do not stamp a term) bypasses the fence, preserving prior
    /// behaviour.
    /// </summary>
    /// <summary>
    /// Regression: durable hard state prevents a double-vote across a restart. A follower grants its
    /// vote to node-b in term 3 (persisted via the WAL). A fresh state machine constructed on the SAME
    /// WAL (simulating a restart) restores that vote and must DENY a different candidate (node-c) in term
    /// 3, while still granting the SAME candidate (node-b) idempotently. Without persisted votedFor, the
    /// restarted node would forget its vote and could elect a second leader for term 3.
    /// </summary>
    [Fact]
    public async Task VoteAsync_PersistedVote_SurvivesRestart_PreventsDoubleVote()
    {
        FakeWalFacade wal = new();
        CapturingReplySink sink = new();

        // First lifetime: grant a vote to node-b for term 3.
        FakePartitionHost host1 = new();
        RaftPartitionStateMachine sm1 = new(host1, wal, sink, NullLogger<IRaft>.Instance);
        await sm1.VoteAsync(new RaftNode("node-b"), voteTerm: 3, remoteMaxLogId: 0,
            host1.HybridLogicalClock.TrySendOrLocalEvent(host1.LocalNodeId));
        Assert.Contains(host1.EnqueuedRequests,
            e => e.Endpoint == "node-b" && e.Request.Type == RaftResponderRequestType.Vote);

        // Restart: a new state machine on the SAME WAL restores the persisted hard state.
        FakePartitionHost host2 = new();
        RaftPartitionStateMachine sm2 = new(host2, wal, sink, NullLogger<IRaft>.Instance);
        await sm2.CompleteRestoreAsync([]);
        Assert.Equal(3L, sm2.CurrentTerm); // term restored from hard state, not the empty log tail

        host2.ClearObservations();

        // A DIFFERENT candidate for the same term must be denied — the restored vote is remembered.
        await sm2.VoteAsync(new RaftNode("node-c"), voteTerm: 3, remoteMaxLogId: 0,
            host2.HybridLogicalClock.TrySendOrLocalEvent(host2.LocalNodeId));
        Assert.DoesNotContain(host2.EnqueuedRequests,
            e => e.Endpoint == "node-c" && e.Request.Type == RaftResponderRequestType.Vote);

        // The SAME candidate is still granted (idempotent), confirming restore recorded node-b specifically.
        host2.ClearObservations();
        await sm2.VoteAsync(new RaftNode("node-b"), voteTerm: 3, remoteMaxLogId: 0,
            host2.HybridLogicalClock.TrySendOrLocalEvent(host2.LocalNodeId));
        Assert.Contains(host2.EnqueuedRequests,
            e => e.Endpoint == "node-b" && e.Request.Type == RaftResponderRequestType.Vote);
    }

    /// <summary>
    /// Regression: a RequestVote carrying a term higher than ours (Raft §5.1) must make a Leader
    /// step down to Follower and adopt the new term BEFORE granting. Before the fix, the non-follower
    /// guard only rejected the SAME term, so a higher-term vote fell through and was granted while the
    /// node stayed a stale Leader at the old term. Here the candidate's log is fresh, so the vote is
    /// also granted — but the key assertion is the step-down + term adoption.
    /// </summary>
    [Fact]
    public async Task VoteAsync_HigherTerm_LeaderStepsDownAndAdoptsTerm()
    {
        FakePartitionHost host = new() { NodesOverride = [] };
        FakeWalFacade wal = new();
        CapturingReplySink sink = new();
        RaftPartitionStateMachine sm = new(host, wal, sink, NullLogger<IRaft>.Instance);

        await sm.ForceLeaderForTestingAsync(replyCorrelationId: null);
        Assert.Equal(RaftNodeState.Leader, sm.NodeState);
        Assert.Equal(1L, sm.CurrentTerm);

        host.ClearObservations();

        // A higher-term (2) RequestVote arrives from a fresh candidate (empty log, same as ours).
        await sm.VoteAsync(
            new RaftNode("node-b"),
            voteTerm: 2,
            remoteMaxLogId: 0,
            host.HybridLogicalClock.TrySendOrLocalEvent(host.LocalNodeId));

        // Fenced: we stepped down and adopted term 2 instead of remaining a term-1 leader.
        Assert.Equal(RaftNodeState.Follower, sm.NodeState);
        Assert.Equal(2L, sm.CurrentTerm);
        Assert.Equal(string.Empty, host.Leader);
        // Log is not behind, so the vote is granted to the higher-term candidate.
        Assert.Contains(host.EnqueuedRequests, e =>
            e.Request.Type == RaftResponderRequestType.Vote && !e.Request.VoteRequest!.PreVote);
    }

    /// <summary>
    /// The higher-term step-down is UNCONDITIONAL (Raft §5.1) — it happens even when we then deny
    /// the vote on log-freshness grounds. A stale leader must adopt the newer term and become a follower
    /// regardless of whether it votes for that particular candidate.
    /// </summary>
    [Fact]
    public async Task VoteAsync_HigherTerm_LeaderStepsDownEvenWhenVoteDenied()
    {
        FakePartitionHost host = new() { NodesOverride = [] };
        FakeWalFacade wal = new();
        CapturingReplySink sink = new();
        RaftPartitionStateMachine sm = new(host, wal, sink, NullLogger<IRaft>.Instance);

        await sm.ForceLeaderForTestingAsync(replyCorrelationId: null);
        Assert.Equal(RaftNodeState.Leader, sm.NodeState);

        host.ClearObservations();

        // Higher term (2) but the candidate's log (-1) is behind ours (empty log reports max 0), so the
        // real-vote log-freshness check denies the grant.
        await sm.VoteAsync(
            new RaftNode("node-b"),
            voteTerm: 2,
            remoteMaxLogId: -1,
            host.HybridLogicalClock.TrySendOrLocalEvent(host.LocalNodeId));

        // Stepped down and adopted the term even though no vote was granted.
        Assert.Equal(RaftNodeState.Follower, sm.NodeState);
        Assert.Equal(2L, sm.CurrentTerm);
        Assert.DoesNotContain(host.EnqueuedRequests, e => e.Request.Type == RaftResponderRequestType.Vote);
    }

    /// <summary>
    /// Follower-side §5.1 regression (the Jepsen linearizability finding): a FOLLOWER that grants a
    /// higher-term vote must adopt that term in memory at grant time, so the deposed leader's old-term
    /// AppendLogs are rejected with <see cref="RaftOperationStatus.LeaderInOldTerm"/> instead of ACKed.
    /// Before the fix the whole higher-term block was gated on <c>nodeState != Follower</c>, so the
    /// follower stayed at the old term and kept feeding the deposed leader a phantom quorum — it went
    /// on committing acknowledged writes that the newly elected leader then overwrote.
    /// </summary>
    [Fact]
    public async Task VoteAsync_HigherTerm_FollowerAdoptsTerm_AndFencesDeposedLeader()
    {
        FakePartitionHost host = new() { NodesOverride = [] };
        FakeWalFacade wal = new();
        CapturingReplySink sink = new();
        RaftPartitionStateMachine sm = new(host, wal, sink, NullLogger<IRaft>.Instance);

        // Become a follower of node-l at term 1 via a normal heartbeat.
        await sm.AppendLogsAsync("node-l", term: 1, host.HybridLogicalClock.TrySendOrLocalEvent(host.LocalNodeId), logs: null);
        Assert.Equal(RaftNodeState.Follower, sm.NodeState);
        Assert.Equal(1L, sm.CurrentTerm);
        Assert.Equal("node-l", host.Leader);

        host.ClearObservations();

        // A candidate solicits a real vote for term 2 with an up-to-date log → granted.
        await sm.VoteAsync(new RaftNode("node-c"), voteTerm: 2, remoteMaxLogId: 0,
            host.HybridLogicalClock.TrySendOrLocalEvent(host.LocalNodeId));

        Assert.Contains(host.EnqueuedRequests, e =>
            e.Endpoint == "node-c" && e.Request.Type == RaftResponderRequestType.Vote && !e.Request.VoteRequest!.PreVote);

        // The term is adopted in memory at grant time — this is the fence. The follower does NOT
        // step down (it already is one) and keeps its old leader knowledge until the new term's
        // real leader announces itself, so no spurious leader-changed event fires.
        Assert.Equal(2L, sm.CurrentTerm);
        Assert.Equal(RaftNodeState.Follower, sm.NodeState);
        Assert.Equal("node-l", host.Leader);
        Assert.Empty(host.LeaderChanges);

        host.ClearObservations();

        // The deposed term-1 leader keeps replicating → must be rejected with LeaderInOldTerm, never
        // ACKed. An ACK here is the phantom-quorum vote that let it keep committing acknowledged writes.
        await sm.AppendLogsAsync("node-l", term: 1, host.HybridLogicalClock.TrySendOrLocalEvent(host.LocalNodeId), logs: null);

        Assert.Contains(host.EnqueuedRequests, e =>
            e.Endpoint == "node-l"
            && e.Request.Type == RaftResponderRequestType.CompleteAppendLogs
            && e.Request.CompleteAppendLogsRequest!.Status == RaftOperationStatus.LeaderInOldTerm);
        Assert.Equal(2L, sm.CurrentTerm);
    }

    /// <summary>
    /// Follower-side §5.1: the term adoption is unconditional — it happens even when the follower then
    /// DENIES the vote on log-freshness. The fence against the deposed leader must not depend on the
    /// vote being granted.
    /// </summary>
    [Fact]
    public async Task VoteAsync_HigherTerm_FollowerAdoptsTermEvenWhenVoteDenied()
    {
        FakePartitionHost host = new() { NodesOverride = [] };
        FakeWalFacade wal = new();
        CapturingReplySink sink = new();
        RaftPartitionStateMachine sm = new(host, wal, sink, NullLogger<IRaft>.Instance);

        await sm.AppendLogsAsync("node-l", term: 1, host.HybridLogicalClock.TrySendOrLocalEvent(host.LocalNodeId), logs: null);
        Assert.Equal(RaftNodeState.Follower, sm.NodeState);
        Assert.Equal(1L, sm.CurrentTerm);

        host.ClearObservations();

        // Higher term (2) but the candidate's log (-1) is behind ours (empty log reports max 0), so the
        // real-vote log-freshness check denies the grant — yet the term must still be adopted.
        await sm.VoteAsync(new RaftNode("node-c"), voteTerm: 2, remoteMaxLogId: -1,
            host.HybridLogicalClock.TrySendOrLocalEvent(host.LocalNodeId));

        Assert.DoesNotContain(host.EnqueuedRequests, e => e.Request.Type == RaftResponderRequestType.Vote);
        Assert.Equal(2L, sm.CurrentTerm);
        Assert.Equal(RaftNodeState.Follower, sm.NodeState);

        host.ClearObservations();

        // The deposed term-1 leader is fenced here too.
        await sm.AppendLogsAsync("node-l", term: 1, host.HybridLogicalClock.TrySendOrLocalEvent(host.LocalNodeId), logs: null);

        Assert.Contains(host.EnqueuedRequests, e =>
            e.Endpoint == "node-l"
            && e.Request.Type == RaftResponderRequestType.CompleteAppendLogs
            && e.Request.CompleteAppendLogsRequest!.Status == RaftOperationStatus.LeaderInOldTerm);
    }

    [Fact]
    public async Task CompleteAppendLogs_StaleTerm_IsFenced_BeforeAnyMutation()
    {
        FakePartitionHost host = new() { NodesOverride = [] }; // single voter → ForceLeader promotes immediately
        FakeWalFacade wal = new();
        CapturingReplySink sink = new();
        RaftPartitionStateMachine sm = new(host, wal, sink, NullLogger<IRaft>.Instance);

        await sm.ForceLeaderForTestingAsync(replyCorrelationId: null);
        Assert.Equal(RaftNodeState.Leader, sm.NodeState);
        Assert.Equal(1L, sm.CurrentTerm);

        HLCTimestamp ts = host.HybridLogicalClock.TrySendOrLocalEvent(host.LocalNodeId);

        // Stale ACK from an earlier term → fenced, no mutation (activity not recorded).
        host.ActivityUpdates.Clear();
        await sm.CompleteAppendLogsAsync("node-b", ts, RaftOperationStatus.Success, committedIndex: 0, responseTerm: 0);
        Assert.DoesNotContain("node-b", host.ActivityUpdates);

        // Current-term ACK from the leader → accepted, mutation proceeds.
        host.ActivityUpdates.Clear();
        await sm.CompleteAppendLogsAsync("node-b", ts, RaftOperationStatus.Success, committedIndex: 0, responseTerm: 1);
        Assert.Contains("node-b", host.ActivityUpdates);

        // Legacy caller (responseTerm == -1) bypasses the fence → mutation proceeds.
        host.ActivityUpdates.Clear();
        await sm.CompleteAppendLogsAsync("node-b", ts, RaftOperationStatus.Success, committedIndex: 0, responseTerm: -1);
        Assert.Contains("node-b", host.ActivityUpdates);
    }

    [Fact]
    public async Task ForceLeaderForTestingAsync_MultiNode_StartsElectionAndReturnsPending()
    {
        FakePartitionHost host = new();
        FakeWalFacade wal = new();
        CapturingReplySink sink = new();
        RaftPartitionStateMachine sm = new(host, wal, sink, NullLogger<IRaft>.Instance);

        await sm.ForceLeaderForTestingAsync(replyCorrelationId: 11);

        Assert.Equal(RaftNodeState.Candidate, sm.NodeState);
        Assert.Equal(string.Empty, host.Leader);
        Assert.Single(host.LeaderChanges);
        Assert.Equal(string.Empty, host.LeaderChanges[0]);
        Assert.Contains(host.EnqueuedResponses, message => message.Type == RaftResponderRequestType.RequestVotes);
        Assert.Collection(sink.Completed, reply =>
        {
            Assert.Equal((ulong)11, reply.Id);
            Assert.Equal(RaftOperationStatus.Pending, reply.Response.Status);
        });
    }

    [Fact]
    public async Task ReceivedVoteAsync_FiveNodeCluster_DoesNotElectLeaderWithOnlyTwoVotes()
    {
        FakePartitionHost host = new()
        {
            NodesOverride = [new("node-b"), new("node-c"), new("node-d"), new("node-e")]
        };
        FakeWalFacade wal = new();
        CapturingReplySink sink = new();
        RaftPartitionStateMachine sm = new(host, wal, sink, NullLogger<IRaft>.Instance);

        await sm.ForceLeaderForTestingAsync(replyCorrelationId: 13);
        await sm.ReceivedVoteAsync("node-b", voteTerm: 1, remoteMaxLogId: 0);

        Assert.Equal(RaftNodeState.Candidate, sm.NodeState);
        Assert.Equal(string.Empty, host.Leader);

        await sm.ReceivedVoteAsync("node-c", voteTerm: 1, remoteMaxLogId: 0);

        Assert.Equal(RaftNodeState.Leader, sm.NodeState);
        Assert.Equal(host.LocalEndpoint, host.Leader);
    }

    [Fact]
    public async Task ReceivedVoteAsync_LearnerInNodes_DoesNotInflateElectionQuorum()
    {
        // Three peers in Nodes, but only node-b/node-c are voters; node-d is a Learner that
        // receives replication yet must not count toward quorum. The election denominator must
        // be the 3 voters (self + b + c), so self-vote + one voter grant (2 of 3) wins — a
        // learner in Nodes must not push the quorum to 3-of-4.
        FakePartitionHost host = new()
        {
            NodesOverride = [new("node-b"), new("node-c"), new("node-d")],
            VoterEndpoints = ["node-a", "node-b", "node-c"]
        };
        FakeWalFacade wal = new();
        CapturingReplySink sink = new();
        RaftPartitionStateMachine sm = new(host, wal, sink, NullLogger<IRaft>.Instance);

        await sm.ForceLeaderForTestingAsync(replyCorrelationId: 21);
        await sm.ReceivedVoteAsync("node-b", voteTerm: 1, remoteMaxLogId: 0);

        // Quorum is 2-of-3 voters; the learner does not raise it to 3, so one grant elects us.
        Assert.Equal(RaftNodeState.Leader, sm.NodeState);
        Assert.Equal(host.LocalEndpoint, host.Leader);
    }

    [Fact]
    public async Task StepDownAsync_Leader_BecomesFollowerAndSendsSingleNotice()
    {
        FakePartitionHost host = new()
        {
            NodesOverride = [],
            Leader = "node-a"
        };
        FakeWalFacade wal = new();
        CapturingReplySink sink = new();
        RaftPartitionStateMachine sm = new(host, wal, sink, NullLogger<IRaft>.Instance);

        await sm.ForceLeaderForTestingAsync(replyCorrelationId: 15);
        host.NodesOverride = [new("node-c"), new("node-b"), new("node-d"), new("node-e")];
        host.ClearObservations();
        sink.Completed.Clear();

        await sm.StepDownAsync(replyCorrelationId: 16);

        Assert.Equal(RaftNodeState.Follower, sm.NodeState);
        Assert.Equal(string.Empty, host.Leader);
        Assert.Collection(host.LeaderChanges, leader => Assert.Equal(string.Empty, leader));
        Assert.Collection(host.EnqueuedResponses, message =>
        {
            Assert.Equal("node-b", message.Endpoint);
            Assert.Equal(RaftResponderRequestType.StepDownNotice, message.Type);
        });
        Assert.Collection(sink.Completed, reply =>
        {
            Assert.Equal((ulong)16, reply.Id);
            Assert.Equal(RaftOperationStatus.Pending, reply.Response.Status);
        });
    }

    [Fact]
    public async Task ReceiveStepDownNoticeAsync_Follower_StartsImmediateElection()
    {
        FakePartitionHost host = new();
        FakeWalFacade wal = new();
        CapturingReplySink sink = new();
        RaftPartitionStateMachine sm = new(host, wal, sink, NullLogger<IRaft>.Instance);

        await sm.ReceiveStepDownNoticeAsync(new StepDownNoticeRequest(
            host.PartitionId,
            term: 0,
            host.HybridLogicalClock.TrySendOrLocalEvent(host.LocalNodeId),
            "node-z"));

        Assert.Equal(RaftNodeState.Candidate, sm.NodeState);
        Assert.Equal(string.Empty, host.Leader);
        Assert.Contains(host.EnqueuedResponses, message => message.Type == RaftResponderRequestType.RequestVotes);
    }

    /// <summary>
    /// ENOSPC election guard (field incident 2026-09-01): when the WAL refuses to persist the new term
    /// and self-vote, the election must be abandoned cleanly — no RequestVotes sent, the term not
    /// bumped in memory, the node back to Follower — and the next attempt must succeed once the WAL
    /// accepts writes again. Before the guard, the backend threw out of the election path and left
    /// the node a Candidate at a bumped, non-durable term on every tick.
    /// </summary>
    [Fact]
    public async Task StartElection_WhenHardStateCannotBePersisted_AbandonsAttemptAndRetriesLater()
    {
        FakePartitionHost host = new();
        FakeWalFacade wal = new() { RejectHardStateWrites = true };
        CapturingReplySink sink = new();
        RaftPartitionStateMachine sm = new(host, wal, sink, NullLogger<IRaft>.Instance);

        StepDownNoticeRequest notice = new(
            host.PartitionId,
            term: 0,
            host.HybridLogicalClock.TrySendOrLocalEvent(host.LocalNodeId),
            "node-z");

        await sm.ReceiveStepDownNoticeAsync(notice);

        Assert.Equal(RaftNodeState.Follower, sm.NodeState);
        Assert.Equal(0L, sm.CurrentTerm);
        Assert.DoesNotContain(host.EnqueuedResponses, message => message.Type == RaftResponderRequestType.RequestVotes);

        // Space returns: the same trigger now runs a full election round.
        wal.RejectHardStateWrites = false;
        host.ClearObservations();

        await sm.ReceiveStepDownNoticeAsync(notice);

        Assert.Equal(RaftNodeState.Candidate, sm.NodeState);
        Assert.Equal(1L, sm.CurrentTerm);
        Assert.Contains(host.EnqueuedResponses, message => message.Type == RaftResponderRequestType.RequestVotes);
    }

    /// <summary>
    /// ENOSPC vote guard: a vote the node cannot record durably is withheld (a vote forgotten across a
    /// crash is the double-vote hazard), and granted to the same candidate on a later request once the
    /// WAL accepts writes.
    /// </summary>
    [Fact]
    public async Task VoteAsync_WhenHardStateCannotBePersisted_WithholdsVoteUntilWalRecovers()
    {
        FakePartitionHost host = new();
        FakeWalFacade wal = new() { RejectHardStateWrites = true };
        CapturingReplySink sink = new();
        RaftPartitionStateMachine sm = new(host, wal, sink, NullLogger<IRaft>.Instance);

        await sm.VoteAsync(new RaftNode("node-b"), voteTerm: 3, remoteMaxLogId: 0,
            host.HybridLogicalClock.TrySendOrLocalEvent(host.LocalNodeId));

        Assert.DoesNotContain(host.EnqueuedRequests,
            e => e.Endpoint == "node-b" && e.Request.Type == RaftResponderRequestType.Vote);

        wal.RejectHardStateWrites = false;
        host.ClearObservations();

        await sm.VoteAsync(new RaftNode("node-b"), voteTerm: 3, remoteMaxLogId: 0,
            host.HybridLogicalClock.TrySendOrLocalEvent(host.LocalNodeId));

        Assert.Contains(host.EnqueuedRequests,
            e => e.Endpoint == "node-b" && e.Request.Type == RaftResponderRequestType.Vote);
    }

    [Fact]
    public async Task TransferLeadershipAsync_Leader_WithUnknownTarget_ReturnsErrored()
    {
        FakePartitionHost host = new()
        {
            NodesOverride = [],
            Leader = "node-a"
        };
        FakeWalFacade wal = new();
        CapturingReplySink sink = new();
        RaftPartitionStateMachine sm = new(host, wal, sink, NullLogger<IRaft>.Instance);

        await sm.ForceLeaderForTestingAsync(replyCorrelationId: 17);
        host.NodesOverride = [new("node-b")];
        sink.Completed.Clear();

        await sm.TransferLeadershipAsync("node-z", replyCorrelationId: 18);

        Assert.Equal(RaftNodeState.Leader, sm.NodeState);
        Assert.Collection(sink.Completed, reply =>
        {
            Assert.Equal((ulong)18, reply.Id);
            Assert.Equal(RaftOperationStatus.Errored, reply.Response.Status);
        });
    }

    /// <summary>
    /// A target that is behind at request time is no longer refused: the leader parks new proposals
    /// (it still leads, so it never answers NodeIsNotLeader while it does), keeps replicating, and
    /// hands over once the target is level with its last index. The levelling ack does not demote
    /// inside itself: it posts a same-target TransferLeadership request to the executor, and that
    /// operation performs the handover; the parked proposals are answered NodeIsNotLeader only after
    /// the leader change has been published. Under a steady write load a healthy follower is behind
    /// at almost every instant, so the old instant compare turned a transfer into a race.
    /// </summary>
    [Fact]
    public async Task TransferLeadershipAsync_Leader_WithBehindTarget_ParksProposalsAndHandsOverFromPostedNudge()
    {
        FakePartitionHost host = new()
        {
            NodesOverride = [],
            Leader = "node-a"
        };
        FakeWalFacade wal = new();
        CapturingReplySink sink = new();
        RaftPartitionStateMachine sm = new(host, wal, sink, NullLogger<IRaft>.Instance);
        List<RaftRequest> posted = [];
        sm.SetPostToExecutor(posted.Add);

        await sm.ForceLeaderForTestingAsync(replyCorrelationId: 19);
        host.NodesOverride = [new("node-b")];
        host.ClearObservations();
        sink.Completed.Clear();

        // No evidence of node-b's log yet: it is behind the leader's last index.
        await sm.TransferLeadershipAsync("node-b", replyCorrelationId: 20);

        Assert.Equal(RaftNodeState.Leader, sm.NodeState);
        Assert.Empty(sink.Completed);                      // the request is waiting, not refused
        Assert.Empty(host.LeaderChanges);
        Assert.DoesNotContain(host.EnqueuedResponses, m => m.Type == RaftResponderRequestType.TransferLeadership);

        // Proposals arriving during the wait are parked: no answer, nothing appended, still the leader.
        await sm.ReplicateLogsAsync(Tail((100, sm.CurrentTerm)), autoCommit: true, replyCorrelationId: 50);
        Assert.Equal(1, sm.ParkedProposalCount);
        Assert.Empty(sink.Completed);

        // A second ask for the same target rides on the pending handover (and re-checks the level, no change yet).
        await sm.TransferLeadershipAsync("node-b", replyCorrelationId: 21);
        Assert.Collection(sink.Completed, reply =>
        {
            Assert.Equal((ulong)21, reply.Id);
            Assert.Equal(RaftOperationStatus.Pending, reply.Response.Status);
        });
        Assert.Equal(RaftNodeState.Leader, sm.NodeState);
        sink.Completed.Clear();
        host.ClearObservations();

        // The target acks the leader's last index. The ack itself does not demote: it posts the nudge.
        long goalIndex = Math.Max(await wal.GetMaxLogAsync(), ((IRaftWalFacade)wal).GetPresentIndex());
        await sm.CompleteAppendLogsAsync(
            "node-b",
            host.HybridLogicalClock.TrySendOrLocalEvent(host.LocalNodeId),
            RaftOperationStatus.Success,
            committedIndex: goalIndex,
            responseTerm: sm.CurrentTerm);

        Assert.Equal(RaftNodeState.Leader, sm.NodeState);
        Assert.Empty(host.LeaderChanges);
        Assert.Collection(posted, request =>
        {
            Assert.Equal(RaftRequestType.TransferLeadership, request.Type);
            Assert.Equal("node-b", request.Endpoint);
        });

        // A second level ack does not post a second nudge.
        await sm.CompleteAppendLogsAsync(
            "node-b",
            host.HybridLogicalClock.TrySendOrLocalEvent(host.LocalNodeId),
            RaftOperationStatus.Success,
            committedIndex: goalIndex,
            responseTerm: sm.CurrentTerm);
        Assert.Single(posted);

        // The executor runs the nudge as its own operation: this is the handover.
        await sm.TransferLeadershipAsync(posted[0].Endpoint!, replyCorrelationId: null);

        Assert.Equal(RaftNodeState.Follower, sm.NodeState);
        Assert.Equal(string.Empty, host.Leader);
        Assert.Collection(host.LeaderChanges, leader => Assert.Equal(string.Empty, leader));
        Assert.Contains(host.EnqueuedResponses,
            m => m.Endpoint == "node-b" && m.Type == RaftResponderRequestType.TransferLeadership);
        Assert.Contains(sink.Completed, r => r.Id == 20 && r.Response.Status == RaftOperationStatus.Pending);
        // The parked proposal is released now that the node has published it leads nothing.
        Assert.Contains(sink.Completed, r => r.Id == 50 && r.Response.Status == RaftOperationStatus.NodeIsNotLeader);
        Assert.Equal(0, sm.ParkedProposalCount);
    }

    /// <summary>
    /// The wait is bounded by one election timeout. A target that never catches up gets no
    /// leadership: the leader keeps its role, resumes admitting proposals, and answers the requester
    /// TargetNotCaughtUp rather than ReplicationFailed, which names a genuine replication error.
    /// </summary>
    [Fact]
    public async Task TransferLeadershipAsync_Leader_TargetNeverCatchesUp_ExpiresAndResumesProposals()
    {
        FakePartitionHost host = new()
        {
            NodesOverride = [],
            Leader = "node-a",
            MonotonicOverride = 1_000_000_000
        };
        host.Configuration.EnableQuiescence = false;
        // The target never acks, so past the election timeout check-quorum (on by default) would
        // step this leader down — a competing, legitimate outcome that is not what this test pins.
        host.Configuration.EnableCheckQuorum = false;
        FakeWalFacade wal = new();
        CapturingReplySink sink = new();
        RaftPartitionStateMachine sm = new(host, wal, sink, NullLogger<IRaft>.Instance);

        await sm.ForceLeaderForTestingAsync(replyCorrelationId: 30);
        host.NodesOverride = [new("node-b")];
        host.ClearObservations();
        sink.Completed.Clear();

        await sm.TransferLeadershipAsync("node-b", replyCorrelationId: 31);
        Assert.Empty(sink.Completed);

        // Within the bound: still waiting, parking proposals, still the leader.
        host.MonotonicOverride += (long)((sm.ElectionTimeout.TotalSeconds / 2) * Stopwatch.Frequency);
        await sm.CheckPartitionLeadershipAsync();

        Assert.Equal(RaftNodeState.Leader, sm.NodeState);
        Assert.Empty(sink.Completed);
        await sm.ReplicateLogsAsync(Tail((100, sm.CurrentTerm)), autoCommit: true, replyCorrelationId: 60);
        Assert.Equal(1, sm.ParkedProposalCount);
        Assert.Empty(sink.Completed);

        // Past the bound: the wait expires, the requester gets a distinct answer, and the parked
        // proposal is re-admitted (it was never refused) — nobody hears NodeIsNotLeader from a leader.
        host.MonotonicOverride += (long)((sm.ElectionTimeout.TotalSeconds / 2 + 1) * Stopwatch.Frequency);
        await sm.CheckPartitionLeadershipAsync();

        Assert.Equal(RaftNodeState.Leader, sm.NodeState);
        Assert.Equal("node-a", host.Leader);
        Assert.DoesNotContain(host.EnqueuedResponses, m => m.Type == RaftResponderRequestType.TransferLeadership);
        Assert.Contains(sink.Completed, r => r.Id == 31 && r.Response.Status == RaftOperationStatus.TargetNotCaughtUp);
        Assert.DoesNotContain(sink.Completed, r => r.Id == 60 && r.Response.Status == RaftOperationStatus.NodeIsNotLeader);
        Assert.Equal(0, sm.ParkedProposalCount);
        Assert.NotEqual(RaftOperationStatus.NodeIsNotLeader, sm.ReplicateLogs(Tail((101, sm.CurrentTerm)), autoCommit: true).Item1);
    }

    /// <summary>
    /// A demotion by any other cause while the transfer waits ends it: the requester is told this
    /// node is no longer the one to ask, instead of being left waiting for a reply that never comes.
    /// </summary>
    [Fact]
    public async Task TransferLeadershipAsync_StepDownWhileWaiting_AnswersNodeIsNotLeader()
    {
        FakePartitionHost host = new()
        {
            NodesOverride = [],
            Leader = "node-a"
        };
        FakeWalFacade wal = new();
        CapturingReplySink sink = new();
        RaftPartitionStateMachine sm = new(host, wal, sink, NullLogger<IRaft>.Instance);

        await sm.ForceLeaderForTestingAsync(replyCorrelationId: 40);
        host.NodesOverride = [new("node-b")];
        sink.Completed.Clear();

        await sm.TransferLeadershipAsync("node-b", replyCorrelationId: 41);
        await sm.ReplicateLogsAsync(Tail((100, sm.CurrentTerm)), autoCommit: true, replyCorrelationId: 43);
        Assert.Empty(sink.Completed);

        await sm.StepDownAsync(replyCorrelationId: 42);

        Assert.Equal(RaftNodeState.Follower, sm.NodeState);
        Assert.Contains(sink.Completed, r => r.Id == 41 && r.Response.Status == RaftOperationStatus.NodeIsNotLeader);
        Assert.Contains(sink.Completed, r => r.Id == 43 && r.Response.Status == RaftOperationStatus.NodeIsNotLeader);
        Assert.Contains(sink.Completed, r => r.Id == 42 && r.Response.Status == RaftOperationStatus.Pending);
        Assert.Equal(0, sm.ParkedProposalCount);
    }

    [Fact]
    public async Task TransferLeadershipAsync_Leader_WithFreshTarget_StepsDownAndEnqueuesTransfer()
    {
        FakePartitionHost host = new()
        {
            NodesOverride = [],
            Leader = "node-a"
        };
        FakeWalFacade wal = new();
        CapturingReplySink sink = new();
        RaftPartitionStateMachine sm = new(host, wal, sink, NullLogger<IRaft>.Instance);

        await sm.ForceLeaderForTestingAsync(replyCorrelationId: 21);
        host.NodesOverride = [new("node-b")];
        sm.ReceiveHandshake(remoteNodeId: 2, endpoint: "node-b", remoteMaxLogId: 1);
        host.ClearObservations();
        sink.Completed.Clear();

        await sm.TransferLeadershipAsync("node-b", replyCorrelationId: 22);

        Assert.Equal(RaftNodeState.Follower, sm.NodeState);
        Assert.Equal(string.Empty, host.Leader);
        Assert.Collection(host.LeaderChanges, leader => Assert.Equal(string.Empty, leader));
        Assert.Collection(host.EnqueuedResponses, message =>
        {
            Assert.Equal("node-b", message.Endpoint);
            Assert.Equal(RaftResponderRequestType.TransferLeadership, message.Type);
        });
        Assert.Collection(sink.Completed, reply =>
        {
            Assert.Equal((ulong)22, reply.Id);
            Assert.Equal(RaftOperationStatus.Pending, reply.Response.Status);
        });
    }

    [Fact]
    public async Task VoteAsync_AfterTransferLeadership_VotesForPreferredTarget()
    {
        FakePartitionHost host = new()
        {
            NodesOverride = [],
            Leader = "node-a"
        };
        FakeWalFacade wal = new();
        CapturingReplySink sink = new();
        RaftPartitionStateMachine sm = new(host, wal, sink, NullLogger<IRaft>.Instance);

        await sm.ForceLeaderForTestingAsync(replyCorrelationId: 23);
        host.NodesOverride = [new("node-b")];
        sm.ReceiveHandshake(remoteNodeId: 2, endpoint: "node-b", remoteMaxLogId: 1);
        host.ClearObservations();
        sink.Completed.Clear();

        await sm.TransferLeadershipAsync("node-b", replyCorrelationId: 24);
        host.ClearObservations();

        await sm.VoteAsync(
            new RaftNode("node-b"),
            voteTerm: 2,
            remoteMaxLogId: 1,
            host.HybridLogicalClock.TrySendOrLocalEvent(host.LocalNodeId));

        Assert.Collection(host.EnqueuedResponses, message =>
        {
            Assert.Equal("node-b", message.Endpoint);
            Assert.Equal(RaftResponderRequestType.Vote, message.Type);
        });
    }

    [Fact]
    public async Task ReceiveTransferLeadershipAsync_Follower_StartsImmediateElection()
    {
        FakePartitionHost host = new();
        FakeWalFacade wal = new();
        CapturingReplySink sink = new();
        RaftPartitionStateMachine sm = new(host, wal, sink, NullLogger<IRaft>.Instance);

        await sm.ReceiveTransferLeadershipAsync(new TransferLeadershipRequest(
            host.PartitionId,
            term: 0,
            host.HybridLogicalClock.TrySendOrLocalEvent(host.LocalNodeId),
            endpoint: "node-z",
            targetEndpoint: host.LocalEndpoint));

        Assert.Equal(RaftNodeState.Candidate, sm.NodeState);
        Assert.Equal(string.Empty, host.Leader);
        Assert.Contains(host.EnqueuedResponses, message => message.Type == RaftResponderRequestType.RequestVotes);
    }

    [Fact]
    public async Task ReceiveTransferLeadershipAsync_WrongTarget_IgnoresRequest()
    {
        FakePartitionHost host = new();
        FakeWalFacade wal = new();
        CapturingReplySink sink = new();
        RaftPartitionStateMachine sm = new(host, wal, sink, NullLogger<IRaft>.Instance);

        await sm.ReceiveTransferLeadershipAsync(new TransferLeadershipRequest(
            host.PartitionId,
            term: 0,
            host.HybridLogicalClock.TrySendOrLocalEvent(host.LocalNodeId),
            endpoint: "node-z",
            targetEndpoint: "node-b"));

        Assert.Equal(RaftNodeState.Follower, sm.NodeState);
        Assert.Equal(string.Empty, host.Leader);
        Assert.Empty(host.EnqueuedResponses);
    }

    [Fact]
    public async Task SuspendHeartbeatsAsync_Leader_SuppressesPeriodicHeartbeats()
    {
        FakePartitionHost host = new()
        {
            NodesOverride = [],
            Leader = "node-a",
            HeartbeatIntervalOverride = TimeSpan.FromMilliseconds(1)
        };
        FakeWalFacade wal = new();
        CapturingReplySink sink = new();
        RaftPartitionStateMachine sm = new(host, wal, sink, NullLogger<IRaft>.Instance);

        await sm.ForceLeaderForTestingAsync(replyCorrelationId: 25);
        host.NodesOverride = [new("node-b")];
        host.ClearObservations();
        sink.Completed.Clear();

        await sm.SuspendHeartbeatsAsync(replyCorrelationId: 26);
        await WaitForHeartbeatWindow(host.Configuration.HeartbeatInterval);
        await sm.CheckPartitionLeadershipAsync();

        Assert.Empty(host.EnqueuedResponses);
        Assert.Collection(sink.Completed, reply =>
        {
            Assert.Equal((ulong)26, reply.Id);
            Assert.Equal(RaftOperationStatus.Success, reply.Response.Status);
        });
    }

    [Fact]
    public async Task SuspendHeartbeatsAsync_Follower_ReturnsNodeIsNotLeader_AndDoesNotPoisonFutureLeadership()
    {
        FakePartitionHost host = new()
        {
            Leader = "node-b",
            NodesOverride = [],
            HeartbeatIntervalOverride = TimeSpan.FromMilliseconds(1)
        };
        FakeWalFacade wal = new();
        CapturingReplySink sink = new();
        RaftPartitionStateMachine sm = new(host, wal, sink, NullLogger<IRaft>.Instance);

        await sm.SuspendHeartbeatsAsync(replyCorrelationId: 30);

        Assert.Collection(sink.Completed, reply =>
        {
            Assert.Equal((ulong)30, reply.Id);
            Assert.Equal(RaftOperationStatus.NodeIsNotLeader, reply.Response.Status);
        });

        host.Leader = "node-a";
        host.ClearObservations();
        sink.Completed.Clear();

        await sm.ForceLeaderForTestingAsync(replyCorrelationId: 31);
        host.NodesOverride = [new("node-b")];
        host.ClearObservations();
        sink.Completed.Clear();

        await WaitForHeartbeatWindow(host.Configuration.HeartbeatInterval);
        await sm.CheckPartitionLeadershipAsync();

        Assert.Collection(host.EnqueuedResponses, message =>
        {
            Assert.Equal("node-b", message.Endpoint);
            Assert.Equal(RaftResponderRequestType.AppendLogs, message.Type);
        });
    }

    [Fact]
    public async Task ResumeHeartbeatsAsync_Leader_SendsForcedHeartbeatImmediately()
    {
        FakePartitionHost host = new()
        {
            NodesOverride = [],
            Leader = "node-a"
        };
        FakeWalFacade wal = new();
        CapturingReplySink sink = new();
        RaftPartitionStateMachine sm = new(host, wal, sink, NullLogger<IRaft>.Instance);

        await sm.ForceLeaderForTestingAsync(replyCorrelationId: 27);
        host.NodesOverride = [new("node-b")];
        host.ClearObservations();
        sink.Completed.Clear();

        await sm.SuspendHeartbeatsAsync(replyCorrelationId: 28);
        host.ClearObservations();
        sink.Completed.Clear();

        await sm.ResumeHeartbeatsAsync(replyCorrelationId: 29);

        Assert.Collection(host.EnqueuedResponses, message =>
        {
            Assert.Equal("node-b", message.Endpoint);
            Assert.Equal(RaftResponderRequestType.AppendLogs, message.Type);
        });
        Assert.Collection(sink.Completed, reply =>
        {
            Assert.Equal((ulong)29, reply.Id);
            Assert.Equal(RaftOperationStatus.Success, reply.Response.Status);
        });
    }

    // ── PreVote tests (Raft §9.6) ────────────────────────────────────────────

    /// <summary>
    /// A pre-vote ask from a candidate with a stale log must be denied, and answering it must not
    /// mutate any real state (term/votes/expected-leaders). Proven indirectly by then granting a
    /// *real* vote to a different candidate at the same term, which is only possible if the pre-vote
    /// left <c>expectedLeaders</c> untouched.
    /// </summary>
    [Fact]
    public async Task VoteAsync_PreVote_StaleLog_DeniesAndDoesNotMutateState()
    {
        FakePartitionHost host = new();
        FakeWalFacade wal = new();
        CapturingReplySink sink = new();
        RaftPartitionStateMachine sm = new(host, wal, sink, NullLogger<IRaft>.Instance);

        // Seed a local log so localMaxId = 1, currentTerm = 1.
        IReadOnlyList<RaftLog> restored = await sm.StartRestoreAsync();
        await sm.CompleteRestoreAsync(restored);
        long termBefore = sm.CurrentTerm;
        host.ClearObservations();

        // Candidate's log (0) is behind ours (1): pre-vote must be denied with no reply.
        await sm.VoteAsync(
            new RaftNode("node-b"),
            voteTerm: 2,
            remoteMaxLogId: 0,
            host.HybridLogicalClock.TrySendOrLocalEvent(host.LocalNodeId),
            preVote: true);

        Assert.Empty(host.EnqueuedRequests);
        Assert.Equal(termBefore, sm.CurrentTerm);
        Assert.Equal(RaftNodeState.Follower, sm.NodeState);

        // Proof that expectedLeaders was not poisoned: a real vote for a *different* up-to-date
        // candidate at the same term is still granted.
        await sm.VoteAsync(
            new RaftNode("node-c"),
            voteTerm: 2,
            remoteMaxLogId: 5,
            host.HybridLogicalClock.TrySendOrLocalEvent(host.LocalNodeId));

        Assert.Collection(host.EnqueuedRequests, entry =>
        {
            Assert.Equal("node-c", entry.Endpoint);
            Assert.Equal(RaftResponderRequestType.Vote, entry.Request.Type);
            Assert.False(entry.Request.VoteRequest!.PreVote);
        });
    }

    /// <summary>
    /// A pre-vote ask from an up-to-date candidate, with no fresh leader, must be granted with a
    /// <see cref="VoteRequest"/> carrying <c>PreVote=true</c> — without mutating any real state.
    /// </summary>
    [Fact]
    public async Task VoteAsync_PreVote_HealthyCandidate_GrantsWithoutMutatingState()
    {
        FakePartitionHost host = new();
        FakeWalFacade wal = new();
        CapturingReplySink sink = new();
        RaftPartitionStateMachine sm = new(host, wal, sink, NullLogger<IRaft>.Instance);

        long termBefore = sm.CurrentTerm;

        await sm.VoteAsync(
            new RaftNode("node-b"),
            voteTerm: 1,
            remoteMaxLogId: 0,
            host.HybridLogicalClock.TrySendOrLocalEvent(host.LocalNodeId),
            preVote: true);

        // Exactly one pre-vote grant, and no real state changed.
        Assert.Collection(host.EnqueuedRequests, entry =>
        {
            Assert.Equal("node-b", entry.Endpoint);
            Assert.Equal(RaftResponderRequestType.Vote, entry.Request.Type);
            Assert.True(entry.Request.VoteRequest!.PreVote);
            Assert.Equal(1L, entry.Request.VoteRequest!.Term);
        });
        Assert.Equal(termBefore, sm.CurrentTerm);
        Assert.Equal(RaftNodeState.Follower, sm.NodeState);

        // Proof the pre-vote did not record an expected leader: a real vote for a *different*
        // candidate at the same term is still granted.
        host.ClearObservations();
        await sm.VoteAsync(
            new RaftNode("node-c"),
            voteTerm: 1,
            remoteMaxLogId: 0,
            host.HybridLogicalClock.TrySendOrLocalEvent(host.LocalNodeId));

        Assert.Collection(host.EnqueuedRequests, entry =>
        {
            Assert.Equal("node-c", entry.Endpoint);
            Assert.Equal(RaftResponderRequestType.Vote, entry.Request.Type);
            Assert.False(entry.Request.VoteRequest!.PreVote);
        });
    }

    /// <summary>
    /// Regression: a follower that just processed a leader heartbeat must DENY a challenger's
    /// pre-vote, because it still considers that leader fresh. Before the fix the freshness guard read
    /// the leader-side <c>lastActivity</c> table, which a follower never populates (it is written only
    /// when a leader receives a follower ack), so the lookup was always Zero, the guard never fired,
    /// and the follower granted the pre-vote — defeating pre-vote for exactly the asymmetric-partition
    /// case it exists to handle. The fix reads the local <c>lastHeartbeat</c> field instead.
    /// </summary>
    [Fact]
    public async Task VoteAsync_PreVote_DeniedWhenLeaderHeartbeatIsFresh()
    {
        FakePartitionHost host = new()
        {
            NodesOverride = [new("node-b"), new("node-c")]
        };
        FakeWalFacade wal = new();
        CapturingReplySink sink = new();
        RaftPartitionStateMachine sm = new(host, wal, sink, NullLogger<IRaft>.Instance);

        // node-b is the leader for term 1; process its heartbeat so lastHeartbeat is fresh and
        // expectedLeaders[1] == "node-b".
        await sm.AppendLogsAsync("node-b", term: 1, host.HybridLogicalClock.TrySendOrLocalEvent(host.LocalNodeId), logs: null);
        Assert.Equal("node-b", host.Leader);
        Assert.Equal(1L, sm.CurrentTerm);

        host.ClearObservations();

        // node-c challenges with a pre-vote for the next term while the leader is still fresh.
        await sm.VoteAsync(
            new RaftNode("node-c"),
            voteTerm: 2,
            remoteMaxLogId: 0,
            host.HybridLogicalClock.TrySendOrLocalEvent(host.LocalNodeId),
            preVote: true);

        // The pre-vote must be denied (no Vote reply), and — being side-effect-free — must not have
        // mutated term or role.
        Assert.DoesNotContain(host.EnqueuedRequests, e => e.Request.Type == RaftResponderRequestType.Vote);
        Assert.Equal(1L, sm.CurrentTerm);
        Assert.Equal(RaftNodeState.Follower, sm.NodeState);
    }

    /// <summary>
    /// Pre-vote freshness, quiesced branch: a quiesced follower suppresses heartbeats by design, so
    /// <c>lastHeartbeat</c> is not a valid freshness signal. It must defer to SWIM — deny a
    /// challenger's pre-vote while the expected leader is Alive, and allow it once the leader becomes
    /// Suspect/Dead. Mirrors the quiesced Follower case of the election trigger.
    /// </summary>
    [Fact]
    public async Task VoteAsync_PreVote_QuiescedFollower_DefersToSwimLiveness()
    {
        FakePartitionHost host = new()
        {
            NodesOverride = [new("node-b"), new("node-c")]
        };
        FakeWalFacade wal = new();
        CapturingReplySink sink = new();
        RaftPartitionStateMachine sm = new(host, wal, sink, NullLogger<IRaft>.Instance);

        // Quiesced follower whose expected leader (for the current term 0) is node-b.
        sm.SetQuiescedForTesting(true, leaderEndpoint: "node-b", term: 0);
        host.LivenessTable.MarkAlive("node-b", incarnation: 1);

        // Leader Alive in SWIM → deny the challenger's pre-vote.
        await sm.VoteAsync(
            new RaftNode("node-c"),
            voteTerm: 1,
            remoteMaxLogId: 0,
            host.HybridLogicalClock.TrySendOrLocalEvent(host.LocalNodeId),
            preVote: true);
        Assert.DoesNotContain(host.EnqueuedRequests, e => e.Request.Type == RaftResponderRequestType.Vote);

        // Leader now Suspect in SWIM → the pre-vote is granted.
        host.ClearObservations();
        host.LivenessTable.MarkSuspect("node-b");

        await sm.VoteAsync(
            new RaftNode("node-c"),
            voteTerm: 1,
            remoteMaxLogId: 0,
            host.HybridLogicalClock.TrySendOrLocalEvent(host.LocalNodeId),
            preVote: true);
        Assert.Contains(host.EnqueuedRequests, e =>
            e.Request.Type == RaftResponderRequestType.Vote && e.Request.VoteRequest!.PreVote);
    }

    /// <summary>
    /// Reaching a pre-vote quorum (self-grant + one peer in a 3-node cluster) promotes to exactly
    /// one real election: the term increments once, the node becomes Candidate, real (non-pre-vote)
    /// RequestVotes go out, and the pre-vote round is reset so further pre-grants are ignored.
    /// </summary>
    [Fact]
    public async Task PreVoteQuorum_PromotesToExactlyOneRealElection()
    {
        FakePartitionHost host = new()
        {
            NodesOverride = [new("node-b"), new("node-c")] // 3-node cluster → pre-vote quorum = 2
        };
        FakeWalFacade wal = new();
        CapturingReplySink sink = new();
        RaftPartitionStateMachine sm = new(host, wal, sink, NullLogger<IRaft>.Instance);

        // Election timer fires on a follower with no fresh leader: opens a side-effect-free pre-vote.
        await sm.CheckPartitionLeadershipAsync();

        Assert.Equal(RaftNodeState.Follower, sm.NodeState);
        Assert.Equal(0L, sm.CurrentTerm); // pre-vote must not bump the term
        Assert.Contains(host.EnqueuedRequests, e =>
            e.Request.Type == RaftResponderRequestType.RequestVotes && e.Request.RequestVotesRequest!.PreVote);

        host.ClearObservations();

        // Self already pre-granted; one peer pre-grant reaches quorum and promotes to a real election.
        await sm.ReceivedVoteAsync("node-b", voteTerm: 1, remoteMaxLogId: 0, preVote: true);

        Assert.Equal(1L, sm.CurrentTerm); // incremented exactly once
        Assert.Equal(RaftNodeState.Candidate, sm.NodeState);
        Assert.Contains(host.EnqueuedRequests, e =>
            e.Request.Type == RaftResponderRequestType.RequestVotes && !e.Request.RequestVotesRequest!.PreVote);

        // The round was reset: a late pre-grant is ignored and triggers no second election.
        host.ClearObservations();
        await sm.ReceivedVoteAsync("node-c", voteTerm: 1, remoteMaxLogId: 0, preVote: true);

        Assert.Equal(1L, sm.CurrentTerm);
        Assert.Equal(RaftNodeState.Candidate, sm.NodeState);
        Assert.DoesNotContain(host.EnqueuedRequests, e => e.Request.Type == RaftResponderRequestType.RequestVotes);
    }

    // ── ElectionTimeoutSeed tests ────────────────────────────────────────────

    /// <summary>
    /// Two nodes in the SAME partition with the SAME seed but DIFFERENT node ids must receive
    /// DIFFERENT initial election timeouts. Folding the node id into the seed is what breaks a symmetric
    /// split vote — the previous <c>seed ^ partitionId</c> seed gave every node in a partition the
    /// identical sequence, so they would keep retrying in lockstep and never converge (the bug this
    /// fixes). This test previously asserted the buggy "identical timeout" invariant.
    /// </summary>
    [Fact]
    public void ElectionTimeoutSeed_SamePartitionDifferentNodes_ProducesDifferentTimeouts()
    {
        const int seed = 42;

        FakePartitionHost hostA = new() { PartitionId = 5, LocalNodeId = 1, Configuration = { ElectionTimeoutSeed = seed } };
        FakePartitionHost hostB = new() { PartitionId = 5, LocalNodeId = 2, Configuration = { ElectionTimeoutSeed = seed } };

        RaftPartitionStateMachine smA = new(hostA, new FakeWalFacade(), new CapturingReplySink(), NullLogger<IRaft>.Instance);
        RaftPartitionStateMachine smB = new(hostB, new FakeWalFacade(), new CapturingReplySink(), NullLogger<IRaft>.Instance);

        Assert.NotEqual(smA.ElectionTimeout, smB.ElectionTimeout);
    }

    /// <summary>
    /// Reproducibility is preserved per node — same seed + same partition + same node id yields the
    /// identical timeout across constructions. The derivation is deterministic (a fixed hash-combine, not
    /// the process-randomised <c>HashCode.Combine</c>), so seeded runs stay repeatable.
    /// </summary>
    [Fact]
    public void ElectionTimeoutSeed_SameNode_IsReproducible()
    {
        const int seed = 42;

        FakePartitionHost hostA = new() { PartitionId = 5, LocalNodeId = 7, Configuration = { ElectionTimeoutSeed = seed } };
        FakePartitionHost hostB = new() { PartitionId = 5, LocalNodeId = 7, Configuration = { ElectionTimeoutSeed = seed } };

        RaftPartitionStateMachine smA = new(hostA, new FakeWalFacade(), new CapturingReplySink(), NullLogger<IRaft>.Instance);
        RaftPartitionStateMachine smB = new(hostB, new FakeWalFacade(), new CapturingReplySink(), NullLogger<IRaft>.Instance);

        Assert.Equal(smA.ElectionTimeout, smB.ElectionTimeout);
    }

    /// <summary>
    /// Two partitions with the same seed but different partition IDs must receive
    /// different timeouts so they do not start elections simultaneously and
    /// deadlock.
    /// </summary>
    [Fact]
    public void ElectionTimeoutSeed_DifferentPartitions_ProducesDifferentTimeouts()
    {
        const int seed = 42;

        FakePartitionHost hostA = new() { PartitionId = 1, Configuration = { ElectionTimeoutSeed = seed } };
        FakePartitionHost hostB = new() { PartitionId = 2, Configuration = { ElectionTimeoutSeed = seed } };

        RaftPartitionStateMachine smA = new(hostA, new FakeWalFacade(), new CapturingReplySink(), NullLogger<IRaft>.Instance);
        RaftPartitionStateMachine smB = new(hostB, new FakeWalFacade(), new CapturingReplySink(), NullLogger<IRaft>.Instance);

        Assert.NotEqual(smA.ElectionTimeout, smB.ElectionTimeout);
    }

    /// <summary>
    /// Two different seeds on the same partition must produce different timeouts.
    /// </summary>
    [Fact]
    public void ElectionTimeoutSeed_DifferentSeeds_ProducesDifferentTimeouts()
    {
        FakePartitionHost hostA = new() { PartitionId = 3, Configuration = { ElectionTimeoutSeed = 1 } };
        FakePartitionHost hostB = new() { PartitionId = 3, Configuration = { ElectionTimeoutSeed = 2 } };

        RaftPartitionStateMachine smA = new(hostA, new FakeWalFacade(), new CapturingReplySink(), NullLogger<IRaft>.Instance);
        RaftPartitionStateMachine smB = new(hostB, new FakeWalFacade(), new CapturingReplySink(), NullLogger<IRaft>.Instance);

        Assert.NotEqual(smA.ElectionTimeout, smB.ElectionTimeout);
    }

    /// <summary>
    /// Without a seed the initial timeout must still fall within the configured range.
    /// </summary>
    [Fact]
    public void ElectionTimeout_NoSeed_FallsWithinConfiguredRange()
    {
        FakePartitionHost host = new();

        RaftPartitionStateMachine sm = new(host, new FakeWalFacade(), new CapturingReplySink(), NullLogger<IRaft>.Instance);

        Assert.InRange(sm.ElectionTimeout.TotalMilliseconds,
            host.Configuration.StartElectionTimeout,
            host.Configuration.EndElectionTimeout);
    }

    /// <summary>
    /// With a seed the initial timeout must still fall within the configured range.
    /// </summary>
    [Fact]
    public void ElectionTimeout_WithSeed_FallsWithinConfiguredRange()
    {
        FakePartitionHost host = new() { PartitionId = 7, Configuration = { ElectionTimeoutSeed = 99 } };

        RaftPartitionStateMachine sm = new(host, new FakeWalFacade(), new CapturingReplySink(), NullLogger<IRaft>.Instance);

        Assert.InRange(sm.ElectionTimeout.TotalMilliseconds,
            host.Configuration.StartElectionTimeout,
            host.Configuration.EndElectionTimeout);
    }

    private static async Task WaitForHeartbeatWindow(TimeSpan interval)
    {
        TimeSpan delay = interval + TimeSpan.FromMilliseconds(5);
        if (delay < TimeSpan.FromMilliseconds(5))
            delay = TimeSpan.FromMilliseconds(5);

        await Task.Delay(delay);
    }

    // ── Role gating ───────────────────────────────────────────────────

    [Fact]
    public async Task StartElection_WhenLearner_NeverEnqueuesRequestVotes()
    {
        // ReceiveStepDownNoticeAsync is the cleanest public path into StartElectionAsync
        // that does not bypass the role check (ForceLeaderForTestingAsync does bypass it).
        FakePartitionHost host = new() { LocalRole = ClusterMemberRole.Learner };
        FakeWalFacade wal = new();
        CapturingReplySink sink = new();
        RaftPartitionStateMachine sm = new(host, wal, sink, NullLogger<IRaft>.Instance);

        await sm.ReceiveStepDownNoticeAsync(new StepDownNoticeRequest(
            host.PartitionId, term: 0,
            host.HybridLogicalClock.TrySendOrLocalEvent(host.LocalNodeId),
            "node-b"));

        Assert.Equal(RaftNodeState.Follower, sm.NodeState);
        Assert.DoesNotContain(host.EnqueuedResponses,
            r => r.Type == RaftResponderRequestType.RequestVotes);
    }

    [Fact]
    public async Task StartElection_WhenNotMember_NeverEnqueuesRequestVotes()
    {
        FakePartitionHost host = new() { LocalRole = ClusterMemberRole.NotMember };
        FakeWalFacade wal = new();
        CapturingReplySink sink = new();
        RaftPartitionStateMachine sm = new(host, wal, sink, NullLogger<IRaft>.Instance);

        await sm.ReceiveStepDownNoticeAsync(new StepDownNoticeRequest(
            host.PartitionId, term: 0,
            host.HybridLogicalClock.TrySendOrLocalEvent(host.LocalNodeId),
            "node-b"));

        Assert.Equal(RaftNodeState.Follower, sm.NodeState);
        Assert.DoesNotContain(host.EnqueuedResponses,
            r => r.Type == RaftResponderRequestType.RequestVotes);
    }

    [Fact]
    public async Task VoteAsync_PreVote_DeniedForNonRosterEndpoint()
    {
        // Roster: only "node-a" (self) and "node-b" are voters.
        FakePartitionHost host = new()
        {
            VoterEndpoints = ["node-a", "node-b"]
        };
        FakeWalFacade wal = new();
        CapturingReplySink sink = new();
        RaftPartitionStateMachine sm = new(host, wal, sink, NullLogger<IRaft>.Instance);

        // "node-z" is not in the committed roster — pre-vote must be silently denied.
        await sm.VoteAsync(new RaftNode("node-z"), voteTerm: 1, remoteMaxLogId: 0,
            timestamp: host.HybridLogicalClock.TrySendOrLocalEvent(host.LocalNodeId),
            preVote: true);

        // No Vote reply should have been enqueued for node-z.
        Assert.DoesNotContain(host.EnqueuedResponses,
            r => r.Endpoint == "node-z" && r.Type == RaftResponderRequestType.Vote);
    }

    [Fact]
    public async Task VoteAsync_RealVote_DeniedForNonRosterEndpoint()
    {
        FakePartitionHost host = new()
        {
            VoterEndpoints = ["node-a", "node-b"]
        };
        FakeWalFacade wal = new();
        CapturingReplySink sink = new();
        RaftPartitionStateMachine sm = new(host, wal, sink, NullLogger<IRaft>.Instance);

        await sm.VoteAsync(new RaftNode("node-z"), voteTerm: 1, remoteMaxLogId: 0,
            timestamp: host.HybridLogicalClock.TrySendOrLocalEvent(host.LocalNodeId),
            preVote: false);

        Assert.DoesNotContain(host.EnqueuedResponses,
            r => r.Endpoint == "node-z" && r.Type == RaftResponderRequestType.Vote);
    }

    [Fact]
    public async Task VoteAsync_RealVote_GrantedForRosterVoter()
    {
        // When the requesting node IS in the roster the existing election path is unchanged.
        FakePartitionHost host = new()
        {
            NodesOverride = [new("node-b")],
            VoterEndpoints = ["node-a", "node-b"]
        };
        FakeWalFacade wal = new();
        CapturingReplySink sink = new();
        RaftPartitionStateMachine sm = new(host, wal, sink, NullLogger<IRaft>.Instance);

        await sm.VoteAsync(new RaftNode("node-b"), voteTerm: 1, remoteMaxLogId: 0,
            timestamp: host.HybridLogicalClock.TrySendOrLocalEvent(host.LocalNodeId),
            preVote: false);

        Assert.Contains(host.EnqueuedResponses,
            r => r.Endpoint == "node-b" && r.Type == RaftResponderRequestType.Vote);
    }

    [Fact]
    public async Task VoteAsync_PreVote_GrantedForRosterVoter()
    {
        FakePartitionHost host = new()
        {
            NodesOverride = [new("node-b")],
            VoterEndpoints = ["node-a", "node-b"]
        };
        FakeWalFacade wal = new();
        CapturingReplySink sink = new();
        RaftPartitionStateMachine sm = new(host, wal, sink, NullLogger<IRaft>.Instance);

        await sm.VoteAsync(new RaftNode("node-b"), voteTerm: 1, remoteMaxLogId: 0,
            timestamp: host.HybridLogicalClock.TrySendOrLocalEvent(host.LocalNodeId),
            preVote: true);

        Assert.Contains(host.EnqueuedResponses,
            r => r.Endpoint == "node-b" && r.Type == RaftResponderRequestType.Vote);
    }

    // ── Lexicographic (lastLogTerm, lastLogIndex) freshness — Raft §5.4.1 ─────────────────

    private static List<RaftLog> Tail(params (long Id, long Term)[] entries) =>
        [.. entries.Select(e => new RaftLog { Id = e.Id, Term = e.Term, Type = RaftLogType.Committed })];

    /// <summary>
    /// A real-vote candidate advertising a HIGHER last-log index but an OLDER last-log term must be
    /// denied — §5.4.1 compares term first, then index. The old index-only check granted this, which
    /// could elect a leader missing committed entries (a Leader-Completeness violation).
    /// </summary>
    [Fact]
    public async Task VoteAsync_RealVote_HigherIndexButStaleLastTerm_IsDenied()
    {
        FakePartitionHost host = new()
        {
            NodesOverride = [new("node-b")],
            VoterEndpoints = ["node-a", "node-b"]
        };
        // Local tail: short but high-term — last entry (Id=3, Term=5).
        FakeWalFacade wal = new() { SeedLogs = Tail((1, 5), (2, 5), (3, 5)) };
        CapturingReplySink sink = new();
        RaftPartitionStateMachine sm = new(host, wal, sink, NullLogger<IRaft>.Instance);

        await sm.CompleteRestoreAsync(await sm.StartRestoreAsync());
        host.ClearObservations();

        // Candidate: long but stale — index 10 > 3, yet last term 4 < 5.
        await sm.VoteAsync(new RaftNode("node-b"), voteTerm: 6, remoteMaxLogId: 10,
            timestamp: host.HybridLogicalClock.TrySendOrLocalEvent(host.LocalNodeId),
            preVote: false, remoteLastLogTerm: 4);

        Assert.DoesNotContain(host.EnqueuedRequests, e => e.Request.Type == RaftResponderRequestType.Vote);
    }

    /// <summary>
    /// With an EQUAL last-log term the higher index wins the freshness tie, so the candidate is
    /// granted. The grant reply advertises our own last-log term for wire symmetry.
    /// </summary>
    [Fact]
    public async Task VoteAsync_RealVote_EqualLastTermHigherIndex_IsGranted()
    {
        FakePartitionHost host = new()
        {
            NodesOverride = [new("node-b")],
            VoterEndpoints = ["node-a", "node-b"]
        };
        FakeWalFacade wal = new() { SeedLogs = Tail((1, 5), (2, 5), (3, 5)) };
        CapturingReplySink sink = new();
        RaftPartitionStateMachine sm = new(host, wal, sink, NullLogger<IRaft>.Instance);

        await sm.CompleteRestoreAsync(await sm.StartRestoreAsync());
        host.ClearObservations();

        await sm.VoteAsync(new RaftNode("node-b"), voteTerm: 6, remoteMaxLogId: 10,
            timestamp: host.HybridLogicalClock.TrySendOrLocalEvent(host.LocalNodeId),
            preVote: false, remoteLastLogTerm: 5);

        (string Endpoint, RaftResponderRequest Request) grant = Assert.Single(
            host.EnqueuedRequests, e => e.Request.Type == RaftResponderRequestType.Vote);
        Assert.Equal("node-b", grant.Endpoint);
        Assert.False(grant.Request.VoteRequest!.PreVote);
        Assert.Equal(5, grant.Request.VoteRequest!.LastLogTerm);
    }

    /// <summary>
    /// Freshness wire compatibility: a candidate that omits the last-log term (peer predating the field →
    /// <c>remoteLastLogTerm == 0</c>) is compared index-only, exactly the legacy behavior. Here the
    /// legacy candidate is ahead on index and is granted.
    /// </summary>
    [Fact]
    public async Task VoteAsync_RealVote_MissingLastLogTerm_AheadOnIndex_IsGranted()
    {
        FakePartitionHost host = new()
        {
            NodesOverride = [new("node-b")],
            VoterEndpoints = ["node-a", "node-b"]
        };
        FakeWalFacade wal = new() { SeedLogs = Tail((1, 5), (2, 5), (3, 5)) };
        CapturingReplySink sink = new();
        RaftPartitionStateMachine sm = new(host, wal, sink, NullLogger<IRaft>.Instance);

        await sm.CompleteRestoreAsync(await sm.StartRestoreAsync());
        host.ClearObservations();

        // remoteLastLogTerm omitted (0), index 10 > local 3 → index-only fallback grants.
        await sm.VoteAsync(new RaftNode("node-b"), voteTerm: 6, remoteMaxLogId: 10,
            timestamp: host.HybridLogicalClock.TrySendOrLocalEvent(host.LocalNodeId),
            preVote: false, remoteLastLogTerm: 0);

        Assert.Contains(host.EnqueuedRequests, e => e.Endpoint == "node-b" && e.Request.Type == RaftResponderRequestType.Vote);
    }

    /// <summary>
    /// Freshness wire compatibility: a legacy candidate (omitted last-log term) that is BEHIND on index is still
    /// denied under the index-only fallback — the fallback must not blindly grant.
    /// </summary>
    [Fact]
    public async Task VoteAsync_RealVote_MissingLastLogTerm_BehindOnIndex_IsDenied()
    {
        FakePartitionHost host = new()
        {
            NodesOverride = [new("node-b")],
            VoterEndpoints = ["node-a", "node-b"]
        };
        FakeWalFacade wal = new() { SeedLogs = Tail((1, 5), (2, 5), (3, 5)) };
        CapturingReplySink sink = new();
        RaftPartitionStateMachine sm = new(host, wal, sink, NullLogger<IRaft>.Instance);

        await sm.CompleteRestoreAsync(await sm.StartRestoreAsync());
        host.ClearObservations();

        // remoteLastLogTerm omitted (0), index 2 < local 3 → index-only fallback denies.
        await sm.VoteAsync(new RaftNode("node-b"), voteTerm: 6, remoteMaxLogId: 2,
            timestamp: host.HybridLogicalClock.TrySendOrLocalEvent(host.LocalNodeId),
            preVote: false, remoteLastLogTerm: 0);

        Assert.DoesNotContain(host.EnqueuedRequests, e => e.Request.Type == RaftResponderRequestType.Vote);
    }

    /// <summary>
    /// The same lexicographic rule governs the pre-vote probe — a candidate with a higher index but a
    /// stale last term is not electable, so its pre-vote is denied (no grant reply).
    /// </summary>
    [Fact]
    public async Task VoteAsync_PreVote_HigherIndexButStaleLastTerm_IsDenied()
    {
        FakePartitionHost host = new()
        {
            NodesOverride = [new("node-b")],
            VoterEndpoints = ["node-a", "node-b"]
        };
        FakeWalFacade wal = new() { SeedLogs = Tail((1, 5), (2, 5), (3, 5)) };
        CapturingReplySink sink = new();
        RaftPartitionStateMachine sm = new(host, wal, sink, NullLogger<IRaft>.Instance);

        await sm.CompleteRestoreAsync(await sm.StartRestoreAsync());
        host.ClearObservations();

        await sm.VoteAsync(new RaftNode("node-b"), voteTerm: 6, remoteMaxLogId: 10,
            timestamp: host.HybridLogicalClock.TrySendOrLocalEvent(host.LocalNodeId),
            preVote: true, remoteLastLogTerm: 4);

        Assert.DoesNotContain(host.EnqueuedRequests, e => e.Request.Type == RaftResponderRequestType.Vote);
    }

    // ── Elapsed-time gates measured on a monotonic clock, not HLC subtraction ─────────────

    /// <summary>
    /// Repro: a follower whose leader sends a heartbeat stamped 14 seconds in the future (its clock is
    /// skewed ahead, by less than <see cref="RaftConfiguration.MaxClockOffset"/>) used to have its election
    /// timeout frozen — <c>currentTime - lastHeartbeat</c> read
    /// ≈0 for the whole skew because the local HLC absorbed the future physical time. With the monotonic
    /// clock the follower measures true local elapsed silence and fails over on time, even while the HLC
    /// stays frozen. Drives the real election gate in <see cref="RaftPartitionStateMachine.CheckPartitionLeadershipAsync"/>.
    /// </summary>
    [Fact]
    public async Task Follower_ElectionTimeout_MeasuredOnMonotonicClock_NotFrozenByFutureLeaderHeartbeat()
    {
        FakePartitionHost host = new()
        {
            NodesOverride = [new("node-b")],
            VoterEndpoints = ["node-a", "node-b"],
            MonotonicOverride = 1_000_000_000  // T0: arbitrary nonzero monotonic anchor
        };
        host.Configuration.EnableQuiescence = false; // exercise the non-quiesced follower gate (the frozen one)
        FakeWalFacade wal = new();
        CapturingReplySink sink = new();
        RaftPartitionStateMachine sm = new(host, wal, sink, NullLogger<IRaft>.Instance);

        // Leader node-b heartbeats with an HLC 14 s ahead — this jumps our local HLC forward and
        // anchors lastHeartbeat to that far-future value, while lastHeartbeatTicks records local now (T0).
        HLCTimestamp localNow = host.HybridLogicalClock.TrySendOrLocalEvent(host.LocalNodeId);
        HLCTimestamp futureLeaderTs = new(host.LocalNodeId, localNow.L + 14_000, 0); // longer than any election timeout
        await sm.AppendLogsAsync("node-b", term: 1, futureLeaderTs, logs: null);
        Assert.Equal(futureLeaderTs.L, host.HybridLogicalClock.CurrentL); // merged, not refused by the clock limit

        // Precondition: the HLC-based elapsed measure is frozen — it reads well under the election
        // timeout even though (as we're about to assert) real local time has advanced far past it.
        HLCTimestamp afterHeartbeat = host.HybridLogicalClock.TrySendOrLocalEvent(host.LocalNodeId);
        Assert.True((afterHeartbeat - futureLeaderTs).TotalMilliseconds < host.Configuration.StartElectionTimeout,
            "precondition: the HLC delta is still under the election timeout — the frozen-clock bug");

        host.ClearObservations();

        // Real local time advances past the election timeout — on the MONOTONIC clock only (HLC frozen).
        TimeSpan advance = sm.ElectionTimeout + TimeSpan.FromSeconds(5);
        host.MonotonicOverride += (long)(advance.TotalSeconds * Stopwatch.Frequency);

        await sm.CheckPartitionLeadershipAsync();

        // The follower timed out on true local elapsed time and launched a pre-vote. Under HLC subtraction the gate
        // stayed frozen for the length of the skew and no election ever started.
        Assert.Contains(host.EnqueuedRequests,
            e => e.Endpoint == "node-b" && e.Request.Type == RaftResponderRequestType.RequestVotes);
    }

    /// <summary>
    /// Converse: while real local elapsed time is still under the election timeout the follower must
    /// NOT start an election — even if the leader's heartbeat HLC was in the future. Guards against a
    /// monotonic gate that fires too eagerly.
    /// </summary>
    [Fact]
    public async Task Follower_WithinMonotonicTimeout_DoesNotStartElection()
    {
        FakePartitionHost host = new()
        {
            NodesOverride = [new("node-b")],
            VoterEndpoints = ["node-a", "node-b"],
            MonotonicOverride = 1_000_000_000
        };
        host.Configuration.EnableQuiescence = false;
        FakeWalFacade wal = new();
        CapturingReplySink sink = new();
        RaftPartitionStateMachine sm = new(host, wal, sink, NullLogger<IRaft>.Instance);

        HLCTimestamp localNow = host.HybridLogicalClock.TrySendOrLocalEvent(host.LocalNodeId);
        HLCTimestamp futureLeaderTs = new(host.LocalNodeId, localNow.L + 14_000, 0);
        await sm.AppendLogsAsync("node-b", term: 1, futureLeaderTs, logs: null);
        Assert.Equal(futureLeaderTs.L, host.HybridLogicalClock.CurrentL); // merged, not refused by the clock limit
        host.ClearObservations();

        // Advance only a small fraction of the election timeout on the monotonic clock.
        host.MonotonicOverride += (long)((sm.ElectionTimeout.TotalSeconds / 4) * Stopwatch.Frequency);

        await sm.CheckPartitionLeadershipAsync();

        Assert.DoesNotContain(host.EnqueuedRequests,
            e => e.Request.Type == RaftResponderRequestType.RequestVotes);
    }

    /// <summary>
    /// Leader side: the per-peer heartbeat de-dup window must be measured on the
    /// monotonic clock, never by HLC subtraction. Once a remote message latches the local HLC ahead,
    /// every later local mint keeps the same physical component, so the HLC delta between two rounds
    /// reads ~0 ms for the whole skew. The old skip compared that delta against
    /// <see cref="RaftConfiguration.RecentHeartbeat"/> and silenced every timer-driven heartbeat —
    /// and with it the only follower catch-up path — until the wall clock caught up: the leader made
    /// exactly one repair decision per peer (the forced post-promotion round, before any frontier
    /// report) and never another, while a committed-entry hole persisted on a healthy follower.
    /// </summary>
    [Fact]
    public async Task Leader_HeartbeatDedup_MeasuredOnMonotonicClock_NotFrozenByFutureTimestamp()
    {
        FakePartitionHost host = new()
        {
            NodesOverride = [],
            MonotonicOverride = 1_000_000_000
        };
        host.Configuration.EnableQuiescence = false;
        FakeWalFacade wal = new();
        CapturingReplySink sink = new();
        RaftPartitionStateMachine sm = new(host, wal, sink, NullLogger<IRaft>.Instance);

        await sm.ForceLeaderForTestingAsync(replyCorrelationId: 60);
        host.NodesOverride = [new("node-b")];

        // A remote message stamped ONE HOUR ahead latches the local HLC to its future physical time.
        HLCTimestamp localNow = host.HybridLogicalClock.TrySendOrLocalEvent(host.LocalNodeId);
        host.HybridLogicalClock.ReceiveEvent(host.LocalNodeId, new HLCTimestamp(host.LocalNodeId, localNow.L + 3_600_000, 0));
        host.ClearObservations();

        // First timer round after the latch: sends, and records the send against node-b.
        host.MonotonicOverride += (long)(host.Configuration.HeartbeatInterval.TotalSeconds * Stopwatch.Frequency) + 1;
        await sm.CheckPartitionLeadershipAsync();

        Assert.Contains(host.EnqueuedResponses,
            r => r.Endpoint == "node-b" && r.Type == RaftResponderRequestType.AppendLogs);

        // Precondition of the old bug: with the HLC latched, two consecutive mints differ by less
        // than RecentHeartbeat, so an HLC-subtraction window would now skip node-b on every round.
        HLCTimestamp mintA = host.HybridLogicalClock.TrySendOrLocalEvent(host.LocalNodeId);
        HLCTimestamp mintB = host.HybridLogicalClock.TrySendOrLocalEvent(host.LocalNodeId);
        Assert.True((mintB - mintA) < host.Configuration.RecentHeartbeat,
            "precondition: consecutive HLC mints read as the same instant while the latch holds");

        host.ClearObservations();

        // Second timer round, a full HeartbeatInterval later on the monotonic clock. The de-dup
        // window has long expired in real local time; the heartbeat must go out even though the
        // HLC delta since the previous send still reads ~0.
        host.MonotonicOverride += (long)(host.Configuration.HeartbeatInterval.TotalSeconds * Stopwatch.Frequency) + 1;
        await sm.CheckPartitionLeadershipAsync();

        Assert.Contains(host.EnqueuedResponses,
            r => r.Endpoint == "node-b" && r.Type == RaftResponderRequestType.AppendLogs);
    }

    /// <summary>
    /// Converse, leader side: the de-dup window still de-dups. A timer round that fires within
    /// <see cref="RaftConfiguration.RecentHeartbeat"/> of the last send to a peer (possible when
    /// the check-leader tick outpaces <see cref="RaftConfiguration.HeartbeatInterval"/>) skips that
    /// peer, and the round after the window has elapsed reaches it again. Guards against a monotonic
    /// rewrite that dropped the throttle instead of re-clocking it.
    /// </summary>
    [Fact]
    public async Task Leader_HeartbeatDedup_WithinMonotonicWindow_SkipsThePeerOnce()
    {
        FakePartitionHost host = new()
        {
            NodesOverride = [],
            MonotonicOverride = 1_000_000_000,
            HeartbeatIntervalOverride = TimeSpan.FromMilliseconds(1)
        };
        host.Configuration.EnableQuiescence = false;
        // RecentHeartbeat stays at its 100 ms default, far above the 1 ms interval, so the window
        // is what gates the second round. (Production validation forbids this ordering; here it
        // is the lever that makes the skip reachable at all.)
        FakeWalFacade wal = new();
        CapturingReplySink sink = new();
        RaftPartitionStateMachine sm = new(host, wal, sink, NullLogger<IRaft>.Instance);

        await sm.ForceLeaderForTestingAsync(replyCorrelationId: 61);
        host.NodesOverride = [new("node-b")];
        host.ClearObservations();

        // Round 1: 5 ms after promotion — past the interval, no send recorded yet → sends.
        host.MonotonicOverride += (long)(0.005 * Stopwatch.Frequency);
        await sm.CheckPartitionLeadershipAsync();
        Assert.Contains(host.EnqueuedResponses,
            r => r.Endpoint == "node-b" && r.Type == RaftResponderRequestType.AppendLogs);

        host.ClearObservations();

        // Round 2: 5 ms later — past the interval again, but within the 100 ms window → skipped.
        host.MonotonicOverride += (long)(0.005 * Stopwatch.Frequency);
        await sm.CheckPartitionLeadershipAsync();
        Assert.DoesNotContain(host.EnqueuedResponses,
            r => r.Type == RaftResponderRequestType.AppendLogs);

        // Round 3: 200 ms later — the window has elapsed → the peer is reached again.
        host.MonotonicOverride += (long)(0.2 * Stopwatch.Frequency);
        await sm.CheckPartitionLeadershipAsync();
        Assert.Contains(host.EnqueuedResponses,
            r => r.Endpoint == "node-b" && r.Type == RaftResponderRequestType.AppendLogs);
    }

    [Fact]
    public async Task VoteAsync_NoRoster_TreatsAllEndpointsAsVoters()
    {
        // VoterEndpoints == null → pre-seed fallback → all endpoints accepted.
        FakePartitionHost host = new()
        {
            NodesOverride = [new("node-b")],
            VoterEndpoints = null
        };
        FakeWalFacade wal = new();
        CapturingReplySink sink = new();
        RaftPartitionStateMachine sm = new(host, wal, sink, NullLogger<IRaft>.Instance);

        await sm.VoteAsync(new RaftNode("node-b"), voteTerm: 1, remoteMaxLogId: 0,
            timestamp: host.HybridLogicalClock.TrySendOrLocalEvent(host.LocalNodeId),
            preVote: false);

        Assert.Contains(host.EnqueuedResponses,
            r => r.Endpoint == "node-b" && r.Type == RaftResponderRequestType.Vote);
    }

    [Fact]
    public async Task ReceivedVoteAsync_FromNonRosterEndpoint_IsDiscarded()
    {
        // A candidate should not tally a grant from an endpoint absent from the roster,
        // even if the grant is technically well-formed (stale node, buggy peer, etc.).
        FakePartitionHost host = new()
        {
            NodesOverride = [new("node-b")],
            VoterEndpoints = ["node-a", "node-b"] // node-z is NOT in the roster
        };
        FakeWalFacade wal = new();
        CapturingReplySink sink = new();
        RaftPartitionStateMachine sm = new(host, wal, sink, NullLogger<IRaft>.Instance);

        // Put the state machine into Candidate state so the real-vote tally branch is reachable.
        await sm.ForceLeaderForTestingAsync(replyCorrelationId: 200);
        Assert.Equal(RaftNodeState.Candidate, sm.NodeState);

        long termBefore = sm.CurrentTerm;

        // node-z sends a vote grant for the candidate's term — must be discarded.
        await sm.ReceivedVoteAsync("node-z", voteTerm: termBefore, remoteMaxLogId: 0, preVote: false);

        // Still a Candidate — the stray grant must not have pushed us to Leader.
        Assert.Equal(RaftNodeState.Candidate, sm.NodeState);
    }

    [Fact]
    public async Task ReceivedVoteAsync_PreVote_FromNonRosterEndpoint_IsDiscarded()
    {
        // 3-node cluster: self (node-a), node-b, node-c.  Quorum = 2.
        // Self already casts the first pre-grant; one more grant reaches quorum and would promote
        // to Candidate.  A non-roster grant must be discarded so promotion does not happen.
        FakePartitionHost host = new()
        {
            NodesOverride = [new("node-b"), new("node-c")],
            VoterEndpoints = ["node-a", "node-b", "node-c"] // node-z is NOT in the roster
        };
        FakeWalFacade wal = new();
        CapturingReplySink sink = new();
        RaftPartitionStateMachine sm = new(host, wal, sink, NullLogger<IRaft>.Instance);

        // CheckPartitionLeadershipAsync on a fresh follower (lastHeartbeat == Zero) opens a
        // pre-vote round, seeds self's pre-grant, and stays in Follower state.
        await sm.CheckPartitionLeadershipAsync();
        Assert.Equal(RaftNodeState.Follower, sm.NodeState);

        // node-z sends a pre-vote grant for the open round — must be discarded without promoting.
        await sm.ReceivedVoteAsync("node-z", voteTerm: sm.CurrentTerm + 1, remoteMaxLogId: 0, preVote: true);

        // Still Follower — the stray grant must not have completed the pre-vote quorum.
        Assert.Equal(RaftNodeState.Follower, sm.NodeState);
    }

    [Fact]
    public async Task AppendLogs_AfterVoteSplit_AdoptsRealLeaderNotVoteTarget()
    {
        // Vote-split regression: node-a grants its term-4 vote to node-b, but node-c wins term 4
        // with a different quorum. When the real leader node-c sends AppendEntries (term >=
        // currentTerm), node-a must adopt it — not reject it forever because it voted for node-b.
        // Granting a vote does not make the candidate the leader; conflating the two wedges the
        // follower against the real leader and loses per-partition liveness.
        FakePartitionHost host = new()
        {
            NodesOverride = [new("node-b"), new("node-c")],
            VoterEndpoints = ["node-a", "node-b", "node-c"]
        };
        FakeWalFacade wal = new();
        CapturingReplySink sink = new();
        RaftPartitionStateMachine sm = new(host, wal, sink, NullLogger<IRaft>.Instance);

        // node-a votes for node-b in term 4 (the candidate that ends up losing).
        await sm.VoteAsync(new RaftNode("node-b"), voteTerm: 4, remoteMaxLogId: 0,
            timestamp: host.HybridLogicalClock.TrySendOrLocalEvent(host.LocalNodeId),
            preVote: false);
        Assert.Contains(host.EnqueuedResponses,
            r => r.Endpoint == "node-b" && r.Type == RaftResponderRequestType.Vote);

        // node-c won term 4 and now sends a heartbeat. The real leader must be adopted.
        await sm.AppendLogsAsync("node-c", term: 4,
            timestamp: host.HybridLogicalClock.TrySendOrLocalEvent(host.LocalNodeId),
            logs: null);

        // node-a follows the real leader node-c, not its vote target node-b.
        Assert.Equal("node-c", host.Leader);
        Assert.Equal(RaftNodeState.Follower, sm.NodeState);
        Assert.Contains("node-c", host.LeaderChanges);

        // The append must NOT have been rejected as "logs from another leader".
        Assert.DoesNotContain(host.EnqueuedRequests, e =>
            e.Endpoint == "node-c"
            && e.Request.CompleteAppendLogsRequest is { } c
            && c.Status == RaftOperationStatus.LogsFromAnotherLeader);
    }

    private sealed class FakePartitionHost : IRaftPartitionHost
    {
        public int PartitionId { get; init; } = 1;

        public string Leader { get; set; } = "";

        public string LocalEndpoint => "node-a";

        public int LocalNodeId { get; init; } = 1;

        /// <summary>Defaults to Voter (pre-seed fallback). Override to test learner/non-member gating.</summary>
        public ClusterMemberRole LocalRole { get; set; } = ClusterMemberRole.Voter;

        /// <summary>
        /// When null every endpoint is treated as a voter (pre-seed fallback).
        /// Set to a specific set to exercise IsVoter denial.
        /// </summary>
        public HashSet<string>? VoterEndpoints { get; set; }

        public bool IsVoter(string endpoint) =>
            VoterEndpoints is null || VoterEndpoints.Contains(endpoint);

        public RaftConfiguration Configuration { get; } = new()
        {
            Host = "localhost",
            Port = 8001,
            InitialPartitions = 1,
        };

        public TimeSpan? HeartbeatIntervalOverride
        {
            set
            {
                if (value is not null)
                    Configuration.HeartbeatInterval = value.Value;
            }
        }

        public HybridLogicalClock HybridLogicalClock { get; } = new();

        /// <summary>
        /// Injectable monotonic clock. When null the real <see cref="Stopwatch"/> is used (existing
        /// tests behave unchanged). Set it to drive elapsed-time gates deterministically — e.g. to prove a
        /// follower still times out after real local elapsed time even when its HLC was frozen by a
        /// leader's far-future heartbeat.
        /// </summary>
        public long? MonotonicOverride { get; set; }

        public long GetMonotonicTimestamp() => MonotonicOverride ?? Stopwatch.GetTimestamp();

        public IReadOnlyList<RaftNode> Nodes => NodesOverride;

        public IReadOnlyList<RaftNode> NodesOverride { get; set; } = [new("node-b")];

        public List<string> LeaderChanges { get; } = [];

        public List<(string Endpoint, RaftResponderRequestType Type)> EnqueuedResponses { get; } = [];

        /// <summary>
        /// Full enqueued requests, captured alongside <see cref="EnqueuedResponses"/> so pre-vote
        /// tests can inspect the <see cref="VoteRequest.PreVote"/> / <see cref="RequestVotesRequest.PreVote"/> flags.
        /// </summary>
        public List<(string Endpoint, RaftResponderRequest Request)> EnqueuedRequests { get; } = [];

        public void ClearObservations()
        {
            LeaderChanges.Clear();
            EnqueuedResponses.Clear();
            EnqueuedRequests.Clear();
        }

        public LivenessTable LivenessTable { get; } = new();

        public MemberLivenessState GetNodeLiveness(string endpoint) => LivenessTable.GetState(endpoint);

        public HLCTimestamp GetLastNodeActivity(string endpoint, int partitionId) => HLCTimestamp.Zero;



        /// <summary>Records every UpdateLastNodeActivity call so tests can assert whether a code path
        /// reached the first post-fence mutation in CompleteAppendLogsAsync.</summary>
        public List<string> ActivityUpdates { get; } = [];

        public void UpdateLastNodeActivity(string endpoint, int partitionId, HLCTimestamp timestamp) =>
            ActivityUpdates.Add(endpoint);

        public void EnqueueResponse(string endpoint, RaftResponderRequest request)
        {
            EnqueuedResponses.Add((endpoint, request.Type));
            EnqueuedRequests.Add((endpoint, request));
        }

        public Task InvokeLeaderChanged(int partitionId, string leader)
        {
            LeaderChanges.Add(leader);
            return Task.CompletedTask;
        }

        public Task<bool> InvokeReplicationReceived(int partitionId, RaftLog log) => Task.FromResult(true);

        public Task<bool> InvokeSystemReplicationReceived(int partitionId, RaftLog log) => Task.FromResult(true);

        public void InvokeReplicationError(int partitionId, RaftLog log) { }

        public IRaftStateMachineTransfer? StateMachineTransfer => null;

        public IRaftSystemStateTransfer? SystemStateTransfer => null;

        public Task<SnapshotResponse> SendInstallSnapshotAsync(RaftNode node, SnapshotRequest request, CancellationToken ct) =>
            Task.FromResult(new SnapshotResponse(false));
    }

    private sealed class FakeWalFacade : IRaftWalFacade, IDisposable
    {
        private readonly FakeWAL wal = new();

        /// <summary>
        /// Optional custom log tail seeded by restore. When null a single (Id=1, Term=1) entry is
        /// seeded (the historical default). The freshness tests set this to control the local node's
        /// last-log (Id, Term) pair independently — e.g. a short high-term tail versus a long low-term
        /// tail — to exercise the lexicographic §5.4.1 comparison.
        /// </summary>
        public List<RaftLog>? SeedLogs { get; init; }

        public void Dispose() => wal.Dispose();

        public ValueTask<IReadOnlyList<RaftLog>> LoadRestoreLogsAsync()
        {
            IReadOnlyList<RaftLog> logs = SeedLogs is { } seed
                ? seed
                : [new RaftLog { Id = 1, Term = 1, Type = RaftLogType.Committed }];
            wal.Write([(1, [.. logs])]);
            wal.DrainAll();
            return ValueTask.FromResult(logs);
        }

        public ValueTask CompleteRestoreAsync(IReadOnlyList<RaftLog> logs) => ValueTask.CompletedTask;

        /// <summary>
        /// When true, hard-state writes are refused (the facade answers <c>false</c> and records
        /// nothing), which is what a WAL on a full disk reports. Models the ENOSPC election wedge.
        /// </summary>
        public bool RejectHardStateWrites { get; set; }

        // Route hard state through the inner FakeWAL's metadata store so it survives across
        // state-machine instances constructed on the SAME facade (simulating a restart).
        public ValueTask<bool> PersistHardStateAsync(long currentTerm, string? votedFor) =>
            ValueTask.FromResult(!RejectHardStateWrites && ((Kommander.WAL.IWAL)wal).PersistHardState(partitionId: 1, currentTerm, votedFor));

        public ValueTask<(long CurrentTerm, string? VotedFor)?> LoadHardStateAsync() =>
            ValueTask.FromResult(
                ((Kommander.WAL.IWAL)wal).TryGetHardState(1, out long term, out string? votedFor)
                    ? ((long CurrentTerm, string? VotedFor)?)(term, votedFor)
                    : null);

        public ValueTask<long> GetMaxLogAsync() => ValueTask.FromResult(wal.GetMaxLog(partitionId: 1));

        public ValueTask<long> TruncateLogsAfterAsync(long afterLogId) => ValueTask.FromResult(afterLogId);

        public ValueTask<long> GetCurrentTermAsync() => ValueTask.FromResult(wal.GetCurrentTerm(partitionId: 1));

        public ValueTask<List<RaftLog>> GetRangeAsync(long startLogIndex, int maxEntries) =>
            ValueTask.FromResult(new List<RaftLog>());

        public ValueTask<long> GetAnyTermAtAsync(long logIndex) => ValueTask.FromResult(-1L);

        public ValueTask<long> GetLastCheckpointAsync() => ValueTask.FromResult(-1L);

        public long GetCommitIndex() => wal.GetMaxLog(partitionId: 1);

        public WALWriteOperation EnqueuePropose(long term, List<RaftLog> logs, HLCTimestamp timestamp, bool autoCommit) =>
            new(null!, 1, WALWriteOperationType.LeaderPropose, (1, logs), timestamp, autoCommit: autoCommit, term: term);

        public WALWriteOperation EnqueueCommit(List<RaftLog> logs) =>
            new(null!, 2, WALWriteOperationType.LeaderCommit, (1, logs));

        public WALWriteOperation EnqueueRollback(List<RaftLog> logs) =>
            new(null!, 3, WALWriteOperationType.LeaderRollback, (1, logs));

        public WALWriteOperation? EnqueueProposeOrCommit(List<RaftLog>? logs, HLCTimestamp timestamp = default, string? endpoint = null, long term = -1) =>
            logs is null ? null : EnqueuePropose(term, logs, timestamp, autoCommit: false);

        public void NotifyCommitted() { }
    }

    /// <summary>
    /// WAL facade whose <see cref="EnqueuePropose"/> throws <see cref="BackpressureExceededException"/>
    /// once <see cref="ThrowOnPropose"/> is set — used to drive the propose rollback path. Leave the flag
    /// off while electing the leader, then turn it on for the propose under test.
    /// </summary>
    private sealed class ToggleThrowWalFacade : IRaftWalFacade, IDisposable
    {
        private readonly FakeWAL wal = new();

        public bool ThrowOnPropose { get; set; }

        public void Dispose() => wal.Dispose();

        public ValueTask<IReadOnlyList<RaftLog>> LoadRestoreLogsAsync()
        {
            IReadOnlyList<RaftLog> logs = [];
            return ValueTask.FromResult(logs);
        }

        public ValueTask CompleteRestoreAsync(IReadOnlyList<RaftLog> logs) => ValueTask.CompletedTask;

        public ValueTask<long> GetMaxLogAsync() => ValueTask.FromResult(wal.GetMaxLog(partitionId: 1));

        public ValueTask<long> TruncateLogsAfterAsync(long afterLogId) => ValueTask.FromResult(afterLogId);

        public ValueTask<long> GetCurrentTermAsync() => ValueTask.FromResult(wal.GetCurrentTerm(partitionId: 1));

        public ValueTask<List<RaftLog>> GetRangeAsync(long startLogIndex, int maxEntries) =>
            ValueTask.FromResult(new List<RaftLog>());

        public ValueTask<long> GetAnyTermAtAsync(long logIndex) => ValueTask.FromResult(-1L);

        public ValueTask<long> GetLastCheckpointAsync() => ValueTask.FromResult(-1L);

        public long GetCommitIndex() => wal.GetMaxLog(partitionId: 1);

        public WALWriteOperation EnqueuePropose(long term, List<RaftLog> logs, HLCTimestamp timestamp, bool autoCommit)
        {
            if (ThrowOnPropose)
                throw new BackpressureExceededException(partitionId: 1, currentDepth: 9999);

            return new(null!, 1, WALWriteOperationType.LeaderPropose, (1, logs), timestamp, autoCommit: autoCommit, term: term);
        }

        public WALWriteOperation EnqueueCommit(List<RaftLog> logs) =>
            new(null!, 2, WALWriteOperationType.LeaderCommit, (1, logs));

        public WALWriteOperation EnqueueRollback(List<RaftLog> logs) =>
            new(null!, 3, WALWriteOperationType.LeaderRollback, (1, logs));

        public WALWriteOperation? EnqueueProposeOrCommit(List<RaftLog>? logs, HLCTimestamp timestamp = default, string? endpoint = null, long term = -1) =>
            logs is null ? null : EnqueuePropose(term, logs, timestamp, autoCommit: false);

        public void NotifyCommitted() { }
    }

    private sealed class CapturingReplySink : IRaftOperationReplySink
    {
        public List<(ulong Id, RaftResponse Response)> Completed { get; } = [];

        public void TryComplete(ulong correlationId, RaftResponse response) =>
            Completed.Add((correlationId, response));
    }

    // ── GetNodeLiveness host surface ─────────────────────────────────────────

    [Fact]
    public void GetNodeLiveness_UnknownEndpoint_ReturnsAlive()
    {
        FakePartitionHost host = new();
        Assert.Equal(MemberLivenessState.Alive, host.GetNodeLiveness("never-seen.invalid:9999"));
    }

    [Fact]
    public void GetNodeLiveness_ReflectsLivenessTableState()
    {
        FakePartitionHost host = new();

        host.LivenessTable.MarkAlive("node-b", incarnation: 1);
        Assert.Equal(MemberLivenessState.Alive, host.GetNodeLiveness("node-b"));

        host.LivenessTable.MarkSuspect("node-b");
        Assert.Equal(MemberLivenessState.Suspect, host.GetNodeLiveness("node-b"));

        host.LivenessTable.AdvanceExpiry(DateTimeOffset.UtcNow.AddSeconds(30), suspicionTimeout: TimeSpan.Zero);
        Assert.Equal(MemberLivenessState.Dead, host.GetNodeLiveness("node-b"));
    }
}
