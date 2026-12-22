using System.Diagnostics;
using Kommander.Consensus;
using Kommander.Data;
using Kommander.Gossip;
using Kommander.Scheduling;
using Kommander.System;
using Kommander.Time;
using Kommander.WAL.Data;
using Microsoft.Extensions.Logging.Abstractions;

namespace Kommander.Tests.Scheduling;

/// <summary>
/// The clock fence at each message handler, on the bare state machine with fakes.
///
/// <para>Two properties matter at every site. The refusal comes before any state changes, so a refused
/// message is a message that never arrived: no clock merge, no term, no leader, no write, no vote. And
/// what a refused message still proves is kept: a node that asks for votes or steps down does not lead, so
/// a quiesced follower must not go on trusting it.</para>
///
/// <para>The second half covers the node that finds its own clock out of line: it gives up what it leads,
/// does not campaign, and is not handed a partition.</para>
/// </summary>
public sealed class TestPeerClockFence
{
    private const int Partition = 1;

    private const long DayMs = 86_400_000;

    private static readonly RaftNode PeerB = new("node-b");

    private static readonly RaftNode PeerC = new("node-c");

    // ── Appends ──────────────────────────────────────────────────────────────────────────

    [Fact]
    public async Task Append_FromAFastLeader_IsRefusedWhole()
    {
        FakePartitionHost host = new();
        FakeWalFacade wal = new();
        RaftPartitionStateMachine sm = await MakeFollowerAsync(host, wal);
        long clockBefore = host.HybridLogicalClock.CurrentL;

        await sm.AppendLogsAsync(PeerB.Endpoint, term: 3, host.Ahead(DayMs), [Entry(1, term: 3)]);

        Assert.Equal(clockBefore, host.HybridLogicalClock.CurrentL);
        Assert.Equal(0, sm.CurrentTerm);
        Assert.Equal("", host.Leader);
        Assert.Equal(0, wal.Writes);
        Assert.Empty(host.Sent);
        Assert.Equal((PeerB.Endpoint, PeerClockFence.Append, DayMs), Assert.Single(host.Refusals));
    }

    [Fact]
    public async Task Append_FromAFastLeader_IsAccepted_WithTheLimitOff()
    {
        FakePartitionHost host = new();
        host.Configuration.MaxClockOffset = TimeSpan.Zero;
        RaftPartitionStateMachine sm = await MakeFollowerAsync(host, new FakeWalFacade());

        await sm.AppendLogsAsync(PeerB.Endpoint, term: 3, host.Ahead(DayMs), logs: null);

        Assert.Equal(host.Physical + DayMs, host.HybridLogicalClock.CurrentL);
        Assert.Equal(PeerB.Endpoint, host.Leader);
        Assert.Empty(host.Refusals);
    }

    /// <summary>The log of this node already held timestamps from the future, so it accepts its peers.</summary>
    [Fact]
    public async Task Append_FromAFastLeader_IsAccepted_WhileTheLimitIsSuspended()
    {
        FakePartitionHost host = new() { IsClockLimitSuspended = true };
        RaftPartitionStateMachine sm = await MakeFollowerAsync(host, new FakeWalFacade());

        await sm.AppendLogsAsync(PeerB.Endpoint, term: 3, host.Ahead(DayMs), logs: null);

        Assert.Equal(PeerB.Endpoint, host.Leader);
        Assert.Empty(host.Refusals);

        host.IsClockLimitSuspended = false;
        await sm.AppendLogsAsync(PeerB.Endpoint, term: 3, host.Ahead(2 * DayMs), logs: null);
        Assert.Single(host.Refusals);
    }

    [Theory]
    [InlineData(15_000, true)]
    [InlineData(15_001, false)]
    public async Task Append_IsJudgedAtTheLimit(long aheadMs, bool accepted)
    {
        FakePartitionHost host = new();
        RaftPartitionStateMachine sm = await MakeFollowerAsync(host, new FakeWalFacade());

        await sm.AppendLogsAsync(PeerB.Endpoint, term: 1, host.Ahead(aheadMs), logs: null);

        Assert.Equal(accepted ? PeerB.Endpoint : "", host.Leader);
        Assert.Equal(accepted ? 0 : 1, host.Refusals.Count);
    }

    /// <summary>
    /// A restore can put the clock of this node far ahead of its wall clock, and that merge has no limit. A
    /// timestamp at or below the local clock cannot move it, so refusing it would protect nothing and would
    /// cut the node off from a healthy leader.
    /// </summary>
    [Fact]
    public async Task Append_AtOrBelowTheLocalClock_IsAccepted_HoweverFarAheadOfTheWallClock()
    {
        FakePartitionHost host = new();
        RaftPartitionStateMachine sm = await MakeFollowerAsync(host, new FakeWalFacade());
        host.HybridLogicalClock.ReceiveEvent(1, host.Ahead(DayMs));

        await sm.AppendLogsAsync(PeerB.Endpoint, term: 1, host.Ahead(DayMs), logs: null);
        Assert.Equal(PeerB.Endpoint, host.Leader);

        await sm.AppendLogsAsync(PeerB.Endpoint, term: 1, host.Ahead(DayMs + 1), logs: null);
        Assert.Single(host.Refusals);
    }

    /// <summary>
    /// A quiesced follower has no election timer. When its leader's clock jumps, the first refused message
    /// is the only sign it gets, so the refusal wakes it, and after an election timeout it campaigns.
    /// </summary>
    [Fact]
    public async Task QuiescedFollower_WhoseLeaderBecameFast_WakesAndCampaigns()
    {
        FakePartitionHost host = new();
        RaftPartitionStateMachine sm = await MakeFollowerAsync(host, new FakeWalFacade());
        await QuiesceUnderAsync(sm, host, PeerB, term: 1);

        await sm.AppendLogsAsync(PeerB.Endpoint, term: 1, host.Ahead(DayMs), logs: null, quiesce: true);
        Assert.False(sm.Quiesced);

        host.AdvancePastElectionTimeout();
        await sm.CheckPartitionLeadershipAsync();
        Assert.Contains(host.SentVoteRequests, request => request is { PreVote: true, NoticeOnly: false, Term: 2 });
    }

    [Fact]
    public async Task AppendAck_FromAFastFollower_MovesNoClockAndNoCursor()
    {
        FakePartitionHost host = new();
        RaftPartitionStateMachine sm = await MakeFollowerAsync(host, new FakeWalFacade());
        sm.SetLeaderForTesting(term: 1);
        long clockBefore = host.HybridLogicalClock.CurrentL;

        await sm.CompleteAppendLogsAsync(PeerB.Endpoint, host.Ahead(DayMs), RaftOperationStatus.Success, 5, 1, 5);

        Assert.Equal(clockBefore, host.HybridLogicalClock.CurrentL);
        Assert.Empty(host.Activity);
        Assert.Equal(PeerClockFence.AppendAck, Assert.Single(host.Refusals).MessageType);

        // The control: the same ack with a right clock is recorded.
        await sm.CompleteAppendLogsAsync(PeerB.Endpoint, host.Ahead(0), RaftOperationStatus.Success, 5, 1, 5);
        Assert.Contains(PeerB.Endpoint, host.Activity);
    }

    // ── Votes ────────────────────────────────────────────────────────────────────────────

    [Theory]
    [InlineData(true, PeerClockFence.PreVote)]
    [InlineData(false, PeerClockFence.Vote)]
    public async Task VoteRequest_FromAFastCandidate_GetsNoVote_AndMovesNoTerm(bool preVote, string messageType)
    {
        FakePartitionHost host = new();
        RaftPartitionStateMachine sm = await MakeFollowerAsync(host, new FakeWalFacade());
        host.AdvancePastElectionTimeout();
        long clockBefore = host.HybridLogicalClock.CurrentL;

        await sm.VoteAsync(PeerB, voteTerm: 4, remoteMaxLogId: 9, host.Ahead(DayMs), preVote, remoteLastLogTerm: 3);

        Assert.Empty(host.SentVotes);
        Assert.Equal(0, sm.CurrentTerm);
        Assert.Equal(clockBefore, host.HybridLogicalClock.CurrentL);
        Assert.Equal(messageType, Assert.Single(host.Refusals).MessageType);

        // The control: the same candidate with a right clock gets it.
        await sm.VoteAsync(PeerB, voteTerm: 4, remoteMaxLogId: 9, host.Ahead(0), preVote, remoteLastLogTerm: 3);
        Assert.Single(host.SentVotes);
    }

    /// <summary>
    /// The leader a quiesced follower trusts restarted with a fast clock and asks for votes. The request is
    /// refused, and it still says that this node leads nothing now.
    /// </summary>
    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task VoteRequest_ThatIsRefused_StillEndsTheTrustInAQuiescedLeader(bool preVote)
    {
        FakePartitionHost host = new();
        RaftPartitionStateMachine sm = await MakeFollowerAsync(host, new FakeWalFacade());
        await QuiesceUnderAsync(sm, host, PeerB, term: 1);

        await sm.VoteAsync(PeerB, voteTerm: 2, remoteMaxLogId: 9, host.Ahead(DayMs), preVote, remoteLastLogTerm: 1);

        Assert.Empty(host.SentVotes);
        await AssertLeavesQuiescenceAndCampaignsAsync(sm, host);
    }

    // ── Notices of a leader that leaves ──────────────────────────────────────────────────

    [Fact]
    public async Task StepDownNotice_FromAFastLeader_StartsNoElectionNow_ButEndsTheTrust()
    {
        FakePartitionHost host = new();
        RaftPartitionStateMachine sm = await MakeFollowerAsync(host, new FakeWalFacade());
        await QuiesceUnderAsync(sm, host, PeerB, term: 1);
        long clockBefore = host.HybridLogicalClock.CurrentL;

        await sm.ReceiveStepDownNoticeAsync(new StepDownNoticeRequest(Partition, 1, host.Ahead(DayMs), PeerB.Endpoint));

        Assert.Equal(clockBefore, host.HybridLogicalClock.CurrentL);
        Assert.Empty(host.SentVoteRequests);
        Assert.Equal(PeerClockFence.StepDown, Assert.Single(host.Refusals).MessageType);
        await AssertLeavesQuiescenceAndCampaignsAsync(sm, host);
    }

    [Fact]
    public async Task Transfer_FromAFastLeader_StartsNoElectionNow_ButEndsTheTrust()
    {
        FakePartitionHost host = new();
        RaftPartitionStateMachine sm = await MakeFollowerAsync(host, new FakeWalFacade());
        await QuiesceUnderAsync(sm, host, PeerB, term: 1);

        await sm.ReceiveTransferLeadershipAsync(
            new TransferLeadershipRequest(Partition, 1, host.Ahead(DayMs), PeerB.Endpoint, host.LocalEndpoint));

        Assert.Empty(host.SentVoteRequests);
        Assert.Equal(PeerClockFence.Transfer, Assert.Single(host.Refusals).MessageType);
        await AssertLeavesQuiescenceAndCampaignsAsync(sm, host);
    }

    // ── Snapshots ────────────────────────────────────────────────────────────────────────

    [Fact]
    public async Task Snapshot_FromAFastLeader_IsRefusedBeforeTheLeaderIsAdopted()
    {
        FakePartitionHost host = new();
        RaftPartitionStateMachine sm = await MakeFollowerAsync(host, new FakeWalFacade());
        long clockBefore = host.HybridLogicalClock.CurrentL;

        RaftResponse response = await sm.InstallSnapshotAsync(new SnapshotInstallRequest
        {
            PartitionId = Partition,
            SnapshotIndex = 10,
            LastIncludedTerm = 1,
            LeaderTerm = 2,
            LeaderEndpoint = PeerB.Endpoint,
            Kind = SnapshotKind.Range,
            Snapshot = new MemoryStream(),
            SenderTime = host.Ahead(DayMs),
        });

        Assert.Equal(RaftOperationStatus.Errored, response.Status);
        Assert.Equal(0, sm.CurrentTerm);
        Assert.Equal("", host.Leader);
        Assert.Equal(clockBefore, host.HybridLogicalClock.CurrentL);
        Assert.Equal(PeerClockFence.Snapshot, Assert.Single(host.Refusals).MessageType);
    }

    // ── The node whose own clock is out of line ──────────────────────────────────────────

    [Fact]
    public async Task OutOfLineLeader_StepsDownOnTheTick_TellsASuccessor_AndDoesNotCampaign()
    {
        FakePartitionHost host = new();
        RaftPartitionStateMachine sm = await MakeFollowerAsync(host, new FakeWalFacade());
        sm.SetLeaderForTesting(term: 1);

        await sm.CheckPartitionLeadershipAsync();
        Assert.Equal(RaftNodeState.Leader, sm.NodeState);

        host.IsClockOutOfLine = true;
        await sm.CheckPartitionLeadershipAsync();

        Assert.Equal(RaftNodeState.Follower, sm.NodeState);
        Assert.Contains(host.Sent, request => request.Type == RaftResponderRequestType.StepDownNotice);

        // Silence for two election timeouts: it tells the voters that it has no leader and opens no round.
        for (int round = 0; round < 2; round++)
        {
            host.AdvancePastElectionTimeout();
            await sm.CheckPartitionLeadershipAsync();
        }

        Assert.NotEmpty(host.SentVoteRequests);
        Assert.All(host.SentVoteRequests, request => Assert.True(request.NoticeOnly));
        Assert.Equal(1, sm.CurrentTerm);

        // The clock is corrected.
        host.IsClockOutOfLine = false;
        host.AdvancePastElectionTimeout();
        await sm.CheckPartitionLeadershipAsync();
        Assert.Contains(host.SentVoteRequests, request => request is { NoticeOnly: false, PreVote: true });
    }

    /// <summary>Without another voter there is nobody to hand the partition to.</summary>
    [Fact]
    public async Task OutOfLineLeader_WithNoOtherVoter_KeepsLeading()
    {
        FakePartitionHost host = new() { Nodes = [] };
        RaftPartitionStateMachine sm = await MakeFollowerAsync(host, new FakeWalFacade());
        sm.SetLeaderForTesting(term: 1);
        host.IsClockOutOfLine = true;

        await sm.CheckPartitionLeadershipAsync();

        Assert.Equal(RaftNodeState.Leader, sm.NodeState);
    }

    [Fact]
    public async Task OutOfLineNode_IgnoresATransferToIt()
    {
        FakePartitionHost host = new();
        RaftPartitionStateMachine sm = await MakeFollowerAsync(host, new FakeWalFacade());
        await sm.AppendLogsAsync(PeerB.Endpoint, term: 1, host.Ahead(0), logs: null);
        host.Sent.Clear();
        host.IsClockOutOfLine = true;

        await sm.ReceiveTransferLeadershipAsync(
            new TransferLeadershipRequest(Partition, 1, host.Ahead(0), PeerB.Endpoint, host.LocalEndpoint));

        Assert.Empty(host.Sent);
        Assert.Equal(PeerB.Endpoint, host.Leader);
    }

    [Fact]
    public async Task Leader_RefusesATransferToANodeItsVotersWouldRefuse_AndKeepsLeading()
    {
        FakePartitionHost host = new();
        RecordingReplySink replies = new();
        RaftPartitionStateMachine sm = await MakeFollowerAsync(host, new FakeWalFacade(), replies);
        sm.SetLeaderForTesting(term: 1);
        host.ForbiddenLeaders.Add(PeerB.Endpoint);

        await sm.TransferLeadershipAsync(PeerB.Endpoint, replyCorrelationId: 7);

        Assert.Equal(RaftOperationStatus.Errored, replies.Responses[7].Status);
        Assert.Equal(RaftNodeState.Leader, sm.NodeState);
        Assert.DoesNotContain(host.Sent, request => request.Type == RaftResponderRequestType.TransferLeadership);
    }

    // ── Helpers ──────────────────────────────────────────────────────────────────────────

    private static RaftLog Entry(long id, long term) =>
        new() { Id = id, Term = term, Type = RaftLogType.Proposed, LogType = "test", LogData = [1] };

    private static async Task<RaftPartitionStateMachine> MakeFollowerAsync(
        FakePartitionHost host,
        FakeWalFacade wal,
        IRaftOperationReplySink? replies = null)
    {
        RaftPartitionStateMachine sm = new(host, wal, replies ?? new RecordingReplySink(), NullLogger<IRaft>.Instance);
        sm.SetPostToExecutor(_ => { });
        await sm.CompleteRestoreAsync(await sm.StartRestoreAsync());
        host.Sent.Clear();
        return sm;
    }

    private static async Task QuiesceUnderAsync(RaftPartitionStateMachine sm, FakePartitionHost host, RaftNode leader, long term)
    {
        await sm.AppendLogsAsync(leader.Endpoint, term, host.Ahead(0), logs: null, quiesce: true);

        Assert.True(sm.Quiesced);
        Assert.Equal(leader.Endpoint, host.Leader);
        host.Sent.Clear();
    }

    /// <summary>
    /// One tick may end the quiescence and the next one judges the election timeout, so both run.
    /// </summary>
    private static async Task AssertLeavesQuiescenceAndCampaignsAsync(RaftPartitionStateMachine sm, FakePartitionHost host)
    {
        for (int tick = 0; tick < 3 && host.SentVoteRequests.Count == 0; tick++)
        {
            host.AdvancePastElectionTimeout();
            await sm.CheckPartitionLeadershipAsync();
        }

        Assert.False(sm.Quiesced);
        Assert.Contains(host.SentVoteRequests, request => request is { PreVote: true, NoticeOnly: false, Term: 2 });
    }

    // ── Fakes ────────────────────────────────────────────────────────────────────────────

    private sealed class FakePartitionHost : IRaftPartitionHost
    {
        public FakePartitionHost() => HybridLogicalClock = new HybridLogicalClock(() => Physical);

        /// <summary>The wall clock of this node. It stands still unless a test moves it.</summary>
        public long Physical { get; set; } = 1_767_225_600_000;

        public HybridLogicalClock HybridLogicalClock { get; }

        /// <summary>A timestamp of a peer that is <paramref name="milliseconds"/> ahead of this wall clock.</summary>
        public HLCTimestamp Ahead(long milliseconds) => new(2, Physical + milliseconds, 0);

        public List<(string Endpoint, string MessageType, long LeadMs)> Refusals { get; } = [];

        public void NoteClockRefusal(string endpoint, string messageType, long leadMs) =>
            Refusals.Add((endpoint, messageType, leadMs));

        public bool IsClockOutOfLine { get; set; }

        public bool IsClockLimitSuspended { get; set; }

        public HashSet<string> ForbiddenLeaders { get; } = [];

        public bool PeerClockForbidsLeading(string endpoint) => ForbiddenLeaders.Contains(endpoint);

        public int PartitionId => Partition;
        public string Leader { get; set; } = "";
        public string LocalEndpoint => "node-a";
        public int LocalNodeId => 1;
        public ClusterMemberRole LocalRole => ClusterMemberRole.Voter;
        public bool IsVoter(string endpoint) => true;

        public RaftConfiguration Configuration { get; } = new()
        {
            Host = "localhost",
            Port = 8001,
            InitialPartitions = 1,
            EnableQuiescence = true,
            EnableCheckQuorum = false,
            StartElectionTimeout = 500,
            EndElectionTimeout = 1000,
            MaxClockOffset = TimeSpan.FromSeconds(15),
        };

        /// <summary>Pinned and advanced by hand, so no test waits on the wall clock.</summary>
        public long MonotonicTicks { get; set; } = Stopwatch.GetTimestamp();

        public long GetMonotonicTimestamp() => MonotonicTicks;

        /// <summary>Moves both clocks past the widest election timeout the configuration can draw.</summary>
        public void AdvancePastElectionTimeout()
        {
            int milliseconds = Configuration.EndElectionTimeout + 100;
            MonotonicTicks += Stopwatch.Frequency * milliseconds / 1000;
            Physical += milliseconds;
        }

        public IReadOnlyList<RaftNode> Nodes { get; set; } = [PeerB, PeerC];

        public List<RaftResponderRequest> Sent { get; } = [];

        public List<RequestVotesRequest> SentVoteRequests =>
            Sent.Where(r => r.RequestVotesRequest is not null).Select(r => r.RequestVotesRequest!).ToList();

        public List<VoteRequest> SentVotes =>
            Sent.Where(r => r.Type == RaftResponderRequestType.Vote).Select(r => r.VoteRequest!).ToList();

        /// <summary>Peers whose activity the state machine recorded.</summary>
        public List<string> Activity { get; } = [];

        public MemberLivenessState GetNodeLiveness(string endpoint) => MemberLivenessState.Alive;
        public HLCTimestamp GetLastNodeActivity(string endpoint, int partitionId) => HLCTimestamp.Zero;
        public void UpdateLastNodeActivity(string endpoint, int partitionId, HLCTimestamp timestamp) => Activity.Add(endpoint);
        public void EnqueueResponse(string endpoint, RaftResponderRequest request) => Sent.Add(request);

        public Task InvokeLeaderChanged(int partitionId, string leader) => Task.CompletedTask;
        public Task<bool> InvokeReplicationReceived(int partitionId, RaftLog log) => Task.FromResult(true);
        public Task<bool> InvokeSystemReplicationReceived(int partitionId, RaftLog log) => Task.FromResult(true);
        public void InvokeReplicationError(int partitionId, RaftLog log) { }

        public IRaftStateMachineTransfer? StateMachineTransfer => null;
        public IRaftSystemStateTransfer? SystemStateTransfer => null;

        public Task<SnapshotResponse> SendInstallSnapshotAsync(RaftNode node, SnapshotRequest request, CancellationToken cancellationToken)
            => Task.FromResult(new SnapshotResponse(false));
    }

    private sealed class FakeWalFacade : IRaftWalFacade
    {
        /// <summary>Follower writes the state machine asked for.</summary>
        public int Writes { get; private set; }

        public ValueTask<IReadOnlyList<RaftLog>> LoadRestoreLogsAsync() => ValueTask.FromResult<IReadOnlyList<RaftLog>>([]);
        public ValueTask CompleteRestoreAsync(IReadOnlyList<RaftLog> logs) => ValueTask.CompletedTask;
        public ValueTask<long> GetMaxLogAsync() => ValueTask.FromResult(0L);
        public ValueTask<long> TruncateLogsAfterAsync(long afterLogId) => ValueTask.FromResult(afterLogId);
        public ValueTask<long> GetCurrentTermAsync() => ValueTask.FromResult(0L);
        public ValueTask<List<RaftLog>> GetRangeAsync(long startLogIndex, int maxEntries) => ValueTask.FromResult(new List<RaftLog>());
        public ValueTask<long> GetAnyTermAtAsync(long logIndex) => ValueTask.FromResult(-1L);
        public ValueTask<long> GetLastCheckpointAsync() => ValueTask.FromResult(-1L);
        public long GetCommitIndex() => 0;

        public WALWriteOperation EnqueuePropose(long term, List<RaftLog> logs, HLCTimestamp timestamp, bool autoCommit) =>
            new(null!, 1, WALWriteOperationType.LeaderPropose, (Partition, logs), timestamp, autoCommit: autoCommit, term: term);

        public WALWriteOperation EnqueueCommit(List<RaftLog> logs) =>
            new(null!, 2, WALWriteOperationType.LeaderCommit, (Partition, logs));

        public WALWriteOperation EnqueueRollback(List<RaftLog> logs) =>
            new(null!, 3, WALWriteOperationType.LeaderRollback, (Partition, logs));

        public WALWriteOperation? EnqueueProposeOrCommit(List<RaftLog>? logs, HLCTimestamp timestamp = default, string? endpoint = null, long term = -1)
        {
            if (logs is null)
                return null;

            Writes++;
            return EnqueuePropose(term, logs, timestamp, autoCommit: false);
        }

        public void NotifyCommitted() { }
    }

    private sealed class RecordingReplySink : IRaftOperationReplySink
    {
        public Dictionary<ulong, RaftResponse> Responses { get; } = [];

        public void TryComplete(ulong correlationId, RaftResponse response) => Responses[correlationId] = response;
    }
}
