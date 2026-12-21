using Kommander.Data;
using Kommander.Gossip;
using Kommander.Scheduling;
using Kommander.System;
using Kommander.Time;
using Kommander.WAL.Data;
using Microsoft.Extensions.Logging.Abstractions;

namespace Kommander.Tests.Scheduling;

/// <summary>
/// A proposal that is short of quorum follows the voters of the partition when they change.
///
/// <para>A proposal is registered with the voters of that moment. When the others left the replica set
/// before they acknowledged it, the old majority was out of reach for the rest of the term: no retry
/// goes to a peer that left, and no ack comes from it. A leader that became the only voter kept
/// committing later proposals, applied none of them, and could not confirm its leadership. The
/// membership fence then refused each replica change, so the replicas never came back.</para>
///
/// <para>Each test drives the state machine by hand: the proposals, the write-ahead log completions,
/// the acks, the voter set, and the leader tick that aligns the proposals with it.</para>
/// </summary>
public class TestProposalVoterChange
{
    private const string LeaderEndpoint = "leader:9000";
    private const string VoterA = "voter-a:9001";
    private const string VoterB = "voter-b:9002";
    private const string VoterC = "voter-c:9003";
    private const string VoterD = "voter-d:9004";
    private const string VoterE = "voter-e:9005";

    // ── the voters leave ──────────────────────────────────────────────────────

    /// <summary>
    /// The leader becomes the only voter while a proposal waits for acks. Its own durable copy is a
    /// majority of the current voters, so the next tick commits the entry and releases the caller.
    /// </summary>
    [Theory]
    [InlineData(true, true)]
    [InlineData(true, false)]
    [InlineData(false, true)]
    [InlineData(false, false)]
    public async Task AllOtherVotersLeave_TickCommitsThePendingProposal(bool singleFsyncCommit, bool fanOutBeforeLocalWrite)
    {
        Leader leader = new(singleFsyncCommit, fanOutBeforeLocalWrite, VoterA, VoterB);
        Proposal pending = await leader.ProposeAsync();

        await leader.TickAsync();
        Assert.Equal(RaftLogType.Proposed, pending.Entry.Type);
        Assert.False(pending.Waiter.IsCompleted);

        leader.Host.SetVoters();
        await leader.TickAsync();

        Assert.Equal(RaftLogType.Committed, pending.Entry.Type);
        Assert.Equal((RaftProposalTicketState.Committed, pending.Entry.Id), pending.Outcome);
        Assert.Equal([pending.Entry.Id], leader.Host.Applied);
    }

    [Fact]
    public async Task OnlyOtherVoterLeaves_TickCommitsThePendingProposal()
    {
        Leader leader = new(VoterA);
        Proposal pending = await leader.ProposeAsync();

        leader.Host.SetVoters();
        await leader.TickAsync();

        Assert.Equal(RaftLogType.Committed, pending.Entry.Type);
        Assert.Equal([pending.Entry.Id], leader.Host.Applied);
    }

    /// <summary>
    /// The state that blocked a partition for good: a later proposal commits above the pending one.
    /// The leader applies neither until the pending entry resolves, and a leadership confirmation
    /// waits for the applied frontier. The tick commits the pending entry, both entries are applied in
    /// log order and once each, and the confirmation succeeds.
    /// </summary>
    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task LaterProposalCommittedAboveThePendingOne_BothApplyInOrder_AndLeadershipConfirms(bool singleFsyncCommit)
    {
        Leader leader = new(singleFsyncCommit, fanOutBeforeLocalWrite: true, VoterA, VoterB);
        Proposal pending = await leader.ProposeAsync();

        leader.Host.SetVoters();

        Proposal later = await leader.ProposeAsync();
        Assert.Equal(RaftLogType.Committed, later.Entry.Type);
        Assert.Equal(RaftLogType.Proposed, pending.Entry.Type);
        Assert.Empty(leader.Host.Applied);

        await leader.Machine.ConfirmLeadershipAsync(replyCorrelationId: 900);
        Assert.DoesNotContain(leader.Replies.Completed, reply => reply.Id == 900);

        await leader.TickAsync();

        Assert.Equal(RaftLogType.Committed, pending.Entry.Type);
        Assert.Equal([pending.Entry.Id, later.Entry.Id], leader.Host.Applied);
        Assert.Contains(leader.Replies.Completed, reply => reply.Id == 900 && reply.Response.Status == RaftOperationStatus.Success);

        // Nothing is left to resolve, so further ticks deliver nothing again.
        await leader.TickAsync();
        Assert.Equal([pending.Entry.Id, later.Entry.Id], leader.Host.Applied);
    }

    [Fact]
    public async Task SeveralPendingProposals_CommitInRegistrationOrder()
    {
        Leader leader = new(VoterA, VoterB);
        Proposal first = await leader.ProposeAsync();
        Proposal second = await leader.ProposeAsync();
        Proposal third = await leader.ProposeAsync();

        leader.Host.SetVoters();
        await leader.TickAsync();

        long[] ids = [first.Entry.Id, second.Entry.Id, third.Entry.Id];
        Assert.Equal(ids, leader.Wal.CommitOrder);
        Assert.Equal(ids, leader.Host.Applied);
    }

    /// <summary>
    /// Two voters stay. The copy of the leader alone is no majority of them, so the tick must leave
    /// the proposal pending until the voter that stayed acknowledges it.
    /// </summary>
    [Fact]
    public async Task OneOfTwoOtherVotersLeaves_ProposalStillNeedsTheAckOfTheOneThatStays()
    {
        Leader leader = new(VoterA, VoterB);
        Proposal pending = await leader.ProposeAsync();

        leader.Host.SetVoters(VoterA);
        await leader.TickAsync();
        Assert.Equal(RaftLogType.Proposed, pending.Entry.Type);

        await leader.AckAsync(VoterA, pending);
        Assert.Equal(RaftLogType.Committed, pending.Entry.Type);
    }

    /// <summary>
    /// A voter becomes a removing replica: it is still a peer and it can still send an ack, but it no
    /// longer counts. Its ack must not complete the proposal.
    /// </summary>
    [Fact]
    public async Task AckOfAVoterThatNoLongerCounts_DoesNotCompleteTheProposal()
    {
        Leader leader = new(VoterA, VoterB);
        Proposal pending = await leader.ProposeAsync();

        leader.Host.SetVoters([VoterA], nonVotingPeers: [VoterB]);
        await leader.TickAsync();

        await leader.AckAsync(VoterB, pending);
        await leader.TickAsync();
        Assert.Equal(RaftLogType.Proposed, pending.Entry.Type);

        await leader.AckAsync(VoterA, pending);
        Assert.Equal(RaftLogType.Committed, pending.Entry.Type);
    }

    /// <summary>
    /// An ack that was counted before its voter left must leave with it. Of the five voters after the
    /// replacement, the leader and A hold the entry; the copy of B does not count.
    /// </summary>
    [Fact]
    public async Task VoterThatAcknowledgedIsReplaced_ItsAckIsDropped()
    {
        Leader leader = new(VoterA, VoterB, VoterC, VoterD);
        Proposal pending = await leader.ProposeAsync();
        await leader.AckAsync(VoterB, pending);

        leader.Host.SetVoters(VoterA, VoterC, VoterD, VoterE);
        await leader.TickAsync();

        await leader.AckAsync(VoterA, pending);
        Assert.Equal(RaftLogType.Proposed, pending.Entry.Type);

        await leader.AckAsync(VoterE, pending);
        Assert.Equal(RaftLogType.Committed, pending.Entry.Type);
    }

    // ── a voter joins ─────────────────────────────────────────────────────────

    /// <summary>
    /// A new voter raises the majority of a pending proposal, and the retry of the same tick sends it
    /// the entries with the original ticket, so its ack counts.
    /// </summary>
    [Fact]
    public async Task VoterJoins_MajorityGrows_AndTheRetryReachesTheNewVoter()
    {
        Leader leader = new(VoterA, VoterB);
        Proposal pending = await leader.ProposeAsync();
        leader.Host.Sent.Clear();

        leader.Host.SetVoters(VoterA, VoterB, VoterC);
        await leader.TickAsync();
        Assert.Contains(leader.Host.Sent, sent => sent.Endpoint == VoterC && sent.Ticket == pending.Ticket);

        // Two of four voters.
        await leader.AckAsync(VoterA, pending);
        Assert.Equal(RaftLogType.Proposed, pending.Entry.Type);

        await leader.AckAsync(VoterC, pending);
        Assert.Equal(RaftLogType.Committed, pending.Entry.Type);
    }

    // ── what the tick must not do ─────────────────────────────────────────────

    /// <summary>
    /// The followers received the batch before the leader's own write was durable. A leader without a
    /// durable copy has no quorum, also as the only voter. The completion of its write commits.
    /// </summary>
    [Fact]
    public async Task LocalWriteNotDurable_TickDoesNotCommit_AndTheWriteCompletionDoes()
    {
        Leader leader = new(VoterA, VoterB);
        Proposal pending = leader.ProposeWithoutCompletingTheWrite();

        leader.Host.SetVoters();
        await leader.TickAsync(completeWrites: false);
        Assert.Equal(RaftLogType.Proposed, pending.Entry.Type);
        Assert.Empty(leader.Host.Applied);

        await leader.CompleteWritesAsync();
        Assert.Equal(RaftLogType.Committed, pending.Entry.Type);
        Assert.Equal([pending.Entry.Id], leader.Host.Applied);
    }

    /// <summary>
    /// A manual proposal takes only its first step on the tick: the propose phase succeeds for the
    /// caller, and the entry stays uncommitted until the caller decides.
    /// </summary>
    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task ManualProposal_TickReleasesTheProposePhase_AndTheCallerDecides(bool commit)
    {
        Leader leader = new(VoterA, VoterB);
        Proposal pending = await leader.ProposeAsync(autoCommit: false);

        leader.Host.SetVoters();
        await leader.TickAsync();

        Assert.Equal((RaftProposalTicketState.Committed, pending.Entry.Id), pending.Outcome);
        Assert.Equal(RaftLogType.Proposed, pending.Entry.Type);
        Assert.Empty(leader.Host.Applied);

        if (commit)
            await leader.Machine.CommitLogsAsync(pending.Ticket, replyCorrelationId: 901);
        else
            await leader.Machine.RollbackLogsAsync(pending.Ticket, replyCorrelationId: 901);
        await leader.CompleteWritesAsync();

        Assert.Contains(leader.Replies.Completed, reply => reply.Id == 901 && reply.Response.Status == RaftOperationStatus.Success);
        Assert.Equal(commit ? RaftLogType.Committed : RaftLogType.RolledBack, pending.Entry.Type);
        Assert.Equal(commit ? [pending.Entry.Id] : [], leader.Host.Applied);
    }

    /// <summary>
    /// The checkpoint gate scans the unresolved proposals between the change of the voters and the
    /// tick. The scan must not lose the proposal: the tick still commits it, and the checkpoint is
    /// accepted after that.
    /// </summary>
    [Fact]
    public async Task CheckpointRefusedBeforeTheTick_ProposalStillCommits_AndTheCheckpointIsAcceptedAfter()
    {
        Leader leader = new(VoterA, VoterB);
        Proposal pending = await leader.ProposeAsync();
        leader.Host.SetVoters();

        await leader.Machine.ReplicateCheckpointAsync(replyCorrelationId: 902);
        Assert.Contains(leader.Replies.Completed, reply => reply.Id == 902 && reply.Response.Status == RaftOperationStatus.ActiveProposal);

        await leader.TickAsync();
        Assert.Equal(RaftLogType.Committed, pending.Entry.Type);

        await leader.Machine.ReplicateCheckpointAsync(replyCorrelationId: 903);
        Assert.DoesNotContain(leader.Replies.Completed, reply => reply.Id == 903 && reply.Response.Status == RaftOperationStatus.ActiveProposal);
    }

    /// <summary>
    /// A peer can be absent from the peer list for a time while the committed voters still name it.
    /// It must stay expected: without it, the leader alone would pass for a majority.
    /// </summary>
    [Fact]
    public async Task VotersMissingFromThePeerList_StayExpected()
    {
        Leader leader = new(VoterA, VoterB);
        Proposal pending = await leader.ProposeAsync();

        leader.Host.HidePeers();
        await leader.TickAsync();
        Assert.Equal(RaftLogType.Proposed, pending.Entry.Type);

        await leader.AckAsync(VoterA, pending);
        Assert.Equal(RaftLogType.Committed, pending.Entry.Type);
    }

    [Fact]
    public async Task UnchangedVoters_TickOnlyRetriesThePendingVoters()
    {
        Leader leader = new(VoterA, VoterB, VoterC, VoterD);
        Proposal pending = await leader.ProposeAsync();
        await leader.AckAsync(VoterA, pending);
        leader.Host.Sent.Clear();

        await leader.TickAsync();

        Assert.Equal(RaftLogType.Proposed, pending.Entry.Type);
        Assert.Equal(
            [VoterB, VoterC, VoterD],
            leader.Host.Sent.Where(sent => sent.Ticket == pending.Ticket).Select(sent => sent.Endpoint).Order());

        // The ack of A is still counted: one more completes three of five.
        await leader.AckAsync(VoterB, pending);
        Assert.Equal(RaftLogType.Committed, pending.Entry.Type);
    }

    /// <summary>
    /// The commit of the first proposal finds a hole in the log and steps the leader down, which fails
    /// and clears the proposals behind it. The tick must stop there: a node that no longer leads
    /// commits nothing.
    /// </summary>
    [Fact]
    public async Task CommitStepsTheLeaderDown_TheTickCommitsNoFurtherProposal()
    {
        Leader leader = new(VoterA, VoterB, VoterC, VoterD);
        leader.Host.Configuration.LeadershipBarrierTimeout = TimeSpan.FromMilliseconds(20);

        Proposal applied = await leader.ProposeAsync();
        await leader.AckAsync(VoterA, applied);
        await leader.AckAsync(VoterB, applied);
        Assert.Equal([applied.Entry.Id], leader.Host.Applied);

        leader.Wal.SkipIds(1);
        Proposal aboveTheHole = await leader.ProposeAsync();
        Proposal behind = await leader.ProposeAsync();
        await leader.AckAsync(VoterA, aboveTheHole);
        await leader.AckAsync(VoterA, behind);

        leader.Host.SetVoters(VoterA);
        await leader.TickAsync(completeWrites: false);

        Assert.Equal(RaftNodeState.Follower, leader.Machine.NodeState);
        Assert.Equal(RaftLogType.Proposed, behind.Entry.Type);
        Assert.Equal((RaftProposalTicketState.NotFound, -1L), behind.Outcome);
        Assert.Equal([applied.Entry.Id], leader.Host.Applied);
    }

    // ── the quorum record ─────────────────────────────────────────────────────

    /// <summary>
    /// A voter that acknowledged, left and came back starts again without the entry, so its old ack
    /// must not count. A repeated call with the same voters reports no change.
    /// </summary>
    [Fact]
    public void AlignVoters_VoterThatLeftAndCameBack_OwesItsAckAgain()
    {
        VoterHost host = new();
        host.SetVoters(VoterA, VoterB, VoterC, VoterD);
        RaftProposalQuorum quorum = BuildQuorum(VoterA, VoterB, VoterC, VoterD);
        quorum.MarkNodeCompleted(VoterA);

        host.SetVoters(VoterB, VoterC, VoterD);
        Assert.True(quorum.AlignVoters(host, out List<string>? removed, out List<string>? added));
        Assert.Equal([VoterA], removed);
        Assert.Null(added);

        host.SetVoters(VoterA, VoterB, VoterC, VoterD);
        Assert.True(quorum.AlignVoters(host, out removed, out added));
        Assert.Null(removed);
        Assert.Equal([VoterA], added);
        Assert.Equal([LeaderEndpoint], quorum.CompletedEndpoints());

        Assert.False(quorum.AlignVoters(host, out removed, out added));
        Assert.Null(removed);
        Assert.Null(added);

        quorum.MarkNodeCompleted(VoterB);
        Assert.False(quorum.HasQuorum());
        quorum.MarkNodeCompleted(VoterA);
        Assert.True(quorum.HasQuorum());
    }

    /// <summary>A proposal that reached its quorum is decided, and a later change of the voters does not touch it.</summary>
    [Fact]
    public void AlignVoters_ProposalWithItsQuorum_IsNotChanged()
    {
        VoterHost host = new();
        host.SetVoters(VoterC, VoterD);
        RaftProposalQuorum quorum = BuildQuorum(VoterA, VoterB);
        quorum.MarkNodeCompleted(VoterA);
        Assert.True(quorum.HasQuorum());

        Assert.False(quorum.AlignVoters(host, out _, out _));
        Assert.Equal([LeaderEndpoint, VoterA], quorum.CompletedEndpoints().Order());
    }

    /// <summary>The leader counts itself at registration, so it stays expected also when it is no voter.</summary>
    [Fact]
    public void AlignVoters_LocalEndpointIsNoVoter_StaysExpected()
    {
        VoterHost host = new() { LocalIsVoter = false };
        host.SetVoters(VoterA);
        RaftProposalQuorum quorum = BuildQuorum(VoterA, VoterB);

        Assert.True(quorum.AlignVoters(host, out List<string>? removed, out _));
        Assert.Equal([VoterB], removed);
        Assert.False(quorum.HasQuorum());

        quorum.MarkNodeCompleted(VoterA);
        Assert.True(quorum.HasQuorum());
    }

    /// <summary>The removed acks leave the count, so a pooled instance starts its next proposal from zero.</summary>
    [Fact]
    public void AlignVoters_ThenReuseFromThePool_StartsWithNoCompletions()
    {
        VoterHost host = new();
        host.SetVoters(VoterC, VoterD);
        RaftProposalQuorum quorum = BuildQuorum(VoterA, VoterB, VoterC, VoterD);
        quorum.MarkNodeCompleted(VoterA);
        Assert.True(quorum.AlignVoters(host, out _, out _));

        quorum.Clear();
        quorum.Reset([new RaftLog { Id = 2, Term = 1 }], autoCommit: true, HLCTimestamp.Zero);
        quorum.AddExpectedNodeCompletion(VoterA);
        quorum.AddExpectedNodeCompletion(VoterB);
        quorum.AddExpectedNodeCompletion(VoterC);

        quorum.MarkNodeCompleted(VoterA);
        Assert.False(quorum.HasQuorum());
        quorum.MarkNodeCompleted(VoterB);
        Assert.True(quorum.HasQuorum());
    }

    /// <summary>A proposal of the leader, with its own copy durable and the given voters pending.</summary>
    private static RaftProposalQuorum BuildQuorum(params string[] voters)
    {
        RaftProposalQuorum quorum = new([new RaftLog { Id = 1, Term = 1 }], autoCommit: true, HLCTimestamp.Zero);
        quorum.AddExpectedNodeCompletion(LeaderEndpoint);
        quorum.MarkNodeCompleted(LeaderEndpoint);

        foreach (string voter in voters)
            quorum.AddExpectedNodeCompletion(voter);

        return quorum;
    }

    // ── harness ───────────────────────────────────────────────────────────────

    private sealed record Proposal(RaftLog Entry, HLCTimestamp Ticket, Task<(RaftProposalTicketState, long)> Waiter)
    {
        /// <summary>The answer the caller already has. A caller that still waits fails the test at once.</summary>
        public (RaftProposalTicketState, long) Outcome
        {
            get
            {
                Assert.True(Waiter.IsCompletedSuccessfully, "The caller of the proposal still waits.");
                return Waiter.Result;
            }
        }
    }

    /// <summary>A published leader in term 1 whose writes, acks and ticks the test drives.</summary>
    private sealed class Leader
    {
        private ulong nextCorrelationId = 1;

        public Leader(params string[] voters) : this(singleFsyncCommit: true, fanOutBeforeLocalWrite: true, voters)
        {
        }

        public Leader(bool singleFsyncCommit, bool fanOutBeforeLocalWrite, params string[] voters)
        {
            Host.Configuration.WalSingleFsyncCommit = singleFsyncCommit;
            Host.Configuration.FanOutBeforeLocalWrite = fanOutBeforeLocalWrite;
            Host.SetVoters(voters);

            Machine = new(Host, Wal, Replies, NullLogger<IRaft>.Instance);
            Machine.SetPostToExecutor(_ => { });
            Machine.SetLeaderForTesting(term: 1);
            Machine.SetLastAppliedIndexForTesting(0);
        }

        public VoterHost Host { get; } = new();
        public ManualWal Wal { get; } = new();
        public ReplySink Replies { get; } = new();
        public RaftPartitionStateMachine Machine { get; }

        /// <summary>Proposes one entry and completes the leader's own write of it.</summary>
        public async Task<Proposal> ProposeAsync(bool autoCommit = true)
        {
            RaftLog entry = new() { LogType = "t", LogData = [1] };
            ulong correlationId = nextCorrelationId++;

            (RaftOperationStatus status, _) = Machine.ReplicateLogs([entry], autoCommit, correlationId);
            Assert.Equal(RaftOperationStatus.Pending, status);
            await CompleteWritesAsync();

            RaftResponse accepted = Assert.Single(Replies.Completed, reply => reply.Id == correlationId).Response;
            Assert.Equal(RaftOperationStatus.Success, accepted.Status);
            return new(entry, accepted.TicketId, accepted.WaiterTask!);
        }

        /// <summary>Proposes one entry and leaves the leader's own write of it in the queue.</summary>
        public Proposal ProposeWithoutCompletingTheWrite()
        {
            RaftLog entry = new() { LogType = "t", LogData = [1] };
            (RaftOperationStatus status, HLCTimestamp ticket) = Machine.ReplicateLogs([entry], autoCommit: true);
            Assert.Equal(RaftOperationStatus.Pending, status);
            return new(entry, ticket, Machine.GetTicketWaiterTask(ticket)!);
        }

        public async Task AckAsync(string endpoint, Proposal proposal)
        {
            await Machine.CompleteAppendLogsAsync(endpoint, proposal.Ticket, RaftOperationStatus.Success, committedIndex: 0);
            await CompleteWritesAsync();
        }

        public async Task TickAsync(bool completeWrites = true)
        {
            await Machine.CheckPartitionLeadershipAsync();
            if (completeWrites)
                await CompleteWritesAsync();
        }

        /// <summary>Completes the queued writes in order, including those that a completion enqueues.</summary>
        public async Task CompleteWritesAsync()
        {
            while (Wal.TryDequeue(out RaftWalCompletion? completion))
                await Machine.CompleteWalOperationAsync(completion);
        }
    }

    /// <summary>
    /// A write-ahead log that stamps ids and terms, keeps every entry for the reads of the apply path,
    /// and hands out its completions when the test asks for them.
    /// </summary>
    private sealed class ManualWal : IRaftWalFacade
    {
        private readonly SortedDictionary<long, RaftLog> entries = [];
        private readonly Queue<RaftWalCompletion> queued = new();
        private long nextId = 1;
        private long nextOperationId;
        private long commitIndex;

        /// <summary>The ids in the order in which their commit was enqueued.</summary>
        public List<long> CommitOrder { get; } = [];

        /// <summary>Leaves a hole of <paramref name="count"/> ids below the next entry.</summary>
        public void SkipIds(int count) => nextId += count;

        public bool TryDequeue([global::System.Diagnostics.CodeAnalysis.NotNullWhen(true)] out RaftWalCompletion? completion) =>
            queued.TryDequeue(out completion);

        public WALWriteOperation EnqueuePropose(long term, List<RaftLog> logs, HLCTimestamp timestamp, bool autoCommit)
        {
            foreach (RaftLog log in logs)
            {
                log.Id = nextId++;
                log.Term = term;
                entries[log.Id] = log;
            }

            return Enqueue(WALWriteOperationType.LeaderPropose, logs, timestamp, autoCommit, term);
        }

        public WALWriteOperation EnqueueCommit(List<RaftLog> logs)
        {
            foreach (RaftLog log in logs)
            {
                log.Type = log.Type == RaftLogType.ProposedCheckpoint ? RaftLogType.CommittedCheckpoint : RaftLogType.Committed;
                commitIndex = Math.Max(commitIndex, log.Id);
                CommitOrder.Add(log.Id);
            }

            return Enqueue(WALWriteOperationType.LeaderCommit, logs);
        }

        public WALWriteOperation EnqueueRollback(List<RaftLog> logs)
        {
            foreach (RaftLog log in logs)
                log.Type = RaftLogType.RolledBack;

            return Enqueue(WALWriteOperationType.LeaderRollback, logs);
        }

        private WALWriteOperation Enqueue(WALWriteOperationType type, List<RaftLog> logs, HLCTimestamp timestamp = default, bool autoCommit = false, long term = -1)
        {
            long operationId = ++nextOperationId;
            queued.Enqueue(new(PartitionId: 1, operationId, Term: -1, logs[0].Id, logs[^1].Id, type, RaftOperationStatus.Success));
            return new(null!, operationId, type, (1, logs), timestamp, autoCommit: autoCommit, term: term, logIndex: logs[^1].Id);
        }

        public ValueTask<List<RaftLog>> GetRangeAsync(long startLogIndex, int maxEntries) =>
            ValueTask.FromResult(entries.Values.Where(log => log.Id >= startLogIndex && log.Type == RaftLogType.Committed).Take(maxEntries).ToList());

        public ValueTask<List<RaftLog>> GetRangeAllTypesAsync(long startLogIndex, int maxEntries) =>
            ValueTask.FromResult(entries.Values.Where(log => log.Id >= startLogIndex).Take(maxEntries).ToList());

        public ValueTask<IReadOnlyList<RaftLog>> LoadRestoreLogsAsync() => ValueTask.FromResult<IReadOnlyList<RaftLog>>([]);
        public ValueTask CompleteRestoreAsync(IReadOnlyList<RaftLog> logs) => ValueTask.CompletedTask;
        public ValueTask<long> GetMaxLogAsync() => ValueTask.FromResult(nextId - 1);
        public ValueTask<long> TruncateLogsAfterAsync(long afterLogId) => ValueTask.FromResult(afterLogId);
        public ValueTask<long> GetCurrentTermAsync() => ValueTask.FromResult(1L);
        public ValueTask<long> GetAnyTermAtAsync(long logIndex) => ValueTask.FromResult(1L);
        public ValueTask<long> GetLastCheckpointAsync() => ValueTask.FromResult(0L);
        public long GetCommitIndex() => commitIndex;
        public void NotifyCommitted() { }

        public WALWriteOperation? EnqueueProposeOrCommit(List<RaftLog>? logs, HLCTimestamp timestamp = default, string? endpoint = null, long term = -1) =>
            throw new NotSupportedException("These tests drive a leader only.");
    }

    private sealed class ReplySink : IRaftOperationReplySink
    {
        public List<(ulong Id, RaftResponse Response)> Completed { get; } = [];

        public void TryComplete(ulong correlationId, RaftResponse response) => Completed.Add((correlationId, response));
    }

    /// <summary>A partition host whose peers and voters the test changes, as a committed map does.</summary>
    private sealed class VoterHost : IRaftPartitionHost
    {
        private readonly long pinnedTicks = global::System.Diagnostics.Stopwatch.GetTimestamp();
        private HashSet<string> voters = [];

        public List<long> Applied { get; } = [];
        public List<(string Endpoint, HLCTimestamp Ticket)> Sent { get; } = [];
        public IReadOnlyList<RaftNode> Nodes { get; private set; } = [];

        public void SetVoters(params string[] peers) => SetVoters(peers, nonVotingPeers: []);

        public void SetVoters(string[] peers, string[] nonVotingPeers)
        {
            voters = [.. peers];
            Nodes = [.. peers.Concat(nonVotingPeers).Select(peer => new RaftNode(peer))];
        }

        /// <summary>Empties the peer list and leaves the voters as they are.</summary>
        public void HidePeers() => Nodes = [];

        public bool LocalIsVoter { get; init; } = true;

        public bool IsVoter(string endpoint) => endpoint == LeaderEndpoint ? LocalIsVoter : voters.Contains(endpoint);

        public int PartitionId => 1;
        public string Leader { get; set; } = "";
        public string LocalEndpoint => LeaderEndpoint;
        public int LocalNodeId => 1;
        public ClusterMemberRole LocalRole => ClusterMemberRole.Voter;

        public RaftConfiguration Configuration { get; } = new()
        {
            Host = "leader", Port = 9000, InitialPartitions = 1, BackfillThreshold = 10,
            HeartbeatInterval = TimeSpan.Zero, RecentHeartbeat = TimeSpan.Zero,
        };

        public HybridLogicalClock HybridLogicalClock { get; } = new();

        /// <summary>Pinned, so a slow run cannot cross the check-quorum window between two ticks.</summary>
        public long GetMonotonicTimestamp() => pinnedTicks;

        public MemberLivenessState GetNodeLiveness(string endpoint) => MemberLivenessState.Alive;
        public HLCTimestamp GetLastNodeActivity(string endpoint, int partitionId) => HLCTimestamp.Zero;
        public void UpdateLastNodeActivity(string endpoint, int partitionId, HLCTimestamp timestamp) { }

        public void EnqueueResponse(string endpoint, RaftResponderRequest request)
        {
            if (request.AppendLogsRequest is { Logs.Count: > 0 } append)
                Sent.Add((endpoint, append.Time));
        }

        public Task InvokeLeaderChanged(int partitionId, string leader) => Task.CompletedTask;

        public Task<bool> InvokeReplicationReceived(int partitionId, RaftLog log)
        {
            Applied.Add(log.Id);
            return Task.FromResult(true);
        }

        public Task<bool> InvokeSystemReplicationReceived(int partitionId, RaftLog log) => Task.FromResult(true);
        public void InvokeReplicationError(int partitionId, RaftLog log) { }

        public IRaftStateMachineTransfer? StateMachineTransfer => null;
        public IRaftSystemStateTransfer? SystemStateTransfer => null;

        public Task<SnapshotResponse> SendInstallSnapshotAsync(RaftNode node, SnapshotRequest request, CancellationToken cancellationToken) =>
            Task.FromResult(new SnapshotResponse(false));
    }
}
