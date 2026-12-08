
using System.Collections.Concurrent;
using System.Diagnostics;
using Kommander;
using Kommander.Communication.Memory;
using Kommander.Data;
using Kommander.Discovery;
using Kommander.Gossip;
using Kommander.Scheduling;
using Kommander.System;
using Kommander.Time;
using Kommander.WAL;
using Kommander.WAL.Data;
using Kommander.WAL.IO;
using Microsoft.Extensions.Logging.Abstractions;

namespace Kommander.Tests.Scheduling;

/// <summary>
/// The product side of the held-apply resume: a replica that asked to be re-seeded holds its
/// consumer applies, and the tick releases that hold when the replica comes to lead the partition.
///
/// <para>Between the promotion and that tick the replica is a leader with its applies held. With
/// <see cref="RaftConfiguration.WalSingleFsyncCommit"/> on, a write that it accepts in that span
/// commits at quorum, before the entry's commit marker is written. The tick's resume then ran its
/// drain against a log that did not show the entry as committed yet, delivered nothing, and nothing
/// delivered the entry afterwards: the marker's completion starts no drain on a leader. The leader
/// served with its applied position below its commit frontier until the next write.</para>
///
/// <para>Driven at the state machine with the real WAL layer (<see cref="RaftWriteAhead"/> and the
/// real schedulers), like <c>TestPromotionBarrierRealWal</c>. The test routes the WAL completions
/// itself, so "the tick runs before the marker's completion is routed" is an order the test sets
/// and not a race it has to win.</para>
/// </summary>
public class TestReseedHoldOnPromotedLeader
{
    private const string Local = "node-a";

    private const string OldLeader = "node-b";

    /// <summary>
    /// A host whose leader and peer list the test changes: one peer that leads while the replica
    /// asks for its re-seed, then no peer at all, so that the replica is promoted as the sole voter.
    /// Records each consumer apply.
    /// </summary>
    private sealed class RecordingHost : IRaftPartitionHost
    {
        public RaftConfiguration Config { get; } = new()
        {
            Host = "localhost",
            Port = 8024,
            InitialPartitions = 1,
            StartElectionTimeout = 50,
            EndElectionTimeout = 100,
            WalSingleFsyncCommit = true,
        };

        public int PartitionId => 1;
        public string Leader { get; set; } = "";
        public string LocalEndpoint => Local;
        public int LocalNodeId => 1;
        public ClusterMemberRole LocalRole => ClusterMemberRole.Voter;
        public bool IsVoter(string endpoint) => true;
        public RaftConfiguration Configuration => Config;
        public HybridLogicalClock HybridLogicalClock { get; } = new();

        public List<RaftNode> Peers { get; } = [];
        public IReadOnlyList<RaftNode> Nodes => Peers;

        public List<string> EventLog { get; } = [];

        public MemberLivenessState GetNodeLiveness(string endpoint) => MemberLivenessState.Alive;
        public HLCTimestamp GetLastNodeActivity(string ep, int p) => HLCTimestamp.Zero;
        public void UpdateLastNodeActivity(string ep, int p, HLCTimestamp t) { }
        public void EnqueueResponse(string ep, RaftResponderRequest req) { }

        public Task InvokeLeaderChanged(int p, string leader) => Task.CompletedTask;

        public Task<bool> InvokeReplicationReceived(int p, RaftLog log)
        {
            EventLog.Add($"Applied:{log.Id}");
            return Task.FromResult(true);
        }

        public Task<bool> InvokeSystemReplicationReceived(int p, RaftLog log)
        {
            EventLog.Add($"SystemApplied:{log.Id}");
            return Task.FromResult(true);
        }

        public void InvokeReplicationError(int p, RaftLog log)
        {
            EventLog.Add($"ApplyError:{log.Id}");
        }

        public IRaftStateMachineTransfer? StateMachineTransfer => null;
        public IRaftSystemStateTransfer? SystemStateTransfer => null;
        public Task<SnapshotResponse> SendInstallSnapshotAsync(RaftNode n, SnapshotRequest r, CancellationToken ct)
            => Task.FromResult(new SnapshotResponse(false));
    }

    private sealed class CapturingReplySink : IRaftOperationReplySink
    {
        public void TryComplete(ulong correlationId, RaftResponse response) { }
    }

    /// <summary>
    /// Routes queued WAL completions to the state machine until <paramref name="done"/> holds.
    /// A completion that <paramref name="holdBack"/> selects is not routed: it goes to
    /// <paramref name="heldBack"/>, in arrival order, for the test to route later.
    /// </summary>
    private static async Task PumpUntilAsync(
        RaftPartitionStateMachine sm,
        ConcurrentQueue<RaftWalCompletion> completions,
        Func<bool> done,
        Func<RaftWalCompletion, bool> holdBack,
        List<RaftWalCompletion> heldBack,
        string what)
    {
        TimeSpan budget = TestTimeouts.Scale(TimeSpan.FromSeconds(10));
        long started = Stopwatch.GetTimestamp();

        while (!done())
        {
            if (Stopwatch.GetElapsedTime(started) > budget)
                Assert.Fail($"Timed out while waiting for: {what}");

            if (!completions.TryDequeue(out RaftWalCompletion? completion))
            {
                await Task.Delay(5, TestContext.Current.CancellationToken);
                continue;
            }

            if (holdBack(completion))
                heldBack.Add(completion);
            else
                await sm.CompleteWalOperationAsync(completion);
        }
    }

    /// <summary>
    /// A replica with a pending re-seed request is promoted, commits one write at quorum, and only
    /// then gets the tick that abandons the request. The tick's resume must deliver the entry, with
    /// the entry's commit marker completion still not routed, and that completion must not deliver
    /// it a second time.
    /// </summary>
    [Fact]
    public async Task ALeaderWithAPendingReseedRequest_DeliversAWriteCommittedBeforeTheTickReleasesTheHold()
    {
        const int partitionId = 1;

        RaftConfiguration config = new()
        {
            Host = "localhost",
            Port = 9024,
            InitialPartitions = 0,
        };

        InMemoryWAL wal = new(NullLogger<IRaft>.Instance);

        RaftManager manager = new(
            config,
            new StaticDiscovery([]),
            wal,
            new InMemoryCommunication(),
            new HybridLogicalClock(),
            NullLogger<IRaft>.Instance);

        ((FairReadScheduler)manager.ReadScheduler).Start();
        ((FairWalScheduler)manager.WalScheduler).Start();

        RaftPartition partition = new(
            manager,
            wal,
            partitionId,
            startRange: 0,
            endRange: 0,
            NullLogger<IRaft>.Instance);

        // Completions are queued and routed from the test thread, so the state machine keeps its
        // production single-caller discipline and the test owns the order.
        ConcurrentQueue<RaftWalCompletion> completions = new();
        RaftWriteAhead writeAhead = new(manager, completions.Enqueue, partition, wal);

        RecordingHost host = new();
        RaftPartitionStateMachine sm = new(host, new RaftWalFacadeAdapter(writeAhead), new CapturingReplySink(), NullLogger<IRaft>.Instance);

        List<RaftWalCompletion> heldBack = [];

        try
        {
            // The restore that each node runs at start, on an empty log. It seeds the applied
            // position the way production does. A state machine that was never restored keeps the
            // position below the first log id, and the resume drain then reads the log on a path
            // that a running node does not take.
            await sm.CompleteRestoreAsync(await sm.StartRestoreAsync());

            // A follower of node-b asks to be re-seeded: its applies are held from here.
            host.Peers.Add(new RaftNode(OldLeader));
            host.Leader = OldLeader;

            await sm.RequestReseedAsync(replyCorrelationId: null);
            Assert.True(sm.IsReseedPending, "the re-seed request must be pending");

            // node-b leaves before it ships the snapshot, and this replica is promoted as the sole
            // voter. No tick runs in this test until the one below, so the request stays pending.
            host.Peers.Clear();
            host.Leader = "";

            await sm.ForceLeaderForTestingAsync(replyCorrelationId: null);

            await PumpUntilAsync(sm, completions, () => host.Leader == Local, _ => false, heldBack, "the leadership to be published");
            Assert.Equal(RaftNodeState.Leader, sm.NodeState);
            Assert.True(sm.IsReseedPending, "the request must still be pending: no tick ran");

            (RaftOperationStatus proposeStatus, HLCTimestamp ticket) = sm.ReplicateLogs(
                [new RaftLog { LogType = "t", LogData = [1] }], autoCommit: true);
            Assert.Equal(RaftOperationStatus.Pending, proposeStatus);

            // Route the propose completion and keep the commit marker's completion back. The
            // proposal is committed before any marker completion is routed, which is the commit at
            // quorum.
            await PumpUntilAsync(
                sm, completions,
                () => sm.CheckTicketCompletion(ticket).state == RaftProposalTicketState.Committed,
                completion => completion.OperationType == WALWriteOperationType.LeaderCommit,
                heldBack,
                "the write to commit at quorum");

            long committedIndex = sm.CheckTicketCompletion(ticket).commitIndex;
            Assert.DoesNotContain(host.EventLog, e => e.StartsWith("Applied:"));

            // The tick sees a leader with a pending request, abandons the request and resumes.
            await sm.CheckPartitionLeadershipAsync();

            Assert.False(sm.IsReseedPending, "a replica that leads must abandon its re-seed request");
            Assert.Equal([$"Applied:{committedIndex}"], host.EventLog);

            // Now the marker's completion: it must find the entry delivered and not deliver it again.
            await PumpUntilAsync(
                sm, completions,
                () => heldBack.Exists(completion => completion.OperationType == WALWriteOperationType.LeaderCommit),
                completion => completion.OperationType == WALWriteOperationType.LeaderCommit,
                heldBack,
                "the commit marker write to complete");

            foreach (RaftWalCompletion completion in heldBack)
                await sm.CompleteWalOperationAsync(completion);

            Assert.Equal([$"Applied:{committedIndex}"], host.EventLog);
        }
        finally
        {
            partition.Dispose();
            manager.Dispose();
        }
    }
}
