using Kommander.Communication.Memory;
using Kommander.Data;
using Kommander.Diagnostics;
using Kommander.Discovery;
using Kommander.System;
using Kommander.Time;
using Kommander.WAL;
using Microsoft.Extensions.Logging;

namespace Kommander.Tests;

/// <summary>
/// <see cref="IRaft.GetPartitionLeaderStatus"/> on a real in-process three-node cluster: the read an
/// embedding application's readiness probe uses to tell a minority-side node from a healthy one.
/// <list type="bullet">
///   <item>Two of three nodes stop: the survivor reports every partition it hosts leaderless past the
///   threshold, the system partition included — as a follower within the threshold, and as the
///   previous leader after its check-quorum step-down, with the period anchored at the step-down.</item>
///   <item>After the nodes come back and a leader is elected, every node reads 0 again.</item>
///   <item>A quiesced follower with a live leader reads 0 although its last heartbeat is old; when
///   its leader dies, the period starts at the end of quiescence, not at that old heartbeat.</item>
///   <item>A learner replica, which never campaigns, reports its partition leaderless too.</item>
///   <item>A partition the node does not host reads <see langword="null"/>.</item>
/// </list>
/// "Stop" is a full transport cut (<see cref="InMemoryCommunication.PartitionNode"/>): Raft and SWIM
/// traffic both drop, which is what the survivor sees when the other processes are killed.
/// </summary>
[Collection(ClusterIntegrationCollection.Name)]
public sealed class TestPartitionLeaderStatus
{
    private const int HeartbeatMs = 50;
    private const int CheckLeaderMs = 25;
    private const int UpdateNodesMs = 100;
    private const int StartElectionMs = 250;
    private const int EndElectionMs = 500;

    /// <summary><c>3 × EndElectionTimeout</c>: the threshold the read reports.</summary>
    private const long ThresholdMs = 3L * EndElectionMs;

    /// <summary>A partition id no test cluster here creates.</summary>
    private const int NotHostedPartitionId = 4242;

    private readonly ILogger<IRaft> logger;

    public TestPartitionLeaderStatus(ITestOutputHelper outputHelper)
    {
        ILoggerFactory lf = LoggerFactory.Create(b => b
            .AddXUnit(outputHelper)
            .SetMinimumLevel(LogLevel.Warning));
        logger = lf.CreateLogger<IRaft>();
    }

    // ── Minority survivor, follower ───────────────────────────────────────────

    /// <summary>
    /// Two of three nodes stop. The survivor follows the user partition, so no check-quorum delay
    /// applies to it: it must report that partition leaderless past the threshold within the
    /// threshold plus one check-leader interval (plus scheduling slack). Every partition it hosts —
    /// the system partition and both user partitions — must get there, whatever role the survivor
    /// had in each. At no point may a read put the period's start before the last contact (one
    /// heartbeat before the cut). After the nodes return and leaders are elected, every node reads
    /// 0 and not-long for every partition. A partition this node does not host reads null.
    /// </summary>
    [Fact]
    public async Task MinoritySurvivor_Follower_ReportsEveryHostedPartitionLeaderless_ThenClearsAfterHeal()
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        (RaftManager[] nodes, InMemoryCommunication comm) = await AssembleCluster(8960, MakeConfig, ct);

        try
        {
            int[] hosted = HostedPartitionIds(nodes[0]);
            Assert.Equal(3, hosted.Length);

            await WaitForSettledLeadership(nodes, hosted, ct);

            Assert.Null(nodes[0].GetPartitionLeaderStatus(NotHostedPartitionId));
            Assert.Equal(ThresholdMs, Status(nodes[0], 1).LeaderlessThresholdMs);

            const int userPartition = 1;
            RaftManager p1Leader = await LeaderOf(nodes, userPartition, ct);
            RaftManager survivor = nodes.First(n => !ReferenceEquals(n, p1Leader));
            Assert.False(Status(survivor, userPartition).IsLeader);

            foreach (RaftManager n in nodes.Where(n => !ReferenceEquals(n, survivor)))
                comm.PartitionNode(n.LocalEndpoint);

            ValueStopwatch sinceCut = ValueStopwatch.StartNew();
            Dictionary<int, long> firstLongAtMs = await WaitUntilLeaderlessForLong(
                survivor, hosted, sinceCut, maxAnchorLeadMs: HeartbeatMs + TestTimeouts.Scale(EndElectionMs), ct);

            // The follower partition: the period is anchored at the last contact (before the cut),
            // so it is past the threshold one threshold after the cut. The read is computed when
            // it is called; the bound adds one check-leader interval and the scheduler slack.
            Assert.True(
                firstLongAtMs[userPartition] <= ThresholdMs + CheckLeaderMs + TestTimeouts.Scale(750),
                $"The survivor followed partition {userPartition} but first read it leaderless for long {firstLongAtMs[userPartition]} ms after the cut (threshold {ThresholdMs} ms).");

            // Restart: the transport comes back, leaders are elected, and every read is 0 again.
            comm.HealAll();
            await WaitForSettledLeadership(nodes, hosted, ct, timeoutMs: 30_000);
        }
        finally
        {
            comm.HealAll();
            foreach (RaftManager n in nodes)
                await n.LeaveCluster(true, CancellationToken.None);
        }
    }

    // ── Minority survivor, previous leader ────────────────────────────────────

    /// <summary>
    /// Two of three nodes stop and the survivor is the user partition's leader. While it still
    /// leads, it reads IsLeader with 0 leaderless. Check-quorum (on by default) steps it down
    /// within the window; the period then starts at the step-down, so no read may put its start
    /// before the cut. It then reports the partition leaderless past the threshold.
    /// </summary>
    [Fact]
    public async Task MinoritySurvivor_Leader_StepsDownUnderCheckQuorum_ThenReportsLeaderless()
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        (RaftManager[] nodes, InMemoryCommunication comm) = await AssembleCluster(8970, MakeConfig, ct);

        try
        {
            const int userPartition = 1;
            int[] hosted = HostedPartitionIds(nodes[0]);
            await WaitForSettledLeadership(nodes, hosted, ct);

            RaftManager survivor = await LeaderOf(nodes, userPartition, ct);
            RaftPartitionLeaderStatus before = Status(survivor, userPartition);
            Assert.True(before.IsLeader);
            Assert.Equal(0, before.LeaderlessMs);
            Assert.False(before.LeaderlessForLong);

            foreach (RaftManager n in nodes.Where(n => !ReferenceEquals(n, survivor)))
                comm.PartitionNode(n.LocalEndpoint);

            ValueStopwatch sinceCut = ValueStopwatch.StartNew();
            long timeoutMs = TestTimeouts.Scale(15_000);
            bool steppedDown = false;

            while (true)
            {
                ct.ThrowIfCancellationRequested();
                Assert.True(sinceCut.GetElapsedMilliseconds() < timeoutMs,
                    $"The survivor did not report partition {userPartition} leaderless for long within {timeoutMs} ms (stepped down: {steppedDown}).");

                RaftPartitionLeaderStatus status = Status(survivor, userPartition);
                long elapsedMs = sinceCut.GetElapsedMilliseconds();

                if (status.IsLeader)
                {
                    // Still in office: no leaderless period, whatever the network does.
                    Assert.False(steppedDown, "The survivor led the partition again with no majority.");
                    Assert.Equal(0, status.LeaderlessMs);
                }
                else
                {
                    steppedDown = true;

                    // Anchored at the step-down, which follows the cut.
                    Assert.True(status.LeaderlessMs <= elapsedMs + CheckLeaderMs,
                        $"Leaderless {status.LeaderlessMs} ms but the cut was {elapsedMs} ms ago: the period starts before the step-down.");

                    if (status.LeaderlessForLong)
                    {
                        Assert.True(status.LeaderlessMs > status.LeaderlessThresholdMs);
                        break;
                    }
                }

                await Task.Delay(CheckLeaderMs, ct);
            }

            Assert.True(steppedDown);
        }
        finally
        {
            comm.HealAll();
            foreach (RaftManager n in nodes)
                await n.LeaveCluster(true, CancellationToken.None);
        }
    }

    // ── Quiesced follower ─────────────────────────────────────────────────────

    /// <summary>
    /// The user partition goes quiet and its followers quiesce. They then stay idle for twice the
    /// threshold, so their last heartbeat is old: with the leader Alive per SWIM they still read 0.
    /// Then the leader and one follower stop. The remaining follower leaves quiescence on SWIM's
    /// verdict and cannot win an election. Its period must start at the end of quiescence: a read
    /// anchored at the last heartbeat would report twice the threshold at once, which on the
    /// majority side would mark a healthy node not ready for a whole normal failover. It must then
    /// report leaderless past the threshold.
    /// </summary>
    [Fact]
    public async Task QuiescedFollower_LiveLeaderReadsZero_DeadLeaderReadsLeaderlessFromTheEndOfQuiescence()
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        (RaftManager[] nodes, InMemoryCommunication comm) = await AssembleCluster(8980, MakeQuiescedConfig, ct);

        try
        {
            const int userPartition = 1;
            int[] hosted = HostedPartitionIds(nodes[0]);
            await WaitForSettledLeadership(nodes, hosted, ct);

            RaftManager leader = await LeaderOf(nodes, userPartition, ct);
            RaftManager[] followers = [.. nodes.Where(n => !ReferenceEquals(n, leader))];

            await WaitForCondition(() => followers.All(f => f.IsPartitionQuiesced(userPartition)), ct);

            // Idle past the threshold: the followers' last heartbeat is now older than it.
            await Task.Delay((int)(2 * ThresholdMs), ct);

            Assert.All(followers, f => Assert.True(f.IsPartitionQuiesced(userPartition),
                "The follower left quiescence while idle; the test no longer covers a quiesced follower."));

            foreach (RaftManager f in followers)
            {
                RaftPartitionLeaderStatus status = Status(f, userPartition);
                Assert.False(status.IsLeader);
                Assert.Equal(0, status.LeaderlessMs);
                Assert.False(status.LeaderlessForLong);
            }

            Assert.True(Status(leader, userPartition).IsLeader);

            RaftManager survivor = followers[0];
            comm.PartitionNode(leader.LocalEndpoint);
            comm.PartitionNode(followers[1].LocalEndpoint);
            ValueStopwatch sinceCut = ValueStopwatch.StartNew();

            // The quiesced follower is ticked by the safety sweep (every UpdateNodesInterval), so
            // its last quiesced tick can precede the cut by one sweep. Twice the threshold of lead
            // (the old heartbeat) must never show.
            await WaitUntilLeaderlessForLong(
                survivor, [userPartition], sinceCut, maxAnchorLeadMs: UpdateNodesMs + TestTimeouts.Scale(500), ct);
        }
        finally
        {
            comm.HealAll();
            foreach (RaftManager n in nodes)
                await n.LeaveCluster(true, CancellationToken.None);
        }
    }

    // ── Learner replica ───────────────────────────────────────────────────────

    /// <summary>
    /// Replication factor 1 with a hand-committed Learner: the Learner's partition has a single
    /// voter. When that voter stops, the Learner cannot campaign (it returns before any candidacy),
    /// but its partition is just as leaderless, and the read must say so. Promotion is held off
    /// for the whole test so the replica stays a Learner.
    /// </summary>
    [Fact]
    public async Task LearnerReplica_SoleVoterStops_ReportsLeaderless()
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        (RaftManager[] nodes, InMemoryCommunication comm) = await AssembleCluster(8990, MakeLearnerConfig, ct);

        try
        {
            await WaitForCondition(
                () => nodes.All(n => n.GetPartitionMap().Count == 2 &&
                                     n.GetPartitionMap().All(r => r.Replicas.Count == 1)),
                ct);

            foreach (RaftPartitionRange range in nodes[0].GetPartitionMap())
            {
                RaftManager host = nodes.First(n => range.Replicas.Any(r => r.Endpoint == n.LocalEndpoint));
                await host.WaitForLeader(range.PartitionId, ct);
            }

            RaftManager p0Leader = await LeaderOf(nodes, RaftSystemConfig.SystemPartition, ct);
            RaftPartitionRange target = p0Leader.GetPartitionMap()[0];
            int partitionId = target.PartitionId;
            RaftManager soleVoter = nodes.First(n => target.Replicas.Any(r => r.Endpoint == n.LocalEndpoint));
            RaftManager learner = nodes.First(n => target.Replicas.All(r => r.Endpoint != n.LocalEndpoint));

            TaskCompletionSource<(RaftOperationStatus Status, long Generation)> tcs =
                new(TaskCreationOptions.RunContinuationsAsynchronously);
            p0Leader.SystemCoordinator.Send(new RaftSystemRequest(
                RaftSystemRequestType.AddReplica, partitionId, learner.LocalEndpoint,
                learner.Configuration.NodeId, tcs));
            (RaftOperationStatus addStatus, _) = await tcs.Task.WaitAsync(TimeSpan.FromSeconds(10), ct);
            Assert.Equal(RaftOperationStatus.Success, addStatus);

            // The Learner hosts the partition and hears its leader.
            await WaitForCondition(
                () => learner.HostsPartition(partitionId)
                      && IsLearnerOf(learner, partitionId)
                      && learner.GetPartitionLeaderHint(partitionId) == soleVoter.LocalEndpoint
                      && Status(learner, partitionId) is { IsLeader: false, LeaderlessMs: 0 },
                ct);

            comm.PartitionNode(soleVoter.LocalEndpoint);
            ValueStopwatch sinceCut = ValueStopwatch.StartNew();

            await WaitUntilLeaderlessForLong(
                learner, [partitionId], sinceCut, maxAnchorLeadMs: HeartbeatMs + TestTimeouts.Scale(EndElectionMs), ct);

            Assert.True(IsLearnerOf(learner, partitionId),
                "The replica was promoted; the test no longer covers a learner.");
        }
        finally
        {
            comm.HealAll();
            foreach (RaftManager n in nodes)
                await n.LeaveCluster(true, CancellationToken.None);
        }
    }

    // ── Helpers ───────────────────────────────────────────────────────────────

    private static RaftPartitionLeaderStatus Status(RaftManager node, int partitionId) =>
        node.GetPartitionLeaderStatus(partitionId)
        ?? throw new InvalidOperationException($"{node.LocalEndpoint} does not host partition {partitionId}.");

    private static bool IsLearnerOf(RaftManager node, int partitionId) =>
        node.GetPartitionMap()
            .FirstOrDefault(r => r.PartitionId == partitionId)?
            .Replicas.Any(r => r.Endpoint == node.LocalEndpoint && r.Role == RaftReplicaRole.Learner) == true;

    private static int[] HostedPartitionIds(RaftManager node) =>
        [RaftSystemConfig.SystemPartition, .. node.GetPartitionMap().Select(r => r.PartitionId)];

    /// <summary>
    /// Polls <paramref name="node"/> until every partition in <paramref name="partitionIds"/> reads
    /// <see cref="RaftPartitionLeaderStatus.LeaderlessForLong"/>, and returns when each first did,
    /// in milliseconds after the cut. On every read, the period may start at most
    /// <paramref name="maxAnchorLeadMs"/> before the cut: that is the anchor check.
    /// </summary>
    private static async Task<Dictionary<int, long>> WaitUntilLeaderlessForLong(
        RaftManager node, int[] partitionIds, ValueStopwatch sinceCut, long maxAnchorLeadMs, CancellationToken ct)
    {
        Dictionary<int, long> firstLongAtMs = new();
        long timeoutMs = TestTimeouts.Scale(15_000);

        while (firstLongAtMs.Count < partitionIds.Length)
        {
            ct.ThrowIfCancellationRequested();
            Assert.True(sinceCut.GetElapsedMilliseconds() < timeoutMs,
                $"{node.LocalEndpoint} did not report partitions [{string.Join(", ", partitionIds.Where(p => !firstLongAtMs.ContainsKey(p)))}] leaderless for long within {timeoutMs} ms.");

            foreach (int partitionId in partitionIds)
            {
                if (firstLongAtMs.ContainsKey(partitionId))
                    continue;

                RaftPartitionLeaderStatus status = Status(node, partitionId);
                long elapsedMs = sinceCut.GetElapsedMilliseconds();

                Assert.True(status.LeaderlessMs <= elapsedMs + maxAnchorLeadMs,
                    $"Partition {partitionId}: leaderless {status.LeaderlessMs} ms, but the cut was {elapsedMs} ms ago (allowed lead {maxAnchorLeadMs} ms).");

                if (status.LeaderlessForLong)
                {
                    Assert.False(status.IsLeader);
                    Assert.True(status.LeaderlessMs > status.LeaderlessThresholdMs);
                    firstLongAtMs[partitionId] = elapsedMs;
                }
            }

            await Task.Delay(CheckLeaderMs, ct);
        }

        return firstLongAtMs;
    }

    /// <summary>
    /// Waits until each partition has exactly one leader by this read and every node reads 0
    /// leaderless and not-long for every partition.
    /// </summary>
    private static Task WaitForSettledLeadership(
        RaftManager[] nodes, int[] partitionIds, CancellationToken ct, int timeoutMs = 20_000) =>
        WaitForCondition(
            () => partitionIds.All(p =>
                nodes.Count(n => Status(n, p).IsLeader) == 1
                && nodes.All(n => Status(n, p) is { LeaderlessMs: 0, LeaderlessForLong: false })),
            ct, timeoutMs);

    private static async Task WaitForCondition(Func<bool> cond, CancellationToken ct, int timeoutMs = 20_000)
    {
        timeoutMs = TestTimeouts.Scale(timeoutMs);
        ValueStopwatch sw = ValueStopwatch.StartNew();
        while (sw.GetElapsedMilliseconds() < timeoutMs)
        {
            ct.ThrowIfCancellationRequested();
            if (cond()) return;
            await Task.Delay(25, ct);
        }
        throw new TimeoutException("Condition not satisfied within timeout.");
    }

    private static async Task<RaftManager> LeaderOf(RaftManager[] nodes, int partitionId, CancellationToken ct)
    {
        ValueStopwatch sw = ValueStopwatch.StartNew();
        while (sw.GetElapsedMilliseconds() < TestTimeouts.Scale(15_000))
        {
            ct.ThrowIfCancellationRequested();
            foreach (RaftManager n in nodes)
            {
                if (n.HostsPartition(partitionId) && await n.AmILeaderQuick(partitionId))
                    return n;
            }
            await Task.Delay(25, ct);
        }
        throw new TimeoutException($"No leader elected for partition {partitionId} within 15 s.");
    }

    // ── Cluster assembly ──────────────────────────────────────────────────────

    private static RaftConfiguration MakeConfig(int port, int nodeId) => new()
    {
        NodeName = $"node{nodeId}",
        NodeId = nodeId,
        Host = "localhost",
        Port = port,
        InitialPartitions = 2,
        EnableQuiescence = false,
        // Check-quorum stays on (the default): the minority-side leader must step down.
        EnableCheckQuorum = true,
        HeartbeatInterval = TimeSpan.FromMilliseconds(HeartbeatMs),
        RecentHeartbeat = TimeSpan.FromMilliseconds(25),
        VotingTimeout = TimeSpan.FromMilliseconds(250),
        CheckLeaderInterval = TimeSpan.FromMilliseconds(CheckLeaderMs),
        UpdateNodesInterval = TimeSpan.FromMilliseconds(UpdateNodesMs),
        TimerInitialDelay = TimeSpan.FromMilliseconds(25),
        PingInterval = TimeSpan.FromMilliseconds(100),
        StartElectionTimeout = StartElectionMs,
        EndElectionTimeout = EndElectionMs,
    };

    private static RaftConfiguration MakeQuiescedConfig(int port, int nodeId)
    {
        RaftConfiguration config = MakeConfig(port, nodeId);
        config.InitialPartitions = 1;
        config.EnableQuiescence = true;
        config.QuiesceAfter = TimeSpan.FromMilliseconds(100);
        // Check-quorum off, as in TestQuiescence: under it a quiesced leader is woken for a probe
        // round every half window, and this test is about a follower that stays quiesced.
        config.EnableCheckQuorum = false;
        return config;
    }

    private static RaftConfiguration MakeLearnerConfig(int port, int nodeId)
    {
        RaftConfiguration config = MakeConfig(port, nodeId);
        // Every range has one Voter; the hand-committed Learner is the range's only other replica.
        config.ReplicationFactor = 1;
        config.EnablePlacementRebalancer = false;
        config.PlacementPassInterval = TimeSpan.FromMilliseconds(250);
        // Hold promotion off for the life of the test, so the replica stays a Learner.
        config.LearnerPromotionStableWindow = TimeSpan.FromHours(1);
        config.JoinPromotionStallTimeout = TimeSpan.FromHours(2);
        // Keep the stopped voter Suspect, not Dead, for the life of the test: no repair path for
        // a dead voter may act on the range before the read is checked.
        config.SuspicionTimeout = TimeSpan.FromSeconds(60);
        return config;
    }

    private async Task<(RaftManager[] Nodes, InMemoryCommunication Comm)> AssembleCluster(
        int basePort, Func<int, int, RaftConfiguration> makeConfig, CancellationToken ct)
    {
        InMemoryCommunication comm = new();
        string Ep(int i) => $"localhost:{basePort + i}";

        RaftManager Make(int nodeId) => new(
            makeConfig(basePort + nodeId, nodeId),
            new StaticDiscovery(Enumerable.Range(1, 3).Where(i => i != nodeId).Select(i => new RaftNode(Ep(i))).ToList()),
            new InMemoryWAL(logger),
            comm,
            new HybridLogicalClock(),
            logger);

        RaftManager[] nodes = [Make(1), Make(2), Make(3)];

        comm.SetNodes(new Dictionary<string, IRaft>
        {
            [Ep(1)] = nodes[0],
            [Ep(2)] = nodes[1],
            [Ep(3)] = nodes[2],
        });

        foreach (RaftManager n in nodes)
            await n.UpdateNodes();

        await Task.WhenAll(nodes.Select(n => n.JoinCluster(ct)));

        await WaitForCondition(
            () => nodes.All(n => n.IsInitialized &&
                                 n.SystemCoordinator.GetMembership().MembershipVersion > 0),
            ct);

        return (nodes, comm);
    }
}
