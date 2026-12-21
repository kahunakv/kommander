using System.Text;
using Kommander.Data;
using Kommander.System;
using Kommander.Tests.Simulation.Cluster;
using Microsoft.Extensions.Logging;

namespace Kommander.Tests.Simulation;

/// <summary>
/// A partition is trimmed to one voter while a proposal of its leader waits for the voters that leave,
/// and gets its replicas back afterwards.
///
/// <para>The pending proposal could not reach the majority it was registered with, and later proposals
/// committed above it. The leader then applied nothing above the pending entry, could not confirm its
/// leadership, and the membership fence refused every replica that should come back. The partition
/// stayed at one voter for as long as the leader kept its term.</para>
///
/// <para>The followers keep answering heartbeats and refuse every log write of the partition, as on a
/// full disk. So the leader keeps its leadership and its proposal gets no ack.</para>
/// </summary>
[Collection(ClusterIntegrationCollection.Name)]
[Trait("Category", "DSTSmoke")]
public sealed class TestTrimToOneVoterScenarios
{
    private const int PartitionId = 1;

    private const int NodeCount = 3;

    private readonly ILogger<IRaft> logger;

    public TestTrimToOneVoterScenarios(ITestOutputHelper outputHelper)
    {
        ILoggerFactory loggerFactory = LoggerFactory.Create(builder =>
            builder.AddXUnit(outputHelper).SetMinimumLevel(LogLevel.Warning));

        logger = loggerFactory.CreateLogger<IRaft>();
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task TrimmedToOneVoter_CommitsAndAppliesEveryEntry_AndTakesItsReplicasBack(bool proposalPending)
    {
        CancellationToken cancellationToken = TestContext.Current.CancellationToken;

        await using SimulationCluster cluster = await SimulationCluster.StartAsync(
            new SimulationClusterOptions
            {
                NodeCount = NodeCount,
                Seed = 20261221,
                DrivenScheduling = true,
                ConfigureNode = configuration =>
                {
                    configuration.ReplicationFactor = NodeCount;
                    configuration.EnablePlacementRebalancer = true;
                },
            },
            logger,
            cancellationToken);

        // One placement pass assigns the replica set. The harness runs no placement timer, so no later
        // pass competes with the replica changes below.
        SimulationNode placer = await LeaderOfAsync(cluster, RaftSystemConfig.SystemPartition, cancellationToken);
        placer.Manager.TimerService.TriggerPlacement();
        await StepUntilAsync(cluster, () => cluster.Nodes.All(node => VotersSeenBy(node) == NodeCount), "the initial placement", cancellationToken);

        SimulationNode leader = await LeaderOfAsync(cluster, PartitionId, cancellationToken);
        SimulationNode[] followers = [.. cluster.Nodes.Where(node => node != leader)];

        List<string> expected = [];
        await WriteAsync("before");

        Task<RaftReplicationResult>? pending = null;

        if (proposalPending)
        {
            foreach (SimulationNode follower in followers)
                follower.SimulatedWal!.SetOutOfSpace(true, PartitionId);

            long before = leader.Wal.GetMaxLog(PartitionId);
            pending = leader.Manager.ReplicateLogs(PartitionId, "Greeting", Encoding.UTF8.GetBytes("pending"), cancellationToken: cancellationToken);
            expected.Add("pending");
            await StepUntilAsync(cluster, () => leader.Wal.GetMaxLog(PartitionId) > before, "the write of the pending proposal", cancellationToken);
            Assert.False(pending.IsCompleted);
        }

        foreach (SimulationNode follower in followers)
        {
            await ChangeReplicaAsync(follower, (manager, nodeId) => manager.RemoveReplicaAsync(PartitionId, follower.Endpoint, nodeId, cancellationToken));
            await StepUntilAsync(cluster, () => !follower.Manager.HostsPartition(PartitionId), $"{follower.Endpoint} to stop hosting", cancellationToken);
        }

        await StepUntilAsync(cluster, () => VotersSeenBy(leader) == 1, "the leader to see one voter", cancellationToken);

        foreach (SimulationNode follower in followers)
            follower.SimulatedWal!.ClearFaults();

        await WriteAsync("after the trim");

        if (pending is not null)
        {
            await StepUntilAsync(cluster, () => pending.IsCompleted, "the answer of the pending proposal", cancellationToken);
            RaftReplicationResult answer = await pending;
            Assert.True(answer.Success, $"The pending proposal was answered {answer.Status}.");
        }

        Assert.True(await cluster.DriveAsync(() => leader.Manager.ConfirmLeadershipAsync(PartitionId, cancellationToken).AsTask(), cancellationToken));
        Assert.Equal(expected, AppliedBy(leader));

        foreach (SimulationNode follower in followers)
        {
            await ChangeReplicaAsync(follower, (manager, nodeId) => manager.AddReplicaAsync(PartitionId, follower.Endpoint, nodeId, cancellationToken));
            await StepUntilAsync(
                cluster,
                () => follower.Manager.HostsPartition(PartitionId) && follower.Wal.GetMaxLog(PartitionId) >= leader.Wal.GetMaxLog(PartitionId),
                $"{follower.Endpoint} to catch up",
                cancellationToken);
            await ChangeReplicaAsync(follower, (manager, nodeId) => manager.PromoteReplicaAsync(PartitionId, follower.Endpoint, nodeId, cancellationToken));
        }

        await StepUntilAsync(cluster, () => cluster.Nodes.All(node => VotersSeenBy(node) == NodeCount), "three voters again", cancellationToken);
        await WriteAsync("after the return");

        await StepUntilAsync(cluster, () => cluster.Nodes.All(node => AppliedBy(node).SequenceEqual(expected)), "every node to apply every entry", cancellationToken);

        async Task WriteAsync(string value)
        {
            RaftReplicationResult result = await cluster.DriveAsync(
                () => leader.Manager.ReplicateLogs(PartitionId, "Greeting", Encoding.UTF8.GetBytes(value), cancellationToken: cancellationToken),
                cancellationToken);
            Assert.True(result.Success, $"The write '{value}' was answered {result.Status}.");
            expected.Add(value);
        }

        async Task ChangeReplicaAsync(SimulationNode replica, Func<RaftManager, int, Task<RaftPartitionLifecycleResult>> change)
        {
            SimulationNode coordinator = await LeaderOfAsync(cluster, RaftSystemConfig.SystemPartition, cancellationToken);
            RaftPartitionLifecycleResult result = await cluster.DriveAsync(() => change(coordinator.Manager, replica.NodeIndex + 1), cancellationToken);
            Assert.True(result.Success, $"The replica change of {replica.Endpoint} was answered {result.Status}.");
        }
    }

    // ── Helpers ───────────────────────────────────────────────────────────

    private static int VotersSeenBy(SimulationNode node) =>
        node.Manager.GetPartitionReplicas(PartitionId).Count(replica => replica.Role == RaftReplicaRole.Voter);

    /// <summary>The payloads of the entries that the application of <paramref name="node"/> holds, in log order.</summary>
    private static List<string> AppliedBy(SimulationNode node)
    {
        IEnumerable<long> applied = node.StateTransfer.GetApplied(PartitionId).Keys;
        HashSet<long> ids = [.. applied];
        return [.. node.Wal.ReadLogsRange(PartitionId, 0)
            .Where(log => ids.Contains(log.Id) && log.LogType == "Greeting")
            .Select(log => Encoding.UTF8.GetString(log.LogData!))];
    }

    private static async Task<SimulationNode> LeaderOfAsync(SimulationCluster cluster, int partitionId, CancellationToken cancellationToken)
    {
        SimulationNode? leader = null;

        bool elected = await cluster.RunUntilAsync(
            async () =>
            {
                IReadOnlyList<RaftPartitionView> views = await cluster.GetPartitionViewsAsync(partitionId, cancellationToken);
                List<RaftPartitionView> leaders = [.. views.Where(view => view.Role == RaftNodeState.Leader)];
                leader = leaders.Count == 1 ? cluster.Nodes.First(node => node.Endpoint == leaders[0].Endpoint) : null;
                return leader is not null;
            },
            stepCount: 400,
            advanceMilliseconds: 50,
            cancellationToken);

        Assert.True(elected, $"No single leader of partition {partitionId} within the step budget.");
        return leader!;
    }

    private static async Task StepUntilAsync(SimulationCluster cluster, Func<bool> condition, string what, CancellationToken cancellationToken)
    {
        if (condition())
            return;

        Assert.True(
            await cluster.RunUntilAsync(() => Task.FromResult(condition()), stepCount: 400, advanceMilliseconds: 50, cancellationToken),
            $"Waited 400 steps for {what}.");
    }
}
