using Kommander.Data;
using Kommander.Tests.Simulation.Cluster;
using Kommander.Tests.Simulation.Invariants;
using Microsoft.Extensions.Logging;

namespace Kommander.Tests.Simulation;

/// <summary>
/// Two paths that a simulated run could not reach while <see cref="SimulatedTransport"/> dropped
/// fields in its wire copy. Each scenario runs on a real three-node cluster.
///
/// <para><b>The reseed.</b> The copy left out the <c>Reseed</c> body of a batch item. The leader got
/// an item with a null body, threw in <c>RaftRpcRouter.ReceiveReseedRequest</c>, and the follower
/// that asked for a reseed never got its snapshot. The Kahuna simulation found it: a restarted node
/// that gated its partition as divergent stayed gated until the end of the run.</para>
///
/// <para><b>The follower's retention hold.</b> The copy left out the retention floor and budget of
/// an append, so each follower read zero and compacted to its checkpoint while the leader held its
/// log for a lagging replica. After a leader change the new leader could then serve that replica
/// only by snapshot, where production serves it by backfill.</para>
///
/// <para>The field-by-field check of the copy is <see cref="TestSimulatedTransportWireCopy"/>.</para>
/// </summary>
[Collection(ClusterIntegrationCollection.Name)]
[Trait("Category", "DSTSmoke")]
public sealed class TestSimulatedRetentionAndReseedScenarios
{
    private const int PartitionId = 1;

    /// <summary>The compaction cadence, small so that a short scenario compacts.</summary>
    private const int CompactEveryOperations = 8;

    private const long StepMilliseconds = 50;

    private readonly ILogger<IRaft> logger;

    public TestSimulatedRetentionAndReseedScenarios(ITestOutputHelper outputHelper)
    {
        ILoggerFactory loggerFactory = LoggerFactory.Create(builder =>
            builder.AddXUnit(outputHelper).SetMinimumLevel(LogLevel.Warning));

        logger = loggerFactory.CreateLogger<IRaft>();
    }

    /// <summary>
    /// A reseed request that waits in the transport reaches the leader with its body, and the
    /// follower that asked for it installs the leader's snapshot.
    ///
    /// <para><b>The hold.</b> The leader's endpoint is frozen (a stopped process) before the follower
    /// asks, so the request waits in the transport. While it waits, the other nodes keep sending, and
    /// the dispatcher's pool gives the request's batch objects to those sends. The request is
    /// delivered when the endpoint thaws. A copy that left out a field delivers it without that field
    /// here, whatever the pool did.</para>
    /// </summary>
    [Fact]
    public async Task AHeldReseedRequest_ReachesTheLeader_AndTheFollowerInstallsTheSnapshot()
    {
        CancellationToken cancellationToken = TestContext.Current.CancellationToken;

        await using SimulationCluster cluster = await SimulationCluster.StartAsync(
            new SimulationClusterOptions
            {
                NodeCount = 3,
                PartitionCount = 1,
                Seed = 20261212,
            },
            logger,
            cancellationToken);

        ClusterInvariantRunner invariants = new();

        SimulationNode leader = await ElectAsync(cluster, cancellationToken);
        SimulationNode follower = cluster.Nodes.First(node => node != leader);

        await ProposeAsync(leader, count: 3, cancellationToken);
        await ConvergeAsync(cluster, invariants, await CommitIndexAsync(leader, cancellationToken), cancellationToken);

        int exportsBefore = leader.StateTransfer.ExportsServed;
        int importsBefore = follower.StateTransfer.ImportsApplied;

        cluster.Transport.FreezeEndpoint(leader.Endpoint);

        Assert.Equal(RaftOperationStatus.Success, await follower.Manager.RequestReseedAsync(PartitionId, cancellationToken));

        // A few rounds while the request waits. The leader still sends heartbeats, and each send
        // rents and returns the pooled batch objects.
        await cluster.RunUntilAsync(() => Task.FromResult(false), stepCount: 4, StepMilliseconds, cancellationToken);

        Assert.True(
            leader.FrozenBacklog > 0,
            "Nothing waited for the frozen leader, so the reseed request was not held.");

        cluster.Transport.ThawEndpoint(leader.Endpoint);

        bool reseeded = await cluster.RunUntilAsync(
            async () =>
            {
                await invariants.CheckAsync(cluster, PartitionId, cancellationToken);
                return follower.StateTransfer.ImportsApplied > importsBefore;
            },
            stepCount: 200,
            StepMilliseconds,
            cancellationToken);

        Assert.True(
            reseeded,
            $"The follower never installed a snapshot after it asked for a reseed. The leader exported " +
            $"{leader.StateTransfer.ExportsServed - exportsBefore} snapshots. " +
            $"Snapshot statuses: {string.Join(" | ", leader.Manager.GetSnapshotStatuses(PartitionId))}.");

        Assert.True(leader.StateTransfer.ExportsServed > exportsBefore, "The leader exported no snapshot.");

        // The follower applies again after the install: a write after it reaches every node.
        await ProposeAsync(leader, count: 2, cancellationToken);
        await ConvergeAsync(cluster, invariants, await CommitIndexAsync(leader, cancellationToken), cancellationToken);

        await invariants.CheckConvergedAsync(cluster, PartitionId, cancellationToken);
    }

    /// <summary>
    /// A follower that lags is served by backfill after the leader changes, because the new leader
    /// held its log for that follower while it was a follower.
    ///
    /// <para><b>The shape.</b> Node C commits two entries and a checkpoint, then its disk refuses
    /// every write. It stays alive and answers heartbeats, so leader A publishes a retention floor of
    /// C's durable frontier + 1 and holds its own compaction there. A writes and checkpoints until it
    /// compacted through C's frontier. Follower B gets the same floor on each append and holds its
    /// compaction there too. A is then cut off, C's disk recovers, and B becomes the leader. B still
    /// holds every entry C needs, so it repairs C by backfill.</para>
    ///
    /// <para><b>Without the retention fields on the wire.</b> B read a floor of zero, compacted to its
    /// checkpoint, and could repair C only by snapshot. The run still converged, so only the count of
    /// snapshots that B exported shows the difference.</para>
    /// </summary>
    [Fact]
    public async Task ALaggingFollower_IsServedByBackfill_AfterTheLeaderChanges()
    {
        CancellationToken cancellationToken = TestContext.Current.CancellationToken;

        await using SimulationCluster cluster = await SimulationCluster.StartAsync(
            new SimulationClusterOptions
            {
                NodeCount = 3,
                PartitionCount = 1,
                Seed = 20261213,
                ConfigureNode = configuration => configuration.CompactEveryOperations = CompactEveryOperations,
            },
            logger,
            cancellationToken);

        ClusterInvariantRunner invariants = new();

        SimulationNode oldLeader = await ElectAsync(cluster, cancellationToken);
        SimulationNode[] followers = cluster.Nodes.Where(node => node != oldLeader).ToArray();
        SimulationNode successor = followers[0];
        SimulationNode lagging = followers[1];

        await ProposeAsync(oldLeader, count: 2, cancellationToken);

        // A checkpoint last, so that the lagging follower's newest commit row is on disk with an
        // fsync, and the durable frontier it reports is equal to its commit index. See
        // TestCompactionFloorBackfillScenarios for the full reason.
        await CheckpointAsync(cluster, oldLeader, cancellationToken);
        await ConvergeAsync(cluster, invariants, await CommitIndexAsync(oldLeader, cancellationToken), cancellationToken);

        lagging.SimulatedWal!.SetOutOfSpace(true, PartitionId);

        await cluster.RunUntilAsync(() => Task.FromResult(false), stepCount: 4, StepMilliseconds, cancellationToken);

        RaftFollowerProgress? progress = oldLeader.Manager.GetFollowerProgress(PartitionId, lagging.Endpoint);
        Assert.NotNull(progress);
        long anchor = progress.DurableFrontier;
        Assert.True(anchor >= 1, $"The lagging follower reported no durable frontier ({anchor}).");

        // Write and checkpoint until both the leader and the successor compacted through the lagging
        // follower's frontier. Each node compacts on its own cadence, so loop.
        bool BothCompacted() => FirstRetained(oldLeader) > anchor && FirstRetained(successor) > anchor;

        for (int round = 0; round < 12 && !BothCompacted(); round++)
        {
            await ProposeAsync(oldLeader, count: CompactEveryOperations, cancellationToken);
            await CheckpointAsync(cluster, oldLeader, cancellationToken);

            await cluster.RunUntilAsync(
                () => Task.FromResult(BothCompacted()),
                stepCount: 20,
                StepMilliseconds,
                cancellationToken);
        }

        Assert.True(
            BothCompacted(),
            $"The nodes did not compact through the lagging follower's frontier {anchor}: the leader's log " +
            $"starts at {FirstRetained(oldLeader)}, the successor's at {FirstRetained(successor)}.");

        // The precondition of the old leader, as in TestCompactionFloorBackfillScenarios: its log
        // starts exactly one above the lagging follower's frontier.
        Assert.Equal(anchor + 1, FirstRetained(oldLeader));
        Assert.Equal(anchor, await CommitIndexAsync(lagging, cancellationToken));

        long successorFirstRetained = FirstRetained(successor);

        // The leader change. The old leader is cut off first, so that it cannot repair the lagging
        // follower itself when the disk recovers.
        cluster.Transport.PartitionNode(oldLeader.Endpoint);
        lagging.SimulatedWal.SetOutOfSpace(false);

        Assert.True(
            await cluster.RunUntilAsync(
                async () =>
                {
                    RaftPartitionView? view = await successor.GetPartitionViewAsync(PartitionId, cancellationToken);
                    return view?.Role == RaftNodeState.Leader;
                },
                stepCount: 300,
                StepMilliseconds,
                cancellationToken),
            "The successor never became the leader.");

        long target = await CommitIndexAsync(successor, cancellationToken);

        bool converged = await cluster.RunUntilAsync(
            async () =>
            {
                await invariants.CheckAsync(cluster, PartitionId, cancellationToken);
                return await CommitIndexAsync(lagging, cancellationToken) >= target;
            },
            stepCount: 300,
            StepMilliseconds,
            cancellationToken);

        Assert.True(
            converged,
            $"The lagging follower was never repaired. It is at {await CommitIndexAsync(lagging, cancellationToken)} " +
            $"against the new leader's {target}; the new leader's log starts at {FirstRetained(successor)}.");

        // The point of the scenario: a backfill, as on the in-memory transport and in production.
        Assert.True(
            successor.StateTransfer.ExportsServed == 0,
            $"The new leader repaired the lagging follower by snapshot ({successor.StateTransfer.ExportsServed} exports). " +
            $"Its log started at {successorFirstRetained} at the leader change, and the follower was at {anchor}: " +
            $"it did not hold its compaction at the retention floor that the old leader sent.");

        Assert.True(
            successorFirstRetained <= anchor + 1,
            $"The successor compacted to {successorFirstRetained - 1}, past the retention floor {anchor + 1}.");

        await invariants.CheckConvergedAsync(cluster, PartitionId, cancellationToken);
    }

    // ── Helpers ───────────────────────────────────────────────────────────

    private static long FirstRetained(SimulationNode node) =>
        node.SimulatedWal?.Snapshot().Partition(PartitionId)?.FirstLogId ?? -1;

    private static async Task<long> CommitIndexAsync(SimulationNode node, CancellationToken cancellationToken)
    {
        RaftPartitionView? view = await node.GetPartitionViewAsync(PartitionId, cancellationToken);
        return view?.CommitIndex ?? -1;
    }

    private static async Task ProposeAsync(SimulationNode leader, int count, CancellationToken cancellationToken)
    {
        for (int index = 0; index < count; index++)
        {
            RaftReplicationResult result = await leader.Manager.ReplicateLogs(
                PartitionId, "Greeting", "Hello World"u8.ToArray(), cancellationToken: cancellationToken);

            Assert.Equal(RaftOperationStatus.Success, result.Status);
        }
    }

    /// <summary>
    /// Writes a checkpoint, started and then stepped: a checkpoint needs a quorum, and a plain await
    /// would stop the harness stepping.
    /// </summary>
    private static async Task CheckpointAsync(
        SimulationCluster cluster,
        SimulationNode leader,
        CancellationToken cancellationToken)
    {
        Task<RaftReplicationResult> checkpoint = leader.Manager.ReplicateCheckpoint(PartitionId, cancellationToken);

        await cluster.RunUntilAsync(
            () => Task.FromResult(checkpoint.IsCompleted),
            stepCount: 40,
            StepMilliseconds,
            cancellationToken);

        Assert.Equal(RaftOperationStatus.Success, (await checkpoint).Status);
    }

    private static async Task ConvergeAsync(
        SimulationCluster cluster,
        ClusterInvariantRunner invariants,
        long index,
        CancellationToken cancellationToken)
    {
        Assert.True(
            await cluster.RunUntilAsync(
                async () =>
                {
                    await invariants.CheckAsync(cluster, PartitionId, cancellationToken);

                    IReadOnlyList<RaftPartitionView> views =
                        await cluster.GetPartitionViewsAsync(PartitionId, cancellationToken);

                    return views.Count == cluster.Nodes.Count(node => node.HasLiveManager)
                           && views.All(view => view.CommitIndex >= index);
                },
                stepCount: 300,
                StepMilliseconds,
                cancellationToken),
            $"The running nodes did not all commit up to {index}.");
    }

    private static async Task<SimulationNode> ElectAsync(
        SimulationCluster cluster,
        CancellationToken cancellationToken)
    {
        bool elected = await cluster.RunUntilAsync(
            async () =>
            {
                IReadOnlyList<RaftPartitionView> views =
                    await cluster.GetPartitionViewsAsync(PartitionId, cancellationToken);

                return views.Count(view => view.Role == RaftNodeState.Leader) == 1;
            },
            stepCount: 300,
            StepMilliseconds,
            cancellationToken);

        Assert.True(elected, "No single leader was elected within the step budget.");

        foreach (SimulationNode node in cluster.Nodes)
        {
            RaftPartitionView? view = await node.GetPartitionViewAsync(PartitionId, cancellationToken);
            if (view?.Role == RaftNodeState.Leader)
                return node;
        }

        throw new InvalidOperationException("No running leader is present.");
    }
}
