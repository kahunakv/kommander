using Kommander.Data;
using Kommander.Tests.Simulation.Cluster;
using Microsoft.Extensions.Logging;

namespace Kommander.Tests.Simulation;

/// <summary>
/// The waits of the proposal path read the simulated clock, on the threaded harness.
///
/// <para><b>What changed.</b> The quorum wait, the deferred-reply bound and the retry while a
/// proposal is in flight measured real time. A proposal at a leader without a quorum then answered
/// after ten real seconds, whatever the simulated clock said, and a run's outcome depended on the
/// speed of the machine. Now each of those waits asks <c>RaftConfiguration.TickSource</c>, so the
/// proposal ends when simulated time passes its timeout, and at no other moment.</para>
///
/// <para>The driven variant of the first test, built from the public API only, is in
/// <c>Kommander.Simulation.Tests</c>.</para>
/// </summary>
[Collection(ClusterIntegrationCollection.Name)]
[Trait("Category", "DSTSmoke")]
public sealed class TestProposalWaitsOnSimulatedTime
{
    private const int PartitionId = 1;

    private readonly ILogger<IRaft> logger;

    public TestProposalWaitsOnSimulatedTime(ITestOutputHelper outputHelper)
    {
        ILoggerFactory loggerFactory = LoggerFactory.Create(builder =>
            builder.AddXUnit(outputHelper).SetMinimumLevel(LogLevel.Warning));

        logger = loggerFactory.CreateLogger<IRaft>();
    }

    /// <summary>
    /// A cut-off leader gets a proposal while the clock is frozen. Real time passes, longer than the
    /// proposal timeout, and the proposal stays pending. It ends with <c>ProposalTimeout</c> once the
    /// test moves the clock past the timeout.
    /// </summary>
    [Fact]
    public async Task ProposalAtALeaderWithoutQuorum_DoesNotTimeOutWhileTheClockIsFrozen()
    {
        CancellationToken cancellationToken = TestContext.Current.CancellationToken;

        await using SimulationCluster cluster = await SimulationCluster.StartAsync(
            new SimulationClusterOptions { NodeCount = 3, PartitionCount = 1, Seed = 20261209 },
            logger,
            cancellationToken);

        SimulationNode leader = await ElectAndWriteAsync(cluster, cancellationToken);

        // Shorter than the real time the test waits below. A quorum wait that measured real time
        // would answer during that wait.
        TimeSpan proposalTimeout = TimeSpan.FromMilliseconds(200);
        leader.Manager.Configuration.ProposalTimeout = proposalTimeout;

        cluster.Transport.PartitionNode(leader.Endpoint);

        long frozenAt = cluster.Clock.LogicalMilliseconds;

        Task<RaftReplicationResult> stranded = leader.Manager.ReplicateLogs(
            PartitionId, "Greeting", "Stranded"u8.ToArray(), cancellationToken: cancellationToken);

        // Settles move messages and executors but never the clock.
        for (int round = 0; round < 10 && !stranded.IsCompleted; round++)
        {
            await cluster.DrainAsync(cancellationToken);
            await Task.Delay(proposalTimeout / 4, cancellationToken);
        }

        Assert.False(stranded.IsCompleted, "The proposal ended with the simulated clock frozen.");
        Assert.Equal(frozenAt, cluster.Clock.LogicalMilliseconds);
        Assert.True(cluster.Clock.PendingDelayCount > 0, "No wait of the proposal path is pending on the simulated clock.");

        // The clock moves without a check-leader tick, so the leader keeps its role and only the
        // quorum wait can end the proposal.
        cluster.Clock.AdvanceBy((long)proposalTimeout.TotalMilliseconds);

        RaftReplicationResult answer = await stranded.WaitAsync(TimeSpan.FromSeconds(30), cancellationToken);

        Assert.Equal(RaftOperationStatus.ProposalTimeout, answer.Status);
    }

    /// <summary>
    /// A client call through <see cref="SimulationCluster.DriveAsync{T}"/> at a cut-off leader ends
    /// in steps of simulated time that the harness runs itself, because nobody else is stepping.
    /// Before the waits read the simulated clock, this call cost ten real seconds.
    /// </summary>
    [Fact]
    public async Task AStalledClientCall_StepsTheClockUntilItsOwnTimeout()
    {
        CancellationToken cancellationToken = TestContext.Current.CancellationToken;

        await using SimulationCluster cluster = await SimulationCluster.StartAsync(
            new SimulationClusterOptions { NodeCount = 3, PartitionCount = 1, Seed = 20261210 },
            logger,
            cancellationToken);

        SimulationNode leader = await ElectAndWriteAsync(cluster, cancellationToken);

        TimeSpan proposalTimeout = leader.Manager.Configuration.ProposalTimeout;

        cluster.Transport.PartitionNode(leader.Endpoint);

        long startedAt = cluster.Clock.LogicalMilliseconds;

        RaftReplicationResult answer = await cluster.DriveAsync(
            () => leader.Manager.ReplicateLogs(
                PartitionId, "Greeting", "Stranded"u8.ToArray(), cancellationToken: cancellationToken),
            cancellationToken);

        Assert.NotEqual(RaftOperationStatus.Success, answer.Status);
        Assert.True(cluster.StallSteps > 0, "The call ended without the harness stepping the clock.");

        if (answer.Status == RaftOperationStatus.ProposalTimeout)
        {
            Assert.True(
                cluster.Clock.LogicalMilliseconds - startedAt >= (long)proposalTimeout.TotalMilliseconds,
                "The proposal timed out before its timeout passed on the simulated clock.");
        }
    }

    private static async Task<SimulationNode> ElectAndWriteAsync(SimulationCluster cluster, CancellationToken cancellationToken)
    {
        SimulationNode? leader = null;

        bool elected = await cluster.RunUntilAsync(
            async () =>
            {
                leader = null;

                foreach (SimulationNode node in cluster.Nodes)
                {
                    RaftPartitionView? view = await node.GetPartitionViewAsync(PartitionId, cancellationToken);

                    if (view?.Role == RaftNodeState.Leader)
                        leader = leader is null ? node : null;
                }

                return leader is not null;
            },
            stepCount: 200,
            advanceMilliseconds: 50,
            cancellationToken);

        Assert.True(elected, "No single leader was elected within the step budget.");

        RaftReplicationResult result = await leader!.Manager.ReplicateLogs(
            PartitionId, "Greeting", "Before"u8.ToArray(), cancellationToken: cancellationToken);

        Assert.Equal(RaftOperationStatus.Success, result.Status);
        return leader;
    }
}
