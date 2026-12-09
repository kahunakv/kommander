using Kommander.Data;

namespace Kommander.Simulation.Tests;

/// <summary>
/// A consumer builds a three-node cluster from the package and drives it through the public
/// driver, with no internal member of Kommander.
///
/// <para>The second test is the acceptance for simulated time on the proposal path. A leader cut off
/// from its quorum gets a proposal while the clock is frozen. Real time passes, longer than the
/// proposal timeout, and the proposal stays pending: every wait that could end it reads the
/// simulated clock. It ends only when the test moves the clock.</para>
/// </summary>
public sealed class TestConsumerCluster
{
    private const int PartitionId = 1;

    [Fact]
    public async Task ThreeNodes_ElectAndCommit_ThroughThePublicDriver()
    {
        CancellationToken cancellationToken = TestContext.Current.CancellationToken;

        await using ConsumerCluster cluster = await ConsumerCluster.StartAsync(3, seed: 7, cancellationToken);

        Assert.All(cluster.Managers, manager => Assert.True(manager.SchedulingDriver.IsDriven));

        RaftManager leader = await ElectAsync(cluster, cancellationToken);

        RaftReplicationResult result = await cluster.DriveAsync(
            leader.ReplicateLogs(PartitionId, "Greeting", "Hello"u8.ToArray(), cancellationToken: cancellationToken),
            advanceMilliseconds: 50,
            maxSteps: 100,
            cancellationToken);

        Assert.True(result.Success, $"The write was answered {result.Status}.");
        Assert.True(result.LogIndex > 0);
        Assert.True(cluster.Clock.ReadCount > 0, "The nodes never read the simulated clock.");
    }

    [Fact]
    public async Task ProposalAtALeaderWithoutQuorum_EndsOnlyWhenSimulatedTimeMoves()
    {
        CancellationToken cancellationToken = TestContext.Current.CancellationToken;

        await using ConsumerCluster cluster = await ConsumerCluster.StartAsync(3, seed: 11, cancellationToken);

        RaftManager leader = await ElectAsync(cluster, cancellationToken);

        RaftReplicationResult first = await cluster.DriveAsync(
            leader.ReplicateLogs(PartitionId, "Greeting", "Before"u8.ToArray(), cancellationToken: cancellationToken),
            advanceMilliseconds: 50,
            maxSteps: 100,
            cancellationToken);

        Assert.True(first.Success, $"The healthy write was answered {first.Status}.");

        // Shorter than the real time the test waits below. A quorum wait that measured real time
        // would answer ProposalTimeout during that wait.
        TimeSpan proposalTimeout = TimeSpan.FromMilliseconds(200);
        leader.Configuration.ProposalTimeout = proposalTimeout;

        cluster.Transport.PartitionNode(leader.GetLocalEndpoint());

        long frozenAt = cluster.Clock.LogicalMilliseconds;

        Task<RaftReplicationResult> stranded = leader.ReplicateLogs(
            PartitionId, "Greeting", "Stranded"u8.ToArray(), cancellationToken: cancellationToken);

        // At least 300 rounds with a real millisecond each: well past the proposal timeout in real
        // time, with the simulated clock frozen.
        bool endedWhileFrozen = await cluster.DriveWithoutTimeAsync(stranded, rounds: 300, cancellationToken);

        Assert.False(endedWhileFrozen, $"The proposal ended with the clock frozen: {(stranded.IsCompleted ? stranded.Result.Status : default)}.");
        Assert.Equal(frozenAt, cluster.Clock.LogicalMilliseconds);
        Assert.True(cluster.Clock.PendingDelayCount > 0, "No wait of the proposal path is pending on the simulated clock.");

        // No check-leader tick: the leader keeps its role, so the only thing that can end the
        // proposal is the quorum wait.
        cluster.Clock.AdvanceBy((long)proposalTimeout.TotalMilliseconds);

        Assert.True(
            await cluster.DriveWithoutTimeAsync(stranded, rounds: 1_000, cancellationToken),
            "The proposal did not end after the clock moved past its timeout.");

        RaftReplicationResult answer = await stranded;

        Assert.Equal(RaftOperationStatus.ProposalTimeout, answer.Status);
        Assert.True(cluster.Clock.CompletedDelayCount > 0);
    }

    private static async Task<RaftManager> ElectAsync(ConsumerCluster cluster, CancellationToken cancellationToken)
    {
        for (int step = 0; step < 200; step++)
        {
            RaftManager? leader = await cluster.FindLeaderAsync(PartitionId, cancellationToken);

            if (leader is not null)
                return leader;

            await cluster.StepAsync(50, cancellationToken);
        }

        throw new InvalidOperationException("No leader was elected within 200 steps.");
    }
}
