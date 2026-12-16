using Kommander.Data;
using Kommander.Tests.Simulation.Cluster;
using Kommander.Tests.Simulation.Invariants;
using Microsoft.Extensions.Logging;

namespace Kommander.Tests.Simulation;

/// <summary>
/// A commit marker whose write fails, against a real three-node cluster.
///
/// <para>A commit marker is the second write of an entry: it changes the stored row from
/// <c>Proposed</c> to <c>Committed</c>. When it fails, the entry is still on that disk, and it is
/// still committed. So a lost marker must never cost the node the entry, whatever follows it: a
/// checkpoint, a compaction pass, a restart, or the death of the leader.</para>
/// </summary>
[Collection(ClusterIntegrationCollection.Name)]
[Trait("Category", "DSTSmoke")]
public sealed class TestLostCommitMarkerScenarios
{
    private const int PartitionId = 1;

    private readonly ILogger<IRaft> logger;

    private int proposals;

    public TestLostCommitMarkerScenarios(ITestOutputHelper outputHelper)
    {
        ILoggerFactory loggerFactory = LoggerFactory.Create(builder =>
            builder.AddXUnit(outputHelper).SetMinimumLevel(LogLevel.Warning));

        logger = loggerFactory.CreateLogger<IRaft>();
    }

    /// <summary>
    /// A follower loses one commit marker, a checkpoint lands above the row, and the follower then
    /// compacts or restarts. It must still apply the entry.
    ///
    /// <para><b>The defect this pins.</b> The checkpoint certified the row although the follower never
    /// learned that it was committed. A restart then put the commit index at the checkpoint, skipped
    /// the row in the replay, and told the leader that nothing was missing, so the application of
    /// that node lost the entry for good. Without the restart, the next compaction pass deleted the
    /// entry at the follower's own commit frontier (nightly DST run 49818436341).</para>
    ///
    /// <para><b>Why backfill is off while the state is built.</b> The leader repairs the lost marker
    /// on its next heartbeat, and that heartbeat races the checkpoint. The switch is read live, so the
    /// state is held, asserted, and only then handed to the repair.</para>
    /// </summary>
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task ACheckpointAboveALostMarker_CostsTheFollowerNothing(bool restart)
    {
        CancellationToken cancellationToken = TestContext.Current.CancellationToken;

        // A pass after every append, so the follower would compact as soon as a checkpoint certified
        // the prefix. The retention budget lets the leader compact below the follower's position.
        await using SimulationCluster cluster = await StartAsync(
            configuration =>
            {
                configuration.CompactEveryOperations = 1;
                configuration.CompactionLiveReplicaLagBudget = 1;
                configuration.CompactionLiveReplicaLagWindow = TimeSpan.Zero;
            },
            cancellationToken);

        ClusterInvariantRunner invariants = new();

        SimulationNode leader = await ElectAsync(cluster, not: null, cancellationToken);
        SimulationNode follower = cluster.Nodes.First(node => node != leader);

        // The leader keeps its log, so backfill can always repair the follower and no snapshot can
        // hide a lost entry.
        leader.SimulatedWal!.SetRetentionHold(PartitionId, 1);

        await ProposeAsync(leader, cancellationToken);
        await ProposeAsync(leader, cancellationToken);
        await CheckpointAsync(cluster, leader, cancellationToken);
        await ConvergeAsync(cluster, invariants, await CommitIndexAsync(leader, cancellationToken), cancellationToken);

        SetBackfill(cluster, enabled: false);

        long lostMarker = await LoseMarkersAsync(cluster, leader, [follower], cancellationToken);
        long certifiedBefore = follower.Wal.GetLastCheckpoint(PartitionId);

        await CheckpointAsync(cluster, leader, cancellationToken);
        long checkpoint = await CommitIndexAsync(leader, cancellationToken);

        // Further appends, each of which asks for a compaction pass.
        for (int round = 0; round < 6; round++)
        {
            await ProposeAsync(leader, cancellationToken);
            await StepAsync(cluster, 5, cancellationToken);
        }

        // The precondition: the follower stores the checkpoint above a row it does not know to be
        // committed, and does not certify it.
        Assert.Equal(RaftLogType.CommittedCheckpoint, RowAt(follower, checkpoint)?.Type);
        Assert.Equal(RaftLogType.Proposed, RowAt(follower, lostMarker)?.Type);
        Assert.Equal(lostMarker - 1, await CommitIndexAsync(follower, cancellationToken));
        Assert.Equal(certifiedBefore, follower.Wal.GetLastCheckpoint(PartitionId));
        Assert.DoesNotContain(lostMarker, follower.StateTransfer.GetApplied(PartitionId).Keys);

        if (restart)
        {
            await cluster.CrashNodeAsync(follower, cancellationToken);
            await cluster.RestartNodeAsync(follower, cancellationToken);

            Assert.True(
                await cluster.RunUntilAsync(
                    async () => await CommitIndexAsync(follower, cancellationToken) >= 0,
                    stepCount: 200,
                    advanceMilliseconds: 50,
                    cancellationToken),
                "The restarted follower never answered a view.");

            // Backfill is still off, so this is what the restore alone concluded.
            Assert.Equal(lostMarker - 1, await CommitIndexAsync(follower, cancellationToken));
            Assert.Equal(0, follower.SimulatedWal!.LastCheckpointRepairs);
        }

        SetBackfill(cluster, enabled: true);

        long target = await CommitIndexAsync(leader, cancellationToken);
        await ConvergeAsync(cluster, invariants, target, cancellationToken);

        await invariants.CheckConvergedAsync(cluster, PartitionId, cancellationToken);
        await AppliedStateRule.CheckAsync(cluster, PartitionId, advanceMilliseconds: 50, cancellationToken);
        Assert.Contains(lostMarker, follower.StateTransfer.GetApplied(PartitionId).Keys);
        Assert.Equal(0, leader.StateTransfer.ExportsServed);

        // The marker arrived with the repair, so the next checkpoint certifies the whole prefix and
        // compaction goes on.
        await CheckpointAsync(cluster, leader, cancellationToken);
        long next = await CommitIndexAsync(leader, cancellationToken);

        Assert.True(
            await cluster.RunUntilAsync(
                () => Task.FromResult(follower.Wal.GetLastCheckpoint(PartitionId) >= next),
                stepCount: 100,
                advanceMilliseconds: 50,
                cancellationToken),
            $"The follower's last checkpoint stays at {follower.Wal.GetLastCheckpoint(PartitionId)}, below {next}.");
    }

    /// <summary>
    /// Both followers lose the commit marker of an entry that the leader acknowledged to its client,
    /// and the leader dies. The survivors hold the entry, so the new leader must commit it.
    ///
    /// <para><b>The defect this pins.</b> A failed marker lowered the presence frontier to the entry
    /// below, as if the row were gone. The promotion gate of the new leader then found a row above its
    /// presence frontier, waited out its grace, and truncated an acknowledged write.</para>
    /// </summary>
    [Fact]
    public async Task AnAcknowledgedEntry_SurvivesTheLeader_WhenBothFollowersLostItsMarker()
    {
        CancellationToken cancellationToken = TestContext.Current.CancellationToken;

        await using SimulationCluster cluster = await StartAsync(configure: null, cancellationToken);

        ClusterInvariantRunner invariants = new();

        SimulationNode oldLeader = await ElectAsync(cluster, not: null, cancellationToken);
        List<SimulationNode> survivors = cluster.Nodes.Where(node => node != oldLeader).ToList();

        await ProposeAsync(oldLeader, cancellationToken);
        await ProposeAsync(oldLeader, cancellationToken);
        await ConvergeAsync(cluster, invariants, await CommitIndexAsync(oldLeader, cancellationToken), cancellationToken);

        // Off until the leader is dead, or its next heartbeat repairs the markers.
        SetBackfill(cluster, enabled: false);

        await LoseMarkersAsync(cluster, oldLeader, survivors, cancellationToken);
        long acknowledged = await CommitIndexAsync(oldLeader, cancellationToken);

        foreach (SimulationNode survivor in survivors)
        {
            Assert.True(await CommitIndexAsync(survivor, cancellationToken) < acknowledged);
            Assert.NotNull(RowAt(survivor, acknowledged));
        }

        await cluster.CrashNodeAsync(oldLeader, cancellationToken);
        SetBackfill(cluster, enabled: true);

        SimulationNode newLeader = await ElectAsync(cluster, not: oldLeader, cancellationToken);
        await ProposeAsync(newLeader, cancellationToken);
        await ConvergeAsync(cluster, invariants, await CommitIndexAsync(newLeader, cancellationToken), cancellationToken);

        foreach (SimulationNode survivor in survivors)
        {
            IReadOnlyDictionary<long, SimulatedPartitionStateTransfer.AppliedEntry> applied =
                survivor.StateTransfer.GetApplied(PartitionId);

            foreach ((long id, SimulatedPartitionStateTransfer.AppliedEntry entry) in oldLeader.StateTransfer.GetApplied(PartitionId))
            {
                Assert.True(applied.TryGetValue(id, out SimulatedPartitionStateTransfer.AppliedEntry held), $"{survivor.Endpoint} never applied {id}.");
                Assert.True(entry == held, $"{survivor.Endpoint} applied another entry at {id}: an acknowledged write was replaced.");
            }
        }

        await cluster.RestartNodeAsync(oldLeader, cancellationToken);
        await ConvergeAsync(cluster, invariants, await CommitIndexAsync(newLeader, cancellationToken), cancellationToken);
        await invariants.CheckConvergedAsync(cluster, PartitionId, cancellationToken);
        await AppliedStateRule.CheckAsync(cluster, PartitionId, advanceMilliseconds: 50, cancellationToken);
    }

    /// <summary>
    /// A leader whose own commit marker failed writes it again after the next successful write.
    ///
    /// <para>Nobody sends a leader its own entries, so without this the row stays <c>Proposed</c> for
    /// the rest of its term. The leader's last checkpoint could then not rise, its log would never be
    /// compacted, and it could not send the entry to a follower that lacks it.</para>
    /// </summary>
    [Fact]
    public async Task ALeaderThatLostItsOwnMarker_WritesItAgain_AndItsCheckpointRises()
    {
        CancellationToken cancellationToken = TestContext.Current.CancellationToken;

        await using SimulationCluster cluster = await StartAsync(configure: null, cancellationToken);

        ClusterInvariantRunner invariants = new();

        SimulationNode leader = await ElectAsync(cluster, not: null, cancellationToken);

        await ProposeAsync(leader, cancellationToken);
        await ConvergeAsync(cluster, invariants, await CommitIndexAsync(leader, cancellationToken), cancellationToken);

        leader.SimulatedWal!.FailNextUnsyncedWrites(1, PartitionId);

        for (int round = 0; round < 12 && leader.SimulatedWal.HasWriteFault; round++)
        {
            await ProposeAsync(leader, cancellationToken);
            await cluster.RunUntilAsync(
                () => Task.FromResult(!leader.SimulatedWal.HasWriteFault),
                stepCount: 10,
                advanceMilliseconds: 50,
                cancellationToken);
        }

        Assert.False(leader.SimulatedWal.HasWriteFault, "The leader never lost a commit marker.");
        Assert.Contains(
            leader.Wal.ReadLogsRange(PartitionId, 0),
            log => log.Type is RaftLogType.Proposed or RaftLogType.ProposedCheckpoint);

        // One checkpoint and nothing after it: the marker must be in the log before the checkpoint's
        // own, or the checkpoint is withheld.
        await CheckpointAsync(cluster, leader, cancellationToken);
        long checkpoint = await CommitIndexAsync(leader, cancellationToken);

        Assert.True(
            await cluster.RunUntilAsync(
                () => Task.FromResult(leader.Wal.GetLastCheckpoint(PartitionId) >= checkpoint),
                stepCount: 100,
                advanceMilliseconds: 50,
                cancellationToken),
            $"The leader's last checkpoint stays at {leader.Wal.GetLastCheckpoint(PartitionId)}, below {checkpoint}: " +
            string.Join(",", leader.Wal.ReadLogsRange(PartitionId, 0).Select(log => $"{log.Id}:{log.Type}")));

        await ConvergeAsync(cluster, invariants, checkpoint, cancellationToken);
        await invariants.CheckConvergedAsync(cluster, PartitionId, cancellationToken);
        await AppliedStateRule.CheckAsync(cluster, PartitionId, advanceMilliseconds: 50, cancellationToken);
    }

    // ── Helpers ───────────────────────────────────────────────────────────

    /// <summary>
    /// Makes each follower lose one commit marker, and returns the lowest id that one of them holds
    /// without its marker.
    ///
    /// <para>One entry at a time. A marker that shares its group commit with the next entry is written
    /// with that entry's fsync, so it is not an unsynced write and the fault does not take it. Such a
    /// round commits normally, and the next one tries again.</para>
    /// </summary>
    private async Task<long> LoseMarkersAsync(
        SimulationCluster cluster,
        SimulationNode leader,
        List<SimulationNode> followers,
        CancellationToken cancellationToken)
    {
        foreach (SimulationNode follower in followers)
            follower.SimulatedWal!.FailNextUnsyncedWrites(1, PartitionId);

        for (int round = 0; round < 12 && followers.Any(follower => follower.SimulatedWal!.HasWriteFault); round++)
        {
            await ProposeAsync(leader, cancellationToken);
            long written = await CommitIndexAsync(leader, cancellationToken);

            await cluster.RunUntilAsync(
                async () =>
                {
                    foreach (SimulationNode follower in followers)
                    {
                        if (follower.SimulatedWal!.HasWriteFault
                            && await CommitIndexAsync(follower, cancellationToken) < written)
                            return false;
                    }

                    return true;
                },
                stepCount: 20,
                advanceMilliseconds: 50,
                cancellationToken);
        }

        long lowest = long.MaxValue;
        foreach (SimulationNode follower in followers)
        {
            Assert.False(follower.SimulatedWal!.HasWriteFault, $"{follower.Endpoint} never lost a commit marker.");

            // The frontier drops when the failed completion reaches the partition, after the fault is consumed.
            Assert.True(
                await cluster.RunUntilAsync(
                    async () => await CommitIndexAsync(follower, cancellationToken)
                                < await CommitIndexAsync(leader, cancellationToken),
                    stepCount: 20,
                    advanceMilliseconds: 50,
                    cancellationToken),
                $"{follower.Endpoint} lost a marker and still reports the entry as committed.");

            lowest = Math.Min(lowest, await CommitIndexAsync(follower, cancellationToken) + 1);
        }

        return lowest;
    }

    private Task<SimulationCluster> StartAsync(Action<RaftConfiguration>? configure, CancellationToken cancellationToken) =>
        SimulationCluster.StartAsync(
            new SimulationClusterOptions
            {
                NodeCount = 3,
                PartitionCount = 1,
                Seed = 20260903,
                ConfigureNode = configure,
            },
            logger,
            cancellationToken);

    /// <summary>Turns every backfill trigger on or off on all nodes. The library reads it live.</summary>
    private static void SetBackfill(SimulationCluster cluster, bool enabled)
    {
        foreach (SimulationNode node in cluster.Nodes)
            node.Manager.Configuration.BackfillEnabled = enabled;
    }

    private static RaftLog? RowAt(SimulationNode node, long index) =>
        node.Wal.ReadLogsRange(PartitionId, index, 1).FirstOrDefault(log => log.Id == index);

    private static Task StepAsync(SimulationCluster cluster, int steps, CancellationToken cancellationToken) =>
        cluster.RunUntilAsync(() => Task.FromResult(false), steps, advanceMilliseconds: 50, cancellationToken);

    private static async Task<long> CommitIndexAsync(SimulationNode node, CancellationToken cancellationToken)
    {
        RaftPartitionView? view = await node.GetPartitionViewAsync(PartitionId, cancellationToken);
        return view?.CommitIndex ?? -1;
    }

    /// <summary>
    /// Each entry carries a payload of its own. Two entries with one payload at one index look equal,
    /// and a lost entry whose index a later one took would then pass for the entry itself.
    /// </summary>
    private async Task ProposeAsync(SimulationNode leader, CancellationToken cancellationToken)
    {
        RaftReplicationResult result = await leader.Manager.ReplicateLogs(
            PartitionId, "Greeting", BitConverter.GetBytes(++proposals), cancellationToken: cancellationToken);

        Assert.Equal(RaftOperationStatus.Success, result.Status);
    }

    /// <summary>Started and then stepped: a checkpoint needs a quorum, and a plain await would stop the harness.</summary>
    private static async Task CheckpointAsync(
        SimulationCluster cluster, SimulationNode leader, CancellationToken cancellationToken)
    {
        Task<RaftReplicationResult> checkpoint = leader.Manager.ReplicateCheckpoint(PartitionId, cancellationToken);

        await cluster.RunUntilAsync(
            () => Task.FromResult(checkpoint.IsCompleted),
            stepCount: 40,
            advanceMilliseconds: 50,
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
                stepCount: 400,
                advanceMilliseconds: 50,
                cancellationToken),
            $"The running nodes did not all commit up to {index}.");
    }

    private static async Task<SimulationNode> ElectAsync(
        SimulationCluster cluster, SimulationNode? not, CancellationToken cancellationToken)
    {
        SimulationNode? leader = null;

        // Long enough for the 30 seconds a promotion can wait before it truncates a tail, so a run that
        // loses an entry there still elects, and fails on the entry and not here.
        await cluster.RunUntilAsync(
            async () =>
            {
                foreach (SimulationNode node in cluster.Nodes.Where(node => node.HasLiveManager && node != not))
                {
                    RaftPartitionView? view = await node.GetPartitionViewAsync(PartitionId, cancellationToken);
                    if (view?.Role == RaftNodeState.Leader)
                    {
                        leader = node;
                        return true;
                    }
                }

                return false;
            },
            stepCount: 1600,
            advanceMilliseconds: 50,
            cancellationToken);

        Assert.NotNull(leader);
        return leader;
    }
}
