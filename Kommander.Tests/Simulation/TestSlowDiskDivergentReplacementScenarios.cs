using System.Text;
using Kommander.Data;
using Kommander.Tests.Simulation.Cluster;
using Kommander.Tests.Simulation.Invariants;
using Microsoft.Extensions.Logging;

namespace Kommander.Tests.Simulation;

/// <summary>
/// A deposed leader's uncommitted tail is replaced by the new leader's committed rows while the
/// deposed node's disk is slow. Found by the Kahuna simulation seed search (seed 906), on the first
/// day Kahuna set its simulated logs to <see cref="SimulatedWriteLatencyMode.Blocking"/>.
///
/// <para><b>The defect.</b> The follower's published commit index (what
/// <see cref="IRaft.GetCommitIndex"/> and the partition view return) is the high-water mark of the
/// protocol commit frontier and the durable presence frontier. The protocol frontier advances when
/// a write is queued. The durable presence frontier counts a row by its id, so the deposed term's
/// rows kept it above their ids. When the replacement rows were queued, the minimum of the two
/// covered the old rows, and the node published an index over a row of another term for the whole
/// time the replacement waited on the disk. An observer that reads rows up to the published index
/// read the deposed entry.</para>
///
/// <para><b>Why only a blocking store shows it.</b> With the logical latency a queued write lands at
/// once, so the window has no length. A blocking store holds a sync write for its latency on the
/// simulated clock, as a real disk does, and the replacement batch is a sync write: it carries rows
/// the node never held.</para>
///
/// <para><b>Why a fixed scenario.</b> The state needs a cut leader with unreplicated proposals, a
/// new leader that commits over them, and a slow disk on the cut leader before it hears from the
/// new leader. The per-step rule that compares a follower's proposed rows under its commit index
/// with the committed history now makes the state a failure wherever the search reaches it; this
/// scenario reaches it on every run.</para>
/// </summary>
[Collection(ClusterIntegrationCollection.Name)]
[Trait("Category", "DSTSmoke")]
public sealed class TestSlowDiskDivergentReplacementScenarios
{
    private const int PartitionId = 1;

    /// <summary>Proposals the cut leader writes alone: the rows the new term replaces.</summary>
    private const int TailLength = 2;

    /// <summary>Writes the new leader commits, more than the tail so the replacement covers all of it.</summary>
    private const int NewTermWrites = 4;

    /// <summary>Four steps of 50 ms, so the replacement still waits at several step boundaries.</summary>
    private const long SlowWriteMilliseconds = 200;

    private readonly ILogger<IRaft> logger;
    private readonly ITestOutputHelper output;

    public TestSlowDiskDivergentReplacementScenarios(ITestOutputHelper outputHelper)
    {
        ILoggerFactory loggerFactory = LoggerFactory.Create(builder =>
            builder.AddXUnit(outputHelper).SetMinimumLevel(LogLevel.Warning));

        logger = loggerFactory.CreateLogger<IRaft>();
        output = outputHelper;
    }

    /// <summary>
    /// While the deposed node holds its old row at the first replaced id, its published commit index
    /// stays below that id, at every step, and the per-step invariants hold. Once the replacement
    /// lands, the index covers the ids and the rows match the new leader's rows.
    ///
    /// <para>Each step reads the view before the row. The published index covers an id only after
    /// the write that replaced the row completed, so with the fix a view that covers the id is
    /// always followed by a row of the new term. Without the fix the view covers the id while the
    /// replacement waits, and the row read after it is still the old one.</para>
    /// </summary>
    [Fact]
    public async Task ADeposedLeadersTail_IsNotPublished_WhileItsReplacementWaitsOnTheDisk()
    {
        CancellationToken cancellationToken = TestContext.Current.CancellationToken;

        await using SimulationCluster cluster = await SimulationCluster.StartAsync(
            new SimulationClusterOptions
            {
                NodeCount = 3,
                PartitionCount = 1,
                Seed = 20261213,
                WalWriteLatencyMode = SimulatedWriteLatencyMode.Blocking,
            },
            logger,
            cancellationToken);

        SimulatedTransport transport = cluster.Transport;
        ClusterInvariantRunner invariants = new();

        SimulationNode oldLeader = await LeaderFromViewsAsync(cluster, cancellationToken);

        RaftReplicationResult first = await cluster.DriveAsync(
            () => oldLeader.Manager.ReplicateLogs(PartitionId, "Greeting", "first"u8.ToArray(), cancellationToken: cancellationToken),
            cancellationToken);

        Assert.Equal(RaftOperationStatus.Success, first.Status);
        await ConvergeAsync(cluster, invariants, first.LogIndex, cancellationToken);

        long oldTerm = (await ViewOfAsync(cluster, oldLeader, cancellationToken))!.Term;
        long prefix = MaxLogId(cluster, oldLeader);
        long firstReplaced = prefix + 1;
        List<SimulationNode> others = cluster.Nodes.Where(node => node != oldLeader).ToList();

        // 1. Cut the leader off and give it proposals only it can write.
        transport.PartitionNode(oldLeader.Endpoint);

        List<Task<RaftReplicationResult>> tailWrites = [];
        for (int index = 0; index < TailLength; index++)
        {
            byte[] payload = Encoding.UTF8.GetBytes($"orphan-{index}");
            tailWrites.Add(oldLeader.Manager.ReplicateLogs(PartitionId, "OrphanedTail", payload, cancellationToken: cancellationToken));
        }

        Assert.True(
            await cluster.RunUntilAsync(
                () => Task.FromResult(MaxLogId(cluster, oldLeader) >= prefix + TailLength),
                stepCount: 60,
                advanceMilliseconds: 50,
                cancellationToken),
            $"The cut leader did not write its {TailLength} proposals locally within 60 steps " +
            $"(max log id {MaxLogId(cluster, oldLeader)}, prefix {prefix}).");

        SimulationNode newLeader;
        long lastNewTermIndex = -1;

        try
        {
            // 2. The other two elect a leader of a newer term, which commits over the tail.
            newLeader = await ElectOnAsync(cluster, others, oldTerm, cancellationToken);

            for (int index = 0; index < NewTermWrites; index++)
            {
                byte[] payload = Encoding.UTF8.GetBytes($"new-term-{index}");
                RaftReplicationResult write = await cluster.DriveAsync(
                    () => newLeader.Manager.ReplicateLogs(PartitionId, "NewTerm", payload, cancellationToken: cancellationToken),
                    cancellationToken);

                Assert.Equal(RaftOperationStatus.Success, write.Status);
                lastNewTermIndex = write.LogIndex;
            }
        }
        finally
        {
            // 3. The cut leader's disk turns slow before it hears from the new leader, so the write
            //    that replaces its tail waits on the clock.
            oldLeader.SimulatedWal!.WriteLatencyMilliseconds = SlowWriteMilliseconds;
            transport.HealPartition(oldLeader.Endpoint);
        }

        RaftLog? tailRow = RowAt(oldLeader, firstReplaced);
        Assert.True(
            tailRow is { Type: RaftLogType.Proposed } && tailRow.Term == oldTerm,
            $"Precondition: the cut leader must hold its own term-{oldTerm} proposal at {firstReplaced}, " +
            $"not {(tailRow is null ? "nothing" : $"term {tailRow.Term} {tailRow.Type}")}.");
        Assert.True(lastNewTermIndex >= prefix + TailLength, "Precondition: the new term must commit over the whole tail.");

        // 4. Step until the deposed node holds the new term at the first replaced id and has
        //    published every new-term write. At every step before that, it must not publish an
        //    index over the old row.
        int stepsWithOldRowWhileWriteWaited = 0;
        long highestPublishedOverOldRow = -1;

        bool replaced = await cluster.RunUntilAsync(
            async () =>
            {
                RaftPartitionView? view = await ViewOfAsync(cluster, oldLeader, cancellationToken);
                RaftLog? row = RowAt(oldLeader, firstReplaced);
                bool holdsOldRow = row is not null && row.Term == oldTerm;

                if (view is not null && holdsOldRow)
                {
                    highestPublishedOverOldRow = Math.Max(highestPublishedOverOldRow, view.CommitIndex);

                    Assert.True(
                        view.CommitIndex < firstReplaced,
                        $"Step {cluster.StepNumber}: '{oldLeader.Endpoint}' published commit index {view.CommitIndex} " +
                        $"while it held its term-{oldTerm} row at {firstReplaced}; a write waits on the disk: " +
                        $"{oldLeader.HasWriteWaitingOnClock}. {await DescribeAsync(cluster, cancellationToken)}");

                    if (oldLeader.HasWriteWaitingOnClock)
                        stepsWithOldRowWhileWriteWaited++;
                }

                await invariants.CheckAsync(cluster, PartitionId, cancellationToken);

                return view is not null
                       && row is not null
                       && row.Term > oldTerm
                       && view.CommitIndex >= lastNewTermIndex;
            },
            stepCount: 400,
            advanceMilliseconds: 50,
            cancellationToken);

        output.WriteLine(
            $"prefix {prefix}, old term {oldTerm}, last new-term index {lastNewTermIndex}; steps with the old row while a write " +
            $"waited: {stepsWithOldRowWhileWriteWaited}; highest index published over the old row: {highestPublishedOverOldRow}");

        Assert.True(replaced, $"The deposed node's tail was not replaced and published. {await DescribeAsync(cluster, cancellationToken)}");

        // The scenario reached the window it exists for: a write waited on the disk while the
        // node still held its old row.
        Assert.True(
            stepsWithOldRowWhileWriteWaited > 0,
            "No step saw the old row while a write waited on the disk, so the replacement did not wait.");
        Assert.True(oldLeader.SimulatedWal!.Counters.SyncWritesWaited > 0, "No sync write waited, so the disk was not slow.");

        // 5. The rows the deposed node now publishes are the new leader's rows.
        RaftPartitionView? deposed = await ViewOfAsync(cluster, oldLeader, cancellationToken);
        Assert.NotNull(deposed);

        Dictionary<long, RaftLog> leaderRows = newLeader.Wal.ReadLogsRange(PartitionId, firstReplaced, NewTermWrites + TailLength + 4)
            .ToDictionary(log => log.Id);

        foreach (RaftLog row in oldLeader.Wal.ReadLogsRange(PartitionId, firstReplaced, NewTermWrites + TailLength + 4))
        {
            if (row.Id > deposed.CommitIndex)
                continue;

            Assert.True(leaderRows.TryGetValue(row.Id, out RaftLog? leaderRow), $"The new leader holds no row at {row.Id}.");
            Assert.Equal(leaderRow.Term, row.Term);
            Assert.Equal(leaderRow.LogType, row.LogType);
            Assert.Equal(leaderRow.LogData, row.LogData);
        }

        // 6. The orphaned proposals were never acknowledged, and the cluster converges.
        Assert.True(
            await cluster.RunUntilAsync(
                () => Task.FromResult(tailWrites.All(write => write.IsCompleted)),
                stepCount: 200,
                advanceMilliseconds: 50,
                cancellationToken),
            "The proposals at the cut leader never answered.");

        foreach (Task<RaftReplicationResult> write in tailWrites)
            Assert.NotEqual(RaftOperationStatus.Success, (await write).Status);

        await ConvergeAsync(cluster, invariants, lastNewTermIndex, cancellationToken);
        await invariants.CheckConvergedAsync(cluster, PartitionId, cancellationToken);
    }

    // ── Helpers ───────────────────────────────────────────────────────────

    private static RaftLog? RowAt(SimulationNode node, long id) =>
        node.Wal.ReadLogsRange(PartitionId, id, 1).FirstOrDefault(log => log.Id == id);

    private static long MaxLogId(SimulationCluster cluster, SimulationNode node) =>
        cluster.GetWalSnapshots().TryGetValue(node.Endpoint, out SimulatedWalSnapshot? snapshot)
            ? snapshot.Partition(PartitionId)?.MaxLogId ?? -1
            : -1;

    /// <summary>
    /// One node's view, read through the cluster. A direct read of one node does not step the
    /// clock, and on a blocking disk that read can wait for a step.
    /// </summary>
    private static async Task<RaftPartitionView?> ViewOfAsync(
        SimulationCluster cluster,
        SimulationNode node,
        CancellationToken cancellationToken)
    {
        IReadOnlyList<RaftPartitionView> views = await cluster.GetPartitionViewsAsync(PartitionId, cancellationToken);
        return views.FirstOrDefault(view => string.Equals(view.Endpoint, node.Endpoint, StringComparison.Ordinal));
    }

    private static async Task<string> DescribeAsync(SimulationCluster cluster, CancellationToken cancellationToken)
    {
        IReadOnlyList<RaftPartitionView> views = await cluster.GetPartitionViewsAsync(PartitionId, cancellationToken);
        List<string> lines = [];

        foreach (SimulationNode node in cluster.Nodes)
        {
            RaftPartitionView? view = views.FirstOrDefault(candidate => candidate.Endpoint == node.Endpoint);

            string entries = string.Join(
                ",",
                node.Wal.ReadLogsRange(PartitionId, 0).TakeLast(8).Select(log => $"{log.Id}:t{log.Term}:{log.Type}"));

            lines.Add($"{node.Endpoint} {node.LifecycleStatus} role={view?.Role} term={view?.Term} leader={view?.Leader} " +
                      $"commit={view?.CommitIndex} waiting={node.HasWriteWaitingOnClock} tail=[{entries}]");
        }

        return string.Join(" | ", lines);
    }

    /// <summary>Waits for exactly one leader, reading every node through the cluster only.</summary>
    private static async Task<SimulationNode> LeaderFromViewsAsync(
        SimulationCluster cluster,
        CancellationToken cancellationToken)
    {
        string? leader = null;

        bool elected = await cluster.RunUntilAsync(
            async () =>
            {
                IReadOnlyList<RaftPartitionView> views = await cluster.GetPartitionViewsAsync(PartitionId, cancellationToken);
                List<RaftPartitionView> leaders = views.Where(view => view.Role == RaftNodeState.Leader).ToList();
                leader = leaders.Count == 1 ? leaders[0].Endpoint : null;
                return leader is not null;
            },
            stepCount: 300,
            advanceMilliseconds: 50,
            cancellationToken);

        Assert.True(elected, "No single leader was elected within the step budget.");

        return cluster.Nodes.Single(node => node.Endpoint == leader);
    }

    /// <summary>Waits until one of <paramref name="candidates"/> leads in a term above <paramref name="aboveTerm"/>.</summary>
    private static async Task<SimulationNode> ElectOnAsync(
        SimulationCluster cluster,
        IReadOnlyList<SimulationNode> candidates,
        long aboveTerm,
        CancellationToken cancellationToken)
    {
        SimulationNode? winner = null;

        bool elected = await cluster.RunUntilAsync(
            async () =>
            {
                foreach (SimulationNode node in candidates)
                {
                    RaftPartitionView? view = await node.GetPartitionViewAsync(PartitionId, cancellationToken);

                    if (view is { Role: RaftNodeState.Leader } && view.Term > aboveTerm)
                    {
                        winner = node;
                        return true;
                    }
                }

                return false;
            },
            stepCount: 400,
            advanceMilliseconds: 50,
            cancellationToken);

        Assert.True(
            elected,
            $"Neither {string.Join(" nor ", candidates.Select(node => node.Endpoint))} was elected within 400 steps.");

        return winner!;
    }

    private static async Task ConvergeAsync(
        SimulationCluster cluster,
        ClusterInvariantRunner invariants,
        long index,
        CancellationToken cancellationToken)
    {
        bool converged = await cluster.RunUntilAsync(
            async () =>
            {
                await invariants.CheckAsync(cluster, PartitionId, cancellationToken);

                IReadOnlyList<RaftPartitionView> views = await cluster.GetPartitionViewsAsync(PartitionId, cancellationToken);
                int live = cluster.Nodes.Count(node => node.HasLiveManager);

                return views.Count == live
                       && views.All(view => view.CommitIndex >= index)
                       && views.Select(view => view.CommitIndex).Distinct().Count() == 1;
            },
            stepCount: 600,
            advanceMilliseconds: 50,
            cancellationToken);

        Assert.True(converged, $"The cluster did not converge at or above {index} on every live node. {await DescribeAsync(cluster, cancellationToken)}");
    }
}
