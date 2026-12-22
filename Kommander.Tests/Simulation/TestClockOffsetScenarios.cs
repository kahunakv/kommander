using System.Diagnostics.Metrics;
using Kommander.Data;
using Kommander.Diagnostics;
using Kommander.Tests.Simulation.Cluster;
using Kommander.Tests.Simulation.Invariants;
using Microsoft.Extensions.Logging;

namespace Kommander.Tests.Simulation;

/// <summary>
/// One node with the wrong wall clock, against a real cluster.
///
/// <para><b>Why these exist.</b> A Raft message carries the clock of its sender and the receiver merges
/// it. A node with a fast wall clock moved the hybrid logical clock (HLC) of every node, with no limit and
/// no report, and a clock that moved forward never comes back. The application then measures its TTLs and
/// leases with a clock that stands still.</para>
///
/// <para><b>What moves and what does not.</b> A scenario steps the wall clock of one node
/// (<see cref="SimulatedWallClock"/>). The election timeouts read the tick source, which stays right on
/// every node, as the monotonic clock of a real machine does.</para>
/// </summary>
[Collection(ClusterIntegrationCollection.Name)]
[Trait("Category", "DSTSmoke")]
public sealed class TestClockOffsetScenarios
{
    private const int PartitionId = 1;

    private const long StepMs = 50;

    private static readonly TimeSpan Limit = TimeSpan.FromSeconds(15);

    private static readonly TimeSpan Month = TimeSpan.FromDays(30);

    /// <summary>The bound of rule <c>hlc-lead-bounded</c> for <see cref="Limit"/>.</summary>
    private static readonly long BoundMs = (long)Limit.TotalMilliseconds + RaftWriteAhead.HlcFloorSlackMs;

    private readonly CapturingLogger logger;

    public TestClockOffsetScenarios(ITestOutputHelper outputHelper)
    {
        ILoggerFactory loggerFactory = LoggerFactory.Create(builder =>
            builder.AddXUnit(outputHelper).SetMinimumLevel(LogLevel.Warning));

        logger = new CapturingLogger(loggerFactory.CreateLogger<IRaft>());
    }

    // ── The limit ─────────────────────────────────────────────────────────

    /// <summary>
    /// A leader whose clock jumps 30 days ahead does not move the clock of the other two. They refuse its
    /// heartbeats, elect a leader between them, and commit writes. No clock is measured in this run, so
    /// the refusals alone carry it: the fast node never learns that its clock is wrong.
    /// </summary>
    [Fact]
    public async Task AFastLeader_WithTheLimit_MovesNoClock_AndTheOthersElectAndCommit()
    {
        CancellationToken cancellationToken = TestContext.Current.CancellationToken;
        using RefusalCounter refusals = new();

        await using SimulationCluster cluster = await StartAsync(3, Limit, modelPings: false, cancellationToken);
        ClusterInvariantRunner invariants = new();

        SimulationNode fast = await ElectAsync(cluster, invariants, except: null, cancellationToken);
        await ProposeAsync(cluster, fast, count: 3, cancellationToken);

        fast.WallClock.JumpTo(Month);

        SimulationNode leader = await ElectAsync(cluster, invariants, except: fast, cancellationToken);
        await ProposeAsync(cluster, leader, count: 3, cancellationToken);
        await StepAsync(cluster, invariants, steps: 40, cancellationToken);

        foreach (SimulationNode healthy in cluster.Nodes.Where(node => node != fast))
            Assert.InRange(healthy.HlcLeadMilliseconds, 0, BoundMs);

        Assert.True(invariants.HlcLeadsJudged > 0, "The rule about the HLC lead never ran.");
        Assert.True(refusals.CountFor("append", fast.Endpoint) > 0, $"No append was refused. Counted: {refusals.Describe()}");

        // The fast node is a follower again and holds everything the others committed.
        await ConvergeAsync(cluster, invariants, cancellationToken);
    }

    /// <summary>
    /// The same jump with the limit off, which is the behavior of every version before the limit:
    /// every clock moves 30 days. This is the control for the test above. Without it, that test could pass
    /// because the jump never reached a message.
    /// </summary>
    [Fact]
    public async Task AFastLeader_WithoutTheLimit_MovesEveryClock()
    {
        CancellationToken cancellationToken = TestContext.Current.CancellationToken;
        using RefusalCounter refusals = new();

        await using SimulationCluster cluster = await StartAsync(3, TimeSpan.Zero, modelPings: false, cancellationToken);
        ClusterInvariantRunner invariants = new();

        SimulationNode fast = await ElectAsync(cluster, invariants, except: null, cancellationToken);
        fast.WallClock.JumpTo(Month);
        await StepAsync(cluster, invariants, steps: 10, cancellationToken);

        foreach (SimulationNode healthy in cluster.Nodes.Where(node => node != fast))
            Assert.True(healthy.HlcLeadMilliseconds > TimeSpan.FromDays(29).TotalMilliseconds, $"{healthy.Endpoint} leads by {healthy.HlcLeadMilliseconds} ms.");

        Assert.Equal(0, refusals.Total);
    }

    /// <summary>
    /// A follower that is 30 days ahead costs the cluster nothing: the leader stays, in the same term, and
    /// writes commit. A follower merges only the leader's timestamps and answers with them, so its own
    /// clock never reaches the leader.
    /// </summary>
    [Fact]
    public async Task AFastFollower_WithTheLimit_LeavesTheLeaderInPlace()
    {
        CancellationToken cancellationToken = TestContext.Current.CancellationToken;

        await using SimulationCluster cluster = await StartAsync(3, Limit, modelPings: false, cancellationToken);
        ClusterInvariantRunner invariants = new();

        SimulationNode leader = await ElectAsync(cluster, invariants, except: null, cancellationToken);
        SimulationNode fast = cluster.Nodes.First(node => node != leader);
        long term = await TermAsync(leader, cancellationToken);

        fast.WallClock.JumpTo(Month);
        await ProposeAsync(cluster, leader, count: 3, cancellationToken);
        await StepAsync(cluster, invariants, steps: 60, cancellationToken);

        Assert.Same(leader, await ElectAsync(cluster, invariants, except: null, cancellationToken));
        Assert.Equal(term, await TermAsync(leader, cancellationToken));
        Assert.All(cluster.Nodes.Where(node => node != fast), node => Assert.InRange(node.HlcLeadMilliseconds, 0, BoundMs));

        await ConvergeAsync(cluster, invariants, cancellationToken);
    }

    /// <summary>
    /// A follower whose clock is 30 days behind sees every message of the leader far in its future. It
    /// refuses them all, so its election timeout expires again and again. The pre-vote holds it: the other
    /// follower hears the leader and denies the probe, so the term never moves and the leader stays. After
    /// the correction the follower catches up.
    /// </summary>
    [Fact]
    public async Task ASlowFollower_CampaignsWithoutEnd_AndThePreVoteHoldsIt()
    {
        CancellationToken cancellationToken = TestContext.Current.CancellationToken;
        using RefusalCounter refusals = new();

        await using SimulationCluster cluster = await StartAsync(3, Limit, modelPings: false, cancellationToken);
        ClusterInvariantRunner invariants = new();

        SimulationNode leader = await ElectAsync(cluster, invariants, except: null, cancellationToken);
        SimulationNode slow = cluster.Nodes.First(node => node != leader);
        long term = await TermAsync(leader, cancellationToken);

        slow.WallClock.JumpTo(-Month);

        // 200 steps are ten simulated seconds, more than forty election timeouts.
        await StepAsync(cluster, invariants, steps: 200, cancellationToken);
        await ProposeAsync(cluster, leader, count: 3, cancellationToken);

        Assert.True(refusals.CountFor("append", leader.Endpoint) > 0, $"The slow node refused nothing. Counted: {refusals.Describe()}");
        Assert.Same(leader, await ElectAsync(cluster, invariants, except: slow, cancellationToken));
        Assert.Equal(term, await TermAsync(leader, cancellationToken));
        Assert.Equal(term, await TermAsync(slow, cancellationToken));

        slow.WallClock.JumpTo(TimeSpan.Zero);
        await ConvergeAsync(cluster, invariants, cancellationToken);
        Assert.Equal(term, await TermAsync(leader, cancellationToken));
    }

    /// <summary>
    /// The fast node restarts while its clock is wrong, so its new HLC starts 30 days ahead, and its clock
    /// is corrected only after that. It never moves the others, and it follows again and catches up. Its own
    /// HLC stays ahead: a correction does not undo it.
    /// </summary>
    [Fact]
    public async Task AFastLeader_ThatRestartsWithTheWrongClock_MovesNoClock_AndCatchesUp()
    {
        CancellationToken cancellationToken = TestContext.Current.CancellationToken;

        await using SimulationCluster cluster = await StartAsync(3, Limit, modelPings: false, cancellationToken);
        ClusterInvariantRunner invariants = new();

        SimulationNode fast = await ElectAsync(cluster, invariants, except: null, cancellationToken);
        await ProposeAsync(cluster, fast, count: 3, cancellationToken);

        fast.WallClock.JumpTo(Month);

        // Started and not awaited to success: the fast leader writes it to its own log and no peer takes it.
        Task<RaftReplicationResult> lost = fast.Manager.ReplicateLogs(
            PartitionId, "Greeting", "lost"u8.ToArray(), cancellationToken: cancellationToken);
        await StepAsync(cluster, invariants, steps: 4, cancellationToken);

        await cluster.CrashNodeAsync(fast, cancellationToken);
        _ = lost.ContinueWith(static task => _ = task.Exception, TaskScheduler.Default);

        SimulationNode leader = await ElectAsync(cluster, invariants, except: fast, cancellationToken);
        await ProposeAsync(cluster, leader, count: 3, cancellationToken);

        await cluster.RestartNodeAsync(fast, cancellationToken);
        await StepAsync(cluster, invariants, steps: 40, cancellationToken);

        fast.WallClock.JumpTo(TimeSpan.Zero);
        await StepAsync(cluster, invariants, steps: 40, cancellationToken);

        Assert.True(fast.HlcLeadMilliseconds > Limit.TotalMilliseconds);
        Assert.All(cluster.Nodes.Where(node => node != fast), node => Assert.InRange(node.HlcLeadMilliseconds, 0, BoundMs));

        await ConvergeAsync(cluster, invariants, cancellationToken);
    }

    /// <summary>
    /// The way back for a node whose clock was fast. The correction and a restart both leave its HLC ahead,
    /// because the restart reads it from the log and from the persisted floor, so its peers still refuse it
    /// as a leader. An empty store cures it: the node takes the entries of the healthy leader, starts from
    /// its own corrected clock, and can lead.
    /// </summary>
    [Fact]
    public async Task ANodeThatWasFast_IsCuredByAnEmptyStore_AndNotByARestart()
    {
        CancellationToken cancellationToken = TestContext.Current.CancellationToken;

        await using SimulationCluster cluster = await StartAsync(3, Limit, modelPings: true, cancellationToken);
        ClusterInvariantRunner invariants = new();

        SimulationNode fast = await ElectAsync(cluster, invariants, except: null, cancellationToken);
        fast.WallClock.JumpTo(Month);

        // The fast node writes to its own log, so the restart below finds the timestamp there.
        Task<RaftReplicationResult> lost = fast.Manager.ReplicateLogs(
            PartitionId, "Greeting", "lost"u8.ToArray(), cancellationToken: cancellationToken);
        _ = lost.ContinueWith(static task => _ = task.Exception, TaskScheduler.Default);

        SimulationNode leader = await ElectAsync(cluster, invariants, except: fast, cancellationToken);
        await ProposeAsync(cluster, leader, count: 3, cancellationToken);
        fast.WallClock.JumpTo(TimeSpan.Zero);

        await cluster.CrashNodeAsync(fast, cancellationToken);
        await cluster.RestartNodeAsync(fast, cancellationToken);
        await StepAsync(cluster, invariants, steps: 40, cancellationToken);

        Assert.True(fast.HlcLeadMilliseconds > Limit.TotalMilliseconds, $"The restart cured the clock: lead {fast.HlcLeadMilliseconds} ms.");
        leader = await ElectAsync(cluster, invariants, except: fast, cancellationToken);
        Assert.Equal(RaftOperationStatus.Errored, await TransferAsync(cluster, leader, fast, cancellationToken));

        await cluster.CrashNodeAsync(fast, cancellationToken);
        await cluster.RestartNodeBlankAsync(fast, cancellationToken);
        leader = await ElectAsync(cluster, invariants, except: fast, cancellationToken);
        await ProposeAsync(cluster, leader, count: 1, cancellationToken);
        await ConvergeAsync(cluster, invariants, cancellationToken);

        Assert.InRange(fast.HlcLeadMilliseconds, 0, BoundMs);
        Assert.Equal(RaftOperationStatus.Success, await TransferAsync(cluster, leader, fast, cancellationToken));
        Assert.Same(fast, await ElectAsync(cluster, invariants, except: leader, cancellationToken));
    }

    /// <summary>
    /// The clock jumps while the wire holds the Raft messages, and everything arrives together afterwards:
    /// the entries that were stamped before the jump, and the entries and heartbeats stamped after it.
    /// With free delivery the clocks merge at once and this state does not exist.
    /// </summary>
    [Fact]
    public async Task AFastLeader_WhoseMessagesWereHeld_MovesNoClockWhenTheyArrive()
    {
        CancellationToken cancellationToken = TestContext.Current.CancellationToken;

        await using SimulationCluster cluster = await StartAsync(3, Limit, modelPings: false, cancellationToken);
        ClusterInvariantRunner invariants = new();

        SimulationNode fast = await ElectAsync(cluster, invariants, except: null, cancellationToken);
        await ProposeAsync(cluster, fast, count: 2, cancellationToken);

        cluster.Transport.HoldMessages = true;
        Task<RaftReplicationResult> before = fast.Manager.ReplicateLogs(
            PartitionId, "Greeting", "before"u8.ToArray(), cancellationToken: cancellationToken);
        await cluster.StepAsync(StepMs, cancellationToken, deliverMessages: false);

        fast.WallClock.JumpTo(Month);
        Task<RaftReplicationResult> after = fast.Manager.ReplicateLogs(
            PartitionId, "Greeting", "after"u8.ToArray(), cancellationToken: cancellationToken);

        for (int step = 0; step < 3; step++)
            await cluster.StepAsync(StepMs, cancellationToken, deliverMessages: false);

        Assert.True(cluster.Transport.PendingCount > 0, "The wire held nothing.");
        cluster.Transport.HoldMessages = false;

        SimulationNode leader = await ElectAsync(cluster, invariants, except: fast, cancellationToken);
        await StepAsync(cluster, invariants, steps: 40, cancellationToken);

        // The writes ended one way or the other; which way depends on what was held, and both are legal.
        await cluster.RunUntilAsync(() => Task.FromResult(before.IsCompleted && after.IsCompleted), 400, StepMs, cancellationToken);
        Assert.True(before.IsCompleted && after.IsCompleted, "A write at the fast leader never got an answer.");

        await ProposeAsync(cluster, leader, count: 2, cancellationToken);
        Assert.All(cluster.Nodes.Where(node => node != fast), node => Assert.InRange(node.HlcLeadMilliseconds, 0, BoundMs));

        await ConvergeAsync(cluster, invariants, cancellationToken);
    }

    // ── The node that is out of line ──────────────────────────────────────

    /// <summary>
    /// A leader whose clock passes the limit in either direction gives up its leadership, tells the host
    /// once, and leads again after its clock is corrected.
    ///
    /// <para>The jump is a few seconds past the limit and not a month. A logical clock never goes back, so
    /// after the correction the node still leads real time by the whole jump, and its peers accept it as a
    /// leader only when that lead is inside the limit again.</para>
    /// </summary>
    [Theory]
    [InlineData(18)]
    [InlineData(-18)]
    public async Task AnOutOfLineLeader_GivesUpLeadership_AndLeadsAgainAfterTheCorrection(int offsetSeconds)
    {
        CancellationToken cancellationToken = TestContext.Current.CancellationToken;

        await using SimulationCluster cluster = await StartAsync(3, Limit, modelPings: true, cancellationToken);
        ClusterInvariantRunner invariants = new();

        SimulationNode wrong = await ElectAsync(cluster, invariants, except: null, cancellationToken);
        await ProposeAsync(cluster, wrong, count: 2, cancellationToken);

        List<RaftClockStatus> told = [];
        List<string> toldOthers = [];
        wrong.Manager.OnClockOutOfLineChanged += status => { lock (told) told.Add(status); };
        foreach (SimulationNode other in cluster.Nodes.Where(node => node != wrong))
            other.Manager.OnClockOutOfLineChanged += _ => { lock (toldOthers) toldOthers.Add(other.Endpoint); };

        wrong.WallClock.JumpTo(TimeSpan.FromSeconds(offsetSeconds));
        await StepAsync(cluster, invariants, steps: 1, cancellationToken);
        Assert.True(wrong.Manager.GetClockStatus().OutOfLine);

        SimulationNode leader = await ElectAsync(cluster, invariants, except: wrong, cancellationToken);

        // It holds nothing for as long as its clock is wrong, on the system partition too.
        for (int step = 0; step < 60; step++)
        {
            await StepAsync(cluster, invariants, steps: 1, cancellationToken);
            Assert.False(await LeadsAnythingAsync(wrong, cancellationToken), $"The out-of-line node leads at step {step}.");
        }

        Assert.True(Assert.Single(told).OutOfLine);
        Assert.Empty(toldOthers);
        await ProposeAsync(cluster, leader, count: 2, cancellationToken);

        // A transfer to it is refused before the leader steps down.
        Assert.Equal(
            RaftOperationStatus.Errored,
            await TransferAsync(cluster, leader, wrong, cancellationToken));
        Assert.Same(leader, await ElectAsync(cluster, invariants, except: wrong, cancellationToken));

        wrong.WallClock.JumpTo(TimeSpan.Zero);
        await StepAsync(cluster, invariants, steps: 1, cancellationToken);
        Assert.False(wrong.Manager.GetClockStatus().OutOfLine);
        Assert.Equal([true, false], told.Select(status => status.OutOfLine));

        // Real time comes within the limit of its logical clock.
        Assert.True(await cluster.RunUntilAsync(
            () => Task.FromResult(wrong.HlcLeadMilliseconds <= Limit.TotalMilliseconds), 400, StepMs, cancellationToken));
        await ConvergeAsync(cluster, invariants, cancellationToken);

        Assert.Equal(
            RaftOperationStatus.Success,
            await TransferAsync(cluster, leader, wrong, cancellationToken));
        Assert.Same(wrong, await ElectAsync(cluster, invariants, except: leader, cancellationToken));
        await ProposeAsync(cluster, wrong, count: 2, cancellationToken);
        await ConvergeAsync(cluster, invariants, cancellationToken);
    }

    /// <summary>
    /// In a cluster of two, each node sees the other out of line and nothing decides between them. No node
    /// takes itself out of leadership; both report the offset.
    /// </summary>
    [Fact]
    public async Task InAClusterOfTwo_NoNodeTakesItselfOut()
    {
        CancellationToken cancellationToken = TestContext.Current.CancellationToken;

        await using SimulationCluster cluster = await StartAsync(2, Limit, modelPings: true, cancellationToken);
        ClusterInvariantRunner invariants = new();

        SimulationNode fast = await ElectAsync(cluster, invariants, except: null, cancellationToken);
        SimulationNode other = cluster.Nodes.Single(node => node != fast);

        fast.WallClock.JumpTo(Month);
        await StepAsync(cluster, invariants, steps: 20, cancellationToken);

        Assert.False(fast.Manager.GetClockStatus().OutOfLine);
        Assert.False(other.Manager.GetClockStatus().OutOfLine);
        Assert.Equal((long)Month.TotalMilliseconds, Assert.Single(other.Manager.GetClockStatus().Peers).OffsetMs);
        Assert.InRange(other.HlcLeadMilliseconds, 0, BoundMs);
    }

    // ── The report ────────────────────────────────────────────────────────

    /// <summary>
    /// With the limit off, the real ping still measures the clocks: the gauge names
    /// the fast node on the other two, each of them warns about it once and not once for each ping, and one
    /// line says when it is back.
    /// </summary>
    [Fact]
    public async Task TheRealPing_NamesTheFastNodeOnTheOtherTwo_AndWarnsOnce()
    {
        CancellationToken cancellationToken = TestContext.Current.CancellationToken;

        await using SimulationCluster cluster = await StartAsync(3, TimeSpan.Zero, modelPings: false, cancellationToken);
        ClusterInvariantRunner invariants = new();

        await ElectAsync(cluster, invariants, except: null, cancellationToken);
        SimulationNode fast = cluster.Nodes[1];
        List<SimulationNode> others = cluster.Nodes.Where(node => node != fast).ToList();

        fast.WallClock.JumpTo(TimeSpan.FromSeconds(5));

        // One ping goes to one random peer, so 40 rounds measure every pair for all practical purposes.
        await PingAllAsync(cluster, rounds: 40, cancellationToken);

        Dictionary<(string Node, string Peer), long> offsets = ReadPeerOffsets(cluster);

        foreach (SimulationNode other in others)
        {
            Assert.Equal(5_000, offsets[(other.Endpoint, fast.Endpoint)]);
            Assert.Equal(0, offsets[(other.Endpoint, others.Single(node => node != other).Endpoint)]);
            Assert.Equal(-5_000, offsets[(fast.Endpoint, other.Endpoint)]);

            Assert.Equal(1, logger.CountOf($"[{other.Endpoint}] The wall clock of {fast.Endpoint} is 5000 ms ahead of"));
        }

        fast.WallClock.JumpTo(TimeSpan.Zero);
        await PingAllAsync(cluster, rounds: 40, cancellationToken);

        foreach (SimulationNode other in others)
        {
            Assert.Equal(1, logger.CountOf($"[{other.Endpoint}] The wall clock of {fast.Endpoint} is 5000 ms ahead of"));
            Assert.Equal(1, logger.CountOf($"[{other.Endpoint}] The wall clock of {fast.Endpoint} is in line with this node again"));
        }
    }

    // ── The upgrade from a version without the limit ──────────────────────

    /// <summary>
    /// A cluster whose fast leader already moved every clock is upgraded node by node to a version with the
    /// limit, with a write after each restart. The restarted nodes find timestamps from the future in their
    /// own log and suspend the limit, so the cluster has a leader and commits after each restart, and no
    /// replica stays behind. Without the suspension the restarted nodes refuse the fast leader and then
    /// each other, and the cluster has no leader until real time catches up.
    /// </summary>
    [Theory]
    [InlineData(60, false)]
    [InlineData(60, true)]
    [InlineData(30 * 86_400, false)]
    [InlineData(30 * 86_400, true)]
    public async Task ARollingUpgrade_OfAClusterWhoseClockMoved_KeepsItAvailable(int offsetSeconds, bool corrected)
    {
        CancellationToken cancellationToken = TestContext.Current.CancellationToken;
        TimeSpan limit = TimeSpan.Zero;

        await using SimulationCluster cluster = await StartAsync(3, () => limit, modelPings: true, cancellationToken);
        ClusterInvariantRunner invariants = new() { JudgeHlcLead = false };

        SimulationNode fast = await ElectAsync(cluster, invariants, except: null, cancellationToken);
        fast.WallClock.JumpTo(TimeSpan.FromSeconds(offsetSeconds));
        await ProposeAsync(cluster, fast, count: 3, cancellationToken);
        await StepAsync(cluster, invariants, steps: 40, cancellationToken);
        Assert.All(cluster.Nodes.Where(node => node != fast), node => Assert.True(node.HlcLeadMilliseconds > BoundMs));

        if (corrected)
            fast.WallClock.JumpTo(TimeSpan.Zero);

        limit = Limit;

        foreach (SimulationNode node in cluster.Nodes.OrderBy(node => node == fast))
        {
            await cluster.CrashNodeAsync(node, cancellationToken);
            await cluster.RestartNodeAsync(node, cancellationToken);
            await StepAsync(cluster, invariants, steps: 60, cancellationToken);

            SimulationNode leader = await ElectAsync(cluster, invariants, except: null, cancellationToken);
            await ProposeAsync(cluster, leader, count: 1, cancellationToken);
            await ConvergeAsync(cluster, invariants, cancellationToken);
        }

        // The log line appears once for each node whose log is ahead of its own wall clock. The clock of the
        // fast node agrees with its log while it is wrong, so there is nothing to suspend.
        foreach (SimulationNode node in cluster.Nodes)
        {
            bool suspends = node != fast || corrected;
            Assert.Equal(suspends ? 1 : 0, logger.CountOf($"[{node.Endpoint}] The log of this node holds a timestamp"));
            Assert.Equal(suspends && node.HlcLeadMilliseconds > Limit.TotalMilliseconds, node.Manager.GetClockStatus().LimitSuspended);
        }

        if (!corrected)
            Assert.False(await LeadsAnythingAsync(fast, cancellationToken), "The fast node still leads after the upgrade.");
    }

    /// <summary>
    /// What the suspension does not cover. A node with an empty store holds no timestamp from the future, so
    /// its limit stays on, and it refuses a cluster whose clock moved. It joins with the limit off. After
    /// that its own log carries the high timestamps, so it can restart with the limit on.
    /// </summary>
    [Fact]
    public async Task ANodeWithAnEmptyStore_JoinsAClusterWhoseClockMoved_OnlyWithTheLimitOff()
    {
        CancellationToken cancellationToken = TestContext.Current.CancellationToken;
        TimeSpan limit = TimeSpan.Zero;

        await using SimulationCluster cluster = await StartAsync(3, () => limit, modelPings: false, cancellationToken);
        ClusterInvariantRunner invariants = new() { JudgeHlcLead = false };

        SimulationNode fast = await ElectAsync(cluster, invariants, except: null, cancellationToken);
        fast.WallClock.JumpTo(Month);
        await ProposeAsync(cluster, fast, count: 3, cancellationToken);
        await StepAsync(cluster, invariants, steps: 10, cancellationToken);
        fast.WallClock.JumpTo(TimeSpan.Zero);
        SimulationNode empty = cluster.Nodes.First(node => node != fast);

        limit = Limit;
        await cluster.CrashNodeAsync(empty, cancellationToken);
        await Assert.ThrowsAsync<TimeoutException>(() => cluster.RestartNodeBlankAsync(empty, cancellationToken));

        limit = TimeSpan.Zero;
        await cluster.CrashNodeAsync(empty, cancellationToken);
        await cluster.RestartNodeBlankAsync(empty, cancellationToken);
        await ProposeAsync(cluster, await ElectAsync(cluster, invariants, except: empty, cancellationToken), count: 1, cancellationToken);
        await ConvergeAsync(cluster, invariants, cancellationToken);

        limit = Limit;
        await cluster.CrashNodeAsync(empty, cancellationToken);
        await cluster.RestartNodeAsync(empty, cancellationToken);
        await ProposeAsync(cluster, await ElectAsync(cluster, invariants, except: null, cancellationToken), count: 1, cancellationToken);
        await ConvergeAsync(cluster, invariants, cancellationToken);
        Assert.True(empty.Manager.GetClockStatus().LimitSuspended);
    }

    /// <summary>
    /// The suspension ends without a restart. When real time comes within the limit of the clocks, the limit
    /// is on again, and the next fast leader is refused as in a healthy cluster.
    /// </summary>
    [Fact]
    public async Task ASuspendedLimit_IsOnAgain_WhenTheClockIsWithinIt()
    {
        CancellationToken cancellationToken = TestContext.Current.CancellationToken;
        TimeSpan limit = TimeSpan.Zero;

        await using SimulationCluster cluster = await StartAsync(3, () => limit, modelPings: false, cancellationToken);
        ClusterInvariantRunner invariants = new() { JudgeHlcLead = false };

        SimulationNode fast = await ElectAsync(cluster, invariants, except: null, cancellationToken);
        fast.WallClock.JumpTo(TimeSpan.FromSeconds(60));
        await ProposeAsync(cluster, fast, count: 3, cancellationToken);
        await StepAsync(cluster, invariants, steps: 10, cancellationToken);
        fast.WallClock.JumpTo(TimeSpan.Zero);

        limit = Limit;

        foreach (SimulationNode node in cluster.Nodes)
        {
            await cluster.CrashNodeAsync(node, cancellationToken);
            await cluster.RestartNodeAsync(node, cancellationToken);
            await ElectAsync(cluster, invariants, except: null, cancellationToken);
        }

        Assert.All(cluster.Nodes, node => Assert.True(node.Manager.GetClockStatus().LimitSuspended));

        for (int step = 0; step < 1_200 && cluster.Nodes.Any(node => node.HlcLeadMilliseconds > Limit.TotalMilliseconds); step++)
            await StepAsync(cluster, invariants, steps: 1, cancellationToken);

        Assert.All(cluster.Nodes, node => Assert.False(node.Manager.GetClockStatus().LimitSuspended));
        Assert.All(cluster.Nodes, node => Assert.Equal(1, logger.CountOf($"[{node.Endpoint}] MaxClockOffset 00:00:15 is no longer suspended")));

        SimulationNode second = await ElectAsync(cluster, invariants, except: null, cancellationToken);
        second.WallClock.JumpTo(Month);

        SimulationNode leader = await ElectAsync(cluster, invariants, except: second, cancellationToken);
        await ProposeAsync(cluster, leader, count: 3, cancellationToken);
        Assert.All(cluster.Nodes.Where(node => node != second), node => Assert.InRange(node.HlcLeadMilliseconds, 0, BoundMs));
    }

    // ── Helpers ───────────────────────────────────────────────────────────

    private Task<SimulationCluster> StartAsync(
        int nodeCount,
        TimeSpan limit,
        bool modelPings,
        CancellationToken cancellationToken) =>
        StartAsync(nodeCount, () => limit, modelPings, cancellationToken);

    /// <summary>Reads <paramref name="limit"/> at each start of a node, so a restart can change it.</summary>
    private Task<SimulationCluster> StartAsync(
        int nodeCount,
        Func<TimeSpan> limit,
        bool modelPings,
        CancellationToken cancellationToken) =>
        SimulationCluster.StartAsync(
            new SimulationClusterOptions
            {
                NodeCount = nodeCount,
                PartitionCount = 1,
                Seed = 20261221,
                SimulateWallClock = true,
                ModelClockPings = modelPings,
                ConfigureNode = configuration => configuration.MaxClockOffset = limit(),
            },
            logger,
            cancellationToken);

    private static async Task StepAsync(
        SimulationCluster cluster,
        ClusterInvariantRunner invariants,
        int steps,
        CancellationToken cancellationToken)
    {
        for (int step = 0; step < steps; step++)
        {
            await cluster.StepAsync(StepMs, cancellationToken);
            await invariants.CheckAsync(cluster, PartitionId, cancellationToken);
        }
    }

    /// <summary>Waits for one leader, not counting <paramref name="except"/>, and returns it.</summary>
    private static async Task<SimulationNode> ElectAsync(
        SimulationCluster cluster,
        ClusterInvariantRunner invariants,
        SimulationNode? except,
        CancellationToken cancellationToken)
    {
        SimulationNode? leader = null;

        bool elected = await cluster.RunUntilAsync(
            async () =>
            {
                await invariants.CheckAsync(cluster, PartitionId, cancellationToken);

                List<string> leaders = (await cluster.GetPartitionViewsAsync(PartitionId, cancellationToken))
                    .Where(view => view.Role == RaftNodeState.Leader && view.Endpoint != except?.Endpoint)
                    .Select(view => view.Endpoint)
                    .ToList();

                leader = leaders.Count == 1 ? cluster.Nodes.Single(node => node.Endpoint == leaders[0]) : null;
                return leader is not null;
            },
            stepCount: 300,
            advanceMilliseconds: StepMs,
            cancellationToken);

        Assert.True(elected, "No single leader was elected within the step budget.");
        return leader!;
    }

    private static async Task ProposeAsync(
        SimulationCluster cluster,
        SimulationNode leader,
        int count,
        CancellationToken cancellationToken)
    {
        for (int index = 0; index < count; index++)
        {
            RaftReplicationResult result = await cluster.DriveAsync(
                () => leader.Manager.ReplicateLogs(
                    PartitionId, "Greeting", "Hello World"u8.ToArray(), cancellationToken: cancellationToken),
                cancellationToken);

            Assert.Equal(RaftOperationStatus.Success, result.Status);
        }
    }

    private static Task<RaftOperationStatus> TransferAsync(
        SimulationCluster cluster,
        SimulationNode from,
        SimulationNode to,
        CancellationToken cancellationToken) =>
        cluster.DriveAsync(
            () => from.Manager.TransferLeadershipAsync(PartitionId, to.Endpoint, cancellationToken),
            cancellationToken);

    private static async Task<long> TermAsync(SimulationNode node, CancellationToken cancellationToken) =>
        (await node.GetPartitionViewAsync(PartitionId, cancellationToken))?.Term ?? -1;

    private static async Task<bool> LeadsAnythingAsync(SimulationNode node, CancellationToken cancellationToken)
    {
        foreach (int partition in new[] { global::Kommander.System.RaftSystemConfig.SystemPartition, PartitionId })
        {
            RaftPartitionView? view = await node.GetPartitionViewAsync(partition, cancellationToken);
            if (view?.Role == RaftNodeState.Leader)
                return true;
        }

        return false;
    }

    /// <summary>Steps until every node committed the same frontier, then checks that the logs agree.</summary>
    private static async Task ConvergeAsync(
        SimulationCluster cluster,
        ClusterInvariantRunner invariants,
        CancellationToken cancellationToken)
    {
        bool converged = await cluster.RunUntilAsync(
            async () =>
            {
                await invariants.CheckAsync(cluster, PartitionId, cancellationToken);

                IReadOnlyList<RaftPartitionView> views = await cluster.GetPartitionViewsAsync(PartitionId, cancellationToken);

                return views.Count == cluster.Nodes.Count
                       && views.Count(view => view.Role == RaftNodeState.Leader) == 1
                       && views.Select(view => view.CommitIndex).Distinct().Count() == 1;
            },
            stepCount: 400,
            advanceMilliseconds: StepMs,
            cancellationToken);

        Assert.True(
            converged,
            "The nodes did not converge: " +
            string.Join("; ", await cluster.GetPartitionViewsAsync(PartitionId, cancellationToken)));

        await invariants.CheckConvergedAsync(cluster, PartitionId, cancellationToken);
    }

    private static async Task PingAllAsync(SimulationCluster cluster, int rounds, CancellationToken cancellationToken)
    {
        for (int round = 0; round < rounds; round++)
        {
            foreach (SimulationNode node in cluster.Nodes)
                await node.Manager.PingAsync(cancellationToken);
        }
    }

    /// <summary>Reads <c>raft.clock.peer_offset_ms</c> through a meter listener, as an exporter does.</summary>
    private static Dictionary<(string Node, string Peer), long> ReadPeerOffsets(SimulationCluster cluster)
    {
        HashSet<string> endpoints = cluster.Nodes.Select(node => node.Endpoint).ToHashSet(StringComparer.Ordinal);
        Dictionary<(string, string), long> offsets = [];

        using MeterListener listener = new();
        listener.InstrumentPublished = (instrument, self) =>
        {
            if (instrument.Meter.Name == KommanderMetrics.MeterName && instrument.Name == "raft.clock.peer_offset_ms")
                self.EnableMeasurementEvents(instrument);
        };
        listener.SetMeasurementEventCallback<long>((_, value, tags, _) =>
        {
            string node = "", peer = "";
            foreach (KeyValuePair<string, object?> tag in tags)
            {
                if (tag.Key == "node") node = (string)tag.Value!;
                if (tag.Key == "peer") peer = (string)tag.Value!;
            }

            // Monitors of earlier tests can still be registered; the newest is reported first.
            if (endpoints.Contains(node))
                offsets.TryAdd((node, peer), value);
        });
        listener.Start();
        listener.RecordObservableInstruments();

        return offsets;
    }

    /// <summary>Counts <c>raft.clock.refusals_total</c> by message and peer while it lives.</summary>
    private sealed class RefusalCounter : IDisposable
    {
        private readonly MeterListener listener = new();
        private readonly Dictionary<(string Message, string Peer), long> counts = [];

        public RefusalCounter()
        {
            listener.InstrumentPublished = (instrument, self) =>
            {
                if (instrument.Meter.Name == KommanderMetrics.MeterName && instrument.Name == "raft.clock.refusals_total")
                    self.EnableMeasurementEvents(instrument);
            };
            listener.SetMeasurementEventCallback<long>((_, value, tags, _) =>
            {
                string message = "", peer = "";
                foreach (KeyValuePair<string, object?> tag in tags)
                {
                    if (tag.Key == "message") message = (string)tag.Value!;
                    if (tag.Key == "peer") peer = (string)tag.Value!;
                }

                lock (counts)
                    counts[(message, peer)] = counts.GetValueOrDefault((message, peer)) + value;
            });
            listener.Start();
        }

        public long Total
        {
            get { lock (counts) return counts.Values.Sum(); }
        }

        public long CountFor(string message, string peer)
        {
            lock (counts)
                return counts.GetValueOrDefault((message, peer));
        }

        public string Describe()
        {
            lock (counts)
                return string.Join(", ", counts.Select(entry => $"{entry.Key.Message} from {entry.Key.Peer}: {entry.Value}"));
        }

        public void Dispose() => listener.Dispose();
    }

    /// <summary>Keeps every line and passes it on to the test output.</summary>
    private sealed class CapturingLogger(ILogger<IRaft> inner) : ILogger<IRaft>
    {
        private readonly List<string> lines = [];

        public int CountOf(string text)
        {
            lock (lines)
                return lines.Count(line => line.Contains(text, StringComparison.Ordinal));
        }

        public IDisposable? BeginScope<TState>(TState state) where TState : notnull => inner.BeginScope(state);

        public bool IsEnabled(LogLevel logLevel) => inner.IsEnabled(logLevel);

        public void Log<TState>(LogLevel logLevel, EventId eventId, TState state, Exception? exception, Func<TState, Exception?, string> formatter)
        {
            lock (lines)
                lines.Add(formatter(state, exception));

            inner.Log(logLevel, eventId, state, exception, formatter);
        }
    }
}
