using Kommander.Data;
using Kommander.Discovery;
using Kommander.Scheduling;
using Kommander.Simulation.Time;
using Kommander.Simulation.Transport;
using Kommander.Simulation.WAL;
using Kommander.Time;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;

namespace Kommander.Simulation.Tests;

/// <summary>
/// A driven cluster that a consumer of the package builds on its own, from the public API only.
///
/// <para><b>What it shows.</b> Each node is a real <see cref="RaftManager"/>. The package supplies
/// the three edges that a simulation replaces: the clock (<see cref="VirtualTickSource"/>), the wire
/// (<see cref="SimulatedTransport"/>) and the disk (<see cref="SimulatedWAL"/>). The node owns no
/// scheduling threads and no timers, so this class decides when each tick, executor drain,
/// write-ahead-log batch and message happens. A consumer such as an application that embeds
/// Kommander builds its own node the same way, with its own code around the manager.</para>
///
/// <para><b>The driving rule.</b> Each round starts the executor drain of every node through
/// <see cref="RaftManager.SchedulingDriver"/> and does not await it. While the drains run, the
/// round writes every write-ahead log, flushes every transport, and delivers the wire. A drain can
/// wait for another node, and a driver that awaited it would stay inside the node it must leave to
/// serve the other.</para>
/// </summary>
internal sealed class ConsumerCluster : IAsyncDisposable
{
    private const int BasePort = 9101;

    private const long UpdateNodesIntervalMilliseconds = 100;

    private const int MaxRounds = 5_000;

    private readonly List<Task<int>?> drains = [];

    private readonly List<Task> pendingUpdates = [];

    private long nextUpdateAtMilliseconds;

    private ConsumerCluster()
    {
    }

    /// <summary>The clock every node reads.</summary>
    public VirtualTickSource Clock { get; } = new();

    /// <summary>The wire between the nodes.</summary>
    public SimulatedTransport Transport { get; } = new();

    /// <summary>The nodes, in creation order.</summary>
    public List<RaftManager> Managers { get; } = [];

    /// <summary>The disk of each node, in the order of <see cref="Managers"/>.</summary>
    public List<SimulatedWAL> Stores { get; } = [];

    /// <summary>Steps run so far.</summary>
    public int StepNumber { get; private set; }

    /// <summary>
    /// Builds and joins a cluster of <paramref name="nodeCount"/> nodes, all driven by this class.
    /// </summary>
    public static async Task<ConsumerCluster> StartAsync(int nodeCount, int seed, CancellationToken cancellationToken)
    {
        ConsumerCluster cluster = new();
        ILogger<IRaft> logger = NullLogger<IRaft>.Instance;

        for (int index = 0; index < nodeCount; index++)
        {
            SimulatedWAL store = new(logger, () => cluster.Clock.LogicalMilliseconds);
            cluster.Stores.Add(store);
            cluster.Managers.Add(BuildManager(cluster, index, nodeCount, seed, store, logger));
            cluster.drains.Add(null);
        }

        cluster.Transport.SetNodes(cluster.Managers.ToDictionary(
            manager => manager.GetLocalEndpoint(),
            manager => (IRaft)manager));

        List<Task> joins = [];

        foreach (RaftManager manager in cluster.Managers)
        {
            await manager.UpdateNodes().ConfigureAwait(false);
            joins.Add(manager.JoinCluster(cancellationToken));
        }

        Task joined = Task.WhenAll(joins);

        for (int step = 0; step < 400 && !joined.IsCompleted; step++)
            await cluster.StepAsync(25, cancellationToken).ConfigureAwait(false);

        if (!joined.IsCompleted)
        {
            await cluster.DisposeAsync().ConfigureAwait(false);
            throw new TimeoutException("The consumer cluster did not join within 400 steps.");
        }

        await joined.ConfigureAwait(false);
        return cluster;
    }

    private static RaftManager BuildManager(
        ConsumerCluster cluster,
        int index,
        int nodeCount,
        int seed,
        SimulatedWAL store,
        ILogger<IRaft> logger)
    {
        List<RaftNode> peers = [];

        for (int peer = 0; peer < nodeCount; peer++)
        {
            if (peer != index)
                peers.Add(new RaftNode($"localhost:{BasePort + peer}"));
        }

        RaftConfiguration configuration = new()
        {
            NodeName = $"consumer{index + 1}",
            NodeId = index + 1,
            Host = "localhost",
            Port = BasePort + index,
            InitialPartitions = 1,

            // The determinism seams, all public.
            TickSource = cluster.Clock,
            EnableInternalTimers = false,
            EnableInternalSchedulingThreads = false,
            EnableSharedExecutorPool = true,
            ElectionTimeoutSeed = seed + index,

            StartElectionTimeout = 100,
            EndElectionTimeout = 250,
            HeartbeatInterval = TimeSpan.FromMilliseconds(50),
            RecentHeartbeat = TimeSpan.FromMilliseconds(25),
            VotingTimeout = TimeSpan.FromMilliseconds(200),
            CheckLeaderInterval = TimeSpan.FromMilliseconds(25),
            UpdateNodesInterval = TimeSpan.FromMilliseconds(UpdateNodesIntervalMilliseconds),
            TimerInitialDelay = TimeSpan.FromMilliseconds(25),
            EnableQuiescence = false,
            EnableCheckQuorum = false,
        };

        // The hybrid logical clock reads simulated time too, from a fixed epoch far from zero.
        const long epochMilliseconds = 1_767_225_600_000;

        return new RaftManager(
            configuration,
            new StaticDiscovery(peers),
            store,
            cluster.Transport,
            new HybridLogicalClock(() => epochMilliseconds + cluster.Clock.LogicalMilliseconds),
            logger);
    }

    /// <summary>
    /// One step: advance the clock, refresh membership when due, post a check-leader tick to every
    /// node, deliver the wire, then drive until the cluster is idle.
    /// </summary>
    public async Task StepAsync(long advanceMilliseconds, CancellationToken cancellationToken)
    {
        Clock.AdvanceBy(advanceMilliseconds);

        if (Clock.LogicalMilliseconds >= nextUpdateAtMilliseconds)
        {
            nextUpdateAtMilliseconds = Clock.LogicalMilliseconds + UpdateNodesIntervalMilliseconds;

            // Started, not awaited: a refresh can ask the system partition, which only the driver
            // runs.
            foreach (RaftManager manager in Managers)
                pendingUpdates.Add(manager.UpdateNodes());
        }

        foreach (RaftManager manager in Managers)
            manager.TimerService.TriggerCheckLeader();

        await Transport.DeliverAll().ConfigureAwait(false);
        await SettleAsync(cancellationToken).ConfigureAwait(false);

        StepNumber++;
    }

    /// <summary>
    /// Drives rounds until <paramref name="task"/> completes, without moving the clock, and answers
    /// whether it completed. A task that waits for simulated time does not complete here.
    /// </summary>
    public async Task<bool> DriveWithoutTimeAsync(Task task, int rounds, CancellationToken cancellationToken)
    {
        for (int round = 0; round < rounds && !task.IsCompleted; round++)
        {
            await RoundAsync(cancellationToken).ConfigureAwait(false);
            await Task.Delay(1, cancellationToken).ConfigureAwait(false);
        }

        return task.IsCompleted;
    }

    /// <summary>
    /// Drives the cluster until <paramref name="task"/> completes, stepping the clock by
    /// <paramref name="advanceMilliseconds"/> whenever the cluster is idle and the task still
    /// waits. Throws when the task does not complete within <paramref name="maxSteps"/> steps.
    /// </summary>
    public async Task<T> DriveAsync<T>(Task<T> task, long advanceMilliseconds, int maxSteps, CancellationToken cancellationToken)
    {
        for (int step = 0; step <= maxSteps && !task.IsCompleted; step++)
        {
            await SettleAsync(cancellationToken).ConfigureAwait(false);

            if (task.IsCompleted)
                break;

            // Give a continuation that is queued on the thread pool its turn before the step.
            await Task.Delay(1, cancellationToken).ConfigureAwait(false);

            if (!task.IsCompleted && step < maxSteps)
                await StepAsync(advanceMilliseconds, cancellationToken).ConfigureAwait(false);
        }

        if (!task.IsCompleted)
            throw new TimeoutException($"The driven call did not finish within {maxSteps} steps.");

        return await task.ConfigureAwait(false);
    }

    /// <summary>
    /// Drives rounds until one moves nothing while no drain is in flight, three times in a row. A
    /// consumer cannot see the system coordinator's queue, so it settles on a run of idle rounds
    /// instead.
    /// </summary>
    private async Task SettleAsync(CancellationToken cancellationToken)
    {
        int idle = 0;

        for (int round = 0; round < MaxRounds && idle < 3; round++)
        {
            bool quiet = await RoundAsync(cancellationToken).ConfigureAwait(false);
            idle = quiet ? idle + 1 : 0;

            if (!quiet)
                await Task.Yield();
            else
                await Task.Delay(1, cancellationToken).ConfigureAwait(false);
        }
    }

    /// <summary>
    /// One driving round through the public driver. Answers true when the round moved nothing,
    /// no drain is in flight and no membership refresh is pending.
    /// </summary>
    private async Task<bool> RoundAsync(CancellationToken cancellationToken)
    {
        cancellationToken.ThrowIfCancellationRequested();

        int work = 0;

        for (int index = 0; index < Managers.Count; index++)
        {
            Task<int>? drain = drains[index];

            if (drain is not null && !drain.IsCompleted)
                continue;

            if (drain is not null)
                work += await drain.ConfigureAwait(false);

            IRaftSchedulingDriver driver = Managers[index].SchedulingDriver;
            drains[index] = driver.PumpExecutorsAsync().AsTask();
        }

        foreach (RaftManager manager in Managers)
            work += manager.SchedulingDriver.PumpWriteAheadLog();

        foreach (RaftManager manager in Managers)
            work += await manager.SchedulingDriver.FlushTransportAsync().ConfigureAwait(false);

        work += await Transport.DeliverAll().ConfigureAwait(false);

        pendingUpdates.RemoveAll(update => update.IsCompleted);

        bool running = drains.Any(drain => drain is not null && !drain.IsCompleted);

        return work == 0 && !running && pendingUpdates.Count == 0;
    }

    /// <summary>The endpoint of the node that leads <paramref name="partitionId"/>, or null.</summary>
    public async Task<RaftManager?> FindLeaderAsync(int partitionId, CancellationToken cancellationToken)
    {
        RaftManager? leader = null;
        int leaders = 0;

        foreach (RaftManager manager in Managers)
        {
            ValueTask<bool> pending = manager.AmILeaderQuick(partitionId);
            bool isLeader = pending.IsCompleted
                ? pending.Result
                : await DriveAsync(pending.AsTask(), 0, 0, cancellationToken).ConfigureAwait(false);

            if (isLeader)
            {
                leader = manager;
                leaders++;
            }
        }

        return leaders == 1 ? leader : null;
    }

    /// <inheritdoc />
    public async ValueTask DisposeAsync()
    {
        Transport.HoldMessages = false;
        await Transport.DeliverAll().ConfigureAwait(false);

        // Disposed outright: a graceful leave waits for roster changes that nobody drives now.
        foreach (RaftManager manager in Managers)
            manager.Dispose();

        foreach (SimulatedWAL store in Stores)
            store.DisposeStore();
    }
}
