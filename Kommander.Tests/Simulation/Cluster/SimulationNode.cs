using Kommander.Data;
using Kommander.Discovery;
using Kommander.Time;
using Kommander.WAL;
using Microsoft.Extensions.Logging;

namespace Kommander.Tests.Simulation.Cluster;

/// <summary>
/// One node of a simulated cluster. It owns a real <see cref="RaftManager"/> built on the
/// production state machine, the production in-memory WAL, and the production in-memory
/// transport. Only three things are replaced, and each is an input/output edge rather than
/// protocol logic:
///
/// <list type="number">
///   <item>the clock — a <see cref="VirtualTickSource"/> shared by the whole cluster;</item>
///   <item>the timers — <see cref="RaftConfiguration.EnableInternalTimers"/> is off, so the
///     harness posts every check-leader tick itself;</item>
///   <item>the wire — a <see cref="SimulatedTransport"/> that can hold and reorder messages.</item>
/// </list>
///
/// <para><b>Why not a model.</b> Recent Kommander defects lived in the interaction between real
/// guard variables — commit frontiers, compaction floors, inherited tails, promotion fences. A
/// simplified protocol model would re-verify textbook Raft and find none of them. So the
/// simulation runs the real code and fakes only what it must.</para>
/// </summary>
public sealed class SimulationNode : IAsyncDisposable
{
    private int disposed;

    private SimulationNode(
        int nodeIndex,
        string endpoint,
        RaftManager manager,
        IWAL wal,
        SimulatedPartitionStateTransfer stateTransfer,
        SimulatedWallClock wallClock,
        Trace.WalTraceRecorder? walTrace,
        SimulationClusterOptions options,
        VirtualTickSource clock,
        SimulatedTransport transport,
        ILogger<IRaft> logger)
    {
        NodeIndex = nodeIndex;
        WalTrace = walTrace;
        Endpoint = endpoint;
        Manager = manager;
        Wal = wal;
        SimulatedWal = wal as SimulatedWAL;
        StateTransfer = stateTransfer;
        WallClock = wallClock;
        this.options = options;
        this.clock = clock;
        this.transport = transport;
        this.logger = logger;
        drivenScheduling = options.DrivenScheduling;
    }

    /// <summary>True when this node owns no scheduling threads. Changes how it is torn down.</summary>
    private readonly bool drivenScheduling;

    // The inputs a restart rebuilds from. A restarted node is a new process on the same machine:
    // new manager, same configuration, same disk.
    private readonly SimulationClusterOptions options;
    private readonly VirtualTickSource clock;
    private readonly SimulatedTransport transport;
    private readonly ILogger<IRaft> logger;

    /// <summary>
    /// The <see cref="RaftConfiguration.SnapshotTransferStepTimeout"/> every simulated node uses.
    /// See the comment where it is applied for why it is short. It is measured in simulated
    /// time.
    /// </summary>
    public static readonly TimeSpan SnapshotTransferStepTimeout = TimeSpan.FromSeconds(1);

    /// <summary>Zero-based index of this node within the cluster.</summary>
    public int NodeIndex { get; }

    /// <summary>Host and port that peers address this node by.</summary>
    public string Endpoint { get; }

    /// <summary>
    /// The real Raft node under test. Replaced by <see cref="BeginRestartAsync"/>, because a
    /// restarted node is a new process: the old manager's in-memory state is exactly what a restart
    /// is supposed to lose.
    /// </summary>
    public RaftManager Manager { get; private set; }

    /// <summary>This node's write-ahead log.</summary>
    public IWAL Wal { get; }

    /// <summary>
    /// The same store typed as the simulated one, or null when the scenario asked for a plain
    /// in-memory log. This is the handle a scenario injects a storage fault through.
    /// </summary>
    public SimulatedWAL? SimulatedWal { get; }

    /// <summary>
    /// The whole-partition state transfer this node registers, and the handle a scenario injects a
    /// transfer fault through.
    ///
    /// <para>One instance for the life of the node, reused by every manager a restart builds. A
    /// scenario keeps its handle across a restart, and the counters keep counting. A crash releases
    /// the hang fault, because the process that owned the hung call is gone.</para>
    /// </summary>
    public SimulatedPartitionStateTransfer StateTransfer { get; }

    /// <summary>
    /// This node's wall clock, and the handle a scenario moves it with. One instance for the life of the
    /// node: a restart keeps the offset, because the clock belongs to the machine.
    /// </summary>
    public SimulatedWallClock WallClock { get; }

    /// <summary>
    /// How far this node's hybrid logical clock leads its own wall clock, in milliseconds. 0 when the
    /// node has no live manager.
    /// </summary>
    public long HlcLeadMilliseconds => HasLiveManager ? Manager.ClockMonitor.HlcLeadMs : 0;

    /// <summary>
    /// This node's write-ahead trace, or null unless <see cref="SimulationClusterOptions.RecordWalTrace"/>
    /// is set. One instance for the life of the node, like the store it describes.
    /// </summary>
    public Trace.WalTraceRecorder? WalTrace { get; }

    /// <summary>Lifecycle state as the harness last set it.</summary>
    public SimulationNodeLifecycleStatus LifecycleStatus { get; private set; } =
        SimulationNodeLifecycleStatus.Stopped;

    /// <summary>
    /// A paused node counts as live: its process is frozen at the wire, but the object is intact
    /// and reading it tells the harness what a stopped node still believes, which is often the
    /// point of the scenario. A crashed or stopped node does not: its executors are shut down and
    /// any call into one throws rather than answering.
    /// </summary>
    /// <summary>
    /// How many times this node has crashed. A monotonic counter rather than a flag, so an observer
    /// can tell that a crash happened even if it never saw the node in the crashed state.
    /// </summary>
    public int CrashCount { get; private set; }

    /// <summary>True while this node has a <see cref="RaftManager"/> that can be asked anything.</summary>
    public bool HasLiveManager =>
        LifecycleStatus is SimulationNodeLifecycleStatus.Running or SimulationNodeLifecycleStatus.Paused;

    /// <summary>
    /// Builds a node. The node is constructed but not yet joined; the cluster joins every node
    /// after the routing table is published, because a node that campaigns before its peers are
    /// addressable elects itself with an empty log.
    /// </summary>
    public static SimulationNode Create(
        int nodeIndex,
        SimulationClusterOptions options,
        VirtualTickSource clock,
        SimulatedTransport transport,
        ILogger<IRaft> logger)
    {
        string endpoint = $"localhost:{options.BasePort + nodeIndex}";

        // The simulated store reads the cluster clock, not the process clock: a durability window
        // measured in real time would make a crash land somewhere different on every run, which is
        // the one thing the whole harness exists to prevent. A blocking sync write waits on the same
        // clock, so it ends when a step moves the clock past its deadline.
        IWAL wal = options.UseSimulatedWal
            ? new SimulatedWAL(logger, () => clock.LogicalMilliseconds, clock)
              {
                  WriteLatencyMilliseconds = options.WalWriteLatencyMilliseconds,
                  WriteLatencyMode = options.WalWriteLatencyMode,
              }
            : new InMemoryWAL(logger);

        SimulatedPartitionStateTransfer stateTransfer = new();

        Trace.WalTraceRecorder? walTrace = options.RecordWalTrace ? new Trace.WalTraceRecorder(endpoint) : null;

        // Driven mode always reads simulated time: the hybrid logical clock is the last thing in a node
        // that would otherwise read the wall clock on its own, and its value reaches log entries and
        // freshness gates, so leaving it real would keep a run irreproducible however carefully the rest
        // was driven.
        SimulatedWallClock wallClock = new(clock, simulated: options.DrivenScheduling || options.SimulateWallClock);

        RaftManager manager = BuildManager(nodeIndex, options, clock, transport, logger, wal, stateTransfer, wallClock, walTrace);

        return new SimulationNode(
            nodeIndex, endpoint, manager, wal, stateTransfer, wallClock, walTrace, options, clock, transport, logger);
    }

    /// <summary>
    /// Builds a manager over an existing store. Separated from <see cref="Create"/> so a restart
    /// rebuilds the node without rebuilding its disk: the store is precisely what must survive.
    /// </summary>
    private static RaftManager BuildManager(
        int nodeIndex,
        SimulationClusterOptions options,
        VirtualTickSource clock,
        SimulatedTransport transport,
        ILogger<IRaft> logger,
        IWAL wal,
        SimulatedPartitionStateTransfer stateTransfer,
        SimulatedWallClock wallClock,
        Trace.WalTraceRecorder? walTrace)
    {
        List<RaftNode> peers = [];
        for (int peerIndex = 0; peerIndex < options.NodeCount; peerIndex++)
        {
            if (peerIndex == nodeIndex)
                continue;

            peers.Add(new RaftNode($"localhost:{options.BasePort + peerIndex}"));
        }

        RaftConfiguration configuration = new()
        {
            NodeName = $"node{nodeIndex + 1}",
            NodeId = nodeIndex + 1,
            Host = "localhost",
            Port = options.BasePort + nodeIndex,
            InitialPartitions = options.PartitionCount,

            // The three determinism seams. TickSource makes every elapsed-time gate a function of
            // simulated time. EnableInternalTimers hands the tick itself to the harness.
            // EnableInternalSchedulingThreads, when the scenario asks for driven scheduling,
            // removes the node's own threads so its executors, write-ahead log and outbound
            // transport advance only when the harness advances them — which is what makes two runs
            // of one seed reach the same state at every step.
            TickSource = clock,
            EnableInternalTimers = false,
            EnableInternalSchedulingThreads = !options.DrivenScheduling,
            EnableSharedExecutorPool = true,

            // Election randomness is drawn from the seed, not from the process clock, so two
            // runs of one seed draw the same timeout on the same node.
            ElectionTimeoutSeed = unchecked((int)options.Seed) + nodeIndex,

            StartElectionTimeout = options.StartElectionTimeoutMs,
            EndElectionTimeout = options.EndElectionTimeoutMs,
            HeartbeatInterval = TimeSpan.FromMilliseconds(options.HeartbeatIntervalMs),
            RecentHeartbeat = TimeSpan.FromMilliseconds(options.HeartbeatIntervalMs / 2),
            VotingTimeout = TimeSpan.FromMilliseconds(options.StartElectionTimeoutMs * 2),
            CheckLeaderInterval = TimeSpan.FromMilliseconds(options.HeartbeatIntervalMs / 2),
            UpdateNodesInterval = TimeSpan.FromMilliseconds(options.HeartbeatIntervalMs * 2),
            TimerInitialDelay = TimeSpan.FromMilliseconds(options.HeartbeatIntervalMs / 2),

            // Quiescence parks a partition after an idle window measured on the same tick
            // source. A smoke run holds time still for long stretches, so leave it off until a
            // scenario family exercises it deliberately.
            EnableQuiescence = false,

            // Check-quorum ships on, with its window derived from StartElectionTimeout. Here that
            // window is 100 ms while a heartbeat's ack takes two 50 ms steps to return (one hop
            // per step each way), so a leader's freshest majority contact is always at the edge
            // of the window and it would step down on nearly every tick. A sweep run that way
            // measures leader churn instead of the faults it drew, and the churn starved the
            // checkpoint action's step budget on seed 3490179000269211394. Off until a scenario
            // family exercises it with a transport latency that fits inside the window.
            EnableCheckQuorum = false,

            // Each awaited step of an outbound snapshot transfer must finish inside this bound.
            // The production default is two minutes. A simulated step is an in-memory call that
            // finishes in microseconds unless a fault holds it, so a short bound costs a healthy
            // run nothing. A long bound would make a hung export cost two minutes of simulated
            // time: thousands of steps before the transfer gives up.
            //
            // Simulated time: the library reads the deadline from the tick source, and its wait
            // between two checks is the tick source's DelayAsync. So a hung step is abandoned when
            // the harness moves the clock past the bound, and at no other moment.
            SnapshotTransferStepTimeout = SnapshotTransferStepTimeout,
        };

        options.ConfigureNode?.Invoke(configuration);

        // After the hook, so no per-run configuration can drop it. Set before the manager exists,
        // because partitions restore while it starts and the restore is part of the trace.
        configuration.WalTraceSink = walTrace;

        RaftManager manager = new(
            configuration,
            new StaticDiscovery(peers),
            wal,
            transport,
            // Each node reads its own wall clock, so a scenario can move one of them.
            new HybridLogicalClock(() => wallClock.NowMilliseconds),
            logger);

        // Every node can serve and receive a whole-partition state transfer. Without this the
        // snapshot rescue path is unreachable in simulation — see SimulatedPartitionStateTransfer
        // for why an unrescuable follower makes the entire compaction family untestable.
        manager.RegisterPartitionStateTransfer(stateTransfer);

        // The application: it records every entry the library hands it, live or replayed. See
        // SimulatedPartitionStateTransfer.Apply for why the harness keeps one.
        manager.OnReplicationReceived += (partitionId, log) =>
        {
            stateTransfer.Apply(partitionId, log);
            return Task.FromResult(true);
        };

        manager.OnLogRestored += (partitionId, log) =>
        {
            stateTransfer.Apply(partitionId, log);
            return Task.FromResult(true);
        };

        return manager;
    }

    /// <summary>
    /// Begins joining the cluster and returns the join task.
    ///
    /// <para>The node is marked running before the join completes, and that is deliberate.
    /// Joining is not instantaneous here: it finishes only once the system partition elects a
    /// leader and commits the partition map, and with the internal timers off that election
    /// needs ticks the harness supplies. A node that only became tickable after its join
    /// returned could never join at all.</para>
    /// </summary>
    public async Task<Task> BeginStartAsync(CancellationToken cancellationToken)
    {
        await Manager.UpdateNodes().ConfigureAwait(false);
        LifecycleStatus = SimulationNodeLifecycleStatus.Running;
        return Manager.JoinCluster(cancellationToken);
    }

    /// <summary>
    /// Posts one check-leader tick into every partition executor on this node. This is what the
    /// wall-clock timer does in production; in a simulation the harness owns the call, so
    /// "a check-leader interval elapsed" becomes an explicit event.
    /// </summary>
    public void TickCheckLeader()
    {
        if (LifecycleStatus != SimulationNodeLifecycleStatus.Running)
            return;

        Manager.TimerService.TriggerCheckLeader();
    }

    /// <summary>
    /// Refreshes the membership view, the way the update-nodes timer does in production.
    ///
    /// <para>The harness calls <see cref="RaftManager.UpdateNodes"/> directly rather than the
    /// timer trigger. The trigger declines while the node has not finished joining, and it runs
    /// fire-and-forget so the step barrier could not wait for it. During a join the refresh is
    /// exactly what is needed: the routing table is empty until it runs, and a partition with no
    /// peers cannot campaign.</para>
    /// </summary>
    public async Task TickUpdateNodesAsync()
    {
        if (LifecycleStatus != SimulationNodeLifecycleStatus.Running)
            return;

        await Manager.UpdateNodes().ConfigureAwait(false);
    }

    /// <summary>
    /// Starts the membership refresh and returns its task without awaiting it.
    ///
    /// <para>Used when the harness drives the node's schedulers. <c>UpdateNodes</c> awaits
    /// partition operations of its own — learner promotion and dead-member eviction both ask the
    /// system partition — and those complete only when the driver runs. Awaiting it on the driving
    /// thread would park the driver inside the very call it has not yet driven. Production has the
    /// same shape: the timer fires this and does not wait for it.</para>
    /// </summary>
    public Task BeginTickUpdateNodes() =>
        LifecycleStatus == SimulationNodeLifecycleStatus.Running
            ? Manager.UpdateNodes()
            : Task.CompletedTask;

    /// <summary>
    /// Stops the node the way <c>SIGSTOP</c> stops a process: it consumes no ticks, and the
    /// consensus traffic addressed to it is stored rather than delivered or lost.
    ///
    /// <para><b>Why the wire has to freeze too.</b> An earlier version of this method only stopped
    /// the ticks. Its peers kept getting answered, so nothing about the run looked stopped, and the
    /// backlog that makes a resume interesting never formed. A paused process does not decline
    /// messages, it fails to read them; they wait in its socket and arrive together when it wakes.
    /// Several shipped defects live in exactly that burst.</para>
    ///
    /// <para><b>What still answers.</b> The handshake and the control-plane calls, because their
    /// replies are synchronous and carry real state — holding one fabricates an answer rather than
    /// delaying it. A paused node is therefore silent on the consensus path and still responsive on
    /// the control plane. It is a modelled limitation, not a property of a stopped process.</para>
    /// </summary>
    public void Pause()
    {
        if (LifecycleStatus != SimulationNodeLifecycleStatus.Running)
            return;

        LifecycleStatus = SimulationNodeLifecycleStatus.Paused;
        transport.FreezeEndpoint(Endpoint);
    }

    /// <summary>
    /// Wakes the node after <see cref="Pause"/>. Everything stored while it slept is delivered on
    /// the next step, oldest first.
    /// </summary>
    public void Resume()
    {
        if (LifecycleStatus != SimulationNodeLifecycleStatus.Paused)
            return;

        LifecycleStatus = SimulationNodeLifecycleStatus.Running;
        transport.ThawEndpoint(Endpoint);
    }

    /// <summary>Messages waiting for this node while it is paused or crashed.</summary>
    public int FrozenBacklog => transport.FrozenBacklog(Endpoint);

    /// <summary>
    /// Kills the node the way a power cut kills one: the process is gone, and the disk keeps only
    /// what it had fsynced.
    ///
    /// <para>The manager is disposed outright rather than asked to leave. A graceful leave is the
    /// opposite of a crash — it commits a roster change on the way out, which is exactly the
    /// courtesy a crashed node does not extend.</para>
    ///
    /// <para>The store survives, and that is the point of the whole exercise. Everything inside its
    /// fsync window is lost, so a run that wrote commit markers on the single-fsync fast path comes
    /// back missing them. Traffic addressed to the node is refused rather than stored, because a
    /// dead process keeps nothing — see <see cref="Transport.SimulatedTransport.MarkDown"/>.</para>
    ///
    /// <para>A store in <see cref="SimulatedWriteLatencyMode.Blocking"/> mode loses its power before
    /// the manager is disposed (<see cref="SimulatedWAL.CutPower"/>). The dispose joins the WAL
    /// threads, a WAL thread can wait on the clock, and nobody moves the clock during a crash. The
    /// default mode keeps the old order, so the writes a dispose makes still land, as they did in
    /// every crash recorded so far.</para>
    /// </summary>
    public void Crash()
    {
        if (LifecycleStatus == SimulationNodeLifecycleStatus.Crashed)
            return;

        LifecycleStatus = SimulationNodeLifecycleStatus.Crashed;
        CrashCount++;

        // Frozen so nothing in flight can reach a disposed manager, and marked down so the traffic
        // already stored for it dies with the process. A crash is not a deep pause: the socket goes
        // with the process, and a restart must not read messages written to the life before it.
        transport.FreezeEndpoint(Endpoint);
        transport.MarkDown(Endpoint);

        if (SimulatedWal is { WriteLatencyMode: SimulatedWriteLatencyMode.Blocking })
            SimulatedWal.CutPower();

        Manager.Dispose();

        long lostByLyingDisk = SimulatedWal?.ResolutionsLostByLyingDisk ?? 0;
        SimulatedWal?.Crash();
        StateTransfer.ReleaseHungExports();

        // The model's crash drops exactly the writes no synced write carried. A plain in-memory
        // store drops nothing, a store with a logical write latency also drops synced writes, and
        // the lying-disk fault drops fsynced resolutions; the trace stops at any of them. A blocking
        // latency keeps the contract: a sync write is durable when it returns, so the trace goes on.
        WalTrace?.RecordCrash(breaksFsyncContract:
            SimulatedWal is null
            || (SimulatedWal.WriteLatencyMode == SimulatedWriteLatencyMode.Logical
                && SimulatedWal.WriteLatencyMilliseconds > 0)
            || SimulatedWal.ResolutionsLostByLyingDisk > lostByLyingDisk);
    }

    /// <summary>
    /// True while this node's store holds a sync write that waits for the simulated clock to reach a
    /// deadline still ahead of it. Only a step ends such a wait.
    ///
    /// <para>The cluster reads this to tell a step barrier that waits on time from one that is only
    /// slow. In <see cref="SimulatedWriteLatencyMode.Blocking"/> mode an executor that calls the
    /// store, such as an election that records its vote, waits behind the sync write, and so does a
    /// drain or a view read queued on that executor.</para>
    /// </summary>
    public bool HasWriteWaitingOnClock =>
        SimulatedWal?.NextWriteDueMilliseconds is { } due && due > clock.LogicalMilliseconds;

    /// <summary>True when this node's store delays sync writes. See <see cref="HasWriteWaitingOnClock"/>.</summary>
    public bool HasBlockingStore =>
        SimulatedWal is { WriteLatencyMode: SimulatedWriteLatencyMode.Blocking };

    /// <summary>
    /// Rebuilds the node's process over the same disk, ready to be started again.
    ///
    /// <para>A restart builds a new <see cref="RaftManager"/>. Reusing the old one would keep the
    /// in-memory frontiers, terms and leader beliefs a restart is supposed to lose, and the
    /// scenario would then prove only that a node which never forgot anything still agrees with
    /// itself. What survives is the store, which is what survives a real restart.</para>
    ///
    /// <para>Rebuilding and starting are separate steps because the new manager has to be in the
    /// routing table before it refreshes its membership, and only the cluster owns that table. The
    /// caller rebuilds, republishes, then calls <see cref="BeginStartAsync"/>.</para>
    /// </summary>
    public void Rebuild()
    {
        if (LifecycleStatus == SimulationNodeLifecycleStatus.Running)
            throw new InvalidOperationException($"{Endpoint} is already running.");

        Manager = BuildManager(NodeIndex, options, clock, transport, logger, Wal, StateTransfer, WallClock, WalTrace);
        transport.ThawEndpoint(Endpoint);
        transport.MarkUp(Endpoint);
    }

    /// <summary>
    /// Reads one partition's consensus state on the partition executor thread, so no mutable
    /// state-machine field is read by the harness thread.
    ///
    /// <para><b>Null does not mean dead.</b> The read is a client-kind operation, and the executor
    /// refuses client operations until the partition's WAL restore has completed. A node that is
    /// running, acking appends and even leading can therefore answer null for as long as its
    /// restore is incomplete — which, when Phase 2 failed, is forever. A caller that drops null
    /// views and reasons about the rest is reasoning about a cluster minus its most interesting
    /// node; see <see cref="DescribePartitionState"/> for what to print instead.</para>
    /// </summary>
    public Task<RaftPartitionView?> GetPartitionViewAsync(int partitionId, CancellationToken cancellationToken) =>
        HasLiveManager
            ? Manager.GetPartitionViewAsync(partitionId, cancellationToken)
            : Task.FromResult<RaftPartitionView?>(null);

    /// <summary>
    /// Why this live node answered no view for <paramref name="partitionId"/>, from the executor's
    /// own restore bookkeeping. For a failure message: a node with an incomplete restore and a node
    /// that never materialized the partition are different findings, and the view read alone
    /// returns the same null for both.
    /// </summary>
    public string DescribePartitionState(int partitionId)
    {
        if (!HasLiveManager)
            return "no live manager";

        IPartitionProvider provider = Manager;

        RaftPartition? partition = partitionId == global::Kommander.System.RaftSystemConfig.SystemPartition
            ? provider.SystemPartition
            : provider.DataPartitions.FirstOrDefault(candidate => candidate.PartitionId == partitionId);

        if (partition is null)
            return "partition not materialized";

        if (partition.RestoreTask.IsFaulted)
            return $"restore failed: {partition.RestoreTask.Exception?.GetBaseException().Message}";

        return partition.Executor.IsRestored ? "restored" : "restore incomplete";
    }

    /// <summary>
    /// AppendEntries the partition answered before its restore completed in this node's current
    /// life — heartbeats acked with no position and entry batches refused. A restart scenario asserts
    /// this is positive to prove the leader really reached the node inside that window; 0 when the
    /// node has no live manager or the partition is not materialized.
    /// </summary>
    public long AppendsAnsweredBeforeRestore(int partitionId) =>
        FindLivePartition(partitionId)?.AppendsAnsweredBeforeRestore ?? 0;

    /// <summary>
    /// Whether the partition asked for a reseed that no snapshot has answered yet, in this node's
    /// current life. The cluster reads it when an import starts: an import that answers a reseed is
    /// one the node asked for (see <see cref="SimulationCluster.UnnecessarySnapshotImports"/>). False
    /// when the node has no live manager or the partition is not materialized.
    /// </summary>
    public bool IsReseedPending(int partitionId) =>
        FindLivePartition(partitionId)?.IsReseedPending ?? false;

    private RaftPartition? FindLivePartition(int partitionId)
    {
        if (!HasLiveManager)
            return null;

        IPartitionProvider provider = Manager;

        return partitionId == global::Kommander.System.RaftSystemConfig.SystemPartition
            ? provider.SystemPartition
            : provider.DataPartitions.FirstOrDefault(candidate => candidate.PartitionId == partitionId);
    }

    /// <summary>
    /// Waits until every partition executor on this node has drained its queues.
    ///
    /// <para>This is the step barrier. The executors run on real threads, so a snapshot taken
    /// while they are busy would capture a half-applied step. Draining first makes each step
    /// boundary a settled state, which is what the invariant checks are written against.</para>
    /// </summary>
    public async Task DrainAsync(CancellationToken cancellationToken)
    {
        if (!HasLiveManager)
            return;

        IPartitionProvider provider = Manager;

        List<Task> barriers = [];
        if (provider.SystemPartition is not null)
            barriers.Add(provider.SystemPartition.DrainAsync(cancellationToken));

        foreach (RaftPartition partition in provider.DataPartitions)
            barriers.Add(partition.DrainAsync(cancellationToken));

        if (barriers.Count > 0)
            await Task.WhenAll(barriers).ConfigureAwait(false);
    }

    /// <summary>
    /// True while this node's system coordinator has a queued or in-flight request. A step that
    /// ended while this is true would leave the partition proposals its messages produce unstarted.
    /// </summary>
    public bool HasPendingCoordinatorWork => HasLiveManager && Manager.SystemCoordinator.HasPendingWork;

    /// <summary>
    /// Set by the cluster before teardown when a graceful leave cannot work. See
    /// <see cref="SimulationCluster.DisposeAsync"/> for the condition.
    /// </summary>
    internal bool SkipGracefulLeave { get; set; }

    /// <inheritdoc />
    public async ValueTask DisposeAsync()
    {
        if (Interlocked.Exchange(ref disposed, 1) != 0)
            return;

        bool alreadyCrashed = LifecycleStatus == SimulationNodeLifecycleStatus.Crashed;
        LifecycleStatus = SimulationNodeLifecycleStatus.Stopped;

        // A crashed node has no manager left to leave gracefully; its store is all that remains.
        if (alreadyCrashed)
        {
            ReleaseStore();
            return;
        }

        // Faults are cleared before anything else. A graceful leave waits for a roster change to
        // commit, and a node still refusing writes can never commit one, so a fault left set by a
        // scenario turns every shutdown after it into a full timeout.
        SimulatedWal?.ClearFaults();

        // A blocking store loses its power first, for the reason Crash gives: the dispose joins the
        // WAL threads, and nobody moves the clock a waiting write needs. A graceful leave needs
        // writes that complete, so this node is disposed outright too.
        bool blockingStore = HasBlockingStore;

        if (blockingStore)
            SimulatedWal!.CutPower();

        // A driven node is disposed outright rather than asked to leave gracefully. A graceful
        // leave waits for roster changes to commit, and in driven mode nobody is left to drive
        // them: every one of its waits runs to its full timeout. Measured at roughly twelve
        // seconds per node, against a hundred milliseconds for the run it was tearing down.
        // Nothing is lost by skipping it — the whole cluster is being discarded, and graceful
        // leave has its own tests.
        if (drivenScheduling || SkipGracefulLeave || blockingStore)
        {
            Manager.Dispose();
            ReleaseStore();
            return;
        }

        try
        {
            await Manager.LeaveCluster(dispose: true, CancellationToken.None).ConfigureAwait(false);
        }
        catch (Exception)
        {
            // Teardown is best-effort: a run that already failed must still release its nodes.
            Manager.Dispose();
        }

        ReleaseStore();
    }

    /// <summary>
    /// Ends the store's life. The simulated store ignores an ordinary <c>Dispose</c> so that a crash
    /// does not destroy the disk it is supposed to leave behind, so teardown has to say so
    /// explicitly.
    /// </summary>
    private void ReleaseStore()
    {
        // A hung export is a detached task. Ending it here keeps it from outliving the test.
        StateTransfer.ReleaseHungExports();

        if (SimulatedWal is not null)
            SimulatedWal.DisposeStore();
        else
            Wal.Dispose();
    }
}
