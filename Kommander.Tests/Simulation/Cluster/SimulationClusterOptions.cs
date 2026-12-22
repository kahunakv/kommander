namespace Kommander.Tests.Simulation.Cluster;

/// <summary>
/// Parameters of a simulated cluster. Every value is recorded in the replay log, so a run is
/// reproducible from the options plus the seed.
/// </summary>
public sealed record SimulationClusterOptions
{
    /// <summary>Number of nodes. Raft needs an odd count for a clean majority.</summary>
    public int NodeCount { get; init; } = 3;

    /// <summary>Number of user partitions each node starts with.</summary>
    public int PartitionCount { get; init; } = 1;

    /// <summary>
    /// Seed for the run. It feeds <see cref="RaftConfiguration.ElectionTimeoutSeed"/> on each
    /// node, so the randomized election timeout is a function of the seed and the node index
    /// rather than of the process clock.
    /// </summary>
    public ulong Seed { get; init; } = 1;

    /// <summary>First TCP port. Node <c>i</c> listens on <c>BasePort + i</c>.</summary>
    public int BasePort { get; init; } = 8001;

    /// <summary>Election timeout lower bound in milliseconds, in simulated time.</summary>
    public int StartElectionTimeoutMs { get; init; } = 100;

    /// <summary>Election timeout upper bound in milliseconds, in simulated time.</summary>
    public int EndElectionTimeoutMs { get; init; } = 250;

    /// <summary>Heartbeat cadence in milliseconds, in simulated time.</summary>
    public int HeartbeatIntervalMs { get; init; } = 50;

    /// <summary>
    /// Cadence of the membership refresh in milliseconds, in simulated time. The harness drives
    /// it on this cadence because the internal timer that normally would is switched off.
    /// </summary>
    public long UpdateNodesIntervalMs { get; init; } = 100;

    /// <summary>
    /// When true the nodes own no scheduling threads and the harness drives their executors,
    /// write-ahead logs, and outbound transports itself.
    ///
    /// <para>Default false while the mode is being brought up. With it on, the driver must
    /// interleave the nodes rather than finish one at a time: an executor operation can be waiting
    /// for another node, and a driver that ran one node to idle before starting the next would be
    /// parked inside the one node it must leave.</para>
    /// </summary>
    public bool DrivenScheduling { get; init; }

    /// <summary>
    /// When true, every node stores its log in a <see cref="WAL.SimulatedWAL"/> rather than a plain
    /// in-memory one.
    ///
    /// <para>On by default. With no fault set the simulated store behaves exactly like the one it
    /// wraps, so nothing changes for a scenario that does not ask for a fault, and every scenario
    /// gains a log snapshot and a crash it can reach for.</para>
    /// </summary>
    public bool UseSimulatedWal { get; init; } = true;

    /// <summary>
    /// When true, the harness plays the SWIM failure detector: at every step, each live node marks
    /// a peer <c>Suspect</c> once the peer has had no probe path for one ping interval plus one ping
    /// timeout, and clears the suspicion once a path is back. See
    /// <see cref="SimulationCluster"/>'s <c>UpdateLivenessModel</c>.
    ///
    /// <para><b>Why it exists.</b> The harness turns the internal timers off, so no SWIM probe ever
    /// runs, and every peer stays <c>Alive</c> to every node unless a crash marks it by hand. That
    /// was harmless while quiescence was off. With quiescence on, a quiesced follower relies on
    /// SWIM to notice its leader is gone, so a partitioned leader of a quiesced partition would never
    /// be replaced, and a run would report the harness's missing detector as a liveness
    /// defect.</para>
    ///
    /// <para>Off by default, so the existing families keep the plans and the meaning they had.</para>
    /// </summary>
    public bool ModelSwimLiveness { get; init; }

    /// <summary>
    /// When true, the wall clock of every node counts from simulated time also in threaded mode. Driven
    /// mode always does. See <see cref="SimulatedWallClock"/>.
    ///
    /// <para>A scenario about a wrong clock needs it when it waits for the lead of a hybrid logical clock
    /// to go away: that lead shrinks only as the wall clock advances, and a real one does not follow the
    /// steps of the run. Off by default, so the existing scenarios keep the clock they had.</para>
    /// </summary>
    public bool SimulateWallClock { get; init; }

    /// <summary>
    /// When true, the harness plays the clock measurement of the SWIM ping: at every step, each running
    /// node measures the wall clock of every running peer that it can reach in both directions, with no
    /// round trip. See <see cref="SimulationCluster"/>'s <c>UpdateClockMeasurements</c>.
    ///
    /// <para><b>Why it exists.</b> The harness drives no SWIM pings, so without it no node ever learns
    /// that a clock is wrong, and a node that is out of line never gives up its leadership. A scenario
    /// that wants the real ping calls <c>RaftManager.PingAsync</c> itself.</para>
    ///
    /// <para>Off by default, so a run can also test the refusals alone.</para>
    /// </summary>
    public bool ModelClockPings { get; init; }

    /// <summary>
    /// Simulated milliseconds between a durable write and its fsync, applied to every node's store.
    /// Zero, the default, leaves no window for a crash to catch. Raise it to model a slow disk.
    /// </summary>
    public long WalWriteLatencyMilliseconds { get; init; }

    /// <summary>
    /// What a write latency does on every node's store: widen the window a crash can take
    /// (<see cref="SimulatedWriteLatencyMode.Logical"/>, the default), or delay the sync write until
    /// it is durable (<see cref="SimulatedWriteLatencyMode.Blocking"/>). See
    /// <see cref="SimulatedWAL.WriteLatencyMode"/>.
    ///
    /// <para>Blocking needs threaded scheduling. <see cref="SimulationCluster.StartAsync"/> refuses it
    /// with <see cref="DrivenScheduling"/>: the driving thread runs the write and is the only thread
    /// that moves the clock the write waits on.</para>
    /// </summary>
    public SimulatedWriteLatencyMode WalWriteLatencyMode { get; init; }

    /// <summary>
    /// When true, every node records its write-ahead events for the TLA+ trace validator (see
    /// <see cref="Trace.WalTraceRecorder"/> and <c>formal/README.md</c>). Off by default: a recorder
    /// holds every event of the run in memory.
    /// </summary>
    public bool RecordWalTrace { get; init; }

    /// <summary>
    /// Applied to every node's configuration after the defaults above. Use it to sample the
    /// safety-relevant configuration surface per run.
    /// </summary>
    public Action<RaftConfiguration>? ConfigureNode { get; init; }

    /// <summary>Scenario parameters for the replay-log header.</summary>
    public IReadOnlyDictionary<string, string> ToParameters() =>
        new Dictionary<string, string>
        {
            ["nodeCount"] = NodeCount.ToString(),
            ["partitionCount"] = PartitionCount.ToString(),
            ["seed"] = Seed.ToString(),
            ["startElectionTimeoutMs"] = StartElectionTimeoutMs.ToString(),
            ["endElectionTimeoutMs"] = EndElectionTimeoutMs.ToString(),
            ["heartbeatIntervalMs"] = HeartbeatIntervalMs.ToString(),
        };
}
