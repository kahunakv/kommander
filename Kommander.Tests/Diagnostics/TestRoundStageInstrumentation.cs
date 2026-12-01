using System.Diagnostics.Metrics;
using Kommander.Communication.Memory;
using Kommander.Diagnostics;
using Kommander.Discovery;
using Kommander.Time;
using Kommander.WAL;
using Microsoft.Extensions.Logging;

namespace Kommander.Tests.Diagnostics;

/// <summary>
/// Pins the shape of the <c>raft.round.stage_ms</c> histogram (<see cref="RoundStageInstrumentation"/>)
/// on a three-node in-memory cluster, and the split of <c>leader.resume</c> on a single-voter one.
///
/// <para>The assertions are structural, never on absolute timings: every successful call records
/// each leader-chain stage once; the follower stages appear; and, per call, the serial stages of
/// the leader chain are sub-intervals of the round in series, so their totals cannot exceed the
/// round total. That check is what proves the stages do not overlap or double-count. The leader's
/// own write (<c>leader.wal</c>, <c>leader.wal_completion</c>) runs beside the fan-out and the
/// replication (<see cref="RaftConfiguration.FanOutBeforeLocalWrite"/>, the default), and the
/// quorum waits for it, so it must fit inside those two instead.</para>
///
/// <para>Serialized in the cluster collection: the switch and the histogram are process-wide,
/// and a cluster from another test would add its own stages to the listener.</para>
/// </summary>
[Collection(ClusterIntegrationCollection.Name)]
public sealed class TestRoundStageInstrumentation
{
    private const int Calls = 40;

    private static readonly string[] LeaderChain =
    [
        "leader.queue",
        "leader.propose",
        "leader.wal",
        "leader.wal_completion",
        "leader.fanout",
        "leader.replication",
        "leader.resume",
    ];

    /// <summary>The stages that may be negative (see <see cref="RoundStage.WalLeaderReturnGap"/>).</summary>
    private static readonly string[] SignedStages = ["wal.leader.return_gap", "wal.follower.return_gap"];

    /// <summary>The leader-chain stages that run one after the other with the fan-out ahead of the local write.</summary>
    private static readonly string[] SerialChain =
    [
        "leader.queue",
        "leader.propose",
        "leader.fanout",
        "leader.replication",
        "leader.resume",
    ];

    private readonly ILogger<IRaft> logger;

    public TestRoundStageInstrumentation(ITestOutputHelper outputHelper)
    {
        ILoggerFactory lf = LoggerFactory.Create(b => b
            .AddXUnit(outputHelper)
            .SetMinimumLevel(LogLevel.Warning));
        logger = lf.CreateLogger<IRaft>();
    }

    [Fact]
    public async Task Enabled_RecordsEveryLeaderStageOncePerCall_AndTheChainFitsInsideTheRound()
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        RaftManager[] nodes = await BuildThreeNodeCluster(ct);

        using StageRecorder recorder = new();

        try
        {
            RaftManager leader = await FindLeader(nodes, partitionId: 1, ct);

            // Warm the path so the first measured call is not a leadership-barrier edge case.
            Assert.True((await leader.ReplicateLogs(1, "stage", [new byte[32]], cancellationToken: ct)).Success);

            RoundStageInstrumentation.Enabled = true;
            recorder.Clear();

            byte[][] batch = [.. Enumerable.Range(0, 8).Select(_ => new byte[64])];
            for (int i = 0; i < Calls; i++)
            {
                RaftReplicationResult result = await leader.ReplicateLogs(1, "stage", batch, cancellationToken: ct);
                Assert.True(result.Success, $"call {i}: {result.Status}");
            }

            RoundStageInstrumentation.Enabled = false;

            // The follower side of the last call can still be in flight when the caller resumes
            // (only one follower is needed for the quorum). Give it a moment before reading.
            await Task.Delay(TestTimeouts.Scale(200), ct);

            Dictionary<string, (long Count, double SumMs)> stages = recorder.Snapshot();

            // The return gaps are signed by design: negative when the next write was queued before the
            // previous one ended. Every other stage is an interval.
            Assert.DoesNotContain(recorder.NegativeStages, stage => !SignedStages.Contains(stage));

            Assert.Equal(Calls, stages["leader.round"].Count);
            foreach (string stage in LeaderChain)
            {
                Assert.True(stages.ContainsKey(stage), $"missing stage {stage}");
                Assert.Equal(Calls, stages[stage].Count);
            }

            AssertResumeHalvesAddUp(stages);

            Assert.True(stages["leader.ack"].Count == Calls, "one quorum-making ack per call");
            Assert.True(stages["leader.ack_queue"].Count >= Calls, "every ack waits in the executor queue");
            Assert.True(stages["leader.commit_wal"].Count >= Calls - 1, "the commit marker is written for each call");

            foreach (string stage in new[] { "follower.queue", "follower.append", "follower.wal", "follower.wal_completion", "follower.ack" })
                Assert.True(stages.TryGetValue(stage, out (long Count, double SumMs) s) && s.Count >= Calls, $"stage {stage}: {(stages.TryGetValue(stage, out s) ? s.Count : 0)} samples");

            Assert.True(stages["transport.dispatch"].Count >= Calls * 2, "at least one append per follower per call");

            // The WAL gaps: on the leader, each call's commit marker and the end of its propose write
            // are followed by the next call's propose, for every call but the last.
            Assert.True(stages.TryGetValue("wal.leader.marker_gap", out (long Count, double SumMs) markerGap) && markerGap.Count >= Calls - 1,
                $"wal.leader.marker_gap: {markerGap.Count} samples");
            Assert.True(stages.TryGetValue("wal.leader.return_gap", out (long Count, double SumMs) returnGap) && returnGap.Count >= Calls - 1,
                $"wal.leader.return_gap: {returnGap.Count} samples");
            Assert.True(stages.ContainsKey("wal.follower.marker_gap"), "the followers' commit notices are followed by the next append");

            // Per call, the serial stages are disjoint sub-intervals of the round in series, so their
            // total cannot exceed the round total. The leader's own write runs beside the fan-out and
            // the replication, and the quorum waits for it, so it fits inside those two. A small
            // tolerance covers the WAL stage, which is measured on the scheduler's tick source (the
            // stopwatch here) with its own rounding.
            double chainMs = SerialChain.Sum(s => stages[s].SumMs);
            double roundMs = stages["leader.round"].SumMs;
            Assert.True(chainMs <= roundMs * 1.01 + 0.5, $"leader chain {chainMs:0.000} ms exceeds the round {roundMs:0.000} ms");

            double localWriteMs = stages["leader.wal"].SumMs + stages["leader.wal_completion"].SumMs;
            double besideMs = stages["leader.fanout"].SumMs + stages["leader.replication"].SumMs;
            Assert.True(localWriteMs <= besideMs * 1.01 + 0.5, $"leader write {localWriteMs:0.000} ms exceeds the fan-out and replication {besideMs:0.000} ms it runs beside");
        }
        finally
        {
            RoundStageInstrumentation.Enabled = false;
            foreach (RaftManager node in nodes)
                node.Dispose();
        }
    }

    [Fact]
    public async Task Disabled_RecordsNothing_EvenWithAListener()
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        RaftManager[] nodes = await BuildThreeNodeCluster(ct);

        using StageRecorder recorder = new();

        try
        {
            RoundStageInstrumentation.Enabled = false;
            Assert.False(RoundStageInstrumentation.IsActive);

            RaftManager leader = await FindLeader(nodes, partitionId: 1, ct);
            recorder.Clear();

            for (int i = 0; i < 10; i++)
                Assert.True((await leader.ReplicateLogs(1, "stage", [new byte[32]], cancellationToken: ct)).Success);

            Assert.Empty(recorder.Snapshot());
        }
        finally
        {
            foreach (RaftManager node in nodes)
                node.Dispose();
        }
    }


    /// <summary>
    /// On a single-voter partition the leader's own write makes the quorum, so the ticket is released
    /// in the propose completion's executor turn, and that turn then applies the batch. The caller
    /// gets its waiter with the answer of that turn, so it resumes at the release and
    /// <c>leader.resume</c> must not carry the apply. The apply here spins for a known time on the
    /// stage clock: over the run it adds up to far more than any hop to the thread pool.
    ///
    /// <para>When the caller fetched its waiter with a second executor request, that request waited
    /// behind the apply and <c>leader.resume_fetch</c> carried all of it. This test failed then with
    /// the fetch half above the apply time.</para>
    /// </summary>
    [Fact]
    public async Task SingleVoter_ResumeDoesNotCarryTheApplyThatRunsAfterTheRelease()
    {
        const int applyMs = 2;

        CancellationToken ct = TestContext.Current.CancellationToken;
        RaftManager node = MakeNode(new InMemoryCommunication(), 8944, []);

        node.OnReplicationReceived += (_, _) =>
        {
            ValueStopwatch spin = ValueStopwatch.StartNew();
            while (spin.GetElapsedMilliseconds() < applyMs)
                Thread.SpinWait(8);

            return Task.FromResult(true);
        };

        using StageRecorder recorder = new();

        try
        {
            await node.JoinCluster(ct);
            RaftManager leader = await FindLeader([node], partitionId: 1, ct);

            // Warm the path so the first measured call is not a leadership-barrier edge case.
            Assert.True((await leader.ReplicateLogs(1, "stage", [new byte[32]], cancellationToken: ct)).Success);

            RoundStageInstrumentation.Enabled = true;
            recorder.Clear();

            for (int i = 0; i < Calls; i++)
            {
                RaftReplicationResult result = await leader.ReplicateLogs(1, "stage", [new byte[64]], cancellationToken: ct);
                Assert.True(result.Success, $"call {i}: {result.Status}");
            }

            RoundStageInstrumentation.Enabled = false;

            Dictionary<string, (long Count, double SumMs)> stages = recorder.Snapshot();

            // The return gaps are signed by design: negative when the next write was queued before the
            // previous one ended. Every other stage is an interval.
            Assert.DoesNotContain(recorder.NegativeStages, stage => !SignedStages.Contains(stage));
            Assert.Equal(Calls, stages["leader.round"].Count);
            Assert.Equal(Calls, stages["leader.resume"].Count);
            AssertResumeHalvesAddUp(stages);

            // Half the apply time is the bound: a resume behind the apply carries all of it, and a
            // resume at the release carries none, so nothing in between is a pass by accident.
            double resumeMs = stages["leader.resume"].SumMs;
            Assert.True(
                resumeMs < Calls * applyMs / 2.0,
                $"leader.resume is {resumeMs:0.000} ms over {Calls} calls with {Calls * applyMs} ms of apply after the releases: the caller waits behind the apply (leader.resume_fetch {stages["leader.resume_fetch"].SumMs:0.000} ms, leader.resume_hop {stages["leader.resume_hop"].SumMs:0.000} ms)");
        }
        finally
        {
            RoundStageInstrumentation.Enabled = false;
            node.Dispose();
        }
    }

    /// <summary>
    /// The same fact without a clock: the application's apply is held on a gate, and the proposer's
    /// call must return while it is held. The ticket is released before the apply starts, the
    /// answer of that turn carries the waiter, and nothing the caller needs is behind the apply.
    /// A caller that fetched its waiter from the executor would wait here until the gate opens.
    /// </summary>
    [Fact]
    public async Task SingleVoter_CallerResumesWhileTheApplyIsStillRunning()
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        RaftManager node = MakeNode(new InMemoryCommunication(), 8946, []);

        const int heldPayloadBytes = 64;

        TaskCompletionSource applyStarted = new(TaskCreationOptions.RunContinuationsAsynchronously);
        TaskCompletionSource gate = new(TaskCreationOptions.RunContinuationsAsynchronously);

        // Only the measured entry is held, by its size. A flag set after the warm-up call returned
        // would also catch the warm-up's own apply, which may not have run yet: its caller resumes
        // at the release too. The measured proposal would then queue behind that held turn.
        node.OnReplicationReceived += async (_, log) =>
        {
            if (log.LogData?.Length == heldPayloadBytes)
            {
                applyStarted.TrySetResult();
                await gate.Task.ConfigureAwait(false);
            }

            return true;
        };

        try
        {
            await node.JoinCluster(ct);
            RaftManager leader = await FindLeader([node], partitionId: 1, ct);

            Assert.True((await leader.ReplicateLogs(1, "stage", [new byte[32]], cancellationToken: ct)).Success);

            Task<RaftReplicationResult> call = leader.ReplicateLogs(1, "stage", [new byte[heldPayloadBytes]], cancellationToken: ct);

            RaftReplicationResult result = await call.WaitAsync(TestTimeouts.Scale(TimeSpan.FromSeconds(10)), ct);

            Assert.True(result.Success, result.Status.ToString());

            // The apply did start and is still held: the call returned beside it, not after it.
            await applyStarted.Task.WaitAsync(TestTimeouts.Scale(TimeSpan.FromSeconds(10)), ct);
            Assert.False(gate.Task.IsCompleted);
        }
        finally
        {
            gate.TrySetResult();
            node.Dispose();
        }
    }

    /// <summary>
    /// The two halves of <c>leader.resume</c> are recorded with it: one sample each per call, and
    /// they add up to it (the tolerance is for the conversion of ticks to milliseconds).
    /// </summary>
    private static void AssertResumeHalvesAddUp(Dictionary<string, (long Count, double SumMs)> stages)
    {
        Assert.Equal(Calls, stages["leader.resume_fetch"].Count);
        Assert.Equal(Calls, stages["leader.resume_hop"].Count);

        double halvesMs = stages["leader.resume_fetch"].SumMs + stages["leader.resume_hop"].SumMs;
        Assert.Equal(stages["leader.resume"].SumMs, halvesMs, tolerance: 0.001);
    }

    /// <summary>Collects count and sum per stage from the histogram, for the whole process.</summary>
    private sealed class StageRecorder : IDisposable
    {
        private readonly MeterListener listener = new();
        private readonly object sync = new();
        private readonly Dictionary<string, (long Count, double SumMs)> stages = [];

        public List<string> NegativeStages { get; } = [];

        public StageRecorder()
        {
            listener.InstrumentPublished = (instrument, l) =>
            {
                if (instrument.Meter.Name == KommanderMetrics.MeterName && instrument.Name == RoundStageInstrumentation.HistogramName)
                    l.EnableMeasurementEvents(instrument);
            };

            listener.SetMeasurementEventCallback<double>((_, value, tags, _) =>
            {
                foreach (KeyValuePair<string, object?> tag in tags)
                {
                    if (tag.Key != RoundStageInstrumentation.StageTag || tag.Value is not string name)
                        continue;

                    // Never assert here: this runs on the Kommander thread that recorded the value.
                    lock (sync)
                    {
                        if (value < 0)
                            NegativeStages.Add(name);

                        (long count, double sum) = stages.GetValueOrDefault(name);
                        stages[name] = (count + 1, sum + value);
                    }
                }
            });

            listener.Start();
        }

        public void Clear()
        {
            lock (sync)
                stages.Clear();
        }

        public Dictionary<string, (long Count, double SumMs)> Snapshot()
        {
            lock (sync)
                return new(stages);
        }

        public void Dispose() => listener.Dispose();
    }

    private async Task<RaftManager[]> BuildThreeNodeCluster(CancellationToken ct)
    {
        InMemoryCommunication communication = new();

        RaftManager[] nodes =
        [
            MakeNode(communication, 8941, ["localhost:8942", "localhost:8943"]),
            MakeNode(communication, 8942, ["localhost:8941", "localhost:8943"]),
            MakeNode(communication, 8943, ["localhost:8941", "localhost:8942"]),
        ];

        communication.SetNodes(nodes.ToDictionary(n => n.GetLocalEndpoint(), n => (IRaft)n));

        foreach (RaftManager node in nodes)
            await node.UpdateNodes();

        await Task.WhenAll(nodes.Select(n => n.JoinCluster(ct)));
        return nodes;
    }

    private RaftManager MakeNode(InMemoryCommunication communication, int port, string[] peers)
    {
        RaftConfiguration config = new()
        {
            NodeName = $"node{port}",
            NodeId = port,
            Host = "localhost",
            Port = port,
            InitialPartitions = 1,
            HeartbeatInterval = TimeSpan.FromMilliseconds(50),
            RecentHeartbeat = TimeSpan.FromMilliseconds(25),
            VotingTimeout = TimeSpan.FromMilliseconds(250),
            CheckLeaderInterval = TimeSpan.FromMilliseconds(25),
            UpdateNodesInterval = TimeSpan.FromMilliseconds(50),
            TimerInitialDelay = TimeSpan.FromMilliseconds(25),
            StartElectionTimeout = 100,
            EnableQuiescence = false,
            EndElectionTimeout = 250,
        };

        return new RaftManager(
            config,
            new StaticDiscovery([.. peers.Select(e => new RaftNode(e))]),
            new InMemoryWAL(logger),
            communication,
            new HybridLogicalClock(),
            logger);
    }

    private static async Task<RaftManager> FindLeader(RaftManager[] nodes, int partitionId, CancellationToken ct)
    {
        ValueStopwatch sw = ValueStopwatch.StartNew();
        while (sw.GetElapsedMilliseconds() < TestTimeouts.Scale(15_000))
        {
            foreach (RaftManager node in nodes)
            {
                if (await node.AmILeaderQuick(partitionId))
                    return node;
            }

            await Task.Delay(25, ct);
        }

        throw new TimeoutException($"No leader for partition {partitionId}.");
    }
}
