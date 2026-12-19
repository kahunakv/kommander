using System.Text.Json;
using Kommander.Communication;
using Kommander.Data;
using Kommander.Discovery;
using Kommander.Gossip;
using Kommander.System;
using Kommander.System.Protos;
using Kommander.Time;
using Kommander.WAL;
using Kommander.WAL.IO;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;
using Google.Protobuf;

namespace Kommander.Tests.Scheduler;

/// <summary>
/// Unit tests for per-partition replica placement: the committed
/// AddReplica / PromoteReplica / RemoveReplica lifecycle on the coordinator, partial
/// materialization in <c>StartUserPartitions</c> (a node hosts only ranges it replicates),
/// the per-partition peer/quorum seam, and initial placement at the configured
/// replication factor.
///
/// All tests run without a real Raft cluster: replication is intercepted with
/// <see cref="RaftSystemCoordinator.ReplicateOverride"/> and maps are injected through the
/// coordinator channel, mirroring <see cref="TestRaftSystemCoordinator"/>.
/// </summary>
public sealed class TestReplicaPlacement
{
    private const string Local = "localhost:9000";

    private static RaftManager Build(
        int replicationFactor = 0, List<RaftNode>? peers = null, int initialPartitions = 0,
        bool enablePlacementRebalancer = false,
        Kommander.Communication.Memory.InMemoryCommunication? communication = null,
        TimeSpan? learnerPromotionStableWindow = null,
        TimeSpan? learnerPromotionStallWarningAfter = null,
        ILogger<IRaft>? logger = null)
    {
        RaftConfiguration config = new()
        {
            Host = "localhost",
            Port = 9000,
            InitialPartitions = initialPartitions,
            ReplicationFactor = replicationFactor,
            EnablePlacementRebalancer = enablePlacementRebalancer
        };
        if (learnerPromotionStableWindow is { } window)
            config.LearnerPromotionStableWindow = window;
        if (learnerPromotionStallWarningAfter is { } warnAfter)
            config.LearnerPromotionStallWarningAfter = warnAfter;
        return new(
            config,
            new StaticDiscovery(peers ?? []),
            new InMemoryWAL(NullLogger<IRaft>.Instance),
            communication ?? new Kommander.Communication.Memory.InMemoryCommunication(),
            new HybridLogicalClock(),
            logger ?? NullLogger<IRaft>.Instance
        );
    }

    /// <summary>Collects log lines by level so a test can assert on the placement diagnostics.</summary>
    private sealed class CapturingLogger : ILogger<IRaft>
    {
        private readonly List<(LogLevel Level, string Message)> messages = [];
        private readonly object sync = new();

        public int Count(LogLevel level, string substring)
        {
            lock (sync)
                return messages.Count(m => m.Level == level && m.Message.Contains(substring, StringComparison.Ordinal));
        }

        public IDisposable? BeginScope<TState>(TState state) where TState : notnull => null;

        public bool IsEnabled(LogLevel logLevel) => logLevel != LogLevel.None;

        public void Log<TState>(LogLevel logLevel, EventId eventId, TState state, Exception? exception,
                                Func<TState, Exception?, string> formatter)
        {
            lock (sync)
                messages.Add((logLevel, formatter(state, exception)));
        }
    }

    private static byte[] SerializeMessage(string key, string value)
    {
        RaftSystemMessage msg = new() { Key = key, Value = value };
        using MemoryStream ms = new();
        msg.WriteTo(ms);
        return ms.ToArray();
    }

    private static RaftSystemRequest MakeConfigReplicated(List<RaftPartitionRange> ranges, long mapVersion = 1) =>
        new(RaftSystemRequestType.ConfigReplicated,
            SerializeMessage(
                RaftSystemConfigKeys.Partitions,
                JsonSerializer.Serialize(new RaftPartitionMap { MapVersion = mapVersion, Partitions = ranges })));

    private static Task WaitForIdleAsync(RaftManager manager) =>
        manager.SystemCoordinator.DrainAsync().WaitAsync(TimeSpan.FromSeconds(5));

    /// <summary>
    /// Accepts every map replication and every membership-fence confirmation: these tests run
    /// without a Raft quorum on the data ranges, so the quorum-confirmed leadership a replica change
    /// requires (<see cref="RaftSystemCoordinator.ConfirmPartitionLeadershipOverride"/>) is granted
    /// here and refused explicitly by <see cref="DenyPartitionLeadership"/> where a test needs it.
    /// </summary>
    private static void AcceptReplication(RaftManager manager, List<byte[]>? payloads = null)
    {
        manager.SystemCoordinator.ConfirmPartitionLeadershipOverride = static (_, _) => Task.FromResult(true);
        manager.SystemCoordinator.ReplicateOverride = (_, data, _, _) =>
        {
            payloads?.Add(data);
            return Task.FromResult(new RaftReplicationResult(true, RaftOperationStatus.Success, HLCTimestamp.Zero, 1));
        };
    }

    /// <summary>The membership fence cannot confirm the target partition's leadership.</summary>
    private static void DenyPartitionLeadership(RaftManager manager) =>
        manager.SystemCoordinator.ConfirmPartitionLeadershipOverride = static (_, _) => Task.FromResult(false);

    private static RaftReplica Replica(string endpoint, RaftReplicaRole role = RaftReplicaRole.Voter, long since = 1) =>
        new() { Endpoint = endpoint, Role = role, SinceGeneration = since };

    private static List<RaftPartitionRange> PlacedRange(
        int partitionId, long generation, params RaftReplica[] replicas) =>
        [
            new()
            {
                PartitionId = partitionId,
                StartRange = 0,
                EndRange = int.MaxValue,
                Generation = generation,
                State = RaftPartitionState.Active,
                RoutingMode = RaftRoutingMode.HashRange,
                Replicas = [.. replicas]
            }
        ];

    private static async Task<(RaftOperationStatus Status, long Generation)> SendReplicaChange(
        RaftManager manager, RaftSystemRequestType type, int partitionId, string endpoint)
    {
        TaskCompletionSource<(RaftOperationStatus Status, long Generation)> tcs =
            new(TaskCreationOptions.RunContinuationsAsynchronously);
        manager.SystemCoordinator.Send(new RaftSystemRequest(type, partitionId, endpoint, 0, tcs));
        return await tcs.Task.WaitAsync(TimeSpan.FromSeconds(5));
    }

    private static RaftPartitionRange MapEntry(RaftManager manager, int partitionId) =>
        Assert.Single(manager.GetPartitionMap(), r => r.PartitionId == partitionId);

    // ── Partial materialization ──────────────────────────────────────────────

    [Fact]
    public async Task StartUserPartitions_HostsOnlyRangesWithLocalReplica()
    {
        RaftManager manager = Build();
        using (manager)
        {
            List<RaftPartitionRange> ranges =
            [
                ..PlacedRange(1, 1, Replica(Local), Replica("b:1"), Replica("c:1")),
                ..PlacedRange(2, 1, Replica("b:1"), Replica("c:1"), Replica("d:1"))
            ];
            ranges[1].StartRange = 100; // avoid overlapping hash ranges in the same map

            manager.SystemCoordinator.Send(MakeConfigReplicated(ranges));
            await WaitForIdleAsync(manager);

            Assert.True(manager.IsInitialized);
            Assert.True(manager.Partitions.ContainsKey(1));   // local is a replica
            Assert.False(manager.Partitions.ContainsKey(2));  // local is not — never materialized

            // Routing still sees the whole committed map, hosted or not.
            Assert.Equal(2, manager.GetPartitionMap().Count);
            Assert.Equal(1, manager.GetPartitionGeneration(2));
        }
    }

    [Fact]
    public async Task StartUserPartitions_EmptyReplicas_LegacyFullReplication_HostsEverything()
    {
        RaftManager manager = Build();
        using (manager)
        {
            List<RaftPartitionRange> ranges =
            [
                new() { PartitionId = 1, StartRange = 0, EndRange = int.MaxValue }
            ];

            manager.SystemCoordinator.Send(MakeConfigReplicated(ranges));
            await WaitForIdleAsync(manager);

            Assert.True(manager.Partitions.ContainsKey(1));
            Assert.Empty(manager.GetPartitionReplicas(1)); // legacy: empty set = every voter
        }
    }

    [Fact]
    public async Task StartUserPartitions_LocalReplicaRemoved_StopsHostingPartition()
    {
        RaftManager manager = Build();
        using (manager)
        {
            manager.SystemCoordinator.Send(MakeConfigReplicated(
                PlacedRange(1, 1, Replica(Local), Replica("b:1"), Replica("c:1"))));
            await WaitForIdleAsync(manager);
            Assert.True(manager.Partitions.ContainsKey(1));

            // Committed map drops the local replica (final RemoveReplica commit as observed by
            // the departing node): the partition must leave the routing dictionaries.
            manager.SystemCoordinator.Send(MakeConfigReplicated(
                PlacedRange(1, 3, Replica("b:1"), Replica("c:1"), Replica("d:1")), mapVersion: 2));
            await WaitForIdleAsync(manager);

            Assert.False(manager.Partitions.ContainsKey(1));

            // The committed map (and its generation) remains visible for routing/forwarding.
            Assert.Equal(3, manager.GetPartitionGeneration(1));
        }
    }

    /// <summary>
    /// The node leaves a partition (the reclaim drops its WAL) and gets it back as a learner before the
    /// padded HLC floor is in the past. The log is empty on purpose, so the restore must not take the
    /// HLC floor fallback: the node clock is shared by every partition, and a clock 10 s ahead ends
    /// HLC-measured leases early on every node that gets a message from this one (Kahuna DST seed 2029).
    /// </summary>
    [Fact]
    public async Task StartUserPartitions_HostedAgainAfterReclaim_KeepsTheNodeClockAtRealTime()
    {
        CapturingLogger logger = new();
        RaftManager manager = Build(logger: logger);
        using (manager)
        {
            ((FairReadScheduler)manager.ReadScheduler).Start();
            ((FairWalScheduler)manager.WalScheduler).Start();

            manager.SystemCoordinator.Send(MakeConfigReplicated(
                PlacedRange(1, 1, Replica(Local), Replica("b:1"), Replica("c:1"))));
            await WaitForIdleAsync(manager);
            await manager.Partitions[1].RestoreTask.WaitAsync(TimeSpan.FromSeconds(5), TestContext.Current.CancellationToken);

            // One hour instead of the production 10 s, so a slow test host cannot reach the floor.
            long floorL = DateTimeOffset.UtcNow.ToUnixTimeMilliseconds() + 3_600_000;
            Assert.True(manager.WalAdapter.PersistHlcFloor(1, floorL));

            manager.SystemCoordinator.Send(MakeConfigReplicated(
                PlacedRange(1, 3, Replica("b:1"), Replica("c:1"), Replica("d:1")), mapVersion: 2));
            await WaitForIdleAsync(manager);

            // The reclaim runs in the background after the partition left the dictionaries.
            long deadline = Environment.TickCount64 + 5_000;
            while (logger.Count(LogLevel.Information, "WAL reclaimed") == 0 && Environment.TickCount64 < deadline)
                await Task.Delay(10, TestContext.Current.CancellationToken);
            Assert.Equal(1, logger.Count(LogLevel.Information, "WAL reclaimed"));

            manager.SystemCoordinator.Send(MakeConfigReplicated(
                PlacedRange(1, 5, Replica("b:1"), Replica("c:1"), Replica(Local, RaftReplicaRole.Learner, since: 5)),
                mapVersion: 3));
            await WaitForIdleAsync(manager);
            await manager.Partitions[1].RestoreTask.WaitAsync(TimeSpan.FromSeconds(5), TestContext.Current.CancellationToken);

            Assert.Equal(0, logger.Count(LogLevel.Warning, "Restore HLC floor fallback"));
            HLCTimestamp now = manager.HybridLogicalClock.SendOrLocalEvent(manager.LocalNodeId);
            Assert.True(now.L < floorL, $"The node clock {now} took the reclaimed partition's HLC floor {floorL}");
        }
    }

    // ── Per-partition peer set and quorum seam ───────────────────────────────

    [Fact]
    public async Task PartitionPeersAndVoters_ResolveFromReplicaSet()
    {
        RaftManager manager = Build();
        using (manager)
        {
            manager.SystemCoordinator.Send(MakeConfigReplicated(
                PlacedRange(1, 1,
                    Replica(Local),
                    Replica("b:1"),
                    Replica("c:1", RaftReplicaRole.Learner))));
            await WaitForIdleAsync(manager);

            // Peers = replica set minus self; the learner is a peer (it must receive appends).
            Assert.Equal(["b:1", "c:1"], manager.GetPartitionPeers(1).Select(n => n.Endpoint).Order());

            // Quorum counts only Voter replicas: the learner and non-replicas are excluded.
            Assert.True(manager.IsPartitionVoter(1, Local));
            Assert.True(manager.IsPartitionVoter(1, "b:1"));
            Assert.False(manager.IsPartitionVoter(1, "c:1"));
            Assert.False(manager.IsPartitionVoter(1, "d:1"));

            IReadOnlyList<RaftReplica> replicas = manager.GetPartitionReplicas(1);
            Assert.Equal(3, replicas.Count);
            Assert.Equal(RaftReplicaRole.Learner, Assert.Single(replicas, r => r.Endpoint == "c:1").Role);
        }
    }

    [Fact]
    public async Task GetEffectiveReplicationFactor_PrefersRangeOverride()
    {
        RaftManager manager = Build(replicationFactor: 3);
        using (manager)
        {
            List<RaftPartitionRange> ranges = PlacedRange(1, 1, Replica(Local), Replica("b:1"));
            ranges[0].ReplicationFactor = 5;

            manager.SystemCoordinator.Send(MakeConfigReplicated(ranges));
            await WaitForIdleAsync(manager);

            Assert.Equal(5, manager.GetEffectiveReplicationFactor(1));
            Assert.Equal(3, manager.GetEffectiveReplicationFactor(99)); // unknown → global default
        }
    }

    // ── Replica lifecycle: AddReplica ────────────────────────────────────────

    [Fact]
    public async Task AddReplica_AppendsLearnerAndBumpsGeneration()
    {
        RaftManager manager = Build();
        using (manager)
        {
            AcceptReplication(manager);
            manager.SystemCoordinator.Send(MakeConfigReplicated(
                PlacedRange(1, 5, Replica(Local), Replica("b:1"), Replica("c:1"))));
            await WaitForIdleAsync(manager);

            (RaftOperationStatus status, long generation) =
                await SendReplicaChange(manager, RaftSystemRequestType.AddReplica, 1, "d:1");

            Assert.Equal(RaftOperationStatus.Success, status);
            Assert.Equal(6, generation); // one committed mutation, one generation bump

            RaftPartitionRange entry = MapEntry(manager, 1);
            RaftReplica added = Assert.Single(entry.Replicas, r => r.Endpoint == "d:1");
            Assert.Equal(RaftReplicaRole.Learner, added.Role);
            Assert.Equal(6, added.SinceGeneration);
        }
    }

    [Fact]
    public async Task AddReplica_SecondTransitional_RejectedSingleMover()
    {
        RaftManager manager = Build();
        using (manager)
        {
            AcceptReplication(manager);
            manager.SystemCoordinator.Send(MakeConfigReplicated(
                PlacedRange(1, 1,
                    Replica(Local),
                    Replica("b:1"),
                    Replica("c:1", RaftReplicaRole.Learner))));
            await WaitForIdleAsync(manager);

            (RaftOperationStatus status, _) =
                await SendReplicaChange(manager, RaftSystemRequestType.AddReplica, 1, "d:1");

            Assert.Equal(RaftOperationStatus.ConcurrentMembershipChange, status);
            Assert.DoesNotContain(MapEntry(manager, 1).Replicas, r => r.Endpoint == "d:1");
        }
    }

    [Fact]
    public async Task AddReplica_OnLegacyRange_Rejected()
    {
        RaftManager manager = Build();
        using (manager)
        {
            AcceptReplication(manager);
            manager.SystemCoordinator.Send(MakeConfigReplicated(
                [new RaftPartitionRange { PartitionId = 1, StartRange = 0, EndRange = int.MaxValue }]));
            await WaitForIdleAsync(manager);

            (RaftOperationStatus status, _) =
                await SendReplicaChange(manager, RaftSystemRequestType.AddReplica, 1, "d:1");

            Assert.Equal(RaftOperationStatus.Errored, status);
        }
    }

    [Fact]
    public async Task AddReplica_AlreadyPresent_IdempotentSuccess()
    {
        RaftManager manager = Build();
        using (manager)
        {
            AcceptReplication(manager);
            manager.SystemCoordinator.Send(MakeConfigReplicated(
                PlacedRange(1, 7, Replica(Local), Replica("b:1"))));
            await WaitForIdleAsync(manager);

            (RaftOperationStatus status, long generation) =
                await SendReplicaChange(manager, RaftSystemRequestType.AddReplica, 1, "b:1");

            Assert.Equal(RaftOperationStatus.Success, status);
            Assert.Equal(7, generation); // no mutation, no generation bump
        }
    }

    // ── Replica lifecycle: PromoteReplica ────────────────────────────────────

    [Fact]
    public async Task PromoteReplica_LearnerBecomesVoter()
    {
        RaftManager manager = Build();
        using (manager)
        {
            AcceptReplication(manager);
            manager.SystemCoordinator.Send(MakeConfigReplicated(
                PlacedRange(1, 2,
                    Replica(Local),
                    Replica("b:1"),
                    Replica("c:1", RaftReplicaRole.Learner))));
            await WaitForIdleAsync(manager);

            Assert.False(manager.IsPartitionVoter(1, "c:1"));

            (RaftOperationStatus status, long generation) =
                await SendReplicaChange(manager, RaftSystemRequestType.PromoteReplica, 1, "c:1");

            Assert.Equal(RaftOperationStatus.Success, status);
            Assert.Equal(3, generation);

            // The promotion commit is the quorum-entry point.
            Assert.True(manager.IsPartitionVoter(1, "c:1"));
            Assert.Equal(RaftReplicaRole.Voter, Assert.Single(MapEntry(manager, 1).Replicas, r => r.Endpoint == "c:1").Role);
        }
    }

    [Fact]
    public async Task PromoteReplica_NonReplica_Errored()
    {
        RaftManager manager = Build();
        using (manager)
        {
            AcceptReplication(manager);
            manager.SystemCoordinator.Send(MakeConfigReplicated(
                PlacedRange(1, 1, Replica(Local), Replica("b:1"))));
            await WaitForIdleAsync(manager);

            (RaftOperationStatus status, _) =
                await SendReplicaChange(manager, RaftSystemRequestType.PromoteReplica, 1, "zz:1");

            Assert.Equal(RaftOperationStatus.Errored, status);
        }
    }

    // ── Replica lifecycle: RemoveReplica ─────────────────────────────────────

    [Fact]
    public async Task RemoveReplica_TwoCommits_ThenReplicaGone()
    {
        RaftManager manager = Build();
        using (manager)
        {
            List<byte[]> payloads = [];
            AcceptReplication(manager, payloads);
            manager.SystemCoordinator.Send(MakeConfigReplicated(
                PlacedRange(1, 1, Replica(Local), Replica("b:1"), Replica("c:1"))));
            await WaitForIdleAsync(manager);

            (RaftOperationStatus status, long generation) =
                await SendReplicaChange(manager, RaftSystemRequestType.RemoveReplica, 1, "c:1");

            Assert.Equal(RaftOperationStatus.Success, status);
            Assert.Equal(3, generation); // Removing (gen 2) then dropped (gen 3)

            // Exactly two committed map mutations — the §6 two-step discipline. The intermediate
            // commit must show c:1 as Removing (out of quorum, still serving).
            Assert.Equal(2, payloads.Count);
            RaftPartitionMap intermediate = DecodeMap(payloads[0]);
            RaftReplica removing = Assert.Single(
                intermediate.Partitions.Single(r => r.PartitionId == 1).Replicas, r => r.Endpoint == "c:1");
            Assert.Equal(RaftReplicaRole.Removing, removing.Role);

            Assert.DoesNotContain(MapEntry(manager, 1).Replicas, r => r.Endpoint == "c:1");
            Assert.False(manager.IsPartitionVoter(1, "c:1"));
        }
    }

    [Fact]
    public async Task RemoveReplica_LastVoter_RejectedInsufficientVoters()
    {
        RaftManager manager = Build();
        using (manager)
        {
            AcceptReplication(manager);
            manager.SystemCoordinator.Send(MakeConfigReplicated(
                PlacedRange(1, 1, Replica(Local))));
            await WaitForIdleAsync(manager);

            (RaftOperationStatus status, _) =
                await SendReplicaChange(manager, RaftSystemRequestType.RemoveReplica, 1, Local);

            Assert.Equal(RaftOperationStatus.InsufficientVoters, status);
            Assert.Contains(MapEntry(manager, 1).Replicas, r => r.Endpoint == Local);
        }
    }

    /// <summary>
    /// The placement pass takes its candidates from the roster voters, so a placeholder voter
    /// (<see cref="RaftConfiguration.PlaceholderVoters"/>) can be in a replica set. It holds no
    /// data, so it does not count as a remaining voter replica: the only real replica stays.
    /// </summary>
    [Fact]
    public async Task RemoveReplica_OnlyPlaceholderVotersRemain_RejectedInsufficientVoters()
    {
        RaftManager manager = Build();
        using (manager)
        {
            manager.Configuration.PlaceholderVoters = ["w1:0", "w2:0"];

            AcceptReplication(manager);
            manager.SystemCoordinator.Send(MakeConfigReplicated(
                PlacedRange(1, 1, Replica(Local), Replica("w1:0"), Replica("w2:0"))));
            await WaitForIdleAsync(manager);

            (RaftOperationStatus status, _) =
                await SendReplicaChange(manager, RaftSystemRequestType.RemoveReplica, 1, Local);

            Assert.Equal(RaftOperationStatus.InsufficientVoters, status);
            Assert.Equal(RaftReplicaRole.Voter,
                Assert.Single(MapEntry(manager, 1).Replicas, r => r.Endpoint == Local).Role);

            // A placeholder replica is not protected: the real replica remains without it.
            (RaftOperationStatus placeholderStatus, _) =
                await SendReplicaChange(manager, RaftSystemRequestType.RemoveReplica, 1, "w1:0");

            Assert.Equal(RaftOperationStatus.Success, placeholderStatus);
            Assert.DoesNotContain(MapEntry(manager, 1).Replicas, r => r.Endpoint == "w1:0");
        }
    }

    [Fact]
    public async Task RemoveReplica_AbsentEndpoint_IdempotentSuccess()
    {
        RaftManager manager = Build();
        using (manager)
        {
            AcceptReplication(manager);
            manager.SystemCoordinator.Send(MakeConfigReplicated(
                PlacedRange(1, 4, Replica(Local), Replica("b:1"))));
            await WaitForIdleAsync(manager);

            (RaftOperationStatus status, long generation) =
                await SendReplicaChange(manager, RaftSystemRequestType.RemoveReplica, 1, "gone:1");

            Assert.Equal(RaftOperationStatus.Success, status);
            Assert.Equal(4, generation);
        }
    }

    [Fact]
    public async Task RemoveReplica_ResumesInterruptedRemoval()
    {
        // A crash between the two commits leaves a Removing replica. Re-driving RemoveReplica
        // must skip phase 1 (no second Removing commit) and finish with the single final drop.
        RaftManager manager = Build();
        using (manager)
        {
            List<byte[]> payloads = [];
            AcceptReplication(manager, payloads);
            manager.SystemCoordinator.Send(MakeConfigReplicated(
                PlacedRange(1, 2, Replica(Local), Replica("b:1"), Replica("c:1", RaftReplicaRole.Removing))));
            await WaitForIdleAsync(manager);

            (RaftOperationStatus status, long generation) =
                await SendReplicaChange(manager, RaftSystemRequestType.RemoveReplica, 1, "c:1");

            Assert.Equal(RaftOperationStatus.Success, status);
            Assert.Equal(3, generation);
            Assert.Single(payloads); // only the final drop was committed
            Assert.DoesNotContain(MapEntry(manager, 1).Replicas, r => r.Endpoint == "c:1");
        }
    }

    // ── Membership fence: no replica change without the partition's own confirmed leadership ──

    [Fact]
    public async Task AddReplica_LeadershipNotConfirmed_RefusedWithoutCommit()
    {
        // The P0 leader can commit through P0's quorum, but it cannot confirm partition 1's
        // leadership (its voters are unreachable): the change must not take effect.
        RaftManager manager = Build();
        using (manager)
        {
            List<byte[]> payloads = [];
            AcceptReplication(manager, payloads);
            manager.SystemCoordinator.Send(MakeConfigReplicated(
                PlacedRange(1, 5, Replica(Local), Replica("b:1"), Replica("c:1"))));
            await WaitForIdleAsync(manager);
            payloads.Clear();
            DenyPartitionLeadership(manager);

            (RaftOperationStatus status, long generation) =
                await SendReplicaChange(manager, RaftSystemRequestType.AddReplica, 1, "d:1");

            Assert.Equal(RaftOperationStatus.LeadershipNotConfirmed, status);
            Assert.Equal(5, generation);
            Assert.Empty(payloads); // nothing was committed through P0
            RaftPartitionRange entry = MapEntry(manager, 1);
            Assert.Equal(5, entry.Generation);
            Assert.DoesNotContain(entry.Replicas, r => r.Endpoint == "d:1");
        }
    }

    [Fact]
    public async Task PromoteReplica_LeadershipNotConfirmed_RefusedWithoutCommit()
    {
        RaftManager manager = Build();
        using (manager)
        {
            List<byte[]> payloads = [];
            AcceptReplication(manager, payloads);
            manager.SystemCoordinator.Send(MakeConfigReplicated(
                PlacedRange(1, 5, Replica(Local), Replica("b:1"), Replica("d:1", RaftReplicaRole.Learner))));
            await WaitForIdleAsync(manager);
            payloads.Clear();
            DenyPartitionLeadership(manager);

            (RaftOperationStatus status, long generation) =
                await SendReplicaChange(manager, RaftSystemRequestType.PromoteReplica, 1, "d:1");

            Assert.Equal(RaftOperationStatus.LeadershipNotConfirmed, status);
            Assert.Equal(5, generation);
            Assert.Empty(payloads);
            RaftReplica learner = Assert.Single(MapEntry(manager, 1).Replicas, r => r.Endpoint == "d:1");
            Assert.Equal(RaftReplicaRole.Learner, learner.Role); // still outside the quorum
        }
    }

    [Fact]
    public async Task RemoveReplica_LeadershipNotConfirmed_RefusedBeforeTheQuorumChange()
    {
        RaftManager manager = Build();
        using (manager)
        {
            List<byte[]> payloads = [];
            AcceptReplication(manager, payloads);
            manager.SystemCoordinator.Send(MakeConfigReplicated(
                PlacedRange(1, 5, Replica(Local), Replica("b:1"), Replica("c:1"))));
            await WaitForIdleAsync(manager);
            payloads.Clear();
            DenyPartitionLeadership(manager);

            (RaftOperationStatus status, long generation) =
                await SendReplicaChange(manager, RaftSystemRequestType.RemoveReplica, 1, "c:1");

            Assert.Equal(RaftOperationStatus.LeadershipNotConfirmed, status);
            Assert.Equal(5, generation);
            Assert.Empty(payloads);
            RaftReplica voter = Assert.Single(MapEntry(manager, 1).Replicas, r => r.Endpoint == "c:1");
            Assert.Equal(RaftReplicaRole.Voter, voter.Role);
        }
    }

    [Fact]
    public async Task RemoveReplica_ResumesInterruptedRemoval_WithoutLeadershipConfirmation()
    {
        // The replica already left the quorum denominator at the first commit; the final drop
        // changes no quorum, so it must complete even when the range has no confirmable leader
        // (otherwise a Removing replica stays stranded exactly when the range is unhealthy).
        RaftManager manager = Build();
        using (manager)
        {
            List<byte[]> payloads = [];
            AcceptReplication(manager, payloads);
            manager.SystemCoordinator.Send(MakeConfigReplicated(
                PlacedRange(1, 2, Replica(Local), Replica("b:1"), Replica("c:1", RaftReplicaRole.Removing))));
            await WaitForIdleAsync(manager);
            payloads.Clear();
            DenyPartitionLeadership(manager);

            (RaftOperationStatus status, long generation) =
                await SendReplicaChange(manager, RaftSystemRequestType.RemoveReplica, 1, "c:1");

            Assert.Equal(RaftOperationStatus.Success, status);
            Assert.Equal(3, generation);
            Assert.Single(payloads);
            Assert.DoesNotContain(MapEntry(manager, 1).Replicas, r => r.Endpoint == "c:1");
        }
    }

    // ── SetReplicationFactor ─────────────────────────────────────────────────

    [Fact]
    public async Task SetReplicationFactor_CommitsOverrideWithoutGenerationBump()
    {
        RaftManager manager = Build(replicationFactor: 3);
        using (manager)
        {
            AcceptReplication(manager);
            manager.SystemCoordinator.Send(MakeConfigReplicated(
                PlacedRange(1, 9, Replica(Local), Replica("b:1"), Replica("c:1"))));
            await WaitForIdleAsync(manager);

            TaskCompletionSource<(RaftOperationStatus Status, long Generation)> tcs =
                new(TaskCreationOptions.RunContinuationsAsynchronously);
            manager.SystemCoordinator.Send(new RaftSystemRequest(RaftSystemRequestType.SetReplicationFactor, 1)
            {
                ReplicationFactorValue = 5,
                Completion = tcs
            });
            (RaftOperationStatus status, long generation) = await tcs.Task.WaitAsync(TimeSpan.FromSeconds(5), TestContext.Current.CancellationToken);

            Assert.Equal(RaftOperationStatus.Success, status);
            Assert.Equal(9, generation); // routing unchanged — fence deliberately not invalidated
            Assert.Equal(5, manager.GetEffectiveReplicationFactor(1));
        }
    }

    // ── Initial placement ────────────────────────────────────────────────────

    [Fact]
    public async Task InitialPlacement_SixNodesFourRangesRf3_AssignsEvenSpread()
    {
        // The canonical example, end to end: the P0 leader bootstraps 4 ranges over a
        // 6-node discovery set at RF=3 — each range gets 3 distinct replicas, each node 2 ranges.
        List<RaftNode> peers = [.. Enumerable.Range(1, 5).Select(i => new RaftNode($"peer{i}:1"))];
        RaftManager manager = Build(replicationFactor: 3, peers: peers, initialPartitions: 4);
        using (manager)
        {
            AcceptReplication(manager);

            manager.SystemCoordinator.Send(
                new RaftSystemRequest(RaftSystemRequestType.LeaderChanged, manager.LocalEndpoint));
            await WaitForIdleAsync(manager);

            IReadOnlyList<RaftPartitionRange> map = manager.GetPartitionMap();
            Assert.Equal(4, map.Count);

            Dictionary<string, int> perNode = new(StringComparer.Ordinal);
            foreach (RaftPartitionRange range in map)
            {
                Assert.Equal(3, range.Replicas.Count);
                Assert.Equal(3, range.Replicas.Select(r => r.Endpoint).Distinct().Count());
                Assert.All(range.Replicas, r => Assert.Equal(RaftReplicaRole.Voter, r.Role));
                foreach (RaftReplica replica in range.Replicas)
                    perNode[replica.Endpoint] = perNode.GetValueOrDefault(replica.Endpoint) + 1;
            }

            Assert.Equal(6, perNode.Count);
            Assert.All(perNode.Values, count => Assert.Equal(2, count));

            // This node only materializes the ranges it replicates.
            foreach (RaftPartitionRange range in map)
                Assert.Equal(
                    range.Replicas.Any(r => r.Endpoint == manager.LocalEndpoint),
                    manager.Partitions.ContainsKey(range.PartitionId));
        }
    }

    [Fact]
    public async Task InitialPlacement_SubRfCluster_KeepsFullReplication()
    {
        // 1 local + 1 peer at RF=3: below the floor — every range keeps the legacy empty
        // replica set and is hosted everywhere.
        RaftManager manager = Build(replicationFactor: 3, peers: [new RaftNode("peer1:1")], initialPartitions: 2);
        using (manager)
        {
            AcceptReplication(manager);

            manager.SystemCoordinator.Send(
                new RaftSystemRequest(RaftSystemRequestType.LeaderChanged, manager.LocalEndpoint));
            await WaitForIdleAsync(manager);

            IReadOnlyList<RaftPartitionRange> map = manager.GetPartitionMap();
            Assert.Equal(2, map.Count);
            Assert.All(map, range => Assert.Empty(range.Replicas));
            Assert.Equal(2, manager.Partitions.Count);
        }
    }

    // ── Dynamic-creation placement (PickReplicasForNewRange) ─────────────────

    private static Task<(RaftOperationStatus Status, long Generation)> SendCreateAsync(
        RaftManager manager, int partitionId)
    {
        TaskCompletionSource<(RaftOperationStatus Status, long Generation)> tcs =
            new(TaskCreationOptions.RunContinuationsAsynchronously);
        manager.SystemCoordinator.Send(
            new RaftSystemRequest(partitionId, RaftRoutingMode.Unrouted, null, null, tcs));
        return tcs.Task.WaitAsync(TimeSpan.FromSeconds(5));
    }

    /// <summary>
    /// The liveness gate on dynamic creation. Before the fix, a down voter was a full
    /// candidate, and its frozen load count made it the least-loaded voter — so it landed
    /// deterministically first in every fresh replica set. Here "d:1" is the least-loaded
    /// voter but Suspect: the pick must skip it and take the least-loaded live voters.
    /// </summary>
    [Fact]
    public async Task CreatePartition_VoterNotAlive_ExcludedFromNewReplicaSet()
    {
        RaftManager manager = Build(replicationFactor: 3);
        using (manager)
        {
            AcceptReplication(manager);
            manager.SystemCoordinator.Send(MakeMembersReplicated(Local, "b:1", "c:1", "d:1", "e:1"));
            // Existing load: Local/b/c hold one replica each; d and e hold zero.
            manager.SystemCoordinator.Send(MakeConfigReplicated(
                PlacedRange(1, 1, Replica(Local), Replica("b:1"), Replica("c:1"))));
            await WaitForIdleAsync(manager);

            manager.Liveness.MarkSuspect("d:1");

            (RaftOperationStatus status, _) = await SendCreateAsync(manager, 5);
            Assert.Equal(RaftOperationStatus.Success, status);

            List<RaftReplica> replicas = MapEntry(manager, 5).Replicas;
            Assert.Equal(3, replicas.Count);
            Assert.DoesNotContain(replicas, r => r.Endpoint == "d:1");
            // Least-loaded live voters win: e (load 0), then b and c (load 1, ordinal ties).
            Assert.Equal(
                ["b:1", "c:1", "e:1"],
                replicas.Select(r => r.Endpoint).Order(StringComparer.Ordinal).ToList());
            Assert.All(replicas, r =>
            {
                Assert.Equal(RaftReplicaRole.Voter, r.Role);
                Assert.Equal(1, r.SinceGeneration);
            });
        }
    }

    /// <summary>
    /// The documented degradation choice: when fewer than RF voters are alive, the set is
    /// backfilled with non-alive voters so the founding group stays RF-sized. It is not
    /// short-placed, and a liveness dip does not flip creation into full replication.
    /// </summary>
    [Fact]
    public async Task CreatePartition_FewerLiveVotersThanRf_BackfillsToFullRfSize()
    {
        RaftManager manager = Build(replicationFactor: 3);
        using (manager)
        {
            AcceptReplication(manager);
            manager.SystemCoordinator.Send(MakeMembersReplicated(Local, "b:1", "c:1", "d:1"));
            manager.SystemCoordinator.Send(MakeConfigReplicated(PlacedRange(1, 1)));
            await WaitForIdleAsync(manager);

            manager.Liveness.MarkSuspect("b:1");
            manager.Liveness.MarkSuspect("c:1");

            (RaftOperationStatus status, _) = await SendCreateAsync(manager, 5);
            Assert.Equal(RaftOperationStatus.Success, status);

            List<string> endpoints = MapEntry(manager, 5).Replicas.Select(r => r.Endpoint).ToList();
            Assert.Equal(3, endpoints.Count);
            // Both live voters are in; exactly one non-alive voter backfills the third slot
            // (least-loaded, ordinal tiebreak → "b:1").
            Assert.Contains(Local, endpoints);
            Assert.Contains("d:1", endpoints);
            Assert.Contains("b:1", endpoints);
        }
    }

    /// <summary>
    /// All voters alive: the pick is unchanged from the pre-gate behavior — RF least-loaded
    /// voters, ordinal tiebreak, all Voter, SinceGeneration 1.
    /// </summary>
    [Fact]
    public async Task CreatePartition_AllVotersAlive_PicksLeastLoadedAsBefore()
    {
        RaftManager manager = Build(replicationFactor: 3);
        using (manager)
        {
            AcceptReplication(manager);
            manager.SystemCoordinator.Send(MakeMembersReplicated(Local, "b:1", "c:1", "d:1", "e:1"));
            manager.SystemCoordinator.Send(MakeConfigReplicated(
                PlacedRange(1, 1, Replica(Local), Replica("b:1"), Replica("c:1"))));
            await WaitForIdleAsync(manager);

            (RaftOperationStatus status, _) = await SendCreateAsync(manager, 5);
            Assert.Equal(RaftOperationStatus.Success, status);

            List<string> endpoints = MapEntry(manager, 5).Replicas
                .Select(r => r.Endpoint)
                .Order(StringComparer.Ordinal)
                .ToList();
            // d and e carry zero load; b wins the load-1 tier on the ordinal tiebreak.
            Assert.Equal(["b:1", "d:1", "e:1"], endpoints);
        }
    }

    // ── Placement-controller pass (RunPlacementPass) ─────────────────────────

    /// <summary>
    /// Makes the harness manager pass <c>AmILeaderQuick(P0)</c> — the gate the placement pass
    /// self-checks. The harness never joins a cluster, so there is no system partition to lead;
    /// the test hook stands in for it. For data ranges the hook mirrors the real contract
    /// faithfully: <c>AmILeaderQuick</c> throws the typed <see cref="PartitionNotHostedException"/>
    /// for a range this node does not host (see <see cref="TestPartitionNotHosted"/>), so any
    /// placement code path that calls it blind on a non-hosted range fails in these tests exactly
    /// as it did in production.
    /// </summary>
    private static void ForceP0Leadership(RaftManager manager) =>
        manager._amILeaderQuickHookForTesting = partitionId =>
            partitionId == RaftSystemConfig.SystemPartition
                ? ValueTask.FromResult(true)
                : manager.HostsPartition(partitionId)
                    ? ValueTask.FromResult(false)
                    : throw new PartitionNotHostedException(partitionId);

    private static RaftSystemRequest MakeMembersReplicated(params string[] voterEndpoints)
    {
        Kommander.System.ClusterMembership membership = new()
        {
            MembershipVersion = 1,
            Members =
            [
                .. voterEndpoints.Select((endpoint, i) => new Kommander.System.ClusterMember
                {
                    Endpoint = endpoint, NodeId = i + 1, Role = Kommander.System.ClusterMemberRole.Voter, JoinedVersion = 1
                })
            ]
        };

        return new RaftSystemRequest(
            RaftSystemRequestType.ConfigReplicated,
            SerializeMessage(RaftSystemConfigKeys.Members, JsonSerializer.Serialize(membership)));
    }

    /// <summary>
    /// Drains the coordinator twice: the placement pass self-enqueues its planned replica
    /// mutations behind the first drain sentinel, so a second drain is needed before the
    /// committed map reflects them.
    /// </summary>
    private static async Task RunEnqueuedPassToCompletionAsync(RaftManager manager)
    {
        await WaitForIdleAsync(manager);
        await WaitForIdleAsync(manager);
    }

    [Fact]
    public async Task RunPlacementPass_RebalancerOff_DrivesInterruptedRemovalToFinalDrop()
    {
        // The documented contract of EnablePlacementRebalancer=false: no new moves are planned,
        // but in-flight transitions still converge. Before placement got its own scheduling this
        // was silently false — nothing ever dispatched the pass without the leader balancer.
        RaftManager manager = Build(); // rebalancer off
        using (manager)
        {
            AcceptReplication(manager);
            manager.SystemCoordinator.Send(MakeConfigReplicated(
                PlacedRange(1, 2, Replica(Local), Replica("b:1"), Replica("c:1", RaftReplicaRole.Removing))));
            await WaitForIdleAsync(manager);

            ForceP0Leadership(manager);

            manager.SystemCoordinator.Send(new RaftSystemRequest(RaftSystemRequestType.RunPlacementPass));
            await RunEnqueuedPassToCompletionAsync(manager);

            // The pass re-drove the interrupted two-commit removal to its final drop.
            Assert.DoesNotContain(MapEntry(manager, 1).Replicas, r => r.Endpoint == "c:1");
        }
    }

    /// <summary>
    /// A transitional Learner whose host vanished from the committed roster (evicted, or removed
    /// while the add was in flight) can never be promoted — no leader will ever report progress
    /// for it — so leaving it in place keeps the range transitional across every future pass, the
    /// same closed loop as the never-promoted learner. The pass must drop it; a Learner is outside
    /// the quorum denominator, so the drop is always safe.
    /// </summary>
    [Fact]
    public async Task RunPlacementPass_LearnerHostGoneFromRoster_IsDropped()
    {
        RaftManager manager = Build(); // rebalancer off — the transition drive alone must handle it
        using (manager)
        {
            AcceptReplication(manager);
            // Roster names the two voters but NOT the learner's host c:1.
            manager.SystemCoordinator.Send(MakeMembersReplicated(Local, "b:1"));
            manager.SystemCoordinator.Send(MakeConfigReplicated(
                PlacedRange(1, 2, Replica(Local), Replica("b:1"), Replica("c:1", RaftReplicaRole.Learner))));
            await WaitForIdleAsync(manager);

            ForceP0Leadership(manager);

            manager.SystemCoordinator.Send(new RaftSystemRequest(RaftSystemRequestType.RunPlacementPass));
            await RunEnqueuedPassToCompletionAsync(manager);

            Assert.DoesNotContain(MapEntry(manager, 1).Replicas, r => r.Endpoint == "c:1");
            Assert.Equal(2, MapEntry(manager, 1).Replicas.Count);
        }
    }

    [Fact]
    public async Task SetReplicationFactor_CommitKicksPassAndConvergesOverride()
    {
        // End-to-end through the event-driven kick: committing an RF override must trigger a
        // placement pass immediately (no timer tick is ever sent here), and repeated passes must
        // converge the range from 3 voters to the overridden target of 1.
        RaftManager manager = Build(replicationFactor: 3, enablePlacementRebalancer: true);
        using (manager)
        {
            AcceptReplication(manager);
            manager.SystemCoordinator.Send(MakeMembersReplicated(Local, "b:1", "c:1"));
            manager.SystemCoordinator.Send(MakeConfigReplicated(
                PlacedRange(1, 1, Replica(Local), Replica("b:1"), Replica("c:1"))));
            await WaitForIdleAsync(manager);

            ForceP0Leadership(manager);

            TaskCompletionSource<(RaftOperationStatus Status, long Generation)> tcs =
                new(TaskCreationOptions.RunContinuationsAsynchronously);
            manager.SystemCoordinator.Send(new RaftSystemRequest(RaftSystemRequestType.SetReplicationFactor, 1)
            {
                ReplicationFactorValue = 1,
                Completion = tcs
            });
            (RaftOperationStatus status, _) = await tcs.Task.WaitAsync(TimeSpan.FromSeconds(5), TestContext.Current.CancellationToken);
            Assert.Equal(RaftOperationStatus.Success, status);

            // No RunPlacementPass is sent by the test: the commit itself kicked one, which
            // planned a single trim (one move per range per pass) and committed the two-step
            // removal of the ordinal-first non-leader victim.
            await RunEnqueuedPassToCompletionAsync(manager);
            Assert.Equal(2, MapEntry(manager, 1).Replicas.Count);
            Assert.DoesNotContain(MapEntry(manager, 1).Replicas, r => r.Endpoint == "b:1");

            // The next pass (the 5 s timer in production) trims the remaining excess voter.
            manager.SystemCoordinator.Send(new RaftSystemRequest(RaftSystemRequestType.RunPlacementPass));
            await RunEnqueuedPassToCompletionAsync(manager);

            RaftReplica survivor = Assert.Single(MapEntry(manager, 1).Replicas);
            Assert.Equal(Local, survivor.Endpoint);
        }
    }

    // ── Initial placement of legacy ranges (RunPlacementPass) ────────────────

    /// <summary>A range with an empty replica set: legacy full replication.</summary>
    private static RaftPartitionRange LegacyRange(
        int partitionId, int replicationFactor = 0, RaftPartitionState state = RaftPartitionState.Active) =>
        new()
        {
            PartitionId = partitionId,
            StartRange = 0,
            EndRange = int.MaxValue,
            Generation = 1,
            State = state,
            RoutingMode = RaftRoutingMode.HashRange,
            ReplicationFactor = replicationFactor,
            Replicas = []
        };

    private static RaftSystemRequest MakeRosterReplicated(
        params (string Endpoint, Kommander.System.ClusterMemberRole Role)[] members)
    {
        Kommander.System.ClusterMembership membership = new()
        {
            MembershipVersion = 1,
            Members =
            [
                .. members.Select((m, i) => new Kommander.System.ClusterMember
                {
                    Endpoint = m.Endpoint, NodeId = i + 1, Role = m.Role, JoinedVersion = 1
                })
            ]
        };

        return new RaftSystemRequest(
            RaftSystemRequestType.ConfigReplicated,
            SerializeMessage(RaftSystemConfigKeys.Members, JsonSerializer.Serialize(membership)));
    }

    /// <summary>
    /// The conversion that was missing: a legacy range (empty replica set) whose replication
    /// factor is below the voter count. The pass must first commit the explicit set of EVERY
    /// roster voter — a quorum no-op, the only conversion whose successive configurations are
    /// guaranteed to overlap — and only then shrink it through the ordinary one-voter-per-commit
    /// trim path, never straight to RF in one cut.
    /// </summary>
    [Fact]
    public async Task RunPlacementPass_LegacyRange_AssignsAllRosterVotersThenTrimsToRf()
    {
        RaftManager manager = Build(replicationFactor: 2, enablePlacementRebalancer: true);
        using (manager)
        {
            List<byte[]> payloads = [];
            AcceptReplication(manager, payloads);
            manager.SystemCoordinator.Send(MakeMembersReplicated(Local, "b:1", "c:1"));
            manager.SystemCoordinator.Send(MakeConfigReplicated([LegacyRange(1)]));
            await WaitForIdleAsync(manager);

            Assert.Equal([1], manager.GetPartitionsAwaitingPlacement().ToList());
            Assert.True(manager.HostsPartition(1)); // legacy: hosted everywhere

            ForceP0Leadership(manager);
            manager.SystemCoordinator.Send(new RaftSystemRequest(RaftSystemRequestType.RunPlacementPass));
            await RunEnqueuedPassToCompletionAsync(manager);

            // First commit: the conversion itself — every roster voter, all Voter, generation bumped.
            RaftPartitionRange converted = Assert.Single(DecodeMap(payloads[0]).Partitions);
            Assert.Equal(2, converted.Generation);
            Assert.Equal(["b:1", "c:1", Local], converted.Replicas.Select(r => r.Endpoint).ToList());
            Assert.All(converted.Replicas, r =>
            {
                Assert.Equal(RaftReplicaRole.Voter, r.Role);
                Assert.Equal(2, r.SinceGeneration);
            });

            // Same pass: the planner saw an over-replicated range and trimmed ONE voter (the
            // ordinal-first non-leader) through the two-commit removal.
            Assert.Equal(3, payloads.Count); // conversion, mark Removing, final drop
            RaftPartitionRange after = MapEntry(manager, 1);
            Assert.Equal(2, after.Replicas.Count);
            Assert.DoesNotContain(after.Replicas, r => r.Endpoint == "b:1");
            Assert.All(after.Replicas, r => Assert.Equal(RaftReplicaRole.Voter, r.Role));
            Assert.Equal(4, after.Generation);
            Assert.Empty(manager.GetPartitionsAwaitingPlacement());
        }
    }

    /// <summary>
    /// The documented contract of the switch: converting ends with copies being removed, so with
    /// <c>EnablePlacementRebalancer</c> off the range stays legacy, stays reported as awaiting
    /// placement, and the operator is told once per leadership — not once per tick.
    /// </summary>
    [Fact]
    public async Task RunPlacementPass_LegacyRange_RebalancerOff_StaysLegacyAndWarnsOnce()
    {
        CapturingLogger log = new();
        RaftManager manager = Build(replicationFactor: 3, logger: log); // rebalancer off
        using (manager)
        {
            List<byte[]> payloads = [];
            AcceptReplication(manager, payloads);
            manager.SystemCoordinator.Send(MakeMembersReplicated(Local, "b:1", "c:1"));
            manager.SystemCoordinator.Send(MakeConfigReplicated([LegacyRange(1)]));
            await WaitForIdleAsync(manager);

            ForceP0Leadership(manager);
            for (int i = 0; i < 2; i++)
            {
                manager.SystemCoordinator.Send(new RaftSystemRequest(RaftSystemRequestType.RunPlacementPass));
                await RunEnqueuedPassToCompletionAsync(manager);
            }

            Assert.Empty(payloads);
            Assert.Empty(MapEntry(manager, 1).Replicas);
            Assert.Equal([1], manager.GetPartitionsAwaitingPlacement().ToList());
            Assert.Equal(1, log.Count(LogLevel.Warning, "EnablePlacementRebalancer is off"));
        }
    }

    /// <summary>
    /// Three voters at RF 3 — the starting shape the Kubernetes operator cares about. Both ranges
    /// get the explicit set of all three voters in one commit (so a fourth voter adds no copy),
    /// nothing is trimmed, and a second pass commits nothing: the conversion is a fixed point.
    /// </summary>
    [Fact]
    public async Task RunPlacementPass_LegacyRangesAtRf_AssignAllVotersOnceAndPlanNothing()
    {
        RaftManager manager = Build(replicationFactor: 3, enablePlacementRebalancer: true);
        using (manager)
        {
            List<byte[]> payloads = [];
            AcceptReplication(manager, payloads);
            manager.SystemCoordinator.Send(MakeMembersReplicated(Local, "b:1", "c:1"));
            manager.SystemCoordinator.Send(MakeConfigReplicated([LegacyRange(1), LegacyRange(2)]));
            await WaitForIdleAsync(manager);

            ForceP0Leadership(manager);
            manager.SystemCoordinator.Send(new RaftSystemRequest(RaftSystemRequestType.RunPlacementPass));
            await RunEnqueuedPassToCompletionAsync(manager);

            Assert.Single(payloads); // both ranges converted in one commit
            foreach (int id in new[] { 1, 2 })
            {
                RaftPartitionRange range = MapEntry(manager, id);
                Assert.Equal(["b:1", "c:1", Local], range.Replicas.Select(r => r.Endpoint).ToList());
                Assert.All(range.Replicas, r => Assert.Equal(RaftReplicaRole.Voter, r.Role));
                Assert.Equal(2, range.Generation);
            }

            Assert.Empty(manager.GetPartitionsAwaitingPlacement());

            manager.SystemCoordinator.Send(new RaftSystemRequest(RaftSystemRequestType.RunPlacementPass));
            await RunEnqueuedPassToCompletionAsync(manager);

            Assert.Single(payloads);
            Assert.Equal(2, MapEntry(manager, 1).Generation);
        }
    }

    /// <summary>
    /// The assigned set must equal the quorum the range already had — the roster's Voters — so
    /// the commit changes no quorum: a Learner and a Leaving member are left out (they were never
    /// in the denominator), and a Voter that SWIM considers dead stays in (it was).
    /// </summary>
    [Fact]
    public async Task RunPlacementPass_LegacyRange_SetIsExactlyTheRosterVoters()
    {
        RaftManager manager = Build(replicationFactor: 3, enablePlacementRebalancer: true);
        using (manager)
        {
            AcceptReplication(manager);
            manager.SystemCoordinator.Send(MakeRosterReplicated(
                (Local, Kommander.System.ClusterMemberRole.Voter),
                ("b:1", Kommander.System.ClusterMemberRole.Voter),
                ("c:1", Kommander.System.ClusterMemberRole.Voter),
                ("d:1", Kommander.System.ClusterMemberRole.Learner),
                ("e:1", Kommander.System.ClusterMemberRole.Leaving)));
            manager.SystemCoordinator.Send(MakeConfigReplicated([LegacyRange(1)]));
            await WaitForIdleAsync(manager);

            manager.Liveness.MarkSuspect("c:1");

            ForceP0Leadership(manager);
            manager.SystemCoordinator.Send(new RaftSystemRequest(RaftSystemRequestType.RunPlacementPass));
            await RunEnqueuedPassToCompletionAsync(manager);

            RaftPartitionRange range = MapEntry(manager, 1);
            Assert.Equal(["b:1", "c:1", Local], range.Replicas.Select(r => r.Endpoint).ToList());
            Assert.All(range.Replicas, r => Assert.Equal(RaftReplicaRole.Voter, r.Role));
        }
    }

    /// <summary>
    /// "RF turned on later" for one range: a global factor of 0 keeps full replication by choice,
    /// so range 1 is neither converted nor reported; range 2 carries an override of 2 and
    /// converges to two voters through convert-then-trim.
    /// </summary>
    [Fact]
    public async Task RunPlacementPass_GlobalRfZero_ConvertsOnlyRangesWithAnOverride()
    {
        RaftManager manager = Build(replicationFactor: 0, enablePlacementRebalancer: true);
        using (manager)
        {
            AcceptReplication(manager);
            manager.SystemCoordinator.Send(MakeMembersReplicated(Local, "b:1", "c:1"));
            manager.SystemCoordinator.Send(MakeConfigReplicated([LegacyRange(1), LegacyRange(2, replicationFactor: 2)]));
            await WaitForIdleAsync(manager);

            Assert.Equal([2], manager.GetPartitionsAwaitingPlacement().ToList());

            ForceP0Leadership(manager);
            manager.SystemCoordinator.Send(new RaftSystemRequest(RaftSystemRequestType.RunPlacementPass));
            await RunEnqueuedPassToCompletionAsync(manager);

            Assert.Empty(MapEntry(manager, 1).Replicas);
            Assert.Equal(2, MapEntry(manager, 2).Replicas.Count);
            Assert.All(MapEntry(manager, 2).Replicas, r => Assert.Equal(RaftReplicaRole.Voter, r.Role));
            Assert.Empty(manager.GetPartitionsAwaitingPlacement());
        }
    }

    /// <summary>
    /// Rate: a cluster with many legacy ranges converts <c>MaxReplicaMovesPerPass</c> of them per
    /// pass (lowest ids first) in ONE map commit, so the generation bump that fences in-flight
    /// proposals is spread over passes instead of hitting every range at once.
    /// </summary>
    [Fact]
    public async Task RunPlacementPass_ManyLegacyRanges_ConvertsMaxReplicaMovesPerPassPerCommit()
    {
        RaftManager manager = Build(replicationFactor: 3, enablePlacementRebalancer: true);
        using (manager)
        {
            List<byte[]> payloads = [];
            AcceptReplication(manager, payloads);
            manager.SystemCoordinator.Send(MakeMembersReplicated(Local, "b:1", "c:1"));
            manager.SystemCoordinator.Send(MakeConfigReplicated(
                [.. Enumerable.Range(1, 6).Select(id => LegacyRange(id))]));
            await WaitForIdleAsync(manager);

            ForceP0Leadership(manager);
            manager.SystemCoordinator.Send(new RaftSystemRequest(RaftSystemRequestType.RunPlacementPass));
            await RunEnqueuedPassToCompletionAsync(manager);

            // Default MaxReplicaMovesPerPass is 4: the lowest four ids convert in one commit.
            Assert.Single(payloads);
            Assert.Equal([5, 6], manager.GetPartitionsAwaitingPlacement().ToList());
            Assert.All(Enumerable.Range(1, 4), id => Assert.Equal(3, MapEntry(manager, id).Replicas.Count));

            manager.SystemCoordinator.Send(new RaftSystemRequest(RaftSystemRequestType.RunPlacementPass));
            await RunEnqueuedPassToCompletionAsync(manager);

            Assert.Equal(2, payloads.Count);
            Assert.Empty(manager.GetPartitionsAwaitingPlacement());
        }
    }

    /// <summary>
    /// The replica set is derived from the committed roster, never from discovery: before the
    /// roster commits (version 0) there is nothing authoritative to assign, so the range waits.
    /// </summary>
    [Fact]
    public async Task RunPlacementPass_LegacyRange_WaitsForCommittedRoster()
    {
        RaftManager manager = Build(replicationFactor: 3, enablePlacementRebalancer: true);
        using (manager)
        {
            List<byte[]> payloads = [];
            AcceptReplication(manager, payloads);
            manager.SystemCoordinator.Send(MakeConfigReplicated([LegacyRange(1)]));
            await WaitForIdleAsync(manager);

            ForceP0Leadership(manager);
            manager.SystemCoordinator.Send(new RaftSystemRequest(RaftSystemRequestType.RunPlacementPass));
            await RunEnqueuedPassToCompletionAsync(manager);

            Assert.Empty(payloads);
            Assert.Empty(MapEntry(manager, 1).Replicas);
            Assert.Equal([1], manager.GetPartitionsAwaitingPlacement().ToList());
        }
    }

    // ── Ranges the P0 leader does not host ───────────────────────────────────

    /// <summary>
    /// Minimal remote node for the in-memory transport: answers only the follower-lag probe
    /// (<see cref="ICommunication"/> routes <c>GetRemoteFollowerLag</c> through
    /// <see cref="IRaft.GetFollowerLagAsync"/> on the target) and throws for everything else.
    /// </summary>
    private sealed class FollowerLagRaft : IRaft
    {
        public required Func<int, string, long?> Lag { get; init; }

        public ValueTask<long?> GetFollowerLagAsync(int partitionId, string followerEndpoint) =>
            ValueTask.FromResult(Lag(partitionId, followerEndpoint));

        public ValueTask<bool> ConfirmLeadershipAsync(int partitionId, CancellationToken cancellationToken = default) => throw new NotImplementedException();
        public ValueTask<bool> ConfirmLocalApplicationAsync(int partitionId, CancellationToken cancellationToken = default) => throw new NotImplementedException();
        public bool Joined => throw new NotImplementedException();
        public IWAL WalAdapter => throw new NotImplementedException();
        public ICommunication Communication => throw new NotImplementedException();
        public IDiscovery Discovery => throw new NotImplementedException();
        public RaftConfiguration Configuration => throw new NotImplementedException();
        public HybridLogicalClock HybridLogicalClock => throw new NotImplementedException();
        public IRaftReadScheduler ReadScheduler => throw new NotImplementedException();
        public IRaftWalScheduler WalScheduler => throw new NotImplementedException();
        public bool IsInitialized => throw new NotImplementedException();
        public ClusterMemberRole LocalRole => throw new NotImplementedException();

        public event Action<int>? OnRestoreStarted { add { } remove { } }
        public event Action<int>? OnRestoreFinished { add { } remove { } }
        public event Action<int, RaftLog>? OnReplicationError { add { } remove { } }
        public event Func<int, RaftLog, Task<bool>>? OnLogRestored { add { } remove { } }
        public event Func<int, RaftLog, Task<bool>>? OnReplicationReceived { add { } remove { } }
        public event Func<int, string, Task<bool>>? OnLeaderChanged { add { } remove { } } public event Func<int, long, Task>? OnLeadershipLost { add { } remove { } }
        public event Action<IReadOnlyList<RaftPartitionRange>>? OnPartitionMapChanged { add { } remove { } }
        public event Action<ClusterMembership>? OnMembershipChanged { add { } remove { } }

        public Task JoinCluster(CancellationToken cancellationToken = default) => throw new NotImplementedException();
        public Task JoinCluster(IEnumerable<string> seeds, CancellationToken cancellationToken = default) => throw new NotImplementedException();
        public Task LeaveCluster(bool dispose = false, CancellationToken cancellationToken = default) => throw new NotImplementedException();
        public Task<LeaveClusterResult> RequestLeaveAsync(CancellationToken cancellationToken = default) => throw new NotImplementedException();
        public Task UpdateNodes() => throw new NotImplementedException();
        public ClusterMembership GetMembership() => throw new NotImplementedException();
        public IList<RaftNode> GetNodes() => throw new NotImplementedException();
        public HLCTimestamp GetLastNodeActivity(string endpoint) => throw new NotImplementedException();
        public IReadOnlyList<string> GetActiveNodes(TimeSpan within) => throw new NotImplementedException();
        public Task Handshake(HandshakeRequest request) => throw new NotImplementedException();
        public void RequestVote(RequestVotesRequest request) => throw new NotImplementedException();
        public void Vote(VoteRequest request) => throw new NotImplementedException();
        public void AppendLogs(AppendLogsRequest request) => throw new NotImplementedException();
        public void CompleteAppendLogs(CompleteAppendLogsRequest request) => throw new NotImplementedException();
        public Task<RaftReplicationResult> ReplicateLogs(int partitionId, string type, byte[] data, bool autoCommit = true, long expectedGeneration = 0, long expectedTerm = 0, CancellationToken cancellationToken = default) => throw new NotImplementedException();
        public Task<RaftReplicationResult> ReplicateLogs(int partitionId, string type, IEnumerable<byte[]> logs, bool autoCommit = true, long expectedGeneration = 0, long expectedTerm = 0, CancellationToken cancellationToken = default) => throw new NotImplementedException();
        public Task<RaftBatchReplicationResult> ReplicateEntries(int partitionId, IReadOnlyList<RaftProposalEntry> entries, CancellationToken cancellationToken = default) => throw new NotImplementedException();
        public Task<RaftReplicationResult> ReplicateCheckpoint(int partitionId, CancellationToken cancellationToken = default) => throw new NotImplementedException();
        public Task<(bool success, RaftOperationStatus status, long commitLogId)> CommitLogs(int partitionId, HLCTimestamp ticketId, CancellationToken cancellationToken = default) => throw new NotImplementedException();
        public Task<(bool success, RaftOperationStatus status, long commitLogId)> RollbackLogs(int partitionId, HLCTimestamp ticketId, CancellationToken cancellationToken = default) => throw new NotImplementedException();
        public void SetMinRetainIndex(int partitionId, long index) => throw new NotImplementedException();
        public long GetCommitIndex(int partitionId) => throw new NotImplementedException();
        public long GetStaleProposedSkippedCount(int partitionId) => throw new NotImplementedException();
        public IDisposable AcquireRetentionHold(int partitionId, long index) => throw new NotImplementedException();
        public string GetLocalEndpoint() => throw new NotImplementedException();
        public int GetLocalNodeId() => throw new NotImplementedException();
        public string GetLocalNodeName() => throw new NotImplementedException();
        public ValueTask<bool> AmILeaderQuick(int partitionId) => throw new NotImplementedException();
        public ValueTask<bool> AmILeader(int partitionId, CancellationToken cancellationToken) => throw new NotImplementedException();
        public ValueTask<string> WaitForLeader(int partitionId, CancellationToken cancellationToken) => throw new NotImplementedException();
        public ValueTask<string> WaitForLeaderStableAsync(int partitionId, TimeSpan minStableFor, CancellationToken cancellationToken = default) => throw new NotImplementedException();
        public ValueTask<string> WaitForLeaderStableAsync(int partitionId, TimeSpan minStableFor, TimeSpan timeout, CancellationToken cancellationToken = default) => throw new NotImplementedException();
        public Task<RaftOperationStatus> ForceLeaderForTestingAsync(int partitionId, CancellationToken cancellationToken = default) => throw new NotImplementedException();
        public Task<RaftOperationStatus> StepDownAsync(int partitionId, CancellationToken cancellationToken = default) => throw new NotImplementedException();
        public Task<RaftOperationStatus> TransferLeadershipAsync(int partitionId, string targetEndpoint, CancellationToken cancellationToken = default) => throw new NotImplementedException();

        public Task<RaftOperationStatus> RequestReseedAsync(int partitionId, CancellationToken cancellationToken = default) => throw new NotImplementedException();

        public RaftOperationStatus SetCandidacyWithheld(int partitionId, bool withheld) => throw new NotImplementedException();

        public bool IsCandidacyWithheld(int partitionId) => throw new NotImplementedException();
        public Task<RaftOperationStatus> SuspendHeartbeatsAsync(int partitionId, CancellationToken cancellationToken = default) => throw new NotImplementedException();
        public Task<RaftOperationStatus> ResumeHeartbeatsAsync(int partitionId, CancellationToken cancellationToken = default) => throw new NotImplementedException();
        public IDisposable HoldCommittedProposalRepliesForTesting(int partitionId, Action<HeldProposalReply> onHeld) => throw new NotImplementedException();
        public IDisposable SetSnapshotInstallGateForTesting(int partitionId, SnapshotInstallPhase phase, Func<SnapshotInstallSignal, ValueTask> gate) => throw new NotImplementedException();
        public Task<RaftOperationStatus> HoldConsumerAppliesForTesting(int partitionId, CancellationToken cancellationToken = default) => throw new NotImplementedException();
        public Task<RaftOperationStatus> ResumeConsumerAppliesForTesting(int partitionId, CancellationToken cancellationToken = default) => throw new NotImplementedException();
        public Task<RaftPartitionLifecycleResult> CreatePartitionAsync(int partitionId, RaftRoutingMode mode = RaftRoutingMode.Unrouted, (int start, int end)? hashRange = null, CancellationToken ct = default) => throw new NotImplementedException();
        public Task<RaftPartitionLifecycleResult> RemovePartitionAsync(int partitionId, CancellationToken ct = default) => throw new NotImplementedException();
        public Task<RaftPartitionLifecycleResult> SplitPartitionAsync(int sourcePartitionId, int targetPartitionId = 0, RaftSplitPlan? plan = null, CancellationToken ct = default) => throw new NotImplementedException();
        public Task<RaftPartitionLifecycleResult> MergePartitionsAsync(int survivorPartitionId, int sourcePartitionId, RaftMergePlan? plan = null, CancellationToken ct = default) => throw new NotImplementedException();
        public long GetPartitionGeneration(int partitionId) => throw new NotImplementedException(); public long GetPartitionTerm(int partitionId) => throw new NotImplementedException();
        public bool HostsPartition(int partitionId) => throw new NotImplementedException();
        public IReadOnlyList<RaftReplica> GetPartitionReplicas(int partitionId) => throw new NotImplementedException();
        public string? GetPartitionLeaderHint(int partitionId) => throw new NotImplementedException();
        public int GetEffectiveReplicationFactor(int partitionId) => throw new NotImplementedException();
        public Task<RaftPartitionLifecycleResult> SetReplicationFactorAsync(int partitionId, int replicationFactor, CancellationToken ct = default) => throw new NotImplementedException();
        public double GetPartitionLogOpsPerSecond(int partitionId) => throw new NotImplementedException();
        public int GetPartitionWalQueueDepth(int partitionId) => throw new NotImplementedException();
        public double GetPartitionCommitWaitMs(int partitionId) => throw new NotImplementedException();
        public IReadOnlyList<RaftPartitionRange> GetPartitionMap() => throw new NotImplementedException();
        public int GetPartitionKey(string partitionKey) => throw new NotImplementedException();
        public int GetPrefixPartitionKey(string prefixPartitionKey) => throw new NotImplementedException();
        public void RegisterStateMachineTransfer(IRaftStateMachineTransfer? transfer) => throw new NotImplementedException();
        public void RegisterSystemStateTransfer(IRaftSystemStateTransfer? transfer) => throw new NotImplementedException();
        public void RegisterPartitionStateTransfer(IRaftPartitionStateTransfer? transfer) => throw new NotImplementedException();
        public IReadOnlyList<RaftSnapshotStatus> GetSnapshotStatuses(int partitionId) => throw new NotImplementedException();

        public IReadOnlyList<RaftBackfillStatus> GetBackfillStatuses(int partitionId) => throw new NotImplementedException();
    }

    /// <summary>
    /// Seeds the gossip-reduced leader hint for a range this node does not host, by ingesting a
    /// load report in which <paramref name="leaderEndpoint"/> claims <paramref name="partitionId"/>.
    /// Requires <see cref="RaftConfiguration.LoadReportsEnabled"/> (implied by placement).
    /// </summary>
    private static async Task SeedLeaderHintAsync(RaftManager manager, string leaderEndpoint, int partitionId)
    {
        manager.SystemCoordinator.Send(new RaftSystemRequest(new NodeLoadReport
        {
            Endpoint = leaderEndpoint,
            ReportVersion = 1,
            Time = manager.HybridLogicalClock.SendOrLocalEvent(0),
            Leaderships = [new PartitionLoad { PartitionId = partitionId }]
        }));
        await WaitForIdleAsync(manager);
    }

    /// <summary>
    /// The Kahuna 1.2.3-validation incident: the P0 leader repairs a range it does not host.
    /// The learner-lag probe must take the remote branch — leader endpoint from the gossiped
    /// hint, lag from the remote leader's follower-progress table — and promote the caught-up
    /// learner. Before the fix the pass threw at the leadership check and the replica set
    /// stayed {Voter, Learner} forever.
    /// </summary>
    [Fact]
    public async Task RunPlacementPass_LearnerOnRangeNotHostedByP0Leader_PromotesViaRemoteLag()
    {
        Kommander.Communication.Memory.InMemoryCommunication communication = new();
        // RF > 0 turns on load-report ingest (the hint's data source under placement).
        RaftManager manager = Build(
            replicationFactor: 3, communication: communication,
            learnerPromotionStableWindow: TimeSpan.Zero);
        using (manager)
        {
            communication.SetNodes(new Dictionary<string, IRaft>
            {
                // The range leader: reports itself and the learner at the same committed index.
                ["b:1"] = new FollowerLagRaft { Lag = (_, _) => 100 }
            });

            AcceptReplication(manager);
            manager.SystemCoordinator.Send(MakeConfigReplicated(
                PlacedRange(1, 2, Replica("b:1"), Replica("c:1", RaftReplicaRole.Learner))));
            await WaitForIdleAsync(manager);
            Assert.False(manager.HostsPartition(1));

            await SeedLeaderHintAsync(manager, "b:1", 1);
            ForceP0Leadership(manager);

            // Pass 1 observes the learner caught up and opens the stable window; pass 2
            // promotes (window is zero here). Neither throws.
            manager.SystemCoordinator.Send(new RaftSystemRequest(RaftSystemRequestType.RunPlacementPass));
            await RunEnqueuedPassToCompletionAsync(manager);
            manager.SystemCoordinator.Send(new RaftSystemRequest(RaftSystemRequestType.RunPlacementPass));
            await RunEnqueuedPassToCompletionAsync(manager);

            RaftReplica promoted = Assert.Single(MapEntry(manager, 1).Replicas, r => r.Endpoint == "c:1");
            Assert.Equal(RaftReplicaRole.Voter, promoted.Role);
        }
    }

    /// <summary>
    /// Per-range fault isolation: one range whose lag probe fails must not abort the pass —
    /// before the fix the exception escaped <c>RunPlacementPassAsync</c> and starved every
    /// other range's transition re-drive on every tick.
    /// </summary>
    [Fact]
    public async Task RunPlacementPass_OneRangeProbeThrows_OtherRangesStillDriven()
    {
        Kommander.Communication.Memory.InMemoryCommunication communication = new();
        RaftManager manager = Build(replicationFactor: 3, communication: communication);
        using (manager)
        {
            communication.SetNodes(new Dictionary<string, IRaft>
            {
                ["b:1"] = new FollowerLagRaft { Lag = (_, _) => throw new InvalidOperationException("probe boom") }
            });

            AcceptReplication(manager);
            List<RaftPartitionRange> ranges =
            [
                // Range 1: learner on a non-hosted range whose remote probe throws.
                ..PlacedRange(1, 2, Replica("b:1"), Replica("c:1", RaftReplicaRole.Learner)),
                // Range 2: interrupted removal that must still be re-driven to its final drop.
                ..PlacedRange(2, 2, Replica(Local), Replica("b:1"), Replica("d:1", RaftReplicaRole.Removing))
            ];
            ranges[1].StartRange = 100; // avoid overlapping hash ranges in the same map

            manager.SystemCoordinator.Send(MakeConfigReplicated(ranges));
            await WaitForIdleAsync(manager);

            await SeedLeaderHintAsync(manager, "b:1", 1);
            ForceP0Leadership(manager);

            manager.SystemCoordinator.Send(new RaftSystemRequest(RaftSystemRequestType.RunPlacementPass));
            await RunEnqueuedPassToCompletionAsync(manager);

            // Range 1 was skipped for this pass; range 2's Removing replica completed its drop.
            Assert.DoesNotContain(MapEntry(manager, 2).Replicas, r => r.Endpoint == "d:1");
            Assert.Contains(MapEntry(manager, 1).Replicas, r => r.Endpoint == "c:1");
        }
    }

    // ── Leader resolution when the gossiped hint fails (Kahuna 2026-10-09 RF 1 stall) ───────

    /// <summary>
    /// The nightly's shape: the range leader restarted, the P0 controller's hint for the range
    /// went empty, and the caught-up learner was never promoted. The pass must fall back to the
    /// quorum-confirmed leader (a read-index round over the range's voters) and measure the lag
    /// there. Red before the fix: an empty hint returned "not caught up" with no log line.
    /// </summary>
    [Fact]
    public async Task RunPlacementPass_NoLeaderHint_ResolvesLeaderByReadIndexAndPromotes()
    {
        Kommander.Communication.Memory.InMemoryCommunication communication = new();
        RaftManager manager = Build(
            replicationFactor: 3, communication: communication,
            learnerPromotionStableWindow: TimeSpan.Zero);
        using (manager)
        {
            communication.SetNodes(new Dictionary<string, IRaft>
            {
                ["b:1"] = new FollowerLagRaft { Lag = (_, _) => 100 }
            });

            AcceptReplication(manager);
            manager.SystemCoordinator.ResolvePartitionLeaderOverride = static (_, _) => Task.FromResult<string?>("b:1");
            manager.SystemCoordinator.Send(MakeConfigReplicated(
                PlacedRange(1, 2, Replica("b:1"), Replica("c:1", RaftReplicaRole.Learner))));
            await WaitForIdleAsync(manager);

            // No SeedLeaderHintAsync: the hint stays null for the whole test.
            Assert.Null(manager.GetPartitionLeaderHint(1));
            ForceP0Leadership(manager);

            manager.SystemCoordinator.Send(new RaftSystemRequest(RaftSystemRequestType.RunPlacementPass));
            await RunEnqueuedPassToCompletionAsync(manager);
            manager.SystemCoordinator.Send(new RaftSystemRequest(RaftSystemRequestType.RunPlacementPass));
            await RunEnqueuedPassToCompletionAsync(manager);

            RaftReplica promoted = Assert.Single(MapEntry(manager, 1).Replicas, r => r.Endpoint == "c:1");
            Assert.Equal(RaftReplicaRole.Voter, promoted.Role);
        }
    }

    /// <summary>
    /// A hint that names a node which no longer answers (restarted, partitioned, or demoted)
    /// must not pin the learner either: the probe failure routes to the confirmed leader.
    /// </summary>
    [Fact]
    public async Task RunPlacementPass_HintedLeaderDoesNotAnswer_FallsBackToConfirmedLeader()
    {
        Kommander.Communication.Memory.InMemoryCommunication communication = new();
        RaftManager manager = Build(
            replicationFactor: 3, communication: communication,
            learnerPromotionStableWindow: TimeSpan.Zero);
        using (manager)
        {
            communication.SetNodes(new Dictionary<string, IRaft>
            {
                // Only the real leader is reachable; the hinted "old:1" is not registered, so
                // its probe answers null (the transport's "unknown node").
                ["b:1"] = new FollowerLagRaft { Lag = (_, _) => 100 }
            });

            AcceptReplication(manager);
            manager.SystemCoordinator.ResolvePartitionLeaderOverride = static (_, _) => Task.FromResult<string?>("b:1");
            manager.SystemCoordinator.Send(MakeConfigReplicated(
                PlacedRange(1, 2, Replica("b:1"), Replica("c:1", RaftReplicaRole.Learner))));
            await WaitForIdleAsync(manager);

            await SeedLeaderHintAsync(manager, "old:1", 1);
            Assert.Equal("old:1", manager.GetPartitionLeaderHint(1));
            ForceP0Leadership(manager);

            manager.SystemCoordinator.Send(new RaftSystemRequest(RaftSystemRequestType.RunPlacementPass));
            await RunEnqueuedPassToCompletionAsync(manager);
            manager.SystemCoordinator.Send(new RaftSystemRequest(RaftSystemRequestType.RunPlacementPass));
            await RunEnqueuedPassToCompletionAsync(manager);

            RaftReplica promoted = Assert.Single(MapEntry(manager, 1).Replicas, r => r.Endpoint == "c:1");
            Assert.Equal(RaftReplicaRole.Voter, promoted.Role);
        }
    }

    /// <summary>
    /// A learner that cannot be measured at all (no hint, no confirmed leader) must say so: a
    /// Debug line with the failed check on every pass, and exactly one Warning per stall
    /// episode once <see cref="RaftConfiguration.LearnerPromotionStallWarningAfter"/> elapses.
    /// Before this the three stuck learners of the nightly produced no log line in 150 s.
    /// </summary>
    [Fact]
    public async Task RunPlacementPass_LearnerNeverMeasurable_WarnsOncePerStallEpisode()
    {
        CapturingLogger logger = new();
        RaftManager manager = Build(
            replicationFactor: 3,
            learnerPromotionStallWarningAfter: TimeSpan.Zero,
            logger: logger);
        using (manager)
        {
            AcceptReplication(manager);
            manager.SystemCoordinator.ResolvePartitionLeaderOverride = static (_, _) => Task.FromResult<string?>(null);
            manager.SystemCoordinator.Send(MakeConfigReplicated(
                PlacedRange(1, 2, Replica("b:1"), Replica("c:1", RaftReplicaRole.Learner))));
            await WaitForIdleAsync(manager);
            ForceP0Leadership(manager);

            for (int pass = 0; pass < 3; pass++)
            {
                manager.SystemCoordinator.Send(new RaftSystemRequest(RaftSystemRequestType.RunPlacementPass));
                await RunEnqueuedPassToCompletionAsync(manager);
            }

            Assert.Equal(RaftReplicaRole.Learner, Assert.Single(MapEntry(manager, 1).Replicas, r => r.Endpoint == "c:1").Role);
            Assert.Equal(3, logger.Count(LogLevel.Debug, "not promotable this pass: no gossiped leader hint"));
            // Pass 1 opens the episode, pass 2 crosses the (zero) window and warns, pass 3 stays quiet.
            Assert.Equal(1, logger.Count(LogLevel.Warning, "has not been promotable for"));
        }
    }

    private static RaftPartitionMap DecodeMap(byte[] payload)
    {
        RaftSystemMessage message = RaftSystemMessage.Parser.ParseFrom(payload);
        return JsonSerializer.Deserialize<RaftPartitionMap>(message.Value)!;
    }
}
