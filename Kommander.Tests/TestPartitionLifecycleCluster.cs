using System.Collections.Concurrent;
using System.Text;
using Kommander.Communication.Memory;
using Kommander.Data;
using Kommander.Diagnostics;
using Kommander.Discovery;
using Kommander.System;
using Kommander.Time;
using Kommander.WAL;
using Microsoft.Extensions.Logging;

namespace Kommander.Tests;

/// <summary>
/// End-to-end partition-lifecycle operations on a real in-process three-node cluster (legacy
/// full replication, so every node hosts every range): a split that actually moves data through
/// the snapshot transfer, a create/write/remove cycle, and a merge that absorbs a whole range.
/// Each operation is driven through the <see cref="RaftManager"/> public API by the node that
/// legitimately leads the partitions involved, and every assertion reads observable cluster
/// state (committed map, delivered writes, reclaimed WALs) rather than coordinator internals.
/// </summary>
[Collection(ClusterIntegrationCollection.Name)]
public sealed class TestPartitionLifecycleCluster
{
    private readonly ILogger<IRaft> logger;

    public TestPartitionLifecycleCluster(ITestOutputHelper outputHelper)
    {
        ILoggerFactory lf = LoggerFactory.Create(b => b
            .AddXUnit(outputHelper)
            .SetMinimumLevel(LogLevel.Warning));
        logger = lf.CreateLogger<IRaft>();
    }

    // ── Cluster assembly ──────────────────────────────────────────────────────

    private RaftManager MakeNode(
        InMemoryCommunication communication,
        int port, int nodeId,
        IEnumerable<string> peers,
        int initialPartitions,
        int maxPartitions,
        IWAL? wal = null)
    {
        RaftConfiguration config = new()
        {
            NodeName = $"node{nodeId}",
            NodeId = nodeId,
            Host = "localhost",
            Port = port,
            InitialPartitions = initialPartitions,
            MaxPartitions = maxPartitions,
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
            new StaticDiscovery(peers.Select(e => new RaftNode(e)).ToList()),
            wal ?? new InMemoryWAL(logger),
            communication,
            new HybridLogicalClock(),
            logger);
    }

    private async Task<RaftManager[]> AssembleCluster(int basePort, int initialPartitions, CancellationToken ct, int maxPartitions = 0)
    {
        InMemoryCommunication comm = new();
        string Ep(int i) => $"localhost:{basePort + i}";

        RaftManager[] nodes =
        [
            MakeNode(comm, basePort + 1, 1, [Ep(2), Ep(3)], initialPartitions, maxPartitions),
            MakeNode(comm, basePort + 2, 2, [Ep(1), Ep(3)], initialPartitions, maxPartitions),
            MakeNode(comm, basePort + 3, 3, [Ep(1), Ep(2)], initialPartitions, maxPartitions),
        ];

        comm.SetNodes(new Dictionary<string, IRaft>
        {
            [Ep(1)] = nodes[0],
            [Ep(2)] = nodes[1],
            [Ep(3)] = nodes[2],
        });

        foreach (RaftManager n in nodes)
            await n.UpdateNodes();

        await Task.WhenAll(nodes.Select(n => n.JoinCluster(ct)));

        await WaitForCondition(
            () => nodes.All(n => n.IsInitialized &&
                                 n.SystemCoordinator.GetMembership().MembershipVersion > 0),
            ct, timeoutMs: 20_000);

        return nodes;
    }

    // ── Helpers ───────────────────────────────────────────────────────────────

    private static async Task WaitForCondition(Func<bool> cond, CancellationToken ct, int timeoutMs = 10_000)
    {
        timeoutMs = TestTimeouts.Scale(timeoutMs);
        ValueStopwatch sw = ValueStopwatch.StartNew();
        while (sw.GetElapsedMilliseconds() < timeoutMs)
        {
            ct.ThrowIfCancellationRequested();
            if (cond()) return;
            await Task.Delay(25, ct);
        }
        throw new TimeoutException("Condition not satisfied within timeout.");
    }

    /// <summary>
    /// Returns the node currently leading <paramref name="partitionId"/>, or null. The
    /// leadership probe runs only on nodes that host the range: on a non-host the probe is the
    /// documented typed exception, not a "no".
    /// </summary>
    private static async Task<RaftManager?> FindLeaderOnce(RaftManager[] nodes, int partitionId)
    {
        foreach (RaftManager n in nodes)
        {
            if (n.HostsPartition(partitionId) && await n.AmILeaderQuick(partitionId))
                return n;
        }

        return null;
    }

    private static async Task<RaftManager> LeaderOf(RaftManager[] nodes, int partitionId, CancellationToken ct)
    {
        ValueStopwatch sw = ValueStopwatch.StartNew();
        while (sw.GetElapsedMilliseconds() < TestTimeouts.Scale(15_000))
        {
            ct.ThrowIfCancellationRequested();
            RaftManager? leader = await FindLeaderOnce(nodes, partitionId);
            if (leader is not null)
                return leader;
            await Task.Delay(25, ct);
        }
        throw new TimeoutException($"No leader elected for partition {partitionId} within 15 s.");
    }

    /// <summary>
    /// Moves leadership of <paramref name="partitionId"/> onto <paramref name="target"/> so a
    /// single node can legitimately drive an operation that needs leadership of several
    /// partitions at once (a merge needs both sides; every map mutation needs the system
    /// partition). The transfer is retried while the target has not replicated the leader's
    /// latest no-op yet — the same transient the four-node join test tolerates.
    /// </summary>
    private static async Task TransferLeadershipTo(
        RaftManager currentLeader, int partitionId, RaftManager target, CancellationToken ct)
    {
        long deadline = Environment.TickCount64 + TestTimeouts.Scale(15_000);
        while (Environment.TickCount64 < deadline)
        {
            ct.ThrowIfCancellationRequested();
            RaftOperationStatus st = await currentLeader.TransferLeadershipAsync(
                partitionId, target.LocalEndpoint, ct);
            if (st != RaftOperationStatus.ReplicationFailed)
                break;
            await Task.Delay(200, ct);
        }

        ValueStopwatch wait = ValueStopwatch.StartNew();
        while (wait.GetElapsedMilliseconds() < TestTimeouts.Scale(15_000))
        {
            ct.ThrowIfCancellationRequested();
            if (target.HostsPartition(partitionId) && await target.AmILeaderQuick(partitionId))
                return;
            await Task.Delay(25, ct);
        }
        throw new TimeoutException($"Leadership of partition {partitionId} never moved to {target.LocalEndpoint}.");
    }

    /// <summary>
    /// Waits until no node holds anything of the retired <paramref name="partitionId"/>: no
    /// hosted partition, no stop still in its drain, and no WAL row. Every node is checked, not
    /// only the node that committed the removal: the others learn of the tombstone only from the
    /// map apply. <see cref="RaftManager.GetPartitionMap"/> is no evidence, because it filters
    /// tombstones out whether or not the partition still runs.
    /// </summary>
    private static Task WaitUntilRetiredEverywhere(RaftManager[] nodes, int partitionId, CancellationToken ct) =>
        WaitForCondition(
            () => nodes.All(n => !n.HoldsPartitionResources(partitionId) && n.WalAdapter.GetMaxLog(partitionId) == 0),
            ct, timeoutMs: 20_000);

    /// <summary>
    /// Asserts that a retired partition stays retired: after several election timeouts no node
    /// hosts it again, no node wrote a WAL row for it, and no node raised a leader-changed event
    /// for it. A leftover replica keeps its election timer, so the remaining replicas could elect
    /// a leader for the removed range and write to it.
    /// </summary>
    private static async Task AssertStaysRetired(
        RaftManager[] nodes, int partitionId, LeaderEventLog leaderEvents, CancellationToken ct)
    {
        int eventsAtStop = leaderEvents.Count(partitionId);

        await Task.Delay(TestTimeouts.Scale(1_000), ct);

        foreach (RaftManager n in nodes)
        {
            Assert.False(n.HostsPartition(partitionId), $"{n.LocalEndpoint} hosts the retired partition {partitionId}");
            Assert.Equal(0, n.WalAdapter.GetMaxLog(partitionId));
        }

        Assert.Equal(eventsAtStop, leaderEvents.Count(partitionId));
    }

    /// <summary>
    /// Key routing the way a hash-range consumer does it: a key belongs to the range whose
    /// [start, end] contains its unsigned-masked xxHash32.
    /// </summary>
    private static int KeyHash(string key) => HashUtils.SmallSimpleHash(key) & 0x7FFFFFFF;

    private static (string Left, string Right) KeysAroundBoundary(int boundary)
    {
        string? left = null, right = null;
        for (int i = 0; i < 1_000_000 && (left is null || right is null); i++)
        {
            string key = $"range-key-{i}";
            int h = KeyHash(key);
            if (h < boundary && left is null) left = key;
            else if (h >= boundary && right is null) right = key;
        }

        if (left is null || right is null)
            throw new InvalidOperationException("Could not find keys on both sides of the boundary.");
        return (left, right);
    }

    private static byte[] Payload(string key) => Encoding.UTF8.GetBytes($"{key}::value");

    /// <summary>Records every committed entry each node applies, as (endpoint, partition, key).</summary>
    private sealed class DeliveryLog
    {
        private readonly ConcurrentBag<(string Endpoint, int PartitionId, string Key)> delivered = [];

        public Task<bool> Record(string endpoint, int partitionId, RaftLog? log)
        {
            string? key = DecodeKey(log?.LogData);
            if (key is not null)
                delivered.Add((endpoint, partitionId, key));
            return Task.FromResult(true);
        }

        public void Attach(RaftManager node)
        {
            string endpoint = node.LocalEndpoint;
            node.OnReplicationReceived += (partitionId, log) => Record(endpoint, partitionId, log);
        }

        public int DistinctEndpoints(int partitionId, string key)
        {
            HashSet<string> endpoints = new(StringComparer.Ordinal);
            foreach ((string endpoint, int pid, string deliveredKey) in delivered)
            {
                if (pid == partitionId && deliveredKey == key)
                    endpoints.Add(endpoint);
            }
            return endpoints.Count;
        }

        public List<string> KeysOn(int partitionId) =>
            delivered.Where(d => d.PartitionId == partitionId)
                     .Select(d => d.Key)
                     .Distinct()
                     .ToList();

        private static string? DecodeKey(byte[]? data)
        {
            if (data is null)
                return null;
            string text = Encoding.UTF8.GetString(data);
            int separator = text.IndexOf("::", StringComparison.Ordinal);
            return separator > 0 ? text[..separator] : null;
        }
    }

    /// <summary>
    /// A state-machine transfer that behaves like a real consumer store would: it exports the
    /// keys that will belong to the new (right) half of the split range and records exactly what
    /// the coordinator asked it to export and where the snapshot was imported.
    /// </summary>
    /// <summary>Records every leader-changed event per partition, on every node it is attached to.</summary>
    private sealed class LeaderEventLog
    {
        private readonly ConcurrentDictionary<int, int> counts = new();

        public void Attach(RaftManager node) =>
            node.OnLeaderChanged += (partitionId, _) =>
            {
                counts.AddOrUpdate(partitionId, 1, (_, c) => c + 1);
                return Task.FromResult(true);
            };

        public int Count(int partitionId) => counts.GetValueOrDefault(partitionId);
    }

    /// <summary>
    /// An <see cref="InMemoryWAL"/> that survives <see cref="RaftManager.Dispose"/>, so a node
    /// restarted over it restores the same log, and that counts the WAL deletes per partition.
    /// It re-implements <see cref="IWAL"/>, so every member it does not override still maps to
    /// the <see cref="InMemoryWAL"/> implementation (no forwarding gaps).
    /// </summary>
    private sealed class RestartableWAL(ILogger<IRaft> logger) : InMemoryWAL(logger), IWAL, IDisposable
    {
        private readonly ConcurrentDictionary<int, int> deletes = new();

        public int DeleteCount(int partitionId) => deletes.GetValueOrDefault(partitionId);

        RaftOperationStatus IWAL.DeletePartitionWAL(int partitionId)
        {
            deletes.AddOrUpdate(partitionId, 1, (_, c) => c + 1);
            return DeletePartitionWAL(partitionId);
        }

        void IDisposable.Dispose() { /* survives the manager restart */ }
    }

    private sealed class RecordingStateTransfer : IRaftStateMachineTransfer
    {
        private readonly Func<int, List<string>> keysInRightHalfOf;

        public RaftSplitPlan? ExportedPlan { get; private set; }
        public long ExportedUpToIndex { get; private set; }
        public (int TargetPartitionId, List<string> ImportedKeys)? Import { get; private set; }

        public RecordingStateTransfer(Func<int, List<string>> keysInRightHalfOf) =>
            this.keysInRightHalfOf = keysInRightHalfOf;

        public Task<Stream> ExportRange(RaftSplitPlan plan, long upToIndex, CancellationToken ct)
        {
            ExportedPlan = plan;
            ExportedUpToIndex = upToIndex;
            string payload = string.Join(',', keysInRightHalfOf(plan.HashBoundary ?? 0));
            return Task.FromResult<Stream>(new MemoryStream(Encoding.UTF8.GetBytes(payload)));
        }

        public Task ImportRange(int targetPartitionId, Stream snapshot, CancellationToken ct)
        {
            // Reading to the end closes the stream; the coordinator's own disposal is idempotent.
            using StreamReader reader = new(snapshot, Encoding.UTF8);
            string payload = reader.ReadToEnd();
            Import = (targetPartitionId, payload.Length == 0 ? [] : [.. payload.Split(',')]);
            return Task.CompletedTask;
        }
    }

    private sealed class FailingStateTransfer(bool failExport) : IRaftStateMachineTransfer
    {
        public Task<Stream> ExportRange(RaftSplitPlan plan, long upToIndex, CancellationToken ct) =>
            failExport
                ? throw new InvalidOperationException("export failed")
                : Task.FromResult<Stream>(new MemoryStream());

        public Task ImportRange(int targetPartitionId, Stream snapshot, CancellationToken ct) =>
            throw new InvalidOperationException("import failed");
    }

    /// <summary>
    /// A failed state transfer does not fail a split, because the map change is already committed, so
    /// <see cref="RaftPartitionLifecycleResult.Success"/> cannot report it. The caller must be able to
    /// see the failure, or an application believes its state moved when it did not.
    /// </summary>
    [Fact]
    public async Task SplitPartitionAsync_ReportsTheStateTransferOutcome()
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        RaftManager[] nodes = await AssembleCluster(basePort: 8390, initialPartitions: 1, ct);

        try
        {
            const int sourcePartition = 1;

            RaftManager writer = await LeaderOf(nodes, sourcePartition, ct);
            RaftManager systemLeader = await LeaderOf(nodes, RaftSystemConfig.SystemPartition, ct);
            if (!ReferenceEquals(systemLeader, writer))
                await TransferLeadershipTo(systemLeader, RaftSystemConfig.SystemPartition, writer, ct);

            // No transfer registered: nothing ran.
            RaftPartitionLifecycleResult none = await writer.SplitPartitionAsync(sourcePartition, 7, null, ct);
            Assert.True(none.Success, $"Split failed: {none.Status}");
            Assert.Equal(RaftStateTransferOutcome.NotAttempted, none.StateTransfer);

            foreach (RaftManager n in nodes)
                n.RegisterStateMachineTransfer(new FailingStateTransfer(failExport: true));

            RaftPartitionLifecycleResult exportFailed = await writer.SplitPartitionAsync(sourcePartition, 8, null, ct);
            Assert.True(exportFailed.Success, $"Split failed: {exportFailed.Status}");
            Assert.Equal(RaftStateTransferOutcome.ExportFailed, exportFailed.StateTransfer);

            foreach (RaftManager n in nodes)
                n.RegisterStateMachineTransfer(new FailingStateTransfer(failExport: false));

            RaftPartitionLifecycleResult importFailed = await writer.SplitPartitionAsync(sourcePartition, 9, null, ct);
            Assert.True(importFailed.Success, $"Split failed: {importFailed.Status}");
            Assert.Equal(RaftStateTransferOutcome.ImportFailed, importFailed.StateTransfer);
        }
        finally
        {
            foreach (RaftManager n in nodes)
                n.Dispose();
        }
    }

    // ── Split with real data ───────────────────────────────────────────────────

    /// <summary>
    /// A split of a partition that holds data must move that data: the snapshot transfer runs
    /// between the source and the freshly created target (export bounded by the source's
    /// committed log index, import landing on the target partition id), the committed map ends
    /// up as two adjacent Active halves across the whole cluster, and new writes route to the
    /// half their key hashes into — including the new target partition.
    /// </summary>
    [Fact]
    public async Task SplitPartition_WithData_MovesKeysToTargetAndRoutesWritesThroughBothHalves()
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        RaftManager[] nodes = await AssembleCluster(basePort: 8310, initialPartitions: 1, ct);

        try
        {
            const int sourcePartition = 1;
            const int targetPartition = 7;
            const int boundary = 1_000_000_000;

            DeliveryLog delivery = new();
            foreach (RaftManager n in nodes)
                delivery.Attach(n);

            // Seed data on both sides of the future boundary so the snapshot has something to move.
            (string leftKey, string rightKey) = KeysAroundBoundary(boundary);
            RaftManager writer = await LeaderOf(nodes, sourcePartition, ct);

            foreach (string key in new[] { leftKey, rightKey, $"{leftKey}-b", $"{rightKey}-b" })
            {
                RaftReplicationResult write = await writer.ReplicateLogs(
                    sourcePartition, "split-data", Payload(key), cancellationToken: ct);
                Assert.True(write.Success, $"Seed write failed: {write.Status}");
            }

            long seededMaxLog = writer.WalAdapter.GetMaxLog(sourcePartition);
            await WaitForCondition(
                () => delivery.DistinctEndpoints(sourcePartition, leftKey) >= 2 &&
                      delivery.DistinctEndpoints(sourcePartition, rightKey) >= 2,
                ct);

            // The map mutation is committed on the system partition, so the driver must lead it
            // as well as the source range: hand the system partition to the source's leader.
            RaftManager systemLeader = await LeaderOf(nodes, RaftSystemConfig.SystemPartition, ct);
            if (!ReferenceEquals(systemLeader, writer))
                await TransferLeadershipTo(systemLeader, RaftSystemConfig.SystemPartition, writer, ct);

            RecordingStateTransfer transfer = new(b =>
                delivery.KeysOn(sourcePartition).Where(k => KeyHash(k) >= b).ToList());
            foreach (RaftManager n in nodes)
                n.RegisterStateMachineTransfer(transfer);

            RaftPartitionLifecycleResult result = await writer.SplitPartitionAsync(
                sourcePartition, targetPartition,
                new RaftSplitPlan
                {
                    TargetPartitionId = targetPartition,
                    TargetRoutingMode = RaftRoutingMode.HashRange,
                    HashBoundary = boundary,
                },
                ct);

            Assert.True(result.Success, $"Split failed: {result.Status}");
            Assert.Equal(RaftOperationStatus.Success, result.Status);
            Assert.Equal(2, result.Generation); // the target's generation after both commits

            // The export and the import both ran. The checkpoint step depends on whether this node
            // leads the new target partition yet.
            Assert.Contains(result.StateTransfer, new[] { RaftStateTransferOutcome.Completed, RaftStateTransferOutcome.CheckpointFailed });

            // The snapshot step ran against the real data: the export covered the committed log
            // and carried the split plan, and the import landed on the new partition with the
            // keys that now belong to its half.
            Assert.NotNull(transfer.ExportedPlan);
            Assert.Equal(targetPartition, transfer.ExportedPlan!.TargetPartitionId);
            Assert.Equal(boundary, transfer.ExportedPlan!.HashBoundary);
            Assert.True(transfer.ExportedUpToIndex >= seededMaxLog,
                $"Export was bounded by {transfer.ExportedUpToIndex}, below the seeded log index {seededMaxLog}.");
            Assert.NotNull(transfer.Import);
            Assert.Equal(targetPartition, transfer.Import!.Value.TargetPartitionId);
            Assert.Contains(rightKey, transfer.Import!.Value.ImportedKeys);
            Assert.Contains($"{rightKey}-b", transfer.Import!.Value.ImportedKeys);
            Assert.DoesNotContain(leftKey, transfer.Import!.Value.ImportedKeys);

            // The committed map settles on every node: two adjacent Active halves.
            await WaitForCondition(
                () => nodes.All(n =>
                {
                    IReadOnlyList<RaftPartitionRange> map = n.GetPartitionMap();
                    RaftPartitionRange? source = map.FirstOrDefault(r => r.PartitionId == sourcePartition);
                    RaftPartitionRange? target = map.FirstOrDefault(r => r.PartitionId == targetPartition);
                    return source is { State: RaftPartitionState.Active, StartRange: 0, EndRange: boundary - 1, Generation: 3 } &&
                           target is { State: RaftPartitionState.Active, StartRange: boundary, EndRange: int.MaxValue, Generation: 2 };
                }),
                ct, timeoutMs: 20_000);

            // New writes route to whichever half owns their key, and commit.
            RaftManager leftLeader = await LeaderOf(nodes, sourcePartition, ct);
            RaftReplicationResult leftWrite = await leftLeader.ReplicateLogs(
                sourcePartition, "split-write", Payload($"{leftKey}-post"), cancellationToken: ct);
            Assert.True(leftWrite.Success, $"Write to the shrunken source failed: {leftWrite.Status}");

            RaftManager rightLeader = await LeaderOf(nodes, targetPartition, ct);
            RaftReplicationResult rightWrite = await rightLeader.ReplicateLogs(
                targetPartition, "split-write", Payload($"{rightKey}-post"), cancellationToken: ct);
            Assert.True(rightWrite.Success, $"Write to the new target failed: {rightWrite.Status}");

            await WaitForCondition(
                () => delivery.DistinctEndpoints(sourcePartition, $"{leftKey}-post") >= 2 &&
                      delivery.DistinctEndpoints(targetPartition, $"{rightKey}-post") >= 2,
                ct);
        }
        finally
        {
            foreach (RaftManager n in nodes)
                await n.LeaveCluster(true, CancellationToken.None);
        }
    }

    // ── Create → write → remove ───────────────────────────────────────────────

    /// <summary>
    /// A created partition is a first-class citizen cluster-wide — every node hosts it under
    /// full replication, it elects a leader and serves committed writes — and a removed
    /// partition is gone for good: every node stops it and reclaims its WAL, no node elects a
    /// leader for it afterwards, the committed map drops it everywhere, the node that committed
    /// the removal refuses further proposals, and a repeated remove is an idempotent success.
    /// <para>The range is led by a node other than the system-partition leader when the removal
    /// commits. The system-partition leader stops its own copy inside the remove handler; every
    /// other node, the range leader included, learns of the removal only from the map apply,
    /// which once skipped the tombstone and left the partition running.</para>
    /// </summary>
    [Fact]
    public async Task CreatePartition_ServesWrites_ThenRemoveStopsItEverywhere()
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        RaftManager[] nodes = await AssembleCluster(basePort: 8320, initialPartitions: 1, ct);

        LeaderEventLog leaderEvents = new();
        foreach (RaftManager n in nodes)
            leaderEvents.Attach(n);

        try
        {
            const int newPartition = 9;

            RaftManager systemLeader = await LeaderOf(nodes, RaftSystemConfig.SystemPartition, ct);
            RaftPartitionLifecycleResult created = await systemLeader.CreatePartitionAsync(
                newPartition, RaftRoutingMode.Unrouted, ct: ct);
            Assert.True(created.Success, $"Create failed: {created.Status}");
            Assert.Equal(1, created.Generation);

            await WaitForCondition(() => nodes.All(n => n.HostsPartition(newPartition)), ct, timeoutMs: 20_000);

            RaftManager partitionLeader = await LeaderOf(nodes, newPartition, ct);
            RaftReplicationResult write = await partitionLeader.ReplicateLogs(
                newPartition, "created-write", "created-payload"u8.ToArray(), cancellationToken: ct);
            Assert.True(write.Success, $"Write to the created partition failed: {write.Status}");
            Assert.True(write.LogIndex > 0);

            // Removal is again a system-partition mutation; re-resolve the leader rather than
            // assuming it survived the election churn a fresh partition can cause.
            RaftManager remover = await LeaderOf(nodes, RaftSystemConfig.SystemPartition, ct);

            // Move the range's leadership off the remover, so the removal reaches a running
            // range leader through the map apply alone.
            RaftManager rangeLeader = await LeaderOf(nodes, newPartition, ct);
            if (ReferenceEquals(rangeLeader, remover))
            {
                RaftManager other = nodes.First(n => !ReferenceEquals(n, remover));
                await TransferLeadershipTo(rangeLeader, newPartition, other, ct);
                rangeLeader = other;
            }

            Assert.NotSame(remover, rangeLeader);

            RaftPartitionLifecycleResult removed = await remover.RemovePartitionAsync(newPartition, ct);
            Assert.True(removed.Success, $"Remove failed: {removed.Status}");

            // On the node that committed the removal the partition stopped synchronously and its
            // WAL was reclaimed.
            Assert.False(remover.HostsPartition(newPartition));
            Assert.False(remover.Partitions.ContainsKey(newPartition));
            Assert.Equal(0, remover.WalAdapter.GetMaxLog(newPartition));

            // Every other node, the range leader included, stops it too and reclaims its WAL.
            await WaitUntilRetiredEverywhere(nodes, newPartition, ct);
            await AssertStaysRetired(nodes, newPartition, leaderEvents, ct);

            // Everywhere else the live map drops the range (the tombstone never re-creates it).
            await WaitForCondition(
                () => nodes.All(n => n.GetPartitionMap().All(r => r.PartitionId != newPartition)),
                ct, timeoutMs: 20_000);

            // The removed range refuses proposals: no node treats it as a target any more, so
            // the caller gets the invalid-partition diagnosis rather than a silent success.
            await Assert.ThrowsAsync<RaftException>(() =>
                remover.ReplicateLogs(newPartition, "after-remove", "x"u8.ToArray(), cancellationToken: ct));

            // A re-delivered remove is idempotent — it reports success without churning the map.
            RaftManager stillLeader = await LeaderOf(nodes, RaftSystemConfig.SystemPartition, ct);
            RaftPartitionLifecycleResult removedAgain = await stillLeader.RemovePartitionAsync(newPartition, ct);
            Assert.True(removedAgain.Success, $"Idempotent remove failed: {removedAgain.Status}");
            Assert.DoesNotContain(stillLeader.GetPartitionMap(), r => r.PartitionId == newPartition);
        }
        finally
        {
            foreach (RaftManager n in nodes)
                await n.LeaveCluster(true, CancellationToken.None);
        }
    }

    // ── Partition count bound ─────────────────────────────────────────────────

    /// <summary>
    /// <see cref="RaftConfiguration.MaxPartitions"/> holds across a system-leader change: a create
    /// at the bound is refused with <see cref="RaftOperationStatus.PartitionLimitReached"/> on the
    /// first P0 leader and again on the next one, with the map and the spent-id floor unchanged on
    /// every node. A removal then frees the slot for the same id.
    /// </summary>
    [Fact]
    public async Task CreatePartition_AtTheBound_IsRefusedAcrossASystemLeaderChange_UntilARemoval()
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        RaftManager[] nodes = await AssembleCluster(basePort: 8340, initialPartitions: 1, ct, maxPartitions: 2);

        try
        {
            RaftManager systemLeader = await LeaderOf(nodes, RaftSystemConfig.SystemPartition, ct);
            RaftPartitionLifecycleResult filled = await systemLeader.CreatePartitionAsync(2, RaftRoutingMode.Unrouted, ct: ct);
            Assert.True(filled.Success, $"Create below the bound failed: {filled.Status}");

            await WaitForCondition(() => nodes.All(n => n.GetPartitionMap().Any(r => r.PartitionId == 2)), ct, timeoutMs: 20_000);

            RaftPartitionLifecycleResult refused = await systemLeader.CreatePartitionAsync(3, RaftRoutingMode.Unrouted, ct: ct);
            Assert.False(refused.Success);
            Assert.Equal(RaftOperationStatus.PartitionLimitReached, refused.Status);

            // Move P0 leadership; the next leader reads the same committed map and refuses too.
            RaftManager nextLeader = nodes.First(n => n != systemLeader);
            await TransferLeadershipTo(systemLeader, RaftSystemConfig.SystemPartition, nextLeader, ct);

            RaftPartitionLifecycleResult refusedAgain = await nextLeader.CreatePartitionAsync(3, RaftRoutingMode.Unrouted, ct: ct);
            Assert.False(refusedAgain.Success);
            Assert.Equal(RaftOperationStatus.PartitionLimitReached, refusedAgain.Status);

            foreach (RaftManager n in nodes)
            {
                Assert.DoesNotContain(n.GetPartitionMap(), r => r.PartitionId == 3);
                Assert.Equal(3, n.GetNextAvailablePartitionId());
            }

            RaftManager remover = await LeaderOf(nodes, RaftSystemConfig.SystemPartition, ct);
            RaftPartitionLifecycleResult removed = await remover.RemovePartitionAsync(2, ct);
            Assert.True(removed.Success, $"Remove failed: {removed.Status}");

            RaftManager creator = await LeaderOf(nodes, RaftSystemConfig.SystemPartition, ct);
            RaftPartitionLifecycleResult created = await creator.CreatePartitionAsync(3, RaftRoutingMode.Unrouted, ct: ct);
            Assert.True(created.Success, $"Create after the removal failed: {created.Status}");

            await WaitForCondition(() => nodes.All(n => n.HostsPartition(3)), ct, timeoutMs: 20_000);
        }
        finally
        {
            foreach (RaftManager n in nodes)
                await n.LeaveCluster(true, CancellationToken.None);
        }
    }

    // ── Merge ─────────────────────────────────────────────────────────────────

    /// <summary>
    /// A merge collapses two adjacent ranges into the survivor: the survivor's range grows to
    /// cover the whole hash space on every node, every node stops the source partition and
    /// reclaims its WAL (the node that committed the merge inside the merge handler, the others
    /// through the map apply), no node elects a leader for the source afterwards, writes to keys
    /// that used to belong to the source now commit on the survivor, and the source partition id
    /// is no longer a valid target.
    /// </summary>
    [Fact]
    public async Task MergePartitions_AbsorbsSourceRangeIntoSurvivorClusterWide()
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        RaftManager[] nodes = await AssembleCluster(basePort: 8330, initialPartitions: 2, ct);

        try
        {
            const int survivorPartition = 1;
            const int sourcePartition = 2;

            DeliveryLog delivery = new();
            LeaderEventLog leaderEvents = new();
            foreach (RaftManager n in nodes)
            {
                delivery.Attach(n);
                leaderEvents.Attach(n);
            }

            // The merge driver must lead both sides of the merge and the system partition.
            RaftManager survivorLeader = await LeaderOf(nodes, survivorPartition, ct);
            RaftManager sourceLeader = await LeaderOf(nodes, sourcePartition, ct);
            RaftManager systemLeader = await LeaderOf(nodes, RaftSystemConfig.SystemPartition, ct);

            if (!ReferenceEquals(sourceLeader, survivorLeader))
                await TransferLeadershipTo(sourceLeader, sourcePartition, survivorLeader, ct);

            if (!ReferenceEquals(systemLeader, survivorLeader))
                await TransferLeadershipTo(systemLeader, RaftSystemConfig.SystemPartition, survivorLeader, ct);

            // Seed the source range so the merge happens to a partition with real content.
            RaftPartitionRange sourceRange = nodes[0].GetPartitionMap().Single(r => r.PartitionId == sourcePartition);
            (string _, string rightKey) = KeysAroundBoundary(sourceRange.StartRange);
            RaftReplicationResult seeded = await survivorLeader.ReplicateLogs(
                sourcePartition, "merge-data", Payload(rightKey), cancellationToken: ct);
            Assert.True(seeded.Success, $"Seed write to the source range failed: {seeded.Status}");
            await WaitForCondition(() => delivery.DistinctEndpoints(sourcePartition, rightKey) >= 2, ct);

            RaftPartitionLifecycleResult merged = await survivorLeader.MergePartitionsAsync(
                survivorPartition, sourcePartition, ct: ct);

            Assert.True(merged.Success, $"Merge failed: {merged.Status}");
            Assert.Equal(RaftOperationStatus.Success, merged.Status);

            // The driver stopped the source and reclaimed its WAL; the survivor covers the whole
            // hash space on every node.
            Assert.False(survivorLeader.Partitions.ContainsKey(sourcePartition));
            Assert.Equal(0, survivorLeader.WalAdapter.GetMaxLog(sourcePartition));

            // The two other nodes held running replicas of the source; the map apply stops them.
            await WaitUntilRetiredEverywhere(nodes, sourcePartition, ct);
            await AssertStaysRetired(nodes, sourcePartition, leaderEvents, ct);

            await WaitForCondition(
                () => nodes.All(n =>
                {
                    IReadOnlyList<RaftPartitionRange> map = n.GetPartitionMap();
                    return map.All(r => r.PartitionId != sourcePartition) &&
                           map.Single(r => r.PartitionId == survivorPartition) is
                               { State: RaftPartitionState.Active, StartRange: 0, EndRange: int.MaxValue };
                }),
                ct, timeoutMs: 20_000);

            // A key that hashed into the absorbed range now commits on the survivor and is
            // delivered as survivor traffic.
            RaftManager survivorWriter = await LeaderOf(nodes, survivorPartition, ct);
            RaftReplicationResult absorbedWrite = await survivorWriter.ReplicateLogs(
                survivorPartition, "merge-write", Payload($"{rightKey}-post"), cancellationToken: ct);
            Assert.True(absorbedWrite.Success, $"Write to the absorbed range failed: {absorbedWrite.Status}");

            await WaitForCondition(
                () => delivery.DistinctEndpoints(survivorPartition, $"{rightKey}-post") >= 2, ct);

            // The absorbed id is no longer a target on the node that committed the merge.
            await Assert.ThrowsAsync<RaftException>(() =>
                survivorLeader.ReplicateLogs(sourcePartition, "after-merge", "x"u8.ToArray(), cancellationToken: ct));
        }
        finally
        {
            foreach (RaftManager n in nodes)
                await n.LeaveCluster(true, CancellationToken.None);
        }
    }

    // ── Tombstone WAL reclaim across a restart ────────────────────────────────

    /// <summary>
    /// A crash between the stop of a removed partition and the delete of its WAL leaves rows of a
    /// partition that no node creates again. The first map apply of the next process deletes
    /// them: the tombstone has no executor there, so the delete is safe. After that, a later map
    /// change does not delete the WAL of the old tombstone again on any node (each delete is one
    /// durable write on the coordinator loop, per tombstone, per map apply).
    /// </summary>
    [Fact]
    public async Task RemovedPartition_RowsLeftByACrash_AreReclaimedAtRestart_AndNotDeletedAgain()
    {
        CancellationToken ct = TestContext.Current.CancellationToken;

        InMemoryCommunication comm = new();
        const int basePort = 8370;
        string Ep(int i) => $"localhost:{basePort + i}";
        IEnumerable<string> PeersOf(int nodeId) => Enumerable.Range(1, 3).Where(i => i != nodeId).Select(Ep);

        // Every node keeps its WAL across a restart, as a real process restart does.
        RestartableWAL[] wals = [new(logger), new(logger), new(logger)];
        RaftManager[] nodes =
        [
            MakeNode(comm, basePort + 1, 1, PeersOf(1), initialPartitions: 1, maxPartitions: 0, wals[0]),
            MakeNode(comm, basePort + 2, 2, PeersOf(2), initialPartitions: 1, maxPartitions: 0, wals[1]),
            MakeNode(comm, basePort + 3, 3, PeersOf(3), initialPartitions: 1, maxPartitions: 0, wals[2]),
        ];

        void Register() => comm.SetNodes(new Dictionary<string, IRaft>
        {
            [Ep(1)] = nodes[0],
            [Ep(2)] = nodes[1],
            [Ep(3)] = nodes[2],
        });

        Register();
        foreach (RaftManager n in nodes)
            await n.UpdateNodes();

        await Task.WhenAll(nodes.Select(n => n.JoinCluster(ct)));
        await WaitForCondition(
            () => nodes.All(n => n.IsInitialized && n.SystemCoordinator.GetMembership().MembershipVersion > 0),
            ct, timeoutMs: 20_000);

        Task? rejoin = null;

        try
        {
            const int removedPartition = 9;

            RaftManager creator = await LeaderOf(nodes, RaftSystemConfig.SystemPartition, ct);
            RaftPartitionLifecycleResult created = await creator.CreatePartitionAsync(
                removedPartition, RaftRoutingMode.Unrouted, ct: ct);
            Assert.True(created.Success, $"Create failed: {created.Status}");
            await WaitForCondition(() => nodes.All(n => n.HostsPartition(removedPartition)), ct, timeoutMs: 20_000);

            RaftManager remover = await LeaderOf(nodes, RaftSystemConfig.SystemPartition, ct);
            RaftPartitionLifecycleResult removed = await remover.RemovePartitionAsync(removedPartition, ct);
            Assert.True(removed.Success, $"Remove failed: {removed.Status}");
            await WaitUntilRetiredEverywhere(nodes, removedPartition, ct);

            // Crash a node that did not commit the removal, then put back the rows that a crash
            // between the stop and the WAL delete leaves: the committed tombstone is in its system
            // log, and nothing in the new process creates the partition again.
            int victim = Array.FindIndex(nodes, n => !ReferenceEquals(n, remover));
            nodes[victim].Dispose();

            wals[victim].Write(new List<(int, List<RaftLog>)>
            {
                (removedPartition, new List<RaftLog>
                {
                    new() { Id = 1, Term = 1, Type = RaftLogType.Committed, LogType = "leftover" }
                })
            });
            Assert.Equal(1, wals[victim].GetMaxLog(removedPartition));

            RaftManager restarted = MakeNode(
                comm, basePort + victim + 1, victim + 1, PeersOf(victim + 1),
                initialPartitions: 1, maxPartitions: 0, wals[victim]);
            nodes[victim] = restarted;
            Register();

            await restarted.UpdateNodes();
            rejoin = Task.Run(() => restarted.JoinCluster(ct), ct);

            await WaitForCondition(
                () => restarted.IsInitialized && wals[victim].GetMaxLog(removedPartition) == 0,
                ct, timeoutMs: 20_000);
            Assert.False(restarted.HoldsPartitionResources(removedPartition));

            // A node whose background stop deleted the WAL deletes it once more at its next map
            // apply, and then records the tombstone as reclaimed. Let that apply happen first.
            await CreateEverywhere(nodes, partitionId: 10, ct);
            int[] deletesBefore = [.. wals.Select(w => w.DeleteCount(removedPartition))];

            await CreateEverywhere(nodes, partitionId: 11, ct);
            int[] deletesAfter = [.. wals.Select(w => w.DeleteCount(removedPartition))];

            Assert.Equal(deletesBefore, deletesAfter);
            Assert.All(nodes, n => Assert.Equal(0, n.WalAdapter.GetMaxLog(removedPartition)));
        }
        finally
        {
            if (rejoin is not null)
            {
                try { await rejoin.WaitAsync(TimeSpan.FromSeconds(10), CancellationToken.None); }
                catch (Exception) { /* convergence is checked above */ }
            }

            foreach (RaftManager n in nodes)
                await n.LeaveCluster(true, CancellationToken.None);
        }
    }

    /// <summary>
    /// Creates <paramref name="partitionId"/> through the system-partition leader and waits until
    /// every node hosts it and its coordinator processed everything that was queued. The map
    /// apply starts the partitions before it reclaims tombstone WALs, so the drain is what makes
    /// the reclaim of this apply visible to the caller.
    /// </summary>
    private static async Task CreateEverywhere(RaftManager[] nodes, int partitionId, CancellationToken ct)
    {
        RaftManager creator = await LeaderOf(nodes, RaftSystemConfig.SystemPartition, ct);
        RaftPartitionLifecycleResult created = await creator.CreatePartitionAsync(partitionId, RaftRoutingMode.Unrouted, ct: ct);
        Assert.True(created.Success, $"Create of {partitionId} failed: {created.Status}");

        await WaitForCondition(() => nodes.All(n => n.HostsPartition(partitionId)), ct, timeoutMs: 20_000);

        foreach (RaftManager n in nodes)
            await n.SystemCoordinator.DrainAsync();
    }
}
