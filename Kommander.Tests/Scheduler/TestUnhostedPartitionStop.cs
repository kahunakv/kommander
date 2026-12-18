using System.Collections.Concurrent;
using System.Text.Json;
using Kommander.Data;
using Kommander.Discovery;
using Kommander.System;
using Kommander.System.Protos;
using Kommander.Time;
using Kommander.WAL;
using Kommander.WAL.Data;
using Kommander.WAL.IO;
using Microsoft.Extensions.Logging;
using Google.Protobuf;

namespace Kommander.Tests.Scheduler;

/// <summary>
/// The background stop of a partition that the committed map takes away from this node
/// (<c>RaftManager.StopUnhostedPartition</c>), and its interaction with a map that gives the
/// same range back before that stop ends.
///
/// <para>The stop removes the partition from the routing dictionaries at once and then drains,
/// stops and deletes the WAL in the background. A new copy of the same id that is created in
/// that window starts a second executor on the same WAL, and the old stop then deletes the WAL
/// under it. These tests hold the old stop open with a test hook and check that the new copy
/// appears only after the old stop ended, that every wait of the stop has a bound, and that the
/// stop does not delete the WAL while the WAL scheduler still holds a write of the partition.</para>
///
/// <para>All tests run on one node without a Raft quorum: maps are injected through the
/// coordinator channel, as in <see cref="TestReplicaPlacement"/>.</para>
/// </summary>
public sealed class TestUnhostedPartitionStop
{
    private const string Local = "localhost:9000";

    private const int PartitionId = 1;

    private static readonly TimeSpan WaitTimeout = TimeSpan.FromMilliseconds(TestTimeouts.Scale(10_000));

    // ── Builders ──────────────────────────────────────────────────────────────

    private static RaftManager Build(RecordingWal wal, ILogger<IRaft> logger)
    {
        RaftConfiguration config = new()
        {
            Host = "localhost",
            Port = 9000,
        };

        RaftManager manager = new(
            config,
            new StaticDiscovery([]),
            wal,
            new Kommander.Communication.Memory.InMemoryCommunication(),
            new HybridLogicalClock(),
            logger
        );

        // A manager that never joins does not start these. The restore of a partition reads
        // through the read scheduler, and the WAL tests queue a write on the WAL scheduler.
        ((FairReadScheduler)manager.ReadScheduler).Start();
        ((FairWalScheduler)manager.WalScheduler).Start();

        return manager;
    }

    private static byte[] SerializeMessage(string key, string value)
    {
        RaftSystemMessage msg = new() { Key = key, Value = value };
        using MemoryStream ms = new();
        msg.WriteTo(ms);
        return ms.ToArray();
    }

    private static RaftSystemRequest MakeConfigReplicated(long mapVersion, RaftPartitionRange range) =>
        new(RaftSystemRequestType.ConfigReplicated,
            SerializeMessage(
                RaftSystemConfigKeys.Partitions,
                JsonSerializer.Serialize(new RaftPartitionMap { MapVersion = mapVersion, Partitions = [range] })));

    private static RaftReplica Replica(string endpoint, RaftReplicaRole role = RaftReplicaRole.Voter) =>
        new() { Endpoint = endpoint, Role = role, SinceGeneration = 1 };

    private static RaftPartitionRange PlacedRange(long generation, params RaftReplica[] replicas) =>
        new()
        {
            PartitionId = PartitionId,
            StartRange = 0,
            EndRange = int.MaxValue,
            Generation = generation,
            State = RaftPartitionState.Active,
            RoutingMode = RaftRoutingMode.HashRange,
            Replicas = [.. replicas]
        };

    /// <summary>The map that makes the local node a replica of the range.</summary>
    private static RaftPartitionRange Hosted(long generation, RaftReplicaRole localRole = RaftReplicaRole.Voter) =>
        PlacedRange(generation, Replica("b:1"), Replica("c:1"), Replica(Local, localRole));

    /// <summary>The map that takes the range away from the local node.</summary>
    private static RaftPartitionRange NotHosted(long generation) =>
        PlacedRange(generation, Replica("b:1"), Replica("c:1"), Replica("d:1"));

    private static async Task ApplyAsync(RaftManager manager, long mapVersion, RaftPartitionRange range)
    {
        manager.SystemCoordinator.Send(MakeConfigReplicated(mapVersion, range));
        await manager.SystemCoordinator.DrainAsync().WaitAsync(WaitTimeout, TestContext.Current.CancellationToken);
    }

    private static async Task WaitUntilAsync(Func<bool> condition, string what)
    {
        long deadline = Environment.TickCount64 + (long)WaitTimeout.TotalMilliseconds;

        while (!condition())
        {
            if (Environment.TickCount64 >= deadline)
                throw new TimeoutException($"Timed out waiting until {what}.");

            await Task.Delay(10, TestContext.Current.CancellationToken);
        }
    }

    /// <summary>
    /// Holds the background stop open after its executor stopped and before its WAL delete.
    /// <see cref="Reached"/> completes when the stop is at the gate.
    /// </summary>
    private sealed class StopGate
    {
        private readonly TaskCompletionSource reached = new(TaskCreationOptions.RunContinuationsAsynchronously);
        private readonly TaskCompletionSource open = new(TaskCreationOptions.RunContinuationsAsynchronously);

        public Task Reached => reached.Task;

        public void Attach(RaftManager manager) =>
            manager.UnhostedStopGateForTesting = _ =>
            {
                reached.TrySetResult();
                return open.Task;
            };

        public void Open() => open.TrySetResult();
    }

    // ── A range that comes back while the old stop runs ───────────────────────

    /// <summary>
    /// The map takes the range away and gives it back while the stop of the old copy is held
    /// open. No second copy exists during the stop. When the stop ends, the node hosts a new
    /// copy, and the WAL delete of the old stop ran before that copy existed.
    /// </summary>
    [Fact]
    public async Task RangeGivenBack_WhileTheOldStopRuns_IsHostedOnlyAfterTheStopEnds()
    {
        CapturingLogger logger = new();
        RecordingWal wal = new(logger);
        StopGate gate = new();
        using RaftManager manager = Build(wal, logger);

        try
        {
            gate.Attach(manager);
            wal.OnDelete = id => manager.Partitions.ContainsKey(id);

            await ApplyAsync(manager, 1, Hosted(generation: 1));
            RaftPartition oldCopy = manager.Partitions[PartitionId];
            await oldCopy.RestoreTask.WaitAsync(WaitTimeout, TestContext.Current.CancellationToken);

            await ApplyAsync(manager, 2, NotHosted(generation: 3));
            await gate.Reached.WaitAsync(WaitTimeout, TestContext.Current.CancellationToken);

            Assert.False(manager.HostsPartition(PartitionId));
            Assert.True(manager.HoldsPartitionResources(PartitionId));

            // The range comes back as a learner while the old stop still holds the WAL.
            await ApplyAsync(manager, 3, Hosted(generation: 5, RaftReplicaRole.Learner));

            Assert.False(manager.Partitions.ContainsKey(PartitionId));
            Assert.False(manager.HostsPartition(PartitionId));
            Assert.True(manager.HoldsPartitionResources(PartitionId));
            Assert.Equal(0, wal.DeleteCount(PartitionId));

            // A caller gets the retryable condition, not a partition that is about to lose its WAL.
            await Assert.ThrowsAsync<PartitionNotHostedException>(
                async () => await manager.AmILeaderQuick(PartitionId));

            gate.Open();

            await WaitUntilAsync(() => manager.HostsPartition(PartitionId), "the node hosts the range again");

            RaftPartition newCopy = manager.Partitions[PartitionId];
            Assert.NotSame(oldCopy, newCopy);
            Assert.Equal(5, newCopy.Generation);

            // One delete, by the old stop, and no copy was hosted when it ran.
            Assert.Equal(1, wal.DeleteCount(PartitionId));
            Assert.Equal([false], wal.HostedAtDelete(PartitionId));

            await newCopy.RestoreTask.WaitAsync(WaitTimeout, TestContext.Current.CancellationToken);
            Assert.Equal(RaftPartitionStorageState.Healthy, newCopy.GetStorageHealth().State);
        }
        finally
        {
            gate.Open();
        }
    }

    /// <summary>
    /// The map gives the range back and takes it away again, all while the old stop is held
    /// open. The node does not host the range after the stop ends: the decision comes from the
    /// committed map of that moment, not from the request that was recorded earlier. An explicit
    /// <see cref="RaftSystemRequestType.ReapplyPartitionMap"/> does not host it either.
    /// </summary>
    [Fact]
    public async Task RangeGivenBackAndTakenAwayAgain_WhileTheOldStopRuns_IsNotHosted()
    {
        CapturingLogger logger = new();
        RecordingWal wal = new(logger);
        StopGate gate = new();
        using RaftManager manager = Build(wal, logger);

        try
        {
            gate.Attach(manager);

            await ApplyAsync(manager, 1, Hosted(generation: 1));
            await manager.Partitions[PartitionId].RestoreTask.WaitAsync(WaitTimeout, TestContext.Current.CancellationToken);

            await ApplyAsync(manager, 2, NotHosted(generation: 3));
            await gate.Reached.WaitAsync(WaitTimeout, TestContext.Current.CancellationToken);

            await ApplyAsync(manager, 3, Hosted(generation: 5, RaftReplicaRole.Learner));
            await ApplyAsync(manager, 4, NotHosted(generation: 7));

            gate.Open();

            await WaitUntilAsync(() => !manager.HoldsPartitionResources(PartitionId), "the old stop ended");

            manager.SystemCoordinator.Send(new RaftSystemRequest(RaftSystemRequestType.ReapplyPartitionMap));
            await manager.SystemCoordinator.DrainAsync().WaitAsync(WaitTimeout, TestContext.Current.CancellationToken);

            Assert.False(manager.HostsPartition(PartitionId));
            Assert.False(manager.HoldsPartitionResources(PartitionId));
            Assert.Equal(1, wal.DeleteCount(PartitionId));
        }
        finally
        {
            gate.Open();
        }
    }

    /// <summary>
    /// <see cref="RaftSystemRequestType.ReapplyPartitionMap"/> on a node that hosts the range
    /// changes nothing: the same partition instance stays, and no WAL delete runs. The stop sends
    /// this request without a check of the map, so it must be safe at any time.
    /// </summary>
    [Fact]
    public async Task ReapplyPartitionMap_OnAHostedRange_KeepsTheSameCopy()
    {
        CapturingLogger logger = new();
        RecordingWal wal = new(logger);
        using RaftManager manager = Build(wal, logger);

        await ApplyAsync(manager, 1, Hosted(generation: 1));
        RaftPartition copy = manager.Partitions[PartitionId];

        manager.SystemCoordinator.Send(new RaftSystemRequest(RaftSystemRequestType.ReapplyPartitionMap));
        await manager.SystemCoordinator.DrainAsync().WaitAsync(WaitTimeout, TestContext.Current.CancellationToken);

        Assert.Same(copy, manager.Partitions[PartitionId]);
        Assert.Equal(0, wal.DeleteCount(PartitionId));
    }

    // ── The drain bound ───────────────────────────────────────────────────────

    /// <summary>
    /// A drain barrier that never completes (higher-priority work starves it) does not keep the
    /// stop open: after the bound the stop logs a warning, cancels the drain, stops the executor,
    /// deletes the WAL and releases the id. The node can then host the range again.
    /// </summary>
    [Fact]
    public async Task DrainThatNeverCompletes_StopContinuesAfterTheBound()
    {
        CapturingLogger logger = new();
        RecordingWal wal = new(logger);
        using RaftManager manager = Build(wal, logger);

        CancellationToken drainToken = default;
        manager.UnhostedStopDrainTimeout = TimeSpan.FromMilliseconds(200);
        manager.UnhostedStopDrainOverrideForTesting = (_, token) =>
        {
            drainToken = token;
            return Task.Delay(Timeout.Infinite, token);
        };

        await ApplyAsync(manager, 1, Hosted(generation: 1));
        RaftPartition oldCopy = manager.Partitions[PartitionId];
        await oldCopy.RestoreTask.WaitAsync(WaitTimeout, TestContext.Current.CancellationToken);

        await ApplyAsync(manager, 2, NotHosted(generation: 3));

        await WaitUntilAsync(() => !manager.HoldsPartitionResources(PartitionId), "the stop released the id");

        Assert.Equal(1, logger.Count(LogLevel.Warning, "drain barrier exceeded"));
        Assert.True(drainToken.IsCancellationRequested);
        Assert.Equal(1, wal.DeleteCount(PartitionId));
        Assert.Equal(1, logger.Count(LogLevel.Information, "WAL reclaimed"));

        await ApplyAsync(manager, 3, Hosted(generation: 5, RaftReplicaRole.Learner));

        Assert.True(manager.HostsPartition(PartitionId));
        Assert.NotSame(oldCopy, manager.Partitions[PartitionId]);
    }

    // ── Writes that the WAL scheduler still holds ─────────────────────────────

    /// <summary>
    /// The executor stop does not cancel a write that the WAL scheduler holds for the partition.
    /// The stop waits for that write and deletes the WAL only after it, so the write cannot land
    /// in a deleted WAL (or in the log of a later copy). The id stays held for that time, so a
    /// map that gives the range back is deferred too.
    /// </summary>
    [Fact]
    public async Task WriteHeldByTheWalScheduler_StopDeletesTheWalOnlyAfterIt()
    {
        CapturingLogger logger = new();
        RecordingWal wal = new(logger);
        using RaftManager manager = Build(wal, logger);

        try
        {
            await ApplyAsync(manager, 1, Hosted(generation: 1));
            await manager.Partitions[PartitionId].RestoreTask.WaitAsync(WaitTimeout, TestContext.Current.CancellationToken);

            Task heldWrite = EnqueueHeldWrite(manager, wal);
            await wal.MetadataWriteStarted.WaitAsync(WaitTimeout, TestContext.Current.CancellationToken);

            await ApplyAsync(manager, 2, NotHosted(generation: 3));
            await ApplyAsync(manager, 3, Hosted(generation: 5, RaftReplicaRole.Learner));

            // Several poll periods of the stop: it must still wait.
            await Task.Delay(300, TestContext.Current.CancellationToken);

            Assert.Equal(0, wal.DeleteCount(PartitionId));
            Assert.False(manager.HostsPartition(PartitionId));
            Assert.True(manager.HoldsPartitionResources(PartitionId));

            wal.ReleaseMetadataWrites();
            await heldWrite.WaitAsync(WaitTimeout, TestContext.Current.CancellationToken);

            await WaitUntilAsync(() => manager.HostsPartition(PartitionId), "the node hosts the range again");

            Assert.Equal(["metadata-write", "delete"], wal.Events(PartitionId));
            Assert.Equal(0, logger.Count(LogLevel.Warning, "WAL not reclaimed"));
        }
        finally
        {
            wal.ReleaseMetadataWrites();
        }
    }

    /// <summary>
    /// A write that the WAL scheduler holds for longer than the bound (a stalled device). The
    /// stop does not delete the WAL: a delete with a write still queued leaves rows without
    /// their prefix. It logs a warning and releases the id, so the id is not held until a restart.
    /// </summary>
    [Fact]
    public async Task WriteHeldPastTheBound_StopKeepsTheWalAndReleasesTheId()
    {
        CapturingLogger logger = new();
        RecordingWal wal = new(logger);
        using RaftManager manager = Build(wal, logger);

        try
        {
            manager.UnhostedStopWalQuiesceTimeout = TimeSpan.FromMilliseconds(200);

            await ApplyAsync(manager, 1, Hosted(generation: 1));
            await manager.Partitions[PartitionId].RestoreTask.WaitAsync(WaitTimeout, TestContext.Current.CancellationToken);

            Task heldWrite = EnqueueHeldWrite(manager, wal);
            await wal.MetadataWriteStarted.WaitAsync(WaitTimeout, TestContext.Current.CancellationToken);

            await ApplyAsync(manager, 2, NotHosted(generation: 3));

            await WaitUntilAsync(() => !manager.HoldsPartitionResources(PartitionId), "the stop released the id");

            Assert.Equal(0, wal.DeleteCount(PartitionId));
            Assert.Equal(1, logger.Count(LogLevel.Warning, "WAL not reclaimed"));
            Assert.Equal(0, logger.Count(LogLevel.Information, "WAL reclaimed"));

            wal.ReleaseMetadataWrites();
            await heldWrite.WaitAsync(WaitTimeout, TestContext.Current.CancellationToken);
        }
        finally
        {
            wal.ReleaseMetadataWrites();
        }
    }

    /// <summary>
    /// Queues one metadata write of the partition on the WAL scheduler. <see cref="RecordingWal"/>
    /// holds it inside the engine call until <see cref="RecordingWal.ReleaseMetadataWrites"/>.
    /// The returned task completes with the completion callback of the write.
    /// </summary>
    private static Task EnqueueHeldWrite(RaftManager manager, RecordingWal wal)
    {
        TaskCompletionSource completed = new(TaskCreationOptions.RunContinuationsAsynchronously);

        wal.HoldMetadataWrites();
        manager.WalScheduler.Enqueue(new WALWriteOperation(
            _ => completed.TrySetResult(),
            operationId: 1,
            WALWriteOperationType.HlcFloor,
            (PartitionId, []),
            metadataValue: 1));

        return completed.Task;
    }

    // ── Test doubles ──────────────────────────────────────────────────────────

    /// <summary>
    /// An <see cref="InMemoryWAL"/> that records the WAL deletes and the metadata writes of each
    /// partition, in order, and that can hold a metadata write inside the engine call. It
    /// re-implements <see cref="IWAL"/>, so every member that it does not declare still maps to
    /// the <see cref="InMemoryWAL"/> implementation.
    /// </summary>
    private sealed class RecordingWal(ILogger<IRaft> logger) : InMemoryWAL(logger), IWAL
    {
        private readonly ConcurrentQueue<(int PartitionId, string Event)> events = new();
        private readonly ConcurrentQueue<(int PartitionId, bool Hosted)> hostedAtDelete = new();
        private readonly TaskCompletionSource metadataWriteStarted = new(TaskCreationOptions.RunContinuationsAsynchronously);
        private readonly ManualResetEventSlim metadataGate = new(initialState: true);

        /// <summary>Called at each delete, before it runs; its result is kept for <see cref="HostedAtDelete"/>.</summary>
        public Func<int, bool>? OnDelete { get; set; }

        public Task MetadataWriteStarted => metadataWriteStarted.Task;

        public void HoldMetadataWrites() => metadataGate.Reset();

        public void ReleaseMetadataWrites() => metadataGate.Set();

        public int DeleteCount(int partitionId) => events.Count(e => e.PartitionId == partitionId && e.Event == "delete");

        public List<string> Events(int partitionId) =>
            events.Where(e => e.PartitionId == partitionId).Select(e => e.Event).ToList();

        public List<bool> HostedAtDelete(int partitionId) =>
            hostedAtDelete.Where(e => e.PartitionId == partitionId).Select(e => e.Hosted).ToList();

        RaftOperationStatus IWAL.DeletePartitionWAL(int partitionId)
        {
            if (OnDelete is { } onDelete)
                hostedAtDelete.Enqueue((partitionId, onDelete(partitionId)));

            events.Enqueue((partitionId, "delete"));
            return DeletePartitionWAL(partitionId);
        }

        bool IWAL.PersistHlcFloor(int partitionId, long floorL)
        {
            metadataWriteStarted.TrySetResult();
            metadataGate.Wait();
            events.Enqueue((partitionId, "metadata-write"));
            return true;
        }
    }

    /// <summary>Collects log lines by level so a test can assert on the diagnostics of the stop.</summary>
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
}
