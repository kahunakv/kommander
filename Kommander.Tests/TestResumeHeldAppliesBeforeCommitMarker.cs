using System.Diagnostics.CodeAnalysis;
using Kommander.Communication.Memory;
using Kommander.Data;
using Kommander.Discovery;
using Kommander.Time;
using Kommander.WAL;
using Kommander.WAL.Data;
using Microsoft.Extensions.Logging;

namespace Kommander.Tests;

/// <summary>
/// Covers who delivers an entry that a leader commits while its consumer applies are held.
///
/// <para>With <see cref="RaftConfiguration.WalSingleFsyncCommit"/> on, the leader commits when the
/// propose quorum is durable and writes the commit marker afterwards. A resume that ran between
/// those two events delivered nothing: the held commit turn had kept no copy of the batch, and the
/// resume drain reads the log only up to the last resolution whose write completion was routed,
/// which was still below the entry. The marker's completion starts no drain on a leader, so an idle
/// leader stayed with its applied position below its commit frontier until the next write, and each
/// leadership confirmation waited that long.</para>
///
/// <para>The order "resume, then marker completion" is two executor operations apart, so the tests
/// do not race for it: a WAL decorator blocks the physical write of the marker until the test opens
/// it. No completion exists for a write that did not return.</para>
/// </summary>
[SuppressMessage("Performance", "CA1859:Use concrete types when possible for improved performance")]
[Collection(ClusterIntegrationCollection.Name)]
public class TestResumeHeldAppliesBeforeCommitMarker
{
    private const int UserPartition = 1;

    /// <summary>Log type of the entries whose commit marker the decorator can block.</summary>
    private const string GatedType = "Gated";

    private const string PlainType = "Greeting";

    private static readonly TimeSpan Wait = TimeSpan.FromSeconds(10);

    private readonly ILogger<IRaft> logger;

    public TestResumeHeldAppliesBeforeCommitMarker()
    {
        ILoggerFactory loggerFactory = LoggerFactory.Create(builder => builder.SetMinimumLevel(LogLevel.Warning));
        logger = loggerFactory.CreateLogger<IRaft>();
    }

    /// <summary>
    /// Delegates to <paramref name="inner"/>, and while closed blocks the write that carries the
    /// commit marker of a <see cref="GatedType"/> entry of the user partition.
    ///
    /// <para>The gate selects by log type and not by "any marker" on purpose. The write worker of a
    /// partition is serial, so a blocked marker of an earlier entry (the promotion barrier, a
    /// warm-up write) would also block the propose of the entry under test, and the write would
    /// never get its answer.</para>
    /// </summary>
    private sealed class MarkerGatedWal(IWAL inner) : IWAL
    {
        private readonly ManualResetEventSlim open = new(true);

        private readonly ManualResetEventSlim reached = new(false);

        public void Close()
        {
            reached.Reset();
            open.Reset();
        }

        public void Open() => open.Set();

        public bool WaitUntilReached(TimeSpan timeout, CancellationToken cancellationToken) =>
            reached.Wait(timeout, cancellationToken);

        private static bool CarriesGatedMarker(List<(int, List<RaftLog>)> logs)
        {
            foreach ((int partitionId, List<RaftLog> entries) in logs)
            {
                if (partitionId != UserPartition)
                    continue;

                foreach (RaftLog entry in entries)
                {
                    if (entry.Type == RaftLogType.Committed && entry.LogType == GatedType)
                        return true;
                }
            }

            return false;
        }

        // The only write entry point: the other overloads are the interface defaults, which end here.
        public RaftOperationStatus Write(List<(int, List<RaftLog>)> logs)
        {
            if (!open.IsSet && CarriesGatedMarker(logs))
            {
                reached.Set();

                // Bounded, so a test that fails before it opens the gate cannot wedge the node.
                open.Wait(TimeSpan.FromSeconds(30));
            }

            return inner.Write(logs);
        }

        public List<RaftLog> ReadLogs(int partitionId) => inner.ReadLogs(partitionId);
        public List<RaftLog> ReadLogsRange(int partitionId, long startLogIndex, int maxEntries = int.MaxValue) => inner.ReadLogsRange(partitionId, startLogIndex, maxEntries);
        public List<RaftLog> ReadLogsRange(int partitionId, long startLogIndex, int maxEntries, long maxBytes) => inner.ReadLogsRange(partitionId, startLogIndex, maxEntries, maxBytes);
        public long GetTermAt(int partitionId, long logIndex) => inner.GetTermAt(partitionId, logIndex);
        public long GetMaxLog(int partitionId) => inner.GetMaxLog(partitionId);
        public long GetCurrentTerm(int partitionId) => inner.GetCurrentTerm(partitionId);
        public long GetLastCheckpoint(int partitionId) => inner.GetLastCheckpoint(partitionId);
        public long GetCompactionFloor(int partitionId) => inner.GetCompactionFloor(partitionId);
        public int CountPersistedLogs(int partitionId) => inner.CountPersistedLogs(partitionId);
        public int CountRemovableLogs(int partitionId) => inner.CountRemovableLogs(partitionId);
        public string? GetMetaData(string key) => inner.GetMetaData(key);
        public bool SetMetaData(string key, string value) => inner.SetMetaData(key, value);
        public (RaftOperationStatus Status, int Removed) CompactLogsOlderThan(int partitionId, long lastCheckpoint, int compactNumberEntries, int? maxTotalEntries = null) => inner.CompactLogsOlderThan(partitionId, lastCheckpoint, compactNumberEntries, maxTotalEntries);
        public RaftOperationStatus DeletePartitionWAL(int partitionId) => inner.DeletePartitionWAL(partitionId);
        public RaftOperationStatus TruncateLogsAfter(int partitionId, long afterLogId) => inner.TruncateLogsAfter(partitionId, afterLogId);
        public (RaftOperationStatus Status, long MaxLogId) TruncateLogsAfterAndGetMax(int partitionId, long afterLogId) => inner.TruncateLogsAfterAndGetMax(partitionId, afterLogId);
        public RaftOperationStatus TruncateProposedLogsAfter(int partitionId, long afterLogId) => inner.TruncateProposedLogsAfter(partitionId, afterLogId);
        public (RaftOperationStatus Status, bool SuffixTruncated) InstallSnapshotBoundary(int partitionId, long snapshotIndex, long lastIncludedTerm, bool sync) => inner.InstallSnapshotBoundary(partitionId, snapshotIndex, lastIncludedTerm, sync);

        public void Dispose()
        {
            open.Set();
            inner.Dispose();
        }
    }

    /// <summary>The ids the consumer of the user partition received, in the order it received them.</summary>
    private sealed class DeliveryRecorder
    {
        private readonly List<long> delivered = [];

        public Task<bool> OnReplicationReceived(int partitionId, RaftLog log)
        {
            if (partitionId == UserPartition)
            {
                lock (delivered)
                    delivered.Add(log.Id);
            }

            return Task.FromResult(true);
        }

        public long[] Snapshot()
        {
            lock (delivered)
                return [.. delivered];
        }

        public async Task<long[]> WaitForCountAsync(int count, CancellationToken cancellationToken)
        {
            for (int attempt = 0; attempt < Wait.TotalMilliseconds / 25; attempt++)
            {
                long[] snapshot = Snapshot();
                if (snapshot.Length >= count)
                    return snapshot;

                await Task.Delay(25, cancellationToken);
            }

            return Snapshot();
        }
    }

    private IRaft NewSingleNode(InMemoryCommunication communication, MarkerGatedWal wal, bool singleFsyncCommit) =>
        new RaftManager(
            new RaftConfiguration
            {
                NodeName = "node1",
                NodeId = 1,
                Host = "localhost",
                Port = 8001,
                InitialPartitions = 1,
                HeartbeatInterval = TimeSpan.FromMilliseconds(50),
                RecentHeartbeat = TimeSpan.FromMilliseconds(25),
                VotingTimeout = TimeSpan.FromMilliseconds(250),
                CheckLeaderInterval = TimeSpan.FromMilliseconds(25),
                UpdateNodesInterval = TimeSpan.FromMilliseconds(100),
                TimerInitialDelay = TimeSpan.FromMilliseconds(25),
                StartElectionTimeout = 100,
                EndElectionTimeout = 250,
                EnableQuiescence = false,
                WalSingleFsyncCommit = singleFsyncCommit
            },
            new StaticDiscovery([]),
            wal,
            communication,
            new HybridLogicalClock(),
            logger);

    private static async Task WaitForLeadershipAsync(IRaft node)
    {
        for (int attempt = 0; attempt < 400; attempt++)
        {
            if (await node.AmILeaderQuick(UserPartition))
                return;

            await Task.Delay(25, TestContext.Current.CancellationToken);
        }

        throw new InvalidOperationException("No leader elected");
    }

    private static async Task<long> WriteAsync(IRaft node, string type, CancellationToken cancellationToken)
    {
        RaftReplicationResult write = await node.ReplicateLogs(
            UserPartition, type, "Hello World"u8.ToArray(), cancellationToken: cancellationToken);
        Assert.True(write.Success, $"write failed with {write.Status}");

        return write.LogIndex;
    }

    /// <summary>
    /// One entry committed during the hold, and a resume that runs while the entry's commit marker
    /// is not written yet: the entry reaches the consumer with no other write, and a leadership
    /// confirmation completes.
    ///
    /// <para>With the option off the leader answers at the marker's completion, so there is no
    /// window to hold open and the gate stays open. That case pins that the same sequence of calls
    /// gives the same result on the other commit path.</para>
    /// </summary>
    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task AResumeBeforeTheCommitMarker_DeliversTheEntryWithNoOtherWrite(bool singleFsyncCommit)
    {
        CancellationToken cancellationToken = TestContext.Current.CancellationToken;

        MarkerGatedWal wal = new(new InMemoryWAL(logger));
        DeliveryRecorder recorder = new();
        InMemoryCommunication communication = new();

        IRaft node = NewSingleNode(communication, wal, singleFsyncCommit);
        node.OnReplicationReceived += recorder.OnReplicationReceived;
        communication.SetNodes(new Dictionary<string, IRaft> { [node.GetLocalEndpoint()] = node });

        await node.UpdateNodes();
        await node.JoinCluster(cancellationToken);

        try
        {
            await WaitForLeadershipAsync(node);

            Assert.Equal(RaftOperationStatus.Success,
                await node.HoldConsumerAppliesForTesting(UserPartition, cancellationToken));

            if (singleFsyncCommit)
                wal.Close();

            long held = await WriteAsync(node, GatedType, cancellationToken);

            // The proposer has its answer and the marker write is stopped in the backend, so its
            // completion cannot be routed before the resume below.
            if (singleFsyncCommit)
                Assert.True(wal.WaitUntilReached(Wait, cancellationToken), "the commit marker write never reached the gate");

            Assert.Empty(recorder.Snapshot());

            Assert.Equal(RaftOperationStatus.Success,
                await node.ResumeConsumerAppliesForTesting(UserPartition, cancellationToken));

            wal.Open();

            Assert.Equal([held], await recorder.WaitForCountAsync(1, cancellationToken));

            Assert.True(
                await node.ConfirmLeadershipAsync(UserPartition, cancellationToken).AsTask().WaitAsync(Wait, cancellationToken),
                "the leader must confirm when its applied position covers the entry");

            // The marker's completion is routed before the completions of this later write, so a
            // second delivery of the held entry from it would come before this one.
            long later = await WriteAsync(node, PlainType, cancellationToken);
            Assert.Equal([held, later], await recorder.WaitForCountAsync(2, cancellationToken));
        }
        finally
        {
            wal.Open();
            await node.LeaveCluster(true, CancellationToken.None);
        }
    }

    /// <summary>
    /// Three writes during one hold, and one resume: the consumer receives all three in id order,
    /// each one time only.
    ///
    /// <para>The first batch finds the applied position directly below it and the next two find an
    /// entry that is not applied below them, which are two different paths on the leader. Only the
    /// marker of the last write is blocked: a blocked marker of an earlier write would block the
    /// propose of the next one. The markers of the first two can thus be written before or after
    /// the resume, and the result must be the same: the resume reads from the log what the log
    /// shows as committed and delivers the remainder from the batches that the leader kept.</para>
    /// </summary>
    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task ThreeWritesDuringOneHold_AreDeliveredInOrderOnce_AfterOneResume(bool singleFsyncCommit)
    {
        CancellationToken cancellationToken = TestContext.Current.CancellationToken;

        MarkerGatedWal wal = new(new InMemoryWAL(logger));
        DeliveryRecorder recorder = new();
        InMemoryCommunication communication = new();

        IRaft node = NewSingleNode(communication, wal, singleFsyncCommit);
        node.OnReplicationReceived += recorder.OnReplicationReceived;
        communication.SetNodes(new Dictionary<string, IRaft> { [node.GetLocalEndpoint()] = node });

        await node.UpdateNodes();
        await node.JoinCluster(cancellationToken);

        try
        {
            await WaitForLeadershipAsync(node);

            Assert.Equal(RaftOperationStatus.Success,
                await node.HoldConsumerAppliesForTesting(UserPartition, cancellationToken));

            long first = await WriteAsync(node, PlainType, cancellationToken);
            long second = await WriteAsync(node, PlainType, cancellationToken);

            if (singleFsyncCommit)
                wal.Close();

            long third = await WriteAsync(node, GatedType, cancellationToken);

            if (singleFsyncCommit)
                Assert.True(wal.WaitUntilReached(Wait, cancellationToken), "the commit marker write never reached the gate");

            Assert.Empty(recorder.Snapshot());

            Assert.Equal(RaftOperationStatus.Success,
                await node.ResumeConsumerAppliesForTesting(UserPartition, cancellationToken));

            wal.Open();

            Assert.Equal([first, second, third], await recorder.WaitForCountAsync(3, cancellationToken));

            long later = await WriteAsync(node, PlainType, cancellationToken);
            Assert.Equal([first, second, third, later], await recorder.WaitForCountAsync(4, cancellationToken));
        }
        finally
        {
            wal.Open();
            await node.LeaveCluster(true, CancellationToken.None);
        }
    }
}
