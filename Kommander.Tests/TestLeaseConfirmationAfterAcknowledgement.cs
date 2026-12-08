using System.Diagnostics;
using System.Diagnostics.CodeAnalysis;
using Kommander.Communication.Memory;
using Kommander.Data;
using Kommander.Discovery;
using Kommander.Time;
using Kommander.WAL;
using Microsoft.Extensions.Logging;

namespace Kommander.Tests;

/// <summary>
/// Covers the order of two events on the leader's commit path: the commit frontier advances, and
/// only then is the proposer answered.
///
/// <para>The lease path of <see cref="IRaft.ConfirmLeadershipAsync"/> runs off the partition
/// executor. It reads the commit frontier and then the applied frontier, and it confirms when the
/// second covers the first. That proves "every acknowledged entry is applied" only if no caller can
/// hold an acknowledgement for an entry above the frontier. With
/// <see cref="RaftConfiguration.WalSingleFsyncCommit"/> off the leader used to answer the proposer
/// two statements before it advanced the frontier, so a caller that confirmed directly after its
/// answer could be confirmed on the old frontier and read a state without its own entry.</para>
///
/// <para>The window is two statements wide, so the test makes it wide: the time source of the
/// node's <see cref="HybridLogicalClock"/> blocks the commit turn at the clock read that follows
/// the answer. The tick source is frozen for the same span, so the lease is fresh by construction
/// and not by timing.</para>
/// </summary>
[SuppressMessage("Performance", "CA1859:Use concrete types when possible for improved performance")]
[Collection(ClusterIntegrationCollection.Name)]
public class TestLeaseConfirmationAfterAcknowledgement
{
    private const int UserPartition = 1;

    private readonly ILogger<IRaft> logger;

    public TestLeaseConfirmationAfterAcknowledgement()
    {
        ILoggerFactory loggerFactory = LoggerFactory.Create(builder => builder.SetMinimumLevel(LogLevel.Warning));
        logger = loggerFactory.CreateLogger<IRaft>();
    }

    /// <summary>
    /// The process clock until <see cref="Freeze"/>, then one fixed instant until
    /// <see cref="Unfreeze"/>. A lease that is fresh at a frozen instant stays fresh, which removes
    /// the race between "the lease is fresh" and "the confirmation ran".
    /// </summary>
    private sealed class FreezableTickSource : IMonotonicTickSource
    {
        private long frozenAt;

        public long GetTimestamp()
        {
            long frozen = Volatile.Read(ref frozenAt);
            return frozen != 0 ? frozen : Stopwatch.GetTimestamp();
        }

        public long Frequency => Stopwatch.Frequency;

        public void Freeze() => Volatile.Write(ref frozenAt, Stopwatch.GetTimestamp());

        public void Unfreeze() => Volatile.Write(ref frozenAt, 0);
    }

    /// <summary>
    /// The physical time source of the node's clock. While armed it blocks every read that comes
    /// from the leader's commit completion, which is how the test stops the executor inside the
    /// commit turn without a hook in product code.
    ///
    /// <para>It blocks every such read and not only the first, because the node has one clock for
    /// all its partitions: a commit of the system partition must not take the one block and let
    /// the commit turn under test run through.</para>
    /// </summary>
    private sealed class CommitTurnGate : IDisposable
    {
        private const string CommitCompletionMethod = "ApplyLeaderCommitAsync";

        private readonly ManualResetEventSlim entered = new(false);

        private readonly ManualResetEventSlim released = new(true);

        private volatile bool armed;

        public long ReadPhysicalTime()
        {
            if (armed && Environment.StackTrace.Contains(CommitCompletionMethod, StringComparison.Ordinal))
            {
                entered.Set();

                // Bounded, so a test that fails before it opens the gate cannot wedge the node.
                released.Wait(TimeSpan.FromSeconds(30));
            }

            return DateTimeOffset.UtcNow.ToUnixTimeMilliseconds();
        }

        public void Arm()
        {
            released.Reset();
            armed = true;
        }

        public void Open()
        {
            armed = false;
            released.Set();
        }

        public bool WaitUntilEntered(TimeSpan timeout, CancellationToken cancellationToken) =>
            entered.Wait(timeout, cancellationToken);

        public void Dispose() => Open();
    }

    private IRaft NewSingleNode(InMemoryCommunication communication, bool singleFsyncCommit, FreezableTickSource ticks, CommitTurnGate gate) =>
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
                // Long enough that the confirmation of the held entry is still waiting when the test looks at it.
                LeadershipConfirmationTimeout = TimeSpan.FromSeconds(20),
                WalSingleFsyncCommit = singleFsyncCommit,
                TickSource = ticks
            },
            new StaticDiscovery([]),
            new InMemoryWAL(logger),
            communication,
            new HybridLogicalClock(gate.ReadPhysicalTime),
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

    /// <summary>
    /// Resumes the consumer applies until <paramref name="confirmation"/> completes.
    ///
    /// <para>One resume is not always enough. The hook delivers only what the log holds as committed
    /// when it runs. With <see cref="RaftConfiguration.WalSingleFsyncCommit"/> on, the leader commits
    /// at quorum and writes the commit marker afterwards, so a resume that runs before the marker's
    /// completion delivers nothing, and on an idle leader no later event delivers the entry. The
    /// hook is idempotent, so the test calls it again. That race belongs to the hook and not to
    /// what this class covers.</para>
    /// </summary>
    private static async Task ResumeAppliesUntilConfirmedAsync(IRaft node, Task<bool> confirmation)
    {
        CancellationToken cancellationToken = TestContext.Current.CancellationToken;

        for (int attempt = 0; attempt < 400 && !confirmation.IsCompleted; attempt++)
        {
            Assert.Equal(RaftOperationStatus.Success,
                await node.ResumeConsumerAppliesForTesting(UserPartition, cancellationToken));

            await Task.WhenAny(confirmation, Task.Delay(25, cancellationToken));
        }
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task AConfirmationStartedAfterTheAnswer_WaitsForTheAcknowledgedEntry(bool singleFsyncCommit)
    {
        CancellationToken cancellationToken = TestContext.Current.CancellationToken;

        using CommitTurnGate gate = new();
        FreezableTickSource ticks = new();
        InMemoryCommunication communication = new();

        IRaft node = NewSingleNode(communication, singleFsyncCommit, ticks, gate);
        communication.SetNodes(new Dictionary<string, IRaft> { [node.GetLocalEndpoint()] = node });

        await node.UpdateNodes();
        await node.JoinCluster(cancellationToken);

        try
        {
            await WaitForLeadershipAsync(node);

            // From here the lease cannot lapse: this call publishes one if there is none, and a
            // lease that is fresh at a frozen instant stays fresh.
            ticks.Freeze();
            Assert.True(await node.ConfirmLeadershipLeaseAsync(UserPartition, cancellationToken), "the leader must hold a lease");

            // The entry cannot be applied before the test says so, which makes "confirmed before
            // the entry is applied" a fact the test can see and not a race it has to win.
            Assert.Equal(RaftOperationStatus.Success,
                await node.HoldConsumerAppliesForTesting(UserPartition, cancellationToken));

            gate.Arm();

            RaftReplicationResult write = await node.ReplicateLogs(
                UserPartition, "Greeting", "Hello World"u8.ToArray(), cancellationToken: cancellationToken);
            Assert.True(write.Success, $"write failed with {write.Status}");

            // The proposer has its answer. What the executor has left of the commit turn is behind
            // the gate, so the node is exactly between the acknowledgement and the rest of the commit.
            Task<bool> confirmation = node.ConfirmLeadershipAsync(UserPartition, cancellationToken).AsTask();
            bool confirmedBeforeTheApply = confirmation.IsCompleted;

            // Both guards keep the assertion below honest. Without a fresh lease the confirmation
            // would wait on the blocked executor, and without the blocked commit turn the frontier
            // would advance on its own: either way the test would pass on a leader that has the defect.
            Task<bool> lease = node.ConfirmLeadershipLeaseAsync(UserPartition, cancellationToken).AsTask();
            Assert.True(lease.IsCompletedSuccessfully && await lease, "the lease must be fresh while the commit turn is blocked");
            Assert.True(gate.WaitUntilEntered(TimeSpan.FromSeconds(10), cancellationToken), "the commit turn never reached the gate");

            Assert.False(confirmedBeforeTheApply,
                "the leader confirmed a read after it acknowledged an entry that it has not applied: the read would not see that entry");

            gate.Open();
            ticks.Unfreeze();

            await ResumeAppliesUntilConfirmedAsync(node, confirmation);

            Assert.True(await confirmation.WaitAsync(TimeSpan.FromSeconds(15), cancellationToken));
        }
        finally
        {
            gate.Open();
            ticks.Unfreeze();
            await node.LeaveCluster(true, CancellationToken.None);
        }
    }
}
