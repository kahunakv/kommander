using System.Diagnostics.CodeAnalysis;
using Kommander.Communication;
using Kommander.Data;
using Kommander.Discovery;
using Kommander.System;
using Kommander.Time;
using Kommander.WAL;
using Microsoft.Extensions.Logging;

namespace Kommander.Tests;

/// <summary>
/// Removal checks on a standalone node whose other two roster voters are placeholders.
///
/// <para><b>Topology.</b> One real node and two witness endpoints that exist only in discovery and
/// in the transport stub. The witnesses grant votes and acknowledge appends, so the real node
/// elects itself and commits, but they store nothing and can never lead. The seeded roster names
/// all three as <c>Voter</c>. This is the shape of Kahuna's standalone node.</para>
///
/// <para><b>Defect.</b> The roster cannot tell a witness from a real voter, so the "at least one
/// voter remains" checks counted the witnesses. A leave request on the only real node passed, and
/// its removal committed. The node was then out of its own roster with no node left to lead, and a
/// restart restored the same roster (CamusDB, 2026-12-17).</para>
///
/// <para><b>Rule under test.</b> The host declares the witnesses in
/// <see cref="RaftConfiguration.PlaceholderVoters"/>, and the removal checks count only the voters
/// outside that set. Elections and commit quorums still count the witnesses: every test here needs
/// them to get a leader at all.</para>
/// </summary>
[SuppressMessage("Performance", "CA1859:Use concrete types when possible for improved performance")]
[Collection(ClusterIntegrationCollection.Name)]
public sealed class TestPlaceholderVoterLeave
{
    private const string Witness1 = "placeholder-witness-1:0";
    private const string Witness2 = "placeholder-witness-2:0";

    private readonly ILogger<IRaft> logger;

    public TestPlaceholderVoterLeave()
    {
        ILoggerFactory lf = LoggerFactory.Create(b => b.SetMinimumLevel(LogLevel.Warning));
        logger = lf.CreateLogger<IRaft>();
    }

    /// <summary>
    /// The only real node asks to leave. The request is refused as terminal, nothing is committed,
    /// and the node goes on as the Voter and leader it was: a proposal still commits afterwards.
    /// </summary>
    [Fact]
    public async Task RequestLeave_OnlyPlaceholderVotersRemain_IsRefusedAndNodeKeepsServing()
    {
        CancellationToken ct = TestContext.Current.CancellationToken;

        RaftManager node = BuildNode(8011, declarePlaceholders: true);
        long versionBefore = await JoinAndAwaitSeededRosterAsync(node, ct);

        LeaveClusterResult result = await node.RequestLeaveAsync(ct);

        Assert.Equal(LeaveClusterOutcome.RefusedInsufficientVoters, result.Outcome);
        Assert.True(result.Terminal);
        Assert.False(result.Left);

        // Nothing was committed and the node is unchanged.
        ClusterMembership roster = node.SystemCoordinator.GetMembership();
        Assert.Equal(versionBefore, roster.MembershipVersion);
        Assert.Contains(roster.Members, m => m.Endpoint == node.GetLocalEndpoint() && m.Role == ClusterMemberRole.Voter);
        Assert.Equal(ClusterMemberRole.Voter, node.LocalRole);
        Assert.True(await node.AmILeaderQuick(RaftSystemConfig.SystemPartition),
            "A node refused permission to leave must keep the system-partition leadership.");
        Assert.True(await node.AmILeaderQuick(1),
            "A node refused permission to leave must keep leading its partitions.");

        // The leave latch is released: the node still commits.
        RaftReplicationResult write = await node.ReplicateLogs(1, "test", [1, 2, 3], cancellationToken: ct);
        Assert.Equal(RaftOperationStatus.Success, write.Status);

        await node.LeaveCluster(true, CancellationToken.None);
    }

    /// <summary>
    /// The two requests that reach the leader directly, without <c>RequestLeaveAsync</c> in front:
    /// a <c>RemoveMember</c> of the real node and its <c>Voter -&gt; Leaving</c> transition. Both
    /// are refused on the real replication path. The removal of a witness is still accepted,
    /// because the real node remains.
    /// </summary>
    [Fact]
    public async Task RemoveMemberAndDrain_OnlyPlaceholderVotersRemain_AreRefusedAtTheLeader()
    {
        CancellationToken ct = TestContext.Current.CancellationToken;

        RaftManager node = BuildNode(8012, declarePlaceholders: true);
        long versionBefore = await JoinAndAwaitSeededRosterAsync(node, ct);
        string local = node.GetLocalEndpoint();

        (RaftOperationStatus removeStatus, _) = await SendAsync(node, tcs => new RaftSystemRequest(
            RaftSystemRequestType.RemoveMember, local, node.GetLocalNodeId(), versionBefore, tcs), ct);
        Assert.Equal(RaftOperationStatus.InsufficientVoters, removeStatus);

        (RaftOperationStatus drainStatus, _) = await SendAsync(node, tcs => new RaftSystemRequest(
            RaftSystemRequestType.SetMemberRole, local, 0, versionBefore, ClusterMemberRole.Leaving, tcs), ct);
        Assert.Equal(RaftOperationStatus.InsufficientVoters, drainStatus);

        ClusterMembership roster = node.SystemCoordinator.GetMembership();
        Assert.Equal(versionBefore, roster.MembershipVersion);
        Assert.Equal(ClusterMemberRole.Voter, node.LocalRole);

        // A witness is not protected by the rule: one voter that holds data remains without it.
        (RaftOperationStatus witnessStatus, long witnessVersion) = await SendAsync(node, tcs => new RaftSystemRequest(
            RaftSystemRequestType.RemoveMember, Witness1, 0, versionBefore, tcs), ct);
        Assert.Equal(RaftOperationStatus.Success, witnessStatus);
        Assert.Equal(versionBefore + 1, witnessVersion);
        Assert.DoesNotContain(node.SystemCoordinator.GetMembership().Members, m => m.Endpoint == Witness1);

        await node.LeaveCluster(true, CancellationToken.None);
    }

    /// <summary>
    /// Control for the two tests above, and the compatibility rule: with the set empty the checks
    /// count every roster voter, as before. On this topology that is the defect itself, the leave
    /// commits and the node is out, which shows that the refusal above comes from the declaration
    /// and from nothing else in the setup.
    /// </summary>
    [Fact]
    public async Task RequestLeave_PlaceholdersNotDeclared_StillCommits()
    {
        CancellationToken ct = TestContext.Current.CancellationToken;

        RaftManager node = BuildNode(8013, declarePlaceholders: false);
        long versionBefore = await JoinAndAwaitSeededRosterAsync(node, ct);

        LeaveClusterResult result = await node.RequestLeaveAsync(ct);

        Assert.Equal(LeaveClusterOutcome.Committed, result.Outcome);
        Assert.True(result.Left);
        Assert.True(result.MembershipVersion > versionBefore);
        Assert.DoesNotContain(node.SystemCoordinator.GetMembership().Members, m => m.Endpoint == node.GetLocalEndpoint());

        node.Dispose();
    }

    // -----------------------------------------------------------------------
    // Helpers
    // -----------------------------------------------------------------------

    /// <summary>
    /// Joins and waits until the node leads both partitions and the seeded roster names the node
    /// and both witnesses as Voter. Returns the roster version.
    /// </summary>
    private static async Task<long> JoinAndAwaitSeededRosterAsync(RaftManager node, CancellationToken ct)
    {
        using CancellationTokenSource cts = CancellationTokenSource.CreateLinkedTokenSource(ct);
        cts.CancelAfter(TimeSpan.FromSeconds(TestTimeouts.Scale(30)));

        await node.JoinCluster(cts.Token);

        while (node.SystemCoordinator.GetMembership().MembershipVersion == 0 || !await node.AmILeaderQuick(1))
            await Task.Delay(25, cts.Token);

        ClusterMembership roster = node.SystemCoordinator.GetMembership();
        Assert.Equal(3, roster.Members.Count(m => m.Role == ClusterMemberRole.Voter));
        Assert.Contains(roster.Members, m => m.Endpoint == Witness1);
        Assert.Contains(roster.Members, m => m.Endpoint == Witness2);

        return roster.MembershipVersion;
    }

    private static async Task<(RaftOperationStatus Status, long Version)> SendAsync(
        RaftManager node,
        Func<TaskCompletionSource<(RaftOperationStatus Status, long Generation)>, RaftSystemRequest> build,
        CancellationToken ct)
    {
        TaskCompletionSource<(RaftOperationStatus Status, long Generation)> tcs =
            new(TaskCreationOptions.RunContinuationsAsynchronously);

        node.SystemCoordinator.Send(build(tcs));

        return await tcs.Task.WaitAsync(TimeSpan.FromSeconds(TestTimeouts.Scale(10)), ct);
    }

    private RaftManager BuildNode(int port, bool declarePlaceholders)
    {
        RaftConfiguration config = new()
        {
            NodeName = "node1",
            NodeId = 1,
            Host = "localhost",
            Port = port,
            InitialPartitions = 1,
            HeartbeatInterval = TimeSpan.FromMilliseconds(50),
            RecentHeartbeat = TimeSpan.FromMilliseconds(25),
            VotingTimeout = TimeSpan.FromMilliseconds(250),
            CheckLeaderInterval = TimeSpan.FromMilliseconds(25),
            UpdateNodesInterval = TimeSpan.FromMilliseconds(100),
            TimerInitialDelay = TimeSpan.FromMilliseconds(25),
            StartElectionTimeout = 100,
            EnableQuiescence = false,
            EndElectionTimeout = 250,
            PlaceholderVoters = declarePlaceholders ? [Witness1, Witness2] : [],
        };

        return new RaftManager(
            config,
            new StaticDiscovery([new(Witness1), new(Witness2)]),
            new InMemoryWAL(logger),
            new TestPhantomPeerPreVote.FixedWitnessCommunication(),
            new HybridLogicalClock(),
            logger);
    }
}
