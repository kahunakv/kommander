
using Kommander.Communication;
using Kommander.Gossip;
using GossipPingRequest = Kommander.Gossip.PingRequest;
using GossipPingResponse = Kommander.Gossip.PingResponse;
using GossipPingReqRequest = Kommander.Gossip.PingReqRequest;
using GossipPingReqResponse = Kommander.Gossip.PingReqResponse;
using Kommander.Logging;
using Kommander.System;
using Kommander.Time;
using Microsoft.Extensions.Logging;

namespace Kommander;

/// <summary>
/// Owns the <see cref="LivenessTable"/> (SWIM failure-detector state) and implements the
/// gossip and probing protocol on behalf of <see cref="RaftManager"/>:
/// <see cref="ReceiveGossip"/> (inbound gossip message), <see cref="GossipAsync"/> (periodic
/// gossip round), <see cref="ReceivePing"/> / <see cref="ReceivePingReq"/> (SWIM probes),
/// and <see cref="PingAsync"/> (outbound probe round).
/// <para>
/// Each direct ping also measures the peer's wall clock (<see cref="SendPingAsync"/>) for the
/// <see cref="ClockOffsetMonitor"/>.
/// </para>
/// <para>
/// Callers access liveness state through the <see cref="Liveness"/> property;
/// <see cref="RaftManager.Liveness"/> is a forwarding property pointing here.
/// </para>
/// </summary>
internal sealed class GossipService
{
    internal readonly LivenessTable Liveness = new();

    private readonly ICommunication communication;
    private readonly Func<IReadOnlyList<RaftNode>> getNodes;
    // Lazily resolved — GossipService is constructed before RaftSystemCoordinator
    // to break the circular init dependency (coordinator ctor reads manager.Liveness).
    private readonly Func<RaftSystemCoordinator> getCoordinator;
    private readonly Func<NodeLoadReport?> buildLocalLoadReport;
    private readonly Action<string> wakePartitionsForLeader;
    private readonly RaftConfiguration configuration;
    private readonly string localEndpoint;
    private readonly HybridLogicalClock clock;
    private readonly ClockOffsetMonitor clockMonitor;
    private readonly ILogger<IRaft> logger;

    internal GossipService(
        ICommunication communication,
        Func<IReadOnlyList<RaftNode>> getNodes,
        Func<RaftSystemCoordinator> getCoordinator,
        Func<NodeLoadReport?> buildLocalLoadReport,
        Action<string> wakePartitionsForLeader,
        RaftConfiguration configuration,
        string localEndpoint,
        HybridLogicalClock clock,
        ClockOffsetMonitor clockMonitor,
        ILogger<IRaft> logger)
    {
        this.communication = communication;
        this.getNodes = getNodes;
        this.getCoordinator = getCoordinator;
        this.buildLocalLoadReport = buildLocalLoadReport;
        this.wakePartitionsForLeader = wakePartitionsForLeader;
        this.configuration = configuration;
        this.localEndpoint = localEndpoint;
        this.clock = clock;
        this.clockMonitor = clockMonitor;
        this.logger = logger;
    }

    internal GossipAck ReceiveGossip(RaftManager manager, GossipMessage digest)
    {
        ClusterMembership local = getCoordinator().GetMembership();

        if (digest.Roster is not null && digest.MembershipVersion > local.MembershipVersion)
            getCoordinator().Send(new RaftSystemRequest(digest.Roster));

        (bool selfSuspected, IReadOnlyList<string> newlySuspectOrDead) =
            Liveness.ApplyUpdates(localEndpoint, digest.LivenessUpdates);

        if (selfSuspected)
        {
            long refutedInc = Liveness.RefuteSuspicion(localEndpoint);
            logger.LogInfoReceiveGossipRefuting(refutedInc);
        }

        foreach (string suspectEndpoint in newlySuspectOrDead)
            wakePartitionsForLeader(suspectEndpoint);

        if (configuration.LoadReportsEnabled && digest.LoadReport is { } report)
            getCoordinator().Send(new RaftSystemRequest(report));

        bool includeRoster = local.MembershipVersion > digest.MembershipVersion;
        return new GossipAck(local.MembershipVersion, includeRoster ? local : null);
    }

    internal async Task GossipAsync(RaftManager manager, CancellationToken cancellationToken = default)
    {
        ClusterMembership membership = getCoordinator().GetMembership();

        NodeLoadReport? localReport = null;
        if (configuration.LoadReportsEnabled)
        {
            localReport = buildLocalLoadReport();
            if (localReport is not null)
                getCoordinator().Send(new RaftSystemRequest(localReport));
        }

        if (membership.MembershipVersion == 0 || configuration.GossipFanout <= 0)
            return;

        // Read the roster directly — no per-round copy of the whole node list just to pick a
        // random fan-out subset. SampleDistinctIndices draws `fanout` distinct indices into a small
        // (stackalloc-when-small) buffer, and we index the IReadOnlyList in place.
        IReadOnlyList<RaftNode> peers = getNodes();
        if (peers.Count == 0)
            return;

        IReadOnlyList<MemberLivenessEntry> livenessUpdates = Liveness.GetAll();
        GossipMessage digest = new(localEndpoint, membership.MembershipVersion, membership)
        {
            LivenessUpdates = livenessUpdates.Count > 0 ? livenessUpdates : null,
            LoadReport = localReport,
        };

        int fanout = Math.Min(configuration.GossipFanout, peers.Count);
        // A small int[fanout] (not a stackalloc: this async method awaits inside the send loop, and a
        // Span cannot cross an await). Still bounded to the fan-out and far smaller than the previous
        // whole-roster List<RaftNode> copy.
        int[] picked = new int[fanout];
        SampleDistinctIndices(picked, peers.Count);

        for (int i = 0; i < fanout; i++)
        {
            RaftNode peer = peers[picked[i]];
            try
            {
                GossipAck ack = await communication.SendGossip(manager, peer, digest, cancellationToken).ConfigureAwait(false);

                if (ack.Roster is not null && ack.MembershipVersion > getCoordinator().GetMembership().MembershipVersion)
                    getCoordinator().Send(new RaftSystemRequest(ack.Roster));
            }
            catch (Exception ex)
            {
                logger.LogDebugGossipAsyncFailed(peer.Endpoint, ex.Message);
            }
        }
    }

    /// <summary>
    /// Fills <paramref name="destination"/> with distinct random indices in <c>[0, poolSize)</c> — a
    /// uniform random subset in random order, equivalent to a partial Fisher-Yates over the pool but
    /// without materializing or copying the pool. Uses rejection sampling: <paramref name="destination"/>
    /// length (the fan-out) is expected to be small relative to <paramref name="poolSize"/>, and is at
    /// most it, so the expected number of retries is low. The caller guarantees
    /// <c>destination.Length &lt;= poolSize</c>.
    /// </summary>
    private static void SampleDistinctIndices(Span<int> destination, int poolSize)
    {
        int chosen = 0;
        while (chosen < destination.Length)
        {
            int candidate = Random.Shared.Next(poolSize);

            bool duplicate = false;
            for (int k = 0; k < chosen; k++)
            {
                if (destination[k] == candidate)
                {
                    duplicate = true;
                    break;
                }
            }

            if (!duplicate)
                destination[chosen++] = candidate;
        }
    }

    /// <summary>
    /// Last-chance liveness verification before an irreversible action (dead-member eviction):
    /// sends one direct ping bounded by <see cref="RaftConfiguration.PingTimeout"/>. On success
    /// the endpoint is resurrected in the liveness table (see <see cref="LivenessTable.Resurrect"/>)
    /// and <see langword="true"/> is returned so the caller can skip the action. This closes the
    /// race where a node returns from a restart after being marked Dead but before the eviction
    /// grace expires: the grace timer keys off the Dead-transition time and nothing else on the
    /// eviction path re-checks reality.
    /// </summary>
    internal async Task<bool> ProbeAndResurrectAsync(RaftManager manager, string endpoint, CancellationToken cancellationToken = default)
    {
        using CancellationTokenSource cts = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
        cts.CancelAfter(configuration.PingTimeout);

        try
        {
            GossipPingResponse resp = await SendPingAsync(manager, new RaftNode(endpoint), cts.Token).ConfigureAwait(false);

            if (!resp.Alive)
                return false;

            Liveness.Resurrect(endpoint, resp.Incarnation);
            return true;
        }
        catch
        {
            return false;
        }
    }

    internal GossipPingResponse ReceivePing(GossipPingRequest request)
    {
        long incarnation = Liveness.GetSelfIncarnation();
        if (Liveness.GetState(localEndpoint) >= MemberLivenessState.Suspect)
            incarnation = Liveness.RefuteSuspicion(localEndpoint);
        return new GossipPingResponse(true, incarnation) { PhysicalTimeMs = clock.PhysicalTimeMs, HlcTimeMs = clock.CurrentL };
    }

    /// <summary>
    /// Sends one direct ping and gives the peer's wall clock from the answer to the
    /// <see cref="ClockOffsetMonitor"/>. Every direct ping goes through here, whatever asked for it: each
    /// one is a request with a direct answer, so each one is a valid measurement.
    /// <para>The round trip comes from the monotonic tick source, because a wall clock that steps while
    /// the ping is out would otherwise put the step in the error bound.</para>
    /// </summary>
    private async Task<GossipPingResponse> SendPingAsync(RaftManager manager, RaftNode target, CancellationToken cancellationToken)
    {
        long sentTicks = configuration.TickSource.GetTimestamp();
        long sentPhysicalMs = clock.PhysicalTimeMs;

        GossipPingResponse response = await communication.SendPing(
            manager, target, new GossipPingRequest(localEndpoint), cancellationToken).ConfigureAwait(false);

        if (response.Alive)
        {
            TimeSpan roundTrip = configuration.TickSource.GetElapsedTime(sentTicks, configuration.TickSource.GetTimestamp());
            clockMonitor.RecordPing(target.Endpoint, sentPhysicalMs, roundTrip, response.PhysicalTimeMs, response.HlcTimeMs);
        }

        return response;
    }

    internal async Task<GossipPingReqResponse> ReceivePingReq(
        RaftManager manager,
        GossipPingReqRequest request,
        CancellationToken cancellationToken = default)
    {
        RaftNode? targetNode = getNodes().FirstOrDefault(n => n.Endpoint == request.TargetEndpoint);
        if (targetNode is null)
            return new GossipPingReqResponse(false);

        using CancellationTokenSource cts = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
        cts.CancelAfter(configuration.PingTimeout);

        try
        {
            GossipPingResponse resp = await SendPingAsync(manager, targetNode, cts.Token).ConfigureAwait(false);
            return new GossipPingReqResponse(resp.Alive);
        }
        catch
        {
            return new GossipPingReqResponse(false);
        }
    }

    internal async Task PingAsync(RaftManager manager, CancellationToken cancellationToken = default)
    {
        IReadOnlyList<string> newlyDead = Liveness.AdvanceExpiry(DateTimeOffset.UtcNow, configuration.SuspicionTimeout);
        foreach (string deadEndpoint in newlyDead)
            wakePartitionsForLeader(deadEndpoint);

        // Before the early returns: the age of the last measurements and the end of a refusal episode
        // are judged also in a round that pings nobody.
        clockMonitor.Evaluate();

        ClusterMembership membership = getCoordinator().GetMembership();
        if (membership.MembershipVersion == 0)
            return;

        // Direct probe target: a single random index into the roster — no copy of the whole list.
        IReadOnlyList<RaftNode> peers = getNodes();
        if (peers.Count == 0)
            return;

        int idx = Random.Shared.Next(peers.Count);
        RaftNode target = peers[idx];

        bool alive = false;
        long incarnation = 0;

        using (CancellationTokenSource cts = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken))
        {
            cts.CancelAfter(configuration.PingTimeout);
            try
            {
                GossipPingResponse resp = await SendPingAsync(manager, target, cts.Token).ConfigureAwait(false);
                alive = resp.Alive;
                incarnation = resp.Incarnation;
            }
            catch
            {
                alive = false;
            }
        }

        if (alive)
        {
            // A direct probe response from a Dead-marked node is authoritative proof of life:
            // resurrect (incarnation-bumped) instead of MarkAlive, which treats Dead as sticky.
            if (Liveness.GetState(target.Endpoint) == MemberLivenessState.Dead)
                Liveness.Resurrect(target.Endpoint, incarnation);
            else
                Liveness.MarkAlive(target.Endpoint, incarnation);
            return;
        }

        List<RaftNode> relays = peers.Where(p => p.Endpoint != target.Endpoint).ToList();
        int fanout = Math.Min(configuration.IndirectPingFanout, relays.Count);

        for (int i = 0; i < fanout; i++)
        {
            int j = Random.Shared.Next(i, relays.Count);
            (relays[i], relays[j]) = (relays[j], relays[i]);
        }

        bool reachedViaRelay = false;
        using (CancellationTokenSource relayCts = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken))
        {
            relayCts.CancelAfter(configuration.PingTimeout);

            for (int i = 0; i < fanout && !reachedViaRelay; i++)
            {
                try
                {
                    GossipPingReqResponse relayResp = await communication.SendPingReq(
                        manager, relays[i],
                        new GossipPingReqRequest(localEndpoint, target.Endpoint),
                        relayCts.Token).ConfigureAwait(false);

                    if (relayResp.Reached)
                        reachedViaRelay = true;
                }
                catch
                {
                    // relay also unreachable — continue to next
                }
            }
        }

        if (reachedViaRelay)
        {
            Liveness.ClearSuspicion(target.Endpoint);
        }
        else
        {
            MemberLivenessState prev = Liveness.GetState(target.Endpoint);
            Liveness.MarkSuspect(target.Endpoint);
            if (prev == MemberLivenessState.Alive)
            {
                logger.LogWarning("PingAsync: {Endpoint} failed direct and indirect probe; marked Suspect", target.Endpoint);
                wakePartitionsForLeader(target.Endpoint);
            }
        }
    }
}
