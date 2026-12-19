
using System.Collections.Concurrent;
using System.Text.Json;
using Kommander.Data;
using Kommander.Gossip;
using Kommander.System.Placement;
using Kommander.System.Protos;
using Kommander.Logging;
using Microsoft.Extensions.Logging;

namespace Kommander.System;

/// <summary>
/// Owns per-partition replica placement for <see cref="RaftSystemCoordinator"/>: the committed
/// replica-lifecycle mutations (<see cref="TryAddReplica"/>, <see cref="TryPromoteReplica"/>,
/// <see cref="TryRemoveReplica"/>, <see cref="TrySetReplicationFactor"/>) and the P0 placement
/// controller pass (<see cref="RunPlacementPassAsync"/>), which also gives legacy fully replicated
/// ranges their first replica set (<see cref="AssignInitialPlacementAsync"/>) — without that step a
/// cluster that bootstrapped at or below its replication factor stayed fully replicated forever.
/// <para>
/// Runs exclusively on the coordinator's single-reader channel loop, which is what enforces the
/// two safety disciplines placement depends on: <b>single mover per range</b> (a range never has
/// two transitional replicas, so successive committed configurations of the range always overlap
/// by a quorum — Raft §6 applied per group) and serialization against roster and split/merge
/// changes (they share the loop, so they compose without racing).
/// </para>
/// <para>
/// The controller holds only advisory in-memory state (learner catch-up timestamps); after a P0
/// leader change the new leader re-derives everything from the committed map — a Learner replica
/// resumes promotion tracking, a Removing replica is re-driven to its final drop.
/// </para>
/// </summary>
internal sealed class ReplicaPlacementService
{
    private readonly ConcurrentDictionary<string, string> systemConfiguration;
    private readonly Func<string, byte[], bool, CancellationToken, Task<RaftReplicationResult>> replicate;
    private readonly Action<RaftSystemRequest> send;
    private readonly Action<RaftPartitionMap> startPartitions;
    private readonly Func<ClusterMembership> getMembership;
    private readonly Func<int, ValueTask<bool>> amILeaderQuick;

    // Guards every amILeaderQuick call on a data range: AmILeaderQuick throws the typed
    // PartitionNotHostedException for a committed range this node does not host (the public
    // routing contract), and the P0 controller routinely reasons about exactly such ranges.
    private readonly Func<int, bool> hostsPartition;

    private readonly Func<int, string?> getPartitionLeader;
    private readonly Func<int, string, ValueTask<long?>> getFollowerCommitted;
    private readonly Func<RaftNode, int, string, Task<long?>> getRemoteFollowerLag;
    private readonly Func<string, MemberLivenessState> getNodeLiveness;
    private readonly Func<string, string?> getNodeZone;
    private readonly Func<int, string, string, CancellationToken, Task<RaftOperationStatus>> handOffLeadership;

    /// <summary>
    /// Quorum-confirmed leadership of ONE data partition, asked before any replica-set mutation of
    /// that partition commits — see <see cref="ConfirmPartitionLeadershipAsync"/>.
    /// </summary>
    private readonly Func<int, CancellationToken, Task<bool>> confirmPartitionLeadership;

    /// <summary>
    /// Quorum-confirmed leader of a range (endpoint, or null when no voter answers a read-index
    /// round). The fallback leader source of <see cref="IsLearnerCaughtUp"/>; see there for why
    /// the gossiped hint alone is not enough.
    /// </summary>
    private readonly Func<int, CancellationToken, Task<string?>> resolvePartitionLeader;

    private readonly RaftConfiguration configuration;
    private readonly string localEndpoint;
    private readonly Func<TimeSpan> getRetryDelay;
    private readonly int maxRetries;
    private readonly ILogger<IRaft> logger;

    // Keyed by (partitionId, endpoint): when the learner replica first appeared caught up.
    // Advisory only — cleared on P0 leadership loss and rebuilt from observation.
    private readonly Dictionary<(int PartitionId, string Endpoint), DateTimeOffset> _replicaCaughtUpSince = new();

    // Keyed by (partitionId, endpoint): when the learner was first observed NOT promotable in the
    // current stall episode, and whether the one-per-episode Warning has fired. Advisory only —
    // feeds the stall diagnostic, never a decision. Cleared on P0 leadership loss, and the entry
    // is dropped the moment the learner is observed caught up or leaves the transitional set.
    private readonly Dictionary<(int PartitionId, string Endpoint), (DateTimeOffset Since, bool Warned)> _learnerStalledSince = new();

    // Set once per P0 leadership episode when ranges await initial placement while the rebalancer
    // is off: the operator turned a replication factor on without the switch that converts the
    // ranges, and a Warning on every pass would be noise. Advisory only; cleared on leadership loss.
    private bool _legacyRangesRebalancerOffWarned;

    internal ReplicaPlacementService(
        ConcurrentDictionary<string, string> systemConfiguration,
        Func<string, byte[], bool, CancellationToken, Task<RaftReplicationResult>> replicate,
        Action<RaftSystemRequest> send,
        Action<RaftPartitionMap> startPartitions,
        Func<ClusterMembership> getMembership,
        Func<int, ValueTask<bool>> amILeaderQuick,
        Func<int, bool> hostsPartition,
        Func<int, string?> getPartitionLeader,
        Func<int, string, ValueTask<long?>> getFollowerCommitted,
        Func<RaftNode, int, string, Task<long?>> getRemoteFollowerLag,
        Func<string, MemberLivenessState> getNodeLiveness,
        Func<string, string?> getNodeZone,
        Func<int, string, string, CancellationToken, Task<RaftOperationStatus>> handOffLeadership,
        Func<int, CancellationToken, Task<bool>> confirmPartitionLeadership,
        Func<int, CancellationToken, Task<string?>> resolvePartitionLeader,
        RaftConfiguration configuration,
        string localEndpoint,
        Func<TimeSpan> getRetryDelay,
        int maxRetries,
        ILogger<IRaft> logger)
    {
        this.resolvePartitionLeader = resolvePartitionLeader;
        this.systemConfiguration = systemConfiguration;
        this.replicate = replicate;
        this.send = send;
        this.startPartitions = startPartitions;
        this.getMembership = getMembership;
        this.amILeaderQuick = amILeaderQuick;
        this.hostsPartition = hostsPartition;
        this.getPartitionLeader = getPartitionLeader;
        this.getFollowerCommitted = getFollowerCommitted;
        this.getRemoteFollowerLag = getRemoteFollowerLag;
        this.getNodeLiveness = getNodeLiveness;
        this.getNodeZone = getNodeZone;
        this.handOffLeadership = handOffLeadership;
        this.confirmPartitionLeadership = confirmPartitionLeadership;
        this.configuration = configuration;
        this.localEndpoint = localEndpoint;
        this.getRetryDelay = getRetryDelay;
        this.maxRetries = maxRetries;
        this.logger = logger;
    }

    // ── Map helpers ────────────────────────────────────────────────────────

    private RaftPartitionMap? LoadMap()
    {
        if (!systemConfiguration.TryGetValue(RaftSystemConfigKeys.Partitions, out string? partitions))
            return null;

        return JsonSerializer.Deserialize(partitions, SystemJsonContext.Default.RaftPartitionMap);
    }

    /// <summary>
    /// Replicates a mutated map with the shared retry/backoff discipline, then applies it
    /// locally and re-materializes partitions. Returns false when replication ultimately failed
    /// (the completion, if any, has already been resolved with the failure).
    /// </summary>
    private async Task<bool> ReplicateMapAsync(
        RaftPartitionMap map,
        TaskCompletionSource<(RaftOperationStatus Status, long Generation)>? completion,
        CancellationToken cancellationToken)
    {
        RaftSystemMessage sysMessage = new()
        {
            Key = RaftSystemConfigKeys.Partitions,
            Value = JsonSerializer.Serialize(map, SystemJsonContext.Default.RaftPartitionMap)
        };

        for (int i = 0; i < maxRetries; i++)
        {
            if (cancellationToken.IsCancellationRequested)
            {
                completion?.TrySetCanceled(cancellationToken);
                return false;
            }

            RaftReplicationResult result = await replicate(
                RaftSystemConfig.RaftLogType,
                RaftSystemCoordinator.Serialize(sysMessage),
                true,
                cancellationToken
            ).ConfigureAwait(false);

            if (result.Status != RaftOperationStatus.Success)
            {
                logger.LogWarning(
                    "ReplicaPlacementService: map replication failed {Status} {LogIndex} Retry={Retry}",
                    result.Status, result.LogIndex, i);

                if (result.Status is not (RaftOperationStatus.NodeIsNotLeader or RaftOperationStatus.StaleSystemConfiguration))
                {
                    try { await Task.Delay(getRetryDelay(), cancellationToken).ConfigureAwait(false); }
                    catch (OperationCanceledException)
                    {
                        completion?.TrySetCanceled(cancellationToken);
                        return false;
                    }
                    if (i <= 8)
                        continue;
                }

                completion?.TrySetResult((result.Status, 0));
                return false;
            }

            break;
        }

        systemConfiguration[RaftSystemConfigKeys.Partitions] = sysMessage.Value;
        startPartitions(map);
        return true;
    }

    /// <summary>
    /// Returns the range's transitional replica (Learner or Removing), or null. At most one may
    /// exist at a time — enforced at every mutation entry point.
    /// </summary>
    private static RaftReplica? GetTransitionalReplica(RaftPartitionRange range) =>
        range.Replicas.FirstOrDefault(r => r.Role != RaftReplicaRole.Voter);

    private static (RaftPartitionRange? Range, RaftOperationStatus Status) ValidateRange(
        RaftPartitionMap map, int partitionId, ILogger<IRaft> logger, string operation)
    {
        RaftPartitionRange? range = map.Partitions.FirstOrDefault(r => r.PartitionId == partitionId);
        if (range is null)
        {
            logger.LogError("{Operation}: Partition {Id} not found in partition map", operation, partitionId);
            return (null, RaftOperationStatus.Errored);
        }

        if (range.State != RaftPartitionState.Active)
        {
            logger.LogError(
                "{Operation}: Partition {Id} is in state {State}; replica changes require Active",
                operation, partitionId, range.State);
            return (null, RaftOperationStatus.Errored);
        }

        return (range, RaftOperationStatus.Success);
    }

    /// <summary>
    /// Membership fence for a replica-set change of <paramref name="partitionId"/>: the change
    /// commits through P0's log, so P0's quorum alone would let it take effect while the target
    /// partition's own voters are unreachable — on 2026-09-18 a P0 leader changed one partition's
    /// replica set three times (learner, voter, learner) while it could reach neither of that
    /// partition's voters, and the partition ran two leaders for 68 seconds. A membership change
    /// of a partition must not take effect on a leader that cannot commit through that partition's
    /// current voters, so the P0 leader first obtains a quorum-confirmed leadership of the
    /// partition (a read-index round on its leader, local or forwarded) and refuses the change
    /// with <see cref="RaftOperationStatus.LeadershipNotConfirmed"/> otherwise. The caller — an
    /// operator, or the placement pass on its next tick — retries once the partition has a
    /// reachable, confirmed leader.
    /// </summary>
    private async Task<bool> ConfirmPartitionLeadershipAsync(
        int partitionId, string operation, string endpoint, CancellationToken cancellationToken)
    {
        bool confirmed;
        try
        {
            confirmed = await confirmPartitionLeadership(partitionId, cancellationToken).ConfigureAwait(false);
        }
        catch (OperationCanceledException)
        {
            throw;
        }
        catch (Exception ex)
        {
            logger.LogWarning(
                "{Operation}: leadership confirmation of partition {Id} threw: {Message}",
                operation, partitionId, ex.Message);
            confirmed = false;
        }

        if (!confirmed)
            logger.LogWarning(
                "{Operation}: refusing the replica change ({Endpoint}) for partition {Id}: the partition's leadership could not be quorum-confirmed, so the change could take effect on a leader that cannot commit through the partition's voters",
                operation, endpoint, partitionId);

        return confirmed;
    }

    // ── Replica lifecycle mutations ────────────────────────────────────────

    /// <summary>
    /// Adds <c>message.MemberEndpoint</c> as a Learner replica of the range: one committed map
    /// mutation that bumps the range's <c>Generation</c>. The target node materializes the
    /// partition on map application and catches up via the existing backfill/snapshot path;
    /// it enters quorum only at the later <c>PromoteReplica</c> commit. Idempotent when the
    /// endpoint is already a replica.
    /// </summary>
    internal async Task TryAddReplica(RaftSystemRequest message, CancellationToken cancellationToken)
    {
        TaskCompletionSource<(RaftOperationStatus, long)>? completion = message.Completion;
        string endpoint = message.MemberEndpoint ?? "";

        RaftPartitionMap? map = LoadMap();
        if (map is null || string.IsNullOrEmpty(endpoint))
        {
            completion?.TrySetResult((RaftOperationStatus.Errored, 0));
            return;
        }

        (RaftPartitionRange? range, RaftOperationStatus status) = ValidateRange(map, message.PartitionId, logger, "TryAddReplica");
        if (range is null)
        {
            completion?.TrySetResult((status, 0));
            return;
        }

        if (range.Replicas.Count == 0)
        {
            // Legacy full replication: there is no committed replica set to extend. Assigning one
            // implicitly here would silently un-host every other node, so reject.
            logger.LogError(
                "TryAddReplica: Partition {Id} uses legacy full replication (empty replica set); assign an initial placement first",
                message.PartitionId);
            completion?.TrySetResult((RaftOperationStatus.Errored, 0));
            return;
        }

        RaftReplica? existing = range.Replicas.FirstOrDefault(r => r.Endpoint == endpoint);
        if (existing is not null)
        {
            // Idempotent: a previous AddReplica committed but the caller never saw the response.
            completion?.TrySetResult((RaftOperationStatus.Success, range.Generation));
            return;
        }

        if (GetTransitionalReplica(range) is { } transitional)
        {
            logger.LogWarning(
                "TryAddReplica: Partition {Id} already has transitional replica {Endpoint} ({Role}); single mover per range",
                message.PartitionId, transitional.Endpoint, transitional.Role);
            completion?.TrySetResult((RaftOperationStatus.ConcurrentMembershipChange, range.Generation));
            return;
        }

        ClusterMembership roster = getMembership();
        if (roster.MembershipVersion > 0 && roster.Members.All(m => m.Endpoint != endpoint))
        {
            logger.LogError(
                "TryAddReplica: Endpoint {Endpoint} is not a committed roster member", endpoint);
            completion?.TrySetResult((RaftOperationStatus.Errored, 0));
            return;
        }

        if (!await ConfirmPartitionLeadershipAsync(message.PartitionId, "TryAddReplica", endpoint, cancellationToken).ConfigureAwait(false))
        {
            completion?.TrySetResult((RaftOperationStatus.LeadershipNotConfirmed, range.Generation));
            return;
        }

        range.Generation++;
        range.Replicas.Add(new RaftReplica
        {
            Endpoint = endpoint,
            NodeId = message.MemberNodeId,
            Role = RaftReplicaRole.Learner,
            SinceGeneration = range.Generation
        });
        map.MapVersion++;

        logger.LogInfoAddReplica(localEndpoint, message.PartitionId, endpoint, range.Generation);

        if (await ReplicateMapAsync(map, completion, cancellationToken).ConfigureAwait(false))
            completion?.TrySetResult((RaftOperationStatus.Success, range.Generation));
    }

    /// <summary>
    /// Promotes a Learner replica of the range to Voter — the commit point at which the node
    /// enters the range's quorum. Idempotent when the replica is already a Voter.
    /// </summary>
    internal async Task TryPromoteReplica(RaftSystemRequest message, CancellationToken cancellationToken)
    {
        TaskCompletionSource<(RaftOperationStatus, long)>? completion = message.Completion;
        string endpoint = message.MemberEndpoint ?? "";

        RaftPartitionMap? map = LoadMap();
        if (map is null || string.IsNullOrEmpty(endpoint))
        {
            completion?.TrySetResult((RaftOperationStatus.Errored, 0));
            return;
        }

        (RaftPartitionRange? range, RaftOperationStatus status) = ValidateRange(map, message.PartitionId, logger, "TryPromoteReplica");
        if (range is null)
        {
            completion?.TrySetResult((status, 0));
            return;
        }

        RaftReplica? replica = range.Replicas.FirstOrDefault(r => r.Endpoint == endpoint);
        if (replica is null)
        {
            logger.LogError(
                "TryPromoteReplica: Endpoint {Endpoint} is not a replica of partition {Id}",
                endpoint, message.PartitionId);
            completion?.TrySetResult((RaftOperationStatus.Errored, 0));
            return;
        }

        if (replica.Role == RaftReplicaRole.Voter)
        {
            completion?.TrySetResult((RaftOperationStatus.Success, range.Generation));
            return;
        }

        if (replica.Role != RaftReplicaRole.Learner)
        {
            logger.LogError(
                "TryPromoteReplica: Replica {Endpoint} of partition {Id} is {Role}, not Learner",
                endpoint, message.PartitionId, replica.Role);
            completion?.TrySetResult((RaftOperationStatus.Errored, 0));
            return;
        }

        if (!await ConfirmPartitionLeadershipAsync(message.PartitionId, "TryPromoteReplica", endpoint, cancellationToken).ConfigureAwait(false))
        {
            completion?.TrySetResult((RaftOperationStatus.LeadershipNotConfirmed, range.Generation));
            return;
        }

        range.Generation++;
        replica.Role = RaftReplicaRole.Voter;
        replica.SinceGeneration = range.Generation;
        map.MapVersion++;

        logger.LogInfoPromoteReplica(localEndpoint, message.PartitionId, endpoint, range.Generation);

        if (await ReplicateMapAsync(map, completion, cancellationToken).ConfigureAwait(false))
            completion?.TrySetResult((RaftOperationStatus.Success, range.Generation));
    }

    /// <summary>
    /// Removes a replica from the range with a two-commit discipline: first the
    /// replica is marked <see cref="RaftReplicaRole.Removing"/> (its vote leaves the quorum
    /// denominator while it still serves), then a second commit drops it from the set entirely —
    /// the departing node observes that final map, drains the partition, and reclaims its WAL.
    /// Both commits run inside this handler call; a crash between them leaves a Removing replica
    /// that <see cref="RunPlacementPassAsync"/> re-drives idempotently. When the victim currently
    /// leads the range, leadership is transferred away (best-effort) before the first commit.
    /// Removing the range's transitional Learner is permitted despite the single-mover rule —
    /// it cancels the in-flight add without touching the quorum denominator (used when the
    /// learner's host starts a decommission drain).
    /// </summary>
    internal async Task TryRemoveReplica(RaftSystemRequest message, CancellationToken cancellationToken)
    {
        TaskCompletionSource<(RaftOperationStatus, long)>? completion = message.Completion;
        string endpoint = message.MemberEndpoint ?? "";

        RaftPartitionMap? map = LoadMap();
        if (map is null || string.IsNullOrEmpty(endpoint))
        {
            completion?.TrySetResult((RaftOperationStatus.Errored, 0));
            return;
        }

        (RaftPartitionRange? range, RaftOperationStatus status) = ValidateRange(map, message.PartitionId, logger, "TryRemoveReplica");
        if (range is null)
        {
            completion?.TrySetResult((status, 0));
            return;
        }

        RaftReplica? replica = range.Replicas.FirstOrDefault(r => r.Endpoint == endpoint);
        if (replica is null)
        {
            // Idempotent: already gone.
            completion?.TrySetResult((RaftOperationStatus.Success, range.Generation));
            return;
        }

        // Single mover per range — but removing the transitional replica ITSELF is allowed:
        // that is the cancel of an in-flight add (e.g. the learner sits on a node that started
        // draining), and a Learner is not in the quorum denominator, so dropping it keeps the
        // one-quorum-change-per-commit discipline intact.
        if (replica.Role != RaftReplicaRole.Removing && GetTransitionalReplica(range) is { } transitional
            && transitional.Endpoint != endpoint)
        {
            logger.LogWarning(
                "TryRemoveReplica: Partition {Id} already has transitional replica {Endpoint} ({Role}); single mover per range",
                message.PartitionId, transitional.Endpoint, transitional.Role);
            completion?.TrySetResult((RaftOperationStatus.ConcurrentMembershipChange, range.Generation));
            return;
        }

        if (replica.Role == RaftReplicaRole.Voter)
        {
            // Placeholder voters do not count. The placement pass takes its candidates from the
            // roster voters, so a placeholder can be in a replica set, and a range whose only
            // voter replicas are placeholders has no copy of its data.
            int remainingVoters = range.Replicas.Count(r =>
                r.Role == RaftReplicaRole.Voter && r.Endpoint != endpoint && !configuration.IsPlaceholderVoter(r.Endpoint));
            if (remainingVoters < 1)
            {
                logger.LogError(
                    "TryRemoveReplica: Refusing to remove {Endpoint} from partition {Id} — would leave zero voter replicas that hold data",
                    endpoint, message.PartitionId);
                completion?.TrySetResult((RaftOperationStatus.InsufficientVoters, 0));
                return;
            }
        }

        // The fence guards the first commit of a removal (the quorum change). The re-drive of an
        // interrupted removal is deliberately exempt: its replica already left the quorum
        // denominator at the first commit, so the final drop changes no quorum, and gating it
        // would leave a Removing replica stranded whenever the range has no confirmable leader.
        if (replica.Role != RaftReplicaRole.Removing)
        {
            // A leader replica hands its leadership to another voter BEFORE the fence and before
            // its vote is discounted. Mandatory and confirmed, not best-effort: a removal that
            // goes ahead with the leader still leading ends, two commits later, with a range led
            // by a node that no longer hosts it, and quiesced followers that trust SWIM liveness
            // never notice (Kahuna 1.12.7 k8s-operator e2e: partition 3 unavailable for minutes
            // after its leader was trimmed). The old transfer ran on THIS node's replica and
            // discarded the status, so whenever the P0 leader did not itself lead the range it
            // answered NodeIsNotLeader and nothing moved, silently. The fence below then confirms
            // the leadership the range has after the hand-off.
            if (!await HandOffLeadershipIfLeaderAsync(range, endpoint, cancellationToken).ConfigureAwait(false))
            {
                completion?.TrySetResult((RaftOperationStatus.LeadershipNotConfirmed, range.Generation));
                return;
            }

            if (!await ConfirmPartitionLeadershipAsync(message.PartitionId, "TryRemoveReplica", endpoint, cancellationToken).ConfigureAwait(false))
            {
                completion?.TrySetResult((RaftOperationStatus.LeadershipNotConfirmed, range.Generation));
                return;
            }
        }

        // Phase 1: mark Removing (skipped when re-driving an interrupted removal).
        if (replica.Role != RaftReplicaRole.Removing)
        {
            range.Generation++;
            replica.Role = RaftReplicaRole.Removing;
            replica.SinceGeneration = range.Generation;
            map.MapVersion++;

            logger.LogInfoRemoveReplicaMarking(localEndpoint, message.PartitionId, endpoint, range.Generation);

            if (!await ReplicateMapAsync(map, completion, cancellationToken).ConfigureAwait(false))
                return;
        }

        // Phase 2: drop the replica entirely; the departing node drains and reclaims its WAL
        // when it applies this map.
        range.Generation++;
        range.Replicas.RemoveAll(r => r.Endpoint == endpoint);
        map.MapVersion++;

        logger.LogInfoRemoveReplicaDropped(localEndpoint, message.PartitionId, endpoint, range.Generation);

        if (await ReplicateMapAsync(map, completion, cancellationToken).ConfigureAwait(false))
            completion?.TrySetResult((RaftOperationStatus.Success, range.Generation));
    }

    /// <summary>
    /// Moves the leadership of <paramref name="range"/> off <paramref name="endpoint"/> when that
    /// replica leads it, and waits for the move to be confirmed. Returns true when the replica may
    /// be marked Removing: it did not lead, or it no longer does. Returns false — the caller then
    /// refuses the removal for this pass and the planner retries on the next — when no successor
    /// exists or the hand-off did not complete inside its bound.
    /// <para>Who leads is read from the hint first (the local belief for a hosted range, the
    /// gossiped load-report claim otherwise) and from the quorum-confirmed resolution when the
    /// hint is empty, so a missing hint cannot let a leader slip through unhanded. A hand-off that
    /// answers anything but Success is re-checked against the confirmed leader before it is called
    /// a failure: LeaderAlreadyElected and NodeIsNotLeader both mean the leadership already moved.</para>
    /// <para>The successor is the first voter SWIM considers alive, in endpoint order; the
    /// transfer itself validates the target further (a voter, caught up within one election
    /// timeout) and the leader balancer may move leadership again later.</para>
    /// </summary>
    private async Task<bool> HandOffLeadershipIfLeaderAsync(RaftPartitionRange range, string endpoint, CancellationToken cancellationToken)
    {
        int partitionId = range.PartitionId;

        string? leader = getPartitionLeader(partitionId);
        if (string.IsNullOrEmpty(leader))
            leader = await resolvePartitionLeader(partitionId, cancellationToken).ConfigureAwait(false);

        if (!string.Equals(leader, endpoint, StringComparison.Ordinal))
            return true;

        string? successor = range.Replicas
            .Where(r => r.Role == RaftReplicaRole.Voter && r.Endpoint != endpoint)
            .OrderBy(r => getNodeLiveness(r.Endpoint) == MemberLivenessState.Alive ? 0 : 1)
            .ThenBy(r => r.Endpoint, StringComparer.Ordinal)
            .Select(r => r.Endpoint)
            .FirstOrDefault();

        if (successor is null)
        {
            logger.LogWarning(
                "TryRemoveReplica: refusing to remove {Endpoint}, the leader of partition {Id}: no other voter can take the leadership",
                endpoint, partitionId);
            return false;
        }

        logger.LogInfoRemoveReplicaHandOff(localEndpoint, partitionId, endpoint, successor);

        global::Kommander.Diagnostics.ValueStopwatch stopwatch = global::Kommander.Diagnostics.ValueStopwatch.StartNew();
        RaftOperationStatus status;

        try
        {
            status = await handOffLeadership(partitionId, endpoint, successor, cancellationToken).ConfigureAwait(false);
        }
        catch (OperationCanceledException)
        {
            throw;
        }
        catch (Exception ex)
        {
            logger.LogWarning(
                "TryRemoveReplica: leadership hand-off of partition {Id} from {Endpoint} to {Successor} threw: {Message}",
                partitionId, endpoint, successor, ex.Message);
            status = RaftOperationStatus.Errored;
        }

        if (status != RaftOperationStatus.Success)
        {
            string? confirmed = null;

            try
            {
                confirmed = await resolvePartitionLeader(partitionId, cancellationToken).ConfigureAwait(false);
            }
            catch (OperationCanceledException)
            {
                throw;
            }
            catch (Exception)
            {
                // Unresolvable counts as not moved.
            }

            if (confirmed is null || string.Equals(confirmed, endpoint, StringComparison.Ordinal))
            {
                long failedAfterMs = stopwatch.GetElapsedMilliseconds();
                logger.LogWarningRemoveReplicaHandOffFailed(localEndpoint, partitionId, endpoint, successor, status, failedAfterMs);
                return false;
            }
        }

        long handedOffAfterMs = stopwatch.GetElapsedMilliseconds();
        logger.LogInfoRemoveReplicaHandOffDone(localEndpoint, partitionId, endpoint, successor, status, handedOffAfterMs);
        return true;
    }

    /// <summary>
    /// Sets the per-range replication-factor override. Bumps <c>MapVersion</c> only — placement
    /// and routing are unchanged until the controller acts on the new target, so the range's
    /// <c>Generation</c> (the consumer fence) is deliberately not invalidated.
    /// </summary>
    internal async Task TrySetReplicationFactor(RaftSystemRequest message, CancellationToken cancellationToken)
    {
        TaskCompletionSource<(RaftOperationStatus, long)>? completion = message.Completion;

        if (message.ReplicationFactorValue < 0)
        {
            completion?.TrySetResult((RaftOperationStatus.Errored, 0));
            return;
        }

        RaftPartitionMap? map = LoadMap();
        if (map is null)
        {
            completion?.TrySetResult((RaftOperationStatus.Errored, 0));
            return;
        }

        (RaftPartitionRange? range, RaftOperationStatus status) = ValidateRange(map, message.PartitionId, logger, "TrySetReplicationFactor");
        if (range is null)
        {
            completion?.TrySetResult((status, 0));
            return;
        }

        if (range.ReplicationFactor == message.ReplicationFactorValue)
        {
            completion?.TrySetResult((RaftOperationStatus.Success, range.Generation));
            return;
        }

        range.ReplicationFactor = message.ReplicationFactorValue;
        map.MapVersion++;

        if (await ReplicateMapAsync(map, completion, cancellationToken).ConfigureAwait(false))
        {
            completion?.TrySetResult((RaftOperationStatus.Success, range.Generation));

            // A new target creates placement work now — kick one pass instead of waiting up to
            // a full PlacementPassInterval. Safe self-enqueue: the coordinator channel is
            // unbounded, and the pass is idempotent and self-gates on P0 leadership.
            send(new RaftSystemRequest(RaftSystemRequestType.RunPlacementPass));
        }
    }

    // ── Placement controller ───────────────────────────────────────────────

    /// <summary>
    /// One P0 placement-controller pass. Always drives in-flight transitions to completion —
    /// re-issues the final drop for Removing replicas, promotes Learner replicas that have
    /// stayed within <see cref="RaftConfiguration.LearnerPromotionLag"/> for the stable window,
    /// and drops Learner replicas whose host is Leaving or gone from the committed roster —
    /// so a crash mid-move converges regardless of configuration. Rebalancing moves (repair
    /// under-replication, trim over-replication, spread skew) are planned by
    /// <see cref="PlacementPlanner"/> and dispatched only when
    /// <see cref="RaftConfiguration.EnablePlacementRebalancer"/> is on, bounded by the move and
    /// transfer caps.
    /// </summary>
    internal async Task RunPlacementPassAsync(CancellationToken cancellationToken)
    {
        if (!await amILeaderQuick(RaftSystemConfig.SystemPartition).ConfigureAwait(false))
        {
            _replicaCaughtUpSince.Clear();
            _learnerStalledSince.Clear();
            _legacyRangesRebalancerOffWarned = false;
            Diagnostics.KommanderMetrics.PlacementRangesAwaitingInitial = 0;
            return;
        }

        RaftPartitionMap? map = LoadMap();
        if (map is null)
            return;

        // Roster snapshot for this pass. Safe to read once: membership mutations run on the same
        // single-reader coordinator loop, so it cannot change underneath a pass.
        ClusterMembership roster = getMembership();

        // ── Decommission drain completion ──────────────────────────────────
        // A Leaving member whose endpoint no longer appears in any live range's replica set is
        // fully evacuated — commit its removal here. This makes the drain a property of
        // committed state rather than of a live waiter: a departing node that crashed (or a P0
        // leadership change) after Leaving committed still converges to removal on the next
        // pass. Same predicate as RaftManager.CommittedMapNamesLocalEndpoint (Removed ranges are
        // ignored) so the local waiter and this sweep can never disagree about "drained".
        // Deliberately BEFORE the placed.Count early-return: a cluster whose ranges never named
        // the leaver must still complete the removal. TryRemoveMember does not quorum-gate
        // non-Voter removals, and treats an already-absent member as success, so racing the
        // departing node's own RemoveMember is harmless.
        if (roster.MembershipVersion > 0)
        {
            foreach (ClusterMember member in roster.Members)
            {
                if (member.Role != ClusterMemberRole.Leaving)
                    continue;

                bool named = map.Partitions.Any(r =>
                    r.State != RaftPartitionState.Removed &&
                    r.Replicas.Any(x => x.Endpoint == member.Endpoint));

                if (!named)
                {
                    logger.LogInfoPlacementDrainComplete(localEndpoint, member.Endpoint);
                    send(new RaftSystemRequest(
                        RaftSystemRequestType.RemoveMember, member.Endpoint, member.NodeId, roster.MembershipVersion));
                }
            }
        }

        HashSet<string> leavingEndpoints = roster.Members
            .Where(m => m.Role == ClusterMemberRole.Leaving)
            .Select(m => m.Endpoint)
            .ToHashSet(StringComparer.Ordinal);

        List<RaftPartitionRange> placed = map.Partitions
            .Where(r => r.State == RaftPartitionState.Active && r.Replicas.Count > 0)
            .ToList();

        // ── Ranges awaiting initial placement ──────────────────────────────
        // Legacy full replication with a replication factor above 0: every roster voter hosts the
        // range and every node that joins adds one more copy. Nothing but this pass can give such
        // a range a replica set (AddReplica refuses an empty set by design, and the bootstrap and
        // split paths only ever produce one), so they are counted on every pass and converted
        // below once the rebalancer gate and the committed-roster gate pass. Counted BEFORE the
        // placed early-return: a cluster whose ranges are all legacy has nothing placed yet and
        // must still get here — that early return is what kept such a cluster legacy forever.
        List<RaftPartitionRange> awaiting = map.Partitions
            .Where(r => IsAwaitingInitialPlacement(r, configuration.ReplicationFactor))
            .OrderBy(r => r.PartitionId)
            .ToList();

        Diagnostics.KommanderMetrics.PlacementRangesAwaitingInitial = awaiting.Count;

        if (placed.Count == 0 && awaiting.Count == 0)
            return;

        int transitionalCount = 0;

        // ── Drive in-flight transitions ────────────────────────────────────
        foreach (RaftPartitionRange range in placed)
        {
            if (cancellationToken.IsCancellationRequested)
                return;

            RaftReplica? transitional = GetTransitionalReplica(range);
            if (transitional is null)
                continue;

            transitionalCount++;

            // Per-range fault isolation: the lag probes below do remote I/O and one failing
            // range must not abort the whole pass — before this guard a single throwing range
            // starved every other range's transition re-drive and all planning, every tick,
            // for as long as the range stayed transitional (the P0-leader-does-not-host-the-
            // range incident). Log, skip the range, and let the next pass retry it.
            try
            {
                if (transitional.Role == RaftReplicaRole.Removing)
                {
                    // Crash-recovery re-drive: finish the interrupted two-commit removal.
                    send(new RaftSystemRequest(
                        RaftSystemRequestType.RemoveReplica, range.PartitionId, transitional.Endpoint, transitional.NodeId));
                    continue;
                }

                // A learner replica sitting ON a draining node is work the drain would immediately
                // undo: promoting it makes the leaver a voter of this range, which the next pass
                // then has to evacuate again. Drop it instead — the range returns to its
                // pre-transfer replica set and the planner re-targets a survivor.
                //
                // A learner whose host is no longer in the committed roster at all (evicted, or
                // removed while the add was in flight) gets the same treatment: its lag probe can
                // never answer and TryAddReplica would refuse it today, so leaving it in place
                // keeps the range transitional across every future pass — the same closed loop as
                // the never-promoted learner, with no exit but a drain timeout. Dropping a Learner
                // never touches the quorum denominator, so this is always safe.
                bool learnerHostGone = roster.MembershipVersion > 0 &&
                    roster.Members.All(m => m.Endpoint != transitional.Endpoint);

                if (learnerHostGone || leavingEndpoints.Contains(transitional.Endpoint))
                {
                    if (learnerHostGone)
                        logger.LogInfoPlacementLearnerHostGone(localEndpoint, transitional.Endpoint, range.PartitionId);

                    _replicaCaughtUpSince.Remove((range.PartitionId, transitional.Endpoint));
                    _learnerStalledSince.Remove((range.PartitionId, transitional.Endpoint));
                    send(new RaftSystemRequest(
                        RaftSystemRequestType.RemoveReplica, range.PartitionId, transitional.Endpoint, transitional.NodeId));
                    continue;
                }

                // Learner: promote once caught up for the stable window.
                (int, string) key = (range.PartitionId, transitional.Endpoint);
                DateTimeOffset now = DateTimeOffset.UtcNow;

                LearnerLagVerdict verdict = await IsLearnerCaughtUp(range.PartitionId, transitional.Endpoint, roster, cancellationToken).ConfigureAwait(false);
                if (verdict.CaughtUp)
                {
                    _learnerStalledSince.Remove(key);

                    if (!_replicaCaughtUpSince.TryGetValue(key, out DateTimeOffset since))
                        _replicaCaughtUpSince[key] = now;
                    else if (now - since >= configuration.LearnerPromotionStableWindow)
                    {
                        _replicaCaughtUpSince.Remove(key);
                        send(new RaftSystemRequest(
                            RaftSystemRequestType.PromoteReplica, range.PartitionId, transitional.Endpoint, transitional.NodeId));
                    }
                }
                else
                {
                    _replicaCaughtUpSince.Remove(key);
                    NoteLearnerNotPromotable(key, now, verdict.Reason);
                }
            }
            catch (Exception ex) when (ex is not OperationCanceledException)
            {
                logger.LogWarning(
                    "RunPlacementPass: skipping partition {Id} this pass — transition drive failed for {Endpoint}: {Message}",
                    range.PartitionId, transitional.Endpoint, ex.Message);
            }
        }

        // ── Plan rebalancing moves ─────────────────────────────────────────
        if (!configuration.EnablePlacementRebalancer)
        {
            // Converting a legacy range ends with copies being removed (the trim to RF), which is
            // exactly what the rebalancer switch exists to authorize — so with it off the ranges
            // stay legacy, and the operator is told once per P0 leadership why the copies keep
            // multiplying, instead of a Warning every tick.
            if (awaiting.Count > 0 && !_legacyRangesRebalancerOffWarned)
            {
                _legacyRangesRebalancerOffWarned = true;
                logger.LogWarningPlacementLegacyRangesRebalancerOff(localEndpoint, awaiting.Count);
            }

            return;
        }

        if (roster.MembershipVersion == 0)
            return;

        // ── Initial placement of legacy ranges ─────────────────────────────
        if (awaiting.Count > 0)
        {
            if (!await AssignInitialPlacementAsync(map, awaiting, roster, cancellationToken).ConfigureAwait(false))
                return; // the commit failed; the next pass retries from the committed map

            // The commit mutated `map` in place and `map` is now the committed map: re-derive the
            // placeable set so the planner can start trimming the converted ranges in this same
            // pass instead of waiting a full interval. The trim requests below reload the map
            // from the committed configuration, so they see the conversion too.
            placed = map.Partitions
                .Where(r => r.State == RaftPartitionState.Active && r.Replicas.Count > 0)
                .ToList();

            Diagnostics.KommanderMetrics.PlacementRangesAwaitingInitial =
                map.Partitions.Count(r => IsAwaitingInitialPlacement(r, configuration.ReplicationFactor));
        }

        List<CandidateNode> candidates = roster.Members
            .Where(m => m.Role == ClusterMemberRole.Voter)
            .Select(m => new CandidateNode
            {
                Endpoint = m.Endpoint,
                NodeId = m.NodeId,
                Alive = m.Endpoint == localEndpoint || getNodeLiveness(m.Endpoint) == MemberLivenessState.Alive,
                // Remote zones come from each node's gossiped load report (the committed roster
                // carries no zone); best-effort — a node that never reported has a null zone and
                // simply doesn't participate in the zone-spread tiebreak.
                Zone = m.Endpoint == localEndpoint ? configuration.Zone : getNodeZone(m.Endpoint)
            })
            .ToList();

        PlacementView view = new()
        {
            Ranges = placed.Select(r => new RangePlacement
            {
                PartitionId = r.PartitionId,
                ReplicationFactor = r.ReplicationFactor > 0 ? r.ReplicationFactor : configuration.ReplicationFactor,
                VoterEndpoints = r.Replicas.Where(x => x.Role == RaftReplicaRole.Voter).Select(x => x.Endpoint).ToList(),
                LearnerEndpoints = r.Replicas.Where(x => x.Role == RaftReplicaRole.Learner).Select(x => x.Endpoint).ToList(),
                HasTransitionalReplica = GetTransitionalReplica(r) is not null,
                LeaderEndpoint = getPartitionLeader(r.PartitionId)
            }).ToList(),
            Nodes = candidates,
            ReplicaCountDeadband = configuration.ReplicaCountDeadband,
            MaxMoves = configuration.MaxReplicaMovesPerPass,
            // Every in-flight transitional counts against both budgets — a transfer consumes
            // bandwidth regardless of which class initiated it — so total in-flight transitions
            // stay bounded by max(MaxConcurrentReplicaRepairs, MaxConcurrentReplicaTransfers).
            TransferBudget = Math.Max(0, configuration.MaxConcurrentReplicaTransfers - transitionalCount),
            RepairBudget = Math.Max(0, configuration.MaxConcurrentReplicaRepairs - transitionalCount)
        };

        foreach (PlacementMove move in PlacementPlanner.Plan(view))
        {
            int nodeId = roster.Members.FirstOrDefault(m => m.Endpoint == move.Endpoint)?.NodeId ?? 0;

            logger.LogInfoPlacementMove(localEndpoint, move.Kind, move.PartitionId, move.Endpoint);

            send(new RaftSystemRequest(
                move.Kind == PlacementMoveKind.AddReplica
                    ? RaftSystemRequestType.AddReplica
                    : RaftSystemRequestType.RemoveReplica,
                move.PartitionId, move.Endpoint, nodeId));
        }
    }

    /// <summary>
    /// True for a range that still runs legacy full replication although a replication factor
    /// applies to it: <see cref="RaftPartitionState.Active"/>, an empty replica set, and an
    /// effective factor (the per-range override, else <paramref name="globalReplicationFactor"/>)
    /// above 0. Every roster voter hosts such a range and every node that joins adds one more
    /// copy. It is the shape <see cref="RunPlacementPassAsync"/> converts and
    /// <see cref="IRaft.GetPartitionsAwaitingPlacement"/> reports — one predicate, so the pass
    /// and the operator's view can never disagree. A factor of 0 is full replication by choice,
    /// not a range waiting for placement.
    /// </summary>
    internal static bool IsAwaitingInitialPlacement(RaftPartitionRange range, int globalReplicationFactor) =>
        range.State == RaftPartitionState.Active
        && range.Replicas.Count == 0
        && (range.ReplicationFactor > 0 ? range.ReplicationFactor : globalReplicationFactor) > 0;

    /// <summary>
    /// Gives the first <see cref="RaftConfiguration.MaxReplicaMovesPerPass"/> ranges of
    /// <paramref name="awaiting"/> (legacy full replication: empty replica set, effective RF above
    /// 0) an explicit replica set in ONE committed map mutation: every current roster
    /// <see cref="ClusterMemberRole.Voter"/>, each as a <see cref="RaftReplicaRole.Voter"/>, alive
    /// or not. Returns false only when that commit failed; the next pass retries from the
    /// committed map.
    /// <para>
    /// <b>Why all voters, not RF of them.</b> A legacy range's quorum already <i>is</i> the roster's
    /// voter set (<c>PartitionRoutingTable.IsPartitionVoter</c> falls back to it), so this commit
    /// changes no quorum anywhere: a node that applied the new map and a node that has not yet
    /// agree on the voter set, and no election inside the apply window can produce two disjoint
    /// majorities. A one-shot cut to RF voters has no such guarantee — with 5 voters and RF 3 a
    /// majority of the new set (2) and a majority of the old one (3) can be disjoint, so a leader
    /// crash inside the window can elect, from the new set, a leader that lacks entries the old
    /// set acknowledged. Choosing only "caught-up" voters does not close that gap: catch-up is
    /// measured once while writes keep landing, and quorum overlap is the only argument that
    /// holds under concurrency. The shrink to RF is therefore left to the ordinary trim path,
    /// which removes one voter per commit behind the leadership fence and the leader hand-off —
    /// the discipline every other placement change already obeys.
    /// </para>
    /// <para>
    /// Because the quorum is unchanged, the per-partition fence
    /// (<see cref="ConfirmPartitionLeadershipAsync"/>) is deliberately not consulted here: it
    /// guards quorum changes, and one read-index round per legacy range would let a single
    /// unreachable range block the conversion of every other one. What does change is the
    /// hosting set: roster members that are not Voters (Learner, Leaving) stop hosting the
    /// converted ranges, which is the placed-model contract — a learner is placed onto ranges by
    /// the planner once it is a voter, and a leaver is being evacuated. Dead Voters are kept on
    /// purpose: dropping one would be a quorum change. A range whose current leader is not in
    /// the set (a Leaving node that still leads) gets a best-effort leadership hand-off first so
    /// the un-host costs one transfer rather than one election.
    /// </para>
    /// <para>
    /// Rate: lowest partition id first, at most <see cref="RaftConfiguration.MaxReplicaMovesPerPass"/>
    /// ranges per pass in one commit, so a cluster with many ranges converts gradually and the
    /// generation bump (which fences in-flight proposals) is spread over passes. The trims that
    /// follow are paced by the planner's own budgets.
    /// </para>
    /// </summary>
    private async Task<bool> AssignInitialPlacementAsync(
        RaftPartitionMap map,
        List<RaftPartitionRange> awaiting,
        ClusterMembership roster,
        CancellationToken cancellationToken)
    {
        List<ClusterMember> voters = roster.Members
            .Where(m => m.Role == ClusterMemberRole.Voter)
            .OrderBy(m => m.Endpoint, StringComparer.Ordinal)
            .ToList();

        if (voters.Count == 0)
        {
            logger.LogWarning(
                "RunPlacementPass: {Count} range(s) await initial placement but the committed roster has no Voter; nothing to assign",
                awaiting.Count);
            return true;
        }

        int budget = Math.Min(awaiting.Count, Math.Max(0, configuration.MaxReplicaMovesPerPass));
        if (budget == 0)
            return true;

        string endpoints = string.Join(",", voters.Select(v => v.Endpoint));

        foreach (RaftPartitionRange range in awaiting.Take(budget))
        {
            string? leader = getPartitionLeader(range.PartitionId);
            if (!string.IsNullOrEmpty(leader) && voters.All(v => v.Endpoint != leader))
            {
                string? successor = voters
                    .OrderByDescending(v => v.Endpoint == localEndpoint || getNodeLiveness(v.Endpoint) == MemberLivenessState.Alive)
                    .ThenBy(v => v.Endpoint, StringComparer.Ordinal)
                    .Select(v => v.Endpoint)
                    .FirstOrDefault();

                if (successor is not null)
                {
                    // Best-effort here, unlike the leader-replica removal: the conversion commits
                    // the full voter set either way, and a leader outside that set is then no peer
                    // of the range — its followers treat that as a vacancy and elect (see
                    // ElectionCoordinator.ExpectedLeaderLeftTheRange). The attempt is capped so a
                    // leader that cannot hand off does not hold the coordinator loop for the full
                    // hand-off bound on every converted range. The outcome is logged either way.
                    using CancellationTokenSource capped = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
                    capped.CancelAfter(TimeSpan.FromMilliseconds(Math.Clamp(configuration.EndElectionTimeout * 2, 1_000, 3_000)));

                    try
                    {
                        RaftOperationStatus status = await handOffLeadership(range.PartitionId, leader, successor, capped.Token).ConfigureAwait(false);
                        if (status != RaftOperationStatus.Success)
                            logger.LogWarning(
                                "RunPlacementPass: leadership transfer of partition {Id} away from non-voter {Endpoint} to {Successor} before initial placement answered {Status}",
                                range.PartitionId, leader, successor, status);
                    }
                    catch (OperationCanceledException) when (!cancellationToken.IsCancellationRequested)
                    {
                        logger.LogWarning(
                            "RunPlacementPass: leadership transfer of partition {Id} away from non-voter {Endpoint} to {Successor} before initial placement did not complete within its cap",
                            range.PartitionId, leader, successor);
                    }
                    catch (Exception ex) when (ex is not OperationCanceledException)
                    {
                        logger.LogWarning(
                            "RunPlacementPass: leadership transfer of partition {Id} away from non-voter {Endpoint} before initial placement failed: {Message}",
                            range.PartitionId, leader, ex.Message);
                    }
                }
            }

            range.Generation++;
            range.Replicas = voters
                .Select(v => new RaftReplica
                {
                    Endpoint = v.Endpoint,
                    NodeId = v.NodeId,
                    Role = RaftReplicaRole.Voter,
                    SinceGeneration = range.Generation
                })
                .ToList();

            logger.LogInfoPlacementInitialAssignment(localEndpoint, range.PartitionId, endpoints, range.Generation);
        }

        map.MapVersion++;

        if (!await ReplicateMapAsync(map, null, cancellationToken).ConfigureAwait(false))
            return false;

        Diagnostics.KommanderMetrics.PlacementInitialAssignmentsTotal.Add(budget);
        return true;
    }

    /// <summary>
    /// Records one not-promotable observation of a learner: a Debug line every pass with the
    /// failed check, and one Warning per stall episode once the learner has been continuously
    /// not promotable for <see cref="RaftConfiguration.LearnerPromotionStallWarningAfter"/>.
    /// The episode starts at the first not-promotable pass and ends when the pass observes the
    /// learner caught up (the caller drops the entry). Diagnostic only.
    /// </summary>
    private void NoteLearnerNotPromotable((int PartitionId, string Endpoint) key, DateTimeOffset now, string reason)
    {
        logger.LogDebugPlacementLearnerNotPromotable(localEndpoint, key.Endpoint, key.PartitionId, reason);

        if (!_learnerStalledSince.TryGetValue(key, out (DateTimeOffset Since, bool Warned) stall))
        {
            _learnerStalledSince[key] = (now, false);
            return;
        }

        if (stall.Warned)
            return;

        TimeSpan stalledFor = now - stall.Since;
        if (stalledFor < configuration.LearnerPromotionStallWarningAfter)
            return;

        logger.LogWarningPlacementLearnerStalled(localEndpoint, key.Endpoint, key.PartitionId, stalledFor.TotalSeconds, reason);
        _learnerStalledSince[key] = (stall.Since, true);
    }

    /// <summary>
    /// Outcome of one learner-lag measurement: whether the learner is within
    /// <see cref="RaftConfiguration.LearnerPromotionLag"/> of its leader, and when it is not, the
    /// check that failed, in words. The reason is what the pass logs — before it existed a learner
    /// that was never promoted produced no log line at all.
    /// </summary>
    internal readonly record struct LearnerLagVerdict(bool CaughtUp, string Reason)
    {
        internal static LearnerLagVerdict Yes => new(true, "");
        internal static LearnerLagVerdict No(string reason) => new(false, reason);
    }

    /// <summary>
    /// One probe of a range leader's follower-progress table: the leader's own committed index
    /// and the learner's reported frontier. <see cref="Failure"/> is non-null when the probe did
    /// not produce a usable pair — the leader did not answer, answered a negative index (a node
    /// that does not lead the range answers its demoted frontier, −1), or has never heard from
    /// the learner — and is the caller's cue to try another leader source.
    /// </summary>
    private readonly record struct LeaderProbe(long LeaderCommitted, long LearnerCommitted, string? Failure);

    /// <summary>
    /// Measures the learner replica's commit lag on its range, from the range leader's
    /// follower-progress table (directly when this node leads the range, via
    /// <c>GetRemoteFollowerLag</c> otherwise). The remote branch is the <b>normal</b> case
    /// under per-partition placement — the P0 leader usually does not host the range it is
    /// repairing. Its leader comes from two sources, tried in order:
    /// <list type="number">
    ///   <item>The gossiped leader hint (<c>getPartitionLeader</c>): cheap, usually right, and
    ///   the only leader source the pass had until 2026-10-09.</item>
    ///   <item>A quorum-confirmed leader resolved through a read-index round over the range's
    ///   voters (<c>resolvePartitionLeader</c>), used when the hint is empty or the node it
    ///   names does not answer the probe. The hint is reduced from load reports and goes empty
    ///   for every range a node leads when that node's reports stop being accepted — which is
    ///   exactly what happened after a range leader restarted (Kahuna RF 1 nightly: three
    ///   caught-up learners stuck for 70–150 s with no log line). Trusting the hint alone made
    ///   promotion hostage to gossip bookkeeping; the read-index answer is proof of current
    ///   leadership, so this fallback is authoritative whenever it answers.</item>
    /// </list>
    /// Returns a verdict carrying the failed check so the pass can log it. Unlike the roster
    /// promotion driver, a null learner index counts as <b>not caught up</b>: under
    /// per-partition placement the learner is explicitly expected to ack this range, so "never
    /// acked" means replication has not reached it yet — the expected-partition-set distinction
    /// the join-all model couldn't make.
    /// <para>
    /// A range leader that is <b>not a roster member</b> is named as such in the verdict instead
    /// of being probed: an evicted node that still leads a range never receives the P0 entries
    /// that would install the learner into its peer set, so the learner can never be fed and the
    /// move cannot progress until that node rejoins (its auto-rejoin) or steps down. Before this
    /// the stall logged only "has never received an ack from the learner", which hid the evicted
    /// leader behind the learner (Kahuna nightly, 2026-10-11).
    /// </para>
    /// </summary>
    private async Task<LearnerLagVerdict> IsLearnerCaughtUp(int partitionId, string endpoint, ClusterMembership roster, CancellationToken cancellationToken)
    {
        long leaderCommitted;
        long learnerCommitted;

        // The hosted gate must come first: AmILeaderQuick throws the typed
        // PartitionNotHostedException for a range this node does not host — calling it blind
        // here wedged every pass that had a learner on a non-hosted range (the normal case
        // for the P0 controller), leaving the remote-lag branch below dead code exactly when
        // it was needed.
        if (hostsPartition(partitionId) && await amILeaderQuick(partitionId).ConfigureAwait(false))
        {
            long? own = await getFollowerCommitted(partitionId, localEndpoint).ConfigureAwait(false);
            if (own is null or < 0)
                return LearnerLagVerdict.No("local leader has no committed frontier yet");

            long? learner = await getFollowerCommitted(partitionId, endpoint).ConfigureAwait(false);
            if (learner is null)
                return LearnerLagVerdict.No("local leader has never received an ack from the learner");

            leaderCommitted = own.Value;
            learnerCommitted = learner.Value;
        }
        else
        {
            string? hint = getPartitionLeader(partitionId);
            string? hintFailure = string.IsNullOrEmpty(hint) ? "no gossiped leader hint"
                : IsNotRosterMember(roster, hint!) ? $"hinted leader {hint} is not a roster member"
                : null;

            LeaderProbe probe = default;
            if (hintFailure is null)
            {
                probe = await ProbeLeader(hint!, partitionId, endpoint).ConfigureAwait(false);
                hintFailure = probe.Failure is null ? null : $"hinted leader {hint}: {probe.Failure}";
            }

            if (hintFailure is not null)
            {
                string? resolved = await resolvePartitionLeader(partitionId, cancellationToken).ConfigureAwait(false);
                if (string.IsNullOrEmpty(resolved))
                    return LearnerLagVerdict.No($"{hintFailure}; no voter of the range confirmed leadership through a read-index round");

                logger.LogDebugPlacementLeaderResolvedByReadIndex(localEndpoint, partitionId, hint ?? "", hintFailure, resolved);

                if (IsNotRosterMember(roster, resolved))
                    return LearnerLagVerdict.No($"{hintFailure}; confirmed leader {resolved} is not a roster member (evicted or removed while still leading the range) and cannot feed the learner until it rejoins or steps down");

                if (resolved == hint)
                    return LearnerLagVerdict.No($"{hintFailure} (read-index round confirmed the same node)");

                probe = resolved == localEndpoint
                    ? await ProbeLocalLeader(partitionId, endpoint).ConfigureAwait(false)
                    : await ProbeLeader(resolved, partitionId, endpoint).ConfigureAwait(false);

                if (probe.Failure is not null)
                    return LearnerLagVerdict.No($"{hintFailure}; confirmed leader {resolved}: {probe.Failure}");
            }

            leaderCommitted = probe.LeaderCommitted;
            learnerCommitted = probe.LearnerCommitted;
        }

        long lag = leaderCommitted - learnerCommitted;
        return lag <= configuration.LearnerPromotionLag
            ? LearnerLagVerdict.Yes
            : LearnerLagVerdict.No($"lag {lag} (leader {leaderCommitted}, learner {learnerCommitted}) exceeds LearnerPromotionLag {configuration.LearnerPromotionLag}");
    }

    /// <summary>
    /// True when <paramref name="endpoint"/> is absent from a committed (version &gt; 0) roster.
    /// The pre-seed roster (version 0) names nobody and must not flag every leader as evicted.
    /// </summary>
    private static bool IsNotRosterMember(ClusterMembership roster, string endpoint) =>
        roster.MembershipVersion > 0 && roster.Members.All(m => m.Endpoint != endpoint);

    /// <summary>
    /// Asks <paramref name="leaderEndpoint"/>, over the transport, for its own committed index and
    /// for the learner's frontier on the range. Both come from the same node so the lag is
    /// measured against one consistent progress table.
    /// </summary>
    private async Task<LeaderProbe> ProbeLeader(string leaderEndpoint, int partitionId, string learnerEndpoint)
    {
        RaftNode leaderNode = new(leaderEndpoint);

        long? leaderCommitted = await getRemoteFollowerLag(leaderNode, partitionId, leaderEndpoint).ConfigureAwait(false);
        if (leaderCommitted is null)
            return new LeaderProbe(0, 0, "did not answer the committed-index probe");
        if (leaderCommitted.Value < 0)
            return new LeaderProbe(0, 0, $"answered committed index {leaderCommitted.Value} (not leading the range)");

        long? learnerCommitted = await getRemoteFollowerLag(leaderNode, partitionId, learnerEndpoint).ConfigureAwait(false);
        if (learnerCommitted is null)
            return new LeaderProbe(0, 0, "has never received an ack from the learner");

        return new LeaderProbe(leaderCommitted.Value, learnerCommitted.Value, null);
    }

    /// <summary>
    /// The local-table twin of <see cref="ProbeLeader"/>, for the rare case where the read-index
    /// fallback names this node (it leads the range, but the hosted fast path did not see it).
    /// </summary>
    private async Task<LeaderProbe> ProbeLocalLeader(int partitionId, string learnerEndpoint)
    {
        long? own = await getFollowerCommitted(partitionId, localEndpoint).ConfigureAwait(false);
        if (own is null or < 0)
            return new LeaderProbe(0, 0, "has no committed frontier yet");

        long? learner = await getFollowerCommitted(partitionId, learnerEndpoint).ConfigureAwait(false);
        if (learner is null)
            return new LeaderProbe(0, 0, "has never received an ack from the learner");

        return new LeaderProbe(own.Value, learner.Value, null);
    }
}
