
using System.Collections.Concurrent;
using System.Text.Json;
using System.Threading.Channels;
using Kommander.System.Protos;
using Google.Protobuf;
using Kommander.Data;
using Kommander.Logging;
using Microsoft.Extensions.Logging;
using Kommander.Discovery;
using Kommander.Support.Parallelization;
using Kommander.Time;

namespace Kommander.System;

/// <summary>
/// Non-actor replacement for <c>RaftSystemActor</c>.  Owns a single-consumer
/// <see cref="Channel{T}"/> so all system-partition events are processed serially
/// without any Nixie dependency.
/// </summary>
internal sealed class RaftSystemCoordinator : IDisposable
{
    private const int MaxRetries = 10;

    // ConcurrentDictionary, not Dictionary: all writes happen on the coordinator loop, but
    // GetCheckpointSnapshotPayload enumerates it from the partition-executor thread when a P0
    // checkpoint is proposed, so reads must be safe against a concurrent loop-side mutation.
    private readonly ConcurrentDictionary<string, string> systemConfiguration = new();

    /// <summary>
    /// Highest system-partition log index whose entry is installed in <see cref="systemConfiguration"/>,
    /// or -1 before the first one. Touched only on the coordinator loop.
    /// <para>
    /// Two deliveries install every entry this node commits: the handler writes the entry into
    /// <see cref="systemConfiguration"/> as soon as its proposal commits, and the log applicator
    /// delivers the same entry again as a <see cref="RaftSystemRequestType.ConfigReplicated"/>
    /// request. A handler can hold the loop for a long time (a leadership confirmation under a
    /// network partition), so that second delivery can land after later entries were installed.
    /// Installing it then regresses the local map, and the next handler rewrites the whole map from
    /// the stale base, discarding every entry committed in between — a partition tombstone among
    /// them, which is how a spent partition id got a second life. Every install therefore checks
    /// the entry's index against this one and a delivery at or below it is ignored.
    /// </para>
    /// </summary>
    private long appliedSystemLogIndex = -1;

    /// <summary>
    /// Committed system entries waiting to be installed, in the order the log applicator (or WAL
    /// replay) delivered them. <see cref="Send"/> puts every
    /// <see cref="RaftSystemRequestType.ConfigReplicated"/>, <see cref="RaftSystemRequestType.ConfigRestored"/>
    /// and <see cref="RaftSystemRequestType.ConfigCheckpointRestored"/> request here as well as on
    /// the channel; the channel copy only wakes the loop.
    /// <para>
    /// A committed entry must not wait behind handler requests. The loop is single-reader FIFO and a
    /// handler can hold it for a long time; on 2026-10-16 a <c>TryAddReplica</c> held it for 75 s on
    /// a remote read-index call while the node lost P0 leadership, another leader committed eleven
    /// map entries, and the node won P0 back. The placement passes queued during the wait then ran
    /// as leader on the old map and committed it over the eleven entries, which the in-order guard
    /// then (correctly) refused to install. Installing this queue before every handler dispatch, and
    /// again inside <see cref="Replicate"/>, keeps a handler from starting, or proposing, on a map
    /// that the log has already moved past.
    /// </para>
    /// </summary>
    private readonly ConcurrentQueue<RaftSystemRequest> _committedDeliveries = new();

    /// <summary>
    /// Number of committed deliveries installed so far (deliveries skipped as already installed do
    /// not count). Touched only on the coordinator loop.
    /// </summary>
    private long _installedDeliveries;

    /// <summary>
    /// <see cref="_installedDeliveries"/> when the request now being processed was dispatched. Set
    /// only at dispatch, so a refusal holds for the rest of the dispatch. The
    /// <see cref="Replicate"/> fence compares the two: a difference means the handler built its
    /// write from a state that a committed entry has since replaced.
    /// </summary>
    private long _installedDeliveriesAtDispatch;

    private readonly RaftManager manager;

    private readonly ILogger<IRaft> logger;

    private string? leaderNode;

    private readonly Channel<RaftSystemRequest> _channel =
        Channel.CreateUnbounded<RaftSystemRequest>(new UnboundedChannelOptions
        {
            SingleReader = true,
            SingleWriter = false,
            AllowSynchronousContinuations = false
        });

    private readonly CancellationTokenSource _cts = new();
    private readonly Task _loop;

    // ── Test injection points ──────────────────────────────────────────────
    // Null in production. Tests set these to intercept replication and partition
    // activation without requiring a real Raft quorum or system partition.
    internal Func<string, byte[], bool, CancellationToken, Task<RaftReplicationResult>>? ReplicateOverride;
    internal Action<List<RaftPartitionRange>>? StartPartitionsOverride;

    /// <summary>
    /// Test hook for the membership fence of replica-set changes
    /// (<see cref="ConfirmPartitionLeadershipAsync"/>). When set, replaces the quorum-confirmed
    /// leadership check of the target partition so placement tests can run without a live Raft
    /// quorum, or make the fence refuse deterministically.
    /// </summary>
    internal Func<int, CancellationToken, Task<bool>>? ConfirmPartitionLeadershipOverride;

    /// <summary>
    /// Test hook for <see cref="ResolvePartitionLeaderAsync"/>, the confirmed-leader fallback the
    /// placement pass uses when the gossiped leader hint is empty or does not answer. When set,
    /// replaces the read-index scan over the range's voters so a unit test can name the leader
    /// without a live Raft quorum. Independent of <see cref="ConfirmPartitionLeadershipOverride"/>:
    /// tests that only grant the membership fence keep the real (and, without registered peers,
    /// empty) resolution.
    /// </summary>
    internal Func<int, CancellationToken, Task<string?>>? ResolvePartitionLeaderOverride;

    /// <summary>
    /// Test hook for <see cref="HandOffPartitionLeadershipAsync"/>, the confirmed leadership
    /// hand-off a leader replica's removal performs first. When set, replaces the transfer and its
    /// confirmation; a hook that answers Success without moving anything reproduces the pre-fix
    /// removal of a leader that is still leading. <see cref="HandOffPartitionLeadershipCoreAsync"/>
    /// stays reachable so a hook can observe the real outcome.
    /// </summary>
    internal Func<int, string, string, CancellationToken, Task<RaftOperationStatus>>? HandOffPartitionLeadershipOverride;

    /// <summary>
    /// Test hook called when a <see cref="RaftSystemRequestType.LeaderChanged"/> request is
    /// dispatched, with the leader it names and <see cref="appliedSystemLogIndex"/> at that
    /// moment. Pins the ordering the stale-base fence relies on: a new P0 leader has installed
    /// every system entry committed before its term when it learns it leads.
    /// </summary>
    internal Action<string?, long>? LeaderChangedForTest;

    /// <summary>
    /// Test hook called at the start of <see cref="Replicate"/>, before the stale-base fence. Lets a test deliver a committed entry at the exact point where a
    /// handler that never waits (a Phase 2 commit, the initial-map re-assert) can still meet one.
    /// </summary>
    internal Action? BeforeReplicateForTest;

    /// <summary>
    /// Test hook for <see cref="ReplicateCheckpointForPartition"/>.
    /// When set, replaces the call to <see cref="RaftManager.ReplicateCheckpoint"/> so unit
    /// tests can assert checkpoint replication without a live Raft quorum.
    /// </summary>
    internal Func<int, CancellationToken, Task<RaftReplicationResult>>? ReplicateCheckpointOverride;

    /// <summary>
    /// Delay between replication retries. Defaults to 5 seconds in production;
    /// tests set this to <see cref="TimeSpan.Zero"/> for fast retry cycles.
    /// </summary>
    internal TimeSpan RetryDelay = TimeSpan.FromSeconds(5);

    // Queue of drain sentinels.  Each DrainAsync() call enqueues one TCS here
    // and sends a DrainSentinel request; the loop completes it in FIFO order.
    private readonly ConcurrentQueue<TaskCompletionSource> _drainQueue = new();

    // ── Load-report store ──────────────────────────────────────────────────
    // All writes and internal reads are exclusive to the single-consumer loop.
    // GetLoadReports() copies a snapshot for external callers on other threads.
    // Assigned in the constructor so receipt stamping reads the configured tick source.
    private readonly LoadReportStore _loadReportStore;

    // ── Balancer controller ────────────────────────────────────────────────
    // Cooldown/outstanding tables owned by LeaderBalancer; initialized in constructor.
    private readonly LeaderBalancer _leaderBalancer;

    // ── Membership state ───────────────────────────────────────────────────
    // Cached view of the committed roster.  Only updated from within the single-
    // consumer loop so no locking is required.
    private ClusterMembership _cachedMembership = new() { MembershipVersion = 0, Members = [] };

    // The single-consumer channel loop already serialises membership changes: Receive
    // is awaited to completion before the next message is dequeued, so two changes can
    // never interleave through the normal path.  This flag is belt-and-suspenders for
    // code paths that bypass the loop (e.g. the MembershipChangePendingForTest hook)
    // and as a test affordance to simulate an in-flight change.
    private bool _membershipChangePending;

    /// <summary>Test hook — lets tests inject the pending-change flag directly.</summary>
    internal bool MembershipChangePendingForTest
    {
        get => _membershipChangePending;
        set => _membershipChangePending = value;
    }

    // ── Partition map and split/merge collaborators ────────────────────────
    private readonly SplitMergeController _splitMerge;
    private readonly PartitionMapService _partitionMap;
    private readonly ReplicaPlacementService _replicaPlacement;

    // Exposed so tests can await clean loop exit after Stop().
    internal Task LoopTask => _loop;

    public RaftSystemCoordinator(RaftManager manager, ILogger<IRaft> logger)
    {
        this.manager = manager;
        this.logger = logger;

        _loadReportStore = new LoadReportStore(
            () => manager.Configuration.TickSource.GetTimestamp(),
            manager.Configuration.LeaderBalancerReportTtl);

        _leaderBalancer = new LeaderBalancer(
            _loadReportStore,
            () => leaderNode,
            GetMembership,
            () => manager.HybridLogicalClock.TrySendOrLocalEvent(manager.LocalNodeId),
            () => manager.WalAdapter.GetCurrentTerm(RaftSystemConfig.SystemPartition),
            systemConfiguration,
            manager.SendTransferLeadershipSuggestion,
            manager.Liveness,
            endpoint => manager.ClockMonitor.CannotLeadUnderLimit(endpoint),
            manager.Configuration,
            manager.LocalEndpoint,
            logger);

        PartitionCountLimit partitionCountLimit = new(manager.Configuration.MaxPartitions, logger);

        _splitMerge = new SplitMergeController(
            systemConfiguration,
            Replicate,
            ReplicateCheckpointForPartition,
            Send,
            StartPartitions,
            () => manager.StateMachineTransfer,
            partitionId => manager.WalAdapter.GetMaxLog(partitionId),
            partitionId => manager.Partitions.TryGetValue(partitionId, out RaftPartition? p) ? p : null,
            manager.RemovePartition,
            partitionId => { manager.WalAdapter.DeletePartitionWAL(partitionId); },
            () => RetryDelay,
            MaxRetries,
            partitionCountLimit,
            logger);

        _partitionMap = new PartitionMapService(
            systemConfiguration,
            Replicate,
            Send,
            StartPartitions,
            partitionId => manager.WalAdapter.DeletePartitionWAL(partitionId),
            manager.HoldsPartitionResources,
            partitionId => manager.Partitions.TryGetValue(partitionId, out RaftPartition? p) ? p : null,
            manager.RemovePartition,
            manager.Configuration.InitialPartitions,
            manager.Configuration,
            () => manager.Discovery.GetNodes(),
            manager.LocalEndpoint,
            manager.LocalNodeId,
            TrySeedInitialMembership,
            GetMembership,
            GetNodeZone,
            endpoint => manager.Liveness.GetState(endpoint),
            _splitMerge.PendingSplits,
            _splitMerge.PendingMerges,
            () => RetryDelay,
            MaxRetries,
            partitionCountLimit,
            logger);

        _replicaPlacement = new ReplicaPlacementService(
            systemConfiguration,
            Replicate,
            Send,
            StartPartitions,
            GetMembership,
            manager.AmILeaderQuick,
            manager.HostsPartition,
            // The hint, not GetPartitionLeaderEndpoint: the P0 controller routinely reasons about
            // ranges this node does not host, where the local Leader field does not exist and the
            // gossiped load-report claim is the only leader source (hosted ranges keep the local
            // belief — the hint's fast path). Without this, learner-lag measurement and the
            // trim/removal leader checks are blind for every non-hosted range.
            manager.GetPartitionLeaderHint,
            manager.GetFollowerCommittedIndexNullableAsync,
            (node, partitionId, endpoint) => manager.Communication.GetRemoteFollowerLag(manager, node, partitionId, endpoint),
            endpoint => manager.Liveness.GetState(endpoint),
            GetNodeZone,
            HandOffPartitionLeadershipAsync,
            ConfirmPartitionLeadershipAsync,
            ResolvePartitionLeaderAsync,
            manager.Configuration,
            manager.LocalEndpoint,
            () => RetryDelay,
            MaxRetries,
            logger);

        // Started inline rather than on the thread pool when the node's scheduling threads are off.
        // RunAsync parks on its channel almost immediately, so starting it here costs nothing, and
        // it removes one more decision the thread pool would otherwise make about when this loop
        // gets to run relative to everything a deterministic driver is stepping.
        _loop = manager.Configuration.EnableInternalSchedulingThreads ? Task.Run(RunAsync) : RunAsync();
    }

    /// <summary>
    /// Enqueues a request for serial processing. Safe to call from any thread.
    /// <para>A committed-entry delivery also goes to <see cref="_committedDeliveries"/>, so the loop
    /// installs it before the next handler runs, even when older handler requests are still
    /// queued in front of it.</para>
    /// </summary>
    internal void Send(RaftSystemRequest request)
    {
        if (IsCommittedDelivery(request.Type))
            _committedDeliveries.Enqueue(request);

        _channel.Writer.TryWrite(request);
    }

    private static bool IsCommittedDelivery(RaftSystemRequestType type) =>
        type is RaftSystemRequestType.ConfigReplicated
            or RaftSystemRequestType.ConfigRestored
            or RaftSystemRequestType.ConfigCheckpointRestored;

    /// <summary>1 while the loop is inside <see cref="Receive"/>; 0 when it is idle.</summary>
    private int _processing;

    /// <summary>
    /// True while this coordinator has a queued request or is processing one.
    ///
    /// <para>Read by a deterministic driver, which must not call a step settled while the
    /// coordinator still owes work: its messages turn into partition proposals, and a driver that
    /// stopped pumping at that moment would starve them. The coordinator's loop is the one part of
    /// a node that still runs on the thread pool, so this flag is how a driver waits for it
    /// without blocking on a barrier the driver itself would have to satisfy.</para>
    /// </summary>
    internal bool HasPendingWork =>
        !_committedDeliveries.IsEmpty
        || (_channel.Reader.CanCount && _channel.Reader.Count > 0)
        || Volatile.Read(ref _processing) != 0;

    /// <summary>
    /// Returns a <see cref="Task"/> that completes only after all requests
    /// currently in the channel have been processed by the background loop.
    /// Used by tests instead of a fixed <c>Task.Delay</c>.
    /// </summary>
    internal Task DrainAsync()
    {
        TaskCompletionSource tcs = new(TaskCreationOptions.RunContinuationsAsynchronously);
        _drainQueue.Enqueue(tcs);
        _channel.Writer.TryWrite(new RaftSystemRequest(RaftSystemRequestType.DrainSentinel));
        return tcs.Task;
    }

    // ── Background loop ────────────────────────────────────────────────────

    private async Task RunAsync()
    {
        ChannelReader<RaftSystemRequest> reader = _channel.Reader;

        try
        {
            while (await reader.WaitToReadAsync(_cts.Token).ConfigureAwait(false))
            {
                while (reader.TryRead(out RaftSystemRequest? request))
                {
                    Interlocked.Exchange(ref _processing, 1);

                    try
                    {
                        // Committed entries first, whatever their position in the channel. A
                        // delivery's own channel copy is only a wake-up: its payload was installed
                        // here, by this call or an earlier one.
                        InstallCommittedDeliveries();

                        if (IsCommittedDelivery(request.Type))
                            continue;

                        _installedDeliveriesAtDispatch = _installedDeliveries;
                        await Receive(request, _cts.Token).ConfigureAwait(false);
                    }
                    catch (OperationCanceledException)
                    {
                        return;
                    }
                    catch (Exception ex)
                    {
                        logger.LogError(
                            "[RaftSystemCoordinator] Unhandled exception processing {Type}: {Message}\n{StackTrace}",
                            request.Type, ex.Message, ex.StackTrace);
                    }
                    finally
                    {
                        Volatile.Write(ref _processing, 0);
                    }
                }
            }
        }
        catch (OperationCanceledException)
        {
            // Graceful shutdown
        }
        catch (Exception ex)
        {
            logger.LogError(
                "[RaftSystemCoordinator] RunAsync faulted: {Message}\n{StackTrace}",
                ex.Message, ex.StackTrace);
        }

        // Drain any messages written before the channel was completed.
        // The token is already cancelled at this point so Receive will return
        // quickly without starting any new replication or split work.
        while (reader.TryRead(out RaftSystemRequest? remaining))
        {
            try
            {
                await Receive(remaining, _cts.Token).ConfigureAwait(false);
            }
            catch (OperationCanceledException) { break; }
            catch (Exception ex)
            {
                logger.LogError(
                    "[RaftSystemCoordinator] drain {Type}: {Message}",
                    remaining.Type, ex.Message);
            }
        }
    }

    // ── Message handler ────────────────────────────────────────────────────

    private async Task Receive(RaftSystemRequest message, CancellationToken cancellationToken)
    {
        if (cancellationToken.IsCancellationRequested)
            return;
        switch (message.Type)
        {
            case RaftSystemRequestType.ConfigRestored:
            case RaftSystemRequestType.ConfigCheckpointRestored:
            case RaftSystemRequestType.ConfigReplicated:
                // Unreachable: the loop installs deliveries from _committedDeliveries and never
                // dispatches them here, and the shutdown drain returns above on the cancelled
                // token. Deliveries still queued at shutdown are dropped with the coordinator.
                break;

            case RaftSystemRequestType.LeaderChanged:
                leaderNode = message.LeaderNode;
                LeaderChangedForTest?.Invoke(leaderNode, appliedSystemLogIndex);

                if (string.IsNullOrEmpty(leaderNode))
                {
                    logger.LogInformation("Waiting for leader on system partition...");
                    return;
                }

                if (manager.LocalEndpoint == leaderNode)
                    await _partitionMap.TrySetInitialPartitions(cancellationToken).ConfigureAwait(false);
                else
                    // Follower path: just apply the current map. Crash-recovery re-enqueuing
                    // (SplitPartitionCommit / MergePartitionCommit) is the new leader's
                    // responsibility — it runs via RestoreCompleted after WAL replay, before
                    // leadership is determined. Running it here on every leader election would
                    // register stale _pendingSplits/_pendingMerges entries on followers that
                    // would cause double-commits if this node later wins leadership.
                    _partitionMap.InitializePartitions(crashRecovery: false);
                break;

            case RaftSystemRequestType.RetryInitialPartitions:
                // leaderNode follows LeaderChanged in channel order, so it is current here.
                if (!string.IsNullOrEmpty(leaderNode) && manager.LocalEndpoint == leaderNode)
                    await _partitionMap.TrySetInitialPartitions(cancellationToken).ConfigureAwait(false);
                break;

            case RaftSystemRequestType.ReapplyPartitionMap:
                // The loop installed every committed delivery before this dispatch, so this
                // applies the newest committed map. No crash recovery: this is not a leadership
                // or restore event.
                _partitionMap.InitializePartitions(crashRecovery: false);
                break;

            case RaftSystemRequestType.SplitPartition:
                await _splitMerge.TrySplitPartition(message.PartitionId, message.SplitPlan, message.Completion, cancellationToken).ConfigureAwait(false);
                break;

            case RaftSystemRequestType.SplitPartitionCommit:
                await _splitMerge.TrySplitPartitionCommit(message.PartitionId, cancellationToken).ConfigureAwait(false);
                break;

            case RaftSystemRequestType.MergePartition:
                await _splitMerge.TryMergePartitions(message.MergePlan!, message.Completion, cancellationToken).ConfigureAwait(false);
                break;

            case RaftSystemRequestType.MergePartitionCommit:
                await _splitMerge.TryMergePartitionCommit(message.PartitionId, cancellationToken).ConfigureAwait(false);
                break;

            case RaftSystemRequestType.RestoreCompleted:
                // WAL restore finished: apply the persisted map and run crash-recovery
                // re-enqueuing to resume any Splitting/Draining phases left incomplete
                // before the previous shutdown.
                _partitionMap.InitializePartitions(crashRecovery: true);
                break;

            case RaftSystemRequestType.CreatePartition:
                await _partitionMap.TryCreatePartition(message, cancellationToken).ConfigureAwait(false);
                break;

            case RaftSystemRequestType.RemovePartition:
                await _partitionMap.TryRemovePartition(message, cancellationToken).ConfigureAwait(false);
                break;

            case RaftSystemRequestType.AddReplica:
                await _replicaPlacement.TryAddReplica(message, cancellationToken).ConfigureAwait(false);
                break;

            case RaftSystemRequestType.PromoteReplica:
                await _replicaPlacement.TryPromoteReplica(message, cancellationToken).ConfigureAwait(false);
                break;

            case RaftSystemRequestType.RemoveReplica:
                await _replicaPlacement.TryRemoveReplica(message, cancellationToken).ConfigureAwait(false);
                break;

            case RaftSystemRequestType.SetReplicationFactor:
                await _replicaPlacement.TrySetReplicationFactor(message, cancellationToken).ConfigureAwait(false);
                break;

            case RaftSystemRequestType.RunPlacementPass:
                await _replicaPlacement.RunPlacementPassAsync(cancellationToken).ConfigureAwait(false);
                break;

            case RaftSystemRequestType.AddMember:
                await TryAddMember(message, cancellationToken).ConfigureAwait(false);
                break;

            case RaftSystemRequestType.PromoteMember:
                await TryPromoteMember(message, cancellationToken).ConfigureAwait(false);
                break;

            case RaftSystemRequestType.RemoveMember:
                await TryRemoveMember(message, cancellationToken).ConfigureAwait(false);
                break;

            case RaftSystemRequestType.SetMemberRole:
                await TrySetMemberRole(message, cancellationToken).ConfigureAwait(false);
                break;

            case RaftSystemRequestType.ApplyGossipRoster:
                ApplyGossipRoster(message);
                break;

            case RaftSystemRequestType.ApplyGossipLoadReport:
                ApplyGossipLoadReport(message);
                break;

            case RaftSystemRequestType.RunBalancerPass:
                await RunBalancerPassAsync(cancellationToken).ConfigureAwait(false);
                break;

            case RaftSystemRequestType.DrainSentinel:
                if (_drainQueue.TryDequeue(out TaskCompletionSource? tcs))
                    tcs.TrySetResult();
                break;

            default:
                throw new NotImplementedException($"Unhandled RaftSystemRequestType: {message.Type}");
        }
    }

    // ── Committed-entry installation ───────────────────────────────────────

    /// <summary>
    /// Installs every queued committed delivery, in delivery order. Runs only on the coordinator
    /// loop: before each handler dispatch, and from <see cref="Replicate"/> inside a handler (a
    /// handler is awaited by the loop, so nothing else runs on it meanwhile).
    /// <para>Installing a map entry re-runs <see cref="PartitionMapService.InitializePartitions"/>,
    /// which starts and stops local partitions. That is the same work the loop would do for the
    /// entry anyway; doing it inside a handler is safe because the handler that sees the install
    /// is refused by the <see cref="Replicate"/> fence before it changes anything.</para>
    /// </summary>
    private void InstallCommittedDeliveries()
    {
        while (_committedDeliveries.TryDequeue(out RaftSystemRequest? delivery))
        {
            try
            {
                if (InstallDelivery(delivery))
                    _installedDeliveries++;
            }
            catch (Exception ex)
            {
                // Contained per delivery: this runs ahead of every handler and inside Replicate,
                // so an escaping exception would abort an unrelated request. Trade-off:
                // TryAdvanceAppliedIndex has already moved appliedSystemLogIndex past this entry,
                // so a payload that failed to parse is never installed (as before this queue
                // existed). Advancing after the install is no better: InitializePartitions can
                // throw after the systemConfiguration write. The entry may be partly installed,
                // so it counts as an install for the stale-base fence.
                _installedDeliveries++;
                logger.LogError(
                    "[RaftSystemCoordinator] Failed to install {Type} of system entry {LogIndex}: {Message}\n{StackTrace}",
                    delivery.Type, delivery.LogIndex, ex.Message, ex.StackTrace);
            }
        }
    }

    /// <summary>
    /// Installs one committed delivery into <see cref="systemConfiguration"/>. Returns false when
    /// it was not installed: no payload, or an entry at or below <see cref="appliedSystemLogIndex"/>
    /// (the handler that committed it installed it already, or a newer entry is installed).
    /// </summary>
    private bool InstallDelivery(RaftSystemRequest message)
    {
        if (message.LogData is null)
        {
            logger.LogWarning("[RaftSystemCoordinator] {Type} message is null", message.Type);
            return false;
        }

        // The handler that committed this entry installed it already; this is the log
        // applicator's delivery of the same entry, or of an older one. Installing it again
        // would move the local map backwards.
        if (!TryAdvanceAppliedIndex(message))
            return false;

        switch (message.Type)
        {
            case RaftSystemRequestType.ConfigCheckpointRestored:
                ApplyRestoredCheckpointSnapshot(message.LogData);
                return true;

            case RaftSystemRequestType.ConfigRestored:
            {
                RaftSystemMessage systemMessage = Unserialize(message.LogData);
                systemConfiguration[systemMessage.Key] = systemMessage.Value;
                logger.LogInfoRestoredSystemConfiguration(systemMessage.Key);

                if (systemMessage.Key == RaftSystemConfigKeys.Members)
                    ApplyMembershipFromCache();

                return true;
            }

            default:
            {
                RaftSystemMessage systemMessage = Unserialize(message.LogData);
                systemConfiguration[systemMessage.Key] = systemMessage.Value;
                logger.LogInfoReplicatedSystemConfiguration(systemMessage.Key);

                // Live replication: dispatch to the correct subsystem based on the key.
                // Followers must never attempt to drive Phase 2 commits, and leaders already
                // track in-progress operations via _pendingSplits/_pendingMerges.
                if (systemMessage.Key == RaftSystemConfigKeys.Partitions)
                    _partitionMap.InitializePartitions(crashRecovery: false);
                else if (systemMessage.Key == RaftSystemConfigKeys.Members)
                    ApplyMembershipFromCache();

                return true;
            }
        }
    }

    // ── Partition helpers ──────────────────────────────────────────────────


    /// <summary>
    /// Proposes one system entry for the handler now running on the loop.
    /// <para><b>Stale-base fence.</b> Every map and roster write carries the whole record, built
    /// from <see cref="systemConfiguration"/> when the handler started. Before proposing, this
    /// installs any committed delivery that arrived since; if one was installed after the
    /// handler's dispatch, the record was built from a state the log has moved past, and
    /// proposing it would overwrite the newer entries (they would then be refused as older than
    /// it, for good). The write is refused with
    /// <see cref="RaftOperationStatus.StaleSystemConfiguration"/> and nothing is proposed. A
    /// handler's own earlier commit does not trip the fence: its applicator echo is at or below
    /// <see cref="appliedSystemLogIndex"/> and is not installed.</para>
    /// <para><b>What the fence can see.</b> Only entries the log applicator has handed to
    /// <see cref="Send"/>. That covers every entry committed before this node's P0 term: the
    /// promotion barrier publishes leadership (and sends <c>LeaderChanged</c>) only after the
    /// committed drain, plus the barrier no-op's drain of any inherited tail, has applied every
    /// prior-term entry, and the applicator sends each system entry before it moves the applied
    /// frontier. Entries committed during the term are this node's own, installed by the handler
    /// that committed them. A node that does not hold published P0 leadership cannot commit at
    /// all (the manager refuses the proposal). A read-index confirmation here would add nothing,
    /// and it fails for a fresh leader with no entry of its own term yet, which would block the
    /// first map write of a new cluster. TestSystemLeaderChangeDeliveryOrder pins the
    /// ordering.</para>
    /// <para>The fence stays armed for the whole dispatch: a second write in the same dispatch,
    /// after a refusal, is refused too, so a caller that retried the refused bytes could never
    /// commit them. A handler that wants to start over from the installed state sends itself back
    /// through the channel (the Phase 2 commits, <c>TrySetInitialPartitions</c>).</para>
    /// </summary>
    private async Task<RaftReplicationResult> Replicate(string type, byte[] data, bool autoCommit, CancellationToken ct)
    {
        BeforeReplicateForTest?.Invoke();

        InstallCommittedDeliveries();

        if (_installedDeliveries != _installedDeliveriesAtDispatch)
        {
            logger.LogWarning(
                "[RaftSystemCoordinator] Refusing a system write built from a stale configuration: {Count} committed entries were installed while the handler ran (installed through {AppliedLogIndex})",
                _installedDeliveries - _installedDeliveriesAtDispatch, appliedSystemLogIndex);

            return new(false, RaftOperationStatus.StaleSystemConfiguration, HLCTimestamp.Zero, 0);
        }

        RaftReplicationResult result = ReplicateOverride is { } fn
            ? await fn(type, data, autoCommit, ct).ConfigureAwait(false)
            : await manager.ReplicateSystemLogs(type, data, autoCommit, ct).ConfigureAwait(false);

        // The caller installs the committed entry into systemConfiguration right after this
        // returns, and nothing else runs on the loop in between, so the entry counts as applied
        // from here on: the applicator's later delivery of it (or of anything older) is a
        // duplicate. Recorded before the caller's write rather than after so no caller can forget.
        if (result.Success && result.LogIndex > appliedSystemLogIndex)
            appliedSystemLogIndex = result.LogIndex;

        return result;
    }

    /// <summary>
    /// Decides whether a delivered system entry is newer than everything installed so far, and
    /// records it as installed when it is. A request without an index (zero or negative: a test
    /// or a legacy sender) cannot be ordered and is always installed, moving nothing.
    /// </summary>
    private bool TryAdvanceAppliedIndex(RaftSystemRequest message)
    {
        if (message.LogIndex <= 0)
            return true;

        if (message.LogIndex <= appliedSystemLogIndex)
        {
            if (logger.IsEnabled(LogLevel.Debug))
                logger.LogDebug(
                    "[RaftSystemCoordinator] Ignored {Type} of system entry {LogIndex}: entry {AppliedLogIndex} is already installed",
                    message.Type, message.LogIndex, appliedSystemLogIndex);

            return false;
        }

        appliedSystemLogIndex = message.LogIndex;
        return true;
    }

    /// <summary>The highest installed system-partition log index, for tests.</summary>
    internal long AppliedSystemLogIndexForTest => appliedSystemLogIndex;

    /// <summary>
    /// Quorum-confirmed leadership of one data partition, as required by the membership fence of
    /// <see cref="ReplicaPlacementService"/>. When this node hosts and leads the partition it runs
    /// its own read-index confirmation. Otherwise it asks, through
    /// <see cref="ICommunication.GetReadIndex"/>, for a quorum-confirmed read index — first from the
    /// gossiped leader hint, then from every other voter replica of the range (the roster's voters
    /// on a legacy full-replication range). Only a leader that still commands its voters can
    /// answer; a non-leader refuses at once, so the extra candidates cost nothing on a healthy
    /// range and make the fence independent of the hint's freshness — right after a step-down the
    /// hint names the old leader for a few gossip rounds, and refusing every replica change until
    /// it catches up would stall the placement pass for no safety gain. A failed or timed-out round
    /// and a transport error fail closed. The answering node bounds its round by
    /// <see cref="RaftConfiguration.LeadershipConfirmationTimeout"/>; this side bounds the whole
    /// resolution by <see cref="RaftConfiguration.RemoteProbeTimeout"/> (see
    /// <see cref="ResolvePartitionLeaderAsync"/>), because it runs on the coordinator loop.
    /// </summary>
    private async Task<bool> ConfirmPartitionLeadershipAsync(int partitionId, CancellationToken ct)
    {
        if (ConfirmPartitionLeadershipOverride is { } fn)
            return await fn(partitionId, ct).ConfigureAwait(false);

        return await ResolvePartitionLeaderAsync(partitionId, ct).ConfigureAwait(false) is not null;
    }

    /// <summary>
    /// Finds the quorum-confirmed leader of one data partition and returns its endpoint, or null
    /// when no candidate answers a read-index round. Same candidates as
    /// <see cref="ConfirmPartitionLeadershipAsync"/> (which is this method's boolean view): the
    /// local node when it leads the partition; otherwise the gossiped leader hint and every other
    /// voter of the committed replica set (the roster's voters on a legacy full-replication
    /// range), probed concurrently under one <see cref="RaftConfiguration.RemoteProbeTimeout"/>
    /// budget, the first success winning.
    /// <para>This is the leader source the placement pass falls back to when the gossiped hint
    /// is empty or does not answer the learner-lag probe. The hint is cheap but advisory: it is
    /// reduced from load reports that a restarted or silent node may fail to refresh, and a pass
    /// that trusted it alone left caught-up learners unpromoted for as long as the hint stayed
    /// empty (the 2026-10-09 Kahuna RF 1 stall). A read-index answer is proof of current
    /// leadership, so a lag measured on the node it names is authoritative.</para>
    /// </summary>
    internal async Task<string?> ResolvePartitionLeaderAsync(int partitionId, CancellationToken ct)
    {
        if (ResolvePartitionLeaderOverride is { } fn)
            return await fn(partitionId, ct).ConfigureAwait(false);

        if (manager.HostsPartition(partitionId) && await manager.AmILeaderQuick(partitionId).ConfigureAwait(false))
            return await manager.ConfirmLeadershipAsync(partitionId, ct).ConfigureAwait(false)
                ? manager.LocalEndpoint
                : null;

        List<string> candidates = [];

        string? hint = manager.GetPartitionLeaderHint(partitionId);
        if (!string.IsNullOrEmpty(hint) && hint != manager.LocalEndpoint)
            candidates.Add(hint);

        IReadOnlyList<RaftReplica> replicas = manager.GetPartitionReplicas(partitionId);
        if (replicas.Count > 0)
        {
            foreach (RaftReplica replica in replicas)
            {
                if (replica.Role == RaftReplicaRole.Voter && replica.Endpoint != manager.LocalEndpoint && !candidates.Contains(replica.Endpoint))
                    candidates.Add(replica.Endpoint);
            }
        }
        else
        {
            foreach (ClusterMember member in GetMembership().Members)
            {
                if (member.Role == ClusterMemberRole.Voter && member.Endpoint != manager.LocalEndpoint && !candidates.Contains(member.Endpoint))
                    candidates.Add(member.Endpoint);
            }
        }

        if (candidates.Count == 0)
            return null;

        // All candidates at once, under one budget. Only a leader that still commands its voters
        // answers with success, so the first success is authoritative and the others are cancelled.
        // One budget, not one per candidate: this runs on the coordinator loop, and RF sequential
        // timeouts per replica change, several changes per placement pass, would hold every queued
        // request (committed entries included) for tens of seconds under a partition.
        using CancellationTokenSource probeCts = CancellationTokenSource.CreateLinkedTokenSource(ct);
        probeCts.CancelAfter(manager.Configuration.RemoteProbeTimeout);

        List<Task<string?>> probes = candidates.Select(endpoint => ProbeReadIndexAsync(endpoint, partitionId, probeCts.Token)).ToList();

        while (probes.Count > 0)
        {
            Task<string?> done = await Task.WhenAny(probes).ConfigureAwait(false);
            probes.Remove(done);

            if (await done.ConfigureAwait(false) is { } leader)
            {
                // The losing probes are still in flight when the using disposes probeCts. That is
                // safe: the token is cancelled first, and ProbeReadIndexAsync swallows everything.
                await probeCts.CancelAsync().ConfigureAwait(false);
                return leader;
            }
        }

        ct.ThrowIfCancellationRequested();

        if (logger.IsEnabled(LogLevel.Debug))
            logger.LogDebug(
                "[RaftSystemCoordinator] No candidate confirmed leadership of partition {PartitionId} within {Timeout} ({Candidates})",
                partitionId, manager.Configuration.RemoteProbeTimeout, string.Join(", ", candidates));
        return null;
    }

    private static readonly TimeSpan HandOffPollDelay = TimeSpan.FromMilliseconds(50);

    /// <summary>
    /// Moves the leadership of <paramref name="partitionId"/> off <paramref name="leaderEndpoint"/>
    /// toward <paramref name="targetEndpoint"/> and waits, bounded, for the move to be confirmed.
    /// Used by the leader-replica removal in <see cref="ReplicaPlacementService"/>; Success means a
    /// quorum-confirmed leader other than <paramref name="leaderEndpoint"/> now leads the range.
    /// <para>Two paths. When this node leads the range, the local converging transfer runs
    /// (<see cref="RaftManager.TransferLeadershipAsync"/>, which already waits for the target to
    /// take over). When another node leads it, the only cross-node transfer primitive is the
    /// leader balancer's advisory suggestion — delivered to the leader, executed and logged there,
    /// fire-and-forget on the wire — so the outcome is observed here: the leader hint is polled
    /// until it names someone else and the quorum-confirmed resolution agrees, inside the bound.
    /// Pending means the bound elapsed with the old leader still confirmed.</para>
    /// <para>Before this existed the removal ran the local transfer on whichever replica this node
    /// held and discarded the status: a P0 leader that did not itself lead the range got
    /// NodeIsNotLeader, nothing moved, and the leader replica was removed while leading.</para>
    /// </summary>
    internal async Task<RaftOperationStatus> HandOffPartitionLeadershipAsync(
        int partitionId, string leaderEndpoint, string targetEndpoint, CancellationToken ct)
    {
        if (HandOffPartitionLeadershipOverride is { } fn)
            return await fn(partitionId, leaderEndpoint, targetEndpoint, ct).ConfigureAwait(false);

        return await HandOffPartitionLeadershipCoreAsync(partitionId, leaderEndpoint, targetEndpoint, ct).ConfigureAwait(false);
    }

    /// <summary>The real hand-off behind <see cref="HandOffPartitionLeadershipAsync"/>, reachable past the test override.</summary>
    internal async Task<RaftOperationStatus> HandOffPartitionLeadershipCoreAsync(
        int partitionId, string leaderEndpoint, string targetEndpoint, CancellationToken ct)
    {
        if (string.Equals(leaderEndpoint, manager.LocalEndpoint, StringComparison.Ordinal))
            return await manager.TransferLeadershipAsync(partitionId, targetEndpoint, ct).ConfigureAwait(false);

        TransferLeadershipSuggestionRequest suggestion = new(
            partitionId,
            manager.WalAdapter.GetCurrentTerm(RaftSystemConfig.SystemPartition),
            manager.HybridLogicalClock.TrySendOrLocalEvent(manager.LocalNodeId),
            manager.LocalEndpoint,
            targetEndpoint);

        manager.SendTransferLeadershipSuggestion(leaderEndpoint, suggestion);

        // The transfer converges within one election timeout on the leader, the target's election
        // takes up to another, and the hint (local belief for a hosted range, a gossiped load
        // report otherwise) lags the election by a heartbeat or a report interval: three election
        // timeouts, floored at two seconds, capped at the local transfer's own ten-second wait.
        double boundMs = Math.Clamp(manager.Configuration.EndElectionTimeout * 3, 2_000, 10_000);
        global::Kommander.Diagnostics.ValueStopwatch stopwatch = global::Kommander.Diagnostics.ValueStopwatch.StartNew();
        int polls = 0;

        while (stopwatch.GetElapsedMilliseconds() < boundMs)
        {
            ct.ThrowIfCancellationRequested();

            string? hint = manager.GetPartitionLeaderHint(partitionId);
            bool hintMoved = !string.IsNullOrEmpty(hint) && !string.Equals(hint, leaderEndpoint, StringComparison.Ordinal);

            // Confirm on the hint flip, and periodically regardless: a range this node does not
            // host updates its hint only when the new leader's load report arrives.
            if (hintMoved || ++polls % 10 == 0)
            {
                string? confirmed = await ResolvePartitionLeaderAsync(partitionId, ct).ConfigureAwait(false);
                if (confirmed is not null && !string.Equals(confirmed, leaderEndpoint, StringComparison.Ordinal))
                    return RaftOperationStatus.Success;
            }

            await Task.Delay(HandOffPollDelay, ct).ConfigureAwait(false);
        }

        return RaftOperationStatus.Pending;
    }

    /// <summary>
    /// One read-index probe of <paramref name="endpoint"/> for <see cref="ResolvePartitionLeaderAsync"/>.
    /// Returns the endpoint when it answered as the partition's confirmed leader, null otherwise.
    /// Never throws: a cancelled, failed or timed-out call fails closed. The gRPC transport already
    /// carries its own deadline and maps every error to a failed response; the token here is the
    /// guard for any other <see cref="ICommunication"/> implementation.
    /// </summary>
    private async Task<string?> ProbeReadIndexAsync(string endpoint, int partitionId, CancellationToken ct)
    {
        try
        {
            GetReadIndexResponse response = await manager.Communication.GetReadIndex(
                manager, new RaftNode(endpoint), new GetReadIndexRequest(partitionId), ct).ConfigureAwait(false);

            return response.Success && response.ReadIndex >= 0 ? endpoint : null;
        }
        catch (OperationCanceledException)
        {
            return null;
        }
        catch (Exception ex)
        {
            logger.LogWarning(
                "[RaftSystemCoordinator] GetReadIndex from {Endpoint} partition {PartitionId} failed: {Message}",
                endpoint, partitionId, ex.Message);
            return null;
        }
    }

    private Task<RaftReplicationResult> ReplicateCheckpointForPartition(int partitionId, CancellationToken ct) =>
        ReplicateCheckpointOverride is { } fn
            ? fn(partitionId, ct)
            : manager.ReplicateCheckpoint(partitionId, ct);

    /// <summary>
    /// Applies a committed map to the manager. Production takes the whole map so the allocator
    /// floor (<see cref="RaftPartitionMap.HighestPartitionIdEver"/>) and the ranges publish
    /// together. The test override still receives the ranges alone, so the floor is published
    /// first and the override's own <c>StartUserPartitions(ranges)</c> call then keeps it.
    /// </summary>
    private void StartPartitions(RaftPartitionMap map)
    {
        if (StartPartitionsOverride is { } fn)
        {
            manager.PublishHighestPartitionIdEver(map.HighestPartitionIdEver);
            fn(map.Partitions);
            return;
        }

        manager.StartUserPartitions(map);
    }

    // ── Membership seeding ─────────────────────────────────────────────────

    /// <summary>
    /// Called by the P0 leader after the partition map is established.
    /// If no <c>members</c> record exists yet, writes the current discovery set
    /// (all peers plus self) as the initial roster, all <see cref="ClusterMemberRole.Voter"/>.
    /// This preserves today's static-discovery behavior on greenfield clusters while
    /// providing a committed roster that future membership changes can build on.
    /// <para>
    /// <b>Known limitation:</b> the roster captures only the nodes visible to the P0 leader via
    /// <see cref="IDiscovery.GetNodes"/> at the instant of seeding. A node that registers in
    /// discovery after the seed is committed is absent from the roster. Because role gating
    /// suppresses elections/votes for non-voters, that node will be
    /// <see cref="ClusterMemberRole.NotMember"/> and cannot participate until it is explicitly
    /// added via the Join RPC.
    /// </para>
    /// </summary>
    private async Task TrySeedInitialMembership(CancellationToken cancellationToken)
    {
        if (systemConfiguration.ContainsKey(RaftSystemConfigKeys.Members) || _cachedMembership.MembershipVersion > 0)
            return;

        List<RaftNode> peers = manager.Discovery.GetNodes();

        List<ClusterMember> allMembers =
        [
            new()
            {
                Endpoint = manager.LocalEndpoint,
                NodeId = manager.LocalNodeId,
                Role = ClusterMemberRole.Voter,
                JoinedVersion = 1
            },
            // Peer NodeIds are provisional (0) because discovery only yields endpoints.
            // The Join RPC will replace these with each node's real configured NodeId when it
            // self-reports; the roster-derived peer set keys on Endpoint, not NodeId.
            // Self-exclusion and dedup guard against discovery backends that list the local
            // endpoint or return duplicates — both would corrupt quorum math.
            ..peers
                .Where(n => n.Endpoint != manager.LocalEndpoint)
                .DistinctBy(n => n.Endpoint)
                .Select(n => new ClusterMember
                {
                    Endpoint = n.Endpoint,
                    NodeId = 0,
                    Role = ClusterMemberRole.Voter,
                    JoinedVersion = 1
                })
        ];

        ClusterMembership seed = new() { MembershipVersion = 1, Members = allMembers };
        string json = JsonSerializer.Serialize(seed, SystemJsonContext.Default.ClusterMembership);

        RaftSystemMessage message = new() { Key = RaftSystemConfigKeys.Members, Value = json };

        if (cancellationToken.IsCancellationRequested)
            return;

        RaftReplicationResult result;
        try
        {
            result = await Replicate(
                RaftSystemConfig.RaftLogType, Serialize(message), true, cancellationToken
            ).ConfigureAwait(false);
        }
        catch (OperationCanceledException)
        {
            logger.LogWarning("[RaftSystemCoordinator] TrySeedInitialMembership aborted on shutdown");
            return;
        }

        if (result.Status != RaftOperationStatus.Success)
        {
            logger.LogWarning(
                "[RaftSystemCoordinator] TrySeedInitialMembership: Failed to seed initial roster: {Status}",
                result.Status);
            return;
        }

        systemConfiguration[RaftSystemConfigKeys.Members] = json;
        _cachedMembership = seed;
        manager.RaiseMembershipChanged(seed);
        logger.LogInfoSeededInitialMembership(allMembers.Count);
    }

    // ── Membership helpers ─────────────────────────────────────────────────

    /// <summary>
    /// Returns the current cached roster. Returns an empty <see cref="ClusterMembership"/>
    /// (version 0, no members) when no roster has been committed yet.
    /// </summary>
    internal ClusterMembership GetMembership() => _cachedMembership;

    /// <summary>
    /// Applies a gossiped roster to the local cache when its version exceeds the locally
    /// committed version.  Called from the coordinator channel loop so it is serialized
    /// against all other cache mutations; the Raft log is never written.
    /// </summary>
    private void ApplyGossipRoster(RaftSystemRequest request)
    {
        ClusterMembership? roster = request.GossipedRoster;
        if (roster is null || roster.MembershipVersion <= _cachedMembership.MembershipVersion)
            return;

        logger.LogDebugGossipUpdatingCache(_cachedMembership.MembershipVersion, roster.MembershipVersion);

        _cachedMembership = roster;
        manager.RaiseMembershipChanged(roster);
    }

    // Load-report methods delegate to _loadReportStore (bodies live in LoadReportStore).

    private void ApplyGossipLoadReport(RaftSystemRequest request) =>
        _loadReportStore.Apply(request);

    /// <summary>
    /// Returns a snapshot of all load reports currently retained.
    /// The P0 balancer controller calls this at the start of each planning pass.
    /// </summary>
    internal IReadOnlyList<NodeLoadReport> GetLoadReports() =>
        _loadReportStore.GetAll();

    /// <summary>
    /// Returns the zone the given endpoint last advertised on its load report, or null when
    /// unknown — see <see cref="LoadReportStore.GetNodeZone"/>. Feeds zone-aware placement
    /// (planner candidates and initial assignment) with remote nodes' zones.
    /// </summary>
    internal string? GetNodeZone(string endpoint) =>
        _loadReportStore.GetNodeZone(endpoint);

    private void EvictStaleLoadReports(TimeSpan ttl, long nowTicks) =>
        _loadReportStore.EvictStale(ttl, nowTicks);

    // ── Balancer controller ────────────────────────────────────────────────

    /// <summary>
    /// Executes one leader-balancer planning pass.
    /// Only acts when this node is the P0 leader and <c>EnableLeaderBalancer</c> is on.
    ///
    /// <para><b>Pass sequence:</b>
    /// <list type="number">
    ///   <item>Clear P0 imbalance gauges and return early when not P0 or flag is off.</item>
    ///   <item>Reconcile outstanding moves: confirm view-visible completions (enter cooldown)
    ///         or expire timed-out ones (enter cooldown for one cycle to prevent hot-looping).</item>
    ///   <item>Reduce retained load reports → <see cref="GlobalLeadershipView"/>.  Skip pass if
    ///         the view is incomplete (increments <c>raft.balancer.skipped_passes_total</c>).</item>
    ///   <item>Update imbalance gauges (even on a skipped pass, after reconciliation).</item>
    ///   <item>Cap new moves by <see cref="RaftConfiguration.MaxConcurrentTransfers"/> — number
    ///         of already-outstanding slots consumed.</item>
    ///   <item>Dispatch each planned move as a
    ///         <see cref="Data.TransferLeadershipSuggestionRequest"/> to the partition's current owner
    ///         via <see cref="RaftManager.SendTransferLeadershipSuggestion"/>.</item>
    /// </list></para>
    ///
    /// <para>The controller holds no durable state — if P0 leadership moves the new leader
    /// resets cooldowns and the outstanding table and re-derives reality from the next pass.</para>
    /// </summary>
    private Task RunBalancerPassAsync(CancellationToken cancellationToken) =>
        _leaderBalancer.RunPassAsync(cancellationToken);

    private static void UpdateImbalanceGauges(GlobalLeadershipView view) =>
        RaftSystemCoordinatorHelpers.UpdateImbalanceGauges(view);

    /// <summary>
    /// Resets the local membership cache to an empty roster.
    /// Intended for tests that need to simulate a node that missed committed membership
    /// entries, allowing the gossip anti-entropy path to be exercised in isolation.
    /// Must not be called in production code.
    /// </summary>
    internal void ResetMembershipCacheForTest() =>
        _cachedMembership = new ClusterMembership { MembershipVersion = 0, Members = [] };

    /// <summary>
    /// Returns the current count of outstanding move suggestions for test assertions.
    /// Must not be called from production code — races with the coordinator loop.
    /// </summary>
    internal int OutstandingMoveCountForTest => _leaderBalancer.OutstandingMoveCountForTest;

    /// <summary>
    /// Injects a <see cref="RaftPartitionMap"/> into the coordinator's system-configuration
    /// store via the <c>ConfigRestored</c> channel message.
    /// Allows unit tests to seed the partition map without running a full Raft log.
    /// Must only be used from tests; call <see cref="DrainAsync"/> afterwards.
    /// </summary>
    internal void SetPartitionMapForTest(RaftPartitionMap map)
    {
        string json = global::System.Text.Json.JsonSerializer.Serialize(map, SystemJsonContext.Default.RaftPartitionMap);
        RaftSystemMessage proto = new() { Key = RaftSystemConfigKeys.Partitions, Value = json };
        Send(new RaftSystemRequest(RaftSystemRequestType.ConfigRestored, Serialize(proto)));
    }

    /// <summary>
    /// Injects a <see cref="ClusterMembership"/> into the coordinator's cache via the
    /// <c>ConfigRestored</c> channel message so tests can drive balancer passes without
    /// calling <c>JoinCluster</c>.
    /// Must only be used from tests; call <see cref="DrainAsync"/> afterwards.
    /// </summary>
    internal void SetMembershipForTest(ClusterMembership membership)
    {
        string json = global::System.Text.Json.JsonSerializer.Serialize(membership, SystemJsonContext.Default.ClusterMembership);
        RaftSystemMessage proto = new() { Key = RaftSystemConfigKeys.Members, Value = json };
        Send(new RaftSystemRequest(RaftSystemRequestType.ConfigRestored, Serialize(proto)));
    }

    // ── Learner promotion driver ───────────────────────────────────────────────
    // Keyed by learner endpoint; records when the learner first appeared caught-up on all partitions.
    private readonly Dictionary<string, DateTimeOffset> _learnerCaughtUpSince = new();

    /// <summary>How often <see cref="WarnWhileRosterShortOfEvictedMembers"/> repeats its line.</summary>
    internal static readonly TimeSpan RosterShortfallWarnInterval = TimeSpan.FromMinutes(1);

    /// <summary>
    /// The <see cref="RaftConfiguration.TickSource"/> reading at the last roster-shortfall warning;
    /// null until the first one. Null and not a 0 sentinel, because a tick source may read 0.
    /// </summary>
    private long? _lastRosterShortfallWarnTicks;

    /// <summary>
    /// While the committed roster records evicted members that have not been admitted again (the
    /// record is pruned on re-admission, so every <see cref="ClusterDepartureReason.Evicted"/> entry
    /// is one still out), the P0 leader says so at Warning once per <see cref="RosterShortfallWarnInterval"/>:
    /// the cluster is running on fewer voters than it was sized for, and a Warning-only log otherwise
    /// shows the eviction and nothing until the member is promoted again, minutes later.
    /// <para>
    /// The interval is measured on <see cref="RaftConfiguration.TickSource"/>, never on the wall
    /// clock. A simulation then emits the line at the same step on every replay, and a wall-clock
    /// step (NTP, a suspended host) can neither silence the line nor repeat it early. A direct
    /// clock read here also fails <c>scripts/check-determinism-boundary.sh</c>.
    /// </para>
    /// </summary>
    private void WarnWhileRosterShortOfEvictedMembers(ClusterMembership roster)
    {
        if (roster.MembershipVersion == 0 || roster.Departures.Count == 0)
            return;

        int evicted = 0;
        foreach (ClusterDeparture departure in roster.Departures)
        {
            if (departure.Reason == ClusterDepartureReason.Evicted)
                evicted++;
        }

        if (evicted == 0)
            return;

        IMonotonicTickSource tickSource = manager.Configuration.TickSource;
        long nowTicks = tickSource.GetTimestamp();
        if (_lastRosterShortfallWarnTicks is { } lastTicks
            && tickSource.GetElapsedTime(lastTicks, nowTicks) < RosterShortfallWarnInterval)
            return;

        _lastRosterShortfallWarnTicks = nowTicks;

        if (!logger.IsEnabled(LogLevel.Warning))
            return;

        int voters = 0;
        int learners = 0;
        foreach (ClusterMember member in roster.Members)
        {
            if (member.Role == ClusterMemberRole.Voter)
                voters++;
            else if (member.Role == ClusterMemberRole.Learner)
                learners++;
        }

        logger.LogWarnRosterShortOfEvictedMembers(
            roster.MembershipVersion, voters, learners, evicted,
            string.Join(", ", roster.Departures.Where(d => d.Reason == ClusterDepartureReason.Evicted).Select(d => d.Endpoint)));
    }

    // Endpoints for which a terminal "below WAL floor, no transfer" signal has already been sent.
    // Prevents re-logging and re-signalling on every promotion tick.
    private readonly HashSet<string> _terminalBelowFloorEndpoints = new();

    /// <summary>
    /// Called from <c>RaftManager.UpdateNodes</c> on every <see cref="RaftTimerService"/>
    /// <c>UpdateNodes</c> tick.  Runs only when this node is the P0 leader.
    /// <para>
    /// For each Learner in the committed roster it measures the per-partition lag on every
    /// partition (system + user).  For partitions this node leads, lag is read directly from
    /// <c>lastCommitIndexes</c>.  For partitions led by another node the driver queries that
    /// node via <see cref="ICommunication.GetRemoteFollowerLag"/> — in the in-memory transport
    /// this is a direct call; the gRPC transport returns <see langword="null"/> (skip) until a
    /// dedicated RPC is added.  A learner that stays within
    /// <see cref="RaftConfiguration.LearnerPromotionLag"/> entries on <em>all</em> checked
    /// partitions for at least <see cref="RaftConfiguration.LearnerPromotionStableWindow"/> is
    /// promoted to Voter.  At most one membership change is in flight at a time.
    /// </para>
    /// </summary>
    internal async Task CheckLearnerPromotionsAsync(CancellationToken cancellationToken = default)
    {
        // Only the P0 leader runs the driver.
        bool amP0Leader = await manager.AmILeaderQuick(RaftSystemConfig.SystemPartition).ConfigureAwait(false);
        if (!amP0Leader)
        {
            _learnerCaughtUpSince.Clear();
            _terminalBelowFloorEndpoints.Clear();
            return;
        }

        // Belt-and-suspenders: a membership change is already committed or being replicated.
        if (_membershipChangePending)
            return;

        ClusterMembership roster = _cachedMembership;
        List<ClusterMember> learners = roster.Members
            .Where(m => m.Role == ClusterMemberRole.Learner)
            .ToList();

        if (learners.Count == 0)
        {
            _learnerCaughtUpSince.Clear();
            _terminalBelowFloorEndpoints.Clear();
            return;
        }

        // Collect all partition ids (system + user) to measure lag on.
        List<int> allPartitionIds = new(manager.Partitions.Count + 1) { RaftSystemConfig.SystemPartition };
        allPartitionIds.AddRange(manager.Partitions.Keys);

        DateTimeOffset now = DateTimeOffset.UtcNow;

        foreach (ClusterMember learner in learners)
        {
            string endpoint = learner.Endpoint;
            bool caughtUp = true;

            foreach (int partitionId in allPartitionIds)
            {
                bool isPartitionLeader = await manager.AmILeaderQuick(partitionId).ConfigureAwait(false);

                long leaderCommitted;
                long? learnerCommittedNullable;

                if (isPartitionLeader)
                {
                    // Happy path: we lead this partition and can read lastCommitIndexes directly.
                    leaderCommitted = await manager.GetFollowerCommittedIndexAsync(partitionId, manager.LocalEndpoint).ConfigureAwait(false);
                    if (leaderCommitted < 0)
                        continue;

                    // Nullable: null means the learner has never acked this partition at all —
                    // i.e., the node was not configured with this partition. Skip the lag check
                    // so a node with fewer partitions than the P0 leader is not blocked.
                    learnerCommittedNullable = await manager.GetFollowerCommittedIndexNullableAsync(partitionId, endpoint).ConfigureAwait(false);
                }
                else
                {
                    // This partition is led by another node. Query that node remotely so the
                    // promotion gate covers ALL partitions, not just those the P0 leader leads.
                    // If the transport returns null (gRPC before a dedicated RPC is added, or
                    // the leader is unknown/unreachable) we skip the partition — same as before.
                    string? leaderEndpoint = manager.GetPartitionLeaderEndpoint(partitionId);
                    if (string.IsNullOrEmpty(leaderEndpoint))
                        continue;

                    RaftNode leaderNode = new(leaderEndpoint);

                    // Ask the remote leader for its own committed index (follower = leaderEndpoint
                    // maps to localCommittedIndex on that node) and for the learner's lag.
                    long? remoteLeaderCommitted = await manager.Communication.GetRemoteFollowerLag(
                        manager, leaderNode, partitionId, leaderEndpoint).ConfigureAwait(false);
                    if (remoteLeaderCommitted is null || remoteLeaderCommitted.Value < 0)
                        continue;

                    leaderCommitted = remoteLeaderCommitted.Value;
                    learnerCommittedNullable = await manager.Communication.GetRemoteFollowerLag(
                        manager, leaderNode, partitionId, endpoint).ConfigureAwait(false);
                }

                // null here has two interpretations that we cannot distinguish today:
                //   (a) the learner genuinely has no assignment for this partition (future
                //       per-partition placement) — skipping is correct.
                //   (b) replication just started and the learner has not yet sent a
                //       CompleteAppendLogs ack — skipping creates an early-promotion window
                //       where the learner may be promoted before receiving a single entry on
                //       a freshly-replicated partition.
                // In the current join-all-partitions model (b) is the common case, so this
                // skip is a known gap. The impact is mitigated by PreVote (the new Voter
                // cannot win an election until its log is fresh enough) and by the backfill
                // path that replays outstanding entries after promotion. When per-partition
                // placement is introduced, callers should supply an explicit "expected
                // partition set" so (a) and (b) can be told apart and (b) blocked.
                if (learnerCommittedNullable is null)
                    continue;

                long lag = leaderCommitted - learnerCommittedNullable.Value;
                if (lag > manager.Configuration.LearnerPromotionLag)
                {
                    // If the learner is below the WAL compaction floor and no snapshot transfer
                    // is registered it can never catch up via log replay. Signal the joiner once
                    // so JoinCluster fails fast with a clear error instead of timing out.
                    if (!_terminalBelowFloorEndpoints.Contains(endpoint))
                    {
                        long floor = manager.WalAdapter.GetLastCheckpoint(partitionId);
                        bool canRepairViaSnapshot = manager.StateMachineTransfer is not null
                            || (partitionId == RaftSystemConfig.SystemPartition && manager.SystemStateTransfer is not null);
                        if (floor > 0 && learnerCommittedNullable.Value < floor && !canRepairViaSnapshot)
                        {
                            string reason =
                                $"learner is below WAL compaction floor on partition {partitionId} " +
                                $"(learnerIndex={learnerCommittedNullable.Value}, floor={floor}). " +
                                "Register IRaftStateMachineTransfer (or IRaftSystemStateTransfer for P0) to enable snapshot-based catch-up.";

                            logger.LogWarning(
                                "[RaftSystemCoordinator] Learner {Endpoint} permanently blocked: {Reason}",
                                endpoint, reason);

                            _terminalBelowFloorEndpoints.Add(endpoint);

                            // Route the terminal signal to the actual joiner. In-process (InMemoryCommunication)
                            // this calls SetJoinTerminalReason directly on the target manager. Over gRPC/REST the
                            // default ICommunication stub is a no-op: the joiner makes no catch-up progress and
                            // fails on JoinPromotionStallTimeout (default 5 min) instead — a future task adds the
                            // wire notification.
                            await manager.Communication.NotifyJoinBlocked(manager, endpoint, reason, cancellationToken).ConfigureAwait(false);
                        }
                    }

                    caughtUp = false;
                    break;
                }
            }

            if (caughtUp)
            {
                if (!_learnerCaughtUpSince.TryGetValue(endpoint, out DateTimeOffset since))
                {
                    _learnerCaughtUpSince[endpoint] = now;
                    // Not stable yet — stable window starts now.
                }
                else if (now - since >= manager.Configuration.LearnerPromotionStableWindow)
                {
                    // Stable long enough — promote.
                    logger.LogInfoPromotingLearnerToVoter(endpoint, now - since);
                    _learnerCaughtUpSince.Remove(endpoint);

                    Send(new RaftSystemRequest(
                        RaftSystemRequestType.PromoteMember,
                        endpoint,
                        learner.NodeId,
                        roster.MembershipVersion));

                    // Promote one at a time — exit; next tick handles remaining learners.
                    return;
                }
            }
            else
            {
                // Not caught up — reset the stable window for this learner.
                _learnerCaughtUpSince.Remove(endpoint);
            }
        }
    }

    /// <summary>
    /// P0-leader-only eviction driver: for each member whose SWIM liveness state has
    /// been <see cref="Gossip.MemberLivenessState.Dead"/> for at least
    /// <c>DeadMemberEvictionGrace</c>, commits a single <c>RemoveMember</c> entry.
    /// One eviction per call; caller retries on the next tick.
    ///
    /// <para>
    /// Only the P0 leader evicts — followers update their own liveness table but never
    /// commit membership changes.  The quorum-safety precondition in
    /// <see cref="TryRemoveMember"/> prevents eviction from draining the voter set below
    /// a viable majority.
    /// </para>
    /// </summary>
    internal async Task EvictDeadMembersAsync()
    {
        bool amP0Leader = await manager.AmILeaderQuick(RaftSystemConfig.SystemPartition).ConfigureAwait(false);
        if (!amP0Leader)
            return;

        WarnWhileRosterShortOfEvictedMembers(_cachedMembership);

        if (_membershipChangePending)
            return;

        ClusterMembership roster = _cachedMembership;
        if (roster.MembershipVersion == 0)
            return;

        DateTimeOffset now = DateTimeOffset.UtcNow;
        TimeSpan grace = manager.Configuration.DeadMemberEvictionGrace;

        IReadOnlyList<string> evictable = manager.Liveness.GetEvictable(now, grace);
        if (evictable.Count == 0)
            return;

        foreach (string endpoint in evictable)
        {
            // Only evict members that are still in the roster.
            ClusterMember? member = roster.Members.FirstOrDefault(m => m.Endpoint == endpoint);
            if (member is null)
            {
                manager.Liveness.Remove(endpoint);
                continue;
            }

            // Don't evict self — a running node cannot be dead.
            if (endpoint == manager.LocalEndpoint)
            {
                manager.Liveness.Remove(endpoint);
                continue;
            }

            // Last-chance verification: the grace timer keys off the Dead-transition time, so a
            // node that returned from a restart after going Dead but before grace expiry would
            // still be evicted here — the incident-proven race (the Dead entry could not be
            // cleared by the node's return in time). One direct probe closes it: a response
            // resurrects the liveness entry and skips this candidate; the next tick re-evaluates.
            if (await manager.ProbeEndpointAliveAsync(endpoint).ConfigureAwait(false))
            {
                logger.LogWarning(
                    "[RaftSystemCoordinator] Skipping eviction of {Endpoint}: responded to last-chance probe; marked Alive",
                    endpoint);
                continue;
            }

            logger.LogWarning(
                "[RaftSystemCoordinator] Evicting Dead member {Endpoint} (dead > {Grace:g}); roster version {Version}",
                endpoint, grace, roster.MembershipVersion);

            // Tagged as an eviction so the committed roster records why the member left: the
            // evicted node reads that record to tell this apart from a departure it asked for
            // (see ClusterMembership.Departures).
            Send(new RaftSystemRequest(RaftSystemRequestType.RemoveMember, endpoint, member.NodeId, roster.MembershipVersion)
            {
                RemovalReason = ClusterDepartureReason.Evicted
            });

            // One eviction per tick — the coordinator loop processes them serially.
            return;
        }
    }

    /// <summary>
    /// Reads the <see cref="RaftSystemConfigKeys.Members"/> entry from
    /// <c>systemConfiguration</c> and updates <see cref="_cachedMembership"/>.
    /// A no-op when the key is absent (pre-seed transient).
    /// </summary>
    private void ApplyMembershipFromCache()
    {
        if (!systemConfiguration.TryGetValue(RaftSystemConfigKeys.Members, out string? membersJson))
            return;

        ClusterMembership? membership = JsonSerializer.Deserialize(membersJson, SystemJsonContext.Default.ClusterMembership);
        if (membership is null)
        {
            logger.LogError("ApplyMembershipFromCache: Failed to parse membership record");
            return;
        }

        // Accept only monotonically newer versions so that a slow ConfigReplicated replay
        // does not clobber a locally-updated cache that is already at a higher version.
        if (membership.MembershipVersion > _cachedMembership.MembershipVersion)
        {
            _cachedMembership = membership;
            manager.RaiseMembershipChanged(membership);
        }
    }

    /// <summary>
    /// Applies a restored P0 checkpoint payload (a <c>RaftSystemCheckpointSnapshot</c>) to
    /// <c>systemConfiguration</c>. Runs on the coordinator loop during WAL replay, strictly
    /// before any <c>ConfigRestored</c> delta above the checkpoint, so later deltas overwrite
    /// snapshot values in commit order. This is what lets a node whose P0 WAL was compacted
    /// past the original <c>members</c>/<c>partitions</c> records still reconstruct them:
    /// without it the node restores an empty roster (masked as Voter by the pre-seed
    /// fallback) and an empty partition map, and a P0 leader would even reseed a version-1
    /// roster over a mature cluster's committed membership history.
    /// </summary>
    private void ApplyRestoredCheckpointSnapshot(byte[] payload)
    {
        RaftSystemCheckpointSnapshot snapshot;
        try
        {
            snapshot = RaftSystemCoordinatorHelpers.UnserializeCheckpointSnapshot(payload);
        }
        catch (Exception ex)
        {
            logger.LogError(ex, "ApplyRestoredCheckpointSnapshot: Failed to parse checkpoint snapshot payload");
            return;
        }

        foreach (RaftSystemMessage entry in snapshot.Entries)
        {
            if (string.IsNullOrEmpty(entry.Key))
                continue;

            systemConfiguration[entry.Key] = entry.Value;
            logger.LogInfoRestoredSystemConfiguration(entry.Key);
        }

        // ApplyMembershipFromCache is version-monotonic, so replaying an older snapshot after a
        // newer delta (or after gossip already converged the cache) can never regress the roster.
        ApplyMembershipFromCache();
    }

    /// <summary>
    /// Builds the <c>RaftSystemCheckpointSnapshot</c> payload embedded in a P0 checkpoint
    /// proposal, or <c>null</c> when there is no system configuration yet. Called from the
    /// partition-executor thread at propose time (not the coordinator loop) — safe because
    /// <c>systemConfiguration</c> is a <see cref="ConcurrentDictionary{TKey,TValue}"/> and every
    /// value it holds is a complete committed record. A racing config commit can at worst make
    /// the payload one record newer than the checkpoint index; replay then re-applies the same
    /// record from the delta entry above the checkpoint, which is idempotent.
    /// </summary>
    internal byte[]? GetCheckpointSnapshotPayload() =>
        RaftSystemCoordinatorHelpers.SerializeCheckpointSnapshot(systemConfiguration);

    /// <summary>
    /// Shared pre-flight checks for all membership mutations.
    /// Returns false and completes <paramref name="completion"/> with the appropriate
    /// failure status if the request should be rejected without replication.
    /// </summary>
    private bool ValidateMembershipRequest(
        long expectedVersion,
        TaskCompletionSource<(RaftOperationStatus Status, long Generation)>? completion)
    {
        if (_membershipChangePending)
        {
            logger.LogWarning("[RaftSystemCoordinator] Membership change rejected: another change is in flight");
            completion?.TrySetResult((RaftOperationStatus.ConcurrentMembershipChange, 0));
            return false;
        }

        if (_cachedMembership.MembershipVersion != expectedVersion)
        {
            logger.LogWarning(
                "[RaftSystemCoordinator] Membership change rejected: expected version {Expected} but current is {Current}",
                expectedVersion, _cachedMembership.MembershipVersion);
            completion?.TrySetResult((RaftOperationStatus.StaleMembership, _cachedMembership.MembershipVersion));
            return false;
        }

        return true;
    }

    /// <summary>
    /// Replicates a new membership record, updates the local cache, and resolves
    /// <paramref name="completion"/>. Handles the retry/backoff loop identically to
    /// partition-map mutations.
    /// <para>
    /// <see cref="_membershipChangePending"/> is NOT cleared here — callers wrap this call in
    /// <c>try/finally { _membershipChangePending = false; }</c> so the flag is always
    /// released even if this method throws unexpectedly.
    /// </para>
    /// </summary>
    private async Task ReplicateMembership(
        ClusterMembership newMembership,
        TaskCompletionSource<(RaftOperationStatus Status, long Generation)>? completion,
        CancellationToken cancellationToken)
    {
        string json = JsonSerializer.Serialize(newMembership, SystemJsonContext.Default.ClusterMembership);
        RaftSystemMessage sysMessage = new() { Key = RaftSystemConfigKeys.Members, Value = json };

        try
        {
            for (int i = 0; i < MaxRetries; i++)
            {
                if (cancellationToken.IsCancellationRequested)
                {
                    completion?.TrySetCanceled(cancellationToken);
                    return;
                }

                RaftReplicationResult result = await Replicate(
                    RaftSystemConfig.RaftLogType, Serialize(sysMessage), true, cancellationToken
                ).ConfigureAwait(false);

                if (result.Status != RaftOperationStatus.Success)
                {
                    logger.LogWarning(
                        "ReplicateMembership: replication failed {Status} {LogIndex} Retry={Retry}",
                        result.Status, result.LogIndex, i);

                    // NodeIsNotLeader: someone else leads — hand the result back and stop.
                    // ProposalOutcomeUnknown: leadership moved with the proposal in flight — the
                    // membership entry may still commit via the new leader's §5.4.2 inherited
                    // commit, so retrying here risks a duplicate delta; stop and report the
                    // indeterminate status to the caller. StaleSystemConfiguration: the roster
                    // was built from a state that committed entries replaced; the same bytes can
                    // never become valid, so the caller re-reads and retries.
                    if (result.Status is RaftOperationStatus.NodeIsNotLeader
                        or RaftOperationStatus.ProposalOutcomeUnknown
                        or RaftOperationStatus.StaleSystemConfiguration)
                    {
                        completion?.TrySetResult((result.Status, 0));
                        return;
                    }

                    try { await Task.Delay(RetryDelay, cancellationToken).ConfigureAwait(false); }
                    catch (OperationCanceledException)
                    {
                        logger.LogWarning("[RaftSystemCoordinator] ReplicateMembership delay aborted on shutdown");
                        return;
                    }

                    if (i <= 8) continue;

                    completion?.TrySetResult((result.Status, 0));
                    return;
                }

                break;
            }

            systemConfiguration[RaftSystemConfigKeys.Members] = json;
            _cachedMembership = newMembership;
            manager.RaiseMembershipChanged(newMembership);

            // Raft §6 self-removal: if this node is no longer a voter in the new
            // configuration, step down from every partition it currently leads so
            // followers can elect a new leader without waiting for a heartbeat timeout.
            //
            // Deliberate: this also fires when the P0 leader commits its OWN Voter -> Leaving
            // (decommission drain), not only on removal. A leader that is no longer a roster
            // voter must not keep committing on roster-quorum partitions, and stepping down is
            // the conservative §6 answer. The collateral is accepted: a draining ex-leader also
            // loses its user-range leaderships and — because the campaign gates require
            // LocalRole == Voter — cannot re-win them; each range's surviving voters elect a new
            // leader, which then serves as the evacuation's replication source. Only the node
            // executing ReplicateMembership (the P0 leader) takes this path; a draining follower
            // applies the roster via ApplyMembershipFromCache and keeps all its leaderships.
            if (!newMembership.Members.Any(m => m.Endpoint == manager.LocalEndpoint && m.Role == ClusterMemberRole.Voter))
                FireAndForget.Observe(StepDownSelfRemovedAsync(), logger, "StepDownSelfRemoved");

            completion?.TrySetResult((RaftOperationStatus.Success, newMembership.MembershipVersion));
        }
        catch (OperationCanceledException)
        {
            completion?.TrySetCanceled(cancellationToken);
            throw;
        }
        catch (Exception)
        {
            completion?.TrySetResult((RaftOperationStatus.Errored, 0));
            throw;
        }
    }

    /// <summary>
    /// Steps down from every partition this node currently leads after the committed
    /// membership record has removed it from the voter set.  Called fire-and-forget
    /// from <see cref="ReplicateMembership"/> so the completion TCS is resolved without
    /// waiting for election convergence; failures are logged and swallowed.
    /// </summary>
    private async Task StepDownSelfRemovedAsync()
    {
        List<int> partitionIds = [RaftSystemConfig.SystemPartition, ..manager.Partitions.Keys];

        foreach (int partitionId in partitionIds)
        {
            try
            {
                if (await manager.AmILeaderQuick(partitionId).ConfigureAwait(false))
                    await manager.StepDownWithoutSuccessorWaitAsync(partitionId).ConfigureAwait(false);
            }
            catch (Exception ex)
            {
                logger.LogWarning("StepDownSelfRemoved: partition {PartitionId}: {Message}", partitionId, ex.Message);
            }
        }
    }

    /// <summary>
    /// Appends a new node as a <see cref="ClusterMemberRole.Learner"/> to the committed roster.
    /// Rejected if another change is in flight or the expected version is stale.
    /// </summary>
    private async Task TryAddMember(RaftSystemRequest message, CancellationToken cancellationToken)
    {
        TaskCompletionSource<(RaftOperationStatus, long)>? completion = message.Completion;

        if (!ValidateMembershipRequest(message.ExpectedMembershipVersion, completion))
            return;

        string endpoint = message.MemberEndpoint ?? "";

        if (string.IsNullOrEmpty(endpoint))
        {
            logger.LogWarning("TryAddMember: Endpoint is null or empty; rejecting");
            completion?.TrySetResult((RaftOperationStatus.Errored, 0));
            return;
        }

        if (_cachedMembership.Members.Any(m => m.Endpoint == endpoint))
        {
            // Idempotent: a previous AddMember committed but the JoinResponse was lost, so the
            // joiner retried. Treat this as success so the caller can proceed past the admission
            // loop without waiting for the 60 s timeout. Return the current version so the joiner
            // can log the correct roster version.
            logger.LogInfoAddMemberAlreadyInRoster(endpoint, _cachedMembership.MembershipVersion);
            completion?.TrySetResult((RaftOperationStatus.Success, _cachedMembership.MembershipVersion));
            return;
        }

        long newVersion = _cachedMembership.MembershipVersion + 1;

        ClusterMembership newMembership = new()
        {
            MembershipVersion = newVersion,
            Members =
            [
                .._cachedMembership.Members,
                new ClusterMember
                {
                    Endpoint = endpoint,
                    NodeId = message.MemberNodeId,
                    Role = ClusterMemberRole.Learner,
                    JoinedVersion = newVersion
                }
            ],
            // A re-admitted endpoint starts over: its old departure record must not colour a
            // later exclusion.
            Departures = _cachedMembership.DeparturesAfterAdmission(endpoint)
        };

        _membershipChangePending = true;
        logger.LogInfoAddMemberAddingLearner(endpoint, newVersion);

        try
        {
            await ReplicateMembership(newMembership, completion, cancellationToken).ConfigureAwait(false);
        }
        finally
        {
            _membershipChangePending = false;
        }
    }

    /// <summary>
    /// Promotes a committed <see cref="ClusterMemberRole.Learner"/> to
    /// <see cref="ClusterMemberRole.Voter"/>. The node enters quorum at the commit point.
    /// </summary>
    private async Task TryPromoteMember(RaftSystemRequest message, CancellationToken cancellationToken)
    {
        TaskCompletionSource<(RaftOperationStatus, long)>? completion = message.Completion;

        if (!ValidateMembershipRequest(message.ExpectedMembershipVersion, completion))
            return;

        string endpoint = message.MemberEndpoint ?? "";

        ClusterMember? member = _cachedMembership.Members.FirstOrDefault(m => m.Endpoint == endpoint);
        if (member is null)
        {
            logger.LogError("TryPromoteMember: Endpoint {Endpoint} not found in roster", endpoint);
            completion?.TrySetResult((RaftOperationStatus.Errored, 0));
            return;
        }

        if (member.Role != ClusterMemberRole.Learner)
        {
            logger.LogError(
                "TryPromoteMember: Endpoint {Endpoint} is not a Learner (Role={Role})",
                endpoint, member.Role);
            completion?.TrySetResult((RaftOperationStatus.Errored, 0));
            return;
        }

        long newVersion = _cachedMembership.MembershipVersion + 1;

        ClusterMembership newMembership = new()
        {
            MembershipVersion = newVersion,
            Members = _cachedMembership.Members
                .Select(m => m.Endpoint == endpoint
                    ? new ClusterMember { Endpoint = m.Endpoint, NodeId = m.NodeId, Role = ClusterMemberRole.Voter, JoinedVersion = m.JoinedVersion }
                    : m)
                .ToList(),
            Departures = _cachedMembership.Departures
        };

        _membershipChangePending = true;
        // Warning, like the eviction that may have opened the reduced-voter window this closes: both
        // must be visible in a Warning-only log.
        logger.LogWarnPromoteMemberToVoter(endpoint, newVersion, newMembership.Members.Count(m => m.Role == ClusterMemberRole.Voter));

        try
        {
            await ReplicateMembership(newMembership, completion, cancellationToken).ConfigureAwait(false);
        }
        finally
        {
            _membershipChangePending = false;
        }
    }

    /// <summary>
    /// The number of committed <c>Voter</c> members, other than <paramref name="endpoint"/>, that
    /// hold data. This is the count the removal checks compare against 1.
    /// <para>
    /// Members in <see cref="RaftConfiguration.PlaceholderVoters"/> are left out. They vote and
    /// acknowledge appends, so they still count in every majority, but they store nothing and
    /// never lead. A roster that keeps only such voters cannot serve its data again, and a restart
    /// restores the same roster. With the set empty this is the plain count of the other voters.
    /// </para>
    /// </summary>
    private int CountRemainingDataVoters(string endpoint)
    {
        RaftConfiguration configuration = manager.Configuration;
        int remaining = 0;

        foreach (ClusterMember m in _cachedMembership.Members)
        {
            if (m.Role == ClusterMemberRole.Voter && m.Endpoint != endpoint && !configuration.IsPlaceholderVoter(m.Endpoint))
                remaining++;
        }

        return remaining;
    }

    /// <summary>
    /// Commits a roster role transition for the decommission drain:
    /// <c>Voter → Leaving</c> starts a drain, <c>Leaving → Voter</c> rolls one back.
    /// <para>
    /// Guards, in order: idempotent success when the member already holds the target role (the
    /// caller's retry loop may re-send after a lost response); only one member may be
    /// <c>Leaving</c> at a time — enforced against the <b>committed roster</b>, not
    /// <see cref="_membershipChangePending"/>, because a drain lasts minutes while the latch only
    /// covers one replication window; and <c>Voter → Leaving</c> must leave at least one voter
    /// (the transition removes the node from roster-level quorum at its commit point, exactly
    /// like a removal).
    /// </para>
    /// <para>
    /// <see cref="RaftOperationStatus.MemberNotFound"/> on a rollback means the placement pass
    /// already committed the final removal — the race is resolved in favour of the removal, and
    /// the caller must treat the node as departed.
    /// </para>
    /// </summary>
    private async Task TrySetMemberRole(RaftSystemRequest message, CancellationToken cancellationToken)
    {
        TaskCompletionSource<(RaftOperationStatus, long)>? completion = message.Completion;

        if (!ValidateMembershipRequest(message.ExpectedMembershipVersion, completion))
            return;

        string endpoint = message.MemberEndpoint ?? "";
        ClusterMemberRole targetRole = message.MemberTargetRole;

        ClusterMember? member = _cachedMembership.Members.FirstOrDefault(m => m.Endpoint == endpoint);
        if (member is null)
        {
            logger.LogWarning("TrySetMemberRole: Endpoint {Endpoint} not found in roster", endpoint);
            completion?.TrySetResult((RaftOperationStatus.MemberNotFound, _cachedMembership.MembershipVersion));
            return;
        }

        if (member.Role == targetRole)
        {
            // Idempotent: a previous SetMemberRole committed but the response was lost and the
            // caller retried. Report success at the current version so the retry loop proceeds.
            completion?.TrySetResult((RaftOperationStatus.Success, _cachedMembership.MembershipVersion));
            return;
        }

        switch (targetRole)
        {
            case ClusterMemberRole.Leaving:
                if (member.Role != ClusterMemberRole.Voter)
                {
                    // A Learner has nothing to drain — remove it directly.
                    logger.LogError("TrySetMemberRole: {Endpoint} is {Role}; only a Voter can start draining", endpoint, member.Role);
                    completion?.TrySetResult((RaftOperationStatus.Errored, 0));
                    return;
                }

                // One drain at a time, enforced on committed state: two concurrent Leaving
                // members would shrink the voter set by two before either evacuation completes.
                // Deliberately NOT _membershipChangePending — that latch only covers a single
                // replication window (seconds), while a drain holds the role for minutes.
                if (_cachedMembership.Members.Any(m => m.Role == ClusterMemberRole.Leaving))
                {
                    logger.LogWarning("TrySetMemberRole: another member is already Leaving; refusing drain of {Endpoint}", endpoint);
                    completion?.TrySetResult((RaftOperationStatus.DrainInProgress, 0));
                    return;
                }

                // Mirror TryRemoveMember's quorum-safety precondition: the voter set shrinks at
                // this commit point, so refuse a transition that would leave zero voters that
                // hold data (see CountRemainingDataVoters).
                int remainingVoters = CountRemainingDataVoters(endpoint);
                if (remainingVoters < 1)
                {
                    logger.LogError("TrySetMemberRole: Refusing to drain {Endpoint} — would leave {Remaining} voter(s) that hold data", endpoint, remainingVoters);
                    completion?.TrySetResult((RaftOperationStatus.InsufficientVoters, 0));
                    return;
                }

                break;

            case ClusterMemberRole.Voter:
                if (member.Role != ClusterMemberRole.Leaving)
                {
                    // Learner → Voter stays on the PromoteMember path (it has catch-up gating).
                    logger.LogError("TrySetMemberRole: {Endpoint} is {Role}; only a Leaving member can roll back to Voter", endpoint, member.Role);
                    completion?.TrySetResult((RaftOperationStatus.Errored, 0));
                    return;
                }

                break;

            default:
                logger.LogError("TrySetMemberRole: target role {Role} is not a valid transition", targetRole);
                completion?.TrySetResult((RaftOperationStatus.Errored, 0));
                return;
        }

        long newVersion = _cachedMembership.MembershipVersion + 1;

        ClusterMembership newMembership = new()
        {
            MembershipVersion = newVersion,
            Members = _cachedMembership.Members
                .Select(m => m.Endpoint == endpoint
                    ? new ClusterMember { Endpoint = m.Endpoint, NodeId = m.NodeId, Role = targetRole, JoinedVersion = m.JoinedVersion }
                    : m)
                .ToList(),
            Departures = _cachedMembership.Departures
        };

        _membershipChangePending = true;
        logger.LogInfoSetMemberRole(endpoint, member.Role, targetRole, newVersion);

        try
        {
            await ReplicateMembership(newMembership, completion, cancellationToken).ConfigureAwait(false);
        }
        finally
        {
            _membershipChangePending = false;
        }

        // A committed Leaving role creates evacuation work now — kick one pass instead of
        // waiting up to a full PlacementPassInterval (same pattern as TryRemoveMember below).
        if (targetRole == ClusterMemberRole.Leaving && _cachedMembership.MembershipVersion >= newVersion)
            Send(new RaftSystemRequest(RaftSystemRequestType.RunPlacementPass));
    }

    /// <summary>
    /// Removes a node from the committed roster (graceful leave, drain completion, operator
    /// removal, or failure-driven eviction). Quorum shrinks at the commit point; single-server
    /// safety is preserved because changes are applied one node at a time. The request's
    /// <see cref="RaftSystemRequest.RemovalReason"/> is recorded in the new roster's
    /// <see cref="ClusterMembership.Departures"/>, which is how the removed node later learns
    /// whether it was evicted or left by request.
    /// </summary>
    private async Task TryRemoveMember(RaftSystemRequest message, CancellationToken cancellationToken)
    {
        TaskCompletionSource<(RaftOperationStatus, long)>? completion = message.Completion;

        if (!ValidateMembershipRequest(message.ExpectedMembershipVersion, completion))
            return;

        string endpoint = message.MemberEndpoint ?? "";

        ClusterMember? member = _cachedMembership.Members.FirstOrDefault(m => m.Endpoint == endpoint);
        if (member is null)
        {
            // Idempotent: the endpoint is already absent — a previous RemoveMember committed but
            // the response was lost before the caller saw it. Treat as success so the caller's
            // retry loop does not spin to timeout.
            logger.LogInfoRemoveMemberNotInRoster(endpoint, _cachedMembership.MembershipVersion);
            completion?.TrySetResult((RaftOperationStatus.Success, _cachedMembership.MembershipVersion));
            return;
        }

        // Quorum-safety precondition: at least 1 voter that holds data must remain after removal
        // so the cluster can still commit entries (single-node commit is supported — see commit
        // 3fe6cae). Placeholder voters do not count (see CountRemainingDataVoters).
        // We do NOT gate non-Voter (Learner/Leaving) removals — those don't affect quorum.
        if (member.Role == ClusterMemberRole.Voter)
        {
            int remainingVoters = CountRemainingDataVoters(endpoint);
            if (remainingVoters < 1)
            {
                // Would leave zero voters that hold data: cluster becomes permanently unavailable.
                // Return InsufficientVoters so the caller gives up immediately rather than
                // retrying — this is a permanent condition, not a transient one.
                logger.LogError("TryRemoveMember: Refusing to remove {Endpoint} — would leave {Remaining} voter(s) that hold data, making the cluster unavailable",
                    endpoint, remainingVoters);
                completion?.TrySetResult((RaftOperationStatus.InsufficientVoters, 0));
                return;
            }
        }

        long newVersion = _cachedMembership.MembershipVersion + 1;

        // The reason travels with the committed roster. This is the only place that knows it —
        // the request says whether the eviction driver or a leave/drain/operator asked — and the
        // removed node is the one that needs it: an evicted node must void its own leave request
        // and auto-rejoin, a node removed by request must stay out, and the member list alone
        // reads the same either way.
        ClusterMembership newMembership = new()
        {
            MembershipVersion = newVersion,
            Members = _cachedMembership.Members.Where(m => m.Endpoint != endpoint).ToList(),
            Departures = _cachedMembership.DeparturesAfterRemoval(endpoint, newVersion, message.RemovalReason)
        };

        _membershipChangePending = true;
        logger.LogInfoRemoveMember(endpoint, newVersion, message.RemovalReason);

        try
        {
            await ReplicateMembership(newMembership, completion, cancellationToken).ConfigureAwait(false);
        }
        finally
        {
            _membershipChangePending = false;
        }

        // A committed removal makes every range that had a replica on the departed node
        // under-replicated — kick one placement pass now instead of waiting up to a full
        // PlacementPassInterval. This site also covers dead-node eviction, which enqueues its
        // RemoveMember through this handler. ReplicateMembership returns void; success is
        // observable as the cache having adopted the new version. Self-enqueue is safe (the
        // channel is unbounded) and the pass is idempotent.
        if (_cachedMembership.MembershipVersion >= newVersion)
            Send(new RaftSystemRequest(RaftSystemRequestType.RunPlacementPass));
    }

    // ── Static helpers (bodies live in RaftSystemCoordinatorHelpers) ──────────

    internal static List<RaftPartitionRange> DivideIntoRanges(int numberOfRanges) =>
        RaftSystemCoordinatorHelpers.DivideIntoRanges(numberOfRanges);

    internal static byte[] Serialize(RaftSystemMessage message) =>
        RaftSystemCoordinatorHelpers.Serialize(message);

    private static RaftSystemMessage Unserialize(byte[] serializedData) =>
        RaftSystemCoordinatorHelpers.Unserialize(serializedData);

    private int _stopped;

    /// <summary>
    /// Returns true once <see cref="Stop"/> has been called.
    /// Used by <c>RaftManager.ReceiveLeave</c> to fail-fast without posting
    /// to the coordinator channel, which is already completed at that point.
    /// </summary>
    internal bool IsStopped => _stopped != 0;

    // ── Lifecycle ──────────────────────────────────────────────────────────

    /// <summary>
    /// Signals the coordinator to stop: cancels in-flight async work immediately,
    /// then completes the channel so the background loop drains and exits.
    /// Idempotent — safe to call multiple times.
    /// </summary>
    internal void Stop()
    {
        if (Interlocked.Exchange(ref _stopped, 1) != 0)
            return;

        // Cancel first so any in-flight ReplicateSystemLogs / Task.Delay returns promptly.
        _cts.Cancel();
        _channel.Writer.TryComplete();
    }

    public void Dispose()
    {
        Stop(); // cancels _cts and completes channel; loop exits promptly
#if !KOMMANDER_THREAD_FREE
        try { _loop.Wait(TimeSpan.FromSeconds(5)); } catch { /* ignore shutdown races */ }
#endif
        // The thread-free build does not wait: on a single-threaded host the loop cannot run while
        // this thread waits, so the wait always spun for its full timeout. The loop is cancelled
        // and its channel is complete, so it exits at its next await.
        _cts.Dispose();
    }
}
