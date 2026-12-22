using System.Buffers;
using System.Diagnostics;
using Kommander.Communication.Grpc;
using Kommander.Consensus;
using Kommander.Data;
using Kommander.Diagnostics;
using Kommander.Gossip;
using Kommander.Logging;
using Kommander.Scheduling;
using Kommander.Support.Collections;
using Kommander.System;
using Kommander.Time;
using Kommander.WAL.Data;
using Microsoft.Extensions.Logging;

namespace Kommander;

/// <summary>
/// Plain Raft partition state machine extracted from <see cref="RaftStateActor"/>.
/// Has no Nixie dependency and can be instantiated directly in tests.
/// </summary>
public sealed class RaftPartitionStateMachine
{
    private readonly IRaftPartitionHost host;
    private readonly IRaftWalFacade wal;
    private readonly IRaftOperationReplySink replySink;
    private readonly ILogger<IRaft> logger;












    /// <summary>
    /// Encapsulates in-flight snapshot-send guard, chunked send loop, and
    /// install-complete callback. Initialized in constructor after <c>postToExecutor</c>
    /// is wired so the sender can always read the current value via the closure.
    /// </summary>
    private readonly SnapshotSender snapshotSender;

    // ── re-seed state ──────────────────────────────────────────────────────────────────────────
    // Follower side: when this replica asked its leader for a snapshot (0 = no request pending) and
    // which leader it asked. Committed applies are held for the life of the request.
    private long reseedRequestedTicks;

    private string reseedRequestedFrom = "";

    // Leader side: followers that asked to be re-seeded, each waiting for a checkpoint newer than the
    // one current when it asked, so the snapshot's index is above anything the follower had applied.
    private readonly Dictionary<string, PendingReseed> pendingReseeds = [];

    private sealed class PendingReseed
    {
        public long BaselineCheckpoint;

        public long RequestedTicks;

        public bool CheckpointProposed;
    }

    /// <summary>
    /// Posts a <see cref="RaftRequest"/> back to the partition executor from a background thread
    /// so completions such as <see cref="RaftRequestType.SnapshotInstalled"/> can update state
    /// under the single-owner guarantee without introducing re-entrancy.
    /// Set by <see cref="RaftPartition"/> at construction time; <see langword="null"/> in unit tests.
    /// </summary>
    private Action<RaftRequest>? postToExecutor;


    /// <summary>
    /// The consensus nucleus — term, role, commit/apply frontiers, quiescence, promotion barrier.
    /// Shared with every extracted collaborator; see <see cref="RaftPartitionCoreState"/> for why
    /// this is the one piece of state that is shared rather than owned.
    /// </summary>
    private readonly RaftPartitionCoreState coreState = new();

    /// <summary>Rate-limited diagnostic logging for the three storm-prone conditions on this
    /// partition's hot paths; see <see cref="RaftPartitionLogThrottle"/>.</summary>
    private readonly RaftPartitionLogThrottle logThrottle;

    /// <summary>Open non-contiguous-backfill refusal episodes for this leader's followers;
    /// see <see cref="NonContiguousBackfillTracker"/>.</summary>
    private readonly NonContiguousBackfillTracker backfillTracker;

    /// <summary>Read-index leadership confirmation and check-quorum bookkeeping;
    /// see <see cref="ReadIndexCoordinator"/>.</summary>
    private readonly ReadIndexCoordinator readIndex;

    /// <summary>Per-follower replication progress, reported commit frontiers, and repair notes;
    /// see <see cref="ReplicationTracker"/>.</summary>
    private readonly ReplicationTracker tracker;

    /// <summary>Follower-side snapshot install (Raft Rule 7); see
    /// <see cref="SnapshotInstaller"/>.</summary>
    private readonly SnapshotInstaller snapshotInstaller;

    /// <summary>In-flight proposals, client tickets and pending WAL operations;
    /// see <see cref="ProposalRegistry"/>.</summary>
    private readonly ProposalRegistry proposals;

    /// <summary>Pre-vote, election, and the vote-granting side of RequestVote;
    /// see <see cref="ElectionCoordinator"/>.</summary>
    private readonly ElectionCoordinator election;

    /// <summary>Committed-entry delivery to the consumer and its ordering rules;
    /// see <see cref="LogApplicator"/>.</summary>
    private readonly LogApplicator applier;

    /// <summary>A follower's committed-entry delivery after its ack, in turns of its own (<see cref="RaftConfiguration.FollowerApplyInOwnTurn"/>).</summary>
    private readonly FollowerApplyLane applyLane;

    /// <summary>Outbound AppendEntries and bounded catch-up reads; see
    /// <see cref="BackfillSender"/>.</summary>
    private readonly BackfillSender sender;

    /// <summary>The periodic leader beat, its backfill triggers, and the handshake;
    /// see <see cref="HeartbeatDriver"/>.</summary>
    private readonly HeartbeatDriver heartbeats;

    /// <summary>The follower side of AppendEntries; see <see cref="FollowerAppendHandler"/>.</summary>
    private readonly FollowerAppendHandler followerAppend;

    /// <summary>Leader-side handling of follower acks; see <see cref="ReplicationAckProcessor"/>.</summary>
    private readonly ReplicationAckProcessor ackProcessor;

    /// <summary>Leader write entry points (propose/checkpoint/commit/rollback);
    /// see <see cref="LogReplicator"/>.</summary>
    private readonly LogReplicator replicator;

    /// <summary>Routes durable WAL completions back to the operation that enqueued them;
    /// see <see cref="WalCompletionRouter"/>.</summary>
    private readonly WalCompletionRouter walCompletions;

    /// <summary>
    /// With voter peers present, the promotion completeness gate refuses this many consecutive
    /// same-hole promotions before it self-repairs (truncates the orphaned tail above the
    /// contiguous frontier) and serves. Each refused promotion hands the term back to the
    /// electorate; a voter with a fresher contiguous log denies this node's vote requests and wins
    /// the term itself, so winning this many consecutive elections over the SAME hole is quorum
    /// evidence that no reachable voter holds the missing range — refusing further would leave the
    /// partition permanently leaderless (a hole is only ever repaired by a serving leader's
    /// backfill, which requires a leader to exist).
    /// <para>A count is not a clock: at a 2 s election timeout this budget is spent long before a
    /// restarting voter is back, and that voter is the likeliest holder of the range. While a voter
    /// peer is not Alive the escape therefore also waits out
    /// <see cref="RaftConfiguration.SelfRepairPeerDownGrace"/> — see
    /// <see cref="SelfRepairGraceHolds"/>.</para>
    /// </summary>
    private const int MaxPresenceGateRefusals = 3;

    /// <summary>
    /// Consecutive promotions refused by the completeness gate over the same hole, identified by
    /// its lower edge <see cref="lastPresenceRefusalPresent"/>. Reset when the gate passes, when
    /// the contiguous frontier moves (a repair landed), or after the self-repair escape.
    /// <para>The max log id is deliberately NOT part of the key. Entries keep landing ABOVE an
    /// unrepaired hole — every other winner's barrier no-op is one — and none of them repairs
    /// anything. Keying on (present, max) reset the count on every such write, so it could never
    /// reach its cap: a CamusDB Caraxes fault soak logged 598 refusals, every one of them
    /// <c>(1/12)</c>, over a hole whose lower edge never moved in 59 minutes.</para>
    /// </summary>
    private int presenceGateRefusals;

    /// <summary>Contiguous frontier recorded at the last completeness-gate refusal (-1 = none).</summary>
    private long lastPresenceRefusalPresent = -1;

    /// <summary>
    /// Extended refusal cap used by both promotion gates while a fresher live voter is known
    /// (see <see cref="ElectionCoordinator.KnowsFresherAliveVoter"/>): that voter can win the term
    /// and repair this node by backfill, so destructive self-repair is deferred longer — but not
    /// forever, because "known and Alive" does not guarantee "will campaign" (its own elections
    /// can be suppressed), and an unbounded deferral is the same wedge the caps exist to break.
    /// </summary>
    private const int MaxDeferredGateRefusals = 12;

    /// <summary>
    /// Consecutive promotions refused because the committed drain could not reach the commit
    /// frontier (over the same (<see cref="lastDrainRefusalApplied"/>,
    /// <see cref="lastDrainRefusalFrontier"/>) shape). The committed-drain guard previously
    /// refused UNBOUNDED with voter peers present; when a voter majority shared the same WAL hole
    /// that refusal loop left the partition leaderless for the rest of a Jepsen run (~18k
    /// refusals in run 32690955741). Mirrors the presence-gate counter: same-shape
    /// wins are quorum evidence that no reachable voter holds the missing range.
    /// </summary>
    private int drainGateRefusals;

    /// <summary>Applied index recorded at the last committed-drain refusal (-1 = none).</summary>
    private long lastDrainRefusalApplied = -1;

    /// <summary>Commit frontier recorded at the last committed-drain refusal (-1 = none).</summary>
    private long lastDrainRefusalFrontier = -1;

    /// <summary>
    /// Monotonic tick of the FIRST refusal in the current same-shape committed-drain streak
    /// (0 = no streak). The peer-down grace is measured from here, not from the latest refusal, so
    /// the wait covers a peer restart rather than restarting with every election round. Reset with
    /// the counter, which is what makes a real repair (a shape change) restart the grace too.
    /// </summary>
    private long drainRefusalStreakTicks;

    /// <summary>
    /// Monotonic tick of the FIRST refusal in the current same-hole completeness-gate streak
    /// (0 = no streak). See <see cref="drainRefusalStreakTicks"/>.
    /// </summary>
    private long presenceRefusalStreakTicks;























    /// <summary>
    /// Externally visible node state (served to <c>GetNodeState</c>, which backs the
    /// <c>AmILeader</c> fallback path). Reports <see cref="RaftNodeState.Candidate"/> while this
    /// node has won an election but has not yet published leadership (promotion barrier pending):
    /// the raw <c>NodeState</c> is already <c>Leader</c> so replication acks and heartbeats work,
    /// but leaking <c>Leader</c> here would reopen the inherited-entry serving hole that gating
    /// <see cref="IRaftPartitionHost.Leader"/> closes — <c>AmILeaderQuick</c> treats a
    /// <c>Leader</c> state reply as authoritative.
    /// <para>Safe to read from any thread: <see cref="RaftPartitionCoreState.NodeState"/> is volatile-published and
    /// <see cref="IRaftPartitionHost.Leader"/> is a volatile reference, so an off-thread reader
    /// sees a recent (possibly one-transition-stale) role but never a torn or resurrected one.
    /// The <c>Leader != LocalEndpoint</c> demotion to <c>Candidate</c> is what makes the
    /// off-thread read safe to expose: a role read that races ahead of the leadership
    /// publication point degrades to <c>Candidate</c>, never to a premature <c>Leader</c>.</para>
    /// </summary>
    public RaftNodeState NodeState =>
        coreState.NodeState == RaftNodeState.Leader && host.Leader != host.LocalEndpoint
            ? RaftNodeState.Candidate
            : coreState.NodeState;

    /// <summary>
    /// Whether this replica is quiesced (see <see cref="RaftConfiguration.EnableQuiescence"/>).
    /// A cross-thread read of scheduling state, for tests and diagnostics: it may be one
    /// transition stale, never torn.
    /// </summary>
    internal bool Quiesced => coreState.Quiesced;
    public long CurrentTerm => coreState.CurrentTerm;

    /// <summary>Off-thread view of the current term — see <see cref="RaftPartitionCoreState.PublishedTerm"/>.</summary>
    public long PublishedTerm => coreState.PublishedTerm;

    /// <summary>
    /// Raises <see cref="IRaft.OnLeadershipLost"/> if a leadership stint of this node ended and was
    /// not reported yet (see <see cref="RaftPartitionCoreState.TryTakePendingLeadershipLoss"/>).
    /// Executor thread only. Handler failures are logged, never propagated: the demotion already
    /// happened and must not be undone or re-run because a consumer callback threw.
    /// </summary>
    internal async Task NotifyLeadershipLostIfPendingAsync()
    {
        if (!coreState.TryTakePendingLeadershipLoss(out long lostTerm))
            return;

        try
        {
            await host.InvokeLeadershipLost(host.PartitionId, lostTerm).ConfigureAwait(false);
        }
        catch (Exception ex)
        {
            logger.LogError(
                "[{LocalEndpoint}/{PartitionId}/{State}] OnLeadershipLost handler threw for term {Term}: {Message}",
                host.LocalEndpoint, host.PartitionId, coreState.NodeState, lostTerm, ex.Message);
        }
    }

    /// <summary>
    /// Off-thread leadership-confirmation fast path. Returns <see langword="true"/> when a
    /// published lease proves this node confirmed leadership within the last heartbeat interval
    /// AND the applied frontier covers the commit frontier — the same two halves the executor-side
    /// confirmation enforces, so a caller may treat a hit exactly like a completed
    /// <c>ConfirmLeadership</c> round. A miss means nothing: the caller must fall through to the
    /// executor path, never fail.
    /// <para><b>Thread safety.</b> Reads only volatile-published state: the lease reference,
    /// <see cref="RaftPartitionCoreState.NodeState"/>, <see cref="IRaftPartitionHost.Leader"/>, and
    /// the volatile commit/apply frontiers. Every demotion or term change kills the lease on the
    /// executor thread before or with the transition (see <see cref="RaftPartitionCoreState"/>),
    /// and the heartbeat-interval window bounds the residual race exactly as it bounds the
    /// executor-side fast path (pre-vote leader stickiness; see <c>ReadIndexCoordinator</c>).</para>
    /// <para><b>Read order matters:</b> the commit frontier is read BEFORE the applied frontier.
    /// The commit index is monotonic, so <c>applied &gt;= committed</c> under that order proves
    /// every entry acknowledged before this call is applied; the reverse order could miss one.</para>
    /// <para><b>The proof has a second premise:</b> no proposer holds an acknowledgement for an
    /// entry above the commit frontier. The leader therefore advances
    /// <see cref="RaftPartitionCoreState.LocalCommittedIndex"/> BEFORE it completes a proposal's
    /// waiter, at both sites that answer a committed entry
    /// (<c>ProposalRegistry.TryReleaseTicketOnQuorumDurable</c> and
    /// <c>WalCompletionRouter.ApplyLeaderCommitAsync</c>). A site that answers first lets a caller
    /// that confirms directly after its answer read a state without its own entry.</para>
    /// </summary>
    internal bool TryConfirmLeadershipFast()
    {
        if (!TryReadFreshLease(out _, out long committed))
            return false;

        long applied = coreState.LastAppliedIndex;
        return applied >= committed;
    }

    /// <summary>
    /// The first half of <see cref="TryConfirmLeadershipFast"/> on its own: a published lease that is
    /// fresh, on a node that is the published leader. <paramref name="readIndex"/> is the commit
    /// frontier read under that lease — what a reader must see applied before it may serve — and
    /// <paramref name="term"/> is the term the lease was confirmed in. The applied frontier is not
    /// checked here; <see cref="WaitForAppliedFrontierAsync"/> is the off-thread way to wait for it.
    /// </summary>
    internal bool TryReadFreshLease(out long term, out long readIndex)
    {
        term = -1;
        readIndex = -1;

        Consensus.LeadershipLease? lease = coreState.LeadershipLease;
        if (lease is null)
            return false;

        // Published-leader gate: while the promotion barrier is armed NodeState is Leader but the
        // leader is unpublished, and a confirmation must not leak through (same guard as the
        // executor path).
        if (coreState.NodeState != RaftNodeState.Leader || host.Leader != host.LocalEndpoint)
            return false;

        if (RaftMonotonic.Elapsed(lease.ConfirmedTicks, host.GetMonotonicTimestamp()) >= host.Configuration.HeartbeatInterval)
            return false;

        term = lease.Term;
        readIndex = coreState.LocalCommittedIndex;
        return true;
    }

    /// <summary>
    /// Off-thread second half of the lease fast path: parks the caller until the applied frontier covers
    /// <paramref name="readIndex"/>, then answers whether the lease is still a hit. This is what the
    /// executor-side confirmation does with its applied-frontier waiters, without the executor round:
    /// under a write stream the leader sits in the committed-but-not-yet-applied window a few percent of
    /// the time, and every read that landed in it used to pay a full <c>Ask(ConfirmLeadership)</c>.
    /// <para>True means the same thing a <see cref="TryConfirmLeadershipFast"/> hit means: the frontier
    /// covers the commit index read under a lease that is still fresh, on the same term, on the published
    /// leader. False means nothing — the lease lapsed, the term moved, the wait outlived
    /// <see cref="RaftConfiguration.LeadershipConfirmationTimeout"/>, or the caller cancelled — and the
    /// caller falls through to the executor path exactly as on a plain miss.</para>
    /// <para><b>Wake shape.</b> The reader parks on its own index
    /// (<see cref="RaftPartitionCoreState.RegisterAppliedFrontierWaiter"/>) and is signalled once, by
    /// the advance that covers it — not by every entry applied below it — and the deadline is one
    /// timed wait for the whole park, not one per wake. Under a leader that applies an 84-entry batch
    /// one entry at a time the first shape of this method cost ~37 pool work items and a timer promise
    /// per reader per batch; this one costs one continuation and one timed wait. A lease death releases
    /// parked readers early (they re-validate and miss), and a reader that gives up withdraws its
    /// registration so the registry holds live readers only.</para>
    /// </summary>
    internal async ValueTask<bool> WaitForAppliedFrontierAsync(long leaseTerm, long readIndex, CancellationToken cancellationToken)
    {
        IMonotonicTickSource tickSource = host.Configuration.TickSource;
        long deadlineTicks = host.GetMonotonicTimestamp()
            + (long)(host.Configuration.LeadershipConfirmationTimeout.TotalSeconds * tickSource.Frequency);

        // One pass per wake. A covering advance ends the loop on the next test (the frontier is
        // monotonic); a lease-death release wakes the reader below its index, and the lease check
        // then answers the miss.
        while (coreState.LastAppliedIndex < readIndex)
        {
            AppliedFrontierWaiter? waiter = coreState.RegisterAppliedFrontierWaiter(readIndex);
            if (waiter is null)
                break;      // covered while registering

            // The lease must still be live while the reader waits: a lapse or a term change during the
            // wait means the executor path decides, not this one. Checked AFTER the registration so a
            // lease death that lands between the two is caught here or by the release, never missed.
            if (!TryReadFreshLease(out long term, out _) || term != leaseTerm)
            {
                coreState.AbandonAppliedFrontierWaiter(waiter);
                return false;
            }

            long remainingTicks = deadlineTicks - host.GetMonotonicTimestamp();
            if (remainingTicks <= 0)
            {
                coreState.AbandonAppliedFrontierWaiter(waiter);
                return false;
            }

            try
            {
                // The remaining time is waited on the tick source that measured it. A real-time
                // wait here let a frozen simulated clock still expire the read on the machine's
                // speed.
                await tickSource.WaitAsync(waiter.Covered, TimeSpan.FromSeconds(remainingTicks / (double)tickSource.Frequency), cancellationToken).ConfigureAwait(false);
            }
            catch (TimeoutException)
            {
                coreState.AbandonAppliedFrontierWaiter(waiter);
                return false;
            }
            catch (OperationCanceledException)
            {
                coreState.AbandonAppliedFrontierWaiter(waiter);
                throw;
            }
        }

        return TryReadFreshLease(out long finalTerm, out _) && finalTerm == leaseTerm;
    }

    /// <summary>
    /// Test-only: snapshots this partition's consensus state into an immutable <see cref="RaftPartitionView"/>.
    /// Runs on the executor's single-writer thread (dispatched via <see cref="RaftRequestType.GetPartitionView"/>),
    /// so all mutable fields are read consistently and never observed torn by a polling thread. The WAL max
    /// index is read through the facade on the same thread.
    /// <para>The commit index is the PUBLISHED one (<see cref="IRaftWalFacade.GetDurableCommitIndex"/>): the
    /// view is an observer outside the replication protocol, and the protocol frontier advances before a
    /// write lands and regresses when it fails — which the simulation's monotonicity oracle rightly reads as
    /// an un-committed acknowledged entry.</para>
    /// </summary>
    public async Task<RaftPartitionView> GetPartitionView()
    {
        long maxWal = await wal.GetMaxLogAsync().ConfigureAwait(false);
        return new RaftPartitionView(
            Endpoint: host.LocalEndpoint,
            Partition: host.PartitionId,
            Role: coreState.NodeState,
            Term: coreState.CurrentTerm,
            Leader: host.Leader,
            CommitIndex: wal.GetDurableCommitIndex(),
            LastAppliedIndex: coreState.LastAppliedIndex,
            MaxWalIndex: maxWal,
            Quiesced: coreState.Quiesced,
            MemberRole: host.LocalRole,
            Peers: CollectPeerReplicationViews());
    }

    /// <summary>
    /// What this node believes about each peer's position, for the view.
    ///
    /// <para>Empty unless this node is leading. Only a leader tracks peers, so an empty list is a
    /// fact about the role rather than a value that could not be read.</para>
    ///
    /// <para>Runs on the executor's single-writer thread, like the rest of the view, so the tracker
    /// is never read while a replication acknowledgement is updating it.</para>
    /// </summary>
    private IReadOnlyList<RaftPeerReplicationView> CollectPeerReplicationViews()
    {
        if (coreState.NodeState != RaftNodeState.Leader)
            return [];

        IReadOnlyList<RaftNode> nodes = host.Nodes;
        List<RaftPeerReplicationView> peers = new(nodes.Count);

        foreach (RaftNode node in nodes)
        {
            bool known = tracker.TryGetCommitFrontier(node.Endpoint, out long frontier);

            peers.Add(new RaftPeerReplicationView(
                Endpoint: node.Endpoint,
                IsVoter: host.IsVoter(node.Endpoint),
                FrontierKnown: known,
                CommitFrontier: known ? frontier : -1,
                StartCommitIndex: tracker.GetStartCommitIndexOrDefault(node.Endpoint, -1),
                LastBackfillDecision: tracker.GetBackfillDecisionOrDefault(node.Endpoint)));
        }

        return peers;
    }

    /// <summary>
    /// The current election timeout for this partition. Exposed so callers with access to a seeded
    /// configuration can verify reproducibility without depending on wall-clock behaviour.
    /// </summary>
    public TimeSpan ElectionTimeout => coreState.ElectionTimeout;


    public RaftPartitionStateMachine(
        IRaftPartitionHost host,
        IRaftWalFacade wal,
        IRaftOperationReplySink replySink,
        ILogger<IRaft> logger)
    {
        this.host = host;
        this.wal = wal;
        this.replySink = replySink;
        this.logger = logger;

        // Identity for invariant violation reports only; see RaftPartitionCoreState.SetIdentity.
        coreState.SetIdentity(host.PartitionId, host.LocalEndpoint);

        // Collaborators are constructed in dependency order: state-owning leaves first, then the
        // ones that compose them. Everything here is called ON the executor thread and shares
        // `coreState`; nothing takes a reference back to this machine, so where a collaborator needs
        // core behaviour (promotion, step-down, heartbeat) it receives a named delegate instead.
        tracker = new ReplicationTracker(host);
        logThrottle = new RaftPartitionLogThrottle(host, coreState, logger);
        backfillTracker = new NonContiguousBackfillTracker(host, wal, coreState, logger);

        // Constructed before the BackfillSender, which owns the refusal-to-snapshot escalation:
        // every refused backfill batch — from the heartbeat round AND the ack fast-path — funnels
        // through the sender, so the escalation lives there rather than in the heartbeat driver.
        snapshotSender = new SnapshotSender(
            host,
            logger,
            () => coreState.NodeState,
            () => postToExecutor,
            (endpoint, idx) =>
            {
                tracker.AdvanceProgressFromSnapshotInstall(endpoint, idx, coreState.LocalCommittedIndex);
            },
            deferTransferTo: endpoint => tracker.IsReportingWalStall(endpoint));

        sender = new BackfillSender(host, wal, coreState, tracker, backfillTracker, snapshotSender, logThrottle, logger);
        proposals = new ProposalRegistry(host, coreState, logger, (node, ticket, logs) => sender.AppendLogToNode(node, ticket, logs));

        heartbeats = new HeartbeatDriver(host, wal, coreState, tracker, proposals, sender, snapshotSender, logThrottle, logger);
        readIndex = new ReadIndexCoordinator(host, coreState, replySink, logger, heartbeats.SendHeartbeat);
        applier = new LogApplicator(host, wal, coreState, proposals, readIndex, logger);
        applyLane = new FollowerApplyLane(host, wal, coreState, applier, () => postToExecutor);
        snapshotInstaller = new SnapshotInstaller(host, wal, coreState, logger, AdoptLeaderAsync,
            upToIndex => applier.DrainCommittedAppliesAsync(upToIndex));
        election = new ElectionCoordinator(host, wal, coreState, tracker, logger, BecomeLeaderAsync, FailAllActiveProposalWaiters, heartbeats.SendHeartbeat, proposals);
        followerAppend = new FollowerAppendHandler(host, wal, coreState, proposals, logThrottle, replySink, logger, AdoptLeaderAsync);
        ackProcessor = new ReplicationAckProcessor(host, wal, coreState, tracker, proposals, readIndex, sender, election, snapshotSender, logThrottle, logger, FailAllActiveProposalWaiters);
        replicator = new LogReplicator(host, wal, coreState, proposals, sender, replySink, logger);
        walCompletions = new WalCompletionRouter(host, wal, coreState, proposals, applier, applyLane, sender, logThrottle, replySink, logger, RevertUnpublishedPromotionAsync, ackProcessor.CompleteQuorum);
        ackProcessor.CommitAtQuorum = walCompletions.CommitAtQuorumAsync;
    }

    /// <summary>
    /// Wires the callback used to post messages back to the partition executor from background
    /// tasks (e.g., <see cref="RaftRequestType.SnapshotInstalled"/>).  Called once by
    /// <see cref="RaftPartition"/> immediately after the executor is created.
    /// </summary>
    public void SetPostToExecutor(Action<RaftRequest> post) => postToExecutor = post;

    /// <summary>
    /// Wires the quiesce-state-change callback.  Called once by <see cref="RaftPartition"/>
    /// at construction time so the manager's hot set stays in sync.
    /// </summary>
    internal void SetOnQuiesceChanged(Action<bool> callback) => coreState.OnQuiesceChanged = callback;


    private void CompleteReply(ulong? correlationId, RaftResponse response)
    {
        if (correlationId is not null)
            replySink.TryComplete(correlationId.Value, response);
    }


    /// <summary>
    /// Phase 1 of the nonblocking restore.  Initialises the heartbeat timestamp and
    /// loads the raw WAL entries through the I/O scheduler.  The returned list must be
    /// delivered back to the executor as a
    /// <see cref="RaftRequestType.RestoreLogsLoaded"/> maintenance event so that
    /// <see cref="CompleteRestoreAsync"/> runs under the single-owner guarantee.
    /// </summary>
    public ValueTask<IReadOnlyList<RaftLog>> StartRestoreAsync()
    {
        coreState.LastHeartbeat = host.HybridLogicalClock.TrySendOrLocalEvent(host.LocalNodeId);
        coreState.LastHeartbeatTicks = host.GetMonotonicTimestamp();
        return wal.LoadRestoreLogsAsync();
    }

    /// <summary>
    /// Phase 2 of the nonblocking restore.  Called on the executor thread after
    /// <see cref="StartRestoreAsync"/> has loaded logs from storage.  Replays the
    /// committed entries via the application replication callbacks, raises the
    /// current term to what storage recorded, and sends the initial handshake.
    ///
    /// <para><b>Every restored term is a floor, never an assignment.</b> The executor lets
    /// AppendEntries through while the restore is still running (an unrestored follower that
    /// stopped acking would stall its leader), so by the time this runs the live leader may
    /// already have taught this node a term above anything the log tail or the hard state recorded
    /// before the crash. Writing the stored value over it would regress the term (Raft §5.1).
    /// Under <see cref="Diagnostics.RaftInvariantPolicy.Throw"/> that faulted this method
    /// half-way: the partition then ran forever with <see cref="RaftPartitionCoreState.Restored"/>
    /// false — votes dropped, views refused, yet still acking appends and even winning elections
    /// (seen in the deterministic simulation: a restarted node that was the live leader and invisible
    /// to the harness).
    /// Under <see cref="Diagnostics.RaftInvariantPolicy.Log"/> the node simply ran at a stale term.
    /// Taking the maximum at every step makes the in-memory term the one value that only ever
    /// climbs, whichever source spoke last.</para>
    /// </summary>
    public async ValueTask CompleteRestoreAsync(IReadOnlyList<RaftLog> logs)
    {
        if (coreState.Restored)
            return;

        await wal.CompleteRestoreAsync(logs).ConfigureAwait(false);

        // The restore reports; this turn decides. Done before the hard state is seeded so a vote request
        // dispatched right after this turn already meets the quarantine.
        ApplyRestoreStorageVerdict(wal.GetRestoreStorageVerdict());

        long tailTerm = await wal.GetCurrentTermAsync().ConfigureAwait(false);
        if (tailTerm > coreState.CurrentTerm)
            coreState.CurrentTerm = tailTerm;

        // Seed durable Raft hard state. The term inferred from the log tail (above) can LAG the true
        // term — a crash after a term bump or a granted vote but before the next log write leaves the tail
        // behind. Trusting the tail alone would let the node regress its term and re-vote for a different
        // candidate in a term it already voted in (a split-brain hazard). The persisted hard state is
        // authoritative for the term; votedFor is restored into expectedLeaders so the "already voted for
        // someone else this term" guard in VoteAsync rejects a different candidate after a restart.
        // (Durability is the lighter, WAL-cadence guarantee — the very last vote before a power loss may
        // not have reached disk; see IWAL.PersistHardState.)
        (long CurrentTerm, string? VotedFor)? hardState = await wal.LoadHardStateAsync().ConfigureAwait(false);
        if (hardState is { } hs)
        {
            if (hs.CurrentTerm > coreState.CurrentTerm)
                coreState.CurrentTerm = hs.CurrentTerm;

            if (!string.IsNullOrEmpty(hs.VotedFor))
                election.RecordExpectedLeader(hs.CurrentTerm, hs.VotedFor);
        }

        // Seed the applied cursor to the frontier restore just replayed. wal.CompleteRestoreAsync
        // delivered every committed entry below the reconstructed commit frontier to the consumer (via
        // InvokeLogRestored / InvokeSystemLogRestored), but coreState.LastAppliedIndex stayed at its -1 init.
        // Without this seed, a restarted node that later wins an election would re-drain the entire
        // retained log from index 0 on promotion (BecomeLeaderAsync → DrainCommittedAppliesAsync),
        // delivering every committed entry to the consumer a SECOND time and holding the serial
        // partition executor for the full backlog before sending its first heartbeat — long enough to
        // risk another election round. GetCommitIndex() returns the highest committed id restore
        // applied (0 when none, since log ids start at 1), and ApplyLogToConsumerAsync applies the
        // identical committed-only filter, so seeding here makes that promotion drain a precise no-op
        // for already-restored entries while still draining anything committed after restore.
        coreState.LastAppliedIndex = wal.GetCommitIndex();

        logger.LogInfoWalRestored(host.LocalEndpoint, host.PartitionId, coreState.NodeState, logs.Count, 0L);

        await heartbeats.SendHandshakeAsync().ConfigureAwait(false);

        coreState.Restored = true;
    }

    /// <summary>
    /// Periodically checks partition leadership and drives elections when necessary.
    /// <para>
    /// <b>Quiesced followers</b> (when <see cref="RaftConfiguration.EnableQuiescence"/> is on
    /// and <see cref="RaftPartitionCoreState.Quiesced"/> is <see langword="true"/>): the per-partition heartbeat timer
    /// is ignored.  Instead, an election is triggered only when the SWIM failure detector marks
    /// the expected leader's node as <see cref="MemberLivenessState.Suspect"/> or
    /// <see cref="MemberLivenessState.Dead"/> — i.e. <c>GetNodeLiveness(leader) != Alive</c> —
    /// or when the remembered leadership is known to be over while its node stays Alive
    /// (<see cref="ElectionCoordinator.ExpectedLeadershipVacated"/>): the committed replica set no
    /// longer names the expected leader, or that node stated on the vote path that it leads nothing.
    /// On liveness alone every follower would stay calm forever in both cases. A quiesced follower
    /// with no leader recorded for its current term leaves quiescence on the tick.
    /// This relies on the invariant <c>PingInterval &lt; StartElectionTimeout</c>
    /// (validated at startup by <see cref="RaftConfiguration.Validate"/>): a SWIM Suspect fires
    /// after approximately one <c>PingInterval</c>, comfortably under <c>StartElectionTimeout</c>,
    /// so quiesced failover is not slower than normal election timeout.
    /// </para>
    /// <para>
    /// <b>Live-but-stalled-partition caveat:</b> if a leader's node stays <c>Alive</c> in SWIM
    /// but stops driving a specific partition (e.g. its executor wedges) while still answering
    /// SWIM pings, quiesced followers will not elect a new leader for that partition.  Accepted
    /// limitation for v1; mitigation would require per-partition sequence numbers in the SWIM
    /// ping payload.
    /// </para>
    /// </summary>
    public async Task CheckPartitionLeadershipAsync()
    {
        // Backstop for OnLeadershipLost: every demotion path notifies through the host's
        // leader-changed call, which takes the pending loss first; a path that demoted without
        // announcing a leader change still reports the loss here, one tick later.
        await NotifyLeadershipLostIfPendingAsync().ConfigureAwait(false);

        HLCTimestamp currentTime = host.HybridLogicalClock.TrySendOrLocalEvent(host.LocalNodeId);
        long nowTicks = host.GetMonotonicTimestamp();

        // Local durable-write stall: the age of the oldest WAL write this partition handed to the storage
        // engine that has not been answered. Read once per tick; it feeds the stall log in every state and
        // the leader's step-down watchdog below. The candidacy gate reads it again when a follower would
        // campaign (ElectionCoordinator).
        double pendingWriteAgeMs = wal.GetOldestPendingWriteAgeMs();
        logThrottle.ObserveWalStall(pendingWriteAgeMs, host.Configuration.WalStallWarnThreshold, nowTicks);

        // Storage integrity: a fail-stopped engine is polled here (the backend cannot call up into a
        // partition), a lost-entries quarantine lifts here once the leader has replicated past the
        // watermark, and an outstanding application-floor repair asks the leader for a snapshot here.
        await ObserveStorageIntegrityAsync().ConfigureAwait(false);

        // Read-index expiry runs in every node state, before any early return (including the
        // leader's quiesced one): on the leader it bounds rounds and chained waiters; on
        // followers it bounds WaitLocalApplication applied-frontier waiters — a stable follower
        // whose apply stalls has no leadership-loss transition to fail them, so the tick is the
        // only bound on their wait.
        if (readIndex.HasOutstandingWork)
            await readIndex.ExpireWaitersAsync(nowTicks).ConfigureAwait(false);

        // Retry a withheld committed drain. DrainCommittedAppliesAsync stops without delivering
        // when the next id is absent above the snapshot floor or is still Proposed — correct, since
        // delivering past it would skip it — on the understanding that a later drain picks the
        // entries up. On a follower the *only* thing that starts a drain is a WAL write completing
        // for this partition, and that is precisely what stops arriving: the leader ships entries
        // until the follower's commit index catches up, which happens whether or not anything was
        // applied, and from then on sends empty heartbeats that enqueue no write and complete
        // nothing. The blocking condition clears with nothing left to notice, and the applied
        // frontier stays where it stopped for good.
        //
        // Observed in Jepsen run 31750742525 as a node holding 74 entries having delivered none of
        // them, while the leader correctly computed gap=0 from the commit index that follower
        // itself reported. Every one of the 889 losses in that run was of this kind.
        //
        // Leaders are excluded: their mid-tenure delivery runs through CompleteLeaderCommit and the
        // deferred-applies buffer, and a second drain racing that is how the Jepsen leader-only
        // applied hole was created in the first place. This is a no-op when the frontier is already
        // covered.
        // A pending re-seed request holds committed applies; bound the hold so a leader that never
        // ships the snapshot (deposed, or stalled) cannot leave this replica silently behind forever.
        // A replica that came to lead meanwhile cannot be re-seeded either — its applies must run.
        if (reseedRequestedTicks != 0)
        {
            if (coreState.NodeState == RaftNodeState.Leader)
                await AbandonReseedRequestAsync("this replica now leads the partition").ConfigureAwait(false);
            else if (MonotonicElapsed(reseedRequestedTicks, nowTicks) >= host.Configuration.ReseedRequestTimeout)
                await AbandonReseedRequestAsync("the bound elapsed").ConfigureAwait(false);
        }

        // The withheld-drain retry described above. With the follower apply lane on, it is one lane
        // turn: it delivers the entries the lane holds from memory before it reads the WAL, and stays
        // within the turn budget (it queues the next turn when there is more). A queued turn it
        // overtakes finds less to do; a queued turn that was lost cannot strand the entries.
        if (coreState.NodeState != RaftNodeState.Leader)
        {
            if (applyLane.Enabled)
            {
                await applyLane.RunTurnAsync(posted: false).ConfigureAwait(false);
            }
            else
            {
                long commitFrontier = wal.GetCommitIndex();

                if (commitFrontier > coreState.LastAppliedIndex)
                    await applier.DrainCommittedAppliesAsync(commitFrontier).ConfigureAwait(false);
            }
        }

        switch (coreState.NodeState)
        {
            // if node is leader just send hearthbeats every Configuration.HeartbeatInterval
            case RaftNodeState.Leader:
            {
                // Promotion-barrier liveness bound: a leader whose barrier no-op never commits
                // (quorum lost right after the election) would otherwise heartbeat forever without
                // ever publishing leadership — followers stay suppressed and the partition wedges
                // with no serving leader. Revert to Follower so the election timeout can pick a
                // replacement (or re-elect this node, which arms a fresh barrier).
                if (coreState.LeadershipBarrierTicket != HLCTimestamp.Zero
                    && MonotonicElapsed(coreState.LeadershipBarrierArmedTicks, nowTicks) >= host.Configuration.LeadershipBarrierTimeout)
                {
                    // Name the peers whose disks are not answering: a barrier that cannot gather
                    // quorum while a voter reports a durable-write stall is that voter's fault, and
                    // a cluster re-running this election every few seconds for minutes (the Caraxes
                    // bank-leader-kill churn, terms 9 through 100+) needs the cause in the line that
                    // reports the symptom, not in a stall line minutes earlier on another node.
                    // The same goes for peers that are withholding their acks over a hole in this
                    // leader's tail: with only the stall list, 296 reverts in one fault soak read "none"
                    // while every peer was withholding over the same hole.
                    await RevertUnpublishedPromotionAsync(
                        $"barrier commit timed out; peers reporting a durable-write stall: {DescribePeerWalStalls()}; peers contiguous only below this leader's tail: {DescribePeerLogHoles()}").ConfigureAwait(false);
                    return;
                }

                // Check-quorum: step down once no majority of voters has acked within the window.
                // This does not close the stale-read hole (ConfirmLeadershipAsync does); it bounds
                // how long an isolated leader lingers so minority-side callers fail fast. A
                // quiesced leader receives no acks by design, so past half the window it is woken
                // for one forced round instead of being trusted (see EvaluateCheckQuorum).
                if (host.Configuration.EnableCheckQuorum)
                {
                    switch (readIndex.EvaluateCheckQuorum(nowTicks))
                    {
                        case CheckQuorumVerdict.StepDown:
                            await StepDownOnQuorumLossAsync().ConfigureAwait(false);
                            return;

                        case CheckQuorumVerdict.Probe:
                            coreState.SetQuiesced(false);
                            await heartbeats.SendHeartbeat(true).ConfigureAwait(false);
                            break;
                    }
                }

                // Clock verdict: a majority of the voters measures this node's wall clock past
                // MaxClockOffset. A slow clock still leads as far as the peers can tell, and a fast one
                // would first have to lose its quorum contact, so this node yields on its own. Before the
                // quiesced return below: a quiesced leader must yield as well.
                if (election.ClockHoldsCandidacy())
                {
                    await StepDownOnClockOutOfLineAsync().ConfigureAwait(false);
                    return;
                }

                // Durable-write stall watchdog: this leader's own WAL write has been unanswered by the
                // storage engine for longer than the bound. Its network liveness is intact — heartbeats
                // keep flowing, so no follower will elect on its own — but every proposal it accepts is
                // waiting on an fsync that is not coming. Yield the partition to a replica whose disk is
                // answering, before the callers of those proposals exhaust their budgets.
                TimeSpan stallStepDown = host.Configuration.WalStallStepDownTimeout;
                if (stallStepDown > TimeSpan.Zero && pendingWriteAgeMs >= stallStepDown.TotalMilliseconds)
                {
                    await StepDownOnWalStallAsync(pendingWriteAgeMs).ConfigureAwait(false);
                    return;
                }

                // Proposals short of quorum follow the current voters: one whose voters left would
                // otherwise wait for their acks for the rest of the term and hold back every apply
                // above it. Before the quiesced return and outside SendHeartbeat, which does nothing
                // on a leader without peers. A commit here can step this leader down.
                await ackProcessor.AlignUnresolvedProposalsAsync().ConfigureAwait(false);
                if (coreState.NodeState != RaftNodeState.Leader)
                    return;

                // Converging leadership transfer: hand over as soon as the target is level with the
                // last index (the ack path usually gets there first; this covers a handshake-only
                // advance), or give the partition back to its callers once the bounded wait expires.
                // Either way the heartbeat below still goes out — it is what carries the target's
                // missing tail while the wait runs.
                if (coreState.PendingTransferTarget is not null)
                {
                    if (await TryCompletePendingTransferAsync().ConfigureAwait(false))
                        return;

                    await ExpirePendingTransferIfDueAsync(nowTicks).ConfigureAwait(false);
                }

                // Followers waiting to be re-seeded: ship the forced snapshot once a checkpoint newer
                // than their request has committed, re-propose the checkpoint while the log is busy,
                // and drop a request whose checkpoint never lands inside the bound.
                if (pendingReseeds.Count > 0)
                    await DriveReseedsAsync(nowTicks).ConfigureAwait(false);

                if (coreState.Quiesced)
                {
                    // Gating entry into quiescence is only half the guarantee. A peer can appear or fall
                    // behind AFTER we quiesced — a node joining an idle cluster is the common case — and
                    // quiescence suppresses SendHeartbeat, the only catch-up path, so that peer would be
                    // stranded permanently with no propose traffic coming to wake anything up. Re-arm
                    // heartbeats as soon as any peer is behind (or newly present with no recorded
                    // progress); we quiesce again on a later tick once everyone has converged.
                    if (!heartbeats.HasLaggingPeer())
                        return;

                    coreState.SetQuiesced(false);
                }

                // Heartbeat cadence measured on the monotonic clock — a heartbeat received from a
                // skewed peer must not inflate the interval and suppress our own heartbeats.
                if (currentTime != HLCTimestamp.Zero && (MonotonicElapsed(coreState.LastHeartbeatTicks, nowTicks) >= host.Configuration.HeartbeatInterval))
                {
                    // Drain settled proposals on the heartbeat cadence. Under load ReplicateLogs already
                    // sweeps; this covers the idle tail — a leader that stopped proposing would otherwise
                    // retain its last batch's log payloads until the next leadership change. Memory only:
                    // the quiesce gate below does not wait for this drain.
                    if (proposals.ActiveCount > 0)
                        proposals.PruneSettled(nowTicks);

                    // When quiescence is on and the partition has been idle longer than QuiesceAfter,
                    // send a quiesce marker to followers and stop heartbeating.  Followers switch to
                    // SWIM-based election gating once they receive the marker.
                    //
                    // The proposal condition is "nothing short of quorum", NOT "the registry is empty".
                    // A settled proposal stays registered for ProposalRegistry.SettledRetention (30 s)
                    // so its caller can still look it up by ticket, and PruneSettled above only drops
                    // it after that window. Gating on the registry count therefore kept every range
                    // that had taken a single write non-quiesced for 30 s after it, whatever
                    // QuiesceAfter said (1.5 s by default) — leader and followers alike, since the
                    // followers only quiesce on this leader's marker — while a never-written sibling
                    // range quiesced on schedule. Only an unresolved proposal needs this leader awake:
                    // SendHeartbeat hosts its retry (RetryUnresolved), and a quiesced leader sends none.
                    // Whether the followers have LEARNED a settled commit is HasLaggingPeer's question
                    // (their reported frontier against LocalCommittedIndex), not this one.
                    if (host.Configuration.EnableQuiescence
                        && !coreState.Quiesced
                        && !proposals.HasUnresolvedProposal()
                        && coreState.LastProposalAtTicks != 0
                        && !heartbeats.HasLaggingPeer()
                        && (MonotonicElapsed(coreState.LastProposalAtTicks, nowTicks) >= host.Configuration.QuiesceAfter))
                    {
                        coreState.SetQuiesced(true);
                        coreState.LastHeartbeat = currentTime;
                        coreState.LastHeartbeatTicks = nowTicks;
                        heartbeats.SendQuiesceMarker(currentTime);
                    }
                    else
                    {
                        await heartbeats.SendHeartbeat(false).ConfigureAwait(false);
                    }
                }

                return;
            }

            // Wait Configuration.VotingTimeout seconds after the voting process starts to check if a quorum is available
            case RaftNodeState.Candidate when coreState.VotingStartedTicks != 0 && MonotonicElapsed(coreState.VotingStartedTicks, nowTicks) < host.Configuration.VotingTimeout:
                return;

            case RaftNodeState.Candidate:

                double votingElapsedMs = MonotonicElapsed(coreState.VotingStartedTicks, nowTicks).TotalMilliseconds;
                logger.LogInfoVotingConcluded(host.LocalEndpoint, host.PartitionId, coreState.NodeState, votingElapsedMs);

                coreState.NodeState = RaftNodeState.Follower;
                host.Leader = "";
                coreState.LastHeartbeat = currentTime;
                coreState.LastHeartbeatTicks = nowTicks;
                // Pick a fresh random timeout in the full [StartElectionTimeout, EndElectionTimeout)
                // range rather than capping an incremented value. Incremental backoff converges
                // both nodes to EndElectionTimeout after just one or two failed elections, causing
                // a persistent split-vote livelock because they fire at the same instant every time.
                election.RandomizeElectionTimeout();
                election.ClearExpectedLeaders();
                tracker.ClearAll();
                coreState.ResetLocalCommittedIndexOnDemotion();
                FailAllActiveProposalWaiters();
                coreState.LastProposalAt = HLCTimestamp.Zero;
                coreState.LastProposalAtTicks = 0;
                coreState.SetQuiesced(false);
                election.ResetPreVoteRound();

                await host.InvokeLeaderChanged(host.PartitionId, "");
                return;
            
            // Quiesced follower: per-partition heartbeat timer is suppressed.
            // Gate elections on SWIM node state instead — Suspect or Dead triggers failover.
            case RaftNodeState.Follower when coreState.Quiesced && host.Configuration.EnableQuiescence:
            {
                // Through this tick the follower takes its leader as present on SWIM's word: a
                // leaderless period opened later (below, or on a later path) starts no earlier.
                // The last heartbeat can be minutes old here, by design of quiescence.
                election.NoteQuiescedLeaderPresence(nowTicks);

                string expectedLeaderNode = election.GetExpectedLeader(coreState.CurrentTerm);

                // Quiescence is a statement about one leadership: the leader that sent the marker,
                // in the term it sent it. With no leader recorded for the current term there is
                // nothing to defer to — the term moved on a vote request, or a step-down notice
                // cleared the record and the election it asked for was held. Staying calm here was
                // a state with no way out: SWIM has no node to judge, and a quiesced follower never
                // reaches the election timer. Leave quiescence; the timer decides from the next tick.
                if (string.IsNullOrEmpty(expectedLeaderNode))
                {
                    coreState.SetQuiesced(false);
                    return;
                }

                // SWIM answers "is the NODE up?", not "does it still lead this range?". A leader
                // whose replica was removed from the range (a placement trim of the leader) keeps
                // answering pings, so on liveness alone every quiesced follower stayed calm, every
                // pre-vote was denied, and the range had no leader until the next write — which
                // never came, because every read was redirected to the departed leader (Kahuna
                // 1.12.7 k8s-operator e2e: partition 3 unavailable for minutes). A leader that is
                // no longer a peer of this range is vacated regardless of SWIM, and so is one that
                // stated on the vote path that it leads nothing (a restart or a storage step-down
                // whose candidacy is then held): see ElectionCoordinator.ExpectedLeadershipVacated.
                if (host.GetNodeLiveness(expectedLeaderNode) == MemberLivenessState.Alive
                    && !election.ExpectedLeadershipVacated(expectedLeaderNode))
                    return; // leader's node is Alive per SWIM and its leadership stands — stay calm

                // Leader node is Suspect or Dead, or its leadership is vacated — un-quiesce and challenge.
                coreState.SetQuiesced(false);
                await election.StartPreVoteAsync(currentTime).ConfigureAwait(false);
                break;
            }

            // if node is follower and leader is not sending hearthbeats, start an election.
            // Elapsed-since-last-contact is measured on the monotonic clock, so a leader whose HLC
            // ran ahead of ours cannot freeze this gate and delay failover for the length of the skew.
            case RaftNodeState.Follower when (coreState.LastHeartbeatTicks != 0 && (MonotonicElapsed(coreState.LastHeartbeatTicks, nowTicks) < coreState.ElectionTimeout)):
                return;

            case RaftNodeState.Follower:
                // Run a side-effect-free pre-vote first; only a pre-vote quorum promotes to a
                // real election (Raft §9.6), so a stale node can't disrupt a healthy leader.
                await election.StartPreVoteAsync(currentTime).ConfigureAwait(false);
                break;
            
            default:
                logger.LogWarning("[{LocalEndpoint}/{PartitionId}/{State}] Unknown node state. Term={CurrentTerm}", host.LocalEndpoint, host.PartitionId, coreState.NodeState, coreState.CurrentTerm);
                break;
        }
    }

    public async Task StepDownAsync(ulong? replyCorrelationId)
    {
        if (coreState.NodeState != RaftNodeState.Leader || host.Leader != host.LocalEndpoint)
        {
            CompleteReply(replyCorrelationId, new(RaftResponseType.None, RaftOperationStatus.NodeIsNotLeader, 0L));
            return;
        }

        HLCTimestamp currentTime = host.HybridLogicalClock.TrySendOrLocalEvent(host.LocalNodeId);
        RaftNode? stepDownTarget = SelectStepDownTarget();

        long nowTicks = host.GetMonotonicTimestamp();

        coreState.NodeState = RaftNodeState.Follower;
        host.Leader = "";
        coreState.LastHeartbeat = currentTime;
        coreState.LastVotation = currentTime;
        coreState.LastHeartbeatTicks = nowTicks;
        coreState.LastVotationTicks = nowTicks;
        coreState.VotingStartedAt = HLCTimestamp.Zero;
        coreState.VotingStartedTicks = 0;
        election.ClearExpectedLeaders();
        tracker.ClearAll();
        coreState.ResetLocalCommittedIndexOnDemotion();
        FailAllActiveProposalWaiters();
        coreState.LastProposalAt = HLCTimestamp.Zero;
        coreState.LastProposalAtTicks = 0;
        coreState.SetQuiesced(false);

        await host.InvokeLeaderChanged(host.PartitionId, "").ConfigureAwait(false);

        if (stepDownTarget is not null)
        {
            host.EnqueueResponse(stepDownTarget.Endpoint, new(
                RaftResponderRequestType.StepDownNotice,
                stepDownTarget,
                new StepDownNoticeRequest(host.PartitionId, coreState.CurrentTerm, currentTime, host.LocalEndpoint)));
        }

        CompleteReply(replyCorrelationId, new(RaftResponseType.None, RaftOperationStatus.Pending, 0L));
    }

    public async Task TransferLeadershipAsync(string targetEndpoint, ulong? replyCorrelationId)
    {
        if (coreState.NodeState != RaftNodeState.Leader || host.Leader != host.LocalEndpoint)
        {
            CompleteReply(replyCorrelationId, new(RaftResponseType.None, RaftOperationStatus.NodeIsNotLeader, 0L));
            return;
        }

        if (string.IsNullOrWhiteSpace(targetEndpoint))
        {
            CompleteReply(replyCorrelationId, new(RaftResponseType.None, RaftOperationStatus.Errored, 0L));
            return;
        }

        if (targetEndpoint == host.LocalEndpoint)
        {
            CompleteReply(replyCorrelationId, new(RaftResponseType.None, RaftOperationStatus.LeaderAlreadyElected, 0L));
            return;
        }

        RaftNode? targetNode = host.Nodes.FirstOrDefault(node => node.Endpoint == targetEndpoint);
        if (targetNode is null)
        {
            CompleteReply(replyCorrelationId, new(RaftResponseType.None, RaftOperationStatus.Errored, 0L));
            return;
        }

        // The handover steps this leader down before the target answers. A target whose clock is past
        // MaxClockOffset cannot win, because the other voters refuse its vote requests, so the partition
        // would only lose its leader. Keep leading.
        if (host.PeerClockForbidsLeading(targetEndpoint))
        {
            logger.LogWarnTransferTargetClockOutOfLine(host.LocalEndpoint, host.PartitionId, coreState.NodeState, targetEndpoint);
            CompleteReply(replyCorrelationId, new(RaftResponseType.None, RaftOperationStatus.Errored, 0L));
            return;
        }

        if (coreState.PendingTransferTarget is not null)
        {
            // A handover is already converging. A request for the same target rides on it — the
            // pending one resolves for both, and the caller observes the leader change — so it is
            // answered Pending, after giving the check a turn: this is also how the ack path's
            // nudge arrives (see CompleteAppendLogsAsync), as its own executor operation. A
            // different target is refused rather than superseding a wait that may be one ack away
            // from completing.
            if (coreState.PendingTransferTarget == targetEndpoint)
            {
                await TryCompletePendingTransferAsync().ConfigureAwait(false);
                CompleteReply(replyCorrelationId, new(RaftResponseType.None, RaftOperationStatus.Pending, 0L));
            }
            else
                CompleteReply(replyCorrelationId, new(RaftResponseType.None, RaftOperationStatus.Errored, 0L));

            return;
        }

        long goalIndex = await GetTransferGoalIndexAsync().ConfigureAwait(false);
        long targetProgress = GetTransferTargetProgress(targetEndpoint);

        if (targetProgress >= goalIndex)
        {
            await HandOverLeadershipAsync(targetNode, replyCorrelationId).ConfigureAwait(false);
            return;
        }

        // The target is behind — under a steady write load a healthy follower is behind at almost
        // every instant, by exactly the entries in flight to it. Refusing here made a transfer
        // under load a race the caller had to keep re-running (CamusDB load tests: up to five asks over
        // 1.8 s). Converge instead, the standard Raft handover (§3.10): pause proposal admission so
        // the last index holds still, keep replicating, and hand over from the ack that shows the
        // target level with it. The wait is bounded by one election timeout; past it the leader
        // resumes serving and answers TargetNotCaughtUp so the caller can tell a slow target from
        // a replication error.
        long nowTicks = host.GetMonotonicTimestamp();
        TimeSpan bound = coreState.ElectionTimeout > TimeSpan.Zero
            ? coreState.ElectionTimeout
            : TimeSpan.FromMilliseconds(host.Configuration.StartElectionTimeout);

        coreState.PendingTransferTarget = targetEndpoint;
        coreState.PendingTransferTerm = coreState.CurrentTerm;
        coreState.PendingTransferArmedTicks = nowTicks;
        coreState.PendingTransferBound = bound;
        coreState.PendingTransferGoalIndex = goalIndex;
        coreState.PendingTransferReplyCorrelationId = replyCorrelationId;

        logger.LogInfoTransferWaitingForTarget(
            host.LocalEndpoint, host.PartitionId, coreState.NodeState, targetEndpoint, targetProgress, goalIndex, bound.TotalMilliseconds);

        // A quiesced leader has stopped heartbeating, and heartbeats are the only catch-up path once
        // admission pauses: wake it, and ship to the target now rather than a heartbeat interval from now.
        coreState.SetQuiesced(false);
        await heartbeats.SendHeartbeat(true).ConfigureAwait(false);
    }

    /// <summary>
    /// The leader's last log index as the transfer gate sees it. The adapter read races the WAL write
    /// queue (appends still queued in the write scheduler are invisible to it), so take the
    /// enqueue-advanced presence frontier when it is higher — an understated local max would hand
    /// leadership to a target that is actually behind.
    /// </summary>
    private async ValueTask<long> GetTransferGoalIndexAsync()
    {
        long localMaxLogId = await wal.GetMaxLogAsync().ConfigureAwait(false);
        long presentIndex = wal.GetPresentIndex();
        return presentIndex > localMaxLogId ? presentIndex : localMaxLogId;
    }

    /// <summary>
    /// The highest log position this leader has evidence the transfer target holds: the frontier it
    /// reported in acks or its handshake, or its monotonic match index, whichever is higher.
    /// </summary>
    private long GetTransferTargetProgress(string endpoint)
    {
        long progress = GetKnownRemoteMaxLogId(endpoint);

        if (tracker.TryGetMatchIndex(endpoint, out long matchIndex) && matchIndex > progress)
            progress = matchIndex;

        return progress;
    }

    /// <summary>
    /// Hands over if the pending transfer's target has reached the leader's last index. Runs after
    /// every ack from that target and on every leader tick. Returns <see langword="true"/> when
    /// leadership was handed over (the caller's tick is finished — this node is a follower now).
    /// </summary>
    private async ValueTask<bool> TryCompletePendingTransferAsync()
    {
        string? target = coreState.PendingTransferTarget;
        if (target is null)
            return false;

        // Every demotion clears the pending transfer through FailAllActiveProposalWaiters; this is
        // the defensive fence for a path that changed state without it.
        if (coreState.NodeState != RaftNodeState.Leader || coreState.CurrentTerm != coreState.PendingTransferTerm)
        {
            AbortPendingTransfer(RaftOperationStatus.NodeIsNotLeader, "leadership was lost while waiting");
            return false;
        }

        RaftNode? targetNode = RaftPeers.FindByEndpoint(host.Nodes, target);
        if (targetNode is null)
        {
            await AbortPendingTransferAndReadmitAsync(RaftOperationStatus.Errored, "the target left the peer set while waiting").ConfigureAwait(false);
            return false;
        }

        if (!await IsPendingTransferTargetLevelAsync().ConfigureAwait(false))
            return false;

        ulong? replyCorrelationId = coreState.PendingTransferReplyCorrelationId;
        long goalIndex = coreState.PendingTransferGoalIndex;
        double waitedMs = MonotonicElapsed(coreState.PendingTransferArmedTicks, host.GetMonotonicTimestamp()).TotalMilliseconds;
        ClearPendingTransfer();

        logger.LogInfoTransferTargetCaughtUp(host.LocalEndpoint, host.PartitionId, coreState.NodeState, target, goalIndex, waitedMs);

        await HandOverLeadershipAsync(targetNode, replyCorrelationId).ConfigureAwait(false);
        return true;
    }

    /// <summary>
    /// Side-effect-free: is the pending transfer's target level with this leader's last index, in
    /// the term the transfer was armed in?
    /// </summary>
    private async ValueTask<bool> IsPendingTransferTargetLevelAsync()
    {
        string? target = coreState.PendingTransferTarget;
        if (target is null || coreState.NodeState != RaftNodeState.Leader || coreState.CurrentTerm != coreState.PendingTransferTerm)
            return false;

        long goalIndex = await GetTransferGoalIndexAsync().ConfigureAwait(false);
        return GetTransferTargetProgress(target) >= goalIndex;
    }

    /// <summary>
    /// Ends the pending transfer's wait once it has run for its bound: admission resumes and the
    /// requester learns the target never caught up, which is not a replication failure.
    /// </summary>
    private async ValueTask ExpirePendingTransferIfDueAsync(long nowTicks)
    {
        string? target = coreState.PendingTransferTarget;
        if (target is null)
            return;

        if (MonotonicElapsed(coreState.PendingTransferArmedTicks, nowTicks) < coreState.PendingTransferBound)
            return;

        logger.LogWarnTransferTargetNotCaughtUp(
            host.LocalEndpoint, host.PartitionId, coreState.NodeState, target,
            GetTransferTargetProgress(target), coreState.PendingTransferGoalIndex, coreState.PendingTransferBound.TotalMilliseconds);

        await AbortPendingTransferAndReadmitAsync(RaftOperationStatus.TargetNotCaughtUp, reason: null).ConfigureAwait(false);
    }

    /// <summary>
    /// Drops the pending transfer and answers its requester with <paramref name="status"/>, on a
    /// path where this node has stopped leading: the proposals parked behind the wait are answered
    /// NodeIsNotLeader too. <paramref name="reason"/> is logged when given.
    /// </summary>
    private void AbortPendingTransfer(RaftOperationStatus status, string? reason)
    {
        if (!TakePendingTransfer(status, reason, out ulong? replyCorrelationId))
            return;

        CompleteReply(replyCorrelationId, new(RaftResponseType.None, status, 0L));
        replicator.ReleaseParkedProposals(RaftOperationStatus.NodeIsNotLeader);
    }

    /// <summary>
    /// Drops the pending transfer and answers its requester with <paramref name="status"/>, on a
    /// path where this node is STILL the leader (the bound expired, the target left the peer set):
    /// the proposals parked behind the wait are re-admitted in arrival order — they were never
    /// refused, they waited.
    /// </summary>
    private async ValueTask AbortPendingTransferAndReadmitAsync(RaftOperationStatus status, string? reason)
    {
        if (!TakePendingTransfer(status, reason, out ulong? replyCorrelationId))
            return;

        CompleteReply(replyCorrelationId, new(RaftResponseType.None, status, 0L));
        await replicator.ReadmitParkedProposalsAsync().ConfigureAwait(false);
    }

    private bool TakePendingTransfer(RaftOperationStatus status, string? reason, out ulong? replyCorrelationId)
    {
        replyCorrelationId = null;

        string? target = coreState.PendingTransferTarget;
        if (target is null)
            return false;

        replyCorrelationId = coreState.PendingTransferReplyCorrelationId;
        ClearPendingTransfer();

        if (reason is not null)
            logger.LogInfoTransferAbandoned(host.LocalEndpoint, host.PartitionId, coreState.NodeState, target, reason, status);

        return true;
    }

    /// <summary>Forgets the pending transfer without answering it; the caller owns the reply.</summary>
    private void ClearPendingTransfer()
    {
        coreState.PendingTransferTarget = null;
        coreState.PendingTransferTerm = -1;
        coreState.PendingTransferArmedTicks = 0;
        coreState.PendingTransferBound = TimeSpan.Zero;
        coreState.PendingTransferGoalIndex = -1;
        coreState.PendingTransferReplyCorrelationId = null;
        pendingTransferNudgePosted = false;
    }

    /// <summary>
    /// Set once the ack path has posted the handover nudge for the pending transfer, so a burst
    /// of level acks posts it once. Cleared with the pending transfer.
    /// </summary>
    private bool pendingTransferNudgePosted;

    /// <summary>Proposals parked behind a converging leadership transfer (diagnostics and tests).</summary>
    internal int ParkedProposalCount => replicator.ParkedProposalCount;

    /// <summary>
    /// The handover proper: this leader steps down expecting <paramref name="targetNode"/> to win
    /// the next term, and tells it to campaign now. Only reached once the target's log is level with
    /// this node's, so the §5.4.1 election restriction cannot reject it.
    /// </summary>
    private async Task HandOverLeadershipAsync(RaftNode targetNode, ulong? replyCorrelationId)
    {
        string targetEndpoint = targetNode.Endpoint;
        HLCTimestamp currentTime = host.HybridLogicalClock.TrySendOrLocalEvent(host.LocalNodeId);
        long nowTicks = host.GetMonotonicTimestamp();
        long targetTerm = coreState.CurrentTerm + 1;

        coreState.NodeState = RaftNodeState.Follower;
        host.Leader = "";
        coreState.LastHeartbeat = currentTime;
        coreState.LastVotation = currentTime;
        coreState.LastHeartbeatTicks = nowTicks;
        coreState.LastVotationTicks = nowTicks;
        coreState.VotingStartedAt = HLCTimestamp.Zero;
        coreState.VotingStartedTicks = 0;
        election.ClearExpectedLeaders();
        election.RecordExpectedLeader(targetTerm, targetEndpoint);
        tracker.ClearAll();
        coreState.ResetLocalCommittedIndexOnDemotion();
        FailAllActiveProposalWaiters();

        await host.InvokeLeaderChanged(host.PartitionId, "").ConfigureAwait(false);

        // Only now — this node is a follower and has published that it leads nothing — is
        // NodeIsNotLeader an exact answer for the proposals that waited behind the transfer. Their
        // callers re-route to the successor, which the message below is about to elect.
        replicator.ReleaseParkedProposals(RaftOperationStatus.NodeIsNotLeader);

        host.EnqueueResponse(targetNode.Endpoint, new(
            RaftResponderRequestType.TransferLeadership,
            targetNode,
            new TransferLeadershipRequest(host.PartitionId, coreState.CurrentTerm, currentTime, host.LocalEndpoint, targetEndpoint)));

        CompleteReply(replyCorrelationId, new(RaftResponseType.None, RaftOperationStatus.Pending, 0L));
    }

    public Task SuspendHeartbeatsAsync(ulong? replyCorrelationId)
    {
        if (coreState.NodeState != RaftNodeState.Leader || host.Leader != host.LocalEndpoint)
        {
            CompleteReply(replyCorrelationId, new(RaftResponseType.None, RaftOperationStatus.NodeIsNotLeader, 0L));
            return Task.CompletedTask;
        }

        heartbeats.SetHeartbeatsSuspendedForTesting(true);
        CompleteReply(replyCorrelationId, new(RaftResponseType.None, RaftOperationStatus.Success, 0L));
        return Task.CompletedTask;
    }

    public async Task ResumeHeartbeatsAsync(ulong? replyCorrelationId)
    {
        heartbeats.SetHeartbeatsSuspendedForTesting(false);

        if (coreState.NodeState == RaftNodeState.Leader && host.Leader == host.LocalEndpoint)
            await heartbeats.SendHeartbeat(true).ConfigureAwait(false);

        CompleteReply(replyCorrelationId, new(RaftResponseType.None, RaftOperationStatus.Success, 0L));
    }

    /// <summary>
    /// Clears every test hook this partition can carry, restoring ordinary behaviour and releasing
    /// anything a hook is holding. Called when the partition is disposed, so a test that exits
    /// without disposing its registrations cannot leave a node unable to answer or unable to apply.
    /// </summary>
    public void ResetTestingState()
    {
        heartbeats.SetHeartbeatsSuspendedForTesting(false);
        proposals.SetReplyHoldsForTesting(null);
        snapshotInstaller.SetInstallGateForTesting(null);
        applier.SetConsumerAppliesHeldForTesting(false);
        reseedRequestedTicks = 0;
        reseedRequestedFrom = "";
        pendingReseeds.Clear();
    }

    // ── Fault-qualification test hooks ────────────────────────────────────────────────────────
    // Two states a consumer cannot construct from inside its own process — a commit that is durable
    // at quorum but unanswered, and a snapshot installed over a still-pending log tail. Both are
    // missing observability at a seam only Kommander owns; neither changes the commit protocol, the
    // install ordering, the suffix retention rule, or any durability guarantee.

    /// <summary>
    /// Installs the reply-hold hook for this partition — see
    /// <see cref="IRaft.HoldCommittedProposalRepliesForTesting"/>. Registration is a plain
    /// interlocked field write rather than an executor round-trip: the returned handle must be able
    /// to release everything it holds synchronously, including from a test's <c>finally</c> block
    /// while the executor is busy.
    /// </summary>
    public IDisposable HoldCommittedProposalRepliesForTesting(Action<HeldProposalReply> onHeld)
    {
        ProposalReplyHoldRegistry registry = new(
            host.PartitionId,
            host.LocalEndpoint,
            onHeld,
            host.Configuration.ProposalTimeout,
            logger,
            proposals.ClearReplyHoldsForTesting);

        proposals.SetReplyHoldsForTesting(registry);
        return registry;
    }

    /// <summary>
    /// Installs (or clears) the snapshot-install gate for this partition — see
    /// <see cref="IRaft.SetSnapshotInstallGateForTesting"/>. Like the reply hold this is a field
    /// write, not an executor operation, so a disposal can take effect while an install is
    /// suspended on the very gate being removed.
    /// </summary>
    internal void SetSnapshotInstallGateForTesting(SnapshotInstallGate? gate) =>
        snapshotInstaller.SetInstallGateForTesting(gate);

    /// <summary>
    /// Removes one gate registration, and only that one — a handle whose gate was already replaced
    /// must not clear its replacement.
    /// </summary>
    internal void ClearSnapshotInstallGateForTesting(SnapshotInstallGate gate) =>
        snapshotInstaller.ClearInstallGateForTesting(gate);

    /// <summary>
    /// Stops delivering committed entries to the consumer on this node. Runs on the executor turn
    /// so the hold cannot land in the middle of a drain. Replication, acks, the commit frontier and
    /// elections are unaffected — the entries are committed and durable here, and only the consumer
    /// has not seen them.
    /// </summary>
    public void HoldConsumerAppliesForTesting(ulong? replyCorrelationId)
    {
        applier.SetConsumerAppliesHeldForTesting(true);
        CompleteReply(replyCorrelationId, new(RaftResponseType.None, RaftOperationStatus.Success, coreState.LastAppliedIndex));
    }

    /// <summary>
    /// Resumes delivery and drains what accumulated, in log id order, on the executor turn.
    /// Exactly-once is preserved by the applied cursor: a snapshot installed while applies were
    /// held seeded the cursor at its boundary, so the drain starts above it and never re-delivers
    /// the imported prefix. Idempotent — resuming an unheld partition just runs the drain.
    ///
    /// <para>Two sources, in this order. The drain reads from the log what the log shows as
    /// committed, which is all a follower has. The flush then delivers the batches that a leader
    /// committed during the hold and kept in memory
    /// (<see cref="LogApplicator.ApplyOrDeferLeaderBatchAsync"/>): a leader that commits at quorum
    /// can be resumed before the commit marker of its last entry is readable, and one resume must
    /// still deliver that entry. The applied cursor skips in the flush what the drain delivered.</para>
    /// </summary>
    public async Task ResumeConsumerAppliesForTesting(ulong? replyCorrelationId)
    {
        applier.SetConsumerAppliesHeldForTesting(false);

        long commitFrontier = wal.GetCommitIndex();
        if (commitFrontier > coreState.LastAppliedIndex)
            await applier.DrainCommittedAppliesAsync(commitFrontier).ConfigureAwait(false);

        await applier.FlushDeferredLeaderAppliesAsync().ConfigureAwait(false);

        CompleteReply(replyCorrelationId, new(RaftResponseType.None, RaftOperationStatus.Success, coreState.LastAppliedIndex));
    }

    /// <summary>
    /// Forces the partition into quiesced state for unit testing without going through the
    /// full leader-side quiesce path that suppresses heartbeats.  Also records the expected
    /// leader so the quiesced follower branch can look up the SWIM state.
    /// </summary>
    public void SetQuiescedForTesting(bool value, string? leaderEndpoint = null, long term = 1)
    {
        coreState.SetQuiesced(value);
        if (value && leaderEndpoint is not null)
            election.RecordExpectedLeader(term, leaderEndpoint);
    }

    /// <summary>
    /// Forces the leader's committed frontier for unit testing so the quiesce gate's
    /// <see cref="HasLaggingPeer"/> check can be exercised without driving a full propose/commit
    /// cycle. A peer with no recorded progress counts as lagging once this is above zero, which is
    /// what re-arms heartbeats on the periodic tick after the leader has quiesced.
    /// </summary>
    public void SetLocalCommittedIndexForTesting(long committedIndex)
    {
        // Unchecked on purpose: several tests stage a frontier and then lower it back to -1 to
        // recreate a demoted node, which the monotonic check would reject.
        coreState.SetLocalCommittedIndexUnchecked(committedIndex);
    }

    /// <summary>Advances the applied frontier for unit tests of the lease fast path's frontier wait,
    /// through the same setter the apply loop uses so the parked readers are woken.</summary>
    public void SetLastAppliedIndexForTesting(long appliedIndex) => coreState.LastAppliedIndex = appliedIndex;

    /// <summary>Readers of the lease fast path woken by a covering applied-frontier advance so far
    /// (<see cref="RaftPartitionCoreState.AppliedFrontierWakeups"/>); lets a test prove a parked reader
    /// is signalled exactly once, by the advance that reaches its index.</summary>
    public long AppliedFrontierWakeupsForTesting => coreState.AppliedFrontierWakeups;

    /// <summary>Distinct indexes lease readers are currently parked on; proves abandoned waits leave
    /// nothing behind.</summary>
    public int ParkedAppliedFrontierWaitersForTesting => coreState.ParkedAppliedFrontierWaiterCount;

    /// <summary>
    /// Seeds one peer's optimistic replication progress for unit testing, exactly as the
    /// election-win path does (<c>nextIndex = leaderMaxLog + 1</c>, <c>matchIndex = 0</c>).
    /// Lets a test reproduce the just-elected leader's state without driving a full election.
    /// </summary>
    public void SeedOptimisticProgressForTesting(string endpoint, long leaderMaxLog) =>
        tracker.SeedOptimisticProgress(endpoint, leaderMaxLog);

    /// <summary>
    /// Records where a peer's log starts for unit testing, as a handshake or vote reply would.
    /// </summary>
    public void SetStartCommitIndexForTesting(string endpoint, long value) =>
        tracker.SetStartCommitIndex(endpoint, value);

    /// <summary>
    /// Seeds the state shared by all become-leader paths: advances the HLC, marks the node as
    /// Leader, records the durable committed index for backfill, and starts both the heartbeat
    /// timer and the idle-quiesce clock at the same election timestamp.  Per-follower cursors
    /// (<c>nextIndex</c>, <c>matchIndex</c>) remain the caller's responsibility
    /// because they differ between the single-node fast-path and the quorum-win path.
    /// <para>
    /// Seeding <see cref="RaftPartitionCoreState.LastProposalAt"/> here ensures that a partition that wins an election
    /// and receives no client writes still quiesces after <see cref="RaftConfiguration.QuiesceAfter"/>,
    /// which is the common case for idle partitions in large multi-partition deployments.
    /// </para>
    /// </summary>
    private HLCTimestamp BecomeLeader()
    {
        HLCTimestamp ts = host.HybridLogicalClock.TrySendOrLocalEvent(host.LocalNodeId);
        long nowTicks = host.GetMonotonicTimestamp();
        coreState.NodeState = RaftNodeState.Leader;
        heartbeats.InheritRetentionBudget(wal.GetLiveReplicaRetentionBudget(), nowTicks);
        coreState.SeedLocalCommittedIndexOnPromotion(wal.GetCommitIndex());
        coreState.LiveCommitFloor = coreState.LocalCommittedIndex;
        host.Leader = host.LocalEndpoint;
        coreState.LastHeartbeat = ts;
        coreState.LastProposalAt = ts;
        coreState.LastHeartbeatTicks = nowTicks;
        coreState.LastProposalAtTicks = nowTicks;
        readIndex.ResetForNewLeadership(nowTicks);
        coreState.SetQuiesced(false);
        return ts;
    }

    /// <summary>
    /// Synchronously forces the node into Leader state for the given term.  Test-only.
    ///
    /// <para>Intentionally uses the synchronous <see cref="BecomeLeader"/> (no WAL drain)
    /// rather than <see cref="BecomeLeaderAsync"/>.  Tests that use this helper are testing
    /// quiescence, heartbeat timing, or other leader-side behaviour that does not depend on
    /// the apply-before-leader-changed ordering guarantee.  Using the async drain path here
    /// would introduce ReadScheduler round-trips and consumer callbacks that are irrelevant
    /// to — and would slow — those tests.</para>
    ///
    /// <para>Tests that need to exercise the real promotion sequence (drain ordering,
    /// inherited-entry delivery, etc.) must use <see cref="ForceLeaderForTestingAsync"/>
    /// instead, which calls <see cref="BecomeLeaderAsync"/>.</para>
    /// </summary>
    public void SetLeaderForTesting(long term)
    {
        coreState.CurrentTerm = term;
        BecomeLeader();
    }

    /// <summary>
    /// Marks the partition as restored without running the restore. For unit tests that drive the
    /// state machine directly on a stub WAL: production partitions always restore first, and the
    /// follower append path refuses entry batches and reports no position until they have.
    /// </summary>
    public void MarkRestoredForTesting() => coreState.Restored = true;

    /// <summary>AppendEntries answered before the restore completed; see <see cref="RaftPartitionCoreState.AppendsAnsweredBeforeRestore"/>.</summary>
    internal long AppendsAnsweredBeforeRestore => Volatile.Read(ref coreState.AppendsAnsweredBeforeRestore);

    /// <summary>
    /// True when at least one voter peer is not <see cref="MemberLivenessState.Alive"/> per the SWIM
    /// failure detector. Unknown endpoints read as Alive, so this is a positive signal — SWIM
    /// actually flagged the peer — rather than an absence of information.
    /// </summary>
    private bool AnyVoterPeerDown()
    {
        IReadOnlyList<RaftNode> nodes = host.Nodes;

        for (int i = 0; i < nodes.Count; i++)
        {
            string endpoint = nodes[i].Endpoint;
            if (!host.IsVoter(endpoint))
                continue;

            if (host.GetNodeLiveness(endpoint) != MemberLivenessState.Alive)
                return true;
        }

        return false;
    }

    /// <summary>
    /// The peer-down grace shared by both promotion gates: <see langword="true"/> while their
    /// destructive self-repair must keep waiting even though the refusal count is spent.
    ///
    /// <para>Both gates escape on the argument that N same-shape election wins are quorum evidence
    /// that no reachable voter holds the missing range. "Reachable" is the load-bearing word: while
    /// a voter peer is down, the node that holds the range is very likely that peer, and the
    /// survivors burn the whole refusal budget inside a few election timeouts — far sooner than a
    /// process restart completes. Both then delete the range and it is gone cluster-wide. So while
    /// a voter peer is not Alive, the escape additionally waits out
    /// <see cref="RaftConfiguration.SelfRepairPeerDownGrace"/> measured from the first refusal of
    /// the current shape.</para>
    ///
    /// <para>Bounded on purpose. A peer that never returns must not hold the partition leaderless
    /// forever — that is the wedge the refusal caps exist to break — so the grace expires and the
    /// gate self-repairs with the peer still down. Nothing waits while every voter peer is Alive.</para>
    /// </summary>
    /// <param name="streakStartedTicks">Monotonic tick of the first refusal in the current streak.</param>
    /// <param name="waited">How long the current streak has lasted.</param>
    /// <param name="grace">The configured grace, for the log line.</param>
    private bool SelfRepairGraceHolds(long streakStartedTicks, out TimeSpan waited, out TimeSpan grace)
    {
        grace = host.Configuration.SelfRepairPeerDownGrace;
        waited = RaftMonotonic.Elapsed(streakStartedTicks, host.GetMonotonicTimestamp());

        if (grace <= TimeSpan.Zero)
            return false;

        if (!AnyVoterPeerDown())
            return false;

        return waited < grace;
    }

    /// <summary>
    /// Promotion helper used by all real election paths. Performs the same internal
    /// bookkeeping as <see cref="BecomeLeader"/> but defers publishing
    /// <see cref="IRaftPartitionHost.Leader"/> until the consumer projection provably
    /// covers every entry committed before this node was promoted.
    ///
    /// <para>Two cases, split on whether the WAL tail extends past the known commit frontier:</para>
    ///
    /// <para><b>No inherited tail</b> (presence frontier &lt;= commit frontier): every entry the previous
    /// leader could have committed is already commit-marked locally — election log-freshness
    /// guarantees the winner's log contains every quorum-durable entry, so an empty tail proves
    /// there is nothing inherited. The committed drain (<see cref="DrainCommittedAppliesAsync"/>)
    /// suffices and leadership is published before returning (<see langword="true"/>), exactly the
    /// pre-barrier behavior. This keeps the common idle-failover and clean single-node startup at
    /// zero added latency.</para>
    ///
    /// <para><b>Inherited tail present</b>: entries above the frontier are prior-term
    /// <c>Proposed</c> entries that may be quorum-committed elsewhere (their commit broadcast never
    /// reached this node — e.g. it raced the previous leader's death, or the single-fsync fast path
    /// crashed before writing lazy commit markers). Serving before applying them is the
    /// inherited-entry hole: a lock consumer would double-grant, a KV consumer would serve a stale
    /// read. Raft's remedy is committing a no-op in the new term, which commits the whole prior-term
    /// prefix. This method proposes that no-op (a consumer-invisible
    /// <see cref="RaftSystemConfig.LeadershipBarrierLogType"/> entry, auto-commit) through the
    /// normal proposal path and returns <see langword="false"/> WITHOUT publishing leadership. The
    /// quorum acks for the no-op arrive as later executor operations, so the commit cannot be
    /// awaited here — <see cref="CompleteLeaderCommit"/> publishes <c>host.Leader</c> when the
    /// barrier ticket commits, after its inherited-entry drain has applied every prior-term entry.
    /// Callers must fire <c>InvokeLeaderChanged(self)</c> only when this returns
    /// <see langword="true"/>; the barrier completion fires it otherwise.</para>
    ///
    /// <para>During the barrier window <c>NodeState == Leader</c> (so acks, heartbeats and the
    /// leader tick run — heartbeats suppress rival elections) but <c>host.Leader</c> is unset and
    /// <see cref="NodeState"/> reports <c>Candidate</c>, so both <c>AmILeader</c> paths stay
    /// closed. Writes routed here are refused at the manager layer for the same reason; the window
    /// is bounded by <see cref="RaftConfiguration.LeadershipBarrierTimeout"/>, after which the
    /// leader tick reverts the node to Follower (see <see cref="RevertUnpublishedPromotionAsync"/>).</para>
    ///
    /// <para><b>Atomicity:</b> the promotion is all-or-nothing. If the drain or the barrier propose
    /// throws (WAL read backpressure, scheduler shutdown, etc.), the node is reverted to
    /// <see cref="RaftNodeState.Follower"/> so it is never left in a half-promoted state.  The
    /// exception is re-thrown; the cluster self-heals by electing a replacement in the next
    /// term. Barrier failures after this method returns (propose/commit failure, rollback,
    /// timeout) revert through <see cref="RevertUnpublishedPromotionAsync"/>.</para>
    ///
    /// <para><b>Completeness gate:</b> when the WAL has a hole below its max id (the facade tracks
    /// presence and the contiguous frontier trails the max), the promotion is refused so a voter
    /// with a contiguous log can win instead — but only a bounded number of times
    /// (<see cref="MaxPresenceGateRefusals"/>) over the same hole, and never for a sole voter.
    /// Past the bound the node truncates the orphaned tail above the contiguous frontier and
    /// serves: an unbounded refusal is itself a wedge, because a hole is only ever repaired by a
    /// serving leader's backfill and the refusal prevents any leader from existing. The
    /// committed-drain refusal ("drain stopped below the frontier") is bounded the same way — an
    /// unbounded variant left the partition leaderless for a whole Jepsen run when a voter
    /// majority shared the hole. Both gates stretch their cap (never to infinity) while a fresher
    /// live voter is known from the vote paths, because that voter can win the term and repair
    /// this node by backfill with nothing lost. Both also hold their self-repair for
    /// <see cref="RaftConfiguration.SelfRepairPeerDownGrace"/> while a voter peer is down, so a
    /// peer restart cannot be mistaken for a peer that does not hold the range.</para>
    ///
    /// <para><b>Latency note:</b> the drain holds the partition executor for the full
    /// duration of the backlog (one <c>ReadScheduler</c> round-trip per 512-entry batch
    /// plus one consumer callback per committed entry).  <c>SendHeartbeat</c> runs only
    /// after this method returns, so a node with a large unapplied backlog will delay
    /// its first heartbeat and risk triggering a further election round.  No explicit
    /// bound on the drain is enforced today; a future improvement could cap the drain
    /// and resume it in background once leadership is established.</para>
    /// </summary>
    /// <returns><see langword="true"/> when leadership was published before returning;
    /// <see langword="false"/> when a promotion barrier is pending and
    /// <see cref="CompleteLeaderCommit"/> will publish it.</returns>
    private async Task<bool> BecomeLeaderAsync()
    {
        HLCTimestamp ts = host.HybridLogicalClock.TrySendOrLocalEvent(host.LocalNodeId);
        long nowTicks = host.GetMonotonicTimestamp();
        coreState.NodeState = RaftNodeState.Leader;

        // The depth the previous leader was holding the log at, for a replica it was serving by backfill
        // or seeding by snapshot, carries into this leadership's first rounds (see HeartbeatDriver).
        heartbeats.InheritRetentionBudget(wal.GetLiveReplicaRetentionBudget(), nowTicks);

        // Reconcile the commit frontier with what this node has provably resolved before anything
        // reads it. A follower stint can leave the in-memory frontier below ids the node already
        // DELIVERED (the applied cursor advances only over delivered or resolution-visited rows,
        // so applied ∧ contiguously-present ⇒ resolved); on a follower the leader's re-ship heals
        // that transient, but a LEADER is never backfilled — without this reconciliation the
        // promotion freezes the dip for the whole tenure: the inherited drain sees the range as
        // already applied and skips it, every new commit buffers above the phantom gap, and the
        // advertised frontier pins below the applied prefix (the CommitMonotonicity failures of
        // CI run 33195170707). Capped by contiguous presence so the frontier never certifies an
        // id this node does not contiguously hold; the sole-voter skip-gaps escapes advance the
        // applied cursor over genuinely absent ids, and presence stops below those.
        long presenceCap = wal.GetPresentIndex();
        long resolvedThroughApplied = presenceCap >= 0
            ? Math.Min(coreState.LastAppliedIndex, presenceCap)
            : coreState.LastAppliedIndex;
        long commitIndexBeforeAbsorb = wal.GetCommitIndex();
        if (resolvedThroughApplied > commitIndexBeforeAbsorb)
        {
            if (logger.IsEnabled(LogLevel.Information))
                logger.LogInformation("[{LocalEndpoint}/{PartitionId}/{State}] Promotion frontier reconciliation: commit frontier {Frontier} trails the applied-and-present prefix {Resolved} — absorbing the delivered range.",
                    host.LocalEndpoint, host.PartitionId, coreState.NodeState, commitIndexBeforeAbsorb, resolvedThroughApplied);
            wal.AbsorbResolvedPrefix(resolvedThroughApplied);
        }

        long commitFrontier = wal.GetCommitIndex();
        coreState.SeedLocalCommittedIndexOnPromotion(commitFrontier);
        coreState.LiveCommitFloor = commitFrontier;
        coreState.LastHeartbeat = ts;
        coreState.LastProposalAt = ts;
        coreState.LastHeartbeatTicks = nowTicks;
        coreState.LastProposalAtTicks = nowTicks;
        readIndex.ResetForNewLeadership(nowTicks);
        coreState.SetQuiesced(false);

        long maxLog;
        bool hasVoterPeers = sender.HasVoterPeer();

        try
        {
            // Drain all committed entries up to the promotion frontier. By the time this
            // succeeds every InvokeReplicationReceived call has completed, so the consumer
            // projection is current before the partition is advertised as the serving leader.
            // Consumer exceptions are caught inside ApplyLogToConsumerAsync and do not
            // propagate here; only WAL-level errors (backpressure, shutdown) can reach this
            // catch block.
            //
            // The drain withholds rather than skips, so it reports whether it actually REACHED
            // the frontier — and its backend reads race the WAL write queue (the in-memory
            // frontiers advance at enqueue time), so an entry still queued in the write scheduler
            // is invisible and indistinguishable from a hole. Retry until the writes land and the
            // drain covers the frontier, bounded by the barrier timeout; each retry makes forward
            // progress as writes apply and exits as soon as the frontier is reached, so the common
            // case adds no latency. A frontier still unreached at the deadline means entries below
            // it are genuinely absent or unresolved: serving would fix an incomplete consumer
            // projection for the whole tenure — a leader is never backfilled.
            // A sole voter (e.g. the last survivor of graceful leaves) needs only its own write
            // queue to drain — nothing external can arrive — so its bound is short; with voter
            // peers the full barrier timeout is worth spending, because refusing hands leadership
            // to a peer that may hold the missing entries.
            TimeSpan drainBound = hasVoterPeers ? host.Configuration.LeadershipBarrierTimeout : TimeSpan.FromMilliseconds(250);
            // Deliberately the PROCESS clock, not host.GetMonotonicTimestamp(). This bound is a
            // watchdog on a spin loop, and the loop's own wait below is Task.Delay — real time. A
            // watchdog measured on an injectable clock can be frozen by whoever injects it, and a
            // frozen watchdog is not a watchdog: the loop would burn real time forever while its
            // deadline never arrives. Deadline and wait must read the same clock.
            // Kept on real time on purpose under deterministic simulation too: the loop waits for
            // write-ahead-log writes to land, and a driver completes those by pumping the
            // write-ahead log, not by moving time. A tick-source wait here would let a frozen
            // simulated clock hold the executor for ever.
            long drainDeadlineTicks = Stopwatch.GetTimestamp();

            bool drainCovered = true;

            // Every attempt reads the log. This loop holds the executor, so the WAL completions that
            // raise the drain's readable bound are queued behind it: a drain that trusted the bound
            // here would answer "not covered" on every attempt for a row that has already landed.
            while (!await applier.DrainCommittedAppliesAsync(commitFrontier, trustReadableBound: false).ConfigureAwait(false))
            {
                if (Stopwatch.GetElapsedTime(drainDeadlineTicks) > drainBound)
                {
                    drainCovered = false;
                    break;
                }

                await Task.Delay(2).ConfigureAwait(false);
            }

            if (drainCovered)
            {
                drainGateRefusals = 0;
                lastDrainRefusalApplied = -1;
                lastDrainRefusalFrontier = -1;
                drainRefusalStreakTicks = 0;
            }
            else if (hasVoterPeers)
            {
                // Refusing hands the term to a voter that may hold the missing entries — but only
                // a BOUNDED number of times over the same shape, mirroring the presence gate
                // below. Unbounded refusal was itself the wedge: when a voter majority shares the
                // hole (or shares a commit frontier poisoned past it), every winner refuses here
                // and the partition stays leaderless for the rest of the run, because a hole is
                // only ever repaired by a serving leader's backfill and the refusal is what
                // prevents a leader from existing. Each same-shape win is quorum evidence that no
                // reachable voter holds the missing range; while a fresher live voter IS known,
                // the cap stretches (it can win the term and repair us losslessly), but never to
                // infinity — its own candidacy can be suppressed.
                bool sameShape = coreState.LastAppliedIndex == lastDrainRefusalApplied
                                 && commitFrontier == lastDrainRefusalFrontier;
                drainGateRefusals = sameShape ? drainGateRefusals + 1 : 1;
                // Anchor the grace at the first refusal of this shape. The `== 0` arm covers the
                // one shape that reads as "same" on its very first refusal (applied and frontier
                // both at their -1 init), which would otherwise leave the anchor unset.
                if (!sameShape || drainRefusalStreakTicks == 0)
                    drainRefusalStreakTicks = host.GetMonotonicTimestamp();
                lastDrainRefusalApplied = coreState.LastAppliedIndex;
                lastDrainRefusalFrontier = commitFrontier;

                bool fresherVoterKnown = election.KnowsFresherAliveVoter(wal.GetPresentIndex());
                int refusalCap = fresherVoterKnown ? MaxDeferredGateRefusals : MaxPresenceGateRefusals;

                // The count alone reads an unreachable voter as an absent one. While a voter peer
                // is down, hold the gap-skipping drain for the peer-down grace as well: that peer
                // is the likeliest holder of the missing range, and it cannot deny a vote or
                // backfill this node while it is restarting.
                bool drainGraceHolds = SelfRepairGraceHolds(drainRefusalStreakTicks, out TimeSpan drainWaited, out TimeSpan drainGrace);

                if (drainGateRefusals <= refusalCap || drainGraceHolds)
                    throw new RaftException(
                        $"Promotion refused ({drainGateRefusals}/{refusalCap}): committed drain stopped at {coreState.LastAppliedIndex} below the frontier {commitFrontier}"
                        + (fresherVoterKnown ? " — a fresher live voter is known; deferring self-repair so it can win the term" : "")
                        + (drainGraceHolds ? $" — a voter peer is down; deferring self-repair for the peer-down grace ({drainWaited.TotalSeconds:F1}s of {drainGrace.TotalSeconds:F1}s)" : ""));

                logger.LogError("[{LocalEndpoint}/{PartitionId}/{State}] Committed drain stopped at {LastApplied} below the frontier {Frontier} after {Refusals} consecutive refused promotions over {Waited} with no fresher voter winning — proceeding; entries in the gap are unreachable for every replica.",
                    host.LocalEndpoint, host.PartitionId, coreState.NodeState, coreState.LastAppliedIndex, commitFrontier, drainGateRefusals - 1, drainWaited);

                // Deliver everything this node DOES hold past the gap, so only the genuinely
                // absent entries are lost rather than the whole suffix — the same trade the
                // sole-voter escape below makes.
                await applier.DrainCommittedAppliesAsync(commitFrontier, skipGaps: true).ConfigureAwait(false);

                drainGateRefusals = 0;
                lastDrainRefusalApplied = -1;
                lastDrainRefusalFrontier = -1;
                drainRefusalStreakTicks = 0;
            }
            else
            {
                // A sole voter has no peer to defer to: the departed quorum took the entries with
                // it, refusing forever would leave the partition permanently leaderless, and the
                // gap is unrecoverable either way. Serve, and say so loudly.
                logger.LogError("[{LocalEndpoint}/{PartitionId}/{State}] Committed drain stopped at {LastApplied} below the frontier {Frontier} with no voter peers to defer to — proceeding as sole voter; entries in the gap are unrecoverable.",
                    host.LocalEndpoint, host.PartitionId, coreState.NodeState, coreState.LastAppliedIndex, commitFrontier);

                // Deliver everything this survivor DOES hold past the gap, so only the
                // genuinely absent entries are lost rather than the whole suffix.
                await applier.DrainCommittedAppliesAsync(commitFrontier, skipGaps: true).ConfigureAwait(false);
            }

            maxLog = await wal.GetMaxLogAsync().ConfigureAwait(false);
        }
        catch (Exception ex)
        {
            // Revert to Follower so the node is not left in a half-promoted state.
            // host.Leader was never set (we had not reached that line), so the gate for
            // AmILeader / leader-routed reads remains closed. The election timeout will
            // trigger a new round in the next term.
            logger.LogError("[{LocalEndpoint}/{PartitionId}/{State}] Promotion drain failed — reverting to Follower. {Message}\n{Stacktrace}",
                host.LocalEndpoint, host.PartitionId, coreState.NodeState, ex.Message, ex.StackTrace);
            coreState.NodeState = RaftNodeState.Follower;
            coreState.ResetLocalCommittedIndexOnDemotion();
            throw;
        }

        // Completeness gate: a WAL hole below maxLog means this node is missing entries that may be
        // committed elsewhere (the lone-high-entry-over-a-gap shape the unanchored live-propose
        // broadcast can leave). Serving as leader would fix an incomplete consumer projection for
        // the whole tenure — a leader is never backfilled, and neither drain can deliver entries it
        // does not have. With a voter peer to defer to, revert so a node with a contiguous log wins
        // the next term; the gap-aware election freshness normally prevents this node from winning
        // at all, so the refusal is the defense-in-depth backstop (e.g. a hole opened by an append
        // that raced the election).
        //
        // The refusal must be bounded, or it becomes its own wedge: a refused node reverts,
        // re-elects (it wins again whenever no peer advertises a fresher contiguous position), and
        // refuses again — forever, because a hole is only ever repaired by a serving leader's
        // backfill, and the refusal is exactly what prevents a leader from existing. A sole voter
        // can never be handed the missing range at all. With voter peers, each election win is
        // quorum evidence that no reachable voter holds a fresher contiguous log: a fresher voter
        // denies this node's vote requests (its freshness position is higher) and wins the term
        // itself. In both cases the entries above the hole are unreachable for every replica, so
        // after the bounded refusals the node truncates the orphaned tail above the contiguous
        // frontier and serves. This is the same repair the follower append path applies when an
        // anchored batch exposes a gap, and the same availability trade as the sole-voter drain
        // escapes above: only rows that no replica could ever apply are dropped.
        long presentId = wal.GetPresentIndex();
        if (presentId >= 0 && presentId < maxLog)
        {
            bool sameHole = presentId == lastPresenceRefusalPresent;
            presenceGateRefusals = sameHole ? presenceGateRefusals + 1 : 1;
            if (!sameHole || presenceRefusalStreakTicks == 0)
                presenceRefusalStreakTicks = host.GetMonotonicTimestamp();
            lastPresenceRefusalPresent = presentId;

            // While a fresher live voter is known, stretch the refusal cap: that voter can win the
            // term and repair this node's hole by backfill with nothing lost, so the destructive
            // tail truncation below is deferred longer. Never unbounded — see MaxDeferredGateRefusals.
            bool fresherAliveVoterKnown = election.KnowsFresherAliveVoter(presentId);
            int presenceRefusalCap = fresherAliveVoterKnown ? MaxDeferredGateRefusals : MaxPresenceGateRefusals;

            // A count of wins measures elections, not outages. A voter restart outlasts the whole
            // budget at a 2 s election timeout, and the voter that holds the missing range is
            // exactly the one that is down — so while any voter peer is down the truncation also
            // waits out the peer-down grace. Bounded: the grace expires even if the peer never
            // returns.
            bool presenceGraceHolds = SelfRepairGraceHolds(presenceRefusalStreakTicks, out TimeSpan presenceWaited, out TimeSpan presenceGrace);

            if (hasVoterPeers && (presenceGateRefusals <= presenceRefusalCap || presenceGraceHolds))
            {
                logger.LogError("[{LocalEndpoint}/{PartitionId}/{State}] Promotion refused ({Attempt}/{MaxAttempts}, {Waited} of the peer-down grace {Grace} elapsed): WAL has a hole below the max id (contiguous through {PresentId}, max {MaxLog}) — reverting to Follower so a node with a contiguous log can win the next term.",
                    host.LocalEndpoint, host.PartitionId, coreState.NodeState, presenceGateRefusals, presenceRefusalCap,
                    presenceGraceHolds ? presenceWaited : TimeSpan.Zero, presenceGraceHolds ? presenceGrace : TimeSpan.Zero,
                    presentId, maxLog);
                coreState.NodeState = RaftNodeState.Follower;
                coreState.ResetLocalCommittedIndexOnDemotion();
                throw new RaftException($"Promotion refused: WAL hole below max id (contiguous through {presentId}, max {maxLog})");
            }

            logger.LogError("[{LocalEndpoint}/{PartitionId}/{State}] WAL hole below the max id (contiguous through {PresentId}, max {MaxLog}) and {Reason} — truncating the orphaned tail and serving; the truncated rows are unreachable for every replica.",
                host.LocalEndpoint, host.PartitionId, coreState.NodeState, presentId, maxLog,
                hasVoterPeers
                    ? $"{presenceGateRefusals - 1} consecutive promotions already refused over {presenceWaited} with no fresher voter winning"
                    : "no voter peers to defer to");

            try
            {
                // The floor never truncates a row the node has applied: the applied cursor sits at
                // or below the contiguous frontier except after a skip-gaps drain, so the Max
                // protects delivered rows. The commit frontier is deliberately NOT in the floor:
                // when it sits ABOVE the contiguous frontier it is poisoned (a real commit
                // requires presence — the shape the old monotonic EnqueueCommit jump produced on a
                // holey barrier leader), and flooring on it made this truncation a no-op that
                // re-refused forever instead of self-repairing.
                long truncateFloor = Math.Max(presentId, coreState.LastAppliedIndex);
                if (commitFrontier > truncateFloor)
                    logger.LogError("[{LocalEndpoint}/{PartitionId}/{State}] Commit frontier {Frontier} sits above the contiguous frontier {PresentId} — a poisoned frontier; ignoring it for the orphaned-tail truncation floor.",
                        host.LocalEndpoint, host.PartitionId, coreState.NodeState, commitFrontier, presentId);
                maxLog = await wal.TruncateLogsAfterAsync(truncateFloor).ConfigureAwait(false);
                presentId = wal.GetPresentIndex();
            }
            catch (Exception ex)
            {
                logger.LogError("[{LocalEndpoint}/{PartitionId}/{State}] Orphaned-tail truncation failed — reverting to Follower. {Message}\n{Stacktrace}",
                    host.LocalEndpoint, host.PartitionId, coreState.NodeState, ex.Message, ex.StackTrace);
                coreState.NodeState = RaftNodeState.Follower;
                coreState.ResetLocalCommittedIndexOnDemotion();
                throw;
            }

            presenceGateRefusals = 0;
            lastPresenceRefusalPresent = -1;
            presenceRefusalStreakTicks = 0;

            if (presentId >= 0 && presentId < maxLog)
            {
                // A queued append landed above the hole between the max-log read and the
                // truncation, so the log is holey again. Refuse this round; the next promotion
                // re-evaluates from a quiescent write queue.
                logger.LogError("[{LocalEndpoint}/{PartitionId}/{State}] Promotion refused: WAL hole re-opened after truncation (contiguous through {PresentId}, max {MaxLog}) — reverting to Follower.",
                    host.LocalEndpoint, host.PartitionId, coreState.NodeState, presentId, maxLog);
                coreState.NodeState = RaftNodeState.Follower;
                coreState.ResetLocalCommittedIndexOnDemotion();
                throw new RaftException($"Promotion refused: WAL hole re-opened after truncation (contiguous through {presentId}, max {maxLog})");
            }
        }
        else
        {
            presenceGateRefusals = 0;
            lastPresenceRefusalPresent = -1;
            presenceRefusalStreakTicks = 0;
        }

        // The inherited-tail decision must come from the enqueue-advanced presence frontier, not
        // the adapter read: GetMaxLogAsync goes through the ReadScheduler straight to the backend
        // and cannot see an append still queued in the write scheduler, so under write-worker
        // latency it under-reports and would skip the barrier — publishing leadership while a
        // prior-term entry that is committed on quorum sits unapplied for the entire tenure (a
        // leader is never backfilled). GetPresentIndex advances at enqueue time and can never
        // under-report a queued append, and the hole gate above already established
        // presentId >= maxLog whenever presence is tracked. Facades that do not track presence
        // (presentId == -1, test stubs) fall back to the adapter read, which is exact for them.
        long inheritedTail = presentId >= 0 ? presentId : maxLog;

        // Seed the propose-id allocator to exactly one above this node's log tail (Raft §5.3: a
        // leader appends at lastLogIndex + 1). A follower stint can leave the allocator anywhere —
        // LOW after accepting an unresolved prior-term band (stamping from there reissues durably
        // occupied indices, committing two different values at one index: the Jepsen Log Matching
        // violation of run 31805148040), or HIGH after truncated-away stale proposes (stamping
        // from there opens a permanent hole below the first new entry). The hole gate above has
        // already proven the log contiguous through the tail, which is what makes the exact set
        // safe at this point and nowhere else. Seeded BEFORE the barrier propose so the barrier
        // no-op itself is stamped correctly.
        //
        // The Max with the commit frontier exists for facades that do not track presence: their
        // inheritedTail is a backend max-read that can under-report queued writes, and seeding
        // below the frontier would reissue occupied ids. With presence tracked, an honest frontier
        // can never exceed the contiguous tail (a commit requires presence), so a frontier ABOVE
        // it is poisoned — seeding from it would stamp the next write past ids this node does not
        // hold and open a permanent hole below the first new entry. Trust presence there.
        long allocatorTail = presentId >= 0 && commitFrontier > inheritedTail
            ? inheritedTail
            : Math.Max(inheritedTail, commitFrontier);
        wal.SeedProposeAllocator(allocatorTail + 1);

        if (inheritedTail <= commitFrontier)
        {
            // No inherited tail: the drain above already proved the consumer projection complete.
            // Publish leader status only after the drain. host.Leader is the gate for
            // AmILeader, so no external observer can see leader == self while the drain
            // is in progress.
            host.Leader = host.LocalEndpoint;
            return true;
        }

        // Inherited prior-term entries exist above the commit frontier. Commit a new-term no-op
        // before serving: CompleteLeaderCommit's inherited drain applies the whole prefix, then
        // publishes leadership. The entry rides the normal proposal path so quorum, durability
        // and commit broadcast all behave exactly like a client write.
        RaftLog barrierLog = new()
        {
            LogType = RaftSystemConfig.LeadershipBarrierLogType,
            LogData = [],
        };

        RaftOperationStatus status;
        HLCTimestamp barrierTicket;

        try
        {
            (status, barrierTicket) = ReplicateLogs([barrierLog], autoCommit: true);
        }
        catch (Exception ex)
        {
            // Same all-or-nothing contract as the drain: a barrier that cannot even be enqueued
            // (WAL backpressure, shutdown) must not leave a Leader that will never publish.
            logger.LogError("[{LocalEndpoint}/{PartitionId}/{State}] Promotion barrier propose failed — reverting to Follower. {Message}\n{Stacktrace}",
                host.LocalEndpoint, host.PartitionId, coreState.NodeState, ex.Message, ex.StackTrace);
            coreState.NodeState = RaftNodeState.Follower;
            coreState.ResetLocalCommittedIndexOnDemotion();
            throw;
        }

        if (status != RaftOperationStatus.Pending)
        {
            logger.LogError("[{LocalEndpoint}/{PartitionId}/{State}] Promotion barrier propose rejected ({Status}) — reverting to Follower.",
                host.LocalEndpoint, host.PartitionId, coreState.NodeState, status);
            coreState.NodeState = RaftNodeState.Follower;
            coreState.ResetLocalCommittedIndexOnDemotion();
            throw new RaftException($"Promotion barrier propose rejected: {status}");
        }

        coreState.LeadershipBarrierTicket = barrierTicket;
        coreState.LeadershipBarrierTerm = coreState.CurrentTerm;
        coreState.LeadershipBarrierArmedTicks = host.GetMonotonicTimestamp();

        if (logger.IsEnabled(LogLevel.Information))
            logger.LogInformation("[{LocalEndpoint}/{PartitionId}/{State}] Promotion barrier armed at ticket {Ticket} (inherited tail {Frontier}..{MaxLog}); leadership publishes on commit",
                host.LocalEndpoint, host.PartitionId, coreState.NodeState, barrierTicket, commitFrontier + 1, inheritedTail);

        return false;
    }

    /// <summary>
    /// One line naming every peer currently reporting a durable-write stall in its acks, with the
    /// reported age and how long it has been reporting one — or "none" when no peer does.
    /// </summary>
    private string DescribePeerWalStalls()
    {
        global::System.Text.StringBuilder? stalled = null;

        foreach (RaftNode node in host.Nodes)
        {
            if (node.Endpoint == host.LocalEndpoint)
                continue;

            if (!tracker.IsReportingWalStall(node.Endpoint, out long ageMs, out TimeSpan stalledFor))
                continue;

            stalled ??= new global::System.Text.StringBuilder();
            if (stalled.Length > 0)
                stalled.Append("; ");

            stalled.Append(node.Endpoint)
                   .Append(host.IsVoter(node.Endpoint) ? " (voter)" : " (learner)")
                   .Append(": oldest pending WAL write ").Append(ageMs)
                   .Append(" ms, reported for ").Append(stalledFor.TotalSeconds.ToString("F1")).Append(" s");
        }

        return stalled?.ToString() ?? "none";
    }

    /// <summary>
    /// Lists the peers whose last reported contiguous presence frontier sits below this leader's
    /// own, for the barrier-timeout line. Such a peer holds a hole below the barrier and withholds
    /// its ack for the barrier until the hole is backfilled. "none" when no peer reports one,
    /// including peers that predate the presence report.
    /// </summary>
    private string DescribePeerLogHoles()
    {
        long localPresent = wal.GetPresentIndex();
        if (localPresent < 0)
            return "none";

        global::System.Text.StringBuilder? holed = null;

        foreach (RaftNode node in host.Nodes)
        {
            if (node.Endpoint == host.LocalEndpoint)
                continue;

            if (!tracker.TryGetPresenceFrontier(node.Endpoint, out long peerPresent, out _) || peerPresent >= localPresent)
                continue;

            holed ??= new global::System.Text.StringBuilder();
            if (holed.Length > 0)
                holed.Append("; ");

            holed.Append(node.Endpoint)
                 .Append(host.IsVoter(node.Endpoint) ? " (voter)" : " (learner)")
                 .Append(": contiguous through ").Append(peerPresent)
                 .Append(" of ").Append(localPresent)
                 .Append(", commit frontier ").Append(tracker.GetCommitFrontierOrDefault(node.Endpoint, -1));
        }

        return holed?.ToString() ?? "none";
    }

    /// <summary>
    /// Reverts a promoted-but-unpublished leader (promotion barrier pending) back to Follower.
    /// Mirrors the bookkeeping of the Candidate-timeout demotion in
    /// <see cref="CheckPartitionLeadershipAsync"/>: leadership was never published
    /// (<c>host.Leader</c> was never set to self), so consumers already observe an empty leader —
    /// the <c>InvokeLeaderChanged("")</c> here is a harmless re-notification kept for consistency
    /// with every other demotion path. The election timeout then drives a fresh election in a new
    /// term (possibly won by this same node, which will arm a new barrier).
    /// </summary>
    private async Task RevertUnpublishedPromotionAsync(string reason)
    {
        logger.LogWarning("[{LocalEndpoint}/{PartitionId}/{State}] Reverting unpublished promotion (barrier {Ticket}, term {Term}): {Reason}",
            host.LocalEndpoint, host.PartitionId, coreState.NodeState, coreState.LeadershipBarrierTicket, coreState.LeadershipBarrierTerm, reason);

        HLCTimestamp currentTime = host.HybridLogicalClock.TrySendOrLocalEvent(host.LocalNodeId);
        long nowTicks = host.GetMonotonicTimestamp();

        coreState.NodeState = RaftNodeState.Follower;
        host.Leader = "";
        coreState.LastHeartbeat = currentTime;
        coreState.LastHeartbeatTicks = nowTicks;
        election.ClearExpectedLeaders();
        tracker.ClearAll();
        coreState.ResetLocalCommittedIndexOnDemotion();
        FailAllActiveProposalWaiters();     // also clears the barrier fields
        coreState.LastProposalAt = HLCTimestamp.Zero;
        coreState.LastProposalAtTicks = 0;
        coreState.SetQuiesced(false);

        await host.InvokeLeaderChanged(host.PartitionId, "").ConfigureAwait(false);
    }








    /// <summary>
    /// Resets <see cref="RaftPartitionCoreState.LastProposalAt"/> to <see cref="HLCTimestamp.Zero"/>.  Test-only;
    /// used to assert that the quiesce guard correctly blocks when no proposal history exists.
    /// </summary>
    public void ClearLastProposalAtForTesting()
    {
        coreState.LastProposalAt = HLCTimestamp.Zero;
        coreState.LastProposalAtTicks = 0;
    }

    private RaftNode? SelectStepDownTarget()
    {
        RaftNode? selected = null;
        long selectedCommitIndex = long.MinValue;

        foreach (RaftNode node in host.Nodes)
        {
            if (node.Endpoint == host.LocalEndpoint)
                continue;

            // The notice makes its target campaign at once. A peer whose clock keeps it from leading
            // would only burn a term. Skipped when this node is itself the one out of line: then it
            // measures every healthy peer as wrong.
            if (!host.IsClockOutOfLine && host.PeerClockForbidsLeading(node.Endpoint))
                continue;

            long commitIndex = tracker.GetCommitFrontierOrDefault(
                node.Endpoint,
                tracker.GetStartCommitIndexOrDefault(node.Endpoint, 0));

            if (selected is null ||
                commitIndex > selectedCommitIndex ||
                (commitIndex == selectedCommitIndex &&
                 string.CompareOrdinal(node.Endpoint, selected.Endpoint) < 0))
            {
                selected = node;
                selectedCommitIndex = commitIndex;
            }
        }

        return selected;
    }

    public async Task ReceiveStepDownNoticeAsync(StepDownNoticeRequest request)
    {
        if (coreState.CurrentTerm > request.Term)
            return;

        // Membership fence: only a committed roster member can have been a leader, so a step-down
        // notice from a non-member must not be able to clear our leader and force an election.
        if (!host.IsMember(request.Endpoint))
        {
            logger.LogWarning("[{LocalEndpoint}/{PartitionId}/{State}] Ignoring StepDownNotice from non-member {Endpoint} Term={Term}", host.LocalEndpoint, host.PartitionId, coreState.NodeState, request.Endpoint, request.Term);
            return;
        }

        if (!string.IsNullOrEmpty(host.Leader) && host.Leader != request.Endpoint)
            return;

        // Clock fence (see PeerClockFence). A leader with a fast clock that gives up sends exactly this
        // message, so what the notice says is kept: the sender leads this term no more. That ends
        // quiescence here, and the election timer replaces the leader. Only the fast path is lost, the
        // campaign at once, because it would merge the timestamp.
        if (host.RefusesClockOf(request.Endpoint, request.Time, PeerClockFence.StepDown))
        {
            election.NoteLeadershipLeft(request.Endpoint, request.Term);
            return;
        }

        HLCTimestamp currentTime = host.HybridLogicalClock.ReceiveEvent(host.LocalNodeId, request.Time);

        coreState.NodeState = RaftNodeState.Follower;
        host.Leader = "";
        coreState.CurrentTerm = Math.Max(coreState.CurrentTerm, request.Term);
        coreState.VotingStartedAt = HLCTimestamp.Zero;
        coreState.VotingStartedTicks = 0;
        election.ClearExpectedLeaders();
        tracker.ClearAll();
        coreState.ResetLocalCommittedIndexOnDemotion();
        proposals.ClearWithoutFailingWaiters();

        // A step-down notice is a leadership-loss transition like any other: read-index waiters
        // and the confirmation fast path must die with it. The other demotion paths get this via
        // FailAllActiveProposalWaiters; this path deliberately keeps proposals alive
        // (ClearWithoutFailingWaiters), so the read-index half is invoked directly. Without it,
        // an equal-term notice (Math.Max no-op below the term fence) would leave parked waiters
        // to die by timeout instead of failing fast.
        readIndex.FailAllWaiters();

        coreState.LastHeartbeat = HLCTimestamp.Zero;
        coreState.LastHeartbeatTicks = 0;

        await host.InvokeLeaderChanged(host.PartitionId, "").ConfigureAwait(false);
        await election.StartElectionAsync(currentTime, ignoreRecentVoteCooldown: true).ConfigureAwait(false);
    }

    public async Task ReceiveTransferLeadershipAsync(TransferLeadershipRequest request)
    {
        if (request.TargetEndpoint != host.LocalEndpoint)
            return;

        if (coreState.CurrentTerm > request.Term)
            return;

        // A replica whose candidacy the application withheld must not be handed the partition either:
        // the transfer would seat exactly the incomplete projection the withhold exists to keep out.
        // The leader's pending transfer expires on its own bound and it keeps leading.
        if (coreState.CandidacyWithheld)
        {
            logger.LogWarnTransferRefusedCandidacyWithheld(host.LocalEndpoint, host.PartitionId, coreState.NodeState, request.Endpoint, request.Term);
            return;
        }

        // Same for a storage quarantine: the transfer would seat a log that lost acknowledged entries,
        // a store missing its prefix, or a fail-stopped engine.
        if (coreState.StorageWithholdsCandidacy(wal, out string storageHold))
        {
            logger.LogWarnTransferRefusedStorageQuarantine(host.LocalEndpoint, host.PartitionId, coreState.NodeState, request.Endpoint, request.Term, storageHold);
            return;
        }

        // Same for a wall clock that is out of line with a majority of the voters: this node does not
        // campaign, so accepting would only end the sender's leadership.
        if (election.ClockHoldsCandidacy())
        {
            logger.LogWarnTransferRefusedClockOutOfLine(host.LocalEndpoint, host.PartitionId, coreState.NodeState, request.Endpoint, request.Term);
            return;
        }

        // Membership fence: only the current leader (necessarily a roster member) may hand us
        // leadership; a non-member must not be able to trigger a disruptive election.
        if (!host.IsMember(request.Endpoint))
        {
            logger.LogWarning("[{LocalEndpoint}/{PartitionId}/{State}] Ignoring TransferLeadership from non-member {Endpoint} Term={Term}", host.LocalEndpoint, host.PartitionId, coreState.NodeState, request.Endpoint, request.Term);
            return;
        }

        if (!string.IsNullOrEmpty(host.Leader) && host.Leader != request.Endpoint)
            return;

        // Clock fence (see PeerClockFence). The sender stepped down before it sent this, so the vacancy
        // is recorded as for a refused step-down notice.
        if (host.RefusesClockOf(request.Endpoint, request.Time, PeerClockFence.Transfer))
        {
            election.NoteLeadershipLeft(request.Endpoint, request.Term);
            return;
        }

        HLCTimestamp currentTime = host.HybridLogicalClock.ReceiveEvent(host.LocalNodeId, request.Time);

        coreState.NodeState = RaftNodeState.Follower;
        host.Leader = "";
        coreState.CurrentTerm = Math.Max(coreState.CurrentTerm, request.Term);
        coreState.VotingStartedAt = HLCTimestamp.Zero;
        coreState.VotingStartedTicks = 0;
        election.ClearExpectedLeaders();
        tracker.ClearAll();
        coreState.ResetLocalCommittedIndexOnDemotion();
        FailAllActiveProposalWaiters();
        coreState.LastHeartbeat = HLCTimestamp.Zero;
        coreState.LastHeartbeatTicks = 0;

        await election.StartElectionAsync(currentTime, ignoreRecentVoteCooldown: true).ConfigureAwait(false);
    }

    public async Task ForceLeaderForTestingAsync(ulong? replyCorrelationId)
    {
        if (coreState.NodeState == RaftNodeState.Leader && host.Leader == host.LocalEndpoint)
        {
            CompleteReply(replyCorrelationId, new(RaftResponseType.None, RaftOperationStatus.Success, 0L));
            return;
        }

        HLCTimestamp currentTime = host.HybridLogicalClock.TrySendOrLocalEvent(host.LocalNodeId);

        election.ClearExpectedLeaders();
        tracker.ClearAll();
        coreState.ResetLocalCommittedIndexOnDemotion();
        election.ClearVotes();
        proposals.ClearWithoutFailingWaiters();

        long nowTicks = host.GetMonotonicTimestamp();

        coreState.NodeState = RaftNodeState.Candidate;
        host.Leader = "";
        coreState.VotingStartedAt = currentTime;
        coreState.VotingStartedTicks = nowTicks;
        coreState.LastHeartbeat = currentTime;
        coreState.LastHeartbeatTicks = nowTicks;
        coreState.CurrentTerm++;

        election.IncreaseVotes(host.LocalEndpoint, coreState.CurrentTerm);

        // Durably record the new term and our self-vote before we solicit votes or become leader, so
        // a crash mid-election cannot restart at a stale term or let us vote for someone else this term.
        // Test-only path: a rejected write is logged and the forced promotion proceeds regardless.
        if (!await wal.PersistHardStateAsync(coreState.CurrentTerm, host.LocalEndpoint).ConfigureAwait(false))
        {
            logger.LogWarnHardStateNotPersisted(
                host.LocalEndpoint, host.PartitionId, coreState.NodeState, coreState.CurrentTerm, host.LocalEndpoint,
                "forced leadership (testing)", "Proceeding without durable hard state.");
        }

        await host.InvokeLeaderChanged(host.PartitionId, "").ConfigureAwait(false);

        if (election.CountVoterPeers() == 0)
        {
            // published == false means a promotion barrier is pending; with no voter peers the
            // barrier commits locally via the WAL scheduler (self-quorum, matching the election
            // and propose paths — transitional replicas never gate quorum) and
            // CompleteLeaderCommit fires both the publish and the LeaderChanged notification
            // shortly after.
            bool published = await BecomeLeaderAsync().ConfigureAwait(false);
            if (published)
                await host.InvokeLeaderChanged(host.PartitionId, host.LocalEndpoint).ConfigureAwait(false);
            await heartbeats.SendHeartbeat(true).ConfigureAwait(false);

            CompleteReply(replyCorrelationId, new(RaftResponseType.None, RaftOperationStatus.Success, 0L));
            return;
        }

        await election.RequestVotesAsync(currentTime, coreState.CurrentTerm).ConfigureAwait(false);
        CompleteReply(replyCorrelationId, new(RaftResponseType.None, RaftOperationStatus.Pending, 0L));
    }

    private long GetKnownRemoteMaxLogId(string endpoint) => tracker.GetKnownRemoteMaxLogId(endpoint);

    /// <summary>
    /// Raft §5.4.1 log-freshness comparison: returns <see langword="true"/> when the candidate's
    /// <c>(lastLogTerm, lastLogIndex)</c> is <b>strictly less up-to-date</b> than our local
    /// <c>(localLastLogTerm, localMaxId)</c> — i.e. a strictly higher last-log term wins, and only on
    /// an equal last-log term does the higher index win. This is the check that stops a candidate whose
    /// larger index hides an older last term from being elected over a more current voter.
    /// <para><b>Wire compatibility (last-log-term rollout):</b> a <paramref name="remoteLastLogTerm"/> ≤ 0
    /// means the peer predates the last-log-term field (sends 0) or genuinely has an empty log; in both
    /// cases we cannot trust the term and fall back to index-only comparison, exactly matching the older ordering
    /// so a mixed-version cluster never mis-orders. An empty-log candidate (index 0) loses that fallback
    /// against any non-empty voter anyway.</para>
    /// </summary>
    /// <summary>
    /// Local elapsed time since a monotonic anchor. Returns <see cref="TimeSpan.MaxValue"/> when the
    /// anchor is unset (0) so an "unset" anchor never satisfies a "&lt; timeout" freshness guard — matching
    /// the historical <c>coreState.LastHeartbeat != HLCTimestamp.Zero &amp;&amp; …</c> shape. Callers still gate on the
    /// explicit <c>anchorTicks != 0</c> where the old code gated on <c>!= Zero</c>, for symmetry.
    /// </summary>
    private static TimeSpan MonotonicElapsed(long anchorTicks, long nowTicks) =>
        RaftMonotonic.Elapsed(anchorTicks, nowTicks);



    /// <summary>
    /// Returns the last commit index for <paramref name="endpoint"/>:
    /// • If endpoint equals <see cref="IRaftHost.LocalEndpoint"/> (i.e., this is the leader asking about itself),
    ///   returns <see cref="RaftPartitionCoreState.LocalCommittedIndex"/> — the leader's own durable commit frontier.
    /// • Otherwise returns the last index reported by that follower via <c>CompleteAppendLogs</c>,
    ///   or -1 when no acknowledgement has been received yet.
    /// Must be called on the executor thread (reads private state machine fields).
    /// </summary>
    /// <summary>
    /// Returns the follower's last committed index, or <c>long.MinValue</c> when the follower
    /// has never sent a <c>CompleteAppendLogs</c> for this partition (key absent from
    /// <c>lastCommitIndexes</c>).
    /// <para>
    /// The <c>long.MinValue</c> sentinel lets callers distinguish "not a participant" from
    /// "participant with no committed entries yet (−1)".  <see cref="RaftPartition"/> maps it
    /// to −1 for the non-nullable API and to <c>null</c> for the nullable API.
    /// </para>
    /// </summary>
    internal long GetFollowerCommittedIndex(string endpoint)
    {
        if (endpoint == host.LocalEndpoint)
            return coreState.LocalCommittedIndex;
        if (tracker.TryGetCommitFrontier(endpoint, out long idx))
            return idx;
        return long.MinValue; // sentinel: never heard from on this partition
    }








    /// <summary>
    /// Runs one follower apply turn (<see cref="RaftRequestType.ApplyCommittedEntries"/>): delivers
    /// committed entries the follower has already acknowledged, a bounded number per turn. See
    /// <see cref="FollowerApplyLane"/>.
    /// </summary>
    public Task RunFollowerApplyTurnAsync() => applyLane.RunTurnAsync(posted: true);

    /// <summary>
    /// Discards every piece of per-follower replication progress recorded for
    /// <paramref name="endpoint"/>. Invoked when the committed roster (re)admits the member:
    /// retained progress predates the (re)admission and may describe a log the member no longer
    /// holds (an evicted node typically rejoins with reset state). Stale progress is worse than
    /// none — <see cref="HasLaggingPeer"/> would read the member as caught-up, keep the partition
    /// quiesced, and starve it of the heartbeats that are its only catch-up path. After the reset
    /// the member counts as lagging, so a quiesced leader re-arms heartbeats immediately (the
    /// un-quiesce also re-enters the manager's hot set via the quiesce callback) and backfill
    /// re-anchors from the frontier the follower actually reports.
    /// No-op on non-leaders: followers/candidates rebuild this state on their next election win.
    /// </summary>
    public void ResetFollowerProgress(string endpoint)
    {
        if (coreState.NodeState != RaftNodeState.Leader || string.IsNullOrEmpty(endpoint) || endpoint == host.LocalEndpoint)
            return;

        bool hadProgress = tracker.RemovePeer(endpoint);

        if ((hadProgress || coreState.Quiesced) && logger.IsEnabled(LogLevel.Information))
            logger.LogInformation(
                "[{LocalEndpoint}/{PartitionId}/{State}] Reset replication progress for (re)admitted member {Endpoint} (hadProgress={HadProgress}, wasQuiesced={WasQuiesced})",
                host.LocalEndpoint, host.PartitionId, coreState.NodeState, endpoint, hadProgress, coreState.Quiesced);

        // Waking here (rather than waiting for the next safety sweep to notice the lagging peer)
        // bounds the member's starvation window by the heartbeat interval instead of the sweep period.
        if (coreState.Quiesced)
            coreState.SetQuiesced(false);
    }




    /// <summary>
    /// Appends logs to the Write-Ahead Log and updates the state of the node based on the leader's term.
    /// This method usually runs on follower nodes.
    /// </summary>
    /// <param name="endpoint"></param>
    /// <param name="leaderTerm"></param>
    /// <param name="timestamp"></param>
    /// <param name="logs"></param>
    /// <returns></returns>
    public Task AppendLogsAsync(string endpoint, long term, HLCTimestamp timestamp, List<RaftLog>? logs, long prevLogIndex = 0, long prevLogTerm = 0, ulong? replyCorrelationId = null, bool quiesce = false, long retentionFloor = 0, long retentionBudget = 0) =>
        followerAppend.AppendLogsCoreAsync(endpoint, term, timestamp, logs, prevLogIndex, prevLogTerm, replyCorrelationId, quiesce, retentionFloor, retentionBudget);











    


    










    /// <summary>
    /// Returns the event-driven completion task for an active proposal so that callers can
    /// await it directly instead of polling <see cref="CheckTicketCompletion"/>.
    /// Returns <c>null</c> when the proposal is not found in <see cref="activeProposals"/>
    /// (already cleaned up or never registered), in which case the caller should fall back
    /// to a single <see cref="CheckTicketCompletion"/> poll.
    /// </summary>
    public Task<(RaftProposalTicketState, long)>? GetTicketWaiterTask(HLCTimestamp timestamp) =>
        proposals.GetTicketWaiterTask(timestamp);

    /// <summary>
    /// Checks whether a proposal has been completed/committed or not.
    /// </summary>
    /// <param name="timestamp"></param>
    /// <param name="autoCommit"></param>
    /// <returns></returns>
    public (RaftProposalTicketState state, long commitIndex) CheckTicketCompletion(HLCTimestamp timestamp) =>
        proposals.CheckTicketCompletion(timestamp);

    /// <summary>
    /// The proposal registered under <paramref name="ticket"/>, or null. Test hook: lets a test observe
    /// what a settled record still holds (its entries are released at the commit completion, its last
    /// index is kept) without widening the registry's surface.
    /// </summary>
    internal RaftProposalQuorum? GetRegisteredProposalForTesting(HLCTimestamp ticket) =>
        proposals.TryGet(ticket, out RaftProposalQuorum? proposal) ? proposal : null;

    /// <summary>
    /// Single-fsync commit fast path (<see cref="RaftConfiguration.WalSingleFsyncCommit"/>).
    /// For an <c>autoCommit</c> proposal whose propose quorum is already durable, advances the
    /// leader's commit frontier and moves the proposal to <see cref="RaftProposalState.Committed"/>
    /// <b>before</b> the commit fsync is enqueued, so the client ticket (<see cref="CheckTicketCompletion"/>)
    /// is released on quorum-durable rather than on the leader's own second fsync. The per-entry
    /// <c>Committed</c> record is still written by the subsequent <c>EnqueueCommit</c>; only the
    /// acknowledgement point moves earlier.
    /// <para>
    /// Safe because propose-quorum-durable is the true Raft commit point — a quorum holds the entry
    /// on disk — so "acked ⇒ durable on a quorum" is preserved. The frontier value reused here
    /// (<see cref="RaftProposalQuorum.LastLogIndex"/>) is exactly what <see cref="CompleteLeaderCommit"/>
    /// would set from <c>completion.MaxLogIndex</c>, and a quorum acking this proposal implies it
    /// holds every lower-id entry too (followers append contiguously), so advancing the frontier
    /// here cannot skip an unreplicated predecessor. <see cref="CompleteLeaderCommit"/> still runs
    /// afterward and re-applies the same (idempotent) advance.
    /// </para>
    /// <para>No-op unless the flag is on or the proposal is not <c>autoCommit</c>; the explicit
    /// two-phase path is untouched.</para>
    /// </summary>
    /// <summary>
    /// Completes the event-driven waiters for all active proposals with a failure result
    /// so that any caller awaiting them via <c>WaitForQuorum</c> is unblocked immediately
    /// when leadership is lost. Must be called before <c>activeProposals.Clear()</c> on
    /// every leader→follower transition so the proposal objects are still reachable.
    /// </summary>
    private void FailAllActiveProposalWaiters()
    {
        // Every call site is a leadership-loss (or failed-candidacy) transition, so any pending
        // promotion barrier is dead with the proposals: clear it here so no later completion for
        // its ticket can publish leadership for a term this node no longer leads. The publish path
        // is additionally fenced on coreState.NodeState/term, so this is defense in depth, not the only guard.
        //
        // Read-index waiters die with leadership for the same reason: a confirmation must never
        // survive the term it was requested in.
        readIndex.FailAllWaiters();

        coreState.LeadershipBarrierTicket = HLCTimestamp.Zero;
        coreState.LeadershipBarrierTerm = -1;
        coreState.LeadershipBarrierArmedTicks = 0;

        // A transfer still waiting on its target dies with leadership too: the handover path takes
        // its reply out before reaching here, so anything still pending is a demotion by another
        // cause, and its requester must learn that this node is no longer the one to ask.
        AbortPendingTransfer(RaftOperationStatus.NodeIsNotLeader, "this node stepped down while waiting");

        proposals.FailAllWaitersAndClear();
    }



    /// <summary>
    /// Check-quorum step-down: this leader has not heard same-term acks from a majority of voters
    /// for the configured window, so it is almost certainly isolated and possibly already deposed.
    /// Mirrors the bookkeeping of <see cref="StepDownAsync"/> but sends no step-down notice — the
    /// peers are unreachable by hypothesis, and the majority side elects on its own timeout.
    /// Setting <c>coreState.LastHeartbeatTicks</c> and <c>coreState.LastVotationTicks</c> here means this
    /// node waits 2 × its election timeout before campaigning — unless a majority-side leader adopts it
    /// as a follower first, which releases the cooldown (<c>LastLeaderContactTicks</c>). The wait is
    /// deliberately longer than a follower's: a follower that heard this node's last heartbeat campaigns
    /// one election timeout after it, so the followers, not the deposed leader, win the next term.
    /// </summary>
    private async Task StepDownOnQuorumLossAsync()
    {
        logger.LogWarning(
            "[{LocalEndpoint}/{PartitionId}/{State}] Check-quorum: no majority of voter acks within {Window} — stepping down. Term={CurrentTerm}",
            host.LocalEndpoint, host.PartitionId, coreState.NodeState,
            host.Configuration.CheckQuorumWindow, coreState.CurrentTerm);

        HLCTimestamp currentTime = host.HybridLogicalClock.TrySendOrLocalEvent(host.LocalNodeId);
        long nowTicks = host.GetMonotonicTimestamp();

        coreState.NodeState = RaftNodeState.Follower;
        host.Leader = "";
        coreState.LastHeartbeat = currentTime;
        coreState.LastVotation = currentTime;
        coreState.LastHeartbeatTicks = nowTicks;
        coreState.LastVotationTicks = nowTicks;
        election.ClearExpectedLeaders();
        tracker.ClearAll();
        coreState.ResetLocalCommittedIndexOnDemotion();
        FailAllActiveProposalWaiters();
        coreState.LastProposalAt = HLCTimestamp.Zero;
        coreState.LastProposalAtTicks = 0;
        coreState.SetQuiesced(false);

        await host.InvokeLeaderChanged(host.PartitionId, "").ConfigureAwait(false);
    }


    /// <summary>
    /// Durable-write stall step-down: this leader's own WAL write has been pending past
    /// <see cref="RaftConfiguration.WalStallStepDownTimeout"/>. Same-term voluntary demotion with the
    /// bookkeeping of <see cref="StepDownAsync"/> — in particular <see cref="FailAllActiveProposalWaiters"/>,
    /// so every caller waiting on a proposal is answered now and re-routes to the successor instead of
    /// waiting out its own timeout — plus a step-down notice to the most caught-up peer. Unlike the
    /// check-quorum step-down the network is healthy by hypothesis, so the notice cuts the failover to
    /// about one round trip instead of an election timeout. <c>LastHeartbeatTicks</c> is re-anchored so
    /// this node waits a full election timeout before it could campaign, and the candidacy gate keeps it
    /// from campaigning at all while the write is still pending: the stalled append may complete later,
    /// and a completion from this term that lands after the demotion is caught by the leader-state fence
    /// in the WAL completion router (the caller is failed, nothing fans out).
    /// </summary>
    private async Task StepDownOnWalStallAsync(double pendingWriteAgeMs)
    {
        HLCTimestamp currentTime = host.HybridLogicalClock.TrySendOrLocalEvent(host.LocalNodeId);
        RaftNode? stepDownTarget = SelectStepDownTarget();
        long nowTicks = host.GetMonotonicTimestamp();

        logger.LogWarning(
            "[{LocalEndpoint}/{PartitionId}/{State}] Durable-write stall: this leader's oldest pending WAL write has been unanswered for {AgeMs:F0} ms (step-down bound {Bound}) — stepping down in term {CurrentTerm} and notifying {Successor}; this node will not campaign again until the write completes",
            host.LocalEndpoint, host.PartitionId, coreState.NodeState,
            pendingWriteAgeMs, host.Configuration.WalStallStepDownTimeout, coreState.CurrentTerm,
            stepDownTarget?.Endpoint ?? "(no peer)");

        KommanderMetrics.WalStallStepDownsTotal.Add(1);

        await DemoteOnLocalFaultAsync(stepDownTarget, currentTime, nowTicks).ConfigureAwait(false);
    }

    /// <summary>
    /// Storage fail-stop step-down: the engine under this leader's WAL refused every further write on
    /// a <c>Corruption</c> status (<see cref="IRaftWalFacade.GetStorageFailStopReason"/>). Nothing this
    /// leader accepts can commit any more, so it yields now, with the step-down notice that cuts the
    /// failover to a round trip, and the storage quarantine keeps it from campaigning again for the life
    /// of the process. Same demotion as the stall step-down; only the cause and the log line differ.
    /// </summary>
    private async Task StepDownOnStorageFailureAsync(string reason)
    {
        HLCTimestamp currentTime = host.HybridLogicalClock.TrySendOrLocalEvent(host.LocalNodeId);
        RaftNode? stepDownTarget = SelectStepDownTarget();
        long nowTicks = host.GetMonotonicTimestamp();

        if (logger.IsEnabled(LogLevel.Critical))
        {
            logger.LogCritical(
                "[{LocalEndpoint}/{PartitionId}/{State}] Storage fail-stop: the engine refuses every write — stepping down in term {CurrentTerm} and notifying {Successor}; this node will not campaign again until it is repaired and restarted. {Reason}",
                host.LocalEndpoint, host.PartitionId, coreState.NodeState, coreState.CurrentTerm,
                stepDownTarget?.Endpoint ?? "(no peer)", reason);
        }

        await DemoteOnLocalFaultAsync(stepDownTarget, currentTime, nowTicks).ConfigureAwait(false);
    }

    /// <summary>
    /// Clock step-down: this node's wall clock is out of line with a majority of the voters
    /// (<see cref="IRaftPartitionHost.IsClockOutOfLine"/>), so it must not stamp entries. Same demotion as
    /// the storage step-downs; the election coordinator holds this node's candidacy while the verdict
    /// lasts. The notice cuts the failover to a round trip when the clock is slow. When it is fast, the
    /// successor refuses the timestamp of the notice, keeps only the fact that this node left, and
    /// campaigns on its election timer.
    /// </summary>
    private async Task StepDownOnClockOutOfLineAsync()
    {
        HLCTimestamp currentTime = host.HybridLogicalClock.TrySendOrLocalEvent(host.LocalNodeId);
        RaftNode? stepDownTarget = SelectStepDownTarget();
        long nowTicks = host.GetMonotonicTimestamp();

        logger.LogWarnClockStepDown(
            host.LocalEndpoint, host.PartitionId, coreState.NodeState, coreState.CurrentTerm,
            stepDownTarget?.Endpoint ?? "(no peer)");

        await DemoteOnLocalFaultAsync(stepDownTarget, currentTime, nowTicks).ConfigureAwait(false);
    }

    /// <summary>
    /// The demotion shared by the step-downs for a local fault (a stalled write, a fail-stopped
    /// engine, a wall clock that is out of line): same-term voluntary demotion with the bookkeeping of <see cref="StepDownAsync"/>, every
    /// waiting caller answered so it re-routes to the successor, and a step-down notice to
    /// <paramref name="stepDownTarget"/> when there is one. A caller whose WAL write is still pending
    /// is answered <see cref="RaftOperationStatus.ProposalOutcomeUnknown"/>, never a definite refusal:
    /// the write completes later and a later leader can commit it.
    /// </summary>
    private async Task DemoteOnLocalFaultAsync(RaftNode? stepDownTarget, HLCTimestamp currentTime, long nowTicks)
    {
        coreState.NodeState = RaftNodeState.Follower;
        host.Leader = "";
        coreState.LastHeartbeat = currentTime;
        coreState.LastVotation = currentTime;
        coreState.LastHeartbeatTicks = nowTicks;
        coreState.LastVotationTicks = nowTicks;
        coreState.VotingStartedAt = HLCTimestamp.Zero;
        coreState.VotingStartedTicks = 0;
        election.ClearExpectedLeaders();
        tracker.ClearAll();
        coreState.ResetLocalCommittedIndexOnDemotion();
        FailAllActiveProposalWaiters();
        coreState.LastProposalAt = HLCTimestamp.Zero;
        coreState.LastProposalAtTicks = 0;
        coreState.SetQuiesced(false);

        // The operations stuck behind the faulted write (a propose, a checkpoint, the commit or the
        // rollback of a proposal that reached quorum) are still pending WAL operations: their callers
        // wait on the write's completion, not on a quorum waiter, so FailAllActiveProposalWaiters does
        // not reach them and they would sit until the reply timeout — the very wait this step-down
        // exists to cut. They are answered here with the answer their completion's leader-state fence
        // would give, ProposalOutcomeUnknown, and never NodeIsNotLeader, which callers read as
        // "nothing was appended". None of them is a definite refusal: the write is still queued and
        // lands in this node's log when the engine answers, and this node may win a later term and
        // commit it. A pending commit is certain to take effect under any successor, because its
        // proposal reached quorum — answering it NodeIsNotLeader told CamusDB that a DROP TABLE was
        // not committed six seconds before every node applied it. The operations stay tracked for
        // the completion's leader-state fence.
        List<ulong> stalledCallers = proposals.DetachPendingLeaderReplies();
        foreach (ulong correlationId in stalledCallers)
            CompleteReply(correlationId, new(RaftResponseType.None, RaftOperationStatus.ProposalOutcomeUnknown, 0L));

        if (stalledCallers.Count > 0)
            logger.LogWarning(
                "[{LocalEndpoint}/{PartitionId}/{State}] Released {Count} caller(s) waiting on a pending WAL write as ProposalOutcomeUnknown: the entries may still commit under a later leader",
                host.LocalEndpoint, host.PartitionId, coreState.NodeState, stalledCallers.Count);

        await host.InvokeLeaderChanged(host.PartitionId, "").ConfigureAwait(false);

        if (stepDownTarget is not null)
        {
            host.EnqueueResponse(stepDownTarget.Endpoint, new(
                RaftResponderRequestType.StepDownNotice,
                stepDownTarget,
                new StepDownNoticeRequest(host.PartitionId, coreState.CurrentTerm, currentTime, host.LocalEndpoint)));
        }
    }

    /// <summary>
    /// Follower-side snapshot install (Raft "Rule 7") — see
    /// <see cref="SnapshotInstaller.InstallSnapshotAsync"/>.
    /// </summary>
    public async Task<RaftResponse> InstallSnapshotAsync(SnapshotInstallRequest request)
    {
        RaftResponse response = await snapshotInstaller.InstallSnapshotAsync(request).ConfigureAwait(false);

        if (response.SnapshotOutcome == SnapshotInstallOutcome.Installed)
        {
            bool resume = false;

            // The install this replica asked for landed: its projection is the leader's now, and the
            // committed entries above the boundary can be delivered again.
            if (reseedRequestedTicks != 0)
            {
                reseedRequestedTicks = 0;
                reseedRequestedFrom = "";

                logger.LogWarnReseedComplete(host.LocalEndpoint, host.PartitionId, coreState.NodeState, request.SnapshotIndex);
                resume = true;
            }

            // Any installed snapshot replaces the application state whole, so it also completes the
            // application-floor repair — whether this replica asked for it or the leader sent it on
            // its own. The partition may campaign again.
            if (coreState.ApplicationFloorRepairPending)
            {
                coreState.ApplicationFloorRepairPending = false;
                if (coreState.StorageState == RaftPartitionStorageState.ApplicationFloorBelowCompaction)
                    ExitStorageState(RaftPartitionStorageState.ApplicationFloorBelowCompaction);

                logger.LogInfoApplicationFloorRepaired(host.LocalEndpoint, host.PartitionId, coreState.NodeState, request.SnapshotIndex);
                resume = true;
            }

            if (resume)
                await ResumeCommittedAppliesAsync().ConfigureAwait(false);
        }

        return response;
    }

    // ── storage integrity ──────────────────────────────────────────────────────────────────────
    // The consensus consequences of a storage verdict: the restore (RaftWriteAhead) and the engine
    // (IWAL.GetFailStopReason) report, and these turn the report into a quarantine the election
    // coordinator enforces (RaftPartitionCoreState.StorageWithholdsCandidacy / StorageDeniesVote),
    // an apply hold, a snapshot request, or a step-down. All on the executor turn.

    /// <summary>
    /// Turns the restore's storage verdict into state. A refused consumer replay holds live applies at
    /// once — the first append after the restore would otherwise deliver onto the incomplete store —
    /// and arms the snapshot request the tick sends once a leader is known. The lost-entries verdict
    /// records the watermark the presence frontier must reach again.
    /// </summary>
    private void ApplyRestoreStorageVerdict(in RaftRestoreStorageVerdict verdict)
    {
        if (verdict.ApplicationReplayRefused)
        {
            coreState.ApplicationFloorRepairPending = true;
            applier.SetConsumerAppliesHeld(true);
        }

        if (verdict.State == RaftPartitionStorageState.Healthy)
            return;

        if (verdict.State == RaftPartitionStorageState.LostAcknowledgedEntries)
        {
            if (verdict.LogTermBar >= 0)
            {
                // The lost-synced-writes verdict: no watermark to reach (it went with the tail), so
                // the frontier must pass what survived, or its term must rise above the bar.
                coreState.LostAcknowledgedThrough = verdict.PresentThrough + 1;
                coreState.LostSyncedWritesTermBar = verdict.LogTermBar;
                coreState.LostSyncedWritesReason = verdict.Reason;
            }
            else
                coreState.LostAcknowledgedThrough = verdict.AcknowledgedThrough;
        }

        if (verdict.State == RaftPartitionStorageState.EngineFailed)
        {
            // The engine was already fail-stopped when the restore ran: record the reason the tick
            // would otherwise fetch, so the election gates and the health probe explain themselves
            // from this turn on (ObserveStorageIntegrityAsync skips a partition already in this state).
            string reason = wal.GetStorageFailStopReason() ?? "the storage engine fail-stopped before the restore completed";
            coreState.StorageFailReason = reason;
            logger.LogCritPartitionStorageEngineFailed(host.LocalEndpoint, host.PartitionId, coreState.NodeState, reason);
        }

        EnterStorageState(verdict.State);
    }

    private void EnterStorageState(RaftPartitionStorageState state)
    {
        coreState.StorageState = state;
        KommanderMetrics.RecordStorageQuarantine(host.PartitionId, state, entered: true);
    }

    private void ExitStorageState(RaftPartitionStorageState state)
    {
        coreState.StorageState = RaftPartitionStorageState.Healthy;
        KommanderMetrics.RecordStorageQuarantine(host.PartitionId, state, entered: false);
    }

    /// <summary>
    /// The per-tick storage check (see <see cref="CheckPartitionLeadershipAsync"/>). One volatile read
    /// in the healthy steady state.
    /// </summary>
    private async Task ObserveStorageIntegrityAsync()
    {
        // A fail-stopped engine refuses every write: nothing this partition appends, votes or proposes
        // can become durable. Step down if leading; the quarantine does the rest for the life of the process.
        if (coreState.StorageState != RaftPartitionStorageState.EngineFailed
            && wal.GetStorageFailStopReason() is { } failStop)
        {
            coreState.StorageFailReason = failStop;
            EnterStorageState(RaftPartitionStorageState.EngineFailed);
            logger.LogCritPartitionStorageEngineFailed(host.LocalEndpoint, host.PartitionId, coreState.NodeState, failStop);

            if (coreState.NodeState == RaftNodeState.Leader)
                await StepDownOnStorageFailureAsync(failStop).ConfigureAwait(false);

            return;
        }

        if (coreState.StorageState == RaftPartitionStorageState.LostAcknowledgedEntries)
        {
            long present = wal.GetPresentIndex();
            long acknowledged = coreState.LostAcknowledgedThrough;

            // The leader replicated past the watermark (or a snapshot covered it): this log is a prefix
            // of the leader's again and may vote and lead. The gates already opened on the live frontier;
            // this flips the state for the health probe and says so once.
            if (coreState.LostAcknowledgedEntriesRepaired(wal))
            {
                long bar = coreState.LostSyncedWritesTermBar;
                if (bar >= 0)
                {
                    // The lost-synced-writes verdict is persisted by the backend; record the
                    // reconciliation so the next restart does not quarantine this event again. If the
                    // record does not land the gates stay open (the live frontier proves the repair),
                    // the state stays for the probe, and the next tick retries.
                    if (!await wal.MarkLostSyncedWritesReconciledAsync().ConfigureAwait(false))
                    {
                        logger.LogWarning(
                            "[{Endpoint}/{Partition}] Lost synced writes repaired by replication, but the reconciliation could not be recorded; retrying on the next tick",
                            host.LocalEndpoint, host.PartitionId);
                        return;
                    }

                    long presentTerm = wal.GetPresentTerm();
                    logger.LogInfoLostSyncedWritesRepaired(host.LocalEndpoint, host.PartitionId, present, presentTerm, bar);
                }
                else
                    logger.LogInfoLostAcknowledgedEntriesRepaired(host.LocalEndpoint, host.PartitionId, acknowledged, present);

                ExitStorageState(RaftPartitionStorageState.LostAcknowledgedEntries);
                coreState.LostAcknowledgedThrough = -1;
                coreState.LostSyncedWritesTermBar = -1;
                coreState.LostSyncedWritesReason = null;
                coreState.LostSyncedWritesLeaderConfirmed = false;

                if (coreState.ApplicationFloorRepairPending)
                    EnterStorageState(RaftPartitionStorageState.ApplicationFloorBelowCompaction);
            }
        }

        // The application-floor repair: ask the leader for a whole-partition snapshot whenever no request
        // is pending. RequestReseedAsync re-arms the bound; a request that expires without a snapshot
        // keeps the apply hold (AbandonReseedRequestAsync) and lands here again on the next tick.
        if (coreState.ApplicationFloorRepairPending
            && reseedRequestedTicks == 0
            && coreState.NodeState != RaftNodeState.Leader
            && !string.IsNullOrEmpty(host.Leader)
            && host.Leader != host.LocalEndpoint)
        {
            await RequestReseedAsync(null).ConfigureAwait(false);
        }
    }

    /// <summary>
    /// This partition's storage verdict for <see cref="IRaft.GetPartitionStorageHealth"/>. Safe from
    /// any thread: volatile fields and the presence frontier (one aligned long), so the answer may be a
    /// transition stale but never torn. A lost-entries quarantine that the live frontier has already
    /// repaired reads Healthy here before the tick has flipped the state.
    /// </summary>
    internal RaftPartitionStorageHealth GetStorageHealth()
    {
        if (wal.GetStorageFailStopReason() is { } failStop)
            return new RaftPartitionStorageHealth(RaftPartitionStorageState.EngineFailed, failStop);

        switch (coreState.StorageState)
        {
            case RaftPartitionStorageState.EngineFailed:
                return new RaftPartitionStorageHealth(RaftPartitionStorageState.EngineFailed, coreState.StorageFailReason);

            case RaftPartitionStorageState.LostAcknowledgedEntries:
            {
                long present = wal.GetPresentIndex();
                long acknowledged = coreState.LostAcknowledgedThrough;
                long bar = coreState.LostSyncedWritesTermBar;
                if (bar >= 0)
                {
                    // The lost-synced-writes flavour stays reported until the tick has RECORDED the
                    // reconciliation in the backend (ObserveStorageIntegrityAsync exits the state only
                    // after that): a probe that read Healthy from the live frontier alone could be
                    // acted on — the node restarted — before the record landed, and the restart
                    // would quarantine the same event again. The election gates open on the live
                    // frontier regardless; only the report waits.
                    string progress = coreState.LostAcknowledgedEntriesRepaired(wal)
                        ? "a leader has reconciled the log, and the reconciliation is being recorded"
                        : $"votes and candidacy are withheld until a leader replicates past it, appends an entry from a term above {bar}, or confirms this frontier as its own";
                    return new RaftPartitionStorageHealth(
                        RaftPartitionStorageState.LostAcknowledgedEntries,
                        $"{coreState.LostSyncedWritesReason}; the surviving log is contiguous through {present} at term {wal.GetPresentTerm()}; {progress}",
                        AcknowledgedThrough: -1,
                        PresentThrough: present);
                }
                if (present < acknowledged)
                    return new RaftPartitionStorageHealth(
                        RaftPartitionStorageState.LostAcknowledgedEntries,
                        $"the log is contiguous through {present} but this node had acknowledged ids through {acknowledged}; votes and candidacy are withheld until the leader replicates past the watermark",
                        AcknowledgedThrough: acknowledged,
                        PresentThrough: present);
                break;
            }
        }

        if (coreState.ApplicationFloorRepairPending)
            return new RaftPartitionStorageHealth(
                RaftPartitionStorageState.ApplicationFloorBelowCompaction,
                "the application's durable floor is below the WAL compaction floor; consumer applies are held and the leader is asked for a snapshot");

        return RaftPartitionStorageHealth.Healthy;
    }

    /// <summary>
    /// This partition's leadership view for <see cref="IRaft.GetPartitionLeaderStatus"/>. Safe from
    /// any thread and computed at read time: the leaderless period comes from
    /// <see cref="ElectionCoordinator.ReadLeaderlessMs"/> (volatile fields that only the executor
    /// writes), and the leader test reads the volatile node state and the published leader. The
    /// answer can be one transition stale, never torn.
    /// </summary>
    internal RaftPartitionLeaderStatus GetLeaderStatus()
    {
        long nowTicks = host.GetMonotonicTimestamp();

        // Published leadership, as AmILeader answers it: a winner whose promotion barrier has not
        // committed is Leader by role but does not serve yet.
        bool isLeader = coreState.NodeState == RaftNodeState.Leader
                        && string.Equals(host.Leader, host.LocalEndpoint, StringComparison.Ordinal);

        return new RaftPartitionLeaderStatus(
            isLeader,
            election.ReadLeaderlessMs(nowTicks),
            (long)election.LeaderlessThreshold.TotalMilliseconds);
    }

    // ── re-seed: follower side ─────────────────────────────────────────────────────────────────

    /// <summary>
    /// Asks the leader for a whole-partition snapshot and holds committed applies until it installs —
    /// see <see cref="IRaft.RequestReseedAsync"/>. Runs on the executor turn, so the hold cannot land
    /// in the middle of a drain and the applied index reported back is the one the hold froze.
    /// </summary>
    public Task RequestReseedAsync(ulong? replyCorrelationId)
    {
        if (coreState.NodeState == RaftNodeState.Leader)
        {
            CompleteReply(replyCorrelationId, new(RaftResponseType.None, RaftOperationStatus.NodeIsNotLeader, coreState.LastAppliedIndex));
            return Task.CompletedTask;
        }

        string leader = host.Leader;
        RaftNode? leaderNode = null;

        if (!string.IsNullOrEmpty(leader) && leader != host.LocalEndpoint)
        {
            IReadOnlyList<RaftNode> nodes = host.Nodes;
            for (int i = 0; i < nodes.Count; i++)
            {
                if (nodes[i].Endpoint == leader)
                {
                    leaderNode = nodes[i];
                    break;
                }
            }
        }

        if (leaderNode is null)
        {
            logger.LogWarning(
                "[{LocalEndpoint}/{PartitionId}/{State}] Re-seed request refused: no leader is known to ask (leader '{Leader}')",
                host.LocalEndpoint, host.PartitionId, coreState.NodeState, leader);
            CompleteReply(replyCorrelationId, new(RaftResponseType.None, RaftOperationStatus.Errored, coreState.LastAppliedIndex));
            return Task.CompletedTask;
        }

        // A repeat while a request is pending re-sends it (the first may have reached a leader that
        // was deposed before it acted) without re-arming the bound.
        if (reseedRequestedTicks == 0)
        {
            applier.SetConsumerAppliesHeld(true);
            reseedRequestedTicks = host.GetMonotonicTimestamp();
            reseedRequestedFrom = leader;

            logger.LogWarnReseedRequested(
                host.LocalEndpoint, host.PartitionId, coreState.NodeState, leader, coreState.LastAppliedIndex,
                host.Configuration.ReseedRequestTimeout);
        }

        HLCTimestamp currentTime = host.HybridLogicalClock.TrySendOrLocalEvent(host.LocalNodeId);

        host.EnqueueResponse(leaderNode.Endpoint, new(
            RaftResponderRequestType.Reseed,
            leaderNode,
            new ReseedRequest(host.PartitionId, coreState.CurrentTerm, currentTime, host.LocalEndpoint)));

        CompleteReply(replyCorrelationId, new(RaftResponseType.None, RaftOperationStatus.Success, coreState.LastAppliedIndex));
        return Task.CompletedTask;
    }

    /// <summary>
    /// Drops a pending re-seed request and resumes committed applies where the hold froze them — unless
    /// the request was the application-floor repair, whose applies must stay held: the store is missing
    /// entries the WAL no longer holds, and resuming would apply a suffix onto it. The tick repeats the
    /// request instead.
    /// </summary>
    private async Task AbandonReseedRequestAsync(string reason)
    {
        reseedRequestedTicks = 0;
        reseedRequestedFrom = "";

        if (coreState.ApplicationFloorRepairPending)
        {
            logger.LogWarnStorageReseedRepeated(host.LocalEndpoint, host.PartitionId, coreState.NodeState, reason);
            return;
        }

        logger.LogWarnReseedExpiredOnFollower(
            host.LocalEndpoint, host.PartitionId, coreState.NodeState, host.Configuration.ReseedRequestTimeout,
            coreState.LastAppliedIndex, reason);

        await ResumeCommittedAppliesAsync().ConfigureAwait(false);
    }

    /// <summary>
    /// Releases the apply hold and drains what accumulated, in log id order, on the executor turn.
    /// Exactly-once is preserved by the applied cursor: an installed snapshot seeded it at the
    /// boundary, so the drain starts above it and never re-delivers the imported prefix.
    ///
    /// <para>The flush after the drain is not optional on a leader. The tick calls this on a replica
    /// that won an election with a re-seed request pending, and that leader can commit a write at
    /// quorum after it publishes its leadership and before the tick releases the hold. The drain
    /// does not see such an entry until its commit marker is readable; the leader kept the batch
    /// (<see cref="LogApplicator.ApplyOrDeferLeaderBatchAsync"/>) and the flush delivers it.</para>
    /// </summary>
    private async Task ResumeCommittedAppliesAsync()
    {
        applier.SetConsumerAppliesHeld(false);

        long commitFrontier = wal.GetCommitIndex();
        if (commitFrontier > coreState.LastAppliedIndex)
            await applier.DrainCommittedAppliesAsync(commitFrontier).ConfigureAwait(false);

        await applier.FlushDeferredLeaderAppliesAsync().ConfigureAwait(false);
    }

    /// <summary>Whether a re-seed request is pending on this replica (its committed applies are held).</summary>
    public bool IsReseedPending => Volatile.Read(ref reseedRequestedTicks) != 0;

    // ── re-seed: leader side ───────────────────────────────────────────────────────────────────

    /// <summary>
    /// A follower asked to be re-seeded. The snapshot must sit above anything the follower applied
    /// before it held its applies, which any checkpoint taken from now on does: record the checkpoint
    /// current at the request and propose a new one; the tick ships the transfer once it commits.
    /// </summary>
    public async Task ReceiveReseedRequestAsync(string endpoint, long term)
    {
        if (coreState.NodeState != RaftNodeState.Leader)
        {
            logger.LogDebugReseedDropped(host.LocalEndpoint, host.PartitionId, coreState.NodeState, endpoint, "not the leader");
            return;
        }

        if (term > coreState.CurrentTerm)
        {
            if (logger.IsEnabled(LogLevel.Debug))
                logger.LogDebugReseedDropped(host.LocalEndpoint, host.PartitionId, coreState.NodeState, endpoint, $"requester term {term} is above this leader's {coreState.CurrentTerm}");
            return;
        }

        if (endpoint == host.LocalEndpoint || !host.IsMember(endpoint) || FindNode(endpoint) is null)
        {
            logger.LogDebugReseedDropped(host.LocalEndpoint, host.PartitionId, coreState.NodeState, endpoint, "not a peer of this partition");
            return;
        }

        if (host.PartitionStateTransfer is null && host.StateMachineTransfer is null
            && !(host.PartitionId == RaftSystemConfig.SystemPartition && host.SystemStateTransfer is not null))
        {
            logger.LogDebugReseedDropped(host.LocalEndpoint, host.PartitionId, coreState.NodeState, endpoint, "no state transfer is registered here");
            return;
        }

        if (pendingReseeds.ContainsKey(endpoint))
            return; // already being driven; the repeat changes nothing

        long baseline = await wal.GetLastCheckpointAsync().ConfigureAwait(false);

        PendingReseed pending = new()
        {
            BaselineCheckpoint = baseline,
            RequestedTicks = host.GetMonotonicTimestamp(),
        };
        pendingReseeds[endpoint] = pending;

        logger.LogWarnReseedReceived(host.LocalEndpoint, host.PartitionId, coreState.NodeState, endpoint, baseline);

        TryProposeReseedCheckpoint(pending);
    }

    private void TryProposeReseedCheckpoint(PendingReseed pending)
    {
        (RaftOperationStatus status, _) = replicator.ReplicateCheckpoint();
        pending.CheckpointProposed = status == RaftOperationStatus.Pending;
    }

    private async Task DriveReseedsAsync(long nowTicks)
    {
        long lastCheckpoint = await wal.GetLastCheckpointAsync().ConfigureAwait(false);
        TimeSpan bound = host.Configuration.ReseedRequestTimeout;

        List<string>? done = null;

        foreach ((string endpoint, PendingReseed pending) in pendingReseeds)
        {
            if (lastCheckpoint > pending.BaselineCheckpoint)
            {
                RaftNode? node = FindNode(endpoint);
                if (node is not null)
                {
                    long lastIncludedTerm = await wal.GetAnyTermAtAsync(lastCheckpoint).ConfigureAwait(false);
                    logger.LogWarnReseedTransferStarting(host.LocalEndpoint, host.PartitionId, coreState.NodeState, endpoint, lastCheckpoint);
                    snapshotSender.TrySend(node, lastCheckpoint, coreState.CurrentTerm, lastIncludedTerm,
                        SnapshotTransferTrigger.FollowerReseedRequest, "the follower asked to be re-seeded (ReseedRequest)", forced: true);
                }

                (done ??= []).Add(endpoint);
                continue;
            }

            if (MonotonicElapsed(pending.RequestedTicks, nowTicks) >= bound)
            {
                logger.LogWarnReseedExpiredOnLeader(
                    host.LocalEndpoint, host.PartitionId, coreState.NodeState, endpoint, bound,
                    pending.CheckpointProposed ? "the proposed checkpoint did not commit" : "the checkpoint could not be proposed (the log stayed busy)");
                (done ??= []).Add(endpoint);
                continue;
            }

            // The checkpoint could not be proposed at the request (an active proposal or a converging
            // transfer answered "not now"), or it was and has not committed yet: propose again only in
            // the former case, once per tick.
            if (!pending.CheckpointProposed)
                TryProposeReseedCheckpoint(pending);
        }

        if (done is not null)
            foreach (string endpoint in done)
                pendingReseeds.Remove(endpoint);
    }

    private RaftNode? FindNode(string endpoint)
    {
        IReadOnlyList<RaftNode> nodes = host.Nodes;
        for (int i = 0; i < nodes.Count; i++)
            if (nodes[i].Endpoint == endpoint)
                return nodes[i];
        return null;
    }

    // ── candidacy withholding ──────────────────────────────────────────────────────────────────

    /// <summary>See <see cref="IRaft.SetCandidacyWithheld"/>. A volatile field write, read by the election paths on the executor.</summary>
    public void SetCandidacyWithheld(bool withheld)
    {
        if (coreState.CandidacyWithheld == withheld)
            return;

        coreState.CandidacyWithheld = withheld;
        logger.LogInfoCandidacyWithheldChanged(host.LocalEndpoint, host.PartitionId, coreState.NodeState, withheld ? "withheld" : "released");
    }

    public bool IsCandidacyWithheld => coreState.CandidacyWithheld;

    /// <summary>
    /// Adopts <paramref name="leaderEndpoint"/> as this partition's leader for
    /// <paramref name="leaderTerm"/> and takes the durable step-down that goes with it. Shared by
    /// both leader RPCs that can identify a term's leader — AppendEntries and InstallSnapshot.
    /// <para>Kept in the core rather than moved into <see cref="SnapshotInstaller"/>: the
    /// transition spans election bookkeeping, proposal waiters and replication progress, so it
    /// belongs where those collaborators are composed. The installer drives it through a
    /// delegate.</para>
    /// </summary>
    private async Task AdoptLeaderAsync(string leaderEndpoint, long leaderTerm)
    {
        logger.LogInfoLeaderIsNow(host.LocalEndpoint, host.PartitionId, coreState.NodeState, leaderEndpoint, leaderTerm);

        coreState.NodeState = RaftNodeState.Follower;
        host.Leader = leaderEndpoint;
        coreState.CurrentTerm = leaderTerm;
        // Both leader RPCs count as leader contact (the AppendLogs path also stamps it on every later
        // accepted append); it releases the recent-vote cooldown in favour of the election timer.
        coreState.LastLeaderContactTicks = host.GetMonotonicTimestamp();
        tracker.ClearAll();
        coreState.ResetLocalCommittedIndexOnDemotion();
        FailAllActiveProposalWaiters();
        election.RecordExpectedLeader(leaderTerm, leaderEndpoint);
        election.ResetPreVoteRound();

        await host.InvokeLeaderChanged(host.PartitionId, leaderEndpoint);

        // A rejected write is tolerated: the leader's term is adopted in memory, and the recorded vote
        // for the leader is a convenience (it stops this node voting for a rival in the same term after
        // a restart) rather than a Raft safety requirement — this node cast no vote in the election.
        // Queued rather than awaited: the adoption is complete in memory above, and a node whose disk is
        // stalled must still learn its successor now, not when the disk answers.
        if (!await PersistHardStateNonBlockingAsync(leaderTerm, leaderEndpoint).ConfigureAwait(false))
        {
            logger.LogWarnHardStateNotPersisted(
                host.LocalEndpoint, host.PartitionId, coreState.NodeState, leaderTerm, leaderEndpoint,
                "leader adoption", "The term and leader are adopted in memory only.");
        }
    }

    /// <summary>
    /// Persists <c>(currentTerm, votedFor)</c> without holding the executor on the storage engine: queued
    /// on the WAL scheduler when the facade supports it (the completion logs a rejection), awaited inline
    /// otherwise (test stubs). Returns false only when the write could not even be queued — a full WAL
    /// queue — which callers treat exactly like a rejected synchronous write.
    /// </summary>
    private async ValueTask<bool> PersistHardStateNonBlockingAsync(long term, string? votedFor)
    {
        try
        {
            if (wal.TryEnqueueHardState(term, votedFor) is not null)
                return true;
        }
        catch (WAL.IO.BackpressureExceededException)
        {
            return false;
        }

        return await wal.PersistHardStateAsync(term, votedFor).ConfigureAwait(false);
    }

    /// <summary>
    /// Advances the full replication progress for <paramref name="endpoint"/> (commit frontier,
    /// <c>matchIndex</c>, <c>nextIndex</c>, log-start) after the background snapshot task confirmed
    /// successful installation — see
    /// <see cref="Consensus.ReplicationTracker.AdvanceProgressFromSnapshotInstall"/> for why the
    /// send cursors must advance here and not wait for an ack (a peer that reports no frontier in
    /// its acks, and a stale <c>nextIndex</c> below the compaction floor, loop the
    /// rescue forever). Called on the executor thread via the <c>postToExecutor</c> callback;
    /// delegates ownership update to <see cref="snapshotSender"/>.
    /// </summary>
    public void CompleteSnapshotInstalled(string endpoint, long snapshotIndex)
    {
        // A seeded follower is above the anchor that could not be served, so any open refusal
        // episode for it is over — this is the resolution the fallback exists to produce, and it
        // must be as observable as the refusal was.
        backfillTracker.Clear(endpoint, "the follower was seeded by snapshot install");
        snapshotSender.CompleteSnapshotInstalled(endpoint, snapshotIndex);
    }

    /// <summary>
    /// Leader-side snapshot-transfer status per follower — see <see cref="IRaft.GetSnapshotStatuses"/>.
    /// Reads thread-safe sender state directly; safe to call off the executor thread.
    /// </summary>
    public IReadOnlyList<RaftSnapshotStatus> GetSnapshotStatuses() => snapshotSender.GetStatuses();

    /// <summary>
    /// Leader-side non-contiguous-backfill status per follower — see
    /// <see cref="IRaft.GetBackfillStatuses"/>. Safe to call off the executor thread; the tracker
    /// keeps the episode map concurrent for exactly this query.
    /// </summary>
    public IReadOnlyList<RaftBackfillStatus> GetBackfillStatuses() => backfillTracker.GetStatuses();
    /// <summary>
    /// Read-index leadership confirmation (Raft dissertation §6.4) — see
    /// <see cref="ReadIndexCoordinator.ConfirmLeadershipAsync"/>.
    /// </summary>
    public Task ConfirmLeadershipAsync(ulong? replyCorrelationId) => readIndex.ConfirmLeadershipAsync(replyCorrelationId);

    /// <summary>
    /// Non-leader half of <c>IRaft.ConfirmLocalApplicationAsync</c> — see
    /// <see cref="ReadIndexCoordinator.WaitLocalApplication"/>.
    /// </summary>
    public void WaitLocalApplication(long requiredIndex, ulong? replyCorrelationId) =>
        readIndex.WaitLocalApplication(requiredIndex, replyCorrelationId);
    /// <summary>
    /// Grants or denies a vote (Raft §5.2/§5.4.1, pre-vote §9.6) — see
    /// <see cref="ElectionCoordinator.VoteAsync"/>.
    /// </summary>
    public Task VoteAsync(RaftNode node, long voteTerm, long remoteMaxLogId, HLCTimestamp timestamp, bool preVote = false, long remoteLastLogTerm = 0, bool noticeOnly = false) =>
        election.VoteAsync(node, voteTerm, remoteMaxLogId, timestamp, preVote, remoteLastLogTerm, noticeOnly);

    /// <summary>
    /// Tallies a received (pre-)vote grant — see <see cref="ElectionCoordinator.ReceivedVoteAsync"/>.
    /// </summary>
    public Task ReceivedVoteAsync(string endpoint, long voteTerm, long remoteMaxLogId, bool preVote = false, long remoteLastLogTerm = 0) =>
        election.ReceivedVoteAsync(endpoint, voteTerm, remoteMaxLogId, preVote, remoteLastLogTerm);
    /// <summary>
    /// Records a peer's identity and log position from its handshake — see
    /// <see cref="HeartbeatDriver.ReceiveHandshake"/>.
    /// </summary>
    public void ReceiveHandshake(int remoteNodeId, string endpoint, long remoteMaxLogId) =>
        heartbeats.ReceiveHandshake(remoteNodeId, endpoint, remoteMaxLogId);
    /// <summary>
    /// Age of this partition's oldest unanswered WAL write, for the snapshot receiver's stall
    /// refusal (see <see cref="SnapshotReceiver"/>). Reads a scheduler counter; safe off the executor.
    /// </summary>
    internal double GetOldestPendingWriteAgeMs() => wal.GetOldestPendingWriteAgeMs();

    /// <summary>
    /// Handles one follower's AppendEntries acknowledgement — see
    /// <see cref="ReplicationAckProcessor.CompleteAppendLogsAsync"/>.
    /// </summary>
    public async ValueTask CompleteAppendLogsAsync(string endpoint, HLCTimestamp timestamp, RaftOperationStatus status, long committedIndex, long responseTerm = -1, long durableIndex = -1, long walStallMs = 0, long presentIndex = -1, long presentTerm = -1, long seedIndex = 0)
    {
        await ackProcessor.CompleteAppendLogsAsync(endpoint, timestamp, status, committedIndex, responseTerm, durableIndex, walStallMs, presentIndex, presentTerm, seedIndex).ConfigureAwait(false);

        // The ack that levels the transfer target with the last index is the moment to hand over:
        // waiting for the next tick would add up to a heartbeat interval to every transfer under load.
        // The demotion does not run inside this ack, though: this same operation may have just
        // released client waiters on the quorum-durable fast path and enqueued their commit writes,
        // and a step-down in the middle of that is a moment a load-test divergence pointed at. Post the
        // handover as its own control operation (a same-target TransferLeadership request, which
        // re-runs the level check and hands over) so it runs after this ack has fully completed.
        // Costs one executor hop. Without an executor (bare state-machine tests) it runs inline.
        if (coreState.PendingTransferTarget is not null
            && coreState.PendingTransferTarget == endpoint
            && !pendingTransferNudgePosted
            && await IsPendingTransferTargetLevelAsync().ConfigureAwait(false))
        {
            if (postToExecutor is Action<RaftRequest> post)
            {
                pendingTransferNudgePosted = true;
                post(new RaftRequest(RaftRequestType.TransferLeadership, endpoint: endpoint));
            }
            else
                await TryCompletePendingTransferAsync().ConfigureAwait(false);
        }
    }
    /// <summary>Proposes a batch of log entries — see <see cref="LogReplicator.ReplicateLogsAsync"/>.</summary>
    public Task ReplicateLogsAsync(List<RaftLog>? logs, bool autoCommit, ulong? replyCorrelationId) =>
        replicator.ReplicateLogsAsync(logs, autoCommit, replyCorrelationId);

    /// <summary>
    /// Proposes a batch of log entries under a term fence — see
    /// <see cref="LogReplicator.ReplicateLogs(List{RaftLog}?, bool, long, ulong?)"/>.
    /// </summary>
    public Task ReplicateLogsAsync(List<RaftLog>? logs, bool autoCommit, long expectedTerm, ulong? replyCorrelationId) =>
        replicator.ReplicateLogsAsync(logs, autoCommit, expectedTerm, replyCorrelationId);

    /// <summary>Proposes a batch of log entries — see <see cref="LogReplicator.ReplicateLogs"/>.</summary>
    public (RaftOperationStatus, HLCTimestamp ticketId) ReplicateLogs(List<RaftLog>? logs, bool autoCommit, ulong? replyCorrelationId = null) =>
        replicator.ReplicateLogs(logs, autoCommit, replyCorrelationId);

    /// <summary>Proposes several batches in one pass — see <see cref="LogReplicator.ReplicateLogsBatchAsync"/>.</summary>
    public Task ReplicateLogsBatchAsync(
        IReadOnlyList<(List<RaftLog>? Logs, bool AutoCommit, long ExpectedTerm, ulong? ReplyCorrelationId)> messages,
        Action<ulong?, Exception>? onMessageFailed = null) =>
        replicator.ReplicateLogsBatchAsync(messages, onMessageFailed);

    /// <summary>Proposes a checkpoint marker — see <see cref="LogReplicator.ReplicateCheckpointAsync"/>.</summary>
    public Task ReplicateCheckpointAsync(ulong? replyCorrelationId) => replicator.ReplicateCheckpointAsync(replyCorrelationId);

    /// <summary>Commits a proposed ticket — see <see cref="LogReplicator.CommitLogsAsync"/>.</summary>
    public Task CommitLogsAsync(HLCTimestamp ticketId, ulong? replyCorrelationId) =>
        replicator.CommitLogsAsync(ticketId, replyCorrelationId);

    /// <summary>Rolls back a proposed ticket — see <see cref="LogReplicator.RollbackLogsAsync"/>.</summary>
    public Task RollbackLogsAsync(HLCTimestamp ticketId, ulong? replyCorrelationId) =>
        replicator.RollbackLogsAsync(ticketId, replyCorrelationId);
    /// <summary>
    /// Routes a durable WAL completion back to the operation that enqueued it — see
    /// <see cref="WalCompletionRouter.CompleteWalOperationAsync"/>.
    /// </summary>
    public Task CompleteWalOperationAsync(RaftWalCompletion? completion) =>
        walCompletions.CompleteWalOperationAsync(completion);
}
