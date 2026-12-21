using System.Diagnostics.CodeAnalysis;
using Kommander.Data;
using Kommander.Diagnostics;
using Kommander.Scheduling;
using Kommander.Time;
using Microsoft.Extensions.Logging;

namespace Kommander.Consensus;

/// <summary>
/// The leader's in-flight proposal ledger: every proposal awaiting quorum, the client tickets that
/// resolve against them, and the pending-WAL-operation metadata that links a WAL completion back to
/// the operation that enqueued it.
///
/// <para><b>Why the two live together.</b> A proposal's lifetime is bounded by its WAL operations:
/// the ticket is released when the propose quorum is durable, and the pending-operation record is
/// what carries the reply correlation from enqueue to completion. Splitting them would put the two
/// halves of one lifetime in different types with no owner for the invariant that both are cleared
/// on the same transition.</para>
///
/// <para><b>Allocation.</b> Both scratch lists and the pending-operation pool are deliberate
/// hot-path allocation guards — the retry sweep and the settled-proposal drain run per heartbeat,
/// and pending records are rented on the highest-frequency path a leader has. They are fields
/// rather than locals for that reason; keep them here rather than reintroducing per-call
/// allocations at the type boundary. A benchmark chose pooling over a struct value type, which
/// regressed by enlarging every dictionary entry (see <see cref="RaftPendingWalOperation"/>).</para>
///
/// <para><b>Concurrency.</b> Touched only on the partition executor thread; holds no locks by
/// design. The one exception is the reply-hold test hook (<see cref="ProposalReplyHoldRegistry"/>),
/// which is installed from a caller's thread and read on the turn — see the field for why it is
/// safe and why it is a field rather than a delegate.</para>
/// </summary>
internal sealed class ProposalRegistry
{
    private const int MaxPendingWalOpPool = 256;

    private readonly IRaftPartitionHost host;
    private readonly RaftPartitionCoreState coreState;
    private readonly ILogger<IRaft> logger;

    /// <summary>
    /// Re-sends one proposal's entries to a peer that has not acked. Injected because the send path
    /// is the replication concern, not the ledger's: the registry decides <em>which</em> proposals
    /// are stale and <em>who</em> still owes an ack, and hands the sending to the caller.
    /// </summary>
    private readonly Action<RaftNode, HLCTimestamp, List<RaftLog>> appendLogToNode;

    private readonly Dictionary<HLCTimestamp, RaftProposalQuorum> activeProposals = [];

    private readonly Dictionary<long, RaftPendingWalOperation> pendingWalOperations = [];

    // Per-instance pool for the pending-WAL-op metadata objects. Rented on insert, returned once the
    // completion has drained the entry. Safe without synchronization because the state machine runs
    // single-threaded on its partition executor; bounded so a burst of in-flight ops cannot retain an
    // unbounded number of pooled objects.
    private readonly Stack<RaftPendingWalOperation> pendingWalOpPool = new();

    /// <summary>
    /// Scratch buffer for <see cref="RetryUnresolved"/>: the not-yet-acked voter endpoints of one
    /// proposal. Executor thread only, cleared before each use.
    /// </summary>
    private readonly List<string> proposalResendScratch = [];

    /// <summary>
    /// Every registered ticket in registration order, with the monotonic tick its age is measured
    /// from, so <see cref="PruneSettled"/> visits only the proposals old enough to go. Settled
    /// proposals are kept for <see cref="SettledRetention"/>, which at a few thousand proposals a
    /// second is tens of thousands of entries. The previous full scan ran on every proposal once more
    /// than five were active and was almost all of the serial <c>leader.propose</c> stage: 0.257 ms
    /// per proposal before, 0.002 ms after, and the serial one-entry round went from 0.42 to 0.16 ms
    /// in Kommander.Benchmark. Entries whose ticket was dropped by another path are skipped when
    /// they reach the head.
    /// </summary>
    private readonly Queue<(long Ticks, HLCTimestamp Ticket)> registrationOrder = new();

    /// <summary>
    /// The tickets that may still be short of quorum: every registration is appended, and
    /// <see cref="CompactUnresolved"/> drops the ones that reached quorum or left the registry. The
    /// unresolved scans (<see cref="HasUnresolvedProposal"/>, <see cref="CollectUnresolved"/>, and
    /// <see cref="RetryUnresolved"/> on every heartbeat) walk this instead of the whole registry,
    /// which also holds every settled proposal of the last <see cref="SettledRetention"/>.
    /// </summary>
    private readonly List<HLCTimestamp> possiblyUnresolved = [];

    /// <summary>How long a settled proposal stays answerable by ticket after it was registered.</summary>
    private static readonly TimeSpan SettledRetention = TimeSpan.FromSeconds(30);

    /// <summary>
    /// The installed reply-hold test hook, or <see langword="null"/> in every ordinary run.
    /// <para><b>The one field here that is not executor-thread-only.</b> A registration arrives
    /// from the caller's thread (<c>IRaft.HoldCommittedProposalRepliesForTesting</c>) and is read
    /// on the executor turn, so every access goes through <see cref="Volatile"/> or
    /// <see cref="Interlocked"/>; the object behind it is itself thread-safe. With no hook installed
    /// the completion paths cost exactly one null check on this field — no
    /// allocation, no timestamp read — which is why the hook lives behind a field rather than
    /// behind a delegate the sites always invoke.</para>
    /// </summary>
    private ProposalReplyHoldRegistry? replyHolds;

    public ProposalRegistry(
        IRaftPartitionHost host,
        RaftPartitionCoreState coreState,
        ILogger<IRaft> logger,
        Action<RaftNode, HLCTimestamp, List<RaftLog>> appendLogToNode)
    {
        this.host = host;
        this.coreState = coreState;
        this.logger = logger;
        this.appendLogToNode = appendLogToNode;
    }

    // ── active proposals ──────────────────────────────────────────────────────────────────────

    /// <summary>
    /// Installs (or clears, with <see langword="null"/>) the reply-hold hook for this partition.
    /// A second installation replaces the first and releases everything the first was holding, so
    /// no caller is ever stranded by a re-registration.
    /// </summary>
    public void SetReplyHoldsForTesting(ProposalReplyHoldRegistry? registry)
    {
        ProposalReplyHoldRegistry? previous = Interlocked.Exchange(ref replyHolds, registry);
        if (previous is not null && !ReferenceEquals(previous, registry))
            previous.ReplaceWith();
    }

    /// <summary>
    /// Clears the hook only if <paramref name="registry"/> is still the installed one. Used by a
    /// registration's own disposal so a stale handle cannot detach a newer registration.
    /// </summary>
    public void ClearReplyHoldsForTesting(ProposalReplyHoldRegistry registry) =>
        Interlocked.CompareExchange(ref replyHolds, null, registry);

    /// <summary>
    /// Releases a proposal's caller with the committed outcome, giving the reply-hold test hook the
    /// chance to intercept it first. <paramref name="site"/> records which of the three success
    /// paths produced the completion; it is reported to the hook and otherwise unused.
    /// <para>With no hook installed this is <see cref="RaftProposalQuorum.CompleteWaiter"/> behind
    /// one null check.</para>
    /// </summary>
    public void CompleteWaiterOnSuccess(RaftProposalQuorum proposal, long commitIndex, ProposalReplySite site)
    {
        ProposalReplyHoldRegistry? holds = Volatile.Read(ref replyHolds);
        if (holds is not null && holds.TryHoldSuccess(proposal, commitIndex, site))
            return;

        // Round stages (off by default): marked before the waiter completes, because the caller's
        // continuation may run at once on another thread and look for this stamp. Only the first
        // release marks: the fast path releases on quorum and the commit completion calls here
        // again, and a second mark would sit in the side table with no caller left to take it.
        if (RoundStageInstrumentation.IsActive && proposal.WaiterSource is { Task.IsCompleted: false })
            RoundStageInstrumentation.MarkReleased(host.PartitionId, proposal.StartTimestamp);

        proposal.CompleteWaiter(RaftProposalTicketState.Committed, commitIndex);
    }

    /// <summary>
    /// Fails a proposal's caller. Failures are never held: a held success for the same ticket is
    /// discarded first, so a proposal is never simultaneously held-as-committed and failed, and the
    /// failure is what the caller sees.
    /// </summary>
    public void FailWaiter(RaftProposalQuorum proposal, RaftProposalTicketState state, long commitIndex)
    {
        Volatile.Read(ref replyHolds)?.DiscardOnFailure(proposal.StartTimestamp);
        proposal.CompleteWaiter(state, commitIndex);
    }

    public int ActiveCount => activeProposals.Count;

    public bool TryAdd(HLCTimestamp ticket, RaftProposalQuorum proposal)
    {
        if (!activeProposals.TryAdd(ticket, proposal))
            return false;

        registrationOrder.Enqueue((proposal.StartTicks, ticket));
        possiblyUnresolved.Add(ticket);
        return true;
    }

    /// <summary>
    /// Drops from <see cref="possiblyUnresolved"/> every ticket that reached quorum or is no longer
    /// registered, keeping registration order. What remains is exactly the unresolved proposals.
    /// </summary>
    private void CompactUnresolved()
    {
        int kept = 0;
        for (int i = 0; i < possiblyUnresolved.Count; i++)
        {
            HLCTimestamp ticket = possiblyUnresolved[i];
            if (activeProposals.TryGetValue(ticket, out RaftProposalQuorum? proposal) && !proposal.HasQuorum())
                possiblyUnresolved[kept++] = ticket;
        }

        possiblyUnresolved.RemoveRange(kept, possiblyUnresolved.Count - kept);
    }

    public bool TryGet(HLCTimestamp ticket, [MaybeNullWhen(false)] out RaftProposalQuorum proposal) => activeProposals.TryGetValue(ticket, out proposal);

    /// <summary>
    /// Drops <paramref name="proposal"/> if it is the one registered under <paramref name="ticket"/>.
    /// Its entry in the registration order is skipped when it reaches the head.
    /// </summary>
    public bool TryRemove(HLCTimestamp ticket, RaftProposalQuorum proposal)
    {
        if (!activeProposals.TryGetValue(ticket, out RaftProposalQuorum? registered) || !ReferenceEquals(registered, proposal))
            return false;

        activeProposals.Remove(ticket);
        return true;
    }

    /// <summary>
    /// Whether any proposal is still short of quorum. Gates the checkpoint path, which must not
    /// interleave with an unresolved proposal, and the leader's quiesce decision: an unresolved
    /// proposal is retried from the heartbeat, which a quiesced leader no longer sends. This is
    /// deliberately not <see cref="ActiveCount"/>: a settled proposal stays registered for
    /// <see cref="SettledRetention"/> so its ticket remains answerable, and a gate on the count
    /// kept every written range non-quiesced for that whole window.
    /// </summary>
    public bool HasUnresolvedProposal()
    {
        CompactUnresolved();
        return possiblyUnresolved.Count > 0;
    }

    /// <summary>
    /// Appends every proposal that is short of quorum to <paramref name="into"/>, with its ticket, in
    /// registration order. The caller gets a copy because completing a proposal can change the
    /// registry: a commit that steps the leader down clears it.
    /// </summary>
    public void CollectUnresolved(List<(HLCTimestamp Ticket, RaftProposalQuorum Proposal)> into)
    {
        CompactUnresolved();

        foreach (HLCTimestamp ticket in possiblyUnresolved)
            into.Add((ticket, activeProposals[ticket]));
    }

    /// <summary>
    /// Completes the event-driven waiters for all active proposals with a failure result so that
    /// any caller awaiting them via <c>WaitForQuorum</c> is unblocked immediately when leadership is
    /// lost, then drops them.
    /// <para>The two steps are one method because doing them in the wrong order silently strands
    /// every awaiting caller: the proposal objects must still be reachable when their waiters are
    /// completed. This was previously two adjacent statements repeated at ten call sites.</para>
    /// </summary>
    public void FailAllWaitersAndClear()
    {
        foreach (RaftProposalQuorum proposal in activeProposals.Values)
            FailWaiter(proposal, RaftProposalTicketState.NotFound, -1);

        activeProposals.Clear();
        registrationOrder.Clear();
        possiblyUnresolved.Clear();
    }

    /// <summary>
    /// Drops all active proposals <b>without</b> completing their waiters. Only for the paths that
    /// historically did exactly this; prefer <see cref="FailAllWaitersAndClear"/>.
    /// </summary>
    public void ClearWithoutFailingWaiters()
    {
        activeProposals.Clear();
        registrationOrder.Clear();
        possiblyUnresolved.Clear();
    }

    /// <summary>
    /// Returns the event-driven completion task for an active proposal so that callers can
    /// await it directly instead of polling <see cref="CheckTicketCompletion"/>.
    /// Returns <c>null</c> when the proposal is not found (already cleaned up or never registered),
    /// in which case the caller should fall back to a single <see cref="CheckTicketCompletion"/> poll.
    /// </summary>
    public Task<(RaftProposalTicketState, long)>? GetTicketWaiterTask(HLCTimestamp timestamp)
    {
        if (!activeProposals.TryGetValue(timestamp, out RaftProposalQuorum? proposal))
            return null;
        return proposal.GetWaiterTask();
    }

    /// <summary>
    /// Checks whether a proposal has been completed/committed or not.
    /// </summary>
    public (RaftProposalTicketState state, long commitIndex) CheckTicketCompletion(HLCTimestamp timestamp)
    {
        if (!activeProposals.TryGetValue(timestamp, out RaftProposalQuorum? proposal))
            return (RaftProposalTicketState.NotFound, -1);

        if (proposal is { AutoCommit: false, State: RaftProposalState.Completed } or { AutoCommit: true, State: RaftProposalState.Committed } or { AutoCommit: false, State: RaftProposalState.Committed })
            return (RaftProposalTicketState.Committed, proposal.LastLogIndex);

        return (RaftProposalTicketState.Proposed, -1);
    }

    /// <summary>
    /// Whether <paramref name="proposal"/> takes the single-fsync fast path
    /// (<see cref="RaftConfiguration.WalSingleFsyncCommit"/> and <c>autoCommit</c>): its ticket is
    /// released when the propose quorum is durable.
    /// </summary>
    public bool ReleasesTicketAtQuorum(RaftProposalQuorum proposal) =>
        host.Configuration.WalSingleFsyncCommit && proposal.AutoCommit;

    /// <summary>
    /// Whether the commit of <paramref name="proposal"/> takes effect on this leader when its propose
    /// quorum is durable, instead of when its commit marker is written: a fast-path proposal
    /// (<see cref="ReleasesTicketAtQuorum"/>) of a leader whose leadership is published.
    ///
    /// <para>While a promotion barrier is armed nothing commits at quorum. The barrier's commit is
    /// what proves the consumer projection complete and publishes leadership, and a barrier whose
    /// marker write fails reverts the promotion: that decision stays with the marker's completion.
    /// Proposals behind an armed barrier keep the same order for the same reason.</para>
    /// </summary>
    public bool CommitsAtQuorum(RaftProposalQuorum proposal) =>
        ReleasesTicketAtQuorum(proposal) && coreState.LeadershipBarrierTicket == HLCTimestamp.Zero;

    /// <summary>
    /// Single-fsync commit fast path (<see cref="RaftConfiguration.WalSingleFsyncCommit"/>).
    /// For an <c>autoCommit</c> proposal whose propose quorum is already durable, advances the
    /// leader's commit frontier and moves the proposal to <see cref="RaftProposalState.Committed"/>
    /// <b>before</b> the commit fsync is enqueued, so the client ticket is released on
    /// quorum-durable rather than on the leader's own second fsync. The per-entry <c>Committed</c>
    /// record is still written by the subsequent <c>EnqueueCommit</c>; only the acknowledgement
    /// point moves earlier.
    /// <para>
    /// Safe because propose-quorum-durable is the true Raft commit point — a quorum holds the entry
    /// on disk — so "acked ⇒ durable on a quorum" is preserved. The frontier value reused here
    /// (<see cref="RaftProposalQuorum.LastLogIndex"/>) is exactly what the commit completion would
    /// set from <c>completion.MaxLogIndex</c>, and a quorum acking this proposal implies it holds
    /// every lower-id entry too (followers append contiguously), so advancing the frontier here
    /// cannot skip an unreplicated predecessor. The commit completion still runs afterward and
    /// re-applies the same (idempotent) advance.
    /// </para>
    /// <para>No-op unless the flag is on or the proposal is not <c>autoCommit</c>; the explicit
    /// two-phase path is untouched.</para>
    /// </summary>
    public void TryReleaseTicketOnQuorumDurable(RaftProposalQuorum proposal)
    {
        if (!ReleasesTicketAtQuorum(proposal))
            return;

        // Frontier first, answer second: an off-thread leadership confirmation must never see a
        // caller that holds an acknowledgement for an entry above the frontier. The commit
        // completion keeps the same order (WalCompletionRouter.ApplyLeaderCommitAsync).
        if (proposal.LastLogIndex > coreState.LocalCommittedIndex)
            coreState.LocalCommittedIndex = proposal.LastLogIndex;

        proposal.SetState(RaftProposalState.Committed);
        // Unblock any caller awaiting event-driven completion; the commit completion will
        // also fire TrySetResult, but TrySetResult is idempotent so the duplicate is safe.
        CompleteWaiterOnSuccess(proposal, proposal.LastLogIndex, ProposalReplySite.QuorumDurableFastPath);
    }

    /// <summary>
    /// Re-sends the entries of proposals that have gone a heartbeat without reaching quorum, to the
    /// voters that still owe an ack. Bounded per round so a backlog retries across successive beats
    /// instead of flooding the transport. Proposals stay active until they resolve or leadership
    /// changes (which clears the map), so the retry naturally stops at both terminal outcomes.
    /// <para>Ages are measured on <see cref="RaftProposalQuorum.StartTicks"/> (local monotonic),
    /// never on the HLC ticket: a proposal minted while the node HLC ran ahead of wall time kept an
    /// apparent HLC age of zero for the whole skew, so a lost broadcast was silently never
    /// re-sent until wall time caught up (the HLC drift review's P1 retry finding).</para>
    /// </summary>
    public void RetryUnresolved(long nowTicks)
    {
        const int MaxProposalsPerRound = 8;

        if (activeProposals.Count == 0)
            return;

        TimeSpan minAge = host.Configuration.HeartbeatInterval;
        int retried = 0;

        CompactUnresolved();

        foreach (HLCTimestamp ticket in possiblyUnresolved)
        {
            RaftProposalQuorum proposal = activeProposals[ticket];

            if (proposal.State != RaftProposalState.Incomplete)
                continue;

            if (RaftMonotonic.Elapsed(proposal.StartTicks, nowTicks) < minAge)
                continue;

            proposalResendScratch.Clear();
            proposal.CollectPendingEndpoints(proposalResendScratch);
            if (proposalResendScratch.Count == 0)
                continue;

            foreach (string endpoint in proposalResendScratch)
            {
                RaftNode? node = RaftPeers.FindByEndpoint(host.Nodes, endpoint);
                if (node is not null)
                    appendLogToNode(node, ticket, proposal.Logs);
            }

            if (logger.IsEnabled(LogLevel.Information))
                logger.LogInformation("[{LocalEndpoint}/{PartitionId}/{State}] Retrying unresolved proposal {Ticket} ({Count} entries, first {FirstId}) to {Pending} pending voter(s)",
                    host.LocalEndpoint, host.PartitionId, coreState.NodeState, ticket, proposal.Logs.Count,
                    proposal.Logs.Count > 0 ? proposal.Logs[0].Id : -1, proposalResendScratch.Count);

            if (++retried >= MaxProposalsPerRound)
                break;
        }

        proposalResendScratch.Clear();
    }

    /// <summary>
    /// Drops settled proposals whose ticket window has passed and returns each to the pool. The
    /// entries themselves were already released at the commit or rollback completion
    /// (<see cref="RaftProposalQuorum.ReleaseEntries"/>); what the window retains is the record that
    /// answers the ticket, not the payload. The 30-second window is measured on
    /// <see cref="RaftProposalQuorum.StartTicks"/> (local monotonic) for the same reason
    /// <see cref="RetryUnresolved"/> is: an HLC age frozen by skew kept settled records for the
    /// whole skew window.
    /// </summary>
    public void PruneSettled(long nowTicks)
    {
        // Oldest first: stop at the first registration still inside the window, since everything
        // behind it is younger. An expired proposal that is still short of quorum stays registered
        // and goes back to the tail, to be looked at again one window later.
        while (registrationOrder.TryPeek(out (long Ticks, HLCTimestamp Ticket) head)
               && RaftMonotonic.Elapsed(head.Ticks, nowTicks) > SettledRetention)
        {
            registrationOrder.Dequeue();

            if (!activeProposals.TryGetValue(head.Ticket, out RaftProposalQuorum? proposal))
                continue;

            if (!proposal.HasQuorum())
            {
                registrationOrder.Enqueue((nowTicks, head.Ticket));
                continue;
            }

            activeProposals.Remove(head.Ticket);
            RaftProposalQuorumPool.Return(proposal);
        }
    }

    // ── pending WAL operations ────────────────────────────────────────────────────────────────

    /// <summary>Rents a pending-operation record from the pool, or allocates when it is empty.</summary>
    public RaftPendingWalOperation RentPending() =>
        pendingWalOpPool.Count > 0 ? pendingWalOpPool.Pop() : new();

    /// <summary>Registers a rented record against the WAL operation id that will complete it.</summary>
    public void TrackPending(long operationId, RaftPendingWalOperation pending) => pendingWalOperations[operationId] = pending;

    /// <summary>
    /// Detaches and returns the reply correlation id of every pending leader WAL operation that has a
    /// caller: a propose or a checkpoint this node accepted, and a commit or a rollback of a proposal
    /// that reached quorum, whose local write the storage engine has not yet answered. The caller can
    /// then be answered at once instead of waiting out the reply timeout.
    ///
    /// <para><b>Every one of these has an open outcome</b>, so the only truthful early answer is
    /// <see cref="RaftOperationStatus.ProposalOutcomeUnknown"/>, the answer the completion's own
    /// leader-state fence gives. The write is still queued and lands in this node's log when the
    /// engine answers; this node may win a later term and commit what it then holds (Raft §5.4.2).
    /// A pending commit or rollback is the strongest case: its proposal reached quorum, so a majority
    /// holds the entries and <i>any</i> next leader commits them. The method used to return a
    /// fanned-out flag so the caller could answer the rest <c>NodeIsNotLeader</c>; a commit marker
    /// write never carries that flag, so a stalled <c>CommitLogs</c> was refused as "nothing was
    /// committed" and its entry committed under the next term (CamusDB dropped a table its client
    /// was told still existed).</para>
    ///
    /// <para>The operations stay tracked so the completion, whenever the engine answers, is still
    /// routed through the leader-state fence; with the reply detached it answers nobody twice.
    /// Follower appends (which carry the sending leader's endpoint) are left untouched.</para>
    /// </summary>
    public List<ulong> DetachPendingLeaderReplies()
    {
        List<ulong> detached = [];

        foreach (RaftPendingWalOperation pending in pendingWalOperations.Values)
        {
            if (pending.Endpoint is not null || pending.ReplyCorrelationId is not { } correlationId)
                continue;

            pending.ReplyCorrelationId = null;
            detached.Add(correlationId);
        }

        return detached;
    }

    /// <summary>Removes and yields the record for a completed WAL operation, if it is still tracked.</summary>
    public bool TryTakePending(long operationId, [MaybeNullWhen(false)] out RaftPendingWalOperation pending) =>
        pendingWalOperations.Remove(operationId, out pending);

    /// <summary>Returns a drained record to the pool, resetting it first.</summary>
    public void ReturnPending(RaftPendingWalOperation op)
    {
        op.Reset();
        if (pendingWalOpPool.Count < MaxPendingWalOpPool)
            pendingWalOpPool.Push(op);
    }
}
