
using Kommander.Consensus;
using Kommander.Data;
using Kommander.Scheduling;
using Kommander.Time;

namespace Kommander;

/// <summary>
/// Represents a quorum for a Raft proposal, managing state and node completions
/// associated with the proposal during a distributed consensus operation.
/// </summary>
public sealed class RaftProposalQuorum
{
    /// <summary>
    /// Stores the mapping of node IDs to their completion status within the Raft proposal quorum.
    /// Each node ID represents a participant in the distributed consensus process, and its associated
    /// completion status (`true` or `false`) indicates whether the node has completed its part
    /// of the proposal.
    /// </summary>
    private readonly Dictionary<string, bool> nodes = [];

    /// <summary>
    /// Running count of nodes whose completion flag is currently <c>true</c>. Maintained
    /// incrementally by <see cref="MarkNodeCompleted"/> (incremented only on a false→true
    /// transition, so duplicate acks stay idempotent) so that <see cref="HasQuorum"/> is an
    /// O(1) comparison rather than a per-call LINQ scan of the <see cref="nodes"/> values.
    /// Reset in lockstep with <see cref="nodes"/>: cleared in <see cref="Reset"/> and
    /// <see cref="Clear"/>, left untouched by <see cref="AddExpectedNodeCompletion"/> (new
    /// nodes start incomplete), and decremented by <see cref="AlignVoters"/> for each completed
    /// node it removes.
    /// </summary>
    private int completedNodeCount;

    /// <summary>
    /// Indicates whether the Raft proposal has been successfully completed
    /// by achieving a sufficient quorum of node completions. Once set to `true`,
    /// it signifies that the distributed consensus process for the current proposal
    /// has been finalized.
    /// </summary>
    private bool completed;

    /// <summary>
    /// False while the leader's own Proposed write of this batch is not yet durable. Only a proposal
    /// fanned out before its local write completed (see <c>RaftConfiguration.FanOutBeforeLocalWrite</c>)
    /// is ever registered with it false; every other proposal is registered after its local write, so
    /// it starts and stays true.
    ///
    /// <para><see cref="HasQuorum"/> answers false until it is set, however many followers acked. A
    /// majority of followers alone is quorum-durable by Raft, but everything the leader does at
    /// quorum assumes its own copy is on disk: the commit marker, the applies read back from this
    /// WAL, and the backfill ranges read up to <c>LocalCommittedIndex</c>.</para>
    /// </summary>
    private bool localDurable = true;

    /// <summary>
    /// Event-driven completion source for the write path. Callers that await
    /// <see cref="GetWaiterTask"/> are unblocked as soon as the proposal reaches a
    /// terminal state (committed, rolled-back, or invalidated by leader loss) rather
    /// than discovering it through periodic polling.
    /// <para>
    /// Created eagerly so that the task is available before any terminal transition
    /// can fire on the executor thread. Reset in <see cref="Reset"/> when the pooled
    /// instance is reused; drained in <see cref="Clear"/> before pool return to
    /// prevent leaks.
    /// </para>
    /// </summary>
    private TaskCompletionSource<(RaftProposalTicketState, long)>? _waiter;

    /// <summary>
    /// Represents the current state of the Raft proposal quorum.
    /// The state can denote whether the proposal is incomplete, completed,
    /// committed, or rolled back, based on the progression and outcome
    /// of the distributed consensus process.
    /// </summary>
    public RaftProposalState State { get; private set; }

    /// <summary>
    /// Contains the collection of Raft logs associated with the proposal within the quorum.
    /// Each log entry represents an operation or state in the consensus process, consisting of
    /// an identifier, term, timestamp, data, and other relevant metadata.
    /// <para>Empty once <see cref="ReleaseEntries"/> ran: the leader has committed or rolled the
    /// proposal back and fanned the resolution out, and the record stays registered only so its
    /// ticket is answerable. Readers of a settled proposal must use <see cref="LastLogIndex"/>,
    /// which survives the release, and never assume the list is populated.</para>
    /// </summary>
    public List<RaftLog> Logs { get; private set; }

    /// <summary>
    /// The last entry's id, kept when <see cref="ReleaseEntries"/> drops the list so
    /// <see cref="LastLogIndex"/> still answers for the settled proposal. -1 while the entries are
    /// present (the list answers) and after <see cref="Clear"/>.
    /// </summary>
    private long settledLastLogIndex = -1;

    /// <summary>
    /// Indicates whether the logs in the current Raft proposal quorum should be automatically committed upon achieving a quorum.
    /// If set to true, the system will automatically commit the logs, bypassing any additional manual steps. This property
    /// helps streamline the log commitment process in scenarios where automatic completion is preferred.
    /// </summary>
    public bool AutoCommit { get; private set; }

    /// <summary>
    /// Indicates the hybrid logical clock (HLC) timestamp that represents the starting point
    /// of the Raft proposal quorum operation. This timestamp is used to measure the elapsed
    /// time of the quorum process and track proposal-related timing for consistency and diagnostics.
    /// </summary>
    public HLCTimestamp StartTimestamp { get; private set; }

    /// <summary>
    /// Local monotonic tick at which this proposal was registered, or 0 when the creator supplied
    /// none. Retry and cleanup ages are measured against this tick, never against
    /// <see cref="StartTimestamp"/>: the node HLC can run ahead of wall time after absorbing a
    /// skewed peer's timestamp or a corrected forward clock step, and an HLC age then freezes at
    /// zero for the whole skew — silently skipping lost-proposal retries and retaining settled
    /// payloads. <see cref="StartTimestamp"/> stays the proposal's identity and causal order.
    /// An unset (0) tick reads as "infinitely old", so such a proposal is always retry-eligible.
    /// </summary>
    public long StartTicks { get; private set; }

    /// <summary>
    /// Retrieves the index of the last log entry within the proposal quorum.
    /// This index serves as a reference to the most recently added log entry
    /// maintained in the quorum, typically reflecting progress in the log replication process
    /// during distributed consensus. Answers from the retained index once the entries were
    /// released (<see cref="ReleaseEntries"/>); -1 for a proposal with no entries.
    /// </summary>
    public long LastLogIndex => Logs.Count > 0 ? Logs[^1].Id : settledLastLogIndex;

    /// <summary>True once <see cref="ReleaseEntries"/> dropped the entry list.</summary>
    internal bool EntriesReleased => settledLastLogIndex >= 0;

    /// <summary>
    /// Drops this proposal's reference to its entries once nothing on the leader will read them again:
    /// the commit (or rollback) marker is written, or queued for writing with its own reference to
    /// them, the resolution is broadcast, and the local applies ran or were deferred from a copy. The record stays registered for its ticket window with only
    /// <see cref="LastLogIndex"/> retained, so the window no longer pins every settled payload.
    /// <para>The list is <b>dropped, never emptied</b>, for the reason <see cref="Clear"/> gives: the
    /// WAL write and the transport sends still queued for a slow peer share it.</para>
    /// </summary>
    public void ReleaseEntries()
    {
        if (Logs.Count == 0)
            return;

        settledLastLogIndex = Logs[^1].Id;
        Logs = [];
    }

    /// <summary>
    /// Stopwatch stamp taken when the leader finished the fan-out of this proposal, or 0 when the
    /// round stages (<see cref="Kommander.Diagnostics.RoundStageInstrumentation"/>) are off. The ack
    /// that makes the quorum subtracts it to time the follower round trip. Diagnostic only; reset
    /// with the pooled instance.
    /// </summary>
    internal long FanoutStageTicks { get; set; }

    /// <summary>
    /// Represents a quorum for a Raft proposal. The quorum is responsible for managing
    /// proposal-specific details such as the logs associated with the proposal,
    /// whether the proposal is set to auto-commit, and its initial timestamp.
    /// </summary>
    public RaftProposalQuorum(List<RaftLog> logs, bool autoCommit, HLCTimestamp startTimestamp, long startTicks = 0)
    {
        State = RaftProposalState.Incomplete;
        _waiter = new(TaskCreationOptions.RunContinuationsAsynchronously);

        Logs = logs;
        AutoCommit = autoCommit;
        StartTimestamp = startTimestamp;
        StartTicks = startTicks;
    }

    /// <summary>
    /// Returns the task that completes when the proposal reaches a terminal state.
    /// The result is <see cref="RaftProposalTicketState.Committed"/> and the commit index
    /// on success, or <see cref="RaftProposalTicketState.NotFound"/> and -1 on failure
    /// (rollback, leader loss, or timeout cleanup).
    /// </summary>
    public Task<(RaftProposalTicketState, long)> GetWaiterTask() => _waiter!.Task;

    /// <summary>
    /// The completion source behind <see cref="GetWaiterTask"/>, or <see langword="null"/> once the
    /// instance has been drained for pool return.
    /// <para>Exposed for the reply-hold test hook only. A hold outlives the completion it
    /// intercepts, and these instances are pooled, so the hook must capture <em>this</em> source
    /// rather than the proposal: by the time the hold resolves, the pooled instance may already
    /// describe a different ticket, and completing its waiter would answer the wrong caller.
    /// Completing a source the pool has since drained is a harmless no-op.</para>
    /// </summary>
    internal TaskCompletionSource<(RaftProposalTicketState, long)>? WaiterSource => _waiter;

    /// <summary>
    /// Completes the event-driven waiter with the given terminal result. Called from
    /// state-machine terminal transitions (<c>Committed</c>, <c>RolledBack</c>, leader loss).
    /// Safe to call multiple times — <see cref="TaskCompletionSource{T}.TrySetResult"/> is idempotent.
    /// </summary>
    public void CompleteWaiter(RaftProposalTicketState state, long commitIndex)
        => _waiter?.TrySetResult((state, commitIndex));

    /// <summary>
    /// Adds a node to the expected completions for the quorum. This method sets up the node's
    /// state to indicate that it has not yet completed the proposal, ensuring it participates
    /// in the quorum.
    /// </summary>
    /// <param name="nodeId">The unique identifier of the node to be added to the expected completions.</param>
    public void AddExpectedNodeCompletion(string nodeId)
    {
        nodes.Add(nodeId, false);
    }

    /// <summary>
    /// Marks the specified node as having completed its participation in the proposal.
    /// Silently ignores nodes that were not registered via <see cref="AddExpectedNodeCompletion"/>
    /// (e.g. learner acks — learners receive log entries but are excluded from quorum).
    /// </summary>
    /// <param name="nodeId">The unique identifier of the node to be marked as completed.</param>
    public void MarkNodeCompleted(string nodeId)
    {
        // Single hash lookup via CollectionsMarshal: the ref lets us read the current flag and
        // flip it in place. Increment the running count only on a false→true transition so that
        // duplicate follower acks (the same node acking twice) remain idempotent.
        ref bool flag = ref global::System.Runtime.InteropServices.CollectionsMarshal.GetValueRefOrNullRef(nodes, nodeId);
        if (!global::System.Runtime.CompilerServices.Unsafe.IsNullRef(ref flag) && !flag)
        {
            flag = true;
            completedNodeCount++;
        }
    }

    /// <summary>
    /// Aligns the expected voters of a proposal that is short of quorum with the current voters of
    /// the partition. The registration records the voters of that moment. When voters leave later,
    /// the old majority can be out of reach for the rest of the term: the voters that left receive
    /// no retry and send no ack.
    ///
    /// <para>An endpoint that is no longer a voter leaves together with its ack, because its copy
    /// does not count toward a majority of the current voters. A new voter is added as not
    /// completed, and the leader's retry sends the entries to it. The acks of the voters that stay
    /// are kept. The local endpoint always stays, as at registration.</para>
    ///
    /// <para>Only <see cref="IRaftPartitionHost.IsVoter"/> decides a removal. An endpoint that is
    /// absent from <see cref="IRaftPartitionHost.Nodes"/> while it is still a voter must stay
    /// expected; its removal would shrink the majority below that of the committed voters.</para>
    ///
    /// <para>The caller must check <see cref="HasQuorum"/> and complete the proposal in the same
    /// executor turn. <see cref="ProposalRegistry"/> stops tracking a proposal as unresolved when
    /// its quorum holds, so a proposal that is aligned and left there never commits.</para>
    /// </summary>
    /// <param name="host">The partition host that names the current peers and voters.</param>
    /// <param name="removed">The endpoints removed, or null when there are none.</param>
    /// <param name="added">The endpoints added, or null when there are none.</param>
    /// <returns>True when the expected voters changed. A call that changes nothing allocates nothing.</returns>
    internal bool AlignVoters(IRaftPartitionHost host, out List<string>? removed, out List<string>? added)
    {
        removed = null;
        added = null;

        if (completed || State != RaftProposalState.Incomplete)
            return false;

        // Dictionary permits Remove during its own enumeration.
        foreach (KeyValuePair<string, bool> pair in nodes)
        {
            if (pair.Key == host.LocalEndpoint || host.IsVoter(pair.Key))
                continue;

            nodes.Remove(pair.Key);
            if (pair.Value)
                completedNodeCount--;

            (removed ??= []).Add(pair.Key);
        }

        foreach (RaftNode node in RaftPeers.Each(host.Nodes))
        {
            if (host.IsVoter(node.Endpoint) && nodes.TryAdd(node.Endpoint, false))
                (added ??= []).Add(node.Endpoint);
        }

        return removed is not null || added is not null;
    }

    /// <summary>
    /// Returns the endpoints (registered voters) that have acknowledged this proposal. Excludes the local
    /// leader (which is not registered via <see cref="AddExpectedNodeCompletion"/>) and any learner (never
    /// registered). Used only for out-of-band commit-acknowledgement observation.
    /// </summary>
    public List<string> CompletedEndpoints()
    {
        List<string> result = [];
        foreach (KeyValuePair<string, bool> pair in nodes)
            if (pair.Value)
                result.Add(pair.Key);
        return result;
    }

    /// <summary>
    /// Appends to <paramref name="into"/> every registered participant that has NOT yet
    /// acknowledged this proposal — the targets of the leader's replication retry. The local
    /// leader registers itself pre-completed, so it never appears. A shared scratch list is
    /// filled instead of allocating: the retry runs on the heartbeat tick.
    /// </summary>
    public void CollectPendingEndpoints(List<string> into)
    {
        foreach (KeyValuePair<string, bool> pair in nodes)
        {
            if (!pair.Value)
                into.Add(pair.Key);
        }
    }

    /// <summary>
    /// Sets the state of the Raft proposal within the quorum. This method updates the state
    /// of the current proposal to reflect its progress or final outcome in the Raft consensus process.
    /// </summary>
    /// <param name="state">The new state to apply to the Raft proposal. This state indicates the
    /// current or final status of the proposal, such as Incomplete, Completed, Committed, or RolledBack.</param>
    /// <summary>True once the leader's own copy of the batch is durable. See <see cref="localDurable"/>.</summary>
    internal bool LocalDurable => localDurable;

    /// <summary>
    /// Registers a proposal whose followers are sent the batch before the leader's own write is
    /// durable: the local endpoint is expected but not completed, and <see cref="HasQuorum"/> stays
    /// false until <see cref="MarkLocalDurable"/>.
    /// </summary>
    internal void ExpectLocalDurability(string localEndpoint)
    {
        localDurable = false;
        AddExpectedNodeCompletion(localEndpoint);
    }

    /// <summary>The leader's own write of the batch is durable: count its vote and lift the gate.</summary>
    internal void MarkLocalDurable(string localEndpoint)
    {
        localDurable = true;
        MarkNodeCompleted(localEndpoint);
    }

    public void SetState(RaftProposalState state)
    {
        State = state;
    }

    /// <summary>
    /// Determines if the quorum has been achieved by evaluating the number of completed nodes
    /// against the required majority. Once the quorum is reached, the proposal is marked as completed.
    /// </summary>
    /// <returns>
    /// A boolean value indicating whether the quorum has been successfully achieved.
    /// </returns>
    public bool HasQuorum()
    {
        if (completed)
            return true;

        if (!localDurable)
            return false;
        
        // nodes includes the local leader, so the standard Raft majority is
        // floor(N / 2) + 1 for the full cluster size. completedNodeCount is maintained
        // incrementally by MarkNodeCompleted, so this is an O(1) check rather than a scan.
        int quorum = (nodes.Count / 2) + 1;
        if (completedNodeCount >= quorum)
        {
            completed = true;
            return true;
        }

        return false;
    }

    /// <summary>
    /// Resets the Raft proposal quorum to its initial state using the provided logs, auto-commit setting,
    /// and start timestamp.
    /// </summary>
    /// <param name="logs">The collection of Raft logs to associate with the quorum.</param>
    /// <param name="autoCommit">A boolean flag indicating whether the proposal should be auto-committed.</param>
    /// <param name="startTimestamp">The timestamp marking the start of the proposal.</param>
    /// <param name="startTicks">Local monotonic tick of registration; see <see cref="StartTicks"/>.</param>
    public void Reset(List<RaftLog> logs, bool autoCommit, HLCTimestamp startTimestamp, long startTicks = 0)
    {
        // Drain any pending waiter from a previous pool use before replacing it.
        _waiter?.TrySetResult((RaftProposalTicketState.NotFound, -1));
        _waiter = new(TaskCreationOptions.RunContinuationsAsynchronously);

        State = RaftProposalState.Incomplete;
        completed = false;
        localDurable = true;
        completedNodeCount = 0;
        FanoutStageTicks = 0;
        settledLastLogIndex = -1;
        Logs = logs;
        AutoCommit = autoCommit;
        StartTimestamp = startTimestamp;
        StartTicks = startTicks;
    }

    /// <summary>
    /// Drains this instance before it goes back to the pool. The log list is <b>dropped, never
    /// emptied</b>: the quorum does not own it. The same list is referenced by the WAL write and by
    /// every <c>AppendLogs</c> still queued in the transport dispatcher for a slow peer, and
    /// <c>List.Clear()</c> here turned those queued requests into empty heartbeats and released
    /// none of the bytes the dispatcher had reserved for them. Replacing the reference releases the
    /// payloads from this pooled object just the same.
    /// </summary>
    public void Clear()
    {
        // Drain any pending waiter so awaiting callers are unblocked before the object is pooled.
        _waiter?.TrySetResult((RaftProposalTicketState.NotFound, -1));
        _waiter = null;
        Logs = [];
        settledLastLogIndex = -1;
        nodes.Clear();
        completedNodeCount = 0;
        localDurable = true;
        FanoutStageTicks = 0;
    }
}
