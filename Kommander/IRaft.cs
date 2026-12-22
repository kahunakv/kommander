
using System.ComponentModel;
using Kommander.Data;
using Kommander.System;
using Kommander.WAL;
using Kommander.WAL.IO;
using Kommander.Communication;
using Kommander.Discovery;
using Kommander.Time;

namespace Kommander;

/// <summary>
/// Represents a Raft interface for distributed consensus and coordination.
/// </summary>
public interface IRaft
{
    /// <summary>
    /// Whether the node has joined the Raft cluster
    /// </summary>
    public bool Joined { get; }
    
    /// <summary>
    /// Current WAL adapter
    /// </summary>
    public IWAL WalAdapter { get; }
    
    /// <summary>
    /// Current Communication adapter
    /// </summary>
    public ICommunication Communication { get; }
    
    /// <summary>
    /// Current Discovery adapter
    /// </summary>
    public IDiscovery Discovery { get; }
    
    /// <summary>
    /// Current Raft configuration
    /// </summary>
    public RaftConfiguration Configuration { get; }

    /// <summary>
    /// Hybrid Logical Clock
    /// </summary>
    public HybridLogicalClock HybridLogicalClock { get; }
    
    /// <summary>
    /// Fair read scheduler for partition-tagged synchronous WAL reads. This is the WAL instance only
    /// (meter tag <c>scheduler=wal</c>): a host that builds its own <see cref="WAL.IO.FairReadScheduler"/>
    /// instances (Kahuna's backend read and write schedulers) reads their counters from those instances,
    /// not from here.
    /// </summary>
    public IRaftReadScheduler ReadScheduler { get; }
    
    /// <summary>
    /// WAL write scheduler.
    /// </summary>
    public IRaftWalScheduler WalScheduler { get; }
    
    /// <summary>
    /// Whether the Raft partitions are initialized or not
    /// </summary>
    public bool IsInitialized { get; }

    /// <summary>
    /// Event when the restore process starts
    /// </summary>
    public event Action<int>? OnRestoreStarted;        

    /// <summary>
    /// Event when the restore process finishes
    /// </summary>
    public event Action<int>? OnRestoreFinished;
    
    /// <summary>
    /// Event when a replication error occurs
    /// </summary>
    public event Action<int, RaftLog>? OnReplicationError;
    
    /// <summary>
    /// Event when a replication log is restored
    /// </summary>
    public event Func<int, RaftLog, Task<bool>>? OnLogRestored;

    /// <summary>
    /// Event when a replication log is received
    /// </summary>
    public event Func<int, RaftLog, Task<bool>>? OnReplicationReceived;
    
    /// <summary>
    /// Event called when a leader is elected on certain partition
    /// </summary>
    public event Func<int, string, Task<bool>>? OnLeaderChanged;

    /// <summary>
    /// Fired when THIS node stops leading a partition, with the term it led in. Every demotion
    /// path raises it (voluntary step-down, transfer, check-quorum, WAL stall, a higher term seen
    /// on any RPC), from the partition executor, before or together with the
    /// <see cref="OnLeaderChanged"/> notification for the same transition.
    /// <para>Use it to drop belief-only state the moment leadership is gone: staged intents,
    /// locks, and any proposal the consumer fenced with this term
    /// (<see cref="GetPartitionTerm"/>) — the executor refuses such proposals with
    /// <see cref="Data.RaftOperationStatus.TermMismatch"/> from this point on, so nothing keyed on
    /// the lost term can take effect afterwards. <see cref="OnLeaderChanged"/> with an empty
    /// endpoint says only that the partition has no published leader; it carries no term and also
    /// fires on transitions this node was never the leader for.</para>
    /// <para><b>Threading:</b> raised on the partition executor thread; handlers must be quick and
    /// must not call back into the partition synchronously.</para>
    /// </summary>
    public event Func<int, long, Task>? OnLeadershipLost;

    /// <summary>
    /// Fired every time <c>StartUserPartitions</c> applies a new partition map —
    /// after <c>ConfigReplicated</c>, <c>ConfigRestored</c>, <c>LeaderChanged</c>,
    /// or any split / merge phase transition.
    /// <para>
    /// <b>Threading:</b> the event fires on whichever thread calls
    /// <c>StartUserPartitions</c>.  In production that is always the
    /// <see cref="RaftSystemCoordinator"/>'s single-consumer loop, so handlers
    /// receive notifications serially and must not block or re-enter the
    /// coordinator.  In tests <c>StartUserPartitions</c> may be called from any
    /// thread via the <c>StartPartitionsOverride</c> hook.
    /// </para>
    /// The argument is a point-in-time snapshot; mutating it has no effect on the live map.
    /// </summary>
    public event Action<IReadOnlyList<RaftPartitionRange>>? OnPartitionMapChanged;

    /// <summary>
    /// Returns the local node's role in the committed cluster roster:
    /// <see cref="System.ClusterMemberRole.Voter"/>, <see cref="System.ClusterMemberRole.Learner"/>,
    /// <see cref="System.ClusterMemberRole.Leaving"/>, or <see cref="System.ClusterMemberRole.NotMember"/>.
    /// <para>
    /// <see cref="System.ClusterMemberRole.Leaving"/> can arrive two ways: as the <b>committed
    /// roster role</b> while a decommission drain is evacuating this node's replicas (see
    /// <see cref="RequestLeaveAsync"/> — reversible, the node keeps serving), or locally once
    /// <see cref="LeaveCluster"/> has finished its attempt to commit the removal and is about to
    /// tear the node down, whether or not that removal committed. While the attempt runs the
    /// roster role is still reported, because the node may have to win the system partition to
    /// commit its own removal. Either way the election gates suppress campaigning while the role
    /// is not Voter.
    /// </para>
    /// <para>
    /// Returns <see cref="System.ClusterMemberRole.Voter"/> during the pre-seed transient
    /// (roster version 0) so existing behavior is preserved on greenfield clusters.
    /// </para>
    /// </summary>
    public System.ClusterMemberRole LocalRole { get; }

    /// <summary>
    /// Fired whenever the committed cluster membership roster advances to a new version —
    /// on join, leave, promotion from Learner to Voter, and SWIM-driven eviction.
    /// <para>
    /// The argument is the new <see cref="ClusterMembership"/> snapshot. <c>MembershipVersion</c>
    /// is monotonically increasing within a cluster lifetime.
    /// </para>
    /// <para>
    /// <b>Threading:</b> fires on the <see cref="RaftSystemCoordinator"/> consumer loop.
    /// Handlers must not block or re-enter the coordinator.
    /// </para>
    /// </summary>
    public event Action<System.ClusterMembership>? OnMembershipChanged;

    /// <summary>
    /// Fired when this node finds that its own wall clock is out of line with a majority of the voters by
    /// more than <see cref="RaftConfiguration.MaxClockOffset"/>, and again when that ends. Read
    /// <see cref="RaftClockStatus.OutOfLine"/> of the argument to tell the two apart.
    /// <para>While the node is out of line it gives up the partitions it leads, does not campaign and
    /// refuses a leadership transfer. It keeps answering its peers. The host can use the event to raise an
    /// alarm, to stop work that depends on the wall clock, or to stop the process.</para>
    /// <para>Never fired with <see cref="RaftConfiguration.MaxClockOffset"/> off, nor in a cluster of fewer
    /// than three voters: there, no majority without this node exists, and the node cannot know which
    /// clock is wrong.</para>
    /// <para><b>Threading:</b> fires on the failure detector's ping loop. Handlers must be quick. An
    /// exception from a handler is logged and dropped.</para>
    /// <para>A default member (it never fires) so hosts and test doubles that implement this interface
    /// themselves keep compiling; <see cref="RaftManager"/> overrides it.</para>
    /// </summary>
    public event Action<RaftClockStatus>? OnClockOutOfLineChanged
    {
        add { }
        remove { }
    }

    /// <summary>
    /// What this node knows about its clock: how far its hybrid logical clock runs ahead of its wall
    /// clock, and the offset of each peer's wall clock with its error bound. Meant for the host's node
    /// statistics. It works with <see cref="RaftConfiguration.MaxClockOffset"/> off too, and it is the way to
    /// choose a value for that option. Safe from any thread; see <see cref="RaftClockStatus"/> for how to
    /// read the values.
    /// <para>A default member (answering <see cref="RaftClockStatus.Unknown"/>) so hosts and test doubles
    /// that implement this interface themselves keep compiling; <see cref="RaftManager"/> overrides
    /// it.</para>
    /// </summary>
    public RaftClockStatus GetClockStatus() => RaftClockStatus.Unknown;

    /// <summary>
    /// Returns a point-in-time snapshot of the current committed cluster membership.
    /// The returned object is immutable; it will not reflect future changes.
    /// </summary>
    public System.ClusterMembership GetMembership();

    /// <summary>
    /// Joins the Raft cluster
    /// </summary>
    /// <returns></returns>
    public Task JoinCluster(CancellationToken cancellationToken = default);

    /// <summary>
    /// Joins the Raft cluster by contacting the given seed endpoints directly,
    /// bypassing the discovery mechanism.  Useful when discovery is unavailable
    /// or when adding a node programmatically.
    /// </summary>
    /// <param name="seeds">One or more endpoints of existing cluster members.</param>
    /// <param name="cancellationToken"></param>
    public Task JoinCluster(IEnumerable<string> seeds, CancellationToken cancellationToken = default);

    /// <summary>
    /// Leaves the Raft cluster gracefully, committing a <c>RemoveMember(self)</c> entry so
    /// surviving nodes drop this node from their committed roster.
    /// <para>
    /// <b>Single-voter short-circuit:</b> when the committed roster contains no other
    /// <c>Voter</c> peer (standalone / embedded case), the membership round-trip is skipped
    /// entirely and the node stops immediately — no 10 s deadline spin.
    /// </para>
    /// <para>
    /// <b>Cancellation:</b> passing a <paramref name="cancellationToken"/> that is cancelled
    /// during shutdown causes the method to return promptly rather than waiting up to
    /// <c>deadlineMs</c>. The local stop sequence always runs regardless.
    /// </para>
    /// </summary>
    /// <param name="dispose">If <c>true</c>, also disposes the manager after stopping.</param>
    /// <param name="cancellationToken">
    /// Token that, when cancelled, aborts any in-progress graceful-leave attempt immediately.
    /// </param>
    public Task LeaveCluster(bool dispose = false, CancellationToken cancellationToken = default);

    /// <summary>
    /// Asks the cluster to remove this node from the committed roster and reports the outcome,
    /// <b>without</b> stopping the node.
    /// <para>
    /// Use this to decommission a running node: the caller learns whether the removal committed,
    /// was permanently refused because it would remove the last voter
    /// (<see cref="LeaveClusterOutcome.RefusedInsufficientVoters"/>), or could not be attempted, and
    /// only then decides whether to stop the process. <see cref="LeaveCluster"/> is the
    /// shutdown-coupled variant that tears the node down regardless of the result.
    /// </para>
    /// <para>
    /// <b>Drain-before-removal:</b> when per-partition replica placement is active (the committed
    /// map names this endpoint and <see cref="RaftConfiguration.EnablePlacementRebalancer"/> is
    /// on), the node first commits the <see cref="System.ClusterMemberRole.Leaving"/> roster role
    /// and its replicas are evacuated onto survivors before the removal commits;
    /// <see cref="LeaveClusterResult.Drained"/> reports whether that happened. A drain that
    /// cannot start is refused and the node keeps serving as a Voter; one that exceeds
    /// <see cref="RaftConfiguration.DecommissionDrainTimeout"/> rolls back to Voter and returns
    /// <see cref="LeaveClusterOutcome.DrainTimedOut"/> (retrying resumes the drain — already
    /// evacuated replicas stay evacuated).
    /// </para>
    /// <para>
    /// The node stops campaigning for good only once the removal commits — but note a draining
    /// node is suppressed <i>while</i> its committed role is Leaving (reversibly: a refusal or
    /// rollback restores Voter and with it the ability to campaign). A refused or failed attempt
    /// leaves it participating normally.
    /// </para>
    /// <para>
    /// Idempotent: calling it again after a successful leave returns
    /// <see cref="LeaveClusterOutcome.NotAMember"/>.
    /// </para>
    /// </summary>
    /// <param name="cancellationToken">
    /// Bounds the attempt. Cancelling yields <see cref="LeaveClusterOutcome.Timeout"/> (or a
    /// drain rollback); the removal may still commit, so re-read the roster before concluding
    /// anything.
    /// </param>
    public Task<LeaveClusterResult> RequestLeaveAsync(CancellationToken cancellationToken = default);

    /// <summary>
    /// Updates the active Raft cluster nodes
    /// </summary>
    /// <returns></returns>
    public Task UpdateNodes();

    /// <summary>
    /// Returns all the visible nodes by the local node
    /// </summary>
    /// <returns></returns>
    public IList<RaftNode> GetNodes();

    /// <summary>
    /// Last time the local node observed activity from the specified endpoint.
    /// For a leader, this is the last append response received from that follower.
    /// For a follower, this is the last append received from the leader.
    /// Returns <see cref="HLCTimestamp.Zero"/> if the endpoint has never been seen.
    /// </summary>
    public HLCTimestamp GetLastNodeActivity(string endpoint);

    /// <summary>
    /// Returns the non-local endpoints the local node has observed activity from
    /// within the requested window.
    /// </summary>
    public IReadOnlyList<string> GetActiveNodes(TimeSpan within);

    /// <summary>
    /// Passes the Handshake to the appropriate partition
    /// </summary>
    /// <param name="request"></param>
    public Task Handshake(HandshakeRequest request);

    /// <summary>
    /// Requests a votes from other nodes in the cluster
    /// </summary>
    /// <param name="request"></param>
    public void RequestVote(RequestVotesRequest request);

    /// <summary>
    /// Communicate a vote from a node in the cluster
    /// </summary>
    /// <param name="request"></param>
    public void Vote(VoteRequest request);

    /// <summary>
    /// Append logs from the leader in a partition
    /// </summary>
    /// <param name="request"></param>
    /// <returns></returns>
    public void AppendLogs(AppendLogsRequest request);
    
    /// <summary>
    /// Report a complete logs operation to the leader
    /// </summary>
    /// <param name="request"></param>
    /// <returns></returns>
    public void CompleteAppendLogs(CompleteAppendLogsRequest request);

    /// <summary>
    /// Replicate logs to the followers in the partition
    /// </summary>
    /// <param name="partitionId"></param>
    /// <param name="type"></param>
    /// <param name="data"></param>
    /// <param name="autoCommit"></param>
    /// <param name="cancellationToken"></param>
    /// <param name="expectedGeneration">
    /// When non-zero, the proposal is rejected with <see cref="RaftOperationStatus.PartitionMoved"/>
    /// if the partition's committed generation no longer matches this value.
    /// Zero disables the fence (default behavior).
    /// </param>
    /// <param name="expectedTerm">
    /// When non-zero, the proposal is refused with <see cref="RaftOperationStatus.TermMismatch"/>
    /// BEFORE anything is appended unless this node's current term for the partition equals it.
    /// Read the term with <see cref="GetPartitionTerm"/> when the belief-only work begins, and
    /// fence the resulting write with it: a leader that stepped down and was re-elected in a newer
    /// term then refuses the write definitely, instead of accepting a proposal whose preconditions
    /// were computed under a leadership that no longer holds. Zero disables the fence.
    /// </param>
    /// <returns>
    /// The outcome once the entry is committed: durable on a quorum. A success does <b>not</b> mean
    /// <see cref="OnReplicationReceived"/> has run for the entry on this node. The caller resumes
    /// when the proposal's ticket is released, and the leader applies the entry after that, in log
    /// order, on the partition's executor. This holds on a single-voter partition too, where the
    /// call used to return behind the apply only because of how it fetched its result. A caller
    /// that needs the entry applied before it goes on must wait for it by its own means (the
    /// handler can signal it), or gate its read on <see cref="ConfirmLeadershipAsync"/>, which
    /// waits for the applied frontier.
    /// </returns>
    /// <exception cref="PartitionNotHostedException">
    /// The partition is in the committed map but not materialized on this node (and forwarding to
    /// a replica was unavailable) — normal under replica placement; route to a node that hosts
    /// the range (<see cref="GetPartitionReplicas"/>).
    /// </exception>
    public Task<RaftReplicationResult> ReplicateLogs(int partitionId, string type, byte[] data, bool autoCommit = true, long expectedGeneration = 0, long expectedTerm = 0, CancellationToken cancellationToken = default);

    /// <summary>
    /// Replicate logs to the followers in the partition
    /// </summary>
    /// <param name="partitionId"></param>
    /// <param name="type"></param>
    /// <param name="logs"></param>
    /// <param name="autoCommit"></param>
    /// <param name="cancellationToken"></param>
    /// <param name="expectedGeneration"></param>
    /// <param name="expectedTerm">See the single-payload overload.</param>
    /// <returns></returns>
    public Task<RaftReplicationResult> ReplicateLogs(int partitionId, string type, IEnumerable<byte[]> logs, bool autoCommit = true, long expectedGeneration = 0, long expectedTerm = 0, CancellationToken cancellationToken = default);

    /// <summary>
    /// Replicate logs to the followers in the partition.
    /// Accepts an already-materialized list or array and avoids the intermediate copy
    /// incurred by the <see cref="IEnumerable{T}"/> overload for list and array callers.
    /// The default implementation materializes to a list and delegates; override in
    /// <see cref="RaftManager"/> for the zero-copy path.
    /// </summary>
    public Task<RaftReplicationResult> ReplicateLogs(int partitionId, string type, IReadOnlyList<byte[]> logs, bool autoCommit = true, long expectedGeneration = 0, long expectedTerm = 0, CancellationToken cancellationToken = default)
        => ReplicateLogs(partitionId, type, (IEnumerable<byte[]>)logs, autoCommit, expectedGeneration, expectedTerm, cancellationToken);

    /// <summary>
    /// Replicate a <b>heterogeneous, per-entry-typed</b> batch to one partition as a single proposal.
    /// <para>
    /// Where <see cref="ReplicateLogs(int,string,IReadOnlyList{byte[]},bool,long,long,CancellationToken)"/> forces
    /// one <c>type</c> and one <c>autoCommit</c> flag across every payload, this surface accepts entries that
    /// each carry their own <see cref="RaftProposalEntry.Type"/>, so a consumer can coalesce unrelated writes
    /// into <b>one</b> proposal — one AppendEntries round trip and one group-committed WAL flush — while still
    /// receiving an independent <see cref="RaftEntryResult"/> per entry (index-aligned to
    /// <paramref name="entries"/>).
    /// </para>
    /// <para>
    /// Shape: a leading auto-commit group plus an optional single <b>trailing</b> manual group. Any other
    /// order is a batch-level rejection (<see cref="RaftBatchReplicationResult.Success"/> is
    /// <see langword="false"/> and nothing is appended). The generation fence is applied <b>per entry</b>:
    /// a non-zero <see cref="RaftProposalEntry.ExpectedGeneration"/> that no longer matches fences that
    /// entry out while its siblings proceed.
    /// </para>
    /// </summary>
    /// <exception cref="PartitionNotHostedException">
    /// The partition is in the committed map but not materialized on this node — normal under
    /// replica placement; route to a node that hosts the range (<see cref="GetPartitionReplicas"/>).
    /// </exception>
    public Task<RaftBatchReplicationResult> ReplicateEntries(int partitionId, IReadOnlyList<RaftProposalEntry> entries, CancellationToken cancellationToken = default);

    /// <summary>
    /// Replicate a checkpoint to the followers in the partition
    /// </summary>
    /// <param name="partitionId"></param>
    /// <param name="cancellationToken"></param>
    /// <returns></returns>
    /// <exception cref="PartitionNotHostedException">
    /// The partition is in the committed map but not materialized on this node — normal under
    /// replica placement; route to a node that hosts the range (<see cref="GetPartitionReplicas"/>).
    /// </exception>
    public Task<RaftReplicationResult> ReplicateCheckpoint(int partitionId, CancellationToken cancellationToken = default);
    
    /// <summary>
    /// Commits logs for the given ticket and notifies followers.
    /// <para>
    /// On cancellation, returns <c>(false, <see cref="RaftOperationStatus.OperationCancelled"/>, 0)</c>
    /// rather than throwing; the caller should retry the same ticket after back-off because the
    /// queued executor work may still apply (re-committing an already-committed ticket is a no-op).
    /// </para>
    /// </summary>
    /// <param name="partitionId"></param>
    /// <param name="ticketId"></param>
    /// <param name="cancellationToken">Optional deadline; default leaves the await unbounded.</param>
    /// <returns></returns>
    /// <exception cref="PartitionNotHostedException">
    /// The partition is in the committed map but not materialized on this node — normal under
    /// replica placement; route to a node that hosts the range (<see cref="GetPartitionReplicas"/>).
    /// </exception>
    public Task<(bool success, RaftOperationStatus status, long commitLogId)> CommitLogs(int partitionId, HLCTimestamp ticketId, CancellationToken cancellationToken = default);

    /// <summary>
    /// Rolls back logs for the given ticket and notifies followers.
    /// <para>
    /// On cancellation, returns <c>(false, <see cref="RaftOperationStatus.OperationCancelled"/>, 0)</c>
    /// rather than throwing; the caller should retry the same ticket after back-off because the
    /// queued executor work may still apply (re-rolling-back an already-rolled-back ticket is a no-op).
    /// </para>
    /// </summary>
    /// <param name="partitionId"></param>
    /// <param name="ticketId"></param>
    /// <param name="cancellationToken">Optional deadline; default leaves the await unbounded.</param>
    /// <returns></returns>
    /// <exception cref="PartitionNotHostedException">
    /// The partition is in the committed map but not materialized on this node — normal under
    /// replica placement; route to a node that hosts the range (<see cref="GetPartitionReplicas"/>).
    /// </exception>
    public Task<(bool success, RaftOperationStatus status, long commitLogId)> RollbackLogs(int partitionId, HLCTimestamp ticketId, CancellationToken cancellationToken = default);

    /// <summary>
    /// Sets the minimum WAL log index that compaction must not truncate below on
    /// <paramref name="partitionId"/>, regardless of the checkpoint position.
    /// Consumers use this to protect a retained WAL tail for point-in-time recovery.
    /// <para>
    /// This call is synchronous and non-blocking: the floor is a volatile field read once per
    /// compaction pass and has no ordering relationship to the write path.
    /// </para>
    /// <para>
    /// If <paramref name="partitionId"/> is not hosted on this node the call is a no-op.
    /// </para>
    /// <para>
    /// Values &lt;= 0 are normalised to "no protection" (truncate to checkpoint). The floor is
    /// in-memory and resets to "no protection" on process restart; callers must re-assert it on
    /// every node start before relying on PITR for that node.
    /// </para>
    /// </summary>
    public void SetMinRetainIndex(int partitionId, long index);

    /// <summary>
    /// Returns the highest log id known committed on <paramref name="partitionId"/> — the gap-aware
    /// contiguous commit frontier — or -1 when the partition is not hosted on this node (or nothing
    /// has committed). Unlike the raw max log id, this excludes proposed-but-uncommitted tail
    /// entries and anything sitting above an unfilled hole, so observers can tell "entries present
    /// but uncommitted" apart from "committed but not yet applied". In-memory read; safe anywhere.
    /// <para>Covers an id only once this node holds it durably, and never decreases within one
    /// process lifetime: a write that the disk later refuses is never reported as committed, and
    /// the internal repair for such a write (which lowers the protocol-facing frontier so the
    /// leader re-ships the range) is not visible here. A restart may lower it — lazy commit
    /// markers lost in a crash are re-supplied by the leader afterwards.</para>
    /// <para>"Holds it" means the committed entry itself, so a reader may read this node's rows up
    /// to the returned id. While a follower's queued write replaces a row of an older term at an
    /// id (a deposed leader's uncommitted tail), the index stays below that id until the write
    /// lands. On a follower the value therefore advances when the write that resolved an id
    /// completes, not when the leader's commit reaches the node. A leader's own rows under the
    /// index can still be stored as proposed: it commits at the propose quorum and writes its
    /// commit marker afterwards, over the same entry.</para>
    /// </summary>
    public long GetCommitIndex(int partitionId);

    /// <summary>
    /// Returns the number of incoming <c>Proposed</c>/<c>ProposedCheckpoint</c> rows that
    /// <paramref name="partitionId"/> has refused to write because their id was already resolved
    /// here (the stale-duplicate guard) <b>since this partition last started</b>, or -1 when the
    /// partition is not hosted on this node.
    /// </summary>
    /// <remarks>
    /// <para>Diagnostic, not a health signal: a non-zero count is expected under partitions, where
    /// a deposed leader keeps broadcasting in-flight proposals and the proposal retry can race its
    /// own commit. Its value is in separating "fired occasionally" from "fired constantly" in a
    /// single observation — the two point at opposite causes when a hole below a replica's
    /// advertised frontier is being investigated.</para>
    /// <para><b>Zero does not mean the guard never fired.</b> The count lives in memory and starts
    /// again from zero whenever the process restarts or the partition is re-hosted, so a node that
    /// skipped duplicates and then restarted reports 0. It is a floor since the last start, never a
    /// process- or cluster-lifetime total. Where a durable record is required — a crash-fault test
    /// run, for instance — the throttled <c>"Skipped stale Proposed duplicate"</c> log lines survive
    /// restarts and this counter does not.</para>
    /// <para>-1 (not hosted) is distinct from 0 (hosted, none since start); a caller summing across
    /// nodes must filter the former.</para>
    /// </remarks>
    public long GetStaleProposedSkippedCount(int partitionId);

    /// <summary>
    /// Returns this node's leader-side snapshot-transfer status per follower on the given
    /// partition: which followers have an in-flight transfer, how many consecutive attempts have
    /// failed, the last error, and whether the cause is permanent for this configuration
    /// (<see cref="Data.RaftSnapshotStatus.Unproducible"/> — no snapshot transfer registered, or
    /// the application rejected the export). A follower below the WAL compaction floor can only
    /// catch up via snapshot install, so a persistent entry here means that follower is stuck —
    /// this is the queryable form of the condition, which previously surfaced only as leader log
    /// lines. Failed transfers are retried with exponential backoff (capped at 30&#160;s) rather
    /// than every heartbeat.
    /// <para>Empty when the partition is not hosted on this node, this node is not the sender for
    /// it, or every follower is healthy. Entries clear on the next successful transfer.
    /// Diagnostic only — never gate correctness on it.</para>
    /// </summary>
    public IReadOnlyList<Data.RaftSnapshotStatus> GetSnapshotStatuses(int partitionId);

    /// <summary>
    /// Returns this node's leader-side backfill-refusal status per follower on the given partition:
    /// which followers cannot be served an anchored catch-up batch because no committed entry exists
    /// at their anchor, how many times the refusal has fired, and the anchor / first-available /
    /// last-checkpoint triple that separates the two possible causes — an uncommitted run at the
    /// anchor (repaired by the inherited-tail re-commit) or a compaction floor above it (only a
    /// snapshot install can seed the follower). Pairs with
    /// <see cref="GetSnapshotStatuses"/>, which reports what happened to the snapshot fallback the
    /// refusal routes into.
    /// <para>The refusal is logged once per episode rather than once per heartbeat, so this is the
    /// live view of a condition the log states only when it starts and when it clears. Empty when
    /// the partition is not hosted on this node, this node is not its leader, or every follower's
    /// anchor is serviceable. Diagnostic only — never gate correctness on it.</para>
    /// </summary>
    public IReadOnlyList<Data.RaftBackfillStatus> GetBackfillStatuses(int partitionId);

    /// <summary>
    /// Acquires a composable retention hold on <paramref name="partitionId"/>'s WAL: committed
    /// entries are retained down to <paramref name="index"/> until the returned handle is disposed.
    /// <para>
    /// Unlike <see cref="SetMinRetainIndex"/>, which is a single last-writer-wins floor, holds
    /// compose: any number may be active concurrently and the effective retention floor is the
    /// <b>minimum</b> across all of them (∞ when none), so independent consumers — PITR horizon,
    /// backup capture, and the like — never clobber one another. <see cref="SetMinRetainIndex"/>
    /// remains an orthogonal floor composed in as the degenerate single-value case.
    /// </para>
    /// <para>
    /// The call is synchronous and thread-safe; the new floor is visible to the next compaction pass
    /// with no scheduling round-trip. If <paramref name="partitionId"/> is not hosted on this node
    /// the call is a no-op that returns a disposable which does nothing. The floor is in-memory and
    /// resets on process restart; consumers must re-assert holds on every node start before relying
    /// on PITR for that node. Disposing the handle is idempotent and releases exactly one hold.
    /// </para>
    /// </summary>
    public IDisposable AcquireRetentionHold(int partitionId, long index);

    /// <summary>
    /// Obtains the local endpoint
    /// </summary>
    /// <returns></returns>
    public string GetLocalEndpoint();
    
    /// <summary>
    /// Obtains the local node id
    /// </summary>
    /// <returns></returns>
    public int GetLocalNodeId();
    
    /// <summary>
    /// Obtains the local node name
    /// </summary>
    /// <returns></returns>
    public string GetLocalNodeName();

    /// <summary>
    /// Returns the last committed log index that this node's partition state machine has
    /// recorded for <paramref name="followerEndpoint"/> on <paramref name="partitionId"/>.
    /// <para>
    /// This is only meaningful when the local node is the leader of the requested partition;
    /// only leaders track per-follower committed indexes via <c>CompleteAppendLogs</c> acks.
    /// Returns <see langword="null"/> when the follower has never acked this partition or when
    /// the local node does not lead the partition.
    /// </para>
    /// <para>
    /// Intended for cluster-internal use by the promotion driver and similar lag-checking
    /// code.  Not a public API surface.
    /// </para>
    /// </summary>
    [EditorBrowsable(EditorBrowsableState.Never)]
    public ValueTask<long?> GetFollowerLagAsync(int partitionId, string followerEndpoint);

    /// <summary>
    /// What this node, as leader of <paramref name="partitionId"/>, last heard about
    /// <paramref name="followerEndpoint"/>'s disk: its durable contiguous commit frontier, the age of its
    /// oldest unanswered WAL write and whether that counts as a stall, as carried in every term-valid
    /// acknowledgement (<see cref="Data.RaftFollowerProgress"/>). <see langword="null"/> when this node does not
    /// lead the partition, does not host it, or the current leadership has not folded an acknowledgement
    /// from that peer yet — which callers must read as "unknown", never as "caught up".
    /// <para>A plain concurrent-map read published from the partition executor: no scheduler
    /// round-trip, so it can be consulted per operation by a protocol that would otherwise wait on the
    /// follower (an attestation, an apply confirmation) to decide whether the wait can possibly be
    /// answered. Unlike <see cref="GetFollowerLagAsync"/>, which reports the protocol commit frontier a
    /// stalled follower keeps advancing for entries it has merely queued, this reports the frontier its
    /// disk has actually written.</para>
    /// </summary>
    public Data.RaftFollowerProgress? GetFollowerProgress(int partitionId, string followerEndpoint) => null;

    /// <summary>
    /// Checks if the local node is the leader in the given partition.
    /// <para>Answered from published local state (leader endpoint, then the partition's role
    /// snapshot) without an executor round-trip, so polling this is cheap and — unlike the previous
    /// Ask-per-poll implementation — cannot starve the election and heartbeat work a caller waiting
    /// for a leader depends on. Callers should still back off between polls.</para>
    /// </summary>
    /// <param name="partitionId"></param>
    /// <returns></returns>
    /// <exception cref="PartitionNotHostedException">
    /// The partition is in the committed map but not materialized on this node — normal under
    /// replica placement; route to a node that hosts the range (<see cref="GetPartitionReplicas"/>).
    /// </exception>
    public ValueTask<bool> AmILeaderQuick(int partitionId);

    /// <summary>
    /// Checks if the local node is the leader in the given partition
    /// </summary>
    /// <param name="partitionId"></param>
    /// <param name="cancellationToken"></param>
    /// <returns></returns>
    /// <exception cref="PartitionNotHostedException">
    /// The partition is in the committed map but not materialized on this node — normal under
    /// replica placement; route to a node that hosts the range (<see cref="GetPartitionReplicas"/>).
    /// </exception>
    public ValueTask<bool> AmILeader(int partitionId, CancellationToken cancellationToken);

    /// <summary>
    /// Confirms this node's leadership for the partition with a same-term quorum ack round
    /// (Raft read-index, dissertation §6.4) and waits until the local applied frontier covers the
    /// commit index observed at confirmation time. A local read served after a <see langword="true"/>
    /// result is linearizable.
    /// <para><see cref="AmILeader"/>/<see cref="AmILeaderQuick"/> report pure local belief: a
    /// minority-partitioned leader keeps believing it leads until it <i>receives</i> a higher-term
    /// message, so gating reads on them serves stale state as an authoritative success. This method
    /// is the read-side equivalent of what replication already enforces for writes — consumers
    /// should gate authoritative local reads on it and surface a retry/redirect on
    /// <see langword="false"/>.</para>
    /// <para>Returns <see langword="false"/> when the node is not the published leader (including
    /// while a promotion barrier is still armed), when quorum cannot confirm within
    /// <see cref="RaftConfiguration.LeadershipConfirmationTimeout"/>, or when the request is
    /// rejected by admission control. Concurrent callers coalesce into one in-flight ack round, and
    /// a confirmation completed within the last heartbeat interval is reused, so steady-state cost
    /// is ~one quorum round-trip per heartbeat interval regardless of read volume.</para>
    /// </summary>
    /// <param name="partitionId"></param>
    /// <param name="cancellationToken"></param>
    /// <returns></returns>
    /// <exception cref="PartitionNotHostedException">
    /// The partition is in the committed map but not materialized on this node — normal under
    /// replica placement; route to a node that hosts the range (<see cref="GetPartitionReplicas"/>).
    /// </exception>
    public ValueTask<bool> ConfirmLeadershipAsync(int partitionId, CancellationToken cancellationToken = default);

    /// <summary>
    /// Confirms this node's leadership for the partition without the applied-frontier half of
    /// <see cref="ConfirmLeadershipAsync"/>: a fresh leadership lease answers it, and the entries
    /// this node committed but did not deliver to its consumer yet are not waited for.
    /// <para><b>What a true answer proves.</b> No other node committed an entry of this partition
    /// before the lease was confirmed, and every entry of an earlier leadership is delivered to the
    /// consumer on this node, because leadership is published only after that. The entries that can
    /// be committed and not delivered are the ones this node proposed while it leads now.</para>
    /// <para><b>What the caller must add.</b> A proposal is answered when its entries are durable
    /// on a quorum, and the delivery to the consumer on this node follows. A local read served after
    /// a true answer is linearizable only when the caller knows that no undelivered entry of its own
    /// can change what it reads, for example because it keeps the keys of its proposals until their
    /// entries are delivered. A caller without that knowledge uses
    /// <see cref="ConfirmLeadershipAsync"/>.</para>
    /// <para>Without a fresh lease this is <see cref="ConfirmLeadershipAsync"/>, applied-frontier
    /// wait included, and a <see langword="false"/> answer means the same thing there and here. The
    /// default implementation does the same, so an implementation that has no lease stays
    /// correct.</para>
    /// </summary>
    /// <param name="partitionId"></param>
    /// <param name="cancellationToken"></param>
    /// <returns></returns>
    /// <exception cref="PartitionNotHostedException">
    /// The partition is in the committed map but not materialized on this node — normal under
    /// replica placement; route to a node that hosts the range (<see cref="GetPartitionReplicas"/>).
    /// </exception>
    public ValueTask<bool> ConfirmLeadershipLeaseAsync(int partitionId, CancellationToken cancellationToken = default) =>
        ConfirmLeadershipAsync(partitionId, cancellationToken);

    /// <summary>
    /// Follower catch-up confirmation: proves this node's <b>applied</b> state for the partition
    /// covers everything committed cluster-wide before the call began, whether or not this node
    /// is the leader. Returns <see langword="true"/> only when a leader-confirmed commit index —
    /// captured by a same-term quorum ack round started after this call — has been applied to
    /// this node's state machines (Raft dissertation §6.4, the follower read).
    /// <para><see cref="ConfirmLeadershipAsync"/> answers this question for the leader only.
    /// Consumers that act <i>destructively</i> on locally-applied replicated state from a
    /// non-leader (e.g. pruning local disk based on a replicated registry) must gate on this
    /// instead: a lagging replica sees a stale projection, and forwarding node-local maintenance
    /// to the leader is not an option. On the leader this call degenerates to
    /// <see cref="ConfirmLeadershipAsync"/>.</para>
    /// <para>Every non-success outcome — no leader known, quorum round failed on the leader,
    /// transport error, restore in progress, partition not hosted on this node, applied-frontier
    /// wait timeout (<see cref="RaftConfiguration.LeadershipConfirmationTimeout"/>) — returns
    /// <see langword="false"/>: the caller must skip or defer its destructive action (fail
    /// closed). No retries happen inside the primitive; the caller owns retry cadence. Unlike the
    /// other per-partition APIs this never raises <see cref="PartitionNotHostedException"/> —
    /// not-hosted is just another fail-closed <see langword="false"/>.</para>
    /// <para>Freshness contract: entries committed <i>after</i> the call began may or may not be
    /// visible — identical to a leader-side confirmed read.</para>
    /// </summary>
    /// <param name="partitionId"></param>
    /// <param name="cancellationToken"></param>
    /// <returns></returns>
    public ValueTask<bool> ConfirmLocalApplicationAsync(int partitionId, CancellationToken cancellationToken = default);

    /// <summary>
    /// Waits for the local node to check/become the leader in the given partition
    /// </summary>
    /// <param name="partitionId"></param>
    /// <param name="cancellationToken"></param>
    /// <returns></returns>
    /// <exception cref="RaftNodeNotReadyException">
    /// The node has not completed cluster initialization, so the partition set is unknown and no
    /// leader endpoint can be resolved. Transient and retryable — typical while a restarted node
    /// is rejoining the cluster.
    /// </exception>
    /// <exception cref="PartitionNotHostedException">
    /// The partition is in the committed map but not materialized on this node — normal under
    /// replica placement; route to a node that hosts the range (<see cref="GetPartitionReplicas"/>).
    /// </exception>
    /// <exception cref="RaftException">The partition id is unknown to the committed map, its restore failed, or no leader could be decided in time.</exception>
    public ValueTask<string> WaitForLeader(int partitionId, CancellationToken cancellationToken);

    /// <summary>
    /// Waits until the same non-empty leader endpoint has remained stable for at
    /// least the requested duration.
    /// <para>
    /// WARNING: <paramref name="minStableFor"/> is a required stability window, not a
    /// deadline. This overload blocks until the window is satisfied or the token is
    /// cancelled — a partition whose leadership keeps churning makes it wait forever.
    /// Callers must supply a bounded <paramref name="cancellationToken"/>, or prefer the
    /// overload that takes an overall <c>timeout</c> and fails fast with
    /// <see cref="TimeoutException"/>.
    /// </para>
    /// </summary>
    [EditorBrowsable(EditorBrowsableState.Never)]
    public ValueTask<string> WaitForLeaderStableAsync(
        int partitionId,
        TimeSpan minStableFor,
        CancellationToken cancellationToken = default);

    /// <summary>
    /// Waits until the same non-empty leader endpoint has remained stable for at
    /// least <paramref name="minStableFor"/>, giving up after an overall
    /// <paramref name="timeout"/>. This is the recommended overload: a churning or
    /// mis-elected partition produces a prompt, diagnosable <see cref="TimeoutException"/>
    /// instead of an unbounded hang.
    /// </summary>
    [EditorBrowsable(EditorBrowsableState.Never)]
    public ValueTask<string> WaitForLeaderStableAsync(
        int partitionId,
        TimeSpan minStableFor,
        TimeSpan timeout,
        CancellationToken cancellationToken = default);

    /// <summary>
    /// Test hook that asks the local node to become leader for a partition if it can
    /// satisfy the normal Raft log freshness and quorum rules.
    /// </summary>
    /// <remarks>
    /// This method is intended for deterministic tests only. It is not a production
    /// leadership-transfer API and must not be exposed through network transports.
    /// </remarks>
    [EditorBrowsable(EditorBrowsableState.Never)]
    public Task<RaftOperationStatus> ForceLeaderForTestingAsync(
        int partitionId,
        CancellationToken cancellationToken = default);

    /// <summary>
    /// Test hook that makes the local leader voluntarily step down for a partition
    /// while keeping the node online so it can vote and replicate as a follower.
    /// </summary>
    [EditorBrowsable(EditorBrowsableState.Never)]
    public Task<RaftOperationStatus> StepDownAsync(
        int partitionId,
        CancellationToken cancellationToken = default);

    /// <summary>
    /// Hands leadership of a partition from the local leader to <paramref name="targetEndpoint"/>.
    /// A target whose log is behind is caught up first: the leader parks new proposals (they are
    /// answered <see cref="RaftOperationStatus.NodeIsNotLeader"/> once the handover has published
    /// the leader change, or re-admitted in order if the wait expires — a node never says it is
    /// not the leader while it still is), keeps replicating, and hands over once the target is
    /// level with its last index. The wait is bounded by one election timeout, after
    /// which the leader resumes serving and the call returns
    /// <see cref="RaftOperationStatus.TargetNotCaughtUp"/>. <see cref="RaftOperationStatus.Success"/>
    /// means the target was observed leading; <see cref="RaftOperationStatus.Pending"/> means the
    /// handover was sent but the successor was not confirmed within the settle window.
    /// A target that is not a peer, or the local node itself, is refused immediately.
    /// </summary>
    [EditorBrowsable(EditorBrowsableState.Never)]
    public Task<RaftOperationStatus> TransferLeadershipAsync(
        int partitionId,
        string targetEndpoint,
        CancellationToken cancellationToken = default);

    /// <summary>
    /// Asks the partition's leader to replace this replica's application state with a whole-partition
    /// snapshot, for a replica the application has found to hold an incomplete projection (missing
    /// applies at the same applied index as its peers). The replica stops delivering committed
    /// entries to the application at once, so its apply cursor cannot move past the checkpoint the
    /// leader takes for the transfer; the leader takes a fresh checkpoint, ships a snapshot at it
    /// marked as requested, and the receiver imports it even though its own log already covers the
    /// index. Delivery resumes above the installed boundary when the install lands, or after
    /// <see cref="RaftConfiguration.ReseedRequestTimeout"/> when nothing arrived (logged); the
    /// application may ask again. Returns <see cref="RaftOperationStatus.Success"/> once the request
    /// was sent and applies are held (also when a request is already pending),
    /// <see cref="RaftOperationStatus.NodeIsNotLeader"/> when this node leads the partition (a leader
    /// must relinquish first), and <see cref="RaftOperationStatus.Errored"/> when no leader is known
    /// or the partition is not hosted here. The install itself is observed through the registered
    /// <see cref="IRaftPartitionStateTransfer.ImportPartitionState"/>.
    /// </summary>
    public Task<RaftOperationStatus> RequestReseedAsync(
        int partitionId,
        CancellationToken cancellationToken = default);

    /// <summary>
    /// Withholds (or releases) this replica's candidacy for a partition. While withheld the replica
    /// never campaigns — every election-timer round and every step-down-notice election is yielded,
    /// unbounded, like a stalled disk — and it ignores a leadership transfer addressed to it. It
    /// keeps voting, replicating and acknowledging as a follower. While it has no leader it tells
    /// its peers so on each yielded round (a leaderless notice,
    /// <see cref="Kommander.Data.RequestVotesRequest.NoticeOnly"/>), so a quiesced partition that it
    /// led before a restart elects another replica instead of waiting. Meant for a replica the application
    /// has gated as incomplete until a re-seed replaces its projection; a replica that currently
    /// leads is not stepped down by this call (the application does that). In-memory, per node.
    /// Returns <see cref="RaftOperationStatus.Errored"/> when the partition is not hosted here.
    /// </summary>
    public RaftOperationStatus SetCandidacyWithheld(int partitionId, bool withheld);

    /// <summary>Whether the application currently withholds this replica's candidacy for the partition.</summary>
    public bool IsCandidacyWithheld(int partitionId);

    /// <summary>
    /// Test hook that pauses periodic outbound heartbeats for a partition without
    /// blocking other Raft traffic.
    /// </summary>
    [EditorBrowsable(EditorBrowsableState.Never)]
    public Task<RaftOperationStatus> SuspendHeartbeatsAsync(
        int partitionId,
        CancellationToken cancellationToken = default);

    /// <summary>
    /// Test hook that resumes periodic outbound heartbeats for a partition.
    /// </summary>
    [EditorBrowsable(EditorBrowsableState.Never)]
    public Task<RaftOperationStatus> ResumeHeartbeatsAsync(
        int partitionId,
        CancellationToken cancellationToken = default);

    /// <summary>
    /// Test hook that intercepts the release of a committed proposal's caller, so a test can model
    /// a leader that is <b>durable at quorum but has not yet answered</b>. Only successful
    /// (<c>Committed</c>) completions are held; failures are released untouched.
    ///
    /// <para><b>Why this exists.</b> A finalize awaits the very completion its reply rides on, so
    /// "the commit is durable on a quorum" and "the coordinator learned it committed" are the same
    /// event in every in-process test. The interesting failures live between them — a leader that
    /// pauses or is killed after quorum durability and before the reply, where recovery, a
    /// competing finalize and a new leader all race to name the canonical winner.</para>
    ///
    /// <para><b>Only the reply is held.</b> Commit-marker fan-out to peers, the leader's local
    /// applies, the commit-frontier advance and follower delivery all proceed exactly as they do
    /// now. Holding the executor turn instead would model a stalled leader, which is a different
    /// (and already testable) fault.</para>
    ///
    /// <para><paramref name="onHeld"/> is invoked <b>off</b> the completing turn and must not be
    /// awaited by the partition path: act on the node from your own thread. An exception thrown by
    /// it is logged and the reply is released. Registration is per partition; a second registration
    /// replaces the first and releases everything the first held. A held reply is released
    /// automatically when the returned handle is disposed, when the partition stops, or when the
    /// hold exceeds <see cref="RaftConfiguration.ProposalTimeout"/> (logged at warning). A repeat
    /// success completion for a ticket already held is swallowed, so the single-fsync fast path and
    /// the commit completion produce one hold, not two. A failure for a held ticket discards the
    /// hold and answers the failure.</para>
    ///
    /// <para>Returns a handle that does nothing when the partition is not hosted on this node,
    /// mirroring <see cref="AcquireRetentionHold"/>. Disposing is idempotent.</para>
    /// </summary>
    /// <remarks>
    /// For deterministic tests only. Not a production API for delaying replies, and never reachable
    /// through REST, gRPC, discovery or server routes.
    /// </remarks>
    [EditorBrowsable(EditorBrowsableState.Never)]
    public IDisposable HoldCommittedProposalRepliesForTesting(
        int partitionId,
        Action<HeldProposalReply> onHeld);

    /// <summary>
    /// Test hook that suspends a follower-side snapshot install at a chosen point in its ordering,
    /// so a test can observe or act while a snapshot is <b>half-installed</b> on this node.
    ///
    /// <para>The gate is awaited <b>inline on the partition executor turn</b> — unlike the reply
    /// hold, freezing the operation mid-way is the entire point — and is bounded by
    /// <see cref="RaftConfiguration.LeadershipBarrierTimeout"/>. On expiry, or if the gate throws,
    /// the install fails with <see cref="RaftOperationStatus.Errored"/>, the phase is logged, and
    /// the sender retries the whole snapshot exactly as it does for any other install failure. A
    /// test gate never wedges a partition.</para>
    ///
    /// <para>The gate does not change the ordering: it runs strictly between the install's steps,
    /// and the import → durable-boundary → cursor sequence, the retain/truncate decision and every
    /// early return stay as they are. The idempotent re-install short-circuit never reaches those
    /// steps, so it does not fire the gate.</para>
    ///
    /// <para>Registration is per partition; a second registration replaces the first. Disposing the
    /// returned handle removes the gate; an install currently suspended on it is released by its own
    /// bound. Returns a handle that does nothing when the partition is not hosted on this node.</para>
    /// </summary>
    /// <remarks>
    /// For deterministic tests only. Not a production API for driving snapshot installs, and never
    /// reachable through REST, gRPC, discovery or server routes.
    /// </remarks>
    [EditorBrowsable(EditorBrowsableState.Never)]
    public IDisposable SetSnapshotInstallGateForTesting(
        int partitionId,
        SnapshotInstallPhase phase,
        Func<SnapshotInstallSignal, ValueTask> gate);

    /// <summary>
    /// Test hook that stops delivering committed entries to the consumer on this node, so entries
    /// stay pending in the log. Replication, acks, the commit frontier and elections are unaffected:
    /// the entries are committed and durable here, and only the consumer has not seen them.
    ///
    /// <para><b>The node advertises no progress it did not make.</b> Delivery and the applied cursor
    /// are held together, so anything derived from the cursor — read-index confirmation, compaction
    /// fences, backfill progress — reflects the paused position. A hook that let a node claim
    /// progress it did not make would produce a test cell that proves nothing.</para>
    ///
    /// <para>One consequence follows from that honesty rather than from the hook: a node whose
    /// applies are held cannot prove its consumer projection covers the committed prefix, so if it
    /// is holding an unpublished promotion the barrier reverts and it stays a follower. Hold applies
    /// on a settled node, not on one mid-promotion.</para>
    ///
    /// <para>Cleared when the partition stops. Returns
    /// <see cref="RaftOperationStatus.Errored"/> when the node has not joined, is not initialized,
    /// or does not host the partition.</para>
    /// </summary>
    /// <remarks>For deterministic tests only; never reachable through a network transport.</remarks>
    [EditorBrowsable(EditorBrowsableState.Never)]
    public Task<RaftOperationStatus> HoldConsumerAppliesForTesting(
        int partitionId,
        CancellationToken cancellationToken = default);

    /// <summary>
    /// Test hook that resumes consumer delivery, draining what accumulated in log id order.
    /// Idempotent, and exactly-once: the applied cursor is the guard, so a snapshot installed while
    /// applies were held (which seeds the cursor at its boundary) is never re-delivered.
    /// </summary>
    /// <remarks>For deterministic tests only; never reachable through a network transport.</remarks>
    [EditorBrowsable(EditorBrowsableState.Never)]
    public Task<RaftOperationStatus> ResumeConsumerAppliesForTesting(
        int partitionId,
        CancellationToken cancellationToken = default);

    /// <summary>
    /// Creates a new partition. Leader-only. Idempotent: if the partition already exists
    /// with Active state, returns its current generation without mutating the map.
    /// When the committed map already holds <see cref="RaftConfiguration.MaxPartitions"/>
    /// partitions, a new entry is refused with <see cref="RaftOperationStatus.PartitionLimitReached"/>:
    /// nothing is proposed and the id is not spent, so the caller may use it again once a slot frees.
    /// Throws <see cref="RaftException"/> if <paramref name="partitionId"/> is the system
    /// partition (id 0); P0 is permanently protected and can never be created, removed,
    /// split, or merged.
    /// </summary>
    public Task<RaftPartitionLifecycleResult> CreatePartitionAsync(
        int partitionId,
        RaftRoutingMode mode = RaftRoutingMode.Unrouted,
        (int start, int end)? hashRange = null,
        CancellationToken ct = default);

    /// <summary>
    /// Removes a partition. Leader-only. Idempotent: if the partition is already in
    /// the Removed state, re-attempts WAL reclamation and returns Success.
    /// Throws <see cref="RaftException"/> if <paramref name="partitionId"/> is the system
    /// partition (id 0); P0 is permanently protected and can never be created, removed,
    /// split, or merged.
    /// </summary>
    public Task<RaftPartitionLifecycleResult> RemovePartitionAsync(
        int partitionId,
        CancellationToken ct = default);

    /// <summary>
    /// Splits <paramref name="sourcePartitionId"/> into two partitions using the
    /// two-phase (Prepare → Commit) protocol. Leader-only.
    /// <para>
    /// Pass <paramref name="targetPartitionId"/> = 0 to let the coordinator
    /// auto-assign the next available id. The <paramref name="plan"/> controls the
    /// hash boundary and routing mode; <see cref="RaftSplitPlan.HashBoundary"/> = null
    /// computes the midpoint automatically.
    /// </para>
    /// <para>
    /// A split adds a partition, so it answers <see cref="RaftOperationStatus.PartitionLimitReached"/>
    /// at <see cref="RaftConfiguration.MaxPartitions"/>, with the map unchanged.
    /// </para>
    /// </summary>
    public Task<RaftPartitionLifecycleResult> SplitPartitionAsync(
        int sourcePartitionId,
        int targetPartitionId = 0,
        RaftSplitPlan? plan = null,
        CancellationToken ct = default);

    /// <summary>
    /// Merges two adjacent partitions into one, absorbing <paramref name="sourcePartitionId"/>
    /// into <paramref name="survivorPartitionId"/>.
    /// <para>
    /// The caller must be the leader of both partitions and of the system partition, which commits
    /// the map change. The source partition enters <c>Draining</c> state in Phase 1, then is removed
    /// and its WAL deleted in Phase 2. The survivor absorbs the source's hash range but no state:
    /// <see cref="IRaftStateMachineTransfer"/> does not run on a merge, so the application must move
    /// the state before it merges.
    /// </para>
    /// </summary>
    public Task<RaftPartitionLifecycleResult> MergePartitionsAsync(
        int survivorPartitionId,
        int sourcePartitionId,
        RaftMergePlan? plan = null,
        CancellationToken ct = default);

    /// <summary>
    /// Returns the committed generation for the given partition, or 0 if it does not exist.
    /// Reads from the in-memory partition dictionary — no WAL I/O.
    /// </summary>
    public long GetPartitionGeneration(int partitionId);

    /// <summary>
    /// The current Raft term of <paramref name="partitionId"/> on this node, or -1 when this node
    /// does not host the partition. Readable from any thread; the value is at most one executor
    /// write behind the authoritative term.
    /// <para>This is the fence input for <c>ReplicateLogs(..., expectedTerm)</c> and
    /// <see cref="RaftProposalEntry.ExpectedTerm"/>: read it once, alongside the leadership check
    /// that admits the belief-only work (<see cref="AmILeaderQuick"/> or
    /// <see cref="ConfirmLeadershipAsync"/>), and stamp the resulting proposal with it. The
    /// executor compares the stamp with the authoritative term before accepting, so a stale read
    /// here costs a <see cref="Data.RaftOperationStatus.TermMismatch"/> refusal, never a write
    /// admitted under a leadership that ended. The term alone is not a leadership proof — a
    /// follower has a term too — which is why the fence is combined with the leader check on the
    /// executor, where <see cref="Data.RaftOperationStatus.NodeIsNotLeader"/> is answered first.</para>
    /// </summary>
    public long GetPartitionTerm(int partitionId);

    /// <summary>
    /// The storage verdict for <paramref name="partitionId"/> on this node, or <see langword="null"/>
    /// when the partition is not hosted here. Meant for the host's readiness probe: a partition whose
    /// <see cref="RaftPartitionStorageHealth.State"/> is anything but
    /// <see cref="RaftPartitionStorageState.Healthy"/> or <see cref="RaftPartitionStorageState.Restoring"/>
    /// has refused to serve from damaged or incomplete storage — its log lost entries it had
    /// acknowledged, its application store fell behind the WAL's compaction floor, its storage engine
    /// fail-stopped on a corruption, or its restore failed — and the host should report it not ready
    /// (and an operator should look at the Critical line that names the evidence). The engine-level
    /// verdict is also readable directly from <see cref="WAL.IWAL.GetFailStopReason"/> on
    /// <see cref="WalAdapter"/>. Cheap and safe from any thread; may be one transition stale.
    /// <para>A default member (answering <see langword="null"/>, "not hosted") so hosts and test
    /// doubles that implement this interface themselves keep compiling; <see cref="RaftManager"/>
    /// overrides it.</para>
    /// </summary>
    public RaftPartitionStorageHealth? GetPartitionStorageHealth(int partitionId) => null;

    /// <summary>
    /// The leadership view of <paramref name="partitionId"/> on this node — whether this node leads
    /// it, and how long it has been without a leader — or <see langword="null"/> when the partition
    /// is not hosted here. Meant for the host's readiness probe: a node on the minority side of a
    /// network split keeps answering, but its partitions cannot elect, and writes through it wait
    /// out their timeouts. <see cref="RaftPartitionLeaderStatus.LeaderlessForLong"/> is the verdict
    /// to put in the probe; it uses the same threshold as the election path's leaderless Warning
    /// logs, <c>3 × <see cref="RaftConfiguration.EndElectionTimeout"/></c>.
    /// <para><see cref="GetPartitionLeaderHint"/> does not answer this question: it is this node's
    /// last leader belief, and on the minority side no election succeeds, so the term does not
    /// change and the belief stays on a node that is gone.</para>
    /// <para><b>Leaders on the minority side.</b> With <see cref="RaftConfiguration.EnableCheckQuorum"/>
    /// on (the default) a leader that loses its majority steps down within
    /// <see cref="RaftConfiguration.CheckQuorumWindow"/>, and the leaderless period starts at the
    /// step-down. With check-quorum off, such a leader keeps its role and reads
    /// <see cref="RaftPartitionLeaderStatus.IsLeader"/> = <see langword="true"/> and
    /// <see cref="RaftPartitionLeaderStatus.LeaderlessMs"/> = 0, so this read cannot see it.</para>
    /// <para><b>Quiesced followers.</b> A quiesced follower takes its leader as present while SWIM
    /// reports the leader's node Alive, because the leader suppresses heartbeats by design. It
    /// reads 0 in that state, and its period starts when it leaves quiescence to challenge.</para>
    /// <para>Computed at read time from the monotonic tick source. Cheap and safe from any thread;
    /// it does not wait for the partition executor, and it can be one transition stale.</para>
    /// <para>A default member (answering <see langword="null"/>, "not hosted") so hosts and test
    /// doubles that implement this interface themselves keep compiling; <see cref="RaftManager"/>
    /// overrides it.</para>
    /// </summary>
    public RaftPartitionLeaderStatus? GetPartitionLeaderStatus(int partitionId) => null;

    /// <summary>
    /// Returns whether the given partition is materialized on this node — i.e. whether the
    /// per-partition APIs (<see cref="AmILeader"/>, <see cref="WaitForLeader"/>,
    /// <see cref="ReplicateLogs(int,string,byte[],bool,long,CancellationToken)"/>, …) can run
    /// locally instead of raising <see cref="PartitionNotHostedException"/>. Under replica
    /// placement "not hosted here" is the common case for most partitions on most nodes.
    /// <para>Reads the same materialized-partition dictionary those APIs resolve through, so a
    /// <see langword="true"/> is authoritative at read time — unlike
    /// <see cref="GetPartitionReplicas"/>, which reflects the <i>committed map</i> and can
    /// disagree in the window between a map commit and the coordinator materializing (or
    /// stopping) the partition locally. Hosting can still change right after the call (a replica
    /// move can un-host the range), so this predicate is a routing fast-path, not a correctness
    /// gate: callers must keep treating <see cref="PartitionNotHostedException"/> as the
    /// retryable, authoritative answer.</para>
    /// </summary>
    public bool HostsPartition(int partitionId);

    /// <summary>
    /// Returns the committed replica set of the given partition for consumer-side routing:
    /// which nodes host the range and each replica's role. An <b>empty list means legacy full
    /// replication</b> — every roster voter hosts the range (also returned for unknown
    /// partitions). Consumers should cache the set keyed by the range's generation and refresh
    /// on <see cref="OnPartitionMapChanged"/> or a <see cref="Data.RaftOperationStatus.PartitionMoved"/>
    /// rejection — the same fence discipline that guards split/merge cutovers.
    /// </summary>
    public IReadOnlyList<System.RaftReplica> GetPartitionReplicas(int partitionId);

    /// <summary>
    /// Best-effort hint for which endpoint currently leads the given partition, answerable even
    /// for a partition this node does not host. <see cref="GetPartitionReplicas"/> says who
    /// <i>hosts</i> a range; this says who <i>leads</i> it, so a non-replica node can forward an
    /// operation straight to the leader (one hop) instead of routing blind through an arbitrary
    /// voter and letting it re-forward (two hops).
    /// <para>For a locally hosted partition the answer is this node's own leader belief. Otherwise
    /// it is reduced from gossiped <c>NodeLoadReport</c>s — each node advertises the partitions it
    /// believes it leads — taking the newest fresh claim
    /// (within <see cref="RaftConfiguration.LeaderBalancerReportTtl"/>).</para>
    /// <para><b>Contractually best-effort, never a correctness gate.</b> Returns
    /// <see langword="null"/> when nothing is known — including when load-report gossip is off
    /// (see <see cref="RaftConfiguration.LoadReportsEnabled"/>: on whenever the leader balancer,
    /// the placement rebalancer, a non-zero replication factor, or the explicit
    /// <see cref="RaftConfiguration.EnableLoadReports"/> opt-in is set). Gossip is random
    /// fan-out, so the view is partial and lagging: the hint may be stale or wrong, and a
    /// <see langword="null"/> does not mean the partition has no leader. Receivers re-check
    /// leadership on every forwarded operation anyway; use the hint to pick the first target and
    /// fall back to the replica set when it misses.</para>
    /// </summary>
    public string? GetPartitionLeaderHint(int partitionId);

    /// <summary>
    /// Returns the effective replication factor for the partition: its per-range override when
    /// set, otherwise <see cref="RaftConfiguration.ReplicationFactor"/>. 0 means full
    /// replication (every roster voter hosts the range).
    /// </summary>
    public int GetEffectiveReplicationFactor(int partitionId);

    /// <summary>
    /// Partition ids of the <see cref="RaftPartitionState.Active"/> ranges whose replica set is
    /// empty while their effective replication factor is above 0: ranges that still run legacy
    /// full replication (every roster voter hosts them, and every node that joins adds one more
    /// copy) and wait for the P0 placement pass to assign them a replica set. The pass assigns one
    /// only when <see cref="RaftConfiguration.EnablePlacementRebalancer"/> is on; with it off this
    /// list is the operator's signal that growing the cluster adds copies instead of spreading
    /// data. Empty for a fully placed cluster, and for
    /// <see cref="RaftConfiguration.ReplicationFactor"/> 0 without per-range overrides (full
    /// replication by choice). Computed from the committed map on every call.
    /// </summary>
    public IReadOnlyList<int> GetPartitionsAwaitingPlacement()
    {
        List<int> awaiting = [];
        foreach (RaftPartitionRange range in GetPartitionMap())
        {
            if (range.State == RaftPartitionState.Active && range.Replicas.Count == 0 &&
                GetEffectiveReplicationFactor(range.PartitionId) > 0)
                awaiting.Add(range.PartitionId);
        }

        return awaiting;
    }

    /// <summary>
    /// Commits a per-range replication-factor override (0 clears it, inheriting the global
    /// configuration). Leader-only (P0). The change adjusts the target only — the placement
    /// controller moves replicas toward it on subsequent passes when
    /// <see cref="RaftConfiguration.EnablePlacementRebalancer"/> is on. Deliberately does not
    /// bump the range's generation: routing is unchanged until replicas actually move, so
    /// consumer fences stay valid.
    /// </summary>
    public Task<Data.RaftPartitionLifecycleResult> SetReplicationFactorAsync(
        int partitionId,
        int replicationFactor,
        CancellationToken ct = default);

    /// <summary>
    /// Returns the EWMA rate of <c>ReplicateLogs</c> operations per second for
    /// <paramref name="partitionId"/>, as measured by whichever node currently leads it.
    /// <para>
    /// <b>Path-not-label:</b> the signal is keyed on request type, not node role —
    /// only <c>ReplicateLogs</c> ops (leader-side write path) contribute; follower-replay
    /// <c>AppendLogs</c> and maintenance ops do not. A value of 0 on a follower node for a
    /// partition it does not lead is therefore normal, not an error.
    /// </para>
    /// <para>
    /// <b>Local fast-path:</b> when this node leads <paramref name="partitionId"/>, the
    /// value is read directly from the in-process executor accumulator — no gossip lag.
    /// </para>
    /// <para>
    /// <b>Remote path:</b> when a peer leads the partition, the value is read from the
    /// most-recently-received gossip load report emitted by that peer. The result may
    /// trail the true rate by one <see cref="RaftConfiguration.GossipInterval"/> or more: reports go to
    /// <see cref="RaftConfiguration.GossipFanout"/> random peers and are not forwarded.
    /// </para>
    /// <para>
    /// <b>Sentinel:</b> returns <c>0</c> when the local node does not lead the partition and
    /// no gossip report from the current leader has been received yet, or when
    /// <paramref name="partitionId"/> is unknown. A <c>0</c> return is therefore ambiguous
    /// between "genuinely idle" and "not yet seen" — callers that need to distinguish the
    /// two should gate on whether a report from the leader exists at all.
    /// </para>
    /// </summary>
    public double GetPartitionLogOpsPerSecond(int partitionId);

    /// <summary>
    /// Returns the number of WAL write operations queued for <paramref name="partitionId"/> in
    /// the shared <see cref="FairWalScheduler"/> fsync group at the time of the call. This is an
    /// advisory saturation signal: when <see cref="GetPartitionLogOpsPerSecond"/> plateaus while
    /// this value rises and stays positive, the partition is fsync-bound.
    /// <para>
    /// <b>Local fast-path:</b> when this node leads <paramref name="partitionId"/>, the value is
    /// read directly from the in-process WAL scheduler — no gossip lag.
    /// </para>
    /// <para>
    /// <b>Remote path:</b> when a peer leads the partition, the value is read from the
    /// most-recently-received gossip load report emitted by that peer. The result may trail the
    /// true depth by one <see cref="RaftConfiguration.GossipInterval"/> or more: reports go to
    /// <see cref="RaftConfiguration.GossipFanout"/> random peers and are not forwarded.
    /// </para>
    /// <para>
    /// <b>Sentinel:</b> returns <c>0</c> when the local node does not lead the partition and
    /// no gossip report from the current leader has been received yet, or when
    /// <paramref name="partitionId"/> is unknown.
    /// </para>
    /// </summary>
    public int GetPartitionWalQueueDepth(int partitionId);

    /// <summary>
    /// Returns the EWMA enqueue-to-durable commit-wait latency in milliseconds for
    /// <paramref name="partitionId"/>. This is the most direct per-partition fsync-pressure
    /// signal: it rises under WAL saturation even when <see cref="GetPartitionWalQueueDepth"/>
    /// is coarse (e.g. large batches drain the queue quickly between samples).
    /// <para>
    /// <b>Local fast-path:</b> when this node leads <paramref name="partitionId"/>, the value
    /// is read directly from the in-process WAL scheduler — no gossip lag.
    /// </para>
    /// <para>
    /// <b>Remote path:</b> when a peer leads the partition, the value is read from the
    /// most-recently-received gossip load report. The result may trail by one
    /// <see cref="RaftConfiguration.GossipInterval"/> or more: reports go to
    /// <see cref="RaftConfiguration.GossipFanout"/> random peers and are not forwarded.
    /// </para>
    /// <para>
    /// <b>Sentinel:</b> returns <c>0</c> when the local node does not lead the partition and
    /// no gossip report from the current leader has been received yet, or when
    /// <paramref name="partitionId"/> is unknown.
    /// </para>
    /// </summary>
    public double GetPartitionCommitWaitMs(int partitionId);

    /// <summary>
    /// Returns a snapshot of the current partition map.
    /// The returned list is a copy; mutating it does not affect the manager.
    /// </summary>
    public IReadOnlyList<RaftPartitionRange> GetPartitionMap();

    /// <summary>
    /// The lowest partition id that has never been allocated: one past the highest id present in the
    /// committed partition map in <b>any</b> lifecycle state, tombstones included, and one past the
    /// map's committed floor (<see cref="RaftPartitionMap.HighestPartitionIdEver"/>). A removed
    /// partition keeps its entry forever and can never be recreated, so an allocator must skip its
    /// id — even though <see cref="GetPartitionMap"/>, whose callers route, place and back up, stops
    /// reporting it. The floor keeps an id spent even when its tombstone is no longer in the map.
    /// Never returns the system partition id.
    /// <para>
    /// Advisory, not a reservation: nothing is claimed here, concurrent callers get the same answer,
    /// and <see cref="CreatePartitionAsync"/> remains the arbiter of who gets the id.
    /// </para>
    /// </summary>
    public int GetNextAvailablePartitionId() => RaftPartitionMap.NextAvailablePartitionId(GetPartitionMap());

    /// <summary>
    /// Returns the correct partition id according to the partition key
    /// </summary>
    /// <param name="partitionKey"></param>
    /// <returns></returns>
    public int GetPartitionKey(string partitionKey);

    /// <summary>
    /// Returns the correct partition id according to a prefix key
    /// </summary>
    /// <param name="prefixPartitionKey"></param>
    /// <returns></returns>
    public int GetPrefixPartitionKey(string prefixPartitionKey);

    /// <summary>
    /// Registers an optional <see cref="IRaftStateMachineTransfer"/> implementation that the
    /// split coordinator will use as the primary data-transfer path during
    /// <see cref="SplitPartitionAsync"/>. When an implementation is registered, the coordinator
    /// calls <see cref="IRaftStateMachineTransfer.ExportRange"/> on the source partition and
    /// <see cref="IRaftStateMachineTransfer.ImportRange"/> on the target partition, then
    /// replicates a checkpoint into the target partition's log so all replicas converge.
    /// <para>
    /// If no implementation is registered (or <paramref name="transfer"/> is null), the
    /// coordinator falls back to the log-shipping path: the caller is responsible for moving
    /// data from source to target via <see cref="ReplicateLogs"/> before committing Phase 2.
    /// </para>
    /// Safe to call at any time, including before <see cref="JoinCluster"/>.
    /// The registration is not replicated — each node must register independently.
    /// </summary>
    void RegisterStateMachineTransfer(IRaftStateMachineTransfer? transfer);

    /// <summary>
    /// Registers an optional <see cref="IRaftSystemStateTransfer"/> implementation that Kommander
    /// will use to repair a system-partition (id 0) follower that has fallen below the WAL
    /// compaction floor.  When registered, the leader calls
    /// <see cref="IRaftSystemStateTransfer.ExportPartitionState"/> and ships the blob to the
    /// lagging follower, which installs it via
    /// <see cref="IRaftSystemStateTransfer.ImportPartitionState"/> and resumes log replication
    /// from the snapshot index.
    /// <para>
    /// Distinct from <see cref="RegisterStateMachineTransfer"/>, which covers key-range splits
    /// and merges.  Both may be registered simultaneously without conflict.
    /// </para>
    /// Pass <see langword="null"/> to clear a previously registered transfer.
    /// Safe to call at any time, including before <see cref="JoinCluster"/>.
    /// The registration is not replicated — each node must register independently.
    /// </summary>
    void RegisterSystemStateTransfer(IRaftSystemStateTransfer? transfer);

    /// <summary>
    /// Registers an optional <see cref="IRaftPartitionStateTransfer"/> implementation that
    /// Kommander will use to repair a <em>user data partition</em> follower that has fallen below
    /// the WAL compaction floor: the leader calls
    /// <see cref="IRaftPartitionStateTransfer.ExportPartitionState"/> and ships the blob to the
    /// lagging follower, which installs it via
    /// <see cref="IRaftPartitionStateTransfer.ImportPartitionState"/> and resumes log replication
    /// from the snapshot index. This is the primary seeding path under replica placement — a
    /// freshly added replica whose range's WAL is already compacted can only catch up this way.
    /// <para>
    /// Distinct from <see cref="RegisterStateMachineTransfer"/> (key-range slices for
    /// split/merge) and <see cref="RegisterSystemStateTransfer"/> (the system partition, id 0);
    /// all three may be registered simultaneously. When this transfer is <em>not</em> registered,
    /// the catch-up path falls back to <see cref="IRaftStateMachineTransfer.ExportRange"/> with a
    /// boundless plan (legacy behaviour). Every node that can host or lead user partitions must
    /// register it — the sender needs the export and the receiver needs the import.
    /// </para>
    /// Pass <see langword="null"/> to clear a previously registered transfer.
    /// Safe to call at any time, including before <see cref="JoinCluster"/>.
    /// The registration is not replicated — each node must register independently.
    /// </summary>
    void RegisterPartitionStateTransfer(IRaftPartitionStateTransfer? transfer);
}
