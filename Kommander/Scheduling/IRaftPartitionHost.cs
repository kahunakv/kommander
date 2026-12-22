
using Kommander.Data;
using Kommander.Gossip;
using Kommander.System;
using Kommander.Time;

namespace Kommander.Scheduling;

/// <summary>
/// Cluster and runtime services required by <see cref="RaftPartitionStateMachine"/>.
/// Abstracts <see cref="RaftManager"/> and partition metadata so the state machine
/// has no actor dependency.
/// </summary>
public interface IRaftPartitionHost
{
    int PartitionId { get; }

    string Leader { get; set; }

    string LocalEndpoint { get; }

    int LocalNodeId { get; }

    /// <summary>
    /// The local node's role in the committed membership roster.
    /// Returns <see cref="ClusterMemberRole.Voter"/> when no roster exists yet (pre-seed fallback).
    /// <para>
    /// The campaign gates suppress elections and pre-votes whenever this is not Voter — which
    /// now includes a committed <see cref="ClusterMemberRole.Leaving"/> during a decommission
    /// drain, not only the local teardown latch. A draining node therefore keeps any leaderships
    /// it already holds (the gates are campaign-only) but cannot win new ones until the drain
    /// completes or rolls back.
    /// </para>
    /// </summary>
    ClusterMemberRole LocalRole { get; }

    /// <summary>
    /// Returns true if <paramref name="endpoint"/> is a committed <see cref="ClusterMemberRole.Voter"/>
    /// in the current roster. Always returns true when no roster has been seeded yet (pre-seed fallback).
    /// </summary>
    bool IsVoter(string endpoint);

    /// <summary>
    /// Returns true if <paramref name="endpoint"/> is a committed member of the roster in <b>any</b> role
    /// (voter or learner). Always returns true when no roster has been seeded yet (pre-seed fallback).
    /// <para>
    /// Used to fence inbound leadership-perturbing RPCs (AppendLogs leader adoption, StepDownNotice,
    /// TransferLeadership, Handshake) against endpoints that are reachable through the transport but were
    /// never admitted to membership: such an endpoint must not be able to churn an established partition's
    /// leadership. Deliberately role-agnostic (unlike <see cref="IsVoter"/>) so a follower whose roster
    /// briefly lags a member's promotion/demotion does not reject a legitimate peer. Defaults to
    /// <see langword="true"/> so unit-test hosts that predate membership are unaffected; only
    /// <c>RaftManager</c>'s adapter consults the real roster.
    /// </para>
    /// </summary>
    bool IsMember(string endpoint) => true;

    /// <summary>
    /// Returns the serialized system-configuration snapshot (<c>RaftSystemCheckpointSnapshot</c>)
    /// to embed in a P0 checkpoint proposal, or <c>null</c> when no configuration exists yet.
    /// Only consulted for the system partition. Carrying the roster and partition map inside the
    /// checkpoint is what keeps them durable across WAL compaction: replay starts at the last
    /// checkpoint, so config records below it would otherwise be unrecoverable after restart.
    /// Defaults to <see langword="null"/> (payload-free checkpoint) so unit-test hosts that
    /// predate membership are unaffected; only <c>RaftManager</c>'s adapter consults the real
    /// coordinator state.
    /// </summary>
    byte[]? GetSystemCheckpointPayload() => null;

    RaftConfiguration Configuration { get; }

    HybridLogicalClock HybridLogicalClock { get; }

    /// <summary>
    /// A monotonically non-decreasing local timestamp in <see cref="global::System.Diagnostics.Stopwatch"/> ticks,
    /// used <b>only</b> to measure elapsed local durations for the election / heartbeat / voting / quiesce
    /// timers. Unlike <see cref="HybridLogicalClock"/> it is never advanced by a remote peer's
    /// timestamp, so a follower's election timeout cannot be frozen for the duration of a leader's clock
    /// skew — the liveness bug that HLC subtraction caused. It is <b>not</b> comparable across nodes and
    /// must never be used for event ordering or log identity; HLC remains the authority there.
    /// <para>The default returns the process-wide monotonic clock; test hosts override it to drive time
    /// deterministically (e.g. to simulate real local elapsed time after a far-future heartbeat).</para>
    /// </summary>
    long GetMonotonicTimestamp() => global::System.Diagnostics.Stopwatch.GetTimestamp();

    IReadOnlyList<RaftNode> Nodes { get; }

    /// <summary>
    /// True once this node has completed at least one node-discovery pass (the first
    /// <c>UpdateNodes</c>), so an empty <see cref="Nodes"/> can be trusted to mean "genuinely a
    /// single-node cluster" rather than "peers not loaded yet". A partition must not take the
    /// single-node self-election fast-path (<c>Nodes.Count == 0</c> ⇒ become leader) while this is
    /// <see langword="false"/>: a seed-joining node starts with an empty <see cref="Nodes"/> until
    /// discovery runs, and self-electing in that window makes it usurp the existing cluster's P0
    /// leadership with an empty log — the join then deadlocks because the usurper has no partition
    /// map to serve. Defaults to <see langword="true"/> so unit-test hosts (which wire a fixed node
    /// set up front) are unaffected; only <c>RaftManager</c> gates on real discovery.
    /// </summary>
    bool InitialNodesDiscovered => true;

    HLCTimestamp GetLastNodeActivity(string endpoint, int partitionId);

    /// <summary>
    /// The local monotonic tick at which activity from <paramref name="endpoint"/> on
    /// <paramref name="partitionId"/> was last recorded, or 0 when it was never heard. Elapsed-time
    /// freshness gates (the election back-off "heard from the leader recently" checks) must measure
    /// against this tick, never subtract <see cref="GetLastNodeActivity(string,int)"/> HLC values:
    /// an HLC absorbed from a skewed peer freezes the subtraction at zero for the whole skew and
    /// can block failover. Defaults to 0 ("never heard") so test hosts without an activity store
    /// conservatively allow campaigning.
    /// </summary>
    long GetLastNodeActivityTicks(string endpoint, int partitionId) => 0;

    void UpdateLastNodeActivity(string endpoint, int partitionId, HLCTimestamp timestamp);

    void EnqueueResponse(string endpoint, RaftResponderRequest request);

    /// <summary>
    /// True when the outbound transport queue for <paramref name="endpoint"/> holds more queued
    /// log-payload bytes than <see cref="RaftConfiguration.MaxOutboundQueueBytesPerPeer"/> allows.
    /// The backfill sender checks this before reading a batch from the WAL: a peer that is not
    /// draining its queue gains nothing from another batch, and reading one per heartbeat is how a
    /// paused follower exhausted the leader's heap in the Caraxes run Q soak. Defaults to
    /// <see langword="false"/> so unit-test hosts without a real transport are unaffected.
    /// </summary>
    bool IsOutboundQueueSaturated(string endpoint) => false;

    Task InvokeLeaderChanged(int partitionId, string leader);

    /// <summary>
    /// Raises <see cref="IRaft.OnLeadershipLost"/> for a leadership stint of this node that ended
    /// in <paramref name="term"/>. Called from the executor thread by the state machine, which
    /// takes the pending loss recorded by <see cref="RaftPartitionCoreState.NodeState"/> on every
    /// Leader → non-Leader transition. Defaults to a no-op so test hosts need not implement it.
    /// </summary>
    Task InvokeLeadershipLost(int partitionId, long term) => Task.CompletedTask;

    Task<bool> InvokeReplicationReceived(int partitionId, RaftLog log);

    Task<bool> InvokeSystemReplicationReceived(int partitionId, RaftLog log);

    void InvokeReplicationError(int partitionId, RaftLog log);

    /// <summary>
    /// Whether commit-acknowledgement observations should be emitted. False in production (the default), so
    /// the commit path builds and forwards no observation list; a test attaches a subscriber to enable it.
    /// </summary>
    bool CommitAckObservationEnabled => false;

    /// <summary>
    /// Reports the acknowledgements that carried a proposal to commit quorum (one per acknowledging node,
    /// including the leader). Default no-op; only invoked when <see cref="CommitAckObservationEnabled"/> is
    /// true. Used by the chaos harness to feed its live quorum-discipline invariant.
    /// </summary>
    void ObserveCommitAcks(IReadOnlyList<Data.RaftCommitAckObservation> acks) { }

    /// <summary>
    /// Returns the registered <see cref="IRaftStateMachineTransfer"/> for snapshot-based catch-up,
    /// or <see langword="null"/> when none has been registered.  The state machine uses this to
    /// determine whether a compacted follower can be recovered via snapshot transfer.
    /// </summary>
    IRaftStateMachineTransfer? StateMachineTransfer { get; }

    /// <summary>
    /// Returns the registered <see cref="IRaftSystemStateTransfer"/> for whole-partition
    /// state snapshots on the system partition (id 0), or <see langword="null"/> when none has
    /// been registered.  The state machine checks this to decide whether a below-floor P0
    /// follower can be repaired via a full-state export rather than individual log entries.
    /// </summary>
    IRaftSystemStateTransfer? SystemStateTransfer { get; }

    /// <summary>
    /// Returns the registered <see cref="IRaftPartitionStateTransfer"/> for whole-partition state
    /// snapshots on user data partitions, or <see langword="null"/> when none has been
    /// registered. When present, the catch-up snapshot path prefers it over
    /// <see cref="StateMachineTransfer"/> and stamps transfers
    /// <see cref="Data.SnapshotKind.PartitionState"/>. Default implementation returns
    /// <see langword="null"/> so existing test hosts keep compiling; the production adapter
    /// overrides it.
    /// </summary>
    IRaftPartitionStateTransfer? PartitionStateTransfer => null;

    /// <summary>
    /// Sends a snapshot to <paramref name="node"/> on behalf of the partition leader.
    /// Wraps the active <see cref="Kommander.Communication.ICommunication"/> so the state machine
    /// does not need a direct reference to the transport layer.
    /// </summary>
    Task<SnapshotResponse> SendInstallSnapshotAsync(RaftNode node, SnapshotRequest request, CancellationToken ct);

    /// <summary>
    /// True once the node that hosts this partition has been disposed. Background work done on the
    /// partition's behalf that waits on something outside it — a snapshot transfer waiting for a
    /// follower's install — checks it and ends, instead of polling on behalf of a node that no
    /// longer exists. Defaults to <see langword="false"/> for test hosts, which have no lifetime.
    /// </summary>
    bool IsStopped => false;

    /// <summary>
    /// True while this node must not lead because its wall clock is out of line with a majority of the
    /// voters (<see cref="Kommander.Time.ClockOffsetMonitor.OutOfLine"/>). A leader reads it on its tick
    /// and steps down; the election coordinator and the transfer receive path read it as a gate on
    /// candidacy. Defaults to <see langword="false"/> for test hosts, which have no peers to measure.
    /// </summary>
    bool IsClockOutOfLine => false;

    /// <summary>
    /// True while this node accepts peer timestamps above <see cref="RaftConfiguration.MaxClockOffset"/>,
    /// because its own log put its clock past the limit
    /// (<see cref="Kommander.Time.ClockOffsetMonitor.IsLimitSuspended"/>). Defaults to
    /// <see langword="false"/> for test hosts.
    /// </summary>
    bool IsClockLimitSuspended => false;

    /// <summary>
    /// True when the clock of <paramref name="endpoint"/> keeps it from leading under
    /// <see cref="RaftConfiguration.MaxClockOffset"/>
    /// (<see cref="Kommander.Time.ClockOffsetMonitor.CannotLeadUnderLimit"/>). A leader does not hand a
    /// partition to such a node: it steps down before the target answers, and the other voters would
    /// refuse the target.
    /// </summary>
    bool PeerClockForbidsLeading(string endpoint) => false;

    /// <summary>
    /// Reports one message refused by <see cref="Kommander.Consensus.PeerClockFence"/>, for the rate
    /// limited log of the node. The counter is recorded by the fence itself.
    /// </summary>
    void NoteClockRefusal(string endpoint, string messageType, long leadMs) { }

    /// <summary>
    /// Asks <paramref name="node"/> what became of a snapshot install on this partition
    /// (<paramref name="query"/> is a <see cref="SnapshotRequest.StatusQuery"/> request, not a chunk).
    /// The production adapter sends it over the same transport call as a chunk. The default answers
    /// <see cref="SnapshotInstallOutcome.Rejected"/> with no install named — what a receiver that
    /// predates the query answers — which the sender reads as "nothing known" and proceeds with the
    /// transfer, so a test host that models no receiver needs no implementation.
    /// </summary>
    Task<SnapshotResponse> QuerySnapshotInstallAsync(RaftNode node, SnapshotRequest query, CancellationToken ct) =>
        Task.FromResult(new SnapshotResponse(SnapshotInstallOutcome.Rejected));

    /// <summary>
    /// SWIM failure-detector view of <paramref name="endpoint"/>. Returns
    /// <see cref="MemberLivenessState.Alive"/> for unknown endpoints (same default as
    /// <see cref="Gossip.LivenessTable.GetState"/>). This reflects the SWIM probing result,
    /// not per-partition <c>lastActivity</c> — the two signals are distinct.
    /// </summary>
    MemberLivenessState GetNodeLiveness(string endpoint);

    /// <summary>
    /// Publishes what the leader just learned about one follower's disk from its acknowledgement
    /// (<see cref="RaftFollowerProgress"/>), for lock-free readers outside the executor
    /// (<see cref="IRaft.GetFollowerProgress"/>). Called on the executor thread once per folded
    /// term-valid ack while this node leads the partition. Defaults to a no-op so hosts that predate
    /// the snapshot (unit-test stubs) are unaffected; <c>RaftPartition</c>'s adapter keeps the map.
    /// </summary>
    void PublishFollowerProgress(RaftFollowerProgress progress) { }

    /// <summary>
    /// Discards published follower progress: one peer's when <paramref name="endpoint"/> is given (the
    /// peer left the partition), every peer's when it is <see langword="null"/> (this node stopped
    /// leading, so nothing it recorded describes a leadership that still exists).
    /// </summary>
    void ClearFollowerProgress(string? endpoint) { }

    /// <summary>
    /// The boundary index of the whole-partition snapshot install this node landed within the last
    /// <see cref="RaftConfiguration.BackfillSeededCatchUpGraceCap"/>; 0 when none. Every positional ack
    /// this node sends names it (<see cref="Data.CompleteAppendLogsRequest.SeedIndex"/>; the refusal acks
    /// sent while an install holds the executor name that install instead), so a leader that did not
    /// send the install — the successor of the one that did — keeps the lag it handed this node exempt
    /// from the retention budget. Default 0 for hosts that do not install snapshots (unit-test stubs).
    /// </summary>
    long ReportedInstallIndex => 0;

    /// <summary>
    /// Records that a whole-partition install landed at <paramref name="snapshotIndex"/> on this node,
    /// for <see cref="ReportedInstallIndex"/>. Called on the executor by the installer. Default no-op.
    /// </summary>
    void NoteSnapshotInstalled(long snapshotIndex) { }
}
