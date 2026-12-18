
namespace Kommander.System;

public enum RaftSystemRequestType
{
    LeaderChanged,
    RestoreCompleted,
    ConfigRestored,
    /// <summary>
    /// Delivers the <c>RaftSystemCheckpointSnapshot</c> payload of a restored P0
    /// <c>CommittedCheckpoint</c> entry. The coordinator unpacks every key/value pair into
    /// <c>systemConfiguration</c> before subsequent <see cref="ConfigRestored"/> deltas are
    /// processed, so a replay that starts at a compacted checkpoint still reconstructs the
    /// membership roster and partition map at their checkpoint-time versions.
    /// </summary>
    ConfigCheckpointRestored,
    ConfigReplicated,
    SplitPartition,
    /// <summary>
    /// Phase-2 commit for a split: transitions both source and target from
    /// <see cref="RaftPartitionState.Splitting"/> to <see cref="RaftPartitionState.Active"/>.
    /// Sent by the coordinator to itself after Phase 1 succeeds (AutoCommit path)
    /// or re-enqueued on restart for crash recovery.
    /// </summary>
    SplitPartitionCommit,
    /// <summary>
    /// Phase 1 of a merge: marks the source partition as
    /// <see cref="RaftPartitionState.Draining"/>. Driven by <see cref="RaftMergePlan"/>.
    /// </summary>
    MergePartition,
    /// <summary>
    /// Phase 2 of a merge: absorbs the source range into the survivor, marks the
    /// source as <see cref="RaftPartitionState.Removed"/>, and reclaims its WAL.
    /// Sent by the coordinator to itself after Phase 1 succeeds.
    /// </summary>
    MergePartitionCommit,
    CreatePartition,
    RemovePartition,
    /// <summary>
    /// Test-only sentinel. When the loop processes this it completes the
    /// corresponding <see cref="TaskCompletionSource"/> registered via
    /// <see cref="RaftSystemCoordinator.DrainAsync"/>, letting tests wait for
    /// all previously-enqueued work to finish without a fixed delay.
    /// </summary>
    DrainSentinel,

    /// <summary>
    /// Adds a new node to the committed cluster roster as a <see cref="ClusterMemberRole.Learner"/>.
    /// Rejected if another membership change is in flight or the expected version is stale.
    /// </summary>
    AddMember,

    /// <summary>
    /// Promotes a committed <see cref="ClusterMemberRole.Learner"/> to <see cref="ClusterMemberRole.Voter"/>.
    /// The node enters quorum at the commit point of this entry.
    /// </summary>
    PromoteMember,

    /// <summary>
    /// Removes a node from the committed cluster roster (graceful leave or failure-driven eviction).
    /// Quorum shrinks at the commit point; single-server safety guarantees the remaining
    /// majority can still commit.
    /// </summary>
    RemoveMember,

    /// <summary>
    /// Commits a roster role transition for the decommission drain:
    /// <see cref="ClusterMemberRole.Voter"/> → <see cref="ClusterMemberRole.Leaving"/> starts a
    /// drain (the voter set shrinks by one at the commit point, so this is a real membership
    /// change and obeys the one-at-a-time rule), and the reverse rolls back a drain that timed
    /// out or was cancelled. Only one member may be <c>Leaving</c> at a time — the guard is
    /// roster state, not the in-flight latch, because a drain outlives any single commit window.
    /// Learner promotion stays on <see cref="PromoteMember"/>.
    /// </summary>
    SetMemberRole,

    /// <summary>
    /// Applies a gossiped roster to the local membership cache when its version is
    /// strictly newer than the locally committed version.
    /// This path never writes to the Raft log — it only converges the local cache so
    /// that <c>UpdateNodes</c> and peer routing reflect committed changes that have not
    /// yet been replicated to this node via the normal append-logs path.
    /// </summary>
    ApplyGossipRoster,

    /// <summary>
    /// Delivers a <see cref="NodeLoadReport"/> received via gossip to the system coordinator.
    /// The coordinator keeps the newest <see cref="NodeLoadReport.ReportVersion"/> per endpoint
    /// in an in-memory map for use by the leader-balancer controller.
    /// Never written to the Raft log.
    /// </summary>
    ApplyGossipLoadReport,

    /// <summary>
    /// Adds a node as a per-partition <see cref="RaftReplicaRole.Learner"/> replica of one range.
    /// One committed map mutation; the range's <c>Generation</c> is bumped and the new replica
    /// starts catching up via the existing backfill/snapshot-transfer path. Rejected when the
    /// range already has a transitional replica (single-mover per range).
    /// </summary>
    AddReplica,

    /// <summary>
    /// Promotes a per-partition <see cref="RaftReplicaRole.Learner"/> replica to
    /// <see cref="RaftReplicaRole.Voter"/>. The node enters the range's quorum at the commit
    /// point of this map mutation.
    /// </summary>
    PromoteReplica,

    /// <summary>
    /// Removes a replica from one range in two committed steps processed by a single handler
    /// call: first the replica is marked <see cref="RaftReplicaRole.Removing"/> (it leaves the
    /// quorum denominator but still serves), then a second commit drops it from the set — at
    /// which point the node drains the partition and reclaims its WAL. A crash between the two
    /// commits leaves a <c>Removing</c> replica that the placement controller re-drives
    /// idempotently.
    /// </summary>
    RemoveReplica,

    /// <summary>
    /// Sets the per-range replication-factor override (<see cref="RaftPartitionRange.ReplicationFactor"/>).
    /// Bumps <c>MapVersion</c> only — routing and placement are unchanged until the placement
    /// controller acts on the new target, so consumer generation fences are not invalidated.
    /// </summary>
    SetReplicationFactor,

    /// <summary>
    /// Triggers one replica-placement controller pass on the P0 leader: drives in-flight replica
    /// transitions to completion (learner promotion, removal finalization) and — when
    /// <see cref="RaftConfiguration.EnablePlacementRebalancer"/> is on — gives legacy fully
    /// replicated ranges that a replication factor applies to their first replica set, then plans
    /// and dispatches rebalancing moves. Sent by the timer service every
    /// <see cref="RaftConfiguration.PlacementPassInterval"/> whenever
    /// <see cref="RaftConfiguration.PlacementPassEnabled"/> is true (independent of
    /// <see cref="RaftConfiguration.EnableLeaderBalancer"/>), and additionally kicked once after
    /// commits that create placement work (a replication-factor override, a member removal).
    /// The pass is idempotent and silently ignored when this node is not the P0 leader, so
    /// redundant sends are harmless.
    /// </summary>
    RunPlacementPass,

    /// <summary>
    /// Triggers one leader-balancer planning pass on the P0 leader.
    /// Reduces retained load reports into a <see cref="GlobalLeadershipView"/>, runs the
    /// two-tier planner, dispatches suggestions for each planned move, and updates the
    /// outstanding-move table.  Sent by the timer service every
    /// <see cref="RaftConfiguration.LeaderBalancerInterval"/>; silently ignored when this
    /// node is not the P0 leader or <see cref="RaftConfiguration.EnableLeaderBalancer"/> is false.
    /// </summary>
    RunBalancerPass,

    /// <summary>
    /// Runs <c>TrySetInitialPartitions</c> again on the P0 leader. Sent by
    /// <c>TrySetInitialPartitions</c> itself when its write was refused with
    /// <see cref="Kommander.Data.RaftOperationStatus.StaleSystemConfiguration"/>: a newer committed
    /// map or roster was installed after it read the old one. It starts over through the channel,
    /// as a new dispatch, so it reads the installed state and the stale-base fence is re-armed for
    /// it. Ignored when this node is no longer the P0 leader by then.
    /// </summary>
    RetryInitialPartitions,

    /// <summary>
    /// Applies the committed partition map to the local node again, without a new committed
    /// entry. Sent by <c>RaftManager.StopUnhostedPartition</c> when the background stop of a
    /// partition ends and the map gave the range back to this node in the meantime: the map apply
    /// of that moment did not create the new copy, because the old copy still held the WAL.
    /// <para>The handler reads the map that is installed when it runs, not the map of the moment
    /// of the request. So a node that left the range again does not host it. Valid on every
    /// node; it does no crash-recovery work and proposes nothing.</para>
    /// </summary>
    ReapplyPartitionMap
}