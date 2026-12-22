
using Kommander.Data;
using Kommander.Gossip;
using Kommander.System;
using Kommander.Time;

namespace Kommander;

/// <summary>
/// Bridges <see cref="RaftManager"/> and <see cref="RaftPartition"/> to
/// <see cref="Scheduling.IRaftPartitionHost"/> for use by <see cref="RaftPartitionStateMachine"/>.
/// </summary>
internal sealed class RaftPartitionHostAdapter : Scheduling.IRaftPartitionHost
{
    private readonly RaftManager manager;
    private readonly RaftPartition partition;

    public RaftPartitionHostAdapter(RaftManager manager, RaftPartition partition)
    {
        this.manager = manager;
        this.partition = partition;
    }

    public int PartitionId => partition.PartitionId;

    public string Leader
    {
        get => partition.Leader;
        set => partition.Leader = value;
    }

    public string LocalEndpoint => manager.LocalEndpoint;

    public int LocalNodeId => manager.LocalNodeId;

    public ClusterMemberRole LocalRole => manager.LocalRole;

    public bool IsVoter(string endpoint) =>
        // Per-partition: for a range with an assigned replica set this is membership in the
        // range's Voter replicas; legacy ranges and P0 fall back to the roster's voter set.
        manager.IsPartitionVoter(partition.PartitionId, endpoint);

    public bool IsMember(string endpoint)
    {
        ClusterMembership roster = manager.SystemCoordinator.GetMembership();
        if (roster.MembershipVersion == 0)
            return true; // pre-seed: treat all known peers as members (backward compat)

        // Plain loop, not LINQ Any: on the inbound AppendLogs/handshake path the capturing
        // lambda would allocate per message.
        foreach (ClusterMember member in roster.Members)
        {
            if (string.Equals(member.Endpoint, endpoint, StringComparison.Ordinal))
                return true;
        }

        return false;
    }

    public byte[]? GetSystemCheckpointPayload() =>
        manager.SystemCoordinator.GetCheckpointSnapshotPayload();

    public RaftConfiguration Configuration => manager.Configuration;

    /// <summary>
    /// Reads local monotonic ticks from the node's single tick source
    /// (<see cref="RaftConfiguration.TickSource"/>) instead of the process clock.
    /// This is the seam that lets a Deterministic Simulation Testing run advance every
    /// election, heartbeat, voting, and quiesce gate explicitly. Production wires
    /// <see cref="Time.SystemMonotonicTickSource"/>, so behavior is unchanged.
    /// </summary>
    public long GetMonotonicTimestamp() => manager.Configuration.TickSource.GetTimestamp();

    public HybridLogicalClock HybridLogicalClock => manager.HybridLogicalClock;

    public IReadOnlyList<RaftNode> Nodes => manager.GetPartitionPeers(partition.PartitionId);

    public bool InitialNodesDiscovered => manager.InitialNodesDiscovered;

    public HLCTimestamp GetLastNodeActivity(string endpoint, int partitionId) => manager.GetLastNodeActivity(endpoint, partitionId);

    public long GetLastNodeActivityTicks(string endpoint, int partitionId) => manager.GetLastNodeActivityTicks(endpoint, partitionId);

    public void UpdateLastNodeActivity(string endpoint, int partitionId, HLCTimestamp timestamp) => manager.UpdateLastNodeActivity(endpoint, partitionId, timestamp);

    public void EnqueueResponse(string endpoint, RaftResponderRequest request) => manager.EnqueueResponse(endpoint, request);

    public bool IsOutboundQueueSaturated(string endpoint) => manager.IsOutboundQueueSaturated(endpoint);

    public async Task InvokeLeaderChanged(int partitionId, string leader)
    {
        // Every demotion path announces the leader change from the executor thread; report the
        // loss of this node's own leadership (with its term) first, so a consumer drops its
        // belief-only state before it learns who, if anyone, leads now.
        await partition.NotifyLeadershipLostIfPendingAsync().ConfigureAwait(false);
        await manager.InvokeLeaderChanged(partitionId, leader).ConfigureAwait(false);
    }

    public Task InvokeLeadershipLost(int partitionId, long term) => manager.InvokeLeadershipLost(partitionId, term);

    public Task<bool> InvokeReplicationReceived(int partitionId, RaftLog log) => manager.InvokeReplicationReceived(partitionId, log);

    public Task<bool> InvokeSystemReplicationReceived(int partitionId, RaftLog log) => manager.InvokeSystemReplicationReceived(partitionId, log);

    public void InvokeReplicationError(int partitionId, RaftLog log) => manager.InvokeReplicationError(partitionId, log);

    public bool CommitAckObservationEnabled => manager.CommitAckObservationEnabled;

    public void ObserveCommitAcks(IReadOnlyList<Data.RaftCommitAckObservation> acks) => manager.ObserveCommitAcks(acks);

    public IRaftStateMachineTransfer? StateMachineTransfer => manager.StateMachineTransfer;

    public IRaftSystemStateTransfer? SystemStateTransfer => manager.SystemStateTransfer;

    public IRaftPartitionStateTransfer? PartitionStateTransfer => manager.PartitionStateTransfer;

    public Task<SnapshotResponse> SendInstallSnapshotAsync(RaftNode node, SnapshotRequest request, CancellationToken ct) =>
        manager.Communication.SendInstallSnapshot(manager, node, request, ct);

    public bool IsStopped => manager.IsDisposed;

    public bool IsClockOutOfLine => manager.ClockMonitor.OutOfLine;

    public bool IsClockLimitSuspended => manager.ClockMonitor.IsLimitSuspended();

    public bool PeerClockForbidsLeading(string endpoint) => manager.ClockMonitor.CannotLeadUnderLimit(endpoint);

    public void NoteClockRefusal(string endpoint, string messageType, long leadMs) =>
        manager.ClockMonitor.NoteRefusal(endpoint, messageType, leadMs);

    public Task<SnapshotResponse> QuerySnapshotInstallAsync(RaftNode node, SnapshotRequest query, CancellationToken ct) =>
        manager.Communication.SendInstallSnapshot(manager, node, query, ct);

    public MemberLivenessState GetNodeLiveness(string endpoint) => manager.Liveness.GetState(endpoint);

    public void PublishFollowerProgress(RaftFollowerProgress progress) => partition.PublishFollowerProgress(progress);

    public void ClearFollowerProgress(string? endpoint) => partition.ClearFollowerProgress(endpoint);

    public long ReportedInstallIndex => partition.ReportedInstallIndex;

    public void NoteSnapshotInstalled(long snapshotIndex) => partition.NoteSnapshotInstalled(snapshotIndex);
}
