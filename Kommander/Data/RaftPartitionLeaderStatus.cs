namespace Kommander.Data;

/// <summary>
/// One hosted partition's leadership view on this node, for the host's readiness probe: whether
/// this node leads the partition, and how long the partition has been without a leader that this
/// node can reach. A node on the minority side of a network split keeps answering requests, but no
/// leader can be elected for its partitions; this read is how an embedding application tells that
/// node apart from a healthy one without copying Kommander's leader liveness rules.
/// <para>The leaderless period follows the rules that the election path uses for its Warning logs
/// ("No leader for ...ms"): the first election trigger after the leader went
/// silent opens it, anchored at the last leader contact (or at the step-down tick of a node that
/// led), and a later leader contact or this node's own promotion closes it. A quiesced follower
/// takes its leader as present while it stays quiesced: its leader suppresses heartbeats by design,
/// and SWIM liveness is what the follower acts on.</para>
/// <para>A point-in-time read of fields written on the partition executor, so it can be one
/// transition stale, but it is never torn.</para>
/// </summary>
/// <param name="IsLeader">This node leads the partition and published its leadership, the same
/// answer as <see cref="IRaft.AmILeaderQuick"/>. A new leader whose promotion barrier has not
/// committed yet reads <see langword="false"/> here and 0 for <paramref name="LeaderlessMs"/>.</param>
/// <param name="LeaderlessMs">The length of the open leaderless period, in milliseconds. 0 while
/// this node leads, while it is in contact with a leader, and before the first election trigger
/// opens a period (a trigger fires within one election timeout of the last contact, well inside
/// <paramref name="LeaderlessThresholdMs"/>).</param>
/// <param name="LeaderlessThresholdMs">The length past which the period counts as long:
/// <c>3 × <see cref="RaftConfiguration.EndElectionTimeout"/></c>, the threshold at which the
/// election path raises its leaderless log lines to Warning. Given here so that callers do not
/// hard-code the multiple.</param>
public sealed record RaftPartitionLeaderStatus(
    bool IsLeader,
    long LeaderlessMs,
    long LeaderlessThresholdMs)
{
    /// <summary>
    /// True when <see cref="LeaderlessMs"/> is past <see cref="LeaderlessThresholdMs"/>: the
    /// partition is past the time a normal failover takes, so this node cannot reach a majority
    /// for it. A readiness probe reports the node not ready for writes to this partition.
    /// </summary>
    public bool LeaderlessForLong => LeaderlessMs > LeaderlessThresholdMs;
}
