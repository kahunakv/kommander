namespace Kommander.Data;

/// <summary>
/// The wall clock of one peer, measured against the wall clock of this node with the SWIM ping.
/// </summary>
/// <param name="Endpoint">The peer.</param>
/// <param name="OffsetMs">The peer's wall clock minus this node's wall clock, in milliseconds.
/// Positive means that the peer is ahead.</param>
/// <param name="ErrorMs">The largest error of <paramref name="OffsetMs"/>: half of the round trip of
/// the ping that gave it. The true offset is within this distance.</param>
/// <param name="AgeMs">The time since that ping.</param>
public sealed record RaftPeerClockOffset(
    string Endpoint,
    long OffsetMs,
    long ErrorMs,
    long AgeMs);

/// <summary>
/// What this node knows about its clock: how far its hybrid logical clock (HLC) runs ahead of its
/// wall clock, and how far each peer's wall clock is from its own.
///
/// <para><b>Two different faults.</b> A <see cref="HlcLeadMs"/> that stays high means that a timestamp
/// from the future already entered the clock of this node: every age that an application measures with
/// that clock is wrong until real time catches up. A large <see cref="RaftPeerClockOffset.OffsetMs"/>
/// means that one of the two wall clocks is wrong, and it does not tell which one. When every peer is
/// off by about the same amount in the same direction, the wrong clock is the one of this node.</para>
///
/// <para>The offsets come from the SWIM ping, which probes one random peer in each
/// <see cref="RaftConfiguration.PingInterval"/>. The list is empty until the first ping, holds no entry
/// for a peer that runs a version that does not send its wall clock, and stays empty when the failure
/// detector is off (<see cref="RaftConfiguration.PingInterval"/> of zero).</para>
/// </summary>
/// <param name="HlcLeadMs">The lead of the local HLC over the local wall clock, in milliseconds; 0 when
/// it does not lead. A restore can put a lead of up to 10 seconds here for a legal reason.</param>
/// <param name="OutOfLine">True while this node keeps itself out of leadership because its wall clock
/// is out of line with a majority of the voters. Always false when
/// <see cref="RaftConfiguration.MaxClockOffset"/> is off, and in a cluster of fewer than three
/// voters.</param>
/// <param name="LimitSuspended">True while this node does not enforce
/// <see cref="RaftConfiguration.MaxClockOffset"/>, because its own log already held timestamps that far
/// ahead when it restored. The limit is on again when <paramref name="HlcLeadMs"/> is within it. A host
/// that limits the timestamps of its own messages
/// (<see cref="Kommander.Time.HybridLogicalClock.TryReceiveEvent"/>) must pass no limit while this is
/// true, or it refuses what the library accepts.</param>
/// <param name="Peers">The last measurement of each peer.</param>
public sealed record RaftClockStatus(
    long HlcLeadMs,
    bool OutOfLine,
    bool LimitSuspended,
    IReadOnlyList<RaftPeerClockOffset> Peers)
{
    /// <summary>The status of a node that has not measured anything.</summary>
    public static readonly RaftClockStatus Unknown = new(0, false, false, []);
}
