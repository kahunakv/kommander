
namespace Kommander.Gossip;

/// <summary>
/// Direct SWIM probe sent to a single peer.
/// The receiver replies with <see cref="PingResponse"/> carrying its current incarnation so
/// the sender can record an up-to-date <see cref="MemberLivenessState.Alive"/> entry.
/// </summary>
public sealed record PingRequest(
    string SenderEndpoint
);

/// <summary>
/// Reply to a <see cref="PingRequest"/>.
/// <see cref="Alive"/> is true whenever the receiver processes the message (i.e., always on a
/// reachable node; it is false only when the transport returns a failure object rather than
/// an exception, which never happens in the current in-memory implementation).
/// </summary>
public sealed record PingResponse(
    bool Alive,
    long Incarnation
)
{
    /// <summary>
    /// The wall clock of the receiver when it answered, in Unix milliseconds. Zero means "not known":
    /// the receiver runs a version that does not send it.
    ///
    /// <para>This is the physical clock and not the hybrid logical clock. The logical value can already
    /// hold the lead of a third node, so it cannot tell which node has the wrong clock. The ping
    /// carries it because it is the one exchange that every pair of nodes makes regularly and that is
    /// a request with a direct answer: the sender knows the round trip, and half of it bounds the
    /// error of the measurement.</para>
    /// </summary>
    public long PhysicalTimeMs { get; init; }

    /// <summary>
    /// The logical component (L) of the receiver's hybrid logical clock when it answered, in Unix
    /// milliseconds. Zero means "not known".
    ///
    /// <para>It does not measure the wall clock. It answers another question: would this node refuse the
    /// messages of that peer? A node whose wall clock was fast keeps the high value after its wall clock
    /// is corrected, because the logical clock never goes back. A leader must not hand a partition to
    /// it.</para>
    /// </summary>
    public long HlcTimeMs { get; init; }
}

/// <summary>
/// Indirect probe request: the sender asks an intermediary to relay a direct
/// <see cref="PingRequest"/> to <see cref="TargetEndpoint"/> on its behalf.
/// Used when a direct probe times out, to rule out false positives caused by
/// a transient path failure between the sender and the target.
/// </summary>
public sealed record PingReqRequest(
    string SenderEndpoint,
    string TargetEndpoint
);

/// <summary>
/// Reply to a <see cref="PingReqRequest"/>.
/// <see cref="Reached"/> is true if the intermediary was able to contact
/// <see cref="PingReqRequest.TargetEndpoint"/> within <c>PingTimeout</c>.
/// </summary>
public sealed record PingReqResponse(
    bool Reached
);
