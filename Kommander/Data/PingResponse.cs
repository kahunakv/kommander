
namespace Kommander.Data;

/// <summary>
/// Wire reply returned by the REST SWIM direct-probe endpoint (<c>POST /v1/raft/ping</c>).
/// <see cref="Alive"/> is <see langword="true"/> whenever the receiver processes the request.
/// <see cref="Incarnation"/> lets the probing node record a fresh liveness entry.
/// </summary>
public sealed record PingResponse(bool Alive, long Incarnation)
{
    /// <summary>
    /// The receiver's wall clock when it answered, in Unix milliseconds. Zero when the receiver runs a
    /// version that does not send it. See <see cref="Gossip.PingResponse.PhysicalTimeMs"/>.
    /// </summary>
    public long PhysicalTimeMs { get; init; }

    /// <summary>
    /// The logical component of the receiver's hybrid logical clock, in Unix milliseconds. Zero when the
    /// receiver runs a version that does not send it. See <see cref="Gossip.PingResponse.HlcTimeMs"/>.
    /// </summary>
    public long HlcTimeMs { get; init; }
}
