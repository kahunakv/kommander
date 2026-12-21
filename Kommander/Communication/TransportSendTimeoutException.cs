namespace Kommander.Communication;

/// <summary>
/// An outbound send that reached <see cref="RaftConfiguration.TransportSendTimeout"/> and was
/// given up by this side. The peer did not refuse the message: the call did not return.
///
/// <para><b>Why a type of its own.</b> A send that is given up can still be in flight inside the
/// transport. <see cref="WriteAbandoned"/> tells the caller that case apart from an ordinary
/// failure, because the two have different rules for pooled wire objects: after a failed write
/// the serializer is done with the frame and its objects can go back to the pool, and after an
/// abandoned write the serializer can read them later, so they must be left to the garbage
/// collector. A pool drop is always safe. A premature return is not.</para>
/// </summary>
internal sealed class TransportSendTimeoutException : TimeoutException
{
    public TransportSendTimeoutException(string message, bool writeAbandoned)
        : base(message)
    {
        WriteAbandoned = writeAbandoned;
    }

    /// <summary>
    /// True when a write was started and left in flight. False when the limit ended a wait that
    /// came before any write (the stream's write lock), so nothing of the frame was handed out.
    /// </summary>
    public bool WriteAbandoned { get; }
}
