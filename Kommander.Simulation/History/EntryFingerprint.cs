using Kommander.Data;

namespace Kommander.Simulation.History;

/// <summary>
/// The hash that two nodes, and a client history, compare for one log entry: FNV-1a over the
/// type name and the payload.
///
/// <para><b>Why one shared function.</b> A read check compares what a client wrote with what a
/// node applied. The writer side knows only the type and the payload, and the node side holds a
/// <see cref="RaftLog"/>. If each side hashed in its own way, every read would look wrong. A
/// consumer that records its applied state for <see cref="ClientHistoryChecker"/> must use this
/// function for the values of <see cref="ClientOperation.Observed"/>.</para>
/// </summary>
public static class EntryFingerprint
{
    /// <summary>The hash of one committed entry.</summary>
    public static ulong Hash(RaftLog log)
    {
        ArgumentNullException.ThrowIfNull(log);

        return Hash(log.LogType, log.LogData);
    }

    /// <summary>
    /// The same hash from the type and payload alone, for a client history that knows what it sent
    /// but holds no <see cref="RaftLog"/>.
    /// </summary>
    public static ulong Hash(string? logType, byte[]? logData)
    {
        const ulong offset = 14695981039346656037;
        const ulong prime = 1099511628211;

        ulong hash = offset;

        foreach (char character in logType ?? string.Empty)
        {
            hash ^= character;
            hash *= prime;
        }

        foreach (byte value in logData ?? [])
        {
            hash ^= value;
            hash *= prime;
        }

        return hash;
    }
}
