namespace Kommander.Consensus;

/// <summary>
/// Peer-roster lookups shared by the partition state machine and its collaborators.
/// </summary>
internal static class RaftPeers
{
    /// <summary>
    /// Finds a node by endpoint with an index loop rather than LINQ: this runs on the per-ack and
    /// per-heartbeat paths, where an enumerator allocation per lookup is measurable.
    /// </summary>
    public static RaftNode? FindByEndpoint(IReadOnlyList<RaftNode> nodes, string endpoint)
    {
        for (int i = 0; i < nodes.Count; i++)
        {
            if (nodes[i].Endpoint == endpoint)
                return nodes[i];
        }

        return null;
    }

    /// <summary>Enumerates a peer list by index with a struct enumerator (no boxed List enumerator).</summary>
    public static PeerEnumerable Each(IReadOnlyList<RaftNode> nodes) => new(nodes);

    public readonly struct PeerEnumerable(IReadOnlyList<RaftNode> nodes)
    {
        public PeerEnumerator GetEnumerator() => new(nodes);
    }

    public struct PeerEnumerator(IReadOnlyList<RaftNode> nodes)
    {
        private int index = -1;
        public RaftNode Current => nodes[index];
        public bool MoveNext() => ++index < nodes.Count;
    }
}
