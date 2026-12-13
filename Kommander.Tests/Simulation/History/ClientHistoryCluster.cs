using Kommander.Data;
using Kommander.Tests.Simulation.Cluster;

namespace Kommander.Tests.Simulation.History;

/// <summary>
/// Issues client operations at a <see cref="SimulationCluster"/> node and records them in a
/// <see cref="ClientHistory"/>.
///
/// <para><b>Why this is separate from the history.</b> The history and its checker are in the
/// packaged simulation assembly, where a consumer uses them with its own nodes. The cluster here
/// is the bare-node harness of this repository, so the code that knows how to call it stays with
/// it. Each method calls <see cref="ClientHistory.Invoke"/>, makes the call, and records the
/// answer, so no call escapes the record.</para>
/// </summary>
public static class ClientHistoryCluster
{
    /// <summary>
    /// Issues one append through <paramref name="node"/> and records the answer.
    ///
    /// <para>The call goes through <see cref="SimulationCluster.DriveAsync"/> because in driven mode
    /// the calling thread is the only one that can serve the executor the proposal is queued on;
    /// awaiting it directly would park the driver inside the work it has not yet driven.</para>
    ///
    /// <para><b>A node that crashes under the call.</b> When the node crashes while the call is in
    /// flight, the call can throw instead of answering: the crash disposes the partition the
    /// proposal waits on. A real client then sees a dropped connection, and does not know whether
    /// the entry reached the log. So the throw is recorded as <see cref="RaftOperationStatus.Errored"/>,
    /// which the history treats as an unknown outcome. Any other throw still fails the run.</para>
    /// </summary>
    public static async Task<ClientOperation> AppendAsync(
        this ClientHistory history,
        SimulationCluster cluster,
        SimulationNode node,
        int partitionId,
        string type,
        byte[] payload,
        CancellationToken cancellationToken)
    {
        int invokedAtStep = cluster.StepNumber;
        int crashesAtInvoke = node.CrashCount;
        int invokedAtSequence = history.Invoke();

        RaftReplicationResult result;

        try
        {
            result = await cluster.DriveAsync(
                () => node.Manager.ReplicateLogs(partitionId, type, payload, cancellationToken: cancellationToken),
                cancellationToken).ConfigureAwait(false);
        }
        catch (Exception) when (!cancellationToken.IsCancellationRequested && node.CrashCount > crashesAtInvoke)
        {
            result = new RaftReplicationResult(false, RaftOperationStatus.Errored, default, -1);
        }

        return history.CompleteAppend(
            type,
            payload,
            invokedAtStep,
            cluster.StepNumber,
            invokedAtSequence,
            result.Status,
            result.LogIndex);
    }

    /// <summary>
    /// Reads <paramref name="node"/>'s application state, the way a consumer that serves reads from
    /// local state must: first <c>ConfirmLocalApplicationAsync</c>, then the local read only when it
    /// returned true.
    ///
    /// <para><b>Why one call for the leader and the follower.</b> On the leader the call is the
    /// read-index confirmation; on any other node it fetches a confirmed read index from the leader
    /// and waits for the local applied frontier. Both promise the
    /// same thing: the state read afterwards holds every write acknowledged before the call.</para>
    ///
    /// <para><b>The state is copied in the continuation of the confirmation.</b> That is the closest
    /// point to the answer the harness can reach, because the nodes run on their own threads. Entries
    /// applied between the answer and the copy can only make the read look fresher, and a stale node
    /// receives no newer entries, so the gap never hides a stale read.</para>
    ///
    /// <para>A false answer is a refusal. A refused read returns nothing, so nothing about it can
    /// be wrong, and the checker ignores it.</para>
    /// </summary>
    public static async Task<ClientOperation> ReadAsync(
        this ClientHistory history,
        SimulationCluster cluster,
        SimulationNode node,
        int partitionId,
        CancellationToken cancellationToken)
    {
        int invokedAtStep = cluster.StepNumber;
        int invokedAtSequence = history.Invoke();
        string endpoint = node.Endpoint;

        IReadOnlyDictionary<long, ulong>? observed = await cluster.DriveAsync(
            async () =>
            {
                bool confirmed = await node.Manager
                    .ConfirmLocalApplicationAsync(partitionId, cancellationToken)
                    .ConfigureAwait(false);

                if (!confirmed)
                    return null;

                return (IReadOnlyDictionary<long, ulong>?)node.StateTransfer
                    .GetApplied(partitionId)
                    .ToDictionary(pair => pair.Key, pair => pair.Value.Hash);
            },
            cancellationToken).ConfigureAwait(false);

        return history.CompleteRead(endpoint, invokedAtStep, cluster.StepNumber, invokedAtSequence, observed);
    }

    /// <summary>
    /// Issues an append carrying a payload unique to this history, so the checker can tell one
    /// operation's entry from another's without needing the caller to manage identifiers.
    /// </summary>
    public static Task<ClientOperation> AppendUniqueAsync(
        this ClientHistory history,
        SimulationCluster cluster,
        SimulationNode node,
        int partitionId,
        string type,
        CancellationToken cancellationToken) =>
        history.AppendAsync(
            cluster,
            node,
            partitionId,
            type,
            history.NextUniquePayload(),
            cancellationToken);
}
