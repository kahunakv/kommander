using Kommander.Data;

namespace Kommander.Simulation.History;

/// <summary>
/// Records what a run's clients asked for and what they were told.
///
/// <para><b>Why this exists at all.</b> Every per-step invariant reads node state. None of them can
/// see what a client was told, and a node whose own state is perfectly consistent can still have
/// answered a client wrongly. The first defect the harness found made the point from the other
/// side: a stranded replica broke no per-node rule because it never claimed the entry it was missing. A node that is honest
/// about being behind is invisible to state checks, and a node that is dishonest to a client is
/// invisible to them too.</para>
///
/// <para><b>Record every call.</b> A harness issues each client operation through one helper that
/// calls <see cref="Invoke"/>, makes the call, and records the answer, so no call escapes the record.
/// A call that escapes the record is worse than no record: the checker would then verify a history
/// that is missing exactly the operation that went wrong.</para>
/// </summary>
public sealed class ClientHistory
{
    private readonly List<ClientOperation> operations = [];

    /// <summary>
    /// Advances on every invocation and every completion, giving the history a real-time order the
    /// step counter is too coarse to provide.
    /// </summary>
    private int sequence;

    /// <summary>Every operation, in the order it was issued.</summary>
    public IReadOnlyList<ClientOperation> Operations => operations;

    /// <summary>How many operations the run issued.</summary>
    public int Count => operations.Count;

    /// <summary>Appends the cluster acknowledged.</summary>
    public int AcknowledgedCount => operations.Count(op =>
        op.Kind == ClientOperationKind.Append && op.Outcome == ClientOperationOutcome.Ok);

    /// <summary>Reads a node confirmed and served.</summary>
    public int ReadsServed => operations.Count(op =>
        op.Kind == ClientOperationKind.Read && op.Outcome == ClientOperationOutcome.Ok);

    /// <summary>Reads a node refused, because it could not confirm that its state was current.</summary>
    public int ReadsRefused => operations.Count(op =>
        op.Kind == ClientOperationKind.Read && op.Outcome != ClientOperationOutcome.Ok);

    /// <summary>Operations whose outcome the client never learned.</summary>
    public int UnknownCount => operations.Count(op => op.Outcome == ClientOperationOutcome.Info);

    /// <summary>
    /// Takes the next position in the real-time order, for an operation that a client starts now.
    /// Pass the answer to <see cref="CompleteAppend"/> or <see cref="CompleteRead"/> when the
    /// operation ends.
    ///
    /// <para>Call it just before the call goes out, and call the completion just after the answer
    /// comes back. The checker orders two operations by these positions, so a gap between the call
    /// and the position makes two operations look concurrent when the client made them in
    /// turn.</para>
    /// </summary>
    public int Invoke() => sequence++;

    /// <summary>
    /// A payload unique to this history, so the checker can tell one operation's entry from
    /// another's without the caller having to manage identifiers.
    /// </summary>
    public byte[] NextUniquePayload() =>
        global::System.Text.Encoding.UTF8.GetBytes($"op-{operations.Count}");

    /// <summary>
    /// Records the answer to an append that <see cref="Invoke"/> started.
    ///
    /// <para>Record every answer, whatever it is. A refusal, an acknowledgement and a timeout are
    /// all legal answers. The checker decides which of them the log then contradicts, and an
    /// answer that is not recorded is the one the checker cannot see.</para>
    /// </summary>
    /// <param name="type">The log type the client proposed.</param>
    /// <param name="payload">The payload the client proposed.</param>
    /// <param name="invokedAtStep">The harness step when the call went out.</param>
    /// <param name="completedAtStep">The harness step when the answer came back.</param>
    /// <param name="invokedAtSequence">The answer of <see cref="Invoke"/> for this call.</param>
    /// <param name="status">The status the library answered.</param>
    /// <param name="logIndex">The index the library answered, or -1.</param>
    public ClientOperation CompleteAppend(
        string type,
        byte[] payload,
        int invokedAtStep,
        int completedAtStep,
        int invokedAtSequence,
        RaftOperationStatus status,
        long logIndex)
    {
        ClientOperation operation = new(
            operations.Count,
            type,
            payload,
            invokedAtStep,
            completedAtStep,
            invokedAtSequence,
            sequence++,
            Classify(status),
            status,
            logIndex);

        operations.Add(operation);
        return operation;
    }

    /// <summary>
    /// Records the answer to a read that <see cref="Invoke"/> started.
    ///
    /// <para>A read follows the rule that a consumer that serves reads from local state must
    /// follow: first <c>ConfirmLocalApplicationAsync</c>, then the local read only when it returned
    /// true. Pass null for <paramref name="observed"/> when the confirmation returned false. A
    /// refused read returns nothing, so nothing about it can be wrong, and the checker ignores
    /// it.</para>
    /// </summary>
    /// <param name="endpoint">The node the client read from.</param>
    /// <param name="invokedAtStep">The harness step when the call went out.</param>
    /// <param name="completedAtStep">The harness step when the answer came back.</param>
    /// <param name="invokedAtSequence">The answer of <see cref="Invoke"/> for this call.</param>
    /// <param name="observed">
    /// The applied state that the node held when its confirmation returned: entry id to
    /// <see cref="EntryFingerprint.Hash(string, byte[])"/>. Null for a refused read.
    /// </param>
    public ClientOperation CompleteRead(
        string endpoint,
        int invokedAtStep,
        int completedAtStep,
        int invokedAtSequence,
        IReadOnlyDictionary<long, ulong>? observed)
    {
        ClientOperation operation = new(
            operations.Count,
            "read",
            [],
            invokedAtStep,
            completedAtStep,
            invokedAtSequence,
            sequence++,
            observed is null ? ClientOperationOutcome.Fail : ClientOperationOutcome.Ok,
            observed is null ? RaftOperationStatus.Errored : RaftOperationStatus.Success,
            observed is null || observed.Count == 0 ? -1 : observed.Keys.Max(),
            ClientOperationKind.Read,
            endpoint,
            observed);

        operations.Add(operation);
        return operation;
    }

    /// <summary>
    /// Adds an operation the caller built itself.
    ///
    /// <para>Present for tests that need a specific history rather than a real run. A scenario
    /// should use <see cref="Invoke"/> with <see cref="CompleteAppend"/> or <see cref="CompleteRead"/>.</para>
    /// </summary>
    public void Record(ClientOperation operation)
    {
        operations.Add(operation);
        sequence = Math.Max(sequence, operation.CompletedAtSequence + 1);
    }

    /// <summary>
    /// Decides what an answer means.
    ///
    /// <para><b>Deliberately pessimistic.</b> Only a status that cannot have reached the log is
    /// treated as a refusal; everything else, including a plain error, is unknown. The asymmetry is
    /// on purpose. Calling an unknown outcome a refusal makes the checker report a phantom write
    /// every time a quorum commits an entry whose acknowledgement was lost, which is a normal thing
    /// for a distributed system to do. Calling one an acknowledgement would hide a lost write. The
    /// first mistake is loud and wrong; the second is silent and wrong.</para>
    /// </summary>
    public static ClientOperationOutcome Classify(RaftOperationStatus status) => status switch
    {
        RaftOperationStatus.Success => ClientOperationOutcome.Ok,

        // Refused before the proposal could enter the log.
        RaftOperationStatus.NodeIsNotLeader => ClientOperationOutcome.Fail,
        RaftOperationStatus.ProposalQueueFull => ClientOperationOutcome.Fail,
        RaftOperationStatus.RestoreInProgress => ClientOperationOutcome.Fail,
        RaftOperationStatus.PartitionMoved => ClientOperationOutcome.Fail,
        RaftOperationStatus.StaleMembership => ClientOperationOutcome.Fail,
        RaftOperationStatus.ConcurrentMembershipChange => ClientOperationOutcome.Fail,
        RaftOperationStatus.InsufficientVoters => ClientOperationOutcome.Fail,

        // Everything else may have taken effect: a timeout, a cancellation, a lost acknowledgement,
        // a leader deposed after its entry reached a quorum.
        _ => ClientOperationOutcome.Info,
    };
}
