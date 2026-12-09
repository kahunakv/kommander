namespace Kommander.Simulation.Plans;

/// <summary>
/// One decision a generated run made, in the form a reader can act on.
///
/// <para>The record is the replay artifact. A generated run is reproducible from its seed, but a
/// seed says nothing to a reader looking at a failure; the action list says what happened. Keeping
/// both means a failure can be re-run by seed and understood by list.</para>
///
/// <para><b>The kinds belong to the consumer.</b> <typeparamref name="TKind"/> is an enum that the
/// harness defines: one member for each thing its runner can do. The plan format, the replay, the
/// normalizer and the shrinker read the kind only through a <see cref="ScenarioVocabulary{TKind}"/>,
/// so a harness of whole application nodes can add actions that a bare Raft node does not have.</para>
/// </summary>
/// <typeparam name="TKind">The consumer's enum of action kinds.</typeparam>
/// <param name="Index">Position in the plan, counted from zero.</param>
/// <param name="Kind">What the action does.</param>
/// <param name="Target">Endpoint the action applies to, when it applies to one.</param>
/// <param name="Secondary">The far endpoint of a link action. Needs <paramref name="Target"/>.</param>
/// <param name="Value">Numeric parameter, such as a count or milliseconds. Zero when unused.</param>
public sealed record ScenarioAction<TKind>(
    int Index,
    TKind Kind,
    string? Target = null,
    string? Secondary = null,
    long Value = 0)
    where TKind : struct, Enum
{
    /// <summary>
    /// One line naming the action, for the plan artifact and the failure message. The line is the
    /// form that <see cref="ScenarioPlan.Parse{TKind}"/> reads back.
    /// </summary>
    public string Describe(ScenarioVocabulary<TKind> vocabulary)
    {
        ArgumentNullException.ThrowIfNull(vocabulary);

        return vocabulary.Describe(this);
    }
}
