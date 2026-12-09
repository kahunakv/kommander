namespace Kommander.Simulation.Plans;

/// <summary>
/// A plan artifact read from disk: its actions, the seed it was drawn from, and every header line.
///
/// <para><b>Why the header travels with the actions.</b> The actions say what happened; the header
/// says what the run was allowed to do. A plan replayed under other bounds is not the plan that
/// failed. The consumer turns the header back into its own options.</para>
/// </summary>
/// <typeparam name="TKind">The consumer's enum of action kinds.</typeparam>
/// <param name="Name">The artifact's file name, used to name the failure.</param>
/// <param name="Seed">The seed the run was drawn from, for the cluster's own choices.</param>
/// <param name="Actions">The plan, in the order it happened.</param>
/// <param name="Header">Every header line, including the ones no option reads.</param>
public sealed record PlanFile<TKind>(
    string Name,
    ulong Seed,
    IReadOnlyList<ScenarioAction<TKind>> Actions,
    IReadOnlyDictionary<string, string> Header)
    where TKind : struct, Enum;
