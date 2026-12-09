using Kommander.Simulation.Plans;

namespace Kommander.Simulation.Shrinking;

/// <summary>
/// Makes a reduced plan coherent again.
///
/// <para><b>Why a removal cannot just be a removal.</b> A fault vocabulary is paired: a fault action
/// and the action that ends it. Cut a chunk out of the middle of a plan and some repairs lose the
/// damage they repair. Most orphans are merely noise — freeing a disk that was never starved
/// changes nothing — but one is worse than noise: restarting a node that never crashed starts a
/// node the plan expected to be running, so the reduced plan no longer describes the run the reader
/// is being handed.</para>
///
/// <para>So every orphaned repair is dropped, not only the harmful one. Uniformity is worth more
/// than precision here: the reader of a shrunk plan should not have to work out which lines are
/// leftovers, and a shorter plan is the entire product. The pairing comes from
/// <see cref="ScenarioVocabulary{TKind}.FaultKeyOf"/> and
/// <see cref="ScenarioVocabulary{TKind}.RepairKeyOf"/>.</para>
///
/// <para><b>What is deliberately not repaired.</b> A fault left open at the end of the plan stays
/// open. A runner heals everything before it checks convergence, so an unclosed fault is already
/// handled, and inventing a repair the original run never performed would put an action in the plan
/// that no cluster ever executed.</para>
/// </summary>
public static class PlanNormalizer
{
    /// <summary>
    /// Drops repairs whose fault is gone, then renumbers the survivors.
    ///
    /// <para>Renumbering is cosmetic and matters anyway. The index is what a reader cites when they
    /// talk about a plan, and a shrunk plan numbered 0, 4, 9, 11 invites the reader to look for the
    /// missing ones.</para>
    /// </summary>
    public static IReadOnlyList<ScenarioAction<TKind>> Normalize<TKind>(
        IReadOnlyList<ScenarioAction<TKind>> plan,
        ScenarioVocabulary<TKind> vocabulary)
        where TKind : struct, Enum
    {
        ArgumentNullException.ThrowIfNull(plan);
        ArgumentNullException.ThrowIfNull(vocabulary);

        HashSet<string> open = [];
        List<ScenarioAction<TKind>> kept = [];

        foreach (ScenarioAction<TKind> action in plan)
        {
            string? repairs = vocabulary.RepairKeyOf(action);

            if (repairs is not null)
            {
                // The repair is kept only when its damage is still in the plan, and keeping it
                // closes that damage. A second repair of the same fault is an orphan too.
                if (!open.Remove(repairs))
                    continue;

                kept.Add(action);
                continue;
            }

            if (vocabulary.FaultKeyOf(action) is { } fault)
                open.Add(fault);

            kept.Add(action);
        }

        List<ScenarioAction<TKind>> renumbered = new(kept.Count);

        for (int index = 0; index < kept.Count; index++)
            renumbered.Add(kept[index] with { Index = index });

        return renumbered;
    }
}
