using System.Globalization;

namespace Kommander.Simulation.Plans;

/// <summary>
/// What the plan machinery must know about a consumer's action kinds: how an action is written,
/// which actions open a fault and which actions repair one, and which numbers are a dose that the
/// shrinker may lower.
///
/// <para><b>Why a class and not attributes on the enum.</b> One kind can play two roles. In the
/// Kommander vocabulary a duplicate count above one opens a fault and a count of one repairs it,
/// so the role depends on the parameter, not only on the name. Code can say that; an attribute
/// cannot.</para>
///
/// <para><b>The defaults are safe, not smart.</b> The default text writes the target, the far
/// endpoint and the value. No kind opens or repairs a fault, so the normalizer keeps every action,
/// and no number is a dose, so the shrinker only removes actions. A consumer overrides what its
/// vocabulary needs. A plain instance of this class is a vocabulary with every default.</para>
///
/// <para>The members must be pure. The shrinker calls them for every candidate, and a vocabulary
/// that answered differently for the same action would make two runs of one shrink disagree.</para>
/// </summary>
/// <typeparam name="TKind">The consumer's enum of action kinds.</typeparam>
public class ScenarioVocabulary<TKind> where TKind : struct, Enum
{
    /// <summary>
    /// The full line for one action: the index in three digits, the kind, then
    /// <see cref="DescribeParameters"/>.
    /// </summary>
    public string Describe(ScenarioAction<TKind> action)
    {
        ArgumentNullException.ThrowIfNull(action);

        return $"{action.Index:D3} {action.Kind}{DescribeParameters(action)}";
    }

    /// <summary>
    /// The text after the kind, with a leading space when it is not empty.
    ///
    /// <para>The text must stay readable by <see cref="ScenarioPlan.Parse{TKind}"/>. That parser
    /// reads at most one target, an optional <c>-&gt; secondary</c>, and an optional last token of
    /// the form <c>name=value</c>. The name is for the reader and the parser ignores it.</para>
    ///
    /// <para>The default writes <c> target -&gt; secondary</c> when both are set, <c> target</c>
    /// when only the target is set, and <c> value=N</c> when the value is not zero.</para>
    /// </summary>
    public virtual string DescribeParameters(ScenarioAction<TKind> action)
    {
        ArgumentNullException.ThrowIfNull(action);

        string text = action switch
        {
            { Target: not null, Secondary: not null } => $" {action.Target} -> {action.Secondary}",
            { Target: not null } => $" {action.Target}",
            _ => string.Empty,
        };

        if (action.Value != 0)
            text += " value=" + action.Value.ToString(CultureInfo.InvariantCulture);

        return text;
    }

    /// <summary>
    /// The fault this action opens, or null when it opens none.
    ///
    /// <para>The key names one fault on one target. Two faults of one family on two nodes are two
    /// faults, so put the target in the key. <see cref="Shrinking.PlanNormalizer"/> pairs this key
    /// with the key of <see cref="RepairKeyOf"/>.</para>
    /// </summary>
    public virtual string? FaultKeyOf(ScenarioAction<TKind> action) => null;

    /// <summary>
    /// The fault this action closes, or null when it closes none. Return the same key that
    /// <see cref="FaultKeyOf"/> returns for the action that opened the fault.
    /// </summary>
    public virtual string? RepairKeyOf(ScenarioAction<TKind> action) => null;

    /// <summary>
    /// The smallest value at which an action still does something, or null when its number is not
    /// a dose. The shrinker tries this value and a midpoint, and never a value below it.
    /// </summary>
    public virtual long? MinimumValueOf(ScenarioAction<TKind> action) => null;
}
