namespace Kommander.Tests.Simulation.Scenarios.Random;

/// <summary>
/// The Kommander fault vocabulary for the packaged plan machinery: how each
/// <see cref="RandomScenarioActionKind"/> is written in a plan, which kinds open a fault and which
/// repair one, and which numbers are a dose the shrinker may lower.
///
/// <para><b>Why this is here and not in the package.</b> The kinds name what this repository's
/// runner can do to bare Kommander nodes. A consumer that runs whole application nodes has other
/// actions, and gives the same machinery its own vocabulary.
/// <c>RandomScenarioAction</c> is an alias of
/// <see cref="ScenarioAction{TKind}"/> closed over these kinds (see
/// <c>SimulationGlobalUsings.cs</c>).</para>
///
/// <para><b>The text is a stored format.</b> Promoted regressions are files written in it, so the
/// line for each kind must not change: a renamed value key still parses, but a changed shape does
/// not.</para>
/// </summary>
public sealed class RandomScenarioVocabulary : ScenarioVocabulary<RandomScenarioActionKind>
{
    /// <summary>The one instance. The vocabulary holds no state.</summary>
    public static RandomScenarioVocabulary Instance { get; } = new();

    private RandomScenarioVocabulary()
    {
    }

    /// <inheritdoc />
    public override string DescribeParameters(RandomScenarioAction action) => action.Kind switch
    {
        RandomScenarioActionKind.BlockLink or RandomScenarioActionKind.UnblockLink
            or RandomScenarioActionKind.TransferLeadership
            or RandomScenarioActionKind.RingPartitionWrite =>
            $" {action.Target} -> {action.Secondary}",
        RandomScenarioActionKind.DuplicateLink =>
            $" {action.Target} -> {action.Secondary} copies={action.Value}",
        RandomScenarioActionKind.FailWrites =>
            $" {action.Target} writes={action.Value}",
        RandomScenarioActionKind.SlowDisk or RandomScenarioActionKind.CrashDuringWrite =>
            $" {action.Target} latencyMs={action.Value}",
        RandomScenarioActionKind.JumpClock =>
            $" {action.Target} offsetMs={action.Value}",
        RandomScenarioActionKind.HangSnapshotExport =>
            $" {action.Target} exports={action.Value}",
        _ => action.Target is null ? string.Empty : $" {action.Target}",
    };

    /// <summary>
    /// The fault this action opens, or null when it opens none.
    ///
    /// <para>Keyed by kind family and by target, because two faults of one family on two nodes are
    /// two faults. A link fault is keyed by the ordered pair: the vocabulary blocks one direction
    /// at a time, and the reverse direction is a different fault.</para>
    /// </summary>
    public override string? FaultKeyOf(RandomScenarioAction action) => action.Kind switch
    {
        RandomScenarioActionKind.CrashNode => $"lifecycle/{action.Target}",
        RandomScenarioActionKind.CrashDuringWrite => $"lifecycle/{action.Target}",
        RandomScenarioActionKind.PauseNode => $"pause/{action.Target}",
        RandomScenarioActionKind.BlockLink => $"link/{action.Target}->{action.Secondary}",
        RandomScenarioActionKind.StarveDisk => $"disk/{action.Target}",
        RandomScenarioActionKind.SlowDisk => $"fsync/{action.Target}",
        RandomScenarioActionKind.HoldRetention => $"retention/{action.Target}",

        // A copy count above one is the damage; a count of one is the repair. One kind, two roles,
        // told apart by the parameter rather than by the name.
        RandomScenarioActionKind.DuplicateLink when action.Value > 1 =>
            $"duplicate/{action.Target}->{action.Secondary}",

        // The same two roles: an offset is the damage, zero is the correction.
        RandomScenarioActionKind.JumpClock when action.Value != 0 => $"clock/{action.Target}",

        _ => null,
    };

    /// <summary>
    /// The fault this action closes, or null when it closes none. <c>RestartNode</c> on a node that
    /// never crashed is the orphan that matters most: it starts a node the plan expected to be
    /// running.
    /// </summary>
    public override string? RepairKeyOf(RandomScenarioAction action) => action.Kind switch
    {
        RandomScenarioActionKind.RestartNode => $"lifecycle/{action.Target}",
        RandomScenarioActionKind.ResumeNode => $"pause/{action.Target}",
        RandomScenarioActionKind.UnblockLink => $"link/{action.Target}->{action.Secondary}",
        RandomScenarioActionKind.FreeDisk => $"disk/{action.Target}",
        RandomScenarioActionKind.FastDisk => $"fsync/{action.Target}",
        RandomScenarioActionKind.ReleaseRetention => $"retention/{action.Target}",

        RandomScenarioActionKind.DuplicateLink when action.Value <= 1 =>
            $"duplicate/{action.Target}->{action.Secondary}",

        RandomScenarioActionKind.JumpClock when action.Value == 0 => $"clock/{action.Target}",

        _ => null,
    };

    /// <summary>
    /// The smallest value at which an action still does something, or null when its number is not
    /// a dose. A duplicate count of one is ordinary delivery, so two is the floor.
    /// </summary>
    public override long? MinimumValueOf(RandomScenarioAction action) => action.Kind switch
    {
        RandomScenarioActionKind.DuplicateLink => 2,
        RandomScenarioActionKind.FailWrites => 1,
        RandomScenarioActionKind.SlowDisk => 1,
        RandomScenarioActionKind.CrashDuringWrite => 1,
        _ => null,
    };
}

/// <summary>
/// The call shapes the tests used before the plan types moved to the package, kept so a test
/// reads as it did.
/// </summary>
public static class RandomScenarioActionExtensions
{
    /// <summary>One line naming the action, in the Kommander vocabulary.</summary>
    public static string Describe(this RandomScenarioAction action) =>
        RandomScenarioVocabulary.Instance.Describe(action);
}
