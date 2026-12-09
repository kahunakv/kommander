namespace Kommander.Tests.Simulation.Scenarios.Random;

/// <summary>
/// Reads a Kommander plan back from the artifact a failing run wrote. The format and the parser
/// are <see cref="ScenarioPlan"/> in the packaged simulation assembly; this class closes them over
/// <see cref="RandomScenarioActionKind"/>. See <see cref="ScenarioPlan"/> for why a plan, and not a
/// seed, is the replay unit.
/// </summary>
public static class RandomScenarioPlan
{
    /// <summary>
    /// Parses the action lines of a plan artifact. Header lines and blank lines are ignored, so the
    /// whole file can be handed over as it was written.
    /// </summary>
    public static IReadOnlyList<RandomScenarioAction> Parse(IEnumerable<string> lines) =>
        ScenarioPlan.Parse<RandomScenarioActionKind>(lines);

    /// <summary>Parses a plan artifact from disk.</summary>
    public static IReadOnlyList<RandomScenarioAction> ParseFile(string path) =>
        ScenarioPlan.ParseFile<RandomScenarioActionKind>(path);

    /// <summary>Reads the <c>key=value</c> lines above the actions. See <see cref="ScenarioPlan.ParseHeader"/>.</summary>
    public static IReadOnlyDictionary<string, string> ParseHeader(IEnumerable<string> lines) =>
        ScenarioPlan.ParseHeader(lines);

    /// <summary>Reads the header of a plan artifact on disk.</summary>
    public static IReadOnlyDictionary<string, string> ParseHeaderFile(string path) =>
        ScenarioPlan.ParseHeaderFile(path);
}
