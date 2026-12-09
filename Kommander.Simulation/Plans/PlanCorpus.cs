using System.Globalization;

namespace Kommander.Simulation.Plans;

/// <summary>
/// Loads a folder of promoted plans: plans that a generated run once failed on, kept as tests.
///
/// <para><b>Why promoted plans are worth a folder.</b> A defect the random search found once is
/// found again only if the same seed comes up under the same bounds, and a corpus of seeds moves.
/// A promoted plan is the part that does not move: it fails until the defect is fixed, and it keeps
/// running afterwards, which is what makes it a regression rather than a note.</para>
///
/// <para>A missing or empty folder is a valid state and loads as no plans. It means nothing was
/// promoted yet, not that the loader is broken. A caller that must tell the two apart checks the
/// folder itself.</para>
/// </summary>
public static class PlanCorpus
{
    /// <summary>The file pattern of a plan artifact.</summary>
    public const string FilePattern = "*.plan.txt";

    /// <summary>
    /// Loads every plan in one folder, in ordinal order of the file name.
    ///
    /// <para>A file that cannot be read throws rather than being skipped. A regression corpus that
    /// quietly dropped an unreadable entry would report a green run over a plan nobody checked, and
    /// the promoted plan is exactly the one somebody meant to keep.</para>
    /// </summary>
    public static IReadOnlyList<PlanFile<TKind>> Load<TKind>(string directory)
        where TKind : struct, Enum
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(directory);

        if (!Directory.Exists(directory))
            return [];

        List<PlanFile<TKind>> plans = [];

        foreach (string path in Directory.EnumerateFiles(directory, FilePattern).Order(StringComparer.Ordinal))
            plans.Add(Read<TKind>(path));

        return plans;
    }

    /// <summary>
    /// Reads one plan. Throws <see cref="FormatException"/> when the file holds no actions or does
    /// not name a seed.
    /// </summary>
    public static PlanFile<TKind> Read<TKind>(string path)
        where TKind : struct, Enum
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(path);

        string[] lines = File.ReadAllLines(path);

        IReadOnlyDictionary<string, string> header = ScenarioPlan.ParseHeader(lines);
        IReadOnlyList<ScenarioAction<TKind>> actions = ScenarioPlan.Parse<TKind>(lines);

        if (actions.Count == 0)
            throw new FormatException($"Promoted plan '{path}' holds no actions.");

        if (!header.TryGetValue("seed", out string? seedText)
            || !ulong.TryParse(seedText, NumberStyles.None, CultureInfo.InvariantCulture, out ulong seed))
        {
            throw new FormatException($"Promoted plan '{path}' does not name a seed.");
        }

        return new PlanFile<TKind>(Path.GetFileName(path), seed, actions, header);
    }
}
