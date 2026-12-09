namespace Kommander.Tests.Simulation.Scenarios.Random;

/// <summary>
/// The promoted failures: plans that a generated run once failed on, kept as tests.
///
/// <para><b>How a failure is promoted.</b> A failing run writes its plan under
/// <c>dst-artifacts/</c>. Copy that file — or the shrunk one beside it, which is shorter and says
/// the same thing — into <c>Kommander.Tests/Simulation/Scenarios/Random/regressions/</c>. Nothing
/// else. The file is data, it is copied to the output directory by the project file, and it is
/// replayed from then on.</para>
///
/// <para><b>Why this is worth a folder of its own.</b> A defect the random search found once will be
/// found again only if the same seed comes up under the same bounds, and the corpus of seeds moves.
/// A promoted plan is the part that does not move: it fails until the defect is fixed, and it keeps
/// running afterwards, which is what makes it a regression rather than a note.</para>
///
/// <para>An empty folder is a valid state and is reported as such. It means nothing has been
/// promoted yet, not that the loader is broken — a distinction a caller has to be able to make,
/// because the two look identical from a count of zero.</para>
/// </summary>
public static class RegressionPlanCorpus
{
    /// <summary>The folder beside the test binary that holds promoted plans.</summary>
    public const string FolderName = "regressions";

    /// <summary>
    /// Points the replay at another folder, for a plan that is not promoted yet.
    ///
    /// <para>The facility a lead needs. A run fails once, its plan lands in
    /// <c>dst-artifacts/</c>, and the only question worth asking next is whether it fails again —
    /// which is a question about that one file, not about the standing corpus. Promoting an
    /// unconfirmed plan to answer it would put a coin toss in the test set, so the folder is
    /// overridable instead.</para>
    /// </summary>
    public const string DirectoryVariable = "KOMMANDER_DST_REPLAY_DIR";

    /// <summary>The folder the replay reads: the override, or the one beside the binary.</summary>
    public static string ConfiguredDirectory()
    {
        string? directory = Environment.GetEnvironmentVariable(DirectoryVariable);

        return string.IsNullOrWhiteSpace(directory)
            ? Path.Combine(AppContext.BaseDirectory, FolderName)
            : directory;
    }

    /// <summary>Loads every promoted plan from the configured folder.</summary>
    public static IReadOnlyList<RegressionPlan> Load() => Load(ConfiguredDirectory());

    /// <summary>
    /// Loads every promoted plan in one folder. The loader is <see cref="PlanCorpus"/>: a file that
    /// cannot be read throws rather than being skipped.
    /// </summary>
    public static IReadOnlyList<RegressionPlan> Load(string directory) =>
        PlanCorpus.Load<RandomScenarioActionKind>(directory).Select(ToRegression).ToList();

    /// <summary>Reads one promoted plan.</summary>
    public static RegressionPlan Read(string path) =>
        ToRegression(PlanCorpus.Read<RandomScenarioActionKind>(path));

    /// <summary>Turns the header back into the bounds the run was drawn under.</summary>
    private static RegressionPlan ToRegression(PlanFile<RandomScenarioActionKind> file) =>
        new(
            file.Name,
            file.Seed,
            RandomScenarioOptions.FromParameters(file.Header),
            file.Actions,
            file.Header);
}
