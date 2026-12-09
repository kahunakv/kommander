using Kommander.Simulation.Plans;
using Kommander.Simulation.Random;
using Kommander.Simulation.Shrinking;

namespace Kommander.Simulation.Tests;

/// <summary>
/// The actions of an application harness, which a bare Raft node does not have. The plan format,
/// the replay, the normalizer, the generator and the shrinker take them as they are.
/// </summary>
public enum ShopAction
{
    Idle,
    PlaceOrder,
    CutWarehouse,
    RestoreWarehouse,
    DelayPayments,
}

/// <summary>What the consumer's generator sees before each draw.</summary>
public sealed record ShopObservation(IReadOnlyList<string> Warehouses);

/// <summary>The consumer's vocabulary: one fault with its repair, and one dose.</summary>
public sealed class ShopVocabulary : ScenarioVocabulary<ShopAction>
{
    public override string? FaultKeyOf(ScenarioAction<ShopAction> action) =>
        action.Kind == ShopAction.CutWarehouse ? $"cut/{action.Target}" : null;

    public override string? RepairKeyOf(ScenarioAction<ShopAction> action) =>
        action.Kind == ShopAction.RestoreWarehouse ? $"cut/{action.Target}" : null;

    public override long? MinimumValueOf(ScenarioAction<ShopAction> action) =>
        action.Kind == ShopAction.DelayPayments ? 1 : null;
}

/// <summary>The consumer's generator: it draws its own kinds over the package's fault table.</summary>
public sealed class ShopGenerator(SimulationRandom random)
    : ScenarioGenerator<ShopAction, ShopObservation>(random, ShopAction.Idle, maxFaultAgeInActions: 3, maxImpairedFaults: 1)
{
    protected override ScenarioAction<ShopAction> Draw(int index, ShopObservation observation)
    {
        List<(int Weight, int Category)> offers = [(3, 0)];

        if (HasBudget)
            offers.Add((2, 1));

        if (ActiveFaultCount > 0)
            offers.Add((1, 2));

        offers.Add((1, 3));

        return DrawCategory(offers, "shop-category") switch
        {
            0 => new(index, ShopAction.PlaceOrder, Pick(observation, "order-target")),
            1 => CutWarehouse(index, observation),
            2 => DrawHeal(index),
            3 => new(index, ShopAction.DelayPayments, Value: Random.NextInt("delay-ms", 1, 50)),
            _ => Idle(index),
        };
    }

    private ScenarioAction<ShopAction> CutWarehouse(int index, ShopObservation observation)
    {
        string target = Pick(observation, "cut-target");

        return Start(
            new ScenarioAction<ShopAction>(index, ShopAction.CutWarehouse, target),
            key: $"cut/{target}",
            heal: new ScenarioAction<ShopAction>(index, ShopAction.RestoreWarehouse, target),
            costsQuorum: true,
            index);
    }

    private string Pick(ShopObservation observation, string choice) =>
        observation.Warehouses[Random.NextInt(choice, 0, observation.Warehouses.Count)];
}

public sealed class TestConsumerPlans
{
    private static readonly ShopVocabulary Vocabulary = new();

    private static readonly ShopObservation Shops = new(["north", "south", "east"]);

    [Fact]
    public void APlanOfConsumerKinds_RoundTripsThroughTheArtifact()
    {
        List<ScenarioAction<ShopAction>> plan =
        [
            new(0, ShopAction.CutWarehouse, "north"),
            new(1, ShopAction.PlaceOrder, "south"),
            new(2, ShopAction.DelayPayments, Value: 40),
            new(3, ShopAction.RestoreWarehouse, "north"),
        ];

        string text = ScenarioPlan.Format(
            new Dictionary<string, string> { ["seed"] = "42", ["shops"] = "3" }, plan, Vocabulary);

        string[] lines = text.Split('\n');

        Assert.Equal(plan, ScenarioPlan.Parse<ShopAction>(lines));
        Assert.Equal("42", ScenarioPlan.ParseHeader(lines)["seed"]);
        Assert.Contains("002 DelayPayments value=40", text, StringComparison.Ordinal);
    }

    [Fact]
    public void APromotedPlan_LoadsFromTheCorpusFolder()
    {
        string directory = Path.Combine(Path.GetTempPath(), $"consumer-corpus-{Guid.NewGuid():N}");
        Directory.CreateDirectory(directory);

        try
        {
            File.WriteAllText(
                Path.Combine(directory, "order-lost.plan.txt"),
                ScenarioPlan.Format(
                    new Dictionary<string, string> { ["seed"] = "9" },
                    [new ScenarioAction<ShopAction>(0, ShopAction.PlaceOrder, "east")],
                    Vocabulary));

            PlanFile<ShopAction> promoted = Assert.Single(PlanCorpus.Load<ShopAction>(directory));

            Assert.Equal("order-lost.plan.txt", promoted.Name);
            Assert.Equal(9UL, promoted.Seed);
            Assert.Equal(ShopAction.PlaceOrder, Assert.Single(promoted.Actions).Kind);
        }
        finally
        {
            Directory.Delete(directory, recursive: true);
        }
    }

    [Fact]
    public void TheNormalizer_DropsARepairWhoseFaultWasCut()
    {
        List<ScenarioAction<ShopAction>> plan =
        [
            new(0, ShopAction.PlaceOrder, "south"),
            new(5, ShopAction.RestoreWarehouse, "north"),
        ];

        IReadOnlyList<ScenarioAction<ShopAction>> normalized = PlanNormalizer.Normalize(plan, Vocabulary);

        ScenarioAction<ShopAction> kept = Assert.Single(normalized);
        Assert.Equal(new ScenarioAction<ShopAction>(0, ShopAction.PlaceOrder, "south"), kept);
    }

    [Fact]
    public void OneSeed_DrawsOnePlan_AndEveryFaultIsHealed()
    {
        IReadOnlyList<ScenarioAction<ShopAction>> Draw(ulong seed)
        {
            ShopGenerator generator = new(new SimulationRandom(seed));
            List<ScenarioAction<ShopAction>> plan = [];

            for (int action = 0; action < 30; action++)
            {
                plan.Add(generator.Next(Shops));
                Assert.True(generator.ImpairedNodeCount <= 1);
            }

            plan.AddRange(generator.HealAll());
            Assert.Equal(0, generator.ActiveFaultCount);
            return plan;
        }

        IReadOnlyList<ScenarioAction<ShopAction>> first = Draw(1234);

        Assert.Equal(first, Draw(1234));

        int cuts = first.Count(action => action.Kind == ShopAction.CutWarehouse);
        int restores = first.Count(action => action.Kind == ShopAction.RestoreWarehouse);

        Assert.True(cuts > 0, "The seed drew no fault; pick another seed for this test.");
        Assert.Equal(cuts, restores);
    }

    [Fact]
    public async Task TheShrinker_ReducesAPlanOfConsumerKinds()
    {
        // The defect: an order placed while the north warehouse is cut, with payments delayed at
        // least five milliseconds, is lost.
        static Task<ShrinkAttempt> Oracle(IReadOnlyList<ScenarioAction<ShopAction>> plan, CancellationToken _)
        {
            bool cut = false;
            bool delayed = false;

            foreach (ScenarioAction<ShopAction> action in plan)
            {
                switch (action.Kind)
                {
                    case ShopAction.CutWarehouse when action.Target == "north":
                        cut = true;
                        break;
                    case ShopAction.RestoreWarehouse when action.Target == "north":
                        cut = false;
                        break;
                    case ShopAction.DelayPayments when action.Value >= 5:
                        delayed = true;
                        break;
                    case ShopAction.PlaceOrder when cut && delayed:
                        return Task.FromResult(new ShrinkAttempt("invariant:order-lost"));
                }
            }

            return Task.FromResult(new ShrinkAttempt(FailureSignature.None));
        }

        List<ScenarioAction<ShopAction>> plan =
        [
            new(0, ShopAction.PlaceOrder, "east"),
            new(1, ShopAction.CutWarehouse, "south"),
            new(2, ShopAction.CutWarehouse, "north"),
            new(3, ShopAction.DelayPayments, Value: 40),
            new(4, ShopAction.PlaceOrder, "south"),
            new(5, ShopAction.RestoreWarehouse, "south"),
            new(6, ShopAction.PlaceOrder, "north"),
            new(7, ShopAction.RestoreWarehouse, "north"),
            new(8, ShopAction.Idle),
        ];

        PlanShrinker<ShopAction> shrinker = new(Vocabulary, Oracle, new ShrinkOptions<ShopAction> { MaxCandidates = 200 });

        ShrinkResult<ShopAction> result = await shrinker.ShrinkAsync(
            plan, "invariant:order-lost", TestContext.Current.CancellationToken);

        Assert.Equal(
            [ShopAction.CutWarehouse, ShopAction.DelayPayments, ShopAction.PlaceOrder],
            result.Shrunk.Select(action => action.Kind));
        Assert.InRange(result.Shrunk[1].Value, 5, 39);

        // The shrunk artifact is a plan the parser reads back.
        Assert.Equal(result.Shrunk, ScenarioPlan.Parse<ShopAction>(result.Describe().Split('\n')));
    }
}
