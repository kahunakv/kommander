// The simulation primitives moved to the packable Kommander.Simulation assembly. These usings keep
// the tests reading as they did: the primitives are in scope everywhere, and the plan types keep
// their Kommander names as aliases of the generic types closed over the Kommander fault vocabulary.

global using Kommander.Simulation;
global using Kommander.Simulation.History;
global using Kommander.Simulation.Invariants;
global using Kommander.Simulation.Plans;
global using Kommander.Simulation.Random;
global using Kommander.Simulation.Replay;
global using Kommander.Simulation.Scheduling;
global using Kommander.Simulation.Shrinking;
global using Kommander.Simulation.Time;
global using Kommander.Simulation.Transport;
global using Kommander.Simulation.WAL;

global using RandomScenarioAction = Kommander.Simulation.Plans.ScenarioAction<Kommander.Tests.Simulation.Scenarios.Random.RandomScenarioActionKind>;
global using PlanOracle = Kommander.Simulation.Shrinking.PlanOracle<Kommander.Tests.Simulation.Scenarios.Random.RandomScenarioActionKind>;
global using PlanShrinker = Kommander.Simulation.Shrinking.PlanShrinker<Kommander.Tests.Simulation.Scenarios.Random.RandomScenarioActionKind>;
global using ShrinkOptions = Kommander.Simulation.Shrinking.ShrinkOptions<Kommander.Tests.Simulation.Scenarios.Random.RandomScenarioActionKind>;
global using ShrinkResult = Kommander.Simulation.Shrinking.ShrinkResult<Kommander.Tests.Simulation.Scenarios.Random.RandomScenarioActionKind>;
