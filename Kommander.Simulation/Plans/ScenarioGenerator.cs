using Kommander.Simulation.Random;

namespace Kommander.Simulation.Plans;

/// <summary>
/// Draws the actions of a random run, one at a time, and keeps the fault table that makes the
/// plan coherent. A consumer derives from it and draws its own action kinds in
/// <see cref="Draw"/>.
///
/// <para><b>Why the generator holds the fault bookkeeping.</b> Every fault it emits is paired with
/// the action that ends it, and the pairing lives here rather than in the runner so that one place
/// decides both what may break and what must be repaired. A runner that healed on its own would
/// produce a plan that does not describe the run.</para>
///
/// <para><b>Two rules keep a run productive rather than merely random.</b> A budget caps how many
/// faults that cost the cluster a node are active at once (<see cref="HasBudget"/>), so a proposal
/// always has a quorum to reach. And a fault is healed once it is older than the age bound,
/// whether or not the draw asks for it. Without the first, the run spends its time in a cluster
/// that cannot commit. Without the second, faults accumulate and every later action lands on a
/// wedged cluster.</para>
///
/// <para><b>Queued actions.</b> A draw can decide several actions at once with
/// <see cref="Enqueue"/>: a fault, its use, and its repair, for example. Queued actions run before
/// anything else, including the age bound, because the bound exists to stop a fault outliving its
/// usefulness and a queued action is the fault being used.</para>
///
/// <para>Every decision must go through <see cref="Random"/> under a named choice, so the whole
/// plan is a function of the seed and two runs of it can be compared. Nothing in this base class
/// draws from <see cref="Random"/> except <see cref="DrawHeal"/>, <see cref="DrawCategory"/>, and
/// the derived class's own calls, so the order of draws is the derived class's order.</para>
/// </summary>
/// <typeparam name="TKind">The consumer's enum of action kinds.</typeparam>
/// <typeparam name="TObservation">What the generator may see of the cluster before each draw.</typeparam>
public abstract class ScenarioGenerator<TKind, TObservation> where TKind : struct, Enum
{
    /// <summary>
    /// A fault the run has started and not yet ended.
    /// </summary>
    /// <param name="Key">Identity, so the same fault is never started twice.</param>
    /// <param name="StartedAtAction">Action index it began at, for the age bound.</param>
    /// <param name="Heal">The action that ends it, or null when it ends on its own.</param>
    /// <param name="CostsQuorum">Whether it takes a node out of the cluster's working majority.</param>
    private sealed record ActiveFault(
        string Key,
        int StartedAtAction,
        ScenarioAction<TKind>? Heal,
        bool CostsQuorum);

    private readonly List<ActiveFault> active = [];

    private readonly Queue<(ScenarioAction<TKind> Action, string? ClearsKey)> pending = new();

    private readonly TKind idleKind;

    private readonly int maxFaultAgeInActions;

    private readonly int maxImpairedFaults;

    private int actionIndex;

    /// <param name="random">The seeded source of every decision.</param>
    /// <param name="idleKind">The kind of an action that does nothing.</param>
    /// <param name="maxFaultAgeInActions">Actions after which an active fault is healed.</param>
    /// <param name="maxImpairedFaults">Faults that cost quorum that may be active at once.</param>
    protected ScenarioGenerator(
        SimulationRandom random,
        TKind idleKind,
        int maxFaultAgeInActions,
        int maxImpairedFaults)
    {
        ArgumentNullException.ThrowIfNull(random);

        Random = random;
        this.idleKind = idleKind;
        this.maxFaultAgeInActions = maxFaultAgeInActions;
        this.maxImpairedFaults = maxImpairedFaults;
    }

    /// <summary>The seeded source of every decision.</summary>
    protected SimulationRandom Random { get; }

    /// <summary>Faults that are active right now. A test can assert the budget held.</summary>
    public int ActiveFaultCount => active.Count;

    /// <summary>Faults active right now that cost the cluster a node.</summary>
    public int ImpairedNodeCount => active.Count(fault => fault.CostsQuorum);

    /// <summary>Whether another fault that costs quorum may start now.</summary>
    protected bool HasBudget => ImpairedNodeCount < maxImpairedFaults;

    /// <summary>
    /// Chooses the next action.
    ///
    /// <para>Queued actions come first. Then a fault that ends on its own and is past the age bound
    /// is dropped, and a fault with a heal that is past the age bound is healed. Only then does the
    /// derived class draw. The age bound is applied before the draw, so an overdue heal always wins
    /// over a new fault. That ordering is what makes the bound a guarantee rather than a
    /// preference.</para>
    /// </summary>
    public ScenarioAction<TKind> Next(TObservation observation)
    {
        ArgumentNullException.ThrowIfNull(observation);

        int index = actionIndex++;

        if (pending.Count > 0)
        {
            (ScenarioAction<TKind> queued, string? clearsKey) = pending.Dequeue();

            if (clearsKey is not null)
                active.RemoveAll(fault => fault.Key == clearsKey);

            return queued with { Index = index };
        }

        // A fault that ends on its own needs no action. It is dropped silently, because emitting a
        // heal for it would put a line in the plan that the run never performed.
        active.RemoveAll(fault => fault.Heal is null && IsOverdue(fault, index));

        ActiveFault? overdue = active.FirstOrDefault(fault => IsOverdue(fault, index));

        if (overdue is not null)
        {
            active.Remove(overdue);
            return overdue.Heal! with { Index = index };
        }

        return Draw(index, observation);
    }

    /// <summary>
    /// The actions that return the cluster to health, in the order the run broke it.
    ///
    /// <para>Call it once the action budget is spent. A run's last phase must be a healthy cluster,
    /// because convergence is only a promise about a cluster that can still talk to itself, and a
    /// convergence check against a partitioned cluster would report a defect that is really the
    /// fault the run injected.</para>
    /// </summary>
    public IReadOnlyList<ScenarioAction<TKind>> HealAll()
    {
        List<ScenarioAction<TKind>> plan = [];

        foreach (ActiveFault fault in active)
        {
            if (fault.Heal is not null)
                plan.Add(fault.Heal with { Index = actionIndex++ });
        }

        active.Clear();
        return plan;
    }

    /// <summary>
    /// Draws a new action at <paramref name="index"/>. Called when no queued action and no overdue
    /// heal is due.
    /// </summary>
    protected abstract ScenarioAction<TKind> Draw(int index, TObservation observation);

    /// <summary>An action that does nothing, at <paramref name="index"/>.</summary>
    protected ScenarioAction<TKind> Idle(int index) => new(index, idleKind);

    /// <summary>Whether an active fault has a key that matches <paramref name="predicate"/>.</summary>
    protected bool HasActiveFault(Func<string, bool> predicate)
    {
        ArgumentNullException.ThrowIfNull(predicate);

        return active.Any(fault => predicate(fault.Key));
    }

    /// <summary>
    /// Records a fault and returns the action that starts it. A fault whose key is already active
    /// is refused and the action becomes an idle one, because starting the same fault twice would
    /// leave a heal in the table that no longer matches what the cluster is doing.
    ///
    /// <para>When the fault has a heal, <see cref="OnFaultStarted"/> runs after the fault is
    /// recorded, so a derived class can queue the rest of the fault's life.</para>
    /// </summary>
    /// <param name="action">The action that starts the fault.</param>
    /// <param name="key">Identity of the fault.</param>
    /// <param name="heal">The action that ends it, or null when it ends on its own.</param>
    /// <param name="costsQuorum">Whether it takes a node out of the working majority.</param>
    /// <param name="index">Index of the action being drawn.</param>
    protected ScenarioAction<TKind> Start(
        ScenarioAction<TKind> action,
        string key,
        ScenarioAction<TKind>? heal,
        bool costsQuorum,
        int index)
    {
        if (active.Any(fault => fault.Key == key))
            return Idle(index);

        active.Add(new ActiveFault(key, index, heal, costsQuorum));

        if (heal is not null)
            OnFaultStarted(key, heal);

        return action;
    }

    /// <summary>
    /// Called by <see cref="Start"/> after a fault with a heal is recorded. The default does
    /// nothing. Override it to queue an episode with <see cref="Enqueue"/>; pass the fault's key as
    /// <c>clearsKey</c> on the heal, so the age bound never repairs the same fault twice.
    /// </summary>
    protected virtual void OnFaultStarted(string key, ScenarioAction<TKind> heal)
    {
    }

    /// <summary>
    /// Queues an action to run before any later draw. The index is replaced when the action runs.
    /// </summary>
    /// <param name="action">The action to run.</param>
    /// <param name="clearsKey">The key of the fault the action ends, or null.</param>
    protected void Enqueue(ScenarioAction<TKind> action, string? clearsKey = null)
    {
        ArgumentNullException.ThrowIfNull(action);

        pending.Enqueue((action, clearsKey));
    }

    /// <summary>
    /// Heals one active fault, chosen by the choice <c>heal-pick</c>. A fault that ends on its own
    /// becomes an idle action. Call it only while <see cref="ActiveFaultCount"/> is above zero.
    /// </summary>
    protected ScenarioAction<TKind> DrawHeal(int index)
    {
        int pick = Random.NextInt("heal-pick", 0, active.Count);
        ActiveFault fault = active[pick];
        active.RemoveAt(pick);

        return fault.Heal is null
            ? Idle(index)
            : fault.Heal with { Index = index };
    }

    /// <summary>
    /// Draws one category from weighted offers with a single choice named
    /// <paramref name="choiceName"/>, or answers null when no offer has weight.
    ///
    /// <para>Offer only the categories that have a legal action, and decide legality without a
    /// draw. A category that drew and then discarded would change every later choice depending on
    /// cluster state, and two runs of one seed would agree only by luck.</para>
    /// </summary>
    protected int? DrawCategory(IReadOnlyList<(int Weight, int Category)> offers, string choiceName)
    {
        ArgumentNullException.ThrowIfNull(offers);

        int total = 0;

        foreach ((int weight, _) in offers)
            total += Math.Max(0, weight);

        if (total <= 0)
            return null;

        int draw = Random.NextInt(choiceName, 0, total);
        int category = offers[^1].Category;

        foreach ((int weight, int candidate) in offers)
        {
            if (weight <= 0)
                continue;

            if (draw < weight)
            {
                category = candidate;
                break;
            }

            draw -= weight;
        }

        return category;
    }

    private bool IsOverdue(ActiveFault fault, int index) =>
        index - fault.StartedAtAction >= maxFaultAgeInActions;
}
