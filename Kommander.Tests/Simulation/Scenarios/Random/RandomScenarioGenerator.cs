
namespace Kommander.Tests.Simulation.Scenarios.Random;

/// <summary>
/// Draws the next action of a random run from the seed and the cluster's current state, in the
/// Kommander fault vocabulary.
///
/// <para>The fault table, the age bound, the quorum budget and the queued episodes are in
/// <see cref="ScenarioGenerator{TKind, TObservation}"/>, in the packaged simulation assembly. This
/// class draws the Kommander kinds: which categories are legal for the cluster it observes, and
/// which action each category becomes.</para>
///
/// <para><b>Why the budget matters here.</b> A fault that costs the cluster a node takes the
/// quorum budget, so a proposal always has a quorum to reach. Without it, the run spends its time
/// in a cluster that cannot commit, and every proposal there waits out the quorum timeout.</para>
///
/// <para>Every decision goes through <see cref="SimulationRandom"/> under a named choice, so the
/// whole plan is a function of the seed and can be compared between two runs of it.</para>
/// </summary>
public sealed class RandomScenarioGenerator : ScenarioGenerator<RandomScenarioActionKind, RandomScenarioObservation>
{
    private readonly RandomScenarioOptions options;

    public RandomScenarioGenerator(SimulationRandom random, RandomScenarioOptions options)
        : base(
            random,
            RandomScenarioActionKind.Idle,
            (options ?? throw new ArgumentNullException(nameof(options))).MaxFaultAgeInActions,
            options.MaxImpairedNodes)
    {
        this.options = options;
    }

    private bool HasStorageFaultOn(string endpoint) =>
        HasActiveFault(key => key.StartsWith("disk/", StringComparison.Ordinal)
                              && key.EndsWith("/" + endpoint, StringComparison.Ordinal));

    /// <inheritdoc />
    protected override RandomScenarioAction Draw(int index, RandomScenarioObservation observation)
    {
        // Categories are weighted, and only the ones with a legal action take part in the draw.
        // Legality is decided without consuming entropy: a category that drew and then discarded
        // would change every later choice depending on cluster state, and two runs of one seed
        // would still agree only by luck.
        List<(int Weight, int Category)> categories = [];

        void Offer(int weight, int category)
        {
            if (weight > 0)
                categories.Add((weight, category));
        }

        bool canClient = observation.Running.Count > 0;
        bool canNetwork = HasBudget && observation.Running.Count >= 2;
        bool canStorage = HasBudget && observation.Running.Count > 0;
        bool canLifecycle = HasBudget && observation.Running.Count > 0;
        bool canHeal = ActiveFaultCount > 0;

        // A fault nobody writes through teaches nothing, so client operations weigh more while one
        // is active. Measured, not guessed: a validation run over a reintroduced defect showed the
        // search reaching a fault often and a write-during-that-fault rarely.
        int clientWeight = ActiveFaultCount > 0
            ? options.ClientWeight * Math.Max(1, options.ClientWeightDuringFault)
            : options.ClientWeight;

        if (canClient) Offer(clientWeight, 0);
        Offer(options.IdleWeight, 1);
        if (canNetwork) Offer(options.NetworkFaultWeight, 2);
        if (canStorage) Offer(options.StorageFaultWeight, 3);
        if (canLifecycle) Offer(options.LifecycleFaultWeight, 4);
        if (canHeal) Offer(options.HealWeight, 5);
        if (observation.Running.Count > 0) Offer(options.MaintenanceWeight, 7);

        // An outage costs the cluster its leader for as long as it lasts, so it takes the same
        // budget a fault does. It needs a leader to cut off, and it heals inside its own action, so
        // it never joins the fault table.
        if (HasBudget && observation.Leader is not null) Offer(options.OutageWeight, 6);

        // A hung export is armed on the node that would export: the leader. It costs no quorum
        // budget, so only a leader is needed.
        if (observation.Leader is not null) Offer(options.TransferFaultWeight, 8);

        // A late broadcast holds one follower's traffic, so it takes the budget, and it needs a
        // second follower for the leader to commit through.
        if (HasBudget && observation.Leader is not null && observation.Running.Count >= 3)
            Offer(options.LateBroadcastWeight, 9);

        // A quiesced outage costs the cluster its leader like the plain outage does.
        if (HasBudget && observation.Leader is not null)
            Offer(options.QuiescedOutageWeight, 10);

        // A transfer moves leadership without taking a node away, so it needs no budget.
        if (observation.Leader is not null && observation.Running.Count >= 2)
            Offer(options.TransferLeadershipWeight, 11);

        // A read takes nothing away from the cluster, so it needs no budget, only a running node.
        if (observation.Running.Count > 0)
            Offer(options.ReadWeight, 12);

        // A read at a cut leader costs the cluster its leader like an outage does.
        if (HasBudget && observation.Leader is not null && observation.Running.Count >= 3)
            Offer(options.CutLeaderReadWeight, 13);

        // A ring partition cuts most of the cluster's links, so it runs only when no other fault is
        // active and it cannot overlap one. It needs two majorities that share one node: five nodes.
        if (ActiveFaultCount == 0 && observation.Leader is not null && observation.Running.Count >= 5)
            Offer(options.RingPartitionWeight, 14);

        // A node with a wrong clock cannot lead, and a slow one refuses what it receives, so it takes the
        // budget like a node that is down.
        if (HasBudget && observation.Running.Count > 0)
            Offer(options.ClockJumpWeight, 15);

        if (DrawCategory(categories, "action-category") is not { } category)
            return Idle(index);

        return category switch
        {
            0 => DrawClient(index, observation),
            2 => DrawNetwork(index, observation),
            3 => DrawStorage(index, observation),
            4 => DrawLifecycle(index, observation),
            5 => DrawHeal(index),
            7 => DrawMaintenance(index, observation),
            8 => DrawTransfer(index, observation),
            9 => DrawLateBroadcast(index, observation),
            10 => new RandomScenarioAction(index, RandomScenarioActionKind.QuiescedLeaderOutage, observation.Leader),
            11 => DrawLeadershipTransfer(index, observation),
            12 => new RandomScenarioAction(
                index,
                RandomScenarioActionKind.ReadAtNode,
                observation.Running[Random.NextInt("read-target", 0, observation.Running.Count)]),
            13 => new RandomScenarioAction(index, RandomScenarioActionKind.ReadAtCutLeader, observation.Leader),
            14 => DrawRingPartition(index, observation),
            15 => DrawClockJump(index, observation),
            // Two thirds of the outages carry a client write into the disruption. That overlap is
            // the only place a client can be told the wrong thing about its own operation, and the
            // two write variants disrupt different halves of it: one takes the leader away for
            // good, the other takes its quorum away and gives it back.
            6 => new RandomScenarioAction(
                index,
                Random.NextInt("outage-kind", 0, 3) switch
                {
                    0 => RandomScenarioActionKind.AppendAcrossOutage,
                    1 => RandomScenarioActionKind.AppendAcrossQuorumLoss,
                    _ => RandomScenarioActionKind.LeaderOutage,
                },
                observation.Leader),
            _ => DrawIdle(index),
        };
    }

    private RandomScenarioAction DrawIdle(int index) => Idle(index);

    private RandomScenarioAction DrawClient(int index, RandomScenarioObservation observation)
    {
        // A leader whose own disk is refusing writes cannot commit its own entry, so a proposal to
        // it waits out the quorum timeout: ten seconds of simulated time, which the harness has to
        // step through. The state is worth reaching and
        // the wait is not worth paying repeatedly, so the run reaches it through the fault and
        // writes elsewhere while it lasts.
        bool leaderUsable = observation.Leader is not null
                            && observation.Running.Contains(observation.Leader)
                            && !HasStorageFaultOn(observation.Leader);

        List<string> followers = observation.Running
            .Where(endpoint => endpoint != observation.Leader)
            .ToList();

        bool preferFollower = Random.NextInt("client-target", 0, 4) == 0;

        if ((preferFollower || !leaderUsable) && followers.Count > 0)
        {
            int pick = Random.NextInt("client-follower", 0, followers.Count);

            return new RandomScenarioAction(
                index, RandomScenarioActionKind.AppendAtFollower, followers[pick]);
        }

        if (!leaderUsable)
            return DrawIdle(index);

        return new RandomScenarioAction(
            index, RandomScenarioActionKind.AppendAtLeader, observation.Leader);
    }

    private RandomScenarioAction DrawNetwork(int index, RandomScenarioObservation observation)
    {
        (string from, string to) = PickPair(observation);

        if (Random.NextInt("network-kind", 0, 2) == 0)
        {
            RandomScenarioAction action = new(
                index, RandomScenarioActionKind.BlockLink, from, to);

            return Start(
                action,
                key: $"link/{from}/{to}",
                heal: action with { Kind = RandomScenarioActionKind.UnblockLink },
                costsQuorum: true,
                index);
        }

        int copies = Random.NextInt("duplicate-copies", 2, 4);

        RandomScenarioAction duplicate = new(
            index, RandomScenarioActionKind.DuplicateLink, from, to, copies);

        // Duplication costs the cluster nothing it is allowed to notice — the protocol claims its
        // remote calls are idempotent — so it does not count against the quorum budget. It is still
        // healed, because leaving it on for the whole run makes every later message threefold.
        return Start(
            duplicate,
            key: $"duplicate/{from}/{to}",
            heal: duplicate with { Kind = RandomScenarioActionKind.DuplicateLink, Value = 1 },
            costsQuorum: false,
            index);
    }

    private RandomScenarioAction DrawStorage(int index, RandomScenarioObservation observation)
    {
        string target = PickRunning(observation, "storage-target");

        // A slow-disk-only run draws no kind, so a run without the option consumes exactly the
        // entropy it always did.
        int kind = options.SlowDiskOnly ? 2 : Random.NextInt("storage-kind", 0, 3);

        if (kind == 0)
        {
            RandomScenarioAction action = new(index, RandomScenarioActionKind.StarveDisk, target);

            return Start(
                action,
                key: $"disk/starve/{target}",
                heal: action with { Kind = RandomScenarioActionKind.FreeDisk },
                costsQuorum: true,
                index);
        }

        if (kind == 1)
        {
            int writes = Random.NextInt("fail-writes", 1, 6);

            // A transient fault ends itself once the budget of refused writes is spent, so it
            // carries no heal. It still occupies the quorum budget while it lasts: a node refusing
            // writes is a node that cannot acknowledge.
            return Start(
                new RandomScenarioAction(index, RandomScenarioActionKind.FailWrites, target, null, writes),
                key: $"disk/fail/{target}",
                heal: null,
                costsQuorum: true,
                index);
        }

        int latency = Random.NextInt("slow-disk-ms", 20, 200);

        RandomScenarioAction slow = new(
            index, RandomScenarioActionKind.SlowDisk, target, null, latency);

        // A slow disk still acknowledges, so it takes no node out of the majority. What it changes
        // is how much a crash takes, which is the interaction worth having.
        return Start(
            slow,
            key: $"disk/slow/{target}",
            heal: new RandomScenarioAction(index, RandomScenarioActionKind.FastDisk, target),
            costsQuorum: false,
            index);
    }

    private RandomScenarioAction DrawLifecycle(int index, RandomScenarioObservation observation)
    {
        string target = PickRunning(observation, "lifecycle-target");

        if (Random.NextInt("lifecycle-kind", 0, 2) == 0)
        {
            // Drawn only when the option is set, so a plan without blank restarts consumes exactly
            // the entropy it always did.
            bool blank = options.BlankRestartPercent > 0
                         && Random.NextInt("blank-restart", 0, 100) < options.BlankRestartPercent;

            // The same rule for a crash inside a write. It is drawn after the blank restart, so a
            // plan with blank restarts and without this option keeps its entropy too.
            bool duringWrite = options.CrashDuringWritePercent > 0
                               && Random.NextInt("crash-during-write", 0, 100) < options.CrashDuringWritePercent;

            RandomScenarioAction crash = duringWrite
                ? new RandomScenarioAction(
                    index,
                    RandomScenarioActionKind.CrashDuringWrite,
                    target,
                    null,
                    Random.NextInt("crash-write-ms", 50, 300))
                : new RandomScenarioAction(index, RandomScenarioActionKind.CrashNode, target);

            return Start(
                crash,
                key: $"life/crash/{target}",
                heal: new RandomScenarioAction(
                    index,
                    blank ? RandomScenarioActionKind.RestartNodeBlank : RandomScenarioActionKind.RestartNode,
                    target),
                costsQuorum: true,
                index);
        }

        return Start(
            new RandomScenarioAction(index, RandomScenarioActionKind.PauseNode, target),
            key: $"life/pause/{target}",
            heal: new RandomScenarioAction(index, RandomScenarioActionKind.ResumeNode, target),
            costsQuorum: true,
            index);
    }

    /// <summary>
    /// Draws a checkpoint or a retention hold.
    ///
    /// <para>The checkpoint carries no target: it is resolved to whoever leads when it runs, because
    /// only a leader can write one. The hold is a fault with a repair, but it takes no quorum budget
    /// — a node that keeps too much of its log still answers every request.</para>
    /// </summary>
    private RandomScenarioAction DrawMaintenance(int index, RandomScenarioObservation observation)
    {
        // A checkpoint is a full quorum write, so it is gated exactly like a client write: a leader
        // whose own disk refuses writes cannot commit one, and the call then waits out the quorum
        // timeout, ten seconds of simulated time. Leaving this ungated made some runs take minutes
        // when that wait measured real time.
        bool leaderUsable = observation.Leader is not null
                            && observation.Running.Contains(observation.Leader)
                            && !HasStorageFaultOn(observation.Leader);

        if (leaderUsable && Random.NextInt("maintenance-kind", 0, 3) > 0)
            return new RandomScenarioAction(index, RandomScenarioActionKind.Checkpoint, observation.Leader);

        string target = PickRunning(observation, "retention-target");

        return Start(
            new RandomScenarioAction(index, RandomScenarioActionKind.HoldRetention, target),
            key: $"retention/{target}",
            heal: new RandomScenarioAction(index, RandomScenarioActionKind.ReleaseRetention, target),
            costsQuorum: false,
            index);
    }

    /// <summary>
    /// Arms one hung export at the leader.
    ///
    /// <para>Recorded in the fault table with no heal and no quorum cost, for one reason: a second
    /// arm on a node that has not used the first would stack hangs the plan does not show. The age
    /// bound drops the entry silently, as it does for every fault that ends on its own. The hang
    /// itself stays armed on the node until an export uses it.</para>
    /// </summary>
    private RandomScenarioAction DrawTransfer(int index, RandomScenarioObservation observation)
    {
        string leader = observation.Leader!;

        return Start(
            new RandomScenarioAction(index, RandomScenarioActionKind.HangSnapshotExport, leader, null, 1),
            key: $"transfer/hang/{leader}",
            heal: null,
            costsQuorum: false,
            index);
    }

    /// <summary>
    /// Draws a late broadcast to one follower, and in half the draws queues a crash and a restart
    /// of that follower right after it.
    ///
    /// <para>The crash comes at once on purpose. A sync-off row becomes durable when the next synced
    /// write on its partition lands, so any later client write would close the window the crash is
    /// there to test. The restart is queued too, because the crash is not a fault the run is meant to
    /// study for several actions; it is the measurement.</para>
    /// </summary>
    private RandomScenarioAction DrawLateBroadcast(int index, RandomScenarioObservation observation)
    {
        List<string> followers = observation.Running
            .Where(endpoint => endpoint != observation.Leader)
            .ToList();

        string target = followers[Random.NextInt("late-broadcast-target", 0, followers.Count)];

        if (Random.NextInt("late-broadcast-crash", 0, 2) == 0)
        {
            Enqueue(new RandomScenarioAction(0, RandomScenarioActionKind.CrashNode, target));
            Enqueue(new RandomScenarioAction(0, RandomScenarioActionKind.RestartNode, target));
        }

        return new RandomScenarioAction(index, RandomScenarioActionKind.LateBroadcast, target);
    }

    /// <summary>Draws a ring partition around the leader, with a random follower as the straddler.</summary>
    private RandomScenarioAction DrawRingPartition(int index, RandomScenarioObservation observation)
    {
        List<string> followers = observation.Running
            .Where(endpoint => endpoint != observation.Leader)
            .ToList();

        string straddler = followers[Random.NextInt("ring-straddler", 0, followers.Count)];

        return new RandomScenarioAction(
            index, RandomScenarioActionKind.RingPartitionWrite, observation.Leader, straddler);
    }

    /// <summary>
    /// The offsets a clock jump draws from, in milliseconds. A month in both directions is the machine
    /// with the wrong date. Twenty and forty seconds are past a limit of 15 s but near it, so real time
    /// can bring the logical clock of the node back inside the limit within a run. Five seconds is inside
    /// the limit: the peers must accept it and nothing may be refused.
    /// </summary>
    private static readonly long[] ClockJumpOffsets =
        [2_592_000_000, -2_592_000_000, 40_000, -40_000, 20_000, -20_000, 5_000, -5_000];

    /// <summary>
    /// The one node of the run that jumps ahead by more than the limit, once there is one.
    ///
    /// <para>The age bound corrects the wall clock but not the logical clock, which never goes back. So a
    /// node that was fast stays impaired for the rest of the run: its peers refuse it as a leader. A second
    /// such node costs a second member of the quorum, and in a cluster of three the two form a majority
    /// that the healthy node refuses. That node then cannot catch up until real time reaches their clocks.
    /// It is a real state, and the library documents it, but it is outside the budget of one impaired
    /// node.</para>
    /// </summary>
    private string? fastNode;

    /// <summary>
    /// Draws a jump of one node's wall clock, the leader in half of the draws. The leader is where a fast
    /// clock does the most: it stamps every entry and every heartbeat.
    ///
    /// <para>Two of three draws combine the jump with a second event on the same node, because a uniform
    /// draw almost never puts them together and the quorum budget forbids it. In one, the node crashes and
    /// restarts while its clock is wrong, so its new process starts from the wrong time. In the other, the
    /// node is paused across the jump, so everything its peers sent before and during it arrives in one
    /// burst afterwards.</para>
    /// </summary>
    private RandomScenarioAction DrawClockJump(int index, RandomScenarioObservation observation)
    {
        bool atLeader = Random.NextInt("clock-jump-leader", 0, 2) == 0;

        string target = atLeader && observation.Leader is not null
            ? observation.Leader
            : PickRunning(observation, "clock-jump-target");

        long offset = ClockJumpOffsets[Random.NextInt("clock-jump-offset", 0, ClockJumpOffsets.Length)];

        RandomScenarioAction jump = new(index, RandomScenarioActionKind.JumpClock, target, null, offset);
        RandomScenarioAction first = jump;

        // Before the queue is touched: Start refuses a fault that is already active, and the queued half of
        // the event would then run without the jump.
        if (HasActiveFault(key => key == $"clock/{target}"))
            return Idle(index);

        if (jump.Value > options.MaxClockOffsetMs)
        {
            fastNode ??= target;

            if (fastNode != target)
                first = jump = jump with { Value = -jump.Value };
        }

        switch (Random.NextInt("clock-jump-kind", 0, 3))
        {
            case 0:
                Enqueue(new RandomScenarioAction(0, RandomScenarioActionKind.CrashNode, target));
                Enqueue(new RandomScenarioAction(0, RandomScenarioActionKind.RestartNode, target));
                break;

            case 1:
                first = new RandomScenarioAction(index, RandomScenarioActionKind.PauseNode, target);
                Enqueue(jump);
                Enqueue(new RandomScenarioAction(0, RandomScenarioActionKind.ResumeNode, target));
                break;
        }

        return Start(
            first,
            key: $"clock/{target}",
            heal: jump with { Value = 0 },
            costsQuorum: true,
            index);
    }

    /// <summary>Draws a leadership transfer from the leader to one of its running followers.</summary>
    private RandomScenarioAction DrawLeadershipTransfer(int index, RandomScenarioObservation observation)
    {
        List<string> followers = observation.Running
            .Where(endpoint => endpoint != observation.Leader)
            .ToList();

        string target = followers[Random.NextInt("transfer-target", 0, followers.Count)];

        return new RandomScenarioAction(
            index, RandomScenarioActionKind.TransferLeadership, observation.Leader, target);
    }

    /// <summary>
    /// Starts an episode for half the faults with a heal, when
    /// <see cref="RandomScenarioOptions.EnableFaultEpisodes"/> is on. The draw comes after the fault
    /// is recorded, as it always did, so a seed draws the same plan as before the fault table moved
    /// to the package.
    /// </summary>
    protected override void OnFaultStarted(string key, RandomScenarioAction heal)
    {
        if (options.EnableFaultEpisodes && Random.NextInt("episode", 0, 2) == 0)
            StartEpisode(key, heal);
    }

    /// <summary>
    /// Queues the rest of a fault's life: use it, repair it, change leadership, use it again.
    ///
    /// <para><b>Why a template at all, in a random search.</b> The defects worth finding live in
    /// conjunctions, not in single faults. A uniform draw reaches "a disk refused a write" often and
    /// "a disk refused a write, a client wrote through it, the disk recovered, leadership moved, and
    /// a client wrote again" almost never — the five-step order is a small fraction of a
    /// twenty-four action plan, and a validation run over a reintroduced defect measured the
    /// consequence: thirty seeds found nothing a scripted scenario finds every time.</para>
    ///
    /// <para><b>Why this is not teaching to the test.</b> The shape is the life of any fault, not
    /// the recipe for one defect: what breaks, which node, whether an episode happens at all, and
    /// everything between the steps stay random. The template supplies the order; the seed supplies
    /// the content.</para>
    ///
    /// <para>The repair is the fault's own heal, and dequeuing it clears the fault from the table,
    /// so the age bound never repairs the same fault a second time.</para>
    /// </summary>
    private void StartEpisode(string key, RandomScenarioAction heal)
    {
        // Null targets are resolved when the action runs, and the plan records what was actually
        // used. An episode is decided before its steps happen, and the leader it wants is the one
        // in place by then rather than the one in place now.
        Enqueue(new RandomScenarioAction(0, RandomScenarioActionKind.AppendAtLeader));
        Enqueue(heal, key);
        Enqueue(new RandomScenarioAction(0, RandomScenarioActionKind.LeaderOutage));
        Enqueue(new RandomScenarioAction(0, RandomScenarioActionKind.AppendAtLeader));
    }

    private string PickRunning(RandomScenarioObservation observation, string choiceName)
    {
        int pick = Random.NextInt(choiceName, 0, observation.Running.Count);
        return observation.Running[pick];
    }

    private (string From, string To) PickPair(RandomScenarioObservation observation)
    {
        int fromIndex = Random.NextInt("link-from", 0, observation.Running.Count);
        int offset = Random.NextInt("link-to", 1, observation.Running.Count);
        int toIndex = (fromIndex + offset) % observation.Running.Count;

        return (observation.Running[fromIndex], observation.Running[toIndex]);
    }
}
