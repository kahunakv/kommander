# Deterministic simulation testing

A seeded search for states that break Raft, run against real three-node clusters in one process.
This page is for whoever has to act on a failure.

## The three categories

| Category | Where it runs | What it costs |
| --- | --- | --- |
| `DSTSmoke` | every push and pull request | seconds; one short generated run |
| `DSTRandom` | the nightly job | minutes, and grows with the seed count |
| `DSTProbe` | by hand, skipped otherwise | whatever you give it |

`DSTRandom` is excluded from the pull-request job on purpose. Its cost grows with the seed count, and
a seed that fails is a lead to investigate rather than a verdict on the change under review.

## Where the code lives

The primitives are in the packable assembly `Kommander.Simulation`, so a consumer can run the same
kind of simulation over its own nodes: the virtual clock, the simulated transport and write-ahead
log, the seeded random source, the replay log, the plan format with its generator base and shrinker,
the client-history checker, and the cluster invariant rules. `Kommander.Simulation/README.md` says
how to use them.

What stays here is specific to bare Kommander nodes: the cluster harness (`Cluster/`), the Kommander
fault vocabulary and its runner (`Scenarios/Random/`), the invariant runner, the write-ahead trace,
and the tests. `SimulationGlobalUsings.cs` keeps the old names: `RandomScenarioAction`, for example,
is an alias of `ScenarioAction<RandomScenarioActionKind>`.

## Running it

```sh
# Everything a pull request runs.
dotnet test Kommander.Tests/Kommander.Tests.csproj --filter "Category=DSTSmoke"

# The search, at the local default of two swept seeds beside the corpus.
dotnet test Kommander.Tests/Kommander.Tests.csproj --filter "Category=DSTRandom"

# A longer search, from a different region.
KOMMANDER_DST_SEED_BASE=20270101 KOMMANDER_DST_SEED_COUNT=64 \
  dotnet test Kommander.Tests/Kommander.Tests.csproj --filter "Category=DSTRandom"
```

Never run two test commands at once. These tests start real clusters and timing-sensitive state
machines; concurrent runs interfere and produce failures that are about the machine.

## Reproducing a failure the nightly found

Download `dst-artifacts` from the failed run. It holds up to three files per failing seed: the plan
in the order it happened, the entropy the run consumed, and — because the nightly shrinks what it
finds — a reduced plan.

Then one command:

```sh
KOMMANDER_DST_REPLAY_DIR=/path/to/dst-artifacts KOMMANDER_DST_REPLAY_REPEATS=10 \
  dotnet test Kommander.Tests/Kommander.Tests.csproj \
  --filter "FullyQualifiedName~EveryPromotedPlan_StillHoldsEveryCheck"
```

**Replay the plan, not the seed.** A seed fixes the generator's draws, and a draw depends on what the
generator observed in a cluster whose nodes own their own threads. Two runs of one seed can observe
different leaders and diverge from there. The plan removes the generator: the same actions in the
same order, whatever the cluster does between them.

This distinction decides findings. Two failures once looked like load because neither *seed* failed
when re-run alone. Replaying one of the captured *plans* failed three times in ten, with identical
frontiers — the state was real, and the seed had been the wrong unit.

**Read the rate, not the fact.** The replay reports "failed 3 of 10 replays". One in ten and ten in
ten are different findings: the first is a rare state to hunt, the second is a defect to fix.

## Shrinking a plan

A plan of twenty-five actions has two or three that matter. The shrinker runs the re-runs a person
would run by hand.

```sh
KOMMANDER_DST_SHRINK_PLAN=/path/to/random-seed-N.plan.txt \
KOMMANDER_DST_SHRINK_BUDGET=700 \
  dotnet test Kommander.Tests/Kommander.Tests.csproj \
  --filter "FullyQualifiedName~AConfiguredPlan_ShrinksToItsCause"
```

**The probe measures the reproduction rate itself.** It runs the whole plan twenty times first,
counts the failures, and derives an attempt count that catches such a plan nine times in ten. That removes
the worst guess in a shrink: at one attempt per candidate, a plan that fails three times in ten reads
as passing on most candidates, and the shrinker then keeps almost every action and reports a
reduction of nothing — indistinguishable from a plan whose every action matters. Override the derived
count with `KOMMANDER_DST_SHRINK_ATTEMPTS`, and raise `KOMMANDER_DST_SHRINK_PROBE_RUNS` for a plan
rarer than that: if the probe reports the plan held every check, it did not reproduce in the runs it
was given, and the answer is more runs rather than a different plan.

**Read the catch probability the probe prints.** A shrink that removed nothing is only evidence that
every action is needed when that figure is high.

**The cost gets worse as the shrink succeeds.** A shorter plan usually reproduces less often than the
plan it came from, so the attempts needed rise exactly as the search makes progress. A shrink that
stops is worth re-running on its own output. The budget counts cluster runs, not candidates: seven
hundred runs is roughly half an hour for a short plan.

The probe writes the reduced plan beside the file you gave it, as `<name>.shrunk.plan.txt`, and
prints what the shrink cost. That file carries the seed and the bounds but **not** the original run's
step count or measurements — a plan of three actions has nothing to do with the four hundred steps
the plan it came from took.

The nightly does this by itself. `KOMMANDER_DST_SHRINK=1` makes a failing run reduce its own plan and
write a second artifact. The failure is written first, as `random-seed-N.failure.txt`, so a shrink
that is cut short still leaves the finding behind; and `KOMMANDER_DST_SHRINK_MAX_MINUTES` (default
twenty) caps the shrink's wall clock. The cap exists because the test host's hang detector counts
silence between test events, and a whole shrink is one silence: a shrink longer than that window
kills the host with nothing reported. The nightly's window is thirty minutes; change the two
together.

## Promoting a failure

A plan worth keeping goes in `Scenarios/Random/regressions/`, which has its own README. Copy the
file, rename it to say what it is, and it is replayed from then on.

Promote only a plan whose cause is understood. A plan that fails three times in ten is a coin toss in
the standing test set.

## Choosing seeds and bounds

The corpus seeds in `Scenarios/Random/seed-corpus.txt` always run, and each one earned its line by
finding something; the reason is written beside it. The sweep beside them moves with
`KOMMANDER_DST_SEED_BASE` and `KOMMANDER_DST_SEED_COUNT`.

Bounds live in `RandomScenarioOptions`, and each field says why its default is what it is. Two are
worth knowing about:

- `CompactEveryOperations` is the production default, so a generated run never compacts. A run that
  wants compaction lowers it. At eight, roughly one run in eight ends wedged — recorded as a finding
  rather than absorbed.

  Compaction is worth reaching, because it opens a state nothing else does: a follower below the
  leader's first available index cannot be repaired by backfill at all, and only a snapshot install
  can bring it back. So the cadence has its own sweep,
  `AGeneratedRunUnderFrequentCompaction_HoldsEveryCheck`, over the same seeds. Run it with
  `KOMMANDER_DST_COMPACTION_SWEEP=1`. It skips rather than passes when the variable is unset, and it
  is not in the standing set while the one-in-eight wedge is an open question about the cadence.
- `MaxImpairedNodes` is one. Two impaired nodes in a three-node cluster lose quorum, and a leader
  without quorum waits `ProposalTimeout`, ten seconds of simulated time, inside its quorum wait. A
  search that reaches that state stops exploring and spends its steps in the wait.

- The snapshot-rescue sweep, `AGeneratedRunUnderSnapshotRescue_HoldsEveryCheck`, runs with the
  others in `DSTRandom`. Its first full run found a real defect: a backfill anchored exactly at the
  leader's compaction floor that looped forever. It sets `CompactEveryOperations` to eight and
  `CompactionLiveReplicaLagBudget` to four, so a follower really falls below the leader's compaction
  floor, and it turns on `TransferFaultWeight`, which arms a hung application export at the leader.
  Each run prints `snapshotExportsServed` and `snapshotExportsHung`. Read them before you trust a
  pass: most seeds run no rescue at all, and a pass with both at zero tested nothing this sweep is
  for.

  The leader's retention budget is the reason the frequent-compaction sweep rarely reaches a rescue.
  A crashed simulated node can stay alive in the leader's view for the whole run, and at the
  production budget of 100,000 entries the leader never compacts past it.

- The clock-jump sweep, `AGeneratedRunUnderClockJumps_HoldsEveryCheck`, runs with the others in
  `DSTRandom`. `ClockJumpWeight` gives each node its own wall clock and draws `JumpClock`, forward and
  backward, on the leader and on a follower, alone, across a restart, and across a pause.
  `MaxClockOffsetMs` sets the limit under test. The rule `hlc-lead-bounded` judges each node whose wall
  clock was right for the whole run: its logical clock must not lead that wall clock by more than the
  limit plus the slack of a restore. Such a node must also never suspend its limit. Each run prints `jumps`, `leadsJudged` and `highestHealthyLeadMs`.
  A pass with `leadsJudged` at zero tested nothing.

  At most one node in a run goes ahead by more than the limit. The end of the jump corrects the wall
  clock but not the logical clock, so that node stays impaired. Two such nodes of three are a majority
  that the healthy node refuses, and the cluster then cannot converge until real time catches up. That
  is a documented cost of the limit, not a defect.

A plan artifact's header records every bound, and a replay rebuilds them from the file. A plan
replayed at three steps per action is not the plan that failed at six.

## Reading a convergence failure

Two lines in a failure message decide where to look first, and both exist because a finding was
misread without them.

- **`Unobservable:`** names every live node that answered no partition view, with the executor's own
  account of why (`restore incomplete`, `restore failed: …`, `partition not materialized`). A view
  read is a client-kind operation, and the executor refuses those until the partition's WAL restore
  completes — so a node that is running, acking appends and even leading can be absent from the
  views. One real defect was reported as "two followers and no leader"; the leader was the node with no
  view. The idle check now fails with `idle-convergence-unobservable` before it says anything about
  roles, and a run whose `Unobservable:` line is non-empty is about that node, whatever the rest says.
- **`library-invariant`** is the run failing on a rule the library checks itself — a node's term or a
  frontier moved backwards. The library logs these and, in a debug build, throws an exception the
  partition executor catches; neither reached the verdict before. The cluster now records every
  report on its own endpoints and the invariant runner fails the run at the step the report arrived,
  ahead of every other rule. Read the named rule and values; the state three hundred steps later is
  a consequence, not the finding.

## The one liveness rule

Every per-step rule but one is a safety rule, and a cluster with no leader breaks none of them. The
CamusDB fault soak fs11 outage was exactly that shape: the leader was paused, the two live voters
could talk, one granted its vote every round and the other threw the grant away, and the partition
served nothing for the whole 30 s pause. The end-of-run convergence check ran after the pause and
passed.

`available-majority-leads` measures what was wrong. While a majority of nodes is running, refusing
no writes, holding no log hole, not slowed, and connected pairwise in both directions with nothing
filtered, a leader must be reachable from that set within forty election timeouts of simulated
time (ten seconds at the defaults). The clock restarts whenever the set drops below a majority, a
leader becomes reachable, or the transport is holding messages. Each exclusion is a state in which
the library is entitled to have no leader — a starved store cannot persist a vote, a stalled disk
defers its candidacy, a holed log yields the term — so the rule counts time only while none holds.

Read its failure as a vote-path finding, not a log finding: a grant one side gives and the other
discards, a candidacy cooldown that a repeated grant keeps re-arming, a pre-vote denied while a
dead leader still looks fresh. `TestPausedLeaderDivergentTailScenarios` builds the fs11 state on
every run and lowers the bound to eight timeouts, so the rule is what names the defect there; the
random search keeps the default and treats any long leaderless window it reaches as a failure.

## Snapshot transfer timeouts are simulated time

Every simulated node sets `SnapshotTransferStepTimeout` to one second. The library measures that bound
on the node's tick source, and it waits for the deadline with the tick source's `DelayAsync`, so it is
one second of simulated time, about twenty steps. A hung step is abandoned when the harness moves the
clock past the bound, and at no other moment. It used to be a real-time timer: a cluster ran hundreds
of steps inside one real second, and whether a hung transfer step was abandoned inside a scenario's
step budget depended on the speed of the machine.

## The proposal path waits on simulated time

Each wait that a client proposal or a leader change can reach reads the node's tick source:

- the quorum wait (`ProposalTimeout`, ten seconds by default);
- the deferred-reply bound of a propose, commit, rollback or checkpoint call (ten seconds);
- the retry while a partition already has a proposal in flight (ten milliseconds);
- the poll of `WaitForLeaderStableAsync`;
- the applied-frontier wait of a lease read;
- the snapshot transfer step timeout (above).

So with the clock frozen, a proposal at a leader without a quorum stays pending. It answers
`ProposalTimeout` once the harness has moved the clock past `ProposalTimeout`, which costs about two
hundred cheap steps and not ten real seconds. `TestProposalWaitsOnSimulatedTime` shows both halves.

The consequence for a harness: a client call that waits for time ends only if somebody steps the
clock. `SimulationCluster.DriveAsync` does it. When a call makes no progress and no `StepAsync` or
`RunUntilAsync` is running, it steps the cluster in 50 ms steps until the call ends, and counts them
in `SimulationCluster.StallSteps`. A scenario that steps the cluster itself while a call is in flight
is not disturbed: the extra steps happen only when the call is the one thing left.

One wait stays on real time on purpose: the leadership-barrier drain loops in
`RaftPartitionStateMachine` and `WalCompletionRouter`. They wait for write-ahead-log writes to land,
and a driver completes those by pumping the write-ahead log, not by moving time. A wait on a frozen
clock there would hold the executor for ever. The reason is written next to the code.

A hung export stays armed through the heal phase. Ending the hang is the library's job, and a runner
that ended it would repair the state the run is looking for.

## Metrics and the budget

Every generated run measures itself: steps, wall time, invariant time, managed memory, steps per
second, and the share of the run spent checking. The smoke run prints the line on every run.

`KOMMANDER_DST_BUDGET=ci` enforces limits, and both jobs set it. The limits are **stall detectors,
not speed limits**: a run below one step per ten seconds has stopped rather than slowed. The step
floor was five per second on the first attempt and would have failed a correct run on a loaded
machine — the one measurement that mattered was the worst correct run, not the typical one.

## The rule that saves the most time

**Run the control.** This suite is load-sensitive: the same category has taken 1 h 01 m and 2 m 08 s
on one machine, and both runs were correct. A single slow or failing run is never evidence. Re-run
with the change excluded, or replay the plan; either costs minutes and has inverted the conclusion
more than once.
