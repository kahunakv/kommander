# Kommander.Simulation

Deterministic simulation testing (DST) primitives for Kommander. Use them to run real
`RaftManager` nodes, or your own nodes that contain one, under a clock, a wire and a disk that
your harness controls. Then check invariants after each step, and replay and shrink a failed plan.

The assembly uses only the public API of Kommander. Whatever it does, your harness can do too.

## What is in the package

| Namespace | Contents |
| --- | --- |
| `Kommander.Simulation.Time` | `VirtualTickSource`: the clock that every node reads, which only the harness moves |
| `Kommander.Simulation.Transport` | `SimulatedTransport`: an `ICommunication` that can hold, drop, duplicate, freeze and partition traffic |
| `Kommander.Simulation.WAL` | `SimulatedWAL`: an `IWAL` with an fsync window, crash loss and storage faults |
| `Kommander.Simulation.Random` | `SimulationRandom`: the seeded source of every decision, with named choices |
| `Kommander.Simulation.Replay` | the replay log: write a run, read it back, find where a replay diverged |
| `Kommander.Simulation.Plans` | `ScenarioAction<TKind>`, `ScenarioVocabulary<TKind>`, the plan file format, `PlanCorpus`, and `ScenarioGenerator<TKind, TObservation>` |
| `Kommander.Simulation.Shrinking` | `PlanShrinker<TKind>`, `PlanNormalizer`, `FailureSignature`, `ReproductionRate` |
| `Kommander.Simulation.History` | `ClientHistory`, `ClientHistoryChecker` and `EntryFingerprint`: what clients were told, checked against the log |
| `Kommander.Simulation.Invariants` | `ClusterInvariantSet`: the per-step Raft rules |

## Build a node

A node is a real `RaftManager` with three edges replaced. Set these on `RaftConfiguration`:

```csharp
RaftConfiguration configuration = new()
{
    // ... host, port, partitions, timeouts ...
    TickSource = clock,                       // one VirtualTickSource for the whole cluster
    EnableInternalTimers = false,             // the harness posts each tick
    EnableInternalSchedulingThreads = false,  // the harness runs each executor, WAL batch and message
    EnableSharedExecutorPool = true,          // required by the line above
    ElectionTimeoutSeed = seed + nodeIndex,   // election randomness from the seed
};

RaftManager manager = new(
    configuration,
    new StaticDiscovery(peers),
    new SimulatedWAL(logger, () => clock.LogicalMilliseconds),
    transport,                                // one SimulatedTransport for the whole cluster
    new HybridLogicalClock(() => epochMilliseconds + clock.LogicalMilliseconds),
    logger);
```

Then publish the routing table with `transport.SetNodes(...)`, call `UpdateNodes()` on every node,
and start `JoinCluster()` on every node. A join completes only while you drive the cluster, because
the first election needs ticks.

`Kommander.Simulation.Tests/ConsumerCluster.cs` is a complete three-node harness written this way.

## Drive the nodes

With `EnableInternalSchedulingThreads = false` a node advances only when you call its driver,
`RaftManager.SchedulingDriver`. One step of a cluster is:

1. Move the clock: `clock.AdvanceBy(milliseconds)`.
2. Post the ticks: `manager.TimerService.TriggerCheckLeader()` on every node. Start
   `manager.UpdateNodes()` on its own cadence, and do not await it.
3. Deliver the wire: `await transport.DeliverAll()`.
4. Drive rounds until the cluster is idle.

One driving round is:

1. Start `SchedulingDriver.PumpExecutorsAsync()` on every node that has no drain in flight. Do not
   await it.
2. Call `SchedulingDriver.PumpWriteAheadLog()` on every node.
3. Call `await SchedulingDriver.FlushTransportAsync()` on every node, also on a node whose drain is in
   flight.
4. Deliver the wire again.

The rule in step 1 is the one that matters. An executor operation can wait for a reply from another
node. A driver that awaits the drain stays inside the one node that it must leave to serve the other,
and the run stops. The cluster is idle when a round moves nothing and no drain is in flight.

## Time

Every elapsed-time gate in Kommander reads `RaftConfiguration.TickSource`. So does every wait that a
client proposal or a leader change can reach: the quorum wait, the deferred-reply bound, the retry
while a proposal is already in flight, and the snapshot transfer step timeout. They wait with
`IMonotonicTickSource.DelayAsync`, and `VirtualTickSource` completes that wait only when you move the
clock past its deadline.

The consequence: a call that waits for time ends only if you step the clock. A proposal at a leader
without a quorum stays pending while the clock is frozen. It answers `ProposalTimeout` once you have
moved the clock past `RaftConfiguration.ProposalTimeout`. So when you await a client call, keep
stepping while it is in flight. `VirtualTickSource.PendingDelayCount` and
`NextDelayDueMilliseconds` tell you what is waiting for time.

To test a wrong wall clock, give each node its own offset in the `HybridLogicalClock` delegate, and
change the offset during the run. `ClusterInvariantSet.CheckHlcLeadBounded` then checks that no node
with a right wall clock was moved ahead by another node. Pass it only the nodes whose own clock was
right for the whole run.

The leadership-barrier drain loops stay on real time on purpose. They wait for write-ahead-log writes
to land, which you complete by pumping the write-ahead log, not by moving time.

## Slow disks

`SimulatedWAL.WriteLatencyMilliseconds` makes a disk slow. `WriteLatencyMode` sets what the latency
does:

- `Logical`, the default, models a disk that lies. A write returns at once. A crash inside the
  latency window loses the write, also when the write was a sync write. Use it to find code that
  trusts an fsync too early.
- `Blocking` models a disk that is slow but keeps the fsync contract. A sync write waits for the
  latency on the simulated clock, and it is durable when it returns. An unsynced write waits in the
  same disk queue, and the next sync write makes it durable. A crash fails each write that still
  waits, and the crash does not wait for the clock.

The blocking mode needs the clock. Create the store with
`new SimulatedWAL(logger, () => clock.LogicalMilliseconds, clock)`. The two-argument constructor
refuses the blocking mode.

The blocking mode needs a node with its own scheduling threads (`EnableInternalSchedulingThreads =
true`). A sync write holds the calling thread until you move the clock. In driven mode that thread
is your driver, so the write would wait for a step that only the driver can run. Call
`ThrowIfDrivenAndBlocking(manager.SchedulingDriver)` when you build a node, to refuse that setup.

Three more things apply to a blocking store:

- A node waits inside the store, so keep stepping the clock while you wait for a client call, a
  read, or a drain. `NextWriteDueMilliseconds` and `PendingDiskWrites` tell you what the store
  waits for.
- Call `CutPower()` before you dispose a crashed node's `RaftManager`. Dispose waits for the
  write-ahead-log threads, and a thread that waits on a clock that nobody moves never ends.
  `CutPower()` fails each waiting write and each later write until `Crash()`.
- `Counters.SyncWritesWaited`, `SimulatedWaitMilliseconds` and `WritesFailedByCrash` tell you
  whether a run reached the slow disk.

## Plans with your own actions

A plan is a list of `ScenarioAction<TKind>`, where `TKind` is your own enum: one member for each
thing your runner can do. Give the plan machinery a `ScenarioVocabulary<TKind>` that says:

- how an action is written (`DescribeParameters`; the default writes the target and the value);
- which actions open a fault and which repair it (`FaultKeyOf`, `RepairKeyOf`), so that
  `PlanNormalizer` drops a repair whose fault a shrink removed;
- which numbers are a dose that the shrinker may lower (`MinimumValueOf`).

`ScenarioPlan.Format` writes a plan artifact: `key=value` header lines, a blank line, one line for
each action. `ScenarioPlan.Parse<TKind>` and `PlanCorpus.Load<TKind>` read it back. Keep the seed in
the header under the key `seed`.

Derive your generator from `ScenarioGenerator<TKind, TObservation>`. The base class keeps the fault
table: it heals a fault past its age bound, caps the faults that cost quorum, queues episodes, and
heals every open fault at the end with `HealAll`. You write `Draw`, and every decision goes through
`Random` under a named choice, so a seed always draws the same plan.

`PlanShrinker<TKind>` cuts a failing plan down. It takes your vocabulary and an oracle that runs one
candidate on a fresh cluster and returns a `ShrinkAttempt` with a failure signature. A candidate is
kept only when it fails for the same reason, so the shrink cannot slide to another defect.

## Client history

`ClientHistory` records what clients were told. For each call, take a position with `Invoke()`, make
the call, and record the answer with `CompleteAppend` or `CompleteRead`. Record every answer,
including timeouts. At the end of a run, `ClientHistoryChecker.Check` compares the history with the
committed log of a converged node. For reads, hash the applied state with `EntryFingerprint.Hash`.
