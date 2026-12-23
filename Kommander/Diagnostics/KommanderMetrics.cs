
using System.Diagnostics.Metrics;
using Kommander.Data;
using Kommander.Scheduling;
using Kommander.WAL.IO;

namespace Kommander.Diagnostics;

/// <summary>
/// Central <see cref="Meter"/> for Kommander.
///
/// <para>All instruments are static and shared for the lifetime of the process.
/// They have zero allocation overhead when no listener (<see cref="MeterListener"/>,
/// OpenTelemetry SDK, dotnet-counters, etc.) is attached.</para>
///
/// <para>The meter name is <c>"Kommander"</c>. Consumers should subscribe to that
/// name to receive all library metrics.</para>
/// </summary>
public static class KommanderMetrics
{
    /// <summary>The name used when creating the <see cref="Meter"/>.</summary>
    public const string MeterName = "Kommander";

    internal static readonly Meter Meter =
        new(MeterName, typeof(KommanderMetrics).Assembly.GetName().Version?.ToString() ?? "1.0");

    // ── Partition executor ────────────────────────────────────────────────────

    /// <summary>Total operations successfully processed by all partition executors.</summary>
    internal static readonly Counter<long> ExecutorOperationsTotal =
        Meter.CreateCounter<long>(
            "raft.executor.operations_total",
            description: "Total operations processed by partition executors, by class.");

    /// <summary>Total client proposals rejected by the admission gate (queue full).</summary>
    internal static readonly Counter<long> ExecutorRejectionsTotal =
        Meter.CreateCounter<long>(
            "raft.executor.rejections_total",
            description: "Total client proposals rejected because the per-partition queue was full.");

    /// <summary>
    /// Dispatch latency for individual operations, in milliseconds, tagged by
    /// <c>partition_id</c> and <c>operation_class</c> (Control/Replication/Client/Maintenance).
    /// </summary>
    internal static readonly Histogram<double> ExecutorOperationDurationMs =
        Meter.CreateHistogram<double>(
            "raft.executor.operation_duration_ms",
            unit: "ms",
            description: "Per-operation dispatch latency in the partition executor, by operation class.");

    /// <summary>
    /// Time one group WAL batch spent inside the storage engine's write call, success or failure alike,
    /// tagged by <c>result</c>. The commit-wait EWMA averages this away; the histogram keeps a single
    /// hung fsync readable as its max.
    /// </summary>
    internal static readonly Histogram<double> WalWriteDurationMs =
        Meter.CreateHistogram<double>(
            "raft.wal.write_duration_ms",
            unit: "ms",
            description: "Storage-engine write time per group WAL batch, success or failure, tagged by result.");

    internal static readonly KeyValuePair<string, object?> WalWriteResultOk = new("result", "ok");
    internal static readonly KeyValuePair<string, object?> WalWriteResultErrored = new("result", "errored");

    /// <summary>
    /// Leaders that stepped down because their own WAL write had been pending past
    /// <see cref="RaftConfiguration.WalStallStepDownTimeout"/>: a leader whose disk stops answering
    /// yields to a replica whose disk is healthy instead of holding the partition until an election.
    /// </summary>
    internal static readonly Counter<long> WalStallStepDownsTotal =
        Meter.CreateCounter<long>(
            "raft.leader.wal_stall_step_downs_total",
            description: "Leader step-downs triggered by the local WAL write stall watchdog.");

    // ── WAL storage engine ────────────────────────────────────────────────────

    /// <summary>
    /// Engine reopens performed by <c>RocksDbWAL</c> to clear a storage error the engine latched and
    /// could not clear on its own (the ENOSPC-at-WAL-creation case), tagged by <c>outcome</c>
    /// (<c>success</c> / <c>failed</c>). Any non-zero value means the node went through a disk-full
    /// episode and healed without a restart; a <c>failed</c> count means it is still trying.
    /// </summary>
    internal static readonly Counter<long> WalEngineReopensTotal =
        Meter.CreateCounter<long>(
            "raft.wal.engine_reopens_total",
            description: "RocksDB WAL engine reopens performed to clear a latched storage error, by outcome.");

    internal static void RecordWalEngineReopen(bool succeeded) =>
        WalEngineReopensTotal.Add(1, new KeyValuePair<string, object?>("outcome", succeeded ? "success" : "failed"));

    /// <summary>
    /// Storage engines that fail-stopped on a <c>Corruption</c> status — at open, or while running —
    /// and now refuse every write (<see cref="WAL.IWAL.GetFailStopReason"/>). Any non-zero value is an
    /// operator action: the damaged directory must be moved aside and the node rebuilt from its peers.
    /// </summary>
    internal static readonly Counter<long> WalEngineFailStopsTotal =
        Meter.CreateCounter<long>(
            "raft.wal.engine_fail_stops_total",
            description: "Storage engines that fail-stopped on a Corruption status and refuse every write.");

    internal static void RecordWalEngineFailStop() => WalEngineFailStopsTotal.Add(1);

    /// <summary>
    /// Opens at which the storage engine's sync ledger attested writes the engine's log no longer held
    /// (a log file truncated or lost after its fsync). Every partition on that engine is quarantined
    /// until a leader reconciles it. Any non-zero value is a storage fault worth an operator's look.
    /// </summary>
    internal static readonly Counter<long> WalLostSyncedWritesTotal =
        Meter.CreateCounter<long>(
            "raft.wal.lost_synced_writes_total",
            description: "Engine opens that found the sync ledger ahead of the replayed log: synced writes were lost.");

    internal static void RecordWalLostSyncedWrites() => WalLostSyncedWritesTotal.Add(1);

    // ── Partition storage integrity ───────────────────────────────────────────

    /// <summary>
    /// Restores that found the log shorter than what the node had acknowledged as durably held
    /// (<see cref="Data.RaftPartitionStorageState.LostAcknowledgedEntries"/>), tagged by
    /// <c>partition_id</c> and <c>outcome</c>: <c>quarantined</c> (the partition withholds votes and
    /// candidacy until the leader replicates past the watermark) or <c>accepted</c>
    /// (<see cref="LostAcknowledgedEntriesPolicy.AcceptAndLog"/>: the loss was accepted by configuration).
    /// </summary>
    internal static readonly Counter<long> StorageLostAcknowledgedEntriesTotal =
        Meter.CreateCounter<long>(
            "raft.storage.lost_acknowledged_entries_total",
            description: "Partition restores that found acknowledged entries missing from the log, by outcome.");

    internal static void RecordLostAcknowledgedEntries(int partitionId, bool accepted) =>
        StorageLostAcknowledgedEntriesTotal.Add(1,
            new KeyValuePair<string, object?>("partition_id", partitionId),
            new KeyValuePair<string, object?>("outcome", accepted ? "accepted" : "quarantined"));

    /// <summary>
    /// Restores that refused consumer replay because the application's durable floor sat below the
    /// WAL compaction floor (<see cref="Data.RaftPartitionStorageState.ApplicationFloorBelowCompaction"/>):
    /// the entries the application needed were already compacted, so only a snapshot can repair it.
    /// </summary>
    internal static readonly Counter<long> StorageApplicationFloorBelowCompactionTotal =
        Meter.CreateCounter<long>(
            "raft.storage.application_floor_below_compaction_total",
            description: "Partition restores that refused replay because the application floor was below the compaction floor.");

    internal static void RecordApplicationFloorBelowCompaction(int partitionId) =>
        StorageApplicationFloorBelowCompactionTotal.Add(1, new KeyValuePair<string, object?>("partition_id", partitionId));

    /// <summary>
    /// Transitions of a partition's storage state into and out of a quarantine, tagged by
    /// <c>partition_id</c>, <c>state</c> (the <see cref="Data.RaftPartitionStorageState"/> name) and
    /// <c>direction</c> (<c>entered</c> / <c>exited</c>). The difference of the two directions per
    /// partition and state is the number currently quarantined; a partition that enters and never
    /// exits is one whose repair (leader re-replication, a snapshot, an operator) has not happened.
    /// </summary>
    internal static readonly Counter<long> StorageQuarantineTransitionsTotal =
        Meter.CreateCounter<long>(
            "raft.storage.quarantine_transitions_total",
            description: "Partition storage-state transitions into and out of a quarantine, by state and direction.");

    internal static void RecordStorageQuarantine(int partitionId, Data.RaftPartitionStorageState state, bool entered) =>
        StorageQuarantineTransitionsTotal.Add(1,
            new KeyValuePair<string, object?>("partition_id", partitionId),
            new KeyValuePair<string, object?>("state", state.ToString()),
            new KeyValuePair<string, object?>("direction", entered ? "entered" : "exited"));

    // ── WAL scheduler ─────────────────────────────────────────────────────────

    /// <summary>Total WAL write batches dispatched to the storage adapter.</summary>
    internal static readonly Counter<long> WalBatchesTotal =
        Meter.CreateCounter<long>(
            "raft.wal.batches_total",
            description: "Total WAL write batches dispatched to the storage adapter.");

    /// <summary>
    /// WAL write batches that paid a sync. Against <c>raft.wal.batches_total</c> it separates the
    /// synced writes from the sync-off marker writes, and against the proposal rate it gives the
    /// syncs for each round: with several partitions written back to back on one engine, well below
    /// one for each proposal means the partitions share their syncs.
    /// </summary>
    internal static readonly Counter<long> WalSyncBatchesTotal =
        Meter.CreateCounter<long>(
            "raft.wal.sync_batches_total",
            description: "WAL write batches dispatched to the storage adapter with a sync.");

    /// <summary>
    /// Times the WAL scheduler held a synced write for a partition it expected back and the partition
    /// did not come inside the return window (<see cref="RaftConfiguration.WalGroupCommitReturnWindow"/>).
    /// Each one cost a batch up to the window. Occasional misses are normal; a sustained rate means
    /// the window does not fit the workload.
    /// </summary>
    internal static readonly Counter<long> WalReturnsMissedTotal =
        Meter.CreateCounter<long>(
            "raft.wal.returns_missed_total",
            description: "Times a partition the WAL scheduler waited for did not return inside the return window.");

    /// <summary>Total individual WAL write operations completed.</summary>
    internal static readonly Counter<long> WalOperationsTotal =
        Meter.CreateCounter<long>(
            "raft.wal.operations_total",
            description: "Total individual WAL write operations completed.");

    /// <summary>
    /// Distribution of WAL write batch sizes (number of operations per flush).
    /// Use this to validate scheduler batching efficiency under load.
    /// </summary>
    internal static readonly Histogram<int> WalBatchSize =
        Meter.CreateHistogram<int>(
            "raft.wal.batch_size",
            description: "Distribution of WAL write batch sizes (operations per storage flush).");

    /// <summary>
    /// Entries between the application-durability floor and the last checkpoint, sampled once per
    /// compaction pass when an <see cref="IApplicationDurabilityProvider"/> is configured. A value
    /// bounded by the application's flush cadence is healthy; sustained growth means the
    /// application flusher is falling behind (or stalled) and the WAL is being retained for it.
    /// </summary>
    internal static readonly Histogram<long> WalDurabilityFloorLag =
        Meter.CreateHistogram<long>(
            "raft.wal.durability_floor_lag",
            description: "Entries between the application-durability floor and the last checkpoint, per compaction pass.");

    /// <summary>
    /// Compaction passes that removed nothing because every remaining removable entry sits above
    /// the application-durability floor. A sustained rate indicates a stalled application flusher
    /// (the WAL grows without bound until the floor advances).
    /// </summary>
    internal static readonly Counter<long> WalCompactionBlockedByDurabilityFloorTotal =
        Meter.CreateCounter<long>(
            "raft.wal.compaction_blocked_by_durability_floor_total",
            description: "Compaction passes fully blocked by the application-durability floor.");

    /// <summary>
    /// Every compaction pass that was invoked, tagged by <c>partition_id</c> and <c>outcome</c>:
    /// <c>no_checkpoint</c> (nothing has checkpointed, so there is no floor to compact to),
    /// <c>floor_not_positive</c> (a composed retention floor left nothing removable),
    /// <c>effective</c> (the pass reached <c>CompactLogsOlderThan</c>), or <c>failed</c>.
    ///
    /// <para>The sum across outcomes is "passes invoked", so invoked-vs-effective is readable from
    /// telemetry alone. This exists because a WAL that never shrinks used to produce no signal at
    /// all: the passes fired and returned before the first log statement, making "the threshold was
    /// never reached" indistinguishable from "every pass found no checkpoint" on a dashboard.</para>
    /// </summary>
    internal static readonly Counter<long> WalCompactionPassesTotal =
        Meter.CreateCounter<long>(
            "raft.wal.compaction_passes_total",
            description: "Compaction passes invoked, by outcome (no_checkpoint/floor_not_positive/effective/failed).");

    /// <summary>Outcome tag values for <see cref="WalCompactionPassesTotal"/>.</summary>
    internal static class CompactionOutcome
    {
        internal const string NoCheckpoint = "no_checkpoint";
        internal const string FloorNotPositive = "floor_not_positive";
        internal const string Effective = "effective";
        internal const string Failed = "failed";
    }

    /// <summary>Counts one invoked compaction pass, tagged by partition and outcome.</summary>
    internal static void RecordCompactionPass(int partitionId, string outcome) =>
        WalCompactionPassesTotal.Add(1,
            new KeyValuePair<string, object?>("partition_id", partitionId),
            new KeyValuePair<string, object?>("outcome", outcome));

    /// <summary>Records the durability-floor lag for one compaction pass, tagged by partition.</summary>
    internal static void RecordDurabilityFloorLag(int partitionId, long lag) =>
        WalDurabilityFloorLag.Record(lag, new KeyValuePair<string, object?>("partition_id", partitionId));

    /// <summary>Counts one compaction pass fully blocked by the durability floor, tagged by partition.</summary>
    internal static void RecordCompactionBlockedByDurabilityFloor(int partitionId) =>
        WalCompactionBlockedByDurabilityFloorTotal.Add(1, new KeyValuePair<string, object?>("partition_id", partitionId));

    // ── Consensus invariants ──────────────────────────────────────────────────

    /// <summary>
    /// Consensus invariant violations, tagged by <c>partition_id</c> and <c>invariant</c>.
    ///
    /// <para>Any non-zero value is a defect, not a tuning signal: every invariant behind this
    /// counter is a rule the protocol says cannot be broken. It exists so a release build — which
    /// is what a Jepsen run and a Caraxes soak execute — reports the first divergence at the
    /// transition that caused it, instead of leaving a checker to infer it later from the
    /// symptom. Alert on any increment.</para>
    /// </summary>
    internal static readonly Counter<long> InvariantViolationsTotal =
        Meter.CreateCounter<long>(
            "raft.invariant.violations_total",
            description: "Consensus invariant violations detected in the product code, by invariant name.");

    internal static void RecordInvariantViolation(int partitionId, string invariant) =>
        InvariantViolationsTotal.Add(
            1,
            new KeyValuePair<string, object?>("partition_id", partitionId),
            new KeyValuePair<string, object?>("invariant", invariant));

    /// <summary>
    /// Backfill batches skipped (WAL range read and all) because recent batches to the peer
    /// shipped without its reported commit frontier advancing and the no-progress pause had not
    /// elapsed. A sustained rate on one partition means a follower is acknowledging batches it
    /// cannot commit — the leader is pacing what would otherwise be a network-speed WAL read loop.
    /// </summary>
    internal static readonly Counter<long> BackfillNoProgressPausesTotal =
        Meter.CreateCounter<long>(
            "raft.backfill.no_progress_pauses_total",
            description: "Backfill batches skipped because the peer's commit frontier is not advancing and the pause has not elapsed.");

    /// <summary>
    /// No-progress backfill episodes that crossed the warning threshold: a follower kept
    /// acknowledging batches without its commit frontier advancing, long enough that the leader
    /// re-anchored and backed off to the pause cap. Should stay 0 on a healthy cluster; each
    /// increment has a matching leader Warning naming the peer, the anchor, and the frontier.
    /// </summary>
    internal static readonly Counter<long> BackfillNoProgressEpisodesTotal =
        Meter.CreateCounter<long>(
            "raft.backfill.no_progress_episodes_total",
            description: "Backfill no-progress episodes that crossed the warning threshold.");

    /// <summary>
    /// Ack fast-path re-supplies not sent because every entry the peer is missing is already on the
    /// wire to it as a live commit or rollback broadcast. One per proposal is the steady state of a
    /// three-voter partition under write load (the slower follower's propose ack); each is a WAL
    /// range read, an <c>AppendLogs</c> and a follower WAL write the leader no longer spends.
    /// </summary>
    internal static readonly Counter<long> BackfillResupplySkippedInFlightTotal =
        Meter.CreateCounter<long>(
            "raft.backfill.resupply_skipped_in_flight_total",
            description: "Ack-path backfill re-supplies skipped because the peer's missing commits are already in flight to it.");

    /// <summary>Counts one re-supply skipped as already in flight, tagged by partition. Hot path: no tag boxing without a listener.</summary>
    internal static void RecordResupplySkippedInFlight(int partitionId)
    {
        if (BackfillResupplySkippedInFlightTotal.Enabled)
            BackfillResupplySkippedInFlightTotal.Add(1, new KeyValuePair<string, object?>("partition_id", partitionId));
    }

    /// <summary>Counts one paced-skip of a backfill batch, tagged by partition.</summary>
    internal static void RecordBackfillNoProgressPause(int partitionId) =>
        BackfillNoProgressPausesTotal.Add(1, new KeyValuePair<string, object?>("partition_id", partitionId));

    /// <summary>Counts one warned no-progress backfill episode, tagged by partition.</summary>
    internal static void RecordBackfillNoProgressEpisode(int partitionId) =>
        BackfillNoProgressEpisodesTotal.Add(1, new KeyValuePair<string, object?>("partition_id", partitionId));

    /// <summary>
    /// No-progress escalations the probe withheld because the peer was seeded by a snapshot
    /// install recently and is still inside the grace it was given to close the lag that install
    /// handed it (<c>RaftConfiguration.BackfillSeededCatchUpGraceCap</c>). One per ship that would
    /// otherwise have escalated.
    /// </summary>
    internal static readonly Counter<long> BackfillNoProgressEscalationsDeferredTotal =
        Meter.CreateCounter<long>(
            "raft.backfill.no_progress_escalations_deferred_total",
            description: "No-progress snapshot escalations deferred because the peer was seeded by a snapshot install recently.");

    internal static void RecordBackfillNoProgressEscalationDeferred(int partitionId) =>
        BackfillNoProgressEscalationsDeferredTotal.Add(1, new KeyValuePair<string, object?>("partition_id", partitionId));

    /// <summary>
    /// Entry-carrying backfill batches not sent because the peer's acks report a durable-write stall
    /// (<c>CompleteAppendLogsRequest.WalStallMs</c> at or above <c>WalStallWarnThreshold</c>): a
    /// batch shipped to a stalled disk can only queue or be refused there.
    /// </summary>
    internal static readonly Counter<long> BackfillWalStallPausesTotal =
        Meter.CreateCounter<long>(
            "raft.backfill.wal_stall_pauses_total",
            description: "Backfill batches skipped because the peer reports a durable-write stall; they ship once its disk answers.");

    internal static void RecordBackfillWalStallPause(int partitionId) =>
        BackfillWalStallPausesTotal.Add(1, new KeyValuePair<string, object?>("partition_id", partitionId));

    /// <summary>
    /// Entry-carrying AppendEntries a follower refused at its receive path because a whole-partition
    /// snapshot install held its partition executor (<c>RaftOperationStatus.FollowerInstallingSnapshot</c>).
    /// Each one would otherwise have waited behind the install in the executor's unbounded queue.
    /// </summary>
    internal static readonly Counter<long> AppendsRefusedWhileInstallingTotal =
        Meter.CreateCounter<long>(
            "raft.follower.appends_refused_while_installing_total",
            description: "Entry-carrying appends a follower refused without queueing because a snapshot install held its partition executor.");

    internal static void RecordAppendRefusedWhileInstalling(int partitionId) =>
        AppendsRefusedWhileInstallingTotal.Add(1, new KeyValuePair<string, object?>("partition_id", partitionId));

    /// <summary>
    /// Entry-carrying sends (live proposals and backfill batches) a leader withheld from a peer it is
    /// seeding by snapshot: the peer cannot apply them before the install, and queueing them there is
    /// what ran a follower out of memory mid-install.
    /// </summary>
    internal static readonly Counter<long> SeedingPeerSendsSkippedTotal =
        Meter.CreateCounter<long>(
            "raft.backfill.seeding_peer_sends_skipped_total",
            description: "Entry-carrying sends withheld from a peer the leader is seeding by snapshot; they resume from the installed boundary.");

    internal static void RecordSeedingPeerSendSkipped(int partitionId) =>
        SeedingPeerSendsSkippedTotal.Add(1, new KeyValuePair<string, object?>("partition_id", partitionId));

    /// <summary>
    /// Heartbeat rounds in which the leader raised the live-replica retention budget it publishes so the
    /// WAL keeps every entry from the index a peer is being seeded at (or was just seeded at and is
    /// catching up from), past the rate-scaled budget: the first backfill after an install must be
    /// contiguous whatever the install took.
    /// </summary>
    internal static readonly Counter<long> SeededPeerRetentionHoldsTotal =
        Meter.CreateCounter<long>(
            "raft.compaction.seeded_peer_retention_holds_total",
            description: "Heartbeat rounds whose published retention budget was raised to keep the log from a peer's snapshot install boundary.");

    internal static void RecordSeededPeerRetentionHold(int partitionId) =>
        SeededPeerRetentionHoldsTotal.Add(1, new KeyValuePair<string, object?>("partition_id", partitionId));

    /// <summary>
    /// Refused-backfill escalations that did NOT start a snapshot transfer because the peer reports
    /// a durable-write stall. One per refused heartbeat while the stall lasts; the deferral logs once
    /// per episode.
    /// </summary>
    internal static readonly Counter<long> SnapshotTransfersDeferredWalStallTotal =
        Meter.CreateCounter<long>(
            "raft.snapshot.transfers_deferred_wal_stall_total",
            description: "Snapshot escalations deferred because the below-floor peer reports a durable-write stall; the transfer starts once its disk answers.");

    internal static void RecordSnapshotDeferredForWalStall(int partitionId) =>
        SnapshotTransfersDeferredWalStallTotal.Add(1, new KeyValuePair<string, object?>("partition_id", partitionId));

    /// <summary>
    /// Escalations that did NOT start a snapshot transfer because the peer's gap-aware commit frontier
    /// already reaches this leader's checkpoint: the transfer would carry nothing the peer lacks. One
    /// per escalation attempt held; the no-progress probe logs the hold once per episode. A follower
    /// whose durable frontier trails its commit frontier (unflushed writes after a pause) lands here
    /// rather than in <c>raft.snapshot.transfers_started_total</c>.
    /// </summary>
    internal static readonly Counter<long> SnapshotTransfersWithheldPeerReachesCheckpointTotal =
        Meter.CreateCounter<long>(
            "raft.snapshot.transfers_withheld_peer_reaches_checkpoint_total",
            description: "Snapshot escalations withheld because the peer's commit frontier already reaches the leader's checkpoint; the log above it is the repair.");

    internal static void RecordSnapshotWithheldPeerReachesCheckpoint(int partitionId) =>
        SnapshotTransfersWithheldPeerReachesCheckpointTotal.Add(1, new KeyValuePair<string, object?>("partition_id", partitionId));

    /// <summary>
    /// Snapshot sessions this node refused to open because its OWN disk reports a durable-write
    /// stall (the receiver-side guard, for a leader that has not heard the peer's report).
    /// </summary>
    internal static readonly Counter<long> SnapshotInstallsRefusedWalStallTotal =
        Meter.CreateCounter<long>(
            "raft.snapshot.installs_refused_wal_stall_total",
            description: "Snapshot sessions refused at the opener because the local WAL reports a durable-write stall.");

    internal static void RecordSnapshotInstallRefusedForWalStall(int partitionId) =>
        SnapshotInstallsRefusedWalStallTotal.Add(1, new KeyValuePair<string, object?>("partition_id", partitionId));

    /// <summary>
    /// Pending snapshot-receive sessions dropped because a newer session of the same partition made them
    /// obsolete (a retry from the same leader, or a transfer from a higher leader term).
    /// </summary>
    internal static readonly Counter<long> SnapshotReceiveSessionsSupersededTotal =
        Meter.CreateCounter<long>(
            "raft.snapshot.receive_sessions_superseded_total",
            description: "Pending snapshot-receive sessions dropped because a newer session of the same partition replaced them.");

    internal static void RecordSnapshotReceiveSessionSuperseded(int partitionId) =>
        SnapshotReceiveSessionsSupersededTotal.Add(1, new KeyValuePair<string, object?>("partition_id", partitionId));

    /// <summary>
    /// Snapshot-receive sessions moved from memory to a spill file because staging them in memory would
    /// have exceeded the staging memory budget.
    /// </summary>
    internal static readonly Counter<long> SnapshotReceiveSessionsSpilledTotal =
        Meter.CreateCounter<long>(
            "raft.snapshot.receive_sessions_spilled_total",
            description: "Snapshot-receive sessions moved to a spill file to stay within the staging memory budget.");

    internal static void RecordSnapshotReceiveSessionSpilled(int partitionId) =>
        SnapshotReceiveSessionsSpilledTotal.Add(1, new KeyValuePair<string, object?>("partition_id", partitionId));

    /// <summary>
    /// Snapshot chunks not staged because an install of the same partition was queued or running on
    /// this node. The sender is told to wait for that install (or refused, if it does not poll).
    /// </summary>
    internal static readonly Counter<long> SnapshotReceiveSessionsRefusedInstallingTotal =
        Meter.CreateCounter<long>(
            "raft.snapshot.receive_sessions_refused_installing_total",
            description: "Snapshot chunks not staged because an install of the same partition was queued or running.");

    internal static void RecordSnapshotReceiveSessionRefusedInstalling(int partitionId) =>
        SnapshotReceiveSessionsRefusedInstallingTotal.Add(1, new KeyValuePair<string, object?>("partition_id", partitionId));

    /// <summary>
    /// How long a snapshot install took on this node, from the terminal chunk to the install's outcome
    /// (the wait for the partition executor included), tagged by <c>partition_id</c> and <c>outcome</c>.
    /// </summary>
    internal static readonly Histogram<double> SnapshotInstallDurationMs =
        Meter.CreateHistogram<double>(
            "raft.snapshot.install_duration_ms",
            unit: "ms",
            description: "Duration of a follower-side snapshot install, from the terminal chunk to its outcome.");

    internal static void RecordSnapshotInstallDuration(int partitionId, SnapshotInstallOutcome outcome, double elapsedMs) =>
        SnapshotInstallDurationMs.Record(elapsedMs,
            new KeyValuePair<string, object?>("partition_id", partitionId),
            new KeyValuePair<string, object?>("outcome", OutcomeTag(outcome)));

    private static string OutcomeTag(SnapshotInstallOutcome outcome) => outcome switch
    {
        SnapshotInstallOutcome.Installed => "installed",
        SnapshotInstallOutcome.SkippedAlreadyCovered => "skipped",
        _ => "rejected",
    };

    /// <summary>
    /// Restores whose WAL read was narrowed by the soft checkpoint: the application-durability
    /// floor sat above the last hard checkpoint, so replay started at the floor instead. This is
    /// the signal that cold-restart replay is bounded by the application's flush lag rather than
    /// by the retained log length.
    /// </summary>
    internal static readonly Counter<long> WalRestoreNarrowedBySoftFloorTotal =
        Meter.CreateCounter<long>(
            "raft.wal.restore_narrowed_by_soft_floor_total",
            description: "Partition restores whose replay was narrowed to the application-durability floor (soft checkpoint).");

    /// <summary>Counts one restore narrowed by the soft checkpoint, tagged by partition.</summary>
    internal static void RecordRestoreNarrowedBySoftFloor(int partitionId) =>
        WalRestoreNarrowedBySoftFloorTotal.Add(1, new KeyValuePair<string, object?>("partition_id", partitionId));

    /// <summary>
    /// Restores that merged the padded HLC floor into the node clock because the restore read did not
    /// hold the entry whose timestamp wrote that floor (an empty log, a log that holds only a snapshot
    /// boundary, or newest entries that were truncated or lost). Each one can move the node clock up to the floor slack (10 s) ahead
    /// of real time, and HLC-measured application leases then end early. A restore that holds its
    /// newest entry merges that entry's exact timestamp and is not counted. If this counter rises
    /// often, the wait-at-restore alternative of the HLC restore design becomes worth its cost.
    /// </summary>
    internal static readonly Counter<long> WalRestoreHlcFloorFallbackTotal =
        Meter.CreateCounter<long>(
            "raft.wal.restore_hlc_floor_fallback_total",
            description: "Partition restores that merged the padded persisted HLC floor because the restore read lacked the entry that wrote it.");

    /// <summary>Counts one restore that merged the padded HLC floor, tagged by partition.</summary>
    internal static void RecordRestoreHlcFloorFallback(int partitionId) =>
        WalRestoreHlcFloorFallbackTotal.Add(1, new KeyValuePair<string, object?>("partition_id", partitionId));

    /// <summary>
    /// Entries a compaction pass retained below the checkpoint for a live, acking follower (the
    /// live-replica lag budget). A persistently large value for one partition means a follower is
    /// chronically behind but still being served by backfill instead of snapshots.
    /// </summary>
    internal static readonly Histogram<long> WalCompactionLiveReplicaHold =
        Meter.CreateHistogram<long>(
            "raft.wal.compaction_live_replica_hold_entries",
            description: "Entries retained below the checkpoint for a live lagging follower, per pass.");

    internal static readonly Histogram<long> WalCompactionLiveReplicaBudget =
        Meter.CreateHistogram<long>(
            "raft.wal.compaction_live_replica_budget_entries",
            description: "Effective live-replica retention budget (count raised by the time window, capped), per pass that held for a replica.");

    /// <summary>
    /// Records the entries held below the checkpoint for a live replica in one pass, and the effective
    /// budget that bounded the hold.
    /// </summary>
    internal static void RecordCompactionHeldByLiveReplica(int partitionId, long heldEntries, long budgetEntries)
    {
        KeyValuePair<string, object?> tag = new("partition_id", partitionId);
        WalCompactionLiveReplicaHold.Record(heldEntries, tag);
        WalCompactionLiveReplicaBudget.Record(budgetEntries, tag);
    }

    // ── Snapshot transfer ─────────────────────────────────────────────────────

    /// <summary>
    /// Failed leader→follower snapshot transfer attempts, tagged by <c>partition_id</c> and
    /// <c>cause</c> (export failure, chunk rejection, no transfer registered, …). A sustained rate
    /// for one partition means a below-floor follower cannot be seeded — pair with
    /// <see cref="IRaft.GetSnapshotStatuses"/> for the stuck endpoint and last error.
    /// </summary>
    internal static readonly Counter<long> SnapshotTransferFailuresTotal =
        Meter.CreateCounter<long>(
            "raft.snapshot.transfer_failures_total",
            description: "Failed leader-to-follower snapshot transfer attempts, by cause.");

    /// <summary>
    /// Snapshot transfers started, by what triggered them (<c>SnapshotTransferTrigger</c>): a
    /// refused backfill (the peer is below what the log can serve), the no-progress probe (the log
    /// serves the peer and shipping does not move it), a compacted anchor, or the follower's own
    /// re-seed request. The split is what a run needs to tell a retention problem from a
    /// convergence problem.
    /// </summary>
    internal static readonly Counter<long> SnapshotTransfersStartedTotal =
        Meter.CreateCounter<long>(
            "raft.snapshot.transfers_started_total",
            description: "Leader-to-follower snapshot transfers started, by trigger.");

    /// <summary>Counts one started snapshot transfer, tagged by partition and trigger.</summary>
    internal static void RecordSnapshotTransferStarted(int partitionId, SnapshotTransferTrigger trigger) =>
        SnapshotTransfersStartedTotal.Add(1,
            new KeyValuePair<string, object?>("partition_id", partitionId),
            new KeyValuePair<string, object?>("trigger", trigger.ToString()));

    /// <summary>Counts one failed snapshot transfer attempt, tagged by partition and cause.</summary>
    internal static void RecordSnapshotTransferFailure(int partitionId, string cause) =>
        SnapshotTransferFailuresTotal.Add(1,
            new KeyValuePair<string, object?>("partition_id", partitionId),
            new KeyValuePair<string, object?>("cause", cause));

    /// <summary>
    /// Periods of <c>SnapshotTransferStepTimeout</c> a transfer spent waiting for a follower's install
    /// whose staged-bytes figure did not move while the follower kept reporting it running. The wait
    /// goes on (the figure stops at the end of the stream while the import's later phases run); a count
    /// that keeps rising for one follower is an install stuck in those phases.
    /// </summary>
    internal static readonly Counter<long> SnapshotInstallWaitsPastStepTimeoutTotal =
        Meter.CreateCounter<long>(
            "raft.snapshot.install_waits_past_step_timeout_total",
            description: "Step-timeout periods spent waiting for a follower install whose read progress did not move.");

    internal static void RecordSnapshotInstallWaitPastStepTimeout(int partitionId) =>
        SnapshotInstallWaitsPastStepTimeoutTotal.Add(1, new KeyValuePair<string, object?>("partition_id", partitionId));

    /// <summary>
    /// Snapshot-rescue convergence breaker trips: N consecutive installs each reported success and
    /// the follower still returned below the compaction floor, so the leader stopped escalating.
    /// This never shows in <see cref="SnapshotTransferFailuresTotal"/> — nothing in such a loop
    /// fails — which is exactly why it needs its own signal.
    /// </summary>
    internal static readonly Counter<long> SnapshotRescueBreakerTrippedTotal =
        Meter.CreateCounter<long>(
            "raft.snapshot.rescue_breaker_tripped_total",
            description: "Snapshot rescue loops stopped by the convergence breaker, by partition.");

    /// <summary>Counts one convergence-breaker trip, tagged by partition.</summary>
    internal static void RecordSnapshotRescueBreakerTripped(int partitionId) =>
        SnapshotRescueBreakerTrippedTotal.Add(1, new KeyValuePair<string, object?>("partition_id", partitionId));

    // ── State machine ─────────────────────────────────────────────────────────

    /// <summary>
    /// Total WAL completions discarded because they were stale (wrong partition,
    /// wrong term, or mismatched operation id).  A sustained non-zero rate indicates
    /// leadership churn or mis-routed completions.
    /// </summary>
    internal static readonly Counter<long> StaleCompletionsTotal =
        Meter.CreateCounter<long>(
            "raft.stale_completions_total",
            description: "WAL completions discarded as stale (wrong partition, term, or operation id).");

    /// <summary>Total times a partition transitioned to the Candidate state to start an election.</summary>
    internal static readonly Counter<long> ElectionsStartedTotal =
        Meter.CreateCounter<long>(
            "raft.elections_started_total",
            description: "Total election attempts (transitions to Candidate state), by partition.");

    /// <summary>Total heartbeats sent by leader partitions.</summary>
    internal static readonly Counter<long> HeartbeatsSentTotal =
        Meter.CreateCounter<long>(
            "raft.heartbeats_sent_total",
            description: "Total heartbeat messages sent by leader partitions.");

    /// <summary>
    /// Milliseconds between consecutive heartbeats sent by a leader.
    /// Sustained values well above <c>HeartbeatInterval</c> indicate leader
    /// scheduling pressure or CPU starvation.
    /// </summary>
    internal static readonly Histogram<double> HeartbeatDelayMs =
        Meter.CreateHistogram<double>(
            "raft.heartbeat_delay_ms",
            unit: "ms",
            description: "Interval between consecutive heartbeats sent by a leader partition, in milliseconds.");

    /// <summary>
    /// Milliseconds elapsed since the last received heartbeat at the moment an
    /// election is triggered.  High values indicate prolonged leader absence.
    /// </summary>
    internal static readonly Histogram<double> ElectionDelayMs =
        Meter.CreateHistogram<double>(
            "raft.election_delay_ms",
            unit: "ms",
            description: "Time since last heartbeat when an election was triggered, in milliseconds.");

    // ── Leader balancer ───────────────────────────────────────────────────────

    /// <summary>
    /// Total leadership-transfer moves by outcome: <c>planned</c>, <c>drain</c>,
    /// <c>succeeded</c>, <c>timed_out</c>. A <c>drain</c> move is one the degraded-node detector
    /// forced off a slow node, as opposed to an ordinary <c>planned</c> rebalance.  A sustained high <c>timed_out</c> rate indicates suggestions
    /// are not reaching their recipient or the recipient is dropping them.
    /// </summary>
    internal static readonly Counter<long> BalancerMovesTotal =
        Meter.CreateCounter<long>(
            "raft.balancer.moves_total",
            description: "Total leadership transfer moves by outcome (planned/succeeded/timed_out).");

    /// <summary>
    /// Total balancer passes skipped because the global view was incomplete (fewer
    /// fresh reports than live nodes or a report older than the TTL).
    /// </summary>
    internal static readonly Counter<long> BalancerSkippedPassesTotal =
        Meter.CreateCounter<long>(
            "raft.balancer.skipped_passes_total",
            description: "Balancer passes skipped because the global view was incomplete.");

    // Observable gauge state — updated by the coordinator at the end of each pass (P0 only).
    // Stored as long bit-fields so Interlocked can update them safely across threads.
    // The OTel callback reads without a lock; a torn read of a gauge sample is acceptable.
    private static long _balancerCountImbalanceBits;
    private static long _balancerLoadImbalanceBits;

    internal static double BalancerCountImbalance
    {
        get => global::System.BitConverter.Int64BitsToDouble(
                   Interlocked.Read(ref _balancerCountImbalanceBits));
        set => Interlocked.Exchange(ref _balancerCountImbalanceBits,
                   global::System.BitConverter.DoubleToInt64Bits(value));
    }

    internal static double BalancerLoadImbalance
    {
        get => global::System.BitConverter.Int64BitsToDouble(
                   Interlocked.Read(ref _balancerLoadImbalanceBits));
        set => Interlocked.Exchange(ref _balancerLoadImbalanceBits,
                   global::System.BitConverter.DoubleToInt64Bits(value));
    }

    private static long _balancerSlowNodes;

    /// <summary>
    /// Number of nodes currently classified as slow by the degraded-node detector (P0 leader only;
    /// 0 when the balancer is off, avoidance is off, or this node is not the P0 leader). A value
    /// that oscillates between passes means the hysteresis thresholds are too tight for the
    /// deployment's latency variance.
    /// </summary>
    internal static long BalancerSlowNodes
    {
        get => Interlocked.Read(ref _balancerSlowNodes);
        set => Interlocked.Exchange(ref _balancerSlowNodes, value);
    }

    // ── Replica placement ─────────────────────────────────────────────────────

    /// <summary>
    /// Ranges the P0 placement pass gave an explicit replica set in place of legacy full
    /// replication (an empty replica set while a replication factor applied). One per range; the
    /// pass caps conversions per tick, so a converting cluster shows a steady climb that stops at
    /// the number of ranges it had.
    /// </summary>
    internal static readonly Counter<long> PlacementInitialAssignmentsTotal =
        Meter.CreateCounter<long>(
            "raft.placement.initial_assignments_total",
            description: "Ranges given an explicit replica set by the placement pass in place of legacy full replication.");

    private static long _placementRangesAwaitingInitial;

    /// <summary>
    /// Active ranges whose replica set is still empty while their effective replication factor is
    /// above 0, as counted by the last placement pass (P0 leader only; 0 when this node is not the
    /// P0 leader). Every roster voter hosts such a range and every node that joins adds one more
    /// copy. A non-zero value that does not fall means the pass cannot convert them:
    /// <c>EnablePlacementRebalancer</c> is off, the roster is not committed yet, or the P0 leader
    /// cannot commit.
    /// </summary>
    internal static long PlacementRangesAwaitingInitial
    {
        get => Interlocked.Read(ref _placementRangesAwaitingInitial);
        set => Interlocked.Exchange(ref _placementRangesAwaitingInitial, value);
    }

    // ── Partition count bound ─────────────────────────────────────────────────

    /// <summary>
    /// Partition creates and splits the system leader refused because the committed map was at
    /// <see cref="RaftConfiguration.MaxPartitions"/>, tagged by <c>path</c> (<c>create</c> /
    /// <c>split</c>). Each refusal proposed nothing and spent no partition id. A steady climb means
    /// a consumer keeps asking for partitions at the bound and does not back off.
    /// </summary>
    internal static readonly Counter<long> PartitionCreateRefusedTotal =
        Meter.CreateCounter<long>(
            "raft.partitions.create_refused_total",
            description: "Partition creates and splits refused at the MaxPartitions bound, by path (create/split).");

    // ── Read scheduler (per instance, tagged "scheduler") ─────────────────────

    /// <summary>
    /// Read operations completed by a <see cref="FairReadScheduler"/>, tagged <c>scheduler</c> (the
    /// instance name) and <c>path</c>: <c>inline</c> for an <see cref="ReadExecutionHint.InlineWhenIdle"/>
    /// read that ran on its caller, <c>worker</c> for one a scheduler worker ran.
    /// </summary>
    internal static readonly Counter<long> ReadSchedulerOperationsTotal =
        Meter.CreateCounter<long>(
            "raft.read_scheduler.operations_total",
            description: "Read operations completed by a read scheduler, tagged by scheduler instance and path (inline or worker).");

    /// <summary>
    /// Times a parked read-scheduler worker was woken. Every wake-up is a thread hand-off with an OS
    /// wake cost; the ratio to <see cref="ReadSchedulerOperationsTotal"/> is the hand-offs per read.
    /// </summary>
    internal static readonly Counter<long> ReadSchedulerWakeupsTotal =
        Meter.CreateCounter<long>(
            "raft.read_scheduler.wakeups_total",
            description: "Parked read-scheduler workers woken, tagged by scheduler instance.");

    /// <summary>
    /// Wake-ups after which the worker found the ready queue empty: another worker took the work first.
    /// Wasted hand-offs; a high share means the worker count is above what the load needs.
    /// </summary>
    internal static readonly Counter<long> ReadSchedulerEmptyWakeupsTotal =
        Meter.CreateCounter<long>(
            "raft.read_scheduler.empty_wakeups_total",
            description: "Read-scheduler worker wake-ups that found no work, tagged by scheduler instance.");

    /// <summary>
    /// Time from admission to the start of the operation, in microseconds. Recorded only while a
    /// listener is attached (the timestamp is taken at admission only then).
    /// </summary>
    internal static readonly Histogram<double> ReadSchedulerHandoffLatencyUs =
        Meter.CreateHistogram<double>(
            "raft.read_scheduler.handoff_latency_us",
            unit: "us",
            description: "Read-scheduler time from enqueue to the start of the operation, tagged by scheduler instance and path.");

    /// <summary>
    /// Duration of one run, in microseconds: one operation, or one coalesced
    /// <see cref="IReadBatchExecutor{TArg,T}.ExecuteBatch"/> call with its completions.
    /// </summary>
    internal static readonly Histogram<double> ReadSchedulerRunDurationUs =
        Meter.CreateHistogram<double>(
            "raft.read_scheduler.run_duration_us",
            unit: "us",
            description: "Read-scheduler run duration (one operation or one coalesced batch), tagged by scheduler instance and path.");

    /// <summary>
    /// Operations per coalesced batch run on the batchable path; the histogram's count is the number of
    /// batch runs.
    /// </summary>
    internal static readonly Histogram<int> ReadSchedulerBatchSize =
        Meter.CreateHistogram<int>(
            "raft.read_scheduler.batch_size",
            description: "Operations coalesced into one IReadBatchExecutor call, tagged by scheduler instance.");

    /// <summary>
    /// WAL writes refused because a queue was at its depth limit. A refused proposal reaches its caller
    /// as a status, so this counter is how an operator sees WAL saturation.
    /// </summary>
    internal static readonly Counter<long> WalBackpressureRejectionsTotal =
        Meter.CreateCounter<long>(
            "raft.wal.backpressure_rejections_total",
            description: "WAL writes refused because the partition queue or the global queue was full.");

    /// <summary>Admissions refused because the partition's queue depth was at its limit.</summary>
    internal static readonly Counter<long> ReadSchedulerBackpressureRejectionsTotal =
        Meter.CreateCounter<long>(
            "raft.read_scheduler.backpressure_rejections_total",
            description: "Read admissions refused by per-partition back-pressure, tagged by scheduler instance.");

    // ── Observable gauges (dynamic per-partition) ─────────────────────────────

    // Weak references allow GC to collect stopped instances without leaking.
    private static readonly object _executorLock = new();
    private static readonly List<WeakReference<RaftPartitionExecutor>> _registeredExecutors = [];

    private static readonly object _schedulerLock = new();
    private static readonly List<WeakReference<FairWalScheduler>> _registeredSchedulers = [];

    private static readonly object _readSchedulerLock = new();
    private static readonly List<WeakReference<FairReadScheduler>> _registeredReadSchedulers = [];

    private static readonly object _snapshotReceiverLock = new();
    private static readonly List<WeakReference<SnapshotReceiver>> _registeredSnapshotReceivers = [];

#if !BROWSER
    // The browser targets have no RocksDbWAL, so they have no engines to register and no RocksDB
    // gauges to publish.
    private static readonly object _walEngineLock = new();
    private static readonly List<WeakReference<Kommander.WAL.RocksDbWAL>> _registeredWalEngines = [];
#endif

    static KommanderMetrics()
    {
#if !BROWSER
        Meter.CreateObservableGauge(
            "raft.transport.channels_in_transient_failure",
            MeasureChannelsInTransientFailure,
            description: "Pooled gRPC channels to each peer currently in TransientFailure, tagged by peer. Non-zero while the peer is down; non-zero while the peer answers other nodes means this node's channel is the fault.");

        Meter.CreateObservableGauge(
            "raft.wal.delayed_write_rate",
            MeasureWalDelayedWriteRates,
            unit: "By/s",
            description: "Bytes/second RocksDB is currently throttling WAL writers to (0 = no slowdown). Non-zero means the storage engine is stalling the Raft write path.");

        Meter.CreateObservableGauge(
            "raft.wal.write_stalled",
            MeasureWalWriteStopped,
            description: "1 while the RocksDB WAL engine has stopped writes entirely (hard stall), else 0.");

        Meter.CreateObservableGauge(
            "raft.wal.shard_live_sst_bytes",
            MeasureWalShardLiveSstBytes,
            unit: "By",
            description: "Live SST bytes across the Raft-log shard CFs. Far above the retained window means dead files are not being reclaimed.");

        Meter.CreateObservableGauge(
            "raft.wal.shard_l6_files",
            MeasureWalShardLevel6Files,
            description: "SST file count in the bottom level (L6) across the Raft-log shard CFs; a flat, high value signals whole-file drops are not landing.");

        Meter.CreateObservableGauge(
            "raft.wal.shard_l0_files",
            MeasureWalShardLevel0Files,
            description: "SST file count in L0 across the Raft-log shard CFs; should stay below the L0 compaction trigger, since non-overlapping log files are moved (not rewritten) out of L0 and dropped whole. A climb toward the slowdown trigger means real compactions are running.");

        Meter.CreateObservableGauge(
            "raft.wal.table_readers_memory",
            MeasureWalTableReadersMemory,
            unit: "By",
            description: "Native bytes held by the Raft-log engine's open table readers (per-SST index and filter blocks). Under a shared RocksDbSharedResources bundle these blocks are charged to the block cache and this stays small; without one they are bounded by nothing and grow with live SST bytes (~8.9% of them on this WAL's shape). Read it with block_cache_usage and memtable_memory to account for a node's native footprint.");

        Meter.CreateObservableGauge(
            "raft.wal.memtable_memory",
            MeasureWalMemtableMemory,
            unit: "By",
            description: "Native bytes of memtable memory across the Raft-log engine's column families, including immutable memtables awaiting flush. Bounded by the shared WriteBufferManager when the host injects one.");

        Meter.CreateObservableGauge(
            "raft.wal.block_cache_usage",
            MeasureWalBlockCacheUsage,
            unit: "By",
            description: "Native bytes resident in the block cache backing the Raft-log engine. Under a shared RocksDbSharedResources bundle this is the whole shared cache, not this engine's share of it.");

        Meter.CreateObservableGauge(
            "raft.wal.block_cache_pinned_usage",
            MeasureWalBlockCachePinnedUsage,
            unit: "By",
            description: "Native bytes in the block cache that cannot be evicted (live iterators, and pinned index/filter blocks where enabled). Approaching the cache budget means the cache cannot make room and reads go to disk whatever its size.");

        Meter.CreateObservableGauge(
            "raft.wal.alive_log_bytes",
            MeasureWalAliveLogBytes,
            unit: "By",
            description: "Bytes of RocksDB write-ahead .log files alive in the Raft-log engine directory. Bounded by max_total_wal_size (RocksDbWalTuning.MaxTotalWalSizeFlushUnits) plus the files kept for reuse (RocksDbWalTuning.RecycledLogFiles); linear growth with ingest means a column family is pinning logs and a restart will replay all of them.");
#endif

        Meter.CreateObservableGauge(
            "raft.transport.send_in_flight_ms",
            MeasureTransportSendsInFlight,
            unit: "ms",
            description: "Age of the outbound send in flight to each peer, tagged by peer; 0 when the peer's sender is idle. A value that climbs toward three times TransportSendTimeout is a blocked sender: no Raft message reaches that peer from this node until the send ends or is abandoned.");

        Meter.CreateObservableGauge(
            "raft.clock.hlc_lead_ms",
            MeasureHlcLeads,
            unit: "ms",
            description: "Lead of the node's hybrid logical clock over its own wall clock, tagged by node; 0 when it does not lead. A value that stays above 10000 means a timestamp from the future entered the clock, and ages measured with it are wrong until real time catches up.");

        Meter.CreateObservableGauge(
            "raft.clock.peer_offset_ms",
            MeasurePeerClockOffsets,
            unit: "ms",
            description: "Wall clock of each peer minus the wall clock of this node, tagged by node and peer, from the SWIM ping. The node with the wrong clock is the peer that stands out on the other nodes; on that node itself every peer stands out by the same amount.");

        Meter.CreateObservableGauge(
            "raft.clock.peer_offset_error_ms",
            MeasurePeerClockOffsetErrors,
            unit: "ms",
            description: "Largest error of raft.clock.peer_offset_ms, tagged by node and peer: half of the round trip of the ping that measured it.");

        Meter.CreateObservableGauge(
            "raft.clock.out_of_line",
            MeasureClocksOutOfLine,
            description: "1 while the node keeps itself out of leadership because its wall clock is out of line with a majority of the voters, else 0, tagged by node.");

        Meter.CreateObservableGauge(
            "raft.clock.limit_suspended",
            MeasureClockLimitsSuspended,
            description: "1 while the node does not enforce MaxClockOffset, because its own log already held timestamps past the limit when it restored, else 0, tagged by node. It ends when raft.clock.hlc_lead_ms is within the limit.");

        Meter.CreateObservableGauge(
            "raft.executor.client_queue_depth",
            MeasureClientQueueDepths,
            description: "Current number of client proposals pending in each partition executor's queue.");

        Meter.CreateObservableGauge(
            "raft.wal.queue_depth",
            MeasureWalQueueDepths,
            description: "Current number of pending-or-in-flight WAL operations per partition in the scheduler.");

        Meter.CreateObservableGauge(
            "raft.wal.oldest_pending_write_age_ms",
            MeasureWalOldestPendingWriteAges,
            unit: "ms",
            description: "Age of the oldest WAL operation accepted for each partition and not yet completed by the storage engine (0 when idle). Rises for as long as a write hangs; the durable-write stall signal.");

        Meter.CreateObservableGauge(
            "raft.read_scheduler.queue_depth_high_water",
            MeasureReadSchedulerQueueDepthHighWater,
            description: "Highest pending-or-in-flight depth any one partition reached in a read scheduler since it was built, tagged by scheduler instance. A high-water mark: it does not fall.");

        Meter.CreateObservableGauge(
            "raft.snapshot.receive_staged_bytes",
            static () => SumSnapshotReceivers(static receiver => receiver.PendingByteCount),
            unit: "By",
            description: "Snapshot bytes staged on this node by receive sessions whose terminal chunk has not arrived, in memory and in spill files together.");

        Meter.CreateObservableGauge(
            "raft.snapshot.receive_installing_bytes",
            static () => SumSnapshotReceivers(static receiver => receiver.InstallingByteCount),
            unit: "By",
            description: "Staged snapshot bytes held on this node by installs that are queued or running. At most one snapshot per partition; the import's own working set is on top of it.");

        Meter.CreateObservableGauge(
            "raft.snapshot.receive_in_memory_bytes",
            static () => SumSnapshotReceivers(static receiver => receiver.InMemoryStagedByteCount),
            unit: "By",
            description: "The part of the staged and installing snapshot bytes that is resident in memory rather than in a spill file. Equal to their sum when no SnapshotStagingDirectory is configured.");

        Meter.CreateObservableGauge(
            "raft.snapshot.install_peak_heap_bytes",
            static () => MaxSnapshotReceivers(static receiver => receiver.InstallPeakHeapBytes),
            unit: "By",
            description: "Highest managed-heap size sampled on this node while a snapshot install was starting, running or ending (0 before the first install). A high-water mark: it does not fall after the install.");

        Meter.CreateObservableGauge(
            "raft.balancer.count_imbalance",
            static () => BalancerCountImbalance,
            description: "Max node leadership count minus target (P0 leader only; 0 when balancer is off or node is not P0).");

        Meter.CreateObservableGauge(
            "raft.balancer.load_imbalance",
            static () => BalancerLoadImbalance,
            description: "Fractional load imbalance: (maxLoad / meanLoad) - 1 (P0 leader only; 0 when not applicable).");

        Meter.CreateObservableGauge(
            "raft.balancer.slow_nodes",
            static () => BalancerSlowNodes,
            description: "Nodes currently classified slow by commit-wait (P0 leader only; 0 when not applicable).");

        Meter.CreateObservableGauge(
            "raft.placement.ranges_awaiting_initial",
            static () => PlacementRangesAwaitingInitial,
            description: "Active ranges with an empty replica set while a replication factor applies to them — legacy full replication the placement pass has not converted yet (P0 leader only; 0 when not applicable).");
    }

    /// <summary>
    /// Registers an executor so its client-queue depth is included in the
    /// <c>raft.executor.client_queue_depth</c> observable gauge.
    /// Called automatically by <see cref="RaftPartitionExecutor"/> on construction.
    /// </summary>
    internal static void RegisterExecutor(RaftPartitionExecutor executor)
    {
        lock (_executorLock)
            _registeredExecutors.Add(new WeakReference<RaftPartitionExecutor>(executor));
    }

    /// <summary>
    /// Registers a WAL scheduler so its per-partition queue depths are included in
    /// the <c>raft.wal.queue_depth</c> observable gauge.
    /// Called automatically by <see cref="FairWalScheduler.Start"/>.
    /// </summary>
    internal static void RegisterScheduler(FairWalScheduler scheduler)
    {
        lock (_schedulerLock)
            _registeredSchedulers.Add(new WeakReference<FairWalScheduler>(scheduler));
    }

    /// <summary>
    /// Registers a read scheduler so its queue-depth high-water mark feeds the
    /// <c>raft.read_scheduler.queue_depth_high_water</c> gauge. Called by the
    /// <see cref="FairReadScheduler"/> constructor; weak references let a disposed scheduler be
    /// collected without unregistration.
    /// </summary>
    internal static void RegisterReadScheduler(FairReadScheduler scheduler)
    {
        lock (_readSchedulerLock)
            _registeredReadSchedulers.Add(new WeakReference<FairReadScheduler>(scheduler));
    }

    /// <summary>
    /// Registers a snapshot receiver so its staging figures feed the <c>raft.snapshot.receive_*</c>
    /// and <c>raft.snapshot.install_peak_heap_bytes</c> observable gauges. Called by the
    /// <see cref="SnapshotReceiver"/> constructor; weak references let a disposed node's receiver be
    /// collected without unregistration.
    /// </summary>
    internal static void RegisterSnapshotReceiver(SnapshotReceiver receiver)
    {
        lock (_snapshotReceiverLock)
            _registeredSnapshotReceivers.Add(new WeakReference<SnapshotReceiver>(receiver));
    }

    /// <summary>
    /// One figure for the process: a process normally hosts one node, and where it hosts several (an
    /// embedded test cluster) their staged bytes share the one heap the figure is read against.
    /// </summary>
    private static long SumSnapshotReceivers(Func<SnapshotReceiver, long> read)
    {
        long total = 0;
        ForEachSnapshotReceiver(receiver => total += read(receiver));
        return total;
    }

    private static long MaxSnapshotReceivers(Func<SnapshotReceiver, long> read)
    {
        long max = 0;
        ForEachSnapshotReceiver(receiver => max = Math.Max(max, read(receiver)));
        return max;
    }

    private static void ForEachSnapshotReceiver(Action<SnapshotReceiver> visit)
    {
        // Read outside the registry lock: each figure takes the receiver's own lock.
        List<SnapshotReceiver> live;
        lock (_snapshotReceiverLock)
        {
            live = new List<SnapshotReceiver>(_registeredSnapshotReceivers.Count);

            for (int i = _registeredSnapshotReceivers.Count - 1; i >= 0; i--)
            {
                if (_registeredSnapshotReceivers[i].TryGetTarget(out SnapshotReceiver? receiver))
                    live.Add(receiver);
                else
                    _registeredSnapshotReceivers.RemoveAt(i);
            }
        }

        foreach (SnapshotReceiver receiver in live)
            visit(receiver);
    }

    // ── Transport dispatcher ──────────────────────────────────────────────────

    private static readonly object _transportDispatcherLock = new();
    private static readonly List<WeakReference<Kommander.Communication.RaftTransportDispatcher>> _registeredTransportDispatchers = [];

    /// <summary>
    /// Outbound sends that reached <c>RaftConfiguration.TransportSendTimeout</c> and were given up,
    /// tagged by <c>peer</c> and by <c>stage</c>: <c>lock</c> (the wait for a gRPC stream's write
    /// lock), <c>write</c> (a gRPC stream write; the channel slot is rebuilt), <c>handshake</c> (the
    /// unary call's deadline) and <c>dispatcher</c> (a whole send, given up by the endpoint worker).
    /// A count that grows for a peer that answers other nodes is a sender that the library did not
    /// unblock on its own.
    /// </summary>
    internal static readonly Counter<long> TransportSendTimeoutsTotal =
        Meter.CreateCounter<long>(
            "raft.transport.send_timeouts_total",
            description: "Outbound sends given up at TransportSendTimeout, by peer and stage (lock, write, handshake, dispatcher).");

    internal static void RecordSendTimeout(string peer, string stage) =>
        TransportSendTimeoutsTotal.Add(
            1,
            new KeyValuePair<string, object?>("peer", peer),
            new KeyValuePair<string, object?>("stage", stage));

    // ── Clock ─────────────────────────────────────────────────────────────────

    /// <summary>
    /// Peer messages refused because their timestamp led the wall clock of this node by more than
    /// <c>RaftConfiguration.MaxClockOffset</c>, tagged by <c>message</c> (append, append_ack, pre_vote,
    /// vote, step_down, transfer, snapshot) and by <c>peer</c>. Refusals of one peer on several nodes
    /// name a peer with a fast clock. Refusals of several peers on one node name that node: its clock is
    /// slow.
    /// </summary>
    internal static readonly Counter<long> ClockRefusalsTotal =
        Meter.CreateCounter<long>(
            "raft.clock.refusals_total",
            description: "Peer messages refused because their timestamp led the wall clock by more than MaxClockOffset, by message and peer.");

    internal static void RecordClockRefusal(string messageType, string peer) =>
        ClockRefusalsTotal.Add(
            1,
            new KeyValuePair<string, object?>("message", messageType),
            new KeyValuePair<string, object?>("peer", peer));

    /// <summary>
    /// Times a node found its own wall clock out of line with a majority of the voters and took itself
    /// out of leadership.
    /// </summary>
    internal static readonly Counter<long> ClockOutOfLineTotal =
        Meter.CreateCounter<long>(
            "raft.clock.out_of_line_total",
            description: "Times this node took itself out of leadership because its wall clock was out of line with a majority of the voters.");

    private static readonly List<WeakReference<Kommander.Time.ClockOffsetMonitor>> _registeredClockMonitors = [];
    private static readonly object _clockMonitorLock = new();

    /// <summary>
    /// Registers a node's clock monitor so its measurements feed the <c>raft.clock.*</c> gauges. Weak
    /// references let the monitor of a disposed manager be collected without unregistration.
    /// <para>Called by the <see cref="RaftManager"/> constructor as its last step, not by the monitor. A
    /// metrics read can arrive on another thread directly after this call, and the monitor reads the
    /// membership through its manager. A manager that is not complete has no membership to give.</para>
    /// </summary>
    internal static void RegisterClockMonitor(Kommander.Time.ClockOffsetMonitor monitor)
    {
        lock (_clockMonitorLock)
            _registeredClockMonitors.Add(new WeakReference<Kommander.Time.ClockOffsetMonitor>(monitor));
    }

    private static List<Kommander.Time.ClockOffsetMonitor> LiveClockMonitors()
    {
        List<Kommander.Time.ClockOffsetMonitor> live = [];

        lock (_clockMonitorLock)
        {
            for (int i = _registeredClockMonitors.Count - 1; i >= 0; i--)
            {
                if (_registeredClockMonitors[i].TryGetTarget(out Kommander.Time.ClockOffsetMonitor? monitor))
                    live.Add(monitor);
                else
                    _registeredClockMonitors.RemoveAt(i);
            }
        }

        return live;
    }

    private static IEnumerable<Measurement<long>> MeasureHlcLeads()
    {
        foreach (Kommander.Time.ClockOffsetMonitor monitor in LiveClockMonitors())
            yield return new Measurement<long>(monitor.HlcLeadMs, new KeyValuePair<string, object?>("node", monitor.LocalEndpoint));
    }

    private static IEnumerable<Measurement<int>> MeasureClocksOutOfLine()
    {
        foreach (Kommander.Time.ClockOffsetMonitor monitor in LiveClockMonitors())
            yield return new Measurement<int>(monitor.OutOfLine ? 1 : 0, new KeyValuePair<string, object?>("node", monitor.LocalEndpoint));
    }

    private static IEnumerable<Measurement<int>> MeasureClockLimitsSuspended()
    {
        foreach (Kommander.Time.ClockOffsetMonitor monitor in LiveClockMonitors())
            yield return new Measurement<int>(monitor.IsLimitSuspended() ? 1 : 0, new KeyValuePair<string, object?>("node", monitor.LocalEndpoint));
    }

    private static IEnumerable<Measurement<long>> MeasurePeerClockOffsets() =>
        MeasurePeerClocks(static peer => peer.OffsetMs);

    private static IEnumerable<Measurement<long>> MeasurePeerClockOffsetErrors() =>
        MeasurePeerClocks(static peer => peer.ErrorMs);

    private static IEnumerable<Measurement<long>> MeasurePeerClocks(Func<Kommander.Data.RaftPeerClockOffset, long> read)
    {
        foreach (Kommander.Time.ClockOffsetMonitor monitor in LiveClockMonitors())
        {
            foreach (Kommander.Data.RaftPeerClockOffset peer in monitor.GetStatus().Peers)
                yield return new Measurement<long>(
                    read(peer),
                    new KeyValuePair<string, object?>("node", monitor.LocalEndpoint),
                    new KeyValuePair<string, object?>("peer", peer.Endpoint));
        }
    }

    /// <summary>
    /// Registers a transport dispatcher so the age of each peer's send in flight feeds the
    /// <c>raft.transport.send_in_flight_ms</c> gauge. Called by the dispatcher's constructor; weak
    /// references let a disposed manager's dispatcher be collected without unregistration.
    /// </summary>
    internal static void RegisterTransportDispatcher(Kommander.Communication.RaftTransportDispatcher dispatcher)
    {
        lock (_transportDispatcherLock)
            _registeredTransportDispatchers.Add(new WeakReference<Kommander.Communication.RaftTransportDispatcher>(dispatcher));
    }

    private static IEnumerable<Measurement<long>> MeasureTransportSendsInFlight()
    {
        List<Measurement<long>> result = [];

        lock (_transportDispatcherLock)
        {
            for (int i = _registeredTransportDispatchers.Count - 1; i >= 0; i--)
            {
                if (!_registeredTransportDispatchers[i].TryGetTarget(out Kommander.Communication.RaftTransportDispatcher? dispatcher))
                {
                    _registeredTransportDispatchers.RemoveAt(i);
                    continue;
                }

                foreach ((string endpoint, long ageMs) in dispatcher.SnapshotSendsInFlight())
                    result.Add(new Measurement<long>(ageMs, new KeyValuePair<string, object?>("peer", endpoint)));
            }
        }

        return result;
    }

#if !BROWSER
    // ── Transport ─────────────────────────────────────────────────────────────

    /// <summary>
    /// Pooled gRPC channels the transport disposed and reopened, tagged by <c>peer</c>: by the
    /// watchdog because they had stopped reconnecting (see <c>ChannelConnectivityWatchdog</c>), or
    /// by a sender because a write or a handshake on them reached
    /// <c>RaftConfiguration.TransportSendTimeout</c>. A rebuild while the peer is down is harmless
    /// churn; a rebuild while the peer answers other nodes is the one-way channel failure of the
    /// 1.13.3 inst3 soak, caught and repaired.
    /// </summary>
    internal static readonly Counter<long> TransportChannelRebuildsTotal =
        Meter.CreateCounter<long>(
            "raft.transport.channel_rebuilds_total",
            description: "Pooled gRPC channels rebuilt because they stopped reconnecting or because a send on them reached TransportSendTimeout, by peer.");

    internal static void RecordChannelRebuild(string peerUrl) =>
        TransportChannelRebuildsTotal.Add(1, new KeyValuePair<string, object?>("peer", peerUrl));

    private static IEnumerable<Measurement<int>> MeasureChannelsInTransientFailure()
    {
        foreach ((string url, int failing) in Kommander.Communication.Grpc.SharedChannels.CountChannelsInTransientFailure())
            yield return new Measurement<int>(failing, new KeyValuePair<string, object?>("peer", url));
    }

    /// <summary>
    /// Registers a RocksDB WAL engine so its write-stall state feeds the
    /// <c>raft.wal.delayed_write_rate</c> / <c>raft.wal.write_stalled</c> observable gauges.
    /// Called automatically by the <see cref="Kommander.WAL.RocksDbWAL"/> constructor, as its last
    /// step: the gauges read the native handle of every engine registered here, so an instance whose
    /// construction can still fail must not be registered yet. Weak references let disposed engines
    /// be collected without unregistration.
    /// </summary>
    internal static void RegisterWalEngine(Kommander.WAL.RocksDbWAL wal)
    {
        lock (_walEngineLock)
            _registeredWalEngines.Add(new WeakReference<Kommander.WAL.RocksDbWAL>(wal));
    }

    /// <summary>
    /// For tests: how many registered engines on <paramref name="enginePath"/> the gauges would read
    /// through their native handle. It must be 0 once every WAL on that directory is disposed or has
    /// failed to construct; anything else means the next metrics read calls into a freed engine, which
    /// ends the process with SIGSEGV rather than an exception a test could catch.
    /// </summary>
    internal static int CountOpenWalEngines(string enginePath)
    {
        int count = 0;

        lock (_walEngineLock)
        {
            foreach (WeakReference<Kommander.WAL.RocksDbWAL> wr in _registeredWalEngines)
                if (wr.TryGetTarget(out Kommander.WAL.RocksDbWAL? wal) && wal.IsEngineOpen && wal.EnginePath == enginePath)
                    count++;
        }

        return count;
    }

    private static IEnumerable<Measurement<long>> MeasureWalDelayedWriteRates() =>
        MeasureWalEngines(static wal => wal.GetActualDelayedWriteRate());

    private static IEnumerable<Measurement<long>> MeasureWalWriteStopped() =>
        MeasureWalEngines(static wal => wal.GetIsWriteStopped());

    private static IEnumerable<Measurement<long>> MeasureWalShardLiveSstBytes() =>
        MeasureWalEngines(static wal => wal.GetShardLiveSstBytes());

    private static IEnumerable<Measurement<long>> MeasureWalShardLevel6Files() =>
        MeasureWalEngines(static wal => wal.GetShardLevel6FileCount());

    private static IEnumerable<Measurement<long>> MeasureWalShardLevel0Files() =>
        MeasureWalEngines(static wal => wal.GetShardLevel0FileCount());

    private static IEnumerable<Measurement<long>> MeasureWalAliveLogBytes() =>
        MeasureWalEngines(static wal => wal.GetAliveWriteAheadLogBytes());

    private static IEnumerable<Measurement<long>> MeasureWalTableReadersMemory() =>
        MeasureWalEngines(static wal => wal.GetTableReadersMemoryBytes());

    private static IEnumerable<Measurement<long>> MeasureWalMemtableMemory() =>
        MeasureWalEngines(static wal => wal.GetMemtableMemoryBytes());

    private static IEnumerable<Measurement<long>> MeasureWalBlockCacheUsage() =>
        MeasureWalEngines(static wal => wal.GetBlockCacheUsageBytes());

    private static IEnumerable<Measurement<long>> MeasureWalBlockCachePinnedUsage() =>
        MeasureWalEngines(static wal => wal.GetBlockCachePinnedUsageBytes());

    private static List<Measurement<long>> MeasureWalEngines(Func<Kommander.WAL.RocksDbWAL, long> read)
    {
        List<Measurement<long>> result;
        lock (_walEngineLock)
        {
            result = new List<Measurement<long>>(_registeredWalEngines.Count);
            List<WeakReference<Kommander.WAL.RocksDbWAL>>? dead = null;

            foreach (WeakReference<Kommander.WAL.RocksDbWAL> wr in _registeredWalEngines)
            {
                if (wr.TryGetTarget(out Kommander.WAL.RocksDbWAL? wal))
                    result.Add(new Measurement<long>(read(wal)));
                else
                    (dead ??= []).Add(wr);
            }

            if (dead is not null)
                foreach (WeakReference<Kommander.WAL.RocksDbWAL> d in dead)
                    _registeredWalEngines.Remove(d);
        }
        return result;
    }
#endif

    private static IEnumerable<Measurement<int>> MeasureClientQueueDepths()
    {
        List<Measurement<int>> result;
        lock (_executorLock)
        {
            result = new List<Measurement<int>>(_registeredExecutors.Count);
            List<WeakReference<RaftPartitionExecutor>> dead = [];

            foreach (WeakReference<RaftPartitionExecutor> wr in _registeredExecutors)
            {
                if (wr.TryGetTarget(out RaftPartitionExecutor? ex))
                    // Reuse the executor's precomputed partition_id tag — no per-scrape int boxing.
                    result.Add(new Measurement<int>(ex.ClientQueueDepth, ex.PartitionIdTag));
                else
                    dead.Add(wr);
            }

            foreach (WeakReference<RaftPartitionExecutor> d in dead)
                _registeredExecutors.Remove(d);
        }
        return result;
    }

    private static IEnumerable<Measurement<double>> MeasureWalOldestPendingWriteAges()
    {
        List<Measurement<double>> result;
        lock (_schedulerLock)
        {
            result = new List<Measurement<double>>();
            List<WeakReference<FairWalScheduler>> dead = [];

            foreach (WeakReference<FairWalScheduler> wr in _registeredSchedulers)
            {
                if (wr.TryGetTarget(out FairWalScheduler? scheduler))
                {
                    foreach ((int partitionId, double ageMs) in scheduler.SnapshotPartitionOldestPendingWriteAges())
                        result.Add(new Measurement<double>(ageMs,
                            new KeyValuePair<string, object?>("partition_id", partitionId)));
                }
                else
                    dead.Add(wr);
            }

            foreach (WeakReference<FairWalScheduler> d in dead)
                _registeredSchedulers.Remove(d);
        }
        return result;
    }

    private static IEnumerable<Measurement<int>> MeasureWalQueueDepths()
    {
        List<Measurement<int>> result;
        lock (_schedulerLock)
        {
            result = new List<Measurement<int>>();
            List<WeakReference<FairWalScheduler>> dead = [];

            foreach (WeakReference<FairWalScheduler> wr in _registeredSchedulers)
            {
                if (wr.TryGetTarget(out FairWalScheduler? scheduler))
                {
                    foreach ((int partitionId, int depth) in scheduler.SnapshotPartitionDepths())
                        result.Add(new Measurement<int>(depth,
                            new KeyValuePair<string, object?>("partition_id", partitionId)));
                }
                else
                    dead.Add(wr);
            }

            foreach (WeakReference<FairWalScheduler> d in dead)
                _registeredSchedulers.Remove(d);
        }
        return result;
    }

    private static IEnumerable<Measurement<int>> MeasureReadSchedulerQueueDepthHighWater()
    {
        List<Measurement<int>> result;
        lock (_readSchedulerLock)
        {
            result = new List<Measurement<int>>(_registeredReadSchedulers.Count);
            List<WeakReference<FairReadScheduler>> dead = [];

            foreach (WeakReference<FairReadScheduler> wr in _registeredReadSchedulers)
            {
                if (wr.TryGetTarget(out FairReadScheduler? scheduler))
                    result.Add(new Measurement<int>(scheduler.QueueDepthHighWater, scheduler.SchedulerTag));
                else
                    dead.Add(wr);
            }

            foreach (WeakReference<FairReadScheduler> d in dead)
                _registeredReadSchedulers.Remove(d);
        }
        return result;
    }
}
