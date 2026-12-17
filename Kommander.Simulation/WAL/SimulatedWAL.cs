using Kommander.Data;
using Kommander.Scheduling;
using Kommander.Time;
using Kommander.WAL;
using Microsoft.Extensions.Logging;

namespace Kommander.Simulation.WAL;

/// <summary>
/// A write-ahead log that stores what a real one stores and loses what a real one loses.
///
/// <para><b>Why a decorator.</b> Storage semantics are not the thing under test. This class wraps a
/// real <see cref="InMemoryWAL"/> and adds only the two behaviours a simulation needs and an
/// in-memory store cannot have: a durability window, so a crash loses a definite set of writes, and
/// injectable faults. Reimplementing the six hundred lines of the store would risk the simulation
/// disagreeing with production for reasons that have nothing to do with Raft.</para>
///
/// <para><b>The durability model.</b> A write that asks for its own fsync becomes durable
/// <see cref="WriteLatencyMilliseconds"/> of simulated time later. A write that does not ask — the
/// per-entry committed marker on the single-fsync fast path, and every metadata write, which the
/// interface documents as riding the backend's fsync cadence — becomes durable when the next sync
/// write on the same partition does. Until then a crash reverts it. That window is not an
/// approximation of production: it is what
/// <see cref="IWAL.Write(List{ValueTuple{int, List{RaftLog}}}, bool)"/> promises, and losing the
/// last vote to it is a case the interface explicitly warns about.</para>
///
/// <para><b>Two latency modes.</b> <see cref="WriteLatencyMode"/> decides what
/// <see cref="WriteLatencyMilliseconds"/> does to a sync write.</para>
///
/// <list type="bullet">
///   <item><see cref="SimulatedWriteLatencyMode.Logical"/>, the default: the write returns at once,
///   and the latency only widens the window a crash can take. That is a disk that acknowledged an
///   fsync and then lost the write, so a crash in the window breaks the fsync contract on purpose.
///   It stays the default because it is the only mode a scheduling driver can run: in driven mode
///   the write-ahead log executes inline on the driving thread, and a write that blocked would park
///   the only thread able to release it.</item>
///   <item><see cref="SimulatedWriteLatencyMode.Blocking"/>: the write waits the latency on the
///   simulated clock, then applies, and is durable when it returns. That is a slow disk that keeps
///   the contract, the common production fault. Every mutation goes through one disk queue in
///   arrival order, so a write behind a waiting sync write waits too, and reads see only what
///   applied. The wait releases the lock below, so a crash can run during it; the crash fails each
///   waiting write with <see cref="RaftOperationStatus.Errored"/> and does not wait for the
///   latency. Threaded scheduling only.</item>
/// </list>
///
/// <para><b>Deletion is durable.</b> Truncation, compaction and partition deletion take effect
/// immediately and no crash undoes them. A store that could resurrect a truncated entry would be a
/// second failure model layered on the first, and every replica-divergence check would have to
/// reason about both at once. This is a modelled limitation, stated so that a scenario does not
/// assume otherwise.</para>
///
/// <para>Every mutation is serialized on one lock so that reading the pre-write state and
/// performing the write cannot interleave. Reads go straight to the inner store, which is already
/// thread-safe.</para>
/// </summary>
public sealed class SimulatedWAL : IWAL
{
    private readonly object gate = new();
    private readonly Func<long> nowMilliseconds;
    private readonly ILogger<IRaft> logger;

    /// <summary>
    /// The clock a blocking sync write waits on, or null when the store was built without one. Only
    /// <see cref="SimulatedWriteLatencyMode.Blocking"/> needs it.
    /// </summary>
    private readonly IMonotonicTickSource? tickSource;

    private SimulatedWriteLatencyMode writeLatencyMode;

    // ── The disk queue of blocking mode ──
    //
    // A ticket orders the mutations: each takes the next ticket, and only the mutation whose ticket
    // is being served may touch the store. The power epoch fences a crash: a mutation that started
    // in an older epoch fails when it wakes, and leaves the queue to the new epoch untouched.

    /// <summary>The ticket the next mutation takes.</summary>
    private long nextTicket;

    /// <summary>The ticket of the mutation at the head of the disk queue.</summary>
    private long servingTicket;

    /// <summary>Raised by every crash, power cut and store disposal. See the comment above.</summary>
    private long powerEpoch;

    /// <summary>True from <see cref="CutPower"/> until the <see cref="Crash"/> that follows it.</summary>
    private bool powerCut;

    /// <summary>Cancels the latency wait of the current epoch. Replaced when the epoch changes.</summary>
    private CancellationTokenSource powerSource = new();

    /// <summary>
    /// Simulated time at which the sync write at the head of the queue stops waiting, or null when
    /// no write waits on the clock.
    /// </summary>
    private long? headDueMilliseconds;

    /// <summary>
    /// The real store. Replaced wholesale by a crash, which is why it is not readonly. Typed as the
    /// interface, not as <see cref="InMemoryWAL"/>: the sync-aware write is a default interface
    /// member that the in-memory store does not override, and a default member is reachable only
    /// through the interface.
    /// </summary>
    private IWAL inner;

    /// <summary>
    /// Pre-write content of every entry currently inside the fsync window, keyed by partition and id.
    /// A null value means the id did not exist before the write, so a crash removes it; a non-null
    /// value is the version a crash restores. The first capture for an id wins, because that is the
    /// version that was last durable.
    /// </summary>
    private readonly Dictionary<int, Dictionary<long, RaftLog?>> priorEntries = new();

    /// <summary>Pre-write value of every metadata key inside the window. Null means the key was absent.</summary>
    private readonly Dictionary<string, string?> priorMetadata = new();

    /// <summary>
    /// Current value of every metadata key ever written. The interface exposes metadata by key only,
    /// with no way to enumerate it, so a crash could not rebuild the store without this mirror.
    /// </summary>
    private readonly Dictionary<string, string> metadataMirror = new();

    /// <summary>Ids written without an fsync of their own, awaiting a carrier, per partition.</summary>
    private readonly Dictionary<int, HashSet<long>> ridingEntries = new();

    /// <summary>Metadata keys awaiting a carrier fsync.</summary>
    private readonly HashSet<string> ridingMetadata = [];

    /// <summary>Scheduled fsyncs that have not yet reached their simulated completion time.</summary>
    private readonly List<PendingFsync> inFlight = [];

    /// <summary>Partitions this store has ever written, so a crash knows what to rebuild.</summary>
    private readonly HashSet<int> knownPartitions = [];

    /// <summary>Compaction floors imposed by a scenario, per partition.</summary>
    private readonly Dictionary<int, long> retentionHolds = new();

    /// <summary>
    /// Compaction requests that named a floor above the checkpoint certified at that moment, per
    /// partition, with the worst example. Recorded here because only the store sees the request; by
    /// the time a snapshot is read, a log missing its head is indistinguishable from one that never
    /// received it.
    /// </summary>
    private readonly Dictionary<int, (int Count, long Request, long Certified)> compactionsAboveFloor = new();

    /// <summary>
    /// Highest id compaction has actually removed, per partition, or 0 where none was.
    ///
    /// <para>This is what makes a missing head readable. A log whose lowest id is 5 has either
    /// compacted 1 through 4 or never received them, and only the store knows which. Without this
    /// the two are indistinguishable and no rule can call either one a hole.</para>
    /// </summary>
    private readonly Dictionary<int, long> compactedThrough = new();

    /// <summary>
    /// The snapshot boundary installed last, per partition, while the boundary entry survives.
    ///
    /// <para><b>Why the store records it.</b> <c>IWAL.InstallSnapshotBoundary</c> writes a
    /// checkpoint at the boundary and may discard the suffix above it. It does not remove the
    /// entries below it: those stay until a later compaction pass. So after an install a follower
    /// can hold entry 1, nothing from 2 to the boundary, and the boundary itself. The snapshot
    /// covers every id below the boundary, so that range is not a hole. Compaction did not remove
    /// it either, and a rule that read only <see cref="compactedThrough"/> reported a committed
    /// prefix with a hole in it. That happened on the first scenario that installed a snapshot.</para>
    ///
    /// <para>Recorded at install time and dropped when a crash takes the boundary entry with it.
    /// Inferring it afterwards from a checkpoint entry above a gap would be a guess, and the same
    /// shape is also a real hole under a checkpoint.</para>
    /// </summary>
    private readonly Dictionary<int, long> snapshotBoundary = new();

    /// <summary>
    /// The last checkpoint a crash restores, for each partition whose current one is still inside the
    /// fsync window. Absent means that the current value is durable.
    ///
    /// <para><b>Why the store tracks it.</b> A production store persists the last checkpoint as a value
    /// of its own, in the same batch as the rows, and a restarted process reads that value. It does not
    /// derive it from the rows. A crash here used to rebuild the store from its rows alone, which
    /// derived the value again under the rule of the current code, so no simulated restart could open a
    /// store whose last checkpoint disagrees with its rows.</para>
    /// </summary>
    private readonly Dictionary<int, long> priorLastCheckpoint = new();

    /// <summary>
    /// Stands for the last checkpoint value in the id lists of the fsync window
    /// (<see cref="ridingEntries"/>, <see cref="PendingFsync"/>). No log entry has a negative id.
    /// </summary>
    private const long LastCheckpointKey = -1;

    /// <summary>
    /// Partitions the out-of-space fault applies to, or null for every partition. A scenario
    /// almost always wants a scope: a fault that also hits partition 0 takes down the control plane,
    /// and the run then measures how a cluster dies rather than how Raft handles a bad disk.
    /// </summary>
    private HashSet<int>? outOfSpaceScope;

    private bool outOfSpace;
    private int failNextWrites;
    private HashSet<int>? failNextWritesScope;
    private int failNextUnsyncedWrites;
    private int failNextUnsyncedWritesPartition;
    private bool disposed;

    private long writes;
    private long entriesWritten;
    private long syncWrites;
    private long nonSyncWrites;
    private long failedWrites;
    private long compactions;
    private long entriesCompacted;
    private long truncations;
    private long metadataWrites;
    private long crashes;
    private long entriesLostOnCrash;
    private long metadataKeysLostOnCrash;
    private long syncWritesWaited;
    private long simulatedWaitMilliseconds;
    private long writesFailedByCrash;

    /// <summary>
    /// Builds a store over a fresh inner log, with no clock to wait on. Such a store runs only in
    /// <see cref="SimulatedWriteLatencyMode.Logical"/> mode.
    /// </summary>
    /// <param name="logger">Passed to the inner store.</param>
    /// <param name="nowMilliseconds">
    /// Reads simulated time. Supply the cluster's virtual clock so that the durability window is
    /// measured in the same time the rest of the run advances; a run that measured it in real time
    /// would not replay.
    /// </param>
    public SimulatedWAL(ILogger<IRaft> logger, Func<long> nowMilliseconds)
    {
        this.logger = logger;
        this.nowMilliseconds = nowMilliseconds;
        inner = new InMemoryWAL(logger);
    }

    /// <summary>
    /// Builds a store over a fresh inner log that can also run in
    /// <see cref="SimulatedWriteLatencyMode.Blocking"/> mode.
    /// </summary>
    /// <param name="logger">Passed to the inner store.</param>
    /// <param name="nowMilliseconds">Reads simulated time. See the other constructor.</param>
    /// <param name="tickSource">
    /// The clock a blocking sync write waits on, through
    /// <see cref="IMonotonicTickSource.DelayAsync"/>. Supply the same clock that
    /// <paramref name="nowMilliseconds"/> reads, so that a wait ends when the harness moves that
    /// clock past its deadline and at no other moment.
    /// </param>
    public SimulatedWAL(ILogger<IRaft> logger, Func<long> nowMilliseconds, IMonotonicTickSource tickSource)
        : this(logger, nowMilliseconds)
    {
        ArgumentNullException.ThrowIfNull(tickSource);
        this.tickSource = tickSource;
    }

    /// <summary>
    /// Simulated milliseconds a sync write takes to become durable. Zero, the default, makes the
    /// store behave like the inner one for every sync write: nothing is ever inside the window, and
    /// no write waits. Raise it to model a slow disk. <see cref="WriteLatencyMode"/> decides whether
    /// the latency widens what a crash can take, or delays the write.
    /// </summary>
    public long WriteLatencyMilliseconds { get; set; }

    /// <summary>
    /// What <see cref="WriteLatencyMilliseconds"/> does to a sync write. See
    /// <see cref="SimulatedWriteLatencyMode"/> and the class remarks.
    ///
    /// <para>Change it between runs, or while no write waits. A write already in the disk queue
    /// finishes under the mode it entered with, so a switch to <c>Logical</c> lets later writes pass
    /// the ones still queued.</para>
    /// </summary>
    /// <exception cref="InvalidOperationException">
    /// When the value is <c>Blocking</c> and the store was built without a tick source.
    /// </exception>
    public SimulatedWriteLatencyMode WriteLatencyMode
    {
        get
        {
            lock (gate)
                return writeLatencyMode;
        }
        set
        {
            if (value == SimulatedWriteLatencyMode.Blocking && tickSource is null)
                throw new InvalidOperationException(
                    "Blocking write latency waits on simulated time, and this store has no tick source. " +
                    "Build it with the constructor that takes an IMonotonicTickSource.");

            lock (gate)
                writeLatencyMode = value;
        }
    }

    /// <summary>
    /// Throws when <paramref name="driver"/> drives the node that uses this store and the store is in
    /// <see cref="SimulatedWriteLatencyMode.Blocking"/> mode.
    ///
    /// <para><b>Why a harness must call it.</b> Under a driver the write-ahead log runs inline on the
    /// driving thread (<see cref="IRaftSchedulingDriver.PumpWriteAheadLog"/>), and only that thread
    /// moves the clock. A blocking sync write would wait for a clock that nobody can move. The store
    /// cannot see the driver, so the harness that owns both checks them together: at start, and
    /// again whenever it sets the mode.</para>
    /// </summary>
    /// <exception cref="InvalidOperationException">When the node is driven and the mode is blocking.</exception>
    public void ThrowIfDrivenAndBlocking(IRaftSchedulingDriver driver)
    {
        ArgumentNullException.ThrowIfNull(driver);

        if (driver.IsDriven && WriteLatencyMode == SimulatedWriteLatencyMode.Blocking)
            throw new InvalidOperationException(
                "A driven node cannot use a SimulatedWAL in Blocking latency mode: the write runs on the " +
                "driving thread, which is the only thread that moves the clock it waits on. Use threaded " +
                "scheduling, or Logical mode.");
    }

    /// <summary>
    /// Mutations that entered the disk queue of <see cref="SimulatedWriteLatencyMode.Blocking"/> mode
    /// and have not returned: the one at the head and every one waiting behind it. Always zero in
    /// <see cref="SimulatedWriteLatencyMode.Logical"/> mode.
    /// </summary>
    public long PendingDiskWrites
    {
        get
        {
            lock (gate)
                return nextTicket - servingTicket;
        }
    }

    /// <summary>
    /// The simulated time at which the sync write at the head of the disk queue stops waiting, or
    /// null when no write waits on the clock.
    ///
    /// <para>A harness reads this to tell work that waits on time from work that is only slow. A
    /// node whose executor called into the store behind such a write cannot finish its step until
    /// the clock moves past this value, so a step barrier must not wait for it.</para>
    /// </summary>
    public long? NextWriteDueMilliseconds
    {
        get
        {
            lock (gate)
                return headDueMilliseconds;
        }
    }

    /// <summary>
    /// The first half of a crash: the power goes. Each mutation that waits in the disk queue fails
    /// with <see cref="RaftOperationStatus.Errored"/> and stores nothing, and each mutation that
    /// arrives later fails at once, until <see cref="Crash"/> brings the store back. Reads still
    /// answer.
    ///
    /// <para><b>Why a harness calls this before it disposes the node.</b> Disposing a
    /// <see cref="RaftManager"/> drains its executors and joins its WAL threads. In
    /// <see cref="SimulatedWriteLatencyMode.Blocking"/> mode a WAL thread can wait on the simulated
    /// clock, and nobody moves the clock during a crash, so the dispose would wait forever. After the
    /// power cut no write waits. A dead process writes nothing anyway, so the writes the dispose
    /// still makes are lost, as they would be.</para>
    ///
    /// <para><see cref="Crash"/> fails the waiting writes itself, so a caller that crashes the store
    /// directly need not call this first.</para>
    /// </summary>
    public void CutPower()
    {
        lock (gate)
        {
            powerCut = true;
            ReleaseWaitingWritesLocked();
        }
    }

    // ── Fault injection ───────────────────────────────────────────────────

    /// <summary>
    /// Refuses every write while set. This is the <c>ENOSPC</c> mode: the call returns
    /// <see cref="RaftOperationStatus.Errored"/> and stores nothing, which is what a full disk does
    /// and what the Raft write path must survive without losing a committed entry.
    /// </summary>
    /// <param name="value">Whether the disk is full.</param>
    /// <param name="partitionId">
    /// The partition to starve, or null for every partition. Prefer naming one: starving partition 0
    /// as well takes the control plane down with it.
    /// </param>
    public void SetOutOfSpace(bool value, int? partitionId = null)
    {
        lock (gate)
        {
            outOfSpace = value;
            outOfSpaceScope = value && partitionId.HasValue ? [partitionId.Value] : null;
        }
    }

    /// <summary>Refuses the next <paramref name="count"/> writes, then behaves normally again.</summary>
    /// <param name="count">How many writes to refuse.</param>
    /// <param name="partitionId">The partition to fail on, or null for every partition.</param>
    public void FailNextWrites(int count, int? partitionId = null)
    {
        lock (gate)
        {
            failNextWrites = count;
            failNextWritesScope = partitionId.HasValue ? [partitionId.Value] : null;
        }
    }

    /// <summary>
    /// Refuses the next <paramref name="count"/> writes on <paramref name="partitionId"/> that do
    /// not ask for their own fsync, and lets every synced write through.
    ///
    /// <para>On the single-fsync fast path that is the commit marker and nothing else, so a scenario
    /// can let a propose reach its quorum and then lose only the marker. <see cref="FailNextWrites"/>
    /// cannot do that: the propose is the next write, and it takes the fault.</para>
    /// </summary>
    /// <param name="count">How many unsynced writes to refuse.</param>
    /// <param name="partitionId">The partition to fail on.</param>
    public void FailNextUnsyncedWrites(int count, int partitionId)
    {
        lock (gate)
        {
            failNextUnsyncedWrites = count;
            failNextUnsyncedWritesPartition = partitionId;
        }
    }

    /// <summary>
    /// Clears every injected fault, leaving the durability model untouched.
    ///
    /// <para>Teardown calls this. A node that is still refusing writes cannot commit the roster
    /// change a graceful leave waits for, so a fault left set turns every shutdown into a timeout —
    /// including the shutdown of a run that already failed for its own reasons.</para>
    /// </summary>
    public void ClearFaults()
    {
        lock (gate)
        {
            outOfSpace = false;
            outOfSpaceScope = null;
            failNextWrites = 0;
            failNextWritesScope = null;
            failNextUnsyncedWrites = 0;
            retentionHolds.Clear();
            restoreReadHoldsUntil.Clear();
        }
    }

    /// <summary>
    /// Pins entries at or above <paramref name="index"/> against compaction, whatever checkpoint the
    /// caller passes. This is the retention hold a leader places while a follower is still behind:
    /// the interesting failure is what happens when the hold and the checkpoint floor disagree.
    /// </summary>
    public void SetRetentionHold(int partitionId, long index)
    {
        lock (gate)
            retentionHolds[partitionId] = index;
    }

    /// <summary>Removes a retention hold, letting compaction reach the checkpoint floor again.</summary>
    public void ClearRetentionHold(int partitionId)
    {
        lock (gate)
            retentionHolds.Remove(partitionId);
    }

    /// <summary>
    /// Loses everything inside the fsync window and comes back holding only durable state.
    ///
    /// <para>This is a crash and the restart that follows it, in one call: the caller's next read
    /// sees the store a restarted process would open. Entries written but not yet fsynced revert to
    /// their last durable version, or disappear when they had none. Deletions already applied stay
    /// applied.</para>
    ///
    /// <para>In <see cref="SimulatedWriteLatencyMode.Blocking"/> mode a mutation can still wait in
    /// the disk queue. The crash fails each one with <see cref="RaftOperationStatus.Errored"/>, and
    /// none of them stores anything: the crash does not wait for a latency to pass. A sync write that
    /// already returned <see cref="RaftOperationStatus.Success"/> applied and became durable before it
    /// returned, so no crash takes it. The store takes writes again when this returns, which also
    /// ends a <see cref="CutPower"/>.</para>
    /// </summary>
    public void Crash()
    {
        lock (gate)
        {
            ReleaseWaitingWritesLocked();
            powerCut = false;

            AdvanceDurability(nowMilliseconds());

            Dictionary<int, List<RaftLog>> image = new();
            Dictionary<int, long> durableLastCheckpoints = new();
            long lostEntries = 0;

            foreach (int partitionId in knownPartitions)
            {
                Dictionary<long, RaftLog> retained = new();
                foreach (RaftLog entry in inner.ReadLogsRange(partitionId, 0, int.MaxValue))
                    retained[entry.Id] = entry;

                long durableLastCheckpoint =
                    priorLastCheckpoint.TryGetValue(partitionId, out long priorCheckpoint)
                        ? priorCheckpoint
                        : inner.GetLastCheckpoint(partitionId);

                if (durableLastCheckpoint > 0)
                    durableLastCheckpoints[partitionId] = durableLastCheckpoint;

                if (priorEntries.TryGetValue(partitionId, out Dictionary<long, RaftLog?>? window))
                {
                    foreach ((long id, RaftLog? prior) in window)
                    {
                        // A durable last checkpoint landed with, or after, the resolved version of every
                        // row it covers. So that version is durable too, even when the row was
                        // written again since and waits for another fsync.
                        if (id <= durableLastCheckpoint && (prior is null || IsUnresolved(prior)))
                            continue;

                        lostEntries++;

                        if (prior is null)
                            retained.Remove(id);
                        else
                            retained[id] = prior;
                    }
                }

                if (retained.Count > 0)
                    image[partitionId] = retained.Values.OrderBy(entry => entry.Id).ToList();
            }

            Dictionary<string, string> durableMetadata = new(metadataMirror);
            foreach ((string key, string? prior) in priorMetadata)
            {
                metadataKeysLostOnCrash++;

                if (prior is null)
                    durableMetadata.Remove(key);
                else
                    durableMetadata[key] = prior;
            }

            // A boundary whose checkpoint entry the crash reverted no longer covers anything: the
            // restarted process cannot know the snapshot was ever installed.
            foreach (int partitionId in snapshotBoundary.Keys.ToList())
            {
                long boundary = snapshotBoundary[partitionId];

                bool survived = image.TryGetValue(partitionId, out List<RaftLog>? kept)
                                && kept.Any(entry => entry.Id == boundary && entry.Type == RaftLogType.CommittedCheckpoint);

                if (!survived)
                    snapshotBoundary.Remove(partitionId);
            }

            // A disk that acknowledged an fsync and then lost the write: the newest resolved rows go
            // back to Proposed, although they were durable by the interface's contract. See
            // LoseResolutionsOnNextCrash.
            foreach ((int partitionId, int count) in lyingDiskResolutions)
            {
                if (!image.TryGetValue(partitionId, out List<RaftLog>? kept))
                    continue;

                List<RaftLog> newest = kept
                    .Where(entry => entry.Type == RaftLogType.Committed)
                    .OrderByDescending(entry => entry.Id)
                    .Take(count)
                    .ToList();

                foreach (RaftLog entry in newest)
                {
                    int position = kept.FindIndex(candidate => candidate.Id == entry.Id);
                    RaftLog reverted = Copy(entry);
                    reverted.Type = RaftLogType.Proposed;
                    kept[position] = reverted;
                    resolutionsLostByLyingDisk++;
                }
            }

            lyingDiskResolutions.Clear();

            inner.Dispose();
            inner = new InMemoryWAL(logger);

            foreach ((int partitionId, List<RaftLog> entries) in image)
                RestoreImageLocked(partitionId, entries, durableLastCheckpoints.GetValueOrDefault(partitionId, -1));

            metadataMirror.Clear();
            foreach ((string key, string value) in durableMetadata)
            {
                inner.SetMetaData(key, value);
                metadataMirror[key] = value;
            }

            priorEntries.Clear();
            priorMetadata.Clear();
            priorLastCheckpoint.Clear();
            ridingEntries.Clear();
            ridingMetadata.Clear();
            inFlight.Clear();

            crashes++;
            entriesLostOnCrash += lostEntries;
        }
    }

    /// <summary>
    /// Puts the rows a crash left, and the last checkpoint it left, into the new inner store.
    ///
    /// <para>The value is set through the snapshot boundary call, the one public call that sets it
    /// without a look at the rows, and the rows then replace the boundary row. A checkpoint row above
    /// the value goes in first and alone: the inner store then finds its prefix absent and does not
    /// raise the value, as the production store did not when that row landed.</para>
    /// </summary>
    private void RestoreImageLocked(int partitionId, List<RaftLog> entries, long lastCheckpoint)
    {
        if (lastCheckpoint > 0)
            inner.InstallSnapshotBoundary(partitionId, lastCheckpoint, lastIncludedTerm: 0, sync: true);

        for (int index = entries.Count - 1; index >= 0; index--)
        {
            if (entries[index].Type == RaftLogType.CommittedCheckpoint && entries[index].Id > lastCheckpoint)
                inner.Write([(partitionId, [Copy(entries[index])])]);
        }

        inner.Write([(partitionId, entries
            .Where(entry => entry.Type != RaftLogType.CommittedCheckpoint || entry.Id <= lastCheckpoint)
            .Select(Copy)
            .ToList())]);

        // A repaired last checkpoint can name a compacted id, which has no row to replace the boundary.
        if (lastCheckpoint > 0 && entries.TrueForAll(entry => entry.Id != lastCheckpoint))
            inner.CompactLogsOlderThan(partitionId, lastCheckpoint + 1, int.MaxValue);
    }

    private static bool IsUnresolved(RaftLog entry) =>
        entry.Type is RaftLogType.Proposed or RaftLogType.ProposedCheckpoint;

    /// <summary>
    /// Makes the next <see cref="Crash"/> turn the newest <paramref name="count"/> <c>Committed</c>
    /// rows of <paramref name="partitionId"/> back into <c>Proposed</c> rows, although they were
    /// durable: a disk that acknowledged an fsync and then lost the write.
    ///
    /// <para><b>What it is for.</b> A liveness test, not a safety one. Raft's durability argument
    /// assumes an acknowledged fsync holds, so no safety claim survives this fault. What must still
    /// hold is that the cluster repairs the node. The shape it produces — a follower that reported an
    /// entry as committed and durable, and after a restart holds it only as proposed — is the state
    /// in which the leader's backfill anchored on its compacted copy of that entry is refused. A
    /// library defect once reached that state; this reaches it with the defect fixed, so the
    /// leader's answer to the refusal stays tested.</para>
    ///
    /// <para>Armed until the next crash, which consumes it.</para>
    /// </summary>
    public void LoseResolutionsOnNextCrash(int partitionId, int count)
    {
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(count);

        lock (gate)
            lyingDiskResolutions[partitionId] = count;
    }

    /// <summary>Resolved rows the lying-disk fault turned back into proposed rows.</summary>
    public long ResolutionsLostByLyingDisk
    {
        get
        {
            lock (gate)
                return resolutionsLostByLyingDisk;
        }
    }

    private readonly Dictionary<int, int> lyingDiskResolutions = [];
    private long resolutionsLostByLyingDisk;

    /// <summary>
    /// Deletes everything the disk holds: every entry, every metadata key (the stored term and vote
    /// included), and every record of compaction and snapshot boundaries. The next open sees an
    /// empty store.
    ///
    /// <para><b>What it models.</b> A node whose data directory was lost or replaced and that comes
    /// back under the same endpoint: the Kahuna restart fixed in commit <c>3552ab9</c>.
    /// The cluster roster still names it, so nothing in membership resets what the leader recorded
    /// about its previous life.</para>
    ///
    /// <para><b>What Raft does not promise here.</b> The stored vote goes too, so the node can vote
    /// twice in one term. Raft's safety argument assumes a vote survives a restart. A run that uses
    /// this and then breaks one-leader-per-term has found that assumption, not necessarily a
    /// Kommander defect, and the failure must be read with that in mind.</para>
    ///
    /// <para>Call it only on a crashed node, between <see cref="Crash"/> and the restart.</para>
    /// </summary>
    public void Wipe()
    {
        lock (gate)
        {
            inner.Dispose();
            inner = new InMemoryWAL(logger);

            priorEntries.Clear();
            priorMetadata.Clear();
            priorLastCheckpoint.Clear();
            metadataMirror.Clear();
            ridingEntries.Clear();
            ridingMetadata.Clear();
            inFlight.Clear();
            knownPartitions.Clear();
            compactionsAboveFloor.Clear();
            compactedThrough.Clear();
            snapshotBoundary.Clear();
            restoreReadHoldsUntil.Clear();

            wipes++;
        }
    }

    /// <summary>
    /// True while a write-refusing fault is set: out of space, or writes still to fail. A slow disk
    /// and a retention hold are not counted, because neither refuses a write.
    /// </summary>
    public bool HasWriteFault
    {
        get
        {
            lock (gate)
                return outOfSpace || failNextWrites > 0 || failNextUnsyncedWrites > 0;
        }
    }

    /// <summary>How many times <see cref="Wipe"/> emptied this store.</summary>
    public long Wipes
    {
        get
        {
            lock (gate)
                return wipes;
        }
    }

    private long wipes;

    /// <summary>
    /// The store's state now, for the invariant checks and for a failure report. Advances durability
    /// to the current simulated time first, so a window that has already elapsed is not reported as
    /// still open.
    /// </summary>
    public SimulatedWalSnapshot Snapshot()
    {
        lock (gate)
        {
            AdvanceDurability(nowMilliseconds());

            Dictionary<int, SimulatedWalPartitionSnapshot> partitions = new();
            int nonDurableEntries = 0;

            foreach (int partitionId in knownPartitions.OrderBy(id => id))
            {
                List<RaftLog> entries = inner.ReadLogsRange(partitionId, 0, int.MaxValue);

                List<long> nonDurableIds = priorEntries.TryGetValue(partitionId, out Dictionary<long, RaftLog?>? window)
                    ? window.Keys.OrderBy(id => id).ToList()
                    : [];

                nonDurableEntries += nonDurableIds.Count;

                if (entries.Count == 0 && nonDurableIds.Count == 0)
                    continue;

                Dictionary<RaftLogType, int> countByType = new();
                HashSet<long> present = [];

                foreach (RaftLog entry in entries)
                {
                    countByType[entry.Type] = countByType.GetValueOrDefault(entry.Type) + 1;
                    present.Add(entry.Id);
                }

                long firstId = entries.Count > 0 ? entries[0].Id : -1;
                long maxId = entries.Count > 0 ? entries[^1].Id : 0;

                // Ids below an installed snapshot boundary are covered by the snapshot, not missing.
                long boundary = snapshotBoundary.GetValueOrDefault(partitionId);

                List<long> missing = [];
                for (long id = Math.Max(firstId, boundary); firstId >= 0 && id <= maxId; id++)
                {
                    if (!present.Contains(id))
                        missing.Add(id);
                }

                (int aboveFloor, long worstRequest, long worstCertified) =
                    compactionsAboveFloor.GetValueOrDefault(partitionId, (0, -1, -1));

                long compacted = compactedThrough.GetValueOrDefault(partitionId);

                partitions[partitionId] = new SimulatedWalPartitionSnapshot(
                    partitionId,
                    entries.Count,
                    firstId,
                    maxId,
                    inner.GetLastCheckpoint(partitionId),
                    countByType,
                    missing,
                    nonDurableIds,
                    aboveFloor,
                    worstRequest,
                    worstCertified,
                    compacted,
                    boundary);
            }

            return new SimulatedWalSnapshot(
                partitions,
                CountersLocked(),
                nonDurableEntries,
                ridingMetadata.Concat(priorMetadata.Keys).Distinct().OrderBy(key => key, StringComparer.Ordinal).ToList());
        }
    }

    /// <summary>What this store has done so far.</summary>
    public SimulatedWalCounters Counters
    {
        get
        {
            lock (gate)
                return CountersLocked();
        }
    }

    // ── Write paths ───────────────────────────────────────────────────────

    /// <inheritdoc />
    public RaftOperationStatus Write(List<(int, List<RaftLog>)> logs) => Write(logs, sync: true);

    /// <inheritdoc />
    public RaftOperationStatus Write(List<(int, List<RaftLog>)> logs, bool sync)
    {
        return ThroughDisk(sync, RaftOperationStatus.Errored, () =>
        {
            long now = nowMilliseconds();
            AdvanceDurability(now);

            // A batch is atomic per partition, so a fault that covers any partition in the batch
            // refuses the whole call rather than storing part of it.
            if (outOfSpace && InScope(logs, outOfSpaceScope))
            {
                failedWrites++;
                return RaftOperationStatus.Errored;
            }

            if (failNextWrites > 0 && InScope(logs, failNextWritesScope))
            {
                failNextWrites--;
                failedWrites++;
                return RaftOperationStatus.Errored;
            }

            if (!sync && failNextUnsyncedWrites > 0 && InScope(logs, [failNextUnsyncedWritesPartition]))
            {
                failNextUnsyncedWrites--;
                failedWrites++;
                return RaftOperationStatus.Errored;
            }

            // The pre-write version of every touched id must be captured before the store changes,
            // because after the write it is gone and a crash would have nothing to restore.
            foreach ((int partitionId, List<RaftLog> entries) in logs)
            {
                knownPartitions.Add(partitionId);

                foreach (RaftLog entry in entries)
                    CapturePriorEntry(partitionId, entry.Id);
            }

            Dictionary<int, long> checkpointBefore = new();
            foreach ((int partitionId, List<RaftLog> _) in logs)
                checkpointBefore[partitionId] = inner.GetLastCheckpoint(partitionId);

            // The store keeps its own copies. See StoreCopies.
            RaftOperationStatus status = inner.Write(StoreCopies(logs), sync);
            if (status != RaftOperationStatus.Success)
                return status;

            writes++;
            if (sync)
                syncWrites++;
            else
                nonSyncWrites++;

            foreach ((int partitionId, List<RaftLog> entries) in logs)
            {
                entriesWritten += entries.Count;

                List<long> ids = entries.Select(entry => entry.Id).ToList();
                TrackLastCheckpoint(partitionId, checkpointBefore[partitionId], ids);

                if (sync)
                    ScheduleFsync(now, partitionId, ids);
                else
                    Ride(partitionId, ids);
            }

            return status;
        });
    }

    /// <inheritdoc />
    public string? GetMetaData(string key)
    {
        lock (gate)
            return inner.GetMetaData(key);
    }

    /// <inheritdoc />
    public bool SetMetaData(string key, string value)
    {
        // No fsync of its own: the interface documents metadata as riding the backend's fsync
        // cadence. In blocking mode it still waits its turn in the disk queue.
        return ThroughDisk(fsync: false, refused: false, () =>
        {
            AdvanceDurability(nowMilliseconds());

            if (!priorMetadata.ContainsKey(key))
                priorMetadata[key] = metadataMirror.GetValueOrDefault(key);

            if (!inner.SetMetaData(key, value))
                return false;

            metadataMirror[key] = value;
            ridingMetadata.Add(key);
            metadataWrites++;
            return true;
        });
    }

    /// <inheritdoc />
    public (RaftOperationStatus Status, int Removed) CompactLogsOlderThan(
        int partitionId,
        long lastCheckpoint,
        int compactNumberEntries,
        int? maxTotalEntries = null)
    {
        return ThroughDisk(fsync: false, refused: (RaftOperationStatus.Errored, 0), () =>
        {
            AdvanceDurability(nowMilliseconds());

            // Record an over-reaching request before clamping it. The clamp below would hide the
            // very thing worth catching: a caller asking to remove entries the certified checkpoint
            // still promises are readable.
            long certified = inner.GetLastCheckpoint(partitionId);

            if (lastCheckpoint > certified)
            {
                (int count, long worstRequest, long worstCertified) =
                    compactionsAboveFloor.GetValueOrDefault(partitionId, (0, -1, -1));

                compactionsAboveFloor[partitionId] = lastCheckpoint > worstRequest
                    ? (count + 1, lastCheckpoint, certified)
                    : (count + 1, worstRequest, worstCertified);
            }

            // A retention hold pins entries at or above its index, so the effective floor is the
            // lower of the two. Clamping here rather than refusing the call models the production
            // behaviour: compaction still runs, it just stops earlier.
            long floor = retentionHolds.TryGetValue(partitionId, out long hold)
                ? Math.Min(lastCheckpoint, hold)
                : lastCheckpoint;

            (RaftOperationStatus status, int removed) =
                inner.CompactLogsOlderThan(partitionId, floor, compactNumberEntries, maxTotalEntries);

            if (status == RaftOperationStatus.Success)
            {
                compactions++;
                entriesCompacted += removed;

                if (removed > 0)
                {
                    // What was removed, not what was asked for: the retention hold may have stopped
                    // it earlier, and a rule reading the request would then treat retained entries
                    // as gone.
                    List<RaftLog> remaining = inner.ReadLogsRange(partitionId, 0, 1);

                    long highestRemoved = remaining.Count > 0 ? remaining[0].Id - 1 : floor - 1;

                    compactedThrough[partitionId] =
                        Math.Max(compactedThrough.GetValueOrDefault(partitionId), highestRemoved);

                    DropVanishedTracking(partitionId);
                }
            }

            return (status, removed);
        });
    }

    /// <inheritdoc />
    public RaftOperationStatus DeletePartitionWAL(int partitionId)
    {
        return ThroughDisk(fsync: false, refused: RaftOperationStatus.Errored, () =>
        {
            RaftOperationStatus status = inner.DeletePartitionWAL(partitionId);

            if (status == RaftOperationStatus.Success)
            {
                priorEntries.Remove(partitionId);
                priorLastCheckpoint.Remove(partitionId);
                ridingEntries.Remove(partitionId);
                compactedThrough.Remove(partitionId);
                snapshotBoundary.Remove(partitionId);

                foreach (PendingFsync pending in inFlight)
                {
                    if (pending.PartitionId == partitionId)
                        pending.LogIds.Clear();
                }

                // The reclaim also removes metadata (the HLC floor). The crash image is built from the
                // mirror and the prior values, so a key left there would come back at the next crash.
                // The inner store decides which keys went: this store does not know their names.
                foreach (string key in metadataMirror.Keys.Where(key => inner.GetMetaData(key) is null).ToList())
                {
                    metadataMirror.Remove(key);
                    priorMetadata.Remove(key);
                    ridingMetadata.Remove(key);
                }
            }

            return status;
        });
    }

    /// <inheritdoc />
    public RaftOperationStatus TruncateLogsAfter(int partitionId, long afterLogId)
    {
        return ThroughDisk(fsync: false, refused: RaftOperationStatus.Errored, () =>
        {
            AdvanceDurability(nowMilliseconds());

            RaftOperationStatus status = inner.TruncateLogsAfter(partitionId, afterLogId);

            if (status == RaftOperationStatus.Success)
            {
                truncations++;
                DropVanishedTracking(partitionId);
            }

            return status;
        });
    }

    /// <inheritdoc />
    public RaftOperationStatus TruncateProposedLogsAfter(int partitionId, long afterLogId)
    {
        return ThroughDisk(fsync: false, refused: RaftOperationStatus.Errored, () =>
        {
            AdvanceDurability(nowMilliseconds());

            RaftOperationStatus status = inner.TruncateProposedLogsAfter(partitionId, afterLogId);

            if (status == RaftOperationStatus.Success)
            {
                truncations++;
                DropVanishedTracking(partitionId);
            }

            return status;
        });
    }

    /// <summary>
    /// The interface's truncation that also answers the max id after it.
    ///
    /// <para>A refused call answers the max id the store holds now, because the truncation did not
    /// happen. The repair caller reads the max whatever the status, so a placeholder value there
    /// would move the caller's frontier to an id the log does not end at.</para>
    /// </summary>
    public (RaftOperationStatus Status, long MaxLogId) TruncateLogsAfterAndGetMax(int partitionId, long afterLogId)
    {
        return ThroughDisk(
            fsync: false,
            refused: () => (RaftOperationStatus.Errored, inner.GetMaxLog(partitionId)),
            () =>
            {
                AdvanceDurability(nowMilliseconds());

                (RaftOperationStatus status, long maxLogId) = inner.TruncateLogsAfterAndGetMax(partitionId, afterLogId);

                if (status == RaftOperationStatus.Success)
                {
                    truncations++;
                    DropVanishedTracking(partitionId);
                }

                return (status, maxLogId);
            });
    }

    /// <inheritdoc />
    public (RaftOperationStatus Status, bool SuffixTruncated) InstallSnapshotBoundary(
        int partitionId, long snapshotIndex, long lastIncludedTerm, bool sync)
    {
        return ThroughDisk(sync, refused: (RaftOperationStatus.Errored, false), () =>
        {
            long now = nowMilliseconds();
            AdvanceDurability(now);

            knownPartitions.Add(partitionId);

            long checkpointBefore = inner.GetLastCheckpoint(partitionId);

            // The install drops the unresolved rows below the boundary in the same batch as the
            // boundary itself. A crash before that batch is durable therefore brings back both, unlike
            // the other deletions of this store: such a row can be one that this node acknowledged.
            List<long> ids = inner.ReadLogsRange(partitionId, 0)
                .Where(entry => entry.Id < snapshotIndex && IsUnresolved(entry))
                .Select(entry => entry.Id)
                .ToList();
            ids.Add(snapshotIndex);

            foreach (long id in ids)
                CapturePriorEntry(partitionId, id);

            (RaftOperationStatus status, bool suffixTruncated) =
                inner.InstallSnapshotBoundary(partitionId, snapshotIndex, lastIncludedTerm, sync);

            if (status != RaftOperationStatus.Success)
                return (status, suffixTruncated);

            writes++;
            entriesWritten++;

            if (suffixTruncated)
            {
                truncations++;
                DropVanishedTracking(partitionId, deletedWithBoundary: ids);
            }

            TrackLastCheckpoint(partitionId, checkpointBefore, ids);

            // The same rule the inner store applies to its last checkpoint: a truncating install
            // resets the boundary, a retaining one can only raise it.
            snapshotBoundary[partitionId] = suffixTruncated
                ? snapshotIndex
                : Math.Max(snapshotBoundary.GetValueOrDefault(partitionId), snapshotIndex);

            if (sync)
            {
                syncWrites++;
                ScheduleFsync(now, partitionId, ids);
            }
            else
            {
                nonSyncWrites++;
                Ride(partitionId, ids);
            }

            return (status, suffixTruncated);
        });
    }

    // ── Read paths ────────────────────────────────────────────────────────

    /// <inheritdoc />
    public List<RaftLog> ReadLogs(int partitionId)
    {
        // The restore's Phase 1 read. A scenario may hold it for a span of simulated time so the
        // partition is reachable, and answering, before its restore has landed — see HoldRestoreReads.
        // Waited out on the read-scheduler thread with the store's lock released, so writes and the
        // harness keep moving; only this partition's reads queue behind it. Threaded mode only.
        while (true)
        {
            long until;
            lock (gate)
            {
                if (disposed || !restoreReadHoldsUntil.TryGetValue(partitionId, out until) || nowMilliseconds() >= until)
                    break;
            }

            Thread.Sleep(1);
        }

        lock (gate)
            return ReadCopies(inner.ReadLogs(partitionId));
    }

    /// <summary>
    /// Simulated-clock deadline before which a restore read of the partition does not return, keyed
    /// by partition. See <see cref="HoldRestoreReads"/>.
    /// </summary>
    private readonly Dictionary<int, long> restoreReadHoldsUntil = new();

    /// <summary>
    /// Makes the next restore read of <paramref name="partitionId"/> wait until
    /// <paramref name="forMilliseconds"/> of simulated time have passed from now.
    ///
    /// <para><b>What it is for.</b> A restarted node answers AppendEntries while Phase 1 of its
    /// restore is still reading the store, and everything those acks read is at its init. The
    /// window is a race against the read in threaded mode, so a scenario that must reach it holds
    /// the read for a known span of simulated time — the harness advances the clock as it steps,
    /// so the span is a step count, not a wall-clock guess. Threaded scheduling only: in driven
    /// mode the read runs on the driving thread and a wait there would park the driver.</para>
    /// </summary>
    public void HoldRestoreReads(int partitionId, long forMilliseconds)
    {
        lock (gate)
            restoreReadHoldsUntil[partitionId] = nowMilliseconds() + forMilliseconds;
    }

    /// <inheritdoc />
    public List<RaftLog> ReadLogsRange(int partitionId, long startLogIndex, int maxEntries = int.MaxValue)
    {
        lock (gate)
            return ReadCopies(inner.ReadLogsRange(partitionId, startLogIndex, maxEntries));
    }

    /// <inheritdoc />
    public List<RaftLog> ReadLogsRange(int partitionId, long startLogIndex, int maxEntries, long maxBytes)
    {
        lock (gate)
            return ReadCopies(inner.ReadLogsRange(partitionId, startLogIndex, maxEntries, maxBytes));
    }

    /// <inheritdoc />
    public long GetTermAt(int partitionId, long logIndex)
    {
        lock (gate)
            return inner.GetTermAt(partitionId, logIndex);
    }

    /// <inheritdoc />
    public (long Term, HLCTimestamp Time) GetTermAndTimeAt(int partitionId, long logIndex)
    {
        lock (gate)
            return inner.GetTermAndTimeAt(partitionId, logIndex);
    }

    /// <inheritdoc />
    public long GetMaxLog(int partitionId)
    {
        lock (gate)
            return inner.GetMaxLog(partitionId);
    }

    /// <inheritdoc />
    public long GetCurrentTerm(int partitionId)
    {
        lock (gate)
            return inner.GetCurrentTerm(partitionId);
    }

    /// <inheritdoc />
    public long GetLastCheckpoint(int partitionId)
    {
        lock (gate)
            return inner.GetLastCheckpoint(partitionId);
    }

    /// <inheritdoc />
    public void CertifyResolvedThrough(int partitionId, long logIndex)
    {
        lock (gate)
            inner.CertifyResolvedThrough(partitionId, logIndex);
    }

    /// <inheritdoc />
    public long RepairLastCheckpoint(int partitionId, long certifiedThrough)
    {
        lock (gate)
        {
            long before = inner.GetLastCheckpoint(partitionId);
            long repaired = inner.RepairLastCheckpoint(partitionId, certifiedThrough);

            if (repaired != before)
            {
                lastCheckpointRepairs++;

                // Durable at once, like a deletion. A crash that lost it would only repair it again.
                priorLastCheckpoint.Remove(partitionId);
            }

            return repaired;
        }
    }

    /// <summary>
    /// How many restores found a last checkpoint that covered an unresolved row and lowered it. The
    /// store rule keeps this at zero: anything else means that a write raised one wrongly.
    /// </summary>
    public long LastCheckpointRepairs
    {
        get
        {
            lock (gate)
                return lastCheckpointRepairs;
        }
    }

    private long lastCheckpointRepairs;

    /// <summary>
    /// The floor from this store's own record of what compaction removed, not the inner store's:
    /// a crash rebuilds the inner store and its in-memory floor with it, while deletion is durable
    /// here by the modelled contract (see the class remarks) — exactly as a production backend
    /// persists its floor in the same batch as the deletes.
    /// </summary>
    public long GetCompactionFloor(int partitionId)
    {
        lock (gate)
        {
            long through = compactedThrough.GetValueOrDefault(partitionId);
            return through > 0 ? through + 1 : 0;
        }
    }

    /// <inheritdoc />
    public int CountPersistedLogs(int partitionId)
    {
        lock (gate)
            return inner.CountPersistedLogs(partitionId);
    }

    /// <inheritdoc />
    public int CountRemovableLogs(int partitionId)
    {
        lock (gate)
            return inner.CountRemovableLogs(partitionId);
    }

    /// <summary>
    /// Deliberately does nothing.
    ///
    /// <para>A disk outlives the process that used it, and this store models a disk. Disposing a
    /// <see cref="RaftManager"/> disposes the write-ahead log it was handed, which is correct for a
    /// node shutting down and wrong for a node crashing: the crash scenario would come back to a
    /// store it could no longer read, and the whole point of a restart is reading what the crash
    /// left behind. The harness ends the store's life explicitly through
    /// <see cref="DisposeStore"/>.</para>
    /// </summary>
    public void Dispose()
    {
        // Intentionally empty. See the summary.
    }

    /// <summary>
    /// Really releases the store. Called by the harness at teardown, by nothing else. A mutation that
    /// still waits in the disk queue fails, and so does each later one in
    /// <see cref="SimulatedWriteLatencyMode.Blocking"/> mode, so no thread outlives the store in a
    /// wait.
    /// </summary>
    public void DisposeStore()
    {
        lock (gate)
        {
            if (disposed)
                return;

            disposed = true;
            ReleaseWaitingWritesLocked();
            inner.Dispose();
        }
    }

    // ── The disk queue ────────────────────────────────────────────────────

    /// <inheritdoc cref="ThroughDisk{TResult}(bool, Func{TResult}, Func{TResult})"/>
    private TResult ThroughDisk<TResult>(bool fsync, TResult refused, Func<TResult> apply) =>
        ThroughDisk(fsync, () => refused, apply);

    /// <summary>
    /// Runs one mutation through the disk, and answers <paramref name="refused"/> when the power is
    /// off or a crash fails the mutation. <paramref name="apply"/> and <paramref name="refused"/> run
    /// under <see cref="gate"/>.
    ///
    /// <para><b>Logical mode</b> is the store as it always was: the mutation applies at once, under
    /// the lock, and any latency only widens the fsync window.</para>
    ///
    /// <para><b>Blocking mode</b> keeps these rules:</para>
    /// <list type="number">
    ///   <item>One mutation at a time, in the order the mutations took their tickets. A mutation that
    ///   arrives while another waits waits behind it, so reads never see a later write before an
    ///   earlier one.</item>
    ///   <item>A mutation that asks for its own fsync (<paramref name="fsync"/>) waits
    ///   <see cref="WriteLatencyMilliseconds"/> on the tick source at the head of the queue, then
    ///   applies. Its fsync window is zero, so it is durable when it returns, and so is every write
    ///   that rode on it. Any other mutation has no wait of its own.</item>
    ///   <item>The wait releases <see cref="gate"/>, so reads, a <see cref="Snapshot"/> and a crash
    ///   run during it. Only the wait does: the mutation applies under the lock, so a crash sees it
    ///   either whole or not at all.</item>
    ///   <item>A crash, a power cut or a disposal raises the power epoch and cancels the wait. Each
    ///   mutation of the old epoch then fails without touching the store or the queue, which already
    ///   belong to the new epoch.</item>
    /// </list>
    /// </summary>
    private TResult ThroughDisk<TResult>(bool fsync, Func<TResult> refused, Func<TResult> apply)
    {
        lock (gate)
        {
            if (powerCut)
            {
                writesFailedByCrash++;
                return refused();
            }

            if (writeLatencyMode == SimulatedWriteLatencyMode.Logical)
                return apply();

            if (disposed)
                return refused();

            long epoch = powerEpoch;
            long ticket = nextTicket++;

            try
            {
                while (ticket != servingTicket)
                {
                    Monitor.Wait(gate);

                    if (epoch != powerEpoch)
                    {
                        writesFailedByCrash++;
                        return refused();
                    }
                }

                long latency = WriteLatencyMilliseconds;

                if (fsync && latency > 0)
                {
                    long startedAt = nowMilliseconds();

                    // Started under the lock, so a crash that takes the lock next cancels a wait that
                    // is already registered, never one about to be.
                    Task wait = tickSource!.DelayAsync(TimeSpan.FromMilliseconds(latency), powerSource.Token);
                    headDueMilliseconds = startedAt + latency;

                    Monitor.Exit(gate);

                    try
                    {
                        wait.Wait();
                    }
                    catch (AggregateException)
                    {
                        // Cancelled by a crash. The epoch check below decides what that means.
                    }
                    finally
                    {
                        Monitor.Enter(gate);
                    }

                    if (epoch != powerEpoch)
                    {
                        writesFailedByCrash++;
                        return refused();
                    }

                    headDueMilliseconds = null;
                    syncWritesWaited++;
                    simulatedWaitMilliseconds += nowMilliseconds() - startedAt;
                }

                return apply();
            }
            finally
            {
                // A mutation of an older epoch leaves the queue alone: the crash reset it, and the
                // new epoch's mutations own it now.
                if (epoch == powerEpoch)
                {
                    servingTicket++;
                    Monitor.PulseAll(gate);
                }
            }
        }
    }

    /// <summary>
    /// Fails every mutation that waits in the disk queue: raises the power epoch, cancels the latency
    /// wait, resets the queue and wakes every waiter, which then sees the new epoch and fails.
    /// Called under <see cref="gate"/> by a crash, a power cut and a disposal.
    /// </summary>
    private void ReleaseWaitingWritesLocked()
    {
        powerEpoch++;
        nextTicket = 0;
        servingTicket = 0;
        headDueMilliseconds = null;

        // The source is left for the collector rather than disposed: a waiter of the old epoch may
        // still hold its token, and only this cancel matters to it.
        CancellationTokenSource cancelled = powerSource;
        powerSource = new CancellationTokenSource();
        cancelled.Cancel();

        Monitor.PulseAll(gate);
    }

    // ── Durability bookkeeping ────────────────────────────────────────────

    /// <summary>
    /// Records the version of an id that a crash would restore. Only the first capture counts: a
    /// second write inside the same window replaces a version that was never durable, so restoring
    /// it would invent a state the store never had.
    /// </summary>
    private void CapturePriorEntry(int partitionId, long logId)
    {
        if (!priorEntries.TryGetValue(partitionId, out Dictionary<long, RaftLog?>? window))
        {
            window = new Dictionary<long, RaftLog?>();
            priorEntries[partitionId] = window;
        }

        if (window.ContainsKey(logId))
            return;

        List<RaftLog> found = inner.ReadLogsRange(partitionId, logId, 1);
        window[logId] = found.Count > 0 && found[0].Id == logId ? Copy(found[0]) : null;
    }

    /// <summary>
    /// Puts the last checkpoint into the fsync window of the write that just raised it, with the same
    /// first-capture rule as <see cref="CapturePriorEntry"/>. Only a truncation lowers it, and a
    /// deletion is durable at once here (see <see cref="DropVanishedTracking"/>).
    /// </summary>
    private void TrackLastCheckpoint(int partitionId, long before, List<long> ids)
    {
        if (inner.GetLastCheckpoint(partitionId) <= before)
            return;

        priorLastCheckpoint.TryAdd(partitionId, before);
        ids.Add(LastCheckpointKey);
    }

    /// <summary>
    /// Schedules the fsync that makes <paramref name="logIds"/> durable, and sweeps every write that
    /// was waiting for a carrier into it. That sweep is the single-fsync contract: a sync-off batch
    /// is durable once some later durable write on its partition lands.
    ///
    /// <para>In <see cref="SimulatedWriteLatencyMode.Blocking"/> mode the window is zero: the write
    /// already waited its latency in the disk queue, so it is durable now.</para>
    /// </summary>
    private void ScheduleFsync(long now, int partitionId, List<long> logIds)
    {
        long window = writeLatencyMode == SimulatedWriteLatencyMode.Blocking ? 0 : WriteLatencyMilliseconds;

        List<long> ids = new(logIds);

        if (ridingEntries.TryGetValue(partitionId, out HashSet<long>? waiting) && waiting.Count > 0)
        {
            ids.AddRange(waiting);
            waiting.Clear();
        }

        List<string> keys = ridingMetadata.ToList();
        ridingMetadata.Clear();

        inFlight.Add(new PendingFsync(now + window, partitionId, ids, keys));
    }

    /// <summary>Marks ids as written without an fsync of their own, awaiting a carrier.</summary>
    private void Ride(int partitionId, List<long> logIds)
    {
        if (!ridingEntries.TryGetValue(partitionId, out HashSet<long>? waiting))
        {
            waiting = [];
            ridingEntries[partitionId] = waiting;
        }

        foreach (long id in logIds)
            waiting.Add(id);
    }

    /// <summary>Completes every fsync whose simulated time has arrived, closing its window.</summary>
    private void AdvanceDurability(long now)
    {
        for (int index = inFlight.Count - 1; index >= 0; index--)
        {
            PendingFsync pending = inFlight[index];
            if (pending.DurableAtMilliseconds > now)
                continue;

            if (pending.LogIds.Contains(LastCheckpointKey) && !IsRiding(pending.PartitionId, LastCheckpointKey))
                priorLastCheckpoint.Remove(pending.PartitionId);

            if (priorEntries.TryGetValue(pending.PartitionId, out Dictionary<long, RaftLog?>? window))
            {
                foreach (long id in pending.LogIds)
                {
                    // An id still waiting for a later carrier is not made durable by this fsync.
                    if (!IsRiding(pending.PartitionId, id))
                        window.Remove(id);
                }
            }

            foreach (string key in pending.MetadataKeys)
            {
                if (!ridingMetadata.Contains(key))
                    priorMetadata.Remove(key);
            }

            inFlight.RemoveAt(index);
        }
    }

    /// <summary>True when a fault with the given scope covers any partition in the batch.</summary>
    private static bool InScope(List<(int, List<RaftLog>)> logs, HashSet<int>? scope)
    {
        if (scope is null)
            return true;

        foreach ((int partitionId, List<RaftLog> _) in logs)
        {
            if (scope.Contains(partitionId))
                return true;
        }

        return false;
    }

    private bool IsRiding(int partitionId, long logId) =>
        ridingEntries.TryGetValue(partitionId, out HashSet<long>? waiting) && waiting.Contains(logId);

    /// <summary>
    /// Forgets the window for every tracked id the store no longer holds. Deletion is durable here,
    /// so a crash must not bring a truncated or compacted entry back. The exception is
    /// <paramref name="deletedWithBoundary"/>, the ids a snapshot install deletes in the batch of its
    /// boundary.
    /// </summary>
    private void DropVanishedTracking(int partitionId, List<long>? deletedWithBoundary = null)
    {
        // The store lowers the last checkpoint in the same batch as the deletes, so a crash must not
        // bring back a higher one either.
        long lastCheckpoint = inner.GetLastCheckpoint(partitionId);
        if (priorLastCheckpoint.TryGetValue(partitionId, out long prior) && prior > lastCheckpoint)
            priorLastCheckpoint[partitionId] = lastCheckpoint;

        if (!priorEntries.TryGetValue(partitionId, out Dictionary<long, RaftLog?>? window) || window.Count == 0)
            return;

        List<long> gone = [];
        foreach (long id in window.Keys)
        {
            if (deletedWithBoundary is not null && deletedWithBoundary.Contains(id))
                continue;

            List<RaftLog> found = inner.ReadLogsRange(partitionId, id, 1);
            if (found.Count == 0 || found[0].Id != id)
                gone.Add(id);
        }

        foreach (long id in gone)
        {
            window.Remove(id);

            if (ridingEntries.TryGetValue(partitionId, out HashSet<long>? waiting))
                waiting.Remove(id);

            foreach (PendingFsync pending in inFlight)
            {
                if (pending.PartitionId == partitionId)
                    pending.LogIds.Remove(id);
            }
        }
    }

    private SimulatedWalCounters CountersLocked() => new()
    {
        Writes = writes,
        EntriesWritten = entriesWritten,
        SyncWrites = syncWrites,
        NonSyncWrites = nonSyncWrites,
        FailedWrites = failedWrites,
        Compactions = compactions,
        EntriesCompacted = entriesCompacted,
        Truncations = truncations,
        MetadataWrites = metadataWrites,
        Crashes = crashes,
        EntriesLostOnCrash = entriesLostOnCrash,
        MetadataKeysLostOnCrash = metadataKeysLostOnCrash,
        SyncWritesWaited = syncWritesWaited,
        SimulatedWaitMilliseconds = simulatedWaitMilliseconds,
        WritesFailedByCrash = writesFailedByCrash,
    };

    /// <summary>
    /// Copies every entry of a write before the inner store keeps it.
    ///
    /// <para><b>Why the store must own its rows.</b> <see cref="InMemoryWAL"/> keeps the objects it
    /// is given. The library changes some of those objects after the write: the leader's commit path
    /// sets <c>log.Type = Committed</c> in place on the entries it proposed. With shared objects that
    /// change reached the stored row without a write, so the row seemed committed on disk, and the
    /// version a crash restores was captured as <c>Committed</c> too. A crash could then never lose a
    /// committed marker written with sync off. A real disk holds bytes, and only a write changes
    /// them.</para>
    /// </summary>
    private static List<(int, List<RaftLog>)> StoreCopies(List<(int, List<RaftLog>)> logs)
    {
        List<(int, List<RaftLog>)> copies = new(logs.Count);

        foreach ((int partitionId, List<RaftLog> entries) in logs)
            copies.Add((partitionId, entries.Select(Copy).ToList()));

        return copies;
    }

    /// <summary>
    /// Copies every entry a read returns, for the same reason as <see cref="StoreCopies"/>: a caller
    /// that changes a row it read must not change the stored row. A real backend deserializes new
    /// objects on every read.
    /// </summary>
    private static List<RaftLog> ReadCopies(List<RaftLog> entries)
    {
        for (int index = 0; index < entries.Count; index++)
            entries[index] = Copy(entries[index]);

        return entries;
    }

    /// <summary>
    /// Copies an entry. The store hands out its own references, so a captured version must not be an
    /// alias of a row the library can still change.
    /// </summary>
    private static RaftLog Copy(RaftLog entry) => new()
    {
        Id = entry.Id,
        Type = entry.Type,
        Term = entry.Term,
        Time = entry.Time,
        LogType = entry.LogType,
        LogData = entry.LogData is null ? null : (byte[])entry.LogData.Clone(),
    };

    /// <summary>One scheduled fsync: what it makes durable, and when.</summary>
    private sealed record PendingFsync(
        long DurableAtMilliseconds,
        int PartitionId,
        List<long> LogIds,
        List<string> MetadataKeys);
}
