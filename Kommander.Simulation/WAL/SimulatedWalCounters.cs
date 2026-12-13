namespace Kommander.Simulation.WAL;

/// <summary>
/// What a simulated write-ahead log did during a run.
///
/// <para>These numbers are the evidence a scenario asserts on. A crash test that only checks the
/// surviving entries cannot tell a store that lost nothing from a store that was never asked to
/// lose anything, so the counters record both what was written and what a crash took away.</para>
/// </summary>
public sealed record SimulatedWalCounters
{
    /// <summary>Successful calls to a write method. One call can carry many entries.</summary>
    public long Writes { get; init; }

    /// <summary>Entries accepted across every successful write.</summary>
    public long EntriesWritten { get; init; }

    /// <summary>Writes that asked for their own fsync.</summary>
    public long SyncWrites { get; init; }

    /// <summary>
    /// Writes that did not ask for an fsync. These ride the next sync write on the same partition,
    /// which is the window a crash can catch.
    /// </summary>
    public long NonSyncWrites { get; init; }

    /// <summary>Writes refused by an injected fault. Nothing was stored.</summary>
    public long FailedWrites { get; init; }

    /// <summary>Successful compaction calls.</summary>
    public long Compactions { get; init; }

    /// <summary>Entries removed by compaction.</summary>
    public long EntriesCompacted { get; init; }

    /// <summary>Successful truncation calls, of every kind.</summary>
    public long Truncations { get; init; }

    /// <summary>Metadata writes, which include the per-partition Raft hard state.</summary>
    public long MetadataWrites { get; init; }

    /// <summary>Simulated crashes.</summary>
    public long Crashes { get; init; }

    /// <summary>
    /// Entries a crash reverted or removed, summed over every crash. An entry that a crash rolled
    /// back to an earlier durable version counts once, the same as one that vanished.
    /// </summary>
    public long EntriesLostOnCrash { get; init; }

    /// <summary>Metadata keys a crash reverted or removed, summed over every crash.</summary>
    public long MetadataKeysLostOnCrash { get; init; }

    /// <summary>
    /// Sync writes that waited their latency on the simulated clock and then applied. Only
    /// <see cref="SimulatedWriteLatencyMode.Blocking"/> mode waits, so this is zero in the default
    /// mode. A blocking run that reports zero here never had a slow disk.
    /// </summary>
    public long SyncWritesWaited { get; init; }

    /// <summary>
    /// Simulated milliseconds the counted sync writes waited, summed. Each wait ends when the harness
    /// moves the clock past its deadline, so a wait can run longer than the latency, never shorter.
    /// </summary>
    public long SimulatedWaitMilliseconds { get; init; }

    /// <summary>
    /// Mutations that a crash failed with <c>Errored</c>: each one that waited in the disk queue
    /// when the crash or its power cut came, and each one that arrived between the power cut and the
    /// crash. None of them stored anything.
    /// </summary>
    public long WritesFailedByCrash { get; init; }
}
