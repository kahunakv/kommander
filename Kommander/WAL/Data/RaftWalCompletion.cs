using Kommander.Data;

namespace Kommander.WAL.Data;

/// <summary>
/// Carries the fencing metadata for a finished WAL write operation.
/// Produced by <see cref="Kommander.WAL.IO.IRaftWalScheduler"/> and delivered back to the
/// owning partition executor via the <see cref="WALWriteOperation.OnComplete"/> callback.
///
/// <para>All data required to drive state-machine transitions after a WAL write is
/// stored either here (immutable, set at write time) or in the matching
/// <see cref="Kommander.Scheduling.RaftPendingWalOperation"/> entry registered before
/// the operation was enqueued.  The completion carries no reference to the original
/// <see cref="WALWriteOperation"/>.</para>
/// </summary>
public sealed record RaftWalCompletion(
    /// <summary>Partition that owns this WAL operation.</summary>
    int PartitionId,

    /// <summary>Monotonically increasing sequence number assigned by <see cref="RaftWriteAhead"/>.</summary>
    long OperationId,

    /// <summary>Raft term at the time the operation was submitted.  -1 means "not set".</summary>
    long Term,

    /// <summary>Lowest Raft log index covered by this write (inclusive). -1 when not applicable.</summary>
    long MinLogIndex,

    /// <summary>
    /// Highest Raft log index covered by this write (inclusive). -1 when not applicable.
    /// For commit/rollback operations this carries the last committed/rolled-back log index.
    /// </summary>
    long MaxLogIndex,

    /// <summary>The kind of WAL work that was performed.</summary>
    WALWriteOperationType OperationType,

    /// <summary>Whether the WAL write succeeded or failed.</summary>
    RaftOperationStatus Status,

    /// <summary>
    /// Highest log id this write actually carried, or -1 when it carried none. Distinct from
    /// <see cref="MaxLogIndex"/>, whose meaning depends on the operation type: the propose path
    /// stores the allocator's NEXT id there and the commit path the last newly committed id. The
    /// durable presence frontier needs the ids that reached the disk, so it reads this field and
    /// <see cref="SparseLogIds"/>, never <see cref="MaxLogIndex"/>.
    /// </summary>
    long WrittenMaxLogIndex = -1,

    /// <summary>
    /// The distinct ascending ids this write carried, when they do NOT fill
    /// [<see cref="MinLogIndex"/>, <see cref="WrittenMaxLogIndex"/>] contiguously; null when they
    /// do, which is the common case and allocates nothing. A batch with a hole in its own span is
    /// rare (a resolution batch that skips an id resolved earlier) but real, and a durability
    /// frontier that certified the skipped id from the span alone would certify an entry whose own
    /// write may have failed.
    /// </summary>
    long[]? SparseLogIds = null,

    long MetadataValue = -1,

    /// <summary>
    /// Whether the batch that carried this write was written with its own fsync. False only for a
    /// batch of commit markers on the single-fsync fast path, which is durable only once a later
    /// synced write on the same partition completes. True by default, which is what every write was
    /// before the fast path existed.
    /// </summary>
    bool Synced = true,

    /// <summary>
    /// Highest id this write carried as a resolved row (committed or rolled back, checkpoint or
    /// not), or -1 when it carried none. The durable resolution frontier reads it together with
    /// <see cref="Synced"/>: a resolution is on disk only when a synced write carried it or came
    /// after it.
    /// </summary>
    long ResolvedMaxLogIndex = -1,

    /// <summary>
    /// Lowest id this write carried as a resolved row, or -1 when it carried none. A sync-off
    /// batch is not always the next step up the log: a commit marker for a hole the leader filled
    /// late lands BELOW resolutions an earlier synced write already carried. The durable resolution
    /// frontier must drop to this id until the next synced write on the partition, or it reports
    /// the marker as on disk while a crash still returns the row to <c>Proposed</c> (GA nightly
    /// run 36551556947, seed 7923056534695766174: "reported 7 ... after the crash 6:Proposed").
    /// </summary>
    long ResolvedMinLogIndex = -1,

    /// <summary>
    /// The distinct ascending resolved ids this write carried, when they do NOT fill
    /// [<see cref="ResolvedMinLogIndex"/>, <see cref="ResolvedMaxLogIndex"/>]; null when they do,
    /// which is the common case and allocates nothing. The written resolution frontier advances
    /// over exactly these ids: a batch that mixes Proposed and Committed rows, or a marker batch
    /// that skips an id, must not certify the skipped id's resolution from the span alone (the same
    /// rule <see cref="SparseLogIds"/> enforces for presence).
    /// </summary>
    long[]? ResolvedSparseLogIds = null
)
{
    /// <summary>
    /// The entries a FAILED write carried, as (id, term) in ascending id order; null for a write that
    /// succeeded. The failed-write repair compares them with the disk: a write that only rewrote an
    /// entry an earlier write had stored (a commit marker over its own row) lost nothing when it
    /// failed, while a first write or the replacement of another term's row did.
    /// </summary>
    public (long Id, long Term)[]? FailedEntries { get; init; }

    /// <summary>
    /// Stopwatch stamp of the moment the scheduler saw the batch durable, or 0 when the round
    /// stages (<see cref="Kommander.Diagnostics.RoundStageInstrumentation"/>) are off. The executor
    /// subtracts it to time the completion's trip back to the partition. Diagnostic only; no
    /// fencing or ordering decision reads it.
    /// </summary>
    public long DurableStageTicks { get; init; }
}
