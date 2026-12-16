
using Kommander.Data;
using Kommander.Time;
using Kommander.WAL.Data;

namespace Kommander;

/// <summary>
/// Bridges <see cref="RaftWriteAhead"/> to <see cref="Scheduling.IRaftWalFacade"/>.
/// </summary>
internal sealed class RaftWalFacadeAdapter : Scheduling.IRaftWalFacade
{
    private readonly RaftWriteAhead wal;

    public RaftWalFacadeAdapter(RaftWriteAhead wal) => this.wal = wal;

    public ValueTask<IReadOnlyList<RaftLog>> LoadRestoreLogsAsync() => wal.LoadRestoreLogsAsync();

    public ValueTask CompleteRestoreAsync(IReadOnlyList<RaftLog> logs) => wal.CompleteRestoreAsync(logs);

    // Pass-throughs, not `async ... => await ...` re-wraps: the facade adds no logic, and an async
    // wrapper would box a second state machine per read on the hottest read paths.
    public ValueTask<long> GetMaxLogAsync() => new(wal.GetMaxLog());

    public ValueTask<long> GetCurrentTermAsync() => new(wal.GetCurrentTerm());

    public ValueTask<List<RaftLog>> GetRangeAsync(long startLogIndex, int maxEntries) =>
        wal.GetRangeAsync(startLogIndex, maxEntries);

    public ValueTask<List<RaftLog>> GetRangeAllTypesAsync(long startLogIndex, int maxEntries) =>
        wal.GetRangeAllTypesAsync(startLogIndex, maxEntries);

    public ValueTask<List<RaftLog>> GetRangeAllTypesAsync(long startLogIndex, int maxEntries, long maxBytes) =>
        wal.GetRangeAllTypesAsync(startLogIndex, maxEntries, maxBytes);

    public ValueTask<long> GetAnyTermAtAsync(long logIndex) =>
        wal.GetAnyTermAtAsync(logIndex);

    public ValueTask<long> GetLastCheckpointAsync() =>
        wal.GetLastCheckpointAsync();

    public long GetCommitIndex() => wal.GetCommitIndex();

    public bool HasPresenceGap() => wal.HasPresenceGap();

    public double GetOldestPendingWriteAgeMs() => wal.GetOldestPendingWriteAgeMs();

    public void AbsorbResolvedPrefix(long throughId) => wal.AbsorbResolvedPrefix(throughId);

    // Explicit forward — the interface declares a default no-op body, which silently swallowed
    // this call for as long as the adapter did not override it: the inherited drain's frontier
    // advance never reached RaftWriteAhead, masked by the old monotonic EnqueueCommit jump until
    // the gap-buffered frontier exposed it (CI run 33195170707).
    public void MarkInheritedCommitted(long id) => wal.MarkInheritedCommitted(id);

    public long GetPresentIndex() => wal.GetPresentIndex();

    public void SeedProposeAllocator(long nextId) => wal.SeedProposeAllocator(nextId);

    public long GetPresentTerm() => wal.GetPresentTerm();

    public ValueTask RegressFrontiersAfterFailedWriteAsync(
        long minLogIndex, long maxLogIndex, bool regressPresence, bool regressCommit, (long Id, long Term)[]? failedEntries = null) =>
        wal.RegressFrontiersAfterFailedWriteAsync(minLogIndex, maxLogIndex, regressPresence, regressCommit, failedEntries);

    // Explicit forwards — both members carry interface default bodies (a no-op and a fallback to
    // GetCommitIndex) that would silently apply here if the adapter did not override them.
    public void MarkDurablyWritten(long minLogIndex, long maxLogIndex, long[]? sparseLogIds) =>
        wal.MarkDurablyWritten(minLogIndex, maxLogIndex, sparseLogIds);

    // Explicit forward for the same reason: the interface default is a no-op.
    public void ReleasePublishHold(long operationId) => wal.ReleasePublishHold(operationId);

    public void MarkResolutionWritten(long resolvedMinLogIndex, long resolvedMaxLogIndex, bool synced) =>
        wal.MarkResolutionWritten(resolvedMinLogIndex, resolvedMaxLogIndex, synced);

    public void MarkResolutionWritten(long resolvedMinLogIndex, long resolvedMaxLogIndex, long[]? resolvedSparseLogIds, bool synced) =>
        wal.MarkResolutionWritten(resolvedMinLogIndex, resolvedMaxLogIndex, resolvedSparseLogIds, synced);

    public long GetDurableCommitIndex() => wal.GetDurableCommitIndex();

    public long GetReadableResolvedHighWater() => wal.GetReadableResolvedHighWater();

    public long GetDurableCommitFrontier() => wal.GetDurableCommitFrontier();

    public void SeedCommitFrontierFromSnapshot(long snapshotIndex, long snapshotTerm = 0, bool suffixTruncated = false) =>
        wal.SeedCommitFrontierFromSnapshot(snapshotIndex, snapshotTerm, suffixTruncated);

    public ValueTask<long> TruncateLogsAfterAsync(long afterLogId) =>
        wal.TruncateLogsAfterAsync(afterLogId);

    public ValueTask<(RaftOperationStatus Status, bool SuffixTruncated)> InstallSnapshotBoundaryAsync(
        long snapshotIndex, long lastIncludedTerm) =>
        wal.InstallSnapshotBoundaryAsync(snapshotIndex, lastIncludedTerm);

    public WALWriteOperation EnqueuePropose(long term, List<RaftLog> logs, HLCTimestamp timestamp, bool autoCommit) =>
        wal.EnqueuePropose(term, logs, timestamp, autoCommit);

    public WALWriteOperation EnqueueCommit(List<RaftLog> logs) => wal.EnqueueCommit(logs);

    public WALWriteOperation EnqueueRollback(List<RaftLog> logs) => wal.EnqueueRollback(logs);

    public WALWriteOperation? EnqueueProposeOrCommit(List<RaftLog>? logs, HLCTimestamp timestamp = default, string? endpoint = null, long term = -1) =>
        wal.EnqueueProposeOrCommit(logs, timestamp, endpoint, term);

    public void NotifyCommitted() => wal.NotifyCommitted();

    public void SetLiveReplicaRetentionFloor(long floor) => wal.SetLiveReplicaRetentionFloor(floor);

    public void SetLiveReplicaRetentionFloor(long floor, long budget) => wal.SetLiveReplicaRetentionFloor(floor, budget);

    public long GetLiveReplicaRetentionBudget() => wal.GetFreshLiveReplicaRetentionBudget();

    public ValueTask<bool> PersistHardStateAsync(long currentTerm, string? votedFor) =>
        ValueTask.FromResult(wal.PersistHardState(currentTerm, votedFor));

    public WALWriteOperation? TryEnqueueHardState(long currentTerm, string? votedFor) =>
        wal.EnqueueHardState(currentTerm, votedFor);

    public void NoteHlcFloorWriteFailed(long target) => wal.NoteHlcFloorWriteFailed(target);

    public RaftRestoreStorageVerdict GetRestoreStorageVerdict() => wal.GetRestoreStorageVerdict();

    public string? GetStorageFailStopReason() => wal.GetStorageFailStopReason();

    public ValueTask<bool> MarkLostSyncedWritesReconciledAsync() => ValueTask.FromResult(wal.MarkLostSyncedWritesReconciled());

    public ValueTask<(long CurrentTerm, string? VotedFor)?> LoadHardStateAsync() =>
        ValueTask.FromResult(wal.LoadHardState());
}
