using System.Collections.Concurrent;
using Kommander.Communication.Memory;
using Kommander.Data;
using Kommander.Discovery;
using Kommander.Time;
using Kommander.WAL;
using Kommander.WAL.Data;
using Kommander.WAL.IO;
using Microsoft.Extensions.Logging.Abstractions;

namespace Kommander.Tests.WAL;

/// <summary>
/// Regression tests for the published commit index (<see cref="RaftWriteAhead.GetDurableCommitIndex"/>).
///
/// <para>The nightly random search (GA run 34577216505, seed 5040446807928117419, every night from
/// 2026-09-06) caught a follower with a starved disk reporting commit index 1 and then 0: the
/// enqueue path had advanced the protocol frontier over an entry the disk then refused, and the
/// failed-write repair lowered it again. Both moves are right for the replication protocol — the
/// leader must see the low value to re-ship — and wrong for an observer, to whom "committed
/// through 1, then through 0" is an acknowledged entry un-committed. The published index must cover
/// an id only once it is both resolved and durably held, and it must never move backwards in one
/// process lifetime.</para>
/// </summary>
public sealed class TestDurableCommitFrontier
{
    /// <summary>
    /// The core case: a resolved entry the disk never took is never published,
    /// and the failed-write repair that lowers the protocol frontier leaves the published one alone.
    /// </summary>
    [Fact]
    public async Task EntryTheDiskRefused_IsNeverPublished_AndTheRepairDoesNotRegressIt()
    {
        RaftWriteAhead writeAhead = CreateWriteAhead(out RaftManager manager, out RaftPartition partition);

        try
        {
            // Entry 1 accepted: the protocol frontier certifies it at enqueue time, the published
            // one waits for the durable completion.
            RaftWalCompletion first = await Append(writeAhead, Committed(1));
            Assert.Equal(1, writeAhead.GetCommitIndex());
            Assert.Equal(0, writeAhead.GetDurableCommitIndex());

            Durable(writeAhead, first);
            Assert.Equal(1, writeAhead.GetDurableCommitIndex());

            // Entry 2 accepted, then its write fails: the protocol frontier goes 2 -> 1, the
            // published index never reached 2 and stays at 1.
            RaftWalCompletion refused = await Append(writeAhead, Committed(2));
            Assert.Equal(2, writeAhead.GetCommitIndex());
            Assert.Equal(1, writeAhead.GetDurableCommitIndex());

            await FailedAsync(writeAhead, refused);
            Assert.Equal(1, writeAhead.GetCommitIndex());
            Assert.Equal(1, writeAhead.GetDurableCommitIndex());

            // The leader re-ships entry 2 and this time it lands.
            RaftWalCompletion retry = await Append(writeAhead, Committed(2));
            Durable(writeAhead, retry);
            Assert.Equal(2, writeAhead.GetCommitIndex());
            Assert.Equal(2, writeAhead.GetDurableCommitIndex());
        }
        finally
        {
            partition.Dispose();
            manager.Dispose();
        }
    }

    /// <summary>
    /// The repair is deliberately conservative — it clamps the protocol frontier to the LOWEST id
    /// of the failed range, below entries that are durable. A failed commit-marker write over
    /// present rows therefore lowers the protocol frontier under ids the node holds and knows
    /// committed. The published index keeps them: the knowledge came from the leader, the rows are
    /// on disk, and the missing marker only means the leader re-ships it.
    /// </summary>
    [Fact]
    public async Task FailedMarkerBelowDurableEntries_LowersTheProtocolFrontierOnly()
    {
        RaftWriteAhead writeAhead = CreateWriteAhead(out RaftManager manager, out RaftPartition partition);

        try
        {
            RaftWalCompletion batch = await Append(writeAhead, Committed(1), Committed(2), Committed(3));
            Durable(writeAhead, batch);
            Assert.Equal(3, writeAhead.GetDurableCommitIndex());

            await writeAhead.RegressFrontiersAfterFailedWriteAsync(2, 3, regressPresence: false, regressCommit: true);

            Assert.Equal(1, writeAhead.GetCommitIndex());
            Assert.Equal(3, writeAhead.GetDurableCommitIndex());
        }
        finally
        {
            partition.Dispose();
            manager.Dispose();
        }
    }

    /// <summary>
    /// A batch with a hole in its own span certifies only the ids it carried: the skipped id's own
    /// write may be the one that failed, and the published index must stop below it until that id
    /// lands on its own.
    /// </summary>
    [Fact]
    public async Task SparseBatch_DoesNotCertifyTheIdItSkipped()
    {
        RaftWriteAhead writeAhead = CreateWriteAhead(out RaftManager manager, out RaftPartition partition);

        try
        {
            RaftWalCompletion batch = await Append(writeAhead, Committed(1), Committed(2), Committed(3));
            Assert.Equal(3, writeAhead.GetCommitIndex());

            // The batch's completion as if it had carried 1 and 3 only, then its hold released.
            writeAhead.MarkDurablyWritten(1, 3, sparseLogIds: [1, 3]);
            writeAhead.ReleasePublishHold(batch.OperationId);
            Assert.Equal(1, writeAhead.GetDurablePresentIndex());
            Assert.Equal(1, writeAhead.GetDurableCommitIndex());

            writeAhead.MarkDurablyWritten(2, 2, sparseLogIds: null);
            Assert.Equal(3, writeAhead.GetDurablePresentIndex());
            Assert.Equal(3, writeAhead.GetDurableCommitIndex());
        }
        finally
        {
            partition.Dispose();
            manager.Dispose();
        }
    }

    /// <summary>
    /// The shape of Kahuna simulation seed 906 (slow log in Blocking mode), at the frontier level.
    /// A follower holds a deposed leader's Proposed rows at 9 and 10, term 1. The new leader's rows
    /// for 9 to 11, term 3, arrive typed Committed. The enqueue moves the protocol frontier over them
    /// at once, and the durable frontier already counts 9 and 10 by id, so before the publish hold
    /// the published index covered 10 while the disk still held term 1 there and the replacement
    /// waited in the WAL queue.
    ///
    /// <para>The completion is routed by hand, so the window between "queued" and "landed" is
    /// observable here. It must publish nothing above 8 until the replacement's own completion is
    /// routed, and the durable advance alone must not be enough: the router releases the hold after
    /// it. Also covered: a re-shipped resolved row (8) takes no hold, and a second queued append
    /// keeps its own hold when the first one is released.</para>
    /// </summary>
    [Fact]
    public async Task ReplacementOfADivergentRow_IsNotPublished_UntilItsWriteCompletes()
    {
        RaftWriteAhead writeAhead = CreateWriteAhead(out RaftManager manager, out RaftPartition partition);

        try
        {
            Written(writeAhead, await Append(writeAhead, Enumerable.Range(1, 8).Select(id => Committed(id, term: 1)).ToArray()));
            Written(writeAhead, await Append(writeAhead, Proposed(9, term: 1), Proposed(10, term: 1)));

            Assert.Equal(8, writeAhead.GetDurableCommitIndex());
            Assert.Equal(10, writeAhead.GetDurablePresentIndex());
            Assert.Equal(-1, writeAhead.GetPublishHoldFloor());

            // The replacement, with an overlapping re-ship of the resolved row 8.
            RaftWalCompletion replacement = await Append(
                writeAhead,
                Committed(8, term: 1), Committed(9, term: 3), Committed(10, term: 3), Committed(11, term: 3));

            Assert.Equal(11, writeAhead.GetCommitIndex());
            Assert.Equal(10, writeAhead.GetDurablePresentIndex());
            Assert.Equal(9, writeAhead.GetPublishHoldFloor());
            Assert.Equal(8, writeAhead.GetDurableCommitIndex());

            // A second append queued behind it holds from its own lowest unresolved id.
            RaftWalCompletion next = await Append(writeAhead, Committed(12, term: 3));
            Assert.Equal(9, writeAhead.GetPublishHoldFloor());

            // The replacement lands. The durable advance alone does not publish it.
            writeAhead.MarkDurablyWritten(replacement.MinLogIndex, replacement.WrittenMaxLogIndex, replacement.SparseLogIds);
            Assert.Equal(11, writeAhead.GetDurablePresentIndex());
            Assert.Equal(8, writeAhead.GetDurableCommitIndex());

            writeAhead.ReleasePublishHold(replacement.OperationId);
            Assert.Equal(12, writeAhead.GetPublishHoldFloor());
            Assert.Equal(11, writeAhead.GetDurableCommitIndex());

            Written(writeAhead, next);
            Assert.Equal(-1, writeAhead.GetPublishHoldFloor());
            Assert.Equal(12, writeAhead.GetDurableCommitIndex());
        }
        finally
        {
            partition.Dispose();
            manager.Dispose();
        }
    }

    /// <summary>
    /// A replacement write that fails leaves the divergent row on disk. The router runs the
    /// failed-write repair before it releases the hold, so the refresh at the release sees the
    /// lowered protocol frontier and cannot cover the old row. The leader's re-ship then publishes
    /// the ids only once its own write lands.
    /// </summary>
    [Fact]
    public async Task FailedReplacement_KeepsTheDivergentRowUnpublished_UntilTheReshipLands()
    {
        RaftWriteAhead writeAhead = CreateWriteAhead(out RaftManager manager, out RaftPartition partition);

        try
        {
            Written(writeAhead, await Append(writeAhead, Committed(1, term: 1), Committed(2, term: 1)));
            Written(writeAhead, await Append(writeAhead, Proposed(3, term: 1), Proposed(4, term: 1)));
            Assert.Equal(2, writeAhead.GetDurableCommitIndex());

            RaftWalCompletion refused = await Append(writeAhead, Committed(3, term: 2), Committed(4, term: 2));
            Assert.Equal(4, writeAhead.GetCommitIndex());
            Assert.Equal(2, writeAhead.GetDurableCommitIndex());

            await FailedAsync(writeAhead, refused);
            Assert.Equal(2, writeAhead.GetCommitIndex());
            Assert.Equal(-1, writeAhead.GetPublishHoldFloor());
            Assert.Equal(2, writeAhead.GetDurableCommitIndex());

            RaftWalCompletion reship = await Append(writeAhead, Committed(3, term: 2), Committed(4, term: 2));
            Assert.Equal(4, writeAhead.GetCommitIndex());
            Assert.Equal(2, writeAhead.GetDurableCommitIndex());

            Written(writeAhead, reship);
            Assert.Equal(4, writeAhead.GetDurableCommitIndex());
        }
        finally
        {
            partition.Dispose();
            manager.Dispose();
        }
    }

    /// <summary>
    /// Durability alone publishes nothing: a durable entry the node does not yet know resolved
    /// (a Proposed row) stays below the published index until its resolution arrives.
    /// </summary>
    [Fact]
    public async Task DurableButUnresolvedEntry_IsNotPublished()
    {
        RaftWriteAhead writeAhead = CreateWriteAhead(out RaftManager manager, out RaftPartition partition);

        try
        {
            RaftWalCompletion first = await Append(writeAhead, Committed(1));
            Durable(writeAhead, first);

            RaftWalCompletion proposed = await Append(writeAhead, Proposed(2));
            Durable(writeAhead, proposed);

            Assert.Equal(2, writeAhead.GetDurablePresentIndex());
            Assert.Equal(1, writeAhead.GetCommitIndex());
            Assert.Equal(1, writeAhead.GetDurableCommitIndex());

            RaftWalCompletion marker = await Append(writeAhead, Committed(2));
            Durable(writeAhead, marker);

            Assert.Equal(2, writeAhead.GetDurableCommitIndex());
        }
        finally
        {
            partition.Dispose();
            manager.Dispose();
        }
    }

    /// <summary>
    /// A restore re-derives both frontiers from the disk, so a node that restarts publishes what it
    /// holds without waiting for a live write to certify it.
    /// </summary>
    [Fact]
    public async Task Restore_SeedsThePublishedIndexFromTheDisk()
    {
        RaftWriteAhead writeAhead = CreateWriteAhead(out RaftManager manager, out RaftPartition partition);

        try
        {
            await Append(writeAhead, Committed(1), Committed(2), Committed(3));
            Assert.Equal(0, writeAhead.GetDurableCommitIndex());

            await writeAhead.CompleteRestoreAsync(await writeAhead.LoadRestoreLogsAsync());

            Assert.Equal(3, writeAhead.GetCommitIndex());
            Assert.Equal(3, writeAhead.GetDurablePresentIndex());
            Assert.Equal(3, writeAhead.GetDurableCommitIndex());
        }
        finally
        {
            partition.Dispose();
            manager.Dispose();
        }
    }

    /// <summary>
    /// A truncation lowers the durable presence frontier with the disk, and a later re-append of
    /// the same ids has to land again before it is published. The published index itself is not
    /// lowered: a truncation removes an uncommitted suffix only.
    /// </summary>
    [Fact]
    public async Task Truncation_LowersDurablePresence_NotThePublishedIndex()
    {
        RaftWriteAhead writeAhead = CreateWriteAhead(out RaftManager manager, out RaftPartition partition);

        try
        {
            RaftWalCompletion committed = await Append(writeAhead, Committed(1), Committed(2));
            Durable(writeAhead, committed);
            RaftWalCompletion proposed = await Append(writeAhead, Proposed(3), Proposed(4));
            Durable(writeAhead, proposed);

            Assert.Equal(4, writeAhead.GetDurablePresentIndex());
            Assert.Equal(2, writeAhead.GetDurableCommitIndex());

            await writeAhead.TruncateLogsAfterAsync(2);

            Assert.Equal(2, writeAhead.GetDurablePresentIndex());
            Assert.Equal(2, writeAhead.GetDurableCommitIndex());
        }
        finally
        {
            partition.Dispose();
            manager.Dispose();
        }
    }

    /// <summary>
    /// The scheduler reports what a write carried, not the operation's index field: the propose
    /// path stores the allocator's next id there, and a sparse batch must be named id by id.
    /// </summary>
    [Fact]
    public async Task Completion_CarriesTheWrittenIds()
    {
        RaftWriteAhead writeAhead = CreateWriteAhead(out RaftManager manager, out RaftPartition partition);

        try
        {
            RaftWalCompletion contiguous = await Append(writeAhead, Committed(1), Committed(2), Committed(3));
            Assert.Equal(1, contiguous.MinLogIndex);
            Assert.Equal(3, contiguous.WrittenMaxLogIndex);
            Assert.Null(contiguous.SparseLogIds);

            RaftWalCompletion sparse = await Append(writeAhead, Committed(5), Committed(7));
            Assert.Equal(5, sparse.MinLogIndex);
            Assert.Equal(7, sparse.WrittenMaxLogIndex);
            Assert.NotNull(sparse.SparseLogIds);
            Assert.Equal([5L, 7L], sparse.SparseLogIds);

            // Unordered but complete: the span is exact, so no id list is needed.
            RaftWalCompletion unordered = await Append(writeAhead, Committed(9), Committed(8));
            Assert.Equal(8, unordered.MinLogIndex);
            Assert.Equal(9, unordered.WrittenMaxLogIndex);
            Assert.Null(unordered.SparseLogIds);

            // A leader propose: MaxLogIndex is the allocator's NEXT id, WrittenMaxLogIndex the last written one.
            WALWriteOperation propose = writeAhead.EnqueuePropose(1, [Proposed(0), Proposed(0)], HLCTimestamp.Zero, autoCommit: false);
            RaftWalCompletion proposeCompletion = await CompletionOf(propose);
            Assert.Equal(RaftOperationStatus.Success, proposeCompletion.Status);
            Assert.Equal(proposeCompletion.WrittenMaxLogIndex + 1, proposeCompletion.MaxLogIndex);
            Assert.Equal(proposeCompletion.MinLogIndex + 1, proposeCompletion.WrittenMaxLogIndex);
            Assert.Null(proposeCompletion.SparseLogIds);
        }
        finally
        {
            partition.Dispose();
            manager.Dispose();
        }
    }

    /// <summary>
    /// <see cref="RaftWriteAhead.GetReadableResolvedHighWater"/> bounds what an apply drain can
    /// deliver: it rises with resolved rows as their writes complete, never with Proposed rows, and it
    /// may sit above a hole (it is a bound, not a frontier). A drain whose next id is above it skips
    /// the WAL read it would have wasted.
    /// </summary>
    [Fact]
    public async Task ReadableResolvedHighWater_RisesWithWrittenResolutionsOnly()
    {
        RaftWriteAhead writeAhead = CreateWriteAhead(out RaftManager manager, out RaftPartition partition);

        try
        {
            Assert.Equal(0, writeAhead.GetReadableResolvedHighWater());

            Written(writeAhead, await Append(writeAhead, Proposed(1), Proposed(2), Proposed(3)));
            Assert.Equal(0, writeAhead.GetReadableResolvedHighWater());

            // Accepted into the queue is not enough: the bound moves when the router records the write.
            RaftWalCompletion commitOne = await Append(writeAhead, Committed(1));
            Assert.Equal(0, writeAhead.GetReadableResolvedHighWater());
            Written(writeAhead, commitOne);
            Assert.Equal(1, writeAhead.GetReadableResolvedHighWater());

            // A resolution written out of order, above the unresolved id 2.
            Written(writeAhead, await Append(writeAhead, Committed(3)));
            Assert.Equal(3, writeAhead.GetReadableResolvedHighWater());
        }
        finally
        {
            partition.Dispose();
            manager.Dispose();
        }
    }

    /// <summary>
    /// Rows written before a restart are not reported through the completion router, so the bound
    /// must cover everything the restore read. Otherwise a committed row restored above a hole would
    /// stay undelivered once the hole fills: the rows written to fill it are lower than it.
    /// </summary>
    [Fact]
    public async Task Restore_CoversResolvedRowsAboveAHole()
    {
        RaftWriteAhead writeAhead = CreateWriteAhead(out RaftManager manager, out RaftPartition partition);

        try
        {
            await Append(writeAhead, Committed(1), Committed(3));

            await writeAhead.CompleteRestoreAsync(await writeAhead.LoadRestoreLogsAsync());

            Assert.Equal(1, writeAhead.GetCommitIndex());
            Assert.True(writeAhead.GetReadableResolvedHighWater() >= 3,
                $"high water {writeAhead.GetReadableResolvedHighWater()} is below the restored committed row 3");
        }
        finally
        {
            partition.Dispose();
            manager.Dispose();
        }
    }

    /// <summary>
    /// The out-of-order marker case end to end through the scheduler (GA nightly run 36551556947,
    /// seed 7923056534695766174): the marker for a held row lands sync-off BELOW resolutions a
    /// synced write already carried, and the reported frontier must exclude it until the next synced
    /// write on the partition.
    ///
    /// <para>The completion must carry the batch's lowest resolved id, not only its highest — the
    /// frontier cannot tell a marker under the high-water from one above it otherwise — and the
    /// scheduler's single-fsync fast path must still write the marker sync-off, or the case is not
    /// reached at all. Both are asserted here, so a change to either side fails this test rather
    /// than silently passing the mechanism test beside it.</para>
    /// </summary>
    [Fact]
    public async Task MarkerBelowTheSyncedHighWater_IsNotReportedDurable_UntilTheNextSyncedWrite()
    {
        RaftWriteAhead writeAhead = CreateWriteAhead(out RaftManager manager, out RaftPartition partition);

        try
        {
            // Entries 1..5 committed and synced; 6 and 7 held as Proposed.
            Written(writeAhead, await Append(writeAhead, Committed(1), Committed(2), Committed(3), Committed(4), Committed(5)));
            Written(writeAhead, await Append(writeAhead, Proposed(6), Proposed(7)));
            Assert.Equal(5, writeAhead.GetDurableCommitFrontier());

            // The marker for 7 first: a held row, so the fast path writes it sync-off.
            RaftWalCompletion seven = await Append(writeAhead, Committed(7));
            Assert.False(seven.Synced, "a marker over a held row must ride sync-off for this case to exist");
            Assert.Equal(7, seven.ResolvedMinLogIndex);
            Assert.Equal(7, seven.ResolvedMaxLogIndex);
            Written(writeAhead, seven);

            // A synced propose above it carries 7's marker to disk.
            RaftWalCompletion eight = await Append(writeAhead, Proposed(8));
            Assert.True(eight.Synced);
            Assert.Equal(-1, eight.ResolvedMinLogIndex);
            Written(writeAhead, eight);
            Assert.Equal(7, writeAhead.GetDurableResolvedIndex());
            Assert.Equal(5, writeAhead.GetDurableCommitFrontier());

            // The marker for 6 last, sync-off and below the high-water. Memory resolves 1..7 now;
            // the disk does not hold 6's marker, so the frontier stays at 5.
            RaftWalCompletion six = await Append(writeAhead, Committed(6));
            Assert.False(six.Synced);
            Assert.Equal(6, six.ResolvedMinLogIndex);
            Written(writeAhead, six);
            Assert.Equal(7, writeAhead.GetCommitIndex());
            Assert.Equal(5, writeAhead.GetDurableCommitFrontier());

            // The next synced write on the partition carries the marker for 6, and the frontier
            // reaches 7: 8 is still Proposed.
            Written(writeAhead, await Append(writeAhead, Proposed(9)));
            Assert.Equal(7, writeAhead.GetDurableCommitFrontier());
        }
        finally
        {
            partition.Dispose();
            manager.Dispose();
        }
    }

    /// <summary>
    /// FINDING 9 end to end through the scheduler: a synced resolution of a higher id completes
    /// while the marker for a lower held id is enqueued but its completion is not yet routed. The
    /// commit frontier already covers both ids, and the synced high-water already covers both; only
    /// the written resolution frontier knows the lower marker has not been written. A crash in this
    /// window restores the lower id as <c>Proposed</c>, so the reported frontier must stay below it.
    ///
    /// <para>Asserts the two scheduler facts the case needs, so a change to either side fails here:
    /// the never-held Committed row is written with an fsync (RequiresSync), and the marker over a
    /// held row rides sync-off.</para>
    /// </summary>
    [Fact]
    public async Task QueuedMarkerBelowASyncedResolution_IsNotReportedDurable_UntilItIsWrittenAndCarried()
    {
        RaftWriteAhead writeAhead = CreateWriteAhead(out RaftManager manager, out RaftPartition partition);

        try
        {
            // 1 held as Proposed on disk.
            Written(writeAhead, await Append(writeAhead, Proposed(1)));
            Assert.Equal(0, writeAhead.GetDurableCommitFrontier());

            // The row for 2 arrives typed Committed before the marker for 1: a first write, synced.
            RaftWalCompletion two = await Append(writeAhead, Committed(2));
            Assert.True(two.Synced, "a Committed row this node never held must be fsynced");

            // The marker for 1: a held row, so it rides sync-off. Its completion is not routed yet.
            RaftWalCompletion one = await Append(writeAhead, Committed(1));
            Assert.False(one.Synced, "a marker over a held row must ride sync-off for this case to exist");
            Assert.Equal(2, writeAhead.GetCommitIndex());

            // The synced write for 2 is routed first. Before the fix this reported 2.
            Written(writeAhead, two);
            Assert.Equal(2, writeAhead.GetDurableResolvedIndex());
            Assert.Equal(0, writeAhead.GetWrittenResolvedIndex());
            Assert.Equal(0, writeAhead.GetDurableCommitFrontier());

            // The marker for 1 is routed: written, but sync-off, so still not on disk.
            Written(writeAhead, one);
            Assert.Equal(2, writeAhead.GetWrittenResolvedIndex());
            Assert.Equal(0, writeAhead.GetDurableCommitFrontier());

            // A synced write carries it.
            Written(writeAhead, await Append(writeAhead, Proposed(3)));
            Assert.Equal(2, writeAhead.GetDurableCommitFrontier());
        }
        finally
        {
            partition.Dispose();
            manager.Dispose();
        }
    }

    /// <summary>
    /// A batch whose resolved rows do not fill their own span carries the exact resolved ids, and
    /// the written resolution frontier advances over exactly those: a follower batch that mixes a
    /// Proposed row between two Committed rows must not certify the Proposed row's resolution.
    /// </summary>
    [Fact]
    public async Task MixedBatch_CarriesTheExactResolvedIds_AndDoesNotCertifyTheSkippedOne()
    {
        RaftWriteAhead writeAhead = CreateWriteAhead(out RaftManager manager, out RaftPartition partition);

        try
        {
            Written(writeAhead, await Append(writeAhead, Committed(1), Committed(2)));
            Assert.Equal(2, writeAhead.GetWrittenResolvedIndex());

            RaftWalCompletion mixed = await Append(writeAhead, Committed(3), Proposed(4), Committed(5));
            Assert.Equal(3, mixed.ResolvedMinLogIndex);
            Assert.Equal(5, mixed.ResolvedMaxLogIndex);
            Assert.NotNull(mixed.ResolvedSparseLogIds);
            Assert.Equal([3L, 5L], mixed.ResolvedSparseLogIds);

            Written(writeAhead, mixed);
            Assert.Equal(3, writeAhead.GetWrittenResolvedIndex());

            // A contiguous marker batch carries no id list and allocates nothing.
            RaftWalCompletion four = await Append(writeAhead, Committed(4));
            Assert.Null(four.ResolvedSparseLogIds);
            Written(writeAhead, four);
            Assert.Equal(5, writeAhead.GetWrittenResolvedIndex());
        }
        finally
        {
            partition.Dispose();
            manager.Dispose();
        }
    }

    // ── Helpers ────────────────────────────────────────────────────────────

    private readonly ConcurrentDictionary<long, TaskCompletionSource<RaftWalCompletion>> completions = new();

    private void OnWalComplete(RaftWalCompletion completion) =>
        completions.GetOrAdd(
                completion.OperationId,
                static _ => new TaskCompletionSource<RaftWalCompletion>(TaskCreationOptions.RunContinuationsAsynchronously))
            .TrySetResult(completion);

    private Task<RaftWalCompletion> CompletionOf(WALWriteOperation operation) =>
        completions.GetOrAdd(
                operation.OperationId,
                static _ => new TaskCompletionSource<RaftWalCompletion>(TaskCreationOptions.RunContinuationsAsynchronously))
            .Task.WaitAsync(TimeSpan.FromSeconds(30));

    /// <summary>
    /// Enqueues the batch and waits for its WAL completion, returning it. The completion is NOT
    /// applied to the durable frontier here: in production that is the completion router's job,
    /// and a test that wants the published index to move calls <see cref="Durable"/> explicitly, so
    /// the window between "accepted" and "durable" is observable.
    /// </summary>
    private async Task<RaftWalCompletion> Append(RaftWriteAhead writeAhead, params RaftLog[] logs)
    {
        WALWriteOperation? operation = writeAhead.EnqueueProposeOrCommit(logs.ToList());

        Assert.NotNull(operation);

        RaftWalCompletion completion = await CompletionOf(operation);

        Assert.Equal(RaftOperationStatus.Success, completion.Status);

        return completion;
    }

    /// <summary>
    /// What the completion router does for a successful completion to the published index: the
    /// durable advance, then the release of the operation's publish hold.
    /// </summary>
    private static void Durable(RaftWriteAhead writeAhead, RaftWalCompletion completion)
    {
        writeAhead.MarkDurablyWritten(completion.MinLogIndex, completion.WrittenMaxLogIndex, completion.SparseLogIds);
        writeAhead.ReleasePublishHold(completion.OperationId);
    }

    /// <summary>
    /// Everything the completion router records for a successful completion: presence, resolution,
    /// and the release of the publish hold, in the router's order.
    /// </summary>
    private static void Written(RaftWriteAhead writeAhead, RaftWalCompletion completion)
    {
        writeAhead.MarkDurablyWritten(completion.MinLogIndex, completion.WrittenMaxLogIndex, completion.SparseLogIds);
        writeAhead.MarkResolutionWritten(
            completion.ResolvedMinLogIndex, completion.ResolvedMaxLogIndex,
            completion.ResolvedSparseLogIds, completion.Synced);
        writeAhead.ReleasePublishHold(completion.OperationId);
    }

    /// <summary>
    /// What the completion router does for a follower append that FAILED, in the router's order:
    /// the failed-write repair first, then the release of the publish hold. The completion itself
    /// reported success (the in-memory store took the write); the test decides it failed.
    /// </summary>
    private static async Task FailedAsync(RaftWriteAhead writeAhead, RaftWalCompletion completion)
    {
        await writeAhead.RegressFrontiersAfterFailedWriteAsync(
            completion.MinLogIndex, completion.MaxLogIndex, regressPresence: true, regressCommit: true);
        writeAhead.ReleasePublishHold(completion.OperationId);
    }

    private static RaftLog Committed(long id, long term = 1) => new()
    {
        Id = id,
        Term = term,
        Type = RaftLogType.Committed,
        LogType = "durable-frontier-test",
        LogData = [1, 2, 3],
    };

    private static RaftLog Proposed(long id, long term = 1) => new()
    {
        Id = id,
        Term = term,
        Type = RaftLogType.Proposed,
        LogType = "durable-frontier-test",
        LogData = [1, 2, 3],
    };

    private RaftWriteAhead CreateWriteAhead(out RaftManager manager, out RaftPartition partition)
    {
        const int partitionId = 1;

        RaftConfiguration config = new()
        {
            Host = "localhost",
            Port = 9000,
            InitialPartitions = 0,
        };

        InMemoryWAL wal = new(NullLogger<IRaft>.Instance);

        manager = new(
            config,
            new StaticDiscovery([]),
            wal,
            new InMemoryCommunication(),
            new HybridLogicalClock(),
            NullLogger<IRaft>.Instance);

        ((FairReadScheduler)manager.ReadScheduler).Start();
        ((FairWalScheduler)manager.WalScheduler).Start();

        partition = new(
            manager,
            wal,
            partitionId,
            startRange: 0,
            endRange: 0,
            NullLogger<IRaft>.Instance);

        return new RaftWriteAhead(manager, OnWalComplete, partition, wal);
    }
}
