using Kommander.Data;
using Kommander.Time;
using Kommander.WAL;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;

namespace Kommander.Tests.WAL;

/// <summary>
/// How <see cref="RocksDbWAL"/> decides how far a checkpoint raises the last checkpoint: to the highest
/// checkpoint row whose whole prefix is present and resolved.
///
/// <para><b>The defect.</b> The check read every row since the previous checkpoint while it held the
/// exclusive side of the write guard. A partition with 571,300 entries between two checkpoints then
/// stopped the appends of every partition on the engine for about 0.2 s, and for up to 0.7 s on a busy
/// node.</para>
///
/// <para>The commit frontier passes only rows that are present and resolved, so it proves the rows that
/// its advances read, and the check reads only the others. The frontier must never stand in for an id
/// that has no row, or whose row is not resolved, whatever a truncation, a boundary, a compaction, a
/// rewrite of a row, a failed write or a reopen did before. Most tests here are about that side.</para>
/// </summary>
public sealed class TestRocksDbCheckpointPrefix : IDisposable
{
    private const int P = 1;

    // The same shard column family as P: the engine has eight of them.
    private const int ShardNeighbor = P + 8;

    private readonly string directory = Path.Combine(Path.GetTempPath(), $"wal-checkpoint-prefix-{Guid.NewGuid():N}");

    public TestRocksDbCheckpointPrefix() => Directory.CreateDirectory(directory);

    public void Dispose()
    {
        if (Directory.Exists(directory))
            Directory.Delete(directory, recursive: true);
    }

    // ── What a checkpoint reads ───────────────────────────────────────────

    /// <summary>
    /// The cost of a checkpoint does not grow with the entries since the previous one, whether the
    /// interval is one thousand entries or ten thousand.
    /// </summary>
    [Theory, InlineData(1_000), InlineData(10_000)]
    public void ACheckpoint_DoesNotReadTheCommittedRowsOfItsInterval(int entries)
    {
        using RocksDbWAL wal = Open();

        ProposeAndCommit(wal, 1, entries);
        wal.FlushMemTablesForTesting(wait: true);
        Write(wal, Checkpoint(entries + 1));
        Assert.Equal(entries + 1, wal.GetLastCheckpoint(P));

        // The id of the checkpoint itself: the frontier ends below it.
        Assert.Equal(1, wal.CheckpointIdsLookedUp);

        // The next interval. The checkpoint shares a batch with the last rows, which the frontier does
        // not hold yet.
        long next = entries + 2;
        ProposeAndCommit(wal, next, next + entries);
        wal.FlushMemTablesForTesting(wait: true);

        long tail = next + entries + 1;
        Write(wal, Proposed(tail), Proposed(tail + 1), Committed(tail), Committed(tail + 1), Checkpoint(tail + 2));
        Assert.Equal(tail + 2, wal.GetLastCheckpoint(P));
        Assert.Equal(1 + 3, wal.CheckpointIdsLookedUp);
    }

    /// <summary>
    /// A follower that a leader backfills gets rows that are Committed on their first write, which no
    /// marker absorbs. The frontier passes them from the next marker, so it proves them too.
    /// </summary>
    [Fact]
    public void ACheckpoint_DoesNotReadBackfilledRows()
    {
        using RocksDbWAL wal = Open();

        Write(wal, [.. Range(1, 2_000, RaftLogType.Committed)]);
        Write(wal, Checkpoint(2_001));

        Assert.Equal(2_001, wal.GetLastCheckpoint(P));
        Assert.Equal(2, wal.CheckpointIdsLookedUp);
    }

    /// <summary>
    /// The frontier that an open finds says nothing about how it got there. The first checkpoint reads
    /// the rows between the last checkpoint and that frontier, and no row that was committed since.
    /// </summary>
    [Fact]
    public void AfterAReopen_OnlyTheFirstCheckpointReadsTheRowsCommittedBeforeIt()
    {
        using (RocksDbWAL wal = Open())
        {
            ProposeAndCommit(wal, 1, 1_000);
            Write(wal, Checkpoint(1_001));
            ProposeAndCommit(wal, 1_002, 2_000);
        }

        using RocksDbWAL reopened = Open();
        ProposeAndCommit(reopened, 2_001, 3_000);
        Write(reopened, Checkpoint(3_001));
        Assert.Equal(3_001, reopened.GetLastCheckpoint(P));
        Assert.Equal(999 + 1, reopened.CheckpointIdsLookedUp);

        ProposeAndCommit(reopened, 3_002, 4_000);
        Write(reopened, Checkpoint(4_001));
        Assert.Equal(4_001, reopened.GetLastCheckpoint(P));
        Assert.Equal(999 + 1 + 1, reopened.CheckpointIdsLookedUp);
    }

    /// <summary>
    /// The frontier passes the checkpoint row at 1002 on its way to the marker of 1003. The next
    /// checkpoint certifies it without a read, and reads only the Proposed row that stops it.
    /// </summary>
    [Fact]
    public void ACheckpointRowThatTheFrontierPassed_IsCertifiedWithoutARead()
    {
        CapturingLogger logger = new();
        using RocksDbWAL wal = Open(logger: logger);

        ProposeAndCommit(wal, 1, 1_000);
        Write(wal, Proposed(1_001));
        Write(wal, Checkpoint(1_002));
        Assert.Equal(-1, wal.GetLastCheckpoint(P));
        Assert.Equal(1, wal.CheckpointIdsLookedUp);
        Assert.True(logger.Warned("checkpoint 1002: entry 1001 is not resolved. It is now -1"));

        Write(wal, Committed(1_001));
        Write(wal, Proposed(1_003));
        Write(wal, Committed(1_003));
        Write(wal, Proposed(1_004));
        Write(wal, Checkpoint(1_005));
        Assert.Equal(1_002, wal.GetLastCheckpoint(P));
        Assert.Equal(1 + 1, wal.CheckpointIdsLookedUp);
        Assert.True(logger.Warned("checkpoint 1005: entry 1004 is not resolved. It is now 1002"));
    }

    /// <summary>
    /// The reopen leaves a ProposedCheckpoint row at 5, below the frontier where the proof starts, so the
    /// check of the write stops there. The checkpoint row that the write puts at 25, below the frontier,
    /// becomes the highest one that the frontier proves. Once row 5 resolves, the next checkpoint
    /// certifies 25 and reads only the rows below the proof and the one above the frontier.
    /// </summary>
    [Theory, InlineData(false), InlineData(true)]
    public void ACheckpointRowThatLandsBelowTheFrontier_IsCertifiedWithoutARead(bool inOneBatch)
    {
        using (RocksDbWAL wal = Open())
        {
            ProposeAndCommit(wal, 1, 20);
            Write(wal, Row(5, RaftLogType.ProposedCheckpoint));
        }

        using RocksDbWAL reopened = Open();
        ProposeAndCommit(reopened, 21, 30);
        if (inOneBatch)
            Write(reopened, Checkpoint(25), Proposed(31));
        else
        {
            Write(reopened, Checkpoint(25));
            Write(reopened, Proposed(31));
        }

        Assert.Equal(-1, reopened.GetLastCheckpoint(P));
        Assert.Equal(5, reopened.CheckpointIdsLookedUp);

        Write(reopened, Checkpoint(5));
        Assert.Equal(5, reopened.GetLastCheckpoint(P));
        Assert.Equal(5 + 5, reopened.CheckpointIdsLookedUp);

        Write(reopened, Checkpoint(32));
        Assert.Equal(25, reopened.GetLastCheckpoint(P));
        Assert.Equal(5 + 5 + 15 + 1, reopened.CheckpointIdsLookedUp);
    }

    /// <summary>
    /// The batch puts a checkpoint row below the frontier and one above a row that is not resolved. The
    /// check sees the lower one before the batch lands, and the last checkpoint rises to it.
    /// </summary>
    [Fact]
    public void ACheckpointRowBelowTheFrontierInTheBatchOfTheCheckpoint_IsCertified()
    {
        using RocksDbWAL wal = Open();

        ProposeAndCommit(wal, 1, 30);
        Write(wal, Checkpoint(25), Proposed(31), Checkpoint(32));
        Assert.Equal(25, wal.GetLastCheckpoint(P));
        Assert.Equal(1, wal.CheckpointIdsLookedUp);
    }

    /// <summary>
    /// The frontier proved a checkpoint row at 11. A checkpoint that arrives late at 5 certifies its own
    /// prefix and nothing above it.
    /// </summary>
    [Fact]
    public void ALateCheckpoint_DoesNotCertifyACheckpointRowAboveIt()
    {
        using RocksDbWAL wal = Open();
        LeaveACheckpointRowBelowTheFrontier(wal);

        Write(wal, Checkpoint(5));
        Assert.Equal(5, wal.GetLastCheckpoint(P));
    }

    // ── What the frontier must not certify ────────────────────────────────

    [Fact]
    public void AGapAboveTheFrontier_HoldsTheLastCheckpointBack()
    {
        CapturingLogger logger = new();
        using RocksDbWAL wal = Open(logger: logger);

        // Backfilled rows, Committed: a Proposed row above the frontier would hold the checkpoint back too.
        ProposeAndCommit(wal, 1, 100);
        Write(wal, [.. Range(102, 109, RaftLogType.Committed)]);
        Write(wal, Checkpoint(110));
        Assert.Equal(-1, wal.GetLastCheckpoint(P));
        Assert.True(logger.Warned("checkpoint 110: entry 101 is missing. It is now -1"));

        ProposeAndCommit(wal, 101, 101);
        Write(wal, Checkpoint(111));
        Assert.Equal(111, wal.GetLastCheckpoint(P));
    }

    /// <summary>
    /// A row whose commit marker this node lost stands above the frontier, and the rows after it are
    /// Committed. The checkpoint waits for the marker.
    /// </summary>
    [Fact]
    public void ARowThatLostItsCommitMarker_HoldsTheLastCheckpointBack()
    {
        using RocksDbWAL wal = Open();

        ProposeAndCommit(wal, 1, 100);
        Write(wal, Proposed(101));
        Write(wal, [.. Range(102, 109, RaftLogType.Committed)]);
        Write(wal, Checkpoint(110));
        Assert.Equal(-1, wal.GetLastCheckpoint(P));

        Write(wal, Committed(101));
        Write(wal, Checkpoint(111));
        Assert.Equal(111, wal.GetLastCheckpoint(P));
    }

    /// <summary>
    /// A truncation inside the proven span takes rows away from it. The frontier falls to the cut, and
    /// new rows above the cut count only once their own markers arrive.
    /// </summary>
    [Fact]
    public void ATruncationInsideTheProvenSpan_LeavesTheNewRowsAboveTheCutUnproven()
    {
        using RocksDbWAL wal = Open();

        ProposeAndCommit(wal, 1, 100);
        Assert.Equal(RaftOperationStatus.Success, wal.TruncateLogsAfter(P, 60));

        Write(wal, [.. Range(61, 80, RaftLogType.Proposed)]);
        Write(wal, Checkpoint(81));
        Assert.Equal(-1, wal.GetLastCheckpoint(P));

        Write(wal, [.. Range(61, 80, RaftLogType.Committed)]);
        Write(wal, Checkpoint(82));
        Assert.Equal(82, wal.GetLastCheckpoint(P));
    }

    /// <summary>
    /// The boundary at 100 certifies 61 to 99, which have no row, and the frontier passes them on its
    /// word. The truncation takes the boundary away and leaves the frontier at the cut, above ids that
    /// nothing certifies.
    /// </summary>
    [Fact]
    public void AFrontierThatATruncationClamps_DoesNotCertifyTheIdsItPassedWithoutARow()
    {
        using RocksDbWAL wal = Open();
        LeaveTheFrontierAboveAHole(wal, checkpointBelowTheHole: true);
        Assert.Equal(40, wal.GetLastCheckpoint(P));

        // A checkpoint right above the frontier, then one after more commits moved the frontier.
        Write(wal, Checkpoint(81));
        Assert.Equal(40, wal.GetLastCheckpoint(P));
        ProposeAndCommit(wal, 82, 90);
        Write(wal, Checkpoint(91));
        Assert.Equal(40, wal.GetLastCheckpoint(P));

        // A backfill of the hole lets the next checkpoint rise.
        Write(wal, [.. Range(61, 80, RaftLogType.Proposed)]);
        Write(wal, Checkpoint(92));
        Assert.Equal(92, wal.GetLastCheckpoint(P));
    }

    /// <summary>With no checkpoint left, the prefix is unknown, and a read from id 1 must decide.</summary>
    [Fact]
    public void ATruncationOfTheOnlyCheckpoint_LeavesTheFrontierNoWordOnThePrefix()
    {
        using RocksDbWAL wal = Open();
        LeaveTheFrontierAboveAHole(wal, checkpointBelowTheHole: false);
        Assert.Equal(-1, wal.GetLastCheckpoint(P));

        ProposeAndCommit(wal, 81, 90);
        Write(wal, Checkpoint(91));
        Assert.Equal(-1, wal.GetLastCheckpoint(P));
    }

    /// <summary>
    /// The frontier stands at 61, below the cut, after it passed 41 to 60 on the word of the boundary at
    /// 100. The truncation removes the boundary and moves nothing but the last checkpoint. In the second
    /// case the rows are deleted and then the sync ledger fails: the second try finds no row to delete
    /// and no checkpoint to lower, so only the first one can end the proof.
    /// </summary>
    [Theory, InlineData(false), InlineData(true)]
    public void ATruncationThatOnlyLowersTheLastCheckpoint_LeavesTheFrontierNoWordOnThePrefix(bool failsAfterItLanded)
    {
        using RocksDbWAL wal = Open(syncWrites: failsAfterItLanded);
        ProposeAndCommit(wal, 1, 40);
        Assert.Equal((RaftOperationStatus.Success, false), wal.InstallSnapshotBoundary(P, 100, 1, sync: false));
        ProposeAndCommit(wal, 61, 61);

        if (failsAfterItLanded)
        {
            FailTheLedgerOnce(wal);
            Assert.Equal(RaftOperationStatus.Errored, wal.TruncateLogsAfter(P, 80));
        }

        Assert.Equal(RaftOperationStatus.Success, wal.TruncateLogsAfter(P, 80));
        Assert.Equal(0, wal.EngineReopenCount);
        Assert.Equal(-1, wal.GetLastCheckpoint(P));

        ProposeAndCommit(wal, 62, 70);
        Assert.Equal(RaftLogType.Committed, TypeOf(wal, 70));
        Write(wal, Checkpoint(71));
        Assert.Equal(-1, wal.GetLastCheckpoint(P));
    }

    /// <summary>What can remove the rows that a frontier proved.</summary>
    public enum Removal
    {
        Truncation,
        TruncatingBoundary,
        PartitionDelete,
    }

    /// <summary>
    /// The frontier proved the checkpoint row at 11, and the row goes. The rows committed there later are
    /// plain rows, so no checkpoint row is left for the next checkpoint to certify.
    /// </summary>
    [Theory]
    [InlineData(Removal.Truncation, 10, -1)]
    [InlineData(Removal.TruncatingBoundary, 5, 5)]
    [InlineData(Removal.PartitionDelete, 0, -1)]
    public void AProvenCheckpointRowThatIsRemoved_IsNotCertified(Removal removal, long lastRowLeft, long lastCheckpoint)
    {
        using RocksDbWAL wal = Open();
        LeaveACheckpointRowBelowTheFrontier(wal);

        RaftOperationStatus status = removal switch
        {
            Removal.Truncation => wal.TruncateLogsAfter(P, lastRowLeft),
            Removal.TruncatingBoundary => wal.InstallSnapshotBoundary(P, lastRowLeft, 2, sync: false).Status,
            _ => wal.DeletePartitionWAL(P),
        };
        Assert.Equal(RaftOperationStatus.Success, status);
        Assert.Equal(lastRowLeft, Math.Max(wal.GetMaxLog(P), 0));

        ProposeAndCommit(wal, lastRowLeft + 1, 12);
        Write(wal, Proposed(13));
        Write(wal, Checkpoint(14));
        Assert.Equal(lastCheckpoint, wal.GetLastCheckpoint(P));
    }

    /// <summary>A store can already hold a frontier above a hole when it is opened.</summary>
    [Fact]
    public void APersistedFrontierAboveAHole_DoesNotCertifyItAfterAReopen()
    {
        using (RocksDbWAL wal = Open())
            LeaveTheFrontierAboveAHole(wal, checkpointBelowTheHole: true);

        using RocksDbWAL reopened = Open();
        ProposeAndCommit(reopened, 81, 90);
        Write(reopened, Checkpoint(91));
        Assert.Equal(40, reopened.GetLastCheckpoint(P));
    }

    /// <summary>
    /// Compaction deletes 1 to 99 below the checkpoint at 100, and the floor hides them. The truncation
    /// and the boundary then lower the floor to 30, so only the missing rows say that 31 to 50 are gone.
    /// </summary>
    [Fact]
    public void AFrontierAboveCompactedIds_DoesNotCertifyThemOnceTheFloorIsLowered()
    {
        using RocksDbWAL wal = Open();

        // A second partition in the shard makes the compaction delete every row below the floor.
        WriteNeighbor(wal);
        ProposeAndCommit(wal, 1, 99);
        Write(wal, Checkpoint(100));
        ProposeAndCommit(wal, 101, 150);
        Assert.Equal(RaftOperationStatus.Success, wal.CompactLogsOlderThan(P, 100, 1_000).Status);

        Assert.Equal(RaftOperationStatus.Success, wal.TruncateLogsAfter(P, 50));
        Assert.Equal((RaftOperationStatus.Success, false), wal.InstallSnapshotBoundary(P, 30, 1, sync: false));
        Assert.Equal(30, Floor(wal));
        Assert.Equal([30L], Ids(wal));

        ProposeAndCommit(wal, 51, 60);
        Write(wal, Checkpoint(61));
        Assert.Equal(30, wal.GetLastCheckpoint(P));
    }

    /// <summary>
    /// A compaction pass takes its bound from the caller, which can have read a checkpoint that a
    /// truncation then removed. So it can delete rows above the recorded one, and the floor hides them
    /// until a boundary lowers it.
    /// </summary>
    [Fact]
    public void ABoundaryThatLowersTheFloor_DoesNotLeaveTheFrontierToCertifyTheCompactedIds()
    {
        using RocksDbWAL wal = Open();

        WriteNeighbor(wal);
        ProposeAndCommit(wal, 1, 100);
        Assert.Equal(RaftOperationStatus.Success, wal.CompactLogsOlderThan(P, 101, 1_000).Status);
        Assert.Equal((RaftOperationStatus.Success, false), wal.InstallSnapshotBoundary(P, 50, 1, sync: false));
        Assert.Equal(50, Floor(wal));
        Assert.Equal([50L], Ids(wal));

        ProposeAndCommit(wal, 101, 110);
        Write(wal, Checkpoint(111));
        Assert.Equal(50, wal.GetLastCheckpoint(P));
    }

    /// <summary>
    /// A boundary with a divergent term removes the rows above it, and rows written there later are new
    /// rows that need their own markers.
    /// </summary>
    [Fact]
    public void ABoundaryThatTruncatesTheSuffix_LeavesTheNewRowsAboveItUnproven()
    {
        using RocksDbWAL wal = Open();

        ProposeAndCommit(wal, 1, 100);
        Assert.Equal((RaftOperationStatus.Success, true), wal.InstallSnapshotBoundary(P, 50, 2, sync: false));

        Write(wal, [.. Range(51, 60, RaftLogType.Proposed)]);
        Write(wal, Checkpoint(61));
        Assert.Equal(50, wal.GetLastCheckpoint(P));

        Write(wal, [.. Range(51, 60, RaftLogType.Committed)]);
        Write(wal, Checkpoint(62));
        Assert.Equal(62, wal.GetLastCheckpoint(P));
    }

    /// <summary>
    /// The next occupant of a deleted partition id starts from an empty log. The rows it commits prove
    /// their own ids, and nothing that the previous occupant proved counts for it.
    /// </summary>
    [Fact]
    public void APartitionDelete_EndsWhatTheFrontierProved()
    {
        using RocksDbWAL wal = Open();

        ProposeAndCommit(wal, 1, 100);
        Assert.Equal(RaftOperationStatus.Success, wal.DeletePartitionWAL(P));

        // Rows 11 to 20 only: a learner that starts above a gap.
        Write(wal, [.. Range(11, 20, RaftLogType.Committed)]);
        Write(wal, Checkpoint(21));
        Assert.Equal(-1, wal.GetLastCheckpoint(P));

        Write(wal, [.. Range(1, 10, RaftLogType.Committed)]);
        Write(wal, Checkpoint(22));
        Assert.Equal(22, wal.GetLastCheckpoint(P));
    }

    /// <summary>
    /// A ProposedCheckpoint row reads as unresolved at any id, so one that lands below the frontier ends
    /// what the frontier proves, and the next checkpoint reads its prefix.
    /// </summary>
    [Fact]
    public void AProposedCheckpointThatLandsBelowTheFrontier_HoldsTheNextCheckpointBack()
    {
        using RocksDbWAL wal = Open();

        ProposeAndCommit(wal, 1, 100);
        Write(wal, Row(50, RaftLogType.ProposedCheckpoint));
        Write(wal, Checkpoint(101));
        Assert.Equal(-1, wal.GetLastCheckpoint(P));
        Assert.Equal(50, wal.CheckpointIdsLookedUp);

        // Its commit resolves it, and the checkpoint it commits certifies the prefix below it.
        Write(wal, Checkpoint(50));
        Assert.Equal(50, wal.GetLastCheckpoint(P));
        Write(wal, Checkpoint(102));
        Assert.Equal(102, wal.GetLastCheckpoint(P));
    }

    /// <summary>
    /// A Committed marker for a ProposedCheckpoint row of the same batch raises the frontier over it, and
    /// the row keeps its type. It is not resolved, so the frontier proves nothing about it.
    /// </summary>
    [Fact]
    public void AProposedCheckpointThatAMarkerOfItsOwnBatchPasses_HoldsTheNextCheckpointBack()
    {
        using RocksDbWAL wal = Open();

        ProposeAndCommit(wal, 1, 9);
        Write(wal, Row(10, RaftLogType.ProposedCheckpoint), Committed(10));
        Assert.Equal(RaftLogType.ProposedCheckpoint, TypeOf(wal, 10));

        ProposeAndCommit(wal, 11, 20);
        Write(wal, Checkpoint(21));
        Assert.Equal(-1, wal.GetLastCheckpoint(P));
    }

    /// <summary>
    /// The frontier proved the checkpoint row at 11. A row that replaces it leaves no checkpoint row at
    /// 11 for the next checkpoint to certify. Here it is a Proposed row that reads as Committed.
    /// </summary>
    [Fact]
    public void ARowThatReplacesTheProvenCheckpointRow_IsNotCertifiedAsACheckpoint()
    {
        using RocksDbWAL wal = Open();
        LeaveACheckpointRowBelowTheFrontier(wal);

        Write(wal, Proposed(11));
        Assert.Equal(RaftLogType.Committed, TypeOf(wal, 11));
        Write(wal, Proposed(13));
        Write(wal, Checkpoint(14));
        Assert.Equal(-1, wal.GetLastCheckpoint(P));
    }

    /// <summary>The same replacement in the batch of the checkpoint: the check sees it before it lands.</summary>
    [Fact]
    public void ACheckpointBatchThatReplacesTheProvenCheckpointRow_DoesNotCertifyIt()
    {
        using RocksDbWAL wal = Open();
        LeaveACheckpointRowBelowTheFrontier(wal);

        Write(wal, Row(11, RaftLogType.RolledBack), Proposed(13), Checkpoint(14));
        Assert.Equal(-1, wal.GetLastCheckpoint(P));
    }

    [Fact]
    public void AProposedCheckpointBelowTheFrontierInTheBatchOfTheCheckpoint_HoldsItBack()
    {
        using RocksDbWAL wal = Open();

        ProposeAndCommit(wal, 1, 12);
        Write(wal, Row(5, RaftLogType.ProposedCheckpoint), Checkpoint(13));
        Assert.Equal(-1, wal.GetLastCheckpoint(P));
    }

    /// <summary>
    /// The ProposedCheckpoint row lands, and then the sync ledger fails. The write reports a failure, and
    /// nobody writes the row again, so the failed write itself must end the proof.
    /// </summary>
    [Theory, InlineData(false), InlineData(true)]
    public void AWriteThatLandedButFailed_LeavesTheFrontierNoWordOnItsRows(bool severalRows)
    {
        using RocksDbWAL wal = Open(syncWrites: true);
        ProposeAndCommit(wal, 1, 100);

        List<RaftLog> rows = [Row(50, RaftLogType.ProposedCheckpoint)];
        if (severalRows)
            rows.Add(Proposed(101));

        FailTheLedgerOnce(wal);
        Assert.Equal(RaftOperationStatus.Errored, wal.Write([(P, rows)]));
        Assert.Equal(0, wal.EngineReopenCount);
        Assert.Equal(RaftLogType.ProposedCheckpoint, TypeOf(wal, 50));

        // Every other row through 101 is committed, so only row 50 can hold the checkpoint back.
        ProposeAndCommit(wal, 101, 101);
        Write(wal, Checkpoint(102));
        Assert.Equal(-1, wal.GetLastCheckpoint(P));

        Write(wal, Checkpoint(50));
        Write(wal, Checkpoint(103));
        Assert.Equal(103, wal.GetLastCheckpoint(P));
    }

    /// <summary>
    /// The boundary at 10 certifies 3 to 5, which have no row, and the marker of 6 passes them on its
    /// word. The repair then finds the unresolved row at 8 below the checkpoint of the leader at 10, and
    /// lowers the last checkpoint to -1. Nothing certifies 3 to 5 any more.
    /// </summary>
    [Fact]
    public void ARepairThatLowersTheLastCheckpoint_LeavesTheFrontierNoWordOnTheIdsItPassed()
    {
        using RocksDbWAL wal = Open();

        Assert.Equal((RaftOperationStatus.Success, false), wal.InstallSnapshotBoundary(P, 10, 1, sync: false));
        Write(wal, Committed(1));
        Write(wal, Committed(2));
        Write(wal, Proposed(6));
        Write(wal, Committed(6));
        Assert.Equal(RaftLogType.Committed, TypeOf(wal, 6));
        Write(wal, Proposed(8));
        Write(wal, Checkpoint(10));
        Assert.Equal(10, wal.GetLastCheckpoint(P));

        Assert.Equal(-1, wal.RepairLastCheckpoint(P, -1));

        Write(wal, Committed(7));
        Write(wal, Committed(8));
        Assert.Equal(RaftLogType.Committed, TypeOf(wal, 8));
        Write(wal, Checkpoint(9));
        Assert.Equal(-1, wal.GetLastCheckpoint(P));
    }

    // ── Appends that race a checkpoint ────────────────────────────────────

    /// <summary>
    /// One thread proposes rows in small groups and then commits them, while another one writes checkpoints
    /// of the same partition. So a checkpoint often lands above a row that is absent or still Proposed. The
    /// last checkpoint must never cover a row whose commit marker was not written yet. Such a row waits for
    /// a later checkpoint, and the last one covers them all.
    /// </summary>
    [Fact]
    public async Task ACheckpointThatRacesAppends_CoversOnlyCommittedRows()
    {
        const int groups = 600;
        const int rowsInGroup = 5;

        using RocksDbWAL wal = Open();
        long lastId = 0;

        // The state of each id: 1 once its marker is on its way, or once it is a checkpoint row.
        int[] resolved = new int[groups * rowsInGroup * 10];

        Task appends = Task.Run(() =>
        {
            long[] ids = new long[rowsInGroup];
            for (int group = 0; group < groups; group++)
            {
                for (int i = 0; i < rowsInGroup; i++)
                {
                    ids[i] = Interlocked.Increment(ref lastId);
                    Write(wal, Proposed(ids[i]));
                }

                foreach (long id in ids)
                {
                    Volatile.Write(ref resolved[id], 1);
                    Write(wal, Committed(id));
                }
            }
        }, TestContext.Current.CancellationToken);

        int covered = 0;
        int withheld = 0;
        long previous = -1;
        while (!appends.IsCompleted && Volatile.Read(ref lastId) < resolved.Length - 2)
        {
            long id = Interlocked.Increment(ref lastId);
            Volatile.Write(ref resolved[id], 1);
            Write(wal, Checkpoint(id));

            long lastCheckpoint = wal.GetLastCheckpoint(P);
            for (long below = Math.Max(previous, 0) + 1; below <= lastCheckpoint; below++)
                Assert.True(Volatile.Read(ref resolved[below]) == 1, $"the last checkpoint {lastCheckpoint} covers row {below} before its commit marker");

            if (lastCheckpoint > previous)
                covered++;
            if (lastCheckpoint < id)
                withheld++;
            previous = lastCheckpoint;

            // Lets a few rows land between two checkpoints.
            await Task.Yield();
        }

        await appends;
        Assert.True(covered > 0 && withheld > 0, $"{covered} checkpoints rose and {withheld} were withheld: the threads did not overlap");

        long final = Interlocked.Increment(ref lastId);
        Write(wal, Checkpoint(final));
        Assert.Equal(final, wal.GetLastCheckpoint(P));
    }

    // ── Every event, in random order ──────────────────────────────────────

    /// <summary>
    /// Every way a row, the frontier, the last checkpoint, the floor and the certificate can move, in
    /// random order. After each write the test reads the log and decides from its rows alone how far the
    /// last checkpoint must rise: to the highest checkpoint row before the first id above the last
    /// checkpoint that has no row, or whose row is not resolved and not certified.
    /// </summary>
    [Fact]
    public void TheLastCheckpoint_RisesToTheHighestCheckpointRowWithAPresentAndResolvedPrefix()
    {
        int[] outcomes = new int[4];
        long provenIds = 0;

        for (int seed = 0; seed < 16; seed++)
        {
            Random random = new(seed);
            string path = Path.Combine(directory, $"random-{seed}");
            Directory.CreateDirectory(path);
            RocksDbWAL wal = Open(path);

            // The certificate is in memory only, so the test keeps its own copy, clamped as the store clamps it.
            long certified = -1;
            long intervalIds = 0;

            try
            {
                if (seed % 2 == 0)
                    WriteNeighbor(wal);

                for (int step = 0; step < 250; step++)
                {
                    string context = $"seed {seed}, step {step}";
                    long max = Math.Max(wal.GetMaxLog(P), 0);
                    int action = random.Next(100);

                    if (action < 30 || action >= 99)
                        ProposeAndCommit(wal, max + 1 + (random.Next(12) == 0 ? random.Next(1, 4) : 0), max + random.Next(1, 8));
                    else if (action < 36)
                        Check([.. Range(max + 1, max + random.Next(1, 4), RaftLogType.Proposed)]);
                    else if (action < 42)
                        Check(FillAGap(wal, random));
                    else if (action < 47)
                        Check(CommitSomeProposedRows(wal, random));
                    else if (action < 52)
                        Check(RewriteARow(wal, random));
                    else if (action < 64)
                        Check(CheckpointAboveTheLog(wal, random));
                    else if (action < 68)
                        Check([.. CommitSomeProposedRows(wal, random), Checkpoint(max + 1)]);
                    else if (action < 71)
                    {
                        long through = random.NextInt64(Math.Max(0, wal.GetLastCheckpoint(P)), max + 1);
                        wal.CertifyResolvedThrough(P, through);
                        certified = Math.Max(certified, through);
                    }
                    else if (action < 76)
                    {
                        long cut = random.NextInt64(Math.Max(0, max - 40), max + 1);
                        Assert.Equal(RaftOperationStatus.Success, wal.TruncateLogsAfter(P, cut));
                        certified = Math.Min(certified, cut);
                    }
                    else if (action < 79)
                        Assert.Equal(RaftOperationStatus.Success, wal.TruncateProposedLogsAfter(P, random.NextInt64(Math.Max(0, max - 10), max + 1)));
                    else if (action < 84)
                    {
                        long index = random.NextInt64(Math.Max(1, max - 30), max + 20);
                        (RaftOperationStatus status, bool suffixTruncated) = wal.InstallSnapshotBoundary(P, index, 1, sync: false);
                        Assert.Equal(RaftOperationStatus.Success, status);
                        if (suffixTruncated)
                            certified = Math.Min(certified, index);
                    }
                    else if (action < 91)
                        Assert.Equal(RaftOperationStatus.Success, wal.CompactLogsOlderThan(P, wal.GetLastCheckpoint(P), 1_000).Status);
                    else if (action < 95)
                        wal.FlushMemTablesForTesting(wait: true);
                    else if (action < 97)
                    {
                        provenIds += intervalIds - wal.CheckpointIdsLookedUp;
                        intervalIds = 0;
                        wal.Dispose();
                        wal = Open(path);
                        certified = -1;
                    }
                    else
                        WriteNeighbor(wal);

                    void Check(List<RaftLog> rows)
                    {
                        if (rows.Count > 0)
                            outcomes[(int)WriteAndCheck(wal, rows, certified, random, context, ref intervalIds)]++;
                    }
                }

                provenIds += intervalIds - wal.CheckpointIdsLookedUp;
            }
            finally
            {
                wal.Dispose();
            }
        }

        // Each outcome must be common, and the proof must answer for many ids, or the comparison shows little.
        string counts =
            $"{outcomes[(int)Outcome.RoseToTheCheckpoint]} checkpoints rose to their own id, {outcomes[(int)Outcome.RoseBehind]} to an earlier "
            + $"checkpoint row, and {outcomes[(int)Outcome.Withheld]} were withheld; the frontier answered for {provenIds} ids";
        TestContext.Current.TestOutputHelper?.WriteLine(counts);
        Assert.True(outcomes[(int)Outcome.RoseToTheCheckpoint] > 100, counts);
        Assert.True(outcomes[(int)Outcome.RoseBehind] > 20, counts);
        Assert.True(outcomes[(int)Outcome.Withheld] > 100, counts);
        Assert.True(provenIds > 1_000, counts);
    }

    /// <summary>What one checked write did to the last checkpoint.</summary>
    private enum Outcome
    {
        NoCheckpoint,
        RoseToTheCheckpoint,
        RoseBehind,
        Withheld,
    }

    /// <summary>
    /// Writes rows, and checks the last checkpoint against the rows that a read returns after the write.
    /// The read shows each row with the type it has once the batch landed, which is the type the check of
    /// the checkpoint must use. Sometimes the batch also carries a row of the other partition in the shard.
    /// <paramref name="intervalIds"/> grows by the ids that a check without the proof looks up.
    /// </summary>
    private static Outcome WriteAndCheck(
        RocksDbWAL wal, List<RaftLog> rows, long certified, Random random, string context, ref long intervalIds)
    {
        long last = wal.GetLastCheckpoint(P);
        long floor = Floor(wal);
        long checkpointId = -1;
        foreach (RaftLog row in rows)
        {
            if (row.Type == RaftLogType.CommittedCheckpoint)
                checkpointId = Math.Max(checkpointId, row.Id);
        }

        List<(int, List<RaftLog>)> batch = [(P, rows)];
        if (random.Next(4) == 0)
            batch.Add((ShardNeighbor, [Committed(Math.Max(wal.GetMaxLog(ShardNeighbor), 0) + 1)]));

        Assert.Equal(RaftOperationStatus.Success, wal.Write(batch));

        Dictionary<long, RaftLogType> types = wal.ReadLogsRange(P, 1).ToDictionary(row => row.Id, row => row.Type);
        long first = Math.Max(last, 0) + 1;
        long expected = last;
        long stop = -1;

        if (checkpointId > last && first >= floor)
        {
            for (long id = first; id <= checkpointId; id++)
            {
                intervalIds++;
                if (!types.TryGetValue(id, out RaftLogType type)
                    || (type is RaftLogType.Proposed or RaftLogType.ProposedCheckpoint && id > certified))
                {
                    stop = id;
                    break;
                }

                if (type == RaftLogType.CommittedCheckpoint)
                    expected = id;
            }
        }

        long actual = wal.GetLastCheckpoint(P);
        Assert.True(
            actual == expected,
            $"{context}: a checkpoint at {checkpointId} over {last} (floor {floor}, certified through {certified}, stopped at {stop}) left {actual}, not {expected}");

        if (checkpointId <= last)
            return Outcome.NoCheckpoint;

        return actual == checkpointId ? Outcome.RoseToTheCheckpoint : actual > last ? Outcome.RoseBehind : Outcome.Withheld;
    }

    /// <summary>A checkpoint above the log, alone or with the rows before it, some of them left Proposed.</summary>
    private static List<RaftLog> CheckpointAboveTheLog(RocksDbWAL wal, Random random)
    {
        long id = Math.Max(wal.GetMaxLog(P), 0) + 1 + (random.Next(10) == 0 ? 1 : 0);
        List<RaftLog> batch = [];
        for (int rows = random.Next(3); rows > 0; rows--)
        {
            batch.Add(Proposed(id));
            if (random.Next(3) > 0)
                batch.Add(Committed(id));

            id++;
        }

        batch.Add(Checkpoint(id));
        return batch;
    }

    /// <summary>The markers of some rows that read as Proposed, as a leader sends them after a quorum.</summary>
    private static List<RaftLog> CommitSomeProposedRows(RocksDbWAL wal, Random random)
    {
        List<RaftLog> batch = [];
        foreach (RaftLog row in wal.ReadLogsRange(P, 1))
        {
            if (row.Type == RaftLogType.Proposed && random.Next(2) == 0)
                batch.Add(Committed(row.Id));
        }

        return batch;
    }

    /// <summary>
    /// A row written again over one that the log holds, or into a gap, with any type: a checkpoint row
    /// below the log, a rolled-back row, a Proposed row over a committed one. It is near the last
    /// checkpoint, and sometimes below it.
    /// </summary>
    private static List<RaftLog> RewriteARow(RocksDbWAL wal, Random random)
    {
        long max = wal.GetMaxLog(P);
        long low = Math.Max(1, wal.GetLastCheckpoint(P) - 3);
        return max < low ? [] : [Row(random.NextInt64(low, max + 1), (RaftLogType)random.Next(6))];
    }

    /// <summary>
    /// A backfill as a leader ships it: Committed or Proposed rows at the lowest ids without a row above
    /// the last checkpoint.
    /// </summary>
    private static List<RaftLog> FillAGap(RocksDbWAL wal, Random random)
    {
        HashSet<long> present = [.. Ids(wal)];
        long max = wal.GetMaxLog(P);
        List<RaftLog> rows = [];
        for (long id = Math.Max(wal.GetLastCheckpoint(P), 0) + 1; id <= max && rows.Count < 20; id++)
        {
            if (!present.Contains(id))
                rows.Add(random.Next(2) == 0 ? Committed(id) : Proposed(id));
        }

        return rows;
    }

    // ── Setup ─────────────────────────────────────────────────────────────

    /// <summary>
    /// Leaves rows 1 to 12 resolved, the checkpoint row at 11 above a last checkpoint of -1, and the
    /// frontier at 12 after it passed row 11 on its way to the marker of 12.
    /// </summary>
    private static void LeaveACheckpointRowBelowTheFrontier(RocksDbWAL wal)
    {
        ProposeAndCommit(wal, 1, 9);
        Write(wal, Proposed(10));
        Write(wal, Checkpoint(11));
        Assert.Equal(-1, wal.GetLastCheckpoint(P));

        Write(wal, Committed(10));
        Write(wal, Proposed(12));
        Write(wal, Committed(12));
    }

    /// <summary>Leaves rows 1 to 60 and the commit frontier at 80, with no row at 61 to 80.</summary>
    private static void LeaveTheFrontierAboveAHole(RocksDbWAL wal, bool checkpointBelowTheHole)
    {
        ProposeAndCommit(wal, 1, 39);
        if (checkpointBelowTheHole)
            Write(wal, Checkpoint(40));
        else
            ProposeAndCommit(wal, 40, 40);

        ProposeAndCommit(wal, 41, 60);
        Assert.Equal((RaftOperationStatus.Success, false), wal.InstallSnapshotBoundary(P, 100, 1, sync: false));
        ProposeAndCommit(wal, 101, 110);

        Assert.Equal(RaftOperationStatus.Success, wal.TruncateLogsAfter(P, 80));
        Assert.Equal(60, wal.GetMaxLog(P));
    }

    /// <summary>The next batch lands in the engine, and the sync ledger then fails to attest it.</summary>
    private static void FailTheLedgerOnce(RocksDbWAL wal) => wal.OnBatchLandedForTesting = () =>
    {
        wal.OnBatchLandedForTesting = null;
        throw new IOException("the sync ledger failed");
    };

    private RocksDbWAL Open(string? path = null, bool syncWrites = false, ILogger<IRaft>? logger = null) =>
        new(path ?? directory, "rev1", logger ?? NullLogger<IRaft>.Instance, syncWrites);

    private static long Floor(IWAL wal) => wal.GetCompactionFloor(P);

    private static long[] Ids(RocksDbWAL wal) => [.. wal.ReadLogsRange(P, 1).Select(row => row.Id)];

    private static RaftLogType TypeOf(RocksDbWAL wal, long id) => Assert.Single(wal.ReadLogsRange(P, id, 1)).Type;

    private static void Write(RocksDbWAL wal, params RaftLog[] logs) =>
        Assert.Equal(RaftOperationStatus.Success, wal.Write([(P, [.. logs])]));

    private static void WriteNeighbor(RocksDbWAL wal) =>
        Assert.Equal(RaftOperationStatus.Success, wal.Write([(ShardNeighbor, [Committed(Math.Max(wal.GetMaxLog(ShardNeighbor), 0) + 1)])]));

    /// <summary>Rows first to last as a leader writes them: Proposed, then their markers, in batches of 500.</summary>
    private static void ProposeAndCommit(RocksDbWAL wal, long first, long last)
    {
        for (long from = first; from <= last; from += 500)
        {
            long to = Math.Min(last, from + 499);
            Write(wal, [.. Range(from, to, RaftLogType.Proposed)]);
            Write(wal, [.. Range(from, to, RaftLogType.Committed)]);
        }
    }

    private static IEnumerable<RaftLog> Range(long first, long last, RaftLogType type)
    {
        for (long id = first; id <= last; id++)
            yield return Row(id, type);
    }

    private static RaftLog Proposed(long id) => Row(id, RaftLogType.Proposed);

    private static RaftLog Committed(long id) => Row(id, RaftLogType.Committed);

    private static RaftLog Checkpoint(long id) => Row(id, RaftLogType.CommittedCheckpoint);

    // The timestamp tells a checkpoint of a leader from an installed boundary, which has none.
    private static RaftLog Row(long id, RaftLogType type) => new()
    {
        Id = id,
        Term = 1,
        Type = type,
        Time = new HLCTimestamp(1, 1_000 + id, 0),
        LogType = "checkpoint-prefix",
        LogData = [1, 2, 3],
    };

    /// <summary>Keeps the warnings, to check which entry the store names as the one that stopped a checkpoint.</summary>
    private sealed class CapturingLogger : ILogger<IRaft>
    {
        private readonly List<string> warnings = [];

        public bool Warned(string text) => warnings.Any(warning => warning.Contains(text, StringComparison.Ordinal));

        public IDisposable? BeginScope<TState>(TState state) where TState : notnull => null;

        public bool IsEnabled(LogLevel logLevel) => logLevel != LogLevel.None;

        public void Log<TState>(
            LogLevel logLevel, EventId eventId, TState state, Exception? exception, Func<TState, Exception?, string> formatter)
        {
            if (logLevel == LogLevel.Warning)
                warnings.Add(formatter(state, exception));
        }
    }
}
