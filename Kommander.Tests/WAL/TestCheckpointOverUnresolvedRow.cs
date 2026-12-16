using System.Collections.Concurrent;
using Kommander.Communication.Memory;
using Kommander.Data;
using Kommander.Discovery;
using Kommander.Time;
using Kommander.WAL;
using Kommander.WAL.IO;
using Microsoft.Extensions.Logging.Abstractions;

namespace Kommander.Tests.WAL;

/// <summary>
/// The last checkpoint certifies its whole prefix as committed or compacted, so it must not rise over
/// a row whose commit the node never learned.
///
/// <para><b>The defect.</b> The stores asked only that each id below a new checkpoint is present. A
/// follower that lost the commit marker of row 4 and then stored the checkpoint at 5 recorded 5 as its
/// last checkpoint. Its next restart put the commit index at 5, skipped row 4 in the replay because
/// the row reads as <c>Proposed</c>, and answered the leader that it holds everything through 5. The
/// leader never sent row 4 again, so the application of that node lost a committed entry.</para>
///
/// <para>Three rules close it, the same on the three stores: a checkpoint rises only to the highest
/// checkpoint row with a resolved prefix, a restore lowers one that an earlier release raised
/// wrongly, and an installed snapshot boundary leaves no unresolved row below it.</para>
/// </summary>
public sealed class TestCheckpointOverUnresolvedRow
{
    private const int P = 3;

    public static TheoryData<string> Stores => ["rocksdb", "sqlite", "inmemory"];

    private static RaftLog Log(long id, RaftLogType type = RaftLogType.Committed, long term = 1) => new()
    {
        Id = id,
        Term = term,
        Type = type,
        Time = new HLCTimestamp(1, 1000 + id, 0),
        LogType = "unresolved-row",
        LogData = [1, 2, 3],
    };

    private static RaftLog Proposed(long id, long term = 1) => Log(id, RaftLogType.Proposed, term);

    private static RaftLog Checkpoint(long id) => Log(id, RaftLogType.CommittedCheckpoint);

    private static IWAL Open(string kind, string dir) => kind switch
    {
        "rocksdb" => new RocksDbWAL(dir, "rev1", NullLogger<IRaft>.Instance, syncWrites: true),
        "sqlite" => new SqliteWAL(dir, "rev1", NullLogger<IRaft>.Instance, syncWrites: true),
        "inmemory" => new InMemoryWAL(NullLogger<IRaft>.Instance),
        _ => throw new ArgumentOutOfRangeException(nameof(kind), kind, "unknown WAL kind"),
    };

    /// <summary>
    /// Runs <paramref name="body"/> over a new store. <c>reopen</c> closes the store and opens it
    /// again from disk, which the in-memory store cannot do, so it answers the same instance there.
    /// </summary>
    private static async Task RunAsync(string kind, Func<IWAL, Func<IWAL>, Task> body)
    {
        string dir = Path.Combine(Path.GetTempPath(), $"wal-unresolved-{kind}-{Guid.NewGuid():N}");
        Directory.CreateDirectory(dir);
        IWAL wal = Open(kind, dir);
        try
        {
            await body(wal, () =>
            {
                if (kind == "inmemory")
                    return wal;

                wal.Dispose();
                return wal = Open(kind, dir);
            });
        }
        finally
        {
            try
            {
                wal.Dispose();
            }
            catch (ObjectDisposedException)
            {
                // A restore test hands the store to a manager, whose disposal already closed it.
            }

            Directory.Delete(dir, recursive: true);
        }
    }

    private static Task Run(string kind, Action<IWAL> body) => RunAsync(kind, (wal, _) =>
    {
        body(wal);
        return Task.CompletedTask;
    });

    private static void Write(IWAL wal, params RaftLog[] logs) =>
        Assert.Equal(RaftOperationStatus.Success, wal.Write([(P, [.. logs])]));

    /// <summary>
    /// The store an earlier release left: committed rows through 3, row 4 without its commit marker,
    /// and a last checkpoint at 5 over it. The boundary call is the only public way to record a last
    /// checkpoint without the rule, and the rows then replace the boundary row with one that a leader
    /// proposed.
    /// </summary>
    private static void SeedWronglyRaisedCheckpoint(IWAL wal, long firstRow = 1)
    {
        Assert.Equal(RaftOperationStatus.Success, wal.InstallSnapshotBoundary(P, 5, 1, sync: true).Status);

        for (long id = firstRow; id <= 3; id++)
            Write(wal, Log(id));

        Write(wal, Proposed(4));
        Write(wal, Checkpoint(5));

        Assert.Equal(5, wal.GetLastCheckpoint(P));
        Assert.Equal(RaftLogType.Proposed, Assert.Single(wal.ReadLogsRange(P, 4, 1)).Type);
    }

    // ── The write rule ────────────────────────────────────────────────────

    [Theory, MemberData(nameof(Stores))]
    public async Task ACheckpointOverAProposedRow_IsWithheld_UntilTheRowResolves(string kind) => await Run(kind, wal =>
    {
        Write(wal, Log(1), Log(2), Log(3));
        Write(wal, Proposed(4));
        Write(wal, Checkpoint(5));
        Assert.Equal(-1, wal.GetLastCheckpoint(P));

        // The row itself landed: only the certificate waits.
        Assert.Equal(RaftLogType.CommittedCheckpoint, Assert.Single(wal.ReadLogsRange(P, 5, 1)).Type);

        Write(wal, Log(4));
        Write(wal, Checkpoint(6));
        Assert.Equal(6, wal.GetLastCheckpoint(P));
    });

    [Theory, MemberData(nameof(Stores))]
    public async Task ACheckpointOverAnUnresolvedCheckpoint_IsWithheld(string kind) => await Run(kind, wal =>
    {
        Write(wal, Log(1), Log(2, RaftLogType.ProposedCheckpoint));
        Write(wal, Checkpoint(3));
        Assert.Equal(-1, wal.GetLastCheckpoint(P));
    });

    [Theory, MemberData(nameof(Stores))]
    public async Task ACheckpointOverRolledBackRows_Advances(string kind) => await Run(kind, wal =>
    {
        Write(wal, Log(1), Proposed(2), Log(3, RaftLogType.ProposedCheckpoint));
        Write(wal, Log(2, RaftLogType.RolledBack), Log(3, RaftLogType.RolledBackCheckpoint));
        Write(wal, Checkpoint(4));
        Assert.Equal(4, wal.GetLastCheckpoint(P));
    });

    /// <summary>
    /// The batch that resolves the last row can carry the checkpoint too. On RocksDB such a marker
    /// stages no row at all: the commit frontier of the same batch carries it.
    /// </summary>
    [Theory, MemberData(nameof(Stores))]
    public async Task ARowThatResolvesInTheBatchOfTheCheckpoint_Counts(string kind) => await Run(kind, wal =>
    {
        Write(wal, Log(1), Proposed(2), Proposed(3), Proposed(4));
        Write(wal, Log(2), Log(3), Log(4), Checkpoint(5));
        Assert.Equal(5, wal.GetLastCheckpoint(P));
    });

    [Theory, MemberData(nameof(Stores))]
    public async Task AProposedRowInsideTheBatchOfTheCheckpoint_HoldsItBack(string kind) => await Run(kind, wal =>
    {
        Write(wal, Log(1), Log(2), Proposed(3), Checkpoint(4));
        Assert.Equal(-1, wal.GetLastCheckpoint(P));
    });

    /// <summary>
    /// An application that commits in two phases has a prepared row in flight below almost every
    /// checkpoint. Each checkpoint then certifies the one before it, so compaction still follows.
    /// </summary>
    [Theory, MemberData(nameof(Stores))]
    public async Task WithARowAlwaysInFlight_TheCheckpointFollowsOneBehind(string kind) => await Run(kind, wal =>
    {
        Write(wal, Log(1), Proposed(2));
        Write(wal, Checkpoint(3));
        Assert.Equal(-1, wal.GetLastCheckpoint(P));

        Write(wal, Log(2), Proposed(4));
        Write(wal, Checkpoint(5));
        Assert.Equal(3, wal.GetLastCheckpoint(P));

        Write(wal, Log(4), Proposed(6));
        Write(wal, Checkpoint(7));
        Assert.Equal(5, wal.GetLastCheckpoint(P));
    });

    // ── The certificate of the Raft layer ─────────────────────────────────

    /// <summary>
    /// Entries through the application's durable floor are committed whatever their rows say, and the
    /// leader never sends them again. Without the certificate, one lost marker there would stop the
    /// last checkpoint, and compaction with it, for as long as the store lives.
    /// </summary>
    [Theory, MemberData(nameof(Stores))]
    public async Task ACertifiedRow_DoesNotHoldTheCheckpointBack(string kind) => await Run(kind, wal =>
    {
        Write(wal, Log(1), Log(2), Log(3), Proposed(4));
        wal.CertifyResolvedThrough(P, 4);
        Write(wal, Checkpoint(5));
        Assert.Equal(5, wal.GetLastCheckpoint(P));
    });

    [Theory, MemberData(nameof(Stores))]
    public async Task ACertificate_DoesNotStandInForAnAbsentRow(string kind) => await Run(kind, wal =>
    {
        Write(wal, Log(1), Log(2), Log(3));
        wal.CertifyResolvedThrough(P, 4);
        Write(wal, Checkpoint(5));
        Assert.Equal(-1, wal.GetLastCheckpoint(P));
    });

    /// <summary>A row written after a truncation is a new row, and the certificate was about the old one.</summary>
    [Theory, MemberData(nameof(Stores))]
    public async Task ATruncation_EndsTheCertificateAtTheCut(string kind) => await Run(kind, wal =>
    {
        Write(wal, Log(1), Log(2), Log(3), Proposed(4));
        wal.CertifyResolvedThrough(P, 4);
        Assert.Equal(RaftOperationStatus.Success, wal.TruncateLogsAfterAndGetMax(P, 3).Status);

        Write(wal, Proposed(4, term: 2));
        Write(wal, Log(5, RaftLogType.CommittedCheckpoint, term: 2));
        Assert.Equal(-1, wal.GetLastCheckpoint(P));
    });

    // ── The repair ────────────────────────────────────────────────────────

    /// <summary>The store returns to the last checkpoint it would hold if it had never been raised wrongly.</summary>
    [Theory, MemberData(nameof(Stores))]
    public async Task Repair_LowersACheckpointThatCoversAnUnresolvedRow(string kind) => await RunAsync(kind, (wal, reopen) =>
    {
        SeedWronglyRaisedCheckpoint(wal);

        // No checkpoint row and no compacted prefix below row 4: nothing is certified.
        Assert.Equal(-1, wal.RepairLastCheckpoint(P, -1));

        wal = reopen();
        Assert.Equal(-1, wal.GetLastCheckpoint(P));

        // The marker arrives, and the next checkpoint certifies the prefix.
        Write(wal, Log(4));
        Write(wal, Checkpoint(6));
        Assert.Equal(6, wal.GetLastCheckpoint(P));
        return Task.CompletedTask;
    });

    [Theory, MemberData(nameof(Stores))]
    public async Task Repair_LowersToTheCheckpointRowBelowTheUnresolvedRow(string kind) => await Run(kind, wal =>
    {
        SeedWronglyRaisedCheckpoint(wal);
        Write(wal, Checkpoint(2));
        Assert.Equal(2, wal.RepairLastCheckpoint(P, -1));
        Assert.Equal(2, wal.GetLastCheckpoint(P));
    });

    /// <summary>The compacted prefix stays certified: it was compacted under an earlier last checkpoint.</summary>
    [Theory, MemberData(nameof(Stores))]
    public async Task Repair_KeepsTheCompactedPrefix(string kind) => await Run(kind, wal =>
    {
        SeedWronglyRaisedCheckpoint(wal, firstRow: 3);
        Assert.Equal(2, wal.RepairLastCheckpoint(P, -1));
        Assert.Equal(2, wal.GetLastCheckpoint(P));
    });

    [Theory, MemberData(nameof(Stores))]
    public async Task Repair_LeavesACheckpointAlone_WhenTheApplicationHoldsTheRow(string kind) => await Run(kind, wal =>
    {
        SeedWronglyRaisedCheckpoint(wal);
        Assert.Equal(5, wal.RepairLastCheckpoint(P, 4));
        Assert.Equal(5, wal.GetLastCheckpoint(P));
    });

    [Theory, MemberData(nameof(Stores))]
    public async Task Repair_LeavesAResolvedStoreAlone(string kind) => await Run(kind, wal =>
    {
        Assert.Equal(-1, wal.RepairLastCheckpoint(P, -1));

        Write(wal, Log(1), Proposed(2), Log(3), Checkpoint(4));
        Write(wal, Log(2));
        Write(wal, Checkpoint(5));
        Write(wal, Proposed(6));
        Assert.Equal(5, wal.RepairLastCheckpoint(P, -1));
        Assert.Equal(5, wal.GetLastCheckpoint(P));
    });

    // ── The installed boundary ────────────────────────────────────────────

    /// <summary>
    /// A snapshot carries every entry through its boundary, so rows below it that never resolved here
    /// go with the install, and the boundary is not mistaken for a checkpoint that was raised wrongly.
    /// </summary>
    [Theory, MemberData(nameof(Stores))]
    public async Task AnInstalledBoundary_DropsTheUnresolvedRowsBelowIt(string kind) => await RunAsync(kind, (wal, reopen) =>
    {
        Write(wal, Log(1), Log(2), Proposed(3), Proposed(4), Log(5, RaftLogType.ProposedCheckpoint));
        Assert.Equal(RaftOperationStatus.Success, wal.InstallSnapshotBoundary(P, 8, 1, sync: true).Status);

        Assert.Equal([1, 2, 8], wal.ReadLogsRange(P, 0).Select(log => log.Id));

        wal = reopen();
        Assert.Equal(8, wal.RepairLastCheckpoint(P, -1));
        return Task.CompletedTask;
    });

    /// <summary>
    /// A store of an earlier release can hold an installed boundary with unresolved rows below it.
    /// The snapshot covers them, so that last checkpoint is right. The boundary carries no timestamp,
    /// which tells it from a checkpoint that a leader proposed.
    /// </summary>
    [Theory, MemberData(nameof(Stores))]
    public async Task Repair_TrustsAnInstalledBoundary(string kind) => await Run(kind, wal =>
    {
        Assert.Equal(RaftOperationStatus.Success, wal.InstallSnapshotBoundary(P, 5, 1, sync: true).Status);
        Write(wal, Log(3), Proposed(4));
        Assert.Equal(5, wal.RepairLastCheckpoint(P, -1));

        // An unresolved row above the boundary still counts, and the boundary is then the answer.
        Write(wal, Log(6), Log(7), Checkpoint(8));
        Assert.Equal(8, wal.GetLastCheckpoint(P));
        Write(wal, Proposed(7));
        if (wal.ReadLogsRange(P, 7, 1)[0].Type == RaftLogType.Proposed)
            Assert.Equal(5, wal.RepairLastCheckpoint(P, -1));
    });

    // ── The restore ───────────────────────────────────────────────────────

    private sealed class FixedFloor(long floor) : IApplicationDurabilityProvider
    {
        public long GetDurablyAppliedIndex(int partitionId) => floor;
    }

    private static async Task<(RaftWriteAhead Ahead, List<long> Delivered, Func<Task> Close)> RestoreAsync(IWAL wal, long? floor)
    {
        RaftConfiguration config = new()
        {
            Host = "localhost",
            Port = 9001,
            InitialPartitions = 0,
            ApplicationDurabilityProvider = floor is null ? null : new FixedFloor(floor.Value),
        };

        RaftManager manager = new(
            config, new StaticDiscovery([]), wal, new InMemoryCommunication(), new HybridLogicalClock(), NullLogger<IRaft>.Instance);

        ConcurrentDictionary<long, bool> delivered = new();
        manager.OnLogRestored += (_, log) =>
        {
            delivered[log.Id] = true;
            return Task.FromResult(true);
        };

        ((FairReadScheduler)manager.ReadScheduler).Start();
        ((FairWalScheduler)manager.WalScheduler).Start();

        // The partition restores on its own too, so the delivered ids are read as a set.
        RaftPartition partition = new(manager, wal, P, startRange: 0, endRange: 0, NullLogger<IRaft>.Instance);
        RaftWriteAhead ahead = new(manager, _ => { }, partition, wal);
        await ahead.CompleteRestoreAsync(await ahead.LoadRestoreLogsAsync());

        return (ahead, delivered.Keys.Order().ToList(), () =>
        {
            partition.Dispose();
            manager.Dispose();
            return Task.CompletedTask;
        });
    }

    /// <summary>
    /// The restart that lost the entry: the commit index must stop below the unresolved row, so that
    /// the leader sends it again. Row 4 is present, so presence still covers the whole log and the
    /// node keeps its place in an election.
    /// </summary>
    [Theory]
    [InlineData("rocksdb", 1, null)]
    [InlineData("sqlite", 1, null)]
    [InlineData("inmemory", 1, null)]
    [InlineData("rocksdb", 3, null)]
    [InlineData("sqlite", 3, null)]
    [InlineData("inmemory", 3, null)]
    [InlineData("rocksdb", 1, 2L)]
    [InlineData("sqlite", 1, 2L)]
    [InlineData("inmemory", 1, 2L)]
    public async Task Restore_DoesNotCommitARowUnderAWronglyRaisedCheckpoint(string kind, long firstRow, long? floor) =>
        await RunAsync(kind, async (wal, reopen) =>
        {
            SeedWronglyRaisedCheckpoint(wal, firstRow);
            wal = reopen();

            (RaftWriteAhead ahead, List<long> delivered, Func<Task> close) = await RestoreAsync(wal, floor);
            try
            {
                Assert.Equal(3, ahead.GetCommitIndex());
                Assert.Equal(5, ahead.GetPresentIndex());
                Assert.Contains(3, delivered);
                Assert.DoesNotContain(4, delivered);
            }
            finally
            {
                await close();
            }
        });

    /// <summary>
    /// The application already holds row 4, so nothing is lost: the checkpoint stands, and a later one
    /// rises over the row although its marker never arrives.
    /// </summary>
    [Theory, MemberData(nameof(Stores))]
    public async Task Restore_TrustsARowThatTheApplicationHolds(string kind) => await RunAsync(kind, async (wal, reopen) =>
    {
        Write(wal, Log(1), Log(2), Log(3), Proposed(4), Log(5));
        wal = reopen();

        (RaftWriteAhead ahead, _, Func<Task> close) = await RestoreAsync(wal, floor: 5);
        try
        {
            Assert.Equal(5, ahead.GetCommitIndex());

            Write(wal, Checkpoint(6));
            Assert.Equal(6, wal.GetLastCheckpoint(P));
        }
        finally
        {
            await close();
        }
    });
}
