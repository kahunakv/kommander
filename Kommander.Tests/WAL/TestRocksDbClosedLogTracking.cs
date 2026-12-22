using Kommander.Data;
using Kommander.WAL;
using Microsoft.Extensions.Logging.Abstractions;
using RocksDbSharp;

namespace Kommander.Tests.WAL;

/// <summary>
/// The MANIFEST record of an older write-ahead log: what it costs and what it protects.
///
/// <para>When a shard memtable fills, RocksDB starts a new log. The older log stays on disk until its
/// rows are in an SST, and with a merge quorum of two memtables that is one whole memtable later.
/// <see cref="RocksDbWAL"/> tells the engine to record the synced size of the older log in the
/// MANIFEST. One record for each log is sufficient. RocksDB keeps the log in its sync list by default,
/// and then every synced write records the log again and syncs the MANIFEST again. About half of all
/// log bytes went to disk with that third sync, and a Raft round took 1.7 times as long.</para>
///
/// <para>The tests count the bytes that the MANIFEST gains, because the record and its sync always
/// occur together. The damage tests are the other half: the engine must still refuse an older log that
/// is short or missing after it dropped that log from the sync list.</para>
/// </summary>
public sealed class TestRocksDbClosedLogTracking
{
    private const int Partition = 1;

    private const int LargeRow = 16 * 1024;

    private const int SmallRow = 128;

    /// <summary>
    /// The defect: each synced write recorded each older log again. The first synced write after a new
    /// log starts records the older logs, so the writes after it must add nothing to the MANIFEST.
    /// </summary>
    [Theory]
    [InlineData(1)]
    [InlineData(2)]
    public void SyncedWrites_WhileOlderLogsAreOpen_DoNotWriteTheManifestAgain(int olderLogs)
    {
        string path = CreateTempPath();
        try
        {
            using RocksDbWAL wal = new(path, "wal", NullLogger<IRaft>.Instance, syncWrites: true, tuning: Tuning(olderLogs));

            long lastId = FillUntilOlderLogs(wal, path, olderLogs);
            lastId = WriteSyncedRows(wal, lastId + 1, 1, SmallRow);

            string[] logsBefore = LogNames(path);
            long manifestBefore = ManifestBytes(path);

            WriteSyncedRows(wal, lastId + 1, 25, SmallRow);

            // The older logs stayed open for the whole measurement; without them it proves nothing.
            Assert.Equal(logsBefore, LogNames(path));
            Assert.Equal(olderLogs + 1, logsBefore.Length);

            Assert.Equal(manifestBefore, ManifestBytes(path));
        }
        finally
        {
            DeleteTempPath(path);
        }
    }

    /// <summary>
    /// The older log must stay protected after the engine dropped it from the sync list. A cut of one
    /// byte is sufficient: the MANIFEST holds the full synced size of the log.
    /// </summary>
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public void DamagedOlderLog_FailsTheOpen(bool deleted)
    {
        string path = CreateTempPath();
        try
        {
            using (RocksDbWAL wal = new(path, "wal", NullLogger<IRaft>.Instance, syncWrites: true, tuning: Tuning(olderLogs: 1)))
            {
                long lastId = FillUntilOlderLogs(wal, path, olderLogs: 1);
                WriteSyncedRows(wal, lastId + 1, 10, SmallRow);
            }

            string olderLog = Path.Combine(path, "wal", LogNames(path)[0]);

            if (deleted)
            {
                File.Delete(olderLog);
            }
            else
            {
                using FileStream stream = File.Open(olderLog, FileMode.Open, FileAccess.Write);
                stream.SetLength(stream.Length - 1);
            }

            RocksDbException error = Assert.Throws<RocksDbException>(
                () => new RocksDbWAL(path, "wal", NullLogger<IRaft>.Instance, syncWrites: true));

            Assert.StartsWith("Corruption", error.Message);
            Assert.Contains(deleted ? "Missing WAL" : "Size mismatch", error.Message);
        }
        finally
        {
            DeleteTempPath(path);
        }
    }

    /// <summary>The control for the damage tests: the same directory without damage replays both logs.</summary>
    [Fact]
    public void UndamagedOlderLog_ReplaysEveryRow()
    {
        string path = CreateTempPath();
        try
        {
            long lastId;
            using (RocksDbWAL wal = new(path, "wal", NullLogger<IRaft>.Instance, syncWrites: true, tuning: Tuning(olderLogs: 1)))
            {
                lastId = FillUntilOlderLogs(wal, path, olderLogs: 1);
                lastId = WriteSyncedRows(wal, lastId + 1, 10, SmallRow);
            }

            using RocksDbWAL reopened = new(path, "wal", NullLogger<IRaft>.Instance, syncWrites: true);

            AssertHoldsEveryRow(reopened, lastId);
        }
        finally
        {
            DeleteTempPath(path);
        }
    }

    /// <summary>
    /// The engine option behind the fix lets a checkpoint link an older log that is still open for
    /// write. The checkpoint must hold every row, and the source engine must continue to accept writes.
    /// </summary>
    [Fact]
    public void Checkpoint_WhileAnOlderLogIsOpen_HoldsEveryRow()
    {
        string path = CreateTempPath();
        string copy = CreateTempPath();
        try
        {
            using RocksDbWAL wal = new(path, "wal", NullLogger<IRaft>.Instance, syncWrites: true, tuning: Tuning(olderLogs: 1));

            long lastId = FillUntilOlderLogs(wal, path, olderLogs: 1);
            lastId = WriteSyncedRows(wal, lastId + 1, 10, SmallRow);

            wal.CreateCheckpointForTesting(Path.Combine(copy, "wal"));

            Assert.Equal(2, LogNames(path).Length);
            Assert.Equal(LogNames(path), LogNames(copy));

            using (RocksDbWAL checkpoint = new(copy, "wal", NullLogger<IRaft>.Instance, syncWrites: true))
                AssertHoldsEveryRow(checkpoint, lastId);

            lastId = WriteSyncedRows(wal, lastId + 1, 10, SmallRow);
            AssertHoldsEveryRow(wal, lastId);
        }
        finally
        {
            DeleteTempPath(path);
            DeleteTempPath(copy);
        }
    }

    /// <summary>
    /// Concurrent synced writers on one shard while the engine starts new logs and flushes old ones.
    /// The synced writes and the background flushes both remove logs from the sync list, so this test
    /// runs them against each other. Every acknowledged row must be there after a reopen.
    /// </summary>
    [Fact]
    public async Task ConcurrentSyncedWriters_AcrossManyLogs_LoseNothing()
    {
        // All four partitions map to shard 1, so they fill the same memtable.
        int[] partitions = [1, 9, 17, 25];
        const int rowsPerPartition = 150;

        string path = CreateTempPath();
        try
        {
            using (RocksDbWAL wal = new(path, "wal", NullLogger<IRaft>.Instance, syncWrites: true, tuning: Tuning(olderLogs: 1)))
            {
                string firstLog = LogNames(path)[0];

                await Task.WhenAll(partitions.Select(partition => Task.Run(
                    () => WriteSyncedRows(wal, 1, rowsPerPartition, LargeRow / 2, partition),
                    TestContext.Current.CancellationToken)));

                // The engine started new logs, and flushes made the first one obsolete.
                Assert.DoesNotContain(firstLog, LogNames(path));
                Assert.Null(wal.FailStopReason);
            }

            using RocksDbWAL reopened = new(path, "wal", NullLogger<IRaft>.Instance, syncWrites: true);

            foreach (int partition in partitions)
                AssertHoldsEveryRow(reopened, rowsPerPartition, partition);
        }
        finally
        {
            DeleteTempPath(path);
        }
    }

    // ── Scaffolding ────────────────────────────────────────────────────────────────────────

    /// <summary>
    /// Small memtables with a merge quorum one above the number of older logs, so no flush starts and
    /// the older logs stay open. The quorum also keeps the scheduled metadata flush out of the test:
    /// that flush starts at one full flush unit and writes the MANIFEST for its own reasons.
    /// </summary>
    private static RocksDbWalTuning Tuning(int olderLogs) => new()
    {
        ShardWriteBufferSizeBytes = 256 * 1024,
        ShardMinWriteBufferNumberToMerge = olderLogs + 1,
        ShardMaxWriteBufferNumber = olderLogs + 3
    };

    /// <summary>Writes large synced rows until the engine holds the given number of older logs.</summary>
    private static long FillUntilOlderLogs(RocksDbWAL wal, string path, int olderLogs)
    {
        long id = 0;
        while (LogNames(path).Length <= olderLogs)
        {
            id = WriteSyncedRows(wal, id + 1, 1, LargeRow);
            Assert.True(id < 200, "the memtable never filled; the test did not produce an older log");
        }

        return id;
    }

    /// <summary>One synced batch for each row. Returns the last id.</summary>
    private static long WriteSyncedRows(RocksDbWAL wal, long from, int count, int payload, int partition = Partition)
    {
        for (long id = from; id < from + count; id++)
        {
            RaftLog row = new() { Id = id, Term = 1, Type = RaftLogType.Proposed, LogType = "log-tracking", LogData = new byte[payload] };
            Assert.Equal(RaftOperationStatus.Success, wal.Write([(partition, [row])]));
        }

        return from + count - 1;
    }

    private static void AssertHoldsEveryRow(RocksDbWAL wal, long lastId, int partition = Partition)
    {
        Assert.Null(wal.FailStopReason);
        Assert.Null(((IWAL)wal).GetLostSyncedWritesReason(partition));
        Assert.Equal(Enumerable.Range(1, (int)lastId).Select(i => (long)i), wal.ReadLogs(partition).Select(l => l.Id));
    }

    /// <summary>The write-ahead logs on disk, oldest first.</summary>
    private static string[] LogNames(string path) =>
        new DirectoryInfo(Path.Combine(path, "wal")).GetFiles("*.log").Select(f => f.Name).Order(StringComparer.Ordinal).ToArray();

    private static long ManifestBytes(string path)
    {
        long total = 0;
        foreach (FileInfo file in new DirectoryInfo(Path.Combine(path, "wal")).GetFiles("MANIFEST-*"))
        {
            file.Refresh();
            total += file.Length;
        }

        return total;
    }

    private static string CreateTempPath()
    {
        string path = Path.Combine(Path.GetTempPath(), $"kommander-log-tracking-{Guid.NewGuid():N}");
        Directory.CreateDirectory(path);
        return path;
    }

    private static void DeleteTempPath(string path)
    {
        try { if (Directory.Exists(path)) Directory.Delete(path, recursive: true); }
        catch { /* best-effort */ }
    }
}
