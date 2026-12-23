using Kommander.Data;
using Kommander.WAL;
using Microsoft.Extensions.Logging.Abstractions;
using RocksDbSharp;

namespace Kommander.Tests.WAL;

/// <summary>
/// The reuse of write-ahead log files (<see cref="RocksDbWalTuning.RecycledLogFiles"/>): what it buys,
/// and what an open does with a log file that has old records after its last new one.
///
/// <para>The reuse needs point-in-time recovery, which stops at damage and opens, where the strict mode
/// fails the open. So the tests have three parts. A crash image of a reused log must open healthy with
/// every row. Damage to a synced record must always be reported: by the persisted verdict of the sync
/// ledger, or by a failed open, and never by nothing. And the reuse must stay off where no ledger can
/// report damage.</para>
///
/// <para>A crash image is a copy of the engine directory that is made while the engine is open. RocksDB
/// gives each record to the operating system as it appends it, so the copy holds what a killed process
/// leaves. A clean close would not do: it cuts the old records off the end of the log.</para>
/// </summary>
public sealed class TestRocksDbLogReuse
{
    private const int Partition = 1;

    private const int BlockSize = 32 * 1024;

    // ── What the reuse buys ─────────────────────────────────────────────────────────────────

    /// <summary>
    /// The purpose of the feature: a synced append to a reused log writes inside the file, so the file
    /// does not grow and the sync has no metadata to commit. The control shows that it grows without
    /// the reuse.
    /// </summary>
    [Theory]
    [InlineData(4)]
    [InlineData(0)]
    public void SyncedAppend_GrowsTheLogFile_OnlyWithoutReuse(int recycledLogFiles)
    {
        string path = CreateTempPath();
        try
        {
            using RocksDbWAL wal = Open(path, recycledLogFiles);
            long lastId = WriteThroughSeveralLogs(wal, path, expectReuse: recycledLogFiles > 0);

            long before = new FileInfo(NewestLog(path)).Length;
            string log = NewestLog(path);
            WriteSyncedRows(wal, lastId + 1, 5, payload: 512);

            Assert.Equal(log, NewestLog(path));
            long after = new FileInfo(log).Length;

            if (recycledLogFiles > 0)
                Assert.Equal(before, after);
            else
                Assert.True(after > before, $"the log stayed at {before} bytes over five appends without reuse");
        }
        finally
        {
            DeleteTempPath(path);
        }
    }

    [Fact]
    public void NegativeCount_IsRefused()
    {
        string path = CreateTempPath();
        try
        {
            Assert.Throws<ArgumentOutOfRangeException>(() => Open(path, recycledLogFiles: -1));
        }
        finally
        {
            DeleteTempPath(path);
        }
    }

    // ── A crash is not damage ───────────────────────────────────────────────────────────────

    /// <summary>
    /// The old records at the end of a reused log are not damage. The image opens healthy with every
    /// row, with the reuse on and also with it off, which is what a change of the setting or an older
    /// version of this library does.
    /// </summary>
    [Theory]
    [InlineData(4)]
    [InlineData(0)]
    public void CrashImageOfAReusedLog_ReplaysEveryRow_AndIsHealthy(int reopenWith)
    {
        string path = CreateTempPath();
        string image = CreateTempPath();
        try
        {
            long lastId;
            using (RocksDbWAL wal = Open(path, recycledLogFiles: 4))
            {
                lastId = WriteThroughSeveralLogs(wal, path, expectReuse: true);
                lastId = WriteSyncedRows(wal, lastId + 1, 5, payload: 512);
                CopyEngine(path, image);
            }

            // The close cut the live log to its new records, so the image is longer: it has old ones.
            Assert.True(new FileInfo(NewestLog(image)).Length > new FileInfo(NewestLog(path)).Length,
                "the live log of the image has no old records; the test proves nothing");

            using RocksDbWAL reopened = Open(image, reopenWith);

            Assert.Equal(reopenWith > 0, reopened.ReusesLogFiles);
            AssertHealthyWithEveryRow(reopened, lastId);
            WriteSyncedRows(reopened, lastId + 1, 5, payload: 512);
            AssertHealthyWithEveryRow(reopened, lastId + 5);
        }
        finally
        {
            DeleteTempPath(path);
            DeleteTempPath(image);
        }
    }

    /// <summary>
    /// A record that was never synced and is torn inside a reused log: the bytes after the tear are old
    /// records, not the end of the file. The ledger did not attest the record, so this is healthy.
    /// </summary>
    [Fact]
    public void TornUnsyncedRecordInAReusedLog_IsHealthy()
    {
        string path = CreateTempPath();
        string image = CreateTempPath();
        try
        {
            long lastId;
            byte[] marker = Guid.NewGuid().ToByteArray();
            using (RocksDbWAL wal = Open(path, recycledLogFiles: 4))
            {
                lastId = WriteThroughSeveralLogs(wal, path, expectReuse: true);
                lastId = WriteSyncedRows(wal, lastId + 1, 5, payload: 512);
                Assert.Equal(RaftOperationStatus.Success, wal.Write([(Partition, [Row(lastId + 1, marker)])], sync: false));
                CopyEngine(path, image);
            }

            FlipByteAt(NewestLog(image), IndexOf(NewestLog(image), marker));

            using RocksDbWAL reopened = Open(image, recycledLogFiles: 4);

            AssertHealthyWithEveryRow(reopened, lastId);
        }
        finally
        {
            DeleteTempPath(path);
            DeleteTempPath(image);
        }
    }

    // ── Damage is always reported ───────────────────────────────────────────────────────────

    /// <summary>
    /// A damaged synced record in the middle of a reused live log. The replay stops there and the open
    /// succeeds, so the ledger must report it: the rows before the damage survive, every partition has
    /// the verdict, and the engine accepts the writes that a leader's repair needs.
    /// </summary>
    [Fact]
    public void DamagedRecordInAReusedLiveLog_RecordsTheVerdict_AndKeepsTheRowsBeforeIt()
    {
        string path = CreateTempPath();
        string image = CreateTempPath();
        try
        {
            long damagedId;
            byte[] marker = Guid.NewGuid().ToByteArray();
            using (RocksDbWAL wal = Open(path, recycledLogFiles: 4))
            {
                long lastId = WriteThroughSeveralLogs(wal, path, expectReuse: true);
                damagedId = WriteSyncedRows(wal, lastId + 1, 3, payload: 512) + 1;
                Assert.Equal(RaftOperationStatus.Success, wal.Write([(Partition, [Row(damagedId, marker)])]));
                WriteSyncedRows(wal, damagedId + 1, 3, payload: 512);
                CopyEngine(path, image);
            }

            FlipByteAt(NewestLog(image), IndexOf(NewestLog(image), marker));

            using RocksDbWAL reopened = Open(image, recycledLogFiles: 4);

            Assert.Equal(Ids(1, damagedId - 1), reopened.ReadLogs(Partition).Select(l => l.Id));
            Assert.Null(reopened.FailStopReason);
            Assert.Contains("lost synced writes", ((IWAL)reopened).GetLostSyncedWritesReason(Partition));
            Assert.Contains("lost synced writes", ((IWAL)reopened).GetLostSyncedWritesReason(Partition + 1));

            WriteSyncedRows(reopened, damagedId, 5, payload: 512);
            Assert.Equal(Ids(1, damagedId + 4), reopened.ReadLogs(Partition).Select(l => l.Id));
        }
        finally
        {
            DeleteTempPath(path);
            DeleteTempPath(image);
        }
    }

    /// <summary>
    /// The case that the engine's sequence number cannot show, in both recovery modes. A blank region
    /// hides whole records and ends where a block starts with a whole record. The RocksDB reader skips
    /// it with no report and replays the rest, so the newest row is there and rows in the middle are
    /// gone. Only the gap in the sequence numbers shows it (<see cref="RocksDbReplayWitness"/>).
    /// </summary>
    [Theory]
    [InlineData(4, false)]
    [InlineData(0, false)]
    [InlineData(4, true)]
    [InlineData(0, true)]
    public void BlankRegionThatTheReplaySkips_RecordsTheVerdict(int recycledLogFiles, bool atTheStart)
    {
        string path = CreateTempPath();
        try
        {
            long lastId;
            using (RocksDbWAL wal = Open(path, recycledLogFiles, shardMemtableBytes: 8 * 1024 * 1024))
                lastId = WriteRowsAlignedToBlocks(wal, path, blocks: 12);

            string log = NewestLog(path);
            BlankABlockBetweenWholeRecords(log, atTheStart);

            using RocksDbWAL reopened = Open(path, recycledLogFiles);

            // The hole is real: the newest row survived, and rows before it did not.
            long[] ids = reopened.ReadLogs(Partition).Select(l => l.Id).ToArray();
            Assert.Equal(lastId, ids[^1]);
            Assert.True(ids.Length < lastId, "the blank region hid no row; the fault was not reproduced");

            string reason = Assert.IsType<string>(((IWAL)reopened).GetLostSyncedWritesReason(Partition));
            Assert.Contains(atTheStart ? "starts with a blank region" : "a damaged region hides sequences", reason);
            Assert.Null(reopened.FailStopReason);
        }
        finally
        {
            DeleteTempPath(path);
        }
    }

    /// <summary>
    /// The MANIFEST check of a closed log must hold when that log is a reused file, whose size can be
    /// larger than its content. A cut of one byte of content, or a missing file, still fails the open.
    /// </summary>
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public void DamagedOlderLogThatIsAReusedFile_FailsTheOpen(bool deleted)
    {
        string path = CreateTempPath();
        try
        {
            (string olderLog, _) = WriteUntilTheOlderLogIsAReusedFileInUse(path);

            if (deleted)
            {
                File.Delete(olderLog);
            }
            else
            {
                using FileStream stream = File.Open(olderLog, FileMode.Open, FileAccess.Write);
                stream.SetLength(stream.Length - 1);
            }

            RocksDbException error = Assert.Throws<RocksDbException>(() => Open(path, recycledLogFiles: 4));
            Assert.Contains(deleted ? "Missing WAL" : "Size mismatch", error.Message);
        }
        finally
        {
            DeleteTempPath(path);
        }
    }

    /// <summary>
    /// The oldest log that the engine must replay has its full size but no readable record, and the
    /// reader reports nothing: the log is blank, or its first record has the number of another log,
    /// which looks like the old content of a reused file. The replay then begins in the next log, so no
    /// record before the hole exists and the sequence numbers have no visible gap.
    /// </summary>
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public void OldestLogThatTheReplaySkips_IsReported(bool foreignNumber)
    {
        string path = CreateTempPath();
        try
        {
            (string olderLog, long lastId) = WriteUntilTheOlderLogIsAReusedFileInUse(path);

            using (FileStream stream = File.Open(olderLog, FileMode.Open, FileAccess.ReadWrite))
            {
                if (foreignNumber)
                {
                    // The reusable record format has the log number after the 7 common header bytes.
                    stream.Position = 6;
                    Assert.InRange(stream.ReadByte(), 5, 8);
                    stream.WriteByte((byte)(FileNumber(olderLog) - 1));
                }
                else
                {
                    stream.Write(new byte[stream.Length]);
                }
            }

            using RocksDbWAL reopened = Open(path, recycledLogFiles: 4);

            Assert.True(reopened.ReadLogs(Partition).Count < lastId, "the engine did not need the older log; the fault was not reproduced");
            Assert.Contains("lost synced writes", ((IWAL)reopened).GetLostSyncedWritesReason(Partition));
            Assert.Null(reopened.FailStopReason);
        }
        finally
        {
            DeleteTempPath(path);
        }
    }

    /// <summary>
    /// The rule behind all of the above, on random crash images with random damage: a synced row that is
    /// gone is always reported, and an image with every synced row is never reported as a loss, unless
    /// the damage hit an unsynced record or old bytes. The seeds are fixed; the point at which the
    /// engine flushes is not, so each run also covers a slightly different file layout.
    /// </summary>
    [Fact]
    public void RandomDamageOfACrashImage_IsNeverSilent()
    {
        int reported = 0, healthy = 0;

        for (int seed = 1; seed <= 40; seed++)
        {
            Random random = new(seed);
            string path = CreateTempPath();
            string image = CreateTempPath();
            try
            {
                long synced;
                using (RocksDbWAL wal = Open(path, recycledLogFiles: 4, mergeQuorum: 1 + seed % 2))
                {
                    int rows = random.Next(20, 160);
                    int size = random.Next(2) == 0 ? random.Next(40, 400) : random.Next(2000, 9000);
                    for (long id = 1; id < rows; id++)
                        Assert.Equal(RaftOperationStatus.Success, wal.Write([(Partition, [Row(id, RandomBytes(random, random.Next(size / 2, size * 2)))])], sync: random.Next(10) == 0));

                    // A sync covers every record before it, so this one makes all of them durable.
                    WriteSyncedRows(wal, rows, 1, size);
                    synced = rows;

                    int unsynced = random.Next(4);
                    for (int i = 1; i <= unsynced; i++)
                        Assert.Equal(RaftOperationStatus.Success, wal.Write([(Partition, [Row(synced + i, RandomBytes(random, size))])], sync: false));

                    CopyEngine(path, image);
                }

                string kind = DamageALog(image, random);

                RocksDbWAL reopened;
                try
                {
                    reopened = Open(image, recycledLogFiles: 4);
                }
                catch (RocksDbException error) when (error.Message.StartsWith("Corruption", StringComparison.Ordinal))
                {
                    Assert.True(kind != "none", $"seed {seed}: an image with no damage did not open: {error.Message}");
                    reported++;
                    continue;
                }

                using (reopened)
                {
                    HashSet<long> present = reopened.ReadLogs(Partition).Select(l => l.Id).ToHashSet();
                    long missing = Ids(1, synced).Count(id => !present.Contains(id));
                    string? verdict = ((IWAL)reopened).GetLostSyncedWritesReason(Partition);

                    if (missing > 0)
                        Assert.True(verdict is not null, $"seed {seed}: {kind} lost {missing} of {synced} synced rows and the open reported nothing");
                    else if (kind == "none")
                        Assert.True(verdict is null, $"seed {seed}: an image with no damage was reported as a loss: {verdict}");

                    if (verdict is null) healthy++; else reported++;
                }
            }
            finally
            {
                DeleteTempPath(path);
                DeleteTempPath(image);
            }
        }

        // Both outcomes occurred, so neither half of the rule passed for lack of cases.
        Assert.True(reported >= 5 && healthy >= 5, $"reported {reported}, healthy {healthy}");
    }

    // ── Where the reuse stays off ───────────────────────────────────────────────────────────

    /// <summary>
    /// A directory from before the sync ledger, or one whose ledger is gone: nothing could report what a
    /// point-in-time replay skips. So the open uses the strict mode, which refuses damage, and the
    /// ledger that this open creates lets the next one reuse logs.
    /// </summary>
    [Fact]
    public void LogsWithoutALedger_OpenInTheStrictModeOnce()
    {
        string path = CreateTempPath();
        string damaged = CreateTempPath();
        try
        {
            byte[] marker = Guid.NewGuid().ToByteArray();
            using (RocksDbWAL wal = Open(path, recycledLogFiles: 0))
            {
                WriteSyncedRows(wal, 1, 5, payload: 512);
                Assert.Equal(RaftOperationStatus.Success, wal.Write([(Partition, [Row(6, marker)])]));
                WriteSyncedRows(wal, 7, 4, payload: 512);
            }

            File.Delete(Path.Combine(path, "wal", RocksDbSyncLedger.FileName));
            CopyEngine(path, damaged);
            FlipByteAt(NewestLog(damaged), IndexOf(NewestLog(damaged), marker));

            RocksDbException error = Assert.Throws<RocksDbException>(() => Open(damaged, recycledLogFiles: 4));
            Assert.StartsWith("Corruption", error.Message);

            using (RocksDbWAL first = Open(path, recycledLogFiles: 4))
            {
                Assert.False(first.ReusesLogFiles);
                AssertHealthyWithEveryRow(first, 10);
            }

            using RocksDbWAL second = Open(path, recycledLogFiles: 4);
            Assert.True(second.ReusesLogFiles);
            AssertHealthyWithEveryRow(second, 10);
        }
        finally
        {
            DeleteTempPath(path);
            DeleteTempPath(damaged);
        }
    }

    /// <summary>With <c>syncWrites</c> off the ledger attests nothing, so the reuse must not apply.</summary>
    [Fact]
    public void SyncWritesOff_DoesNotReuseLogs()
    {
        string path = CreateTempPath();
        try
        {
            using RocksDbWAL wal = new(path, "wal", NullLogger<IRaft>.Instance, syncWrites: false, tuning: Tuning(recycledLogFiles: 4));
            Assert.False(wal.ReusesLogFiles);
        }
        finally
        {
            DeleteTempPath(path);
        }
    }

    // ── Scaffolding ────────────────────────────────────────────────────────────────────────

    private static RocksDbWalTuning Tuning(int recycledLogFiles, int mergeQuorum = 1, long shardMemtableBytes = 256 * 1024) => new()
    {
        ShardWriteBufferSizeBytes = shardMemtableBytes,
        ShardMinWriteBufferNumberToMerge = mergeQuorum,
        ShardMaxWriteBufferNumber = mergeQuorum + 2,
        RecycledLogFiles = recycledLogFiles
    };

    private static RocksDbWAL Open(string path, int recycledLogFiles, int mergeQuorum = 1, long shardMemtableBytes = 256 * 1024) =>
        new(path, "wal", NullLogger<IRaft>.Instance, syncWrites: true, tuning: Tuning(recycledLogFiles, mergeQuorum, shardMemtableBytes));

    /// <summary>
    /// Writes until the live log is the third one or later, and with the reuse on, until it is a reused
    /// file. Ends right after a new log started, so there is room in it for the rows of the test.
    /// </summary>
    private static long WriteThroughSeveralLogs(RocksDbWAL wal, string path, bool expectReuse)
    {
        LogTracker logs = new(path);
        long id = 0;

        while (!logs.JustStarted || logs.Started < 3 || (expectReuse && !logs.IsReused(logs.Live)))
        {
            id = WriteSyncedRows(wal, id + 1, 1, payload: 8 * 1024);
            logs.Observe();
            Assert.True(id < 2000, "the engine reused no log file");
        }

        return id;
    }

    /// <summary>
    /// Writes rows whose log records fill each 32 KB block of the log exactly, so that every block
    /// starts with a whole record. The size of a record is not known beforehand (ids and watermarks have
    /// a variable width), so each row corrects the offset that the row before it left.
    /// </summary>
    private static long WriteRowsAlignedToBlocks(RocksDbWAL wal, string path, int blocks)
    {
        const int stride = 4096;
        string log = NewestLog(path);
        long overhead = 200;
        long id = 0;

        while (true)
        {
            long before = new FileInfo(log).Length;
            if (before >= (long)blocks * BlockSize)
                return id;

            long target = (before / stride + 1) * stride;
            if (target - before <= overhead + 64)
                target += stride;

            int payload = (int)(target - before - overhead);
            id = WriteSyncedRows(wal, id + 1, 1, payload);
            overhead = new FileInfo(log).Length - before - payload;
        }
    }

    /// <summary>Writes zeros over one block that starts with a whole record and is followed by such a block.</summary>
    private static void BlankABlockBetweenWholeRecords(string log, bool atTheStart)
    {
        using FileStream stream = File.Open(log, FileMode.Open, FileAccess.ReadWrite);

        bool StartsWithAWholeRecord(long block)
        {
            stream.Position = block * BlockSize + 6;
            return stream.ReadByte() is 1 or 5; // a full record, in the old format or the reusable one
        }

        long last = stream.Length / BlockSize - 1;
        for (long block = atTheStart ? 0 : 2; block < last; block++)
        {
            if (StartsWithAWholeRecord(block) && StartsWithAWholeRecord(block + 1))
            {
                stream.Position = block * BlockSize;
                stream.Write(new byte[BlockSize]);
                return;
            }

            Assert.False(atTheStart, "the second block does not start with a whole record");
        }

        Assert.Fail("no two adjacent blocks start with a whole record");
    }

    /// <summary>Damages one log of the image and says how. "none" leaves the image as the crash left it.</summary>
    private static string DamageALog(string image, Random random)
    {
        string[] logs = LogNames(image);
        string log = random.Next(3) == 0 ? logs[random.Next(logs.Length)] : logs[^1];

        using FileStream stream = File.Open(log, FileMode.Open, FileAccess.ReadWrite);
        if (stream.Length == 0)
            return "none";

        // Half of the damage goes to the front of the file, because the rest is often only old records.
        long at = random.NextInt64(random.Next(2) == 0 ? stream.Length : Math.Max(1, stream.Length / 8));

        switch (random.Next(5))
        {
            case 0:
                return "none";
            case 1:
                stream.Position = at;
                int b = stream.ReadByte();
                stream.Position = at;
                stream.WriteByte((byte)(b ^ (1 << random.Next(8))));
                return $"one flipped bit at {at}";
            case 2:
                stream.SetLength(at);
                return $"a cut at {at}";
            case 3:
                at = at / 512 * 512;
                stream.Position = at;
                stream.Write(new byte[Math.Min(512 << random.Next(8), stream.Length - at)]);
                return $"zeros at {at}";
            default:
                at = at / 4096 * 4096;
                stream.Position = at;
                stream.Write(RandomBytes(random, (int)Math.Min(4096 << random.Next(4), stream.Length - at)));
                return $"garbage at {at}";
        }
    }

    private static long WriteSyncedRows(RocksDbWAL wal, long from, int count, int payload)
    {
        // Random bytes, so that the old records of a reused file are not zeros by accident.
        Random random = new((int)from);
        for (long id = from; id < from + count; id++)
            Assert.Equal(RaftOperationStatus.Success, wal.Write([(Partition, [Row(id, RandomBytes(random, payload))])]));

        return from + count - 1;
    }

    private static RaftLog Row(long id, byte[] data) =>
        new() { Id = id, Term = 1, Type = RaftLogType.Proposed, LogType = "log-reuse", LogData = data };

    private static byte[] RandomBytes(Random random, int length)
    {
        byte[] bytes = new byte[length];
        random.NextBytes(bytes);
        return bytes;
    }

    private static IEnumerable<long> Ids(long from, long to) => Enumerable.Range((int)from, (int)(to - from + 1)).Select(i => (long)i);

    private static void AssertHealthyWithEveryRow(RocksDbWAL wal, long lastId)
    {
        Assert.Null(wal.FailStopReason);
        Assert.Null(((IWAL)wal).GetLostSyncedWritesReason(Partition));
        Assert.Equal(Ids(1, lastId), wal.ReadLogs(Partition).Select(l => l.Id));
    }

    /// <summary>The write-ahead logs on disk, oldest first. Files kept for reuse still have their old number.</summary>
    private static string[] LogNames(string path) =>
        Directory.GetFiles(Path.Combine(path, "wal"), "*.log").Order(StringComparer.Ordinal).ToArray();

    private static string NewestLog(string path) => LogNames(path)[^1];

    /// <summary>
    /// Leaves a closed engine whose second newest log is a reused file that the next open must replay.
    /// Returns that log and the last row.
    /// </summary>
    private static (string OlderLog, long LastId) WriteUntilTheOlderLogIsAReusedFileInUse(string path)
    {
        using RocksDbWAL wal = Open(path, recycledLogFiles: 4, mergeQuorum: 2);

        LogTracker logs = new(path);
        long id = 0;
        while (!OlderLogIsAReusedFileInUse())
        {
            id = WriteSyncedRows(wal, id + 1, 1, payload: 8 * 1024);
            logs.Observe();
            Assert.True(id < 2000, "no reused file became an older log");
        }

        return (logs.Previous!, WriteSyncedRows(wal, id + 1, 3, payload: 512));

        // A flush releases the older log, and it runs in the background, so give it time to end. It
        // makes a table file with a higher number than the new log. With a merge quorum of two
        // memtables, only every second new log starts a flush.
        bool OlderLogIsAReusedFileInUse()
        {
            if (!logs.JustStarted || logs.Previous is null || !logs.IsReused(logs.Previous))
                return false;

            Thread.Sleep(300);
            return !Directory.GetFiles(Path.GetDirectoryName(logs.Live)!, "*.sst").Any(table => FileNumber(table) > FileNumber(logs.Live));
        }
    }

    private static long FileNumber(string file) => long.Parse(Path.GetFileNameWithoutExtension(file));

    /// <summary>
    /// Follows the live log from the files on disk. Call <see cref="Observe"/> after each row. The
    /// engine also writes these events to its own <c>LOG</c>, but it buffers that file for seconds, so a
    /// test that reads it acts on an old state.
    /// </summary>
    private sealed class LogTracker(string path)
    {
        private readonly HashSet<string> reused = [];

        public string Live { get; private set; } = NewestLog(path);

        public string? Previous { get; private set; }

        /// <summary>The number of logs that started after the first one.</summary>
        public int Started { get; private set; }

        /// <summary>True when the last observed row is the first one in the live log.</summary>
        public bool JustStarted { get; private set; }

        public bool IsReused(string log) => reused.Contains(log);

        public void Observe()
        {
            string newest = NewestLog(path);
            JustStarted = newest != Live;
            if (!JustStarted)
                return;

            Previous = Live;
            Live = newest;
            Started++;

            // A new file holds one row of 8 KB here. A reused one still has its old length.
            if (new FileInfo(newest).Length > 64 * 1024)
                reused.Add(newest);
        }
    }

    private static long IndexOf(string file, byte[] marker)
    {
        int at = File.ReadAllBytes(file).AsSpan().IndexOf(marker);
        Assert.True(at >= 0, "the row is not in the live log");
        return at;
    }

    private static void FlipByteAt(string file, long offset)
    {
        using FileStream stream = File.Open(file, FileMode.Open, FileAccess.ReadWrite);
        stream.Position = offset;
        int b = stream.ReadByte();
        stream.Position = offset;
        stream.WriteByte((byte)(b ^ 0xFF));
    }

    /// <summary>
    /// Copies the engine directory while the engine may be open, without its lock file. A crash stops at
    /// one instant, but a copy takes time. A flush that ends during the copy gives a MANIFEST that names
    /// a table file which the copy does not have. So the copy repeats until no file changed during it.
    /// </summary>
    private static void CopyEngine(string from, string to)
    {
        string source = Path.Combine(from, "wal");
        string target = Path.Combine(to, "wal");

        for (int attempt = 0; attempt < 100; attempt++)
        {
            string before = Fingerprint();

            if (Directory.Exists(target))
                Directory.Delete(target, recursive: true);
            Directory.CreateDirectory(target);

            try
            {
                foreach (string file in Directory.GetFiles(source))
                {
                    if (Path.GetFileName(file) == "LOCK")
                        continue;

                    using FileStream input = new(file, FileMode.Open, FileAccess.Read, FileShare.ReadWrite | FileShare.Delete);
                    using FileStream output = new(Path.Combine(target, Path.GetFileName(file)), FileMode.Create, FileAccess.Write);
                    input.CopyTo(output);
                }

                if (Fingerprint() == before)
                    return;
            }
            catch (FileNotFoundException)
            {
                // The engine released the file after the listing.
            }

            Thread.Sleep(50);
        }

        Assert.Fail("the engine changed its files during every copy");

        // The engine's own text log grows at any time and has no effect on an open.
        string Fingerprint() => string.Join('|', new DirectoryInfo(source).GetFiles()
            .Where(file => file.Name != "LOG")
            .OrderBy(file => file.Name, StringComparer.Ordinal)
            .Select(file => $"{file.Name}:{(file.Exists ? file.Length : -1)}"));
    }

    private static string CreateTempPath()
    {
        string path = Path.Combine(Path.GetTempPath(), $"kommander-log-reuse-{Guid.NewGuid():N}");
        Directory.CreateDirectory(path);
        return path;
    }

    private static void DeleteTempPath(string path)
    {
        try { if (Directory.Exists(path)) Directory.Delete(path, recursive: true); }
        catch { /* best-effort */ }
    }
}
