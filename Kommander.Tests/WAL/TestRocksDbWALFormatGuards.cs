using Kommander.Diagnostics;
using Kommander.WAL;
using Microsoft.Extensions.Logging.Abstractions;

namespace Kommander.Tests.WAL;

/// <summary>
/// Construction-time guards of <see cref="RocksDbWAL"/>: the engine refuses to open a data
/// directory whose persisted format version it cannot interpret (opening it anyway would let a
/// newer binary misread every row of an older layout), and it refuses a tuning that would
/// configure the engine into a degenerate state.
/// </summary>
public sealed class TestRocksDbWALFormatGuards
{
    /// <summary>
    /// A directory whose persisted <c>version</c> metadata differs from the version this binary
    /// writes must fail construction with a message naming both values, rather than opening the
    /// data and silently misinterpreting it. The failing constructor must also close the engine
    /// it opened for the check, so the directory is not left with a live lock.
    /// </summary>
    [Fact]
    public void Reopen_AgainstAnIncompatiblePersistedFormatVersion_FailsFast()
    {
        string path = CreateTempWalPath();

        try
        {
            using (RocksDbWAL wal = new(path, "wal", NullLogger<IRaft>.Instance, syncWrites: false))
            {
                // What an older binary would have left behind in the same directory.
                Assert.Equal("2.0.0", wal.GetMetaData("version"));
                Assert.True(wal.SetMetaData("version", "1.0.0"));
            }

            InvalidOperationException ex = Assert.Throws<InvalidOperationException>(
                () => new RocksDbWAL(path, "wal", NullLogger<IRaft>.Instance, syncWrites: false));

            Assert.Contains("1.0.0", ex.Message);
            Assert.Contains("2.0.0", ex.Message);
        }
        finally
        {
            DeleteTempWalPath(path);
        }
    }

    /// <summary>
    /// A constructor that fails after it opened the engine closes that engine again, so the metrics
    /// gauges must not hold it: a gauge reads the native handle of every registered engine, and a read
    /// of a freed one kills the whole process with SIGSEGV. The object stays reachable through the
    /// gauges' weak reference until the next garbage collection, so the crash depended on test order
    /// and GC timing. One case per failure the constructor can meet after the open.
    /// </summary>
    /// <remarks>
    /// The registry is inspected instead of the gauges being read, because a regression would then end
    /// the test process instead of failing this test.
    /// </remarks>
    [Theory]
    [InlineData("format-version")]
    [InlineData("sync-ledger")]
    [InlineData("hard-state-ledger")]
    public void FailedConstruction_AfterTheEngineOpened_LeavesNoEngineForTheGauges(string failure)
    {
        string path = CreateTempWalPath();
        string enginePath = $"{path}/wal";

        try
        {
            using (RocksDbWAL wal = new(path, "wal", NullLogger<IRaft>.Instance, syncWrites: false))
            {
                // The control: an engine that opened is visible, so a zero below is not vacuous.
                Assert.Equal(1, KommanderMetrics.CountOpenWalEngines(enginePath));

                if (failure == "format-version")
                    Assert.True(wal.SetMetaData("version", "1.0.0"));
            }

            Assert.Equal(0, KommanderMetrics.CountOpenWalEngines(enginePath));

            switch (failure)
            {
                case "format-version":
                    Assert.Throws<InvalidOperationException>(Open);
                    break;

                case "sync-ledger":
                    ReplaceFileWithDirectory(Path.Combine(enginePath, RocksDbSyncLedger.FileName));
                    Assert.Throws<UnauthorizedAccessException>(Open);
                    break;

                case "hard-state-ledger":
                    ReplaceFileWithDirectory(Path.Combine(enginePath, RocksDbHardStateLedger.FileName));
                    Assert.Throws<UnauthorizedAccessException>(Open);
                    break;
            }

            Assert.Equal(0, KommanderMetrics.CountOpenWalEngines(enginePath));
        }
        finally
        {
            DeleteTempWalPath(path);
        }

        void Open() => _ = new RocksDbWAL(path, "wal", NullLogger<IRaft>.Instance, syncWrites: false);
    }

    /// <summary>
    /// A negative <c>MaxTotalWalSizeFlushUnits</c> is neither a cap nor the documented
    /// "0 = RocksDB default"; it would be applied as a negative byte bound on the alive-log size.
    /// The constructor must reject it before the engine is opened.
    /// </summary>
    [Fact]
    public void Tuning_WithANegativeAliveLogCap_IsRejected()
    {
        string path = CreateTempWalPath();

        try
        {
            RocksDbWalTuning invalid = RocksDbWalTuning.Default with { MaxTotalWalSizeFlushUnits = -1 };

            ArgumentOutOfRangeException ex = Assert.Throws<ArgumentOutOfRangeException>(
                () => new RocksDbWAL(path, "wal", NullLogger<IRaft>.Instance, syncWrites: false, tuning: invalid));

            Assert.Contains("MaxTotalWalSizeFlushUnits", ex.Message);
        }
        finally
        {
            DeleteTempWalPath(path);
        }
    }

    /// <summary>A directory in the place of a ledger file makes the open of that ledger fail on every platform.</summary>
    private static void ReplaceFileWithDirectory(string filePath)
    {
        Assert.True(File.Exists(filePath));
        File.Delete(filePath);
        Directory.CreateDirectory(filePath);
    }

    private static string CreateTempWalPath()
    {
        string path = Path.Combine(Path.GetTempPath(), $"kommander-rocksdb-guards-{Guid.NewGuid():N}");
        Directory.CreateDirectory(path);
        return path;
    }

    private static void DeleteTempWalPath(string path)
    {
        if (Directory.Exists(path))
            Directory.Delete(path, recursive: true);
    }
}
