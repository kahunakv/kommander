using System.Buffers.Binary;
using System.Globalization;
using System.Runtime.CompilerServices;
using System.Runtime.InteropServices;
using Microsoft.Win32.SafeHandles;
using RocksDbSharp;

namespace Kommander.WAL;

/// <summary>
/// Observes the replay of the RocksDB log files at an open and reports the highest sequence number
/// through which that replay was <b>unbroken</b>. <see cref="RocksDbWAL"/> compares this number with
/// the one that the sync ledger attests (<see cref="RocksDbSyncLedger"/>).
///
/// <para><b>Why the engine's own number is not sufficient.</b> After an open, the engine reports its
/// latest sequence number. That number says how far the replay went, but not that it replayed
/// everything on the way. The log reader of RocksDB skips a record header whose length and type are
/// zero, together with the rest of its 32 KB block, and it reports nothing. If the next block starts
/// with a whole record, the replay continues there. A zeroed region (a write that the device lost)
/// then becomes a hole: acknowledged rows are gone, the engine opens clean, and its latest sequence
/// number is as high as before. Both recovery modes that <see cref="RocksDbWAL"/> uses have this
/// hole, and a random damage test on crash images found it in about 2 of 100 damaged logs.</para>
///
/// <para><b>How it finds a hole.</b> RocksDB calls a WAL filter for each record that it is about to
/// apply. Every write of this WAL goes through the log, and nothing else takes a sequence number (no
/// file ingestion, no write with the log disabled), so each record must start one above the end of
/// the record before it. A record that starts higher proves that the records between are gone. The
/// filter changes nothing in the replay: it always answers "continue".</para>
///
/// <para>One hole has no record before it: a blank region at the start of the oldest log, which can
/// also hide that whole log, so that the replay begins in the next one. For this case
/// <see cref="BeginOpen"/> reads the first record header of each log before the engine opens. A log
/// never starts blank without damage, because its first bytes are the header of its first record. So
/// a blank start in a log that the engine did not need also counts. That answer is too strict, but
/// the disk did lose a write.</para>
///
/// <para><b>Lifetime.</b> RocksDB keeps the raw pointer of the filter in the options of the open
/// database, so this object must stay alive until the database is closed. The engine calls the filter
/// only during an open, on the thread that opens, so the fields need no synchronization.</para>
/// </summary>
internal sealed unsafe class RocksDbReplayWitness : IDisposable
{
    /// <summary>The name RocksDB writes to its OPTIONS file. Allocated once for the process.</summary>
    private static readonly IntPtr FilterName = Marshal.StringToCoTaskMemUTF8("kommander.replay_witness");

    /// <summary>The "continue processing" answer of the filter: apply the record unchanged.</summary>
    private const int ContinueProcessing = 0;

    /// <summary>A write batch starts with its first sequence number (8 bytes) and its operation count (4 bytes).</summary>
    private const int BatchHeaderSize = 12;

    /// <summary>The part of a log record header that is common to both formats: checksum 4, length 2, type 1.</summary>
    private const int RecordHeaderSize = 7;

    /// <summary>The logs that started with a blank region before the last open.</summary>
    private readonly List<ulong> blankLogs = [];

    private GCHandle self;

    private IntPtr filter;

    private bool sawRecord;

    private ulong firstLog;

    private long firstSequence;

    private long lastSequence;

    private long unbrokenThrough;

    private long resumedAt;

    private ulong resumedInLog;

    /// <summary>Creates the filter and installs it in <paramref name="options"/>, before the first open with them.</summary>
    public RocksDbReplayWitness(DbOptions options)
    {
        self = GCHandle.Alloc(this);

        filter = Native.Instance.rocksdb_walfilter_create(
            GCHandle.ToIntPtr(self),
            IntPtr.Zero,
            IntPtr.Zero,
            (IntPtr)(delegate* unmanaged[Cdecl]<IntPtr, ulong, byte*, nuint, IntPtr, IntPtr, byte*, int>)&OnLogRecord,
            (IntPtr)(delegate* unmanaged[Cdecl]<IntPtr, IntPtr>)&OnGetName);

        Native.Instance.rocksdb_options_set_wal_filter(options.Handle, filter);
    }

    /// <summary>
    /// Forgets the previous open and reads the first record header of each log in
    /// <paramref name="enginePath"/>. Must run before each open or reopen, because the engine deletes
    /// the logs that it replayed.
    /// </summary>
    public void BeginOpen(string enginePath)
    {
        blankLogs.Clear();
        sawRecord = false;
        firstLog = 0;
        firstSequence = 0;
        lastSequence = 0;
        unbrokenThrough = 0;
        resumedAt = 0;
        resumedInLog = 0;

        if (!Directory.Exists(enginePath))
            return;

        Span<byte> header = stackalloc byte[RecordHeaderSize];

        foreach (string path in Directory.EnumerateFiles(enginePath, "*.log"))
        {
            if (!ulong.TryParse(Path.GetFileNameWithoutExtension(path), NumberStyles.None, CultureInfo.InvariantCulture, out ulong number))
                continue;

            using SafeFileHandle handle = File.OpenHandle(path, FileMode.Open, FileAccess.Read, FileShare.ReadWrite | FileShare.Delete);

            // The test of the RocksDB reader: length zero and type zero, whatever the checksum is.
            if (RandomAccess.Read(handle, header, fileOffset: 0) == RecordHeaderSize && header[4..].IndexOfAnyExcept((byte)0) < 0)
                blankLogs.Add(number);
        }
    }

    /// <summary>
    /// The highest sequence number through which the last open replayed an unbroken log.
    /// <paramref name="engineSequence"/> is the engine's latest sequence number after that open. It is
    /// the answer when the engine replayed no record, because all its rows were in table files.
    ///
    /// <para>When the engine did replay records, the answer comes from the records alone. The engine
    /// replays every log from the oldest one that still has unflushed rows, and logs are written in
    /// sequence order. So a sequence above the last replayed record was either never written, or its
    /// log was one of those that the engine had to replay.</para>
    /// </summary>
    public long ReplayedThrough(long engineSequence)
    {
        if (!sawRecord)
            return engineSequence;

        return BlankLogBeforeFirstRecord() is null ? unbrokenThrough : firstSequence - 1;
    }

    /// <summary>What an operator must know about the hole in the last replay, or an empty string when it had none.</summary>
    public string DescribeHole()
    {
        if (!sawRecord)
            return "";

        if (BlankLogBeforeFirstRecord() is { } blankLog)
            return $"; log {blankLog:D6} starts with a blank region, and the replay began after it at sequence {firstSequence} in log {firstLog:D6}";

        return resumedAt == 0 ? "" : $"; a damaged region hides sequences {unbrokenThrough + 1} to {resumedAt - 1}, and the replay continued after it in log {resumedInLog:D6}";
    }

    /// <summary>
    /// The log whose blank start hides rows from before the first replayed record, or null. A blank
    /// start in a later log is not a case for this method: the gap in the sequence numbers shows it.
    /// </summary>
    private ulong? BlankLogBeforeFirstRecord()
    {
        foreach (ulong log in blankLogs)
        {
            if (log <= firstLog)
                return log;
        }

        return null;
    }

    private void Record(ulong logNumber, long first, int count)
    {
        long last = first + count - 1;

        if (!sawRecord)
        {
            sawRecord = true;
            firstLog = logNumber;
            firstSequence = first;
            lastSequence = last;
            unbrokenThrough = last;
            return;
        }

        // Only the first hole counts: nothing after it is part of an unbroken log. A record that
        // starts at or below the end of the previous one is not a hole; a write whose sync failed
        // leaves its record in the file, and the engine gives its sequence to the next write.
        if (resumedAt == 0 && first > lastSequence + 1)
        {
            resumedAt = first;
            resumedInLog = logNumber;
        }

        lastSequence = Math.Max(lastSequence, last);

        if (resumedAt == 0)
            unbrokenThrough = lastSequence;
    }

    /// <summary>Called by RocksDB for each record of the replay. Must not throw: an exception here ends the process.</summary>
    [UnmanagedCallersOnly(CallConvs = [typeof(CallConvCdecl)])]
    private static int OnLogRecord(IntPtr state, ulong logNumber, byte* fileName, nuint fileNameLength, IntPtr batch, IntPtr newBatch, byte* batchChanged)
    {
        IntPtr data = Native.Instance.rocksdb_writebatch_data(batch, out UIntPtr size);

        if (size >= BatchHeaderSize && GCHandle.FromIntPtr(state).Target is RocksDbReplayWitness witness)
        {
            ReadOnlySpan<byte> header = new((void*)data, BatchHeaderSize);
            int count = BinaryPrimitives.ReadInt32LittleEndian(header[8..]);

            if (count > 0)
                witness.Record(logNumber, BinaryPrimitives.ReadInt64LittleEndian(header), count);
        }

        return ContinueProcessing;
    }

    [UnmanagedCallersOnly(CallConvs = [typeof(CallConvCdecl)])]
    private static IntPtr OnGetName(IntPtr state) => FilterName;

    /// <summary>Destroys the filter. Call it only after the database that uses it is closed.</summary>
    public void Dispose()
    {
        if (filter == IntPtr.Zero)
            return;

        Native.Instance.rocksdb_walfilter_destroy(filter);
        filter = IntPtr.Zero;
        self.Free();
    }
}
