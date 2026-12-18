
using System.Collections.Concurrent;
using Kommander.Data;
using Kommander.Logging;
using Kommander.Time;
using Microsoft.Data.Sqlite;
using Microsoft.Extensions.Logging;

namespace Kommander.WAL;

/// <summary>
/// SQLite-backed Write-Ahead Log implementation using a fixed-size shard pool.
///
/// <para><b>Shard pool layout.</b>  Instead of one database file per partition
/// (<c>raft{partitionId}_{revision}.db</c>), this implementation distributes
/// partitions across a fixed number of shard databases
/// (<c>raft_shard{shardId}_{revision}.db</c>) by mapping
/// <c>shardId = partitionId mod shardCount</c>.  All partitions in a shard share
/// one SQLite connection and are written inside a single transaction per
/// <see cref="Write"/> call, giving one fsync per shard rather than one per
/// partition.  Combined with the cross-partition group-commit in
/// <see cref="WAL.IO.FairWalScheduler"/>, a batch of P partitions across S shards
/// costs S fsyncs regardless of P.</para>
///
/// <para><b>Shard count is immutable per data directory.</b>  The first time a
/// directory is initialised the resolved count is persisted in the metadata DB
/// (<c>shard_count</c> key) and used verbatim on all subsequent opens.  Changing
/// the count for an existing directory would remap <c>partitionId → shardId</c>
/// and orphan previously-written logs; the constructor fails fast if a non-zero
/// configured value differs from the persisted one.</para>
///
/// <para><b>Concurrency.</b>  All operations on a shard (reads, writes, compaction)
/// serialize through the shard's <c>Lock</c>.  Partitions on different shards can
/// run concurrently; partitions on the same shard serialize — the deliberate
/// concurrency/amortization trade.</para>
///
/// <para><b>Disposal.</b>  <see cref="Dispose"/> can overlap live calls: <see cref="IRaft.WalAdapter"/> is
/// public, so a host can still be reading the WAL while <see cref="RaftManager"/> tears it down, and
/// <see cref="SqliteConnection"/> is not safe against a close that overlaps a command on another thread.
/// Dispose therefore closes each connection under the same lock that guards its use, and every entry
/// point re-checks <see cref="disposed"/> under that lock. A call that already holds the lock finishes
/// on the open connection first; a later call is rejected without touching the closed one — reads
/// throw <see cref="ObjectDisposedException"/>, status-returning calls report their failure value
/// (<see cref="RaftOperationStatus.Errored"/>, <see langword="false"/>, or <c>0</c>). Nothing reopens a
/// shard or the metadata DB after disposal.</para>
/// </summary>
public class SqliteWAL : IWAL, IDisposable
{
    /// <summary>
    /// Serializes creation of new shard connections. Only held while a connection for a
    /// previously-unseen shard is being opened; never held during normal read/write operations.
    /// </summary>
    private readonly SemaphoreSlim semaphore = new(1, 1);

    /// <summary>
    /// Serializes access to the metadata connection and its database operations.
    /// Separate from <see cref="semaphore"/> so that metadata and shard connection creation
    /// do not contend with each other.
    /// </summary>
    private readonly object _metaDataLock = new();

    /// <summary>
    /// Per-shard SQLite state: exclusive lock, open connection, and a set of lazily-created
    /// prepared commands reused across operations on that connection.
    ///
    /// <para>Microsoft.Data.Sqlite keeps no cross-command statement cache — a fresh
    /// <see cref="SqliteCommand"/> re-compiles its SQL (<c>sqlite3_prepare_v2</c>) on first execute
    /// and finalizes it on dispose. Caching one prepared command per hot query removes that
    /// per-call compile. Every field here is only ever touched while the owning shard's
    /// <see cref="Lock"/> is held, so a single reused instance is safe — the same invariant that
    /// makes <see cref="PreparedUpsert"/> safe.</para>
    /// </summary>
    private sealed class ShardDatabase
    {
        public object Lock { get; } = new();
        public SqliteConnection Connection { get; }
        public SqliteCommand? PreparedUpsert { get; set; }

        // Prepared read commands for the hot replication/heartbeat lookups. Each is created on
        // first use and reused thereafter; all executions serialize on <see cref="Lock"/>.
        public SqliteCommand? PreparedGetTermAt { get; set; }
        public SqliteCommand? PreparedGetTermAndTimeAt { get; set; }
        public SqliteCommand? PreparedGetCurrentTerm { get; set; }
        public SqliteCommand? PreparedGetMaxLog { get; set; }
        public SqliteCommand? PreparedGetLastCheckpoint { get; set; }
        public SqliteCommand? PreparedReadLogsRangeLimited { get; set; }
        public SqliteCommand? PreparedReadLogsRangeUnlimited { get; set; }

        // Checkpoint read/upsert/delete run inside the write transaction — on the fsync-critical
        // span of every checkpoint-bearing group commit — so they are prepared like the upsert
        // (Transaction assigned per use, reset after; see BindAndExecUpsert's contract).
        public SqliteCommand? PreparedCheckpointRead { get; set; }
        public SqliteCommand? PreparedCheckpointUpsert { get; set; }
        public SqliteCommand? PreparedCheckpointDelete { get; set; }

        // The single-fsync commit path toggles PRAGMA synchronous OFF/FULL around every lazy
        // commit-marker batch; these two are the only modes ever used.
        public SqliteCommand? PreparedPragmaSyncOff { get; set; }
        public SqliteCommand? PreparedPragmaSyncFull { get; set; }

        // Post-batch proposed-tail cleanup on the follower append path (once per group batch).
        public SqliteCommand? PreparedTruncateProposed { get; set; }

        public ShardDatabase(SqliteConnection connection) => Connection = connection;

        /// <summary>
        /// Finalizes the cached commands, then closes the connection. The caller must hold
        /// <see cref="Lock"/>: a close that overlaps a command on another thread faults inside
        /// <see cref="SqliteConnection.Close"/> (it walks the connection's live-command list while
        /// that command adds or removes itself).
        /// </summary>
        public void DisposeResources()
        {
            PreparedUpsert?.Dispose();
            PreparedGetTermAt?.Dispose();
            PreparedGetTermAndTimeAt?.Dispose();
            PreparedGetCurrentTerm?.Dispose();
            PreparedGetMaxLog?.Dispose();
            PreparedGetLastCheckpoint?.Dispose();
            PreparedReadLogsRangeLimited?.Dispose();
            PreparedReadLogsRangeUnlimited?.Dispose();
            PreparedCheckpointRead?.Dispose();
            PreparedCheckpointUpsert?.Dispose();
            PreparedCheckpointDelete?.Dispose();
            PreparedPragmaSyncOff?.Dispose();
            PreparedPragmaSyncFull?.Dispose();
            PreparedTruncateProposed?.Dispose();
            Connection.Dispose();
        }
    }

    /// <summary>
    /// Maps shard IDs to their per-shard database state.
    /// All operations on a shard — reads and writes — serialize through
    /// <see cref="ShardDatabase.Lock"/> because <see cref="SqliteConnection"/> wraps a
    /// single <c>sqlite3*</c> handle that is not safe for concurrent command execution.
    /// </summary>
    private readonly ConcurrentDictionary<int, ShardDatabase> shards = new();

    private readonly string path;
    private readonly string revision;

    /// <summary>
    /// Connection to the metadata database. Initialised lazily under <see cref="_metaDataLock"/>.
    /// Marked <c>volatile</c> so the null check in the double-check locking fast path observes
    /// the store from any thread without an explicit memory barrier.
    /// </summary>
    private volatile SqliteConnection? metaDataConnection;

    /// <summary>
    /// Set by <see cref="Dispose"/> before it closes anything. Entry points read it under the lock
    /// that guards the connection they are about to use (<see cref="ShardDatabase.Lock"/> or
    /// <see cref="_metaDataLock"/>), and <see cref="Dispose"/> closes each connection under that same
    /// lock, so a reader that sees <see langword="false"/> is guaranteed an open connection for the
    /// rest of its critical section.
    /// </summary>
    private volatile bool disposed;

    /// <summary>Makes <see cref="Dispose"/> run once; set with <see cref="Interlocked.Exchange(ref int, int)"/>.</summary>
    private int disposeStarted;

    private readonly ILogger<IRaft> logger;
    private readonly bool syncWrites;

    /// <summary>
    /// Number of shard databases across which partitions are distributed.
    /// Immutable for the lifetime of this instance (and for the data directory's lifetime).
    /// </summary>
    private readonly int shardCount;

    internal bool SyncWritesEnabled => syncWrites;

    /// <summary>For tests: number of shard transactions committed by the last <see cref="Write"/> call.</summary>
    internal int LastWriteTransactionCount { get; private set; }

    /// <summary>For tests: number of storage commits issued by the last compaction call.</summary>
    internal int LastCompactionCommitCount { get; private set; }

    // ── Construction ──────────────────────────────────────────────────────────

    /// <summary>
    /// Constructs a <see cref="SqliteWAL"/> backed by a shard pool rooted at <paramref name="path"/>.
    /// </summary>
    /// <param name="path">Directory that holds all shard and metadata database files.</param>
    /// <param name="revision">
    /// Revision token appended to file names so multiple independent WAL instances can share
    /// the same directory without conflicting.
    /// </param>
    /// <param name="logger">Logger for diagnostics and slow-write warnings.</param>
    /// <param name="syncWrites">
    /// When <see langword="true"/> (default), shard databases use <c>PRAGMA synchronous=FULL</c>
    /// so every committed transaction is durable across power loss. When <see langword="false"/>,
    /// uses <c>synchronous=NORMAL</c> in WAL journal mode: crash-safe but the last in-flight
    /// transaction may be lost on power loss. The metadata database follows the same setting,
    /// because <see cref="IWAL.PersistHardState"/> stores the term and the vote there: a vote that
    /// reached a candidate but not the disk lets this node grant the same term twice after a
    /// power loss.
    /// </param>
    /// <param name="shardCount">
    /// Desired number of shard databases.  This value is used <b>only</b> to seed a fresh data
    /// directory; once a directory has been initialised the persisted shard count is authoritative.
    /// <list type="bullet">
    ///   <item><c>0</c> (default) — use <see cref="Environment.ProcessorCount"/> for a new
    ///       directory, or accept the persisted value when reopening.</item>
    ///   <item>A positive value seeds a new directory and validates against the persisted value on
    ///       reopen (throws if they differ, preventing silent log orphaning).</item>
    /// </list>
    /// </param>
    /// <exception cref="InvalidOperationException">
    /// Thrown when <paramref name="shardCount"/> is non-zero and differs from the value already
    /// persisted in the metadata DB for <paramref name="path"/>.
    /// </exception>
    public SqliteWAL(string path, string revision, ILogger<IRaft> logger, bool syncWrites = true, int shardCount = 0)
    {
        // Validated at construction rather than at first open: a revision that would escape the data
        // directory should fail while the operator is still looking at the startup output, not on the
        // first write to some shard.
        WalStoragePaths.ValidateRevision(revision, nameof(revision));

        this.path = path;
        this.revision = revision;
        this.logger = logger;
        this.syncWrites = syncWrites;

        try
        {
            this.shardCount = ResolveShardCount(shardCount);
        }
        catch
        {
            // ResolveShardCount opens the metadata database before it can refuse the shard count. The
            // caller gets no instance to dispose when this constructor throws, so the connection is
            // closed here. Left open, it held raft_metadata_{revision}.db until a finalizer closed it.
            metaDataConnection?.Dispose();
            metaDataConnection = null;
            throw;
        }
    }

    // ── Shard routing ─────────────────────────────────────────────────────────

    /// <summary>Maps a partition to its shard using a stable modulus.</summary>
    private int ShardOf(int partitionId) => (int)((uint)partitionId % (uint)shardCount);

    /// <summary>
    /// Returns the database state for <paramref name="shardId"/>, creating and initialising
    /// the shard file on first access. Returns <see langword="null"/> once the WAL is disposed.
    ///
    /// <para>A non-null result can still be closed by a concurrent <see cref="Dispose"/> before the
    /// caller takes its lock, so callers must re-check <see cref="disposed"/> under
    /// <see cref="ShardDatabase.Lock"/>. The check under <see cref="semaphore"/> pairs with the
    /// semaphore barrier in <see cref="Dispose"/>: a shard is either created before Dispose collects
    /// the shards to close, or not created at all — never opened and leaked.</para>
    /// </summary>
    private ShardDatabase? TryOpenShard(int shardId)
    {
        if (disposed)
            return null;

        if (shards.TryGetValue(shardId, out ShardDatabase? shard))
            return shard;

        semaphore.Wait();
        try
        {
            if (disposed)
                return null;

            if (shards.TryGetValue(shardId, out shard))
                return shard;

            // Restricts the data directory to the owning user on first creation: these shards, and
            // the -wal/-shm sidecars SQLite makes alongside them, hold the full replicated state.
            WalStoragePaths.EnsureDirectory(path);

            string completePath = $"{path}/raft_shard{shardId}_{revision}.db";
            // Pooling=False: ensure Dispose() physically closes the file handle instead of
            // returning it to the ADO.NET pool.  SqliteWAL manages connection lifetime
            // explicitly (shards dict), so pooling only causes FD leaks on dispose.
            SqliteConnection connection = new($"Data Source={completePath};Pooling=False");
            connection.Open();

            const string createTableQuery = """
            CREATE TABLE IF NOT EXISTS logs (
                id INT,
                partitionId INT,
                term INT,
                type INT,
                logType STRING,
                log BLOB,
                timeNode INT,
                timePhysical INT,
                timeCounter INT,
                PRIMARY KEY(partitionId, id)
            );
            """;
            using SqliteCommand createCmd = new(createTableQuery, connection);
            createCmd.ExecuteNonQuery();

            // Per-partition last-committed-checkpoint id, co-located in the SAME shard DB as `logs` so it
            // can be updated inside the same transaction as a log mutation (true atomicity). This replaces
            // the old `SELECT MAX(id) ... WHERE type=checkpoint` scan with an O(1) point lookup. Absence of
            // a row means "no checkpoint yet" → GetLastCheckpoint returns -1.
            const string createCheckpointsQuery = """
            CREATE TABLE IF NOT EXISTS checkpoints (
                partitionId INT PRIMARY KEY,
                lastCheckpoint INT NOT NULL
            );
            """;
            using SqliteCommand createCheckpointsCmd = new(createCheckpointsQuery, connection);
            createCheckpointsCmd.ExecuteNonQuery();

            string synchronousMode = syncWrites ? "FULL" : "NORMAL";
            string pragmas = $"PRAGMA journal_mode=WAL; PRAGMA synchronous={synchronousMode}; PRAGMA temp_store=MEMORY;";
            using SqliteCommand pragmaCmd = new(pragmas, connection);
            pragmaCmd.ExecuteNonQuery();

            shard = new(connection);
            shards.TryAdd(shardId, shard);
            return shard;
        }
        finally
        {
            semaphore.Release();
        }
    }

    /// <summary>
    /// Resolves the effective shard count for this data directory using a seed-once-then-pinned
    /// strategy: the configured count is persisted on first open and enforced on all subsequent opens.
    ///
    /// <list type="number">
    ///   <item>If the metadata DB already holds a <c>shard_count</c> value, that value is used.
    ///       A non-zero <paramref name="configured"/> value that differs from the persisted value
    ///       causes an <see cref="InvalidOperationException"/> (changing it would orphan logs).</item>
    ///   <item>If the directory is fresh (no persisted value), the configured value is used
    ///       (<c>0</c> resolves to <see cref="Environment.ProcessorCount"/>) and immediately
    ///       persisted so subsequent opens agree.</item>
    /// </list>
    /// </summary>
    private int ResolveShardCount(int configured)
    {
        string? persisted = GetMetaData("shard_count");

        if (persisted is not null)
        {
            if (!int.TryParse(persisted, out int persistedCount) || persistedCount < 1)
                throw new InvalidOperationException(
                    $"SqliteWAL: persisted shard_count '{persisted}' in '{path}' is not a valid positive integer.");

            if (configured != 0 && configured != persistedCount)
                throw new InvalidOperationException(
                    $"SqliteWAL: configured shardCount ({configured}) differs from the persisted " +
                    $"shard_count ({persistedCount}) for path '{path}'. Changing shard_count for an " +
                    "existing data directory would orphan previously-written logs. " +
                    "Use shardCount=0 to accept the persisted value.");

            return persistedCount;
        }

        // Fresh directory — resolve and pin.
        int resolved = configured <= 0 ? Environment.ProcessorCount : configured;

        // SetMetaData reports a storage failure as a status. An unpinned shard count must stop the
        // startup: the next open could resolve a different count and orphan every log written now.
        if (!SetMetaData("shard_count", resolved.ToString()))
            throw new InvalidOperationException(
                $"SqliteWAL: could not persist shard_count for '{path}'.");

        return resolved;
    }

    // ── Metadata DB ───────────────────────────────────────────────────────────

    /// <summary>
    /// Returns the metadata <see cref="SqliteConnection"/>, creating it on first access.
    /// Must be called with <see cref="_metaDataLock"/> already held. Throws instead of opening a new
    /// connection once the WAL is disposed, so a late call can never reopen the metadata DB (callers
    /// that report a status check <see cref="disposed"/> first).
    /// <para>The disposed check sits below the open-connection return on purpose.
    /// <see cref="Dispose"/> sets <see cref="disposed"/> before it takes <see cref="_metaDataLock"/>,
    /// so the flag can turn true while a caller already holds the lock. That caller still has an open
    /// connection, because <see cref="Dispose"/> closes it only under the lock, and it must finish on
    /// it. A second check here failed such a call, and <see cref="SetMetaData"/> logged the
    /// <see cref="ObjectDisposedException"/> as a storage error.</para>
    /// </summary>
    private SqliteConnection TryOpenMetaDataDatabase()
    {
        if (metaDataConnection is not null)
            return metaDataConnection;

        ThrowIfDisposed();

        // The metadata DB can be opened before any shard, so the directory guard is needed on both
        // entry points, not just the shard one.
        WalStoragePaths.EnsureDirectory(path);

        string completePath = $"{path}/raft_metadata_{revision}.db";
        // Pooling=False: same as the shard connections — physical close on Dispose.
        SqliteConnection connection = new($"Data Source={completePath};Pooling=False");

        try
        {
            connection.Open();

            const string createTableQuery = """
            CREATE TABLE IF NOT EXISTS metadata (
                key STRING PRIMARY KEY,
                value STRING
            );
            """;
            using SqliteCommand command1 = new(createTableQuery, connection);
            command1.ExecuteNonQuery();

            // Follows syncWrites like the shard databases. This database holds the Raft hard state, and
            // the election path sends a vote only after PersistHardState returns, so that write must be
            // on disk by then (IWAL.PersistHardState). Elections are rare, so one fsync per vote is cheap.
            string pragmasQuery = $"PRAGMA journal_mode=WAL; PRAGMA synchronous={(syncWrites ? "FULL" : "NORMAL")};";
            using SqliteCommand command3 = new(pragmasQuery, connection);
            command3.ExecuteNonQuery();
        }
        catch
        {
            // A failed open can be retried by the next call, so it must not leak this connection.
            connection.Dispose();
            throw;
        }

        metaDataConnection = connection;
        return connection;
    }

    /// <summary>
    /// Returns the <c>PRAGMA synchronous</c> value of the metadata connection (1 = NORMAL, 2 = FULL),
    /// so a test can pin the durability of the hard state without a power loss.
    /// </summary>
    internal long GetMetaDataSynchronousModeForTesting()
    {
        lock (_metaDataLock)
        {
            using SqliteCommand command = new("PRAGMA synchronous;", TryOpenMetaDataDatabase());
            return (long)command.ExecuteScalar()!;
        }
    }

    // ── IWAL — reads ─────────────────────────────────────────────────────────

    /// <summary>
    /// Reads logs from the specified partition starting from the last checkpoint.
    /// </summary>
    public List<RaftLog> ReadLogs(int partitionId)
    {
        ShardDatabase shard = TryOpenShard(ShardOf(partitionId)) ?? throw DisposedException();

        lock (shard.Lock)
        {
            ThrowIfDisposed();

            List<RaftLog> result = [];
            long lastCheckpoint = GetLastCheckpointInternal(shard, partitionId);

            // Same SQL as the unlimited range read modulo the parameter name, so reuse its cached
            // prepared command — this was the only read on the class paying a per-call compile.
            SqliteCommand command = GetOrCreateReadLogsRangeUnlimited(shard);
            command.Parameters[0].Value = partitionId;
            command.Parameters[1].Value = lastCheckpoint;

            using SqliteDataReader reader = command.ExecuteReader();
            while (reader.Read())
                result.Add(ReadLogRow(reader));

            return result;
        }
    }

    /// <summary>
    /// Reads up to <paramref name="maxEntries"/> Raft logs for <paramref name="partitionId"/>
    /// with id ≥ <paramref name="startLogIndex"/>, sorted ascending. When
    /// <paramref name="maxEntries"/> is not <see cref="int.MaxValue"/>, the limit is pushed
    /// into SQL so the engine can stop at the boundary instead of scanning the full tail.
    /// </summary>
    public List<RaftLog> ReadLogsRange(int partitionId, long startLogIndex, int maxEntries = int.MaxValue)
        => ReadLogsRange(partitionId, startLogIndex, maxEntries, long.MaxValue);

    /// <summary>
    /// Byte-budgeted range read. The reader streams rows, so the budget check runs after a row is
    /// materialized: the single over-budget row is discarded (one row of overshoot cost) rather
    /// than added, keeping the returned batch within <paramref name="maxBytes"/> plus never less
    /// than one entry.
    /// </summary>
    public List<RaftLog> ReadLogsRange(int partitionId, long startLogIndex, int maxEntries, long maxBytes)
    {
        ShardDatabase shard = TryOpenShard(ShardOf(partitionId)) ?? throw DisposedException();

        lock (shard.Lock)
        {
            ThrowIfDisposed();

            List<RaftLog> result = [];

            bool applyLimit = maxEntries != int.MaxValue;
            SqliteCommand command = applyLimit
                ? GetOrCreateReadLogsRangeLimited(shard)
                : GetOrCreateReadLogsRangeUnlimited(shard);

            command.Parameters[0].Value = partitionId;
            command.Parameters[1].Value = startLogIndex;
            if (applyLimit)
                command.Parameters[2].Value = maxEntries;

            long payloadBytes = 0;

            using SqliteDataReader reader = command.ExecuteReader();
            while (reader.Read())
            {
                RaftLog row = ReadLogRow(reader);
                long entryBytes = row.LogData?.Length ?? 0;

                // At-least-one-entry rule: the budget stops a batch, never the first entry.
                if (result.Count > 0 && payloadBytes + entryBytes > maxBytes)
                    break;

                payloadBytes += entryBytes;
                result.Add(row);
            }

            return result;
        }
    }

    /// <summary>
    /// Retrieves the highest log identifier from the logs for a specific partition.
    /// Returns 0 if no logs are found, an error occurs, or the WAL is disposed.
    /// </summary>
    public long GetMaxLog(int partitionId)
    {
        try
        {
            ShardDatabase? shard = TryOpenShard(ShardOf(partitionId));
            if (shard is null)
                return 0;

            lock (shard.Lock)
            {
                if (disposed)
                    return 0;

                SqliteCommand command = GetOrCreateGetMaxLog(shard);
                command.Parameters[0].Value = partitionId;
                using SqliteDataReader reader = command.ExecuteReader();
                while (reader.Read())
                    return reader.IsDBNull(0) ? 0 : reader.GetInt64(0);
                return 0;
            }
        }
        catch (Exception ex)
        {
            logger.LogError("Error during GetMaxLog: {Message}\n{StackTrace}", ex.Message, ex.StackTrace);
            return 0;
        }
    }

    /// <summary>
    /// Retrieves the current term of the Raft log for the specified partition.
    /// Returns the term of the log entry with the highest id. Returns 0 if no logs exist.
    /// </summary>
    /// <summary>
    /// Point lookup of a single entry's term by exact id. Selects only the <c>term</c> column so the
    /// engine never reads the payload/metadata columns that <see cref="ReadLogsRange"/> materializes.
    /// Returns -1 when no row with that id exists (0 for the degenerate case of a persisted NULL term,
    /// matching <see cref="GetCurrentTerm"/>).
    /// </summary>
    public long GetTermAt(int partitionId, long logIndex)
    {
        ShardDatabase shard = TryOpenShard(ShardOf(partitionId)) ?? throw DisposedException();
        lock (shard.Lock)
        {
            ThrowIfDisposed();

            SqliteCommand command = GetOrCreateGetTermAt(shard);
            command.Parameters[0].Value = partitionId;
            command.Parameters[1].Value = logIndex;
            using SqliteDataReader reader = command.ExecuteReader();
            while (reader.Read())
                return reader.IsDBNull(0) ? 0 : reader.GetInt64(0);
            return -1;
        }
    }

    /// <summary>
    /// Point lookup of a single entry's term and HLC timestamp by exact id (see
    /// <see cref="IWAL.GetTermAndTimeAt"/>). Selects only the term and the three time columns, so the
    /// payload column is not read. Returns <c>(-1, HLCTimestamp.Zero)</c> when no row with that id
    /// exists; a NULL column reads as 0, as in <see cref="ReadLogRow"/>.
    /// </summary>
    public (long Term, HLCTimestamp Time) GetTermAndTimeAt(int partitionId, long logIndex)
    {
        ShardDatabase shard = TryOpenShard(ShardOf(partitionId)) ?? throw DisposedException();
        lock (shard.Lock)
        {
            ThrowIfDisposed();

            SqliteCommand command = GetOrCreateGetTermAndTimeAt(shard);
            command.Parameters[0].Value = partitionId;
            command.Parameters[1].Value = logIndex;
            using SqliteDataReader reader = command.ExecuteReader();
            while (reader.Read())
            {
                long term = reader.IsDBNull(0) ? 0 : reader.GetInt64(0);
                HLCTimestamp time = new(
                    reader.IsDBNull(1) ? 0 : reader.GetInt32(1),
                    reader.IsDBNull(2) ? 0 : reader.GetInt64(2),
                    reader.IsDBNull(3) ? 0 : (uint)reader.GetInt64(3));
                return (term, time);
            }

            return (-1, HLCTimestamp.Zero);
        }
    }

    public long GetCurrentTerm(int partitionId)
    {
        ShardDatabase shard = TryOpenShard(ShardOf(partitionId)) ?? throw DisposedException();
        lock (shard.Lock)
        {
            ThrowIfDisposed();

            SqliteCommand command = GetOrCreateGetCurrentTerm(shard);
            command.Parameters[0].Value = partitionId;
            using SqliteDataReader reader = command.ExecuteReader();
            while (reader.Read())
                return reader.IsDBNull(0) ? 0 : reader.GetInt64(0);
            return 0;
        }
    }

    /// <summary>
    /// Retrieves the last recorded checkpoint log index for the specified partition.
    /// Returns -1 if no committed checkpoint exists.
    /// </summary>
    public long GetLastCheckpoint(int partitionId)
    {
        ShardDatabase shard = TryOpenShard(ShardOf(partitionId)) ?? throw DisposedException();
        lock (shard.Lock)
        {
            ThrowIfDisposed();
            return GetLastCheckpointInternal(shard, partitionId);
        }
    }

    /// <inheritdoc/>
    public int CountPersistedLogs(int partitionId)
    {
        ShardDatabase shard = TryOpenShard(ShardOf(partitionId)) ?? throw DisposedException();
        lock (shard.Lock)
        {
            ThrowIfDisposed();

            const string query = "SELECT COUNT(*) FROM logs WHERE partitionId = @partitionId";
            using SqliteCommand command = new(query, shard.Connection);
            command.Parameters.AddWithValue("@partitionId", partitionId);
            return Convert.ToInt32(command.ExecuteScalar());
        }
    }

    /// <inheritdoc/>
    public int CountRemovableLogs(int partitionId)
    {
        ShardDatabase shard = TryOpenShard(ShardOf(partitionId)) ?? throw DisposedException();
        lock (shard.Lock)
        {
            ThrowIfDisposed();

            long lastCheckpoint = GetLastCheckpointInternal(shard, partitionId);
            if (lastCheckpoint <= 0)
                return 0;

            const string query = """
             SELECT COUNT(*)
             FROM logs
             WHERE partitionId = @partitionId AND id < @lastCheckpoint;
             """;
            using SqliteCommand command = new(query, shard.Connection);
            command.Parameters.AddWithValue("@partitionId", partitionId);
            command.Parameters.AddWithValue("@lastCheckpoint", lastCheckpoint);
            return Convert.ToInt32(command.ExecuteScalar());
        }
    }

    // ── IWAL — write ─────────────────────────────────────────────────────────

    /// <summary>
    /// Writes a collection of logs, grouping them by shard to issue one SQLite transaction
    /// (one fsync) per shard rather than one per partition.
    ///
    /// <para>A batch of P partitions spanning S shards costs S fsyncs. When shardCount=1 all
    /// partitions are co-located and the entire batch costs a single fsync.</para>
    /// </summary>
    public RaftOperationStatus Write(List<(int, List<RaftLog>)> logs) => Write(logs, sync: true);

    /// <inheritdoc/>
    /// <remarks>
    /// When <paramref name="sync"/> is <see langword="false"/> and this instance is durable
    /// (<c>syncWrites=true</c>, i.e. <c>PRAGMA synchronous=FULL</c>), the shard connection is switched to
    /// <c>PRAGMA synchronous=OFF</c> for the duration of the transaction and restored to <c>FULL</c>
    /// afterward, all under the shard's write lock. In WAL journal mode this skips the per-commit fsync of
    /// the <c>-wal</c> file; the next <c>FULL</c> commit fsyncs the <c>-wal</c> and so flushes the prior
    /// sync-off frames, making them durable. The pragma is toggled <b>outside</b> the transaction (SQLite
    /// requires it) and only while the exclusive shard lock is held, so no concurrent write on the shard
    /// observes the lowered durability; reads are unaffected by the synchronous mode.
    /// </remarks>
    public RaftOperationStatus Write(List<(int, List<RaftLog>)> logs, bool sync)
    {
        bool downgradeSync = !sync && syncWrites;

        // Group by shard, then merge same-partition entries within each shard.
        //
        // Copy-on-second-sight: a partition appearing once (the common batch shape) stores the
        // caller's list directly — the plan is only read below and the caller owns the batch for
        // the duration of the call. An owned merged copy is materialized only when the same
        // partition appears again; ownedLists (reference identity, lazy) tracks ownership.
        Dictionary<int, Dictionary<int, List<RaftLog>>> shardPlan = new();
        HashSet<List<RaftLog>>? ownedLists = null;

        foreach ((int partitionId, List<RaftLog> raftLogs) in logs)
        {
            int shardId = ShardOf(partitionId);

            if (!shardPlan.TryGetValue(shardId, out Dictionary<int, List<RaftLog>>? partitionPlan))
            {
                partitionPlan = new();
                shardPlan[shardId] = partitionPlan;
            }

            if (partitionPlan.TryGetValue(partitionId, out List<RaftLog>? existing))
            {
                ownedLists ??= [];
                if (!ownedLists.Contains(existing))
                {
                    List<RaftLog> owned = new(existing.Count + raftLogs.Count);
                    owned.AddRange(existing);
                    partitionPlan[partitionId] = owned;
                    ownedLists.Add(owned);
                    existing = owned;
                }

                existing.AddRange(raftLogs);
            }
            else
                partitionPlan[partitionId] = raftLogs;
        }

        try
        {
            foreach (KeyValuePair<int, Dictionary<int, List<RaftLog>>> shardEntry in shardPlan)
            {
                // A multi-shard batch that meets disposal part-way reports Errored with the earlier
                // shards committed — the same partial outcome as a storage failure on a later shard.
                ShardDatabase? shard = TryOpenShard(shardEntry.Key);
                if (shard is null)
                    return RaftOperationStatus.Errored;

                lock (shard.Lock)
                {
                    if (disposed)
                        return RaftOperationStatus.Errored;

                    if (downgradeSync)
                        SetSynchronousPragma(shard, off: true);

                    try
                    {
                        using SqliteTransaction transaction = shard.Connection.BeginTransaction();
                        SqliteCommand upsert = GetOrCreatePreparedUpsert(shard);
                        upsert.Transaction = transaction;

                        try
                        {
                            foreach (KeyValuePair<int, List<RaftLog>> kv in shardEntry.Value)
                            {
                                int partitionId = kv.Key;
                                long batchMaxCheckpoint = -1;
                                foreach (RaftLog log in kv.Value)
                                {
                                    BindAndExecUpsert(upsert, partitionId, log);
                                    if (log.Type == RaftLogType.CommittedCheckpoint && log.Id > batchMaxCheckpoint)
                                        batchMaxCheckpoint = log.Id;
                                }

                                // Persist the last-checkpoint id in the SAME transaction as the log rows so
                                // it is durable atomically. max() with the existing value so an out-of-order
                                // lower checkpoint cannot regress the recorded id. The recorded id is trusted
                                // as a committed/compacted certificate for its whole prefix (restore seeding,
                                // the apply drains' compacted-below-floor skip, compaction), so it may only
                                // advance over ids that are present and resolved here — see
                                // CheckpointPrefixScan. A checkpoint row that lands over a replication gap, or
                                // over a row whose commit marker this node lost, lands as a plain row and the
                                // recorded id advances once a later checkpoint finds the prefix resolved. The
                                // walk runs inside the transaction, so rows upserted just above are visible.
                                if (batchMaxCheckpoint >= 0)
                                {
                                    long currentFloor = ReadCheckpointInTransaction(shard, transaction, partitionId);
                                    if (batchMaxCheckpoint > currentFloor)
                                    {
                                        CheckpointPrefixScan scan = ScanCheckpointPrefixInTransaction(
                                            shard, transaction, partitionId, currentFloor, batchMaxCheckpoint);

                                        if (scan.HighestCertified > currentFloor)
                                            UpsertCheckpointInTransaction(shard, transaction, partitionId, scan.HighestCertified);

                                        if (scan.NextId <= batchMaxCheckpoint)
                                            logger.LogWarnLastCheckpointWithheld(
                                                partitionId, batchMaxCheckpoint, scan.NextId, scan.StopReason,
                                                Math.Max(scan.HighestCertified, currentFloor));
                                    }
                                }
                            }

                            transaction.Commit();
                        }
                        catch
                        {
                            transaction.Rollback();
                            throw;
                        }
                        finally
                        {
                            upsert.Transaction = null;
                        }
                    }
                    finally
                    {
                        if (downgradeSync)
                            SetSynchronousPragma(shard, off: false);
                    }
                }
            }

            LastWriteTransactionCount = shardPlan.Count;
        }
        catch (Exception ex)
        {
            logger.LogError("Error during write: {Message}\n{StackTrace}", ex.Message, ex.StackTrace);
            return RaftOperationStatus.Errored;
        }

        return RaftOperationStatus.Success;
    }

    /// <summary>
    /// Sets <c>PRAGMA synchronous</c> on the shard's connection to <c>OFF</c> (<paramref name="off"/>
    /// true) or <c>FULL</c>. Must be called outside a transaction and while holding the shard's
    /// write lock. Used by the sync-off branch of <see cref="Write(List{ValueTuple{int, List{RaftLog}}}, bool)"/>
    /// to skip the per-commit fsync for lazy commit-marker writes.
    /// </summary>
    private static void SetSynchronousPragma(ShardDatabase shard, bool off)
    {
        // OFF and FULL are the only modes ever used, so both are cached prepared commands — the
        // sync-off branch toggles the pragma twice per lazy commit-marker batch, and building the
        // interpolated SQL + compiling it per toggle was pure per-batch churn.
        SqliteCommand pragma = off
            ? shard.PreparedPragmaSyncOff ??= CreatePreparedPragma(shard.Connection, "OFF")
            : shard.PreparedPragmaSyncFull ??= CreatePreparedPragma(shard.Connection, "FULL");
        pragma.ExecuteNonQuery();
    }

    private static SqliteCommand CreatePreparedPragma(SqliteConnection connection, string mode)
    {
        SqliteCommand command = new($"PRAGMA synchronous={mode};", connection);
        command.Prepare();
        return command;
    }

    // ── IWAL — partition lifecycle ────────────────────────────────────────────

    /// <summary>
    /// Deletes all logs for <paramref name="partitionId"/> from its shard database.
    ///
    /// <para>The shard connection is <b>not</b> closed after the delete because it is
    /// shared by other partitions on the same shard. The row-level <c>WHERE partitionId</c>
    /// delete ensures sibling partitions are unaffected.</para>
    ///
    /// <para><b>The HLC floor is deleted first.</b> It lives in the metadata database, so it cannot share
    /// the transaction of the rows. A crash or a failure between the two deletes then leaves rows without
    /// a floor, which a restore handles: it merges the newest row's own timestamp. The other order would
    /// leave a floor without rows, which is the state that moves the node clock ahead
    /// (see <see cref="IWAL.DeletePartitionWAL"/>). A failed floor delete stops the reclaim for the same
    /// reason.</para>
    /// </summary>
    public RaftOperationStatus DeletePartitionWAL(int partitionId)
    {
        int shardId = ShardOf(partitionId);

        if (disposed)
            return RaftOperationStatus.Errored;

        // Before the missing-shard fast path: a floor can exist for a partition whose shard file does not.
        if (!DeleteMetaData(IWAL.HlcFloorKey(partitionId)))
            return RaftOperationStatus.Errored;

        // Fast path: shard file does not exist and no connection is open — nothing to do.
        if (!shards.TryGetValue(shardId, out ShardDatabase? shard))
        {
            string completePath = $"{path}/raft_shard{shardId}_{revision}.db";
            if (!File.Exists(completePath))
                return RaftOperationStatus.Success;

            // File exists but connection not yet open — open it to perform the delete.
            shard = TryOpenShard(shardId);
            if (shard is null)
                return RaftOperationStatus.Errored;
        }

        lock (shard.Lock)
        {
            if (disposed)
                return RaftOperationStatus.Errored;

            try
            {
                // Drop the logs and the persisted last-checkpoint row atomically. Wiping the partition must
                // not leave a stale replay floor that a subsequently-reused partition id would inherit
                // (there is no scan fallback to correct it).
                using SqliteTransaction transaction = shard.Connection.BeginTransaction();
                try
                {
                    using (SqliteCommand command = new(
                        "DELETE FROM logs WHERE partitionId = @partitionId", shard.Connection))
                    {
                        command.Transaction = transaction;
                        command.Parameters.AddWithValue("@partitionId", partitionId);
                        command.ExecuteNonQuery();
                    }

                    DeleteCheckpointInTransaction(shard, transaction, partitionId);

                    transaction.Commit();
                    resolvedThrough.TryRemove(partitionId, out _);
                }
                catch
                {
                    transaction.Rollback();
                    throw;
                }
            }
            catch (Exception ex)
            {
                logger.LogError("Error during DeletePartitionWAL({PartitionId}): {Message}", partitionId, ex.Message);
                return RaftOperationStatus.Errored;
            }

            // Do NOT close or evict the shard connection — other partitions on this shard
            // are still live and must remain accessible.
            return RaftOperationStatus.Success;
        }
    }

    /// <inheritdoc/>
    public RaftOperationStatus TruncateLogsAfter(int partitionId, long afterLogId)
    {
        ShardDatabase? shard = TryOpenShard(ShardOf(partitionId));
        if (shard is null)
            return RaftOperationStatus.Errored;

        lock (shard.Lock)
        {
            if (disposed)
                return RaftOperationStatus.Errored;

            try
            {
                // Delete + checkpoint adjustment in one transaction so the persisted last-checkpoint can
                // never disagree with the log after a crash.
                using SqliteTransaction transaction = shard.Connection.BeginTransaction();
                try
                {
                    using (SqliteCommand command = new(
                        "DELETE FROM logs WHERE partitionId = @partitionId AND id > @afterLogId",
                        shard.Connection))
                    {
                        command.Transaction = transaction;
                        command.Parameters.AddWithValue("@partitionId", partitionId);
                        command.Parameters.AddWithValue("@afterLogId", afterLogId);
                        command.ExecuteNonQuery();
                    }

                    AdjustCheckpointAfterTruncation(shard, transaction, partitionId, afterLogId);

                    transaction.Commit();
                    ClampResolvedThrough(partitionId, afterLogId);
                    return RaftOperationStatus.Success;
                }
                catch
                {
                    transaction.Rollback();
                    throw;
                }
            }
            catch (Exception ex)
            {
                logger.LogError("TruncateLogsAfter({PartitionId}, {AfterLogId}): {Message}", partitionId, afterLogId, ex.Message);
                return RaftOperationStatus.Errored;
            }
        }
    }

    /// <summary>
    /// If the recorded last-checkpoint sits above <paramref name="afterLogId"/> (i.e. a truncation just
    /// removed it), recompute the surviving checkpoint (highest <see cref="RaftLogType.CommittedCheckpoint"/>
    /// with id ≤ <paramref name="afterLogId"/>, or none → delete the row) inside the same transaction.
    /// No-op on the overwhelmingly common case where the checkpoint is at or below the truncation point.
    /// </summary>
    private static void AdjustCheckpointAfterTruncation(
        ShardDatabase shard, SqliteTransaction transaction, int partitionId, long afterLogId)
    {
        long recorded = ReadCheckpointInTransaction(shard, transaction, partitionId);
        if (recorded <= afterLogId)
            return;

        long surviving = HighestCheckpointAtMostInTransaction(shard.Connection, transaction, partitionId, afterLogId);
        if (surviving < 0)
            DeleteCheckpointInTransaction(shard, transaction, partitionId);
        else
            UpsertCheckpointInTransaction(shard, transaction, partitionId, surviving);
    }

    /// <inheritdoc/>
    public RaftOperationStatus TruncateProposedLogsAfter(int partitionId, long afterLogId)
    {
        ShardDatabase? shard = TryOpenShard(ShardOf(partitionId));
        if (shard is null)
            return RaftOperationStatus.Errored;

        lock (shard.Lock)
        {
            if (disposed)
                return RaftOperationStatus.Errored;

            try
            {
                // Only unresolved (Proposed / ProposedCheckpoint) entries above the anchor are removable;
                // resolved entries are quorum-agreed and load-bearing for the commit frontier.
                // Prepared + cached: this fires once per follower group batch in steady state.
                SqliteCommand command = GetOrCreateTruncateProposed(shard);
                command.Parameters[0].Value = partitionId;
                command.Parameters[1].Value = afterLogId;
                command.Parameters[2].Value = (int)RaftLogType.Proposed;
                command.Parameters[3].Value = (int)RaftLogType.ProposedCheckpoint;
                command.ExecuteNonQuery();

                // No last-checkpoint adjustment: this only removes unresolved (Proposed / ProposedCheckpoint)
                // entries, and a CommittedCheckpoint is resolved — so the recorded checkpoint is never removed.
                return RaftOperationStatus.Success;
            }
            catch (Exception ex)
            {
                logger.LogError("TruncateProposedLogsAfter({PartitionId}, {AfterLogId}): {Message}", partitionId, afterLogId, ex.Message);
                return RaftOperationStatus.Errored;
            }
        }
    }

    /// <inheritdoc/>
    public (RaftOperationStatus Status, long MaxLogId) TruncateLogsAfterAndGetMax(int partitionId, long afterLogId)
    {
        ShardDatabase? shard = TryOpenShard(ShardOf(partitionId));
        if (shard is null)
            return (RaftOperationStatus.Errored, 0);

        // Delete and read-max under one shard-lock acquisition so the pair is atomic against the
        // WAL-scheduler write path, which serializes on the same shard.Lock.
        lock (shard.Lock)
        {
            if (disposed)
                return (RaftOperationStatus.Errored, 0);

            try
            {
                using SqliteTransaction transaction = shard.Connection.BeginTransaction();
                try
                {
                    using (SqliteCommand delete = new(
                        "DELETE FROM logs WHERE partitionId = @partitionId AND id > @afterLogId",
                        shard.Connection))
                    {
                        delete.Transaction = transaction;
                        delete.Parameters.AddWithValue("@partitionId", partitionId);
                        delete.Parameters.AddWithValue("@afterLogId", afterLogId);
                        delete.ExecuteNonQuery();
                    }

                    AdjustCheckpointAfterTruncation(shard, transaction, partitionId, afterLogId);

                    long maxLogId;
                    using (SqliteCommand max = new(
                        "SELECT MAX(id) AS max FROM logs WHERE partitionId = @partitionId",
                        shard.Connection))
                    {
                        max.Transaction = transaction;
                        max.Parameters.AddWithValue("@partitionId", partitionId);
                        object? result = max.ExecuteScalar();
                        maxLogId = result is null or DBNull ? 0 : Convert.ToInt64(result);
                    }

                    transaction.Commit();
                    ClampResolvedThrough(partitionId, afterLogId);
                    return (RaftOperationStatus.Success, maxLogId);
                }
                catch
                {
                    transaction.Rollback();
                    throw;
                }
            }
            catch (Exception ex)
            {
                logger.LogError("TruncateLogsAfterAndGetMax({PartitionId}, {AfterLogId}): {Message}", partitionId, afterLogId, ex.Message);
                return (RaftOperationStatus.Errored, 0);
            }
        }
    }

    /// <inheritdoc/>
    /// <remarks>
    /// The term probe, suffix delete, and checkpoint upsert run inside one transaction under the shard's
    /// write lock, so the boundary is installed atomically against the WAL write path (which serializes on
    /// the same <c>shard.Lock</c>). <paramref name="sync"/> honours the same pragma-downgrade dance as
    /// <see cref="Write(List{ValueTuple{int, List{RaftLog}}}, bool)"/>: when the instance is durable and
    /// the caller opts out of fsync, <c>PRAGMA synchronous</c> is toggled OFF/FULL outside the transaction
    /// under the lock. All statements scope by <c>partitionId</c> so co-resident partitions are unaffected.
    /// </remarks>
    public (RaftOperationStatus Status, bool SuffixTruncated) InstallSnapshotBoundary(
        int partitionId, long snapshotIndex, long lastIncludedTerm, bool sync)
    {
        bool downgradeSync = !sync && syncWrites;
        ShardDatabase? shard = TryOpenShard(ShardOf(partitionId));
        if (shard is null)
            return (RaftOperationStatus.Errored, false);

        lock (shard.Lock)
        {
            if (disposed)
                return (RaftOperationStatus.Errored, false);

            if (downgradeSync)
                SetSynchronousPragma(shard, off: true);

            try
            {
                using SqliteTransaction transaction = shard.Connection.BeginTransaction();

                try
                {
                    // Probe the stored term at the boundary index (no row → -1, NULL term → 0).
                    long localTerm;
                    using (SqliteCommand probe = new(
                        "SELECT term FROM logs WHERE partitionId = @partitionId AND id = @id LIMIT 1",
                        shard.Connection))
                    {
                        probe.Transaction = transaction;
                        probe.Parameters.AddWithValue("@partitionId", partitionId);
                        probe.Parameters.AddWithValue("@id", snapshotIndex);
                        object? result = probe.ExecuteScalar();
                        localTerm = result is null ? -1 : result is DBNull ? 0 : Convert.ToInt64(result);
                    }

                    bool suffixTruncated = false;
                    if (localTerm != lastIncludedTerm)
                    {
                        using SqliteCommand delete = new(
                            "DELETE FROM logs WHERE partitionId = @partitionId AND id > @snapshotIndex",
                            shard.Connection);
                        delete.Transaction = transaction;
                        delete.Parameters.AddWithValue("@partitionId", partitionId);
                        delete.Parameters.AddWithValue("@snapshotIndex", snapshotIndex);
                        int removed = delete.ExecuteNonQuery();
                        suffixTruncated = removed > 0;
                    }

                    // The snapshot replaces every row below the boundary that never resolved here, so
                    // drop them: an unresolved row under a last checkpoint then only ever means a
                    // checkpoint that was raised wrongly (see RepairLastCheckpoint).
                    using (SqliteCommand dropUnresolved = new(
                        "DELETE FROM logs WHERE partitionId = @partitionId AND id < @snapshotIndex AND " + UnresolvedRowSql,
                        shard.Connection))
                    {
                        dropUnresolved.Transaction = transaction;
                        dropUnresolved.Parameters.AddWithValue("@partitionId", partitionId);
                        dropUnresolved.Parameters.AddWithValue("@snapshotIndex", snapshotIndex);
                        dropUnresolved.ExecuteNonQuery();
                    }

                    SqliteCommand upsert = GetOrCreatePreparedUpsert(shard);
                    upsert.Transaction = transaction;
                    try
                    {
                        BindAndExecUpsert(upsert, partitionId, new RaftLog
                        {
                            Id = snapshotIndex,
                            Term = lastIncludedTerm,
                            Type = RaftLogType.CommittedCheckpoint,
                        });
                    }
                    finally
                    {
                        upsert.Transaction = null;
                    }

                    // Persist the new last-checkpoint id atomically with the boundary install. When the
                    // suffix was truncated, every entry above snapshotIndex (including any higher checkpoint)
                    // is gone, so the new max is exactly snapshotIndex. When the suffix was retained, a higher
                    // checkpoint may still exist above the boundary, so keep the greater of the two.
                    long newCheckpoint = suffixTruncated
                        ? snapshotIndex
                        : Math.Max(ReadCheckpointInTransaction(shard, transaction, partitionId), snapshotIndex);
                    UpsertCheckpointInTransaction(shard, transaction, partitionId, newCheckpoint);

                    transaction.Commit();

                    if (suffixTruncated)
                        ClampResolvedThrough(partitionId, snapshotIndex);

                    return (RaftOperationStatus.Success, suffixTruncated);
                }
                catch
                {
                    transaction.Rollback();
                    throw;
                }
            }
            catch (Exception ex)
            {
                logger.LogError("InstallSnapshotBoundary({PartitionId}, {SnapshotIndex}): {Message}",
                    partitionId, snapshotIndex, ex.Message);
                return (RaftOperationStatus.Errored, false);
            }
            finally
            {
                if (downgradeSync)
                    SetSynchronousPragma(shard, off: false);
            }
        }
    }

    /// <summary>
    /// Compacts logs older than <paramref name="lastCheckpoint"/> for the given partition,
    /// removing up to <paramref name="compactNumberEntries"/> per internal batch, all within
    /// one SQLite transaction so the entire pass costs a single fsync.
    /// </summary>
    /// <param name="maxTotalEntries">
    /// When set, multiple internal batches of <paramref name="compactNumberEntries"/> are issued
    /// inside one SQLite transaction so a compaction pass costs a single fsync.
    /// </param>
    public (RaftOperationStatus Status, int Removed) CompactLogsOlderThan(
        int partitionId,
        long lastCheckpoint,
        int compactNumberEntries,
        int? maxTotalEntries = null)
    {
        int passCap = maxTotalEntries ?? compactNumberEntries;
        ShardDatabase? shard = TryOpenShard(ShardOf(partitionId));
        if (shard is null)
            return (RaftOperationStatus.Errored, 0);

        try
        {
            lock (shard.Lock)
            {
                if (disposed)
                    return (RaftOperationStatus.Errored, 0);

                using SqliteTransaction transaction = shard.Connection.BeginTransaction();

                try
                {
                    // No last-checkpoint update: compaction only removes entries with id < lastCheckpoint, so
                    // the recorded checkpoint id (>= lastCheckpoint) can never be among the deleted rows.
                    const string deleteSql = """
                     DELETE FROM logs
                     WHERE partitionId = @partitionId
                       AND id IN (
                         SELECT id
                         FROM logs
                         WHERE partitionId = @partitionId AND id < @lastCheckpoint
                         ORDER BY id ASC
                         LIMIT @limit
                       );
                     """;

                    using SqliteCommand deleteCommand = new(deleteSql, shard.Connection);
                    deleteCommand.Transaction = transaction;
                    deleteCommand.Parameters.AddWithValue("@partitionId", partitionId);
                    deleteCommand.Parameters.AddWithValue("@lastCheckpoint", lastCheckpoint);
                    SqliteParameter limitParameter = deleteCommand.Parameters.Add("@limit", SqliteType.Integer);

                    int totalRemoved = 0;
                    while (totalRemoved < passCap)
                    {
                        int batchLimit = Math.Min(compactNumberEntries, passCap - totalRemoved);
                        limitParameter.Value = batchLimit;
                        int removed = deleteCommand.ExecuteNonQuery();
                        totalRemoved += removed;
                        if (removed < batchLimit)
                            break;
                    }

                    transaction.Commit();
                    LastCompactionCommitCount = 1;

                    if (totalRemoved > 0)
                        logger.LogDebugRemovedFromWal(totalRemoved, partitionId);

                    return (RaftOperationStatus.Success, totalRemoved);
                }
                catch
                {
                    transaction.Rollback();
                    throw;
                }
            }
        }
        catch (Exception ex)
        {
            logger.LogError("Error during compact: {Message}\n{StackTrace}", ex.Message, ex.StackTrace);
            return (RaftOperationStatus.Errored, 0);
        }
    }

    // ── IWAL — metadata ───────────────────────────────────────────────────────

    /// <summary>
    /// Retrieves a metadata value by key from the metadata database.
    /// Returns <see langword="null"/> if the key does not exist. Throws
    /// <see cref="ObjectDisposedException"/> once the WAL is disposed.
    /// </summary>
    public string? GetMetaData(string key)
    {
        lock (_metaDataLock)
        {
            SqliteConnection connection = TryOpenMetaDataDatabase();
            const string query = "SELECT value FROM metadata WHERE key = @key";
            using SqliteCommand command = new(query, connection);
            command.Parameters.AddWithValue("@key", key);
            using SqliteDataReader reader = command.ExecuteReader();
            while (reader.Read())
                return reader.IsDBNull(0) ? null : reader.GetString(0);
            return null;
        }
    }

    /// <summary>
    /// Upserts a metadata key/value pair into the metadata database.
    /// Returns <see langword="true"/> on success, and <see langword="false"/> once the WAL is disposed
    /// or when the storage refuses the write. The <see cref="IWAL.SetMetaData"/> contract reports
    /// failure as a status: this primitive backs <see cref="IWAL.PersistHardState"/> on the election
    /// path, where an escaping exception abandons the election half-way.
    /// </summary>
    public bool SetMetaData(string key, string value)
    {
        lock (_metaDataLock)
        {
            if (disposed)
                return false;

            try
            {
                SqliteConnection connection = TryOpenMetaDataDatabase();

                const string upsertSql = """
                    INSERT INTO metadata (key, value)
                    VALUES (@key, @value)
                    ON CONFLICT(key) DO UPDATE SET value=@value;
                    """;

                using SqliteCommand command = new(upsertSql, connection);
                command.Parameters.AddWithValue("@key", key);
                command.Parameters.AddWithValue("@value", string.IsNullOrEmpty(value) ? "" : value);
                command.ExecuteNonQuery();
                return true;
            }
            catch (Exception ex)
            {
                logger.LogError("Error during SetMetaData({Key}): {Message}", key, ex.Message);
                return false;
            }
        }
    }

    /// <summary>
    /// Deletes a metadata key. Returns <see langword="true"/> when the key is absent afterwards (it did
    /// not have to exist), and <see langword="false"/> once the WAL is disposed or when the storage
    /// refuses the delete: a failure is a status here, as in <see cref="SetMetaData"/>.
    /// </summary>
    private bool DeleteMetaData(string key)
    {
        lock (_metaDataLock)
        {
            if (disposed)
                return false;

            try
            {
                using SqliteCommand command = new("DELETE FROM metadata WHERE key = @key", TryOpenMetaDataDatabase());
                command.Parameters.AddWithValue("@key", key);
                command.ExecuteNonQuery();
                return true;
            }
            catch (Exception ex)
            {
                logger.LogError("Error during DeleteMetaData({Key}): {Message}", key, ex.Message);
                return false;
            }
        }
    }

    // ── Helpers ───────────────────────────────────────────────────────────────

    /// <summary>
    /// Reads the persisted last-checkpoint id for a partition as an O(1) point lookup in the
    /// <c>checkpoints</c> table (co-located in the shard DB). Returns <c>-1</c> when no row exists
    /// (no checkpoint ever recorded, or the recorded one was truncated away). Must be called while
    /// <see cref="ShardDatabase.Lock"/> is held and with no active transaction on the connection.
    /// The value is kept in sync with every checkpoint mutation inside the mutation's own transaction,
    /// so there is no scan fallback.
    /// </summary>
    private static long GetLastCheckpointInternal(ShardDatabase shard, int partitionId)
    {
        SqliteCommand command = GetOrCreateGetLastCheckpoint(shard);
        command.Parameters[0].Value = partitionId;
        using SqliteDataReader reader = command.ExecuteReader();
        while (reader.Read())
            return reader.IsDBNull(0) ? -1 : reader.GetInt64(0);
        return -1;
    }

    /// <summary>
    /// Reads the persisted last-checkpoint id inside an active transaction. Uses the shard's cached
    /// prepared command with <c>Transaction</c> assigned for the call and reset after (the same
    /// discipline as <see cref="GetOrCreatePreparedUpsert"/>) — this runs inside every
    /// checkpoint-bearing write transaction, so a per-call compile would sit on the fsync-critical
    /// span. Returns <c>-1</c> when no row exists.
    /// </summary>
    private static long ReadCheckpointInTransaction(ShardDatabase shard, SqliteTransaction transaction, int partitionId)
    {
        SqliteCommand command = GetOrCreateCheckpointRead(shard);
        command.Transaction = transaction;
        try
        {
            command.Parameters[0].Value = partitionId;
            object? result = command.ExecuteScalar();
            return result is null or DBNull ? -1 : Convert.ToInt64(result);
        }
        finally
        {
            command.Transaction = null;
        }
    }

    /// <summary>
    /// Walks the rows in <c>(currentCheckpoint, newCheckpoint]</c> and answers how far the last
    /// checkpoint may rise (see <see cref="CheckpointPrefixScan"/>). Runs inside
    /// <paramref name="transaction"/>, so rows upserted by the same batch count. The caller holds
    /// <see cref="ShardDatabase.Lock"/>.
    /// </summary>
    private CheckpointPrefixScan ScanCheckpointPrefixInTransaction(
        ShardDatabase shard, SqliteTransaction transaction, int partitionId, long currentCheckpoint, long newCheckpoint)
    {
        CheckpointPrefixScan scan = new(currentCheckpoint, resolvedThrough.GetValueOrDefault(partitionId, -1));

        using SqliteCommand command = new(
            "SELECT id, type FROM logs WHERE partitionId = @partitionId AND id >= @from AND id <= @to ORDER BY id",
            shard.Connection,
            transaction);
        command.Parameters.AddWithValue("@partitionId", partitionId);
        command.Parameters.AddWithValue("@from", scan.NextId);
        command.Parameters.AddWithValue("@to", newCheckpoint);

        using SqliteDataReader reader = command.ExecuteReader();
        while (reader.Read())
        {
            RaftLogType type = reader.IsDBNull(1) ? RaftLogType.Proposed : (RaftLogType)reader.GetInt32(1);
            if (!scan.Visit(reader.GetInt64(0), type))
                break;
        }

        return scan;
    }

    /// <summary>
    /// Ids the Raft layer certified as committed whatever their stored type says, per partition. See
    /// <see cref="CertifyResolvedThrough"/>. Read and written under the partition's
    /// <see cref="ShardDatabase.Lock"/>; concurrent because partitions of other shards share it.
    /// </summary>
    private readonly ConcurrentDictionary<int, long> resolvedThrough = new();

    /// <inheritdoc/>
    public void CertifyResolvedThrough(int partitionId, long logIndex)
    {
        ShardDatabase? shard = TryOpenShard(ShardOf(partitionId));
        if (shard is null)
            return;

        lock (shard.Lock)
            resolvedThrough[partitionId] = Math.Max(resolvedThrough.GetValueOrDefault(partitionId, -1), logIndex);
    }

    /// <summary>
    /// Lowers the certified prefix to a truncation cut: a row written later at a truncated id is a new
    /// row. The caller holds <see cref="ShardDatabase.Lock"/>.
    /// </summary>
    private void ClampResolvedThrough(int partitionId, long afterLogId)
    {
        if (resolvedThrough.TryGetValue(partitionId, out long certified) && certified > afterLogId)
            resolvedThrough[partitionId] = afterLogId;
    }

    /// <inheritdoc/>
    public long RepairLastCheckpoint(int partitionId, long certifiedThrough)
    {
        ShardDatabase? shard = TryOpenShard(ShardOf(partitionId));
        if (shard is null)
            return -1;

        lock (shard.Lock)
        {
            if (disposed)
                return -1;

            long lastCheckpoint = GetLastCheckpointInternal(shard, partitionId);
            if (lastCheckpoint <= 0)
                return lastCheckpoint;

            try
            {
                // The common answer is "none": one walk over the retained rows below the last checkpoint.
                if (FirstUnresolvedBelow(shard, partitionId, certifiedThrough, lastCheckpoint) < 0)
                    return lastCheckpoint;

                // An installed snapshot boundary covers every row below it, so look again above it.
                long boundary = ScalarId(shard, partitionId, lastCheckpoint,
                    "SELECT MAX(id) FROM logs WHERE partitionId = @partitionId AND id <= @upper AND type = 3 "
                    + "AND COALESCE(timePhysical, 0) = 0 AND COALESCE(timeCounter, 0) = 0");

                long unresolved = FirstUnresolvedBelow(
                    shard, partitionId, Math.Max(certifiedThrough, boundary), lastCheckpoint);
                if (unresolved < 0)
                    return lastCheckpoint;

                long repaired = ScalarId(shard, partitionId, unresolved - 1,
                    "SELECT MAX(id) FROM logs WHERE partitionId = @partitionId AND id <= @upper AND type = 3");

                // No checkpoint row is left below it: the compacted prefix is then all that is certified.
                if (repaired < 0)
                    repaired = ScalarId(shard, partitionId, unresolved,
                        "SELECT MIN(id) - 1 FROM logs WHERE partitionId = @partitionId AND id <= @upper");
                if (repaired <= 0)
                    repaired = -1;

                using SqliteTransaction transaction = shard.Connection.BeginTransaction();
                try
                {
                    if (repaired > 0)
                        UpsertCheckpointInTransaction(shard, transaction, partitionId, repaired);
                    else
                        DeleteCheckpointInTransaction(shard, transaction, partitionId);

                    transaction.Commit();
                }
                catch
                {
                    transaction.Rollback();
                    throw;
                }

                logger.LogWarnLastCheckpointRepaired(partitionId, lastCheckpoint, unresolved, repaired);

                return repaired;
            }
            catch (Exception ex)
            {
                logger.LogError("RepairLastCheckpoint({PartitionId}): {Message}", partitionId, ex.Message);
                return lastCheckpoint;
            }
        }
    }

    /// <summary>
    /// Matches <see cref="CheckpointPrefixScan.IsUnresolved"/>: <see cref="RaftLogType.Proposed"/> (0),
    /// <see cref="RaftLogType.ProposedCheckpoint"/> (2), or a row with no type, which reads as proposed.
    /// </summary>
    private const string UnresolvedRowSql = "(type IS NULL OR type IN (0, 2))";

    /// <summary>
    /// Lowest id in <c>(aboveId, belowId)</c> whose row is neither committed nor rolled back, or -1.
    /// The caller holds <see cref="ShardDatabase.Lock"/>.
    /// </summary>
    private static long FirstUnresolvedBelow(ShardDatabase shard, int partitionId, long aboveId, long belowId)
    {
        using SqliteCommand command = new(
            "SELECT id FROM logs WHERE partitionId = @partitionId AND id > @above AND id < @below "
            + "AND " + UnresolvedRowSql + " ORDER BY id LIMIT 1",
            shard.Connection);
        command.Parameters.AddWithValue("@partitionId", partitionId);
        command.Parameters.AddWithValue("@above", aboveId);
        command.Parameters.AddWithValue("@below", belowId);
        object? result = command.ExecuteScalar();
        return result is null or DBNull ? -1 : Convert.ToInt64(result);
    }

    /// <summary>Runs a query that answers one id at or below <paramref name="upper"/>; -1 for no row.</summary>
    private static long ScalarId(ShardDatabase shard, int partitionId, long upper, string sql)
    {
        using SqliteCommand command = new(sql, shard.Connection);
        command.Parameters.AddWithValue("@partitionId", partitionId);
        command.Parameters.AddWithValue("@upper", upper);
        object? result = command.ExecuteScalar();
        return result is null or DBNull ? -1 : Convert.ToInt64(result);
    }

    /// <summary>Upserts the persisted last-checkpoint id for a partition inside <paramref name="transaction"/>.</summary>
    private static void UpsertCheckpointInTransaction(ShardDatabase shard, SqliteTransaction transaction, int partitionId, long value)
    {
        SqliteCommand command = GetOrCreateCheckpointUpsert(shard);
        command.Transaction = transaction;
        try
        {
            command.Parameters[0].Value = partitionId;
            command.Parameters[1].Value = value;
            command.ExecuteNonQuery();
        }
        finally
        {
            command.Transaction = null;
        }
    }

    /// <summary>
    /// Deletes the persisted last-checkpoint row for a partition inside <paramref name="transaction"/>
    /// (equivalent to "no checkpoint" — a subsequent read returns <c>-1</c>).
    /// </summary>
    private static void DeleteCheckpointInTransaction(ShardDatabase shard, SqliteTransaction transaction, int partitionId)
    {
        SqliteCommand command = GetOrCreateCheckpointDelete(shard);
        command.Transaction = transaction;
        try
        {
            command.Parameters[0].Value = partitionId;
            command.ExecuteNonQuery();
        }
        finally
        {
            command.Transaction = null;
        }
    }

    /// <summary>
    /// Highest <see cref="RaftLogType.CommittedCheckpoint"/> id whose id is <c>≤ upperIdInclusive</c>, or
    /// <c>-1</c> if none, read inside <paramref name="transaction"/>. Used ONLY on the rare truncation
    /// path that removes the recorded checkpoint, to recompute the surviving one — never on the read hot
    /// path (the whole point of the persisted value).
    /// </summary>
    private static long HighestCheckpointAtMostInTransaction(
        SqliteConnection connection, SqliteTransaction transaction, int partitionId, long upperIdInclusive)
    {
        using SqliteCommand command = new(
            "SELECT MAX(id) FROM logs WHERE partitionId = @partitionId AND type = @type AND id <= @upper",
            connection);
        command.Transaction = transaction;
        command.Parameters.AddWithValue("@partitionId", partitionId);
        command.Parameters.AddWithValue("@type", (int)RaftLogType.CommittedCheckpoint);
        command.Parameters.AddWithValue("@upper", upperIdInclusive);
        object? result = command.ExecuteScalar();
        return result is null or DBNull ? -1 : Convert.ToInt64(result);
    }

    private static RaftLog ReadLogRow(SqliteDataReader reader) => new()
    {
        Id       = reader.IsDBNull(0) ? 0 : reader.GetInt64(0),
        Term     = reader.IsDBNull(1) ? 0 : reader.GetInt64(1),
        Type     = reader.IsDBNull(2) ? RaftLogType.Proposed : (RaftLogType)reader.GetInt32(2),
        LogType  = reader.IsDBNull(3) ? "" : reader.GetString(3),
        LogData  = reader.IsDBNull(4) ? null : (byte[])reader[4],
        Time     = new(
            reader.IsDBNull(5) ? 0 : reader.GetInt32(5),
            reader.IsDBNull(6) ? 0 : reader.GetInt64(6),
            reader.IsDBNull(7) ? 0 : (uint)reader.GetInt64(7)
        )
    };

    private static SqliteCommand CreatePreparedUpsert(SqliteConnection connection)
    {
        const string sql = """
          INSERT INTO logs (id, partitionId, term, type, logType, log, timeNode, timePhysical, timeCounter)
          VALUES (@id, @partitionId, @term, @type, @logType, @log, @timeNode, @timePhysical, @timeCounter)
          ON CONFLICT(partitionId, id) DO UPDATE SET term=@term, type=@type, logType=@logType,
          log=@log, timeNode=@timeNode, timePhysical=@timePhysical, timeCounter=@timeCounter;
          """;

        SqliteCommand command = new(sql, connection);
        command.Parameters.Add("@id", SqliteType.Integer);
        command.Parameters.Add("@partitionId", SqliteType.Integer);
        command.Parameters.Add("@term", SqliteType.Integer);
        command.Parameters.Add("@type", SqliteType.Integer);
        command.Parameters.Add("@logType", SqliteType.Text);
        command.Parameters.Add("@log", SqliteType.Blob);
        command.Parameters.Add("@timeNode", SqliteType.Integer);
        command.Parameters.Add("@timePhysical", SqliteType.Integer);
        command.Parameters.Add("@timeCounter", SqliteType.Integer);
        command.Prepare();
        return command;
    }

    private static SqliteCommand GetOrCreatePreparedUpsert(ShardDatabase shard)
    {
        if (shard.PreparedUpsert is not null)
            return shard.PreparedUpsert;
        shard.PreparedUpsert = CreatePreparedUpsert(shard.Connection);
        return shard.PreparedUpsert;
    }

    /// <summary>
    /// Builds and prepares a command whose parameters are all <see cref="SqliteType.Integer"/>.
    /// All hot read lookups take only integer bind values (partitionId, id, term, limit), so this
    /// covers every prepared read command below.
    /// </summary>
    private static SqliteCommand CreatePreparedIntParamCommand(SqliteConnection connection, string sql, params string[] intParams)
    {
        SqliteCommand command = new(sql, connection);
        foreach (string parameter in intParams)
            command.Parameters.Add(parameter, SqliteType.Integer);
        command.Prepare();
        return command;
    }

    private static SqliteCommand GetOrCreateGetTermAt(ShardDatabase shard) =>
        shard.PreparedGetTermAt ??= CreatePreparedIntParamCommand(
            shard.Connection,
            "SELECT term FROM logs WHERE partitionId = @partitionId AND id = @id LIMIT 1",
            "@partitionId", "@id");

    private static SqliteCommand GetOrCreateGetTermAndTimeAt(ShardDatabase shard) =>
        shard.PreparedGetTermAndTimeAt ??= CreatePreparedIntParamCommand(
            shard.Connection,
            "SELECT term, timeNode, timePhysical, timeCounter FROM logs WHERE partitionId = @partitionId AND id = @id LIMIT 1",
            "@partitionId", "@id");

    private static SqliteCommand GetOrCreateGetCurrentTerm(ShardDatabase shard) =>
        shard.PreparedGetCurrentTerm ??= CreatePreparedIntParamCommand(
            shard.Connection,
            "SELECT term FROM logs WHERE partitionId = @partitionId ORDER BY id DESC LIMIT 1",
            "@partitionId");

    private static SqliteCommand GetOrCreateGetMaxLog(ShardDatabase shard) =>
        shard.PreparedGetMaxLog ??= CreatePreparedIntParamCommand(
            shard.Connection,
            "SELECT MAX(id) AS max FROM logs WHERE partitionId = @partitionId",
            "@partitionId");

    private static SqliteCommand GetOrCreateGetLastCheckpoint(ShardDatabase shard) =>
        shard.PreparedGetLastCheckpoint ??= CreatePreparedIntParamCommand(
            shard.Connection,
            "SELECT lastCheckpoint FROM checkpoints WHERE partitionId = @partitionId",
            "@partitionId");

    private static SqliteCommand GetOrCreateReadLogsRangeLimited(ShardDatabase shard) =>
        shard.PreparedReadLogsRangeLimited ??= CreatePreparedIntParamCommand(
            shard.Connection,
            """
             SELECT id, term, type, logType, log, timeNode, timePhysical, timeCounter
             FROM logs
             WHERE partitionId = @partitionId AND id >= @startIndex
             ORDER BY id ASC
             LIMIT @maxEntries;
             """,
            "@partitionId", "@startIndex", "@maxEntries");

    private static SqliteCommand GetOrCreateReadLogsRangeUnlimited(ShardDatabase shard) =>
        shard.PreparedReadLogsRangeUnlimited ??= CreatePreparedIntParamCommand(
            shard.Connection,
            """
             SELECT id, term, type, logType, log, timeNode, timePhysical, timeCounter
             FROM logs
             WHERE partitionId = @partitionId AND id >= @startIndex
             ORDER BY id ASC;
             """,
            "@partitionId", "@startIndex");

    private static SqliteCommand GetOrCreateCheckpointRead(ShardDatabase shard) =>
        shard.PreparedCheckpointRead ??= CreatePreparedIntParamCommand(
            shard.Connection,
            "SELECT lastCheckpoint FROM checkpoints WHERE partitionId = @partitionId",
            "@partitionId");

    private static SqliteCommand GetOrCreateCheckpointUpsert(ShardDatabase shard) =>
        shard.PreparedCheckpointUpsert ??= CreatePreparedIntParamCommand(
            shard.Connection,
            """
            INSERT INTO checkpoints (partitionId, lastCheckpoint)
            VALUES (@partitionId, @lastCheckpoint)
            ON CONFLICT(partitionId) DO UPDATE SET lastCheckpoint=@lastCheckpoint;
            """,
            "@partitionId", "@lastCheckpoint");

    private static SqliteCommand GetOrCreateCheckpointDelete(ShardDatabase shard) =>
        shard.PreparedCheckpointDelete ??= CreatePreparedIntParamCommand(
            shard.Connection,
            "DELETE FROM checkpoints WHERE partitionId = @partitionId",
            "@partitionId");

    private static SqliteCommand GetOrCreateTruncateProposed(ShardDatabase shard) =>
        shard.PreparedTruncateProposed ??= CreatePreparedIntParamCommand(
            shard.Connection,
            "DELETE FROM logs WHERE partitionId = @partitionId AND id > @afterLogId AND type IN (@proposed, @proposedCheckpoint)",
            "@partitionId", "@afterLogId", "@proposed", "@proposedCheckpoint");

    // Parameters are bound by ordinal below: SqliteParameterCollection's string indexer does a
    // linear case-insensitive name scan per access, which multiplied out to 9 scans per upserted
    // row. The ordinals follow the creation order in CreatePreparedUpsert /
    // CreatePreparedIntParamCommand, which is fixed by construction.
    private static void BindAndExecUpsert(SqliteCommand cmd, int partitionId, RaftLog log)
    {
        SqliteParameterCollection parameters = cmd.Parameters;
        parameters[0].Value = log.Id;
        parameters[1].Value = partitionId;
        parameters[2].Value = log.Term;
        parameters[3].Value = log.Type;
        parameters[4].Value = log.LogType is null ? DBNull.Value : (object)log.LogType;
        parameters[5].Value = log.LogData is null ? DBNull.Value : (object)log.LogData;
        parameters[6].Value = log.Time.N;
        parameters[7].Value = log.Time.L;
        parameters[8].Value = log.Time.C;
        cmd.ExecuteNonQuery();
    }

    // ── IDisposable ───────────────────────────────────────────────────────────

    private void ThrowIfDisposed()
    {
        if (disposed)
            throw DisposedException();
    }

    private ObjectDisposedException DisposedException() =>
        new(nameof(SqliteWAL), $"The SQLite WAL at '{path}' is disposed.");

    /// <summary>
    /// Closes every connection. Idempotent, and safe to call while other threads are still inside
    /// WAL calls (see the class summary's disposal note).
    ///
    /// <para>Order matters. <see cref="disposed"/> is set first, so no new shard or metadata
    /// connection can open. The <see cref="semaphore"/> round-trip then waits for a shard creation
    /// that passed its disposed check before the flag was set, so that shard is in
    /// <see cref="shards"/> when it is enumerated below. Each connection is then closed under its own
    /// lock, which waits for a command in flight on it and makes every later caller see the flag.</para>
    ///
    /// <para><see cref="semaphore"/> is deliberately not disposed: a late <see cref="TryOpenShard"/>
    /// can still be between its <c>Wait</c> and <c>Release</c>, and a disposed semaphore would turn that
    /// release into an <see cref="ObjectDisposedException"/>. It owns no unmanaged handle, because
    /// <c>AvailableWaitHandle</c> is never read.</para>
    /// </summary>
    public void Dispose()
    {
        if (Interlocked.Exchange(ref disposeStarted, 1) != 0)
            return;

        GC.SuppressFinalize(this);
        disposed = true;

        semaphore.Wait();
        semaphore.Release();

        lock (_metaDataLock)
        {
            metaDataConnection?.Dispose();
            metaDataConnection = null;
        }

        foreach (ShardDatabase shard in shards.Values)
        {
            lock (shard.Lock)
                shard.DisposeResources();
        }
    }
}
