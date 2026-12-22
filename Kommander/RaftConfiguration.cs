
namespace Kommander;

/// <summary>
/// Complete configuration for a Kommander Raft node.
///
/// <para>Pass an instance to <see cref="RaftManager"/> at construction time.
/// All properties have production-safe defaults; the minimum required fields are
/// <see cref="Host"/>, <see cref="Port"/>, and either <see cref="NodeId"/> or
/// <see cref="NodeName"/> (from which an id is derived).</para>
///
/// <para>Properties are grouped by subsystem:</para>
/// <list type="bullet">
///   <item>Node identity — <see cref="NodeName"/>, <see cref="NodeId"/>, <see cref="Host"/>, <see cref="Port"/>.</item>
///   <item>Transport — <see cref="GrpcScheme"/>, <see cref="HttpScheme"/>, <see cref="HttpTimeout"/>,
///       <see cref="HttpVersion"/>, <see cref="TransportSecurity"/>.</item>
///   <item>Raft timing — <see cref="HeartbeatInterval"/>, <see cref="StartElectionTimeout"/>,
///       <see cref="EndElectionTimeout"/>, <see cref="VotingTimeout"/>, and related fields.</item>
///   <item>WAL scheduler — <see cref="MaxWalQueueDepthPerPartition"/>, <see cref="MaxWalBatchSize"/>,
///       <see cref="MaxWalGroupBatchPartitions"/>, etc.</item>
///   <item>gRPC channel pool — <see cref="GrpcChannelsPerNode"/>, <see cref="GrpcEnableMultipleHttp2Connections"/>.</item>
///   <item>Quiescence — <see cref="EnableQuiescence"/>, <see cref="QuiesceAfter"/>.</item>
///   <item>SWIM failure detector — <see cref="PingInterval"/>, <see cref="PingTimeout"/>, <see cref="SuspicionTimeout"/>.</item>
///   <item>Gossip — <see cref="GossipInterval"/>, <see cref="GossipFanout"/>.</item>
///   <item>WAL compaction — <see cref="CompactEveryOperations"/>, <see cref="CompactNumberEntries"/>, <see cref="MaxEntriesPerCompaction"/>.</item>
/// </list>
///
/// <para>Call <see cref="Validate"/> before starting the node to catch invariant
/// violations (e.g., quiescence requires an active SWIM detector).</para>
/// </summary>
public class RaftConfiguration
{
    private RaftTransportSecurityOptions transportSecurity = new();

    // ── Node identity ─────────────────────────────────────────────────────────

    /// <summary>
    /// Human-readable name for this node, used in log messages and as a seed for
    /// <see cref="NodeId"/> when <see cref="NodeId"/> is not set.
    /// If left <see langword="null"/> or empty, <see cref="Environment.MachineName"/>
    /// is used.  Does not need to be globally unique; <see cref="NodeId"/> is the
    /// authoritative identity.
    /// </summary>
    public string? NodeName { get; set; }

    /// <summary>
    /// Numeric identity for this node, unique within the cluster.
    /// Used in vote requests, append-entries RPCs, and membership log entries.
    /// When set to 0 or a negative value, the runtime derives the id automatically
    /// as a stable hash of <see cref="NodeName"/> (or <see cref="Environment.MachineName"/>).
    /// Set an explicit positive value when you need a deterministic id independent
    /// of the machine name.
    /// </summary>
    public int NodeId { get; set; }

    /// <summary>
    /// Hostname or IP address advertised to peer nodes for inbound gRPC and HTTP
    /// connections.  Must be reachable by all other cluster members.
    /// Example: <c>"node1.internal"</c> or <c>"10.0.0.1"</c>.
    /// </summary>
    public string? Host { get; set; }

    /// <summary>
    /// TCP port the node listens on for gRPC (and optionally REST) connections.
    /// All peer nodes must be able to reach this port.
    /// </summary>
    public int Port { get; set; }

    /// <summary>
    /// Number of data partitions created during cluster bootstrap (first-ever
    /// leader election on partition 0).  Partition 0 (the system partition) is
    /// always present and is not counted here.  The value is written into the
    /// committed partition map and ignored on subsequent restarts.
    /// Default 1.
    /// </summary>
    public int InitialPartitions { get; set; } = 1;

    /// <summary>
    /// Upper bound on how many data partitions the committed partition map may hold.
    /// <b>0 (the default) means no bound</b>, today's behavior.
    /// <para>Every partition is a standing cost on each replica that hosts it: a WAL segment set,
    /// elections, heartbeats, check-quorum, snapshot and checkpoint work, and file handles. A
    /// consumer that creates partitions in a loop (a bug, or a client that drives range splits)
    /// can grow that cost until the nodes fall over. When &gt; 0, the system leader refuses a
    /// <see cref="IRaft.CreatePartitionAsync"/> or <see cref="IRaft.SplitPartitionAsync"/> that
    /// would go past the bound with <see cref="Data.RaftOperationStatus.PartitionLimitReached"/>,
    /// before the map changes: nothing is proposed and no partition id is spent.</para>
    /// <para>The count covers every map entry that is not <see cref="System.RaftPartitionState.Removed"/>,
    /// excluding the system partition (0). <c>Splitting</c> and <c>Draining</c> entries count,
    /// because they still hold resources. A create of an id that is already <c>Active</c> stays
    /// idempotent at the bound (it adds nothing), and the bootstrap layout is never refused —
    /// <see cref="Validate"/> refuses an <see cref="InitialPartitions"/> above the bound instead.</para>
    /// <para>The bound is per cluster, not per node. Only the system-partition leader checks it, so
    /// <b>configure the same value on every node</b>: a leader change otherwise changes the effective
    /// bound.</para>
    /// </summary>
    public int MaxPartitions { get; set; }

    // ── Transport ─────────────────────────────────────────────────────────────

    /// <summary>
    /// URL scheme prepended to peer endpoints when the REST transport sends HTTP
    /// requests (e.g. <c>"https://"</c> or <c>"http://"</c>).
    /// This field is validated against <see cref="RaftTransportSecurityOptions.RequireTls"/>:
    /// if TLS is required but the scheme is plain HTTP a startup error is thrown.
    /// For gRPC connections, use <see cref="GrpcScheme"/> instead.
    /// Default <c>"https://"</c>.
    /// </summary>
    public string? HttpScheme { get; set; } = "https://";

    /// <summary>
    /// URL scheme prepended to peer endpoints when opening gRPC channels.
    /// Override to <c>"http://"</c> in test environments that use cleartext HTTP/2
    /// (requires <c>SocketsHttpHandler.Http2UnencryptedSupport</c> to be enabled).
    /// Default <c>"https://"</c>.
    /// </summary>
    public string GrpcScheme { get; set; } = "https://";

    /// <summary>
    /// Transport security and node authentication settings for network transports.
    /// Controls TLS requirements, shared-secret bearer tokens, certificate
    /// thumbprint pinning, and allowed clock skew for HMAC-signed requests.
    /// </summary>
    public RaftTransportSecurityOptions TransportSecurity
    {
        get => transportSecurity;
        set => transportSecurity = value ?? new();
    }

    /// <summary>
    /// Legacy bearer token for HTTP requests. Prefer <see cref="TransportSecurity"/>
    /// and <see cref="RaftTransportSecurityOptions.SharedSecret"/> for node
    /// authentication configuration.
    /// </summary>
    [Obsolete("Use TransportSecurity.SharedSecret or other TransportSecurity settings instead.")]
    public string? HttpAuthBearerToken { get; set; } = "";

    /// <summary>
    /// Timeout in seconds applied to outbound REST HTTP requests.
    /// Tune in proportion to your network round-trip time; the default (5 s)
    /// suits LAN clusters.  gRPC calls use stream-level deadlines set by the
    /// caller rather than this global timeout.
    /// Default 5.
    /// </summary>
    public int HttpTimeout { get; set; } = 5;

    /// <summary>
    /// HTTP protocol version string sent on REST transport requests
    /// (e.g. <c>"2.0"</c> for HTTP/2, <c>"1.1"</c> for HTTP/1.1).
    /// Has no effect on gRPC channels, which always use HTTP/2.
    /// Default <c>"2.0"</c>.
    /// </summary>
    public string? HttpVersion { get; set; } = "2.0";

    // ── Raft timing ───────────────────────────────────────────────────────────

    /// <summary>
    /// How often the leader sends Raft AppendEntries heartbeats to each follower
    /// to maintain authority and reset their election timers.  Must be well below
    /// <see cref="StartElectionTimeout"/> — a common guideline is
    /// <c>HeartbeatInterval ≤ StartElectionTimeout / 5</c>.
    /// This is distinct from the SWIM <see cref="PingInterval"/>, which is used
    /// by the node-level failure detector independently of Raft partition state.
    /// Default 500 ms.
    /// </summary>
    public TimeSpan HeartbeatInterval { get; set; } = TimeSpan.FromMilliseconds(500);

    /// <summary>
    /// De-duplication window for per-node heartbeat sends.  If the leader already
    /// sent a heartbeat to a specific follower within this duration, the current
    /// <c>CheckLeader</c> tick skips it.  This prevents redundant sends when
    /// <see cref="CheckLeaderInterval"/> fires more frequently than
    /// <see cref="HeartbeatInterval"/>. Measured on the monotonic tick source, like every
    /// other elapsed-time gate — never by HLC subtraction, which a skewed peer's timestamp
    /// freezes (that shape silenced heartbeats and the repair path entirely).
    /// Must stay below <see cref="HeartbeatInterval"/>, or every timer-driven heartbeat
    /// round is skipped and only forced rounds (promotion, read-index) ever reach peers.
    /// <see cref="TimeSpan.Zero"/> disables the window (the skip is strictly-less-than).
    /// Default 100 ms.
    /// </summary>
    public TimeSpan RecentHeartbeat { get; set; } = TimeSpan.FromMilliseconds(100);

    /// <summary>
    /// How long a candidate waits after broadcasting RequestVote RPCs before
    /// checking whether a quorum of votes has arrived.  If quorum is not reached
    /// within this window the election round is abandoned and restarted with a
    /// new randomised timeout.
    /// Default 1500 ms.
    /// </summary>
    public TimeSpan VotingTimeout { get; set; } = TimeSpan.FromMilliseconds(1500);

    /// <summary>
    /// Interval at which the Raft timer service fires the <c>CheckLeader</c> pass —
    /// the heartbeat send loop (on leaders) and the election-timeout check (on
    /// followers).  Smaller values give tighter heartbeat jitter control but add
    /// timer overhead.
    /// Default 250 ms.
    /// </summary>
    public TimeSpan CheckLeaderInterval { get; set; } = TimeSpan.FromMilliseconds(250);

    /// <summary>
    /// Grace period after node startup before the periodic Raft and SWIM timers
    /// begin firing.  Allows the node time to restore WAL state and join the
    /// cluster before participating in elections.
    /// Default 2500 ms.
    /// </summary>
    public TimeSpan TimerInitialDelay { get; set; } = TimeSpan.FromMilliseconds(2500);

    /// <summary>
    /// The single source of monotonic ticks for every elapsed-time gate in this node.
    ///
    /// <para>Default is <see cref="Time.SystemMonotonicTickSource.Instance"/>, the process
    /// clock. Production must not change it. A Deterministic Simulation Testing (DST) run
    /// replaces it with a tick source that the harness advances explicitly, which is what makes
    /// an election, a heartbeat round, or a backfill pause replayable from a seed.</para>
    ///
    /// <para>Consensus-path code reads ticks from here, never from
    /// <c>Stopwatch.GetTimestamp()</c>. See <see cref="Time.IMonotonicTickSource"/> for the
    /// rule and for the repository check that enforces it.</para>
    /// </summary>
    public Time.IMonotonicTickSource TickSource { get; set; } = Time.SystemMonotonicTickSource.Instance;

    /// <summary>
    /// When false, <see cref="RaftTimerService.Start"/> registers no wall-clock timers.
    /// The recurring operations still run, but only when a caller invokes the trigger methods
    /// (<see cref="RaftTimerService.TriggerCheckLeader"/> and its siblings) itself, through
    /// <see cref="RaftManager.TimerService"/>.
    ///
    /// <para>Default is true, so production is unchanged. A DST run sets it to false and posts
    /// each tick from the simulation scheduler, which turns "time passed" into an explicit,
    /// recordable event instead of a race against the thread pool.</para>
    ///
    /// <para>This flag does not affect <see cref="RaftPartition"/> timeout arithmetic. Election
    /// and heartbeat timeouts are still measured against <see cref="TickSource"/>; the flag only
    /// controls who calls the trigger.</para>
    /// </summary>
    public bool EnableInternalTimers { get; set; } = true;

    /// <summary>
    /// When false, this node owns no scheduling threads of its own. The partition executors, the
    /// write-ahead-log write scheduler, and the outbound transport dispatcher all stop creating
    /// threads, and a driver advances each of them explicitly. Write-ahead-log reads run on the
    /// calling thread.
    ///
    /// <para>Default is true, so production is unchanged. Only a deterministic simulation sets it
    /// to false, and it is the switch that makes a run replayable: with it on, "the executor made
    /// progress" and "the reply was sent" happen whenever the thread pool decides, which is enough
    /// to make two runs of one seed diverge even though every timeout reads
    /// <see cref="TickSource"/>.</para>
    ///
    /// <para>It requires <see cref="EnableSharedExecutorPool"/>, because a partition executor on
    /// its own dedicated thread has nothing to pump. <see cref="Validate"/> enforces that.</para>
    ///
    /// <para>Never set this in production. Nothing would run.</para>
    ///
    /// <para>The thread-free build (<c>KOMMANDER_THREAD_FREE</c>) cannot create threads, so there
    /// the default is false and <see cref="Validate"/> refuses true. That build pumps the node with
    /// <see cref="EnableHostPumpedScheduling"/> instead of a simulator.</para>
    /// </summary>
#if KOMMANDER_THREAD_FREE
    public bool EnableInternalSchedulingThreads { get; set; }
#else
    public bool EnableInternalSchedulingThreads { get; set; } = true;
#endif

#if KOMMANDER_THREAD_FREE
    /// <summary>
    /// When true, the node pumps its own scheduling work as async continuations on the ambient
    /// scheduler: the partition executors, the write-ahead-log write scheduler, and the outbound
    /// transport dispatcher. On single-threaded WebAssembly the ambient scheduler is the browser
    /// event loop. No <see cref="Thread"/> is created.
    ///
    /// <para>Exists only in the thread-free build (<c>KOMMANDER_THREAD_FREE</c>), which is the
    /// <c>-browser</c> target frameworks of the package, or a build with
    /// <c>-p:KommanderThreadFree=true</c>. Default is true there, so a browser host needs no
    /// configuration to get a running node.</para>
    ///
    /// <para>It reuses the manual-execution paths of
    /// <see cref="EnableInternalSchedulingThreads"/> = false, and requires that setting and
    /// <see cref="EnableSharedExecutorPool"/>. Set it to false only when something else pumps the
    /// node, which is what a deterministic simulation does. With it false and no external driver,
    /// nothing runs.</para>
    /// </summary>
    public bool EnableHostPumpedScheduling { get; set; } = true;
#endif

    /// <summary>
    /// Interval at which the timer service refreshes the in-memory membership view
    /// and triggers gossip exchange rounds.  This is also the cadence at which
    /// SWIM-triggered membership changes (additions, evictions) are reflected in the
    /// local routing tables.
    /// Default 5000 ms.
    /// </summary>
    public TimeSpan UpdateNodesInterval { get; set; } = TimeSpan.FromMilliseconds(5000);

    /// <summary>
    /// Lower bound of the randomised election timeout range (milliseconds).
    /// When a follower has not received a Raft heartbeat from a leader for a
    /// duration drawn from [<see cref="StartElectionTimeout"/>,
    /// <see cref="EndElectionTimeout"/>], it transitions to Candidate and starts
    /// a new election.  Randomisation staggers elections across nodes so multiple
    /// candidates do not collide repeatedly.
    /// Default 2000 ms.
    /// </summary>
    public int StartElectionTimeout { get; set; } = 2000;

    /// <summary>
    /// Upper bound of the randomised election timeout range (milliseconds).
    /// Must be greater than <see cref="StartElectionTimeout"/>.  A wider range
    /// reduces the probability of simultaneous elections in large clusters at the
    /// cost of higher worst-case failover latency.
    /// Default 4000 ms.
    /// </summary>
    public int EndElectionTimeout { get; set; } = 4000;

    /// <summary>
    /// Has no effect. A failed election draws a fresh random timeout from
    /// [<see cref="StartElectionTimeout"/>, <see cref="EndElectionTimeout"/>) instead of backing off,
    /// because incremental backoff converged the candidates on one timeout and caused split-vote livelock.
    /// </summary>
    [Obsolete("Has no effect: a failed election draws a fresh random timeout instead of backing off.")]
    public int StartElectionTimeoutIncrement { get; set; } = 100;

    /// <summary>
    /// Has no effect. See <see cref="StartElectionTimeoutIncrement"/>.
    /// </summary>
    [Obsolete("Has no effect: a failed election draws a fresh random timeout instead of backing off.")]
    public int EndElectionTimeoutIncrement { get; set; } = 200;

    /// <summary>
    /// When set, election timeouts are derived from a deterministic combination of this seed, the
    /// partition id, and the <b>local node id</b> (rather than <see cref="Random.Shared"/>), making
    /// leader election reproducible for a given seed. Mixing in the node id is essential: it gives each
    /// node in a partition its <b>own</b> sequence, so a symmetric split vote is broken by the differing
    /// per-node timeouts. Seeding on <c>seed ^ partitionId</c> alone would give every node in a partition
    /// the identical sequence — they would keep retrying at the same instant and never converge, the
    /// opposite of what randomisation is for. Leave <c>null</c> (the default) for normal randomised
    /// behaviour in production.
    /// </summary>
    public int? ElectionTimeoutSeed { get; set; }

    // ── Observability ─────────────────────────────────────────────────────────

    /// <summary>
    /// What the consensus invariant checks do when a rule is violated (see
    /// <see cref="Diagnostics.RaftInvariants"/>). Defaults to
    /// <see cref="Diagnostics.RaftInvariants.DefaultPolicy"/>: throw in a debug build, log and
    /// count in a release build.
    ///
    /// <para>This is a diagnostic setting only. No value changes what the protocol does, so
    /// lowering it can hide a defect but can never cause one. Raise it to
    /// <see cref="Diagnostics.RaftInvariantPolicy.Throw"/> in a release chaos run to convert the
    /// first divergence into a crash with a stack trace at the offending transition.</para>
    ///
    /// <para><b>Process-wide.</b> The checker holds one static policy, so in a process that hosts
    /// several <see cref="RaftManager"/> instances the last one to start wins.</para>
    /// </summary>
    public Diagnostics.RaftInvariantPolicy InvariantChecks { get; set; } = Diagnostics.RaftInvariants.DefaultPolicy;

    /// <summary>
    /// Fences that the host turns off on purpose, keyed by the option name that
    /// <see cref="RaftSafetyOptionAudit"/> reports, with the reason as the value. Empty by default.
    ///
    /// <para>The startup audit logs a weakened fence at Warning, because it cannot tell a host's
    /// deliberate choice from an operator's mistake. A host whose topology makes a fence useless
    /// marks it here, and the audit then logs that fence at Information with the reason. Example: a
    /// standalone node whose other voters are in-process witnesses that store nothing turns off
    /// <see cref="EnableCheckQuorum"/> and <see cref="BackfillEnabled"/>, because no other node can
    /// lead and no witness needs catch-up.</para>
    ///
    /// <para>A mark changes only the log level. It never changes an option value, and the fence
    /// still appears in <see cref="GetSafetyOptionDeviations"/>. A mark on a fence that is on has
    /// no effect. Any option the audit reports can be marked, the transport-security options
    /// included.</para>
    ///
    /// <para><see cref="Validate"/> refuses a null map, a key that is not in
    /// <see cref="RaftSafetyOptionAudit.ReportableOptions"/>, and a blank reason. A misspelled key
    /// would otherwise leave the Warning in place with nothing to say why. Keys are compared
    /// ordinally, so spell nested options as the audit does, for example
    /// <c>TransportSecurity.RequireTls</c>.</para>
    /// </summary>
    public IReadOnlyDictionary<string, string> IntendedFenceDeviations { get; set; } =
        new Dictionary<string, string>(StringComparer.Ordinal);

    /// <summary>
    /// Endpoints that are <c>Voter</c> members of the committed roster but hold no data and never
    /// lead. Empty by default. Example: a standalone node whose other two voters are in-process
    /// witnesses that grant votes and acknowledge appends, so that the one real node can elect
    /// itself, but that store nothing.
    ///
    /// <para><b>Why the host must declare them.</b> The roster carries only an endpoint and a role,
    /// so a placeholder looks like any other voter. Every check that asks "does a voter remain
    /// after this removal" then counts it, and the removal of the only real node commits. That node
    /// is then out of its own roster with no node left that can lead, and a restart restores the
    /// same roster. The data stays on disk and nothing can serve it.</para>
    ///
    /// <para><b>What changes.</b> Only the removal checks. A member removal, a
    /// <c>Voter -&gt; Leaving</c> transition, or a replica removal that leaves no voter outside
    /// this set is refused with <see cref="Data.RaftOperationStatus.InsufficientVoters"/>, and
    /// <see cref="IRaft.RequestLeaveAsync"/> returns
    /// <see cref="Data.LeaveClusterOutcome.RefusedInsufficientVoters"/> with nothing committed.
    /// <see cref="IRaft.LeaveCluster"/> skips its removal round trip when every other voter is in
    /// the set, as it does for a single-voter roster.</para>
    ///
    /// <para><b>What does not change.</b> Vote majorities and commit quorums still count these
    /// endpoints. A standalone node needs them to elect itself and to commit.</para>
    ///
    /// <para>Endpoints are compared ordinally, in the <c>host:port</c> form the roster stores.
    /// <see cref="Validate"/> refuses a null collection, a blank entry, and the local endpoint: a
    /// node that declares itself a placeholder would not count itself as a holder of data. The
    /// checks run at the system-partition leader, so every node of a cluster must declare the same
    /// set.</para>
    /// </summary>
    public IReadOnlyCollection<string> PlaceholderVoters { get; set; } = [];

    /// <summary>
    /// True when <paramref name="endpoint"/> is in <see cref="PlaceholderVoters"/>. The removal
    /// checks use this to count only the voters that hold data. Ordinal comparison, whatever
    /// collection type the host supplied, because the roster compares endpoints ordinally.
    /// </summary>
    internal bool IsPlaceholderVoter(string endpoint)
    {
        IReadOnlyCollection<string>? placeholders = PlaceholderVoters;

        if (placeholders is null || placeholders.Count == 0)
            return false;

        foreach (string placeholder in placeholders)
        {
            if (string.Equals(placeholder, endpoint, StringComparison.Ordinal))
                return true;
        }

        return false;
    }

    /// <summary>
    /// Warning threshold (milliseconds) for the per-partition state-machine executor.
    /// If processing a single operation takes longer than this value, a warning is
    /// emitted to the logger to help identify scheduling hot spots.
    /// Set to 0 to disable slow-processing warnings.
    /// Default 50 ms.
    /// </summary>
    public int SlowRaftStateMachineLog { get; set; } = 50;

    /// <summary>
    /// Has no effect: nothing reads this option. Use <see cref="WalStallWarnThreshold"/> to be warned
    /// about a slow WAL.
    /// </summary>
    [Obsolete("Has no effect. Use WalStallWarnThreshold.")]
    public int SlowRaftWALMachineLog { get; set; } = 25;

    // ── I/O thread pools ──────────────────────────────────────────────────────

    /// <summary>
    /// Number of background threads in the <see cref="WAL.IO.FairReadScheduler"/>
    /// pool used to serve WAL read requests (log replay, snapshot reads).
    /// Increase on storage-bound nodes or when read-heavy workloads (e.g. follower
    /// log reconstruction) saturate the default pool.
    /// Default 8.
    /// </summary>
    public int ReadIOThreads { get; set; } = 8;

    /// <summary>
    /// Number of worker threads in the <see cref="WAL.IO.FairWalScheduler"/> pool
    /// that flush WAL write batches to storage. Each thread can hold one
    /// cross-partition group-commit batch at a time; per-partition FIFO ordering
    /// is always preserved regardless of this value (a partition is only ever
    /// drained by one worker at a time).
    ///
    /// <para>Defaults to 4 because RocksDB coalesces concurrent sync writes for us:
    /// its write path elects a <em>write-group leader</em> that performs a single
    /// WAL append + fsync covering every writer that joined the group, so multiple
    /// in-flight <c>db.Write(sync)</c> calls ride the <em>same</em> flush rather than
    /// each forcing its own fsync. With a single worker, WAL flushes are fully
    /// serialized — each write (including its fsync) completes before the next
    /// begins — so there is never a second write in flight to join the group; the
    /// device sits idle through every fsync and throughput is fsync-latency-bound.
    /// Several workers keep multiple writes in flight, letting RocksDB's group
    /// commit overlap their fsync latency; benchmarks showed a single worker
    /// materially reduced write throughput versus 4. The scheduler's per-worker
    /// coalescing of ready partitions into one <c>db.Write</c> still applies on top
    /// of this, giving two layers of batching.</para>
    ///
    /// <para>4 balances write concurrency against write-group mutex contention on
    /// the shared WAL; raise it further only if benchmarks on your storage show
    /// additional overlap. This is safe for a shared-WAL backend precisely because
    /// group commit merges the concurrent writes — it does not multiply fsyncs.</para>
    /// </summary>
    public int WriteIOThreads { get; set; } = 4;

    // ── Backpressure and admission control ────────────────────────────────────

    /// <summary>
    /// Maximum number of client proposals that may be queued in a partition executor
    /// at one time (pending + in-drain). When this limit is reached, new proposals are
    /// rejected with <see cref="Data.RaftOperationStatus.ProposalQueueFull"/> so client
    /// traffic cannot consume unbounded memory or starve control-plane operations.
    /// Set to 0 or a negative value to disable the per-partition limit (not recommended
    /// in production; leaves the queue unbounded).
    /// </summary>
    public int MaxQueuedClientProposalsPerPartition { get; set; } = 2048;

    /// <summary>
    /// Per-partition pending write queue depth limit for the WAL scheduler.
    /// When a partition's queue reaches this depth the WAL scheduler throws
    /// <see cref="WAL.IO.BackpressureExceededException"/> so WAL write pressure
    /// propagates back to the Raft state machine before log memory grows unbounded.
    /// A refused proposal or checkpoint answers <see cref="Data.RaftOperationStatus.ProposalQueueFull"/>.
    /// A refused <c>CommitLogs</c> or <c>RollbackLogs</c> throws the exception to its caller.
    /// </summary>
    public int MaxWalQueueDepthPerPartition { get; set; } = 4096;

    /// <summary>
    /// Global pending write queue depth limit across all partitions in the WAL scheduler.
    /// Bounds the total aggregate WAL memory independent of partition count.
    /// Set to 0 to disable the global cap (only per-partition limits apply).
    /// </summary>
    public int MaxGlobalWalQueueDepth { get; set; }

    /// <summary>
    /// Maximum number of WAL write operations batched into a single storage flush.
    /// Larger batches reduce per-call overhead at the cost of higher individual latency.
    /// </summary>
    public int MaxWalBatchSize { get; set; } = 256;

    /// <summary>
    /// Has no effect: nothing reads this option. The <c>shardCount</c> argument of the
    /// <see cref="WAL.SqliteWAL"/> constructor sets the shard count of a new data directory.
    /// </summary>
    [Obsolete("Has no effect. Pass shardCount to the SqliteWAL constructor.")]
    public int SqliteWalShardCount { get; set; }

    /// <summary>
    /// Maximum number of partitions coalesced into a single <c>walAdapter.Write</c>
    /// call (cross-partition group commit).  When multiple partitions are ready
    /// simultaneously a worker drains up to this many of them and issues one
    /// storage write — for RocksDB this is one <c>db.Write</c> / one fsync
    /// regardless of partition count.
    ///
    /// <para><b>SQLite note:</b> SQLite stores partitions in shard databases (<c>partitionId mod
    /// shardCount</c>), so a group-commit batch still issues one transaction per shard.
    /// If one partition's write fails the entire batch's status is set to
    /// <c>Errored</c>, which means partitions that committed successfully will
    /// receive a spurious error completion and their proposers will retry.  The
    /// upsert is idempotent (<c>ON CONFLICT DO UPDATE</c>) so retries are safe, but
    /// cross-partition failure propagation is wider than with per-partition writes.  RocksDB is
    /// not affected (atomic <c>WriteBatch</c>).</para>
    ///
    /// Defaults to <see cref="WAL.IO.FairWalScheduler.DefaultMaxGroupBatchPartitions"/> (64).
    /// </summary>
    public int MaxWalGroupBatchPartitions { get; set; } = WAL.IO.FairWalScheduler.DefaultMaxGroupBatchPartitions;

    /// <summary>
    /// Deferred group-commit linger window, in milliseconds. When greater than zero,
    /// a WAL worker that has dequeued its first ready partition will briefly wait to
    /// gather <em>more</em> ready partitions before issuing the single group fsync,
    /// rather than fsyncing whatever is ready at that instant
    /// (<see cref="WAL.IO.FairWalScheduler"/>'s default <em>opportunistic</em> batching).
    ///
    /// <para>This trades a bounded latency floor for denser batches. It pays off only
    /// because a single fsync is far more expensive (tens of ms) than the window: on
    /// paths where ready partitions arrive spread out — notably the follower append
    /// path, whose appends are paced by replication RPCs rather than arriving all at
    /// once like a leader's local proposes — coalescing them into one fsync removes
    /// real time from the propose quorum's critical path.</para>
    ///
    /// <para>The window is <b>evidence-gated</b>: a worker enters a timed wait only
    /// while some other partition has enqueued work that has not yet reached any write
    /// batch — work guaranteed to become ready shortly — and an arrival ends the wait
    /// immediately. When nothing can arrive (sequential or closed-loop load, where the
    /// next operation is caused by the completion of the very flush that would wait),
    /// the worker flushes immediately and the linger costs nothing. The wait is bounded
    /// by this window and by <see cref="MaxWalGroupBatchPartitions"/> (a full batch
    /// fsyncs immediately); timed-wait granularity is ~1 ms, so sub-millisecond
    /// remainders round up to ~1 ms.</para>
    ///
    /// <para>Defaults to <c>0</c> (disabled — behaviour is byte-for-byte the prior
    /// opportunistic batching). Enable and measure before relying on it.</para>
    /// </summary>
    public int WalGroupCommitLingerMs { get; set; }

    /// <summary>
    /// Upper bound of the return window of the WAL write scheduler: the longest time a synced write
    /// is held for partitions that are expected to come back, so that they share its sync.
    ///
    /// <para><b>What it is for.</b> A partition that is written in a closed loop (the next proposal
    /// is sent when the previous one is acknowledged) comes back a moment after the synced write that
    /// carried it ends. A scheduler that writes whatever is ready at once starts the next synced
    /// write in that moment, without the partitions that are about to return. On a store that runs
    /// one synced write at a time those partitions then wait for that write and pay their own after
    /// it: the partitions of a node split into two groups that take turns, and a proposal round
    /// costs two syncs where one is enough. With this window the scheduler does not start a synced
    /// write while one that carries such partitions is in progress, and after it ends it waits for
    /// them before it starts the next. Measured on one node with four partitions, RocksDB with
    /// sync writes: a round fell from two syncs to one.</para>
    ///
    /// <para>The same holds inside one partition that several writers share: the writers split into
    /// two groups that take turns. A partition therefore counts as back when as many operations
    /// returned as its last synced write carried, not at the first of them.</para>
    ///
    /// <para><b>What it costs.</b> The window in use is half of the measured duration of a synced
    /// write, and at most this value. A partition is waited for only when its last returns were
    /// inside the window (or by the rule for replicated partitions below); one that was waited for
    /// and did not come is not expected again until it has returned at once several times in a
    /// row. A sequential writer on one partition, a writer with a pause between its writes, and a
    /// one-off write are not delayed. The arrival of the
    /// last expected partition ends the wait at once; only a wrong guess waits for the whole window,
    /// and a timed wait is rounded up to about 1 ms.</para>
    ///
    /// <para><b>Where it applies.</b> Only to a store that serializes its synced writes
    /// (<see cref="WAL.IWAL.SerializesSyncedWrites"/>: <c>RocksDbWAL</c> with sync writes on), only
    /// when the scheduler runs its own threads, and only once a synced write takes at least 200 µs.
    /// It has no effect on the in-memory and SQLite stores or on a fast device.</para>
    ///
    /// <para><b>Replicated partitions.</b> The scheduler learns the pattern from this node's own
    /// writes: a partition is expected back when its next write follows the end of its synced write
    /// on this node. That is so for a single-voter partition. With several voters the next proposal
    /// follows the quorum, which another node's write can complete earlier or later than this
    /// node's, so that pattern is rarely seen. The scheduler then uses a second rule: a partition
    /// whose next write follows its commit marker at once is written in a closed loop through its
    /// commits, and it is expected back after its synced write for as long as more than one return
    /// in three comes inside the window. Measured on three and five nodes with a simulated device
    /// (one disk for each node), four partitions with one writer each, one partition with sixteen,
    /// and four with four: a round fell from two syncs or more to between one and one and a half.
    /// These runs had no network latency; a cluster of real machines can differ.</para>
    ///
    /// <para>It is independent of <see cref="WalGroupCommitLingerMs"/>. With both on, the linger can
    /// wait for partitions that the return window already holds, so leave the linger off unless a
    /// measurement says otherwise.</para>
    ///
    /// <para>It changes when a batch is written and nothing else: not what is written, not whether
    /// it is synced, not the order of completions. <see cref="TimeSpan.Zero"/> turns it off, and so
    /// does any value below 100 µs. Default 1 ms.</para>
    /// </summary>
    public TimeSpan WalGroupCommitReturnWindow { get; set; } = WAL.IO.FairWalScheduler.DefaultReturnWindow;

    /// <summary>
    /// Single-fsync commit fast path. When enabled, an <c>autoCommit</c> single-round
    /// proposal releases its client ticket as soon as the <b>propose quorum is durable</b>
    /// — i.e. a quorum already holds the entry on disk — instead of waiting for the
    /// leader's own second (commit) fsync. The per-entry <c>Committed</c> record is still
    /// written afterward; only the moment the client is acknowledged moves earlier.
    ///
    /// <para>This removes one serial fsync from the client's critical path, which is what
    /// the set-p50 symptom reflects (a write blocked on two serial fsyncs of its own).
    /// It does <b>not</b> weaken durability: propose-quorum-durable is the true Raft commit
    /// point, so the load-bearing invariant "acked ⇒ durable on a quorum, and crash
    /// recovery yields the same committed prefix" is preserved. The commit frontier is
    /// reconstructed on restart from the last durable <c>CommittedCheckpoint</c> plus the
    /// leader's commit index on reconnect.</para>
    ///
    /// <para>Scope is strictly the <c>autoCommit</c> single-round path. The explicit
    /// two-phase (<c>!AutoCommit</c>) path keeps its separate durable commit, untouched.</para>
    ///
    /// <para><b>Defaults to <c>true</c>.</b> The flag controls exactly two things: the moment
    /// the client ticket releases (quorum-durable vs. after the leader's own commit fsync), and
    /// whether all-marker WAL batches may skip their own fsync and ride the next durable write
    /// (see <c>FairWalScheduler</c>'s <c>lazyCommitMarkers</c>). Set to <c>false</c> to keep the
    /// commit fsync on the client's critical path.</para>
    ///
    /// <para>Crash recovery and repair are deliberately <b>identical in both modes</b>: restore
    /// reconstructs a conservative lower bound (the contiguous committed prefix, never anchored
    /// at the last marker, which can sit above a marker hole), the durable Proposed tail is
    /// preserved, every Success ack reports the follower's true committed frontier, and the
    /// leader's regressed-frontier re-supply reacts to it. The on-disk entry type is not a
    /// reliable committed/uncommitted boundary after a crash in either mode — a follower learns
    /// commits through the asynchronous commit broadcast, so a kill can leave acknowledged
    /// entries Proposed on its disk (or persist markers out of order) regardless of this flag.
    /// A restarted node therefore serves a briefly truncated view of its own committed state
    /// between restore and re-supply, in both modes.</para>
    /// </summary>
    public bool WalSingleFsyncCommit { get; set; } = true;

    /// <summary>
    /// Test-only: receives the write-ahead events the TLA+ trace validator replays (see
    /// <see cref="Diagnostics.IWalTraceSink"/>). Null, the default, emits nothing. Internal so it
    /// can never be set outside this assembly and its tests.
    /// </summary>
    internal Diagnostics.IWalTraceSink? WalTraceSink { get; set; }

    /// <summary>
    /// When <c>true</c> (the default), a leader sends a new proposal to its followers as soon as its
    /// own Proposed write is queued, so the followers' writes run while the leader's does. When
    /// <c>false</c>, the fan-out waits for the leader's write to be durable, which puts two WAL writes
    /// in series in every round: on a real device, two fsyncs.
    ///
    /// <para>What an acknowledgement means does not change. The proposal reaches quorum only once the
    /// leader's own write is durable as well (a majority of followers is not enough on its own), so
    /// the commit marker, the leader's applies and every backfill read still find the batch on the
    /// leader's disk. The one visible difference is a failed local write: the followers may already
    /// hold the batch, and a later leader can commit it (Raft §5.4.2), so the caller is answered
    /// <see cref="Data.RaftOperationStatus.ProposalOutcomeUnknown"/> instead of the storage error.</para>
    ///
    /// <para>The promotion barrier and checkpoints keep the serial order.</para>
    /// </summary>
    public bool FanOutBeforeLocalWrite { get; set; } = true;

    /// <summary>
    /// When <c>true</c> (the default), a follower acknowledges an append before it delivers the
    /// entries the append committed to the application, and delivers them in executor turns of their
    /// own (maintenance class, at most <see cref="FollowerApplyTurnTime"/> each). The next proposal's
    /// append then waits for one such turn at most, instead of for every <c>OnReplicationReceived</c>
    /// callback of the previous commit. When <c>false</c>, the follower delivers inside the append's
    /// completion, before its ack.
    ///
    /// <para>What an acknowledgement means does not change: it never carried the applied position.
    /// Delivery stays exactly-once and in log order, and the applied cursor still only advances over
    /// delivered entries, so read-index and <c>ConfirmLocalApplicationAsync</c> waits are unaffected
    /// except that the cursor can trail the commit frontier by the entries still queued for a turn.
    /// The system partition always delivers inline.</para>
    /// </summary>
    public bool FollowerApplyInOwnTurn { get; set; } = true;

    /// <summary>
    /// With <see cref="FollowerApplyInOwnTurn"/>, how long one follower apply turn may deliver entries
    /// before it yields the executor to queued appends and acks — the most an append waits behind the
    /// application's callbacks. A turn always delivers at least one entry. Measured on
    /// <see cref="TickSource"/>. <see cref="TimeSpan.Zero"/> leaves only <see cref="FollowerApplyTurnBudget"/>.
    /// </summary>
    public TimeSpan FollowerApplyTurnTime { get; set; } = TimeSpan.FromMicroseconds(100);

    /// <summary>
    /// With <see cref="FollowerApplyInOwnTurn"/>, the most committed entries one follower apply turn
    /// delivers, whatever <see cref="FollowerApplyTurnTime"/> allows. A turn delivers more when the
    /// backlog exceeds eight times this, so a consumer slower than the commit rate still slows the
    /// follower instead of growing the backlog. <c>0</c> or less means no entry bound.
    /// </summary>
    public int FollowerApplyTurnBudget { get; set; } = 1024;

    /// <summary>
    /// Optional per-partition application-durability floor (see
    /// <see cref="IApplicationDurabilityProvider"/>). When set, restart replay widens down to the
    /// floor (committed entries above it are redelivered via <c>OnLogRestored</c> even when a
    /// checkpoint sits above them) and WAL compaction never truncates entries above the floor —
    /// on leaders and followers alike, including the startup window before the consumer's first
    /// flush tick. <see langword="null"/> keeps the checkpoint-anchored behavior unchanged.
    /// <para>
    /// Consumers that apply committed entries asynchronously (in-memory overlay plus a background
    /// flush) need this to avoid silently losing the flush-cadence window when a node is killed
    /// after a checkpoint lands but before the flush runs.
    /// </para>
    /// </summary>
    public IApplicationDurabilityProvider? ApplicationDurabilityProvider { get; set; }

    // ── Partition executor drain quanta ───────────────────────────────────────

    /// <summary>
    /// Maximum number of control-plane operations (heartbeats, votes, handshakes)
    /// drained per executor wake cycle. Higher values give control traffic more
    /// throughput advantage over lower-priority classes.
    /// </summary>
    public int MaxDrainQuantumControl { get; set; } = (int)Scheduling.RaftOperationPriority.Control;

    /// <summary>
    /// Maximum number of replication operations (AppendLogs, CompleteAppendLogs, WAL
    /// completions) drained per executor wake cycle.
    /// </summary>
    public int MaxDrainQuantumReplication { get; set; } = (int)Scheduling.RaftOperationPriority.Replication;

    /// <summary>
    /// Maximum number of client operations (proposals, commits, rollbacks, reads)
    /// drained per executor wake cycle.  Keep this lower than the replication quantum
    /// to avoid client floods delaying leader-to-follower replication.
    /// </summary>
    public int MaxDrainQuantumClient { get; set; } = (int)Scheduling.RaftOperationPriority.Client;

    /// <summary>
    /// Maximum number of maintenance operations (restore, compaction, discovery)
    /// drained per executor wake cycle.
    /// </summary>
    public int MaxDrainQuantumMaintenance { get; set; } = (int)Scheduling.RaftOperationPriority.Maintenance;

    /// <remarks>
    /// Control queue reserve: the control queue is unbounded by design, so no explicit
    /// reserve configuration is required.  The weighted-drain scheme guarantees
    /// control traffic always drains first within each cycle (weight 8 vs client weight 2),
    /// and only the client queue is capacity-limited.  This structural separation makes
    /// a separate "reserve" concept unnecessary.
    /// </remarks>

    // ── gRPC channel pool ─────────────────────────────────────────────────────

    /// <summary>
    /// Number of pooled gRPC channels (and matching streaming calls) created per peer URL.
    /// Each channel owns its own <c>SocketsHttpHandler</c> and therefore its own TCP/HTTP2
    /// connection, so effective per-peer concurrency is approximately
    /// <c>GrpcChannelsPerNode × MaxConcurrentStreams</c>
    /// (× additional connections per channel when <see cref="GrpcEnableMultipleHttp2Connections"/>
    /// is <see langword="true"/>).
    /// Values below 1 are clamped to 1; values above 64 are capped — each unit is a
    /// permanently-held connection and handler for the lifetime of the process.
    /// Default 4.
    /// <para>A peer's replication traffic (<c>AppendLogs</c> and the transport dispatcher's batched
    /// frames) always uses the first streaming call, so it reaches the peer in send order; the other
    /// calls carry votes, acks and the remaining traffic round-robin. Spreading appends over several
    /// calls let the receiver apply them out of order, which made followers withhold acks for
    /// batches that landed over the resulting gaps.</para>
    /// </summary>
    public int GrpcChannelsPerNode { get; set; } = 4;

    /// <summary>
    /// When <see langword="true"/>, each pooled channel's <c>SocketsHttpHandler</c> may
    /// open multiple TCP/HTTP2 connections to the same peer instead of multiplexing all
    /// streams over one, raising the per-channel stream ceiling on saturated links.
    /// Default <see langword="false"/>.
    /// </summary>
    public bool GrpcEnableMultipleHttp2Connections { get; set; }

    /// <summary>
    /// When <see langword="true"/>, gRPC channels register gzip compression providers and
    /// <see cref="Communication.Grpc.GrpcCommunication.SendInstallSnapshot"/> requests gzip
    /// encoding on the unary snapshot RPC via the
    /// <c>grpc-internal-encoding-request</c> metadata header. The hot replication stream
    /// explicitly opts out of compression. Default <see langword="false"/>.
    /// </summary>
    public bool GrpcEnableSnapshotCompression { get; set; }

    /// <summary>
    /// Largest gRPC message, in bytes, this node accepts from a peer and sends to one. Applied as
    /// the server's <c>MaxReceiveMessageSize</c> (via <c>AddKommanderGrpc</c>) and as both
    /// <c>MaxReceiveMessageSize</c> and <c>MaxSendMessageSize</c> on every pooled client channel.
    /// Default 16 MiB.
    /// <para>
    /// The gRPC library default is 4 MB, which is exactly <see cref="MaxBackfillBytesPerRound"/>'s
    /// default: one backfill batch already filled the receiver's budget before its own framing was
    /// counted, and the dispatcher packs up to 64 requests to the same peer into one
    /// <c>BatchRequests</c> frame — a backfill batch beside a partition's live traffic went over it.
    /// A frame the receiver refuses tears the replication stream down (a follower logged
    /// <c>ResourceExhausted: Received message exceeds the maximum configured message size</c> on a
    /// 7,200 ops/s soak), and every entry on it is re-shipped by the retry path. The sender keeps
    /// its frames under <see cref="MaxOutboundBatchBytes"/>, which must sit comfortably below this
    /// value; the default pair leaves 4x headroom for framing. A frame larger than this value is
    /// refused on the client before it is written, so a misconfiguration fails on the sender with
    /// the size in the error rather than on the peer.
    /// </para>
    /// <para>
    /// Every node in a cluster must be able to receive what its peers send: raise this on the
    /// receivers before raising <see cref="MaxOutboundBatchBytes"/> or
    /// <see cref="MaxBackfillBytesPerRound"/> on a leader.
    /// </para>
    /// </summary>
    public int GrpcMaxMessageBytes { get; set; } = 16 * 1024 * 1024;

    /// <summary>
    /// When <see langword="true"/>, enables per-stream outbound <c>AppendLogs</c> coalescing:
    /// while a <c>WriteAsync</c> to a follower stream is in flight, subsequent
    /// <c>AppendLogs</c> items for that stream are queued and sent as a single
    /// <c>GrpcBatchRequestsRequest</c> with multiple items when the stream becomes free.
    /// <para>
    /// This collapses N semaphore acquisitions and N HTTP/2 frames into one under sustained
    /// write load, improving throughput without adding artificial latency — an isolated send
    /// (nothing queued) still goes out immediately as a batch of one.
    /// </para>
    /// <para>
    /// The coalescing is backpressure-driven: no <c>Task.Delay</c> is introduced. Items that
    /// naturally queue behind an in-flight write are batched; an idle stream is never delayed.
    /// The receiver already handles multi-item <c>GrpcBatchRequestsRequest</c> messages, so
    /// this is fully wire-compatible.
    /// </para>
    /// <para>
    /// Default <see langword="false"/>. Enable for write-heavy multi-partition workloads where
    /// per-peer send concurrency is the bottleneck. Has no effect when used with the in-memory
    /// transport.
    /// </para>
    /// </summary>
    public bool GrpcEnableAppendLogsCoalescing { get; set; }

    /// <summary>
    /// Maximum number of <c>AppendLogs</c> items the coalescing flusher drains into a
    /// single <c>GrpcBatchRequestsRequest</c> frame per write cycle.  If the queue contains
    /// more items than this cap, the flusher sends the first batch and immediately loops to
    /// drain the remainder in the next batch — keeping individual frames bounded.
    /// <para>
    /// This is an item-count cap; the byte cap on the same frame is
    /// <see cref="MaxOutboundBatchBytes"/>, which is what keeps the frame under the receiver's
    /// <see cref="GrpcMaxMessageBytes"/>. A cap of 256 items matches <see cref="MaxWalBatchSize"/>.
    /// </para>
    /// <para>
    /// Only effective when <see cref="GrpcEnableAppendLogsCoalescing"/> is
    /// <see langword="true"/>. Default 256.
    /// </para>
    /// </summary>
    public int GrpcAppendLogsMaxCoalesceBatch { get; set; } = 256;

    /// <summary>
    /// Maximum total log-payload bytes that may sit queued in the outbound transport for one
    /// peer. When the budget is exceeded, further <b>entry-carrying</b> <c>AppendLogs</c>
    /// messages to that peer are dropped at enqueue instead of buffered; control messages
    /// (votes, handshakes, step-down notices) and empty heartbeats always pass.
    /// <para>
    /// The per-peer outbound queue is the only unbounded structure between the Raft state
    /// machine and the wire. A follower that stops draining (SIGSTOP pause, network stall)
    /// previously made its queue absorb the leader's entire write load plus a fresh backfill
    /// batch per heartbeat, indefinitely: a Caraxes leader retained ~830 MiB of live
    /// gen2 batches this way and aborted on memory exhaustion. Dropping is safe — an
    /// <c>AppendLogs</c> is fire-and-forget and every dropped entry is re-shipped by the
    /// heartbeat/backfill retry path once the queue drains. Default 64 MiB.
    /// </para>
    /// </summary>
    public long MaxOutboundQueueBytesPerPeer { get; set; } = 64L * 1024 * 1024;

    /// <summary>
    /// Maximum log-payload bytes (sum of <see cref="Data.RaftLog.LogData"/> lengths plus a
    /// per-entry allowance for the entry's own fields) the transport dispatcher packs into one
    /// <c>BatchRequests</c> frame to a peer. Also bounds a frame assembled by the
    /// <see cref="GrpcEnableAppendLogsCoalescing"/> flusher, where it is measured on the encoded
    /// items. Default 4 MiB.
    /// <para>
    /// The dispatcher groups whatever is queued for a peer into one frame, up to 64 requests; that
    /// count bounded nothing in bytes, so a 4 MiB backfill batch sharing a frame with another
    /// partition's live entries exceeded the receiver's gRPC message limit and tore the
    /// replication stream down (see <see cref="GrpcMaxMessageBytes"/>). A request that does not fit
    /// beside the ones already in the frame starts the next frame; FIFO order per peer is kept. A
    /// single request larger than this budget is still sent, alone, so an oversized entry cannot
    /// stall its partition — the receiver's <see cref="GrpcMaxMessageBytes"/> is the real ceiling
    /// for that case, which is why <see cref="MaxBackfillBytesPerRound"/> must stay below it.
    /// Values &lt;= 0 disable the byte cap (count cap only).
    /// </para>
    /// </summary>
    public long MaxOutboundBatchBytes { get; set; } = 4L * 1024 * 1024;

    /// <summary>
    /// Longest time one outbound send step to a peer may stay in flight. Default 15 s. Zero
    /// disables every limit described here.
    /// <para>
    /// The gRPC transport applies it three times: to the wait for a stream's write lock, to each
    /// write on the stream, and as the deadline of the unary <c>Handshake</c>. A write that reaches
    /// the limit is abandoned: its stream is flagged as faulted and the pooled channel under it is
    /// rebuilt, because a new stream on a channel that does not connect would wait the same way.
    /// The frame is lost, which is safe: every Raft message is re-sent by the heartbeat, backfill
    /// or election path.
    /// </para>
    /// <para>
    /// The transport dispatcher applies a second, transport-independent limit of three times this
    /// value to a whole send (lock wait, write, and one budget of margin). It sends one frame at a
    /// time to each peer and awaits it, so a send that never returns stopped every Raft message to
    /// that peer, for all partitions, with nothing in the log: a Kahuna nightly lost one directed
    /// link this way for the rest of the run after a network partition healed. At the limit the
    /// dispatcher logs a Warning with the peer's channel states, drops the batch and continues.
    /// </para>
    /// <para>
    /// Keep it above the 10 s connect budget of a pooled channel: an attempt to a dead peer then
    /// ends with the library's own error, and this limit fires only when the library does not end
    /// the call. A lower value rebuilds channels to a peer that is merely slow to accept a
    /// connection.
    /// </para>
    /// </summary>
    public TimeSpan TransportSendTimeout { get; set; } = TimeSpan.FromSeconds(15);

    /// <summary>
    /// <see cref="TransportSendTimeout"/> as the transports use it: <see cref="Timeout.InfiniteTimeSpan"/>
    /// when the option is zero, so <c>SemaphoreSlim.WaitAsync</c> and <c>Task.WaitAsync</c> take it
    /// unchanged and wait without a limit.
    /// </summary>
    internal TimeSpan GetEffectiveTransportSendTimeout() =>
        TransportSendTimeout > TimeSpan.Zero ? TransportSendTimeout : Timeout.InfiniteTimeSpan;

    private const int GrpcChannelsPerNodeMax = 64;

    // Warn at most once per process so repeated calls don't spam.
    // internal so tests can reset it between isolated assertion runs.
    internal static int grpcChannelsCapWarned;

    /// <summary>
    /// Returns <see cref="GrpcChannelsPerNode"/> clamped to [1, 64].  Values below 1 are
    /// raised to 1; values above 64 are capped because each unit is a permanently-held
    /// connection and <c>SocketsHttpHandler</c> for the process lifetime.  A one-time warning
    /// is emitted to <c>stderr</c> when the raw value exceeds the cap so misconfigured
    /// deployments are visible without requiring a structured logger.
    /// </summary>
    public int GetEffectiveGrpcChannelsPerNode()
    {
        int v = GrpcChannelsPerNode;

        if (v > GrpcChannelsPerNodeMax && Interlocked.CompareExchange(ref grpcChannelsCapWarned, 1, 0) == 0)
            Console.Error.WriteLine(
                $"[Kommander] GrpcChannelsPerNode={v} exceeds the maximum of {GrpcChannelsPerNodeMax}; " +
                $"clamped to {GrpcChannelsPerNodeMax}. Each pooled channel is a permanently-held connection and handler.");

        return Math.Clamp(v, 1, GrpcChannelsPerNodeMax);
    }

    // ── Shared executor pool ──────────────────────────────────────────────────

    /// <summary>
    /// When <see langword="true"/>, all partition executors share a bounded pool of
    /// <see cref="PartitionExecutorPoolSize"/> worker threads instead of each owning a
    /// dedicated OS thread.  This removes the approximately 1 MB-per-partition thread-stack
    /// ceiling and allows thousands of partitions to coexist on a small fixed thread count.
    ///
    /// <para>Per-partition serial execution (the single-owner invariant) is preserved by a
    /// per-partition run-lock: at most one pool thread drains a given partition at a time.
    /// Control-plane operations keep their weighted priority lane, so heartbeats and votes are
    /// never starved by client load on another partition.</para>
    ///
    /// <para>Set to <see langword="false"/> to restore the original one-thread-per-partition
    /// behaviour as an escape hatch.  Both settings are Raft-safe.
    /// Default <see langword="true"/>.</para>
    /// </summary>
    public bool EnableSharedExecutorPool { get; set; } = true;

    /// <summary>
    /// Number of worker threads in the shared executor pool when
    /// <see cref="EnableSharedExecutorPool"/> is <see langword="true"/>.
    /// <c>0</c> (the default) auto-sizes to <see cref="Environment.ProcessorCount"/>.
    /// Values below 0 are clamped to 1.  Setting this too low relative to the number of
    /// hot partitions will increase per-operation latency due to pool contention; setting it
    /// equal to the partition count recovers dedicated-thread behaviour at higher memory cost.
    /// </summary>
    public int PartitionExecutorPoolSize { get; set; }

    /// <summary>
    /// Upper bound of how long one idle worker thread of a scheduling pool polls its ready queue
    /// before it parks. Applies to the shared executor pool, the WAL write scheduler and the WAL
    /// read scheduler, each on its own.
    ///
    /// <para>An idle worker is parked on its own event and costs nothing; a piece of work wakes
    /// one of them with a kernel wake. The spin is the alternative for a busy stream: one worker per
    /// pool (never more) keeps polling for a moment after it runs out of work, and work that
    /// arrives inside that moment is taken with no system call and no wake-up delay. The window
    /// adapts: it closes after a few spins that found nothing and reopens when work arrives soon
    /// after a park, so a slow stream pays nothing for it.</para>
    ///
    /// <para>This is a trade of CPU for hand-off latency, and only that: it never changes what is
    /// written or acknowledged. <see cref="TimeSpan.Zero"/> disables the spin, which costs the least
    /// CPU and makes every hand-off to an idle pool a kernel wake. Raise it on a host with idle
    /// cores where the round time matters more than the CPU. Default 20 µs.</para>
    /// </summary>
    public TimeSpan IdleWorkerMaxSpinBeforePark { get; set; } = TimeSpan.FromMicroseconds(20);

    // ── Quiescence ───────────────────────────────────────────────────────────

    /// <summary>
    /// When <see langword="true"/>, idle partitions stop sending per-partition heartbeats
    /// after <see cref="QuiesceAfter"/> of inactivity, relying on SWIM node-level liveness
    /// to suppress follower elections.  Set to <see langword="false"/> to restore the
    /// original per-partition heartbeating on every interval, independent of idle time.
    /// Default <see langword="true"/>.
    /// </summary>
    public bool EnableQuiescence { get; set; } = true;

    /// <summary>
    /// How long a partition must remain idle (no new proposals, none still short of quorum,
    /// every peer at the leader's committed frontier) before the leader quiesces it and
    /// suppresses further per-partition heartbeats. Measured from the last proposal, so a
    /// written range quiesces this long after its last write; settled proposals kept for
    /// ticket lookup do not extend the wait.
    /// Approximately 3× <see cref="HeartbeatInterval"/> is a safe default (1500 ms).
    /// While quiesced, followers gate elections on SWIM node state rather than the
    /// per-partition heartbeat timer — see <see cref="EnableQuiescence"/>.
    /// </summary>
    public TimeSpan QuiesceAfter { get; set; } = TimeSpan.FromMilliseconds(1500);

    // ── Leadership barrier ───────────────────────────────────────────────────

    /// <summary>
    /// How long a newly elected leader waits for its promotion-barrier no-op to commit before
    /// giving up and reverting to Follower. The barrier is proposed when the winner inherits
    /// uncommitted prior-term entries; until it commits, leadership is not published
    /// (<c>AmILeader</c> stays false) but heartbeats flow, so rivals are suppressed. If the
    /// barrier cannot commit the quorum is effectively lost for writes anyway — reverting lets
    /// the election timeout pick a (possibly different) leader instead of leaving a node that
    /// heartbeats forever but never serves. Keep this comfortably above the expected quorum
    /// round-trip under load; too low a value causes needless election churn on a slow but
    /// healthy cluster. Default 10 s.
    /// </summary>
    public TimeSpan LeadershipBarrierTimeout { get; set; } = TimeSpan.FromSeconds(10);

    // ── Proposal wait ────────────────────────────────────────────────────────

    /// <summary>
    /// How long a caller of <c>ReplicateLogs</c> / <c>ReplicateCheckpoint</c> waits for its
    /// proposal to reach a terminal state before the call returns
    /// <see cref="Kommander.Data.RaftOperationStatus.ProposalTimeout"/>. This is the caller's own
    /// bound, not a protocol timeout: the proposal itself is not cancelled, and an entry that was
    /// already durable on a quorum may still commit after the caller has given up — which is why
    /// the timeout is reported as indeterminate rather than as a failure. Default 10 s.
    /// </summary>
    public TimeSpan ProposalTimeout { get; set; } = TimeSpan.FromSeconds(10);

    // ── Local durable-write stall ────────────────────────────────────────────

    /// <summary>
    /// How long a leader's own WAL write may stay unanswered by the storage engine before the leader
    /// steps down. Raft's election timing measures a leader's <i>network</i> liveness — a leader whose
    /// disk has paused keeps heartbeating, so its followers never elect, while every proposal it
    /// accepts waits on an fsync that is not coming. This watchdog measures its <i>durability</i>
    /// liveness instead: once the oldest pending WAL write for a partition is older than this, the
    /// leader demotes itself in the same term, answers its waiting callers so they re-route
    /// (<see cref="RaftOperationStatus.ProposalOutcomeUnknown"/> for one whose write is still pending:
    /// the entries may commit under a later leader), sends
    /// a step-down notice to the most caught-up peer so the successor's election starts within a
    /// round trip, and refuses to campaign again until its own write completes.
    /// <para>
    /// Default 3 s: an order of magnitude above a healthy NVMe's sync tail under sustained load
    /// (a measured p99 of 260 ms) so ordinary excursions never move leadership, and well inside the
    /// budgets consumers put on a commit (CamusDB retries a finalize for 15 s), so a stalled leader
    /// is shed before those budgets are exhausted. <see cref="TimeSpan.Zero"/> disables the watchdog
    /// and the candidacy gate.
    /// </para>
    /// </summary>
    public TimeSpan WalStallStepDownTimeout { get; set; } = TimeSpan.FromSeconds(3);

    /// <summary>
    /// Age past which a pending WAL write on this node (leader or follower) is reported in the log as a
    /// stall: one warning when the oldest pending write crosses it, a reminder every 10 s while it
    /// persists, and one line when it clears carrying how long it lasted. The continuous signal is the
    /// <c>raft.wal.oldest_pending_write_age_ms</c> gauge and the <c>raft.wal.write_duration_ms</c>
    /// histogram. Default 500 ms; <see cref="TimeSpan.Zero"/> disables the log lines only.
    /// <para>
    /// The same age is what a LEADER treats as a peer's stall: every append ack carries the follower's
    /// oldest-pending-write age, and while a peer reports one at or above this threshold the leader
    /// ships it no entry-carrying backfill and starts no snapshot transfer to it (neither can land on a
    /// stalled disk, and a buffered snapshot is what OOM-killed a follower after a 30 s pause), while
    /// WAL retention is held at the peer's reported <em>durable</em> frontier within
    /// <see cref="CompactionLiveReplicaLagBudget"/> so the catch-up is served from the log once the disk
    /// answers. The receiving node applies the same threshold to refuse opening a snapshot session while
    /// its own disk is stalled. With the log lines disabled the peer rules use 500 ms.
    /// </para>
    /// </summary>
    public TimeSpan WalStallWarnThreshold { get; set; } = TimeSpan.FromMilliseconds(500);

    // ── Promotion-gate self-repair ───────────────────────────────────────────

    /// <summary>
    /// How long both promotion gates defer their destructive self-repair — the gap-skipping
    /// committed drain and the orphaned-tail truncation — while a voter peer is not
    /// <see cref="Kommander.Gossip.MemberLivenessState.Alive"/>.
    ///
    /// <para>Each gate escapes after a bounded number of same-shape refusals, on the argument that
    /// N consecutive election wins over one hole are quorum evidence that no reachable voter holds
    /// the missing range. The argument has a blind spot: during a short outage the voter that holds
    /// the range is exactly the one that is unreachable, and the survivors can refuse and win
    /// repeatedly inside that window (the refusal budget is spent in a few election timeouts, and a
    /// process restart takes far longer). Both survivors then truncate, and the range is gone
    /// cluster-wide — the split-nemesis loss. This grace makes the escape wait out a peer restart:
    /// the refusal count still governs, but while a voter peer is down the escape additionally
    /// requires the same-shape refusal streak to have lasted this long.</para>
    ///
    /// <para>Set it above the longest expected process restart of a voter. It is a bound, never a
    /// hold: an unbounded wait is the leaderless wedge the refusal caps exist to break, so once the
    /// grace elapses the gate self-repairs even with the peer still down. It is measured from the
    /// FIRST refusal of the current shape, so any real repair (a backfill that changes the hole)
    /// restarts it. Nothing is deferred while every voter peer is Alive — there the quorum evidence
    /// is sound and the counts alone govern, exactly as before. Set to
    /// <see cref="TimeSpan.Zero"/> to disable the grace. Default 30 s.</para>
    /// </summary>
    public TimeSpan SelfRepairPeerDownGrace { get; set; } = TimeSpan.FromSeconds(30);

    // ── Read-index leadership confirmation ───────────────────────────────────

    /// <summary>
    /// Maximum time a <c>ConfirmLeadershipAsync</c> (read-index) request may wait for the
    /// quorum ack round plus the applied-frontier catch-up before failing with a negative
    /// result. A minority-partitioned leader never collects the acks, so this bounds how
    /// long a quorum-confirmed read blocks before the caller can surface a retry/redirect —
    /// it mirrors the write path's behaviour rather than serving stale local state as an
    /// authoritative success. Keep it above one heartbeat round-trip under load; expiry is
    /// enforced from the leader tick, so effective granularity is
    /// <see cref="CheckLeaderInterval"/>. Default 2 s.
    /// </summary>
    public TimeSpan LeadershipConfirmationTimeout { get; set; } = TimeSpan.FromSeconds(2);

    /// <summary>
    /// Client-side bound on one remote probe that the P0 coordinator makes from its loop: a
    /// <c>GetReadIndex</c> leadership confirmation or a <c>GetFollowerLag</c> query. Derived, not
    /// configured: the answering node already bounds a read-index round by
    /// <see cref="LeadershipConfirmationTimeout"/>, so this only adds transport slack. Without a
    /// client bound, a call sent on an HTTP/2 connection that died during a network partition
    /// waits until the keepalive ping fails (75 s in the Kahuna nightly of 2026-10-16), and the
    /// coordinator loop, which processes one request at a time, waits with it.
    /// </summary>
    internal TimeSpan RemoteProbeTimeout => LeadershipConfirmationTimeout + TimeSpan.FromSeconds(3);

    // ── Check-quorum ─────────────────────────────────────────────────────────

    /// <summary>
    /// When <see langword="true"/>, a leader that has not heard a same-term append/heartbeat
    /// ack from a majority of voters for <see cref="CheckQuorumWindow"/> steps down to Follower.
    /// This does not by itself make reads safe (a stale-read window remains — that is what
    /// <c>ConfirmLeadershipAsync</c> closes); it bounds how long a deposed or isolated leader
    /// lingers, so minority-side writes fail fast, and — because the window is validated below
    /// <see cref="StartElectionTimeout"/> — so the isolated leader steps down before the majority
    /// side can elect a replacement. That ordering is what keeps a two-leader window from opening
    /// while a client still holds an acknowledgement from the old one.
    /// <para>A quiesced leader stops heartbeating by design, so it is not trusted on silence:
    /// past half the window without a majority contact it is woken for one forced heartbeat
    /// round, and it steps down at the full window if the round goes unanswered. The wake-up is
    /// the leader's own <c>CheckLeader</c> tick, so under <see cref="EnableSharedExecutorPool"/>
    /// a quiesced leader stays in the hot set while this is on; the safety sweep alone
    /// (<see cref="UpdateNodesInterval"/>) is slower than the window and would only ever find
    /// the window already elapsed.</para>
    /// <para>On by default. Turning it off is reported by <see cref="RaftSafetyOptionAudit"/> as a
    /// chosen safety deviation: a leader that has lost its voters then keeps accepting writes
    /// that can never commit until it happens to learn of a newer term.</para>
    /// </summary>
    public bool EnableCheckQuorum { get; set; } = true;

    /// <summary>
    /// Number of heartbeat intervals without a majority of same-term acks after which a leader
    /// with <see cref="EnableCheckQuorum"/> steps down. Too low a value causes spurious
    /// step-downs when acks are merely delayed under load; too high a value lets an isolated
    /// leader outlive the followers' election timeout, which is the two-leader window.
    /// <para>Default 0 = derived: the window is <see cref="StartElectionTimeout"/> (floored at
    /// two heartbeat intervals), the largest value that still steps an isolated leader down before
    /// any follower can start an election. An explicit value must be at least 2 and must keep
    /// <see cref="HeartbeatInterval"/> × multiplier at or below <see cref="StartElectionTimeout"/>;
    /// <see cref="Validate"/> rejects anything else. Read the effective window from
    /// <see cref="CheckQuorumWindow"/>.</para>
    /// </summary>
    public int CheckQuorumIntervalMultiplier { get; set; }

    /// <summary>
    /// The effective check-quorum window: <see cref="HeartbeatInterval"/> ×
    /// <see cref="CheckQuorumIntervalMultiplier"/> when the multiplier is set, otherwise the
    /// derived default described there. Measured from the last instant a majority of voters was
    /// simultaneously fresh (see <c>ReadIndexCoordinator.EvaluateCheckQuorum</c>).
    /// </summary>
    public TimeSpan CheckQuorumWindow
    {
        get
        {
            if (CheckQuorumIntervalMultiplier > 0)
                return HeartbeatInterval * CheckQuorumIntervalMultiplier;

            TimeSpan derived = TimeSpan.FromMilliseconds(StartElectionTimeout);
            TimeSpan floor = HeartbeatInterval * 2;
            return derived < floor ? floor : derived;
        }
    }

    // ── Bounded log backfill ──────────────────────────────────────────────────

    /// <summary>
    /// Master switch for leader-driven log backfill on this node's partitions. When
    /// <see langword="false"/> the leader never ships catch-up batches and never falls back to a
    /// snapshot transfer for a lagging follower: peers converge only through the live
    /// propose/commit broadcast. Default <see langword="true"/>.
    /// <para>
    /// This exists because <see cref="BackfillThreshold"/> is <b>not</b> a disable switch — it gates
    /// one of three triggers, so a large threshold suppresses backfill only while writes are
    /// flowing, and leaks the moment the node goes idle. Consumers that legitimately want no
    /// catch-up traffic for a class of peers (witness/observer topologies whose peers never need
    /// real data, and whose commit progress does not depend on their catch-up) must set this rather
    /// than raising the threshold.
    /// </para>
    /// <para>
    /// Turning this off makes lagging followers permanently stale by design: nothing else re-ships
    /// entries they missed. Leave it on unless a consumer owns the peers' catch-up story.
    /// </para>
    /// </summary>
    public bool BackfillEnabled { get; set; } = true;

    /// <summary>
    /// Number of committed entries a follower may trail the leader before the leader
    /// switches from empty heartbeats to active backfill on that follower.
    /// Lower values trigger backfill sooner; higher values tolerate more lag before
    /// kicking in. Default 10.
    /// <para>
    /// <b>This paces an enabled backfill; it does not disable one.</b> It gates the actively-behind
    /// trigger (a follower trailing by more than this many entries) and the two per-ack fast-path
    /// re-supplies. It does <b>not</b> gate the other two heartbeat triggers: the idle-tail trigger
    /// (any gap ≥ 1 once live replication goes quiet, which exists precisely because empty
    /// heartbeats cannot heal a residual tail entry) and the crash-restart regression re-supply.
    /// Raising it to <see cref="int.MaxValue"/> therefore suppresses backfill only while writes are
    /// flowing — use <see cref="BackfillEnabled"/> to turn backfill off.
    /// </para>
    /// </summary>
    public int BackfillThreshold { get; set; } = 10;

    /// <summary>
    /// How long a leader stops sending backfill batches to a peer after that peer reports
    /// <see cref="Data.RaftOperationStatus.FollowerWalSaturated"/>. Default 1 s.
    /// </summary>
    /// <remarks>
    /// Without this the saturation status is information the leader never acts on, and
    /// answering a full queue is no better than throwing at it: the follower rejects exactly
    /// as fast as the leader re-sends, the queue never gets an interval in which to drain, and
    /// the follower does not converge even after the workload stops. A measured run showed an
    /// *idle*, fully healed cluster accelerating from ~1,000 to ~7,800 rejected batches per
    /// minute over three minutes, peaking at 2,365 in one second, while no replica advanced a
    /// single log index.
    ///
    /// Only entry-carrying backfill is suppressed. Heartbeats continue, because they are what
    /// hold leadership and suppressing them would trade a stalled follower for an election.
    /// The window wants to be long enough for the WAL queue to drain a meaningful part of
    /// <see cref="MaxWalQueueDepthPerPartition"/> and short enough not to delay a genuine
    /// catch-up; a second is roughly a heartbeat pair and errs toward the latter.
    /// </remarks>
    public TimeSpan FollowerSaturationBackoff { get; set; } = TimeSpan.FromSeconds(1);

    /// <summary>
    /// Maximum number of committed entries shipped to a single stale follower per
    /// heartbeat interval. Bounds the per-round WAL read and network payload so that
    /// backfill cannot starve concurrent client writes. Default 128.
    /// </summary>
    public int MaxBackfillEntriesPerRound { get; set; } = 128;

    /// <summary>
    /// Maximum total payload bytes (sum of <see cref="Data.RaftLog.LogData"/> lengths) one
    /// backfill batch may materialize from the WAL. The batch stops at whichever bound —
    /// this or <see cref="MaxBackfillEntriesPerRound"/> — is reached first, but always
    /// contains at least one entry so a single oversized entry cannot stall convergence.
    /// <para>
    /// An entry count alone does not bound the allocation: under a large-payload workload,
    /// 128 entries is tens of megabytes materialized on the heartbeat path per follower per
    /// round. A Caraxes leader died of memory exhaustion with this read as the
    /// tipping allocation. The default (4 MiB) also keeps a batch under the gRPC receiver's
    /// default 4 MB message cap. Default 4 MiB.
    /// </para>
    /// </summary>
    public int MaxBackfillBytesPerRound { get; set; } = 4 * 1024 * 1024;

    /// <summary>
    /// Cap on the exponential pause between backfill batches to a follower whose reported commit
    /// frontier is not advancing. Default 30 s.
    /// <para>
    /// The ack fast-path re-supply is self-exciting: a follower whose frontier is stuck (a lost
    /// lazy commit marker below the leader's monotonic matchIndex) acknowledges every duplicate
    /// batch with Success and the same frontier, and each such ack triggers another WAL range read
    /// and another ship. Unpaced, the pair ping-pongs at network speed forever — a measured soak
    /// held ~800 MiB/s of pure WAL reads with zero writes for over half an hour after the workload
    /// stopped, starving application reads on the shared read scheduler. The pause starts at
    /// <see cref="HeartbeatInterval"/> after the first fruitless ship and doubles per further
    /// fruitless ship up to this cap; any frontier advance resets it. A zero
    /// <see cref="HeartbeatInterval"/> disables the pacing entirely.
    /// </para>
    /// <para>
    /// A ship counts as fruitless only when a later Success ack proves it: the ack must report a
    /// frontier at or below the one recorded at ship time. A ship the peer never answered proves
    /// nothing and never grows the pause — a dead or restarting peer must not serve a stale pause
    /// the moment it returns (that starved meta-partition repair after restarts, the Jepsen 1.3.4
    /// regression; a peer that never acks is bounded by the outbound-queue saturation gate
    /// instead). The take-once anchored repairs (regressed frontier, mismatch anchor) are exempt
    /// from the pause: they run at most once per heartbeat and exist to converge exactly the peer
    /// the pause would otherwise hold off.
    /// </para>
    /// </summary>
    public TimeSpan BackfillNoProgressPauseCap { get; set; } = TimeSpan.FromSeconds(30);

    /// <summary>
    /// Consecutive ack-proven fruitless backfill ships (see
    /// <see cref="BackfillNoProgressPauseCap"/> for what counts) after which the leader stops
    /// anchoring at <c>nextIndex</c> and anchors the next batch at the follower's reported commit
    /// frontier instead. Values &lt;= 0 disable the fallback. Default 2.
    /// <para>
    /// <c>nextIndex</c> derives from the monotonic matchIndex, which a transiently overshooting
    /// frontier report can pin <b>above</b> the entry the follower actually needs; every batch
    /// anchored there is a duplicate the follower acknowledges without progress. Re-anchoring at
    /// the reported frontier re-ships the first entry the follower has not committed — including
    /// its commit marker, the piece a marker-loss wedge is missing. Anchoring low only costs
    /// redundant idempotent entries; anchoring high costs convergence.
    /// </para>
    /// </summary>
    public int BackfillNoProgressAnchorFallbackShips { get; set; } = 2;

    /// <summary>
    /// Upper bound on the grace a follower is given after a snapshot install before the backfill
    /// no-progress probe may escalate it to another snapshot. Default 3 minutes; zero disables the
    /// grace (the probe escalates a freshly seeded follower like any other).
    /// <para>
    /// An install hands the follower a lag the leader created: everything committed while the
    /// snapshot was exported, sent and imported (0.5–1 M entries for a 60–100 s install at
    /// 5,000–17,000 entries/s, in a CamusDB fault soak). The follower closes it from the log at the
    /// rate its disk has left over after the live stream; its reported frontiers can stand still
    /// for several ships while it does, and a second install inside that window can only repeat
    /// the first, at the same cost (a whole-partition export, every chunk on the wire, 90%+ of the
    /// follower's memory during the import). So after an install at index <c>I</c> with the leader
    /// at <c>C</c>, the probe defers its escalation for <c>BackfillNoProgressPauseCap</c> plus the
    /// time the follower needs to close <c>C − I</c> at the leader's commit rate observed since the
    /// install, bounded by this cap. The grace defers the probe only: a backfill refused because
    /// the follower really is below the compaction floor still escalates at once, and a transfer
    /// the follower asks for (<c>ReseedRequest</c>) is never deferred.
    /// </para>
    /// </summary>
    public TimeSpan BackfillSeededCatchUpGraceCap { get; set; } = TimeSpan.FromMinutes(3);

    // ── Snapshot receive session ──────────────────────────────────────────────

    /// <summary>
    /// How long an in-progress snapshot-receive session may sit idle (no new chunk) before the
    /// receiver expires and discards it, releasing its buffered bytes. Expiry is <b>lazy</b>: it runs
    /// when the next chunk arrives (or an explicit sweep), so an abandoned session's memory is bounded
    /// by the global caps below rather than by this TTL alone. Protects the production receive path from
    /// a leader that starts a transfer and vanishes mid-stream. Must be positive. Default 30 s.
    /// </summary>
    public TimeSpan SnapshotReceiveSessionTtl { get; set; } = TimeSpan.FromSeconds(30);

    /// <summary>
    /// Global cap on the number of concurrent snapshot-receive sessions across all partitions. When a new
    /// session would exceed the cap the receiver deterministically evicts the oldest (least-recently-active,
    /// then lowest composite key) sessions to make room, disposing their buffers. Bounds per-receiver
    /// session bookkeeping regardless of how many leaders race to send. Must be positive. Default 8.
    /// </summary>
    public int SnapshotMaxPendingSessions { get; set; } = 8;

    /// <summary>
    /// Global cap on total buffered snapshot bytes across all in-progress receive sessions. A chunk that
    /// would push the total past this bound triggers deterministic eviction of other sessions; if even then
    /// it cannot fit (a single session larger than the whole budget) that session is rejected and removed.
    /// This is the primary memory bound on the receive path. Must be positive. Default 512 MiB.
    /// </summary>
    public long SnapshotMaxPendingBytes { get; set; } = 512L * 1024 * 1024;

    /// <summary>
    /// Directory where snapshot-receive sessions are staged on disk once staging them in memory would exceed
    /// <see cref="SnapshotStagingMemoryBytes"/>. Null (the default) keeps every session in memory, so
    /// <see cref="SnapshotMaxPendingBytes"/> is then both the memory bound and the largest snapshot this node
    /// can receive. With a directory, <see cref="SnapshotMaxPendingBytes"/> bounds staging on disk and in
    /// memory together and <see cref="SnapshotStagingMemoryBytes"/> bounds what is resident, so it can be
    /// raised to fit the largest partition without raising memory use. Spill files are deleted when their
    /// session ends, and any left by a crashed process are removed at startup — so the directory must be
    /// private to this node. A write failure there (a full disk) fails only that session; the sender retries.
    /// </summary>
    public string? SnapshotStagingDirectory { get; set; }

    /// <summary>
    /// Memory budget for staged snapshot bytes across every receive session, including snapshots whose
    /// install is running, when <see cref="SnapshotStagingDirectory"/> is set: a session whose next chunk
    /// would exceed it moves to a spill file first. Zero stages every session on disk from its first chunk.
    /// Ignored without a staging directory. Must not be negative. Default 64 MiB.
    /// </summary>
    public long SnapshotStagingMemoryBytes { get; set; } = 64L * 1024 * 1024;

    /// <summary>
    /// When <see langword="true"/>, snapshot chunks whose new session-metadata fields
    /// (<c>LeaderTerm</c>/<c>LeaderEndpoint</c>/<c>LastIncludedTerm</c>) are zero/empty are treated as a
    /// legacy sender that pre-dates those fields and are accepted with a warning under the old behaviour.
    /// When <see langword="false"/> (the default) new senders are expected to populate all fields. This is
    /// a temporary compatibility switch to be removed in a later breaking release. Default
    /// <see langword="false"/>.
    /// </summary>
    public bool AllowLegacySnapshotSenders { get; set; }

    /// <summary>
    /// What a partition does when its WAL restore finds that this node may have lost entries it had
    /// acknowledged as durably held — the persisted acknowledged-presence watermark above the
    /// contiguous log on disk, or the storage engine's sync ledger attesting writes the log no longer
    /// holds (a log file truncated after its fsync; see
    /// <see cref="Data.RaftPartitionStorageState.LostAcknowledgedEntries"/>). The default,
    /// <see cref="Kommander.LostAcknowledgedEntriesPolicy.Quarantine"/>, withholds the partition's
    /// votes and candidacy until a leader has repaired the log, which is automatic with a replication
    /// factor above one. <see cref="Kommander.LostAcknowledgedEntriesPolicy.AcceptAndLog"/> is the
    /// operator's way out for a single-voter partition that would otherwise stay leaderless: the loss
    /// is logged at Critical and accepted (the watermark is rewritten, or the engine's verdict is
    /// recorded as reconciled). Audited as a disabled safety fence at startup.
    /// </summary>
    public LostAcknowledgedEntriesPolicy LostAcknowledgedEntriesPolicy { get; set; } = LostAcknowledgedEntriesPolicy.Quarantine;

    /// <summary>
    /// Upper bound on ONE awaited step of an outbound snapshot transfer: the application export
    /// call, one stream read, one chunk send, or — while the leader waits for the follower to
    /// install what it staged — the time the install may go without reporting progress (the
    /// follower reports how far its importer has read into the staged snapshot). A step that makes
    /// progress resets the clock, so a large snapshot on a slow link or a long import is never cut
    /// off — only a step that stops moving is. Without
    /// this bound a hung export or a deadline-less install RPC parked the transfer task forever,
    /// and its in-flight guard then silently blocked every later rescue attempt for that follower
    /// (the Caraxes wedge, second occurrence: refusals escalated, but each new leader's single
    /// transfer hung with zero visible evidence). On timeout the attempt is recorded as a failure
    /// (visible at Warning, queryable via <see cref="IRaft.GetSnapshotStatuses"/>) and retried
    /// under the normal backoff. Must be positive. Default 2 minutes.
    /// </summary>
    public TimeSpan SnapshotTransferStepTimeout { get; set; } = TimeSpan.FromMinutes(2);

    /// <summary>
    /// How long a follower that asked to be re-seeded (<see cref="IRaft.RequestReseedAsync"/>) keeps
    /// its committed applies held while it waits for the leader's snapshot, and how long the leader
    /// keeps the request pending while it takes the checkpoint the transfer needs. On expiry the
    /// follower resumes delivering and logs that no install arrived; the application may ask again.
    /// Must be positive. Default 3 minutes: a checkpoint round plus one transfer's step budget.
    /// </summary>
    public TimeSpan ReseedRequestTimeout { get; set; } = TimeSpan.FromMinutes(3);

    /// <summary>
    /// Upper bound on ONE snapshot chunk's acknowledgement: the time between sending a chunk and
    /// the receiver's answer for it. Also the deadline of the transport call that carries the
    /// chunk, so a receiver whose chunk path is wedged (a stalled disk under its staging
    /// directory, a node that stopped answering) fails the transfer here instead of holding the
    /// RPC open until <see cref="SnapshotTransferStepTimeout"/>. A chunk to a reachable node is a
    /// bounded unit of work — buffer and hash — so it needs a bound of seconds, not the minutes a
    /// whole export may take. The effective per-chunk bound is the smaller of the two options.
    /// On expiry the attempt is recorded as a failure and retried under the normal backoff; a
    /// healthy receiver that was merely slow re-receives the same chunks from the export cache.
    /// <para>
    /// The follower's INSTALL is not under this bound. The receiver acknowledges the terminal chunk
    /// once the snapshot is staged and verified, and the leader then asks for the install's outcome
    /// in calls of their own, each bounded by this option, for as long as the install reports
    /// progress (see <see cref="SnapshotTransferStepTimeout"/>). When the terminal chunk's call was
    /// held open for the install, an import that took longer than this — any large partition on a
    /// busy disk — was recorded as a rejected last chunk and sent again. The option also bounds how
    /// long the leader keeps asking a follower that has stopped answering those questions.
    /// </para>
    /// Must be positive. Default 15 s.
    /// </summary>
    public TimeSpan SnapshotChunkAckTimeout { get; set; } = TimeSpan.FromSeconds(15);

    /// <summary>
    /// Convergence breaker for the refused-backfill → snapshot rescue: the number of consecutive
    /// rescue cycles (a successful install followed by another below-floor escalation for the same
    /// follower) after which the leader stops escalating for that follower. Every cycle in such a
    /// loop reports success, so the failure backoff never fires — without this bound a follower
    /// that returns below the compaction floor after every install drove an unbounded
    /// whole-partition export every cooldown until the leader died of memory exhaustion (the
    /// Caraxes rescue-loop OOM/SIGSEGV). A tripped breaker is surfaced as
    /// <see cref="Data.RaftSnapshotStatus.RescueNotConverging"/> on
    /// <see cref="IRaft.GetSnapshotStatuses"/> and logged once at Warning; recovery probes are
    /// paced by <see cref="SnapshotRescueProbeInterval"/>. Values &lt;= 0 disable the breaker
    /// (pre-existing unbounded behavior). Default 3.
    /// </summary>
    public int SnapshotRescueMaxConsecutiveCycles { get; set; } = 3;

    /// <summary>
    /// While the rescue convergence breaker is tripped for a follower, one snapshot rescue attempt
    /// is still allowed per this interval, so a follower whose environment recovers (compaction
    /// paced, disk freed, application healed) is eventually re-seeded without operator action.
    /// The probe rate bounds the leader's export cost to a few megabytes per interval instead of
    /// one full export per cooldown. Values &lt;= 0 disable probing: a tripped breaker then stays
    /// tripped until the follower converges by other means or the episode goes quiet. Default 5
    /// minutes.
    /// </summary>
    public TimeSpan SnapshotRescueProbeInterval { get; set; } = TimeSpan.FromMinutes(5);

    /// <summary>
    /// Upper bound, in bytes, on the leader-side retry cache for one produced snapshot export.
    /// An export at or under this size is drained into memory once and re-sent from that cache on
    /// every retry at the same index; without it each retry re-ran
    /// <c>ExportPartitionState</c> from scratch — under memory pressure the sender's response to a
    /// failed send was to immediately repeat the most allocation-hungry operation in the process
    /// (the Caraxes OOM loop). An export above this bound streams chunk-by-chunk exactly as before
    /// and is not cached. Values &lt;= 0 disable the cache entirely. Default 64 MiB.
    /// </summary>
    public long SnapshotExportRetryCacheMaxBytes { get; set; } = 64L * 1024 * 1024;

    /// <summary>
    /// Maximum REST request body, in bytes, that will be read and digested before its signature has
    /// been verified. Larger bodies are refused with 413 and
    /// <see cref="RaftTransportAuthenticationStatus.RequestBodyTooLarge"/>. Default 32 MiB.
    /// </summary>
    /// <remarks>
    /// <para>
    /// This bounds work an <b>unauthenticated</b> caller can cause: verifying a signature means
    /// reading the body first, so every byte below this ceiling is streamed and buffered on the
    /// strength of an unproven credential.
    /// </para>
    /// <para>
    /// The body is digested through a small pooled buffer, so exceeding this limit is not a
    /// memory-exhaustion risk on its own — the ceiling exists to bound the buffering the downstream
    /// handler requires (which spills to a temp file past its threshold), and to give operators a
    /// limit independent of the host's.
    /// </para>
    /// <para>
    /// The default sits just above ASP.NET Core's own ~28.6 MB request-size limit, so on a default
    /// host that limit binds first and this one changes nothing. It matters when the host's limit has
    /// been raised. Lower it to the largest legitimate signed Raft request for a tighter bound —
    /// remember that snapshot chunks travel base64-encoded over REST, so a 3 MiB chunk is ~4 MiB on
    /// the wire.
    /// </para>
    /// </remarks>
    public long MaxPreAuthRequestBodyBytes { get; set; } = 32L * 1024 * 1024;

    // ── Join ───────────────────────────────────────────────────────────────────

    /// <summary>
    /// Liveness ceiling of <c>JoinCluster</c>: the longest the join waits to be admitted (seed join)
    /// and for the node to initialize (both overloads), measured from the start of the join, before
    /// it throws a <see cref="TimeoutException"/> with an assembly-state dump.
    /// <para>
    /// It bounds only the phases whose duration says something about liveness: a seed that never
    /// answers, a leader that never commits the <c>AddMember</c>, a partition map that never arrives.
    /// It does <b>not</b> bound the seed join's wait for Learner → Voter promotion, which is a catch-up
    /// whose duration follows the data size and the write rate — a snapshot install plus a backfill on
    /// a cluster that has run under load for a while. That wait is bounded by progress instead, see
    /// <see cref="JoinPromotionStallTimeout"/>. A fixed 60 s bound on it aborted every replacement of a
    /// node on a loaded cluster that needed more than a minute to catch up (Caraxes, 2026-10-14).
    /// </para>
    /// <para>
    /// The caller's cancellation token still ends the join earlier. Default 60 seconds.
    /// </para>
    /// </summary>
    public TimeSpan JoinTimeout { get; set; } = TimeSpan.FromSeconds(60);

    /// <summary>
    /// How long a seed-joining Learner may go without any catch-up progress while it waits for
    /// promotion to Voter before <c>JoinCluster(seeds)</c> gives up, withdraws the node from the
    /// roster, and throws a <see cref="TimeoutException"/> that names the stall.
    /// <para>
    /// Progress is anything the joiner can observe locally that only moves while the leader is
    /// catching it up: the published commit frontier of any hosted partition (system partition
    /// included) moving forward, a partition appearing, a snapshot chunk staged, a snapshot install
    /// starting or completing, or a running install consuming more of its snapshot. While any of
    /// these moves the promotion wait is not a timeout condition, however long it takes.
    /// </para>
    /// <para>
    /// Must be longer than <see cref="LearnerPromotionStableWindow"/> plus
    /// <see cref="UpdateNodesInterval"/>: on an idle cluster a caught-up learner makes no progress
    /// at all while the leader observes it for the stable window and then waits for its next
    /// promotion tick, and a shorter value would fail that healthy join. It must also cover the
    /// longest quiet gap of a single catch-up step that reports no progress of its own. Default
    /// 5 minutes.
    /// </para>
    /// </summary>
    public TimeSpan JoinPromotionStallTimeout { get; set; } = TimeSpan.FromMinutes(5);

    // ── Learner promotion ──────────────────────────────────────────────────────

    /// <summary>
    /// Maximum number of committed entries a learner may trail the leader on any partition
    /// and still be considered caught up for promotion purposes.
    /// The promotion driver checks this threshold on every <c>UpdateNodes</c> tick.
    /// Default 10.
    /// </summary>
    public int LearnerPromotionLag { get; set; } = 10;

    /// <summary>
    /// How long a learner must remain within <see cref="LearnerPromotionLag"/> entries of the
    /// leader on all partitions before the P0 leader promotes it to Voter.
    /// Prevents premature promotion of nodes that are briefly caught up but still unstable.
    /// Default 3 seconds.
    /// </summary>
    public TimeSpan LearnerPromotionStableWindow { get; set; } = TimeSpan.FromSeconds(3);

    /// <summary>
    /// How long a placement-added Learner may stay <em>not promotable</em> — its lag probe failing
    /// or its lag above <see cref="LearnerPromotionLag"/> on every pass — before the P0 placement
    /// controller logs one Warning naming the last failed check (no leader hint, leader probe
    /// unanswered, learner frontier absent, lag too large). Diagnostic only: it changes no
    /// decision. Before this, a learner that was never promoted produced no log line at all, so a
    /// stalled move could not be classified from the logs (Kahuna 2026-10-09). One warning per
    /// stall episode; the episode resets when the learner is observed caught up.
    /// Default 30 seconds.
    /// </summary>
    public TimeSpan LearnerPromotionStallWarningAfter { get; set; } = TimeSpan.FromSeconds(30);

    // ── Gossip anti-entropy ───────────────────────────────────────────────────

    /// <summary>
    /// Interval between gossip rounds.  Each round contacts <see cref="GossipFanout"/>
    /// random peers and exchanges membership versions, pulling the current roster from
    /// any peer that holds a newer committed version.  Default 5 seconds.
    /// </summary>
    public TimeSpan GossipInterval { get; set; } = TimeSpan.FromSeconds(5);

    /// <summary>
    /// Number of random peers contacted per gossip round.  Higher values converge
    /// stale caches faster at the cost of additional network fan-out.
    /// Setting this to 0 disables gossip entirely.  Default 2.
    /// </summary>
    public int GossipFanout { get; set; } = 2;

    // ── SWIM failure detector ─────────────────────────────────────────────────

    /// <summary>
    /// How long to wait for a direct or indirect ping response before declaring a
    /// probe as timed out.  Smaller values detect failures faster at the cost of
    /// more false positives on slow networks.  Default 500 ms.
    /// </summary>
    public TimeSpan PingTimeout { get; set; } = TimeSpan.FromMilliseconds(500);

    /// <summary>
    /// Number of random intermediary nodes used for indirect probing after a direct
    /// ping times out.  Reduces false positives caused by a single faulty path between
    /// the prober and the target.  Default 2.
    /// </summary>
    public int IndirectPingFanout { get; set; } = 2;

    /// <summary>
    /// How long a node can remain <c>Suspect</c> before being promoted to <c>Dead</c>.
    /// Should be large enough for a healthy node to refute suspicion via gossip before
    /// being declared dead.  Default 5 seconds.
    /// </summary>
    public TimeSpan SuspicionTimeout { get; set; } = TimeSpan.FromSeconds(5);

    /// <summary>
    /// How long a <c>Dead</c> node must remain in that state before the P0 leader
    /// commits a <c>RemoveMember</c> entry.  A grace period absorbs transient partitions
    /// that resolve before the eviction log entry is applied.
    /// <para>
    /// Default 10 minutes. Size it to the longest outage the cluster should ride through with its
    /// roster intact, not to a routine restart. Eviction is an expensive one-way door: a member that
    /// misses the window must run the Join flow again, is re-admitted as a Learner, and becomes a
    /// voter only once it has caught up on every partition — after a whole-partition install that is
    /// minutes. On a three-voter cluster the eviction buys nothing (the roster shrinks to two voters,
    /// so one more failure is an outage either way, exactly as it was with the member merely down)
    /// and costs the fault tolerance of the whole re-seed-and-promote window: a 30-second pause of
    /// one of the two remaining voters inside it was a 30-second outage with the previous 2-minute
    /// default and a 4-minute kill (CamusDB fault soak, 2026-11-04). What eviction buys is on larger
    /// clusters with spare nodes, where the placement pass can re-replicate the evicted member's
    /// ranges elsewhere; set the grace to the outage length past which that is preferable to waiting
    /// for the member. The original 30 s default was shorter than a cold RocksDB start and evicted
    /// nodes mid <c>docker restart</c>. The eviction path additionally re-probes the endpoint at
    /// commit time, but the grace is the first line of defense.
    /// </para>
    /// </summary>
    public TimeSpan DeadMemberEvictionGrace { get; set; } = TimeSpan.FromMinutes(10);

    /// <summary>
    /// When enabled (default), a node that discovers it has been removed from the committed
    /// roster — typically dead-member auto-eviction firing across a slow restart — automatically
    /// re-runs the Join flow against the remaining members instead of parking as
    /// <c>NotMember</c> forever (suppressed pre-votes on every partition, terminal errors to
    /// clients, no self-recovery). Suppressed during a graceful <c>LeaveCluster</c> and before
    /// the node has ever finished assembling (first-time joins own their admission loop).
    /// Disable it only if an operator workflow removes live nodes remotely and expects them to
    /// stay out while still running.
    /// </summary>
    public bool EnableAutoRejoin { get; set; } = true;

    /// <summary>
    /// Interval between SWIM ping rounds.  Each round picks one random peer to probe.
    /// Setting this to zero or a negative value disables the failure detector entirely.
    /// <para>
    /// Default is <b>1 second</b>.  All built-in transports (InMemory, gRPC, REST) implement
    /// <see cref="ICommunication.SendPing"/> and <see cref="ICommunication.SendPingReq"/>,
    /// so the detector is active out of the box.  Set to <see cref="TimeSpan.Zero"/> to
    /// disable it entirely (e.g. in test clusters that control membership explicitly).
    /// </para>
    /// </summary>
    public TimeSpan PingInterval { get; set; } = TimeSpan.FromSeconds(1);

    // ── Clock offset ──────────────────────────────────────────────────────────

    /// <summary>
    /// The largest lead over this node's own wall clock that the timestamp of a peer message may have.
    /// A message with a larger lead is refused whole, before it changes any state. Default 15 seconds.
    /// <see cref="TimeSpan.Zero"/> turns the limit off: the clocks are then only measured and reported,
    /// and the safety audit reports the choice at startup.
    ///
    /// <para><b>What it prevents.</b> Every Raft message carries the hybrid logical clock (HLC) of its
    /// sender, and the receiver merges it. The merge only moves forward. Without a limit, one node with a
    /// fast wall clock moves the HLC of every node, a restart does not correct it, and every age that an
    /// application measures with that clock is wrong until real time catches up: a TTL deletes rows
    /// early, a lease ends early.</para>
    ///
    /// <para><b>What it costs.</b> A refused message is a lost message. A node whose clock is out by more
    /// than the limit cannot lead (its heartbeats are refused, so the others elect another leader), and a
    /// node whose clock is slow by more than the limit cannot follow. When a majority of the voters is on
    /// one side of this node by more than the limit, this node gives up its leaderships and does not
    /// campaign until its clock is corrected (<see cref="IRaft.OnClockOutOfLineChanged"/>).</para>
    ///
    /// <para><b>The value.</b> It must be above 10 seconds, because a restore can put a legal lead of that
    /// size on the HLC. The default leaves 5 seconds above that for the real offset between two nodes.
    /// Set the same value on every node.</para>
    ///
    /// <para><b>When the clock of the cluster already moved</b>, for example before an upgrade from a
    /// version without the limit, a restart finds timestamps from the future in the local log. A node that
    /// restores a clock more than 10 seconds above the limit suspends the limit
    /// (<see cref="RaftClockStatus.LimitSuspended"/>) and logs an error. It then accepts its peers, because
    /// the nodes of such a cluster would otherwise refuse each other and have no leader. The limit is on
    /// again when the clock is within it. A node with an empty store has nothing to restore, so it refuses
    /// such a cluster: start it with <see cref="TimeSpan.Zero"/> until it caught up.</para>
    ///
    /// <para><b>After a clock is corrected.</b> The HLC of the node stays high, also across a restart,
    /// because the restart reads it from the log and from the persisted floor. The node follows, but its
    /// peers refuse it as a leader until real time comes within the limit of its HLC. An empty store
    /// cures it earlier. When two of three nodes were fast, they form a majority that the healthy node
    /// refuses, and the healthy node then cannot follow until one of them is cured.</para>
    /// </summary>
    public TimeSpan MaxClockOffset { get; set; } = TimeSpan.FromSeconds(15);

    /// <summary>
    /// Distance between the wall clock of a peer and the wall clock of this node past which the node
    /// writes a warning: one when the offset passes it, and one when the offset is back below half of it.
    /// Default 500 ms, which NTP keeps far away on a healthy node. <see cref="TimeSpan.Zero"/> disables
    /// those log lines only; the <c>raft.clock.*</c> gauges and <see cref="IRaft.GetClockStatus"/> do not
    /// depend on it. The measurement comes from the SWIM ping, so nothing is measured with
    /// <see cref="PingInterval"/> at zero.
    /// </summary>
    public TimeSpan ClockOffsetWarnThreshold { get; set; } = TimeSpan.FromMilliseconds(500);

    // ── Leader balancer ───────────────────────────────────────────────────────

    /// <summary>
    /// Master switch for the advisory leader-balancing feature.
    /// When <see langword="false"/> (the default), no transfer suggestions are sent and the
    /// balancer loop never runs. Load-report gossip is governed separately by
    /// <see cref="LoadReportsEnabled"/> — enabling the balancer implies it, but placement and
    /// <see cref="EnableLoadReports"/> keep reports flowing without the balancer.
    /// Flip to <see langword="true"/> only after all nodes in the cluster are on a version
    /// that supports the feature; it is independently revertible at runtime via rolling restart.
    /// </summary>
    public bool EnableLeaderBalancer { get; set; }

    /// <summary>
    /// Explicitly enables the gossip exchange of <c>NodeLoadReport</c>s (each node's believed
    /// partition leaderships and load figures) independently of the leader balancer. The reports
    /// feed <see cref="IRaft.GetPartitionLeaderHint"/> and the remote-node load metrics
    /// (<see cref="IRaft.GetPartitionLogOpsPerSecond"/> and friends).
    /// <para>Rarely needed directly: report exchange is already implied by
    /// <see cref="EnableLeaderBalancer"/>, <see cref="EnablePlacementRebalancer"/>, or a global
    /// <see cref="ReplicationFactor"/> &gt; 0 (see <see cref="LoadReportsEnabled"/>). Set this
    /// when none of those apply but leader hints are still wanted — e.g. placement driven purely
    /// by per-range <c>SetReplicationFactorAsync</c> overrides with the global factor at 0.</para>
    /// </summary>
    public bool EnableLoadReports { get; set; }

    /// <summary>
    /// Effective switch for load-report gossip: reports are built, gossiped, and ingested when
    /// this is <see langword="true"/>. Derived — reports flow whenever anything that consumes
    /// them is on: the leader balancer, the placement rebalancer, a non-zero global replication
    /// factor (placement deployments route with leader hints), or the explicit
    /// <see cref="EnableLoadReports"/> opt-in. Previously the exchange was gated on
    /// <see cref="EnableLeaderBalancer"/> alone, which silently starved
    /// placement-without-balancing deployments of leader hints.
    /// </summary>
    public bool LoadReportsEnabled =>
        EnableLoadReports || EnableLeaderBalancer || EnablePlacementRebalancer || ReplicationFactor > 0;

    /// <summary>
    /// Has no effect: nothing reads this option. A node builds its <c>NodeLoadReport</c> once per
    /// <see cref="GossipInterval"/> and sends it to <see cref="GossipFanout"/> random peers.
    /// </summary>
    [Obsolete("Has no effect. Load reports go out once per GossipInterval.")]
    public TimeSpan LeaderBalancerReportInterval { get; set; } = TimeSpan.FromSeconds(5);

    /// <summary>
    /// How often the P0 leader runs a balancer planning pass, building a
    /// <c>GlobalLeadershipView</c> and dispatching any <c>LeaderMove</c> suggestions.
    /// Shorter intervals react faster but add coordinator overhead.
    /// <para>Default is <b>30 seconds</b>.</para>
    /// </summary>
    public TimeSpan LeaderBalancerInterval { get; set; } = TimeSpan.FromSeconds(30);

    /// <summary>
    /// Maximum age of a <c>NodeLoadReport</c> before it is considered stale and excluded
    /// from the planning view.  Keep it greater than <see cref="GossipInterval"/> to tolerate at
    /// least one missed emission. Reports are not forwarded, so a larger cluster needs a larger
    /// margin or a larger <see cref="GossipFanout"/>.
    /// <para>Default is <b>20 seconds</b>.</para>
    /// </summary>
    public TimeSpan LeaderBalancerReportTtl { get; set; } = TimeSpan.FromSeconds(20);

    /// <summary>
    /// Minimum leader-count imbalance (above and below the ideal per-node count) that
    /// must exist before the count tier emits any moves.  A deadband of 1 means a node
    /// must be at least 2 above the natural ceiling before it is considered over-loaded.
    /// Prevents flip-flopping around perfectly-balanced distributions.
    /// <para>Default is <b>1</b>.</para>
    /// </summary>
    public int CountDeadband { get; set; } = 1;

    /// <summary>
    /// Fractional load skew threshold between the busiest and quietest live voter node
    /// that triggers load-tier swaps when the count distribution is already balanced.
    /// Skew is measured as <c>(maxLoad − minLoad) / maxLoad</c>.
    /// <para>Default is <b>0.25</b> (25 %).</para>
    /// </summary>
    public double LoadImbalanceThreshold { get; set; } = 0.25;

    /// <summary>
    /// How long a partition must remain on the same leader (ms) before it is eligible
    /// to be moved.  Prevents the balancer from immediately shuffling a partition that
    /// just won an election, giving the new leader time to stabilise.
    /// <para>Default is <b>5000 ms</b>.</para>
    /// </summary>
    public long MinLeaderStabilityMs { get; set; } = 5000;

    /// <summary>
    /// How long a partition is excluded from further moves after a transfer suggestion
    /// is confirmed or times out.  Prevents rapid oscillation on hot partitions.
    /// <para>Default is <b>60 seconds</b>.</para>
    /// </summary>
    public TimeSpan MoveCooldown { get; set; } = TimeSpan.FromSeconds(60);

    /// <summary>
    /// Maximum number of <c>LeaderMove</c> suggestions emitted in a single planner pass.
    /// Limits the blast radius of a bad planning decision and keeps the suggestion queue
    /// from growing unbounded during large imbalances.
    /// <para>Default is <b>4</b>.</para>
    /// </summary>
    public int MaxMovesPerPass { get; set; } = 4;

    /// <summary>
    /// Maximum number of in-flight transfer suggestions the P0 leader tracks simultaneously.
    /// Once this limit is reached no new moves are dispatched until outstanding ones confirm
    /// or time out.  Prevents the cluster from being in permanent leadership churn.
    /// <para>Default is <b>2</b>.</para>
    /// </summary>
    public int MaxConcurrentTransfers { get; set; } = 2;

    /// <summary>
    /// Weight of the EWMA ops/sec term in the composite per-partition load score:
    /// <c>Load = LeaderBalancerOpsWeight × OpsPerSecond + LeaderBalancerQueueWeight × QueueDepth</c>.
    /// Higher values make the balancer more sensitive to throughput differences between partitions.
    /// <para>Default is <b>1.0</b>.</para>
    /// </summary>
    public double LeaderBalancerOpsWeight { get; set; } = 1.0;

    /// <summary>
    /// Weight of the instantaneous queue-depth term in the composite per-partition load score.
    /// Higher values make the balancer more sensitive to pending-work backlog.
    /// <para>Default is <b>0.5</b>.</para>
    /// </summary>
    public double LeaderBalancerQueueWeight { get; set; } = 0.5;

    /// <summary>
    /// How long the P0 leader waits for a suggested move to be confirmed by the global view
    /// before declaring it dropped or failed and clearing it from the outstanding-move table.
    /// After timeout the partition is eligible again subject to <see cref="MoveCooldown"/>.
    /// <para>Default is <b>15 s</b>.</para>
    /// </summary>
    public TimeSpan SuggestionTimeout { get; set; } = TimeSpan.FromSeconds(15);

    // ── Degraded-node leader avoidance ────────────────────────────────────────

    /// <summary>
    /// Master switch for degraded-node leader avoidance. When on, the balancer classifies nodes
    /// whose WAL commit wait stands far above the cluster median as <c>Slow</c>, refuses them as
    /// transfer targets, and drains the leaderships they already hold.
    ///
    /// <para>Deliberately separate from the composite <c>Load</c> score, which stays a throughput
    /// and backlog measure. A node-wide latency figure summed once per leadership would scale with
    /// the leader count, and the balancer's load tier emits count-neutral swaps — so a degraded
    /// node would keep exactly as many fsync streams as before. Avoidance needs a gate and a drain,
    /// not a weight.</para>
    ///
    /// <para>Acts only inside the leader-balancer pass, so it does nothing unless
    /// <see cref="EnableLeaderBalancer"/> is also on. The node-health fields still ride the load
    /// report either way. <b>Default is off.</b></para>
    /// </summary>
    public bool EnableSlowNodeAvoidance { get; set; }

    /// <summary>
    /// How far above the cluster median commit wait a node must sit before it is a slow candidate.
    /// The test is relative on purpose: under uniformly heavy write load every node's wait rises
    /// together and the ratio stays flat, so a legitimately busy cluster classifies nobody, while a
    /// single bad device stands out.
    /// <para>Default is <b>3.0</b>. Must be greater than 1.0.</para>
    /// </summary>
    public double SlowNodeMultiplier { get; set; } = 3.0;

    /// <summary>
    /// Absolute floor in milliseconds below which a node is never a slow candidate, whatever its
    /// ratio to the median. Stops a healthy cluster whose median is 0.1 ms from classifying a node
    /// at 0.3 ms, where the ratio is large but the absolute wait is irrelevant.
    /// <para>Default is <b>10 ms</b>.</para>
    /// </summary>
    public double SlowNodeFloorMs { get; set; } = 10.0;

    /// <summary>
    /// Number of WAL group batches a node must have observed before its commit wait is judged at
    /// all. Below this the node counts as <i>unknown</i>, and an unknown node is never drained and
    /// never excluded — a quiet node must not be punished for being quiet.
    /// <para>Default is <b>20</b>.</para>
    /// </summary>
    public long SlowNodeMinSamples { get; set; } = 20;

    /// <summary>
    /// Maximum age of a node's last commit-wait observation before the node counts as
    /// <i>unknown</i>. The EWMA decays per sample rather than per second, so a node that goes quiet
    /// keeps reporting its last figure; without this bound a since-recovered node would stay
    /// classified on evidence that stopped being true.
    /// <para>Default is <b>30 s</b>.</para>
    /// </summary>
    public TimeSpan SlowNodeObservationTtl { get; set; } = TimeSpan.FromSeconds(30);

    /// <summary>
    /// Consecutive balancer passes a node must look slow before it is classified <c>Slow</c>.
    /// <para>Counted in <b>passes, not seconds</b>: at the default
    /// <see cref="LeaderBalancerInterval"/> of 30 s this is 90 s, and shortening that interval
    /// shortens the delay with it. Default is <b>3</b>.</para>
    /// </summary>
    public int SlowNodeEnterPasses { get; set; } = 3;

    /// <summary>
    /// Consecutive clean passes before a classified node is released. Deliberately longer than
    /// <see cref="SlowNodeEnterPasses"/>: leadership that flaps between a healthy and a marginal
    /// node is worse than leaving it parked on the healthy one a while longer.
    /// <para>Default is <b>6</b> (180 s at the default interval).</para>
    /// </summary>
    public int SlowNodeExitPasses { get; set; } = 6;

    // ── Replica placement (replication factor) ────────────────────────────────

    /// <summary>
    /// Desired number of voter replicas per partition range. <b>0 (the default) means full
    /// replication</b> — every roster voter hosts every range, today's behavior. When &gt; 0,
    /// initial placement assigns each range a replica set of this size (spread evenly across
    /// voters) and quorum is computed per range over its voter replicas only. A cluster with
    /// fewer voters than the factor degrades to full replication with no loss of safety; with
    /// <see cref="EnablePlacementRebalancer"/> on, the placement pass then gives each such range
    /// an explicit replica set (every roster voter) and the planner tops it up as voters join, or
    /// trims it once the cluster has more voters than the factor. With the rebalancer off such
    /// ranges stay fully replicated and every node that joins adds one more copy — see
    /// <see cref="IRaft.GetPartitionsAwaitingPlacement"/>.
    /// <para>Even values give a fragile quorum (3-of-4 tolerates the same single failure as
    /// 2-of-3); prefer odd values.</para>
    /// </summary>
    public int ReplicationFactor { get; set; }

    /// <summary>
    /// Master switch for the continual replica-placement rebalancer on the P0 leader.
    /// When <see langword="false"/> (the default) no rebalancing moves are planned; in-flight
    /// replica transitions (learner promotion, removal completion) are still driven to
    /// completion so a crash mid-move can always converge. Initial placement at
    /// <see cref="ReplicationFactor"/> is applied at bootstrap regardless of this flag.
    /// <para>
    /// This switch also gates the conversion of legacy fully replicated ranges — an empty replica
    /// set while a factor applies, which is what a cluster that bootstrapped at or below its
    /// factor, a split made while at or below it, or a factor turned on later leaves behind —
    /// into placed ranges. The conversion itself changes no quorum (the set assigned is every
    /// roster voter), but it ends with the planner removing copies, which is this switch's
    /// authority. With it off those ranges stay fully replicated and the pass logs one Warning
    /// per P0 leadership naming how many wait.
    /// </para>
    /// </summary>
    public bool EnablePlacementRebalancer { get; set; }

    /// <summary>
    /// Effective switch for scheduling placement-controller passes: the placement timer runs
    /// whenever anything can create placement work — a non-zero global
    /// <see cref="ReplicationFactor"/> or the rebalancer flag. Derived rather than gated on
    /// <see cref="ReplicationFactor"/> &gt; 0 alone because a supported deployment runs the
    /// global factor at 0 with per-range <c>SetReplicationFactorAsync</c> overrides (see
    /// <see cref="EnableLoadReports"/>) — such a cluster still needs passes. Mirrors
    /// <see cref="LoadReportsEnabled"/>. Not gated on <see cref="EnablePlacementRebalancer"/>
    /// alone either: the pass drives in-flight transitions (learner promotion, removal
    /// completion) even with the rebalancer off, which is the documented contract of that flag.
    /// </summary>
    public bool PlacementPassEnabled => ReplicationFactor > 0 || EnablePlacementRebalancer;

    /// <summary>
    /// How often the P0 leader runs a placement-controller pass
    /// (<c>RunPlacementPass</c>: drive in-flight transitions, plan rebalancing moves).
    /// Deliberately independent of <see cref="LeaderBalancerInterval"/> — placement used to ride
    /// the leader balancer's timer, which meant no pass ever ran with
    /// <see cref="EnableLeaderBalancer"/> off. A relocation costs ~3 passes (add learner →
    /// observe caught up → promote after <see cref="LearnerPromotionStableWindow"/>) plus a trim
    /// pass, so this interval bounds convergence speed; an idle pass costs one P0-leadership
    /// check and a map load. Non-positive disables the timer (event-driven kicks still fire).
    /// <para>Default is <b>5 seconds</b>.</para>
    /// </summary>
    public TimeSpan PlacementPassInterval { get; set; } = TimeSpan.FromSeconds(5);

    /// <summary>
    /// Maximum number of new replica moves (add or remove sequences) initiated per
    /// placement-controller pass, across all priorities. Bounds the blast radius of a bad plan.
    /// Keep at least <see cref="MaxConcurrentReplicaRepairs"/> +
    /// <see cref="MaxConcurrentReplicaTransfers"/>, otherwise it binds before the per-class
    /// budgets and silently starves repairs.
    /// <para>Default is <b>4</b> (= default repairs 3 + default transfers 1).</para>
    /// </summary>
    public int MaxReplicaMovesPerPass { get; set; } = 4;

    /// <summary>
    /// Maximum number of ranges with an in-flight transitional replica (Learner catching up or
    /// Removing awaiting final drop) initiated by priority-3 <b>balance</b> moves (cosmetic skew
    /// spreading) at any time. Durability work is budgeted separately by
    /// <see cref="MaxConcurrentReplicaRepairs"/> so a low setting here never rate-limits repair.
    /// Caps concurrent backfill/snapshot transfers so rebalancing never starves client traffic.
    /// <para>Default is <b>1</b>.</para>
    /// </summary>
    public int MaxConcurrentReplicaTransfers { get; set; } = 1;

    /// <summary>
    /// Maximum number of in-flight <b>repair</b> moves (priority-1 re-replication of
    /// under-replicated ranges and priority-2 shedding of replicas stranded on evicted nodes) at
    /// any time. Split from <see cref="MaxConcurrentReplicaTransfers"/> so restoring durability
    /// after a node loss is not serialized behind the cosmetic-balance budget of 1 — at the old
    /// shared budget, draining several nodes took ~2 minutes per replica, serialized.
    /// Any in-flight transitional replica counts against <i>both</i> budgets (a transfer consumes
    /// bandwidth regardless of why it started), so worst-case concurrent transitions are bounded
    /// by the larger of the two budgets, and balance moves pause entirely during a repair wave.
    /// <para>Default is <b>3</b>.</para>
    /// </summary>
    public int MaxConcurrentReplicaRepairs { get; set; } = 3;

    /// <summary>
    /// Upper bound on how long <see cref="RaftManager.RequestLeaveAsync"/> waits for the
    /// placement pass to evacuate this node's replicas after committing the
    /// <see cref="System.ClusterMemberRole.Leaving"/> roster role. On expiry the role is rolled
    /// back to Voter and the caller gets <see cref="Data.LeaveClusterOutcome.DrainTimedOut"/>
    /// (unless the pass finished first — removal wins). Size it from the data: an evacuation
    /// costs ~3 passes per range (add learner → observe caught up for
    /// <see cref="LearnerPromotionStableWindow"/> → promote, then trim), with up to
    /// <see cref="MaxConcurrentReplicaRepairs"/> ranges in flight — minutes for real data sets,
    /// which is why this is a config knob and not the 10 s commit deadline.
    /// <para>Default is <b>2 minutes</b>.</para>
    /// </summary>
    public TimeSpan DecommissionDrainTimeout { get; set; } = TimeSpan.FromMinutes(2);

    /// <summary>
    /// Minimum per-node replica-count imbalance (above the even-spread ceiling) before the
    /// placement planner emits balancing moves. Prevents ping-ponging a replica between two
    /// nodes around a perfectly balanced distribution. Under-replicated ranges bypass the
    /// deadband — restoring the replication factor is always highest priority.
    /// <para>Default is <b>1</b>.</para>
    /// </summary>
    public int ReplicaCountDeadband { get; set; } = 1;

    /// <summary>
    /// Optional locality hint (zone/rack) for the local node. When set, it is gossiped on this
    /// node's load reports and the placement planner spreads a range's replicas across distinct
    /// zones: adds prefer uncovered zones, and the rebalancer actively repairs a range that
    /// doubles up voters in one zone while an uncovered zone has a free node. Zone-aware spread
    /// needs load-report gossip (<see cref="LoadReportsEnabled"/> — implied by placement) to see
    /// remote nodes' zones; gossip only starts once membership is seeded, which happens after
    /// the initial partition map is committed, so the <b>initial</b> placement cannot see remote
    /// zones — the rebalancer converges the spread shortly after bring-up instead.
    /// Normalized by <see cref="Validate"/>: whitespace-only values become null (the planner
    /// treats empty as "no zone" anyway, so a stray <c>""</c> would otherwise silently disable
    /// the hint while looking configured).
    /// </summary>
    public string? Zone { get; set; }

    // ── WAL compaction ────────────────────────────────────────────────────────

    /// <summary>
    /// Committed operations between automatic WAL compaction triggers per partition.
    /// Set to 0 or a negative value to disable automatic compaction.
    /// <para>
    /// <b>This schedules passes; it does not by itself truncate anything.</b> A pass can only remove
    /// entries below the partition's last checkpoint, and the checkpoint advances only when the
    /// application calls <see cref="IRaft.ReplicateCheckpoint"/> (or when a snapshot is installed).
    /// Kommander does not checkpoint on a cadence of its own. A deployment that never checkpoints
    /// therefore never compacts, however low this value is set — the passes fire, find no floor, and
    /// return. Watch for the per-partition "compaction is running but has never had a checkpoint"
    /// line, or the <c>raft.wal.compaction_passes_total</c> metric with <c>outcome=no_checkpoint</c>.
    /// </para>
    /// </summary>
    public int CompactEveryOperations { get; set; } = 10000;

    /// <summary>
    /// Maximum number of log entries removed per <c>CompactLogsOlderThan</c> call during compaction.
    /// Values below 1 are treated as 1 at use time.
    /// </summary>
    public int CompactNumberEntries { get; set; } = 100;

    /// <summary>
    /// Upper bound on entries removed per triggered compaction pass before yielding.
    /// Must be greater than or equal to <see cref="CompactNumberEntries"/>.
    /// </summary>
    public int MaxEntriesPerCompaction { get; set; } = 5000;

    /// <summary>
    /// Minimum number of log entries the leader retains below the compaction checkpoint for a
    /// live, acking follower that has not yet replicated them. The retention is sized in time by
    /// <see cref="CompactionLiveReplicaLagWindow"/>; this count is the depth it never goes below, and
    /// the whole depth while the leader has no write-rate history. While a reachable follower's
    /// replicated position sits inside the budget, compaction holds its floor at that position so
    /// the follower can be served by ordinary backfill; beyond the budget (or once the follower is
    /// no longer Alive) the floor advances normally and the follower must be seeded by a snapshot.
    /// Without this hold, a leader compacting on its ordinary cadence repeatedly re-created the
    /// below-floor condition the snapshot rescue had just repaired, so the rescue could never
    /// converge (the Caraxes rescue loop). The floor is computed on the
    /// leader from its replication tracker and sent to the followers with every AppendLogs; each
    /// follower holds its own compaction at it, within this budget, so the log a lagging replica
    /// needs is still there on whichever node leads next. It has no effect on a node's own restart
    /// replay. Values &lt;= 0 disable the hold on the node that sets them.
    /// <para>
    /// Default 1,000,000. The budget must cover the entries a live follower can miss during a device
    /// pause and still be served from the log: at the 100,000 entries the earlier default held, a
    /// 30-second pause on a follower under ~7,000 ops/s (CamusDB, ~300,000 entries) was
    /// compacted past within the pause itself, the follower was seeded by a ~10 M-entry snapshot on
    /// heal, and the install pushed it out of memory. A million entries is roughly a minute at that
    /// rate; the retained rows cost WAL disk only while a live replica actually lags, and a replica
    /// that is not Alive holds nothing.
    /// </para>
    /// <para>
    /// This count used to be the whole budget, and a count shrinks in time as the write rate
    /// rises: after the round-cost work the same million entries were ~37 s of log at ~27,000
    /// entries/s (against ~80 s before), and a 30-second kill plus restore came back 1.7 M entries
    /// behind, below the floor, into a whole-partition snapshot. The effective budget is now
    /// <c>max(CompactionLiveReplicaLagBudget, min(entries committed in the last
    /// CompactionLiveReplicaLagWindow, CompactionLiveReplicaLagCap))</c>: this count always holds,
    /// the window raises it with the write rate, and the cap bounds the raise.
    /// </para>
    /// </summary>
    public long CompactionLiveReplicaLagBudget { get; set; } = 1_000_000;

    /// <summary>
    /// How much recent history, in time, the leader keeps below the compaction checkpoint for a
    /// lagging or briefly absent replica: the entries committed within this window, measured from the
    /// leader's commit index on its heartbeat rounds. It raises
    /// <see cref="CompactionLiveReplicaLagBudget"/> (never lowers it), up to
    /// <see cref="CompactionLiveReplicaLagCap"/>. A fresh leader extrapolates from its first
    /// half-second of history; before that the count applies alone.
    /// <para>
    /// Default three minutes: one kill-restart cycle is the <see cref="CompactionSilentPeerRetentionWindow"/>
    /// (two minutes) in which a silent peer holds the floor, plus a minute for the lag the peer already
    /// carried when it went silent and for its restore. Because the budget is taken below the
    /// checkpoint, a slower checkpoint cadence only adds retention: every entry committed within the
    /// window is kept whatever the cadence. <see cref="TimeSpan.Zero"/> sizes the budget by the count
    /// alone, as before the window existed.
    /// </para>
    /// </summary>
    public TimeSpan CompactionLiveReplicaLagWindow { get; set; } = TimeSpan.FromMinutes(3);

    /// <summary>
    /// Upper bound, in entries, on how far <see cref="CompactionLiveReplicaLagWindow"/> can raise the
    /// live-replica retention: the WAL-disk safety bound when the write rate is very high. It bounds the
    /// window only. A <see cref="CompactionLiveReplicaLagBudget"/> configured above it still holds.
    /// Values &lt;= 0 turn the window off.
    /// <para>
    /// Default 10,000,000 entries, a few GB of WAL at the payload sizes Kahuna writes. That is the
    /// whole default window up to ~55,000 entries/s, twice the rate of the fault soak that motivated
    /// the window. The rows are held only while a replica actually lags, and compaction removes them
    /// once it has caught up.
    /// </para>
    /// </summary>
    public long CompactionLiveReplicaLagCap { get; set; } = 10_000_000;

    /// <summary>
    /// How long the leader keeps holding compaction for a peer that has stopped answering — killed,
    /// paused, or cut off — measured from the heartbeat round in which the leader first saw it
    /// non-Alive. Inside the window the peer holds the floor exactly as a live one does, at its
    /// last reported position when it reported one, and at the full depth of
    /// <see cref="CompactionLiveReplicaLagBudget"/> when it never did (a peer that was already down
    /// when this leader was elected). Past the window the peer holds nothing and a restart is
    /// seeded by snapshot as before. Zero disables the hold.
    /// <para>
    /// The same window bounds the hold for a peer that is Alive but has not reported a position to
    /// this leader yet — every peer, in a freshly elected leader's first heartbeat round. It holds
    /// the budget's full depth until its first report, measured from the round this leader first saw
    /// it without one in its current term.
    /// </para>
    /// <para>
    /// Why the stall hold is not enough: a stalled peer keeps acking and reports its stall, so its
    /// position stays protected; a killed peer reports nothing, so the floor ran past the restarting
    /// leader of the Caraxes bank-leader-kill run twice inside one 30-second outage, and each time
    /// it came back it was re-seeded by a full snapshot for entries it had missed by seconds —
    /// followed by minutes of half-speed commits while its replica recovered. The budget bounds what
    /// the hold can cost in WAL bytes and the window bounds how long; a restart inside both is
    /// served from the log.
    /// </para>
    /// <para>Default two minutes: a container restart plus its join is well under a minute.</para>
    /// </summary>
    public TimeSpan CompactionSilentPeerRetentionWindow { get; set; } = TimeSpan.FromMinutes(2);

    /// <summary>
    /// How often a partition whose compaction is clamped by the application-durability floor
    /// (see <see cref="ApplicationDurabilityProvider"/>) repeats its Warning, and how long the
    /// floor must sit unchanged before that Warning calls the flusher stalled. Default 60 s.
    /// <para>
    /// A clamped pass that removes nothing is logged once when the streak starts ("clamped by"),
    /// then at most once per interval with the current lag, the clamped passes since the previous
    /// line and how far the floor advanced in between, and once more when the streak clears. The
    /// wording switches to "blocked by … may be stalled" only once the floor has not moved for a
    /// whole interval: on a loaded follower the floor sits far below the checkpoint on every pass
    /// while still advancing in a saw-tooth (the application's flusher lags the Raft log and
    /// catches up), and the previous per-pass line fired thousands of times per soak about a
    /// flusher that was not stalled. Values &lt;= 0 keep only the streak-start and streak-end
    /// lines.
    /// </para>
    /// </summary>
    public TimeSpan CompactionDurabilityClampReportInterval { get; set; } = TimeSpan.FromSeconds(60);

    /// <summary>
    /// Returns <see cref="CompactNumberEntries"/> clamped to at least 1 when misconfigured.
    /// </summary>
    public int GetEffectiveCompactNumberEntries() =>
        CompactNumberEntries >= 1 ? CompactNumberEntries : 1;

    /// <summary>
    /// Returns <see cref="MaxEntriesPerCompaction"/> clamped to at least
    /// <see cref="GetEffectiveCompactNumberEntries"/> when misconfigured.
    /// </summary>
    public int GetEffectiveMaxEntriesPerCompaction()
    {
        int batchSize = GetEffectiveCompactNumberEntries();
        return MaxEntriesPerCompaction >= batchSize
            ? MaxEntriesPerCompaction
            : batchSize;
    }

    /// <summary>
    /// Validates configuration invariants at startup and throws <see cref="RaftException"/>
    /// on any violation.
    /// <para>
    /// Always enforces the heartbeat-vs-election-timeout relation: both
    /// <see cref="HeartbeatInterval"/> and <see cref="CheckLeaderInterval"/> (which gates when
    /// heartbeats are actually sent) must be below <see cref="StartElectionTimeout"/>, otherwise
    /// every partition livelocks in perpetual re-elections — a leader is elected but followers
    /// time out before its next heartbeat, so no leader ever holds and terms climb forever.
    /// </para>
    /// <para>
    /// When <see cref="EnableQuiescence"/> is <see langword="true"/>, additionally enforces two invariants:
    /// </para>
    /// <para>
    /// 1. <c>PingInterval &gt; 0</c>: quiescence relies on the SWIM failure detector to notice a
    /// dead leader node, because a quiesced follower stops watching the per-partition heartbeat
    /// timer. A non-positive <c>PingInterval</c> disables SWIM probing, so quiesced followers
    /// would never detect a dead leader and could never fail over — a liveness hazard.
    /// </para>
    /// <para>
    /// 2. <c>PingInterval &lt; StartElectionTimeout</c>: quiesced followers gate failover on
    /// SWIM <c>Suspect</c> (fires after approximately one <c>PingInterval</c>), so a
    /// <c>PingInterval</c> at or above <c>StartElectionTimeout</c> would make quiesced
    /// failover slower than normal election timeout — defeating the purpose of the reconciliation.
    /// </para>
    /// </summary>
    /// <exception cref="RaftException">Thrown when a timing invariant is violated.</exception>
    public void Validate()
    {
        // Normalize the locality hint: the planner guards with IsNullOrEmpty, so a whitespace
        // zone would silently behave as "no zone" while looking configured. Trim it to the
        // canonical form here (null = no zone) so every consumer sees the same value.
        Zone = string.IsNullOrWhiteSpace(Zone) ? null : Zone.Trim();

        // A null tick source is a liveness hazard, not a null-reference nuisance: every election,
        // heartbeat, and quiesce gate reads it, so the first read would fail the partition rather
        // than the node. Fail at startup with a message that names the option.
        if (TickSource is null)
            throw new RaftException(
                "[Kommander] TickSource must not be null. Leave it at its default " +
                "(SystemMonotonicTickSource.Instance) unless a deterministic simulation is " +
                "supplying its own clock.");

        // A dedicated-thread executor has no pump, so externally driven scheduling would leave
        // every partition frozen. Refuse the combination rather than ship a node that starts and
        // then does nothing.
        if (!EnableInternalSchedulingThreads && !EnableSharedExecutorPool)
            throw new RaftException(
                "[Kommander] EnableInternalSchedulingThreads=false requires EnableSharedExecutorPool=true. " +
                "A partition executor on a dedicated thread cannot be driven externally.");

#if KOMMANDER_THREAD_FREE
        // The thread-free build compiled out every Thread start site, so a configuration that asks
        // for scheduling threads would fail on the first use of a missing worker. Refuse it here.
        if (EnableInternalSchedulingThreads)
            throw new RaftException(
                "[Kommander] EnableInternalSchedulingThreads=true is not supported by the thread-free " +
                "build (KOMMANDER_THREAD_FREE). Leave it false and use EnableHostPumpedScheduling.");
#endif

        if (MaxPartitions < 0)
            throw new RaftException(
                $"[Kommander] MaxPartitions ({MaxPartitions}) must not be negative; use zero for no bound.");

        // The bootstrap layout is the operator's choice and is never refused at run time, so a
        // layout above the bound would start a cluster that refuses every later create. Refuse
        // the combination here instead.
        if (MaxPartitions > 0 && InitialPartitions > MaxPartitions)
            throw new RaftException(
                $"[Kommander] InitialPartitions ({InitialPartitions}) exceeds MaxPartitions ({MaxPartitions}). " +
                "Raise MaxPartitions or lower InitialPartitions.");

        // Degraded-node avoidance drains leadership off a node, so a misconfigured threshold is a
        // liveness hazard rather than a tuning nuisance. A multiplier at or below 1.0 marks every
        // node at or above the median, which is at least half the cluster. Fail fast at startup.
        if (SlowNodeMultiplier <= 1.0)
            throw new RaftException(
                $"[Kommander] SlowNodeMultiplier ({SlowNodeMultiplier}) must be greater than 1.0. " +
                "At or below 1.0 every node at the median is classified slow, which drains most of " +
                "the cluster's leadership.");

        if (SlowNodeFloorMs < 0)
            throw new RaftException(
                $"[Kommander] SlowNodeFloorMs ({SlowNodeFloorMs}) must not be negative.");

        if (WalStallStepDownTimeout < TimeSpan.Zero)
            throw new RaftException(
                $"[Kommander] WalStallStepDownTimeout ({WalStallStepDownTimeout}) must not be negative; use zero to disable the watchdog.");

        if (BackfillSeededCatchUpGraceCap < TimeSpan.Zero)
            throw new RaftException(
                $"[Kommander] BackfillSeededCatchUpGraceCap ({BackfillSeededCatchUpGraceCap}) must not be negative; use zero to disable the grace.");

        if (CompactionSilentPeerRetentionWindow < TimeSpan.Zero)
            throw new RaftException(
                $"[Kommander] CompactionSilentPeerRetentionWindow ({CompactionSilentPeerRetentionWindow}) must not be negative; use zero to disable the hold.");

        if (WalStallWarnThreshold < TimeSpan.Zero)
            throw new RaftException(
                $"[Kommander] WalStallWarnThreshold ({WalStallWarnThreshold}) must not be negative; use zero to disable the log lines.");

        // A frame the receiver refuses tears the replication stream down and is re-shipped only to
        // be refused again, so a sender bound above the receive limit is a guaranteed replication
        // fault, not a tuning choice. Fail at startup with the three numbers side by side.
        if (GrpcMaxMessageBytes <= 0)
            throw new RaftException(
                $"[Kommander] GrpcMaxMessageBytes ({GrpcMaxMessageBytes}) must be positive.");

        if (TransportSendTimeout < TimeSpan.Zero)
            throw new RaftException(
                $"[Kommander] TransportSendTimeout ({TransportSendTimeout}) must not be negative; use zero to disable the send limits.");

        if (MaxOutboundBatchBytes > GrpcMaxMessageBytes)
            throw new RaftException(
                $"[Kommander] MaxOutboundBatchBytes ({MaxOutboundBatchBytes}) must not exceed " +
                $"GrpcMaxMessageBytes ({GrpcMaxMessageBytes}): a BatchRequests frame at the outbound " +
                "budget would be refused by the peer's gRPC receive limit.");

        if (MaxBackfillBytesPerRound > GrpcMaxMessageBytes)
            throw new RaftException(
                $"[Kommander] MaxBackfillBytesPerRound ({MaxBackfillBytesPerRound}) must not exceed " +
                $"GrpcMaxMessageBytes ({GrpcMaxMessageBytes}): a single backfill batch would be refused " +
                "by the peer's gRPC receive limit and the follower could never converge.");

        if (SlowNodeMinSamples < 1)
            throw new RaftException(
                $"[Kommander] SlowNodeMinSamples ({SlowNodeMinSamples}) must be at least 1; " +
                "a node with no observations would otherwise be judged on a zero commit wait.");

        if (SlowNodeObservationTtl <= TimeSpan.Zero)
            throw new RaftException(
                $"[Kommander] SlowNodeObservationTtl ({SlowNodeObservationTtl}) must be positive; " +
                "every node would otherwise be permanently unknown and the feature inert.");

        if (SlowNodeEnterPasses < 1)
            throw new RaftException(
                $"[Kommander] SlowNodeEnterPasses ({SlowNodeEnterPasses}) must be at least 1.");

        if (SlowNodeExitPasses < 1)
            throw new RaftException(
                $"[Kommander] SlowNodeExitPasses ({SlowNodeExitPasses}) must be at least 1.");

        // A leader only sends heartbeats from the CheckLeader timer pass, so the effective
        // heartbeat cadence is max(HeartbeatInterval, CheckLeaderInterval). If either is at or
        // above StartElectionTimeout, followers are guaranteed to hit their election timeout
        // before the next heartbeat can arrive: every partition livelocks in perpetual
        // re-elections (a leader is elected, loses authority within one follower timeout, and
        // the term climbs forever). This is a silent total-availability failure — the cluster
        // appears to assemble (a leader exists at any given instant) but no leader ever holds,
        // so fail fast at startup instead.
        if (HeartbeatInterval.TotalMilliseconds >= StartElectionTimeout)
            throw new RaftException(
                $"[Kommander] HeartbeatInterval ({HeartbeatInterval.TotalMilliseconds} ms) must be well below " +
                $"StartElectionTimeout ({StartElectionTimeout} ms); a common guideline is HeartbeatInterval <= " +
                "StartElectionTimeout / 5. With HeartbeatInterval >= StartElectionTimeout, followers always reach " +
                "their election timeout before the leader's next heartbeat, so leadership churns indefinitely. " +
                "Lower HeartbeatInterval or raise StartElectionTimeout.");

        if (CheckLeaderInterval.TotalMilliseconds >= StartElectionTimeout)
            throw new RaftException(
                $"[Kommander] CheckLeaderInterval ({CheckLeaderInterval.TotalMilliseconds} ms) must be below " +
                $"StartElectionTimeout ({StartElectionTimeout} ms). Heartbeats are sent from the CheckLeader " +
                "timer pass, so its interval bounds the real heartbeat cadence regardless of HeartbeatInterval; " +
                "at or above StartElectionTimeout, followers time out before the next heartbeat and leadership " +
                "churns indefinitely. Lower CheckLeaderInterval or raise StartElectionTimeout.");

        // The per-node de-dup window must sit below the heartbeat cadence: a heartbeat round only
        // reaches a peer once RecentHeartbeat has elapsed since the last send, so a window at or
        // above HeartbeatInterval skips every timer-driven round and only forced rounds (promotion,
        // read-index) ever reach peers — heartbeats and the repair path go silent while the leader
        // believes it is beating.
        if (RecentHeartbeat >= HeartbeatInterval)
            throw new RaftException(
                $"[Kommander] RecentHeartbeat ({RecentHeartbeat.TotalMilliseconds} ms) must be below " +
                $"HeartbeatInterval ({HeartbeatInterval.TotalMilliseconds} ms). The de-dup window skips a peer " +
                "contacted within RecentHeartbeat, so a window at or above the heartbeat cadence suppresses " +
                "every timer-driven heartbeat — and with it the only follower catch-up path. " +
                "Lower RecentHeartbeat or raise HeartbeatInterval.");

        if (EnableQuiescence && PingInterval <= TimeSpan.Zero)
            throw new RaftException(
                "[Kommander] EnableQuiescence=true requires SWIM to be enabled (PingInterval > 0). " +
                "Quiesced followers stop watching the per-partition heartbeat timer and detect a dead " +
                "leader only via the SWIM failure detector, so a non-positive PingInterval would leave " +
                "them unable to fail over. Set PingInterval > 0, or set EnableQuiescence=false.");

        if (EnableQuiescence && PingInterval.TotalMilliseconds >= StartElectionTimeout)
            throw new RaftException(
                $"[Kommander] EnableQuiescence=true requires PingInterval ({PingInterval.TotalMilliseconds} ms) " +
                $"< StartElectionTimeout ({StartElectionTimeout} ms). " +
                "Quiesced followers detect leader failure via SWIM Suspect (approximately one PingInterval), " +
                "so a PingInterval at or above StartElectionTimeout regresses quiesced failover latency. " +
                "Lower PingInterval, raise StartElectionTimeout, or set EnableQuiescence=false.");

        if (LeadershipConfirmationTimeout <= TimeSpan.Zero)
            throw new RaftException(
                "[Kommander] LeadershipConfirmationTimeout must be positive. ConfirmLeadershipAsync " +
                "(read-index) waits up to this long for a quorum ack round; a non-positive value would " +
                "fail every confirmation immediately, making quorum-confirmed reads permanently unavailable.");

        if (CheckQuorumIntervalMultiplier < 0)
            throw new RaftException(
                $"[Kommander] CheckQuorumIntervalMultiplier ({CheckQuorumIntervalMultiplier}) must not be negative. " +
                "Use 0 to derive the check-quorum window from StartElectionTimeout, or a value of at least 2.");

        if (EnableCheckQuorum && CheckQuorumIntervalMultiplier == 1)
            throw new RaftException(
                "[Kommander] CheckQuorumIntervalMultiplier must be at least 2 (or 0 = derived) when EnableCheckQuorum=true. " +
                "The step-down window is HeartbeatInterval * CheckQuorumIntervalMultiplier; a window of a " +
                "single heartbeat interval steps a healthy leader down whenever one ack round is merely " +
                "delayed, causing spurious leadership churn under ordinary load.");

        if (EnableCheckQuorum && CheckQuorumIntervalMultiplier >= 2
            && HeartbeatInterval.TotalMilliseconds * CheckQuorumIntervalMultiplier > StartElectionTimeout)
            throw new RaftException(
                $"[Kommander] HeartbeatInterval ({HeartbeatInterval.TotalMilliseconds} ms) * CheckQuorumIntervalMultiplier " +
                $"({CheckQuorumIntervalMultiplier}) = {HeartbeatInterval.TotalMilliseconds * CheckQuorumIntervalMultiplier} ms " +
                $"must not exceed StartElectionTimeout ({StartElectionTimeout} ms) when EnableCheckQuorum=true. " +
                "Check-quorum exists so an isolated leader steps down BEFORE the other voters can elect a " +
                "replacement; a window past the election timeout leaves a two-leader window in which the " +
                "old leader still acknowledges writes that will never commit. Lower the multiplier (0 derives " +
                "the window from StartElectionTimeout) or raise StartElectionTimeout.");

        if (LeadershipBarrierTimeout <= TimeSpan.Zero)
            throw new RaftException(
                "[Kommander] LeadershipBarrierTimeout must be positive. A newly elected leader that " +
                "inherited uncommitted prior-term entries holds leadership unpublished until its barrier " +
                "no-op commits; a non-positive timeout would make it revert to Follower immediately on " +
                "every such promotion, so the partition could never elect a serving leader.");

        if (ProposalTimeout <= TimeSpan.Zero)
            throw new RaftException(
                "[Kommander] ProposalTimeout must be positive. It bounds how long a write caller waits "
                + "for its proposal to reach a terminal state; a non-positive value would time out every "
                + "write before it could possibly commit.");

        if (SelfRepairPeerDownGrace < TimeSpan.Zero)
            throw new RaftException(
                $"[Kommander] SelfRepairPeerDownGrace ({SelfRepairPeerDownGrace}) must not be negative. " +
                "It is how long a promotion gate defers its destructive self-repair while a voter peer " +
                "is down; use TimeSpan.Zero to disable the grace and let the refusal counts alone govern.");

        if (JoinTimeout <= TimeSpan.Zero)
            throw new RaftException(
                $"[Kommander] JoinTimeout ({JoinTimeout}) must be positive. " +
                "It is the liveness ceiling on join admission and initialization; without it a join " +
                "against a cluster that cannot assemble would hang silently.");

        if (JoinPromotionStallTimeout <= LearnerPromotionStableWindow + UpdateNodesInterval)
            throw new RaftException(
                $"[Kommander] JoinPromotionStallTimeout ({JoinPromotionStallTimeout}) must be longer than " +
                $"LearnerPromotionStableWindow ({LearnerPromotionStableWindow}) plus UpdateNodesInterval " +
                $"({UpdateNodesInterval}). A caught-up learner on an idle cluster makes no progress while the " +
                "leader observes it for the stable window and waits for its next promotion tick, so a shorter " +
                "stall timeout would fail a healthy join.");

        if (SnapshotReceiveSessionTtl <= TimeSpan.Zero)
            throw new RaftException(
                $"[Kommander] SnapshotReceiveSessionTtl ({SnapshotReceiveSessionTtl}) must be positive. " +
                "It bounds how long an idle snapshot-receive session is retained before its buffer is released.");

        if (SnapshotTransferStepTimeout <= TimeSpan.Zero)
            throw new RaftException(
                $"[Kommander] SnapshotTransferStepTimeout ({SnapshotTransferStepTimeout}) must be positive. " +
                "It bounds each awaited step of an outbound snapshot transfer; without it a hung export or " +
                "install RPC parks the transfer forever and its in-flight guard blocks every later rescue.");

        if (SnapshotChunkAckTimeout <= TimeSpan.Zero)
            throw new RaftException(
                $"[Kommander] SnapshotChunkAckTimeout ({SnapshotChunkAckTimeout}) must be positive. " +
                "It bounds the acknowledgement of one snapshot chunk; without it a receiver whose install " +
                "path is wedged holds the transfer open for the whole SnapshotTransferStepTimeout.");

        if (SnapshotMaxPendingSessions <= 0)
            throw new RaftException(
                $"[Kommander] SnapshotMaxPendingSessions ({SnapshotMaxPendingSessions}) must be positive. " +
                "It caps the number of concurrent snapshot-receive sessions on the production receive path.");

        if (SnapshotMaxPendingBytes <= 0)
            throw new RaftException(
                $"[Kommander] SnapshotMaxPendingBytes ({SnapshotMaxPendingBytes}) must be positive. " +
                "It caps total buffered snapshot bytes across all in-progress receive sessions.");

        if (SnapshotStagingMemoryBytes < 0)
            throw new RaftException(
                $"[Kommander] SnapshotStagingMemoryBytes ({SnapshotStagingMemoryBytes}) must not be negative. " +
                "It is the memory budget for staged snapshot bytes when a SnapshotStagingDirectory is set; " +
                "zero stages every session on disk.");

        if (SnapshotStagingDirectory is not null && string.IsNullOrWhiteSpace(SnapshotStagingDirectory))
            throw new RaftException(
                "[Kommander] SnapshotStagingDirectory is blank. Set a node-private directory to stage large " +
                "snapshots on disk, or leave it null to stage them in memory.");

#if BROWSER
        // The browser runs TLS itself: a page cannot load or present a client certificate, and it
        // cannot replace the server-certificate check. Refuse every option that asks for one of
        // these, rather than fail with PlatformNotSupportedException on the first request. This
        // check also keeps the certificate code of the REST client unreachable in the browser
        // targets, which BrowserPlatformSuppressions.cs relies on.
        if (TransportSecurity.NodeAuthenticationMode == RaftNodeAuthenticationMode.MutualTls
            || TransportSecurity.AllowInsecureCertificateValidation
            || TransportSecurity.TrustedServerCertificateThumbprints is { Count: > 0 }
            || TransportSecurity.ClientCertificate is not null
            || !string.IsNullOrWhiteSpace(TransportSecurity.ClientCertificatePath))
            throw new RaftException(
                "[Kommander] The browser build does not support certificate-based transport security " +
                "(NodeAuthenticationMode.MutualTls, a client certificate, pinned server thumbprints, or " +
                "AllowInsecureCertificateValidation). The browser does TLS itself; use Disabled or SharedSecret.");
#endif

        if (TransportSecurity.NodeAuthenticationMode == RaftNodeAuthenticationMode.MutualTls)
        {
            // Mirrors the Kommander.Server startup checks so embedded hosts that never parse a command
            // line get the same fail-fast. Without it the first symptom is a peer that cannot connect,
            // which reads as a network fault rather than a configuration error.
            if (TransportSecurity.AllowInsecureCertificateValidation)
                throw new RaftException(
                    "[Kommander] AllowInsecureCertificateValidation cannot be combined with " +
                    "NodeAuthenticationMode.MutualTls. mTLS derives all of its security from validating " +
                    "the peer certificate, so bypassing that validation leaves the transport unauthenticated " +
                    "while appearing to be configured for mutual TLS.");

            if (TransportSecurity.ClientCertificate is null
                && string.IsNullOrWhiteSpace(TransportSecurity.ClientCertificatePath))
            {
                throw new RaftException(
                    "[Kommander] NodeAuthenticationMode.MutualTls requires a client certificate. Set " +
                    "TransportSecurity.ClientCertificatePath (or TransportSecurity.ClientCertificate for an " +
                    "already-loaded instance); without one this node cannot complete a TLS client handshake " +
                    "against its peers.");
            }

            // Resolve now so a bad path or password surfaces here rather than at first replication.
            TransportSecurity.GetClientCertificate();
        }

        // A mark that the audit can never match leaves the Warning it was meant to lower, and the
        // log gives no hint why. Refuse it here with the key that is wrong.
        if (MaxClockOffset < TimeSpan.Zero)
            throw new RaftException(
                $"[Kommander] MaxClockOffset ({MaxClockOffset}) must not be negative; use zero for no limit.");

        // A restore whose log lacks its newest entry merges a bound that runs up to the slack ahead of
        // real time. A limit at or below that would refuse the messages of a healthy node.
        if (MaxClockOffset > TimeSpan.Zero && MaxClockOffset.TotalMilliseconds <= RaftWriteAhead.HlcFloorSlackMs)
            throw new RaftException(
                $"[Kommander] MaxClockOffset ({MaxClockOffset}) must be above {RaftWriteAhead.HlcFloorSlackMs} ms, or zero " +
                "for no limit. A healthy node can lead its wall clock by that much after a restore, and a " +
                "smaller limit would refuse its messages.");

        if (ClockOffsetWarnThreshold < TimeSpan.Zero)
            throw new RaftException(
                $"[Kommander] ClockOffsetWarnThreshold ({ClockOffsetWarnThreshold}) must not be negative; use zero to disable the warning.");

        if (IntendedFenceDeviations is null)
            throw new RaftException(
                "[Kommander] IntendedFenceDeviations must not be null. Leave it empty when no fence is " +
                "turned off on purpose.");

        foreach (KeyValuePair<string, string> mark in IntendedFenceDeviations)
        {
            if (!RaftSafetyOptionAudit.ReportableOptions.Contains(mark.Key))
                throw new RaftException(
                    $"[Kommander] IntendedFenceDeviations names '{mark.Key}', which the safety audit never " +
                    "reports. Use one of: " +
                    string.Join(", ", RaftSafetyOptionAudit.ReportableOptions.Order(StringComparer.Ordinal)) + ".");

            if (string.IsNullOrWhiteSpace(mark.Value))
                throw new RaftException(
                    $"[Kommander] IntendedFenceDeviations['{mark.Key}'] has no reason. The startup log prints " +
                    "the reason in place of a warning, so it must say why this fence is off.");
        }

        // A wrong placeholder set fails silently in the other direction: the removal checks would
        // skip a voter that holds data, or count nothing at all for this node.
        if (PlaceholderVoters is null)
            throw new RaftException(
                "[Kommander] PlaceholderVoters must not be null. Leave it empty when every roster " +
                "voter holds data.");

        string localEndpoint = string.Concat(Host, ":", Port);

        foreach (string placeholder in PlaceholderVoters)
        {
            if (string.IsNullOrWhiteSpace(placeholder))
                throw new RaftException(
                    "[Kommander] PlaceholderVoters has a blank entry. Each entry must be the " +
                    "endpoint of a roster voter that holds no data, in host:port form.");

            if (string.Equals(placeholder, localEndpoint, StringComparison.Ordinal))
                throw new RaftException(
                    $"[Kommander] PlaceholderVoters names the local endpoint '{localEndpoint}'. A " +
                    "placeholder holds no data and never leads, so a node cannot declare itself one.");
        }

        // PartitionExecutorPoolSize: no throw needed — the RaftExecutorPool constructor
        // clamps negative values to 1 and treats 0 as ProcessorCount.  This note keeps
        // validation self-documenting for readers who look here expecting to find all
        // range checks in one place.
        // Effective value: PartitionExecutorPoolSize > 0 ? PartitionExecutorPoolSize
        //                : PartitionExecutorPoolSize == 0 ? Environment.ProcessorCount : 1
    }

    /// <summary>
    /// Returns every safety or liveness fence this configuration leaves off or weakened; see
    /// <see cref="RaftSafetyOptionAudit"/>. Empty when every fence the audit knows about is on.
    ///
    /// <para><see cref="RaftManager"/> calls this once at startup and logs each entry, so a
    /// deployment can be audited from its own logs. It never throws and never changes a value —
    /// a value outside its valid range is <see cref="Validate"/>'s job, and that one does throw.</para>
    /// </summary>
    public IReadOnlyList<RaftSafetyOptionDeviation> GetSafetyOptionDeviations() =>
        RaftSafetyOptionAudit.Inspect(this);

    /// <summary>
    /// Returns transport security settings with legacy compatibility values applied.
    /// </summary>
    public RaftTransportSecurityOptions GetEffectiveTransportSecurity()
    {
        bool mutualTls = TransportSecurity.NodeAuthenticationMode == RaftNodeAuthenticationMode.MutualTls;

        // The legacy bearer token is only a shared-secret alias. Folding it in under MutualTls would
        // populate a secret the mode never consults, leaving it to be transmitted or logged for no
        // benefit.
        string? sharedSecret = mutualTls
            ? TransportSecurity.SharedSecret
            : string.IsNullOrWhiteSpace(TransportSecurity.SharedSecret)
                ? HttpAuthBearerToken
                : TransportSecurity.SharedSecret;

        return new RaftTransportSecurityOptions
        {
            NodeAuthenticationMode = TransportSecurity.NodeAuthenticationMode,
            SharedSecret = string.IsNullOrWhiteSpace(sharedSecret) ? null : sharedSecret,
            HeaderName = TransportSecurity.HeaderName,
            RequireTls = TransportSecurity.RequireTls,
            AllowInsecureCertificateValidation = TransportSecurity.AllowInsecureCertificateValidation,
            AllowedClockSkew = TransportSecurity.AllowedClockSkew,
            // Normalized once here so every transport compares against the same canonical form, rather
            // than each call site re-deriving it (or forgetting to).
            TrustedServerCertificateThumbprints =
                RaftClientCertificateValidator.NormalizeAll(TransportSecurity.TrustedServerCertificateThumbprints),
            TrustedClientCertificateThumbprints =
                RaftClientCertificateValidator.NormalizeAll(TransportSecurity.TrustedClientCertificateThumbprints),
            ClientCertificatePath = TransportSecurity.ClientCertificatePath,
            ClientCertificatePassword = TransportSecurity.ClientCertificatePassword,
            // This method allocates a fresh options object per call, so resolving the certificate from
            // the source instance keeps a single loaded X509Certificate2 shared across every derived
            // copy. Letting each copy lazily load its own would open one key container per copy.
            ClientCertificate = mutualTls
                ? TransportSecurity.GetClientCertificate()
                : TransportSecurity.ClientCertificate
        };
    }

    private volatile RaftTransportAuthenticator? _cachedAuthenticator;
    private readonly object _authenticatorLock = new();

    /// <summary>
    /// Returns a shared <see cref="RaftTransportAuthenticator"/> for this configuration's effective
    /// transport security, building it once and caching it.
    /// <para>
    /// The authenticator holds immutable signing state — the UTF-8-encoded shared secret and the
    /// SHA-256 replay-cache namespace derived from it — so reconstructing it per request (as every
    /// incoming/outgoing REST and unary gRPC auth path previously did) re-encoded and re-hashed the
    /// secret each time and also allocated a fresh effective-security options object via
    /// <see cref="GetEffectiveTransportSecurity"/>. Caching one instance removes that per-request cost;
    /// the shared static replay cache is unaffected (it lives on the type, not the instance).
    /// </para>
    /// <para><b>Live reconfiguration:</b> the cached authenticator captures the effective security at
    /// first use. If <see cref="TransportSecurity"/> (or the legacy bearer token) is mutated after the
    /// first auth operation, call <see cref="InvalidateTransportAuthenticator"/> to force a rebuild;
    /// there is intentionally no automatic invalidation, matching the "explicit and atomic replacement"
    /// contract for a security-sensitive object.</para>
    /// </summary>
    public RaftTransportAuthenticator GetTransportAuthenticator()
    {
        RaftTransportAuthenticator? cached = _cachedAuthenticator;
        if (cached is not null)
            return cached;

        lock (_authenticatorLock)
            return _cachedAuthenticator ??= new RaftTransportAuthenticator(GetEffectiveTransportSecurity());
    }

    /// <summary>
    /// Clears the cached <see cref="GetTransportAuthenticator"/> instance so the next call rebuilds it
    /// from the current <see cref="TransportSecurity"/>. Call after mutating transport-security settings.
    /// </summary>
    public void InvalidateTransportAuthenticator()
    {
        lock (_authenticatorLock)
            _cachedAuthenticator = null;
    }
}
