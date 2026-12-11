using Kommander.Data;
using Kommander.Diagnostics;
using Kommander.Scheduling;
using Kommander.Time;

namespace Kommander.Consensus;

/// <summary>
/// The consensus nucleus of one partition: the handful of fields that every concern in the
/// partition state machine reads — term, role, commit/apply frontiers, quiescence, and the
/// promotion barrier.
///
/// <para><b>Why this type exists.</b> <see cref="RaftPartitionStateMachine"/> was a single class
/// holding ~50 mutable fields with no type boundary between concerns, so any method could reach
/// any field and the coupling was invisible. Splitting it required first naming the state that
/// genuinely IS shared: <see cref="NodeState"/> and <see cref="CurrentTerm"/> alone are read from
/// essentially every concern, so a collaborator that owned no shared state at all was not
/// achievable. This object is that shared surface, and it is deliberately the ONLY shared surface:
/// a collaborator takes this plus explicit dependencies, never a back-reference to the state
/// machine. Anything a collaborator needs beyond these fields must be declared, which is the whole
/// point — it makes coupling visible in the constructor instead of discoverable by reading 5,000
/// lines.</para>
///
/// <para><b>Concurrency.</b> Mutated only from the partition executor's single-writer thread and
/// holds no locks on any consensus path by design. <see cref="NodeState"/> is published through a
/// volatile backing field because it is read off-thread (see below). The one lock in this object
/// guards the applied-frontier waiter registry (<see cref="RegisterAppliedFrontierWaiter"/>): it is
/// taken by off-thread lease readers that park on the frontier, and by the executor only while such
/// a reader is parked — never when nothing waits, which is the steady state. Do not add
/// synchronization anywhere else here: the single-owner guarantee is what makes the whole consensus
/// path lock-free, and a lock on a consensus field would sit on every hot path in the partition.</para>
/// </summary>
internal sealed class RaftPartitionCoreState
{
    /// <summary>
    /// Partition this state belongs to, and the node that owns it. Written once by
    /// <see cref="RaftPartitionStateMachine"/> at construction; used only to identify the
    /// partition in an invariant violation report, never in a protocol decision.
    /// <para>Assigned after construction rather than through a constructor because the field
    /// initializer that creates this object runs before the state machine's own fields are set.
    /// A report from a test stub that never calls <see cref="SetIdentity"/> reads
    /// <c>[?/0]</c>, which is a worse message but never a wrong decision.</para>
    /// </summary>
    private int partitionId;

    private string? localEndpoint;

    /// <summary>Records the partition and node identity used in invariant violation reports.</summary>
    public void SetIdentity(int partition, string? endpoint)
    {
        partitionId = partition;
        localEndpoint = endpoint;
    }

    /// <summary>
    /// Volatile backing store for <see cref="NodeState"/>. The state machine itself only ever
    /// mutates this from the executor's single-writer thread, but the role is read off-thread by
    /// <c>RaftPartition.GetState</c> (the snapshot path that keeps hot <c>AmILeader</c> pollers off
    /// the executor queue), so every transition must be published with release semantics rather
    /// than left in a core-local write buffer.
    /// </summary>
    private volatile int nodeStateValue = (int)RaftNodeState.Follower;

    /// <summary>
    /// The raw role of this node. Kept as a property over a volatile field so that all the
    /// existing transition sites publish the new role to off-thread readers automatically — do not
    /// reintroduce a plain field here.
    /// <para>Any assignment to a non-Leader role also kills the published leadership lease
    /// (<see cref="LeadershipLease"/>) before the role is published, so every demotion path
    /// invalidates the off-thread confirmation fast path structurally — no per-site call needed.</para>
    /// </summary>
    public RaftNodeState NodeState
    {
        get => (RaftNodeState)nodeStateValue;
        set
        {
            RaftNodeState previous = (RaftNodeState)nodeStateValue;

            if (value != RaftNodeState.Leader)
                KillLeadershipLease();

            // Leadership-loss bookkeeping (see PendingLeadershipLossTerm). Recorded here, in the
            // one place every demotion path goes through, so no call site can forget it.
            if (value == RaftNodeState.Leader)
            {
                if (previous != RaftNodeState.Leader)
                    ledTerm = currentTermValue;
            }
            else if (previous == RaftNodeState.Leader)
            {
                pendingLeadershipLossTerm = ledTerm;
            }

            nodeStateValue = (int)value;
        }
    }

    /// <summary>The term this node most recently became leader in; the term reported on leadership loss.</summary>
    private long ledTerm = -1;

    /// <summary>
    /// The term of a leadership stint that ended and has not been reported to the application yet
    /// (-1 = none). Set by the <see cref="NodeState"/> setter on every Leader → non-Leader
    /// transition and consumed by <see cref="TryTakePendingLeadershipLoss"/> from the host's
    /// leader-changed notification and from the partition tick. It carries the term the node LED
    /// in, captured at promotion, so a demotion caused by adopting a higher term still reports the
    /// term the consumer's belief-only state (staged intents, locks) was keyed on.
    /// </summary>
    private long pendingLeadershipLossTerm = -1;

    /// <summary>
    /// Takes the pending leadership-loss notification, if any. Executor thread only.
    /// </summary>
    public bool TryTakePendingLeadershipLoss(out long lostTerm)
    {
        lostTerm = pendingLeadershipLossTerm;
        pendingLeadershipLossTerm = -1;
        return lostTerm >= 0;
    }

    /// <summary>Backing store for <see cref="CurrentTerm"/>. Written on the executor's single-writer
    /// thread with release semantics; the executor reads it plainly and off-thread readers go
    /// through <see cref="PublishedTerm"/>, which is a diagnostic/fence input, never a leadership
    /// proof (that is the lease, whose lifecycle the setter controls).</summary>
    private long currentTermValue;

    /// <summary>
    /// The current term as seen from any thread. The value is at most one executor write behind and
    /// is what <see cref="IRaft.GetPartitionTerm"/> reports: a consumer reads it, does its
    /// belief-only work, and fences the resulting proposal with it — the executor then re-checks the
    /// fence against the authoritative term before accepting, so a stale read here costs a
    /// <see cref="RaftOperationStatus.TermMismatch"/>, never a misplaced write.
    /// </summary>
    public long PublishedTerm => Volatile.Read(ref currentTermValue);

    /// <summary>Current Raft term. Persisted through the WAL hard state; see
    /// <c>CompleteRestoreAsync</c> for why the log tail alone is not authoritative.
    /// <para>A property so every term change also kills the published leadership lease
    /// (<see cref="LeadershipLease"/>): a term change is exactly the event that makes a cached
    /// confirmation stale, and routing it through the setter covers every adoption path —
    /// including follower-side adoptions that never call <c>FailAllActiveProposalWaiters</c>.</para>
    /// </summary>
    public long CurrentTerm
    {
        get => currentTermValue;
        set
        {
            if (currentTermValue == value)
                return;

            // Raft §5.1: a node's term never decreases. Every adoption path already takes the
            // higher of the two terms, so a decrease here means one of them stopped doing so —
            // and a node that regresses its term can vote twice in the same term.
            RaftInvariants.RequireNoRegression(
                RaftInvariants.TermMonotonic, currentTermValue, value, partitionId, localEndpoint);

            KillLeadershipLease();
            Volatile.Write(ref currentTermValue, value);
        }
    }

    /// <summary>
    /// The published leadership-confirmation lease, or <see langword="null"/> when none is live.
    /// Written only by the executor thread; read from arbitrary threads. Immutable snapshot behind
    /// a volatile reference so an off-thread reader never observes a torn (term, ticks) pair.
    /// Invalidated structurally by the <see cref="NodeState"/> and <see cref="CurrentTerm"/>
    /// setters, and explicitly by <c>ReadIndexCoordinator.FailAllWaiters</c> /
    /// <c>ResetForNewLeadership</c>. Freshness (heartbeat-interval window) is the reader's check.
    /// </summary>
    private volatile LeadershipLease? leadershipLease;

    /// <summary>Reads the current leadership lease snapshot (may be <see langword="null"/>).</summary>
    public LeadershipLease? LeadershipLease => leadershipLease;

    /// <summary>Publishes a fresh leadership lease. Executor thread only; called from the
    /// read-index quorum confirmation and from a same-term ack that completes a majority contact,
    /// the two events that prove a quorum still follows this leader.</summary>
    public void PublishLeadershipLease(long term, long confirmedTicks) =>
        leadershipLease = new(term, confirmedTicks);

    /// <summary>Kills the published lease. Idempotent; safe to call from any demotion/reset path.</summary>
    public void InvalidateLeadershipLease() => KillLeadershipLease();

    /// <summary>
    /// The single lease-death path behind the <see cref="NodeState"/> and <see cref="CurrentTerm"/>
    /// setters and <see cref="InvalidateLeadershipLease"/>. Nulls the lease and then releases every
    /// off-thread reader parked on the applied frontier: each of them re-validates the lease on wake,
    /// finds it gone, and hands its decision to the executor path at once instead of sitting until
    /// its frontier index applies (which a demoted node may never do locally) or its deadline passes.
    /// <para>The lease is nulled BEFORE the readers are released, and the release path carries a full
    /// fence, so a reader that registers concurrently either sees the dead lease on its post-register
    /// re-validation or is found in the registry by the release — never neither.</para>
    /// </summary>
    private void KillLeadershipLease()
    {
        leadershipLease = null;
        ReleaseAppliedFrontierWaiters();
    }

    /// <summary>
    /// Set once the WAL restore has completed. Guards <c>CompleteRestoreAsync</c> against a second
    /// replay.
    /// </summary>
    public bool Restored;

    /// <summary>
    /// Set by the application (<see cref="IRaft.SetCandidacyWithheld"/>) while this replica must not
    /// lead the partition: its projection is known to be incomplete and it is waiting to be re-seeded.
    /// Read by the election coordinator on every campaign entry and by the transfer receive path;
    /// written from any thread, hence volatile.
    /// </summary>
    public volatile bool CandidacyWithheld;

    /// <summary>
    /// AppendEntries (heartbeats and entry batches) this partition answered before its restore
    /// completed. Every such ack carried no position and every entry batch was refused. Test-visible
    /// so a scenario can prove the pre-restore window was actually reached.
    /// </summary>
    public long AppendsAnsweredBeforeRestore;

    // ── Storage integrity ─────────────────────────────────────────────────────────────────
    // The verdicts a restore or the running engine can reach about this partition's storage, and
    // what each withholds. Written on the executor (the restore turn, the tick); read by the election
    // coordinator on every campaign and vote decision and, off-thread, by the health probe — hence
    // the volatile accessors. A quarantine is never a reason to stop acknowledging what the node
    // really holds: the acks are truthful, and withholding them would only stop the leader from
    // repairing this replica.

    private int storageState;

    private long lostAcknowledgedThrough = -1;

    private string? storageFailReason;

    /// <summary>
    /// This partition's storage verdict; see <see cref="RaftPartitionStorageState"/>. Healthy until a
    /// restore or the tick says otherwise.
    /// </summary>
    public RaftPartitionStorageState StorageState
    {
        get => (RaftPartitionStorageState)Volatile.Read(ref storageState);
        set => Volatile.Write(ref storageState, (int)value);
    }

    /// <summary>
    /// For <see cref="RaftPartitionStorageState.LostAcknowledgedEntries"/>: the acknowledged-presence
    /// watermark the restore found above the log, which the contiguous presence frontier must reach
    /// again before the quarantine lifts. -1 otherwise.
    /// </summary>
    public long LostAcknowledgedThrough
    {
        get => Volatile.Read(ref lostAcknowledgedThrough);
        set => Volatile.Write(ref lostAcknowledgedThrough, value);
    }

    /// <summary>For <see cref="RaftPartitionStorageState.EngineFailed"/>: the storage engine's message, naming the damaged file.</summary>
    public string? StorageFailReason
    {
        get => Volatile.Read(ref storageFailReason);
        set => Volatile.Write(ref storageFailReason, value);
    }

    /// <summary>
    /// For a <see cref="RaftPartitionStorageState.LostAcknowledgedEntries"/> that came from the backend's
    /// lost-synced-writes verdict (<see cref="RaftRestoreStorageVerdict.LogTermBar"/>): the term of the
    /// surviving frontier at restore. The quarantine lifts when the presence frontier passes
    /// <see cref="LostAcknowledgedThrough"/> (set to one above the surviving frontier) <em>or</em> when the
    /// frontier's term rises above this bar — a leader's own entry at a newer term proves the log is
    /// that leader's prefix even when its log is shorter than the stale one. -1 for the watermark verdict.
    /// </summary>
    public long LostSyncedWritesTermBar
    {
        get => Volatile.Read(ref lostSyncedWritesTermBar);
        set => Volatile.Write(ref lostSyncedWritesTermBar, value);
    }

    private long lostSyncedWritesTermBar = -1;

    /// <summary>The backend's reason for the lost-synced-writes verdict, for the health probe and the log lines; null for the watermark verdict.</summary>
    public string? LostSyncedWritesReason
    {
        get => Volatile.Read(ref lostSyncedWritesReason);
        set => Volatile.Write(ref lostSyncedWritesReason, value);
    }

    private string? lostSyncedWritesReason;

    /// <summary>
    /// Set by the follower append path while the lost-synced-writes quarantine holds: the leader's
    /// empty heartbeat carried a frontier equal to this partition's, which proves the log is the
    /// leader's whole log (Log Matching Property). The third way the quarantine lifts, and the one a
    /// quiet partition needs.
    /// </summary>
    public volatile bool LostSyncedWritesLeaderConfirmed;

    /// <summary>
    /// True once the lost-entries quarantine's repair condition holds: the live frontier is past the
    /// watermark (or past the surviving frontier, for the lost-synced-writes verdict), or its term
    /// is above the verdict's bar, or the leader's heartbeat confirmed the frontier as its own
    /// (<see cref="LostSyncedWritesLeaderConfirmed"/>). The gates read it so they open on the very
    /// tick the repair lands.
    /// </summary>
    public bool LostAcknowledgedEntriesRepaired(IRaftWalFacade wal)
    {
        if (wal.GetPresentIndex() >= LostAcknowledgedThrough)
            return true;

        long bar = LostSyncedWritesTermBar;
        if (bar < 0)
            return false;

        return LostSyncedWritesLeaderConfirmed || wal.GetPresentTerm() > bar;
    }

    /// <summary>
    /// Set while the application-floor repair is outstanding: the restore refused consumer replay
    /// because the application's durable floor sat below the compaction floor, so committed applies are
    /// held and the tick asks the leader for a whole-partition snapshot until one installs. Kept apart
    /// from <see cref="StorageState"/> because the lost-entries verdict takes the state when both hold,
    /// and the apply hold must outlive that.
    /// </summary>
    public volatile bool ApplicationFloorRepairPending;

    /// <summary>
    /// True while the storage verdict withholds this replica's candidacy (and refuses a leadership
    /// transfer to it), with the reason for the log line. A lost-entries quarantine lifts the moment the
    /// contiguous presence frontier reaches the watermark again — judged here from the live frontier,
    /// so the gate opens on the very tick the repair lands; the tick flips the state and logs it.
    /// </summary>
    public bool StorageWithholdsCandidacy(IRaftWalFacade wal, out string reason)
    {
        switch (StorageState)
        {
            case RaftPartitionStorageState.LostAcknowledgedEntries:
            {
                if (LostAcknowledgedEntriesRepaired(wal))
                    break;

                long present = wal.GetPresentIndex();
                long bar = LostSyncedWritesTermBar;
                reason = bar >= 0
                    ? $"the storage engine lost synced writes and the surviving log (contiguous through {present}, term {wal.GetPresentTerm()}) may be a stale prefix; it must not lead or vote until a leader has replicated past {present}, appended an entry from a term above {bar}, or confirmed this frontier as its own"
                    : $"the log is contiguous through {present} but this node had acknowledged ids through {LostAcknowledgedThrough} as durably held; it must not lead or vote until the leader has replicated past that watermark";
                return true;
            }

            case RaftPartitionStorageState.ApplicationFloorBelowCompaction:
                reason = "the application's durable floor is below the WAL compaction floor; this replica waits for the leader's snapshot and must not lead from an incomplete store";
                return true;

            case RaftPartitionStorageState.EngineFailed:
                reason = $"the storage engine fail-stopped: {StorageFailReason}";
                return true;
        }

        if (ApplicationFloorRepairPending)
        {
            reason = "the application's durable floor is below the WAL compaction floor; this replica waits for the leader's snapshot and must not lead from an incomplete store";
            return true;
        }

        reason = "";
        return false;
    }

    /// <summary>
    /// True while the storage verdict denies this replica's votes, real and pre-votes alike (a pre-vote
    /// grant is a promise to vote). Narrower than <see cref="StorageWithholdsCandidacy"/>: a replica
    /// whose application floor fell below the compaction floor keeps voting, because its Raft log is
    /// complete and only its application state is behind — withholding its vote would cost the
    /// partition a voter for no safety gain.
    /// </summary>
    public bool StorageDeniesVote(IRaftWalFacade wal, out string reason)
    {
        if (StorageState is RaftPartitionStorageState.LostAcknowledgedEntries or RaftPartitionStorageState.EngineFailed)
            return StorageWithholdsCandidacy(wal, out reason);

        reason = "";
        return false;
    }

    /// <summary>
    /// When <see langword="true"/> this partition is quiesced: no per-partition heartbeats are
    /// expected or sent.  Followers gate elections on SWIM node state instead of the heartbeat
    /// timer.  Only set when <see cref="RaftConfiguration.EnableQuiescence"/> is on.
    /// <para>Assign through <see cref="SetQuiesced"/> rather than directly, so the hot-set
    /// tracking stays consistent.</para>
    /// </summary>
    public bool Quiesced { get; private set; }

    /// <summary>
    /// Optional callback invoked whenever <see cref="Quiesced"/> transitions.
    /// <see langword="true"/> = just quiesced (leave hot set); <see langword="false"/> = just
    /// un-quiesced (re-enter hot set).  Fired under the single-owner guarantee so no extra
    /// locking is required in the callback implementation.  Set by <see cref="RaftPartition"/>
    /// via <c>SetOnQuiesceChanged</c>; <see langword="null"/> in unit tests that use stub hosts.
    /// </summary>
    public Action<bool>? OnQuiesceChanged;

    /// <summary>
    /// Assigns <paramref name="value"/> to <see cref="Quiesced"/> and notifies
    /// <see cref="OnQuiesceChanged"/> on an actual state change.  Must be called instead of
    /// directly assigning the property so the hot-set tracking stays consistent.
    /// </summary>
    public void SetQuiesced(bool value)
    {
        if (Quiesced == value)
            return;

        Quiesced = value;
        OnQuiesceChanged?.Invoke(value);
    }

    // ── Vacated leaderships ───────────────────────────────────────────────────────────────

    /// <summary>
    /// For each peer, the highest term through which that peer is known NOT to lead this partition.
    /// Executor thread only.
    ///
    /// <para><b>Where the evidence comes from.</b> A vote-path message is the sender's own statement
    /// about its role: a pre-vote probe or a leaderless notice for term V comes from a follower at
    /// term V - 1, and a real vote request for term V from a candidate at term V. In each case the
    /// sender leads no term below V when it sends.</para>
    ///
    /// <para><b>Why it stays true.</b> A node becomes the leader of a term only through a candidacy
    /// that starts one term below it, so a node seen as a follower at V - 1, or as a candidate at V,
    /// can only ever lead V or a later term. The statement therefore holds however late or out of
    /// order the message arrives. That is what the two other signals lack: SWIM liveness says the
    /// node is up, not that it leads, and a handshake carries no term, so a handshake delivered late
    /// would vacate a leadership the sender won after it sent the handshake.</para>
    ///
    /// <para><b>What reads it.</b> The quiesced gates treat the expected leader as vacated
    /// (<c>ElectionCoordinator.ExpectedLeadershipVacated</c>), and the follower append path refuses
    /// a quiesce marker from the peer at a term it does not lead — a delayed message of a leadership
    /// that ended, and the one late append whose effect has no bound (see
    /// <c>FollowerAppendHandler</c>). The record never refuses entries or an ordinary heartbeat.</para>
    /// </summary>
    private readonly Dictionary<string, long> notLeadingThrough = [];

    /// <summary>
    /// Records that <paramref name="endpoint"/> leads no term up to and including
    /// <paramref name="throughTerm"/>. Returns true when this is news for the current term. A
    /// statement below <see cref="CurrentTerm"/> is dropped: the term fence already refuses that
    /// leader, and the term only climbs.
    /// </summary>
    public bool NoteNotLeading(string endpoint, long throughTerm)
    {
        if (string.IsNullOrEmpty(endpoint) || throughTerm < CurrentTerm)
            return false;

        bool known = notLeadingThrough.TryGetValue(endpoint, out long through);

        if (!known || through < throughTerm)
            notLeadingThrough[endpoint] = throughTerm;

        return !known || through < CurrentTerm;
    }

    /// <summary>
    /// True when <paramref name="endpoint"/> is known not to lead <paramref name="term"/>; see
    /// <see cref="notLeadingThrough"/>.
    /// </summary>
    public bool IsKnownNotLeading(string endpoint, long term) =>
        notLeadingThrough.Count > 0
        && notLeadingThrough.TryGetValue(endpoint, out long through)
        && term <= through;

    /// <summary>
    /// HLC timestamp of the last real proposal enqueued on this leader.
    /// Zero until the first proposal arrives after winning election.
    /// Used to determine when the partition has been idle long enough to quiesce:
    /// once <c>now - LastProposalAt &gt; QuiesceAfter</c> and no proposal is short of quorum
    /// (settled proposals retained for ticket lookup do not count), the leader sends a quiesce
    /// marker and stops heartbeating.
    /// </summary>
    public HLCTimestamp LastProposalAt;

    /// <summary>
    /// Monotonic-tick shadow of <see cref="LastProposalAt"/> used by the quiesce-after GATE, so an
    /// idle leader quiesces after a true local elapsed interval rather than one distorted by peer skew.
    /// 0 until the first proposal after winning election.
    /// </summary>
    public long LastProposalAtTicks;

    /// <summary>
    /// The live-replica retention floor this leader sends its followers on every AppendLogs, the
    /// budget that goes with it, and the term the heartbeat round computed them in
    /// (<see cref="HeartbeatDriver"/>). They are sent only while <see cref="ReplicatedRetentionTerm"/>
    /// equals <see cref="CurrentTerm"/>: a node that leads again must not send the floor of an
    /// earlier leadership before its first round has computed a new one, and until then its
    /// followers keep the floor the previous leader gave them.
    /// </summary>
    public long ReplicatedRetentionFloor;

    /// <inheritdoc cref="ReplicatedRetentionFloor"/>
    public long ReplicatedRetentionBudget;

    /// <inheritdoc cref="ReplicatedRetentionFloor"/>
    public long ReplicatedRetentionTerm = -1;

    /// <summary>
    /// Highest log index the leader has durably committed (set by <c>CompleteLeaderCommit</c>).
    /// Compared against the per-peer commit frontiers in <c>SendHeartbeat</c> to decide whether
    /// a follower gap warrants backfill. Intentionally excludes in-flight proposed-but-uncommitted
    /// entries so healthy followers don't trigger spurious WAL reads under write load.
    /// Reset to -1 on every leader→follower transition.
    /// <para>Volatile-backed (like <see cref="NodeState"/>) because the leadership-lease fast path
    /// reads it off-thread; the executor thread stays the only writer.</para>
    /// <para><b>Not a commit frontier, and not an upper bound on <see cref="LastAppliedIndex"/>.</b>
    /// It counts only what THIS leader committed in THIS term, so a snapshot install or a restore
    /// legitimately leaves the applied frontier above it — both import a committed prefix this
    /// leader never committed itself. An invariant check of the form "applied never exceeds
    /// committed" was tried against this field and removed: it fires on the snapshot-install and
    /// rollback paths, which are correct. The WAL's commit frontier, not this field, is what bounds
    /// the applied frontier.</para>
    /// </summary>
    public long LocalCommittedIndex
    {
        get => Volatile.Read(ref localCommittedIndexValue);
        set
        {
            // The committed frontier only advances. The two declared regressions have their own
            // named methods (ResetLocalCommittedIndexOnDemotion, SeedLocalCommittedIndexOnPromotion)
            // so a regression is always a stated intent at the call site rather than a bare
            // assignment that a reader has to reason about.
            RaftInvariants.RequireNoRegression(
                RaftInvariants.CommittedFrontierMonotonic,
                Volatile.Read(ref localCommittedIndexValue),
                value,
                partitionId,
                localEndpoint);

            Volatile.Write(ref localCommittedIndexValue, value);
        }
    }

    /// <summary>
    /// Clears the leader-side committed frontier on a leader→follower transition. This is the one
    /// declared regression of <see cref="LocalCommittedIndex"/>: the value means "what THIS node
    /// committed as leader", so it carries no meaning once the node is not the leader, and
    /// carrying it forward would let a stale frontier feed the backfill and quiesce gates in the
    /// next term.
    /// </summary>
    public void ResetLocalCommittedIndexOnDemotion() =>
        Volatile.Write(ref localCommittedIndexValue, -1);

    /// <summary>
    /// Anchors the committed frontier to the WAL's commit frontier at promotion. A second declared
    /// regression: the incoming value is what this node's own log proves is committed, which can
    /// sit below a frontier left over from an earlier leadership that the demotion reset did not
    /// run for (a promotion that follows a promotion). The WAL is authoritative at this point, so
    /// the anchor wins over the remembered value.
    /// </summary>
    public void SeedLocalCommittedIndexOnPromotion(long commitFrontier) =>
        Volatile.Write(ref localCommittedIndexValue, commitFrontier);

    /// <summary>
    /// Test-only escape from the monotonic check, for a unit test that stages a leader's frontier
    /// directly instead of driving a propose/commit cycle. Never call from product code.
    /// </summary>
    internal void SetLocalCommittedIndexUnchecked(long value) =>
        Volatile.Write(ref localCommittedIndexValue, value);

    private long localCommittedIndexValue = -1;

    /// <summary>
    /// The committed frontier captured at the moment this node became leader — the boundary between
    /// <em>restored</em> committed entries (present in the WAL at promotion) and entries committed
    /// <em>live</em> during this leadership term. The idle-tail backfill in <c>SendHeartbeat</c> only
    /// re-ships a sub-threshold follower gap when <see cref="LocalCommittedIndex"/> has advanced past
    /// this floor, i.e. a live commit exists that a healthy follower would already have received.
    /// This preserves the invariant that a leader does not push restored local state to followers
    /// until new entries are proposed, while still healing a genuinely-committed tail entry a follower
    /// missed once writes go quiet. Re-anchored at every promotion (both <c>BecomeLeader</c>
    /// paths) and only ever read while <c>NodeState == Leader</c>, so it needs no follower-side reset —
    /// a stale value from a prior term is always overwritten before the next leader can heartbeat.
    /// </summary>
    public long LiveCommitFloor = -1;

    /// <summary>
    /// Highest log index that has been delivered to the consumer via
    /// <see cref="IRaftPartitionHost.InvokeReplicationReceived"/> or
    /// <see cref="IRaftPartitionHost.InvokeSystemReplicationReceived"/>.
    /// Initialized to -1 (nothing applied yet).
    ///
    /// <para>Maintained on both the follower append path and the leader commit path, and
    /// <b>seeded on restore</b>: <c>CompleteRestoreAsync</c> sets it to the reconstructed
    /// commit frontier because the WAL restore already delivered every committed entry below that
    /// frontier to the consumer. Skipping this seed would make promotion re-deliver the retained log.</para>
    ///
    /// <para>On promotion, <c>DrainCommittedAppliesAsync</c> uses this as the start
    /// of a WAL range-read so that every committed entry between the current cursor
    /// and the commit frontier is delivered to the consumer before the partition is
    /// advertised as the serving leader — a no-op for entries already applied during restore.</para>
    ///
    /// <para>Volatile-backed (like <see cref="NodeState"/>) because the leadership-lease fast path
    /// reads it off-thread; the executor thread stays the only writer. The lease fast path must
    /// read <see cref="LocalCommittedIndex"/> BEFORE this — commit-index monotonicity is what makes
    /// that order the safe one.</para>
    /// </summary>
    public long LastAppliedIndex
    {
        get => Volatile.Read(ref lastAppliedIndexValue);
        set
        {
            // The applied frontier has no declared regression at all, on any path. An entry
            // delivered to the consumer cannot be undelivered, so lowering this value would make
            // the node re-deliver a prefix it already applied — the exact shape of the leader
            // re-delivery hole the restore seed exists to prevent.
            RaftInvariants.RequireNoRegression(
                RaftInvariants.AppliedFrontierMonotonic,
                Volatile.Read(ref lastAppliedIndexValue),
                value,
                partitionId,
                localEndpoint);

            Volatile.Write(ref lastAppliedIndexValue, value);

            // Wake the off-thread readers whose target this advance covers, and only those. The
            // registry is keyed by required index, so a reader parked on the end of an 84-entry
            // batch is not touched by the 83 advances below it (the per-entry cost under a parked
            // reader used to be one continuation per parked reader per applied entry).
            //
            // The full fence is load-bearing. This is the store-buffering shape: the store above
            // versus the registry's "something is parked" count that a reader publishes with a
            // full fence before it re-reads the frontier. Without a fence on THIS side the count
            // load could be satisfied before the store above is visible, both sides would read the
            // stale value, and a reader would be parked on an index already applied — a lost wake
            // that only its deadline would end. One fence per applied entry is the price, and it
            // is far below the consumer delivery that precedes every call here.
            Interlocked.MemoryBarrier();
            if (Volatile.Read(ref parkedAppliedFrontierWaiters) != 0)
                WakeCoveredAppliedFrontierWaiters(value);
        }
    }

    private long lastAppliedIndexValue = -1;

    // ── applied-frontier waiter registry ─────────────────────────────────────────────────────

    /// <summary>
    /// Off-thread lease readers parked until <see cref="LastAppliedIndex"/> covers their required
    /// index, one entry per DISTINCT required index (readers that need the same index share one
    /// entry and one completion), kept sorted ascending by index so an advance pops covered heads
    /// from the front and never scans the rest. Guarded by <see cref="appliedFrontierWaitersLock"/>.
    /// The expected population is a handful of entries (readers that landed inside one batch's
    /// commit-to-apply window), so a sorted list beats a tree here.
    /// </summary>
    private readonly List<AppliedFrontierWaiter> appliedFrontierWaiters = [];

    private readonly object appliedFrontierWaitersLock = new();

    /// <summary>
    /// Mirror of <c>appliedFrontierWaiters.Count</c> published for the lock-free check in the
    /// <see cref="LastAppliedIndex"/> setter: the apply loop takes the registry lock only while
    /// this is non-zero. Written under the lock with a full fence (see
    /// <see cref="RegisterAppliedFrontierWaiter"/> for why the fence matters).
    /// </summary>
    private long parkedAppliedFrontierWaiters;

    /// <summary>
    /// Diagnostic: readers signalled by an applied-frontier advance that covered their index
    /// (release wakes from a lease death are not counted). A reader parked on index N must add
    /// exactly one here, on the advance that reaches N, whatever advances land below N meanwhile.
    /// </summary>
    private long appliedFrontierWakeups;

    /// <summary>Readers woken by a covering advance so far; see <see cref="appliedFrontierWakeups"/>.</summary>
    public long AppliedFrontierWakeups => Volatile.Read(ref appliedFrontierWakeups);

    /// <summary>Distinct required indexes currently parked on; test and diagnostic use.</summary>
    public int ParkedAppliedFrontierWaiterCount => (int)Volatile.Read(ref parkedAppliedFrontierWaiters);

    /// <summary>
    /// Parks an off-thread reader until <see cref="LastAppliedIndex"/> covers
    /// <paramref name="requiredIndex"/>. Returns <see langword="null"/> when the frontier already
    /// covers it (nothing to wait for); otherwise a waiter whose <see cref="AppliedFrontierWaiter.Covered"/>
    /// completes on the first advance that reaches the index. Readers that need the same index share
    /// the waiter. A reader that gives up before completion (deadline, cancellation, lease lapse) must
    /// call <see cref="AbandonAppliedFrontierWaiter"/> so the registry only ever holds live readers.
    /// <para><b>No lost wake.</b> The count is published with a full fence and the frontier is re-read
    /// after it, under the lock; the setter stores the frontier, fences, then reads the count. Of the
    /// two orders a concurrent advance can take, either the setter sees the count and pops this
    /// waiter, or the re-read here sees the new frontier and this method returns null. The fence on
    /// both sides is what rules out the third outcome (both read stale), which is the store-buffering
    /// reordering every mainstream CPU performs.</para>
    /// <para><b>Wake granularity.</b> The waiter completes only when its own index is covered, or on a
    /// lease death (<see cref="KillLeadershipLease"/>), so the reader must re-check the frontier after
    /// a wake rather than assume coverage.</para>
    /// </summary>
    public AppliedFrontierWaiter? RegisterAppliedFrontierWaiter(long requiredIndex)
    {
        if (Volatile.Read(ref lastAppliedIndexValue) >= requiredIndex)
            return null;

        lock (appliedFrontierWaitersLock)
        {
            int slot = FindAppliedFrontierSlot(requiredIndex, out bool found);

            AppliedFrontierWaiter waiter;
            if (found)
            {
                waiter = appliedFrontierWaiters[slot];
                waiter.Readers++;
            }
            else
            {
                waiter = new AppliedFrontierWaiter(requiredIndex);
                appliedFrontierWaiters.Insert(slot, waiter);
            }

            // Full fence: the count must be visible before the frontier is re-read below.
            Interlocked.Exchange(ref parkedAppliedFrontierWaiters, appliedFrontierWaiters.Count);

            if (Volatile.Read(ref lastAppliedIndexValue) < requiredIndex)
                return waiter;

            // Covered between the first check and the publish of the count: the setter may have
            // seen a zero count and skipped the registry, so pop the covered heads here.
            PopCoveredAppliedFrontierWaitersLocked(Volatile.Read(ref lastAppliedIndexValue));
            return null;
        }
    }

    /// <summary>
    /// Drops one reader from <paramref name="waiter"/>; removes the entry once no reader is left on
    /// it. No-op when the waiter already completed (it is no longer in the registry).
    /// </summary>
    public void AbandonAppliedFrontierWaiter(AppliedFrontierWaiter waiter)
    {
        lock (appliedFrontierWaitersLock)
        {
            if (waiter.Covered.IsCompleted)
                return;

            if (--waiter.Readers > 0)
                return;

            int slot = FindAppliedFrontierSlot(waiter.RequiredIndex, out bool found);
            if (found && ReferenceEquals(appliedFrontierWaiters[slot], waiter))
            {
                appliedFrontierWaiters.RemoveAt(slot);
                Interlocked.Exchange(ref parkedAppliedFrontierWaiters, appliedFrontierWaiters.Count);
            }
        }
    }

    /// <summary>
    /// Setter-side wake: pops and completes every head whose required index
    /// <paramref name="applied"/> covers. Entries above it stay parked untouched. Completions are
    /// signalled under the lock — a <see cref="TaskCreationOptions.RunContinuationsAsynchronously"/>
    /// source only queues the readers' continuations, it never runs one inline, so the lock is held
    /// for the queueing alone and the apply loop never executes reader code.
    /// </summary>
    private void WakeCoveredAppliedFrontierWaiters(long applied)
    {
        lock (appliedFrontierWaitersLock)
            PopCoveredAppliedFrontierWaitersLocked(applied);
    }

    private void PopCoveredAppliedFrontierWaitersLocked(long applied)
    {
        int covered = 0;
        while (covered < appliedFrontierWaiters.Count && appliedFrontierWaiters[covered].RequiredIndex <= applied)
        {
            AppliedFrontierWaiter waiter = appliedFrontierWaiters[covered];
            Interlocked.Add(ref appliedFrontierWakeups, waiter.Readers);
            waiter.Signal();
            covered++;
        }

        if (covered == 0)
            return;

        appliedFrontierWaiters.RemoveRange(0, covered);
        Interlocked.Exchange(ref parkedAppliedFrontierWaiters, appliedFrontierWaiters.Count);
    }

    /// <summary>
    /// Lease-death release: completes every parked waiter whatever its index, so each reader wakes,
    /// re-validates the lease, and falls through to the executor path now. Executor thread only.
    /// </summary>
    private void ReleaseAppliedFrontierWaiters()
    {
        // Same store-buffering shape as the setter (lease store above versus the reader's count
        // publish followed by its lease re-read), hence the same fence. Rare path; cost irrelevant.
        Interlocked.MemoryBarrier();
        if (Volatile.Read(ref parkedAppliedFrontierWaiters) == 0)
            return;

        lock (appliedFrontierWaitersLock)
        {
            foreach (AppliedFrontierWaiter waiter in appliedFrontierWaiters)
                waiter.Signal();

            appliedFrontierWaiters.Clear();
            Interlocked.Exchange(ref parkedAppliedFrontierWaiters, 0);
        }
    }

    /// <summary>Binary search over the sorted registry: the slot holding <paramref name="requiredIndex"/>,
    /// or the slot to insert it at when <paramref name="found"/> is false. Caller holds the lock.</summary>
    private int FindAppliedFrontierSlot(long requiredIndex, out bool found)
    {
        int low = 0, high = appliedFrontierWaiters.Count - 1;
        while (low <= high)
        {
            int mid = low + ((high - low) >> 1);
            long at = appliedFrontierWaiters[mid].RequiredIndex;
            if (at == requiredIndex)
            {
                found = true;
                return mid;
            }

            if (at < requiredIndex)
                low = mid + 1;
            else
                high = mid - 1;
        }

        found = false;
        return low;
    }

    /// <summary>
    /// Ticket of the in-flight promotion-barrier no-op, or <see cref="HLCTimestamp.Zero"/> when no
    /// barrier is pending. Armed by <c>BecomeLeaderAsync</c> when the election winner's WAL
    /// holds entries above the known commit frontier (inherited prior-term entries whose commit
    /// broadcast never reached this node). While armed, <c>NodeState == Leader</c> but
    /// <see cref="IRaftPartitionHost.Leader"/> stays unpublished, so <c>AmILeader</c> is false and
    /// the node does not serve; heartbeats still flow (they key off the role) so rival
    /// elections stay suppressed. <c>CompleteLeaderCommit</c> publishes leadership when the
    /// matching commit lands — its inherited-entry drain has by then applied every prior-term entry.
    /// Cleared on every leader→follower transition via <c>FailAllActiveProposalWaiters</c>.
    /// </summary>
    public HLCTimestamp LeadershipBarrierTicket = HLCTimestamp.Zero;

    /// <summary>Term the pending barrier was proposed in; the publish is fenced on it so a stale
    /// barrier completion from a superseded term can never publish leadership.</summary>
    public long LeadershipBarrierTerm = -1;

    /// <summary>
    /// HLC timestamp of the last accepted heartbeat (or equivalent leader contact). Stamped onto the
    /// wire for ordering; every elapsed-time GATE measures against
    /// <see cref="LastHeartbeatTicks"/> instead.
    /// </summary>
    public HLCTimestamp LastHeartbeat = HLCTimestamp.Zero;

    /// <summary>
    /// Monotonic shadow of <see cref="LastHeartbeat"/>: "how long since we last heard from a
    /// leader" on the follower side, and "when did we last beat" on the leader side. Both the
    /// follower election trigger and the leader heartbeat interval gate on this, which is why it
    /// lives here rather than with either one — a local quantity, deliberately not an HLC
    /// subtraction, which would inherit a remote peer's clock skew and could make a stale heartbeat
    /// look fresh. 0 means unset.
    /// </summary>
    public long LastHeartbeatTicks;

    /// <summary>HLC timestamp of the last vote this node granted.</summary>
    public HLCTimestamp LastVotation = HLCTimestamp.Zero;

    /// <summary>Monotonic shadow of <see cref="LastVotation"/>, driving the recent-vote cooldown
    /// that keeps a node that just granted a vote from immediately campaigning against it.
    /// The cooldown holds only until a leader is heard after this anchor — see
    /// <see cref="LastLeaderContactTicks"/>.</summary>
    public long LastVotationTicks;

    /// <summary>
    /// Monotonic tick of the last accepted leader RPC (an AppendLogs that passed the term and
    /// leadership fences, or an InstallSnapshot that adopted its sender). 0 = no leader heard since
    /// this partition started. Unlike <see cref="LastHeartbeatTicks"/> it is written ONLY by
    /// contact from a leader — never by a vote grant, a step-down or any other local transition —
    /// so comparing it with <see cref="LastVotationTicks"/> answers exactly "has a leader been heard
    /// since the cooldown was armed". That is the question the recent-vote cooldown exists to ask:
    /// it covers the window between a grant and the elected leader's first append; once the leader
    /// has been heard, the standard election timer (one <see cref="ElectionTimeout"/> of silence
    /// since <see cref="LastHeartbeatTicks"/>) is the correct gate. Keeping the cooldown in force
    /// past that point let a leader that stepped down within its voters' cooldown re-win every
    /// term, because its own cooldown ran from its later step-down and was shorter (GA flake
    /// TestDurableButUnansweredCommit.HeldReply, 2026-09-28).
    /// <para>Volatile-backed (like <see cref="NodeState"/>) because the leaderless read behind
    /// <see cref="IRaft.GetPartitionLeaderStatus"/> reads it from request threads; the executor
    /// thread stays the only writer.</para>
    /// </summary>
    public long LastLeaderContactTicks
    {
        get => Volatile.Read(ref lastLeaderContactTicksValue);
        set => Volatile.Write(ref lastLeaderContactTicksValue, value);
    }

    private long lastLeaderContactTicksValue;

    /// <summary>HLC timestamp when the current candidacy began; Zero when not campaigning.</summary>
    public HLCTimestamp VotingStartedAt = HLCTimestamp.Zero;

    /// <summary>Monotonic shadow of <see cref="VotingStartedAt"/>, bounding how long a candidacy
    /// may stall before the node gives up and retries.</summary>
    public long VotingStartedTicks;

    /// <summary>
    /// This node's current randomized election timeout. Re-drawn per election round so a symmetric
    /// split vote does not repeat forever; read by the follower election trigger, the recent-vote
    /// cooldown and the pre-vote leader-freshness gate.
    /// </summary>
    public TimeSpan ElectionTimeout;

    /// <summary>Monotonic timestamp when the barrier was armed; drives the
    /// <see cref="RaftConfiguration.LeadershipBarrierTimeout"/> revert in the leader tick.</summary>
    public long LeadershipBarrierArmedTicks;

    /// <summary>
    /// Endpoint of the peer a leadership transfer is converging on, or <see langword="null"/> when
    /// no handover is pending. Armed by <c>TransferLeadershipAsync</c> when the target's log is
    /// behind the leader's last index at request time. While set, the leader parks new proposals
    /// (see <c>LogReplicator.ReplicateLogs</c>) so that its last index holds still and the target
    /// can reach it (Raft §3.10); they are answered <see cref="Data.RaftOperationStatus.NodeIsNotLeader"/>
    /// once the handover has published the leader change, or re-admitted if the wait expires.
    /// Proposals already in flight keep committing: this node is still the leader and still
    /// replicates. Cleared by the handover itself, by the bounded-wait expiry in the leader tick,
    /// and by every leader→follower transition via <c>FailAllActiveProposalWaiters</c>.
    /// </summary>
    public string? PendingTransferTarget;

    /// <summary>Term the pending transfer was armed in; the deferred handover is fenced on it.</summary>
    public long PendingTransferTerm = -1;

    /// <summary>Monotonic timestamp when the pending transfer was armed.</summary>
    public long PendingTransferArmedTicks;

    /// <summary>How long the pending transfer may wait for its target, drawn from the election
    /// timeout at arm time; the leader tick expires the wait and resumes admission past it.</summary>
    public TimeSpan PendingTransferBound;

    /// <summary>The leader's last index when the pending transfer was armed, for the outcome log line.</summary>
    public long PendingTransferGoalIndex = -1;

    /// <summary>Reply correlation of the request that armed the pending transfer; completed with
    /// <see cref="Data.RaftOperationStatus.Pending"/> on handover or with the reason the wait ended.</summary>
    public ulong? PendingTransferReplyCorrelationId;
}

/// <summary>
/// One parked target index in <see cref="RaftPartitionCoreState"/>'s applied-frontier registry: the
/// index the readers need applied, the shared completion they await, and how many readers share it
/// (maintained under the registry lock; a reader that gives up decrements it through
/// <see cref="RaftPartitionCoreState.AbandonAppliedFrontierWaiter"/>). The completion runs its
/// continuations asynchronously so the apply loop that signals it never runs a reader inline.
/// </summary>
internal sealed class AppliedFrontierWaiter
{
    private readonly TaskCompletionSource source = new(TaskCreationOptions.RunContinuationsAsynchronously);

    public AppliedFrontierWaiter(long requiredIndex) => RequiredIndex = requiredIndex;

    /// <summary>The applied index the readers on this entry are waiting for.</summary>
    public long RequiredIndex { get; }

    /// <summary>Readers sharing this entry. Registry-lock protected.</summary>
    public int Readers = 1;

    /// <summary>Completes when the frontier covers <see cref="RequiredIndex"/>, or on a lease death;
    /// the reader re-checks the frontier after a wake.</summary>
    public Task Covered => source.Task;

    internal void Signal() => source.TrySetResult();
}
