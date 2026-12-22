using System.Diagnostics;
using System.Diagnostics.Metrics;
using Kommander.Data;
using Kommander.Diagnostics;
using Kommander.Gossip;
using Kommander.Logging;
using Kommander.Scheduling;
using Kommander.System;
using Kommander.Time;
using Kommander.WAL.Data;
using Microsoft.Extensions.Logging;

namespace Kommander.Consensus;

/// <summary>
/// Everything about becoming, or refusing to become, the leader of one partition: the pre-vote
/// probe (Raft §9.6), the real election, the vote-granting side of RequestVote (§5.2, §5.4.1), and
/// the tallies and vote records behind both.
///
/// <para><b>What stays outside.</b> Winning an election is not the same as taking office: this type
/// signals the win through the injected <c>becomeLeaderAsync</c> callback and the core performs the
/// promotion, whose ordering (drain applies, arm the barrier, publish leadership) is a separate
/// invariant. The same applies to the step-down bookkeeping on a higher term — this type decides
/// that a step-down is required, the core decides what a step-down consists of.</para>
///
/// <para><b>Correctness anchors</b> (all of them fixed Jepsen findings; preserve them exactly):
/// a RequestVote carrying a higher term is adopted <em>unconditionally</em>, including by a
/// follower, or a follower keeps ACKing a deposed leader at the old term and hands it a phantom
/// quorum; the step-down bookkeeping alone stays gated on node state. Pre-vote is strictly
/// side-effect-free with two deliberate exceptions, neither of them §3 vote state: un-quiescing,
/// which is scheduling state, and the record that the sender does not lead
/// (<see cref="NoteSenderDoesNotLead"/>), which only ends quiescence and refuses a delayed quiesce
/// marker of a leadership that ended. A candidate whose log is behind is denied by
/// <c>(lastLogTerm, lastLogIndex)</c> lexicographic comparison, never by index alone. And the vote
/// record is persisted to hard state <em>before</em> the grant is sent, so a crash cannot produce a
/// double vote in one term.</para>
///
/// <para><b>Concurrency.</b> Invoked only on the partition executor thread; holds no locks by
/// design.</para>
/// </summary>
internal sealed class ElectionCoordinator
{
    private readonly IRaftPartitionHost host;
    private readonly IRaftWalFacade wal;
    private readonly RaftPartitionCoreState coreState;
    private readonly ReplicationTracker tracker;

    private readonly ProposalRegistry? proposals;
    private readonly ILogger<IRaft> logger;

    /// <summary>Takes office after a won election. See the class remarks for why promotion is not
    /// performed here.</summary>
    private readonly Func<Task<bool>> becomeLeaderAsync;

    /// <summary>Fails and drops in-flight proposals when a higher term forces a step-down.</summary>
    private readonly Action failAllActiveProposalWaiters;

    /// <summary>Forces a heartbeat immediately after taking office so followers adopt the new term
    /// and rival elections stay suppressed.</summary>
    private readonly Func<bool, Task> sendHeartbeat;

    /// <summary>
    /// Monotonic tick of the first election this node suppressed because discovery had not yet
    /// reported (see the startup-join gate in <see cref="StartElectionAsync"/>); 0 while no
    /// suppression is in progress. Drives a one-shot Warning once the suppression outlasts one
    /// election timeout, because a node stuck behind that gate otherwise looks like an idle
    /// follower at term 0 and nothing in the log names the cause.
    /// </summary>
    private long discoveryGateSinceTicks;

    /// <summary>Whether the discovery-gate Warning was already emitted for the current suppression.</summary>
    private bool discoveryGateWarned;

    public ElectionCoordinator(
        IRaftPartitionHost host,
        IRaftWalFacade wal,
        RaftPartitionCoreState coreState,
        ReplicationTracker tracker,
        ILogger<IRaft> logger,
        Func<Task<bool>> becomeLeaderAsync,
        Action failAllActiveProposalWaiters,
        Func<bool, Task> sendHeartbeat,
        ProposalRegistry? proposals = null)
    {
        this.host = host;
        this.wal = wal;
        this.coreState = coreState;
        this.tracker = tracker;
        this.logger = logger;
        this.proposals = proposals;
        this.becomeLeaderAsync = becomeLeaderAsync;
        this.failAllActiveProposalWaiters = failAllActiveProposalWaiters;
        this.sendHeartbeat = sendHeartbeat;

        // Mix a STABLE, per-node identity into the seed so nodes in the same partition don't draw an
        // identical election-timeout sequence. A `seed ^ partitionId` gave every node in a partition the
        // same sequence, so after a symmetric split vote they'd keep choosing identical retry timeouts and
        // fire simultaneously forever — defeating the randomization meant to break the tie. Folding in
        // host.LocalNodeId gives each node its own reproducible sequence (deterministic given the node's
        // identity, so seeded runs stay repeatable per node). Only applies when a seed is configured; the
        // production default (null) already uses per-node Random.Shared.
        random = host.Configuration.ElectionTimeoutSeed is int seed
            ? new Random(DeriveElectionSeed(seed, host.PartitionId, host.LocalNodeId))
            : Random.Shared;

        RandomizeElectionTimeout();
    }

    /// <summary>
    /// Re-draws the election timeout from the full configured range rather than capping an
    /// incremented value. Incremental backoff converges competing nodes to EndElectionTimeout after
    /// one or two failed elections, so they fire at the same instant every time — a persistent
    /// split-vote livelock. Called at construction, on every failed candidacy, and on every vote
    /// grant (<see cref="RecordVoteCast"/>), so the order in which nodes campaign is re-drawn each
    /// term rather than fixed for the life of the process.
    /// </summary>
    public void RandomizeElectionTimeout() =>
        coreState.ElectionTimeout = TimeSpan.FromMilliseconds(
            random.Next(host.Configuration.StartElectionTimeout, host.Configuration.EndElectionTimeout));

    /// <summary>The endpoint this node has already accepted or voted for in <paramref name="term"/>,
    /// or an empty string when it has committed to nobody yet.</summary>
    public string GetExpectedLeader(long term) => expectedLeaders.GetValueOrDefault(term, "");

    /// <summary>Records the endpoint this node has accepted or voted for in <paramref name="term"/>.
    /// This is the record the "already voted for someone else this term" guard reads.</summary>
    public void RecordExpectedLeader(long term, string endpoint) => expectedLeaders[term] = endpoint;

    /// <summary>Forgets every vote target. Used by transitions that invalidate the whole record.</summary>
    public void ClearExpectedLeaders() => expectedLeaders.Clear();

    /// <summary>Discards the real-election tally.</summary>
    public void ClearVotes() => votes.Clear();

    /// <summary>
    /// Deterministically combines the configured election seed with the partition id and local node id
    /// so each node gets a distinct-but-reproducible election-timeout RNG sequence.
    /// <para>Uses a fixed integer hash-combine (<c>* 397 ^ …</c>) rather than
    /// <see cref="HashCode.Combine{T1,T2,T3}(T1,T2,T3)"/>, which seeds itself from a per-process random
    /// value and would therefore make the "seeded" timeouts differ across restarts — breaking the
    /// reproducibility the <see cref="RaftConfiguration.ElectionTimeoutSeed"/> knob exists to provide.</para>
    /// </summary>
    private static int DeriveElectionSeed(int configuredSeed, int partitionId, int localNodeId)
    {
        unchecked
        {
            int mixed = configuredSeed;
            mixed = mixed * 397 ^ partitionId;
            mixed = mixed * 397 ^ localNodeId;
            return mixed;
        }
    }

    /// <summary>
    /// Clears all bookkeeping for the current pre-vote round. Called when a candidacy is
    /// abandoned (Candidate→Follower) and when a real election begins, so a stale pre-vote
    /// round for an old term can never leak into and falsely promote a later term.
    /// Side-effect-free with respect to real Raft state (term/votes/leader are untouched).
    /// </summary>
    public void ResetPreVoteRound()
    {
        preVotes.Clear();
        preVoteTerm = -1;
        electionPhase = RaftElectionPhase.None;
    }

    /// <summary>
    /// Raft §5.4.1 log freshness; see <see cref="ElectionFreshness"/> for the rule, for the
    /// symmetric missing-term fallback, and for why it lives in its own type. Kept as a local
    /// forwarder so the two call sites below read the same as before.
    /// </summary>
    private static bool CandidateLogIsBehind(long remoteLastLogTerm, long remoteMaxLogId, long localLastLogTerm, long localMaxId) =>
        ElectionFreshness.CandidateLogIsBehind(remoteLastLogTerm, remoteMaxLogId, localLastLogTerm, localMaxId);

    /// <summary>
    /// The (index, term) log position this node advertises — and compares against — for Raft §5.4.1
    /// election freshness. Uses the WAL's contiguous-presence frontier, NOT the raw max id: the
    /// unanchored live-propose broadcast can write a lone high entry over a gap on a behind
    /// follower, and a raw-max comparison would let that node win an election while missing an
    /// arbitrary committed range — it would then serve as leader with an incomplete consumer
    /// projection (the §5.4.1 proof assumes contiguous logs). Falls back to the raw max id and
    /// last-entry term when the facade does not track presence (test stubs), preserving the legacy
    /// ordering there.
    /// </summary>
    /// <summary>Cadence of the quarantine lines below: one per interval, not one per election round or vote request.</summary>
    private static readonly TimeSpan StorageQuarantineLogInterval = TimeSpan.FromSeconds(30);

    private long lastStorageHoldLogTicks;

    private long lastStorageDenyLogTicks;

    /// <summary>
    /// Names a candidacy withheld by the storage quarantine at Warning, at most once per
    /// <see cref="StorageQuarantineLogInterval"/>: the election timer fires every round while the
    /// partition is leaderless, and the verdict was already reported at Critical when it was reached.
    /// </summary>
    private void LogStorageQuarantineHold(string reason, long nowTicks)
    {
        if (lastStorageHoldLogTicks != 0 && RaftMonotonic.Elapsed(lastStorageHoldLogTicks, nowTicks) < StorageQuarantineLogInterval)
            return;

        lastStorageHoldLogTicks = nowTicks;
        logger.LogWarnStorageQuarantineHoldsCandidacy(host.LocalEndpoint, host.PartitionId, coreState.NodeState, reason);
    }

    /// <summary>Names a (pre-)vote denied by the storage quarantine, rate-limited like <see cref="LogStorageQuarantineHold"/>.</summary>
    private void LogStorageQuarantineDeny(string kind, string candidate, long term, string reason)
    {
        long nowTicks = host.GetMonotonicTimestamp();
        if (lastStorageDenyLogTicks != 0 && RaftMonotonic.Elapsed(lastStorageDenyLogTicks, nowTicks) < StorageQuarantineLogInterval)
            return;

        lastStorageDenyLogTicks = nowTicks;
        logger.LogWarnStorageQuarantineDeniesVote(host.LocalEndpoint, host.PartitionId, coreState.NodeState, kind, candidate, term, reason);
    }

    private async ValueTask<(long MaxLogId, long LastLogTerm)> GetFreshnessLogPositionAsync()
    {
        long presentId = wal.GetPresentIndex();
        if (presentId >= 0)
            return (presentId, wal.GetPresentTerm());

        return (
            await wal.GetMaxLogAsync().ConfigureAwait(false),
            await wal.GetCurrentTermAsync().ConfigureAwait(false)
        );
    }

    /// <summary>
    /// Records the §5.4.1 log position a peer advertised on a vote-path message. Called for every
    /// RequestVotes probe and every grant received, so the map stays current even while this node
    /// denies the peer (a denial teaches the denier nothing otherwise).
    /// </summary>
    private void RecordPeerFreshness(string endpoint, long position)
    {
        if (position < 0)
            return;

        peerFreshness[endpoint] = (position, host.GetMonotonicTimestamp());
    }

    /// <summary>
    /// True when some committed voter is (a) known — from a recent vote-path advertisement — to
    /// hold a log position strictly above <paramref name="localPosition"/>, and (b) currently
    /// Alive per the failure detector. Used by the candidacy deference and by the promotion-gate
    /// escalations: while such a voter exists, refusing/yielding lets it win the term and repair
    /// this node by backfill, so destructive self-repair (tail truncation, gap-skipping drains)
    /// must wait. Both the TTL and the liveness gate exist so a departed or dead peer's stale
    /// advertisement can never hold liveness hostage.
    /// </summary>
    public bool KnowsFresherAliveVoter(long localPosition)
    {
        if (localPosition < 0 || peerFreshness.Count == 0)
            return false;

        long nowTicks = host.GetMonotonicTimestamp();

        foreach (RaftNode node in host.Nodes)
        {
            if (!host.IsVoter(node.Endpoint))
                continue;

            if (!peerFreshness.TryGetValue(node.Endpoint, out (long Position, long ObservedTicks) seen))
                continue;

            if (seen.Position <= localPosition)
                continue;

            if (RaftMonotonic.Elapsed(seen.ObservedTicks, nowTicks) > PeerFreshnessTtl)
                continue;

            if (host.GetNodeLiveness(node.Endpoint) == MemberLivenessState.Alive)
                return true;
        }

        return false;
    }

    /// <summary>
    /// The candidacy-deference gate: a node holding entries above an unfilled WAL gap knows it is
    /// missing a range some peer may hold; if a fresher live voter is known, campaigning is worse
    /// than waiting — this node would either lose, or win and refuse at the promotion gates, and
    /// each such refused term appends a new-term barrier no-op that RAISES this node's advertised
    /// last-log term above the complete peer's, locking it out of §5.4.1 forever (the Jepsen
    /// majority-hole wedge: four gapped voters out-elected the one complete node for the rest of
    /// the run). Yielding a bounded number of rounds quiets the election churn — and the
    /// vote-grant cooldowns it keeps refreshing — so the complete peer's own pre-vote can reach
    /// quorum. Bounded so a fresher peer that never campaigns cannot suppress this node forever.
    /// </summary>
    private bool ShouldDeferCandidacy() => ShouldDeferCandidacy(out _);

    /// <summary>
    /// <see cref="ShouldDeferCandidacy()"/> with the reason the round is yielded in
    /// <paramref name="reason"/> (empty when it is not), for the leaderless-stall Warning: the
    /// stall and withheld deferrals log once per episode by design, and an episode that began
    /// minutes before the leader died left nothing in the window where the partition had no leader.
    /// </summary>
    private bool ShouldDeferCandidacy(out string reason)
    {
        // A node whose own WAL write is stalled must not campaign: it would win on log freshness (a
        // deposed leader's log is the freshest by construction), then hold the partition again with a
        // disk that is not answering — exactly the leadership the step-down watchdog just shed. Unlike
        // the gap deferral below this is not bounded by a count: the condition is a local fact that
        // clears the moment the write completes, and while it holds every round yielded is a round a
        // healthy peer can win. Logged once per episode.
        if (IsLocalWalStalled())
        {
            if (!walStallDeferralLogged)
            {
                walStallDeferralLogged = true;
                logger.LogWarning(
                    "[{LocalEndpoint}/{PartitionId}/{State}] Deferring candidacy: this node's oldest pending WAL write has been unanswered for {AgeMs:F0} ms (bound {Bound}) — a stalled disk must not win the term; yielding until the write completes",
                    host.LocalEndpoint, host.PartitionId, coreState.NodeState, wal.GetOldestPendingWriteAgeMs(), host.Configuration.WalStallStepDownTimeout);
            }

            reason = $"this node's oldest pending WAL write has been unanswered for {wal.GetOldestPendingWriteAgeMs():F0} ms (bound {host.Configuration.WalStallStepDownTimeout}); a stalled disk must not win the term";
            return true;
        }

        walStallDeferralLogged = false;

        // The application withheld this replica's candidacy: its projection is incomplete and a term
        // it won would be served from that state (see IRaft.SetCandidacyWithheld). Like the stall
        // deferral this is unbounded — the condition is an application fact that clears when the
        // application says so, and every yielded round is one a complete peer can win. Logged once
        // per episode.
        if (coreState.CandidacyWithheld)
        {
            if (!candidacyWithheldLogged)
            {
                candidacyWithheldLogged = true;
                logger.LogWarnCandidacyWithheld(host.LocalEndpoint, host.PartitionId, coreState.NodeState);
            }

            reason = "the application withheld this replica's candidacy (its projection is incomplete)";
            return true;
        }

        candidacyWithheldLogged = false;

        // This node's wall clock is out of line with a majority of the voters. A term it won would stamp
        // entries with that clock, and with a fast clock the other voters refuse its messages anyway. Like
        // the two holds above it has no bound: it clears when the clock is corrected. Logged once per
        // episode.
        if (ClockHoldsCandidacy())
        {
            if (!clockHoldLogged)
            {
                clockHoldLogged = true;
                logger.LogWarnClockHoldsCandidacy(host.LocalEndpoint, host.PartitionId, coreState.NodeState);
            }

            reason = "the wall clock of this node is out of line with a majority of the voters";
            return true;
        }

        clockHoldLogged = false;

        if (!wal.HasPresenceGap() || !KnowsFresherAliveVoter(wal.GetPresentIndex()))
        {
            candidacyDeferrals = 0;
            reason = "";
            return false;
        }

        if (candidacyDeferrals >= MaxCandidacyDeferrals)
        {
            reason = "";
            return false;
        }

        candidacyDeferrals++;

        if (logger.IsEnabled(LogLevel.Information))
            logger.LogInformation("[{LocalEndpoint}/{PartitionId}/{State}] Deferring candidacy ({Attempt}/{MaxAttempts}): this log has a hole (contiguous through {PresentId}) and a fresher live voter is known — yielding the term so it can win and backfill.",
                host.LocalEndpoint, host.PartitionId, coreState.NodeState, candidacyDeferrals, MaxCandidacyDeferrals, wal.GetPresentIndex());

        reason = $"this log has a hole (contiguous through {wal.GetPresentIndex()}) and a fresher live voter is known; yielding round {candidacyDeferrals}/{MaxCandidacyDeferrals}";
        return true;
    }

    /// <summary>
    /// Multiple of <see cref="RaftConfiguration.EndElectionTimeout"/> after which a voter with no
    /// leader explains itself at Warning (see <see cref="LeaderlessForLong"/>).
    /// </summary>
    internal const int LeaderlessWarnTimeoutMultiple = 3;

    /// <summary>
    /// Monotonic tick from which this node counts its current leaderless episode; 0 while none is
    /// open. Set by the first election trigger after the leader went silent — at that trigger
    /// <see cref="RaftPartitionCoreState.LastHeartbeatTicks"/> is the genuine last contact, or the
    /// step-down tick of a node that led — and closed by a later leader contact
    /// (<see cref="RaftPartitionCoreState.LastLeaderContactTicks"/>, stamped only by an accepted
    /// AppendLogs or a leader adoption) or by this node's own promotion. Not derived from
    /// <c>LastHeartbeatTicks</c> alone because every failed candidacy re-stamps that.
    /// <para>Written only on the partition executor, always through <see cref="Volatile.Write(ref long, long)"/>,
    /// because <see cref="ReadLeaderlessMs"/> reads it from request threads for
    /// <see cref="IRaft.GetPartitionLeaderStatus"/>.</para>
    /// </summary>
    private long leaderlessSinceTicks;

    /// <summary>
    /// The last tick at which this node was a quiesced follower: through that tick it took its
    /// leader as present on SWIM's word, because a quiesced leader suppresses heartbeats by design.
    /// Stamped by the quiesced-follower branch of the leader check
    /// (<see cref="NoteQuiescedLeaderPresence"/>), including the tick on which the follower leaves
    /// quiescence to challenge. 0 when never quiesced. Executor thread only.
    /// <para>The leaderless anchor is the later of this and
    /// <see cref="RaftPartitionCoreState.LastHeartbeatTicks"/>. Without it, a follower that stayed
    /// quiesced for ten minutes and then lost its leader opened a period anchored at the last
    /// heartbeat before quiescence: it read ten minutes leaderless on the first trigger, its
    /// leaderless logs went to Warning at once, and a readiness probe on
    /// <see cref="IRaft.GetPartitionLeaderStatus"/> reported a majority-side node not ready for the
    /// whole of a normal failover.</para>
    /// </summary>
    private long quiescedLeaderPresentTicks;

    /// <summary>
    /// Records that this node is a quiesced follower at <paramref name="nowTicks"/>, so a
    /// leaderless period opened later does not start before this tick. Called by the leader check
    /// on every tick of the quiesced-follower branch, before it decides whether to stay calm or to
    /// challenge. Quiescence that ends on another path (a vote request, a wake-up append) keeps the
    /// stamp of the last quiesced tick, which the safety sweep bounds.
    /// </summary>
    internal void NoteQuiescedLeaderPresence(long nowTicks) => quiescedLeaderPresentTicks = nowTicks;

    /// <summary>
    /// Opens or continues the leaderless episode at an election trigger and returns its length. A
    /// leader contact that landed after the episode began closes it, so a leader that was merely
    /// slow (a GC pause past the election timeout) does not leave an old anchor behind that would
    /// make the next real outage read as hours long.
    /// </summary>
    private TimeSpan TrackLeaderless(long nowTicks)
    {
        long since = leaderlessSinceTicks;

        if (since != 0 && coreState.LastLeaderContactTicks > since)
            since = 0;

        if (since == 0)
        {
            since = coreState.LastHeartbeatTicks != 0 ? coreState.LastHeartbeatTicks : nowTicks;

            // A quiesced follower took its leader as present through its last quiesced tick.
            if (quiescedLeaderPresentTicks > since)
                since = quiescedLeaderPresentTicks;
        }

        if (since != leaderlessSinceTicks)
            Volatile.Write(ref leaderlessSinceTicks, since);

        return RaftMonotonic.Elapsed(since, nowTicks);
    }

    /// <summary>
    /// The length past which a leaderless episode counts as long:
    /// <see cref="LeaderlessWarnTimeoutMultiple"/> × <see cref="RaftConfiguration.EndElectionTimeout"/>.
    /// Shared by the Warning logs and <see cref="IRaft.GetPartitionLeaderStatus"/>.
    /// </summary>
    internal TimeSpan LeaderlessThreshold =>
        TimeSpan.FromMilliseconds((long)host.Configuration.EndElectionTimeout * LeaderlessWarnTimeoutMultiple);

    /// <summary>
    /// The length of the open leaderless episode at <paramref name="nowTicks"/>, in milliseconds,
    /// with the close rules applied at read time: 0 while this node is Leader by role, while no
    /// episode is open, and once a leader contact landed after the episode began (the next trigger
    /// clears the anchor; this read does not wait for it).
    /// <para>Safe from any thread: <see cref="leaderlessSinceTicks"/> and
    /// <see cref="RaftPartitionCoreState.LastLeaderContactTicks"/> are volatile reads of values that
    /// only the executor writes, and <see cref="RaftPartitionCoreState.NodeState"/> is volatile. The
    /// three reads are not one snapshot, so the answer can be one transition stale. The elapsed time
    /// is clamped at 0 because a request thread can read its clock before the executor stamps a
    /// later anchor.</para>
    /// </summary>
    internal long ReadLeaderlessMs(long nowTicks)
    {
        if (coreState.NodeState == RaftNodeState.Leader)
            return 0;

        long since = Volatile.Read(ref leaderlessSinceTicks);
        if (since == 0)
            return 0;

        if (coreState.LastLeaderContactTicks > since)
            return 0;

        return Math.Max(0L, (long)RaftMonotonic.Elapsed(since, nowTicks).TotalMilliseconds);
    }

    /// <summary>
    /// True once the open leaderless episode has outlasted <see cref="LeaderlessThreshold"/>;
    /// <paramref name="leaderlessMs"/> carries its length for the log line. The election paths then
    /// log at Warning what they otherwise log at Information or Debug: the pre-vote rounds this node
    /// starts, why it does not campaign, and why it denies a peer. Both survivors of a three-voter
    /// partition that cannot elect are in this state, so between them the Warning log names the
    /// gate that holds. Uses the same rules as <see cref="ReadLeaderlessMs"/>, so the logs and
    /// <see cref="IRaft.GetPartitionLeaderStatus"/> agree.
    /// </summary>
    private bool LeaderlessForLong(long nowTicks, out long leaderlessMs)
    {
        leaderlessMs = ReadLeaderlessMs(nowTicks);
        return leaderlessMs > (long)LeaderlessThreshold.TotalMilliseconds;
    }

    /// <summary>Closes the leaderless episode: this node took office.</summary>
    private void NoteLeaderEstablished() => Volatile.Write(ref leaderlessSinceTicks, 0);

    /// <summary>
    /// True while this node's own oldest pending WAL write is older than
    /// <see cref="RaftConfiguration.WalStallStepDownTimeout"/> — the same bound that demotes a leader,
    /// so a node that just stepped down for it is also barred from the next term. False when the
    /// watchdog is disabled.
    /// </summary>
    internal bool IsLocalWalStalled()
    {
        TimeSpan bound = host.Configuration.WalStallStepDownTimeout;
        return bound > TimeSpan.Zero && wal.GetOldestPendingWriteAgeMs() >= bound.TotalMilliseconds;
    }

    private bool walStallDeferralLogged;

    /// <summary>
    /// The campaign back-off "heard from the expected leader recently" test, shared by
    /// <see cref="StartElectionAsync"/> and <see cref="StartPreVoteAsync"/>. Measured as local
    /// elapsed time since the peer-activity store's monotonic receipt tick — NEVER as an HLC
    /// subtraction. The old HLC form (<c>currentTime - lastKnownHeartbeat</c>) stayed frozen at
    /// zero for the full duration of any absorbed clock skew, and each suppressed round refreshed
    /// the heartbeat anchor to <c>now</c>, so a former leader that once recorded an ACK from the
    /// new leader could keep treating it as fresh long after it died — blocking failover exactly
    /// where that node was needed to campaign (the HLC drift review's P1 finding).
    /// <para>On suppression the heartbeat anchors are refreshed only <b>forward</b> to the genuine
    /// receipt tick, never to <c>now</c>: a frozen difference must not extend the outer follower
    /// election gate.</para>
    /// </summary>
    /// <summary>
    /// The recent-vote cooldown, shared by <see cref="StartElectionAsync"/> and
    /// <see cref="StartPreVoteAsync"/>: true while this node must not campaign because it granted a
    /// vote (or stepped down) less than 2 × <see cref="RaftPartitionCoreState.ElectionTimeout"/>
    /// ago AND no leader has been heard since.
    /// <para><b>Why the leader-contact release.</b> The cooldown covers one window: between a grant
    /// and the elected leader's first append, when the voter's timer alone would let it campaign
    /// against the candidate it just backed (the vote's fsync on a loaded disk spans several
    /// ticks). Once a leader has been heard, that window is closed and the standard Raft
    /// rule applies: one election timeout of silence since the last heartbeat. Keeping the cooldown
    /// in force past the first contact made elections unfair. A leader that won, sent its barrier
    /// and stepped down inside its voters' cooldown (check-quorum, ~125 ms) had its own, shorter
    /// cooldown run from its later step-down, so it was always the first node eligible to campaign;
    /// every re-win re-armed the voters' cooldown, and with per-node timeouts drawn once the
    /// ordering never changed (28 identical terms in the GA flake
    /// TestDurableButUnansweredCommit.HeldReply, 2026-09-28). With the release a voter that heard
    /// the short-lived leader campaigns one timeout after its last append — before the deposed
    /// leader's 2 × timeout cooldown ends — and the fs11 anchoring (no leader heard between grants)
    /// keeps working unchanged, because it is exactly the no-contact case.</para>
    /// <para>Measured on the monotonic clock: both anchors are local ticks. The contact tick
    /// must be strictly later than the anchor — a step-down stamps the anchor after any contact it
    /// had, and a grant precedes the append it produces.</para>
    /// </summary>
    private bool InsideRecentVoteCooldown(long nowTicks)
    {
        if (coreState.LastVotationTicks == 0)
            return false;

        if (RaftMonotonic.Elapsed(coreState.LastVotationTicks, nowTicks) >= coreState.ElectionTimeout * 2)
            return false;

        if (coreState.LastLeaderContactTicks > coreState.LastVotationTicks)
        {
            if (logger.IsEnabled(LogLevel.Debug))
                logger.LogDebugRecentVoteCooldownReleasedByLeaderContact(
                    host.LocalEndpoint, host.PartitionId, coreState.NodeState,
                    RaftMonotonic.Elapsed(coreState.LastVotationTicks, nowTicks).TotalMilliseconds,
                    RaftMonotonic.Elapsed(coreState.LastLeaderContactTicks, nowTicks).TotalMilliseconds);
            return false;
        }

        return true;
    }

    private bool LeaderActivityIsFresh(string expectedLeader, long nowTicks)
    {
        long lastActivityTicks = host.GetLastNodeActivityTicks(expectedLeader, host.PartitionId);

        if (lastActivityTicks == 0 || RaftMonotonic.Elapsed(lastActivityTicks, nowTicks) >= coreState.ElectionTimeout)
            return false;

        // Back off and remember we saw the leader — anchored at the actual receipt tick.
        if (lastActivityTicks > coreState.LastHeartbeatTicks)
        {
            coreState.LastHeartbeat = host.GetLastNodeActivity(expectedLeader, host.PartitionId);
            coreState.LastHeartbeatTicks = lastActivityTicks;
        }

        return true;
    }

    /// <summary>
    /// True when <paramref name="expectedLeader"/> is no longer a peer of this partition: the
    /// committed replica set dropped it (a <c>RemoveReplica</c> of the leader completed), so the
    /// leadership this follower remembers is vacated no matter what SWIM says about the node —
    /// the node lives on and answers pings, it just stopped hosting this range.
    /// <para>Both quiesced gates defer to SWIM liveness: the follower election trigger
    /// (<c>CheckPartitionLeadershipAsync</c>) and the pre-vote deny in <see cref="VoteAsync"/>.
    /// Liveness is the right signal for a leader that died and a permanent false "still leading"
    /// for one that left: no follower campaigns, every pre-vote is denied, and the range stays
    /// leaderless until a write wakes it — which never comes, because every read is redirected to
    /// the departed leader (Kahuna 1.12.7 k8s-operator e2e, 2026-10-18: partition 3 unavailable
    /// for minutes after a placement trim removed its leader). Both gates consult this first.</para>
    /// <para>The local endpoint is never "gone": a follower that still remembers itself as the
    /// leader of the term (a step-down that kept the record) is handled by the ordinary
    /// heartbeat and cooldown rules, not by this vacancy signal. Legacy ranges and the system
    /// partition use the roster projection as their peer set, so a leader evicted from the roster
    /// reads as vacated too, which is equally correct.</para>
    /// </summary>
    public bool ExpectedLeaderLeftTheRange(string expectedLeader)
    {
        if (string.IsNullOrEmpty(expectedLeader) || expectedLeader == host.LocalEndpoint)
            return false;

        IReadOnlyList<RaftNode> peers = host.Nodes;

        for (int i = 0; i < peers.Count; i++)
        {
            if (string.Equals(peers[i].Endpoint, expectedLeader, StringComparison.Ordinal))
                return false;
        }

        return true;
    }

    /// <summary>
    /// True when the leadership this follower remembers for its current term is known to be over,
    /// whatever SWIM says about the node: <paramref name="expectedLeader"/> left the range
    /// (<see cref="ExpectedLeaderLeftTheRange"/>), or it stated on the vote path that it does not
    /// lead this term (<see cref="RaftPartitionCoreState.IsKnownNotLeading"/>).
    /// <para>Both quiesced gates ask this before they defer to SWIM liveness. Liveness answers
    /// "is the node up?". A leader that restarted, or stepped down on a storage fault, is up and
    /// leads nothing. While such a node could campaign, its own pre-vote was the way out. A node
    /// whose candidacy is held (storage quarantine, stalled disk, withheld by the application)
    /// sends no pre-vote, so every quiesced follower stayed calm, every pre-vote of a healthy peer
    /// was denied, and the partition had no leader until the hold ended — forever for a quarantine
    /// that only a leader can lift (Jepsen lost-tail, run 45829910335: partition 2 leaderless for
    /// the last 5.5 minutes of the run).</para>
    /// </summary>
    public bool ExpectedLeadershipVacated(string expectedLeader) =>
        ExpectedLeaderLeftTheRange(expectedLeader)
        || (!string.IsNullOrEmpty(expectedLeader) && coreState.IsKnownNotLeading(expectedLeader, coreState.CurrentTerm));

    /// <summary>
    /// Records that <paramref name="endpoint"/> left the leadership of <paramref name="term"/>, from a
    /// step-down notice that this node refuses for its timestamp. A node that stepped down in a term can
    /// lead only a later one, which is the same fact a vote-path message proves. Without the record a
    /// quiesced follower would keep trusting SWIM about a leader that left.
    /// </summary>
    public void NoteLeadershipLeft(string endpoint, long term) => NoteSenderDoesNotLead(endpoint, term + 1);

    /// <summary>
    /// Records what a vote-path message for <paramref name="voteTerm"/> proves about its sender: it
    /// leads no term below <paramref name="voteTerm"/> (see
    /// <see cref="RaftPartitionCoreState.NoteNotLeading"/> for why that holds for a pre-vote probe, a
    /// leaderless notice and a real vote request alike, and why a late message cannot make it false).
    /// When the sender is the leader this follower remembers for its current term, that leadership
    /// is vacated: the follower leaves quiescence, so its election timer — long expired — runs again
    /// and the next tick campaigns.
    /// <para>Runs before every grant decision, so a voter that then denies the sender (storage
    /// quarantine, outdated log) still learns the vacancy. Without that order a restarted leader
    /// whose log is behind was denied on every round by followers that stayed quiesced, and nobody
    /// else campaigned.</para>
    /// <para>The stale host leader is deliberately left in place, as on every other pre-vote path:
    /// the next leader's first append replaces it.</para>
    /// </summary>
    private void NoteSenderDoesNotLead(string endpoint, long voteTerm)
    {
        bool news = coreState.NoteNotLeading(endpoint, voteTerm - 1);

        if (coreState.NodeState != RaftNodeState.Follower
            || !coreState.IsKnownNotLeading(endpoint, coreState.CurrentTerm))
            return;

        if (expectedLeaders.GetValueOrDefault(coreState.CurrentTerm, "") != endpoint && host.Leader != endpoint)
            return;

        if (news)
            logger.LogInfoLeadershipVacated(host.LocalEndpoint, host.PartitionId, coreState.NodeState, endpoint, coreState.CurrentTerm, coreState.Quiesced);

        if (coreState.Quiesced)
            coreState.SetQuiesced(false);
    }

    /// <summary>Monotonic tick of the last leaderless notice this node sent; 0 = none.</summary>
    private long lastLeaderlessNoticeTicks;

    /// <summary>
    /// Sends a leaderless notice (<see cref="RequestVotesRequest.NoticeOnly"/>) to the voters of the
    /// range, at most once per election timeout. Called from an election-timer round that this node
    /// yields for a reason with no bound: a storage quarantine, a stalled disk, a candidacy the
    /// application withheld, or a wall clock that is out of line.
    /// <para><b>Why a held candidate still speaks.</b> A pre-vote does two things: it asks for a
    /// grant, and it tells every peer that the sender is a follower with no leader. A held candidate
    /// must not ask, but its peers still need the second part. A quiesced leader wakes on it and
    /// sends the append that teaches this node its leader, which is also the only way a
    /// lost-entries quarantine lifts. A follower that expects this node to lead treats the
    /// leadership as vacated (<see cref="NoteSenderDoesNotLead"/>).</para>
    /// <para>No round is opened, so a pre-grant from a peer that predates the flag is dropped by
    /// <see cref="ReceivedVoteAsync"/>. Repeated on the timer because the message is best-effort
    /// and a peer can be unreachable when the first one leaves.</para>
    /// </summary>
    private async Task SendLeaderlessNoticeAsync(HLCTimestamp currentTime, long nowTicks)
    {
        if (lastLeaderlessNoticeTicks != 0 && RaftMonotonic.Elapsed(lastLeaderlessNoticeTicks, nowTicks) < coreState.ElectionTimeout)
            return;

        if (CountVoterPeers() == 0)
            return;

        lastLeaderlessNoticeTicks = nowTicks;

        await RequestVotesAsync(currentTime, coreState.CurrentTerm + 1, preVote: true, noticeOnly: true).ConfigureAwait(false);
    }

    public async Task StartElectionAsync(HLCTimestamp currentTime, bool ignoreRecentVoteCooldown)
    {
        // Two gates: the roster role (a cluster Learner/Leaving node never campaigns anywhere)
        // and the per-partition voter check (under replica placement a roster Voter may be only
        // a Learner/Removing replica of THIS range — campaigning would inflate the range's
        // quorum with a vote the committed replica set does not grant it).
        if (host.LocalRole != ClusterMemberRole.Voter || !host.IsVoter(host.LocalEndpoint))
        {
            if (logger.IsEnabled(LogLevel.Debug))
                logger.LogDebugSuppressingElection(host.LocalEndpoint, host.PartitionId, coreState.NodeState, host.LocalRole, host.IsVoter(host.LocalEndpoint));
            return;
        }

        // Startup-join safety: an empty Nodes set means "single-node cluster" ONLY once discovery has
        // actually run. A seed-joining node starts with empty Nodes until the first UpdateNodes loads
        // its peers; self-electing in that window makes it win P0 leadership as a single-node quorum
        // and the existing cluster then follows it — but the joiner has an empty log (no partition
        // map), so the join deadlocks. Suppress the election until discovery reports (peers ⇒ normal
        // quorum election; genuinely none ⇒ legitimate single-node self-election). Does not affect a
        // real single-node cluster: UpdateNodes runs once at join time (ClusterJoinService) and sets
        // InitialNodesDiscovered with Nodes still empty, so the very next tick elects. The periodic
        // node-update timer is only the fallback for a join-time discovery failure.
        if (host.Nodes.Count == 0 && !host.InitialNodesDiscovered)
        {
            if (logger.IsEnabled(LogLevel.Debug))
                logger.LogDebugSuppressingElection(host.LocalEndpoint, host.PartitionId, coreState.NodeState, host.LocalRole, host.IsVoter(host.LocalEndpoint));

            // Name a stall behind this gate once it outlasts an election timeout. Before the join-time
            // discovery call existed, exactly this stall cost every embedded start up to one
            // UpdateNodesInterval and the log showed only a quiet follower at term 0.
            long gateNowTicks = host.GetMonotonicTimestamp();
            if (discoveryGateSinceTicks == 0)
            {
                discoveryGateSinceTicks = gateNowTicks;
            }
            else if (!discoveryGateWarned && RaftMonotonic.Elapsed(discoveryGateSinceTicks, gateNowTicks) > coreState.ElectionTimeout)
            {
                discoveryGateWarned = true;
                logger.LogWarnElectionSuppressedByDiscoveryGate(
                    host.LocalEndpoint,
                    host.PartitionId,
                    coreState.NodeState,
                    (long)RaftMonotonic.Elapsed(discoveryGateSinceTicks, gateNowTicks).TotalMilliseconds);
            }

            return;
        }

        discoveryGateSinceTicks = 0;
        discoveryGateWarned = false;

        long nowTicks = host.GetMonotonicTimestamp();
        TrackLeaderless(nowTicks);
        bool leaderlessWarn = LeaderlessForLong(nowTicks, out long leaderlessMs);

        // Storage quarantine: a log that lost acknowledged entries, an application store behind the
        // compaction floor, or a fail-stopped engine must not win a term. Unconditional and ahead of
        // every cooldown — a step-down notice skips the cooldown block below and must not skip this.
        if (coreState.StorageWithholdsCandidacy(wal, out string storageHold))
        {
            LogStorageQuarantineHold(storageHold, nowTicks);
            return;
        }

        // A stalled disk never campaigns, and neither does a replica whose candidacy the application
        // withheld or whose wall clock is out of line, whether this election was reached by timeout or by
        // a step-down notice from a peer (which skips the cooldown block below).
        if (CandidacyHeldWithoutBound() && ShouldDeferCandidacy(out string unconditionalDeferral))
        {
            if (leaderlessWarn)
                logger.LogWarnLeaderlessCandidacyHeld(host.LocalEndpoint, host.PartitionId, coreState.NodeState, leaderlessMs, LeaderlessWarnTimeoutMultiple, unconditionalDeferral);
            return;
        }

        if (!ignoreRecentVoteCooldown)
        {
            if (InsideRecentVoteCooldown(nowTicks))
            {
                if (leaderlessWarn)
                    logger.LogWarnLeaderlessCandidacyHeld(host.LocalEndpoint, host.PartitionId, coreState.NodeState, leaderlessMs, LeaderlessWarnTimeoutMultiple,
                        $"inside the recent-vote cooldown: granted a vote or stepped down {RaftMonotonic.Elapsed(coreState.LastVotationTicks, nowTicks).TotalMilliseconds:F0} ms ago and heard no leader since");
                return;
            }

            string expectedLeader = expectedLeaders.GetValueOrDefault(coreState.CurrentTerm, "");
            if (!string.IsNullOrEmpty(expectedLeader) && LeaderActivityIsFresh(expectedLeader, nowTicks))
            {
                if (leaderlessWarn)
                    logger.LogWarnLeaderlessCandidacyHeld(host.LocalEndpoint, host.PartitionId, coreState.NodeState, leaderlessMs, LeaderlessWarnTimeoutMultiple,
                        $"the expected leader {expectedLeader} showed activity {RaftMonotonic.Elapsed(host.GetLastNodeActivityTicks(expectedLeader, host.PartitionId), nowTicks).TotalMilliseconds:F0} ms ago");
                return;
            }

            // A gapped log with a fresher live voter known: yield the round (bounded) instead of
            // winning a term this node would refuse at the promotion gates. Skipped when a
            // pre-vote quorum promoted us here (peers already judged us electable).
            if (ShouldDeferCandidacy(out string deferral))
            {
                if (leaderlessWarn)
                    logger.LogWarnLeaderlessCandidacyHeld(host.LocalEndpoint, host.PartitionId, coreState.NodeState, leaderlessMs, LeaderlessWarnTimeoutMultiple, deferral);
                return;
            }
        }

        // No global "am I outdated?" pre-election veto here (removed): candidate eligibility is decided
        // per-voter by the RequestVote log-freshness predicate in VoteAsync. The old veto compared our
        // WAL max against the maximum ever recorded in startCommitIndexes — a dictionary that is never
        // pruned, so a peer that once advertised a higher (possibly uncommitted) tail and then
        // failed/left permanently suppressed every election even when the survivors held a valid quorum.

        // A real election is starting: discard any open pre-vote round so a stale
        // pre-grant set for an old hypothetical term can't bleed into this one.
        ResetPreVoteRound();

        coreState.NodeState = RaftNodeState.Candidate;
        host.Leader = "";
        expectedLeaders.Clear();
        coreState.VotingStartedAt = currentTime;
        coreState.VotingStartedTicks = nowTicks;

        await host.InvokeLeaderChanged(host.PartitionId, "");

        // Durably record the new term and our self-vote BEFORE adopting either in memory and before
        // soliciting votes (see the same call in ForceLeaderForTestingAsync for rationale). Persisted
        // first so a rejected write leaves nothing to undo. On a full disk (field incident 2026-09-01)
        // the write fails on every attempt; a term bumped in memory without a durable self-vote could
        // let this node vote a second time in that term after a crash. The attempt is abandoned
        // instead: the node drops back to Follower with its term unchanged, and the election timer
        // fires again on its own cadence until the WAL accepts the write.
        long candidateTerm = coreState.CurrentTerm + 1;

        if (!await wal.PersistHardStateAsync(candidateTerm, host.LocalEndpoint).ConfigureAwait(false))
        {
            logger.LogWarnHardStateNotPersisted(
                host.LocalEndpoint, host.PartitionId, coreState.NodeState, candidateTerm, host.LocalEndpoint,
                "election start", "Election abandoned; it is retried on the next election timeout.");

            coreState.NodeState = RaftNodeState.Follower;
            return;
        }

        coreState.CurrentTerm = candidateTerm;

        IncreaseVotes(host.LocalEndpoint, coreState.CurrentTerm);

        double delayMs = coreState.LastHeartbeatTicks != 0
            ? RaftMonotonic.Elapsed(coreState.LastHeartbeatTicks, nowTicks).TotalMilliseconds
            : 0;

        TagList electionTags = new() { { "partition_id", host.PartitionId } };
        KommanderMetrics.ElectionsStartedTotal.Add(1, electionTags);
        KommanderMetrics.ElectionDelayMs.Record(delayMs, electionTags);

        logger.LogWarnVotedToBecomeLeader(host.LocalEndpoint, host.PartitionId, coreState.NodeState, delayMs, coreState.CurrentTerm);

        // Self-quorum when no committed voter peer exists — not merely when no peer exists at
        // all. Quorum is a majority of the committed voter set, so a sole voter whose only peers
        // are transitional replicas (Learner/Removing) is its own majority; soliciting them
        // instead deadlocks the range, because their grants are (correctly) discarded by the
        // tally and no countable vote can ever arrive. This mirrors the commit path
        // (CompleteLeaderPropose drives single-voter commit when no voter peer is registered).
        // The heartbeat below fans out to ALL peers, so a transitional replica starts receiving
        // appends and its catch-up proceeds under the new leadership.
        if (CountVoterPeers() == 0)
        {
            tracker.ClearProgressKeepingCommitFrontiers();
            NoteLeaderEstablished();
            // published == false: barrier pending, self-quorum commit publishes shortly after
            // (see CompleteLeaderCommit), which also fires the LeaderChanged notification.
            bool published = await becomeLeaderAsync().ConfigureAwait(false);
            if (published)
                await host.InvokeLeaderChanged(host.PartitionId, host.LocalEndpoint).ConfigureAwait(false);
            await sendHeartbeat(true).ConfigureAwait(false);
            return;
        }

        await RequestVotesAsync(currentTime, coreState.CurrentTerm).ConfigureAwait(false);
    }

    /// <summary>
    /// The pre-election (Raft §9.6) that gates a real election. Before bumping the term and
    /// becoming a Candidate, a follower whose leader went silent first runs a side-effect-free
    /// probe: it asks peers whether they *would* vote for it at <c>CurrentTerm + 1</c> given its
    /// current log, WITHOUT changing its own term/state. Only a pre-vote quorum (tallied in
    /// <see cref="ReceivedVoteAsync"/>) promotes to <see cref="StartElectionAsync"/>. This is what
    /// stops a stale or partitioned node from repeatedly inflating its term and disrupting a healthy
    /// leader — the livelock this whole change targets.
    /// </summary>
    public async Task StartPreVoteAsync(HLCTimestamp currentTime)
    {
        long nowTicks = host.GetMonotonicTimestamp();

        // Ahead of the voter check: a learner replica cannot campaign, but its partition is just as
        // leaderless, and IRaft.GetPartitionLeaderStatus reports every hosted partition. Opening
        // the period has no other effect: the Warning logs below stay voter-only, and candidates
        // do not solicit learners (RequestVotesAsync), so the vote-path logs do not change either.
        TrackLeaderless(nowTicks);

        // Mirrors StartElectionAsync: roster role plus per-partition voter check — a node that
        // is not a Voter replica of this range must not campaign for it.
        if (host.LocalRole != ClusterMemberRole.Voter || !host.IsVoter(host.LocalEndpoint))
        {
            if (logger.IsEnabled(LogLevel.Debug))
                logger.LogDebugSuppressingPreVote(host.LocalEndpoint, host.PartitionId, coreState.NodeState, host.LocalRole, host.IsVoter(host.LocalEndpoint));
            return;
        }

        bool leaderlessWarn = LeaderlessForLong(nowTicks, out long leaderlessMs);

        // Storage quarantine (see StartElectionAsync): a pre-vote probes for a term this node must
        // not win, so it is not even asked for. The peers are still told that this node has no
        // leader: a quarantine lifts only when a leader replicates to this node, and a peer that
        // expects THIS node to lead would wait for it forever.
        if (coreState.StorageWithholdsCandidacy(wal, out string storageHold))
        {
            LogStorageQuarantineHold(storageHold, nowTicks);
            await SendLeaderlessNoticeAsync(currentTime, nowTicks).ConfigureAwait(false);
            return;
        }

        // Same "should I even try?" guards as a real election. These guards do NOT touch any Raft
        // consensus state (coreState.CurrentTerm / votes / expectedLeaders / coreState.NodeState) — that is the whole
        // point of pre-vote. The one local write below (coreState.LastHeartbeat) is a back-off bookkeeping
        // refresh on the "leader still fresh" path, mirroring StartElectionAsync, not a consensus
        // mutation: it just records that we observed the leader so we don't immediately re-trigger.
        if (InsideRecentVoteCooldown(nowTicks))
        {
            if (leaderlessWarn)
                logger.LogWarnLeaderlessCandidacyHeld(host.LocalEndpoint, host.PartitionId, coreState.NodeState, leaderlessMs, LeaderlessWarnTimeoutMultiple,
                    $"inside the recent-vote cooldown: granted a vote or stepped down {RaftMonotonic.Elapsed(coreState.LastVotationTicks, nowTicks).TotalMilliseconds:F0} ms ago and heard no leader since");
            return;
        }

        // Intentional back-off write inside: remembers we saw the leader. Not a consensus mutation.
        string expectedLeader = expectedLeaders.GetValueOrDefault(coreState.CurrentTerm, "");
        if (!string.IsNullOrEmpty(expectedLeader) && LeaderActivityIsFresh(expectedLeader, nowTicks))
        {
            if (leaderlessWarn)
                logger.LogWarnLeaderlessCandidacyHeld(host.LocalEndpoint, host.PartitionId, coreState.NodeState, leaderlessMs, LeaderlessWarnTimeoutMultiple,
                    $"the expected leader {expectedLeader} showed activity {RaftMonotonic.Elapsed(host.GetLastNodeActivityTicks(expectedLeader, host.PartitionId), nowTicks).TotalMilliseconds:F0} ms ago");
            return;
        }

        // Read before ShouldDeferCandidacy: these holds are the ones with no bound.
        bool unboundedHold = CandidacyHeldWithoutBound();

        // A gapped log with a fresher live voter known: yield the round (bounded) instead of
        // probing for a term this node would refuse at the promotion gates. Unlike the removed
        // global veto this is TTL- and liveness-gated and bounded, so it cannot suppress forever.
        if (ShouldDeferCandidacy(out string deferral))
        {
            if (leaderlessWarn)
                logger.LogWarnLeaderlessCandidacyHeld(host.LocalEndpoint, host.PartitionId, coreState.NodeState, leaderlessMs, LeaderlessWarnTimeoutMultiple, deferral);

            // A stalled disk, a withheld candidacy and a wrong clock have no bound, like the storage
            // quarantine above: the peers are told that this node has no leader. The gap deferral is bounded
            // and ends in an ordinary pre-vote, which carries the same statement.
            if (unboundedHold)
                await SendLeaderlessNoticeAsync(currentTime, nowTicks).ConfigureAwait(false);

            return;
        }

        // No global "am I outdated?" pre-election veto here (removed): a pre-vote is side-effect-free by
        // design, so a genuinely-behind node can safely probe — its peers deny the pre-vote via the
        // per-voter log check in VoteAsync and it never reaches quorum. The old veto instead consulted
        // the never-pruned startCommitIndexes max, which let a departed peer's stale tail suppress every
        // pre-vote forever.

        // No committed voter peer to probe: only voters can grant a countable pre-vote (the
        // tally discards everything else), so with none present — a single-node range, or a
        // sole voter whose only peers are transitional Learner/Removing replicas — the probe
        // can never reach quorum. Go straight to a real election, where the same voter-only
        // arithmetic makes this node its own majority.
        if (CountVoterPeers() == 0)
        {
            await StartElectionAsync(currentTime, ignoreRecentVoteCooldown: true).ConfigureAwait(false);
            return;
        }

        // Open a fresh pre-vote round for the hypothetical next term and seed our own pre-grant.
        electionPhase = RaftElectionPhase.PreVote;
        preVoteTerm = coreState.CurrentTerm + 1;
        preVotes.Clear();
        preVotes.Add(host.LocalEndpoint);

        if (leaderlessWarn)
            logger.LogWarnLeaderlessPreVoteRound(host.LocalEndpoint, host.PartitionId, coreState.NodeState, leaderlessMs, LeaderlessWarnTimeoutMultiple, preVoteTerm);
        else
            logger.LogInfoStartingPreVoteRound(host.LocalEndpoint, host.PartitionId, coreState.NodeState, preVoteTerm);

        await RequestVotesAsync(currentTime, preVoteTerm, preVote: true).ConfigureAwait(false);
    }

    /// <summary>
    /// Requests votes from the other known nodes in the cluster. Shared by both the real election
    /// (<paramref name="preVote"/> = false) and the side-effect-free pre-vote probe
    /// (<paramref name="preVote"/> = true, Raft §9.6). The only difference on the wire is the
    /// <see cref="RequestVotesRequest.PreVote"/> flag and the <paramref name="term"/> used (the
    /// real <see cref="RaftPartitionCoreState.CurrentTerm"/> for an election, the hypothetical <c>CurrentTerm + 1</c> for a probe).
    /// </summary>
    /// <param name="timestamp"></param>
    /// <param name="term">Term to advertise: <see cref="RaftPartitionCoreState.CurrentTerm"/> for a real election, the hypothetical next term for a pre-vote.</param>
    /// <param name="preVote">When true the outbound request is marked as a pre-vote probe.</param>
    /// <param name="noticeOnly">When true the probe is a leaderless notice that asks for no grant; see <see cref="SendLeaderlessNoticeAsync"/>.</param>
    /// <exception cref="RaftException"></exception>
    public async Task RequestVotesAsync(HLCTimestamp timestamp, long term, bool preVote = false, bool noticeOnly = false)
    {
        IReadOnlyList<RaftNode> nodes = host.Nodes;

        if (nodes.Count == 0)
        {
            logger.LogWarning("[{LocalEndpoint}/{PartitionId}/{State}] No other nodes availables to vote", host.LocalEndpoint, host.PartitionId, coreState.NodeState);
            return;
        }

        (long currentMaxLog, long currentLastLogTerm) = await GetFreshnessLogPositionAsync().ConfigureAwait(false);

        RequestVotesRequest request = new(host.PartitionId, term, currentMaxLog, currentLastLogTerm, timestamp, host.LocalEndpoint, preVote, noticeOnly);

        foreach (RaftNode node in nodes)
        {
            if (node.Endpoint == host.LocalEndpoint)
                throw new RaftException("Corrupted nodes");

            // Only committed voters can grant a countable (pre-)vote — the tally discards every
            // other grant — so transitional Learner/Removing replicas are not solicited at all.
            if (!host.IsVoter(node.Endpoint))
                continue;

            if (noticeOnly)
                logger.LogDebugSendingLeaderlessNotice(host.LocalEndpoint, host.PartitionId, coreState.NodeState, node.Endpoint, term - 1);
            else
                logger.LogInfoAskedForVotes(host.LocalEndpoint, host.PartitionId, coreState.NodeState, node.Endpoint, term);

            host.EnqueueResponse(node.Endpoint, new(RaftResponderRequestType.RequestVotes, node, request));
        }
    }

    /// <summary>
    /// Number of peers in <c>host.Nodes</c> that are committed voters of this range. Transitional
    /// replicas (Learner/Removing) are replication peers but never part of the quorum
    /// denominator. Plain loop — this runs on the election path, where a LINQ predicate would
    /// allocate a closure per call.
    /// </summary>
    internal int CountVoterPeers()
    {
        int count = 0;

        IReadOnlyList<RaftNode> nodes = host.Nodes;
        for (int i = 0; i < nodes.Count; i++)
        {
            if (host.IsVoter(nodes[i].Endpoint))
                count++;
        }

        return count;
    }

    /// <summary>
    /// When another node requests our vote, we verify that the term is valid and the commitIndex is
    /// higher than ours to ensure we don't elect outdated nodes as leaders.
    ///
    /// When <paramref name="preVote"/> is true this answers a side-effect-free pre-election probe
    /// (Raft §9.6): we evaluate the §3 grant predicate and, on grant, reply with a
    /// <see cref="VoteRequest"/> carrying <c>PreVote=true</c> — but we must NOT mutate any real
    /// state (<see cref="RaftPartitionCoreState.CurrentTerm"/>, <see cref="votes"/>, <see cref="expectedLeaders"/>,
    /// <see cref="lastVotation"/>, <see cref="lastHeartbeat"/>, <see cref="RaftPartitionCoreState.NodeState"/>). This is
    /// what lets a stale/partitioned node probe its electability without disrupting a healthy leader.
    /// </summary>
    /// <param name="node"></param>
    /// <param name="voteTerm"></param>
    /// <param name="remoteMaxLogId">The candidate's last log index.</param>
    /// <param name="remoteLastLogTerm">
    /// The candidate's last log term, compared lexicographically before <paramref name="remoteMaxLogId"/>
    /// (Raft §5.4.1). <c>0</c> from a peer predating this field or an empty candidate log; the freshness
    /// check falls back to index-only comparison when EITHER side lacks a usable term — the local side
    /// included (see <see cref="CandidateLogIsBehind"/>).
    /// </param>
    /// <param name="timestamp"></param>
    /// <param name="preVote">When true, evaluate as a pure pre-vote probe and never persist state.</param>
    /// <param name="noticeOnly">
    /// When true the probe is a leaderless notice (<see cref="RequestVotesRequest.NoticeOnly"/>): the
    /// sender states that it has no leader and asks for no grant. It is handled on the pre-vote
    /// path and never answered.
    /// </param>
    /// <remarks><paramref name="remoteLastLogTerm"/> has a default of <c>0</c> so callers
    /// that predate the §5.4.1 freshness key (and older tests) compile unchanged and fall back to
    /// index-only comparison; the transport dispatch path always supplies the real value.</remarks>
    public async Task VoteAsync(RaftNode node, long voteTerm, long remoteMaxLogId, HLCTimestamp timestamp, bool preVote = false, long remoteLastLogTerm = 0, bool noticeOnly = false)
    {
        // A notice is a statement, never a request for a real vote: it must not reach the path
        // that adopts a term.
        if (noticeOnly)
            preVote = true;

        // Every vote-path message advertises the sender's §5.4.1 position — record it even when
        // the request is denied below, so the deference/escalation evidence stays current. (A
        // denial otherwise teaches this node nothing, and the majority-hole wedge is exactly the
        // state where the fresher peer's probes keep being denied.)
        RecordPeerFreshness(node.Endpoint, remoteMaxLogId);

        if (preVote)
        {
            // Side-effect-free pre-vote (Raft §9.6). NOTHING below this branch's `return`
            // may mutate state: we only read term/log/leader-freshness and, on grant, reply.

            // Diagnostic only (no consensus state): while this node has itself been without a leader
            // for long, each denial below is also named at Warning — the denier's reason is the half
            // of a stalled election that the candidate's own log cannot show.
            long preVoteNowTicks = host.GetMonotonicTimestamp();
            bool denyWarn = LeaderlessForLong(preVoteNowTicks, out long denyLeaderlessMs);

            if (!host.IsVoter(node.Endpoint))
            {
                logger.LogDebugDenyingPreVoteNotVoter(host.LocalEndpoint, host.PartitionId, coreState.NodeState, node.Endpoint, voteTerm);
                if (denyWarn)
                    logger.LogWarnLeaderlessDenyingVote(host.LocalEndpoint, host.PartitionId, coreState.NodeState, denyLeaderlessMs, LeaderlessWarnTimeoutMultiple, "pre-vote", node.Endpoint, voteTerm, "endpoint is not a committed voter");
                return;
            }

            // The probe proves its sender leads no term below voteTerm. Recorded before every grant
            // decision below, so a voter that goes on to deny still learns that a leadership it
            // remembers is vacated.
            NoteSenderDoesNotLead(node.Endpoint, voteTerm);

            if (noticeOnly)
            {
                // A leaderless notice asks for nothing, so there is nothing to grant or deny. The
                // vacancy is recorded above. What is left is the leader's half: a committed voter
                // with no leader cannot see this leader, and a quiesced leader sends nothing that
                // would teach it. Waking re-arms the appends (the same wake a real pre-vote causes
                // below); for a quarantined sender they are also the only way its quarantine lifts.
                if (coreState.NodeState == RaftNodeState.Leader && coreState.Quiesced)
                    coreState.SetQuiesced(false);

                logger.LogDebugReceivedLeaderlessNotice(host.LocalEndpoint, host.PartitionId, coreState.NodeState, node.Endpoint, voteTerm - 1);
                return;
            }

            // Storage quarantine: a pre-vote grant is a promise to vote, and a log that lost
            // acknowledged entries (or a fail-stopped engine) must not vote — the candidate it helped
            // could lack an entry this node once counted toward a commit.
            if (coreState.StorageDeniesVote(wal, out string storageDeny))
            {
                LogStorageQuarantineDeny("pre-vote", node.Endpoint, voteTerm, storageDeny);
                return;
            }

            // A live leader never helps a challenger unseat it.
            if (coreState.NodeState == RaftNodeState.Leader)
            {
                logger.LogDebugDenyingPreVoteWeAreLeader(host.LocalEndpoint, host.PartitionId, coreState.NodeState, node.Endpoint, voteTerm);

                // A committed member probing for votes is direct evidence it cannot see this
                // leader. The common benign cause is a follower restart under quiescence: its
                // in-memory quiesce flag and leader knowledge died with the process, and a
                // quiesced leader sends no heartbeats to re-teach it — so the member loops
                // pre-vote rounds (denied here) while its partitions never assemble. Waking
                // re-arms heartbeats; the next interval re-establishes leadership for the
                // member and the partition re-quiesces once every peer has converged again.
                // (Quiescence bookkeeping is scheduling state, not Raft §3 vote state, so this
                // does not violate the pre-vote side-effect-free contract.)
                if (coreState.Quiesced)
                    coreState.SetQuiesced(false);

                return;
            }

            // Clock fence. A pre-vote merges no clock, but a grant is a promise to vote, and the vote
            // request that follows it would be refused for the same timestamp. A node with a fast clock
            // would then burn a term in every round. Denied here, it stays a pre-vote and disturbs
            // nobody. After the notice and the leader branch above on purpose: what this message proves
            // about its sender does not depend on its timestamp, and a quiesced leader must still wake.
            if (host.RefusesClockOf(node.Endpoint, timestamp, PeerClockFence.PreVote))
                return;

            // Deny if we ourselves would not start an election right now: a pre-vote grant must be
            // consistent with our own willingness to campaign, so this mirrors the Follower cases of
            // the CheckPartitionLeadershipAsync election trigger. Both decisions rely only on LOCAL
            // signals — the private `coreState.LastHeartbeat` field (refreshed on every accepted AppendLogs from
            // our leader) and the SWIM failure detector.
            //
            // It deliberately does NOT consult host.GetLastNodeActivity: that table is written only on
            // the leader side (CompleteAppendLogsAsync, when a leader receives a follower's ack). A
            // follower never populates the expected leader's entry, so the lookup was always Zero and
            // this freshness gate never fired — a follower with a perfectly fresh heartbeat still
            // granted a challenger's pre-vote, defeating pre-vote for the asymmetric-partition case it
            // exists to handle.
            // The candidate being the expected leader itself is proof the leadership is vacated:
            // a live leader never solicits votes, so this is a leader that restarted (or stepped
            // down) and lost its in-memory state. The freshness deny below must not apply — under
            // quiescence it consults SWIM, and the restarted process IS Alive as a node, so every
            // quiesced follower would deny the ex-leader its own vacated leadership forever while
            // their own election trigger stays calm for the same reason: a permanent leaderless
            // livelock with nobody heartbeating the restarted node. Fall through to the term/log
            // checks instead so the ex-leader can win a normal election (or lose it to a fresher
            // peer, which equally re-establishes a leader). NoteSenderDoesNotLead above has
            // already taken this follower out of quiescence for a probe above its term, so the
            // partition gets a leader even when the checks below deny the ex-leader.
            string preVoteExpectedLeader = expectedLeaders.GetValueOrDefault(coreState.CurrentTerm, "");
            if (!string.IsNullOrEmpty(preVoteExpectedLeader) && preVoteExpectedLeader != node.Endpoint)
            {
                if (coreState.Quiesced && host.Configuration.EnableQuiescence)
                {
                    // Quiesced: the leader suppresses heartbeats by design, so `coreState.LastHeartbeat` goes
                    // stale and is not a valid freshness signal. Defer to SWIM exactly as the quiesced
                    // Follower election case does — while the expected leader is Alive AND its
                    // leadership is not known to be over, don't help a challenger unseat it. A leader
                    // the committed replica set dropped, or one that stated it leads nothing, is
                    // vacated whatever SWIM says (ExpectedLeadershipVacated); denying here on liveness
                    // alone is what kept a trimmed leader's range, and a quarantined leader's, leaderless.
                    if (host.GetNodeLiveness(preVoteExpectedLeader) == MemberLivenessState.Alive
                        && !ExpectedLeadershipVacated(preVoteExpectedLeader))
                    {
                        logger.LogDebugDenyingPreVoteLeaderFresh(host.LocalEndpoint, host.PartitionId, coreState.NodeState, node.Endpoint, voteTerm, preVoteExpectedLeader);
                        if (denyWarn)
                            logger.LogWarnLeaderlessDenyingVote(host.LocalEndpoint, host.PartitionId, coreState.NodeState, denyLeaderlessMs, LeaderlessWarnTimeoutMultiple, "pre-vote", node.Endpoint, voteTerm, $"quiesced and the expected leader {preVoteExpectedLeader} is Alive per SWIM");
                        return;
                    }
                }
                else if (coreState.LastHeartbeatTicks != 0 && (RaftMonotonic.Elapsed(coreState.LastHeartbeatTicks, preVoteNowTicks) < coreState.ElectionTimeout))
                {
                    // Not quiesced: a recent heartbeat from our leader means it is still live to us.
                    // Measured as local elapsed time since we last heard from the leader (monotonic),
                    // NOT `incomingRequest.timestamp - coreState.LastHeartbeat` — that subtracted a remote HLC from a
                    // local one and inherited the challenger's clock skew, which could make a stale
                    // heartbeat look fresh (or vice-versa). "How long we've been without a heartbeat" is a
                    // purely local quantity.
                    logger.LogDebugDenyingPreVoteLeaderFresh(host.LocalEndpoint, host.PartitionId, coreState.NodeState, node.Endpoint, voteTerm, preVoteExpectedLeader);
                    if (denyWarn)
                        logger.LogWarnLeaderlessDenyingVote(host.LocalEndpoint, host.PartitionId, coreState.NodeState, denyLeaderlessMs, LeaderlessWarnTimeoutMultiple, "pre-vote", node.Endpoint, voteTerm, $"the expected leader {preVoteExpectedLeader} was heard {RaftMonotonic.Elapsed(coreState.LastHeartbeatTicks, preVoteNowTicks).TotalMilliseconds:F0} ms ago");
                    return;
                }
            }

            // The hypothetical term must not be stale.
            if (voteTerm < coreState.CurrentTerm)
            {
                logger.LogDebugDenyingPreVoteStaleTerm(host.LocalEndpoint, host.PartitionId, coreState.NodeState, node.Endpoint, voteTerm, coreState.CurrentTerm);
                if (denyWarn)
                    logger.LogWarnLeaderlessDenyingVote(host.LocalEndpoint, host.PartitionId, coreState.NodeState, denyLeaderlessMs, LeaderlessWarnTimeoutMultiple, "pre-vote", node.Endpoint, voteTerm, $"stale term, CurrentTerm={coreState.CurrentTerm}");
                return;
            }

            (long preVoteLocalMaxId, long preVoteLocalLastTerm) = await GetFreshnessLogPositionAsync().ConfigureAwait(false);

            // The candidate's log must be at least as up-to-date, compared lexicographically by
            // (lastLogTerm, lastLogIndex) per Raft §5.4.1 — NOT index alone, which would let a higher
            // index hide a stale last term. Note this denies only when the candidate is *strictly*
            // behind: a pre-vote probes electability, so an equal log is grantable.
            if (CandidateLogIsBehind(remoteLastLogTerm, remoteMaxLogId, preVoteLocalLastTerm, preVoteLocalMaxId))
            {
                logger.LogDebugDenyingPreVoteOutdatedLog(host.LocalEndpoint, host.PartitionId, coreState.NodeState, node.Endpoint, voteTerm, remoteMaxLogId, preVoteLocalMaxId);
                if (denyWarn)
                    logger.LogWarnLeaderlessDenyingVote(host.LocalEndpoint, host.PartitionId, coreState.NodeState, denyLeaderlessMs, LeaderlessWarnTimeoutMultiple, "pre-vote", node.Endpoint, voteTerm, $"outdated log: remote (term {remoteLastLogTerm}, index {remoteMaxLogId}) is behind local (term {preVoteLocalLastTerm}, index {preVoteLocalMaxId})");
                return;
            }

            logger.LogDebugGrantingPreVote(host.LocalEndpoint, host.PartitionId, coreState.NodeState, node.Endpoint, voteTerm);

            VoteRequest preGrant = new(host.PartitionId, voteTerm, preVoteLocalMaxId, preVoteLocalLastTerm, timestamp, host.LocalEndpoint, preVote: true);
            host.EnqueueResponse(node.Endpoint, new(RaftResponderRequestType.Vote, node, preGrant));
            return;
        }

        // Same diagnostic as the pre-vote branch: denials of a real vote while this node has long had
        // no leader are named at Warning.
        bool voteDenyWarn = LeaderlessForLong(host.GetMonotonicTimestamp(), out long voteDenyLeaderlessMs);

        if (!host.IsVoter(node.Endpoint))
        {
            if (logger.IsEnabled(LogLevel.Debug))
                logger.LogDebugDenyingVoteNotVoter(host.LocalEndpoint, host.PartitionId, coreState.NodeState, node.Endpoint, voteTerm);
            if (voteDenyWarn)
                logger.LogWarnLeaderlessDenyingVote(host.LocalEndpoint, host.PartitionId, coreState.NodeState, voteDenyLeaderlessMs, LeaderlessWarnTimeoutMultiple, "vote", node.Endpoint, voteTerm, "endpoint is not a committed voter");
            return;
        }

        // A candidate at voteTerm leads no term below it. Same record as on the pre-vote path, and
        // for the same reason placed ahead of every denial.
        NoteSenderDoesNotLead(node.Endpoint, voteTerm);

        if (votes.ContainsKey(voteTerm))
        {
            logger.LogInfoAlreadyVotedInTerm(host.LocalEndpoint, host.PartitionId, coreState.NodeState, node.Endpoint, voteTerm);
            if (voteDenyWarn)
                logger.LogWarnLeaderlessDenyingVote(host.LocalEndpoint, host.PartitionId, coreState.NodeState, voteDenyLeaderlessMs, LeaderlessWarnTimeoutMultiple, "vote", node.Endpoint, voteTerm, "this node already tallied votes for that term as a candidate");
            return;
        }

        if (coreState.NodeState != RaftNodeState.Follower && voteTerm == coreState.CurrentTerm)
        {
            logger.LogInfoCandidateOrLeaderSameTerm(host.LocalEndpoint, host.PartitionId, coreState.NodeState, node.Endpoint, voteTerm);
            if (voteDenyWarn)
                logger.LogWarnLeaderlessDenyingVote(host.LocalEndpoint, host.PartitionId, coreState.NodeState, voteDenyLeaderlessMs, LeaderlessWarnTimeoutMultiple, "vote", node.Endpoint, voteTerm, "this node is a candidate in the same term");
            return;
        }

        if (coreState.CurrentTerm > voteTerm)
        {
            logger.LogInfoVoteOnPreviousTerm(host.LocalEndpoint, host.PartitionId, coreState.NodeState, node.Endpoint, voteTerm);
            if (voteDenyWarn)
                logger.LogWarnLeaderlessDenyingVote(host.LocalEndpoint, host.PartitionId, coreState.NodeState, voteDenyLeaderlessMs, LeaderlessWarnTimeoutMultiple, "vote", node.Endpoint, voteTerm, $"stale term, CurrentTerm={coreState.CurrentTerm}");
            return;
        }

        // Clock fence, ahead of the term adoption: a refused message must change nothing (see
        // PeerClockFence), and a grant would merge the timestamp. A term that this node does not adopt
        // here cannot hurt. No vote was cast in it, and any later leader brings its own term.
        if (host.RefusesClockOf(node.Endpoint, timestamp, PeerClockFence.Vote))
            return;

        // Raft §5.1: a RequestVote carrying a term higher than ours makes us adopt that term
        // REGARDLESS of our current state. The adoption is what arms the `coreState.CurrentTerm > leaderTerm`
        // fence in AppendLogsCoreAsync against a deposed leader still replicating at its old term.
        // Gating adoption on `coreState.NodeState != Follower` (an earlier version) left a hole: a FOLLOWER
        // that granted a higher-term vote kept its in-memory term at the old value and went on ACKing
        // the deposed leader's appends — handing it a phantom quorum that kept committing acknowledged
        // writes the new leader then overwrote (observed as a Jepsen linearizability violation; the
        // grant path already persisted the new term to hard state, so a restart fenced correctly while
        // the live node did not). Only the leader/candidate step-down bookkeeping stays gated on state;
        // a follower keeps its (now old-term) leader knowledge until the new term's real leader
        // announces itself via AppendLogs. The vote target is left to the grant path below, which may
        // still deny on log-freshness — the term adoption happens either way.
        if (voteTerm > coreState.CurrentTerm)
        {
            bool stepDown = coreState.NodeState != RaftNodeState.Follower;

            if (stepDown)
            {
                logger.LogInfoSteppingDownOnHigherVoteTerm(
                    host.LocalEndpoint, host.PartitionId, coreState.NodeState, node.Endpoint, voteTerm, coreState.CurrentTerm);

                // Mirrors the step-down in the AppendLogs path, except no leader is adopted (a vote
                // request does not identify a leader).
                coreState.NodeState = RaftNodeState.Follower;
                host.Leader = "";
                tracker.ClearAll();
                coreState.ResetLocalCommittedIndexOnDemotion();
                failAllActiveProposalWaiters();
            }

            coreState.CurrentTerm = voteTerm;

            // An open pre-vote round targets `oldTerm + 1`, which the adopted term makes stale — and a
            // follower CAN have one open (pre-vote runs in Follower state), so this must not be gated
            // on the step-down. Without it a completing round could promote to a disruptive election
            // against the very candidate we may be about to vote for. Mirrors the reset in the
            // AppendLogs leader-adoption path.
            ResetPreVoteRound();

            if (stepDown)
                await host.InvokeLeaderChanged(host.PartitionId, "").ConfigureAwait(false);

            // The higher term is adopted here even if we go on to DENY this candidate below (on
            // log-freshness), so persist it now with no vote yet — otherwise a crash after step-down but
            // before any log write would regress the term on restart. A grant below overwrites votedFor.
            // A rejected write is tolerated: the term stays adopted in memory, and a crash may regress it,
            // which is safe because no vote was recorded in it (a grant below persists on its own).
            if (!await PersistHardStateNonBlockingAsync(coreState.CurrentTerm, null).ConfigureAwait(false))
            {
                logger.LogWarnHardStateNotPersisted(
                    host.LocalEndpoint, host.PartitionId, coreState.NodeState, coreState.CurrentTerm, null,
                    "higher-term adoption on a vote request", "The term is adopted in memory only.");
            }
        }

        // Storage quarantine, AFTER the term adoption above: the higher term must still be adopted
        // (it is what fences a deposed leader's appends), but this node's vote is withheld while its
        // log is shorter than what it acknowledged, or its engine fail-stopped — Raft §5.4.1 assumes
        // a voter's log is what it claims, and a voter that lost committed entries can elect a
        // candidate without them. The candidate asks another voter; the quarantine lifts once the
        // leader has replicated past the watermark.
        if (coreState.StorageDeniesVote(wal, out string storageVoteDeny))
        {
            LogStorageQuarantineDeny("vote", node.Endpoint, voteTerm, storageVoteDeny);
            return;
        }

        string expectedLeader = expectedLeaders.GetValueOrDefault(voteTerm, "");
        
        if (!string.IsNullOrEmpty(expectedLeader) && expectedLeader != node.Endpoint)
        {
            logger.LogInfoAlreadyVotedForOther(host.LocalEndpoint, host.PartitionId, coreState.NodeState, node.Endpoint, expectedLeader);
            if (voteDenyWarn)
                logger.LogWarnLeaderlessDenyingVote(host.LocalEndpoint, host.PartitionId, coreState.NodeState, voteDenyLeaderlessMs, LeaderlessWarnTimeoutMultiple, "vote", node.Endpoint, voteTerm, $"already voted for {expectedLeader} in this term");
            return;
        }
        
        (long localMaxId, long localLastLogTerm) = await GetFreshnessLogPositionAsync().ConfigureAwait(false);

        if (CandidateLogIsBehind(remoteLastLogTerm, remoteMaxLogId, localLastLogTerm, localMaxId))
        {
            // Reject a real vote for a candidate whose log is behind ours, compared lexicographically
            // by (lastLogTerm, lastLogIndex) per Raft §5.4.1 — a higher index no longer overrides a
            // stale last term. We do NOT bump our own term here: with PreVote (§9.6) in place a stale
            // candidate can no longer reach this real-vote path with an inflated term, so the old
            // `coreState.CurrentTerm++` heuristic that forced us to be elected is no longer needed and only
            // risked spurious term churn.
            logger.LogInfoVoteOutdatedLog(host.LocalEndpoint, host.PartitionId, coreState.NodeState, node.Endpoint, remoteMaxLogId, localMaxId);
            if (voteDenyWarn)
                logger.LogWarnLeaderlessDenyingVote(host.LocalEndpoint, host.PartitionId, coreState.NodeState, voteDenyLeaderlessMs, LeaderlessWarnTimeoutMultiple, "vote", node.Endpoint, voteTerm, $"outdated log: remote (term {remoteLastLogTerm}, index {remoteMaxLogId}) is behind local (term {localLastLogTerm}, index {localMaxId})");
            return;
        }
        
        // Durably record who we voted for in this term BEFORE replying, so a crash right after the
        // reply cannot let us grant a different candidate in the same term after restart (the double-vote
        // that would let two leaders be elected for one term). The term persisted is voteTerm — the term we
        // are voting in, which is >= coreState.CurrentTerm here. Persisted before any in-memory grant
        // bookkeeping so a rejected write leaves nothing to undo: the vote is simply withheld, because a
        // vote the node cannot remember across a crash is exactly the double-vote hazard above. The
        // candidate asks again on its next round, and the grant succeeds once the WAL accepts writes.
        //
        // The write is queued on the WAL scheduler rather than awaited on this thread wherever the
        // facade allows it: on a stalled disk the synchronous write held the partition executor for the
        // length of the stall, so a node that had just stepped down for that stall could neither vote
        // for its successor nor process the successor's appends and learn it (CamusDB run sd4:
        // `RequestVote took 10807ms`). The vote is RESERVED in memory now — expectedLeaders — so no
        // other candidate can be granted this term while the write is pending, and the reply leaves
        // only from the write's completion. A crash before completion forgets the reservation, which
        // is safe: no reply was sent, so no vote was cast.
        //
        // The election timer is reset HERE, at the reservation, not when the reply leaves. Raft resets
        // it on granting a vote; a node whose timer keeps running through the write's fsync starts a
        // pre-vote for the next term on its very next tick (at cluster start the timer is already
        // expired, so that tick is at most one CheckLeaderInterval away), the candidates it is asked
        // grant it (they have heard no leader either), and it deposes the candidate it just backed
        // within a millisecond of that candidate's promotion — RecoveryReSupplyClusterTests under a
        // loaded GA runner, where the vote's fsync spans several ticks. See RecordVoteCast.
        expectedLeaders[voteTerm] = node.Endpoint;
        RecordVoteCast(node, voteTerm, timestamp);

        if (proposals is not null && TryQueueVoteGrant(node, voteTerm, timestamp, localMaxId, localLastLogTerm))
            return;

        if (!await wal.PersistHardStateAsync(voteTerm, node.Endpoint).ConfigureAwait(false))
        {
            expectedLeaders.Remove(voteTerm);
            logger.LogWarnHardStateNotPersisted(
                host.LocalEndpoint, host.PartitionId, coreState.NodeState, voteTerm, node.Endpoint,
                "vote grant", "Vote withheld; the candidate may ask again.");
            return;
        }

        SendVoteGrant(node, voteTerm, timestamp, localMaxId, localLastLogTerm);
    }

    /// <summary>
    /// Queues the vote's hard-state write and arranges for <see cref="SendVoteGrant"/> to run from its
    /// completion. False when the facade cannot queue (test stubs) or the WAL queue is full, in which
    /// case the caller persists synchronously as before.
    /// </summary>
    private bool TryQueueVoteGrant(RaftNode node, long voteTerm, HLCTimestamp timestamp, long localMaxId, long localLastLogTerm)
    {
        WALWriteOperation? operation;
        try
        {
            operation = wal.TryEnqueueHardState(voteTerm, node.Endpoint);
        }
        catch (WAL.IO.BackpressureExceededException)
        {
            return false;
        }

        if (operation is null)
            return false;

        RaftPendingWalOperation pending = proposals!.RentPending();
        pending.OnHardStatePersisted = persisted =>
        {
            // The completion is term-fenced upstream, so a vote whose term the cluster has already left
            // never reaches here; a rejected write withholds the vote and releases the reservation so the
            // candidate's next round can be granted once the engine answers.
            if (persisted && coreState.CurrentTerm == voteTerm && expectedLeaders.GetValueOrDefault(voteTerm, "") == node.Endpoint)
                SendVoteGrant(node, voteTerm, timestamp, localMaxId, localLastLogTerm);
            else if (!persisted && expectedLeaders.GetValueOrDefault(voteTerm, "") == node.Endpoint)
                expectedLeaders.Remove(voteTerm);

            return Task.CompletedTask;
        };
        proposals.TrackPending(operation.OperationId, pending);

        return true;
    }

    /// <summary>
    /// The local bookkeeping of casting a vote, run at the moment the vote is reserved for
    /// <paramref name="node"/> — before its hard-state write is queued, not when the durable reply
    /// leaves (<see cref="SendVoteGrant"/>).
    /// <para><b>Why at the reservation.</b> Raft resets a follower's election timer when it grants a
    /// vote. The grant is answered only once the vote is durable, and on a loaded disk that fsync spans
    /// several timer ticks. With the reset deferred to the reply, the voter's timer kept running through
    /// the write: at cluster start it is already expired, so the next tick opened a pre-vote for the
    /// following term, the candidates it asked granted it (a candidate has heard no leader either), and
    /// the voter deposed the candidate it had just backed within a millisecond of that candidate's
    /// promotion — a term of churn per grant while the churn lasts. Once reserved, the vote WILL be
    /// sent unless the storage engine rejects the write, and a withheld vote costs this node at most one
    /// election timeout of delay before it may campaign, which is the safe direction.</para>
    /// <para><b>The cooldown</b> (<see cref="RaftPartitionCoreState.LastVotationTicks"/>, 2 × the election
    /// timeout) is re-armed only when the PREVIOUS vote produced a leader. <see cref="RaftPartitionCoreState.LastHeartbeatTicks"/>
    /// is refreshed by every accepted leader append and by every leadership transition of this node; if it
    /// still reads the tick of our last vote, nobody has led since we cast it, and the candidate we backed
    /// then is asking again in a higher term because it failed to win (or to promote). Re-arming
    /// 2 × ElectionTimeout on each such grant made the voter's silence track the candidate's failures
    /// exactly: it re-campaigned inside our cooldown every time, and this node — possibly the only other
    /// live voter — never ran its own pre-vote (CamusDB fault soak fs11). Keeping the cooldown anchored at
    /// the first fruitless vote lets our own election timer fire; the pre-vote is side-effect-free, so a
    /// fresher candidate simply denies it and loses nothing, while an equally fresh one gives the partition
    /// a second way out. Election safety is untouched: what we grant, and to whom, does not change.
    /// The cooldown is also released early by leader contact — see <see cref="InsideRecentVoteCooldown"/>.</para>
    /// <para><b>The election timeout is re-drawn on every grant.</b> Raft re-randomises the timeout on
    /// every timer reset; a grant is the reset that starts a new term, so it is the natural point. A
    /// per-node draw taken once at construction (and only on a failed candidacy after that) made the
    /// order in which nodes campaign a fixed property of the cluster: the node with the shortest draw
    /// won every race, and a follower that lost once lost forever. A fresh draw per term makes each
    /// race independent, so no node can be starved by a fixed ordering whatever the configured band.</para>
    /// </summary>
    private void RecordVoteCast(RaftNode node, long voteTerm, HLCTimestamp timestamp)
    {
        coreState.LastHeartbeat = host.HybridLogicalClock.ReceiveEvent(host.LocalNodeId, timestamp);
        coreState.LastVotation = coreState.LastHeartbeat;

        RandomizeElectionTimeout();

        // Both duration shadows are local elapsed intervals → monotonic.
        long grantTicks = host.GetMonotonicTimestamp();
        bool previousGrantProducedNoLeader = lastGrantTicks != 0 && coreState.LastHeartbeatTicks <= lastGrantTicks;

        coreState.LastHeartbeatTicks = grantTicks;

        if (previousGrantProducedNoLeader)
        {
            fruitlessGrantStreak++;
            if (logger.IsEnabled(LogLevel.Information))
                logger.LogInfoRepeatGrantKeepsCooldownAnchor(
                    host.LocalEndpoint, host.PartitionId, coreState.NodeState, node.Endpoint, voteTerm, fruitlessGrantStreak,
                    RaftMonotonic.Elapsed(coreState.LastVotationTicks, grantTicks).TotalMilliseconds);
        }
        else
        {
            fruitlessGrantStreak = 0;
            coreState.LastVotationTicks = grantTicks;
        }

        lastGrantTicks = grantTicks;
    }

    /// <summary>
    /// The grant reply, sent only once the vote is durable. The timer and cooldown bookkeeping already
    /// ran at the reservation (<see cref="RecordVoteCast"/>); this re-asserts the reservation and replies.
    /// </summary>
    private void SendVoteGrant(RaftNode node, long voteTerm, HLCTimestamp timestamp, long localMaxId, long localLastLogTerm)
    {
        expectedLeaders[voteTerm] = node.Endpoint;

        logger.LogInfoSendingVote(host.LocalEndpoint, host.PartitionId, coreState.NodeState, node.Endpoint, voteTerm);

        VoteRequest request = new(host.PartitionId, voteTerm, localMaxId, localLastLogTerm, timestamp, host.LocalEndpoint);

        host.EnqueueResponse(node.Endpoint, new(RaftResponderRequestType.Vote, node, request));
    }

    /// <summary>
    /// Persists <c>(currentTerm, votedFor)</c> without holding the executor on the storage engine: queued
    /// on the WAL scheduler when the facade supports it (the completion logs a rejection), awaited inline
    /// otherwise (test stubs). False only when the write could not even be queued (WAL queue full), which
    /// callers treat like a rejected synchronous write.
    /// </summary>
    internal async ValueTask<bool> PersistHardStateNonBlockingAsync(long term, string? votedFor)
    {
        try
        {
            if (wal.TryEnqueueHardState(term, votedFor) is not null)
                return true;
        }
        catch (WAL.IO.BackpressureExceededException)
        {
            return false;
        }

        return await wal.PersistHardStateAsync(term, votedFor).ConfigureAwait(false);
    }

    /// <summary>
    /// Processes a vote received in the Raft consensus protocol.
    ///
    /// When <paramref name="preVote"/> is true this tallies a side-effect-free pre-grant (Raft §9.6)
    /// against the currently-open pre-vote round. A node running a pre-vote round is still a Follower,
    /// so this branch sits before the normal "didn't ask for it" Follower early-return. Reaching a
    /// pre-vote quorum promotes to a real election exactly once; no real vote/commit bookkeeping is
    /// touched on the pre-vote path.
    /// </summary>
    /// <param name="endpoint">The identifier of the remote node sending the vote.</param>
    /// <param name="voteTerm">The term associated with the received vote.</param>
    /// <param name="remoteMaxLogId">The granter's last log index (its §5.4.1 position).</param>
    /// <param name="preVote">When true, tally as a pre-vote grant for the open pre-vote round.</param>
    /// <param name="remoteLastLogTerm">
    /// Term of the granter's last log entry, paired with <paramref name="remoteMaxLogId"/>. <c>0</c>
    /// from a peer predating the field, in which case the fresher-granter fence below falls back to
    /// the index-only comparison.
    /// </param>
    /// <returns>A task that represents the asynchronous operation.</returns>
    public async Task ReceivedVoteAsync(string endpoint, long voteTerm, long remoteMaxLogId, bool preVote = false, long remoteLastLogTerm = 0)
    {
        // Symmetric guard: discard grants from any endpoint that is not a committed voter.
        // Normal operation is safe without this (candidates only solicit host.Nodes, which is
        // voters-only), but an unsolicited or stale grant from a non-roster node should not
        // be tallied toward quorum.
        if (!host.IsVoter(endpoint))
        {
            logger.LogDebugIgnoringVoteGrantNotVoter(host.LocalEndpoint, host.PartitionId, coreState.NodeState, preVote ? "pre-" : "", endpoint, voteTerm);
            return;
        }

        // A grant advertises the granter's §5.4.1 position — record it BEFORE any of the guards
        // below can discard the message (in particular the fresher-granter guard: a voter whose
        // position exceeds ours is exactly the evidence the deference/escalation logic needs).
        RecordPeerFreshness(endpoint, remoteMaxLogId);

        if (preVote)
        {
            // Tally a pre-grant. Placed before the Follower early-return because a node running a
            // pre-vote round is still a Follower. Touches only pre-vote state until quorum promotes.
            if (electionPhase != RaftElectionPhase.PreVote || voteTerm != preVoteTerm)
            {
                logger.LogDebugIgnoringPreVoteGrantNoRound(host.LocalEndpoint, host.PartitionId, coreState.NodeState, endpoint, voteTerm, electionPhase, preVoteTerm);
                return;
            }

            preVotes.Add(endpoint);
            // Quorum is computed over voters only; learners in host.Nodes must not inflate the
            // denominator. No artificial floor: a sole committed voter's majority is 1, and
            // flooring at 2 made a 1-voter range with a transitional peer unelectable.
            int preVoterTotal = CountVoterPeers() + 1; // +1 for self
            int preVoteQuorum = (preVoterTotal / 2) + 1;

            logger.LogInfoReceivedPreVote(host.LocalEndpoint, host.PartitionId, coreState.NodeState, endpoint, voteTerm, preVotes.Count, preVoteQuorum, preVoterTotal);

            if (preVotes.Count < preVoteQuorum)
                return;

            // Pre-vote quorum reached: promote to a real election (which bumps the term and casts
            // the self-vote). StartElectionAsync resets the round itself once it commits to candidacy,
            // but it can also bail out early (e.g. a role/suppression guard) *before* that reset, so
            // we reset again here unconditionally to guarantee the round can't be tallied twice.
            HLCTimestamp currentTime = host.HybridLogicalClock.TrySendOrLocalEvent(host.LocalNodeId);
            await StartElectionAsync(currentTime, ignoreRecentVoteCooldown: true).ConfigureAwait(false);
            ResetPreVoteRound();
            return;
        }

        if (coreState.NodeState == RaftNodeState.Follower)
        {
            logger.LogInfoReceivedUnsolicitedVote(host.LocalEndpoint, host.PartitionId, coreState.NodeState, endpoint, voteTerm);
            return;
        }

        if (voteTerm < coreState.CurrentTerm)
        {
            logger.LogWarning("[{LocalEndpoint}/{PartitionId}/{State}] Received vote from {Endpoint} on previous term Term={Term}. Ignoring...", host.LocalEndpoint, host.PartitionId, coreState.NodeState, endpoint, voteTerm);
            return;
        }
        
        if (coreState.NodeState == RaftNodeState.Leader)
        {
            // lastCommitIndexes is deliberately not written here — see the note at the quorum
            // seeding below. A vote reports a log id, not a committed frontier.
            tracker.SetStartCommitIndex(endpoint, remoteMaxLogId);

            logger.LogInfoReceivedVoteAlreadyLeader(host.LocalEndpoint, host.PartitionId, coreState.NodeState, endpoint, voteTerm);
            return;
        }
        
        // Fresher-granter fence. The voter already applied Raft §5.4.1 — it grants only when our
        // advertised (lastLogTerm, lastLogIndex) is at least as up to date as its own — so a grant is
        // the voter's word that we are electable from its point of view. This re-check exists as
        // defense in depth for the one thing the voter cannot see: our own log may have changed
        // between the request and the reply. It MUST therefore apply the SAME lexicographic rule the
        // voter used, with the roles mirrored (we are the candidate, the granter is the voter).
        //
        // It used to compare indexes alone. That rejected grants the voter had correctly given: a
        // voter whose log ends in an OLDER term with a LONGER uncommitted tail (a deposed leader's
        // unreplicated proposals) is behind a candidate holding one entry of the newer term, grants
        // by §5.4.1 — and the candidate threw the grant away because the voter's index was higher.
        // Each discarded round re-armed the voter's grant cooldown, so the voter never campaigned
        // either, and with the third node paused the partition stayed leaderless for the whole
        // pause (CamusDB fault soak fs11, Kommander 1.8.2: eight terms, 30 s at 0 ops/s).
        //
        // Both sides read the contiguous-presence position, never the raw max id (see
        // GetFreshnessLogPositionAsync), so a hole in our own log is already excluded from what we
        // advertise and from what we compare here; the promotion gates refuse a gapped leader on top.
        (long maxLogResponse, long localLastLogTerm) = await GetFreshnessLogPositionAsync().ConfigureAwait(false);

        if (CandidateLogIsBehind(localLastLogTerm, maxLogResponse, remoteLastLogTerm, remoteMaxLogId))
        {
            logger.LogWarnVoteGrantFromFresherLog(
                host.LocalEndpoint,
                host.PartitionId,
                coreState.NodeState,
                endpoint,
                voteTerm,
                remoteLastLogTerm,
                remoteMaxLogId,
                localLastLogTerm,
                maxLogResponse);
            return;
        }

        int numberVotes = IncreaseVotes(endpoint, voteTerm);
        // Quorum is computed over voters only; learners in host.Nodes must not inflate the
        // denominator. No artificial floor: a sole committed voter's majority is 1, and
        // flooring at 2 made a 1-voter range with a transitional peer unelectable.
        int voterTotal = CountVoterPeers() + 1; // +1 for self
        int quorum = (voterTotal / 2) + 1;

        // lastCommitIndexes is NOT seeded from the vote. It means "the committed frontier this
        // follower last reported about itself", and a vote carries the voter's highest *log id* —
        // which sits at or above that frontier, because a log holds entries not yet applied.
        //
        // Recording the higher number here would poison the map with a value the peer never
        // reported. CompleteAppendLogsAsync now records Success self-reports last-writer-wins, so
        // the peer's first ack would overwrite a vote seed anyway — but a log id is simply not a
        // frontier report, and writing one here would make the leader believe, for the window
        // until that first ack, that the peer is current when it may be arbitrarily far behind
        // (SendHeartbeat computes followerGap from this map, so a seeded over-estimate suppresses
        // exactly the backfill that would repair the peer).
        //
        // Leaving the key absent is the conservative choice and self-heals in one round: the
        // backfill decision treats an unknown peer as having no gap, the peer's first ack records
        // where it actually is, and the next heartbeat catches it up from there. Seeding 0 would
        // *not* be conservative — nextIndex is optimistic (leaderMaxLog + 1) and therefore above
        // coreState.LocalCommittedIndex, so TrySendBackfillBatchAsync falls back to followerMaxLog + 1 and a
        // zero seed would re-ship every follower's log from index 1 on every election.
        //
        // startCommitIndexes keeps the vote's value: it records where a peer's log started this
        // term, which is what a log id is.
        tracker.SetStartCommitIndex(endpoint, remoteMaxLogId);

        logger.LogInfoReceivedVote(host.LocalEndpoint, host.PartitionId, coreState.NodeState, endpoint, voteTerm, numberVotes, quorum, voterTotal, remoteMaxLogId, maxLogResponse);

        if (numberVotes < quorum)
            return;

        // A quorum built from stale dispatches must not promote: under executor backlog the vote
        // that completes quorum can be processed many seconds after the election started (a
        // 10,001 ms ReceiveVote dispatch was observed in the Jepsen nightlies), and by then the
        // cluster has moved — the promotion drain targets a frontier the stale round never saw,
        // spins for its whole bound inside the dispatch, and is recorded as a drain failure when
        // the log is actually fine. Abandon the round instead: hand the term back cheaply and let
        // the election timer start a fresh one. This is a staleness check, not a log-integrity
        // check, so it deliberately does not touch the promotion-gate refusal counters.
        if (coreState.VotingStartedTicks != 0
            && RaftMonotonic.Elapsed(coreState.VotingStartedTicks, host.GetMonotonicTimestamp()) > coreState.ElectionTimeout * 2)
        {
            logger.LogWarning("[{LocalEndpoint}/{PartitionId}/{State}] Quorum for Term={Term} completed {ElapsedMs}ms after the election started — abandoning the stale promotion; the election timer will start a fresh round.",
                host.LocalEndpoint, host.PartitionId, coreState.NodeState, voteTerm,
                RaftMonotonic.Elapsed(coreState.VotingStartedTicks, host.GetMonotonicTimestamp()).TotalMilliseconds);

            coreState.NodeState = RaftNodeState.Follower;
            coreState.LocalCommittedIndex = -1;
            return;
        }

        // Here quorum was achieved and we can mark ourselves as leader in the partition.
        // Seed per-follower replication progress. nextIndex is optimistic (leaderMaxLog + 1);
        // it will be corrected by LogMismatch replies if any peer is behind.
        tracker.ClearProgressKeepingCommitFrontiers();
        foreach (RaftNode peer in host.Nodes)
        {
            tracker.SeedOptimisticProgress(peer.Endpoint, maxLogResponse);
        }

        NoteLeaderEstablished();
        bool leadershipPublished = await becomeLeaderAsync().ConfigureAwait(false);

        double electionElapsedMs = RaftMonotonic.Elapsed(coreState.VotingStartedTicks, host.GetMonotonicTimestamp()).TotalMilliseconds;
        logger.LogInfoReceivedVoteProclaimedLeader(host.LocalEndpoint, host.PartitionId, coreState.NodeState, endpoint, electionElapsedMs, voteTerm, numberVotes, quorum, host.Nodes.Count + 1, remoteMaxLogId, maxLogResponse);

        // With a promotion barrier pending, leadership is published (and LeaderChanged fired) by
        // CompleteLeaderCommit once the barrier no-op commits; the heartbeat below still goes out
        // immediately so followers adopt this term and rival elections stay suppressed.
        if (leadershipPublished)
            await host.InvokeLeaderChanged(host.PartitionId, host.LocalEndpoint);

        await sendHeartbeat(true).ConfigureAwait(false);
    }

    /// <summary>
    /// Increases the number of votes for a given term.
    /// </summary>
    /// <param name="endpoint"></param>
    /// <param name="term"></param>
    /// <returns></returns>
    public int IncreaseVotes(string endpoint, long term)
    {
        if (votes.TryGetValue(term, out HashSet<string>? votesPerEndpoint))
            votesPerEndpoint.Add(endpoint);
        else
            votes[term] = [endpoint];

        return votes[term].Count;
    }

    private readonly Dictionary<long, HashSet<string>> votes = [];

    /// <summary>
    /// Endpoints (including self) that pre-granted for <see cref="preVoteTerm"/>.
    /// Pre-vote-only and side-effect-free; separate from the real-election <see cref="votes"/> tally.
    /// </summary>
    private readonly HashSet<string> preVotes = [];

    /// <summary>
    /// Gates whether an incoming <c>Vote(PreVote=true)</c> reply is tallied as a pre-grant.
    /// Pre-vote-only bookkeeping: it is never persisted and answering a pre-vote never mutates it.
    /// </summary>
    private RaftElectionPhase electionPhase = RaftElectionPhase.None;

    /// <summary>
    /// The hypothetical <c>CurrentTerm + 1</c> the currently-open pre-vote round is for.
    /// <c>-1</c> when no round is open. Pre-vote-only and side-effect-free: the real
    /// <see cref="RaftPartitionCoreState.CurrentTerm"/> is only bumped once a pre-vote quorum promotes to a real election.
    /// </summary>
    private long preVoteTerm = -1;

    private readonly Dictionary<long, string> expectedLeaders = [];

    /// <summary>
    /// Monotonic tick of the last real vote this node cast (0 = none). Compared against
    /// <see cref="RaftPartitionCoreState.LastHeartbeatTicks"/> at the next vote to tell whether any
    /// leader was heard in between — see <see cref="RecordVoteCast"/>.
    /// </summary>
    private long lastGrantTicks;

    /// <summary>Consecutive grants cast with no leader heard between them; diagnostic only.</summary>
    private int fruitlessGrantStreak;

    /// <summary>
    /// Last §5.4.1 log position each peer advertised on the vote paths (its RequestVotes probes
    /// and its grants), with the monotonic tick it was observed at. This is the evidence base for
    /// <see cref="KnowsFresherAliveVoter"/>: a node whose own log has a hole must not campaign —
    /// or escalate a promotion refusal into a tail truncation — while a live voter is known to
    /// hold a fresher contiguous log, because that voter can win the term (and then backfill the
    /// hole) with nothing lost. Kept separate from the replication tracker's
    /// <c>startCommitIndexes</c>, whose entries carry different semantics and drive backfill
    /// decisions. Entries are never trusted beyond <see cref="PeerFreshnessTtl"/> and never
    /// without a live SWIM state, so a departed peer's stale advertisement cannot suppress
    /// elections forever (the failure mode of the removed pre-election veto).
    /// </summary>
    private readonly Dictionary<string, (long Position, long ObservedTicks)> peerFreshness = [];

    private static readonly TimeSpan PeerFreshnessTtl = TimeSpan.FromSeconds(30);

    /// <summary>
    /// Consecutive election-timer rounds this node has yielded because its own log has a hole and
    /// a fresher live voter is known (see <see cref="StartPreVoteAsync"/>). Bounded by
    /// <see cref="MaxCandidacyDeferrals"/> so a fresher peer that never campaigns cannot suppress
    /// this node's candidacy forever; reset whenever the deference condition stops holding.
    /// </summary>
    private int candidacyDeferrals;

    private const int MaxCandidacyDeferrals = 10;

    // Whether the current withheld-candidacy episode has been logged (one line per episode).
    private bool candidacyWithheldLogged;

    /// <summary>Set once the clock hold was logged for the current episode; cleared when it ends.</summary>
    private bool clockHoldLogged;

    /// <summary>
    /// True when this node's wall clock keeps it from leading this range. A range with no other voter is
    /// exempt: no other node can lead it, and there is no peer whose clock its messages could move.
    /// </summary>
    internal bool ClockHoldsCandidacy() => host.IsClockOutOfLine && CountVoterPeers() > 0;

    /// <summary>
    /// The reasons to yield every round for as long as they last: a stalled disk, a candidacy the
    /// application withheld, a wall clock that is out of line. Each is a local fact that ends on its own
    /// or by operator action. The peers get a leaderless notice while one holds.
    /// </summary>
    private bool CandidacyHeldWithoutBound() =>
        IsLocalWalStalled() || coreState.CandidacyWithheld || ClockHoldsCandidacy();

    private readonly Random random;
}
