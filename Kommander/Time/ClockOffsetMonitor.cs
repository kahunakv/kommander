using Kommander.Data;
using Kommander.Diagnostics;
using Kommander.Logging;
using Kommander.System;
using Microsoft.Extensions.Logging;

namespace Kommander.Time;

/// <summary>
/// Watches the clocks of the cluster from one node: the offset of each peer's wall clock, the lead of
/// the local hybrid logical clock (HLC) over the local wall clock, and the messages that this node
/// refused because of <see cref="RaftConfiguration.MaxClockOffset"/>. One instance for each
/// <see cref="RaftManager"/>.
///
/// <para><b>Why the peers' wall clocks and not their HLC.</b> One fast wall clock moves the HLC of every
/// node, because each Raft message merges the clock of its sender. After that all HLC values agree and
/// none of them names the node that caused it. Only the wall clocks still differ. The SWIM ping carries
/// the wall clock because it is a request with a direct answer: this node knows the round trip, and half
/// of it bounds the error of the measurement.</para>
///
/// <para><b>Who is wrong.</b> One measurement compares two clocks and cannot tell which one is wrong. A
/// node with a slow clock sees every peer ahead. So the verdict that takes a node out of leadership
/// (<see cref="OutOfLine"/>) needs a majority of the voters, all peers, on the same side of this node.
/// Then this node is the one that is out of line, not they. The node with the median clock can never see
/// a majority on one side, so at least one voter always stays able to lead. In a cluster of fewer than
/// three voters no majority exists without this node, and the monitor only reports.</para>
///
/// <para><b>When the verdict ends.</b> The count that opened it is taken again at half of the limit, so a
/// clock that stays near the limit does not open and close it in turns. It also ends when the evidence
/// is gone: a measurement older than <see cref="FreshnessWindow"/> does not count, so with enough peers
/// down this node returns to normal. That is deliberate. A node that cannot show a majority view takes
/// no action, and a cluster that lost some nodes can need this one to lead.</para>
///
/// <para><b>When the limit is suspended.</b> The log of this node can already hold timestamps from the
/// future, from a time when no limit was on. The restore merges them without a limit, so the damage is
/// done before the first peer message arrives, and a refusal protects nothing. It does harm: every node
/// of such a cluster restores a high clock, the values are not equal, the nodes refuse each other and the
/// cluster has no leader. So a restore that puts the clock further ahead than a healthy node can be
/// (<see cref="NoteRestoredClock"/>) suspends the limit on this node, until its clock is within the limit
/// again. <b>Only the local log can start a suspension, never a peer</b>: a peer that could start it would
/// turn off the check that stops it.</para>
///
/// <para><b>Concurrency.</b> The ping loop writes, the message handlers of every partition report
/// refusals, and gauges, partitions and the host application read. One lock guards the tables; it is
/// taken on the ping cadence and for each refused message, never for an accepted one.
/// <see cref="OutOfLine"/> is a volatile read, because each partition reads it on its tick. The
/// callback runs outside the lock.</para>
/// </summary>
internal sealed class ClockOffsetMonitor
{
    /// <summary>
    /// The number of ping intervals, for each peer, that a measurement stays usable. A ping picks one
    /// random peer, so with N peers a given one is probed every N rounds on average; ten times that
    /// leaves about 1 chance in 20,000 that a peer that answers is not measured again in the window.
    /// </summary>
    private const int FreshnessRounds = 10;

    /// <summary>
    /// How long no refusal must arrive before the refusal episode of a peer counts as closed, and how
    /// far apart its summary lines are.
    /// </summary>
    internal static readonly TimeSpan RefusalSummaryInterval = TimeSpan.FromSeconds(30);

    /// <summary>
    /// The lead of the local HLC that no legal path produces. A restore whose log lacks its newest entry
    /// merges a bound that is up to this far ahead (see <see cref="RaftWriteAhead.HlcFloorSlackMs"/>), so
    /// only a higher lead proves that a timestamp from the future entered the clock.
    /// </summary>
    internal const long LegalHlcLeadMs = RaftWriteAhead.HlcFloorSlackMs;

    private sealed class PeerClock
    {
        public long OffsetMs;
        public long ErrorMs;
        public long HlcTimeMs;
        public long MeasuredTicks;
        public bool Warned;
    }

    private sealed class RefusalEpisode
    {
        public long OpenedTicks;
        public long LastRefusalTicks;
        public long LastSummaryTicks;
        public long Total;
        public long SinceSummary;
        public long MaxLeadMs;
    }

    private readonly RaftConfiguration configuration;
    private readonly HybridLogicalClock clock;
    private readonly string localEndpoint;
    private readonly Func<ClusterMembership> getMembership;
    private readonly Action<RaftClockStatus> outOfLineChanged;
    private readonly ILogger<IRaft> logger;

    private readonly object gate = new();
    private readonly Dictionary<string, PeerClock> peers = new(StringComparer.Ordinal);
    private readonly Dictionary<string, RefusalEpisode> refusals = new(StringComparer.Ordinal);

    private volatile bool outOfLine;
    private volatile bool limitSuspended;
    private bool leadWarned;

    /// <summary>
    /// Stores its collaborators and does nothing else. In particular it does not register the monitor for
    /// the <c>raft.clock.*</c> gauges: <paramref name="getMembership"/> reads the owner, and the owner
    /// creates the monitor before the owner is complete. The owner registers it
    /// (<see cref="KommanderMetrics.RegisterClockMonitor"/>) as the last step of its own construction.
    /// </summary>
    public ClockOffsetMonitor(
        RaftConfiguration configuration,
        HybridLogicalClock clock,
        string localEndpoint,
        Func<ClusterMembership> getMembership,
        Action<RaftClockStatus> outOfLineChanged,
        ILogger<IRaft> logger)
    {
        this.configuration = configuration;
        this.clock = clock;
        this.localEndpoint = localEndpoint;
        this.getMembership = getMembership;
        this.outOfLineChanged = outOfLineChanged;
        this.logger = logger;
    }

    /// <summary>The node that this monitor belongs to; the <c>node</c> tag of its gauges.</summary>
    public string LocalEndpoint => localEndpoint;

    /// <summary>
    /// True while this node must not lead, because its wall clock is out of line with a majority of the
    /// voters. See the class remarks for how the verdict opens and closes.
    /// </summary>
    public bool OutOfLine => outOfLine;

    /// <summary>The lead of the local HLC over the local wall clock, in milliseconds.</summary>
    public long HlcLeadMs => clock.LeadMs;

    /// <summary>
    /// Tells the monitor that a restore merged <paramref name="restoredL"/> from the local log. Suspends
    /// <see cref="RaftConfiguration.MaxClockOffset"/> on this node when that value leads the wall clock by
    /// more than the limit plus <see cref="LegalHlcLeadMs"/>. With the limit on, no peer can move a healthy
    /// node past the limit, and a restore adds at most the slack, so a healthy node never gets here.
    ///
    /// <para>Call it <b>after</b> the merge. <see cref="IsLimitSuspended"/> ends the suspension as soon as
    /// the clock is within the limit, and before the merge it still is.</para>
    ///
    /// <para>It judges the restored value and not the clock, because the host application can move the
    /// clock too (<see cref="HybridLogicalClock.ReceiveEvent(int, HLCTimestamp)"/> has no limit), and that
    /// must not turn the limit off. It is called for each partition, because a node can start to host a
    /// partition, and restore its log, long after the process started.</para>
    /// </summary>
    public void NoteRestoredClock(long restoredL)
    {
        long limitMs = (long)configuration.MaxClockOffset.TotalMilliseconds;
        if (limitMs <= 0)
            return;

        long leadMs = restoredL - clock.PhysicalTimeMs;
        if (leadMs <= limitMs + LegalHlcLeadMs)
            return;

        lock (gate)
        {
            if (limitSuspended)
                return;

            limitSuspended = true;
            logger.LogErrorClockLimitSuspended(localEndpoint, leadMs, configuration.MaxClockOffset);
        }
    }

    /// <summary>
    /// True while this node accepts peer timestamps without a limit (see the class remarks). The call
    /// itself ends the suspension once the clock is within the limit, so the end needs no timer and does
    /// not depend on the failure detector, which can be off. It is a volatile read on a node whose limit
    /// is not suspended.
    /// </summary>
    public bool IsLimitSuspended()
    {
        if (!limitSuspended)
            return false;

        long leadMs = clock.LeadMs;
        if (leadMs > (long)configuration.MaxClockOffset.TotalMilliseconds)
            return true;

        lock (gate)
        {
            if (limitSuspended)
            {
                limitSuspended = false;
                logger.LogWarnClockLimitResumed(localEndpoint, leadMs, configuration.MaxClockOffset);
            }
        }

        return false;
    }

    /// <summary>
    /// How old a measurement may be and still count. It grows with the number of peers, because one ping
    /// round probes one peer.
    /// </summary>
    private TimeSpan FreshnessWindow(int peerCount)
    {
        TimeSpan interval = configuration.PingInterval > TimeSpan.FromSeconds(1)
            ? configuration.PingInterval
            : TimeSpan.FromSeconds(1);

        return interval * (FreshnessRounds * Math.Max(1, peerCount));
    }

    private TimeSpan Elapsed(long fromTicks, long toTicks) =>
        configuration.TickSource.GetElapsedTime(fromTicks, toTicks);

    /// <summary>
    /// Records the answer to one ping. <paramref name="sentPhysicalMs"/> is the wall clock of this node
    /// when it sent the ping, and <paramref name="roundTrip"/> comes from the monotonic clock. The peer
    /// read its clock at some instant between the two, so the midpoint is the best estimate and half of
    /// the round trip is the largest error. A <paramref name="peerPhysicalMs"/> of zero is a peer that
    /// does not send its clock: it proves nothing and is not recorded. <paramref name="peerHlcMs"/> is the
    /// logical clock of the peer (see <see cref="CannotLeadUnderLimit"/>).
    /// </summary>
    public void RecordPing(string endpoint, long sentPhysicalMs, TimeSpan roundTrip, long peerPhysicalMs, long peerHlcMs = 0)
    {
        if (peerPhysicalMs <= 0 || string.Equals(endpoint, localEndpoint, StringComparison.Ordinal))
            return;

        // Rounded up: an error bound may be too large, never too small.
        long errorMs = (long)Math.Ceiling(Math.Max(0, roundTrip.TotalMilliseconds) / 2);
        long offsetMs = peerPhysicalMs - (sentPhysicalMs + errorMs);

        lock (gate)
        {
            if (!peers.TryGetValue(endpoint, out PeerClock? peer))
                peers[endpoint] = peer = new PeerClock();

            peer.OffsetMs = offsetMs;
            peer.ErrorMs = errorMs;
            peer.HlcTimeMs = peerHlcMs;
            peer.MeasuredTicks = configuration.TickSource.GetTimestamp();

            WarnOnPeerOffset(endpoint, peer);
        }

        Evaluate();
    }

    /// <summary>
    /// One warning when the offset of a peer is past the threshold for certain (the error bound is taken
    /// off first, so a slow round trip alone never warns), and one line when it is back below half of
    /// it. Both are warnings, so a host that filters at Warning sees the end as well as the start.
    /// Caller holds <see cref="gate"/>.
    /// </summary>
    private void WarnOnPeerOffset(string endpoint, PeerClock peer)
    {
        long thresholdMs = (long)configuration.ClockOffsetWarnThreshold.TotalMilliseconds;
        if (thresholdMs <= 0)
            return;

        long distance = Math.Abs(peer.OffsetMs);

        if (!peer.Warned && distance - peer.ErrorMs > thresholdMs)
        {
            peer.Warned = true;
            logger.LogWarnPeerClockOffset(localEndpoint, endpoint, distance, peer.OffsetMs > 0 ? "ahead of" : "behind", peer.ErrorMs, thresholdMs);
        }
        else if (peer.Warned && distance <= thresholdMs / 2)
        {
            peer.Warned = false;
            logger.LogWarnPeerClockOffsetReturned(localEndpoint, endpoint, peer.OffsetMs, peer.ErrorMs);
        }
    }

    /// <summary>
    /// Counts one message that this node refused because its clock led the wall clock by more than
    /// <see cref="RaftConfiguration.MaxClockOffset"/>. The first refusal of a peer opens an episode with
    /// one warning; the rest are summarised once in each <see cref="RefusalSummaryInterval"/>. A fast
    /// leader sends a heartbeat for each partition several times a second, so a line for each message
    /// would bury the one that says what is wrong. Safe from any thread.
    /// </summary>
    public void NoteRefusal(string endpoint, string messageType, long leadMs)
    {
        lock (gate)
        {
            long now = configuration.TickSource.GetTimestamp();

            if (!refusals.TryGetValue(endpoint, out RefusalEpisode? episode))
            {
                refusals[endpoint] = new RefusalEpisode
                {
                    OpenedTicks = now,
                    LastRefusalTicks = now,
                    LastSummaryTicks = now,
                    Total = 1,
                    MaxLeadMs = leadMs
                };

                logger.LogWarnClockRefusalOpened(
                    localEndpoint, messageType, endpoint, leadMs, configuration.MaxClockOffset, (long)RefusalSummaryInterval.TotalSeconds);
                return;
            }

            episode.LastRefusalTicks = now;
            episode.Total++;
            episode.SinceSummary++;
            episode.MaxLeadMs = Math.Max(episode.MaxLeadMs, leadMs);

            TimeSpan sinceSummary = Elapsed(episode.LastSummaryTicks, now);
            if (sinceSummary < RefusalSummaryInterval)
                return;

            logger.LogWarnClockRefusalContinues(
                localEndpoint, endpoint, episode.SinceSummary, (long)sinceSummary.TotalSeconds, episode.Total, messageType, leadMs);

            episode.LastSummaryTicks = now;
            episode.SinceSummary = 0;
        }
    }

    /// <summary>
    /// Takes the verdicts again from the current measurements. Called after each measurement and at the
    /// start of each ping round, so that the age of a measurement counts also when no peer answers.
    /// </summary>
    public void Evaluate()
    {
        bool changed;

        // For the log line: an idle node gets no message that would end the suspension.
        IsLimitSuspended();

        lock (gate)
        {
            CloseIdleRefusals();
            WarnOnHlcLead();

            bool next = ComputeOutOfLine(out int voters, out int ahead, out int behind);
            changed = next != outOfLine;

            if (changed)
            {
                outOfLine = next;

                if (next)
                {
                    KommanderMetrics.ClockOutOfLineTotal.Add(1);
                    logger.LogErrorClockOutOfLine(
                        localEndpoint, ahead > behind ? "behind" : "ahead of", Math.Max(ahead, behind), voters, configuration.MaxClockOffset);
                }
                else
                {
                    logger.LogWarnClockBackInLine(localEndpoint);
                }
            }
        }

        if (changed)
            outOfLineChanged(GetStatus());
    }

    /// <summary>Caller holds <see cref="gate"/>.</summary>
    private bool ComputeOutOfLine(out int voters, out int ahead, out int behind)
    {
        voters = 0;
        ahead = 0;
        behind = 0;

        long limitMs = (long)configuration.MaxClockOffset.TotalMilliseconds;
        if (limitMs <= 0)
            return false;

        // The verdict that is open closes at half of the limit, for the hysteresis.
        long boundMs = outOfLine ? limitMs / 2 : limitMs;

        ClusterMembership membership = getMembership();
        TimeSpan window = FreshnessWindow(membership.Members.Count - 1);
        long now = configuration.TickSource.GetTimestamp();

        // This node counts as a voter whatever its role is: it is the one that is compared.
        voters = 1;

        foreach (ClusterMember member in membership.Members)
        {
            if (member.Role != ClusterMemberRole.Voter || string.Equals(member.Endpoint, localEndpoint, StringComparison.Ordinal))
                continue;

            voters++;

            if (!peers.TryGetValue(member.Endpoint, out PeerClock? peer) || Elapsed(peer.MeasuredTicks, now) > window)
                continue;

            // The error bound is taken off, so only an offset that is past the bound for certain counts.
            if (peer.OffsetMs - peer.ErrorMs > boundMs)
                ahead++;
            else if (peer.OffsetMs + peer.ErrorMs < -boundMs)
                behind++;
        }

        // With two voters the two views are equal and opposite, so none of them can decide.
        if (voters < 3)
            return false;

        return Math.Max(ahead, behind) >= voters / 2 + 1;
    }

    /// <summary>
    /// True when <paramref name="endpoint"/> could not lead a partition of this cluster now, as far as the
    /// last ping shows. Either its wall clock is past <see cref="RaftConfiguration.MaxClockOffset"/> for
    /// certain, or its logical clock is: then this node would refuse its messages. The second case
    /// outlives the first. A node whose wall clock was fast keeps the high logical clock after the
    /// correction, until real time comes within the limit of it.
    /// <para>A leader asks before it hands a partition over, because it steps down before the target
    /// answers: a target whose vote requests are refused leaves the partition without a leader for an
    /// election timeout, and the leader balancer would repeat that on every pass. Always false with the
    /// limit off.</para>
    /// <para>While the limit of this node is suspended, only the wall clock counts. The logical clocks of
    /// the whole cluster are high then, so the second rule would forbid every handover.</para>
    /// </summary>
    public bool CannotLeadUnderLimit(string endpoint)
    {
        long limitMs = (long)configuration.MaxClockOffset.TotalMilliseconds;
        if (limitMs <= 0)
            return false;

        bool suspended = IsLimitSuspended();

        lock (gate)
        {
            if (!peers.TryGetValue(endpoint, out PeerClock? peer)
                || Elapsed(peer.MeasuredTicks, configuration.TickSource.GetTimestamp()) > FreshnessWindow(getMembership().Members.Count - 1))
                return false;

            // The logical clock of the peer is compared with the wall clock of now, not of the ping: a
            // high logical clock stands still while real time approaches it.
            return Math.Abs(peer.OffsetMs) - peer.ErrorMs > limitMs
                   || (!suspended && peer.HlcTimeMs - clock.PhysicalTimeMs > limitMs);
        }
    }

    /// <summary>Caller holds <see cref="gate"/>.</summary>
    private void WarnOnHlcLead()
    {
        long leadMs = clock.LeadMs;

        if (!leadWarned && leadMs > LegalHlcLeadMs)
        {
            leadWarned = true;
            logger.LogWarnHlcLead(localEndpoint, leadMs);
        }
        else if (leadWarned && leadMs <= LegalHlcLeadMs / 2)
        {
            leadWarned = false;
            logger.LogWarnHlcLeadReturned(localEndpoint, leadMs);
        }
    }

    /// <summary>
    /// Closes the refusal episodes that went quiet. An accepted message is no sign that the peer's clock
    /// is right again: a message at or below the local HLC passes whatever the wall clock of its sender
    /// says. So the episode closes on the absence of refusals. Caller holds <see cref="gate"/>.
    /// </summary>
    private void CloseIdleRefusals()
    {
        if (refusals.Count == 0)
            return;

        long now = configuration.TickSource.GetTimestamp();
        List<string>? closed = null;

        foreach (KeyValuePair<string, RefusalEpisode> entry in refusals)
        {
            RefusalEpisode episode = entry.Value;
            if (Elapsed(episode.LastRefusalTicks, now) < RefusalSummaryInterval)
                continue;

            logger.LogWarnClockRefusalClosed(
                localEndpoint, entry.Key, episode.Total, (long)Elapsed(episode.OpenedTicks, episode.LastRefusalTicks).TotalSeconds, episode.MaxLeadMs);

            (closed ??= []).Add(entry.Key);
        }

        if (closed is null)
            return;

        foreach (string endpoint in closed)
            refusals.Remove(endpoint);
    }

    /// <summary>
    /// A copy of the current view, for the host application and the gauges. Peers that left the roster
    /// are dropped here, so the tables follow the membership without a hook on each change.
    /// </summary>
    public RaftClockStatus GetStatus()
    {
        ClusterMembership membership = getMembership();
        long now = configuration.TickSource.GetTimestamp();
        bool suspended = IsLimitSuspended();

        lock (gate)
        {
            List<RaftPeerClockOffset> offsets = new(peers.Count);
            List<string>? departed = null;

            foreach (KeyValuePair<string, PeerClock> entry in peers)
            {
                if (membership.MembershipVersion > 0 && !IsMember(membership, entry.Key))
                {
                    (departed ??= []).Add(entry.Key);
                    continue;
                }

                offsets.Add(new RaftPeerClockOffset(
                    entry.Key, entry.Value.OffsetMs, entry.Value.ErrorMs, (long)Elapsed(entry.Value.MeasuredTicks, now).TotalMilliseconds));
            }

            if (departed is not null)
            {
                foreach (string endpoint in departed)
                    peers.Remove(endpoint);
            }

            return new RaftClockStatus(clock.LeadMs, outOfLine, suspended, offsets);
        }
    }

    private static bool IsMember(ClusterMembership membership, string endpoint)
    {
        foreach (ClusterMember member in membership.Members)
        {
            if (string.Equals(member.Endpoint, endpoint, StringComparison.Ordinal))
                return true;
        }

        return false;
    }
}
