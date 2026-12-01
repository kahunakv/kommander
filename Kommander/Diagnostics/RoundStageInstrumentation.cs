using System.Collections.Concurrent;
using System.Diagnostics;
using System.Diagnostics.Metrics;
using Kommander.Time;

namespace Kommander.Diagnostics;

/// <summary>
/// One interval of a proposal round. Each value is recorded into
/// <see cref="RoundStageInstrumentation"/>'s <c>raft.round.stage_ms</c> histogram under the
/// <c>stage</c> tag named by <see cref="RoundStageInstrumentation.StageName"/>.
///
/// <para>The leader stages <see cref="LeaderQueue"/> … <see cref="LeaderResume"/> run in series
/// and add up to <see cref="LeaderRound"/>, apart from the gateway's own work before the first
/// executor hop. With <c>RaftConfiguration.FanOutBeforeLocalWrite</c> on (the default),
/// <see cref="LeaderFanout"/> follows <see cref="LeaderPropose"/> in the same executor turn, and
/// <see cref="LeaderWal"/> and <see cref="LeaderWalCompletion"/> run beside
/// <see cref="LeaderReplication"/> instead of before it: the chain is queue, propose, fanout,
/// replication, ack, resume. <see cref="LeaderReplication"/> is the leader-side view of the follower round
/// trip; the follower stages and the leader's ack stages split it, and what is left over is
/// transport (dispatch, serialization, sockets, TLS).</para>
/// </summary>
public enum RoundStage
{
    /// <summary>Leader: a client <c>ReplicateLogs</c> request waits in the partition executor's queue.</summary>
    LeaderQueue,

    /// <summary>Leader: the executor starts the proposal until the Proposed write is enqueued on the WAL scheduler.</summary>
    LeaderPropose,

    /// <summary>Leader: the Proposed write waits in the WAL scheduler and is written (enqueue → durable).</summary>
    LeaderWal,

    /// <summary>Leader: the Proposed write is durable until the executor handles its completion (callback, executor queue).</summary>
    LeaderWalCompletion,

    /// <summary>
    /// Leader: the executor registers the quorum and hands one <c>AppendLogs</c> per follower to the transport
    /// (when the Proposed write is queued, or after it is durable with <c>FanOutBeforeLocalWrite</c> off).
    /// </summary>
    LeaderFanout,

    /// <summary>
    /// Leader: fan-out is done until the step that makes the quorum releases the ticket — a follower's ack, or
    /// the leader's own propose completion when the followers answered before its write was durable.
    /// </summary>
    LeaderReplication,

    /// <summary>Leader: a follower's <c>CompleteAppendLogs</c> ack waits in the partition executor's queue (every ack).</summary>
    LeaderAckQueue,

    /// <summary>Leader: the executor processes the ack that makes the quorum, until the ticket is released.</summary>
    LeaderAck,

    /// <summary>
    /// Leader: the ticket is released until the caller's <c>ReplicateLogs</c> continuation runs.
    /// <see cref="LeaderResumeFetch"/> and <see cref="LeaderResumeHop"/> split it and add up to it.
    /// </summary>
    LeaderResume,

    /// <summary>Leader: the whole successful <c>ReplicateLogs</c> call, from the gateway entry to the caller's resume.</summary>
    LeaderRound,

    /// <summary>Leader: the commit-marker write in the WAL scheduler. Off the caller's path when the single-fsync commit is on.</summary>
    LeaderCommitWal,

    /// <summary>Follower: an entry-carrying <c>AppendLogs</c> waits in the partition executor's queue.</summary>
    FollowerQueue,

    /// <summary>Follower: the executor starts the append until the write is enqueued on the WAL scheduler.</summary>
    FollowerAppend,

    /// <summary>Follower: the append waits in the WAL scheduler and is written (enqueue → durable).</summary>
    FollowerWal,

    /// <summary>Follower: the append is durable until the executor handles its completion.</summary>
    FollowerWalCompletion,

    /// <summary>
    /// Follower: the executor handles the completion until the ack is handed to the transport. With
    /// <c>RaftConfiguration.FollowerApplyInOwnTurn</c> off, this includes delivering newly committed
    /// entries to the application (<c>OnReplicationReceived</c>), which the follower then does before
    /// it acks; with it on (the default) that delivery is <see cref="FollowerApply"/>.
    /// </summary>
    FollowerAck,

    /// <summary>
    /// Follower: one apply turn that delivered committed entries to the application, when the follower
    /// applies after its ack (<c>RaftConfiguration.FollowerApplyInOwnTurn</c>). Off the round's path; an
    /// append that arrives during a turn waits for it in <see cref="FollowerQueue"/>.
    /// </summary>
    FollowerApply,

    /// <summary>Either side: an <c>AppendLogs</c> or <c>CompleteAppendLogs</c> waits in the transport dispatcher until its send starts.</summary>
    TransportDispatch,

    // The two halves of LeaderResume are appended here, not placed beside it: the numeric values of
    // the members above are compiled into every consumer, and an insert would shift them.

    /// <summary>
    /// Leader: the first half of <see cref="LeaderResume"/>. The ticket is released, but its caller
    /// does not hold the waiter yet. Zero when the caller had the waiter before the release, which is
    /// the usual order when a follower's ack makes the quorum.
    ///
    /// <para>The waiter travels with the propose answer. On a single-voter partition the leader's
    /// own write makes the quorum, so the release and the answer are a few statements apart in one
    /// executor turn and this half is that distance. Before the waiter travelled with the answer the
    /// caller fetched it with a second executor request, which waited behind the apply that the
    /// same turn went on to run, and this half carried that apply.</para>
    /// </summary>
    LeaderResumeFetch,

    /// <summary>
    /// Leader: the second half of <see cref="LeaderResume"/>. It starts when the caller can see the
    /// result (the ticket is released and the waiter is handed over, whichever is later) and ends
    /// when the caller's continuation runs: the hop to the thread pool.
    /// </summary>
    LeaderResumeHop,

    /// <summary>
    /// Leader WAL scheduler: from the enqueue of a lazy commit marker of a partition to the enqueue
    /// of the partition's next sync work (its next proposal). Not a part of the round: it measures
    /// how soon a partition sends sync work after its commit marker, which is the signal a scheduler
    /// can use to expect the partition back. One sample for the first marker after each sync work.
    /// </summary>
    WalLeaderMarkerGap,

    /// <summary>
    /// Follower WAL scheduler: from the enqueue of a marker-only append (the leader's commit notice)
    /// to the enqueue of the partition's next append with sync work. Same purpose as
    /// <see cref="WalLeaderMarkerGap"/>.
    /// </summary>
    WalFollowerMarkerGap,

    /// <summary>
    /// Leader WAL scheduler: from the end of a synced write that carried sync work of a partition to
    /// the enqueue of the partition's next sync work. This is the gap that return gathering
    /// (<c>RaftConfiguration.WalGroupCommitReturnWindow</c>) learns from. <b>Negative</b> when the next
    /// sync work was enqueued before the write ended: a return gathering cannot see.
    /// </summary>
    WalLeaderReturnGap,

    /// <summary>Follower WAL scheduler: the gap of <see cref="WalLeaderReturnGap"/>, for appends. Negative in the same case.</summary>
    WalFollowerReturnGap,
}

/// <summary>
/// Opt-in per-stage timing of a proposal round, recorded as the <c>raft.round.stage_ms</c>
/// histogram (tag <c>stage</c>) on the <c>Kommander</c> meter. It exists to split the round cost
/// that CPU sampling cannot place (a leader trace under load found ~1.0 ms of a 2.3 ms round
/// as waiting with no stack): sampling does not time sub-millisecond waits, and a per-stage stamp
/// does.
///
/// <para><b>One clock.</b> Every stamp is <see cref="Stopwatch.GetTimestamp"/>, never the
/// configured <see cref="IMonotonicTickSource"/>: the stages subtract stamps taken in different
/// components, and a simulated tick source (DST) would mix clocks. The one exception is the WAL
/// write stages, which reuse the scheduler's own enqueue → durable measurement on its tick source;
/// in production that source is the stopwatch. On Linux the stopwatch is
/// <c>CLOCK_MONOTONIC</c>, which every container on one host shares, so the leader and follower
/// histograms of one host describe the same time line.</para>
///
/// <para><b>Inert when off.</b> The switch is <see cref="Enabled"/> (default from the
/// <c>KOMMANDER_ROUND_STAGES</c> environment variable, <c>1</c> or <c>true</c>) AND a listener on
/// the histogram. When either is missing, <see cref="Stamp"/> returns 0 after one volatile read
/// and one field read, and every <c>Record</c> call returns at once on a 0 start stamp. A stamp is
/// never a correctness or scheduling input: a lost or stale stamp only blurs a measurement.</para>
///
/// <para><b>Stages are intervals, not a trace.</b> Each stage is recorded where its interval ends,
/// with a start stamp carried in an object that already travels between the two points (the
/// executor's queue envelope, the WAL operation, the WAL completion, the proposal quorum). No
/// stage needs a per-proposal lookup, except <see cref="RoundStage.LeaderResume"/>, whose start
/// (the ticket release, on the executor) and end (the caller's continuation) share nothing but the
/// ticket; it goes through a small bounded side table keyed by (partition, ticket). The same
/// entry carries the stamp that splits the stage in two: the caller reads its waiter with a second
/// executor request, and a release that happens before that request is served is invisible to the
/// caller until it is (<see cref="RoundStage.LeaderResumeFetch"/>, then
/// <see cref="RoundStage.LeaderResumeHop"/>).</para>
///
/// <para><b>Means add up; percentiles do not.</b> The stage means of the leader chain sum to
/// the round mean. The follower stages are averaged over both followers, while the round waits
/// only for the faster one, so the follower means slightly overstate the quorum follower's
/// share.</para>
/// </summary>
public static class RoundStageInstrumentation
{
    /// <summary>The environment variable that sets the initial value of <see cref="Enabled"/>.</summary>
    public const string EnvironmentVariable = "KOMMANDER_ROUND_STAGES";

    /// <summary>The histogram name on the <c>Kommander</c> meter.</summary>
    public const string HistogramName = "raft.round.stage_ms";

    /// <summary>The tag that carries the stage name.</summary>
    public const string StageTag = "stage";

    /// <summary>
    /// Master switch. The histogram also needs a listener; <see cref="IsActive"/> is the
    /// combination. Flip at any time; stages already in flight when it flips on are dropped
    /// because their start stamp is 0.
    /// </summary>
    public static volatile bool Enabled = ReadEnvironmentSwitch();

    private static readonly string[] StageNames =
    [
        "leader.queue",
        "leader.propose",
        "leader.wal",
        "leader.wal_completion",
        "leader.fanout",
        "leader.replication",
        "leader.ack_queue",
        "leader.ack",
        "leader.resume",
        "leader.round",
        "leader.commit_wal",
        "follower.queue",
        "follower.append",
        "follower.wal",
        "follower.wal_completion",
        "follower.ack",
        "follower.apply",
        "transport.dispatch",
        "leader.resume_fetch",
        "leader.resume_hop",
        "wal.leader.marker_gap",
        "wal.follower.marker_gap",
        "wal.leader.return_gap",
        "wal.follower.return_gap",
    ];

    private static readonly KeyValuePair<string, object?>[] StageTags =
        [.. StageNames.Select(name => new KeyValuePair<string, object?>(StageTag, name))];

    private static readonly Histogram<double> StageHistogram =
        KommanderMetrics.Meter.CreateHistogram<double>(
            HistogramName,
            unit: "ms",
            description: "Per-stage duration of a proposal round (opt-in: KOMMANDER_ROUND_STAGES=1), by stage.");

    /// <summary>
    /// Ticket release stamps waiting for the caller's continuation. Bounded: a caller that never
    /// resumes (timeout, cancellation, a waiter found already complete) leaves its entry, and the
    /// table is cleared when it reaches <see cref="MaxPendingReleases"/> rather than grow.
    /// </summary>
    private static readonly ConcurrentDictionary<(int PartitionId, HLCTimestamp Ticket), ReleaseStamp> PendingReleases = new();

    /// <summary>
    /// When a ticket was released and, if its caller's waiter fetch was served after that, when the
    /// fetch was served. <see cref="VisibleTicks"/> stays 0 when the fetch was served first: the
    /// release is then the moment the caller can see the result.
    /// </summary>
    private readonly record struct ReleaseStamp(long ReleasedTicks, long VisibleTicks);

    private const int MaxPendingReleases = 65_536;

    private static readonly double TicksToMs = 1000.0 / Stopwatch.Frequency;

    /// <summary>True when stages are both switched on and listened to.</summary>
    public static bool IsActive => Enabled && StageHistogram.Enabled;

    /// <summary>Returns the tag value recorded for <paramref name="stage"/>.</summary>
    public static string StageName(RoundStage stage) => StageNames[(int)stage];

    /// <summary>All stage tag values, in <see cref="RoundStage"/> order.</summary>
    public static IReadOnlyList<string> AllStageNames => StageNames;

    /// <summary>
    /// A start stamp for a later <see cref="Record(RoundStage, long)"/>, or 0 when inactive. A 0
    /// stamp makes the matching <c>Record</c> a no-op, so an interval that starts while inactive is
    /// never recorded with a bogus length.
    /// </summary>
    internal static long Stamp() => IsActive ? Stopwatch.GetTimestamp() : 0;

    /// <summary>Records the interval from <paramref name="startTicks"/> to now. No-op on a 0 start.</summary>
    internal static void Record(RoundStage stage, long startTicks)
    {
        if (startTicks == 0 || !IsActive)
            return;

        Record(stage, startTicks, Stopwatch.GetTimestamp());
    }

    /// <summary>Records the interval between two stopwatch stamps. No-op on a 0 start.</summary>
    internal static void Record(RoundStage stage, long startTicks, long endTicks)
    {
        if (startTicks == 0 || endTicks < startTicks)
            return;

        StageHistogram.Record((endTicks - startTicks) * TicksToMs, StageTags[(int)stage]);
    }

    /// <summary>Records an interval already measured in milliseconds.</summary>
    internal static void RecordMs(RoundStage stage, double milliseconds)
    {
        if (!IsActive)
            return;

        StageHistogram.Record(milliseconds, StageTags[(int)stage]);
    }

    /// <summary>
    /// Notes the moment the ticket of a proposal is released to its waiter. Called on the leader's
    /// executor; the caller's continuation takes it with <see cref="RecordResume"/>.
    /// </summary>
    internal static void MarkReleased(int partitionId, HLCTimestamp ticket)
    {
        if (!IsActive)
            return;

        if (PendingReleases.Count >= MaxPendingReleases)
            PendingReleases.Clear();

        PendingReleases[(partitionId, ticket)] = new(Stopwatch.GetTimestamp(), 0);
    }

    /// <summary>
    /// Notes that the executor handed the ticket's waiter to its caller: with the propose answer, or
    /// by serving a fetch by ticket (<c>GetTicketWaiterTask</c>). When the ticket is already released,
    /// this is the first moment its caller can see the result, and it splits
    /// <see cref="RoundStage.LeaderResume"/> into <see cref="RoundStage.LeaderResumeFetch"/> and
    /// <see cref="RoundStage.LeaderResumeHop"/>. A hand-over before the release finds no entry and
    /// leaves none: the release is then that moment, and the fetch half is zero.
    ///
    /// <para>Called on the partition's executor, like <see cref="MarkReleased"/>, and before the
    /// answer that carries the waiter: the caller reaches <see cref="RecordResume"/> only through
    /// that answer, so it cannot take the entry first.</para>
    /// </summary>
    internal static void MarkWaiterFetched(int partitionId, HLCTimestamp ticket)
    {
        if (!IsActive)
            return;

        (int, HLCTimestamp) key = (partitionId, ticket);

        if (PendingReleases.TryGetValue(key, out ReleaseStamp stamp) && stamp.VisibleTicks == 0)
            PendingReleases.TryUpdate(key, stamp with { VisibleTicks = Stopwatch.GetTimestamp() }, stamp);
    }

    /// <summary>
    /// Records <see cref="RoundStage.LeaderResume"/> and its two halves for the ticket, if its
    /// release was marked, and <see cref="RoundStage.LeaderRound"/> from
    /// <paramref name="roundStartTicks"/>. The halves are recorded here, with the whole, so the
    /// three have one sample per call and the halves add up to the whole.
    /// </summary>
    internal static void RecordResume(int partitionId, HLCTimestamp ticket, long roundStartTicks)
    {
        if (!IsActive)
            return;

        long now = Stopwatch.GetTimestamp();

        if (PendingReleases.TryRemove((partitionId, ticket), out ReleaseStamp stamp))
        {
            long visibleTicks = stamp.VisibleTicks != 0 ? stamp.VisibleTicks : stamp.ReleasedTicks;

            Record(RoundStage.LeaderResume, stamp.ReleasedTicks, now);
            Record(RoundStage.LeaderResumeFetch, stamp.ReleasedTicks, visibleTicks);
            Record(RoundStage.LeaderResumeHop, visibleTicks, now);
        }

        Record(RoundStage.LeaderRound, roundStartTicks, now);
    }

    private static bool ReadEnvironmentSwitch()
    {
        string? value = Environment.GetEnvironmentVariable(EnvironmentVariable);
        return value is not null && (value == "1" || value.Equals("true", StringComparison.OrdinalIgnoreCase));
    }
}
