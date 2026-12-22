using Kommander.Diagnostics;
using Kommander.Scheduling;
using Kommander.Time;

namespace Kommander.Consensus;

/// <summary>
/// The limit on how far the timestamp of a peer message can move the clock of this node
/// (<see cref="RaftConfiguration.MaxClockOffset"/>). Every handler that merges the timestamp of a peer
/// asks <see cref="RefusesClockOf"/> first.
///
/// <para><b>The rule: refuse the message, never skip the merge.</b> The restore floors the clock of a node
/// from the newest entry of its log, and that is enough only because entry timestamps rise with the log
/// index. They rise because a follower merges the clock of the leader before it writes a batch. A follower
/// that wrote the batch and did not merge could lead next and stamp a new entry below an old one. So the
/// check runs before the handler changes any state, and a refused message is a message that was never
/// delivered. Raft tolerates that everywhere.</para>
///
/// <para><b>What a refusal may still do.</b> A message can hold a fact that does not depend on its
/// timestamp: a node that asks for a vote, or that says it steps down, does not lead. The vote and the
/// step-down handlers record that fact and then refuse, because a quiesced follower that keeps trusting a
/// leader that left would leave the partition without a leader for good.</para>
///
/// <para><b>What is not limited.</b> The restore from the local log. Its entries are durable already, and a
/// clock below them would order new writes before old ones. When those entries are far ahead of real time,
/// the limit is suspended on this node (<see cref="ClockOffsetMonitor.NoteRestoredClock"/>): its clock
/// moved already, and refusals would only cut it off from peers in the same state.</para>
/// </summary>
internal static class PeerClockFence
{
    /// <summary>The <c>message</c> tags of <c>raft.clock.refusals_total</c>.</summary>
    public const string Append = "append";
    public const string AppendAck = "append_ack";
    public const string PreVote = "pre_vote";
    public const string Vote = "vote";
    public const string StepDown = "step_down";
    public const string Transfer = "transfer";
    public const string Snapshot = "snapshot";

    /// <summary>
    /// True when the message must be refused: its timestamp leads the wall clock of this node by more than
    /// the limit, and a merge would move the clock (see <see cref="HybridLogicalClock.ExceedsMaxLead"/>).
    /// Counts and reports the refusal. With the limit off it costs one comparison. The suspension is read
    /// only for a message that is over the limit, so it costs nothing on the normal path.
    /// </summary>
    public static bool RefusesClockOf(this IRaftPartitionHost host, string endpoint, HLCTimestamp timestamp, string messageType)
    {
        if (!host.HybridLogicalClock.ExceedsMaxLead(timestamp, host.Configuration.MaxClockOffset, out long leadMs))
            return false;

        if (host.IsClockLimitSuspended)
            return false;

        KommanderMetrics.RecordClockRefusal(messageType, endpoint);
        host.NoteClockRefusal(endpoint, messageType, leadMs);
        return true;
    }
}
