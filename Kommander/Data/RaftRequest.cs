
using Kommander.Time;
using Kommander.WAL.Data;

namespace Kommander.Data;

/// <summary>
/// One operation queued to a partition executor.
///
/// <para><b>Layout.</b> Every request is an object of its own, and a proposal round queues about
/// fifteen of them across a three-node cluster. The fields that every kind reads are stored here.
/// The fields that only one kind carries are read from <see cref="payload"/>: an append and its
/// acknowledgement read them from the transport message they arrived in, and the other kinds carry
/// a small holder, or nothing when every such field has its default value. Before this, each
/// request held all of them, and <c>RaftRequest</c> was 31 % of the bytes a round allocated.</para>
/// </summary>
public sealed class RaftRequest
{
    public RaftRequestType Type { get; }

    public long Term { get; } = -1;

    public long CommitIndex { get; }

    public HLCTimestamp Timestamp { get; }

    public string? Endpoint { get; }

    public List<RaftLog>? Logs { get; }

    public RaftOperationStatus Status { get; }

    public bool AutoCommit { get; }

    /// <summary>
    /// The fields that only one request kind carries, or null when all of them have their default
    /// value. One of: <see cref="AppendLogsRequest"/>, <see cref="CompleteAppendLogsRequest"/>,
    /// <see cref="StepDownNoticeRequest"/>, <see cref="TransferLeadershipRequest"/>,
    /// <see cref="WALWriteOperation"/>, <see cref="RaftWalCompletion"/>,
    /// <see cref="SnapshotInstallRequest"/>, <see cref="ProposalFence"/>,
    /// <see cref="RestoredLogsHolder"/> or <see cref="Extras"/>.
    ///
    /// <para>A transport message stored here is read when the executor runs the request, not when
    /// the request is queued. The message must therefore not be changed, or returned to a pool,
    /// after it is handed to the partition. Only the protobuf wire messages are pooled
    /// (<c>GrpcCommunicationPool</c>); a managed <see cref="AppendLogsRequest"/> or
    /// <see cref="CompleteAppendLogsRequest"/> is built for one delivery and then left alone.</para>
    /// </summary>
    private readonly object? payload;

    /// <summary>The kind-specific fields of a request built with the general constructor.</summary>
    private sealed class Extras
    {
        public long DurableIndex = -1;
        public long WalStallMs;
        public long PresentIndex = -1;
        public long PresentTerm = -1;
        public long SeedIndex;
        public long LastLogTerm;
        public long PrevLogIndex;
        public long PrevLogTerm;
        public long RetentionFloor;
        public long RetentionBudget;
        public bool PreVote;
        public bool NoticeOnly;
        public bool Quiesce;
    }

    /// <summary>The fences of a proposal that carries at least one.</summary>
    private sealed class ProposalFence(long expectedGeneration, long expectedTerm)
    {
        public readonly long ExpectedGeneration = expectedGeneration;
        public readonly long ExpectedTerm = expectedTerm;
    }

    /// <summary>
    /// Wraps the restored logs so that <see cref="RestoredLogs"/> is found by an exact type test:
    /// a list stored directly would need an interface cast, and the same list type is not a payload
    /// of any other kind.
    /// </summary>
    private sealed class RestoredLogsHolder(IReadOnlyList<RaftLog> logs)
    {
        public readonly IReadOnlyList<RaftLog> Logs = logs;
    }

    /// <summary>
    /// <see cref="RaftRequestType.CompleteAppendLogs"/> only: the follower's durable contiguous
    /// commit frontier (<see cref="CompleteAppendLogsRequest.DurableIndex"/>); -1 when not reported.
    /// </summary>
    public long DurableIndex => payload is CompleteAppendLogsRequest ack ? ack.DurableIndex : payload is Extras extras ? extras.DurableIndex : -1;

    /// <summary>
    /// <see cref="RaftRequestType.CompleteAppendLogs"/> only: the follower's oldest unanswered WAL
    /// write age in ms (<see cref="CompleteAppendLogsRequest.WalStallMs"/>); 0 when nothing is pending.
    /// </summary>
    public long WalStallMs => payload is CompleteAppendLogsRequest ack ? ack.WalStallMs : payload is Extras extras ? extras.WalStallMs : 0;

    /// <summary>
    /// <see cref="RaftRequestType.CompleteAppendLogs"/> only: the follower's contiguous presence
    /// frontier and the term there (<see cref="CompleteAppendLogsRequest.PresentIndex"/>); -1 when
    /// not reported.
    /// </summary>
    public long PresentIndex => payload is CompleteAppendLogsRequest ack ? ack.PresentIndex : payload is Extras extras ? extras.PresentIndex : -1;

    /// <summary><see cref="RaftRequestType.CompleteAppendLogs"/> only: see <see cref="CompleteAppendLogsRequest.PresentTerm"/>.</summary>
    public long PresentTerm => payload is CompleteAppendLogsRequest ack ? ack.PresentTerm : payload is Extras extras ? extras.PresentTerm : -1;

    /// <summary><see cref="RaftRequestType.CompleteAppendLogs"/> only: see <see cref="CompleteAppendLogsRequest.SeedIndex"/>; 0 when none.</summary>
    public long SeedIndex => payload is CompleteAppendLogsRequest ack ? ack.SeedIndex : payload is Extras extras ? extras.SeedIndex : 0;

    /// <summary>
    /// Term of the sender's last log entry, carried on <see cref="RaftRequestType.RequestVote"/> /
    /// <see cref="RaftRequestType.ReceiveVote"/> alongside <see cref="CommitIndex"/> (the last log
    /// index) so the voter can apply the lexicographic §5.4.1 freshness check. <c>0</c> from peers
    /// predating the field; the freshness check falls back to index-only in that case.
    /// </summary>
    public long LastLogTerm => payload is Extras extras ? extras.LastLogTerm : 0;

    public StepDownNoticeRequest? StepDownNotice => payload as StepDownNoticeRequest;

    public TransferLeadershipRequest? TransferLeadership => payload as TransferLeadershipRequest;

    /// <summary>
    /// When true the carried <see cref="RaftRequestType.RequestVote"/> /
    /// <see cref="RaftRequestType.ReceiveVote"/> is a side-effect-free pre-election probe
    /// (Raft §9.6); the state machine answers/tallies it without persisting term/vote state.
    /// </summary>
    public bool PreVote => payload is Extras extras && extras.PreVote;

    /// <summary>
    /// Mirrors <see cref="RequestVotesRequest.NoticeOnly"/> on a
    /// <see cref="RaftRequestType.RequestVote"/>: a leaderless notice. The state machine records
    /// what the notice proves about the sender and sends no grant.
    /// </summary>
    public bool NoticeOnly => payload is Extras extras && extras.NoticeOnly;

    /// <summary>
    /// When non-zero, the executor rejects the proposal with
    /// <see cref="RaftOperationStatus.PartitionMoved"/> if the partition's
    /// committed <c>Generation</c> no longer matches this value.
    /// Zero means "no fence" — identical to the previous behavior.
    /// </summary>
    public long ExpectedGeneration => payload is ProposalFence fence ? fence.ExpectedGeneration : 0;

    /// <summary>
    /// When non-zero, the proposal is refused with <see cref="RaftOperationStatus.TermMismatch"/>
    /// before anything is appended unless this node's current term for the partition equals it.
    /// Evaluated on the executor thread, where the term is authoritative, after the leader check.
    /// Zero means "no fence".
    /// </summary>
    public long ExpectedTerm => payload is ProposalFence fence ? fence.ExpectedTerm : 0;

    /// <summary>
    /// Log index of the entry immediately preceding the first entry in <see cref="Logs"/>.
    /// Zero when the batch starts from the beginning of the log.
    /// Carried on <see cref="RaftRequestType.AppendLogs"/> messages so the follower can
    /// enforce the Log Matching Property before writing.
    /// </summary>
    public long PrevLogIndex => payload is AppendLogsRequest append ? append.PrevLogIndex : payload is Extras extras ? extras.PrevLogIndex : 0;

    /// <summary>Term of the entry at <see cref="PrevLogIndex"/>. Zero when <see cref="PrevLogIndex"/> is zero.</summary>
    public long PrevLogTerm => payload is AppendLogsRequest append ? append.PrevLogTerm : payload is Extras extras ? extras.PrevLogTerm : 0;

    /// <summary>
    /// Mirrors <see cref="AppendLogsRequest.Quiesce"/>: the leader's signal that this is
    /// the final AppendLogs before heartbeat suppression, telling the follower to switch to
    /// SWIM-based election gating.
    /// </summary>
    public bool Quiesce => payload is AppendLogsRequest append ? append.Quiesce : payload is Extras extras && extras.Quiesce;

    /// <summary>
    /// Mirrors <see cref="AppendLogsRequest.RetentionFloor"/>: the leader's live-replica retention
    /// floor for the follower to apply to its own WAL compaction. Zero carries no statement.
    /// </summary>
    public long RetentionFloor => payload is AppendLogsRequest append ? append.RetentionFloor : payload is Extras extras ? extras.RetentionFloor : 0;

    /// <summary>Mirrors <see cref="AppendLogsRequest.RetentionBudget"/>.</summary>
    public long RetentionBudget => payload is AppendLogsRequest append ? append.RetentionBudget : payload is Extras extras ? extras.RetentionBudget : 0;

    public WALWriteOperation? WalOperation => payload as WALWriteOperation;

    /// <summary>
    /// Full WAL completion envelope.  Set when <see cref="Type"/> is
    /// <see cref="RaftRequestType.WriteOperationCompleted"/>.
    /// Carries partition, term, and log-range fencing metadata that
    /// <see cref="RaftPartitionStateMachine.CompleteWalOperationAsync"/> validates
    /// before processing the completion.
    /// </summary>
    public RaftWalCompletion? WalCompletion => payload as RaftWalCompletion;

    /// <summary>
    /// Raw log entries loaded from the WAL during the restore phase.
    /// Set when <see cref="Type"/> is <see cref="RaftRequestType.RestoreLogsLoaded"/>.
    /// Replayed on the executor thread by
    /// <see cref="RaftPartitionStateMachine.CompleteRestoreAsync"/>.
    /// </summary>
    public IReadOnlyList<RaftLog>? RestoredLogs => (payload as RestoredLogsHolder)?.Logs;

    /// <summary>
    /// The staged snapshot to install on the single-writer path. Set when <see cref="Type"/> is
    /// <see cref="RaftRequestType.InstallSnapshot"/>; processed by
    /// <see cref="RaftPartitionStateMachine.InstallSnapshotAsync"/>.
    /// </summary>
    public SnapshotInstallRequest? SnapshotInstall => payload as SnapshotInstallRequest;

    public RaftRequest(
        RaftRequestType type,
        long term = -1,
        long commitIndex = 0,
        HLCTimestamp timestamp = default,
        string? endpoint = null,
        RaftOperationStatus status = RaftOperationStatus.Success,
        List<RaftLog>? logs = null,
        bool preVote = false,
        long prevLogIndex = 0,
        long prevLogTerm = 0,
        bool quiesce = false,
        long lastLogTerm = 0,
        long durableIndex = -1,
        long walStallMs = 0,
        long presentIndex = -1,
        long presentTerm = -1,
        long retentionFloor = 0,
        long retentionBudget = 0,
        long seedIndex = 0,
        bool noticeOnly = false
    )
    {
        Type = type;
        Term = term;
        CommitIndex = commitIndex;
        Timestamp = timestamp;
        Endpoint = endpoint;
        Status = status;
        Logs = logs;

        // A holder only when a kind-specific field differs from the value its property returns
        // without one. Most requests built here (a tick, a vote without a pre-vote, a lookup by
        // endpoint) set none of them.
        if (preVote || noticeOnly || quiesce
            || prevLogIndex != 0 || prevLogTerm != 0 || lastLogTerm != 0
            || durableIndex != -1 || walStallMs != 0 || presentIndex != -1 || presentTerm != -1
            || retentionFloor != 0 || retentionBudget != 0 || seedIndex != 0)
        {
            payload = new Extras
            {
                DurableIndex = durableIndex,
                WalStallMs = walStallMs,
                PresentIndex = presentIndex,
                PresentTerm = presentTerm,
                SeedIndex = seedIndex,
                LastLogTerm = lastLogTerm,
                PrevLogIndex = prevLogIndex,
                PrevLogTerm = prevLogTerm,
                RetentionFloor = retentionFloor,
                RetentionBudget = retentionBudget,
                PreVote = preVote,
                NoticeOnly = noticeOnly,
                Quiesce = quiesce
            };
        }
    }

    /// <summary>
    /// Constructs a <see cref="RaftRequestType.AppendLogs"/> request from the transport message
    /// that carried it. The fields every kind reads are copied now. The append-only fields are read
    /// from <paramref name="request"/> when the executor runs the request, so the caller must not
    /// change it afterwards; see <see cref="payload"/>.
    /// </summary>
    internal RaftRequest(AppendLogsRequest request)
    {
        Type = RaftRequestType.AppendLogs;
        Term = request.Term;
        Timestamp = request.Time;
        Endpoint = request.Endpoint;
        Status = RaftOperationStatus.Success;
        Logs = request.Logs;
        payload = request;
    }

    /// <summary>
    /// Constructs a <see cref="RaftRequestType.CompleteAppendLogs"/> request from the transport
    /// message that carried it, with the same rule as the <see cref="AppendLogsRequest"/>
    /// constructor: the acknowledgement-only fields are read from <paramref name="request"/> when
    /// the executor runs the request.
    /// </summary>
    internal RaftRequest(CompleteAppendLogsRequest request)
    {
        Type = RaftRequestType.CompleteAppendLogs;
        Term = request.Term;
        CommitIndex = request.CommitIndex;
        Timestamp = request.Time;
        Endpoint = request.Endpoint;
        Status = request.Status;
        payload = request;
    }

    public RaftRequest(RaftRequestType type, List<RaftLog> logs, bool autoCommit, long expectedGeneration = 0, long expectedTerm = 0)
    {
        Type = type;
        Logs = logs;
        AutoCommit = autoCommit;

        if (expectedGeneration != 0 || expectedTerm != 0)
            payload = new ProposalFence(expectedGeneration, expectedTerm);
    }

    public RaftRequest(RaftRequestType type, HLCTimestamp timestamp, bool autoCommit)
    {
        Type = type;
        Timestamp = timestamp;
        AutoCommit = autoCommit;
    }

    public RaftRequest(RaftRequestType type, StepDownNoticeRequest stepDownNotice)
    {
        Type = type;
        payload = stepDownNotice;
        Term = stepDownNotice.Term;
        Timestamp = stepDownNotice.Time;
        Endpoint = stepDownNotice.Endpoint;
    }

    public RaftRequest(RaftRequestType type, TransferLeadershipRequest transferLeadership)
    {
        Type = type;
        payload = transferLeadership;
        Term = transferLeadership.Term;
        Timestamp = transferLeadership.Time;
        Endpoint = transferLeadership.Endpoint;
    }

    public RaftRequest(RaftRequestType type, WALWriteOperation walOperation, RaftOperationStatus status)
    {
        Type = type;
        payload = walOperation;
        Status = status;
        Timestamp = walOperation.Timestamp;
        Endpoint = walOperation.Endpoint;
        Term = walOperation.Term;
        AutoCommit = walOperation.AutoCommit;
        CommitIndex = walOperation.LogIndex;
        Logs = walOperation.Logs.Item2;
    }

    /// <summary>
    /// Constructs a <see cref="RaftRequestType.WriteOperationCompleted"/> request that
    /// carries the full <see cref="RaftWalCompletion"/> envelope so that the partition
    /// executor can validate partition, term, and log-range fencing metadata before
    /// advancing state.
    /// </summary>
    public RaftRequest(RaftRequestType type, RaftWalCompletion completion)
    {
        Type = type;
        payload = completion;
        Status = completion.Status;
    }

    /// <summary>
    /// Constructs a <see cref="RaftRequestType.RestoreLogsLoaded"/> maintenance request
    /// that carries the raw WAL logs loaded during Phase 1 of the nonblocking restore.
    /// The executor replays these on its own thread via
    /// <see cref="RaftPartitionStateMachine.CompleteRestoreAsync"/>.
    /// </summary>
    public RaftRequest(RaftRequestType type, IReadOnlyList<RaftLog> restoredLogs)
    {
        Type = type;
        payload = new RestoredLogsHolder(restoredLogs);
    }

    /// <summary>
    /// Constructs a <see cref="RaftRequestType.InstallSnapshot"/> request carrying the staged snapshot
    /// and its Rule-7 metadata for a follower-side install on the partition executor. <see cref="Term"/>
    /// is set to the leader's term and <see cref="CommitIndex"/> to the snapshot index so ordinary term/
    /// index fencing and diagnostics read consistently with other leader RPCs.
    /// </summary>
    public RaftRequest(RaftRequestType type, SnapshotInstallRequest snapshotInstall)
    {
        Type = type;
        payload = snapshotInstall;
        Term = snapshotInstall.LeaderTerm;
        CommitIndex = snapshotInstall.SnapshotIndex;
        Endpoint = snapshotInstall.LeaderEndpoint;
    }
}
