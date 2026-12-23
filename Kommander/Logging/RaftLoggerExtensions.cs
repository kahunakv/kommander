
using Kommander.Data;
using Kommander.System;
using Kommander.Time;
using Microsoft.Extensions.Logging;

namespace Kommander.Logging;

/// <summary>
/// Provides extension methods for logging various Raft-specific events in a high-performant way
/// in implementations of the <see cref="IRaft"/> interface using the <see cref="ILogger"/> framework.
/// </summary>
public static partial class RaftLoggerExtensions
{
    [LoggerMessage(Level = LogLevel.Information, Message = "[{LocalEndpoint}/{PartitionId}/{State}] WAL restored at #{NextId} in {ElapsedMs}ms")]
    public static partial void LogInfoWalRestored(this ILogger<IRaft> logger, string localEndpoint, int partitionId, RaftNodeState state, long nextId, long elapsedMs);

    [LoggerMessage(Level = LogLevel.Information, Message = "[{LocalEndpoint}/{PartitionId}/{State}] Voting concluded after {Elapsed}ms. No quorum available")]
    public static partial void LogInfoVotingConcluded(this ILogger<IRaft> logger, string localEndpoint, int partitionId, RaftNodeState state, double elapsed);

    [LoggerMessage(Level = LogLevel.Warning, Message = "[{LocalEndpoint}/{PartitionId}/{State}] Voted to become leader after {LastHeartbeat}ms. Term={CurrentTerm}")]
    public static partial void LogWarnVotedToBecomeLeader(this ILogger<IRaft> logger, string localEndpoint, int partitionId, RaftNodeState state, double lastHeartbeat, long currentTerm);

    [LoggerMessage(Level = LogLevel.Debug, Message = "[{LocalEndpoint}/{PartitionId}/{State}] Proposed logs {Timestamp} Logs={Logs}")]
    public static partial void LogDebugProposedLogs(this ILogger<IRaft> logger, string localEndpoint, int partitionId, RaftNodeState state, HLCTimestamp timestamp, string logs);

    [LoggerMessage(Level = LogLevel.Information, Message = "[{LocalEndpoint}/{PartitionId}/{State}] Proposed checkpoint logs {Timestamp} Logs={Logs}")]
    public static partial void LogInfoProposedCheckpointLogs(this ILogger<IRaft> logger, string localEndpoint, int partitionId, RaftNodeState state, HLCTimestamp timestamp, int logs);

    [LoggerMessage(Level = LogLevel.Trace, Message = "[{LocalEndpoint}/{PartitionId}/{State}] Successfully completed logs from {Endpoint} Timestamp={Timestamp} CommitedIndex={Index} Time={Elapsed}ms")]
    public static partial void LogTraceSuccessfullyCompletedLogs(this ILogger<IRaft> logger, string localEndpoint, int partitionId, RaftNodeState state, string endpoint, HLCTimestamp timestamp, long index, double elapsed);

    [LoggerMessage(Level = LogLevel.Information, Message = "[{LocalEndpoint}/{PartitionId}/{State}] Proposal partially completed at {Timestamp} Time={Elapsed}ms")]
    public static partial void LogInfoProposalPartiallyCompletedAt(this ILogger<IRaft> logger, string localEndpoint, int partitionId, RaftNodeState state, HLCTimestamp timestamp, double elapsed);

    [LoggerMessage(Level = LogLevel.Information, Message = "[{LocalEndpoint}/{PartitionId}/{State}] Proposal completed at {Timestamp} Time={Elapsed}ms")]
    public static partial void LogInfoProposalCompletedAt(this ILogger<IRaft> logger, string localEndpoint, int partitionId, RaftNodeState state, HLCTimestamp timestamp, double elapsed);

    [LoggerMessage(Level = LogLevel.Information, Message = "[{LocalEndpoint}/{PartitionId}/{State}] The voters changed while proposal {Timestamp} (first entry {FirstId}) was short of quorum: removed {Removed}, added {Added}; quorum of the current voters: {HasQuorum}")]
    public static partial void LogInfoProposalVotersChanged(this ILogger<IRaft> logger, string localEndpoint, int partitionId, RaftNodeState state, HLCTimestamp timestamp, long firstId, string removed, string added, bool hasQuorum);

    [LoggerMessage(Level = LogLevel.Debug, Message = "[{LocalEndpoint}/{PartitionId}/{State}] Committed proposal {Timestamp} Logs={Logs} Time={Elapsed}ms")]
    public static partial void LogDebugCommittedLogs(this ILogger<IRaft> logger, string localEndpoint, int partitionId, RaftNodeState state, HLCTimestamp timestamp, string logs, double elapsed);

    [LoggerMessage(Level = LogLevel.Debug, Message = "[{LocalEndpoint}/{PartitionId}/{State}] Rolled back proposal {Timestamp} Logs={Logs}")]
    public static partial void LogDebugRolledbackLogs(this ILogger<IRaft> logger, string localEndpoint, int partitionId, RaftNodeState state, HLCTimestamp timestamp, string logs);

    [LoggerMessage(Level = LogLevel.Information, Message = "[{LocalEndpoint}/{PartitionId}/{State}] Asked {Endpoint} for votes on Term={CurrentTerm}")]
    public static partial void LogInfoAskedForVotes(this ILogger<IRaft> logger, string localEndpoint, int partitionId, RaftNodeState state, string endpoint, long currentTerm);

    [LoggerMessage(Level = LogLevel.Information, Message = "[{LocalEndpoint}/{PartitionId}/{State}] Sending vote to {Endpoint} on Term={CurrentTerm}")]
    public static partial void LogInfoSendingVote(this ILogger<IRaft> logger, string localEndpoint, int partitionId, RaftNodeState state, string endpoint, long currentTerm);

    [LoggerMessage(Level = LogLevel.Warning, Message = "[{LocalEndpoint}/{PartitionId}/{State}] Could not persist hard state (Term={Term} VotedFor={VotedFor}) during {Action}; the WAL rejected the write. {Consequence}")]
    public static partial void LogWarnHardStateNotPersisted(this ILogger<IRaft> logger, string localEndpoint, int partitionId, RaftNodeState state, long term, string? votedFor, string action, string consequence);

    [LoggerMessage(Level = LogLevel.Debug, Message = "[{LocalEndpoint}/{PartitionId}/{State}] Received logs from leader {Endpoint} with Term={Term} Timestamp={Timestamp} Logs={Logs}")]
    public static partial void LogDebugReceivedLogs(this ILogger<IRaft> logger, string localEndpoint, int partitionId, RaftNodeState state, string endpoint, long term, HLCTimestamp timestamp, string logs);

    [LoggerMessage(Level = LogLevel.Debug, Message = "[{Endpoint}/{PartitionId}] Committed log #{Id}")]
    public static partial void LogDebugCommittedLogs(this ILogger<IRaft> logger, string endpoint, int partitionId, long id);

    [LoggerMessage(Level = LogLevel.Debug, Message = "[{Endpoint}/{PartitionId}] Proposed log #{Id}")]
    public static partial void LogDebugProposedLogs(this ILogger<IRaft> logger, string endpoint, int partitionId, long id);

    [LoggerMessage(Level = LogLevel.Debug, Message = "[{Endpoint}] Write of {Batch} took {Elapsed}ms")]
    public static partial void LogDebugWriteOf(this ILogger<IRaft> logger, string endpoint, int batch, long elapsed);

    // ── RaftPartitionStateMachine ─────────────────────────────────────────

    [LoggerMessage(Level = LogLevel.Debug, Message = "[{LocalEndpoint}/{PartitionId}/{State}] Suppressing election: roster role {Role}, voter of this partition={PartitionVoter}")]
    public static partial void LogDebugSuppressingElection(this ILogger<IRaft> logger, string localEndpoint, int partitionId, RaftNodeState state, ClusterMemberRole role, bool partitionVoter);

    [LoggerMessage(Level = LogLevel.Debug, Message = "[{LocalEndpoint}/{PartitionId}/{State}] Suppressing pre-vote: roster role {Role}, voter of this partition={PartitionVoter}")]
    public static partial void LogDebugSuppressingPreVote(this ILogger<IRaft> logger, string localEndpoint, int partitionId, RaftNodeState state, ClusterMemberRole role, bool partitionVoter);

    [LoggerMessage(Level = LogLevel.Warning, Message = "[{LocalEndpoint}/{PartitionId}/{State}] Election suppressed for {ElapsedMs}ms because node discovery has not reported yet (no peers known, InitialNodesDiscovered=false). The node stays a follower until UpdateNodes runs; check that JoinCluster was called and that discovery is reachable")]
    public static partial void LogWarnElectionSuppressedByDiscoveryGate(this ILogger<IRaft> logger, string localEndpoint, int partitionId, RaftNodeState state, long elapsedMs);

    [LoggerMessage(Level = LogLevel.Information, Message = "[{LocalEndpoint}/{PartitionId}/{State}] Starting pre-vote round for Term={PreVoteTerm}")]
    public static partial void LogInfoStartingPreVoteRound(this ILogger<IRaft> logger, string localEndpoint, int partitionId, RaftNodeState state, long preVoteTerm);

    [LoggerMessage(Level = LogLevel.Warning, Message = "[{LocalEndpoint}/{PartitionId}/{State}] Starting a snapshot transfer to {Endpoint} at index {Index}, triggered by {Trigger}: {Detail}. Repeats within the cooldown log at Debug; query IRaft.GetSnapshotStatuses while this persists")]
    public static partial void LogWarnStartingSnapshotTransfer(this ILogger<IRaft> logger, string localEndpoint, int partitionId, RaftNodeState state, string endpoint, long index, SnapshotTransferTrigger trigger, string detail);

    [LoggerMessage(Level = LogLevel.Debug, Message = "[{LocalEndpoint}/{PartitionId}/{State}] Starting another snapshot transfer to {Endpoint} at index {Index} (within the re-warn cooldown), triggered by {Trigger}: {Detail}")]
    public static partial void LogDebugStartingSnapshotTransfer(this ILogger<IRaft> logger, string localEndpoint, int partitionId, RaftNodeState state, string endpoint, long index, SnapshotTransferTrigger trigger, string detail);

    [LoggerMessage(Level = LogLevel.Critical, Message = "[{LocalEndpoint}/{PartitionId}/{State}] Same node id was found in the cluster {NodeId} {RemoteNodeId}")]
    public static partial void LogCritSameNodeId(this ILogger<IRaft> logger, string localEndpoint, int partitionId, RaftNodeState state, int nodeId, int remoteNodeId);

    [LoggerMessage(Level = LogLevel.Information, Message = "[{LocalEndpoint}/{PartitionId}/{State}] Received handshake from {Endpoint}/{RemoteNodeId}. WAL log at {Index}.")]
    public static partial void LogInfoReceivedHandshake(this ILogger<IRaft> logger, string localEndpoint, int partitionId, RaftNodeState state, string endpoint, int remoteNodeId, long index);

    [LoggerMessage(Level = LogLevel.Debug, Message = "[{LocalEndpoint}/{PartitionId}/{State}] Sending handshake to {Node} #{Number}")]
    public static partial void LogDebugSendingHandshake(this ILogger<IRaft> logger, string localEndpoint, int partitionId, RaftNodeState state, string node, int number);

    [LoggerMessage(Level = LogLevel.Debug, Message = "[{LocalEndpoint}/{PartitionId}/{State}] LogMismatch from {Endpoint}: backtracking nextIndex {CurrentNext} → {NextIndex} (followerMax={CommittedIndex})")]
    public static partial void LogDebugBacktrackingNextIndex(this ILogger<IRaft> logger, string localEndpoint, int partitionId, RaftNodeState state, string endpoint, long currentNext, long nextIndex, long committedIndex);

    [LoggerMessage(Level = LogLevel.Information, Message = "[{LocalEndpoint}/{PartitionId}/{State}] {Endpoint} rejected an append reporting a log through {ReportedMax}, below the progress recorded for it; its log shrank (restarted empty?), so the recorded progress is lowered and the next heartbeat re-ships from there")]
    public static partial void LogInfoRegressedFollowerFrontierLowered(this ILogger<IRaft> logger, string localEndpoint, int partitionId, RaftNodeState state, string endpoint, long reportedMax);

    [LoggerMessage(Level = LogLevel.Warning, Message = "[{LocalEndpoint}/{PartitionId}/{State}] {Endpoint} refused {Refusals} batches in a row anchored on entry {Anchor}, which this leader has compacted; it does not hold that entry in its committed prefix and no batch can repair it, so it is offered a snapshot")]
    public static partial void LogWarnCompactedAnchorRefused(this ILogger<IRaft> logger, string localEndpoint, int partitionId, RaftNodeState state, string endpoint, long anchor, int refusals);

    [LoggerMessage(Level = LogLevel.Debug, Message = "[{LocalEndpoint}/{PartitionId}/{State}] Log Matching rejection from {Endpoint}: prevLogIndex={PrevLogIndex} > localMaxLog={LocalMaxLog}")]
    public static partial void LogDebugLogMatchingFollowerBehind(this ILogger<IRaft> logger, string localEndpoint, int partitionId, RaftNodeState state, string endpoint, long prevLogIndex, long localMaxLog);

    [LoggerMessage(Level = LogLevel.Debug, Message = "[{LocalEndpoint}/{PartitionId}/{State}] Denying pre-vote to {Endpoint} Term={Term}: endpoint is not a committed voter")]
    public static partial void LogDebugDenyingPreVoteNotVoter(this ILogger<IRaft> logger, string localEndpoint, int partitionId, RaftNodeState state, string endpoint, long term);

    [LoggerMessage(Level = LogLevel.Debug, Message = "[{LocalEndpoint}/{PartitionId}/{State}] Denying pre-vote to {Endpoint} Term={Term}: we are the leader")]
    public static partial void LogDebugDenyingPreVoteWeAreLeader(this ILogger<IRaft> logger, string localEndpoint, int partitionId, RaftNodeState state, string endpoint, long term);

    [LoggerMessage(Level = LogLevel.Debug, Message = "[{LocalEndpoint}/{PartitionId}/{State}] Denying pre-vote to {Endpoint} Term={Term}: current leader {Leader} still fresh")]
    public static partial void LogDebugDenyingPreVoteLeaderFresh(this ILogger<IRaft> logger, string localEndpoint, int partitionId, RaftNodeState state, string endpoint, long term, string leader);

    [LoggerMessage(Level = LogLevel.Debug, Message = "[{LocalEndpoint}/{PartitionId}/{State}] Denying pre-vote to {Endpoint}: stale Term={Term} < CurrentTerm={CurrentTerm}")]
    public static partial void LogDebugDenyingPreVoteStaleTerm(this ILogger<IRaft> logger, string localEndpoint, int partitionId, RaftNodeState state, string endpoint, long term, long currentTerm);

    [LoggerMessage(Level = LogLevel.Debug, Message = "[{LocalEndpoint}/{PartitionId}/{State}] Denying pre-vote to {Endpoint} Term={Term}: outdated log RemoteMaxId={RemoteId} LocalMaxId={MaxId}")]
    public static partial void LogDebugDenyingPreVoteOutdatedLog(this ILogger<IRaft> logger, string localEndpoint, int partitionId, RaftNodeState state, string endpoint, long term, long remoteId, long maxId);

    [LoggerMessage(Level = LogLevel.Debug, Message = "[{LocalEndpoint}/{PartitionId}/{State}] Granting pre-vote to {Endpoint} Term={Term}")]
    public static partial void LogDebugGrantingPreVote(this ILogger<IRaft> logger, string localEndpoint, int partitionId, RaftNodeState state, string endpoint, long term);

    [LoggerMessage(Level = LogLevel.Debug, Message = "[{LocalEndpoint}/{PartitionId}/{State}] Denying vote to {Endpoint} Term={Term}: endpoint is not a committed voter")]
    public static partial void LogDebugDenyingVoteNotVoter(this ILogger<IRaft> logger, string localEndpoint, int partitionId, RaftNodeState state, string endpoint, long term);

    [LoggerMessage(Level = LogLevel.Information, Message = "[{LocalEndpoint}/{PartitionId}/{State}] Received request to vote from {Endpoint} but already voted in that Term={Term}. Ignoring...")]
    public static partial void LogInfoAlreadyVotedInTerm(this ILogger<IRaft> logger, string localEndpoint, int partitionId, RaftNodeState state, string endpoint, long term);

    [LoggerMessage(Level = LogLevel.Information, Message = "[{LocalEndpoint}/{PartitionId}/{State}] Received request to vote from {Endpoint} but we're candidate or leader on the same Term={Term}. Ignoring...")]
    public static partial void LogInfoCandidateOrLeaderSameTerm(this ILogger<IRaft> logger, string localEndpoint, int partitionId, RaftNodeState state, string endpoint, long term);

    [LoggerMessage(Level = LogLevel.Information, Message = "[{LocalEndpoint}/{PartitionId}/{State}] Received request to vote on previous term from {Endpoint} Term={Term}. Ignoring...")]
    public static partial void LogInfoVoteOnPreviousTerm(this ILogger<IRaft> logger, string localEndpoint, int partitionId, RaftNodeState state, string endpoint, long term);

    [LoggerMessage(Level = LogLevel.Information, Message = "[{LocalEndpoint}/{PartitionId}/{State}] Stepping down: RequestVote from {Endpoint} carries higher Term={VoteTerm} > CurrentTerm={CurrentTerm}.")]
    public static partial void LogInfoSteppingDownOnHigherVoteTerm(this ILogger<IRaft> logger, string localEndpoint, int partitionId, RaftNodeState state, string endpoint, long voteTerm, long currentTerm);

    [LoggerMessage(Level = LogLevel.Information, Message = "[{LocalEndpoint}/{PartitionId}/{State}] Received request to vote from {Endpoint} but we already voted for {ExpectedLeader}. Ignoring...")]
    public static partial void LogInfoAlreadyVotedForOther(this ILogger<IRaft> logger, string localEndpoint, int partitionId, RaftNodeState state, string endpoint, string expectedLeader);

    [LoggerMessage(Level = LogLevel.Information, Message = "[{LocalEndpoint}/{PartitionId}/{State}] Received request to vote on outdated log from {Endpoint} RemoteMaxId={RemoteId} LocalMaxId={MaxId}. Ignoring...")]
    public static partial void LogInfoVoteOutdatedLog(this ILogger<IRaft> logger, string localEndpoint, int partitionId, RaftNodeState state, string endpoint, long remoteId, long maxId);

    [LoggerMessage(Level = LogLevel.Debug, Message = "[{LocalEndpoint}/{PartitionId}/{State}] Ignoring {PreVote}vote grant from {Endpoint} Term={Term}: endpoint is not a committed voter")]
    public static partial void LogDebugIgnoringVoteGrantNotVoter(this ILogger<IRaft> logger, string localEndpoint, int partitionId, RaftNodeState state, string preVote, string endpoint, long term);

    [LoggerMessage(Level = LogLevel.Debug, Message = "[{LocalEndpoint}/{PartitionId}/{State}] Ignoring pre-vote grant from {Endpoint} Term={Term}: no matching open round (phase={Phase} preVoteTerm={PreVoteTerm})")]
    public static partial void LogDebugIgnoringPreVoteGrantNoRound(this ILogger<IRaft> logger, string localEndpoint, int partitionId, RaftNodeState state, string endpoint, long term, RaftElectionPhase phase, long preVoteTerm);

    [LoggerMessage(Level = LogLevel.Information, Message = "[{LocalEndpoint}/{PartitionId}/{State}] Received pre-vote from {Endpoint} Term={Term} PreVotes={PreVotes} Quorum={Quorum}/{Total}")]
    public static partial void LogInfoReceivedPreVote(this ILogger<IRaft> logger, string localEndpoint, int partitionId, RaftNodeState state, string endpoint, long term, int preVotes, int quorum, int total);

    [LoggerMessage(Level = LogLevel.Information, Message = "[{LocalEndpoint}/{PartitionId}/{State}] Received vote from {Node} but we didn't ask for it Term={Term}. Ignoring...")]
    public static partial void LogInfoReceivedUnsolicitedVote(this ILogger<IRaft> logger, string localEndpoint, int partitionId, RaftNodeState state, string node, long term);

    [LoggerMessage(Level = LogLevel.Information, Message = "[{LocalEndpoint}/{PartitionId}/{State}] Received vote from {Node} but already declared as leader Term={Term}. Ignoring...")]
    public static partial void LogInfoReceivedVoteAlreadyLeader(this ILogger<IRaft> logger, string localEndpoint, int partitionId, RaftNodeState state, string node, long term);

    [LoggerMessage(Level = LogLevel.Information, Message = "[{LocalEndpoint}/{PartitionId}/{State}] Received vote from {Endpoint} Term={Term} Votes={Votes} Quorum={Quorum}/{Total} RemoteCommitId={CommitId} Local={LocalCommitId}")]
    public static partial void LogInfoReceivedVote(this ILogger<IRaft> logger, string localEndpoint, int partitionId, RaftNodeState state, string endpoint, long term, int votes, int quorum, int total, long commitId, long localCommitId);

    [LoggerMessage(Level = LogLevel.Warning, Message = "[{LocalEndpoint}/{PartitionId}/{State}] Received vote from {Endpoint} Term={Term} but the granter's log (LastLogTerm={RemoteLastLogTerm}, MaxLogId={RemoteMaxLogId}) is ahead of ours (LastLogTerm={LocalLastLogTerm}, MaxLogId={LocalMaxLogId}) by Raft §5.4.1. Ignoring...")]
    public static partial void LogWarnVoteGrantFromFresherLog(this ILogger<IRaft> logger, string localEndpoint, int partitionId, RaftNodeState state, string endpoint, long term, long remoteLastLogTerm, long remoteMaxLogId, long localLastLogTerm, long localMaxLogId);

    [LoggerMessage(Level = LogLevel.Information, Message = "[{LocalEndpoint}/{PartitionId}/{State}] Granting vote to {Endpoint} Term={Term}: no leader heard since the previous grant ({Streak} consecutive fruitless grants, first {SinceFirstMs:F0} ms ago) — leaving the candidacy cooldown anchored so this node can campaign if the candidate keeps failing")]
    public static partial void LogInfoRepeatGrantKeepsCooldownAnchor(this ILogger<IRaft> logger, string localEndpoint, int partitionId, RaftNodeState state, string endpoint, long term, int streak, double sinceFirstMs);

    [LoggerMessage(Level = LogLevel.Debug, Message = "[{LocalEndpoint}/{PartitionId}/{State}] Recent-vote cooldown released: a leader was heard after the cooldown was armed ({SinceAnchorMs:F0} ms ago; last leader contact {SinceContactMs:F0} ms ago), so the election timer governs candidacy")]
    public static partial void LogDebugRecentVoteCooldownReleasedByLeaderContact(this ILogger<IRaft> logger, string localEndpoint, int partitionId, RaftNodeState state, double sinceAnchorMs, double sinceContactMs);

    [LoggerMessage(Level = LogLevel.Information, Message = "[{LocalEndpoint}/{PartitionId}/{State}] Received vote from {Endpoint} and proclamed leader in {Elapsed}ms Term={Term} Votes={Votes} Quorum={Quorum}/{Total} RemoteCommitId={CommitId} Local={LocalCommitId}")]
    public static partial void LogInfoReceivedVoteProclaimedLeader(this ILogger<IRaft> logger, string localEndpoint, int partitionId, RaftNodeState state, string endpoint, double elapsed, long term, int votes, int quorum, int total, long commitId, long localCommitId);

    [LoggerMessage(Level = LogLevel.Information, Message = "[{LocalEndpoint}/{PartitionId}/{State}] Leader is now {Endpoint} LeaderTerm={Term}")]
    public static partial void LogInfoLeaderIsNow(this ILogger<IRaft> logger, string localEndpoint, int partitionId, RaftNodeState state, string endpoint, long term);

    [LoggerMessage(Level = LogLevel.Debug, Message = "[{LocalEndpoint}/{PartitionId}/{State}] Backfilling {Count} entries to {Endpoint} from={From} prevLogIndex={PrevLogIndex} leaderCommitted={LeaderCommitted}")]
    public static partial void LogDebugBackfilling(this ILogger<IRaft> logger, string localEndpoint, int partitionId, RaftNodeState state, int count, string endpoint, long from, long prevLogIndex, long leaderCommitted);

    [LoggerMessage(Level = LogLevel.Information, Message = "[{LocalEndpoint}/{PartitionId}/{State}] Proposal {Timestamp} doesn't have auto-commit")]
    public static partial void LogInfoProposalNoAutoCommit(this ILogger<IRaft> logger, string localEndpoint, int partitionId, RaftNodeState state, HLCTimestamp timestamp);

    [LoggerMessage(Level = LogLevel.Warning, Message = "[{LocalEndpoint}/{PartitionId}/{State}] Snapshot installed on {Endpoint} at index {Index} ({Chunks} chunk(s)) — the follower is seeded and the leader's replication cursors advance to the boundary")]
    public static partial void LogWarnSnapshotInstalled(this ILogger<IRaft> logger, string localEndpoint, int partitionId, RaftNodeState state, string endpoint, long index, int chunks);

    [LoggerMessage(Level = LogLevel.Information, Message = "[{LocalEndpoint}/{PartitionId}] Refused {Count} entry-carrying append(s) from the leader while the snapshot install at index {Index} held the partition executor for {ElapsedMs} ms; none was queued, the leader paused its sends and resumes from the installed boundary")]
    public static partial void LogInfoAppendsRefusedDuringInstall(this ILogger<IRaft> logger, string localEndpoint, int partitionId, long index, long count, long elapsedMs);

    [LoggerMessage(Level = LogLevel.Debug, Message = "[{LocalEndpoint}/{PartitionId}/{State}] Skipping entry-carrying send to {Endpoint}: a snapshot transfer to it is in flight (seeding at index {Index}); entries resume from the installed boundary")]
    public static partial void LogDebugSendSkippedForSeedingPeer(this ILogger<IRaft> logger, string localEndpoint, int partitionId, RaftNodeState state, string endpoint, long index);

    [LoggerMessage(Level = LogLevel.Information, Message = "[{LocalEndpoint}/{PartitionId}/{State}] Retention budget raised to {Budget} entries so the log is kept from index {Hold} for a peer being seeded by snapshot or catching up from its install (rate budget {RateBudget})")]
    public static partial void LogInfoSeededPeerRetentionHold(this ILogger<IRaft> logger, string localEndpoint, int partitionId, RaftNodeState state, long budget, long hold, long rateBudget);

    [LoggerMessage(Level = LogLevel.Warning, Message = "[{LocalEndpoint}/{PartitionId}/{State}] The snapshot install at index {Index} on {Endpoint} has read no further into its staged snapshot for {Seconds:0.##} s (SnapshotTransferStepTimeout; {Progress} bytes read) but the follower reports it still running; this transfer keeps waiting for it and retention keeps holding from its boundary")]
    public static partial void LogWarnInstallStillRunningPastStepTimeout(this ILogger<IRaft> logger, string localEndpoint, int partitionId, RaftNodeState state, string endpoint, long index, double seconds, long progress);

    [LoggerMessage(Level = LogLevel.Information, Message = "[{LocalEndpoint}/{PartitionId}/{State}] Inherited a live-replica retention budget of {Budget} entries from the previous leader; it holds until this leader's own commit history covers the window")]
    public static partial void LogInfoInheritedRetentionBudget(this ILogger<IRaft> logger, string localEndpoint, int partitionId, RaftNodeState state, long budget);

    [LoggerMessage(Level = LogLevel.Debug, Message = "[{LocalEndpoint}/{PartitionId}/{State}] Snapshot installed on {Endpoint} at index {Index} ({Chunks} chunk(s)) (within the re-warn cooldown)")]
    public static partial void LogDebugSnapshotInstalled(this ILogger<IRaft> logger, string localEndpoint, int partitionId, RaftNodeState state, string endpoint, long index, int chunks);

    [LoggerMessage(Level = LogLevel.Warning, Message = "[{LocalEndpoint}/{PartitionId}/{State}] Snapshot for {Endpoint} at index {Index} ({Chunks} chunk(s)) was skipped by the receiver as already covered — nothing was imported there; the leader's replication cursors advance to the boundary")]
    public static partial void LogWarnSnapshotSkippedAlreadyCovered(this ILogger<IRaft> logger, string localEndpoint, int partitionId, RaftNodeState state, string endpoint, long index, int chunks);

    [LoggerMessage(Level = LogLevel.Debug, Message = "[{LocalEndpoint}/{PartitionId}/{State}] Snapshot for {Endpoint} at index {Index} ({Chunks} chunk(s)) skipped by the receiver as already covered (within the re-warn cooldown)")]
    public static partial void LogDebugSnapshotSkippedAlreadyCovered(this ILogger<IRaft> logger, string localEndpoint, int partitionId, RaftNodeState state, string endpoint, long index, int chunks);

    [LoggerMessage(Level = LogLevel.Warning, Message = "[{LocalEndpoint}/{PartitionId}/{State}] Refusing non-contiguous backfill batch for {Endpoint}: anchored at {From} but the first committed entry available is {FirstId} — no committed entry exists at the anchor (the run below it is uncommitted, or it was compacted away; LastCheckpoint={LastCheckpoint} tells which). Repeats log at Debug; query IRaft.GetBackfillStatuses while this persists")]
    public static partial void LogWarnBackfillNonContiguous(this ILogger<IRaft> logger, string localEndpoint, int partitionId, RaftNodeState state, string endpoint, long from, long firstId, long lastCheckpoint);

    [LoggerMessage(Level = LogLevel.Debug, Message = "[{LocalEndpoint}/{PartitionId}/{State}] Still refusing non-contiguous backfill batch for {Endpoint} anchored at {From} (first available {FirstId}, occurrence {Occurrences})")]
    public static partial void LogDebugBackfillNonContiguousRepeat(this ILogger<IRaft> logger, string localEndpoint, int partitionId, RaftNodeState state, string endpoint, long from, long firstId, int occurrences);

    [LoggerMessage(Level = LogLevel.Information, Message = "[{LocalEndpoint}/{PartitionId}/{State}] Non-contiguous backfill for {Endpoint} cleared after {Occurrences} refusal(s) anchored at {From} (first available {FirstId}): {Reason}")]
    public static partial void LogInfoBackfillNonContiguousCleared(this ILogger<IRaft> logger, string localEndpoint, int partitionId, RaftNodeState state, string endpoint, long from, long firstId, int occurrences, string reason);

    [LoggerMessage(Level = LogLevel.Debug, Message = "[{LocalEndpoint}/{PartitionId}/{State}] Refusing non-contiguous backfill batch for {Endpoint} again: anchored at {From}, first committed entry available {FirstId} (LastCheckpoint={LastCheckpoint}) — this condition was already reported at Warning inside the re-warn window, so this re-open logs at Debug")]
    public static partial void LogDebugBackfillNonContiguousReopened(this ILogger<IRaft> logger, string localEndpoint, int partitionId, RaftNodeState state, string endpoint, long from, long firstId, long lastCheckpoint);

    // ── RaftWriteAhead ────────────────────────────────────────────────────

    [LoggerMessage(Level = LogLevel.Information, Message = "[{Endpoint}/{Partition}] Recovered {LogsCount} logs")]
    public static partial void LogInfoRecoveredLogs(this ILogger<IRaft> logger, string endpoint, int partition, int logsCount);

    [LoggerMessage(Level = LogLevel.Debug, Message = "[{Endpoint}/{Partition}] Rolledback log #{Id}")]
    public static partial void LogDebugRolledbackLog(this ILogger<IRaft> logger, string endpoint, int partition, long id);

    [LoggerMessage(Level = LogLevel.Debug, Message = "[{Endpoint}/{Partition}] Proposed checkpoint log #{Id}")]
    public static partial void LogDebugProposedCheckpointLog(this ILogger<IRaft> logger, string endpoint, int partition, long id);

    [LoggerMessage(Level = LogLevel.Debug, Message = "[{Endpoint}/{Partition}] Rolled back checkpoint log #{Id}")]
    public static partial void LogDebugRolledBackCheckpointLog(this ILogger<IRaft> logger, string endpoint, int partition, long id);

    [LoggerMessage(Level = LogLevel.Debug, Message = "[{Endpoint}/{Partition}] Committed checkpoint log #{Id}")]
    public static partial void LogDebugCommittedCheckpointLog(this ILogger<IRaft> logger, string endpoint, int partition, long id);

    [LoggerMessage(Level = LogLevel.Information, Message = "[{Endpoint}/{Partition}] Compaction process started LastCheckpoint={LastCheckpoint}")]
    public static partial void LogInfoCompactionStarted(this ILogger<IRaft> logger, string endpoint, int partition, long lastCheckpoint);

    [LoggerMessage(Level = LogLevel.Debug, Message = "[{Endpoint}/{Partition}] Compaction pass skipped: no checkpoint yet (LastCheckpoint={LastCheckpoint}) — the truncation floor is the last checkpoint, so nothing can be removed until the application calls ReplicateCheckpoint")]
    public static partial void LogDebugCompactionSkippedNoCheckpoint(this ILogger<IRaft> logger, string endpoint, int partition, long lastCheckpoint);

    [LoggerMessage(Level = LogLevel.Information, Message = "[{Endpoint}/{Partition}] Compaction is running but has never had a checkpoint to compact to: CompactEveryOperations only schedules passes, the floor advances only when the application calls ReplicateCheckpoint (or a snapshot is installed). The WAL will grow until then. This is logged once per partition")]
    public static partial void LogInfoCompactionAwaitingFirstCheckpoint(this ILogger<IRaft> logger, string endpoint, int partition);

    [LoggerMessage(Level = LogLevel.Debug, Message = "[{Endpoint}/{Partition}] Compaction pass skipped: effective floor {EffectiveFloor} is not positive, contributed by {FloorSource} (LastCheckpoint={LastCheckpoint} MinRetainIndex={MinRetainIndex} HoldFloor={HoldFloor} DurabilityFloor={DurabilityFloor})")]
    public static partial void LogDebugCompactionSkippedFloorNotPositive(this ILogger<IRaft> logger, string endpoint, int partition, long effectiveFloor, string floorSource, long lastCheckpoint, long minRetainIndex, long holdFloor, long durabilityFloor);

    [LoggerMessage(Level = LogLevel.Trace, Message = "[{Endpoint}/{Partition}] Compaction trigger skipped: a pass is already in flight")]
    public static partial void LogTraceCompactionAlreadyInFlight(this ILogger<IRaft> logger, string endpoint, int partition);

    [LoggerMessage(Level = LogLevel.Information, Message = "[{Endpoint}/{Partition}] Compaction finished Removed={RemovedTotal} LastCheckpoint={LastCheckpoint}")]
    public static partial void LogInfoCompactionFinished(this ILogger<IRaft> logger, string endpoint, int partition, int removedTotal, long lastCheckpoint);

    [LoggerMessage(Level = LogLevel.Information, Message = "[{Endpoint}/{Partition}] Restore replay widened by application-durability floor: ReplayFloor={ReplayFloor} LastCheckpoint={LastCheckpoint}")]
    public static partial void LogInfoRestoreWidenedByDurabilityFloor(this ILogger<IRaft> logger, string endpoint, int partition, long replayFloor, long lastCheckpoint);

    [LoggerMessage(Level = LogLevel.Warning, Message = "[{Endpoint}/{Partition}] Restore reconstructed a commit frontier of {ReconstructedFrontier} below the durable checkpoint {LastCheckpoint} (checkpoint log entry absent from the restore read); seeding the frontier from the checkpoint so this node does not advertise a near-zero frontier")]
    public static partial void LogWarnRestoreFrontierBelowCheckpoint(this ILogger<IRaft> logger, string endpoint, int partition, long reconstructedFrontier, long lastCheckpoint);

    [LoggerMessage(Level = LogLevel.Warning, Message = "[{Endpoint}/{Partition}] Compaction clamped by application-durability floor: DurablyApplied={DurablyApplied} LastCheckpoint={LastCheckpoint} Lag={Lag} — the application flusher is behind the Raft log; WAL retention grows until it catches up (further clamped passes are summarized every {ReportIntervalSeconds}s)")]
    public static partial void LogWarnCompactionClampedByDurabilityFloor(this ILogger<IRaft> logger, string endpoint, int partition, long durablyApplied, long lastCheckpoint, long lag, long reportIntervalSeconds);

    [LoggerMessage(Level = LogLevel.Warning, Message = "[{Endpoint}/{Partition}] Compaction blocked by application-durability floor: DurablyApplied={DurablyApplied} LastCheckpoint={LastCheckpoint} Lag={Lag} — floor has not moved for {FloorUnchangedSeconds}s ({ClampedPasses} clamped passes); application flusher may be stalled; WAL will grow until the floor advances")]
    public static partial void LogWarnCompactionBlockedByDurabilityFloor(this ILogger<IRaft> logger, string endpoint, int partition, long durablyApplied, long lastCheckpoint, long lag, long floorUnchangedSeconds, int clampedPasses);

    [LoggerMessage(Level = LogLevel.Warning, Message = "[{Endpoint}/{Partition}] Compaction still {State} by application-durability floor: DurablyApplied={DurablyApplied} LastCheckpoint={LastCheckpoint} Lag={Lag} — floor advanced {FloorAdvance} entries over {PassesSinceLastReport} clamped passes since the previous report ({ClampedPasses} passes, {StreakSeconds}s in this streak)")]
    public static partial void LogWarnCompactionStillClampedByDurabilityFloor(this ILogger<IRaft> logger, string endpoint, int partition, string state, long durablyApplied, long lastCheckpoint, long lag, long floorAdvance, int passesSinceLastReport, int clampedPasses, long streakSeconds);

    [LoggerMessage(Level = LogLevel.Information, Message = "[{Endpoint}/{Partition}] Compaction no longer clamped by application-durability floor after {ClampedPasses} clamped passes over {StreakSeconds}s: DurablyApplied={DurablyApplied} LastCheckpoint={LastCheckpoint} Removed={RemovedTotal}")]
    public static partial void LogInfoCompactionDurabilityClampCleared(this ILogger<IRaft> logger, string endpoint, int partition, int clampedPasses, long streakSeconds, long durablyApplied, long lastCheckpoint, int removedTotal);

    [LoggerMessage(Level = LogLevel.Information, Message = "[{Endpoint}/{Partition}] Restore replay narrowed by soft checkpoint (application-durability floor above the last checkpoint): SoftFloor={SoftFloor} LastCheckpoint={LastCheckpoint} — replaying only the {TailCount} entries above the floor")]
    public static partial void LogInfoRestoreNarrowedBySoftFloor(this ILogger<IRaft> logger, string endpoint, int partition, long softFloor, long lastCheckpoint, int tailCount);

    [LoggerMessage(Level = LogLevel.Warning, Message = "[{Endpoint}/{Partition}] Application-durability floor {SoftFloor} is above the last checkpoint {LastCheckpoint} but the WAL holds no entry at the floor; falling back to the full checkpoint-anchored restore read (already-applied committed entries are still not redelivered)")]
    public static partial void LogWarnRestoreSoftFloorEntryMissing(this ILogger<IRaft> logger, string endpoint, int partition, long softFloor, long lastCheckpoint);

    [LoggerMessage(Level = LogLevel.Warning, Message = "[{Endpoint}/{Partition}] Restore HLC floor fallback: the newest restored entry timestamp {RestoredMaxL} is below the observation that wrote the persisted HLC floor {FloorL} (the log is empty, holds only a snapshot boundary, or its newest entries were truncated or lost); merging the persisted floor, so the node clock can run up to {SlackMs} ms ahead of real time until physical time catches up")]
    public static partial void LogWarnRestoreHlcFloorFallback(this ILogger<IRaft> logger, string endpoint, int partition, long restoredMaxL, long floorL, long slackMs);

    [LoggerMessage(Level = LogLevel.Information, Message = "[{Endpoint}/{Partition}] Restore skipped redelivery of {SkippedCount} committed entries at or below the application-durability floor {DeliveryFloor} (durably applied by the application)")]
    public static partial void LogInfoRestoreSkippedBelowSoftFloor(this ILogger<IRaft> logger, string endpoint, int partition, long skippedCount, long deliveryFloor);

    // ── RaftManager ───────────────────────────────────────────────────────

    [LoggerMessage(Level = LogLevel.Debug, Message = "SystemLogRestored: skipping entry on system partition (LogType={LogType}, DataNull={DataNull}) — non-system types are routed to consumer callbacks upstream")]
    public static partial void LogDebugSystemLogRestoredSkip(this ILogger<IRaft> logger, string? logType, bool dataNull);

    [LoggerMessage(Level = LogLevel.Debug, Message = "SystemReplicationReceived: skipping entry on system partition (LogType={LogType}, DataNull={DataNull}) — non-system types are routed to consumer callbacks upstream")]
    public static partial void LogDebugSystemReplicationReceivedSkip(this ILogger<IRaft> logger, string? logType, bool dataNull);

    [LoggerMessage(Level = LogLevel.Information, Message = "JoinCluster: admitted as Learner at roster version {Version}")]
    public static partial void LogInfoJoinClusterAdmittedAsLearner(this ILogger<IRaft> logger, long version);

    [LoggerMessage(Level = LogLevel.Information, Message = "[{Endpoint}] ReceiveInstallSnapshot: partition={PartitionId} installed snapshot at index={Index}")]
    public static partial void LogInfoReceiveInstallSnapshot(this ILogger<IRaft> logger, string endpoint, int partitionId, long index);

    [LoggerMessage(Level = LogLevel.Warning, Message = "[{Endpoint}/{PartitionId}/{State}] InstallSnapshot at index {Index} skipped as already covered — nothing imported. Rule: {Rule}. Applied cursor {Applied}, installed boundary {Boundary}, contiguous presence frontier {Present} (-1 = not tracked), commit frontier {Committed}")]
    public static partial void LogWarnReceiveInstallSnapshotSkipped(this ILogger<IRaft> logger, string endpoint, int partitionId, RaftNodeState state, long index, string rule, long applied, long boundary, long present, long committed);

    [LoggerMessage(Level = LogLevel.Error, Message = "[{Endpoint}/{PartitionId}/{State}] InstallSnapshot at index {Index} skipped as already covered while this node's contiguous presence frontier {Present} sits below the index: the application applied through {Applied}, so an import would rewind it, but the log under the cursor has a hole. Installed boundary {Boundary}, commit frontier {Committed}. The skip is answered so the sender does not export again; the leader's backfill repairs the hole, and the presence-gap candidacy deferral and the promotion hole gate stand until it does")]
    public static partial void LogErrorReceiveInstallSnapshotSkippedOverHole(this ILogger<IRaft> logger, string endpoint, int partitionId, RaftNodeState state, long index, long present, long applied, long boundary, long committed);

    [LoggerMessage(Level = LogLevel.Information, Message = "ReceiveGossip: self was Suspect in gossip; refuting with incarnation {Inc}")]
    public static partial void LogInfoReceiveGossipRefuting(this ILogger<IRaft> logger, long inc);

    [LoggerMessage(Level = LogLevel.Debug, Message = "GossipAsync: failed to contact {Peer}: {Message}")]
    public static partial void LogDebugGossipAsyncFailed(this ILogger<IRaft> logger, string peer, string message);

    [LoggerMessage(Level = LogLevel.Information, Message = "LeaveCluster: leave permanently rejected by hint {Hint}; proceeding to stop.")]
    public static partial void LogInfoLeaveClusterRejectedByHint(this ILogger<IRaft> logger, string hint);

    [LoggerMessage(Level = LogLevel.Information, Message = "LeaveCluster: P0 leader unknown after {Polls} polls; proceeding to stop.")]
    public static partial void LogInfoLeaveClusterLeaderUnknown(this ILogger<IRaft> logger, int polls);

    // ── RaftSystemCoordinator ─────────────────────────────────────────────

    [LoggerMessage(Level = LogLevel.Information, Message = "Restored system configuration: {Key}")]
    public static partial void LogInfoRestoredSystemConfiguration(this ILogger<IRaft> logger, string key);

    [LoggerMessage(Level = LogLevel.Information, Message = "Replicated system configuration: {Key}")]
    public static partial void LogInfoReplicatedSystemConfiguration(this ILogger<IRaft> logger, string key);

    [LoggerMessage(Level = LogLevel.Information, Message = "InitializePartitions: Re-enqueuing MergePartitionCommit for stuck Draining partition {Src} → survivor {Surv}")]
    public static partial void LogInfoReEnqueuingMergePartitionCommit(this ILogger<IRaft> logger, int src, int surv);

    [LoggerMessage(Level = LogLevel.Information, Message = "Successfully replicated initial partitions {Status} {LogIndex}")]
    public static partial void LogInfoSuccessfullyReplicatedInitialPartitions(this ILogger<IRaft> logger, RaftOperationStatus status, long logIndex);

    [LoggerMessage(Level = LogLevel.Information, Message = "TrySplitPartition: Phase 1 committed for partition {Partition}")]
    public static partial void LogInfoSplitPartitionPhase1Committed(this ILogger<IRaft> logger, int partition);

    [LoggerMessage(Level = LogLevel.Information, Message = "TrySplitPartition: Snapshot transfer complete — source={Src} snapshotIndex={Idx}, target={Tgt} checkpoint committed")]
    public static partial void LogInfoSplitPartitionSnapshotTransferComplete(this ILogger<IRaft> logger, int src, long idx, int tgt);

    [LoggerMessage(Level = LogLevel.Information, Message = "TrySplitPartitionCommit: Phase 2 committed for partition {Partition}")]
    public static partial void LogInfoSplitPartitionCommitPhase2Committed(this ILogger<IRaft> logger, int partition);

    [LoggerMessage(Level = LogLevel.Information, Message = "TryMergePartitions: Phase 1 committed — source {Src} is Draining")]
    public static partial void LogInfoMergePartitionsPhase1Committed(this ILogger<IRaft> logger, int src);

    [LoggerMessage(Level = LogLevel.Information, Message = "TryMergePartitionCommit: Phase 2 committed — source {Src} removed, survivor {Surv} expanded")]
    public static partial void LogInfoMergePartitionCommitPhase2Committed(this ILogger<IRaft> logger, int src, int surv);

    [LoggerMessage(Level = LogLevel.Information, Message = "TryCreatePartition: Partition {Id} already active at generation {Gen}")]
    public static partial void LogInfoCreatePartitionAlreadyActive(this ILogger<IRaft> logger, int id, long gen);

    [LoggerMessage(Level = LogLevel.Information, Message = "TryRemovePartition: Partition {Id} already removed")]
    public static partial void LogInfoRemovePartitionAlreadyRemoved(this ILogger<IRaft> logger, int id);

    [LoggerMessage(Level = LogLevel.Information, Message = "TryRemovePartition: Partition {Id} removed and WAL reclaimed")]
    public static partial void LogInfoRemovePartitionReclaimedWal(this ILogger<IRaft> logger, int id);

    [LoggerMessage(Level = LogLevel.Information, Message = "[RaftSystemCoordinator] Seeded initial membership roster with {Count} voter(s)")]
    public static partial void LogInfoSeededInitialMembership(this ILogger<IRaft> logger, int count);

    [LoggerMessage(Level = LogLevel.Debug, Message = "Gossip: updating local cache from v{Old} to v{New} via peer push")]
    public static partial void LogDebugGossipUpdatingCache(this ILogger<IRaft> logger, long old, long @new);

    [LoggerMessage(Level = LogLevel.Information, Message = "[RaftSystemCoordinator] Promoting Learner {Endpoint} to Voter (stable for {Duration:g})")]
    public static partial void LogInfoPromotingLearnerToVoter(this ILogger<IRaft> logger, string endpoint, TimeSpan duration);

    [LoggerMessage(Level = LogLevel.Information, Message = "TryAddMember: Endpoint {Endpoint} is already in the roster; treating as idempotent success at version {Version}")]
    public static partial void LogInfoAddMemberAlreadyInRoster(this ILogger<IRaft> logger, string endpoint, long version);

    [LoggerMessage(Level = LogLevel.Information, Message = "TryAddMember: Adding {Endpoint} as Learner at version {Version}")]
    public static partial void LogInfoAddMemberAddingLearner(this ILogger<IRaft> logger, string endpoint, long version);

    [LoggerMessage(Level = LogLevel.Warning, Message = "TryPromoteMember: Promoting {Endpoint} to Voter at version {Version}; the roster holds {Voters} voter(s) once this commits")]
    public static partial void LogWarnPromoteMemberToVoter(this ILogger<IRaft> logger, string endpoint, long version, int voters);

    [LoggerMessage(Level = LogLevel.Warning, Message = "[RaftSystemCoordinator] Committed roster v{Version} holds {Voters} voter(s) and {Learners} learner(s); {Evicted} evicted member(s) not admitted again: {Endpoints}. Until they rejoin and are promoted, the cluster tolerates fewer failures than it was sized for")]
    public static partial void LogWarnRosterShortOfEvictedMembers(this ILogger<IRaft> logger, long version, int voters, int learners, int evicted, string endpoints);

    [LoggerMessage(Level = LogLevel.Information, Message = "TryRemoveMember: Endpoint {Endpoint} is not in the roster; treating as idempotent success at version {Version}")]
    public static partial void LogInfoRemoveMemberNotInRoster(this ILogger<IRaft> logger, string endpoint, long version);

    [LoggerMessage(Level = LogLevel.Information, Message = "TryRemoveMember: Removing {Endpoint} at version {Version} ({Reason})")]
    public static partial void LogInfoRemoveMember(this ILogger<IRaft> logger, string endpoint, long version, Kommander.System.ClusterDepartureReason reason);

    [LoggerMessage(Level = LogLevel.Information, Message = "TrySetMemberRole: {Endpoint} {FromRole} -> {ToRole} at version {Version}")]
    public static partial void LogInfoSetMemberRole(this ILogger<IRaft> logger, string endpoint, Kommander.System.ClusterMemberRole fromRole, Kommander.System.ClusterMemberRole toRole, long version);

    // ── Replica placement ─────────────────────────────────────────────────

    [LoggerMessage(Level = LogLevel.Information, Message = "[{Local}] AddReplica: partition {Id} += {Endpoint} (Learner), generation {Generation}")]
    public static partial void LogInfoAddReplica(this ILogger<IRaft> logger, string local, int id, string endpoint, long generation);

    [LoggerMessage(Level = LogLevel.Information, Message = "[{Local}] PromoteReplica: partition {Id} {Endpoint} Learner -> Voter, generation {Generation}")]
    public static partial void LogInfoPromoteReplica(this ILogger<IRaft> logger, string local, int id, string endpoint, long generation);

    [LoggerMessage(Level = LogLevel.Information, Message = "[{Local}] RemoveReplica: partition {Id} {Endpoint} -> Removing, generation {Generation}")]
    public static partial void LogInfoRemoveReplicaMarking(this ILogger<IRaft> logger, string local, int id, string endpoint, long generation);

    [LoggerMessage(Level = LogLevel.Information, Message = "[{Local}] RemoveReplica: partition {Id} -= {Endpoint}, generation {Generation}")]
    public static partial void LogInfoRemoveReplicaDropped(this ILogger<IRaft> logger, string local, int id, string endpoint, long generation);

    [LoggerMessage(Level = LogLevel.Information, Message = "[{Local}] RemoveReplica: partition {Id} is led by {Endpoint}; handing leadership to {Successor} before the removal")]
    public static partial void LogInfoRemoveReplicaHandOff(this ILogger<IRaft> logger, string local, int id, string endpoint, string successor);

    [LoggerMessage(Level = LogLevel.Information, Message = "[{Local}] RemoveReplica: partition {Id} leadership handed off {Endpoint} -> {Successor} ({Status}, {ElapsedMs} ms)")]
    public static partial void LogInfoRemoveReplicaHandOffDone(this ILogger<IRaft> logger, string local, int id, string endpoint, string successor, RaftOperationStatus status, long elapsedMs);

    [LoggerMessage(Level = LogLevel.Warning, Message = "[{Local}] RemoveReplica: refusing to remove {Endpoint} from partition {Id} this pass: leadership hand-off to {Successor} did not complete ({Status}, {ElapsedMs} ms); the next placement pass retries")]
    public static partial void LogWarningRemoveReplicaHandOffFailed(this ILogger<IRaft> logger, string local, int id, string endpoint, string successor, RaftOperationStatus status, long elapsedMs);

    [LoggerMessage(Level = LogLevel.Information, Message = "[{Local}] Placement move: {Kind} partition {Id} {Endpoint}")]
    public static partial void LogInfoPlacementMove(this ILogger<IRaft> logger, string local, Kommander.System.Placement.PlacementMoveKind kind, int id, string endpoint);

    [LoggerMessage(Level = LogLevel.Information, Message = "[{Local}] Placement drain of {Endpoint} complete (no range names it); committing removal")]
    public static partial void LogInfoPlacementDrainComplete(this ILogger<IRaft> logger, string local, string endpoint);

    [LoggerMessage(Level = LogLevel.Information, Message = "[{Local}] Initial placement: partition {Id} replica set assigned to every current roster voter [{Endpoints}], generation {Generation}; the planner trims it to the replication factor on later passes")]
    public static partial void LogInfoPlacementInitialAssignment(this ILogger<IRaft> logger, string local, int id, string endpoints, long generation);

    [LoggerMessage(Level = LogLevel.Warning, Message = "[{Local}] {Count} range(s) have an empty replica set although a replication factor applies to them (legacy full replication: every roster voter hosts them and every node that joins adds a copy); EnablePlacementRebalancer is off, so the placement pass does not assign them a replica set")]
    public static partial void LogWarningPlacementLegacyRangesRebalancerOff(this ILogger<IRaft> logger, string local, int count);

    [LoggerMessage(Level = LogLevel.Information, Message = "[{Local}] Dropping learner {Endpoint} of partition {Id}: host is no longer a roster member")]
    public static partial void LogInfoPlacementLearnerHostGone(this ILogger<IRaft> logger, string local, string endpoint, int id);

    [LoggerMessage(Level = LogLevel.Debug, Message = "[{Local}] Learner {Endpoint} of partition {Id} not promotable this pass: {Reason}")]
    public static partial void LogDebugPlacementLearnerNotPromotable(this ILogger<IRaft> logger, string local, string endpoint, int id, string reason);

    [LoggerMessage(Level = LogLevel.Debug, Message = "[{Local}] Leader hint for partition {Id} was '{Hint}' ({Reason}); resolved its leader as {Leader} through a read-index round")]
    public static partial void LogDebugPlacementLeaderResolvedByReadIndex(this ILogger<IRaft> logger, string local, int id, string hint, string reason, string leader);

    [LoggerMessage(Level = LogLevel.Warning, Message = "[{Local}] Learner {Endpoint} of partition {Id} has not been promotable for {Seconds:F0} s; last failed check: {Reason}")]
    public static partial void LogWarningPlacementLearnerStalled(this ILogger<IRaft> logger, string local, string endpoint, int id, double seconds, string reason);

    // ── RestCommunication ─────────────────────────────────────────────────

    [LoggerMessage(Level = LogLevel.Debug, Message = "[{Endpoint}/{Partition}] Logs replicated to {RemoteEndpoint}")]
    public static partial void LogDebugLogsReplicated(this ILogger<IRaft> logger, string endpoint, int partition, string remoteEndpoint);

    // ── TransferLeadershipSuggestion drop diagnostics ─────────────────────

    [LoggerMessage(Level = LogLevel.Debug, Message = "TransferSuggestion p{Partition} term={Term}: dropped — not leader (current={Leader}), suggested by {SuggestedBy}")]
    public static partial void LogDebugTransferSuggestionDroppedNotLeader(this ILogger<IRaft> logger, int partition, long term, string leader, string suggestedBy);

    [LoggerMessage(Level = LogLevel.Debug, Message = "TransferSuggestion p{Partition} term={Term}: dropped — partition state={State}, suggested by {SuggestedBy}")]
    public static partial void LogDebugTransferSuggestionDroppedNotActive(this ILogger<IRaft> logger, int partition, long term, Kommander.System.RaftPartitionState state, string suggestedBy);

    [LoggerMessage(Level = LogLevel.Debug, Message = "TransferSuggestion p{Partition} term={Term}: dropped — target {Target} is not a live voter, suggested by {SuggestedBy}")]
    public static partial void LogDebugTransferSuggestionDroppedNotVoter(this ILogger<IRaft> logger, int partition, long term, string target, string suggestedBy);

    [LoggerMessage(Level = LogLevel.Debug, Message = "TransferSuggestion p{Partition} term={Term}: dropped — target {Target} is suspect/dead, suggested by {SuggestedBy}")]
    public static partial void LogDebugTransferSuggestionDroppedSuspect(this ILogger<IRaft> logger, int partition, long term, string target, string suggestedBy);

    [LoggerMessage(Level = LogLevel.Information, Message = "TransferSuggestion p{Partition} term={Term}: move {From} -> {To} finished with {Status} after {ElapsedMs}ms, suggested by {SuggestedBy}")]
    public static partial void LogInfoTransferSuggestionOutcome(this ILogger<IRaft> logger, int partition, long term, string from, string to, RaftOperationStatus status, long elapsedMs, string suggestedBy);

    // ── Converging leadership transfer ────────────────────────────────────

    [LoggerMessage(Level = LogLevel.Information, Message = "[{LocalEndpoint}/{PartitionId}/{State}] Leadership transfer to {Target} is waiting for it to catch up: target at #{TargetIndex}, leader at #{GoalIndex}; proposal admission paused for up to {BoundMs}ms")]
    public static partial void LogInfoTransferWaitingForTarget(this ILogger<IRaft> logger, string localEndpoint, int partitionId, RaftNodeState state, string target, long targetIndex, long goalIndex, double boundMs);

    [LoggerMessage(Level = LogLevel.Information, Message = "[{LocalEndpoint}/{PartitionId}/{State}] Leadership transfer target {Target} reached #{GoalIndex} after {WaitedMs}ms; handing over")]
    public static partial void LogInfoTransferTargetCaughtUp(this ILogger<IRaft> logger, string localEndpoint, int partitionId, RaftNodeState state, string target, long goalIndex, double waitedMs);

    [LoggerMessage(Level = LogLevel.Warning, Message = "[{LocalEndpoint}/{PartitionId}/{State}] Leadership transfer target {Target} is still at #{TargetIndex} of #{GoalIndex} after {BoundMs}ms; resuming proposals and answering TargetNotCaughtUp")]
    public static partial void LogWarnTransferTargetNotCaughtUp(this ILogger<IRaft> logger, string localEndpoint, int partitionId, RaftNodeState state, string target, long targetIndex, long goalIndex, double boundMs);

    [LoggerMessage(Level = LogLevel.Information, Message = "[{LocalEndpoint}/{PartitionId}/{State}] Leadership transfer to {Target} abandoned: {Reason}; answering {Status}")]
    public static partial void LogInfoTransferAbandoned(this ILogger<IRaft> logger, string localEndpoint, int partitionId, RaftNodeState state, string target, string reason, RaftOperationStatus status);

    // ── RaftTransportDispatcher ───────────────────────────────────────────

    [LoggerMessage(Level = LogLevel.Trace, Message = "[RaftTransportDispatcher/{Endpoint}] Sending batch of {Count} messages")]
    public static partial void LogTraceSendingBatch(this ILogger<IRaft> logger, string endpoint, int count);

    // ── WAL ───────────────────────────────────────────────────────────────

    [LoggerMessage(Level = LogLevel.Debug, Message = "Removed {Count} from WAL for partition {PartitionId}")]
    public static partial void LogDebugRemovedFromWal(this ILogger<IRaft> logger, int count, int partitionId);

    [LoggerMessage(Level = LogLevel.Warning, Message = "Last checkpoint of partition {PartitionId} stays below checkpoint {CheckpointId}: entry {EntryId} {Reason}. It is now {LastCheckpoint}, and it advances when a later checkpoint finds the entry committed here")]
    public static partial void LogWarnLastCheckpointWithheld(this ILogger<IRaft> logger, int partitionId, long checkpointId, long entryId, string reason, long lastCheckpoint);

    [LoggerMessage(Level = LogLevel.Warning, Message = "Last checkpoint of partition {PartitionId} lowered from {LastCheckpoint} to {Repaired}: entry {EntryId} below it is not committed in this store. The restore now starts below that entry, so the leader sends it again")]
    public static partial void LogWarnLastCheckpointRepaired(this ILogger<IRaft> logger, int partitionId, long lastCheckpoint, long entryId, long repaired);

    // ── Safety option audit ───────────────────────────────────────────────

    [LoggerMessage(Level = LogLevel.Information, Message = "[Kommander] {Kind} fence not enabled: {Option}={Current} (protected value: {Safe}). {Hazard}")]
    public static partial void LogInfoSafetyFenceNotEnabled(this ILogger<IRaft> logger, string kind, string option, string current, string safe, string hazard);

    [LoggerMessage(Level = LogLevel.Warning, Message = "[Kommander] {Kind} fence disabled by configuration: {Option}={Current} (protected value: {Safe}). {Hazard}")]
    public static partial void LogWarnSafetyFenceDisabled(this ILogger<IRaft> logger, string kind, string option, string current, string safe, string hazard);

    [LoggerMessage(Level = LogLevel.Information, Message = "[Kommander] {Kind} fence off by host intent: {Option}={Current} (protected value: {Safe}). {Hazard} Host reason: {Reason}")]
    public static partial void LogInfoSafetyFenceIntended(this ILogger<IRaft> logger, string kind, string option, string current, string safe, string hazard, string reason);

    // ── RocksDbWAL ────────────────────────────────────────────────────────

    [LoggerMessage(Level = LogLevel.Information, Message = "RocksDB WAL at '{Path}' accepts writes again after {Count} failures over {Duration}")]
    public static partial void LogInfoRocksDbWalAcceptsWritesAgain(this ILogger<IRaft> logger, string path, int count, TimeSpan duration);

    [LoggerMessage(Level = LogLevel.Information, Message = "RocksDB WAL at '{Path}' resumed on its own after a storage failure; no reopen needed")]
    public static partial void LogInfoRocksDbWalResumedOnItsOwn(this ILogger<IRaft> logger, string path);

    [LoggerMessage(Level = LogLevel.Critical, Message = "RocksDB WAL at '{Path}' could not be reopened after a storage failure; every operation fails until a later write retries the reopen: {Message}")]
    public static partial void LogCritRocksDbWalReopenFailed(this ILogger<IRaft> logger, string path, string message);

    // ── Storage corruption and lost writes ─────────────────────────────────
    // One Critical line per verdict, naming the evidence an operator needs (the engine's message,
    // which names the damaged file; the watermark and frontier; the two floors) and the consequence.
    // The repeated conditions below them (candidacy held, votes denied) are rate-limited by their
    // callers so a quarantined partition explains itself without flooding the log.

    [LoggerMessage(Level = LogLevel.Critical, Message = "RocksDB WAL at '{Path}' refused to open: the storage engine reported corruption, and the node must not start on partial data. Move the directory aside so the node rebuilds from its peers (never repair it in place): {Message}")]
    public static partial void LogCritRocksDbWalOpenCorruption(this ILogger<IRaft> logger, string path, string message);

    [LoggerMessage(Level = LogLevel.Critical, Message = "RocksDB WAL at '{Path}' fail-stopped on a storage corruption: every write is refused and the engine is not reopened; the partitions on it step down and stop voting and acknowledging. Repair is operational — move the damaged directory aside and let the node rebuild from its peers: {Message}")]
    public static partial void LogCritRocksDbWalCorruptionFailStop(this ILogger<IRaft> logger, string path, string message);

    [LoggerMessage(Level = LogLevel.Warning, Message = "RocksDB WAL at '{Path}': the sync ledger '{Ledger}' belongs to another engine (ledger identity {LedgerIdentity}, engine identity {EngineIdentity}); it was reset to the replayed sequence and the lost-synced-writes check starts over from this open")]
    public static partial void LogWarnRocksDbWalSyncLedgerForeign(this ILogger<IRaft> logger, string path, string ledger, Guid ledgerIdentity, Guid engineIdentity);

    [LoggerMessage(Level = LogLevel.Warning, Message = "RocksDB WAL at '{Path}': the sync ledger '{Ledger}' holds no readable record (every written slot fails its checksum, which no crash produces); it was reset to the replayed sequence, so a tail lost before this open cannot be detected")]
    public static partial void LogWarnRocksDbWalSyncLedgerUnreadable(this ILogger<IRaft> logger, string path, string ledger);

    [LoggerMessage(Level = LogLevel.Information, Message = "RocksDB WAL at '{Path}': created the sync ledger '{Ledger}' attesting sequence {Sequence}; from now on a log file truncated after its fsync is detected at the next open")]
    public static partial void LogInfoRocksDbWalSyncLedgerCreated(this ILogger<IRaft> logger, string path, string ledger, long sequence);

    [LoggerMessage(Level = LogLevel.Information, Message = "RocksDB WAL at '{Path}' has log files but no readable sync ledger, so this open uses the strict recovery mode and does not reuse log files; the reuse starts at the next open")]
    public static partial void LogInfoRocksDbWalLogReuseDeferred(this ILogger<IRaft> logger, string path);

    [LoggerMessage(Level = LogLevel.Critical, Message = "RocksDB WAL at '{Path}' lost synced writes: the sync ledger '{Ledger}' attests sequence {Attested} as durable, but the engine replayed an unbroken log only through sequence {Replayed} ({Missing} synced operations are missing or follow a gap{Detail}). A log file was truncated, damaged or lost after its fsync, and the rows, watermarks, terms and votes it carried are gone with it; the LOG file of the engine names the file and the bytes that the replay dropped. Every partition on this engine is quarantined (verdict {Verdict}) until a leader reconciles its log; the hard state is restored from the hard-state ledger where it is ahead")]
    public static partial void LogCritRocksDbWalLostSyncedWrites(this ILogger<IRaft> logger, string path, string ledger, long attested, long replayed, long missing, string detail, long verdict);

    [LoggerMessage(Level = LogLevel.Warning, Message = "RocksDB WAL at '{Path}': restored the hard state of partition {Partition} from the hard-state ledger (term {Term}, vote {VotedFor}); the engine held term {EngineTerm}, vote {EngineVotedFor}: the engine's log lost the synced hard-state write")]
    public static partial void LogWarnRocksDbWalHardStateRestored(this ILogger<IRaft> logger, string path, int partition, long term, string? votedFor, long engineTerm, string? engineVotedFor);

    [LoggerMessage(Level = LogLevel.Critical, Message = "[{Endpoint}/{Partition}] Restore found acknowledged entries missing: this node had acknowledged ids through {AcknowledgedThrough} as durably held, but the log on disk is contiguous only through {PresentThrough} (a synced tail truncated or lost after its fsync; RocksDB opens such a file short). {Consequence}")]
    public static partial void LogCritLostAcknowledgedEntries(this ILogger<IRaft> logger, string endpoint, int partition, long acknowledgedThrough, long presentThrough, string consequence);

    [LoggerMessage(Level = LogLevel.Critical, Message = "[{Endpoint}/{Partition}] Restore found the storage engine lost synced writes: the surviving log is contiguous through {PresentThrough} at term {PresentTerm} and may be a stale prefix whose acknowledged tail, commit markers and vote are gone ({Reason}). {Consequence}")]
    public static partial void LogCritLostSyncedWrites(this ILogger<IRaft> logger, string endpoint, int partition, long presentThrough, long presentTerm, string reason, string consequence);

    [LoggerMessage(Level = LogLevel.Information, Message = "[{Endpoint}/{Partition}] Lost synced writes repaired: a leader reconciled the log (contiguous through {PresentThrough} at term {PresentTerm}, verdict bar term {TermBar}); the reconciliation is recorded and this partition votes and campaigns again")]
    public static partial void LogInfoLostSyncedWritesRepaired(this ILogger<IRaft> logger, string endpoint, int partition, long presentThrough, long presentTerm, long termBar);

    [LoggerMessage(Level = LogLevel.Information, Message = "[{Endpoint}/{Partition}] Lost acknowledged entries repaired: the log is contiguous through {PresentThrough}, past the acknowledged watermark {AcknowledgedThrough}; this partition votes and campaigns again")]
    public static partial void LogInfoLostAcknowledgedEntriesRepaired(this ILogger<IRaft> logger, string endpoint, int partition, long acknowledgedThrough, long presentThrough);

    [LoggerMessage(Level = LogLevel.Critical, Message = "[{Endpoint}/{Partition}] The application's durable floor {DurablyApplied} is below the WAL compaction floor {CompactionFloor}: the entries in ({DurablyApplied}, {CompactionFloor}) that the application still needs were compacted — its store was wiped, restored from an older copy or rolled back. Consumer replay is refused and live applies are held. {Consequence}")]
    public static partial void LogCritApplicationFloorBelowCompaction(this ILogger<IRaft> logger, string endpoint, int partition, long durablyApplied, long compactionFloor, string consequence);

    [LoggerMessage(Level = LogLevel.Information, Message = "[{Endpoint}/{Partition}/{State}] Application floor repaired: the leader's snapshot installed at index {Index} replaced the application state; committed applies resume and this replica may campaign again")]
    public static partial void LogInfoApplicationFloorRepaired(this ILogger<IRaft> logger, string endpoint, int partition, RaftNodeState state, long index);

    [LoggerMessage(Level = LogLevel.Warning, Message = "[{Endpoint}/{Partition}/{State}] Re-seed request for the application-floor repair ended without a snapshot ({Reason}); committed applies stay held and the request is repeated on the next tick")]
    public static partial void LogWarnStorageReseedRepeated(this ILogger<IRaft> logger, string endpoint, int partition, RaftNodeState state, string reason);

    [LoggerMessage(Level = LogLevel.Critical, Message = "[{Endpoint}/{Partition}/{State}] The storage engine fail-stopped: this partition steps down if it leads and will neither vote, campaign nor acknowledge until the node is repaired and restarted. {Reason}")]
    public static partial void LogCritPartitionStorageEngineFailed(this ILogger<IRaft> logger, string endpoint, int partition, RaftNodeState state, string reason);

    [LoggerMessage(Level = LogLevel.Information, Message = "[{LocalEndpoint}/{PartitionId}/{State}] Leadership of {Leader} for Term={Term} is vacated: that node stated on the vote path that it does not lead this term (it restarted or stepped down). WasQuiesced={WasQuiesced}; the election timer decides from the next tick")]
    public static partial void LogInfoLeadershipVacated(this ILogger<IRaft> logger, string localEndpoint, int partitionId, RaftNodeState state, string leader, long term, bool wasQuiesced);

    [LoggerMessage(Level = LogLevel.Debug, Message = "[{LocalEndpoint}/{PartitionId}/{State}] Sending leaderless notice to {Endpoint}: follower at Term={Term} with no leader and a held candidacy")]
    public static partial void LogDebugSendingLeaderlessNotice(this ILogger<IRaft> logger, string localEndpoint, int partitionId, RaftNodeState state, string endpoint, long term);

    [LoggerMessage(Level = LogLevel.Debug, Message = "[{LocalEndpoint}/{PartitionId}/{State}] Received leaderless notice from {Endpoint}: follower at Term={Term} with no leader; no grant is sent")]
    public static partial void LogDebugReceivedLeaderlessNotice(this ILogger<IRaft> logger, string localEndpoint, int partitionId, RaftNodeState state, string endpoint, long term);

    [LoggerMessage(Level = LogLevel.Warning, Message = "[{LocalEndpoint}/{PartitionId}/{State}] Ignoring quiesce marker from {Endpoint} Term={Term}: that node already stated that it does not lead this term, so the marker is a delayed message of a leadership that ended; this follower keeps its election timer")]
    public static partial void LogWarnIgnoringQuiesceMarkerFromVacatedLeader(this ILogger<IRaft> logger, string localEndpoint, int partitionId, RaftNodeState state, string endpoint, long term);

    [LoggerMessage(Level = LogLevel.Warning, Message = "[{Endpoint}/{Partition}/{State}] Storage quarantine holds this replica's candidacy: {Reason}")]
    public static partial void LogWarnStorageQuarantineHoldsCandidacy(this ILogger<IRaft> logger, string endpoint, int partition, RaftNodeState state, string reason);

    [LoggerMessage(Level = LogLevel.Warning, Message = "[{Endpoint}/{Partition}/{State}] Storage quarantine denies {Kind} to {Candidate} Term={Term}: {Reason}")]
    public static partial void LogWarnStorageQuarantineDeniesVote(this ILogger<IRaft> logger, string endpoint, int partition, RaftNodeState state, string kind, string candidate, long term, string reason);

    [LoggerMessage(Level = LogLevel.Warning, Message = "[{Endpoint}/{Partition}/{State}] Ignoring TransferLeadership from {Candidate} Term={Term}: storage quarantine withholds this replica's candidacy ({Reason})")]
    public static partial void LogWarnTransferRefusedStorageQuarantine(this ILogger<IRaft> logger, string endpoint, int partition, RaftNodeState state, string candidate, long term, string reason);

    [LoggerMessage(Level = LogLevel.Warning, Message = "[{Endpoint}/{Partition}] Could not queue the acknowledged-presence correction to {Value} after a failed WAL write ({Message}); until a later batch records the regressed frontier, a crash would report the failed range as lost acknowledged entries")]
    public static partial void LogWarnAcknowledgedPresenceCorrectionNotQueued(this ILogger<IRaft> logger, string endpoint, int partition, long value, string message);

    // ── Re-seed requests and withheld candidacy ────────────────────────────

    [LoggerMessage(Level = LogLevel.Warning, Message = "[{LocalEndpoint}/{PartitionId}/{State}] Re-seed requested from leader {Leader}: committed applies are held at applied index {Applied} until the leader's snapshot installs (bound {Timeout})")]
    public static partial void LogWarnReseedRequested(this ILogger<IRaft> logger, string localEndpoint, int partitionId, RaftNodeState state, string leader, long applied, TimeSpan timeout);

    [LoggerMessage(Level = LogLevel.Warning, Message = "[{LocalEndpoint}/{PartitionId}/{State}] Re-seed requested by {Endpoint}: taking a checkpoint above {Baseline} and shipping a whole-partition snapshot at it")]
    public static partial void LogWarnReseedReceived(this ILogger<IRaft> logger, string localEndpoint, int partitionId, RaftNodeState state, string endpoint, long baseline);

    [LoggerMessage(Level = LogLevel.Warning, Message = "[{LocalEndpoint}/{PartitionId}/{State}] Re-seed of {Endpoint}: checkpoint {Checkpoint} committed, starting the forced snapshot transfer")]
    public static partial void LogWarnReseedTransferStarting(this ILogger<IRaft> logger, string localEndpoint, int partitionId, RaftNodeState state, string endpoint, long checkpoint);

    [LoggerMessage(Level = LogLevel.Warning, Message = "[{LocalEndpoint}/{PartitionId}/{State}] Re-seed of {Endpoint} abandoned: no checkpoint committed within {Timeout} ({Reason})")]
    public static partial void LogWarnReseedExpiredOnLeader(this ILogger<IRaft> logger, string localEndpoint, int partitionId, RaftNodeState state, string endpoint, TimeSpan timeout, string reason);

    [LoggerMessage(Level = LogLevel.Warning, Message = "[{LocalEndpoint}/{PartitionId}/{State}] Re-seed request expired: no snapshot installed within {Timeout}; resuming committed applies from index {Applied} ({Reason})")]
    public static partial void LogWarnReseedExpiredOnFollower(this ILogger<IRaft> logger, string localEndpoint, int partitionId, RaftNodeState state, TimeSpan timeout, long applied, string reason);

    [LoggerMessage(Level = LogLevel.Warning, Message = "[{LocalEndpoint}/{PartitionId}/{State}] Re-seed complete: snapshot installed at index {Index}; committed applies resume above it")]
    public static partial void LogWarnReseedComplete(this ILogger<IRaft> logger, string localEndpoint, int partitionId, RaftNodeState state, long index);

    [LoggerMessage(Level = LogLevel.Debug, Message = "[{LocalEndpoint}/{PartitionId}/{State}] Re-seed request from {Endpoint} dropped: {Reason}")]
    public static partial void LogDebugReseedDropped(this ILogger<IRaft> logger, string localEndpoint, int partitionId, RaftNodeState state, string endpoint, string reason);

    [LoggerMessage(Level = LogLevel.Warning, Message = "[{LocalEndpoint}/{PartitionId}/{State}] Deferring candidacy: the application withheld this replica's candidacy (its projection is incomplete); yielding every round until it is released")]
    public static partial void LogWarnCandidacyWithheld(this ILogger<IRaft> logger, string localEndpoint, int partitionId, RaftNodeState state);

    [LoggerMessage(Level = LogLevel.Information, Message = "[{LocalEndpoint}/{PartitionId}/{State}] Candidacy {Change} by the application")]
    public static partial void LogInfoCandidacyWithheldChanged(this ILogger<IRaft> logger, string localEndpoint, int partitionId, RaftNodeState state, string change);

    [LoggerMessage(Level = LogLevel.Warning, Message = "[{LocalEndpoint}/{PartitionId}/{State}] Ignoring TransferLeadership from {Endpoint} Term={Term}: this replica's candidacy is withheld by the application")]
    public static partial void LogWarnTransferRefusedCandidacyWithheld(this ILogger<IRaft> logger, string localEndpoint, int partitionId, RaftNodeState state, string endpoint, long term);

    // ── Election stall diagnostics (ElectionCoordinator) ──────────────────
    // While a voter has had no leader for longer than LeaderlessWarnTimeoutMultiple election
    // timeouts, the pre-vote round starts, the reasons it does not campaign, and the (pre-)votes it
    // denies are logged at Warning instead of Information/Debug, so a leaderless partition explains
    // itself in a Warning-level log (the CamusDB fault soak of 2026-10-30 stayed leaderless for 245 s
    // with two voters alive, and the log held only transport errors).

    [LoggerMessage(Level = LogLevel.Warning, Message = "[{LocalEndpoint}/{PartitionId}/{State}] No leader for {LeaderlessMs}ms (over {Multiple}x EndElectionTimeout): starting pre-vote round for Term={PreVoteTerm}")]
    public static partial void LogWarnLeaderlessPreVoteRound(this ILogger<IRaft> logger, string localEndpoint, int partitionId, RaftNodeState state, long leaderlessMs, int multiple, long preVoteTerm);

    [LoggerMessage(Level = LogLevel.Warning, Message = "[{LocalEndpoint}/{PartitionId}/{State}] No leader for {LeaderlessMs}ms (over {Multiple}x EndElectionTimeout) and this node is not campaigning: {Reason}")]
    public static partial void LogWarnLeaderlessCandidacyHeld(this ILogger<IRaft> logger, string localEndpoint, int partitionId, RaftNodeState state, long leaderlessMs, int multiple, string reason);

    [LoggerMessage(Level = LogLevel.Warning, Message = "[{LocalEndpoint}/{PartitionId}/{State}] No leader for {LeaderlessMs}ms (over {Multiple}x EndElectionTimeout): denying {Kind} to {Endpoint} Term={Term}: {Reason}")]
    public static partial void LogWarnLeaderlessDenyingVote(this ILogger<IRaft> logger, string localEndpoint, int partitionId, RaftNodeState state, long leaderlessMs, int multiple, string kind, string endpoint, long term, string reason);

    // ── Clock offset (ClockOffsetMonitor, ElectionCoordinator) ────────────
    // Node-level lines carry no partition: the clock belongs to the node. The lines that close an
    // episode are warnings as well, so a host that filters at Warning sees the end of it.

    [LoggerMessage(Level = LogLevel.Warning, Message = "[{LocalEndpoint}] The wall clock of {Endpoint} is {OffsetMs} ms {Direction} the wall clock of this node (error at most {ErrorMs} ms, threshold {ThresholdMs} ms). One of the two clocks is wrong: compare the raft.clock.peer_offset_ms gauge on all nodes")]
    public static partial void LogWarnPeerClockOffset(this ILogger<IRaft> logger, string localEndpoint, string endpoint, long offsetMs, string direction, long errorMs, long thresholdMs);

    [LoggerMessage(Level = LogLevel.Warning, Message = "[{LocalEndpoint}] The wall clock of {Endpoint} is in line with this node again: offset {OffsetMs} ms (error at most {ErrorMs} ms)")]
    public static partial void LogWarnPeerClockOffsetReturned(this ILogger<IRaft> logger, string localEndpoint, string endpoint, long offsetMs, long errorMs);

    [LoggerMessage(Level = LogLevel.Warning, Message = "[{LocalEndpoint}] The hybrid logical clock of this node is {LeadMs} ms ahead of its wall clock, more than the slack of a restore: a timestamp from a node with a fast wall clock moved it, or the wall clock of this node is slow. Ages measured with this clock are wrong until real time catches up")]
    public static partial void LogWarnHlcLead(this ILogger<IRaft> logger, string localEndpoint, long leadMs);

    [LoggerMessage(Level = LogLevel.Warning, Message = "[{LocalEndpoint}] The hybrid logical clock of this node follows its wall clock again: lead {LeadMs} ms")]
    public static partial void LogWarnHlcLeadReturned(this ILogger<IRaft> logger, string localEndpoint, long leadMs);

    [LoggerMessage(Level = LogLevel.Warning, Message = "[{LocalEndpoint}] Refused a {MessageType} from {Endpoint}: its timestamp is {LeadMs} ms ahead of the wall clock of this node (MaxClockOffset {Limit}). Further refusals from this peer are summarised every {IntervalSeconds} s")]
    public static partial void LogWarnClockRefusalOpened(this ILogger<IRaft> logger, string localEndpoint, string messageType, string endpoint, long leadMs, TimeSpan limit, long intervalSeconds);

    [LoggerMessage(Level = LogLevel.Warning, Message = "[{LocalEndpoint}] Still refusing messages from {Endpoint} for their timestamp: {Recent} in the last {RecentSeconds} s, {Total} in total; last {MessageType}, {LeadMs} ms ahead of the wall clock")]
    public static partial void LogWarnClockRefusalContinues(this ILogger<IRaft> logger, string localEndpoint, string endpoint, long recent, long recentSeconds, long total, string messageType, long leadMs);

    [LoggerMessage(Level = LogLevel.Warning, Message = "[{LocalEndpoint}] No longer refusing messages from {Endpoint} for their timestamp: {Total} refused over {Seconds} s, largest lead {MaxLeadMs} ms")]
    public static partial void LogWarnClockRefusalClosed(this ILogger<IRaft> logger, string localEndpoint, string endpoint, long total, long seconds, long maxLeadMs);

    [LoggerMessage(Level = LogLevel.Error, Message = "[{LocalEndpoint}] The wall clock of this node is {Direction} the clocks of {Count} of {Voters} voters by more than MaxClockOffset {Limit}: this node is the one that is out of line. It gives up leadership and does not campaign until its clock is corrected")]
    public static partial void LogErrorClockOutOfLine(this ILogger<IRaft> logger, string localEndpoint, string direction, int count, int voters, TimeSpan limit);

    [LoggerMessage(Level = LogLevel.Warning, Message = "[{LocalEndpoint}] The wall clock of this node is no longer out of line with a majority of the voters: it can lead again")]
    public static partial void LogWarnClockBackInLine(this ILogger<IRaft> logger, string localEndpoint);

    [LoggerMessage(Level = LogLevel.Error, Message = "[{LocalEndpoint}] The log of this node holds a timestamp {LeadMs} ms ahead of its wall clock: the clock of this cluster moved before the restart, or the wall clock of this node is slow. MaxClockOffset {Limit} is suspended on this node, so a peer can move its clock further, until the lead is within the limit. Correct the wrong wall clock: compare the raft.clock.peer_offset_ms gauge on all nodes")]
    public static partial void LogErrorClockLimitSuspended(this ILogger<IRaft> logger, string localEndpoint, long leadMs, TimeSpan limit);

    [LoggerMessage(Level = LogLevel.Warning, Message = "[{LocalEndpoint}] MaxClockOffset {Limit} is no longer suspended on this node: its hybrid logical clock is {LeadMs} ms ahead of its wall clock")]
    public static partial void LogWarnClockLimitResumed(this ILogger<IRaft> logger, string localEndpoint, long leadMs, TimeSpan limit);

    [LoggerMessage(Level = LogLevel.Warning, Message = "[{LocalEndpoint}/{PartitionId}/{State}] The wall clock of this node is out of line with a majority of the voters: stepping down in term {CurrentTerm} and notifying {Successor}")]
    public static partial void LogWarnClockStepDown(this ILogger<IRaft> logger, string localEndpoint, int partitionId, RaftNodeState state, long currentTerm, string successor);

    [LoggerMessage(Level = LogLevel.Warning, Message = "[{LocalEndpoint}/{PartitionId}/{State}] Deferring candidacy: the wall clock of this node is out of line with a majority of the voters; yielding every round until it is corrected")]
    public static partial void LogWarnClockHoldsCandidacy(this ILogger<IRaft> logger, string localEndpoint, int partitionId, RaftNodeState state);

    [LoggerMessage(Level = LogLevel.Warning, Message = "[{LocalEndpoint}/{PartitionId}/{State}] Ignoring TransferLeadership from {Endpoint} Term={Term}: the wall clock of this node is out of line with a majority of the voters")]
    public static partial void LogWarnTransferRefusedClockOutOfLine(this ILogger<IRaft> logger, string localEndpoint, int partitionId, RaftNodeState state, string endpoint, long term);

    [LoggerMessage(Level = LogLevel.Warning, Message = "[{LocalEndpoint}/{PartitionId}/{State}] Not transferring leadership to {Endpoint}: its wall clock is out of line with this node by more than MaxClockOffset")]
    public static partial void LogWarnTransferTargetClockOutOfLine(this ILogger<IRaft> logger, string localEndpoint, int partitionId, RaftNodeState state, string endpoint);
}
