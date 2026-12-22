using System.Security.Cryptography;
using Kommander.Data;
using Kommander.Diagnostics;
using Kommander.Simulation.WAL;

namespace Kommander.Simulation.Invariants;

/// <summary>
/// One committed entry as the invariant checker compares it: enough to detect divergence,
/// small enough to keep for the whole run.
/// </summary>
/// <param name="LogId">Index of the entry within its partition.</param>
/// <param name="Term">Term in which the entry was created.</param>
/// <param name="LogType">Application-declared type string, or the empty string.</param>
/// <param name="PayloadHash">Hash of the payload bytes. Comparing hashes rather than payloads
/// keeps the recorded history small while still catching two different values at one index.</param>
/// <param name="Endpoint">The node this reading came from, so a failure can name both sides.</param>
public sealed record CommittedEntryFingerprint(
    long LogId,
    long Term,
    string LogType,
    string PayloadHash,
    string Endpoint)
{
    /// <summary>Builds a fingerprint from a write-ahead-log entry read on one node.</summary>
    public static CommittedEntryFingerprint From(string endpoint, RaftLog log) =>
        new(log.Id, log.Term, log.LogType ?? string.Empty, HashPayload(log.LogData), endpoint);

    private static string HashPayload(byte[]? payload)
    {
        if (payload is null || payload.Length == 0)
            return "empty";

        return Convert.ToHexString(SHA256.HashData(payload))[..16].ToLowerInvariant();
    }

    /// <summary>True when two readings describe the same entry. The endpoint is not compared.</summary>
    public bool DescribesSameEntryAs(CommittedEntryFingerprint other) =>
        LogId == other.LogId
        && Term == other.Term
        && string.Equals(LogType, other.LogType, StringComparison.Ordinal)
        && string.Equals(PayloadHash, other.PayloadHash, StringComparison.Ordinal);
}

/// <summary>
/// Consensus invariants that the harness checks after every step of a simulated run.
///
/// <para><b>Why after every step.</b> A scripted test asserts at the points its author thought
/// to assert. A defect that appears for three steps and repairs itself passes such a test. These
/// checks run on every settled state, so a violation is caught at the step that caused it and
/// the failure report names that step.</para>
///
/// <para><b>Input.</b> The first two checks take the per-node partition views, read on each
/// node's executor thread, so a view is a settled read and never a torn one. The third reads the
/// committed entries themselves, because a frontier alone cannot show that two nodes hold
/// different values at one index.</para>
///
/// <para><b>What a violation means.</b> Each check throws
/// <see cref="InvariantViolationException"/> with the invariant name, so a failure report can
/// say which rule broke rather than only that an assertion failed.</para>
/// </summary>
public static class ClusterInvariantSet
{
    /// <summary>
    /// At most one leader exists per term per partition.
    ///
    /// <para>Two leaders in one term means a node granted a second vote for a term it had
    /// already voted in, or a candidate counted a vote it did not receive. Both break the
    /// election-safety property that every later guarantee rests on.</para>
    /// </summary>
    public const string OneLeaderPerTerm = "one-leader-per-term";

    /// <summary>
    /// No node reported a violation of one of the library's own node-local invariants
    /// (<see cref="RaftInvariants"/>): term monotonic, frontiers monotonic, compaction floor a lower
    /// bound.
    ///
    /// <para>The library checks these itself at the point each value is written, but its reaction is
    /// a log line and, in a debug build, an exception the partition executor catches and logs. A run
    /// that only reads views and stores therefore sees the consequence — a node that stops
    /// answering, a leader nobody can see — hundreds of steps after the rule broke, and reports the
    /// consequence as the finding. This check fails the run at the step the report arrived, on the
    /// rule that actually broke.</para>
    /// </summary>
    public const string LibraryInvariant = "library-invariant";

    /// <summary>
    /// A node accepts a snapshot install only when its log sits below what every possible sender
    /// still retains. A snapshot to a node whose contiguous resolved prefix reaches the sender's
    /// first retained entry (or one below it) is a repair the log could have served — and a full
    /// state transfer on every restart is what the Caraxes bank-leader-kill run paid for a
    /// pre-restore ack that reported position 0. See
    /// <see cref="SimulationCluster.UnnecessarySnapshotImports"/> for how the harness judges it.
    /// </summary>
    public const string NoUnnecessarySnapshot = "no-unnecessary-snapshot";

    /// <summary>
    /// Committed log ids never decrease on a node.
    ///
    /// <para>The commit index is the promise a client already received. A node that lowers it has
    /// un-committed acknowledged data, which is a lost write however the value is later
    /// repaired.</para>
    /// </summary>
    public const string CommittedIdsMonotonic = "committed-ids-monotonic";

    /// <summary>
    /// Two nodes that both hold a committed entry at one index agree on its term, its type, and
    /// its payload.
    ///
    /// <para>This is the log-matching property. Disagreement at an index means two different
    /// values committed at the same position, so the two state machines have diverged
    /// permanently and no later repair can reconcile them.</para>
    /// </summary>
    public const string CommittedEntriesAgree = "committed-entries-agree";

    /// <summary>
    /// A majority of voters that is running, unfaulted and fully connected elects a leader within a
    /// bounded amount of simulated time.
    ///
    /// <para><b>Why a liveness rule among safety rules.</b> Every other rule here is silent on a
    /// cluster that does nothing, and a cluster with no leader does nothing wrong. The CamusDB fault
    /// soak fs11 outage was exactly that: the leader was paused, the two live voters could talk to
    /// each other, one of them granted its vote every round and the other threw the grant away, and
    /// for the whole 30 s pause the partition served no write. No log rule can see it; the end-of-run
    /// convergence check ran after the pause ended and passed. This rule measures the one thing that
    /// was wrong: an available majority that stayed leaderless.</para>
    ///
    /// <para><b>What "available" excludes.</b> A paused or crashed node, a node whose store refuses
    /// writes (it cannot persist a vote), a node with a slow disk (the library defers its candidacy
    /// while its writes stall), a node whose log has a hole (it yields the term to a fresher peer,
    /// and refuses to promote), a node still restoring (it answers no view), and any pair of nodes
    /// whose link is blocked or filtered in either direction. Each is a state in which the library
    /// is entitled to have no leader, so the rule counts time only while none of them holds.</para>
    ///
    /// <para><b>Why the bound is many election timeouts.</b> A healthy failover takes one election
    /// timeout plus a round trip. Split votes, a pre-vote that has to wait for a stale leader's
    /// heartbeat to age out, and a candidate that wins and then spends its barrier timeout all take
    /// longer, and none of them is a defect. Forty timeouts is far above all of them and far below
    /// the length of any pause a generated run holds.</para>
    /// </summary>
    public const string AvailableMajorityLeads = "available-majority-leads";

    /// <summary>
    /// Checks <see cref="AvailableMajorityLeads"/> over facts the runner has already gathered.
    /// </summary>
    /// <param name="stepNumber">The step under check.</param>
    /// <param name="available">Endpoints that are running, unfaulted and pairwise connected.</param>
    /// <param name="voterCount">Denominator of the majority: every node of the cluster.</param>
    /// <param name="reachableLeader">A running node that reports itself leader and is connected to
    /// every available node, or null when there is none.</param>
    /// <param name="leaderlessForMs">Simulated milliseconds the available majority has been
    /// leaderless without a break, or 0 when the condition does not hold now.</param>
    /// <param name="boundMs">The most it may stay leaderless.</param>
    /// <param name="state">Every node's role, term and frontier, for the report.</param>
    public static void CheckAvailableMajorityLeads(
        int stepNumber,
        IReadOnlyCollection<string> available,
        int voterCount,
        string? reachableLeader,
        long leaderlessForMs,
        long boundMs,
        string state)
    {
        int quorum = voterCount / 2 + 1;

        if (available.Count < quorum || reachableLeader is not null || leaderlessForMs <= boundMs)
            return;

        throw Violation(
            AvailableMajorityLeads,
            stepNumber,
            $"available-majority-leads: {available.Count} of {voterCount} voters " +
            $"({string.Join(", ", available)}) have been running, unfaulted and fully connected for " +
            $"{leaderlessForMs} ms of simulated time with no leader among them (bound {boundMs} ms). A " +
            "majority that can talk must elect. Look at the vote path between them: a grant that one " +
            "side gives and the other discards, a candidacy cooldown that a repeated grant keeps " +
            $"re-arming, or a pre-vote denied while the old leader still looks fresh. State: {state}");
    }

    /// <summary>
    /// Checks <see cref="OneLeaderPerTerm"/> against one partition's views.
    /// </summary>
    public static void CheckOneLeaderPerTerm(int stepNumber, IReadOnlyList<RaftPartitionView> views)
    {
        Dictionary<long, string> leaderByTerm = [];

        foreach (RaftPartitionView view in views)
        {
            if (view.Role != RaftNodeState.Leader)
                continue;

            if (leaderByTerm.TryGetValue(view.Term, out string? existing)
                && !string.Equals(existing, view.Endpoint, StringComparison.Ordinal))
            {
                throw Violation(
                    OneLeaderPerTerm,
                    stepNumber,
                    $"Partition {view.Partition} has two leaders in term {view.Term}: " +
                    $"'{existing}' and '{view.Endpoint}'.");
            }

            leaderByTerm[view.Term] = view.Endpoint;
        }
    }

    /// <summary>
    /// Checks <see cref="CommittedIdsMonotonic"/> by comparing each node's commit index against
    /// the highest value that node has ever reported.
    /// <paramref name="highestCommitByNode"/> is updated in place, so the caller keeps one
    /// dictionary for the whole run.
    /// </summary>
    public static void CheckCommittedIdsMonotonic(
        int stepNumber,
        IReadOnlyList<RaftPartitionView> views,
        Dictionary<string, long> highestCommitByNode)
    {
        foreach (RaftPartitionView view in views)
        {
            string key = $"{view.Endpoint}/p{view.Partition}";

            if (highestCommitByNode.TryGetValue(key, out long highest) && view.CommitIndex < highest)
            {
                throw Violation(
                    CommittedIdsMonotonic,
                    stepNumber,
                    $"Node '{view.Endpoint}' partition {view.Partition} reported commit index " +
                    $"{view.CommitIndex} after previously reporting {highest}.");
            }

            highestCommitByNode[key] = Math.Max(highest, view.CommitIndex);
        }
    }

    /// <summary>
    /// Committed terms never decrease as the log index rises, <b>within one node's own log</b>.
    ///
    /// <para><b>Why per node, and not over a record accumulated across the run.</b> Raft's guarantee
    /// is about a single log at a single moment: read one node's committed entries in index order
    /// and the terms never go backwards. A record merged from every node over a whole run is a
    /// different object, and it goes stale — a row one node marked committed and the cluster later
    /// replaced stays in that record forever, and the rule then compares a ghost against a live
    /// entry. That produced an intermittent report which survived two runs of one seed and vanished
    /// on the third, the signature of a check reading history rather than state. Checking per node
    /// is also stronger: every node is held to the rule rather than one merged view.</para>
    ///
    /// <para>Raft assigns each entry the term of the leader that created it, and terms only ever
    /// rise. A committed log whose terms dip has an entry from an older term sitting above one
    /// from a newer term, which means a stale leader's entry survived into the committed prefix.
    /// </para>
    /// </summary>
    public const string CommittedTermsNonDecreasing = "committed-terms-non-decreasing";

    /// <summary>
    /// A leader holds every entry the cluster has already committed.
    ///
    /// <para>This is Raft's leader-completeness property, and it is the one the election
    /// restriction exists to protect. A leader missing a committed entry cannot replicate it, so
    /// the entry is lost for the rest of that term however the leader later behaves. It is also
    /// the shape of the hole-in-the-log defect: a candidate whose log has a gap below its
    /// high-water mark wins the term and then serves an incomplete projection.</para>
    /// </summary>
    public const string LeaderCompleteness = "leader-completeness";

    /// <summary>
    /// Once faults stop and time advances past every timeout, live nodes hold identical committed
    /// prefixes.
    ///
    /// <para>A run-level check, not a per-step one: convergence is a promise about where the
    /// cluster ends up, not about any single moment. Its absence is the signature of a wedge —
    /// every replica alive, no fault left, and the frontiers still disagree.</para>
    /// </summary>
    public const string QuiescentConvergence = "quiescent-convergence";

    /// <summary>
    /// A node's durable log holds every id at or below its own committed frontier, except those it
    /// compacted.
    ///
    /// <para>A node that says it committed up to N is asserting that N and everything under it is
    /// on its disk. Losing one of those entries while still advertising N is how a replica serves a
    /// prefix it does not have, and it is the durable half of the applied-hole shape that a leader
    /// applying entries out of order produced.</para>
    ///
    /// <para><b>What it is not.</b> This is not the per-step form of the stranded-replica defect, and
    /// it is worth being exact about why. The stranded node in that defect held entry 2 with entry 1 absent and
    /// its frontier honestly at 0 — it never claimed the missing entry, so no per-node rule was
    /// broken. Only comparing nodes at rest exposed it. A rule that appears to cover a known defect
    /// but does not is worse than no rule, because it stops anyone looking for the one that would.</para>
    ///
    /// <para><b>Physically absent, not merely uncommitted.</b> The rule reads ids with no row at
    /// all. An id present but still marked proposed is legal: the single-fsync fast path can lose a
    /// commit marker without losing the entry, and calling that a hole would fail every crash
    /// scenario for modelling exactly what it is meant to model.</para>
    ///
    /// <para><b>Two ways to be absent.</b> An id can be missing inside the retained range, or the
    /// whole head can be gone. The second needs the store's compaction record to judge: a log whose
    /// lowest id is 5 either compacted 1 through 4 or never received them, and nothing observable
    /// afterwards separates those. Compaction is legal, never receiving them and claiming to have
    /// committed them is not.</para>
    /// </summary>
    public const string CommittedPrefixPresent = "committed-prefix-present";

    /// <summary>
    /// Compaction is never asked to remove an entry above the certified checkpoint floor.
    ///
    /// <para>The floor is the promise that everything above it is still readable. A compaction that
    /// passed it would leave a leader unable to serve a follower from a position that follower is
    /// entitled to ask for, and the failure surfaces far away — as a backfill that refuses, or a
    /// snapshot rescue for a peer that was nearly in sync.</para>
    ///
    /// <para><b>The request, not the result.</b> An earlier version of this rule compared the lowest
    /// retained id against the floor, and it was unsound: a log that starts above its first id may
    /// have been compacted, or may simply never have received its head. A follower whose write was
    /// refused produces the second, and the rule fired on it every time. Only the request separates
    /// the two, so the store records each request against the checkpoint certified at that instant
    /// and this rule reads the count.</para>
    /// </summary>
    public const string CompactionFloorRespected = "compaction-floor-respected";

    /// <summary>
    /// Checks <see cref="CommittedPrefixPresent"/> for every node whose store the harness can read.
    /// </summary>
    /// <param name="storeByEndpoint">
    /// One partition's store state per endpoint. Nodes absent from the map are skipped rather than
    /// treated as empty: a scenario may have asked for a plain in-memory log, and a missing reading
    /// is not evidence of anything.
    /// </param>
    public static void CheckCommittedPrefixPresent(
        int stepNumber,
        IReadOnlyList<RaftPartitionView> views,
        IReadOnlyDictionary<string, SimulatedWalPartitionSnapshot> storeByEndpoint)
    {
        foreach (RaftPartitionView view in views)
        {
            if (!storeByEndpoint.TryGetValue(view.Endpoint, out SimulatedWalPartitionSnapshot? store))
                continue;

            foreach (long missing in store.MissingIds)
            {
                if (missing > view.CommitIndex)
                    continue;

                throw Violation(
                    CommittedPrefixPresent,
                    stepNumber,
                    $"Node '{view.Endpoint}' partition {view.Partition} is committed to " +
                    $"{view.CommitIndex} but holds no entry at {missing}. Retained range is " +
                    $"[{store.FirstLogId}, {store.MaxLogId}].");
            }

            // The tail. A node may not claim to have committed past the highest id it holds. The
            // interior rule above cannot see this: MissingIds names holes BETWEEN retained entries,
            // so a node that holds nothing at all — or nothing above its claim — reports no hole.
            // This is the per-step shape of a committed-ids-monotonic failure the nightly run
            // reported: a follower whose disk refused entry 1 published commit index 1 while its
            // log was empty, and only the later regression to 0 was caught. A fully compacted log
            // holds nothing above the compaction mark and is entitled to claim through it.
            long highestHeld = Math.Max(store.MaxLogId, store.CoveredThrough);

            if (view.CommitIndex > highestHeld)
            {
                throw Violation(
                    CommittedPrefixPresent,
                    stepNumber,
                    $"Node '{view.Endpoint}' partition {view.Partition} is committed to " +
                    $"{view.CommitIndex} but holds nothing above {highestHeld}. Retained range is " +
                    $"[{store.FirstLogId}, {store.MaxLogId}], covered through {store.CoveredThrough}.");
            }

            // The head. The lowest id the node should still hold is one above whatever it compacted or
            // a snapshot covers; anything between that and its first retained id was never received,
            // and the node may not claim to have committed it.
            long expectedFirst = store.CoveredThrough + 1;

            if (store.EntryCount > 0
                && store.FirstLogId > expectedFirst
                && view.CommitIndex >= expectedFirst)
            {
                throw Violation(
                    CommittedPrefixPresent,
                    stepNumber,
                    $"Node '{view.Endpoint}' partition {view.Partition} is committed to " +
                    $"{view.CommitIndex} but its log starts at {store.FirstLogId} and it compacted " +
                    $"only through {store.CoveredThrough}, so ids {expectedFirst} to " +
                    $"{store.FirstLogId - 1} were never received.");
            }
        }
    }

    /// <summary>
    /// Checks <see cref="CompactionFloorRespected"/> for every node whose store the harness can read.
    /// </summary>
    public static void CheckCompactionFloorRespected(
        int stepNumber,
        IReadOnlyDictionary<string, SimulatedWalPartitionSnapshot> storeByEndpoint)
    {
        foreach ((string endpoint, SimulatedWalPartitionSnapshot store) in storeByEndpoint)
        {
            if (store.CompactionsAboveFloor == 0)
                continue;

            throw Violation(
                CompactionFloorRespected,
                stepNumber,
                $"Node '{endpoint}' partition {store.PartitionId} was asked " +
                $"{store.CompactionsAboveFloor} time(s) to compact below " +
                $"{store.WorstCompactionRequest} while its certified checkpoint was " +
                $"{store.WorstCompactionCertifiedFloor}.");
        }
    }

    /// <summary>
    /// One node's readable committed window: the entries it returned, plus the index range that
    /// read actually covered. The range matters. An index missing from the map is a hole only if
    /// the read covered it; below the range the node may simply have compacted the entry away.
    /// </summary>
    /// <param name="Endpoint">The node.</param>
    /// <param name="RangeStart">Lowest index the read covered.</param>
    /// <param name="RangeEnd">Highest index the read covered.</param>
    /// <param name="ByIndex">Committed entries the node actually holds, keyed by index.</param>
    /// <param name="AwaitingMarkerByIndex">
    /// Entries a node holds inside the range whose stored row is still proposed, keyed by index.
    /// With <c>WalSingleFsyncCommit</c> a leader commits when the propose quorum is durable, sends
    /// the resolution, and writes its own commit marker afterwards (the marker can also be held for
    /// the partition's next write, or fail). In that interval a follower can hold the row as
    /// committed while the leader's row is still proposed. The leader holds the entry, so this is
    /// not a hole. A follower's commit index covers an id only once the write that resolved it
    /// landed, so its proposed row there is the committed entry under a failed marker write, or a
    /// defect. Never recorded as a committed entry: a proposed row is judged against the entry the
    /// run recorded from a committed row, by <see cref="CheckLeaderCompleteness"/> for a leader and
    /// by <see cref="CheckFollowerProposedRowsAgree"/> for any other node.
    /// </param>
    public sealed record NodeCommittedWindow(
        string Endpoint,
        long RangeStart,
        long RangeEnd,
        IReadOnlyDictionary<long, CommittedEntryFingerprint> ByIndex,
        IReadOnlyDictionary<long, CommittedEntryFingerprint>? AwaitingMarkerByIndex = null);

    /// <summary>
    /// Checks <see cref="CommittedTermsNonDecreasing"/> over everything the run has recorded.
    /// </summary>
    public static void CheckCommittedTermsNonDecreasing(
        int stepNumber,
        IReadOnlyList<NodeCommittedWindow> windows)
    {
        foreach (NodeCommittedWindow window in windows)
        {
            CommittedEntryFingerprint? previous = null;

            foreach (long index in window.ByIndex.Keys.OrderBy(key => key))
            {
                CommittedEntryFingerprint current = window.ByIndex[index];

                if (previous is not null && current.Term < previous.Term)
                {
                    throw Violation(
                        CommittedTermsNonDecreasing,
                        stepNumber,
                        $"On '{window.Endpoint}', committed index {current.LogId} carries term " +
                        $"{current.Term} (type '{current.LogType}') below index {previous.LogId} at " +
                        $"term {previous.Term} (type '{previous.LogType}'). An older term sits above " +
                        "a newer one in one node's own log.");
                }

                previous = current;
            }
        }
    }

    /// <summary>
    /// Checks <see cref="LeaderCompleteness"/> for every node currently claiming leadership.
    ///
    /// <para>Only indices inside the leader's own read range are judged. Below that range the
    /// leader may have compacted the entry, and calling that a violation would report a defect
    /// where the protocol did exactly what it should.</para>
    ///
    /// <para>An index the leader holds as a proposed row at or below its own commit index
    /// (<see cref="NodeCommittedWindow.AwaitingMarkerByIndex"/>) is present, not missing: the
    /// leader committed it at the propose quorum and its commit marker is not in the store yet.
    /// Such a row must still describe the entry the cluster committed. Reading it as a hole made
    /// this rule fire on a correct cluster (nightly run 43585112059, two seeds).</para>
    /// </summary>
    public static void CheckLeaderCompleteness(
        int stepNumber,
        IReadOnlyList<RaftPartitionView> views,
        IReadOnlyList<NodeCommittedWindow> windows,
        IReadOnlyDictionary<long, CommittedEntryFingerprint> recordedByIndex)
    {
        foreach (RaftPartitionView view in views)
        {
            if (view.Role != RaftNodeState.Leader)
                continue;

            NodeCommittedWindow? window = windows.FirstOrDefault(
                candidate => string.Equals(candidate.Endpoint, view.Endpoint, StringComparison.Ordinal));

            if (window is null || window.ByIndex.Count == 0)
                continue;

            foreach (KeyValuePair<long, CommittedEntryFingerprint> recorded in recordedByIndex)
            {
                if (recorded.Key < window.RangeStart || recorded.Key > window.RangeEnd)
                    continue;

                if (!window.ByIndex.TryGetValue(recorded.Key, out CommittedEntryFingerprint? held)
                    && (window.AwaitingMarkerByIndex is null
                        || !window.AwaitingMarkerByIndex.TryGetValue(recorded.Key, out held)))
                {
                    throw Violation(
                        LeaderCompleteness,
                        stepNumber,
                        $"Leader '{view.Endpoint}' (term {view.Term}) has no entry at committed index " +
                        $"{recorded.Key}, which '{recorded.Value.Endpoint}' committed at term " +
                        $"{recorded.Value.Term}. The read covered [{window.RangeStart}, " +
                        $"{window.RangeEnd}], so this is a hole rather than a compacted prefix.");
                }

                if (!held.DescribesSameEntryAs(recorded.Value))
                {
                    throw Violation(
                        LeaderCompleteness,
                        stepNumber,
                        $"Leader '{view.Endpoint}' holds a different entry at committed index " +
                        $"{recorded.Key}: term {held.Term} payload {held.PayloadHash}, against " +
                        $"term {recorded.Value.Term} payload {recorded.Value.PayloadHash} from " +
                        $"'{recorded.Value.Endpoint}'.");
                }
            }
        }
    }

    /// <summary>
    /// One node's log as read for the leader check: every entry the read returned, of any type,
    /// keyed by index, and the lowest index the read covered.
    /// </summary>
    /// <param name="Endpoint">The node.</param>
    /// <param name="RangeStart">Lowest index the read covered. Below it the node may have compacted.</param>
    /// <param name="RangeEnd">Highest index the read could have returned.</param>
    /// <param name="ByIndex">Entries the node holds, proposed or committed, keyed by index.</param>
    public sealed record NodeLogWindow(
        string Endpoint,
        long RangeStart,
        long RangeEnd,
        IReadOnlyDictionary<long, CommittedEntryFingerprint> ByIndex);

    /// <summary>
    /// Checks <see cref="LeaderCompleteness"/> against the current leader's whole log, not only its
    /// committed prefix.
    ///
    /// <para><b>Why a second check.</b> <see cref="CheckLeaderCompleteness"/> reads the leader's
    /// committed window, which ends at the leader's own commit index. A newly elected leader learns
    /// the commit point only when it commits its first entry, so its commit index is often behind
    /// entries the cluster already committed, and a leader that lacks one of those is never read.
    /// That is the straddling-voter end state: a straddling follower acknowledged a deposed leader's
    /// write, three of five nodes committed it, and the new leader, elected without it, sat with its
    /// commit index one below and the cluster stuck. Raft's property is about the log, so this check
    /// reads the log, and an entry held as proposed counts.</para>
    ///
    /// <para><b>Only the leader of the highest term is judged.</b> A leader cut off in a lower term
    /// can legally lack an entry that the rest of the cluster committed after it lost contact. A
    /// leader of the highest term among the views cannot: a commit needs a majority, and every
    /// majority holds a node with a term at least as high as the commit's. The views count only live
    /// nodes, and stored terms are floors, so a crash does not lower the highest term.</para>
    /// </summary>
    public static void CheckCurrentLeaderHoldsCommittedEntries(
        int stepNumber,
        IReadOnlyList<RaftPartitionView> views,
        IReadOnlyList<NodeLogWindow> leaderLogs,
        IReadOnlyDictionary<long, CommittedEntryFingerprint> recordedByIndex)
    {
        if (views.Count == 0 || recordedByIndex.Count == 0)
            return;

        long highestTerm = views.Max(view => view.Term);

        foreach (RaftPartitionView view in views)
        {
            if (view.Role != RaftNodeState.Leader || view.Term != highestTerm)
                continue;

            NodeLogWindow? log = leaderLogs.FirstOrDefault(
                candidate => string.Equals(candidate.Endpoint, view.Endpoint, StringComparison.Ordinal));

            if (log is null)
                continue;

            foreach ((long index, CommittedEntryFingerprint recorded) in recordedByIndex)
            {
                if (index < log.RangeStart || index > log.RangeEnd)
                    continue;

                if (!log.ByIndex.TryGetValue(index, out CommittedEntryFingerprint? held))
                {
                    throw Violation(
                        LeaderCompleteness,
                        stepNumber,
                        $"Leader '{view.Endpoint}' (term {view.Term}, commit {view.CommitIndex}) holds no " +
                        $"entry at index {index}, which '{recorded.Endpoint}' committed at term " +
                        $"{recorded.Term}. It was elected without a committed entry. The read of its log " +
                        $"covered [{log.RangeStart}, {log.RangeEnd}].");
                }

                if (!held.DescribesSameEntryAs(recorded))
                {
                    throw Violation(
                        LeaderCompleteness,
                        stepNumber,
                        $"Leader '{view.Endpoint}' (term {view.Term}) holds a different entry at index " +
                        $"{index}: term {held.Term} payload {held.PayloadHash}, against the committed term " +
                        $"{recorded.Term} payload {recorded.PayloadHash} from '{recorded.Endpoint}'.");
                }
            }
        }
    }

    /// <summary>
    /// Checks <see cref="QuiescentConvergence"/> across the nodes that are still running.
    ///
    /// <para>Call this at the end of a run, after faults have stopped and enough simulated time
    /// has passed for every timeout to expire. Calling it mid-run reports a disagreement that the
    /// protocol is entitled to have.</para>
    /// </summary>
    public static void CheckQuiescentConvergence(
        int stepNumber,
        IReadOnlyList<RaftPartitionView> views,
        IReadOnlyList<NodeCommittedWindow> windows)
    {
        if (views.Count < 2)
            return;

        RaftPartitionView reference = views[0];

        foreach (RaftPartitionView view in views.Skip(1))
        {
            if (view.CommitIndex != reference.CommitIndex)
            {
                throw Violation(
                    QuiescentConvergence,
                    stepNumber,
                    $"After quiescence '{reference.Endpoint}' is committed to {reference.CommitIndex} " +
                    $"and '{view.Endpoint}' to {view.CommitIndex}. The cluster did not converge.");
            }
        }

        // Frontiers can agree while the entries behind them do not. Compare the entries too,
        // over the index range every node's read actually covered.
        if (windows.Count < 2)
            return;

        long start = windows.Max(window => window.RangeStart);
        long end = windows.Min(window => window.RangeEnd);

        for (long index = start; index <= end; index++)
        {
            CommittedEntryFingerprint? first = null;

            foreach (NodeCommittedWindow window in windows)
            {
                if (!window.ByIndex.TryGetValue(index, out CommittedEntryFingerprint? held))
                    continue;

                if (first is null)
                {
                    first = held;
                    continue;
                }

                if (!first.DescribesSameEntryAs(held))
                {
                    throw Violation(
                        QuiescentConvergence,
                        stepNumber,
                        $"After quiescence index {index} differs: '{first.Endpoint}' holds term " +
                        $"{first.Term} payload {first.PayloadHash}, '{held.Endpoint}' holds term " +
                        $"{held.Term} payload {held.PayloadHash}.");
                }
            }
        }
    }

    /// <summary>
    /// Checks <see cref="CommittedEntriesAgree"/> over the committed entries themselves.
    ///
    /// <para>Each reading is compared against the first reading recorded at that index, so the
    /// check covers history and not only the current step: an entry that was committed twenty
    /// steps ago and has since been overwritten on one node still fails here.
    /// <paramref name="recordedByIndex"/> is updated in place and belongs to one run.</para>
    /// </summary>
    public static void CheckCommittedEntriesAgree(
        int stepNumber,
        IReadOnlyList<CommittedEntryFingerprint> fingerprints,
        Dictionary<long, CommittedEntryFingerprint> recordedByIndex)
    {
        foreach (CommittedEntryFingerprint fingerprint in fingerprints)
        {
            if (recordedByIndex.TryGetValue(fingerprint.LogId, out CommittedEntryFingerprint? recorded))
            {
                if (!recorded.DescribesSameEntryAs(fingerprint))
                {
                    throw Violation(
                        CommittedEntriesAgree,
                        stepNumber,
                        $"Committed index {fingerprint.LogId} disagrees across nodes. " +
                        $"'{recorded.Endpoint}' holds term {recorded.Term} type " +
                        $"'{recorded.LogType}' payload {recorded.PayloadHash}; " +
                        $"'{fingerprint.Endpoint}' holds term {fingerprint.Term} type " +
                        $"'{fingerprint.LogType}' payload {fingerprint.PayloadHash}.");
                }

                continue;
            }

            recordedByIndex[fingerprint.LogId] = fingerprint;
        }
    }

    /// <summary>
    /// Checks <see cref="CommittedEntriesAgree"/> over the rows a node that is not a leader holds as
    /// proposed at or below its own commit index
    /// (<see cref="NodeCommittedWindow.AwaitingMarkerByIndex"/>), against the committed entry the run
    /// recorded at that index.
    ///
    /// <para><b>Why a proposed row is judged at all.</b> The commit index a node publishes is a
    /// promise that the rows under it are the committed entries: a consumer that reads a follower's
    /// log up to it applies what it reads. A row whose commit marker did not land yet is the same
    /// entry and agrees. A deposed leader's row that the index covers while the new leader's
    /// replacement still waits on the disk does not agree, and
    /// <see cref="CheckCommittedEntriesAgree"/> never saw it, because it compares committed rows only
    /// (Kahuna simulation, seed 906: a follower published 10 while it held term 1 at 9, and the
    /// cluster committed term 3 there).</para>
    ///
    /// <para><b>What it does not do.</b> A proposed row never becomes the recorded entry, so an index
    /// no node holds as committed yet is not judged. A leader's rows are left to
    /// <see cref="CheckLeaderCompleteness"/>, which judges them the same way under its own rule.
    /// Runs after <see cref="CheckCommittedEntriesAgree"/>, which records the entries.</para>
    /// </summary>
    public static void CheckFollowerProposedRowsAgree(
        int stepNumber,
        IReadOnlyList<RaftPartitionView> views,
        IReadOnlyList<NodeCommittedWindow> windows,
        IReadOnlyDictionary<long, CommittedEntryFingerprint> recordedByIndex)
    {
        foreach (NodeCommittedWindow window in windows)
        {
            if (window.AwaitingMarkerByIndex is null || window.AwaitingMarkerByIndex.Count == 0)
                continue;

            bool leads = views.Any(view =>
                view.Role == RaftNodeState.Leader
                && string.Equals(view.Endpoint, window.Endpoint, StringComparison.Ordinal));

            if (leads)
                continue;

            foreach ((long index, CommittedEntryFingerprint held) in window.AwaitingMarkerByIndex.OrderBy(pair => pair.Key))
            {
                if (!recordedByIndex.TryGetValue(index, out CommittedEntryFingerprint? recorded))
                    continue;

                if (recorded.DescribesSameEntryAs(held))
                    continue;

                throw Violation(
                    CommittedEntriesAgree,
                    stepNumber,
                    $"Committed index {index} disagrees across nodes. " +
                    $"'{recorded.Endpoint}' holds term {recorded.Term} type " +
                    $"'{recorded.LogType}' payload {recorded.PayloadHash}; " +
                    $"'{held.Endpoint}' holds term {held.Term} type " +
                    $"'{held.LogType}' payload {held.PayloadHash} as a proposed row under its commit " +
                    $"index {window.RangeEnd}.");
            }
        }
    }

    /// <summary>
    /// Checks <see cref="LibraryInvariant"/>: the cluster recorded no node-local violation from the
    /// library. Reports the first one; the rest are almost always its consequences.
    /// </summary>
    public static void CheckNoLibraryInvariantViolation(
        int stepNumber,
        IReadOnlyList<RaftInvariantViolation> violations)
    {
        if (violations.Count == 0)
            return;

        RaftInvariantViolation first = violations[0];

        throw Violation(
            LibraryInvariant,
            stepNumber,
            $"Step {stepNumber}: the library reported {violations.Count} node-local invariant " +
            $"violation(s); the first is '{first.Invariant}' on {first.LocalEndpoint ?? "?"}/" +
            $"{first.PartitionId}: {first.Detail}. The run's later state is a consequence of this, " +
            "not a finding of its own.");
    }

    /// <summary>
    /// Checks <see cref="NoUnnecessarySnapshot"/>: no node imported a snapshot it did not need.
    /// Reports the first; later ones are usually the same peer being re-seeded again.
    /// </summary>
    public static void CheckNoUnnecessarySnapshot(
        int stepNumber,
        IReadOnlyList<UnnecessarySnapshotImport> imports)
    {
        if (imports.Count == 0)
            return;

        UnnecessarySnapshotImport first = imports[0];

        throw Violation(
            NoUnnecessarySnapshot,
            stepNumber,
            $"Step {stepNumber}: {imports.Count} snapshot install(s) were accepted by a node whose log " +
            $"backfill could still have repaired; the first, at step {first.StepNumber}, was on " +
            $"{first.Endpoint}/{first.PartitionId}, which held a contiguous resolved prefix through " +
            $"{first.HeldThrough} while the most compacted other log ({first.RetainedBy}) still began at " +
            $"{first.FirstRetainedElsewhere}. A backfill anchored at {first.HeldThrough + 1} would have been served.");
    }

    /// <summary>
    /// With <c>RaftConfiguration.MaxClockOffset</c> on, a node whose own wall clock is right never runs
    /// its hybrid logical clock (HLC) further ahead of that wall clock than the limit plus the slack of
    /// the restore floor.
    ///
    /// <para><b>Why this rule.</b> A Raft message carries the clock of its sender and the receiver merges
    /// it, so one node with a fast wall clock can move the HLC of every node. Nothing else reports that:
    /// all the clocks still agree, terms and logs stay correct, and every log rule passes. The harm is at
    /// the application, whose TTLs and leases stop measuring time.</para>
    ///
    /// <para><b>Why the slack.</b> A restore whose log lacks its newest entry merges a bound that is up to
    /// that much above the highest timestamp the node ever saw, and that merge has no limit on purpose. So
    /// a node may lead by both together, once, for a legal reason.</para>
    /// </summary>
    public const string HlcLeadBounded = "hlc-lead-bounded";

    /// <summary>
    /// How far the HLC of one node leads its own wall clock. Give only nodes whose wall clock was right
    /// for the whole run: a node keeps the highest value that its own clock ever had.
    /// </summary>
    /// <param name="Endpoint">The node.</param>
    /// <param name="LeadMilliseconds">Its HLC minus its wall clock, 0 when the HLC does not lead.</param>
    public sealed record NodeHlcLead(string Endpoint, long LeadMilliseconds);

    /// <summary>
    /// Checks <see cref="HlcLeadBounded"/> for the nodes in <paramref name="leads"/>.
    /// </summary>
    /// <param name="stepNumber">The step the readings were taken at.</param>
    /// <param name="leads">The readings.</param>
    /// <param name="boundMilliseconds">The limit plus the slack of the restore floor.</param>
    public static void CheckHlcLeadBounded(
        int stepNumber,
        IReadOnlyList<NodeHlcLead> leads,
        long boundMilliseconds)
    {
        foreach (NodeHlcLead lead in leads)
        {
            if (lead.LeadMilliseconds <= boundMilliseconds)
                continue;

            throw Violation(
                HlcLeadBounded,
                stepNumber,
                $"Step {stepNumber}: the hybrid logical clock of node '{lead.Endpoint}' leads its own wall " +
                $"clock by {lead.LeadMilliseconds} ms, and the bound is {boundMilliseconds} ms. The wall " +
                $"clock of this node was right for the whole run, so a peer moved its clock.");
        }
    }

    private static InvariantViolationException Violation(string name, int stepNumber, string message) =>
        new(name, message, stepNumber, selectedEvent: null, lastValidSnapshot: null, failingSnapshot: null);
}
