namespace Kommander.Tests.Simulation.Scenarios.Random;

/// <summary>
/// The vocabulary a random run draws from.
///
/// <para><b>Why an enumeration and not a delegate list.</b> Every action a run took must be
/// printable, comparable, and writable to a file. A run that failed is only useful if a reader can
/// see the sequence that produced it, and a closed vocabulary is what makes the sequence short
/// enough to read.</para>
///
/// <para>The four families are deliberate. Client operations produce the promises the history
/// checker measures. Network and storage faults damage what a node hears and what it holds, and
/// those are different failures. Lifecycle faults damage the node itself. Every family is paired
/// with the action that ends it, because a fault that never ends turns the rest of the run into a
/// study of one wedged cluster.</para>
/// </summary>
public enum RandomScenarioActionKind
{
    /// <summary>Let simulated time pass with the network working.</summary>
    Idle,

    /// <summary>
    /// Start a client append at the leader, cut the leader off while the call is still in flight,
    /// and take whatever answer the client eventually gets.
    ///
    /// <para>The only action that puts a client operation and a leadership change in the same
    /// moment. Everything else in this vocabulary happens between operations, and a client that is
    /// never mid-call cannot be told the wrong thing about one: the answers that matter are decided
    /// exactly when a proposal outlives the leader that accepted it. A whole family of defects — an
    /// appended entry reported as refused and then committed by the next leader — is unreachable
    /// without it.</para>
    /// </summary>
    AppendAcrossOutage,

    /// <summary>
    /// Start a client append at the leader, drop every acknowledgement coming back to it for a short
    /// window, then let the replies through again.
    ///
    /// <para>The followers receive the entries; only the replies are lost. The leader keeps its
    /// leadership and believes nobody took its proposal, so the proposal is resolved by a retry or
    /// by nothing at all — which is exactly the state a defect class lives in, where an unresolved
    /// proposal wedges a partition one index below its own.</para>
    ///
    /// <para>The acknowledgement direction alone, and that is the whole design. Cutting both
    /// directions drops the entries too, and ordinary replication then sends them again, so the
    /// leader never has to remember anything and the state is never reached. Measured: the
    /// both-directions version found nothing.</para>
    ///
    /// <para><b>Why this is not the same as the outage.</b> That action waits for a replacement
    /// leader, so the original never has to finish anything. This one gives the leader its cluster
    /// back and requires it to. The distinction is the whole point: one tests what the next leader
    /// inherits, the other tests what this leader still owes.</para>
    ///
    /// <para>The window is short on purpose. A leader with no quorum waits ten <b>real</b> seconds
    /// inside its quorum wait before reporting a timeout, so a long loss stops exploring and starts
    /// paying. Reconnecting within a couple of steps keeps the cost in simulated time.</para>
    /// </summary>
    AppendAcrossQuorumLoss,

    /// <summary>
    /// Cut the leader off in both directions until the rest of the cluster elects another one, then
    /// let it back.
    ///
    /// <para>This is how a run reaches an election deliberately, and it is the action that matters
    /// most. Several of this project's defects need a leader elected <b>after</b> the damage was
    /// done: a leader that committed the entries itself repairs a follower through a path a
    /// post-outage leader does not have, so a search that never changes leadership under fault
    /// cannot reach them.</para>
    ///
    /// <para>The leader alone, rather than the whole wire. Holding every link produces the same
    /// election and an unbounded backlog with it: nothing can complete, the senders keep sending,
    /// and releasing the pile costs minutes of real time per run. Measured at six minutes for one
    /// twelve-action plan before this became a targeted cut.</para>
    /// </summary>
    LeaderOutage,

    /// <summary>Append through the node that believes it leads.</summary>
    AppendAtLeader,

    /// <summary>
    /// Append through a node that does not lead. The answer must be a refusal, and a refused append
    /// must not appear in the log — which is a rule the checker owns and this action feeds.
    /// </summary>
    AppendAtFollower,

    /// <summary>Kill a node outright. It loses its fsync window and every belief it held.</summary>
    CrashNode,

    /// <summary>Bring a crashed node back over the store the crash left behind.</summary>
    RestartNode,

    /// <summary>Freeze a node the way <c>SIGSTOP</c> does: its traffic is stored, not lost.</summary>
    PauseNode,

    /// <summary>Thaw a paused node. Its whole backlog arrives at once.</summary>
    ResumeNode,

    /// <summary>Drop everything sent one way along one link.</summary>
    BlockLink,

    /// <summary>Restore a blocked link.</summary>
    UnblockLink,

    /// <summary>
    /// Deliver every message on one link several times. Raft claims its remote calls are
    /// idempotent, and a claim of idempotence is worth testing.
    ///
    /// <para>A copy count of one restores ordinary delivery, so this action also ends the fault it
    /// starts. That is why there is no separate name for the repair.</para>
    /// </summary>
    DuplicateLink,

    /// <summary>Refuse every write to one node's data partition, the way a full disk does.</summary>
    StarveDisk,

    /// <summary>Free a starved disk.</summary>
    FreeDisk,

    /// <summary>Fail a bounded number of writes and then recover on its own.</summary>
    FailWrites,

    /// <summary>Widen one node's fsync window, so a later crash takes more with it.</summary>
    SlowDisk,

    /// <summary>
    /// Ask the leader to write a checkpoint, which lets every node compact the log below it.
    ///
    /// <para>Without this a generated run never compacts at all, and the two rules about compaction
    /// — the floor rule and the committed-prefix rule's tolerance for a compacted head — sit there
    /// describing something that never happens. A rule nothing exercises is decoration.</para>
    ///
    /// <para>Compaction is where a follower can be left behind for good: once the leader has thrown
    /// away what a lagging replica still needs, the only way back is a snapshot. That is a whole
    /// family of failures the harness could not reach.</para>
    /// </summary>
    Checkpoint,

    /// <summary>
    /// Pin one node's log against compaction, whatever checkpoint it is told about.
    ///
    /// <para>The interesting state is a hold and a floor that disagree — a node keeping entries the
    /// cluster believes are gone. It impairs nothing on its own, so it does not spend the quorum
    /// budget.</para>
    /// </summary>
    HoldRetention,

    /// <summary>Let a pinned node compact again.</summary>
    ReleaseRetention,

    /// <summary>Close the fsync window again.</summary>
    FastDisk,

    /// <summary>
    /// Arm the leader's application export so that its next export never returns and ignores
    /// cancellation.
    ///
    /// <para>The shape of the Caraxes anchor-1 wedge: the application's export began with a drain
    /// that could not be cancelled, the snapshot transfer parked on it, and its in-flight guard
    /// then vetoed every later rescue of that follower. The library's repair is the per-step
    /// transfer timeout. Without this action no generated run can reach the state that repair
    /// exists for.</para>
    ///
    /// <para><b>Armed until used, and never healed by the runner.</b> The hang bites on the next
    /// export whenever it happens, usually long after the draw, because a follower must first fall
    /// below a floor. The heal phase leaves it armed on purpose: ending the hang is the library's
    /// job, and a runner that ended it would repair the state it is looking for. It takes no quorum
    /// budget — the leader still answers everything except the export.</para>
    /// </summary>
    HangSnapshotExport,

    /// <summary>
    /// Hold one follower's traffic, copy it on delivery instead of on send, and write one entry
    /// through the leader while it is held. The follower's first sight of the entry is then the
    /// committed row, because the leader commits it through the other follower and retypes it in
    /// place before the late copy.
    ///
    /// <para><b>What it models.</b> A leader's responder serializes a message when it takes it off
    /// its queue, not when the leader decides to send it. A responder that runs late therefore sends
    /// an entry typed <c>Committed</c> that the follower never saw as proposed (commit <c>367eac9</c>).
    /// Before the transport gave every receiver its own copy, shared objects produced this state by
    /// accident on every run and a crash could never lose what it depended on.</para>
    ///
    /// <para><b>Why it is paired with a crash.</b> The defects in this state are about what the
    /// follower keeps. Half the draws crash the follower at once and restart it, before any later
    /// synced write can carry its sync-off rows to disk, and the crash check then compares what the
    /// follower reported as durable with what its store kept. It takes the quorum budget while it
    /// holds the follower's traffic.</para>
    /// </summary>
    LateBroadcast,

    /// <summary>
    /// Let the cluster idle until the leader's partition quiesces, then cut the leader off in both
    /// directions for longer than the check-quorum window, until another node leads.
    ///
    /// <para><b>Why a variant of the outage and not the outage.</b> The plain outage cuts a leader
    /// that is heartbeating, so its followers notice at once. A quiesced leader sends nothing, its
    /// followers hear nothing either way, and only two mechanisms end its term: SWIM on the
    /// followers, and check-quorum on the leader, which must not count a quiesced silence as contact.
    /// The Kahuna lost-write bug (fixed in commit <c>14b564a</c>) was the second one
    /// failing: the leader refreshed its contact clock while quiesced, never stepped down, and kept
    /// accepting writes a new leader could not see.</para>
    ///
    /// <para><b>Why a client writes to the cut leader.</b> The defect loses a write only when a
    /// client reaches the old leader during the window. The action sends one append there and takes
    /// whatever answer it gets; the history checker decides whether that answer was a lie.</para>
    /// </summary>
    QuiescedLeaderOutage,

    /// <summary>
    /// Bring a crashed node back under the same endpoint with an empty store: its data directory is
    /// gone, and the roster still names it.
    ///
    /// <para>The heal of a crash, chosen instead of <see cref="RestartNode"/> in
    /// <c>BlankRestartPercent</c> of the crash draws. It models a Kahuna restart in which the
    /// leader kept the progress it recorded for the old incarnation, anchored every repair above
    /// what the blank node held, and the node never caught up (fixed in commit <c>3552ab9</c>). The
    /// stored vote goes too; see <c>SimulatedWAL.Wipe</c> for what Raft does not promise about that.</para>
    /// </summary>
    RestartNodeBlank,

    /// <summary>
    /// Start a client write at the leader, and at once ask the leader to hand leadership to a
    /// follower, which is then behind by the entry in flight. <c>Target</c> is the leader,
    /// <c>Secondary</c> the follower.
    ///
    /// <para><b>Why.</b> Fixed in commit <c>38a5e2b</c>: a transfer whose target was one entry
    /// behind answered <c>ReplicationFailed</c> at once, and the balancer dropped the answer, so leadership never
    /// moved. The vocabulary had no transfer at all, and no rule judged the answer of a call made
    /// under no fault. The runner's rule <c>transfer-definite-when-healthy</c> does now.</para>
    /// </summary>
    TransferLeadership,

    /// <summary>
    /// Read one node's application state through <c>ConfirmLocalApplicationAsync</c>, as a consumer
    /// serving reads from local state does. <c>Target</c> is the node, leader or follower.
    ///
    /// <para><b>Why.</b> Until this action, no simulated client read. A node that served stale state
    /// after confirming it was current broke no rule the harness had, because every rule read node
    /// state or the final log. The history checker judges each served read.</para>
    /// </summary>
    ReadAtNode,

    /// <summary>
    /// Read at the leader, cut it off in both directions, wait until another node leads, write one
    /// entry through the new leader, and then read at the cut leader while the cut holds.
    /// <c>Target</c> is the leader. The first read leaves a fresh confirmation behind, so a leader
    /// that reuses a confirmation for too long is also in scope.
    ///
    /// <para><b>Why.</b> A Jepsen-found shape: a leader cut off from the majority
    /// still believes it leads, and a read gated on that belief returns state without the writes the
    /// new leader acknowledged. A correct node refuses the read, because it cannot confirm with a
    /// quorum. A random read lands in this window almost never, so the action builds it.</para>
    /// </summary>
    ReadAtCutLeader,

    /// <summary>
    /// Build a ring partition in which one follower, the straddler, is in both majorities, elect a
    /// new leader on the far side with the straddler's vote, and then write at the old leader.
    /// <c>Target</c> is the old leader, <c>Secondary</c> the straddler. Needs five running nodes.
    ///
    /// <para><b>Why.</b> A Jepsen <c>majorities-ring</c> run: a follower that voted in
    /// a higher term kept its old term in memory and went on acknowledging the old leader, which then
    /// committed and acknowledged a write that the new leader overwrote. The state needs two majorities
    /// that share one node, so three nodes cannot reach it.</para>
    ///
    /// <para><b>How the nodes are placed.</b> Of the running nodes other than the old leader and the
    /// straddler, in endpoint order, the first stays with the old leader and the next two form the new
    /// side; any further nodes are not touched. The order of the election is fixed with the transport's
    /// traffic filter: the straddler cannot send vote requests, the old leader and the straddler cannot
    /// reach each other until the new side has a leader, and the new side reaches the straddler with
    /// election traffic only. See <c>TestStraddlingVoterScenarios</c> for each step and why it is
    /// needed.</para>
    /// </summary>
    RingPartitionWrite,

    /// <summary>
    /// Slow one node's disk down to <c>Value</c> milliseconds, write one entry at the leader, and
    /// crash the node while one of its sync writes waits on the disk. <c>Target</c> is the node,
    /// leader or follower. Its heal is the restart of an ordinary crash.
    ///
    /// <para><b>Why an action of its own.</b> The state is a crash inside a blocking sync write
    /// (<see cref="SimulatedWriteLatencyMode.Blocking"/>): a write the node never acknowledged,
    /// which the crash fails. A slow disk and a crash drawn apart almost never meet there, because a
    /// step barrier lets the write finish before the next action. On the leader the state is a
    /// commit at quorum whose own copy never reached the disk; on a follower it is an append that
    /// never answered. In the logical mode the crash only widens what is lost, so the action means
    /// most in the blocking families.</para>
    ///
    /// <para>The latency goes back to its old value after the crash, so the action leaves no slow
    /// disk behind it.</para>
    /// </summary>
    CrashDuringWrite,

    /// <summary>
    /// Step the wall clock of one node to <c>Value</c> milliseconds from the right time. Positive is
    /// ahead, negative is behind, and zero corrects the clock, so the kind is its own heal.
    ///
    /// <para><b>Why.</b> Until this action every simulated node read one clock, so no run reached a node
    /// with the wrong time. A Raft message carries the clock of its sender and the receiver merges it: one
    /// fast node moved the clock of every node, with no limit, and no rule about the log could see it.
    /// The rule <c>hlc-lead-bounded</c> does now.</para>
    ///
    /// <para>A correction does not undo a forward jump on the node itself. A hybrid logical clock never
    /// goes back, so the node keeps the high value until the right time reaches it, also after a restart.
    /// That state is part of what the action is for.</para>
    /// </summary>
    JumpClock,
}
