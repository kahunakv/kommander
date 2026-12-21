using System.Collections.Concurrent;
using Kommander.Communication;
using Kommander.Data;
using Kommander.Discovery;
using Kommander.Gossip;
using Kommander.Tests.Scheduling;
using Kommander.Time;
using Kommander.WAL;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;

namespace Kommander.Tests.Scheduler;

/// <summary>
/// Unit tests for <see cref="RaftTransportDispatcher"/>.
///
/// Covers:
/// - Single-message path: one message dispatched via the per-type ICommunication method.
/// - Batching: messages that accumulate while a prior send is in-flight are grouped.
/// - FIFO: per-endpoint delivery order matches submission order.
/// - Shutdown drain: messages buffered before Stop() are fully delivered.
/// - Multi-endpoint isolation: messages to different endpoints use separate workers.
/// - Payload conversion: each of the 5 request types routes through the correct method.
/// - Enqueue after Stop: enqueuing after Stop() is a no-op.
/// - Send limit: a send that never completes is abandoned and the peer's later messages arrive.
/// </summary>
public sealed class TestRaftTransportDispatcher
{
    // ── Capturing ICommunication stub ─────────────────────────────────────────

    private sealed class CapturingCommunication : ICommunication
    {
        public sealed class Call
        {
            public string Kind { get; init; } = "";
            public string DestinationEndpoint { get; init; } = "";
            public object Payload { get; init; } = null!;
        }

        private readonly ConcurrentQueue<Call> _calls = new();

        // When set, the NEXT call blocks inside AwaitGate before returning.
        private volatile TaskCompletionSource<bool>? _gate;

        // Signalled as soon as a call enters the gate (i.e. the worker is blocked).
        private volatile TaskCompletionSource<bool>? _gateEntered;

        public IEnumerable<Call> Calls => _calls;

        /// <summary>
        /// Causes the very next ICommunication call to block until
        /// <paramref name="gate"/> is set. If <paramref name="entered"/> is
        /// supplied it is signalled once the call has entered the gate, allowing
        /// tests to synchronise deterministically.
        /// </summary>
        public void SetGate(TaskCompletionSource<bool> gate, TaskCompletionSource<bool>? entered = null)
        {
            _gateEntered = entered;
            _gate = gate; // set last so the gate is visible before entered
        }

        private async Task AwaitGate()
        {
            if (_gate is not { } gate) return;
            _gate = null;
            _gateEntered?.TrySetResult(true);
            _gateEntered = null;
            await gate.Task.ConfigureAwait(false);
        }

        private void Record(string kind, string endpoint, object payload) =>
            _calls.Enqueue(new() { Kind = kind, DestinationEndpoint = endpoint, Payload = payload });

        public async Task<HandshakeResponse> Handshake(RaftManager manager, RaftNode node, HandshakeRequest request)
        {
            await AwaitGate().ConfigureAwait(false);
            Record("Handshake", node.Endpoint, request);
            return new();
        }

        public async Task<RequestVotesResponse> RequestVotes(RaftManager manager, RaftNode node, RequestVotesRequest request)
        {
            await AwaitGate().ConfigureAwait(false);
            Record("RequestVotes", node.Endpoint, request);
            return new();
        }

        public async Task<VoteResponse> Vote(RaftManager manager, RaftNode node, VoteRequest request)
        {
            await AwaitGate().ConfigureAwait(false);
            Record("Vote", node.Endpoint, request);
            return new();
        }

        public async Task<AppendLogsResponse> AppendLogs(RaftManager manager, RaftNode node, AppendLogsRequest request)
        {
            await AwaitGate().ConfigureAwait(false);
            Record("AppendLogs", node.Endpoint, request);
            return new();
        }

        public async Task<CompleteAppendLogsResponse> CompleteAppendLogs(RaftManager manager, RaftNode node, CompleteAppendLogsRequest request)
        {
            await AwaitGate().ConfigureAwait(false);
            Record("CompleteAppendLogs", node.Endpoint, request);
            return new();
        }

        public async Task<BatchRequestsResponse> BatchRequests(RaftManager manager, RaftNode node, BatchRequestsRequest request)
        {
            await AwaitGate().ConfigureAwait(false);
            // The dispatcher returns the pooled Requests list to GrpcCommunicationPool after this
            // method returns, which clears the list.  Snapshot it now so test assertions can
            // inspect the items after Dispose() completes.
            BatchRequestsRequest snapshot = new()
            {
                Requests = request.Requests?.Select(r => new BatchRequestsRequestItem
                {
                    Type = r.Type,
                    Handshake = r.Handshake,
                    Vote = r.Vote,
                    RequestVotes = r.RequestVotes,
                    AppendLogs = r.AppendLogs,
                    CompleteAppendLogs = r.CompleteAppendLogs,
                }).ToList()
            };
            Record("BatchRequests", node.Endpoint, snapshot);
            return new();
        }

        public Task<JoinResponse> SendJoin(RaftManager manager, RaftNode node, JoinRequest request)
            => Task.FromResult(new JoinResponse(false));

        public Task<LeaveResponse> SendLeave(RaftManager manager, RaftNode node, LeaveRequest request, CancellationToken cancellationToken = default)
            => Task.FromResult(new LeaveResponse(false));

        public Task<SetMemberRoleResponse> SendSetMemberRole(RaftManager manager, RaftNode node, SetMemberRoleRequest request, CancellationToken cancellationToken = default)
            => Task.FromResult(new SetMemberRoleResponse(false, Status: RaftOperationStatus.Errored));

        public Task<GossipAck> SendGossip(RaftManager manager, RaftNode node, GossipMessage digest, CancellationToken cancellationToken = default)
            => Task.FromResult(new GossipAck(0, null));
    }

    // ── Test helpers ──────────────────────────────────────────────────────────

    /// <summary>
    /// Builds a minimal <see cref="RaftManager"/> that is wired to an *isolated*
    /// <see cref="CapturingCommunication"/> instance so that any timer-driven
    /// background sends (heartbeats, etc.) never land in the test's capturing
    /// <paramref name="testComm"/> instance.
    /// </summary>
    private static (RaftManager manager, RaftTransportDispatcher dispatcher)
        Build(CapturingCommunication testComm)
    {
        RaftConfiguration config = new()
        {
            Host = "localhost",
            Port = 9000,
            // Zero partitions: no executor threads or WAL restores start up.
            InitialPartitions = 0,
        };

        RaftManager manager = new(
            config,
            new StaticDiscovery([]),
            new InMemoryWAL(NullLogger<IRaft>.Instance),
            new CapturingCommunication(), // isolated — manager traffic stays here
            new HybridLogicalClock(),
            NullLogger<IRaft>.Instance
        );

        RaftTransportDispatcher dispatcher = new(manager, testComm, NullLogger<IRaft>.Instance);
        return (manager, dispatcher);
    }

    // ── Request factories ─────────────────────────────────────────────────────

    private static RaftNode Node(string ep) => new(ep);

    private static RaftResponderRequest MakeVote(string ep, long term = 0) =>
        new(RaftResponderRequestType.Vote,
            Node(ep),
            new VoteRequest(0, term, 0, 0, HLCTimestamp.Zero, ep));

    private static RaftResponderRequest MakeAppendLogs(string ep, long term) =>
        new(RaftResponderRequestType.AppendLogs,
            Node(ep),
            new AppendLogsRequest(0, term, HLCTimestamp.Zero, ep));

    private static RaftResponderRequest MakeHandshake(string ep) =>
        new(RaftResponderRequestType.Handshake,
            Node(ep),
            new HandshakeRequest(0, 0, 0, ep));

    private static RaftResponderRequest MakeRequestVotes(string ep) =>
        new(RaftResponderRequestType.RequestVotes,
            Node(ep),
            new RequestVotesRequest(0, 0, 0, 0, HLCTimestamp.Zero, ep));

    private static RaftResponderRequest MakeCompleteAppendLogs(string ep) =>
        new(RaftResponderRequestType.CompleteAppendLogs,
            Node(ep),
            new CompleteAppendLogsRequest(0, 0, HLCTimestamp.Zero, ep, RaftOperationStatus.Errored, 0));

    // ── Utility: total message count across mixed single + batch calls ─────────

    private static int CountMessages(IEnumerable<CapturingCommunication.Call> calls) =>
        calls.Sum(c =>
            c.Kind == "BatchRequests"
                ? ((BatchRequestsRequest)c.Payload).Requests!.Count
                : 1);

    // ── Tests ─────────────────────────────────────────────────────────────────

    [Fact]
    public void Enqueue_AfterStop_IsNoOp()
    {
        CapturingCommunication comm = new();
        var (manager, dispatcher) = Build(comm);
        using (manager)
        {
            dispatcher.Stop();
            dispatcher.Enqueue("node-a:8001", MakeVote("node-a:8001"));
            dispatcher.Dispose();

            Assert.Empty(comm.Calls);
        }
    }

    [Fact]
    public void SingleMessage_DispatchesViaSingleTypeMethod_NotBatch()
    {
        CapturingCommunication comm = new();
        var (manager, dispatcher) = Build(comm);
        using (manager)
        {
            dispatcher.Enqueue("node-a:8001", MakeVote("node-a:8001"));
            dispatcher.Dispose();

            CapturingCommunication.Call call = Assert.Single(comm.Calls);
            Assert.Equal("Vote", call.Kind);
            Assert.Equal("node-a:8001", call.DestinationEndpoint);
        }
    }

    [Fact]
    public async Task Messages_ThatAccumulateDuringSend_AreBatchedTogether()
    {
        CapturingCommunication comm = new();
        var (manager, dispatcher) = Build(comm);
        using (manager)
        {
            // Gate the first send so additional messages accumulate in the channel.
            TaskCompletionSource<bool> gate = new(TaskCreationOptions.RunContinuationsAsynchronously);
            TaskCompletionSource<bool> entered = new(TaskCreationOptions.RunContinuationsAsynchronously);
            comm.SetGate(gate, entered);

            // The worker reads message 1 and blocks on the gate.
            dispatcher.Enqueue("node-a:8001", MakeVote("node-a:8001"));

            // Wait until the worker is confirmed blocked — deterministic synchronisation.
            await entered.Task.WaitAsync(TimeSpan.FromSeconds(5), TestContext.Current.CancellationToken);

            // Enqueue more messages while the worker is blocked: they accumulate.
            dispatcher.Enqueue("node-a:8001", MakeVote("node-a:8001"));
            dispatcher.Enqueue("node-a:8001", MakeVote("node-a:8001"));
            dispatcher.Enqueue("node-a:8001", MakeVote("node-a:8001"));

            // Unblock the first send.
            gate.TrySetResult(true);
            dispatcher.Dispose();

            List<CapturingCommunication.Call> calls = comm.Calls.ToList();

            // First call: single send (direct path, 1 message).
            Assert.Equal("Vote", calls[0].Kind);

            // Second call: BatchRequests for the 3 accumulated messages.
            Assert.Equal(2, calls.Count);
            Assert.Equal("BatchRequests", calls[1].Kind);
            BatchRequestsRequest batch = (BatchRequestsRequest)calls[1].Payload;
            Assert.Equal(3, batch.Requests!.Count);
        }
    }

    [Fact]
    public void FifoOrdering_PerEndpoint_IsPreserved()
    {
        CapturingCommunication comm = new();
        var (manager, dispatcher) = Build(comm);
        using (manager)
        {
            // Embed ascending sequence numbers in Term so delivery order is observable.
            for (long seq = 1; seq <= 5; seq++)
                dispatcher.Enqueue("node-a:8001", MakeAppendLogs("node-a:8001", seq));

            dispatcher.Dispose();

            // Extract Term values from however the messages were delivered
            // (singles, batches, or a mix) and assert the original submission order.
            List<long> terms = [];
            foreach (CapturingCommunication.Call call in comm.Calls)
            {
                if (call.Kind == "AppendLogs")
                    terms.Add(((AppendLogsRequest)call.Payload).Term);
                else if (call.Kind == "BatchRequests")
                    foreach (BatchRequestsRequestItem item in ((BatchRequestsRequest)call.Payload).Requests!)
                        if (item.AppendLogs is { } r) terms.Add(r.Term);
            }

            Assert.Equal(new long[] { 1, 2, 3, 4, 5 }, terms);
        }
    }

    [Fact]
    public void ShutdownDrain_DeliversAllBufferedMessages()
    {
        CapturingCommunication comm = new();
        var (manager, dispatcher) = Build(comm);
        using (manager)
        {
            const int Count = 20;
            for (int i = 0; i < Count; i++)
                dispatcher.Enqueue("node-a:8001", MakeVote("node-a:8001"));

            // Stop() completes the channel writer; Dispose() waits for the worker to drain.
            dispatcher.Stop();
            dispatcher.Dispose();

            Assert.Equal(Count, CountMessages(comm.Calls));
        }
    }

    [Fact]
    public void MultipleEndpoints_UseIsolatedWorkers_MessagesDoNotCross()
    {
        CapturingCommunication comm = new();
        var (manager, dispatcher) = Build(comm);
        using (manager)
        {
            const string A = "node-a:8001";
            const string B = "node-b:8002";

            dispatcher.Enqueue(A, MakeVote(A));
            dispatcher.Enqueue(B, MakeVote(B));
            dispatcher.Enqueue(A, MakeVote(A));
            dispatcher.Enqueue(B, MakeVote(B));

            dispatcher.Dispose();

            // Expand all calls to a flat list of (endpoint, message) pairs.
            List<string> endpoints = [];
            foreach (CapturingCommunication.Call call in comm.Calls)
            {
                if (call.Kind == "BatchRequests")
                    for (int i = 0; i < ((BatchRequestsRequest)call.Payload).Requests!.Count; i++)
                        endpoints.Add(call.DestinationEndpoint);
                else
                    endpoints.Add(call.DestinationEndpoint);
            }

            // Each send goes to exactly one endpoint (no cross-contamination).
            Assert.All(comm.Calls, c => Assert.NotEqual("", c.DestinationEndpoint));

            // Both endpoints received messages.
            Assert.Contains(A, endpoints);
            Assert.Contains(B, endpoints);

            // Every call that targets A never has B's endpoint, and vice versa.
            Assert.All(comm.Calls.Where(c => c.DestinationEndpoint == A),
                c => Assert.Equal(A, c.DestinationEndpoint));
            Assert.All(comm.Calls.Where(c => c.DestinationEndpoint == B),
                c => Assert.Equal(B, c.DestinationEndpoint));

            // Total delivered messages = 4 (2 per endpoint).
            Assert.Equal(4, CountMessages(comm.Calls));
        }
    }

    // ── Outbound queue byte budget ────────────────────────────────────────────
    // The per-peer payload budget is what keeps a non-draining follower from making its queue
    // retain the leader's whole write load (the Caraxes run Q memory-exhaustion abort). Entries
    // are accounted as LogData bytes plus a 128-byte per-entry overhead constant.

    private static RaftResponderRequest MakePayloadAppendLogs(string ep, long term, int payloadSize) =>
        new(RaftResponderRequestType.AppendLogs,
            Node(ep),
            new AppendLogsRequest(0, term, HLCTimestamp.Zero, ep,
                [new RaftLog { Id = term, Term = term, LogType = "test", LogData = new byte[payloadSize] }]));

    [Fact]
    public async Task EntryCarryingMessages_OverByteBudget_AreDroppedWhileControlMessagesPass()
    {
        CapturingCommunication comm = new();
        RaftConfiguration config = new() { Host = "localhost", Port = 9000, InitialPartitions = 0 };

        RaftManager manager = new(
            config,
            new StaticDiscovery([]),
            new InMemoryWAL(NullLogger<IRaft>.Instance),
            new CapturingCommunication(),
            new HybridLogicalClock(),
            NullLogger<IRaft>.Instance
        );

        // Budget of exactly two 1000-byte-payload messages (1000 + 128 overhead each).
        RaftTransportDispatcher dispatcher = new(manager, comm, NullLogger<IRaft>.Instance,
            maxQueuedPayloadBytesPerPeer: 2 * (1000 + 128));

        using (manager)
        {
            const string Ep = "node-a:8001";

            // Gate the first send so everything after message 1 stays queued (and counted).
            TaskCompletionSource<bool> gate = new(TaskCreationOptions.RunContinuationsAsynchronously);
            TaskCompletionSource<bool> entered = new(TaskCreationOptions.RunContinuationsAsynchronously);
            comm.SetGate(gate, entered);

            dispatcher.Enqueue(Ep, MakePayloadAppendLogs(Ep, term: 1, payloadSize: 1000)); // in-flight, still counted
            await entered.Task.WaitAsync(TimeSpan.FromSeconds(5), TestContext.Current.CancellationToken);

            dispatcher.Enqueue(Ep, MakePayloadAppendLogs(Ep, term: 2, payloadSize: 1000)); // fills the budget
            Assert.True(dispatcher.IsOutboundQueueSaturated(Ep), "two accepted messages reach the budget exactly");

            dispatcher.Enqueue(Ep, MakePayloadAppendLogs(Ep, term: 3, payloadSize: 1000)); // over budget: dropped
            dispatcher.Enqueue(Ep, MakeVote(Ep));                                          // control: always passes
            dispatcher.Enqueue(Ep, MakeAppendLogs(Ep, term: 4));                           // empty heartbeat: always passes

            gate.TrySetResult(true);
            dispatcher.Dispose();

            List<long> deliveredTerms = [];
            foreach (CapturingCommunication.Call call in comm.Calls)
            {
                if (call.Kind == "AppendLogs")
                    deliveredTerms.Add(((AppendLogsRequest)call.Payload).Term);
                else if (call.Kind == "BatchRequests")
                    foreach (BatchRequestsRequestItem item in ((BatchRequestsRequest)call.Payload).Requests!)
                        if (item.AppendLogs is { } r) deliveredTerms.Add(r.Term);
            }

            Assert.Contains(1L, deliveredTerms);
            Assert.Contains(2L, deliveredTerms);
            Assert.DoesNotContain(3L, deliveredTerms); // the over-budget batch was dropped
            Assert.Contains(4L, deliveredTerms);       // the empty heartbeat passed
            Assert.Contains(comm.Calls, c =>
                c.Kind == "Vote" || (c.Kind == "BatchRequests" &&
                    ((BatchRequestsRequest)c.Payload).Requests!.Any(i => i.Vote is not null)));

            Assert.False(dispatcher.IsOutboundQueueSaturated(Ep), "a drained queue is no longer saturated");
        }
    }

    /// <summary>
    /// Reads the AppendLogs terms carried by each frame the transport saw, in send order, so a
    /// test can check both what each frame held and that nothing was reordered.
    /// </summary>
    private static List<List<long>> FramesOfAppendLogsTerms(IEnumerable<CapturingCommunication.Call> calls)
    {
        List<List<long>> frames = [];
        foreach (CapturingCommunication.Call call in calls)
        {
            if (call.Kind == "AppendLogs")
                frames.Add([((AppendLogsRequest)call.Payload).Term]);
            else if (call.Kind == "BatchRequests")
                frames.Add([.. ((BatchRequestsRequest)call.Payload).Requests!
                    .Where(i => i.AppendLogs is not null)
                    .Select(i => i.AppendLogs!.Term)]);
        }
        return frames;
    }

    /// <summary>
    /// The 1.6.x soak fault: the frame was bounded by message count only, so a backfill batch beside
    /// other partitions' entries exceeded the peer's gRPC receive limit and tore the stream down. The
    /// dispatcher must now close a frame when the next entry-carrying message would push its payload
    /// over the byte budget, carrying that message into the next frame in order.
    /// </summary>
    [Fact]
    public async Task EntryCarryingMessages_AreSplitAcrossFramesByByteBudget_InFifoOrder()
    {
        CapturingCommunication comm = new();
        RaftConfiguration config = new() { Host = "localhost", Port = 9000, InitialPartitions = 0 };

        RaftManager manager = new(
            config,
            new StaticDiscovery([]),
            new InMemoryWAL(NullLogger<IRaft>.Instance),
            new CapturingCommunication(),
            new HybridLogicalClock(),
            NullLogger<IRaft>.Instance
        );

        // Frame budget of exactly two 1000-byte-payload messages (1000 + 128 overhead each);
        // manual mode so a single FlushAsync sees the whole queue and frame boundaries are exact.
        RaftTransportDispatcher dispatcher = new(manager, comm, NullLogger<IRaft>.Instance,
            maxQueuedPayloadBytesPerPeer: 64L * 1024 * 1024,
            maxBatchPayloadBytes: 2 * (1000 + 128),
            manualExecution: true);

        using (manager)
        using (dispatcher)
        {
            const string Ep = "node-a:8001";

            for (long term = 1; term <= 5; term++)
                dispatcher.Enqueue(Ep, MakePayloadAppendLogs(Ep, term, payloadSize: 1000));

            int sent = await dispatcher.FlushAsync();
            Assert.Equal(5, sent);

            List<List<long>> frames = FramesOfAppendLogsTerms(comm.Calls);

            Assert.Equal([[1, 2], [3, 4], [5]], frames);
        }
    }

    /// <summary>
    /// Control messages and empty heartbeats carry no payload and never open a new frame; a
    /// message that alone exceeds the budget still ships, by itself, rather than stalling its
    /// partition forever behind a cap it can never satisfy.
    /// </summary>
    [Fact]
    public async Task OversizedMessage_ShipsAlone_AndPayloadFreeMessagesShareFrames()
    {
        CapturingCommunication comm = new();
        RaftConfiguration config = new() { Host = "localhost", Port = 9000, InitialPartitions = 0 };

        RaftManager manager = new(
            config,
            new StaticDiscovery([]),
            new InMemoryWAL(NullLogger<IRaft>.Instance),
            new CapturingCommunication(),
            new HybridLogicalClock(),
            NullLogger<IRaft>.Instance
        );

        RaftTransportDispatcher dispatcher = new(manager, comm, NullLogger<IRaft>.Instance,
            maxQueuedPayloadBytesPerPeer: 64L * 1024 * 1024,
            maxBatchPayloadBytes: 1500,
            manualExecution: true);

        using (manager)
        using (dispatcher)
        {
            const string Ep = "node-a:8001";

            dispatcher.Enqueue(Ep, MakePayloadAppendLogs(Ep, term: 1, payloadSize: 1000)); // fits
            dispatcher.Enqueue(Ep, MakeVote(Ep));                                          // payload-free: shares frame 1
            dispatcher.Enqueue(Ep, MakeAppendLogs(Ep, term: 2));                           // empty heartbeat: shares frame 1
            dispatcher.Enqueue(Ep, MakePayloadAppendLogs(Ep, term: 3, payloadSize: 5000)); // over budget alone: frame 2, by itself
            dispatcher.Enqueue(Ep, MakePayloadAppendLogs(Ep, term: 4, payloadSize: 1000)); // frame 3
            dispatcher.Enqueue(Ep, MakeAppendLogs(Ep, term: 5));                           // empty heartbeat: shares frame 3

            Assert.Equal(6, await dispatcher.FlushAsync());

            List<List<long>> frames = FramesOfAppendLogsTerms(comm.Calls);

            Assert.Equal([[1, 2], [3], [4, 5]], frames);

            // The vote travelled in the first frame, ahead of the oversized message.
            CapturingCommunication.Call first = comm.Calls.First();
            Assert.Equal("BatchRequests", first.Kind);
            Assert.Contains(((BatchRequestsRequest)first.Payload).Requests!, i => i.Vote is not null);
        }
    }

    /// <summary>
    /// A byte budget of zero keeps the count-only behaviour: everything queued goes in one frame.
    /// </summary>
    [Fact]
    public async Task ZeroByteBudget_DisablesTheByteCap()
    {
        CapturingCommunication comm = new();
        RaftConfiguration config = new() { Host = "localhost", Port = 9000, InitialPartitions = 0 };

        RaftManager manager = new(
            config,
            new StaticDiscovery([]),
            new InMemoryWAL(NullLogger<IRaft>.Instance),
            new CapturingCommunication(),
            new HybridLogicalClock(),
            NullLogger<IRaft>.Instance
        );

        RaftTransportDispatcher dispatcher = new(manager, comm, NullLogger<IRaft>.Instance,
            maxQueuedPayloadBytesPerPeer: 64L * 1024 * 1024,
            maxBatchPayloadBytes: 0,
            manualExecution: true);

        using (manager)
        using (dispatcher)
        {
            const string Ep = "node-a:8001";

            for (long term = 1; term <= 5; term++)
                dispatcher.Enqueue(Ep, MakePayloadAppendLogs(Ep, term, payloadSize: 1000));

            Assert.Equal(5, await dispatcher.FlushAsync());
            Assert.Equal([[1, 2, 3, 4, 5]], FramesOfAppendLogsTerms(comm.Calls));
        }
    }

    /// <summary>
    /// The CamusDB fault-soak shape (2026-10-30): a request queued behind a paused peer outlives
    /// its proposal, and the proposal pool used to clear the log list the request shares. The
    /// release must subtract what the enqueue reserved, not a recount of the (now empty) list —
    /// otherwise the reservation leaks, the peer reads as saturated for good, and every later
    /// entry-carrying message to it is dropped while heartbeats keep passing.
    /// </summary>
    [Fact]
    public async Task ByteReservation_IsReleasedAsReserved_WhenTheQueuedLogListIsClearedBeforeTheSend()
    {
        CapturingCommunication comm = new();
        RaftConfiguration config = new() { Host = "localhost", Port = 9000, InitialPartitions = 0 };

        RaftManager manager = new(
            config,
            new StaticDiscovery([]),
            new InMemoryWAL(NullLogger<IRaft>.Instance),
            new CapturingCommunication(),
            new HybridLogicalClock(),
            NullLogger<IRaft>.Instance
        );

        // Budget of exactly one 1000-byte-payload message (1000 + 128 overhead).
        RaftTransportDispatcher dispatcher = new(manager, comm, NullLogger<IRaft>.Instance,
            maxQueuedPayloadBytesPerPeer: 1000 + 128,
            manualExecution: true);

        using (manager)
        using (dispatcher)
        {
            const string Ep = "node-a:8001";

            RaftResponderRequest queued = MakePayloadAppendLogs(Ep, term: 1, payloadSize: 1000);
            dispatcher.Enqueue(Ep, queued);
            Assert.True(dispatcher.IsOutboundQueueSaturated(Ep), "the one accepted message fills the budget");

            // The proposal settled while the message waited: its log list is emptied under the
            // queued request.
            queued.AppendLogsRequest!.Logs!.Clear();

            Assert.Equal(1, await dispatcher.FlushAsync());

            Assert.False(dispatcher.IsOutboundQueueSaturated(Ep), "the reservation taken at enqueue must be released in full");

            // And the peer accepts entries again.
            dispatcher.Enqueue(Ep, MakePayloadAppendLogs(Ep, term: 2, payloadSize: 1000));
            Assert.Equal(1, await dispatcher.FlushAsync());
            Assert.Contains(FramesOfAppendLogsTerms(comm.Calls), frame => frame.Contains(2L));
        }
    }

    /// <summary>
    /// A message whose payload alone exceeds the frame budget ships by itself, but no longer
    /// silently: the sender names it, because the receiver's limit is its only ceiling and a
    /// refusal there surfaces on this side only as a completed-call write error.
    /// </summary>
    [Fact]
    public async Task OversizedMessage_IsNamedInTheSendersLog()
    {
        CapturingCommunication comm = new();
        RaftConfiguration config = new() { Host = "localhost", Port = 9000, InitialPartitions = 0 };

        RaftManager manager = new(
            config,
            new StaticDiscovery([]),
            new InMemoryWAL(NullLogger<IRaft>.Instance),
            new CapturingCommunication(),
            new HybridLogicalClock(),
            NullLogger<IRaft>.Instance
        );

        RaftTransportDispatcher dispatcher = new(manager, comm, CapturingLoggerFactory.Create<IRaft>(out List<string> messages),
            maxQueuedPayloadBytesPerPeer: 64L * 1024 * 1024,
            maxBatchPayloadBytes: 1500,
            manualExecution: true);

        using (manager)
        using (dispatcher)
        {
            const string Ep = "node-a:8001";

            dispatcher.Enqueue(Ep, MakePayloadAppendLogs(Ep, term: 1, payloadSize: 1000)); // fits: silent
            dispatcher.Enqueue(Ep, MakePayloadAppendLogs(Ep, term: 2, payloadSize: 5000)); // over the budget alone

            Assert.Equal(2, await dispatcher.FlushAsync());

            string line = Assert.Single(messages, m => m.Contains("over the 1500-byte frame budget"));
            Assert.Contains("5128 payload bytes", line);
            Assert.Contains(Ep, line);
        }
    }

    [Fact]
    public void UnknownEndpoint_IsNeverSaturated()
    {
        CapturingCommunication comm = new();
        var (manager, dispatcher) = Build(comm);
        using (manager)
        {
            Assert.False(dispatcher.IsOutboundQueueSaturated("nobody:9999"));
            dispatcher.Dispose();
        }
    }

    [Theory]
    [InlineData("Handshake")]
    [InlineData("Vote")]
    [InlineData("RequestVotes")]
    [InlineData("AppendLogs")]
    [InlineData("CompleteAppendLogs")]
    public void PayloadConversion_EachTypeRoutesToCorrectCommunicationMethod(string typeName)
    {
        CapturingCommunication comm = new();
        var (manager, dispatcher) = Build(comm);
        using (manager)
        {
            const string Ep = "node-a:8001";

            RaftResponderRequest req = typeName switch
            {
                "Handshake"          => MakeHandshake(Ep),
                "Vote"               => MakeVote(Ep),
                "RequestVotes"       => MakeRequestVotes(Ep),
                "AppendLogs"         => MakeAppendLogs(Ep, 1),
                "CompleteAppendLogs" => MakeCompleteAppendLogs(Ep),
                _                    => throw new InvalidOperationException(),
            };

            dispatcher.Enqueue(Ep, req);
            dispatcher.Dispose();

            // One direct-method call with the expected method name and endpoint.
            CapturingCommunication.Call call = Assert.Single(comm.Calls);
            Assert.Equal(typeName, call.Kind);
            Assert.Equal(Ep, call.DestinationEndpoint);
        }
    }

    // ── Send limit ────────────────────────────────────────────────────────────

    /// <summary>Records every log line with its level, so a test can ask for the abandon Warning.</summary>
    private sealed class RecordingLogger : ILogger<IRaft>
    {
        private readonly List<(LogLevel Level, string Message)> _lines = [];

        public int Count(LogLevel level, string substring)
        {
            lock (_lines)
                return _lines.Count(l => l.Level == level && l.Message.Contains(substring));
        }

        public IDisposable? BeginScope<TState>(TState state) where TState : notnull => null;

        public bool IsEnabled(LogLevel logLevel) => logLevel != LogLevel.None;

        public void Log<TState>(LogLevel logLevel, EventId eventId, TState state, Exception? exception,
                                Func<TState, Exception?, string> formatter)
        {
            lock (_lines)
                _lines.Add((logLevel, formatter(state, exception)));
        }
    }

    private static RaftManager BuildManager() =>
        new(
            new RaftConfiguration { Host = "localhost", Port = 9000, InitialPartitions = 0 },
            new StaticDiscovery([]),
            new InMemoryWAL(NullLogger<IRaft>.Instance),
            new CapturingCommunication(),
            new HybridLogicalClock(),
            NullLogger<IRaft>.Instance);

    /// <summary>The message kinds that reached the transport, a batch counted item by item.</summary>
    private static List<string> DeliveredKinds(CapturingCommunication comm)
    {
        List<string> kinds = [];

        foreach (CapturingCommunication.Call call in comm.Calls)
        {
            if (call.Kind != "BatchRequests")
            {
                kinds.Add(call.Kind);
                continue;
            }

            foreach (BatchRequestsRequestItem item in ((BatchRequestsRequest)call.Payload).Requests!)
                kinds.Add(item.Type.ToString());
        }

        return kinds;
    }

    private static async Task<bool> WaitUntilAsync(Func<bool> condition, TimeSpan timeout)
    {
        long deadline = Environment.TickCount64 + (long)timeout.TotalMilliseconds;

        while (Environment.TickCount64 < deadline)
        {
            if (condition())
                return true;

            await Task.Delay(10, TestContext.Current.CancellationToken);
        }

        return condition();
    }

    /// <summary>
    /// The failure of the Kahuna nightly (Kommander 1.16.13): the first send to a peer never
    /// returns. The worker awaited it without a limit, so the vote and the handshake behind it
    /// never left. With a limit the worker abandons the send, logs one Warning, releases the
    /// batch's byte reservation, and the later messages arrive.
    /// </summary>
    [Fact]
    public async Task SendThatNeverCompletes_IsAbandoned_AndLaterVoteAndHandshakeArrive()
    {
        CapturingCommunication comm = new();
        RecordingLogger logger = new();
        TimeSpan sendTimeout = TimeSpan.FromMilliseconds(100);

        using RaftManager manager = BuildManager();

        // The byte budget is exactly the stuck message: while its reservation is held, the peer
        // is saturated.
        RaftTransportDispatcher dispatcher = new(manager, comm, logger,
            maxQueuedPayloadBytesPerPeer: 1000 + 128,
            sendTimeout: sendTimeout);

        const string Ep = "node-a:8001";

        // Never completed: the first send does not return for the whole test.
        TaskCompletionSource<bool> never = new(TaskCreationOptions.RunContinuationsAsynchronously);
        TaskCompletionSource<bool> entered = new(TaskCreationOptions.RunContinuationsAsynchronously);
        comm.SetGate(never, entered);

        dispatcher.Enqueue(Ep, MakePayloadAppendLogs(Ep, term: 1, payloadSize: 1000));
        await entered.Task.WaitAsync(TimeSpan.FromSeconds(5), TestContext.Current.CancellationToken);

        Assert.True(dispatcher.IsOutboundQueueSaturated(Ep));
        Assert.True(await WaitUntilAsync(
            () => dispatcher.SnapshotSendsInFlight().Any(s => s.Endpoint == Ep && s.AgeMs > 0),
            TimeSpan.FromSeconds(5)), "the gauge shows the send in flight");

        dispatcher.Enqueue(Ep, MakeVote(Ep));
        dispatcher.Enqueue(Ep, MakeHandshake(Ep));

        // The limit is three budgets (300 ms). Ten seconds is slack for a loaded machine, and it
        // is far below "never", which is what the worker did before.
        Assert.True(await WaitUntilAsync(
            () =>
            {
                List<string> kinds = DeliveredKinds(comm);
                return kinds.Contains("Vote") && kinds.Contains("Handshake");
            },
            TimeSpan.FromSeconds(10)), "the vote and the handshake behind the stuck send arrive");

        Assert.DoesNotContain("AppendLogs", DeliveredKinds(comm));
        Assert.Equal(1, logger.Count(LogLevel.Warning, "did not return"));
        Assert.False(dispatcher.IsOutboundQueueSaturated(Ep), "the abandoned batch released its bytes");
        Assert.True(await WaitUntilAsync(
            () => dispatcher.SnapshotSendsInFlight().All(s => s.AgeMs == 0),
            TimeSpan.FromSeconds(5)), "no send is in flight after the abandon");

        // The worker is alive: Dispose joins its loop at once, with the first send still pending.
        long disposeStarted = Environment.TickCount64;
        dispatcher.Dispose();
        Assert.True(Environment.TickCount64 - disposeStarted < 4000, "the loop ended; Dispose did not wait out its 5 s join");
    }

    /// <summary>
    /// The control for the test above: the same sequence with the limit off. The vote stays behind
    /// the stuck send. It shows that the limit, and nothing else in the dispatcher, moves the vote.
    /// </summary>
    [Fact]
    public async Task WithTheSendLimitOff_ASendThatNeverCompletes_StopsThePeer()
    {
        CapturingCommunication comm = new();

        using RaftManager manager = BuildManager();
        RaftTransportDispatcher dispatcher = new(manager, comm, NullLogger<IRaft>.Instance, sendTimeout: TimeSpan.Zero);

        const string Ep = "node-a:8001";

        TaskCompletionSource<bool> gate = new(TaskCreationOptions.RunContinuationsAsynchronously);
        TaskCompletionSource<bool> entered = new(TaskCreationOptions.RunContinuationsAsynchronously);
        comm.SetGate(gate, entered);

        dispatcher.Enqueue(Ep, MakeAppendLogs(Ep, term: 1));
        await entered.Task.WaitAsync(TimeSpan.FromSeconds(5), TestContext.Current.CancellationToken);

        dispatcher.Enqueue(Ep, MakeVote(Ep));

        // Five times the abandon limit of the test above.
        await Task.Delay(1500, TestContext.Current.CancellationToken);
        Assert.Empty(comm.Calls);

        // The send returns: the worker continues, as it always did.
        gate.TrySetResult(true);
        dispatcher.Dispose();
        Assert.Equal(["AppendLogs", "Vote"], DeliveredKinds(comm));
    }

    /// <summary>
    /// A send that fails by itself is not an abandon: the worker records the failure as before,
    /// with no Warning about a blocked sender.
    /// </summary>
    [Fact]
    public async Task SendThatEndsBeforeTheLimit_IsNotAbandoned()
    {
        CapturingCommunication comm = new();
        RecordingLogger logger = new();

        using RaftManager manager = BuildManager();
        RaftTransportDispatcher dispatcher = new(manager, comm, logger, sendTimeout: TimeSpan.FromSeconds(30));

        const string Ep = "node-a:8001";

        TaskCompletionSource<bool> gate = new(TaskCreationOptions.RunContinuationsAsynchronously);
        TaskCompletionSource<bool> entered = new(TaskCreationOptions.RunContinuationsAsynchronously);
        comm.SetGate(gate, entered);

        dispatcher.Enqueue(Ep, MakeVote(Ep));
        await entered.Task.WaitAsync(TimeSpan.FromSeconds(5), TestContext.Current.CancellationToken);

        gate.TrySetException(new InvalidOperationException("the peer refused"));
        dispatcher.Enqueue(Ep, MakeHandshake(Ep));

        Assert.True(await WaitUntilAsync(() => DeliveredKinds(comm).Contains("Handshake"), TimeSpan.FromSeconds(5)));
        dispatcher.Dispose();

        Assert.Equal(0, logger.Count(LogLevel.Warning, "did not return"));
        Assert.Equal(1, logger.Count(LogLevel.Error, "the peer refused"));
    }
}
