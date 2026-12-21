using System.Collections.Concurrent;
using System.Threading.Channels;
using Kommander.Communication.Grpc;
using Kommander.Data;
using Kommander.Diagnostics;
using Kommander.Logging;
using Microsoft.Extensions.Logging;

namespace Kommander.Communication;

/// <summary>
/// Actor-free outbound transport dispatcher that replaces <c>RaftResponderActor</c>.
///
/// <para>One <see cref="Channel{T}"/>-backed worker task is created per remote endpoint on
/// first use.  Each worker drains its channel, groups adjacent messages into natural batches
/// (up to <see cref="MaxBatchSize"/> messages and
/// <see cref="RaftConfiguration.MaxOutboundBatchBytes"/> of log payload per frame), and
/// dispatches via <see cref="ICommunication"/>. Per-endpoint FIFO ordering is preserved.
/// Batching is opportunistic — messages that accumulate while a prior batch is in-flight are
/// automatically grouped without any artificial delay.</para>
///
/// <para><b>A send has a time limit.</b> A worker awaits each send before it reads its queue
/// again, which is what keeps a peer's frames in order. It also means that one send that never
/// returns stops every Raft message to that peer, for all partitions: heartbeats, entries, votes,
/// handshakes and acks. A worker therefore stops waiting for a send after
/// <see cref="SendAbandonBudgets"/> times <see cref="RaftConfiguration.TransportSendTimeout"/>, logs
/// a Warning with the peer's channel states, drops the batch and continues. The transports have
/// tighter limits of their own; this one holds for any transport and for any wait they missed.
/// The cost is order: an abandoned send can still be in flight when the next one starts. Raft
/// tolerates lost and reordered messages, and a peer with a send that old has no order to keep.</para>
///
/// <para>This class has no actor or Nixie dependency.</para>
/// </summary>
internal sealed class RaftTransportDispatcher : IDisposable
{
    private const int MaxBatchSize = 64;

    /// <summary>
    /// How many <see cref="RaftConfiguration.TransportSendTimeout"/> budgets a whole send may take
    /// before its worker abandons it: one for the transport's wait for a stream lock, one for its
    /// write, and one of margin, so that the transport's own limits (which rebuild the channel and
    /// name the stage) always fire first when they can fire at all.
    /// </summary>
    internal const int SendAbandonBudgets = 3;

    // ── Per-endpoint worker ───────────────────────────────────────────────────

    private sealed class EndpointWorker : IDisposable
    {
        /// <summary>
        /// One queued envelope with the payload bytes it was accounted at. The count is fixed at
        /// enqueue and travels with the message: the frame cap reads it and the release subtracts
        /// exactly it. Recounting from the live log list at send time released nothing for a request
        /// whose proposal had settled meanwhile — the proposal pool used to clear the list the queued
        /// request shares — so a peer paused for longer than the settled-retention window stayed
        /// "saturated" for good and every later entry-carrying message to it was dropped silently.
        /// </summary>
        private readonly record struct QueuedMessage(RaftResponderRequest Request, long PayloadBytes);

        private readonly Channel<QueuedMessage> _channel;
        private readonly Task _loop;
        private readonly long _maxQueuedPayloadBytes;
        private readonly ILogger<IRaft> _logger;
        private readonly string _endpoint;

        /// <summary>
        /// Rate limit on this peer's send-failure log: a dead link fails every frame, and one line
        /// per frame was the loudest symptom of the 1.13.3 inst3 stuck channel. Touched only by the
        /// one loop (or the one manual flusher) that sends.
        /// </summary>
        private readonly TransportFailureEpisode _failures;

        /// <summary>
        /// Approximate log-payload bytes currently queued (or in the in-flight batch) for this
        /// peer. Incremented at enqueue, decremented after the batch containing the message has
        /// been handed to the transport — the queue AND the in-flight batch both retain the
        /// payload lists, so both count against the budget. Both sides use the per-message count
        /// taken at enqueue (<see cref="QueuedMessage.PayloadBytes"/>), never a recount of the list,
        /// so the counter returns to zero whatever happens to the list while the message waits.
        /// </summary>
        private long _queuedPayloadBytes;

        /// <summary>Messages whose payload alone exceeded the frame budget; single-reader counter.</summary>
        private long _oversizedMessages;

        /// <summary>Total entry-carrying messages dropped since the worker started; monotonic, for the episode log.</summary>
        private long _droppedMessages;

        /// <summary>1 while a drop episode is open, so the Warning fires once per episode, not per message.</summary>
        private int _dropEpisodeOpen;

        /// <summary>
        /// Payload-byte budget of one <c>BatchRequests</c> frame
        /// (<see cref="RaftConfiguration.MaxOutboundBatchBytes"/>); &lt;= 0 means count cap only.
        /// </summary>
        private readonly long _maxBatchPayloadBytes;

        /// <summary>
        /// A message read from the channel that did not fit beside the messages already in the
        /// frame being built. It opens the next frame, so the byte cap never reorders a peer's
        /// queue. Only the single reader touches it.
        /// </summary>
        private QueuedMessage _carry;
        private bool _hasCarry;

        // Send context, kept so manual mode can perform a flush without a running loop.
        private readonly RaftManager _manager;
        private readonly RaftNode _node;
        private readonly ICommunication _communication;
        private readonly bool _manualExecution;

        /// <summary>
        /// How long the loop waits for one send before it abandons it;
        /// <see cref="Timeout.InfiniteTimeSpan"/> when the limit is off. Not used in manual mode: a
        /// deterministic run has no wall-clock timer, and its transport completes each send inline.
        /// </summary>
        private readonly TimeSpan _sendAbandonAfter;

        /// <summary>
        /// <see cref="Environment.TickCount64"/> when the send in flight started, 0 when the loop is
        /// not in a send. Written by the loop, read by the metrics gauge.
        /// </summary>
        private long _sendStartedMs;

        internal EndpointWorker(
            RaftManager manager,
            RaftNode node,
            ICommunication communication,
            ILogger<IRaft> logger,
            long maxQueuedPayloadBytes,
            long maxBatchPayloadBytes,
            bool manualExecution = false,
            TimeSpan? sendAbandonAfter = null)
        {
            _maxQueuedPayloadBytes = maxQueuedPayloadBytes;
            _maxBatchPayloadBytes = maxBatchPayloadBytes;
            _sendAbandonAfter = sendAbandonAfter ?? Timeout.InfiniteTimeSpan;
            _logger = logger;
            _endpoint = node.Endpoint;
            _manager = manager;
            _node = node;
            _communication = communication;
            _manualExecution = manualExecution;
            _failures = new TransportFailureEpisode(logger, node.Endpoint);

            _channel = Channel.CreateUnbounded<QueuedMessage>(
                new UnboundedChannelOptions { SingleReader = true, SingleWriter = false });

            if (manualExecution)
            {
                // No loop: a caller drains this queue through FlushAsync. _loop is a completed
                // task so Dispose's Wait returns at once instead of blocking for its timeout.
                _loop = Task.CompletedTask;
                return;
            }

            _loop = Task.Run(() =>
                RunAsync(manager, node, communication, logger));

            // The loop only surfaces to a Wait in Dispose, which not every shutdown reaches; an
            // unobserved fault here would otherwise re-throw on the finalizer thread.
            Support.Parallelization.FireAndForget.Observe(_loop, logger, "RaftTransportDispatcher.Worker");
        }

        /// <summary>
        /// Sends every queued message on the calling thread, batched the same way the loop
        /// batches, and returns how many were sent. Manual mode only.
        /// </summary>
        internal async Task<int> FlushAsync()
        {
            if (!_manualExecution)
                return 0;

            List<QueuedMessage> batch = new(MaxBatchSize);
            int sent = 0;

            while (FillBatch(batch) > 0)
                sent += await SendBatchAsync(batch).ConfigureAwait(false);

            return sent;
        }

        /// <summary>
        /// Builds the next frame: the carried-over message first, then whatever is immediately
        /// readable, stopping at <see cref="MaxBatchSize"/> messages or when the next
        /// entry-carrying message would push the frame's payload over
        /// <see cref="_maxBatchPayloadBytes"/> — that message is carried into the following frame.
        /// A message that alone exceeds the budget still ships, by itself: the receiver's
        /// <see cref="RaftConfiguration.GrpcMaxMessageBytes"/> is the ceiling for that case, and
        /// holding it back would stall its partition. Returns the frame's message count.
        /// </summary>
        private int FillBatch(List<QueuedMessage> batch)
        {
            batch.Clear();
            long batchBytes = 0;

            if (_hasCarry)
            {
                NoteIfOversized(_carry);
                batch.Add(_carry);
                batchBytes = _carry.PayloadBytes;
                _carry = default;
                _hasCarry = false;
            }

            while (batch.Count < MaxBatchSize && _channel.Reader.TryRead(out QueuedMessage item))
            {
                long itemBytes = item.PayloadBytes;

                if (batch.Count > 0 && _maxBatchPayloadBytes > 0 && itemBytes > 0
                    && batchBytes + itemBytes > _maxBatchPayloadBytes)
                {
                    _carry = item;
                    _hasCarry = true;
                    break;
                }

                NoteIfOversized(item);
                batch.Add(item);
                batchBytes += itemBytes;
            }

            return batch.Count;
        }

        /// <summary>
        /// Names a message whose payload alone exceeds the frame budget. It ships by itself (see
        /// <see cref="FillBatch"/>), so the receiver's limit is its only ceiling — and when that limit
        /// refuses it, the receiver tears the stream down while this side sees only a completed-call
        /// write error. Warned on the first occurrence and every thousandth after, so a workload
        /// whose entries outgrow the budget is attributable from the sender's own log.
        /// </summary>
        private void NoteIfOversized(in QueuedMessage item)
        {
            if (_maxBatchPayloadBytes <= 0 || item.PayloadBytes <= _maxBatchPayloadBytes)
                return;

            long count = ++_oversizedMessages;
            if (count != 1 && count % 1000 != 0)
                return;

            AppendLogsRequest? append = item.Request.AppendLogsRequest;
            _logger.LogWarning(
                "[RaftTransportDispatcher/{Endpoint}] A single AppendLogs message for partition {Partition} carries {PayloadBytes} payload bytes in {Entries} entries, over the {MaxBytes}-byte frame budget (MaxOutboundBatchBytes); it ships alone and the receiver's GrpcMaxMessageBytes is its only ceiling (occurrence {Count})",
                _endpoint, append?.Partition ?? -1, item.PayloadBytes, append?.Logs?.Count ?? 0, _maxBatchPayloadBytes, count);
        }

        /// <summary>
        /// Sends one batch and releases its byte reservation, mirroring the loop's own
        /// try/catch/finally so a failed send never strands the reservation.
        /// </summary>
        private async Task<int> SendBatchAsync(List<QueuedMessage> batch)
        {
            try
            {
                await Send(batch, _manager, _node, _communication, _logger).ConfigureAwait(false);
                _failures.NoteSuccess();
                return batch.Count;
            }
            catch (Exception ex)
            {
                _failures.NoteFailure(ex, "flush");
                return 0;
            }
            finally
            {
                ReleaseBatchBytes(batch);
            }
        }

        /// <summary>
        /// True when this peer's queued payload bytes are at or over the budget. Consulted by the
        /// backfill sender (via <c>RaftManager.IsOutboundQueueSaturated</c>) to skip reading a
        /// batch that would only be dropped here.
        /// </summary>
        internal bool IsSaturated =>
            _maxQueuedPayloadBytes > 0 && Interlocked.Read(ref _queuedPayloadBytes) >= _maxQueuedPayloadBytes;

        /// <summary>
        /// Sum of <see cref="RaftLog.LogData"/> lengths carried by <paramref name="request"/>, or 0
        /// for control messages and empty heartbeats. The per-entry constant approximates the
        /// <see cref="RaftLog"/> object and list-slot overhead so a flood of small entries is not
        /// accounted as free.
        /// </summary>
        private static long PayloadBytes(in RaftResponderRequest request)
        {
            List<RaftLog>? logs = request.AppendLogsRequest?.Logs;
            if (logs is null || logs.Count == 0)
                return 0;

            const int perEntryOverhead = 128;

            long total = 0;
            for (int i = 0; i < logs.Count; i++)
                total += perEntryOverhead + (logs[i].LogData?.Length ?? 0);

            return total;
        }

        internal void Enqueue(RaftResponderRequest request)
        {
            StampDispatchStage(request);

            long payloadBytes = PayloadBytes(request);

            if (payloadBytes > 0 && _maxQueuedPayloadBytes > 0)
            {
                // Budget check for entry-carrying messages only: votes, handshakes, step-down
                // notices, acks, and EMPTY heartbeats always pass — they are what hold leadership
                // and elections together, and they retain no payload. Dropping an entry-carrying
                // AppendLogs is safe: the send is fire-and-forget and the heartbeat/backfill retry
                // path re-ships every unacknowledged entry once the queue drains. Buffering it
                // instead is how a paused follower made the leader retain the entire write load
                // (the Caraxes run Q memory-exhaustion abort).
                if (Interlocked.Read(ref _queuedPayloadBytes) + payloadBytes > _maxQueuedPayloadBytes)
                {
                    long dropped = Interlocked.Increment(ref _droppedMessages);

                    // One Warning per episode; the counter carries the magnitude when the episode
                    // closes and a later one re-opens. Per-message logging at saturation rates
                    // would itself be an allocation storm.
                    if (Interlocked.CompareExchange(ref _dropEpisodeOpen, 1, 0) == 0)
                        _logger.LogWarning(
                            "[RaftTransportDispatcher/{Endpoint}] Outbound queue over budget ({MaxBytes} bytes); dropping entry-carrying messages until it drains (total dropped so far: {Dropped})",
                            _endpoint, _maxQueuedPayloadBytes, dropped);

                    return;
                }

                Interlocked.Add(ref _queuedPayloadBytes, payloadBytes);
            }

            if (!_channel.Writer.TryWrite(new QueuedMessage(request, payloadBytes)) && payloadBytes > 0 && _maxQueuedPayloadBytes > 0)
                Interlocked.Add(ref _queuedPayloadBytes, -payloadBytes); // channel completed during shutdown
        }

        /// <summary>
        /// Releases the byte reservation of a dispatched (or drained) batch and closes the drop
        /// episode once the backlog has fallen to half the budget — hysteresis so a queue hovering
        /// at the boundary does not emit a Warning per message. Releases what <see cref="Enqueue"/>
        /// reserved for each message, not a recount of its (possibly cleared) log list.
        /// </summary>
        private void ReleaseBatchBytes(List<QueuedMessage> batch)
        {
            if (_maxQueuedPayloadBytes <= 0)
                return;

            long total = 0;
            for (int i = 0; i < batch.Count; i++)
                total += batch[i].PayloadBytes;

            if (total == 0)
                return;

            long remaining = Interlocked.Add(ref _queuedPayloadBytes, -total);

            if (remaining <= _maxQueuedPayloadBytes / 2 && Interlocked.CompareExchange(ref _dropEpisodeOpen, 0, 1) == 1)
                _logger.LogWarning(
                    "[RaftTransportDispatcher/{Endpoint}] Outbound queue drained below half budget; resuming entry-carrying messages ({Dropped} dropped during the episode)",
                    _endpoint, Interlocked.Read(ref _droppedMessages));
        }

        internal void Stop()
        {
            // Completing the channel writer is the only stop signal: the worker sends what is
            // still buffered and then its wait reports the channel as completed.
            _channel.Writer.TryComplete();
        }

        public void Dispose()
        {
            Stop(); // complete channel writer; worker will drain naturally
            try { _loop.Wait(TimeSpan.FromSeconds(5)); } catch { /* ignore shutdown races */ }
        }

        // ── Worker loop ───────────────────────────────────────────────────────

        private async Task RunAsync(
            RaftManager manager,
            RaftNode node,
            ICommunication communication,
            ILogger<IRaft> logger)
        {
            ChannelReader<QueuedMessage> reader = _channel.Reader;
            List<QueuedMessage> batch = new(MaxBatchSize);

            while (true)
            {
                // A carried-over message already makes a frame; only an empty hand waits.
                if (!_hasCarry)
                {
                    // No cancellation token: with one, a single-reader channel allocates a waiter
                    // for every wait, and without one it reuses the same waiter. Stop() completes
                    // the channel, which ends this wait with false once the queue is empty.
                    if (!await reader.WaitToReadAsync().ConfigureAwait(false))
                        break; // channel completed
                }

                // Drain whatever is immediately available to form a natural batch, within the
                // count and byte caps.
                if (FillBatch(batch) == 0)
                    continue;

                try
                {
                    await SendWithinLimitAsync(batch).ConfigureAwait(false);
                    _failures.NoteSuccess();
                }
                catch (Exception ex)
                {
                    _failures.NoteFailure(ex, "send");
                }
                finally
                {
                    // Failed sends release too: the messages are gone either way, and a stuck
                    // reservation would otherwise saturate the peer forever.
                    ReleaseBatchBytes(batch);
                }
            }

            // Post-loop drain: flush any items that were buffered before the channel was
            // completed. This covers the window where
            // Stop() (channel complete) races with the last Enqueue() call.
            // FillBatch clears first — batch may hold the last-processed set from the main loop;
            // the drain must only send messages that have NOT yet been dispatched (including a
            // message carried over from the last frame the loop built).
            while (FillBatch(batch) > 0)
            {
                try
                {
                    await SendWithinLimitAsync(batch).ConfigureAwait(false);
                    _failures.NoteSuccess();
                }
                catch (Exception ex)
                {
                    _failures.NoteFailure(ex, "drain");
                }
                finally { ReleaseBatchBytes(batch); }
            }
        }

        // ── Send limit ────────────────────────────────────────────────────────

        /// <summary>
        /// Age in milliseconds of the send in flight, or 0 when the loop is not in a send. Feeds
        /// the <c>raft.transport.send_in_flight_ms</c> gauge.
        /// </summary>
        internal long SendInFlightMs
        {
            get
            {
                long started = Volatile.Read(ref _sendStartedMs);
                return started == 0 ? 0 : Math.Max(0, Environment.TickCount64 - started);
            }
        }

        /// <summary>
        /// Sends one batch and stops waiting for it after <see cref="_sendAbandonAfter"/>. See the
        /// class summary for why the loop must not await a send without a limit.
        ///
        /// <para><paramref name="batch"/> is the loop's reused list. <see cref="Send"/> reads it
        /// only before its first await, so the loop can refill the list while an abandoned send is
        /// still in flight. The pooled wrapper objects of an abandoned send stay with it:
        /// <see cref="Send"/> returns them in its own <c>finally</c>, when the transport call ends,
        /// or never.</para>
        ///
        /// <para>Not an <see langword="async"/> method: a send that completes at once (the in-memory
        /// transport, a gRPC write with flow-control credit) pays for no timer and no state machine.</para>
        /// </summary>
        private Task SendWithinLimitAsync(List<QueuedMessage> batch)
        {
            Volatile.Write(ref _sendStartedMs, Math.Max(1, Environment.TickCount64));

            Task send = Send(batch, _manager, _node, _communication, _logger);

            if (send.IsCompletedSuccessfully)
            {
                Volatile.Write(ref _sendStartedMs, 0);
                return send;
            }

            return AwaitSendAsync(send, batch.Count);
        }

        private async Task AwaitSendAsync(Task send, int messages)
        {
            try
            {
                // Timeout.InfiniteTimeSpan returns the send task itself: no timer when the limit is off.
                await send.WaitAsync(_sendAbandonAfter).ConfigureAwait(false);
            }
            catch (TimeoutException)
            {
                if (!send.IsCompleted)
                    throw AbandonSend(send, messages);

                // The send ended as the timer fired (or failed with a timeout of its own): its
                // result is the result.
                await send.ConfigureAwait(false);
            }
            finally
            {
                Volatile.Write(ref _sendStartedMs, 0);
            }
        }

        /// <summary>
        /// Gives up a send that reached the limit and returns the exception for the loop to record.
        /// The Warning is written here, and not left to <see cref="_failures"/>, because a blocked
        /// sender usually follows a network fault: its failure episode is already open, and an open
        /// episode prints a failure at Debug only. The channel states in the line are the evidence
        /// that names what held the send.
        /// </summary>
        private TransportSendTimeoutException AbandonSend(Task send, int messages)
        {
            // Nobody awaits the send now; its later fault must not reach the finalizer thread.
            _ = send.ContinueWith(
                static t => _ = t.Exception,
                CancellationToken.None,
                TaskContinuationOptions.OnlyOnFaulted | TaskContinuationOptions.ExecuteSynchronously,
                TaskScheduler.Default);

            KommanderMetrics.RecordSendTimeout(_endpoint, "dispatcher");

            string channels = DescribeChannels();
            double limitMs = _sendAbandonAfter.TotalMilliseconds;

            _logger.LogWarning(
                "[RaftTransportDispatcher/{Endpoint}] A send of {Messages} messages was in flight for {LimitMs:F0} ms and did not return. The sender abandons it and continues with the next batch; the Raft retry paths re-send what it carried. gRPC channels to the peer: {Channels}",
                _endpoint, messages, limitMs, channels);

            return new TransportSendTimeoutException(
                $"A send of {messages} messages to {_endpoint} did not return in {limitMs:F0} ms and was abandoned by its sender. gRPC channels to the peer: {channels}",
                writeAbandoned: true);
        }

        /// <summary>The peer's pooled gRPC channels on one line; <c>no pool</c> for another transport.</summary>
        private string DescribeChannels()
        {
#if !BROWSER
            return SharedChannels.DescribeChannelHealth(_manager.Configuration.GrpcScheme + _endpoint);
#else
            return "no pool";
#endif
        }

        // ── Dispatch helpers ──────────────────────────────────────────────────

        /// <summary>
        /// Stamps the round messages (an entry-carrying <c>AppendLogs</c>, a <c>CompleteAppendLogs</c>
        /// ack) for <see cref="RoundStage.TransportDispatch"/>. The stamp rides on the payload
        /// object, not the envelope, so the envelope stays three fields wide.
        /// </summary>
        private static void StampDispatchStage(in RaftResponderRequest request)
        {
            if (!RoundStageInstrumentation.IsActive)
                return;

            if (request.AppendLogsRequest is { Logs.Count: > 0 } append)
                append.DispatchStageTicks = RoundStageInstrumentation.Stamp();
            else if (request.CompleteAppendLogsRequest is { } ack)
                ack.DispatchStageTicks = RoundStageInstrumentation.Stamp();
        }

        /// <summary>Records the dispatcher queue wait of each stamped message about to be sent.</summary>
        private static void RecordDispatchStage(List<QueuedMessage> messages)
        {
            foreach (QueuedMessage queued in messages)
            {
                RaftResponderRequest message = queued.Request;
                long ticks = message.AppendLogsRequest?.DispatchStageTicks ?? message.CompleteAppendLogsRequest?.DispatchStageTicks ?? 0;
                RoundStageInstrumentation.Record(RoundStage.TransportDispatch, ticks);
            }
        }

        private static async Task Send(
            List<QueuedMessage> messages,
            RaftManager manager,
            RaftNode node,
            ICommunication communication,
            ILogger<IRaft> logger)
        {
            if (RoundStageInstrumentation.IsActive)
                RecordDispatchStage(messages);
            if (messages.Count == 1)
            {
                await SendSingle(messages[0].Request, manager, node, communication).ConfigureAwait(false);
                return;
            }

            logger.LogTraceSendingBatch(node.Endpoint, messages.Count);

            // Items and wrapper are rented from GrpcCommunicationPool with the same lifecycle as
            // SendWrappedSingle: everything is returned only after BatchRequests completes, since
            // the transport may reference them until serialization finishes.
            List<BatchRequestsRequestItem> items =
                GrpcCommunicationPool.RentListBatchRequestsRequestItem(messages.Count);
            BatchRequestsRequest request = GrpcCommunicationPool.RentBatchRequestsRequest();

            try
            {
                foreach (QueuedMessage queued in messages)
                {
                    RaftResponderRequest msg = queued.Request;
                    BatchRequestsRequestItem item = GrpcCommunicationPool.RentBatchRequestsRequestItem();

                    switch (msg.Type)
                    {
                        case RaftResponderRequestType.Handshake:
                            item.Type = BatchRequestsRequestType.Handshake;
                            item.Handshake = msg.HandshakeRequest;
                            break;

                        case RaftResponderRequestType.Vote:
                            item.Type = BatchRequestsRequestType.Vote;
                            item.Vote = msg.VoteRequest;
                            break;

                        case RaftResponderRequestType.RequestVotes:
                            item.Type = BatchRequestsRequestType.RequestVote;
                            item.RequestVotes = msg.RequestVotesRequest;
                            break;

                        case RaftResponderRequestType.StepDownNotice:
                            item.Type = BatchRequestsRequestType.StepDownNotice;
                            item.StepDownNotice = msg.StepDownNoticeRequest;
                            break;

                        case RaftResponderRequestType.TransferLeadership:
                            item.Type = BatchRequestsRequestType.TransferLeadership;
                            item.TransferLeadership = msg.TransferLeadershipRequest;
                            break;

                        case RaftResponderRequestType.TransferLeadershipSuggestion:
                            item.Type = BatchRequestsRequestType.TransferLeadershipSuggestion;
                            item.TransferLeadershipSuggestion = msg.TransferLeadershipSuggestionRequest;
                            break;

                        case RaftResponderRequestType.Reseed:
                            item.Type = BatchRequestsRequestType.Reseed;
                            item.Reseed = msg.ReseedRequest;
                            break;

                        case RaftResponderRequestType.AppendLogs:
                            item.Type = BatchRequestsRequestType.AppendLogs;
                            item.AppendLogs = msg.AppendLogsRequest;
                            break;

                        case RaftResponderRequestType.CompleteAppendLogs:
                            item.Type = BatchRequestsRequestType.CompleteAppendLogs;
                            item.CompleteAppendLogs = msg.CompleteAppendLogsRequest;
                            break;

                        default:
                            GrpcCommunicationPool.Return(item);
                            logger.LogError(
                                "[RaftTransportDispatcher/{Endpoint}] Unsupported message type {Type}",
                                node.Endpoint, msg.Type);
                            continue;
                    }

                    items.Add(item);
                }

                request.Requests = items;

                await communication.BatchRequests(manager, node, request)
                    .ConfigureAwait(false);
            }
            finally
            {
                GrpcCommunicationPool.Return(request);

                foreach (BatchRequestsRequestItem item in items)
                    GrpcCommunicationPool.Return(item);

                GrpcCommunicationPool.Return(items);
            }
        }

        private static Task SendSingle(
            RaftResponderRequest message,
            RaftManager manager,
            RaftNode node,
            ICommunication communication) =>
            message.Type switch
            {
                RaftResponderRequestType.Handshake
                    when message.Node is not null && message.HandshakeRequest is not null
                    => communication.Handshake(manager, message.Node, message.HandshakeRequest),

                RaftResponderRequestType.Vote
                    when message.Node is not null && message.VoteRequest is not null
                    => communication.Vote(manager, message.Node, message.VoteRequest),

                RaftResponderRequestType.RequestVotes
                    when message.Node is not null && message.RequestVotesRequest is not null
                    => communication.RequestVotes(manager, message.Node, message.RequestVotesRequest),

                RaftResponderRequestType.StepDownNotice
                    when message.Node is not null && message.StepDownNoticeRequest is not null
                    => SendWrappedSingle(manager, message.Node, communication, message),

                RaftResponderRequestType.TransferLeadership
                    when message.Node is not null && message.TransferLeadershipRequest is not null
                    => SendWrappedSingle(manager, message.Node, communication, message),

                RaftResponderRequestType.TransferLeadershipSuggestion
                    when message.Node is not null && message.TransferLeadershipSuggestionRequest is not null
                    => SendWrappedSingle(manager, message.Node, communication, message),

                RaftResponderRequestType.Reseed
                    when message.Node is not null && message.ReseedRequest is not null
                    => SendWrappedSingle(manager, message.Node, communication, message),

                RaftResponderRequestType.AppendLogs
                    when message.Node is not null && message.AppendLogsRequest is not null
                    => communication.AppendLogs(manager, message.Node, message.AppendLogsRequest),

                RaftResponderRequestType.CompleteAppendLogs
                    when message.Node is not null && message.CompleteAppendLogsRequest is not null
                    => communication.CompleteAppendLogs(manager, message.Node, message.CompleteAppendLogsRequest),

                _ => Task.CompletedTask
            };

        /// <summary>
        /// Sends a control message that has no dedicated single-message RPC by wrapping it in a
        /// one-item batch. The wrapper, item, and list come from <see cref="GrpcCommunicationPool"/>
        /// to keep leadership-churn traffic (step-down notices, transfer requests/suggestions)
        /// allocation-free. Pooled objects are only returned after the send completes — the
        /// transport may reference them until <c>BatchRequests</c> finishes serializing.
        /// </summary>
        private static async Task SendWrappedSingle(
            RaftManager manager,
            RaftNode node,
            ICommunication communication,
            RaftResponderRequest message)
        {
            BatchRequestsRequestItem item = GrpcCommunicationPool.RentBatchRequestsRequestItem();
            List<BatchRequestsRequestItem> items = GrpcCommunicationPool.RentListBatchRequestsRequestItem(1);
            BatchRequestsRequest request = GrpcCommunicationPool.RentBatchRequestsRequest();

            switch (message.Type)
            {
                case RaftResponderRequestType.StepDownNotice:
                    item.Type = BatchRequestsRequestType.StepDownNotice;
                    item.StepDownNotice = message.StepDownNoticeRequest;
                    break;

                case RaftResponderRequestType.TransferLeadership:
                    item.Type = BatchRequestsRequestType.TransferLeadership;
                    item.TransferLeadership = message.TransferLeadershipRequest;
                    break;

                case RaftResponderRequestType.TransferLeadershipSuggestion:
                    item.Type = BatchRequestsRequestType.TransferLeadershipSuggestion;
                    item.TransferLeadershipSuggestion = message.TransferLeadershipSuggestionRequest;
                    break;

                case RaftResponderRequestType.Reseed:
                    item.Type = BatchRequestsRequestType.Reseed;
                    item.Reseed = message.ReseedRequest;
                    break;
            }

            items.Add(item);
            request.Requests = items;

            try
            {
                await communication.BatchRequests(manager, node, request).ConfigureAwait(false);
            }
            finally
            {
                GrpcCommunicationPool.Return(request);
                GrpcCommunicationPool.Return(items);
                GrpcCommunicationPool.Return(item);
            }
        }
    }

    // ── Dispatcher ────────────────────────────────────────────────────────────

    private readonly RaftManager _manager;
    private readonly ICommunication _communication;
    private readonly ILogger<IRaft> _logger;
    private readonly long _maxQueuedPayloadBytesPerPeer;
    private readonly long _maxBatchPayloadBytes;
    private readonly ConcurrentDictionary<string, EndpointWorker> _workers = new();
    private volatile bool _stopped;
    private int _disposed;

    /// <summary>True when no endpoint worker owns a loop and a caller drives every send.</summary>
    private readonly bool _manualExecution;

    /// <summary>How long a worker waits for one send; <see cref="Timeout.InfiniteTimeSpan"/> when the limit is off.</summary>
    private readonly TimeSpan _sendAbandonAfter;

    /// <param name="sendTimeout">
    /// <see cref="RaftConfiguration.TransportSendTimeout"/>. A worker abandons a send after
    /// <see cref="SendAbandonBudgets"/> times this value. <see langword="null"/>, zero, a negative
    /// value or <see cref="Timeout.InfiniteTimeSpan"/> turns the limit off.
    /// </param>
    internal RaftTransportDispatcher(
        RaftManager manager,
        ICommunication communication,
        ILogger<IRaft> logger,
        long maxQueuedPayloadBytesPerPeer = 64L * 1024 * 1024,
        long maxBatchPayloadBytes = 4L * 1024 * 1024,
        bool manualExecution = false,
        TimeSpan? sendTimeout = null)
    {
        _manager = manager;
        _communication = communication;
        _logger = logger;
        _maxQueuedPayloadBytesPerPeer = maxQueuedPayloadBytesPerPeer;
        _maxBatchPayloadBytes = maxBatchPayloadBytes;
        _manualExecution = manualExecution;
        _sendAbandonAfter = sendTimeout is { } limit && limit > TimeSpan.Zero
            ? limit * SendAbandonBudgets
            : Timeout.InfiniteTimeSpan;

        KommanderMetrics.RegisterTransportDispatcher(this);
    }

    /// <summary>
    /// Each peer with the age in milliseconds of its send in flight (0 when its sender is idle).
    /// Read by the <c>raft.transport.send_in_flight_ms</c> gauge.
    /// </summary>
    internal IEnumerable<(string Endpoint, long AgeMs)> SnapshotSendsInFlight()
    {
        foreach (KeyValuePair<string, EndpointWorker> entry in _workers)
            yield return (entry.Key, entry.Value.SendInFlightMs);
    }

    /// <summary>
    /// Sends every queued outbound message on the calling thread and returns how many were sent.
    /// A no-op unless the dispatcher is in manual mode.
    ///
    /// <para>This is on the critical path of a deterministic run and not an optimisation: every
    /// vote reply and every append acknowledgement leaves through here. Left to its own loop, each
    /// one crosses to a thread-pool thread at a moment nothing in the run controls, which is
    /// enough to make two runs of one seed diverge.</para>
    /// </summary>
    internal async Task<int> FlushAsync()
    {
        if (!_manualExecution || _stopped)
            return 0;

        int sent = 0;

        // Ordered by endpoint so the flush order is a property of the cluster, not of the
        // dictionary's internal layout.
        foreach (string endpoint in _workers.Keys.OrderBy(key => key, StringComparer.Ordinal))
        {
            if (_workers.TryGetValue(endpoint, out EndpointWorker? worker))
                sent += await worker.FlushAsync().ConfigureAwait(false);
        }

        return sent;
    }

    /// <summary>
    /// True when the outbound queue for <paramref name="endpoint"/> is over its payload-byte
    /// budget, meaning an entry-carrying message enqueued now would be dropped. A peer with no
    /// worker yet has an empty queue and is never saturated.
    /// </summary>
    internal bool IsOutboundQueueSaturated(string endpoint) =>
        _workers.TryGetValue(endpoint, out EndpointWorker? worker) && worker.IsSaturated;

    /// <summary>
    /// Enqueues an outbound message for delivery to the given remote endpoint.
    /// Thread-safe.  No-op if the dispatcher has been stopped or disposed.
    /// </summary>
    internal void Enqueue(string endpoint, RaftResponderRequest request)
    {
        if (_stopped)
            return;

        // TryGetValue fast path: this runs once per outbound message and the worker
        // always exists after the first send to a peer; calling GetOrAdd directly would
        // allocate the capturing factory closure on every enqueue.
        if (!_workers.TryGetValue(endpoint, out EndpointWorker? worker))
            worker = _workers.GetOrAdd(
                endpoint,
                ep => new EndpointWorker(
                    _manager, new RaftNode(ep), _communication, _logger, _maxQueuedPayloadBytesPerPeer, _maxBatchPayloadBytes, _manualExecution, _sendAbandonAfter));

        worker.Enqueue(request);
    }

    /// <summary>
    /// Signals all worker channels to complete.  Workers finish in-flight sends
    /// before exiting.  Safe to call multiple times.
    ///
    /// <para>In manual mode there is no worker to finish the tail, so a message still queued here
    /// is dropped. That is the caller's responsibility: a driver that wants the tail delivered
    /// calls <see cref="FlushAsync"/> before stopping. Stop is deliberately not made async or
    /// blocking for this — teardown must not wait on a send.</para>
    /// </summary>
    internal void Stop()
    {
        _stopped = true;
        foreach (EndpointWorker worker in _workers.Values)
            worker.Stop();
    }

    public void Dispose()
    {
        if (Interlocked.Exchange(ref _disposed, 1) != 0)
            return;

        _stopped = true;
        foreach (EndpointWorker worker in _workers.Values)
            worker.Dispose();
    }
}
