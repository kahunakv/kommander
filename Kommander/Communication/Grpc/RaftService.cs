
using Grpc.Core;
using Kommander.Data;
using Kommander.Gossip;
using Google.Protobuf;
using Google.Protobuf.Collections;
using Microsoft.AspNetCore.Http;
using Microsoft.Extensions.Logging;
using System.Runtime.InteropServices;
using ClusterMembership = Kommander.System.ClusterMembership;
using NodeLoadReport = Kommander.System.NodeLoadReport;
using GossipPingRequest = Kommander.Gossip.PingRequest;
using GossipPingResponse = Kommander.Gossip.PingResponse;
using GossipPingReqRequest = Kommander.Gossip.PingReqRequest;
using GossipPingReqResponse = Kommander.Gossip.PingReqResponse;

namespace Kommander.Communication.Grpc;

/// <summary>
/// The RaftService class is a gRPC service implementation responsible for handling Raft protocol-related operations.
/// </summary>
/// <remarks>
/// This class provides methods for handling various Raft-related requests, such as voting, requesting votes, appending logs,
/// and performing handshake operations. It interacts with an <see cref="IRaft"/> instance for executing the protocol logic
/// and uses a logger for debugging purposes.
/// </remarks>
/// <example>
/// This service can be mapped to a gRPC server using the provided GrpcCommunicationExtensions class.
/// </example>
/// <threadsafety>
/// This class is thread-safe for all operations.
/// </threadsafety>
public sealed class RaftService : Rafter.RafterBase
{        
    private  static readonly Task<GrpcVoteResponse> voteResponse = Task.FromResult(new GrpcVoteResponse());

    private static readonly Task<GrpcRequestVotesResponse> requestVoteResponse = Task.FromResult(new GrpcRequestVotesResponse());
    
    private static readonly Task<GrpcCompleteAppendLogsResponse> completeAppendLogsResponse = Task.FromResult(new GrpcCompleteAppendLogsResponse());
    
    private static readonly Task<GrpcAppendLogsResponse> appendLogsResponse = Task.FromResult(new GrpcAppendLogsResponse());
    
    private readonly IRaft raft;

    private readonly ILogger<IRaft> logger;

    public RaftService(IRaft raft, ILogger<IRaft> logger)
    {
        this.raft = raft;
        this.logger = logger;
    }

    /// <summary>
    /// Authenticates an inbound call, binding <paramref name="request"/> into the verified signature.
    /// </summary>
    /// <remarks>
    /// <para>
    /// <paramref name="request"/> is the deserialized request message, digested via
    /// <see cref="GrpcMessageBodyHash"/> so the shared-secret signature covers the payload and not
    /// just the method and headers. Without it a signature authenticates only "an authorized node
    /// called this method recently", leaving an on-path attacker free to rewrite the protobuf body —
    /// log entries, vote terms, snapshot bytes — while the signature stays valid.
    /// </para>
    /// <para>
    /// Pass null only where there is genuinely no single request message to bind: the duplex
    /// <c>BatchRequests</c> stream authenticates once at establishment, before any message is read,
    /// so its per-message integrity rests on the transport rather than on the signature. Every unary
    /// method must pass its request, and the client must sign the same message, or the call is
    /// rejected as <c>InvalidSignature</c>.
    /// </para>
    /// </remarks>
    private void ValidateAuth(ServerCallContext context, IMessage? request)
    {
        if (raft is not RaftManager manager)
            return;

        RaftTransportAuthenticator authenticator = manager.Configuration.GetTransportAuthenticator();
        RaftTransportSecurityOptions security = authenticator.Options;
        if (security.NodeAuthenticationMode == RaftNodeAuthenticationMode.Disabled)
            return;

        // Sits here rather than in each of the service methods so every current and future caller of
        // ValidateAuth inherits it. The certificate is a property of the connection, so the duplex
        // batch stream is covered by the single check it already performs before consuming its
        // request stream; a certificate expiring mid-stream is not re-validated, matching how TLS
        // sessions behave generally.
        if (security.NodeAuthenticationMode == RaftNodeAuthenticationMode.MutualTls)
        {
            HttpContext? httpContext = TryGetHttpContext(context);

            RaftTransportAuthenticationResult certificateResult = authenticator.ValidatePeerCertificate(
                httpContext?.Connection.ClientCertificate,
                isSecureTransport: httpContext?.Request.IsHttps ?? false);

            if (!certificateResult.IsAuthenticated)
            {
                logger.LogWarning(
                    "[RaftService] gRPC mTLS auth rejected for {Method}: {Status}",
                    context.Method,
                    certificateResult.Status);

                throw new RpcException(new Status(
                    StatusCode.Unauthenticated,
                    certificateResult.Status.ToString()));
            }

            return;
        }

        Metadata headers = context.RequestHeaders;
        string? signature = headers.GetValue(security.HeaderName);
        string? senderNode = headers.GetValue(RaftTransportAuthenticationHeaders.SenderNodeHeaderName);
        string? timestamp = headers.GetValue(RaftTransportAuthenticationHeaders.TimestampHeaderName);
        string? nonce = headers.GetValue(RaftTransportAuthenticationHeaders.NonceHeaderName);

        // Read from the HttpContext, exactly as the MutualTls branch above does, so the two modes
        // cannot disagree about what "arrived over TLS" means.
        //
        // The previous heuristic inferred this from context.Host and context.Peer and was wrong in
        // both directions: Host is the :authority (host:port) and is never scheme-prefixed, so a
        // null authority or a non-ipv4 peer reported "secure" for cleartext traffic and bypassed
        // RequireTls, while an ipv4 peer reported "insecure" and had its calls rejected with
        // TlsRequired even over TLS.
        //
        // No HttpContext means no evidence of TLS, so the null case fails closed.
        bool isSecure = TryGetHttpContext(context)?.Request.IsHttps ?? false;

        Span<byte> bodyHash = stackalloc byte[GrpcMessageBodyHash.HashSizeInBytes];
        GrpcMessageBodyHash.Compute(request, bodyHash);

        RaftTransportAuthenticationResult result = authenticator.ValidateWithBodyHash(
            "POST",
            context.Method,
            bodyHash,
            signature,
            senderNode,
            timestamp,
            nonce,
            isSecureTransport: isSecure);

        if (!result.IsAuthenticated)
        {
            logger.LogWarning("[RaftService] gRPC auth rejected for {Method}: {Status}", context.Method, result.Status);
            throw new RpcException(new Status(StatusCode.Unauthenticated, result.Status.ToString()));
        }
    }

    /// <summary>
    /// Returns the ASP.NET Core <see cref="HttpContext"/> backing this call, or null when the call
    /// is not hosted by ASP.NET Core.
    /// </summary>
    /// <remarks>
    /// Grpc.AspNetCore's <c>GetHttpContext()</c> throws off-host rather than returning null, despite
    /// its nullable-looking usage. Both authentication branches must fail closed there — with no
    /// HttpContext neither the TLS state nor the client certificate can be observed, so there is no
    /// evidence on which to authenticate anyone — and converting the throw to null lets them reject
    /// with a proper Unauthenticated status instead of faulting the call with an opaque Internal
    /// error. The try block costs nothing when the exception does not occur, which is every request
    /// under Kestrel.
    /// </remarks>
    private static HttpContext? TryGetHttpContext(ServerCallContext context)
    {
        try
        {
            return context.GetHttpContext();
        }
        catch (InvalidOperationException)
        {
            return null;
        }
    }

    /// <summary>
    /// Handles a handshake request by delegating to the IRaft implementation, using the details provided in the request.
    /// </summary>
    /// <param name="request">The handshake request containing the partition ID, maximum log ID, and endpoint details.</param>
    /// <param name="context">The server call context associated with the gRPC request.</param>
    /// <returns>A task representing the asynchronous operation, with a result of type GrpcHandshakeResponse.</returns>
    public override async Task<GrpcHandshakeResponse> Handshake(GrpcHandshakeRequest request, ServerCallContext context)
    {
        ValidateAuth(context, request);

        await raft.Handshake(new(
            request.NodeId,
            request.Partition,
            request.MaxLogId,
            request.Endpoint
        ));

        if (raft is RaftManager manager)
        {
            HandshakeResponse response = manager.GetHandshakeResponse(request.Partition);
            return new()
            {
                NodeId = response.NodeId,
                MaxLogId = response.MaxLogId,
                Endpoint = response.Endpoint
            };
        }

        return new();
    }

    /// <summary>
    /// Processes a vote request by delegating the operation to the IRaft implementation, using the provided request details.
    /// </summary>
    /// <param name="request">The gRPC vote request containing details such as partition ID, term, maximum log ID, timestamp, and endpoint.</param>
    /// <param name="context">The server call context associated with the gRPC request.</param>
    /// <returns>A task representing the asynchronous operation, with a result of type GrpcVoteResponse.</returns>
    public override Task<GrpcVoteResponse> Vote(GrpcVoteRequest request, ServerCallContext context)
    {
        ValidateAuth(context, request);

        raft.Vote(new(
            request.Partition,
            request.Term,
            request.MaxLogId,
            request.LastLogTerm,
            new(request.TimeNode, request.TimePhysical, request.TimeCounter),
            request.Endpoint,
            request.PreVote
        ));

        return voteResponse;
    }

    /// <summary>
    /// Handles a request to vote as part of the Raft consensus algorithm, delegating to the IRaft implementation with the provided details.
    /// </summary>
    /// <param name="request">The vote request containing the partition ID, term, maximum log ID, timestamp details, and endpoint information.</param>
    /// <param name="context">The server call context associated with the gRPC request.</param>
    /// <returns>A task that represents the asynchronous operation, returning a response of type GrpcRequestVotesResponse.</returns>
    public override Task<GrpcRequestVotesResponse> RequestVotes(GrpcRequestVotesRequest request, ServerCallContext context)
    {
        ValidateAuth(context, request);

        raft.RequestVote(new(
            request.Partition,
            request.Term,
            request.MaxLogId,
            request.LastLogTerm,
            new(request.TimeNode, request.TimePhysical, request.TimeCounter),
            request.Endpoint,
            request.PreVote,
            request.NoticeOnly
        ));

        return requestVoteResponse;
    }

    /// <summary>
    /// Processes an AppendLogs request by delegating the logs and associated metadata to the IRaft implementation.
    /// </summary>
    /// <param name="request">The AppendLogs request containing partition information, term, timestamp, endpoint, and log entries.</param>
    /// <param name="context">The server call context associated with the gRPC request.</param>
    /// <returns>A task representing the asynchronous operation, with a result of type GrpcAppendLogsResponse.</returns>
    public override Task<GrpcAppendLogsResponse> AppendLogs(GrpcAppendLogsRequest request, ServerCallContext context)
    {
        ValidateAuth(context, request);

        raft.AppendLogs(new(
            request.Partition,
            request.Term,
            new(request.TimeNode, request.TimePhysical, request.TimeCounter),
            request.Endpoint,
            GetLogs(request.Logs),
            request.PrevLogIndex,
            request.PrevLogTerm
        )
        {
            Quiesce = request.Quiesce,
            RetentionFloor = request.RetentionFloor,
            RetentionBudget = request.RetentionBudget,
        });

        return appendLogsResponse;
    }
    
    public override Task<GrpcCompleteAppendLogsResponse> CompleteAppendLogs(GrpcCompleteAppendLogsRequest request, ServerCallContext context)
    {
        ValidateAuth(context, request);

        raft.CompleteAppendLogs(new(
            request.Partition, 
            request.Term, 
            new(request.TimeNode, request.TimePhysical, request.TimeCounter), 
            request.Endpoint,
            (RaftOperationStatus)request.Status,
            request.CommitIndex,
            request.DurableIndex,
            request.WalStallMs,
            request.PresentIndex,
            request.PresentTerm,
            request.SeedIndex
        ));
        
        return completeAppendLogsResponse;
    }

    private static List<RaftLog> GetLogs(RepeatedField<GrpcRaftLog> requestLogs)
    {
        List<RaftLog> logs = new(requestLogs.Count);

        foreach (GrpcRaftLog? requestLog in requestLogs)
        {
            RaftLog raftLog = new()
            {
                Id = requestLog.Id,
                Term = requestLog.Term,
                Type = (RaftLogType)requestLog.Type,
                Time = new(requestLog.TimeNode, requestLog.TimePhysical, requestLog.TimeCounter),
                LogType = requestLog.LogType
            };
            
            // RaftLog.LogData is a byte[], and the happy path aliases the ByteString's backing array
            // zero-copy. A non-array-backed ByteString (rare) has no array to alias and must be
            // materialized into a byte[]; consuming it via .Span would only be .ToArray()'d straight back
            // into LogData, an identical copy — so the ToByteArray fallback is kept on purpose
            // because the downstream truly needs a byte[].
            //
            // INVARIANT: this aliased array outlives the RPC handler — RaftPartition.AppendLogs posts
            // these RaftLogs onto the partition executor channel, where they are consumed asynchronously
            // and persisted to the WAL. That is safe only because Grpc.Net's default deserializer
            // allocates a fresh array per message and never recycles it. If a pooled-buffer message
            // serializer is ever adopted, this alias becomes a use-after-free/corruption hazard and the
            // happy path must copy (ToByteArray) instead.
            //
            // The offset/length check enforces the second half of that assumption rather than trusting
            // it. A ByteString backed by a slice of a larger array — a non-zero Offset, or a Count
            // shorter than the array — would otherwise alias the WHOLE backing array, so the entry
            // persisted to the WAL would carry bytes belonging to other messages. That is durable log
            // corruption, not a transient misread, and nothing downstream would detect it. Failing the
            // check costs one copy on a path that does not currently occur.
            if (MemoryMarshal.TryGetArray(requestLog.Data.Memory, out ArraySegment<byte> segment)
                && segment.Array is { } backingArray
                && segment.Offset == 0
                && segment.Count == backingArray.Length)
            {
                raftLog.LogData = backingArray;
            }
            else
            {
                raftLog.LogData = requestLog.Data.ToByteArray();
            }
            
            logs.Add(raftLog);
        }

        return logs;
    }
    
    public override async Task BatchRequests(
        IAsyncStreamReader<GrpcBatchRequestsRequest> requestStream,
        IServerStreamWriter<GrpcBatchRequestsResponse> responseStream,
        ServerCallContext context
    )
    {
        if (raft is null)
            throw new InvalidOperationException("Raft is null");

        // Null body: the stream is authenticated once here, before any message is read, so there is
        // no single request to bind. Per-message integrity on this path rests on the transport — see
        // the ValidateAuth remarks.
        ValidateAuth(context, request: null);

        int? receiveLimitInForce = ReceiveLimitInForce(context);
        WarnOnceIfReceiveLimitBelowConfigured(receiveLimitInForce);

        try
        {
            // One reusable response per stream: the client drains and discards these (real
            // acknowledgement travels via protocol-level CompleteAppendLogs), so the only purpose
            // of writing anything back is to keep the client's response-drain health loop producing
            // observable frames. We therefore write at most one per inbound batch rather than one
            // per item — see the WriteAsync below.
            GrpcBatchRequestsResponse response = new() { RequestId = 0 };

            await foreach (GrpcBatchRequestsRequest message in requestStream.ReadAllAsync())
            {
                foreach (GrpcBatchRequestsRequestItem request in message.Requests)
                {
                    // Every payload is null-checked BEFORE it is dereferenced. A typed item with no
                    // payload is a real wire shape, not a hypothetical: a sender-side mapping gap
                    // shipped every TransferLeadershipSuggestion that way for years, and the old
                    // null-forgiving dereference turned each one into a bare NullReferenceException
                    // with a single stack frame — undiagnosable from logs (the Caraxes 30-second
                    // "BatchRequests: NullReferenceException" finding). Dropping the item is always
                    // safe: batch items are fire-and-forget, and real acknowledgement travels at the
                    // protocol level (CompleteAppendLogs) or not at all.
                    try
                    {
                        switch (request.Type)
                        {
                            case GrpcBatchRequestsRequestType.Handshake:
                            {
                                if (request.Handshake is not { } handshake)
                                {
                                    LogMissingBatchItemPayload(request.Type, context);
                                    break;
                                }

                                await raft.Handshake(new(
                                    handshake.NodeId,
                                    handshake.Partition,
                                    handshake.MaxLogId,
                                    handshake.Endpoint
                                ));
                                break;
                            }

                            case GrpcBatchRequestsRequestType.RequestVotes:
                            {
                                if (request.RequestVotes is not { } requestVotes)
                                {
                                    LogMissingBatchItemPayload(request.Type, context);
                                    break;
                                }

                                raft.RequestVote(new(
                                    requestVotes.Partition,
                                    requestVotes.Term,
                                    requestVotes.MaxLogId,
                                    requestVotes.LastLogTerm,
                                    new(requestVotes.TimeNode, requestVotes.TimePhysical, requestVotes.TimeCounter),
                                    requestVotes.Endpoint,
                                    requestVotes.PreVote,
                                    requestVotes.NoticeOnly
                                ));
                                break;
                            }

                            case GrpcBatchRequestsRequestType.Vote:
                            {
                                if (request.Vote is not { } voteRequest)
                                {
                                    LogMissingBatchItemPayload(request.Type, context);
                                    break;
                                }

                                raft.Vote(new(
                                    voteRequest.Partition,
                                    voteRequest.Term,
                                    voteRequest.MaxLogId,
                                    voteRequest.LastLogTerm,
                                    new(voteRequest.TimeNode, voteRequest.TimePhysical, voteRequest.TimeCounter),
                                    voteRequest.Endpoint,
                                    voteRequest.PreVote
                                ));
                                break;
                            }

                            case GrpcBatchRequestsRequestType.StepDownNotice:
                            {
                                if (raft is not RaftManager manager)
                                    throw new InvalidOperationException("raft is not a RaftManager");

                                if (request.StepDownNotice is not { } stepDownNotice)
                                {
                                    LogMissingBatchItemPayload(request.Type, context);
                                    break;
                                }

                                manager.StepDownNotice(new(
                                    stepDownNotice.Partition,
                                    stepDownNotice.Term,
                                    new(stepDownNotice.TimeNode, stepDownNotice.TimePhysical, stepDownNotice.TimeCounter),
                                    stepDownNotice.Endpoint
                                ));
                                break;
                            }

                            case GrpcBatchRequestsRequestType.TransferLeadership:
                            {
                                if (raft is not RaftManager transferManager)
                                    throw new InvalidOperationException("raft is not a RaftManager");

                                if (request.TransferLeadership is not { } transferLeadership)
                                {
                                    LogMissingBatchItemPayload(request.Type, context);
                                    break;
                                }

                                transferManager.TransferLeadership(new(
                                    transferLeadership.Partition,
                                    transferLeadership.Term,
                                    new(transferLeadership.TimeNode, transferLeadership.TimePhysical, transferLeadership.TimeCounter),
                                    transferLeadership.Endpoint,
                                    transferLeadership.TargetEndpoint
                                ));
                                break;
                            }

                            case GrpcBatchRequestsRequestType.TransferLeadershipSuggestion:
                            {
                                if (raft is not RaftManager suggestionManager)
                                    throw new InvalidOperationException("raft is not a RaftManager");

                                if (request.TransferLeadershipSuggestion is not { } s)
                                {
                                    LogMissingBatchItemPayload(request.Type, context);
                                    break;
                                }

                                suggestionManager.ReceiveTransferLeadershipSuggestion(new(
                                    s.Partition,
                                    s.Term,
                                    new(s.TimeNode, s.TimePhysical, s.TimeCounter),
                                    s.SuggestedBy,
                                    s.TargetEndpoint
                                ));
                                break;
                            }

                            case GrpcBatchRequestsRequestType.Reseed:
                            {
                                if (raft is not RaftManager reseedManager)
                                    throw new InvalidOperationException("raft is not a RaftManager");

                                if (request.Reseed is not { } reseed)
                                {
                                    LogMissingBatchItemPayload(request.Type, context);
                                    break;
                                }

                                reseedManager.ReceiveReseedRequest(new(
                                    reseed.Partition,
                                    reseed.Term,
                                    new(reseed.TimeNode, reseed.TimePhysical, reseed.TimeCounter),
                                    reseed.Endpoint
                                ));
                                break;
                            }

                            case GrpcBatchRequestsRequestType.AppendLogs:
                            {
                                if (request.AppendLogs is not { } appendLogsRequest)
                                {
                                    LogMissingBatchItemPayload(request.Type, context);
                                    break;
                                }

                                raft.AppendLogs(new(
                                    appendLogsRequest.Partition,
                                    appendLogsRequest.Term,
                                    new(appendLogsRequest.TimeNode, appendLogsRequest.TimePhysical, appendLogsRequest.TimeCounter),
                                    appendLogsRequest.Endpoint,
                                    GetLogs(appendLogsRequest.Logs),
                                    appendLogsRequest.PrevLogIndex,
                                    appendLogsRequest.PrevLogTerm
                                )
                                {
                                    Quiesce = appendLogsRequest.Quiesce,
                                    RetentionFloor = appendLogsRequest.RetentionFloor,
                                    RetentionBudget = appendLogsRequest.RetentionBudget,
                                });
                                break;
                            }

                            case GrpcBatchRequestsRequestType.CompleteAppendLogs:
                            {
                                if (request.CompleteAppendLogs is not { } completeAppendLogsRequest)
                                {
                                    LogMissingBatchItemPayload(request.Type, context);
                                    break;
                                }

                                raft.CompleteAppendLogs(new(
                                    completeAppendLogsRequest.Partition,
                                    completeAppendLogsRequest.Term,
                                    new(completeAppendLogsRequest.TimeNode, completeAppendLogsRequest.TimePhysical, completeAppendLogsRequest.TimeCounter),
                                    completeAppendLogsRequest.Endpoint,
                                    (RaftOperationStatus)completeAppendLogsRequest.Status,
                                    completeAppendLogsRequest.CommitIndex,
                                    completeAppendLogsRequest.DurableIndex,
                                    completeAppendLogsRequest.WalStallMs,
                                    completeAppendLogsRequest.PresentIndex,
                                    completeAppendLogsRequest.PresentTerm,
                                    completeAppendLogsRequest.SeedIndex
                                ));

                                break;
                            }

                            case GrpcBatchRequestsRequestType.Ping:
                            default:
                                break;
                        }
                    }
                    catch (Exception ex)
                    {
                        // ex (not ex.StackTrace): a diagnosable record needs the inner exceptions
                        // and their frames, and the item type plus peer identify what was being
                        // processed — the old {Message}\n{StackTrace} form logged a single frame
                        // with no peer, which made these occurrences unattributable for years.
                        logger.LogError(
                            "BatchRequests: failed to process {ItemType} item from {Peer}: {Exception}",
                            request.Type, context.Peer, ex.ToString());
                    }
                }

                // Emit a single lightweight response per inbound batch instead of one per item.
                // Hot AppendLogs/CompleteAppendLogs traffic (especially when coalesced into large
                // multi-item batches) previously produced one reverse-direction HTTP/2 frame, server
                // write await, and protobuf wakeup per item — none of which affect quorum or delivery,
                // since senders return synthetic responses and rely on CompleteAppendLogs for real
                // acks. One frame per batch still feeds the client's response-drain loop so stream
                // fault detection keeps working.
                await responseStream.WriteAsync(response);
            }
        }
        catch (Exception ex) when (ex is OperationCanceledException
                                   || (ex is RpcException rpc && rpc.StatusCode == StatusCode.Cancelled)
                                   || ex is IOException)
        {
            // Routine stream teardown: the client cancelled, the connection dropped, or the host is
            // shutting down. The client re-opens the stream on its next send, so this is not an
            // error — logging it as one buried the real failures among restart noise.
            if (logger.IsEnabled(LogLevel.Debug))
                logger.LogDebug("BatchRequests: stream from {Peer} closed: {Message}", context.Peer, ex.Message);
        }
        catch (RpcException ex) when (ex.StatusCode == StatusCode.ResourceExhausted)
        {
            // A frame over this node's receive limit. The limit in force comes from the host's gRPC
            // options, not from RaftConfiguration — the two differ when the host registered gRPC
            // without AddKommanderGrpc — so both are named: the previous line reported the configured
            // 16 MiB while a 4 MB library default was refusing 4 MiB frames. The call is failed with
            // the status rather than completed: returning normally completed it with OK, and the
            // sender logged `RpcException: Status(StatusCode="OK")` for a frame this side refused.
            string inForce = receiveLimitInForce?.ToString() ?? "unknown";

            logger.LogError(
                "BatchRequests: stream from {Peer} failed: a frame exceeded this node's gRPC receive limit in force ({ReceiveLimitInForce} bytes; RaftConfiguration.GrpcMaxMessageBytes={ConfiguredBytes}); the sender's MaxOutboundBatchBytes and MaxBackfillBytesPerRound plus framing must stay below the limit in force. {Message}",
                context.Peer, inForce, raft.Configuration.GrpcMaxMessageBytes, ex.Message);

            throw new RpcException(new Status(
                StatusCode.ResourceExhausted,
                $"BatchRequests frame exceeded the receiver's gRPC receive limit in force ({inForce} bytes; receiver GrpcMaxMessageBytes={raft.Configuration.GrpcMaxMessageBytes}): lower MaxOutboundBatchBytes/MaxBackfillBytesPerRound on the sender, or register the receiver's gRPC with AddKommanderGrpc() so the configured limit applies"));
        }
        catch (Exception ex)
        {
            logger.LogError("BatchRequests: stream from {Peer} failed: {Exception}", context.Peer, ex.ToString());
        }
    }

    /// <summary>
    /// The receive limit the host's gRPC options apply to this service, resolved through the call's
    /// request services, or <see langword="null"/> when the call carries no HTTP context (direct
    /// invocation in tests). See <see cref="GrpcCommunicationExtensions.ResolveRaftReceiveLimit"/>.
    /// </summary>
    private static int? ReceiveLimitInForce(ServerCallContext context) =>
        TryGetHttpContext(context)?.RequestServices is { } services
            ? GrpcCommunicationExtensions.ResolveRaftReceiveLimit(services)
            : null;

    /// <summary>1 once the receive-limit mismatch below was logged; it is a wiring fact, so once per process is enough.</summary>
    private static int receiveLimitMismatchLogged;

    /// <summary>
    /// Logs, once per process, that the receive limit in force for this service is below
    /// <see cref="RaftConfiguration.GrpcMaxMessageBytes"/>. <see cref="GrpcCommunicationExtensions.MapGrpcRaftRoutes"/>
    /// lines the two up when it maps the service; this covers a host that mapped the service itself.
    /// A sender sizes its frames by the configuration, so a frame of MaxOutboundBatchBytes plus
    /// framing is refused by a lower limit and tears the replication stream down.
    /// </summary>
    private void WarnOnceIfReceiveLimitBelowConfigured(int? receiveLimitInForce)
    {
        if (receiveLimitInForce is not { } inForce || inForce >= raft.Configuration.GrpcMaxMessageBytes)
            return;

        if (Interlocked.Exchange(ref receiveLimitMismatchLogged, 1) != 0)
            return;

        logger.LogError(
            "The gRPC receive limit in force for the Raft service is {InForceBytes} bytes, below RaftConfiguration.GrpcMaxMessageBytes ({ConfiguredBytes}): BatchRequests frames up to the sender's MaxOutboundBatchBytes plus framing will be refused and tear the replication stream down. Register gRPC with AddKommanderGrpc(), or map the service with MapGrpcRaftRoutes()",
            inForce, raft.Configuration.GrpcMaxMessageBytes);
    }

    /// <summary>
    /// Records a batch item that declared a type but carried no payload for it, then lets the
    /// caller drop it. Kept at Error because the only known producer of this shape is a
    /// sender-side mapping bug (a missing branch in <c>GrpcCommunication.TryMapBatchItem</c>), and
    /// the message must name the type and the peer so the next occurrence is attributable — the
    /// bare NullReferenceException this replaces was not.
    /// </summary>
    private void LogMissingBatchItemPayload(GrpcBatchRequestsRequestType type, ServerCallContext context) =>
        logger.LogError(
            "BatchRequests: item of type {ItemType} from {Peer} carried no payload — item dropped",
            type, context.Peer);

    /// <summary>
    /// Handles a <c>Leave</c> RPC from a departing node requesting removal from the committed roster.
    /// If this node is the P0 leader it commits the removal; otherwise returns the current leader as a hint.
    /// </summary>
    public override async Task<GrpcLeaveResponse> Leave(GrpcLeaveRequest request, ServerCallContext context)
    {
        ValidateAuth(context, request);

        if (raft is not RaftManager manager)
            return new GrpcLeaveResponse { Success = false };

        Data.LeaveResponse response = await manager.ReceiveLeave(
            new Data.LeaveRequest(request.Endpoint, request.NodeId),
            context.CancellationToken).ConfigureAwait(false);

        return new GrpcLeaveResponse
        {
            Success = response.Success,
            LeaderHint = response.LeaderHint ?? "",
            Terminal = response.Terminal,
            MembershipVersion = response.MembershipVersion
        };
    }

    /// <summary>
    /// Handles a <c>SetMemberRole</c> RPC: a roster role transition for the decommission drain
    /// (start a drain with <c>Voter → Leaving</c>, or roll one back). Committed only on the P0
    /// leader; otherwise returns the current leader as a hint.
    /// </summary>
    public override async Task<GrpcSetMemberRoleResponse> SetMemberRole(GrpcSetMemberRoleRequest request, ServerCallContext context)
    {
        ValidateAuth(context, request);

        if (raft is not RaftManager manager)
            return new GrpcSetMemberRoleResponse { Success = false, Status = (int)Data.RaftOperationStatus.Errored };

        Data.SetMemberRoleResponse response = await manager.ReceiveSetMemberRole(
            new Data.SetMemberRoleRequest(request.Endpoint, request.NodeId, (System.ClusterMemberRole)request.TargetRole),
            context.CancellationToken).ConfigureAwait(false);

        return new GrpcSetMemberRoleResponse
        {
            Success = response.Success,
            LeaderHint = response.LeaderHint ?? "",
            Status = (int)response.Status,
            MembershipVersion = response.MembershipVersion
        };
    }

    /// <summary>
    /// Handles a direct SWIM probe.  The receiver replies with its current incarnation so the
    /// sender can record a fresh <c>Alive</c> liveness entry without a full gossip round.
    /// </summary>
    public override Task<GrpcPingResponse> Ping(GrpcPingRequest request, ServerCallContext context)
    {
        ValidateAuth(context, request);

        if (raft is not RaftManager manager)
            return Task.FromResult(new GrpcPingResponse { Alive = false });

        GossipPingResponse resp = manager.ReceivePing(new GossipPingRequest(request.SenderEndpoint));
        return Task.FromResult(new GrpcPingResponse { Alive = resp.Alive, Incarnation = resp.Incarnation, PhysicalTimeMs = resp.PhysicalTimeMs, HlcTimeMs = resp.HlcTimeMs });
    }

    /// <summary>
    /// Handles an indirect SWIM probe request.  This node relays a direct <c>Ping</c> to the
    /// target endpoint and reports whether the target was reachable, allowing the originator to
    /// distinguish a one-way path failure from a dead node.
    /// </summary>
    public override async Task<GrpcPingReqResponse> PingReq(GrpcPingReqRequest request, ServerCallContext context)
    {
        ValidateAuth(context, request);

        if (raft is not RaftManager manager)
            return new GrpcPingReqResponse { Reached = false };

        GossipPingReqResponse resp = await manager.ReceivePingReq(
            new GossipPingReqRequest(request.SenderEndpoint, request.TargetEndpoint),
            context.CancellationToken).ConfigureAwait(false);

        return new GrpcPingReqResponse { Reached = resp.Reached };
    }

    /// <summary>
    /// Receives a gossip push from a peer, applies the roster if it is newer, and responds
    /// with the local roster when strictly ahead, completing the push-pull exchange in one
    /// round trip.
    /// </summary>
    public override Task<GrpcGossipResponse> Gossip(GrpcGossipRequest request, ServerCallContext context)
    {
        ValidateAuth(context, request);

        if (raft is not RaftManager manager)
            return Task.FromResult(new GrpcGossipResponse());

        ClusterMembership? roster = null;
        if (!request.RosterJson.IsEmpty)
            roster = global::System.Text.Json.JsonSerializer.Deserialize(request.RosterJson.Span, Kommander.System.SystemJsonContext.Default.ClusterMembership);

        NodeLoadReport? loadReport = null;
        if (!request.LoadReportJson.IsEmpty)
            loadReport = global::System.Text.Json.JsonSerializer.Deserialize(request.LoadReportJson.Span, Kommander.System.SystemJsonContext.Default.NodeLoadReport);

        GossipMessage digest = new(request.SenderEndpoint, request.MembershipVersion, roster)
        {
            LoadReport = loadReport,
        };
        GossipAck ack = manager.ReceiveGossip(digest);

        GrpcGossipResponse grpcResponse = new()
        {
            MembershipVersion = ack.MembershipVersion,
            RosterJson = ack.Roster is not null
                ? Google.Protobuf.ByteString.CopyFromUtf8(global::System.Text.Json.JsonSerializer.Serialize(ack.Roster, Kommander.System.SystemJsonContext.Default.ClusterMembership))
                : Google.Protobuf.ByteString.Empty
        };

        return Task.FromResult(grpcResponse);
    }

    /// <summary>
    /// Returns the last committed log index the local partition has seen from the queried
    /// follower endpoint.  Used by a remote P0 leader to evaluate learner lag across
    /// partitions it does not locally lead.
    /// </summary>
    public override async Task<GrpcGetFollowerLagResponse> GetFollowerLag(GrpcGetFollowerLagRequest request, ServerCallContext context)
    {
        ValidateAuth(context, request);

        if (raft is not RaftManager manager)
            return new GrpcGetFollowerLagResponse { HasValue = false };

        long? lag = await manager.GetFollowerLagAsync(request.PartitionId, request.FollowerEndpoint).ConfigureAwait(false);

        return lag.HasValue
            ? new GrpcGetFollowerLagResponse { HasValue = true, Value = lag.Value }
            : new GrpcGetFollowerLagResponse { HasValue = false };
    }

    /// <summary>
    /// Answers a non-leader's read-index fetch (<c>ConfirmLocalApplicationAsync</c>): runs the
    /// local read-index confirmation machinery and returns the quorum-confirmed commit frontier.
    /// A node that is not (or no longer) the partition leader answers <c>Success = false</c> —
    /// its ack round cannot complete — which the caller treats as "not confirmed".
    /// </summary>
    public override async Task<GrpcGetReadIndexResponse> GetReadIndex(GrpcGetReadIndexRequest request, ServerCallContext context)
    {
        ValidateAuth(context, request);

        if (raft is not RaftManager manager)
            return new GrpcGetReadIndexResponse { Success = false, ReadIndex = -1 };

        Data.GetReadIndexResponse response = await manager
            .ReceiveGetReadIndex(new Data.GetReadIndexRequest(request.PartitionId), context.CancellationToken)
            .ConfigureAwait(false);

        return new GrpcGetReadIndexResponse { Success = response.Success, ReadIndex = response.ReadIndex };
    }

    /// <summary>
    /// Handles an <c>InstallSnapshot</c> RPC from the partition leader.
    /// Delegates to <see cref="RaftManager.ReceiveInstallSnapshot"/> which imports the state
    /// and seeds the WAL with a <c>CommittedCheckpoint</c> at the snapshot index.
    /// </summary>
    public override async Task<GrpcInstallSnapshotResponse> InstallSnapshot(GrpcInstallSnapshotRequest request, ServerCallContext context)
    {
        ValidateAuth(context, request);

        if (raft is not RaftManager manager)
            return new GrpcInstallSnapshotResponse { Success = false };

        Data.SnapshotRequest snapshotRequest = new()
        {
            SessionId = request.SessionId,
            PartitionId = request.PartitionId,
            SnapshotIndex = request.SnapshotIndex,
            FollowerEndpoint = request.FollowerEndpoint,
            ChunkIndex = request.ChunkIndex,
            IsLast = request.IsLast,
            // Zero-copy view over the incoming ByteString instead of ToByteArray(). Valid for the
            // duration of this handler; ReceiveInstallSnapshot copies it into the receive MemoryStream
            // synchronously (under the session lock) before this call returns.
            Data = request.Data.Memory,
            Kind = (Data.SnapshotKind)request.Kind,
            LeaderTerm = request.LeaderTerm,
            LeaderEndpoint = request.LeaderEndpoint,
            LastIncludedTerm = request.LastIncludedTerm,
            SnapshotChecksum = request.SnapshotChecksum,
            Forced = request.Forced,
            InstallPolling = request.InstallPolling,
            StatusQuery = request.StatusQuery,
            Time = new(request.TimeNode, request.TimePhysical, request.TimeCounter),
        };

        Data.SnapshotResponse result = await manager.ReceiveInstallSnapshot(
            snapshotRequest, context.CancellationToken).ConfigureAwait(false);

        return new GrpcInstallSnapshotResponse
        {
            Success = result.Success,
            Outcome = (int)result.Outcome,
            InstallSessionId = result.InstallSessionId,
            InstallIndex = result.InstallIndex,
            InstallLeaderTerm = result.InstallLeaderTerm,
            InstallLeaderEndpoint = result.InstallLeaderEndpoint,
            InstallProgress = result.InstallProgress,
        };
    }

    /// <summary>
    /// Handles a <c>Join</c> RPC from a node requesting to enter the cluster as a Learner.
    /// If this node is the P0 leader it commits the joiner; otherwise returns the current leader as a hint.
    /// </summary>
    public override async Task<GrpcJoinResponse> Join(GrpcJoinRequest request, ServerCallContext context)
    {
        ValidateAuth(context, request);

        if (raft is not RaftManager manager)
            return new GrpcJoinResponse { Success = false };

        Data.JoinResponse response = await manager.ReceiveJoin(new Data.JoinRequest(request.Endpoint, request.NodeId)).ConfigureAwait(false);

        return new GrpcJoinResponse
        {
            Success = response.Success,
            LeaderHint = response.LeaderHint ?? "",
            MembershipVersion = response.MembershipVersion
        };
    }
}
