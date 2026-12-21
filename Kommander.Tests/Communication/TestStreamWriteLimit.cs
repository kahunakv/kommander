
using System.Collections.Concurrent;
using Grpc.Core;
using Kommander.Communication;
using Kommander.Communication.Grpc;

namespace Kommander.Tests.Communication;

/// <summary>
/// The time limit of a gRPC stream write (<see cref="RaftConfiguration.TransportSendTimeout"/>):
/// a write that does not return is abandoned, the call is disposed and re-opened, the stream's
/// lock is released, and a writer that waited behind it writes on the new call. Before the limit
/// existed, one such write held the lock and its caller for the rest of the process.
/// </summary>
/// <remarks>
/// The streams here are built on a fake call factory, so no channel is involved. The rebuild of
/// the pooled channel under a stuck stream is tested against a real connection in
/// <see cref="TestSharedChannelsSendTimeoutRebuild"/>.
/// </remarks>
public sealed class TestStreamWriteLimit
{
    private static readonly TimeSpan Limit = TimeSpan.FromMilliseconds(200);

    /// <summary>Slack for a loaded machine. The property under test is "returns", not "returns in 200 ms".</summary>
    private static readonly TimeSpan Slack = TimeSpan.FromSeconds(10);

    private sealed class FakeResponseReader : IAsyncStreamReader<GrpcBatchRequestsResponse>
    {
        private readonly TaskCompletionSource<bool> tcs = new(TaskCreationOptions.RunContinuationsAsynchronously);
        public GrpcBatchRequestsResponse Current => new();
        public Task<bool> MoveNext(CancellationToken cancellationToken) => tcs.Task;
        public void Fault(Exception ex) => tcs.TrySetException(ex);
    }

    /// <summary>A request writer whose writes complete at once, or never, as the test set it.</summary>
    private sealed class FakeRequestWriter(bool hangs) : IClientStreamWriter<GrpcBatchRequestsRequest>
    {
        public readonly TaskCompletionSource Hung = new(TaskCreationOptions.RunContinuationsAsynchronously);
        public readonly ConcurrentQueue<GrpcBatchRequestsRequest> Written = new();

        public WriteOptions? WriteOptions { get; set; }

        public Task WriteAsync(GrpcBatchRequestsRequest message)
        {
            Written.Enqueue(message);
            return hangs ? Hung.Task : Task.CompletedTask;
        }

        public Task CompleteAsync() => Task.CompletedTask;
    }

    /// <summary>
    /// Creates the calls of one stream slot. The writes of the calls whose index is in
    /// <see cref="HangingCalls"/> never complete, not even when the call is disposed: the worst
    /// case, in which the library does not honour the dispose either.
    /// </summary>
    private sealed class CallFactory
    {
        public readonly List<FakeRequestWriter> Writers = [];
        public readonly List<bool> Disposed = [];
        public readonly HashSet<int> HangingCalls = [];

        public int Created => Writers.Count;

        public AsyncDuplexStreamingCall<GrpcBatchRequestsRequest, GrpcBatchRequestsResponse> Create()
        {
            int index = Writers.Count;
            FakeRequestWriter writer = new(HangingCalls.Contains(index));
            FakeResponseReader reader = new();
            Writers.Add(writer);
            Disposed.Add(false);

            return new AsyncDuplexStreamingCall<GrpcBatchRequestsRequest, GrpcBatchRequestsResponse>(
                writer,
                reader,
                Task.FromResult(new Metadata()),
                () => throw new InvalidOperationException("Unable to get the status because the call is not complete."),
                () => new Metadata(),
                () =>
                {
                    Disposed[index] = true;
                    reader.Fault(new RpcException(new Status(StatusCode.Cancelled, "gRPC call disposed.")));
                });
        }
    }

    private static GrpcBatchRequestsRequest Frame(int partition)
    {
        GrpcBatchRequestsRequest frame = new();
        frame.Requests.Add(new GrpcBatchRequestsRequestItem
        {
            Type = GrpcBatchRequestsRequestType.Vote,
            Vote = new GrpcVoteRequest { Partition = partition, Endpoint = "test" }
        });
        return frame;
    }

    [Fact]
    public async Task WriteThatNeverCompletes_IsAbandonedAtTheLimit_AndTheStreamReopens()
    {
        CallFactory factory = new();
        factory.HangingCalls.Add(0);
        GrpcInterSharedStreaming slot = new(factory.Create);
        AsyncDuplexStreamingCall<GrpcBatchRequestsRequest, GrpcBatchRequestsResponse> stuck = slot.Streaming;

        Task write = GrpcCommunication.WriteFrameAsync(slot, Frame(1), Limit);

        TransportSendTimeoutException ex = await Assert.ThrowsAsync<TransportSendTimeoutException>(
            () => write.WaitAsync(Slack, TestContext.Current.CancellationToken));

        Assert.True(ex.WriteAbandoned);

        // The stuck call is disposed and replaced at the moment of the abandon, not at a later hand-out.
        Assert.True(factory.Disposed[0]);
        Assert.Equal(2, factory.Created);
        Assert.NotSame(stuck, slot.Streaming);

        // The lock is free, and the next frame goes out on the new call.
        Assert.Equal(1, slot.Semaphore.CurrentCount);

        await GrpcCommunication.WriteFrameAsync(slot, Frame(2), Limit).WaitAsync(Slack, TestContext.Current.CancellationToken);

        Assert.Equal(2, factory.Created);
        GrpcBatchRequestsRequest delivered = Assert.Single(factory.Writers[1].Written);
        Assert.Equal(2, delivered.Requests[0].Vote.Partition);
    }

    /// <summary>
    /// The head-of-line case: a second writer waits for the lock that the stuck write holds. The
    /// holder's limit started first, so the holder gives up first and the waiter writes on the
    /// re-opened call. The waiter does not fail.
    /// </summary>
    [Fact]
    public async Task WriterBehindAStuckWrite_WritesAfterTheHolderGivesUp()
    {
        CallFactory factory = new();
        factory.HangingCalls.Add(0);
        GrpcInterSharedStreaming slot = new(factory.Create);

        Task holder = GrpcCommunication.WriteFrameAsync(slot, Frame(1), Limit);
        Assert.Equal(0, slot.Semaphore.CurrentCount);

        // Twice the holder's limit: the waiter must not reach its own limit before the holder's ends.
        Task waiter = GrpcCommunication.WriteFrameAsync(slot, Frame(2), Limit * 2);

        await Assert.ThrowsAsync<TransportSendTimeoutException>(
            () => holder.WaitAsync(Slack, TestContext.Current.CancellationToken));
        await waiter.WaitAsync(Slack, TestContext.Current.CancellationToken);

        GrpcBatchRequestsRequest delivered = Assert.Single(factory.Writers[1].Written);
        Assert.Equal(2, delivered.Requests[0].Vote.Partition);
        Assert.Equal(1, slot.Semaphore.CurrentCount);
    }

    /// <summary>
    /// A wait for the lock has the same limit. A waiter that reaches it wrote nothing, so it does
    /// not abandon a write and does not touch the stream.
    /// </summary>
    [Fact]
    public async Task LockWaitAtTheLimit_Throws_AndLeavesTheStreamInPlace()
    {
        CallFactory factory = new();
        GrpcInterSharedStreaming slot = new(factory.Create);
        AsyncDuplexStreamingCall<GrpcBatchRequestsRequest, GrpcBatchRequestsResponse> call = slot.Streaming;

        await slot.Semaphore.WaitAsync(TestContext.Current.CancellationToken);

        try
        {
            TransportSendTimeoutException ex = await Assert.ThrowsAsync<TransportSendTimeoutException>(
                () => GrpcCommunication.WriteFrameAsync(slot, Frame(1), Limit).WaitAsync(Slack, TestContext.Current.CancellationToken));

            Assert.False(ex.WriteAbandoned);
        }
        finally
        {
            slot.Semaphore.Release();
        }

        Assert.Empty(factory.Writers[0].Written);
        Assert.Equal(1, factory.Created);
        Assert.False(factory.Disposed[0]);
        Assert.Same(call, slot.Streaming);
    }

    /// <summary>
    /// With the limit off (<see cref="Timeout.InfiniteTimeSpan"/>, the effective value of a zero
    /// option) a slow write is awaited to its end, as before.
    /// </summary>
    [Fact]
    public async Task WithTheLimitOff_ASlowWriteIsAwaited()
    {
        CallFactory factory = new();
        factory.HangingCalls.Add(0);
        GrpcInterSharedStreaming slot = new(factory.Create);

        Task write = GrpcCommunication.WriteFrameAsync(slot, Frame(1), Timeout.InfiniteTimeSpan);

        await Task.Delay(Limit * 3, TestContext.Current.CancellationToken);
        Assert.False(write.IsCompleted);

        factory.Writers[0].Hung.SetResult();
        await write.WaitAsync(Slack, TestContext.Current.CancellationToken);

        Assert.Equal(1, factory.Created);
        Assert.False(factory.Disposed[0]);
    }

    /// <summary>
    /// A write that fails by itself before the limit keeps the old rule: the failure is rethrown
    /// unchanged and the stream is flagged, so the next writer gets a new call.
    /// </summary>
    [Fact]
    public async Task WriteThatFailsBeforeTheLimit_RethrowsItsOwnError_AndFlagsTheStream()
    {
        CallFactory factory = new();
        factory.HangingCalls.Add(0);
        GrpcInterSharedStreaming slot = new(factory.Create);

        Task write = GrpcCommunication.WriteFrameAsync(slot, Frame(1), TimeSpan.FromSeconds(30));
        factory.Writers[0].Hung.SetException(new RpcException(new Status(StatusCode.Unavailable, "Error connecting to subchannel.")));

        RpcException ex = await Assert.ThrowsAsync<RpcException>(
            () => write.WaitAsync(Slack, TestContext.Current.CancellationToken));
        Assert.Equal(StatusCode.Unavailable, ex.StatusCode);

        await GrpcCommunication.WriteFrameAsync(slot, Frame(2), Limit).WaitAsync(Slack, TestContext.Current.CancellationToken);

        Assert.Equal(2, factory.Created);
        Assert.True(factory.Disposed[0]);
        Assert.Single(factory.Writers[1].Written);
    }

    /// <summary>
    /// The coalescing flusher returns its drained requests to the pool after a write, and after a
    /// failed write too. It must not return them after an abandoned write: that write can still
    /// serialize the frame, and a pooled request handed to another sender meanwhile would put that
    /// sender's entries into this frame.
    /// </summary>
    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task CoalescedFlush_ReturnsItsRequestsToThePool_UnlessTheWriteWasAbandoned(bool abandoned)
    {
        ConcurrentQueue<PendingAppendLogs> pending = new();
        SemaphoreSlim semaphore = new(1, 1);

        GrpcAppendLogsRequest request = new() { Partition = 7, Term = 3, Endpoint = "test" };
        PendingAppendLogs item = new(
            new GrpcBatchRequestsRequestItem { Type = GrpcBatchRequestsRequestType.AppendLogs, AppendLogs = request },
            request);

        Exception thrown = abandoned
            ? new TransportSendTimeoutException("abandoned", writeAbandoned: true)
            : new RpcException(new Status(StatusCode.Unavailable, "failed"));

        Exception caught = await Assert.ThrowsAnyAsync<Exception>(
            () => GrpcCommunication.FlushCoalesced(pending, semaphore, _ => Task.FromException(thrown), maxBatch: 8, item));

        Assert.Same(thrown, caught);
        Assert.Equal(1, semaphore.CurrentCount);

        // The pool scrubs a request when it takes it back, so the scalars tell the two cases apart.
        Assert.Equal(abandoned ? 7 : 0, request.Partition);
    }
}
