
using System.Diagnostics;
using System.Net;
using System.Net.Sockets;
using Google.Protobuf;
using Grpc.Core;
using Grpc.Net.Client;
using Kommander.Communication;
using Kommander.Communication.Grpc;
using Kommander.Data;
using Kommander.Discovery;
using Kommander.Time;
using Kommander.WAL;
using Microsoft.Extensions.Logging.Abstractions;

namespace Kommander.Tests.Communication;

/// <summary>
/// The send limit against a real connection that never answers: a peer that accepts the TCP
/// connection and then stays silent. It sends no HTTP/2 SETTINGS and no WINDOW_UPDATE, so a write
/// to it cannot complete and gRPC has nothing to fail it with until its keepalive runs out, tens
/// of seconds later. This is the nearest a test gets to the stuck link of the Kahuna nightly
/// without a packet filter.
/// </summary>
/// <remarks>
/// Each test owns its listener, and so its URL: the channel pool is process-global.
/// </remarks>
public sealed class TestSharedChannelsSendTimeoutRebuild
{
    private static readonly TimeSpan Limit = TimeSpan.FromMilliseconds(500);

    /// <summary>
    /// Upper bound for a call that must end at <see cref="Limit"/>: slack for a loaded machine,
    /// and still below the 40 s at which the channel's own keepalive would end the call.
    /// </summary>
    private static readonly TimeSpan Bound = TimeSpan.FromSeconds(15);

    private static GrpcChannelPoolOptions Options { get; } = new(2, false, null);

    /// <summary>A TCP listener that accepts every connection and never reads or writes on it.</summary>
    private sealed class SilentPeer : IDisposable
    {
        private readonly TcpListener listener = new(IPAddress.Loopback, 0);
        private readonly CancellationTokenSource stop = new();
        private readonly List<Socket> held = [];

        public SilentPeer()
        {
            listener.Start();
            _ = AcceptAsync();
        }

        public int Port => ((IPEndPoint)listener.LocalEndpoint).Port;

        public string Url => $"http://127.0.0.1:{Port}";

        private async Task AcceptAsync()
        {
            try
            {
                while (true)
                {
                    Socket socket = await listener.AcceptSocketAsync(stop.Token);

                    lock (held)
                        held.Add(socket);
                }
            }
            catch
            {
                // Stopped.
            }
        }

        public void Dispose()
        {
            stop.Cancel();
            listener.Stop();

            lock (held)
            {
                foreach (Socket socket in held)
                    socket.Dispose();
            }
        }
    }

    /// <summary>
    /// One <c>AppendLogs</c> frame larger than the HTTP/2 initial flow-control window, so the write
    /// needs credit from the peer whatever the handler does before the peer's SETTINGS arrive.
    /// </summary>
    private static GrpcBatchRequestsRequest LargeFrame()
    {
        GrpcAppendLogsRequest append = new() { Partition = 1, Term = 1, Endpoint = "test" };
        append.Logs.Add(new GrpcRaftLog { Id = 1, Term = 1, LogType = "test", Data = ByteString.CopyFrom(new byte[512 * 1024]) });

        GrpcBatchRequestsRequest frame = new();
        frame.Requests.Add(new GrpcBatchRequestsRequestItem { Type = GrpcBatchRequestsRequestType.AppendLogs, AppendLogs = append });
        return frame;
    }

    [Fact]
    public async Task WriteTimeoutOnTheOrderedStream_RebuildsSlotZero_AndTheStreamReopensOnTheNewChannel()
    {
        using SilentPeer peer = new();
        string url = peer.Url;

        GrpcInterSharedStreaming ordered = SharedChannels.GetOrderedStreaming(url, null, Options);
        AsyncDuplexStreamingCall<GrpcBatchRequestsRequest, GrpcBatchRequestsResponse> callBefore = ordered.Streaming;
        List<GrpcChannel> before = SharedChannels.GetAllChannels(url, Options);

        Stopwatch elapsed = Stopwatch.StartNew();

        TransportSendTimeoutException ex = await Assert.ThrowsAsync<TransportSendTimeoutException>(
            () => GrpcCommunication.WriteFrameAsync(ordered, LargeFrame(), Limit).WaitAsync(Bound, TestContext.Current.CancellationToken));

        Assert.True(ex.WriteAbandoned);
        Assert.True(elapsed.Elapsed >= Limit - TimeSpan.FromMilliseconds(50), $"the write was given the whole limit ({elapsed.Elapsed})");

        // The message names the channel states at the moment of the abandon: the evidence that the
        // two nightly runs did not have.
        Assert.Contains("Channels before: [0:", ex.Message);

        // Slot 0, which the ordered stream is pinned to, was rebuilt. Slot 1 was not.
        IReadOnlyList<PeerChannelHealth> health = SharedChannels.GetChannelHealth(url);
        Assert.Equal(1, health[0].Rebuilds);
        Assert.Equal(0, health[1].Rebuilds);

        List<GrpcChannel> after = SharedChannels.GetAllChannels(url, Options);
        Assert.NotSame(before[0], after[0]);
        Assert.Same(before[1], after[1]);

        await Assert.ThrowsAsync<ObjectDisposedException>(
            () => before[0].WaitForStateChangedAsync(ConnectivityState.Idle, TestContext.Current.CancellationToken));

        // The slot is the same object, so the ordering guarantee holds; its call is a new one, on
        // the new channel, and the lock is free for the next writer.
        Assert.Same(ordered, SharedChannels.GetOrderedStreaming(url, null, Options));
        Assert.NotSame(callBefore, ordered.Streaming);
        Assert.Equal(1, ordered.Semaphore.CurrentCount);
    }

    /// <summary>
    /// The unary <c>Handshake</c> had no deadline: the dispatcher worker that awaited it on a
    /// channel that does not answer never sent again. With the deadline the call ends, and the
    /// channel is kept because it is Ready: the peer accepted the connection and is only silent.
    /// </summary>
    [Fact]
    public async Task HandshakeToASilentPeer_EndsAtTheDeadline_AndKeepsAReadyChannel()
    {
        using SilentPeer peer = new();

        RaftConfiguration configuration = new()
        {
            Host = "localhost",
            Port = 9000,
            InitialPartitions = 0,
            GrpcScheme = "http://",
            GrpcChannelsPerNode = 2,
            TransportSendTimeout = Limit,
        };

        using RaftManager manager = new(
            configuration,
            new StaticDiscovery([]),
            new InMemoryWAL(NullLogger<IRaft>.Instance),
            new GrpcCommunication(),
            new HybridLogicalClock(),
            NullLogger<IRaft>.Instance);

        GrpcCommunication communication = new();
        Stopwatch elapsed = Stopwatch.StartNew();

        RpcException ex = await Assert.ThrowsAsync<RpcException>(
            () => communication
                .Handshake(manager, new RaftNode($"127.0.0.1:{peer.Port}"), new HandshakeRequest(0, 0, 0, "localhost:9000"))
                .WaitAsync(Bound, TestContext.Current.CancellationToken));

        Assert.Equal(StatusCode.DeadlineExceeded, ex.StatusCode);
        Assert.True(elapsed.Elapsed < Bound);

        Assert.All(SharedChannels.GetChannelHealth(peer.Url), h => Assert.Equal(0, h.Rebuilds));
    }

    /// <summary>
    /// The verdict behind the handshake's rebuild: a channel that is not Ready is rebuilt, and a
    /// channel that the pool does not hold is left alone.
    /// </summary>
    [Fact]
    public void RebuildChannelIfNotReady_RebuildsAChannelThatNeverConnected()
    {
        // Reserved TLD: no connection is ever established, and none is attempted before a call.
        const string url = "https://send-timeout-idle.k.invalid:9920";

        List<GrpcChannel> channels = SharedChannels.GetAllChannels(url, Options);

        Assert.True(SharedChannels.RebuildChannelIfNotReady(url, channels[1], "test"));

        IReadOnlyList<PeerChannelHealth> health = SharedChannels.GetChannelHealth(url);
        Assert.Equal(0, health[0].Rebuilds);
        Assert.Equal(1, health[1].Rebuilds);

        // The stale channel left the pool with the rebuild: a second verdict about it changes nothing.
        Assert.False(SharedChannels.RebuildChannelIfNotReady(url, channels[1], "test"));
        Assert.False(SharedChannels.RebuildChannelIfNotReady("https://send-timeout-unknown.k.invalid:9921", channels[0], "test"));
        Assert.Equal(1, SharedChannels.GetChannelHealth(url)[1].Rebuilds);
    }
}
