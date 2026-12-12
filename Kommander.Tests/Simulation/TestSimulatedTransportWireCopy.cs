using System.Reflection;
using System.Runtime.CompilerServices;
using Kommander.Communication.Grpc;
using Kommander.Data;
using Kommander.Time;

namespace Kommander.Tests.Simulation;

/// <summary>
/// What a receiver gets from <see cref="SimulatedTransport"/> must carry every field the sender set,
/// as the gRPC transport carries it.
///
/// <para><b>Why the copy can lose a field.</b> The transport copies each message before it delivers
/// it: <c>RaftTransportDispatcher</c> rents the batch, its item list and each item from a pool and
/// takes them back when the send returns, and a held message is delivered later. The copy is written
/// field by field, so a field added to a message class later is not copied unless somebody adds a
/// line for it. Two fields were missed that way. The <c>Reseed</c> body of a batch item arrived as
/// null, the leader threw in <c>RaftRpcRouter.ReceiveReseedRequest</c>, and the node that asked for
/// a reseed never got its snapshot (found by the Kahuna simulation). The retention floor and budget
/// of an append arrived as zero, so no follower held its compaction for a lagging replica.</para>
///
/// <para><b>The guard.</b> <see cref="EveryFieldOfABatch_SurvivesTheWireCopy"/> and
/// <see cref="EveryFieldOfAnAppend_SurvivesTheWireCopy"/> set every public settable property of
/// <see cref="BatchRequestsRequestItem"/>, <see cref="AppendLogsRequest"/> and <see cref="RaftLog"/>
/// to a value that is not the default, by reflection, and compare each property of the copy. A new
/// property that the copy does not carry fails them. A property the copy leaves out on purpose is in
/// <see cref="LeftOutOnPurpose"/>, with its reason.</para>
///
/// <para><b>Why the tests call the transport's wire function and not a cluster.</b> The function
/// that <see cref="SimulatedTransport.Serialize(BatchRequestsRequest, string)"/> returns is exactly
/// what the delivery hands to the receiver. A cluster can only send the messages that a real node
/// builds, so it cannot set a field that no node sets yet. The cluster test for the reseed is
/// <see cref="TestSimulatedRetentionAndReseedScenarios"/>.</para>
/// </summary>
public sealed class TestSimulatedTransportWireCopy
{
    private const string Receiver = "receiver:8002";

    /// <summary>
    /// The properties the copy leaves out on purpose. The guard does not compare them. Each entry
    /// must say why a real receiver does not get the field either.
    /// </summary>
    private static readonly Dictionary<PropertyInfo, string> LeftOutOnPurpose = new()
    {
        [Property(typeof(AppendLogsRequest), nameof(AppendLogsRequest.GrpcLogCache))] =
            "[JsonIgnore]: a sender-side cache of the gRPC payload. No transport sends it.",
    };

    /// <summary>
    /// The request bodies a batch item holds that the copy shares by reference. Each holds values
    /// only, and the sender does not change it after the send, so a shared reference gives the
    /// receiver the same thing a new deserialized object would. <c>AppendLogs</c> is not here: the
    /// leader changes its entries in place after the send, so the copy is a deep copy.
    ///
    /// <para>A new body type that is not in this list stops the guard with an error. Add the type
    /// here only when it holds values only. Otherwise deep-copy it in the transport.</para>
    /// </summary>
    private static readonly HashSet<Type> SharedBodies =
    [
        typeof(HandshakeRequest),
        typeof(VoteRequest),
        typeof(RequestVotesRequest),
        typeof(StepDownNoticeRequest),
        typeof(TransferLeadershipRequest),
        typeof(CompleteAppendLogsRequest),
        typeof(TransferLeadershipSuggestionRequest),
        typeof(ReseedRequest),
    ];

    /// <summary>The fields whose loss this class was written for. The guard must compare each one.</summary>
    private static readonly PropertyInfo[] FieldsOnceLost =
    [
        Property(typeof(BatchRequestsRequestItem), nameof(BatchRequestsRequestItem.Reseed)),
        Property(typeof(AppendLogsRequest), nameof(AppendLogsRequest.RetentionFloor)),
        Property(typeof(AppendLogsRequest), nameof(AppendLogsRequest.RetentionBudget)),
    ];

    // ── The guard ─────────────────────────────────────────────────────────

    /// <summary>
    /// A batch with one item for each request type, each with every property set, arrives with
    /// every property. The pool takes the containers back between the send and the delivery, as
    /// the dispatcher does.
    ///
    /// <para>With the copy at send (the default), the sender also changes every field of its append
    /// and of its entries after the send, as the leader's commit path does. The copy must not see
    /// it. With the copy at delivery (<see cref="SimulatedTransport.SetLateSerialization"/>), the
    /// receiver sees the sender's objects as they are at delivery, by design, so the sender does
    /// not change them in that case.</para>
    /// </summary>
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public void EveryFieldOfABatch_SurvivesTheWireCopy(bool copyAtDelivery)
    {
        SimulatedTransport transport = new();
        transport.SetLateSerialization(Receiver, copyAtDelivery);

        Dictionary<Type, object> bodies = [];
        BatchRequestsRequest expected = FullBatch(bodies);
        BatchRequestsRequest sent = FullBatch(bodies);

        Func<BatchRequestsRequest> wire = transport.Serialize(sent, Receiver);

        if (!copyAtDelivery)
        {
            foreach (BatchRequestsRequestItem item in sent.Requests!)
            {
                if (item.AppendLogs is not null)
                    ChangeAfterSend(item.AppendLogs, bodies);
            }
        }

        ReturnToPool(sent);

        BatchRequestsRequest received = wire();

        Assert.NotNull(received.Requests);
        Assert.Equal(expected.Requests!.Count, received.Requests.Count);

        HashSet<PropertyInfo> compared = [];

        for (int index = 0; index < expected.Requests.Count; index++)
            AssertCarried(expected.Requests[index], received.Requests[index], $"Requests[{index}]", compared);

        AssertGuardCovers(compared);

        // Each delivery is a copy of its own, so two receivers never share one object.
        Assert.NotSame(received.Requests[0], wire().Requests![0]);
    }

    /// <summary>
    /// An append sent on its own RPC, with every property set, arrives with every property.
    /// </summary>
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public void EveryFieldOfAnAppend_SurvivesTheWireCopy(bool copyAtDelivery)
    {
        SimulatedTransport transport = new();
        transport.SetLateSerialization(Receiver, copyAtDelivery);

        Dictionary<Type, object> bodies = [];
        AppendLogsRequest expected = new Filler(bodies).Fill(NewAppend());
        AppendLogsRequest sent = new Filler(bodies).Fill(NewAppend());

        Func<AppendLogsRequest> wire = transport.Serialize(sent, Receiver);

        if (!copyAtDelivery)
            ChangeAfterSend(sent, bodies);

        AppendLogsRequest received = wire();

        HashSet<PropertyInfo> compared = [];
        AssertCarried(expected, received, "AppendLogs", compared);

        Assert.Contains(Property(typeof(AppendLogsRequest), nameof(AppendLogsRequest.RetentionFloor)), compared);
        Assert.Contains(Property(typeof(AppendLogsRequest), nameof(AppendLogsRequest.RetentionBudget)), compared);
        Assert.Contains(Property(typeof(RaftLog), nameof(RaftLog.LogData)), compared);
    }

    // ── The two fields that were lost, without reflection ─────────────────

    /// <summary>
    /// A reseed request arrives with its partition, term, time and endpoint, after the pool took the
    /// batch back and gave its objects to the next send.
    ///
    /// <para>The batch is built the way the dispatcher builds it, from the pool. The defect: the
    /// copy left out the <c>Reseed</c> slot, the receiver got a <c>Reseed</c> item with a null body,
    /// and the in-memory receive path threw on <c>request.Partition</c>.</para>
    /// </summary>
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public void AReseedRequest_ArrivesWithItsBody_AfterThePoolReusedTheBatch(bool copyAtDelivery)
    {
        SimulatedTransport transport = new();
        transport.SetLateSerialization(Receiver, copyAtDelivery);

        HLCTimestamp time = new(2, 1_700_000_000_000, 3);
        BatchRequestsRequest sent = PooledBatch(new BatchRequestsRequestItem
        {
            Type = BatchRequestsRequestType.Reseed,
            Reseed = new ReseedRequest(partition: 4, term: 7, time, endpoint: "follower:8003"),
        });

        Func<BatchRequestsRequest> wire = transport.Serialize(sent, Receiver);

        ReturnToPool(sent);

        // The next send rents the objects again and fills them with a different message.
        BatchRequestsRequest next = PooledBatch(new BatchRequestsRequestItem
        {
            Type = BatchRequestsRequestType.Vote,
            Vote = new VoteRequest(4, 8, 9, 8, time, "other:8004"),
        });

        BatchRequestsRequest received = wire();
        ReturnToPool(next);

        BatchRequestsRequestItem item = Assert.Single(received.Requests!);
        Assert.Equal(BatchRequestsRequestType.Reseed, item.Type);
        Assert.NotNull(item.Reseed);
        Assert.Equal(4, item.Reseed.Partition);
        Assert.Equal(7, item.Reseed.Term);
        Assert.Equal(time, item.Reseed.Time);
        Assert.Equal("follower:8003", item.Reseed.Endpoint);
    }

    /// <summary>
    /// An append arrives with the leader's retention floor and budget, on its own RPC and inside a
    /// batch, copied at send and at delivery.
    ///
    /// <para>The defect: the copy left both fields out, so each follower read zero ("no floor from
    /// this leader") and never held its WAL compaction for a lagging replica.</para>
    /// </summary>
    [Theory]
    [InlineData(false, false)]
    [InlineData(false, true)]
    [InlineData(true, false)]
    [InlineData(true, true)]
    public void AnAppend_ArrivesWithTheRetentionFloorAndBudget(bool batched, bool copyAtDelivery)
    {
        SimulatedTransport transport = new();
        transport.SetLateSerialization(Receiver, copyAtDelivery);

        AppendLogsRequest append = new(1, 3, new HLCTimestamp(1, 1_700_000_000_000, 0), "leader:8001", [], prevLogIndex: 41, prevLogTerm: 3)
        {
            RetentionFloor = 17,
            RetentionBudget = 250,
        };

        AppendLogsRequest received;

        if (batched)
        {
            BatchRequestsRequest sent = PooledBatch(new BatchRequestsRequestItem
            {
                Type = BatchRequestsRequestType.AppendLogs,
                AppendLogs = append,
            });

            Func<BatchRequestsRequest> wire = transport.Serialize(sent, Receiver);
            ReturnToPool(sent);

            received = Assert.Single(wire().Requests!).AppendLogs!;
        }
        else
        {
            received = transport.Serialize(append, Receiver)();
        }

        Assert.NotNull(received);
        Assert.Equal(17, received.RetentionFloor);
        Assert.Equal(250, received.RetentionBudget);
        Assert.Equal(41, received.PrevLogIndex);
    }

    // ── Building the messages ─────────────────────────────────────────────

    /// <summary>
    /// One item for each request type, each with every property set. Two calls with the same
    /// <paramref name="bodies"/> build equal batches that share their request bodies, so one can
    /// be sent and the other kept as the expected value.
    /// </summary>
    private static BatchRequestsRequest FullBatch(Dictionary<Type, object> bodies)
    {
        List<BatchRequestsRequestItem> items = [];

        foreach (BatchRequestsRequestType type in Enum.GetValues<BatchRequestsRequestType>())
        {
            BatchRequestsRequestItem item = new Filler(bodies, firstValue: 1 + (int)type * 100).Fill(new BatchRequestsRequestItem());
            item.Type = type;
            items.Add(item);
        }

        return new BatchRequestsRequest { Requests = items };
    }

    private static AppendLogsRequest NewAppend() => new(0, 0, HLCTimestamp.Zero, "");

    /// <summary>
    /// Changes an append and its entries after the send, in place, as a sender can: the leader's
    /// commit path sets <c>log.Type</c> on the objects it already sent. A copy taken at send must not
    /// see any of it.
    /// </summary>
    private static void ChangeAfterSend(AppendLogsRequest append, Dictionary<Type, object> bodies)
    {
        Filler filler = new(bodies, firstValue: 500);

        foreach (RaftLog log in append.Logs!)
        {
            log.LogData![0] ^= 0xFF;
            filler.Fill(log);
        }

        filler.Fill(append);
    }

    /// <summary>A batch built from pooled objects, as <c>RaftTransportDispatcher</c> builds it.</summary>
    private static BatchRequestsRequest PooledBatch(BatchRequestsRequestItem content)
    {
        List<BatchRequestsRequestItem> items = GrpcCommunicationPool.RentListBatchRequestsRequestItem(1);
        BatchRequestsRequest request = GrpcCommunicationPool.RentBatchRequestsRequest();
        BatchRequestsRequestItem item = GrpcCommunicationPool.RentBatchRequestsRequestItem();

        foreach (PropertyInfo property in SettableProperties(typeof(BatchRequestsRequestItem)))
            property.SetValue(item, property.GetValue(content));

        items.Add(item);
        request.Requests = items;
        return request;
    }

    /// <summary>
    /// What the dispatcher does when the send returns: every pooled object goes back to the pool,
    /// which clears it. A held message is delivered after this.
    /// </summary>
    private static void ReturnToPool(BatchRequestsRequest request)
    {
        List<BatchRequestsRequestItem> items = request.Requests!;

        GrpcCommunicationPool.Return(request);

        foreach (BatchRequestsRequestItem item in items)
            GrpcCommunicationPool.Return(item);

        GrpcCommunicationPool.Return(items);
    }

    /// <summary>
    /// Sets every public settable property of a message to a value that is not the default of a new
    /// instance. Values come from a counter, so two fillers with the same first value build equal
    /// messages.
    /// </summary>
    private sealed class Filler(Dictionary<Type, object> bodies, int firstValue = 1)
    {
        private int next = firstValue;

        public T Fill<T>(T target) where T : class
        {
            object fresh = NewInstance(typeof(T));

            foreach (PropertyInfo property in SettableProperties(typeof(T)))
            {
                if (LeftOutOnPurpose.ContainsKey(property))
                    continue;

                object? freshValue = property.GetValue(fresh);
                object value = ValueFor(property, freshValue);

                Assert.False(
                    Equals(value, freshValue),
                    $"The guard picked the default value for {Name(property)}, so it cannot see the field go missing.");

                property.SetValue(target, value);
            }

            return target;
        }

        private object ValueFor(PropertyInfo property, object? freshValue)
        {
            Type type = Nullable.GetUnderlyingType(property.PropertyType) ?? property.PropertyType;
            int n = next++;

            if (type == typeof(int))
                return n;

            if (type == typeof(long))
                return 1_000L * n + 7;

            if (type == typeof(uint))
                return (uint)n;

            if (type == typeof(bool))
                return !(bool)(freshValue ?? false);

            if (type == typeof(string))
                return $"value-{n}";

            if (type == typeof(HLCTimestamp))
                return new HLCTimestamp(n, 1_700_000_000_000 + n, (uint)n);

            if (type == typeof(byte[]))
                return new[] { (byte)n, (byte)(n >> 8), (byte)0x5A };

            if (type.IsEnum)
                return Enum.GetValues(type).Cast<object>().Last(value => !Equals(value, freshValue));

            if (type == typeof(List<RaftLog>))
                return new List<RaftLog> { Fill(new RaftLog()), Fill(new RaftLog()) };

            if (type == typeof(AppendLogsRequest))
                return Fill(NewAppend());

            if (SharedBodies.Contains(type))
            {
                if (!bodies.TryGetValue(type, out object? body))
                {
                    body = RuntimeHelpers.GetUninitializedObject(type);
                    bodies[type] = body;
                }

                return body;
            }

            throw new InvalidOperationException(
                $"The wire-copy guard cannot build a value for {Name(property)} of type {type.Name}. " +
                $"Decide how SimulatedTransport copies it, then teach the guard: a body that holds values only " +
                $"goes in SharedBodies, anything else needs a deep copy in the transport and a case here.");
        }
    }

    // ── Comparing ─────────────────────────────────────────────────────────

    /// <summary>
    /// Compares every public settable property of <paramref name="expected"/> with the copy, and
    /// records each property it compared in <paramref name="compared"/>.
    /// </summary>
    private static void AssertCarried(object expected, object received, string path, HashSet<PropertyInfo> compared)
    {
        Assert.Equal(expected.GetType(), received.GetType());

        foreach (PropertyInfo property in SettableProperties(expected.GetType()))
        {
            if (LeftOutOnPurpose.ContainsKey(property))
                continue;

            compared.Add(property);

            string where = $"{path}.{property.Name}";
            object? want = property.GetValue(expected);
            object? got = property.GetValue(received);

            Assert.True(want is not null, $"The guard left {where} unset.");
            Assert.True(got is not null, $"The wire copy dropped {where}: the receiver got null.");

            switch (want)
            {
                case AppendLogsRequest or RaftLog:
                    AssertCarried(want, got!, where, compared);
                    break;

                case List<RaftLog> logs:
                    List<RaftLog> gotLogs = (List<RaftLog>)got!;
                    Assert.Equal(logs.Count, gotLogs.Count);
                    for (int index = 0; index < logs.Count; index++)
                        AssertCarried(logs[index], gotLogs[index], $"{where}[{index}]", compared);
                    break;

                case byte[] bytes:
                    Assert.Equal(bytes, (byte[])got!);
                    break;

                default:
                    if (SharedBodies.Contains(want.GetType()))
                        Assert.True(ReferenceEquals(want, got), $"The wire copy did not carry the body of {where}.");
                    else
                        Assert.True(Equals(want, got), $"The wire copy changed {where}: sent {want}, received {got}.");
                    break;
            }
        }
    }

    /// <summary>
    /// The guard passes without doing its work if it compares nothing. Each field that was once
    /// lost must be among the compared ones.
    /// </summary>
    private static void AssertGuardCovers(HashSet<PropertyInfo> compared)
    {
        foreach (PropertyInfo property in FieldsOnceLost)
            Assert.True(compared.Contains(property), $"The guard did not compare {Name(property)}.");

        foreach (Type type in new[] { typeof(BatchRequestsRequestItem), typeof(AppendLogsRequest), typeof(RaftLog) })
        {
            foreach (PropertyInfo property in SettableProperties(type))
            {
                if (!LeftOutOnPurpose.ContainsKey(property))
                    Assert.True(compared.Contains(property), $"The guard did not compare {Name(property)}.");
            }
        }
    }

    // ── Reflection helpers ────────────────────────────────────────────────

    private static IEnumerable<PropertyInfo> SettableProperties(Type type) =>
        type.GetProperties(BindingFlags.Public | BindingFlags.Instance)
            .Where(property => property.SetMethod is { IsPublic: true } && property.GetIndexParameters().Length == 0);

    private static PropertyInfo Property(Type type, string name) =>
        type.GetProperty(name, BindingFlags.Public | BindingFlags.Instance)
        ?? throw new InvalidOperationException($"{type.Name}.{name} does not exist. Update the wire-copy guard.");

    private static object NewInstance(Type type) =>
        type == typeof(AppendLogsRequest) ? NewAppend() : Activator.CreateInstance(type)!;

    private static string Name(PropertyInfo property) => $"{property.DeclaringType!.Name}.{property.Name}";
}
