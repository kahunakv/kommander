namespace Kommander.Scheduling;

/// <summary>
/// Advances one node's scheduling work when the node owns no scheduling threads: the partition
/// executors, the write-ahead-log write scheduler, and the outbound transport dispatcher. Get it
/// from <see cref="RaftManager.SchedulingDriver"/>.
///
/// <para><b>When it does something.</b> Only when
/// <see cref="RaftConfiguration.EnableInternalSchedulingThreads"/> is false. Then the node advances
/// only when a driver calls these methods, and a node that nobody drives never runs. With the
/// threads on, the threads already do this work, so every call answers 0 and does nothing. In the
/// thread-free build, also set <c>RaftConfiguration.EnableHostPumpedScheduling</c> to false, or
/// the node pumps itself as well.</para>
///
/// <para><b>The rule for a driver of more than one node.</b> Start the executor drain with
/// <see cref="PumpExecutorsAsync"/> and do not await it. While the drain runs, keep calling
/// <see cref="PumpWriteAheadLog"/> and <see cref="FlushTransportAsync"/> on every node, and keep
/// delivering the wire between the nodes. An executor operation can wait for a reply from another
/// node. A driver that awaits the drain stays inside the one node that it must leave to serve the
/// other node, and the run stops. Also flush the transport of a node whose drain is in flight: the
/// request that the drain waits for can still be in that node's own outbound queue.</para>
///
/// <para><b>A settled node.</b> A round is: start the drains, write the write-ahead log, flush the
/// transport. The order is the order in which work flows. A tick posted to an executor makes
/// write-ahead-log writes and outbound messages. The writes post their completions back into the
/// executor queues. The transport sends the replies. Loop until a round moves nothing and no
/// drain is in flight.</para>
///
/// <para>The calls are not thread-safe with respect to each other on one node. Use one driver
/// thread, or one logical driver, for each node.</para>
/// </summary>
public interface IRaftSchedulingDriver
{
    /// <summary>
    /// True when the node owns no scheduling threads, so the calls of this interface do the work.
    /// False when <see cref="RaftConfiguration.EnableInternalSchedulingThreads"/> is true, and
    /// then every call answers 0.
    /// </summary>
    bool IsDriven { get; }

    /// <summary>
    /// Runs the partition executors that have queued work until no executor has work, and answers
    /// how many drains ran.
    ///
    /// <para>Start it and do not await it when the node waits for other nodes. See the rule on
    /// <see cref="IRaftSchedulingDriver"/>.</para>
    /// </summary>
    ValueTask<int> PumpExecutorsAsync();

    /// <summary>
    /// Writes the pending write-ahead-log batches on the calling thread and answers how many ran.
    /// Safe to call while an executor drain is in flight.
    /// </summary>
    int PumpWriteAheadLog();

    /// <summary>
    /// Sends the queued outbound messages of this node and answers how many left. Safe to call
    /// while an executor drain is in flight, and a driver must call it then.
    /// </summary>
    Task<int> FlushTransportAsync();
}
