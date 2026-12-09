using Kommander.Time;

namespace Kommander.Simulation.Time;

/// <summary>
/// The <see cref="IMonotonicTickSource"/> that a simulation installs into
/// <see cref="RaftConfiguration.TickSource"/> on every node of a run.
///
/// <para><b>What it does.</b> It reports a tick value derived from a logical millisecond
/// counter that only the harness advances. No consensus gate can therefore observe time
/// passing between two simulation events. An election timeout expires when the scenario says
/// it expires, and at no other moment.</para>
///
/// <para><b>Why the clock does not start at zero.</b> <c>RaftMonotonic.Elapsed</c> treats an
/// anchor of 0 as "never set" and answers <see cref="TimeSpan.MaxValue"/>. A tick source that
/// began at 0 would make the first heartbeat stamp on every node read as unset, which inverts
/// several freshness gates. The clock therefore starts at <see cref="BaseLogicalMilliseconds"/>,
/// one simulated hour, so no legitimate stamp is ever 0.</para>
///
/// <para><b>Frequency.</b> Equal to the process <c>Stopwatch.Frequency</c>. Timeout arithmetic
/// in the library converts ticks to a <see cref="TimeSpan"/> with that constant, so keeping it
/// identical means a simulated 2000 ms is the same duration the production code computes.</para>
///
/// <para><b>Waits.</b> <see cref="DelayAsync"/> completes when the harness moves time to or past
/// the wait's deadline, and at no other moment. The library measures its proposal-path waits with
/// it: the quorum wait, the deferred-reply bound, the retry while a proposal is already in flight,
/// and the snapshot step timeout. So with the clock frozen, a proposal at a leader without a quorum
/// stays pending, and it answers <c>ProposalTimeout</c> once the harness has advanced
/// <c>RaftConfiguration.ProposalTimeout</c> of simulated time. A harness that awaits a client call
/// must therefore keep stepping time while the call is in flight, or the call never ends.
/// <see cref="PendingDelayCount"/> and <see cref="NextDelayDueMilliseconds"/> tell a driver what
/// is waiting for time.</para>
///
/// <para><b>Thread safety.</b> Reads happen on executor and WAL threads while the harness
/// advances time from the simulation thread, so both sides go through interlocked access. The
/// counter never decreases: <see cref="AdvanceTo"/> ignores a value at or below the current one.
/// A wait that falls due completes after the counter moves, on the thread pool: its continuation
/// never runs inline on the thread that advanced time.</para>
/// </summary>
public sealed class VirtualTickSource : IMonotonicTickSource
{
    /// <summary>
    /// Logical time at which every run starts. One simulated hour, so that a tick stamp taken
    /// at the very first step is far from the "unset anchor" sentinel of 0.
    /// </summary>
    public const long BaseLogicalMilliseconds = 3_600_000;

    private long _logicalMilliseconds = BaseLogicalMilliseconds;
    private long _readCount;
    private long _completedDelays;

    /// <summary>Waits not yet due, in the order they were started. Guarded by itself.</summary>
    private readonly List<PendingDelay> _delays = [];

    /// <summary>One wait started by <see cref="DelayAsync"/>.</summary>
    private sealed class PendingDelay(long dueMilliseconds)
    {
        public long DueMilliseconds { get; } = dueMilliseconds;

        public TaskCompletionSource Source { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);

        public CancellationTokenRegistration Registration { get; set; }
    }

    /// <inheritdoc />
    public long Frequency { get; } = global::System.Diagnostics.Stopwatch.Frequency;

    /// <summary>Current logical time in milliseconds since the run's epoch.</summary>
    public long LogicalMilliseconds => Interlocked.Read(ref _logicalMilliseconds);

    /// <summary>
    /// Number of tick reads served so far. A smoke test asserts this is non-zero, which proves
    /// the consensus path really consulted this source rather than the process clock.
    /// </summary>
    public long ReadCount => Interlocked.Read(ref _readCount);

    /// <inheritdoc />
    public long GetTimestamp()
    {
        Interlocked.Increment(ref _readCount);
        return ToTicks(Interlocked.Read(ref _logicalMilliseconds));
    }

    /// <summary>Waits started by <see cref="DelayAsync"/> that are not yet due or cancelled.</summary>
    public int PendingDelayCount
    {
        get
        {
            lock (_delays)
                return _delays.Count;
        }
    }

    /// <summary>Waits that completed because time reached their deadline.</summary>
    public long CompletedDelayCount => Interlocked.Read(ref _completedDelays);

    /// <summary>
    /// The logical time at which the earliest pending wait falls due, or null when no wait with a
    /// deadline is pending. A driver with nothing else to do can advance to it.
    /// </summary>
    public long? NextDelayDueMilliseconds
    {
        get
        {
            lock (_delays)
            {
                long? next = null;

                foreach (PendingDelay pending in _delays)
                {
                    if (pending.DueMilliseconds != long.MaxValue && (next is null || pending.DueMilliseconds < next))
                        next = pending.DueMilliseconds;
                }

                return next;
            }
        }
    }

    /// <summary>
    /// Returns a task that completes when the harness moves logical time to or past now plus
    /// <paramref name="delay"/>, or that is cancelled when <paramref name="cancellationToken"/>
    /// fires first. A delay below one millisecond counts as one millisecond, so a wait never
    /// completes without time moving. <see cref="Timeout.InfiniteTimeSpan"/> waits until cancelled.
    /// A zero or negative delay completes at once.
    /// </summary>
    public Task DelayAsync(TimeSpan delay, CancellationToken cancellationToken = default)
    {
        if (cancellationToken.IsCancellationRequested)
            return Task.FromCanceled(cancellationToken);

        if (delay != Timeout.InfiniteTimeSpan && delay <= TimeSpan.Zero)
            return Task.CompletedTask;

        PendingDelay pending;

        // The deadline is read under the lock that the advance takes to collect due waits. An
        // advance that lands first is seen in the deadline, and one that lands after sees this
        // wait in the list, so no wait misses the advance that makes it due.
        lock (_delays)
        {
            long due = delay == Timeout.InfiniteTimeSpan
                ? long.MaxValue
                : Interlocked.Read(ref _logicalMilliseconds) + Math.Max(1, (long)Math.Ceiling(delay.TotalMilliseconds));

            pending = new PendingDelay(due);
            _delays.Add(pending);
        }

        if (cancellationToken.CanBeCanceled)
        {
            pending.Registration = cancellationToken.Register(static state =>
            {
                (VirtualTickSource source, PendingDelay wait, CancellationToken token) =
                    ((VirtualTickSource, PendingDelay, CancellationToken))state!;

                lock (source._delays)
                    source._delays.Remove(wait);

                wait.Source.TrySetCanceled(token);
            }, (this, pending, cancellationToken));
        }

        return pending.Source.Task;
    }

    /// <summary>
    /// Moves logical time forward to <paramref name="logicalMilliseconds"/>, then completes every
    /// wait that is now due, earliest deadline first.
    /// A value at or below the current time is ignored, which keeps the source monotonic even
    /// when a scenario replays an event out of order.
    /// </summary>
    public void AdvanceTo(long logicalMilliseconds)
    {
        while (true)
        {
            long current = Interlocked.Read(ref _logicalMilliseconds);
            if (logicalMilliseconds <= current)
                return;

            if (Interlocked.CompareExchange(ref _logicalMilliseconds, logicalMilliseconds, current) == current)
                break;
        }

        CompleteDueDelays();
    }

    /// <summary>
    /// Moves logical time forward by <paramref name="deltaMilliseconds"/>, then completes every
    /// wait that is now due, earliest deadline first.
    /// </summary>
    public void AdvanceBy(long deltaMilliseconds)
    {
        if (deltaMilliseconds <= 0)
            return;

        Interlocked.Add(ref _logicalMilliseconds, deltaMilliseconds);
        CompleteDueDelays();
    }

    /// <summary>
    /// Completes the waits whose deadline the clock has reached. They complete in deadline order,
    /// and in start order for one deadline, so their continuations are queued in an order that the
    /// run decides and not the list.
    /// </summary>
    private void CompleteDueDelays()
    {
        List<PendingDelay>? due = null;

        lock (_delays)
        {
            long now = Interlocked.Read(ref _logicalMilliseconds);

            for (int index = 0; index < _delays.Count; index++)
            {
                if (_delays[index].DueMilliseconds <= now)
                    (due ??= []).Add(_delays[index]);
            }

            if (due is null)
                return;

            _delays.RemoveAll(pending => pending.DueMilliseconds <= now);
        }

        foreach (PendingDelay pending in due.OrderBy(pending => pending.DueMilliseconds))
        {
            pending.Registration.Dispose();

            if (pending.Source.TrySetResult())
                Interlocked.Increment(ref _completedDelays);
        }
    }

    /// <summary>Converts a logical millisecond value into this source's tick units.</summary>
    public long ToTicks(long logicalMilliseconds) =>
        (long)(logicalMilliseconds * (Frequency / 1000.0));
}
