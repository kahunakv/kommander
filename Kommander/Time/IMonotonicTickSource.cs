namespace Kommander.Time;

/// <summary>
/// The single source of monotonic ticks for the consensus path.
///
/// <para><b>Why this exists.</b> Every elapsed-time gate in Kommander — election timeout,
/// heartbeat cadence, voting window, quiesce-after, backfill damping, leadership barrier,
/// log throttles — measures a duration in <see cref="global::System.Diagnostics.Stopwatch"/>
/// ticks. A direct read of the process clock inside those gates makes a run depend on real
/// time. Deterministic Simulation Testing (DST) cannot replay such a run, because the same
/// seed produces different elapsed values on every execution.</para>
///
/// <para><b>The rule.</b> Consensus-path code must not call
/// <c>Stopwatch.GetTimestamp()</c> directly. It must read ticks from an
/// <see cref="IMonotonicTickSource"/>. Production wires
/// <see cref="SystemMonotonicTickSource"/>, which is the process clock. A simulation wires a
/// tick source that the harness advances explicitly. The repository check in
/// <c>scripts/check-determinism-boundary.sh</c> enforces the rule on every build.</para>
///
/// <para><b>What this is not.</b> Ticks are local. They are never comparable across nodes and
/// must never order events or identify log entries. <see cref="HybridLogicalClock"/> remains
/// the authority for both.</para>
/// </summary>
public interface IMonotonicTickSource
{
    /// <summary>
    /// Returns a monotonically non-decreasing local tick count.
    /// Two calls in program order never return a lower value on the second call.
    /// </summary>
    long GetTimestamp();

    /// <summary>
    /// Number of ticks in one second. Converts a tick difference into a duration.
    /// A simulation keeps the production value so that timeout arithmetic is identical.
    /// </summary>
    long Frequency { get; }

    /// <summary>
    /// Returns the time between two tick readings taken from this source.
    /// </summary>
    TimeSpan GetElapsedTime(long startTicks, long endTicks) =>
        new((long)((endTicks - startTicks) * (TimeSpan.TicksPerSecond / (double)Frequency)));

    /// <summary>
    /// Returns a task that completes when <paramref name="delay"/> has passed on this source, or
    /// that is cancelled when <paramref name="cancellationToken"/> fires first.
    ///
    /// <para><b>Why the source owns the wait.</b> A wait on the proposal path or on a leader
    /// change (the quorum wait, the deferred-reply bound, the retry while a proposal is already in
    /// flight) decides what a client is told. If that wait measures real time while every other
    /// gate reads this source, a simulation that freezes this source still sees the wait expire,
    /// and the outcome of a run then depends on the speed of the machine. So those waits ask this
    /// source.</para>
    ///
    /// <para><b>The default is real time.</b> It is <see cref="Task.Delay(TimeSpan, CancellationToken)"/>,
    /// which is correct for every source that follows the process clock, such as
    /// <see cref="SystemMonotonicTickSource"/>. A source that a harness advances by hand must
    /// override it, and complete the task when the harness moves time past the deadline.
    /// Otherwise the waits measure real time while the gates measure simulated time.</para>
    ///
    /// <para><see cref="Timeout.InfiniteTimeSpan"/> waits until cancelled. A zero or negative
    /// delay completes at once.</para>
    /// </summary>
    Task DelayAsync(TimeSpan delay, CancellationToken cancellationToken = default) =>
        delay == Timeout.InfiniteTimeSpan || delay > TimeSpan.Zero
            ? Task.Delay(delay, cancellationToken)
            : cancellationToken.IsCancellationRequested
                ? Task.FromCanceled(cancellationToken)
                : Task.CompletedTask;
}
