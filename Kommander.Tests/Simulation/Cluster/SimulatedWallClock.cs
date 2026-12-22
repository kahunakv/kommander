namespace Kommander.Tests.Simulation.Cluster;

/// <summary>
/// The wall clock of one simulated node: the time that its hybrid logical clock (HLC) reads as the
/// physical time, plus an offset that a scenario sets.
///
/// <para><b>Why each node needs its own.</b> With one clock for the whole cluster, no run can reach the
/// fault where one machine has the wrong time. Every message then carries a time that its receiver
/// already agrees with, so no rule about a peer's clock is ever tested.</para>
///
/// <para><b>It belongs to the machine, not to the process.</b> The node keeps this object when it
/// restarts, so a node that restarts while its clock is wrong comes back with the wrong clock.</para>
///
/// <para>The tick source is not touched. A wall clock can step; the monotonic clock of the same machine
/// does not, and the election timeouts read the monotonic one.</para>
/// </summary>
public sealed class SimulatedWallClock
{
    /// <summary>
    /// Unix-millisecond epoch the simulated wall clock counts from. 2026-01-01, chosen only because it is
    /// far from zero: a hybrid logical clock rejects a non-positive physical component, and a value near
    /// zero would leave no room for the counter arithmetic or for a backward jump.
    /// </summary>
    private const long EpochMilliseconds = 1_767_225_600_000;

    private readonly VirtualTickSource clock;
    private readonly bool simulated;
    private long offsetMilliseconds;
    private volatile bool everWrong;

    /// <param name="clock">The cluster's simulated time.</param>
    /// <param name="simulated">True to count from simulated time; false to count from the clock of the
    /// machine that runs the test.</param>
    public SimulatedWallClock(VirtualTickSource clock, bool simulated)
    {
        this.clock = clock;
        this.simulated = simulated;
    }

    /// <summary>How far this node's wall clock is from the right time. Positive is ahead.</summary>
    public long OffsetMilliseconds => Interlocked.Read(ref offsetMilliseconds);

    /// <summary>
    /// True once the offset was set to anything but zero, also after it was corrected. The HLC of a node
    /// keeps the highest value its wall clock ever had, so a node whose clock was wrong is not evidence
    /// about what its peers can do to a clock.
    /// </summary>
    public bool EverWrong => everWrong;

    /// <summary>The time this node's HLC reads as the physical time, in Unix milliseconds.</summary>
    public long NowMilliseconds =>
        (simulated ? EpochMilliseconds + clock.LogicalMilliseconds : DateTimeOffset.UtcNow.ToUnixTimeMilliseconds())
        + OffsetMilliseconds;

    /// <summary>
    /// Steps the clock to <paramref name="offset"/> from the right time: positive is a forward jump,
    /// negative a backward jump, zero the correction.
    /// </summary>
    public void JumpTo(TimeSpan offset)
    {
        long value = (long)offset.TotalMilliseconds;

        if (value != 0)
            everWrong = true;

        Interlocked.Exchange(ref offsetMilliseconds, value);
    }
}
