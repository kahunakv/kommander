namespace Kommander.Simulation.WAL;

/// <summary>
/// How <see cref="SimulatedWAL.WriteLatencyMilliseconds"/> acts on a write that asks for its own
/// fsync.
///
/// <para><b>Why two modes.</b> They model two different disks. <see cref="Logical"/> is a disk that
/// acknowledges an fsync at once and then can lose the write for the length of the latency: a lying
/// disk. <see cref="Blocking"/> is a slow disk that keeps the fsync contract: the write takes the
/// latency, and it is durable when it returns. A crash test for the first asks what a node does
/// when its disk lies. A test for the second asks what a node does when its disk is slow, which is
/// the common production fault.</para>
/// </summary>
public enum SimulatedWriteLatencyMode
{
    /// <summary>
    /// The default. A sync write returns at once and becomes durable
    /// <see cref="SimulatedWAL.WriteLatencyMilliseconds"/> of simulated time later. A crash inside
    /// that window loses the write, although the store reported it as synced. Safe under a
    /// scheduling driver, because no write waits.
    /// </summary>
    Logical,

    /// <summary>
    /// A sync write waits <see cref="SimulatedWAL.WriteLatencyMilliseconds"/> of simulated time,
    /// then applies, and is durable when it returns. Writes go through one disk queue in arrival
    /// order. A crash fails each write that still waits. Needs a tick source, and threaded
    /// scheduling: under a scheduling driver the write runs on the only thread that can move the
    /// clock, and it waits forever.
    /// </summary>
    Blocking,
}
