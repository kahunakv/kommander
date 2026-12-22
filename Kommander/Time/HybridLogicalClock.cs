using System.Runtime.CompilerServices;

namespace Kommander.Time;

/// <summary>
/// A Hybrid Logical Clock (HLC) is an algorithm used in distributed systems to track the order of events.
/// It combines elements of both physical clocks and logical clocks to achieve a more accurate and consistent
/// ordering of events across different nodes in a distributed system.
///
/// - Physical Clocks: HLC uses the physical time from the system clocks of the machines in the network.However,
/// relying solely on physical clocks can lead to issues due to clock drift and synchronization problems.
///
/// - Logical Clocks: To address the limitations of physical clocks, HLC also incorporates a logical component.
/// Logical clocks are a method of ordering events based on the causality relationship rather than actual time.
/// They increment with each event, ensuring a unique and consistent order.
///
/// - Hybrid Approach: HLC merges these two approaches. It uses physical time when possible to keep the logical
/// clock close to real time.However, when the physical clock is behind the logical clock (due to clock drift
/// or other reasons), the logical component of the HLC advances to maintain the order.
///
/// - Event Ordering: In a distributed system, when a message is sent from one node to another, the HLC timestamp
/// of the sender is sent along with the message.The receiving node then adjusts its HLC based on the received timestamp,
/// ensuring a consistent and ordered view of events across the system.
///
/// - Advantages: HLC provides a more accurate representation of time in distributed systems compared to purely
/// logical clocks. It ensures causality and can approximate real-time more closely, making it useful for systems
/// where time ordering is crucial.
/// </summary>
/// <see cref="https://cse.buffalo.edu/~demirbas/publications/hlc.pdf"/>
/// <see cref="https://raw.githubusercontent.com/camusdb/camusdb/refs/heads/main/CamusDB.Core/Util/Time/HybridLogicalClock.cs"/>
/// <summary>

public sealed class HybridLogicalClock : IDisposable
{
    // ── Packed state ──────────────────────────────────────────────────────────
    //
    // (L, C) is packed into ONE long — L in the high 42 bits, C in the low 22 — so every clock
    // event is a single lock-free CAS on a long with ZERO allocation. The previous representation
    // (an immutable ClockState reference swapped by CAS) allocated a gen-0 object per event
    // (including per CAS retry), and this clock is shared by every partition: one event fires per
    // AppendLogs sent, per ack received, per propose, per heartbeat — making it the largest
    // steady-state allocation source in replication.
    //
    // Width reasoning:
    //  * L is unix-epoch milliseconds: 2^42 ms ≈ year 2109. MaxL guards the unreachable overflow
    //    (a wildly wrong system clock) with the same RaftException the corruption check uses.
    //  * C resets to 0 whenever L advances, so 22 bits allows ~4.19M events within one physical
    //    millisecond before overflow — orders of magnitude beyond reachable throughput. A remote
    //    message CAN carry an arbitrary large C (it is a uint on the wire), so counter overflow is
    //    handled, not assumed away: the clock rolls to (L+1, 0), which is strictly greater than
    //    both the local state and the message in HLC order — causality holds, and L running ahead
    //    of physical time is what HLC's logical component exists to tolerate.
    //  * The packed long is used ONLY for CAS identity, never compared/ordered, so the sign bit
    //    carries no meaning and unpacking uses the unsigned shift.
    //
    // Reads use Volatile.Read: unlike the old reference field, a plain long read may tear on
    // 32-bit platforms, and the acquire fence preserves the old reference-swap visibility.

    private const int CounterBits = 22;

    private const long CounterMask = (1L << CounterBits) - 1;

    /// <summary>Exclusive upper bound on the physical/logical component (fits year ~2109).</summary>
    private const long MaxL = 1L << (64 - CounterBits);

    private long _state;

    /// <summary>
    /// Supplies the physical component in Unix milliseconds. Defaults to the wall clock.
    ///
    /// <para>Injectable for one reason: a deterministic simulation must be able to make the whole
    /// node a function of simulated time. The hybrid logical clock is the last thing in a node
    /// that reads real time on its own, and its value reaches log entries and freshness gates, so
    /// leaving it on the wall clock would keep a run irreproducible however carefully everything
    /// else was driven.</para>
    ///
    /// <para>Production must leave it null. The physical component is what keeps a hybrid logical
    /// clock close to real time, which is the whole reason it is hybrid.</para>
    /// </summary>
    private readonly Func<long>? _physicalTimeMilliseconds;

    public HybridLogicalClock(Func<long>? physicalTimeMilliseconds = null)
    {
        _physicalTimeMilliseconds = physicalTimeMilliseconds;
        _state = Pack(GetPhysicalTime(), 0);
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private static long Pack(long l, long c)
    {
        if (l is <= 0 or >= MaxL)
            throw new RaftException("Corrupted HLC clock");

        return (l << CounterBits) | c;
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private static long UnpackL(long state) => state >>> CounterBits;

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private static uint UnpackC(long state) => (uint)(state & CounterMask);

    /// <summary>
    /// Applies the counter-overflow rollover: an increment that no longer fits the packed counter
    /// field advances L by one and resets C. (L+1, 0) is strictly greater than (L, anything) in
    /// HLC order, so causality is preserved; L transiently running ahead of physical time is
    /// normal HLC behavior and self-corrects once the wall clock catches up.
    /// </summary>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private static void Normalize(ref long l, ref long c)
    {
        if (c > CounterMask)
        {
            l += 1;
            c = 0;
        }
    }

    /// <summary>
    /// Handles a send or local event by updating the clock state atomically.
    /// </summary>
    public HLCTimestamp SendOrLocalEvent(int nodeId)
    {
        while (true)
        {
            long current = Volatile.Read(ref _state);
            long currentL = UnpackL(current);
            long physicalTime = GetPhysicalTime();
            long newL = Math.Max(currentL, physicalTime);
            long newC = (newL == currentL) ? (long)UnpackC(current) + 1 : 0;
            Normalize(ref newL, ref newC);

            if (Interlocked.CompareExchange(ref _state, Pack(newL, newC), current) == current)
                return new(nodeId, newL, (uint)newC);

            // Otherwise, another thread has updated the state; try again.
        }
    }

    /// <summary>
    /// Mints and installs a new timestamp, exactly like <see cref="SendOrLocalEvent"/>.
    /// Historically this method attempted ONE CAS and, on failure, returned a computed-but-not-installed
    /// timestamp. That is unsound: a stamp the clock never recorded can be minted AGAIN by the next
    /// event (the loser computes (L, C+1) from the updated state, then another thread CASes the same
    /// (L, C+1) in), producing duplicate timestamps under contention. Consumers that order same-key
    /// mutations by timestamp (e.g. Kahuna's lock cache-coherence guard, which compares with &gt;=)
    /// then drop the later mutation — a released lock resurfacing as held. Every returned stamp must
    /// therefore be installed, which requires retrying the CAS until it lands.
    /// </summary>
    public HLCTimestamp TrySendOrLocalEvent(int nodeId)
    {
        return SendOrLocalEvent(nodeId);
    }

    /// <summary>
    /// Handles a receive event given a message timestamp.
    /// </summary>
    public HLCTimestamp ReceiveEvent(int nodeId, HLClockMessage m)
    {
        if (m.L == 0)
            throw new RaftException("Invalid HLC timestamp argument");

        return ReceiveEventInternal(nodeId, m.L, m.C);
    }

    /// <summary>
    /// Handles a receive event given a timestamp.
    /// </summary>
    public HLCTimestamp ReceiveEvent(int nodeId, HLCTimestamp m)
    {
        if (m.L == 0)
            throw new RaftException("Invalid HLC timestamp argument");

        return ReceiveEventInternal(nodeId, m.L, m.C);
    }

    /// <summary>
    /// The physical component this clock reads now, in Unix milliseconds. It is the wall clock of the
    /// node (or the injected source of a simulation), not the logical value: compare it with
    /// <see cref="CurrentL"/> to see how far this clock runs ahead of real time.
    /// </summary>
    public long PhysicalTimeMs => GetPhysicalTime();

    /// <summary>
    /// The current L of this clock, in Unix milliseconds, without an event. Reading it does not
    /// advance the clock, so the value must not be used as a timestamp.
    /// </summary>
    public long CurrentL => UnpackL(Volatile.Read(ref _state));

    /// <summary>
    /// How far L is ahead of this node's own wall clock, in milliseconds. Never negative: L below the
    /// wall clock only means that no event ran since the last tick of the wall clock.
    ///
    /// <para>A clock merge can only move L forward, and nothing moves it back, so a lead that a peer
    /// with a fast clock put here stays until the wall clock of this node catches up. While the lead
    /// lasts, L does not follow real time, and an application that measures time with timestamps of
    /// this clock (a TTL, a lease) measures nothing.</para>
    /// </summary>
    public long LeadMs => Math.Max(0, CurrentL - GetPhysicalTime());

    /// <summary>
    /// True when a merge of <paramref name="m"/> would move this clock to a value more than
    /// <paramref name="maxLead"/> ahead of this node's own wall clock. It changes nothing.
    ///
    /// <para><b>The comparison is with the wall clock.</b> The local L can already lead real time (a
    /// restore can merge a bound that is some seconds ahead), and a peer that is right must not be
    /// refused because of that. A message whose L is at or below the local L never exceeds: its merge
    /// cannot move L, whatever the wall clock says. That branch is also the common one (an
    /// acknowledgement carries back the timestamp that the leader itself minted), and it does not read
    /// the wall clock.</para>
    ///
    /// <para>A <paramref name="maxLead"/> of zero or less means that no limit applies. The answer is a
    /// snapshot: the caller decides on it before it changes any state, and a merge that follows a
    /// <see langword="false"/> answer is within the limit, because L and the wall clock only move
    /// forward. The exception is a wall clock that steps back between the two calls.</para>
    /// </summary>
    /// <param name="m">The timestamp of the peer.</param>
    /// <param name="maxLead">The largest permitted lead over the wall clock.</param>
    /// <param name="leadMs">The lead of the message over the wall clock when the answer is
    /// <see langword="true"/>; otherwise 0.</param>
    public bool ExceedsMaxLead(HLCTimestamp m, TimeSpan maxLead, out long leadMs)
    {
        leadMs = 0;

        if (maxLead <= TimeSpan.Zero || m.L <= CurrentL)
            return false;

        long lead = m.L - GetPhysicalTime();

        if (lead <= (long)maxLead.TotalMilliseconds)
            return false;

        leadMs = lead;
        return true;
    }

    /// <summary>
    /// Handles a receive event with a limit on how far the peer can move this clock. Returns
    /// <see langword="false"/> and changes nothing when <paramref name="m"/> exceeds
    /// <paramref name="maxLead"/> (see <see cref="ExceedsMaxLead"/>); otherwise it is
    /// <see cref="ReceiveEvent(int, HLCTimestamp)"/>.
    ///
    /// <para><b>A caller that gets <see langword="false"/> must refuse the whole message.</b> A caller
    /// that stores the data of the message and only skips the merge breaks the happens-before relation
    /// of the clock: this node can then mint a timestamp that is lower than data it already stored.</para>
    ///
    /// <para>For a host application that merges timestamps of its own peer messages into the clock of
    /// the node. The library itself does the check before it changes state, at each message handler. Pass
    /// zero as <paramref name="maxLead"/> while <see cref="Kommander.Data.RaftClockStatus.LimitSuspended"/>
    /// is true: the clock of the cluster is past the limit then, and healthy peers would be refused.</para>
    /// </summary>
    public bool TryReceiveEvent(int nodeId, HLCTimestamp m, TimeSpan maxLead, out HLCTimestamp timestamp)
    {
        if (m.L == 0)
            throw new RaftException("Invalid HLC timestamp argument");

        if (ExceedsMaxLead(m, maxLead, out _))
        {
            timestamp = HLCTimestamp.Zero;
            return false;
        }

        timestamp = ReceiveEventInternal(nodeId, m.L, m.C);
        return true;
    }

    private HLCTimestamp ReceiveEventInternal(int nodeId, long messageL, uint messageC)
    {
        while (true)
        {
            long current = Volatile.Read(ref _state);
            long currentL = UnpackL(current);
            uint currentC = UnpackC(current);
            long physicalTime = GetPhysicalTime();
            long newL = Math.Max(currentL, Math.Max(messageL, physicalTime));
            long newC;

            if (newL == currentL && newL == messageL)
                newC = (long)Math.Max(currentC, messageC) + 1;
            else if (newL == currentL)
                newC = (long)currentC + 1;
            else if (newL == messageL)
                newC = (long)messageC + 1;
            else
                newC = 0;

            Normalize(ref newL, ref newC);

            if (Interlocked.CompareExchange(ref _state, Pack(newL, newC), current) == current)
                return new(nodeId, newL, (uint)newC);
        }
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private long GetPhysicalTime()
    {
        return _physicalTimeMilliseconds is null
            ? DateTimeOffset.UtcNow.ToUnixTimeMilliseconds()
            : _physicalTimeMilliseconds();
    }

    public void Dispose()
    {
        // No disposable resources need to be released here.
    }
}
