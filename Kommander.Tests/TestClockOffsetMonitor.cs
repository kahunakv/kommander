using System.Diagnostics.Metrics;
using Kommander.Communication;
using Kommander.Communication.Memory;
using Kommander.Communication.Rest;
using Kommander.Data;
using Kommander.Diagnostics;
using Kommander.Discovery;
using Kommander.System;
using Kommander.Time;
using Kommander.WAL;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;

namespace Kommander.Tests;

/// <summary>
/// The measurements and the verdicts of <see cref="ClockOffsetMonitor"/>, and the limit of
/// <see cref="HybridLogicalClock"/> it goes with, on simulated clocks.
///
/// <para>The verdict decides whether a node gives up every leadership it holds, so most of these tests are
/// about when it must not fire: one peer out of line, a cluster too small for a majority, evidence that is
/// old, and an offset that a slow round trip could explain.</para>
/// </summary>
public sealed class TestClockOffsetMonitor
{
    private const string Local = "a:1";

    // ── The limit of the clock ───────────────────────────────────────────────────────────

    [Fact]
    public void TryReceiveEvent_AboveTheLimit_ChangesNothing()
    {
        long physical = 1_767_225_600_000;
        HybridLogicalClock clock = new(() => physical);
        TimeSpan limit = TimeSpan.FromSeconds(15);

        Assert.False(clock.TryReceiveEvent(1, new HLCTimestamp(2, physical + 15_001, 0), limit, out HLCTimestamp refused));
        Assert.Equal(HLCTimestamp.Zero, refused);
        Assert.Equal(physical, clock.CurrentL);
        Assert.Equal(0, clock.LeadMs);

        Assert.True(clock.TryReceiveEvent(1, new HLCTimestamp(2, physical + 15_000, 3), limit, out HLCTimestamp merged));
        Assert.Equal(physical + 15_000, merged.L);
        Assert.Equal(4u, merged.C);
        Assert.Equal(15_000, clock.LeadMs);

        // The lead goes away as the wall clock advances, and not before.
        physical += 10_000;
        Assert.Equal(5_000, clock.LeadMs);
    }

    [Fact]
    public void ExceedsMaxLead_ComparesWithTheWallClock_AndNeverRefusesWhatCannotMoveTheClock()
    {
        long physical = 1_767_225_600_000;
        HybridLogicalClock clock = new(() => physical);
        TimeSpan limit = TimeSpan.FromSeconds(15);
        clock.ReceiveEvent(1, new HLCTimestamp(1, physical + 60_000, 0));

        // At the local clock: the merge cannot move L.
        Assert.False(clock.ExceedsMaxLead(new HLCTimestamp(2, physical + 60_000, 9), limit, out long lead));
        Assert.Equal(0, lead);

        // One above it is refused by its distance to the wall clock, although it is 1 ms above the local clock.
        Assert.True(clock.ExceedsMaxLead(new HLCTimestamp(2, physical + 60_001, 0), limit, out lead));
        Assert.Equal(60_001, lead);

        // Zero is "no limit".
        Assert.False(clock.ExceedsMaxLead(new HLCTimestamp(2, physical + 60_001, 0), TimeSpan.Zero, out _));
    }

    // ── The measurement ──────────────────────────────────────────────────────────────────

    [Fact]
    public void Offset_IsTakenAtTheMiddleOfTheRoundTrip_WithHalfOfItAsTheError()
    {
        Fixture fixture = new(voters: 3);
        long now = fixture.Physical;

        fixture.Monitor.RecordPing("b:1", now, TimeSpan.FromMilliseconds(20), now + 7_010);

        RaftPeerClockOffset offset = Assert.Single(fixture.Monitor.GetStatus().Peers);
        Assert.Equal(new RaftPeerClockOffset("b:1", 7_000, 10, 0), offset);
    }

    /// <summary>A peer of an older version answers with zero. That is not a clock in 1970.</summary>
    [Fact]
    public void Offset_OfAPeerThatDoesNotSendItsClock_IsNotRecorded()
    {
        Fixture fixture = new(voters: 3, limit: TimeSpan.FromSeconds(15));

        fixture.Monitor.RecordPing("b:1", fixture.Physical, TimeSpan.Zero, peerPhysicalMs: 0);
        fixture.Monitor.RecordPing("c:1", fixture.Physical, TimeSpan.Zero, peerPhysicalMs: 0);

        Assert.Empty(fixture.Monitor.GetStatus().Peers);
        Assert.False(fixture.Monitor.OutOfLine);
        Assert.False(fixture.Monitor.CannotLeadUnderLimit("b:1"));
        Assert.Empty(fixture.Log.Lines);
    }

    [Fact]
    public void PeerWarning_AppearsOnce_AndTheReturnOnce()
    {
        Fixture fixture = new(voters: 3);

        for (int ping = 0; ping < 20; ping++)
            fixture.Measure("b:1", offsetMs: 2_000);

        Assert.Equal(1, fixture.Log.CountOf("2000 ms ahead of"));

        // Between half of the threshold and the threshold: neither line, however often.
        for (int ping = 0; ping < 20; ping++)
            fixture.Measure("b:1", offsetMs: ping % 2 == 0 ? 400 : 300);

        Assert.Single(fixture.Log.Lines);

        for (int ping = 0; ping < 20; ping++)
            fixture.Measure("b:1", offsetMs: 100);

        Assert.Equal(1, fixture.Log.CountOf("in line with this node again"));
        Assert.Equal(2, fixture.Log.Lines.Count);
    }

    [Fact]
    public void PeerWarning_IsNotGivenForAnOffsetThatTheRoundTripCanExplain()
    {
        Fixture fixture = new(voters: 3);
        long now = fixture.Physical;

        // The answer took 4 s to arrive. The estimate is 2 s behind and the error is 2 s.
        fixture.Monitor.RecordPing("b:1", now, TimeSpan.FromSeconds(4), now);

        Assert.Equal(-2_000, Assert.Single(fixture.Monitor.GetStatus().Peers).OffsetMs);
        Assert.Empty(fixture.Log.Lines);
    }

    [Fact]
    public void ThresholdOfZero_TurnsThePeerWarningOff()
    {
        Fixture fixture = new(voters: 3) { Configuration = { ClockOffsetWarnThreshold = TimeSpan.Zero } };

        fixture.Measure("b:1", offsetMs: 86_400_000);

        Assert.Empty(fixture.Log.Lines);
        Assert.Equal(86_400_000, Assert.Single(fixture.Monitor.GetStatus().Peers).OffsetMs);
    }

    [Fact]
    public void Status_DropsAPeerThatLeftTheRoster()
    {
        Fixture fixture = new(voters: 3);
        fixture.Measure("b:1", 0);
        fixture.Measure("c:1", 0);

        fixture.Membership.Members.RemoveAll(member => member.Endpoint == "c:1");

        Assert.Equal("b:1", Assert.Single(fixture.Monitor.GetStatus().Peers).Endpoint);
    }

    // ── The lead of the local clock ──────────────────────────────────────────────────────

    [Fact]
    public void HlcLead_WarnsOnceAboveWhatARestoreCanCause()
    {
        Fixture fixture = new(voters: 3);

        // The slack of the restore floor: legal, so it says nothing.
        fixture.Clock.ReceiveEvent(1, new HLCTimestamp(2, fixture.Physical + 10_000, 0));
        fixture.Monitor.Evaluate();
        Assert.Empty(fixture.Log.Lines);

        fixture.Clock.ReceiveEvent(1, new HLCTimestamp(2, fixture.Physical + 30_000, 0));
        for (int round = 0; round < 5; round++)
            fixture.Monitor.Evaluate();

        Assert.Equal(1, fixture.Log.CountOf("30000 ms ahead of its wall clock"));
        Assert.Equal(30_000, fixture.Monitor.GetStatus().HlcLeadMs);

        fixture.Advance(TimeSpan.FromSeconds(26));
        for (int round = 0; round < 5; round++)
            fixture.Monitor.Evaluate();

        Assert.Equal(1, fixture.Log.CountOf("follows its wall clock again"));
        Assert.Equal(2, fixture.Log.Lines.Count);
    }

    // ── The verdict ──────────────────────────────────────────────────────────────────────

    [Theory]
    [InlineData(20_000)]
    [InlineData(-20_000)]
    public void OutOfLine_WhenAMajorityOfTheVotersIsOnOneSide_AndTheHostIsToldOnce(long offsetMs)
    {
        Fixture fixture = new(voters: 3, limit: TimeSpan.FromSeconds(15));

        fixture.Measure("b:1", offsetMs);
        Assert.False(fixture.Monitor.OutOfLine);

        for (int round = 0; round < 5; round++)
        {
            fixture.Measure("c:1", offsetMs);
            fixture.Measure("b:1", offsetMs);
        }

        Assert.True(fixture.Monitor.OutOfLine);
        Assert.True(Assert.Single(fixture.Told).OutOfLine);
        Assert.Equal(1, fixture.Log.CountOf("this node is the one that is out of line"));
    }

    /// <summary>One peer out of line is that peer's fault. The voters that agree with this node outnumber it.</summary>
    [Theory]
    [InlineData(3, 1)]
    [InlineData(5, 2)]
    public void OutOfLine_NeedsAMajority(int voters, int peersOutOfLine)
    {
        Fixture fixture = new(voters, limit: TimeSpan.FromSeconds(15));
        List<string> peers = fixture.Peers;

        for (int index = 0; index < peers.Count; index++)
            fixture.Measure(peers[index], index < peersOutOfLine ? 86_400_000 : 0);

        Assert.False(fixture.Monitor.OutOfLine);

        fixture.Measure(peers[peersOutOfLine], 86_400_000);
        Assert.Equal(peersOutOfLine + 1 >= voters / 2 + 1, fixture.Monitor.OutOfLine);
        Assert.True(fixture.Monitor.OutOfLine);
    }

    /// <summary>
    /// Peers far out on opposite sides do not add up: this node is between them, so it has the median clock
    /// and it is the one node that must be able to lead.
    /// </summary>
    [Fact]
    public void OutOfLine_DoesNotAddPeersOnOppositeSides()
    {
        Fixture fixture = new(voters: 3, limit: TimeSpan.FromSeconds(15));

        fixture.Measure("b:1", 60_000);
        fixture.Measure("c:1", -60_000);

        Assert.False(fixture.Monitor.OutOfLine);
    }

    [Fact]
    public void OutOfLine_IsNeverDecidedByTwoVoters_AndALearnerDoesNotCount()
    {
        Fixture fixture = new(voters: 2, limit: TimeSpan.FromSeconds(15));
        fixture.Membership.Members.Add(new ClusterMember { Endpoint = "l:1", Role = ClusterMemberRole.Learner });

        fixture.Measure("b:1", 86_400_000);
        fixture.Measure("l:1", 86_400_000);

        Assert.False(fixture.Monitor.OutOfLine);
        Assert.Empty(fixture.Told);
    }

    [Fact]
    public void OutOfLine_IsNeverDecidedWithTheLimitOff()
    {
        Fixture fixture = new(voters: 3);

        fixture.Measure("b:1", 86_400_000);
        fixture.Measure("c:1", 86_400_000);

        Assert.False(fixture.Monitor.OutOfLine);
        Assert.False(fixture.Monitor.CannotLeadUnderLimit("b:1"));
    }

    [Fact]
    public void OutOfLine_ClosesAtHalfOfTheLimit()
    {
        Fixture fixture = new(voters: 3, limit: TimeSpan.FromSeconds(15));
        fixture.Measure("b:1", 16_000);
        fixture.Measure("c:1", 16_000);
        Assert.True(fixture.Monitor.OutOfLine);

        // Around the limit, in turns: the verdict stays.
        for (int round = 0; round < 10; round++)
        {
            fixture.Measure("b:1", round % 2 == 0 ? 14_000 : 16_000);
            fixture.Measure("c:1", round % 2 == 0 ? 14_000 : 16_000);
            Assert.True(fixture.Monitor.OutOfLine);
        }

        fixture.Measure("b:1", 7_500);
        Assert.False(fixture.Monitor.OutOfLine);
        Assert.Equal([true, false], fixture.Told.Select(status => status.OutOfLine));
    }

    /// <summary>
    /// The error of a slow round trip never opens the verdict: only an offset that is past the limit for
    /// certain counts.
    /// </summary>
    [Fact]
    public void OutOfLine_TakesTheErrorOff()
    {
        Fixture fixture = new(voters: 3, limit: TimeSpan.FromSeconds(15));
        long now = fixture.Physical;

        // 20 s ahead, give or take 6 s.
        foreach (string peer in fixture.Peers)
            fixture.Monitor.RecordPing(peer, now, TimeSpan.FromSeconds(12), now + 6_000 + 20_000);

        Assert.Equal(20_000, fixture.Monitor.GetStatus().Peers[0].OffsetMs);
        Assert.False(fixture.Monitor.OutOfLine);
    }

    /// <summary>
    /// When the peers stop answering, the evidence ages and the verdict ends. A cluster that lost a voter can
    /// need this node, and a node that cannot show a majority takes no action.
    /// </summary>
    [Fact]
    public void OutOfLine_EndsWhenTheEvidenceIsOld()
    {
        Fixture fixture = new(voters: 3, limit: TimeSpan.FromSeconds(15));
        fixture.Measure("b:1", 60_000);
        fixture.Measure("c:1", 60_000);
        Assert.True(fixture.Monitor.OutOfLine);

        // Ten rounds of one second for each of the two peers.
        fixture.Advance(TimeSpan.FromSeconds(19));
        fixture.Monitor.Evaluate();
        Assert.True(fixture.Monitor.OutOfLine);

        fixture.Advance(TimeSpan.FromSeconds(2));
        fixture.Monitor.Evaluate();
        Assert.False(fixture.Monitor.OutOfLine);
        Assert.False(fixture.Monitor.CannotLeadUnderLimit("b:1"));
    }

    // ── A peer that cannot lead ──────────────────────────────────────────────────────────

    /// <summary>
    /// The wall clock of the peer is corrected and its logical clock is still 40 s ahead. Its messages would
    /// be refused, so it cannot lead, until real time comes within the limit of that logical clock.
    /// </summary>
    [Fact]
    public void CannotLeadUnderLimit_OutlivesTheCorrectionOfTheWallClock()
    {
        Fixture fixture = new(voters: 3, limit: TimeSpan.FromSeconds(15));
        long high = fixture.Physical + 40_000;

        fixture.Measure("b:1", 40_000, hlcMs: high);
        Assert.True(fixture.Monitor.CannotLeadUnderLimit("b:1"));

        fixture.Measure("b:1", 0, hlcMs: high);
        Assert.True(fixture.Monitor.CannotLeadUnderLimit("b:1"));

        fixture.Advance(TimeSpan.FromSeconds(24));
        fixture.Measure("b:1", 0, hlcMs: high);
        Assert.True(fixture.Monitor.CannotLeadUnderLimit("b:1"));

        fixture.Advance(TimeSpan.FromSeconds(1));
        Assert.False(fixture.Monitor.CannotLeadUnderLimit("b:1"));
        Assert.False(fixture.Monitor.CannotLeadUnderLimit("never-measured:1"));
    }

    // ── The suspension of the limit ──────────────────────────────────────────────────────

    /// <summary>A healthy node restores at most the limit plus the slack of the restore floor.</summary>
    [Theory]
    [InlineData(25_000, false)]
    [InlineData(25_001, true)]
    public void Limit_IsSuspended_WhenTheRestoredClockIsPastWhatAHealthyNodeCanHold(long leadMs, bool suspended)
    {
        Fixture fixture = new(voters: 3, limit: TimeSpan.FromSeconds(15));

        fixture.Restore(leadMs);

        Assert.Equal(suspended, fixture.Monitor.IsLimitSuspended());
        Assert.Equal(suspended, fixture.Monitor.GetStatus().LimitSuspended);
        Assert.Equal(suspended ? 1 : 0, fixture.Log.CountOf("The log of this node holds a timestamp 25001 ms ahead"));
    }

    [Fact]
    public void Limit_IsNotSuspended_WhenItIsOff()
    {
        Fixture fixture = new(voters: 3);

        fixture.Restore(86_400_000);

        Assert.False(fixture.Monitor.IsLimitSuspended());
        Assert.Equal(0, fixture.Log.CountOf("The log of this node holds"));
    }

    /// <summary>
    /// Only the local log can start it. The clock can also be moved by the host application, and later by a
    /// restore of another partition whose own log is right: neither turns the limit off.
    /// </summary>
    [Fact]
    public void Limit_IsNotSuspended_ByAClockThatSomethingElseMoved()
    {
        Fixture fixture = new(voters: 3, limit: TimeSpan.FromSeconds(15));

        fixture.Clock.ReceiveEvent(1, new HLCTimestamp(2, fixture.Physical + 86_400_000, 0));
        fixture.Monitor.Evaluate();
        fixture.Restore(0);

        Assert.False(fixture.Monitor.IsLimitSuspended());
    }

    /// <summary>
    /// The node hosts several partitions and restores each of them, so the line appears once. It ends at the
    /// limit, with one line, also when nothing asks (<see cref="ClockOffsetMonitor.Evaluate"/>). A later
    /// lead does not start it again.
    /// </summary>
    [Fact]
    public void Limit_IsOnAgain_WhenTheClockIsWithinIt()
    {
        Fixture fixture = new(voters: 3, limit: TimeSpan.FromSeconds(15));

        for (int partition = 0; partition < 5; partition++)
            fixture.Restore(60_000);

        fixture.Advance(TimeSpan.FromMilliseconds(44_999));
        Assert.True(fixture.Monitor.IsLimitSuspended());

        fixture.Advance(TimeSpan.FromMilliseconds(1));
        fixture.Monitor.Evaluate();
        Assert.Equal(1, fixture.Log.CountOf("is no longer suspended on this node"));
        Assert.Equal(1, fixture.Log.CountOf("The log of this node holds a timestamp"));

        fixture.Clock.ReceiveEvent(1, new HLCTimestamp(2, fixture.Physical + 60_000, 0));
        Assert.False(fixture.Monitor.IsLimitSuspended());
    }

    /// <summary>
    /// In a cluster whose clock moved, every peer has a high logical clock. That must not forbid every
    /// handover while the limit is suspended, but a wrong wall clock still does.
    /// </summary>
    [Fact]
    public void CannotLeadUnderLimit_CountsOnlyTheWallClock_WhileTheLimitIsSuspended()
    {
        Fixture fixture = new(voters: 3, limit: TimeSpan.FromSeconds(15));
        long high = fixture.Physical + 60_000;
        fixture.Restore(60_000);

        fixture.Measure("b:1", 0, hlcMs: high);
        fixture.Measure("c:1", 60_000, hlcMs: high);

        Assert.False(fixture.Monitor.CannotLeadUnderLimit("b:1"));
        Assert.True(fixture.Monitor.CannotLeadUnderLimit("c:1"));
    }

    // ── The refusals ─────────────────────────────────────────────────────────────────────

    /// <summary>
    /// A fast leader sends a heartbeat for each partition several times a second. The log gets the first
    /// refusal, one summary for each interval, and one line at the end.
    /// </summary>
    [Fact]
    public void Refusals_AreLoggedAsOneEpisode()
    {
        Fixture fixture = new(voters: 3, limit: TimeSpan.FromSeconds(15));

        for (int message = 0; message < 650; message++)
        {
            fixture.Monitor.NoteRefusal("b:1", "append", 86_400_000 + message);
            fixture.Advance(TimeSpan.FromMilliseconds(100));
            fixture.Monitor.Evaluate();
        }

        Assert.Equal(1, fixture.Log.CountOf("Refused a append from b:1"));
        Assert.Equal(2, fixture.Log.CountOf("Still refusing messages from b:1"));
        Assert.Equal(3, fixture.Log.Lines.Count);

        fixture.Advance(TimeSpan.FromSeconds(31));
        fixture.Monitor.Evaluate();
        fixture.Monitor.Evaluate();

        Assert.Equal(1, fixture.Log.CountOf("No longer refusing messages from b:1"));
        Assert.Equal(1, fixture.Log.CountOf("650 refused"));
        Assert.Equal(4, fixture.Log.Lines.Count);
    }

    // ── Fixture ──────────────────────────────────────────────────────────────────────────

    // ── The gauges ───────────────────────────────────────────────────────────────────────

    /// <summary>
    /// The monitor asks its owner for the membership, and the owner creates the monitor before it
    /// creates the coordinator that holds the membership. A metrics read in that interval must not find
    /// the monitor. It did when the constructor of the monitor registered it, and the read failed with a
    /// <see cref="NullReferenceException"/>.
    /// </summary>
    [Fact]
    public void MetricsRead_BeforeTheOwnerIsBuilt_DoesNotReachTheMonitor()
    {
        // What the owner holds while its constructor runs: the field is there, the coordinator is not.
        RaftSystemCoordinator? coordinator = null;

        ClockOffsetMonitor monitor = new(
            new RaftConfiguration(),
            new HybridLogicalClock(),
            "half-built:1",
            () => coordinator!.GetMembership(),
            static _ => { },
            NullLogger<IRaft>.Instance);

        Assert.Empty(ReadClockGauges("half-built:1"));

        GC.KeepAlive(monitor);
    }

    /// <summary>
    /// The other side: the monitor of a complete manager does feed the gauges. A manager whose
    /// constructor failed does not, although it created its monitor before the failure. That case also
    /// shows that the registration is the last step, after everything that can throw.
    /// </summary>
    [Fact]
    public void MetricsRead_FindsTheMonitorOfACompleteManager_AndNotOfAFailedOne()
    {
        using RaftManager complete = BuildManager("clock-complete", new InMemoryCommunication(), "https://");
        Assert.Contains("raft.clock.hlc_lead_ms", ReadClockGauges(complete.LocalEndpoint));

        // The check of the transport security is the last one in the constructor.
        RaftException error = Assert.Throws<RaftException>(
            () => BuildManager("clock-failed", new RestCommunication(), "http://"));
        Assert.Contains("RequireTls", error.Message);
        Assert.Empty(ReadClockGauges("clock-failed:1"));
    }

    private static RaftManager BuildManager(string host, ICommunication communication, string httpScheme) =>
        new(
            new RaftConfiguration { Host = host, Port = 1, HttpScheme = httpScheme, EnableInternalSchedulingThreads = false },
            new StaticDiscovery([]),
            new InMemoryWAL(NullLogger<IRaft>.Instance),
            communication,
            new HybridLogicalClock(),
            NullLogger<IRaft>.Instance);

    /// <summary>Reads every <c>raft.clock.*</c> gauge as an exporter does. Returns the ones that report the node.</summary>
    private static List<string> ReadClockGauges(string node)
    {
        List<string> reported = [];

        using MeterListener listener = new();
        listener.InstrumentPublished = (instrument, self) =>
        {
            if (instrument.Meter.Name == KommanderMetrics.MeterName && instrument.IsObservable
                && instrument.Name.StartsWith("raft.clock.", StringComparison.Ordinal))
                self.EnableMeasurementEvents(instrument);
        };
        listener.SetMeasurementEventCallback<long>((instrument, _, tags, _) => Note(instrument, tags));
        listener.SetMeasurementEventCallback<int>((instrument, _, tags, _) => Note(instrument, tags));
        listener.Start();
        listener.RecordObservableInstruments();

        return reported;

        void Note(Instrument instrument, ReadOnlySpan<KeyValuePair<string, object?>> tags)
        {
            foreach (KeyValuePair<string, object?> tag in tags)
            {
                if (tag.Key == "node" && (string?)tag.Value == node)
                    reported.Add(instrument.Name);
            }
        }
    }

    private sealed class Fixture
    {
        private readonly global::Kommander.Simulation.Time.VirtualTickSource ticks = new();

        public Fixture(int voters, TimeSpan limit = default)
        {
            Configuration = new RaftConfiguration
            {
                Host = "a",
                Port = 1,
                PingInterval = TimeSpan.FromSeconds(1),
                MaxClockOffset = limit,
                TickSource = ticks,
            };

            for (int index = 0; index < voters; index++)
                Membership.Members.Add(new ClusterMember { Endpoint = $"{(char)('a' + index)}:1", Role = ClusterMemberRole.Voter });

            Clock = new HybridLogicalClock(() => Physical);
            Monitor = new ClockOffsetMonitor(Configuration, Clock, Local, () => Membership, Told.Add, Log);
        }

        public RaftConfiguration Configuration { get; }

        public ClusterMembership Membership { get; } = new() { MembershipVersion = 1 };

        public long Physical { get; private set; } = 1_767_225_600_000;

        public HybridLogicalClock Clock { get; }

        public ClockOffsetMonitor Monitor { get; }

        public List<RaftClockStatus> Told { get; } = [];

        public LineLogger Log { get; } = new();

        public List<string> Peers =>
            Membership.Members.Select(member => member.Endpoint).Where(endpoint => endpoint != Local).ToList();

        public void Measure(string endpoint, long offsetMs, long hlcMs = 0) =>
            Monitor.RecordPing(endpoint, Physical, TimeSpan.Zero, Physical + offsetMs, hlcMs);

        /// <summary>What a restore does with the newest timestamp of the local log.</summary>
        public void Restore(long leadMs)
        {
            Clock.ReceiveEvent(1, new HLCTimestamp(1, Physical + leadMs, 0));
            Monitor.NoteRestoredClock(Physical + leadMs);
        }

        /// <summary>Moves the wall clock and the tick source together.</summary>
        public void Advance(TimeSpan time)
        {
            ticks.AdvanceBy((long)time.TotalMilliseconds);
            Physical += (long)time.TotalMilliseconds;
        }
    }

    private sealed class LineLogger : ILogger<IRaft>
    {
        public List<string> Lines { get; } = [];

        public int CountOf(string text) => Lines.Count(line => line.Contains(text, StringComparison.Ordinal));

        public IDisposable? BeginScope<TState>(TState state) where TState : notnull => null;

        public bool IsEnabled(LogLevel logLevel) => logLevel >= LogLevel.Warning;

        public void Log<TState>(LogLevel logLevel, EventId eventId, TState state, Exception? exception, Func<TState, Exception?, string> formatter)
        {
            if (IsEnabled(logLevel))
                Lines.Add(formatter(state, exception));
        }
    }
}
