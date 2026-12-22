
namespace Kommander.Tests;

/// <summary>
/// Unit tests for <see cref="RaftConfiguration.Validate"/> and the quiescence config knobs.
/// </summary>
public class TestRaftConfigurationValidation
{
    // ── Validate passes at defaults ───────────────────────────────────────────

    [Fact]
    public void Validate_DefaultConfiguration_DoesNotThrow()
    {
        RaftConfiguration cfg = new();
        // Default: EnableQuiescence=false, so the timing invariant is not checked → valid.
        cfg.Validate();
    }

    // ── LeadershipBarrierTimeout must be positive ─────────────────────────────

    [Fact]
    public void Validate_NonPositiveLeadershipBarrierTimeout_Throws()
    {
        RaftConfiguration cfg = new() { LeadershipBarrierTimeout = TimeSpan.Zero };
        RaftException ex = Assert.Throws<RaftException>(cfg.Validate);
        Assert.Contains("LeadershipBarrierTimeout", ex.Message);
    }

    // ── MaxClockOffset: off, or above the lead that a restore can cause ───────

    [Theory]
    [InlineData(0, true)]
    [InlineData(1, false)]
    [InlineData(10_000, false)]
    [InlineData(10_001, true)]
    [InlineData(-1, false)]
    public void Validate_MaxClockOffset_IsOffOrAboveTheRestoreSlack(int milliseconds, bool valid)
    {
        RaftConfiguration cfg = new() { MaxClockOffset = TimeSpan.FromMilliseconds(milliseconds) };

        if (valid)
        {
            cfg.Validate();
            return;
        }

        RaftException ex = Assert.Throws<RaftException>(cfg.Validate);
        Assert.Contains("MaxClockOffset", ex.Message);
    }

    [Fact]
    public void Validate_NegativeClockOffsetWarnThreshold_Throws()
    {
        RaftConfiguration cfg = new() { ClockOffsetWarnThreshold = TimeSpan.FromMilliseconds(-1) };
        RaftException ex = Assert.Throws<RaftException>(cfg.Validate);
        Assert.Contains("ClockOffsetWarnThreshold", ex.Message);
    }

    // ── PingInterval >= StartElectionTimeout with quiescence on → throws ──────

    [Fact]
    public void Validate_PingIntervalEqualsElectionTimeout_Throws()
    {
        RaftConfiguration cfg = new()
        {
            EnableQuiescence = true,
            PingInterval = TimeSpan.FromMilliseconds(2000),
            StartElectionTimeout = 2000,
        };
        RaftException ex = Assert.Throws<RaftException>(cfg.Validate);
        Assert.Contains("PingInterval", ex.Message);
        Assert.Contains("StartElectionTimeout", ex.Message);
    }

    [Fact]
    public void Validate_PingIntervalAboveElectionTimeout_Throws()
    {
        RaftConfiguration cfg = new()
        {
            EnableQuiescence = true,
            PingInterval = TimeSpan.FromSeconds(5),
            StartElectionTimeout = 2000,
        };
        Assert.Throws<RaftException>(cfg.Validate);
    }

    // ── Same misconfig with quiescence off → does NOT throw ──────────────────

    [Fact]
    public void Validate_PingIntervalAboveElectionTimeout_QuiescenceDisabled_DoesNotThrow()
    {
        RaftConfiguration cfg = new()
        {
            EnableQuiescence = false,
            PingInterval = TimeSpan.FromSeconds(5),
            StartElectionTimeout = 2000,
        };
        cfg.Validate(); // must not throw
    }

    // ── Quiescence on with SWIM disabled (PingInterval = 0) → throws ──────────

    [Fact]
    public void Validate_QuiescenceEnabled_PingIntervalZero_Throws()
    {
        RaftConfiguration cfg = new()
        {
            EnableQuiescence = true,
            PingInterval = TimeSpan.Zero,
            StartElectionTimeout = 2000,
        };
        RaftException ex = Assert.Throws<RaftException>(cfg.Validate);
        Assert.Contains("PingInterval", ex.Message);
    }

    [Fact]
    public void Validate_QuiescenceDisabled_PingIntervalZero_DoesNotThrow()
    {
        RaftConfiguration cfg = new()
        {
            EnableQuiescence = false,
            PingInterval = TimeSpan.Zero,
            StartElectionTimeout = 2000,
        };
        cfg.Validate(); // SWIM-off is fine when quiescence is off
    }

    // ── Heartbeat cadence vs election timeout (always enforced) ───────────────
    // A heartbeat cadence at or above StartElectionTimeout guarantees followers time out
    // before the next heartbeat arrives → perpetual re-elections on every partition.
    // Origin: a downstream harness set StartElectionTimeout=50/EndElectionTimeout=150 but
    // left HeartbeatInterval (500 ms) and CheckLeaderInterval (250 ms) at their defaults;
    // the cluster "assembled" (a leader existed at any instant) but never held a leader.

    [Fact]
    public void Validate_HeartbeatIntervalAtOrAboveElectionTimeout_Throws()
    {
        RaftConfiguration cfg = new()
        {
            EnableQuiescence = false,
            StartElectionTimeout = 50,
            EndElectionTimeout = 150,
            CheckLeaderInterval = TimeSpan.FromMilliseconds(25),
        };
        // HeartbeatInterval left at its 500 ms default → >= StartElectionTimeout.
        RaftException ex = Assert.Throws<RaftException>(cfg.Validate);
        Assert.Contains("HeartbeatInterval", ex.Message);
        Assert.Contains("StartElectionTimeout", ex.Message);
    }

    [Fact]
    public void Validate_CheckLeaderIntervalAtOrAboveElectionTimeout_Throws()
    {
        RaftConfiguration cfg = new()
        {
            EnableQuiescence = false,
            StartElectionTimeout = 50,
            EndElectionTimeout = 150,
            HeartbeatInterval = TimeSpan.FromMilliseconds(25),
        };
        // CheckLeaderInterval left at its 250 ms default → >= StartElectionTimeout, and it
        // gates when heartbeats are actually sent regardless of HeartbeatInterval.
        RaftException ex = Assert.Throws<RaftException>(cfg.Validate);
        Assert.Contains("CheckLeaderInterval", ex.Message);
    }

    [Fact]
    public void Validate_FastElectionTimersWithMatchingHeartbeatCadence_DoesNotThrow()
    {
        RaftConfiguration cfg = new()
        {
            EnableQuiescence = false,
            StartElectionTimeout = 100,
            EndElectionTimeout = 300,
            HeartbeatInterval = TimeSpan.FromMilliseconds(50),
            RecentHeartbeat = TimeSpan.FromMilliseconds(25),
            CheckLeaderInterval = TimeSpan.FromMilliseconds(25),
        };
        cfg.Validate(); // must not throw
    }

    // ── Quiescence knob defaults ──────────────────────────────────────────────

    [Fact]
    public void EnableQuiescence_DefaultsToTrue()
    {
        RaftConfiguration cfg = new();
        Assert.True(cfg.EnableQuiescence);
    }

    [Fact]
    public void QuiesceAfter_DefaultsTo1500ms()
    {
        RaftConfiguration cfg = new();
        Assert.Equal(TimeSpan.FromMilliseconds(1500), cfg.QuiesceAfter);
    }

    // ── Degraded-node avoidance knobs ─────────────────────────────────────────
    // These are validated unconditionally, not only when EnableSlowNodeAvoidance is on: a knob
    // that is wrong while the feature is off is still wrong the moment someone switches it on.

    [Fact]
    public void Validate_SlowNodeMultiplierAtOne_Throws()
    {
        // At 1.0 every node at or above the median is a candidate — at least half the cluster.
        RaftConfiguration cfg = new() { SlowNodeMultiplier = 1.0 };
        RaftException ex = Assert.Throws<RaftException>(cfg.Validate);
        Assert.Contains("SlowNodeMultiplier", ex.Message);
    }

    [Fact]
    public void Validate_NegativeSlowNodeFloor_Throws()
    {
        RaftConfiguration cfg = new() { SlowNodeFloorMs = -1.0 };
        RaftException ex = Assert.Throws<RaftException>(cfg.Validate);
        Assert.Contains("SlowNodeFloorMs", ex.Message);
    }

    [Fact]
    public void Validate_SlowNodeMinSamplesBelowOne_Throws()
    {
        // Zero would let a node with no observations be judged on a zero commit wait.
        RaftConfiguration cfg = new() { SlowNodeMinSamples = 0 };
        RaftException ex = Assert.Throws<RaftException>(cfg.Validate);
        Assert.Contains("SlowNodeMinSamples", ex.Message);
    }

    [Fact]
    public void Validate_NonPositiveSlowNodeObservationTtl_Throws()
    {
        RaftConfiguration cfg = new() { SlowNodeObservationTtl = TimeSpan.Zero };
        RaftException ex = Assert.Throws<RaftException>(cfg.Validate);
        Assert.Contains("SlowNodeObservationTtl", ex.Message);
    }

    [Fact]
    public void Validate_SlowNodePassCountsBelowOne_Throw()
    {
        RaftException enter = Assert.Throws<RaftException>(new RaftConfiguration { SlowNodeEnterPasses = 0 }.Validate);
        Assert.Contains("SlowNodeEnterPasses", enter.Message);

        RaftException exit = Assert.Throws<RaftException>(new RaftConfiguration { SlowNodeExitPasses = 0 }.Validate);
        Assert.Contains("SlowNodeExitPasses", exit.Message);
    }

    [Fact]
    public void Validate_SlowNodeAvoidanceEnabledWithBalancerOff_DoesNotThrow()
    {
        // A no-op combination, not a misconfiguration: the node-health fields still ride the load
        // report, and a deployment may want them for the placement path alone.
        RaftConfiguration cfg = new() { EnableSlowNodeAvoidance = true, EnableLeaderBalancer = false };
        cfg.Validate();
    }

    // ── gRPC message size vs. sender budgets ──────────────────────────────────

    [Fact]
    public void Validate_DefaultGrpcMessageSize_LeavesHeadroomOverSenderBudgets()
    {
        RaftConfiguration cfg = new();

        // The shipped pair: 4 MiB frame/backfill budgets under a 16 MiB receive limit. The gRPC
        // library default (4 MB) was equal to the backfill budget, which is what the 1.6.x soak hit.
        Assert.Equal(16 * 1024 * 1024, cfg.GrpcMaxMessageBytes);
        Assert.True(cfg.MaxOutboundBatchBytes * 2 <= cfg.GrpcMaxMessageBytes);
        Assert.True(cfg.MaxBackfillBytesPerRound * 2 <= cfg.GrpcMaxMessageBytes);
        cfg.Validate();
    }

    [Fact]
    public void Validate_NonPositiveGrpcMaxMessageBytes_Throws()
    {
        RaftConfiguration cfg = new() { GrpcMaxMessageBytes = 0 };
        RaftException ex = Assert.Throws<RaftException>(cfg.Validate);
        Assert.Contains("GrpcMaxMessageBytes", ex.Message);
    }

    [Fact]
    public void Validate_OutboundBatchBudgetAboveReceiveLimit_Throws()
    {
        RaftConfiguration cfg = new() { GrpcMaxMessageBytes = 4 * 1024 * 1024, MaxOutboundBatchBytes = 8L * 1024 * 1024 };
        RaftException ex = Assert.Throws<RaftException>(cfg.Validate);
        Assert.Contains("MaxOutboundBatchBytes", ex.Message);
        Assert.Contains("GrpcMaxMessageBytes", ex.Message);
    }

    [Fact]
    public void Validate_BackfillBudgetAboveReceiveLimit_Throws()
    {
        RaftConfiguration cfg = new()
        {
            GrpcMaxMessageBytes = 4 * 1024 * 1024,
            MaxOutboundBatchBytes = 1024 * 1024,
            MaxBackfillBytesPerRound = 6 * 1024 * 1024,
        };
        RaftException ex = Assert.Throws<RaftException>(cfg.Validate);
        Assert.Contains("MaxBackfillBytesPerRound", ex.Message);
    }

    // ── Transport send limit ─────────────────────────────────────────────────

    [Fact]
    public void Validate_DefaultTransportSendTimeout_IsAboveTheChannelConnectBudget()
    {
        RaftConfiguration cfg = new();

        // A pooled channel gives one connect attempt 10 s. The limit sits above it, so an attempt
        // to a dead peer ends with the library's own error and the limit fires only when the
        // library does not end the call.
        Assert.True(cfg.TransportSendTimeout > TimeSpan.FromSeconds(10));
        Assert.Equal(cfg.TransportSendTimeout, cfg.GetEffectiveTransportSendTimeout());
        cfg.Validate();
    }

    [Fact]
    public void Validate_ZeroTransportSendTimeout_TurnsTheLimitOff()
    {
        RaftConfiguration cfg = new() { TransportSendTimeout = TimeSpan.Zero };

        cfg.Validate();
        Assert.Equal(Timeout.InfiniteTimeSpan, cfg.GetEffectiveTransportSendTimeout());
    }

    [Fact]
    public void Validate_NegativeTransportSendTimeout_Throws()
    {
        RaftConfiguration cfg = new() { TransportSendTimeout = TimeSpan.FromSeconds(-1) };
        RaftException ex = Assert.Throws<RaftException>(cfg.Validate);
        Assert.Contains("TransportSendTimeout", ex.Message);
    }

    // ── Check-quorum window must stay below the election timeout ─────────────

    [Fact]
    public void CheckQuorum_ShipsOn_WithTheWindowDerivedFromStartElectionTimeout()
    {
        RaftConfiguration cfg = new();
        Assert.True(cfg.EnableCheckQuorum);
        Assert.Equal(0, cfg.CheckQuorumIntervalMultiplier);
        Assert.Equal(TimeSpan.FromMilliseconds(cfg.StartElectionTimeout), cfg.CheckQuorumWindow);
        cfg.Validate();
    }

    [Fact]
    public void CheckQuorumWindow_Derived_IsFlooredAtTwoHeartbeatIntervals()
    {
        RaftConfiguration cfg = new()
        {
            HeartbeatInterval = TimeSpan.FromMilliseconds(1500),
            StartElectionTimeout = 2000,
        };
        Assert.Equal(TimeSpan.FromMilliseconds(3000), cfg.CheckQuorumWindow);
    }

    [Fact]
    public void CheckQuorumWindow_ExplicitMultiplier_IsHeartbeatTimesMultiplier()
    {
        RaftConfiguration cfg = new()
        {
            HeartbeatInterval = TimeSpan.FromMilliseconds(500),
            CheckQuorumIntervalMultiplier = 4,
            StartElectionTimeout = 2000,
        };
        Assert.Equal(TimeSpan.FromMilliseconds(2000), cfg.CheckQuorumWindow);
        cfg.Validate();
    }

    [Fact]
    public void Validate_CheckQuorumWindowAboveStartElectionTimeout_Throws()
    {
        // 500 ms × 8 = 4 s: the old shipped shape, equal to the election-timeout CEILING. An
        // isolated leader would outlive the followers' election timeout — the two-leader window.
        RaftConfiguration cfg = new()
        {
            HeartbeatInterval = TimeSpan.FromMilliseconds(500),
            CheckQuorumIntervalMultiplier = 8,
            StartElectionTimeout = 2000,
            EndElectionTimeout = 4000,
        };
        RaftException ex = Assert.Throws<RaftException>(cfg.Validate);
        Assert.Contains("CheckQuorumIntervalMultiplier", ex.Message);
        Assert.Contains("StartElectionTimeout", ex.Message);
    }

    [Fact]
    public void Validate_CheckQuorumWindowAboveStartElectionTimeout_AllowedWhenCheckQuorumOff()
    {
        RaftConfiguration cfg = new()
        {
            EnableCheckQuorum = false,
            HeartbeatInterval = TimeSpan.FromMilliseconds(500),
            CheckQuorumIntervalMultiplier = 8,
            StartElectionTimeout = 2000,
        };
        cfg.Validate();
    }

    [Fact]
    public void Validate_CheckQuorumMultiplierOfOne_Throws()
    {
        RaftConfiguration cfg = new() { CheckQuorumIntervalMultiplier = 1 };
        RaftException ex = Assert.Throws<RaftException>(cfg.Validate);
        Assert.Contains("at least 2", ex.Message);
    }

    [Fact]
    public void Validate_NegativeCheckQuorumMultiplier_Throws()
    {
        RaftConfiguration cfg = new() { CheckQuorumIntervalMultiplier = -1 };
        RaftException ex = Assert.Throws<RaftException>(cfg.Validate);
        Assert.Contains("must not be negative", ex.Message);
    }

    // ── SnapshotChunkAckTimeout must be positive ──────────────────────────────

    [Fact]
    public void Validate_NonPositiveSnapshotChunkAckTimeout_Throws()
    {
        RaftConfiguration cfg = new() { SnapshotChunkAckTimeout = TimeSpan.Zero };
        RaftException ex = Assert.Throws<RaftException>(cfg.Validate);
        Assert.Contains("SnapshotChunkAckTimeout", ex.Message);
    }

    // ── PlaceholderVoters must name other endpoints ───────────────────────────

    [Fact]
    public void Validate_PlaceholderVotersThatNameOtherEndpoints_DoesNotThrow()
    {
        RaftConfiguration cfg = new()
        {
            Host = "localhost",
            Port = 9000,
            PlaceholderVoters = ["embedded-witness-1:0", "embedded-witness-2:0"],
        };
        cfg.Validate();
    }

    [Fact]
    public void Validate_NullPlaceholderVoters_Throws()
    {
        RaftConfiguration cfg = new() { PlaceholderVoters = null! };
        RaftException ex = Assert.Throws<RaftException>(cfg.Validate);
        Assert.Contains("PlaceholderVoters", ex.Message);
    }

    [Theory]
    [InlineData("")]
    [InlineData("   ")]
    public void Validate_BlankPlaceholderVoter_Throws(string entry)
    {
        RaftConfiguration cfg = new() { PlaceholderVoters = ["embedded-witness-1:0", entry] };
        RaftException ex = Assert.Throws<RaftException>(cfg.Validate);
        Assert.Contains("blank entry", ex.Message);
    }

    [Fact]
    public void Validate_PlaceholderVotersThatNameTheLocalEndpoint_Throws()
    {
        // A node that declares itself a placeholder would not count itself as a holder of data,
        // and every removal check on it would then give the wrong answer.
        RaftConfiguration cfg = new()
        {
            Host = "localhost",
            Port = 9000,
            PlaceholderVoters = ["embedded-witness-1:0", "localhost:9000"],
        };
        RaftException ex = Assert.Throws<RaftException>(cfg.Validate);
        Assert.Contains("'localhost:9000'", ex.Message);
    }
}
