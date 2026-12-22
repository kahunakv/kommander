using System.Collections.Concurrent;
using System.Text.Json;
using Kommander.Data;
using Kommander.Gossip;
using Kommander.System;
using Kommander.Time;
using Microsoft.Extensions.Logging.Abstractions;

namespace Kommander.Tests.LoadReports;

/// <summary>
/// The leader balancer and a node whose clock keeps it from leading.
///
/// <para>Such a node gave up its leaderships, so by count it is the coldest node and the first choice of
/// every pass. A move to it cannot succeed: its peers refuse its vote requests.</para>
/// </summary>
public sealed class TestLeaderBalancerClockExclusion
{
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task Pass_SendsNoLeadershipToANodeWhoseClockForbidsIt(bool forbidden)
    {
        LoadReportStore reports = new();
        HLCTimestamp now = new(0, 1_767_225_600_000, 0);

        foreach (NodeLoadReport report in new[] { Report("a:1", now, 1, 2, 3, 4, 5, 6), Report("b:1", now), Report("c:1", now) })
            reports.Apply(new RaftSystemRequest(report));

        ClusterMembership membership = new()
        {
            MembershipVersion = 1,
            Members = [Voter("a:1"), Voter("b:1"), Voter("c:1")],
        };

        RaftPartitionMap map = new()
        {
            MapVersion = 1,
            Partitions = Enumerable.Range(1, 6)
                .Select(id => new RaftPartitionRange { PartitionId = id, State = RaftPartitionState.Active })
                .ToList(),
        };

        ConcurrentDictionary<string, string> system = new();
        system[RaftSystemConfigKeys.Partitions] = JsonSerializer.Serialize(map, SystemJsonContext.Default.RaftPartitionMap);

        List<string> targets = [];

        LeaderBalancer balancer = new(
            reports,
            () => "a:1",
            () => membership,
            () => now,
            () => 1,
            system,
            (_, suggestion) => targets.Add(suggestion.TargetEndpoint),
            new LivenessTable(),
            endpoint => forbidden && endpoint == "b:1",
            new RaftConfiguration
            {
                Host = "a",
                Port = 1,
                EnableLeaderBalancer = true,
                CountDeadband = 0,
                MinLeaderStabilityMs = 0,
                MaxMovesPerPass = 8,
                MaxConcurrentTransfers = 8,
                LeaderBalancerReportTtl = TimeSpan.FromHours(1),
            },
            "a:1",
            NullLogger<IRaft>.Instance);

        await balancer.RunPassAsync(CancellationToken.None);

        Assert.Contains("c:1", targets);
        Assert.Equal(!forbidden, targets.Contains("b:1"));

        // The report about slow disks stays about slow disks.
        Assert.Empty(balancer.SlowNodesForTest);
    }

    private static ClusterMember Voter(string endpoint) => new() { Endpoint = endpoint, Role = ClusterMemberRole.Voter };

    private static NodeLoadReport Report(string endpoint, HLCTimestamp time, params int[] leads) =>
        new()
        {
            Endpoint = endpoint,
            ReportVersion = 1,
            Time = time,
            Leaderships = leads
                .Select(id => new PartitionLoad { PartitionId = id, Load = 1.0, LeaderSinceMs = 60_000 })
                .ToList(),
        };
}
