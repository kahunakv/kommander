using Kommander;
using Kommander.Consensus;
using Kommander.Data;
using Kommander.Gossip;
using Kommander.Scheduling;
using Kommander.System;
using Kommander.Time;
using Kommander.WAL.Data;
using Microsoft.Extensions.Logging.Abstractions;

namespace Kommander.Tests.Scheduling;

/// <summary>
/// The apply drains accept an absent id as compacted only on a checkpoint floor read before the
/// range read that found it absent.
///
/// <para>A follower that missed a range of the log can store a checkpoint row above the gap. The
/// log withholds the floor until the gap is backfilled, and then writes the backfilled rows and the
/// raised floor in one atomic step. When that step lands between the drain's range read and its
/// floor read, the floor read covers ids that the range read did not see. A drain that trusted it
/// advanced the applied cursor over committed entries that it never delivered, and nothing
/// delivered them later. The fake log here lands the backfill at the first floor read, which puts
/// it exactly in that window.</para>
/// </summary>
public class TestDrainFloorReadOrder
{
    [Fact]
    public async Task CommittedDrain_BackfillLandingBeforeTheFloorRead_DeliversTheBackfilledEntries()
    {
        LandingWal wal = new();
        wal.Present(Committed(1), Checkpoint(2), Committed(3), Committed(4));
        wal.Floor = 2;

        // 5..9 are missing; the checkpoint at 10 landed over the gap and did not raise the floor.
        wal.Present(Checkpoint(10), Committed(11), Committed(12));
        wal.LandAtFirstFloorRead([Committed(5), Committed(6), Committed(7), Committed(8), Committed(9), Checkpoint(10)], floor: 10);

        (LogApplicator applier, RecordingHost host, RaftPartitionCoreState state) = Build(wal, lastApplied: 4);

        Assert.True(await applier.DrainCommittedAppliesAsync(12, trustReadableBound: false));

        Assert.Equal([5L, 6L, 7L, 8L, 9L, 11L, 12L], host.Delivered);
        Assert.Equal(12, state.LastAppliedIndex);
    }

    [Fact]
    public async Task CommittedDrain_TailLandingBeforeTheFloorRead_DeliversTheTail()
    {
        LandingWal wal = new();
        wal.Present(Committed(1), Checkpoint(2), Committed(3), Committed(4));
        wal.Floor = 2;

        // Nothing above 4 is readable when the drain reads the range; the floor read then sees the
        // floor that the batch carrying 5..9 raised.
        wal.LandAtFirstFloorRead([Committed(5), Committed(6), Committed(7), Committed(8), Checkpoint(9)], floor: 9);

        (LogApplicator applier, RecordingHost host, RaftPartitionCoreState state) = Build(wal, lastApplied: 4);

        Assert.True(await applier.DrainCommittedAppliesAsync(9, trustReadableBound: false));

        Assert.Equal([5L, 6L, 7L, 8L], host.Delivered);
        Assert.Equal(9, state.LastAppliedIndex);
    }

    [Fact]
    public async Task CommittedDrain_GapUnderAFloorReadBeforeTheRange_IsAcceptedAsCompacted()
    {
        // 5..9 were compacted under the checkpoint at 10 before the drain started.
        LandingWal wal = new();
        wal.Present(Committed(1), Committed(2), Committed(3), Committed(4), Checkpoint(10), Committed(11), Committed(12));
        wal.Floor = 10;

        (LogApplicator applier, RecordingHost host, RaftPartitionCoreState state) = Build(wal, lastApplied: 4);

        Assert.True(await applier.DrainCommittedAppliesAsync(12, trustReadableBound: false));

        Assert.Equal([11L, 12L], host.Delivered);
        Assert.Equal(12, state.LastAppliedIndex);

        // One floor read, then one range read under it to confirm the gap.
        Assert.Equal(1, wal.FloorReads);
        Assert.Equal(2, wal.RangeReads);
    }

    [Fact]
    public async Task CommittedDrain_GapAboveTheFloor_StillWithholds()
    {
        LandingWal wal = new();
        wal.Present(Committed(1), Checkpoint(2), Committed(3), Committed(4), Checkpoint(10), Committed(11));
        wal.Floor = 2;

        (LogApplicator applier, RecordingHost host, RaftPartitionCoreState state) = Build(wal, lastApplied: 4);

        Assert.False(await applier.DrainCommittedAppliesAsync(11, trustReadableBound: false));

        Assert.Empty(host.Delivered);
        Assert.Equal(4, state.LastAppliedIndex);
    }

    [Fact]
    public async Task InheritedDrain_BackfillLandingBeforeTheFloorRead_DeliversTheBackfilledEntries()
    {
        LandingWal wal = new();
        wal.Present(Committed(1), Checkpoint(2), Committed(3), Committed(4));
        wal.Floor = 2;
        wal.Present(Checkpoint(10), Committed(11), Committed(12));
        wal.LandAtFirstFloorRead([Committed(5), Committed(6), Committed(7), Committed(8), Committed(9), Checkpoint(10)], floor: 10);

        (LogApplicator applier, RecordingHost host, RaftPartitionCoreState state) = Build(wal, lastApplied: 4);

        Assert.Equal(InheritedDrainStatus.Covered, await applier.DrainInheritedAppliesAsync(5, 12));

        Assert.Equal([5L, 6L, 7L, 8L, 9L, 11L, 12L], host.Delivered);
        Assert.Equal(12, state.LastAppliedIndex);
    }

    [Fact]
    public async Task InheritedDrain_TailLandingBeforeTheFloorRead_DeliversTheTail()
    {
        LandingWal wal = new();
        wal.Present(Committed(1), Checkpoint(2), Committed(3), Committed(4));
        wal.Floor = 2;
        wal.LandAtFirstFloorRead([Committed(5), Committed(6), Committed(7), Committed(8), Checkpoint(9)], floor: 9);

        (LogApplicator applier, RecordingHost host, RaftPartitionCoreState state) = Build(wal, lastApplied: 4);

        Assert.Equal(InheritedDrainStatus.Covered, await applier.DrainInheritedAppliesAsync(5, 9));

        Assert.Equal([5L, 6L, 7L, 8L], host.Delivered);
        Assert.Equal(9, state.LastAppliedIndex);
    }

    // ── helpers ──────────────────────────────────────────────────────────────

    private static RaftLog Committed(long id) =>
        new() { Id = id, Term = 1, LogType = "test", Type = RaftLogType.Committed };

    private static RaftLog Checkpoint(long id) =>
        new() { Id = id, Term = 1, LogType = "test", Type = RaftLogType.CommittedCheckpoint };

    private static (LogApplicator, RecordingHost, RaftPartitionCoreState) Build(LandingWal wal, long lastApplied)
    {
        RecordingHost host = new();
        RaftPartitionCoreState state = new() { LastAppliedIndex = lastApplied, CurrentTerm = 2 };
        ProposalRegistry proposals = new(host, state, NullLogger<IRaft>.Instance, static (_, _, _) => { });
        ReadIndexCoordinator readIndex = new(host, state, new NoopSink(), NullLogger<IRaft>.Instance, static _ => Task.CompletedTask);

        return (new LogApplicator(host, wal, state, proposals, readIndex, NullLogger<IRaft>.Instance), host, state);
    }

    // ── stubs ────────────────────────────────────────────────────────────────

    /// <summary>
    /// A log that can land one batch of rows, with the floor it raises, at the first floor read:
    /// after the drain's range read and before the floor read returns.
    /// </summary>
    private sealed class LandingWal : IRaftWalFacade
    {
        private readonly SortedDictionary<long, RaftLog> entries = [];

        private List<RaftLog>? landing;

        private long landingFloor;

        public long Floor { get; set; } = -1;

        public int FloorReads { get; private set; }

        public int RangeReads { get; private set; }

        public void Present(params RaftLog[] logs)
        {
            foreach (RaftLog log in logs)
                entries[log.Id] = log;
        }

        public void LandAtFirstFloorRead(List<RaftLog> logs, long floor)
        {
            landing = logs;
            landingFloor = floor;
        }

        public ValueTask<long> GetLastCheckpointAsync()
        {
            FloorReads++;

            if (landing is not null)
            {
                Present([.. landing]);
                Floor = Math.Max(Floor, landingFloor);
                landing = null;
            }

            return ValueTask.FromResult(Floor);
        }

        public ValueTask<List<RaftLog>> GetRangeAllTypesAsync(long start, int max)
        {
            RangeReads++;
            return ValueTask.FromResult(entries.Values.Where(l => l.Id >= start).Take(max).ToList());
        }

        public long GetCommitIndex() => entries.Count > 0 ? entries.Keys.Max() : 0;

        public ValueTask<List<RaftLog>> GetRangeAsync(long start, int max) =>
            ValueTask.FromResult(entries.Values
                .Where(l => l.Id >= start && l.Type is RaftLogType.Committed or RaftLogType.CommittedCheckpoint).Take(max).ToList());

        public WALWriteOperation? EnqueueProposeOrCommit(List<RaftLog>? logs, HLCTimestamp t = default, string? ep = null, long term = -1) =>
            throw new NotSupportedException("The drains only read the log.");

        public ValueTask<IReadOnlyList<RaftLog>> LoadRestoreLogsAsync() => ValueTask.FromResult<IReadOnlyList<RaftLog>>([]);
        public ValueTask CompleteRestoreAsync(IReadOnlyList<RaftLog> logs) => ValueTask.CompletedTask;
        public ValueTask<long> GetMaxLogAsync() => ValueTask.FromResult(GetCommitIndex());
        public ValueTask<long> TruncateLogsAfterAsync(long afterLogId) => ValueTask.FromResult(afterLogId);
        public ValueTask<long> GetCurrentTermAsync() => ValueTask.FromResult(1L);
        public ValueTask<long> GetAnyTermAtAsync(long logIndex) => ValueTask.FromResult(1L);

        public WALWriteOperation EnqueuePropose(long term, List<RaftLog> logs, HLCTimestamp ts, bool autoCommit) =>
            throw new NotSupportedException("The drains only read the log.");
        public WALWriteOperation EnqueueCommit(List<RaftLog> logs) => throw new NotSupportedException("The drains only read the log.");
        public WALWriteOperation EnqueueRollback(List<RaftLog> logs) => throw new NotSupportedException("The drains only read the log.");
        public void NotifyCommitted() { }
    }

    /// <summary>Records every entry the drains deliver to the consumer, in order.</summary>
    private sealed class RecordingHost : IRaftPartitionHost
    {
        private readonly RaftConfiguration configuration = new()
        {
            Host = "node", Port = 8001, InitialPartitions = 1,
            StartElectionTimeout = 100000, EndElectionTimeout = 200000,
        };

        public List<long> Delivered { get; } = [];

        public int PartitionId => 1;
        public string Leader { get; set; } = "";
        public string LocalEndpoint => "node:8001";
        public int LocalNodeId => 1;
        public ClusterMemberRole LocalRole => ClusterMemberRole.Voter;
        public bool IsVoter(string endpoint) => true;
        public RaftConfiguration Configuration => configuration;
        public HybridLogicalClock HybridLogicalClock { get; } = new();
        public IReadOnlyList<RaftNode> Nodes => [];
        public MemberLivenessState GetNodeLiveness(string endpoint) => MemberLivenessState.Alive;

        public HLCTimestamp GetLastNodeActivity(string e, int p) => HLCTimestamp.Zero;
        public void UpdateLastNodeActivity(string e, int p, HLCTimestamp t) { }
        public void EnqueueResponse(string e, RaftResponderRequest r) { }
        public Task InvokeLeaderChanged(int p, string l) => Task.CompletedTask;

        public Task<bool> InvokeReplicationReceived(int p, RaftLog l)
        {
            Delivered.Add(l.Id);
            return Task.FromResult(true);
        }

        public Task<bool> InvokeSystemReplicationReceived(int p, RaftLog l) => Task.FromResult(true);
        public void InvokeReplicationError(int p, RaftLog l) { }

        public IRaftStateMachineTransfer? StateMachineTransfer => null;
        public IRaftSystemStateTransfer? SystemStateTransfer => null;

        public Task<SnapshotResponse> SendInstallSnapshotAsync(RaftNode node, SnapshotRequest request, CancellationToken ct) =>
            Task.FromResult(new SnapshotResponse(false));
    }

    private sealed class NoopSink : IRaftOperationReplySink
    {
        public void TryComplete(ulong correlationId, RaftResponse response) { }
    }
}
