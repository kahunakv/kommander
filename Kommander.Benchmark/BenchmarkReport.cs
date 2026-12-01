using System.Globalization;
using System.Text;
using System.Text.Json;
using System.Text.Json.Serialization;
using Kommander.Diagnostics;

namespace Kommander.Benchmark;

/// <summary>The run context: what was measured, on what.</summary>
public sealed record RunConfig(
    int Nodes,
    int Partitions,
    string Transport,
    string Storage,
    bool SyncWrites,
    string? WalDir,
    int PayloadBytes,
    int BatchSize,
    int Concurrency,
    double WarmupSeconds,
    double WindowSeconds,
    int Seed,
    bool? FanOutBeforeLocalWrite = null,
    IReadOnlyList<string>? Overrides = null,
    int ApplyCostMicros = 0,
    string? ApplyOn = null,
    double SimSyncMs = 0);

/// <summary>The machine and build the run used.</summary>
public sealed record HostInfo(int Cores, string Os, string Arch, string Framework, string KommanderVersion, bool ServerGc);

/// <summary>Per-call round latency over the window, in milliseconds.</summary>
public sealed record LatencyStats(double MeanMs, double P50Ms, double P90Ms, double P99Ms, double P999Ms, double MaxMs);

/// <summary>
/// Replication traffic per proposal. Frames and bytes are per follower (averaged over the
/// followers); acks are totals per proposal. Log bytes leave out framing (see
/// <see cref="CountingCommunication"/>).
/// </summary>
public sealed record TrafficStats(
    double FramesPerProposalPerFollower,
    double EntriesPerFrame,
    double LogBytesPerProposalPerFollower,
    double AcksPerProposal,
    double HeartbeatsPerSecond);

/// <summary>
/// CPU and allocation of the whole process (all nodes) over the window. Process cores is CPU time
/// divided by window time.
/// </summary>
public sealed record CostStats(
    double ProcessCores,
    double CpuMicrosPerEntry,
    double AllocBytesPerEntry,
    double GcPauseFraction,
    int Gen0,
    int Gen1,
    int Gen2);

/// <summary>
/// What the WAL write schedulers did over the window, summed over all nodes and divided by the
/// proposals of the window. It tells how the syncs were shared: one synced write per proposal means
/// every proposal paid a sync of its own, and with several partitions a low figure means the
/// partitions rode the same syncs.
/// </summary>
/// <param name="WritesPerProposal">Engine write calls, synced or not.</param>
/// <param name="SyncedWritesPerProposal">Engine write calls that paid a sync.</param>
/// <param name="PartitionsPerWrite">Partitions carried by one engine write, on average.</param>
/// <param name="MarkerBatchesHeldPerProposal">Lazy commit-marker batches held back behind another partition's sync.</param>
/// <param name="ReturnGathersPerProposal">Times a worker held a batch for a write in progress or for partitions expected back.</param>
/// <param name="ReturnsAwaited">Times a partition was expected back after a synced write.</param>
/// <param name="ReturnsMissed">Times an expected partition did not come inside the window.</param>
/// <param name="GatherHandoffs">Times a worker gave its partitions to the gathering worker.</param>
/// <param name="DeviceSyncsPerProposal">
/// With <c>--sim-sync-ms</c>: syncs the simulated devices ran, summed over the nodes. Calls that
/// queue on a device together share one of them, so this is the real sync count. 0 otherwise.
/// </param>
public sealed record WalSchedulerStats(
    double WritesPerProposal,
    double SyncedWritesPerProposal,
    double PartitionsPerWrite,
    double MarkerBatchesHeldPerProposal,
    double ReturnGathersPerProposal,
    long ReturnsAwaited,
    long ReturnsMissed,
    long GatherHandoffs,
    double DeviceSyncsPerProposal = 0);

/// <summary>One benchmark arm's result: one JSON line.</summary>
public sealed record BenchmarkResult(
    string Kind,
    string? Label,
    DateTime Utc,
    HostInfo Host,
    RunConfig Config,
    double EntriesPerSecond,
    double ProposalsPerSecond,
    long CommittedEntries,
    long Calls,
    long Failed,
    Dictionary<string, long> FailedByStatus,
    LatencyStats Round,
    TrafficStats Traffic,
    CostStats Cost,
    InstrumentationSnapshot? WalPhases,
    Dictionary<string, StageStats>? Stages,
    Dictionary<string, int> LeadersPerNode,
    WalSchedulerStats? WalScheduler = null);

/// <summary>A fitted per-proposal cost model: round = a + b·n over the batch-size arms of one group.</summary>
public sealed record FitResult(
    string Kind,
    string Group,
    int Points,
    double FixedMs,
    double PerEntryMicros,
    double RSquared,
    List<FitArm> Arms);

/// <summary>One batch-size arm inside a fit.</summary>
public sealed record FitArm(int BatchSize, double RoundMeanMs, double EntriesPerSecond);

/// <summary>
/// Renders results as a human summary and as JSON lines, and fits a + b·n over a JSON-lines file.
/// </summary>
public static class BenchmarkReport
{
    public static readonly JsonSerializerOptions Json = new()
    {
        PropertyNamingPolicy = JsonNamingPolicy.CamelCase,
        Converters = { new JsonStringEnumConverter() },
    };

    public static string ToJsonLine(object value) => JsonSerializer.Serialize(value, Json);

    public static string Summary(BenchmarkResult r)
    {
        StringBuilder sb = new();
        RunConfig c = r.Config;

        sb.AppendLine("Kommander.Benchmark");
        sb.AppendLine(Inv($"  nodes={c.Nodes} partitions={c.Partitions} transport={c.Transport} storage={c.Storage} sync={c.SyncWrites} payload={c.PayloadBytes}B batch={c.BatchSize} concurrency={c.Concurrency}{FanOutSuffix(c)}"));
        sb.AppendLine(Inv($"  warmup={c.WarmupSeconds:0.#}s window={c.WindowSeconds:0.#}s host={r.Host.Cores} cores {r.Host.Os} {r.Host.Arch} {r.Host.Framework} kommander={r.Host.KommanderVersion}"));
        sb.AppendLine();
        sb.AppendLine(Inv($"  Throughput : {r.EntriesPerSecond:N0} entries/s   ({r.ProposalsPerSecond:N0} proposals/s)"));
        sb.AppendLine(Inv($"  Round      : mean={r.Round.MeanMs:0.000}ms p50={r.Round.P50Ms:0.000} p90={r.Round.P90Ms:0.000} p99={r.Round.P99Ms:0.000} p99.9={r.Round.P999Ms:0.000} max={r.Round.MaxMs:0.000}"));
        sb.AppendLine(Inv($"  Committed  : {r.CommittedEntries:N0} entries in {r.Calls:N0} calls   Failed: {r.Failed}"));
        sb.AppendLine(Inv($"  Traffic    : {r.Traffic.FramesPerProposalPerFollower:0.00} frames/proposal/follower, {r.Traffic.EntriesPerFrame:0.0} entries/frame, {r.Traffic.LogBytesPerProposalPerFollower:N0} log B/proposal/follower, {r.Traffic.AcksPerProposal:0.00} acks/proposal"));
        sb.AppendLine(Inv($"  Cost       : {r.Cost.ProcessCores:0.00} cores, {r.Cost.CpuMicrosPerEntry:0.0} µs CPU/entry, {r.Cost.AllocBytesPerEntry:N0} B alloc/entry, GC pause {r.Cost.GcPauseFraction:P1} (gen0 {r.Cost.Gen0}, gen1 {r.Cost.Gen1}, gen2 {r.Cost.Gen2})"));

        if (r.WalScheduler is { } wal)
        {
            sb.AppendLine(Inv($"  WAL        : {wal.WritesPerProposal:0.00} engine writes/proposal ({wal.SyncedWritesPerProposal:0.00} synced), {wal.PartitionsPerWrite:0.00} partitions/write, {wal.MarkerBatchesHeldPerProposal:0.00} marker batches held/proposal"));
            if (c.SimSyncMs > 0)
                sb.AppendLine(Inv($"  WAL device : {wal.DeviceSyncsPerProposal:0.000} device syncs/proposal over {c.Nodes} nodes ({wal.DeviceSyncsPerProposal / c.Nodes:0.000} per node)"));
            sb.AppendLine(Inv($"  WAL gather : {wal.ReturnGathersPerProposal:0.00} holds/proposal, {wal.ReturnsAwaited:N0} returns awaited, {wal.ReturnsMissed:N0} missed, {wal.GatherHandoffs:N0} handed over"));
        }

        if (r.Stages is { Count: > 0 } stages)
        {
            sb.AppendLine();
            sb.AppendLine("  Round stages (raft.round.stage_ms; leader chain in order, then its split):");
            string resume = RoundStageInstrumentation.StageName(RoundStage.LeaderResume);
            string[] resumeHalves =
            [
                RoundStageInstrumentation.StageName(RoundStage.LeaderResumeFetch),
                RoundStageInstrumentation.StageName(RoundStage.LeaderResumeHop),
            ];

            foreach (string name in RoundStageInstrumentation.AllStageNames)
            {
                // The halves of leader.resume are listed under it, not at the end where the enum has them.
                // The WAL gaps are not round stages; they get their own block below.
                if (resumeHalves.Contains(name) || GapStages.Contains(name))
                    continue;

                AppendStage(sb, stages, name, name);

                if (name == resume)
                {
                    foreach (string half in resumeHalves)
                        AppendStage(sb, stages, half, "  " + half);
                }
            }

            // The stages in series differ by path. With the fan-out ahead of the leader's own write
            // (the default, and only when there is a voter peer to send to), that write runs beside
            // the replication and is not part of the series. A single-voter partition, or the option
            // off, writes first; a single voter also records no replication stage.
            bool fanOutFirst = c.Nodes > 1 && c.FanOutBeforeLocalWrite != false;
            string[] chain = fanOutFirst
                ? ["leader.queue", "leader.propose", "leader.fanout", "leader.replication", resume]
                : ["leader.queue", "leader.propose", "leader.wal", "leader.wal_completion", "leader.fanout", "leader.replication", resume];

            double chainSum = chain.Sum(n => stages.TryGetValue(n, out StageStats? s) ? s.MeanMs : 0);
            if (stages.TryGetValue("leader.round", out StageStats? round))
                sb.AppendLine(Inv($"    leader chain sum {chainSum:0.000} ms of round {round.MeanMs:0.000} ms (rest: gateway and waiter registration)"));

            if (GapStages.Any(stages.ContainsKey))
            {
                sb.AppendLine();
                sb.AppendLine("  WAL gaps to the partition's next sync work (ms; return_gap < 0 = queued before the write ended):");

                foreach (string name in GapStages)
                {
                    if (stages.TryGetValue(name, out StageStats? s))
                        sb.AppendLine(Inv($"    {name,-24} n={s.Count,9:N0}  p10={s.P10Ms,8:0.000}  p50={s.P50Ms,8:0.000}  p90={s.P90Ms,8:0.000}  p99={s.P99Ms,8:0.000}"));
                }
            }
        }

        return sb.ToString();
    }

    /// <summary>The WAL gap stages (<see cref="RoundStage.WalLeaderMarkerGap"/> and the three after it), in enum order.</summary>
    private static readonly string[] GapStages =
    [
        RoundStageInstrumentation.StageName(RoundStage.WalLeaderMarkerGap),
        RoundStageInstrumentation.StageName(RoundStage.WalFollowerMarkerGap),
        RoundStageInstrumentation.StageName(RoundStage.WalLeaderReturnGap),
        RoundStageInstrumentation.StageName(RoundStage.WalFollowerReturnGap),
    ];

    private static void AppendStage(StringBuilder sb, Dictionary<string, StageStats> stages, string name, string shown)
    {
        if (stages.TryGetValue(name, out StageStats? s))
            sb.AppendLine(Inv($"    {shown,-24} n={s.Count,9:N0}  mean={s.MeanMs,8:0.000}  p50={s.P50Ms,8:0.000}  p99={s.P99Ms,8:0.000} ms"));
    }

    /// <summary>
    /// Reads a JSON-lines file of <see cref="BenchmarkResult"/>s and fits round = a + b·n (least
    /// squares on the per-arm round means) for each group of arms that differ only in batch size.
    /// </summary>
    public static List<FitResult> Fit(string path)
    {
        List<BenchmarkResult> results = [];

        foreach (string line in File.ReadLines(path))
        {
            if (string.IsNullOrWhiteSpace(line) || !line.Contains("\"kind\":\"result\"", StringComparison.Ordinal))
                continue;

            BenchmarkResult? result = JsonSerializer.Deserialize<BenchmarkResult>(line, Json);
            if (result is not null)
                results.Add(result);
        }

        List<FitResult> fits = [];

        foreach (IGrouping<string, BenchmarkResult> group in results.GroupBy(GroupKey).OrderBy(g => g.Key, StringComparer.Ordinal))
        {
            // The latest run of each batch size wins, so a re-run arm replaces its earlier line.
            List<BenchmarkResult> arms = [.. group.GroupBy(r => r.Config.BatchSize).Select(g => g.OrderBy(r => r.Utc).Last()).OrderBy(r => r.Config.BatchSize)];
            if (arms.Count < 2)
                continue;

            double[] x = [.. arms.Select(r => (double)r.Config.BatchSize)];
            double[] y = [.. arms.Select(r => r.Round.MeanMs)];
            (double a, double b, double r2) = LeastSquares(x, y);

            fits.Add(new(
                "fit",
                group.Key,
                arms.Count,
                a,
                b * 1000.0,
                r2,
                [.. arms.Select(r => new FitArm(r.Config.BatchSize, r.Round.MeanMs, r.EntriesPerSecond))]));
        }

        return fits;
    }

    public static string FitSummary(FitResult f)
    {
        StringBuilder sb = new();
        sb.AppendLine(Inv($"{f.Group}"));
        sb.AppendLine(Inv($"  round ≈ {f.FixedMs:0.000} ms + {f.PerEntryMicros:0.00} µs × n   (R² {f.RSquared:0.000}, {f.Points} arms)"));
        foreach (FitArm arm in f.Arms)
            sb.AppendLine(Inv($"    n={arm.BatchSize,4}  round={arm.RoundMeanMs,8:0.000} ms  {arm.EntriesPerSecond,10:N0} entries/s"));
        return sb.ToString();
    }

    private static string GroupKey(BenchmarkResult r)
    {
        RunConfig c = r.Config;
        return Inv($"label={r.Label ?? "-"} transport={c.Transport} storage={c.Storage} sync={c.SyncWrites} nodes={c.Nodes} partitions={c.Partitions} payload={c.PayloadBytes}B concurrency={c.Concurrency}{FanOutSuffix(c)}");
    }

    /// <summary>Marks the arms run with the serial fan-out; results written before the option existed carry null.</summary>
    private static string FanOutSuffix(RunConfig c) =>
        (c.FanOutBeforeLocalWrite == false ? " fanout=after-local-write" : "")
        + (c.ApplyCostMicros > 0 ? Inv($" apply={c.ApplyCostMicros}us") + (c.ApplyOn == "followers" ? "@followers" : "") : "")
        + (c.SimSyncMs > 0 ? Inv($" sim-sync={c.SimSyncMs:0.###}ms") : "")
        + (c.Overrides is { Count: > 0 } o ? " set=" + string.Join(',', o) : "");

    private static (double A, double B, double R2) LeastSquares(double[] x, double[] y)
    {
        int n = x.Length;
        double meanX = x.Average();
        double meanY = y.Average();

        double sxx = 0, sxy = 0, syy = 0;
        for (int i = 0; i < n; i++)
        {
            sxx += (x[i] - meanX) * (x[i] - meanX);
            sxy += (x[i] - meanX) * (y[i] - meanY);
            syy += (y[i] - meanY) * (y[i] - meanY);
        }

        double b = sxx > 0 ? sxy / sxx : 0;
        double a = meanY - b * meanX;
        double r2 = syy > 0 ? sxy * sxy / (sxx * syy) : 1;
        return (a, b, r2);
    }

    private static string Inv(FormattableString s) => s.ToString(CultureInfo.InvariantCulture);
}
