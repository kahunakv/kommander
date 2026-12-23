using Kommander.Data;

namespace Kommander.WAL;

/// <summary>
/// Decides how far a store may raise its persisted last checkpoint, from one ascending walk over the
/// rows above the current one. The three stores share it so that they cannot disagree about what a
/// last checkpoint certifies.
///
/// <para><b>What the last checkpoint certifies.</b> The restore jumps the commit index to it, the
/// apply drains accept an absent id below it as compacted, and compaction deletes rows below it. All
/// of them read it as "this node holds the whole prefix as committed, or compacted it". So every id
/// below it must be present <b>and resolved</b> (committed or rolled back). Presence alone is not
/// enough: a follower that lost the commit marker of row 4 holds that row as <c>Proposed</c>, and a
/// checkpoint at 5 raised over it made the next restart publish commit index 5, skip row 4 in the
/// replay, and never ask the leader for it. The application of that node lost a committed entry for
/// good, and the node could still win an election.</para>
///
/// <para><b>Why the answer is the highest certified checkpoint and not yes or no.</b> An application
/// that commits its proposals in two phases has a prepared row in flight below almost every
/// checkpoint. A rule that only accepted or refused the newest checkpoint would then refuse every
/// one, and compaction would stop. An earlier checkpoint that was refused for the same reason is
/// certified by the time a later one lands, so the last checkpoint follows one checkpoint behind.</para>
///
/// <para>Feed the rows in ascending id order from the id after the current last checkpoint, until
/// <see cref="Visit"/> answers false or the rows end. A store that already knows that a run of rows is
/// present and resolved passes the run with <see cref="PassProvenRows"/> instead of a read.</para>
/// </summary>
internal struct CheckpointPrefixScan
{
    private readonly long certifiedThrough;

    /// <param name="currentCheckpoint">The persisted last checkpoint, or -1 when there is none.</param>
    /// <param name="certifiedThrough">
    /// Highest id that the Raft layer certified as committed whatever the stored type says (see
    /// <see cref="IWAL.CertifyResolvedThrough"/>). Such an id still has to be present.
    /// </param>
    public CheckpointPrefixScan(long currentCheckpoint, long certifiedThrough)
    {
        this.certifiedThrough = certifiedThrough;
        NextId = Math.Max(currentCheckpoint, 0) + 1;
    }

    /// <summary>The id the walk expects next. After a refusal, the id that stopped it.</summary>
    public long NextId { get; private set; }

    /// <summary>The highest checkpoint row with a fully resolved prefix, or -1 when the walk met none.</summary>
    public long HighestCertified { get; private set; } = -1;

    /// <summary>True when the walk stopped at a row that is present but not resolved.</summary>
    public bool StoppedAtUnresolved { get; private set; }

    /// <summary>
    /// Takes the next row. Returns false when the row ends the certified prefix: the expected id is
    /// absent, or the row is not resolved. An id below the expected one is ignored.
    /// </summary>
    public bool Visit(long id, RaftLogType type)
    {
        if (id < NextId)
            return true;

        if (id > NextId)
            return false;

        if (IsUnresolved(type) && id > certifiedThrough)
        {
            StoppedAtUnresolved = true;
            return false;
        }

        if (type == RaftLogType.CommittedCheckpoint)
            HighestCertified = id;

        NextId++;
        return true;
    }

    /// <summary>
    /// Passes every id from <see cref="NextId"/> through <paramref name="lastId"/>, which the caller
    /// proved present and resolved, as <see cref="Visit"/> would pass them one by one.
    /// <paramref name="highestCheckpoint"/> is the highest checkpoint row among them, or any value below
    /// <see cref="NextId"/> when there is none. It must not be above <paramref name="lastId"/>.
    /// </summary>
    public void PassProvenRows(long lastId, long highestCheckpoint)
    {
        if (lastId < NextId)
            return;

        if (highestCheckpoint >= NextId)
            HighestCertified = highestCheckpoint;

        NextId = lastId + 1;
    }

    /// <summary>What stopped the walk, for the log line of a withheld advance.</summary>
    public readonly string StopReason => StoppedAtUnresolved ? "is not resolved" : "is missing";

    /// <summary>True for a row whose commit or rollback this store does not hold.</summary>
    public static bool IsUnresolved(RaftLogType type) =>
        type is RaftLogType.Proposed or RaftLogType.ProposedCheckpoint;

    /// <summary>
    /// True for a checkpoint row that <see cref="IWAL.InstallSnapshotBoundary"/> stamped. Its whole
    /// prefix is covered by the imported snapshot whatever the rows below it say. It carries no
    /// timestamp, while a checkpoint that a leader proposed always carries one.
    /// </summary>
    public static bool IsInstalledBoundary(RaftLogType type, long timePhysical, uint timeCounter) =>
        type == RaftLogType.CommittedCheckpoint && timePhysical == 0 && timeCounter == 0;
}
