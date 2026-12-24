namespace TeaSuite.Raft;

/// <summary>
/// A leader's request to install a state-machine snapshot on a follower.
/// </summary>
/// <param name="LeaderId">
/// The identifier of the leader.
/// </param>
/// <param name="Term">
/// The leader's current term.
/// </param>
/// <param name="Snapshot">
/// The snapshot to install.
/// </param>
public readonly record struct InstallSnapshotRequest(
    string LeaderId,
    long Term,
    RaftSnapshot Snapshot);
