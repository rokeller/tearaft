namespace TeaSuite.Raft;

/// <summary>
/// The current election/replication role of a Raft node.
/// </summary>
public enum RaftRole
{
    /// <summary>
    /// Receives log entries and votes for candidates.
    /// </summary>
    Follower,

    /// <summary>
    /// Solicits votes after an election timeout.
    /// </summary>
    Candidate,

    /// <summary>
    /// Replicates entries to peers and advances the commit index.
    /// </summary>
    Leader,
}
