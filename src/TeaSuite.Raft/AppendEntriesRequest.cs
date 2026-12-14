namespace TeaSuite.Raft;

/// <summary>
/// A leader's request to check or extend a follower's log.
/// </summary>
/// <param name="LeaderId">
/// The identifier of the leader.
/// </param>
/// <param name="Term">
/// The leader's current term.
/// </param>
/// <param name="PreviousLogIndex">
/// The index preceding the supplied entries.
/// </param>
/// <param name="PreviousLogTerm">
/// The term at <paramref name="PreviousLogIndex"/>.
/// </param>
/// <param name="Entries">
/// The entries to append, or an empty list for a heartbeat.
/// </param>
/// <param name="LeaderCommit">
/// The leader's commit index.
/// </param>
public readonly record struct AppendEntriesRequest(
    string LeaderId,
    long Term,
    long PreviousLogIndex,
    long PreviousLogTerm,
    IReadOnlyList<IRaftLogEntry> Entries,
    long LeaderCommit);
