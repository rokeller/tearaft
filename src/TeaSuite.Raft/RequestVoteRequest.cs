namespace TeaSuite.Raft;

/// <summary>
/// A candidate's request for a peer's vote.
/// </summary>
/// <param name="CandidateId">
/// The identifier of the candidate.
/// </param>
/// <param name="Term">
/// The candidate's current term.
/// </param>
/// <param name="LastLogIndex">
/// The candidate's last log index.
/// </param>
/// <param name="LastLogTerm">
/// The term of the candidate's last log entry.
/// </param>
public readonly record struct RequestVoteRequest(
    string CandidateId,
    long Term,
    long LastLogIndex,
    long LastLogTerm);
