namespace TeaSuite.Raft;

/// <summary>
/// The result of processing a vote request.
/// </summary>
/// <param name="Term">
/// The responder's current term.
/// </param>
/// <param name="VoteGranted">
/// Whether the responder granted its vote.
/// </param>
public sealed record RequestVoteResponse(long Term, bool VoteGranted);
