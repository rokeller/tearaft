namespace TeaSuite.Raft;

/// <summary>
/// The result of processing an append-entries request.
/// </summary>
/// <param name="Term">
/// The responder's current term.
/// </param>
/// <param name="Success">
/// Whether the previous log entry matched.
/// </param>
/// <param name="MatchIndex">
/// The highest index confirmed by this response.
/// </param>
/// <param name="ConflictIndex">
/// A suggested next index after a failed match.
/// </param>
public readonly record struct AppendEntriesResponse(
    long Term,
    bool Success,
    long MatchIndex,
    long ConflictIndex);
