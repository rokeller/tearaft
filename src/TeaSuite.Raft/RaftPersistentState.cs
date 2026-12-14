namespace TeaSuite.Raft;

/// <summary>
/// The term and vote that must survive a node restart.
/// </summary>
/// <param name="CurrentTerm">
/// The latest term observed by the node.
/// </param>
/// <param name="VotedFor">
/// The member voted for in this term, if any.
/// </param>
public sealed record RaftPersistentState(long CurrentTerm, string? VotedFor)
{
    /// <summary>
    /// The initial state for a node that has not started an election.
    /// </summary>
    public static RaftPersistentState Initial { get; } = new(0, null);
}
