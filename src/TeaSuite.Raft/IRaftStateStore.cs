namespace TeaSuite.Raft;

/// <summary>
/// Persists a node's current term and vote to preserve election safety on
/// restart.
/// </summary>
public interface IRaftStateStore
{
    /// <summary>
    /// Loads the last saved state.
    /// </summary>
    RaftPersistentState Load();

    /// <summary>
    /// Persists a state before the node relies on that state.
    /// </summary>
    void Save(RaftPersistentState state);
}
