namespace TeaSuite.Raft;

/// <summary>
/// Holds node state in memory; saved values do not survive process restart.
/// </summary>
public sealed class InMemoryRaftStateStore : IRaftStateStore
{
    private RaftPersistentState _state = RaftPersistentState.Initial;

    /// <inheritdoc />
    public RaftPersistentState Load() => _state;

    /// <inheritdoc />
    public void Save(RaftPersistentState state)
    {
        ArgumentNullException.ThrowIfNull(state);
        _state = state;
    }
}
