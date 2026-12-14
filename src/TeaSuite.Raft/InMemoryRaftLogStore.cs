namespace TeaSuite.Raft;

/// <summary>
/// Thread-safe, volatile <see cref="IRaftLogStore"/> implementation.
/// </summary>
public sealed class InMemoryRaftLogStore : IRaftLogStore
{
    private readonly Lock _gate = new();
    private readonly List<IRaftLogEntry> _entries = [];

    /// <inheritdoc />
    public ValueTask<long> GetLastIndexAsync(
        CancellationToken cancellationToken = default)
    {
        cancellationToken.ThrowIfCancellationRequested();
        lock (_gate)
        {
            return ValueTask.FromResult((long)_entries.Count);
        }
    }

    /// <inheritdoc />
    public ValueTask<IRaftLogEntry?> GetEntryAsync(
        long index,
        CancellationToken cancellationToken = default)
    {
        cancellationToken.ThrowIfCancellationRequested();
        if (index < 1)
        {
            return ValueTask.FromResult<IRaftLogEntry?>(null);
        }

        lock (_gate)
        {
            return ValueTask.FromResult(
                index <= _entries.Count ? _entries[(int)index - 1] : null);
        }
    }

    /// <inheritdoc />
    public ValueTask<IReadOnlyList<IRaftLogEntry>> ReadFromAsync(
        long index,
        CancellationToken cancellationToken = default)
    {
        cancellationToken.ThrowIfCancellationRequested();
        if (index < 1)
        {
            throw new ArgumentOutOfRangeException(
                nameof(index), "Log indexes start at 1.");
        }

        lock (_gate)
        {
            IReadOnlyList<IRaftLogEntry> entries = index > _entries.Count
                ? Array.Empty<RaftLogEntry>()
                : _entries.Skip((int)index - 1).ToList();
            return ValueTask.FromResult(entries);
        }
    }

    /// <inheritdoc />
    public ValueTask AppendAsync(
        IRaftLogEntry entry,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(entry);
        cancellationToken.ThrowIfCancellationRequested();
        lock (_gate)
        {
            if (entry.Index != _entries.Count + 1L)
            {
                throw new InvalidOperationException(
                    $"Expected log index {_entries.Count + 1}, " +
                    $"got {entry.Index}.");
            }

            _entries.Add(entry.IsNoOp
                ? RaftLogEntry.CreateNoOp(entry.Index, entry.Term)
                : new RaftLogEntry(
                    entry.Index,
                    entry.Term,
                    entry.Command.ToArray()));
        }

        return ValueTask.CompletedTask;
    }

    /// <inheritdoc />
    public ValueTask TruncateFromAsync(
        long index,
        CancellationToken cancellationToken = default)
    {
        cancellationToken.ThrowIfCancellationRequested();
        if (index < 1)
        {
            throw new ArgumentOutOfRangeException(
                nameof(index), "Log indexes start at 1.");
        }

        lock (_gate)
        {
            if (index <= _entries.Count)
            {
                _entries.RemoveRange(
                    (int)index - 1,
                    _entries.Count - (int)index + 1);
            }
        }

        return ValueTask.CompletedTask;
    }
}
