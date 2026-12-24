namespace TeaSuite.Raft;

/// <summary>
/// Thread-safe, volatile <see cref="IRaftLogStore"/> implementation.
/// </summary>
public sealed class InMemoryRaftLogStore : IRaftLogStore
{
    private readonly Lock _gate = new();
    private readonly List<IRaftLogEntry> _entries = [];
    private RaftSnapshot? _snapshot;

    private long _baseIndex => _snapshot?.LastIncludedIndex ?? 0;

    /// <inheritdoc />
    public ValueTask<long> GetFirstIndexAsync(
        CancellationToken cancellationToken = default)
    {
        cancellationToken.ThrowIfCancellationRequested();
        lock (_gate)
        {
            return ValueTask.FromResult(_baseIndex + 1);
        }
    }

    /// <inheritdoc />
    public ValueTask<long> GetLastIndexAsync(
        CancellationToken cancellationToken = default)
    {
        cancellationToken.ThrowIfCancellationRequested();
        lock (_gate)
        {
            return ValueTask.FromResult(_baseIndex + _entries.Count);
        }
    }

    /// <inheritdoc />
    public ValueTask<RaftSnapshot?> GetSnapshotAsync(
        CancellationToken cancellationToken = default)
    {
        cancellationToken.ThrowIfCancellationRequested();
        lock (_gate)
        {
            return ValueTask.FromResult(_snapshot);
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
            if (index <= _baseIndex)
            {
                return ValueTask.FromResult<IRaftLogEntry?>(null);
            }

            long offset = index - _baseIndex - 1;
            return ValueTask.FromResult(
                offset < _entries.Count ? _entries[(int)offset] : null);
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
            if (index <= _baseIndex)
            {
                throw new InvalidOperationException(
                    $"Log entries through index {_baseIndex} are compacted.");
            }

            long offset = index - _baseIndex - 1;
            IReadOnlyList<IRaftLogEntry> entries = offset >= _entries.Count
                ? Array.Empty<RaftLogEntry>()
                : _entries.Skip((int)offset).ToList();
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
            long lastIndex = _baseIndex + _entries.Count;
            if (entry.Index != lastIndex + 1)
            {
                throw new InvalidOperationException(
                    $"Expected log index {lastIndex + 1}, " +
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
            if (index <= _baseIndex)
            {
                throw new InvalidOperationException(
                    "Cannot truncate an entry covered by the snapshot.");
            }

            long offset = index - _baseIndex - 1;
            if (offset < _entries.Count)
            {
                _entries.RemoveRange(
                    (int)offset,
                    _entries.Count - (int)offset);
            }
        }

        return ValueTask.CompletedTask;
    }

    /// <inheritdoc />
    public ValueTask InstallSnapshotAsync(
        RaftSnapshot snapshot,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(snapshot);
        cancellationToken.ThrowIfCancellationRequested();
        lock (_gate)
        {
            if (snapshot.LastIncludedIndex <= _baseIndex)
            {
                return ValueTask.CompletedTask;
            }

            long lastIndex = _baseIndex + _entries.Count;
            IRaftLogEntry? boundaryEntry =
                snapshot.LastIncludedIndex <= lastIndex
                    ? _entries[(int)(
                        snapshot.LastIncludedIndex - _baseIndex - 1)]
                    : null;
            bool retainSuffix = boundaryEntry?.Term
                == snapshot.LastIncludedTerm;
            if (retainSuffix)
            {
                _entries.RemoveRange(
                    0,
                    (int)(snapshot.LastIncludedIndex - _baseIndex));
            }
            else
            {
                _entries.Clear();
            }

            _snapshot = snapshot;
        }

        return ValueTask.CompletedTask;
    }
}
