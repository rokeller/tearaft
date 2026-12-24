namespace TeaSuite.Raft;

/// <summary>
/// A durable state-machine snapshot at a specific Raft log position.
/// </summary>
public sealed class RaftSnapshot
{
    private readonly byte[] _data;

    /// <summary>
    /// Creates a snapshot with its last included log index and term.
    /// </summary>
    /// <param name="lastIncludedIndex">
    /// The highest log index represented by the snapshot.
    /// </param>
    /// <param name="lastIncludedTerm">
    /// The term of the entry at <paramref name="lastIncludedIndex"/>.
    /// </param>
    /// <param name="data">
    /// The serialized state-machine data.
    /// </param>
    /// <exception cref="ArgumentOutOfRangeException">
    /// Thrown when the index is less than one or the term is negative.
    /// </exception>
    public RaftSnapshot(
        long lastIncludedIndex,
        long lastIncludedTerm,
        ReadOnlyMemory<byte> data)
    {
        ArgumentOutOfRangeException.ThrowIfLessThan(lastIncludedIndex, 1);
        ArgumentOutOfRangeException.ThrowIfNegative(lastIncludedTerm);

        _data = data.ToArray();
        LastIncludedIndex = lastIncludedIndex;
        LastIncludedTerm = lastIncludedTerm;
    }

    /// <summary>
    /// Gets the highest log index represented by the snapshot.
    /// </summary>
    public long LastIncludedIndex { get; }

    /// <summary>
    /// Gets the term of the last included log entry.
    /// </summary>
    public long LastIncludedTerm { get; }

    /// <summary>
    /// Gets the serialized state-machine data.
    /// </summary>
    public ReadOnlyMemory<byte> Data => _data;
}
