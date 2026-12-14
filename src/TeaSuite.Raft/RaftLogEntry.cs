namespace TeaSuite.Raft;
/// <summary>
/// Immutable implementation of a Raft log entry.
/// </summary>
public sealed class RaftLogEntry : IRaftLogEntry
{
    private readonly byte[] _command;

    /// <summary>
    /// Creates an entry and copies its command bytes.
    /// </summary>
    /// <param name="index">
    /// The one-based log index.
    /// </param>
    /// <param name="term">
    /// The non-negative term that created the entry.
    /// </param>
    /// <param name="command">
    /// The opaque serialized command.
    /// </param>
    /// <exception cref="ArgumentOutOfRangeException">
    /// Thrown when the index is less than one or the term is negative.
    /// </exception>
    public RaftLogEntry(
        long index,
        long term,
        ReadOnlyMemory<byte> command)
        : this(index, term, command, false)
    {
    }

    private RaftLogEntry(
        long index,
        long term,
        ReadOnlyMemory<byte> command,
        bool isNoOp)
    {
        if (index < 1)
        {
            throw new ArgumentOutOfRangeException(nameof(index),
                "Log indexes start at 1.");
        }

        if (term < 0)
        {
            throw new ArgumentOutOfRangeException(nameof(term));
        }

        if (isNoOp && !command.IsEmpty)
        {
            throw new ArgumentException(
                "A no-op entry cannot contain command data.",
                nameof(command));
        }

        Index = index;
        Term = term;
        _command = command.ToArray();
        IsNoOp = isNoOp;
    }

    /// <summary>
    /// Creates a no-op entry used by a Raft leader to establish a current-term
    /// commit point.
    /// </summary>
    /// <param name="index">
    /// The one-based log index.
    /// </param>
    /// <param name="term">
    /// The non-negative term that created the entry.
    /// </param>
    /// <returns>
    /// A no-op entry with no command data.
    /// </returns>
    public static RaftLogEntry CreateNoOp(long index, long term)
    {
        return new RaftLogEntry(index, term, ReadOnlyMemory<byte>.Empty, true);
    }

    /// <inheritdoc />
    public long Index { get; }

    /// <inheritdoc />
    public long Term { get; }

    /// <inheritdoc />
    public ReadOnlyMemory<byte> Command => _command;

    /// <inheritdoc />
    public bool IsNoOp { get; }
}
