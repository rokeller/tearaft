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
    public RaftLogEntry(long index, long term, ReadOnlyMemory<byte> command)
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

        Index = index;
        Term = term;
        _command = command.ToArray();
    }

    /// <inheritdoc />
    public long Index { get; }

    /// <inheritdoc />
    public long Term { get; }

    /// <inheritdoc />
    public ReadOnlyMemory<byte> Command => _command;
}
