namespace TeaSuite.Raft;

/// <summary>
/// Defines the index, term, and opaque command data stored in the Raft log.
/// </summary>
public interface IRaftLogEntry
{
    /// <summary>
    /// Gets the one-based position of this entry in the log.
    /// </summary>
    long Index { get; }

    /// <summary>
    /// Gets the term in which the entry was created.
    /// </summary>
    long Term { get; }

    /// <summary>
    /// Gets the serialized command carried by the entry.
    /// </summary>
    ReadOnlyMemory<byte> Command { get; }

    /// <summary>
    /// Gets whether this entry is an internal no-op used to establish a
    /// leader's current-term commit point.
    /// </summary>
    /// <remarks>
    /// State machines should not apply entries for which this is true.
    /// </remarks>
    bool IsNoOp { get; }
}
