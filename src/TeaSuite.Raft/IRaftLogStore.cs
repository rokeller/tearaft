namespace TeaSuite.Raft;

/// <summary>
/// Defines the indexed log operations required by a <see cref="RaftNode"/>.
/// Implementations must keep indexes contiguous and ordered from one.
/// </summary>
public interface IRaftLogStore
{
    /// <summary>
    /// Gets the last index, or zero when the log is empty.
    /// </summary>
    /// <param name="cancellationToken">
    /// A token that cancels the operation.
    /// </param>
    /// <returns>
    /// The last index in the log.
    /// </returns>
    ValueTask<long> GetLastIndexAsync(
        CancellationToken cancellationToken = default);

    /// <summary>
    /// Gets an entry by its one-based index, or null if absent.
    /// </summary>
    /// <param name="index">
    /// The index to look up.
    /// </param>
    /// <param name="cancellationToken">
    /// A token that cancels the operation.
    /// </param>
    /// <returns>
    /// The entry at the index, or null if no entry exists there.
    /// </returns>
    ValueTask<IRaftLogEntry?> GetEntryAsync(
        long index,
        CancellationToken cancellationToken = default);

    /// <summary>
    /// Reads all entries from the given one-based index onward.
    /// </summary>
    /// <param name="index">
    /// The first index to include.
    /// </param>
    /// <param name="cancellationToken">
    /// A token that cancels the operation.
    /// </param>
    /// <returns>
    /// The entries from the requested index to the end of the log.
    /// </returns>
    /// <exception cref="ArgumentOutOfRangeException">
    /// Thrown when <paramref name="index"/> is less than one.
    /// </exception>
    ValueTask<IReadOnlyList<IRaftLogEntry>> ReadFromAsync(
        long index,
        CancellationToken cancellationToken = default);

    /// <summary>
    /// Appends the next contiguous entry to the log.
    /// </summary>
    /// <param name="entry">
    /// The entry to append.
    /// </param>
    /// <param name="cancellationToken">
    /// A token that cancels the operation.
    /// </param>
    /// <exception cref="InvalidOperationException">
    /// Thrown when the entry index is not the next log index.
    /// </exception>
    ValueTask AppendAsync(
        IRaftLogEntry entry,
        CancellationToken cancellationToken = default);

    /// <summary>
    /// Removes the entry at <paramref name="index"/> and all later entries.
    /// </summary>
    /// <param name="index">
    /// The one-based index where truncation begins.
    /// </param>
    /// <param name="cancellationToken">
    /// A token that cancels the operation.
    /// </param>
    /// <exception cref="ArgumentOutOfRangeException">
    /// Thrown when <paramref name="index"/> is less than one.
    /// </exception>
    ValueTask TruncateFromAsync(
        long index,
        CancellationToken cancellationToken = default);
}
