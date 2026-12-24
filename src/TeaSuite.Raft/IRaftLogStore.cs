namespace TeaSuite.Raft;

/// <summary>
/// Defines the indexed log operations required by a <see cref="RaftNode"/>.
/// Implementations keep retained entries contiguous and preserve their
/// original, one-based Raft indexes after snapshot compaction.
/// </summary>
public interface IRaftLogStore
{
    /// <summary>
    /// Gets the first retained entry index, or the next index after the
    /// snapshot when no entries are retained.
    /// </summary>
    /// <param name="cancellationToken">
    /// A token that cancels the operation.
    /// </param>
    /// <returns>
    /// The first index available to read from the log.
    /// </returns>
    ValueTask<long> GetFirstIndexAsync(
        CancellationToken cancellationToken = default)
    {
        cancellationToken.ThrowIfCancellationRequested();
        return ValueTask.FromResult(1L);
    }

    /// <summary>
    /// Gets the last index, or the snapshot index when its suffix is empty.
    /// Returns zero when neither entries nor a snapshot exist.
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
    /// Gets the latest installed snapshot, or null if none exists.
    /// </summary>
    /// <param name="cancellationToken">
    /// A token that cancels the operation.
    /// </param>
    /// <returns>
    /// The latest snapshot.
    /// </returns>
    ValueTask<RaftSnapshot?> GetSnapshotAsync(
        CancellationToken cancellationToken = default)
    {
        cancellationToken.ThrowIfCancellationRequested();
        return ValueTask.FromResult<RaftSnapshot?>(null);
    }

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
    /// The retained entries from the requested index to the end of the log.
    /// </returns>
    /// <exception cref="ArgumentOutOfRangeException">
    /// Thrown when <paramref name="index"/> is less than one.
    /// </exception>
    /// <exception cref="InvalidOperationException">
    /// Thrown when the requested index is covered by the snapshot.
    /// </exception>
    ValueTask<IReadOnlyList<IRaftLogEntry>> ReadFromAsync(
        long index,
        CancellationToken cancellationToken = default);

    /// <summary>
    /// Appends the next contiguous entry after the snapshot and retained log.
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
    /// <exception cref="InvalidOperationException">
    /// Thrown when truncation would remove an entry covered by the snapshot.
    /// </exception>
    ValueTask TruncateFromAsync(
        long index,
        CancellationToken cancellationToken = default);

    /// <summary>
    /// Atomically installs a snapshot and discards its covered log prefix.
    /// </summary>
    /// <remarks>
    /// Entries after the snapshot are retained only when the local entry at
    /// the snapshot index has the same term as the snapshot.
    /// </remarks>
    /// <param name="snapshot">
    /// The snapshot to install.
    /// </param>
    /// <param name="cancellationToken">
    /// A token that cancels the operation.
    /// </param>
    /// <exception cref="ArgumentNullException">
    /// Thrown when <paramref name="snapshot"/> is null.
    /// </exception>
    /// <exception cref="ArgumentOutOfRangeException">
    /// Thrown when the snapshot exceeds the implementation's size limit.
    /// </exception>
    /// <exception cref="NotSupportedException">
    /// Thrown when the implementation does not support snapshots.
    /// </exception>
    ValueTask InstallSnapshotAsync(
        RaftSnapshot snapshot,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(snapshot);
        cancellationToken.ThrowIfCancellationRequested();
        throw new NotSupportedException(
            "This log store does not support snapshot compaction.");
    }
}
