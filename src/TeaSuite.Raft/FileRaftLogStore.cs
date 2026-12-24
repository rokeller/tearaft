using System.Buffers;
using System.Buffers.Binary;

namespace TeaSuite.Raft;

/// <summary>
/// Stores a Raft log as length-prefixed binary records in a single file.
/// </summary>
/// <remarks>
/// Each append is flushed to disk. Snapshots and their compacted prefixes are
/// atomically replaced in the log file. A record, including a snapshot, is
/// limited to 64 MiB. The file should have one writer.
/// </remarks>
public sealed class FileRaftLogStore : IRaftLogStore, IDisposable
{
    private const int HeaderSize = sizeof(int);
    private const int EntryMetadataSize =
        sizeof(long) + sizeof(long) + sizeof(int);
    private const int MaximumRecordSize = 64 * 1024 * 1024;
    private readonly Lock _gate = new();
    private readonly string _filePath;
    private FileStream _stream;
    private readonly List<IRaftLogEntry> _entries = [];
    private readonly List<long> _offsets = [];
    private RaftSnapshot? _snapshot;
    private bool _disposed;

    private long BaseIndex => _snapshot?.LastIncludedIndex ?? 0;

    /// <summary>
    /// Opens or creates a log file and loads its existing entries.
    /// </summary>
    /// <param name="filePath">
    /// The path to the node's log file.
    /// </param>
    /// <exception cref="InvalidDataException">
    /// Thrown when the file contains a malformed complete record.
    /// </exception>
    public FileRaftLogStore(string filePath)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(filePath);
        string fullPath = Path.GetFullPath(filePath);
        Directory.CreateDirectory(Path.GetDirectoryName(fullPath)!);
        _filePath = fullPath;
        _stream = new FileStream(
            fullPath,
            FileMode.OpenOrCreate,
            FileAccess.ReadWrite,
            FileShare.Read);
        try
        {
            LoadEntries();
        }
        catch
        {
            _stream.Dispose();
            throw;
        }
    }

    /// <inheritdoc />
    public ValueTask<long> GetFirstIndexAsync(
        CancellationToken cancellationToken = default)
    {
        cancellationToken.ThrowIfCancellationRequested();
        lock (_gate)
        {
            ThrowIfDisposed();
            return ValueTask.FromResult(BaseIndex + 1);
        }
    }

    /// <inheritdoc />
    public ValueTask<long> GetLastIndexAsync(
        CancellationToken cancellationToken = default)
    {
        cancellationToken.ThrowIfCancellationRequested();
        lock (_gate)
        {
            ThrowIfDisposed();
            return ValueTask.FromResult(BaseIndex + _entries.Count);
        }
    }

    /// <inheritdoc />
    public ValueTask<RaftSnapshot?> GetSnapshotAsync(
        CancellationToken cancellationToken = default)
    {
        cancellationToken.ThrowIfCancellationRequested();
        lock (_gate)
        {
            ThrowIfDisposed();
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
            ThrowIfDisposed();
            if (index <= BaseIndex)
            {
                return ValueTask.FromResult<IRaftLogEntry?>(null);
            }

            long offset = index - BaseIndex - 1;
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
            ThrowIfDisposed();
            if (index <= BaseIndex)
            {
                throw new InvalidOperationException(
                    $"Log entries through index {BaseIndex} are compacted.");
            }

            long offset = index - BaseIndex - 1;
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
            ThrowIfDisposed();
            long lastIndex = BaseIndex + _entries.Count;
            if (entry.Index != lastIndex + 1)
            {
                throw new InvalidOperationException(
                    $"Expected log index {lastIndex + 1}, " +
                    $"got {entry.Index}.");
            }

            ReadOnlySpan<byte> command = entry.Command.Span;
            int recordSize = checked(EntryMetadataSize + command.Length);
            if (recordSize > MaximumRecordSize)
            {
                throw new ArgumentOutOfRangeException(
                    nameof(entry),
                    "The log entry exceeds the maximum record size.");
            }

            using IMemoryOwner<byte> buf = MemoryPool<byte>.Shared
                .Rent(HeaderSize + recordSize);
            Span<byte> record = buf.Memory.Span[..(HeaderSize + recordSize)];
            BinaryPrimitives.WriteInt32LittleEndian(record, recordSize);
            BinaryPrimitives.WriteInt64LittleEndian(
                record[HeaderSize..], entry.Index);
            BinaryPrimitives.WriteInt64LittleEndian(
                record[(HeaderSize + sizeof(long))..], entry.Term);
            BinaryPrimitives.WriteInt32LittleEndian(
                record[(HeaderSize + sizeof(long) * 2)..],
                entry.IsNoOp ? -1 : command.Length);
            command.CopyTo(record[(HeaderSize + EntryMetadataSize)..]);

            long offset = _stream.Length;
            _stream.Position = offset;
            _stream.Write(record);
            _stream.Flush(flushToDisk: true);
            _offsets.Add(offset);
            _entries.Add(entry.IsNoOp
                ? RaftLogEntry.CreateNoOp(entry.Index, entry.Term)
                : new RaftLogEntry(
                    entry.Index, entry.Term, entry.Command));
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
            ThrowIfDisposed();
            if (index <= BaseIndex)
            {
                throw new InvalidOperationException(
                    "Cannot truncate an entry covered by the snapshot.");
            }

            long offset = index - BaseIndex - 1;
            if (offset < _entries.Count)
            {
                int firstRemoved = (int)offset;
                _stream.SetLength(_offsets[firstRemoved]);
                _stream.Flush(flushToDisk: true);
                _entries.RemoveRange(
                    firstRemoved, _entries.Count - firstRemoved);
                _offsets.RemoveRange(
                    firstRemoved, _offsets.Count - firstRemoved);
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
            ThrowIfDisposed();
            if (snapshot.LastIncludedIndex <= BaseIndex)
            {
                return ValueTask.CompletedTask;
            }

            long lastIndex = BaseIndex + _entries.Count;
            IRaftLogEntry? boundaryEntry =
                snapshot.LastIncludedIndex <= lastIndex
                    ? _entries[(int)(
                        snapshot.LastIncludedIndex - BaseIndex - 1)]
                    : null;
            bool retainSuffix = boundaryEntry?.Term
                == snapshot.LastIncludedTerm;
            List<IRaftLogEntry> retainedEntries = retainSuffix
                ? _entries
                    .Skip((int)(snapshot.LastIncludedIndex - BaseIndex))
                    .ToList()
                : [];
            ReplaceFileWithSnapshot(snapshot, retainedEntries);
            _snapshot = snapshot;
            _entries.Clear();
            _entries.AddRange(retainedEntries);
        }

        return ValueTask.CompletedTask;
    }

    /// <summary>
    /// Flushes and closes the underlying log file.
    /// </summary>
    public void Dispose()
    {
        lock (_gate)
        {
            if (!_disposed)
            {
                _stream.Dispose();
                _disposed = true;
            }
        }
    }

    /// <summary>
    /// Loads complete records and discards an interrupted final record.
    /// </summary>
    private void LoadEntries()
    {
        _stream.Position = 0;
        while (_stream.Position < _stream.Length)
        {
            long recordOffset = _stream.Position;
            if (_stream.Length - recordOffset < HeaderSize)
            {
                // A short final header means the process stopped mid-append.
                _stream.SetLength(recordOffset);
                _stream.Flush(flushToDisk: true);
                break;
            }

            using IMemoryOwner<byte> bufHeader = MemoryPool<byte>.Shared
                .Rent(HeaderSize);
            Span<byte> header = bufHeader.Memory.Span[..HeaderSize];
            _stream.ReadExactly(header);
            int recordSize = BinaryPrimitives.ReadInt32LittleEndian(header);
            if (recordSize < EntryMetadataSize || recordSize > MaximumRecordSize)
            {
                throw new InvalidDataException(
                    $"Invalid log record size {recordSize} " +
                    $"at offset {recordOffset}.");
            }

            if (_stream.Length - _stream.Position < recordSize)
            {
                // Keep all complete entries and discard only the partial tail.
                _stream.SetLength(recordOffset);
                _stream.Flush(flushToDisk: true);
                break;
            }

            using IMemoryOwner<byte> bufRecord = MemoryPool<byte>.Shared
                .Rent(recordSize);
            Span<byte> record = bufRecord.Memory.Span[..recordSize];
            _stream.ReadExactly(record);
            long index = BinaryPrimitives.ReadInt64LittleEndian(record);
            long term = BinaryPrimitives.ReadInt64LittleEndian(
                record[sizeof(long)..]);
            int commandLength = BinaryPrimitives.ReadInt32LittleEndian(
                record[(sizeof(long) * 2)..]);
            bool isSnapshot = _snapshot is null
                && _entries.Count == 0
                && commandLength == -2;
            bool isNoOp = commandLength == -1
                && recordSize == EntryMetadataSize;
            if (isSnapshot)
            {
                if (index < 1 || term < 0)
                {
                    throw new InvalidDataException(
                        $"Invalid snapshot record at offset {recordOffset}.");
                }

                _snapshot = new RaftSnapshot(
                    index,
                    term,
                    bufRecord.Memory[EntryMetadataSize..recordSize]);
                continue;
            }

            if ((!isNoOp
                    && commandLength != recordSize - EntryMetadataSize) // size mismatch
                || index != BaseIndex + _entries.Count + 1 // index mismatch
                || term < 0) // term mismatch
            {
                throw new InvalidDataException(
                    $"Invalid log record at offset {recordOffset}.");
            }

            _offsets.Add(recordOffset);
            _entries.Add(isNoOp
                ? RaftLogEntry.CreateNoOp(index, term)
                : new RaftLogEntry(
                    index,
                    term,
                    bufRecord.Memory[EntryMetadataSize..recordSize]));
        }

        _stream.Position = _stream.Length;
    }

    private void ThrowIfDisposed()
    {
        ObjectDisposedException.ThrowIf(_disposed, this);
    }

    private void ReplaceFileWithSnapshot(
        RaftSnapshot snapshot,
        IReadOnlyList<IRaftLogEntry> retainedEntries)
    {
        int snapshotRecordSize = checked(EntryMetadataSize + snapshot.Data.Length);
        if (snapshotRecordSize > MaximumRecordSize)
        {
            throw new ArgumentOutOfRangeException(
                nameof(snapshot),
                "The snapshot exceeds the maximum record size.");
        }

        string temporaryPath = $"{_filePath}.{Guid.NewGuid():N}.tmp";
        List<long> offsets = [];
        try
        {
            using (FileStream replacement = new(
                temporaryPath,
                FileMode.CreateNew,
                FileAccess.Write,
                FileShare.None))
            {
                WriteRecord(
                    replacement,
                    snapshot.LastIncludedIndex,
                    snapshot.LastIncludedTerm,
                    -2,
                    snapshot.Data);
                foreach (IRaftLogEntry entry in retainedEntries)
                {
                    offsets.Add(replacement.Position);
                    WriteEntry(replacement, entry);
                }

                replacement.Flush(flushToDisk: true);
            }

            _stream.Dispose();
            try
            {
                File.Move(temporaryPath, _filePath, overwrite: true);
            }
            catch
            {
                _stream = OpenLogFile();
                throw;
            }

            _stream = OpenLogFile();
            _stream.Position = _stream.Length;
            _offsets.Clear();
            _offsets.AddRange(offsets);
        }
        finally
        {
            if (File.Exists(temporaryPath))
            {
                File.Delete(temporaryPath);
            }
        }
    }

    private FileStream OpenLogFile()
    {
        return new FileStream(
            _filePath,
            FileMode.OpenOrCreate,
            FileAccess.ReadWrite,
            FileShare.Read);
    }

    private static void WriteEntry(
        FileStream stream,
        IRaftLogEntry entry)
    {
        ReadOnlyMemory<byte> command = entry.Command;
        WriteRecord(
            stream,
            entry.Index,
            entry.Term,
            entry.IsNoOp ? -1 : command.Length,
            command);
    }

    private static void WriteRecord(
        FileStream stream,
        long index,
        long term,
        int commandLength,
        ReadOnlyMemory<byte> command)
    {
        int recordSize = checked(EntryMetadataSize + command.Length);
        if (recordSize > MaximumRecordSize)
        {
            throw new ArgumentOutOfRangeException(
                nameof(command),
                "The log record exceeds the maximum record size.");
        }

        using IMemoryOwner<byte> buffer = MemoryPool<byte>.Shared
            .Rent(HeaderSize + recordSize);
        Span<byte> record = buffer.Memory.Span[..(HeaderSize + recordSize)];
        BinaryPrimitives.WriteInt32LittleEndian(record, recordSize);
        BinaryPrimitives.WriteInt64LittleEndian(record[HeaderSize..], index);
        BinaryPrimitives.WriteInt64LittleEndian(
            record[(HeaderSize + sizeof(long))..], term);
        BinaryPrimitives.WriteInt32LittleEndian(
            record[(HeaderSize + sizeof(long) * 2)..], commandLength);
        command.Span.CopyTo(record[(HeaderSize + EntryMetadataSize)..]);
        stream.Write(record);
    }
}
