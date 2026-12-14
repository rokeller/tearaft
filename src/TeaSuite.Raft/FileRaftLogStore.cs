using System.Buffers;
using System.Buffers.Binary;

namespace TeaSuite.Raft;

/// <summary>
/// Stores a Raft log as length-prefixed binary records in a single file.
/// </summary>
/// <remarks>
/// Each append is flushed to disk. A partial final record is discarded when
/// reopening after an interrupted write; malformed complete records are errors.
/// The file should have only one writer at a time.
/// </remarks>
public sealed class FileRaftLogStore : IRaftLogStore, IDisposable
{
    private const int HeaderSize = sizeof(int);
    private const int EntryMetadataSize =
        sizeof(long) + sizeof(long) + sizeof(int);
    private const int MaximumRecordSize = 64 * 1024 * 1024;
    private readonly Lock _gate = new();
    private readonly FileStream _stream;
    private readonly List<IRaftLogEntry> _entries = [];
    private readonly List<long> _offsets = [];
    private bool _disposed;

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
    public ValueTask<long> GetLastIndexAsync(
        CancellationToken cancellationToken = default)
    {
        cancellationToken.ThrowIfCancellationRequested();
        lock (_gate)
        {
            ThrowIfDisposed();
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
            ThrowIfDisposed();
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
            ThrowIfDisposed();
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
            ThrowIfDisposed();
            if (entry.Index != _entries.Count + 1L)
            {
                throw new InvalidOperationException(
                    $"Expected log index {_entries.Count + 1}, " +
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
            if (index <= _entries.Count)
            {
                int firstRemoved = (int)index - 1;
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
            bool isNoOp = commandLength == -1
                && recordSize == EntryMetadataSize;
            if ((!isNoOp
                    && commandLength != recordSize - EntryMetadataSize) // size mismatch
                || index != _entries.Count + 1L // index mismatch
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
}
