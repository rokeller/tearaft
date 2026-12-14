using System.Text.Json;

namespace TeaSuite.Raft;

/// <summary>
/// Persists node term and vote state as JSON in a node-specific file.
/// </summary>
/// <remarks>
/// Updates are written and flushed to a temporary file before replacing the
/// state file, so an interrupted update does not expose a partially written
/// state document.
/// </remarks>
public sealed class FileRaftStateStore : IRaftStateStore
{
    private readonly Lock _gate = new();
    private readonly string _filePath;

    /// <summary>
    /// Creates a state store for the specified node file.
    /// </summary>
    /// <param name="filePath">
    /// The path to this node's state file.
    /// </param>
    public FileRaftStateStore(string filePath)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(filePath);
        _filePath = Path.GetFullPath(filePath);
        Directory.CreateDirectory(Path.GetDirectoryName(_filePath)!);
    }

    /// <inheritdoc />
    public RaftPersistentState Load()
    {
        lock (_gate)
        {
            if (!File.Exists(_filePath))
            {
                return RaftPersistentState.Initial;
            }

            RaftPersistentState? state =
                JsonSerializer.Deserialize<RaftPersistentState>(
                    File.ReadAllBytes(_filePath));
            if (state is null || state.CurrentTerm < 0)
            {
                throw new InvalidDataException(
                    $"Invalid Raft state in '{_filePath}'.");
            }

            return state;
        }
    }

    /// <inheritdoc />
    public void Save(RaftPersistentState state)
    {
        ArgumentNullException.ThrowIfNull(state);
        if (state.CurrentTerm < 0)
        {
            throw new ArgumentOutOfRangeException(nameof(state),
                "The current term cannot be negative.");
        }

        lock (_gate)
        {
            string temporaryPath =
                $"{_filePath}.{Guid.NewGuid():N}.tmp";
            try
            {
                byte[] bytes =
                    JsonSerializer.SerializeToUtf8Bytes(state);
                using (FileStream stream = new(
                    temporaryPath,
                    FileMode.CreateNew,
                    FileAccess.Write,
                    FileShare.None))
                {
                    stream.Write(bytes);
                    stream.Flush(flushToDisk: true);
                }

                File.Move(temporaryPath, _filePath, overwrite: true);
            }
            finally
            {
                if (File.Exists(temporaryPath))
                {
                    File.Delete(temporaryPath);
                }
            }
        }
    }
}
