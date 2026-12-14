using System.Diagnostics.CodeAnalysis;

namespace TeaSuite.Raft;

/// <summary>
/// JSON representation of a Raft log entry.
/// </summary>
/// <param name="Index">
/// The one-based log index.
/// </param>
/// <param name="Term">
/// The term in which the entry was created.
/// </param>
/// <param name="Command">
/// The opaque command bytes.
/// </param>
/// <param name="IsNoOp">
/// Whether the entry is an internal no-op.
/// </param>
public sealed record RaftLogEntryMessage(
    long Index,
    long Term,
    byte[]? Command,
    bool IsNoOp = false)
{
    internal static RaftLogEntryMessage FromEntry(IRaftLogEntry entry)
    {
        ArgumentNullException.ThrowIfNull(entry);

        return new(
            entry.Index,
            entry.Term,
            entry.Command.ToArray(),
            entry.IsNoOp);
    }

    internal bool TryCreateEntry(
        [NotNullWhen(true)] out IRaftLogEntry? entry)
    {
        if (Index < 1
            || Term < 0
            || Command is null
            || (IsNoOp && Command.Length != 0))
        {
            entry = null;
            return false;
        }

        entry = IsNoOp
            ? RaftLogEntry.CreateNoOp(Index, Term)
            : new RaftLogEntry(Index, Term, Command);
        return true;
    }
}
