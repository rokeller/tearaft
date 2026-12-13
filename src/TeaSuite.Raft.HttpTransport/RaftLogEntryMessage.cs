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
public sealed record RaftLogEntryMessage(
    long Index,
    long Term,
    byte[]? Command)
{
    internal static RaftLogEntryMessage FromEntry(IRaftLogEntry entry)
    {
        ArgumentNullException.ThrowIfNull(entry);

        return new RaftLogEntryMessage(
            entry.Index,
            entry.Term,
            entry.Command.ToArray());
    }

    internal bool TryCreateEntry(
        [NotNullWhen(true)] out IRaftLogEntry? entry)
    {
        if (Index < 1 || Term < 0 || Command is null)
        {
            entry = null;
            return false;
        }

        entry = new RaftLogEntry(Index, Term, Command);
        return true;
    }
}
