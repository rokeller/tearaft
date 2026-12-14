using TeaSuite.Raft;

namespace KeyValueStore.Http.Models;

internal readonly record struct ProposeCommandResponse(
    long Index,
    long Term
)
{
    internal static ProposeCommandResponse FromRaftLogEntry(RaftLogEntry entry)
    {
        return new(entry.Index, entry.Term);
    }
}
