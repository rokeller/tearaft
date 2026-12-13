namespace TeaSuite.Raft;

/// <summary>
/// JSON representation of an append-entries RPC request.
/// </summary>
/// <param name="LeaderId">
/// The identifier of the leader.
/// </param>
/// <param name="Term">
/// The leader's current term.
/// </param>
/// <param name="PreviousLogIndex">
/// The index preceding the supplied entries.
/// </param>
/// <param name="PreviousLogTerm">
/// The term at <paramref name="PreviousLogIndex"/>.
/// </param>
/// <param name="Entries">
/// The log entries to append.
/// </param>
/// <param name="LeaderCommit">
/// The leader's commit index.
/// </param>
public sealed record RaftAppendEntriesMessage(
    string? LeaderId,
    long Term,
    long PreviousLogIndex,
    long PreviousLogTerm,
    IReadOnlyList<RaftLogEntryMessage?>? Entries,
    long LeaderCommit)
{
    internal static RaftAppendEntriesMessage FromRequest(
        AppendEntriesRequest request)
    {
        ArgumentNullException.ThrowIfNull(request.Entries);

        return new RaftAppendEntriesMessage(
            request.LeaderId,
            request.Term,
            request.PreviousLogIndex,
            request.PreviousLogTerm,
            request.Entries.Select(RaftLogEntryMessage.FromEntry).ToList(),
            request.LeaderCommit);
    }

    internal bool TryCreateRequest(out AppendEntriesRequest request)
    {
        if (string.IsNullOrWhiteSpace(LeaderId) || Entries is null)
        {
            request = default;
            return false;
        }

        List<IRaftLogEntry> entries = new(Entries.Count);
        foreach (RaftLogEntryMessage? message in Entries)
        {
            if (message is null || !message.TryCreateEntry(out
                IRaftLogEntry? entry))
            {
                request = default;
                return false;
            }

            entries.Add(entry);
        }

        request = new AppendEntriesRequest(
            LeaderId,
            Term,
            PreviousLogIndex,
            PreviousLogTerm,
            entries,
            LeaderCommit);
        return true;
    }
}
