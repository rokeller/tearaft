namespace TeaSuite.Raft;

/// <summary>
/// JSON representation of an install-snapshot RPC request.
/// </summary>
/// <param name="LeaderId">
/// The identifier of the leader.
/// </param>
/// <param name="Term">
/// The leader's current term.
/// </param>
/// <param name="LastIncludedIndex">
/// The highest log index represented by the snapshot.
/// </param>
/// <param name="LastIncludedTerm">
/// The term of the last included log entry.
/// </param>
/// <param name="Data">
/// The serialized state-machine snapshot.
/// </param>
public sealed record RaftInstallSnapshotMessage(
    string? LeaderId,
    long Term,
    long LastIncludedIndex,
    long LastIncludedTerm,
    byte[]? Data)
{
    internal static RaftInstallSnapshotMessage FromRequest(
        InstallSnapshotRequest request)
    {
        ArgumentNullException.ThrowIfNull(request.Snapshot);
        return new RaftInstallSnapshotMessage(
            request.LeaderId,
            request.Term,
            request.Snapshot.LastIncludedIndex,
            request.Snapshot.LastIncludedTerm,
            request.Snapshot.Data.ToArray());
    }

    internal bool TryCreateRequest(
        out InstallSnapshotRequest request)
    {
        if (string.IsNullOrWhiteSpace(LeaderId)
            || Term < 0
            || LastIncludedIndex < 1
            || LastIncludedTerm < 0
            || LastIncludedTerm > Term
            || Data is null)
        {
            request = default;
            return false;
        }

        request = new InstallSnapshotRequest(
            LeaderId,
            Term,
            new RaftSnapshot(LastIncludedIndex, LastIncludedTerm, Data));
        return true;
    }
}
