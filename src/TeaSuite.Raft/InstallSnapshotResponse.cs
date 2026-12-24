namespace TeaSuite.Raft;

/// <summary>
/// The result of processing an install-snapshot request.
/// </summary>
/// <param name="Term">
/// The responder's current term.
/// </param>
/// <param name="Success">
/// Whether the snapshot was accepted and installed.
/// </param>
public readonly record struct InstallSnapshotResponse(
    long Term,
    bool Success);
