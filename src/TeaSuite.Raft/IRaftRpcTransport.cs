namespace TeaSuite.Raft;

/// <summary>
/// Sends Raft RPC requests to other cluster members.
/// </summary>
/// <remarks>
/// Implementations provide the transport between nodes. A receiving
/// application dispatches these requests to its <see cref="RaftNode"/>
/// handlers and returns their responses.
/// </remarks>
public interface IRaftRpcTransport
{
    /// <summary>
    /// Sends a vote request to a peer and returns its response.
    /// </summary>
    /// <param name="peerId">
    /// The destination cluster member.
    /// </param>
    /// <param name="request">
    /// The vote request to send.
    /// </param>
    /// <param name="cancellationToken">
    /// A token that cancels the operation.
    /// </param>
    /// <returns>
    /// The peer's vote response.
    /// </returns>
    ValueTask<RequestVoteResponse> SendRequestVoteAsync(
        string peerId,
        RequestVoteRequest request,
        CancellationToken cancellationToken = default);

    /// <summary>
    /// Sends an append-entries request to a peer and returns its response.
    /// </summary>
    /// <param name="peerId">
    /// The destination cluster member.
    /// </param>
    /// <param name="request">
    /// The append-entries request to send.
    /// </param>
    /// <param name="cancellationToken">
    /// A token that cancels the operation.
    /// </param>
    /// <returns>
    /// The peer's append-entries response.
    /// </returns>
    ValueTask<AppendEntriesResponse> SendAppendEntriesAsync(
        string peerId,
        AppendEntriesRequest request,
        CancellationToken cancellationToken = default);
}
