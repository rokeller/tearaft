namespace TeaSuite.Raft;

/// <summary>
/// Routes RPCs between Raft nodes running in the same process.
/// </summary>
/// <remarks>
/// This transport is intended only for test applications that host multiple
/// nodes in one process. It is not a network transport and must not be used
/// for nodes running in separate processes or on separate machines.
/// Register all nodes before sending RPCs.
/// </remarks>
public class InMemoryRaftRpcTransport : IRaftRpcTransport
{
    private readonly Dictionary<string, RaftNode> _nodes = [];

    /// <summary>
    /// Registers a node as an in-process RPC destination.
    /// </summary>
    /// <param name="node">
    /// The node to register.
    /// </param>
    /// <exception cref="ArgumentNullException">
    /// Thrown when <paramref name="node"/> is null.
    /// </exception>
    /// <exception cref="ArgumentException">
    /// Thrown when a node with the same identifier is already registered.
    /// </exception>
    public virtual void Register(RaftNode node)
    {
        ArgumentNullException.ThrowIfNull(node);
        _nodes.Add(node.Id, node);
    }

    /// <inheritdoc />
    public async virtual ValueTask<RequestVoteResponse> SendRequestVoteAsync(
        string peerId,
        RequestVoteRequest request,
        CancellationToken cancellationToken = default)
    {
        cancellationToken.ThrowIfCancellationRequested();
        return await GetNode(peerId).HandleRequestVoteAsync(
            request, cancellationToken);
    }

    /// <inheritdoc />
    public async virtual ValueTask<AppendEntriesResponse> SendAppendEntriesAsync(
        string peerId,
        AppendEntriesRequest request,
        CancellationToken cancellationToken = default)
    {
        cancellationToken.ThrowIfCancellationRequested();
        return await GetNode(peerId).HandleAppendEntriesAsync(
            request, cancellationToken);
    }

    /// <inheritdoc />
    public async virtual ValueTask<InstallSnapshotResponse>
        SendInstallSnapshotAsync(
        string peerId,
        InstallSnapshotRequest request,
        CancellationToken cancellationToken = default)
    {
        cancellationToken.ThrowIfCancellationRequested();
        return await GetNode(peerId).HandleInstallSnapshotAsync(
            request, cancellationToken);
    }

    /// <summary>
    /// Gets the <see cref="RaftNode"/> for the given <paramref name="peerId"/>
    /// if it has been registered.
    /// </summary>
    /// <param name="peerId">
    /// The ID of the peer node to get.
    /// </param>
    /// <returns>
    /// A <see cref="RaftNode"/> that represents the peer.
    /// </returns>
    /// <exception cref="InvalidOperationException">
    /// Thrown if the requested peer has not been registered.
    /// </exception>
    protected RaftNode GetNode(string peerId)
    {
        if (!_nodes.TryGetValue(peerId, out RaftNode? node))
        {
            throw new InvalidOperationException(
                $"No Raft node is registered for peer '{peerId}'.");
        }

        return node;
    }
}
