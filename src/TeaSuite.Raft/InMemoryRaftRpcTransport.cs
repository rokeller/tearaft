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
public sealed class InMemoryRaftRpcTransport : IRaftRpcTransport
{
    private readonly Dictionary<string, RaftNode> _nodes = [];
    private int _appendEntriesCount;

    /// <summary>
    /// Gets the number of append-entries RPCs sent through this transport.
    /// </summary>
    public int AppendEntriesCount => Volatile.Read(ref _appendEntriesCount);

    /// <summary>
    /// Gets or sets an optional factory that supplies vote responses instead
    /// of dispatching requests to registered nodes.
    /// </summary>
    public Func<string, RequestVoteRequest, RequestVoteResponse>?
        RequestVoteResponseFactory { get; set; }

    /// <summary>
    /// Gets or sets an optional factory that supplies append-entries
    /// responses instead of dispatching requests to registered nodes.
    /// </summary>
    public Func<string, AppendEntriesRequest, AppendEntriesResponse>?
        AppendEntriesResponseFactory { get; set; }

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
    public void Register(RaftNode node)
    {
        ArgumentNullException.ThrowIfNull(node);
        _nodes.Add(node.Id, node);
    }

    /// <inheritdoc />
    public async ValueTask<RequestVoteResponse> SendRequestVoteAsync(
        string peerId,
        RequestVoteRequest request,
        CancellationToken cancellationToken = default)
    {
        cancellationToken.ThrowIfCancellationRequested();
        if (RequestVoteResponseFactory is not null)
        {
            return RequestVoteResponseFactory(peerId, request);
        }

        return await GetNode(peerId).HandleRequestVoteAsync(
            request, cancellationToken);
    }

    /// <inheritdoc />
    public async ValueTask<AppendEntriesResponse> SendAppendEntriesAsync(
        string peerId,
        AppendEntriesRequest request,
        CancellationToken cancellationToken = default)
    {
        cancellationToken.ThrowIfCancellationRequested();
        Interlocked.Increment(ref _appendEntriesCount);
        if (AppendEntriesResponseFactory is not null)
        {
            return AppendEntriesResponseFactory(peerId, request);
        }

        return await GetNode(peerId).HandleAppendEntriesAsync(
            request, cancellationToken);
    }

    private RaftNode GetNode(string peerId)
    {
        if (!_nodes.TryGetValue(peerId, out RaftNode? node))
        {
            throw new InvalidOperationException(
                $"No Raft node is registered for peer '{peerId}'.");
        }

        return node;
    }
}
