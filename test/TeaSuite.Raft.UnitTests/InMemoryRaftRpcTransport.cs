namespace TeaSuite.Raft.UnitTests;

public sealed class InMemoryRaftRpcTransport : IRaftRpcTransport
{
    private readonly Dictionary<string, RaftNode> _nodes = [];
    private int _appendEntriesCount;

    public int AppendEntriesCount => Volatile.Read(ref _appendEntriesCount);

    public Func<string, RequestVoteRequest, RequestVoteResponse>?
        RequestVoteResponseFactory { get; set; }

    public Func<string, AppendEntriesRequest, AppendEntriesResponse>?
        AppendEntriesResponseFactory { get; set; }

    public void Register(RaftNode node)
    {
        _nodes.Add(node.Id, node);
    }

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
