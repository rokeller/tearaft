namespace TeaSuite.Raft.UnitTests;

internal sealed class TestRaftRpcTransport : InMemoryRaftRpcTransport
{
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
        RequestVoteResponseFactory
    { get; set; }

    /// <summary>
    /// Gets or sets an optional factory that supplies append-entries
    /// responses instead of dispatching requests to registered nodes.
    /// </summary>
    public Func<string, AppendEntriesRequest, AppendEntriesResponse>?
        AppendEntriesResponseFactory
    { get; set; }

    /// <inheritdoc />
    public async override ValueTask<RequestVoteResponse> SendRequestVoteAsync(
        string peerId,
        RequestVoteRequest request,
        CancellationToken cancellationToken = default)
    {
        cancellationToken.ThrowIfCancellationRequested();
        if (RequestVoteResponseFactory is not null)
        {
            return RequestVoteResponseFactory(peerId, request);
        }

        return await base.SendRequestVoteAsync(peerId, request, cancellationToken);
    }

    /// <inheritdoc />
    public async override ValueTask<AppendEntriesResponse> SendAppendEntriesAsync(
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
}
