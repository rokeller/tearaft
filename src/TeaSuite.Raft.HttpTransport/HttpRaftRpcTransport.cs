using System.Net.Http.Json;

namespace TeaSuite.Raft;

/// <summary>
/// Sends Raft RPCs to peers over HTTP using JSON request and response bodies.
/// </summary>
/// <param name="httpClient">
/// The HTTP client used to send requests.
/// </param>
/// <param name="peerAddressResolver">
/// Resolves each peer identifier to its HTTP base address.
/// </param>
/// <exception cref="ArgumentNullException">
/// Thrown when an argument is null.
/// </exception>
public sealed class HttpRaftRpcTransport(
    HttpClient httpClient,
    Func<string, Uri> peerAddressResolver) : IRaftRpcTransport
{
    private const string AppendEntriesPath = "/raft/append-entries";
    private const string InstallSnapshotPath = "/raft/install-snapshot";
    private const string RequestVotePath = "/raft/request-vote";

    private readonly HttpClient _httpClient =
        httpClient ?? throw new ArgumentNullException(nameof(httpClient));
    private readonly Func<string, Uri> _peerAddressResolver =
        peerAddressResolver ??
        throw new ArgumentNullException(nameof(peerAddressResolver));

    /// <inheritdoc />
    public async ValueTask<RequestVoteResponse> SendRequestVoteAsync(
        string peerId,
        RequestVoteRequest request,
        CancellationToken cancellationToken = default)
    {
        Uri requestUri = GetRequestUri(peerId, RequestVotePath);
        using HttpResponseMessage response = await _httpClient.PostAsJsonAsync(
            requestUri,
            request,
            cancellationToken);
        response.EnsureSuccessStatusCode();

        return await response.Content.ReadFromJsonAsync<RequestVoteResponse>(
            cancellationToken);
    }

    /// <inheritdoc />
    public async ValueTask<AppendEntriesResponse> SendAppendEntriesAsync(
        string peerId,
        AppendEntriesRequest request,
        CancellationToken cancellationToken = default)
    {
        Uri requestUri = GetRequestUri(peerId, AppendEntriesPath);
        RaftAppendEntriesMessage message =
            RaftAppendEntriesMessage.FromRequest(request);
        using HttpResponseMessage response = await _httpClient.PostAsJsonAsync(
            requestUri,
            message,
            cancellationToken);
        response.EnsureSuccessStatusCode();

        return await response.Content.ReadFromJsonAsync<
            AppendEntriesResponse>(cancellationToken);
    }

    /// <inheritdoc />
    public async ValueTask<InstallSnapshotResponse>
        SendInstallSnapshotAsync(
        string peerId,
        InstallSnapshotRequest request,
        CancellationToken cancellationToken = default)
    {
        Uri requestUri = GetRequestUri(peerId, InstallSnapshotPath);
        RaftInstallSnapshotMessage message =
            RaftInstallSnapshotMessage.FromRequest(request);
        using HttpResponseMessage response = await _httpClient.PostAsJsonAsync(
            requestUri,
            message,
            cancellationToken);
        response.EnsureSuccessStatusCode();

        return await response.Content.ReadFromJsonAsync<
            InstallSnapshotResponse>(cancellationToken);
    }

    private Uri GetRequestUri(string peerId, string path)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(peerId);

        Uri peerAddress = _peerAddressResolver(peerId);
        ArgumentNullException.ThrowIfNull(peerAddress);
        if (!peerAddress.IsAbsoluteUri ||
            (peerAddress.Scheme != Uri.UriSchemeHttp &&
             peerAddress.Scheme != Uri.UriSchemeHttps))
        {
            throw new ArgumentException(
                "Peer addresses must be absolute HTTP or HTTPS URIs.",
                nameof(peerId));
        }

        return new Uri(peerAddress, path);
    }
}
