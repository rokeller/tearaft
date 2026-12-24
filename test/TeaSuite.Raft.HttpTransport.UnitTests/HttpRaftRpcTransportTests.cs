using System.Net;
using System.Net.Http.Json;
using System.Text.Json;

namespace TeaSuite.Raft.HttpTransport.UnitTests;

public sealed class HttpRaftRpcTransportTests
{
    [Fact]
    public void Constructor_RejectsNullArguments()
    {
        using HttpClient client = new();

        Assert.Throws<ArgumentNullException>(
            () => new HttpRaftRpcTransport(null!, _ => new Uri("http://peer")));
        Assert.Throws<ArgumentNullException>(
            () => new HttpRaftRpcTransport(client, null!));
    }

    [Fact]
    public async Task SendRequestVoteAsync_PostsToPeerAndReadsResponse()
    {
        Uri? requestUri = null;
        string? requestBody = null;
        HttpMessageHandlerStub handler = new(
            async (request, cancellationToken) =>
            {
                requestUri = request.RequestUri;
                requestBody = await request.Content!.ReadAsStringAsync(
                    cancellationToken);
                return new HttpResponseMessage(HttpStatusCode.OK)
                {
                    Content = JsonContent.Create(
                        new RequestVoteResponse(4, true)),
                };
            });
        using HttpClient client = new(handler);
        HttpRaftRpcTransport transport = new(
            client,
            peerId => new Uri($"https://{peerId}:8080"));
        CancellationToken cancellationToken =
            TestContext.Current.CancellationToken;

        RequestVoteResponse response =
            await transport.SendRequestVoteAsync(
                "node-b",
                new RequestVoteRequest("node-a", 4, 3, 2),
                cancellationToken);

        Assert.Equal(
            new Uri("https://node-b:8080/raft/request-vote"),
            requestUri);
        Assert.Equal(4, response.Term);
        Assert.True(response.VoteGranted);

        using JsonDocument document = JsonDocument.Parse(requestBody!);
        Assert.Equal(
            "node-a",
            document.RootElement.GetProperty("candidateId").GetString());
        Assert.Equal(
            4,
            document.RootElement.GetProperty("term").GetInt64());
    }

    [Fact]
    public async Task SendAppendEntriesAsync_EncodesCommandsAsJsonBytes()
    {
        Uri? requestUri = null;
        string? requestBody = null;
        HttpMessageHandlerStub handler = new(
            async (request, cancellationToken) =>
            {
                requestUri = request.RequestUri;
                requestBody = await request.Content!.ReadAsStringAsync(
                    cancellationToken);
                return new HttpResponseMessage(HttpStatusCode.OK)
                {
                    Content = JsonContent.Create(
                        new AppendEntriesResponse(5, true, 1, 0)),
                };
            });
        using HttpClient client = new(handler);
        HttpRaftRpcTransport transport = new(
            client,
            _ => new Uri("https://node-b:8080"));
        CancellationToken cancellationToken =
            TestContext.Current.CancellationToken;
        AppendEntriesRequest request = new(
            "node-a",
            5,
            0,
            0,
            [new RaftLogEntry(1, 5, new byte[] { 1, 2, 3, })],
            1);

        AppendEntriesResponse response =
            await transport.SendAppendEntriesAsync(
                "node-b",
                request,
                cancellationToken);

        Assert.Equal(
            new Uri("https://node-b:8080/raft/append-entries"),
            requestUri);
        Assert.Equal(5, response.Term);
        Assert.True(response.Success);
        Assert.Equal(1, response.MatchIndex);

        using JsonDocument document = JsonDocument.Parse(requestBody!);
        Assert.Equal(
            "AQID",
            document.RootElement
                .GetProperty("entries")[0]
                .GetProperty("command")
                .GetString());
    }

    [Fact]
    public async Task SendInstallSnapshotAsync_EncodesSnapshotData()
    {
        Uri? requestUri = null;
        string? requestBody = null;
        HttpMessageHandlerStub handler = new(
                async (request, cancellationToken) =>
                {
                    requestUri = request.RequestUri;
                    requestBody = await request.Content!.ReadAsStringAsync(
                        cancellationToken);
                    return new HttpResponseMessage(HttpStatusCode.OK)
                    {
                        Content = JsonContent.Create(
                            new InstallSnapshotResponse(3, true)),
                    };
                });
        using HttpClient client = new(handler);
        HttpRaftRpcTransport transport = new(
                client,
                _ => new Uri("https://node-b:8080"));

        InstallSnapshotResponse response =
                await transport.SendInstallSnapshotAsync(
                    "node-b",
                    new InstallSnapshotRequest(
                        "node-a",
                        3,
                        new RaftSnapshot(7, 2, new byte[] { 1, 2, 3, })),
                    TestContext.Current.CancellationToken);

        Assert.Equal(
                new Uri("https://node-b:8080/raft/install-snapshot"),
                requestUri);
        Assert.True(response.Success);
        using JsonDocument document = JsonDocument.Parse(requestBody!);
        Assert.Equal(
                "AQID",
                document.RootElement.GetProperty("data").GetString());
        Assert.Equal(
                7,
                document.RootElement
                    .GetProperty("lastIncludedIndex")
                    .GetInt64());
    }

    [Fact]
    public async Task SendRequestVoteAsync_UsesHttpPeerAddress()
    {
        Uri? requestUri = null;
        using HttpClient client = new(new HttpMessageHandlerStub(
            (request, _) =>
            {
                requestUri = request.RequestUri;
                return Task.FromResult(new HttpResponseMessage(
                    HttpStatusCode.OK)
                {
                    Content = JsonContent.Create(
                        new RequestVoteResponse(2, false)),
                });
            }));
        HttpRaftRpcTransport transport = new(
            client,
            _ => new Uri("http://node-c:9000/ignored/path"));

        await transport.SendRequestVoteAsync(
            "node-c",
            new RequestVoteRequest("node-a", 2, 0, 0),
            TestContext.Current.CancellationToken);

        Assert.Equal(
            new Uri("http://node-c:9000/raft/request-vote"),
            requestUri);
    }

    [Fact]
    public async Task SendRequestVoteAsync_RejectsInvalidPeerAddresses()
    {
        using HttpClient client = new(new HttpMessageHandlerStub(
            (_, _) => throw new InvalidOperationException(
                "The HTTP handler should not be called.")));
        CancellationToken cancellationToken =
            TestContext.Current.CancellationToken;

        HttpRaftRpcTransport relativeTransport = new(
            client,
            _ => new Uri("node-b", UriKind.Relative));
        await Assert.ThrowsAsync<ArgumentException>(async () =>
            await relativeTransport.SendRequestVoteAsync(
                "node-b",
                default,
                cancellationToken));

        HttpRaftRpcTransport unsupportedTransport = new(
            client,
            _ => new Uri("ftp://node-b"));
        await Assert.ThrowsAsync<ArgumentException>(async () =>
            await unsupportedTransport.SendRequestVoteAsync(
                "node-b",
                default,
                cancellationToken));

        HttpRaftRpcTransport nullAddressTransport = new(
            client,
            _ => null!);
        await Assert.ThrowsAsync<ArgumentNullException>(async () =>
            await nullAddressTransport.SendRequestVoteAsync(
                "node-b",
                default,
                cancellationToken));
    }

    [Fact]
    public async Task SendRequestVoteAsync_RejectsMissingPeerId()
    {
        using HttpClient client = new(new HttpMessageHandlerStub(
            (_, _) => throw new InvalidOperationException(
                "The HTTP handler should not be called.")));
        HttpRaftRpcTransport transport = new(
            client,
            _ => new Uri("https://node-b"));
        CancellationToken cancellationToken =
            TestContext.Current.CancellationToken;

        await Assert.ThrowsAsync<ArgumentNullException>(async () =>
            await transport.SendRequestVoteAsync(
                null!,
                default,
                cancellationToken));
        await Assert.ThrowsAsync<ArgumentException>(async () =>
            await transport.SendRequestVoteAsync(
                " ",
                default,
                cancellationToken));
    }

    [Fact]
    public async Task SendRequestVoteAsync_ThrowsForNonSuccessStatus()
    {
        using HttpClient client = new(new HttpMessageHandlerStub(
            (_, _) => Task.FromResult(new HttpResponseMessage(
                HttpStatusCode.ServiceUnavailable))));
        HttpRaftRpcTransport transport = new(
            client,
            _ => new Uri("https://node-b"));

        await Assert.ThrowsAsync<HttpRequestException>(async () =>
            await transport.SendRequestVoteAsync(
                "node-b",
                default,
                TestContext.Current.CancellationToken));
    }

    [Fact]
    public async Task SendAppendEntriesAsync_RejectsInvalidEntries()
    {
        using HttpClient client = new();
        HttpRaftRpcTransport transport = new(
            client,
            _ => new Uri("https://node-b"));
        CancellationToken cancellationToken =
            TestContext.Current.CancellationToken;

        await Assert.ThrowsAsync<ArgumentNullException>(async () =>
            await transport.SendAppendEntriesAsync(
                "node-b",
                default,
                cancellationToken));
        AppendEntriesRequest nullEntryRequest = new(
            "node-a",
            1,
            0,
            0,
            new IRaftLogEntry[] { null!, },
            0);
        await Assert.ThrowsAsync<ArgumentNullException>(async () =>
            await transport.SendAppendEntriesAsync(
                "node-b",
                nullEntryRequest,
                cancellationToken));
    }
}
