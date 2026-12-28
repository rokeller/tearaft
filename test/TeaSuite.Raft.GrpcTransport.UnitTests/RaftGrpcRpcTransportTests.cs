using System.Net;
using Grpc.Core;
using Grpc.Net.Client;
using Microsoft.AspNetCore.Builder;
using Microsoft.AspNetCore.Hosting;
using Microsoft.AspNetCore.Hosting.Server;
using Microsoft.AspNetCore.Hosting.Server.Features;
using Microsoft.AspNetCore.Server.Kestrel.Core;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;

namespace TeaSuite.Raft.GrpcTransport.UnitTests;

public sealed class RaftGrpcRpcTransportTests
{
    [Fact]
    public void Service_RequiresNode()
    {
        Assert.Throws<ArgumentNullException>(
            () => new RaftGrpcRpcService(null!));
    }

    [Fact]
    public async Task Transport_SendsAllRaftRpcKinds()
    {
        CancellationToken cancellationToken = TestContext.Current.CancellationToken;
        List<RaftSnapshot> installedSnapshots = [];
        RaftNode node = CreateNode((snapshot, _) =>
        {
            installedSnapshots.Add(snapshot);
            return ValueTask.CompletedTask;
        });
        (WebApplication application, Uri address) =
            await StartServerAsync(node, cancellationToken);
        await using WebApplication hostedApplication = application;
        int resolverCallCount = 0;
        using RaftGrpcRpcTransport transport = new(peerId =>
        {
            Assert.Equal("node-b", peerId);
            resolverCallCount++;
            return address;
        });

        RequestVoteResponse vote = await transport.SendRequestVoteAsync(
            "node-b",
            new RequestVoteRequest("node-a", 1, 0, 0),
            cancellationToken);
        Assert.Equal(1, vote.Term);
        Assert.True(vote.VoteGranted);

        AppendEntriesResponse append = await transport.SendAppendEntriesAsync(
            "node-b",
            new AppendEntriesRequest(
                "node-a",
                1,
                0,
                0,
                [
                    new RaftLogEntry(1, 1, new byte[] { 1, 2, }),
                    RaftLogEntry.CreateNoOp(2, 1),
                ],
                1),
            cancellationToken);
        Assert.True(append.Success);
        Assert.Equal(2, append.MatchIndex);

        InstallSnapshotResponse snapshot =
            await transport.SendInstallSnapshotAsync(
                "node-b",
                new InstallSnapshotRequest(
                    "node-a",
                    1,
                    new RaftSnapshot(3, 1, new byte[] { 3, 4, })),
                cancellationToken);
        Assert.True(snapshot.Success);
        Assert.Equal(1, snapshot.Term);
        Assert.Equal(1, resolverCallCount);
        Assert.Equal(
            new byte[] { 3, 4, },
            installedSnapshots.Single().Data.ToArray());
    }

    [Fact]
    public async Task ConstructorAndPeerAddress_ValidateArguments()
    {
        Assert.Throws<ArgumentNullException>(() => new RaftGrpcRpcTransport(null!));

        CancellationToken cancellationToken = TestContext.Current.CancellationToken;
        using RaftGrpcRpcTransport nullAddressTransport = new(_ => null!);
        await Assert.ThrowsAsync<ArgumentNullException>(async () =>
            await nullAddressTransport.SendRequestVoteAsync(
                "node-b",
                default,
                cancellationToken));

        using RaftGrpcRpcTransport relativeAddressTransport = new(
            _ => new Uri("node-b", UriKind.Relative));
        await Assert.ThrowsAsync<ArgumentException>(async () =>
            await relativeAddressTransport.SendRequestVoteAsync(
                "node-b",
                default,
                cancellationToken));

        using RaftGrpcRpcTransport unsupportedAddressTransport = new(
            _ => new Uri("ftp://node-b"));
        await Assert.ThrowsAsync<ArgumentException>(async () =>
            await unsupportedAddressTransport.SendRequestVoteAsync(
                "node-b",
                default,
                cancellationToken));
    }

    [Fact]
    public async Task SendRequestVoteAsync_RejectsEmptyPeerId()
    {
        using RaftGrpcRpcTransport transport = new(_ => new Uri("http://127.0.0.1:5000"));
        CancellationToken cancellationToken = TestContext.Current.CancellationToken;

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
    public async Task Dispose_IsIdempotentAndPreventsFurtherCalls()
    {
        RaftGrpcRpcTransport transport = new(_ => new Uri("http://127.0.0.1:5000"));

        transport.Dispose();
        transport.Dispose();

        await Assert.ThrowsAsync<ObjectDisposedException>(async () =>
            await transport.SendRequestVoteAsync(
                "node-b",
                default,
                TestContext.Current.CancellationToken));
    }

    [Fact]
    public async Task Service_RejectsMalformedAppendAndSnapshotRequests()
    {
        CancellationToken cancellationToken = TestContext.Current.CancellationToken;
        RaftNode node = CreateNode((_, _) => ValueTask.CompletedTask);
        (WebApplication application, Uri address) =
            await StartServerAsync(node, cancellationToken);
        await using WebApplication hostedApplication = application;
        using GrpcChannel channel = GrpcChannel.ForAddress(address);
        Protocol.RaftRpc.RaftRpcClient client = new(channel);

        RpcException invalidEntry = await Assert.ThrowsAsync<RpcException>(
            async () => await client.AppendEntriesAsync(
                new Protocol.AppendEntriesRequest
                {
                    LeaderId = "node-a",
                    Term = 1,
                    Entries =
                    {
                        new Protocol.RaftLogEntry
                        {
                            Index = 0,
                            Term = 1,
                        },
                    },
                },
                cancellationToken: cancellationToken).ResponseAsync);
        Assert.Equal(StatusCode.InvalidArgument, invalidEntry.StatusCode);

        RpcException invalidNoOp = await Assert.ThrowsAsync<RpcException>(
            async () => await client.AppendEntriesAsync(
                new Protocol.AppendEntriesRequest
                {
                    LeaderId = "node-a",
                    Term = 1,
                    Entries =
                    {
                        new Protocol.RaftLogEntry
                        {
                            Index = 1,
                            Term = 1,
                            IsNoOp = true,
                            Command = Google.Protobuf.ByteString.CopyFrom(
                                new byte[] { 1, }),
                        },
                    },
                },
                cancellationToken: cancellationToken).ResponseAsync);
        Assert.Equal(StatusCode.InvalidArgument, invalidNoOp.StatusCode);

        RpcException invalidSnapshot = await Assert.ThrowsAsync<RpcException>(
            async () => await client.InstallSnapshotAsync(
                new Protocol.InstallSnapshotRequest
                {
                    LeaderId = "node-a",
                    Term = 1,
                    Snapshot = new Protocol.RaftSnapshot
                    {
                        LastIncludedIndex = 0,
                    },
                },
                cancellationToken: cancellationToken).ResponseAsync);
        Assert.Equal(StatusCode.InvalidArgument, invalidSnapshot.StatusCode);
    }

    [Fact]
    public async Task Transport_PropagatesCancellation()
    {
        CancellationToken cancellationToken = TestContext.Current.CancellationToken;
        RaftNode node = CreateNode();
        (WebApplication application, Uri address) =
            await StartServerAsync(node, cancellationToken);
        await using WebApplication hostedApplication = application;
        using RaftGrpcRpcTransport transport = new(_ => address);
        using CancellationTokenSource cancellationSource = new();
        cancellationSource.Cancel();

        await Assert.ThrowsAnyAsync<OperationCanceledException>(async () =>
            await transport.SendRequestVoteAsync(
                "node-b",
                new RequestVoteRequest("node-a", 1, 0, 0),
                cancellationSource.Token));
    }

    private static RaftNode CreateNode(
        Func<RaftSnapshot, CancellationToken, ValueTask>? installer = null)
    {
        return new RaftNode(
            "node-b",
            ["node-a", "node-b"],
            new InMemoryRaftLogStore(),
            new InMemoryRaftStateStore(),
            new InMemoryRaftRpcTransport(),
            snapshotInstaller: installer);
    }

    private static async Task<(WebApplication Application, Uri Address)>
        StartServerAsync(
            RaftNode node,
            CancellationToken cancellationToken)
    {
        WebApplicationBuilder builder = WebApplication.CreateBuilder();
        builder.Logging.ClearProviders();
        builder.WebHost.ConfigureKestrel(options =>
            options.Listen(IPAddress.Loopback, 0, listen =>
                listen.Protocols = HttpProtocols.Http2));
        builder.Services.AddGrpc();
        builder.Services.AddSingleton(node);

        WebApplication application = builder.Build();
        application.MapGrpcService<RaftGrpcRpcService>();
        await application.StartAsync(cancellationToken);

        IServer server = application.Services.GetRequiredService<IServer>();
        IServerAddressesFeature addresses =
            server.Features.Get<IServerAddressesFeature>() ??
            throw new InvalidOperationException(
                "The gRPC server did not expose its bound address.");

        return (application, new Uri(addresses.Addresses.Single()));
    }
}
