using System.Net;
using System.Net.Http.Json;
using Microsoft.AspNetCore.Builder;
using Microsoft.AspNetCore.Hosting;
using Microsoft.AspNetCore.Hosting.Server;
using Microsoft.AspNetCore.Hosting.Server.Features;
using Microsoft.AspNetCore.Http;
using Microsoft.AspNetCore.Mvc;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;

namespace TeaSuite.Raft.HttpTransport.UnitTests;

public sealed class RaftRpcHostingTests
{
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task RpcRoutes_HandleCallsAndInvalidEntries(bool useMvc)
    {
        CancellationToken cancellationToken =
            TestContext.Current.CancellationToken;
        RaftNode node = CreateNode();
        (WebApplication application, Uri address) =
            await StartApplicationAsync(node, useMvc, cancellationToken);
        await using WebApplication hostedApplication = application;
        using HttpClient client = new();
        HttpRaftRpcTransport transport = new(client, _ => address);

        RequestVoteResponse vote = await transport.SendRequestVoteAsync(
            "node-a",
            new RequestVoteRequest("node-a", 1, 0, 0),
            cancellationToken);
        Assert.True(vote.VoteGranted);

        AppendEntriesResponse append =
            await transport.SendAppendEntriesAsync(
                "node-a",
                new AppendEntriesRequest(
                    "node-a",
                    1,
                    0,
                    0,
                    [new RaftLogEntry(1, 1, new byte[] { 1, 2, })],
                    1),
                cancellationToken);
        Assert.True(append.Success);
        Assert.Equal(1, append.MatchIndex);

        AppendEntriesResponse noOpAppend =
            await transport.SendAppendEntriesAsync(
                "node-a",
                new AppendEntriesRequest(
                    "node-a",
                    1,
                    1,
                    1,
                    [RaftLogEntry.CreateNoOp(2, 1)],
                    2),
                cancellationToken);
        Assert.True(noOpAppend.Success);
        IReadOnlyList<IRaftLogEntry> committedEntries =
            await node.ReadCommittedEntriesAsync(1, cancellationToken);
        Assert.Equal(2, committedEntries.Count);
        Assert.True(committedEntries[1].IsNoOp);

        InstallSnapshotResponse snapshotResponse =
            await transport.SendInstallSnapshotAsync(
                "node-a",
                new InstallSnapshotRequest(
                    "node-a",
                    1,
                    new RaftSnapshot(2, 1, new byte[] { 4, 5, })),
                cancellationToken);
        Assert.True(snapshotResponse.Success);

        using HttpResponseMessage invalidResponse =
            await client.PostAsJsonAsync(
                new Uri(address, "/raft/append-entries"),
                new RaftAppendEntriesMessage(
                    "node-a",
                    1,
                    0,
                    0,
                    null,
                    0),
                cancellationToken);
        Assert.Equal(HttpStatusCode.BadRequest, invalidResponse.StatusCode);
    }

    [Fact]
    public async Task Controller_RejectsMalformedAppendEntries()
    {
        RaftNode node = CreateNode();
        RaftRpcController controller = CreateController(node);
        RaftAppendEntriesMessage[] invalidMessages =
        [
            new(null, 1, 0, 0, [], 0),
            new("node-a", 1, 0, 0, null, 0),
            new("node-a", 1, 0, 0, [null], 0),
            new(
                "node-a",
                1,
                0,
                0,
                [new RaftLogEntryMessage(0, 1, [])],
                0),
            new(
                "node-a",
                1,
                0,
                0,
                [new RaftLogEntryMessage(1, -1, [])],
                0),
            new(
                "node-a",
                1,
                0,
                0,
                [new RaftLogEntryMessage(1, 1, null)],
                0),
        ];

        foreach (RaftAppendEntriesMessage message in invalidMessages)
        {
            ActionResult<AppendEntriesResponse> result =
                await controller.AppendEntriesAsync(message);

            Assert.IsType<BadRequestResult>(result.Result);
        }
    }

    [Fact]
    public void ControllerAndRegistration_RejectNullDependencies()
    {
        Assert.Throws<ArgumentNullException>(
            () => new RaftRpcController(null!));
        Assert.Throws<ArgumentNullException>(
            () => RaftRpcMvcBuilderExtensions.AddRaftRpcControllers(null!));

        WebApplication application =
            WebApplication.CreateBuilder().Build();
        using (application)
        {
            Assert.Throws<ArgumentNullException>(
                () =>
                    RaftRpcEndpointRouteBuilderExtensions
                        .MapRaftRpcEndpoints(null!, CreateNode()));
            Assert.Throws<ArgumentNullException>(
                () => application.MapRaftRpcEndpoints(null!));
        }
    }

    private static RaftNode CreateNode()
    {
        return new RaftNode(
            "node-b",
            ["node-a", "node-b"],
            new InMemoryRaftLogStore(),
            new InMemoryRaftStateStore(),
            new InMemoryRaftRpcTransport());
    }

    private static RaftRpcController CreateController(RaftNode node)
    {
        return new RaftRpcController(node)
        {
            ControllerContext = new ControllerContext
            {
                HttpContext = new DefaultHttpContext
                {
                    RequestAborted =
                        TestContext.Current.CancellationToken,
                },
            },
        };
    }

    private static async Task<(WebApplication Application, Uri Address)>
        StartApplicationAsync(
            RaftNode node,
            bool useMvc,
            CancellationToken cancellationToken)
    {
        WebApplicationBuilder builder = WebApplication.CreateBuilder();
        builder.Logging.ClearProviders();
        builder.WebHost.ConfigureKestrel(options =>
            options.Listen(IPAddress.Loopback, 0));

        if (useMvc)
        {
            builder.Services.AddSingleton(node);
            builder.Services.AddControllers().AddRaftRpcControllers();
        }

        WebApplication application = builder.Build();
        if (useMvc)
        {
            application.MapControllers();
        }
        else
        {
            application.MapRaftRpcEndpoints(node);
        }

        await application.StartAsync(cancellationToken);
        IServer server = application.Services.GetRequiredService<IServer>();
        IServerAddressesFeature addresses =
            server.Features.Get<IServerAddressesFeature>() ??
            throw new InvalidOperationException(
                "The HTTP server did not expose its bound address.");

        return (application, new Uri(addresses.Addresses.Single()));
    }
}
