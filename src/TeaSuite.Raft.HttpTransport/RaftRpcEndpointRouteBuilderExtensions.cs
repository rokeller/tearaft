using Microsoft.AspNetCore.Builder;
using Microsoft.AspNetCore.Http;
using Microsoft.AspNetCore.Routing;

namespace TeaSuite.Raft;

/// <summary>
/// Maps the Raft RPC HTTP routes for an ASP.NET Core Minimal API application.
/// </summary>
public static class RaftRpcEndpointRouteBuilderExtensions
{
    /// <summary>
    /// Maps the Raft RPC routes at <c>/raft</c>.
    /// </summary>
    /// <param name="endpoints">
    /// The application's endpoint route builder.
    /// </param>
    /// <param name="node">
    /// The Raft node that handles incoming requests.
    /// </param>
    /// <returns>
    /// The route builder, for further endpoint configuration.
    /// </returns>
    /// <exception cref="ArgumentNullException">
    /// Thrown when an argument is null.
    /// </exception>
    public static IEndpointRouteBuilder MapRaftRpcEndpoints(
        this IEndpointRouteBuilder endpoints,
        RaftNode node)
    {
        ArgumentNullException.ThrowIfNull(endpoints);
        ArgumentNullException.ThrowIfNull(node);

        endpoints.MapPost(
            "/raft/request-vote",
            (RequestVoteRequest request, CancellationToken cancellationToken) =>
                node.HandleRequestVoteAsync(request, cancellationToken));
        endpoints.MapPost(
            "/raft/append-entries",
            (RaftAppendEntriesMessage request,
                CancellationToken cancellationToken) =>
                HandleAppendEntriesAsync(node, request, cancellationToken));
        endpoints.MapPost(
            "/raft/install-snapshot",
            (RaftInstallSnapshotMessage request,
                CancellationToken cancellationToken) =>
                HandleInstallSnapshotAsync(node, request, cancellationToken));

        return endpoints;
    }

    private static async Task<IResult> HandleAppendEntriesAsync(
        RaftNode node,
        RaftAppendEntriesMessage request,
        CancellationToken cancellationToken)
    {
        if (!request.TryCreateRequest(out AppendEntriesRequest raftRequest))
        {
            return Results.BadRequest();
        }

        AppendEntriesResponse response =
            await node.HandleAppendEntriesAsync(
                raftRequest,
                cancellationToken);
        return Results.Ok(response);
    }

    private static async Task<IResult> HandleInstallSnapshotAsync(
        RaftNode node,
        RaftInstallSnapshotMessage request,
        CancellationToken cancellationToken)
    {
        if (!request.TryCreateRequest(
                out InstallSnapshotRequest raftRequest))
        {
            return Results.BadRequest();
        }

        InstallSnapshotResponse response = await node.HandleInstallSnapshotAsync(
                raftRequest, cancellationToken);
        return Results.Ok(response);
    }
}
