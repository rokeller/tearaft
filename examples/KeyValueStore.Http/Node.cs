using KeyValueStore.Http.Models;
using Microsoft.AspNetCore.Mvc;
using Microsoft.Extensions.Options;
using TeaSuite.Raft;

namespace KeyValueStore.Http;

internal sealed class Node
{
    internal const string ProposePath = "/raft/propose";
    internal const string StatusPath = "/raft/status";

    internal const string EntryPath = "/v1.0/kv/{*key}";

    private readonly ILogger<Node> _logger;
    private readonly HttpClient _client;
    private readonly RaftSettings _options;
    private readonly HttpRaftRpcTransport _transport;
    private readonly RaftNode _node;
    private readonly Dictionary<string, string> _kv = [with(StringComparer.Ordinal)];

    public Node(ILogger<Node> logger, HttpClient client, IOptions<RaftSettings> options)
    {
        _logger = logger;
        _client = client;
        _options = options.Value;
        _transport = new(client, ResolvePeer);
        _logger.LogWarning("Initializing node {Index} ({Id}) ...",
            _options.Id, _options.ClusterMembers[_options.Id]);
        _node = new(
            _options.ClusterMembers[_options.Id],
            _options.ClusterMembers,
            new FileRaftLogStore($".stores/{_options.Id}/log.bin"),
            new FileRaftStateStore($".stores/{_options.Id}/state.json"),
            _transport);
    }

    internal Task RunAsync(CancellationToken cancellationToken)
    {
        // Run both the Raft node and the KV store until cancelled/stopped.
        return Task.WhenAll(
            _node.RunAsync(cancellationToken),
            RefreshKVStoreAsync(cancellationToken)
        );
    }

    internal IEndpointRouteBuilder MapEndpoints(
        IEndpointRouteBuilder endpoints)
    {
        // Endpoints needed by the Raft node itself.
        endpoints.MapRaftRpcEndpoints(_node);

        // An endpoint for proposing new changes to the distributed log managed
        // by the Raft node - only the leader can commit such changes, so this
        // endpoint is used by other cluster members to send requests to the
        // leader.
        endpoints.MapPost(
            ProposePath,
            (ProposeCommandRequest request, CancellationToken cancellationToken) =>
                HandleProposeAsync(request, cancellationToken));
        // An endpoint to query the current status of the Raft cluster. Can be
        // queried on all cluster members.
        endpoints.MapGet(StatusPath, () => HandleStatusRequest());

        // Gets an entry of the KV store.
        endpoints.MapGet(EntryPath, (HttpContext context,
                                     [FromRoute] string key,
                                     CancellationToken cancellationToken) =>
                                     HandleGetEntryAsync(context, key, cancellationToken));
        // Upserts an entry in the KV store.
        endpoints.MapPut(EntryPath, ([FromRoute] string key,
                                     [FromBody] string value,
                                     CancellationToken cancellationToken) =>
                                     HandlePutEntryAsync(key, value, cancellationToken));
        // Deletes an entry from the KV store.
        endpoints.MapDelete(EntryPath, ([FromRoute] string key,
                                        CancellationToken cancellationToken) =>
                                        HandleDeleteEntryAsync(key, cancellationToken));

        return endpoints;
    }

    /// <summary>
    /// Proposes a new command to be added to the distributed log. If the local
    /// node is the leader, the command will be added locally. If another cluster
    /// member is the leader, the command will be forwarded to that member. If
    /// the cluster is without a leader, the operation will fail.
    /// </summary>
    /// <param name="command">
    /// The memory representation of the command to propose.
    /// </param>
    /// <param name="cancellationToken">
    /// The cancellation token.
    /// </param>
    /// <returns>
    /// An <see cref="RaftLogEntry"/> describing the commited command.
    /// </returns>
    /// <exception cref="InvalidOperationException">
    /// Thrown when the cluster doesn't have a leader.
    /// </exception>
    private async ValueTask<RaftLogEntry> ProposeAsync(
        ReadOnlyMemory<byte> command,
        CancellationToken cancellationToken)
    {
        cancellationToken.ThrowIfCancellationRequested();
        if (_node.LeaderId is null)
        {
            throw new InvalidOperationException("No leader");
        }
        if (_node.LeaderId == _node.Id)
        {
            return await _node.ProposeAsync(command, cancellationToken);
        }

        ProposeCommandResponse res = await ForwardCommandAsync(
            _node.LeaderId, command, cancellationToken);
        return new(res.Index, res.Term, command);
    }

    private ValueTask<IResult> HandleGetEntryAsync(
        HttpContext context,
        string key,
        CancellationToken cancellationToken)
    {
        cancellationToken.ThrowIfCancellationRequested();
        context.Response.Headers.Append("x-last-commit-index", _node.CommitIndex.ToString());
        if (_kv.TryGetValue(key, out string? value))
        {
            return ValueTask.FromResult(Results.Ok(value));
        }
        else
        {
            return ValueTask.FromResult(Results.NotFound());
        }
    }

    private Task<IResult> HandlePutEntryAsync(
        string key,
        string value,
        CancellationToken cancellationToken)
    {
        return HandleProposeCommandAsync(
            new(CommandKind.Set, key, value),
            cancellationToken);
    }

    private Task<IResult> HandleDeleteEntryAsync(
        string key,
        CancellationToken cancellationToken)
    {
        return HandleProposeCommandAsync(
            new(CommandKind.Delete, key, null),
            cancellationToken);
    }

    private async Task<IResult> HandleProposeCommandAsync(
        Command cmd,
        CancellationToken cancellationToken)
    {
        try
        {
            RaftLogEntry res = await ProposeAsync(cmd.ToMemory(), cancellationToken);
            return Results.Ok(new { res.Index, res.Term, });
        }
        catch (Exception ex)
        {
            return Results.BadRequest(ex);
        }
    }

    private async Task<IResult> HandleProposeAsync(
        ProposeCommandRequest request,
        CancellationToken cancellationToken)
    {
        RaftLogEntry res = await _node.ProposeAsync(request.Command, cancellationToken);
        return Results.Ok(ProposeCommandResponse.FromRaftLogEntry(res));
    }

    private IResult HandleStatusRequest()
    {
        return Results.Ok(
            new
            {
                node = new
                {
                    _node.Id,
                    _node.CurrentTerm,
                    Role = _node.Role.ToString(),
                    _node.LeaderId,
                    _node.CommitIndex,
                },
                store = new
                {
                    keys = _kv.Count,
                },
            }
        );
    }

    /// <summary>
    /// Periodically refreshes the in-memory representation of the KV store
    /// to account for recent changes.
    /// </summary>
    /// <param name="cancellationToken">
    /// The cancellation token.
    /// </param>
    /// <returns>
    /// A Task tracking the operation.
    /// </returns>
    private async Task RefreshKVStoreAsync(CancellationToken cancellationToken)
    {
        long nextIndex = 1; // The log index is one based.
        IReadOnlyList<IRaftLogEntry> entries = await _node
            .ReadCommittedEntriesAsync(nextIndex, cancellationToken);

        while (!cancellationToken.IsCancellationRequested)
        {
            if (entries.Count > 0)
            {
                nextIndex = entries[^1].Index + 1;
                foreach (IRaftLogEntry entry in entries)
                {
                    if (entry.IsNoOp)
                    {
                        continue;
                    }

                    Command? command = Command.FromMemory(entry.Command.Span);
                    if (command is { } cmd)
                    {
                        switch (cmd.Kind)
                        {
                            case CommandKind.Set:
                                _kv[cmd.Key] = cmd.Value!;
                                break;
                            case CommandKind.Delete:
                                _kv.Remove(cmd.Key);
                                break;
                            default:
                                _logger.LogError(
                                    "Unsupported command kind {CommandKind}", cmd.Kind);
                                break;
                        }
                    }
                }
            }
            else
            {
                await Task.Delay(250, cancellationToken);
            }
            entries = await _node.ReadCommittedEntriesAsync(
                nextIndex, cancellationToken);
        }
    }

    private Uri ResolvePeer(string peerId)
    {
        return new($"http://{peerId}");
    }

    private async Task<ProposeCommandResponse> ForwardCommandAsync(
        string peerId,
        ReadOnlyMemory<byte> command,
        CancellationToken cancellationToken)
    {
        Uri requestUri = GetRequestUri(peerId, ProposePath);
        ProposeCommandRequest req = new(command.ToArray());
        using HttpResponseMessage response = await _client.PostAsJsonAsync(
            requestUri,
            req,
            cancellationToken);
        response.EnsureSuccessStatusCode();

        return await response.Content.ReadFromJsonAsync<ProposeCommandResponse>(
            cancellationToken);
    }

    private Uri GetRequestUri(string peerId, string path)
    {
        Uri peerAddress = ResolvePeer(peerId);
        return new Uri(peerAddress, path);
    }
}
