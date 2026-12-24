using System.Buffers.Text;
using System.Text;
using System.Text.Json;
using KeyValueStore.Http.Models;
using Microsoft.AspNetCore.Mvc;
using Microsoft.Extensions.Options;
using TeaSuite.Raft;

namespace KeyValueStore.Http;

internal sealed class Node
{
    internal const string ProposePath = "/raft/propose";
    internal const string StatusPath = "/raft/status";

    internal const string EntriesPath = "/v1.0/kv/";
    internal const string EntryPath = "/v1.0/kv/{*key}";
    private static readonly Encoding Utf8NoBom = new UTF8Encoding(encoderShouldEmitUTF8Identifier: false);
    private const long SnapshotInterval = 1_000;

    private readonly ILogger<Node> _logger;
    private readonly Lock _stateMachineGate = new();
    private readonly HttpClient _client;
    private readonly RaftSettings _options;
    private readonly HttpRaftRpcTransport _transport;
    private readonly RaftNode _node;
    private readonly Dictionary<string, string> _kv = [with(StringComparer.Ordinal)];
    private long _lastAppliedIndex;
    private long _lastSnapshotIndex;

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
            _transport,
            snapshotInstaller: InstallSnapshotAsync);
    }

    private long GetLastSnapshotIndex()
    {
        lock (_stateMachineGate)
        {
            return _lastSnapshotIndex;
        }
    }

    internal async Task RunAsync(CancellationToken cancellationToken)
    {
        RaftSnapshot? snapshot = await _node.GetSnapshotAsync(cancellationToken);
        if (snapshot is not null)
        {
            await InstallSnapshotAsync(snapshot, cancellationToken);
        }

        // Run both the Raft node and the KV store until cancelled/stopped.
        await Task.WhenAll(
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
        endpoints.MapGet(StatusPath, (CancellationToken cancellationToken) =>
                                      HandleStatusRequestAsync(cancellationToken));

        // Get the keys of the KV store.
        endpoints.MapGet(EntriesPath, (HttpContext context,
                                       [FromQuery] string? continuationToken,
                                       [FromQuery] int? pageSize,
                                       CancellationToken cancellationToken) =>
                                       HandleGetEntriesAsync(context, continuationToken, pageSize, cancellationToken));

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

    private ValueTask<IResult> HandleGetEntriesAsync(
        HttpContext context,
        string? continuationToken,
        int? pageSize,
        CancellationToken cancellationToken)
    {
        cancellationToken.ThrowIfCancellationRequested();
        context.Response.Headers.Append("x-last-commit-index", _node.CommitIndex.ToString());

        pageSize ??= 100;
        if (pageSize.Value > 1000)
        {
            pageSize = 1000;
        }

        IEnumerable<string> keys;
        string? continueAfterKey = null;
        if (!string.IsNullOrWhiteSpace(continuationToken))
        {
            continueAfterKey = DecodeContinuationToken(continuationToken);
        }

        List<string> resultKeys;
        lock (_stateMachineGate)
        {
            keys = _kv.Keys.Order(StringComparer.Ordinal);
            if (continueAfterKey is not null)
            {
                keys = keys
                    .SkipWhile(k => StringComparer.Ordinal.Compare(k, continueAfterKey) <= 0);
            }
            keys = keys.Take(pageSize.Value);
            resultKeys = [.. keys];
        }

        return ValueTask.FromResult(Results.Ok(
            new
            {
                data = resultKeys,
                continuationToken = resultKeys.Count == pageSize.Value ?
                    EncodeContinuationToken(resultKeys[^1]) : null,
            }
        ));
    }

    private ValueTask<IResult> HandleGetEntryAsync(
        HttpContext context,
        string key,
        CancellationToken cancellationToken)
    {
        cancellationToken.ThrowIfCancellationRequested();
        context.Response.Headers.Append("x-last-commit-index", _node.CommitIndex.ToString());
        lock (_stateMachineGate)
        {
            if (_kv.TryGetValue(key, out string? value))
            {
                return ValueTask.FromResult(Results.Ok(value));
            }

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

    private async Task<IResult> HandleStatusRequestAsync(
        CancellationToken cancellationToken
    )
    {
        RaftSnapshot? snapshot = await _node.GetSnapshotAsync(cancellationToken);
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
                    snapshot = new
                    {
                        snapshot?.LastIncludedIndex,
                        snapshot?.LastIncludedTerm,
                    },
                },
                store = new
                {
                    keys = GetKeyCount(),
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
        long lastSnapshotIndex = GetLastSnapshotIndex();
        IReadOnlyList<IRaftLogEntry> entries =
            await ReadAvailableCommittedEntriesAsync(cancellationToken);

        while (!cancellationToken.IsCancellationRequested)
        {
            if (entries.Count > 0)
            {
                long lastAppliedIndex;
                byte[]? snapshotData = null;
                lock (_stateMachineGate)
                {
                    foreach (IRaftLogEntry entry in entries)
                    {
                        if (entry.Index <= _lastAppliedIndex)
                        {
                            continue;
                        }

                        if (!entry.IsNoOp)
                        {
                            ApplyCommand(entry);
                        }

                        _lastAppliedIndex = entry.Index;
                    }

                    lastAppliedIndex = _lastAppliedIndex;
                    if (lastAppliedIndex - lastSnapshotIndex >= SnapshotInterval)
                    {
                        snapshotData = JsonSerializer.SerializeToUtf8Bytes(_kv);
                    }
                }

                if (snapshotData is not null)
                {
                    try
                    {
                        RaftSnapshot created =
                            await _node.CreateSnapshotAsync(
                                lastAppliedIndex,
                                snapshotData,
                                cancellationToken);
                        lastSnapshotIndex = created.LastIncludedIndex;
                    }
                    catch (ArgumentOutOfRangeException)
                    {
                        RaftSnapshot? installed =
                            await _node.GetSnapshotAsync(cancellationToken);
                        if (installed is null
                            || installed.LastIncludedIndex < lastAppliedIndex)
                        {
                            throw;
                        }

                        lastSnapshotIndex = installed.LastIncludedIndex;
                    }
                }
            }
            else
            {
                await Task.Delay(250, cancellationToken);
            }
            entries = await ReadAvailableCommittedEntriesAsync(
                cancellationToken);
        }
    }

    private async ValueTask<IReadOnlyList<IRaftLogEntry>>
        ReadAvailableCommittedEntriesAsync(
        CancellationToken cancellationToken)
    {
        while (true)
        {
            long nextIndex;
            lock (_stateMachineGate)
            {
                nextIndex = _lastAppliedIndex + 1;
            }

            try
            {
                return await _node.ReadCommittedEntriesAsync(
                    nextIndex, cancellationToken);
            }
            catch (InvalidOperationException)
                when (GetLastAppliedIndex() >= nextIndex)
            {
                // A snapshot advanced the state machine while the read waited.
            }
        }
    }

    private long GetLastAppliedIndex()
    {
        lock (_stateMachineGate)
        {
            return _lastAppliedIndex;
        }
    }

    private void ApplyCommand(IRaftLogEntry entry)
    {
        Command? command = Command.FromMemory(entry.Command.Span);
        if (command is not { } cmd)
        {
            return;
        }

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

    private ValueTask InstallSnapshotAsync(
        RaftSnapshot snapshot,
        CancellationToken cancellationToken)
    {
        cancellationToken.ThrowIfCancellationRequested();
        Dictionary<string, string>? state =
            JsonSerializer.Deserialize<Dictionary<string, string>>(
                snapshot.Data.Span);
        if (state is null)
        {
            throw new InvalidDataException("The key-value snapshot did not contain state.");
        }

        lock (_stateMachineGate)
        {
            if (snapshot.LastIncludedIndex > _lastAppliedIndex)
            {
                _kv.Clear();
                foreach ((string key, string value) in state)
                {
                    _kv[key] = value;
                }

                _lastAppliedIndex = snapshot.LastIncludedIndex;
            }

            _lastSnapshotIndex = Math.Max(_lastSnapshotIndex, snapshot.LastIncludedIndex);
        }

        return ValueTask.CompletedTask;
    }

    private int GetKeyCount()
    {
        lock (_stateMachineGate)
        {
            return _kv.Count;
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

    private static string EncodeContinuationToken(string marker)
    {
        byte[] buf = Utf8NoBom.GetBytes(marker);
        return Base64Url.EncodeToString(buf);
    }

    private static string DecodeContinuationToken(string token)
    {
        byte[] buf = Base64Url.DecodeFromChars(token);
        return Utf8NoBom.GetString(buf);
    }
}
