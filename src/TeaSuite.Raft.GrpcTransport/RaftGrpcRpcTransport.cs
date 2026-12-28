using Grpc.Core;
using Grpc.Net.Client;
using Protocol = TeaSuite.Raft.GrpcTransport.Protocol;

namespace TeaSuite.Raft;

/// <summary>
/// Sends Raft RPCs to peers over gRPC.
/// </summary>
/// <remarks>
/// This transport caches one gRPC channel per peer. Dispose it when the
/// transport is no longer used.
/// </remarks>
/// <param name="peerAddressResolver">
/// Resolves each peer identifier to an absolute HTTP or HTTPS base address.
/// </param>
/// <exception cref="ArgumentNullException">
/// Thrown when <paramref name="peerAddressResolver"/> is null.
/// </exception>
public sealed class RaftGrpcRpcTransport(
    Func<string, Uri> peerAddressResolver) : IRaftRpcTransport, IDisposable
{
    private readonly Lock _gate = new();
    private readonly Dictionary<string, GrpcChannel> _channels = [];
    private readonly Func<string, Uri> _peerAddressResolver =
        peerAddressResolver ??
        throw new ArgumentNullException(nameof(peerAddressResolver));
    private bool _disposed;

    /// <inheritdoc />
    public async ValueTask<RequestVoteResponse> SendRequestVoteAsync(
        string peerId,
        RequestVoteRequest request,
        CancellationToken cancellationToken = default)
    {
        Protocol.RaftRpc.RaftRpcClient client = GetClient(peerId);
        Protocol.RequestVoteResponse response = await AwaitResponseAsync(
            client.RequestVoteAsync(
                new Protocol.RequestVoteRequest
                {
                    CandidateId = request.CandidateId,
                    Term = request.Term,
                    LastLogIndex = request.LastLogIndex,
                    LastLogTerm = request.LastLogTerm,
                },
                cancellationToken: cancellationToken),
            cancellationToken).ConfigureAwait(false);

        return new RequestVoteResponse(response.Term, response.VoteGranted);
    }

    /// <inheritdoc />
    public async ValueTask<AppendEntriesResponse> SendAppendEntriesAsync(
        string peerId,
        AppendEntriesRequest request,
        CancellationToken cancellationToken = default)
    {
        Protocol.AppendEntriesRequest grpcRequest = new()
        {
            LeaderId = request.LeaderId,
            Term = request.Term,
            PreviousLogIndex = request.PreviousLogIndex,
            PreviousLogTerm = request.PreviousLogTerm,
            LeaderCommit = request.LeaderCommit,
        };
        foreach (IRaftLogEntry entry in request.Entries)
        {
            grpcRequest.Entries.Add(new Protocol.RaftLogEntry
            {
                Index = entry.Index,
                Term = entry.Term,
                Command = Google.Protobuf.ByteString.CopyFrom(entry.Command.Span),
                IsNoOp = entry.IsNoOp,
            });
        }

        Protocol.AppendEntriesResponse response =
            await AwaitResponseAsync(
                GetClient(peerId).AppendEntriesAsync(
                    grpcRequest,
                    cancellationToken: cancellationToken),
                cancellationToken).ConfigureAwait(false);

        return new AppendEntriesResponse(
            response.Term,
            response.Success,
            response.MatchIndex,
            response.ConflictIndex);
    }

    /// <inheritdoc />
    public async ValueTask<InstallSnapshotResponse> SendInstallSnapshotAsync(
        string peerId,
        InstallSnapshotRequest request,
        CancellationToken cancellationToken = default)
    {
        Protocol.InstallSnapshotResponse response =
            await AwaitResponseAsync(
                GetClient(peerId).InstallSnapshotAsync(
                    new Protocol.InstallSnapshotRequest
                    {
                        LeaderId = request.LeaderId,
                        Term = request.Term,
                        Snapshot = new Protocol.RaftSnapshot
                        {
                            LastIncludedIndex = request.Snapshot.LastIncludedIndex,
                            LastIncludedTerm = request.Snapshot.LastIncludedTerm,
                            Data = Google.Protobuf.ByteString.CopyFrom(
                                request.Snapshot.Data.Span),
                        },
                    },
                    cancellationToken: cancellationToken),
                cancellationToken).ConfigureAwait(false);

        return new InstallSnapshotResponse(response.Term, response.Success);
    }

    /// <summary>
    /// Disposes the cached gRPC channels.
    /// </summary>
    public void Dispose()
    {
        lock (_gate)
        {
            if (_disposed)
            {
                return;
            }

            _disposed = true;
            foreach (GrpcChannel channel in _channels.Values)
            {
                channel.Dispose();
            }

            _channels.Clear();
        }
    }

    private Protocol.RaftRpc.RaftRpcClient GetClient(string peerId)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(peerId);

        lock (_gate)
        {
            ObjectDisposedException.ThrowIf(_disposed, this);
            if (!_channels.TryGetValue(peerId, out GrpcChannel? channel))
            {
                Uri address = _peerAddressResolver(peerId);
                ValidateAddress(address);
                channel = GrpcChannel.ForAddress(address);
                _channels.Add(peerId, channel);
            }

            return new Protocol.RaftRpc.RaftRpcClient(channel);
        }
    }

    private static void ValidateAddress(Uri? address)
    {
        ArgumentNullException.ThrowIfNull(address);
        if (!address.IsAbsoluteUri ||
            (address.Scheme != Uri.UriSchemeHttp && address.Scheme != Uri.UriSchemeHttps))
        {
            throw new ArgumentException(
                "Peer addresses must be absolute HTTP or HTTPS URIs.",
                nameof(address));
        }
    }

    private static async Task<TResponse> AwaitResponseAsync<TResponse>(
        AsyncUnaryCall<TResponse> call,
        CancellationToken cancellationToken)
    {
        using (call)
        {
            try
            {
                return await call.ResponseAsync.ConfigureAwait(false);
            }
            catch (RpcException exception)
                when (exception.StatusCode == StatusCode.Cancelled)
            {
                throw new OperationCanceledException(
                    exception.Message,
                    exception,
                    cancellationToken);
            }
        }
    }
}
