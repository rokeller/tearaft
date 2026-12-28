using Grpc.Core;
using Protocol = TeaSuite.Raft.GrpcTransport.Protocol;

namespace TeaSuite.Raft;

/// <summary>
/// Receives gRPC RPCs and dispatches them to a local Raft node.
/// </summary>
/// <param name="node">
/// The Raft node that handles incoming requests.
/// </param>
/// <exception cref="ArgumentNullException">
/// Thrown when <paramref name="node"/> is null.
/// </exception>
public sealed class RaftGrpcRpcService(RaftNode node)
    : Protocol.RaftRpc.RaftRpcBase
{
    private readonly RaftNode _node =
        node ?? throw new ArgumentNullException(nameof(node));

    /// <inheritdoc />
    public override async Task<Protocol.RequestVoteResponse> RequestVote(
        Protocol.RequestVoteRequest request,
        ServerCallContext context)
    {
        RequestVoteResponse response = await _node.HandleRequestVoteAsync(
            new RequestVoteRequest(
                request.CandidateId,
                request.Term,
                request.LastLogIndex,
                request.LastLogTerm),
            context.CancellationToken).ConfigureAwait(false);

        return new Protocol.RequestVoteResponse
        {
            Term = response.Term,
            VoteGranted = response.VoteGranted,
        };
    }

    /// <inheritdoc />
    public override async Task<Protocol.AppendEntriesResponse> AppendEntries(
        Protocol.AppendEntriesRequest request,
        ServerCallContext context)
    {
        AppendEntriesRequest raftRequest;
        try
        {
            raftRequest = CreateAppendEntriesRequest(request);
        }
        catch (ArgumentException exception)
        {
            throw InvalidRequest(exception);
        }

        AppendEntriesResponse response =
            await _node.HandleAppendEntriesAsync(
                raftRequest,
                context.CancellationToken).ConfigureAwait(false);
        return new Protocol.AppendEntriesResponse
        {
            Term = response.Term,
            Success = response.Success,
            MatchIndex = response.MatchIndex,
            ConflictIndex = response.ConflictIndex,
        };
    }

    /// <inheritdoc />
    public override async Task<Protocol.InstallSnapshotResponse>
        InstallSnapshot(
        Protocol.InstallSnapshotRequest request,
        ServerCallContext context)
    {
        InstallSnapshotRequest raftRequest;
        try
        {
            raftRequest = CreateInstallSnapshotRequest(request);
        }
        catch (ArgumentException exception)
        {
            throw InvalidRequest(exception);
        }

        InstallSnapshotResponse response =
            await _node.HandleInstallSnapshotAsync(
                raftRequest,
                context.CancellationToken).ConfigureAwait(false);
        return new Protocol.InstallSnapshotResponse
        {
            Term = response.Term,
            Success = response.Success,
        };
    }

    private static AppendEntriesRequest CreateAppendEntriesRequest(
        Protocol.AppendEntriesRequest request)
    {
        List<IRaftLogEntry> entries = new(request.Entries.Count);
        foreach (Protocol.RaftLogEntry entry in request.Entries)
        {
            if (entry.IsNoOp && !entry.Command.IsEmpty)
            {
                throw new ArgumentException(
                    "A no-op log entry cannot contain command data.");
            }

            entries.Add(entry.IsNoOp
                ? RaftLogEntry.CreateNoOp(entry.Index, entry.Term)
                : new RaftLogEntry(entry.Index, entry.Term, entry.Command.Memory));
        }

        return new AppendEntriesRequest(
            request.LeaderId,
            request.Term,
            request.PreviousLogIndex,
            request.PreviousLogTerm,
            entries,
            request.LeaderCommit);
    }

    private static InstallSnapshotRequest CreateInstallSnapshotRequest(
        Protocol.InstallSnapshotRequest request)
    {
        Protocol.RaftSnapshot snapshot = request.Snapshot;
        return new InstallSnapshotRequest(
            request.LeaderId,
            request.Term,
            new RaftSnapshot(
                snapshot.LastIncludedIndex,
                snapshot.LastIncludedTerm,
                snapshot.Data.Memory));
    }

    private static RpcException InvalidRequest(Exception exception)
    {
        return new RpcException(new Status(
            StatusCode.InvalidArgument,
            exception.Message));
    }
}
