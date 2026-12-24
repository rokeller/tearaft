using Microsoft.AspNetCore.Http;
using Microsoft.AspNetCore.Mvc;

namespace TeaSuite.Raft;

/// <summary>
/// Hosts Raft RPC routes in an ASP.NET Core MVC application.
/// </summary>
[ApiController]
[Route("raft")]
public sealed class RaftRpcController(RaftNode node) : ControllerBase
{
    private readonly RaftNode _node =
        node ?? throw new ArgumentNullException(nameof(node));

    /// <summary>
    /// Handles an incoming vote request.
    /// </summary>
    /// <param name="request">
    /// The vote request.
    /// </param>
    /// <returns>
    /// The vote response.
    /// </returns>
    [HttpPost("request-vote")]
    [ProducesResponseType<RequestVoteResponse>(StatusCodes.Status200OK)]
    public async Task<ActionResult<RequestVoteResponse>> RequestVoteAsync(
        [FromBody] RequestVoteRequest request)
    {
        return await _node.HandleRequestVoteAsync(
            request,
            HttpContext.RequestAborted);
    }

    /// <summary>
    /// Handles an incoming append-entries request.
    /// </summary>
    /// <param name="request">
    /// The append-entries request.
    /// </param>
    /// <returns>
    /// The append-entries response, or a bad-request result if the message
    /// contains invalid log entries.
    /// </returns>
    [HttpPost("append-entries")]
    [ProducesResponseType<AppendEntriesResponse>(StatusCodes.Status200OK)]
    [ProducesResponseType(StatusCodes.Status400BadRequest)]
    public async Task<ActionResult<AppendEntriesResponse>>
        AppendEntriesAsync([FromBody] RaftAppendEntriesMessage request)
    {
        if (!request.TryCreateRequest(out AppendEntriesRequest raftRequest))
        {
            return BadRequest();
        }

        return await _node.HandleAppendEntriesAsync(
            raftRequest,
            HttpContext.RequestAborted);
    }

    /// <summary>
    /// Handles an incoming snapshot installation request.
    /// </summary>
    /// <param name="request">
    /// The snapshot installation request.
    /// </param>
    /// <returns>
    /// The snapshot installation response, or a bad-request result if the
    /// message is malformed.
    /// </returns>
    [HttpPost("install-snapshot")]
    [ProducesResponseType<InstallSnapshotResponse>(StatusCodes.Status200OK)]
    [ProducesResponseType(StatusCodes.Status400BadRequest)]
    public async Task<ActionResult<InstallSnapshotResponse>>
        InstallSnapshotAsync(
        [FromBody] RaftInstallSnapshotMessage request)
    {
        if (!request.TryCreateRequest(
                out InstallSnapshotRequest raftRequest))
        {
            return BadRequest();
        }

        return await _node.HandleInstallSnapshotAsync(
            raftRequest,
            HttpContext.RequestAborted);
    }
}
