# TeaSuite.Raft

TeaSuite.Raft provides a transport-neutral Raft consensus engine for .NET. It
implements leader election, vote and append-entry RPC handling, log replication,
and majority-based commit tracking. Applications provide cluster membership
and an `IRaftRpcTransport` for each node. `RaftNode.RunAsync` runs its
election and heartbeat timers.

Each node needs an `IRaftLogStore` and an `IRaftStateStore`. In-memory stores
are available for tests and ephemeral nodes; use `FileRaftLogStore` and
`FileRaftStateStore` to persist a node's log and its term/vote across restarts.
The log and state files must be unique to each node. The transport sends
outbound vote, append-entries, and install-snapshot RPCs. The receiving
application dispatches requests to the destination node's
`HandleRequestVoteAsync`, `HandleAppendEntriesAsync`, or
`HandleInstallSnapshotAsync` method and returns the resulting response.

```csharp
// rpcTransport is the application's IRaftRpcTransport implementation.
var node = new RaftNode(
    "node-a",
    ["node-a", "node-b", "node-c"],
    new FileRaftLogStore("/var/lib/my-app/node-a/raft.log"),
    new FileRaftStateStore("/var/lib/my-app/node-a/raft.state"),
    rpcTransport);

// Host this task for the node's lifetime; cancellation stops its timers.
await node.RunAsync(stoppingToken);
```

`ProposeAsync` returns the new log entry. A proposal becomes visible through
`ReadCommittedEntriesAsync` only after a quorum has replicated it. Leaders
append a current-term no-op when elected, allowing previously replicated
entries from earlier terms to become committed without waiting for a client
proposal. No-op entries appear in committed-entry reads and must be skipped by
the application state machine (`entry.IsNoOp`). Heartbeat and election timeouts
default to 50 ms and randomized 150-300 ms respectively; configure them with
`RaftNodeOptions`. This package does not provide a concrete network transport,
dynamic membership, or state-machine application; applications own those
integration concerns.

Applications can compact a committed log prefix with
`RaftNode.CreateSnapshotAsync`. The caller must serialize a consistent copy of
its state machine after applying every committed entry through the requested
index. On startup, read `GetSnapshotAsync`, restore that application state, and
resume `ReadCommittedEntriesAsync` at `LastIncludedIndex + 1`. Configure the
`snapshotInstaller` callback on `RaftNode` so a follower can apply snapshots
received from its leader. The log store atomically persists the snapshot with
its compacted prefix; `FileRaftLogStore` keeps both in its log file.

`InMemoryRaftRpcTransport` is provided for test applications that run multiple
Raft nodes inside the same process. It dispatches RPCs directly to registered
node instances; it is not suitable for production use or nodes in separate
processes. Implement `IRaftRpcTransport` with a network transport for those
deployments.
