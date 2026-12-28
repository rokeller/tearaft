# TeaSuite.Raft.GrpcTransport

This package provides an `IRaftRpcTransport` implementation and a gRPC service
for vote, append-entries, and install-snapshot RPCs.

Create one transport per node. The resolver maps peer IDs to absolute HTTP or
HTTPS gRPC addresses. The transport caches channels and must be disposed when
the node shuts down:

```csharp
RaftGrpcRpcTransport transport = new(
    peerId => new Uri(peerAddresses[peerId]));

var node = new RaftNode(
    nodeId,
    members,
    logStore,
    stateStore,
    transport);
```

In an ASP.NET Core gRPC host, register the node and map the provided service:

```csharp
builder.Services.AddGrpc(options =>
    options.MaxReceiveMessageSize = 64 * 1024 * 1024);
builder.Services.AddSingleton(node);

// After building the application:
app.MapGrpcService<RaftGrpcRpcService>();
```

Configure the server to support HTTP/2. Use HTTPS for production deployments;
cleartext HTTP/2 is useful for local development and tests. Set the receive
message limit to a value appropriate for the largest snapshot your cluster
will send.
