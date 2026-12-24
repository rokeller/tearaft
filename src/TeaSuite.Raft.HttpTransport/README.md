# TeaSuite.Raft.HttpTransport

This package provides an `IRaftRpcTransport` implementation that sends Raft
RPCs as JSON over HTTP. It also provides server routes for ASP.NET Core
Minimal APIs and MVC applications. Both hosting options use the same routes:

* `POST /raft/request-vote`
* `POST /raft/append-entries`
* `POST /raft/install-snapshot`

Create the transport with an `HttpClient` and a resolver from Raft peer IDs to
absolute HTTP or HTTPS base addresses:

```csharp
var transport = new HttpRaftRpcTransport(
    httpClient,
    peerId => new Uri(peerAddresses[peerId]));
```

For Minimal APIs, map the routes to the local node:

```csharp
app.MapRaftRpcEndpoints(node);
```

For MVC, add the transport's controller assembly and map controllers. Register
the local node in dependency injection so `RaftRpcController` can receive it:

```csharp
builder.Services.AddSingleton(node);
builder.Services.AddControllers().AddRaftRpcControllers();

// After building the application:
app.MapControllers();
```

The append-entries endpoint serializes log commands as base64 JSON byte arrays
and reconstructs `RaftLogEntry` instances on receipt.
The install-snapshot endpoint transfers snapshot data as a base64 JSON byte
array and installs it through the node's configured snapshot callback.
