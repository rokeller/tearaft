using KeyValueStore.Http;

var builder = WebApplication.CreateBuilder(args);

// Add services to the container.
// Learn more about configuring OpenAPI at https://aka.ms/aspnet/openapi
builder.Services
    .Configure<RaftSettings>(builder.Configuration.GetSection("Raft"))
    .AddOpenApi()
    .AddHttpClient<Node>()
    .ConfigureHttpClient(static (client) =>
    {
        client.DefaultRequestHeaders.UserAgent.Clear();
        client.DefaultRequestHeaders.UserAgent.Add(new("KVS.Http", "0.1"));
    })
    ;
builder.Logging.AddSimpleConsole(options =>
{
    options.SingleLine = true;
});


using WebApplication app = builder.Build();

// Configure the HTTP request pipeline.
if (app.Environment.IsDevelopment())
{
    app.MapOpenApi();
}

Node node = app.Services.GetRequiredService<Node>();
node.MapEndpoints(app);

using CancellationTokenSource cts = new();
Task raft = node.RunAsync(cts.Token);
await app.RunAsync();
cts.Cancel();
try
{
    await raft;
}
catch (OperationCanceledException)
{
}
Console.WriteLine("Done.");
