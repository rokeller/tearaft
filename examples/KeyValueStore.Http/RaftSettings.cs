namespace KeyValueStore.Http;

internal sealed record RaftSettings
{
    public required int Id { get; set; }
    public required string[] ClusterMembers { get; set; }
}
