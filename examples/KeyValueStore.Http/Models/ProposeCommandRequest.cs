namespace KeyValueStore.Http.Models;

internal readonly record struct ProposeCommandRequest(
    byte[] Command
)
{
}
