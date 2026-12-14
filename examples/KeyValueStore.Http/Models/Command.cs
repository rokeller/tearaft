using System.Text.Json;
using System.Text.Json.Serialization;

namespace KeyValueStore.Http.Models;

internal readonly record struct Command(
    CommandKind Kind,
    string Key,
    string? Value
)
{
    private static readonly JsonSerializerOptions JsonOptions = new()
    {
        DefaultIgnoreCondition = JsonIgnoreCondition.WhenWritingDefault,
        WriteIndented = false,
    };

    internal ReadOnlyMemory<byte> ToMemory()
    {
        return JsonSerializer.SerializeToUtf8Bytes(this, JsonOptions);
    }

    internal static Command? FromMemory(ReadOnlySpan<byte> json)
    {
        return JsonSerializer.Deserialize<Command>(json, JsonOptions);
    }
}
