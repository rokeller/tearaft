using System.Reflection;

namespace TeaSuite.Raft.UnitTests;

internal static class RaftNodeExtensions
{
    private static readonly Type RaftNode = typeof(RaftNode);
    private static readonly MethodInfo StartElectionAsync = GetPrivateMethod(nameof(StartElectionAsync));
    private static readonly MethodInfo ReplicatePeersAsync = GetPrivateMethod(nameof(ReplicatePeersAsync));

    public static ValueTask<bool> BeginElectionAsync(
        this RaftNode node,
        CancellationToken cancellationToken = default)
    {
        return (ValueTask<bool>)StartElectionAsync
                .Invoke(node, [false, cancellationToken,])!;
    }

    public static ValueTask ReplicateAsync(
        this RaftNode node,
        CancellationToken cancellationToken = default)
    {
        return (ValueTask)ReplicatePeersAsync
            .Invoke(node, [true, cancellationToken,])!;
    }

    private static MethodInfo GetPrivateMethod(string name)
    {
        return RaftNode.GetMethod(name, BindingFlags.Instance | BindingFlags.NonPublic)
            ?? throw new InvalidOperationException($"Method not found: {name}");
    }
}
