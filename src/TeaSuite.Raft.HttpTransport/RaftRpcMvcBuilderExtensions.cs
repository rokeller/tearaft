using Microsoft.Extensions.DependencyInjection;

namespace TeaSuite.Raft;

/// <summary>
/// Registers the Raft RPC controller with ASP.NET Core MVC.
/// </summary>
public static class RaftRpcMvcBuilderExtensions
{
    /// <summary>
    /// Adds the assembly containing <see cref="RaftRpcController"/> to MVC's
    /// controller discovery.
    /// </summary>
    /// <param name="builder">
    /// The MVC builder.
    /// </param>
    /// <returns>
    /// The MVC builder, for further configuration.
    /// </returns>
    /// <exception cref="ArgumentNullException">
    /// Thrown when <paramref name="builder"/> is null.
    /// </exception>
    public static IMvcBuilder AddRaftRpcControllers(this IMvcBuilder builder)
    {
        ArgumentNullException.ThrowIfNull(builder);

        return builder.AddApplicationPart(
            typeof(RaftRpcController).Assembly);
    }
}
