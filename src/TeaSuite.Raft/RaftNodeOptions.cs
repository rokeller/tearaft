namespace TeaSuite.Raft;

/// <summary>
/// Configures a node's election and heartbeat timing.
/// </summary>
public sealed record RaftNodeOptions
{
    /// <summary>
    /// Gets the interval between leader heartbeat rounds.
    /// </summary>
    public TimeSpan HeartbeatInterval { get; init; } =
        TimeSpan.FromMilliseconds(50);

    /// <summary>
    /// Gets the shortest randomized election timeout.
    /// </summary>
    public TimeSpan MinimumElectionTimeout { get; init; } =
        TimeSpan.FromMilliseconds(150);

    /// <summary>
    /// Gets the longest randomized election timeout.
    /// </summary>
    public TimeSpan MaximumElectionTimeout { get; init; } =
        TimeSpan.FromMilliseconds(300);

    /// <summary>
    /// Validates that configured timeouts are positive and ordered.
    /// </summary>
    /// <exception cref="ArgumentOutOfRangeException">
    /// Thrown when an interval is non-positive or the maximum election
    /// timeout is less than the minimum.
    /// </exception>
    /// <exception cref="ArgumentException">
    /// Thrown when the heartbeat interval is not shorter than the minimum
    /// election timeout.
    /// </exception>
    internal void Validate()
    {
        if (HeartbeatInterval <= TimeSpan.Zero)
        {
            throw new ArgumentOutOfRangeException(
                nameof(HeartbeatInterval),
                "The heartbeat interval must be positive.");
        }

        if (MinimumElectionTimeout <= TimeSpan.Zero)
        {
            throw new ArgumentOutOfRangeException(
                nameof(MinimumElectionTimeout),
                "The minimum election timeout must be positive.");
        }

        if (MaximumElectionTimeout < MinimumElectionTimeout)
        {
            throw new ArgumentOutOfRangeException(
                nameof(MaximumElectionTimeout),
                "The maximum election timeout must be at least the minimum.");
        }

        if (HeartbeatInterval >= MinimumElectionTimeout)
        {
            throw new ArgumentException(
                "The heartbeat interval must be shorter than the minimum "
                + "election timeout.");
        }
    }
}
