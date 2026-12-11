namespace TransportR.Hub;

/// <summary>
/// Service for controlling data flow permissions between groups.
/// </summary>
/// <remarks>
/// Implement this interface to define custom authorization rules for
/// which groups can send data to other groups.
/// </remarks>
public interface IFlowControlService
{
    /// <summary>
    /// Whether a client of <paramref name="sourceGroups"/> may send to a client of
    /// <paramref name="targetGroups"/>. <see cref="DefaultFlowControlService"/> requires every target group
    /// to be within reach of at least one source group: content with any one of them, an implementation
    /// opens a receiver to whoever reaches the least protected of its groups.
    /// </summary>
    /// <param name="sourceGroups">All the groups of the sending client.</param>
    /// <param name="targetGroups">All the groups of the receiving client.</param>
    /// <returns>True if the transfer is allowed, false otherwise.</returns>
    bool CanSendTo(IReadOnlySet<string> sourceGroups, IReadOnlySet<string> targetGroups);
}

