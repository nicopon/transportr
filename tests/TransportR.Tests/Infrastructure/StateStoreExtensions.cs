using TransportR.Hub;

namespace TransportR.Tests.Infrastructure;

internal static class StateStoreExtensions
{
    /// <summary>
    /// Has the store forget a registration the way an expiry does, its event stream left open: the connection
    /// is marked as gone for longer than any grace period.
    /// </summary>
    public static async Task ExpireClientAsync(this IStateStore store, Guid clientId)
    {
        var client = await store.GetClientAsync(clientId);
        await store.MarkDisconnectedAsync(client!.ConnectionId, DateTime.UtcNow.AddDays(-1));
    }
}
