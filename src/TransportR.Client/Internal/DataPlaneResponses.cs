using TransportR.Protocol;

namespace TransportR.Client.Internal;

/// <summary>
/// Reads the hub's marks off data-plane HTTP responses so a proxy's 404 is not taken for the hub's.
/// </summary>
internal static class DataPlaneResponses
{
    public static bool IsHubRefusal(HttpResponseMessage response) =>
        response.Headers.Contains(WireRoutes.RefusedHeader);
}
