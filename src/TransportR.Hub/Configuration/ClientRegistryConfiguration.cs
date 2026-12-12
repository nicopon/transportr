namespace TransportR.Hub;

/// <summary>
/// Controls how long a client registration survives in the state store.
/// </summary>
/// <remarks>
/// <para>
/// A registration is not deleted when its events stream ends: on an unstable network the
/// same client usually reconnects within seconds under the same identifier, and removing it would
/// break a transfer that was about to resume. It is instead marked with
/// <see cref="ClientInfo.DisconnectedAtUtc"/> and given a grace period.
/// </para>
/// <para>
/// The two values below are the eviction policy that goes with that marker. Without one, the two
/// implementations fail in opposite directions: an in-memory registration lives forever, and a
/// Redis one disappears on a fixed timer whether or not the client is still there.
/// </para>
/// </remarks>
public sealed class ClientRegistryConfiguration
{
    /// <summary>
    /// How long a registration whose connection has dropped is kept before eviction.
    /// Default: 300 seconds. Zero or less is refused at startup.
    /// </summary>
    /// <remarks>
    /// This is the window in which a reconnecting client can claim its registration back. It
    /// matches <c>DataPlaneConfiguration.BridgeTimeoutSeconds</c> on purpose: there is no
    /// point keeping a registration alive longer than the transfer it would resume. Nothing
    /// enforces the match.
    /// </remarks>
    public int DisconnectedGraceSeconds { get; set; } = 300;

    /// <summary>
    /// How long a connected registration survives without a presence heartbeat from its stream.
    /// Default: 120 seconds. Applies to stores with server-side expiry (Redis); the in-memory store
    /// keeps connected registrations for the lifetime of the process.
    /// </summary>
    /// <remarks>
    /// <para>
    /// The bound on a registration whose hub died before it could mark it disconnected: until then
    /// discovery lists it as connected, with the affinity of the dead instance. Only the routes that
    /// resolve a client by its stream push it back, the presence heartbeat first.
    /// </para>
    /// <para>
    /// Refused at startup below <c>DataPlaneConfiguration.TransferInactivityTimeoutSeconds</c>: a
    /// stream may announce a presence heartbeat up to half of that, and the registration must outlive
    /// two of them. Expiring a client that is still connected removes it from discovery, and a caller
    /// that finds nobody fails outright rather than retrying.
    /// </para>
    /// </remarks>
    public int ConnectedTtlSeconds { get; set; } = 120;

    /// <summary>
    /// Whether client discovery (<c>GetReceiversAsync</c>) includes each registration's attested
    /// <see cref="ClientInfo.Subject"/>. Default: <c>false</c> (authorization remains group-scoped).
    /// </summary>
    public bool ExposeSubjectInDiscovery { get; set; }
}
