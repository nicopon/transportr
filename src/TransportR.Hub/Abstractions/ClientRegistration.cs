namespace TransportR.Hub;

/// <summary>
/// Registration data for a connected client, stored in state store.
/// </summary>
/// <param name="Subject">
/// The identity the IdP attested to when the client registered. This is what the data plane compares a stream
/// caller against; a registration carrying null cannot be claimed by any authenticated caller.
/// </param>
public sealed record ClientRegistration(
    Guid ClientId,
    string ConnectionId,
    HashSet<string> Groups,
    string? AffinityToken,
    DateTime? TokenExpiry,
    DateTime RegisteredAt,
    DateTime? DisconnectedAtUtc = null,
    string? Subject = null)
{
    /// <summary>
    /// The cookie <see cref="AffinityToken"/> came in. A redirect to this client's instance names it: the
    /// client keeps its other cookies, and a load balancer routing on another name would send the request
    /// back. A registration without it is not redirected to.
    /// </summary>
    public string? AffinityCookieName { get; init; }
}
