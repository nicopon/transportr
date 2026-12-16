using TransportR.Hub;
using TransportR.Hub.Access;
using TransportR.Hub.Identity;

namespace TransportR.Tests;

/// <summary>
/// The admission of a registered client's routes holds even on a store of the host's own that still
/// resolves the connection id of a stream another one replaced.
/// </summary>
public class RegisteredCallerTests
{
    [Fact]
    public async Task AStreamWhoseRegistrationMovedToAnother_IsNotAdmitted_EvenByAStoreThatStillResolvesIt()
    {
        var store = new StaleIndexStore();
        var identities = new DevIdentityProvider(new DevIdentityOptions());
        var clientId = Guid.NewGuid();
        await store.SaveClientAsync(new ClientRegistration(clientId, "conn-old", ["senders"], null, null, DateTime.UtcNow));
        await store.SaveClientAsync(new ClientRegistration(clientId, "conn-new", ["senders"], null, null, DateTime.UtcNow));
        Assert.NotNull(await store.GetClientByConnectionIdAsync("conn-old"));

        Assert.Null(await RegisteredCaller.OfStreamAsync(store, identities, user: null, "conn-old", clientId));
        Assert.NotNull(await RegisteredCaller.OfStreamAsync(store, identities, user: null, "conn-new", clientId));
    }

    [Fact]
    public async Task UnauthenticatedCaller_TargetingAttestedRegistration_IsRefused_WhileDevRegistrationIsAdmitted()
    {
        var store = new InMemoryStateStore();
        var identities = new JwtIdentityProvider();
        var attested = new ClientRegistration(Guid.NewGuid(), "conn-attested", ["senders"], null, null, DateTime.UtcNow, Subject: "owner-principal");
        var dev = new ClientRegistration(Guid.NewGuid(), "conn-dev", ["dev"], null, null, DateTime.UtcNow, Subject: null);
        await store.SaveClientAsync(attested);
        await store.SaveClientAsync(dev);

        Assert.False(RegisteredCaller.Attests(identities, user: null, attested));
        Assert.Null(await RegisteredCaller.OfStreamAsync(store, identities, user: null, "conn-attested", attested.ClientId));

        Assert.True(RegisteredCaller.Attests(identities, user: null, dev));
        Assert.NotNull(await RegisteredCaller.OfStreamAsync(store, identities, user: null, "conn-dev", dev.ClientId));
    }

    /// <summary>
    /// A store that keeps every connection id it was given and resolves it to the current registration,
    /// the way the Redis store did before it evicted the old index.
    /// </summary>
    private sealed class StaleIndexStore : IStateStore
    {
        private readonly InMemoryStateStore _inner = new();
        private readonly Dictionary<string, Guid> _everyConnection = [];

        public Task<bool> SaveClientAsync(ClientRegistration client)
        {
            _everyConnection[client.ConnectionId] = client.ClientId;
            return _inner.SaveClientAsync(client);
        }

        public Task<ClientRegistration?> GetClientByConnectionIdAsync(string connectionId) =>
            _everyConnection.TryGetValue(connectionId, out var clientId)
                ? _inner.GetClientAsync(clientId)
                : Task.FromResult<ClientRegistration?>(null);

        public Task<ClientRegistration?> GetClientAsync(Guid clientId) => _inner.GetClientAsync(clientId);
        public Task<IReadOnlyList<ClientRegistration>> GetAllClientsAsync() => _inner.GetAllClientsAsync();
        public Task MarkDisconnectedAsync(string connectionId, DateTime whenUtc) => _inner.MarkDisconnectedAsync(connectionId, whenUtc);
        public Task DeleteClientAsync(Guid clientId) => _inner.DeleteClientAsync(clientId);
        public Task<ClientRegistration?> RenewClientAsync(Guid clientId, string? expectedSubject, IReadOnlySet<string> groups, DateTime? tokenExpiry) =>
            _inner.RenewClientAsync(clientId, expectedSubject, groups, tokenExpiry);
        public Task SaveSessionAsync(TransferSession session) => _inner.SaveSessionAsync(session);
        public Task<TransferSession?> GetSessionAsync(string transferId) => _inner.GetSessionAsync(transferId);
        public Task<int> CountTransfersOpenedByAsync(Guid senderId) => _inner.CountTransfersOpenedByAsync(senderId);
        public Task ExtendSessionExpiryAsync(string transferId, DateTime newExpiry) => _inner.ExtendSessionExpiryAsync(transferId, newExpiry);
        public Task DeleteSessionAsync(string transferId) => _inner.DeleteSessionAsync(transferId);
    }
}
