using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Options;
using Microsoft.Extensions.Time.Testing;
using StackExchange.Redis;
using TransportR.Hub;
using TransportR.Storage.Redis;

namespace TransportR.Tests;

public sealed class RedisFixture : IAsyncLifetime
{
    private RedisServer? _redis;

    public IConnectionMultiplexer Multiplexer { get; private set; } = null!;
    public string ConnectionString => _redis!.ConnectionString;

    public async Task InitializeAsync()
    {
        var isCi = string.Equals(Environment.GetEnvironmentVariable("CI"), "true", StringComparison.OrdinalIgnoreCase);
        if (!RedisServer.IsAvailable && !isCi) return;

        _redis = await RedisServer.StartAsync();
        try
        {
            Multiplexer = await ConnectWhenPublishedAsync(_redis.ConnectionString);
        }
        catch
        {
            // xUnit does not dispose a fixture whose initialization failed, and the server would outlive the run.
            await _redis.DisposeAsync();
            _redis = null;
            throw;
        }
    }

    public async Task DisposeAsync()
    {
        Multiplexer?.Dispose();
        if (_redis != null) await _redis.DisposeAsync();
    }

    // A container answers from the inside before the port it publishes on the host does, and a
    // connect in that gap is refused at once rather than timing out.
    private static async Task<IConnectionMultiplexer> ConnectWhenPublishedAsync(string connectionString)
    {
        var deadline = DateTime.UtcNow + TimeSpan.FromSeconds(10);
        while (true)
        {
            try
            {
                return await ConnectionMultiplexer.ConnectAsync(connectionString);
            }
            catch (RedisConnectionException) when (DateTime.UtcNow < deadline)
            {
                await Task.Delay(50);
            }
        }
    }
}

/// <summary>
/// Integration tests for RedisStateStore, on a shared container, endpoint, or local redis-server (see <see cref="RedisServer"/>).
/// Tests are automatically skipped locally if none is available.
/// </summary>
[Trait("Category", "Integration")]
public class RedisStateStoreTests : IClassFixture<RedisFixture>
{
    private readonly RedisFixture _fixture;
    private readonly RedisStateStore _store;
    private readonly IConnectionMultiplexer _multiplexer;

    public RedisStateStoreTests(RedisFixture fixture)
    {
        _fixture = fixture;
        _multiplexer = fixture.Multiplexer;
        _store = fixture.Multiplexer is { } multiplexer ? new RedisStateStore(multiplexer) : null!;
    }

    // ========== Client Tests ==========

    [RedisAvailableFact]
    public async Task SaveClient_ThenGetClient_ReturnsClient()
    {
        var clientId = Guid.NewGuid();
        var connectionId = $"conn-{Guid.NewGuid()}";
        var client = CreateClient(clientId, connectionId);

        await _store.SaveClientAsync(client);
        var result = await _store.GetClientAsync(clientId);

        Assert.NotNull(result);
        Assert.Equal(clientId, result.ClientId);
        Assert.Equal(connectionId, result.ConnectionId);
    }

    [RedisAvailableFact]
    public async Task GetClientByConnectionId_ReturnsClient()
    {
        var clientId = Guid.NewGuid();
        var connectionId = $"conn-{Guid.NewGuid()}";
        var client = CreateClient(clientId, connectionId);
        await _store.SaveClientAsync(client);

        var result = await _store.GetClientByConnectionIdAsync(connectionId);

        Assert.NotNull(result);
        Assert.Equal(clientId, result.ClientId);
    }

    [RedisAvailableFact]
    public async Task GetClientByConnectionId_NotFound_ReturnsNull()
    {
        var result = await _store.GetClientByConnectionIdAsync($"non-existent-{Guid.NewGuid()}");
        Assert.Null(result);
    }

    [RedisAvailableFact]
    public async Task GetAllClients_ReturnsAllClients()
    {
        var client1 = CreateClient(Guid.NewGuid(), $"conn-{Guid.NewGuid()}");
        var client2 = CreateClient(Guid.NewGuid(), $"conn-{Guid.NewGuid()}");
        await _store.SaveClientAsync(client1);
        await _store.SaveClientAsync(client2);

        var all = await _store.GetAllClientsAsync();

        Assert.True(all.Count >= 2); // May have clients from other tests
    }

    [RedisAvailableFact]
    public async Task RenewClient_ReplacesTheGroupsAndTheExpiry_AndNothingElse()
    {
        var clientId = Guid.NewGuid();
        var connectionId = $"conn-renew-{Guid.NewGuid()}";
        await _store.SaveClientAsync(CreateClient(clientId, connectionId) with { Subject = "subject" });
        await _store.MarkDisconnectedAsync(connectionId, DateTime.UtcNow);
        var ttlBefore = await _multiplexer.GetDatabase().KeyTimeToLiveAsync($"transportr:clients:{clientId}");
        var newExpiry = DateTime.UtcNow.AddHours(2);

        var renewed = await _store.RenewClientAsync(clientId, "subject", new HashSet<string> { "other-group" }, newExpiry);

        Assert.NotNull(renewed);
        var stored = await _store.GetClientAsync(clientId);
        Assert.NotNull(stored);
        Assert.True(Math.Abs((stored.TokenExpiry!.Value - newExpiry).TotalSeconds) < 1);
        Assert.Equal(new[] { "other-group" }, stored.Groups);
        Assert.Equal(connectionId, stored.ConnectionId);
        Assert.NotNull(stored.DisconnectedAtUtc);
        Assert.Equal(clientId, (await _store.GetClientByConnectionIdAsync(connectionId))?.ClientId);

        // The grace of a dropped registration does not start over because its token was renewed.
        var ttlAfter = await _multiplexer.GetDatabase().KeyTimeToLiveAsync($"transportr:clients:{clientId}");
        Assert.True(ttlAfter <= ttlBefore);
    }

    [RedisAvailableFact]
    public async Task SaveClient_UnderAnotherSubject_IsRefused_AndChangesNothing()
    {
        var clientId = Guid.NewGuid();
        var ownerConnection = $"conn-owner-{Guid.NewGuid()}";
        var intruderConnection = $"conn-intruder-{Guid.NewGuid()}";
        Assert.True(await _store.SaveClientAsync(CreateClient(clientId, ownerConnection) with { Subject = "owner" }));

        Assert.False(await _store.SaveClientAsync(CreateClient(clientId, intruderConnection) with { Subject = "intruder" }));
        Assert.False(await _store.SaveClientAsync(CreateClient(clientId, intruderConnection)));

        Assert.Equal("owner", (await _store.GetClientAsync(clientId))?.Subject);
        Assert.Equal(clientId, (await _store.GetClientByConnectionIdAsync(ownerConnection))?.ClientId);
        Assert.Null(await _store.GetClientByConnectionIdAsync(intruderConnection));
    }

    [RedisAvailableFact]
    public async Task SaveClient_UnderTwoSubjectsAtOnce_LetsOneWin()
    {
        for (var round = 0; round < 50; round++)
        {
            var clientId = Guid.NewGuid();
            var saves = Enumerable.Range(0, 4)
                .Select(i => _store.SaveClientAsync(CreateClient(clientId, $"conn-{i}-{Guid.NewGuid()}") with { Subject = $"subject-{i}" }))
                .ToArray();
            var results = await Task.WhenAll(saves);

            var winner = Assert.Single(Enumerable.Range(0, 4), i => results[i]);
            Assert.Equal($"subject-{winner}", (await _store.GetClientAsync(clientId))?.Subject);
        }
    }

    [RedisAvailableFact]
    public async Task RenewClient_UnderAnotherSubject_ChangesNothing()
    {
        var clientId = Guid.NewGuid();
        await _store.SaveClientAsync(CreateClient(clientId, $"conn-owner-{Guid.NewGuid()}") with { Subject = "owner" });

        Assert.Null(await _store.RenewClientAsync(clientId, "intruder", new HashSet<string> { "g" }, DateTime.UtcNow.AddDays(1)));
        Assert.Null(await _store.RenewClientAsync(clientId, null, new HashSet<string> { "g" }, DateTime.UtcNow.AddDays(1)));

        var stored = await _store.GetClientAsync(clientId);
        Assert.Equal(new[] { "test-group" }, stored!.Groups);
    }

    [RedisAvailableFact]
    public async Task RenewClient_OfAnUnknownClient_ReturnsNull()
    {
        Assert.Null(await _store.RenewClientAsync(Guid.NewGuid(), "subject", new HashSet<string> { "g" }, null));
    }

    [RedisAvailableFact]
    public async Task MarkDisconnected_RacingARenewal_IsNotLost()
    {
        const int rounds = 200;
        var lost = 0;

        for (var round = 0; round < rounds; round++)
        {
            var clientId = Guid.NewGuid();
            var connectionId = $"conn-race-{Guid.NewGuid()}";
            await _store.SaveClientAsync(CreateClient(clientId, connectionId) with { Subject = "subject" });

            await Task.WhenAll(
                Task.Run(() => _store.RenewClientAsync(clientId, "subject", new HashSet<string> { "g" }, DateTime.UtcNow.AddHours(2))),
                Task.Run(() => _store.MarkDisconnectedAsync(connectionId, DateTime.UtcNow)));

            var stored = (await _store.GetClientAsync(clientId))!;
            if (stored.DisconnectedAtUtc == null) lost++;
            Assert.Equal(new[] { "g" }, stored.Groups);
        }

        Assert.Equal(0, lost);
    }

    [RedisAvailableFact]
    public async Task MarkDisconnected_MarksTheRegistrationOfThatConnection()
    {
        var clientId = Guid.NewGuid();
        var connectionId = $"conn-mark-{Guid.NewGuid()}";
        await _store.SaveClientAsync(CreateClient(clientId, connectionId));

        await _store.MarkDisconnectedAsync(connectionId, DateTime.UtcNow);

        var stored = await _store.GetClientAsync(clientId);
        Assert.NotNull(stored);
        Assert.NotNull(stored.DisconnectedAtUtc);
    }

    [RedisAvailableFact]
    public async Task MarkDisconnected_AfterTheClientReconnected_LeavesTheLiveRegistrationAlone()
    {
        // Same race as in memory. A store that kept the stale conn: index would let a resurrected
        // ConnectionId still answer Heartbeat with true, and the client would never learn it has to
        // register again.
        var clientId = Guid.NewGuid();
        var oldConnection = $"conn-old-{Guid.NewGuid()}";
        var newConnection = $"conn-new-{Guid.NewGuid()}";
        await _store.SaveClientAsync(CreateClient(clientId, oldConnection));
        await _store.SaveClientAsync(CreateClient(clientId, newConnection));

        await _store.MarkDisconnectedAsync(oldConnection, DateTime.UtcNow);

        var stored = await _store.GetClientAsync(clientId);
        Assert.NotNull(stored);
        Assert.Equal(newConnection, stored.ConnectionId);
        Assert.Null(stored.DisconnectedAtUtc);
    }

    // ========== Session Tests (HA) ==========

    [RedisAvailableFact]
    public async Task SaveSession_ThenGetSession_ReturnsSession()
    {
        var transferId = $"transfer-{Guid.NewGuid()}";
        var session = new TransferSession(transferId, Guid.NewGuid(), Guid.NewGuid(), DateTime.UtcNow, DateTime.UtcNow.AddMinutes(5));

        await _store.SaveSessionAsync(session);
        var result = await _store.GetSessionAsync(transferId);

        Assert.NotNull(result);
        Assert.Equal(session.SenderId, result.SenderId);
    }

    [RedisAvailableFact]
    public async Task GetSession_Expired_ReturnsNull()
    {
        // Expired 5 minutes ago
        var transferId = $"transfer-expired-{Guid.NewGuid()}";
        var session = new TransferSession(transferId, Guid.NewGuid(), Guid.NewGuid(), DateTime.UtcNow.AddMinutes(-10), DateTime.UtcNow.AddMinutes(-5));

        await _store.SaveSessionAsync(session);

        // Redis should have expired the key immediately or upon access
        var result = await _store.GetSessionAsync(transferId);

        Assert.Null(result);
    }

    [RedisAvailableFact]
    public async Task ExtendSessionExpiry_UpdatesTTL()
    {
        var transferId = $"transfer-extend-{Guid.NewGuid()}";
        var session = new TransferSession(transferId, Guid.NewGuid(), Guid.NewGuid(), DateTime.UtcNow, DateTime.UtcNow.AddSeconds(2)); // Short TTL
        await _store.SaveSessionAsync(session);

        var newExpiry = DateTime.UtcNow.AddHours(1);

        await _store.ExtendSessionExpiryAsync(transferId, newExpiry);

        var updated = await _store.GetSessionAsync(transferId);
        Assert.NotNull(updated);

        // Note: RedisStateStore implementation does NOT update the JSON payload for 'ExpiresAtUtc', only the Redis TTL.
        // So the returned object might still have old ExpiresAtUtc if we check property.
        // But the KEY exists.
        // The implementation detail: GetSessionAsync returns deserialized JSON. If JSON wasn't updated, ExpiresAtUtc is old.
        // But ExtendSessionExpiryAsync in RedisStateStore does `EXPIREAT`. It does NOT update the JSON.
        // So checking `updated.ExpiresAtUtc` would fail if we expect it to change.
        // We can check if the key is still there after the original expiry time passed.

        await Task.Delay(3000); // Wait longer than original TTL (2s)

        var resultAfterOriginalTTL = await _store.GetSessionAsync(transferId);
        Assert.NotNull(resultAfterOriginalTTL); // Should still be alive due to extension
    }

    [RedisAvailableFact]
    public async Task DeleteSession_RemovesSession()
    {
        var transferId = $"transfer-del-{Guid.NewGuid()}";
        var session = new TransferSession(transferId, Guid.NewGuid(), Guid.NewGuid(), DateTime.UtcNow, DateTime.UtcNow.AddMinutes(5));
        await _store.SaveSessionAsync(session);

        await _store.DeleteSessionAsync(transferId);

        Assert.Null(await _store.GetSessionAsync(transferId));
    }

    [RedisAvailableFact]
    public async Task CountTransfersOpenedBy_CountsOnlyTheLiveSessionsTheSenderOpenedItself()
    {
        var sender = Guid.NewGuid();
        TransferSession Session(string id, Guid senderId, bool openedBySender, TimeSpan lifetime) =>
            new($"{id}-{Guid.NewGuid()}", senderId, Guid.NewGuid(), DateTime.UtcNow, DateTime.UtcNow + lifetime) { OpenedBySender = openedBySender };

        var deleted = Session("deleted", sender, true, TimeSpan.FromMinutes(5));
        await _store.SaveSessionAsync(Session("open-1", sender, true, TimeSpan.FromMinutes(5)));
        await _store.SaveSessionAsync(Session("open-2", sender, true, TimeSpan.FromMinutes(5)));
        await _store.SaveSessionAsync(Session("by-the-host", sender, false, TimeSpan.FromMinutes(5)));
        await _store.SaveSessionAsync(Session("another-sender", Guid.NewGuid(), true, TimeSpan.FromMinutes(5)));
        await _store.SaveSessionAsync(deleted);
        await _store.SaveSessionAsync(Session("expiring", sender, true, TimeSpan.FromSeconds(2)));
        await _store.DeleteSessionAsync(deleted.TransferId);

        Assert.Equal(3, await _store.CountTransfersOpenedByAsync(sender));

        await Task.Delay(2500);
        Assert.Equal(2, await _store.CountTransfersOpenedByAsync(sender));
    }

    [RedisAvailableFact]
    public async Task SaveClient_PrunesExpiredClientIds_WithoutGetAllClients()
    {
        var prefix = $"c1a-clients-{Guid.NewGuid():N}:";
        var shortStore = new RedisStateStore(
            _multiplexer,
            Options.Create(new ClientRegistryConfiguration { ConnectedTtlSeconds = 1, DisconnectedGraceSeconds = 1 }),
            storeOptions: Options.Create(new RedisStateStoreOptions { KeyPrefix = prefix }));
        var longStore = new RedisStateStore(
            _multiplexer,
            Options.Create(new ClientRegistryConfiguration { ConnectedTtlSeconds = 60, DisconnectedGraceSeconds = 60 }),
            storeOptions: Options.Create(new RedisStateStoreOptions { KeyPrefix = prefix }));

        await shortStore.SaveClientAsync(CreateClient(Guid.NewGuid(), $"conn-expired-{Guid.NewGuid()}"));
        await Task.Delay(1500);
        await longStore.SaveClientAsync(CreateClient(Guid.NewGuid(), $"conn-live-{Guid.NewGuid()}"));

        var db = _multiplexer.GetDatabase();
        Assert.Equal(1, await db.SortedSetLengthAsync($"{prefix}client_ids"));
        var ttl = await db.KeyTimeToLiveAsync($"{prefix}client_ids");
        Assert.NotNull(ttl);
        Assert.True(ttl > TimeSpan.Zero);
    }

    [RedisAvailableFact]
    public async Task SaveSession_PrunesExpiredOpenedBy_AndExpiresIndexKey()
    {
        var prefix = $"c1a-opened-{Guid.NewGuid():N}:";
        var store = new RedisStateStore(
            _multiplexer,
            storeOptions: Options.Create(new RedisStateStoreOptions { KeyPrefix = prefix }));
        var sender = Guid.NewGuid();
        var receiver = Guid.NewGuid();

        await store.SaveSessionAsync(new TransferSession($"exp-{Guid.NewGuid()}", sender, receiver, DateTime.UtcNow, DateTime.UtcNow.AddSeconds(1))
        {
            OpenedBySender = true
        });
        await Task.Delay(1500);

        var db = _multiplexer.GetDatabase();
        Assert.False(await db.KeyExistsAsync($"{prefix}opened_by:{sender}"));

        await store.SaveSessionAsync(new TransferSession($"exp2-{Guid.NewGuid()}", sender, receiver, DateTime.UtcNow, DateTime.UtcNow.AddSeconds(1))
        {
            OpenedBySender = true
        });
        await Task.Delay(1500);
        await store.SaveSessionAsync(new TransferSession($"live-{Guid.NewGuid()}", sender, receiver, DateTime.UtcNow, DateTime.UtcNow.AddMinutes(1))
        {
            OpenedBySender = true
        });

        Assert.Equal(1, await db.SortedSetLengthAsync($"{prefix}opened_by:{sender}"));
    }

    [RedisAvailableFact]
    public async Task ExtendSessionExpiry_KeepsLongTransferInOpenedByCount()
    {
        var prefix = $"c1a-extend-{Guid.NewGuid():N}:";
        var writerStore = new RedisStateStore(
            _multiplexer,
            storeOptions: Options.Create(new RedisStateStoreOptions { KeyPrefix = prefix }));
        var extenderStore = new RedisStateStore(
            _multiplexer,
            storeOptions: Options.Create(new RedisStateStoreOptions { KeyPrefix = prefix }));
        var sender = Guid.NewGuid();
        var transferId = $"long-{Guid.NewGuid()}";

        await writerStore.SaveSessionAsync(new TransferSession(transferId, sender, Guid.NewGuid(), DateTime.UtcNow, DateTime.UtcNow.AddSeconds(1.5))
        {
            OpenedBySender = true
        });
        await extenderStore.ExtendSessionExpiryAsync(transferId, DateTime.UtcNow.AddMinutes(1));
        await Task.Delay(2000);

        Assert.Equal(1, await writerStore.CountTransfersOpenedByAsync(sender));
    }

    /// <summary>
    /// A hub that takes over a transfer older than its first expiry reads that expiry back with the
    /// session. Judged on it, the transfer would be dropped as expired by a hub that tracks enough
    /// others to prune, and stop counting against its sender while it runs.
    /// </summary>
    [RedisAvailableFact]
    public async Task ExtendSessionExpiry_KeepsAnAdoptedTransferCounted_OnAHubThatTracksManyOthers()
    {
        var clock = new FakeTimeProvider(DateTimeOffset.UtcNow);
        var options = Options.Create(new RedisStateStoreOptions { KeyPrefix = $"adopted-{Guid.NewGuid():N}:" });
        var openingHub = new RedisStateStore(_multiplexer, timeProvider: clock, storeOptions: options);
        var adoptingHub = new RedisStateStore(_multiplexer, timeProvider: clock, storeOptions: options);
        var sender = Guid.NewGuid();

        DateTime InFiveMinutes() => clock.GetUtcNow().UtcDateTime.AddMinutes(5);
        TransferSession Session(string id, Guid senderId) =>
            new(id, senderId, Guid.NewGuid(), clock.GetUtcNow().UtcDateTime, InFiveMinutes()) { OpenedBySender = true };

        await openingHub.SaveSessionAsync(Session("adopted", sender));
        clock.Advance(TimeSpan.FromMinutes(4));
        await openingHub.ExtendSessionExpiryAsync("adopted", InFiveMinutes());
        clock.Advance(TimeSpan.FromMinutes(2));

        // More than the store tracks before it prunes, all of them live.
        await Task.WhenAll(Enumerable.Range(0, 300).Select(i => adoptingHub.SaveSessionAsync(Session($"other-{i}", Guid.NewGuid()))));
        Assert.NotNull(await adoptingHub.GetSessionAsync("adopted"));
        await adoptingHub.ExtendSessionExpiryAsync("adopted", InFiveMinutes());

        // Past the expiry the opening hub gave it, within the one the adopting hub did.
        clock.Advance(TimeSpan.FromMinutes(4));
        Assert.Equal(1, await adoptingHub.CountTransfersOpenedByAsync(sender));
    }

    [RedisAvailableFact]
    public async Task GetClientByConnectionId_RefreshesClientIdsScore_ForLongLivedConnectedClient()
    {
        var prefix = $"c1a-heartbeat-{Guid.NewGuid():N}:";
        var store = new RedisStateStore(
            _multiplexer,
            Options.Create(new ClientRegistryConfiguration { ConnectedTtlSeconds = 2, DisconnectedGraceSeconds = 2 }),
            storeOptions: Options.Create(new RedisStateStoreOptions { KeyPrefix = prefix }));

        var client1 = CreateClient(Guid.NewGuid(), $"conn-1-{Guid.NewGuid()}");
        await store.SaveClientAsync(client1);
        await Task.Delay(1100);
        Assert.NotNull(await store.GetClientByConnectionIdAsync(client1.ConnectionId));

        await Task.Delay(1100);
        await store.SaveClientAsync(CreateClient(Guid.NewGuid(), $"conn-2-{Guid.NewGuid()}"));

        var all = await store.GetAllClientsAsync();
        Assert.Contains(all, c => c.ClientId == client1.ClientId);
    }

    [RedisAvailableFact]
    public async Task MarkDisconnected_AlignsConnectionIndexTtlToGrace()
    {
        var store = StoreWith(connectedTtlSeconds: 3600, graceSeconds: 60);
        var clientId = Guid.NewGuid();
        var connectionId = $"conn-grace-{Guid.NewGuid()}";
        await store.SaveClientAsync(CreateClient(clientId, connectionId));

        await store.MarkDisconnectedAsync(connectionId, DateTime.UtcNow);

        var connTtl = await _multiplexer.GetDatabase().KeyTimeToLiveAsync($"transportr:conn:{connectionId}");
        Assert.NotNull(connTtl);
        Assert.True(connTtl <= TimeSpan.FromSeconds(60), $"Expected conn index TTL to align with grace (<= 60s), got {connTtl}");
    }

    // ========== Helpers ==========

    private static ClientRegistration CreateClient(Guid clientId, string connectionId)
    {
        return new ClientRegistration(
            clientId,
            connectionId,
            new HashSet<string> { "test-group" },
            null,
            DateTime.UtcNow.AddHours(1),
            DateTime.UtcNow);
    }

    // ---- Registration lifetime ----

    private RedisStateStore StoreWith(int connectedTtlSeconds, int graceSeconds) =>
        new(_multiplexer, Options.Create(new ClientRegistryConfiguration
        {
            ConnectedTtlSeconds = connectedTtlSeconds,
            DisconnectedGraceSeconds = graceSeconds
        }));

    [RedisAvailableFact]
    public async Task SaveClient_UsesTheConnectedTtl_WhenStillConnected()
    {
        // Arrange
        var store = StoreWith(connectedTtlSeconds: 3600, graceSeconds: 60);
        var clientId = Guid.NewGuid();

        // Act
        await store.SaveClientAsync(
            new ClientRegistration(clientId, $"conn-{Guid.NewGuid()}", ["senders"], null, null, DateTime.UtcNow));

        // Assert: a connected client must not be evicted on a short timer - idling between
        // transfers is not the same as being gone.
        var ttl = await _multiplexer.GetDatabase().KeyTimeToLiveAsync($"transportr:clients:{clientId}");
        Assert.NotNull(ttl);
        Assert.True(ttl > TimeSpan.FromMinutes(30), $"Expected the connected TTL, got {ttl}");
    }

    [RedisAvailableFact]
    public async Task SaveClient_UsesTheGrace_OnceDisconnected()
    {
        // Arrange
        var store = StoreWith(connectedTtlSeconds: 3600, graceSeconds: 60);
        var clientId = Guid.NewGuid();

        // Act: what OnDisconnectedAsync writes.
        await store.SaveClientAsync(
            new ClientRegistration(clientId, $"conn-{Guid.NewGuid()}", ["senders"], null, null, DateTime.UtcNow, DateTime.UtcNow));

        // Assert: kept long enough for a reconnect to claim it back, then evicted by Redis.
        var ttl = await _multiplexer.GetDatabase().KeyTimeToLiveAsync($"transportr:clients:{clientId}");
        Assert.NotNull(ttl);
        Assert.True(ttl <= TimeSpan.FromSeconds(60), $"Expected the grace TTL, got {ttl}");
    }

    [RedisAvailableFact]
    public async Task GetClientByConnectionId_PushesTheExpiryBack_ForAConnectedClient()
    {
        // Arrange: a registration already close to expiring.
        var store = StoreWith(connectedTtlSeconds: 3600, graceSeconds: 60);
        var clientId = Guid.NewGuid();
        var connectionId = $"conn-{Guid.NewGuid()}";
        await store.SaveClientAsync(
            new ClientRegistration(clientId, connectionId, ["senders"], null, null, DateTime.UtcNow));

        var db = _multiplexer.GetDatabase();
        await db.KeyExpireAsync($"transportr:clients:{clientId}", TimeSpan.FromSeconds(30));
        await db.KeyExpireAsync($"transportr:conn:{connectionId}", TimeSpan.FromSeconds(30));

        // Act: the hub resolves the client by connection on every call it makes.
        var found = await store.GetClientByConnectionIdAsync(connectionId);

        // Assert
        Assert.NotNull(found);
        var ttl = await db.KeyTimeToLiveAsync($"transportr:clients:{clientId}");
        Assert.True(ttl > TimeSpan.FromMinutes(30), $"Expected the expiry to be pushed back, got {ttl}");
    }

    [RedisAvailableFact]
    public async Task SaveClient_OnReconnect_TheOldConnectionIdNoLongerResolves()
    {
        var clientId = Guid.NewGuid();
        var oldConnection = $"conn-old-{Guid.NewGuid()}";
        var newConnection = $"conn-new-{Guid.NewGuid()}";
        await _store.SaveClientAsync(CreateClient(clientId, oldConnection));

        await _store.SaveClientAsync(CreateClient(clientId, newConnection));

        Assert.Null(await _store.GetClientByConnectionIdAsync(oldConnection));
        Assert.False(await _multiplexer.GetDatabase().KeyExistsAsync($"transportr:conn:{oldConnection}"));
        Assert.Equal(newConnection, (await _store.GetClientByConnectionIdAsync(newConnection))!.ConnectionId);
    }

    [RedisAvailableFact]
    public async Task GetClientByConnectionId_OfAReplacedStream_ReturnsNull_AndLeavesTheExpiryAlone()
    {
        var store = StoreWith(connectedTtlSeconds: 3600, graceSeconds: 60);
        var clientId = Guid.NewGuid();
        var oldConnection = $"conn-old-{Guid.NewGuid()}";
        await store.SaveClientAsync(CreateClient(clientId, $"conn-new-{Guid.NewGuid()}"));

        // An index the eviction missed: two saves that raced, or an instance that predates it.
        var db = _multiplexer.GetDatabase();
        await db.StringSetAsync($"transportr:conn:{oldConnection}", clientId.ToString());
        await db.KeyExpireAsync($"transportr:clients:{clientId}", TimeSpan.FromSeconds(30));

        Assert.Null(await store.GetClientByConnectionIdAsync(oldConnection));
        var ttl = await db.KeyTimeToLiveAsync($"transportr:clients:{clientId}");
        Assert.True(ttl <= TimeSpan.FromSeconds(30), $"Expected the expiry left alone, got {ttl}");
    }

    [RedisAvailableFact]
    public async Task KeyPrefix_IsolatesClientsAndSessionsBetweenTenants()
    {
        var storeA = new RedisStateStore(_multiplexer, storeOptions: Options.Create(new RedisStateStoreOptions { KeyPrefix = "appA:" }));
        var storeB = new RedisStateStore(_multiplexer, storeOptions: Options.Create(new RedisStateStoreOptions { KeyPrefix = "appB:" }));

        var clientId = Guid.NewGuid();
        await storeA.SaveClientAsync(CreateClient(clientId, $"conn-a-{Guid.NewGuid()}"));

        Assert.NotNull(await storeA.GetClientAsync(clientId));
        Assert.Null(await storeB.GetClientAsync(clientId));
        Assert.True(await _multiplexer.GetDatabase().KeyExistsAsync($"appA:clients:{clientId}"));
    }

    [RedisAvailableFact]
    public async Task UseRedisStore_SupportsExistingDiMultiplexer_Instance_AndConfigurationOptions()
    {
        // Existing multiplexer in DI
        var servicesFromDi = new ServiceCollection();
        servicesFromDi.AddSingleton(_multiplexer);
        servicesFromDi.AddDataHub().UseRedisStore(o => o.KeyPrefix = "di:");
        using (var sp = servicesFromDi.BuildServiceProvider())
        {
            Assert.Same(_multiplexer, sp.GetRequiredService<IConnectionMultiplexer>());
            Assert.IsType<RedisStateStore>(sp.GetRequiredService<IStateStore>());
            Assert.Equal("di:", sp.GetRequiredService<IOptions<RedisStateStoreOptions>>().Value.KeyPrefix);
        }

        // Provided multiplexer instance must not overwrite a pre-existing DI multiplexer
        var hostMultiplexer = System.Reflection.DispatchProxy.Create<IConnectionMultiplexer, NoopMultiplexerProxy>();
        var servicesInstance = new ServiceCollection();
        servicesInstance.AddSingleton(hostMultiplexer);
        servicesInstance.AddDataHub().UseRedisStore(_multiplexer, o => o.KeyPrefix = "inst:");
        using (var sp = servicesInstance.BuildServiceProvider())
        {
            Assert.Same(hostMultiplexer, sp.GetRequiredService<IConnectionMultiplexer>());
            var store = Assert.IsType<RedisStateStore>(sp.GetRequiredService<IStateStore>());
            var probeId = Guid.NewGuid();
            await store.SaveClientAsync(CreateClient(probeId, $"conn-inst-{Guid.NewGuid()}"));
            Assert.NotNull(await store.GetClientAsync(probeId));
            Assert.Equal("inst:", sp.GetRequiredService<IOptions<RedisStateStoreOptions>>().Value.KeyPrefix);
        }

        // ConfigurationOptions overload must not overwrite a pre-existing DI multiplexer
        var configOptions = ConfigurationOptions.Parse(_fixture.ConnectionString);
        var servicesConfig = new ServiceCollection();
        servicesConfig.AddSingleton(hostMultiplexer);
        servicesConfig.AddDataHub().UseRedisStore(configOptions, o => o.KeyPrefix = "cfg:");
        using (var sp = servicesConfig.BuildServiceProvider())
        {
            Assert.Same(hostMultiplexer, sp.GetRequiredService<IConnectionMultiplexer>());
            Assert.IsType<RedisStateStore>(sp.GetRequiredService<IStateStore>());
            Assert.Equal("cfg:", sp.GetRequiredService<IOptions<RedisStateStoreOptions>>().Value.KeyPrefix);
        }

        // Null KeyPrefix fails options validation
        var servicesInvalid = new ServiceCollection();
        servicesInvalid.AddDataHub().UseRedisStore(_multiplexer, o => o.KeyPrefix = null!);
        using var invalidSp = servicesInvalid.BuildServiceProvider();
        Assert.Throws<OptionsValidationException>(() => invalidSp.GetRequiredService<IOptions<RedisStateStoreOptions>>().Value);

        // ConnectionString overload with empty KeyPrefix stores unprefixed keys and disposes its private multiplexer on shutdown
        var servicesConnStr = new ServiceCollection();
        servicesConnStr.AddDataHub().UseRedisStore(_fixture.ConnectionString, o => o.KeyPrefix = "");
        var unprefixedId = Guid.NewGuid();
        await using (var sp = servicesConnStr.BuildServiceProvider())
        {
            Assert.Null(sp.GetService<IConnectionMultiplexer>());
            var store = Assert.IsType<RedisStateStore>(sp.GetRequiredService<IStateStore>());
            await store.SaveClientAsync(CreateClient(unprefixedId, $"conn-empty-{Guid.NewGuid()}"));
            Assert.True(await _multiplexer.GetDatabase().KeyExistsAsync($"clients:{unprefixedId}"));
        }

        // Null KeyPrefix with connectionString fails before opening a multiplexer
        var servicesBadConnStr = new ServiceCollection();
        servicesBadConnStr.AddDataHub().UseRedisStore("127.0.0.1:1,abortConnect=true", o => o.KeyPrefix = null!);
        await using var badSp = servicesBadConnStr.BuildServiceProvider();
        Assert.Throws<OptionsValidationException>(() => badSp.GetRequiredService<IStateStore>());
    }

    [RedisAvailableFact]
    public async Task RedisStateStore_DisposeAndDisposeAsync_OnlyDisposeOwnedMultiplexer()
    {
        var tracker = new TrackingMultiplexerState();
        var proxy = System.Reflection.DispatchProxy.Create<IConnectionMultiplexer, TrackingMultiplexerProxy>();
        ((TrackingMultiplexerProxy)(object)proxy).State = tracker;

        Assert.Throws<ArgumentException>(() => new RedisStateStore(proxy, storeOptions: Options.Create(new RedisStateStoreOptions { KeyPrefix = null! })));

        var unowned = new RedisStateStore(proxy);
        unowned.Dispose();
        await unowned.DisposeAsync();
        Assert.Equal(0, tracker.DisposeCalls);
        Assert.Equal(0, tracker.DisposeAsyncCalls);

        var ownedSync = new RedisStateStore(proxy, ownsConnection: true);
        ownedSync.Dispose();
        ownedSync.Dispose();
        await ownedSync.DisposeAsync();
        Assert.Equal(1, tracker.DisposeCalls);
        Assert.Equal(0, tracker.DisposeAsyncCalls);

        var ownedAsync = new RedisStateStore(proxy, ownsConnection: true);
        await ownedAsync.DisposeAsync();
        await ownedAsync.DisposeAsync();
        ownedAsync.Dispose();
        Assert.Equal(1, tracker.DisposeCalls);
        Assert.Equal(1, tracker.DisposeAsyncCalls);
    }

    private sealed class TrackingMultiplexerState
    {
        public int DisposeCalls;
        public int DisposeAsyncCalls;
    }

    private class TrackingMultiplexerProxy : System.Reflection.DispatchProxy
    {
        public TrackingMultiplexerState State { get; set; } = new();

        protected override object? Invoke(System.Reflection.MethodInfo? targetMethod, object?[]? args) =>
            targetMethod?.Name switch
            {
                nameof(IDisposable.Dispose) => Increment(ref State.DisposeCalls),
                nameof(IAsyncDisposable.DisposeAsync) => IncrementAsync(ref State.DisposeAsyncCalls),
                _ => null
            };

        private static object? Increment(ref int count)
        {
            Interlocked.Increment(ref count);
            return null;
        }

        private static ValueTask IncrementAsync(ref int count)
        {
            Interlocked.Increment(ref count);
            return ValueTask.CompletedTask;
        }
    }

    private class NoopMultiplexerProxy : System.Reflection.DispatchProxy
    {
        protected override object? Invoke(System.Reflection.MethodInfo? targetMethod, object?[]? args) => null;
    }
}
