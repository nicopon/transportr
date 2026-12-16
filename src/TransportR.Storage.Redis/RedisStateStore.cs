using System.Collections.Concurrent;
using System.Text.Json;
using Microsoft.Extensions.Options;
using StackExchange.Redis;
using TransportR.Hub;
using TransportR.Hub.Access;

namespace TransportR.Storage.Redis;

/// <summary>
/// IStateStore implementation using Redis.
/// Handles distributed state with TTL for clients and transfer sessions.
/// </summary>
public sealed class RedisStateStore : IStateStore, IDisposable, IAsyncDisposable
{
    // Single-key scripts keep every operation on one Redis hash slot so Redis Cluster stays free of CROSSSLOT errors.
    private static readonly LuaScript UpsertIndexScript = LuaScript.Prepare(
        """
        redis.call('ZREMRANGEBYSCORE', @key, '-inf', @nowMs)
        redis.call('ZADD', @key, @expiryMs, @member)
        local pttl = redis.call('PTTL', @key)
        local ttl = tonumber(@ttlMs)
        if pttl < ttl then
            redis.call('PEXPIRE', @key, ttl)
        end
        return 1
        """);

    private static readonly LuaScript ReadIndexScript = LuaScript.Prepare(
        """
        redis.call('ZREMRANGEBYSCORE', @key, '-inf', @nowMs)
        return redis.call('ZRANGE', @key, 0, -1)
        """);

    private readonly IConnectionMultiplexer _redis;
    private readonly bool _ownsConnection;
    private readonly IDatabase _db;
    private readonly string _keyPrefix;
    private readonly ConcurrentDictionary<string, (Guid SenderId, DateTime ExpiresAtUtc)> _openedBySender = new();
    private int _disposed;

    // A conditional write that keeps losing to a concurrent one is not the store's to settle: it
    // says so, and the caller's own retry (a client's next renewal) decides.
    private const int MaxWriteAttempts = 5;

    // A connected registration and a dropped one are not kept for the same reason, so they do not
    // get the same TTL: one short enough for a dropped client would remove a client that is merely
    // idle between transfers from discovery while it is still connected.
    private readonly TimeSpan _connectedTtl;
    private readonly TimeSpan _disconnectedGrace;
    private readonly TimeProvider _time;

    /// <param name="redis">A connection that stays the caller's: disposing of the store leaves it open.</param>
    /// <param name="config">How long registrations are kept; the defaults without one.</param>
    /// <param name="timeProvider">The clock a session's remaining time is worked out on; the system's without one.</param>
    /// <param name="storeOptions">The prefix of the store's keys; <c>transportr:</c> without it.</param>
    public RedisStateStore(
        IConnectionMultiplexer redis,
        IOptions<ClientRegistryConfiguration>? config = null,
        TimeProvider? timeProvider = null,
        IOptions<RedisStateStoreOptions>? storeOptions = null)
        : this(redis, ownsConnection: false, config, timeProvider, storeOptions)
    {
    }

    internal RedisStateStore(
        IConnectionMultiplexer redis,
        bool ownsConnection,
        IOptions<ClientRegistryConfiguration>? config = null,
        TimeProvider? timeProvider = null,
        IOptions<RedisStateStoreOptions>? storeOptions = null)
    {
        _time = timeProvider ?? TimeProvider.System;
        _redis = redis ?? throw new ArgumentNullException(nameof(redis));
        _ownsConnection = ownsConnection;
        _db = _redis.GetDatabase();
        _keyPrefix = storeOptions is null
            ? "transportr:"
            : storeOptions.Value.KeyPrefix ?? throw new ArgumentException("RedisStateStoreOptions.KeyPrefix cannot be null.", nameof(storeOptions));

        var settings = config?.Value ?? new ClientRegistryConfiguration();
        _connectedTtl = TimeSpan.FromSeconds(settings.ConnectedTtlSeconds);
        _disconnectedGrace = TimeSpan.FromSeconds(settings.DisconnectedGraceSeconds);
    }

    /// <summary>
    /// Closes the Redis connection that <c>UseRedisStore</c> opened for the store. One the store was given stays open.
    /// </summary>
    public void Dispose()
    {
        if (Interlocked.Exchange(ref _disposed, 1) == 0 && _ownsConnection)
        {
            _redis.Dispose();
        }
    }

    /// <inheritdoc cref="Dispose"/>
    public async ValueTask DisposeAsync()
    {
        if (Interlocked.Exchange(ref _disposed, 1) == 0 && _ownsConnection)
        {
            await _redis.DisposeAsync().ConfigureAwait(false);
        }
    }

    private TimeSpan TtlFor(ClientRegistration client) =>
        client.DisconnectedAtUtc.HasValue ? _disconnectedGrace : _connectedTtl;

    // ========== Transfers (HA Sessions) ==========

    /// <inheritdoc />
    public async Task SaveSessionAsync(TransferSession session)
    {
        var key = SessionKey(session.TransferId);
        var json = JsonSerializer.Serialize(session);
        var ttl = session.ExpiresAtUtc - _time.GetUtcNow().UtcDateTime;

        if (ttl <= TimeSpan.Zero)
        {
            // Already expired - do not save, and ensure it is removed if it existed
            _openedBySender.TryRemove(session.TransferId, out _);
            await _db.KeyDeleteAsync(key);
            if (session.OpenedBySender)
            {
                await _db.SortedSetRemoveAsync(OpenedByKey(session.SenderId), session.TransferId);
            }
            return;
        }

        await _db.StringSetAsync(key, json, ttl);
        if (session.OpenedBySender)
        {
            TrackOpenedBy(session);
            await UpsertIndexAsync(OpenedByKey(session.SenderId), session.TransferId, ttl);
        }
    }

    private string SessionKey(string transferId) => $"{_keyPrefix}sessions:{transferId}";

    private string ClientKey(Guid clientId) => ClientKey(clientId.ToString());

    private string ClientKey(string clientId) => $"{_keyPrefix}clients:{clientId}";

    private string ConnKey(string connectionId) => $"{_keyPrefix}conn:{connectionId}";

    private string ClientIdsKey() => $"{_keyPrefix}client_ids";

    // The ids of the sessions a sender opened itself, scored by expiry. Kept in a ZSET with a TTL
    // covering its longest session so entries whose sessions expire without DeleteSessionAsync leave
    // on their own.
    private string OpenedByKey(Guid senderId) => $"{_keyPrefix}opened_by:{senderId}";

    private void TrackOpenedBy(TransferSession session)
    {
        if (!session.OpenedBySender) return;

        _openedBySender[session.TransferId] = (session.SenderId, session.ExpiresAtUtc);
        if (_openedBySender.Count > 256)
        {
            var now = _time.GetUtcNow().UtcDateTime;
            foreach (var entry in _openedBySender)
            {
                if (entry.Value.ExpiresAtUtc <= now)
                {
                    _openedBySender.TryRemove(entry);
                }
            }
        }
    }

    private Task UpsertIndexAsync(RedisKey key, string member, TimeSpan ttl)
    {
        var nowMs = _time.GetUtcNow().ToUnixTimeMilliseconds();
        var ttlMs = Math.Max(1L, (long)Math.Ceiling(ttl.TotalMilliseconds));
        var expiryMs = nowMs + ttlMs;
        return _db.ScriptEvaluateAsync(UpsertIndexScript, new { key, nowMs, expiryMs, member, ttlMs });
    }

    private async Task<RedisValue[]> ReadIndexAsync(RedisKey key)
    {
        var nowMs = _time.GetUtcNow().ToUnixTimeMilliseconds();
        var result = await _db.ScriptEvaluateAsync(ReadIndexScript, new { key, nowMs });
        return result.IsNull ? Array.Empty<RedisValue>() : (RedisValue[]?)result ?? Array.Empty<RedisValue>();
    }

    /// <inheritdoc />
    public async Task<TransferSession?> GetSessionAsync(string transferId)
    {
        var key = SessionKey(transferId);
        var json = await _db.StringGetAsync(key);

        if (json.IsNullOrEmpty) return null;

        var session = JsonSerializer.Deserialize<TransferSession>(json.ToString()!);
        if (session is not null)
        {
            TrackOpenedBy(session);
        }
        return session;
    }

    /// <inheritdoc />
    public async Task<int> CountTransfersOpenedByAsync(Guid senderId)
    {
        var indexKey = OpenedByKey(senderId);
        var ids = await ReadIndexAsync(indexKey);
        if (ids.Length == 0) return 0;

        // Pipelined single-key GETs avoid Redis Cluster CROSSSLOT errors from multi-key MGET.
        var reads = new Task<RedisValue>[ids.Length];
        for (int i = 0; i < ids.Length; i++)
        {
            reads[i] = _db.StringGetAsync(SessionKey(ids[i].ToString()));
        }

        var sessions = await Task.WhenAll(reads);
        var gone = ids.Where((_, i) => !sessions[i].HasValue).ToArray();
        if (gone.Length > 0)
        {
            foreach (var removed in gone)
            {
                _openedBySender.TryRemove(removed.ToString(), out _);
            }
            await _db.SortedSetRemoveAsync(indexKey, gone);
        }

        return ids.Length - gone.Length;
    }

    /// <inheritdoc />
    public async Task ExtendSessionExpiryAsync(string transferId, DateTime newExpiry)
    {
        var key = SessionKey(transferId);
        var ttl = newExpiry - _time.GetUtcNow().UtcDateTime;

        if (ttl <= TimeSpan.Zero)
        {
            // If expired, ensure it's deleted
            await _db.KeyDeleteAsync(key);
            if (_openedBySender.TryRemove(transferId, out var removed))
            {
                await _db.SortedSetRemoveAsync(OpenedByKey(removed.SenderId), transferId);
            }
            return;
        }

        // 1. Update TTL; the payload's ExpiresAtUtc stays as written because nothing reads it back from Redis.
        if (!await _db.KeyExpireAsync(key, ttl))
        {
            _openedBySender.TryRemove(transferId, out _);
            return;
        }

        // 2. Push back the opened_by index score too so a long-lived transfer stays counted past its first 5 minutes.
        if (!_openedBySender.TryGetValue(transferId, out var tracked))
        {
            await GetSessionAsync(transferId);
            if (!_openedBySender.TryGetValue(transferId, out tracked)) return;
        }

        _openedBySender[transferId] = (tracked.SenderId, newExpiry);
        await UpsertIndexAsync(OpenedByKey(tracked.SenderId), transferId, ttl);
    }

    /// <inheritdoc />
    public async Task DeleteSessionAsync(string transferId)
    {
        _openedBySender.TryRemove(transferId, out _);
        var json = await _db.StringGetDeleteAsync(SessionKey(transferId));
        if (json.IsNullOrEmpty) return;

        // The count would drop the entry too; this keeps an ended transfer out of the index of a sender
        // that never opens another.
        var session = JsonSerializer.Deserialize<TransferSession>(json.ToString()!);
        if (session is { OpenedBySender: true })
        {
            await _db.SortedSetRemoveAsync(OpenedByKey(session.SenderId), transferId);
        }
    }

    // --- Clients ---

    /// <inheritdoc />
    public async Task<bool> SaveClientAsync(ClientRegistration client)
    {
        var key = ClientKey(client.ClientId);
        var connKey = ConnKey(client.ConnectionId);
        var json = JsonSerializer.Serialize(client);
        var ttl = TtlFor(client);

        // The subject is judged here rather than in a script, so that AccessPolicy stays the one judge;
        // the write is conditioned on the payload judged, on this one key, and a change in between reads again.
        ClientRegistration? previous = null;
        var written = false;
        for (var attempt = 0; attempt < MaxWriteAttempts && !written; attempt++)
        {
            var previousRaw = await _db.StringGetAsync(key);
            previous = previousRaw.IsNullOrEmpty ? null : JsonSerializer.Deserialize<ClientRegistration>(previousRaw.ToString()!);
            if (previous != null && AccessPolicy.SameIdentity(previous.Subject, client.Subject) != AccessVerdict.Allowed)
            {
                return false;
            }

            var tx = _db.CreateTransaction();
            tx.AddCondition(previousRaw.IsNullOrEmpty ? Condition.KeyNotExists(key) : Condition.StringEqual(key, previousRaw));
            _ = tx.StringSetAsync(key, json, ttl);
            written = await tx.ExecuteAsync();
        }

        if (!written) throw new InvalidOperationException($"Registration {client.ClientId} kept changing while it was saved.");

        // Secondary index, client_ids ZSET update, and stale connection eviction, pipelined.
        var writes = new List<Task>(3)
        {
            _db.StringSetAsync(connKey, client.ClientId.ToString(), ttl),
            UpsertIndexAsync(ClientIdsKey(), client.ClientId.ToString(), ttl)
        };
        if (previous != null && previous.ConnectionId != client.ConnectionId)
        {
            writes.Add(_db.KeyDeleteAsync(ConnKey(previous.ConnectionId)));
        }
        await Task.WhenAll(writes);
        return true;
    }

    /// <inheritdoc />
    public async Task<ClientRegistration?> GetClientAsync(Guid clientId)
    {
        var key = ClientKey(clientId);
        var json = await _db.StringGetAsync(key);

        if (json.IsNullOrEmpty) return null;

        return JsonSerializer.Deserialize<ClientRegistration>(json.ToString()!);
    }

    /// <inheritdoc />
    public async Task MarkDisconnectedAsync(string connectionId, DateTime whenUtc)
    {
        var connKey = ConnKey(connectionId);
        var clientIdStr = await _db.StringGetAsync(connKey);

        if (clientIdStr.IsNullOrEmpty) return;
        if (!Guid.TryParse(clientIdStr.ToString(), out var clientId)) return;

        // A Connect that lands in between moves the registration to another connection, and the next
        // read stops there; a renewal changes it under the same connection, and the mark is still owed.
        var updated = await UpdateClientAsync(
            clientId,
            client => client.ConnectionId == connectionId ? client with { DisconnectedAtUtc = whenUtc } : null,
            keepTtl: false,
            "its disconnection was recorded");

        if (updated != null)
        {
            await Task.WhenAll(
                _db.KeyExpireAsync(connKey, _disconnectedGrace),
                UpsertIndexAsync(ClientIdsKey(), clientId.ToString(), _disconnectedGrace));
        }
    }

    /// <inheritdoc />
    public async Task<ClientRegistration?> GetClientByConnectionIdAsync(string connectionId)
    {
        // 1. Lookup clientId from connectionId index
        var connKey = ConnKey(connectionId);
        var clientIdStr = await _db.StringGetAsync(connKey);

        if (clientIdStr.IsNullOrEmpty) return null;
        if (!Guid.TryParse(clientIdStr.ToString(), out var clientId)) return null;

        // 2. Get client by ID. An index left by a replaced stream resolves to nothing, and is checked
        //    before the expiry below is pushed back.
        var client = await GetClientAsync(clientId);
        if (client == null || client.ConnectionId != connectionId) return null;

        // 3. Reaching here is proof the stream is still talking to us. Push the expiry back:
        //    ConnectedTtlSeconds bounds registrations orphaned by a hub that died, not an idle timer.
        //    A dropped registration is deliberately left to run out its grace period.
        if (!client.DisconnectedAtUtc.HasValue)
        {
            await Task.WhenAll(
                _db.KeyExpireAsync(ClientKey(clientId), _connectedTtl),
                _db.KeyExpireAsync(connKey, _connectedTtl),
                UpsertIndexAsync(ClientIdsKey(), clientId.ToString(), _connectedTtl));
        }

        return client;
    }

    /// <inheritdoc />
    public async Task<IReadOnlyList<ClientRegistration>> GetAllClientsAsync()
    {
        // 1. Get all live IDs
        var clientIdsKey = ClientIdsKey();
        var ids = await ReadIndexAsync(clientIdsKey);
        if (ids.Length == 0) return Array.Empty<ClientRegistration>();

        // 2. Pipelined single-key GETs avoid Redis Cluster CROSSSLOT errors from multi-key MGET.
        var reads = new Task<RedisValue>[ids.Length];
        for (int i = 0; i < ids.Length; i++)
        {
            reads[i] = _db.StringGetAsync(ClientKey(ids[i].ToString()));
        }

        var values = await Task.WhenAll(reads);

        var clients = new List<ClientRegistration>();
        var missingIds = new List<RedisValue>();

        for (int i = 0; i < values.Length; i++)
        {
            if (values[i].HasValue)
            {
                var client = JsonSerializer.Deserialize<ClientRegistration>(values[i].ToString()!);
                if (client != null) clients.Add(client);
            }
            else
            {
                // Expired client, cleanup index
                missingIds.Add(ids[i]);
            }
        }

        // 3. Lazy cleanup of expired IDs from the index
        if (missingIds.Count > 0)
        {
            await _db.SortedSetRemoveAsync(clientIdsKey, missingIds.ToArray());
        }

        return clients;
    }

    /// <inheritdoc />
    public async Task DeleteClientAsync(Guid clientId)
    {
        var json = await _db.StringGetDeleteAsync(ClientKey(clientId));
        var client = !json.IsNullOrEmpty
            ? JsonSerializer.Deserialize<ClientRegistration>(json.ToString()!)
            : null;

        if (client != null)
        {
            await Task.WhenAll(
                _db.SortedSetRemoveAsync(ClientIdsKey(), clientId.ToString()),
                _db.KeyDeleteAsync(ConnKey(client.ConnectionId)));
        }
        else
        {
            await _db.SortedSetRemoveAsync(ClientIdsKey(), clientId.ToString());
        }
    }

    /// <inheritdoc />
    public Task<ClientRegistration?> RenewClientAsync(
        Guid clientId, string? expectedSubject, IReadOnlySet<string> groups, DateTime? tokenExpiry) =>
        // The connection index is left alone: only the groups and the expiry change, and what a
        // Connect or a disconnect writes in between starts the read again. The TTL stays what it was,
        // since renewing says nothing of whether the connection is up.
        UpdateClientAsync(
            clientId,
            client => AccessPolicy.SameIdentity(client.Subject, expectedSubject) == AccessVerdict.Allowed
                ? client with { Groups = groups.ToHashSet(), TokenExpiry = tokenExpiry }
                : null,
            keepTtl: true,
            "its token was renewed");

    /// <summary>
    /// Reads the registration, applies <paramref name="transform"/> and writes the result back on
    /// condition that the stored payload is still the one read, until it holds. A transform that
    /// returns null leaves the registration as it is.
    /// </summary>
    /// <returns>What was written; null when there was no registration or nothing to write.</returns>
    private async Task<ClientRegistration?> UpdateClientAsync(
        Guid clientId, Func<ClientRegistration, ClientRegistration?> transform, bool keepTtl, string what)
    {
        var key = ClientKey(clientId);

        for (var attempt = 0; attempt < MaxWriteAttempts; attempt++)
        {
            var json = await _db.StringGetAsync(key);
            if (json.IsNullOrEmpty) return null;

            var client = JsonSerializer.Deserialize<ClientRegistration>(json.ToString()!);
            if (client == null || transform(client) is not { } updated) return null;

            var tx = _db.CreateTransaction();
            tx.AddCondition(Condition.StringEqual(key, json));
            _ = tx.StringSetAsync(key, JsonSerializer.Serialize(updated), keepTtl ? null : TtlFor(updated), keepTtl);
            if (await tx.ExecuteAsync()) return updated;
        }

        throw new InvalidOperationException($"Registration {clientId} kept changing while {what}.");
    }
}
