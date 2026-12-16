using System.Collections.Concurrent;
using Microsoft.Extensions.Options;
using TransportR.Hub.Access;

namespace TransportR.Hub;

/// <summary>
/// In-memory implementation of IStateStore.
/// For single-instance deployment or development.
/// </summary>
public sealed class InMemoryStateStore : IStateStore
{
    private readonly ConcurrentDictionary<Guid, ClientRegistration> _clients = new();
    private readonly ConcurrentDictionary<string, Guid> _connectionIndex = new(); // connectionId -> clientId
    private readonly ConcurrentDictionary<string, TransferSession> _sessions = new();

    private readonly TimeSpan _disconnectedGrace;
    private readonly TimeProvider _time;

    /// <param name="config">
    /// How long a registration outlives its connection (<see cref="ClientRegistryConfiguration.DisconnectedGraceSeconds"/>);
    /// the defaults without one.
    /// </param>
    /// <param name="timeProvider">The clock expiries are judged on; the system's without one.</param>
    public InMemoryStateStore(IOptions<ClientRegistryConfiguration>? config = null, TimeProvider? timeProvider = null)
    {
        _time = timeProvider ?? TimeProvider.System;
        var settings = config?.Value ?? new ClientRegistryConfiguration();
        _disconnectedGrace = TimeSpan.FromSeconds(settings.DisconnectedGraceSeconds);
    }

    private DateTime Now => _time.GetUtcNow().UtcDateTime;

    // ========== Clients ==========

    /// <inheritdoc />
    public Task<bool> SaveClientAsync(ClientRegistration client)
    {
        while (true)
        {
            if (!_clients.TryGetValue(client.ClientId, out var previous))
            {
                if (!_clients.TryAdd(client.ClientId, client)) continue;
            }
            else
            {
                // Not IsExpired, which removes by key and would take with it a registration written
                // since the read: the swap below replaces the expired one on condition instead.
                if (!GraceElapsed(previous) && AccessPolicy.SameIdentity(previous.Subject, client.Subject) != AccessVerdict.Allowed)
                {
                    return Task.FromResult(false);
                }

                if (!_clients.TryUpdate(client.ClientId, client, previous)) continue;

                // A reconnecting client comes back under a new ConnectionId. Drop the index entry
                // pointing at the old one, or it accumulates for the lifetime of the process and keeps
                // resolving to a connection that is gone.
                if (previous.ConnectionId != client.ConnectionId)
                {
                    _connectionIndex.TryRemove(previous.ConnectionId, out _);
                }
            }

            _connectionIndex[client.ConnectionId] = client.ClientId;
            return Task.FromResult(true);
        }
    }

    /// <inheritdoc />
    public Task MarkDisconnectedAsync(string connectionId, DateTime whenUtc)
    {
        // A Connect that lands in between moves the registration to another connection, and the next
        // read stops there rather than reinstating the ConnectionId that just died; a renewal changes it
        // under the same connection, and the mark is still owed.
        if (_connectionIndex.TryGetValue(connectionId, out var clientId))
        {
            UpdateClient(clientId, current =>
                current.ConnectionId == connectionId ? current with { DisconnectedAtUtc = whenUtc } : null);
        }

        return Task.CompletedTask;
    }

    /// <summary>
    /// Evicts a registration whose connection dropped more than the grace period ago, the way
    /// sessions are expired lazily below. Without this a registration lives for the lifetime of
    /// the process: nothing calls <see cref="DeleteClientAsync"/> on a disconnect, by design.
    /// </summary>
    private bool GraceElapsed(ClientRegistration client) =>
        client.DisconnectedAtUtc is { } disconnectedAt && Now - disconnectedAt > _disconnectedGrace;

    private bool IsExpired(ClientRegistration client)
    {
        if (!GraceElapsed(client)) return false;

        _clients.TryRemove(client.ClientId, out _);
        _connectionIndex.TryRemove(client.ConnectionId, out _);
        return true;
    }

    /// <inheritdoc />
    public Task<ClientRegistration?> GetClientAsync(Guid clientId)
    {
        if (_clients.TryGetValue(clientId, out var client) && !IsExpired(client))
        {
            return Task.FromResult<ClientRegistration?>(client);
        }
        return Task.FromResult<ClientRegistration?>(null);
    }

    /// <inheritdoc />
    public Task<ClientRegistration?> GetClientByConnectionIdAsync(string connectionId)
    {
        if (_connectionIndex.TryGetValue(connectionId, out var clientId) &&
            _clients.TryGetValue(clientId, out var client) &&
            client.ConnectionId == connectionId &&
            !IsExpired(client))
        {
            return Task.FromResult<ClientRegistration?>(client);
        }
        return Task.FromResult<ClientRegistration?>(null);
    }

    /// <inheritdoc />
    public Task<IReadOnlyList<ClientRegistration>> GetAllClientsAsync()
    {
        var live = _clients.Values.Where(c => !IsExpired(c)).ToList();
        return Task.FromResult<IReadOnlyList<ClientRegistration>>(live);
    }

    /// <inheritdoc />
    public Task DeleteClientAsync(Guid clientId)
    {
        if (_clients.TryRemove(clientId, out var client))
        {
            _connectionIndex.TryRemove(client.ConnectionId, out _);
        }
        return Task.CompletedTask;
    }

    /// <inheritdoc />
    public Task<ClientRegistration?> RenewClientAsync(
        Guid clientId, string? expectedSubject, IReadOnlySet<string> groups, DateTime? tokenExpiry) =>
        Task.FromResult(UpdateClient(clientId, current =>
            IsExpired(current) || AccessPolicy.SameIdentity(current.Subject, expectedSubject) != AccessVerdict.Allowed
                ? null
                : current with { Groups = groups.ToHashSet(), TokenExpiry = tokenExpiry }));

    /// <summary>
    /// Applies <paramref name="transform"/> to the registration and swaps the result in on condition
    /// that the registration is still the one read, until it holds. A transform that returns null
    /// leaves the registration as it is.
    /// </summary>
    /// <returns>What was written; null when there was no registration or nothing to write.</returns>
    private ClientRegistration? UpdateClient(Guid clientId, Func<ClientRegistration, ClientRegistration?> transform)
    {
        while (_clients.TryGetValue(clientId, out var current))
        {
            var updated = transform(current);
            if (updated == null) return null;
            if (_clients.TryUpdate(clientId, updated, current)) return updated;
        }

        return null;
    }

    // ========== Transfers (HA Sessions) ==========

    /// <inheritdoc />
    public Task SaveSessionAsync(TransferSession session)
    {
        _sessions[session.TransferId] = session;
        return Task.CompletedTask;
    }

    /// <inheritdoc />
    public Task<TransferSession?> GetSessionAsync(string transferId)
    {
        if (_sessions.TryGetValue(transferId, out var session))
        {
            if (session.ExpiresAtUtc > Now)
                return Task.FromResult<TransferSession?>(session);

            // Lazy expiration, of the value read only: an extension that landed since is kept.
            _sessions.TryRemove(new KeyValuePair<string, TransferSession>(transferId, session));
        }
        return Task.FromResult<TransferSession?>(null);
    }

    /// <inheritdoc />
    public Task<int> CountTransfersOpenedByAsync(Guid senderId)
    {
        var now = Now;
        var count = _sessions.Count(entry =>
            entry.Value.OpenedBySender && entry.Value.SenderId == senderId && entry.Value.ExpiresAtUtc > now);
        return Task.FromResult(count);
    }

    /// <inheritdoc />
    public Task ExtendSessionExpiryAsync(string transferId, DateTime newExpiry)
    {
        while (_sessions.TryGetValue(transferId, out var session) && session.ExpiresAtUtc > Now)
        {
            // Compare-and-swap on the session read above: a delete that landed in between ends the
            // loop, where a plain write would bring the ended transfer back for a whole TTL.
            if (_sessions.TryUpdate(transferId, session with { ExpiresAtUtc = newExpiry }, session)) break;
        }

        return Task.CompletedTask;
    }

    /// <inheritdoc />
    public Task DeleteSessionAsync(string transferId)
    {
        _sessions.TryRemove(transferId, out _);
        return Task.CompletedTask;
    }
}
