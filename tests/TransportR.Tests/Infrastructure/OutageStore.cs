using TransportR.Hub;

namespace TransportR.Tests.Infrastructure;

/// <summary>
/// An in-memory store a test puts out of reach: while <see cref="Down"/>, every call fails and changes nothing;
/// while <see cref="Silent"/>, it does not even fail.
/// </summary>
public sealed class OutageStore(TimeProvider? time = null) : IStateStore
{
    private readonly InMemoryStateStore _inner = new(timeProvider: time);
    private volatile bool _down;
    private volatile bool _silent;
    private int _unanswered;

    public bool Down
    {
        get => _down;
        set => _down = value;
    }

    public bool Silent
    {
        get => _silent;
        set => _silent = value;
    }

    /// <summary>The calls left without an answer.</summary>
    public int Unanswered => Volatile.Read(ref _unanswered);

    public Task SaveSessionAsync(TransferSession session) => Reach(() => _inner.SaveSessionAsync(session));
    public Task<TransferSession?> GetSessionAsync(string transferId) => Reach(() => _inner.GetSessionAsync(transferId));
    public Task<int> CountTransfersOpenedByAsync(Guid senderId) => Reach(() => _inner.CountTransfersOpenedByAsync(senderId));
    public Task ExtendSessionExpiryAsync(string transferId, DateTime newExpiry) => Reach(() => _inner.ExtendSessionExpiryAsync(transferId, newExpiry));
    public Task DeleteSessionAsync(string transferId) => Reach(() => _inner.DeleteSessionAsync(transferId));
    public Task<bool> SaveClientAsync(ClientRegistration client) => Reach(() => _inner.SaveClientAsync(client));
    public Task<ClientRegistration?> RenewClientAsync(Guid clientId, string? expectedSubject, IReadOnlySet<string> groups, DateTime? tokenExpiry) =>
        Reach(() => _inner.RenewClientAsync(clientId, expectedSubject, groups, tokenExpiry));
    public Task<ClientRegistration?> GetClientAsync(Guid clientId) => Reach(() => _inner.GetClientAsync(clientId));
    public Task<ClientRegistration?> GetClientByConnectionIdAsync(string connectionId) => Reach(() => _inner.GetClientByConnectionIdAsync(connectionId));
    public Task<IReadOnlyList<ClientRegistration>> GetAllClientsAsync() => Reach(() => _inner.GetAllClientsAsync());
    public Task MarkDisconnectedAsync(string connectionId, DateTime whenUtc) => Reach(() => _inner.MarkDisconnectedAsync(connectionId, whenUtc));

    private async Task<T> Reach<T>(Func<Task<T>> call)
    {
        await FailIfOutOfReachAsync();
        return await call();
    }

    private async Task Reach(Func<Task> call)
    {
        await FailIfOutOfReachAsync();
        await call();
    }

    private async Task FailIfOutOfReachAsync()
    {
        if (_silent)
        {
            Interlocked.Increment(ref _unanswered);
            await Task.Delay(Timeout.Infinite);
        }

        if (_down) throw new IOException("The store is out of reach.");
    }
}
