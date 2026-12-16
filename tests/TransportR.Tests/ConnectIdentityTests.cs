using System.Net;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.DependencyInjection.Extensions;
using TransportR.Hub;
using TransportR.Tests.Infrastructure;

namespace TransportR.Tests;

/// <summary>
/// The client picks its own id, whatever its subject, and discovery shows every id to every
/// authorized sender. A registration must therefore stay with the subject that made it.
/// </summary>
public class ConnectIdentityTests
{
    private const string Owner = "owner-principal";
    private const string Intruder = "intruder-principal";

    [Fact]
    public async Task Connect_UnderAnotherSubject_IsRefused()
    {
        using var host = AuthenticatedHubServerFactory.CreateHost();
        var clientId = Guid.NewGuid();

        await using var owner = await OpenAsync(host, clientId, Owner);
        Assert.Equal(HttpStatusCode.OK, owner.Status);

        await using var intruder = await OpenAsync(host, clientId, Intruder);
        Assert.Equal(HttpStatusCode.NotFound, intruder.Status);

        var registration = await host.Services.GetRequiredService<IStateStore>().GetClientAsync(clientId);
        Assert.Equal(Owner, registration?.Subject);
    }

    [Fact]
    public async Task Connect_UnderTheSameSubject_TakesTheRegistrationOver()
    {
        // A reconnection arrives on a new connection under the same subject, and must win.
        using var host = AuthenticatedHubServerFactory.CreateHost();
        var clientId = Guid.NewGuid();

        await using var first = await OpenAsync(host, clientId, Owner);
        await using var second = await OpenAsync(host, clientId, Owner);
        Assert.Equal(HttpStatusCode.OK, second.Status);

        var store = host.Services.GetRequiredService<IStateStore>();
        Assert.Equal(clientId, (await store.GetClientByConnectionIdAsync(second.ConnectionId!))?.ClientId);
    }

    [Fact]
    public async Task Connect_OverARegistrationInItsGracePeriod_IsRefused()
    {
        // A dropped registration is kept so its owner can reclaim it on reconnect. That is exactly
        // the window in which someone else must not.
        using var host = AuthenticatedHubServerFactory.CreateHost();
        var store = host.Services.GetRequiredService<IStateStore>();
        var clientId = Guid.NewGuid();

        var owner = await OpenAsync(host, clientId, Owner);
        await owner.DisposeAsync();

        var deadline = DateTime.UtcNow.AddSeconds(10);
        while ((await store.GetClientAsync(clientId))?.DisconnectedAtUtc == null && DateTime.UtcNow < deadline)
        {
            await Task.Delay(50);
        }
        Assert.NotNull((await store.GetClientAsync(clientId))?.DisconnectedAtUtc);

        await using var intruder = await OpenAsync(host, clientId, Intruder);
        Assert.Equal(HttpStatusCode.NotFound, intruder.Status);
    }

    [Fact]
    public async Task Connect_UnderAGuidSubject_RegistersTheIdTheClientNames()
    {
        // The client never learns its token's subject: an id taken from it would be one that no
        // request of the client names, its renewal included.
        using var host = AuthenticatedHubServerFactory.CreateHost();
        var store = host.Services.GetRequiredService<IStateStore>();
        var subject = Guid.NewGuid().ToString();
        var clientId = Guid.NewGuid();

        await using var stream = await OpenAsync(host, clientId, subject);
        Assert.Equal(HttpStatusCode.OK, stream.Status);
        Assert.Equal(subject, (await store.GetClientAsync(clientId))?.Subject);
        Assert.Null(await store.GetClientAsync(Guid.Parse(subject)));

        using var renewal = await RawHub.RenewAsync(host, clientId,
            RawHub.Token(subject, groups: AuthenticatedHubServerFactory.DefaultGroup));
        Assert.Equal(HttpStatusCode.OK, renewal.StatusCode);
    }

    [Fact]
    public async Task Connect_UnderTwoSubjectsAtOnce_RegistersOnlyOne()
    {
        // Two hubs that both read no registration before either writes: the store holds both reads
        // until the second arrives, so that each request would see the id free.
        var store = new ReadBarrierStore();
        using var host = AuthenticatedHubServerFactory.CreateHost(
            configureServices: services => services.Replace(ServiceDescriptor.Singleton<IStateStore>(store)));
        var clientId = Guid.NewGuid();

        var opening = new[] { OpenAsync(host, clientId, Owner), OpenAsync(host, clientId, Intruder) };
        var streams = await Task.WhenAll(opening);
        try
        {
            Assert.Single(streams, s => s.Status == HttpStatusCode.OK);
            Assert.Single(streams, s => s.Status == HttpStatusCode.NotFound);

            var winner = streams.Single(s => s.Status == HttpStatusCode.OK);
            Assert.Equal(clientId, (await store.GetClientByConnectionIdAsync(winner.ConnectionId!))?.ClientId);
        }
        finally
        {
            foreach (var stream in streams) await stream.DisposeAsync();
        }
    }

    private static Task<RawStream> OpenAsync(Microsoft.Extensions.Hosting.IHost host, Guid clientId, string subject) =>
        RawHub.OpenAsync(host, clientId, RawHub.Token(subject, groups: AuthenticatedHubServerFactory.DefaultGroup));

    /// <summary>
    /// Holds the first two reads of a registration until both have arrived, or a second has passed for
    /// a hub that no longer reads before it writes.
    /// </summary>
    private sealed class ReadBarrierStore : IStateStore
    {
        private readonly InMemoryStateStore _inner = new();
        private readonly TaskCompletionSource _bothRead = new(TaskCreationOptions.RunContinuationsAsynchronously);
        private int _reads;

        public async Task<ClientRegistration?> GetClientAsync(Guid clientId)
        {
            if (Interlocked.Increment(ref _reads) is var read && read <= 2)
            {
                if (read == 2) _bothRead.TrySetResult();
                await Task.WhenAny(_bothRead.Task, Task.Delay(TimeSpan.FromSeconds(1)));
            }

            return await _inner.GetClientAsync(clientId);
        }

        public Task SaveSessionAsync(TransferSession session) => _inner.SaveSessionAsync(session);
        public Task<TransferSession?> GetSessionAsync(string transferId) => _inner.GetSessionAsync(transferId);
        public Task<int> CountTransfersOpenedByAsync(Guid senderId) => _inner.CountTransfersOpenedByAsync(senderId);
        public Task ExtendSessionExpiryAsync(string transferId, DateTime newExpiry) => _inner.ExtendSessionExpiryAsync(transferId, newExpiry);
        public Task DeleteSessionAsync(string transferId) => _inner.DeleteSessionAsync(transferId);
        public Task<bool> SaveClientAsync(ClientRegistration client) => _inner.SaveClientAsync(client);
        public Task<ClientRegistration?> RenewClientAsync(Guid clientId, string? expectedSubject, IReadOnlySet<string> groups, DateTime? tokenExpiry) =>
            _inner.RenewClientAsync(clientId, expectedSubject, groups, tokenExpiry);
        public Task<ClientRegistration?> GetClientByConnectionIdAsync(string connectionId) => _inner.GetClientByConnectionIdAsync(connectionId);
        public Task<IReadOnlyList<ClientRegistration>> GetAllClientsAsync() => _inner.GetAllClientsAsync();
        public Task MarkDisconnectedAsync(string connectionId, DateTime whenUtc) => _inner.MarkDisconnectedAsync(connectionId, whenUtc);
        public Task DeleteClientAsync(Guid clientId) => _inner.DeleteClientAsync(clientId);
    }
}
