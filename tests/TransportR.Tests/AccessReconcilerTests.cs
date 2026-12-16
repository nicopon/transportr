using Microsoft.Extensions.Logging.Abstractions;
using Microsoft.Extensions.Options;
using Microsoft.Extensions.Time.Testing;
using TransportR.Hub;
using TransportR.Hub.Access;
using TransportR.Hub.Services;

namespace TransportR.Tests;

/// <summary>
/// What a pass over the registrations does with what they say, on a clock the test moves: the
/// order it acts in, what it leaves alone, and which transfers it judges.
/// </summary>
public class AccessReconcilerTests
{
    private static readonly DateTimeOffset Start = new(2030, 1, 1, 12, 0, 0, TimeSpan.Zero);

    private sealed class Rules(Func<bool> allowed) : IFlowControlService
    {
        public bool CanSendTo(IReadOnlySet<string> sourceGroups, IReadOnlySet<string> targetGroups) => allowed();
    }

    /// <summary>
    /// What the pass did, in order. A stream it closed is noted when the journal is next read or
    /// written to, so a close that came before a termination is noted before it.
    /// </summary>
    private sealed class Journal
    {
        private readonly List<string> _events = [];
        private readonly List<(string Name, ClientStream Stream)> _streams = [];

        public List<string> Events
        {
            get
            {
                NoteCloses();
                return _events;
            }
        }

        public void Watch(string name, ClientStream stream) => _streams.Add((name, stream));

        public void Add(string entry)
        {
            NoteCloses();
            _events.Add(entry);
        }

        private void NoteCloses()
        {
            foreach (var (name, stream) in _streams.Where(s => s.Stream.EndReason != null).ToList())
            {
                _events.Add("close conn-" + name);
                _streams.Remove((name, stream));
            }
        }
    }

    private sealed class RecordingTerminator(Journal journal) : ITransferTerminator
    {
        public Task TerminateAsync(string transferId, CancellationToken cancellationToken = default)
        {
            journal.Add("terminate " + transferId);
            return Task.CompletedTask;
        }

    }

    private sealed class Harness
    {
        public FakeTimeProvider Clock { get; } = new(Start);
        public Journal Journal { get; } = new();
        public InMemoryStateStore Store { get; }
        public TransferManager Transfers { get; }
        public ClientStreams Streams { get; }
        public AccessReconciler Reconciler { get; }

        public Harness(Func<bool>? flowControl = null)
        {
            Store = new InMemoryStateStore(timeProvider: Clock);
            Transfers = new TransferManager(Store, Clock);
            Streams = new ClientStreams(Clock);
            var policy = new AccessPolicy(
                Options.Create(new AccessOptions()), Clock, flowControl == null ? null : new Rules(flowControl));
            Reconciler = new AccessReconciler(
                Store, Transfers, new RecordingTerminator(Journal), policy, Streams, NullLogger<AccessReconciler>.Instance);
        }

        public async Task<Guid> RegisterAsync(string name, TimeSpan? lifetime, bool connected = true, params string[] groups)
        {
            var id = Guid.NewGuid();
            var connectionId = "conn-" + name;
            if (connected)
            {
                var stream = Streams.Open(id, TimeSpan.FromHours(1));
                Journal.Watch(name, stream);
                connectionId = stream.ConnectionId;
            }

            await Store.SaveClientAsync(new ClientRegistration(
                id, connectionId, (groups.Length == 0 ? ["g"] : groups).ToHashSet(), null,
                lifetime is { } l ? Clock.GetUtcNow().UtcDateTime + l : null, Clock.GetUtcNow().UtcDateTime, Subject: name));
            return id;
        }
    }

    [Fact]
    public async Task ExpiredClient_HasItsTransfersEnded_BeforeItsConnectionIsClosed()
    {
        var harness = new Harness();
        var sender = await harness.RegisterAsync("sender", TimeSpan.FromSeconds(10));
        var receiver = await harness.RegisterAsync("receiver", TimeSpan.FromHours(1));
        await harness.Transfers.RegisterParticipantsAsync("t1", sender, receiver);

        harness.Clock.Advance(TimeSpan.FromSeconds(11));
        await harness.Reconciler.ReconcileLocalAsync();

        Assert.Equal(["terminate t1", "close conn-sender"], harness.Journal.Events);
    }

    [Fact]
    public async Task ClientWhoseTokenHasNotRunOut_IsLeftAlone()
    {
        var harness = new Harness();
        var sender = await harness.RegisterAsync("sender", TimeSpan.FromSeconds(10));
        var receiver = await harness.RegisterAsync("receiver", TimeSpan.FromSeconds(10));
        await harness.Transfers.RegisterParticipantsAsync("t1", sender, receiver);

        harness.Clock.Advance(TimeSpan.FromSeconds(9));
        await harness.Reconciler.ReconcileLocalAsync();

        Assert.Empty(harness.Journal.Events);
    }

    [Fact]
    public async Task ClientWithoutGroups_IsClosedLikeAnExpiredOne()
    {
        var harness = new Harness();
        var client = await harness.RegisterAsync("client", TimeSpan.FromHours(1));
        var registered = (await harness.Store.GetClientAsync(client))!;
        await harness.Store.RenewClientAsync(client, "client", new HashSet<string>(), registered.TokenExpiry);

        await harness.Reconciler.ReconcileLocalAsync();

        Assert.Equal(["close conn-client"], harness.Journal.Events);
    }

    [Fact]
    public async Task TransferOfTwoExpiredClients_IsEndedOnce()
    {
        var harness = new Harness();
        var sender = await harness.RegisterAsync("sender", TimeSpan.FromSeconds(10));
        var receiver = await harness.RegisterAsync("receiver", TimeSpan.FromSeconds(10));
        await harness.Transfers.RegisterParticipantsAsync("t1", sender, receiver);

        harness.Clock.Advance(TimeSpan.FromSeconds(11));
        await harness.Reconciler.ReconcileLocalAsync();

        Assert.Single(harness.Journal.Events, e => e == "terminate t1");
        Assert.Contains("close conn-sender", harness.Journal.Events);
        Assert.Contains("close conn-receiver", harness.Journal.Events);
    }

    [Fact]
    public async Task TransferWhosePairTheServiceNoLongerAllows_IsEnded_AndNoConnectionIsClosed()
    {
        var allowed = true;
        var harness = new Harness(() => allowed);
        var sender = await harness.RegisterAsync("sender", TimeSpan.FromHours(1));
        var receiver = await harness.RegisterAsync("receiver", TimeSpan.FromHours(1));
        await harness.Transfers.RegisterParticipantsAsync("t1", sender, receiver);

        await harness.Reconciler.ReconcileLocalAsync();
        Assert.Empty(harness.Journal.Events);

        allowed = false;
        await harness.Reconciler.ReconcileLocalAsync();

        Assert.Equal(["terminate t1"], harness.Journal.Events);
    }

    [Fact]
    public async Task FailingFlowControlService_EndsNothing_AndDoesNotStopThePass()
    {
        var harness = new Harness(() => throw new InvalidOperationException("The policy store is unreachable."));
        var sender = await harness.RegisterAsync("sender", TimeSpan.FromHours(1));
        var receiver = await harness.RegisterAsync("receiver", TimeSpan.FromHours(1));
        var expired = await harness.RegisterAsync("expired", TimeSpan.FromSeconds(-1));
        await harness.Transfers.RegisterParticipantsAsync("t1", sender, receiver);

        await harness.Reconciler.ReconcileLocalAsync();

        // An error is not a verdict on t1; the client whose token ran out is still closed.
        Assert.Equal(["close conn-expired"], harness.Journal.Events);
    }

    [Fact]
    public async Task DisconnectedClientInItsGrace_WhoseTokenRanOut_HasItsTransfersEnded()
    {
        // The connection is already gone, and the data plane may not be: the transfers go all the same.
        var harness = new Harness();
        var sender = await harness.RegisterAsync("sender", TimeSpan.FromSeconds(10), connected: false);
        var receiver = await harness.RegisterAsync("receiver", TimeSpan.FromHours(1));
        await harness.Store.MarkDisconnectedAsync("conn-sender", harness.Clock.GetUtcNow().UtcDateTime);
        await harness.Transfers.RegisterParticipantsAsync("t1", sender, receiver);

        harness.Clock.Advance(TimeSpan.FromSeconds(11));
        await harness.Reconciler.ReconcileLocalAsync();

        Assert.Equal(["terminate t1"], harness.Journal.Events);
    }

    [Fact]
    public async Task TransferWithAParticipantTheStoreNoLongerKnows_IsLeftToTheInactivityCheck()
    {
        var harness = new Harness();
        var sender = await harness.RegisterAsync("sender", TimeSpan.FromHours(1));
        await harness.Transfers.RegisterParticipantsAsync("t1", sender, Guid.NewGuid());

        await harness.Reconciler.ReconcileLocalAsync();

        Assert.Empty(harness.Journal.Events);
    }

    [Fact]
    public async Task ReconcilingOneClient_JudgesItsTransfersAndNobodyElses()
    {
        var harness = new Harness();
        var sender = await harness.RegisterAsync("sender", TimeSpan.FromSeconds(10));
        var receiver = await harness.RegisterAsync("receiver", TimeSpan.FromHours(1));
        var otherSender = await harness.RegisterAsync("other-sender", TimeSpan.FromSeconds(10));
        var otherReceiver = await harness.RegisterAsync("other-receiver", TimeSpan.FromHours(1));
        await harness.Transfers.RegisterParticipantsAsync("t1", sender, receiver);
        await harness.Transfers.RegisterParticipantsAsync("t2", otherSender, otherReceiver);

        harness.Clock.Advance(TimeSpan.FromSeconds(11));
        await harness.Reconciler.ReconcileAsync(sender);

        Assert.Equal(["terminate t1", "close conn-sender"], harness.Journal.Events);
    }

    [Fact]
    public async Task ReconcilingAnUnknownClient_DoesNothing()
    {
        var harness = new Harness();

        await harness.Reconciler.ReconcileAsync(Guid.NewGuid());

        Assert.Empty(harness.Journal.Events);
    }

    [Fact]
    public async Task Sweep_RunsThePassOnEveryTick_AndSurvivesAFailedOne()
    {
        var clock = new FakeTimeProvider(Start);
        var passes = 0;
        var reconciler = new CountingReconciler(() =>
        {
            if (Interlocked.Increment(ref passes) == 1) throw new InvalidOperationException("The store is down.");
        });
        var sweep = new AccessSweepService(
            reconciler, Options.Create(new AccessOptions { AccessSweepIntervalSeconds = 5 }), clock, NullLogger<AccessSweepService>.Instance);

        await sweep.StartAsync(CancellationToken.None);

        // The timer may be created after the first Advance, so the clock moves in steps.
        var deadline = DateTime.UtcNow.AddSeconds(10);
        while (Volatile.Read(ref passes) < 3 && DateTime.UtcNow < deadline)
        {
            clock.Advance(TimeSpan.FromSeconds(5));
            await Task.Delay(10);
        }

        await sweep.StopAsync(CancellationToken.None);
        Assert.True(passes >= 3, $"{passes} passes.");
    }

    [Fact]
    public async Task ReconcileLocal_ReconcilesLocalConnectionsAndTransfers_WithoutCallingGetAllClients()
    {
        var clock = new FakeTimeProvider(Start);
        var journal = new Journal();
        var backing = new InMemoryStateStore(timeProvider: clock);
        var store = new NoScanStateStore(backing);
        var transfers = new TransferManager(store, clock);
        var streams = new ClientStreams(clock);
        var policy = new AccessPolicy(Options.Create(new AccessOptions()), clock, null);
        var reconciler = new AccessReconciler(
            store, transfers, new RecordingTerminator(journal), policy, streams, NullLogger<AccessReconciler>.Instance);

        var now = clock.GetUtcNow().UtcDateTime;

        // Connected local client whose token expires.
        var localId = Guid.NewGuid();
        var localStream = streams.Open(localId, TimeSpan.FromHours(1));
        journal.Watch("local", localStream);
        await backing.SaveClientAsync(new ClientRegistration(localId, localStream.ConnectionId, ["g"], null, now + TimeSpan.FromSeconds(10), now, Subject: "local"));

        // Disconnected client in grace period with a local transfer.
        var graceSenderId = Guid.NewGuid();
        await backing.SaveClientAsync(new ClientRegistration(graceSenderId, "conn-grace", ["g"], null, now + TimeSpan.FromSeconds(10), now, Subject: "grace-sender"));
        await backing.MarkDisconnectedAsync("conn-grace", now);

        var receiverId = Guid.NewGuid();
        var receiverStream = streams.Open(receiverId, TimeSpan.FromHours(1));
        journal.Watch("receiver", receiverStream);
        await backing.SaveClientAsync(new ClientRegistration(receiverId, receiverStream.ConnectionId, ["g"], null, now + TimeSpan.FromHours(1), now, Subject: "receiver"));
        await transfers.RegisterParticipantsAsync("t-grace", graceSenderId, receiverId);

        // Remote client registered in the shared store, with neither a local stream nor a local transfer.
        var remoteId = Guid.NewGuid();
        await backing.SaveClientAsync(new ClientRegistration(remoteId, "conn-remote", ["g"], null, now + TimeSpan.FromSeconds(10), now, Subject: "remote"));

        clock.Advance(TimeSpan.FromSeconds(11));
        await reconciler.ReconcileLocalAsync();

        Assert.Contains("terminate t-grace", journal.Events);
        Assert.Contains("close conn-local", journal.Events);
        Assert.DoesNotContain("close conn-receiver", journal.Events);
        Assert.DoesNotContain("close conn-remote", journal.Events);
    }

    private sealed class CountingReconciler(Action onPass) : IAccessReconciler
    {
        public Task ReconcileAsync(Guid clientId, CancellationToken cancellationToken = default) => Task.CompletedTask;

        public Task ReconcileLocalAsync(CancellationToken cancellationToken = default)
        {
            onPass();
            return Task.CompletedTask;
        }
    }

    private sealed class NoScanStateStore(IStateStore inner) : IStateStore
    {
        public Task<bool> SaveClientAsync(ClientRegistration client) => inner.SaveClientAsync(client);
        public Task<ClientRegistration?> GetClientAsync(Guid clientId) => inner.GetClientAsync(clientId);
        public Task<ClientRegistration?> GetClientByConnectionIdAsync(string connectionId) => inner.GetClientByConnectionIdAsync(connectionId);
        public Task<IReadOnlyList<ClientRegistration>> GetAllClientsAsync() =>
            throw new InvalidOperationException("GetAllClientsAsync must not be called by local reconciliation.");
        public Task MarkDisconnectedAsync(string connectionId, DateTime whenUtc) => inner.MarkDisconnectedAsync(connectionId, whenUtc);
        public Task DeleteClientAsync(Guid clientId) => inner.DeleteClientAsync(clientId);
        public Task<ClientRegistration?> RenewClientAsync(Guid clientId, string? expectedSubject, IReadOnlySet<string> groups, DateTime? tokenExpiry) =>
            inner.RenewClientAsync(clientId, expectedSubject, groups, tokenExpiry);
        public Task SaveSessionAsync(TransferSession session) => inner.SaveSessionAsync(session);
        public Task<TransferSession?> GetSessionAsync(string transferId) => inner.GetSessionAsync(transferId);
        public Task<int> CountTransfersOpenedByAsync(Guid senderId) => inner.CountTransfersOpenedByAsync(senderId);
        public Task ExtendSessionExpiryAsync(string transferId, DateTime newExpiry) => inner.ExtendSessionExpiryAsync(transferId, newExpiry);
        public Task DeleteSessionAsync(string transferId) => inner.DeleteSessionAsync(transferId);
    }
}
