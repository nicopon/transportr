using Microsoft.Extensions.Logging.Abstractions;
using Microsoft.Extensions.Options;
using Microsoft.Extensions.Time.Testing;
using TransportR.Hub;
using TransportR.Hub.Interfaces;
using TransportR.Hub.Services;
using TransportR.Hub.Streams;

namespace TransportR.Tests;

/// <summary>
/// Unit tests for TransferManager (session and participant management).
/// </summary>
public class TransferManagerTests
{
    // ========== Participant & Session Tests ==========

    [Fact]
    public async Task RegisterParticipants_ThenGetParticipants_ReturnsParticipants()
    {
        // Arrange
        var stateStore = new InMemoryStateStore();
        var manager = new TransferManager(stateStore);
        var senderId = Guid.NewGuid();
        var receiverId = Guid.NewGuid();

        // Act
        await manager.RegisterParticipantsAsync("transfer-1", senderId, receiverId);

        // Assert - Check Manager Memory
        var result = await manager.GetParticipantsAsync("transfer-1");
        Assert.NotNull(result);
        Assert.Equal(senderId, result.SenderId);
        Assert.Equal(receiverId, result.ReceiverId);

        // Assert - Check State Store (Persistence)
        var session = await stateStore.GetSessionAsync("transfer-1");
        Assert.NotNull(session);
        Assert.Equal(senderId, session.SenderId);
    }

    [Fact]
    public async Task GetParticipants_NotFound_ReturnsNull()
    {
        var manager = new TransferManager(new InMemoryStateStore());
        Assert.Null(await manager.GetParticipantsAsync("non-existent"));
    }

    [Fact]
    public async Task Track_OfATransferRegisteredElsewhere_HoldsItFromTheStore()
    {
        // A replica that takes over the streams of a transfer another one registered, after a failover.
        var stateStore = new InMemoryStateStore();
        var manager = new TransferManager(stateStore);
        var transferId = "transfer-ha";
        var session = new TransferSession(transferId, Guid.NewGuid(), Guid.NewGuid(), DateTime.UtcNow, DateTime.UtcNow.AddMinutes(5));
        await stateStore.SaveSessionAsync(session);

        var state = await manager.TrackAsync(transferId);

        Assert.NotNull(state);
        Assert.True(state.Adopted);
        Assert.Same(state, manager.GetTransfer(transferId));
        Assert.Equal(session.SenderId, manager.GetAllParticipants()[transferId].SenderId);
    }

    [Fact]
    public async Task Forget_DropsTheStateHere_AndLeavesTheSharedSession_ForAStreamToAdoptAgain()
    {
        var stateStore = new InMemoryStateStore();
        var manager = new TransferManager(stateStore);
        const string transferId = "transfer-ha";
        await stateStore.SaveSessionAsync(new TransferSession(transferId, Guid.NewGuid(), Guid.NewGuid(), DateTime.UtcNow, DateTime.UtcNow.AddMinutes(5)));
        await manager.TrackAsync(transferId);

        Assert.True(manager.Forget(transferId));

        Assert.Null(manager.GetTransfer(transferId));
        Assert.False(manager.GetAllParticipants().ContainsKey(transferId));
        Assert.NotNull(await stateStore.GetSessionAsync(transferId));
        Assert.True((await manager.TrackAsync(transferId))!.Adopted);
    }

    // ========== Stats Tests ==========

    [Fact]
    public async Task UpdateSenderStats_RecordsOnAHeldTransfer()
    {
        var manager = new TransferManager(new InMemoryStateStore());
        await manager.RegisterParticipantsAsync("transfer-s", Guid.NewGuid(), Guid.NewGuid());

        await manager.UpdateSenderStatsAsync("transfer-s", 1000, 5);
        var state = manager.GetTransfer("transfer-s");

        Assert.NotNull(state);
        Assert.Equal(1000, state.ItemsSent);
        Assert.Equal(5, state.AcksReceived);
    }

    [Fact]
    public async Task UpdateReceiverStats_RecordsOnAHeldTransfer()
    {
        var manager = new TransferManager(new InMemoryStateStore());
        await manager.RegisterParticipantsAsync("transfer-r", Guid.NewGuid(), Guid.NewGuid());

        await manager.UpdateReceiverStatsAsync("transfer-r", 500, 3);
        var state = manager.GetTransfer("transfer-r");

        Assert.NotNull(state);
        Assert.Equal(500, state.ItemsReceived);
        Assert.Equal(3, state.AcksSent);
    }

    [Fact]
    public async Task Heartbeats_OfATransferNotHeld_StartNoState()
    {
        // A heartbeat that outlives its transfer: a state started here would be the sweep's to end.
        var manager = new TransferManager(new InMemoryStateStore());

        await manager.UpdateSenderStatsAsync("transfer-gone", 1000, 5);
        await manager.UpdateReceiverStatsAsync("transfer-gone", 500, 3);

        Assert.Empty(manager.GetAllTransfers());
    }

    // ========== Session Expiry Tests ==========

    [Fact]
    public async Task Heartbeats_ExtendTheSessionAtOnce_ThenAtMostOnceEveryTenSeconds()
    {
        var clock = new FakeTimeProvider();
        var store = new ControlledStateStore(clock);
        var manager = new TransferManager(store, clock);
        await manager.RegisterParticipantsAsync("transfer-1", Guid.NewGuid(), Guid.NewGuid());
        Assert.Empty(store.Extensions);

        var first = clock.GetUtcNow().UtcDateTime;
        await manager.KeepAliveAsync("transfer-1");
        Assert.Equal([first + TransferManager.SessionTtl], store.Extensions);

        // One interval for the transfer, whichever side reports and by whichever route.
        await manager.UpdateSenderStatsAsync("transfer-1", 100, 1);
        await manager.UpdateReceiverStatsAsync("transfer-1", 100, 1);
        clock.Advance(TimeSpan.FromSeconds(10));
        await manager.KeepAliveAsync("transfer-1");
        Assert.Single(store.Extensions);

        clock.Advance(TimeSpan.FromSeconds(1));
        var second = clock.GetUtcNow().UtcDateTime;
        await manager.UpdateSenderStatsAsync("transfer-1", 200, 2);
        await manager.UpdateReceiverStatsAsync("transfer-1", 200, 2);
        Assert.Equal([first + TransferManager.SessionTtl, second + TransferManager.SessionTtl], store.Extensions);
    }

    [Fact]
    public async Task AnAdoptedTransfer_ExtendsTheSessionAtItsFirstHeartbeat_AndAgainOnceForgottenAndAdoptedAnew()
    {
        // The session may be near its expiry when another instance picks the transfer up: an interval
        // started by an earlier hold must not delay the first extension of a new one.
        var clock = new FakeTimeProvider();
        var store = new ControlledStateStore(clock);
        var manager = new TransferManager(store, clock);
        var now = clock.GetUtcNow().UtcDateTime;
        await store.SaveSessionAsync(new TransferSession("transfer-1", Guid.NewGuid(), Guid.NewGuid(), now, now.AddMinutes(5)));

        await manager.TrackAsync("transfer-1");
        await manager.KeepAliveAsync("transfer-1");
        await manager.KeepAliveAsync("transfer-1");
        Assert.Single(store.Extensions);

        manager.Forget("transfer-1");
        await manager.TrackAsync("transfer-1");
        await manager.KeepAliveAsync("transfer-1");
        await manager.KeepAliveAsync("transfer-1");
        Assert.Equal(2, store.Extensions.Count);
    }

    [Fact]
    public async Task AnExtensionTheStoreFails_IsNotTriedAgainBeforeTheInterval()
    {
        // The bytes of a stream ask for one at every read: a store that is down would get them all.
        var clock = new FakeTimeProvider();
        var store = new ControlledStateStore(clock) { FailExtensions = true };
        var manager = new TransferManager(store, clock);
        await manager.RegisterParticipantsAsync("transfer-1", Guid.NewGuid(), Guid.NewGuid());

        await Assert.ThrowsAsync<InvalidOperationException>(() => manager.KeepAliveAsync("transfer-1"));
        await manager.KeepAliveAsync("transfer-1");
        Assert.Single(store.Extensions);

        clock.Advance(TimeSpan.FromSeconds(11));
        await Assert.ThrowsAsync<InvalidOperationException>(() => manager.KeepAliveAsync("transfer-1"));
        Assert.Equal(2, store.Extensions.Count);
    }

    // ========== Cleanup Tests ==========

    [Fact]
    public async Task RemoveTransfer_ClearsMemoryAndStore()
    {
        // Arrange
        var stateStore = new InMemoryStateStore();
        var manager = new TransferManager(stateStore);
        var id = "transfer-del";

        await manager.RegisterParticipantsAsync(id, Guid.NewGuid(), Guid.NewGuid());
        await manager.UpdateSenderStatsAsync(id, 100, 1);

        // Act
        await manager.RemoveTransferAsync(id);

        // Assert
        Assert.Null(await manager.GetParticipantsAsync(id));
        Assert.Null(manager.GetTransfer(id));
        Assert.Null(await stateStore.GetSessionAsync(id));
    }

    [Fact]
    public async Task RemoveTransfer_OfATransferThatNeverReported_ClearsMemoryAndStore()
    {
        // The state a handshake that failed leaves behind: participants and the state registered with
        // them, and no statistics.
        var stateStore = new InMemoryStateStore();
        var manager = new TransferManager(stateStore);
        var id = "transfer-unreg";

        await manager.RegisterParticipantsAsync(id, Guid.NewGuid(), Guid.NewGuid());

        await manager.RemoveTransferAsync(id);

        Assert.Null(await manager.GetParticipantsAsync(id));
        Assert.Null(manager.GetTransfer(id));
        Assert.Null(await stateStore.GetSessionAsync(id));
    }

    [Fact]
    public async Task RegisterParticipants_StartsTheTransferState()
    {
        // The inactivity sweep walks the states. One that appears only with the first statistics
        // report leaves a transfer that ends sooner with nothing for the sweep to find.
        var manager = new TransferManager(new InMemoryStateStore());

        await manager.RegisterParticipantsAsync("transfer-1", Guid.NewGuid(), Guid.NewGuid());

        Assert.False(manager.GetTransfer("transfer-1")!.Adopted);
        Assert.Single(manager.GetAllTransfers());
    }

    [Fact]
    public async Task RegisterParticipants_ThatTheStoreRefuses_LeavesNothingForTheSweep()
    {
        // The handshake fails before anyone has heard of the transfer. A state left here would have the
        // inactivity sweep cancel it with both clients a minute later.
        var manager = new TransferManager(new ControlledStateStore { RefuseSessions = true });

        await Assert.ThrowsAsync<InvalidOperationException>(
            () => manager.RegisterParticipantsAsync("transfer-1", Guid.NewGuid(), Guid.NewGuid()));

        Assert.Empty(manager.GetAllTransfers());
        Assert.Empty(manager.GetAllParticipants());
    }

    [Fact]
    public async Task Track_WhileTheTransferIsBeingRemoved_DoesNotBringItBack()
    {
        // Until the store has deleted the shared session, a stream reopening on this instance finds it
        // there.
        var store = new ControlledStateStore();
        var manager = new TransferManager(store);
        await manager.RegisterParticipantsAsync("transfer-1", Guid.NewGuid(), Guid.NewGuid());

        var heldDeletion = store.HoldDeletions();
        var removal = manager.RemoveTransferAsync("transfer-1");
        await store.DeletionStarted.Task.WaitAsync(TimeSpan.FromSeconds(5));

        Assert.Null(await manager.TrackAsync("transfer-1"));

        heldDeletion.SetResult();
        await removal;
        Assert.Empty(manager.GetAllTransfers());
    }

    [Fact]
    public async Task AReplicaThatOnlyReadsATransfer_DoesNotEndItForTheSilenceThatFollows()
    {
        // A replica that refuses a misrouted request, or checks whether the hub still holds a transfer,
        // reads it from the shared store. It hears no heartbeat of a transfer it does not carry, so a
        // read that started a state there would have its inactivity sweep reap the transfer.
        var clock = new FakeTimeProvider();
        var store = new InMemoryStateStore(timeProvider: clock);
        var replicaA = new TransferManager(store, clock);
        var replicaB = new TransferManager(store, clock);

        await replicaA.RegisterParticipantsAsync("transfer-1", Guid.NewGuid(), Guid.NewGuid());
        Assert.NotNull(await replicaB.GetParticipantsAsync("transfer-1"));

        await SweepPastTheTimeoutAsync(clock, replicaB, store, new BridgeManager(NullLoggerFactory.Instance), new RecordingNotifier());

        Assert.NotNull(await store.GetSessionAsync("transfer-1"));
    }

    [Fact]
    public async Task AReplicaThatAdoptedATransfer_ReleasesItForTheSilenceThatFollows_WithoutEndingIt()
    {
        // A misrouted stream, or a load balancer that moved the transfer's requests while the instance
        // that registered it lives: replica B adopts the transfer and hears only what is routed to it.
        var clock = new FakeTimeProvider();
        var store = new InMemoryStateStore(timeProvider: clock);
        var replicaA = new TransferManager(store, clock);
        var replicaB = new TransferManager(store, clock);
        var bridgesOfB = new BridgeManager(NullLoggerFactory.Instance);
        var notifier = new RecordingNotifier();
        var senderId = Guid.NewGuid();
        var receiverId = Guid.NewGuid();
        await store.SaveClientAsync(new ClientRegistration(senderId, "conn-sender", ["senders"], null, null, clock.GetUtcNow().UtcDateTime));
        await store.SaveClientAsync(new ClientRegistration(receiverId, "conn-receiver", ["receivers"], null, null, clock.GetUtcNow().UtcDateTime));

        await replicaA.RegisterParticipantsAsync("transfer-1", senderId, receiverId);
        Assert.True((await replicaB.TrackAsync("transfer-1"))!.Adopted);
        bridgesOfB.GetOrCreate("transfer-1", ConnectionType.Data);

        await SweepPastTheTimeoutAsync(clock, replicaB, store, bridgesOfB, notifier);

        Assert.Null(replicaB.GetTransfer("transfer-1"));
        Assert.Empty(bridgesOfB.Bridges);
        Assert.NotNull(replicaA.GetTransfer("transfer-1"));
        Assert.NotNull(await store.GetSessionAsync("transfer-1"));
        Assert.DoesNotContain("transfer-1", notifier.TransferIds);
    }

    // Runs the inactivity sweep of a replica until it has reaped "witness", a silent transfer the
    // replica registered: by then the sweep has run past the timeout for every transfer it holds.
    private static async Task SweepPastTheTimeoutAsync(
        FakeTimeProvider clock, TransferManager replica, IStateStore store, BridgeManager bridges, ITransferNotifier notifier)
    {
        var reaper = new SignallingReaper(new TransferTerminator(
            replica, bridges, store, notifier,
            new UploadEpochs(clock, NullLogger<UploadEpochs>.Instance), NullLogger<TransferTerminator>.Instance));
        var config = new DataPlaneConfiguration();
        using var cleanup = new TransferCleanupService(
            replica, reaper, new StoreReachability(store, NullLogger<StoreReachability>.Instance, clock), Options.Create(config), NullLogger<TransferCleanupService>.Instance, clock);

        await replica.RegisterParticipantsAsync("witness", Guid.NewGuid(), Guid.NewGuid());
        await cleanup.StartAsync(CancellationToken.None);

        var step = TimeSpan.FromSeconds(10);
        var limit = TimeSpan.FromSeconds(config.TransferInactivityTimeoutSeconds * 3);
        for (var moved = TimeSpan.Zero; moved < limit && !reaper.WitnessReaped.Task.IsCompleted; moved += step)
        {
            clock.Advance(step);
            await Task.WhenAny(reaper.WitnessReaped.Task, Task.Delay(100));
        }

        // Stopping waits for the sweep in progress, which may reach the other transfers after the witness.
        await cleanup.StopAsync(CancellationToken.None);

        Assert.True(reaper.WitnessReaped.Task.IsCompleted, "the sweep never ran past the inactivity timeout");
        Assert.Null(await store.GetSessionAsync("witness"));
    }

    private sealed class SignallingReaper(ITransferReaper inner) : ITransferReaper
    {
        public TaskCompletionSource WitnessReaped { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);

        public async Task ReapAsync(string transferId, string reason, CancellationToken cancellationToken)
        {
            await inner.ReapAsync(transferId, reason, cancellationToken);
            if (transferId == "witness") WitnessReaped.TrySetResult();
        }

        public void Release(string transferId) => inner.Release(transferId);
    }

    /// <summary>The in-memory store, with session writes the test can refuse, hold or count.</summary>
    private sealed class ControlledStateStore(TimeProvider? clock = null) : IStateStore
    {
        private readonly InMemoryStateStore _inner = new(timeProvider: clock);
        private TaskCompletionSource? _heldDeletions;

        public bool RefuseSessions { get; init; }

        public bool FailExtensions { get; init; }

        /// <summary>The expiry each extension asked for, in order, those that failed included.</summary>
        public List<DateTime> Extensions { get; } = [];

        public TaskCompletionSource DeletionStarted { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);

        /// <summary>Holds every session deletion until the returned source is completed.</summary>
        public TaskCompletionSource HoldDeletions() =>
            _heldDeletions = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);

        public Task SaveSessionAsync(TransferSession session) => RefuseSessions
            ? Task.FromException(new InvalidOperationException("The store is unavailable."))
            : _inner.SaveSessionAsync(session);

        public async Task DeleteSessionAsync(string transferId)
        {
            DeletionStarted.TrySetResult();
            if (_heldDeletions != null) await _heldDeletions.Task;
            await _inner.DeleteSessionAsync(transferId);
        }

        public Task<TransferSession?> GetSessionAsync(string transferId) => _inner.GetSessionAsync(transferId);
        public Task<int> CountTransfersOpenedByAsync(Guid senderId) => _inner.CountTransfersOpenedByAsync(senderId);

        public Task ExtendSessionExpiryAsync(string transferId, DateTime newExpiry)
        {
            Extensions.Add(newExpiry);
            return FailExtensions
                ? Task.FromException(new InvalidOperationException("The store is unavailable."))
                : _inner.ExtendSessionExpiryAsync(transferId, newExpiry);
        }

        public Task<bool> SaveClientAsync(ClientRegistration client) => _inner.SaveClientAsync(client);
        public Task<ClientRegistration?> RenewClientAsync(Guid clientId, string? expectedSubject, IReadOnlySet<string> groups, DateTime? tokenExpiry) =>
            _inner.RenewClientAsync(clientId, expectedSubject, groups, tokenExpiry);
        public Task<ClientRegistration?> GetClientAsync(Guid clientId) => _inner.GetClientAsync(clientId);
        public Task<ClientRegistration?> GetClientByConnectionIdAsync(string connectionId) => _inner.GetClientByConnectionIdAsync(connectionId);
        public Task<IReadOnlyList<ClientRegistration>> GetAllClientsAsync() => _inner.GetAllClientsAsync();
        public Task MarkDisconnectedAsync(string connectionId, DateTime whenUtc) => _inner.MarkDisconnectedAsync(connectionId, whenUtc);
    }

    private sealed class RecordingNotifier : ITransferNotifier
    {
        private readonly System.Collections.Concurrent.ConcurrentQueue<string> _transferIds = new();

        public IReadOnlyCollection<string> TransferIds => _transferIds;

        public Task NotifyCancelTransferAsync(string connectionId, string transferId, CancellationToken cancellationToken = default)
        {
            _transferIds.Enqueue(transferId);
            return Task.CompletedTask;
        }
    }
}
