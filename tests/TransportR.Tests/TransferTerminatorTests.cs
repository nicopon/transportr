using Microsoft.Extensions.Logging.Abstractions;
using Microsoft.Extensions.Time.Testing;
using TransportR.Hub;
using TransportR.Hub.Interfaces;
using TransportR.Hub.Models;
using TransportR.Hub.Services;
using TransportR.Hub.Streams;

namespace TransportR.Tests;

public class TransferTerminatorTests
{
    private readonly InMemoryStateStore _stateStore = new();
    private readonly TransferManager _transferManager;
    private readonly BridgeManager _bridgeManager = new(NullLoggerFactory.Instance);
    private readonly RecordingNotifier _notifier = new();
    private readonly UploadEpochs _epochs = new(TimeProvider.System, NullLogger<UploadEpochs>.Instance);
    private readonly TransferTerminator _terminator;

    public TransferTerminatorTests()
    {
        _transferManager = new TransferManager(_stateStore);
        _terminator = new TransferTerminator(
            _transferManager, _bridgeManager, _stateStore, _notifier, _epochs, NullLogger<TransferTerminator>.Instance);
    }

    [Fact]
    public async Task TerminateAsync_RemovesStateAndBridges_AndNotifiesBothParticipants()
    {
        var senderId = Guid.NewGuid();
        var receiverId = Guid.NewGuid();
        const string transferId = "transfer-1";

        await _stateStore.SaveClientAsync(new ClientRegistration(senderId, "conn-sender", ["senders"], null, null, DateTime.UtcNow));
        await _stateStore.SaveClientAsync(new ClientRegistration(receiverId, "conn-receiver", ["receivers"], null, null, DateTime.UtcNow));
        await _transferManager.RegisterParticipantsAsync(transferId, senderId, receiverId);

        var dataKey = BridgeManager.KeyFor(transferId, ConnectionType.Data);
        var controlKey = BridgeManager.KeyFor(transferId, ConnectionType.Control);
        _bridgeManager.GetOrCreate(transferId, ConnectionType.Data);
        _bridgeManager.GetOrCreate(transferId, ConnectionType.Control);

        await _terminator.TerminateAsync(transferId);

        Assert.Null(await _transferManager.GetParticipantsAsync(transferId));
        Assert.False(_bridgeManager.Bridges.ContainsKey(dataKey));
        Assert.False(_bridgeManager.Bridges.ContainsKey(controlKey));
        Assert.Equal(["conn-sender", "conn-receiver"], _notifier.NotifiedConnectionIds);
    }

    [Fact]
    public async Task TerminateAsync_WhenTheStoreDoesNotDeleteTheSession_StillCutsTheStreams_AndNotifiesBothParticipants()
    {
        // Ending a transfer is how a withdrawn right takes effect: a store that is down must not leave
        // the data flowing.
        const string transferId = "transfer-1";
        await RegisterBothClientsAsync(out var senderId, out var receiverId);
        await _transferManager.RegisterParticipantsAsync(transferId, senderId, receiverId);
        var transfers = new TransferManagerSpy(_transferManager, () => throw new IOException("the store is down"));
        var terminator = new TransferTerminator(
            transfers, _bridgeManager, _stateStore, _notifier, _epochs, NullLogger<TransferTerminator>.Instance);
        var data = _bridgeManager.GetOrCreate(transferId, ConnectionType.Data);
        var control = _bridgeManager.GetOrCreate(transferId, ConnectionType.Control);

        await terminator.TerminateAsync(transferId);

        Assert.Empty(_bridgeManager.Bridges);
        Assert.Equal((BridgeState.Cancelled, BridgeState.Cancelled), (data.State, control.State));
        Assert.Equal(["conn-sender", "conn-receiver"], _notifier.NotifiedConnectionIds);
    }

    [Fact]
    public async Task TerminateAsync_UnknownTransfer_DoesNothingAndDoesNotThrow()
    {
        await _terminator.TerminateAsync("no-such-transfer");

        Assert.Empty(_notifier.NotifiedConnectionIds);
    }

    [Fact]
    public async Task RetireAsync_RemovesStateAndBridges_AndTellsNobody()
    {
        var senderId = Guid.NewGuid();
        var receiverId = Guid.NewGuid();
        const string transferId = "transfer-1";

        await _stateStore.SaveClientAsync(new ClientRegistration(senderId, "conn-sender", ["senders"], null, null, DateTime.UtcNow));
        await _stateStore.SaveClientAsync(new ClientRegistration(receiverId, "conn-receiver", ["receivers"], null, null, DateTime.UtcNow));
        await _transferManager.RegisterParticipantsAsync(transferId, senderId, receiverId);

        var dataKey = BridgeManager.KeyFor(transferId, ConnectionType.Data);
        var controlKey = BridgeManager.KeyFor(transferId, ConnectionType.Control);
        _bridgeManager.GetOrCreate(transferId, ConnectionType.Data);
        _bridgeManager.GetOrCreate(transferId, ConnectionType.Control);

        await _terminator.RetireAsync(transferId);

        Assert.Null(await _transferManager.GetParticipantsAsync(transferId));
        Assert.Null(_transferManager.GetTransfer(transferId));
        Assert.Null(await _stateStore.GetSessionAsync(transferId));
        Assert.Empty(_bridgeManager.Bridges);
        Assert.Empty(_notifier.NotifiedConnectionIds);
    }

    [Fact]
    public async Task RetireAsync_CompletesParkedControlReceiver_AndCancelsIdleControlBridge()
    {
        const string transferId = "transfer-control-retire";
        await _transferManager.RegisterParticipantsAsync(transferId, Guid.NewGuid(), Guid.NewGuid());
        var control = _bridgeManager.GetOrCreate(transferId, ConnectionType.Control);
        var receiverRegistered = control.RegisterReceiverAsync(Stream.Null, Guid.NewGuid());

        await _terminator.RetireAsync(transferId);

        Assert.True(control.CompletionTask.IsCompletedSuccessfully);
        Assert.False(await receiverRegistered.WaitAsync(TimeSpan.FromSeconds(5)));
    }

    [Fact]
    public async Task RetireAsync_RemovesTheStateBeforeTheBridges()
    {
        // A stream that reopens between the two must find the transfer gone. Were the bridges to go
        // first it would be handed a new one, and wait for a peer that is not coming.
        const string transferId = "transfer-1";
        var dataKey = BridgeManager.KeyFor(transferId, ConnectionType.Data);
        var bridgesWhenTheStateWasRemoved = new List<string>();
        var transfers = new TransferManagerSpy(_transferManager, () =>
            bridgesWhenTheStateWasRemoved.AddRange(_bridgeManager.Bridges.Keys));
        var terminator = new TransferTerminator(
            transfers, _bridgeManager, _stateStore, _notifier, _epochs, NullLogger<TransferTerminator>.Instance);
        await _transferManager.RegisterParticipantsAsync(transferId, Guid.NewGuid(), Guid.NewGuid());
        _bridgeManager.GetOrCreate(transferId, ConnectionType.Data);

        await terminator.RetireAsync(transferId);

        Assert.Equal([dataKey], bridgesWhenTheStateWasRemoved);
        Assert.Empty(_bridgeManager.Bridges);
    }

    [Fact]
    public async Task RetireAsync_WhenTheStateCannotBeRemoved_DoesNotThrow_AndStillRetiresTheBridges()
    {
        // The data stream's last request waits on the retirement: a store that fails must not fail it.
        const string transferId = "transfer-1";
        var clock = new FakeTimeProvider();
        var transfers = new TransferManagerSpy(_transferManager, () => throw new IOException("the store is down"));
        var terminator = new TransferTerminator(
            transfers, _bridgeManager, _stateStore, _notifier, _epochs, NullLogger<TransferTerminator>.Instance, timeProvider: clock);
        _bridgeManager.GetOrCreate(transferId, ConnectionType.Data);
        var control = _bridgeManager.GetOrCreate(transferId, ConnectionType.Control);
        await Task.WhenAll(
            control.RegisterSenderAsync(Stream.Null, Guid.NewGuid()),
            control.RegisterReceiverAsync(Stream.Null, Guid.NewGuid()));
        var acknowledging = control.SenderToken;

        await terminator.RetireAsync(transferId);

        Assert.Empty(_bridgeManager.Bridges);
        Assert.True(control.CompletionTask.IsCompletedSuccessfully);
        Assert.False(acknowledging.IsCancellationRequested, "the receiver's write stream was given no time to end");
        clock.Advance(TimeSpan.FromSeconds(2));
        Assert.True(SpinWait.SpinUntil(() => acknowledging.IsCancellationRequested, TimeSpan.FromSeconds(5)));
    }

    [Fact]
    public async Task ReapAsync_OfATransferThisInstanceRegistered_EndsItForEveryone()
    {
        const string transferId = "transfer-1";
        await RegisterBothClientsAsync(out var senderId, out var receiverId);
        await _transferManager.RegisterParticipantsAsync(transferId, senderId, receiverId);
        _bridgeManager.GetOrCreate(transferId, ConnectionType.Data);

        await _terminator.ReapAsync(transferId, "inactivity", CancellationToken.None);

        Assert.Null(_transferManager.GetTransfer(transferId));
        Assert.Null(await _stateStore.GetSessionAsync(transferId));
        Assert.Empty(_bridgeManager.Bridges);
        Assert.Equal(["conn-sender", "conn-receiver"], _notifier.NotifiedConnectionIds);
    }

    [Fact]
    public async Task ReapAsync_OfATransferAdoptedFromTheStore_ReleasesItHere_KeepsTheSession_AndTellsNobody()
    {
        // Another instance registered the transfer and may be carrying it: what this one hears of it
        // is the part routed here, and ending it would end a healthy transfer.
        const string transferId = "transfer-1";
        await RegisterBothClientsAsync(out var senderId, out var receiverId);
        await _stateStore.SaveSessionAsync(new TransferSession(transferId, senderId, receiverId, DateTime.UtcNow, DateTime.UtcNow.AddMinutes(5)));
        Assert.True((await _transferManager.TrackAsync(transferId))!.Adopted);
        var bridge = _bridgeManager.GetOrCreate(transferId, ConnectionType.Data);

        await _terminator.ReapAsync(transferId, "inactivity", CancellationToken.None);

        Assert.Null(_transferManager.GetTransfer(transferId));
        Assert.NotNull(await _stateStore.GetSessionAsync(transferId));
        Assert.Empty(_bridgeManager.Bridges);
        Assert.Equal(BridgeState.Cancelled, bridge.State);
        Assert.Empty(_notifier.NotifiedConnectionIds);
    }

    [Fact]
    public async Task ReapAsync_OfABridgeWhoseTransferThisInstanceDoesNotHold_ReleasesTheBridgeAlone()
    {
        const string transferId = "transfer-1";
        await RegisterBothClientsAsync(out var senderId, out var receiverId);
        await _stateStore.SaveSessionAsync(new TransferSession(transferId, senderId, receiverId, DateTime.UtcNow, DateTime.UtcNow.AddMinutes(5)));
        _bridgeManager.GetOrCreate(transferId, ConnectionType.Data);

        await _terminator.ReapAsync(transferId, "bridge_timeout", CancellationToken.None);

        Assert.NotNull(await _stateStore.GetSessionAsync(transferId));
        Assert.Empty(_bridgeManager.Bridges);
        Assert.Empty(_notifier.NotifiedConnectionIds);
    }

    private Task RegisterBothClientsAsync(out Guid senderId, out Guid receiverId)
    {
        senderId = Guid.NewGuid();
        receiverId = Guid.NewGuid();
        return Task.WhenAll(
            _stateStore.SaveClientAsync(new ClientRegistration(senderId, "conn-sender", ["senders"], null, null, DateTime.UtcNow)),
            _stateStore.SaveClientAsync(new ClientRegistration(receiverId, "conn-receiver", ["receivers"], null, null, DateTime.UtcNow)));
    }

    private sealed class TransferManagerSpy(TransferManager inner, Action onRemove) : ITransferManager
    {
        public Task<bool> RemoveTransferAsync(string transferId)
        {
            onRemove();
            return inner.RemoveTransferAsync(transferId);
        }

        public IReadOnlyCollection<string> OwedRemovals() => inner.OwedRemovals();
        public Task RegisterParticipantsAsync(string transferId, Guid senderId, Guid receiverId, bool openedBySender) =>
            inner.RegisterParticipantsAsync(transferId, senderId, receiverId, openedBySender);
        public Task<TransferParticipants?> GetParticipantsAsync(string transferId) => inner.GetParticipantsAsync(transferId);
        public Task<TransferState?> TrackAsync(string transferId) => inner.TrackAsync(transferId);
        public bool Forget(string transferId) => inner.Forget(transferId);
        public Task UpdateSenderStatsAsync(string transferId, long itemsSent, long acksReceived) => inner.UpdateSenderStatsAsync(transferId, itemsSent, acksReceived);
        public Task UpdateReceiverStatsAsync(string transferId, long itemsReceived, long acksSent) => inner.UpdateReceiverStatsAsync(transferId, itemsReceived, acksSent);
        public IReadOnlyDictionary<string, TransferParticipants> GetAllParticipants() => inner.GetAllParticipants();
        public TransferState? GetTransfer(string transferId) => inner.GetTransfer(transferId);
        public IEnumerable<TransferState> GetAllTransfers() => inner.GetAllTransfers();
        public Task KeepAliveAsync(string transferId) => inner.KeepAliveAsync(transferId);
    }

    private class RecordingNotifier : ITransferNotifier
    {
        public List<string> NotifiedConnectionIds { get; } = new();

        public Task NotifyCancelTransferAsync(string connectionId, string transferId, CancellationToken cancellationToken = default)
        {
            NotifiedConnectionIds.Add(connectionId);
            return Task.CompletedTask;
        }
    }
}
