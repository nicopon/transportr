using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;
using TransportR.Hub.Interfaces;
using TransportR.Hub.Models;

namespace TransportR.Hub.Services;

/// <summary>
/// What the hub does of a planned stop: refuses what is new, waits for its transfers, and lets go of
/// those a client has gone on with on another instance.
/// </summary>
/// <remarks>
/// The wait is in <see cref="StoppingAsync"/>, which the host runs to its end before it stops any service. The
/// server is one of them, and a transfer needs it to take new requests: each segment of a write stream is
/// one, and so is each stream reopened after a cut.
/// </remarks>
internal sealed class HubDrainService : IHostedLifecycleService
{
    private static readonly TimeSpan DrainPollInterval = TimeSpan.FromMilliseconds(100);
    private static readonly TimeSpan DeparturePollInterval = TimeSpan.FromMilliseconds(250);

    // A client that restarts its streams on this instance has none here for a few round trips.
    private static readonly TimeSpan GoneAfter = TimeSpan.FromSeconds(1);

    // Past the longest pause a client leaves between two reopenings (8 s). Two clients sent back here after
    // their transfer was let go then find each other, instead of being cut in turn as each comes alone.
    private static readonly TimeSpan GoneAgainAfter = TimeSpan.FromSeconds(10);

    private readonly HubDrainState _drain;
    private readonly ClientStreams _streams;
    private readonly BridgeManager _bridgeManager;
    private readonly ITransferManager _transferManager;
    private readonly ITransferReaper _reaper;
    private readonly IStateStore _stateStore;
    private readonly TimeSpan _drainTimeout;
    private readonly TimeSpan _shutdownTimeout;
    private readonly IHostApplicationLifetime _lifetime;
    private readonly TimeProvider _time;
    private readonly ILogger<HubDrainService> _logger;
    private readonly CancellationTokenSource _stopped = new();
    private CancellationTokenRegistration _stoppingRegistration;
    private Task _lettingGo = Task.CompletedTask;

    public HubDrainService(
        HubDrainState drain,
        ClientStreams streams,
        BridgeManager bridgeManager,
        ITransferManager transferManager,
        ITransferReaper reaper,
        IStateStore stateStore,
        IOptions<DataPlaneConfiguration> dataPlane,
        IOptions<HostOptions> host,
        IHostApplicationLifetime lifetime,
        TimeProvider time,
        ILogger<HubDrainService> logger)
    {
        _drain = drain;
        _streams = streams;
        _bridgeManager = bridgeManager;
        _transferManager = transferManager;
        _reaper = reaper;
        _stateStore = stateStore;
        _drainTimeout = TimeSpan.FromSeconds(dataPlane.Value.DrainTimeoutSeconds);
        _shutdownTimeout = host.Value.ShutdownTimeout;
        _lifetime = lifetime;
        _time = time;
        _logger = logger;
    }

    private bool HasActiveWork => _bridgeManager.Bridges.Count > 0 || _transferManager.ActiveCount > 0;

    public Task StartingAsync(CancellationToken cancellationToken) => Task.CompletedTask;

    public Task StartAsync(CancellationToken cancellationToken)
    {
        if (_shutdownTimeout != Timeout.InfiniteTimeSpan && _drainTimeout > _shutdownTimeout)
        {
            _logger.LogWarning(
                "DataPlaneConfiguration.DrainTimeoutSeconds ({DrainTimeoutSeconds}s) exceeds HostOptions.ShutdownTimeout ({ShutdownTimeoutSeconds}s), " +
                "which bounds the whole shutdown: the drain will end there, and the transfers still open will be cut.",
                _drainTimeout.TotalSeconds, _shutdownTimeout.TotalSeconds);
        }

        _stoppingRegistration = _lifetime.ApplicationStopping.Register(BeginDraining);
        return Task.CompletedTask;
    }

    public Task StartedAsync(CancellationToken cancellationToken) => Task.CompletedTask;

    // The event streams close with the drain, so that their clients register on another instance and
    // stay reachable; the bridges and the data streams are left to finish.
    private void BeginDraining()
    {
        if (!_drain.BeginDraining()) return;

        var closed = _streams.CloseAll(TransferInitiator.HubShuttingDown);
        _logger.LogInformation("TransportR hub is draining: refusing new transfers and registrations, event streams closed.");
        _lettingGo = LetGoOfDepartedAsync(closed, _stopped.Token);
    }

    public async Task StoppingAsync(CancellationToken cancellationToken)
    {
        // A host stopped by a call runs this before ApplicationStopping fires.
        BeginDraining();

        if (_drainTimeout <= TimeSpan.Zero || !HasActiveWork)
        {
            return;
        }

        _logger.LogInformation(
            "Waiting up to {DrainTimeoutSeconds}s for {BridgeCount} active bridge(s) and {TransferCount} active transfer(s) to drain...",
            _drainTimeout.TotalSeconds, _bridgeManager.Bridges.Count, _transferManager.ActiveCount);

        using var bound = new CancellationTokenSource(_drainTimeout, _time);
        using var linked = CancellationTokenSource.CreateLinkedTokenSource(bound.Token, cancellationToken);

        while (HasActiveWork && !linked.IsCancellationRequested)
        {
            try
            {
                await Task.Delay(DrainPollInterval, _time, linked.Token).ConfigureAwait(false);
            }
            catch (OperationCanceledException)
            {
                break;
            }
        }

        if (!HasActiveWork)
        {
            _logger.LogInformation("All active transfers and bridges drained before shutdown.");
        }
        else
        {
            _logger.LogWarning(
                "Hub drain finished with {BridgeCount} active bridge(s) and {TransferCount} active transfer(s) still open.",
                _bridgeManager.Bridges.Count, _transferManager.ActiveCount);
        }
    }

    public Task StopAsync(CancellationToken cancellationToken) => Task.CompletedTask;

    // Not before: the server lets the requests under way finish as it stops, and a client can still leave.
    public async Task StoppedAsync(CancellationToken cancellationToken)
    {
        await _stoppingRegistration.DisposeAsync().ConfigureAwait(false);
        await _stopped.CancelAsync().ConfigureAwait(false);
        await _lettingGo.ConfigureAwait(false);
    }

    /// <summary>
    /// Releases, until the host has stopped, each transfer one of whose clients has gone on with it on another
    /// instance. That ends the read stream the other client holds here, so it reopens its streams and follows.
    /// Left alone it would learn of it at its next write, which a sender waiting for an acknowledgement puts off
    /// for a whole <c>PresenceHeartbeatInterval</c>, while the drain waits for a transfer that is not here.
    /// </summary>
    private async Task LetGoOfDepartedAsync(IReadOnlySet<string> closedHere, CancellationToken stopped)
    {
        var letGo = new HashSet<string>();
        try
        {
            while (true)
            {
                foreach (var transfer in _transferManager.GetAllTransfers())
                {
                    var goneAfter = letGo.Contains(transfer.TransferId) ? GoneAgainAfter : GoneAfter;
                    if (await DepartedClientAsync(transfer, goneAfter, closedHere).ConfigureAwait(false) is not { } clientId) continue;

                    letGo.Add(transfer.TransferId);
                    _reaper.Release(transfer.TransferId);
                    _logger.LogInformation(
                        "Transfer {TransferId} let go by the draining hub: client {ClientId} left for another instance. Its shared session stays, for that instance.",
                        transfer.TransferId, clientId);
                }

                await Task.Delay(DeparturePollInterval, _time, stopped).ConfigureAwait(false);
            }
        }
        catch (OperationCanceledException) when (stopped.IsCancellationRequested)
        {
        }
    }

    // A client is on this instance while its read stream is. Its write stream would not say: over segments,
    // no request is open between two of them, and one that left holds its place on the bridge.
    private async Task<Guid?> DepartedClientAsync(TransferState transfer, TimeSpan goneAfter, IReadOnlySet<string> closedHere)
    {
        if (transfer.Completed) return null;

        var read = Bridge(transfer, ConnectionType.Data);
        var acknowledged = Bridge(transfer, ConnectionType.Control);
        var receiverIsHere = read is { ReceiverConnected: true };
        var senderIsHere = acknowledged is { ReceiverConnected: true };
        if (receiverIsHere && senderIsHere) return null;

        var changedAt = Latest(read?.LastActivity, acknowledged?.LastActivity) ?? transfer.LastActivityUtc;
        if (_time.GetUtcNow().UtcDateTime - changedAt < goneAfter) return null;

        var (senderId, receiverId) = (transfer.Participants.SenderId, transfer.Participants.ReceiverId);
        if (!receiverIsHere && await IsElsewhereAsync(receiverId, closedHere).ConfigureAwait(false)) return receiverId;
        if (!senderIsHere && await IsElsewhereAsync(senderId, closedHere).ConfigureAwait(false)) return senderId;
        return null;
    }

    private ConnectionBridge? Bridge(TransferState transfer, ConnectionType type) =>
        _bridgeManager.Bridges.GetValueOrDefault(BridgeManager.KeyFor(transfer.TransferId, type));

    private static DateTime? Latest(DateTime? one, DateTime? other) => one is null || other > one ? other : one;

    // A draining hub registers nobody, so a client connected on a stream the drain did not close is held by
    // another instance. One cut off for a moment is not: its registration still names the stream closed here.
    private async Task<bool> IsElsewhereAsync(Guid clientId, IReadOnlySet<string> closedHere)
    {
        try
        {
            return await _stateStore.GetClientAsync(clientId).ConfigureAwait(false) is { DisconnectedAtUtc: null } client
                && !closedHere.Contains(client.ConnectionId);
        }
        catch (Exception ex)
        {
            _logger.LogDebug(ex, "Could not read where client {ClientId} is registered; its transfer is kept", clientId);
            return false;
        }
    }
}
