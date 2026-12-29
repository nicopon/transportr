using Microsoft.Extensions.Logging;
using TransportR.Hub.Diagnostics;
using TransportR.Hub.Interfaces;
using TransportR.Hub.Models;
using TransportR.Hub.Streams;

namespace TransportR.Hub.Services;

internal class TransferTerminator : ITransferTerminator, ITransferRetirer, ITransferReaper
{
    private static readonly TimeSpan ControlRetireGrace = TimeSpan.FromSeconds(2);

    private readonly ITransferManager _transferManager;
    private readonly BridgeManager _bridgeManager;
    private readonly IStateStore _stateStore;
    private readonly ITransferNotifier _notifier;
    private readonly UploadEpochs _epochs;
    private readonly HubMetrics? _metrics;
    private readonly TimeProvider _time;
    private readonly ILogger<TransferTerminator> _logger;

    public TransferTerminator(
        ITransferManager transferManager,
        BridgeManager bridgeManager,
        IStateStore stateStore,
        ITransferNotifier notifier,
        UploadEpochs epochs,
        ILogger<TransferTerminator> logger,
        HubMetrics? metrics = null,
        TimeProvider? timeProvider = null)
    {
        _transferManager = transferManager;
        _bridgeManager = bridgeManager;
        _stateStore = stateStore;
        _notifier = notifier;
        _epochs = epochs;
        _logger = logger;
        _metrics = metrics;
        _time = timeProvider ?? TimeProvider.System;
    }

    public Task TerminateAsync(string transferId, CancellationToken cancellationToken = default) =>
        TerminateAsync(transferId, TransferEndReasons.Host, cancellationToken);

    Task ITransferTerminator.TerminateAsync(string transferId, string reason, CancellationToken cancellationToken) =>
        TerminateAsync(transferId, reason, cancellationToken);

    internal async Task TerminateAsync(string transferId, string reason, CancellationToken cancellationToken = default)
    {
        try
        {
            // Both are read first: removing the transfer takes them with it.
            var held = _transferManager.GetTransfer(transferId) != null;
            var participants = await ReadParticipantsAsync(transferId);

            bool removedTransfer;
            List<ConnectionBridge> bridges;
            try
            {
                (removedTransfer, bridges) = await RemoveAsync(transferId);
            }
            catch (Exception ex)
            {
                // A withdrawn right takes effect here, so the streams are cut whatever the store answers.
                // The session stays there for now: this instance refuses the streams its clients reopen, and
                // deletes it once the store answers.
                _logger.LogError(ex, "The state store did not delete the session of transfer {TransferId}: it is deleted once the store answers", transferId);
                (removedTransfer, bridges) = (held, RemoveBridges(transferId));
            }

            if (removedTransfer || bridges.Count > 0)
            {
                _metrics?.RecordTransferEnded(reason);
            }

            if (participants != null)
            {
                await NotifyClientAsync(participants.SenderId, transferId, cancellationToken);
                await NotifyClientAsync(participants.ReceiverId, transferId, cancellationToken);
            }

            // A participant is free to ignore the event: the streams it holds open are cut here, or
            // they go on carrying data through bridges nothing tracks any more. The event goes out
            // first, so that a client reading it before its streams break says the hub ended the
            // transfer rather than that a stream failed.
            foreach (var bridge in bridges)
            {
                bridge.Cancel();
                _epochs.Abandon(bridge.BridgeKey);
            }
        }
        catch (Exception ex)
        {
            _logger.LogError(ex, "Failed to terminate transfer {TransferId}", transferId);
        }
    }

    // The store is read for a transfer this instance does not hold, and an end does not depend on its answer.
    private async Task<TransferParticipants?> ReadParticipantsAsync(string transferId)
    {
        try
        {
            return await _transferManager.GetParticipantsAsync(transferId);
        }
        catch (Exception ex)
        {
            _logger.LogWarning("The participants of transfer {TransferId} are not told of its end: {Message}", transferId, ex.Message);
            return null;
        }
    }

    public async Task RetireAsync(string transferId)
    {
        try
        {
            var (removedTransfer, bridges) = await RemoveAsync(transferId);
            if (removedTransfer || bridges.Count > 0)
            {
                _metrics?.RecordTransferEnded(TransferEndReasons.Completed);
            }

            var controlKey = BridgeManager.KeyFor(transferId, ConnectionType.Control);
            foreach (var bridge in bridges)
            {
                if (bridge.BridgeKey != controlKey) continue;

                // Complete first so a parked sender control GET ends cleanly; an active receiver
                // write stream gets a short grace window to finish Close(4000) or its final segment.
                var wasActive = bridge.State == BridgeState.Active;
                bridge.Complete();
                if (!wasActive)
                {
                    bridge.Cancel();
                    _epochs.Abandon(bridge.BridgeKey);
                }
                else
                {
                    _ = CancelRetiredControlAfterGraceAsync(bridge);
                }
            }
        }
        catch (Exception ex)
        {
            _logger.LogError(ex, "Failed to retire transfer {TransferId}", transferId);
        }
    }

    private async Task CancelRetiredControlAfterGraceAsync(ConnectionBridge control)
    {
        try
        {
            await Task.Delay(ControlRetireGrace, _time).ConfigureAwait(false);
            control.Cancel();
            _epochs.Abandon(control.BridgeKey);
        }
        catch (Exception ex)
        {
            _logger.LogDebug(ex, "Failed to clean up retired control bridge {BridgeKey}", control.BridgeKey);
        }
    }

    public async Task ReapAsync(string transferId, string reason, CancellationToken cancellationToken)
    {
        if (_transferManager.GetTransfer(transferId) is { Adopted: false })
        {
            _logger.LogInformation("Transfer {TransferId} ended ({Reason}): this instance registered it.", transferId, reason);
            await TerminateAsync(transferId, reason, cancellationToken);
            return;
        }

        Release(transferId);
        _logger.LogInformation(
            "Transfer {TransferId} released on this instance ({Reason}): another instance registered it. " +
            "Its shared session stays, for the instance that carries it or until it expires.",
            transferId, reason);
    }

    public void Release(string transferId)
    {
        try
        {
            _transferManager.Forget(transferId);
            foreach (var bridge in RemoveBridges(transferId))
            {
                bridge.Cancel();
                _epochs.Abandon(bridge.BridgeKey);
            }
        }
        catch (Exception ex)
        {
            _logger.LogError(ex, "Failed to release transfer {TransferId}", transferId);
        }
    }

    // The state goes before the bridges: a stream that reopens in between then meets a transfer that
    // is gone (404, which a client in its closing phase reads as the end) instead of a fresh bridge
    // that waits for a peer that will not come. The bridges removed are left running: after a clean
    // end, the receiver's data GET is still on its way out, and cutting it would cut the end.
    private async Task<(bool RemovedTransfer, List<ConnectionBridge> Bridges)> RemoveAsync(string transferId)
    {
        var removedTransfer = await _transferManager.RemoveTransferAsync(transferId);
        return (removedTransfer, RemoveBridges(transferId));
    }

    private List<ConnectionBridge> RemoveBridges(string transferId)
    {
        var removed = new List<ConnectionBridge>(2);
        if (_bridgeManager.TryRemove(BridgeManager.KeyFor(transferId, ConnectionType.Data), out var data)) removed.Add(data);
        if (_bridgeManager.TryRemove(BridgeManager.KeyFor(transferId, ConnectionType.Control), out var control)) removed.Add(control);
        return removed;
    }

    private async Task NotifyClientAsync(Guid clientId, string transferId, CancellationToken ct)
    {
        try
        {
            var client = await _stateStore.GetClientAsync(clientId);
            if (client != null)
            {
                await _notifier.NotifyCancelTransferAsync(client.ConnectionId, transferId, ct);
            }
        }
        catch (Exception ex)
        {
            _logger.LogDebug("Could not notify client {ClientId} of termination: {Message}", clientId, ex.Message);
        }
    }
}
