using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;
using TransportR.Hub.Diagnostics;
using TransportR.Hub.Interfaces;
using TransportR.Hub.Models;

namespace TransportR.Hub.Services;

internal class TransferCleanupService : BackgroundService
{
    private static readonly TimeSpan SweepInterval = TimeSpan.FromSeconds(10);

    private readonly ITransferManager _transferManager;
    private readonly ITransferReaper _reaper;
    private readonly StoreReachability _store;
    private readonly ILogger<TransferCleanupService> _logger;
    private readonly TimeProvider _time;

    // No activity at all (not even a heartbeat): the peer is gone.
    private readonly TimeSpan _inactivityTimeout;

    // Alive but not advancing. Opt-in: null disables the check entirely.
    private readonly TimeSpan? _stalledProgressTimeout;

    public TransferCleanupService(
        ITransferManager transferManager,
        ITransferReaper reaper,
        StoreReachability store,
        IOptions<DataPlaneConfiguration> config,
        ILogger<TransferCleanupService> logger,
        TimeProvider? timeProvider = null)
    {
        _time = timeProvider ?? TimeProvider.System;
        _inactivityTimeout = TimeSpan.FromSeconds(config.Value.TransferInactivityTimeoutSeconds);
        _stalledProgressTimeout = config.Value.StalledProgressTimeoutSeconds is { } stalled
            ? TimeSpan.FromSeconds(stalled)
            : null;
        _transferManager = transferManager;
        _reaper = reaper;
        _store = store;
        _logger = logger;
    }

    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        _logger.LogInformation(
            "TransferCleanupService started. InactivityTimeout={Inactivity}, StalledProgressTimeout={Stalled}",
            _inactivityTimeout,
            _stalledProgressTimeout?.ToString() ?? "disabled");

        using var timer = new PeriodicTimer(SweepInterval, _time);

        while (await timer.WaitForNextTickAsync(stoppingToken))
        {
            try
            {
                await CleanupStaleTransfersAsync(stoppingToken);
            }
            catch (Exception ex)
            {
                _logger.LogError(ex, "Error during transfer cleanup");
            }
        }
    }

    private async Task CleanupStaleTransfersAsync(CancellationToken ct)
    {
        var countsFrom = await _store.SilenceCountsFromAsync(
            from => _transferManager.GetAllTransfers().Any(transfer => IsInactive(transfer, from) || IsStalled(transfer, from)),
            ct);
        if (countsFrom is not { } silenceFrom) return;

        foreach (var transfer in _transferManager.GetAllTransfers())
        {
            // LastActivityUtc covers Heartbeats and Pings (KeepAlive), so it only fires once the
            // peer has gone silent entirely - that is what keeps a network glitch from killing a
            // healthy transfer.
            if (IsInactive(transfer, silenceFrom))
            {
                _logger.LogWarning("Transfer {TransferId} INACTIVE (LastActivity: {LastActivity}).",
                    transfer.TransferId, transfer.LastActivityUtc);

                await _reaper.ReapAsync(transfer.TransferId, TransferEndReasons.Inactivity, ct);
                continue;
            }

            // A peer that heartbeats but never advances is invisible to the check above. Opt-in,
            // because a reconnection looks exactly like this from here.
            if (IsStalled(transfer, silenceFrom))
            {
                _logger.LogWarning(
                    "Transfer {TransferId} STALLED: alive but no progress since {LastProgress} " +
                    "(ItemsSent={ItemsSent}, AcksReceived={AcksReceived}, ItemsReceived={ItemsReceived}, AcksSent={AcksSent}).",
                    transfer.TransferId, transfer.LastProgressUtc,
                    transfer.ItemsSent, transfer.AcksReceived, transfer.ItemsReceived, transfer.AcksSent);

                await _reaper.ReapAsync(transfer.TransferId, TransferEndReasons.Stalled, ct);
            }
        }
    }

    private bool IsInactive(TransferState transfer, DateTime silenceFrom) =>
        SilentFor(transfer.LastActivityUtc, silenceFrom) > _inactivityTimeout;

    // Progress is read off the heartbeats alone, so it stops with the store even on a transfer whose data flows.
    private bool IsStalled(TransferState transfer, DateTime silenceFrom) =>
        _stalledProgressTimeout is { } timeout && SilentFor(transfer.LastProgressUtc, silenceFrom) > timeout;

    private TimeSpan SilentFor(DateTime lastHeard, DateTime silenceFrom) =>
        _time.GetUtcNow().UtcDateTime - (lastHeard > silenceFrom ? lastHeard : silenceFrom);
}
