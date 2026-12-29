using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;
using TransportR.Hub.Diagnostics;
using TransportR.Hub.Interfaces;
using TransportR.Hub.Models;

namespace TransportR.Hub.Services;

/// <summary>
/// Reaps the transfer of a bridge left short of <see cref="BridgeState.Active"/> for
/// <c>BridgeTimeoutSeconds</c> through <see cref="ITransferReaper"/>, which cancels the bridge and
/// so releases the requests parked on it.
/// </summary>
internal class BridgeCleanupService : BackgroundService
{
    private static readonly TimeSpan SweepInterval = TimeSpan.FromSeconds(5);

    // A sweep that failed is not repeated at once: what broke it is likely to still be broken.
    private static readonly TimeSpan SweepErrorPause = TimeSpan.FromSeconds(10);

    private readonly ILogger<BridgeCleanupService> _logger;
    private readonly ITransferReaper _reaper;
    private readonly BridgeManager _bridgeManager;
    private readonly StoreReachability _store;
    private readonly DataPlaneConfiguration _config;
    private readonly TimeProvider _time;

    public BridgeCleanupService(
        ILogger<BridgeCleanupService> logger,
        ITransferReaper reaper,
        BridgeManager bridgeManager,
        StoreReachability store,
        IOptions<DataPlaneConfiguration> config,
        TimeProvider? timeProvider = null)
    {
        _time = timeProvider ?? TimeProvider.System;
        _logger = logger;
        _reaper = reaper;
        _bridgeManager = bridgeManager;
        _store = store;
        _config = config.Value;
    }

    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        _logger.LogInformation("BridgeCleanupService started. Timeout: {Timeout}s", _config.BridgeTimeoutSeconds);

        while (!stoppingToken.IsCancellationRequested)
        {
            try
            {
                await CleanupStaleBridgesAsync(stoppingToken);
                await Task.Delay(SweepInterval, _time, stoppingToken);
            }
            catch (OperationCanceledException) when (stoppingToken.IsCancellationRequested)
            {
                break;
            }
            catch (Exception ex)
            {
                _logger.LogError(ex, "Error in bridge cleanup loop");
                await Task.Delay(SweepErrorPause, _time, stoppingToken);
            }
        }

        _logger.LogInformation("BridgeCleanupService stopped");
    }

    private async Task CleanupStaleBridgesAsync(CancellationToken ct)
    {
        var timeout = TimeSpan.FromSeconds(_config.BridgeTimeoutSeconds);

        // The peer a bridge waits for is admitted from the store: an outage keeps it away.
        var countsFrom = await _store.SilenceCountsFromAsync(
            from => _bridgeManager.Bridges.Any(entry => WaitingFor(entry.Value, from) >= timeout),
            ct).ConfigureAwait(false);
        if (countsFrom is not { } waitsFrom) return;

        foreach (var kvp in _bridgeManager.Bridges)
        {
            var bridge = kvp.Value;
            if (WaitingFor(bridge, waitsFrom) is not { } idleTime || idleTime < timeout)
                continue;

            _logger.LogWarning("Bridge {BridgeKey} timed out after {IdleSeconds}s of inactivity.",
                bridge.BridgeKey, idleTime.TotalSeconds);

            await _reaper.ReapAsync(bridge.TransferId, TransferEndReasons.BridgeTimeout, ct).ConfigureAwait(false);
        }
    }

    // Null for an Active bridge, which TransferCleanupService judges, on the bytes its streams carry and the
    // transfer's heartbeats; this sweep only ends a bridge stuck waiting for a peer.
    private TimeSpan? WaitingFor(ConnectionBridge bridge, DateTime waitsFrom)
    {
        if (bridge.State == BridgeState.Active) return null;

        var since = bridge.LastActivity > waitsFrom ? bridge.LastActivity : waitsFrom;
        return _time.GetUtcNow().UtcDateTime - since;
    }
}
