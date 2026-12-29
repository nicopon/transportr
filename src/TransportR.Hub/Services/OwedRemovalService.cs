using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using TransportR.Hub.Interfaces;

namespace TransportR.Hub.Services;

/// <summary>
/// Removes again, as soon as the store answers, the transfers that ended while it did not
/// (<see cref="ITransferManager.OwedRemovals"/>). Until then their sessions are in the store, where another
/// instance would find them.
/// </summary>
internal sealed class OwedRemovalService : BackgroundService
{
    // The pause between two attempts, no more: a store out of reach takes seconds to fail each.
    private static readonly TimeSpan RetryInterval = TimeSpan.FromSeconds(1);

    private readonly ITransferManager _transferManager;
    private readonly TimeProvider _time;
    private readonly ILogger<OwedRemovalService> _logger;

    public OwedRemovalService(ITransferManager transferManager, TimeProvider timeProvider, ILogger<OwedRemovalService> logger)
    {
        _transferManager = transferManager;
        _time = timeProvider;
        _logger = logger;
    }

    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        using var timer = new PeriodicTimer(RetryInterval, _time);

        while (await timer.WaitForNextTickAsync(stoppingToken))
        {
            // All at once: one after the other, each would take the seconds the store takes to fail.
            await Task.WhenAll(_transferManager.OwedRemovals().Select(RemoveAsync)).WaitAsync(stoppingToken);
        }
    }

    private async Task RemoveAsync(string transferId)
    {
        try
        {
            await _transferManager.RemoveTransferAsync(transferId);
            _logger.LogInformation("The session of transfer {TransferId}, which ended while the state store failed, is deleted", transferId);
        }
        catch (Exception ex)
        {
            _logger.LogDebug("The session of transfer {TransferId}, which has ended, is still in the state store: {Message}", transferId, ex.Message);
        }
    }
}
