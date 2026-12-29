using Microsoft.Extensions.Diagnostics.HealthChecks;
using TransportR.Hub.Services;

namespace TransportR.Hub.Health;

internal sealed class DataHubHealthCheck : IHealthCheck
{
    // A load balancer's probe commonly gives up after a second and then drops the instance, whatever the answer
    // it did not wait for: half of that is left to the network and to a busy host.
    private static readonly TimeSpan StoreTimeout = TimeSpan.FromMilliseconds(500);

    private readonly IStateStore _stateStore;
    private readonly HubDrainState _drain;
    private readonly HealthStatus _storeFailureStatus;
    private readonly TimeProvider _time;

    public DataHubHealthCheck(IStateStore stateStore, HubDrainState drain, HealthStatus storeFailureStatus, TimeProvider? timeProvider = null)
    {
        _stateStore = stateStore;
        _drain = drain;
        _storeFailureStatus = storeFailureStatus;
        _time = timeProvider ?? TimeProvider.System;
    }

    public async Task<HealthCheckResult> CheckHealthAsync(HealthCheckContext context, CancellationToken cancellationToken = default)
    {
        var failureStatus = context.Registration?.FailureStatus ?? HealthStatus.Unhealthy;
        if (_drain.IsDraining)
        {
            return new HealthCheckResult(failureStatus, "TransportR hub is draining.");
        }

        try
        {
            await StoreReachability.ProbeAsync(_stateStore, StoreTimeout, _time, cancellationToken).ConfigureAwait(false);
            return HealthCheckResult.Healthy();
        }
        catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
        {
            throw;
        }
        catch (Exception ex)
        {
            return new HealthCheckResult(_storeFailureStatus, "TransportR state store probe failed.", ex);
        }
    }
}
