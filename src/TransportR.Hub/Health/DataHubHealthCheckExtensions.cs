using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Diagnostics.HealthChecks;
using TransportR.Hub.Health;
using TransportR.Hub.Services;

namespace TransportR.Hub;

/// <summary>
/// Health check registration extensions for the TransportR hub.
/// </summary>
public static class DataHubHealthCheckExtensions
{
    /// <summary>
    /// Adds a readiness health check for the TransportR hub: <paramref name="failureStatus"/>
    /// (<see cref="HealthStatus.Unhealthy"/> unless given) while the hub is draining, and
    /// <paramref name="storeFailureStatus"/> when a probe of <see cref="IStateStore"/> fails or is not answered
    /// within half a second.
    /// </summary>
    /// <param name="storeFailureStatus">
    /// <see cref="HealthStatus.Degraded"/> by default, which a readiness endpoint answers with a 200: the
    /// store is shared, so a check that failed with it would take every instance out of the load balancer
    /// at once, while the transfers they bridge do not need the store to go on.
    /// </param>
    public static IHealthChecksBuilder AddDataHub(
        this IHealthChecksBuilder builder,
        string name = "transportr_hub",
        HealthStatus? failureStatus = null,
        IEnumerable<string>? tags = null,
        TimeSpan? timeout = null,
        HealthStatus storeFailureStatus = HealthStatus.Degraded)
    {
        ArgumentNullException.ThrowIfNull(builder);
        return builder.Add(new HealthCheckRegistration(
            name,
            services => new DataHubHealthCheck(
                services.GetRequiredService<IStateStore>(),
                services.GetRequiredService<HubDrainState>(),
                storeFailureStatus,
                services.GetRequiredService<TimeProvider>()),
            failureStatus,
            tags,
            timeout));
    }
}
