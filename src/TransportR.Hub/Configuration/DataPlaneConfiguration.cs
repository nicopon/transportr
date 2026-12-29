namespace TransportR.Hub;

/// <summary>
/// Configuration for data plane timeouts and behavior.
/// </summary>
public sealed class DataPlaneConfiguration
{
    /// <summary>
    /// Timeout in seconds for inactive bridges waiting for reconnection.
    /// After this timeout the bridge is cancelled and its transfer ends: the hub drops the
    /// transfer's state and bridges and tells each participant still registered to cancel.
    /// Default: 300 seconds. Zero or less is refused at startup.
    /// </summary>
    /// <remarks>
    /// This governs <c>BridgeCleanupService</c> only, and only for bridges that are NOT
    /// <see cref="Models.BridgeState.Active"/> — an active bridge is left alone whatever its idle
    /// time. A transfer that stops making progress is a separate concern, handled by
    /// <c>TransferCleanupService</c> against its own thresholds.
    /// </remarks>
    public int BridgeTimeoutSeconds { get; set; } = 300;

    /// <summary>
    /// Timeout in seconds before a transfer showing no activity at all is terminated.
    /// Default: 60 seconds. Zero or less is refused at startup.
    /// </summary>
    /// <remarks>
    /// Activity means anything that reaches the hub for this transfer: heartbeats, Ping
    /// keep-alives during reconnection, and the bytes that pass on either of its streams, counted
    /// at the hub as they are relayed and never read. A peer that is connected but making no
    /// progress keeps refreshing this, on purpose — it is what stops a network glitch from killing
    /// a healthy transfer. Use <see cref="StalledProgressTimeoutSeconds"/> to bound that case as
    /// well.
    /// <para>
    /// The hub admits heartbeats from the state store. While the store does not answer, neither this timeout nor
    /// the two others of this class end a transfer; each starts over once it answers again.
    /// </para>
    /// </remarks>
    public int TransferInactivityTimeoutSeconds { get; set; } = 60;

    /// <summary>
    /// Optional timeout in seconds before a transfer that is alive but not advancing is
    /// terminated. <c>null</c> (the default) disables the check.
    /// </summary>
    /// <remarks>
    /// <para>
    /// Progress means <c>ItemsSent</c>, <c>AcksReceived</c>, <c>ItemsReceived</c> or
    /// <c>AcksSent</c> moving forward. Without this, a deadlocked-but-connected peer is never
    /// terminated: its heartbeat keeps the inactivity check happy indefinitely.
    /// </para>
    /// <para>
    /// <b>Opt-in, and deliberately so.</b> No progress is also what a reconnection looks like from
    /// the hub, so a value at or below <see cref="BridgeTimeoutSeconds"/> would kill transfers that
    /// would have recovered, and is refused at startup. Set it comfortably above the longest outage
    /// the deployment intends to survive; if you cannot name that number, leave it off.
    /// </para>
    /// </remarks>
    public int? StalledProgressTimeoutSeconds { get; set; }

    /// <summary>
    /// How long, in seconds, a hub that shuts down waits for its active transfers to finish. Default: 0 (do
    /// not wait). Negative values are refused at startup.
    /// </summary>
    /// <remarks>
    /// <para>
    /// The wait comes before the host stops any of its services, whether or not it stops them concurrently: the
    /// server still takes what the transfers in flight ask of it, each segment of a write stream and each
    /// stream reopened after a cut. It ends early once no transfer is left. One that a client has gone on with
    /// on another instance is not waited for.
    /// </para>
    /// <para>
    /// <c>HostOptions.ShutdownTimeout</c> (30 s by default) bounds the whole shutdown, this wait included, and
    /// must be raised when this value exceeds it. The hub warns at startup when it does.
    /// </para>
    /// <para>
    /// Whatever this value, shutdown marks the hub draining: it answers <c>503</c> to new transfer requests and
    /// registrations, and its health check reports the configured failure status.
    /// </para>
    /// </remarks>
    public int DrainTimeoutSeconds { get; set; } = 0;
}
