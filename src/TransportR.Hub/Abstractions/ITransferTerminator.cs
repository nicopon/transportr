namespace TransportR.Hub;

/// <summary>
/// Ends a transfer unilaterally: state removed, bridges removed, both participants told to cancel.
/// </summary>
/// <remarks>
/// The callers are the sweeps, on a transfer their instance registered (a transfer gone silent or
/// stalled, a bridge left waiting for a peer), the access reconciler (a participant lost its right to
/// act), the stream route's abort request (a participant whose in-stream Abort cannot reach the wire)
/// and a host terminating a run it owns. One implementation, so the sequence cannot drift between them
/// the way a hand-rolled copy in each caller would let it.
/// <para>
/// Call it on the instance that carries the transfer, the one that holds its streams. A call on another
/// instance of a replicated hub removes the transfer's shared session and tells only the event streams
/// of that instance, so it does not end the transfer on the instance that carries it: that one keeps its
/// bridges and its local state until the transfer ends on its own or one of its sweeps ends it. The
/// method does not throw or return anything that tells the two cases apart.
/// </para>
/// <para>
/// While the state store fails, the transfer ends on this instance and its session stays in the store. The
/// instance refuses the streams its clients reopen, which they read as the end, and deletes the session as soon
/// as the store answers, unless it has stopped by then. A client that reaches another instance of a replicated
/// hub first finds the session there: the transfer goes on if both do, and one that is alone waits for its peer
/// until <see cref="DataPlaneConfiguration.BridgeTimeoutSeconds"/> has passed.
/// </para>
/// </remarks>
public interface ITransferTerminator
{
    /// <summary>
    /// Removes <paramref name="transferId"/>'s state and bridges, and tells both participants to
    /// cancel. Never throws: a failure at any step is logged and swallowed, since the caller has no
    /// action to take beyond what it already did. The streams this instance holds are cut even when the
    /// state store fails to delete the transfer.
    /// </summary>
    Task TerminateAsync(string transferId, CancellationToken cancellationToken = default);

    internal Task TerminateAsync(string transferId, string reason, CancellationToken cancellationToken = default) =>
        TerminateAsync(transferId, cancellationToken);
}
