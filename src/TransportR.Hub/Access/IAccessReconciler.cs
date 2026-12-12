namespace TransportR.Hub.Access;

/// <summary>
/// Makes what is running agree with the policy now in force. The same pass runs on a schedule
/// (<c>AccessSweepService</c>) and after a renewal, so that a right withdrawn by
/// the host through <see cref="IStateStore.RenewClientAsync"/> applies by the next sweep.
/// </summary>
/// <remarks>
/// For a client whose token has run out or that holds no group, it ends the transfers the client
/// takes part in and then closes the connection, if this instance holds it, so that the client is
/// told before it is cut. For a transfer whose participants the policy no longer lets reach each
/// other, it ends the transfer. It never refuses anything new: that is the policy's, at the
/// handshake. A failure of the host's flow control service is logged and ends nothing: an error is
/// not a verdict.
/// </remarks>
internal interface IAccessReconciler
{
    /// <summary>Judges one client, and the transfers it takes part in.</summary>
    Task ReconcileAsync(Guid clientId, CancellationToken cancellationToken = default);

    /// <summary>
    /// Judges the clients connected to this instance and the participants of the transfers it runs: the
    /// only ones whose connection or transfers it can close or end.
    /// </summary>
    Task ReconcileLocalAsync(CancellationToken cancellationToken = default);
}
