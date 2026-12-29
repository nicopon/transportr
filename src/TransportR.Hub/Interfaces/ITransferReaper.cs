namespace TransportR.Hub.Interfaces;

/// <summary>
/// What a sweep does with a transfer it judged dead: silent, stalled, or with a bridge left waiting
/// for its peer.
/// </summary>
/// <remarks>
/// Kept apart from <see cref="ITransferTerminator"/>, whose ending is unconditional: a sweep's
/// judgment holds only on the instance that registered the transfer.
/// </remarks>
internal interface ITransferReaper
{
    /// <summary>
    /// Ends <paramref name="transferId"/> for everyone, as <see cref="ITransferTerminator"/> does, if
    /// this instance registered it. Otherwise releases it here: drops this instance's state, cancels
    /// its bridges, keeps the shared session and tells no client. Never throws.
    /// </summary>
    /// <remarks>
    /// An instance that adopted the transfer, or holds only a bridge of it, hears the part of it routed
    /// there; its silence says nothing of the instance that carries the rest, and ending the transfer on
    /// it would destroy a healthy one. A transfer nobody carries any more is left to its session's expiry.
    /// </remarks>
    Task ReapAsync(string transferId, string reason, CancellationToken cancellationToken);

    /// <summary>
    /// Releases <paramref name="transferId"/> on this instance, whichever registered it: drops its state here,
    /// cancels its bridges, which ends the read streams its clients hold here, keeps the shared session and
    /// tells no client. The transfer goes on where its clients open their streams next. Never throws.
    /// </summary>
    void Release(string transferId);
}
