namespace TransportR.Hub.Interfaces;

/// <summary>
/// Forgets a transfer that ended well. The data server calls it when the sender's data stream ends
/// cleanly, the one signal that a transfer is over.
/// </summary>
/// <remarks>
/// Kept off <see cref="ITransferTerminator"/>, which a host resolves: a host calling it would drop a
/// live transfer without either client hearing of it.
/// </remarks>
internal interface ITransferRetirer
{
    /// <summary>
    /// Removes <paramref name="transferId"/>'s state and bridges, and tells nobody: both participants
    /// have seen the transfer end, and a cancellation would only reach sessions that are done. Never
    /// throws: a failure is logged. A store that fails leaves only the shared session behind, whose removal
    /// is then owed (<see cref="ITransferManager.OwedRemovals"/>).
    /// </summary>
    Task RetireAsync(string transferId);
}
