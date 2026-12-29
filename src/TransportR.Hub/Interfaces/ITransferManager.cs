using TransportR.Hub.Models;

namespace TransportR.Hub.Interfaces;

/// <summary>
/// Interface for managing active transfers and their statistics.
/// </summary>
internal interface ITransferManager
{
    /// <summary>
    /// Registers sender and receiver for a transfer, and starts its state: from here on the
    /// inactivity sweep knows the transfer, whether or not a heartbeat ever reports on it.
    /// </summary>
    /// <param name="openedBySender">Written to the session as <see cref="TransferSession.OpenedBySender"/>.</param>
    Task RegisterParticipantsAsync(string transferId, Guid senderId, Guid receiverId, bool openedBySender = false);

    /// <summary>
    /// Gets the participants of a transfer this instance holds, or of one the shared store knows.
    /// A read and nothing more: see <see cref="TrackAsync"/>.
    /// </summary>
    Task<TransferParticipants?> GetParticipantsAsync(string transferId);

    /// <summary>
    /// Holds a transfer this instance accepts a stream of, and returns its state: the one started at
    /// registration, or one started now, <see cref="TransferState.Adopted"/>, for a transfer another
    /// instance registered. Null when the hub does not know the transfer.
    /// </summary>
    /// <remarks>
    /// Holding a transfer arms the sweeps on it, so only an instance that carries the transfer's
    /// streams may: one that merely looked the transfer up hears none of its heartbeats.
    /// </remarks>
    Task<TransferState?> TrackAsync(string transferId);

    /// <summary>
    /// Drops this instance's state of a transfer and leaves its shared session alone: the transfer goes
    /// on wherever it is carried, and a stream of it reopening here adopts it again.
    /// </summary>
    /// <returns><c>true</c> if this instance held the transfer.</returns>
    bool Forget(string transferId);

    /// <summary>
    /// Updates sender-side statistics for a transfer this instance holds. A report for any other
    /// transfer is ignored: one that outlives its transfer must not start a state the sweep would end.
    /// </summary>
    Task UpdateSenderStatsAsync(string transferId, long itemsSent, long acksReceived);

    /// <summary>
    /// Updates receiver-side statistics for a transfer this instance holds. See
    /// <see cref="UpdateSenderStatsAsync"/>.
    /// </summary>
    Task UpdateReceiverStatsAsync(string transferId, long itemsReceived, long acksSent);

    /// <summary>
    /// The participants of every transfer of <see cref="GetAllTransfers"/>, by transfer id: a copy, which
    /// the caller may go through while it ends some of them.
    /// </summary>
    IReadOnlyDictionary<string, TransferParticipants> GetAllParticipants();

    /// <summary>
    /// Gets the state of a transfer.
    /// </summary>
    TransferState? GetTransfer(string transferId);

    /// <summary>
    /// Drops the transfer state and its participants. This is the only way a transfer leaves the
    /// hub, whether it succeeded, timed out or never got past its handshake: the hub keeps no
    /// transfer history to move a finished one into, so there is no outcome for the caller to name here.
    /// </summary>
    /// <remarks>
    /// Throws when the store does not delete the shared session. The transfer is gone from this instance all the
    /// same, which refuses its streams and owes the removal (<see cref="OwedRemovals"/>): calling this again is
    /// how it is made good.
    /// </remarks>
    /// <param name="transferId">The transfer identifier.</param>
    /// <returns><c>true</c> if this hub instance held and removed an active transfer entry; otherwise <c>false</c>.</returns>
    Task<bool> RemoveTransferAsync(string transferId);

    /// <summary>
    /// The transfers whose removal the store failed and that are still to be removed from it. One whose session
    /// has expired since is dropped here: there is nothing left to remove.
    /// </summary>
    IReadOnlyCollection<string> OwedRemovals();

    /// <summary>
    /// Number of active transfers held on this hub instance.
    /// </summary>
    int ActiveCount => GetAllTransfers().Count();

    /// <summary>
    /// Gets all active transfers.
    /// </summary>
    IEnumerable<TransferState> GetAllTransfers();

    /// <summary>
    /// Updates the last activity time for a transfer to prevent cleanup.
    /// </summary>
    Task KeepAliveAsync(string transferId);
}
