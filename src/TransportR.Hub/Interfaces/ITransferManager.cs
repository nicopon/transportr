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
    /// A snapshot of every transfer this instance knows the participants of, by transfer id.
    /// </summary>
    /// <remarks>
    /// Lists the same transfers as <see cref="GetAllTransfers"/>, but by transfer id with their
    /// participants: whoever needs to find every transfer a client takes part in has to start here.
    /// </remarks>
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
    /// <param name="transferId">The transfer identifier.</param>
    /// <returns><c>true</c> if this hub instance held and removed an active transfer entry; otherwise <c>false</c>.</returns>
    Task<bool> RemoveTransferAsync(string transferId);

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

/// <summary>
/// Represents the sender and receiver of a transfer.
/// </summary>
internal record TransferParticipants(Guid SenderId, Guid ReceiverId);

/// <summary>
/// Represents the current state and statistics of a transfer.
/// </summary>
internal class TransferState
{
    private readonly TimeProvider _time;
    private readonly CancellationTokenSource _ended = new();
    private readonly CancellationToken _endedToken;

    public string TransferId { get; }

    /// <summary>
    /// Started for a transfer another instance registered, when one of its streams reached this one.
    /// The sweeps of this instance then release the transfer here rather than end it: they hear only
    /// the part of it routed to this instance.
    /// </summary>
    public bool Adopted { get; init; }

    /// <summary>
    /// The bridge of the transfer's data stream, null until its sender has opened one here.
    /// </summary>
    public ConnectionBridge? DataBridge { get; set; }

    /// <summary>
    /// Whether the sender's data stream came to its clean end: the transfer is over, and neither a loss
    /// nor the hub ended it. The hub lets go of such a transfer at once, so this is read by whoever
    /// already held the object.
    /// </summary>
    public bool Completed => DataBridge?.State == BridgeState.Completed;

    public DateTime LastActivityUtc { get; private set; }
    public DateTime LastProgressUtc { get; private set; }

    // Sender View
    public long ItemsSent { get; private set; }
    public long AcksReceived { get; private set; }

    // Receiver View
    public long ItemsReceived { get; private set; }
    public long AcksSent { get; private set; }

    public TransferState(string transferId, TimeProvider? timeProvider = null)
    {
        _time = timeProvider ?? TimeProvider.System;
        _endedToken = _ended.Token;
        TransferId = transferId;
        LastActivityUtc = Now;
        LastProgressUtc = LastActivityUtc;
    }

    /// <summary>
    /// Fires once the hub drops this transfer (terminated, retired, or reaped), waking any
    /// stream still waiting for its first byte before joining a bridge.
    /// </summary>
    public CancellationToken EndedToken => _endedToken;

    internal void SignalEnded()
    {
        try
        {
            _ended.Cancel();
        }
        catch (ObjectDisposedException)
        {
        }
    }

    private DateTime Now => _time.GetUtcNow().UtcDateTime;

    public void Touch()
    {
        LastActivityUtc = Now;
    }

    public void UpdateSender(long items, long acks)
    {
        var now = Now;
        if (items > ItemsSent || acks > AcksReceived)
        {
            LastProgressUtc = now;
        }
        ItemsSent = items;
        AcksReceived = acks;
        LastActivityUtc = now;
    }

    public void UpdateReceiver(long items, long acks)
    {
        var now = Now;
        if (items > ItemsReceived || acks > AcksSent)
        {
            LastProgressUtc = now;
        }
        ItemsReceived = items;
        AcksSent = acks;
        LastActivityUtc = now;
    }
}

