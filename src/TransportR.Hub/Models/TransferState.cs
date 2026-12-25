namespace TransportR.Hub.Models;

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
