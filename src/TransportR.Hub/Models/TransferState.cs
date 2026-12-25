namespace TransportR.Hub.Models;

/// <summary>
/// Represents the current state and statistics of a transfer.
/// </summary>
internal class TransferState
{
    private readonly TimeProvider _time;
    private readonly CancellationTokenSource _ended = new();
    private readonly CancellationToken _endedToken;
    private long _sessionExtendedAtTicks;

    public string TransferId { get; }

    public TransferParticipants Participants { get; }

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

    public TransferState(string transferId, TransferParticipants participants, TimeProvider? timeProvider = null)
    {
        _time = timeProvider ?? TimeProvider.System;
        _endedToken = _ended.Token;
        TransferId = transferId;
        Participants = participants;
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

    /// <summary>
    /// Whether the caller is the one to push back the expiry of the transfer's shared session: true at
    /// the first call, then for a single caller each time more than <paramref name="interval"/> has passed.
    /// </summary>
    /// <remarks>
    /// The interval starts here and not once the store has answered, so that a store that fails is not
    /// asked again by every read of the streams.
    /// </remarks>
    public bool TryClaimSessionExtension(DateTime now, TimeSpan interval)
    {
        var last = Interlocked.Read(ref _sessionExtendedAtTicks);
        return now.Ticks - last > interval.Ticks
            && Interlocked.CompareExchange(ref _sessionExtendedAtTicks, now.Ticks, last) == last;
    }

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
