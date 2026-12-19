using TransportR.Client.Internal;

namespace TransportR.Client.Sessions;

/// <summary>
/// How long a session waits before it reopens its streams. The probe does not pace that: a path can carry
/// it and refuse the streams, at once and for ever.
/// </summary>
/// <remarks>
/// The first reopening is immediate, since most losses are a cut that is already over. The next ones are
/// spaced until something proves the path good: a batch that advanced, or streams that held. A chunk read
/// proves nothing, since a path that refuses large bodies carries every Ping and Pong; and batches alone
/// would not do, since none advances on the sound stream of a parked receiver.
/// Used by the session loop alone.
/// </remarks>
internal sealed class ReopenPace
{
    private static readonly TimeSpan FirstPause = TimeSpan.FromMilliseconds(500);

    // Below ClientOptions.PongTimeout: a sender whose receiver waits longer than that gives up on its Pong
    // and resends everything unacknowledged.
    private static readonly TimeSpan MaxPause = TimeSpan.FromSeconds(8);

    private static readonly TimeSpan ProvenAfter = TimeSpan.FromSeconds(30);

    private int _unprovenLosses;
    private long _batchesAdvanced;

    /// <summary>Records a loss of the streams, and returns the ceiling of the pause before they reopen.</summary>
    /// <param name="batchesAdvanced">
    /// The session's running count, <see cref="BatchProcessor.BatchesAdvanced"/>. It is compared with that of
    /// the loss before, so a batch that advances while a lost attempt unwinds is not missed.
    /// </param>
    /// <param name="held">How long the streams lasted, from the start of their opening.</param>
    public TimeSpan CeilingAfterLoss(long batchesAdvanced, TimeSpan held)
    {
        if (batchesAdvanced > _batchesAdvanced || held >= ProvenAfter)
        {
            _unprovenLosses = 0;
        }

        _batchesAdvanced = batchesAdvanced;

        return _unprovenLosses++ == 0
            ? TimeSpan.Zero
            : Backoff.Ceiling(FirstPause, MaxPause, _unprovenLosses - 1);
    }
}
