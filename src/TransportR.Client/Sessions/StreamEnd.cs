namespace TransportR.Client.Sessions;

/// <summary>What a session does once an attempt at its streams has ended.</summary>
internal enum StreamEndAction
{
    /// <summary>Probe the hub, then open the streams again with a handshake.</summary>
    Reconnect,

    /// <summary>Open the streams again at once.</summary>
    Reopen,

    /// <summary>Open the streams again after a pause.</summary>
    ReopenAfterPause,

    /// <summary>The transfer is over, and succeeded.</summary>
    Complete,

    /// <summary>The transfer failed.</summary>
    Fail,
}

/// <summary>What the end of an attempt means for the session, which is all that is decided here: the session waits, logs and acts.</summary>
internal static class StreamEnd
{
    /// <param name="closing">
    /// The session is a receiver that accepted Complete and waits for the hub to read its acknowledgement.
    /// Never true of a sender.
    /// </param>
    public static StreamEndAction After(StreamOutcome outcome, bool closing) => (outcome, closing) switch
    {
        (StreamOutcome.Fatal, _) => StreamEndAction.Fail,

        // The hub refusing the transfer's streams, which it answers alike for a transfer it ended or lost
        // and for a client it no longer admits.
        (StreamOutcome.Gone, false) => StreamEndAction.Fail,

        // The hub forgets a transfer when the sender's data stream ends cleanly, which comes after the
        // acknowledgement: a stream reopened to find the transfer gone has found it finished.
        (StreamOutcome.Gone or StreamOutcome.Ended, true) => StreamEndAction.Complete,

        // The session cut them itself (TriggerReconnect): nothing says that the hub has read the
        // acknowledgement, which the streams opened next carry again.
        (StreamOutcome.Cancelled, true) => StreamEndAction.Reopen,

        // No probe spaces the attempts of a closing session, and the hub may be down.
        (StreamOutcome.Retryable, true) => StreamEndAction.ReopenAfterPause,

        // Ended and Cancelled find the session already reconnecting or stopped, which it then stays: a read
        // stream that ends before the transfer does is Retryable.
        (StreamOutcome.Retryable or StreamOutcome.Cancelled or StreamOutcome.Ended, false) => StreamEndAction.Reconnect,

        _ => throw new ArgumentOutOfRangeException(nameof(outcome), outcome, null),
    };
}
