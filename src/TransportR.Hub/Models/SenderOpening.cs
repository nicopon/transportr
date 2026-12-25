using TransportR.Protocol;

namespace TransportR.Hub.Models;

/// <summary>
/// What came of a transfer its sender asked for. A refusal of the transfer itself is no case of it but a
/// <see cref="HubRequestFailedException"/>, as it is for a transfer the host opens.
/// </summary>
internal abstract record SenderOpening
{
    private SenderOpening() { }

    public sealed record Opened(string TransferId) : SenderOpening;

    /// <summary>A ceiling of <see cref="AccessOptions"/> is reached; nothing was written.</summary>
    public sealed record TooManyTransfers : SenderOpening;

    /// <summary>The hub began to shut down while it was opening the transfer; nothing is left of it.</summary>
    public sealed record HubShuttingDown : SenderOpening;

    /// <summary>Another instance holds the receiver's stream; <paramref name="Redirect"/> is the affinity that reaches it.</summary>
    public sealed record HeldElsewhere(AffinityRedirect Redirect) : SenderOpening;
}
