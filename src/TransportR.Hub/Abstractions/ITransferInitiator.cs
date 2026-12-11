namespace TransportR.Hub;

/// <summary>
/// Opens a transfer between two registered clients on behalf of the application hosting the hub,
/// rather than at the sender's request.
/// </summary>
/// <remarks>
/// The transfer goes through the same authorization and handshake as one a sender initiates. The
/// sender's handle reaches it through <c>IDataSender&lt;T&gt;.OnSendRequested</c>, whereas a sender
/// that asks for a transfer is not called back and starts from the id it is returned; the receiver
/// sees an ordinary <c>IDataReceiver&lt;T&gt;.OnTransferStarted</c>. The sender batches as it was
/// configured: the host does not set how.
/// </remarks>
public interface ITransferInitiator
{
    /// <summary>
    /// Opens a transfer from <paramref name="senderClientId"/> to <paramref name="receiverClientId"/>
    /// and returns once both clients are ready.
    /// </summary>
    /// <param name="senderClientId">The registered client that will send.</param>
    /// <param name="receiverClientId">The registered client that will receive.</param>
    /// <param name="handshakeTimeout">
    /// How long both clients have to answer, from zero to the time the hub keeps a transfer's session
    /// for (five minutes): the range a client's own request is held to.
    /// </param>
    /// <param name="cancellationToken">Abandons the handshake; the receiver is told to cancel.</param>
    /// <returns>
    /// The transfer identifier, which the handles both clients were given carry as
    /// <c>TransferId</c>. A client receives its handle during the handshake, before this returns: a
    /// short transfer may be over by then.
    /// </returns>
    /// <exception cref="ArgumentOutOfRangeException">
    /// <paramref name="handshakeTimeout"/> is outside its range. Nothing has been written by then.
    /// </exception>
    /// <exception cref="HubRequestFailedException">
    /// Either client is unknown, has an expired token, is not authorized to reach the other, is
    /// unreachable or refuses, or the handshake times out. The message is generic, and so is the
    /// category, which tells those apart only as far as <see cref="HubRequestFailureCategory"/> says;
    /// the detail is in the hub log.
    /// </exception>
    Task<string> InitTransferAsync(
        Guid senderClientId,
        Guid receiverClientId,
        TimeSpan handshakeTimeout,
        CancellationToken cancellationToken = default);
}
