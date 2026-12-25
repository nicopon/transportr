namespace TransportR.Hub.Interfaces;

/// <summary>
/// Relays the streams of a transfer from one participant to the other, as opaque bytes. Data and
/// Control each have a bridge of their own.
/// </summary>
internal interface ITransportRServer
{
    /// <summary>
    /// Handles the sending stream (Client → Server).
    /// </summary>
    /// <param name="transferId">Unique identifier for the transfer.</param>
    /// <param name="type">The type of connection (Data or Control).</param>
    /// <param name="input">The incoming stream from the sender.</param>
    /// <param name="cancellationToken">Token to cancel the operation.</param>
    /// <remarks>
    /// This method blocks until the sender stream is complete or cancelled.
    /// It pipes data directly to the corresponding receiver stream.
    /// </remarks>
    Task HandleSendAsync(string transferId, ConnectionType type, Stream input, CancellationToken cancellationToken = default);

    /// <summary>
    /// Handles the receiving stream (Server → Client).
    /// </summary>
    /// <param name="transferId">Unique identifier for the transfer.</param>
    /// <param name="type">The type of connection (Data or Control).</param>
    /// <param name="output">The outgoing stream to the receiver.</param>
    /// <param name="cancellationToken">Token to cancel the operation.</param>
    /// <remarks>
    /// This method blocks until the transfer is complete or cancelled.
    /// It waits for the sender stream to connect and then receives piped data.
    /// </remarks>
    Task HandleReceiveAsync(string transferId, ConnectionType type, Stream output, CancellationToken cancellationToken = default);
}
