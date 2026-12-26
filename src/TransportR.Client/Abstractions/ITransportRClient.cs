namespace TransportR.Client;

/// <summary>
/// Base interface for TransportR clients that can connect to and disconnect from a hub.
/// </summary>
public interface IDataClient : IAsyncDisposable
{
    /// <summary>
    /// Gets the unique identifier for this client.
    /// </summary>
    Guid ClientId { get; }

    /// <summary>
    /// Connects to the hub with specified groups.
    /// </summary>
    /// <param name="groups">Optional groups. When authenticated and null, derived from JWT scopes.</param>
    /// <param name="cancellationToken">Token to cancel the connection attempt.</param>
    /// <exception cref="HubRequestFailedException">
    /// The hub refused the registration. The client is left as it was before the call, and may connect
    /// again.
    /// </exception>
    /// <exception cref="HttpRequestException">
    /// The hub could not be reached, did not answer in time or cut the connection, after a few attempts. Or what
    /// answered refused the request with a client error that another attempt would get again, a 403 for instance,
    /// or a 401 to the token and to another one when the provider had one: that is raised without further attempts.
    /// </exception>
    Task ConnectAsync(IEnumerable<string>? groups = null, CancellationToken cancellationToken = default);

    /// <summary>
    /// Registers this client with the hub again, now: the groups its identity holds at this instant,
    /// and the token its provider gives now, under the same <see cref="ClientId"/>.
    /// </summary>
    /// <remarks>
    /// <para>
    /// For a host that owns the rights of its clients and changes them while they run. The hub writes a
    /// client's groups when it registers and when it renews its token, so until one of those a client
    /// keeps the groups it had; this is the third occasion, at the host's choosing.
    /// </para>
    /// <para>
    /// Transfers in flight are not interrupted: the client registers on a new stream before the old one
    /// closes, and nothing else restarts. The hub judges them again against the new groups, as it does
    /// at every renewal, and ends those the new groups no longer let reach each other. A client with no
    /// token provider (dev mode, a static token) registers again with the groups it was given, and
    /// presents no token.
    /// </para>
    /// <para>
    /// It returns once the hub has recorded both the registration and the token. Nothing has been
    /// written when the token provider fails (its exception is raised) or when the identity holds no
    /// group (a <see cref="HubRequestFailedException"/>): the registration the hub had
    /// stays. A hub that turns the token away after the registration is raised as an
    /// <see cref="HttpRequestException"/>, and the client keeps presenting the token it holds, as it does
    /// after a restart. Refreshes, the registration the presence heartbeat makes when the hub has
    /// forgotten the client, and the heartbeat itself take turns (a beat that finds one under way is
    /// skipped); the renewal is ordered against the push by the renewer, which makes one attempt at a time.
    /// </para>
    /// <para>
    /// While the connection is being started again, the refresh is that start, made at once: the hub
    /// answers it as it answers a registration, so the identity holding no group is raised as a
    /// <see cref="HubRequestFailedException"/> here too. The client goes on starting the connection
    /// again whatever the outcome. That start first waits for an attempt the client is already making,
    /// and gives a hub that does not answer the stream's silence limit (30 s):
    /// <paramref name="cancellationToken"/> cuts both sooner, as well as the token provider request.
    /// </para>
    /// </remarks>
    /// <exception cref="InvalidOperationException">
    /// The client is not connected: it has not connected, has disconnected, or its connection is being
    /// started again and the hub could not be reached (the cause is the inner exception). Whether to
    /// wait and call again is the caller's.
    /// </exception>
    Task RefreshRegistrationAsync(CancellationToken cancellationToken = default);

    /// <summary>
    /// Asks the hub whether it still holds a registration for this client's connection: the answer
    /// the presence heartbeat acts on, for a host that wants it now.
    /// </summary>
    /// <returns>
    /// <c>false</c> when the hub has forgotten the connection (a hub that restarted, a registration
    /// evicted, another stream of the same identity that took it over). The next presence heartbeat
    /// registers the client again; <see cref="RefreshRegistrationAsync"/> does it at once.
    /// </returns>
    /// <remarks>
    /// Waits for a registration under way, so that a client being registered again is not reported
    /// as unknown in the middle of it. The wait lasts as long as that registration does, a refresh
    /// waiting on its token provider included: <paramref name="cancellationToken"/> bounds it.
    /// </remarks>
    /// <exception cref="InvalidOperationException">
    /// The client is not connected: it has not connected, its <see cref="ConnectAsync"/> failed, it has
    /// disconnected, or its connection is being started again. In that last case only, the client
    /// registers by itself once the connection is back, which a hub that refuses it never lets happen:
    /// <see cref="RefreshRegistrationAsync"/> asks the hub, and tells that refusal from a hub out of reach.
    /// </exception>
    /// <exception cref="HttpRequestException">
    /// The hub could not be asked, or a 404 came back without <see cref="WireRoutes.RefusedHeader"/>:
    /// no TransportR route served the request.
    /// </exception>
    Task<bool> IsRegisteredAsync(CancellationToken cancellationToken = default);

    /// <summary>
    /// Disconnects from the hub and cleans up all active sessions. The client cannot connect again
    /// afterwards: a host that needs the hub again builds another one.
    /// </summary>
    Task DisconnectAsync();

    /// <summary>
    /// Gets information about all active transfers.
    /// </summary>
    /// <returns>A list of transfer information for all active sessions.</returns>
    IReadOnlyList<TransferInfo> GetTransfers();
}

/// <summary>
/// Interface for a client that can receive data transfers.
/// </summary>
/// <typeparam name="T">The type of items to receive.</typeparam>
public interface IDataReceiver<T> : IDataClient
{
    /// <summary>
    /// Registers the handler called when a new transfer is initiated targeting this receiver.
    /// </summary>
    /// <param name="handler">The handler receiving each transfer handle.</param>
    /// <remarks>
    /// <para>
    /// Attach it before <see cref="IDataClient.ConnectAsync"/>: a connected client with no handler
    /// refuses every transfer, and the call that opened it fails.
    /// </para>
    /// <para>
    /// Only one handler may be registered per client. Calling this method more than once throws
    /// <see cref="InvalidOperationException"/>.
    /// </para>
    /// <para>
    /// The handler consumes items from the transfer's <see cref="Receive{T}.ReceiveAsync"/> method
    /// and owns the handle it is given: nothing else disposes it, and a handle left alive keeps its
    /// session registered with the client and reporting to the hub for as long as the client lives.
    /// </para>
    /// <para>
    /// The client answers the hub once the handler has returned its task, not once that task has
    /// ended: the handler may consume in its body, or hand the handle off and return. An exception
    /// thrown before it returns, or a task already faulted or cancelled when it does, refuses the
    /// transfer, and the call that opened it fails. A task that faults or is cancelled later fails the
    /// transfer instead: the client logs it and releases the handle in the handler's place, which
    /// abandons a transfer that has not ended, and the sender fails with
    /// <see cref="TransferFailedException"/>. A transfer that has ended keeps its outcome.
    /// </para>
    /// <para>
    /// The handler runs once per transfer, and those of two transfers may run at the same time. The hub
    /// may have ended a transfer before its handler runs: its handle then fails as that of any ended one.
    /// </para>
    /// </remarks>
    /// <exception cref="ArgumentNullException"><paramref name="handler"/> is <c>null</c>.</exception>
    /// <exception cref="InvalidOperationException">A handler is already registered.</exception>
    void OnTransferStarted(Func<Receive<T>, Task> handler);

    /// <summary>
    /// Registers the handler called when a new transfer is initiated targeting this receiver,
    /// optionally releasing the handle automatically once the handler's returned task completes.
    /// </summary>
    /// <param name="handler">The handler receiving each transfer handle.</param>
    /// <param name="disposeWhenCompleted">
    /// When <c>true</c>, the client disposes the handle once the task returned by <paramref name="handler"/>
    /// completes (do not use with handlers that hand the handle off to background work and return early).
    /// When <c>false</c>, behaves as <see cref="OnTransferStarted(Func{Receive{T}, Task})"/> and logs a
    /// warning if the handler finishes after the session has already completed or failed without
    /// disposing its handle.
    /// </param>
    /// <exception cref="ArgumentNullException"><paramref name="handler"/> is <c>null</c>.</exception>
    /// <exception cref="InvalidOperationException">A handler is already registered.</exception>
    void OnTransferStarted(Func<Receive<T>, Task> handler, bool disposeWhenCompleted);
}

/// <summary>
/// Interface for a client that can send data transfers.
/// </summary>
/// <typeparam name="T">The type of items to send.</typeparam>
public interface IDataSender<T> : IDataClient
{
    /// <summary>
    /// Initiates a new transfer to the specified target client.
    /// </summary>
    /// <param name="targetClientId">The ID of the receiver client.</param>
    /// <param name="batchSize">Optional batch size override. Uses default if not specified.</param>
    /// <param name="cancellationToken">Token to cancel the transfer initiation.</param>
    /// <returns>A Send handle to transmit items through.</returns>
    /// <exception cref="InvalidOperationException">The client is not connected or has disconnected.</exception>
    /// <exception cref="ObjectDisposedException">The client has been disposed.</exception>
    /// <exception cref="HubRequestFailedException">
    /// The hub refused the transfer, or the handshake failed: the receiver is unknown, unreachable or
    /// refused it, or it timed out.
    /// </exception>
    /// <exception cref="HttpRequestException">The hub could not be reached, or its answer could not be read.</exception>
    Task<Send<T>> InitTransferAsync(Guid targetClientId, int? batchSize = null, CancellationToken cancellationToken = default);

    /// <summary>
    /// Registers the handler called when the application hosting the hub opens a transfer from this
    /// client, rather than this client calling <see cref="InitTransferAsync"/>.
    /// </summary>
    /// <param name="handler">The handler sending through each transfer handle.</param>
    /// <remarks>
    /// Only one handler may be registered per client. Calling this method more than once throws
    /// <see cref="InvalidOperationException"/>.
    /// The handler owns the handle it is given, as with <see cref="IDataReceiver{T}.OnTransferStarted(Func{Receive{T}, Task})"/>:
    /// it sends through it, completes it and disposes it. The client answers the hub once the handler has returned
    /// its task, not once that task has ended, so the handshake's timeout bounds only what the
    /// handler does before it returns: it may send in its body, or hand the handle off and return.
    /// An exception thrown before it returns, or a task already faulted or cancelled when it does,
    /// refuses the transfer: the client releases the handle, and the host's request fails. A task
    /// that faults or is cancelled later fails the transfer instead: the client logs it and releases
    /// the handle in the handler's place, which abandons a transfer that has not ended, and the
    /// receiver fails with <see cref="TransferFailedException"/>. A transfer that has ended keeps its
    /// outcome. With no handler attached the client refuses such transfers, and the host's request
    /// fails. As there too, the handlers of two transfers may run at the same time, and the hub may have
    /// ended a transfer before its handler runs.
    /// </remarks>
    /// <exception cref="ArgumentNullException"><paramref name="handler"/> is <c>null</c>.</exception>
    /// <exception cref="InvalidOperationException">A handler is already registered.</exception>
    void OnSendRequested(Func<Send<T>, Task> handler);

    /// <summary>
    /// Registers the handler called when the application hosting the hub opens a transfer from this
    /// client, optionally releasing the handle automatically once the handler's returned task completes.
    /// </summary>
    /// <param name="handler">The handler sending through each transfer handle.</param>
    /// <param name="disposeWhenCompleted">
    /// When <c>true</c>, the client disposes the handle once the task returned by <paramref name="handler"/>
    /// completes (do not use with handlers that hand the handle off to background work and return early).
    /// When <c>false</c>, behaves as <see cref="OnSendRequested(Func{Send{T}, Task})"/> and logs a
    /// warning if the handler finishes after the session has already completed or failed without
    /// disposing its handle.
    /// </param>
    /// <exception cref="ArgumentNullException"><paramref name="handler"/> is <c>null</c>.</exception>
    /// <exception cref="InvalidOperationException">A handler is already registered.</exception>
    void OnSendRequested(Func<Send<T>, Task> handler, bool disposeWhenCompleted);

    /// <summary>
    /// Gets a list of receivers that this client is authorized to send data to.
    /// </summary>
    /// <param name="cancellationToken">Token to cancel the request.</param>
    /// <returns>List of authorized receiver clients.</returns>
    /// <exception cref="InvalidOperationException">The client is not connected or has disconnected.</exception>
    /// <exception cref="ObjectDisposedException">The client has been disposed.</exception>
    /// <exception cref="HubRequestFailedException">The hub refused the request.</exception>
    /// <exception cref="HttpRequestException">The hub could not be reached, or its answer could not be read.</exception>
    Task<List<ClientInfo>> GetReceiversAsync(CancellationToken cancellationToken = default);

    /// <summary>
    /// Gets the receivers of <see cref="GetReceiversAsync(CancellationToken)"/> that belong to
    /// <paramref name="group"/>: the hub's answer, kept to those whose <see cref="ClientInfo.Groups"/>
    /// contain it.
    /// </summary>
    /// <remarks>
    /// A receiver whose stream is down is kept, since a registration outlives its stream: the caller
    /// still picks one whose <see cref="ClientInfo.IsConnected"/> is <c>true</c>.
    /// </remarks>
    /// <param name="group">The group to keep, compared as given: case matters.</param>
    /// <param name="cancellationToken">Token to cancel the request.</param>
    /// <returns>The authorized receivers in the group.</returns>
    /// <exception cref="ArgumentException">
    /// <paramref name="group"/> is null, empty or whitespace. Raised by the call, before any request.
    /// </exception>
    /// <exception cref="InvalidOperationException">The client is not connected or has disconnected.</exception>
    /// <exception cref="ObjectDisposedException">The client has been disposed.</exception>
    /// <exception cref="HubRequestFailedException">The hub refused the request.</exception>
    /// <exception cref="HttpRequestException">The hub could not be reached, or its answer could not be read.</exception>
    Task<List<ClientInfo>> GetReceiversAsync(string group, CancellationToken cancellationToken = default);
}

/// <summary>
/// Interface for a client that can receive byte-stream transfers.
/// </summary>
public interface IByteReceiver : IDataClient
{
    /// <summary>
    /// Registers the handler called when a new transfer is initiated targeting this receiver.
    /// </summary>
    /// <param name="handler">The handler reading from each transfer handle.</param>
    /// <remarks>
    /// Only one handler may be registered per client. Calling this method more than once throws
    /// <see cref="InvalidOperationException"/>. The handler owns the handle and must dispose it;
    /// when to attach it, and what a failure of it does, before it returns or after, are as for
    /// <see cref="IDataReceiver{T}.OnTransferStarted(Func{Receive{T}, Task})"/>.
    /// </remarks>
    /// <exception cref="ArgumentNullException"><paramref name="handler"/> is <c>null</c>.</exception>
    /// <exception cref="InvalidOperationException">A handler is already registered.</exception>
    void OnTransferStarted(Func<ByteReceive, Task> handler);

    /// <summary>
    /// Registers the handler called when a new transfer is initiated targeting this receiver,
    /// optionally releasing the handle automatically once the handler's returned task completes.
    /// </summary>
    /// <param name="handler">The handler reading from each transfer handle.</param>
    /// <param name="disposeWhenCompleted">
    /// When <c>true</c>, the client disposes the handle once the task returned by <paramref name="handler"/>
    /// completes (do not use with handlers that hand the handle off to background work and return early).
    /// When <c>false</c>, behaves as <see cref="OnTransferStarted(Func{ByteReceive, Task})"/> and logs a
    /// warning if the handler finishes after the session has already completed or failed without
    /// disposing its handle.
    /// </param>
    /// <exception cref="ArgumentNullException"><paramref name="handler"/> is <c>null</c>.</exception>
    /// <exception cref="InvalidOperationException">A handler is already registered.</exception>
    void OnTransferStarted(Func<ByteReceive, Task> handler, bool disposeWhenCompleted);
}

/// <summary>
/// Interface for a client that can send byte-stream transfers.
/// </summary>
public interface IByteSender : IDataClient
{
    /// <summary>
    /// Initiates a new transfer to the specified target client.
    /// </summary>
    /// <param name="targetClientId">The ID of the receiver client.</param>
    /// <param name="cancellationToken">Token to cancel the transfer initiation.</param>
    /// <returns>A handle to write the bytes through.</returns>
    /// <exception cref="InvalidOperationException">The client is not connected or has disconnected.</exception>
    /// <exception cref="ObjectDisposedException">The client has been disposed.</exception>
    /// <exception cref="HubRequestFailedException">
    /// The hub refused the transfer, or the handshake failed: the receiver is unknown, unreachable or
    /// refused it, or it timed out.
    /// </exception>
    /// <exception cref="HttpRequestException">The hub could not be reached, or its answer could not be read.</exception>
    Task<ByteSend> InitTransferAsync(Guid targetClientId, CancellationToken cancellationToken = default);

    /// <summary>
    /// Registers the handler called when the application hosting the hub opens a transfer from this
    /// client, rather than this client calling <see cref="InitTransferAsync"/>.
    /// </summary>
    /// <param name="handler">The handler sending through each transfer handle.</param>
    /// <remarks>
    /// Only one handler may be registered per client. Calling this method more than once throws
    /// <see cref="InvalidOperationException"/>. The handler owns the handle, as with
    /// <see cref="IByteReceiver.OnTransferStarted(Func{ByteReceive, Task})"/>: it sends through it, completes it and disposes it;
    /// what a failure of the handler does, before it returns or after, is as for
    /// <see cref="IDataSender{T}.OnSendRequested(Func{Send{T}, Task})"/>. With no handler attached the client refuses such
    /// transfers, and the host's request fails.
    /// </remarks>
    /// <exception cref="ArgumentNullException"><paramref name="handler"/> is <c>null</c>.</exception>
    /// <exception cref="InvalidOperationException">A handler is already registered.</exception>
    void OnSendRequested(Func<ByteSend, Task> handler);

    /// <summary>
    /// Registers the handler called when the application hosting the hub opens a transfer from this
    /// client, optionally releasing the handle automatically once the handler's returned task completes.
    /// </summary>
    /// <param name="handler">The handler sending through each transfer handle.</param>
    /// <param name="disposeWhenCompleted">
    /// When <c>true</c>, the client disposes the handle once the task returned by <paramref name="handler"/>
    /// completes (do not use with handlers that hand the handle off to background work and return early).
    /// When <c>false</c>, behaves as <see cref="OnSendRequested(Func{ByteSend, Task})"/> and logs a
    /// warning if the handler finishes after the session has already completed or failed without
    /// disposing its handle.
    /// </param>
    /// <exception cref="ArgumentNullException"><paramref name="handler"/> is <c>null</c>.</exception>
    /// <exception cref="InvalidOperationException">A handler is already registered.</exception>
    void OnSendRequested(Func<ByteSend, Task> handler, bool disposeWhenCompleted);

    /// <summary>
    /// Gets a list of receivers that this client is authorized to send data to.
    /// </summary>
    /// <param name="cancellationToken">Token to cancel the request.</param>
    /// <returns>List of authorized receiver clients.</returns>
    /// <exception cref="InvalidOperationException">The client is not connected or has disconnected.</exception>
    /// <exception cref="ObjectDisposedException">The client has been disposed.</exception>
    /// <exception cref="HubRequestFailedException">The hub refused the request.</exception>
    /// <exception cref="HttpRequestException">The hub could not be reached, or its answer could not be read.</exception>
    Task<List<ClientInfo>> GetReceiversAsync(CancellationToken cancellationToken = default);

    /// <inheritdoc cref="IDataSender{T}.GetReceiversAsync(string, CancellationToken)"/>
    Task<List<ClientInfo>> GetReceiversAsync(string group, CancellationToken cancellationToken = default);
}

