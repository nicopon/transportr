using Microsoft.Extensions.Logging;
using TransportR.Client.Batching;
using TransportR.Client.Configuration;
using TransportR.Client.Internal;
using TransportR.Client.Services;
using TransportR.Client.Sessions;

namespace TransportR.Client;

/// <summary>
/// Client for sending and receiving data transfers.
/// Acts as a coordinator between ClientConnection, SessionRegistry, and DataSessions.
/// </summary>
public sealed class TransportRClient<T> : IDataSender<T>, IDataReceiver<T>, IAsyncDisposable
{
    /// <inheritdoc />
    public Guid ClientId => _connection.ClientId;

    /// <summary>The client's control plane. Internal so that the tests can reach the hub through it.</summary>
    internal ControlChannel Channel => _connection.Channel;

    /// <summary>What the client's sessions are given as their context. Internal so that the tests can reach it.</summary>
    internal ClientConnection Connection => _connection;

    // Dependencies
    private readonly ClientConnection _connection;
    private readonly IBatchSerializer<T> _serializer;
    private readonly ILogger _logger;
    private readonly ClientOptions _options;

    // Configuration
    private readonly int _defaultBatchSize;
    private readonly string _dataUrl;

    private readonly TransferSignaling<ClientSession<T>, Send<T>, Receive<T>> _signaling;

    // Internal so that only the builder instantiates it.
    internal TransportRClient(
        ControlChannel channel,
        SessionRegistry<ClientSession<T>> sessionRegistry,
        IBatchSerializer<T> serializer,
        ILogger logger,
        int defaultBatchSize,
        ClientOptions options,
        string dataUrl,
        HttpClient httpClient,
        IDisposable? tokenProviderLifetime = null)
    {
        _connection = new ClientConnection(channel, logger, options, httpClient, dataUrl, sessionRegistry, () => sessionRegistry.Sessions,
            transferId => sessionRegistry.TryRemove(transferId, out _), tokenProviderLifetime);
        _serializer = serializer;
        _logger = logger;
        _defaultBatchSize = defaultBatchSize;
        _options = options;
        _dataUrl = dataUrl;

        // SRP: Extract signaling logic
        _signaling = new TransferSignaling<ClientSession<T>, Send<T>, Receive<T>>(
            channel,
            sessionRegistry,
            NewSession,
            session => new HttpSend<T>(session.Session, session.Send),
            session => new HttpReceive<T>(session.Session, session.Receive),
            logger,
            defaultBatchSize
        );
        _signaling.Initialize();
    }

    /// <inheritdoc />
    public void OnTransferStarted(Func<Receive<T>, Task> handler) =>
        _signaling.SetTransferStartedHandler(handler);

    /// <inheritdoc />
    public void OnTransferStarted(Func<Receive<T>, Task> handler, bool disposeWhenCompleted) =>
        _signaling.SetTransferStartedHandler(handler, disposeWhenCompleted);

    /// <inheritdoc />
    public void OnSendRequested(Func<Send<T>, Task> handler) =>
        _signaling.SetSendRequestedHandler(handler);

    /// <inheritdoc />
    public void OnSendRequested(Func<Send<T>, Task> handler, bool disposeWhenCompleted) =>
        _signaling.SetSendRequestedHandler(handler, disposeWhenCompleted);

    /// <inheritdoc />
    public Task ConnectAsync(IEnumerable<string>? groups = null, CancellationToken cancellationToken = default)
        => _connection.ConnectAsync(groups, cancellationToken);

    /// <inheritdoc />
    public Task RefreshRegistrationAsync(CancellationToken cancellationToken = default)
        => _connection.RefreshRegistrationAsync(cancellationToken);

    /// <inheritdoc />
    public Task<bool> IsRegisteredAsync(CancellationToken cancellationToken = default)
        => _connection.IsRegisteredAsync(cancellationToken);

    /// <inheritdoc />
    public Task DisconnectAsync() => _connection.DisconnectAsync();

    /// <inheritdoc />
    public Task<List<ClientInfo>> GetReceiversAsync(CancellationToken cancellationToken = default)
        => _connection.GetReceiversAsync(cancellationToken);

    /// <inheritdoc />
    public Task<List<ClientInfo>> GetReceiversAsync(string group, CancellationToken cancellationToken = default)
        => _connection.GetReceiversAsync(group, cancellationToken);

    /// <inheritdoc />
    public async Task<Send<T>> InitTransferAsync(Guid targetClientId, int? batchSize = null, CancellationToken cancellationToken = default)
    {
        if (batchSize.HasValue)
        {
            ArgumentOutOfRangeException.ThrowIfLessThanOrEqual(batchSize.Value, 0, nameof(batchSize));
        }

        int size = batchSize ?? _defaultBatchSize;
        _logger.LogInformation("Initiating Transfer to ReceiverId={TargetId} (Size={Size})...", targetClientId, size);

        var (transferId, affinity) = await _connection.OpenTransferAsync(targetClientId, cancellationToken);
        return await _signaling.StartRequestedSendAsync(transferId, size, targetClientId, affinity);
    }

    /// <inheritdoc />
    public IReadOnlyList<TransferInfo> GetTransfers() => _connection.GetTransfers();

    /// <summary>
    /// Disconnects from the hub, for good. A transfer that has not ended is abandoned, and fails at both ends.
    /// </summary>
    public async ValueTask DisposeAsync()
    {
        await _connection.DisposeAsync();
        GC.SuppressFinalize(this);
    }

    // --- Internal Logic ---

    /// <summary>
    /// A session with the sending and receiving ends the client builds for it. A sending session
    /// allocates its own stream manager on open, so the session holds the only reference and pooled
    /// memory leaves with it; a receiving session allocates none.
    /// </summary>
    private ClientSession<T> NewSession(string transferId, int batchSize, string? affinity, TransferParties parties)
    {
        var (send, receive) = SessionPorts.Create(_options, _serializer, batchSize);
        var session = new DataSession(_connection, transferId, batchSize, _dataUrl, affinity, parties, send.Source, receive.OpenSink);
        return new ClientSession<T>(session, send, receive);
    }

    internal IBatchSerializer<T> Serializer => _serializer;

    internal int DefaultBatchSize => _defaultBatchSize;
}
