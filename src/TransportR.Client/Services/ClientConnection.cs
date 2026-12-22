using System.Diagnostics;
using System.Net;
using System.Net.Http.Json;
using Microsoft.Extensions.Logging;
using TransportR.Client.Configuration;
using TransportR.Client.Internal;
using TransportR.Client.Models;
using TransportR.Client.Sessions;
using TransportR.Protocol;

namespace TransportR.Client.Services;

/// <summary>
/// What a client is to the hub, whatever its transfers carry: its registration and the turn that
/// orders it, the presence heartbeat, the token renewal, the write-transport probe, the requests it
/// makes of the control plane, and the order in which all of it is let go. It is also the
/// <see cref="ISessionContext"/> its sessions run in.
/// </summary>
/// <remarks>
/// Owns the <see cref="ControlChannel"/> and the <see cref="HttpClient"/> it is given, and disposes
/// both. The sessions stay the client's to make and to hold, and their release is handed over here:
/// it has to come before the <see cref="HttpClient"/> goes, which a session being released still
/// needs to tell its peer.
/// </remarks>
internal sealed class ClientConnection : ISessionContext, IAsyncDisposable
{
    // What OpenTransferAsync allows the hub beyond the handshake timeout it announced: the round trip of
    // the request, and the work the hub does around the handshake itself.
    private static readonly TimeSpan HandshakeMargin = TimeSpan.FromSeconds(10);

    private readonly ControlChannel _channel;
    private readonly ILogger _logger;
    private readonly ClientOptions _options;
    private readonly HttpClient _httpClient;
    private readonly IAsyncDisposable _sessions;
    private readonly Func<IEnumerable<IDataSession>> _listSessions;
    private readonly Action<string> _removeSession;
    private readonly IDisposable? _tokenProviderLifetime;
    private readonly WriteTransportProbe? _probe;

    private readonly object _lifecycleLock = new();
    private bool _registered;
    private bool _disconnecting;
    private bool _disposed;
    private Task? _disconnectTask;
    private Task? _disposeTask;
    private int _unboundedSendWarned;
    private int _unboundedReceiveWarned;
    private CancellationTokenSource? _presenceCts;
    private Task? _presenceTask;
    private TokenRenewer? _renewer;

    // Held by whoever registers this client with the hub, so that two registrations do not overlap;
    // a refresh holds it across the token push it waits for. Never disposed: a caller still waiting
    // on it when the client goes must not meet an ObjectDisposedException.
    private readonly SemaphoreSlim _registration = new(1, 1);

    /// <param name="logger">The client's own: what is logged here is logged as the client.</param>
    /// <param name="sessions">The client's sessions, released by <see cref="DisconnectAsync"/>.</param>
    /// <param name="listSessions">
    /// The sessions held at the moment of the call. Asked again each time, since what it returns does
    /// not follow the sessions that come and go after it.
    /// </param>
    /// <param name="removeSession">Drops a session from the client's registry once it has ended.</param>
    /// <param name="dataUrl">The hub's <see cref="WireRoutes.StreamBase"/>, which the write-transport probe goes to.</param>
    public ClientConnection(
        ControlChannel channel,
        ILogger logger,
        ClientOptions options,
        HttpClient httpClient,
        string dataUrl,
        IAsyncDisposable sessions,
        Func<IEnumerable<IDataSession>> listSessions,
        Action<string> removeSession,
        IDisposable? tokenProviderLifetime = null)
    {
        _channel = channel;
        _logger = logger;
        _options = options;
        _httpClient = httpClient;
        _sessions = sessions;
        _listSessions = listSessions;
        _removeSession = removeSession;
        _tokenProviderLifetime = tokenProviderLifetime;

        if (options.ProbeWriteTransport)
        {
            _probe = new WriteTransportProbe(this, channel.CookieHeader, dataUrl, options, logger);
            channel.Registered = _probe.Start;
        }
    }

    public Guid ClientId => _channel.ClientId;

    public ControlChannel Channel => _channel;

    public HttpClient HttpClient => _httpClient;

    public ILogger Logger => _logger;

    public ClientOptions Options => _options;

    public Task<string?> GetAccessTokenAsync(bool forceRefresh = false, CancellationToken cancellationToken = default) =>
        _channel.GetAccessTokenAsync(forceRefresh, cancellationToken);

    public void RemoveSession(string transferId) => _removeSession(transferId);

    public bool TryClaimUnboundedSendWarning() => Interlocked.Exchange(ref _unboundedSendWarned, 1) == 0;

    public bool TryClaimUnboundedReceiveWarning() => Interlocked.Exchange(ref _unboundedReceiveWarned, 1) == 0;

    private bool IsStopping
    {
        get { lock (_lifecycleLock) return _disconnecting || _disposed; }
    }

    private void ThrowIfDisposed()
    {
        lock (_lifecycleLock)
        {
            ObjectDisposedException.ThrowIf(_disposed, this);
        }
    }

    private void EnsureRegistered()
    {
        lock (_lifecycleLock)
        {
            ObjectDisposedException.ThrowIf(_disposed, this);
            if (_disconnecting)
            {
                throw new InvalidOperationException("The client has disconnected.");
            }
            if (!_registered)
            {
                throw new InvalidOperationException("The client is not connected. Call ConnectAsync() first.");
            }
        }
    }

    public async Task ConnectAsync(IEnumerable<string>? groups, CancellationToken cancellationToken)
    {
        ThrowIfDisposed();

        await _registration.WaitAsync(cancellationToken);
        try
        {
            lock (_lifecycleLock)
            {
                ObjectDisposedException.ThrowIf(_disposed, this);
                if (_disconnecting)
                {
                    throw new InvalidOperationException("The client has disconnected.");
                }
            }

            // A refusal leaves the client as it was, for the caller to try again.
            var groupsList = groups?.ToList();
            _logger.LogInformation("Registering Client (ClientId={ClientId}, Groups=[{Groups}])...",
                ClientId, groupsList != null ? string.Join(", ", groupsList) : "none");
            await _channel.OpenAsync(groupsList, cancellationToken);

            lock (_lifecycleLock)
            {
                ObjectDisposedException.ThrowIf(_disposed, this);
                if (_disconnecting)
                {
                    throw new InvalidOperationException("The client disconnected while connecting.");
                }

                _registered = true;
                StartPresenceHeartbeat();
                StartTokenRenewal();
            }
        }
        finally
        {
            _registration.Release();
        }
    }

    public async Task RefreshRegistrationAsync(CancellationToken cancellationToken)
    {
        const string notConnected = "The registration can only be refreshed while the client is connected to the hub.";

        await _registration.WaitAsync(cancellationToken);
        try
        {
            TokenRenewer? renewer;
            lock (_lifecycleLock)
            {
                // Read once the turn is ours: the one before it may have disconnected the client.
                if (!_registered || _disconnecting || _disposed)
                {
                    throw new InvalidOperationException(notConnected);
                }

                renewer = _renewer;
            }

            // Asked of the provider first, so that a provider that is down costs nothing, and so that
            // the new stream registers the identity this token attests.
            var token = renewer != null ? await _channel.AcquireTokenAsync(cancellationToken) : null;
            if (IsStopping) throw new InvalidOperationException(notConnected);

            _logger.LogInformation("Refreshing the registration of Client (ClientId={ClientId})...", ClientId);
            if (_channel.IsOpen)
            {
                try
                {
                    await _channel.ReplaceAsync(token, cancellationToken);
                }
                catch (Exception ex) when ((ex is ObjectDisposedException || IsStopping) && !cancellationToken.IsCancellationRequested)
                {
                    throw new InvalidOperationException(notConnected, ex);
                }
            }
            else
            {
                try
                {
                    await _channel.ReopenNowAsync(token, cancellationToken);
                }
                catch (Exception ex) when (ex is not HubRequestFailedException && !cancellationToken.IsCancellationRequested)
                {
                    throw new InvalidOperationException(notConnected, ex);
                }
            }

            // The renewer arms its next renewal on the expiry the hub answers with.
            if (token != null)
            {
                if (IsStopping || renewer == null) throw new InvalidOperationException(notConnected);

                try
                {
                    // Not the one acquired above when the hub refused it: the stream then opened with another.
                    await renewer.PushNowAsync(_channel.HeldTokenValue ?? token, cancellationToken);
                }
                catch (ObjectDisposedException ex)
                {
                    throw new InvalidOperationException(notConnected, ex);
                }
            }
        }
        finally
        {
            _registration.Release();
        }
    }

    public async Task<bool> IsRegisteredAsync(CancellationToken cancellationToken)
    {
        await _registration.WaitAsync(cancellationToken);
        try
        {
            if (!_registered || !_channel.IsOpen)
            {
                throw new InvalidOperationException(
                    "The registration can only be checked while the client is connected to the hub.");
            }

            return await _channel.IsKnownAsync(cancellationToken);
        }
        finally
        {
            _registration.Release();
        }
    }

    private void StartTokenRenewal()
    {
        if (_channel.HasTokenProvider)
        {
            _renewer ??= new TokenRenewer(_channel, _options.TokenRefreshThreshold, _logger, _options.TimeProvider);
            _renewer.Start();
        }
        else if (_channel.TokenExpiry is { } expiry)
        {
            // Nothing here can get another token, and the hub holds a stream to the expiry it
            // attested: it closes this one then, and a new one cannot get past authentication.
            _logger.LogWarning(
                "The access token is static and expires at {Expiry:u}. The hub closes this connection then. Configure a token provider to keep it.",
                expiry);
        }
    }

    /// <summary>
    /// Tells the hub this client is still there, whether or not a transfer is running, and
    /// re-registers if the hub says it no longer knows this connection.
    /// </summary>
    /// <remarks>
    /// The per-transfer heartbeat cannot do this: it only exists while a transfer does, and it
    /// reports transfer statistics rather than the liveness of the client itself.
    /// </remarks>
    private void StartPresenceHeartbeat()
    {
        if (_presenceTask != null) return;

        _presenceCts = new CancellationTokenSource();
        _presenceTask = RunPresenceHeartbeatLoopAsync(_presenceCts.Token);
    }

    private async Task RunPresenceHeartbeatLoopAsync(CancellationToken token)
    {
        using var timer = new PeriodicTimer(_options.PresenceHeartbeatInterval, _options.TimeProvider);
        try
        {
            while (await timer.WaitForNextTickAsync(token))
            {
                await SendPresenceHeartbeatAsync(token);
            }
        }
        catch (OperationCanceledException)
        {
        }
    }

    private async Task SendPresenceHeartbeatAsync(CancellationToken token)
    {
        // A registration being written tells the hub this client is there as well as a beat does, and
        // a beat that read "unknown" before it would register the client a second time over it.
        if (!await _registration.WaitAsync(0)) return;
        try
        {
            if (!_channel.IsOpen) return;

            // Bounded by the next beat: a hub that does not answer must not hold the turn a refresh waits for.
            using var timeout = new LinkedTimeout(_options.PresenceHeartbeatInterval, _options.TimeProvider, token);
            var known = await _channel.IsKnownAsync(timeout.Token);
            if (!known)
            {
                await ReRegisterHeldAsync("the hub no longer knows this connection", token);
            }
        }
        catch (OperationCanceledException) when (token.IsCancellationRequested)
        {
        }
        catch (Exception ex)
        {
            // A failed heartbeat is not fatal: the next tick retries, and a lost stream is the
            // channel's to reopen, not this timer's.
            _logger.LogDebug(ex, "Presence heartbeat failed for {ClientId}", ClientId);
        }
        finally
        {
            _registration.Release();
        }
    }

    // The caller holds _registration.
    private async Task ReRegisterHeldAsync(string reason, CancellationToken cancellationToken)
    {
        try
        {
            _logger.LogInformation("Re-registering Client ({Reason}) (ClientId={ClientId})...", reason, ClientId);
            await _channel.ReplaceAsync(token: null, cancellationToken);
        }
        catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
        {
        }
        catch (Exception ex)
        {
            _logger.LogWarning(ex, "Failed to re-register Client {ClientId}", ClientId);
        }
    }

    public Task DisconnectAsync()
    {
        lock (_lifecycleLock)
        {
            _disconnecting = true;
            _registered = false;
            _disconnectTask ??= DisconnectCoreAsync();
            return _disconnectTask;
        }
    }

    private async Task DisconnectCoreAsync()
    {
        _logger.LogInformation("Disconnecting Client {ClientId}...", ClientId);

        CancellationTokenSource? presenceCts;
        Task? presenceTask;
        TokenRenewer? renewer;
        lock (_lifecycleLock)
        {
            _registered = false;
            presenceCts = _presenceCts;
            presenceTask = _presenceTask;
            _presenceCts = null;
            _presenceTask = null;
            renewer = _renewer;
            _renewer = null;
        }

        if (presenceCts != null)
        {
            presenceCts.Cancel();
            if (presenceTask != null)
            {
                try { await presenceTask; } catch (OperationCanceledException) { }
            }
            presenceCts.Dispose();
        }

        if (renewer != null)
        {
            await renewer.DisposeAsync();
        }

        if (_probe != null)
        {
            await _probe.DisposeAsync();
        }

        // Stop all sessions
        await _sessions.DisposeAsync();

        // Stop Hub
        await _channel.DisposeAsync();
    }

    public async Task<List<ClientInfo>> GetReceiversAsync(CancellationToken cancellationToken)
    {
        EnsureRegistered();
        using var response = await _channel.SendAsync(HttpMethod.Get, WireRoutes.ReceiversSegment, body: null, affinity: null, cancellationToken);
        await ControlChannel.EnsureAcceptedAsync(response, cancellationToken);
        return await ControlChannel.ReadAnswerAsync<List<ClientInfo>>(response, cancellationToken) ?? [];
    }

    // Not async itself, so that a blank group is refused by the call rather than by the task it returns.
    public Task<List<ClientInfo>> GetReceiversAsync(string group, CancellationToken cancellationToken)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(group);
        return GetReceiversInGroupAsync(group, cancellationToken);
    }

    private async Task<List<ClientInfo>> GetReceiversInGroupAsync(string group, CancellationToken cancellationToken)
    {
        var receivers = await GetReceiversAsync(cancellationToken);
        return receivers.FindAll(receiver => receiver.Groups.Contains(group));
    }

    /// <summary>
    /// Asks the hub for a transfer to <paramref name="targetClientId"/>, following it to the instance
    /// that holds the receiver, and returns the transfer the hub opened with the affinity that reached
    /// that instance.
    /// </summary>
    public async Task<(string TransferId, string? Affinity)> OpenTransferAsync(Guid targetClientId, CancellationToken cancellationToken = default)
    {
        EnsureRegistered();
        using var activity = TransportRClientDiagnostics.ActivitySource.StartActivity("transportr.client.init_transfer", ActivityKind.Client);
        activity?.SetTag("transportr.sender.id", ClientId.ToString("D"));
        activity?.SetTag("transportr.receiver.id", targetClientId.ToString("D"));

        // The affinity this request carries is the transfer's from then on: the handshake runs on the
        // instance it reaches, and the bridge is there.
        var request = new InitTransferRequest(targetClientId, (int)_options.HandshakeTimeout.TotalMilliseconds);
        var affinity = _channel.CookieHeader();

        // The hub answers within the handshake timeout it was given or not at all, and the HttpClient has
        // no timeout of its own: this one deadline is all that ends a call to a hub that has gone quiet.
        using var deadline = new LinkedTimeout(_options.HandshakeTimeout + HandshakeMargin, _options.TimeProvider, cancellationToken);

        InitTransferResponse opened;
        HttpResponseMessage? response = null;
        try
        {
            response = await _channel.SendAsync(HttpMethod.Post, WireRoutes.TransfersSegment, request, affinity, deadline.Token);
            if (response.StatusCode == HttpStatusCode.MisdirectedRequest)
            {
                // The receiver is on another instance. Only this request goes there: the client's own
                // stream, and its other transfers, stay where they are.
                var redirect = await ControlChannel.ReadAnswerAsync<AffinityRedirect>(response, deadline.Token)
                    ?? throw new HubRequestFailedException(HubRequestFailureCategory.Other, "The hub redirected the transfer without saying where.");
                _logger.LogInformation("The receiver is on another hub instance. Sending the transfer request there (cookie {CookieName}).", redirect.CookieName);

                affinity = ControlChannel.WithCookie(affinity, redirect.CookieName, redirect.Token);
                response.Dispose();
                response = await _channel.SendAsync(HttpMethod.Post, WireRoutes.TransfersSegment, request, affinity, deadline.Token);

                if (response.StatusCode == HttpStatusCode.MisdirectedRequest)
                {
                    throw new HubRequestFailedException(HubRequestFailureCategory.Refused, $"Target client {targetClientId} is not reachable.");
                }
            }

            await ControlChannel.EnsureAcceptedAsync(response, deadline.Token);
            opened = await ControlChannel.ReadAnswerAsync<InitTransferResponse>(response, deadline.Token)
                ?? throw new HubRequestFailedException(HubRequestFailureCategory.Other, "The hub opened the transfer without naming it.");

            activity?.SetTag("transportr.transfer.id", opened.TransferId);
        }
        catch (OperationCanceledException) when (deadline.TimedOut && !cancellationToken.IsCancellationRequested)
        {
            _logger.LogWarning(
                "The hub did not answer the transfer request to ReceiverId={TargetId} within {Seconds}s (handshake timeout {HandshakeSeconds}s plus {MarginSeconds}s).",
                targetClientId, (_options.HandshakeTimeout + HandshakeMargin).TotalSeconds, _options.HandshakeTimeout.TotalSeconds, HandshakeMargin.TotalSeconds);
            var timeoutEx = new HubRequestFailedException(HubRequestFailureCategory.HandshakeTimedOut, "The hub did not answer the transfer request in time.");
            activity?.SetStatus(ActivityStatusCode.Error, timeoutEx.Message);
            throw timeoutEx;
        }
        catch (Exception ex)
        {
            activity?.SetStatus(ActivityStatusCode.Error, ex.Message);
            throw;
        }
        finally
        {
            response?.Dispose();
        }

        return (opened.TransferId, affinity);
    }

    public IReadOnlyList<TransferInfo> GetTransfers()
    {
        return
        [
            .. _listSessions()
                .Select(s => new TransferInfo(
                    s.TransferId,
                    s.DataUrl,
                    s.IsSender ? TransferDirection.Sending : TransferDirection.Receiving,
                    ToTransferStatus(s.State),
                    s.ItemsProcessed,
                    s.BytesTransferred,
                    s.StartedAt,
                    _options.TimeProvider.GetUtcNow().UtcDateTime - s.StartedAt,
                    s.AcksReceived,
                    s.AcksSent,
                    s.WriteTransport,
                    s.WriteTransportFallback,
                    !s.IsEncrypted ? TransferProtection.None
                        : s.UsesPreSharedKey ? TransferProtection.EncryptedWithPreSharedKey
                        : TransferProtection.Encrypted,
                    s.IsSender ? s.ReceiverId : s.SenderId
                ))
        ];
    }

    private static TransferStatus ToTransferStatus(SessionState state) => state switch
    {
        SessionState.Completed => TransferStatus.Completed,
        SessionState.Failed => TransferStatus.Failed,
        SessionState.ReceiverCompleteReceived => TransferStatus.Completing,
        _ => TransferStatus.Active
    };

    /// <inheritdoc cref="IControlPlane.ReportTransferAsync"/>
    public async Task ReportTransferAsync(string transferId, string? affinity, long items, long acks, CancellationToken cancellationToken)
    {
        using var response = await _channel.SendAsync(HttpMethod.Post,
            $"{WireRoutes.TransfersSegment}/{transferId}/{WireRoutes.HeartbeatSegment}",
            new TransferProgress(items, acks), affinity, cancellationToken);
        response.EnsureSuccessStatusCode();
    }

    /// <inheritdoc cref="IControlPlane.ProbeAsync"/>
    public async Task<bool> ProbeAsync(string transferId, string? affinity, CancellationToken cancellationToken)
    {
        using var response = await _channel.SendAsync(HttpMethod.Post,
            $"{WireRoutes.TransfersSegment}/{transferId}/{WireRoutes.PingSegment}",
            body: null, affinity, cancellationToken);
        ControlChannel.EnsureFromHub(response);
        return response.IsSuccessStatusCode || response.StatusCode == HttpStatusCode.NotFound;
    }

    public ValueTask DisposeAsync()
    {
        lock (_lifecycleLock)
        {
            _disposed = true;
            _disposeTask ??= DisposeCoreAsync();
            return new ValueTask(_disposeTask);
        }
    }

    private async Task DisposeCoreAsync()
    {
        await DisconnectAsync();
        _tokenProviderLifetime?.Dispose();
        _httpClient.Dispose();
    }
}
