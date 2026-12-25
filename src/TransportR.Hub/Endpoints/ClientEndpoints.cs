using System.Buffers;
using System.Net.ServerSentEvents;
using System.Text.Json;
using Microsoft.AspNetCore.Http;
using Microsoft.AspNetCore.Http.Features;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;
using TransportR.Hub.Access;
using TransportR.Hub.Interfaces;
using TransportR.Hub.Models;
using TransportR.Hub.Services;
using TransportR.Protocol;

namespace TransportR.Hub.Endpoints;

/// <summary>
/// The control plane: what a client asks of the hub, and the stream of events the hub reaches it by.
/// </summary>
/// <remarks>
/// <para>
/// Every request is authenticated by the host as a data stream is, with the token the client holds
/// at that moment, and names the client it acts for in its path. Every refusal is a 404, as on the
/// data plane: a 403 would tell a caller which client ids exist. The reason is in the hub log.
/// </para>
/// <para>
/// A request about a transfer reaches the instance holding the transfer's bridge, and any other the
/// instance holding the client's stream, through the affinity the client presents on each: neither
/// depends on the other, so a client's transfers on two instances do not pull each other along.
/// </para>
/// </remarks>
internal sealed class ClientEndpoints
{
    private const int MaxControlJsonBodyBytes = 64 * 1024;

    private readonly IStateStore _stateStore;
    private readonly IClientIdentityProvider _identityProvider;
    private readonly AccessPolicy _policy;
    private readonly IAccessReconciler _reconciler;
    private readonly ClientStreams _streams;
    private readonly TransferInitiator _initiator;
    private readonly ITransferManager _transferManager;
    private readonly AffinityOptions _affinityOptions;
    private readonly TimeSpan _inactivityTimeout;
    private readonly bool _exposeSubjectInDiscovery;
    private readonly TimeProvider _time;
    private readonly ILogger<ClientEndpoints> _logger;

    public ClientEndpoints(
        IStateStore stateStore,
        IClientIdentityProvider identityProvider,
        AccessPolicy policy,
        IAccessReconciler reconciler,
        ClientStreams streams,
        TransferInitiator initiator,
        ITransferManager transferManager,
        IOptions<AffinityOptions> affinityOptions,
        IOptions<DataPlaneConfiguration> dataPlane,
        TimeProvider timeProvider,
        ILogger<ClientEndpoints> logger,
        IOptions<ClientRegistryConfiguration> clientRegistry)
    {
        _stateStore = stateStore;
        _identityProvider = identityProvider;
        _policy = policy;
        _reconciler = reconciler;
        _streams = streams;
        _initiator = initiator;
        _transferManager = transferManager;
        _affinityOptions = affinityOptions.Value;
        _inactivityTimeout = TimeSpan.FromSeconds(dataPlane.Value.TransferInactivityTimeoutSeconds);
        _exposeSubjectInDiscovery = clientRegistry.Value.ExposeSubjectInDiscovery;
        _time = timeProvider;
        _logger = logger;
    }

    /// <summary>
    /// Registers the client and holds its stream of events open: the registration lasts as long as the
    /// stream, and the end of the stream marks the client disconnected.
    /// </summary>
    /// <remarks>
    /// Refused when the identity cannot be resolved, holds no group, or the client id is registered under
    /// a different attested subject, including a registration whose stream dropped but is still within
    /// its grace period. Registering again under the same subject replaces the registration. Each stream
    /// registers from the principal of its own request; a renewal speaks for it afterwards.
    /// </remarks>
    public async Task EventsAsync(HttpContext context, Guid clientId, int? heartbeatMs)
    {
        if (!AnnouncedHeartbeat.TryAccept(heartbeatMs, _inactivityTimeout, out var presenceInterval))
        {
            _logger.LogWarning("Registration of {ClientId} refused: the stream announces no presence heartbeat interval the hub accepts (announced {HeartbeatMs} ms)",
                clientId, heartbeatMs);
            context.Response.StatusCode = StatusCodes.Status400BadRequest;
            return;
        }

        var rawGroups = context.Request.Query[ControlPlane.GroupsParameter];
        var groups = rawGroups.Count > 0 ? rawGroups.OfType<string>().ToArray() : null;
        var identity = _identityProvider.ResolveIdentity(context.User, clientId, groups is { Length: > 0 } ? groups : null);
        if (identity == null || identity.ClientId != clientId)
        {
            _logger.LogWarning("Registration of {ClientId} refused: unable to resolve a client identity for it (resolved {Resolved})",
                clientId, identity?.ClientId.ToString() ?? "none");
            Refusal.Write(context.Response);
            return;
        }

        // A token that grants nothing is a valid token and no registration. Renewal is the one place
        // it means something else: there it withdraws what the client had.
        var verdict = _policy.Evaluate(identity);
        if (verdict != AccessVerdict.Allowed)
        {
            _logger.LogWarning("Registration of {ClientId} refused: {Reason}", clientId,
                verdict == AccessVerdict.TokenExpired ? "the token has already expired" : "the identity holds no group");
            Refusal.Write(context.Response);
            return;
        }

        // Held before the registration is written, and for as long as the stream is: this is what lets
        // a token that is not renewed close it.
        var stream = _streams.Open(clientId, presenceInterval);

        // Asked once the stream is held: a drain that begins after this closes it with the others.
        if (_initiator.IsDraining)
        {
            _streams.Remove(stream);
            _logger.LogInformation("Registration of {ClientId} refused: the hub is shutting down", clientId);
            await Refusal.ServiceUnavailable(TransferInitiator.HubShuttingDown).ExecuteAsync(context);
            return;
        }

        var refused = false;
        try
        {
            // The store refuses an id held by another subject, in one step with the write: a caller who
            // learned another client's id from discovery would otherwise take over its registration, and
            // with it the transfers aimed at it. Dev mode attests no subject, so nothing is refused there.
            var affinity = _affinityOptions.Enabled ? AffinityCookie(context.Request) : null;
            var saved = await _stateStore.SaveClientAsync(new ClientRegistration(
                clientId,
                stream.ConnectionId,
                identity.Groups.ToHashSet(),
                affinity?.Value,
                identity.TokenExpiry,
                _time.GetUtcNow().UtcDateTime,
                Subject: identity.Subject)
            {
                AffinityCookieName = affinity?.Name
            });
            if (!saved)
            {
                refused = true;
                _logger.LogWarning("Registration refused: ClientId {ClientId} is registered under another subject, caller attests {Subject}",
                    clientId, identity.Subject);
                Refusal.Write(context.Response);
                return;
            }

            _logger.LogInformation("Client {ClientId} connected with groups [{Groups}] (expires: {Expiry})",
                clientId, string.Join(", ", identity.Groups), identity.TokenExpiry?.ToString("u") ?? "N/A");

            // An event goes out at once, the registration: a proxy forwards a response with its first
            // byte of body, and one that never sees it answers the client with an error of its own.
            context.Response.ContentType = "text/event-stream";
            context.Response.Headers.CacheControl = "no-cache";
            context.Response.Headers[StreamedResponse.ProxyBufferingHeader] = "no";
            context.Features.Get<IHttpResponseBodyFeature>()?.DisableBuffering();

            await SseFormatter.WriteAsync(stream.ReadAllAsync(context.RequestAborted), context.Response.Body, context.RequestAborted);
        }
        catch (OperationCanceledException) when (context.RequestAborted.IsCancellationRequested)
        {
        }
        catch (IOException)
        {
            // The client went while an event was being written; its departure is recorded below.
        }
        finally
        {
            var reason = stream.EndReason ?? "the client left";
            _streams.Remove(stream);
            if (!refused)
            {
                // Not deleted: the client usually comes back within seconds under the same id, and
                // deleting the registration would break a transfer about to resume. Marked, so that
                // discovery can say so; a new registration carries no mark, which clears it. The store
                // decides whether the mark still applies, since a newer stream may already have replaced
                // this one.
                await _stateStore.MarkDisconnectedAsync(stream.ConnectionId, _time.GetUtcNow().UtcDateTime);
                _logger.LogInformation("Client {ClientId} disconnected ({Reason}): stream {ConnectionId}", clientId, reason, stream.ConnectionId);
            }
        }
    }

    /// <summary>
    /// The client's presence heartbeat, independent of any transfer: 204 while the hub holds a
    /// registration for that stream, 404 when the client must register again.
    /// </summary>
    /// <remarks>
    /// A hub that restarted, a registration evicted after its grace period, or another stream of the
    /// same identity having taken the registration over all leave the client unknown: discovery
    /// returns nothing for it and nobody can open a transfer against it.
    /// </remarks>
    public async Task<IResult> PresenceAsync(HttpContext context, Guid clientId, string connectionId)
    {
        // Resolving the client by its stream is itself the keep-alive: a store with server-side
        // expiry pushes the registration's TTL back on this lookup.
        var client = await RegisteredCaller.OfStreamAsync(_stateStore, _identityProvider, context.User, connectionId, named: clientId);
        if (client == null)
        {
            _logger.LogInformation("Heartbeat from {ClientId} on stream {ConnectionId}, which holds no registration. Asking the client to register again.",
                clientId, connectionId);
            return Refusal.Result();
        }

        _streams.Touch(clientId);
        return Results.NoContent();
    }

    /// <summary>
    /// The clients this one may send to. A registration whose stream is down is still listed, with its
    /// disconnection marker: a caller that finds nobody fails outright, whereas one that tries a dead
    /// client retries.
    /// </summary>
    public async Task<IResult> ReceiversAsync(HttpContext context, Guid clientId)
    {
        if (RefuseIfOnlyTheHostOpensTransfers(clientId, nameof(ReceiversAsync))) return Refusal.Result();

        var source = await AdmitAsync(context, clientId);
        if (source == null) return Refusal.Result();

        var verdict = _policy.Evaluate(source);
        if (verdict != AccessVerdict.Allowed)
        {
            _logger.LogWarning("Receivers refused for client {ClientId}: {Verdict}", clientId, verdict);
            return Json(new List<ClientInfo>());
        }

        var all = await _stateStore.GetAllClientsAsync();

        // Self excluded, then only the targets the same decision as a transfer lets this caller reach.
        var receivers = all
            .Where(c => c.ClientId != clientId && _policy.MayReach(source, c) == AccessVerdict.Allowed)
            .Select(ToClientInfo)
            .ToList();

        _logger.LogDebug("Receivers: [{SourceGroups}] -> {Count} authorized receivers",
            string.Join(", ", source.Groups), receivers.Count);

        return Json(receivers);
    }

    /// <summary>
    /// Opens a transfer from this client and answers with its id once the receiver is ready: a 409
    /// carries the reason it was not, written for the client, and its category. A receiver whose
    /// stream another instance holds is answered with a 421 that carries the affinity reaching that
    /// instance, for the client to send this request again with it. A client past a ceiling of
    /// <see cref="AccessOptions"/> is answered with a 429, before anything is written.
    /// </summary>
    public async Task<IResult> InitTransferAsync(HttpContext context, Guid clientId)
    {
        if (RefuseIfOnlyTheHostOpensTransfers(clientId, nameof(InitTransferAsync))) return Refusal.Result();

        var source = await AdmitAsync(context, clientId);
        if (source == null) return Refusal.Result();

        if (_initiator.IsDraining)
        {
            _logger.LogWarning("InitTransfer refused for {ClientId}: the hub is shutting down", clientId);
            return Refusal.ServiceUnavailable(TransferInitiator.HubShuttingDown);
        }

        var (request, readError) = await TryReadJsonAsync<InitTransferRequest>(context);
        if (readError != null) return readError;
        if (request is null)
        {
            return Results.BadRequest();
        }

        var handshakeTimeout = TimeSpan.FromMilliseconds(request.TimeoutMs);
        if (!TransferInitiator.AcceptsHandshakeTimeout(handshakeTimeout))
        {
            var longestTimeoutMs = TransferManager.SessionTtl.TotalMilliseconds;
            _logger.LogWarning("InitTransfer refused for {ClientId}: handshake timeout {TimeoutMs} ms is outside 0..{LongestTimeoutMs} ms",
                clientId, request.TimeoutMs, longestTimeoutMs);
            return Json(new HubError("The transfer request is not acceptable."), StatusCodes.Status400BadRequest);
        }

        if (!_initiator.TryEnterHandshake(clientId)) return TooManyTransfers();

        try
        {
            _initiator.ValidateSource(source);

            // Asked before the target, so that a refusal says nothing of it, and before anything is written.
            if (!await _initiator.MayOpenAnotherAsync(clientId)) return TooManyTransfers();

            var target = await _stateStore.GetClientAsync(request.TargetClientId);
            if (target == null)
            {
                _logger.LogWarning("InitTransfer failed: Target {TargetClientId} not found.", request.TargetClientId);
                return Json(new HubError(TransferInitiator.TargetUnavailable, HubErrorCode.Refused), StatusCodes.Status409Conflict);
            }

            _initiator.ValidateTransferRequest(source, target);

            if (Redirect(context.Request, target) is { } redirect)
            {
                return Json(redirect, StatusCodes.Status421MisdirectedRequest);
            }

            var transferId = await _initiator.HandshakeAsync(source, target, handshakeTimeout,
                requestSender: false, context.RequestAborted);
            return Json(new InitTransferResponse(transferId));
        }
        catch (HubRequestFailedException ex) when (_initiator.IsDraining && ex.Message == TransferInitiator.HubShuttingDown)
        {
            return Refusal.ServiceUnavailable(ex.Message);
        }
        catch (HubRequestFailedException ex)
        {
            return Json(new HubError(ex.Message, HubErrorCodes.Of(ex.Category)), StatusCodes.Status409Conflict);
        }
        catch (OperationCanceledException) when (context.RequestAborted.IsCancellationRequested)
        {
            return Results.Empty;
        }
        finally
        {
            _initiator.LeaveHandshake(clientId);
        }
    }

    private static IResult TooManyTransfers() =>
        Json(new HubError(TransferInitiator.TooManyTransfers), StatusCodes.Status429TooManyRequests);

    /// <summary>The client's answer to an event that asked for one.</summary>
    public async Task<IResult> ReplyAsync(HttpContext context, Guid clientId, Guid requestId)
    {
        if (await AdmitAsync(context, clientId) == null) return Refusal.Result();

        var (reply, readError) = await TryReadJsonAsync<CallbackReply>(context);
        if (readError != null) return readError;
        if (reply is null)
        {
            return Results.BadRequest();
        }

        if (!_streams.TryReply(clientId, requestId, reply.Outcome))
        {
            _logger.LogInformation("Reply of {ClientId} to {RequestId} came after the handshake had ended, or to another instance", clientId, requestId);
            return Refusal.Result();
        }

        return Results.NoContent();
    }

    /// <summary>
    /// A participant's statistics, which also show the transfer active. The role is the participant's,
    /// not the caller's to say.
    /// </summary>
    public async Task<IResult> TransferHeartbeatAsync(HttpContext context, Guid clientId, string transferId)
    {
        var participants = await AdmitParticipantAsync(context, clientId, transferId);
        if (participants == null) return Refusal.Result();

        var (progress, readError) = await TryReadJsonAsync<TransferProgress>(context);
        if (readError != null) return readError;
        if (progress is null)
        {
            return Results.BadRequest();
        }

        if (participants.SenderId == clientId)
        {
            await _transferManager.UpdateSenderStatsAsync(transferId, progress.Items, progress.Acks);
        }
        else
        {
            await _transferManager.UpdateReceiverStatsAsync(transferId, progress.Items, progress.Acks);
        }

        return Results.NoContent();
    }

    /// <summary>
    /// What a session asks before it reopens its streams: that the hub answers is what it wants to
    /// know, and it keeps the transfer alive while the session reconnects.
    /// </summary>
    public async Task<IResult> PingAsync(HttpContext context, Guid clientId, string transferId)
    {
        if (await AdmitParticipantAsync(context, clientId, transferId) == null) return Refusal.Result();

        await _transferManager.KeepAliveAsync(transferId);
        return Results.NoContent();
    }

    /// <summary>
    /// Where a client presents a renewed token: a stream's principal is fixed when it opens, so the
    /// stream cannot carry one. A valid token of the registered subject that grants no group is not a
    /// refusal: it is the identity provider withdrawing every right, and it is applied.
    /// </summary>
    public async Task<IResult> RenewAsync(HttpContext context, Guid clientId)
    {
        // Dev mode arms no authorization on this route and attests nothing to renew.
        if (context.User?.Identity?.IsAuthenticated != true)
        {
            return Refusal.Result();
        }

        var identity = _identityProvider.ResolveIdentity(context.User, providedClientId: clientId, providedGroups: null);
        if (identity == null || identity.Subject == null || identity.ClientId != clientId)
        {
            _logger.LogWarning("Token renewal refused for {ClientId}: the caller attests no identity for it", clientId);
            return Refusal.Result();
        }

        // The host's middleware accepted the token within its own clock skew; the hub holds it to its own.
        if (_policy.Evaluate(identity) == AccessVerdict.TokenExpired)
        {
            _logger.LogWarning("Token renewal refused for {ClientId}: the token has already expired", clientId);
            return Refusal.Result();
        }

        var renewed = await _stateStore.RenewClientAsync(clientId, identity.Subject, identity.Groups, identity.TokenExpiry);
        if (renewed == null)
        {
            _logger.LogWarning("Token renewal refused for {ClientId}: no registration, or it belongs to another subject", clientId);
            return Refusal.Result();
        }

        _logger.LogInformation("Token renewed for client {ClientId}, groups [{Groups}], new expiry: {Expiry}",
            clientId, string.Join(", ", renewed.Groups), renewed.TokenExpiry?.ToString("u") ?? "N/A");
        _streams.Touch(clientId);

        // What the new token no longer grants applies now, to what this client has running.
        await _reconciler.ReconcileAsync(clientId, context.RequestAborted);

        return Json(new TokenRenewalResponse(renewed.TokenExpiry));
    }

    private static IResult Json(object value, int statusCode = StatusCodes.Status200OK) =>
        Results.Json(value, ControlPlane.Json, statusCode: statusCode);

    private static async Task<(T? Value, IResult? Error)> TryReadJsonAsync<T>(HttpContext context)
    {
        // The checks below refuse the body; this has Kestrel close the connection then, rather than read the
        // rest of the body, up to its own 30 MB, to keep it.
        var maxSizeFeature = context.Features.Get<IHttpMaxRequestBodySizeFeature>();
        if (maxSizeFeature is { IsReadOnly: false })
        {
            maxSizeFeature.MaxRequestBodySize = MaxControlJsonBodyBytes;
        }

        if (context.Request.ContentLength > MaxControlJsonBodyBytes)
        {
            return (default, Results.StatusCode(StatusCodes.Status413PayloadTooLarge));
        }

        var rented = ArrayPool<byte>.Shared.Rent(4096);
        try
        {
            using var buffer = new MemoryStream();
            while (true)
            {
                var read = await context.Request.Body.ReadAsync(rented, context.RequestAborted);
                if (read == 0) break;

                if (buffer.Length + read > MaxControlJsonBodyBytes)
                {
                    return (default, Results.StatusCode(StatusCodes.Status413PayloadTooLarge));
                }

                buffer.Write(rented, 0, read);
            }

            if (buffer.Length == 0)
            {
                return (default, Results.BadRequest());
            }

            var value = JsonSerializer.Deserialize<T>(buffer.GetBuffer().AsSpan(0, (int)buffer.Length), ControlPlane.Json);
            return value is not null ? (value, null) : (default, Results.BadRequest());
        }
        catch (BadHttpRequestException ex) when (ex.StatusCode == StatusCodes.Status413PayloadTooLarge)
        {
            return (default, Results.StatusCode(StatusCodes.Status413PayloadTooLarge));
        }
        catch (Exception ex) when (ex is JsonException or BadHttpRequestException)
        {
            return (default, Results.BadRequest());
        }
        finally
        {
            ArrayPool<byte>.Shared.Return(rented);
        }
    }

    /// <summary>
    /// The registration of <paramref name="clientId"/>, when the caller is that client: the subject its
    /// token attests is the registration's. Hearing from it keeps its stream open.
    /// </summary>
    private async Task<ClientRegistration?> AdmitAsync(HttpContext context, Guid clientId)
    {
        var client = await _stateStore.GetClientAsync(clientId);
        if (client == null || !RegisteredCaller.Attests(_identityProvider, context.User, client))
        {
            _logger.LogWarning("Request of {ClientId} refused: {Reason}", clientId,
                client == null ? "no registration" : "the caller does not attest its subject");
            return null;
        }

        _streams.Touch(clientId);
        return client;
    }

    private async Task<TransferParticipants?> AdmitParticipantAsync(HttpContext context, Guid clientId, string transferId)
    {
        if (await AdmitAsync(context, clientId) == null) return null;

        var participants = await _transferManager.GetParticipantsAsync(transferId);
        if (participants == null || (participants.SenderId != clientId && participants.ReceiverId != clientId))
        {
            _logger.LogInformation("Request of {ClientId} about transfer {TransferId} refused: {Reason}", clientId, transferId,
                participants == null ? "the hub does not know the transfer" : "the client takes no part in it");
            return null;
        }

        return participants;
    }

    private bool RefuseIfOnlyTheHostOpensTransfers(Guid clientId, string request)
    {
        if (_policy.MayClientOpenTransfers() == AccessVerdict.Allowed) return false;

        _logger.LogWarning("{Request} refused for client {ClientId}: only the host opens transfers", request, clientId);
        return true;
    }

    /// <summary>
    /// The affinity to send the request again with, when the receiver's stream is on another instance.
    /// None when this instance holds it, when affinity is off or unknown for the receiver, or when the
    /// request already carries it: a request that came back here with it would only come back again,
    /// and the handshake says the receiver is not reachable instead.
    /// </summary>
    private AffinityRedirect? Redirect(HttpRequest request, ClientRegistration target)
    {
        if (!_affinityOptions.Enabled
            || string.IsNullOrEmpty(target.AffinityToken)
            || string.IsNullOrEmpty(target.AffinityCookieName)) return null;
        if (_streams.Holds(target.ConnectionId)
            || request.Cookies[target.AffinityCookieName] == target.AffinityToken) return null;

        _logger.LogInformation("Affinity redirect: receiver {TargetClientId} is held by the instance of {CookieName}={ReceiverAffinity}",
            target.ClientId, target.AffinityCookieName, target.AffinityToken);

        return new AffinityRedirect(target.AffinityCookieName, target.AffinityToken);
    }

    private (string Name, string Value)? AffinityCookie(HttpRequest request)
    {
        var cookies = request.Cookies;

        if (!string.IsNullOrEmpty(_affinityOptions.CustomCookieName) &&
            cookies.TryGetValue(_affinityOptions.CustomCookieName, out var customValue))
        {
            return (_affinityOptions.CustomCookieName, customValue);
        }

        foreach (var cookieName in _affinityOptions.KnownCookieNames)
        {
            if (cookies.TryGetValue(cookieName, out var value))
            {
                return (cookieName, value);
            }
        }

        return null;
    }

    /// <summary>
    /// What discovery is allowed to reveal of a registration: identity, groups, disconnection marker,
    /// and optionally the attested subject when configured. Nothing about the hub itself.
    /// </summary>
    private ClientInfo ToClientInfo(ClientRegistration client) => new()
    {
        ClientId = client.ClientId,
        Groups = client.Groups,
        DisconnectedAtUtc = client.DisconnectedAtUtc,
        Subject = _exposeSubjectInDiscovery ? client.Subject : null
    };
}
