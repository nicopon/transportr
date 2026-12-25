using System.Collections.Concurrent;
using System.Diagnostics;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;
using TransportR.Hub.Access;
using TransportR.Hub.Interfaces;
using TransportR.Hub.Models;
using TransportR.Protocol;

namespace TransportR.Hub.Services;

/// <summary>
/// The transfer handshake, driven either by a sender through <c>POST {ClientBase}/{clientId}/transfers</c>
/// or by the host through <see cref="ITransferInitiator"/>.
/// </summary>
/// <remarks>
/// One implementation for both, so that authorization, the order in which the two clients are
/// readied and the cleanup of a handshake that fails halfway cannot drift apart. Every refusal is a
/// <see cref="HubRequestFailedException"/>, whose message and category the control route forwards to
/// a calling client; what that route answers in its own way is a <see cref="SenderOpening"/>.
/// </remarks>
internal class TransferInitiator : ITransferInitiator
{
    /// <summary>
    /// What a client is told when the target of its transfer cannot be had, whichever way: the same
    /// words for a target that is absent, unreachable or out of reach, so that the answer does not tell
    /// a caller which clients exist beyond its own rights. The hub's log says which.
    /// </summary>
    internal const string TargetUnavailable = "The target client is not reachable or not authorized.";

    /// <summary>
    /// What a client is told when a ceiling of <see cref="AccessOptions"/> refuses its transfer: neither
    /// the ceiling nor its count, which the hub's log gives.
    /// </summary>
    internal const string TooManyTransfers = "The client has too many transfers open or being opened.";

    internal const string HubShuttingDown = "The hub is shutting down.";

    internal bool IsDraining => _drainState.IsDraining;

    private readonly ConcurrentDictionary<Guid, int> _handshakesInFlight = new();
    private readonly int? _maxHandshakes;
    private readonly int? _maxOpenTransfers;
    private readonly ClientStreams _streams;
    private readonly IStateStore _stateStore;
    private readonly ITransferManager _transferManager;
    private readonly AccessPolicy _policy;
    private readonly AffinityOptions _affinityOptions;
    private readonly ILogger<TransferInitiator> _logger;
    private readonly TimeProvider _time;
    private readonly HubDrainState _drainState;

    public TransferInitiator(
        ClientStreams streams,
        IStateStore stateStore,
        ITransferManager transferManager,
        AccessPolicy policy,
        IOptions<AffinityOptions> affinityOptions,
        IOptions<AccessOptions> accessOptions,
        ILogger<TransferInitiator> logger,
        TimeProvider timeProvider,
        HubDrainState drainState)
    {
        _maxHandshakes = accessOptions.Value.MaxHandshakesPerClient;
        _maxOpenTransfers = accessOptions.Value.MaxOpenTransfersPerClient;
        _time = timeProvider;
        _drainState = drainState;
        _streams = streams;
        _stateStore = stateStore;
        _transferManager = transferManager;
        _policy = policy;
        _affinityOptions = affinityOptions.Value;
        _logger = logger;
    }

    public async Task<string> InitTransferAsync(
        Guid senderClientId,
        Guid receiverClientId,
        TimeSpan handshakeTimeout,
        CancellationToken cancellationToken = default)
    {
        if (senderClientId == receiverClientId)
        {
            throw new ArgumentException("A transfer needs two distinct clients.", nameof(receiverClientId));
        }

        if (!AcceptsHandshakeTimeout(handshakeTimeout))
        {
            throw new ArgumentOutOfRangeException(
                nameof(handshakeTimeout),
                handshakeTimeout,
                $"The handshake timeout must be from zero to {TransferManager.SessionTtl}.");
        }

        if (_drainState.IsDraining)
        {
            _logger.LogWarning("InitTransfer by host refused: the hub is shutting down");
            throw new HubRequestFailedException(HubRequestFailureCategory.Refused, HubShuttingDown);
        }

        var sender = await _stateStore.GetClientAsync(senderClientId);
        if (sender == null)
        {
            _logger.LogWarning("InitTransfer by host failed: Source {SourceClientId} not found.", senderClientId);
            throw new HubRequestFailedException(HubRequestFailureCategory.Refused, $"Source client {senderClientId} not found.");
        }

        ValidateSource(sender);

        var receiver = await FindTargetAsync(sender, receiverClientId, byHost: true);

        // A sender that asks for a transfer is redirected to its receiver's hub instance. The host
        // has nothing to redirect, and a bridge lives on one instance, so the same condition that would
        // redirect is a refusal here: both clients' streams have to be on this instance.
        if (_affinityOptions.Enabled && !(_streams.Holds(sender.ConnectionId) && _streams.Holds(receiver.ConnectionId)))
        {
            _logger.LogWarning("InitTransfer by host denied: Source {SourceClientId} and Target {TargetClientId} are not both connected to this instance",
                sender.ClientId, receiver.ClientId);
            throw new HubRequestFailedException(HubRequestFailureCategory.Refused, "Source and target clients are not both connected to this hub instance.");
        }

        return await HandshakeAsync(sender, receiver, handshakeTimeout, requestSender: true, cancellationToken)
            ?? throw new HubRequestFailedException(HubRequestFailureCategory.Refused, HubShuttingDown);
    }

    /// <summary>
    /// Opens a transfer <paramref name="source"/> asked for, which the caller has already authenticated.
    /// </summary>
    /// <param name="handshakeTimeout">Within <see cref="AcceptsHandshakeTimeout"/>, which the caller checks.</param>
    /// <param name="cookie">
    /// The value of the cookie of that name on the request, if it has one. The name comes from the target's
    /// registration, so the caller cannot know which one to pass.
    /// </param>
    /// <exception cref="HubRequestFailedException">The transfer is refused; the message is for the client.</exception>
    internal async Task<SenderOpening> OpenForSenderAsync(
        ClientRegistration source,
        Guid targetClientId,
        TimeSpan handshakeTimeout,
        Func<string, string?> cookie,
        CancellationToken cancellationToken)
    {
        if (!TryEnterHandshake(source.ClientId)) return new SenderOpening.TooManyTransfers();

        try
        {
            ValidateSource(source);

            // Asked before the target, so that a refusal says nothing of it, and before anything is written.
            if (!await MayOpenAnotherAsync(source.ClientId)) return new SenderOpening.TooManyTransfers();

            var target = await FindTargetAsync(source, targetClientId, byHost: false);

            if (Redirect(target, cookie) is { } redirect) return new SenderOpening.HeldElsewhere(redirect);

            var transferId = await HandshakeAsync(source, target, handshakeTimeout, requestSender: false, cancellationToken);
            return transferId == null ? new SenderOpening.HubShuttingDown() : new SenderOpening.Opened(transferId);
        }
        finally
        {
            LeaveHandshake(source.ClientId);
        }
    }

    /// <summary>
    /// Whether a handshake may be given this long. The handshake is the caller's to time, within what the
    /// hub keeps a transfer's session for: past that range a timeout would hold the handshake open, a
    /// negative one with no deadline at all, or fail it after the participants were written. One rule for
    /// the client's request and the host's call.
    /// </summary>
    internal static bool AcceptsHandshakeTimeout(TimeSpan timeout) =>
        timeout >= TimeSpan.Zero && timeout <= TransferManager.SessionTtl;

    /// <summary>
    /// Takes one of the places <see cref="AccessOptions.MaxHandshakesPerClient"/> gives the sender on
    /// this instance, for a transfer it opens itself; false when it holds them all. A place taken is
    /// given back by <see cref="LeaveHandshake"/>, in a <c>finally</c>.
    /// </summary>
    private bool TryEnterHandshake(Guid senderId)
    {
        if (_maxHandshakes is not { } ceiling) return true;

        while (true)
        {
            var held = _handshakesInFlight.GetOrAdd(senderId, 0);
            if (held >= ceiling)
            {
                _logger.LogWarning("InitTransfer refused for {ClientId}: {Held} of its handshakes in flight on this instance reach AccessOptions.MaxHandshakesPerClient",
                    senderId, held);
                return false;
            }

            if (_handshakesInFlight.TryUpdate(senderId, held + 1, held)) return true;
        }
    }

    private void LeaveHandshake(Guid senderId)
    {
        if (_maxHandshakes == null) return;

        // The last place given back removes the entry, so that a client that comes and goes leaves none.
        while (_handshakesInFlight.TryGetValue(senderId, out var held))
        {
            var left = held <= 1
                ? _handshakesInFlight.TryRemove(KeyValuePair.Create(senderId, held))
                : _handshakesInFlight.TryUpdate(senderId, held - 1, held);
            if (left) return;
        }
    }

    /// <summary>
    /// Whether the sender holds fewer open transfers it opened itself than
    /// <see cref="AccessOptions.MaxOpenTransfersPerClient"/>, on every instance that shares the store.
    /// </summary>
    private async Task<bool> MayOpenAnotherAsync(Guid senderId)
    {
        if (_maxOpenTransfers is not { } ceiling) return true;

        var open = await _stateStore.CountTransfersOpenedByAsync(senderId);
        if (open < ceiling) return true;

        _logger.LogWarning("InitTransfer refused for {ClientId}: {Open} open transfers it opened reach AccessOptions.MaxOpenTransfersPerClient ({Ceiling})",
            senderId, open, ceiling);
        return false;
    }

    /// <summary>
    /// Refuses a source whose own token or groups let it open no transfer at all. Called before its
    /// target is looked up, so that what it is told says nothing of the target.
    /// </summary>
    private void ValidateSource(ClientRegistration sourceClient)
    {
        var verdict = _policy.Evaluate(sourceClient);
        if (verdict == AccessVerdict.Allowed) return;

        _logger.LogWarning("InitTransfer denied ({Verdict}): Source {SourceClientId} [{SourceGroups}]",
            verdict, sourceClient.ClientId, string.Join(", ", sourceClient.Groups));

        throw new HubRequestFailedException(HubRequestFailureCategory.Refused, verdict == AccessVerdict.TokenExpired
            ? "Source client token has expired. Please reconnect with a fresh token."
            : "Client groups not found.");
    }

    /// <summary>The target's registration, once <paramref name="source"/> is allowed to send to it.</summary>
    private async Task<ClientRegistration> FindTargetAsync(ClientRegistration source, Guid targetClientId, bool byHost)
    {
        var target = await _stateStore.GetClientAsync(targetClientId);
        if (target == null)
        {
            _logger.LogWarning(byHost
                ? "InitTransfer by host failed: Target {TargetClientId} not found."
                : "InitTransfer failed: Target {TargetClientId} not found.", targetClientId);
            throw new HubRequestFailedException(HubRequestFailureCategory.Refused, TargetUnavailable);
        }

        ValidateTransferRequest(source, target);
        return target;
    }

    private void ValidateTransferRequest(ClientRegistration sourceClient, ClientRegistration targetClient)
    {
        if (sourceClient.ClientId == targetClient.ClientId)
        {
            _logger.LogWarning("InitTransfer denied (SelfTransfer): Client {ClientId} cannot transfer to itself", sourceClient.ClientId);
            throw new HubRequestFailedException(HubRequestFailureCategory.Refused, TargetUnavailable);
        }

        var verdict = _policy.Evaluate(sourceClient, targetClient);
        if (verdict == AccessVerdict.Allowed)
        {
            _logger.LogInformation("Transfer authorized: [{SourceGroups}] -> [{TargetGroups}]",
                string.Join(", ", sourceClient.Groups), string.Join(", ", targetClient.Groups));
            return;
        }

        // The source's own faults were told to it by ValidateSource. Whatever is left is the target's,
        // in its token, its groups or the rules between them, and has the one answer for a target out
        // of reach.
        _logger.LogWarning(
            "InitTransfer denied ({Verdict}): Source {SourceClientId} [{SourceGroups}], Target {TargetClientId} [{TargetGroups}]",
            verdict, sourceClient.ClientId, string.Join(", ", sourceClient.Groups),
            targetClient.ClientId, string.Join(", ", targetClient.Groups));

        throw new HubRequestFailedException(HubRequestFailureCategory.Refused, TargetUnavailable);
    }

    /// <summary>
    /// The affinity to send the request again with, when the receiver's stream is on another instance.
    /// None when this instance holds it, when affinity is off or unknown for the receiver, or when the
    /// request already carries it: a request that came back here with it would only come back again,
    /// and the handshake says the receiver is not reachable instead.
    /// </summary>
    private AffinityRedirect? Redirect(ClientRegistration target, Func<string, string?> cookie)
    {
        if (!_affinityOptions.Enabled
            || string.IsNullOrEmpty(target.AffinityToken)
            || string.IsNullOrEmpty(target.AffinityCookieName)) return null;
        if (_streams.Holds(target.ConnectionId)
            || cookie(target.AffinityCookieName) == target.AffinityToken) return null;

        _logger.LogInformation("Affinity redirect: receiver {TargetClientId} is held by the instance of {CookieName}={ReceiverAffinity}",
            target.ClientId, target.AffinityCookieName, target.AffinityToken);

        return new AffinityRedirect(target.AffinityCookieName, target.AffinityToken);
    }

    /// <summary>
    /// Readies the receiver, then, for a transfer the host opens, the sender, and returns the transfer
    /// id once they have accepted; null when the hub is shutting down, which leaves nothing of the transfer.
    /// </summary>
    /// <param name="requestSender">
    /// True when the host opens the transfer: the sender learns of it through a
    /// <see cref="ControlPlane.RequestSend"/> event. False when the sender asked for it: it learns the
    /// id from the answer to its request and starts its session from there.
    /// </param>
    private async Task<string?> HandshakeAsync(
        ClientRegistration sender,
        ClientRegistration receiver,
        TimeSpan handshakeTimeout,
        bool requestSender,
        CancellationToken cancellationToken)
    {
        var transferId = Guid.NewGuid().ToString();

        using var activity = TransportRHubDiagnostics.ActivitySource.StartActivity("transportr.hub.init_transfer");
        activity?.SetTag("transportr.transfer.id", transferId);
        activity?.SetTag("transportr.sender.id", sender.ClientId.ToString("D"));
        activity?.SetTag("transportr.receiver.id", receiver.ClientId.ToString("D"));
        activity?.SetTag("transportr.opener", requestSender ? "host" : "sender");

        try
        {
            if (_drainState.IsDraining)
            {
                _logger.LogWarning("Handshake for {SenderId} -> {ReceiverId} refused: the hub is shutting down",
                    sender.ClientId, receiver.ClientId);
                activity?.SetStatus(ActivityStatusCode.Error, HubShuttingDown);
                return null;
            }

            _logger.LogInformation("Orchestrating Transfer: {TransferId}. Source: {SourceId} -> Target: {TargetId} (opened by {Opener})",
                transferId, sender.ClientId, receiver.ClientId, requestSender ? "the host" : "the sender");

            await _transferManager.RegisterParticipantsAsync(transferId, sender.ClientId, receiver.ClientId, openedBySender: !requestSender);

            // Held through the handshake: a short transfer can be over before its sender has answered, and
            // the manager no longer knows it then.
            var transfer = _transferManager.GetTransfer(transferId);

            using var timeout = new CancellationTokenSource(handshakeTimeout, _time);
            using var cts = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken, timeout.Token);
            try
            {
                CallbackOutcome receiverReady;
                try
                {
                    receiverReady = await _streams.AskAsync(receiver.ConnectionId, ControlPlane.ReadyToReceive,
                        requestId => new ReadyToReceiveEvent(requestId, transferId, sender.ClientId), cts.Token);
                }
                catch (IOException) when (_drainState.IsDraining)
                {
                    // The drain closed the receiver's event stream with the others: the failure is the hub's, not
                    // the target's.
                    _logger.LogWarning("Handshake for {TransferId} given up while its receiver was asked: the hub is shutting down", transferId);
                    await _transferManager.RemoveTransferAsync(transferId);
                    activity?.SetStatus(ActivityStatusCode.Error, HubShuttingDown);
                    return null;
                }
                catch (IOException ex)
                {
                    // The usual cause is a registration that outlived its process: the client is still in
                    // the state store, but no stream of its is open here. Detail stays in the hub log.
                    _logger.LogWarning("Receiver {TargetClientId} unreachable on connection {ConnectionId} for {TransferId}, registration likely stale: {Message}",
                        receiver.ClientId, receiver.ConnectionId, transferId, ex.Message);
                    await _transferManager.RemoveTransferAsync(transferId);
                    throw new HubRequestFailedException(HubRequestFailureCategory.Refused, TargetUnavailable);
                }

                if (receiverReady != CallbackOutcome.Accepted)
                {
                    _logger.LogWarning("Receiver {TargetClientId} answered {Outcome} to {TransferId}.", receiver.ClientId, receiverReady, transferId);
                    await _transferManager.RemoveTransferAsync(transferId);
                    throw new HubRequestFailedException(HubRequestFailureCategory.TargetRefusedOrFailedToPrepare, receiverReady == CallbackOutcome.Refused
                        ? $"Target client {receiver.ClientId} refused the transfer."
                        : $"Target client {receiver.ClientId} failed to prepare for the transfer.");
                }

                if (!requestSender)
                {
                    return UnlessEndedByTheHub(transferId, transfer);
                }

                CallbackOutcome senderReady;
                try
                {
                    senderReady = await _streams.AskAsync(sender.ConnectionId, ControlPlane.RequestSend,
                        requestId => new RequestSendEvent(requestId, transferId, receiver.ClientId), cts.Token);
                }
                catch (Exception ex) when (ex is IOException or OperationCanceledException
                    && transfer is { Completed: true } && !cancellationToken.IsCancellationRequested)
                {
                    // A sender whose stream came to its end was ready, whether or not its answer still comes.
                    senderReady = CallbackOutcome.Accepted;
                }
                catch (IOException ex)
                {
                    _logger.LogWarning("Sender unreachable for {TransferId}, cancelling Receiver: {Message}", transferId, ex.Message);
                    await AbandonAsync(transferId, receiver);
                    throw new HubRequestFailedException(HubRequestFailureCategory.TargetRefusedOrFailedToPrepare, "Source client failed to prepare for the transfer.");
                }

                if (senderReady != CallbackOutcome.Accepted)
                {
                    _logger.LogWarning("Sender {SourceClientId} answered {Outcome} to {TransferId}. Cancelling Receiver.",
                        sender.ClientId, senderReady, transferId);
                    await AbandonAsync(transferId, receiver);
                    throw new HubRequestFailedException(HubRequestFailureCategory.TargetRefusedOrFailedToPrepare, senderReady == CallbackOutcome.Refused
                        ? "Source client refused the transfer."
                        : "Source client failed to prepare for the transfer.");
                }
            }
            catch (OperationCanceledException)
            {
                await AbandonAsync(transferId, receiver);
                if (cancellationToken.IsCancellationRequested) throw;

                _logger.LogWarning("Handshake timed out for Transfer: {TransferId}", transferId);
                throw new HubRequestFailedException(HubRequestFailureCategory.HandshakeTimedOut, $"Handshake timed out after {handshakeTimeout.TotalMilliseconds}ms");
            }

            return UnlessEndedByTheHub(transferId, transfer);
        }
        catch (Exception ex)
        {
            activity?.SetStatus(ActivityStatusCode.Error, ex.Message);
            throw;
        }
    }

    /// <summary>
    /// <paramref name="transferId"/>, unless the hub ended the transfer while its participants were being
    /// asked: a renewal that withdrew a right, the access sweep or the inactivity check can end it
    /// then, and its id would send the caller after a transfer nobody will open again. One its sender has
    /// ended by then was opened like any other.
    /// </summary>
    private string UnlessEndedByTheHub(string transferId, TransferState? transfer)
    {
        // In this order: a transfer completes before the manager lets go of it.
        if (_transferManager.GetTransfer(transferId) != null || transfer is { Completed: true }) return transferId;

        _logger.LogWarning("Transfer {TransferId} was ended during its handshake", transferId);
        throw new HubRequestFailedException(HubRequestFailureCategory.EndedDuringHandshake, "The transfer was ended before its handshake completed.");
    }

    private async Task AbandonAsync(string transferId, ClientRegistration receiver)
    {
        await _transferManager.RemoveTransferAsync(transferId);
        _streams.TrySend(receiver.ConnectionId, ControlPlane.CancelTransfer, new CancelTransferEvent(transferId));
    }
}
