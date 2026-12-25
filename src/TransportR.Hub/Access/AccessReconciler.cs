using Microsoft.Extensions.Logging;
using TransportR.Hub.Diagnostics;
using TransportR.Hub.Interfaces;
using TransportR.Hub.Models;
using TransportR.Hub.Services;

namespace TransportR.Hub.Access;

/// <inheritdoc />
internal sealed class AccessReconciler : IAccessReconciler
{
    private readonly IStateStore _stateStore;
    private readonly ITransferManager _transferManager;
    private readonly ITransferTerminator _terminator;
    private readonly AccessPolicy _policy;
    private readonly ClientStreams _streams;
    private readonly ILogger<AccessReconciler> _logger;

    public AccessReconciler(
        IStateStore stateStore,
        ITransferManager transferManager,
        ITransferTerminator terminator,
        AccessPolicy policy,
        ClientStreams streams,
        ILogger<AccessReconciler> logger)
    {
        _stateStore = stateStore;
        _transferManager = transferManager;
        _terminator = terminator;
        _policy = policy;
        _streams = streams;
        _logger = logger;
    }

    public async Task ReconcileLocalAsync(CancellationToken cancellationToken = default)
    {
        var transfers = _transferManager.GetAllParticipants();
        var ids = new HashSet<Guid>();
        _streams.CopyClientIdsTo(ids);
        foreach (var participants in transfers.Values)
        {
            ids.Add(participants.SenderId);
            ids.Add(participants.ReceiverId);
        }

        if (ids.Count == 0) return;
        cancellationToken.ThrowIfCancellationRequested();

        // Avoid scanning the entire shared store on every sweep: only clients connected to this
        // instance or taking part in its transfers can be closed or ended from here. Lookups run
        // concurrently so a multiplexed store pipelines them into one round trip.
        var orderedIds = new Guid[ids.Count];
        ids.CopyTo(orderedIds);
        var reads = new Task<ClientRegistration?>[orderedIds.Length];
        for (var i = 0; i < orderedIds.Length; i++)
        {
            reads[i] = _stateStore.GetClientAsync(orderedIds[i]);
        }

        var fetched = await Task.WhenAll(reads);
        var known = new Dictionary<Guid, ClientRegistration?>(orderedIds.Length);
        var clients = new List<ClientRegistration>(orderedIds.Length);
        for (var i = 0; i < orderedIds.Length; i++)
        {
            var client = fetched[i];
            known[orderedIds[i]] = client;
            if (client != null) clients.Add(client);
        }

        await ReconcileAsync(clients, transfers, id => LookupAsync(known, id), cancellationToken);
    }

    public async Task ReconcileAsync(Guid clientId, CancellationToken cancellationToken = default)
    {
        var client = await _stateStore.GetClientAsync(clientId);
        if (client == null) return;

        var matching = new List<KeyValuePair<string, TransferParticipants>>();
        foreach (var transfer in _transferManager.GetAllParticipants())
        {
            if (transfer.Value.SenderId == clientId || transfer.Value.ReceiverId == clientId)
            {
                matching.Add(transfer);
            }
        }

        // A renewal comes one client at a time, and reading the whole store for each would make a
        // fleet's renewals cost its size.
        var known = new Dictionary<Guid, ClientRegistration?> { [clientId] = client };
        await ReconcileAsync([client], matching, id => LookupAsync(known, id), cancellationToken);
    }

    // A registration read once per pass, absent ones included.
    private async Task<ClientRegistration?> LookupAsync(Dictionary<Guid, ClientRegistration?> known, Guid id)
    {
        if (!known.TryGetValue(id, out var found))
        {
            known[id] = found = await _stateStore.GetClientAsync(id);
        }

        return found;
    }

    private async Task ReconcileAsync(
        IEnumerable<ClientRegistration> clients,
        IReadOnlyCollection<KeyValuePair<string, TransferParticipants>> transfers,
        Func<Guid, Task<ClientRegistration?>> lookup,
        CancellationToken cancellationToken)
    {
        HashSet<string>? ended = null;

        // Clients first: what a client that lost its right to act has running ends before its
        // connection does, so that the client is told rather than cut.
        foreach (var client in clients)
        {
            var verdict = _policy.Evaluate(client);
            if (verdict == AccessVerdict.Allowed) continue;

            foreach (var (transferId, participants) in transfers)
            {
                if (participants.SenderId != client.ClientId && participants.ReceiverId != client.ClientId) continue;
                if ((ended ??= []).Add(transferId))
                {
                    _logger.LogWarning("Ending transfer {TransferId}: client {ClientId} is {Verdict}", transferId, client.ClientId, verdict);
                    await _terminator.TerminateAsync(transferId, TransferEndReasons.AccessRevoked, cancellationToken);
                }
            }

            if (_streams.TryClose(client.ConnectionId))
            {
                _logger.LogWarning(
                    "Closing the connection of client {ClientId}: {Verdict} (token expiry {Expiry:u}), and no renewal was received",
                    client.ClientId, verdict, client.TokenExpiry);
            }
        }

        foreach (var (transferId, participants) in transfers)
        {
            if (ended != null && ended.Contains(transferId)) continue;

            var sender = await lookup(participants.SenderId);
            var receiver = await lookup(participants.ReceiverId);

            // Evicted since, or on another instance's side of the store: judging nothing here is the
            // inactivity check's to cover.
            if (sender == null || receiver == null) continue;

            AccessVerdict verdict;
            try
            {
                verdict = _policy.Evaluate(sender, receiver);
            }
            catch (Exception ex)
            {
                _logger.LogError(ex, "The flow control service failed on transfer {TransferId}; it is left running", transferId);
                continue;
            }

            if (verdict != AccessVerdict.Allowed)
            {
                _logger.LogWarning("Ending transfer {TransferId}: {Verdict} between its participants", transferId, verdict);
                await _terminator.TerminateAsync(transferId, TransferEndReasons.AccessRevoked, cancellationToken);
            }
        }
    }
}
