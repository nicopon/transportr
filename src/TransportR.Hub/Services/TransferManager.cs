using System.Collections.Concurrent;
using TransportR.Hub.Interfaces;
using TransportR.Hub.Models;
using TransportR.Protocol;


namespace TransportR.Hub.Services;

/// <summary>
/// Manages active transfers and their statistics.
/// Keeps participants in the injected IStateStore and transfer statistics in memory.
/// </summary>
internal class TransferManager : ITransferManager
{
    /// <summary>
    /// How long a transfer's session lives in the shared store without a keep-alive, and so the
    /// longest a handshake may be given to complete.
    /// </summary>
    public static readonly TimeSpan SessionTtl = ControlPlane.MaxHandshakeTimeout;

    private readonly ConcurrentDictionary<string, TransferState> _transfers = new();

    // Transfers that left _transfers and whose session the store has yet to delete: null while it is asked to,
    // or, once it has failed to, the time by which the session has expired by itself. What is owed here is work
    // to do again and not a state the instances share, so it is not in the store and goes with the process.
    private readonly ConcurrentDictionary<string, DateTime?> _removing = new();

    private readonly IStateStore _stateStore;
    private readonly TimeProvider _time;
    private readonly TimeSpan _sessionTtl = SessionTtl;

    // A transfer's session expiry is pushed back at most this often: its heartbeats and the bytes of
    // its streams arrive far oftener than the store needs telling.
    private static readonly TimeSpan SessionExtensionInterval = TimeSpan.FromSeconds(10);

    public TransferManager(IStateStore stateStore, TimeProvider? timeProvider = null)
    {
        _stateStore = stateStore ?? throw new ArgumentNullException(nameof(stateStore));
        _time = timeProvider ?? TimeProvider.System;
    }

    private DateTime Now => _time.GetUtcNow().UtcDateTime;

    public async Task RegisterParticipantsAsync(string transferId, Guid senderId, Guid receiverId, bool openedBySender = false)
    {
        // Saved first: a session the store refuses fails the handshake before anyone has heard of the
        // transfer, and must leave no state behind for the inactivity sweep to cancel with both clients.
        var now = Now;
        var session = new TransferSession(transferId, senderId, receiverId, now, now.Add(_sessionTtl)) { OpenedBySender = openedBySender };
        await _stateStore.SaveSessionAsync(session).ConfigureAwait(false);

        // Known to the inactivity sweep from the start. The first statistics report comes a heartbeat
        // after the transfer starts, and one that ends or dies sooner would otherwise have no state
        // for the sweep to find.
        _transfers[transferId] = new TransferState(transferId, new TransferParticipants(senderId, receiverId), _time);
    }

    public async Task<TransferParticipants?> GetParticipantsAsync(string transferId)
    {
        if (_transfers.TryGetValue(transferId, out var state))
        {
            return state.Participants;
        }

        // The session that is still in the store is that of a transfer this instance ended: a client told
        // otherwise would reopen its streams for as long as the session is there.
        if (_removing.ContainsKey(transferId)) return null;

        var session = await _stateStore.GetSessionAsync(transferId).ConfigureAwait(false);
        return session == null ? null : new TransferParticipants(session.SenderId, session.ReceiverId);
    }

    public async Task<TransferState?> TrackAsync(string transferId)
    {
        if (_transfers.TryGetValue(transferId, out var state))
        {
            return state;
        }

        var session = await _stateStore.GetSessionAsync(transferId).ConfigureAwait(false);
        if (session == null || _removing.ContainsKey(transferId))
        {
            return null;
        }

        var tracked = _transfers.GetOrAdd(transferId, id =>
            new TransferState(id, new TransferParticipants(session.SenderId, session.ReceiverId), _time) { Adopted = true });

        // A removal that started after the check above has already cleared the entry just added.
        if (_removing.ContainsKey(transferId))
        {
            if (_transfers.TryRemove(new KeyValuePair<string, TransferState>(transferId, tracked)))
            {
                tracked.SignalEnded();
            }
            return null;
        }

        return tracked;
    }

    public async Task UpdateSenderStatsAsync(string transferId, long itemsSent, long acksReceived)
    {
        if (!_transfers.TryGetValue(transferId, out var state)) return;

        state.UpdateSender(itemsSent, acksReceived);
        await ExtendSessionAsync(state).ConfigureAwait(false);
    }

    public async Task UpdateReceiverStatsAsync(string transferId, long itemsReceived, long acksSent)
    {
        if (!_transfers.TryGetValue(transferId, out var state)) return;

        state.UpdateReceiver(itemsReceived, acksSent);
        await ExtendSessionAsync(state).ConfigureAwait(false);
    }

    private async Task ExtendSessionAsync(TransferState state)
    {
        var now = Now;
        if (state.TryClaimSessionExtension(now, SessionExtensionInterval))
        {
            await _stateStore.ExtendSessionExpiryAsync(state.TransferId, now.Add(_sessionTtl)).ConfigureAwait(false);
        }
    }

    public IReadOnlyDictionary<string, TransferParticipants> GetAllParticipants()
    {
        return _transfers.ToDictionary(transfer => transfer.Key, transfer => transfer.Value.Participants);
    }

    public TransferState? GetTransfer(string transferId)
    {
        return _transfers.TryGetValue(transferId, out var state) ? state : null;
    }

    // Completion is cleanup, and that is the design rather than a shortcut: the hub keeps no
    // transfer history to move a finished transfer into, so a success, a timeout and a handshake
    // that failed leave by the same door.
    public async Task<bool> RemoveTransferAsync(string transferId)
    {
        // Until the store has deleted the shared session, a stream reopening here would find it there
        // and bring the transfer back on this instance.
        _removing.TryAdd(transferId, null);
        try
        {
            var removed = _transfers.TryRemove(transferId, out var removedState);
            removedState?.SignalEnded();
            await _stateStore.DeleteSessionAsync(transferId).ConfigureAwait(false);
            _removing.TryRemove(transferId, out _);
            return removed;
        }
        catch
        {
            _removing.TryUpdate(transferId, Now.Add(_sessionTtl), null);
            throw;
        }
    }

    public IReadOnlyCollection<string> OwedRemovals()
    {
        var now = Now;
        var owed = new List<string>();
        foreach (var removal in _removing)
        {
            if (removal.Value is not { } expiresAt) continue;

            if (now < expiresAt) owed.Add(removal.Key);
            else _removing.TryRemove(removal);
        }

        return owed;
    }

    public bool Forget(string transferId)
    {
        var held = _transfers.TryRemove(transferId, out var removedState);
        removedState?.SignalEnded();
        return held;
    }

    public int ActiveCount => _transfers.Count;

    public IEnumerable<TransferState> GetAllTransfers()
    {
        return _transfers.Values;
    }

    public async Task KeepAliveAsync(string transferId)
    {
        if (_transfers.TryGetValue(transferId, out var state))
        {
            state.Touch();
            await ExtendSessionAsync(state).ConfigureAwait(false);
        }
    }
}
