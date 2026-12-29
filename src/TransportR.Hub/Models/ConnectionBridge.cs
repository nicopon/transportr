using Microsoft.Extensions.Logging;
using TransportR.Hub.Interfaces;
using TransportR.Hub.Services;

namespace TransportR.Hub.Models;

/// <summary>
/// Represents a bridge between sender and receiver streams.
/// A disconnection ends the stream generation of the side that left; its peer stays registered, except
/// the receiver of a data stream, whose generation ends with the sender that was writing to it.
/// The bridge does not reach across to the source: its copy loop has to notice that its destination
/// is gone, by observing <see cref="ReceiverToken"/>, or it keeps writing to a stream nobody reads.
/// </summary>
internal class ConnectionBridge
{
    private readonly object _lock = new();
    private readonly Side _sender;
    private readonly Side _receiver;
    private readonly TaskCompletionSource _completionTcs = new(TaskCreationOptions.RunContinuationsAsynchronously);

    private readonly BridgeStateMachine _fsm;
    private readonly TimeProvider _time;
    private readonly ConnectionType _type;

    public string TransferId { get; }
    public string BridgeKey { get; }
    public BridgeState State => _fsm.CurrentState;
    public DateTime LastActivity { get; private set; }

    /// <summary>True while the stream this bridge writes to is registered.</summary>
    public bool ReceiverConnected => _fsm.ReceiverConnected;

    /// <summary>
    /// The token of the sender's current stream generation. Taken under the bridge lock: a reset
    /// disposes the source it replaces, and reading <c>.Token</c> off a disposed source throws.
    /// </summary>
    public CancellationToken SenderToken
    {
        get { lock (_lock) return _sender.Token; }
    }

    /// <summary>
    /// The token of the generation <paramref name="connectionId"/> registered as the sender, already
    /// cancelled when that sender is no longer the current one.
    /// </summary>
    public CancellationToken SenderTokenOf(Guid connectionId)
    {
        lock (_lock) return _sender.TokenOf(connectionId);
    }

    /// <summary>
    /// The token of the receiver's current stream generation. See <see cref="SenderToken"/>.
    /// </summary>
    public CancellationToken ReceiverToken
    {
        get { lock (_lock) return _receiver.Token; }
    }

    /// <summary>
    /// The token of the generation <paramref name="connectionId"/> registered as the receiver, already
    /// cancelled when that receiver is no longer the current one. A receiver reads it once its wait is
    /// over, and by then its sender may have left, or another receiver taken its place:
    /// <see cref="ReceiverToken"/> is then the next generation's, which nothing of this one cancels.
    /// </summary>
    public CancellationToken ReceiverTokenOf(Guid connectionId)
    {
        lock (_lock) return _receiver.TokenOf(connectionId);
    }

    public Task CompletionTask => _completionTcs.Task;

    public ConnectionBridge(string transferId, ConnectionType type, ILogger logger, TimeProvider? timeProvider = null)
    {
        TransferId = transferId;
        BridgeKey = BridgeManager.KeyFor(transferId, type);
        _fsm = new BridgeStateMachine(BridgeKey, logger);
        _sender = new Side(() => _fsm.SenderConnected, _fsm.OnSenderRegistered, _fsm.OnSenderLost);
        _receiver = new Side(() => _fsm.ReceiverConnected, _fsm.OnReceiverRegistered, _fsm.OnReceiverLost);
        _time = timeProvider ?? TimeProvider.System;
        _type = type;
        LastActivity = Now;
    }

    private DateTime Now => _time.GetUtcNow().UtcDateTime;

    /// <summary>
    /// Registers a stream as the receiver's and waits for its sender. Returns false if the bridge is
    /// cancelled, this registration is replaced, or <paramref name="cancellationToken"/> fires first, in
    /// which case the registration is released. A unique <paramref name="connectionId"/> keeps a stale
    /// disconnect from resetting the bridge.
    /// </summary>
    public Task<bool> RegisterReceiverAsync(Stream receiverOutput, Guid connectionId, CancellationToken cancellationToken = default) =>
        RegisterAsync(_receiver, receiverOutput, connectionId, cancellationToken);

    /// <summary>
    /// Registers a stream as the sender's and waits for its receiver, as <see cref="RegisterReceiverAsync"/> does.
    /// </summary>
    public Task<bool> RegisterSenderAsync(Stream senderInput, Guid connectionId, CancellationToken cancellationToken = default) =>
        RegisterAsync(_sender, senderInput, connectionId, cancellationToken);

    private async Task<bool> RegisterAsync(Side side, Stream stream, Guid connectionId, CancellationToken cancellationToken)
    {
        CancellationTokenSource waitCts;
        Task<Stream> peerTask;
        lock (_lock)
        {
            if (_fsm.IsEnded) return false;

            if (side.IsConnected) Reset(side);
            side.OnRegistered();
            LastActivity = Now;
            side.Take(connectionId, stream);

            waitCts = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken, side.Token);
            peerTask = (side == _sender ? _receiver : _sender).Arrival;
        }

        try
        {
            using (waitCts)
            {
                await peerTask.WaitAsync(waitCts.Token);
            }
        }
        catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
        {
            ReleaseAbandoned(connectionId);
            return false;
        }
        catch (OperationCanceledException)
        {
            return false;
        }

        lock (_lock)
        {
            return !_fsm.IsEnded && side.IsHeldBy(connectionId);
        }
    }

    /// <summary>
    /// Releases a registration whose request went away while it waited for its peer.
    /// </summary>
    /// <remarks>
    /// The peer may never come, and nothing else ends the wait but a cancelled bridge, which for a
    /// bridge nobody completes is the idle timeout. Until then the registration stands for a stream
    /// nobody is on, and an in-memory host keeps the client's own cancelled request open as long.
    /// </remarks>
    private void ReleaseAbandoned(Guid connectionId) => OnDisconnected(connectionId);

    /// <summary>
    /// Called when either side disconnects. Cancels the stream generation of that side and resets it for
    /// reconnection; the peer stays registered on its own generation, unless it is the receiver of a
    /// data stream the sender was writing to.
    /// Only resets if the disconnecting party is the CURRENTLY active one.
    /// </summary>
    public void OnDisconnected(Guid connectionId)
    {
        lock (_lock)
        {
            if (_fsm.IsEnded) return;

            if (_sender.IsHeldBy(connectionId)) Reset(_sender);
            else if (_receiver.IsHeldBy(connectionId)) Reset(_receiver);
        }
    }

    private void Reset(Side side)
    {
        // Active is the one state in which the sender's copy holds the receiver's stream.
        var wasFeedingReceiver = side == _sender && _fsm.CurrentState == BridgeState.Active;

        if (side.OnLost()) LastActivity = Now;
        side.Renew();

        // A data stream can break inside a chunk, and the hub reads no chunk to tell: the next sender's
        // bytes would be read on the same stream as the rest of it. Cut, the receiver reopens and resumes
        // from the last batch it read whole. Taken under the lock that registers the next sender, so that
        // sender cannot be handed this receiver's stream. A clean end never comes here.
        if (wasFeedingReceiver && _type == ConnectionType.Data) Reset(_receiver);
    }

    /// <summary>
    /// Cancel the bridge, releasing any waiting tasks.
    /// </summary>
    public void Cancel()
    {
        lock (_lock)
        {
            _fsm.OnCancelled();
            _sender.Cancel();
            _receiver.Cancel();
            _completionTcs.TrySetCanceled();
        }
    }

    /// <summary>
    /// Signals that the source has finished its stream cleanly, which lets the destination's stream
    /// end.
    /// </summary>
    /// <returns>
    /// True for the first call on a bridge that was not already cancelled. That caller is the one
    /// that saw the transfer end, and the only one to retire it.
    /// </returns>
    public bool Complete()
    {
        lock (_lock)
        {
            if (!_fsm.OnCompleted()) return false;

            _completionTcs.TrySetResult();
            return true;
        }
    }

    public Task<Stream> WaitForSenderStream() => _sender.Arrival;
    public Task<Stream> WaitForReceiverStream() => _receiver.Arrival;

    /// <summary>
    /// One participant's stream generation: who registered it, its stream, and the token its end cancels.
    /// Changed under the bridge's lock only.
    /// </summary>
    private sealed class Side(Func<bool> connected, Func<bool> onRegistered, Func<bool> onLost)
    {
        private CancellationTokenSource _cts = new();
        private TaskCompletionSource<Stream> _arrival = NewStreamTcs();
        private Guid _connectionId;

        public bool IsConnected => connected();
        public void OnRegistered() => onRegistered();
        public bool OnLost() => onLost();

        public CancellationToken Token => _cts.Token;
        public Task<Stream> Arrival => _arrival.Task;

        public bool IsHeldBy(Guid connectionId) => _connectionId == connectionId;

        public CancellationToken TokenOf(Guid connectionId) =>
            IsHeldBy(connectionId) ? Token : new CancellationToken(canceled: true);

        public void Take(Guid connectionId, Stream stream)
        {
            _connectionId = connectionId;
            _arrival.TrySetResult(stream);
        }

        // Not disposed: the hub still reads the token of a bridge that has ended, and a cancelled source
        // holds nothing.
        public void Cancel()
        {
            _cts.Cancel();
            _arrival.TrySetCanceled();
        }

        /// <summary>
        /// Ends this generation, whose stream had arrived, and installs the next, which nobody holds: a
        /// participant reports its own end late, or from inside the cancellation, and the generation it would
        /// then reset is the one a peer may be waiting on.
        /// </summary>
        public void Renew()
        {
            var ended = _cts;
            _cts = new CancellationTokenSource();
            _arrival = NewStreamTcs();
            _connectionId = Guid.Empty;

            ended.Cancel();
            ended.Dispose();
        }

        // Every completion is signalled with the bridge lock held. Without this flag the waiter's
        // continuation runs inline on the signalling thread, inside that lock, and whatever it does next
        // to the bridge executes in the middle of a registration or a reset.
        private static TaskCompletionSource<Stream> NewStreamTcs() =>
            new(TaskCreationOptions.RunContinuationsAsynchronously);
    }
}
