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
    private TaskCompletionSource<Stream> _receiverStreamTcs = NewStreamTcs();
    private TaskCompletionSource<Stream> _senderStreamTcs = NewStreamTcs();
    private CancellationTokenSource _senderCts = new();
    private CancellationTokenSource _receiverCts = new();
    private readonly TaskCompletionSource _completionTcs = new(TaskCreationOptions.RunContinuationsAsynchronously);

    private readonly BridgeStateMachine _fsm;
    private readonly TimeProvider _time;
    private readonly ConnectionType _type;

    public string TransferId { get; }
    public string BridgeKey { get; }
    public BridgeState State => _fsm.CurrentState;
    public DateTime LastActivity { get; private set; }

    /// <summary>
    /// The token of the sender's current stream generation. Taken under the bridge lock: a reset
    /// cancels and disposes the running source before installing its replacement, and reading
    /// <c>.Token</c> off a disposed source throws.
    /// </summary>
    public CancellationToken SenderToken
    {
        get { lock (_lock) return _senderCts.Token; }
    }

    /// <summary>
    /// The token of the generation <paramref name="connectionId"/> registered as the sender, already
    /// cancelled when that sender is no longer the current one.
    /// </summary>
    public CancellationToken SenderTokenOf(Guid connectionId)
    {
        lock (_lock)
        {
            return _currentSenderId == connectionId ? _senderCts.Token : new CancellationToken(canceled: true);
        }
    }

    /// <summary>
    /// The token of the receiver's current stream generation. See <see cref="SenderToken"/>.
    /// </summary>
    public CancellationToken ReceiverToken
    {
        get { lock (_lock) return _receiverCts.Token; }
    }

    /// <summary>
    /// The token of the generation <paramref name="connectionId"/> registered as the receiver, already
    /// cancelled when that receiver is no longer the current one. A receiver reads it once its wait is
    /// over, and by then its sender may have left, or another receiver taken its place:
    /// <see cref="ReceiverToken"/> is then the next generation's, which nothing of this one cancels.
    /// </summary>
    public CancellationToken ReceiverTokenOf(Guid connectionId)
    {
        lock (_lock)
        {
            return _currentReceiverId == connectionId ? _receiverCts.Token : new CancellationToken(canceled: true);
        }
    }

    public Task CompletionTask => _completionTcs.Task;

    public ConnectionBridge(string transferId, ConnectionType type, ILogger logger, TimeProvider? timeProvider = null)
    {
        TransferId = transferId;
        BridgeKey = BridgeManager.KeyFor(transferId, type);
        _fsm = new BridgeStateMachine(BridgeKey, logger);
        _time = timeProvider ?? TimeProvider.System;
        _type = type;
        LastActivity = Now;
    }

    private DateTime Now => _time.GetUtcNow().UtcDateTime;

    private Guid _currentReceiverId;
    private Guid _currentSenderId;

    /// <summary>
    /// Register a receiver stream and wait for its sender. Returns false if the bridge is cancelled,
    /// this registration is replaced, or <paramref name="cancellationToken"/> fires first, in which
    /// case the registration is released. A unique <paramref name="connectionId"/> keeps a stale
    /// disconnect from resetting the bridge.
    /// </summary>
    public async Task<bool> RegisterReceiverAsync(Stream receiverOutput, Guid connectionId, CancellationToken cancellationToken = default)
    {
        CancellationTokenSource waitCts;
        Task<Stream> peerTask;
        lock (_lock)
        {
            if (_fsm.IsEnded) return false;

            if (_fsm.ReceiverConnected)
            {
                ResetReceiver();
            }

            _fsm.OnReceiverRegistered();
            _currentReceiverId = connectionId;
            LastActivity = Now;
            _receiverStreamTcs.TrySetResult(receiverOutput);

            waitCts = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken, _receiverCts.Token);
            peerTask = _senderStreamTcs.Task;
        }

        // Wait for sender input to arrive, cancellation, or replacement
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
            return !_fsm.IsEnded && _currentReceiverId == connectionId;
        }
    }

    /// <summary>
    /// Register a sender stream and wait for its receiver. Returns false if the bridge is cancelled,
    /// this registration is replaced, or <paramref name="cancellationToken"/> fires first, in which
    /// case the registration is released. A unique <paramref name="connectionId"/> keeps a stale
    /// disconnect from resetting the bridge.
    /// </summary>
    public async Task<bool> RegisterSenderAsync(Stream senderInput, Guid connectionId, CancellationToken cancellationToken = default)
    {
        CancellationTokenSource waitCts;
        Task<Stream> peerTask;
        lock (_lock)
        {
            if (_fsm.IsEnded) return false;

            if (_fsm.SenderConnected)
            {
                ResetSender();
            }

            _fsm.OnSenderRegistered();
            _currentSenderId = connectionId;
            LastActivity = Now;
            _senderStreamTcs.TrySetResult(senderInput);

            waitCts = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken, _senderCts.Token);
            peerTask = _receiverStreamTcs.Task;
        }

        // Wait for receiver output to arrive, cancellation, or replacement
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
            return !_fsm.IsEnded && _currentSenderId == connectionId;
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

            if (_currentSenderId == connectionId)
            {
                ResetSender();
            }
            else if (_currentReceiverId == connectionId)
            {
                ResetReceiver();
            }
        }
    }

    private void ResetSender()
    {
        // Active is the one state in which the sender's copy holds the receiver's stream.
        var wasFeedingReceiver = _fsm.CurrentState == BridgeState.Active;

        if (_fsm.OnSenderLost())
        {
            LastActivity = Now;
        }

        if (!_senderCts.IsCancellationRequested)
        {
            _senderCts.Cancel();
            _senderCts.Dispose();
        }
        _senderCts = new CancellationTokenSource();

        _senderStreamTcs.TrySetCanceled();
        _senderStreamTcs = NewStreamTcs();

        // A data stream can break inside a chunk, and the hub reads no chunk to tell: the next sender's
        // bytes would be read on the same stream as the rest of it. Cut, the receiver reopens and resumes
        // from the last batch it read whole. Taken under the lock that registers the next sender, so that
        // sender cannot be handed this receiver's stream. A clean end never comes here.
        if (wasFeedingReceiver && _type == ConnectionType.Data)
        {
            ResetReceiver();
        }

        _currentSenderId = Guid.Empty;
    }

    private void ResetReceiver()
    {
        if (_fsm.OnReceiverLost())
        {
            LastActivity = Now;
        }

        if (!_receiverCts.IsCancellationRequested)
        {
            _receiverCts.Cancel();
            _receiverCts.Dispose();
        }
        _receiverCts = new CancellationTokenSource();

        _receiverStreamTcs.TrySetCanceled();
        _receiverStreamTcs = NewStreamTcs();

        // A receiver cut by its sender's loss reports its own end after the fact; by then the generation
        // it would reset is the one a next sender is waiting on.
        _currentReceiverId = Guid.Empty;
    }

    /// <summary>
    /// Cancel the bridge, releasing any waiting tasks.
    /// </summary>
    public void Cancel()
    {
        lock (_lock)
        {
            _fsm.OnCancelled();
            _senderCts.Cancel();
            _receiverCts.Cancel();
            _senderStreamTcs.TrySetCanceled();
            _receiverStreamTcs.TrySetCanceled();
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

    public Task<Stream> WaitForSenderStream() => _senderStreamTcs.Task;
    public Task<Stream> WaitForReceiverStream() => _receiverStreamTcs.Task;

    // Every completion below is signalled with the bridge lock held. Without this flag the waiter's
    // continuation runs inline on the signalling thread, inside that lock, and whatever it does next
    // to the bridge executes in the middle of a registration or a reset.
    private static TaskCompletionSource<Stream> NewStreamTcs() =>
        new(TaskCreationOptions.RunContinuationsAsynchronously);
}
