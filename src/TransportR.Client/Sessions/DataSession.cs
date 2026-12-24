using System.Net;
using System.Threading.Channels;
using Microsoft.Extensions.Logging;
using TransportR.Client.Batching;
using TransportR.Client.Internal;
using TransportR.Client.Models;
using TransportR.Client.Protocol;
using TransportR.Client.Services;

namespace TransportR.Client.Sessions;

/// <summary>
/// Encapsulates the state and logic for a single data transfer session.
/// Handles bidirectional HTTP streams, acknowledgements, and reconnection.
/// </summary>
internal class DataSession : IDataSession
{
    // Interval between two Complete signals. Short enough that a lost one costs little, long
    // enough that a draining receiver is not asked again while it is still catching up.
    private const int CompleteRetryMs = 5000;

    // Reopening a stream in the completing phase can fail as fast as it is attempted; without a
    // pause between tries the session loop turns a dead hub into a spin.
    private const int CompletingPhaseRetryMs = 500;

    // Bounds how long DisposeAsync waits for Abort to reach the wire before tearing the streams
    // down anyway. A stream stuck on backpressure must not hang disposal.
    private static readonly TimeSpan AbortWriteTimeout = TimeSpan.FromSeconds(2);

    // Bounds the request that tells the hub when the Abort could not be written.
    private static readonly TimeSpan AbortRequestTimeout = TimeSpan.FromSeconds(2);

    // Bounds a heartbeat, so that one sent to a hub out of reach gives way to the next.
    private static readonly TimeSpan HeartbeatTimeout = TimeSpan.FromSeconds(5);

    // The pause after a probe the hub did not answer starts at the first and doubles with each miss of
    // an episode, so that a hub that stays down is asked a few times a minute and not every other
    // second. The maximum is the longest a hub that comes back waits to be found, and has to stay well
    // below the hub's TransferInactivityTimeoutSeconds, past which it ends a transfer nobody works on.
    private static readonly TimeSpan FirstProbePause = TimeSpan.FromSeconds(2);
    private static readonly TimeSpan MaxProbePause = TimeSpan.FromSeconds(15);

    // The pause after an unexpected error of the session loop, which would otherwise repeat as fast
    // as it fails.
    private static readonly TimeSpan LoopErrorPause = TimeSpan.FromSeconds(1);

    private const string ReleasedBeforeCompletion =
        "The transfer handle was released before the transfer completed; the transfer was abandoned.";

    private const string EndedByHub = "The hub ended the transfer before it completed.";

    /// <summary>Why a transfer failed, as the calls it ends report it.</summary>
    private sealed record Failure(TransferFailureCategory Category, string Message, Exception? Cause = null);

    public string TransferId { get; }
    public Guid SenderId => _parties.SenderId;
    public Guid ReceiverId => _parties.ReceiverId;
    public int BatchSize { get; }
    public string DataUrl { get; }

    public string? Affinity => _affinity;

    private readonly ISessionContext _context;
    private readonly IControlPlane _control;
    private readonly string? _affinity;
    private readonly TransferParties _parties;
    private readonly ISessionConfig _config;
    private readonly TimeProvider _time;

    private readonly CancellationTokenSource _cts;
    private readonly HttpStreamManager _httpStreamManager;
    private readonly BatchProcessor _batchProcessor;
    private readonly ReconnectionHandler _reconnectionHandler;
    private readonly DataSessionStateMachine _fsm;
    private bool _isSender;

    // Set when the session starts, null for a transfer in clear; disposed once its loops have stopped.
    private SessionEncryption? _encryption;

    /// <summary>
    /// Set before the session moves to Failed, by whatever fails it - a peer's Abort, a stream the
    /// hub refuses for good, the acknowledgement timeout - and read from another thread by whatever
    /// call that unblocks (SendAsync, CompleteAsync, WaitForCompletionAsync). Every way into Failed
    /// sets it first, so a call that finds the session Failed finds the cause with it.
    /// </summary>
    private volatile Failure? _failure;

    /// <summary>
    /// Set once this side has put an Abort on its outgoing channel, so that disposal knows to give
    /// it time to reach the wire.
    /// </summary>
    private volatile bool _abortQueued;

    private readonly Task _heartbeatTask;

    // Null until the session starts.
    private volatile Task? _sessionLoop;
    private int _disposed;
    private int _writeSideEndDelivered;

    // Session Statistics
    public DateTime StartedAt { get; }

    // Public properties for GetTransfers()
    public bool IsSender => _isSender;
    public SessionState State => _fsm.CurrentState;
    public bool IsDisposed => Volatile.Read(ref _disposed) != 0;
    public WriteTransport? WriteTransport => _httpStreamManager.WriteTransport;
    public string? WriteTransportFallback => _httpStreamManager.WriteTransportFallback;
    public bool IsEncrypted => _config.Options.EndToEndEncryption is not null;
    public bool UsesPreSharedKey => _config.Options.EndToEndEncryption?.PreSharedKey is not null;

    private bool IsStopped => _fsm.IsStopped;

    private bool IsInCompletingPhase => _fsm.IsCompleting;

    public long ItemsProcessed => IsSender ? _batchProcessor.ItemsSent : _batchProcessor.ItemsReceived;
    public long BytesTransferred => _batchProcessor.PayloadBytes;
    public long AcksReceived => _batchProcessor.AcksReceived;
    public long AcksSent => _batchProcessor.AcksSent;

    /// <param name="affinity">
    /// The cookies that reach the hub instance holding the transfer's bridge, which every request of
    /// the session carries: its streams, its heartbeats, its probe and its abort.
    /// </param>
    /// <param name="parties">The transfer's two clients, as this end holds them.</param>
    /// <param name="batches">
    /// Where the batches of a sending session come from; the session opens it when it starts sending.
    /// </param>
    /// <param name="openSink">
    /// Makes the sink the batches of a receiving session go to; the session asks for it when it
    /// starts receiving.
    /// </param>
    public DataSession(
        ISessionContext context, string transferId, int batchSize, string dataUrl, string? affinity,
        TransferParties parties, IBatchSource batches, Func<IChunkSink> openSink)
    {
        _context = context;
        _control = context;
        _affinity = affinity;
        _parties = parties;
        _config = context; // ISessionContext implements ISessionConfig
        _time = context.Options.TimeProvider;
        StartedAt = _time.GetUtcNow().UtcDateTime;

        TransferId = transferId;
        BatchSize = batchSize;
        DataUrl = dataUrl.TrimEnd('/');

        _cts = new CancellationTokenSource();
        _batchProcessor = new BatchProcessor(context, transferId, batches, openSink);
        _fsm = new DataSessionStateMachine(transferId, context.Logger);

        // Pass segregated interfaces to HttpStreamManager
        _httpStreamManager = new HttpStreamManager(context, context, transferId, dataUrl, affinity); // IStreamTransport, ISessionConfig

        _reconnectionHandler = new ReconnectionHandler(context, transferId, affinity);

        // Hook up events
        _batchProcessor.OnPongReceived += (id) =>
        {
            _reconnectionHandler.HandleStreamPong(id);
        };
        _batchProcessor.OnCompleteReceived += () =>
        {
            // Not Completed yet: the acknowledgement is only queued, and the session has to stay up
            // until the hub has read it.
            _fsm.TransitionTo(SessionState.ReceiverCompleteReceived);
            return Task.CompletedTask;
        };
        _batchProcessor.OnAbortReceived += (reason) =>
        {
            if (RecordFailureAndTransition(TransferFailureCategory.AbandonedByPeer, reason.Describe(), _fsm.OnAborted) is not null)
            {
                _config.Logger.LogWarning(
                    "Received Abort ({Reason}) - transfer failed (Transfer={TransferId})", reason, TransferId);
            }
        };

        _batchProcessor.OnSerializationFailed += (ex) =>
        {
            if (IsStopped) return;

            FailTransfer(TransferFailureCategory.UndecodableOrUnserializableBatch, $"A batch could not be serialized: {ex.Message}", HttpStreamManager.UnwrapPublicCause(ex));

            // The receiver holds every batch up to this one and nothing would tell it the rest is not
            // coming. Abort precedes completing the channel, as on the stall bound.
            AbortPeerAndCloseSenderChannel(AbortReason.SerializationFailed);
        };

        _heartbeatTask = RunHeartbeatLoopAsync(_cts.Token);
    }

    #region Public API

    public Task StartSenderAsync()
    {
        _config.Logger.LogInformation("Starting Sender Session {TransferId}...", TransferId);
        _isSender = true;

        if (_config.Options.MaxInFlightBatches is null
            && _config.Options.ReceiveBufferCapacity is not null
            && _context.TryClaimUnboundedSendWarning())
        {
            _config.Logger.LogWarning(
                "Starting a send without WithMaxInFlightBatches configured: only WithReceiveCapacity is set, so the producer is not throttled by the send window.");
        }

        Encrypt();

        _batchProcessor.StartSenderAsync(_cts.Token);
        _config.Logger.LogInformation("Started serialization worker for {TransferId}", TransferId);

        _fsm.TransitionTo(SessionState.Starting);
        _sessionLoop = RunSessionLoop(_cts.Token);
        return Task.CompletedTask;
    }

    public async Task StartReceiverAsync()
    {
        _config.Logger.LogInformation("Starting Receiver Session {TransferId}...", TransferId);
        _isSender = false;

        if (_config.Options.ReceiveBufferCapacity is null
            && _config.Options.MaxInFlightBatches is not null
            && _context.TryClaimUnboundedReceiveWarning())
        {
            _config.Logger.LogWarning(
                "Starting a receive without WithReceiveCapacity configured: only WithMaxInFlightBatches is set, so the receive buffer is unbounded.");
        }

        Encrypt();

        await _batchProcessor.StartReceiverAsync();

        _fsm.TransitionTo(SessionState.Starting);
        _sessionLoop = RunSessionLoop(_cts.Token);
    }

    /// <summary>
    /// Sets up the session's end-to-end encryption, if the options ask for it, calling the pre-shared key
    /// provider once. A provider that gives no key fails nothing yet: the first stream refuses the
    /// transfer, and tells the peer.
    /// </summary>
    private void Encrypt()
    {
        _encryption = SessionEncryption.Open(_config.Options, IsSender, TransferId, _parties, _config.Logger);
        if (_encryption is not null) _batchProcessor.EncryptWith(_encryption);
    }

    // IsCompletedSuccessfully, not IsCompleted: a call that lost the race against an Abort or a
    // dispose can fault before this is even checked, and that path must still go through
    // WhileAcknowledgingAsync to be translated into TransferFailedException.
    public Task WhileSending(Task send, CancellationToken cancellationToken) =>
        send.IsCompletedSuccessfully ? send : WhileAcknowledgingAsync(send, cancellationToken);

    private int _completeStarted;

    /// <summary>Held by the one <see cref="CompleteAsync"/> running the closing sequence.</summary>
    private int _completeRunning;

    /// <summary>
    /// What a send made once <see cref="CompleteAsync"/> has begun is answered with, or null when the
    /// send may go on. The accumulators are gone, or about to be, and a send they no longer see is
    /// dropped without a word: the caller is told instead. A failed or released session keeps its own
    /// answer, the <see cref="TransferFailedException"/> the send translates to.
    /// </summary>
    public Task? RefusedAsCompleted()
    {
        if (Volatile.Read(ref _completeStarted) == 0
            || _fsm.CurrentState is SessionState.Failed or SessionState.Disposed)
        {
            return null;
        }

        return Task.FromException(new InvalidOperationException("Completion of the transfer has begun: nothing can be sent on it any more."));
    }

    /// <summary>
    /// Waits out a producer parked on a full send window, for as long as the receiver keeps
    /// acknowledging.
    /// </summary>
    /// <remarks>
    /// Only an acknowledgement reopens the window, and a receiver that has gone away sends none: a
    /// consumer that stopped early leaves its producer parked forever. The bound is the one
    /// <see cref="CompleteAsync"/> applies — a peer still acknowledging is still working, however
    /// slowly; one that acknowledged nothing for <c>CompleteStallTimeout</c> is gone.
    /// </remarks>
    private async Task WhileAcknowledgingAsync(Task send, CancellationToken cancellationToken)
    {
        var stallTimeout = _config.Options.CompleteStallTimeout;
        var parkedAt = _time.GetTimestamp();

        while (!send.IsCompleted)
        {
            var silence = AcknowledgementSilence(parkedAt);
            if (silence >= stallTimeout)
            {
                var stalled = $"The send window stayed full: nothing was acknowledged for {silence.TotalSeconds:N0}s.";
                FailOnAcknowledgementStall(stalled);

                // The parked producer unwinds with a cancellation; the failure is reported below.
                try { await send; } catch (OperationCanceledException) { }

                throw new TransferFailedException(TransferId, TransferFailureCategory.AcknowledgementTimedOut, stalled);
            }

            // Wakes when an acknowledgement reopens the window, or when the receiver will have been
            // silent for the whole bound: no moment in between can change the verdict. Not on the
            // caller's token, which the send carries and ends on at its next wait: past its own wait a
            // send goes on reading the caller's buffer, which the caller takes back once this returns.
            await send.WaitAsync(stallTimeout - silence, _time)
                .ConfigureAwait(ConfigureAwaitOptions.SuppressThrowing);
        }

        await AwaitOrTranslateAsync(send, cancellationToken);
    }

    /// <summary>
    /// How long the receiver has acknowledged nothing, counted from <paramref name="sinceTimestamp"/>
    /// (<see cref="TimeProvider.GetTimestamp()"/>) at the earliest. The one clock for both waits that only
    /// an acknowledgement ends, a producer on a full window and <see cref="CompleteAsync"/>.
    /// </summary>
    private TimeSpan AcknowledgementSilence(long sinceTimestamp) =>
        _time.GetElapsedTime(Math.Max(sinceTimestamp, _batchProcessor.LastAckTimestamp));

    /// <summary>
    /// Fails a transfer whose receiver stopped acknowledging, for <paramref name="message"/>, which a
    /// call made after it reports too. The Abort is queued before the channel completes, as
    /// <see cref="AbortPeer"/> requires, and a producer still parked on the window is let go.
    /// </summary>
    private void FailOnAcknowledgementStall(string message)
    {
        RecordFailureAndTransition(
            TransferFailureCategory.AcknowledgementTimedOut,
            message,
            () => _fsm.TransitionTo(SessionState.Failed));
        AbortPeerAndCloseSenderChannel(AbortReason.AcknowledgementTimeout);
        _batchProcessor.AbandonSender();
    }

    /// <summary>
    /// Awaits a producer task, translating what a transfer that has ended does to it - an Abort or
    /// DisposeAsync abandoning the accumulator, which cancels a parked call and closes the queue under
    /// a later one - into <see cref="TransferFailedException"/>. A cancellation the caller's own token
    /// carries is left alone: that one was asked for. So is one while the session has neither failed
    /// nor been released, whose cause nothing here knows.
    /// </summary>
    private async Task AwaitOrTranslateAsync(Task task, CancellationToken callerToken)
    {
        try
        {
            await task;
        }
        catch (OperationCanceledException) when (!callerToken.IsCancellationRequested && HasFailedOrBeenReleased)
        {
            throw FailureOfStoppedSession();
        }
        catch (Exception ex) when (ex is ChannelClosedException or ObjectDisposedException && HasFailedOrBeenReleased)
        {
            throw FailureOfStoppedSession();
        }
    }

    private bool HasFailedOrBeenReleased => _fsm.CurrentState is SessionState.Failed or SessionState.Disposed;

    /// <summary>
    /// What a call reports once it finds the session Failed or Disposed, and only then: the cause
    /// recorded on the way into Failed, or the release of a session that had reached no outcome. The
    /// state decides: a cause recorded by a failure that lost its race to the release is not what
    /// stopped the session.
    /// </summary>
    private TransferFailedException FailureOfStoppedSession()
    {
        if (_fsm.CurrentState == SessionState.Disposed)
        {
            return new TransferFailedException(TransferId, TransferFailureCategory.HandleReleased, ReleasedBeforeCompletion);
        }

        var failure = _failure!;
        return new TransferFailedException(TransferId, failure.Category, failure.Message, failure.Cause);
    }

    public async Task CompleteAsync(CancellationToken cancellationToken = default)
    {
        // Claimed before the state is read: only the holder of the claim completes a sender's session,
        // so the closing sequence never starts on a transfer another call has just completed.
        var claimed = Interlocked.CompareExchange(ref _completeRunning, 1, 0) == 0;
        try
        {
            // A settled transfer answers every call, whatever its token and whoever else is waiting:
            // one that arrived stays arrived, released since or not.
            if (_fsm.CurrentState == SessionState.Completed) return;

            // Draining an accumulator already given up would raise an error the caller can do
            // nothing with.
            if (HasFailedOrBeenReleased) throw FailureOfStoppedSession();

            if (!claimed)
            {
                throw new InvalidOperationException("CompleteAsync is already waiting on this transfer.");
            }

            await RunCompletionAsync(cancellationToken);
        }
        finally
        {
            if (claimed) Volatile.Write(ref _completeRunning, 0);
        }
    }

    private async Task RunCompletionAsync(CancellationToken cancellationToken)
    {
        Volatile.Write(ref _completeStarted, 1);

        // The partial batch handed off here takes a slot like any other, so a full window parks this
        // call as it parks SendAsync, and under the same bound.
        await WhileAcknowledgingAsync(_batchProcessor.CompleteSenderAsync(cancellationToken), cancellationToken);

        // Complete is signed with the keys a Pong gives, which neither an empty transfer nor a handshake
        // that timed out has waited for. Under the same bound: a confirmed Pong is the first acknowledgement.
        await WhileAcknowledgingAsync(_batchProcessor.WaitForKeysAsync(cancellationToken), cancellationToken);

        // Complete goes out with batches still in flight rather than after them: the receiver refuses
        // it while one is missing, and the loop below sends it again until the tail is in.
        if (_batchProcessor.PendingBatches > 0)
        {
            _config.Logger.LogInformation("CompleteAsync entered with {Pending} pending batches. Proceeding to SendComplete to flush...", _batchProcessor.PendingBatches);
        }

        // Send Complete and wait for CompleteAck (with retry)
        _config.Logger.LogInformation("Sending Complete message (Transfer={TransferId})", TransferId);

        var stallTimeout = _config.Options.CompleteStallTimeout;
        var retryInterval = TimeSpan.FromMilliseconds(Math.Min(CompleteRetryMs, stallTimeout.TotalMilliseconds));

        // The receiver refuses Complete while batches are still missing, so re-sending it is how the
        // tail of a transfer drains and a retry on its own says nothing is wrong. What bounds the
        // loop is therefore the acknowledgements, not the number of attempts: a peer still
        // acknowledging is still working, one that has gone away stops sending them.
        var startedAt = _time.GetTimestamp();

        while (!IsStopped)
        {
            cancellationToken.ThrowIfCancellationRequested();

            // The session can stop between the test above and this write, which then meets a closed channel.
            await AwaitOrTranslateAsync(_batchProcessor.SendCompleteSignalAsync(), cancellationToken);

            // Wait for CompleteAck
            var ackTask = _batchProcessor.WaitForCompleteAckAsync(cancellationToken);
            var delayTask = Task.Delay(retryInterval, _time, cancellationToken);

            var finished = await Task.WhenAny(ackTask, delayTask, _fsm.Stopped);

            // Both tasks carry the caller's token, so cancelling completes them rather than leaving
            // them pending: without this, a cancelled wait reads as an acknowledgement and reports
            // a transfer that never finished as Completed.
            cancellationToken.ThrowIfCancellationRequested();

            if (finished == ackTask && ackTask.IsCompletedSuccessfully)
            {
                _config.Logger.LogInformation("CompleteAck received - transfer complete (Transfer={TransferId})", TransferId);
                _fsm.TransitionTo(SessionState.Completed);

                // Allow WriteLoop to exit. On a stream reopened after a cut it may be waiting for a Pong, which a
                // receiver that has finished never sends. Let go only now: it reads the state to know why.
                _batchProcessor.CompleteSenderChannel();
                _reconnectionHandler.AbandonHandshake();

                // The hub learns the transfer is over from the end of the data stream, which the
                // completed channel above lets the write loop produce.
                return;
            }

            // The session stopped under the wait (the hub ended the transfer, the peer aborted): what
            // follows the loop says why, and a retry of Complete would be sent to nobody.
            if (IsStopped) break;

            var silence = AcknowledgementSilence(startedAt);
            if (silence >= stallTimeout)
            {
                var stalled = $"Transfer did not complete: nothing was acknowledged for {silence.TotalSeconds:N0}s.";
                FailOnAcknowledgementStall(stalled);
                throw new TransferFailedException(TransferId, TransferFailureCategory.AcknowledgementTimedOut, stalled);
            }

            if (silence < retryInterval)
            {
                _config.Logger.LogInformation(
                    "Complete not acknowledged yet, {Unacked} batches still in flight - retrying (Transfer={TransferId})",
                    _batchProcessor.UnackedCount, TransferId);
            }
            else
            {
                _config.Logger.LogWarning(
                    "Complete not acknowledged and nothing acknowledged for {Stalled:N0}s (Transfer={TransferId})",
                    silence.TotalSeconds, TransferId);
            }
        }

        // Only reachable when something else stopped the session under us, which a sender's session
        // only completes in the loop above: it failed or was released.
        throw FailureOfStoppedSession();
    }

    public void TriggerReconnect()
    {
        _config.Logger.LogInformation("TriggerReconnect called externally.");

        if (_fsm.CurrentState == SessionState.Streaming)
        {
            _fsm.TransitionTo(SessionState.Reconnecting);
            // Cancel streams to break the loop
            _httpStreamManager.CancelStreams();
        }
        else if (IsInCompletingPhase)
        {
            _config.Logger.LogInformation("The control stream was lost while in completing phase. Cancelling streams to force verification.");
            // Do NOT transition to Reconnecting (preserve completing state logic)
            _httpStreamManager.CancelStreams();
        }
    }

    public async Task WaitForCompletionAsync(CancellationToken cancellationToken)
    {
        // Both roles wait for the domino to close the session. Having accepted Complete is not
        // enough for a receiver: its acknowledgement is queued at that point, and a queued chunk is
        // not a delivered one — the stream carrying it can fail, and the resend that follows needs
        // the session the caller is about to release. What says the acknowledgement arrived is the
        // hub ending this session's streams, which is the terminal state itself.
        await Task.WhenAny(_fsm.Completing, _fsm.Stopped).WaitAsync(cancellationToken);

        if (!IsStopped)
        {
            // Only the ending is bounded, never the transfer: before the completing phase the
            // peer is still working and the caller's token is the only clock that applies.
            try
            {
                await _fsm.Stopped.WaitAsync(_config.Options.CompleteStallTimeout, _time, cancellationToken);
            }
            catch (TimeoutException ex)
            {
                throw new TransferFailedException(
                    TransferId,
                    TransferFailureCategory.AcknowledgementTimedOut,
                    "All data was received, but the transfer never finished closing; the sender cannot know it completed.",
                    ex);
            }
        }

        if (HasFailedOrBeenReleased)
        {
            throw FailureOfStoppedSession();
        }
    }

    /// <summary>
    /// Fails a transfer this side cannot finish and releases whoever is parked on it. Failing the
    /// state alone leaves them waiting: nothing else wakes a consumer on an empty buffer or a producer
    /// on a full window, and the contract has the consumer ask for the outcome only after the
    /// enumeration ends.
    /// </summary>
    private void FailTransfer(TransferFailureCategory category, string reason, Exception? cause = null)
    {
        if (RecordFailureAndTransition(category, reason, () => _fsm.TransitionTo(SessionState.Failed), cause) is { } failure)
        {
            _batchProcessor.Fail(failure.Category, failure.Message, failure.Cause);
        }
    }

    private Failure? RecordFailureAndTransition(TransferFailureCategory category, string reason, Func<bool> transition, Exception? cause = null)
    {
        // A session that already stopped keeps the reason it stopped for. The reason is set before the
        // state moves: whoever polls the state, or is woken by it, reads the reason next.
        if (IsStopped) return null;

        var failure = _failure ??= new Failure(category, reason, cause);
        return transition() ? failure : null;
    }

    private void AbortPeerAndCloseSenderChannel(AbortReason reason)
    {
        AbortPeer(reason);
        _batchProcessor.CompleteSenderChannel();
    }

    /// <summary>
    /// Tells the peer this side is giving up. Must precede completing the send channel: the write
    /// loop ends the data stream cleanly when the channel completes, and a clean end with nothing
    /// before it is what the hub relays as a finished transfer.
    /// </summary>
    private void AbortPeer(AbortReason reason)
    {
        _batchProcessor.EnqueueAbort(reason);
        _abortQueued = true;
    }

    public async Task EndByHubAsync()
    {
        if (RecordFailureAndTransition(TransferFailureCategory.EndedByHub, EndedByHub, _fsm.OnEndedByHub) is { } failure)
        {
            _batchProcessor.Fail(failure.Category, failure.Message);
        }

        // Failed, the session is past OnReleased: nothing is queued to the peer, which the hub told itself.
        await DisposeAsync();
    }

    public async ValueTask DisposeAsync()
    {
        // Releasing twice is the documented pattern meeting a defensive call, not a caller error,
        // and the second Cancel() on a disposed source would throw.
        if (Interlocked.Exchange(ref _disposed, 1) != 0) return;

        // Releasing a session that has not stopped abandons its transfer. CompleteAsync and
        // WaitForCompletionAsync say so to whoever waits; nobody has to be waiting, so it is said
        // here too.
        if (_fsm.OnReleased())
        {
            _config.Logger.LogWarning(
                "Session released before the transfer ended - transfer abandoned (Transfer={TransferId})",
                TransferId);

            AbortPeer(AbortReason.ReleasedBeforeCompletion);
        }

        // Best-effort: give the peer a reason to fail on instead of a silence it can only read as a
        // stall. Bounded because a stream stuck on backpressure must not hang disposal, and
        // DisposeAsync never throws. Waits on the end of the write direction, which the hub
        // answers once it has relayed what came before and closed the stream: cancelling the
        // streams sooner can leave the Abort unsent, and turns the clean close into a rupture the
        // hub waits out.
        //
        // A session that completed waits too. CompleteAsync returns on the acknowledgement, and the
        // clean end of the data stream, which is how the hub learns the transfer is over and forgets
        // it, only starts then; a release straight after loses that race most of the time on a
        // loaded machine.
        if (_abortQueued || _fsm.CurrentState == SessionState.Completed)
        {
            await DeliverWriteSideEndAsync();
        }

        // A receiver completes when the hub has read its acknowledgement, which the sender may not have
        // read yet. The hub ends the receiver's data GET once the sender's data stream has ended cleanly,
        // and a GET cut before that takes that stream down with it: the sender then loses the
        // acknowledgement with its streams. The session loop reads that GET to its end, and sends the
        // acknowledgement again if the sender lost it (ConfirmAcknowledgementAsync).
        if (!IsSender && _fsm.CurrentState == SessionState.Completed && _sessionLoop is { } confirming)
        {
            try
            {
                await confirming.WaitAsync(HttpStreamManager.ReadSideEndTimeout, _time);
            }
            catch (TimeoutException)
            {
                _config.Logger.LogDebug("The hub had not ended the data stream of Transfer={TransferId} when it was released", TransferId);
            }
        }

        _reconnectionHandler.Dispose();

        // The loops stop before what they handle is released: a read loop processes acknowledgements
        // and a write loop writes batches, both of which the release frees. The session's token goes
        // first because every attempt's is linked to it. The session loop stops before the streams are
        // released, since until then it may open another attempt.
        _cts.Cancel();
        try { await _heartbeatTask; } catch (OperationCanceledException) { }
        if (_sessionLoop is { } sessionLoop)
        {
            try { await sessionLoop; } catch (OperationCanceledException) { }
        }
        await _httpStreamManager.DisposeAsync();
        await _batchProcessor.DisposeAsync();

        _cts.Dispose();
        _encryption?.Dispose();
        _control.RemoveSession(TransferId);
    }

    private Task DeliverAbortAsync(AbortReason reason)
    {
        AbortPeer(reason);
        return DeliverWriteSideEndAsync();
    }

    /// <summary>
    /// Waits, bounded, for the end of the write direction to be answered, and falls back on the hub's abort
    /// route when an Abort is queued and that end does not confirm it. Runs once: the read loop calls it
    /// before failing on a batch it cannot decode, and the release that follows has nothing to add.
    /// </summary>
    private async Task DeliverWriteSideEndAsync()
    {
        if (Interlocked.Exchange(ref _writeSideEndDelivered, 1) != 0) return;

        var abortUnconfirmed = false;
        try
        {
            if (_httpStreamManager.WriteTask is { } writeTask)
            {
                abortUnconfirmed = !await WriteSideEndConfirmedAsync(writeTask).WaitAsync(AbortWriteTimeout, _time);
            }
        }
        catch (Exception ex)
        {
            abortUnconfirmed = true;
            _config.Logger.LogDebug(ex, "Could not confirm Abort was written for Transfer={TransferId}", TransferId);
        }

        // An Abort queued behind data nobody reads cannot overtake it, and cancelling the stream
        // afterwards then looks to the hub like a cut it should wait out. Only a request of its own
        // gets through a stream that is full, so the hub is told that way.
        if (abortUnconfirmed && _abortQueued)
        {
            await _httpStreamManager.RequestAbortAsync(AbortRequestTimeout);
        }
    }

    /// <summary>
    /// The end of the write direction, and for a completed sender whose end was lost, that of the stream the
    /// session loop opens again to end it (<see cref="ConfirmDataStreamEndAsync"/>).
    /// </summary>
    private async Task<bool> WriteSideEndConfirmedAsync(Task<HttpStreamManager.StreamResult> writeTask)
    {
        if (EndConfirmed(await writeTask)) return true;

        if (IsSender && _fsm.CurrentState == SessionState.Completed && _sessionLoop is { } sessionLoop)
        {
            await sessionLoop;
        }

        return false;
    }

    /// <summary>
    /// Whether the write direction's end leaves this side nothing more to tell the hub: the end was
    /// answered, which means the hub relayed the stream to its end, an Abort it carried included, or the
    /// hub refused the stream for good, which means it has no such transfer. A cut or a cancelled write
    /// says neither.
    /// </summary>
    private static bool EndConfirmed(HttpStreamManager.StreamResult written) =>
        written.Outcome is StreamOutcome.Ended or StreamOutcome.Gone or StreamOutcome.Fatal;

    #endregion

    #region Streams Management

    private async Task RunSessionLoop(CancellationToken token)
    {
        _config.Logger.LogInformation("Session Loop {TransferId} Starting. IsSender={IsSender}", TransferId, IsSender);

        var pumps = new StreamPumps(
            TransferId, IsSender, _config, _batchProcessor, _reconnectionHandler, _fsm, _encryption,
            RefuseUnkeyedTransfer, DeliverAbortAsync, token);
        var missedProbes = 0;
        var reopenPace = new ReopenPace();
        while (!token.IsCancellationRequested && !IsStopped)
        {
            try
            {
                var state = _fsm.CurrentState;
                // A probe the hub answers ends the episode, and so does any other way out of Reconnecting.
                if (state != SessionState.Reconnecting) missedProbes = 0;

                switch (state)
                {
                    case SessionState.Starting:
                    case SessionState.Streaming:
                        _fsm.TransitionTo(SessionState.Streaming);
                        var openedAt = _time.GetTimestamp();
                        await RunStreamsUntilOneEndsAsync(pumps, token);
                        if (_fsm.CurrentState == SessionState.Reconnecting)
                        {
                            // Ahead of the probe, whose answer has to be fresh when the streams reopen.
                            var ceiling = reopenPace.CeilingAfterLoss(_batchProcessor.BatchesAdvanced, _time.GetElapsedTime(openedAt));
                            await Task.Delay(Backoff.Jittered(ceiling), _time, token);
                        }
                        break;

                    case SessionState.Reconnecting:
                        // Execute Handshake
                        var online = await _reconnectionHandler.ProbeConnectivityAsync(token);
                        if (online)
                        {
                            // The hub answers. The handshake rides the new data stream rather
                            // than the control plane, so there is nothing to do here but arm it
                            // and let Streaming open that stream. A receiver that accepted Complete
                            // in the meantime stays closing, and reopens its streams from there.
                            _reconnectionHandler.PrepareForHandshake();
                            _fsm.TransitionTo(SessionState.Streaming);
                        }
                        else
                        {
                            missedProbes++;
                            await Task.Delay(Backoff.Jittered(Backoff.Ceiling(FirstProbePause, MaxProbePause, missedProbes)), _time, token);
                        }
                        break;

                    case SessionState.ReceiverCompleteReceived:
                        // The closing phase is not a resting place: what ends a transfer is the
                        // hub reading the acknowledgement, so the streams have to stay open until
                        // it does. A receiver whose control stream failed just after it accepted
                        // Complete would otherwise sit on an acknowledgement it never re-sends, and
                        // its sender retry a transfer that was in fact delivered.
                        await RunStreamsUntilOneEndsAsync(pumps, token);
                        break;

                    default:
                        // Idle, which the session leaves before this loop starts: there is nothing
                        // to run, and waiting beats spinning.
                        await _fsm.Stopped.WaitAsync(token);
                        break;
                }
            }
            catch (OperationCanceledException) when (token.IsCancellationRequested)
            {
                // DisposeAsync cancels the loop's own token last: that is the loop ending, not failing.
            }
            catch (Exception ex)
            {
                _config.Logger.LogError(ex, "Session Loop Error");
                await Task.Delay(Backoff.Jittered(LoopErrorPause), _time, token);
            }
        }

        if (_fsm.CurrentState == SessionState.Completed)
        {
            await (IsSender ? ConfirmDataStreamEndAsync(token) : ConfirmAcknowledgementAsync(token));
        }

        _config.Logger.LogInformation("Session Loop ENDED. FinalState={State}", _fsm.CurrentState);
    }

    /// <summary>
    /// Sees the end of a completed sender's data stream through. Only that end tells the hub that the
    /// transfer is over, and a receiver whose own streams were cut before it learned that its
    /// acknowledgement was read has nothing else to close on. A cut that takes the end with it is therefore
    /// answered by opening the stream again, empty, for as long as such a receiver waits.
    /// </summary>
    private async Task ConfirmDataStreamEndAsync(CancellationToken token)
    {
        if (_httpStreamManager.WriteTask is not { } writeTask) return;

        try
        {
            using var bound = new LinkedTimeout(_config.Options.CompleteStallTimeout, _time, token);
            var ended = await writeTask.WaitAsync(bound.Token);
            var pace = new ReopenPace();
            while (!EndConfirmed(ended))
            {
                await Task.Delay(Backoff.Jittered(pace.CeilingAfterLoss(0, TimeSpan.Zero)), _time, bound.Token);
                _config.Logger.LogInformation("The end of the data stream was not confirmed ({Error}): opening it again to end it (Transfer={TransferId})", ended.ErrorMessage, TransferId);
                ended = await _httpStreamManager.EndDataStreamAsync(bound.Token);
            }
        }
        catch (OperationCanceledException)
        {
            if (!token.IsCancellationRequested)
            {
                _config.Logger.LogWarning("The hub never confirmed the end of the data stream: the receiver may report the transfer as unfinished (Transfer={TransferId})", TransferId);
            }
        }
        catch (Exception ex)
        {
            // Left to rise, it would come out of the release, which awaits this loop.
            _config.Logger.LogWarning(ex, "The data stream could not be ended (Transfer={TransferId})", TransferId);
        }
    }

    /// <summary>
    /// Sees a completed receiver's acknowledgement through to the sender. The hub having read it is not the
    /// sender having read it: a sender that replaces its streams in between loses it, and has only this end
    /// to ask again. The hub ends the data GET in both cases, a cut and the end of the transfer, so the
    /// receiver opens it once more: a transfer the hub has retired is over, and one it still holds is sent
    /// the acknowledgement again.
    /// </summary>
    private async Task ConfirmAcknowledgementAsync(CancellationToken token)
    {
        if (_httpStreamManager.ReadTask is not { } readTask) return;

        try
        {
            using var bound = new LinkedTimeout(_config.Options.CompleteStallTimeout, _time, token);
            var ended = await readTask.WaitAsync(bound.Token);
            var pace = new ReopenPace();
            while (ended.Outcome is not (StreamOutcome.Gone or StreamOutcome.Fatal))
            {
                await Task.Delay(Backoff.Jittered(pace.CeilingAfterLoss(0, TimeSpan.Zero)), _time, bound.Token);
                ended = await _httpStreamManager.AcknowledgeAgainAsync(
                    (stream, writeToken) =>
                    {
                        _config.Logger.LogInformation(
                            "The hub still holds the completed transfer: acknowledging it again (Transfer={TransferId})", TransferId);
                        return _batchProcessor.WriteCompleteAckAsync(stream, writeToken);
                    },
                    bound.Token);
            }
        }
        catch (OperationCanceledException)
        {
            if (!token.IsCancellationRequested)
            {
                _config.Logger.LogWarning(
                    "The hub never confirmed the end of the transfer: the sender may report it as unfinished (Transfer={TransferId})",
                    TransferId);
            }
        }
        catch (Exception ex)
        {
            // Left to rise, it would come out of the release, which awaits this loop.
            _config.Logger.LogWarning(ex, "The end of the transfer could not be confirmed (Transfer={TransferId})", TransferId);
        }
    }

    /// <summary>
    /// Opens the session's streams and waits for the first of them to end, translating that
    /// outcome into the next state. Returns as soon as one stream is done; the caller's loop
    /// decides whether to open them again.
    /// </summary>
    private async Task RunStreamsUntilOneEndsAsync(StreamPumps pumps, CancellationToken token)
    {
        _httpStreamManager.StartStreams(IsSender, pumps.WriteLoop, pumps.ReadLoop, token);

        // Wait for ANY stream to finish (returns on failure or completion)
        // If one fails, HttpStreamManager returns result of failing task.
        var senderTask = _httpStreamManager.SenderTask;
        var receiverTask = _httpStreamManager.ReceiverTask;

        var activeTasks = new List<Task<HttpStreamManager.StreamResult>>();
        if (senderTask != null) activeTasks.Add(senderTask);
        if (receiverTask != null) activeTasks.Add(receiverTask);

        if (activeTasks.Count > 0)
        {
            // A receiver's closing phase ends with its control stream, answered once the hub has read the
            // acknowledgement. Its data GET is read on until the hub ends it, after the sender's data
            // stream, so the attempt as a whole ends a step later than the transfer does.
            if (receiverTask != null && _httpStreamManager.WriteTask is { } writeTask
                && await Task.WhenAny(receiverTask, writeTask) == writeTask
                && writeTask.Result.Outcome == StreamOutcome.Ended
                && IsInCompletingPhase)
            {
                _config.Logger.LogInformation("Control stream ended while in completing phase: the hub read the acknowledgement. Transfer confirmed Completed.");
                _fsm.TransitionTo(SessionState.Completed);
                return;
            }

            // A completed sender has nothing left to read. The attempt itself ends later on a refusal, once
            // the control stream has had time to deliver what the hub had relayed, and that time would come
            // off the release's.
            if (senderTask != null && _httpStreamManager.WriteTask is { } dataTask
                && await Task.WhenAny(senderTask, dataTask) == dataTask
                && _fsm.CurrentState == SessionState.Completed)
            {
                return;
            }

            var finished = await Task.WhenAny(activeTasks);
            var result = await finished;

            if (result.Outcome == StreamOutcome.Retryable)
            {
                _config.Logger.LogWarning("Stream failed (Retryable): {Error}. Transitioning to Reconnecting.", result.ErrorMessage);
                if (!IsInCompletingPhase)
                {
                    _fsm.OnStreamsLost();
                }
                else
                {
                    _config.Logger.LogInformation("Retrying stream connection while in completing phase.");
                    await Task.Delay(TimeSpan.FromMilliseconds(CompletingPhaseRetryMs), _time, token);
                }
            }
            else if (result.Outcome == StreamOutcome.Gone && IsInCompletingPhase)
            {
                // The hub forgets a transfer when the sender's data stream ends cleanly, which comes after
                // the acknowledgement: a stream reopened in the closing phase that finds the transfer
                // gone has found it finished.
                _config.Logger.LogInformation("Transfer Gone (404) received while in completing phase. Transfer confirmed Completed.");
                _fsm.TransitionTo(SessionState.Completed);
            }
            else if (!result.IsSuccess)
            {
                _config.Logger.LogError("Stream failed (Fatal): {Error}. Sessions FAILED.", result.ErrorMessage);

                // Outside the closing phase a Gone is the hub refusing the transfer's streams, which it
                // answers alike for a transfer it ended or lost and for a client it no longer admits.
                FailTransfer(
                    result.Outcome == StreamOutcome.Gone ? TransferFailureCategory.EndedByHub : result.Failure,
                    $"The data stream failed permanently: {result.ErrorMessage}",
                    result.Cause);
            }
            else
            {
                // A graceful close means only that the stream ended, not that
                // the transfer did: HttpStreamManager reports success whenever a
                // read or write loop finishes without throwing, and a dropped
                // connection can end one that way. What the two cases are told
                // apart by is the phase, below — in the completing phase the
                // close is the expected end, outside it the peer went away and
                // we reconnect. A 404 does not arrive here at all; it is fatal
                // and handled in the branch above.
                _config.Logger.LogInformation("Stream finished successfully. Re-evaluating state.");

                // Already Completed means the domino sequence finished before
                // this stream unwound; there is nothing left to decide.
                if (_fsm.CurrentState != SessionState.Completed)
                {
                    if (IsInCompletingPhase && result.Outcome == StreamOutcome.Cancelled)
                    {
                        // The session cut them itself (TriggerReconnect): nothing says the hub has read
                        // the acknowledgement, which the streams opened next carry again.
                        _config.Logger.LogInformation("Streams replaced while in completing phase. Opening them again.");
                    }
                    else if (IsInCompletingPhase)
                    {
                        _config.Logger.LogInformation("Stream finished while in completing phase (Domino effect). Transfer confirmed Completed.");
                        _fsm.TransitionTo(SessionState.Completed);
                    }
                    else
                    {
                        _fsm.OnStreamsLost();
                    }
                }
            }
        }
    }

    /// <summary>
    /// Fails a transfer this end has no key for, and queues the Abort the write loop then writes, alone:
    /// the peer learns of it as a peer that gave up.
    /// </summary>
    private void RefuseUnkeyedTransfer()
    {
        if (IsStopped) return;

        FailTransfer(TransferFailureCategory.EndToEndEncryptionFailed, SessionEncryption.NoKey);
        AbortPeer(AbortReason.VerificationFailed);
    }

    #endregion

    #region Heartbeat

    private async Task RunHeartbeatLoopAsync(CancellationToken token)
    {
        using var timer = new PeriodicTimer(_config.Options.HeartbeatInterval, _time);
        try
        {
            while (await timer.WaitForNextTickAsync(token))
            {
                // A heartbeat counts as activity at the hub and renews the transfer's shared session. A session
                // that has stopped, or a receiver that only waits for its acknowledgement to be read, has no
                // activity left to claim, and claiming it would keep alive a transfer whose peer is gone.
                if (IsStopped || IsInCompletingPhase)
                {
                    return;
                }

                try
                {
                    using var timeout = new LinkedTimeout(HeartbeatTimeout, _time, token);

                    var (items, acks) = IsSender
                        ? (_batchProcessor.ItemsSent, _batchProcessor.AcksReceived)
                        : (_batchProcessor.ItemsReceived, _batchProcessor.AcksSent);
                    await _control.ReportTransferAsync(TransferId, _affinity, items, acks, timeout.Token);
                }
                catch (OperationCanceledException) when (token.IsCancellationRequested)
                {
                    return;
                }
                catch (Exception ex)
                {
                    // The next beat retries, and an outage is the streams' to report.
                    _config.Logger.LogDebug("Heartbeat for {TransferId} failed: {Message}", TransferId, ex.Message);
                }
            }
        }
        catch (OperationCanceledException)
        {
        }
    }

    #endregion
}
