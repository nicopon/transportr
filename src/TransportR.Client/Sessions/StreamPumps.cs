using System.Threading.Channels;
using Microsoft.Extensions.Logging;
using TransportR.Client.Batching;
using TransportR.Client.Internal;
using TransportR.Client.Models;
using TransportR.Client.Protocol;
using TransportR.Client.Services;

namespace TransportR.Client.Sessions;

/// <summary>
/// The write and read loops a <see cref="DataSession"/> hands each attempt at its streams.
/// </summary>
/// <remarks>
/// Made once the session's role and encryption are settled, and kept for all its attempts: nothing here
/// changes from one to the next, and a replaced attempt may still be unwinding while another runs. The
/// loops read the session's state and never move it; what ends a transfer goes through the two delegates.
/// </remarks>
internal sealed class StreamPumps
{
    private readonly string _transferId;
    private readonly bool _isSender;
    private readonly ISessionConfig _config;
    private readonly TimeProvider _time;
    private readonly BatchProcessor _batchProcessor;
    private readonly ReconnectionHandler _reconnectionHandler;
    private readonly DataSessionStateMachine _fsm;
    private readonly SessionEncryption? _encryption;
    private readonly Action _refuseUnkeyedTransfer;
    private readonly Func<AbortReason, Task> _deliverAbort;
    private readonly CancellationToken _sessionToken;

    /// <param name="refuseUnkeyedTransfer">
    /// Fails a transfer this end has no key for, and queues the Abort the write loop then writes.
    /// </param>
    /// <param name="deliverAbort">
    /// Queues an Abort and waits, bounded, for it to reach the hub: the read loop fails only afterwards,
    /// since its failure cancels the write stream that carries it.
    /// </param>
    /// <param name="sessionToken">Cancelled when the session is released, where a loop's own token ends one attempt.</param>
    public StreamPumps(
        string transferId, bool isSender, ISessionConfig config, BatchProcessor batchProcessor,
        ReconnectionHandler reconnectionHandler, DataSessionStateMachine fsm, SessionEncryption? encryption,
        Action refuseUnkeyedTransfer, Func<AbortReason, Task> deliverAbort, CancellationToken sessionToken)
    {
        _transferId = transferId;
        _isSender = isSender;
        _config = config;
        _time = config.Options.TimeProvider;
        _batchProcessor = batchProcessor;
        _reconnectionHandler = reconnectionHandler;
        _fsm = fsm;
        _encryption = encryption;
        _refuseUnkeyedTransfer = refuseUnkeyedTransfer;
        _deliverAbort = deliverAbort;
        _sessionToken = sessionToken;
    }

    /// <summary>
    /// True once the session has stopped, whether it succeeded or failed.
    /// </summary>
    private bool IsTerminal => _fsm.CurrentState is SessionState.Completed or SessionState.Failed;

    public async Task WriteLoop(Stream outputStream, CancellationToken token)
    {
        var transferGuid = Guid.Parse(_transferId);
        var resentUpTo = -1;

        if (_encryption is { Refused: true })
        {
            // No key for this peer: nothing of the transfer is written, and the peer is told why it ends.
            _refuseUnkeyedTransfer();
        }
        else if (_isSender)
        {
            // Every stream starts with the handshake, new or resumed alike. Doing it only on a
            // flagged reconnection would make the sender's idea of where the receiver stands
            // depend on the client having noticed the cut, which is exactly what it cannot be
            // trusted to know. Returns -1 on timeout, otherwise the receiver's NextExpectedId.
            int nextExpectedFromPong = await _reconnectionHandler.ExecuteHandshakeAsync(outputStream, transferGuid, PingPayload, token);
            bool didPingPong = nextExpectedFromPong >= 0;

            // Acknowledged whole while the handshake ran: the stream only has to end cleanly, which is how the
            // hub learns that the transfer is over. What is still queued is the release's to give back.
            if (_fsm.CurrentState == SessionState.Completed) return;

            // Step 2: Resend unacked batches (targeted if ping/pong succeeded)
            resentUpTo = await _batchProcessor.ResendUnackedBatchesAsync(outputStream, transferGuid, didPingPong, nextExpectedFromPong, token);
        }
        else
        {
            // Receiver Logic: If we are reconnecting in completing phase, we MUST re-send the CompleteAck.
            // The Sender is likely waiting for it. The previous attempt might have been lost.
            if (_fsm.IsCompleting)
            {
                _config.Logger.LogInformation("Reconnected receiver stream while in completing phase. Resending CompleteAck to unblock Sender.");
                // We fire and forget this into the channel, ensuring it's the first thing sent.
                await _batchProcessor.ResendCompleteAckAsync();
            }
        }

        // Step 3: Process send channel (normal operation)
        await ProcessSendChannelAsync(outputStream, transferGuid, resentUpTo, token);
    }

    private ReadOnlyMemory<byte> PingPayload => _encryption?.PingPayload ?? ReadOnlyMemory<byte>.Empty;

    /// <summary>
    /// Processes the send channel, writing batches and control messages to the output stream.
    /// Uses robust batching: drains all available messages, then flushes once.
    /// </summary>
    /// <param name="resentUpTo">
    /// The last batch the opening of this stream went over. The channel may still hold it and those before
    /// it, which are dropped here rather than written twice.
    /// </param>
    private async Task ProcessSendChannelAsync(Stream outputStream, Guid transferGuid, int resentUpTo, CancellationToken token)
    {
        using var idleWaiter = _isSender
            ? new OutgoingIdleWaiter(_config.Options.PresenceHeartbeatInterval, _time, token)
            : null;

        while (await WaitForOutgoingAsync(outputStream, transferGuid, idleWaiter, token))
        {
            while (_batchProcessor.OutgoingMessages.TryRead(out var message))
            {
                if (message is BatchControlMessage batchMsg)
                {
                    try
                    {
                        if (batchMsg.BatchId > resentUpTo)
                        {
                            await _batchProcessor.WriteBatchAsync(outputStream, transferGuid, batchMsg.BatchId, batchMsg.Entry, token);
                        }
                    }
                    finally
                    {
                        // The message holds a reference of its own, taken when it was queued.
                        batchMsg.Entry.Release();
                    }
                }
                else if (message is ControlChunkMessage ctrlMsg)
                {
                    await ChunkIO.WriteControlAsync(outputStream, transferGuid, ctrlMsg.BatchId, ctrlMsg.Type, ctrlMsg.Payload, token);

                    if (ctrlMsg.Type == ChunkType.Abort)
                    {
                        // Ends this side's outgoing stream cleanly, the same way CompleteAck does
                        // below: the hub sees a normal EOF and releases the bridge through its
                        // ordinary path instead of waiting on a reconnection that will never come.
                        // Not flushed here: the end of the stream carries it.
                        return;
                    }

                    // Ending the control stream is the receiver's step in the domino, and it belongs
                    // here rather than at the moment Complete was accepted: EOF after the
                    // acknowledgement means the hub read it, EOF before it was ever written means
                    // the sender waits forever. A stream that fails instead is reopened, and the
                    // acknowledgement goes out again on the new one. It is not flushed apart from the
                    // end: a sender that has it closes its control stream, and an end sent after that
                    // finds no stream left to end cleanly.
                    if (!_isSender && ctrlMsg.Type == ChunkType.CompleteAck)
                    {
                        return;
                    }
                }
            }

            await outputStream.FlushAsync(token);
        }
    }

    /// <summary>
    /// Waits for something to send. A sender that has had nothing to send for a heartbeat interval
    /// writes a Ping, and the receiver's Pong comes back on the control stream: the hub takes a data
    /// stream it has heard nothing from for two intervals as cut, and a front end cuts a response
    /// that carries no byte for long enough.
    /// </summary>
    private async ValueTask<bool> WaitForOutgoingAsync(
        Stream outputStream, Guid transferGuid, OutgoingIdleWaiter? idleWaiter, CancellationToken token)
    {
        if (idleWaiter is null)
        {
            return await _batchProcessor.OutgoingMessages.WaitToReadAsync(token);
        }

        while (true)
        {
            try
            {
                return await idleWaiter.WaitToReadAsync(_batchProcessor.OutgoingMessages);
            }
            catch (OperationCanceledException) when (!token.IsCancellationRequested)
            {
                await ChunkIO.WriteControlAsync(outputStream, transferGuid, 0, ChunkType.Ping, PingPayload, token);
                await outputStream.FlushAsync(token);
            }
        }
    }

    private sealed class OutgoingIdleWaiter(TimeSpan interval, TimeProvider timeProvider, CancellationToken stop) : IDisposable
    {
        private CancellationTokenSource? _idleCts;
        private CancellationTokenSource? _linked;
        private ITimer? _timer;

        public async ValueTask<bool> WaitToReadAsync(ChannelReader<IControlMessage> reader)
        {
            if (!stop.IsCancellationRequested && reader.TryPeek(out _))
            {
                return true;
            }

            EnsureTimer();
            _timer!.Change(interval, Timeout.InfiniteTimeSpan);
            try
            {
                return await reader.WaitToReadAsync(_linked!.Token).ConfigureAwait(false);
            }
            finally
            {
                _timer.Change(Timeout.InfiniteTimeSpan, Timeout.InfiniteTimeSpan);
                if (_idleCts!.IsCancellationRequested)
                {
                    Reset();
                }
            }
        }

        private void EnsureTimer()
        {
            if (_idleCts is not null) return;

            _idleCts = new CancellationTokenSource();
            _linked = CancellationTokenSource.CreateLinkedTokenSource(stop, _idleCts.Token);
            _timer = timeProvider.CreateTimer(
                static state =>
                {
                    try { ((CancellationTokenSource)state!).Cancel(); }
                    catch (ObjectDisposedException) { }
                },
                _idleCts,
                Timeout.InfiniteTimeSpan,
                Timeout.InfiniteTimeSpan);
        }

        private void Reset()
        {
            _timer?.Dispose();
            _linked?.Dispose();
            _idleCts?.Dispose();
            _timer = null;
            _linked = null;
            _idleCts = null;
        }

        public void Dispose() => Reset();
    }

    /// <summary>
    /// What a chunk read off a sender's control stream may carry: in clear, acknowledgements, Pongs and
    /// Aborts are a header and nothing more; encrypted, a Pong is the longest.
    /// </summary>
    private int MaxControlPayloadBytes => _encryption is null ? 0 : SessionEncryption.MaxControlPayloadBytes;

    /// <summary>What a chunk read off a receiver's data stream may carry: a batch, and its tag when it is sealed.</summary>
    private int MaxDataPayloadBytes => _encryption is null
        ? _config.Options.MaxBatchBytes
        : SessionEncryption.MaxDataPayloadBytes(_config.Options.MaxBatchBytes);

    /// <summary>
    /// Judges a chunk at its header, before anything of its payload is read or rented. A type the stream
    /// this end reads does not carry is refused in clear as encrypted: what only the other end handles
    /// would otherwise take this one into a step of the other role, a sender into the receiver's closing
    /// phase. Encrypted, a control chunk announcing another length than the protocol's is refused too,
    /// rather than waited for.
    /// </summary>
    private void AdmitHeader(ChunkHeader header)
    {
        if (!ChunkIO.IsReadBy(_isSender, header.Type))
        {
            throw new WireProtocolViolationException(
                $"A chunk of type {header.Type} came on the stream a {(_isSender ? "sender" : "receiver")} reads, which does not carry one.");
        }

        _encryption?.CheckControlChunk(header);
    }

    public async Task ReadLoop(Stream inputStream, CancellationToken token)
    {
        // If we already received Complete, do not restart reading (prevents hanging on retry)
        if (_fsm.CurrentState == SessionState.Completed)
        {
            _config.Logger.LogInformation("ReadLoop started but Transfer={TransferId} is already completed. Exiting.", _transferId);
            return;
        }

        try
        {
            while (!token.IsCancellationRequested)
            {
                if (_fsm.IsCompleting)
                {
                    // The consumer has everything, and what still comes is the sender asking again for
                    // an acknowledgement already queued. The stream is read to its end rather than
                    // closed: the hub ends it once the sender's data stream has ended cleanly, and closed
                    // sooner it takes that stream down with it, possibly before the sender has read the
                    // acknowledgement.
                    _batchProcessor.CompleteReceiver();
                    await inputStream.CopyToAsync(Stream.Null, token);
                    break;
                }

                try
                {
                    // Inside the refusals below: a header can be refused for the encryption too.
                    var chunkRead = _isSender
                        ? ChunkIO.ReadOwnedChunkAsync(inputStream, MaxControlPayloadBytes, "a control stream carries", AdmitHeader, token)
                        : ChunkIO.ReadOwnedChunkAsync(inputStream, MaxDataPayloadBytes, "WithMaxBatchBytes allows", AdmitHeader, token);
                    if (await chunkRead is not { } chunk)
                    {
                        // If stream ends but we haven't received Complete, it's an error (premature disconnect)
                        // If we ARE in completing phase, receiving EOF is the expected confirmation (Ack of Ack).
                        if (_fsm.CurrentState != SessionState.Completed && !_fsm.IsCompleting && !token.IsCancellationRequested)
                        {
                            throw new IOException("Stream ended unexpectedly (Premature EOF)");
                        }
                        break;
                    }

                    // The payload is the processor's from this call on: nothing in this loop returns it.
                    await _batchProcessor.ProcessChunkAsync(chunk.Header, chunk.Payload, token);
                }
                catch (EndToEndEncryptionException ex) when (!_sessionToken.IsCancellationRequested && !_fsm.IsStopped)
                {
                    // As for a batch it cannot decode, the peer is told first. A sender's write loop may be
                    // waiting for the Pong this refused: it is let go, so that the Abort is not held behind it.
                    _config.Logger.LogError("End-to-end encryption refused Transfer={TransferId} ({Reason}): {Message}", _transferId, ex.Reason, ex.Message);
                    _reconnectionHandler.AbandonHandshake();
                    await _deliverAbort(ex.Reason);
                    throw;
                }
                catch (UndecodableBatchException ex) when (!_sessionToken.IsCancellationRequested && !_fsm.IsStopped)
                {
                    // Failing cancels this attempt's write stream along with this one, so the sender is
                    // told first; otherwise it waits out its stall bound on a transfer that cannot complete.
                    _config.Logger.LogError(ex, "A batch could not be decoded - aborting Transfer={TransferId}", _transferId);
                    await _deliverAbort(AbortReason.UndecodableBatch);
                    throw;
                }

                if (IsTerminal)
                {
                    _config.Logger.LogInformation("Transfer ended - exiting ReadLoop for Transfer={TransferId}", _transferId);
                    break;
                }
            }
        }
        catch (Exception ex)
        {
            // A session that has stopped is being torn down, and what its loop raises then belongs to the
            // teardown: failing it releases a loop parked on the receive buffer before the disposal has
            // cancelled the streams, and a stream of a transfer that is over has nothing to retry.
            if (!_sessionToken.IsCancellationRequested && !_fsm.IsStopped)
            {
                _config.Logger.LogDebug(ex, "ReadLoop interrupted for Transfer={TransferId}. Rethrowing for retry.", _transferId);
                throw; // Propagate to HttpStreamManager to trigger retry
            }
        }
        finally
        {
            if (_fsm.IsCompleting || IsTerminal || _sessionToken.IsCancellationRequested)
            {
                _batchProcessor.CompleteReceiver();
            }
        }
    }
}
