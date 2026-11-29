using System.Buffers;
using System.Net.WebSockets;
using TransportR.Client.Protocol;
using TransportR.Client.Sessions;
using TransportR.Protocol;

namespace TransportR.Client.Internal;

/// <summary>
/// The write side of a data stream carried by a WebSocket, already opened and proven (see
/// <see cref="DataPlane"/>). A flush is one binary message, and waits for no answer: a peer that reads
/// slowly fills the socket, and the flush then blocks. That is the stream's backpressure.
/// </summary>
/// <remarks>
/// A read stays pending from start to end, because the hub only ever says one thing, a <c>Close</c>, and
/// says it whenever it has to: a <c>Close</c> nobody reads leaves the writes succeeding as if nothing had
/// happened. Owns the socket.
/// </remarks>
internal sealed class WebSocketWriteStream : WriteStream
{
    private readonly WebSocket _socket;
    private readonly int _bufferSize;
    private byte[]? _buffer;
    private readonly CancellationTokenSource _lost = new();
    private readonly Task _hubEnd;
    private int _count;
    private int _disposed;
    private volatile bool _endSent;
    private volatile Exception? _failure;

    public WebSocketWriteStream(WebSocket socket, int bufferSize)
    {
        ArgumentOutOfRangeException.ThrowIfLessThanOrEqual(bufferSize, 0, nameof(bufferSize));
        _socket = socket;
        _bufferSize = bufferSize;
        _buffer = ArrayPool<byte>.Shared.Rent(bufferSize);
        _hubEnd = WatchForTheHubsEndAsync();
    }

    public override CancellationToken Lost => _lost.Token;

    public override Exception? Failure => _failure;

    internal bool HasBuffer => Volatile.Read(ref _buffer) is not null;

    public override async ValueTask WriteAsync(ReadOnlyMemory<byte> source, CancellationToken cancellationToken = default)
    {
        ObjectDisposedException.ThrowIf(Volatile.Read(ref _buffer) is null, this);
        while (!source.IsEmpty)
        {
            if (_count == _bufferSize)
            {
                await SendBufferAsync(cancellationToken).ConfigureAwait(false);
            }

            var buffer = Volatile.Read(ref _buffer) ?? throw new ObjectDisposedException(nameof(WebSocketWriteStream));
            var count = Math.Min(source.Length, _bufferSize - _count);
            source[..count].CopyTo(buffer.AsMemory(_count));
            _count += count;
            source = source[count..];
        }
    }

    public override Task WriteAsync(byte[] buffer, int offset, int count, CancellationToken cancellationToken) =>
        WriteAsync(buffer.AsMemory(offset, count), cancellationToken).AsTask();

    public override Task FlushAsync(CancellationToken cancellationToken) =>
        _count == 0 ? Task.CompletedTask : SendBufferAsync(cancellationToken);

    public override async Task CompleteAsync(CancellationToken cancellationToken)
    {
        if (_count > 0)
        {
            await SendBufferAsync(cancellationToken).ConfigureAwait(false);
        }

        _endSent = true;
        await _socket.CloseOutputAsync((WebSocketCloseStatus)DataPlane.EndOfStreamCloseStatus, null, cancellationToken).ConfigureAwait(false);
        await _hubEnd.WaitAsync(cancellationToken).ConfigureAwait(false);

        if (_failure is { } failure)
        {
            throw failure;
        }
    }

    private async Task SendBufferAsync(CancellationToken cancellationToken)
    {
        var buffer = _buffer ?? throw new ObjectDisposedException(nameof(WebSocketWriteStream));
        await _socket.SendAsync(buffer.AsMemory(0, _count), WebSocketMessageType.Binary, endOfMessage: true, cancellationToken).ConfigureAwait(false);
        _count = 0;
    }

    private async Task WatchForTheHubsEndAsync()
    {
        var nothingExpected = new byte[16];
        try
        {
            var received = await _socket.ReceiveAsync(nothingExpected.AsMemory(), CancellationToken.None).ConfigureAwait(false);
            if (received.MessageType != WebSocketMessageType.Close)
            {
                Fail(new WireProtocolViolationException("The hub sent data on a write stream."));
            }
            else if (_socket.CloseStatus == (WebSocketCloseStatus)DataPlane.StreamOverCloseStatus)
            {
                Fail(new StreamRefusedException(StreamOutcome.Retryable, "The hub holds this stream no longer"));
            }
            else if (!_endSent || _socket.CloseStatus != (WebSocketCloseStatus)DataPlane.EndOfStreamCloseStatus)
            {
                Fail(new IOException($"The WebSocket closed with status {(int?)_socket.CloseStatus}, which does not end the stream."));
            }
        }
        catch (Exception ex)
        {
            Fail(new IOException("The WebSocket carrying the stream failed.", ex));
        }
    }

    // In this order: aborting releases a blocked write, whose caller then looks for the failure.
    private void Fail(Exception failure)
    {
        _failure = failure;
        _socket.Abort();
        _lost.Cancel();
    }

    public override async ValueTask DisposeAsync()
    {
        if (Interlocked.Exchange(ref _disposed, 1) == 0)
        {
            _socket.Abort();
            await _hubEnd.ConfigureAwait(false);
            _socket.Dispose();
            _lost.Dispose();
            ReturnBuffer();
        }

        await base.DisposeAsync().ConfigureAwait(false);
    }

    protected override void Dispose(bool disposing)
    {
        if (disposing && Interlocked.Exchange(ref _disposed, 1) == 0)
        {
            _socket.Abort();
            ReturnBuffer();
            _ = _hubEnd.ContinueWith(
                static (_, state) =>
                {
                    var self = (WebSocketWriteStream)state!;
                    self._socket.Dispose();
                    self._lost.Dispose();
                },
                this,
                CancellationToken.None,
                TaskContinuationOptions.ExecuteSynchronously,
                TaskScheduler.Default);
        }

        base.Dispose(disposing);
    }

    private void ReturnBuffer()
    {
        if (Interlocked.Exchange(ref _buffer, null) is { } buffer)
        {
            ArrayPool<byte>.Shared.Return(buffer);
        }
    }
}
