using Microsoft.Extensions.Logging;
using TransportR.Client;
using TransportR.Tests.Infrastructure;

namespace TransportR.Tests;

/// <summary>
/// What a further CompleteAsync answers, on either send handle: once the transfer arrived, once it failed,
/// after a call its token cancelled, and while another call is still waiting.
/// </summary>
public class SendCompletionContractTests
{
    private static readonly TimeSpan Bound = TimeSpan.FromSeconds(20);

    public enum Mode { Items, Bytes }

    [Theory]
    [InlineData(Mode.Items)]
    [InlineData(Mode.Bytes)]
    public async Task CompleteAsync_OfATransferThatArrived_ReturnsAgain(Mode mode)
    {
        await using var pair = await Pair.OpenAsync(mode);
        await pair.SendAsync(0, 5);
        var consumer = pair.ReceiveAllAsync();
        await pair.CompleteAsync(default).WaitAsync(Bound);
        AssertReceived(await consumer.WaitAsync(Bound), 5);

        await pair.CompleteAsync(default).WaitAsync(Bound);
        await pair.CompleteAsync(new CancellationToken(canceled: true)).WaitAsync(Bound);

        await pair.ReleaseSendAsync();
        await pair.CompleteAsync(default).WaitAsync(Bound);
    }

    [Theory]
    [InlineData(Mode.Items)]
    [InlineData(Mode.Bytes)]
    public async Task CompleteAsync_OfATransferThatFailed_ThrowsThatFailureAgain(Mode mode)
    {
        await using var pair = await Pair.OpenAsync(mode);
        await pair.SendAsync(0, 5);
        await pair.ReleaseReceiveAsync();

        await AssertFailsAsync(default);
        await AssertFailsAsync(default);
        await AssertFailsAsync(new CancellationToken(canceled: true));

        await pair.ReleaseSendAsync();
        await AssertFailsAsync(default);

        async Task AssertFailsAsync(CancellationToken token)
        {
            var failure = await Assert.ThrowsAsync<TransferFailedException>(() => pair.CompleteAsync(token).WaitAsync(Bound));
            Assert.Equal(TransferFailureCategory.AbandonedByPeer, failure.Category);
        }
    }

    /// <param name="fullWindow">
    /// The token is cancelled while the last partial batch still waits for a slot, instead of past it, while the
    /// acknowledgement is awaited. Items only: a byte batch takes its slot as it opens.
    /// </param>
    [Theory]
    [InlineData(Mode.Items, false)]
    [InlineData(Mode.Bytes, false)]
    [InlineData(Mode.Items, true)]
    public async Task CompleteAsync_CancelledByItsToken_CanBeCalledAgain(Mode mode, bool fullWindow)
    {
        await using var pair = await Pair.OpenAsync(mode, unread: true, window: fullWindow ? 1 : null);
        await pair.SendAsync(0, 5);

        using var cancel = new CancellationTokenSource();
        var first = pair.CompleteAsync(cancel.Token);
        if (!fullWindow)
        {
            await UntilAsync(() => pair.SentComplete);
        }

        await cancel.CancelAsync();
        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => first.WaitAsync(Bound));
        Assert.Equal(fullWindow, !pair.SentComplete);
        var refused = await Assert.ThrowsAsync<InvalidOperationException>(() => pair.SendAsync(5, 1));
        Assert.StartsWith("Completion of the transfer has begun", refused.Message);

        var consumer = pair.ReceiveAllAsync();
        await pair.CompleteAsync(default).WaitAsync(Bound);
        AssertReceived(await consumer.WaitAsync(Bound), 5);
    }

    [Theory]
    [InlineData(Mode.Items, false)]
    [InlineData(Mode.Bytes, false)]
    [InlineData(Mode.Items, true)]
    public async Task CompleteAsync_WhileAnotherCallWaits_IsRefused_AndTheFirstStillCompletes(Mode mode, bool fullWindow)
    {
        await using var pair = await Pair.OpenAsync(mode, unread: true, window: fullWindow ? 1 : null);
        await pair.SendAsync(0, 5);

        // Nothing is read yet, so the first call cannot end: it has to be waiting.
        var first = pair.CompleteAsync(default);

        // Twice: a refused call gives up nothing that the one under way holds.
        await Assert.ThrowsAsync<InvalidOperationException>(() => pair.CompleteAsync(default).WaitAsync(Bound));
        await Assert.ThrowsAsync<InvalidOperationException>(() => pair.CompleteAsync(default).WaitAsync(Bound));

        var consumer = pair.ReceiveAllAsync();
        await first.WaitAsync(Bound);
        AssertReceived(await consumer.WaitAsync(Bound), 5);
    }

    private static void AssertReceived(List<int> units, int count) => Assert.Equal(Enumerable.Range(0, count), units);

    private static async Task UntilAsync(Func<bool> condition)
    {
        var deadline = DateTime.UtcNow + Bound;
        while (!condition())
        {
            Assert.True(DateTime.UtcNow < deadline, "The condition was never met.");
            await Task.Delay(20);
        }
    }

    /// <summary>A sender and a receiver over a hub on loopback. A unit is one item, or 1 KiB of the stream.</summary>
    private sealed class Pair : IAsyncDisposable
    {
        private const int Unit = 1024;
        private readonly List<IAsyncDisposable> _owned = [];
        private readonly LogRecorder _senderLog = new();
        private Func<int, Task> _sendUnit = null!;

        public Func<CancellationToken, Task> CompleteAsync { get; private set; } = null!;
        public Func<Task<List<int>>> ReceiveAllAsync { get; private set; } = null!;
        public Func<ValueTask> ReleaseSendAsync { get; private set; } = null!;
        public Func<ValueTask> ReleaseReceiveAsync { get; private set; } = null!;

        /// <summary>Whether the sender got past handing its batches off, to the wait for the acknowledgement.</summary>
        public bool SentComplete => _senderLog.Has(LogLevel.Information, "Sending Complete message");

        public async Task SendAsync(int from, int count)
        {
            for (var i = from; i < from + count; i++)
            {
                await _sendUnit(i).WaitAsync(Bound);
            }
        }

        /// <param name="unread">
        /// The receiver buffers one batch, so the transfer cannot complete before <see cref="ReceiveAllAsync"/>.
        /// </param>
        /// <param name="window">The sender's batches in flight; unbounded when null.</param>
        public static async Task<Pair> OpenAsync(Mode mode, bool unread = false, int? window = null)
        {
            var host = await TestHubServerFactory.StartLoopbackAsync();
            var pair = new Pair();
            if (mode == Mode.Items)
            {
                await pair.OpenItemsAsync(host.BaseUrl, unread, window);
            }
            else
            {
                await pair.OpenBytesAsync(host.BaseUrl, unread);
            }

            pair._owned.Add(host);
            return pair;
        }

        private async Task OpenItemsAsync(string url, bool unread, int? window)
        {
            var sender = TestClients.Create(null, url, logger: _senderLog.Factory.CreateLogger("sender"), configure: o =>
            {
                // The partial batch is left for CompleteAsync to hand off.
                o.BatchFlushIntervalMs = 60_000;
                o.MaxInFlightBatches = window;
            });
            var receiver = TestClients.Create(null, url, configure: o =>
            {
                if (unread) o.ReceiveBufferCapacity = BufferCapacity.Items(2);
            });

            var handle = new TaskCompletionSource<Receive<string>>(TaskCreationOptions.RunContinuationsAsynchronously);
            receiver.OnTransferStarted(r => { handle.TrySetResult(r); return Task.CompletedTask; });
            await sender.ConnectAsync();
            await receiver.ConnectAsync();
            var send = await sender.InitTransferAsync(receiver.ClientId, batchSize: 2);
            var receive = await handle.Task.WaitAsync(Bound);

            _sendUnit = i => send.SendAsync($"{i}");
            CompleteAsync = send.CompleteAsync;
            ReceiveAllAsync = () => Task.Run(async () =>
            {
                var units = new List<int>();
                await foreach (var item in receive.ReceiveAsync()) units.Add(int.Parse(item));
                return units;
            });
            ReleaseSendAsync = send.DisposeAsync;
            ReleaseReceiveAsync = receive.DisposeAsync;
            _owned.AddRange([send, receive, sender, receiver]);
        }

        private async Task OpenBytesAsync(string url, bool unread)
        {
            var sender = new ByteStreamClientBuilder(Unit).WithUrl(url).WithLoggerFactory(_senderLog.Factory).Build();
            var receiverBuilder = new ByteStreamClientBuilder(Unit).WithUrl(url);
            if (unread) receiverBuilder.WithReceiveCapacity(1);
            var receiver = receiverBuilder.Build();

            var handle = new TaskCompletionSource<ByteReceive>(TaskCreationOptions.RunContinuationsAsynchronously);
            receiver.OnTransferStarted(r => { handle.TrySetResult(r); return Task.CompletedTask; });
            await sender.ConnectAsync();
            await receiver.ConnectAsync();
            var send = await sender.InitTransferAsync(receiver.ClientId);
            var receive = await handle.Task.WaitAsync(Bound);

            _sendUnit = i =>
            {
                var unit = new byte[Unit];
                unit.AsSpan().Fill((byte)i);
                return send.WriteAsync(unit);
            };
            CompleteAsync = send.CompleteAsync;
            ReceiveAllAsync = () => Task.Run(async () =>
            {
                var bytes = new MemoryStream();
                await receive.CopyToAsync(bytes);

                Assert.Equal(0, bytes.Length % Unit);
                return bytes.ToArray().Chunk(Unit).Select(unit =>
                {
                    Assert.All(unit, b => Assert.Equal(unit[0], b));
                    return (int)unit[0];
                }).ToList();
            });
            ReleaseSendAsync = send.DisposeAsync;
            ReleaseReceiveAsync = receive.DisposeAsync;
            _owned.AddRange([send, receive, sender, receiver]);
        }

        public async ValueTask DisposeAsync()
        {
            foreach (var owned in _owned)
            {
                await owned.DisposeAsync();
            }
        }
    }
}
