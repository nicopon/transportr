using System.Diagnostics;
using System.Net;
using Microsoft.AspNetCore.TestHost;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using TransportR.Client;
using TransportR.Client.Sessions;
using TransportR.Hub;
using TransportR.Hub.Services;
using TransportR.Tests.Infrastructure;
using TransportR.Tests.TestHelpers;

namespace TransportR.Tests;

/// <summary>
/// What a host that waits for the outcome beside its enumeration can rely on. It is the contract
/// dtpipe reads <c>WaitForCompletionAsync</c> by when it wants to wake a consumer that is blocked
/// on its own output: the wait is a failure signal at once, and a success signal that says nothing
/// about what the consumer has taken.
/// </summary>
public class ReceiveCompletionContractTests
{
    private static readonly TimeSpan Bound = TimeSpan.FromSeconds(5);

    [Fact]
    public async Task WaitForCompletionAsync_NextToAnEnumerationHoldingAnItem_ThrowsAtOnceWhenTheHubEndsTheTransfer()
    {
        // The consumer has taken the first item and is not back for the next: the second chunk waits
        // for room, as it does when a host is blocked writing the item somewhere.
        var context = new StubSessionContext(new HttpClient(new ReceivingHub(batches: 2)));
        context.Options.ReceiveBufferCapacity = BufferCapacity.Items(1);
        context.Options.CompleteStallTimeout = TimeSpan.FromMinutes(5);
        var session = new TestSession(context, Guid.NewGuid().ToString(), batchSize: 1, dataUrl: "http://test/data", affinity: null);
        await session.StartReceiverAsync();

        await using var items = session.ReceiveAsync(CancellationToken.None).GetAsyncEnumerator();
        Assert.True(await items.MoveNextAsync().AsTask().WaitAsync(Bound));

        var wait = session.WaitForCompletionAsync(CancellationToken.None);
        await Task.Delay(300);
        Assert.False(wait.IsCompleted, "The transfer has not ended; the wait has nothing to report.");

        var clock = Stopwatch.StartNew();
        await session.EndByHubAsync();
        var failure = await Assert.ThrowsAsync<TransferFailedException>(() => wait.WaitAsync(Bound));
        clock.Stop();

        Assert.Contains("hub ended", failure.Message);
        Assert.True(clock.Elapsed < TimeSpan.FromSeconds(1), $"The wait took {clock.Elapsed} to report a failure that was already there.");

        // The loop that holds the item learns it at its next step, which is the only place it did before.
        await Assert.ThrowsAsync<TransferFailedException>(async () => await items.MoveNextAsync());
    }

    [Fact]
    public async Task WaitForCompletionAsync_ReturnsOnceTheTransferIsAcknowledged_WhateverTheConsumerHasTaken()
    {
        using var host = TestHubServerFactory.CreateHost();
        var handler = host.GetTestServer().CreateHandler();

        await using var sender = TestClients.Create(handler, "http://localhost");
        await using var receiver = TestClients.Create(handler, "http://localhost");

        var handle = new TaskCompletionSource<Receive<string>>(TaskCreationOptions.RunContinuationsAsynchronously);
        receiver.OnTransferStarted(r => { handle.TrySetResult(r); return Task.CompletedTask; });
        await sender.ConnectAsync();
        await receiver.ConnectAsync();

        await using var send = await sender.InitTransferAsync(receiver.ClientId, batchSize: 10);
        await using var receive = await handle.Task.WaitAsync(Bound);

        var expected = Enumerable.Range(0, 25).Select(i => $"item-{i}").ToList();
        await send.SendAsync(expected);
        await send.CompleteAsync().WaitAsync(TimeSpan.FromSeconds(30));

        // Nobody has enumerated. The transfer is over for the protocol: every batch is in the buffer
        // and the sender has been told so.
        await receive.WaitForCompletionAsync().WaitAsync(Bound);

        // A host that stopped consuming when the wait returned would have lost all of it.
        var items = new List<string>();
        await foreach (var item in receive.ReceiveAsync()) items.Add(item);
        Assert.Equal(expected, items);
    }

    [Fact]
    public async Task AHandlerThatOnlyEnumerates_SeesTheTransferComplete_AndDoesNotAbandonIt()
    {
        using var host = TestHubServerFactory.CreateHost(services =>
        {
            // ITransferTerminator is the hub ending a transfer unilaterally (abort, cleanup); the
            // normal end retires the transfer through the data server and never reaches it.
            services.AddSingleton<ITransferTerminator>(sp => new RecordingTerminator(sp.GetRequiredService<TransferTerminator>()));
        });
        var terminator = (RecordingTerminator)host.Services.GetRequiredService<ITransferTerminator>();
        var handler = host.GetTestServer().CreateHandler();

        var clientLogs = new LogRecorder();
        await using var sender = TestClients.Create(handler, "http://localhost");
        await using var receiver = TestClients.Create(handler, "http://localhost", logger: clientLogs.Factory.CreateLogger("receiver"));

        var handle = new TaskCompletionSource<Receive<string>>(TaskCreationOptions.RunContinuationsAsynchronously);
        receiver.OnTransferStarted(r => { handle.TrySetResult(r); return Task.CompletedTask; });
        await sender.ConnectAsync();
        await receiver.ConnectAsync();

        await using var send = await sender.InitTransferAsync(receiver.ClientId, batchSize: 10);
        var receive = await handle.Task.WaitAsync(Bound);

        // Started before a single item is sent, the way a real handler is wired: OnTransferStarted
        // fires, and consumption begins, before the sender has written anything.
        var items = new List<string>();
        TransferStatus? statusAtLoopEnd = null;
        var consumer = Task.Run(async () =>
        {
            await using (receive)
            {
                // Just the loop: no WaitForCompletionAsync. This is the evident form the contract
                // is meant to make correct.
                await foreach (var item in receive.ReceiveAsync()) items.Add(item);

                // Read before releasing: GetTransfers() drops a session once it is disposed.
                statusAtLoopEnd = receiver.GetTransfers().Single(t => t.TransferId == send.TransferId).Status;
            }
        });

        var expected = Enumerable.Range(0, 25).Select(i => $"item-{i}").ToList();
        await send.SendAsync(expected);
        await send.CompleteAsync().WaitAsync(TimeSpan.FromSeconds(15));
        await consumer.WaitAsync(TimeSpan.FromSeconds(15));

        Assert.Equal(TransferStatus.Completed, statusAtLoopEnd);
        Assert.Equal(expected, items);
        Assert.False(clientLogs.Has(LogLevel.Warning, "Session released before the transfer ended"),
            "the receiver declared its own transfer abandoned, although it received everything.");

        // This only says the hub never ended the transfer itself (no abort, no cleanup sweep) while
        // the test was running - not that it has retired the transfer by now. The hub's own
        // bookkeeping can lag well behind a client that has already reached Completed; that lag is
        // not this contract's concern.
        Assert.Empty(terminator.Terminated);
    }

    [Fact]
    public async Task TheEnumeration_Throws_WhenTheHandleIsReleasedBeforeTheOutcome()
    {
        using var host = TestHubServerFactory.CreateHost();
        var handler = host.GetTestServer().CreateHandler();

        await using var sender = TestClients.Create(handler, "http://localhost");
        await using var receiver = TestClients.Create(handler, "http://localhost");

        var handle = new TaskCompletionSource<Receive<string>>(TaskCreationOptions.RunContinuationsAsynchronously);
        receiver.OnTransferStarted(r => { handle.TrySetResult(r); return Task.CompletedTask; });
        await sender.ConnectAsync();
        await receiver.ConnectAsync();

        // batchSize 1: the batch is full as soon as the item is added, so it flushes at once instead
        // of waiting on the batch timeout.
        await using var send = await sender.InitTransferAsync(receiver.ClientId, batchSize: 1);
        var receive = await handle.Task.WaitAsync(Bound);

        await send.SendAsync("item-1");

        var enumeration = Task.Run(async () =>
        {
            var items = new List<string>();
            await foreach (var item in receive.ReceiveAsync()) items.Add(item);
            return items;
        });

        // The one item sent is delivered, and the loop then parks on the next one. Nobody has
        // completed or failed the transfer: it is simply still going.
        await Task.Delay(300);
        Assert.False(enumeration.IsCompleted, "the enumeration should still be parked on the next item.");

        await receive.DisposeAsync();

        // Measured from here, not from the call above: DisposeAsync itself may wait (confirming an
        // Abort reached the wire) before it returns, and that wait is not what this bound is about.
        var clock = Stopwatch.StartNew();
        var failure = await Assert.ThrowsAsync<TransferFailedException>(() => enumeration.WaitAsync(Bound));
        clock.Stop();

        Assert.Contains("released", failure.Message, StringComparison.OrdinalIgnoreCase);
        Assert.True(clock.Elapsed < TimeSpan.FromSeconds(1),
            $"The enumeration took {clock.Elapsed} to report a release that had already happened.");
    }

    [Fact]
    public async Task ABreak_ReleasesTheEnumeratorWithoutWaitingForTheTransfer()
    {
        using var host = TestHubServerFactory.CreateHost();
        var handler = host.GetTestServer().CreateHandler();

        await using var sender = TestClients.Create(handler, "http://localhost");
        await using var receiver = TestClients.Create(handler, "http://localhost");

        var handle = new TaskCompletionSource<Receive<string>>(TaskCreationOptions.RunContinuationsAsynchronously);
        receiver.OnTransferStarted(r => { handle.TrySetResult(r); return Task.CompletedTask; });
        await sender.ConnectAsync();
        await receiver.ConnectAsync();

        await using var send = await sender.InitTransferAsync(receiver.ClientId, batchSize: 1);
        await using var receive = await handle.Task.WaitAsync(Bound);

        await send.SendAsync("item-1");
        await send.SendAsync("item-2");

        // Never completed or failed: the transfer is still very much in progress when the loop exits.
        var clock = Stopwatch.StartNew();
        await Task.Run(async () =>
        {
            await foreach (var item in receive.ReceiveAsync())
            {
                break;
            }
        }).WaitAsync(Bound);
        clock.Stop();

        Assert.True(clock.Elapsed < TimeSpan.FromSeconds(1), $"A break took {clock.Elapsed} to release the enumerator.");
    }

    [Fact]
    public async Task ReceiverInCompletingPhase_MeetingAnUnmarked404_RetriesInsteadOfCompleting()
    {
        var hub = new Unmarked404CompletingHub();
        var context = new StubSessionContext(new HttpClient(hub));
        context.Options.CompleteStallTimeout = TimeSpan.FromSeconds(10);
        await using var session = new TestSession(context, Guid.NewGuid().ToString(), batchSize: 10, dataUrl: "http://test/data", affinity: null);
        await session.StartReceiverAsync();

        var wait = session.WaitForCompletionAsync(CancellationToken.None);
        await hub.FirstAckSawUnmarked404.Task.WaitAsync(Bound);

        await Task.Delay(300);
        Assert.False(wait.IsCompleted, "an unmarked 404 in ReceiverCompleteReceived must not complete the transfer");

        await hub.SecondAckArrived.Task.WaitAsync(Bound);
        hub.AllowSecondAck();
        await wait.WaitAsync(Bound);
    }

    /// <summary>
    /// Delivers Complete on the data GET, answers the first Control POST (CompleteAck) with a raw
    /// 404 without TransportR-Refused and ends the first data GET, then holds the retry until released.
    /// </summary>
    private sealed class Unmarked404CompletingHub : HttpMessageHandler
    {
        private int _controlPosts;
        private readonly TaskCompletionSource _endFirstDataGet = new(TaskCreationOptions.RunContinuationsAsynchronously);
        private readonly TaskCompletionSource _allowSecond = new(TaskCreationOptions.RunContinuationsAsynchronously);

        public TaskCompletionSource FirstAckSawUnmarked404 { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);
        public TaskCompletionSource SecondAckArrived { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);

        public void AllowSecondAck() => _allowSecond.TrySetResult();

        protected override async Task<HttpResponseMessage> SendAsync(HttpRequestMessage request, CancellationToken cancellationToken)
        {
            if (request.Method == HttpMethod.Post)
            {
                if (Interlocked.Increment(ref _controlPosts) == 1)
                {
                    FirstAckSawUnmarked404.TrySetResult();
                    _endFirstDataGet.TrySetResult();
                    return new HttpResponseMessage(HttpStatusCode.NotFound);
                }

                SecondAckArrived.TrySetResult();
                await _allowSecond.Task.WaitAsync(cancellationToken);
                return await Segments.RelayAsync(request, Stream.Null, cancellationToken);
            }

            var transferId = Guid.Parse(request.RequestUri!.Segments[^2].TrimEnd('/'));
            using var wire = new MemoryStream();
            await TransportR.Client.Protocol.ChunkIO.WriteControlAsync(wire, transferId, -1, TransportR.Client.Protocol.ChunkType.Complete, cancellationToken);
            return new HttpResponseMessage(HttpStatusCode.OK)
            {
                Content = new StreamContent(new EndWhenSignalledStream(wire.ToArray(), _endFirstDataGet.Task)),
            };
        }
    }

    private sealed class EndWhenSignalledStream(byte[] bytes, Task end) : Stream
    {
        private int _offset;

        public override async ValueTask<int> ReadAsync(Memory<byte> buffer, CancellationToken cancellationToken = default)
        {
            if (_offset >= bytes.Length)
            {
                await end.WaitAsync(cancellationToken);
                return 0;
            }

            var count = Math.Min(buffer.Length, bytes.Length - _offset);
            bytes.AsMemory(_offset, count).CopyTo(buffer);
            _offset += count;
            return count;
        }

        public override Task<int> ReadAsync(byte[] buffer, int offset, int count, CancellationToken cancellationToken) =>
            ReadAsync(buffer.AsMemory(offset, count), cancellationToken).AsTask();

        public override bool CanRead => true;
        public override bool CanSeek => false;
        public override bool CanWrite => false;
        public override long Length => throw new NotSupportedException();
        public override long Position { get => throw new NotSupportedException(); set => throw new NotSupportedException(); }
        public override void Flush() { }
        public override int Read(byte[] buffer, int offset, int count) => throw new NotSupportedException();
        public override long Seek(long offset, SeekOrigin origin) => throw new NotSupportedException();
        public override void SetLength(long value) => throw new NotSupportedException();
        public override void Write(byte[] buffer, int offset, int count) => throw new NotSupportedException();
    }

    /// <summary>
    /// Counts calls to <see cref="TerminateAsync"/> - the hub ending a transfer unilaterally - while
    /// delegating them to the real terminator.
    /// </summary>
    private sealed class RecordingTerminator(ITransferTerminator inner) : ITransferTerminator
    {
        private readonly List<string> _terminated = [];

        public IReadOnlyList<string> Terminated { get { lock (_terminated) return [.. _terminated]; } }

        public Task TerminateAsync(string transferId, CancellationToken cancellationToken = default)
        {
            lock (_terminated) _terminated.Add(transferId);
            return inner.TerminateAsync(transferId, cancellationToken);
        }

    }
}
