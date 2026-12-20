using Microsoft.Extensions.DependencyInjection;
using TransportR.Client;
using TransportR.Client.Configuration;
using TransportR.Hub.Models;
using TransportR.Hub.Services;
using TransportR.Tests.Infrastructure;
using TransportR.Tests.TestHelpers;

namespace TransportR.Tests;

/// <summary>
/// A cut that falls on the end of a transfer: the receiver loses both its streams once the hub has relayed
/// its acknowledgement, before it learns so. The hub then refuses the end of the sender's data stream, and
/// that end is all the receiver still waits for.
/// </summary>
/// <remarks>On the loopback: a cut is a connection that closes, which a TestServer does not reproduce.</remarks>
public class SenderEndAfterCutTests
{
    private static readonly TimeSpan Bound = TimeSpan.FromSeconds(20);

    [Theory]
    [InlineData(WriteTransport.Segments)]
    [InlineData(WriteTransport.WebSocket)]
    public async Task AReceiverCutAsItsAcknowledgementGoesThrough_StillSeesTheTransferEnd(WriteTransport senderTransport)
    {
        await using var hub = await TestHubServerFactory.StartLoopbackAsync();
        var bridges = hub.Services.GetRequiredService<BridgeManager>();
        var receiverLink = new CutOnTheAcknowledgement(async () =>
        {
            while (bridges.Bridges.Values.Any(b => b.BridgeKey.EndsWith(":Data", StringComparison.Ordinal) && b.State == BridgeState.Active))
            {
                await Task.Delay(5);
            }
        });

        await using var sender = TestClients.Create(null, hub.BaseUrl, configure: o =>
            o.WriteTransportPolicy = senderTransport == WriteTransport.Segments ? WriteTransportPolicy.SegmentsOnly : WriteTransportPolicy.RequireWebSocket);
        await using var receiver = TestClients.Create(receiverLink, hub.BaseUrl, configure: o => o.CompleteStallTimeout = TimeSpan.FromSeconds(5));

        var received = new TaskCompletionSource<List<string>>(TaskCreationOptions.RunContinuationsAsynchronously);
        receiver.OnTransferStarted(receive =>
        {
            _ = Task.Run(async () =>
            {
                try
                {
                    var items = new List<string>();
                    await foreach (var item in receive.ReceiveAsync()) items.Add(item);
                    await receive.WaitForCompletionAsync();
                    received.TrySetResult(items);
                }
                catch (Exception ex)
                {
                    received.TrySetException(ex);
                }
            });
            return Task.CompletedTask;
        });
        await sender.ConnectAsync();
        await receiver.ConnectAsync();

        string[] sent = [.. Enumerable.Range(0, 100).Select(i => i.ToString())];
        await using (var send = await sender.InitTransferAsync(receiver.ClientId, batchSize: 10))
        {
            await send.SendAsync(sent);
            await send.CompleteAsync();
        }

        Assert.Equal(sent, await received.Task.WaitAsync(Bound));
        Assert.True(receiverLink.HasCut, "the receiver was never cut");
    }

    /// <summary>
    /// The receiver's link to the hub. As the segment that carries the acknowledgement goes out, the data GET
    /// is cut, and the segment is sent once the hub has seen it leave; its answer is lost.
    /// </summary>
    private sealed class CutOnTheAcknowledgement(Func<Task> hubSawTheCut) : DelegatingHandler(new SocketsHttpHandler { UseCookies = false })
    {
        private readonly CancellationTokenSource _cut = new();

        public bool HasCut => _cut.IsCancellationRequested;

        protected override async Task<HttpResponseMessage> SendAsync(HttpRequestMessage request, CancellationToken cancellationToken)
        {
            if (HasCut || !request.Headers.TryGetValues("X-Connection-Type", out var type))
            {
                return await base.SendAsync(request, cancellationToken);
            }

            if (type.Single() == nameof(ConnectionType.Data) && request.Method == HttpMethod.Get)
            {
                var response = await base.SendAsync(request, cancellationToken);
                var body = await response.Content.ReadAsStreamAsync(cancellationToken);
                response.Content = new StreamContent(new CutStream(body, _cut.Token));
                return response;
            }

            if (request.Method != HttpMethod.Post || !Segments.IsFinal(request))
            {
                return await base.SendAsync(request, cancellationToken);
            }

            // Sent apart from the session's own request, which the loss of the data GET cancels.
            using var acknowledgement = new HttpRequestMessage(request.Method, request.RequestUri);
            acknowledgement.Content = new ByteArrayContent(await request.Content!.ReadAsByteArrayAsync(cancellationToken));
            foreach (var header in request.Headers) acknowledgement.Headers.TryAddWithoutValidation(header.Key, header.Value);

            _cut.Cancel();
            await hubSawTheCut();
            using var lost = await base.SendAsync(acknowledgement, CancellationToken.None);
            lost.EnsureSuccessStatusCode();
            throw new HttpRequestException("The link was cut.");
        }
    }

    /// <summary>A response body whose connection closes when <paramref name="cut"/> fires.</summary>
    private sealed class CutStream(Stream inner, CancellationToken cut) : Stream
    {
        public override async ValueTask<int> ReadAsync(Memory<byte> buffer, CancellationToken cancellationToken = default)
        {
            using var either = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken, cut);
            try
            {
                return await inner.ReadAsync(buffer, either.Token);
            }
            catch (OperationCanceledException) when (cut.IsCancellationRequested)
            {
                throw new IOException("The link was cut.");
            }
        }

        public override Task<int> ReadAsync(byte[] buffer, int offset, int count, CancellationToken cancellationToken) =>
            ReadAsync(buffer.AsMemory(offset, count), cancellationToken).AsTask();

        protected override void Dispose(bool disposing)
        {
            if (disposing) inner.Dispose();
            base.Dispose(disposing);
        }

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
}
