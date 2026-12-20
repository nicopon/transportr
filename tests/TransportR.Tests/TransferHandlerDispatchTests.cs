using System.Collections.Concurrent;
using System.IO.Pipelines;
using System.Net;
using System.Text;
using System.Text.Json;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Time.Testing;
using TransportR.Client;
using TransportR.Protocol;
using TransportR.Tests.Infrastructure;

namespace TransportR.Tests;

/// <summary>
/// The host's handler runs off the loop that reads the hub's events, and the events of one transfer
/// keep their order all the same.
/// </summary>
public class TransferHandlerDispatchTests
{
    private static readonly TimeSpan Patience = TimeSpan.FromSeconds(10);

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task AHandlerThatBlocks_HoldsNeitherTheStreamNorAnotherTransfer(bool sends)
    {
        var hub = new EventHub();
        var log = new LogRecorder();
        var clock = new FakeTimeProvider();

        // Run once the test is over: releasing a transfer that has not ended waits on the clock.
        await using var ticking = new Timer(_ => clock.Advance(TimeSpan.FromSeconds(1)), null, Timeout.Infinite, Timeout.Infinite);
        await using var client = TestClients.Create(hub, "http://hub", configure: o => o.TimeProvider = clock, logger: log.Factory.CreateLogger("client"));
        using var release = new ManualResetEventSlim();
        var handled = Attach(client, sends, transferId =>
        {
            if (transferId == "blocked") release.Wait(Patience);
        });
        await client.ConnectAsync();

        try
        {
            await hub.SendAsync(Opening("blocked", sends));
            await Until(() => handled.ContainsKey("blocked"));

            // Past the silence a stream is allowed, with the keepalives that break it.
            for (var i = 0; i < 4; i++)
            {
                await hub.SendAsync((ControlPlane.KeepAlive, "{}"));
                await Task.Delay(50);
                clock.Advance(TimeSpan.FromSeconds(10));
            }

            await hub.SendAsync(Opening("other", sends), Cancellation("other"));

            await Until(() => handled.ContainsKey("other") && client.GetTransfers().All(t => t.TransferId == "blocked"));
            Assert.False(log.Has(LogLevel.Warning, "The stream of events from the hub ended"));

            release.Set();
            await hub.SendAsync(Cancellation("blocked"));
            await Until(() => client.GetTransfers().Count == 0);
        }
        finally
        {
            release.Set();
            ticking.Change(TimeSpan.Zero, TimeSpan.FromMilliseconds(5));
        }
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task ACancellationRightBehindTheOpening_FindsTheTransfer(bool sends)
    {
        const int transfers = 10;
        var hub = new EventHub();
        await using var client = TestClients.Create(hub, "http://hub");
        var handled = Attach(client, sends, _ => { });
        await client.ConnectAsync();

        for (var i = 0; i < transfers; i++)
        {
            await hub.SendAsync(Opening($"transfer-{i}", sends), Cancellation($"transfer-{i}"));
        }

        await Until(() => handled.Count == transfers && client.GetTransfers().Count == 0);
    }

    /// <summary>Attaches a handler that records its transfer, then runs <paramref name="body"/>.</summary>
    private static ConcurrentDictionary<string, bool> Attach(TransportRClient<string> client, bool sends, Action<string> body)
    {
        var handled = new ConcurrentDictionary<string, bool>();
        if (sends) client.OnSendRequested(send => Handle(send.TransferId));
        else client.OnTransferStarted(receive => Handle(receive.TransferId));
        return handled;

        Task Handle(string transferId)
        {
            handled[transferId] = true;
            body(transferId);
            return Task.CompletedTask;
        }
    }

    private static async Task Until(Func<bool> condition)
    {
        for (var i = 0; i < 600 && !condition(); i++) await Task.Delay(5);
        Assert.True(condition());
    }

    private static (string, string) Opening(string transferId, bool sends) => sends
        ? (ControlPlane.RequestSend, JsonSerializer.Serialize(new RequestSendEvent(Guid.NewGuid(), transferId, Guid.NewGuid()), ControlPlane.Json))
        : (ControlPlane.ReadyToReceive, JsonSerializer.Serialize(new ReadyToReceiveEvent(Guid.NewGuid(), transferId, Guid.NewGuid()), ControlPlane.Json));

    private static (string, string) Cancellation(string transferId) =>
        (ControlPlane.CancelTransfer, JsonSerializer.Serialize(new CancelTransferEvent(transferId), ControlPlane.Json));

    /// <summary>Registers the client, sends it the events it is told to, and leaves its data streams unanswered.</summary>
    private sealed class EventHub : HttpMessageHandler
    {
        private readonly Pipe _events = new();

        public async Task SendAsync(params (string Type, string Data)[] events) =>
            await _events.Writer.WriteAsync(Encoding.UTF8.GetBytes(string.Concat(events.Select(e => $"event: {e.Type}\ndata: {e.Data}\n\n"))));

        protected override async Task<HttpResponseMessage> SendAsync(HttpRequestMessage request, CancellationToken cancellationToken)
        {
            var path = request.RequestUri!.AbsolutePath;
            if (path.EndsWith("/" + WireRoutes.EventsSegment, StringComparison.Ordinal))
            {
                await SendAsync((ControlPlane.Registered, """{"connectionId":"c-1"}"""));
                return new HttpResponseMessage(HttpStatusCode.OK) { Content = new StreamContent(_events.Reader.AsStream()) };
            }

            if (path.Contains($"/{WireRoutes.RepliesSegment}/") || path.Contains($"/{WireRoutes.PresenceSegment}/"))
            {
                return new HttpResponseMessage(HttpStatusCode.OK);
            }

            await Task.Delay(Timeout.Infinite, cancellationToken);
            throw new InvalidOperationException("Unreachable.");
        }
    }
}
