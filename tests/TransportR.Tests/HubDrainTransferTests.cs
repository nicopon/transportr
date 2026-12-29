using System.Collections.Concurrent;
using Microsoft.AspNetCore.Builder;
using Microsoft.AspNetCore.Hosting;
using Microsoft.AspNetCore.Http;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.DependencyInjection.Extensions;
using TransportR.Client;
using TransportR.Client.Configuration;
using TransportR.Hub;
using TransportR.Hub.Interfaces;
using TransportR.Hub.Services;
using TransportR.Tests.Infrastructure;

namespace TransportR.Tests;

/// <summary>
/// Transfers in flight when their hub is stopped. On Kestrel: what a stop does to a transfer is the server
/// refusing its next request, which <c>TestServer</c> never does.
/// </summary>
public class HubDrainTransferTests
{
    private const int DrainTimeoutSeconds = 25;

    // Under the drain, so that a hub which waits it out fails the test, and under the 15 s a sender with
    // nothing to write takes to find out that its stream is over.
    private static readonly TimeSpan Bound = TimeSpan.FromSeconds(14);

    private static readonly List<string> Items = Enumerable.Range(0, 200).Select(i => $"item-{i}").ToList();

    [Theory]
    [InlineData(WriteTransportPolicy.SegmentsOnly)]
    [InlineData(WriteTransportPolicy.RequireWebSocket)]
    public async Task AHubAlone_LetsItsTransferFinish_ThenStops(WriteTransportPolicy transport)
    {
        await using var hub = await StartHubAsync(new InMemoryStateStore());
        await using var transfer = await Transfer.StartAsync(hub, options => options.WriteTransportPolicy = transport);

        await transfer.Send.SendAsync(Items.Take(100));
        await transfer.HasReceivedAsync(100);
        var stopping = await BeginStopAsync(hub);

        await transfer.Send.SendAsync(Items.Skip(100));
        await transfer.Send.CompleteAsync().WaitAsync(Bound);

        Assert.Equal(Items, await transfer.Consumed.WaitAsync(Bound));
        await stopping.WaitAsync(Bound);
    }

    [Fact]
    public async Task AHubAlone_WhoseTransferIsCutWhileItStops_LetsItResume()
    {
        var dataStreams = new ConcurrentQueue<HttpContext>();
        await using var hub = await StartHubAsync(new InMemoryStateStore(), services =>
            services.AddTransient<IStartupFilter>(_ => new InFront(context =>
            {
                if (context.Request.Path.Value!.EndsWith("/receive", StringComparison.Ordinal)) dataStreams.Enqueue(context);
            })));
        await using var transfer = await Transfer.StartAsync(hub);

        await transfer.Send.SendAsync(Items.Take(100));
        await transfer.HasReceivedAsync(100);
        var stopping = await BeginStopAsync(hub);
        foreach (var stream in dataStreams) stream.Abort();

        await transfer.Send.SendAsync(Items.Skip(100));
        await transfer.Send.CompleteAsync().WaitAsync(Bound);

        Assert.Equal(Items, await transfer.Consumed.WaitAsync(Bound));
        await stopping.WaitAsync(Bound);
    }

    /// <summary>
    /// The sender is registered on the instance that stays and its transfer's streams are on the one that
    /// stops, which is where its receiver was: nothing but that instance can tell it that the receiver left.
    /// </summary>
    [Theory]
    [InlineData(0)]
    [InlineData(DrainTimeoutSeconds)]
    public async Task OfTwoHubs_TheOneThatStops_LetsGoOfATransferWhoseReceiverWentToTheOther(int drainTimeoutSeconds)
    {
        var store = new InMemoryStateStore();
        await using var stopped = await StartHubAsync(store, services =>
            services.Configure<DataPlaneConfiguration>(options => options.DrainTimeoutSeconds = drainTimeoutSeconds));
        await using var other = await StartHubAsync(store);
        var rotation = new Rotation(stopped.BaseUrl, other.BaseUrl);
        await using var transfer = await Transfer.StartAsync(
            stopped,
            options => (options.MaxInFlightBatches, options.ReceiveBufferCapacity) = (1, BufferCapacity.ItemsAndBytes(10, 1 << 20)),
            senderPath: new ThroughRotation(rotation) { EventsGoToTheOther = true },
            receiverPath: new ThroughRotation(rotation));

        transfer.HoldConsumer();
        var sending = transfer.Send.SendAsync(Items);
        await transfer.HasReceivedAsync(1);

        rotation.OutOfRotation = true;
        var stopping = await BeginStopAsync(stopped);
        transfer.ReleaseConsumer();

        await sending.WaitAsync(Bound);
        await transfer.Send.CompleteAsync().WaitAsync(Bound);

        Assert.Equal(Items, await transfer.Consumed.WaitAsync(Bound));
        await stopping.WaitAsync(Bound);
    }

    private static Task<LoopbackHost> StartHubAsync(IStateStore store, Action<IServiceCollection>? configure = null) =>
        TestHubServerFactory.StartLoopbackAsync(services =>
        {
            services.Replace(ServiceDescriptor.Singleton(store));
            services.Configure<DataPlaneConfiguration>(options => options.DrainTimeoutSeconds = DrainTimeoutSeconds);
            configure?.Invoke(services);
        });

    /// <returns>The stop under way, once the hub is draining.</returns>
    private static async Task<Task> BeginStopAsync(LoopbackHost hub)
    {
        var stopping = Task.Run(hub.StopAsync);
        await EventuallyAsync(() => hub.Services.GetRequiredService<HubDrainState>().IsDraining, "the hub draining");
        return stopping;
    }

    private static async Task EventuallyAsync(Func<bool> condition, string what)
    {
        var deadline = DateTime.UtcNow + Bound;
        while (!condition())
        {
            Assert.True(DateTime.UtcNow < deadline, $"Never happened: {what}");
            await Task.Delay(20);
        }
    }

    private sealed class InFront(Action<HttpContext> see) : IStartupFilter
    {
        public Action<IApplicationBuilder> Configure(Action<IApplicationBuilder> next) => app =>
        {
            app.Use((context, following) =>
            {
                see(context);
                return following(context);
            });
            next(app);
        };
    }

    /// <summary>What a load balancer knows of the two instances.</summary>
    private sealed class Rotation(string stopped, string other)
    {
        public Uri Other { get; } = new(other);
        public Uri Stopped { get; } = new(stopped);
        public volatile bool OutOfRotation;
    }

    /// <summary>One client's path through the load balancer.</summary>
    private sealed class ThroughRotation(Rotation rotation) : DelegatingHandler(new SocketsHttpHandler { UseCookies = false })
    {
        public bool EventsGoToTheOther { get; init; }

        protected override Task<HttpResponseMessage> SendAsync(HttpRequestMessage request, CancellationToken cancellationToken)
        {
            var path = request.RequestUri!.PathAndQuery;
            var toTheOther = rotation.OutOfRotation || (EventsGoToTheOther && path.Contains("/events", StringComparison.Ordinal));
            request.RequestUri = new Uri(toTheOther ? rotation.Other : rotation.Stopped, path);
            return base.SendAsync(request, cancellationToken);
        }
    }

    private sealed class Transfer : IAsyncDisposable
    {
        private readonly TransportRClient<string> _sender;
        private readonly TransportRClient<string> _receiver;
        private readonly Receive<string> _receive;
        private readonly SemaphoreSlim _consumer = new(1, 1);
        private int _received;

        private Transfer(TransportRClient<string> sender, TransportRClient<string> receiver, Send<string> send, Receive<string> receive)
        {
            (_sender, _receiver, Send, _receive) = (sender, receiver, send, receive);
            Consumed = ConsumeAsync();
        }

        public Send<string> Send { get; }
        public Task<List<string>> Consumed { get; }

        public static async Task<Transfer> StartAsync(
            LoopbackHost hub,
            Action<ClientOptions>? configure = null,
            HttpMessageHandler? senderPath = null,
            HttpMessageHandler? receiverPath = null)
        {
            var sender = TestClients.Create(senderPath, hub.BaseUrl, configure: configure);
            var receiver = TestClients.Create(receiverPath, hub.BaseUrl, configure: configure);
            var started = new TaskCompletionSource<Receive<string>>(TaskCreationOptions.RunContinuationsAsynchronously);
            receiver.OnTransferStarted(receive =>
            {
                started.TrySetResult(receive);
                return Task.CompletedTask;
            });

            await sender.ConnectAsync();
            await receiver.ConnectAsync();
            var send = await sender.InitTransferAsync(receiver.ClientId, batchSize: 10);
            return new Transfer(sender, receiver, send, await started.Task.WaitAsync(Bound));
        }

        public Task HasReceivedAsync(int count) => EventuallyAsync(() => Volatile.Read(ref _received) >= count, $"{count} items received");

        /// <summary>The consumer keeps the item it is on, and the receiver acknowledges nothing it has no room for.</summary>
        public void HoldConsumer() => _consumer.Wait();

        public void ReleaseConsumer() => _consumer.Release();

        private async Task<List<string>> ConsumeAsync()
        {
            var items = new List<string>();
            await foreach (var item in _receive.ReceiveAsync())
            {
                items.Add(item);
                Volatile.Write(ref _received, items.Count);
                await _consumer.WaitAsync();
                _consumer.Release();
            }

            await _receive.WaitForCompletionAsync();
            return items;
        }

        public async ValueTask DisposeAsync()
        {
            await Send.DisposeAsync();
            await _receive.DisposeAsync();
            await _sender.DisposeAsync();
            await _receiver.DisposeAsync();
        }
    }
}
