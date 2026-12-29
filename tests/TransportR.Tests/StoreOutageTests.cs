using System.Diagnostics.Metrics;
using System.Net;
using System.Net.Http.Json;
using Microsoft.AspNetCore.TestHost;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.DependencyInjection.Extensions;
using Microsoft.Extensions.Diagnostics.HealthChecks;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Time.Testing;
using TransportR.Client;
using TransportR.Hub;
using TransportR.Hub.Interfaces;
using TransportR.Hub.Services;
using TransportR.Protocol;
using TransportR.Tests.Infrastructure;

namespace TransportR.Tests;

/// <summary>
/// What becomes of a transfer whose hub cannot reach the state store for a while. A store out of reach
/// refuses the requests that would show the transfer alive, and does not delete the session of one that ends.
/// </summary>
public class StoreOutageTests
{
    private const string TransferId = "transfer-1";

    private static readonly Guid SenderId = Guid.NewGuid();
    private static readonly Guid ReceiverId = Guid.NewGuid();
    private static readonly TimeSpan Bound = TimeSpan.FromSeconds(20);

    /// <summary>What a sweep reads a silence on.</summary>
    public enum Silence { NoActivity, NoProgress, NoPeer }

    [Theory]
    [InlineData(Silence.NoActivity)]
    [InlineData(Silence.NoProgress)]
    [InlineData(Silence.NoPeer)]
    public async Task ASilenceBornOfAnOutage_EndsATransferOnlyAWholePeriodAfterTheStoreIsBack(Silence silence)
    {
        const int period = 60;
        var clock = new SweepClock();
        var store = new OutageStore(clock);
        using var host = CreateHost(store, clock, options =>
        {
            options.BridgeTimeoutSeconds = silence == Silence.NoProgress ? period / 2 : period;
            options.StalledProgressTimeoutSeconds = silence == Silence.NoProgress ? period : null;
        });
        var transfers = host.Services.GetRequiredService<ITransferManager>();
        await transfers.RegisterParticipantsAsync(TransferId, SenderId, ReceiverId);
        if (silence == Silence.NoPeer)
        {
            host.Services.GetRequiredService<BridgeManager>().GetOrCreate(TransferId, ConnectionType.Data);
        }

        await clock.SweepArmed.WaitAsync(Bound);

        store.Down = true;
        await PassAsync(2 * period);
        Assert.NotNull(transfers.GetTransfer(TransferId));

        store.Down = false;
        await PassAsync(period - 5);
        Assert.NotNull(transfers.GetTransfer(TransferId));

        await PassAsync(period);
        Assert.Null(transfers.GetTransfer(TransferId));

        async Task PassAsync(int seconds)
        {
            for (var passed = 0; passed < seconds; passed += 5)
            {
                clock.Advance(TimeSpan.FromSeconds(5));
                if (silence != Silence.NoActivity) await RelayBytesAsync(transfers);
                await Task.Delay(50);
            }
        }
    }

    [Fact]
    public async Task AnOutageOverBetweenTwoSweeps_EndsNoTransferAtTheNextOne()
    {
        var clock = new SweepClock();
        var store = new OutageStore(clock);
        using var host = CreateHost(store, clock, options => options.TransferInactivityTimeoutSeconds = 12);
        using var client = host.GetTestClient();
        await RegisterClientsAsync(store);
        var transfers = host.Services.GetRequiredService<ITransferManager>();
        await transfers.RegisterParticipantsAsync(TransferId, SenderId, ReceiverId);
        await clock.SweepArmed.WaitAsync(Bound);

        // The sweep passes every 10 s: the outage starts after one pass and is over before the next.
        clock.Advance(TimeSpan.FromSeconds(11));
        store.Down = true;
        await Assert.ThrowsAsync<IOException>(() => HeartbeatAsync(client));
        store.Down = false;
        clock.Advance(TimeSpan.FromSeconds(9));
        await Task.Delay(300);

        Assert.NotNull(transfers.GetTransfer(TransferId));
        Assert.Equal(HttpStatusCode.NoContent, (await HeartbeatAsync(client)).StatusCode);
    }

    [Fact]
    public async Task ATransferTheHostEndsDuringAnOutage_DoesNotComeBackWithTheStore()
    {
        var clock = new FakeTimeProvider();
        var store = new OutageStore(clock);
        using var host = CreateHost(store, clock);
        using var client = host.GetTestClient();
        await RegisterClientsAsync(store);
        var transfers = host.Services.GetRequiredService<ITransferManager>();
        await transfers.RegisterParticipantsAsync(TransferId, SenderId, ReceiverId);
        using var ends = CountEnds(host, out var ended);

        // Twice, as a host that is told nothing of the failure may ask.
        store.Down = true;
        await host.Services.GetRequiredService<ITransferTerminator>().TerminateAsync(TransferId);
        await host.Services.GetRequiredService<ITransferTerminator>().TerminateAsync(TransferId);
        store.Down = false;

        using var reopened = await ReceiveAsync(client).WaitAsync(Bound);
        Assert.Equal(HttpStatusCode.NotFound, reopened.StatusCode);
        Assert.True(reopened.Headers.Contains(WireRoutes.RefusedHeader));
        Assert.Null(transfers.GetTransfer(TransferId));

        await EventuallyAsync(async () =>
        {
            clock.Advance(TimeSpan.FromSeconds(1));
            return await store.GetSessionAsync(TransferId) == null;
        }, "the session deleted once the store is back");
        Assert.Equal(1, ended());
    }

    [Fact]
    public async Task BothClients_ReadTheRefusalOfTheirStreamsAsTheEnd_OnceTheStoreIsBack()
    {
        var store = new OutageStore();
        await using var hub = await TestHubServerFactory.StartLoopbackAsync(services =>
            services.Replace(ServiceDescriptor.Singleton<IStateStore>(store)));
        await using var sender = TestClients.Create(handler: null, hub.BaseUrl);
        await using var receiver = TestClients.Create(handler: null, hub.BaseUrl);
        var started = new TaskCompletionSource<Receive<string>>(TaskCreationOptions.RunContinuationsAsynchronously);
        receiver.OnTransferStarted(receive =>
        {
            started.TrySetResult(receive);
            return Task.CompletedTask;
        });
        await sender.ConnectAsync();
        await receiver.ConnectAsync();
        await using var send = await sender.InitTransferAsync(receiver.ClientId, batchSize: 10);
        await using var receive = await started.Task.WaitAsync(Bound);
        await using var items = receive.ReceiveAsync().GetAsyncEnumerator();
        await send.SendAsync(Enumerable.Range(0, 10).Select(i => $"item-{i}"));
        for (var i = 0; i < 10; i++) Assert.True(await items.MoveNextAsync().AsTask().WaitAsync(Bound));

        store.Down = true;
        await hub.Services.GetRequiredService<ITransferTerminator>().TerminateAsync(send.TransferId);
        store.Down = false;

        var atTheSender = await Assert.ThrowsAsync<TransferFailedException>(() => send.CompleteAsync().WaitAsync(Bound));
        var atTheReceiver = await Assert.ThrowsAsync<TransferFailedException>(() => receive.WaitForCompletionAsync().WaitAsync(Bound));
        Assert.Equal((TransferFailureCategory.EndedByHub, TransferFailureCategory.EndedByHub), (atTheSender.Category, atTheReceiver.Category));
    }

    [Fact]
    public async Task ReadinessIsAnsweredWithinASecond_OfAStoreThatDoesNotAnswer()
    {
        var clock = new FakeTimeProvider();
        var store = new OutageStore(clock) { Silent = true };
        using var host = CreateHost(store, clock, configureServices: services => services.AddHealthChecks().AddDataHub());

        var readiness = host.Services.GetRequiredService<HealthCheckService>().CheckHealthAsync();
        await EventuallyAsync(() => Task.FromResult(store.Unanswered > 0), "the store asked");
        await Task.Delay(100);
        clock.Advance(TimeSpan.FromMilliseconds(900));

        Assert.Equal(HealthStatus.Degraded, (await readiness.WaitAsync(TimeSpan.FromSeconds(5))).Status);
    }

    private static IHost CreateHost(
        OutageStore store,
        TimeProvider clock,
        Action<DataPlaneConfiguration>? configure = null,
        Action<IServiceCollection>? configureServices = null) =>
        TestHubServerFactory.CreateHost(services =>
        {
            services.AddSingleton(clock);
            services.Replace(ServiceDescriptor.Singleton<IStateStore>(store));
            services.Configure<DataPlaneConfiguration>(options => configure?.Invoke(options));
            configureServices?.Invoke(services);
        });

    private static async Task RegisterClientsAsync(OutageStore store)
    {
        await store.SaveClientAsync(new ClientRegistration(SenderId, "conn-sender", ["test"], null, null, DateTime.UtcNow));
        await store.SaveClientAsync(new ClientRegistration(ReceiverId, "conn-receiver", ["test"], null, null, DateTime.UtcNow));
    }

    // What the hub does on every read of a stream: the renewal of the session fails with the store, the activity counts.
    private static async Task RelayBytesAsync(ITransferManager transfers)
    {
        try
        {
            await transfers.KeepAliveAsync(TransferId);
        }
        catch (IOException)
        {
        }
    }

    private static Task<HttpResponseMessage> HeartbeatAsync(HttpClient client) =>
        client.PostAsJsonAsync(
            $"http://localhost{WireRoutes.ClientBase}/{SenderId}/{WireRoutes.TransfersSegment}/{TransferId}/{WireRoutes.HeartbeatSegment}",
            new { Items = 1, Acks = 0 });

    private static Task<HttpResponseMessage> ReceiveAsync(HttpClient client)
    {
        var request = new HttpRequestMessage(HttpMethod.Get, $"http://localhost{WireRoutes.StreamBase}/{TransferId}/{WireRoutes.ReceiveSegment}");
        request.Headers.Add("X-Connection-Type", nameof(ConnectionType.Data));
        return client.SendAsync(request, HttpCompletionOption.ResponseHeadersRead);
    }

    /// <summary>Counts the ends the hub's own meter records from here on.</summary>
    private static MeterListener CountEnds(IHost host, out Func<long> ended)
    {
        long count = 0;
        var meters = host.Services.GetRequiredService<IMeterFactory>();
        var listener = new MeterListener
        {
            InstrumentPublished = (instrument, self) =>
            {
                if (instrument.Name == "transportr.hub.transfers.ended" && ReferenceEquals(instrument.Meter.Scope, meters))
                {
                    self.EnableMeasurementEvents(instrument);
                }
            }
        };
        listener.SetMeasurementEventCallback<long>((_, value, _, _) => Interlocked.Add(ref count, value));
        listener.Start();
        ended = () => Interlocked.Read(ref count);
        return listener;
    }

    private static async Task EventuallyAsync(Func<Task<bool>> condition, string what)
    {
        var deadline = DateTime.UtcNow + Bound;
        while (!await condition())
        {
            Assert.True(DateTime.UtcNow < deadline, $"Never happened: {what}");
            await Task.Delay(20);
        }
    }

    /// <summary>
    /// A clock that says when the hub's 10 s sweep is waiting on it: the hub starts its sweeps in the
    /// background, and a pass is only due once its timer exists.
    /// </summary>
    private sealed class SweepClock : FakeTimeProvider
    {
        private readonly TaskCompletionSource _armed = new(TaskCreationOptions.RunContinuationsAsynchronously);

        public Task SweepArmed => _armed.Task;

        public override ITimer CreateTimer(TimerCallback callback, object? state, TimeSpan dueTime, TimeSpan period)
        {
            var timer = base.CreateTimer(callback, state, dueTime, period);
            if (period == TimeSpan.FromSeconds(10)) _armed.TrySetResult();
            return timer;
        }
    }
}
