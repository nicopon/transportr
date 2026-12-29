using System.Net;
using System.Net.Http.Json;
using Microsoft.AspNetCore.TestHost;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.DependencyInjection.Extensions;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Time.Testing;
using TransportR.Hub;
using TransportR.Hub.Interfaces;
using TransportR.Hub.Services;
using TransportR.Protocol;
using TransportR.Tests.Infrastructure;

namespace TransportR.Tests;

/// <summary>
/// What becomes of a transfer whose hub cannot reach the state store for a while. A store out of reach
/// refuses the requests that would show the transfer alive.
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

    private static IHost CreateHost(
        OutageStore store,
        TimeProvider clock,
        Action<DataPlaneConfiguration> configure) =>
        TestHubServerFactory.CreateHost(services =>
        {
            services.AddSingleton(clock);
            services.Replace(ServiceDescriptor.Singleton<IStateStore>(store));
            services.Configure<DataPlaneConfiguration>(configure);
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
