using System.Collections.Concurrent;
using System.Diagnostics;
using System.Net;
using System.Net.Http.Json;
using System.Runtime.CompilerServices;
using System.Text.Json;
using Microsoft.AspNetCore.Builder;
using Microsoft.AspNetCore.Hosting;
using Microsoft.AspNetCore.TestHost;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.DependencyInjection.Extensions;
using Microsoft.Extensions.Diagnostics.HealthChecks;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging.Abstractions;
using Microsoft.Extensions.Options;
using Microsoft.Extensions.Time.Testing;
using TransportR.Client;
using TransportR.Hub;
using TransportR.Hub.Health;
using TransportR.Hub.Interfaces;
using TransportR.Hub.Services;
using TransportR.Protocol;
using TransportR.Serialization.MessagePack;
using TransportR.Tests.Infrastructure;

namespace TransportR.Tests;

public class HubHealthAndDrainTests
{
    [Fact]
    public async Task HealthCheck_IsHealthyNormally_ReportsTheStoreFailureStatus_AndUnhealthyWhenDraining()
    {
        var store = new ToggleFailingStore();
        var drain = new HubDrainState();
        var check = new DataHubHealthCheck(store, drain, HealthStatus.Degraded);

        var healthy = await check.CheckHealthAsync(new HealthCheckContext());
        Assert.Equal(HealthStatus.Healthy, healthy.Status);

        store.Fail = true;
        var failed = await check.CheckHealthAsync(new HealthCheckContext());
        Assert.Equal(HealthStatus.Degraded, failed.Status);

        store.Fail = false;
        drain.BeginDraining();
        var draining = await check.CheckHealthAsync(new HealthCheckContext());
        Assert.Equal(HealthStatus.Unhealthy, draining.Status);
    }

    [Fact]
    public async Task AddDataHubHealthCheck_IntegratesWithHealthCheckService()
    {
        using var host = new HostBuilder()
            .ConfigureWebHost(webBuilder => webBuilder
                .UseTestServer()
                .ConfigureServices(services =>
                {
                    services.AddDataHub().UseDevMode(o => o.AllowAnonymous = true);
                    services.AddHealthChecks().AddDataHub();
                })
                .Configure(app =>
                {
                    app.UseRouting();
                    app.UseEndpoints(endpoints =>
                    {
                        endpoints.MapDataHub(requireAuth: false);
                        endpoints.MapHealthChecks("/health/ready");
                    });
                }))
            .Start();

        var healthService = host.Services.GetRequiredService<HealthCheckService>();
        var report = await healthService.CheckHealthAsync();
        Assert.Equal(HealthStatus.Healthy, report.Status);
        Assert.True(report.Entries.ContainsKey("transportr_hub"));

        using var http = host.GetTestClient();
        using var okResp = await http.GetAsync("/health/ready");
        Assert.Equal(HttpStatusCode.OK, okResp.StatusCode);

        host.Services.GetRequiredService<HubDrainState>().BeginDraining();
        using var drainingResp = await http.GetAsync("/health/ready");
        Assert.Equal(HttpStatusCode.ServiceUnavailable, drainingResp.StatusCode);
    }

    [Theory]
    [InlineData(null, HealthStatus.Degraded, HttpStatusCode.OK)]
    [InlineData(HealthStatus.Unhealthy, HealthStatus.Unhealthy, HttpStatusCode.ServiceUnavailable)]
    public async Task AddDataHubHealthCheck_AStoreThatFails_IsDegradedUnlessTheHostSaysOtherwise(
        HealthStatus? storeFailureStatus, HealthStatus expected, HttpStatusCode readiness)
    {
        var store = new ToggleFailingStore();
        using var host = new HostBuilder()
            .ConfigureWebHost(webBuilder => webBuilder
                .UseTestServer()
                .ConfigureServices(services =>
                {
                    services.AddDataHub().UseDevMode(o => o.AllowAnonymous = true);
                    services.Replace(ServiceDescriptor.Singleton<IStateStore>(store));
                    var checks = services.AddHealthChecks();
                    if (storeFailureStatus is { } status) checks.AddDataHub(storeFailureStatus: status);
                    else checks.AddDataHub();
                })
                .Configure(app =>
                {
                    app.UseRouting();
                    app.UseEndpoints(endpoints => endpoints.MapHealthChecks("/health/ready"));
                }))
            .Start();

        store.Fail = true;
        var report = await host.Services.GetRequiredService<HealthCheckService>().CheckHealthAsync();
        Assert.Equal(expected, report.Entries["transportr_hub"].Status);

        using var http = host.GetTestClient();
        using var response = await http.GetAsync("/health/ready");
        Assert.Equal(readiness, response.StatusCode);
    }

    [Fact]
    public async Task WhenTheHostStops_EventStreamsClose_RegistrationsAreRefused_AndBridgesStay()
    {
        using var host = TestHubServerFactory.CreateHost();
        await using var registered = await RawHub.OpenAsync(host, Guid.NewGuid(), token: null);
        Assert.Equal(HttpStatusCode.OK, registered.Status);
        var bridges = host.Services.GetRequiredService<BridgeManager>();
        bridges.GetOrCreate("transfer-in-flight", ConnectionType.Data);

        host.Services.GetRequiredService<IHostApplicationLifetime>().StopApplication();

        Assert.Null(await registered.NextEventAsync(TimeSpan.FromSeconds(5)));

        await using var refused = await RawHub.OpenAsync(host, Guid.NewGuid(), token: null);
        Assert.Equal(HttpStatusCode.ServiceUnavailable, refused.Status);
        Assert.True(refused.Headers.Contains(WireRoutes.RefusedHeader));

        Assert.Contains(bridges.Bridges.Keys, key => key.StartsWith("transfer-in-flight", StringComparison.Ordinal));
    }

    [Fact]
    public async Task WhenDraining_ClientAndHostTransferInitiationAreRefused()
    {
        using var host = TestHubServerFactory.CreateHost();
        var handler = host.GetTestServer().CreateHandler();

        await using var sender = new TransportRClientBuilder<string>()
            .WithUrl("http://localhost")
            .WithHttpMessageHandler(handler)
            .WithWriteTransport(WriteTransportPolicy.SegmentsOnly)
            .WithMessagePackSerialization()
            .Build();
        await using var receiver = new TransportRClientBuilder<string>()
            .WithUrl("http://localhost")
            .WithHttpMessageHandler(handler)
            .WithWriteTransport(WriteTransportPolicy.SegmentsOnly)
            .WithMessagePackSerialization()
            .Build();

        await sender.ConnectAsync();
        await receiver.ConnectAsync();

        host.Services.GetRequiredService<HubDrainState>().BeginDraining();

        // Client-side InitTransferAsync translates 503 HubError to HubRequestFailureCategory.Refused.
        var clientEx = await Assert.ThrowsAsync<HubRequestFailedException>(() =>
            sender.InitTransferAsync(receiver.ClientId));
        Assert.Equal(HubRequestFailureCategory.Refused, clientEx.Category);

        // Raw HTTP InitTransfer returns 503 Service Unavailable with TransportR-Refused header.
        using var rawClient = host.GetTestClient();
        using var resp = await rawClient.PostAsJsonAsync(
            $"{WireRoutes.ClientBase}/{sender.ClientId}/{WireRoutes.TransfersSegment}",
            new InitTransferRequest(receiver.ClientId, 5000),
            ControlPlane.Json);
        Assert.Equal(HttpStatusCode.ServiceUnavailable, resp.StatusCode);
        Assert.True(resp.Headers.Contains(WireRoutes.RefusedHeader));

        // Host-side ITransferInitiator refuses with HubRequestFailureCategory.Refused.
        var initiator = host.Services.GetRequiredService<ITransferInitiator>();
        var ex = await Assert.ThrowsAsync<HubRequestFailedException>(() =>
            initiator.InitTransferAsync(sender.ClientId, receiver.ClientId, TimeSpan.FromSeconds(5)));
        Assert.Equal(HubRequestFailureCategory.Refused, ex.Category);
    }

    [Fact]
    public async Task WhenDraining_WrongSubjectOrHostOnlyModeStillReceives404_Not503()
    {
        using var authHost = AuthenticatedHubServerFactory.CreateHost();
        var handler = authHost.GetTestServer().CreateHandler();
        await using var sender = new TransportRClientBuilder<string>()
            .WithUrl("http://localhost")
            .WithHttpMessageHandler(handler)
            .WithWriteTransport(WriteTransportPolicy.SegmentsOnly)
            .WithAccessToken(StubJwt.Create("sender-sub", DateTime.UtcNow.AddMinutes(30), AuthenticatedHubServerFactory.DefaultGroup))
            .WithMessagePackSerialization()
            .Build();
        await sender.ConnectAsync();

        authHost.Services.GetRequiredService<HubDrainState>().BeginDraining();

        using var wrongCaller = authHost.GetTestClient();
        wrongCaller.DefaultRequestHeaders.Authorization = new System.Net.Http.Headers.AuthenticationHeaderValue(
            "Bearer",
            StubJwt.Create("other-sub", DateTime.UtcNow.AddMinutes(30), AuthenticatedHubServerFactory.DefaultGroup));
        using var wrongSubjectResp = await wrongCaller.PostAsJsonAsync(
            $"{WireRoutes.ClientBase}/{sender.ClientId}/{WireRoutes.TransfersSegment}",
            new InitTransferRequest(Guid.NewGuid(), 5000),
            ControlPlane.Json);
        Assert.Equal(HttpStatusCode.NotFound, wrongSubjectResp.StatusCode);
        Assert.True(wrongSubjectResp.Headers.Contains(WireRoutes.RefusedHeader));

        using var hostOnlyHub = TestHubServerFactory.CreateHost(services =>
            services.Configure<AccessOptions>(o => o.ClientsMayOpenTransfers = false));
        hostOnlyHub.Services.GetRequiredService<HubDrainState>().BeginDraining();
        using var rawHostOnly = hostOnlyHub.GetTestClient();
        using var hostOnlyResp = await rawHostOnly.PostAsJsonAsync(
            $"{WireRoutes.ClientBase}/{Guid.NewGuid()}/{WireRoutes.TransfersSegment}",
            new InitTransferRequest(Guid.NewGuid(), 5000),
            ControlPlane.Json);
        Assert.Equal(HttpStatusCode.NotFound, hostOnlyResp.StatusCode);
        Assert.True(hostOnlyResp.Headers.Contains(WireRoutes.RefusedHeader));
    }

    [Fact]
    public async Task ADrainThatBeginsWhileAClientsTransferIsOpening_IsA503_AndWritesNothing()
    {
        await using var opening = await DrainedOpening.StartAsync();
        opening.DrainOnceTheReceiverIsLookedUp();

        using var response = await RawHub.SendAsync(opening.Host, HttpMethod.Post, opening.SenderId, WireRoutes.TransfersSegment, token: null,
            new InitTransferRequest(opening.ReceiverId, 5000));

        Assert.True(opening.DrainBegan);
        Assert.Equal(HttpStatusCode.ServiceUnavailable, response.StatusCode);
        Assert.True(response.Headers.Contains(WireRoutes.RefusedHeader));
        Assert.Equal(TransferInitiator.HubShuttingDown, (await response.Content.ReadFromJsonAsync<HubError>(ControlPlane.Json))?.Message);
        Assert.Equal(0, opening.Store.SessionsSaved);
        Assert.Equal(ActivityStatusCode.Error, opening.Span?.Status);
    }

    [Fact]
    public async Task ADrainThatBeginsWhileTheHostsTransferIsOpening_IsRefusedAsAShutdown_AndWritesNothing()
    {
        await using var opening = await DrainedOpening.StartAsync();
        opening.DrainOnceTheReceiverIsLookedUp();
        var initiator = opening.Host.Services.GetRequiredService<ITransferInitiator>();

        var refused = await Assert.ThrowsAsync<HubRequestFailedException>(() =>
            initiator.InitTransferAsync(opening.SenderId, opening.ReceiverId, TimeSpan.FromSeconds(5)));

        Assert.True(opening.DrainBegan);
        Assert.Equal(HubRequestFailureCategory.Refused, refused.Category);
        Assert.Equal(TransferInitiator.HubShuttingDown, refused.Message);
        Assert.Equal(0, opening.Store.SessionsSaved);
        Assert.Equal(ActivityStatusCode.Error, opening.Span?.Status);
    }

    [Fact]
    public async Task ADrainThatBeginsWhileTheReceiverOfAClientsTransferIsAsked_IsA503_AndKeepsNoSession()
    {
        await using var opening = await DrainedOpening.StartAsync();

        var pending = RawHub.SendAsync(opening.Host, HttpMethod.Post, opening.SenderId, WireRoutes.TransfersSegment, token: null,
            new InitTransferRequest(opening.ReceiverId, 30_000));
        var asked = await opening.ReceiverAskedAsync();
        opening.StopTheHost();
        using var response = await pending.WaitAsync(TimeSpan.FromSeconds(10));

        Assert.Equal(HttpStatusCode.ServiceUnavailable, response.StatusCode);
        Assert.True(response.Headers.Contains(WireRoutes.RefusedHeader));
        Assert.Equal(TransferInitiator.HubShuttingDown, (await response.Content.ReadFromJsonAsync<HubError>(ControlPlane.Json))?.Message);
        await opening.AssertNothingIsKeptOfAsync(asked.TransferId);
        Assert.Equal(ActivityStatusCode.Error, opening.Span?.Status);
    }

    [Fact]
    public async Task ADrainThatBeginsWhileTheReceiverOfTheHostsTransferIsAsked_IsRefusedAsAShutdown_AndKeepsNoSession()
    {
        await using var opening = await DrainedOpening.StartAsync();
        var initiator = opening.Host.Services.GetRequiredService<ITransferInitiator>();

        var pending = initiator.InitTransferAsync(opening.SenderId, opening.ReceiverId, TimeSpan.FromSeconds(30));
        var asked = await opening.ReceiverAskedAsync();
        opening.StopTheHost();
        var refused = await Assert.ThrowsAsync<HubRequestFailedException>(() => pending.WaitAsync(TimeSpan.FromSeconds(10)));

        Assert.Equal(HubRequestFailureCategory.Refused, refused.Category);
        Assert.Equal(TransferInitiator.HubShuttingDown, refused.Message);
        await opening.AssertNothingIsKeptOfAsync(asked.TransferId);
        Assert.Equal(ActivityStatusCode.Error, opening.Span?.Status);
    }

    [Fact]
    public async Task ADrainThatBeginsWhileTheSenderOfTheHostsTransferIsAsked_KeepsTheCategoryOfASenderOutOfReach()
    {
        await using var opening = await DrainedOpening.StartAsync();
        var initiator = opening.Host.Services.GetRequiredService<ITransferInitiator>();

        var pending = initiator.InitTransferAsync(opening.SenderId, opening.ReceiverId, TimeSpan.FromSeconds(30));
        var asked = await opening.ReceiverAskedAsync();
        using var reply = await RawHub.SendAsync(opening.Host, HttpMethod.Post, opening.ReceiverId,
            $"{WireRoutes.RepliesSegment}/{asked.RequestId}", token: null, new CallbackReply(CallbackOutcome.Accepted));
        Assert.Equal(HttpStatusCode.NoContent, reply.StatusCode);
        await opening.SenderAskedAsync();
        opening.StopTheHost();
        var refused = await Assert.ThrowsAsync<HubRequestFailedException>(() => pending.WaitAsync(TimeSpan.FromSeconds(10)));

        Assert.Equal(HubRequestFailureCategory.TargetRefusedOrFailedToPrepare, refused.Category);
        await opening.AssertNothingIsKeptOfAsync(asked.TransferId);
    }

    [Fact]
    public async Task HealthCheck_HonorsConfiguredFailureStatus_AndTimeoutObservesLateFault()
    {
        var store = new ToggleFailingStore();
        var drain = new HubDrainState();
        var check = new DataHubHealthCheck(store, drain, HealthStatus.Degraded);
        var degradedRegistration = new HealthCheckRegistration("transportr_hub", check, HealthStatus.Degraded, null);
        var degradedContext = new HealthCheckContext { Registration = degradedRegistration };

        store.Fail = true;
        var failed = await check.CheckHealthAsync(degradedContext);
        Assert.Equal(HealthStatus.Degraded, failed.Status);

        store.Fail = false;
        drain.BeginDraining();
        var draining = await check.CheckHealthAsync(degradedContext);
        Assert.Equal(HealthStatus.Degraded, draining.Status);

        // Timed-out store probe must observe late exceptions instead of surfacing UnobservedTaskException.
        // The event is the process's: the tests running beside this one raise it for tasks of their own.
        var lateFailure = new InvalidOperationException("late store failure");
        var unobserved = 0;
        EventHandler<UnobservedTaskExceptionEventArgs> onUnobserved = (_, e) =>
        {
            if (!e.Exception.Flatten().InnerExceptions.Contains(lateFailure)) return;
            Interlocked.Increment(ref unobserved);
            e.SetObserved();
        };
        TaskScheduler.UnobservedTaskException += onUnobserved;
        try
        {
            await FailAfterTheTimeoutAsync(lateFailure);
            await Task.Yield();
            GC.Collect();
            GC.WaitForPendingFinalizers();
            GC.Collect();
            Assert.Equal(0, Volatile.Read(ref unobserved));
        }
        finally
        {
            TaskScheduler.UnobservedTaskException -= onUnobserved;
        }
    }

    /// <summary>
    /// Fails a probe the health check has stopped waiting for. Apart from the test, whose own locals would
    /// keep the failed task alive through the collection that has to find it.
    /// </summary>
    [MethodImpl(MethodImplOptions.NoInlining)]
    private static async Task FailAfterTheTimeoutAsync(Exception lateFailure)
    {
        var pendingProbe = new TaskCompletionSource<ClientRegistration?>(TaskCreationOptions.RunContinuationsAsynchronously);
        var slowCheck = new DataHubHealthCheck(new HangingStore(pendingProbe.Task), new HubDrainState(), HealthStatus.Degraded);
        using var cts = new CancellationTokenSource();
        cts.Cancel();

        await Assert.ThrowsAnyAsync<OperationCanceledException>(() =>
            slowCheck.CheckHealthAsync(new HealthCheckContext(), cts.Token));

        pendingProbe.SetException(lateFailure);
    }

    [Fact]
    public async Task HubDrainService_StopAsync_WaitsUntilBridgesAndTransfersClear_OrTimeoutExpires()
    {
        var clock = new FakeTimeProvider();
        var drain = new HubDrainState();
        var bridges = new BridgeManager(NullLoggerFactory.Instance, clock);
        var transfers = new TransferManager(new InMemoryStateStore(timeProvider: clock), clock);
        using var lifetime = new StubLifetime();

        var service = new HubDrainService(
            drain,
            new ClientStreams(clock),
            bridges,
            transfers,
            Options.Create(new DataPlaneConfiguration { DrainTimeoutSeconds = 5 }),
            lifetime,
            clock,
            NullLogger<HubDrainService>.Instance);

        await service.StartAsync(CancellationToken.None);

        // Open a bridge and start stopping; stop must wait until we remove the bridge.
        bridges.GetOrCreate("t-drain", ConnectionType.Data);
        var stopTask = service.StopAsync(CancellationToken.None);

        Assert.True(drain.IsDraining);
        await Task.Yield();
        Assert.False(stopTask.IsCompleted);

        bridges.TryRemove(BridgeManager.KeyFor("t-drain", ConnectionType.Data), out _);
        clock.Advance(TimeSpan.FromMilliseconds(150));
        await stopTask.WaitAsync(TimeSpan.FromSeconds(3));
    }

    [Fact]
    public async Task HubDrainService_StopAsync_WaitsForActiveTransferWithoutBridges()
    {
        var clock = new FakeTimeProvider();
        var drain = new HubDrainState();
        var bridges = new BridgeManager(NullLoggerFactory.Instance, clock);
        var transfers = new TransferManager(new InMemoryStateStore(timeProvider: clock), clock);
        using var lifetime = new StubLifetime();

        await transfers.RegisterParticipantsAsync("t-handshake", Guid.NewGuid(), Guid.NewGuid());

        var service = new HubDrainService(
            drain,
            new ClientStreams(clock),
            bridges,
            transfers,
            Options.Create(new DataPlaneConfiguration { DrainTimeoutSeconds = 5 }),
            lifetime,
            clock,
            NullLogger<HubDrainService>.Instance);

        var stopTask = service.StopAsync(CancellationToken.None);
        await Task.Yield();
        Assert.False(stopTask.IsCompleted);

        await transfers.RemoveTransferAsync("t-handshake");
        clock.Advance(TimeSpan.FromMilliseconds(150));
        await stopTask.WaitAsync(TimeSpan.FromSeconds(3));
    }

    [Fact]
    public async Task HubDrainService_StopAsync_ReturnsWhenDrainTimeoutElapsesWithOpenBridge()
    {
        var clock = new FakeTimeProvider();
        var drain = new HubDrainState();
        var bridges = new BridgeManager(NullLoggerFactory.Instance, clock);
        var transfers = new TransferManager(new InMemoryStateStore(timeProvider: clock), clock);
        using var lifetime = new StubLifetime();

        var service = new HubDrainService(
            drain,
            new ClientStreams(clock),
            bridges,
            transfers,
            Options.Create(new DataPlaneConfiguration { DrainTimeoutSeconds = 1 }),
            lifetime,
            clock,
            NullLogger<HubDrainService>.Instance);

        bridges.GetOrCreate("t-stuck", ConnectionType.Data);
        var stopTask = service.StopAsync(CancellationToken.None);
        await Task.Yield();
        Assert.False(stopTask.IsCompleted);

        clock.Advance(TimeSpan.FromSeconds(2));
        await stopTask.WaitAsync(TimeSpan.FromSeconds(3));
        Assert.True(drain.IsDraining);
    }

    [Fact]
    public async Task HubDrainService_ApplicationStopping_BeginsDraining_EvenWhenDrainTimeoutIsZero()
    {
        var clock = new FakeTimeProvider();
        var drain = new HubDrainState();
        var bridges = new BridgeManager(NullLoggerFactory.Instance, clock);
        var transfers = new TransferManager(new InMemoryStateStore(timeProvider: clock), clock);
        using var lifetime = new StubLifetime();

        var service = new HubDrainService(
            drain,
            new ClientStreams(clock),
            bridges,
            transfers,
            Options.Create(new DataPlaneConfiguration { DrainTimeoutSeconds = 0 }),
            lifetime,
            clock,
            NullLogger<HubDrainService>.Instance);

        await service.StartAsync(CancellationToken.None);
        Assert.False(drain.IsDraining);

        lifetime.TriggerStopping();
        Assert.True(drain.IsDraining);

        bridges.GetOrCreate("t-nowait", ConnectionType.Data);
        await service.StopAsync(CancellationToken.None).WaitAsync(TimeSpan.FromSeconds(1));
    }

    /// <summary>
    /// A hub with a sender and a receiver registered, that a test stops while a transfer opens between them.
    /// </summary>
    private sealed class DrainedOpening : IAsyncDisposable
    {
        private readonly ActivityListener _listener;
        private readonly ConcurrentQueue<Activity> _spans = new();
        private RawStream? _sender;
        private RawStream? _receiver;

        private DrainedOpening()
        {
            Host = TestHubServerFactory.CreateHost(services => services.Replace(ServiceDescriptor.Singleton<IStateStore>(Store)));
            _listener = new ActivityListener
            {
                ShouldListenTo = source => source.Name == TransportRHubDiagnostics.ActivitySourceName,
                Sample = (ref ActivityCreationOptions<ActivityContext> _) => ActivitySamplingResult.AllDataAndRecorded,
                ActivityStopped = _spans.Enqueue,
            };
            ActivitySource.AddActivityListener(_listener);
        }

        public SessionCountingStore Store { get; } = new();
        public IHost Host { get; }
        public Guid SenderId { get; } = Guid.NewGuid();
        public Guid ReceiverId { get; } = Guid.NewGuid();
        public bool DrainBegan { get; private set; }

        /// <summary>This hub's handshake span, among those of the tests that run beside this one.</summary>
        public Activity? Span => _spans.SingleOrDefault(span => (string?)span.GetTagItem("transportr.sender.id") == SenderId.ToString("D"));

        public static async Task<DrainedOpening> StartAsync()
        {
            var opening = new DrainedOpening();
            opening._sender = await RawHub.OpenAsync(opening.Host, opening.SenderId, token: null);
            opening._receiver = await RawHub.OpenAsync(opening.Host, opening.ReceiverId, token: null);
            return opening;
        }

        /// <summary>After the check that opens a request, before the one that opens the handshake.</summary>
        public void DrainOnceTheReceiverIsLookedUp()
        {
            var drain = Host.Services.GetRequiredService<HubDrainState>();
            Store.ReadingClient = clientId =>
            {
                if (clientId == ReceiverId) DrainBegan |= drain.BeginDraining();
            };
        }

        /// <summary>The drain as a host begins it, which closes the event streams with it.</summary>
        public void StopTheHost() => Host.Services.GetRequiredService<IHostApplicationLifetime>().StopApplication();

        public async Task<ReadyToReceiveEvent> ReceiverAskedAsync()
        {
            var asked = await _receiver!.NextEventAsync(TimeSpan.FromSeconds(5));
            Assert.Equal(ControlPlane.ReadyToReceive, asked?.EventType);
            return JsonSerializer.Deserialize<ReadyToReceiveEvent>(asked!.Value.Data, ControlPlane.Json)!;
        }

        public async Task SenderAskedAsync() =>
            Assert.Equal(ControlPlane.RequestSend, (await _sender!.NextEventAsync(TimeSpan.FromSeconds(5)))?.EventType);

        public async Task AssertNothingIsKeptOfAsync(string transferId)
        {
            Assert.Equal(1, Store.SessionsSaved);
            Assert.Null(await Store.GetSessionAsync(transferId));
            Assert.Null(Host.Services.GetRequiredService<ITransferManager>().GetTransfer(transferId));
        }

        public async ValueTask DisposeAsync()
        {
            if (_sender != null) await _sender.DisposeAsync();
            if (_receiver != null) await _receiver.DisposeAsync();
            Host.Dispose();
            _listener.Dispose();
        }
    }

    private sealed class HangingStore(Task<ClientRegistration?> result) : IStateStore
    {
        public Task<bool> SaveClientAsync(ClientRegistration client) => Task.FromResult(true);
        public Task<ClientRegistration?> GetClientAsync(Guid clientId) => result;
        public Task MarkDisconnectedAsync(string connectionId, DateTime whenUtc) => Task.CompletedTask;
        public Task<ClientRegistration?> GetClientByConnectionIdAsync(string connectionId) => Task.FromResult<ClientRegistration?>(null);
        public Task<ClientRegistration?> RenewClientAsync(Guid clientId, string? expectedSubject, IReadOnlySet<string> groups, DateTime? tokenExpiry) => Task.FromResult<ClientRegistration?>(null);
        public Task<IReadOnlyList<ClientRegistration>> GetAllClientsAsync() => Task.FromResult<IReadOnlyList<ClientRegistration>>([]);
        public Task SaveSessionAsync(TransferSession session) => Task.CompletedTask;
        public Task<TransferSession?> GetSessionAsync(string transferId) => Task.FromResult<TransferSession?>(null);
        public Task<int> CountTransfersOpenedByAsync(Guid senderId) => Task.FromResult(0);
        public Task ExtendSessionExpiryAsync(string transferId, DateTime newExpiry) => Task.CompletedTask;
        public Task DeleteSessionAsync(string transferId) => Task.CompletedTask;
    }

    private sealed class ToggleFailingStore : IStateStore
    {
        public bool Fail { get; set; }

        public Task<bool> SaveClientAsync(ClientRegistration client) => Task.FromResult(true);
        public Task<ClientRegistration?> GetClientAsync(Guid clientId) =>
            Fail ? Task.FromException<ClientRegistration?>(new InvalidOperationException("store down"))
                 : Task.FromResult<ClientRegistration?>(null);
        public Task MarkDisconnectedAsync(string connectionId, DateTime whenUtc) => Task.CompletedTask;
        public Task<ClientRegistration?> GetClientByConnectionIdAsync(string connectionId) => Task.FromResult<ClientRegistration?>(null);
        public Task<ClientRegistration?> RenewClientAsync(Guid clientId, string? expectedSubject, IReadOnlySet<string> groups, DateTime? tokenExpiry) => Task.FromResult<ClientRegistration?>(null);
        public Task<IReadOnlyList<ClientRegistration>> GetAllClientsAsync() => Task.FromResult<IReadOnlyList<ClientRegistration>>([]);
        public Task SaveSessionAsync(TransferSession session) => Task.CompletedTask;
        public Task<TransferSession?> GetSessionAsync(string transferId) => Task.FromResult<TransferSession?>(null);
        public Task<int> CountTransfersOpenedByAsync(Guid senderId) => Task.FromResult(0);
        public Task ExtendSessionExpiryAsync(string transferId, DateTime newExpiry) => Task.CompletedTask;
        public Task DeleteSessionAsync(string transferId) => Task.CompletedTask;
    }

    private sealed class StubLifetime : IHostApplicationLifetime, IDisposable
    {
        private readonly CancellationTokenSource _stopping = new();
        public CancellationToken ApplicationStarted => CancellationToken.None;
        public CancellationToken ApplicationStopping => _stopping.Token;
        public CancellationToken ApplicationStopped => CancellationToken.None;
        public void TriggerStopping() => _stopping.Cancel();
        public void StopApplication() => _stopping.Cancel();
        public void Dispose() => _stopping.Dispose();
    }
}
