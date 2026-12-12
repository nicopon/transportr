using Microsoft.AspNetCore.TestHost;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using TransportR.Client;
using TransportR.Client.Internal;
using TransportR.Hub;
using TransportR.Hub.Services;
using TransportR.Serialization.MessagePack;
using TransportR.Tests.Infrastructure;

namespace TransportR.Tests;

/// <summary>
/// A client that is connected and idle for longer than its token lives is still a client: its token
/// provider can give it a new one, and nothing about the connection has changed.
/// </summary>
public class TokenRenewalTests
{
    private static readonly TimeSpan Lifetime = TimeSpan.FromSeconds(3);

    // A twelve-second token is renewed about nine seconds in, after two refused asks. A loaded CI
    // runner can hold timers back for seconds, so the window leaves room well past that.
    private static readonly TimeSpan RetriedRenewalWindow = TimeSpan.FromSeconds(30);

    [Fact]
    public async Task ClientWithinItsTokenLifetime_CanOpenATransfer()
    {
        // The control: the same flow with nothing to outlive, so that the test below can only be
        // red for the token.
        await OpenTransferAfterIdleAsync(senderLifetime: TimeSpan.FromHours(1), idle: TimeSpan.FromSeconds(1));
    }

    [Fact]
    public async Task IdleClient_PastItsTokenLifetime_CanStillOpenATransfer()
    {
        await OpenTransferAfterIdleAsync(senderLifetime: Lifetime, idle: Lifetime + TimeSpan.FromSeconds(1));
    }

    private static async Task OpenTransferAfterIdleAsync(TimeSpan senderLifetime, TimeSpan idle)
    {
        using var host = AuthenticatedHubServerFactory.CreateHost();
        var handler = host.GetTestServer().CreateHandler();

        // The receiver's token outlives the test, so a refusal can only be the sender's.
        var senderTokens = new TokenSource("sender-principal", senderLifetime);
        var receiverTokens = new TokenSource("receiver-principal", TimeSpan.FromHours(1));

        // The beat is shorter than the token's life: whatever carries a new token to the hub has
        // several chances to do so before the old one runs out.
        await using var sender = TestClients.Create(handler, "http://localhost", senderTokens.GetAsync,
            options => options.PresenceHeartbeatInterval = TimeSpan.FromSeconds(1));
        await using var receiver = TestClients.Create(handler, "http://localhost", receiverTokens.GetAsync);

        var receiveHandle = new TaskCompletionSource<Receive<string>>(TaskCreationOptions.RunContinuationsAsynchronously);
        receiver.OnTransferStarted(receive => { receiveHandle.TrySetResult(receive); return Task.CompletedTask; });

        await sender.ConnectAsync();
        await receiver.ConnectAsync();

        // Connected, and doing nothing.
        await Task.Delay(idle);

        await using var send = await sender.InitTransferAsync(receiver.ClientId, batchSize: 10);
        await using var receive = await receiveHandle.Task.WaitAsync(TimeSpan.FromSeconds(10));

        Assert.Equal(send.TransferId, receive.TransferId);
    }

    private static async Task<T> EventuallyAsync<T>(Func<Task<T>> read, Func<T, bool> done, TimeSpan timeout)
    {
        var deadline = DateTime.UtcNow + timeout;
        var value = await read();
        while (!done(value) && DateTime.UtcNow < deadline)
        {
            await Task.Delay(50);
            value = await read();
        }

        return value;
    }

    private static Func<Task<DateTime?>> ExpiryOf(IHost host, Guid clientId) =>
        async () => (await host.Services.GetRequiredService<IStateStore>().GetClientAsync(clientId))?.TokenExpiry;

    [Theory]
    [InlineData(300, 3600, 300)]
    [InlineData(300, 480, 240)]
    [InlineData(300, 20, 10)]
    [InlineData(300, 0, 0)]
    [InlineData(300, -5, 0)]
    public void Advance_IsTheThreshold_CappedAtHalfWhatIsLeft(int thresholdSeconds, int remainingSeconds, int expectedSeconds)
    {
        var advance = TokenRenewer.Advance(TimeSpan.FromSeconds(thresholdSeconds), TimeSpan.FromSeconds(remainingSeconds));

        Assert.Equal(TimeSpan.FromSeconds(expectedSeconds), advance);
    }

    [Fact]
    public async Task Renewal_PresentsANewTokenAheadOfTheExpiry()
    {
        using var host = AuthenticatedHubServerFactory.CreateHost();
        var tokens = new TokenSource("renewing-principal", TimeSpan.FromSeconds(4));
        await using var client = TestClients.Create(host.GetTestServer().CreateHandler(), "http://localhost", tokens.GetAsync);

        await client.ConnectAsync();
        var first = (await ExpiryOf(host, client.ClientId)())!.Value;

        // A token of four seconds is renewed at two: the hub holds a later expiry well before the first is due.
        var renewed = await EventuallyAsync(ExpiryOf(host, client.ClientId), e => e > first.AddSeconds(1), TimeSpan.FromSeconds(3.5));

        Assert.True(renewed > first.AddSeconds(1), $"The hub still holds {renewed:O}; the first token expires at {first:O}.");
    }

    [Fact]
    public async Task Renewal_ArmsItselfOnTheHubsExpiry_WhenTheClientCannotReadItsOwnToken()
    {
        using var host = AuthenticatedHubServerFactory.CreateHost();
        var tokens = new TokenSource("opaque-principal", TimeSpan.FromSeconds(4)) { UnreadableByClients = true };
        await using var client = TestClients.Create(host.GetTestServer().CreateHandler(), "http://localhost", tokens.GetAsync);

        await client.ConnectAsync();
        var first = (await ExpiryOf(host, client.ClientId)())!.Value;

        var renewed = await EventuallyAsync(ExpiryOf(host, client.ClientId), e => e > first.AddSeconds(1), TimeSpan.FromSeconds(3.5));

        Assert.True(renewed > first.AddSeconds(1), $"The hub still holds {renewed:O}; the first token expires at {first:O}.");
    }

    [Fact]
    public async Task Renewal_KeepsTryingWhileTheProviderFails_AndKeepsTheOldTokenMeanwhile()
    {
        using var host = AuthenticatedHubServerFactory.CreateHost();
        var tokens = new TokenSource("flaky-principal", TimeSpan.FromSeconds(12));
        var calls = 0;

        // The connection asks once, and the first push presents what it got: the two asks that follow
        // are the renewal's.
        Task<string> Provider(CancellationToken ct) => Interlocked.Increment(ref calls) is 2 or 3
            ? throw new InvalidOperationException("The identity provider is down.")
            : tokens.GetAsync(ct);

        await using var client = TestClients.Create(host.GetTestServer().CreateHandler(), "http://localhost", Provider);
        await client.ConnectAsync();
        var first = (await ExpiryOf(host, client.ClientId)())!.Value;

        var renewed = await EventuallyAsync(ExpiryOf(host, client.ClientId), e => e > first.AddSeconds(1), RetriedRenewalWindow);

        Assert.True(renewed > first.AddSeconds(1), $"Never renewed ({calls} calls); the hub still holds {renewed:O}.");
        Assert.True(calls >= 4, $"The provider was asked {calls} times.");
    }

    [Fact]
    public async Task Renewal_KeepsAskingWhileTheProviderReturnsTheTokenItGaveBefore()
    {
        // WithClientCredentials caches a token until its own threshold. Until then a renewal gets the
        // token the hub already holds, which renews nothing.
        using var host = AuthenticatedHubServerFactory.CreateHost();
        var tokens = new TokenSource("caching-principal", TimeSpan.FromSeconds(12));
        string? cached = null;
        var calls = 0;

        // The connection asks once, and the first push presents what it got: the fourth call is the third
        // time the renewer asks for a new token.
        async Task<string> Provider(CancellationToken ct)
        {
            var n = Interlocked.Increment(ref calls);
            if (cached == null || n >= 4) cached = await tokens.GetAsync(ct);
            return cached;
        }

        await using var client = TestClients.Create(host.GetTestServer().CreateHandler(), "http://localhost", Provider);
        await client.ConnectAsync();
        var first = (await ExpiryOf(host, client.ClientId)())!.Value;

        var renewed = await EventuallyAsync(ExpiryOf(host, client.ClientId), e => e > first.AddSeconds(1), RetriedRenewalWindow);

        Assert.True(renewed > first.AddSeconds(1), $"Never renewed ({calls} calls); the hub still holds {renewed:O}.");
        Assert.True(calls >= 4, $"The provider was asked {calls} times.");
    }

    [Fact]
    public async Task Renewal_StopsWithTheClient()
    {
        using var host = AuthenticatedHubServerFactory.CreateHost();
        var tokens = new TokenSource("leaving-principal", TimeSpan.FromSeconds(2));
        var client = TestClients.Create(host.GetTestServer().CreateHandler(), "http://localhost", tokens.GetAsync);
        await client.ConnectAsync();

        await client.DisposeAsync();
        var asked = tokens.Calls;
        await Task.Delay(TimeSpan.FromSeconds(2.5));

        Assert.Equal(asked, tokens.Calls);
    }

    [Fact]
    public async Task ClientBuiltThroughThePublicBuilder_RenewsWithItsDefaults()
    {
        // The public constructor is what an application uses, and nothing in it is tuned for a short
        // token. The first token lives four seconds and the client is idle for five.
        await using var host = await AuthenticatedHubServerFactory.StartLoopbackAsync();
        var senderTokens = new TokenSource("builder-sender", TimeSpan.FromSeconds(4));
        var receiverTokens = new TokenSource("builder-receiver", TimeSpan.FromHours(1));

        await using var sender = new TransportRClientBuilder<string>()
            .WithUrl(host.BaseUrl)
            .WithSerializer(new MessagePackBatchSerializer<string>())
            .WithTokenProvider(senderTokens.GetAsync)
            .WithMaxInFlightBatches(4)
            .Build();
        await using var receiver = new TransportRClientBuilder<string>()
            .WithUrl(host.BaseUrl)
            .WithSerializer(new MessagePackBatchSerializer<string>())
            .WithTokenProvider(receiverTokens.GetAsync)
            .WithReceiveCapacity(maxItems: 10)
            .Build();

        var receiveHandle = new TaskCompletionSource<Receive<string>>(TaskCreationOptions.RunContinuationsAsynchronously);
        receiver.OnTransferStarted(receive => { receiveHandle.TrySetResult(receive); return Task.CompletedTask; });

        await sender.ConnectAsync();
        await receiver.ConnectAsync();
        await Task.Delay(TimeSpan.FromSeconds(5));

        await using var send = await sender.InitTransferAsync(receiver.ClientId, batchSize: 10);
        await using var receive = await receiveHandle.Task.WaitAsync(TimeSpan.FromSeconds(10));

        Assert.Equal(send.TransferId, receive.TransferId);
    }

    [Fact]
    public async Task StaticToken_IsSaidToExpire_AtConnect()
    {
        // Nothing can renew it, and the hub closes the connection when it runs out: better said now
        // than found out then.
        using var host = AuthenticatedHubServerFactory.CreateHost();
        var logs = new LogRecorder();
        var token = StubJwt.Create("static-principal", DateTime.UtcNow.AddHours(1), AuthenticatedHubServerFactory.DefaultGroup);

        await using var client = TestClients.Create(
            host.GetTestServer().CreateHandler(), "http://localhost", accessToken: token, logger: logs.Factory.CreateLogger("client"));
        await client.ConnectAsync();

        Assert.True(logs.Has(LogLevel.Warning, "The access token is static and expires at"));
    }

    [Fact]
    public void WithTokenProvider_RefusesNull_OnBothBuilders()
    {
        Assert.Throws<ArgumentNullException>(() => new TransportRClientBuilder<string>().WithTokenProvider(null!));
        Assert.Throws<ArgumentNullException>(() => new ByteStreamClientBuilder(1024).WithTokenProvider(null!));
    }

    [Fact]
    public async Task ConnectAsync_CancelledWhileWaitingForTokenProvider_CancelsProviderImmediately()
    {
        using var host = AuthenticatedHubServerFactory.CreateHost();
        var entered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var observedCancel = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);

        await using var client = new TransportRClientBuilder<string>()
            .WithUrl("http://localhost")
            .WithHttpMessageHandler(host.GetTestServer().CreateHandler())
            .WithWriteTransport(WriteTransportPolicy.SegmentsOnly)
            .WithMessagePackSerialization()
            .WithTokenProvider(async ct =>
            {
                entered.TrySetResult();
                try
                {
                    await Task.Delay(Timeout.Infinite, ct);
                }
                catch (OperationCanceledException)
                {
                    observedCancel.TrySetResult();
                    throw;
                }
                return string.Empty;
            })
            .Build();

        using var cts = new CancellationTokenSource();
        var connectTask = client.ConnectAsync(cancellationToken: cts.Token);
        await entered.Task.WaitAsync(TimeSpan.FromSeconds(5));

        await cts.CancelAsync();

        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => connectTask.WaitAsync(TimeSpan.FromSeconds(5)));
        await observedCancel.Task.WaitAsync(TimeSpan.FromSeconds(5));
    }

    [Fact]
    public async Task RefreshRegistrationAsync_CancelledWhileWaitingForTokenProvider_CancelsProviderImmediately()
    {
        using var host = AuthenticatedHubServerFactory.CreateHost();
        var tokens = new TokenSource("refresh-cancel-principal", TimeSpan.FromHours(1));
        var calls = 0;
        var enteredSecond = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var observedCancel = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);

        await using var client = new TransportRClientBuilder<string>()
            .WithUrl("http://localhost")
            .WithHttpMessageHandler(host.GetTestServer().CreateHandler())
            .WithWriteTransport(WriteTransportPolicy.SegmentsOnly)
            .WithMessagePackSerialization()
            .WithTokenProvider(async ct =>
            {
                if (Interlocked.Increment(ref calls) == 1)
                {
                    return await tokens.GetAsync(ct);
                }

                enteredSecond.TrySetResult();
                try
                {
                    await Task.Delay(Timeout.Infinite, ct);
                }
                catch (OperationCanceledException)
                {
                    observedCancel.TrySetResult();
                    throw;
                }
                return string.Empty;
            })
            .Build();

        await client.ConnectAsync();

        using var cts = new CancellationTokenSource();
        var refreshTask = client.RefreshRegistrationAsync(cts.Token);
        await enteredSecond.Task.WaitAsync(TimeSpan.FromSeconds(5));

        await cts.CancelAsync();

        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => refreshTask.WaitAsync(TimeSpan.FromSeconds(5)));
        await observedCancel.Task.WaitAsync(TimeSpan.FromSeconds(5));
    }

    [Fact]
    public async Task DisposeAsync_WhileTokenRenewerIsWaitingForTokenProvider_CancelsProviderAndCompletesPromptly()
    {
        using var host = AuthenticatedHubServerFactory.CreateHost();
        var tokens = new TokenSource("dispose-cancel-principal", TimeSpan.FromSeconds(2));
        var calls = 0;
        var enteredRenewal = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var observedCancel = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);

        var client = new TransportRClientBuilder<string>()
            .WithUrl("http://localhost")
            .WithHttpMessageHandler(host.GetTestServer().CreateHandler())
            .WithWriteTransport(WriteTransportPolicy.SegmentsOnly)
            .WithMessagePackSerialization()
            .WithTokenRefreshThreshold(TimeSpan.FromSeconds(1))
            .WithTokenProvider(async ct =>
            {
                if (Interlocked.Increment(ref calls) == 1)
                {
                    return await tokens.GetAsync(ct);
                }

                enteredRenewal.TrySetResult();
                try
                {
                    await Task.Delay(Timeout.Infinite, ct);
                }
                catch (OperationCanceledException)
                {
                    observedCancel.TrySetResult();
                    throw;
                }
                return string.Empty;
            })
            .Build();

        await client.ConnectAsync();
        await enteredRenewal.Task.WaitAsync(TimeSpan.FromSeconds(10));

        await client.DisposeAsync().AsTask().WaitAsync(TimeSpan.FromSeconds(5));
        await observedCancel.Task.WaitAsync(TimeSpan.FromSeconds(5));
    }
}
