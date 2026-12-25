using System.Collections.Concurrent;
using System.Net;
using System.Net.Http.Json;
using Microsoft.AspNetCore.TestHost;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging.Abstractions;
using Microsoft.Extensions.Time.Testing;
using TransportR.Client;
using TransportR.Client.Auth;
using TransportR.Client.Configuration;
using TransportR.Client.Internal;
using TransportR.Serialization.MessagePack;
using TransportR.Tests.Infrastructure;

namespace TransportR.Tests;

/// <summary>
/// How long a token is reused before another is asked for, by each of the two places that hold one.
/// </summary>
/// <remarks>
/// The client's own goes with every request, each segment of a write stream included, until it expires:
/// the renewal replaces it ahead of that, and no request waits for it. The cache of <c>WithClientCredentials</c>
/// is what the renewal asks, so it gives the token up earlier: at the threshold ahead of its expiry, or once
/// half of what was left of it when it was obtained is gone, whichever is later.
/// </remarks>
public class TokenReuseTests
{
    private static readonly DateTimeOffset Start = new(2030, 1, 1, 0, 0, 0, TimeSpan.Zero);

    [Theory]
    [InlineData(60, 55)]
    [InlineData(8, 4)]
    [InlineData(4, 2)]
    public async Task ACachedToken_IsReusedUntilAnotherIsDue_WhateverItsLifetime(int lifetimeMinutes, int dueAfterMinutes)
    {
        var clock = new FakeTimeProvider(Start);
        var issued = 0;
        using var credentials = new ClientCredentialsTokenProvider(
            new ClientCredentialsOptions { TokenEndpoint = "http://idp/connect/token", ClientId = "id", ClientSecret = "secret" },
            httpClient: new HttpClient(new IdentityProvider(
                () => StubJwt.Create($"token-{++issued}", clock.GetUtcNow().UtcDateTime.AddMinutes(lifetimeMinutes), "group"))),
            timeProvider: clock);

        var first = await credentials.GetTokenAsync();
        clock.Advance(TimeSpan.FromMinutes(dueAfterMinutes) - TimeSpan.FromSeconds(1));
        for (var i = 0; i < 20; i++) Assert.Equal(first, await credentials.GetTokenAsync());
        Assert.Equal(1, issued);

        clock.Advance(TimeSpan.FromSeconds(2));
        var second = await credentials.GetTokenAsync();
        Assert.NotEqual(first, second);
        for (var i = 0; i < 20; i++) Assert.Equal(second, await credentials.GetTokenAsync());
        Assert.Equal(2, issued);
    }

    [Theory]
    [InlineData(60)]
    [InlineData(4)]
    public async Task ATokenTheClientHolds_IsPresentedUntilItExpires_WithoutAskingTheProvider(int lifetimeMinutes)
    {
        var clock = new FakeTimeProvider(Start);
        var issued = 0;
        await using var channel = ChannelOver(clock,
            () => StubJwt.Create($"token-{++issued}", clock.GetUtcNow().UtcDateTime.AddMinutes(lifetimeMinutes), "group"));

        var first = await channel.Tokens.GetAsync();
        clock.Advance(TimeSpan.FromMinutes(lifetimeMinutes) - TimeSpan.FromSeconds(1));
        for (var i = 0; i < 20; i++) Assert.Equal(first, await channel.Tokens.GetAsync());
        Assert.Equal(1, issued);

        clock.Advance(TimeSpan.FromSeconds(1));
        var second = await channel.Tokens.GetAsync();
        Assert.NotEqual(first, second);
        for (var i = 0; i < 20; i++) Assert.Equal(second, await channel.Tokens.GetAsync());
        Assert.Equal(2, issued);
    }

    /// <summary>A provider that hands an expired token back is asked at each request, so that the next one is taken as soon as there is one.</summary>
    [Fact]
    public async Task AnExpiredTokenTheProviderHandsBack_IsAskedForAgain()
    {
        var clock = new FakeTimeProvider(Start);
        var asked = 0;
        var current = StubJwt.Create("old", Start.UtcDateTime.AddMinutes(60), "group");
        await using var channel = ChannelOver(clock, () => { asked++; return current; });

        await channel.Tokens.GetAsync();
        clock.Advance(TimeSpan.FromMinutes(61));
        for (var i = 0; i < 3; i++) await channel.Tokens.GetAsync();
        Assert.Equal(4, asked);

        current = StubJwt.Create("new", Start.UtcDateTime.AddMinutes(120), "group");
        for (var i = 0; i < 3; i++) Assert.Equal(current, await channel.Tokens.GetAsync());
        Assert.Equal(5, asked);
    }

    [Fact]
    public async Task AProviderThatGaveNoToken_IsAskedAgain()
    {
        var token = StubJwt.Create("late", Start.UtcDateTime.AddMinutes(60), "group");
        var asked = 0;
        await using var channel = ChannelOver(new FakeTimeProvider(Start), () => ++asked == 1 ? null! : token);

        Assert.Null(await channel.Tokens.GetAsync());
        Assert.Equal(token, await channel.Tokens.GetAsync());
    }

    /// <summary>
    /// The renewal starts ahead of the expiry so that a client outlives an identity provider out of reach for
    /// that long. One that accepts the request and never answers must not hold what the client sends
    /// meanwhile: without its presence heartbeats the hub closes its stream of events, and without its segments
    /// a transfer stands still.
    /// </summary>
    [Fact]
    public async Task WhileTheIdentityProviderIsSilent_ATokenStillGood_CarriesTheHeartbeatsAndTheTransfer()
    {
        using var host = AuthenticatedHubServerFactory.CreateHost();
        var requests = new RequestLog(host.GetTestServer().CreateHandler());
        var clock = new FakeTimeProvider(DateTimeOffset.UtcNow);
        var asked = 0;
        var token = StubJwt.Create("sender", DateTime.UtcNow.AddMinutes(60), AuthenticatedHubServerFactory.DefaultGroup);
        await using var sender = TestClients.Create(requests, "http://localhost",
            ct => Interlocked.Increment(ref asked) == 1 ? Task.FromResult(token) : Never(ct), options => options.TimeProvider = clock);
        await using var receiver = TestClients.Create(host.GetTestServer().CreateHandler(), "http://localhost",
            new TokenSource("receiver", TimeSpan.FromHours(1)).GetAsync);
        var started = new TaskCompletionSource<Receive<string>>(TaskCreationOptions.RunContinuationsAsynchronously);
        receiver.OnTransferStarted(receive => { started.TrySetResult(receive); return Task.CompletedTask; });

        // Connected ten seconds before the token is due, so that the renewal is armed on what is left of it
        // then, and only the requests meet a token that is due.
        await sender.Channel.Tokens.GetAsync();
        clock.Advance(TimeSpan.FromMinutes(55) - TimeSpan.FromSeconds(10));
        await sender.ConnectAsync().WaitAsync(Patience);
        await receiver.ConnectAsync().WaitAsync(Patience);
        await using var send = await sender.InitTransferAsync(receiver.ClientId, batchSize: 10).WaitAsync(Patience);
        await using var receive = await started.Task.WaitAsync(Patience);

        clock.Advance(TimeSpan.FromSeconds(15));
        await requests.SawAsync($"/{WireRoutes.PresenceSegment}/");

        var expected = Enumerable.Range(0, 95).Select(i => $"item-{i}").ToList();
        var items = new List<string>();
        var consumer = Task.Run(async () => { await foreach (var item in receive.ReceiveAsync()) items.Add(item); });
        await send.SendAsync(expected).WaitAsync(Patience);
        await send.CompleteAsync().WaitAsync(Patience);
        await consumer.WaitAsync(Patience);

        Assert.Equal(expected, items);
        Assert.Equal(1, Volatile.Read(ref asked));
    }

    private static readonly TimeSpan Patience = TimeSpan.FromSeconds(10);

    private static async Task<string> Never(CancellationToken cancellationToken)
    {
        await Task.Delay(Timeout.Infinite, cancellationToken);
        throw new OperationCanceledException(cancellationToken);
    }

    /// <summary>Tells when a request whose path holds a given text has been sent.</summary>
    private sealed class RequestLog(HttpMessageHandler inner) : DelegatingHandler(inner)
    {
        private readonly ConcurrentQueue<string> _paths = new();

        public async Task SawAsync(string text)
        {
            bool Seen() => _paths.Any(path => path.Contains(text, StringComparison.Ordinal));
            for (var i = 0; i < 1000 && !Seen(); i++) await Task.Delay(10);
            Assert.True(Seen(), $"No request to {text} was sent.");
        }

        protected override Task<HttpResponseMessage> SendAsync(HttpRequestMessage request, CancellationToken cancellationToken)
        {
            _paths.Enqueue(request.RequestUri!.AbsolutePath);
            return base.SendAsync(request, cancellationToken);
        }
    }

    /// <summary>
    /// A hub can refuse a token that is not due: revoked, or signed with a key since withdrawn. What asks
    /// for another after a 401 must get another, and not the one the cache of
    /// <c>WithClientCredentials</c> would hand out until it is due.
    /// </summary>
    [Theory]
    [InlineData("items")]
    [InlineData("bytes")]
    public async Task ATokenTheHubRefused_IsNotHandedOutAgain_ByWithClientCredentials(string client)
    {
        var issued = 0;
        var idp = new HttpClient(new IdentityProvider(
            () => StubJwt.Create($"token-{++issued}", DateTime.UtcNow.AddMinutes(60), "group")));
        var (channel, disposable) = Build(client, idp);
        await using var _ = disposable;

        var refused = await channel.Tokens.GetAsync();
        var renewed = await channel.Tokens.ReplaceRefusedAsync(refused, CancellationToken.None);

        Assert.NotEqual(refused, renewed);
        Assert.Equal(renewed, await channel.Tokens.GetAsync());
        Assert.Equal(2, issued);
    }

    /// <summary>An identity provider out of reach when a token is refused costs that token's renewal, not the next one's.</summary>
    [Fact]
    public async Task ATokenTheHubRefused_WhileTheIdentityProviderIsDown_IsReplacedOnceItAnswers()
    {
        var issued = 0;
        var down = false;
        var idp = new HttpClient(new IdentityProvider(() => down
            ? throw new HttpRequestException("The identity provider is down.")
            : StubJwt.Create($"token-{++issued}", DateTime.UtcNow.AddMinutes(60), "group")));
        var (channel, disposable) = Build("items", idp);
        await using var _ = disposable;
        var refused = await channel.Tokens.GetAsync();

        down = true;
        Assert.Null(await channel.Tokens.ReplaceRefusedAsync(refused, CancellationToken.None));

        down = false;
        var renewed = await channel.Tokens.ReplaceRefusedAsync(refused, CancellationToken.None);
        Assert.NotNull(renewed);
        Assert.NotEqual(refused, renewed);
    }

    /// <summary>Two streams refused on the same token ask one after the other: the second keeps what the first obtained.</summary>
    [Fact]
    public async Task ForgettingAToken_KeepsOneObtainedSince()
    {
        var issued = 0;
        using var credentials = new ClientCredentialsTokenProvider(
            new ClientCredentialsOptions { TokenEndpoint = "http://idp/connect/token", ClientId = "id", ClientSecret = "secret" },
            httpClient: new HttpClient(new IdentityProvider(
                () => StubJwt.Create($"token-{++issued}", DateTime.UtcNow.AddMinutes(60), "group"))));
        var refused = await credentials.GetTokenAsync();

        credentials.Forget(refused);
        var renewed = await credentials.GetTokenAsync();
        credentials.Forget(refused);

        Assert.Equal(renewed, await credentials.GetTokenAsync());
        Assert.Equal(2, issued);
    }

    private static (ControlChannel Channel, IAsyncDisposable Client) Build(string client, HttpClient idp)
    {
        if (client == "bytes")
        {
            var bytes = new ByteStreamClientBuilder(4096).WithUrl("http://hub")
                .WithClientCredentials("http://idp/connect/token", "id", "secret", httpClient: idp).Build();
            return (bytes.Channel, bytes);
        }

        var items = new TransportRClientBuilder<string>().WithUrl("http://hub").WithMessagePackSerialization()
            .WithClientCredentials("http://idp/connect/token", "id", "secret", httpClient: idp).Build();
        return (items.Channel, items);
    }

    private static ControlChannel ChannelOver(TimeProvider clock, Func<string> issue) =>
        new("http://hub", Guid.NewGuid(), new HttpClient(), new ClientOptions { TimeProvider = clock }, NullLogger.Instance,
            tokenProvider: _ => Task.FromResult(issue()));

    private sealed class IdentityProvider(Func<string> issue) : HttpMessageHandler
    {
        protected override Task<HttpResponseMessage> SendAsync(HttpRequestMessage request, CancellationToken cancellationToken) =>
            Task.FromResult(new HttpResponseMessage(HttpStatusCode.OK)
            {
                Content = JsonContent.Create(new Dictionary<string, string> { ["access_token"] = issue() })
            });
    }
}
