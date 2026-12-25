using System.Net;
using System.Net.Http.Json;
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
/// How long a token is reused before another is asked for: until the threshold ahead of its expiry, or
/// until half of what was left of it when it was obtained is gone, whichever is later.
/// </summary>
/// <remarks>
/// Two places hold one. The client's own goes with every request, each segment of a write stream
/// included; the cache of <c>WithClientCredentials</c> asks the identity provider each time it misses.
/// </remarks>
public class TokenReuseTests
{
    private static readonly DateTimeOffset Start = new(2030, 1, 1, 0, 0, 0, TimeSpan.Zero);

    [Theory]
    [InlineData("channel", 60, 55)]
    [InlineData("channel", 8, 4)]
    [InlineData("channel", 4, 2)]
    [InlineData("client credentials", 60, 55)]
    [InlineData("client credentials", 8, 4)]
    [InlineData("client credentials", 4, 2)]
    public async Task AToken_IsReusedUntilAnotherIsDue_WhateverItsLifetime(string holder, int lifetimeMinutes, int dueAfterMinutes)
    {
        var clock = new FakeTimeProvider(Start);
        var issued = 0;
        string Issue() => StubJwt.Create($"token-{++issued}", clock.GetUtcNow().UtcDateTime.AddMinutes(lifetimeMinutes), "group");

        await using var channel = ChannelOver(clock, Issue);
        using var credentials = new ClientCredentialsTokenProvider(
            new ClientCredentialsOptions { TokenEndpoint = "http://idp/connect/token", ClientId = "id", ClientSecret = "secret" },
            httpClient: new HttpClient(new IdentityProvider(Issue)),
            timeProvider: clock);
        Func<Task<string?>> ask = holder == "channel" ? () => channel.Tokens.GetAsync() : async () => await credentials.GetTokenAsync();

        var first = await ask();
        clock.Advance(TimeSpan.FromMinutes(dueAfterMinutes) - TimeSpan.FromSeconds(1));
        for (var i = 0; i < 20; i++) Assert.Equal(first, await ask());
        Assert.Equal(1, issued);

        clock.Advance(TimeSpan.FromSeconds(2));
        var second = await ask();
        Assert.NotEqual(first, second);
        for (var i = 0; i < 20; i++) Assert.Equal(second, await ask());
        Assert.Equal(2, issued);
    }

    /// <summary>
    /// A provider that caches longer than the client waits hands the same token back: it stays due, so
    /// that the next one is taken as soon as there is one.
    /// </summary>
    [Fact]
    public async Task ATokenTheProviderHandsBack_StaysDue()
    {
        var clock = new FakeTimeProvider(Start);
        var asked = 0;
        var current = StubJwt.Create("old", Start.UtcDateTime.AddMinutes(60), "group");
        await using var channel = ChannelOver(clock, () => { asked++; return current; });

        await channel.Tokens.GetAsync();
        clock.Advance(TimeSpan.FromMinutes(56));
        for (var i = 0; i < 3; i++) await channel.Tokens.GetAsync();
        Assert.Equal(4, asked);

        current = StubJwt.Create("new", Start.UtcDateTime.AddMinutes(120), "group");
        for (var i = 0; i < 3; i++) Assert.Equal(current, await channel.Tokens.GetAsync());
        Assert.Equal(5, asked);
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
