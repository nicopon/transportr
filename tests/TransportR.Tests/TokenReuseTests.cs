using System.Net;
using System.Net.Http.Json;
using Microsoft.Extensions.Logging.Abstractions;
using Microsoft.Extensions.Time.Testing;
using TransportR.Client.Auth;
using TransportR.Client.Configuration;
using TransportR.Client.Internal;
using TransportR.Tests.Infrastructure;

namespace TransportR.Tests;

/// <summary>
/// How long a token is reused before another is asked for: until the threshold ahead of its expiry, or
/// until half of what was left of it when it was obtained is gone, whichever is later.
/// </summary>
/// <remarks>
/// Two places hold one. The control channel's goes with every request, each segment of a write stream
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
        Func<Task<string?>> ask = holder == "channel" ? () => channel.GetAccessTokenAsync() : async () => await credentials.GetTokenAsync();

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

        await channel.GetAccessTokenAsync();
        clock.Advance(TimeSpan.FromMinutes(56));
        for (var i = 0; i < 3; i++) await channel.GetAccessTokenAsync();
        Assert.Equal(4, asked);

        current = StubJwt.Create("new", Start.UtcDateTime.AddMinutes(120), "group");
        for (var i = 0; i < 3; i++) Assert.Equal(current, await channel.GetAccessTokenAsync());
        Assert.Equal(5, asked);
    }

    private static ControlChannel ChannelOver(TimeProvider clock, Func<string> issue) =>
        new("http://hub", Guid.NewGuid(), new HttpClient(), new ClientOptions { TimeProvider = clock }, NullLogger.Instance,
            tokenProvider: () => Task.FromResult(issue()));

    private sealed class IdentityProvider(Func<string> issue) : HttpMessageHandler
    {
        protected override Task<HttpResponseMessage> SendAsync(HttpRequestMessage request, CancellationToken cancellationToken) =>
            Task.FromResult(new HttpResponseMessage(HttpStatusCode.OK)
            {
                Content = JsonContent.Create(new Dictionary<string, string> { ["access_token"] = issue() })
            });
    }
}
