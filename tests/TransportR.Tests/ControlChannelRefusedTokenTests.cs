using System.Collections.Concurrent;
using System.Net;
using System.Net.Http.Json;
using Microsoft.AspNetCore.Builder;
using Microsoft.AspNetCore.Hosting;
using Microsoft.AspNetCore.Http;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using TransportR.Client;
using TransportR.Client.Auth;
using TransportR.Client.Configuration;
using TransportR.Client.Internal;
using TransportR.Hub;
using TransportR.Hub.Services;
using TransportR.Serialization.MessagePack;
using TransportR.Tests.Infrastructure;

namespace TransportR.Tests;

/// <summary>
/// A hub that refuses with a 401 a token the client still takes for good (revoked, or signed with a key since
/// withdrawn): the control plane takes another from the provider and sends the request again, once.
/// </summary>
public class ControlChannelRefusedTokenTests
{
    private static readonly TimeSpan Bound = TimeSpan.FromSeconds(20);

    [Theory]
    [InlineData("provider")]
    [InlineData("credentials")]
    public async Task ALostStream_ComesBack_WithAnotherToken(string kind)
    {
        await using var node = await Node.StartAsync(kind);
        node.RefuseHeld();

        await node.CutAsync();

        await UntilAsync(() => node.Client.Channel.IsOpen, "the client never came back");
        Assert.Equal(2, node.Issued.Count);
        Assert.Contains(("GET api/client/events", 2, 0), node.Seen);
    }

    [Theory]
    [InlineData("provider")]
    [InlineData("credentials")]
    public async Task ARequest_IsSentAgainWithAnotherToken_AndReachesTheHubOnce(string kind)
    {
        await using var node = await Node.StartAsync(kind);

        node.RefuseHeld();
        Assert.Empty(await node.Client.GetReceiversAsync().WaitAsync(Bound));
        Assert.Equal([("GET api/client/receivers", 1, 401), ("GET api/client/receivers", 2, 0)], node.Seen);

        node.RefuseHeld();
        Assert.True(await node.Client.IsRegisteredAsync().WaitAsync(Bound));
        Assert.Equal([("POST api/client/presence", 2, 401), ("POST api/client/presence", 3, 0)], node.Seen);

        // Nobody by that id: the hub's own refusal, which it gives to a request it has read.
        node.RefuseHeld();
        await Assert.ThrowsAsync<HubRequestFailedException>(() => node.Client.InitTransferAsync(Guid.NewGuid()).WaitAsync(Bound));
        Assert.Equal([("POST api/client/transfers", 3, 401), ("POST api/client/transfers", 4, 0)], node.Seen);
    }

    /// <summary>The hub closes a stream whose client it no longer hears from, and a refused heartbeat is not heard.</summary>
    [Fact]
    public async Task ThePresenceHeartbeat_KeepsTheStream()
    {
        await using var node = await Node.StartAsync("credentials", o => o.PresenceHeartbeatInterval = TimeSpan.FromSeconds(1));
        node.RefuseHeld();

        await UntilAsync(() => node.Seen.Count(s => s == ("POST api/client/presence", 2, 0)) >= 4, "the heartbeat never got through");

        Assert.False(node.Log.Has(LogLevel.Warning, "The stream of events from the hub ended"));
    }

    [Theory]
    [InlineData("provider")]
    [InlineData("credentials")]
    public async Task RequestsRefusedOnTheSameToken_CostOneToken(string kind)
    {
        await using var node = await Node.StartAsync(kind);
        node.RefuseHeld();
        node.Gate.HoldRefusals(5);

        await Task.WhenAll(Enumerable.Range(0, 5).Select(_ => node.Client.GetReceiversAsync())).WaitAsync(Bound);

        Assert.Equal(5, node.Seen.Count(s => s.Status == 401));
        Assert.Equal(2, node.Issued.Count);
    }

    [Fact]
    public async Task ARequestRefusedOnBothTokens_IsNotSentAThirdTime()
    {
        await using var node = await Node.StartAsync("credentials");
        node.RefuseHeld();
        node.Gate.RefuseAll = true;

        var ex = await Assert.ThrowsAsync<HttpRequestException>(() => node.Client.GetReceiversAsync().WaitAsync(Bound));

        Assert.Equal(HttpStatusCode.Unauthorized, ex.StatusCode);
        Assert.Equal([("GET api/client/receivers", 1, 401), ("GET api/client/receivers", 2, 401)], node.Seen);
        Assert.Equal(2, node.Issued.Count);
    }

    [Theory]
    [InlineData("same")]
    [InlineData("down")]
    [InlineData("static")]
    public async Task ARequestIsNotSentAgain_WhenNoOtherTokenCanBeHad(string provider)
    {
        await using var node = await Node.StartAsync(provider == "static" ? "static" : "provider");
        node.RefuseHeld();
        node.Same = provider == "same";
        node.Down = provider == "down";

        var ex = await Assert.ThrowsAsync<HttpRequestException>(() => node.Client.GetReceiversAsync().WaitAsync(Bound));

        Assert.Equal(HttpStatusCode.Unauthorized, ex.StatusCode);
        Assert.Equal([("GET api/client/receivers", 1, 401)], node.Seen);
    }

    [Theory]
    [InlineData("provider", true)]
    [InlineData("provider", false)]
    [InlineData("credentials", true)]
    [InlineData("credentials", false)]
    public async Task ARefresh_RegistersAndRenewsWithAnotherToken(string kind, bool open)
    {
        await using var node = await Node.StartAsync(kind);
        node.RefuseHeld();
        if (!open) await node.CutAsync();

        await node.Client.RefreshRegistrationAsync().WaitAsync(Bound);

        Assert.True(node.Client.Channel.IsOpen);
        Assert.Contains(("GET api/client/events", 2, 0), node.Seen);
        Assert.Contains(("PUT api/client/token", 2, 0), node.Seen);
        Assert.DoesNotContain(node.Seen, s => s.Request == "PUT api/client/token" && s.Status == 401);
    }

    [Theory]
    [InlineData("provider")]
    [InlineData("credentials")]
    public async Task AFirstConnection_TakesAnotherToken(string kind)
    {
        await using var node = await Node.StartAsync(kind, connect: false, refuseNumber: 1);

        await node.Client.ConnectAsync().WaitAsync(Bound);

        Assert.Equal([("GET api/client/events", 1, 401), ("GET api/client/events", 2, 0)], node.Seen.Take(2));
    }

    [Theory]
    [InlineData("provider", 2)]
    [InlineData("credentials", 2)]
    [InlineData("static", 1)]
    public async Task AFirstConnection_RefusedOnEveryToken_IsRaisedAtOnce(string kind, int attempts)
    {
        await using var node = await Node.StartAsync(kind, connect: false);
        node.Gate.RefuseAll = true;

        var ex = await Assert.ThrowsAsync<HttpRequestException>(() => node.Client.ConnectAsync().WaitAsync(Bound));

        Assert.Equal(HttpStatusCode.Unauthorized, ex.StatusCode);
        Assert.Equal(attempts, node.Seen.Count);
    }

    /// <summary>The 401 is then the answer to a request without a token, not to one the hub refused.</summary>
    [Fact]
    public async Task AFirstConnection_WaitsForAProviderThatIsStarting()
    {
        await using var node = await Node.StartAsync("provider", connect: false);
        node.Down = true;

        var connecting = node.Client.ConnectAsync();
        await UntilAsync(() => node.Log.Has(LogLevel.Warning, "Connection attempt 1/5 failed"), "the first attempt never failed");
        node.Down = false;

        await connecting.WaitAsync(Bound);
        Assert.True(node.Client.Channel.IsOpen);
    }

    /// <summary>The token the stream opened with is refused by the first renewal, which presents it.</summary>
    [Theory]
    [InlineData("provider")]
    [InlineData("credentials")]
    public async Task ARenewalRefused_PresentsAnotherToken(string kind)
    {
        await using var node = await Node.StartAsync(kind, connect: false, refuseOnceOpen: true);
        await node.Client.ConnectAsync().WaitAsync(Bound);

        await UntilAsync(() => node.Seen.Contains(("PUT api/client/token", 2, 0)), "the renewal kept presenting the refused token");

        Assert.Single(node.Seen, s => s.Status == 401);
        Assert.True(node.Client.Channel.IsOpen);
    }

    /// <summary>The token a renewal brings is itself the refused one.</summary>
    [Theory]
    [InlineData("provider")]
    [InlineData("credentials")]
    public async Task ARenewalThatBringsARefusedToken_PresentsTheNextOne_BeforeTheStreamCloses(string kind)
    {
        await using var node = await Node.StartAsync(kind, refuseNumber: 2, firstLifetime: 10);

        await UntilAsync(() => node.Seen.Contains(("PUT api/client/token", 3, 0)), "the renewal kept presenting the refused token");

        Assert.False(node.Log.Has(LogLevel.Warning, "The stream of events from the hub ended"));
    }

    /// <summary>A hub can refuse a good token for a while: with no other to be had, the same one is presented again.</summary>
    [Fact]
    public async Task ARenewalRefused_WithNoOtherToken_PresentsTheSameOneAgain()
    {
        await using var node = await Node.StartAsync("provider", connect: false, refuseOnceOpen: true);
        node.Same = true;
        await node.Client.ConnectAsync().WaitAsync(Bound);
        await UntilAsync(() => node.Seen.Contains(("PUT api/client/token", 1, 401)), "the first renewal was not refused");

        node.Gate.Refused.Clear();

        await UntilAsync(() => node.Seen.Contains(("PUT api/client/token", 1, 0)), "the renewal gave up");
    }

    private static async Task UntilAsync(Func<bool> condition, string otherwise)
    {
        var deadline = DateTime.UtcNow + Bound;
        while (!condition())
        {
            Assert.True(DateTime.UtcNow < deadline, otherwise);
            await Task.Delay(20);
        }
    }

    /// <summary>Strips a refused token ahead of authentication, so that the 401 is the pipeline's own challenge.</summary>
    private sealed class Gate : IStartupFilter
    {
        private readonly TaskCompletionSource _held = new(TaskCreationOptions.RunContinuationsAsynchronously);
        private int _toHold;

        public ConcurrentDictionary<string, bool> Refused { get; } = new();
        public ConcurrentQueue<(string Request, string Token, int Status)> Seen { get; } = new();
        public volatile bool RefuseAll;

        /// <summary>Refuses the token the first stream opens with as soon as that stream is admitted.</summary>
        public bool RefuseOnceOpen { get; init; }

        /// <summary>Answers none of the next <paramref name="count"/> refusals before all of them are in.</summary>
        public void HoldRefusals(int count) => _toHold = count;

        public Action<IApplicationBuilder> Configure(Action<IApplicationBuilder> next) => app =>
        {
            app.Use(async (HttpContext context, Func<Task> proceed) =>
            {
                var token = context.Request.Headers.Authorization.ToString().Replace("Bearer ", "");
                var segments = context.Request.Path.Value!.Split('/', StringSplitOptions.RemoveEmptyEntries);
                var name = $"{context.Request.Method} {string.Join('/', segments.Where(s => !Guid.TryParse(s, out _)))}";
                if (!RefuseAll && !Refused.ContainsKey(token))
                {
                    if (RefuseOnceOpen && Seen.IsEmpty) Refused[token] = true;
                    Seen.Enqueue((name, token, 0));
                    await proceed();
                    return;
                }

                context.Request.Headers.Remove("Authorization");
                Seen.Enqueue((name, token, StatusCodes.Status401Unauthorized));
                if (_toHold > 0)
                {
                    if (Interlocked.Decrement(ref _toHold) == 0) _held.SetResult();
                    await _held.Task.WaitAsync(Bound);
                }

                await proceed();
                Assert.Equal(StatusCodes.Status401Unauthorized, context.Response.StatusCode);
            });
            next(app);
        };
    }

    private sealed class Node : IAsyncDisposable
    {
        private int _seenBefore;

        public required LoopbackHost Host { get; init; }
        public required Gate Gate { get; init; }
        public required TransportRClient<string> Client { get; init; }
        public required LogRecorder Log { get; init; }
        public ConcurrentQueue<string> Issued { get; } = new();

        /// <summary>The provider hands back the token it gave last.</summary>
        public volatile bool Same;

        public volatile bool Down;

        /// <summary>The requests since the last <see cref="RefuseHeld"/>: route, rank of the token it carried, 401 or 0 when let through.</summary>
        public List<(string Request, int Token, int Status)> Seen
        {
            get
            {
                var issued = Issued.ToList();
                return [.. Gate.Seen.Skip(_seenBefore).Select(s => (s.Request, issued.IndexOf(s.Token) + 1, s.Status))];
            }
        }

        public static async Task<Node> StartAsync(string kind, Action<ClientOptions>? options = null, bool connect = true,
            bool refuseOnceOpen = false, int refuseNumber = 0, int firstLifetime = 3600)
        {
            var gate = new Gate { RefuseOnceOpen = refuseOnceOpen };
            var host = await AuthenticatedHubServerFactory.StartLoopbackAsync(
                configureServices: services => services.AddSingleton<IStartupFilter>(gate));

            Node? node = null;
            string Issue()
            {
                if (node!.Down) throw new HttpRequestException("The identity provider is down.");
                if (node.Same && node.Issued.LastOrDefault() is { } last) return last;

                // The rank in the expiry is what makes two tokens differ.
                var rank = node.Issued.Count + 1;
                var token = StubJwt.Create("alice", DateTime.UtcNow.AddSeconds((rank == 1 ? firstLifetime : 3600) + rank), "group");
                if (rank == refuseNumber) gate.Refused[token] = true;
                node.Issued.Enqueue(token);
                return token;
            }

            var log = new LogRecorder();
            var logger = log.CreateLogger("client");
            var clientOptions = new ClientOptions();
            options?.Invoke(clientOptions);
            var http = new HttpClient(new SocketsHttpHandler { UseCookies = false }) { BaseAddress = new Uri(host.BaseUrl), Timeout = Timeout.InfiniteTimeSpan };
            var credentials = new ClientCredentialsTokenProvider(
                new ClientCredentialsOptions { TokenEndpoint = "http://idp/connect/token", ClientId = "id", ClientSecret = "secret" },
                httpClient: new HttpClient(new IdentityProvider(Issue)));
            var fixedToken = kind == "static" ? StubJwt.Create("alice", DateTime.UtcNow.AddHours(1), "group") : null;
            var channel = new ControlChannel(host.BaseUrl, Guid.NewGuid(), http, clientOptions, logger,
                initialAccessToken: fixedToken,
                tokenProvider: kind switch
                {
                    "credentials" => credentials.AsTokenProvider(),
                    "provider" => _ => Task.FromResult(Issue()),
                    _ => null
                },
                forgetToken: kind == "credentials" ? credentials.Forget : null);
            node = new Node
            {
                Host = host,
                Gate = gate,
                Log = log,
                Client = new TransportRClient<string>(channel, new SessionRegistry<ClientSession<string>>(logger),
                    new MessagePackBatchSerializer<string>(), logger, defaultBatchSize: 100, clientOptions,
                    host.BaseUrl + WireRoutes.StreamBase, http)
            };
            if (fixedToken != null) node.Issued.Enqueue(fixedToken);
            if (!connect) return node;

            // The first renewal presents the token just after the connection: what follows starts after it.
            await node.Client.ConnectAsync().WaitAsync(Bound);
            if (kind != "static")
            {
                await UntilAsync(() => node.Seen.Contains(("PUT api/client/token", 1, 0)), "the first renewal never came");
            }

            return node;
        }

        /// <summary>The hub refuses the token the client holds from now on.</summary>
        public void RefuseHeld()
        {
            _seenBefore = Gate.Seen.Count;
            Gate.Refused[Issued.Last()] = true;
        }

        /// <summary>Closes the client's stream from the hub, and returns once the client has seen it go.</summary>
        public async Task CutAsync()
        {
            var registration = await Host.Services.GetRequiredService<IStateStore>().GetClientAsync(Client.ClientId);
            Assert.True(Host.Services.GetRequiredService<ClientStreams>().TryClose(registration!.ConnectionId));
            await UntilAsync(() => Log.Has(LogLevel.Warning, "The stream of events from the hub ended"), "the client never saw its stream close");
        }

        public async ValueTask DisposeAsync()
        {
            await Client.DisposeAsync();
            await Host.DisposeAsync();
        }
    }

    private sealed class IdentityProvider(Func<string> issue) : HttpMessageHandler
    {
        protected override Task<HttpResponseMessage> SendAsync(HttpRequestMessage request, CancellationToken cancellationToken) =>
            Task.FromResult(new HttpResponseMessage(HttpStatusCode.OK)
            {
                Content = JsonContent.Create(new Dictionary<string, string> { ["access_token"] = issue() })
            });
    }
}
