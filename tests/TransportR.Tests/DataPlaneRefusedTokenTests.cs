using System.Net;
using TransportR.Client.Configuration;
using TransportR.Client.Internal;
using TransportR.Client.Sessions;
using TransportR.Protocol;
using TransportR.Tests.Infrastructure;
using TransportR.Tests.TestHelpers;

namespace TransportR.Tests;

/// <summary>
/// A hub that refuses with a 401 the token a stream presents: the streams refused on the same token share
/// the one that replaces it, and a stream with no other to present ends its attempt.
/// </summary>
/// <remarks>
/// Over HTTP requests. <see cref="WebSocketTransferTests"/> has the upgrade, and
/// <see cref="ControlChannelRefusedTokenTests"/> the control plane.
/// </remarks>
public class DataPlaneRefusedTokenTests
{
    private static readonly TimeSpan Bound = TimeSpan.FromSeconds(10);

    [Fact]
    public async Task StreamsRefusedOnTheSameToken_CostOneToken()
    {
        const int sessions = 3;
        var hub = new Hub("token-1") { RefusalsToHold = sessions * 2 };
        var issued = 1;
        var context = Context(hub, () => $"token-{++issued}");

        var outcomes = await Task.WhenAll(Enumerable.Range(0, sessions).Select(_ => RunAsync(context)));

        Assert.All(outcomes, outcome => Assert.Equal(StreamOutcome.Ended, outcome));
        Assert.Equal(sessions * 2, hub.Seen.Count(s => s.Token == "token-1"));
        Assert.Equal(2, issued);
    }

    [Theory]
    [InlineData("same")]
    [InlineData("down")]
    [InlineData("static")]
    public async Task AStreamIsNotOpenedAgain_WhenNoOtherTokenCanBeHad(string provider)
    {
        var hub = new Hub("token-1") { RefusalsToHold = 2 };
        var context = Context(hub, provider switch
        {
            "same" => () => "token-1",
            "down" => () => throw new HttpRequestException("The identity provider is down."),
            _ => null
        });

        Assert.Equal(StreamOutcome.Retryable, await RunAsync(context));
        Assert.Equal([("GET", "token-1"), ("POST", "token-1")], hub.Seen.OrderBy(s => s.Method));
    }

    [Fact]
    public async Task AStreamRefusedOnBothTokens_IsNotOpenedAThirdTime()
    {
        var hub = new Hub("token-1", "token-2");
        var issued = 1;
        var context = Context(hub, () => $"token-{++issued}");
        await using var manager = Manager(context);

        // The read stream alone: the write stream says nothing to the hub.
        manager.StartStreams(
            isSender: true,
            writeAction: (_, token) => Task.Delay(Timeout.Infinite, token),
            readAction: (_, _) => Task.CompletedTask,
            sessionToken: CancellationToken.None);
        var result = await manager.SenderTask!.WaitAsync(Bound);

        Assert.Equal(StreamOutcome.Retryable, result.Outcome);
        Assert.Equal([("GET", "token-1"), ("GET", "token-2")], hub.Seen);
    }

    /// <summary>A client that holds <c>token-1</c>, as one that is connected does, and takes the next from <paramref name="issue"/>.</summary>
    private static StubSessionContext Context(Hub hub, Func<string>? issue) => new(new HttpClient(hub))
    {
        Tokens = new AccessTokens(new ClientOptions(), new StubLogger(), initial: "token-1",
            provider: issue == null ? null : async _ =>
            {
                await Task.Yield();
                return issue();
            })
    };

    private static HttpStreamManager Manager(StubSessionContext context) =>
        new(context, context, Guid.NewGuid().ToString(), "http://test/data", affinity: null);

    /// <summary>One attempt of a sender, both its streams with something to say to the hub.</summary>
    private static async Task<StreamOutcome> RunAsync(StubSessionContext context)
    {
        await using var manager = Manager(context);
        manager.StartStreams(
            isSender: true,
            writeAction: async (stream, token) =>
            {
                await stream.WriteAsync(new byte[] { 1 }, token);
                await stream.FlushAsync(token);
            },
            readAction: (_, _) => Task.CompletedTask,
            sessionToken: CancellationToken.None);

        return (await manager.SenderTask!.WaitAsync(Bound)).Outcome;
    }

    /// <summary>Answers a 401 to the tokens it refuses, and takes everything else.</summary>
    private sealed class Hub(params string[] refused) : HttpMessageHandler
    {
        private readonly TaskCompletionSource _allRefused = new(TaskCreationOptions.RunContinuationsAsynchronously);
        private readonly List<(string Method, string? Token)> _seen = [];
        private int _refusals;

        /// <summary>Answers no refusal before this many are in.</summary>
        public int RefusalsToHold { get; init; }

        public IReadOnlyList<(string Method, string? Token)> Seen
        {
            get { lock (_seen) return [.. _seen]; }
        }

        protected override async Task<HttpResponseMessage> SendAsync(HttpRequestMessage request, CancellationToken cancellationToken)
        {
            var token = request.Headers.Authorization?.Parameter;
            lock (_seen) _seen.Add((request.Method.Method, token));

            if (refused.Contains(token))
            {
                if (Interlocked.Increment(ref _refusals) >= RefusalsToHold) _allRefused.TrySetResult();
                await _allRefused.Task.WaitAsync(Bound, cancellationToken);
                return new HttpResponseMessage(HttpStatusCode.Unauthorized);
            }

            return request.Method == HttpMethod.Post
                ? await Segments.RelayAsync(request, Stream.Null, cancellationToken)
                : new HttpResponseMessage(HttpStatusCode.OK) { Content = new ByteArrayContent([]) };
        }
    }
}
