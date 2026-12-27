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
/// What asks <c>WithClientCredentials</c> for a token at the same time shares one request to the identity
/// provider, but does not wait without limit for one that is not answered.
/// </summary>
public class ClientCredentialsQueueTests
{
    private static readonly TimeSpan Bound = TimeSpan.FromSeconds(5);
    private static readonly TimeSpan SharedAnswerLimit = TimeSpan.FromSeconds(10);
    private static readonly TimeSpan Tick = TimeSpan.FromMilliseconds(1);

    [Fact]
    public async Task WhatTheHubRefused_IsServedByTheSecondRequest_WhenTheFirstIsNotAnswered()
    {
        using var idp = new Idp();
        var tokens = idp.TokensOfAClient();
        var refused = await idp.FirstTokenAsync(tokens);

        Task<string?>[] requests = [.. Enumerable.Range(0, 3).Select(_ => tokens.ReplaceRefusedAsync(refused, CancellationToken.None))];
        await idp.AskedAsync(2);
        await idp.AdvanceAsync(SharedAnswerLimit - Tick);
        Assert.All(requests, request => Assert.False(request.IsCompleted));
        Assert.Equal(2, idp.Calls);

        await idp.AdvanceAsync(Tick);
        await idp.AskedAsync(3);
        var another = idp.Answer(3);

        Assert.All(await Task.WhenAll(requests).WaitAsync(Bound), token => Assert.Equal(another, token));
        Assert.Equal(3, idp.Calls);
    }

    /// <summary>
    /// The limit runs from the start of the request that is not answered: counted from the arrival of what
    /// waits for it, it would add to the one <see cref="AccessTokens"/> already applies.
    /// </summary>
    [Fact]
    public async Task ARenewalNotAnswered_HoldsWhatIsRefusedMeanwhile_OnlyForTheRestOfItsLimit_AndEndsWithTheSameToken()
    {
        using var idp = new Idp();
        var tokens = idp.TokensOfAClient();
        var refused = await idp.FirstTokenAsync(tokens);
        idp.Clock.Advance(TimeSpan.FromMinutes(57));

        var renewal = tokens.AcquireAsync();
        await idp.AskedAsync(2);
        await idp.AdvanceAsync(TimeSpan.FromSeconds(4));
        var request = tokens.ReplaceRefusedAsync(refused, CancellationToken.None);
        await idp.AdvanceAsync(TimeSpan.FromSeconds(6) - Tick);
        Assert.Equal(2, idp.Calls);

        await idp.AdvanceAsync(Tick);
        await idp.AskedAsync(3);
        var another = idp.Answer(3);

        Assert.Equal(another, await request.WaitAsync(Bound));
        Assert.Equal(another, await renewal.WaitAsync(Bound));
        Assert.True(idp.WasCancelled(2));
    }

    [Fact]
    public async Task WithoutATokenStillGood_TheFirstAnswerServesEveryCaller_TheOneNotAnsweredIncluded()
    {
        using var idp = new Idp();
        var callers = idp.Ask(3);
        await idp.AskedAsync(1);

        await idp.AdvanceAsync(SharedAnswerLimit);
        await idp.AskedAsync(2);
        var token = idp.Answer(2);

        Assert.All(await Task.WhenAll(callers).WaitAsync(Bound), obtained => Assert.Equal(token, obtained));
        Assert.Equal(2, idp.Calls);
        Assert.True(idp.WasCancelled(1));
    }

    /// <summary>
    /// Requests overtaken are cancelled, so an answer is late only when it was read before that. The clock holds
    /// it there, between its reading and what becomes of it.
    /// </summary>
    [Fact]
    public async Task ALateAnswer_LeavesTheTokenObtainedSince()
    {
        using var idp = new Idp();
        var callers = idp.Ask(2);
        await idp.AskedAsync(1);
        await idp.AdvanceAsync(SharedAnswerLimit);
        await idp.AskedAsync(2);

        using var late = idp.Clock.HoldTheNextReading();
        idp.Answer(1);
        await late.Reached.WaitAsync(Bound);
        var token = idp.Answer(2);
        Assert.Equal(token, await callers[1].WaitAsync(Bound));
        late.Release();

        Assert.Equal(token, await callers[0].WaitAsync(Bound));
        Assert.Equal(token, await idp.Credentials.GetTokenAsync());
        Assert.Equal(2, idp.Calls);
    }

    /// <summary>A token whose expiry cannot be read is never reused, so what waited for it cannot find it in the cache.</summary>
    [Fact]
    public async Task AnOpaqueToken_ServesWhatWaitedForIt_AndNothingAfter()
    {
        using var idp = new Idp();
        var callers = idp.Ask(3);
        await idp.AskedAsync(1);
        idp.Answer(1, "opaque-1");

        Assert.All(await Task.WhenAll(callers).WaitAsync(Bound), token => Assert.Equal("opaque-1", token));
        Assert.Equal(1, idp.Calls);

        var next = idp.Ask(1)[0];
        await idp.AskedAsync(2);
        idp.Answer(2, "opaque-2");
        Assert.Equal("opaque-2", await next.WaitAsync(Bound));
    }

    [Fact]
    public async Task ASlowAnswer_IsNotCut()
    {
        using var idp = new Idp();
        var caller = idp.Ask(1)[0];
        await idp.AskedAsync(1);

        await idp.AdvanceAsync(SharedAnswerLimit * 3);
        var token = idp.Answer(1);

        Assert.Equal(token, await caller.WaitAsync(Bound));
        Assert.Equal(1, idp.Calls);
    }

    [Fact]
    public async Task ASlowAnswer_ServesWhatAskedSince()
    {
        using var idp = new Idp();
        var callers = idp.Ask(3);
        await idp.AskedAsync(1);
        await idp.AdvanceAsync(SharedAnswerLimit);
        await idp.AskedAsync(2);

        var token = idp.Answer(1);

        Assert.All(await Task.WhenAll(callers).WaitAsync(Bound), obtained => Assert.Equal(token, obtained));
        Assert.Equal(2, idp.Calls);
        Assert.True(idp.WasCancelled(2));
    }

    [Fact]
    public async Task ACallerThatCancels_LeavesItsTurnToTheNext()
    {
        using var idp = new Idp();
        using var caller = new CancellationTokenSource();
        var asking = idp.Credentials.GetTokenAsync(caller.Token);
        await idp.AskedAsync(1);
        var waiting = idp.Ask(1)[0];

        caller.Cancel();
        var cancelled = await Assert.ThrowsAnyAsync<OperationCanceledException>(() => asking.WaitAsync(Bound));
        Assert.Equal(caller.Token, cancelled.CancellationToken);
        await idp.AskedAsync(2);
        var token = idp.Answer(2);

        Assert.Equal(token, await waiting.WaitAsync(Bound));
    }

    [Fact]
    public async Task ACallerThatCancelsWhileItWaits_EndsAtOnce_AndLeavesTheRequestToTheOthers()
    {
        using var idp = new Idp();
        using var caller = new CancellationTokenSource();
        var asking = idp.Ask(1)[0];
        await idp.AskedAsync(1);
        var waiting = idp.Credentials.GetTokenAsync(caller.Token);

        caller.Cancel();
        var cancelled = await Assert.ThrowsAnyAsync<OperationCanceledException>(() => waiting.WaitAsync(Bound));
        Assert.Equal(caller.Token, cancelled.CancellationToken);
        Assert.False(idp.WasCancelled(1));
        var token = idp.Answer(1);

        Assert.Equal(token, await asking.WaitAsync(Bound));
        Assert.Equal(1, idp.Calls);
    }

    [Fact]
    public async Task AFailure_IsItsCallersOnly_AndTheNextAsksAtOnce()
    {
        using var idp = new Idp();
        var callers = idp.Ask(2);
        await idp.AskedAsync(1);

        idp.Fail(1);
        await Assert.ThrowsAsync<HttpRequestException>(() => callers[0].WaitAsync(Bound));
        await idp.AskedAsync(2);
        var token = idp.Answer(2);

        Assert.Equal(token, await callers[1].WaitAsync(Bound));
    }

    [Fact]
    public async Task AnAnswerWithAnEmptyToken_ServesNobody()
    {
        using var idp = new Idp();
        var callers = idp.Ask(2);
        await idp.AskedAsync(1);

        idp.Answer(1, "");
        await Assert.ThrowsAsync<InvalidOperationException>(() => callers[0].WaitAsync(Bound));
        await idp.AskedAsync(2);
        var token = idp.Answer(2);

        Assert.Equal(token, await callers[1].WaitAsync(Bound));
    }

    [Fact]
    public async Task CallersTogether_ShareOneRequest()
    {
        using var idp = new Idp();
        var callers = idp.Ask(5);
        await idp.AskedAsync(1);
        var token = idp.Answer(1);

        Assert.All(await Task.WhenAll(callers).WaitAsync(Bound), obtained => Assert.Equal(token, obtained));
        Assert.Equal(1, idp.Calls);
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task Dispose_EndsWhatAsksAndWhatWaits(bool ownsHttpClient)
    {
        using var idp = new Idp(ownsHttpClient);
        var callers = idp.Ask(3);
        await idp.AskedAsync(1);

        idp.Credentials.Dispose();

        foreach (var caller in callers) await Assert.ThrowsAsync<ObjectDisposedException>(() => caller.WaitAsync(Bound));
        await Assert.ThrowsAsync<ObjectDisposedException>(() => idp.Credentials.GetTokenAsync().WaitAsync(Bound));
        Assert.Equal(1, idp.Calls);
        Assert.True(idp.WasCancelled(1));
    }

    /// <summary>An identity provider whose requests the test answers one by one, and what asks it for tokens.</summary>
    private sealed class Idp : HttpMessageHandler
    {
        private readonly TaskCompletionSource<string>[] _answers =
            [.. Enumerable.Range(0, 5).Select(_ => new TaskCompletionSource<string>(TaskCreationOptions.RunContinuationsAsynchronously))];

        private readonly bool[] _cancelled = new bool[5];
        private int _calls;

        public Idp(bool ownsHttpClient = false)
        {
            Credentials = new ClientCredentialsTokenProvider(
                new ClientCredentialsOptions { TokenEndpoint = "http://idp/connect/token", ClientId = "id", ClientSecret = "secret" },
                httpClient: new HttpClient(this, disposeHandler: false) { Timeout = Timeout.InfiniteTimeSpan },
                timeProvider: Clock,
                ownsHttpClient: ownsHttpClient);
        }

        public HeldClock Clock { get; } = new();

        public ClientCredentialsTokenProvider Credentials { get; }

        public int Calls => Volatile.Read(ref _calls);

        public bool WasCancelled(int call) => Volatile.Read(ref _cancelled[call - 1]);

        public Task<string>[] Ask(int callers) => [.. Enumerable.Range(0, callers).Select(_ => Credentials.GetTokenAsync())];

        public AccessTokens TokensOfAClient() =>
            new(new ClientOptions { TimeProvider = Clock }, NullLogger.Instance, provider: Credentials.GetTokenAsync, forget: Credentials.Forget);

        public async Task<string> FirstTokenAsync(AccessTokens tokens)
        {
            var first = tokens.GetAsync();
            await AskedAsync(1);
            var token = Answer(1);
            Assert.Equal(token, await first.WaitAsync(Bound));
            return token;
        }

        /// <summary>Answers with a token of its own, good for an hour and a few minutes.</summary>
        public string Answer(int call) =>
            Answer(call, StubJwt.Create($"token-{call}", Clock.Start.UtcDateTime.AddMinutes(60 * call + call), "group"));

        public string Answer(int call, string token)
        {
            _answers[call - 1].SetResult(token);
            return token;
        }

        public void Fail(int call) => _answers[call - 1].SetException(new HttpRequestException("The identity provider is down."));

        /// <summary>Moves the clock, and leaves what that wakes the time to run.</summary>
        public async Task AdvanceAsync(TimeSpan time)
        {
            await Task.Delay(50);
            Clock.Advance(time);
            await Task.Delay(50);
        }

        public async Task AskedAsync(int calls)
        {
            var until = DateTime.UtcNow + Bound;
            while (Calls < calls)
            {
                Assert.True(DateTime.UtcNow < until, $"The identity provider was asked {Calls} time(s), not {calls}.");
                await Task.Delay(5);
            }
        }

        protected override async Task<HttpResponseMessage> SendAsync(HttpRequestMessage request, CancellationToken cancellationToken)
        {
            var call = Interlocked.Increment(ref _calls);
            try
            {
                var token = await _answers[call - 1].Task.WaitAsync(cancellationToken);
                return new HttpResponseMessage(HttpStatusCode.OK)
                {
                    Content = JsonContent.Create(new Dictionary<string, string> { ["access_token"] = token })
                };
            }
            catch (OperationCanceledException)
            {
                Volatile.Write(ref _cancelled[call - 1], true);
                throw;
            }
        }
    }

    /// <summary>A clock the test moves, and at whose next reading it can hold the reader.</summary>
    private sealed class HeldClock : FakeTimeProvider
    {
        private Hold? _next;

        public Hold HoldTheNextReading() => _next = new Hold();

        public override DateTimeOffset GetUtcNow()
        {
            Interlocked.Exchange(ref _next, null)?.Wait();
            return base.GetUtcNow();
        }

        public sealed class Hold : IDisposable
        {
            private readonly TaskCompletionSource _reached = new(TaskCreationOptions.RunContinuationsAsynchronously);
            private readonly ManualResetEventSlim _released = new();

            public Task Reached => _reached.Task;

            public void Wait()
            {
                _reached.SetResult();
                _released.Wait(Bound);
            }

            public void Release() => _released.Set();

            public void Dispose() => _released.Set();
        }
    }
}
