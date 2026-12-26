using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Time.Testing;
using TransportR.Client.Configuration;
using TransportR.Client.Internal;
using TransportR.Tests.Infrastructure;

namespace TransportR.Tests;

/// <summary>
/// The replacement of a token the hub refused, against a provider that is slow, silent or answers nothing:
/// what was refused together waits for one answer, but not for one that does not come.
/// </summary>
public class AccessTokensTests
{
    private static readonly TimeSpan Bound = TimeSpan.FromSeconds(5);
    private static readonly TimeSpan SharedAnswerLimit = TimeSpan.FromSeconds(10);

    [Fact]
    public async Task ASilentAnswer_HoldsWhatWasRefusedForALimitedTime()
    {
        var client = new Client();
        var requests = client.Refuse("token-1", 3);
        await client.AskedAsync(1);

        client.Clock.Advance(SharedAnswerLimit - TimeSpan.FromMilliseconds(1));
        Assert.All(requests, request => Assert.False(request.IsCompleted));
        client.Clock.Advance(TimeSpan.FromMilliseconds(1));

        // One of those that waited asks in its turn, and what it gets serves the one still without an answer too.
        await client.AskedAsync(2);
        Assert.Equal(2, client.Calls);
        client.Answer(2, "token-2");
        Assert.All(await Task.WhenAll(requests).WaitAsync(Bound), token => Assert.Equal("token-2", token));
        Assert.Equal(2, client.Calls);
    }

    [Fact]
    public async Task ATokenObtainedMeanwhile_FreesWhatWaits()
    {
        var client = new Client();
        var requests = client.Refuse("token-1", 3);
        await client.AskedAsync(1);

        var renewal = client.Tokens.AcquireAsync();
        client.Answer(2, "token-2");
        await renewal.WaitAsync(Bound);

        Assert.All(await Task.WhenAll(requests).WaitAsync(Bound), token => Assert.Equal("token-2", token));
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task ALateAnswer_LeavesTheTokenObtainedSince(bool succeeds)
    {
        var client = new Client();
        var requests = client.Refuse("token-1", 1);
        await client.AskedAsync(1);
        var renewal = client.Tokens.AcquireAsync();
        client.Answer(2, "token-2");
        await renewal.WaitAsync(Bound);
        await requests[0].WaitAsync(Bound);

        if (succeeds) client.Answer(1, "token-late");
        else client.Fail(1);
        await client.FinishedAsync(1);

        Assert.Equal("token-2", client.Tokens.HeldValue);
        Assert.False(client.Log.Has(LogLevel.Warning, "Failed to acquire another token"));
    }

    [Fact]
    public async Task ATokenRefusedInItsTurn_DoesNotWaitForTheAnswerThePreviousOneNeverGot()
    {
        var client = new Client();
        var first = client.Refuse("token-1", 1);
        await client.AskedAsync(1);
        var renewal = client.Tokens.AcquireAsync();
        client.Answer(2, "token-2");
        await renewal.WaitAsync(Bound);
        await first[0].WaitAsync(Bound);

        var second = client.Refuse("token-2", 1);
        await client.AskedAsync(3);
        client.Answer(3, "token-3");

        Assert.Equal("token-3", await second[0].WaitAsync(Bound));
    }

    [Fact]
    public async Task ASlowAnswer_IsNotCut()
    {
        var client = new Client();
        var request = client.Refuse("token-1", 1)[0];
        await client.AskedAsync(1);

        client.Clock.Advance(SharedAnswerLimit * 3);
        client.Answer(1, "token-2");

        Assert.Equal("token-2", await request.WaitAsync(Bound));
        Assert.Equal(1, client.Calls);
    }

    [Fact]
    public async Task ARequestCancelledWhileItAsks_LeavesItsTurnToTheNext()
    {
        var client = new Client();
        using var caller = new CancellationTokenSource();
        var asking = client.Tokens.ReplaceRefusedAsync("token-1", caller.Token);
        await client.AskedAsync(1);
        var waiting = client.Tokens.ReplaceRefusedAsync("token-1", CancellationToken.None);

        caller.Cancel();
        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => asking.WaitAsync(Bound));
        await client.AskedAsync(2);
        client.Answer(2, "token-2");

        Assert.Equal("token-2", await waiting.WaitAsync(Bound));
    }

    [Fact]
    public async Task ARenewalAnsweredWithoutAToken_LeavesTheOneHeld()
    {
        var client = new Client();
        var renewal = client.Tokens.AcquireAsync();
        client.Answer(1, "");

        await Assert.ThrowsAsync<InvalidOperationException>(() => renewal.WaitAsync(Bound));
        Assert.Equal("token-1", await client.Tokens.GetAsync());
        Assert.Equal(1, client.Calls);
    }

    [Fact]
    public async Task ARefusalAnsweredWithoutAToken_IsAskedAboutAgain()
    {
        var client = new Client();
        var first = client.Refuse("token-1", 1);
        await client.AskedAsync(1);
        client.Answer(1, "");
        Assert.Null(await first[0].WaitAsync(Bound));

        Assert.Equal("token-1", await client.Tokens.GetAsync());
        var second = client.Refuse("token-1", 1);
        await client.AskedAsync(2);
        client.Answer(2, "token-2");

        Assert.Equal("token-2", await second[0].WaitAsync(Bound));
    }

    /// <summary>The tokens of a client that holds <c>token-1</c>, and a provider whose calls the test answers one by one.</summary>
    private sealed class Client
    {
        private readonly TaskCompletionSource<string>[] _answers =
            [.. Enumerable.Range(0, 5).Select(_ => new TaskCompletionSource<string>(TaskCreationOptions.RunContinuationsAsynchronously))];

        private readonly TaskCompletionSource[] _finished =
            [.. Enumerable.Range(0, 5).Select(_ => new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously))];

        private int _calls;

        public Client()
        {
            Tokens = new AccessTokens(new ClientOptions { TimeProvider = Clock }, Log.CreateLogger(nameof(AccessTokens)), initial: "token-1", provider: AskAsync);
        }

        public FakeTimeProvider Clock { get; } = new();

        public LogRecorder Log { get; } = new();

        public AccessTokens Tokens { get; }

        public int Calls => Volatile.Read(ref _calls);

        public Task<string?>[] Refuse(string token, int requests) =>
            [.. Enumerable.Range(0, requests).Select(_ => Tokens.ReplaceRefusedAsync(token, CancellationToken.None))];

        public void Answer(int call, string token) => _answers[call - 1].SetResult(token);

        public void Fail(int call) => _answers[call - 1].SetException(new HttpRequestException("The identity provider is down."));

        public Task AskedAsync(int calls) => UntilAsync(() => Calls >= calls);

        /// <summary>The provider's call is over, and what it brought has been judged.</summary>
        public async Task FinishedAsync(int call)
        {
            await _finished[call - 1].Task.WaitAsync(Bound);
            await Task.Delay(50);
        }

        private async Task<string> AskAsync(CancellationToken cancellationToken)
        {
            var call = Interlocked.Increment(ref _calls);
            try
            {
                return await _answers[call - 1].Task.WaitAsync(cancellationToken);
            }
            finally
            {
                _finished[call - 1].SetResult();
            }
        }

        private static async Task UntilAsync(Func<bool> condition)
        {
            var until = DateTime.UtcNow + Bound;
            while (!condition())
            {
                Assert.True(DateTime.UtcNow < until, "The provider was not asked.");
                await Task.Delay(5);
            }
        }
    }
}
