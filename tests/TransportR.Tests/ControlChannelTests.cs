using System.Collections.Concurrent;
using System.IO.Pipelines;
using System.Net;
using System.Text;
using System.Text.Json;
using Microsoft.AspNetCore.TestHost;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;
using Microsoft.Extensions.Time.Testing;
using TransportR.Client;
using TransportR.Client.Configuration;
using TransportR.Client.Internal;
using TransportR.Client.Sessions;
using TransportR.Protocol;
using TransportR.Serialization.MessagePack;
using TransportR.Tests.Infrastructure;
using TransportR.Tests.TestHelpers;

namespace TransportR.Tests;

public class ControlChannelTests
{
    [Fact]
    public async Task AStreamWhoseResponseSetsTheCookies_IsOpenedOnceMore_CarryingThem()
    {
        // A proxy with affinity sets its cookie on the answer to a request that carried none, and the
        // hub, which read that request, registered the client without it.
        var hub = new StreamingHub("affinity=instance-a; path=/");
        await using var channel = new ControlChannel("http://hub", Guid.NewGuid(), new HttpClient(hub), new ClientOptions(), NullLogger.Instance);

        await channel.OpenAsync(groups: null, CancellationToken.None);
        await Task.Delay(200);

        Assert.Equal(new string?[] { null, "affinity=instance-a" }, hub.StreamCookies);
        Assert.Equal("affinity=instance-a", channel.Cookies.Header());
        Assert.True(channel.IsOpen);
    }

    [Fact]
    public async Task AStreamWhoseResponseSetsNoCookie_IsOpenedOnce()
    {
        var hub = new StreamingHub();
        await using var channel = new ControlChannel("http://hub", Guid.NewGuid(), new HttpClient(hub), new ClientOptions(), NullLogger.Instance);

        await channel.OpenAsync(groups: null, CancellationToken.None);
        await Task.Delay(200);

        Assert.Equal(new string?[] { null }, hub.StreamCookies);
        Assert.Null(channel.Cookies.Header());
    }

    [Fact]
    public async Task ACookieForTheHubsPath_GoesWithTheClientsRequests()
    {
        var hub = new StreamingHub("affinity=instance-a; path=/base/");
        await using var channel = new ControlChannel("http://hub/base", Guid.NewGuid(), new HttpClient(hub), new ClientOptions(), NullLogger.Instance);

        await channel.OpenAsync(groups: null, CancellationToken.None);

        Assert.Equal(new string?[] { null, "affinity=instance-a" }, hub.StreamCookies);
    }

    /// <summary>
    /// The category is the one a host filters on ("Losing a Registration While Connected" in
    /// ResilienceArchitecture.md), so it is written out here: a test that named the class would follow it
    /// when it is renamed.
    /// </summary>
    [Fact]
    public async Task ACookieThatCannotBeRead_IsSaidInTheChannelsCategory_AndCostsNeitherTheStreamNorTheNextCookie()
    {
        var hub = new StreamingHub("other=1; domain=elsewhere.example", "affinity=instance-a; path=/");
        using var log = new LogRecorder();
        await using var client = new TransportRClientBuilder<string>().WithUrl("http://hub").WithMessagePackSerialization()
            .WithHttpMessageHandler(hub).WithLoggerFactory(log.Factory).Build();

        await client.ConnectAsync();

        Assert.Equal("affinity=instance-a", client.Channel.Cookies.Header());
        Assert.True(log.Has(LogLevel.Warning, "Ignoring a cookie", "TransportR.Client.Internal.ControlChannel"));
    }

    [Theory]
    [InlineData(null, "affinity=instance-b")]
    [InlineData("affinity=transfer", null)]
    public async Task AnAnswer_ChangesTheClientsCookies_OnlyWhenItsRequestCarriedThem(string? affinity, string? cookies)
    {
        await using var channel = new ControlChannel("http://hub", Guid.NewGuid(),
            new HttpClient(new AnsweringHub(HttpStatusCode.OK, "affinity=instance-b; path=/")), new ClientOptions(), NullLogger.Instance);

        using var response = await channel.SendAsync(HttpMethod.Get, WireRoutes.ReceiversSegment, body: null, affinity, CancellationToken.None);

        Assert.Equal(cookies, channel.Cookies.Header());
    }

    [Fact]
    public async Task AnOpeningAnsweredWithAnUnmarkedNotFound_IsTriedAgain_AsWhenTheHubIsOutOfReach()
    {
        // A proxy that does not forward the control plane yet answers 404: no refusal of the hub's.
        var hub = new NotFoundHub(marked: false, refusedOpenings: 1);
        await using var channel = new ControlChannel("http://hub", Guid.NewGuid(), new HttpClient(hub), new ClientOptions(), NullLogger.Instance);

        await channel.OpenAsync(groups: null, CancellationToken.None);

        Assert.Equal(2, hub.Openings);
        Assert.True(channel.IsOpen);
    }

    [Fact]
    public async Task AnOpeningAnsweredWithTheHubsNotFound_IsARefusal_RaisedAtOnce()
    {
        var hub = new NotFoundHub(marked: true, refusedOpenings: 1);
        await using var channel = new ControlChannel("http://hub", Guid.NewGuid(), new HttpClient(hub), new ClientOptions(), NullLogger.Instance);

        var refusal = await Assert.ThrowsAsync<HubRequestFailedException>(() => channel.OpenAsync(groups: null, CancellationToken.None));

        Assert.Equal(HubAnswer.RefusedMessage, refusal.Message);
        Assert.Equal(HubRequestFailureCategory.Refused, refusal.Category);
        Assert.Equal(1, hub.Openings);
    }

    /// <summary>
    /// A 503 of the hub's own is a refusal when a request gets it, and not when an opening does: another
    /// instance may answer the next attempt.
    /// </summary>
    [Fact]
    public async Task AnOpeningAnsweredByAHubThatShutsDown_IsTriedAgain()
    {
        var hub = new ShuttingDownHub();
        await using var channel = new ControlChannel("http://hub", Guid.NewGuid(), new HttpClient(hub), new ClientOptions(), NullLogger.Instance);

        await channel.OpenAsync(groups: null, CancellationToken.None);

        Assert.Equal(2, hub.Openings);
        Assert.True(channel.IsOpen);
    }

    /// <summary>Refuses the first opening as a hub that shuts down does, and registers the next.</summary>
    private sealed class ShuttingDownHub : HttpMessageHandler
    {
        private int _openings;

        public int Openings => Volatile.Read(ref _openings);

        protected override async Task<HttpResponseMessage> SendAsync(HttpRequestMessage request, CancellationToken cancellationToken)
        {
            if (Interlocked.Increment(ref _openings) > 1) return await RegisteredAsync("c-2", cancellationToken);

            var refusal = Answer(HttpStatusCode.ServiceUnavailable, """{"message":"The hub is shutting down."}""", "application/json");
            refusal.Headers.Add(WireRoutes.RefusedHeader, "1");
            return refusal;
        }
    }

    [Theory]
    [InlineData(HttpStatusCode.BadRequest, 1)]
    [InlineData(HttpStatusCode.Unauthorized, 1)]
    [InlineData(HttpStatusCode.Forbidden, 1)]
    [InlineData(HttpStatusCode.MethodNotAllowed, 1)]
    [InlineData(HttpStatusCode.NotFound, 5)] // Without the hub's mark: nothing forwards the control plane yet.
    [InlineData(HttpStatusCode.RequestTimeout, 5)]
    [InlineData(HttpStatusCode.MisdirectedRequest, 5)]
    [InlineData(HttpStatusCode.TooManyRequests, 5)]
    [InlineData(HttpStatusCode.ServiceUnavailable, 5)]
    public async Task AnOpeningRefusedWithAClientError_IsRaisedAtOnce_UnlessAnotherAttemptMayPass(HttpStatusCode status, int attempts)
    {
        var hub = new AnsweringHub(status);
        var clock = new FakeTimeProvider();
        await using var channel = Create(hub, clock, new LogRecorder());

        var opening = channel.OpenAsync(groups: null, CancellationToken.None);
        await AdvanceUntilCompletedAsync(clock, opening);

        var refusal = await Assert.ThrowsAsync<HttpRequestException>(() => opening);
        Assert.Equal(status, refusal.StatusCode);
        Assert.Equal(attempts, hub.Openings);
    }

    private sealed class AnsweringHub(HttpStatusCode status, string? setCookie = null) : HttpMessageHandler
    {
        private int _openings;

        public int Openings => Volatile.Read(ref _openings);

        protected override Task<HttpResponseMessage> SendAsync(HttpRequestMessage request, CancellationToken cancellationToken)
        {
            Interlocked.Increment(ref _openings);
            var response = new HttpResponseMessage(status);
            if (setCookie != null) response.Headers.Add("Set-Cookie", setCookie);
            return Task.FromResult(response);
        }
    }

    /// <summary>How an opening gets no answer: neither the caller nor the client's end cancelled it.</summary>
    public enum Unanswered
    {
        /// <summary>No response at all: packets dropped on the way, or a front end that holds the answer back.</summary>
        NoResponse,

        /// <summary>A response whose stream never carries the registration.</summary>
        NoRegistration,

        /// <summary>The handler gives up by itself, as one whose <c>ConnectTimeout</c> the host set does.</summary>
        ConnectTimeout
    }

    [Theory]
    [InlineData(Unanswered.NoResponse)]
    [InlineData(Unanswered.NoRegistration)]
    [InlineData(Unanswered.ConnectTimeout)]
    public async Task AnOpeningNothingAnswers_IsAHubOutOfReach_NotACancellation(Unanswered how)
    {
        var hub = new SilentHub(how);
        var clock = new FakeTimeProvider();
        var log = new LogRecorder();
        await using var channel = Create(hub, clock, log);

        var opening = channel.OpenAsync(groups: null, CancellationToken.None);
        await AdvanceUntilCompletedAsync(clock, opening);

        // A caller that takes a cancellation for its own would stop there without a word.
        var failure = await Assert.ThrowsAsync<HttpRequestException>(() => opening);
        Assert.Equal(ControlChannel.NoAnswerMessage, failure.Message);
        Assert.Null(failure.StatusCode);
        Assert.IsAssignableFrom<OperationCanceledException>(failure.InnerException);
        Assert.Equal(5, hub.Openings);
        Assert.True(log.Has(LogLevel.Warning, ControlChannel.NoAnswerMessage));
        Assert.False(channel.IsOpen);
    }

    [Fact]
    public async Task AnOpeningCutBeforeTheRegistration_IsAHubOutOfReach()
    {
        var hub = new CuttingHub(from: 1);
        var clock = new FakeTimeProvider();
        var log = new LogRecorder();
        await using var channel = Create(hub, clock, log);

        var opening = channel.OpenAsync(groups: null, CancellationToken.None);
        await AdvanceUntilCompletedAsync(clock, opening);

        var failure = await Assert.ThrowsAsync<HttpRequestException>(() => opening);
        Assert.Null(failure.StatusCode);
        Assert.IsType<IOException>(failure.InnerException);
        Assert.Equal(5, hub.Openings);
        // The attempts log the message alone: what cut the stream has to be in it.
        Assert.True(log.Has(LogLevel.Warning, CuttingHub.Why));
        Assert.False(channel.IsOpen);
    }

    [Fact]
    public async Task AReplacementCutBeforeTheRegistration_IsAHubOutOfReach_AndLeavesTheStreamItHeld()
    {
        var hub = new CuttingHub(from: 2);
        await using var channel = Create(hub, new FakeTimeProvider(), new LogRecorder());
        await channel.OpenAsync(groups: null, CancellationToken.None);

        await Assert.ThrowsAsync<HttpRequestException>(() => channel.ReplaceAsync(token: null, CancellationToken.None));

        Assert.Equal(2, hub.Openings);
        Assert.True(channel.IsOpen);
    }

    [Fact]
    public async Task AnOpeningItsCallerCancels_IsACancellation_AndIsNotTriedAgain()
    {
        var hub = new SilentHub(Unanswered.NoResponse);
        await using var channel = Create(hub, new FakeTimeProvider(), new LogRecorder());
        using var caller = new CancellationTokenSource();

        var opening = channel.OpenAsync(groups: null, caller.Token);
        await Until(() => hub.Openings == 1);
        caller.Cancel();

        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => opening.WaitAsync(TimeSpan.FromSeconds(5)));
        Assert.Equal(1, hub.Openings);
    }

    [Fact]
    public async Task AReplacementTheEndOfTheClientCuts_IsACancellation()
    {
        var hub = new HeldHub();
        hub.Hold(2);
        var channel = Create(hub, new FakeTimeProvider(), new LogRecorder());
        await channel.OpenAsync(groups: null, CancellationToken.None);

        var replacement = channel.ReplaceAsync(token: null, CancellationToken.None);
        await Until(() => hub.Openings == 2);
        await channel.DisposeAsync();

        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => replacement.WaitAsync(TimeSpan.FromSeconds(5)));
    }

    [Fact]
    public async Task AReplacementNothingAnswers_IsAHubOutOfReach()
    {
        var hub = new HeldHub();
        hub.Hold(2);
        var clock = new FakeTimeProvider();
        await using var channel = Create(hub, clock, new LogRecorder());
        await channel.OpenAsync(groups: null, CancellationToken.None);

        var replacement = channel.ReplaceAsync(token: null, CancellationToken.None);
        await Until(() => hub.Openings == 2);
        await AdvanceUntilCompletedAsync(clock, replacement);

        var failure = await Assert.ThrowsAsync<HttpRequestException>(() => replacement);
        Assert.Equal(ControlChannel.NoAnswerMessage, failure.Message);
    }

    /// <summary>
    /// Registers the client on the openings before <paramref name="from"/>, and cuts the others once their
    /// headers are read.
    /// </summary>
    private sealed class CuttingHub(int from) : HttpMessageHandler
    {
        public const string Why = "Connection reset by peer.";

        private int _openings;

        public int Openings => Volatile.Read(ref _openings);

        protected override async Task<HttpResponseMessage> SendAsync(HttpRequestMessage request, CancellationToken cancellationToken)
        {
            var opening = Interlocked.Increment(ref _openings);
            if (opening < from) return await RegisteredAsync($"c-{opening}", cancellationToken);

            var pipe = new Pipe();
            pipe.Writer.Complete(new IOException(Why));
            return new HttpResponseMessage(HttpStatusCode.OK) { Content = new StreamContent(pipe.Reader.AsStream()) };
        }
    }

    [Fact]
    public async Task ARequestTheHandlerGivesUpOn_IsAHubOutOfReach()
    {
        await using var channel = Create(new UnansweringHub(givesUp: true), new FakeTimeProvider(), new LogRecorder());
        await channel.OpenAsync(groups: null, CancellationToken.None);

        var failure = await Assert.ThrowsAsync<HttpRequestException>(() => channel.IsKnownAsync(CancellationToken.None));

        Assert.Equal(ControlChannel.NoAnswerMessage, failure.Message);
        Assert.IsAssignableFrom<OperationCanceledException>(failure.InnerException);
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task ARequestCutByItsCaller_OrByTheEndOfTheClient_IsACancellation(bool byItsCaller)
    {
        var hub = new UnansweringHub(givesUp: false);
        using var http = new HttpClient(hub);
        await using var channel = new ControlChannel("http://hub", Guid.NewGuid(), http, new ClientOptions(), NullLogger.Instance);
        await channel.OpenAsync(groups: null, CancellationToken.None);
        using var caller = new CancellationTokenSource();

        var request = channel.IsKnownAsync(caller.Token);
        await hub.Asked.WaitAsync(TimeSpan.FromSeconds(5));
        if (byItsCaller)
        {
            caller.Cancel();
        }
        else
        {
            await channel.DisposeAsync();
            http.Dispose();
        }

        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => request.WaitAsync(TimeSpan.FromSeconds(5)));
    }

    /// <summary>
    /// Registers the client, then answers no request: it waits, or gives up by itself, as a handler whose
    /// <c>ConnectTimeout</c> the host set does.
    /// </summary>
    private sealed class UnansweringHub(bool givesUp) : HttpMessageHandler
    {
        private readonly TaskCompletionSource _asked = new(TaskCreationOptions.RunContinuationsAsynchronously);

        public Task Asked => _asked.Task;

        protected override async Task<HttpResponseMessage> SendAsync(HttpRequestMessage request, CancellationToken cancellationToken)
        {
            if (request.Method == HttpMethod.Get) return await RegisteredAsync("c-1", cancellationToken);

            _asked.TrySetResult();
            if (!givesUp) await Task.Delay(Timeout.Infinite, cancellationToken);
            throw new TaskCanceledException("The operation was canceled.",
                new TimeoutException("A connection could not be established within the configured ConnectTimeout."));
        }
    }

    private static async Task AdvanceUntilCompletedAsync(FakeTimeProvider clock, Task task)
    {
        for (var i = 0; i < 1000 && !task.IsCompleted; i++)
        {
            clock.Advance(TimeSpan.FromSeconds(1));
            await Task.Delay(5);
        }

        Assert.True(task.IsCompleted);
    }

    private sealed class SilentHub(Unanswered how) : HttpMessageHandler
    {
        private int _openings;

        public int Openings => Volatile.Read(ref _openings);

        protected override async Task<HttpResponseMessage> SendAsync(HttpRequestMessage request, CancellationToken cancellationToken)
        {
            Interlocked.Increment(ref _openings);
            switch (how)
            {
                case Unanswered.ConnectTimeout:
                    throw new TaskCanceledException("The operation was canceled.",
                        new TimeoutException("A connection could not be established within the configured ConnectTimeout."));
                case Unanswered.NoRegistration:
                    return new HttpResponseMessage(HttpStatusCode.OK) { Content = new StreamContent(new Pipe().Reader.AsStream()) };
                default:
                    await Task.Delay(Timeout.Infinite, cancellationToken);
                    throw new OperationCanceledException(cancellationToken);
            }
        }
    }

    [Fact]
    public async Task AReplacementAnsweredWithAnUnmarkedNotFound_RaisesAnHttpRequestException()
    {
        var hub = new NotFoundHub(marked: false, refusedOpenings: 2);
        await using var channel = new ControlChannel("http://hub", Guid.NewGuid(), new HttpClient(hub), new ClientOptions(), NullLogger.Instance);
        await channel.OpenAsync(groups: null, CancellationToken.None);

        var failure = await Assert.ThrowsAsync<HttpRequestException>(() => channel.ReplaceAsync(token: null, CancellationToken.None));

        Assert.Equal(HubAnswer.NoHubRouteMessage, failure.Message);
        Assert.True(channel.IsOpen);
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task APresenceAnsweredWithANotFound_IsAnUnknownStream_OnlyWhenTheHubMarkedIt(bool marked)
    {
        var hub = new NotFoundHub(marked);
        await using var channel = new ControlChannel("http://hub", Guid.NewGuid(), new HttpClient(hub), new ClientOptions(), NullLogger.Instance);
        await channel.OpenAsync(groups: null, CancellationToken.None);

        if (marked)
        {
            Assert.False(await channel.IsKnownAsync(CancellationToken.None));
        }
        else
        {
            await Assert.ThrowsAsync<HttpRequestException>(() => channel.IsKnownAsync(CancellationToken.None));
        }
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task ARequestAnsweredWithANotFound_IsARefusal_OnlyWhenTheHubMarkedIt(bool marked)
    {
        using var response = NotFoundHub.NotFound(marked);

        if (marked)
        {
            var refusal = await Assert.ThrowsAsync<HubRequestFailedException>(() => HubAnswer.EnsureAcceptedAsync(response));
            Assert.Equal(HubRequestFailureCategory.Refused, refusal.Category);
        }
        else
        {
            await Assert.ThrowsAsync<HttpRequestException>(() => HubAnswer.EnsureAcceptedAsync(response));
        }
    }

    [Fact]
    public async Task ATooManyRequestsThatCarriesTheHubsError_IsARefusal_AndOneWithout_IsNot()
    {
        using var fromHub = new HttpResponseMessage(HttpStatusCode.TooManyRequests)
        {
            Content = System.Net.Http.Json.JsonContent.Create(new HubError("Too many."), options: ControlPlane.Json)
        };
        using var fromAProxy = new HttpResponseMessage(HttpStatusCode.TooManyRequests)
        {
            Content = new StringContent("<html>Slow down</html>", Encoding.UTF8, "text/html")
        };

        var refusal = await Assert.ThrowsAsync<HubRequestFailedException>(() => HubAnswer.EnsureAcceptedAsync(fromHub));
        Assert.Equal("Too many.", refusal.Message);
        Assert.Equal(HubRequestFailureCategory.RateLimited, refusal.Category);

        var failure = await Assert.ThrowsAsync<HttpRequestException>(() => HubAnswer.EnsureAcceptedAsync(fromAProxy));
        Assert.Equal(HttpStatusCode.TooManyRequests, failure.StatusCode);
    }

    [Fact]
    public async Task AServiceUnavailableThatCarriesTheHubsError_IsRefused_AndOneWithout_IsNot()
    {
        using var fromHub = new HttpResponseMessage(HttpStatusCode.ServiceUnavailable)
        {
            Content = System.Net.Http.Json.JsonContent.Create(new HubError("The hub is shutting down."), options: ControlPlane.Json)
        };
        fromHub.Headers.Add(WireRoutes.RefusedHeader, "1");

        using var fromAProxy = new HttpResponseMessage(HttpStatusCode.ServiceUnavailable)
        {
            Content = new StringContent("<html>Unavailable</html>", Encoding.UTF8, "text/html")
        };
        using var fromAProxyWithJson = new HttpResponseMessage(HttpStatusCode.ServiceUnavailable)
        {
            Content = new StringContent("""{"message":"gateway unavailable"}""", Encoding.UTF8, "application/json")
        };
        using var fromHubWithBadJson = new HttpResponseMessage(HttpStatusCode.ServiceUnavailable)
        {
            Content = new StringContent("{not-json", Encoding.UTF8, "application/json")
        };
        fromHubWithBadJson.Headers.Add(WireRoutes.RefusedHeader, "1");

        var refusal = await Assert.ThrowsAsync<HubRequestFailedException>(() => HubAnswer.EnsureAcceptedAsync(fromHub));
        Assert.Equal("The hub is shutting down.", refusal.Message);
        Assert.Equal(HubRequestFailureCategory.Refused, refusal.Category);

        var proxyHtmlFailure = await Assert.ThrowsAsync<HttpRequestException>(() => HubAnswer.EnsureAcceptedAsync(fromAProxy));
        Assert.Equal(HttpStatusCode.ServiceUnavailable, proxyHtmlFailure.StatusCode);

        var proxyJsonFailure = await Assert.ThrowsAsync<HttpRequestException>(() => HubAnswer.EnsureAcceptedAsync(fromAProxyWithJson));
        Assert.Equal(HttpStatusCode.ServiceUnavailable, proxyJsonFailure.StatusCode);

        var malformedFailure = await Assert.ThrowsAsync<HttpRequestException>(() => HubAnswer.EnsureAcceptedAsync(fromHubWithBadJson));
        Assert.Equal(HttpStatusCode.ServiceUnavailable, malformedFailure.StatusCode);
    }

    [Theory]
    [InlineData("""{"message":"Refused."}""")]
    [InlineData("""{"message":"Refused.","code":99}""")]
    public async Task AConflictWhoseCategoryIsAbsentOrUnknown_IsAnAnswerTheClientCannotRead_NotARefusal(string body)
    {
        using var response = new HttpResponseMessage(HttpStatusCode.Conflict)
        {
            Content = new StringContent(body, Encoding.UTF8, "application/json")
        };

        var failure = await Assert.ThrowsAsync<HttpRequestException>(() => HubAnswer.EnsureAcceptedAsync(response));

        Assert.Equal(HttpRequestError.InvalidResponse, failure.HttpRequestError);
        Assert.Equal(HttpStatusCode.Conflict, failure.StatusCode);
        Assert.Equal(HubAnswer.UnreadableRefusalMessage, failure.Message);
    }

    [Theory]
    [InlineData("<html>Conflict</html>", "text/html")]
    [InlineData("", "application/json")]
    [InlineData("null", "application/json")]
    [InlineData("""{"message":"Refused.","code":"refused"}""", "application/json")]
    [InlineData("""{"message":"Refused.","code":1}""", "application/json; charset=unknown")]
    public async Task AConflictWhoseBodyCannotBeRead_IsAnAnswerTheClientCannotRead(string body, string contentType)
    {
        using var response = Answer(HttpStatusCode.Conflict, body, contentType);

        var failure = await Assert.ThrowsAsync<HttpRequestException>(() => HubAnswer.EnsureAcceptedAsync(response));

        Assert.Equal(HttpRequestError.InvalidResponse, failure.HttpRequestError);
        Assert.Equal(HttpStatusCode.Conflict, failure.StatusCode);
        Assert.Equal(HubAnswer.UnreadableRefusalMessage, failure.Message);
    }

    [Theory]
    [InlineData("{not-json", "application/json")]
    [InlineData("""{"message":42}""", "application/json")]
    [InlineData("""{"message":"Too many."}""", "application/json; charset=unknown")]
    [InlineData("""{"message":"Too many."}""", "text/plain")]
    public async Task ATooManyRequestsWhoseBodyCannotBeRead_IsNoRefusalOfTheHubs(string body, string contentType)
    {
        using var response = Answer(HttpStatusCode.TooManyRequests, body, contentType);

        var failure = await Assert.ThrowsAsync<HttpRequestException>(() => HubAnswer.EnsureAcceptedAsync(response));

        Assert.Equal(HttpStatusCode.TooManyRequests, failure.StatusCode);
    }

    [Theory]
    [InlineData(HttpStatusCode.OK, false)]
    [InlineData(HttpStatusCode.OK, true)]
    [InlineData(HttpStatusCode.MisdirectedRequest, true)]
    public async Task AnAnswerWhoseBodyCannotBeRead_ReachesTheCallerAsAnInvalidResponse(HttpStatusCode status, bool opensATransfer)
    {
        await using var client = TestClients.Create(new UnreadableHub(status), "http://hub");
        await client.ConnectAsync();

        var failure = await Assert.ThrowsAsync<HttpRequestException>(() =>
            opensATransfer ? client.InitTransferAsync(Guid.NewGuid()) : client.GetReceiversAsync());

        Assert.Equal(HttpRequestError.InvalidResponse, failure.HttpRequestError);
        Assert.Equal(status, failure.StatusCode);
        Assert.Equal(HubAnswer.UnreadableAnswerMessage, failure.Message);
        Assert.IsType<JsonException>(failure.InnerException);
    }

    private static HttpResponseMessage Answer(HttpStatusCode status, string body, string contentType)
    {
        var response = new HttpResponseMessage(status) { Content = new ByteArrayContent(Encoding.UTF8.GetBytes(body)) };
        response.Content.Headers.TryAddWithoutValidation("Content-Type", contentType);
        return response;
    }

    /// <summary>Registers the client, and answers every other request with a page that is not the hub's.</summary>
    private sealed class UnreadableHub(HttpStatusCode status) : HttpMessageHandler
    {
        protected override async Task<HttpResponseMessage> SendAsync(HttpRequestMessage request, CancellationToken cancellationToken) =>
            request.RequestUri!.AbsolutePath.EndsWith("/" + WireRoutes.EventsSegment, StringComparison.Ordinal)
                ? await RegisteredAsync("c-1", cancellationToken)
                : Answer(status, "<html>Sign in</html>", "text/html");
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task AProbeAnsweredWithANotFound_HearsTheHub_OnlyWhenTheHubMarkedIt(bool marked)
    {
        await using var client = TestClients.Create(new NotFoundHub(marked), "http://hub");
        var probe = client.Connection.ProbeAsync("transfer-1", affinity: null, CancellationToken.None);

        if (marked)
        {
            Assert.True(await probe);
        }
        else
        {
            await Assert.ThrowsAsync<HttpRequestException>(() => probe);
        }
    }

    [Theory]
    [InlineData(true, "The hub refused the token (404).")]
    [InlineData(false, HubAnswer.NoHubRouteMessage)]
    public async Task ARenewalAnsweredWithANotFound_IsARefusal_OnlyWhenTheHubMarkedIt(bool marked, string message)
    {
        await using var channel = new ControlChannel("http://hub", Guid.NewGuid(), new HttpClient(new NotFoundHub(marked)), new ClientOptions(), NullLogger.Instance);
        await using var renewer = new TokenRenewer(channel, TimeSpan.FromSeconds(30), NullLogger.Instance);

        var failure = await Assert.ThrowsAsync<HttpRequestException>(() => renewer.PushNowAsync("token", CancellationToken.None));

        Assert.Equal(message, failure.Message);
    }

    [Fact]
    public void WithCookie_SetsTheCookie_AndKeepsTheOthers()
    {
        Assert.Equal("session=1; affinity=b", ClientCookies.With("affinity=a; session=1", "affinity", "b"));
        Assert.Equal("affinity=b", ClientCookies.With(null, "affinity", "b"));
        Assert.Equal("ARRAffinitySameSite=a; ARRAffinity=b", ClientCookies.With("ARRAffinity=a; ARRAffinitySameSite=a", "ARRAffinity", "b"));
    }

    [Fact]
    public async Task AToken_IsAskedForOnce_ThenHeld()
    {
        // Arrange
        var options = new ClientOptions();
        int callCount = 0;
        Func<CancellationToken, Task<string>> provider = _ =>
        {
            callCount++;
            return Task.FromResult($"token_{callCount}");
        };

        await using var channel = Create(options, provider);

        // Act 1: Fetch (initial)
        var token1 = await channel.Tokens.GetAsync();

        // Assert 1
        Assert.Equal("token_1", token1);
        Assert.Equal(1, callCount);

        // Act 2: Fetch again (should be cached)
        var token2 = await channel.Tokens.GetAsync();

        // Assert 2
        Assert.Equal("token_1", token2);
        Assert.Equal(1, callCount); // Still 1
    }

    [Fact]
    public async Task AcquireAsync_AsksForAnotherToken_WhateverTheOneHeldIsWorth()
    {
        // Arrange
        var options = new ClientOptions();
        int callCount = 0;
        Func<CancellationToken, Task<string>> provider = _ =>
        {
            callCount++;
            return Task.FromResult($"token_{callCount}");
        };

        await using var channel = Create(options, provider);

        // Fill cache
        await channel.Tokens.GetAsync();
        Assert.Equal(1, callCount);

        // Act
        var token = await channel.Tokens.AcquireAsync();

        // Assert
        Assert.Equal("token_2", token);
        Assert.Equal(2, callCount);
    }

    [Fact]
    public async Task DisposeAsync_CalledTwice_IsNotAnError()
    {
        var channel = Create(new ClientOptions());

        await channel.DisposeAsync();

        // The convention is the sessions' (SessionDisposalTests): a second release is a defensive
        // call, not a caller error. The second Cancel() on the disposed lifetime source threw.
        await channel.DisposeAsync();
    }

    [Fact]
    public async Task DisposeAsync_AfterConnecting_CalledTwice_IsNotAnError()
    {
        using var host = TestHubServerFactory.CreateHost();
        var channel = new ControlChannel("http://localhost", Guid.NewGuid(), new HttpClient(host.GetTestServer().CreateHandler()),
            new ClientOptions(), NullLogger.Instance);
        await channel.OpenAsync(groups: null, CancellationToken.None);

        await channel.DisposeAsync();
        await channel.DisposeAsync();
    }

    [Fact]
    public async Task AStreamLostWhileItIsReplaced_IsSaidToBeBack_AndRunsReopened_Once()
    {
        var hub = new HeldHub();
        var log = new LogRecorder();
        var clock = new FakeTimeProvider();
        await using var channel = Create(hub, clock, log);
        var reopened = 0;
        channel.Reopened = _ => { Interlocked.Increment(ref reopened); return Task.CompletedTask; };
        await channel.OpenAsync(groups: null, CancellationToken.None);

        var replacement = hub.Hold(2);
        var replacing = channel.ReplaceAsync(token: null, CancellationToken.None);
        await hub.Lose(1, () => log.Has(LogLevel.Warning, "The stream of events from the hub ended"));
        replacement.SetResult();
        await replacing;

        // The reopening wakes up to find the stream replaced. Several steps: it may arm its delay after the first.
        for (var i = 0; i < 5; i++)
        {
            clock.Advance(TimeSpan.FromSeconds(1));
            await Task.Delay(50);
        }

        Assert.True(channel.IsOpen);
        Assert.Equal(1, Volatile.Read(ref reopened));
        Assert.Single(log.MessagesFrom(LogLevel.Information), m => m.Contains("The stream of events from the hub is back."));
        Assert.Equal(2, hub.Openings);
    }

    /// <summary>
    /// Two openings under way together register the client twice, and closing the one that lost the place can
    /// mark the client disconnected.
    /// </summary>
    [Fact]
    public async Task AReopeningOvertakenByAReplacement_OpensNothing_AndSaysNothingOnceTheStreamIsBack()
    {
        var hub = new HeldHub();
        var log = new LogRecorder();
        var clock = new FakeTimeProvider();
        await using var channel = Create(hub, clock, log);
        await channel.OpenAsync(groups: null, CancellationToken.None);

        var replacement = hub.Hold(2);
        var replacing = channel.ReplaceAsync(token: null, CancellationToken.None);
        await hub.Lose(1, () => log.Has(LogLevel.Warning, "The stream of events from the hub ended"));

        // Past the reopening's delay, by steps: it may arm it after the first.
        for (var i = 0; i < 5; i++)
        {
            clock.Advance(TimeSpan.FromSeconds(1));
            await Task.Delay(50);
        }

        Assert.Equal(2, hub.Openings);

        replacement.SetResult();
        await replacing;
        await Task.Delay(200);

        Assert.True(channel.IsOpen);
        Assert.Equal(2, hub.Openings);
        Assert.EndsWith("The stream of events from the hub is back.", log.MessagesFrom(LogLevel.Information)[^1]);
    }

    [Fact]
    public async Task AReplacementOfAStreamThatHolds_SaysNothing_AndDoesNotRunReopened()
    {
        var log = new LogRecorder();
        await using var channel = Create(new HeldHub(), new FakeTimeProvider(), log);
        var reopened = 0;
        channel.Reopened = _ => { Interlocked.Increment(ref reopened); return Task.CompletedTask; };
        await channel.OpenAsync(groups: null, CancellationToken.None);

        await channel.ReplaceAsync(token: null, CancellationToken.None);
        await Task.Delay(200);

        Assert.Empty(log.MessagesFrom(LogLevel.Information));
        Assert.Equal(0, Volatile.Read(ref reopened));
    }

    private static async Task Until(Func<bool> condition)
    {
        for (var i = 0; i < 1000 && !condition(); i++) await Task.Delay(5);
        Assert.True(condition());
    }

    private static ControlChannel Create(HttpMessageHandler hub, TimeProvider clock, LogRecorder log) =>
        new("http://hub", Guid.NewGuid(), new HttpClient(hub), new ClientOptions { TimeProvider = clock }, log.Factory.CreateLogger("channel"));

    /// <summary>Registers every opening of a stream (the first is 1), one held until its hold is settled, and can lose one.</summary>
    private sealed class HeldHub : HttpMessageHandler
    {
        private readonly ConcurrentDictionary<int, TaskCompletionSource> _holds = new();
        private readonly ConcurrentDictionary<int, PipeWriter> _streams = new();
        private int _openings;

        public int Openings => Volatile.Read(ref _openings);

        public TaskCompletionSource Hold(int opening) =>
            _holds[opening] = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);

        public async Task Lose(int opening, Func<bool> noticed)
        {
            _streams[opening].Complete();
            await Until(noticed);
        }

        protected override async Task<HttpResponseMessage> SendAsync(HttpRequestMessage request, CancellationToken cancellationToken)
        {
            var opening = Interlocked.Increment(ref _openings);
            if (_holds.TryGetValue(opening, out var hold)) await hold.Task.WaitAsync(cancellationToken);

            var (response, stream) = await RegisteredStreamAsync($"c-{opening}", cancellationToken);
            _streams[opening] = stream;
            return response;
        }
    }

    private static ControlChannel Create(ClientOptions options, Func<CancellationToken, Task<string>>? provider = null) =>
        new("http://hub", Guid.NewGuid(), new HttpClient(), options, NullLogger.Instance, initialAccessToken: null, tokenProvider: provider);

    /// <summary>
    /// Answers every opening of a stream with the registration and then nothing, and sets
    /// <c>setCookies</c> on the answer to a request that carried no cookie.
    /// </summary>
    private sealed class StreamingHub(params string[] setCookies) : HttpMessageHandler
    {
        private readonly ConcurrentQueue<string?> _streamCookies = new();
        private int _opened;

        public string?[] StreamCookies => [.. _streamCookies];

        protected override async Task<HttpResponseMessage> SendAsync(HttpRequestMessage request, CancellationToken cancellationToken)
        {
            var cookie = request.Headers.TryGetValues("Cookie", out var values) ? string.Join("; ", values) : null;
            _streamCookies.Enqueue(cookie);

            var response = await RegisteredAsync($"c-{Interlocked.Increment(ref _opened)}", cancellationToken);
            if (cookie == null && setCookies.Length > 0) response.Headers.Add("Set-Cookie", setCookies);
            return response;
        }
    }

    /// <summary>
    /// Registers every opening of a stream but those of <c>refusedOpenings</c> (the first is 1), and
    /// answers those and every other request with a 404, which carries the hub's mark when
    /// <c>marked</c>.
    /// </summary>
    private sealed class NotFoundHub(bool marked, params int[] refusedOpenings) : HttpMessageHandler
    {
        private int _openings;

        public int Openings => Volatile.Read(ref _openings);

        public static HttpResponseMessage NotFound(bool marked) =>
            marked ? HubResponse.With(HttpStatusCode.NotFound) : new HttpResponseMessage(HttpStatusCode.NotFound);

        protected override async Task<HttpResponseMessage> SendAsync(HttpRequestMessage request, CancellationToken cancellationToken)
        {
            if (request.RequestUri!.AbsolutePath.EndsWith("/" + WireRoutes.EventsSegment, StringComparison.Ordinal))
            {
                var opening = Interlocked.Increment(ref _openings);
                if (!refusedOpenings.Contains(opening)) return await RegisteredAsync($"c-{opening}", cancellationToken);
            }

            return NotFound(marked);
        }
    }

    /// <summary>A stream that opens with the registration under <paramref name="connectionId"/>, then carries nothing.</summary>
    private static async Task<HttpResponseMessage> RegisteredAsync(string connectionId, CancellationToken cancellationToken) =>
        (await RegisteredStreamAsync(connectionId, cancellationToken)).Response;

    private static async Task<(HttpResponseMessage Response, PipeWriter Stream)> RegisteredStreamAsync(string connectionId, CancellationToken cancellationToken)
    {
        var pipe = new Pipe();
        var registered = $"event: {ControlPlane.Registered}\ndata: {{\"connectionId\":\"{connectionId}\"}}\n\n";
        await pipe.Writer.WriteAsync(Encoding.UTF8.GetBytes(registered), cancellationToken);

        return (new HttpResponseMessage(HttpStatusCode.OK) { Content = new StreamContent(pipe.Reader.AsStream()) }, pipe.Writer);
    }

    [Fact]
    public async Task OpenAsync_CancelledDuringCookieReopen_DisposesFirstStream()
    {
        var hub = new CookieReopenCancelledHub();
        await using var channel = new ControlChannel("http://hub", Guid.NewGuid(), new HttpClient(hub), new ClientOptions(), NullLogger.Instance);
        using var cts = new CancellationTokenSource();

        var open = channel.OpenAsync(groups: null, cts.Token);
        await hub.SecondOpenStarted.Task.WaitAsync(TimeSpan.FromSeconds(5));
        cts.Cancel();

        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => open);
        Assert.True(hub.FirstStreamDisposed);
    }

    private sealed class CookieReopenCancelledHub : HttpMessageHandler
    {
        private int _openings;
        public TaskCompletionSource SecondOpenStarted { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);
        public volatile bool FirstStreamDisposed;

        protected override async Task<HttpResponseMessage> SendAsync(HttpRequestMessage request, CancellationToken cancellationToken)
        {
            var n = Interlocked.Increment(ref _openings);
            if (n == 1)
            {
                var payload = Encoding.UTF8.GetBytes($"event: {ControlPlane.Registered}\ndata: {{\"connectionId\":\"c-1\"}}\n\n");
                var response = new HttpResponseMessage(HttpStatusCode.OK)
                {
                    Content = new StreamContent(new TrackingStream(payload, () => FirstStreamDisposed = true))
                };
                response.Headers.Add("Set-Cookie", "affinity=instance-a; path=/");
                return response;
            }

            SecondOpenStarted.TrySetResult();
            await Task.Delay(Timeout.Infinite, cancellationToken);
            throw new OperationCanceledException(cancellationToken);
        }

        private sealed class TrackingStream(byte[] prefix, Action onDispose) : Stream
        {
            private int _offset;
            public override async ValueTask<int> ReadAsync(Memory<byte> buffer, CancellationToken cancellationToken = default)
            {
                if (_offset >= prefix.Length)
                {
                    await Task.Delay(Timeout.Infinite, cancellationToken);
                    return 0;
                }

                var count = Math.Min(buffer.Length, prefix.Length - _offset);
                prefix.AsMemory(_offset, count).CopyTo(buffer);
                _offset += count;
                return count;
            }

            public override Task<int> ReadAsync(byte[] buffer, int offset, int count, CancellationToken cancellationToken) =>
                ReadAsync(buffer.AsMemory(offset, count), cancellationToken).AsTask();

            protected override void Dispose(bool disposing)
            {
                if (disposing) onDispose();
                base.Dispose(disposing);
            }

            public override bool CanRead => true;
            public override bool CanSeek => false;
            public override bool CanWrite => false;
            public override long Length => throw new NotSupportedException();
            public override long Position { get => throw new NotSupportedException(); set => throw new NotSupportedException(); }
            public override void Flush() { }
            public override int Read(byte[] buffer, int offset, int count) => throw new NotSupportedException();
            public override long Seek(long offset, SeekOrigin origin) => throw new NotSupportedException();
            public override void SetLength(long value) => throw new NotSupportedException();
            public override void Write(byte[] buffer, int offset, int count) => throw new NotSupportedException();
        }
    }
}
