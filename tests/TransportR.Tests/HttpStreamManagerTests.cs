using System.Net;
using Microsoft.Extensions.Logging;
using Microsoft.IO;
using TransportR.Client;
using TransportR.Client.Configuration;
using TransportR.Client.Internal;
using TransportR.Client.Protocol;
using TransportR.Client.Sessions;
using TransportR.Protocol;
using TransportR.Tests.TestHelpers;

namespace TransportR.Tests;

public class HttpStreamManagerTests
{
    private readonly StubSessionContext _stubContext;
    private readonly StubHttpMessageHandler _httpHandler;
    private readonly string _transferId = Guid.NewGuid().ToString();

    public HttpStreamManagerTests()
    {
        _httpHandler = new StubHttpMessageHandler();
        var httpClient = new HttpClient(_httpHandler) { BaseAddress = new Uri("http://test/") };

        _stubContext = new StubSessionContext(httpClient);
    }

    [Fact]
    public async Task StartStreams_Success_ReturnsSuccessResult()
    {
        // Arrange
        await using var manager = new HttpStreamManager(_stubContext, _stubContext, _transferId, "http://test/data", affinity: null);
        _httpHandler.SetResponse(HttpStatusCode.OK);

        // Act
        manager.StartStreams(
            isSender: true,
            writeAction: (s, t) => Task.CompletedTask,
            readAction: (s, t) => Task.CompletedTask,
            sessionToken: CancellationToken.None);

        var result = await manager.SenderTask!;

        // Assert
        Assert.Equal(StreamOutcome.Ended, result.Outcome);
    }

    [Fact]
    public async Task StartStreams_404_ReturnsFatalFailure()
    {
        // Arrange
        await using var manager = new HttpStreamManager(_stubContext, _stubContext, _transferId, "http://test/data", affinity: null);
        _httpHandler.SetResponse(HttpStatusCode.NotFound);

        // Act
        manager.StartStreams(
            isSender: true,
            writeAction: (s, t) => Task.CompletedTask,
            readAction: (s, t) => Task.CompletedTask,
            sessionToken: CancellationToken.None);

        var result = await manager.SenderTask!;

        // Assert
        Assert.Equal(StreamOutcome.Gone, result.Outcome);
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task StartStreams_Unmarked404_ReturnsRetryableFailure(bool isSender)
    {
        var client = new HttpClient(new RawHandler(HttpStatusCode.NotFound)) { BaseAddress = new Uri("http://test/") };
        var context = new StubSessionContext(client);
        await using var manager = new HttpStreamManager(context, context, _transferId, "http://test/data", affinity: null);

        manager.StartStreams(
            isSender,
            writeAction: async (s, t) =>
            {
                await s.WriteAsync(new byte[] { 1 }, t);
                await s.FlushAsync(t);
            },
            readAction: (s, t) => Task.CompletedTask,
            sessionToken: CancellationToken.None);

        var result = await (isSender ? manager.SenderTask! : manager.ReceiverTask!);

        Assert.Equal(StreamOutcome.Retryable, result.Outcome);
    }

    [Fact]
    public async Task StartStreams_500_ReturnsRetryableFailure()
    {
        // Arrange
        await using var manager = new HttpStreamManager(_stubContext, _stubContext, _transferId, "http://test/data", affinity: null);
        _httpHandler.SetResponse(HttpStatusCode.InternalServerError);

        // Act
        manager.StartStreams(
            isSender: true,
            writeAction: (s, t) => Task.CompletedTask,
            readAction: (s, t) => Task.CompletedTask,
            sessionToken: CancellationToken.None);

        var result = await manager.SenderTask!;

        // Assert
        Assert.Equal(StreamOutcome.Retryable, result.Outcome);
    }

    [Fact]
    public async Task StartStreams_ProtocolViolation_ReturnsFatalFailure()
    {
        // Arrange
        await using var manager = new HttpStreamManager(_stubContext, _stubContext, _transferId, "http://test/data", affinity: null);
        _httpHandler.SetResponse(HttpStatusCode.OK);

        // Act
        manager.StartStreams(
            isSender: true,
            writeAction: (s, t) => Task.CompletedTask,
            readAction: (s, t) => throw new WireProtocolViolationException("Unsupported protocol version: 1 (expected 2)"),
            sessionToken: CancellationToken.None);

        var result = await manager.SenderTask!;

        // Assert: a protocol violation is never worth retrying - reconnecting repeats it.
        Assert.Equal(StreamOutcome.Fatal, result.Outcome);
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task StartStreams_AsksForHttp11Exactly_InBothDirections(bool isSender)
    {
        // The data plane is HTTP/1.1 on purpose, and the defaults are not what says so: a request
        // built by hand ignores the client's DefaultRequestVersion, and "1.1 or lower" is silent
        // about higher ones. Both directions are checked because each has its own request.
        var capture = new CapturingHandler();
        var client = new HttpClient(capture)
        {
            DefaultRequestVersion = HttpVersion.Version20,
            DefaultVersionPolicy = HttpVersionPolicy.RequestVersionOrHigher,
        };
        var context = new StubSessionContext(client);
        await using var manager = new HttpStreamManager(context, context, _transferId, "http://test/data", affinity: null);

        manager.StartStreams(
            isSender,
            writeAction: (s, t) => Task.CompletedTask,
            readAction: (s, t) => Task.CompletedTask,
            sessionToken: CancellationToken.None);
        await (isSender ? manager.SenderTask! : manager.ReceiverTask!);

        Assert.Equal(2, capture.Requests.Count);
        Assert.All(capture.Requests, request =>
        {
            Assert.Equal(HttpVersion.Version11, request.Version);
            Assert.Equal(HttpVersionPolicy.RequestVersionExact, request.VersionPolicy);
        });
    }

    [Fact]
    public async Task AnUpgrade_AsksForHttp11Exactly_Too()
    {
        // The handler answers it 200, which is no upgrade: the stream falls back, and the check below
        // covers all three requests.
        var capture = new CapturingHandler();
        var client = new HttpClient(capture)
        {
            DefaultRequestVersion = HttpVersion.Version20,
            DefaultVersionPolicy = HttpVersionPolicy.RequestVersionOrHigher,
        };
        var context = new StubSessionContext(client);
        context.Options.WriteTransportPolicy = TransportR.Client.WriteTransportPolicy.PreferWebSocket;
        await using var manager = new HttpStreamManager(context, context, _transferId, "http://test/data", affinity: null);

        manager.StartStreams(
            isSender: true,
            writeAction: (s, t) => Task.CompletedTask,
            readAction: (s, t) => Task.CompletedTask,
            sessionToken: CancellationToken.None);
        await manager.SenderTask!;

        Assert.Equal(3, capture.Requests.Count);
        Assert.All(capture.Requests, request =>
        {
            Assert.Equal(HttpVersion.Version11, request.Version);
            Assert.Equal(HttpVersionPolicy.RequestVersionExact, request.VersionPolicy);
        });
        Assert.Equal(TransportR.WriteTransport.Segments, manager.WriteTransport);
        Assert.Contains("200", manager.WriteTransportFallback);
    }

    // ========== A CONNECTION THAT TIMES OUT ==========

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task AReadStreamWhoseConnectionTimesOut_IsRetryable_NotCancelled(bool isSender)
    {
        var context = new StubSessionContext(new HttpClient(new UnreachableHandler(WireRoutes.ReceiveSegment)));
        await using var manager = new HttpStreamManager(context, context, _transferId, "http://test/data", affinity: null);

        manager.StartStreams(
            isSender,
            writeAction: (s, t) => Task.Delay(Timeout.Infinite, t),
            readAction: (s, t) => Task.CompletedTask,
            sessionToken: CancellationToken.None);

        var result = await (isSender ? manager.SenderTask! : manager.ReceiverTask!).WaitAsync(Bound);
        Assert.Equal(StreamOutcome.Retryable, result.Outcome);
    }

    [Theory]
    [InlineData(true, WriteTransportPolicy.SegmentsOnly)]
    [InlineData(false, WriteTransportPolicy.SegmentsOnly)]
    [InlineData(true, WriteTransportPolicy.PreferWebSocket)]
    public async Task AWriteStreamWhoseConnectionTimesOut_IsRetryable_NotCancelled(bool isSender, WriteTransportPolicy policy)
    {
        var context = new StubSessionContext(new HttpClient(new UnreachableHandler(WireRoutes.SendSegment)));
        context.Options.WriteTransportPolicy = policy;
        await using var manager = new HttpStreamManager(context, context, _transferId, "http://test/data", affinity: null);

        manager.StartStreams(
            isSender,
            writeAction: async (s, t) =>
            {
                await s.WriteAsync(new byte[] { 1 }, t);
                await s.FlushAsync(t);
            },
            readAction: (s, t) => Task.Delay(Timeout.Infinite, t),
            sessionToken: CancellationToken.None);

        var result = await (isSender ? manager.SenderTask! : manager.ReceiverTask!).WaitAsync(Bound);
        Assert.Equal(StreamOutcome.Retryable, result.Outcome);
    }

    /// <summary>
    /// Never connects for a request to <c>segment</c>, and answers any other 200. The timeout is .NET's own,
    /// which reports it as a cancellation nobody asked for.
    /// </summary>
    private sealed class UnreachableHandler(string segment) : DelegatingHandler(new SocketsHttpHandler
    {
        ConnectTimeout = TimeSpan.FromMilliseconds(100),
        ConnectCallback = static async (_, token) =>
        {
            await Task.Delay(Timeout.Infinite, token);
            return Stream.Null;
        },
    })
    {
        protected override Task<HttpResponseMessage> SendAsync(HttpRequestMessage request, CancellationToken cancellationToken) =>
            request.RequestUri!.AbsolutePath.EndsWith("/" + segment, StringComparison.Ordinal)
                ? base.SendAsync(request, cancellationToken)
                : Task.FromResult(new HttpResponseMessage(HttpStatusCode.OK) { Content = new ByteArrayContent([]) });
    }

    // ========== ATTEMPTS ==========

    private static readonly TimeSpan Bound = TimeSpan.FromSeconds(10);

    [Fact]
    public async Task AReadLoopThatRunsAtOnce_FindsTheWriteTaskOfItsOwnAttempt()
    {
        // The handler answers the GET at once, so the read loop runs while the streams start.
        var context = new StubSessionContext(new HttpClient(new CapturingHandler()));
        await using var manager = new HttpStreamManager(context, context, _transferId, "http://test/data", affinity: null);
        manager.StartStreams(
            isSender: true,
            writeAction: (s, t) => Task.CompletedTask,
            readAction: (s, t) => Task.CompletedTask,
            sessionToken: CancellationToken.None);
        await manager.SenderTask!.WaitAsync(Bound);

        var seen = new TaskCompletionSource<Task<HttpStreamManager.StreamResult>?>(TaskCreationOptions.RunContinuationsAsynchronously);
        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        manager.StartStreams(
            isSender: true,
            writeAction: (s, t) => release.Task.WaitAsync(t),
            readAction: (s, t) =>
            {
                seen.TrySetResult(manager.WriteTask);
                return release.Task.WaitAsync(t);
            },
            sessionToken: CancellationToken.None);

        var seenByTheReadLoop = await seen.Task.WaitAsync(Bound);
        Assert.NotNull(seenByTheReadLoop);
        Assert.Same(manager.WriteTask, seenByTheReadLoop);

        release.SetResult();
        Assert.Equal(StreamOutcome.Ended, (await manager.SenderTask!.WaitAsync(Bound)).Outcome);
    }

    [Fact]
    public async Task DisposeAsync_WaitsForTheStreamsOfAReplacedAttempt()
    {
        var context = new StubSessionContext(new HttpClient(new CapturingHandler()));
        var manager = new HttpStreamManager(context, context, _transferId, "http://test/data", affinity: null);

        var reading = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var unwound = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        manager.StartStreams(
            isSender: true,
            writeAction: (s, t) => Task.Delay(Timeout.Infinite, t),
            readAction: async (s, t) =>
            {
                reading.SetResult();
                try
                {
                    await Task.Delay(Timeout.Infinite, t);
                }
                finally
                {
                    // A read loop that takes its time to unwind once cancelled.
                    await unwound.Task;
                }
            },
            sessionToken: CancellationToken.None);
        await reading.Task.WaitAsync(Bound);

        // A reconnection: the first attempt is cancelled and left to unwind.
        manager.StartStreams(
            isSender: true,
            writeAction: (s, t) => Task.Delay(Timeout.Infinite, t),
            readAction: (s, t) => Task.Delay(Timeout.Infinite, t),
            sessionToken: CancellationToken.None);

        var disposing = manager.DisposeAsync().AsTask();
        try
        {
            await Task.WhenAny(disposing, Task.Delay(TimeSpan.FromMilliseconds(200)));
            Assert.False(disposing.IsCompleted, "DisposeAsync returned while a stream of the replaced attempt was still running.");
        }
        finally
        {
            unwound.TrySetResult();
        }

        await disposing.WaitAsync(Bound);
    }

    [Fact]
    public async Task AnAttemptWhoseStreamsEnded_DisposesItsSource_WhileTheNextOneRuns()
    {
        using var session = new CancellationTokenSource();
        var context = new StubSessionContext(new HttpClient(new CapturingHandler()));
        await using var manager = new HttpStreamManager(context, context, _transferId, "http://test/data", affinity: null);

        var firstToken = new TaskCompletionSource<CancellationToken>(TaskCreationOptions.RunContinuationsAsynchronously);
        manager.StartStreams(
            isSender: true,
            writeAction: (s, t) => Task.CompletedTask,
            readAction: (s, t) =>
            {
                firstToken.SetResult(t);
                return Task.CompletedTask;
            },
            sessionToken: session.Token);
        await manager.SenderTask!.WaitAsync(Bound);

        manager.StartStreams(
            isSender: true,
            writeAction: (s, t) => Task.Delay(Timeout.Infinite, t),
            readAction: (s, t) => Task.Delay(Timeout.Infinite, t),
            sessionToken: session.Token);

        // Left undisposed, the source of every attempt stays registered on the session's token.
        var token = await firstToken.Task.WaitAsync(Bound);
        await WaitUntil(() => SourceDisposed(token));
    }

    private static bool SourceDisposed(CancellationToken token)
    {
        try
        {
            _ = token.WaitHandle;
            return false;
        }
        catch (ObjectDisposedException)
        {
            return true;
        }
    }

    private static async Task WaitUntil(Func<bool> condition)
    {
        var deadline = DateTime.UtcNow + Bound;
        while (!condition())
        {
            if (DateTime.UtcNow > deadline) throw new TimeoutException("The condition did not become true in time.");
            await Task.Delay(10);
        }
    }

    // ========== STUBS ==========

    private class CapturingHandler : HttpMessageHandler
    {
        private readonly List<(Version Version, HttpVersionPolicy VersionPolicy)> _requests = new();

        public IReadOnlyList<(Version Version, HttpVersionPolicy VersionPolicy)> Requests
        {
            get { lock (_requests) return _requests.ToList(); }
        }

        protected override async Task<HttpResponseMessage> SendAsync(HttpRequestMessage request, CancellationToken cancellationToken)
        {
            lock (_requests) _requests.Add((request.Version, request.VersionPolicy));

            if (request.Method == HttpMethod.Post) return await Segments.RelayAsync(request, Stream.Null, cancellationToken);
            return new HttpResponseMessage(HttpStatusCode.OK) { Content = new ByteArrayContent(Array.Empty<byte>()) };
        }
    }

    private class StubHttpMessageHandler : HttpMessageHandler
    {
        private HttpStatusCode _statusCode = HttpStatusCode.OK;

        public void SetResponse(HttpStatusCode code)
        {
            _statusCode = code;
        }

        protected override async Task<HttpResponseMessage> SendAsync(HttpRequestMessage request, CancellationToken cancellationToken)
        {
            // A segment the hub takes is answered with what it relayed; a refusal is answered as is.
            if (request.Method == HttpMethod.Post && _statusCode == HttpStatusCode.OK)
            {
                return await Segments.RelayAsync(request, Stream.Null, cancellationToken);
            }

            var response = HubResponse.With(_statusCode);
            response.Content = new ByteArrayContent(Array.Empty<byte>());
            return response;
        }
    }

    private sealed class RawHandler(HttpStatusCode statusCode) : HttpMessageHandler
    {
        protected override Task<HttpResponseMessage> SendAsync(HttpRequestMessage request, CancellationToken cancellationToken) =>
            Task.FromResult(new HttpResponseMessage(statusCode) { Content = new ByteArrayContent([]) });
    }

    private class StubSessionContext : ISessionContext
    {
        public ILogger Logger { get; } = new StubLogger();
        public HttpClient HttpClient { get; }

        public int BatchFlushIntervalMs => 50;
        public RecyclableMemoryStreamManager StreamManager { get; } = new RecyclableMemoryStreamManager();
        public ClientOptions Options { get; } = new ClientOptions { WriteTransportPolicy = TransportR.Client.WriteTransportPolicy.SegmentsOnly };
        public StubSessionContext(HttpClient httpClient)
        {
            HttpClient = httpClient;
        }

        public void RemoveSession(string transferId) { }

        public Task<string?> GetAccessTokenAsync(bool forceRefresh = false, CancellationToken cancellationToken = default) => Task.FromResult<string?>(null);

        public Task ReportTransferAsync(string transferId, string? affinity, long items, long acks, CancellationToken cancellationToken) => Task.CompletedTask;

        public Task<bool> ProbeAsync(string transferId, string? affinity, CancellationToken cancellationToken) => Task.FromResult(false);

        public bool TryClaimUnboundedSendWarning() => true;

        public bool TryClaimUnboundedReceiveWarning() => true;
    }

    // Reuse StubLogger from others or duplicate for isolation
    private class StubLogger : ILogger, IDisposable
    {
        public void Log<TState>(LogLevel logLevel, EventId eventId, TState state, Exception? exception, Func<TState, Exception?, string> formatter) { }
        public bool IsEnabled(LogLevel logLevel) => true;
        public IDisposable? BeginScope<TState>(TState state) where TState : notnull => this;
        public void Dispose() { }
    }
}
