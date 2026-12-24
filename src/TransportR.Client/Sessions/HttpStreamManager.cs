using System.Net;
using System.Net.Http.Headers;
using System.Net.WebSockets;
using Microsoft.Extensions.Logging;
using TransportR.Client.Batching;
using TransportR.Client.Internal;
using TransportR.Client.Protocol;
using TransportR.Protocol;

namespace TransportR.Client.Sessions;

/// <summary>
/// How a stream attempt ended, which is what the session picks its next state on.
/// </summary>
internal enum StreamOutcome
{
    /// <summary>The request ran to its end, or the read side stopped reading.</summary>
    Ended,

    /// <summary>The attempt was cancelled, by the session or by its other stream failing.</summary>
    Cancelled,

    /// <summary>The hub does not know the transfer (404 or 410).</summary>
    Gone,

    /// <summary>The connection failed, and a new attempt may get past it.</summary>
    Retryable,

    /// <summary>A new attempt would fail the same way.</summary>
    Fatal,
}

/// <summary>
/// Manages the underlying HTTP streams for a data session.
/// Handles connection establishment and the single token-refresh retry; a stream that fails
/// for any other reason is handed back to the session, which decides whether to reconnect.
/// </summary>
internal class HttpStreamManager : IAsyncDisposable
{
    private readonly IStreamTransport _transport;
    private readonly ISessionConfig _config;
    private readonly string _transferId;
    private readonly string _dataUrl;
    private readonly string? _affinity;

    /// <param name="Refused">The hub answered the stream with a refusal, rather than the connection failing under it.</param>
    public readonly record struct StreamResult(StreamOutcome Outcome, string? ErrorMessage = null, bool Refused = false)
    {
        public bool IsSuccess => Outcome is StreamOutcome.Ended or StreamOutcome.Cancelled;

        /// <summary>
        /// What a <see cref="StreamOutcome.Fatal"/> outcome fails the transfer as, which only the stream
        /// that failed knows; set with every one, and read for no other outcome.
        /// </summary>
        public TransferFailureCategory Failure { get; init; }

        /// <summary>Public underlying exception for <see cref="StreamOutcome.Fatal"/>, when available.</summary>
        public Exception? Cause { get; init; }
    }

    /// <summary>
    /// Bounds a wait for the hub to end a read stream whose transfer may be over: after the write side
    /// is refused, and when a completed receiver is released. The hub ends the stream once the transfer
    /// is over, but one whose peer died, or that is not over after all, leaves it open.
    /// </summary>
    internal static readonly TimeSpan ReadSideEndTimeout = TimeSpan.FromSeconds(2);

    // A path that cuts a proven WebSocket, on the size of a message for one, would otherwise have the
    // session reconnect for ever where segments pass. A connection that lives this long has carried
    // something, and says nothing of the kind.
    private const int ShortLivedRupturesUntilFallback = 3;
    private static readonly TimeSpan ShortLived = TimeSpan.FromSeconds(30);

    private const int ControlStreamBufferSize = 16 * 1024;

    // Every attempt whose streams have not all ended, the current one included. A replaced attempt is
    // cancelled but not waited on, so it stays here until it has unwound: disposal waits for it, and
    // only then is its source let go.
    private readonly HashSet<StreamAttempt> _attempts = [];
    private volatile StreamAttempt? _current;
    private int _shortLivedRuptures;
    private volatile string? _webSocketUnavailable;
    private WriteTransport? _writeTransport;

    public Task<StreamResult>? SenderTask => _current is { IsSender: true } attempt ? attempt.Outcome : null;
    public Task<StreamResult>? ReceiverTask => _current is { IsSender: false } attempt ? attempt.Outcome : null;

    /// <summary>What carries the write stream of the current attempt; null before the first opens.</summary>
    public WriteTransport? WriteTransport => _writeTransport;

    /// <summary>Why this session does not use a WebSocket, once it has given up on one.</summary>
    public string? WriteTransportFallback => _webSocketUnavailable;

    /// <summary>
    /// The current attempt's task for whichever direction this side writes on (Data for a sender,
    /// Control for a receiver). Unlike <see cref="SenderTask"/>/<see cref="ReceiverTask"/>, which
    /// only resolve once <b>both</b> directions finish (or one fails), this resolves as soon as the
    /// hub answers the end of the write side, which it does once it has closed the stream - what a
    /// caller waiting to know a specific message actually reached the server needs, since the read
    /// side has no reason to end on its own.
    /// </summary>
    public Task<StreamResult>? WriteTask => _current?.Write;

    /// <summary>
    /// The current attempt's task for whichever direction this side reads on (Control for a sender,
    /// Data for a receiver), which resolves when the read loop returns. A receiver in its closing
    /// phase reads its data GET to the end, so for it this is the hub ending that request.
    /// </summary>
    public Task<StreamResult>? ReadTask => _current?.Read;

    /// <param name="affinity">The cookies of the hub instance holding the transfer's bridge, on every stream.</param>
    public HttpStreamManager(IStreamTransport transport, ISessionConfig config, string transferId, string dataUrl, string? affinity)
    {
        _transport = transport;
        _config = config;
        _transferId = transferId;
        _dataUrl = dataUrl;
        _affinity = affinity;
    }

    public void StartStreams(bool isSender, Func<Stream, CancellationToken, Task> writeAction, Func<Stream, CancellationToken, Task> readAction, CancellationToken sessionToken)
    {
        var source = CancellationTokenSource.CreateLinkedTokenSource(sessionToken);
        var token = source.Token;

        // A sender writes Data and reads Control, a receiver the other way round.
        var (writeType, readType) = isSender
            ? (ConnectionType.Data, ConnectionType.Control)
            : (ConnectionType.Control, ConnectionType.Data);

        // Created cold, so that the attempt is the current one before either stream runs: a read loop
        // that ends on its first chunk asks for the write task of its own attempt, not of the last one.
        var write = new Task<Task<StreamResult>>(() => RunWriteStreamAsync(writeType, writeAction, token));
        var read = new Task<Task<StreamResult>>(() => RunReadStreamAsync(readType, readAction, token));
        var attempt = new StreamAttempt(source, isSender, write.Unwrap(), read.Unwrap());
        attempt.Outcome = RunDualStreamAsync(attempt);
        attempt.Ended = EndAsync(attempt);

        StreamAttempt? replaced;
        lock (_attempts)
        {
            replaced = _current;
            _current = attempt;
            _attempts.Add(attempt);
        }

        replaced?.Cancel();

        var (data, control) = isSender ? (write, read) : (read, write);
        data.RunSynchronously(TaskScheduler.Default);
        control.RunSynchronously(TaskScheduler.Default);
    }

    /// <summary>
    /// What the session waits on: the first of the attempt's streams to fail, or the end of both. A
    /// failure cancels the other stream without waiting for it, so that the session reconnects at once;
    /// the attempt is then still unwinding, which <see cref="EndAsync"/> waits for. An attempt cancelled
    /// before both streams ended is <see cref="StreamOutcome.Cancelled"/>, never <see cref="StreamOutcome.Ended"/>:
    /// a closing receiver takes the end of its streams for the end of the transfer.
    /// </summary>
    private async Task<StreamResult> RunDualStreamAsync(StreamAttempt attempt)
    {
        var (written, read) = (attempt.Write, attempt.Read);
        var tasks = attempt.IsSender
            ? new List<Task<StreamResult>> { written, read }
            : new List<Task<StreamResult>> { read, written };

        var outcome = StreamOutcome.Ended;
        while (tasks.Count > 0)
        {
            var completedTask = await Task.WhenAny(tasks);
            tasks.Remove(completedTask);

            var result = await completedTask;
            if (!result.IsSuccess)
            {
                // What the hub relayed to the read side before refusing the write side may still be on
                // its way: a receiver's acknowledgement, refused because the sender's Abort ended the
                // transfer, comes back ahead of that Abort. Cancelling the read side now loses it, and
                // the session fails on the refusal instead of the Abort's reason. A cut is not waited
                // on: nothing says the hub is done with the read side, and the reconnection has to be quick.
                if (result.Refused && completedTask == written)
                {
                    try
                    {
                        await read.WaitAsync(ReadSideEndTimeout, _config.Options.TimeProvider);
                    }
                    catch (TimeoutException)
                    {
                        _config.Logger.LogDebug("The hub had not ended the read stream of Transfer={TransferId} after refusing its write stream", _transferId);
                    }
                }

                // This attempt's other stream, never the current attempt's: an attempt already
                // replaced is still unwinding here, and would cancel the streams that succeeded it.
                attempt.Cancel();
                return result;
            }

            if (result.Outcome == StreamOutcome.Cancelled) outcome = StreamOutcome.Cancelled;
        }

        return new StreamResult(outcome);
    }

    /// <summary>
    /// Lets go of an attempt once its streams and its outcome have all ended. Its source is disposed
    /// only then: the streams hold its token while they unwind, and a source never disposed stays
    /// registered on the session's token, one per reconnection, for as long as the session lives.
    /// </summary>
    private async Task EndAsync(StreamAttempt attempt)
    {
        try
        {
            await Task.WhenAll(attempt.Write, attempt.Read, attempt.Outcome);
        }
        catch (Exception ex)
        {
            // The session reads a stream's failure from the outcome; this is a stream that failed
            // after its attempt had already ended on the other one.
            _config.Logger.LogDebug(ex, "A stream of Transfer={TransferId} failed while its attempt unwound", _transferId);
        }

        lock (_attempts)
        {
            _attempts.Remove(attempt);
        }

        attempt.Source.Dispose();
    }

    /// <summary>
    /// Opens the sender's data stream with nothing in it and ends it cleanly, outside any attempt: the
    /// caller waits for the result before it disposes this.
    /// </summary>
    public Task<StreamResult> EndDataStreamAsync(CancellationToken token) =>
        RunWriteStreamAsync(ConnectionType.Data, static (_, _) => Task.CompletedTask, token);

    /// <summary>
    /// Opens a completed receiver's data GET again, outside any attempt, and reads it to its end. A hub that
    /// still holds the transfer accepts it, and <paramref name="writeAcknowledgement"/> then runs on a control
    /// stream; one that has retired it answers <see cref="StreamOutcome.Gone"/>, and nothing is written.
    /// </summary>
    public Task<StreamResult> AcknowledgeAgainAsync(Func<Stream, CancellationToken, Task> writeAcknowledgement, CancellationToken token) =>
        RunReadStreamAsync(ConnectionType.Data, async (input, readToken) =>
        {
            using var both = CancellationTokenSource.CreateLinkedTokenSource(readToken);
            var write = RunWriteStreamAsync(ConnectionType.Control, writeAcknowledgement, both.Token);
            var read = input.CopyToAsync(Stream.Null, both.Token);
            try
            {
                // Written, the acknowledgement may still be lost on its way to the sender: only the end of the
                // GET says that something changed.
                if (await Task.WhenAny(read, write) == read || (await write).IsSuccess) await read;
            }
            finally
            {
                both.Cancel();
                await write;
                await read.ConfigureAwait(ConfigureAwaitOptions.SuppressThrowing);
            }
        }, token);

    public void CancelStreams() => _current?.Cancel();

    /// <summary>
    /// Cancels every attempt, the replaced ones still unwinding included, and returns once all their
    /// streams have ended.
    /// </summary>
    public async ValueTask DisposeAsync()
    {
        StreamAttempt[] attempts;
        lock (_attempts)
        {
            attempts = [.. _attempts];
        }

        foreach (var attempt in attempts)
        {
            attempt.Cancel();
        }

        foreach (var attempt in attempts)
        {
            await attempt.Ended;
        }
    }

    /// <summary>
    /// Runs the write side as one opening of the stream, over what <see cref="OpenWriteStreamAsync"/>
    /// picks, ended once <paramref name="writeAction"/> returns. A refusal from the hub ends the attempt
    /// with what it means; a segment's own resends stay inside <see cref="SegmentedWriteStream"/>.
    /// </summary>
    private async Task<StreamResult> RunWriteStreamAsync(ConnectionType type, Func<Stream, CancellationToken, Task> writeAction, CancellationToken token)
    {
        WriteStream stream;
        try
        {
            stream = await OpenWriteStreamAsync(type, token);
        }
        catch (OperationCanceledException)
        {
            return new StreamResult(StreamOutcome.Cancelled);
        }
        catch (Exception ex)
        {
            return WriteStreamFailed(ex, type);
        }

        var openedAt = _config.Options.TimeProvider.GetTimestamp();
        await using (stream)
        {
            using var writing = CancellationTokenSource.CreateLinkedTokenSource(token, stream.Lost);
            try
            {
                await writeAction(stream, writing.Token);
                await stream.CompleteAsync(writing.Token);
                return new StreamResult(StreamOutcome.Ended);
            }
            // On the attempt's token alone: .NET reports a connection that timed out as a cancellation too.
            catch (OperationCanceledException) when (token.IsCancellationRequested)
            {
                _config.Logger.LogDebug("WriteLoop closed ({Type}) - Transfer={TransferId}", type, _transferId);
                return new StreamResult(StreamOutcome.Cancelled);
            }
            catch (Exception ex)
            {
                var result = WriteStreamFailed(stream.Failure ?? ex, type);
                if (stream is WebSocketWriteStream && result is { Outcome: StreamOutcome.Retryable, Refused: false })
                {
                    CountRupture(openedAt);
                }

                return result;
            }
        }
    }

    private StreamResult WriteStreamFailed(Exception failure, ConnectionType type)
    {
        switch (failure)
        {
            case StreamRefusedException refused:
                return new StreamResult(refused.Outcome, refused.Message, Refused: true) { Failure = refused.Failure };

            case WireProtocolViolationException violation:
                _config.Logger.LogError("Protocol violation, session failed: {Message}", failure.Message);
                return new StreamResult(StreamOutcome.Fatal, failure.Message)
                {
                    Failure = FailureOf(violation),
                    Cause = UnwrapPublicCause(violation)
                };

            default:
                _config.Logger.LogWarning("WriteLoop interrupted ({Type}) - Transfer={TransferId}: {Message}", type, _transferId, failure.Message);
                return new StreamResult(StreamOutcome.Retryable, failure.Message);
        }
    }

    /// <summary>
    /// A batch this side cannot decode, and a refusal of end-to-end encryption, are told apart from the
    /// rest of the protocol: the peer is sent an Abort for them, and each has its own cure.
    /// </summary>
    private static TransferFailureCategory FailureOf(WireProtocolViolationException violation) => violation switch
    {
        UndecodableBatchException => TransferFailureCategory.UndecodableOrUnserializableBatch,
        EndToEndEncryptionException => TransferFailureCategory.EndToEndEncryptionFailed,
        _ => TransferFailureCategory.ProtocolViolation,
    };

    internal static Exception? UnwrapPublicCause(Exception ex)
    {
        for (var current = ex; current is not null; current = current.InnerException)
        {
            if (current.GetType().IsVisible)
            {
                return current;
            }
        }
        return null;
    }

    private void CountRupture(long openedAt)
    {
        if (_config.Options.TimeProvider.GetElapsedTime(openedAt) >= ShortLived)
        {
            _shortLivedRuptures = 0;
        }
        else if (++_shortLivedRuptures >= ShortLivedRupturesUntilFallback)
        {
            GiveUpOnWebSocket($"{_shortLivedRuptures} connections in a row were cut within {ShortLived.TotalSeconds:0}s of opening");
        }
    }

    /// <summary>
    /// Opens the write stream over a WebSocket while the session has not given up on one, and over
    /// segments otherwise. Giving up lasts until the session ends: a transport that changes back and
    /// forth would have to pay for the test again at each reconnection.
    /// </summary>
    /// <exception cref="StreamRefusedException">The hub refused the stream, or a WebSocket is required and the path carries none.</exception>
    private async Task<WriteStream> OpenWriteStreamAsync(ConnectionType type, CancellationToken token)
    {
        var bufferSize = type == ConnectionType.Control ? ControlStreamBufferSize : _config.Options.StreamBufferSize;
        var policy = _config.Options.WriteTransportPolicy;
        if (policy != WriteTransportPolicy.SegmentsOnly && _webSocketUnavailable == null
            && await TryOpenWebSocketAsync(type, token) is { } socket)
        {
            LogOpened(type, TransportR.WriteTransport.WebSocket);
            return new WebSocketWriteStream(socket, bufferSize);
        }

        if (policy == WriteTransportPolicy.RequireWebSocket)
        {
            throw new StreamRefusedException(StreamOutcome.Fatal, "The data stream requires a WebSocket, and the path to the hub does not carry one.")
            {
                Failure = TransferFailureCategory.Other,
            };
        }

        LogOpened(type, TransportR.WriteTransport.Segments);
        return new SegmentedWriteStream(
            _transport,
            _config.Logger,
            query => NewRequest(HttpMethod.Post, $"{_dataUrl}/{_transferId}/{WireRoutes.SendSegment}?{query}", type),
            bufferSize,
            type == ConnectionType.Data ? _config.Options.PresenceHeartbeatInterval : null);
    }

    private void LogOpened(ConnectionType type, WriteTransport transport)
    {
        _writeTransport = transport;
        _config.Logger.LogInformation("Write stream ({Type}) of Transfer={TransferId} opened over {Transport}", type, _transferId, transport);
    }

    /// <summary>
    /// Opens a WebSocket and proves that the path carries it (<see cref="ProvenWebSocket"/>). Returns null
    /// once the session has given up on one: an actual outage then fails on the first segment and
    /// reconnects as usual.
    /// </summary>
    /// <exception cref="StreamRefusedException">The hub refused the stream.</exception>
    private async Task<WebSocket?> TryOpenWebSocketAsync(ConnectionType type, CancellationToken token)
    {
        var options = _config.Options;
        var opening = await ProvenWebSocket.OpenAsync(
            _transport,
            ProvenWebSocket.UriOf(
                $"{_dataUrl}/{_transferId}/{WireRoutes.SendSegment}",
                $"{DataPlane.HeartbeatParameter}={(long)options.PresenceHeartbeatInterval.TotalMilliseconds}"),
            accessToken => ProvenWebSocket.NewSocket(type, _affinity, accessToken, options.PresenceHeartbeatInterval),
            options.WebSocketOpenBound,
            _config.Logger,
            token,
            options.TimeProvider);

        if (opening.Unavailable is { } reason)
        {
            GiveUpOnWebSocket(reason);
        }

        return opening.Socket;
    }

    private void GiveUpOnWebSocket(string reason)
    {
        _webSocketUnavailable = reason;
        _config.Logger.LogWarning("No WebSocket for the write stream of Transfer={TransferId}: {Reason}", _transferId, reason);
    }

    private async Task<StreamResult> RunReadStreamAsync(ConnectionType type, Func<Stream, CancellationToken, Task> readAction, CancellationToken token)
    {
        bool forceRefresh = false;

        while (!token.IsCancellationRequested)
        {
            try
            {
                using var request = NewRequest(HttpMethod.Get, $"{_dataUrl}/{_transferId}/{WireRoutes.ReceiveSegment}", type);

                // Add Authorization Header
                var tokenStr = await _transport.GetAccessTokenAsync(forceRefresh, token);
                if (!string.IsNullOrEmpty(tokenStr))
                {
                    request.Headers.Authorization = new AuthenticationHeaderValue("Bearer", tokenStr);
                }

                using var response = await _transport.HttpClient.SendAsync(request, HttpCompletionOption.ResponseHeadersRead, token);

                // 1. Handle Gone / marked NotFound (Fatal)
                if (response.StatusCode == HttpStatusCode.Gone
                    || (response.StatusCode == HttpStatusCode.NotFound && DataPlaneResponses.IsHubRefusal(response)))
                {
                    return new StreamResult(StreamOutcome.Gone, $"Transfer Gone ({response.StatusCode})");
                }

                if (response.StatusCode == HttpStatusCode.NotFound)
                {
                    _config.Logger.LogWarning(
                        "Stream NotFound (404) without {RefusedHeader} header for Transfer={TransferId}; treating as retryable",
                        WireRoutes.RefusedHeader, _transferId);
                    return new StreamResult(StreamOutcome.Retryable, $"Unexpected 404 NotFound without {WireRoutes.RefusedHeader} header");
                }

                // 2. Handle Unauthorized (401) - Token expired
                if (response.StatusCode == HttpStatusCode.Unauthorized)
                {
                    if (!forceRefresh)
                    {
                        // Retry once with forced refresh
                        _config.Logger.LogWarning("Stream Unauthorized (401). Refreshing token and retrying...");
                        forceRefresh = true;
                        continue;
                    }
                    else
                    {
                        // Second failure -> Retryable (force Session reconnect)
                        return new StreamResult(StreamOutcome.Retryable, "Unauthorized (401) - Check credentials");
                    }
                }

                response.EnsureSuccessStatusCode();

                using var stream = await response.Content.ReadAsStreamAsync(token);
                await readAction(stream, token);
                return new StreamResult(StreamOutcome.Ended);
            }
            // On the attempt's token alone, as for the write stream.
            catch (OperationCanceledException) when (token.IsCancellationRequested)
            {
                return new StreamResult(StreamOutcome.Cancelled);
            }
            catch (WireProtocolViolationException ex)
            {
                // The peer sent something this version cannot interpret; reconnecting would only
                // repeat the violation, so this is fatal rather than retryable.
                _config.Logger.LogError("Protocol violation, session failed: {Message}", ex.Message);
                return new StreamResult(StreamOutcome.Fatal, ex.Message)
                {
                    Failure = FailureOf(ex),
                    Cause = UnwrapPublicCause(ex)
                };
            }
            catch (Exception ex)
            {
                // Network errors allow retry
                _config.Logger.LogWarning("Stream failed, returning Retryable: {Message}", ex.Message);
                return new StreamResult(StreamOutcome.Retryable, ex.Message);
            }

            // Only a 401 loops here, to retry once with a refreshed token. Every other path
            // returns, including an exception: restarting a broken stream is DataSession's, so
            // that the decision to retry is taken where the session state is known.
        }

        return new StreamResult(StreamOutcome.Cancelled);
    }

    /// <summary>
    /// Asks the hub to end the transfer, on a request of its own. This is for an Abort that could not
    /// be written to the data stream: behind data nobody reads the stream is full, and a request is
    /// the only thing that still gets through. Best effort and bounded by <paramref name="timeout"/>;
    /// never throws. A hub that predates the route answers 404, which is no reason to say anything.
    /// </summary>
    /// <returns>True when the hub accepted the request.</returns>
    public async Task<bool> RequestAbortAsync(TimeSpan timeout)
    {
        using var cts = new CancellationTokenSource(timeout, _config.Options.TimeProvider);
        try
        {
            var refreshed = false;
            while (true)
            {
                using var request = new HttpRequestMessage(HttpMethod.Post, $"{_dataUrl}/{_transferId}/{WireRoutes.AbortSegment}");
                request.Version = HttpVersion.Version11;
                request.VersionPolicy = HttpVersionPolicy.RequestVersionExact;
                AddAffinity(request);

                var token = await _transport.GetAccessTokenAsync(forceRefresh: refreshed, cancellationToken: cts.Token);
                if (!string.IsNullOrEmpty(token))
                {
                    request.Headers.Authorization = new AuthenticationHeaderValue("Bearer", token);
                }

                using var response = await _transport.HttpClient.SendAsync(request, HttpCompletionOption.ResponseHeadersRead, cts.Token);
                if (response.IsSuccessStatusCode)
                {
                    _config.Logger.LogInformation("Asked the hub to end Transfer={TransferId}: the Abort could not be written to the data stream", _transferId);
                    return true;
                }

                if (response.StatusCode == HttpStatusCode.Unauthorized && !refreshed)
                {
                    _config.Logger.LogWarning("Abort request Unauthorized (401) for Transfer={TransferId}. Refreshing token and retrying...", _transferId);
                    refreshed = true;
                    continue;
                }

                _config.Logger.LogDebug("The hub did not end Transfer={TransferId}: {Status}", _transferId, response.StatusCode);
                break;
            }
        }
        catch (Exception ex)
        {
            _config.Logger.LogWarning("Could not ask the hub to end Transfer={TransferId} ({Message}); the receiver learns of it when the hub's bridge timeout expires", _transferId, ex.Message);
        }

        return false;
    }

    // Only the bridge's instance can carry the streams: one the client reached for another transfer
    // since, or for its own stream, is the wrong one.
    private void AddAffinity(HttpRequestMessage request)
    {
        if (!string.IsNullOrEmpty(_affinity))
        {
            request.Headers.TryAddWithoutValidation("Cookie", _affinity);
        }
    }

    private HttpRequestMessage NewRequest(HttpMethod method, string url, ConnectionType type)
    {
        var request = new HttpRequestMessage(method, url);
        request.Headers.Add(DataPlane.ConnectionTypeHeader, type.ToString());

        // Stated rather than inherited, on the segments as on the read side: the data plane runs on
        // HTTP/1.1, see "Data Plane Transport: HTTP/1.1" in TransportRArchitecture.md.
        request.Version = HttpVersion.Version11;
        request.VersionPolicy = HttpVersionPolicy.RequestVersionExact;

        AddAffinity(request);
        return request;
    }

    /// <summary>
    /// One opening of the pair of streams. It owns its cancellation source until its streams and its
    /// outcome have all ended, past the moment the manager moves on to the next attempt.
    /// </summary>
    private sealed class StreamAttempt(CancellationTokenSource source, bool isSender, Task<StreamResult> write, Task<StreamResult> read)
    {
        public CancellationTokenSource Source { get; } = source;
        public bool IsSender { get; } = isSender;
        public Task<StreamResult> Write { get; } = write;
        public Task<StreamResult> Read { get; } = read;

        /// <summary>See <see cref="RunDualStreamAsync"/>.</summary>
        public Task<StreamResult> Outcome { get; set; } = null!;

        /// <summary>See <see cref="EndAsync"/>; never faults.</summary>
        public Task Ended { get; set; } = null!;

        public void Cancel()
        {
            // An attempt that has ended has disposed its source, and has nothing left to cancel.
            try { Source.Cancel(); }
            catch (ObjectDisposedException) { }
        }
    }
}
