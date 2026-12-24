using System.Net;
using System.Net.Http.Headers;
using System.Net.Http.Json;
using System.Net.Mime;
using System.Net.ServerSentEvents;
using System.Text.Json;
using Microsoft.Extensions.Logging;
using TransportR.Client.Configuration;
using TransportR.Protocol;

namespace TransportR.Client.Internal;

/// <summary>
/// The client's side of the control plane: the stream of events the hub reaches it by, held open for
/// as long as the client is, and the requests it makes of the hub, each carrying the token held at
/// that moment and the affinity it is meant for.
/// </summary>
/// <remarks>
/// <para>
/// The stream is the registration. One that ends for any reason but disposal or its replacement is
/// opened again, with a growing, jittered delay, until it is back or the client is disposed. Each
/// opening registers the client afresh, from the principal of that request.
/// </para>
/// <para>
/// Cookies are kept here and not by the handler. The stream, discovery, the presence heartbeat and
/// the renewal carry the client's own, which a proxy with affinity sets; a transfer carries the
/// affinity of the instance holding its bridge, set on each of its requests. A cookie container on
/// the handler would override that one, since it wins over a header set by hand.
/// </para>
/// </remarks>
internal sealed class ControlChannel : IAsyncDisposable
{
    /// <summary>The message of every refusal: the hub answers them all alike, and says why only in its log.</summary>
    internal const string RefusedMessage = "The hub refused the request.";

    /// <summary>The message of a 404 that does not carry <see cref="WireRoutes.RefusedHeader"/>.</summary>
    internal const string NoHubRouteMessage = "The response did not come from a TransportR route (404).";

    /// <summary>The message of a 409 whose category is absent, one this version does not know, or in a body that cannot be read.</summary>
    internal const string UnreadableRefusalMessage = "The hub refused the request with a category this client cannot read (409).";

    /// <summary>The message of an answer whose body is not what the request asked for.</summary>
    internal const string UnreadableAnswerMessage = "The response to the request could not be read.";

    // Twice the hub's keepalive interval: a stream that carried nothing for this long is taken as cut.
    private static readonly TimeSpan StreamSilenceLimit = TimeSpan.FromSeconds(30);

    private static readonly TimeSpan FirstReopenDelay = TimeSpan.FromSeconds(1);
    private static readonly TimeSpan MaxReopenDelay = TimeSpan.FromSeconds(30);
    private const int FirstOpenAttempts = 5;
    private static readonly TimeSpan FirstOpenDelay = TimeSpan.FromMilliseconds(500);
    private static readonly TimeSpan MaxOpenDelay = TimeSpan.FromSeconds(5);

    private readonly HttpClient _http;
    private readonly string _clientUrl;
    private readonly Uri _cookieScope;
    private readonly ClientOptions _options;
    private readonly ILogger _logger;
    private readonly Func<CancellationToken, Task<string>>? _tokenProvider;
    private readonly Action<string>? _forgetToken;
    private readonly TimeProvider _time;
    private readonly CookieContainer _cookies = new();

    private volatile HeldToken? _token;

    // One replacement of a refused token at a time: requests refused together take the one the first obtained.
    private readonly SemaphoreSlim _refusedTurn = new(1, 1);

    private readonly CancellationTokenSource _lifetime = new();
    private readonly object _lock = new();

    // One attempt at a time to open a stream in place of the client's, a reopening, a refresh or a
    // replacement: a second stream would register the client over the first, and closing it would then
    // mark the client disconnected. Never disposed, like the client's own turn.
    private readonly SemaphoreSlim _reopenTurn = new(1, 1);
    private EventStream? _current;
    private Task? _reopening;
    private IReadOnlyList<string>? _groups;
    private bool _disposed;

    /// <param name="forgetToken">
    /// Tells a <paramref name="tokenProvider"/> that caches not to hand out again a token the hub refused.
    /// </param>
    public ControlChannel(
        string hubUrl,
        Guid clientId,
        HttpClient http,
        ClientOptions options,
        ILogger logger,
        string? initialAccessToken = null,
        Func<CancellationToken, Task<string>>? tokenProvider = null,
        Action<string>? forgetToken = null)
    {
        var root = hubUrl.TrimEnd('/');
        ClientId = clientId;
        _clientUrl = $"{root}{WireRoutes.ClientBase}/{clientId}";
        _cookieScope = new Uri(root + "/");
        _http = http;
        _options = options;
        _logger = logger;
        _time = options.TimeProvider;
        _tokenProvider = tokenProvider;
        _forgetToken = forgetToken;
        if (initialAccessToken != null) _token = new HeldToken(initialAccessToken, options.TokenRefreshThreshold, _time);
    }

    public Guid ClientId { get; }

    /// <summary>
    /// Called with each event the hub sends but the keepalives, in the order they came, on the loop that
    /// reads the stream: nothing more is read until it returns its task, and a stream held up for
    /// <see cref="StreamSilenceLimit"/> is taken as cut. A handler of the host's is not to run in it.
    /// </summary>
    public Func<string, string, Task>? EventReceived { get; set; }

    /// <summary>
    /// Run once a stream that was lost is open again, the client registered on it, with the
    /// <c>Cookie</c> header the lost stream was opened with: what reached the instance that held it.
    /// </summary>
    public Func<string?, Task>? Reopened { get; set; }

    /// <summary>
    /// Run with the id of each stream the client is registered on once it is the client's: the first, a
    /// reopening's and a replacement's. It runs on the registering call and must return at once.
    /// </summary>
    public Action<string>? Registered { get; set; }

    /// <summary>True while the client holds a stream the hub registered it on.</summary>
    public bool IsOpen => _current is { Ended: false };

    public bool HasTokenProvider => _tokenProvider != null;

    public Func<CancellationToken, Task<string>>? TokenProvider => _tokenProvider;

    /// <summary>The token held now, whatever it is worth.</summary>
    public string? HeldTokenValue => _token?.Value;

    /// <summary>The expiry the current token declares, when this client can read it.</summary>
    public DateTime? TokenExpiry => _token?.Expiry;

    /// <summary>
    /// The client's own cookies as a <c>Cookie</c> header, or null when it has none: what reaches the
    /// instance holding its stream.
    /// </summary>
    public string? CookieHeader()
    {
        var header = _cookies.GetCookieHeader(_cookieScope);
        return header.Length == 0 ? null : header;
    }

    /// <summary><paramref name="header"/> with <paramref name="name"/> set to <paramref name="value"/>, and its other cookies kept.</summary>
    public static string WithCookie(string? header, string name, string value)
    {
        var others = (header ?? string.Empty)
            .Split(';', StringSplitOptions.RemoveEmptyEntries | StringSplitOptions.TrimEntries)
            .Where(cookie => !cookie.StartsWith(name + "=", StringComparison.Ordinal));
        return string.Join("; ", others.Append($"{name}={value}"));
    }

    /// <summary>
    /// Opens the stream and returns once the hub has registered the client on it. A hub out of reach
    /// is tried a few times; a refusal is raised at once, and leaves the channel as it was, for the
    /// caller to try again.
    /// </summary>
    public async Task OpenAsync(IReadOnlyList<string>? groups, CancellationToken cancellationToken)
    {
        if (_current != null) throw new InvalidOperationException("The client is already connected.");

        _groups = groups;
        var delay = FirstOpenDelay;
        for (var attempt = 1; ; attempt++)
        {
            string? token = null;
            try
            {
                token = await GetAccessTokenAsync(cancellationToken: cancellationToken);
                var stream = await OpenStreamAsync(token, cancellationToken);
                if (!Install(stream, expected: null))
                {
                    await stream.DisposeAsync();
                    throw new ObjectDisposedException(nameof(ControlChannel));
                }

                return;
            }
            catch (Exception ex) when (attempt < FirstOpenAttempts && IsTransient(ex) && !IsRefusal(ex, token) && !cancellationToken.IsCancellationRequested)
            {
                _logger.LogWarning("Connection attempt {Attempt}/{MaxRetries} failed, retrying in {Delay}ms: {Message}",
                    attempt, FirstOpenAttempts, delay.TotalMilliseconds, ex.Message);
                await Task.Delay(delay, _time, cancellationToken);
                delay = TimeSpan.FromTicks(Math.Min(delay.Ticks * 2, MaxOpenDelay.Ticks));
            }
        }
    }

    /// <summary>
    /// Registers the client again on a new stream, with <paramref name="token"/> or the one held now,
    /// and closes the old one once the new one is registered: the client stays reachable throughout.
    /// A refusal leaves the old stream, and the registration it holds, as they were. When the old stream
    /// was lost meanwhile, and the loss logged, this is its return: it is said, and <see cref="Reopened"/> run.
    /// </summary>
    public async Task ReplaceAsync(string? token, CancellationToken cancellationToken)
    {
        // Judged before the wait: a reopening runs only while the client holds no stream, so what is waited
        // for here is one that has just installed its own, never one still trying.
        if (!IsOpen) throw new InvalidOperationException("The client holds no stream to replace.");

        // Before the turn: a provider slow to answer must not hold back a reopening.
        token ??= await GetAccessTokenAsync(cancellationToken: cancellationToken);

        EventStream old;
        await _reopenTurn.WaitAsync(cancellationToken);
        try
        {
            // Read once the turn is ours: the attempt before it may have installed another.
            old = _current!;
            var stream = await OpenStreamAsync(token, cancellationToken);
            if (!Install(stream, old))
            {
                await stream.DisposeAsync();
                throw new InvalidOperationException("The stream was lost while it was being replaced.");
            }
        }
        finally
        {
            _reopenTurn.Release();
        }

        // Settled by the installation: a stream that is no longer the client's announces nothing.
        if (old.LossAnnounced) await AnnounceReturnAsync(old);
    }

    /// <summary>
    /// Registers the client now on a new stream in place of the one it lost, with <paramref name="token"/>,
    /// rather than at the next attempt of the reopening. A refusal is raised as the hub gives it, and the
    /// reopening goes on either way. Returns at once when the stream is already back.
    /// </summary>
    public async Task ReopenNowAsync(string? token, CancellationToken cancellationToken)
    {
        EventStream lost;
        lock (_lock)
        {
            if (_disposed || _current == null) throw new InvalidOperationException("The client holds no stream.");
            if (!_current.Ended) return;
            lost = _current;
        }

        await ReopenOnceAsync(lost, token, cancellationToken);
    }

    /// <summary>
    /// Asks the hub whether it still holds a registration for the stream the client holds: false when
    /// it has forgotten it, and the client must register again. A 404 the hub did not mark raises.
    /// </summary>
    public async Task<bool> IsKnownAsync(CancellationToken cancellationToken)
    {
        var connectionId = _current is { Ended: false } open
            ? open.ConnectionId
            : throw new InvalidOperationException("The client holds no stream.");

        using var response = await SendAsync(HttpMethod.Post, $"{WireRoutes.PresenceSegment}/{connectionId}", body: null, affinity: null, cancellationToken);
        EnsureFromHub(response);
        if (response.StatusCode == HttpStatusCode.NotFound) return false;

        response.EnsureSuccessStatusCode();
        return true;
    }

    /// <summary>
    /// Sends a request under the client's path, <c>{ClientBase}/{clientId}/{path}</c>, with
    /// <paramref name="body"/> as JSON. Refused with a 401, it is sent again with another token, once,
    /// when one can be had: the host's authentication answers that 401 before the hub's route runs, so
    /// a <c>POST</c> is not carried out twice.
    /// </summary>
    /// <param name="affinity">
    /// The cookies of the transfer it is about; null for the client's own, which a response may update.
    /// </param>
    public async Task<HttpResponseMessage> SendAsync(HttpMethod method, string path, object? body, string? affinity, CancellationToken cancellationToken)
    {
        var token = await GetAccessTokenAsync(cancellationToken: cancellationToken);
        var response = await SendAsync(NewRequest(method, path, body, token), affinity, cancellationToken);
        if (response.StatusCode != HttpStatusCode.Unauthorized) return response;

        string? another;
        try
        {
            another = await ReplaceRefusedTokenAsync(token, cancellationToken);
        }
        catch
        {
            response.Dispose();
            throw;
        }

        if (another == null) return response;

        response.Dispose();
        return await SendAsync(NewRequest(method, path, body, another), affinity, cancellationToken);
    }

    /// <summary>
    /// Sends <paramref name="request"/> once over HTTP/1.1, with the token it carries and with
    /// <paramref name="affinity"/> or the client's own cookies. The request is disposed.
    /// </summary>
    public async Task<HttpResponseMessage> SendAsync(HttpRequestMessage request, string? affinity, CancellationToken cancellationToken)
    {
        using (request)
        {
            Prepare(request, affinity ?? CookieHeader());

            var response = await _http.SendAsync(request, cancellationToken);
            if (affinity == null) Absorb(response);
            return response;
        }
    }

    private HttpRequestMessage NewRequest(HttpMethod method, string path, object? body, string? token)
    {
        var request = new HttpRequestMessage(method, UrlOf(path));
        if (!string.IsNullOrEmpty(token)) request.Headers.Authorization = new AuthenticationHeaderValue("Bearer", token);
        if (body != null)
        {
            request.Content = JsonContent.Create(body, body.GetType(), options: ControlPlane.Json);
        }

        return request;
    }

    /// <summary>The path of a request under the client's own, for a caller that builds the request itself.</summary>
    public string UrlOf(string path) => $"{_clientUrl}/{path}";

    /// <summary>
    /// Fails with a <see cref="HubRequestFailedException"/> when the hub refused the request or could
    /// not carry it out, and with an <see cref="HttpRequestException"/> on any other failure: a 409
    /// whose category is absent, unknown to this version or in a body that is no JSON of the hub's is one,
    /// an answer this client cannot read (<see cref="HttpRequestError.InvalidResponse"/>).
    /// </summary>
    public static async Task EnsureAcceptedAsync(HttpResponseMessage response, CancellationToken cancellationToken = default)
    {
        if (response.IsSuccessStatusCode) return;

        EnsureFromHub(response);
        if (response.StatusCode == HttpStatusCode.NotFound)
        {
            throw new HubRequestFailedException(HubRequestFailureCategory.Refused, RefusedMessage);
        }

        if (response.StatusCode == HttpStatusCode.Conflict)
        {
            if (await ReadErrorAsync(response, cancellationToken) is { } error && HubErrorCodes.CategoryOf(error.Code) is { } refusal)
            {
                throw new HubRequestFailedException(refusal, error.Message);
            }

            throw new HttpRequestException(HttpRequestError.InvalidResponse, UnreadableRefusalMessage, inner: null, HttpStatusCode.Conflict);
        }

        // A proxy in front of the hub that limits the rate or answers 503 answers without the hub's refusal header.
        if ((response.StatusCode == HttpStatusCode.TooManyRequests
                || (response.StatusCode == HttpStatusCode.ServiceUnavailable && response.Headers.Contains(WireRoutes.RefusedHeader)))
            && response.Content.Headers.ContentType?.MediaType == MediaTypeNames.Application.Json
            && await ReadErrorAsync(response, cancellationToken) is { Message: { } message })
        {
            var category = response.StatusCode == HttpStatusCode.TooManyRequests
                ? HubRequestFailureCategory.RateLimited
                : HubRequestFailureCategory.Refused;
            throw new HubRequestFailedException(category, message);
        }

        response.EnsureSuccessStatusCode();
    }

    /// <summary>
    /// The body of an answer the hub accepted the request with, null when it is a JSON <c>null</c>. A body
    /// that cannot be read fails with an <see cref="HttpRequestException"/>
    /// (<see cref="HttpRequestError.InvalidResponse"/>) that carries the status of the answer.
    /// </summary>
    public static async Task<T?> ReadAnswerAsync<T>(HttpResponseMessage response, CancellationToken cancellationToken) where T : class
    {
        try
        {
            return await response.Content.ReadFromJsonAsync<T>(ControlPlane.Json, cancellationToken);
        }
        catch (Exception ex) when (IsUnreadable(ex))
        {
            throw new HttpRequestException(HttpRequestError.InvalidResponse, UnreadableAnswerMessage, ex, response.StatusCode);
        }
    }

    private static async Task<HubError?> ReadErrorAsync(HttpResponseMessage response, CancellationToken cancellationToken)
    {
        try
        {
            return await response.Content.ReadFromJsonAsync<HubError>(ControlPlane.Json, cancellationToken);
        }
        catch (Exception ex) when (IsUnreadable(ex))
        {
            return null;
        }
    }

    // An InvalidOperationException is how a charset .NET does not know is reported, and a caller of the
    // client reads that type as "not connected".
    private static bool IsUnreadable(Exception ex) => ex is JsonException or InvalidOperationException;

    /// <summary>
    /// Fails with an <see cref="HttpRequestException"/> on a 404 without <see cref="WireRoutes.RefusedHeader"/>:
    /// no TransportR route answered it, so it is no refusal, and whatever stands in front of the hub,
    /// or the hub's address, is to blame.
    /// </summary>
    public static void EnsureFromHub(HttpResponseMessage response)
    {
        if (response.StatusCode == HttpStatusCode.NotFound && !response.Headers.Contains(WireRoutes.RefusedHeader))
        {
            throw new HttpRequestException(NoHubRouteMessage, inner: null, HttpStatusCode.NotFound);
        }
    }

    /// <param name="forceRefresh">
    /// Asks for another token than the one held, which the hub refused. The one held is still returned when
    /// no other can be had.
    /// </param>
    public async Task<string?> GetAccessTokenAsync(bool forceRefresh = false, CancellationToken cancellationToken = default)
    {
        var held = _token;
        if (_tokenProvider == null) return held?.Value;

        if (forceRefresh || held?.Value == null || _time.GetUtcNow().UtcDateTime > held.RenewalDue)
        {
            try
            {
                _logger.LogDebug("Acquiring token (Force={Force})...", forceRefresh);
                if (forceRefresh && held != null) _forgetToken?.Invoke(held.Value);
                await AcquireTokenAsync(cancellationToken);
            }
            catch (Exception ex) when (ex is not OperationCanceledException || !cancellationToken.IsCancellationRequested)
            {
                _logger.LogWarning(ex, "Failed to acquire token, using existing token");
            }
        }
        return _token?.Value;
    }

    /// <summary>
    /// Asks the provider for a token now, whatever the one held is worth, and says so when it
    /// cannot. A request that needs a token takes the old one on failure
    /// (<see cref="GetAccessTokenAsync"/>); renewal must know that it did not get a new one.
    /// </summary>
    public async Task<string> AcquireTokenAsync(CancellationToken cancellationToken = default)
    {
        if (_tokenProvider == null) throw new InvalidOperationException("No token provider is configured.");

        var token = await _tokenProvider(cancellationToken);

        // Handed back by a provider that caches longer, the same token stays due: the next request asks again.
        if (_token?.Value != token) _token = new HeldToken(token, _options.TokenRefreshThreshold, _time);

        _logger.LogDebug("Token acquired, new expiry: {Expiry}", TokenExpiry?.ToString("u") ?? "unknown");
        return token;
    }

    /// <summary>
    /// Another token than <paramref name="refused"/>, which the hub answered with a 401: the one held when it
    /// has been replaced since, or else one asked of the provider. Null when no other can be had.
    /// </summary>
    public async Task<string?> ReplaceRefusedTokenAsync(string? refused, CancellationToken cancellationToken)
    {
        if (_tokenProvider == null || string.IsNullOrEmpty(refused)) return null;

        await _refusedTurn.WaitAsync(cancellationToken);
        try
        {
            if (_token?.Value is { Length: > 0 } held && held != refused) return held;

            _logger.LogWarning("The hub refused the token (401). Asking the token provider for another...");
            _forgetToken?.Invoke(refused);
            var token = await AcquireTokenAsync(cancellationToken);
            return string.IsNullOrEmpty(token) || token == refused ? null : token;
        }
        catch (Exception ex) when (ex is not OperationCanceledException || !cancellationToken.IsCancellationRequested)
        {
            _logger.LogWarning(ex, "Failed to acquire another token than the one the hub refused");
            return null;
        }
        finally
        {
            _refusedTurn.Release();
        }
    }

    public async ValueTask DisposeAsync()
    {
        // A host that disconnects its client and then disposes it reaches this twice. The flag is up
        // before the stream goes: its end must not read as a loss to recover from.
        EventStream? current;
        Task? reopening;
        lock (_lock)
        {
            if (_disposed) return;
            _disposed = true;
            current = _current;
            reopening = _reopening;
        }

        _lifetime.Cancel();

        if (reopening != null)
        {
            try { await reopening; } catch (Exception) { /* a reopening that failed has said so already */ }
        }

        if (current != null) await current.DisposeAsync();

        _lifetime.Dispose();
    }

    /// <summary>
    /// Makes <paramref name="stream"/> the client's, in place of <paramref name="expected"/>, and starts
    /// reading it. False, and nothing changed, when the channel was disposed or another stream took the
    /// place meanwhile.
    /// </summary>
    private bool Install(EventStream stream, EventStream? expected)
    {
        EventStream? old;
        lock (_lock)
        {
            if (_disposed || !ReferenceEquals(_current, expected)) return false;

            old = _current;
            _current = stream;
            stream.Reading = Task.Run(() => ReadAsync(stream));
        }

        if (old != null)
        {
            old.Replaced = true;
            _ = old.DisposeAsync().AsTask();
        }

        Registered?.Invoke(stream.ConnectionId);
        return true;
    }

    private async Task ReadAsync(EventStream stream)
    {
        string why;
        try
        {
            while (true)
            {
                stream.Cancel.CancelAfter(StreamSilenceLimit);
                if (!await stream.Events.MoveNextAsync())
                {
                    why = "the hub ended it";
                    break;
                }

                var item = stream.Events.Current;
                if (item.EventType != ControlPlane.KeepAlive)
                {
                    _ = DispatchAsync(item);
                }
            }
        }
        catch (Exception) when (stream.Replaced || _lifetime.IsCancellationRequested)
        {
            stream.Ended = true;
            return;
        }
        catch (OperationCanceledException)
        {
            why = $"nothing received for {StreamSilenceLimit.TotalSeconds:0}s";
        }
        catch (Exception ex)
        {
            why = ex.Message;
        }

        stream.Ended = true;
        if (stream.Replaced) return;

        lock (_lock)
        {
            if (_disposed || !ReferenceEquals(stream, _current)) return;

            // A hub that ends the stream on purpose (a token that ran out) is no exception: nothing else
            // would bring the client back.
            _logger.LogWarning("The stream of events from the hub ended ({Why}). Opening it again.", why);
            stream.LossAnnounced = true;
            _reopening = ReopenAsync(stream, _lifetime.Token);
        }
    }

    private async Task ReopenAsync(EventStream lost, CancellationToken cancellationToken)
    {
        var failures = 0;
        while (!cancellationToken.IsCancellationRequested)
        {
            var ceiling = Backoff.Ceiling(FirstReopenDelay, MaxReopenDelay, failures + 1);
            try
            {
                await Task.Delay(Backoff.Jittered(ceiling), _time, cancellationToken);

                await ReopenOnceAsync(lost, token: null, cancellationToken);
                return;
            }
            catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
            {
                return;
            }
            catch (Exception ex)
            {
                lock (_lock)
                {
                    // Under the lock, so that no failure is logged after the return another attempt announced.
                    if (!ReferenceEquals(_current, lost)) return;

                    _logger.LogWarning("Could not open the stream of events again, next attempt in at most {Delay}s: {Message}",
                        ceiling.TotalSeconds, ex.Message);
                }

                failures++;
            }
        }
    }

    /// <summary>
    /// Opens a stream in place of <paramref name="lost"/> and runs <see cref="Reopened"/> once the client
    /// is registered on it. Nothing is opened when another attempt has replaced <paramref name="lost"/>
    /// already, or the channel was disposed.
    /// </summary>
    private async Task ReopenOnceAsync(EventStream lost, string? token, CancellationToken cancellationToken)
    {
        await _reopenTurn.WaitAsync(cancellationToken);
        try
        {
            lock (_lock)
            {
                if (_disposed || !ReferenceEquals(_current, lost)) return;
            }

            // Without a token of the caller's, one from the provider: the stream comes back with the
            // token the old stream lacked.
            var stream = await OpenStreamAsync(token ?? await GetAccessTokenAsync(cancellationToken: cancellationToken), cancellationToken);
            if (!Install(stream, lost))
            {
                await stream.DisposeAsync();
                return;
            }
        }
        finally
        {
            _reopenTurn.Release();
        }

        await AnnounceReturnAsync(lost);
    }

    private async Task AnnounceReturnAsync(EventStream lost)
    {
        _logger.LogInformation("The stream of events from the hub is back.");
        if (Reopened is { } reopened) await reopened(lost.Cookies);
    }

    private async Task DispatchAsync(SseItem<string> item)
    {
        try
        {
            if (EventReceived is { } handler) await handler(item.EventType, item.Data);
        }
        catch (Exception ex)
        {
            _logger.LogError(ex, "Handling the hub's {Event} event failed", item.EventType);
        }
    }

    /// <summary>
    /// Opens a stream and waits for the hub to register the client on it. Refused with a 401, it is tried
    /// with another token, once, when one can be had.
    /// </summary>
    private async Task<EventStream> OpenStreamAsync(string? token, CancellationToken cancellationToken)
    {
        try
        {
            return await OpenStreamWithAffinityAsync(token, cancellationToken);
        }
        catch (HttpRequestException ex) when (ex.StatusCode == HttpStatusCode.Unauthorized)
        {
            if (await ReplaceRefusedTokenAsync(token, cancellationToken) is not { } another) throw;

            return await OpenStreamWithAffinityAsync(another, cancellationToken);
        }
    }

    /// <summary>Opens a stream carrying the cookies a proxy with affinity gives the client.</summary>
    /// <remarks>
    /// A proxy with affinity gives a client its cookie on the response to a request that carried none,
    /// while the hub, which read the request, registered the client without it, and nobody could be
    /// sent to that client's instance. So a stream whose response changed the cookies is opened once
    /// more, carrying them. Once: a proxy that sets a new cookie on every response is not followed.
    /// </remarks>
    private async Task<EventStream> OpenStreamWithAffinityAsync(string? token, CancellationToken cancellationToken)
    {
        var sent = CookieHeader();
        var stream = await OpenStreamOnceAsync(token, sent, cancellationToken);

        if (CookieHeader() is not { } now || now == sent) return stream;

        try
        {
            var again = await OpenStreamOnceAsync(token, now, cancellationToken);
            await stream.DisposeAsync();
            return again;
        }
        catch (Exception ex) when (!cancellationToken.IsCancellationRequested)
        {
            _logger.LogWarning("Could not open the stream again with the cookies the hub's proxy set, keeping the first one: {Message}", ex.Message);
            return stream;
        }
        catch
        {
            await stream.DisposeAsync();
            throw;
        }
    }

    private async Task<EventStream> OpenStreamOnceAsync(string? token, string? cookies, CancellationToken cancellationToken)
    {
        var query = $"{ControlPlane.HeartbeatParameter}={(long)_options.PresenceHeartbeatInterval.TotalMilliseconds}"
            + string.Concat((_groups ?? []).Select(g => $"&{ControlPlane.GroupsParameter}={Uri.EscapeDataString(g)}"));
        var request = new HttpRequestMessage(HttpMethod.Get, $"{_clientUrl}/{WireRoutes.EventsSegment}?{query}");
        request.Headers.Accept.Add(new MediaTypeWithQualityHeaderValue("text/event-stream"));
        if (!string.IsNullOrEmpty(token)) request.Headers.Authorization = new AuthenticationHeaderValue("Bearer", token);

        // The stream's own source: the caller's token bounds the opening only.
        var cancel = new CancellationTokenSource(Timeout.InfiniteTimeSpan, _time);
        var lifetimeReg = _lifetime.Token.Register(static state => CancelQuietly((CancellationTokenSource)state!), cancel);
        var opening = cancellationToken.Register(static state => CancelQuietly((CancellationTokenSource)state!), cancel);
        HttpResponseMessage? response = null;
        try
        {
            Prepare(request, cookies);
            cancel.CancelAfter(StreamSilenceLimit);

            response = await _http.SendAsync(request, HttpCompletionOption.ResponseHeadersRead, cancel.Token);
            Absorb(response);
            EnsureFromHub(response);
            if (response.StatusCode == HttpStatusCode.NotFound)
            {
                throw new HubRequestFailedException(HubRequestFailureCategory.Refused, RefusedMessage);
            }

            response.EnsureSuccessStatusCode();

            var body = await response.Content.ReadAsStreamAsync(cancel.Token);
            var events = SseParser.Create(body).EnumerateAsync(cancel.Token).GetAsyncEnumerator(cancel.Token);
            if (!await events.MoveNextAsync() || events.Current.EventType != ControlPlane.Registered
                || JsonSerializer.Deserialize<RegisteredEvent>(events.Current.Data, ControlPlane.Json) is not { } registered)
            {
                throw new HttpRequestException("The hub's stream did not open with the registration.");
            }

            opening.Dispose();
            return new EventStream(response, events, cancel, lifetimeReg, registered.ConnectionId, cookies);
        }
        catch
        {
            opening.Dispose();
            lifetimeReg.Dispose();
            request.Dispose();
            response?.Dispose();
            cancel.Dispose();
            throw;
        }
    }

    private static void Prepare(HttpRequestMessage request, string? cookies)
    {
        // HTTP/1.1, as on the data plane: a proxy that buffers or multiplexes HTTP/2 has not been tried
        // with the stream.
        request.Version = HttpVersion.Version11;
        request.VersionPolicy = HttpVersionPolicy.RequestVersionExact;

        if (!string.IsNullOrEmpty(cookies))
        {
            request.Headers.TryAddWithoutValidation("Cookie", cookies);
        }
    }

    private void Absorb(HttpResponseMessage response)
    {
        if (!response.Headers.TryGetValues("Set-Cookie", out var values)) return;

        foreach (var value in values)
        {
            try
            {
                _cookies.SetCookies(_cookieScope, value);
            }
            catch (CookieException ex)
            {
                // Set by whatever stands in front of the hub, so not the client's to fail on.
                _logger.LogWarning("Ignoring a cookie the hub's response set and that cannot be read: {Message}", ex.Message);
            }
        }
    }

    private static bool IsTransient(Exception ex) => ex is HttpRequestException or IOException or OperationCanceledException;

    // A client error, which every attempt would get again, but for those another may get past: a timeout, a
    // rate limit, a 421, which only a front end answers here and may route elsewhere next, and a 404 without
    // the hub's mark, from a path that does not forward the control plane yet. One to a request that went
    // without a token, its provider having failed, refuses nothing: the provider may answer the next attempt.
    private bool IsRefusal(Exception ex, string? token) =>
        ex is HttpRequestException { StatusCode: { } status }
        && (int)status is >= 400 and < 500
        && status is not (HttpStatusCode.NotFound or HttpStatusCode.RequestTimeout
            or HttpStatusCode.MisdirectedRequest or HttpStatusCode.TooManyRequests)
        && (_tokenProvider == null || !string.IsNullOrEmpty(token));

    private static void CancelQuietly(CancellationTokenSource cts)
    {
        try { cts.Cancel(); } catch (ObjectDisposedException) { }
    }

    private sealed class EventStream : IAsyncDisposable
    {
        private readonly HttpResponseMessage _response;
        private readonly CancellationTokenRegistration _lifetimeRegistration;

        public EventStream(
            HttpResponseMessage response,
            IAsyncEnumerator<SseItem<string>> events,
            CancellationTokenSource cancel,
            CancellationTokenRegistration lifetimeRegistration,
            string connectionId,
            string? cookies)
        {
            _response = response;
            Events = events;
            Cancel = cancel;
            _lifetimeRegistration = lifetimeRegistration;
            ConnectionId = connectionId;
            Cookies = cookies;
        }

        public IAsyncEnumerator<SseItem<string>> Events { get; }

        /// <summary>Ends the stream: on its silence, on its replacement, or with the channel.</summary>
        public CancellationTokenSource Cancel { get; }

        public string ConnectionId { get; }

        /// <summary>The <c>Cookie</c> header the stream was opened with.</summary>
        public string? Cookies { get; }

        public Task? Reading { get; set; }

        public volatile bool Replaced;

        /// <summary>Set under the channel's lock, with the warning that says the stream was lost.</summary>
        public bool LossAnnounced { get; set; }

        public volatile bool Ended;

        public async ValueTask DisposeAsync()
        {
            _lifetimeRegistration.Dispose();
            try { Cancel.Cancel(); } catch (ObjectDisposedException) { }

            if (Reading != null)
            {
                try { await Reading; } catch (Exception) { /* the loop reports its own end */ }
            }

            try { await Events.DisposeAsync(); } catch (Exception) { /* the stream is gone either way */ }
            _response.Dispose();
            Cancel.Dispose();
        }
    }
}
