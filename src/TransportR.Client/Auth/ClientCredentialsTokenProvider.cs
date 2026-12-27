using System.Text;
using System.Text.Json;
using Microsoft.Extensions.Logging;
using TransportR.Client.Internal;

namespace TransportR.Client.Auth;

/// <summary>
/// Token provider that acquires OAuth tokens using the client credentials flow.
/// Automatically caches tokens and refreshes them before expiry.
/// </summary>
internal class ClientCredentialsTokenProvider : IDisposable
{
    private readonly ClientCredentialsOptions _options;
    private readonly HttpClient _httpClient;
    private readonly bool _ownsHttpClient;
    private readonly ILogger<ClientCredentialsTokenProvider>? _logger;
    private readonly TimeProvider _time;
    private readonly Lock _lock = new();

    // Written under _lock, except by Forget.
    private volatile HeldToken? _cached;

    // What waits for the next token, until one is obtained.
    private Round? _round;
    private bool _disposed;

    /// <summary>
    /// Creates a new token provider with the specified options.
    /// </summary>
    /// <param name="options">Client credentials configuration.</param>
    /// <param name="logger">Optional logger.</param>
    /// <param name="httpClient">What the token requests go through; a client of its own when null.</param>
    /// <param name="timeProvider">Clock used for cache expiry checks.</param>
    /// <param name="ownsHttpClient">True when this provider owns <paramref name="httpClient"/> and should dispose it.</param>
    public ClientCredentialsTokenProvider(
        ClientCredentialsOptions options,
        ILogger<ClientCredentialsTokenProvider>? logger = null,
        HttpClient? httpClient = null,
        TimeProvider? timeProvider = null,
        bool ownsHttpClient = false)
    {
        _options = options ?? throw new ArgumentNullException(nameof(options));
        EnsureConfigured(options);

        _logger = logger;
        _ownsHttpClient = httpClient is null || ownsHttpClient;
        _httpClient = httpClient ?? new HttpClient();
        _time = timeProvider ?? TimeProvider.System;
    }

    public HttpClient HttpClient => _httpClient;

    public static void EnsureConfigured(ClientCredentialsOptions options)
    {
        if (!options.IsConfigured)
            throw new ArgumentException("ClientCredentialsOptions is not fully configured", nameof(options));
    }

    /// <summary>
    /// Gets a valid access token, acquiring or refreshing as needed.
    /// This method is thread-safe.
    /// </summary>
    /// <remarks>
    /// Callers share the request in progress, for <see cref="AccessTokens.SharedAnswerLimit"/> from its start:
    /// one of them then asks too, and the first token obtained serves them all. A failure is its caller's only.
    /// </remarks>
    /// <exception cref="ObjectDisposedException">
    /// The provider is disposed and holds no token still good, or was disposed while the caller waited.
    /// </exception>
    public async Task<string> GetTokenAsync(CancellationToken cancellationToken = default)
    {
        while (true)
        {
            Round round;
            Asking asking;
            TimeSpan wait;
            lock (_lock)
            {
                if (TryReuse() is { } cached) return cached;
                ObjectDisposedException.ThrowIf(_disposed, this);

                round = _round ??= new Round();
                wait = round.Asking is { } current ? AccessTokens.SharedAnswerLimit - _time.GetElapsedTime(current.Since) : TimeSpan.Zero;
                if (wait <= TimeSpan.Zero) round.Asking = new Asking(_time.GetTimestamp());
                asking = round.Asking!;
            }

            if (wait <= TimeSpan.Zero) return await AskAsync(round, asking, cancellationToken);

            try
            {
                await Task.WhenAny(asking.Over.Task, round.Answer.Task).WaitAsync(wait, _time, cancellationToken);
            }
            catch (TimeoutException)
            {
            }

            // From the round, not the cache: a token whose expiry cannot be read is never reused.
            if (round.Answer.Task.IsCompleted) return await AnswerOfAsync(round);
        }
    }

    private async Task<string> AskAsync(Round round, Asking asking, CancellationToken cancellationToken)
    {
        try
        {
            using var request = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken, round.Ended.Token);
            _logger?.LogInformation("Acquiring token from {TokenEndpoint}...", _options.TokenEndpoint);

            var token = new HeldToken(await AcquireTokenAsync(request.Token), _options.RefreshThreshold, _time);
            if (End(round, token)) _logger?.LogInformation("Token acquired, expires at {Expiry}", token.Expiry?.ToString("u") ?? "unknown");
        }
        catch (Exception) when (round.Answer.Task.IsCompleted)
        {
            // Overtaken: what became of this request no longer matters.
        }
        catch (OperationCanceledException ex) when (cancellationToken.IsCancellationRequested)
        {
            // The request ran on a token of its own, by which a caller cannot tell its own cancellation.
            throw new TaskCanceledException(ex.Message, ex, cancellationToken);
        }
        finally
        {
            lock (_lock)
            {
                if (round.Asking == asking) round.Asking = null;
            }

            asking.Over.TrySetResult();
        }

        return await AnswerOfAsync(round);
    }

    /// <summary>
    /// Serves <paramref name="token"/>, null when the provider is disposed, to all that waits in
    /// <paramref name="round"/>, and cancels the requests left. False when the round has ended already.
    /// </summary>
    private bool End(Round round, HeldToken? token)
    {
        lock (_lock)
        {
            if (!round.Answer.TrySetResult(token?.Value)) return false;

            if (token != null) _cached = token;
            _round = null;
        }

        round.Ended.Cancel();
        return true;
    }

    private async Task<string> AnswerOfAsync(Round round) =>
        await round.Answer.Task ?? throw new ObjectDisposedException(GetType().FullName);

    /// <summary>The cached token, unless it is due or tells nothing of its expiry.</summary>
    private string? TryReuse() =>
        _cached is { } held && _time.GetUtcNow().UtcDateTime < held.RenewalDue ? held.Value : null;

    /// <summary>
    /// Stops handing out <paramref name="token"/>, which the hub refused: the next request asks the identity
    /// provider, however long the token still had. One obtained since is kept.
    /// </summary>
    public void Forget(string token)
    {
        if (_cached is { } held && held.Value == token) Interlocked.CompareExchange(ref _cached, null, held);
    }

    /// <summary>
    /// Gets the token provider delegate for use with TransportRClient.
    /// </summary>
    public Func<CancellationToken, Task<string>> AsTokenProvider() => GetTokenAsync;

    private async Task<string> AcquireTokenAsync(CancellationToken cancellationToken)
    {
        using var content = new FormUrlEncodedContent(new Dictionary<string, string>
        {
            ["grant_type"] = "client_credentials",
            ["client_id"] = _options.ClientId,
            ["client_secret"] = _options.ClientSecret,
            ["scope"] = _options.Scope ?? string.Empty
        });

        using var response = await _httpClient.PostAsync(_options.TokenEndpoint, content, cancellationToken);

        if (!response.IsSuccessStatusCode)
        {
            var error = await response.Content.ReadAsStringAsync(cancellationToken);
            throw new InvalidOperationException(
                $"Token acquisition failed: {response.StatusCode} - {error}");
        }

        var json = await response.Content.ReadAsStringAsync(cancellationToken);
        using var doc = JsonDocument.Parse(json);

        if (!doc.RootElement.TryGetProperty("access_token", out var tokenElement))
        {
            throw new InvalidOperationException("Token response did not contain access_token");
        }

        // It would be served to every caller, and end the requests that may still bring one.
        return tokenElement.GetString() is { Length: > 0 } token
            ? token
            : throw new InvalidOperationException("access_token was null or empty");
    }

    public void Dispose()
    {
        Round? waiting;
        lock (_lock)
        {
            if (_disposed) return;
            _disposed = true;
            waiting = _round;
        }

        if (waiting != null) End(waiting, token: null);
        if (_ownsHttpClient) _httpClient.Dispose();
    }

    /// <summary>All that waits for the same token, whichever request obtains it.</summary>
    private sealed class Round
    {
        /// <summary>The last request made, while it waits for its answer.</summary>
        public Asking? Asking { get; set; }

        /// <summary>Ends with the first token obtained, or with null when the provider is disposed.</summary>
        public TaskCompletionSource<string?> Answer { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);

        /// <summary>Cancels the requests still without an answer, once <see cref="Answer"/> has ended.</summary>
        public CancellationTokenSource Ended { get; } = new();
    }

    /// <summary>A request to the identity provider, and since when.</summary>
    private sealed class Asking(long since)
    {
        public long Since { get; } = since;

        /// <summary>Ends with the request, whatever became of it.</summary>
        public TaskCompletionSource Over { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);
    }
}
