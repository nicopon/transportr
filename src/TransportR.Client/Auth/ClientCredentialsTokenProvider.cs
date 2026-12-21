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
    private readonly SemaphoreSlim _tokenLock = new(1, 1);

    private volatile HeldToken? _cached;
    private int _disposed;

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
    public async Task<string> GetTokenAsync(CancellationToken cancellationToken = default)
    {
        if (TryReuse() is { } cached) return cached;

        await _tokenLock.WaitAsync(cancellationToken);
        try
        {
            // Another caller may have refreshed it while this one waited.
            if (TryReuse() is { } refreshed) return refreshed;

            _logger?.LogInformation("Acquiring token from {TokenEndpoint}...", _options.TokenEndpoint);

            var token = new HeldToken(await AcquireTokenAsync(cancellationToken), _options.RefreshThreshold, _time);
            _cached = token;

            _logger?.LogInformation("Token acquired, expires at {Expiry}", token.Expiry?.ToString("u") ?? "unknown");

            return token.Value;
        }
        finally
        {
            _tokenLock.Release();
        }
    }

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

        return tokenElement.GetString()
            ?? throw new InvalidOperationException("access_token was null");
    }

    public void Dispose()
    {
        if (Interlocked.Exchange(ref _disposed, 1) != 0) return;
        _tokenLock.Dispose();
        if (_ownsHttpClient) _httpClient.Dispose();
    }
}
