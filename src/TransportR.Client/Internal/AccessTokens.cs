using System.Net;
using Microsoft.Extensions.Logging;
using TransportR.Client.Configuration;

namespace TransportR.Client.Internal;

/// <summary>
/// The access token a client presents to the hub, on either plane: the one held, where another comes
/// from, and what becomes of one the hub refuses.
/// </summary>
/// <remarks>
/// One instance per client: whatever the hub refuses on the same token, a request or a stream, then
/// shares the one that replaces it. The token held is replaced ahead of its expiry by
/// <see cref="TokenRenewer"/>, not by the requests that carry it.
/// </remarks>
internal sealed class AccessTokens
{
    private readonly ILogger _logger;
    private readonly Func<CancellationToken, Task<string>>? _provider;
    private readonly Action<string>? _forget;
    private readonly TimeProvider _time;

    private volatile Held? _held;

    // One replacement of a refused token at a time: requests refused together take the one the first obtained.
    private readonly SemaphoreSlim _refusedTurn = new(1, 1);

    /// <param name="forget">
    /// Tells a <paramref name="provider"/> that caches not to hand out again a token the hub refused.
    /// </param>
    public AccessTokens(
        ClientOptions options,
        ILogger logger,
        string? initial = null,
        Func<CancellationToken, Task<string>>? provider = null,
        Action<string>? forget = null)
    {
        _logger = logger;
        _provider = provider;
        _forget = forget;
        _time = options.TimeProvider;
        if (initial != null) _held = Held.Of(initial);
    }

    public bool HasProvider => _provider != null;

    public Func<CancellationToken, Task<string>>? Provider => _provider;

    /// <summary>The token held now, whatever it is worth.</summary>
    public string? HeldValue => _held?.Value;

    /// <summary>The expiry the token held declares, when this client can read it.</summary>
    public DateTime? Expiry => _held?.Expiry;

    /// <summary>
    /// The token to present now: the one held until it expires, then another when one can be had.
    /// </summary>
    /// <remarks>
    /// Nothing is asked of the provider while the token held is good: a provider that does not answer would
    /// hold the heartbeats and the segments of every transfer, on a token the hub still accepts.
    /// </remarks>
    public async Task<string?> GetAsync(CancellationToken cancellationToken = default)
    {
        var held = _held;
        if (_provider == null) return held?.Value;

        if (held?.Value == null || _time.GetUtcNow().UtcDateTime >= held.Expiry)
        {
            try
            {
                await AcquireAsync(cancellationToken);
            }
            catch (Exception ex) when (ex is not OperationCanceledException || !cancellationToken.IsCancellationRequested)
            {
                _logger.LogWarning(ex, "Failed to acquire token, using existing token");
            }
        }

        return _held?.Value;
    }

    /// <summary>
    /// Asks the provider for a token now, whatever the one held is worth, and says so when it
    /// cannot. A request that needs a token takes the old one on failure (<see cref="GetAsync"/>);
    /// renewal must know that it did not get a new one.
    /// </summary>
    public async Task<string> AcquireAsync(CancellationToken cancellationToken = default)
    {
        if (_provider == null) throw new InvalidOperationException("No token provider is configured.");

        _logger.LogDebug("Acquiring token...");
        var token = await _provider(cancellationToken);

        _held = Held.Of(token);

        _logger.LogDebug("Token acquired, new expiry: {Expiry}", Expiry?.ToString("u") ?? "unknown");
        return token;
    }

    /// <summary>
    /// Another token than <paramref name="refused"/>, which the hub answered with a 401: the one held when it
    /// has been replaced since, or else one asked of the provider. Null when no other can be had.
    /// </summary>
    public async Task<string?> ReplaceRefusedAsync(string? refused, CancellationToken cancellationToken)
    {
        if (_provider == null || string.IsNullOrEmpty(refused)) return null;

        await _refusedTurn.WaitAsync(cancellationToken);
        try
        {
            if (_held?.Value is { Length: > 0 } held && held != refused) return held;

            _logger.LogWarning("The hub refused the token (401). Asking the token provider for another...");
            _forget?.Invoke(refused);
            var token = await AcquireAsync(cancellationToken);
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

    /// <summary>
    /// Runs <paramref name="send"/> with the token to present and, answered with a 401, once more with
    /// another when one can be had: the host's authentication answers that 401 before the hub's route
    /// runs, so a <c>POST</c> is not carried out twice.
    /// </summary>
    /// <returns>The last answer, which may be a 401 still. The caller's to dispose.</returns>
    public async Task<HttpResponseMessage> SendAsync(Func<string?, Task<HttpResponseMessage>> send, CancellationToken cancellationToken)
    {
        var token = await GetAsync(cancellationToken);
        var response = await send(token);
        if (response.StatusCode != HttpStatusCode.Unauthorized) return response;

        string? another;
        try
        {
            another = await ReplaceRefusedAsync(token, cancellationToken);
        }
        catch
        {
            response.Dispose();
            throw;
        }

        if (another == null) return response;

        response.Dispose();
        return await send(another);
    }

    private sealed record Held(string Value, DateTime? Expiry)
    {
        public static Held Of(string token) => new(token, JwtHelper.ExtractExpiry(token));
    }
}
