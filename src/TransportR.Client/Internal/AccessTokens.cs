using System.Diagnostics.CodeAnalysis;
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
    // How long what waits for a token, here and in ClientCredentialsTokenProvider, shares the one request that asks
    // for it, before it asks too. That request is not cut: its provider may be slow, not silent.
    internal static readonly TimeSpan SharedAnswerLimit = TimeSpan.FromSeconds(10);

    private readonly ILogger _logger;
    private readonly Func<CancellationToken, Task<string>>? _provider;
    private readonly Action<string>? _forget;
    private readonly TimeProvider _time;

    private readonly Lock _lock = new();

    // Written under _lock, with the end of _replaced.
    private volatile Held? _held;

    // Ends when another token takes the place of the one held.
    private TaskCompletionSource _replaced = NewSignal();

    // The last request to have asked for another token than a refused one, while it waits for its answer.
    private Asking? _asking;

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
        Hold(token);
        return token;
    }

    /// <summary>
    /// Another token than <paramref name="refused"/>, which the hub answered with a 401: the one held when it
    /// has been replaced since, or else one asked of the provider. Null when no other can be had.
    /// </summary>
    public async Task<string?> ReplaceRefusedAsync(string? refused, CancellationToken cancellationToken)
    {
        if (_provider == null || string.IsNullOrEmpty(refused)) return null;

        while (true)
        {
            Asking asking;
            Task replaced;
            TimeSpan wait;
            lock (_lock)
            {
                if (IsReplaced(refused, out var held)) return held;

                replaced = _replaced.Task;
                wait = _asking is { } current ? SharedAnswerLimit - _time.GetElapsedTime(current.Since) : TimeSpan.Zero;
                if (wait <= TimeSpan.Zero)
                {
                    asking = _asking = new Asking(_time.GetTimestamp());
                }
                else
                {
                    asking = _asking!;
                }
            }

            if (wait <= TimeSpan.Zero)
            {
                var answer = AskForAnotherAsync(refused, asking, cancellationToken);
                if (await Task.WhenAny(answer, replaced).WaitAsync(cancellationToken) == answer) return await answer;
            }
            else
            {
                try
                {
                    await Task.WhenAny(asking.Over.Task, replaced).WaitAsync(wait, _time, cancellationToken);
                }
                catch (TimeoutException)
                {
                }
            }
        }
    }

    private async Task<string?> AskForAnotherAsync(string refused, Asking asking, CancellationToken cancellationToken)
    {
        try
        {
            _logger.LogWarning("The hub refused the token (401). Asking the token provider for another...");
            _forget?.Invoke(refused);
            Hold(await _provider!(cancellationToken), inPlaceOf: refused);
            return IsReplaced(refused, out var held) ? held : null;
        }
        catch (Exception ex) when (ex is not OperationCanceledException || !cancellationToken.IsCancellationRequested)
        {
            // Nobody waits any more for an answer another request's has overtaken.
            if (!IsReplaced(refused, out _)) _logger.LogWarning(ex, "Failed to acquire another token than the one the hub refused");
            return null;
        }
        finally
        {
            lock (_lock)
            {
                if (_asking == asking) _asking = null;
            }

            asking.Over.TrySetResult();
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

    /// <summary>
    /// Holds <paramref name="token"/>, unless <paramref name="inPlaceOf"/>, when given, has been replaced already:
    /// an answer that comes late must not undo that.
    /// </summary>
    /// <exception cref="InvalidOperationException">
    /// The provider answered without a token, while one is held: that one may still be good.
    /// </exception>
    private void Hold(string token, string? inPlaceOf = null)
    {
        TaskCompletionSource replaced;
        lock (_lock)
        {
            if (inPlaceOf != null && IsReplaced(inPlaceOf, out _)) return;

            var held = _held?.Value;
            if (string.IsNullOrEmpty(token) && !string.IsNullOrEmpty(held))
            {
                throw new InvalidOperationException("The token provider returned no token.");
            }

            _held = Held.Of(token);
            if (token == held) return;

            replaced = _replaced;
            _replaced = NewSignal();
            // It asked in place of a token no longer held: what is refused next has nothing to expect of it.
            _asking = null;
        }

        _logger.LogDebug("Token acquired, new expiry: {Expiry}", Expiry?.ToString("u") ?? "unknown");
        replaced.SetResult();
    }

    private bool IsReplaced(string refused, [NotNullWhen(true)] out string? held)
    {
        held = _held?.Value;
        return !string.IsNullOrEmpty(held) && held != refused;
    }

    private static TaskCompletionSource NewSignal() => new(TaskCreationOptions.RunContinuationsAsynchronously);

    /// <summary>A request that asks the provider for another token than a refused one, and since when.</summary>
    private sealed class Asking(long since)
    {
        public long Since { get; } = since;

        /// <summary>Ends with the answer, whatever it is.</summary>
        public TaskCompletionSource Over { get; } = NewSignal();
    }

    private sealed record Held(string Value, DateTime? Expiry)
    {
        public static Held Of(string token) => new(token, JwtHelper.ExtractExpiry(token));
    }
}
