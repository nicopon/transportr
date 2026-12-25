using System.Net;
using Microsoft.Extensions.Logging;

namespace TransportR.Client.Internal;

/// <summary>The client's own cookies, which a proxy with affinity sets: what reaches the instance holding its stream.</summary>
/// <remarks>
/// Kept here and not by the handler. The stream, discovery, the presence heartbeat and the renewal carry
/// them; a transfer carries the affinity of the instance holding its bridge, set on each of its requests.
/// A cookie container on the handler would override that one, since it wins over a header set by hand.
/// </remarks>
internal sealed class ClientCookies
{
    private readonly CookieContainer _cookies = new();
    private readonly Uri _scope;
    private readonly ILogger _logger;

    /// <param name="scope">The hub's address, ending with a slash: a cookie set for that path is lost without it.</param>
    public ClientCookies(Uri scope, ILogger logger)
    {
        _scope = scope;
        _logger = logger;
    }

    /// <summary>The cookies as a <c>Cookie</c> header, or null when there are none.</summary>
    public string? Header()
    {
        var header = _cookies.GetCookieHeader(_scope);
        return header.Length == 0 ? null : header;
    }

    /// <summary>Takes the cookies <paramref name="response"/> sets. One that cannot be read is logged and left out.</summary>
    public void Absorb(HttpResponseMessage response)
    {
        if (!response.Headers.TryGetValues("Set-Cookie", out var values)) return;

        foreach (var value in values)
        {
            try
            {
                _cookies.SetCookies(_scope, value);
            }
            catch (CookieException ex)
            {
                // Set by whatever stands in front of the hub, so not the client's to fail on.
                _logger.LogWarning("Ignoring a cookie the hub's response set and that cannot be read: {Message}", ex.Message);
            }
        }
    }

    /// <summary><paramref name="header"/> with <paramref name="name"/> set to <paramref name="value"/>, and its other cookies kept.</summary>
    public static string With(string? header, string name, string value)
    {
        var others = (header ?? string.Empty)
            .Split(';', StringSplitOptions.RemoveEmptyEntries | StringSplitOptions.TrimEntries)
            .Where(cookie => !cookie.StartsWith(name + "=", StringComparison.Ordinal));
        return string.Join("; ", others.Append($"{name}={value}"));
    }
}
