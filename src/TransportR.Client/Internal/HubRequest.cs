using System.Net;
using System.Net.Http.Headers;
using TransportR.Client.Sessions;

namespace TransportR.Client.Internal;

/// <summary>What every HTTP request to the hub has in common, on either plane.</summary>
internal static class HubRequest
{
    /// <summary>A request over HTTP/1.1 that carries <paramref name="cookies"/> and <paramref name="token"/>, where there are any.</summary>
    /// <param name="cookies">
    /// The <c>Cookie</c> header that reaches the instance the request is meant for: a transfer's own
    /// affinity, or the client's.
    /// </param>
    public static HttpRequestMessage Create(HttpMethod method, string url, string? cookies, string? token)
    {
        // The version is stated rather than inherited: see "Data Plane Transport" in
        // TransportRArchitecture.md. On the control plane, a proxy that buffers or multiplexes HTTP/2 has
        // not been tried with the stream of events.
        var request = new HttpRequestMessage(method, url)
        {
            Version = HttpVersion.Version11,
            VersionPolicy = HttpVersionPolicy.RequestVersionExact,
        };

        if (!string.IsNullOrEmpty(cookies))
        {
            request.Headers.TryAddWithoutValidation("Cookie", cookies);
        }

        if (!string.IsNullOrEmpty(token))
        {
            request.Headers.Authorization = new AuthenticationHeaderValue("Bearer", token);
        }

        return request;
    }

    /// <summary>
    /// Sends a request of the data plane as <see cref="AccessTokens.SendAsync"/> does, and returns once the
    /// headers of its answer are read.
    /// </summary>
    /// <param name="newRequest">Builds the request, given the token it presents.</param>
    public static Task<HttpResponseMessage> SendAsync(
        IStreamTransport transport, Func<string?, HttpRequestMessage> newRequest, CancellationToken cancellationToken) =>
        transport.Tokens.SendAsync(
            async token =>
            {
                using var request = newRequest(token);
                return await transport.HttpClient.SendAsync(request, HttpCompletionOption.ResponseHeadersRead, cancellationToken);
            },
            cancellationToken);
}
