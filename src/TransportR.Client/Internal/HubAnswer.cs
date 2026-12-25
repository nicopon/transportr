using System.Net;
using System.Net.Http.Json;
using System.Net.Mime;
using System.Text.Json;
using TransportR.Protocol;

namespace TransportR.Client.Internal;

/// <summary>What an answer on the control plane says: a refusal of the hub's, the body asked for, or neither.</summary>
internal static class HubAnswer
{
    /// <summary>The message of every refusal: the hub answers them all alike, and says why only in its log.</summary>
    internal const string RefusedMessage = "The hub refused the request.";

    /// <summary>The message of a 404 that does not carry <see cref="WireRoutes.RefusedHeader"/>.</summary>
    internal const string NoHubRouteMessage = "The response did not come from a TransportR route (404).";

    /// <summary>The message of a 409 whose category is absent, one this version does not know, or in a body that cannot be read.</summary>
    internal const string UnreadableRefusalMessage = "The hub refused the request with a category this client cannot read (409).";

    /// <summary>The message of an answer whose body is not what the request asked for.</summary>
    internal const string UnreadableAnswerMessage = "The response to the request could not be read.";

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
}
