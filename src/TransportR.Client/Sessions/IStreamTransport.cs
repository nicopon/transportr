
using TransportR.Client.Internal;

namespace TransportR.Client.Sessions;

internal interface IStreamTransport
{
    HttpClient HttpClient { get; }
    AccessTokens Tokens { get; }
}
