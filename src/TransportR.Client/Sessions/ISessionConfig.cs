using Microsoft.Extensions.Logging;
using TransportR.Client.Configuration;

namespace TransportR.Client.Sessions;

/// <summary>
/// The session dependencies that are configuration: a logger and the options of the client.
/// </summary>
/// <remarks>
/// Split from <see cref="ISessionContext"/> so that a part of a session is not handed the control plane
/// just to reach a logger: <see cref="StreamPumps"/> takes this alone, <see cref="HttpStreamManager"/>
/// this and <see cref="IStreamTransport"/>.
/// </remarks>
internal interface ISessionConfig
{
    ILogger Logger { get; }
    ClientOptions Options { get; }
}
