using System.Net;
using System.Net.Sockets;
using System.Text;
using Microsoft.AspNetCore.TestHost;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using TransportR.Hub;
using TransportR.Protocol;
using TransportR.Tests.Infrastructure;

namespace TransportR.Tests;

/// <summary>
/// A caller refused at registration is told nothing more than that, as on every other route. Whoever
/// runs the hub has to tell the causes apart: an identity that holds no group has had its rights
/// withdrawn, whereas one the hub cannot resolve has a configuration problem.
/// </summary>
public class ConnectRefusalTests
{
    [Fact]
    public async Task Connect_OfAnIdentityThatHoldsNoGroup_IsRefused_AndTheHubLogSaysSo()
    {
        var hubLogs = new LogRecorder();
        using var host = AuthenticatedHubServerFactory.CreateHost(configureServices: s => s.AddLogging(l => l.AddProvider(hubLogs)));
        var token = StubJwt.Create("withdrawn-subject", DateTime.UtcNow.AddHours(1));

        await using var stream = await RawHub.OpenAsync(host, Guid.NewGuid(), token);

        Assert.Equal(HttpStatusCode.NotFound, stream.Status);
        Assert.Contains(hubLogs.MessagesFrom(LogLevel.Warning), m => m.Contains("holds no group"));
    }

    [Fact]
    public async Task Connect_OfAnIdentityTheHubCannotResolve_IsRefused_AndTheHubLogSaysSo()
    {
        // An authenticated caller that attests no subject: nothing to register it under.
        var hubLogs = new LogRecorder();
        using var host = AuthenticatedHubServerFactory.CreateHost(configureServices: s => s.AddLogging(l => l.AddProvider(hubLogs)));
        var token = StubJwt.Create("", DateTime.UtcNow.AddHours(1), "some-group");

        await using var stream = await RawHub.OpenAsync(host, Guid.NewGuid(), token);

        Assert.Equal(HttpStatusCode.NotFound, stream.Status);
        Assert.Contains(hubLogs.MessagesFrom(LogLevel.Warning), m => m.Contains("unable to resolve a client identity"));
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task ControlRoute_WithOversizedJsonBody_IsRefusedWith413(bool knownContentLength)
    {
        using var host = TestHubServerFactory.CreateHost();
        var clientId = Guid.NewGuid();
        await host.Services.GetRequiredService<IStateStore>().SaveClientAsync(
            new ClientRegistration(clientId, "conn-1", ["test"], null, null, DateTime.UtcNow));

        var payload = Encoding.UTF8.GetBytes(new string(' ', 65 * 1024) + "{}");
        HttpContent content = knownContentLength
            ? new ByteArrayContent(payload)
            : new UnboundedLengthContent(payload);
        content.Headers.ContentType = new System.Net.Http.Headers.MediaTypeHeaderValue("application/json");

        using var request = new HttpRequestMessage(
            HttpMethod.Post,
            $"http://localhost{WireRoutes.ClientBase}/{clientId}/{WireRoutes.TransfersSegment}")
        {
            Content = content
        };

        using var response = await host.GetTestClient().SendAsync(request);

        Assert.Equal(HttpStatusCode.RequestEntityTooLarge, response.StatusCode);
    }

    /// <summary>On Kestrel, which would otherwise read the rest of a refused body to keep the connection.</summary>
    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task ControlRoute_WithOversizedJsonBody_ClosesTheConnection(bool knownContentLength)
    {
        await using var hub = await TestHubServerFactory.StartLoopbackAsync();
        var clientId = Guid.NewGuid();
        await hub.Services.GetRequiredService<IStateStore>().SaveClientAsync(
            new ClientRegistration(clientId, "conn-1", ["test"], null, null, DateTime.UtcNow));

        const int size = 100 * 1024;
        var spaces = new string(' ', size);
        var (length, body) = knownContentLength
            ? ($"Content-Length: {size}", spaces)
            : ("Transfer-Encoding: chunked", $"{size:x}\r\n{spaces}\r\n0\r\n\r\n");
        using var client = new TcpClient();
        await client.ConnectAsync(IPAddress.Loopback, new Uri(hub.BaseUrl).Port);
        var connection = client.GetStream();
        await connection.WriteAsync(Encoding.ASCII.GetBytes(
            $"POST {WireRoutes.ClientBase}/{clientId}/{WireRoutes.TransfersSegment} HTTP/1.1\r\nHost: hub\r\nContent-Type: application/json\r\n{length}\r\n\r\n"));

        using var bound = new CancellationTokenSource(TimeSpan.FromSeconds(10));
        try
        {
            await connection.WriteAsync(Encoding.ASCII.GetBytes(body), bound.Token);
            while (await connection.ReadAsync(new byte[1024], bound.Token) > 0) { }
        }
        catch (IOException)
        {
            // Closed with some of the body unread, which the system reports as a reset.
        }
    }

    private sealed class UnboundedLengthContent(byte[] payload) : HttpContent
    {
        protected override Task SerializeToStreamAsync(Stream stream, TransportContext? context) =>
            stream.WriteAsync(payload, 0, payload.Length);

        protected override bool TryComputeLength(out long length)
        {
            length = 0;
            return false;
        }
    }
}
