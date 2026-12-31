using Microsoft.AspNetCore.Authentication.JwtBearer;
using Microsoft.AspNetCore.Builder;
using Microsoft.AspNetCore.Hosting;
using Microsoft.AspNetCore.TestHost;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Time.Testing;
using TransportR.Client;
using TransportR.Hub;
using TransportR.Serialization.MessagePack;
using TransportR.Storage.Redis;

namespace TransportR.DocSnippets;

/// <summary>
/// The snippets of <c>src/TransportR.Hub/README.md</c>, compiled. <c>DocSnippetsTests</c> fails when the
/// page shows other code.
/// </summary>
internal static class HubReadme
{
    public static void Program(string[] args)
    {
        var builder = WebApplication.CreateBuilder(args);

        // Who is calling: tokens from your identity provider
        builder.Services.AddAuthentication(JwtBearerDefaults.AuthenticationScheme)
            .AddJwtBearer(options =>
            {
                options.Authority = "https://idp.example.com";
                options.Audience = "transportr";   // the audience your provider puts in its tokens
            });
        builder.Services.AddAuthorization();

        // Who may send to whom
        builder.Services.AddDataHub().UseFlowControl(rules =>
        {
            rules.Groups["senders"]   = new GroupAccess { CanSendTo = ["receivers"] };
            rules.Groups["receivers"] = new GroupAccess { CanSendTo = [] };
        });

        var app = builder.Build();
        app.UseAuthentication();
        app.UseAuthorization();
        app.MapDataHub();
        app.Run();
    }

    public static void Several(WebApplicationBuilder builder)
    {
        builder.Services.AddDataHub()
            .UseRedisStore("localhost:6379")
            .UseAffinityHandoff();
    }

    public static void Drain(WebApplicationBuilder builder)
    {
        builder.Services.AddDataHub().ConfigureDataPlane(o => o.DrainTimeoutSeconds = 25);
    }

    public static void Readiness(WebApplicationBuilder builder, WebApplication app)
    {
        builder.Services.AddHealthChecks().AddDataHub();
        app.MapHealthChecks("/health/ready");
    }

    public static async Task OpenATransfer(WebApplication app, Guid senderId, Guid receiverId)
    {
        var initiator = app.Services.GetRequiredService<ITransferInitiator>();
        var transferId = await initiator.InitTransferAsync(senderId, receiverId, TimeSpan.FromSeconds(20));

        // To end the run before the transfer completes, on the instance that carries it:
        await app.Services.GetRequiredService<ITransferTerminator>().TerminateAsync(transferId);
    }

    public static void SendWhenAsked(TransportRClient<Order> sender)
    {
        sender.OnSendRequested(async send =>
        {
            await Task.Yield();   // the hub waits for the handler up to its first await: answer it before sending
            await using (send)
            {
                foreach (var order in GetOrders())
                    await send.SendAsync(order);
                await send.CompleteAsync();
            }
        });
    }

    public static async Task Test()
    {
        var clock = new FakeTimeProvider();                  // Microsoft.Extensions.TimeProvider.Testing

        using var host = new HostBuilder()
            .ConfigureWebHost(web => web
                .UseTestServer()                             // Microsoft.AspNetCore.TestHost
                .ConfigureServices(services =>
                {
                    services.AddSingleton<TimeProvider>(clock);
                    services.AddDataHub().UseDevMode();
                })
                .Configure(app =>
                {
                    app.UseRouting();
                    app.UseEndpoints(endpoints => endpoints.MapDataHub());
                }))
            .Start();

        // TestServer relays no WebSocket through CreateHandler(), hence SegmentsOnly.
        // clock.Advance(...) runs the hub's timeouts.
        await using var sender = new TransportRClientBuilder<Order>()
            .WithUrl("http://localhost")
            .WithHttpMessageHandler(host.GetTestServer().CreateHandler())
            .WithWriteTransport(WriteTransportPolicy.SegmentsOnly)
            .WithMessagePackSerialization()
            .Build();
    }

    private static IEnumerable<Order> GetOrders() => [];
}
