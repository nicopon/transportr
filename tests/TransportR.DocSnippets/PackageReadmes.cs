using Apache.Arrow;
using Microsoft.AspNetCore.Builder;
using Microsoft.Extensions.DependencyInjection;
using TransportR.Auth.SimpleIdp;
using TransportR.Client;
using TransportR.Hub;
using TransportR.Serialization.Arrow;
using TransportR.Serialization.Json;
using TransportR.Serialization.MessagePack;
using TransportR.Storage.Redis;

namespace TransportR.DocSnippets;

/// <summary>
/// The snippets of the README of the serializers, of the Redis store and of the development identity
/// provider, compiled. <c>DocSnippetsTests</c> fails when a page shows other code.
/// </summary>
internal static class PackageReadmes
{
    public static async Task Arrow()
    {
        await using var client = new TransportRClientBuilder<RecordBatch>()
            .WithUrl("http://localhost:5252")
            .WithArrowSerialization()
            .WithReceiveCapacity(maxBytes: 256 * 1024 * 1024)   // see "Sizing the receive buffer"
            .Build();
    }

    public static async Task Json()
    {
        await using var client = new TransportRClientBuilder<Order>()
            .WithUrl("http://localhost:5252")
            .WithJsonSerialization()   // options, compressionLevel, compress
            .Build();
    }

    public static async Task MessagePack()
    {
        await using var client = new TransportRClientBuilder<Order>()
            .WithUrl("http://localhost:5252")
            .WithMessagePackSerialization()
            .Build();
    }

    public static void Redis(WebApplicationBuilder builder)
    {
        // Connection string
        builder.Services.AddDataHub()
            .UseRedisStore("localhost:6379")
            .UseAffinityHandoff();

        // Existing StackExchange.Redis IConnectionMultiplexer in DI (e.g. .NET Aspire or shared cache),
        // with an isolated key prefix:
        builder.Services.AddDataHub()
            .UseRedisStore(options => options.KeyPrefix = "myapp:")
            .UseAffinityHandoff();
    }

    public static void SimpleIdp(string[] args)
    {
        var builder = WebApplication.CreateBuilder(args);

        builder.Services.AddSimpleIdp(options =>
        {
            // Groups: the scope `transportr:group:<name>` is derived from each name.
            options.AddClient("sender", "sender-secret", "senders");
            options.AddClient("receiver", "receiver-secret", "receivers");
        });

        var app = builder.Build();
        app.MapSimpleIdp();
        app.Run();
    }
}
