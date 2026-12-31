using System.Security.Cryptography.X509Certificates;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using TransportR.Client;
using TransportR.Serialization.MessagePack;

namespace TransportR.DocSnippets;

/// <summary>
/// The snippets of <c>src/TransportR.Client/README.md</c>, compiled. <c>DocSnippetsTests</c> fails when the
/// page shows other code.
/// </summary>
internal static class ClientReadme
{
    public static async Task Send(IEnumerable<Order> orders)
    {
        await using var client = new TransportRClientBuilder<Order>()
            .WithUrl("http://localhost:5252")
            .WithMessagePackSerialization()
            .WithMaxInFlightBatches(8)            // bounds what the sender holds
            .Build();

        await client.ConnectAsync(["senders"]);   // dev mode; with a token, its scopes give the groups

        var receivers = await client.GetReceiversAsync("receivers");
        await using var transfer = await client.InitTransferAsync(receivers.First(r => r.IsConnected).ClientId);

        await transfer.SendAsync(orders);         // one item, an IEnumerable<T> or an IAsyncEnumerable<T>
        await transfer.CompleteAsync();           // returns once the receiver has acknowledged every batch
    }

    public static async Task Receive()
    {
        await using var client = new TransportRClientBuilder<Order>()
            .WithUrl("http://localhost:5252")
            .WithMessagePackSerialization()
            .WithReceiveCapacity(maxItems: 10_000)   // bounds what the receiver holds
            .Build();

        client.OnTransferStarted(async transfer =>   // attach it before connecting, or transfers are refused
        {
            await using (transfer)
            {
                await foreach (var order in transfer.ReceiveAsync())
                    Save(order);
            }
        });

        await client.ConnectAsync(["receivers"]);
    }

    public static async Task Fail(Send<Order> transfer, IEnumerable<Order> orders, ILogger logger)
    {
        try
        {
            await transfer.SendAsync(orders);
            await transfer.CompleteAsync();
        }
        catch (TransferFailedException e)
        {
            logger.LogError(e, "Transfer {TransferId} failed: {Category}", e.TransferId, e.Category);
        }
    }

    public static async Task SendBytes()
    {
        await using var client = new ByteStreamClientBuilder(batchBytes: 1 << 20)
            .WithUrl("http://localhost:5252")
            .WithMaxInFlightBatches(8)
            .Build();
        await client.ConnectAsync(["senders"]);

        var receivers = await client.GetReceiversAsync("receivers");
        await using var transfer = await client.InitTransferAsync(receivers.First(r => r.IsConnected).ClientId);

        await using var source = File.OpenRead("data.bin");
        await transfer.CopyFromAsync(source);   // or transfer.WriteAsync(bytes)
        await transfer.CompleteAsync();
    }

    public static async Task ReceiveBytes()
    {
        await using var client = new ByteStreamClientBuilder(batchBytes: 1 << 20)
            .WithUrl("http://localhost:5252")
            .WithReceiveCapacity(maxBytes: 64 << 20)
            .Build();

        client.OnTransferStarted(async transfer =>
        {
            await using (transfer)
            {
                await using var file = File.Create("out.bin");
                await transfer.CopyToAsync(file);   // or transfer.ReadAsync(buffer), 0 once the transfer is over
            }
        });

        await client.ConnectAsync(["receivers"]);
    }

    public static TransportRClientBuilder<Order> Credentials(TransportRClientBuilder<Order> builder, string secret) =>
        builder
            .WithClientCredentials(
                tokenEndpoint: "https://idp.example.com/connect/token",
                clientId: "my-client",
                clientSecret: secret,
                scope: "transportr:group:senders")
            ;

    public static TransportRClientBuilder<Order> Network(
        TransportRClientBuilder<Order> builder, X509Certificate2 clientCertificate, X509Certificate2 authority) =>
        builder
            .ConfigureHttpHandler(handler =>
            {
                handler.DefaultProxyCredentials = null; // no proxy is answered with the process's identity
                handler.SslOptions.ClientCertificates = [clientCertificate];
                handler.SslOptions.CertificateChainPolicy = new X509ChainPolicy
                {
                    TrustMode = X509ChainTrustMode.CustomRootTrust,
                    CustomTrustStore = { authority }
                };
            })
            ;

    public static TransportRClient<Order> EndToEndEncryption(string hubUrl, byte[] nodeKey)
    {
        var client = new TransportRClientBuilder<Order>()
            .WithUrl(hubUrl)
            .WithMessagePackSerialization()
            .WithEndToEndEncryption(peerId => nodeKey) // 32 bytes from this node's own configuration
            .Build();
        return client;
    }

    public static void KeyPerPair(TransportRClientBuilder<Order> builder, Guid nodeId, Dictionary<Guid, byte[]> keys)
    {
        builder
            .WithClientId(nodeId)
            // keys: a Dictionary<Guid, byte[]> read from this node's own configuration, one key per peer
            .WithEndToEndEncryption(peerId => keys.GetValueOrDefault(peerId));
    }

    public static void DependencyInjection(IHostApplicationBuilder builder, string hubUrl)
    {
        builder.Services.AddTransportRClient<Order>((sp, client) => client
            .WithUrl(hubUrl)
            .WithMessagePackSerialization());
    }

    private static void Save(Order order) => _ = order;
}
