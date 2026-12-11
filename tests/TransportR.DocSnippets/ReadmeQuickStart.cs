using System.Runtime.CompilerServices;
using Microsoft.AspNetCore.Builder;
using TransportR.Client;
using TransportR.Hub;
using TransportR.Serialization.MessagePack;

[assembly: InternalsVisibleTo("TransportR.Tests")]

namespace TransportR.DocSnippets;

/// <summary>
/// The Quick Start of the root <c>README.md</c>, compiled. A region is the end of the page's block whose
/// first line names the same file.
/// </summary>
/// <remarks>
/// <para>
/// This project compiles the regions, so an example that stops compiling fails the build.
/// <c>ReadmeQuickStartTests</c>, in <c>TransportR.Tests</c>, fails when the page shows other code, and
/// points the receiver and the sender at a local hub to check that every order arrives. The hub's is only
/// compiled; the configuration it builds runs in an integration test.
/// </para>
/// <para>
/// What a block declares ahead of its region, a snippet takes as a parameter: a test points it at its own
/// hub and ends its wait. The compiler sees neither those lines nor the block's <c>using</c> directives.
/// </para>
/// </remarks>
internal static class ReadmeQuickStart
{
    /// <summary>How many orders <see cref="Sender"/> sends, for a test to check what arrived against.</summary>
    internal const int OrderCount = 1_000;

    public static void Hub(string[] args)
    {
        #region Hub/Program.cs
        var builder = WebApplication.CreateBuilder(args);

        builder.Services.AddDataHub()
            .UseDevMode();   // trusts client-provided identity — see the Security guide before production

        var app = builder.Build();
        app.MapDataHub();
        app.Run("http://localhost:5252");
        #endregion
    }

    public static async Task Receiver(string hubUrl, CancellationTokenSource stop)
    {
        #region Receiver/Program.cs
        await using var receiver = new TransportRClientBuilder<Order>()
            .WithUrl(hubUrl)
            .WithMessagePackSerialization()
            .WithReceiveCapacity(maxItems: 10_000)  // size backpressure to your payload; see Configuration
            .Build();

        receiver.OnTransferStarted(async transfer =>
        {
            // The handler owns the handle and must release it. The loop below ends only once the
            // transfer has reached its outcome, not at the last item, so releasing right after it
            // is correct.
            await using (transfer)
            {
                await foreach (var order in transfer.ReceiveAsync())
                {
                    Console.WriteLine($"Received: {order.Id}");
                }
            }
        });

        // In dev mode a client names its groups; with authentication they come from its token.
        await receiver.ConnectAsync(["receivers"]);
        Console.WriteLine("Connected. Ctrl+C to stop.");
        await Task.Delay(Timeout.Infinite, stop.Token).ConfigureAwait(ConfigureAwaitOptions.SuppressThrowing);
        #endregion
    }

    public static async Task Sender(string hubUrl)
    {
        #region Sender/Program.cs
        // Connect to hub
        await using var sender = new TransportRClientBuilder<Order>()
            .WithUrl(hubUrl)
            .WithMessagePackSerialization()
            .WithMaxInFlightBatches(8)              // size backpressure to your payload; see Configuration
            .Build();

        await sender.ConnectAsync(["senders"]);

        // Find a receiver and start transfer
        var receivers = await sender.GetReceiversAsync("receivers");
        await using var transfer = await sender.InitTransferAsync(receivers.First(r => r.DisconnectedAtUtc is null).ClientId);

        // Stream data (auto-batched, auto-compressed)
        for (var id = 1; id <= 1_000; id++)
            await transfer.SendAsync(new Order(id, Amount: 9.99m));

        await transfer.CompleteAsync();
        #endregion
    }
}

#region Order.cs
public record Order(int Id, decimal Amount);
#endregion
