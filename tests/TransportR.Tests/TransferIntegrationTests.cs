using System.Net;
using System.Net.Http.Json;
using Microsoft.AspNetCore.Builder;
using Microsoft.AspNetCore.Hosting;
using Microsoft.AspNetCore.TestHost;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.DependencyInjection.Extensions;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;
using Microsoft.Extensions.Time.Testing;
using TransportR.Client;
using TransportR.Client.Configuration;
using TransportR.Client.Internal;
using TransportR.Hub;
using TransportR.Hub.Interfaces;
using TransportR.Hub.Services;
using TransportR.Protocol;
using TransportR.Serialization.Json;
using TransportR.Serialization.MessagePack; // Extension
using TransportR.Tests.Infrastructure;
using Xunit.Abstractions;

namespace TransportR.Tests;

public class TransferIntegrationTests
{
    private readonly ITestOutputHelper _output;

    public TransferIntegrationTests(ITestOutputHelper output)
    {
        _output = output;
    }

    [Fact]
    public async Task InitTransfer_ShouldSucceed_WhenHandlersReturnValues()
    {
        // 1. Start Server
        using var host = TestHubServerFactory.CreateHost();
        var server = host.GetTestServer();
        var handler = server.CreateHandler();

        // 2. Create Clients
        await using var sender = CreateClient(handler, "http://localhost");
        await using var receiver = CreateClient(handler, "http://localhost");

        // 3. Connect clients
        // Note: In dev mode (TestHubServerFactory), groups are auto-assigned to ["test"]
        await sender.ConnectAsync();
        await receiver.ConnectAsync();

        // Wait briefly for registration
        await Task.Delay(500);

        // 4. Setup Receiver to "Accept" the transfer
        bool getReadyCalled = false;
        receiver.OnTransferStarted((transfer) =>
        {
            getReadyCalled = true;
            return Task.CompletedTask;
        });

        // 5. Init Transfer (This is where it failed with HubException)
        var sendSession = await sender.InitTransferAsync(receiver.ClientId, batchSize: 100);

        // Assert
        Assert.NotNull(sendSession);
        Assert.True(getReadyCalled, "Receiver OnTransferStarted should have been triggered");
    }

    [Fact]
    public async Task ATransferSealedEndToEnd_WithAPreSharedKey_DeliversEveryItem_EachEndAskingForItsPeersKey()
    {
        using var host = TestHubServerFactory.CreateHost();
        var handler = host.GetTestServer().CreateHandler();
        var key = Enumerable.Range(0, 32).Select(i => (byte)(i * 7)).ToArray();
        var askedBySender = new List<Guid>();
        var askedByReceiver = new List<Guid>();

        await using var sender = CreateClient(handler, "http://localhost", options =>
            options.EndToEndEncryption = new EndToEndEncryption(peer => { lock (askedBySender) askedBySender.Add(peer); return key; }));
        await using var receiver = CreateClient(handler, "http://localhost", options =>
            options.EndToEndEncryption = new EndToEndEncryption(peer => { lock (askedByReceiver) askedByReceiver.Add(peer); return key; }));

        var receiveHandle = new TaskCompletionSource<Receive<string>>(TaskCreationOptions.RunContinuationsAsynchronously);
        receiver.OnTransferStarted(receive => { receiveHandle.TrySetResult(receive); return Task.CompletedTask; });
        await sender.ConnectAsync();
        await receiver.ConnectAsync();

        await using var send = await sender.InitTransferAsync(receiver.ClientId, batchSize: 10);
        await using var receive = await receiveHandle.Task.WaitAsync(TimeSpan.FromSeconds(10));
        var expected = Enumerable.Range(0, 95).Select(i => $"item-{i}").ToList();
        var consumer = Task.Run(async () =>
        {
            var items = new List<string>();
            await foreach (var item in receive.ReceiveAsync()) items.Add(item);
            return items;
        });

        await send.SendAsync(expected);
        await send.CompleteAsync().WaitAsync(TimeSpan.FromSeconds(30));

        Assert.Equal(expected, await consumer.WaitAsync(TimeSpan.FromSeconds(30)));
        Assert.Equal([receiver.ClientId], askedBySender);
        Assert.Equal([sender.ClientId], askedByReceiver);
    }

    [Fact]
    public async Task AHostInitiatedTransfer_SealedEndToEnd_DeliversEveryItem()
    {
        using var host = TestHubServerFactory.CreateHost();
        var handler = host.GetTestServer().CreateHandler();
        await using var sender = CreateClient(handler, "http://localhost", options => options.EndToEndEncryption = new EndToEndEncryption());
        await using var receiver = CreateClient(handler, "http://localhost", options => options.EndToEndEncryption = new EndToEndEncryption());

        var sendHandle = new TaskCompletionSource<Send<string>>(TaskCreationOptions.RunContinuationsAsynchronously);
        var receiveHandle = new TaskCompletionSource<Receive<string>>(TaskCreationOptions.RunContinuationsAsynchronously);
        sender.OnSendRequested(send => { sendHandle.TrySetResult(send); return Task.CompletedTask; });
        receiver.OnTransferStarted(receive => { receiveHandle.TrySetResult(receive); return Task.CompletedTask; });
        await sender.ConnectAsync();
        await receiver.ConnectAsync();

        var initiator = host.Services.GetRequiredService<ITransferInitiator>();
        await initiator.InitTransferAsync(sender.ClientId, receiver.ClientId, handshakeTimeout: TimeSpan.FromSeconds(20));
        await using var send = await sendHandle.Task;
        await using var receive = await receiveHandle.Task;

        var expected = Enumerable.Range(0, 250).Select(i => $"item-{i}").ToList();
        var consumer = Task.Run(async () =>
        {
            var items = new List<string>();
            await foreach (var item in receive.ReceiveAsync()) items.Add(item);
            return items;
        });

        await send.SendAsync(expected);
        await send.CompleteAsync().WaitAsync(TimeSpan.FromSeconds(30));

        Assert.Equal(expected, await consumer.WaitAsync(TimeSpan.FromSeconds(30)));
    }

    [Fact]
    public async Task HostInitiatedTransfer_DeliversEveryItem()
    {
        using var host = TestHubServerFactory.CreateHost();
        var handler = host.GetTestServer().CreateHandler();

        await using var sender = CreateClient(handler, "http://localhost");
        await using var receiver = CreateClient(handler, "http://localhost");

        var sendHandle = new TaskCompletionSource<Send<string>>(TaskCreationOptions.RunContinuationsAsynchronously);
        var receiveHandle = new TaskCompletionSource<Receive<string>>(TaskCreationOptions.RunContinuationsAsynchronously);
        sender.OnSendRequested(send => { sendHandle.TrySetResult(send); return Task.CompletedTask; });
        receiver.OnTransferStarted(receive => { receiveHandle.TrySetResult(receive); return Task.CompletedTask; });

        await sender.ConnectAsync();
        await receiver.ConnectAsync();

        // Neither client asks for anything: the host names both ends.
        var initiator = host.Services.GetRequiredService<ITransferInitiator>();
        var transferId = await initiator.InitTransferAsync(sender.ClientId, receiver.ClientId, handshakeTimeout: TimeSpan.FromSeconds(20));

        // Both handles are handed out inside the handshake, before the host has the id to match
        // them against - a host that routes by transfer id has to hold them until it does.
        Assert.True(sendHandle.Task.IsCompleted, "the sender's handle must be handed out before InitTransferAsync returns");
        Assert.True(receiveHandle.Task.IsCompleted, "the receiver's handle must be handed out before InitTransferAsync returns");

        await using var send = await sendHandle.Task;
        await using var receive = await receiveHandle.Task;
        Assert.Equal(transferId, send.TransferId);
        Assert.Equal(transferId, receive.TransferId);

        var expected = Enumerable.Range(0, 250).Select(i => $"item-{i}").ToList();
        var consumer = Task.Run(async () =>
        {
            var items = new List<string>();
            await foreach (var item in receive.ReceiveAsync())
            {
                items.Add(item);
            }
            await receive.WaitForCompletionAsync();
            return items;
        });

        await send.SendAsync(expected);
        await send.CompleteAsync().WaitAsync(TimeSpan.FromSeconds(30));

        Assert.Equal(expected, await consumer.WaitAsync(TimeSpan.FromSeconds(30)));
    }

    [Fact]
    public async Task HostInitiatedTransfer_EndedDuringItsHandshake_IsRefused_RatherThanReturned()
    {
        // A renewal that withdraws a right, the access sweep or the inactivity check can end a transfer
        // while its sender is still answering. Its id would send the host after a transfer nobody opens.
        using var host = TestHubServerFactory.CreateHost();
        var handler = host.GetTestServer().CreateHandler();
        await using var sender = CreateClient(handler, "http://localhost");
        await using var receiver = CreateClient(handler, "http://localhost");

        var asked = new TaskCompletionSource<Send<string>>(TaskCreationOptions.RunContinuationsAsynchronously);
        using var answer = new ManualResetEventSlim();
        var receiveHandle = new TaskCompletionSource<Receive<string>>(TaskCreationOptions.RunContinuationsAsynchronously);
        // The client answers the hub once the handler returns: blocking before the return is what
        // holds the answer.
        sender.OnSendRequested(send => { asked.TrySetResult(send); answer.Wait(TimeSpan.FromSeconds(10)); return Task.CompletedTask; });
        receiver.OnTransferStarted(receive => { receiveHandle.TrySetResult(receive); return Task.CompletedTask; });
        await sender.ConnectAsync();
        await receiver.ConnectAsync();

        var initiator = host.Services.GetRequiredService<ITransferInitiator>();
        var init = initiator.InitTransferAsync(sender.ClientId, receiver.ClientId, handshakeTimeout: TimeSpan.FromSeconds(20));
        await using var send = await asked.Task.WaitAsync(TimeSpan.FromSeconds(10));
        await using var receive = await receiveHandle.Task.WaitAsync(TimeSpan.FromSeconds(10));

        await host.Services.GetRequiredService<ITransferTerminator>().TerminateAsync(send.TransferId);
        answer.Set();

        var ended = await Assert.ThrowsAsync<HubRequestFailedException>(() => init.WaitAsync(TimeSpan.FromSeconds(10)));
        Assert.Equal(HubRequestFailureCategory.EndedDuringHandshake, ended.Category);
    }

    /// <summary>
    /// A short transfer can be over, and gone from the hub, before the answer of its sender: its host is
    /// told that it was opened, whatever becomes of that answer.
    /// </summary>
    [Theory]
    [InlineData("answers")]
    [InlineData("loses its stream")]
    [InlineData("runs out of time")]
    public async Task HostInitiatedTransfer_OverBeforeItsSenderAnswers_IsReturned(string sendersAnswer)
    {
        var clock = new FakeTimeProvider(DateTimeOffset.UtcNow);
        using var host = TestHubServerFactory.CreateHost(services => services.AddSingleton<TimeProvider>(clock));
        var handler = host.GetTestServer().CreateHandler();
        await using var sender = CreateClient(handler, "http://localhost");
        await using var receiver = CreateClient(handler, "http://localhost");
        var transfers = host.Services.GetRequiredService<ITransferManager>();

        var expected = Enumerable.Range(0, 20).Select(i => $"item-{i}").ToList();
        var retired = new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);
        using var answer = new ManualResetEventSlim();
        sender.OnSendRequested(send =>
        {
            var sending = Task.Run(async () =>
            {
                await using (send)
                {
                    await send.SendAsync(expected);
                    await send.CompleteAsync();
                }
            });
            // The client answers the hub once the handler returns: blocking before the return is what
            // holds the answer.
            retired.TrySetResult(SpinWait.SpinUntil(() => transfers.GetTransfer(send.TransferId) == null, TimeSpan.FromSeconds(10)));
            answer.Wait(TimeSpan.FromSeconds(10));
            return sending;
        });
        var received = new TaskCompletionSource<(string TransferId, List<string> Items)>(TaskCreationOptions.RunContinuationsAsynchronously);
        receiver.OnTransferStarted(async receive =>
        {
            await using (receive)
            {
                var items = new List<string>();
                await foreach (var item in receive.ReceiveAsync()) items.Add(item);
                received.TrySetResult((receive.TransferId, items));
            }
        });
        await sender.ConnectAsync();
        await receiver.ConnectAsync();

        var init = host.Services.GetRequiredService<ITransferInitiator>()
            .InitTransferAsync(sender.ClientId, receiver.ClientId, handshakeTimeout: TimeSpan.FromSeconds(20));
        try
        {
            Assert.True(await retired.Task.WaitAsync(TimeSpan.FromSeconds(15)), "the transfer never left the hub, so the test proves nothing");

            switch (sendersAnswer)
            {
                case "answers":
                    answer.Set();
                    break;
                case "loses its stream":
                    var registration = await host.Services.GetRequiredService<IStateStore>().GetClientAsync(sender.ClientId);
                    Assert.True(host.Services.GetRequiredService<ClientStreams>().TryClose(registration!.ConnectionId));
                    break;
                case "runs out of time":
                    clock.Advance(TimeSpan.FromSeconds(21));
                    break;
            }

            var transferId = await init.WaitAsync(TimeSpan.FromSeconds(10));
            var (receivedId, items) = await received.Task.WaitAsync(TimeSpan.FromSeconds(10));

            Assert.Equal(receivedId, transferId);
            Assert.Equal(expected, items);
        }
        finally
        {
            answer.Set();
        }
    }

    [Fact]
    public async Task SenderInitiatedTransfer_DeliversEveryItem()
    {
        using var host = TestHubServerFactory.CreateHost();
        var handler = host.GetTestServer().CreateHandler();

        await using var sender = CreateClient(handler, "http://localhost");
        await using var receiver = CreateClient(handler, "http://localhost");

        var receiveHandle = new TaskCompletionSource<Receive<string>>(TaskCreationOptions.RunContinuationsAsynchronously);
        receiver.OnTransferStarted(receive => { receiveHandle.TrySetResult(receive); return Task.CompletedTask; });

        await sender.ConnectAsync();
        await receiver.ConnectAsync();

        await using var send = await sender.InitTransferAsync(receiver.ClientId, batchSize: 10);
        await using var receive = await receiveHandle.Task;

        var expected = Enumerable.Range(0, 250).Select(i => $"item-{i}").ToList();
        var consumer = Task.Run(async () =>
        {
            var items = new List<string>();
            await foreach (var item in receive.ReceiveAsync())
            {
                items.Add(item);
            }
            await receive.WaitForCompletionAsync();
            return items;
        });

        await send.SendAsync(expected);
        await send.CompleteAsync().WaitAsync(TimeSpan.FromSeconds(30));

        Assert.Equal(expected, await consumer.WaitAsync(TimeSpan.FromSeconds(30)));
    }

    [Fact]
    public async Task SendAsync_AfterCompleteAsync_IsRefused_RatherThanDroppedInSilence()
    {
        using var host = TestHubServerFactory.CreateHost();
        var handler = host.GetTestServer().CreateHandler();
        await using var sender = CreateClient(handler, "http://localhost");
        await using var receiver = CreateClient(handler, "http://localhost");

        var receiveHandle = new TaskCompletionSource<Receive<string>>(TaskCreationOptions.RunContinuationsAsynchronously);
        receiver.OnTransferStarted(receive => { receiveHandle.TrySetResult(receive); return Task.CompletedTask; });
        await sender.ConnectAsync();
        await receiver.ConnectAsync();

        await using var send = await sender.InitTransferAsync(receiver.ClientId, batchSize: 10);
        await using var receive = await receiveHandle.Task;
        var consumer = Task.Run(async () =>
        {
            var items = new List<string>();
            await foreach (var item in receive.ReceiveAsync())
                items.Add(item);
            return items;
        });

        await send.SendAsync(["a", "b", "c"]);
        await send.CompleteAsync().WaitAsync(TimeSpan.FromSeconds(30));

        await Assert.ThrowsAsync<InvalidOperationException>(() => send.SendAsync("late"));
        await Assert.ThrowsAsync<InvalidOperationException>(() => send.SendAsync(["late"]));
        Assert.Equal(["a", "b", "c"], await consumer.WaitAsync(TimeSpan.FromSeconds(30)));
    }

    [Fact]
    public async Task SenderInitiatedTransfer_Opens_OnTheReceiversReply_WithoutCallingTheSenderBack()
    {
        // The wire alone: the sender asks, the receiver's stream carries the question, and its reply
        // is what the sender's request waits on. Nothing reaches the sender's own stream.
        using var host = TestHubServerFactory.CreateHost();
        var senderId = Guid.NewGuid();
        var receiverId = Guid.NewGuid();
        await using var receiver = await RawHub.OpenAsync(host, receiverId, token: null, "test");
        await using var sender = await RawHub.OpenAsync(host, senderId, token: null, "test");

        var opening = RawHub.SendAsync(host, HttpMethod.Post, senderId, WireRoutes.TransfersSegment, token: null,
            new InitTransferRequest(receiverId, 5_000));

        var asked = await receiver.NextEventAsync(TimeSpan.FromSeconds(5));
        Assert.Equal(ControlPlane.ReadyToReceive, asked?.EventType);
        var question = System.Text.Json.JsonSerializer.Deserialize<ReadyToReceiveEvent>(asked!.Value.Data, ControlPlane.Json)!;
        Assert.Equal(senderId, question.SenderId);

        using var reply = await RawHub.SendAsync(host, HttpMethod.Post, receiverId, $"{WireRoutes.RepliesSegment}/{question.RequestId}",
            token: null, new CallbackReply(CallbackOutcome.Accepted));
        Assert.Equal(HttpStatusCode.NoContent, reply.StatusCode);

        using var opened = await opening.WaitAsync(TimeSpan.FromSeconds(5));
        Assert.Equal(HttpStatusCode.OK, opened.StatusCode);
        Assert.Equal(question.TransferId, (await opened.Content.ReadFromJsonAsync<InitTransferResponse>(ControlPlane.Json))!.TransferId);
    }

    [Fact]
    public async Task Transfer_DeliversEveryItem_WhenTheHostRegisteredNoProgressMonitor()
    {
        using var host = CreateHostWithoutProgressMonitor();
        var handler = host.GetTestServer().CreateHandler();

        await using var sender = CreateClient(handler, "http://localhost");
        await using var receiver = CreateClient(handler, "http://localhost");

        var receiveHandle = new TaskCompletionSource<Receive<string>>(TaskCreationOptions.RunContinuationsAsynchronously);
        receiver.OnTransferStarted(receive => { receiveHandle.TrySetResult(receive); return Task.CompletedTask; });

        await sender.ConnectAsync().WaitAsync(TimeSpan.FromSeconds(10));
        await receiver.ConnectAsync().WaitAsync(TimeSpan.FromSeconds(10));

        await using var send = await sender.InitTransferAsync(receiver.ClientId, batchSize: 10).WaitAsync(TimeSpan.FromSeconds(10));
        await using var receive = await receiveHandle.Task.WaitAsync(TimeSpan.FromSeconds(10));

        var expected = Enumerable.Range(0, 50).Select(i => $"item-{i}").ToList();
        var consumer = Task.Run(async () =>
        {
            var items = new List<string>();
            await foreach (var item in receive.ReceiveAsync())
            {
                items.Add(item);
            }
            await receive.WaitForCompletionAsync();
            return items;
        });

        await send.SendAsync(expected).WaitAsync(TimeSpan.FromSeconds(10));
        await send.CompleteAsync().WaitAsync(TimeSpan.FromSeconds(10));

        Assert.Equal(expected, await consumer.WaitAsync(TimeSpan.FromSeconds(10)));
    }

    [Fact]
    public async Task The_Readme_Quick_Start_Configuration_Delivers()
    {
        // The hub exactly as the README's Quick Start builds it: UseDevMode() with no default group.
        using var host = CreateHost(services => services.AddDataHub().UseDevMode());
        var handler = host.GetTestServer().CreateHandler();

        await using var sender = CreateClient(handler, "http://localhost");
        await using var receiver = CreateClient(handler, "http://localhost");

        var receiveHandle = new TaskCompletionSource<Receive<string>>(TaskCreationOptions.RunContinuationsAsynchronously);
        receiver.OnTransferStarted(receive => { receiveHandle.TrySetResult(receive); return Task.CompletedTask; });

        // Without a group the identity resolves to nothing, which is what the Quick Start did until
        // its clients named one.
        await Assert.ThrowsAsync<HubRequestFailedException>(() => sender.ConnectAsync().WaitAsync(TimeSpan.FromSeconds(10)));

        await sender.ConnectAsync(["senders"]).WaitAsync(TimeSpan.FromSeconds(10));
        await receiver.ConnectAsync(["receivers"]).WaitAsync(TimeSpan.FromSeconds(10));

        var receivers = await sender.GetReceiversAsync();
        Assert.Equal(receiver.ClientId, Assert.Single(receivers).ClientId);

        await using var send = await sender.InitTransferAsync(receivers[0].ClientId, batchSize: 10).WaitAsync(TimeSpan.FromSeconds(10));
        await using var receive = await receiveHandle.Task.WaitAsync(TimeSpan.FromSeconds(10));

        var expected = Enumerable.Range(0, 50).Select(i => $"item-{i}").ToList();
        var consumer = Task.Run(async () =>
        {
            var items = new List<string>();
            await foreach (var item in receive.ReceiveAsync())
            {
                items.Add(item);
            }
            return items;
        });

        await send.SendAsync(expected).WaitAsync(TimeSpan.FromSeconds(10));
        await send.CompleteAsync().WaitAsync(TimeSpan.FromSeconds(10));

        Assert.Equal(expected, await consumer.WaitAsync(TimeSpan.FromSeconds(10)));
    }

    [Fact]
    public async Task A_Client_The_Hub_Refused_Stays_Disconnected_Until_It_Connects_Again()
    {
        using var host = CreateHost(services => services.AddDataHub().UseDevMode());
        await using var client = CreateClient(host.GetTestServer().CreateHandler(), "http://localhost");

        await Assert.ThrowsAsync<HubRequestFailedException>(() => client.ConnectAsync().WaitAsync(TimeSpan.FromSeconds(10)));

        // Past the first reopening delay (one second at most): a refused stream is not opened again
        // by itself, which would register the client behind its caller's back.
        await Task.Delay(TimeSpan.FromSeconds(1.5));
        Assert.False(client.Channel.IsOpen);
        await Assert.ThrowsAsync<InvalidOperationException>(() => client.IsRegisteredAsync());

        await client.ConnectAsync(["senders"]).WaitAsync(TimeSpan.FromSeconds(10));
        Assert.True(await client.IsRegisteredAsync());
    }

    [Theory]
    [InlineData("item-9")]   // the last batch: before the fix, CompleteAsync succeeded without it
    [InlineData("item-2")]   // the first batch
    public async Task A_Batch_That_Does_Not_Serialize_Fails_Both_Ends(string poison)
    {
        using var host = TestHubServerFactory.CreateHost();
        var handler = host.GetTestServer().CreateHandler();

        var inner = new TransportR.Serialization.MessagePack.MessagePackBatchSerializer<string>();
        await using var sender = CreateClient(handler, "http://localhost", serializer: new FailingOn(inner, poison));
        await using var receiver = CreateClient(handler, "http://localhost");

        var receiveHandle = new TaskCompletionSource<Receive<string>>(TaskCreationOptions.RunContinuationsAsynchronously);
        receiver.OnTransferStarted(receive => { receiveHandle.TrySetResult(receive); return Task.CompletedTask; });

        await sender.ConnectAsync();
        await receiver.ConnectAsync();

        await using var send = await sender.InitTransferAsync(receiver.ClientId, batchSize: 5);
        await using var receive = await receiveHandle.Task;

        var consumer = Task.Run(async () =>
        {
            await foreach (var _ in receive.ReceiveAsync())
            {
            }
        });

        // Whichever call meets the failure first reports it: SendAsync when the producer is still
        // adding, CompleteAsync otherwise.
        var sent = await Assert.ThrowsAsync<TransferFailedException>(async () =>
        {
            await send.SendAsync(Enumerable.Range(0, 10).Select(i => $"item-{i}"));
            await send.CompleteAsync();
        }).WaitAsync(TimeSpan.FromSeconds(10));
        Assert.Equal(TransferFailureCategory.UndecodableOrUnserializableBatch, sent.Category);
        var innerEx = Assert.IsType<InvalidOperationException>(sent.InnerException);
        Assert.Equal("Not serializable.", innerEx.Message);

        // Told by the Abort, not by a stall bound: well under the 60s default.
        var failure = await Assert.ThrowsAsync<TransferFailedException>(() => consumer.WaitAsync(TimeSpan.FromSeconds(10)));
        Assert.Contains("serialize", failure.Message);
        Assert.Equal(TransferFailureCategory.AbandonedByPeer, failure.Category);
    }

    private sealed class FailingOn(IBatchSerializer<string> inner, string poison) : IBatchSerializer<string>
    {
        public Task SerializeBatchAsync(Stream destination, List<string> batch, CancellationToken cancellationToken = default)
            => batch.Contains(poison) ? throw new InvalidOperationException("Not serializable.") : inner.SerializeBatchAsync(destination, batch, cancellationToken);

        public Task<List<string>?> DeserializeBatchAsync(Stream source, CancellationToken cancellationToken = default)
            => inner.DeserializeBatchAsync(source, cancellationToken);
    }

    private static IHost CreateHost(Action<IServiceCollection> addHub)
    {
        return new HostBuilder()
            .ConfigureWebHost(webBuilder =>
            {
                webBuilder
                    .UseTestServer()
                    .ConfigureServices(addHub)
                    .Configure(app =>
                    {
                        app.UseRouting();
                        app.UseEndpoints(endpoints => endpoints.MapDataHub(requireAuth: false));
                    });
            })
            .Start();
    }

    private static IHost CreateHostWithoutProgressMonitor()
    {
        // Deliberately omits the IHubProgressMonitor registration every other factory in this
        // project adds, to exercise AddDataHub()'s own default.
        return new HostBuilder()
            .ConfigureWebHost(webBuilder =>
            {
                webBuilder
                    .UseTestServer()
                    .ConfigureServices(services =>
                    {
                        services.AddLogging(logging => logging.AddConsole().SetMinimumLevel(LogLevel.Debug));

                        services.AddDataHub()
                                .UseDevMode(options =>
                                {
                                    options.AllowAnonymous = true;
                                    options.DefaultGroups = ["test"];
                                });
                    })
                    .Configure(app =>
                    {
                        app.UseRouting();
                        app.UseEndpoints(endpoints =>
                        {
                            endpoints.MapDataHub(requireAuth: false);
                        });
                    });
            })
            .Start();
    }

    [Fact]
    public async Task Abort_WhenReceiverReleasesEarly_MakesTheSenderFailFast()
    {
        using var host = TestHubServerFactory.CreateHost();
        var handler = host.GetTestServer().CreateHandler();

        // A window of one batch: SendAsync has nowhere to go once the first batch goes
        // unacknowledged, which is what "parked on the window" means here.
        await using var sender = CreateClient(handler, "http://localhost", o => o.MaxInFlightBatches = 1);
        await using var receiver = CreateClient(handler, "http://localhost");

        var receiveHandle = new TaskCompletionSource<Receive<string>>(TaskCreationOptions.RunContinuationsAsynchronously);
        receiver.OnTransferStarted(receive => { receiveHandle.TrySetResult(receive); return Task.CompletedTask; });

        await sender.ConnectAsync();
        await receiver.ConnectAsync();

        await using var send = await sender.InitTransferAsync(receiver.ClientId, batchSize: 1);
        var receive = await receiveHandle.Task;

        // Fills the window's only slot. Never acknowledged: the receiver gives up next, without
        // ever reading it.
        await send.SendAsync("item-1");
        await receive.DisposeAsync();

        var stopwatch = System.Diagnostics.Stopwatch.StartNew();
        await Assert.ThrowsAsync<TransferFailedException>(
            () => send.SendAsync("item-2").WaitAsync(TimeSpan.FromSeconds(5)));
        stopwatch.Stop();

        // Measured 60s on the code before Abort (CompleteStallTimeout). The 5s bound above only
        // keeps a regression from hanging the test; this is the actual claim.
        Assert.True(stopwatch.Elapsed < TimeSpan.FromSeconds(1),
            $"Expected the Abort to fail the send in under a second; took {stopwatch.Elapsed}.");
    }

    [Fact]
    public async Task Receiver_FailsFast_WhenTheSenderFailsOnItsStallBound()
    {
        using var host = TestHubServerFactory.CreateHost();
        var handler = host.GetTestServer().CreateHandler();

        // A window of one batch and a short bound: the sender gives up as soon as the receiver stops
        // acknowledging, which is what the bound is for.
        await using var sender = CreateClient(handler, "http://localhost", o =>
        {
            o.MaxInFlightBatches = 1;
            o.CompleteStallTimeout = TimeSpan.FromMilliseconds(500);
        });

        // A batch is acknowledged only once it lands in the receive buffer. With room for one item
        // and nobody consuming, the second batch is delivered but never acknowledged.
        await using var receiver = CreateClient(handler, "http://localhost", o => o.ReceiveBufferCapacity = BufferCapacity.Items(1));

        var receiveHandle = new TaskCompletionSource<Receive<string>>(TaskCreationOptions.RunContinuationsAsynchronously);
        receiver.OnTransferStarted(receive => { receiveHandle.TrySetResult(receive); return Task.CompletedTask; });

        await sender.ConnectAsync();
        await receiver.ConnectAsync();

        var send = await sender.InitTransferAsync(receiver.ClientId, batchSize: 1);
        var receive = await receiveHandle.Task;

        await send.SendAsync("item-1");
        await send.SendAsync("item-2");
        await Assert.ThrowsAsync<TransferFailedException>(
            () => send.SendAsync("item-3").WaitAsync(TimeSpan.FromSeconds(10)));
        await send.DisposeAsync();

        // The consumer only starts now, after the sender has failed, so the receiver has not yet
        // read past the batch it was parked on.
        var consumer = Task.Run(async () =>
        {
            await foreach (var _ in receive.ReceiveAsync())
            {
            }
            await receive.WaitForCompletionAsync();
        });

        var outcome = await Task.WhenAny(consumer, Task.Delay(TimeSpan.FromSeconds(10)));
        Assert.True(outcome == consumer,
            $"The receiver reached no outcome 10s after its sender failed (status: {receiver.GetTransfers().Single().Status}).");
        await Assert.ThrowsAsync<TransferFailedException>(() => consumer);

        await receive.DisposeAsync();
    }

    [Fact]
    public async Task Abort_WhenSenderReleasesMidFlight_MakesTheReceiverFailFast()
    {
        // On Kestrel: in memory the receiver's DisposeAsync below waited, in a fifth to a quarter of
        // repeated runs, on a stream request the hub had not let go of, and the run sat there until
        // the bridge's idle timeout. Over a socket the client ends its own request; 200 repeated runs
        // there never waited.
        await using var host = await TestHubServerFactory.StartLoopbackAsync();

        await using var sender = CreateClient(null, host.BaseUrl);
        await using var receiver = CreateClient(null, host.BaseUrl);

        var receiveHandle = new TaskCompletionSource<Receive<string>>(TaskCreationOptions.RunContinuationsAsynchronously);
        receiver.OnTransferStarted(receive => { receiveHandle.TrySetResult(receive); return Task.CompletedTask; });

        await sender.ConnectAsync();
        await receiver.ConnectAsync();

        var send = await sender.InitTransferAsync(receiver.ClientId, batchSize: 1);
        var receive = await receiveHandle.Task;

        var receiveTask = Task.Run(async () =>
        {
            var items = new List<string>();
            await foreach (var item in receive.ReceiveAsync())
            {
                items.Add(item);
            }
            return items;
        });

        // A couple of items make it through, then the sender walks away mid-stream without ever
        // calling CompleteAsync.
        await send.SendAsync("item-1");
        await send.SendAsync("item-2");
        await send.DisposeAsync();

        var stopwatch = System.Diagnostics.Stopwatch.StartNew();
        await Assert.ThrowsAsync<TransferFailedException>(() => receiveTask.WaitAsync(TimeSpan.FromSeconds(10)));
        stopwatch.Stop();

        // Measured over 150s on the code before Abort (the sender kept heartbeating, so the hub's
        // cleanup never judged the transfer inactive). The 10s bound above only keeps a regression
        // from hanging the test; this is the actual claim.
        Assert.True(stopwatch.Elapsed < TimeSpan.FromSeconds(1),
            $"Expected the Abort to fail the receive in under a second; took {stopwatch.Elapsed}.");

        await receive.DisposeAsync();
    }

    [Fact]
    public async Task Abort_WhileTheReceiverConsumerIsStuck_StillFailsTheReceiver()
    {
        await using var host = await TestHubServerFactory.StartLoopbackAsync();

        // Capped at 50 opens: a receiver that reopens in a loop would otherwise exhaust the
        // machine's ephemeral ports while this test reports it.
        var opens = new DataStreamOpenCounter(limit: 50);

        await using var sender = CreateClient(null, host.BaseUrl, o =>
        {
            o.MaxInFlightBatches = 1;
            o.CompleteStallTimeout = TimeSpan.FromSeconds(1);
        });
        await using var receiver = CreateClient(null, host.BaseUrl, o => o.ReceiveBufferCapacity = BufferCapacity.Items(1), networkHandler: opens);

        var receiveHandle = new TaskCompletionSource<Receive<string>>(TaskCreationOptions.RunContinuationsAsynchronously);
        receiver.OnTransferStarted(receive => { receiveHandle.TrySetResult(receive); return Task.CompletedTask; });

        await sender.ConnectAsync();
        await receiver.ConnectAsync();

        var send = await sender.InitTransferAsync(receiver.ClientId, batchSize: 1);
        await using var receive = await receiveHandle.Task;

        // Nobody enumerates yet. The receiver admits the first item and holds the second, so its read
        // loop parks with the rest of the data stream unread in its socket, and the third item
        // parks the sender on its window until it gives up.
        await send.SendAsync("item-1");
        await send.SendAsync("item-2");
        await Assert.ThrowsAsync<TransferFailedException>(
            () => send.SendAsync("item-3").WaitAsync(TimeSpan.FromSeconds(10)));

        // The Abort the sender wrote on giving up is in that socket, behind the item the reader never
        // took. Releasing the handle then cancels the sender's control read, which makes the hub cut
        // the receiver's control write, and the receiver restarts both of its streams.
        await send.DisposeAsync();

        var consumer = Task.Run(async () =>
        {
            await foreach (var _ in receive.ReceiveAsync()) { }
        });

        if (await Task.WhenAny(consumer, Task.Delay(TimeSpan.FromSeconds(5))) != consumer)
        {
            Assert.Fail($"The receiver was never told its sender gave up; it opened its data stream {opens.Opens} times.");
        }

        await Assert.ThrowsAsync<TransferFailedException>(() => consumer);
        Assert.True(opens.Opens < 10, $"The receiver opened its data stream {opens.Opens} times.");
    }

    [Fact]
    public async Task Abort_BehindMoreDataThanThePipeHolds_StillEndsTheReceiversTransfer()
    {
        await using var host = await TestHubServerFactory.StartLoopbackAsync();

        // Capped at 50 opens, as above: a receiver that reopens in a loop would exhaust the ports.
        var opens = new DataStreamOpenCounter(limit: 50);

        await using var sender = CreateClient(null, host.BaseUrl, o =>
        {
            o.MaxInFlightBatches = 4;
            o.CompleteStallTimeout = TimeSpan.FromSeconds(1);
        });
        await using var receiver = CreateClient(null, host.BaseUrl, o => o.ReceiveBufferCapacity = BufferCapacity.Items(1), networkHandler: opens);

        var receiveHandle = new TaskCompletionSource<Receive<string>>(TaskCreationOptions.RunContinuationsAsynchronously);
        receiver.OnTransferStarted(receive => { receiveHandle.TrySetResult(receive); return Task.CompletedTask; });

        await sender.ConnectAsync();
        await receiver.ConnectAsync();

        var send = await sender.InitTransferAsync(receiver.ClientId, batchSize: 1);
        await using var receive = await receiveHandle.Task;

        // Nobody enumerates. The receiver holds one item and stops reading; four batches of 4 MB are
        // then in flight. On the loopback this was measured on (macOS) that is more than the sockets
        // and the hub's buffers hold, so the Abort the sender writes on giving up stays queued behind
        // them and the sender asks the hub to end the transfer. A host with larger loopback buffers
        // may hold all of it: the Abort then gets through, and the receiver reopens its data stream
        // and fails on the hub's 404. The claim below is true of both.
        // Random, because the serializer compresses and a run of one character would take no room at all.
        var item = Convert.ToBase64String(System.Security.Cryptography.RandomNumberGenerator.GetBytes(3 * 1024 * 1024));
        var gaveUp = false;
        for (var i = 0; i < 100 && !gaveUp; i++)
        {
            try
            {
                await send.SendAsync(item).WaitAsync(TimeSpan.FromSeconds(30));
            }
            catch (TransferFailedException)
            {
                gaveUp = true;
            }
        }
        Assert.True(gaveUp, "The sender never gave up on its window.");

        await send.DisposeAsync();

        var verdict = receive.WaitForCompletionAsync();
        if (await Task.WhenAny(verdict, Task.Delay(TimeSpan.FromSeconds(8))) != verdict)
        {
            Assert.Fail($"The receiver was never told its sender gave up; it opened its data stream {opens.Opens} times.");
        }

        // The reason is not asserted: it is the hub's ("The hub ended the transfer…") on the path that
        // needed the request, and the 404's on the other, and which one runs is the host's buffers' doing.
        // The wording of the first is held where no pipe has to be filled: AbortRouteTests,
        // OutOfBandAbortTests, HubEndedSessionTests and HostTermination_SaysTheHubEndedIt_….
        await Assert.ThrowsAsync<TransferFailedException>(() => verdict);
    }

    [Fact]
    public async Task HostTermination_MakesBothEndsFailFast_SendAsyncIncluded()
    {
        using var host = TestHubServerFactory.CreateHost();
        var handler = host.GetTestServer().CreateHandler();

        // A window of one batch and a receive buffer of one item that nobody drains: the receiver
        // admits the first item and acknowledges it, then holds the acknowledgement of the second
        // until there is room, so the window stays full for as long as the test needs it to.
        await using var sender = CreateClient(handler, "http://localhost", o => o.MaxInFlightBatches = 1);
        await using var receiver = CreateClient(handler, "http://localhost", o => o.ReceiveBufferCapacity = BufferCapacity.Items(1));

        var receiveHandle = new TaskCompletionSource<Receive<string>>(TaskCreationOptions.RunContinuationsAsynchronously);
        receiver.OnTransferStarted(receive => { receiveHandle.TrySetResult(receive); return Task.CompletedTask; });

        await sender.ConnectAsync();
        await receiver.ConnectAsync();

        await using var send = await sender.InitTransferAsync(receiver.ClientId, batchSize: 1);
        var receive = await receiveHandle.Task;

        // SendAsync returns once the item is queued, not once anything has crossed. The second call
        // only returns once the first item has been acknowledged, which takes every stream of the
        // transfer being up: terminating earlier catches streams still opening, and a stream
        // parked at the hub waiting for its peer is not released at once.
        await send.SendAsync("item-1");
        await send.SendAsync("item-2").WaitAsync(TimeSpan.FromSeconds(10));

        // Nothing can acknowledge item-2 now, so this call is parked on the window. It has to be
        // parked before the termination: a call made after it races the notification, and the
        // outcome then depends on which side of the release it lands.
        var parked = send.SendAsync("item-3");
        await Task.Delay(100);
        Assert.False(parked.IsCompleted, "item-3 should be parked on a full window.");

        var terminator = host.Services.GetRequiredService<ITransferTerminator>();
        await terminator.TerminateAsync(send.TransferId);

        var sendStopwatch = System.Diagnostics.Stopwatch.StartNew();
        await Assert.ThrowsAsync<TransferFailedException>(() => parked.WaitAsync(TimeSpan.FromSeconds(5)));
        sendStopwatch.Stop();
        Assert.True(sendStopwatch.Elapsed < TimeSpan.FromSeconds(1),
            $"Expected termination to fail SendAsync in under a second; took {sendStopwatch.Elapsed}.");

        // Consuming earlier would make room, release the acknowledgement and unpark the call above.
        var receiveStopwatch = System.Diagnostics.Stopwatch.StartNew();
        await Assert.ThrowsAsync<TransferFailedException>(async () =>
        {
            await foreach (var _ in receive.ReceiveAsync())
            {
            }
            await receive.WaitForCompletionAsync();
        }).WaitAsync(TimeSpan.FromSeconds(5));
        receiveStopwatch.Stop();
        Assert.True(receiveStopwatch.Elapsed < TimeSpan.FromSeconds(1),
            $"Expected termination to fail the receive in under a second; took {receiveStopwatch.Elapsed}.");
    }

    [Fact]
    public async Task HostTermination_SaysTheHubEndedIt_AndNotThatTheHandleWasReleased()
    {
        using var host = TestHubServerFactory.CreateHost();
        var handler = host.GetTestServer().CreateHandler();

        // The same stuck pair as above: a window of one batch, and a receive buffer of one item nobody drains.
        await using var sender = CreateClient(handler, "http://localhost", o => o.MaxInFlightBatches = 1);
        await using var receiver = CreateClient(handler, "http://localhost", o => o.ReceiveBufferCapacity = BufferCapacity.Items(1));

        var receiveHandle = new TaskCompletionSource<Receive<string>>(TaskCreationOptions.RunContinuationsAsynchronously);
        receiver.OnTransferStarted(receive => { receiveHandle.TrySetResult(receive); return Task.CompletedTask; });

        await sender.ConnectAsync();
        await receiver.ConnectAsync();

        await using var send = await sender.InitTransferAsync(receiver.ClientId, batchSize: 1);
        var receive = await receiveHandle.Task;

        await send.SendAsync("item-1");
        await send.SendAsync("item-2").WaitAsync(TimeSpan.FromSeconds(10));
        var parked = send.SendAsync("item-3");
        await Task.Delay(100);
        Assert.False(parked.IsCompleted, "item-3 should be parked on a full window.");

        await host.Services.GetRequiredService<ITransferTerminator>().TerminateAsync(send.TransferId);

        // Neither end released anything: the hub ended the transfer, and each end is told so. A message
        // about a handle being released sends the reader looking for a disposal that never happened.
        var sendFailure = await Assert.ThrowsAsync<TransferFailedException>(() => parked.WaitAsync(TimeSpan.FromSeconds(5)));
        Assert.Contains("hub ended", sendFailure.Message);
        Assert.DoesNotContain("released", sendFailure.Message);
        Assert.Equal(TransferFailureCategory.EndedByHub, sendFailure.Category);

        // The enumeration does not end as a finished transfer's does: the consumer who only enumerates
        // would take a transfer cut short for a complete one.
        var enumerationFailure = await Assert.ThrowsAsync<TransferFailedException>(async () =>
        {
            await foreach (var _ in receive.ReceiveAsync()) { }
        }).WaitAsync(TimeSpan.FromSeconds(5));
        Assert.Contains("hub ended", enumerationFailure.Message);
        Assert.Equal(TransferFailureCategory.EndedByHub, enumerationFailure.Category);

        var waitFailure = await Assert.ThrowsAsync<TransferFailedException>(() => receive.WaitForCompletionAsync().WaitAsync(TimeSpan.FromSeconds(5)));
        Assert.Contains("hub ended", waitFailure.Message);
        Assert.DoesNotContain("released", waitFailure.Message);
        Assert.Equal(TransferFailureCategory.EndedByHub, waitFailure.Category);
    }

    [Fact]
    public async Task NormalCompletion_NeverReleasesTheSessionBeforeItsOutcome()
    {
        using var host = TestHubServerFactory.CreateHost();
        var handler = host.GetTestServer().CreateHandler();

        await using var sender = CreateClient(handler, "http://localhost");
        await using var receiver = CreateClient(handler, "http://localhost");

        var receiveHandle = new TaskCompletionSource<Receive<string>>(TaskCreationOptions.RunContinuationsAsynchronously);
        receiver.OnTransferStarted(receive => { receiveHandle.TrySetResult(receive); return Task.CompletedTask; });

        await sender.ConnectAsync();
        await receiver.ConnectAsync();

        await using var send = await sender.InitTransferAsync(receiver.ClientId, batchSize: 10);
        await using var receive = await receiveHandle.Task;

        var consumer = Task.Run(async () =>
        {
            var items = new List<string>();
            await foreach (var item in receive.ReceiveAsync())
            {
                items.Add(item);
            }
            await receive.WaitForCompletionAsync();
            return items;
        });

        var expected = Enumerable.Range(0, 20).Select(i => $"item-{i}").ToList();
        await send.SendAsync(expected);
        await send.CompleteAsync().WaitAsync(TimeSpan.FromSeconds(30));

        // A transfer that ends normally reaches Completed before either handle is disposed, so
        // DisposeAsync's OnReleased() finds nothing left to abandon - no Abort is ever queued.
        Assert.Equal(expected, await consumer.WaitAsync(TimeSpan.FromSeconds(30)));
    }

    [Fact]
    public async Task HostInitiatedTransfer_IsRefused_ByASenderWithNoHandler()
    {
        using var host = TestHubServerFactory.CreateHost();
        var handler = host.GetTestServer().CreateHandler();

        await using var sender = CreateClient(handler, "http://localhost");
        await using var receiver = CreateClient(handler, "http://localhost");
        receiver.OnTransferStarted(_ => Task.CompletedTask);

        await sender.ConnectAsync();
        await receiver.ConnectAsync();

        var initiator = host.Services.GetRequiredService<ITransferInitiator>();
        var ex = await Assert.ThrowsAsync<HubRequestFailedException>(
            () => initiator.InitTransferAsync(sender.ClientId, receiver.ClientId, handshakeTimeout: TimeSpan.FromSeconds(20)));

        Assert.Contains("refused", ex.Message, StringComparison.OrdinalIgnoreCase);
        Assert.Equal(HubRequestFailureCategory.TargetRefusedOrFailedToPrepare, ex.Category);

        // The sender refused before creating anything; the receiver was readied first and is told
        // to cancel, which releases its session.
        Assert.Empty(sender.GetTransfers());
        await AssertEventuallyEmptyAsync(receiver);
    }

    [Fact]
    public async Task ATransfer_IsRefused_ByAReceiverWithNoHandler()
    {
        using var host = TestHubServerFactory.CreateHost();
        var handler = host.GetTestServer().CreateHandler();

        await using var sender = CreateClient(handler, "http://localhost");
        await using var receiver = CreateClient(handler, "http://localhost");

        await sender.ConnectAsync();
        await receiver.ConnectAsync();

        var ex = await Assert.ThrowsAsync<HubRequestFailedException>(
            () => sender.InitTransferAsync(receiver.ClientId).WaitAsync(TimeSpan.FromSeconds(20)));

        Assert.Contains("refused", ex.Message, StringComparison.OrdinalIgnoreCase);
        Assert.Equal(HubRequestFailureCategory.TargetRefusedOrFailedToPrepare, ex.Category);
        Assert.Empty(receiver.GetTransfers());
        Assert.Empty(sender.GetTransfers());
    }

    [Fact]
    public async Task HostInitiatedTransfer_ReleasesTheSendersSession_WhenItsHandlerFails()
    {
        using var host = TestHubServerFactory.CreateHost();
        var handler = host.GetTestServer().CreateHandler();

        await using var sender = CreateClient(handler, "http://localhost");
        await using var receiver = CreateClient(handler, "http://localhost");
        sender.OnSendRequested(_ => throw new InvalidOperationException("no room for another transfer"));
        receiver.OnTransferStarted(_ => Task.CompletedTask);

        await sender.ConnectAsync();
        await receiver.ConnectAsync();

        var initiator = host.Services.GetRequiredService<ITransferInitiator>();
        await Assert.ThrowsAsync<HubRequestFailedException>(
            () => initiator.InitTransferAsync(sender.ClientId, receiver.ClientId, handshakeTimeout: TimeSpan.FromSeconds(20)));

        Assert.Empty(sender.GetTransfers());
        await AssertEventuallyEmptyAsync(receiver);
    }

    [Fact]
    public async Task HostInitiatedTransfer_DeliversEveryItem_WhenTheSendersHandlerSendsInItsBody()
    {
        using var host = TestHubServerFactory.CreateHost();
        var handler = host.GetTestServer().CreateHandler();
        await using var sender = CreateClient(handler, "http://localhost");
        await using var receiver = CreateClient(handler, "http://localhost");

        var expected = Enumerable.Range(0, 250).Select(i => $"item-{i}").ToList();
        var sent = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        sender.OnSendRequested(async send =>
        {
            await using (send)
            {
                await send.SendAsync(expected);
                await send.CompleteAsync();
            }
            sent.TrySetResult();
        });
        var receiveHandle = new TaskCompletionSource<Receive<string>>(TaskCreationOptions.RunContinuationsAsynchronously);
        receiver.OnTransferStarted(receive => { receiveHandle.TrySetResult(receive); return Task.CompletedTask; });
        await sender.ConnectAsync();
        await receiver.ConnectAsync();

        var initiator = host.Services.GetRequiredService<ITransferInitiator>();
        await initiator.InitTransferAsync(sender.ClientId, receiver.ClientId, handshakeTimeout: TimeSpan.FromSeconds(5))
            .WaitAsync(TimeSpan.FromSeconds(15));

        await using var receive = await receiveHandle.Task.WaitAsync(TimeSpan.FromSeconds(10));
        using var ceiling = new CancellationTokenSource(TimeSpan.FromSeconds(30));
        var items = new List<string>();
        await foreach (var item in receive.ReceiveAsync(ceiling.Token))
        {
            items.Add(item);
        }

        Assert.Equal(expected, items);
        await sent.Task.WaitAsync(TimeSpan.FromSeconds(10));
    }

    [Theory]
    [InlineData("throws")]
    [InlineData("faulted")]
    [InlineData("cancelled")]
    public async Task SenderInitiatedTransfer_IsRefused_WhenTheReceiversHandlerHasFailedByTheTimeItReturns(string how)
    {
        using var host = TestHubServerFactory.CreateHost();
        var handler = host.GetTestServer().CreateHandler();
        await using var sender = CreateClient(handler, "http://localhost", o => o.HandshakeTimeout = TimeSpan.FromSeconds(5));
        await using var receiver = CreateClient(handler, "http://localhost");
        receiver.OnTransferStarted(_ => how switch
        {
            "throws" => throw new InvalidOperationException("no room for another transfer"),
            "faulted" => Task.FromException(new InvalidOperationException("no room for another transfer")),
            _ => Task.FromCanceled(new CancellationToken(canceled: true)),
        });
        await sender.ConnectAsync();
        await receiver.ConnectAsync();

        var ex = await Assert.ThrowsAsync<HubRequestFailedException>(
            () => sender.InitTransferAsync(receiver.ClientId).WaitAsync(TimeSpan.FromSeconds(20)));
        Assert.Contains("failed to prepare", ex.Message, StringComparison.OrdinalIgnoreCase);
        Assert.Equal(HubRequestFailureCategory.TargetRefusedOrFailedToPrepare, ex.Category);
        Assert.Empty(receiver.GetTransfers());
    }

    [Fact]
    public async Task SenderInitiatedTransfer_FailsAtTheSender_WhenTheReceiversHandlerFailsAfterItReturned()
    {
        using var host = TestHubServerFactory.CreateHost();
        var handler = host.GetTestServer().CreateHandler();
        await using var sender = CreateClient(handler, "http://localhost", o => o.HandshakeTimeout = TimeSpan.FromSeconds(5));
        await using var receiver = CreateClient(handler, "http://localhost");

        var receiveHandle = new TaskCompletionSource<Receive<string>>(TaskCreationOptions.RunContinuationsAsynchronously);
        var fail = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        receiver.OnTransferStarted(async receive =>
        {
            receiveHandle.TrySetResult(receive);
            await fail.Task;
            throw new InvalidOperationException("the handler failed after it returned");
        });
        await sender.ConnectAsync();
        await receiver.ConnectAsync();

        await using var send = await sender.InitTransferAsync(receiver.ClientId).WaitAsync(TimeSpan.FromSeconds(20));
        var receive = await receiveHandle.Task.WaitAsync(TimeSpan.FromSeconds(10));
        await send.SendAsync("item-0");
        fail.SetResult();

        // The sender has not completed, so the receiver's session can only end by the release of its
        // handle; once it has, the sender cannot be acknowledged a completion.
        await Assert.ThrowsAsync<TransferFailedException>(() => receive.WaitForCompletionAsync().WaitAsync(TimeSpan.FromSeconds(10)));
        await Assert.ThrowsAsync<TransferFailedException>(() => send.CompleteAsync().WaitAsync(TimeSpan.FromSeconds(10)));
    }

    [Fact]
    public async Task HostInitiatedTransfer_FailsAtTheReceiver_WhenTheSendersHandlerFailsAfterItReturned()
    {
        using var host = TestHubServerFactory.CreateHost();
        var handler = host.GetTestServer().CreateHandler();
        await using var sender = CreateClient(handler, "http://localhost");
        await using var receiver = CreateClient(handler, "http://localhost");

        var fail = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        sender.OnSendRequested(async send =>
        {
            await send.SendAsync("item-0");
            await fail.Task;
            throw new InvalidOperationException("the handler failed after it returned");
        });
        var receiveHandle = new TaskCompletionSource<Receive<string>>(TaskCreationOptions.RunContinuationsAsynchronously);
        receiver.OnTransferStarted(receive => { receiveHandle.TrySetResult(receive); return Task.CompletedTask; });
        await sender.ConnectAsync();
        await receiver.ConnectAsync();

        var initiator = host.Services.GetRequiredService<ITransferInitiator>();
        await initiator.InitTransferAsync(sender.ClientId, receiver.ClientId, handshakeTimeout: TimeSpan.FromSeconds(5))
            .WaitAsync(TimeSpan.FromSeconds(15));
        await using var receive = await receiveHandle.Task.WaitAsync(TimeSpan.FromSeconds(10));
        fail.SetResult();

        // The handler never completed the transfer: the receiver's loop can end only on a failure.
        using var ceiling = new CancellationTokenSource(TimeSpan.FromSeconds(10));
        await Assert.ThrowsAsync<TransferFailedException>(async () =>
        {
            await foreach (var _ in receive.ReceiveAsync(ceiling.Token))
            {
            }
        });
    }

    [Fact]
    public async Task HostOnly_RefusesAClientThatLooksForReceiversOrOpensATransfer_ButNotTheHost()
    {
        using var host = TestHubServerFactory.CreateHost(services =>
            services.Configure<AccessOptions>(options => options.ClientsMayOpenTransfers = false));
        var handler = host.GetTestServer().CreateHandler();

        await using var sender = CreateClient(handler, "http://localhost");
        await using var receiver = CreateClient(handler, "http://localhost");

        var sendHandle = new TaskCompletionSource<Send<string>>(TaskCreationOptions.RunContinuationsAsynchronously);
        var receiveHandle = new TaskCompletionSource<Receive<string>>(TaskCreationOptions.RunContinuationsAsynchronously);
        sender.OnSendRequested(send => { sendHandle.TrySetResult(send); return Task.CompletedTask; });
        receiver.OnTransferStarted(receive => { receiveHandle.TrySetResult(receive); return Task.CompletedTask; });

        await sender.ConnectAsync();
        await receiver.ConnectAsync();

        // Refused, not served an empty list: a caller that finds nobody fails for another reason.
        Assert.Equal(HubRequestFailureCategory.Refused,
            (await Assert.ThrowsAsync<HubRequestFailedException>(() => sender.GetReceiversAsync())).Category);
        Assert.Equal(HubRequestFailureCategory.Refused,
            (await Assert.ThrowsAsync<HubRequestFailedException>(() => sender.InitTransferAsync(receiver.ClientId, batchSize: 10))).Category);
        Assert.Empty(receiver.GetTransfers());

        var initiator = host.Services.GetRequiredService<ITransferInitiator>();
        var transferId = await initiator.InitTransferAsync(sender.ClientId, receiver.ClientId, handshakeTimeout: TimeSpan.FromSeconds(20));

        await using var send = await sendHandle.Task;
        await using var receive = await receiveHandle.Task;
        Assert.Equal(transferId, send.TransferId);
        Assert.Equal(transferId, receive.TransferId);
    }

    [Fact]
    public async Task AClientAtItsCeilingOfOpenTransfers_IsRefusedBeforeAnythingIsWritten_ButNotTheHost()
    {
        var store = new SessionCountingStore();
        using var host = TestHubServerFactory.CreateHost(services =>
        {
            services.Replace(ServiceDescriptor.Singleton<IStateStore>(store));
            services.Configure<AccessOptions>(options => options.MaxOpenTransfersPerClient = 1);
        });
        var handler = host.GetTestServer().CreateHandler();

        await using var sender = CreateClient(handler, "http://localhost");
        await using var receiver = CreateClient(handler, "http://localhost");
        var hostSend = new TaskCompletionSource<Send<string>>(TaskCreationOptions.RunContinuationsAsynchronously);
        sender.OnSendRequested(send => { hostSend.TrySetResult(send); return Task.CompletedTask; });
        receiver.OnTransferStarted(_ => Task.CompletedTask);

        await sender.ConnectAsync();
        await receiver.ConnectAsync();

        await using var first = await sender.InitTransferAsync(receiver.ClientId, batchSize: 10);
        Assert.Equal(1, store.SessionsSaved);

        var limited = await Assert.ThrowsAsync<HubRequestFailedException>(() => sender.InitTransferAsync(receiver.ClientId, batchSize: 10));
        Assert.Equal(HubRequestFailureCategory.RateLimited, limited.Category);
        using (var refused = await RawHub.SendAsync(host, HttpMethod.Post, sender.ClientId, WireRoutes.TransfersSegment, token: null,
                   new InitTransferRequest(receiver.ClientId, 1000)))
        {
            Assert.Equal(HttpStatusCode.TooManyRequests, refused.StatusCode);
            Assert.NotNull(await refused.Content.ReadFromJsonAsync<HubError>(ControlPlane.Json));
        }

        Assert.Equal(1, store.SessionsSaved);

        // The host's transfer is neither held to the client's ceiling nor counted against it.
        var initiator = host.Services.GetRequiredService<ITransferInitiator>();
        await initiator.InitTransferAsync(sender.ClientId, receiver.ClientId, handshakeTimeout: TimeSpan.FromSeconds(20));
        await using var hostOpened = await hostSend.Task;

        Assert.Equal(1, await store.CountTransfersOpenedByAsync(sender.ClientId));
    }

    [Fact]
    public async Task AClientsHandshakePastItsCeiling_IsRefusedAtOnce_WhileItsOthersWaitOnTheReceiver()
    {
        const int ceiling = 2;
        using var host = TestHubServerFactory.CreateHost(services =>
            services.Configure<AccessOptions>(options => options.MaxHandshakesPerClient = ceiling));
        var senderId = Guid.NewGuid();
        var receiverId = Guid.NewGuid();

        // A receiver that never answers holds each handshake for its whole timeout.
        await using var senderStream = await RawHub.OpenAsync(host, senderId, token: null);
        await using var receiverStream = await RawHub.OpenAsync(host, receiverId, token: null);
        var transfers = host.Services.GetRequiredService<ITransferManager>();

        var waiting = Enumerable.Range(0, ceiling).Select(_ => OpenRawTransferAsync(host, senderId, receiverId, timeoutMs: 3000)).ToList();
        var deadline = DateTime.UtcNow.AddSeconds(10);
        while (transfers.GetAllParticipants().Count < ceiling && DateTime.UtcNow < deadline)
        {
            await Task.Delay(20);
        }

        Assert.Equal(ceiling, transfers.GetAllParticipants().Count);

        using (var refused = await OpenRawTransferAsync(host, senderId, receiverId, timeoutMs: 3000))
        {
            Assert.Equal(HttpStatusCode.TooManyRequests, refused.StatusCode);
            Assert.All(waiting, handshake => Assert.False(handshake.IsCompleted, "the refusal waited for a handshake to end"));
        }

        // Each place is given back when its handshake ends, here by its timeout.
        foreach (var handshake in waiting)
        {
            using var timedOut = await handshake;
            Assert.Equal(HttpStatusCode.Conflict, timedOut.StatusCode);
        }

        using var after = await OpenRawTransferAsync(host, senderId, receiverId, timeoutMs: 0);
        Assert.Equal(HttpStatusCode.Conflict, after.StatusCode);
    }

    private static Task<HttpResponseMessage> OpenRawTransferAsync(IHost host, Guid senderId, Guid receiverId, int timeoutMs) =>
        RawHub.SendAsync(host, HttpMethod.Post, senderId, WireRoutes.TransfersSegment, token: null,
            new InitTransferRequest(receiverId, timeoutMs)).WaitAsync(TimeSpan.FromSeconds(30));

    private static async Task AssertEventuallyEmptyAsync(TransportRClient<string> client)
    {
        // CancelTransfer is sent without waiting for the client to act on it.
        var deadline = DateTime.UtcNow.AddSeconds(10);
        while (client.GetTransfers().Count > 0 && DateTime.UtcNow < deadline)
        {
            await Task.Delay(50);
        }

        Assert.Empty(client.GetTransfers());
    }

    [Fact]
    public async Task GetReceivers_ShouldReportDisconnection_WithoutHidingTheClient()
    {
        // 1. Start Server
        using var host = TestHubServerFactory.CreateHost();
        var server = host.GetTestServer();
        var handler = server.CreateHandler();

        await using var sender = CreateClient(handler, "http://localhost");
        var receiver = CreateClient(handler, "http://localhost");

        await sender.ConnectAsync();
        await receiver.ConnectAsync();
        await Task.Delay(500);

        // 2. While connected, the receiver carries no disconnection marker.
        var whileUp = await sender.GetReceiversAsync();
        var liveEntry = Assert.Single(whileUp, c => c.ClientId == receiver.ClientId);
        Assert.Null(liveEntry.DisconnectedAtUtc);

        // 3. Drop the receiver's control connection.
        var receiverId = receiver.ClientId;
        await receiver.DisposeAsync();
        await Task.Delay(500);

        // 4. The registration is still returned - deleting it would break a transfer that was
        //    about to resume - but it now says when the connection went away.
        var afterDrop = await sender.GetReceiversAsync();
        var staleEntry = Assert.Single(afterDrop, c => c.ClientId == receiverId);
        Assert.NotNull(staleEntry.DisconnectedAtUtc);
    }

    [Fact]
    public async Task InitTransfer_AgainstStaleRegistration_ShouldFailWithAnActionableMessage()
    {
        // 1. Start Server
        using var host = TestHubServerFactory.CreateHost();
        var server = host.GetTestServer();
        var handler = server.CreateHandler();

        await using var sender = CreateClient(handler, "http://localhost");
        var receiver = CreateClient(handler, "http://localhost");

        await sender.ConnectAsync();
        await receiver.ConnectAsync();
        await Task.Delay(500);

        var receiverId = receiver.ClientId;
        await receiver.DisposeAsync();
        await Task.Delay(500);

        // 2. The registration outlived the stream, so the handshake asks a client whose stream the
        //    hub no longer holds. Left untranslated, that failure would tell the caller nothing.
        var ex = await Assert.ThrowsAsync<HubRequestFailedException>(
            () => sender.InitTransferAsync(receiverId, batchSize: 100));

        Assert.Contains("not reachable", ex.Message, StringComparison.OrdinalIgnoreCase);
        Assert.Equal(HubRequestFailureCategory.Refused, ex.Category);
    }

    [Fact]
    public async Task SenderInitiatedTransfer_WhoseReceiverAnswersPastTheHandshakeTimeout_FailsAsTimedOut()
    {
        using var host = TestHubServerFactory.CreateHost();
        var handler = host.GetTestServer().CreateHandler();
        await using var sender = CreateClient(handler, "http://localhost", o => o.HandshakeTimeout = TimeSpan.FromMilliseconds(300));
        await using var receiver = CreateClient(handler, "http://localhost");

        // The client answers the hub once the handler returns: blocking before the return is what
        // holds the answer past the hub's deadline, well inside the client's own.
        using var answer = new ManualResetEventSlim();
        receiver.OnTransferStarted(_ => { answer.Wait(TimeSpan.FromSeconds(10)); return Task.CompletedTask; });
        await sender.ConnectAsync();
        await receiver.ConnectAsync();

        try
        {
            var timedOut = await Assert.ThrowsAsync<HubRequestFailedException>(
                () => sender.InitTransferAsync(receiver.ClientId).WaitAsync(TimeSpan.FromSeconds(10)));
            Assert.Equal(HubRequestFailureCategory.HandshakeTimedOut, timedOut.Category);
            Assert.Contains("timed out", timedOut.Message);
        }
        finally
        {
            answer.Set();
        }
    }

    [Fact]
    public async Task SenderInitiatedTransfer_EndedDuringItsHandshake_FailsAsEndedDuringHandshake()
    {
        using var host = TestHubServerFactory.CreateHost();
        var handler = host.GetTestServer().CreateHandler();
        await using var sender = CreateClient(handler, "http://localhost");
        await using var receiver = CreateClient(handler, "http://localhost");

        var started = new TaskCompletionSource<Receive<string>>(TaskCreationOptions.RunContinuationsAsynchronously);
        using var answer = new ManualResetEventSlim();
        receiver.OnTransferStarted(receive => { started.TrySetResult(receive); answer.Wait(TimeSpan.FromSeconds(10)); return Task.CompletedTask; });
        await sender.ConnectAsync();
        await receiver.ConnectAsync();

        var init = sender.InitTransferAsync(receiver.ClientId);
        await using var receive = await started.Task.WaitAsync(TimeSpan.FromSeconds(10));
        await host.Services.GetRequiredService<ITransferTerminator>().TerminateAsync(receive.TransferId);
        answer.Set();

        var ended = await Assert.ThrowsAsync<HubRequestFailedException>(() => init.WaitAsync(TimeSpan.FromSeconds(10)));
        Assert.Equal(HubRequestFailureCategory.EndedDuringHandshake, ended.Category);
        Assert.Equal("The transfer was ended before its handshake completed.", ended.Message);
    }

    [Theory]
    [InlineData(421, "null", HubRequestFailureCategory.Other)]
    [InlineData(200, "null", HubRequestFailureCategory.Other)]
    [InlineData(421, """{"cookieName":"instance","token":"elsewhere"}""", HubRequestFailureCategory.Refused)]
    public async Task InitTransfer_AnsweredWithNothingToGoOn_FailsWithItsCategory(int status, string body, HubRequestFailureCategory category)
    {
        // A redirect that names no instance, an acceptance that names no transfer, and a redirect that
        // reaches an instance that redirects again: no instance reached holds the target.
        using var host = TestHubServerFactory.CreateHost();
        await using var sender = CreateClient(
            new AnsweredTransferRequests(host.GetTestServer().CreateHandler(), (HttpStatusCode)status, body), "http://localhost");
        await sender.ConnectAsync();

        var failure = await Assert.ThrowsAsync<HubRequestFailedException>(
            () => sender.InitTransferAsync(Guid.NewGuid()).WaitAsync(TimeSpan.FromSeconds(10)));

        Assert.Equal(category, failure.Category);
    }

    [Fact]
    public async Task InitTransfer_Fails_WhenTheHubNeverAnswersTheRequest()
    {
        using var host = TestHubServerFactory.CreateHost();
        var server = host.GetTestServer();

        // The request leaves and nothing comes back: a cut that closes no connection, which the
        // client's HttpClient (no timeout, it carries the data streams too) never ends by itself.
        var handshakeTimeout = TimeSpan.FromMilliseconds(200);
        await using var sender = CreateClient(
            new SilentTransferRequests(server.CreateHandler()), "http://localhost", o => o.HandshakeTimeout = handshakeTimeout);
        await using var receiver = CreateClient(server.CreateHandler(), "http://localhost");
        receiver.OnTransferStarted(_ => Task.CompletedTask);

        await sender.ConnectAsync();
        await receiver.ConnectAsync();

        var stopwatch = System.Diagnostics.Stopwatch.StartNew();

        // The 20s keeps a call that never returns from hanging the run; the claim is the bound below.
        var timedOut = await Assert.ThrowsAsync<HubRequestFailedException>(
            () => sender.InitTransferAsync(receiver.ClientId, batchSize: 10).WaitAsync(TimeSpan.FromSeconds(20)));
        stopwatch.Stop();
        Assert.Equal(HubRequestFailureCategory.HandshakeTimedOut, timedOut.Category);

        // The call ends at the handshake timeout it announces plus a margin of 10s: no sooner than the
        // hub's own window, which a refusal would, and no later than that bound plus the slack of a
        // loaded machine.
        Assert.InRange(stopwatch.Elapsed, handshakeTimeout, TimeSpan.FromSeconds(10) + handshakeTimeout + TimeSpan.FromSeconds(5));
    }

    [Fact]
    public async Task Heartbeat_ReportsWhetherTheHubStillKnowsTheConnection()
    {
        using var host = TestHubServerFactory.CreateHost();
        var clientId = Guid.NewGuid();

        // A raw stream: this exercises the hub's route, not the client that drives it.
        await using var stream = await RawHub.OpenAsync(host, clientId, token: null, "senders");
        var presence = $"{WireRoutes.PresenceSegment}/{stream.ConnectionId}";

        // Registered: the hub knows this stream.
        using (var known = await RawHub.SendAsync(host, HttpMethod.Post, clientId, presence, token: null))
        {
            Assert.Equal(HttpStatusCode.NoContent, known.StatusCode);
        }

        // Drop the registration the way an expiry would - the stream stays up.
        var store = host.Services.GetRequiredService<IStateStore>();
        await store.DeleteClientAsync(clientId);

        // Connected but unknown: the client must know to register again.
        using var unknown = await RawHub.SendAsync(host, HttpMethod.Post, clientId, presence, token: null);
        Assert.Equal(HttpStatusCode.NotFound, unknown.StatusCode);
    }

    [Fact]
    public async Task IsRegistered_CarriesTheHeartbeatsAnswer_AndIsAnInvalidOperationOnceDisconnected()
    {
        using var host = TestHubServerFactory.CreateHost();
        await using var client = CreateClient(host.GetTestServer().CreateHandler(), "http://localhost");
        var store = host.Services.GetRequiredService<IStateStore>();

        await Assert.ThrowsAsync<InvalidOperationException>(() => client.IsRegisteredAsync());

        await client.ConnectAsync();
        Assert.True(await client.IsRegisteredAsync());

        await store.DeleteClientAsync(client.ClientId);
        Assert.False(await client.IsRegisteredAsync());

        await client.DisconnectAsync();
        await Assert.ThrowsAsync<InvalidOperationException>(() => client.IsRegisteredAsync());
    }

    [Fact]
    public async Task PresenceHeartbeat_ReRegistersAfterTheRegistrationIsLost()
    {
        // 1. Start Server. A short presence interval so the test does not wait a minute.
        using var host = TestHubServerFactory.CreateHost();
        var server = host.GetTestServer();
        var handler = server.CreateHandler();

        await using var sender = CreateClient(handler, "http://localhost");
        await using var receiver = CreateClient(
            handler, "http://localhost", o => o.PresenceHeartbeatInterval = TimeSpan.FromSeconds(1));

        await sender.ConnectAsync();
        await receiver.ConnectAsync();
        await Task.Delay(500);

        Assert.Contains(await sender.GetReceiversAsync(), c => c.ClientId == receiver.ClientId);

        // 2. Lose the receiver's registration while it stays connected - a hub restart, or an
        //    eviction past the grace period.
        var store = host.Services.GetRequiredService<IStateStore>();
        await store.DeleteClientAsync(receiver.ClientId);
        Assert.DoesNotContain(await sender.GetReceiversAsync(), c => c.ClientId == receiver.ClientId);

        // 3. The presence heartbeat notices and registers again, with no transfer in flight and
        //    nothing else prompting it.
        var deadline = DateTime.UtcNow.AddSeconds(10);
        List<ClientInfo> receivers;
        do
        {
            await Task.Delay(200);
            receivers = await sender.GetReceiversAsync();
        }
        while (!receivers.Any(c => c.ClientId == receiver.ClientId) && DateTime.UtcNow < deadline);

        Assert.Contains(receivers, c => c.ClientId == receiver.ClientId);
    }

    [Fact]
    public async Task A_Batch_That_Does_Not_Decode_Fails_Both_Ends_Instead_Of_Being_Resent()
    {
        using var host = TestHubServerFactory.CreateHost();
        var handler = host.GetTestServer().CreateHandler();

        // Compressed on one end, plain on the other: every batch is intact on the wire and none
        // decodes, so a resend after a reconnection would decode no better.
        await using var sender = CreateClient(handler, "http://localhost",
            serializer: new JsonBatchSerializer<string>(compress: true));
        await using var receiver = CreateClient(handler, "http://localhost",
            serializer: new JsonBatchSerializer<string>(compress: false));

        var receiveHandle = new TaskCompletionSource<Receive<string>>(TaskCreationOptions.RunContinuationsAsynchronously);
        receiver.OnTransferStarted(receive => { receiveHandle.TrySetResult(receive); return Task.CompletedTask; });

        await sender.ConnectAsync();
        await receiver.ConnectAsync();

        await using var send = await sender.InitTransferAsync(receiver.ClientId, batchSize: 5);
        await using var receive = await receiveHandle.Task;

        var consumer = Task.Run(async () =>
        {
            var count = 0;
            await foreach (var _ in receive.ReceiveAsync())
            {
                count++;
            }
            return count;
        });

        await send.SendAsync(Enumerable.Range(0, 10).Select(i => $"item-{i}"));

        // Before the decode failure was made fatal, the receiver reconnected on it forever and this
        // wait timed out.
        await Assert.ThrowsAsync<TransferFailedException>(() => consumer.WaitAsync(TimeSpan.FromSeconds(10)));

        // Told by the receiver's Abort, well inside the sender's 60s stall bound, which is all it
        // had before.
        var failure = await Assert.ThrowsAsync<TransferFailedException>(() => send.CompleteAsync().WaitAsync(TimeSpan.FromSeconds(10)));
        Assert.Contains("decode", failure.Message);
        Assert.Equal(TransferFailureCategory.AbandonedByPeer, failure.Category);
    }

    [Fact]
    public async Task InitTransferAsync_CancelledByCaller_ThrowsOperationCanceledException()
    {
        using var host = TestHubServerFactory.CreateHost();
        var server = host.GetTestServer();
        await using var sender = CreateClient(new SilentTransferRequests(server.CreateHandler()), "http://localhost");
        await sender.ConnectAsync();

        using var cts = new CancellationTokenSource(TimeSpan.FromMilliseconds(100));
        await Assert.ThrowsAnyAsync<OperationCanceledException>(
            () => sender.InitTransferAsync(Guid.NewGuid(), cancellationToken: cts.Token).WaitAsync(TimeSpan.FromSeconds(5)));
    }

    [Fact]
    public async Task SenderInitiatedTransfer_ExposesPeerIds_OnHandlesAndTransferInfo()
    {
        using var host = TestHubServerFactory.CreateHost();
        var handler = host.GetTestServer().CreateHandler();
        await using var sender = CreateClient(handler, "http://localhost");
        await using var receiver = CreateClient(handler, "http://localhost");

        var receiveHandle = new TaskCompletionSource<Receive<string>>(TaskCreationOptions.RunContinuationsAsynchronously);
        receiver.OnTransferStarted(receive => { receiveHandle.TrySetResult(receive); return Task.CompletedTask; });

        await sender.ConnectAsync();
        await receiver.ConnectAsync();

        await using var send = await sender.InitTransferAsync(receiver.ClientId, batchSize: 10);
        await using var receive = await receiveHandle.Task.WaitAsync(TimeSpan.FromSeconds(10));

        Assert.Equal(receiver.ClientId, send.ReceiverId);
        Assert.Equal(sender.ClientId, receive.SenderId);
        Assert.Equal(receiver.ClientId, Assert.Single(sender.GetTransfers()).PeerId);
        Assert.Equal(sender.ClientId, Assert.Single(receiver.GetTransfers()).PeerId);
    }

    [Fact]
    public async Task HostInitiatedTransfer_ExposesPeerIds_OnHandlesAndTransferInfo()
    {
        using var host = TestHubServerFactory.CreateHost();
        var handler = host.GetTestServer().CreateHandler();
        await using var sender = CreateClient(handler, "http://localhost");
        await using var receiver = CreateClient(handler, "http://localhost");

        var sendHandle = new TaskCompletionSource<Send<string>>(TaskCreationOptions.RunContinuationsAsynchronously);
        var receiveHandle = new TaskCompletionSource<Receive<string>>(TaskCreationOptions.RunContinuationsAsynchronously);
        sender.OnSendRequested(send => { sendHandle.TrySetResult(send); return Task.CompletedTask; });
        receiver.OnTransferStarted(receive => { receiveHandle.TrySetResult(receive); return Task.CompletedTask; });

        await sender.ConnectAsync();
        await receiver.ConnectAsync();

        var initiator = host.Services.GetRequiredService<ITransferInitiator>();
        await initiator.InitTransferAsync(sender.ClientId, receiver.ClientId, TimeSpan.FromSeconds(10));

        await using var send = await sendHandle.Task.WaitAsync(TimeSpan.FromSeconds(10));
        await using var receive = await receiveHandle.Task.WaitAsync(TimeSpan.FromSeconds(10));

        Assert.Equal(receiver.ClientId, send.ReceiverId);
        Assert.Equal(sender.ClientId, receive.SenderId);
        Assert.Equal(receiver.ClientId, Assert.Single(sender.GetTransfers()).PeerId);
        Assert.Equal(sender.ClientId, Assert.Single(receiver.GetTransfers()).PeerId);
    }

    /// <param name="handler">The <c>TestServer</c> handler, or null to go over the network.</param>
    /// <param name="networkHandler">What carries the data streams over the network; the default socket handler if null.</param>
    private TransportRClient<string> CreateClient(
        HttpMessageHandler? handler, string url, Action<ClientOptions>? configure = null,
        HttpMessageHandler? networkHandler = null, IBatchSerializer<string>? serializer = null,
        ILogger? logger = null)
    {
        // These transfers run on segments; a WebSocket has its own, in WebSocketTransferTests.
        var options = new ClientOptions { WriteTransportPolicy = TransportR.Client.WriteTransportPolicy.SegmentsOnly };
        configure?.Invoke(options);
        logger ??= NullLogger.Instance; // Can use XunitLogger if needed

        var registry = new SessionRegistry<ClientSession<string>>(logger);
        serializer ??= new TransportR.Serialization.MessagePack.MessagePackBatchSerializer<string>();
        var httpClient = handler != null
            ? new HttpClient(handler) { BaseAddress = new Uri(url), Timeout = Timeout.InfiniteTimeSpan }
            : new HttpClient(networkHandler ?? new SocketsHttpHandler { UseCookies = false }) { BaseAddress = new Uri(url), Timeout = Timeout.InfiniteTimeSpan };
        var channel = new ControlChannel(url, Guid.NewGuid(), httpClient, options, logger);

        return new TransportRClient<string>(
            channel,
            registry,
            serializer,
            logger,
            defaultBatchSize: 100,
            options,
            url + WireRoutes.StreamBase,
            httpClient
        );
    }

    /// <summary>
    /// Counts the data streams a client opens and, past <paramref name="limit"/>, parks any further
    /// one until it is cancelled.
    /// </summary>
    private sealed class DataStreamOpenCounter(int limit) : DelegatingHandler(new SocketsHttpHandler())
    {
        private int _opens;

        public int Opens => Volatile.Read(ref _opens);

        protected override async Task<HttpResponseMessage> SendAsync(HttpRequestMessage request, CancellationToken cancellationToken)
        {
            var isDataRead = request.Method == HttpMethod.Get
                && request.Headers.TryGetValues("X-Connection-Type", out var types)
                && types.Contains(ConnectionType.Data.ToString());

            if (isDataRead && Interlocked.Increment(ref _opens) > limit)
            {
                await Task.Delay(Timeout.Infinite, cancellationToken);
            }

            return await base.SendAsync(request, cancellationToken);
        }
    }

    /// <summary>
    /// Holds every <c>POST …/transfers</c> without an answer until it is cancelled, and passes the rest
    /// through.
    /// </summary>
    /// <summary>Answers every transfer request itself, with <paramref name="status"/> and a JSON <paramref name="body"/>.</summary>
    private sealed class AnsweredTransferRequests(HttpMessageHandler inner, HttpStatusCode status, string body) : DelegatingHandler(inner)
    {
        protected override Task<HttpResponseMessage> SendAsync(HttpRequestMessage request, CancellationToken cancellationToken)
        {
            if (request.Method == HttpMethod.Post
                && request.RequestUri!.AbsolutePath.EndsWith("/" + WireRoutes.TransfersSegment, StringComparison.Ordinal))
            {
                return Task.FromResult(new HttpResponseMessage(status)
                {
                    Content = new StringContent(body, System.Text.Encoding.UTF8, "application/json")
                });
            }

            return base.SendAsync(request, cancellationToken);
        }
    }

    private sealed class SilentTransferRequests(HttpMessageHandler inner) : DelegatingHandler(inner)
    {
        protected override async Task<HttpResponseMessage> SendAsync(HttpRequestMessage request, CancellationToken cancellationToken)
        {
            if (request.Method == HttpMethod.Post
                && request.RequestUri!.AbsolutePath.EndsWith("/" + WireRoutes.TransfersSegment, StringComparison.Ordinal))
            {
                await Task.Delay(Timeout.Infinite, cancellationToken);
            }

            return await base.SendAsync(request, cancellationToken);
        }
    }

    [Theory]
    [InlineData(0)]
    [InlineData(-1)]
    public async Task InitTransferAsync_WithNonPositiveBatchSize_ThrowsBeforeContactingHub(int batchSize)
    {
        using var host = TestHubServerFactory.CreateHost();
        var handler = host.GetTestServer().CreateHandler();
        await using var sender = CreateClient(handler, "http://localhost");
        await using var receiver = CreateClient(handler, "http://localhost");
        await sender.ConnectAsync();
        await receiver.ConnectAsync();

        await Assert.ThrowsAsync<ArgumentOutOfRangeException>(() => sender.InitTransferAsync(receiver.ClientId, batchSize: batchSize));

        Assert.Empty(host.Services.GetRequiredService<ITransferManager>().GetAllParticipants());
        Assert.Empty(sender.GetTransfers());
    }

    [Fact]
    public async Task A_Batch_That_Does_Not_Deserialize_Exposes_Public_InnerException_On_Receiver()
    {
        using var host = TestHubServerFactory.CreateHost();
        var handler = host.GetTestServer().CreateHandler();

        await using var sender = CreateClient(handler, "http://localhost");
        await using var receiver = CreateClient(handler, "http://localhost", serializer: new ThrowingDeserializer());

        var receiveHandle = new TaskCompletionSource<Receive<string>>(TaskCreationOptions.RunContinuationsAsynchronously);
        receiver.OnTransferStarted(receive => { receiveHandle.TrySetResult(receive); return Task.CompletedTask; });

        await sender.ConnectAsync();
        await receiver.ConnectAsync();

        await using var send = await sender.InitTransferAsync(receiver.ClientId, batchSize: 1);
        await using var receive = await receiveHandle.Task.WaitAsync(TimeSpan.FromSeconds(10));

        await send.SendAsync("hello");

        var failure = await Assert.ThrowsAsync<TransferFailedException>(async () =>
        {
            await foreach (var _ in receive.ReceiveAsync())
            {
            }
        }).WaitAsync(TimeSpan.FromSeconds(10));

        Assert.Equal(TransferFailureCategory.UndecodableOrUnserializableBatch, failure.Category);
        var innerEx = Assert.IsType<FormatException>(failure.InnerException);
        Assert.Equal("Bad wire payload.", innerEx.Message);
    }

    private sealed class ThrowingDeserializer : IBatchSerializer<string>
    {
        public Task SerializeBatchAsync(Stream destination, List<string> batch, CancellationToken cancellationToken = default)
            => Task.CompletedTask;

        public Task<List<string>?> DeserializeBatchAsync(Stream source, CancellationToken cancellationToken = default)
            => throw new FormatException("Bad wire payload.");
    }

    [Fact]
    public async Task OnTransferStarted_WithoutAwaitUsing_LogsWarning_WhenSessionHasEnded_AndDoesNotWarn_OnHandoff()
    {
        using var host = TestHubServerFactory.CreateHost();
        var handler = host.GetTestServer().CreateHandler();

        var handoffLogs = new LogRecorder();
        var leakyLogs = new LogRecorder();

        await using var sender = CreateClient(handler, "http://localhost");
        await using var handoffReceiver = CreateClient(handler, "http://localhost", logger: handoffLogs.Factory.CreateLogger("handoff"));
        await using var leakyReceiver = CreateClient(handler, "http://localhost", logger: leakyLogs.Factory.CreateLogger("leaky"));

        var handoffHandle = new TaskCompletionSource<Receive<string>>(TaskCreationOptions.RunContinuationsAsynchronously);
        handoffReceiver.OnTransferStarted(receive =>
        {
            handoffHandle.TrySetResult(receive);
            return Task.CompletedTask;
        });

        var leakyDone = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        leakyReceiver.OnTransferStarted(async receive =>
        {
            await foreach (var _ in receive.ReceiveAsync())
            {
            }
            leakyDone.TrySetResult();
        });

        await sender.ConnectAsync();
        await handoffReceiver.ConnectAsync();
        await leakyReceiver.ConnectAsync();

        await using (var send = await sender.InitTransferAsync(handoffReceiver.ClientId, batchSize: 1))
        {
            await using var receive = await handoffHandle.Task.WaitAsync(TimeSpan.FromSeconds(10));
            await send.SendAsync("ok");
            await send.CompleteAsync().WaitAsync(TimeSpan.FromSeconds(10));
            await foreach (var _ in receive.ReceiveAsync()) { }
        }

        Assert.False(handoffLogs.Has(LogLevel.Warning, "without disposing its handle"));

        await using (var send = await sender.InitTransferAsync(leakyReceiver.ClientId, batchSize: 1))
        {
            await send.SendAsync("ok");
            await send.CompleteAsync().WaitAsync(TimeSpan.FromSeconds(10));
        }

        await leakyDone.Task.WaitAsync(TimeSpan.FromSeconds(10));
        var warningDeadline = DateTime.UtcNow.AddSeconds(5);
        while (!leakyLogs.Has(LogLevel.Warning, "without disposing its handle") && DateTime.UtcNow < warningDeadline)
        {
            await Task.Delay(10);
        }

        Assert.True(leakyLogs.Has(LogLevel.Warning, "without disposing its handle"));
        Assert.NotEmpty(leakyReceiver.GetTransfers());
    }

    [Fact]
    public async Task OnTransferStarted_And_OnSendRequested_WithDisposeWhenCompleted_ReleaseHandlesAutomatically()
    {
        using var host = TestHubServerFactory.CreateHost();
        var handler = host.GetTestServer().CreateHandler();

        await using var sender = CreateClient(handler, "http://localhost");
        await using var receiver = CreateClient(handler, "http://localhost");

        var sentDone = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var receivedItems = new List<string>();
        var receivedDone = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);

        sender.OnSendRequested(async send =>
        {
            await send.SendAsync(["one", "two"]);
            await send.CompleteAsync();
            sentDone.TrySetResult();
        }, disposeWhenCompleted: true);

        receiver.OnTransferStarted(async receive =>
        {
            await foreach (var item in receive.ReceiveAsync())
            {
                receivedItems.Add(item);
            }
            receivedDone.TrySetResult();
        }, disposeWhenCompleted: true);

        await sender.ConnectAsync();
        await receiver.ConnectAsync();

        var initiator = host.Services.GetRequiredService<ITransferInitiator>();
        await initiator.InitTransferAsync(sender.ClientId, receiver.ClientId, TimeSpan.FromSeconds(10));

        await sentDone.Task.WaitAsync(TimeSpan.FromSeconds(10));
        await receivedDone.Task.WaitAsync(TimeSpan.FromSeconds(10));

        var deadline = DateTime.UtcNow.AddSeconds(5);
        while ((sender.GetTransfers().Count > 0 || receiver.GetTransfers().Count > 0) && DateTime.UtcNow < deadline)
        {
            await Task.Delay(10);
        }

        Assert.Equal(["one", "two"], receivedItems);
        Assert.Empty(sender.GetTransfers());
        Assert.Empty(receiver.GetTransfers());
    }
}
