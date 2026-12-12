using System.Diagnostics;
using Apache.Arrow;
using Microsoft.AspNetCore.TestHost;
using Microsoft.Extensions.Logging;
using TransportR.Client;
using TransportR.Client.Sessions;
using TransportR.Serialization.Arrow;
using TransportR.Serialization.MessagePack;
using TransportR.Tests.Infrastructure;
using TransportR.Tests.TestHelpers;

namespace TransportR.Tests;

/// <summary>
/// What <c>Build</c> of the builder of items refuses.
/// </summary>
public class TransportRClientBuilderTests
{
    private static TransportRClientBuilder<byte[]> Builder() =>
        new TransportRClientBuilder<byte[]>().WithUrl("http://localhost:1").WithMaxInFlightBatches(4);

    [Fact]
    public async Task WithBatchTimeout_CarriesTheIntervalToTheClient()
    {
        await using var client = new TransportRClientBuilder<string>()
            .WithUrl("http://localhost:1")
            .WithSerializer(new StubBatchSerializer())
            .WithMaxInFlightBatches(4)
            .WithBatchTimeout(TimeSpan.FromMilliseconds(250))
            .Build();

        Assert.Equal(250, client.Connection.Options.BatchFlushIntervalMs);
    }

    [Theory]
    [InlineData(0)]
    [InlineData(-5)]
    public void WithBatchTimeout_RefusesAtTheCall_ADurationThatIsNotPositive(int milliseconds)
    {
        var builder = Builder();

        Assert.Throws<ArgumentOutOfRangeException>(() => builder.WithBatchTimeout(TimeSpan.FromMilliseconds(milliseconds)));
    }

    [Theory]
    [InlineData(0)]
    [InlineData(-5)]
    public void WithBatchSize_RefusesAtTheCall_ASizeThatIsNotPositive(int batchSize)
    {
        var builder = Builder();

        Assert.Throws<ArgumentOutOfRangeException>(() => builder.WithBatchSize(batchSize));
    }

    // The longest wait the runtime's timers take, which is how the session waits on the delay.
    private static readonly TimeSpan LongestAcknowledgementTimeout = TimeSpan.FromMilliseconds(uint.MaxValue - 1);

    public static TheoryData<TimeSpan> RefusedAcknowledgementTimeouts => new()
    {
        TimeSpan.Zero,
        TimeSpan.FromMilliseconds(-5),
        LongestAcknowledgementTimeout + TimeSpan.FromMilliseconds(1),
    };

    [Theory]
    [MemberData(nameof(RefusedAcknowledgementTimeouts))]
    public void WithAcknowledgementTimeout_RefusesAtTheCall_WhatIsNotPositiveOrIsPastTheLongestWait(TimeSpan timeout)
    {
        var builder = Builder();

        Assert.Throws<ArgumentOutOfRangeException>(() => builder.WithAcknowledgementTimeout(timeout));
    }

    [Fact]
    public void WithAcknowledgementTimeout_AcceptsTheLongestWait()
    {
        var builder = Builder().WithAcknowledgementTimeout(LongestAcknowledgementTimeout);

        Assert.NotNull(builder);
    }

    [Fact]
    public async Task WithAcknowledgementTimeout_EndsAParkedProducerAtTheDelayItGave_NotAtTheDefault()
    {
        // On the network, as a builder's client takes no handler: a delay that did not reach the session
        // leaves the third send parked for the default 60 s, which the ceiling below turns into a failure.
        await using var hub = await TestHubServerFactory.StartLoopbackAsync();

        await using var sender = new TransportRClientBuilder<string>()
            .WithUrl(hub.BaseUrl)
            .WithMessagePackSerialization()
            .WithMaxInFlightBatches(1)
            .WithAcknowledgementTimeout(TimeSpan.FromSeconds(2))
            .Build();

        // A batch is acknowledged only once it lands in the receive buffer. With room for one item and
        // nobody consuming, the second batch is delivered and never acknowledged.
        await using var receiver = new TransportRClientBuilder<string>()
            .WithUrl(hub.BaseUrl)
            .WithMessagePackSerialization()
            .WithReceiveCapacity(maxItems: 1)
            .Build();

        var receiveHandle = new TaskCompletionSource<Receive<string>>(TaskCreationOptions.RunContinuationsAsynchronously);
        receiver.OnTransferStarted(receive => { receiveHandle.TrySetResult(receive); return Task.CompletedTask; });

        await sender.ConnectAsync();
        await receiver.ConnectAsync();

        await using var send = await sender.InitTransferAsync(receiver.ClientId, batchSize: 1);
        await using var receive = await receiveHandle.Task.WaitAsync(TimeSpan.FromSeconds(20));

        await send.SendAsync("item-1");
        await send.SendAsync("item-2");

        var stopwatch = Stopwatch.StartNew();
        await Assert.ThrowsAsync<TransferFailedException>(
            () => send.SendAsync("item-3").WaitAsync(TimeSpan.FromSeconds(20)));
        stopwatch.Stop();

        Assert.InRange(stopwatch.Elapsed, TimeSpan.FromSeconds(1.5), TimeSpan.FromSeconds(20));
    }

    [Fact]
    public void Build_WithoutASerializer_KeepsItsRefusal()
    {
        var refused = Assert.Throws<InvalidOperationException>(() => Builder().Build());

        Assert.Equal("Serializer must be configured using WithSerializer().", refused.Message);
    }

    [Fact]
    public void WithClientId_EmptyGuid_ThrowsArgumentException()
    {
        Assert.Throws<ArgumentException>(() => Builder().WithClientId(Guid.Empty));
    }

    [Fact]
    public async Task WithClientId_SetsClientId_AndSupportsPerPairPreSharedKeyOverTestServer()
    {
        using var host = TestHubServerFactory.CreateHost();
        var server = host.GetTestServer();
        var senderId = Guid.NewGuid();
        var receiverId = Guid.NewGuid();
        var pairKey = Enumerable.Range(0, 32).Select(i => (byte)(i * 3 + 5)).ToArray();

        var senderKeys = new Dictionary<Guid, byte[]> { [receiverId] = pairKey };
        var receiverKeys = new Dictionary<Guid, byte[]> { [senderId] = pairKey };

        await using var sender = new TransportRClientBuilder<string>()
            .WithUrl("http://localhost")
            .WithClientId(senderId)
            .WithHttpMessageHandler(server.CreateHandler())
            .WithWriteTransport(WriteTransportPolicy.SegmentsOnly)
            .WithMessagePackSerialization()
            .WithMaxInFlightBatches(4)
            .WithEndToEndEncryption(peerId => senderKeys.GetValueOrDefault(peerId))
            .Build();

        await using var receiver = new TransportRClientBuilder<string>()
            .WithUrl("http://localhost")
            .WithClientId(receiverId)
            .WithHttpMessageHandler(server.CreateHandler())
            .WithWriteTransport(WriteTransportPolicy.SegmentsOnly)
            .WithMessagePackSerialization()
            .WithReceiveCapacity(maxItems: 100)
            .WithEndToEndEncryption(peerId => receiverKeys.GetValueOrDefault(peerId))
            .Build();

        Assert.Equal(senderId, sender.ClientId);
        Assert.Equal(receiverId, receiver.ClientId);

        var receiveHandle = new TaskCompletionSource<Receive<string>>(TaskCreationOptions.RunContinuationsAsynchronously);
        receiver.OnTransferStarted(receive => { receiveHandle.TrySetResult(receive); return Task.CompletedTask; });

        await sender.ConnectAsync();
        await receiver.ConnectAsync();

        await using var send = await sender.InitTransferAsync(receiverId, batchSize: 5);
        await using var receive = await receiveHandle.Task.WaitAsync(TimeSpan.FromSeconds(10));

        var received = new List<string>();
        var consumer = Task.Run(async () =>
        {
            await foreach (var item in receive.ReceiveAsync()) received.Add(item);
        });

        await send.SendAsync(["a", "b", "c"]);
        await send.CompleteAsync().WaitAsync(TimeSpan.FromSeconds(10));
        await consumer.WaitAsync(TimeSpan.FromSeconds(10));

        Assert.Equal(["a", "b", "c"], received);
        Assert.Equal(TransferProtection.EncryptedWithPreSharedKey, Assert.Single(sender.GetTransfers()).Protection);
    }

    [Fact]
    public async Task OnTransferStarted_And_OnSendRequested_RefuseNullOrSecondRegistration()
    {
        await using var client = Builder().WithMessagePackSerialization().Build();

        Assert.Throws<ArgumentNullException>(() => client.OnTransferStarted(null!));
        Assert.Throws<ArgumentNullException>(() => client.OnSendRequested(null!));

        client.OnTransferStarted(_ => Task.CompletedTask);
        client.OnSendRequested(_ => Task.CompletedTask);

        Assert.Throws<InvalidOperationException>(() => client.OnTransferStarted(_ => Task.CompletedTask));
        Assert.Throws<InvalidOperationException>(() => client.OnSendRequested(_ => Task.CompletedTask));
        Assert.Throws<InvalidOperationException>(() => client.OnTransferStarted(_ => Task.CompletedTask, disposeWhenCompleted: true));
        Assert.Throws<InvalidOperationException>(() => client.OnSendRequested(_ => Task.CompletedTask, disposeWhenCompleted: true));
    }

    [Fact]
    public async Task AsymmetricBackpressure_WarnsOnceWhenUsedInUnboundedRole_AndNeverForMatchedSingleRole()
    {
        using var host = TestHubServerFactory.CreateHost();
        var server = host.GetTestServer();
        var bound = TimeSpan.FromSeconds(10);

        // Matched single-role clients: sender has WithMaxInFlightBatches only, receiver has WithReceiveCapacity only.
        var matchedSenderLogs = new LogRecorder();
        var matchedReceiverLogs = new LogRecorder();
        await using var matchedSender = new TransportRClientBuilder<string>()
            .WithUrl("http://localhost")
            .WithHttpMessageHandler(server.CreateHandler())
            .WithWriteTransport(WriteTransportPolicy.SegmentsOnly)
            .WithMessagePackSerialization()
            .WithLoggerFactory(matchedSenderLogs.Factory)
            .WithMaxInFlightBatches(4)
            .Build();
        await using var matchedReceiver = new TransportRClientBuilder<string>()
            .WithUrl("http://localhost")
            .WithHttpMessageHandler(server.CreateHandler())
            .WithWriteTransport(WriteTransportPolicy.SegmentsOnly)
            .WithMessagePackSerialization()
            .WithLoggerFactory(matchedReceiverLogs.Factory)
            .WithReceiveCapacity(maxItems: 100)
            .Build();

        var matchedReceived = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        matchedReceiver.OnTransferStarted(async receive =>
        {
            await using (receive)
            {
                await foreach (var _ in receive.ReceiveAsync()) { }
            }
            matchedReceived.TrySetResult();
        });
        await matchedSender.ConnectAsync();
        await matchedReceiver.ConnectAsync();

        await using (var send = await matchedSender.InitTransferAsync(matchedReceiver.ClientId, batchSize: 4))
        {
            await send.SendAsync("a");
            await send.CompleteAsync().WaitAsync(bound);
        }
        await matchedReceived.Task.WaitAsync(bound);

        Assert.False(matchedSenderLogs.Has(LogLevel.Warning, "WithMaxInFlightBatches"));
        Assert.False(matchedSenderLogs.Has(LogLevel.Warning, "WithReceiveCapacity"));
        Assert.False(matchedReceiverLogs.Has(LogLevel.Warning, "WithMaxInFlightBatches"));
        Assert.False(matchedReceiverLogs.Has(LogLevel.Warning, "WithReceiveCapacity"));

        // Reversed roles across two transfers: each warns once on its unbounded role, not twice.
        var unboundedSenderLogs = new LogRecorder();
        var unboundedReceiverLogs = new LogRecorder();
        await using var unboundedSender = new TransportRClientBuilder<string>()
            .WithUrl("http://localhost")
            .WithHttpMessageHandler(server.CreateHandler())
            .WithWriteTransport(WriteTransportPolicy.SegmentsOnly)
            .WithMessagePackSerialization()
            .WithLoggerFactory(unboundedSenderLogs.Factory)
            .WithReceiveCapacity(maxItems: 100)
            .Build();
        await using var unboundedReceiver = new TransportRClientBuilder<string>()
            .WithUrl("http://localhost")
            .WithHttpMessageHandler(server.CreateHandler())
            .WithWriteTransport(WriteTransportPolicy.SegmentsOnly)
            .WithMessagePackSerialization()
            .WithLoggerFactory(unboundedReceiverLogs.Factory)
            .WithMaxInFlightBatches(4)
            .Build();

        var receiveDone = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        unboundedReceiver.OnTransferStarted(async receive =>
        {
            await using (receive)
            {
                await foreach (var _ in receive.ReceiveAsync()) { }
            }
            receiveDone.TrySetResult();
        });
        await unboundedSender.ConnectAsync();
        await unboundedReceiver.ConnectAsync();

        for (var i = 0; i < 2; i++)
        {
            receiveDone = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            await using var send = await unboundedSender.InitTransferAsync(unboundedReceiver.ClientId, batchSize: 4);
            await send.SendAsync("x");
            await send.CompleteAsync().WaitAsync(bound);
            await receiveDone.Task.WaitAsync(bound);
        }

        Assert.Single(unboundedSenderLogs.MessagesFrom(LogLevel.Warning), m => m.Contains("without WithMaxInFlightBatches", StringComparison.Ordinal));
        Assert.Single(unboundedReceiverLogs.MessagesFrom(LogLevel.Warning), m => m.Contains("without WithReceiveCapacity", StringComparison.Ordinal));
    }

    [Fact]
    public async Task WithSerializerFactory_ReceivesConfiguredMaxBatchBytes_InAnyCallOrder()
    {
        var seenBefore = 0;
        await using var before = new TransportRClientBuilder<string>()
            .WithUrl("http://localhost:1")
            .WithMaxInFlightBatches(4)
            .WithSerializer(maxBytes => { seenBefore = maxBytes; return new StubBatchSerializer(); })
            .WithMaxBatchBytes(123_456)
            .Build();

        var seenAfter = 0;
        await using var after = new TransportRClientBuilder<string>()
            .WithUrl("http://localhost:1")
            .WithMaxInFlightBatches(4)
            .WithMaxBatchBytes(654_321)
            .WithSerializer(maxBytes => { seenAfter = maxBytes; return new StubBatchSerializer(); })
            .Build();

        Assert.Equal(123_456, seenBefore);
        Assert.Equal(654_321, seenAfter);
    }

    [Fact]
    public void WithSerializerFactory_RefusesNullFactory_AndNullResultOnBuild()
    {
        var builder = new TransportRClientBuilder<string>().WithUrl("http://localhost:1");
        Assert.Throws<ArgumentNullException>(() => builder.WithSerializer((Func<int, IBatchSerializer<string>>)null!));
        Assert.Throws<ArgumentNullException>(() => builder.WithSerializer((IBatchSerializer<string>)null!));

        var nullReturning = new TransportRClientBuilder<string>()
            .WithUrl("http://localhost:1")
            .WithMaxInFlightBatches(4)
            .WithSerializer(_ => null!);
        Assert.Throws<InvalidOperationException>(() => nullReturning.Build());
    }

    [Fact]
    public async Task WithArrowSerialization_DefaultsBatchSizeToOne_WithoutOverridingExplicitBatchSize()
    {
        await using var defaultArrow = new TransportRClientBuilder<RecordBatch>()
            .WithUrl("http://localhost:1")
            .WithMaxInFlightBatches(4)
            .WithArrowSerialization()
            .Build();

        await using var explicitBefore = new TransportRClientBuilder<RecordBatch>()
            .WithUrl("http://localhost:1")
            .WithMaxInFlightBatches(4)
            .WithBatchSize(4)
            .WithArrowSerialization()
            .Build();

        await using var explicitAfter = new TransportRClientBuilder<RecordBatch>()
            .WithUrl("http://localhost:1")
            .WithMaxInFlightBatches(4)
            .WithArrowSerialization()
            .WithBatchSize(4)
            .Build();

        await using var overriddenSerializer = new TransportRClientBuilder<RecordBatch>()
            .WithUrl("http://localhost:1")
            .WithMaxInFlightBatches(4)
            .WithArrowSerialization()
            .WithMessagePackSerialization()
            .Build();

        Assert.Equal(1, defaultArrow.DefaultBatchSize);
        Assert.Equal(4, explicitBefore.DefaultBatchSize);
        Assert.Equal(4, explicitAfter.DefaultBatchSize);
        Assert.Equal(1000, overriddenSerializer.DefaultBatchSize);
    }

    public static TheoryData<TimeSpan> RefusedHandshakeTimeouts => new()
    {
        TimeSpan.Zero,
        TimeSpan.FromMilliseconds(-5),
        TimeSpan.FromTicks(1),
        TimeSpan.FromMilliseconds(1.5),
        TimeSpan.FromMinutes(5) + TimeSpan.FromMilliseconds(1),
    };

    [Theory]
    [MemberData(nameof(RefusedHandshakeTimeouts))]
    public void WithHandshakeTimeout_RefusesInvalidDurationsAtTheCall(TimeSpan timeout)
    {
        Assert.Throws<ArgumentOutOfRangeException>(() => Builder().WithHandshakeTimeout(timeout));
    }

    [Fact]
    public async Task WithHandshakeTimeout_CarriesTheTimeoutToTheClient_AndExpiresSilentHandshakeAtConfiguredBound()
    {
        using var host = TestHubServerFactory.CreateHost();
        var releaseReply = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        using var receiverHandler = new DelayRepliesHandler(host.GetTestServer().CreateHandler(), releaseReply.Task);

        await using var sender = new TransportRClientBuilder<string>()
            .WithUrl("http://localhost")
            .WithHttpMessageHandler(host.GetTestServer().CreateHandler())
            .WithWriteTransport(WriteTransportPolicy.SegmentsOnly)
            .WithMessagePackSerialization()
            .WithMaxInFlightBatches(4)
            .WithHandshakeTimeout(TimeSpan.FromMilliseconds(300))
            .Build();

        await using var receiver = new TransportRClientBuilder<string>()
            .WithUrl("http://localhost")
            .WithHttpMessageHandler(receiverHandler)
            .WithWriteTransport(WriteTransportPolicy.SegmentsOnly)
            .WithMessagePackSerialization()
            .WithReceiveCapacity(maxItems: 10)
            .Build();

        receiver.OnTransferStarted(_ => Task.CompletedTask);

        Assert.Equal(TimeSpan.FromMilliseconds(300), sender.Connection.Options.HandshakeTimeout);

        await sender.ConnectAsync();
        await receiver.ConnectAsync();

        var stopwatch = Stopwatch.StartNew();
        var failure = await Assert.ThrowsAsync<HubRequestFailedException>(
            () => sender.InitTransferAsync(receiver.ClientId).WaitAsync(TimeSpan.FromSeconds(10)));
        stopwatch.Stop();

        Assert.Equal(HubRequestFailureCategory.HandshakeTimedOut, failure.Category);
        Assert.True(stopwatch.Elapsed < TimeSpan.FromSeconds(5), $"Elapsed {stopwatch.Elapsed} exceeded configured 300ms bound");
        releaseReply.TrySetResult();
    }

    private sealed class DelayRepliesHandler(HttpMessageHandler inner, Task release) : DelegatingHandler(inner)
    {
        protected override async Task<HttpResponseMessage> SendAsync(HttpRequestMessage request, CancellationToken cancellationToken)
        {
            if (request.RequestUri?.AbsolutePath.Contains("/replies/", StringComparison.Ordinal) == true)
            {
                await release.WaitAsync(cancellationToken);
            }
            return await base.SendAsync(request, cancellationToken);
        }
    }
}
