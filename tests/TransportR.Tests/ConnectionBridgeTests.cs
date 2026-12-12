using Microsoft.Extensions.Logging.Abstractions;
using TransportR.Hub.Models;

namespace TransportR.Tests;

/// <summary>
/// Tests for ConnectionBridge — the object that pairs a sender stream with a receiver stream on the
/// hub. BridgeStateMachine covers the table; these cover what the bridge does around it: which
/// participant a reset belongs to, which token it cancels, and what a crossed register/reset leaves
/// behind.
/// </summary>
public class ConnectionBridgeTests
{
    private static ConnectionBridge NewBridge() =>
        new("transfer-1", ConnectionType.Data, NullLogger.Instance);

    [Fact]
    public async Task ReceiverThenSender_ReachesActive_AndBothRegistrationsSucceed()
    {
        var bridge = NewBridge();
        var receiverId = Guid.NewGuid();
        var senderId = Guid.NewGuid();

        var receiverTask = bridge.RegisterReceiverAsync(Stream.Null, receiverId);
        Assert.Equal(BridgeState.WaitingForSender, bridge.State);

        var senderTask = bridge.RegisterSenderAsync(Stream.Null, senderId);

        Assert.True(await receiverTask);
        Assert.True(await senderTask);
        Assert.Equal(BridgeState.Active, bridge.State);
    }

    [Fact]
    public async Task SenderThenReceiver_ReachesActive()
    {
        var bridge = NewBridge();

        var senderTask = bridge.RegisterSenderAsync(Stream.Null, Guid.NewGuid());
        Assert.Equal(BridgeState.WaitingForReceiver, bridge.State);

        var receiverTask = bridge.RegisterReceiverAsync(Stream.Null, Guid.NewGuid());

        Assert.True(await senderTask);
        Assert.True(await receiverTask);
        Assert.Equal(BridgeState.Active, bridge.State);
    }

    [Fact]
    public async Task SenderReconnect_ReplacesTheStream_AndReturnsToActive()
    {
        var bridge = NewBridge();
        var receiverId = Guid.NewGuid();

        var receiverTask = bridge.RegisterReceiverAsync(Stream.Null, receiverId);
        Assert.True(await bridge.RegisterSenderAsync(Stream.Null, Guid.NewGuid()));
        Assert.True(await receiverTask);

        // The receiver the first sender was writing to is cut with it: the new one waits for the next.
        var secondStream = new MemoryStream();
        var reconnect = bridge.RegisterSenderAsync(secondStream, Guid.NewGuid());
        Assert.Equal(BridgeState.WaitingForReceiver, bridge.State);
        Assert.True(await bridge.RegisterReceiverAsync(Stream.Null, Guid.NewGuid()));
        Assert.True(await reconnect);

        Assert.Equal(BridgeState.Active, bridge.State);
        Assert.Same(secondStream, await bridge.WaitForSenderStream());
    }

    [Fact]
    public async Task DisconnectOfTheCurrentSender_OfAControlStream_CancelsOnlyTheSenderToken()
    {
        var bridge = new ConnectionBridge("transfer-1", ConnectionType.Control, NullLogger.Instance);
        var senderId = Guid.NewGuid();

        var receiverTask = bridge.RegisterReceiverAsync(Stream.Null, Guid.NewGuid());
        Assert.True(await bridge.RegisterSenderAsync(Stream.Null, senderId));
        Assert.True(await receiverTask);

        var senderTokenBefore = bridge.SenderToken;

        bridge.OnDisconnected(senderId);

        Assert.Equal(BridgeState.WaitingForSender, bridge.State);
        Assert.True(senderTokenBefore.IsCancellationRequested);
        Assert.False(bridge.ReceiverToken.IsCancellationRequested);
        Assert.False(bridge.SenderToken.IsCancellationRequested);
    }

    [Fact]
    public async Task DisconnectOfTheCurrentReceiver_CancelsOnlyTheReceiverToken()
    {
        var bridge = NewBridge();
        var receiverId = Guid.NewGuid();

        var receiverTask = bridge.RegisterReceiverAsync(Stream.Null, receiverId);
        Assert.True(await bridge.RegisterSenderAsync(Stream.Null, Guid.NewGuid()));
        Assert.True(await receiverTask);

        var receiverTokenBefore = bridge.ReceiverToken;

        bridge.OnDisconnected(receiverId);

        Assert.Equal(BridgeState.WaitingForReceiver, bridge.State);
        Assert.True(receiverTokenBefore.IsCancellationRequested);
        Assert.False(bridge.SenderToken.IsCancellationRequested);
    }

    [Fact]
    public async Task DisconnectOfAnEvictedSender_LeavesTheBridgeAlone()
    {
        var bridge = NewBridge();
        var firstSenderId = Guid.NewGuid();

        var receiverTask = bridge.RegisterReceiverAsync(Stream.Null, Guid.NewGuid());
        Assert.True(await bridge.RegisterSenderAsync(Stream.Null, firstSenderId));
        Assert.True(await receiverTask);

        // The first sender is replaced, a receiver comes back, then the first sender's disconnect
        // arrives late.
        var reconnect = bridge.RegisterSenderAsync(Stream.Null, Guid.NewGuid());
        Assert.True(await bridge.RegisterReceiverAsync(Stream.Null, Guid.NewGuid()));
        Assert.True(await reconnect);
        var liveToken = bridge.SenderToken;

        bridge.OnDisconnected(firstSenderId);

        Assert.Equal(BridgeState.Active, bridge.State);
        Assert.False(liveToken.IsCancellationRequested);
    }

    [Fact]
    public async Task CrossedRegisterAndReset_EndsActiveWithTheSurvivingStream()
    {
        var bridge = NewBridge();
        var receiverId = Guid.NewGuid();
        var senderId = Guid.NewGuid();

        var receiverTask = bridge.RegisterReceiverAsync(Stream.Null, receiverId);
        Assert.True(await bridge.RegisterSenderAsync(Stream.Null, senderId));
        Assert.True(await receiverTask);

        bridge.OnDisconnected(receiverId);
        Assert.Equal(BridgeState.WaitingForReceiver, bridge.State);

        var newReceiverStream = new MemoryStream();
        var reconnect = bridge.RegisterReceiverAsync(newReceiverStream, Guid.NewGuid());

        Assert.Equal(BridgeState.Active, bridge.State);
        Assert.True(await reconnect);
        Assert.Same(newReceiverStream, await bridge.WaitForReceiverStream());
    }

    [Fact]
    public async Task BothSidesLost_ReturnsToIdle()
    {
        var bridge = NewBridge();
        var receiverId = Guid.NewGuid();
        var senderId = Guid.NewGuid();

        var receiverTask = bridge.RegisterReceiverAsync(Stream.Null, receiverId);
        Assert.True(await bridge.RegisterSenderAsync(Stream.Null, senderId));
        Assert.True(await receiverTask);

        bridge.OnDisconnected(senderId);
        bridge.OnDisconnected(receiverId);

        Assert.Equal(BridgeState.Idle, bridge.State);
    }

    [Fact]
    public async Task CancelledBridge_RefusesRegistrationAndIgnoresDisconnects()
    {
        var bridge = NewBridge();
        var senderId = Guid.NewGuid();

        var receiverTask = bridge.RegisterReceiverAsync(Stream.Null, Guid.NewGuid());
        Assert.True(await bridge.RegisterSenderAsync(Stream.Null, senderId));
        Assert.True(await receiverTask);

        bridge.Cancel();

        Assert.Equal(BridgeState.Cancelled, bridge.State);
        Assert.False(await bridge.RegisterSenderAsync(Stream.Null, Guid.NewGuid()));

        bridge.OnDisconnected(senderId);
        Assert.Equal(BridgeState.Cancelled, bridge.State);
    }

    [Fact]
    public async Task Complete_IsTrueOnce_EndsTheCompletionTask_AndRefusesLaterRegistrations()
    {
        var bridge = NewBridge();
        var senderId = Guid.NewGuid();

        var receiverTask = bridge.RegisterReceiverAsync(Stream.Null, Guid.NewGuid());
        Assert.True(await bridge.RegisterSenderAsync(Stream.Null, senderId));
        Assert.True(await receiverTask);
        Assert.False(bridge.CompletionTask.IsCompleted);

        Assert.True(bridge.Complete());
        Assert.False(bridge.Complete());

        Assert.Equal(BridgeState.Completed, bridge.State);
        Assert.True(bridge.CompletionTask.IsCompletedSuccessfully);
        Assert.False(await bridge.RegisterSenderAsync(Stream.Null, Guid.NewGuid()));
        Assert.False(await bridge.RegisterReceiverAsync(Stream.Null, Guid.NewGuid()));

        // The source's request ending after the end it reported is not a loss to answer for.
        bridge.OnDisconnected(senderId);
        Assert.Equal(BridgeState.Completed, bridge.State);
    }

    [Fact]
    public void Complete_OnACancelledBridge_IsFalse_AndTheCompletionStaysCancelled()
    {
        var bridge = NewBridge();
        bridge.Cancel();

        Assert.False(bridge.Complete());

        Assert.True(bridge.CompletionTask.IsCanceled);
        Assert.Equal(BridgeState.Cancelled, bridge.State);
    }

    [Fact]
    public void Cancel_OnACompletedBridge_LeavesItCompleted()
    {
        var bridge = NewBridge();
        bridge.Complete();

        bridge.Cancel();

        Assert.Equal(BridgeState.Completed, bridge.State);
        Assert.True(bridge.CompletionTask.IsCompletedSuccessfully);
    }

    /// <summary>
    /// The hub reads SenderToken off the data path while another thread may be resetting the
    /// sender. A reset disposes the running source before replacing it, so an unsynchronised read
    /// could land on the disposed one and throw ObjectDisposedException into HandleSendAsync.
    /// </summary>
    [Fact]
    public async Task ReadingTokensWhileAParticipantResets_NeverThrows()
    {
        var bridge = NewBridge();
        var receiverId = Guid.NewGuid();

        var receiverTask = bridge.RegisterReceiverAsync(Stream.Null, receiverId);
        var senderId = Guid.NewGuid();
        Assert.True(await bridge.RegisterSenderAsync(Stream.Null, senderId));
        Assert.True(await receiverTask);

        using var stop = new CancellationTokenSource(TimeSpan.FromSeconds(2));

        // Dedicated threads with a yield so tight polling does not starve the ThreadPool for concurrent tests.
        var readers = Enumerable.Range(0, 4).Select(i => Task.Factory.StartNew(() =>
        {
            while (!stop.IsCancellationRequested)
            {
                _ = bridge.SenderToken;
                _ = bridge.ReceiverToken;
                Thread.Yield();
            }
        }, CancellationToken.None, TaskCreationOptions.LongRunning, TaskScheduler.Default)).ToArray();

        var resetter = Task.Run(async () =>
        {
            while (!stop.IsCancellationRequested)
            {
                // The receiver is cut with the sender, so each round brings a new one.
                bridge.OnDisconnected(senderId);
                _ = bridge.RegisterReceiverAsync(Stream.Null, Guid.NewGuid());
                await bridge.RegisterSenderAsync(Stream.Null, senderId);
            }
        });

        // Task.WhenAll surfaces the first exception any of them threw.
        await Task.WhenAll(readers.Append(resetter));
    }

    [Fact]
    public async Task SenderReplacedWhileWaitingForReceiver_ReturnsFalseImmediately_AndOnlyReplacementPairsWithReceiver()
    {
        var bridge = NewBridge();
        var firstStream = new MemoryStream();
        var secondStream = new MemoryStream();
        var sender1 = Guid.NewGuid();
        var sender2 = Guid.NewGuid();

        var first = bridge.RegisterSenderAsync(firstStream, sender1);
        Assert.Equal(BridgeState.WaitingForReceiver, bridge.State);

        var second = bridge.RegisterSenderAsync(secondStream, sender2);

        Assert.False(await first.WaitAsync(TimeSpan.FromSeconds(5)));
        Assert.True(bridge.SenderTokenOf(sender1).IsCancellationRequested);
        Assert.False(bridge.SenderTokenOf(sender2).IsCancellationRequested);

        var receiver = bridge.RegisterReceiverAsync(Stream.Null, Guid.NewGuid());
        Assert.True(await second.WaitAsync(TimeSpan.FromSeconds(5)));
        Assert.True(await receiver.WaitAsync(TimeSpan.FromSeconds(5)));
        Assert.Same(secondStream, await bridge.WaitForSenderStream());
    }

    [Fact]
    public async Task ReceiverReplacedWhileWaitingForSender_ReturnsFalseImmediately_AndOnlyReplacementPairsWithSender()
    {
        var bridge = NewBridge();
        var firstStream = new MemoryStream();
        var secondStream = new MemoryStream();

        var first = bridge.RegisterReceiverAsync(firstStream, Guid.NewGuid());
        Assert.Equal(BridgeState.WaitingForSender, bridge.State);

        var second = bridge.RegisterReceiverAsync(secondStream, Guid.NewGuid());

        Assert.False(await first.WaitAsync(TimeSpan.FromSeconds(5)));

        var sender = bridge.RegisterSenderAsync(Stream.Null, Guid.NewGuid());
        Assert.True(await second.WaitAsync(TimeSpan.FromSeconds(5)));
        Assert.True(await sender.WaitAsync(TimeSpan.FromSeconds(5)));
        Assert.Same(secondStream, await bridge.WaitForReceiverStream());
    }
}
