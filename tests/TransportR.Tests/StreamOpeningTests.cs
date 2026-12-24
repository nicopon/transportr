using TransportR.Client.Configuration;
using TransportR.Client.Protocol;
using TransportR.Tests.TestHelpers;
using static TransportR.Tests.EndToEndSessionTests;

namespace TransportR.Tests;

/// <summary>
/// What a sender's stream carries when batches were registered before it opened. They are in two places
/// then, among the unacknowledged ones, which the opening writes, and in the outgoing channel: the stream
/// carries each of them once.
/// </summary>
public class StreamOpeningTests
{
    private static readonly TimeSpan Bound = TimeSpan.FromSeconds(15);

    [Fact]
    public async Task BatchesRegisteredBeforeTheFirstStreamOpens_AreWrittenOnce()
    {
        await using var pair = new SessionPair(sender: null, receiver: null);
        var opening = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        pair.Hub.Rewrite = chunk =>
        {
            if (Opens(chunk, epoch: 0))
            {
                opening.TrySetResult();
                HoldUntilRegistered(pair, items: 3);
            }

            return [chunk.Bytes];
        };

        // On a thread of its own: this hub answers on its caller's, which holding the stream then holds.
        var starting = Task.Run(pair.StartAsync);
        await opening.Task.WaitAsync(Bound);
        var receiving = pair.ReceiveAsync();
        for (var i = 0; i < 3; i++) await pair.Sender.SendAsync($"item-{i}", CancellationToken.None);
        await starting.WaitAsync(Bound);
        await pair.Sender.CompleteAsync().WaitAsync(Bound);
        await receiving.WaitAsync(Bound);

        Assert.Equal(3, pair.Received);
        Assert.Equal([0, 1, 2], BatchesWritten(pair, epoch: 0));
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task BatchesRegisteredWhileNoStreamIsOpen_AreWrittenOnceByTheNext(bool encrypted)
    {
        await using var pair = new SessionPair(
            sender: encrypted ? new EndToEndEncryption(null) : null, receiver: encrypted ? new EndToEndEncryption(null) : null);
        var lost = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        pair.Hub.Rewrite = chunk =>
        {
            if (Opens(chunk, epoch: 1)) HoldUntilRegistered(pair, items: 4);
            if (!(IsBatch(chunk) && chunk is { Epoch: 0, Header.BatchId: 1 })) return [chunk.Bytes];

            lost.TrySetResult();
            return [];
        };

        await pair.StartAsync();
        var receiving = pair.ReceiveAsync();
        for (var i = 0; i < 2; i++) await pair.Sender.SendAsync($"item-{i}", CancellationToken.None);
        await lost.Task.WaitAsync(Bound);
        // Cut any earlier, the sender rightly writes batch 0 again: nothing told it that the receiver has it.
        Assert.True(SpinWait.SpinUntil(() => pair.Sender.AcksReceived >= 1, Bound), "Batch 0 was not acknowledged in time.");

        pair.Sender.TriggerReconnect();
        for (var i = 2; i < 4; i++) await pair.Sender.SendAsync($"item-{i}", CancellationToken.None);
        await pair.Sender.CompleteAsync().WaitAsync(Bound);
        await receiving.WaitAsync(Bound);

        Assert.Equal(4, pair.Received);
        Assert.Equal([1, 2, 3], BatchesWritten(pair, epoch: 1));
    }

    private static bool Opens(WireChunk chunk, int epoch) =>
        chunk is { FromSender: true, Header.Type: ChunkType.Ping } && chunk.Epoch == epoch;

    /// <summary>Keeps the sender's stream from going past its Ping until that many items are registered.</summary>
    private static void HoldUntilRegistered(SessionPair pair, int items) =>
        Assert.True(SpinWait.SpinUntil(() => pair.Sender.ItemsProcessed == items, Bound), "The items were not registered in time.");

    private static IEnumerable<int> BatchesWritten(SessionPair pair, int epoch) =>
        pair.Hub.SenderWrote.Where(chunk => chunk.Epoch == epoch && IsBatch(chunk)).Select(chunk => chunk.Header.BatchId);

    private static bool IsBatch(WireChunk chunk) => ChunkIO.IsBatch(chunk.Header.Type);
}
