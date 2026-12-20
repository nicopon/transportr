using System.Reflection;
using TransportR.Client;
using TransportR.Client.Protocol;
using TransportR.Client.Sessions;
using TransportR.Tests.TestHelpers;

namespace TransportR.Tests;

/// <summary>
/// A session that stops as CompleteAsync writes its Complete: the write meets a channel already closed, and
/// the caller is owed the transfer's failure, not the channel's.
/// </summary>
public class CompleteAsyncRaceTests
{
    private static readonly TimeSpan Bound = TimeSpan.FromSeconds(5);

    public enum EndedBy { Hub, Release, PeerAbortThenRelease }

    [Theory]
    [InlineData(EndedBy.Hub, TransferFailureCategory.EndedByHub)]
    [InlineData(EndedBy.Release, TransferFailureCategory.HandleReleased)]
    [InlineData(EndedBy.PeerAbortThenRelease, TransferFailureCategory.AbandonedByPeer)]
    public async Task CompleteAsync_WhoseSessionStopsUnderItsWrite_ThrowsTheTransfersFailure(EndedBy how, TransferFailureCategory category)
    {
        var session = new TestSession(
            new StubSessionContext(), Guid.NewGuid().ToString(), batchSize: 10, dataUrl: "http://test/data", affinity: null);
        var processor = (BatchProcessor)PrivateField(typeof(DataSession), "_batchProcessor").GetValue(session)!;

        Task? completing = null;
        var caller = new Thread(() => completing = session.CompleteAsync()) { IsBackground = true };
        Task ending;

        // The channel takes this lock to write: held, it stops CompleteAsync past its test of the session's
        // state and short of its write, which is the whole of the race.
        lock (LockOf(PrivateField(typeof(BatchProcessor), "_sendChannel").GetValue(processor)!))
        {
            caller.Start();
            Assert.True(
                SpinWait.SpinUntil(() => caller.ThreadState.HasFlag(ThreadState.WaitSleepJoin), Bound),
                "CompleteAsync never waited on the channel's lock: this test no longer forces the race.");

            ending = EndAsync(session, processor, how);

            // What the release does first, once the session's loops have stopped; the lock lets this thread in.
            processor.CompleteSenderChannel();
        }

        Assert.True(caller.Join(Bound));
        var failure = await Assert.ThrowsAsync<TransferFailedException>(() => completing!.WaitAsync(Bound));
        Assert.Equal(category, failure.Category);

        await ending.WaitAsync(Bound);
        await session.DisposeAsync();
    }

    private static Task EndAsync(DataSession session, BatchProcessor processor, EndedBy how)
    {
        switch (how)
        {
            case EndedBy.Hub:
                return session.EndByHubAsync();
            case EndedBy.Release:
                return session.DisposeAsync().AsTask();
            default:
                var abort = ChunkHeader.CreateControl(Guid.Parse(session.TransferId), (int)AbortReason.ReleasedBeforeCompletion, ChunkType.Abort);
                return processor.ProcessChunkAsync(abort, payload: null);
        }
    }

    private static FieldInfo PrivateField(Type type, string name) =>
        type.GetField(name, BindingFlags.NonPublic | BindingFlags.Instance)
        ?? throw new InvalidOperationException($"{type.Name} has no field {name} any more: this test reads it.");

    /// <summary>The runtime's own lock on an unbounded channel, a private member of its implementation.</summary>
    private static object LockOf(object channel) =>
        channel.GetType().GetProperty("SyncObj", BindingFlags.NonPublic | BindingFlags.Instance)?.GetValue(channel)
        ?? throw new InvalidOperationException($"{channel.GetType()} has no SyncObj any more: find the lock its writer takes, which this test holds.");
}
