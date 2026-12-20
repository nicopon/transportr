using System.Reflection;
using TransportR.Client;
using TransportR.Client.Batching;
using TransportR.Client.Sessions;
using TransportR.Tests.TestHelpers;

namespace TransportR.Tests;

/// <summary>
/// A serializer that ignores its token ends when it likes, after the sender was let go included: the
/// batch it leaves is given back all the same, and nothing waits for it.
/// </summary>
public class LateBatchTests
{
    private static readonly TimeSpan Bound = TimeSpan.FromSeconds(5);

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task ABatchSerializedAfterTheRelease_HasItsStreamDisposedOnce(bool sessionCancelled)
    {
        var sender = await Sender.StartAsync();
        if (sessionCancelled) sender.Session.Cancel();
        await sender.Processor.DisposeAsync().AsTask().WaitAsync(Bound);

        sender.Serializer.End();
        await sender.WorkerEndedAsync();

        sender.AssertEveryStreamDisposedOnce();
        Assert.Equal(0, sender.Processor.UnackedCount);
    }

    [Fact]
    public async Task ABatchSerializedAfterTheTransferFailed_HasItsStreamDisposedOnce_BeforeTheRelease()
    {
        var sender = await Sender.StartAsync();
        sender.Processor.Fail(TransferFailureCategory.EndedByHub, "The transfer was ended.");

        sender.Serializer.End();
        await sender.WorkerEndedAsync();

        sender.AssertEveryStreamDisposedOnce();
        await sender.Processor.DisposeAsync();
        sender.AssertEveryStreamDisposedOnce();
    }

    [Fact]
    public async Task ASerializerThatNeverEnds_DoesNotHoldTheRelease()
    {
        var sender = await Sender.StartAsync();

        await sender.Processor.DisposeAsync().AsTask().WaitAsync(Bound);

        Assert.False(sender.Worker.IsCompleted);
        sender.Serializer.End();
    }

    [Fact]
    public async Task ABatchRegisteredAsTheReleaseSweeps_HasItsStreamDisposedOnce()
    {
        // Enough for the registration to land on both sides of the sweep, and in the middle of it.
        var random = new Random(1);
        for (var i = 0; i < 3000; i++)
        {
            var sender = await Sender.StartAsync();

            sender.Serializer.End();
            Thread.SpinWait(random.Next(0, 800));
            await sender.Processor.DisposeAsync();
            await sender.WorkerEndedAsync();

            sender.AssertEveryStreamDisposedOnce();
        }
    }

    /// <summary>A sender of one batch, which its serializer holds until told to end.</summary>
    private sealed class Sender
    {
        private int _created;
        private int _disposed;
        private int _disposedTwice;

        public required TestBatchProcessor<string> Processor { get; init; }
        public required HeldSerializer Serializer { get; init; }
        public CancellationTokenSource Session { get; } = new();

        /// <summary>The send worker, which the release does not wait for.</summary>
        public Task Worker { get; private set; } = Task.CompletedTask;

        public static async Task<Sender> StartAsync()
        {
            var context = new StubSessionContext();
            var serializer = new HeldSerializer();
            var (send, receive) = SessionPorts.Create(context.Options, serializer, 1, context.StreamManager);
            var sender = new Sender
            {
                Processor = new TestBatchProcessor<string>(context, Guid.NewGuid().ToString(), send, receive),
                Serializer = serializer,
            };
            context.StreamManager.StreamCreated += (_, _) => Interlocked.Increment(ref sender._created);
            context.StreamManager.StreamDisposed += (_, _) => Interlocked.Increment(ref sender._disposed);
            context.StreamManager.StreamDoubleDisposed += (_, _) => Interlocked.Increment(ref sender._disposedTwice);

            await sender.Processor.StartSenderAsync(sender.Session.Token);
            sender.Worker = (Task)typeof(BatchProcessor)
                .GetField("_sendWorker", BindingFlags.NonPublic | BindingFlags.Instance)!.GetValue(sender.Processor)!;
            await sender.Processor.SendAsync("item", CancellationToken.None);
            await serializer.Entered.WaitAsync(Bound);
            return sender;
        }

        /// <summary>Waits for the worker to stop, however it does.</summary>
        public async Task WorkerEndedAsync() =>
            await Worker.WaitAsync(Bound).ConfigureAwait(ConfigureAwaitOptions.SuppressThrowing);

        public void AssertEveryStreamDisposedOnce() =>
            Assert.Equal((1, 1, 0), (_created, _disposed, _disposedTwice));
    }

    private sealed class HeldSerializer : IBatchSerializer<string>
    {
        private readonly TaskCompletionSource _entered = new(TaskCreationOptions.RunContinuationsAsynchronously);
        private readonly TaskCompletionSource _end = new(TaskCreationOptions.RunContinuationsAsynchronously);

        public Task Entered => _entered.Task;

        public void End() => _end.TrySetResult();

        public async Task SerializeBatchAsync(Stream destination, List<string> batch, CancellationToken cancellationToken = default)
        {
            _entered.TrySetResult();
            await _end.Task;
            destination.WriteByte(1);
        }

        public Task<List<string>?> DeserializeBatchAsync(Stream source, CancellationToken cancellationToken = default) =>
            throw new NotSupportedException();
    }
}
