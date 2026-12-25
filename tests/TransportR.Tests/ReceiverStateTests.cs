using System.Buffers;
using TransportR.Client;
using TransportR.Client.Batching;
using TransportR.Serialization.MessagePack;

namespace POC_DataProxy.Tests;

/// <summary>
/// Unit tests for <see cref="ReceiverState"/>.
/// </summary>
public class ReceiverStateTests
{
    private readonly ReceiveBuffer<int> _buffer;
    private readonly ItemChunkSink<int> _sink;
    private readonly ReceiverState _receiverState;

    public ReceiverStateTests()
    {
        // Wide enough that nothing here parks on capacity - these tests are about ordering.
        _buffer = new ReceiveBuffer<int>(BufferCapacity.ItemsAndBytes(1000, 1024 * 1024));
        _sink = new ItemChunkSink<int>(_buffer, new MockBatchSerializer());
        _receiverState = new ReceiverState(_sink);
    }

    [Fact]
    public void Constructor_InitializesWithBatchIdZero()
    {
        // Assert
        Assert.Equal(0, _receiverState.NextExpectedBatchId);
    }

    [Fact]
    public async Task ProcessBatchAsync_InOrder_ReturnsAckAndProcesses()
    {
        // Arrange
        var payload = CreateMockPayload(new[] { 1, 2, 3 });
        var owner = new ArrayMemoryOwner(payload);

        // Act
        var result = await _receiverState.ProcessBatchAsync(0, owner, payload);

        // Assert
        Assert.False(result.IsDuplicate);
        Assert.Equal(0, result.BatchIdToAck);
        Assert.Equal(1, _receiverState.NextExpectedBatchId);
    }

    [Fact]
    public async Task ProcessBatchAsync_DuplicateBatch_DisposesOwnerAndReturnsAck()
    {
        // Arrange - First, receive batch 0
        var payload1 = CreateMockPayload(new[] { 1, 2, 3 });
        var owner1 = new ArrayMemoryOwner(payload1);
        await _receiverState.ProcessBatchAsync(0, owner1, payload1);

        // Send duplicate batch 0 again
        var payload2 = CreateMockPayload(new[] { 1, 2, 3 });
        var owner2 = new ArrayMemoryOwner(payload2);

        // Act
        var result = await _receiverState.ProcessBatchAsync(0, owner2, payload2);

        // Assert
        Assert.True(result.IsDuplicate);
        Assert.Equal(0, result.BatchIdToAck); // ACK the duplicate (already processed)
        Assert.True(owner2.IsDisposed); // Owner should be disposed since batch was duplicate
    }

    [Fact]
    public async Task CompletingTheSink_EndsTheConsumersEnumeration()
    {
        // Arrange
        var payload = CreateMockPayload(new[] { 1, 2, 3 });
        await _receiverState.ProcessBatchAsync(0, new ArrayMemoryOwner(payload), payload);

        // Act
        _sink.Complete();

        // Assert: what was already buffered is still delivered, then the enumeration ends.
        var received = new List<int>();
        await foreach (var item in _buffer.ReadAllAsync(CancellationToken.None))
            received.Add(item);

        Assert.Equal(new[] { 1, 2, 3 }, received);
    }

    [Fact]
    public async Task ProcessBatchAsync_CutPartWayThroughABatch_DoesNotDeliverItTwiceOnResend()
    {
        // Arrange: a buffer with one slot left, and a three-item batch to put through it. This is
        // the shape a reconnection takes in the field - the token that the read loop carries is
        // cancelled somewhere in the middle of handing a batch over.
        var buffer = new ReceiveBuffer<int>(BufferCapacity.Items(3));
        var state = new ReceiverState(new ItemChunkSink<int>(buffer, new MockBatchSerializer()));

        var first = CreateMockPayload(new[] { 1, 2 });
        await state.ProcessBatchAsync(0, new ArrayMemoryOwner(first), first);

        var second = CreateMockPayload(new[] { 3, 4, 5 });
        using var cts = new CancellationTokenSource();
        var cut = state.ProcessBatchAsync(1, new ArrayMemoryOwner(second), second, cts.Token);
        Assert.NotSame(cut, await Task.WhenAny(cut, Task.Delay(300)));

        // Act
        await cts.CancelAsync();
        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => cut);

        // The batch was never acknowledged, so the sender resends it whole - that is the only
        // granularity the 30-byte header can express.
        Assert.Equal(1, state.NextExpectedBatchId);

        var consumed = new List<int>();
        var consumer = Task.Run(async () =>
        {
            await foreach (var item in buffer.ReadAllAsync(CancellationToken.None)) consumed.Add(item);
        });

        var resent = CreateMockPayload(new[] { 3, 4, 5 });
        await state.ProcessBatchAsync(1, new ArrayMemoryOwner(resent), resent);
        buffer.Complete();
        await consumer.WaitAsync(TimeSpan.FromSeconds(5));

        // Assert: the consumer saw each item once. Anything the cut batch had already published
        // arrives a second time here, and nothing downstream can tell the copy from the original.
        Assert.Equal(new[] { 1, 2, 3, 4, 5 }, consumed);
    }

    [Fact]
    public async Task ProcessBatchAsync_DecodeCutShortByTheToken_IsACancellation_AndTheResendIsDelivered()
    {
        // MessagePack reports a cancellation met mid-decode as a serialization failure. Read as a body
        // that does not decode, it would abort a transfer that is only reconnecting.
        var buffer = new ReceiveBuffer<Tripwire>(BufferCapacity.ItemsAndBytes(1000, 1024 * 1024));
        var serializer = new MessagePackBatchSerializer<Tripwire>();
        var state = new ReceiverState(new ItemChunkSink<Tripwire>(buffer, serializer));
        using var written = new MemoryStream();
        await serializer.SerializeBatchAsync(written, [new() { Value = 1 }, new() { Value = Tripwire.Trips }, new() { Value = 3 }]);
        var payload = written.ToArray();

        using var attempt = new CancellationTokenSource();
        Tripwire.Armed = attempt;
        try
        {
            await Assert.ThrowsAnyAsync<OperationCanceledException>(
                () => state.ProcessBatchAsync(0, new ArrayMemoryOwner(payload), payload, attempt.Token));
        }
        finally
        {
            Tripwire.Armed = null;
        }
        Assert.Equal(0, state.NextExpectedBatchId);

        await state.ProcessBatchAsync(0, new ArrayMemoryOwner(payload), payload);
        buffer.Complete();
        var values = new List<int>();
        await foreach (var item in buffer.ReadAllAsync(CancellationToken.None)) values.Add(item.Value);
        Assert.Equal(new[] { 1, Tripwire.Trips, 3 }, values);
    }

    /// <summary>
    /// Cancels <see cref="Armed"/> when MessagePack sets <see cref="Trips"/> on it, which is in the
    /// middle of decoding the batch that carries it.
    /// </summary>
    public class Tripwire
    {
        public const int Trips = 2;

        public static CancellationTokenSource? Armed;

        private int _value;

        public int Value
        {
            get => _value;
            set
            {
                _value = value;
                if (value == Trips) Armed?.Cancel();
            }
        }
    }

    private static byte[] CreateMockPayload(int[] items)
    {
        // Create a simple mock payload that our MockBatchSerializer can deserialize
        using var ms = new MemoryStream();
        using var writer = new BinaryWriter(ms);
        writer.Write(items.Length);
        foreach (var item in items)
        {
            writer.Write(item);
        }
        return ms.ToArray();
    }

    /// <summary>
    /// Simple memory owner wrapper for testing.
    /// </summary>
    private class ArrayMemoryOwner : IMemoryOwner<byte>
    {
        private readonly byte[] _data;
        public bool IsDisposed { get; private set; }

        public ArrayMemoryOwner(byte[] data) => _data = data;

        public Memory<byte> Memory => _data;

        public void Dispose()
        {
            IsDisposed = true;
        }
    }

    /// <summary>
    /// Mock serializer for testing ReceiverState.
    /// </summary>
    private class MockBatchSerializer : IBatchSerializer<int>
    {
        public Task SerializeBatchAsync(Stream destination, List<int> batch, CancellationToken cancellationToken = default)
        {
            using var writer = new BinaryWriter(destination, System.Text.Encoding.UTF8, leaveOpen: true);
            writer.Write(batch.Count);
            foreach (var item in batch)
            {
                writer.Write(item);
            }
            return Task.CompletedTask;
        }

        public Task<List<int>?> DeserializeBatchAsync(Stream source, CancellationToken cancellationToken = default)
        {
            using var reader = new BinaryReader(source, System.Text.Encoding.UTF8, leaveOpen: true);
            var count = reader.ReadInt32();
            var result = new List<int>(count);
            for (int i = 0; i < count; i++)
            {
                result.Add(reader.ReadInt32());
            }
            return Task.FromResult<List<int>?>(result);
        }
    }
}
