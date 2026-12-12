using System.Buffers;
using Apache.Arrow;
using Apache.Arrow.Memory;
using Apache.Arrow.Types;
using TransportR.Client;
using TransportR.Client.Batching;
using TransportR.Serialization.Arrow;
using TransportR.Serialization.Json;
using TransportR.Serialization.MessagePack;

namespace TransportR.Tests;

/// <summary>
/// The Arrow serializer, through the protocol's own read path.
/// </summary>
/// <remarks>
/// The read path goes through <see cref="ItemChunkSink{T}.ReadBatchBodyFromMemoryAsync"/> rather
/// than calling the serializer directly, because how the body reaches it is part of what is under
/// test: it wraps the received memory in a stream, and it is that stream — not a copy of it — that
/// lets the reader allocate through a pool.
/// </remarks>
public class ArrowBatchSerializerTests
{
    private static RecordBatch Batch(int first, int count, string prefix = "v")
    {
        var ids = new Int32Array.Builder();
        var labels = new StringArray.Builder();
        for (var i = 0; i < count; i++)
        {
            ids.Append(first + i);
            labels.Append($"{prefix}{first + i}");
        }

        var schema = new Schema(
        [
            new Field("id", Int32Type.Default, nullable: false),
            new Field("label", StringType.Default, nullable: true),
        ], null);

        return new RecordBatch(schema, [ids.Build(), labels.Build()], count);
    }

    private static async Task<byte[]> WriteAsync(ArrowBatchSerializer serializer, List<RecordBatch> batches)
    {
        var buffer = new MemoryStream();
        await serializer.SerializeBatchAsync(buffer, batches);
        return buffer.ToArray();
    }

    private static Task<List<RecordBatch>?> ReadAsync(ArrowBatchSerializer serializer, byte[] bytes)
        => ItemChunkSink<RecordBatch>.ReadBatchBodyFromMemoryAsync(serializer, bytes);

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task A_Batch_Survives_The_Round_Trip(bool compress)
    {
        var serializer = new ArrowBatchSerializer(compress: compress);
        var bytes = await WriteAsync(serializer, [Batch(0, 100)]);

        var back = await ReadAsync(serializer, bytes);

        var batch = Assert.Single(back!);
        Assert.Equal(100, batch.Length);
        Assert.Equal(["id", "label"], batch.Schema.FieldsList.Select(f => f.Name).ToArray());
        Assert.Equal(0, ((Int32Array)batch.Column(0)).GetValue(0));
        Assert.Equal(99, ((Int32Array)batch.Column(0)).GetValue(99));
        Assert.Equal("v42", ((StringArray)batch.Column(1)).GetString(42));
    }

    /// <summary>
    /// Every chunk carries its own schema, so any chunk decodes on its own.
    /// </summary>
    /// <remarks>
    /// The protocol replays chunks after a cut. A serializer that sent the schema once, in the
    /// first chunk, would decode into nothing the first time that happened — and the failure would
    /// look like an empty transfer, not like a bug.
    /// </remarks>
    [Fact]
    public async Task Any_Chunk_Decodes_Without_The_Ones_Before_It()
    {
        var serializer = new ArrowBatchSerializer();

        var first = await WriteAsync(serializer, [Batch(0, 10)]);
        var second = await WriteAsync(serializer, [Batch(10, 10)]);

        // Deliberately out of order, and the second one first.
        var backSecond = Assert.Single((await ReadAsync(serializer, second))!);
        var backFirst = Assert.Single((await ReadAsync(serializer, first))!);

        Assert.Equal(10, ((Int32Array)backSecond.Column(0)).GetValue(0));
        Assert.Equal(0, ((Int32Array)backFirst.Column(0)).GetValue(0));
    }

    /// <summary>
    /// A chunk cut short is refused, not silently returned as the rows that did arrive.
    /// </summary>
    /// <remarks>
    /// This is the network form of a defect already paid for once: an Arrow stream missing only
    /// its <c>ffffffff 00000000</c> end-of-stream marker reads as a complete, shorter stream. A
    /// transport that let that through would hand a consumer a prefix of the data with no error —
    /// the exact silent loss the marker exists to prevent.
    /// </remarks>
    [Fact]
    public async Task A_Truncated_Chunk_Is_Refused()
    {
        var serializer = new ArrowBatchSerializer(compress: false);
        var complete = await WriteAsync(serializer, [Batch(0, 100)]);

        // Drop the last eight bytes: the end-of-stream marker, and nothing else.
        var truncated = complete[..^8];

        await Assert.ThrowsAnyAsync<Exception>(() => ReadAsync(serializer, truncated));
    }

    /// <summary>
    /// A chunk cut so early that not even its schema arrived is still a cut, not an empty chunk.
    /// </summary>
    /// <remarks>
    /// This is the dangerous middle. An empty chunk and a cut one both end without the marker, and
    /// the rule that separates them is whether any bytes arrived at all — so a chunk cut down to a
    /// handful of bytes is exactly where a rule stated one notch too loosely ("nothing decoded
    /// means empty") would report data loss as a routine flush.
    /// </remarks>
    [Fact]
    public async Task A_Chunk_Cut_Before_Its_Schema_Is_Still_A_Cut()
    {
        var serializer = new ArrowBatchSerializer(compress: false);
        var complete = await WriteAsync(serializer, [Batch(0, 100)]);

        await Assert.ThrowsAnyAsync<Exception>(() => ReadAsync(serializer, complete[..12]));
    }

    [Fact]
    public async Task Several_Batches_Of_One_Shape_Travel_In_One_Chunk()
    {
        var serializer = new ArrowBatchSerializer();
        var bytes = await WriteAsync(serializer, [Batch(0, 5), Batch(5, 5)]);

        var back = await ReadAsync(serializer, bytes);

        Assert.Equal(2, back!.Count);
        Assert.Equal(0, ((Int32Array)back[0].Column(0)).GetValue(0));
        Assert.Equal(5, ((Int32Array)back[1].Column(0)).GetValue(0));
    }

    /// <summary>
    /// One chunk is one IPC stream, so two schemas in one chunk is refused rather than truncated.
    /// </summary>
    [Fact]
    public async Task Two_Schemas_In_One_Chunk_Are_Refused()
    {
        var other = new RecordBatch(
            new Schema([new Field("different", StringType.Default, nullable: true)], null),
            [new StringArray.Builder().Append("x").Build()],
            1);

        var serializer = new ArrowBatchSerializer();

        await Assert.ThrowsAsync<InvalidOperationException>(
            () => WriteAsync(serializer, [Batch(0, 5), other]));
    }

    /// <summary>One row of zeroes in a column of a fixed-width type.</summary>
    private static ArrayData OneValue(FixedWidthType type) =>
        new(type, 1, 0, 0, [ArrowBuffer.Empty, new ArrowBuffer(new byte[type.BitWidth / 8])]);

    private static ArrayData OneListOf(ArrayData item) =>
        new(new ListType(new Field("item", item.DataType, nullable: true)), 1, 0, 0,
            [ArrowBuffer.Empty, new ArrowBuffer.Builder<int>().Append(0).Append(item.Length).Build()], [item]);

    private static ArrayData OneStructOf(params (string Name, ArrayData Values)[] fields) =>
        new(new StructType(fields.Select(f => new Field(f.Name, f.Values.DataType, nullable: true)).ToArray()), 1, 0, 0,
            [ArrowBuffer.Empty], fields.Select(f => f.Values).ToArray());

    private static RecordBatch OneColumn(ArrayData values) => new(
        new Schema([new Field("c", values.DataType, nullable: true)], null), [ArrowArrayFactory.BuildArray(values)], values.Length);

    /// <summary>
    /// A stream declares its schema once, so the second batch would be read with the unit, the scale or
    /// the width of the first: wrong values, and no error.
    /// </summary>
    [Theory]
    [InlineData("timestamp unit")]
    [InlineData("timestamp zone")]
    [InlineData("duration unit")]
    [InlineData("decimal scale")]
    [InlineData("binary width")]
    [InlineData("unit inside a list")]
    [InlineData("order inside a struct")]
    public async Task Two_Types_A_Parameter_Apart_In_One_Chunk_Are_Refused(string difference)
    {
        static ArrayData At(TimeUnit unit, string zone = "UTC") => OneValue(new TimestampType(unit, zone));
        var (first, second) = difference switch
        {
            "timestamp unit" => (At(TimeUnit.Second), At(TimeUnit.Millisecond)),
            "timestamp zone" => (At(TimeUnit.Second), At(TimeUnit.Second, "Europe/Paris")),
            "duration unit" => (OneValue(DurationType.Second), OneValue(DurationType.Millisecond)),
            "decimal scale" => (OneValue(new Decimal128Type(18, 2)), OneValue(new Decimal128Type(18, 4))),
            "binary width" => (OneValue(new FixedSizeBinaryType(8)), OneValue(new FixedSizeBinaryType(16))),
            "unit inside a list" => (OneListOf(At(TimeUnit.Second)), OneListOf(At(TimeUnit.Millisecond))),
            "order inside a struct" => (
                OneStructOf(("debit", OneValue(Int64Type.Default)), ("credit", OneValue(Int64Type.Default))),
                OneStructOf(("credit", OneValue(Int64Type.Default)), ("debit", OneValue(Int64Type.Default)))),
            _ => throw new ArgumentOutOfRangeException(nameof(difference)),
        };

        var refusal = await Assert.ThrowsAsync<InvalidOperationException>(
            () => WriteAsync(new ArrowBatchSerializer(), [OneColumn(first), OneColumn(second)]));

        Assert.Contains("two different schemas", refusal.Message);
    }

    private static ArrayData Labels(params string[] values)
    {
        var dictionary = new StringArray.Builder().AppendRange(values).Build();
        var indices = new Int32Array.Builder().AppendRange(Enumerable.Range(0, values.Length)).Build();
        return new DictionaryArray(new DictionaryType(new Int32Type(), new StringType(), ordered: false), indices, dictionary).Data;
    }

    private static string[] LabelsOf(ArrayData column)
    {
        var read = new DictionaryArray(column);
        return Enumerable.Range(0, read.Length)
            .Select(i => ((StringArray)read.Dictionary).GetString(((Int32Array)read.Indices).GetValue(i)!.Value))
            .ToArray();
    }

    /// <summary>
    /// A stream carries the dictionaries of its first batch only, so the second batch's labels would be
    /// looked up in them: other labels, and no error.
    /// </summary>
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task Two_Dictionaries_In_One_Chunk_Are_Refused(bool nested)
    {
        RecordBatch Make(params string[] values) =>
            OneColumn(nested ? OneStructOf(("label", Labels(values).Slice(0, 1))) : Labels(values));

        var refusal = await Assert.ThrowsAsync<InvalidOperationException>(
            () => WriteAsync(new ArrowBatchSerializer(), [Make("red", "green"), Make("blue", "black")]));

        Assert.Contains("dictionaries", refusal.Message);
    }

    [Fact]
    public async Task Batches_With_Equal_Dictionaries_Travel_Together()
    {
        var serializer = new ArrowBatchSerializer();
        var shared = Labels("red", "green");

        var back = await ReadAsync(serializer, await WriteAsync(serializer,
            [OneColumn(Labels("red", "green")), OneColumn(Labels("red", "green")), OneColumn(shared.Slice(1, 1))]));

        Assert.Equal([["red", "green"], ["red", "green"], ["green"]], back!.Select(b => LabelsOf(b.Column(0).Data)));
    }

    /// <summary>
    /// The counterpart of the refusals: each batch builds its schema and its types anew, as a producer
    /// that makes one batch at a time does, and writes metadata of its own.
    /// </summary>
    [Fact]
    public async Task Batches_Of_One_Shape_Travel_Together_Whoever_Built_Their_Schema()
    {
        static RecordBatch Make(int id, string rows)
        {
            var columns = new[]
            {
                OneValue(new TimestampType(TimeUnit.Millisecond, "UTC")),
                OneValue(new Decimal128Type(18, 4)),
                OneValue(new FixedSizeBinaryType(16)),
                OneListOf(OneStructOf(("at", OneValue(new Time64Type(TimeUnit.Nanosecond))), ("amount", OneValue(new Decimal256Type(40, 6))))),
            };
            var ids = new Int32Array.Builder().Append(id).Build();
            return new RecordBatch(
                new Schema(
                    [
                        new Field("id", new Int32Type(), nullable: false, [new("rows", rows)]),
                        .. columns.Select((c, i) => new Field($"c{i}", c.DataType, nullable: true)),
                    ],
                    [new("rows", rows)]),
                [ids, .. columns.Select(ArrowArrayFactory.BuildArray)],
                1);
        }

        var serializer = new ArrowBatchSerializer();
        var back = await ReadAsync(serializer, await WriteAsync(serializer, [Make(1, "0-1"), Make(2, "1-2")]));

        Assert.Equal([1, 2], back!.Select(b => ((Int32Array)b.Column(0)).GetValue(0)!.Value));
    }

    [Fact]
    public async Task An_Empty_Chunk_Reads_Back_As_Nothing()
    {
        var serializer = new ArrowBatchSerializer();
        var bytes = await WriteAsync(serializer, []);

        Assert.Null(await ReadAsync(serializer, bytes));
    }

    /// <summary>
    /// The off-heap memory of a sent batch is released once it is written.
    /// </summary>
    /// <remarks>
    /// Arrow buffers are native, so a batch nobody disposes is not a leak the GC reports — it is
    /// RSS reclaimed only when a finalizer eventually runs. The sender keeps the serialized bytes
    /// for a resend, never the batch, so this is the last place that could release it.
    /// </remarks>
    [Fact]
    public async Task A_Sent_Batch_Releases_Its_Memory()
    {
        var pool = new CountingAllocator();
        var serializer = new ArrowBatchSerializer(pool);

        var ids = new Int32Array.Builder();
        for (var i = 0; i < 1000; i++) ids.Append(i);
        var batch = new RecordBatch(
            new Schema([new Field("id", Int32Type.Default, nullable: false)], null),
            [ids.Build(pool)],
            1000);

        Assert.True(pool.Allocated > 0, "the test allocated nothing, so it proves nothing");

        await WriteAsync(serializer, [batch]);

        Assert.Equal(pool.Allocated, pool.Released);
    }

    /// <summary>
    /// The serializer owns the batches from the call on, whether or not it can write them.
    /// </summary>
    [Fact]
    public async Task A_Refused_Chunk_Releases_Its_Batches()
    {
        var pool = new CountingAllocator();
        RecordBatch Single(string column) => new(
            new Schema([new Field(column, Int32Type.Default, nullable: false)], null), [new Int32Array.Builder().Append(1).Build(pool)], 1);

        await Assert.ThrowsAsync<InvalidOperationException>(
            () => WriteAsync(new ArrowBatchSerializer(pool), [Single("a"), Single("b")]));

        Assert.True(pool.Allocated > 0, "the test allocated nothing, so it proves nothing");
        Assert.Equal(pool.Allocated, pool.Released);
    }

    [Fact]
    public void A_Type_It_Does_Not_Carry_Is_Refused_By_The_Compiler()
    {
        // This replaces a test that asserted a NotSupportedException on a List<string>: that call
        // does not compile any more, which is the whole point of closing the interface. What is
        // still worth pinning is that the closure is the only one — a serializer that also
        // satisfied IBatchSerializer of some other type would put the runtime failure back.
        var carried = typeof(ArrowBatchSerializer).GetInterfaces()
            .Where(i => i.IsGenericType && i.GetGenericTypeDefinition() == typeof(IBatchSerializer<>))
            .Select(i => i.GetGenericArguments()[0])
            .ToArray();

        Assert.Equal([typeof(RecordBatch)], carried);
    }

    [Fact]
    public async Task An_Abandoned_ItemChunkSink_Disposes_Unread_RecordBatches()
    {
        var pool = new CountingAllocator();
        var serializer = new ArrowBatchSerializer(pool);
        var bytes = await WriteAsync(new ArrowBatchSerializer(), [Batch(0, 100)]);

        var sink = new ItemChunkSink<RecordBatch>(new ReceiveBuffer<RecordBatch>(capacity: null), serializer);
        using var owner = MemoryPool<byte>.Shared.Rent(bytes.Length);
        bytes.CopyTo(owner.Memory);
        await sink.WriteAsync(owner, owner.Memory[..bytes.Length], CancellationToken.None);

        Assert.True(pool.Allocated > 0, "the test allocated nothing, so it proves nothing");
        Assert.Equal(0, pool.Released);

        sink.Complete();
        sink.DiscardUnread();

        Assert.Equal(pool.Allocated, pool.Released);
    }

    [Fact]
    public async Task A_Completed_Buffer_Under_ItemChunkSink_Write_Releases_Decoded_Batches_And_Wire_Owner_Once()
    {
        var pool = new CountingAllocator();
        var serializer = new ArrowBatchSerializer(pool);
        var bytes = await WriteAsync(new ArrowBatchSerializer(), [Batch(0, 100)]);

        var buffer = new ReceiveBuffer<RecordBatch>(capacity: null);
        var sink = new ItemChunkSink<RecordBatch>(buffer, serializer);
        var state = new ReceiverState(sink);
        buffer.Complete();

        var owner = new CountingOwner(bytes);
        await Assert.ThrowsAsync<System.Threading.Channels.ChannelClosedException>(
            () => state.ProcessBatchAsync(0, owner, owner.Memory));

        Assert.True(pool.Allocated > 0, "the test allocated nothing, so it proves nothing");
        Assert.Equal(pool.Allocated, pool.Released);
        Assert.Equal(1, owner.Disposals);
    }

    [Fact]
    public async Task Serializers_PropagateCancellationToken_AndUnrequestedDecoderCancellationStillWrapsAsUndecodable()
    {
        using var cancelled = new CancellationTokenSource();
        await cancelled.CancelAsync();

        var arrow = new ArrowBatchSerializer();
        var arrowBytes = await WriteAsync(arrow, [Batch(0, 2)]);
        await Assert.ThrowsAnyAsync<OperationCanceledException>(
            () => arrow.SerializeBatchAsync(new MemoryStream(), [Batch(0, 1)], cancelled.Token));
        await Assert.ThrowsAnyAsync<OperationCanceledException>(
            () => ItemChunkSink<RecordBatch>.ReadBatchBodyFromMemoryAsync(arrow, arrowBytes, cancelled.Token));

        var json = new JsonBatchSerializer<string>();
        using var jsonWire = new MemoryStream();
        await json.SerializeBatchAsync(jsonWire, ["a", "b"]);
        await Assert.ThrowsAnyAsync<OperationCanceledException>(
            () => json.SerializeBatchAsync(new MemoryStream(), ["a"], cancelled.Token));
        await Assert.ThrowsAnyAsync<OperationCanceledException>(
            () => ItemChunkSink<string>.ReadBatchBodyFromMemoryAsync(json, jsonWire.ToArray(), cancelled.Token));

        var msgpack = new MessagePackBatchSerializer<string>();
        using var msgpackWire = new MemoryStream();
        await msgpack.SerializeBatchAsync(msgpackWire, ["a", "b"]);
        await Assert.ThrowsAnyAsync<OperationCanceledException>(
            () => msgpack.SerializeBatchAsync(new MemoryStream(), ["a"], cancelled.Token));
        await Assert.ThrowsAnyAsync<OperationCanceledException>(
            () => ItemChunkSink<string>.ReadBatchBodyFromMemoryAsync(msgpack, msgpackWire.ToArray(), cancelled.Token));

        await Assert.ThrowsAsync<UndecodableBatchException>(
            () => ItemChunkSink<string>.ReadBatchBodyFromMemoryAsync(new SelfCancellingDecoder(), new byte[] { 1, 2, 3 }, CancellationToken.None));
    }

    private sealed class SelfCancellingDecoder : IBatchSerializer<string>
    {
        public Task SerializeBatchAsync(Stream destination, List<string> batch, CancellationToken cancellationToken = default)
            => Task.CompletedTask;

        public Task<List<string>?> DeserializeBatchAsync(Stream source, CancellationToken cancellationToken = default)
            => throw new OperationCanceledException("Decoder threw OCE on its own.");
    }
}

/// <summary>Counts what Arrow takes and gives back, so a missing dispose is visible.</summary>
internal sealed class CountingAllocator : MemoryAllocator
{
    public long Allocated;
    public long Released;

    protected override IMemoryOwner<byte> AllocateInternal(int length, out int bytesAllocated)
    {
        var inner = System.Buffers.MemoryPool<byte>.Shared.Rent(length);
        bytesAllocated = length;
        Interlocked.Add(ref Allocated, length);
        return new Tracked(this, inner, length);
    }

    private sealed class Tracked(CountingAllocator owner, IMemoryOwner<byte> inner, int length) : IMemoryOwner<byte>
    {
        private int _disposed;
        public Memory<byte> Memory => inner.Memory[..length];

        public void Dispose()
        {
            if (Interlocked.Exchange(ref _disposed, 1) != 0) return;
            Interlocked.Add(ref owner.Released, length);
            inner.Dispose();
        }
    }
}
