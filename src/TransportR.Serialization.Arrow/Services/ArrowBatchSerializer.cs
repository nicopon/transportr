using Apache.Arrow;
using Apache.Arrow.Compression;
using Apache.Arrow.Ipc;
using Apache.Arrow.Memory;
using TransportR.Client;
using TransportR.Client.Configuration;
using TransportR.Serialization.Arrow.Services;

namespace TransportR.Serialization.Arrow;

/// <summary>
/// Moves Apache Arrow <see cref="RecordBatch"/> payloads over TransportR, as Arrow IPC.
/// </summary>
/// <remarks>
/// <para>
/// <b>Every chunk is a complete IPC stream</b> — schema, batches, end-of-stream marker — not a
/// fragment of one. The protocol deserializes chunks independently and replays them after a cut,
/// so a chunk that depended on a schema sent once at the start would decode into nothing after the
/// first cut. Repeating the schema is the price of that independence, and it is small next to a
/// batch.
/// </para>
///
/// <para>
/// <b>The end-of-stream marker is why a truncated chunk is refused rather than silently short.</b>
/// An Arrow stream that stops without <c>ffffffff 00000000</c> is not distinguishable from a
/// complete one by row count alone, and a reader that treats a clean EOF as the end returns a
/// prefix of the data at exit 0. Writing the marker on every chunk is what lets the other end tell
/// the two apart; a cut transfer is separately caught by the protocol's own completion sequence.
/// </para>
///
/// <para>
/// <b>This serializer OWNS the batches it is given, and disposes them once written.</b> That is
/// unlike the POCO serializers, and it is not a liberty: a <see cref="RecordBatch"/> holds
/// off-heap memory that something must release, and this is the only place that knows the batch
/// has been written. The sender does not re-serialize on a resend — <c>_unackedBatches</c> holds
/// the serialized BYTES, so a replay never comes back here — which is what makes disposing here
/// safe rather than a use-after-free waiting for a retry.
/// </para>
///
/// <para>
/// <b>Ownership of what comes back.</b> Deserialization allocates through the supplied
/// <see cref="MemoryAllocator"/>, so received batches are observable by a tracking pool — the
/// interface hands this a <see cref="Stream"/> and Arrow's stream reader takes an allocator, so
/// nothing here has to choose between a copy and losing that. Each batch returned is owned by the
/// caller.
/// </para>
///
/// <para>
/// <b>The buffers a batch announces are bounded.</b> A batch whose buffers add up to more than the
/// bound given at construction is refused at the request for the buffer that crosses it, before that
/// buffer is allocated. A serializer built through the public constructor, which is the one a host
/// passes to <c>WithSerializer</c>, keeps the 256 MiB default and not the figure of
/// <c>WithMaxBatchBytes</c>: <c>WithArrowSerialization</c> is the one that carries that figure.
/// </para>
///
/// <para>
/// <b>This closes <see cref="IBatchSerializer{T}"/> over <see cref="RecordBatch"/> rather than
/// carrying the item type per call.</b> It is the reason the interface is typed at all: this
/// serializer cannot be generic, so on a per-call generic contract it could only refuse a wrong
/// item type by throwing at the first batch, on a worker thread. Closed here, a client built on
/// the wrong item type does not compile.
/// </para>
/// </remarks>
public sealed class ArrowBatchSerializer : IBatchSerializer<RecordBatch>
{
    // One factory for the whole serializer: the interface requires implementations to be
    // thread-safe, and building a codec per chunk would allocate on the hot path.
    private static readonly CompressionCodecFactory _codecs = new();

    private readonly MemoryAllocator _allocator;
    private readonly IpcOptions _options;
    private readonly int _maxDecompressedBytes;

    /// <param name="allocator">
    /// Where deserialized buffers come from. Passing one is what makes received batches
    /// observable; the default is Arrow's own native allocator.
    /// </param>
    /// <param name="compress">
    /// Whether to compress record batch bodies (Arrow IPC compression, LZ4 frame). The hub
    /// forwards an opaque payload either way — this is a decision between the two ends.
    /// </param>
    public ArrowBatchSerializer(MemoryAllocator? allocator = null, bool compress = true)
        : this(allocator, compress, ClientOptions.DefaultMaxBatchBytes)
    {
    }

    internal ArrowBatchSerializer(MemoryAllocator? allocator, bool compress, int maxDecompressedBytes)
    {
        _maxDecompressedBytes = maxDecompressedBytes;
        _allocator = allocator ?? new NativeMemoryAllocator();
        _options = new IpcOptions
        {
            WriteLegacyIpcFormat = false,
            CompressionCodec = compress ? CompressionCodecType.Lz4Frame : null,
            CompressionCodecFactory = compress ? _codecs : null,
        };
    }

    /// <inheritdoc />
    public async Task SerializeBatchAsync(Stream destination, List<RecordBatch> batches, CancellationToken cancellationToken = default)
    {
        if (batches.Count == 0) return;

        try
        {
            cancellationToken.ThrowIfCancellationRequested();
            RequireOneSchema(batches);
            RequireOneSetOfDictionaries(batches);

            using var writer = new ArrowStreamWriter(destination, batches[0].Schema, leaveOpen: true, _options);
            foreach (var recordBatch in batches)
                await writer.WriteRecordBatchAsync(recordBatch, cancellationToken).ConfigureAwait(false);

            // Not optional: this is the marker that tells a reader the stream ended because it was
            // finished, rather than because the bytes stopped arriving.
            await writer.WriteEndAsync(cancellationToken).ConfigureAwait(false);
        }
        finally
        {
            // In the finally, so a chunk refused or a write that throws still releases the off-heap
            // memory. Nothing downstream holds these: the bytes are what gets kept for a resend.
            foreach (var recordBatch in batches) recordBatch.Dispose();
        }
    }

    /// <inheritdoc />
    public async Task<List<RecordBatch>?> DeserializeBatchAsync(Stream source, CancellationToken cancellationToken = default)
    {
        cancellationToken.ThrowIfCancellationRequested();
        var batches = new List<RecordBatch>();
        var probe = new ArrowStreamTerminationProbe(source);
        var reader = new ArrowStreamReader(probe, new BoundedAllocator(_allocator, _maxDecompressedBytes), _codecs, leaveOpen: true);

        try
        {
            while (await reader.ReadNextRecordBatchAsync(cancellationToken).ConfigureAwait(false) is { } recordBatch)
                batches.Add(recordBatch);
        }
        catch
        {
            // A batch refused part way through a chunk leaves the ones before it decoded, and their
            // buffers are nobody else's to release.
            foreach (var decoded in batches) decoded.Dispose();
            throw;
        }

        // A chunk that stopped before its end-of-stream marker is NOT a shorter chunk. Without
        // this the rows that arrived are returned and the transfer reports success, which is the
        // silent loss the marker exists to prevent.
        if (probe.SourceRanDry && probe.BytesRead > 0)
        {
            foreach (var orphan in batches) orphan.Dispose();
            throw new EndOfStreamException(
                "An Arrow chunk ended without its end-of-stream marker: it was cut in transit. "
              + $"{batches.Count} batch(es) had been decoded and are discarded rather than "
              + "delivered as if they were the whole chunk.");
        }

        // Null means "nothing here", which the protocol treats as an empty chunk. An empty list
        // would mean the same thing but costs a caller an allocation to discover it.
        if (batches.Count == 0) return null;

        return batches;
    }

    /// <summary>
    /// Refuses a chunk whose batches do not share one schema. The stream declares the first batch's
    /// and a reader decodes every other by it: one that differs by a unit or a scale would give wrong
    /// values, and no error.
    /// </summary>
    private static void RequireOneSchema(List<RecordBatch> batches)
    {
        byte[]? declared = null;
        for (var i = 1; i < batches.Count; i++)
        {
            // The batches of one source usually share the instance.
            if (ReferenceEquals(batches[i].Schema, batches[i - 1].Schema)) continue;

            declared ??= Declaration(batches[0].Schema);
            if (!Declaration(batches[i].Schema).AsSpan().SequenceEqual(declared))
                throw new InvalidOperationException(
                    "An Arrow chunk holds batches of two different schemas. One chunk is one IPC stream, so they "
                  + "cannot travel together; a batch size of 1 gives each record batch its own chunk.");
        }
    }

    /// <summary>
    /// What a stream opened for this schema declares: every type with its parameters, at every depth.
    /// Compared as bytes because Apache.Arrow exposes no equality of types.
    /// </summary>
    /// <remarks>
    /// The metadata of the schema and of its columns is left out: it changes no value, and a producer
    /// may write its own on every batch.
    /// </remarks>
    private static byte[] Declaration(Schema schema)
    {
        var columns = schema.FieldsList.Select(field => new Field(field.Name, field.DataType, field.IsNullable));
        using var declaration = new MemoryStream();
        using var writer = new ArrowStreamWriter(declaration, new Schema(columns, metadata: null), leaveOpen: true);
        writer.WriteStart();
        return declaration.ToArray();
    }

    /// <summary>
    /// Refuses a chunk whose batches do not share their dictionaries. The writer puts the first batch's
    /// in the stream and no other, so a reader would look every other batch's values up in them: wrong
    /// values, and no error.
    /// </summary>
    /// <remarks>Called once the schemas are known to agree: the columns then have the same shape.</remarks>
    private static void RequireOneSetOfDictionaries(List<RecordBatch> batches)
    {
        for (var i = 1; i < batches.Count; i++)
            for (var column = 0; column < batches[i].ColumnCount; column++)
                if (!SameDictionaries(batches[0].Column(column).Data, batches[i].Column(column).Data))
                    throw new InvalidOperationException(
                        "An Arrow chunk holds batches with different dictionaries. One chunk is one IPC stream, which carries "
                      + "those of its first batch only; a batch size of 1 gives each record batch its own chunk.");
    }

    private static bool SameDictionaries(ArrayData left, ArrayData right) =>
        SameValues(left.Dictionary, right.Dictionary) && Pairwise(left.Children, right.Children, SameDictionaries);

    /// <summary>
    /// Whether two arrays hold the same bytes. Two that spell the same values otherwise, one being a
    /// slice for instance, are told apart: the chunk is then refused, where the reverse would be a
    /// silent loss.
    /// </summary>
    private static bool SameValues(ArrayData? left, ArrayData? right)
    {
        if (ReferenceEquals(left, right)) return true;
        if (left is null || right is null) return false;

        return left.Length == right.Length
            && left.Offset == right.Offset
            && Pairwise(left.Buffers, right.Buffers, (a, b) => a.Span.SequenceEqual(b.Span))
            && Pairwise(left.Children, right.Children, SameValues)
            && SameValues(left.Dictionary, right.Dictionary);
    }

    private static bool Pairwise<TPart>(TPart[]? left, TPart[]? right, Func<TPart, TPart, bool> same)
    {
        var leftLength = left?.Length ?? 0;
        var rightLength = right?.Length ?? 0;
        if (leftLength != rightLength) return false;

        for (var i = 0; i < leftLength; i++)
        {
            if (!same(left![i], right![i])) return false;
        }

        return true;
    }
}
