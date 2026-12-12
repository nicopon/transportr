using Apache.Arrow;
using Apache.Arrow.Memory;
using TransportR.Client;

namespace TransportR.Serialization.Arrow;

/// <summary>Apache Arrow serialization, for a client that carries record batches.</summary>
public static class TransportRClientBuilderArrowExtensions
{
    /// <summary>
    /// Configures the client to carry Apache Arrow record batches.
    /// </summary>
    /// <param name="builder">The client builder.</param>
    /// <param name="allocator">
    /// Where deserialized buffers come from. Supplying one makes received batches observable by a
    /// tracking pool; the default is Arrow's native allocator.
    /// </param>
    /// <param name="compress">Compress record batch bodies (LZ4 frame). On by default.</param>
    /// <remarks>
    /// Only offered on a builder carrying <see cref="RecordBatch"/>. That is the point: on any
    /// other item type this method does not exist, so the mismatch is a compile error instead of
    /// a client that builds and dies on its first batch. Sets the default batch size to <c>1</c>
    /// (unless <see cref="TransportRClientBuilder{T}.WithBatchSize"/> is called) because each chunk
    /// is a self-contained IPC stream requiring matching schemas and dictionaries across batches in
    /// the same chunk.
    /// </remarks>
    public static TransportRClientBuilder<RecordBatch> WithArrowSerialization(
        this TransportRClientBuilder<RecordBatch> builder,
        MemoryAllocator? allocator = null,
        bool compress = true)
        => builder
            .WithSerializer(maxBatchBytes => new ArrowBatchSerializer(allocator, compress, maxBatchBytes))
            .WithDefaultBatchSize(1);
}
