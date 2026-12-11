using TransportR.Client;

namespace TransportR.Serialization.MessagePack;

/// <summary>MessagePack serialization, for a client of any item type.</summary>
public static class TransportRClientBuilderMessagePackExtensions
{
    /// <summary>
    /// Configures the client to use MessagePack for serialization, compressed with LZ4.
    /// </summary>
    /// <param name="builder">The client builder.</param>
    /// <param name="useAnnotations">
    /// False, the default, needs nothing of <typeparamref name="T"/>: its public properties travel by name. True is for
    /// a type annotated with <c>[MessagePackObject]</c> and <c>[Key(n)]</c>, whose integer keys are shorter on the wire.
    /// Both ends of a transfer must use the same setting.
    /// </param>
    /// <returns>The builder instance.</returns>
    public static TransportRClientBuilder<T> WithMessagePackSerialization<T>(this TransportRClientBuilder<T> builder, bool useAnnotations = false)
    {
        return builder.WithSerializerFactory(maxBatchBytes => new MessagePackBatchSerializer<T>(useAnnotations, maxBatchBytes));
    }
}
