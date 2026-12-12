using Microsoft.Extensions.Logging;
using TransportR.Client.Builder;
using TransportR.Client.Internal;

namespace TransportR.Client;

/// <summary>
/// A fluent builder for configuring and creating a <see cref="ByteStreamClient"/>, which transfers a
/// stream of bytes instead of serialized items.
/// </summary>
/// <remarks>
/// It has no serializer, no item batch size and no receive bound in items, so that a setting that
/// means something only for items is not an overload that exists: the mismatch is a compile error rather
/// than a refusal at <see cref="Build"/>.
/// </remarks>
public sealed class ByteStreamClientBuilder
{
    private readonly ClientBuilderState _state = new();
    private readonly int _batchBytes;

    /// <param name="batchBytes">
    /// The size, in bytes, at which a batch is cut. It sets what an acknowledgement, a send window slot
    /// and a resend cover, so the sender holds at most this much times <c>WithMaxInFlightBatches</c>. There
    /// is no default: the right figure depends on the use. For continuous streaming on WAN or cloud
    /// links, 256 KB or 512 KB is recommended: 512 KB is the largest write the client sends at once.
    /// At most <c>int.MaxValue - 4</c>, a batch and its 4-byte length being held in one <c>int</c>, and
    /// at most <see cref="WithMaxBatchBytes"/> (256 MiB by default) once <see cref="Build"/> runs.
    /// </param>
    /// <exception cref="ArgumentOutOfRangeException">
    /// <paramref name="batchBytes"/> is zero or less, or more than <c>int.MaxValue - 4</c>.
    /// </exception>
    public ByteStreamClientBuilder(int batchBytes)
    {
        ValidateBatchBytes(batchBytes);
        _batchBytes = batchBytes;
    }

    internal static void ValidateBatchBytes(int batchBytes)
    {
        ArgumentOutOfRangeException.ThrowIfLessThanOrEqual(batchBytes, 0, nameof(batchBytes));
        // A batch is its body and the 4 bytes of its length, held in one int.
        ArgumentOutOfRangeException.ThrowIfGreaterThan(batchBytes, int.MaxValue - sizeof(int), nameof(batchBytes));
    }

    /// <inheritdoc cref="TransportRClientBuilder{T}.WithUrl"/>
    public ByteStreamClientBuilder WithUrl(string url)
    {
        _state.SetUrl(url);
        return this;
    }

    /// <inheritdoc cref="TransportRClientBuilder{T}.WithClientId"/>
    public ByteStreamClientBuilder WithClientId(Guid clientId)
    {
        _state.SetClientId(clientId);
        return this;
    }

    /// <inheritdoc cref="TransportRClientBuilder{T}.WithBatchTimeout"/>
    public ByteStreamClientBuilder WithBatchTimeout(TimeSpan timeout)
    {
        _state.SetBatchTimeout(timeout);
        return this;
    }

    /// <inheritdoc cref="TransportRClientBuilder{T}.WithAcknowledgementTimeout"/>
    public ByteStreamClientBuilder WithAcknowledgementTimeout(TimeSpan timeout)
    {
        _state.SetAcknowledgementTimeout(timeout);
        return this;
    }

    /// <inheritdoc cref="TransportRClientBuilder{T}.WithHandshakeTimeout"/>
    public ByteStreamClientBuilder WithHandshakeTimeout(TimeSpan timeout)
    {
        _state.SetHandshakeTimeout(timeout);
        return this;
    }

    /// <inheritdoc cref="TransportRClientBuilder{T}.WithMaxInFlightBatches"/>
    public ByteStreamClientBuilder WithMaxInFlightBatches(int max)
    {
        _state.SetMaxInFlightBatches(max);
        return this;
    }

    /// <summary>
    /// Bounds what the receiver holds for a consumer that is behind. Unbounded by default — the
    /// counterpart of <see cref="WithMaxInFlightBatches"/> at the other end of the transfer.
    /// </summary>
    /// <remarks>
    /// Raise the figure for throughput on a fast consumer, lower it to cap the receiver's footprint. See
    /// <see cref="BufferCapacity"/> for what a wire byte does and does not measure.
    /// </remarks>
    /// <param name="maxBytes">Maximum buffered wire bytes.</param>
    public ByteStreamClientBuilder WithReceiveCapacity(long maxBytes)
    {
        _state.SetReceiveCapacity(BufferCapacity.Bytes(maxBytes));
        return this;
    }

    /// <inheritdoc cref="TransportRClientBuilder{T}.WithMaxBatchBytes"/>
    public ByteStreamClientBuilder WithMaxBatchBytes(int maxBytes)
    {
        _state.SetMaxBatchBytes(maxBytes);
        return this;
    }

    /// <inheritdoc cref="TransportRClientBuilder{T}.WithLoggerFactory"/>
    public ByteStreamClientBuilder WithLoggerFactory(ILoggerFactory loggerFactory)
    {
        _state.SetLoggerFactory(loggerFactory);
        return this;
    }

    /// <inheritdoc cref="TransportRClientBuilder{T}.WithTimeProvider"/>
    public ByteStreamClientBuilder WithTimeProvider(TimeProvider timeProvider)
    {
        _state.SetTimeProvider(timeProvider);
        return this;
    }

    /// <inheritdoc cref="TransportRClientBuilder{T}.WithAccessToken"/>
    public ByteStreamClientBuilder WithAccessToken(string token)
    {
        _state.SetAccessToken(token);
        return this;
    }

    /// <inheritdoc cref="TransportRClientBuilder{T}.WithTokenProvider"/>
    public ByteStreamClientBuilder WithTokenProvider(Func<CancellationToken, Task<string>> provider)
    {
        _state.SetTokenProvider(provider);
        return this;
    }

    /// <inheritdoc cref="TransportRClientBuilder{T}.WithTokenProviderFactory"/>
    internal ByteStreamClientBuilder WithTokenProviderFactory(
        Func<HttpMessageHandler, ILoggerFactory, TimeProvider, (Func<CancellationToken, Task<string>> Provider, IDisposable? Lifetime)> factory)
    {
        _state.SetTokenProviderFactory(factory);
        return this;
    }

    /// <inheritdoc cref="TransportRClientBuilder{T}.WithTokenRefreshThreshold"/>
    public ByteStreamClientBuilder WithTokenRefreshThreshold(TimeSpan threshold)
    {
        _state.SetTokenRefreshThreshold(threshold);
        return this;
    }

    /// <inheritdoc cref="TransportRClientBuilder{T}.WithWriteTransport"/>
    public ByteStreamClientBuilder WithWriteTransport(WriteTransportPolicy policy)
    {
        _state.SetWriteTransport(policy);
        return this;
    }

    /// <inheritdoc cref="TransportRClientBuilder{T}.WithWriteTransportProbe"/>
    public ByteStreamClientBuilder WithWriteTransportProbe()
    {
        _state.EnableWriteTransportProbe();
        return this;
    }

    /// <inheritdoc cref="TransportRClientBuilder{T}.ConfigureHttpHandler"/>
    public ByteStreamClientBuilder ConfigureHttpHandler(Action<SocketsHttpHandler> configure)
    {
        _state.SetHttpHandlerConfiguration(configure);
        return this;
    }

    /// <inheritdoc cref="TransportRClientBuilder{T}.WithHttpMessageHandler"/>
    public ByteStreamClientBuilder WithHttpMessageHandler(HttpMessageHandler handler, bool disposeHandler = false)
    {
        _state.SetHttpMessageHandler(handler, disposeHandler);
        return this;
    }

    /// <inheritdoc cref="TransportRClientBuilder{T}.WithEndToEndEncryption()"/>
    public ByteStreamClientBuilder WithEndToEndEncryption()
    {
        _state.SetEndToEndEncryption();
        return this;
    }

    /// <inheritdoc cref="TransportRClientBuilder{T}.WithEndToEndEncryption(Func{Guid, byte[]})"/>
    public ByteStreamClientBuilder WithEndToEndEncryption(Func<Guid, byte[]?> preSharedKey)
    {
        _state.SetEndToEndEncryption(preSharedKey);
        return this;
    }

    /// <summary>
    /// Builds the <see cref="ByteStreamClient"/>.
    /// </summary>
    /// <exception cref="InvalidOperationException">
    /// The batch size given to the constructor is above <see cref="WithMaxBatchBytes"/>.
    /// </exception>
    public ByteStreamClient Build()
    {
        // A receiver at the same bound would refuse every full batch: refused here, before the first.
        if (_batchBytes > _state.MaxBatchBytes)
            throw new InvalidOperationException(
                $"The batch size ({_batchBytes} bytes) is over WithMaxBatchBytes ({_state.MaxBatchBytes} bytes).");

        var logger = _state.CreateLogger<ByteStreamClient>();
        var wiring = _state.Assemble(logger);

        return new ByteStreamClient(
            wiring.Channel,
            new SessionRegistry<ByteClientSession>(logger),
            logger,
            _batchBytes,
            wiring.Options,
            wiring.DataUrl,
            wiring.HttpClient,
            wiring.TokenProviderLifetime);
    }
}
