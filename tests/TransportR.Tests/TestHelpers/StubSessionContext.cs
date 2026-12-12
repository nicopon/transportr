using System.Text;
using Microsoft.Extensions.Logging;
using Microsoft.IO;
using TransportR.Client;
using TransportR.Client.Batching;
using TransportR.Client.Configuration;
using TransportR.Client.Internal;
using TransportR.Client.Sessions;

namespace TransportR.Tests.TestHelpers;

internal class StubSessionContext : ISessionContext
{
    public Guid ClientId { get; } = Guid.NewGuid();
    public ILogger Logger { get; }
    public IBatchSerializer<string> Serializer { get; } = new StubBatchSerializer();
    public (ISendPort<string> Send, IReceivePort<string> Receive) CreatePorts(int batchSize) =>
        SessionPorts.Create(Options, Serializer, batchSize, StreamManager);
    public ClientSession<string> NewClientSession(string transferId, int batchSize, string dataUrl, string? affinity)
    {
        var (send, receive) = CreatePorts(batchSize);
        return new ClientSession<string>(
            new DataSession(this, transferId, batchSize, dataUrl, affinity, new TransferParties(Guid.NewGuid(), ClientId), send.Source, receive.OpenSink),
            send, receive);
    }
    public HttpClient HttpClient { get; }

    public RecyclableMemoryStreamManager StreamManager { get; } = new RecyclableMemoryStreamManager();
    public ClientOptions Options { get; } = new ClientOptions { WriteTransportPolicy = WriteTransportPolicy.SegmentsOnly, BatchFlushIntervalMs = 50 };

    public StubSessionContext(HttpClient? httpClient = null, ILogger? logger = null)
    {
        HttpClient = httpClient ?? new HttpClient();
        Logger = logger ?? new StubLogger();
    }

    public int RemoveSessionCount { get; private set; }
    public void RemoveSession(string transferId)
    {
        RemoveSessionCount++;
    }

    public Func<bool, Task<string?>>? TokenProvider { get; init; }

    public Task<string?> GetAccessTokenAsync(bool forceRefresh = false, CancellationToken cancellationToken = default) =>
        TokenProvider?.Invoke(forceRefresh) ?? Task.FromResult<string?>(null);

    /// <summary>Whether the probe of a reconnecting session finds the hub answering; nobody answers by default.</summary>
    public bool ProbeAnswers { get; init; }

    private int _unboundedSendWarned;
    private int _unboundedReceiveWarned;

    // No hub behind this context: a heartbeat goes nowhere.
    public Task ReportTransferAsync(string transferId, string? affinity, long items, long acks, CancellationToken cancellationToken) => Task.CompletedTask;

    public Task<bool> ProbeAsync(string transferId, string? affinity, CancellationToken cancellationToken) => Task.FromResult(ProbeAnswers);

    public bool TryClaimUnboundedSendWarning() => Interlocked.Exchange(ref _unboundedSendWarned, 1) == 0;

    public bool TryClaimUnboundedReceiveWarning() => Interlocked.Exchange(ref _unboundedReceiveWarned, 1) == 0;
}

public class StubLogger : ILogger, IDisposable
{
    public void Log<TState>(LogLevel logLevel, EventId eventId, TState state, Exception? exception, Func<TState, Exception?, string> formatter) { }
    public bool IsEnabled(LogLevel logLevel) => true;
    public IDisposable? BeginScope<TState>(TState state) where TState : notnull => this;
    public void Dispose() { }
}

public class StubBatchSerializer : IBatchSerializer<string>
{
    public Task SerializeBatchAsync(Stream destination, List<string> batch, CancellationToken cancellationToken = default)
    {
        // Simple serialization
        using var writer = new BinaryWriter(destination, Encoding.UTF8, leaveOpen: true);
        writer.Write(batch.Count);
        writer.Write(new byte[1]);
        return Task.CompletedTask;
    }

    public Task<List<string>?> DeserializeBatchAsync(Stream source, CancellationToken cancellationToken = default)
    {
        using var reader = new BinaryReader(source, Encoding.UTF8, leaveOpen: true);
        try
        {
            var count = reader.ReadInt32();
            var bytes = reader.ReadBytes(1);
            var list = new List<string>();
            for (int i = 0; i < count; i++) list.Add(default!);
            return Task.FromResult<List<string>?>(list);
        }
        catch (EndOfStreamException) { return Task.FromResult<List<string>?>(null); }
    }
}
