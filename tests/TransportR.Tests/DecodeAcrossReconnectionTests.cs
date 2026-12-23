using System.Collections.Concurrent;
using System.Net;
using System.Net.Sockets;
using System.Text.Json;
using TransportR.Client;
using TransportR.Tests.Infrastructure;
using TransportR.Tests.TestHelpers;

namespace TransportR.Tests;

/// <summary>
/// A cut that takes both ends at once, a front end or a hub restarting, while the receiver decodes with a
/// serializer that does not read its token. Both ends can be back within milliseconds: the resent batch
/// then arrives while the first copy is still being decoded.
/// </summary>
public class DecodeAcrossReconnectionTests
{
    private const int Items = 1000;
    private const int BatchSize = 10;

    private static readonly TimeSpan Bound = TimeSpan.FromSeconds(60);

    [Theory]
    [InlineData(WriteTransportPolicy.PreferWebSocket)]
    [InlineData(WriteTransportPolicy.SegmentsOnly)]
    public async Task ACutOfBothEndsDuringADecode_LosesAndRepeatsNothing(WriteTransportPolicy policy)
    {
        await using var hub = await TestHubServerFactory.StartLoopbackAsync();
        await using var hop = new TcpHop(hub.BaseUrl);
        var decoding = new SynchronousSerializer(TimeSpan.FromMilliseconds(100));
        await using var sender = Client(hop, policy, new SynchronousSerializer(TimeSpan.Zero));
        await using var receiver = Client(hop, policy, decoding);

        var received = new List<int>();
        var ended = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        receiver.OnTransferStarted(async receive =>
        {
            await using (receive)
            {
                try
                {
                    await foreach (var item in receive.ReceiveAsync()) received.Add(item);
                    ended.TrySetResult();
                }
                catch (Exception ex) { ended.TrySetException(ex); }
            }
        });

        await receiver.ConnectAsync();
        await sender.ConnectAsync();
        await using var send = await sender.InitTransferAsync(receiver.ClientId, batchSize: BatchSize);
        var sending = Task.Run(async () =>
        {
            for (var i = 0; i < Items; i++)
            {
                await send.SendAsync(i);
                if (i % BatchSize == BatchSize - 1) await Task.Delay(5);
            }

            await send.CompleteAsync();
        });

        foreach (var slowDecode in new[] { 2, 5, 8 })
        {
            Assert.True(SpinWait.SpinUntil(() => decoding.SlowDecodes >= slowDecode || sending.IsCompleted, Bound));
            hop.Cut();
        }

        await sending.WaitAsync(Bound);
        await ended.Task.WaitAsync(Bound);
        Assert.Equal(Enumerable.Range(0, Items), received);
    }

    private static TransportRClient<int> Client(TcpHop hop, WriteTransportPolicy policy, IBatchSerializer<int> serializer) =>
        new TransportRClientBuilder<int>()
            .WithUrl(hop.Url)
            .WithWriteTransport(policy)
            .WithSerializer(serializer)
            .Build();

    /// <summary>Works as one over a synchronous library does: one batch in ten is long, and no token is read.</summary>
    private sealed class SynchronousSerializer(TimeSpan slowDecode) : IBatchSerializer<int>
    {
        private int _slowDecodes;

        public int SlowDecodes => Volatile.Read(ref _slowDecodes);

        public Task SerializeBatchAsync(Stream destination, List<int> batch, CancellationToken cancellationToken = default)
        {
            JsonSerializer.Serialize(destination, batch);
            return Task.CompletedTask;
        }

        public Task<List<int>?> DeserializeBatchAsync(Stream source, CancellationToken cancellationToken = default)
        {
            var items = JsonSerializer.Deserialize<List<int>>(source)!;
            if (items[0] % (10 * BatchSize) == 0)
            {
                Interlocked.Increment(ref _slowDecodes);
                Thread.Sleep(slowDecode);
            }

            return Task.FromResult<List<int>?>(items);
        }
    }

    /// <summary>A TCP hop between the clients and the hub, whose connections are cut all at once.</summary>
    private sealed class TcpHop : IAsyncDisposable
    {
        private readonly TcpListener _listener = new(IPAddress.Loopback, 0);
        private readonly ConcurrentDictionary<TcpClient, byte> _open = new();
        private readonly int _target;

        public TcpHop(string targetUrl)
        {
            _target = new Uri(targetUrl).Port;
            _listener.Start();
            _ = AcceptAsync();
        }

        public string Url => $"http://127.0.0.1:{((IPEndPoint)_listener.LocalEndpoint).Port}";

        public void Cut()
        {
            foreach (var connection in _open.Keys) connection.Close();
        }

        public ValueTask DisposeAsync()
        {
            _listener.Stop();
            Cut();
            return ValueTask.CompletedTask;
        }

        private async Task AcceptAsync()
        {
            try
            {
                while (true) _ = RelayAsync(await _listener.AcceptTcpClientAsync());
            }
            catch (Exception ex) when (ex is SocketException or ObjectDisposedException or InvalidOperationException) { }
        }

        private async Task RelayAsync(TcpClient from)
        {
            using var to = new TcpClient();
            from.NoDelay = to.NoDelay = true;
            _open[from] = 0;
            _open[to] = 0;
            try
            {
                await to.ConnectAsync(IPAddress.Loopback, _target);
                await Task.WhenAny(from.GetStream().CopyToAsync(to.GetStream()), to.GetStream().CopyToAsync(from.GetStream()));
            }
            catch (Exception ex) when (ex is IOException or SocketException or ObjectDisposedException or InvalidOperationException) { }
            finally
            {
                _open.TryRemove(from, out _);
                _open.TryRemove(to, out _);
                from.Close();
            }
        }
    }
}
