using System.Collections.Concurrent;
using System.Net;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Time.Testing;
using TransportR.Client.Models;
using TransportR.Client.Protocol;
using TransportR.Client.Sessions;
using TransportR.Tests.TestHelpers;

namespace TransportR.Tests;

/// <summary>
/// CompleteAsync returns on the acknowledgement. The clean end of the data stream, its last segment,
/// which is how the hub learns that the transfer is over and forgets it, comes after, so a sender
/// released straight away must not cancel that segment before the hub has answered it. A receiver
/// completes earlier still, when the hub has read its acknowledgement; released straight away, it must
/// not close its data GET before the hub ends it, which would cut the sender's data stream before the
/// sender has read the acknowledgement.
/// </summary>
public class CompletedSessionReleaseTests
{
    [Fact]
    public async Task DisposeAsync_AfterCompleteAsync_WaitsForTheDataStreamToEnd()
    {
        var hub = new AcknowledgingHub();
        var session = new TestSession(
            new StubSessionContext(new HttpClient(hub)), Guid.NewGuid().ToString(), batchSize: 10, dataUrl: "http://test/data", affinity: null);
        await session.StartSenderAsync();

        await session.CompleteAsync().WaitAsync(TimeSpan.FromSeconds(10));

        var release = session.DisposeAsync().AsTask();

        // The hub answers the last segment only once it has closed the stream, and it has not answered
        // yet: a release that cancels the streams instead of waiting for that is over by now.
        await Task.Delay(300);
        Assert.False(release.IsCompleted, "the session was released before the hub had answered the end of the data stream");

        hub.AnswerTheLastSegment();
        await release.WaitAsync(TimeSpan.FromSeconds(10));
        Assert.True(hub.LastSegmentSent, "the data stream was cancelled before its last segment went out");
    }

    [Fact]
    public async Task ACompletedSender_WhoseLastSegmentIsRefused_OpensItsStreamAgainToEndIt()
    {
        // The control stream stays open and the clock stands still: a session that waited on either would never ask again.
        var hub = new RefusingHub(refusals: 1);
        var context = new StubSessionContext(new HttpClient(hub));
        context.Options.TimeProvider = new FakeTimeProvider();
        await using var session = new TestSession(context, Guid.NewGuid().ToString(), batchSize: 10, dataUrl: "http://test/data", affinity: null);
        await session.StartSenderAsync();

        await session.CompleteAsync().WaitAsync(TimeSpan.FromSeconds(10));
        await session.DisposeAsync().AsTask().WaitAsync(TimeSpan.FromSeconds(10));

        var ends = hub.Ends;
        Assert.Equal(2, ends.Length);
        Assert.NotEqual(ends[0].Epoch, ends[1].Epoch);
        Assert.Equal((0, 0), (ends[1].Offset, ends[1].Length));
        Assert.Equal(SessionState.Completed, session.State);
    }

    [Fact]
    public async Task DisposeAsync_OfACompletedSender_GivesUpOnAnEndTheHubNeverTakes()
    {
        // The receiver never comes back: the hub holds the stream opened again, and answers nothing.
        var hub = new RefusingHub(refusals: 1, holdsTheRest: true);
        var session = new TestSession(
            new StubSessionContext(new HttpClient(hub)), Guid.NewGuid().ToString(), batchSize: 10, dataUrl: "http://test/data", affinity: null);
        await session.StartSenderAsync();
        await session.CompleteAsync().WaitAsync(TimeSpan.FromSeconds(10));

        await session.DisposeAsync().AsTask().WaitAsync(TimeSpan.FromSeconds(10));

        Assert.Equal(2, hub.Ends.Length);
        Assert.True(hub.HeldEndCancelled, "the release left a request behind");
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task ACompletedSender_NotReleased_StopsAskingAtTheStallBound(bool holdsTheRest)
    {
        var hub = new RefusingHub(refusals: holdsTheRest ? 1 : int.MaxValue, holdsTheRest);
        var log = new Infrastructure.LogRecorder();
        var context = new StubSessionContext(new HttpClient(hub), log.CreateLogger("client"));
        context.Options.CompleteStallTimeout = TimeSpan.FromSeconds(2);
        await using var session = new TestSession(context, Guid.NewGuid().ToString(), batchSize: 10, dataUrl: "http://test/data", affinity: null);
        await session.StartSenderAsync();
        await session.CompleteAsync().WaitAsync(TimeSpan.FromSeconds(10));

        for (var i = 0; i < 1000 && !log.Has(LogLevel.Warning, "never confirmed the end of the data stream"); i++) await Task.Delay(10);

        Assert.True(log.Has(LogLevel.Warning, "never confirmed the end of the data stream"));
        // Spaced: the refused end, one opening at once, then pauses of 250 ms at the least, doubling.
        Assert.InRange(hub.Ends.Length, 2, 6);
        var asked = hub.Ends.Length;
        await Task.Delay(300);
        Assert.Equal(asked, hub.Ends.Length);
    }

    /// <summary>
    /// A receiver that has finished answers a reopened stream with its acknowledgement alone: the Pong the
    /// sender's write loop waits for never comes.
    /// </summary>
    [Fact]
    public async Task ASenderAcknowledgedInsteadOfThePong_EndsItsStreamAtOnce_AndSendsNothingAgain()
    {
        var hub = new FinishedReceiverHub();
        var context = new StubSessionContext(new HttpClient(hub)) { ProbeAnswers = true };
        await using var session = new TestSession(context, Guid.NewGuid().ToString(), batchSize: 1, dataUrl: "http://test/data", affinity: null);
        await session.StartSenderAsync();
        await session.SendAsync("item", CancellationToken.None);
        for (var i = 0; i < 1000 && !hub.Streams.Any(stream => stream.Length > ChunkHeader.Size); i++) await Task.Delay(10);

        var completing = session.CompleteAsync();
        hub.CutTheControlStream();
        await completing.WaitAsync(TimeSpan.FromSeconds(10));
        await session.DisposeAsync().AsTask().WaitAsync(TimeSpan.FromSeconds(10));

        // The Ping, then the clean end: neither the batch, which was never acknowledged on its own, nor a Complete.
        Assert.Equal(2, hub.Streams.Length);
        Assert.Equal((ChunkHeader.Size, true), hub.Streams[1]);
        Assert.Equal(SessionState.Completed, session.State);
    }

    [Fact]
    public async Task DisposeAsync_OfACompletedReceiver_WaitsForTheHubToEndTheDataGet()
    {
        var hub = new CompletingHub();
        var session = new TestSession(
            new StubSessionContext(new HttpClient(hub)), Guid.NewGuid().ToString(), batchSize: 10, dataUrl: "http://test/data", affinity: null);
        await session.StartReceiverAsync();

        // The enumeration ends on the outcome, which is the hub answering the control stream's last segment.
        await DrainAsync(session).WaitAsync(TimeSpan.FromSeconds(10));
        Assert.Equal(SessionState.Completed, session.State);

        var release = session.DisposeAsync().AsTask();

        await Task.Delay(300);
        Assert.False(hub.DataGetClosedBeforeItsEnd, "the receiver closed its data GET before the hub ended it");
        Assert.False(release.IsCompleted, "the session was released before the hub had ended the data GET");

        hub.EndTheDataGet();
        await release.WaitAsync(TimeSpan.FromSeconds(10));
        Assert.False(hub.DataGetClosedBeforeItsEnd, "the receiver closed its data GET before the hub ended it");
    }

    [Fact]
    public async Task DisposeAsync_OfACompletedReceiver_GivesUpOnADataGetTheHubNeverEnds()
    {
        // The sender died after reading its acknowledgement: its data stream never ends cleanly, and the
        // hub never ends the receiver's GET.
        var hub = new CompletingHub();
        var session = new TestSession(
            new StubSessionContext(new HttpClient(hub)), Guid.NewGuid().ToString(), batchSize: 10, dataUrl: "http://test/data", affinity: null);
        await session.StartReceiverAsync();
        await DrainAsync(session).WaitAsync(TimeSpan.FromSeconds(10));

        await session.DisposeAsync().AsTask().WaitAsync(TimeSpan.FromSeconds(10));
        Assert.Equal(SessionState.Completed, session.State);
    }

    [Fact]
    public async Task AClosingReceiver_WhoseStreamsAreReplaced_SendsItsAcknowledgementAgain()
    {
        var hub = new CuttingHub { HoldsAcknowledgements = true };
        await using var session = NewSession(hub);
        await session.StartReceiverAsync();
        await hub.AcknowledgementsReach(1);

        // The events stream came back: the session replaces its streams before the hub has answered the
        // end of the control stream, which is all that says the acknowledgement was read.
        session.TriggerReconnect();

        await hub.AcknowledgementsReach(2);
        Assert.Equal(SessionState.ReceiverCompleteReceived, session.State);

        hub.HoldsAcknowledgements = false;
        session.TriggerReconnect();
        await DrainAsync(session).WaitAsync(TimeSpan.FromSeconds(10));
        Assert.Equal(SessionState.Completed, session.State);
        hub.Retire();
    }

    [Fact]
    public async Task ACompletedReceiver_WhoseSenderWasCut_SendsItsAcknowledgementAgain()
    {
        var hub = new CuttingHub();
        await using var session = NewSession(hub);
        await session.StartReceiverAsync();
        await DrainAsync(session).WaitAsync(TimeSpan.FromSeconds(10));
        await hub.AcknowledgementsReach(1);

        // The sender replaced its streams before it read the acknowledgement: the hub ends the data GET, as
        // it does at the end of the transfer, but still holds the transfer.
        hub.CutTheDataGet();
        await hub.AcknowledgementsReach(2);

        hub.Retire();
        await session.DisposeAsync().AsTask().WaitAsync(TimeSpan.FromSeconds(10));
        Assert.Equal(2, hub.Acknowledgements);
        Assert.Equal(SessionState.Completed, session.State);
    }

    [Fact]
    public async Task ACompletedReceiver_WhoseTransferIsRetired_AsksOnceAndWritesNothing()
    {
        var hub = new CuttingHub();
        var session = NewSession(hub);
        await session.StartReceiverAsync();
        await DrainAsync(session).WaitAsync(TimeSpan.FromSeconds(10));

        hub.Retire();
        await session.DisposeAsync().AsTask().WaitAsync(TimeSpan.FromSeconds(10));

        Assert.Equal(1, hub.Acknowledgements);
        Assert.Equal(2, hub.DataGets);
    }

    private static TestSession NewSession(HttpMessageHandler hub) => new(
        new StubSessionContext(new HttpClient(hub)), Guid.NewGuid().ToString(), batchSize: 10, dataUrl: "http://test/data", affinity: null);

    private static async Task DrainAsync(TestSession session)
    {
        await foreach (var _ in session.ReceiveAsync(CancellationToken.None)) { }
    }

    /// <summary>
    /// The hub as a receiver meets it at the end of a transfer: the data GET carries a Complete for a
    /// transfer of no batch, then stays open until the test ends it, as the hub does once the sender's
    /// data stream has ended, and is Gone from then on; the segments of the control stream are relayed.
    /// </summary>
    private sealed class CompletingHub : HttpMessageHandler
    {
        private readonly TaskCompletionSource _end = new(TaskCreationOptions.RunContinuationsAsynchronously);
        private volatile bool _closedBeforeItsEnd;

        public bool DataGetClosedBeforeItsEnd => _closedBeforeItsEnd;

        public void EndTheDataGet() => _end.TrySetResult();

        protected override async Task<HttpResponseMessage> SendAsync(HttpRequestMessage request, CancellationToken cancellationToken)
        {
            if (request.Method == HttpMethod.Post)
            {
                return await Segments.RelayAsync(request, Stream.Null, cancellationToken);
            }

            if (_end.Task.IsCompleted) return new HttpResponseMessage(HttpStatusCode.Gone);

            var transferId = Guid.Parse(request.RequestUri!.Segments[^2].TrimEnd('/'));
            using var wire = new MemoryStream();
            await ChunkIO.WriteControlAsync(wire, transferId, -1, ChunkType.Complete, cancellationToken);
            return new HttpResponseMessage(HttpStatusCode.OK)
            {
                Content = new StreamContent(new ThenOpenUntil(wire.ToArray(), _end.Task, () => _closedBeforeItsEnd = true)),
            };
        }
    }

    /// <summary>
    /// The hub as a receiver meets it when a cut falls on the end of a transfer. Every data GET carries a
    /// Complete and ends when the test cuts it, with nothing to tell that from the end of the transfer; once
    /// retired, the transfer is Gone. The ends of control streams are counted, and held unanswered on demand.
    /// </summary>
    private sealed class CuttingHub : HttpMessageHandler
    {
        private readonly Lock _lock = new();
        private TaskCompletionSource _cut = new(TaskCreationOptions.RunContinuationsAsynchronously);
        private int _acknowledgements;
        private int _dataGets;
        private volatile bool _retired;

        public volatile bool HoldsAcknowledgements;

        public int Acknowledgements => Volatile.Read(ref _acknowledgements);

        public int DataGets => Volatile.Read(ref _dataGets);

        public void CutTheDataGet()
        {
            lock (_lock)
            {
                _cut.TrySetResult();
                _cut = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            }
        }

        public void Retire()
        {
            _retired = true;
            CutTheDataGet();
        }

        public async Task AcknowledgementsReach(int count)
        {
            for (var i = 0; i < 1000 && Acknowledgements < count; i++) await Task.Delay(10);
            Assert.True(Acknowledgements >= count, $"{Acknowledgements} acknowledgement(s) reached the hub, {count} expected");
        }

        protected override async Task<HttpResponseMessage> SendAsync(HttpRequestMessage request, CancellationToken cancellationToken)
        {
            if (request.Method == HttpMethod.Post)
            {
                if (Segments.IsFinal(request))
                {
                    Interlocked.Increment(ref _acknowledgements);
                    if (HoldsAcknowledgements) await Task.Delay(Timeout.Infinite, cancellationToken);
                }

                return await Segments.RelayAsync(request, Stream.Null, cancellationToken);
            }

            Task cut;
            lock (_lock) cut = _cut.Task;
            Interlocked.Increment(ref _dataGets);
            if (_retired) return new HttpResponseMessage(HttpStatusCode.Gone);

            var transferId = Guid.Parse(request.RequestUri!.Segments[^2].TrimEnd('/'));
            using var wire = new MemoryStream();
            await ChunkIO.WriteControlAsync(wire, transferId, -1, ChunkType.Complete, cancellationToken);
            return new HttpResponseMessage(HttpStatusCode.OK)
            {
                Content = new StreamContent(new ThenOpenUntil(wire.ToArray(), cut, static () => { })),
            };
        }
    }

    /// <summary>The given bytes, then nothing until <paramref name="end"/> completes, then the end of the stream.</summary>
    private sealed class ThenOpenUntil(byte[] bytes, Task end, Action closedBeforeItsEnd) : Stream
    {
        private int _offset;

        public override async ValueTask<int> ReadAsync(Memory<byte> buffer, CancellationToken cancellationToken = default)
        {
            if (_offset >= bytes.Length)
            {
                await end.WaitAsync(cancellationToken);
                return 0;
            }

            var count = Math.Min(buffer.Length, bytes.Length - _offset);
            bytes.AsMemory(_offset, count).CopyTo(buffer);
            _offset += count;
            return count;
        }

        protected override void Dispose(bool disposing)
        {
            if (!end.IsCompleted) closedBeforeItsEnd();
            base.Dispose(disposing);
        }

        public override Task<int> ReadAsync(byte[] buffer, int offset, int count, CancellationToken cancellationToken) =>
            ReadAsync(buffer.AsMemory(offset, count), cancellationToken).AsTask();

        public override bool CanRead => true;
        public override bool CanSeek => false;
        public override bool CanWrite => false;
        public override long Length => throw new NotSupportedException();
        public override long Position { get => throw new NotSupportedException(); set => throw new NotSupportedException(); }
        public override void Flush() { }
        public override int Read(byte[] buffer, int offset, int count) => throw new NotSupportedException();
        public override long Seek(long offset, SeekOrigin origin) => throw new NotSupportedException();
        public override void SetLength(long value) => throw new NotSupportedException();
        public override void Write(byte[] buffer, int offset, int count) => throw new NotSupportedException();
    }

    /// <summary>
    /// Relays the segments of the sender's data stream and answers the last one when told to, which is
    /// what the hub does with the end of a stream; and acknowledges the completion on the control GET.
    /// </summary>
    private sealed class AcknowledgingHub : HttpMessageHandler
    {
        private readonly TaskCompletionSource _answer = new(TaskCreationOptions.RunContinuationsAsynchronously);

        public volatile bool LastSegmentSent;

        public void AnswerTheLastSegment() => _answer.TrySetResult();

        protected override async Task<HttpResponseMessage> SendAsync(HttpRequestMessage request, CancellationToken cancellationToken)
        {
            if (request.Method == HttpMethod.Post)
            {
                if (!Segments.IsFinal(request))
                {
                    return await Segments.RelayAsync(request, Stream.Null, cancellationToken);
                }

                LastSegmentSent = true;
                await _answer.Task.WaitAsync(cancellationToken);
                return await Segments.RelayAsync(request, Stream.Null, cancellationToken);
            }

            var transferId = Guid.Parse(request.RequestUri!.Segments[^2].TrimEnd('/'));
            return new HttpResponseMessage(HttpStatusCode.OK) { Content = new StreamContent(new RepeatedAck(transferId)) };
        }
    }

    /// <summary>
    /// Acknowledges the completion, but answers 409 to the first segments that end the sender's data stream:
    /// the hub no longer holds a stream whose receiver was cut. It takes the next one, or holds it unanswered.
    /// </summary>
    private sealed class RefusingHub(int refusals, bool holdsTheRest = false) : HttpMessageHandler
    {
        private readonly ConcurrentQueue<(Guid Epoch, long Offset, int Length)> _ends = new();

        public (Guid Epoch, long Offset, int Length)[] Ends => [.. _ends];

        public volatile bool HeldEndCancelled;

        protected override async Task<HttpResponseMessage> SendAsync(HttpRequestMessage request, CancellationToken cancellationToken)
        {
            if (request.Method != HttpMethod.Post)
            {
                var transferId = Guid.Parse(request.RequestUri!.Segments[^2].TrimEnd('/'));
                return new HttpResponseMessage(HttpStatusCode.OK) { Content = new StreamContent(new RepeatedAck(transferId, () => !_ends.IsEmpty)) };
            }

            if (!Segments.IsFinal(request)) return await Segments.RelayAsync(request, Stream.Null, cancellationToken);

            var body = await request.Content!.ReadAsByteArrayAsync(cancellationToken);
            _ends.Enqueue((Segments.Epoch(request), Segments.Offset(request), body.Length));
            if (_ends.Count <= refusals) return HubResponse.With(HttpStatusCode.Conflict);
            if (!holdsTheRest) return Segments.Answer(HttpStatusCode.OK, Segments.Offset(request) + body.Length);

            try
            {
                await Task.Delay(Timeout.Infinite, cancellationToken);
            }
            finally
            {
                HeldEndCancelled = true;
            }

            throw new InvalidOperationException("Unreachable.");
        }
    }

    /// <summary>
    /// Takes every data stream. The first control stream carries nothing until the test cuts it, and those
    /// after it the acknowledgement alone.
    /// </summary>
    private sealed class FinishedReceiverHub : HttpMessageHandler
    {
        private readonly TaskCompletionSource _cut = new(TaskCreationOptions.RunContinuationsAsynchronously);
        private readonly List<Guid> _epochs = [];
        private readonly List<(int Length, bool Ended)> _streams = [];
        private int _controlStreams;

        /// <summary>What each data stream carried, in the order they opened.</summary>
        public (int Length, bool Ended)[] Streams
        {
            get { lock (_streams) return [.. _streams]; }
        }

        public void CutTheControlStream() => _cut.TrySetResult();

        protected override async Task<HttpResponseMessage> SendAsync(HttpRequestMessage request, CancellationToken cancellationToken)
        {
            if (request.Method != HttpMethod.Post)
            {
                var transferId = Guid.Parse(request.RequestUri!.Segments[^2].TrimEnd('/'));
                Stream body = Interlocked.Increment(ref _controlStreams) == 1
                    ? new ThenOpenUntil([], _cut.Task, static () => { })
                    : new RepeatedAck(transferId);
                return new HttpResponseMessage(HttpStatusCode.OK) { Content = new StreamContent(body) };
            }

            var answer = await Segments.RelayAsync(request, Stream.Null, cancellationToken);
            lock (_streams)
            {
                var epoch = Segments.Epoch(request);
                if (!_epochs.Contains(epoch))
                {
                    _epochs.Add(epoch);
                    _streams.Add(default);
                }

                var length = Segments.Offset(request) + request.Content!.Headers.ContentLength!.Value;
                _streams[_epochs.IndexOf(epoch)] = ((int)length, Segments.IsFinal(request));
            }

            return answer;
        }
    }

    /// <summary>
    /// A CompleteAck every so often, for as long as the stream is read: the sender asks for the
    /// acknowledgement again at intervals, and one that arrives before it has asked is dropped. Once
    /// <paramref name="silent"/>, the stream stays open and carries nothing more, as a real one does.
    /// </summary>
    private sealed class RepeatedAck(Guid transferId, Func<bool>? silent = null) : Stream
    {
        private byte[] _pending = [];
        private int _offset;

        public override async ValueTask<int> ReadAsync(Memory<byte> buffer, CancellationToken cancellationToken = default)
        {
            if (_offset >= _pending.Length)
            {
                await Task.Delay(100, cancellationToken);
                if (silent?.Invoke() == true) await Task.Delay(Timeout.Infinite, cancellationToken);
                using var chunk = new MemoryStream();
                await ChunkIO.WriteControlAsync(chunk, transferId, 0, ChunkType.CompleteAck, cancellationToken);
                _pending = chunk.ToArray();
                _offset = 0;
            }

            var count = Math.Min(buffer.Length, _pending.Length - _offset);
            _pending.AsMemory(_offset, count).CopyTo(buffer);
            _offset += count;
            return count;
        }

        public override Task<int> ReadAsync(byte[] buffer, int offset, int count, CancellationToken cancellationToken) =>
            ReadAsync(buffer.AsMemory(offset, count), cancellationToken).AsTask();

        public override bool CanRead => true;
        public override bool CanSeek => false;
        public override bool CanWrite => false;
        public override long Length => throw new NotSupportedException();
        public override long Position { get => throw new NotSupportedException(); set => throw new NotSupportedException(); }
        public override void Flush() { }
        public override int Read(byte[] buffer, int offset, int count) => throw new NotSupportedException();
        public override long Seek(long offset, SeekOrigin origin) => throw new NotSupportedException();
        public override void SetLength(long value) => throw new NotSupportedException();
        public override void Write(byte[] buffer, int offset, int count) => throw new NotSupportedException();
    }
}
