using Microsoft.Extensions.Logging;

namespace TransportR.Hub.Services;

/// <summary>
/// From when a sweep may count a silence. The hub hears a client, or lets it open a stream, only once the
/// store has admitted its request: a silence that covers an outage of the store says nothing of the client,
/// which then needs a whole period to be heard again.
/// </summary>
internal sealed class StoreReachability
{
    private const long OutOfReach = -1;

    private readonly IStateStore _stateStore;
    private readonly ILogger<StoreReachability> _logger;
    private readonly TimeProvider _time;

    // In ticks: zero as long as no failure was met, so that every silence counts whole.
    private long _answeringSince;
    private int _outageLogged;

    public StoreReachability(IStateStore stateStore, ILogger<StoreReachability> logger, TimeProvider? timeProvider = null)
    {
        _stateStore = stateStore;
        _logger = logger;
        _time = timeProvider ?? TimeProvider.System;
    }

    /// <summary>
    /// To call when the store failed a request that would have shown a client alive. A sweep asks the store
    /// at its own passes only, and an outage can begin and end between two of them.
    /// </summary>
    public void NoteFailure() => Interlocked.Exchange(ref _answeringSince, OutOfReach);

    /// <summary>
    /// The moment before which a pass counts no silence, or null when the pass may judge nothing.
    /// </summary>
    /// <param name="anythingToEnd">
    /// Whether the pass has something to end, counting silences from the moment it is given. The store is asked
    /// only then, or after a failure, and once: a store out of reach takes seconds to say so.
    /// </param>
    /// <param name="cancellationToken">Gives up the question, with null for an answer.</param>
    public async Task<DateTime?> SilenceCountsFromAsync(Func<DateTime, bool> anythingToEnd, CancellationToken cancellationToken)
    {
        if (AnsweringSince is { } known && !anythingToEnd(known)) return known;

        try
        {
            await ProbeAsync(_stateStore, Timeout.InfiniteTimeSpan, _time, cancellationToken).ConfigureAwait(false);
        }
        catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
        {
            return null;
        }
        catch (Exception ex)
        {
            NoteFailure();
            if (Interlocked.Exchange(ref _outageLogged, 1) == 0)
            {
                _logger.LogWarning(ex, "The state store does not answer: no transfer is ended for its silence until it has answered for a whole timeout");
            }

            return null;
        }

        if (Interlocked.CompareExchange(ref _answeringSince, _time.GetUtcNow().UtcTicks, OutOfReach) == OutOfReach)
        {
            Interlocked.Exchange(ref _outageLogged, 0);
            _logger.LogInformation("The state store answers again after a failure: the silence of transfers is counted from now");
        }

        return AnsweringSince;
    }

    /// <summary>
    /// Reads a client nobody is, and fails as the store does. The store cannot be told to give up a read, so one
    /// that is no longer waited for is left to end by itself, and its failure is not reported as unobserved.
    /// </summary>
    public static async Task ProbeAsync(IStateStore stateStore, TimeSpan timeout, TimeProvider timeProvider, CancellationToken cancellationToken)
    {
        var probe = stateStore.GetClientAsync(Guid.Empty);
        _ = probe.ContinueWith(
            static failed => _ = failed.Exception,
            CancellationToken.None,
            TaskContinuationOptions.OnlyOnFaulted | TaskContinuationOptions.ExecuteSynchronously,
            TaskScheduler.Default);
        await probe.WaitAsync(timeout, timeProvider, cancellationToken).ConfigureAwait(false);
    }

    private DateTime? AnsweringSince =>
        Interlocked.Read(ref _answeringSince) is var ticks and not OutOfReach ? new DateTime(ticks, DateTimeKind.Utc) : null;
}
