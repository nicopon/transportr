namespace TransportR.Hub.Services;

internal sealed class HubDrainState
{
    private int _draining;

    public bool IsDraining => Volatile.Read(ref _draining) != 0;

    /// <returns>True for the one call that began the drain.</returns>
    public bool BeginDraining() => Interlocked.Exchange(ref _draining, 1) == 0;
}
