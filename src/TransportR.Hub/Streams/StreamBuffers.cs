using TransportR.Protocol;

namespace TransportR.Hub.Streams;

/// <summary>
/// The size of what a write stream is read into, by the bridge's copy and by a WebSocket's receive alike:
/// a read of the socket then hands the copy one frame's worth at a time.
/// </summary>
internal static class StreamBuffers
{
    internal const int Data = 256 * 1024;

    // Control streams and write-transport probes carry only acknowledgements, Pongs and other small chunks.
    internal const int Control = 16 * 1024;

    internal static int For(ConnectionType type) => type == ConnectionType.Data ? Data : Control;
}
