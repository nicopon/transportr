using System.Collections.Concurrent;
using Microsoft.Extensions.Logging;

namespace TransportR.Tests.Infrastructure;

/// <summary>Keeps what is logged, for a test about something a client says and does not do.</summary>
public sealed class LogRecorder : ILoggerProvider
{
    private readonly ConcurrentQueue<(LogLevel Level, string Message, string Category)> _entries = new();

    public ILoggerFactory Factory => LoggerFactory.Create(builder => builder.AddProvider(this).SetMinimumLevel(LogLevel.Trace));

    /// <summary>Whether a line of <paramref name="level"/> holds <paramref name="text"/>, in <paramref name="category"/> when one is given.</summary>
    public bool Has(LogLevel level, string text, string? category = null) =>
        _entries.Any(e => e.Level == level && e.Message.Contains(text, StringComparison.Ordinal) && (category == null || e.Category == category));

    public IReadOnlyList<string> MessagesFrom(LogLevel level) =>
        [.. _entries.Where(e => e.Level >= level).Select(e => $"{e.Level}: {e.Message}")];

    public ILogger CreateLogger(string categoryName) => new Recording(_entries, categoryName);

    public void Dispose()
    {
    }

    private sealed class Recording(ConcurrentQueue<(LogLevel Level, string Message, string Category)> entries, string category) : ILogger
    {
        public IDisposable? BeginScope<TState>(TState state) where TState : notnull => null;

        public bool IsEnabled(LogLevel logLevel) => true;

        public void Log<TState>(LogLevel logLevel, EventId eventId, TState state, Exception? exception, Func<TState, Exception?, string> formatter) =>
            entries.Enqueue((logLevel, formatter(state, exception), category));
    }
}
