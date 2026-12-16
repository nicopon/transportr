using System.Collections.Concurrent;
using System.Net;
using Microsoft.AspNetCore.Mvc;
using TransportR.Hub;
using TransportR.Hub.Access;
using Yarp.ReverseProxy.Configuration;
using Yarp.ReverseProxy.Forwarder;

var builder = WebApplication.CreateBuilder(args);
builder.WebHost.ConfigureKestrel(options =>
{
    options.Limits.MinRequestBodyDataRate = null;
    options.Limits.MinResponseDataRate = null;
    options.Limits.MaxRequestBodySize = null;
    options.Limits.KeepAliveTimeout = TimeSpan.FromMinutes(10);
    options.Limits.RequestHeadersTimeout = TimeSpan.FromMinutes(10);
});

// In-memory state store (shared across all hub instances)
var stateStore = new ProxyStateStore();

// A client with no affinity cookie goes where the balancing policy sends it. YARP's own default weighs
// the load, so which hub a client lands on depends on what is connected at that moment; a scenario that
// needs the placement to be a fact names a policy, RoundRobin for one that alternates.
var loadBalancingPolicy = Environment.GetEnvironmentVariable("PROXY_LOAD_BALANCING");

// What the proxy makes of a request that asks to upgrade to a WebSocket, to stand in for a path that
// refuses one or does not carry one, which no hub can be made to look like from the inside.
//   pass  relay it like any other request (the default)
//   strip remove Upgrade and Connection, as a proxy that forwards no hop-by-hop header does: the hub
//         sees a plain GET
//   hold  accept the upgrade here and relay nothing, the connection left open: a front end that takes
//         the handshake and then carries no bytes
//   hold-late accept the upgrade, answer the client's first message and read nothing after it: a
//         front end that lets the opening proof through and then retains what is written
var upgradeMode = Environment.GetEnvironmentVariable("PROXY_UPGRADE");
if (string.IsNullOrEmpty(upgradeMode)) upgradeMode = "pass";
if (upgradeMode is not ("pass" or "strip" or "hold" or "hold-late"))
{
    throw new InvalidOperationException($"Unknown PROXY_UPGRADE: {upgradeMode} (pass, strip, hold or hold-late)");
}

// The hubs behind the proxy, by port, named hub-a, hub-b... in that order. Two unless a scenario names more.
var hubPortsSetting = Environment.GetEnvironmentVariable("PROXY_HUB_PORTS");
var hubPorts = (string.IsNullOrEmpty(hubPortsSetting) ? "5001,5002" : hubPortsSetting)
    .Split(',', StringSplitOptions.TrimEntries)
    .Select(port => int.TryParse(port, out var value) && value is > 0 and < 65536
        ? value
        : throw new InvalidOperationException($"PROXY_HUB_PORTS holds '{port}', which is not a port"))
    .ToArray();
if (hubPorts.Length is 0 or > 26)
{
    throw new InvalidOperationException($"PROXY_HUB_PORTS names {hubPorts.Length} hubs (1 to 26)");
}

// How the proxy learns that a hub is gone. Without a health check it never does: a client whose
// affinity cookie names a dead hub is answered 502 for as long as it keeps the cookie. Once a hub is
// unhealthy, YARP's default affinity failure policy sends the request to another one.
//   none    no health check (the default)
//   active  polls each hub's /health every 2 s; two failures in a row take it out
//   passive judges each hub by the transport failures of the requests it forwards there
var healthCheckMode = Environment.GetEnvironmentVariable("PROXY_HEALTH_CHECK");
if (string.IsNullOrEmpty(healthCheckMode)) healthCheckMode = "none";
var healthCheck = healthCheckMode switch
{
    "none" => null,
    "active" => new HealthCheckConfig
    {
        Active = new ActiveHealthCheckConfig
        {
            Enabled = true,
            Interval = TimeSpan.FromSeconds(2),
            Timeout = TimeSpan.FromSeconds(1),
            Policy = "ConsecutiveFailures",
            Path = "/health"
        }
    },
    "passive" => new HealthCheckConfig
    {
        Passive = new PassiveHealthCheckConfig
        {
            Enabled = true,
            Policy = "TransportFailureRate",
            ReactivationPeriod = TimeSpan.FromSeconds(30)
        }
    },
    _ => throw new InvalidOperationException($"Unknown PROXY_HEALTH_CHECK: {healthCheckMode} (none, active or passive)")
};

// YARP configuration with sticky sessions
var routes = new[]
{
    new RouteConfig
    {
        RouteId = "hub-route",
        ClusterId = "hub-cluster",
        Match = new RouteMatch { Path = "{**catch-all}" }
    }
};

var clusters = new[]
{
    new ClusterConfig
    {
        ClusterId = "hub-cluster",
        LoadBalancingPolicy = string.IsNullOrEmpty(loadBalancingPolicy) ? null : loadBalancingPolicy,
        SessionAffinity = new SessionAffinityConfig
        {
            Enabled = true,
            Policy = "Cookie",
            AffinityKeyName = "affinity"
        },
        HttpRequest = new ForwarderRequestConfig
        {
            ActivityTimeout = TimeSpan.FromHours(1),
            Version = Version.Parse("1.1"),
            VersionPolicy = HttpVersionPolicy.RequestVersionOrLower
        },
        HealthCheck = healthCheck,
        Destinations = hubPorts
            .Select((port, i) => (Id: $"hub-{(char)('a' + i)}", Address: $"http://localhost:{port}"))
            .ToDictionary(hub => hub.Id, hub => new DestinationConfig { Address = hub.Address })
    }
};

builder.Services.AddReverseProxy()
    .LoadFromMemory(routes, clusters);
builder.Services.AddSingleton<IForwarderHttpClientFactory, FlushingForwarderHttpClientFactory>();

builder.Services.AddSingleton<ProxyStateStore>(stateStore);

var app = builder.Build();

// State API endpoints
var stateApi = app.MapGroup("/api/state");

stateApi.MapPost("/clients", async (ClientRegistration client, ProxyStateStore store) =>
{
    return await store.SaveClientAsync(client)
        ? Results.Created($"/api/state/clients/{client.ClientId}", client)
        : Results.Conflict();
});

stateApi.MapGet("/clients", async (ProxyStateStore store) =>
{
    return Results.Ok(await store.GetAllClientsAsync());
});

stateApi.MapGet("/clients/{clientId:guid}", async (Guid clientId, ProxyStateStore store) =>
{
    var client = await store.GetClientAsync(clientId);
    return client != null ? Results.Ok(client) : Results.NotFound();
});

stateApi.MapPost("/connections/{connectionId}/disconnected", async (string connectionId, [FromBody] DateTime whenUtc, ProxyStateStore store) =>
{
    await store.MarkDisconnectedAsync(connectionId, whenUtc);
    return Results.NoContent();
});

stateApi.MapDelete("/clients/{clientId:guid}", async (Guid clientId, ProxyStateStore store) =>
{
    await store.DeleteClientAsync(clientId);
    return Results.NoContent();
});

stateApi.MapPost("/clients/{clientId:guid}/renewal", async (Guid clientId, RenewalRequest renewal, ProxyStateStore store) =>
{
    var renewed = await store.RenewClientAsync(clientId, renewal.ExpectedSubject, renewal.Groups, renewal.TokenExpiry);
    return renewed != null ? Results.Ok(renewed) : Results.NotFound();
});

// ========== Sessions (HA) ==========

stateApi.MapPost("/sessions", async (TransferSession session, ProxyStateStore store) =>
{
    await store.SaveSessionAsync(session);
    return Results.Created($"/api/state/sessions/{session.TransferId}", session);
});

stateApi.MapGet("/sessions/{transferId}", async (string transferId, ProxyStateStore store) =>
{
    var session = await store.GetSessionAsync(transferId);
    return session != null ? Results.Ok(session) : Results.NotFound();
});

stateApi.MapGet("/senders/{senderId:guid}/opened-transfers", async (Guid senderId, ProxyStateStore store) =>
{
    return Results.Ok(await store.CountTransfersOpenedByAsync(senderId));
});

stateApi.MapPut("/sessions/{transferId}/expiry", async (string transferId, [FromBody] DateTime newExpiry, ProxyStateStore store) =>
{
    await store.ExtendSessionExpiryAsync(transferId, newExpiry);
    return Results.NoContent();
});

stateApi.MapDelete("/sessions/{transferId}", async (string transferId, ProxyStateStore store) =>
{
    await store.DeleteSessionAsync(transferId);
    return Results.NoContent();
});

// Ahead of the proxy. A request that does not ask to upgrade is relayed in every mode.
if (upgradeMode == "strip")
{
    app.Use((context, next) =>
    {
        context.Request.Headers.Remove("Upgrade");
        context.Request.Headers.Remove("Connection");
        return next(context);
    });
}
else if (upgradeMode is "hold" or "hold-late")
{
    app.UseWebSockets();
    app.Use(async (context, next) =>
    {
        if (!context.WebSockets.IsWebSocketRequest)
        {
            await next(context);
            return;
        }

        using var socket = await context.WebSockets.AcceptWebSocketAsync();
        Console.WriteLine($"{DateTimeOffset.Now:yyyy-MM-dd HH:mm:ss.fff zzz} Holding the upgrade of {context.Request.Path} ({upgradeMode}): accepted, nothing relayed");

        // Read and discard until the client gives up, so that its closing is seen.
        var buffer = new byte[1024];
        try
        {
            if (upgradeMode == "hold-late")
            {
                // Answering the first message is all this front end does; it never reads again, so
                // what the client writes next fills the connection and stays there.
                await socket.ReceiveAsync(buffer, context.RequestAborted);
                await socket.SendAsync(ReadOnlyMemory<byte>.Empty, System.Net.WebSockets.WebSocketMessageType.Text, endOfMessage: true, context.RequestAborted);
                await Task.Delay(Timeout.Infinite, context.RequestAborted);
            }

            while ((await socket.ReceiveAsync(buffer, context.RequestAborted)).MessageType != System.Net.WebSockets.WebSocketMessageType.Close)
            {
            }
        }
        catch (Exception ex) when (ex is System.Net.WebSockets.WebSocketException or OperationCanceledException)
        {
        }
    });
}

// YARP proxy
app.MapReverseProxy();

Console.WriteLine("TransportR TestProxy started on http://localhost:5000");
Console.WriteLine("  YARP -> Hub A (5001), Hub B (5002)");
Console.WriteLine("  State API: /api/state/*");
Console.WriteLine($"  Upgrade requests: {upgradeMode}");

app.Run();

// In-memory state store for the proxy
public class ProxyStateStore : IStateStore
{
    private readonly ConcurrentDictionary<Guid, ClientRegistration> _clients = new();
    private readonly ConcurrentDictionary<string, Guid> _connectionIndex = new();
    private readonly ConcurrentDictionary<string, TransferSession> _sessions = new();

    public Task<bool> SaveClientAsync(ClientRegistration client)
    {
        while (true)
        {
            if (!_clients.TryGetValue(client.ClientId, out var previous))
            {
                if (!_clients.TryAdd(client.ClientId, client)) continue;
            }
            else
            {
                if (AccessPolicy.SameIdentity(previous.Subject, client.Subject) != AccessVerdict.Allowed)
                {
                    return Task.FromResult(false);
                }

                if (!_clients.TryUpdate(client.ClientId, client, previous)) continue;
                if (previous.ConnectionId != client.ConnectionId)
                {
                    _connectionIndex.TryRemove(previous.ConnectionId, out _);
                }
            }

            _connectionIndex[client.ConnectionId] = client.ClientId;
            return Task.FromResult(true);
        }
    }

    public Task<ClientRegistration?> GetClientAsync(Guid clientId)
    {
        return Task.FromResult(_clients.TryGetValue(clientId, out var client) ? client : null);
    }

    public Task MarkDisconnectedAsync(string connectionId, DateTime whenUtc)
    {
        while (_connectionIndex.TryGetValue(connectionId, out var clientId) &&
               _clients.TryGetValue(clientId, out var current) &&
               current.ConnectionId == connectionId)
        {
            if (_clients.TryUpdate(clientId, current with { DisconnectedAtUtc = whenUtc }, current)) break;
        }

        return Task.CompletedTask;
    }

    public Task<ClientRegistration?> GetClientByConnectionIdAsync(string connectionId)
    {
        if (_connectionIndex.TryGetValue(connectionId, out var clientId) &&
            _clients.TryGetValue(clientId, out var client) &&
            client.ConnectionId == connectionId)
        {
            return Task.FromResult<ClientRegistration?>(client);
        }
        return Task.FromResult<ClientRegistration?>(null);
    }

    public Task<IReadOnlyList<ClientRegistration>> GetAllClientsAsync()
    {
        return Task.FromResult<IReadOnlyList<ClientRegistration>>(_clients.Values.ToList());
    }

    public Task DeleteClientAsync(Guid clientId)
    {
        if (_clients.TryRemove(clientId, out var client))
        {
            _connectionIndex.TryRemove(client.ConnectionId, out _);
        }
        return Task.CompletedTask;
    }

    public Task<ClientRegistration?> RenewClientAsync(
        Guid clientId, string? expectedSubject, IReadOnlySet<string> groups, DateTime? tokenExpiry)
    {
        while (_clients.TryGetValue(clientId, out var current))
        {
            if (AccessPolicy.SameIdentity(current.Subject, expectedSubject) != AccessVerdict.Allowed)
            {
                return Task.FromResult<ClientRegistration?>(null);
            }

            var renewed = current with { Groups = groups.ToHashSet(), TokenExpiry = tokenExpiry };
            if (_clients.TryUpdate(clientId, renewed, current))
            {
                return Task.FromResult<ClientRegistration?>(renewed);
            }
        }

        return Task.FromResult<ClientRegistration?>(null);
    }

    // ========== Sessions ==========

    public Task SaveSessionAsync(TransferSession session)
    {
        _sessions[session.TransferId] = session;
        return Task.CompletedTask;
    }

    public Task<TransferSession?> GetSessionAsync(string transferId)
    {
        if (_sessions.TryGetValue(transferId, out var session))
        {
            if (session.ExpiresAtUtc < DateTime.UtcNow)
            {
                _sessions.TryRemove(transferId, out _);
                return Task.FromResult<TransferSession?>(null);
            }
            return Task.FromResult<TransferSession?>(session);
        }
        return Task.FromResult<TransferSession?>(null);
    }

    public Task<int> CountTransfersOpenedByAsync(Guid senderId)
    {
        var now = DateTime.UtcNow;
        var count = _sessions.Count(entry =>
            entry.Value.OpenedBySender && entry.Value.SenderId == senderId && entry.Value.ExpiresAtUtc > now);
        return Task.FromResult(count);
    }

    public Task ExtendSessionExpiryAsync(string transferId, DateTime newExpiry)
    {
        // One step with its read, as IStateStore asks: a delete in between must not be undone.
        while (_sessions.TryGetValue(transferId, out var session) && session.ExpiresAtUtc > DateTime.UtcNow)
        {
            if (_sessions.TryUpdate(transferId, session with { ExpiresAtUtc = newExpiry }, session)) break;
        }

        return Task.CompletedTask;
    }

    public Task DeleteSessionAsync(string transferId)
    {
        _sessions.TryRemove(transferId, out _);
        return Task.CompletedTask;
    }
}


/// <summary>
/// YARP copies a request body to the destination without flushing, so a small write that follows a
/// pause waits in the outbound connection's buffer until more bytes come or the body ends. The
/// chunks that close a transfer are small and follow the last batch after a pause: the
/// acknowledgements and the Complete signal of a transfer that had in fact been delivered stalled
/// behind it. A transform cannot replace the outgoing content, so the handler does.
/// </summary>
sealed class FlushingForwarderHttpClientFactory : ForwarderHttpClientFactory
{
    protected override HttpMessageHandler WrapHandler(ForwarderHttpClientContext context, HttpMessageHandler handler) =>
        new FlushingHandler(handler);

    private sealed class FlushingHandler(HttpMessageHandler inner) : DelegatingHandler(inner)
    {
        protected override Task<HttpResponseMessage> SendAsync(HttpRequestMessage request, CancellationToken cancellationToken)
        {
            if (request.Content is { } content)
            {
                request.Content = new FlushingContent(content);
            }

            return base.SendAsync(request, cancellationToken);
        }
    }
}

/// <summary>Forwards another content's body, flushing the destination after every write.</summary>
sealed class FlushingContent : HttpContent
{
    private readonly HttpContent _inner;

    public FlushingContent(HttpContent inner)
    {
        _inner = inner;
        foreach (var header in inner.Headers)
        {
            Headers.TryAddWithoutValidation(header.Key, header.Value);
        }
    }

    protected override Task SerializeToStreamAsync(Stream stream, TransportContext? context) =>
        _inner.CopyToAsync(new FlushOnWriteStream(stream));

    protected override bool TryComputeLength(out long length)
    {
        length = _inner.Headers.ContentLength ?? -1;
        return _inner.Headers.ContentLength.HasValue;
    }

    private sealed class FlushOnWriteStream(Stream inner) : Stream
    {
        public override bool CanRead => false;
        public override bool CanSeek => false;
        public override bool CanWrite => true;
        public override long Length => throw new NotSupportedException();
        public override long Position { get => throw new NotSupportedException(); set => throw new NotSupportedException(); }
        public override void Flush() => inner.Flush();
        public override Task FlushAsync(CancellationToken cancellationToken) => inner.FlushAsync(cancellationToken);
        public override int Read(byte[] buffer, int offset, int count) => throw new NotSupportedException();
        public override long Seek(long offset, SeekOrigin origin) => throw new NotSupportedException();
        public override void SetLength(long value) => throw new NotSupportedException();
        public override void Write(byte[] buffer, int offset, int count) { inner.Write(buffer, offset, count); inner.Flush(); }

        public override async ValueTask WriteAsync(ReadOnlyMemory<byte> buffer, CancellationToken cancellationToken = default)
        {
            await inner.WriteAsync(buffer, cancellationToken);
            await inner.FlushAsync(cancellationToken);
        }
    }
}

public record RenewalRequest(string? ExpectedSubject, HashSet<string> Groups, DateTime? TokenExpiry);
