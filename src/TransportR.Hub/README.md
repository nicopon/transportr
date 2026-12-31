# TransportR.Hub

The hub of [TransportR](https://github.com/nicopon/TransportR), for an ASP.NET Core application to host. It registers
clients, opens the transfers between them, and relays their bytes without decoding or storing them.

[Host the hub](#host-the-hub) · [Before production](#before-production) · [Several hubs](#several-hubs) ·
[Stopping a hub](#stopping-a-hub) · [Monitoring](#monitoring) · [In front of the hub](#in-front-of-the-hub) ·
[Transfers the host opens](#transfers-the-host-opens) · [Testing](#testing)

## Host the hub

```bash
dotnet add package TransportR.Hub
dotnet add package Microsoft.AspNetCore.Authentication.JwtBearer --version "10.0.*"
```

```csharp
using Microsoft.AspNetCore.Authentication.JwtBearer;
using TransportR.Hub;

var builder = WebApplication.CreateBuilder(args);

// Who is calling: tokens from your identity provider
builder.Services.AddAuthentication(JwtBearerDefaults.AuthenticationScheme)
    .AddJwtBearer(options =>
    {
        options.Authority = "https://idp.example.com";
        options.Audience = "transportr";   // the audience your provider puts in its tokens
    });
builder.Services.AddAuthorization();

// Who may send to whom
builder.Services.AddDataHub().UseFlowControl(rules =>
{
    rules.Groups["senders"]   = new GroupAccess { CanSendTo = ["receivers"] };
    rules.Groups["receivers"] = new GroupAccess { CanSendTo = [] };
});

var app = builder.Build();
app.UseAuthentication();
app.UseAuthorization();
app.MapDataHub();
app.Run();
```

- **Tokens** carry a `transportr:group:<name>` scope for each group of the client. A provider that puts rights elsewhere
  needs an `IClientIdentityProvider` of yours, registered before or after `AddDataHub()`.
- **The audience** is worth having. Where the provider sets none, set `TokenValidationParameters.ValidateAudience` to
  `false`: the hub then accepts any token of that provider that carries a group scope.
- **In development**, `AddDataHub().UseDevMode()` replaces all of the above and trusts what a client claims. Without it
  and without the authentication lines, the hub starts, then answers `500` to every request.
- **Under a prefix**, `app.MapDataHub("/transportr")` serves clients whose URL is `https://host/transportr`.
- **If NuGet warns `NU1903`** about `Microsoft.Bcl.Cryptography`, which JwtBearer brings, reference that package at
  `10.0.*` too.

The hub needs no serializer: only the two ends of a transfer read its content.

## Deploying the hub

### Before production

- **Tokens are validated**: no `UseDevMode()`.
- **Access rules are set** with `UseFlowControl`. Without them, any client holding a group may send to any other
  (["Group Access Rules"](https://github.com/nicopon/TransportR/blob/main/SecurityArchitecture.md#group-access-rules-flow-control)).
- **The proxy relays the hub's traffic** as it comes ([below](#in-front-of-the-hub)).
- **A readiness check** is mapped ([below](#monitoring)).
- **`DrainTimeoutSeconds` is set**, if stopping a hub should not cut its transfers ([below](#stopping-a-hub)).

A client that opens transfers itself is held to 32 handshakes at once on an instance and 256 open transfers. Past either,
its request is refused with a `429`. `AccessOptions.MaxHandshakesPerClient` and `MaxOpenTransfersPerClient` change the
ceilings, and `null` lifts one.

A host can also issue the tokens itself, exchanging a key each client holds for a short token. That makes it a security
component: HTTPS only, keys stored hashed, expiring and revocable, failed exchanges limited.
[DtPipe](https://github.com/nicopon/dtpipe)'s coordinator works this way. `TransportR.Auth.SimpleIdp` is for development
only.

### Updating

- **Update the hubs before the clients.** Every 1.x hub works with every 1.x client, and hubs of different 1.x releases
  can share a Redis store, so neither has to be done all at once. A feature that needs both sides works once both have it.
- **Update the TransportR packages of one application together.** NuGet warns about a mix (`NU1608`).

### Several hubs

```csharp
builder.Services.AddDataHub()
    .UseRedisStore("localhost:6379")
    .UseAffinityHandoff();
```

Several hubs need two things:

- **a shared store**, [`TransportR.Storage.Redis`](https://github.com/nicopon/TransportR/blob/main/src/TransportR.Storage.Redis/README.md);
- **session affinity that the load balancer always honours**, and a health check that takes a lost hub out of rotation.
  The transfers of that hub can then resume on another one.

`UseAffinityHandoff()` sends a sender to the hub that holds its receiver. How it works, and what happens to a transfer
whose hub is lost, is in ["Affinity Handoff"](https://github.com/nicopon/TransportR/blob/main/ResilienceArchitecture.md#4-affinity-handoff-ha).

### Stopping a hub

A hub that shuts down refuses new transfers and registrations, and closes its clients' event streams so that they register
on another hub. For the transfers under way, set `DataPlaneConfiguration.DrainTimeoutSeconds` to how long the stop may
wait for them:

```csharp
builder.Services.AddDataHub().ConfigureDataPlane(o => o.DrainTimeoutSeconds = 25);
```

- **At 0, the default**, the hub does not wait: a transfer over segments is cut at once, and one over a WebSocket has
  until `HostOptions.ShutdownTimeout`.
- **With another hub**, a transfer moves there, and the stopping hub no longer waits for it.
- **Keep it under `HostOptions.ShutdownTimeout`** (30 s by default), which bounds the whole shutdown: the hub warns at
  startup otherwise. Keep it under `ClientRegistryConfiguration.DisconnectedGraceSeconds` (300 s by default) too, past
  which the hub has forgotten its clients.

### Monitoring

```csharp
builder.Services.AddHealthChecks().AddDataHub();
app.MapHealthChecks("/health/ready");
```

- **Readiness** is `Unhealthy` as soon as the hub shuts down. It is `Degraded`, still answered `200`, when the store does
  not answer: every hub shares it, and a failure would take them all out of rotation at once. The check answers within half
  a second, so give the load balancer's probe at least 1 s.
- **Metrics and traces**: subscribe to `TransportRHubDiagnostics.MeterName` and `ActivitySourceName` (both
  `"TransportR.Hub"`) for the clients connected, the transfers active and ended (by `transportr.end_reason`), the bytes
  relayed, the write streams opened, and the `transportr.hub.init_transfer` spans.
- **`IHubProgressMonitor`**, when you register one, is told the transport of each write stream
  (`OnWriteStreamOpened`) and of each client's probe (`OnWriteTransportProbed`). The hub logs both: that is where to read
  what a client obtained behind a given proxy.
- **Who is who**: `ClientInfo.Subject` stays `null` in discovery unless
  `ClientRegistryConfiguration.ExposeSubjectInDiscovery` is set.

Every other setting and its default is in
["What a deployment sets"](https://github.com/nicopon/TransportR/blob/main/ResilienceArchitecture.md#what-a-deployment-sets).

### In front of the hub

A reverse proxy has to do the following; every route is under
["Communication Channels"](https://github.com/nicopon/TransportR/blob/main/TransportRArchitecture.md#communication-channels).

- **Let both paths through, with every method**: `/api/client/*` carries the control requests, the events stream and the
  token renewal (`PUT`), and `/api/stream/*` the data (`GET` and `POST`).
- **Relay a long `GET` as it is written**, without buffering. The hub sends `X-Accel-Buffering: no`, which nginx honours.
- **Keep its idle limit above 30 s.** A quiet stream carries something every 15 s, and a segment can wait 30 s for its
  answer. The 60 s of a default nginx and the 240 s of App Service are fine.
- **Relay the WebSocket upgrade** (`Upgrade` and `Connection`) on `GET /api/stream/{id}/send`. Without it, clients use
  segments: short `POST` requests of at most 512 KB, under nginx's default `client_max_body_size` of 1 MB.
- **Speak HTTP/1.1 to the hub.** TransportR's clients ask for nothing else, and a proxy that speaks HTTP/2 to the hub is
  not validated, App Service aside.

Keep TLS even with end-to-end encryption: the tokens, the control requests and the metadata rely on it.

[`ws.conf.template`](https://github.com/nicopon/TransportR/blob/main/scripts/nginx/ws.conf.template) is the nginx configuration of the tests, without TLS, and
[`samples/DataHub/Dockerfile`](https://github.com/nicopon/TransportR/blob/main/samples/DataHub/Dockerfile) builds a container image from the repository root.

### Validated environments

| Front end | Write stream | Run |
|---|---|---|
| Azure App Service, Linux, `http20Enabled=true`, `http20ProxyFlag=1` | WebSocket | clients on Linux, macOS and Windows, one behind a proxy taken from the system's proxy settings. Kestrel must keep accepting HTTP/1.1: a container restricted to HTTP/2 failed App Service's health check under this flag |
| App Service, Linux, `sitecontainers`, `http20Enabled=false`, `http20ProxyFlag=0` | segments | transfers of 200 items, of 2 million, and of 460 s to a throttled receiver, each complete to the item, no 408 or 499 on `/send` |
| `tests/TransportR.TestProxy` (YARP) | WebSocket | relays the upgrade and the affinity cookie. YARP does not flush a request body at each write: to carry segments, it needs a flushing `IForwarderHttpClientFactory`, as in the [TestProxy](https://github.com/nicopon/TransportR/blob/main/tests/TransportR.TestProxy/Program.cs) |
| Toxiproxy | WebSocket | the cut scenarios |
| stock nginx, a `proxy_pass` that sets neither upgrade header (`nginx-default`) | segments | |
| stock nginx relaying the upgrade (`nginx-ws`, `scripts/nginx/ws.conf.template`) | WebSocket | 2 million items, both write streams over WebSocket |

The 460 s transfer on App Service had each end's streams cut and reopened twice, for a cause not established; it completed
to the item. Not recorded: which HTTP version App Service spoke to the hub, and whether a proxy counts a WebSocket's
keepalive frames as traffic.

## Transfers the host opens

A host that coordinates its own clients can open each transfer itself, instead of leaving it to a sender. It names both
clients by their `ClientId`:

```csharp
var initiator = app.Services.GetRequiredService<ITransferInitiator>();
var transferId = await initiator.InitTransferAsync(senderId, receiverId, TimeSpan.FromSeconds(20));

// To end the run before the transfer completes, on the instance that carries it:
await app.Services.GetRequiredService<ITransferTerminator>().TerminateAsync(transferId);
```

The transfer goes through the same authorization and handshake as one a sender opens. `InitTransferAsync` returns once
both clients hold their handles. The receiver sees an ordinary `OnTransferStarted`; the sender gets its handle through
`OnSendRequested`, and refuses the transfer if it attached no handler:

```csharp
sender.OnSendRequested(async send =>
{
    await Task.Yield();   // the hub waits for the handler up to its first await: answer it before sending
    await using (send)
    {
        foreach (var order in GetOrders())
            await send.SendAsync(order);
        await send.CompleteAsync();
    }
});
```

- **`TerminateAsync`** ends the transfer on both clients, which fail with `TransferFailedException` (`EndedByHub`).
- **`AccessOptions.ClientsMayOpenTransfers = false`** reserves opening transfers to the host: a client is then refused
  `GetReceiversAsync` and `InitTransferAsync`. The host's own transfers count against no ceiling.
- **With several hubs**, call `InitTransferAsync` on the hub that holds both clients' event streams, and `TerminateAsync`
  on the one that carries the transfer.
- **Under end-to-end encryption**, the host still chooses the receiver
  (["End-to-End Encryption"](https://github.com/nicopon/TransportR/blob/main/SecurityArchitecture.md#end-to-end-encryption)).

## Testing

Over an ASP.NET Core `TestServer`, a test gets the hub as production does. Every clock and timer of the hub reads the
`TimeProvider` of the container, so a test moves its own instead of waiting:

```csharp
var clock = new FakeTimeProvider();                  // Microsoft.Extensions.TimeProvider.Testing

using var host = new HostBuilder()
    .ConfigureWebHost(web => web
        .UseTestServer()                             // Microsoft.AspNetCore.TestHost
        .ConfigureServices(services =>
        {
            services.AddSingleton<TimeProvider>(clock);
            services.AddDataHub().UseDevMode();
        })
        .Configure(app =>
        {
            app.UseRouting();
            app.UseEndpoints(endpoints => endpoints.MapDataHub());
        }))
    .Start();

// TestServer relays no WebSocket through CreateHandler(), hence SegmentsOnly.
// clock.Advance(...) runs the hub's timeouts.
await using var sender = new TransportRClientBuilder<Order>()
    .WithUrl("http://localhost")
    .WithHttpMessageHandler(host.GetTestServer().CreateHandler())
    .WithWriteTransport(WriteTransportPolicy.SegmentsOnly)
    .WithMessagePackSerialization()
    .Build();
```

## License

MIT
