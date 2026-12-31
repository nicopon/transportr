# TransportR.Client

The client of [TransportR](https://github.com/nicopon/TransportR): it streams typed records or raw bytes from one .NET
application to another, through a hub both connect out to. When that fits, and when it does not, is in the
[project's README](https://github.com/nicopon/TransportR/blob/main/README.md#when-it-fits-and-when-it-does-not).

[Send](#send) · [Receive](#receive) · [Failures](#when-a-transfer-fails) · [Raw bytes](#moving-raw-bytes) ·
[Authentication](#authentication) · [Encryption](#end-to-end-encryption) · [Options](#options) · [Network](#network) ·
[Hosting and tests](#dependency-injection-and-tests) · [Troubleshooting](#troubleshooting)

```bash
dotnet add package TransportR.Client
dotnet add package TransportR.Serialization.MessagePack   # or .Json, .Arrow
```

## Send

`Order` is any type of yours, here `public record Order(int Id, decimal Amount);`. The hub runs in dev mode.

```csharp
using TransportR.Client;
using TransportR.Serialization.MessagePack;

await using var client = new TransportRClientBuilder<Order>()
    .WithUrl("http://localhost:5252")
    .WithMessagePackSerialization()
    .WithMaxInFlightBatches(8)            // bounds what the sender holds
    .Build();

await client.ConnectAsync(["senders"]);   // dev mode; with a token, its scopes give the groups

var receivers = await client.GetReceiversAsync("receivers");
await using var transfer = await client.InitTransferAsync(receivers.First(r => r.IsConnected).ClientId);

await transfer.SendAsync(orders);         // one item, an IEnumerable<T> or an IAsyncEnumerable<T>
await transfer.CompleteAsync();           // returns once the receiver has acknowledged every batch
```

`CompleteAsync` tells that the receiver has every batch in memory, not that it has processed them.

`GetReceiversAsync` also lists a client whose connection has just dropped, since it usually comes back within seconds:
prefer those with `IsConnected`.

## Receive

```csharp
await using var client = new TransportRClientBuilder<Order>()
    .WithUrl("http://localhost:5252")
    .WithMessagePackSerialization()
    .WithReceiveCapacity(maxItems: 10_000)   // bounds what the receiver holds
    .Build();

client.OnTransferStarted(async transfer =>   // attach it before connecting, or transfers are refused
{
    await using (transfer)
    {
        await foreach (var order in transfer.ReceiveAsync())
            Save(order);
    }
});

await client.ConnectAsync(["receivers"]);
```

- **The handler owns the handle** and disposes it. `ReceiveAsync` ends once the transfer has reached its outcome, not at
  the last item, so disposing right after the loop is correct. `OnTransferStarted(handler, disposeWhenCompleted: true)`
  does it for a handler that awaits the whole transfer; never use it with one that hands the transfer off and returns.
- **It answers the sender at its first `await`**: do not block before that. The sender's
  `WithHandshakeTimeout` (20 s by default, 5 min at most) bounds the wait.
- **One client, one handler**, which runs once per transfer; those of two transfers may run at the same time.

## When a transfer fails

A network cut is not a failure: the client reconnects, resumes, and says so in its log. A transfer that ends without
delivering its data throws `TransferFailedException`, from `SendAsync` or `CompleteAsync` on the sender and from
`ReceiveAsync` on the receiver:

```csharp
try
{
    await transfer.SendAsync(orders);
    await transfer.CompleteAsync();
}
catch (TransferFailedException e)
{
    logger.LogError(e, "Transfer {TransferId} failed: {Category}", e.TransferId, e.Category);
}
```

The handle is then dead: dispose it, and open another transfer, which starts from the first item.

| `TransferFailedException.Category` | |
|---|---|
| `EndedByHub` | The hub ended the transfer or no longer knows it: a right withdrawn, a timeout, the host's decision |
| `AbandonedByPeer` | The other end gave up; the message says why |
| `AcknowledgementTimedOut` | Nothing acknowledged for `WithAcknowledgementTimeout`; on a receiver, the transfer did not close within it |
| `HandleReleased` | This end disposed its handle first |
| `UndecodableOrUnserializableBatch` | This end could not serialize a batch, or decode one: both ends need the same serializer and settings |
| `ProtocolViolation` | What arrived breaks the wire protocol |
| `EndToEndEncryptionFailed` | The ends are not set alike, or a batch, a key confirmation or a receipt does not verify |
| `Other` | `RequireWebSocket`, and the path to the hub carries no WebSocket |

A request the hub refuses throws `HubRequestFailedException`:

| `HubRequestFailedException.Category` | |
|---|---|
| `Refused` | The target is unknown, out of reach or gone: the hub does not say which. Or the client's own registration is refused, or opening transfers is reserved to the host |
| `RateLimited` | Too many transfers open or opening; retry once one has ended |
| `HandshakeTimedOut` | The handshake, or the hub's answer, took longer than the handshake timeout |
| `TargetRefusedOrFailedToPrepare` | The receiver refused, or its handler failed |
| `EndedDuringHandshake` | The hub ended the transfer before it started |
| `Other` | The hub's answer named no instance to go to, or no transfer |

A request that does not reach the hub, or an answer that is not the hub's or cannot be read (`HttpRequestError` is then
`InvalidResponse`), throws `HttpRequestException`. Messages are generic on purpose: the detail is in the hub's log.

## Moving raw bytes

`ByteStreamClient` moves a file, a pipe or any other stream, with no item type and no serializer. The bytes are cut into
batches of `batchBytes` and never compressed; the boundaries of the sender's calls do not reach the receiver.

```csharp
await using var client = new ByteStreamClientBuilder(batchBytes: 1 << 20)
    .WithUrl("http://localhost:5252")
    .WithMaxInFlightBatches(8)
    .Build();
await client.ConnectAsync(["senders"]);

var receivers = await client.GetReceiversAsync("receivers");
await using var transfer = await client.InitTransferAsync(receivers.First(r => r.IsConnected).ClientId);

await using var source = File.OpenRead("data.bin");
await transfer.CopyFromAsync(source);   // or transfer.WriteAsync(bytes)
await transfer.CompleteAsync();
```

```csharp
await using var client = new ByteStreamClientBuilder(batchBytes: 1 << 20)
    .WithUrl("http://localhost:5252")
    .WithReceiveCapacity(maxBytes: 64 << 20)
    .Build();

client.OnTransferStarted(async transfer =>
{
    await using (transfer)
    {
        await using var file = File.Create("out.bin");
        await transfer.CopyToAsync(file);   // or transfer.ReadAsync(buffer), 0 once the transfer is over
    }
});

await client.ConnectAsync(["receivers"]);
```

`ByteStreamClientBuilder` has the options below, except those that count items or concern a serializer. Both ends are
`ByteStreamClient`s, or neither is. `TransferInfo.BytesTransferred` counts the bytes; `ItemsProcessed` stays 0.

## Authentication

```csharp
.WithClientCredentials(
    tokenEndpoint: "https://idp.example.com/connect/token",
    clientId: "my-client",
    clientSecret: secret,
    scope: "transportr:group:senders")
```

With a token, call `ConnectAsync()` without groups: they come from the token's `transportr:group:<name>` scopes.

| Source | Renewed |
|---|---|
| `WithClientCredentials(...)`: an OAuth2 token endpoint | Yes, ahead of the expiry |
| `WithTokenProvider(ct => ...)`: your own code | Yes, by calling it again |
| `WithAccessToken(token)` | No: the hub closes the client when the token expires |

- **A token the hub refuses** (`401`) is replaced and the request sent again, once. A provider of yours that caches is not
  told which token was refused: until it returns another, the `401` is raised.
- **Rights that change while the client runs** apply at the next renewal, or at once with `RefreshRegistrationAsync()`.
  The client keeps its id and its transfers, except those its new groups no longer allow. The call throws
  `InvalidOperationException` when the client is not connected or cannot reach the hub, and the hub's refusal when no
  group is left.
- **`IsRegisteredAsync()`** asks whether the hub still knows the client. After `false` (a hub that restarted, for
  instance), the client registers again by itself at its next heartbeat, or at once with `RefreshRegistrationAsync()`.

The hub's side is in ["Token Renewal"](https://github.com/nicopon/TransportR/blob/main/SecurityArchitecture.md#token-renewal).

## End-to-end encryption

By default the hub, and whoever terminates TLS on the way, can read the batches. `WithEndToEndEncryption()`, set alike on
both ends, seals them:

```csharp
var client = new TransportRClientBuilder<Order>()
    .WithUrl(hubUrl)
    .WithMessagePackSerialization()
    .WithEndToEndEncryption(peerId => nodeKey) // 32 bytes from this node's own configuration
    .Build();
```

- **Without a key** (`WithEndToEndEncryption()`), it protects against whoever reads the path, not against a hub that
  rewrites it.
- **With a pre-shared key**, a hub that rewrites, truncates or reroutes a transfer makes it fail.

The hub still sees who talks to whom, when and how much. ["End-to-End Encryption"](https://github.com/nicopon/TransportR/blob/main/SecurityArchitecture.md#end-to-end-encryption)
says what each level protects, and against whom.

With one key per pair, give each node a stable identifier and look the key up by the peer's:

```csharp
builder
    .WithClientId(nodeId)
    // keys: a Dictionary<Guid, byte[]> read from this node's own configuration, one key per peer
    .WithEndToEndEncryption(peerId => keys.GetValueOrDefault(peerId));
```

- **Generate a key** with `openssl rand -base64 32`, and give it to both nodes of the pair.
- **Roll it out** in two steps: upgrade both nodes, then enable encryption on both together.
- **No rotation**: change a key on both nodes together. A transfer under way keeps the key it started with.
- **Check it** with `GetTransfers()[i].Protection`.

## Options

| Builder call | Default | What it sets |
|---|---|---|
| `WithMaxInFlightBatches(n)` | unbounded | What the sender holds, in batches not yet acknowledged |
| `WithReceiveCapacity(maxItems, maxBytes)` | unbounded | What the receiver holds; the first bound reached wins |
| `WithBatchSize(n)` | 1000 | Items per batch |
| `WithBatchTimeout(timeout)` | 1 s | How long a partial batch waits before it is sent |
| `WithMaxBatchBytes(bytes)` | 256 MiB | The largest batch, at both ends: a receiver fails the transfer on a larger one |
| `WithAcknowledgementTimeout(timeout)` | 60 s | How long a sender goes without an acknowledgement before it fails the transfer |
| `WithHandshakeTimeout(timeout)` | 20 s | How long opening a transfer may take |
| `WithClientId(id)` | random | A stable identifier across restarts |
| `WithWriteTransport(policy)` | `PreferWebSocket` | [WebSocket or segments](#websocket-or-segments) |
| `WithTokenRefreshThreshold(time)` | 5 min | How far ahead of its expiry a token is renewed, half of what is left at most |
| `WithLoggerFactory(factory)` | none | Where the client logs: set it, its warnings name most causes |
| `ConfigureHttpHandler(configure)` | none | [Proxy, certificates](#network) |

### Memory

**Set both bounds.** One alone moves the backlog to the other process: a bounded receiver leaves the batches piling up in
the sender. The right figure depends on the size of your items, which is why there is no default; `Build()` logs a warning
when neither is set.

`maxBytes` counts bytes on the wire: decoded MessagePack records can take several times that. `WithMaxBatchBytes` also bounds a batch once
decompressed, which MessagePack and Arrow senders do not check: size their batches for the receiver.

### Long round trips

A sender with a window waits once it is full, until the receiver's acknowledgement comes back through the hub. So the
window has to cover the two clients' round trips to the hub, added up:

```
batch size in bytes × MaxInFlightBatches ≥ (sender–hub RTT + receiver–hub RTT) × target bandwidth
```

With each client at 25 ms of round trip from the hub, 100 MB/s takes 5 MB. Eight batches of 64 KB (512 KB) would leave
the sender waiting; batches of 256 or 512 KB with a window of 8 to 16 MB keep it busy. A batch's size in bytes is
`batchBytes` for raw bytes, and otherwise `WithBatchSize` times the serialized size of an item, once compressed.

Over segments, a sender moves one 512 KB segment per sender–hub round trip, whatever its window.

### Serialization

MessagePack is the recommended default: it takes any POCO, without attributes or schema. JSON is slower to produce, and
readable on the wire with `WithJsonSerialization(compress: false)`. Arrow carries `RecordBatch`. For another format,
implement the two methods of `IBatchSerializer<T>` and pass it to `WithSerializer`; the overload that takes
`maxBatchBytes => ...` gives your serializer the bound set by `WithMaxBatchBytes`.

Both ends use the same serializer with the same settings. The builder carries the item type, so a serializer that cannot
carry it does not compile, rather than failing on the first batch.

## Network

The client uses the system's proxy, with its exclusions and PAC script, and answers a Negotiate or NTLM challenge with the
identity of the process; under a service account, that is the account's or the machine's. A Basic challenge goes
unanswered. `ConfigureHttpHandler` changes that, for the hub and for the token requests of `WithClientCredentials`:

```csharp
.ConfigureHttpHandler(handler =>
{
    handler.DefaultProxyCredentials = null; // no proxy is answered with the process's identity
    handler.SslOptions.ClientCertificates = [clientCertificate];
    handler.SslOptions.CertificateChainPolicy = new X509ChainPolicy
    {
        TrustMode = X509ChainTrustMode.CustomRootTrust,
        CustomTrustStore = { authority }
    };
})
```

- A `Proxy` set here replaces the system's for every request, and receives the process's identity unless it has
  `Credentials` of its own.
- `Build()` refuses a handler that keeps cookies or decompresses responses.
- `WithClientCredentials` takes an `HttpClient` of yours as its last parameter, for an identity provider reached another
  way. You keep it and dispose it.

### WebSocket or segments

What a client writes (a sender's data, a receiver's acknowledgements) goes over a WebSocket where the path to the hub
carries one, and over short POST requests, the segments, otherwise.

| `WithWriteTransport` | Where the path carries no WebSocket |
|---|---|
| `PreferWebSocket` (default) | segments for the rest of the transfer, with a warning in the log |
| `RequireWebSocket` | the transfer fails |
| `SegmentsOnly` | never asks for one |

`TransferInfo.WriteTransport` says what a transfer uses, and `WriteTransportFallback` why it has no WebSocket. A proxy in
front of the hub has to relay the upgrade
(["In front of the hub"](https://github.com/nicopon/TransportR/blob/main/src/TransportR.Hub/README.md#in-front-of-the-hub)).

`WithWriteTransportProbe()`, off by default, checks the path after each registration, before any transfer: the client logs
the outcome and the hub gives it to its `IHubProgressMonitor`. It takes up to 5 s on a path that accepts the upgrade
without relaying it, and each transfer still finds its own transport.

## Dependency injection and tests

`AddTransportRClient<T>` and `AddByteStreamClient` register a singleton client that takes the container's `ILoggerFactory`
and `TimeProvider`:

```csharp
builder.Services.AddTransportRClient<Order>((sp, client) => client
    .WithUrl(hubUrl)
    .WithMessagePackSerialization());
```

Inject `IDataSender<T>`, `IDataReceiver<T>`, `IByteSender` or `IByteReceiver`. The container disposes the client; your
code connects it, from a `BackgroundService` for instance.

In a test, `WithHttpMessageHandler(handler, disposeHandler: false)` takes the handler of a `TestServer`, with
`WriteTransportPolicy.SegmentsOnly` since that handler relays no WebSocket; it excludes `ConfigureHttpHandler`.
`WithTimeProvider` takes a fake clock. The hub's README has
[a whole example](https://github.com/nicopon/TransportR/blob/main/src/TransportR.Hub/README.md#testing).

## Observability

- **`GetTransfers()`** gives each transfer's counters, duration, peer, transport and protection.
- **Tracing**: the activity source `TransportRClientDiagnostics.ActivitySourceName` (`"TransportR.Client"`) has a span
  around `InitTransferAsync`, `transportr.client.init_transfer`. The W3C context goes with every request and upgrade.

## Troubleshooting

The client's log (`WithLoggerFactory`) names most causes; why the hub refuses is in the hub's log only.

### Connecting

| `ConnectAsync` throws | Cause |
|---|---|
| `HubRequestFailedException`, `Refused` | The token names no group (`transportr:group:<name>`; in dev mode, `ConnectAsync` was given none), or another subject holds the client id |
| `HttpRequestException`, 401 | The hub does not accept the token: its expiry, issuer or audience |
| `HttpRequestException`, 404 | No TransportR route answered: the URL has a wrong path, or a front end does not relay `/api/client` |
| `HttpRequestException`, 407 | The proxy wants a password: set `DefaultProxyCredentials` in `ConfigureHttpHandler` |
| `HttpRequestException`, no answer in time, after two and a half minutes | A firewall drops the packets, or a front end buffers the events stream instead of relaying it at once |

### Opening a transfer

| Symptom | Cause |
|---|---|
| `GetReceiversAsync` lists no one | No other client is registered, or no access rule lets this one send to them |
| `Refused`, for a receiver it lists | It left (`IsConnected` is false) or, with several hubs, session affinity is not effective |
| `TargetRefusedOrFailedToPrepare` | The receiver has no handler: attach `OnTransferStarted` before `ConnectAsync` |
| `HandshakeTimedOut`, receiver connected | Its handler blocks before its first `await` |

### During a transfer

| Symptom | Cause |
|---|---|
| `EndedByHub` when the token expires, then 401 | A static token is never renewed: use a provider. With one, check that the front end relays `PUT /api/client/{id}/token` |
| `AbandonedByPeer` at the receiver, no error at the sender | The sender released its handle without `CompleteAsync` |
| `AcknowledgementTimedOut`, receiver connected | Its consumer paused that long with a full buffer: raise the sender's `WithAcknowledgementTimeout` |
| Memory grows at one end | Set both bounds: `WithMaxInFlightBatches` on the sender, `WithReceiveCapacity` on the receiver |
| Regular cuts, though the transfer completes | A front end's idle limit is under the 15 s between two keepalives |
| `TransferInfo.WriteTransportFallback` is set | The front end carries no WebSocket; the property says why ([proxy requirements](https://github.com/nicopon/TransportR/blob/main/src/TransportR.Hub/README.md#in-front-of-the-hub)) |

### With end-to-end encryption

| Symptom | Cause |
|---|---|
| `EndToEndEncryptionFailed` at one end, `AbandonedByPeer` at the other, before the first batch | The ends are not set alike: encryption or a key on one only, or two different keys |
| The log says the provider gave no key for a peer | This node lacks the peer's key: the provider returned `null` |
| `Build()` throws `PlatformNotSupportedException` | The platform has no AES-GCM |

## License

MIT
