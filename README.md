# TransportR

[![Build Status](https://github.com/nicopon/TransportR/actions/workflows/dotnet.yml/badge.svg)](https://github.com/nicopon/TransportR/actions/workflows/dotnet.yml)
[![NuGet](https://img.shields.io/nuget/v/TransportR.svg)](https://www.nuget.org/packages/TransportR/)
[![.NET](https://img.shields.io/badge/.NET-10.0-512BD4)](https://dotnet.microsoft.com/)
[![License](https://img.shields.io/badge/license-MIT-green.svg)](LICENSE)
[![Open in GitHub Codespaces](https://github.com/codespaces/badge.svg)](https://codespaces.new/nicopon/TransportR?quickstart=1)

**Move large record sets between .NET applications that cannot reach each other directly — through one hub
both sides call out to, resuming after network cuts, with bounded memory.**

TransportR is a library, not a broker: a sender streams typed records to one receiver, the hub relays the
bytes without decoding or keeping them, and the sender learns that the receiver acknowledged every batch.
An acknowledged batch is in the receiver's buffer, not yet taken by the code that consumes it. A receiver that
dies once `CompleteAsync` has returned loses what it had not consumed; confirming that a batch was
processed is left to the application.

---

## When it fits, and when it does not

**It fits** when applications sit in different network zones and need to exchange bulk data — ETL, data sync,
bulk imports — without opening a path between every pair of them:

```
Without a hub:                         With TransportR:
┌────────┐     ┌────────┐              ┌────────┐     ┌─────┐     ┌────────┐
│Sender 1│────▶│Receiver│              │Sender 1│────▶│     │◀────│Receiver│
└────────┘     └────────┘              └────────┘     │     │     └────────┘
┌────────┐          ▲                  ┌────────┐     │ Hub │
│Sender 2│──────────┘                  │Sender 2│────▶│     │
└────────┘                             └────────┘     └─────┘

The receiver must be reachable         Every application connects out to the hub;
by every sender: N × M paths.          only the hub is reachable: N + M paths.
```

**It does not fit** when you need:

- **Other languages than .NET** — the client exists for .NET only.
- **Fan-out or pub/sub** — a transfer has one sender and one receiver.
- **Persistence or replay** — the hub stores nothing; until the receiver acknowledges a batch, only the
  sender holds it. A sender that dies takes its transfer with it: resilience covers network cuts, not the death
  of a process, and resuming means a new transfer from the start ([Resilience](./ResilienceArchitecture.md)).
  Use Kafka or RabbitMQ for that.

### Compared with what you may use today

| | gRPC streaming | Outbound relay + gRPC | File drop (SFTP, MFT) | Kafka | **TransportR** |
|--|--|--|--|--|--|
| **Must be reachable** | The server end | The relay; both ends connect out to it | The file server | The brokers | The hub |
| **Data at rest in between** | None | None | Files, until picked up and deleted | Retained per topic | None |
| **Who can read the payload in between** | Whoever terminates TLS on the path | The relay, unless the application encrypts | The file server, unless the files are encrypted | The brokers, unless the application encrypts | The hub and its front end, unless end-to-end encryption is on |
| **Receiver starts consuming** | As data is sent | As data is sent | Once the file is complete | As data is produced | As data is sent |
| **Sender learns delivery** | If the application builds it | If the application builds it | No — only that the upload ended | No — only that the brokers have it | Yes — every batch is acknowledged by the receiver |
| **After a network cut** | Up to the application | Up to the application | Per file, where client and server support it | From the consumer's committed offset | From the receiver's last batch |
| **Replay, fan-out** | No | No | Several readers can fetch a file | Yes | No |
| **Languages** | Many | Many | Any | Many | .NET only |
| **To operate** | Nothing | A relay: a managed service (Azure Relay Hybrid Connections) or a reverse tunnel you host | A file server | A cluster | One ASP.NET Core app (+ Redis and a sticky load balancer for HA) |

An outbound relay that carries gRPC gives the same N + M topology, with outbound connections only. What it leaves
to each application is what TransportR is for:

- an acknowledgement for every batch;
- resumption from the receiver's last batch;
- a memory bound at each end, for a caller that sets one;
- groups that decide who may send to whom.

---

## Quick Start

Three programs on one machine: a hub, a receiver and a sender.

```bash
# The hub
dotnet new web -o Hub
dotnet add Hub package TransportR.Hub

# Each application: the client, and a serializer, the same at both ends
dotnet new console -o Receiver
dotnet add Receiver package TransportR.Client
dotnet add Receiver package TransportR.Serialization.MessagePack
dotnet new console -o Sender
dotnet add Sender package TransportR.Client
dotnet add Sender package TransportR.Serialization.MessagePack
```

Each block below is the whole content of the file it names.

### 1. The hub

Any ASP.NET Core application can host it:

```csharp
// Hub/Program.cs
using TransportR.Hub;

var builder = WebApplication.CreateBuilder(args);

builder.Services.AddDataHub()
    .UseDevMode();   // trusts client-provided identity — see the Security guide before production

var app = builder.Build();
app.MapDataHub();
app.Run("http://localhost:5252");
```

The hub picks no serializer: it forwards opaque bytes and never decodes a payload.

### 2. The records

Both applications declare the type they exchange. Add this file to `Receiver` and to `Sender`:

```csharp
// Order.cs
public record Order(int Id, decimal Amount);
```

### 3. A receiver

```csharp
// Receiver/Program.cs
using TransportR.Client;
using TransportR.Serialization.MessagePack;

var hubUrl = "http://localhost:5252";
using var stop = new CancellationTokenSource();
Console.CancelKeyPress += (_, e) => { e.Cancel = true; stop.Cancel(); };

await using var receiver = new TransportRClientBuilder<Order>()
    .WithUrl(hubUrl)
    .WithMessagePackSerialization()
    .WithReceiveCapacity(maxItems: 10_000)  // size backpressure to your payload; see Configuration
    .Build();

receiver.OnTransferStarted(async transfer =>
{
    // The handler owns the handle and must release it. The loop below ends only once the
    // transfer has reached its outcome, not at the last item, so releasing right after it
    // is correct.
    await using (transfer)
    {
        await foreach (var order in transfer.ReceiveAsync())
        {
            Console.WriteLine($"Received: {order.Id}");
        }
    }
});

// In dev mode a client names its groups; with authentication they come from its token.
await receiver.ConnectAsync(["receivers"]);
Console.WriteLine("Connected. Ctrl+C to stop.");
await Task.Delay(Timeout.Infinite, stop.Token).ConfigureAwait(ConfigureAwaitOptions.SuppressThrowing);
```

### 4. A sender

```csharp
// Sender/Program.cs
using TransportR.Client;
using TransportR.Serialization.MessagePack;

var hubUrl = "http://localhost:5252";

// Connect to hub
await using var sender = new TransportRClientBuilder<Order>()
    .WithUrl(hubUrl)
    .WithMessagePackSerialization()
    .WithMaxInFlightBatches(8)              // size backpressure to your payload; see Configuration
    .Build();

await sender.ConnectAsync(["senders"]);

// Find a receiver and start transfer
var receivers = await sender.GetReceiversAsync("receivers");
await using var transfer = await sender.InitTransferAsync(receivers.First(r => r.IsConnected).ClientId);

// Stream data (auto-batched, auto-compressed)
for (var id = 1; id <= 1_000; id++)
    await transfer.SendAsync(new Order(id, Amount: 9.99m));

await transfer.CompleteAsync();
```

`CompleteAsync` returns once the receiver has acknowledged every batch; it throws `TransferFailedException`
otherwise, whose `Category` says why ("Failures" in the [client README](./src/TransportR.Client/README.md)).

### 5. Run them

In this order, each in a terminal of its own:

```bash
dotnet run --project Hub
dotnet run --project Receiver
dotnet run --project Sender
```

Start the sender once the receiver says it is connected: the sender looks for a receiver, and fails when there is none.
The receiver then prints 1,000 orders and goes on listening; the sender ends.

---

## What it guarantees, and how that is checked

Each behaviour below is exercised by a scenario that runs real processes: hub, sender and receiver, and where
needed an identity provider, a fault-injecting proxy or a second hub. A scenario asserts the exact
number of rows received (2,000,000), the sender's own report that every batch was acknowledged and, where
stated, a memory ceiling. `./scripts/test-all.sh` runs them all; see [`scripts/README.md`](./scripts/README.md).

| Behaviour | Checked by |
|---|---|
| **Resumes after network faults** from the receiver's last batch, without loss or duplicates | `chaos` (bandwidth cap, latency, connection resets and timeouts injected mid-transfer by Toxiproxy), `chaos-cut-sender`, `chaos-cut-receiver` (one side's link held silent, then closed) |
| **Bounded memory** against a slow consumer, when bounds are set | `slow-receiver`: receiver under its 300 MB ceiling (182–193 MB measured), where the same run without the byte bound reaches 870 MB |
| **Authentication on both planes**, groups taken from token scopes | `oidc`, `embedded-idp`; `data-plane-probe` asks the live hub to serve anonymous and wrong-role stream requests and expects refusals |
| **Two hubs behind a load balancer**, with affinity handoff | `ha-redis` (Redis state store), `ha-no-shared-state`; `ha-transfer-affinity` (one sender's two transfers on two hubs, every stream back to the hub of its bridge after a cut) |
| **This page's Quick Start** | Its receiver and sender run against a local hub in `ReadmeQuickStartTests`, which counts every order received and fails when this page shows other code; its hub configuration runs in an integration test |
| **Encrypted end to end**, when both ends enable it | `sealed`, `byte-stream-sealed-cut-sender` (both ends report the level, and the key is in no output); in process, `EndToEndAdversaryTests` |

Unit and in-process integration tests run in CI; the scenarios run on demand.

### Performance, and its conditions

On one machine over loopback, the `default` scenario moves 2 million orders (about 500 bytes each as JSON) at
450,000 to 630,000 items per second on the sender side. The range covers MessagePack and JSON
(five interleaved runs each). The sample receiver, which writes every row to CSV, holds the end-to-end rate near
135,000 items per second. Over a real network, bandwidth and item size decide.

**One transfer has a ceiling of its own**: one serialization worker, and one connection per hop, never spread over
several. Over a long round trip:

- **hub to receiver**: one TCP connection's window;
- **sender to hub in segments** (the fallback): one 512 KB segment per round trip, the price of a segment being a short
  request, which passes a front end that holds request bodies back. Over loopback behind a latency-injecting proxy (not
  a WAN), a transfer moved about 22, 9.3 and 4.7 MB/s at 20, 50 and 100 ms of round trip, 84 to 90 % of that bound.

Where the path carries a WebSocket, a write stream uses it and waits for no answer between messages; otherwise it falls
back on segments when the stream opens (`WithWriteTransport`;
[Architecture](./TransportRArchitecture.md#data-plane-transport-http11-websocket-or-segments)).
The figures above are those of segments; no WebSocket rate is published.

---

## Configuration

The library reads no environment variable: a client is configured on its builder, a hub on `AddDataHub()`.
The variables used by `scripts/` belong to the samples, not to the packages.

| Builder call | Default | What it sets |
|---|---|---|
| `WithClientId(id)` | random `Guid` | Stable client identifier across restarts (for targeted sends and per-pair pre-shared keys) |
| `WithBatchSize(n)` | `1000` | Items per batch |
| `WithBatchTimeout(timeout)` | `1 s` | Flush a partial batch after this long: a whole number of milliseconds, at least one |
| `WithAcknowledgementTimeout(timeout)` | `60 s` | How long a sender tolerates a receiver that acknowledges nothing before it fails the transfer: above zero, at most 4,294,967,294 milliseconds |
| `WithMaxInFlightBatches(n)` | unbounded | Sender-side backpressure, in batches |
| `WithReceiveCapacity(items, bytes)` | unbounded | Receiver-side backpressure, first bound reached wins |
| `WithMaxBatchBytes(bytes)` | `256 MiB` | The largest batch on the wire, at both ends: a receiver fails the transfer on a larger one |
| `WithWriteTransport(policy)` | `PreferWebSocket` | What carries a write stream: a WebSocket, else segments; `RequireWebSocket` fails without one, `SegmentsOnly` never asks |
| `ConfigureHttpHandler(configure)` | none | The `SocketsHttpHandler` of every request, for a proxy, a client certificate or a certificate authority: `Build()` refuses cookies and automatic decompression |
| `WithEndToEndEncryption(...)` | off | Seals every batch from one end to the other, with an optional pre-shared key; both ends set it alike |

**Set both backpressure bounds.** Out of the box there is none, and either bound alone moves the backlog to the
other process; `Build()` warns through `WithLoggerFactory` when neither is set, so configure a logger factory to see it ("Backpressure" in [Resilience](./ResilienceArchitecture.md)).

### Serialization

| Package | Format | Notes |
|---|---|---|
| `TransportR.Serialization.MessagePack` | Binary + LZ4 | Any POCO, no attributes or schema needed. Recommended default |
| `TransportR.Serialization.Json` | Text + Zstd | `compress: false` puts plain JSON on the wire, for debugging |
| `TransportR.Serialization.Arrow` | Arrow IPC + LZ4 | Apache Arrow `RecordBatch` only; bound the receiver in bytes |
| `new ByteStreamClientBuilder(batchBytes)`, in `TransportR.Client` | Raw bytes, never compressed | A client of its own: no serializer, no codec, no item type ("Moving raw bytes" in the [client README](./src/TransportR.Client/README.md#moving-raw-bytes)) |

Both ends of a transfer use the same serializer and settings, or are both `ByteStreamClient`s; otherwise the
transfer fails.

### Security

- **OAuth 2.0 / OpenID Connect** — works with any provider issuing JWT access tokens with the standard `scope`
  claim (tested with OpenIddict and IdentityServer). One that carries rights elsewhere, such as Entra ID app
  roles, is supported through your own `IClientIdentityProvider`.
- **Token renewal** — a client with a token provider renews ahead of expiry; the hub closes connections whose
  token ran out and ends their transfers.
- **Group access rules** — `transportr:group:<name>` scopes put a client in groups, and `DefaultFlowControlService`
  says which group may send to which. Without a flow control service, any group reaches any other.
- **End-to-end encryption**, off by default — the hub forwards batches it cannot read ("End-to-end encryption" in
  the [client README](./src/TransportR.Client/README.md#end-to-end-encryption)).

For development, `TransportR.Auth.SimpleIdp` (not published to NuGet) embeds an OpenIddict provider in the
hub. See the [Security guide](./SecurityArchitecture.md).

---

## Project status

- **Stable (1.x).** No 1.x release breaks the public API or a documented contract: a breaking change waits for 2.0.
  Every 1.x hub works with every 1.x client; which to update first is under
  ["Deploying the hub"](./src/TransportR.Hub/README.md#deploying-the-hub).
- **One downstream project integrates it so far**: [DtPipe](https://github.com/nicopon/dtpipe), a CLI that streams,
  transforms and anonymizes data across databases and file formats.
- **The hub is on the path.** All traffic crosses it. High availability needs the Redis state store and
  effective session affinity at the load balancer, not merely preferred affinity
  (see [Architecture](./TransportRArchitecture.md#high-availability-ha)).
- **Tested on a limited set of environments**: YARP and a stock nginx, Azure App Service, a client behind a proxy,
  clients on Windows, Linux and macOS, two identity providers, each with its settings under
  ["Deploying the hub"](./src/TransportR.Hub/README.md#deploying-the-hub). Reports from other environments are welcome.

---

## Documentation

| To use it | Covers |
|---|---|
| [Client](./src/TransportR.Client/README.md) | Options, contracts, failures, troubleshooting |
| [Hub](./src/TransportR.Hub/README.md) | Integration, deployment, transfers the host opens |
| [Arrow](./src/TransportR.Serialization.Arrow/README.md), [Redis](./src/TransportR.Storage.Redis/README.md) | Moving `RecordBatch`es; the state store of several hubs |
| [Security](./SecurityArchitecture.md) | Authentication, groups, access rules, token renewal |

| To understand or change it | Covers |
|---|---|
| [Architecture](./TransportRArchitecture.md) | Control plane and data plane, wire protocol, HA |
| [Resilience](./ResilienceArchitecture.md) | Reconnection, resumption, backpressure, how a transfer ends, every timing |
| [Scripts](./scripts/README.md) | The scenarios, and what each one asserts |

### Repository layout

```
src/        Libraries (NuGet packages): core, client, hub, serializers, Redis store, dev IdP
samples/    DataHub, Sender, Receiver, TestIdp, DatabaseInitializer, Shared
tests/      Unit and integration tests, Quick Start snippets, the YARP proxy of the HA scenarios
scripts/    Build, data generation, scenarios
```

### Try it locally

```bash
git clone https://github.com/nicopon/TransportR.git
cd TransportR
./scripts/init.sh                    # downloads Toxiproxy, generates 2M test orders
./scripts/run-benchmark.sh default
```

---

## License

MIT — see [LICENSE](LICENSE).
