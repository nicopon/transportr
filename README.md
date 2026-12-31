# TransportR

[![Build Status](https://github.com/nicopon/TransportR/actions/workflows/dotnet.yml/badge.svg)](https://github.com/nicopon/TransportR/actions/workflows/dotnet.yml)
[![NuGet](https://img.shields.io/nuget/v/TransportR.svg)](https://www.nuget.org/packages/TransportR/)
[![.NET](https://img.shields.io/badge/.NET-10.0-512BD4)](https://dotnet.microsoft.com/)
[![License](https://img.shields.io/badge/license-MIT-green.svg)](LICENSE)
[![Open in GitHub Codespaces](https://github.com/codespaces/badge.svg)](https://codespaces.new/nicopon/TransportR?quickstart=1)

**Bulk data transfer between .NET applications that cannot reach each other directly.**

Both applications connect out to a hub you host in ASP.NET Core. The sender streams records or raw bytes to one receiver;
the hub relays them without decoding or storing them. After a network cut, the transfer resumes from the receiver's last
batch.

TransportR is not a message broker: one sender, one receiver, nothing kept. If the two applications can connect directly,
gRPC or plain HTTP is simpler. If you need replay or several consumers, use Kafka or RabbitMQ.

---

## When it fits, and when it does not

**It fits** when applications sit in different network zones and exchange bulk data (ETL, synchronization, imports), and
you do not want to open a path between every pair of them:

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

- **Another language than .NET**: there is no other client.
- **Fan-out, publish/subscribe, persistence or replay**: a transfer has one receiver, and the hub stores nothing.
- **Proof that the data was processed**: the sender learns that the receiver holds every batch in memory, not what the
  application did with it. That confirmation is yours to send.
- **To survive the death of a process**: resuming covers network cuts. When a sender or a receiver dies, the transfer
  starts over.

### Compared with what you may use today

| | gRPC streaming | Relay + gRPC | File drop (SFTP, MFT) | Kafka | **TransportR** |
|--|--|--|--|--|--|
| **Must be reachable** | The server end | The relay | The file server | The brokers | The hub |
| **Data at rest in between** | None | None | Files | Retained per topic | None |
| **Sender learns delivery** | If you build it | If you build it | Only that the upload ended | Only that the brokers have it | Yes, batch by batch |
| **After a network cut** | Up to you | Up to you | Per file, if both tools support it | From the committed offset | From the receiver's last batch |
| **Replay, fan-out** | No | No | Several readers | Yes | No |
| **To operate** | Nothing | A relay, managed or your own | A file server | A cluster | One ASP.NET Core app; Redis and a sticky load balancer for several |

A relay that carries gRPC, such as Azure Relay, gives the same topology. TransportR adds what you would otherwise write on
top: acknowledgement, resumption, memory bounds, and rules on who may send to whom.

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
    .WithReceiveCapacity(maxItems: 10_000)  // bounds what the receiver holds; no bound by default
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
    .WithMaxInFlightBatches(8)              // bounds what the sender holds; no bound by default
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

`CompleteAsync` throws `TransferFailedException` when the transfer fails, with a `Category` that says why
([client README](./src/TransportR.Client/README.md#when-a-transfer-fails)).

### 5. Run them

In this order, each in a terminal of its own:

```bash
dotnet run --project Hub
dotnet run --project Receiver
dotnet run --project Sender
```

Start the sender once the receiver says it is connected: it fails when it finds none. The receiver prints 1,000 orders
and goes on listening.

---

## What it guarantees, and how that is checked

Scenarios run real processes (hub, clients and, where needed, an identity provider, a fault-injecting proxy, Redis or a
second hub) and check that every item arrives once and in order, or that a file arrives identical.

| Behaviour | Scenarios |
|---|---|
| **Resumes after a network cut**, without loss or duplicate | `chaos`, `chaos-cut-sender`, `chaos-cut-receiver` |
| **Bounded memory** in front of a slow consumer, once you set the bounds | `slow-receiver`: under 300 MB, where a run without the byte bound reaches 870 MB |
| **Survives the loss of a hub**: with two hubs, the transfer resumes on the other after a crash or a planned stop, and goes on through a Redis outage | `ha-instance-loss`, `ha-drain`, `ha-store-outage` |
| **Authentication** on control and data alike, groups taken from the token | `oidc`, `embedded-idp`, `data-plane-probe` |
| **End-to-end encryption**, when both ends enable it | `sealed`, `byte-stream-sealed-cut-sender` |
| **Raw bytes** arrive as they left (SHA-256) | `byte-stream`, `byte-stream-cut-sender`, `byte-stream-cut-receiver` |

`./scripts/test-all.sh` runs them, and [`scripts/README.md`](./scripts/README.md) says what each one asserts. CI runs the
unit and in-process tests, and compiles every C# example of the documentation.

### Performance

On one laptop (Apple M5 Pro), over loopback, the `default` scenario moves 2 million orders of about 500 bytes each at
roughly 700,000 items per second with MessagePack and 500,000 with JSON. With the receiver writing every row to CSV, it
stays around 500,000 end to end. These are orders of magnitude: over a network, bandwidth and item size decide.

Raw bytes over a WebSocket, in 256 KB batches, cost about 3 ms of CPU per MiB for the two clients together and 3.5 ms
for the hub; in 16 KB batches, about four times that.

With 8 batches of 256 KB in flight, a transfer moves about 45, 20 and 10 MB/s at 20, 50 and 100 ms of simulated round
trip between each client and the hub; a larger window lifts that bound.

A transfer uses one connection per hop, never several. On a long round trip, that connection and the size of your batches
set the pace ([sizing](./src/TransportR.Client/README.md#long-round-trips)).

---

## Packages

| Package | For |
|---|---|
| [`TransportR.Hub`](./src/TransportR.Hub/README.md) | The ASP.NET Core application that hosts the hub |
| [`TransportR.Client`](./src/TransportR.Client/README.md) | Each sender and receiver; raw bytes need nothing else |
| [`TransportR.Serialization.MessagePack`](./src/TransportR.Serialization.MessagePack/README.md) | Records in binary, LZ4-compressed: the recommended default |
| [`TransportR.Serialization.Json`](./src/TransportR.Serialization.Json/README.md) | Records in JSON, Zstd-compressed, or plain for debugging |
| [`TransportR.Serialization.Arrow`](./src/TransportR.Serialization.Arrow/README.md) | Apache Arrow `RecordBatch` |
| [`TransportR.Storage.Redis`](./src/TransportR.Storage.Redis/README.md) | The state several hubs share |

Both ends of a transfer use the same serializer with the same settings.

**Set a memory bound at both ends.** There is none by default, since the right one depends on the size of your items:
`WithMaxInFlightBatches` on the sender, `WithReceiveCapacity` on the receiver
([all options](./src/TransportR.Client/README.md#options)).

## Security

- **Tokens**: any OAuth 2.0 / OpenID Connect provider that issues JWT access tokens with a `scope` claim; tried with
  OpenIddict and IdentityServer. The client renews its token ahead of its expiry.
- **Groups and rules**: a `transportr:group:<name>` scope puts a client in a group, and the hub's rules say which group may
  send to which. Without rules, any group reaches any other.
- **End-to-end encryption**, off by default: the hub then forwards batches it cannot read.
- **Dev mode** (`UseDevMode()`) trusts whatever a client claims. It is for development only.

The [hub README](./src/TransportR.Hub/README.md) has a complete authenticated hub, and the
[security guide](./SecurityArchitecture.md) what is protected, and against whom.

---

## Project status

- **A hobby project**, maintained on spare time, with no commitment on support or response times.
- **Stable (1.x)**: no 1.x release breaks the public API or a documented contract, and every 1.x hub works with every 1.x
  client.
- **One known user**: [DtPipe](https://github.com/nicopon/dtpipe), a data-streaming CLI by the same author.
- **Tried with** YARP, nginx and Azure App Service in front of the hub, and clients on Windows, Linux and macOS
  ([details](./src/TransportR.Hub/README.md#validated-environments)). Reports from other environments are welcome.

---

## Documentation

| To use it | |
|---|---|
| [Client](./src/TransportR.Client/README.md) | Sending, receiving, failures, options, troubleshooting |
| [Hub](./src/TransportR.Hub/README.md) | Hosting, production checklist, several hubs, reverse proxies |
| [Security](./SecurityArchitecture.md) | Groups and rules, what is protected, token renewal |

| To understand or change it | |
|---|---|
| [Architecture](./TransportRArchitecture.md) | Control plane and data plane, wire protocol, high availability |
| [Resilience](./ResilienceArchitecture.md) | Reconnection, resumption, backpressure, every timing |
| [Scripts](./scripts/README.md) | The scenarios, and what each one asserts |

To run a scenario from a clone:

```bash
git clone https://github.com/nicopon/TransportR.git
cd TransportR
./scripts/init.sh                    # downloads Toxiproxy, generates 2M test orders
./scripts/run-benchmark.sh default
```

`src/` holds the packages, `samples/` a hub, a sender and a receiver, `tests/` the tests and the documentation's snippets,
`scripts/` the scenarios.

## License

MIT, see [LICENSE](LICENSE).
