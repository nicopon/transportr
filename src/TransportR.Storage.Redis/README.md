# TransportR.Storage.Redis

The Redis store that several hubs of [TransportR](https://github.com/nicopon/TransportR) share: client registrations and
transfer sessions, never the data of a transfer. A single hub does not need it.

What several hubs also ask of the load balancer is in the
[hub's README](https://github.com/nicopon/TransportR/blob/main/src/TransportR.Hub/README.md#several-hubs).

```bash
dotnet add package TransportR.Storage.Redis
```

## Usage

```csharp
// Connection string
builder.Services.AddDataHub()
    .UseRedisStore("localhost:6379")
    .UseAffinityHandoff();

// Existing StackExchange.Redis IConnectionMultiplexer in DI (e.g. .NET Aspire or shared cache),
// with an isolated key prefix:
builder.Services.AddDataHub()
    .UseRedisStore(options => options.KeyPrefix = "myapp:")
    .UseAffinityHandoff();
```

`UseRedisStore` accepts a connection string, `ConfigurationOptions`, an `IConnectionMultiplexer` instance, or an
existing `IConnectionMultiplexer` in DI, each with an optional `Action<RedisStateStoreOptions>` to customize `KeyPrefix`
(default `"transportr:"`). The `connectionString` and `ConfigurationOptions` overloads keep their
`IConnectionMultiplexer` private to `RedisStateStore` (without registering it in the host's DI container) and dispose
it on shutdown.

## Features

- **Client registrations**: kept for `ConnectedTtlSeconds` (120 s by default) while the client is connected, and for `DisconnectedGraceSeconds` (300 s by default) once its events stream ends. Each presence heartbeat pushes the expiry back.
- **Transfer sessions**: expire at the session's `ExpiresAtUtc`; heartbeats extend them.
- **Secondary index**: connection id → client id, with the same expiry as the registration.
- **Redis Cluster compatible**: uses only single-key commands and pipelined reads (no multi-key `MGET` / `CROSSSLOT`).
- **Discovery reads the whole registry**: each `GetReceivers` request runs a single-key `ZSET` range (`ZRANGE` after pruning expired scores), then one pipelined `GET` and
  one JSON deserialization per registered client, whatever group the caller filters on. Its cost grows with the number
  of registered clients.

## Key Structure

| Key | Purpose | Expiry |
|-----|---------|--------|
| `transportr:clients:{clientId}` | Client registration | connected TTL, or the grace period once disconnected |
| `transportr:conn:{connectionId}` | ConnectionId → ClientId index | same as the registration |
| `transportr:client_ids` | Sorted set (`ZSET`) of known client ids, scored by expiry and read by discovery | matches the longest registration expiry; expired scores are pruned on read and write |
| `transportr:sessions:{transferId}` | Transfer session (HA routing) | session `ExpiresAtUtc` |
| `transportr:opened_by:{senderId}` | Sorted set (`ZSET`) of the transfers a sender opened itself, scored by expiry and counted against `AccessOptions.MaxOpenTransfersPerClient` | matches the longest tracked session expiry; expired scores are pruned on read and write |

## Requirements

- Redis 6.2 or later: ending a transfer uses `GETDEL`. The test suite runs on a `redis:7.0` container.
- Sticky sessions at the load balancer, because the per-transfer progress counters are not stored here (["High Availability"](https://github.com/nicopon/TransportR/blob/main/TransportRArchitecture.md#high-availability-ha)).
- **A Redis that keeps what it was given**: persistence, so that a restart does not empty it, and a replica close behind
  its primary, so that a failover does not. Redis replicates asynchronously: `min-replicas-to-write` and
  `min-replicas-max-lag` bound what a failover may lose, and do not bring it to nothing.

### When Redis comes back empty

The registrations and the sessions of the transfers in flight are gone.

| | What happens |
|---|---|
| A registration | Comes back on its own: when the client reopens its events stream, or at its next presence heartbeat (15 s at most) |
| A session | Is not created again |
| A transfer whose streams stay open | Goes on to its end |
| A transfer whose data stream is cut, with authentication | **Fails** if the stream reopens before its client is registered again: the hub refuses it (`404`), which the client reads as the end (`TransferFailedException`) |
| A transfer that loses its hub instance | Fails: the other instances find no session to take it over from |

An outage that loses nothing does not have these effects: the transfers go on, or wait for Redis to resume (["Affinity Handoff"](https://github.com/nicopon/TransportR/blob/main/ResilienceArchitecture.md#4-affinity-handoff-ha)).

## Dependencies

- `TransportR.Hub` — DataHubBuilder
- `StackExchange.Redis` — Redis client
