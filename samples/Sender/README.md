# Sender

Sample TransportR sender application: it uses `TransportRClient<T>` as a data sender, reading data and sending it to a receiver through the hub.

## Usage

From the repository root, with a hub and a receiver running, once `./scripts/init.sh` has written `data/orders.bin`:

```bash
dotnet run --project samples/Sender
```

Paths are relative to the current directory. A source file that is not found ends the sender with no message on the
console: the reason is in `output/sender<date>.log`.

## Configuration

### Environment Variables

| Variable | Default | Description |
|----------|---------|-------------|
| `Sender__HubUrl` | http://localhost:5252 | Hub URL |
| `Sender__BatchSize` | 5000 (500 from this folder, whose `appsettings.json` is then read) | Items per batch |
| `Sender__BatchTimeoutMs` | 500 | Batch flush timeout |
| `Sender__SourceFilePath` | data/orders.bin | Data source file |
| `Sender__Group` | senders | Group announced in dev mode |
| `Sender__MaxInFlightBatches` | unbounded | Send window, in batches |
| `Sender__AcknowledgementTimeoutSeconds` | client default (60) | How long the sender goes without an acknowledgement before it fails the transfer |
| `Sender__ByteStreamBatchBytes` | unset (items) | Byte-stream mode: each transfer copies the source file as it is, batches cut at this many bytes. `SERIALIZER_TYPE` and `Sender__BatchSize` are not read; `Sender__MaxItems` is refused |
| `SENDER__PARALLELISM` | 1 | Transfers opened in parallel, to the discovered receivers in turn |
| `Sender__TransferStaggerSeconds` | 0 | Seconds between the opening of one transfer and the next |
| `Sender__EnableAuth`, `Sender__Auth__*` | off | Client credentials (`TokenEndpoint`, `ClientId`, `ClientSecret`, `Scope`) |
| `Sender__EndToEndEncryption` | false | Seals every batch end to end; the receiver must set it alike |
| `Sender__EndToEndPreSharedKey` | unset | With the encryption on: 32 bytes in base64, mixed into the keys; the same on the receiver. Never printed (the start-up log says `set` or `not set`) |
| `SERIALIZER_TYPE` | MessagePack | `MessagePack` or `Json`; the receiver must use the same |

## Data Flow

1. Read orders from binary file
2. Connect to hub (`ConnectAsync`, group `senders` by default)
3. Discover the receivers and wait for one to connect
4. Initiate transfer
5. Stream items through batches, with automatic retry
6. Send the completion signal and wait for the receiver to acknowledge everything (`CompleteAsync`)
