# TransportR

The types that the client and the hub of [TransportR](https://github.com/nicopon/TransportR) share. **You do not install this
package yourself**; it comes with the one you need:

- [`TransportR.Client`](https://github.com/nicopon/TransportR/blob/main/src/TransportR.Client/README.md), to send or receive;
- [`TransportR.Hub`](https://github.com/nicopon/TransportR/blob/main/src/TransportR.Hub/README.md), to host the hub.

The [project's README](https://github.com/nicopon/TransportR#readme) says what TransportR is for, and has a Quick Start.

## Contents

In the `TransportR` namespace:

- `WireRoutes`: the path segments of the hub's routes;
- `ClientInfo` (with `IsConnected`) and `ConnectionType`: they describe a client and the stream it opens;
- `WriteTransport`: what carries a write stream;
- `HubRequestFailedException`, with its `HubRequestFailureCategory`: raised on the hub by `ITransferInitiator` and on a
  client by each request it makes of the hub.

The handles and contracts of the client (`Send<T>`, `IBatchSerializer<T>`, `IDataSender<T>`, ...) are in `TransportR.Client`;
those of the application hosting the hub (`IStateStore`, `IFlowControlService`, `ITransferInitiator`, ...) are in
`TransportR.Hub`. It references no ASP.NET Core package and holds no hub service.

The wire protocol is described in [TransportRArchitecture.md](https://github.com/nicopon/TransportR/blob/main/TransportRArchitecture.md#binary-protocol).

## License

MIT
