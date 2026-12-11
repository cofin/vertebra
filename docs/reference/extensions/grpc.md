# gRPC Services & Shared-Memory Broker

`GrpcPlugin` dispatches HTTP/2 gRPC methods to Python services. `BrokerPlugin` shares database connection pools and statement caches across workers over shared memory.

## gRPC Wire Framing

::: vertebra.extensions.grpc.GrpcPlugin
    options:
      heading_level: 4
      members: false
      summary: false

::: vertebra.extensions.grpc.GrpcServiceRegistry
    options:
      heading_level: 3

## Shared-Memory Session Broker

::: vertebra.extensions.broker.plugin.BrokerPlugin
    options:
      heading_level: 3
      members: false
      summary: false

::: vertebra.extensions.broker.host.BrokerHost
    options:
      heading_level: 4
      members: false
      summary: false

::: vertebra.extensions.broker.engines.BrokerEngineDiscovery
    options:
      heading_level: 4
      members: false
      summary: false

::: vertebra.extensions.broker.transport.SyncBrokerTransport
    options:
      heading_level: 4
      members: false
      summary: false

::: vertebra.extensions.broker.errors.LeaseQuarantinedError
    options:
      heading_level: 4
      members: false
      summary: false
