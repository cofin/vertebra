# Workers, Lanes & Protocol Runners

The request path inside a worker process: the poll loop and batch dispatch, execution lanes and event loop shards, and the ASGI, RSGI, and WSGI runners.

## Worker Lifecycle & Batch Dispatch

`Worker` drives the per-process poll loop and compiles route handlers into `HandlerSpec` entries partitioned per batch via `BatchDispatchPlan`.

::: vertebra.server.worker.Worker
    options:
      heading_level: 3

::: vertebra.server.dispatch.handlers.HandlerSpec
    options:
      heading_level: 4
      members: false

::: vertebra.server.dispatch.batch.BatchDispatchPlan
    options:
      heading_level: 4
      members: false

## Execution Lanes & Event Loop Shards

::: vertebra.server.lanes.LaneConfig
    options:
      heading_level: 4
      members: false

::: vertebra.server.lanes.LaneMetrics
    options:
      heading_level: 4
      members: false

::: vertebra.server.loops.EventLoopPool
    options:
      heading_level: 3

## Protocol Runners

::: vertebra.server.protocols.asgi.runner.AsgiRunner
    options:
      heading_level: 3

::: vertebra.server.protocols.asgi.AsgiLifespan
    options:
      heading_level: 4
      members: false

::: vertebra.server.protocols.asgi.SseResponse
    options:
      heading_level: 4
      members: false

::: vertebra.server.protocols.asgi.WebSocketSession
    options:
      heading_level: 4
      members: false

::: vertebra.server.protocols.rsgi.adapter.RsgiAdapter
    options:
      heading_level: 3

::: vertebra.server.protocols.wsgi.adapter.WsgiAdapter
    options:
      heading_level: 3

::: vertebra.server.protocols.wsgi.FlaskWsgiApp
    options:
      heading_level: 4
      members: false

::: vertebra.server.protocols.wsgi.DjangoWsgiApp
    options:
      heading_level: 4
      members: false
