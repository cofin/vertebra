# Workers, Lanes & Protocol Runners

The request path inside a worker process: the poll loop and batch dispatch, execution lanes and event loop shards, and the ASGI, RSGI, and WSGI runners.

## Worker Lifecycle & Batch Dispatch

`Worker` drives the per-process poll loop and compiles route handlers into `HandlerSpec` entries partitioned per batch via `BatchDispatchPlan`.

::: vertebra.server.worker.Worker
    options:
      heading_level: 3

::: vertebra.server._handler_spec.HandlerSpec
    options:
      heading_level: 4
      members: false

::: vertebra.server._dispatch.BatchDispatchPlan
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

::: vertebra.server._loops.EventLoopPool
    options:
      heading_level: 3

## Protocol Runners

::: vertebra.server._asgi._runner.AsgiRunner
    options:
      heading_level: 3

::: vertebra.server._asgi.AsgiLifespan
    options:
      heading_level: 4
      members: false

::: vertebra.server._asgi.SseResponse
    options:
      heading_level: 4
      members: false

::: vertebra.server._asgi.WebSocketSession
    options:
      heading_level: 4
      members: false

::: vertebra.server._rsgi._adapter.RsgiAdapter
    options:
      heading_level: 3

::: vertebra.server._wsgi._adapter.WsgiAdapter
    options:
      heading_level: 3

::: vertebra.server._wsgi.FlaskWsgiApp
    options:
      heading_level: 4
      members: false

::: vertebra.server._wsgi.DjangoWsgiApp
    options:
      heading_level: 4
      members: false
