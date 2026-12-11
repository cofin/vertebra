# Top-Level Package, Typing & Serializers

Top-level application and routing primitives in `vertebra`, base `msgspec.Struct` models and exceptions in `vertebra.typing`, and JSON and Msgpack serializers in `vertebra.utils.serializers`.

## Application & Routing

::: vertebra.framework._app.Vertebra
    options:
      heading_level: 3
      separate_signature: false
      summary: false
      members:
        - route
        - get
        - post
        - put
        - delete
        - patch
        - head
        - options
        - add_route
        - register
        - route_reverse
        - mount
        - call_procedure
        - lifespan
        - on_startup
        - on_shutdown
        - startup
        - shutdown
        - enable_docs
        - extend_dependencies
        - publish_discovery_document

::: vertebra.framework._app.HandlerInfo
    options:
      heading_level: 4
      members: false
      summary: false

::: vertebra.framework._router.Controller
    options:
      heading_level: 3
      separate_signature: false
      summary: false
      members:
        - get_routes
        - get_procedures

::: vertebra.framework._router.Router
    options:
      heading_level: 3
      separate_signature: false
      summary: false
      members:
        - register

::: vertebra.framework._router.Route
    options:
      heading_level: 3
      separate_signature: false
      summary: false
      members:
        - reverse
        - with_prefix
        - with_context

::: vertebra.framework._router.websocket
    options:
      heading_level: 3
      separate_signature: false
      summary: false

::: vertebra.framework._router.WebSocketRouteOptions
    options:
      heading_level: 3
      separate_signature: false
      summary: false

::: vertebra.framework._websocket.WebSocket
    options:
      heading_level: 3
      separate_signature: false
      summary: false

## Configuration & Plugins

`Vertebra` threads a mutable `AppConfig` through `on_app_init` hooks and every
`InitPlugin.on_app_init` implementation (including child plugins dynamically
appended to `app_config.plugins`), then freezes the deduplicated plugins into
`PluginRegistry`. Third-party packages can contribute `CLIPlugin` extensions
through the `vertebra.cli` entry-point group. Built-in plugins include
`OpenAPIPlugin`, `AsyncAPIPlugin`, `ProblemDetailsPlugin`, `AutowirePlugin`,
`SecurityPlugin`, `PasskeyPlugin`, `OAuthPlugin`, `AppAssociationsPlugin`,
`DatabasePlugin`, `StoragePlugin`, `StoresPlugin`, `QueuePlugin`,
`EmailPlugin`, `ChannelsPlugin`, `LiveStatePlugin`, `InertiaPlugin`,
`SSRPlugin`, `HTMXPlugin`, `VitePlugin`, `ZPagesPlugin`, `TelemetryPlugin`,
`GrpcPlugin`, `AgentPlugin`, `CodegenPlugin`, and `BrokerPlugin`.

::: vertebra.framework._config.AppConfig
    options:
      heading_level: 4
      members: false

::: vertebra.framework._plugins.PluginRegistry
    options:
      heading_level: 4
      members: false

::: vertebra.framework._plugins.InitPlugin
    options:
      heading_level: 4
      members: false

::: vertebra.framework._plugins.CLIPlugin
    options:
      heading_level: 4
      members: false

::: vertebra.framework._plugins.ReceiveRoutePlugin
    options:
      heading_level: 4
      members: false

::: vertebra.framework._plugins.SerializationPlugin
    options:
      heading_level: 4
      members: false

::: vertebra.framework._plugins.DIPlugin
    options:
      heading_level: 4
      members: false

::: vertebra.framework._plugins.OpenAPISchemaPlugin
    options:
      heading_level: 4
      members: false

## Base Schemas & Exceptions

::: vertebra.typing.BaseStruct
    options:
      heading_level: 3
      members: false

::: vertebra.typing.FrozenBaseStruct
    options:
      heading_level: 3
      members: false

::: vertebra.typing.VertebraError
    options:
      heading_level: 3
      members: false

## JSON & Msgpack Serializers

::: vertebra.utils.serializers._json.JSONSerializer
    options:
      heading_level: 4
      members: false
      summary: false

::: vertebra.utils.serializers._msgpack.MsgPackSerializer
    options:
      heading_level: 4
      members: false
      summary: false
