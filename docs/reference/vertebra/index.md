# Top-Level Package, Typing & Serializers

Top-level application and routing primitives in `vertebra`, base `msgspec.Struct` models and exceptions in `vertebra.typing`, and JSON and Msgpack serializers in `vertebra.utils.serializers`.

| Page | Responsibility |
| --- | --- |
| **[Application & Routing](application.md)** | Create the `Vertebra` application, register handlers, and compose routes with `Controller`, `Router`, and `Route`. |
| **[WebSocket Routes](websockets.md)** | Register native WebSocket routes with `websocket` and `WebSocketRouteOptions`, and exchange messages through `WebSocket`. |
| **[Configuration & Plugins](configuration.md)** | Thread `AppConfig` through `on_app_init` hooks and extend the application with `InitPlugin` and the other plugin protocols. |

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
