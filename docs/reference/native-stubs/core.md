# Core Runtime & Protocol Views

`vertebra._vertebra` exposes the request and response views, ASGI, RSGI, and WSGI protocol scopes, and the
shared-memory cache that the server hands to Python workers. Applications reach these through
[`vertebra`](../vertebra/index.md) and [`vertebra.server`](../server/index.md).

## Request & Response Views

::: vertebra._vertebra.Request
    options:
      heading_level: 3

::: vertebra._vertebra.Headers
    options:
      heading_level: 3

::: vertebra._vertebra.Response
    options:
      heading_level: 3

::: vertebra._vertebra.RequestBatch
    options:
      heading_level: 4
      members: false
      show_signature: false

## Protocol Scopes

::: vertebra._vertebra.AsgiScope
    options:
      heading_level: 4
      members: false
      show_signature: false

::: vertebra._vertebra.RsgiScope
    options:
      heading_level: 4
      members: false
      show_signature: false

::: vertebra._vertebra.WsgiEnviron
    options:
      heading_level: 4
      members: false
      show_signature: false

## Shared-Memory Cache

::: vertebra._vertebra.SharedCache
    options:
      heading_level: 4
      members: false
      show_signature: false

::: vertebra._vertebra.SharedCacheStats
    options:
      heading_level: 4
      members: false
      show_signature: false
