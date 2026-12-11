# Framework Primitives

Core primitives in `vertebra.framework` for dependency injection, OpenAPI and AsyncAPI specs, live state sync, typed RPC procedures, static files and SPAs, email, and key-value stores. See [Security, Passkeys & OAuth](auth.md) for authentication and guard APIs, and [Framework Features](../usage/framework-features.md) for usage examples.

## Dependency Injection

`Provider`, `DIRegistry`, and `DIContext` implement Vertebra's DI v3 graph compiler and runtime resolver. They validate scopes (`app`, `request`, `handler`), detect cycles and captive dependencies at startup, and resolve sync, async, and generator providers without per-request reflection.

::: vertebra.framework.di.Provider
    options:
      heading_level: 3

::: vertebra.framework.di.DIRegistry
    options:
      heading_level: 3

::: vertebra.framework.di.DIContext
    options:
      heading_level: 3

## OpenAPI & AsyncAPI

::: vertebra.framework.openapi.OpenAPIConfig
    options:
      heading_level: 4
      members: false
      summary: false
      show_bases: false

::: vertebra.framework.openapi.OpenAPIPlugin
    options:
      heading_level: 4
      members: false
      summary: false
      show_bases: false

::: vertebra.framework.openapi.OpenAPISpecBuilder
    options:
      heading_level: 4
      members: false
      summary: false
      show_bases: false

::: vertebra.framework.asyncapi.AsyncAPIConfig
    options:
      heading_level: 4
      members: false
      summary: false
      show_bases: false

::: vertebra.framework.asyncapi.AsyncAPIPlugin
    options:
      heading_level: 4
      members: false
      summary: false
      show_bases: false

## Live State & Procedures

::: vertebra.framework.live.LiveState
    options:
      heading_level: 3

::: vertebra.framework.live.LiveStateRoom
    options:
      heading_level: 4
      members: false
      summary: false
      show_bases: false

::: vertebra.framework.realtime_auth.LiveStateTicketMount
    options:
      heading_level: 4
      members: false
      summary: false
      show_bases: false

::: vertebra.framework.realtime_auth.LiveStatePlugin
    options:
      heading_level: 4
      members: false
      summary: false
      show_bases: false

::: vertebra.framework.procedures.ProcedureRouter
    options:
      heading_level: 3

## Static Files & Single-Page Apps

`StaticFilesPlugin` and `SPAPlugin` serve static assets and Single Page Applications through the Rust ingress offload path, falling back automatically to Python middleware when running in-process or without the native server. Both honor segment-boundary `exclude_prefixes`, serve `.wasm` assets as `application/wasm`, negotiate precompressed `.zst`, `.br`, and `.gz` sidecars with `Vary: Accept-Encoding`, and emit immutable cache headers for fingerprinted assets. The Rust server and the Python fallback set `Content-Type` from one case-insensitive extension table and serve unlisted extensions, including directly requested sidecars, as `application/octet-stream`. Protected build metadata, `.vertebra/` paths, traversal attempts, and Windows reserved device names (`CON`, `PRN`, `AUX`, `NUL`, `CONIN$`, `CONOUT$`, `COM1`-`COM9`, `LPT1`-`LPT9`, and `COM` or `LPT` followed by `¹`, `²`, or `³`, with any extension) return 404, and the Python fallback raises `NotFoundException` for them so the app's exception handlers, including `ProblemDetailsPlugin`, render the response. `SPAPlugin` additionally falls back extensionless navigation requests to `index_file` or renders dynamic HTML5 shells from an `AssetManifest` with optional `103 Early Hints` `Link` headers and per-request CSP nonces.

::: vertebra.framework.static.StaticFilesConfig
    options:
      heading_level: 4
      members: false
      summary: false
      show_bases: false

::: vertebra.framework.static.StaticFilesPlugin
    options:
      heading_level: 4
      members: false
      summary: false
      show_bases: false

::: vertebra.framework.static.SPAConfig
    options:
      heading_level: 4
      members: false
      summary: false
      show_bases: false

::: vertebra.framework.static.SPAPlugin
    options:
      heading_level: 4
      members: false
      summary: false
      show_bases: false

## Email & Stores

::: vertebra.framework.email.plugin.EmailPlugin
    options:
      heading_level: 4
      members: false
      summary: false
      show_bases: false

::: vertebra.framework.email.base.EmailService
    options:
      heading_level: 4
      members: false
      summary: false
      show_bases: false

::: vertebra.framework.stores.StoresPlugin
    options:
      heading_level: 4
      members: false
      summary: false
      show_bases: false

::: vertebra.framework.stores.KeyValueStore
    options:
      heading_level: 4
      members: false
      summary: false
      show_bases: false
