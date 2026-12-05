# Framework Primitives

Core primitives in `vertebra.framework` for dependency injection, OpenAPI and AsyncAPI specs, live state sync, typed RPC procedures, email, and key-value stores. See [Security, Passkeys & OAuth](auth.md) for authentication and guard APIs, and [Framework Features](../usage/framework-features.md) for usage examples.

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

::: vertebra.framework.openapi.OpenAPIPlugin
    options:
      heading_level: 4
      members: false

::: vertebra.framework.openapi.OpenAPISpecBuilder
    options:
      heading_level: 4
      members: false
      summary: false

::: vertebra.framework.asyncapi.AsyncAPIConfig
    options:
      heading_level: 4
      members: false
      summary: false

::: vertebra.framework.asyncapi.AsyncAPIPlugin
    options:
      heading_level: 4
      members: false

## Live State & Procedures

::: vertebra.framework.live.LiveState
    options:
      heading_level: 3

::: vertebra.framework.realtime_auth.LiveStateTicketMount
    options:
      heading_level: 4
      members: false
      summary: false

::: vertebra.framework.realtime_auth.LiveStatePlugin
    options:
      heading_level: 4
      members: false

::: vertebra.framework.procedures.ProcedureRouter
    options:
      heading_level: 3

## Email & Stores

::: vertebra.framework.email.plugin.EmailPlugin
    options:
      heading_level: 4
      members: false

::: vertebra.framework.email.base.EmailService
    options:
      heading_level: 4
      members: false
      summary: false

::: vertebra.framework.stores.StoresPlugin
    options:
      heading_level: 4
      members: false

::: vertebra.framework.stores.KeyValueStore
    options:
      heading_level: 4
      members: false
      summary: false
