# Dependency Injection, OpenAPI & AsyncAPI

The DI graph compiler and resolver, and the plugins that publish OpenAPI and AsyncAPI documents for an app.

## Dependency Injection

`vertebra.di` ships inside `vertebra-core` with no dependency on `vertebra-server`, `vertebra.framework`, or `anyio`. `Provider`, `DIRegistry`, `PreparedDIContext`, and `DIContext` validate scopes (`app`, `request`, `handler`), detect cycles and captive dependencies at startup, and resolve sync, async, and generator providers without per-request reflection. `DIContext.has_solved(key)` checks only the called context, while `DIContext.get(key)` resolves from the owning scope context and raises `DIResolutionError` when unresolved.

::: vertebra.di.Provider
    options:
      heading_level: 3

::: vertebra.di.DIRegistry
    options:
      heading_level: 3

::: vertebra.di.PreparedDIContext
    options:
      heading_level: 3

::: vertebra.di.DIContext
    options:
      heading_level: 3

::: vertebra.di.ValueGraphDivergence
    options:
      heading_level: 3

::: vertebra.di.check_divergence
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
