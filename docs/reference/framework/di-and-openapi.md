# Dependency Injection, OpenAPI & AsyncAPI

The DI graph compiler and resolver, and the plugins that publish OpenAPI and AsyncAPI documents for an app.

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
