# Configuration & Plugins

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
