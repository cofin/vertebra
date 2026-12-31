# SQLSpec Integration

`SQLSpecPlugin` and the per-engine adapter configs run `sqlspec` on Vertebra drivers and connection leasing, with object-store Arrow streaming.

::: vertebra.extensions.sqlspec.native.SQLSpecPlugin
    options:
      heading_level: 3
      members: false
      summary: false
      show_bases: false

::: vertebra.extensions.sqlspec.native.SQLSpecBindingOptions
    options:
      heading_level: 4
      members: false
      summary: false
      show_bases: false

::: vertebra.extensions.sqlspec.plugin.create_sqlspec_plugin
    options:
      heading_level: 4
      summary: false
      separate_signature: false

::: vertebra.extensions.sqlspec.driver.SyncAdapterConfig
    options:
      heading_level: 4
      members: false
      summary: false
      show_bases: false

::: vertebra.extensions.sqlspec.driver.AsyncAdapterConfig
    options:
      heading_level: 4
      members: false
      summary: false
      show_bases: false

::: vertebra.extensions.sqlspec.storage.SQLSpecObjectStoreBackend
    options:
      heading_level: 4
      members: false
      summary: false
      show_bases: false

::: vertebra.extensions.sqlspec.plugin.ProxySyncConfig
    options:
      heading_level: 4
      members: false
      summary: false
      show_bases: false

::: vertebra.extensions.sqlspec.plugin.ProxyAsyncConfig
    options:
      heading_level: 4
      members: false
      summary: false
      show_bases: false

::: vertebra.extensions.sqlspec.provider.SQLSpecSyncProvider
    options:
      heading_level: 4
      members: false
      summary: false
      show_bases: false

::: vertebra.extensions.sqlspec.provider.SQLSpecAsyncProvider
    options:
      heading_level: 4
      members: false
      summary: false
      show_bases: false
