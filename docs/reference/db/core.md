# Registry, Driver Contracts & DB-API

The engine-neutral layer of `vertebra.db`: driver resolution, the shared driver contract, pipelining, Arrow cursors, and PEP 249 adapters.

## Registry, Driver Contracts & Pipelines

`DatabaseRegistry` and `provide_driver` resolve configs and shared drivers from URL schemes. `SyncDatabaseDriver` and `AsyncDatabaseDriver` define the execution contract, while `SyncPipelineCapable` and `AsyncPipelineCapable` add batched `driver.pipeline()` execution.

::: vertebra.db.registry.DatabaseRegistry
    options:
      heading_level: 3
      members:
        - register
        - parse_url
        - get_driver
        - get_sync_driver
        - get_dialer

::: vertebra.db.registry.provide_driver
    options:
      heading_level: 4

::: vertebra.db.driver.BaseDatabaseConfig
    options:
      heading_level: 4
      members: false
      summary: false

::: vertebra.db.driver.SyncDatabaseDriver
    options:
      heading_level: 4
      members: false
      summary: false

::: vertebra.db.driver.AsyncDatabaseDriver
    options:
      heading_level: 4
      members: false
      summary: false

::: vertebra.db.driver.DatabaseError
    options:
      heading_level: 4
      members: false
      summary: false

::: vertebra.db.driver.capabilities.SyncPipelineCapable
    options:
      heading_level: 3
      members:
        - pipeline

::: vertebra.db.driver.capabilities.AsyncPipelineCapable
    options:
      heading_level: 3
      members:
        - pipeline

::: vertebra.db.arrow.ArrowCursor
    options:
      heading_level: 4
      members: false
      summary: false

## PEP 249 DB-API

::: vertebra.db.dbapi.SyncDBAPIConnection
    options:
      heading_level: 3
      members: false
      summary: false

::: vertebra.db.dbapi.AsyncDBAPIConnection
    options:
      heading_level: 3
      members: false
      summary: false

::: vertebra.db.dbapi.SyncDBAPIModule
    options:
      heading_level: 3
      members: false
      summary: false

::: vertebra.db.dbapi.AsyncDBAPIModule
    options:
      heading_level: 3
      members: false
      summary: false
