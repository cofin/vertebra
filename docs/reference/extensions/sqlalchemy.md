# SQLAlchemy, Advanced Alchemy & Django

Broker-backed SQLAlchemy pools, Advanced Alchemy cache regions and file attachment storage, and the Django cache backend.

::: vertebra.extensions.alchemy.storage.AlchemyObjectStoreBackend
    options:
      heading_level: 3
      members:
        - save_object
        - save_object_async
        - save_arrow
        - save_arrow_async
        - get_content
        - get_content_async
        - delete_object
        - delete_object_async

::: vertebra.extensions.sqlalchemy.pool.SyncBrokerPool
    options:
      heading_level: 4
      members: false
      summary: false

::: vertebra.extensions.sqlalchemy.pool.AsyncBrokerPool
    options:
      heading_level: 4
      members: false
      summary: false

::: vertebra.extensions.sqlalchemy.pool.broker_creator
    options:
      heading_level: 4
      summary: false

::: vertebra.extensions.alchemy.cache.SyncCacheRegion
    options:
      heading_level: 4
      members: false
      summary: false

::: vertebra.extensions.alchemy.cache.AsyncCacheRegion
    options:
      heading_level: 4
      members: false
      summary: false

::: vertebra.extensions.django.cache.CacheBackend
    options:
      heading_level: 4
      members: false
      summary: false
