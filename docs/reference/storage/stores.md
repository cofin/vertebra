# Object Stores & Backend Configurations

Sync and async object stores, the app-level storage registry, and the per-backend configuration structs.

## Object stores

Construct a store from a URI or configuration with `SyncObjectStore(target, *, options=None, signing=None, token_cache=None)`. Factory methods (`from_config`, `from_local`, `from_s3`, `from_gcs`, `from_azure`, `from_oci`, `from_r2`, `from_http`, and `from_memory`) build the same store from fields. Each store exposes read-only properties (`url`, `scheme`, `options`, `token_cache`, `supports_signing`), batch transfers (`upload_many`, `download_many`, `staged_download`), paginated listing (`list_page`, `list_with_delimiter`), URL signing (`sign`, `presign_get`, `presign_put`, `verify_presigned_url`), `put_multipart`, `to_async()`, `close()`, and context-manager support.

`AsyncObjectStore` mirrors `SyncObjectStore` with matching constructors, properties, and signatures. I/O methods are awaited, except `get_stream`, `iter_arrow_batches`, `iter_parquet_batches`, `open_reader`, and `open_writer`, which return async iterators or file handles directly. `staged_download` is an async context manager, `verify_presigned_url` stays synchronous, and `to_sync()` returns a `SyncObjectStore` sharing the same Rust handle.

::: vertebra.storage._store.SyncObjectStore
    options:
      heading_level: 3
      show_bases: false
      show_source: false
      members:
        - put
        - put_stream
        - get
        - get_view
        - get_stream
        - head
        - exists
        - delete
        - list
        - open_reader
        - open_writer
        - write_arrow
        - write_parquet
        - iter_arrow_batches
        - iter_parquet_batches
        - sign
        - verify_presigned_url

::: vertebra.storage._store.AsyncObjectStore
    options:
      heading_level: 3
      members: false

::: vertebra.framework.storage.StoragePlugin
    options:
      heading_level: 4
      members: false

::: vertebra.framework.storage.SyncStorageRegistry
    options:
      heading_level: 4
      members: false

::: vertebra.framework.storage.AsyncStorageRegistry
    options:
      heading_level: 4
      members: false

## Backend configurations

All configurations are frozen `msgspec.Struct` types. `GCSConfig.sync_token_cache()` and `GCSConfig.async_token_cache()` build a shared token cache for the configured identity.

::: vertebra.storage._store.S3Config
    options:
      heading_level: 4
      show_bases: false
      members: false

::: vertebra.storage._store.GCSConfig
    options:
      heading_level: 4
      show_bases: false
      members: false

::: vertebra.storage._store.AzureConfig
    options:
      heading_level: 4
      show_bases: false
      members: false

::: vertebra.storage._store.R2Config
    options:
      heading_level: 4
      show_bases: false
      members: false

::: vertebra.storage._store.OCIConfig
    options:
      heading_level: 4
      show_bases: false
      members: false

::: vertebra.storage._store.LocalConfig
    options:
      heading_level: 4
      show_bases: false
      members: false

::: vertebra.storage._store.MemoryConfig
    options:
      heading_level: 4
      show_bases: false
      members: false

::: vertebra.storage._store.HTTPConfig
    options:
      heading_level: 4
      show_bases: false
      members: false
