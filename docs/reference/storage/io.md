# Readers, Writers, Signing & Range Responses

File-like readers and writers, object metadata and URL signing, GCS token caches, HTTP Range streaming, and storage errors.

## Readers and writers

Readers support `read`, `read_at`, `seek`, `tell`, and `close`; the async reader awaits `read` and `read_at`. Writers support `write`, `tell`, `close` (`aclose` on the async writer), `abort`, and the `result` property.

::: vertebra.storage._store.SyncReadableFile
    options:
      heading_level: 4
      members: false

::: vertebra.storage._store.AsyncReadableFile
    options:
      heading_level: 4
      members: false

::: vertebra.storage._store.SyncWritableFile
    options:
      heading_level: 4
      members: false

::: vertebra.storage._store.AsyncWritableFile
    options:
      heading_level: 4
      members: false

## Metadata and signing

::: vertebra.storage._store.ObjectMeta
    options:
      heading_level: 4
      show_bases: false
      members: false

::: vertebra.storage._store.PutResult
    options:
      heading_level: 4
      members: false

::: vertebra.storage._signing.SigningConfig
    options:
      heading_level: 4
      show_bases: false
      members: false

## GCS token caches

`vertebra.storage` re-exports OAuth bearer token caches (`SyncGcpTokenCache`, `AsyncGcpTokenCache`, `GcpTokenSnapshot`) and audience-bound OIDC ID token caches (`SyncGcpIdTokenCache`, `AsyncGcpIdTokenCache`, `GcpIdTokenSnapshot`) from `vertebra._vertebra`. It also provides `SyncGcsBearerSecretProvider` and `AsyncGcsBearerSecretProvider` for DuckDB GCS bearer-token rotation. Passing one cache via `token_cache=` or `id_token_cache=` shares a single token and refresh schedule across multiple stores, secret providers, or embedders. Call `get_token()` to fetch a snapshot, or `to_async()` and `to_sync()` to switch between handles sharing the same Rust cache. See the [authentication guide](../../usage/storage-auth-and-signing.md#google-cloud-credentials-and-token-caches) for construction, ADC discovery order, and sharing.

::: vertebra.storage._secrets.SyncGcsBearerSecretProvider
    options:
      heading_level: 4
      show_bases: false
      show_source: false
      members: false

::: vertebra.storage._secrets.AsyncGcsBearerSecretProvider
    options:
      heading_level: 4
      show_bases: false
      show_source: false
      members: false

## HTTP Range responses

`parse_byte_range(range_header, total_size)` resolves one `Range` header into a `ByteRange(start, end_exclusive, total_size)`, whose `content_length` and `content_range_header` properties feed the response headers. It returns `None` when the header is missing or uses a unit other than `bytes`, and raises `RangeNotSatisfiableError` (a `ValueError` carrying `total_size`) for malformed or unsatisfiable ranges.

::: vertebra.storage._streaming.StreamingStorageResponse
    options:
      heading_level: 4
      show_bases: false
      show_source: false
      members: false

## Errors

::: vertebra.typing.IntegrityError
    options:
      heading_level: 4
      members: false

::: vertebra.typing.PreconditionError
    options:
      heading_level: 4
      members: false
