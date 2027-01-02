# vertebra-snowflake

Standalone Snowflake SQL client for Python combining SQL REST API v2 async execution, pure-Rust key-pair JWT, OAuth, and password/MFA authentication, origin-isolated Arrow IPC partition streaming, PEP 249 DB-API 2.0, SQLAlchemy 2.1, Alembic, and SQLSpec without ODBC or `snowflake-connector-python`.

## Installation

Install `vertebra-snowflake` directly for standalone analytics jobs and data services:

```bash
uv add vertebra-snowflake
```

`uv add "vertebra-core[snowflake]"` installs the same companion wheel alongside `vertebra-core`.

## Features

- **Pure-Rust authentication**: Key-pair RS256 JWT (`KEYPAIR_JWT`) with unencrypted and PBES2 passphrase-encrypted PKCS#8 RSA PEM keys, OAuth 2.0 / programmatic access tokens / workload-identity callbacks (`OAUTH` / `PROGRAMMATIC_ACCESS_TOKEN`), and password/MFA session login (`SNOWFLAKE_TOKEN`) with automatic session renewal.
- **SQL REST API v2**: Async statement submission (`POST /api/v2/statements?async=true`), bounded exponential-backoff polling, out-of-band cancellation, typed bindings, and session context (`warehouse`, `role`, `database`, `schema`).
- **Origin-isolated Arrow IPC streaming**: Streams inline and presigned gzip/zstd Arrow IPC result partitions with bounded 4-way prefetch concurrency and hard decompression caps directly into zero-copy `VTBARROW` shared-memory `ArrowCursor` handles without forwarding `Authorization` headers to storage origins or redirect targets.
- **Free-threaded Python & ORM integrations**: Compiles with `gil_used = false` for Python 3.12–3.15 and 3.14t/3.15t, exposing PEP 249 DB-API 2.0, `snowflake+vertebra://` and `snowflake+vertebra_async://` SQLAlchemy 2.1 dialects, `SnowflakeAlembicImpl`, and SQLSpec `SnowflakeSyncConfig` / `SnowflakeAsyncConfig`.

## Compatibility

- Python 3.12 to 3.15, including free-threaded 3.14t and 3.15t builds.
- Prebuilt wheels for Linux x86_64 and aarch64, macOS x86_64 and arm64, and Windows x64 and ARM64.
