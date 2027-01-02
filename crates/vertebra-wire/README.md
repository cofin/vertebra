# vertebra-wire

Optional native PostgreSQL Wire Protocol v3.0 (`pgwire`), Delta Sharing REST (`delta-sharing`), and Apache Arrow Flight / Flight SQL (`flight`) protocol servers for Python, powered by Rust and PyO3 (`gil_used = false`).

`vertebra-wire` pulls only `vertebra-core` and `msgspec`, with no web server or external C client libraries required.

## Install

```bash
uv add "vertebra-core[wire]"
```

Or install the companion wheel directly:

```bash
uv add vertebra-wire
```

## Features

- **PGWire v3.0 Server**: Startup demuxer (`SSLRequest`, `CancelRequest`, `StartupMessage`), configurable-ALPN STARTTLS upgrade, non-panicking RFC 7677 `SCRAM-SHA-256` / cleartext / trust authentication, simple and extended query portal streaming over Arrow `RecordBatch` streams, and bounded `VARCHAR(N)` `atttypmod` metadata.
- **Delta Sharing REST Server**: Complete `/shares`, `/schemas`, `/tables`, `/all-tables`, `/version`, `/metadata`, and progressive NDJSON `/query` endpoints with `Delta-Table-Version` headers, fail-closed JWKS / Bearer / `.share` profile auth, and multi-cloud presigned URLs (`S3` with STS `session_token`, `GCS`, `Azure` Shared Key & User Delegation SAS, `OCI` Static & Dynamic PAR, and local `HMAC`).
- **Apache Arrow Flight & Flight SQL Servers**: All 9 core Flight RPCs (`Handshake`, `ListFlights`, `GetFlightInfo`, `GetSchema`, `DoGet`, `DoPut`, `DoExchange`, `ListActions`, `DoAction`) and all 7 Flight SQL commands (`CommandStatementQuery`, `CommandPreparedStatementQuery`, `CommandGetCatalogs`, `CommandGetDbSchemas`, `CommandGetTables`, `CommandGetTableTypes`, `CommandGetSqlInfo`) over `vertebra-http` streaming HTTP/2 pass-through with TLS (`h2` ALPN + optional mTLS), opt-in `h2c`, fail-closed JWKS Bearer auth, bounded backpressure, drop-driven `CancelHandle` propagation, and zero-copy Arrow C Stream (`__arrow_c_stream__`) callbacks.
- **Free-Threaded Python**: Declares `gil_used = false` (`GIL_USED = False`) and releases the GIL across construction, listener binding, serving, and graceful shutdown.

## Usage

```python
import pyarrow as pa
from vertebra.extensions.wire import (
    DeltaSharingConfig,
    DeltaSharingPresignConfig,
    DeltaSharingServer,
    FlightConfig,
    FlightServer,
    FlightSqlServer,
    PgWireAuthConfig,
    PgWireConfig,
    PgWireServer,
)

pg_server = PgWireServer(
    PgWireConfig(
        host="127.0.0.1",
        port=5432,
        auth=PgWireAuthConfig(mode="scram-sha-256", users={"analyst": "secret"}),
    )
)

delta_server = DeltaSharingServer(
    DeltaSharingConfig(
        host="127.0.0.1",
        port=8080,
        bearer_tokens=("share-token",),
        presign=DeltaSharingPresignConfig(
            backend="hmac",
            hmac_secret=b"signing-secret",
            hmac_base_url="https://files.example.com/warehouse",
        ),
    )
)

flight_server = FlightServer(
    FlightConfig(host="127.0.0.1", port=8815, enable_h2c=True),
    do_get_callback=lambda ticket, principal: pa.table({"id": [1, 2]}),
)

flight_sql_server = FlightSqlServer(
    FlightConfig(host="127.0.0.1", port=8816, enable_h2c=True),
    query_callback=lambda sql, params, principal: pa.table({"id": [1, 2]}),
)
```

## Compatibility

- Python 3.12 to 3.15, including free-threaded builds (`3.14t`, `3.15t`).
- Prebuilt wheels for Linux x86_64 and aarch64 (glibc 2.28+ or musl 1.2+), macOS x86_64 and arm64, and Windows x64 and ARM64.

## Links

- [Documentation](https://cofin.github.io/vertebra/)
- [Wire protocols guide](https://cofin.github.io/vertebra/usage/wire-protocols/)
- [Source](https://github.com/cofin/vertebra/tree/main/crates/vertebra-wire)
- [Issues](https://github.com/cofin/vertebra/issues)
- [Changelog](https://cofin.github.io/vertebra/changelog/)
