# Wire Protocols (PGWire v3.0, Delta Sharing REST, and Arrow Flight / Flight SQL)

Expose Arrow-backed datasets and custom query engines directly to standard SQL clients (`psql`, ODBC, JDBC, `tokio-postgres`), Delta Sharing consumers, and high-throughput Arrow Flight / Flight SQL clients (`pyarrow.flight`, ADBC Flight SQL, DuckDB) using the `vertebra-wire` companion crate and Python extension.

## Installation

Install the optional `wire` extra alongside `vertebra-core`:

```bash
uv add "vertebra-core[wire]"
```

For pure-Rust deployments without Python linkage, select only the protocol features you need in `Cargo.toml`:

```toml
[dependencies]
vertebra-wire = { version = "0.14.0", default-features = false, features = ["pgwire", "delta-sharing", "flight"] }
```

## PostgreSQL Wire Protocol v3.0 (`PgWireServer`)

`PgWireServer` implements PostgreSQL Protocol v3.0 startup demuxing (`SSLRequest`, `CancelRequest`, `StartupMessage`), STARTTLS upgrades with empty ALPN (`TlsAcceptor::from_config_with_alpn`), RFC 7677 `SCRAM-SHA-256` / cleartext / trust authentication, and simple + extended query (`Parse`, `Bind`, `Describe`, `Execute`, `Flush`, `Sync`, `Close`) portal streaming over Arrow `RecordBatch` streams.

### Python Usage

```python
import asyncio

from vertebra.extensions.wire import (
    PgWireAuthConfig,
    PgWireConfig,
    PgWireServer,
)


def execute_sql(sql: str, params: list[bytes | None], session: dict[str, object]):
    if sql.strip().upper().startswith("SELECT"):
        columns = [("id", "int4"), ("code", "varchar(32)")]
        rows = [(1, "alpha"), (2, "beta")]
        return (columns, rows)
    return "OK"


async def main() -> None:
    config = PgWireConfig(
        host="127.0.0.1",
        port=5432,
        auth=PgWireAuthConfig(
            mode="scram-sha-256",
            users={"analyst": "s3cr3t-password"},
            scram_iterations=4096,
        ),
    )
    async with PgWireServer(config, query_callback=execute_sql) as server:
        print(f"Listening on {server.local_addr}")
        await asyncio.Event().wait()
```

### Bounded `VARCHAR(N)` Metadata

Arrow UTF-8 fields carrying `vertebra.pg.max_length`, `max_length`, or `postgres.oid = 1043` + `postgres.typmod` advertise exact `(oid = 1043, typlen = -1, typmod = N + 4)` metadata in `RowDescription` frames so ODBC and JDBC clients bind fixed-bound string columns accurately.

## Delta Sharing REST Server (`DeltaSharingServer`)

`DeltaSharingServer` implements the Delta Sharing REST Protocol over HTTP/1.1 and HTTP/2 (with optional TLS):

- `GET /shares` and `GET /shares/{share}`
- `GET /shares/{share}/schemas`
- `GET /shares/{share}/schemas/{schema}/tables` and `GET /shares/{share}/all-tables`
- `GET /shares/{share}/schemas/{schema}/tables/{table}/version` (`Delta-Table-Version` response header)
- `GET /shares/{share}/schemas/{schema}/tables/{table}/metadata` (2-line NDJSON: `protocol` + `metaData`)
- `POST /shares/{share}/schemas/{schema}/tables/{table}/query` (progressive NDJSON stream with `predicateHints`, `jsonPredicateHints`, `limitHint`, `version`, `timestamp`, and presigned `file` URLs)

### Python Usage

```python
import asyncio

from vertebra.extensions.wire import (
    DeltaSharingConfig,
    DeltaSharingPresignConfig,
    DeltaSharingServer,
)


async def main() -> None:
    config = DeltaSharingConfig(
        host="127.0.0.1",
        port=8080,
        path_prefix="/delta",
        presign_ttl_secs=900,
        bearer_tokens=("share-access-token",),
        presign=DeltaSharingPresignConfig(
            backend="s3",
            s3_bucket="lakehouse-prod",
            s3_region="us-east-1",
            s3_access_key_id="AKIAEXAMPLE",
            s3_secret_access_key="secret-access-key",
            s3_session_token="optional-sts-token",
        ),
    )
    shares = [
        {
            "name": "analytics",
            "id": "share-1",
            "schemas": [
                {
                    "name": "default",
                    "tables": [
                        {
                            "name": "events",
                            "id": "tbl-1",
                            "version": 1,
                            "files": [
                                {
                                    "objectPath": "tables/events/part-000.parquet",
                                    "id": "file-0",
                                    "size": 4096,
                                }
                            ],
                        }
                    ],
                }
            ],
        }
    ]
    async with DeltaSharingServer(config, shares=shares) as server:
        print(f"Delta Sharing listening on {server.local_addr}")
        await asyncio.Event().wait()
```

### Authentication and Presign Backends

- **Authentication**: Fail-closed Bearer token verification via `JwksVerifier` (remote `jwks_uri` or `static_jwks_json`), constant-time static Bearer tokens, or version-1 `.share` JSON profiles enforcing RFC 3339 `expirationTime`.
- **Presign Backends**: S3 SigV4 (with optional STS `session_token`), GCS V4 RSA, Azure Blob Shared Key SAS (`sv=2020-12-06`), Azure Entra ID User Delegation SAS (`sv=2022-11-02`, Rust API), OCI Static PAR and OCI Dynamic PAR (Rust API), and deterministic local `HMAC-SHA256`.

## Apache Arrow Flight and Flight SQL (`FlightServer`, `FlightSqlServer`)

`FlightServer` and `FlightSqlServer` host gRPC Arrow Flight HTTP/2 directly on `vertebra-http`'s streaming pass-through (`ServerState::with_streaming_service`), bypassing full-body buffering with bounded `mpsc` batch channels (`stream_buffer_batches = 4`), `16 MiB` default message ceilings, drop-driven `CancelHandle` propagation, TLS (`h2` ALPN + optional mTLS), opt-in cleartext `h2c`, and fail-closed `JwksVerifier` Bearer JWT authentication.

- **Core Arrow Flight (`FlightServer`)**: Supports all 9 RPCs (`Handshake`, `ListFlights`, `GetFlightInfo`, `GetSchema`, `DoGet`, `DoPut`, `DoExchange`, `ListActions`, `DoAction`). Callbacks return any object implementing the Arrow C Stream Interface (`__arrow_c_stream__`, such as `pyarrow.Table` or `pyarrow.RecordBatchReader`) or a `(columns, rows)` tuple.
- **Flight SQL (`FlightSqlServer`)**: Implements `CommandStatementQuery`, `CommandPreparedStatementQuery` (bounded CSPRNG handles with TTL and principal isolation), `CommandGetCatalogs`, `CommandGetDbSchemas`, `CommandGetTables`, `CommandGetTableTypes`, and `CommandGetSqlInfo`.

### Python Server Usage (`FlightServer` & `FlightSqlServer`)

```python
import asyncio
import pyarrow as pa

from vertebra.extensions.wire import (
    FlightAuthConfig,
    FlightConfig,
    FlightServer,
    FlightSqlServer,
    FlightTlsConfig,
)


def handle_do_get(ticket: bytes, principal: dict[str, object]) -> pa.Table:
    return pa.table({"id": [1, 2, 3], "ticket": [ticket.decode()] * 3})


def handle_sql(sql: str, params_ipc: bytes | None, principal: dict[str, object]) -> pa.Table:
    return pa.table({"id": [1, 2], "query": [sql, sql]})


async def serve_flight_tls() -> None:
    config = FlightConfig(
        host="0.0.0.0",
        port=8815,
        tls=FlightTlsConfig(
            cert_path="/etc/certs/server.crt",
            key_path="/etc/certs/server.key",
        ),
        auth=FlightAuthConfig(jwks_uri="https://idp.example.com/.well-known/jwks.json"),
    )
    async with FlightServer(config, do_get_callback=handle_do_get) as server:
        print(f"Arrow Flight TLS listening on {server.local_addr}")
        await asyncio.Event().wait()


async def serve_flight_h2c() -> None:
    config = FlightConfig(host="127.0.0.1", port=8815, enable_h2c=True)
    async with FlightServer(config, do_get_callback=handle_do_get) as server:
        print(f"Arrow Flight h2c listening on {server.local_addr}")
        await asyncio.Event().wait()


async def serve_flight_sql_h2c() -> None:
    config = FlightConfig(host="127.0.0.1", port=8816, enable_h2c=True)
    async with FlightSqlServer(
        config,
        query_callback=handle_sql,
        catalogs=("analytics",),
        schemas=(("analytics", "public"),),
        table_types=("TABLE", "VIEW"),
    ) as server:
        print(f"Arrow Flight SQL h2c listening on {server.local_addr}")
        await asyncio.Event().wait()
```

### Connecting with PyArrow Flight and ADBC Flight SQL

```python
from pathlib import Path
import pyarrow.flight as flight

# Cleartext HTTP/2 (h2c) against FlightServer on port 8815
client = flight.FlightClient("grpc+tcp://127.0.0.1:8815")
table = client.do_get(flight.Ticket(b"events")).read_all()

# TLS (h2) with Bearer token (add cert_chain + private_key when client_ca_path enforces mTLS)
tls_client = flight.FlightClient(
    "grpc+tls://localhost:8815",
    tls_root_certs=Path("/etc/certs/ca.pem").read_bytes(),
)
options = flight.FlightCallOptions(headers=[(b"authorization", b"Bearer <jwt>")])
tls_table = tls_client.do_get(flight.Ticket(b"events"), options=options).read_all()
```

```python
import adbc_driver_flightsql.dbapi as flightsql

# Connect ADBC Flight SQL client to FlightSqlServer on port 8816
with flightsql.connect("grpc+tcp://127.0.0.1:8816") as conn, conn.cursor() as cur:
    cur.execute("SELECT 1")
    print(cur.fetch_arrow_table())
```
