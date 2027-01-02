# Wire Protocols (PGWire v3.0 and Delta Sharing REST)

Expose Arrow-backed datasets and custom query engines directly to standard SQL clients (`psql`, ODBC, JDBC, `tokio-postgres`) and Delta Sharing consumers using the `vertebra-wire` companion crate and Python extension.

## Installation

Install the optional `wire` extra alongside `vertebra-core`:

```bash
uv add "vertebra-core[wire]"
```

For pure-Rust deployments without Python linkage, select only the protocol features you need in `Cargo.toml`:

```toml
[dependencies]
vertebra-wire = { version = "0.14.0", default-features = false, features = ["pgwire", "delta-sharing"] }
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
