# Installation

Vertebra supports Python 3.12 through 3.15, including free-threaded builds, on Linux, macOS, and Windows.

## Install the Python Package

`vertebra-core` installs the slim runtime and database base (`msgspec>=0.23.0`). Install `vertebra-core[server]` to add `vertebra-server` (the HTTP server binary, web framework, and agent runtime), or `vertebra-core[cli]` to include the `vtb` CLI dependencies (`vertebra-server`, `pyyaml`, `rich`, and `rich-click`).

=== "uv"
    ```bash
    uv add "vertebra-core[server]"
    ```
=== "pip"
    ```bash
    pip install "vertebra-core[server]"
    ```
=== "pdm"
    ```bash
    pdm add "vertebra-core[server]"
    ```
=== "poetry"
    ```bash
    poetry add "vertebra-core[server]"
    ```

For CLI tooling (`vtb`), install the `cli` extra:

=== "uv"
    ```bash
    uv add "vertebra-core[cli]"
    ```
=== "pip"
    ```bash
    pip install "vertebra-core[cli]"
    ```
=== "pdm"
    ```bash
    pdm add "vertebra-core[cli]"
    ```
=== "poetry"
    ```bash
    poetry add "vertebra-core[cli]"
    ```

Verify the `vtb` CLI is available:

```bash
vtb --help
```

Prebuilt `vertebra-server` wheels include the `vertebra-server` binary. On Linux and macOS, the packaged server requires a shared `libpython` build (provided by `uv python install` and most system Python builds) unless you point `VERTEBRA_SERVER_BINARY` to a custom binary.

## Optional Extras

The base `vertebra-core` package depends only on `msgspec` and uses Python's standard `asyncio` runtime with automatic event-loop detection (`uvloop`, `winloop`, `rloop`, or `zuvloop`). Add `server` or `cli` for the HTTP server, web framework, and CLI, and add extras for the drivers and tools Vertebra runs for you.

### Databases & Caches

| Extra | What it adds |
| --- | --- |
| `postgres` | PostgreSQL driver |
| `mysql` | MySQL and MariaDB driver |
| `sqlite` | SQLite driver (with bundled SQLite) |
| `oracle` | Oracle driver (no Instant Client required) |
| `mssql` | SQL Server driver |
| `duckdb` | DuckDB driver |
| `databricks` | Databricks SQL driver |
| `db2` | IBM Db2 driver |
| `mongodb` | MongoDB driver |
| `sybase` | SAP ASE (Sybase) driver |
| `bigquery` | Google BigQuery driver |
| `spanner` | Google Spanner driver |
| `redis` | Redis RESP3 driver |
| `valkey` | Valkey RESP3 driver |

### Storage & Frontend

| Extra | What it adds |
| --- | --- |
| `storage` | Cloud and local object storage (S3, GCS, Azure, R2, OCI, HTTP, local, memory) |
| `bundler` | Embedded JavaScript/TypeScript bundler and QuickJS SSR |

### Data Tools

| Extra | What it adds |
| --- | --- |
| `arrow` | PyArrow table materialization and Parquet helpers |

### AI, Auth, Telemetry & Event Loops

| Extra | What it adds |
| --- | --- |
| `embeddings` | Local ONNX and EmbeddingGemma models |
| `iap` | Google Cloud IAP and OIDC JWT verification |
| `opentelemetry` | OpenTelemetry event-loop and task metrics |
| `uvloop` | `uvloop` event loop on Linux and macOS |
| `winloop` | `winloop` event loop on Windows |
| `rloop` | `rloop` event loop on Linux and macOS |
| `zuvloop` | `zuvloop` event loop on Python 3.14+ |

Database drivers export Arrow C Stream PyCapsules without requiring `pyarrow`. Install `[arrow]` only when you need `pyarrow.Table` objects or Parquet helpers.

### Framework and Library Integrations

Vertebra integrates with packages your application already installs, so they have no extras. Add the package itself:

- Web frameworks: Litestar, Starlette, FastAPI, Flask, and Django.
- Litestar plugins: `litestar-queues`, `litestar-security`, `litestar-autowire`, `litestar-email`, `litestar-mcp`, `litestar-vite`, `litestar-asyncapi`, and `litestar-htmx`.
- Data and models: SQLSpec, SQLAlchemy with Advanced Alchemy and Alembic, Polars, pandas, Pydantic, and `attrs`.

Using an integration without its package raises `MissingDependencyError` with the command that installs it, for example `uv add litestar-mcp`.

Install any extra with your package manager (shown with `postgres`):

=== "uv"

    ```bash
    uv add "vertebra-core[postgres]"
    ```

=== "pip"

    ```bash
    pip install "vertebra-core[postgres]"
    ```

=== "pdm"

    ```bash
    pdm add "vertebra-core[postgres]"
    ```

=== "poetry"

    ```bash
    poetry add "vertebra-core[postgres]"
    ```

Development, lint, test, and benchmark dependencies use PEP 735 dependency groups (`uv sync --group dev`).

## Free-Threaded Python

All native extensions release the GIL and support free-threaded Python. Under `--topology embedded`, Vertebra runs Python worker threads in parallel inside one process:

```bash
uv python install 3.14t
uv venv --python 3.14t
uv sync
```

## TypeScript Client SDK

Vertebra bundles `@vertebra/client` inside the Python wheel, so you do not need npm to get started:

- **Direct browser imports**: Load modules straight from a running Vertebra server:
  ```html
  <script type="module" src="/__vertebra/client/index.js"></script>
  ```
- **Type checking & local bundling**: Manage JS packages in `[tool.vtb.js]` inside `pyproject.toml` and link client types into your workspace:
  ```bash
  vtb js install
  ```
- **Existing Node or Bun setups**: You can also link the bundled client into an existing Vite or npm workspace.
