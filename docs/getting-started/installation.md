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

### Data, AI, Auth, Telemetry & Event Loops

Vertebra does not declare extras for third-party libraries or event loops your application installs directly. Add the package itself:

- Data and models: `pyarrow`, `numpy`, `datafusion`, `polars`, `pandas`, `pydantic`, `attrs`, `sqlspec`, `sqlalchemy`, `advanced-alchemy`, and `alembic`.
- Web frameworks and plugins: `litestar`, `starlette`, `fastapi`, `flask`, `django`, and `litestar-*` plugins.
- AI, auth, telemetry, and runtime utilities: `a2a-sdk[signing]`, `fastembed`, `websockets`, `pyjwt[crypto]`, `cryptography`, `webauthn`, `opentelemetry-api`, `wasmtime`, `botocore`, `brotli`, `zstandard`, `uuid-utils`, and event loops (`uvloop`, `winloop`, `rloop`, `zuvloop`).

Database drivers export Arrow C Stream PyCapsules without requiring `pyarrow`. Using any optional integration without its package raises `MissingDependencyError` with the exact install command, for example `uv add pyarrow` or `uv add litestar-mcp`.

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
