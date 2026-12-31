# Installation

Vertebra supports Python 3.12 through 3.15, including free-threaded builds, on Linux, macOS, and Windows.

## Install the Python package

`vertebra-server` is the package for web applications, the HTTP and gRPC server binary, the `vtb` CLI, and agent runtimes (pulling in only `vertebra-core`, `msgspec`, and `click`). For data-only workloads without the HTTP server or CLI, install standalone companion packages (such as `vertebra-postgres` or `vertebra-storage`) or slim `vertebra-core`.

=== "uv"
    ```bash
    uv add vertebra-server
    ```
=== "pip"
    ```bash
    pip install vertebra-server
    ```
=== "pdm"
    ```bash
    pdm add vertebra-server
    ```
=== "poetry"
    ```bash
    poetry add vertebra-server
    ```

For standalone database drivers or object storage without `vertebra-server`:

=== "uv"
    ```bash
    uv add vertebra-postgres vertebra-storage
    ```
=== "pip"
    ```bash
    pip install vertebra-postgres vertebra-storage
    ```
=== "pdm"
    ```bash
    pdm add vertebra-postgres vertebra-storage
    ```
=== "poetry"
    ```bash
    poetry add vertebra-postgres vertebra-storage
    ```

For slim `vertebra-core` directly without the server or CLI:

=== "uv"
    ```bash
    uv add vertebra-core
    ```
=== "pip"
    ```bash
    pip install vertebra-core
    ```
=== "pdm"
    ```bash
    pdm add vertebra-core
    ```
=== "poetry"
    ```bash
    poetry add vertebra-core
    ```

Verify the `vtb` CLI is available:

```bash
vtb --help
```

Prebuilt `vertebra-server` wheels include the `vertebra-server` binary. On Linux and macOS, the packaged server requires a shared `libpython` build (provided by `uv python install` and most system Python builds) unless you point `VERTEBRA_SERVER_BINARY` to a custom binary.

## Optional extras

The base `vertebra-core` package depends only on `msgspec` and uses Python's standard `asyncio` runtime with automatic event-loop detection (`uvloop`, `winloop`, `rloop`, or `zuvloop`). Both `vertebra-server` and `vertebra-core` expose all 16 companion driver, storage, and bundler extras plus `pack` (`vacpack>=0.3.0`) for standalone single-file packaging. `vertebra-core` also exposes `server`, and `vertebra-server` adds `click`.

### Databases and caches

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

### Storage, frontend, and packaging

| Extra | What it adds |
| --- | --- |
| `storage` | Cloud and local object storage (S3, GCS, Azure, R2, OCI, HTTP, local, memory) |
| `bundler` | Embedded JavaScript/TypeScript bundler and QuickJS SSR |
| `pack` | Standalone single-file executable packaging via `vacpack` (`>=0.3.0`) |

### Data, AI, auth, telemetry, and event loops

Vertebra does not declare extras for third-party libraries or event loops your application installs directly. Add the package itself:

- Data and models: `pyarrow` (pin `pyarrow!=27.0.0` to avoid a JSONL reader regression), `numpy`, `datafusion`, `polars`, `pandas`, `pydantic`, `attrs`, `sqlspec`, `sqlalchemy`, `advanced-alchemy`, and `alembic`.
- Web frameworks and plugins: `litestar`, `starlette`, `fastapi`, `flask`, `django`, and `litestar-*` plugins.
- AI, auth, telemetry, and runtime utilities: `a2a-sdk[signing]`, `fastembed`, `websockets`, `pyjwt[crypto]`, `cryptography`, `webauthn`, `opentelemetry-api`, `wasmtime`, `botocore`, `brotli`, `zstandard`, `uuid-utils`, and event loops (`uvloop`, `winloop`, `rloop`, `zuvloop`).

Database drivers export Arrow C Stream PyCapsules without requiring `pyarrow`. Using any optional integration without its package raises `MissingDependencyError` with the exact install command, for example `uv add pyarrow` or `uv add litestar-mcp`.

Install any extra on `vertebra-server` or `vertebra-core` (shown with `postgres`):

=== "uv"

    ```bash
    uv add "vertebra-server[postgres]"
    ```

=== "pip"

    ```bash
    pip install "vertebra-server[postgres]"
    ```

=== "pdm"

    ```bash
    pdm add "vertebra-server[postgres]"
    ```

=== "poetry"

    ```bash
    poetry add "vertebra-server[postgres]"
    ```

Development, lint, test, and benchmark dependencies use PEP 735 dependency groups (`uv sync --group dev`).

## Free-threaded Python

All native extensions release the GIL and support free-threaded Python (`3.14t` and `3.15t`). Under `--topology embedded`, Vertebra runs Python worker threads in parallel inside one process:

```bash
uv python install 3.14t
uv venv --python 3.14t
uv sync
```

Substitute `3.15t` to run on free-threaded Python 3.15.

## TypeScript client SDK

Vertebra bundles `@vertebra/client` inside `vertebra-server`, so you do not need npm to get started:

- **Direct browser imports**: Load modules straight from a running Vertebra server:
  ```html
  <script type="module" src="/__vertebra/client/index.js"></script>
  ```
- **Type checking and local bundling**: Manage JS packages in `[tool.vertebra.js]` inside `pyproject.toml` and link client types into your workspace:
  ```bash
  vtb js install
  ```
- **Existing Node or Bun setups**: You can also link the bundled client into an existing Vite or npm workspace.
