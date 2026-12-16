# Configuration

Configure your Python app and the HTTP server through CLI flags, config objects, or environment variables.

## Worker Modes

By default (`--topology auto`), Vertebra picks a worker mode from `--workers` and your Python build. Override it with `--topology` or `VERTEBRA_TOPOLOGY`:

| Mode | Auto-selected when | Override | How it runs |
| --- | --- | --- | --- |
| **Embedded** | Single worker or free-threaded Python | `--topology embedded` | Runs the HTTP server and Python in one process. |
| **Shared memory** | Multiple workers on standard Python (Linux/macOS) | `--topology shm` | Spawns separate Python worker processes connected over shared memory. |

## Server Environment Variables

`vtb run` and `vtb dev` pass these variables to the server and workers:

| Variable | Default | Description |
| --- | --- | --- |
| `VERTEBRA_APP` | - | Application import path (`module:attribute`). |
| `VERTEBRA_HOST` | `"127.0.0.1"` | Bind address for the HTTP listener. |
| `VERTEBRA_PORT` | `"8000"` | Port for HTTP/1.1, HTTP/2, and optional HTTP/3. |
| `VERTEBRA_TOPOLOGY` | `"auto"` | Worker mode: `auto`, `embedded`, or `shm`. |
| `VERTEBRA_WORKERS` | `"0"` (`embedded`) / `"1"` (`shm`) | Worker count (`0` runs in-process). |
| `VERTEBRA_THREADS` | CPU quota | HTTP worker threads (respects container CPU limits). |
| `VERTEBRA_LOG_LEVEL` | `"info"` | Log level (`trace`, `debug`, `info`, `warning`, `error`, `critical`). |
| `VERTEBRA_LOG_FORMAT` | `"auto"` | Log output format: `auto`, `plain`, `json`, or `rich`. |
| `VERTEBRA_ACCESS_LOG` | TTY only | Set to `"1"` or `"0"`, a format name (`tty`, `json`, `common`, `combined`), or a custom pattern. |
| `VERTEBRA_ACCESS_LOG_FORMAT` | `"auto"` | Access log format: `auto`, `tty`, `json`, `common`, `combined`, or a custom pattern. |
| `PYTHON_JIT` | - | Set to `"1"` or `"0"` when `--jit` or `--no-jit` is passed to `vtb run`. |
| `VERTEBRA_STRICT_FREE_THREADING` | `"0"` | Set to `"1"` to fail startup if an imported C extension re-enables the GIL. |
| `VERTEBRA_TLS_CERT` | - | Path to the PEM TLS certificate chain. |
| `VERTEBRA_TLS_KEY` | - | Path to the PEM private key matching `VERTEBRA_TLS_CERT`. |
| `VERTEBRA_TLS_PROFILE` | `"compatible"` | TLS profile for the HTTPS and HTTP/3 listeners: `compatible` or `strict`. See [TLS Profile](#tls-profile). |
| `VERTEBRA_HTTP3` | `"false"` | Set to `"1"` or `"true"` to enable HTTP/3 over QUIC (requires TLS). |
| `VERTEBRA_HTTP3_ALT_SVC_MAX_AGE` | `"86400"` | `Alt-Svc` max-age in seconds when HTTP/3 is enabled. |
| `VERTEBRA_HTTP3_MAX_STREAMS` | `"256"` | Max concurrent bidirectional QUIC streams per connection. |
| `VERTEBRA_HTTP3_KEEP_ALIVE_MS` | `"15000"` | QUIC keep-alive interval in milliseconds (`0` disables it). |

## Logging

`VERTEBRA_LOG_LEVEL` and `VERTEBRA_LOG_FORMAT` set the level and format for the Python workers and for the Rust server's `tracing` output. Setting `RUST_LOG` replaces the Rust filter and leaves the Python level unchanged. The Rust server writes JSON lines when the format is `json` and compact text for every other format.

For Rich Python logs (`--log-format rich` or `VERTEBRA_DEV=1`), tracebacks default to plain text. Set `VERTEBRA_RICH_TRACEBACKS=1` to enable boxed Rich tracebacks and `VERTEBRA_TRACEBACKS_SHOW_LOCALS=1` to include frame locals (`vtb dev --verbose` enables both).

Access logs go to `stderr`:

- **Default**: Access logs are on when `stderr` is a terminal and off when it is not.
- **Opt out**: Pass `--no-access-log` or set `VERTEBRA_ACCESS_LOG=0`.
- **Opt in**: Pass `--access-log` or set `VERTEBRA_ACCESS_LOG=1` to log when `stderr` is a pipe or a file.
- **Direct format value**: `VERTEBRA_ACCESS_LOG` also accepts a format name (`tty`, `json`, `common`, `combined`) or a custom format pattern directly, enabling access logs with that format.
- **Format**: With `auto`, a JSON log format gets JSON lines, a terminal gets colorized lines, and anything else gets the `combined` format. Setting `NO_COLOR` removes the colors.
- **`vtb dev` TUI defaults**: When `vtb dev` runs its interactive TUI (`stderr` is a TTY without `--no-tui`), access logging is enabled automatically unless `--no-access-log`, `[tool.vertebra.logging]`, or `VERTEBRA_ACCESS_LOG` overrides it, and `VERTEBRA_ACCESS_LOG_FORMAT` defaults to `tty` unless `VERTEBRA_LOG_FORMAT=json` or `VERTEBRA_ACCESS_LOG_FORMAT` is already set.

Set project defaults in `pyproject.toml`:

```toml
[tool.vertebra.logging]
level = "info"
format = "json"
access_log_enabled = true
access_log_format = "combined"
```

Validated `[tool.vertebra.logging]` keys are `level`, `format`, `json_format`, `access_log_enabled`, `access_log_format`, `queue_capacity`, and `overflow_policy` (`drop_oldest`, `drop_newest`, or `block`). The CLI reads `level`, `format`, `json_format`, `access_log_enabled`, and `access_log_format`; `LoggingConfig.from_pyproject()` reads all seven keys. Each setting resolves in this order: the CLI flag, the `[tool.vertebra.logging]` key, the inherited environment variable, then the default.

## TLS Profile

Pass `--tls-cert` and `--tls-key` (or set `VERTEBRA_TLS_CERT` and `VERTEBRA_TLS_KEY`) to serve HTTPS. The TLS profile selects the protocol versions and key exchange groups the server offers:

| Profile | Protocol versions | Key exchange groups |
| --- | --- | --- |
| `compatible` (default) | TLS 1.2 and TLS 1.3 | `X25519MLKEM768`, `secp384r1`, `X25519`, `secp256r1` |
| `strict` | TLS 1.3 only | `X25519MLKEM768`, then `secp384r1` |

Select the profile with `--tls-profile` or `VERTEBRA_TLS_PROFILE`. The flag wins over the environment variable, and names are case-insensitive:

```bash
vtb run app:app \
  --tls-cert certs/server.pem \
  --tls-key certs/server.key \
  --tls-profile strict
```

- **Listeners**: The profile applies to the HTTP/1.1 and HTTP/2 listener and to the HTTP/3 listener when `VERTEBRA_HTTP3` is on, with or without client certificate verification.
- **Clients**: With `strict`, a client needs TLS 1.3 and at least one of the two listed groups. Clients limited to TLS 1.2, or to `X25519` or `secp256r1` key exchange, cannot connect.
- **Startup checks**: An unknown profile name, or `strict` without both a certificate and a key, stops startup with an error. The server does not fall back to `compatible`.
- **Litestar**: `litestar run` accepts the same `--tls-profile` flag alongside `--ssl-certfile` and `--ssl-keyfile`.

### Database and Cache Clients

Database and cache clients take the same `tls_profile` option (`compatible` default, or `strict`).

| Driver | `strict` | What it needs |
| --- | --- | --- |
| **PostgreSQL** | Supported | `sslmode` of `require`, `verify-ca`, or `verify-full`, or a Cloud SQL or AlloyDB connector. |
| **SQL Server** | Supported | `encryption="strict"`, where TLS starts before the TDS handshake, or a Cloud SQL connector endpoint. |
| **Redis** | Supported | A `rediss://` URL. |
| **Valkey** | Supported | A `valkeys://` URL. |
| **MySQL / MariaDB** | Rejected | - |
| **Oracle** | Rejected | - |

```python
from vertebra.db.adapters.mssql import MSSQLConfig
from vertebra.db.adapters.postgres import PostgreSQLConfig
from vertebra.db.adapters.valkey import ValkeyConfig

postgres = PostgreSQLConfig(
    dsn="postgresql://app@db.internal/app?sslmode=verify-full",
    tls_profile="strict",
)
mssql = MSSQLConfig(host="sql.internal", encryption="strict", tls_profile="strict")
cache = ValkeyConfig(url="valkeys://cache.internal:6380/0", tls_profile="strict")
```

- **URL parameter**: PostgreSQL, SQL Server, Redis, and Valkey URLs accept `tls_profile=strict`. When a URL and a config field both set the option, `strict` applies if either one asks for it.
- **Plaintext modes**: `strict` together with a setting that can send plaintext is a configuration error. That covers PostgreSQL `sslmode` values `disable`, `allow`, and `prefer`, Unix sockets, `redis://` and `valkey://` URLs, and SQL Server encryption modes other than `strict`.
- **Rejected drivers**: MySQL, MariaDB, and Oracle raise a configuration error for `strict`. Their wire drivers set up TLS themselves and offer no protocol version or key exchange group selection.
- **Server support**: With `strict`, the database or cache must offer TLS 1.3 and one of the two groups, or the handshake fails. The client does not fall back to `compatible`.
- **Not covered**: BigQuery, Spanner, object storage, and cloud API calls keep their library TLS settings.

## Backpressure & Circuit Breaker

Control request queueing and overload shedding:

| Variable | Default | Description |
| --- | --- | --- |
| `VERTEBRA_BP_MAX_IN_FLIGHT` | `1024` | Max active requests before new ones queue. |
| `VERTEBRA_BP_MAX_QUEUE_DEPTH` | `1024` | Max queued requests before returning `503 Service Unavailable`. |
| `VERTEBRA_BP_MAX_QUEUE_TIME_MS` | `100` | Max queue wait time in milliseconds before returning `503`. |
| `VERTEBRA_BP_CB_FAILURE_RATE` | `0.5` | Error rate (`0.0`–`1.0`) that trips the circuit breaker (`429`). |
| `VERTEBRA_BP_CB_MIN_SAMPLES` | `20` | Minimum completed requests before evaluating the error rate. |
| `VERTEBRA_BP_CB_WINDOW_MS` | `10000` | Window duration in milliseconds before testing recovery. |
| `VERTEBRA_BP_CB_HALF_OPEN_PROBES` | `5` | Consecutive successful probe requests needed to close the breaker. |

## Container CPU & Memory Limits

On Linux, Vertebra reads cgroup v2 and cgroup v1 limits at startup:

- **CPU sizing**: Defaults `VERTEBRA_THREADS` to the container's CPU quota rather than the host core count.
- **Shared memory**: Checks available `/dev/shm` space before allocating rings and falls back cleanly when container `/dev/shm` is small (such as Docker's default 64 MiB).
