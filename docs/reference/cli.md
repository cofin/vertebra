# CLI Reference

```python
from vertebra.cli import cli
```

Command-line interface (`vtb`) for running Vertebra applications, hot-reload development, frontend asset and TypeScript client generation, standalone vacpack binary builds, agent protocol inspection and bridging, and background task queue operations. See the [CLI Guide](../getting-started/cli.md) for interactive usage examples.

## Global Usage

```bash
vtb [OPTIONS] COMMAND [ARGS]...
```

HTTP/gRPC server, web framework, database drivers, object storage, and asset bundler for Python.

| Option | Type | Default | Description |
| --- | --- | --- | --- |
| `--app` | `text` | - | Application import path in MODULE:ATTR format |
| `--app-dir` | `directory` | - | Directory added to sys.path for application discovery |
| `--version` | `flag` | `False` | Show the version and exit. |

## Application Lifecycle & Inspection

#### `vtb run`

Run the Vertebra server.

Auto-reload on source changes is provided by `vtb dev`; `vtb run` starts a fixed set of processes.

```bash
vtb run [OPTIONS] [APP]
```

| Argument | Type | Required | Default |
| --- | --- | --- | --- |
| `app` | `text` | No | - |

| Option | Type | Default | Description |
| --- | --- | --- | --- |
| `--app` | `text` | - | Application import path in MODULE:ATTR format |
| `--app-dir` | `directory` | - | Directory added to sys.path for application discovery |
| `--host` | `text` | `"127.0.0.1"` | Host to bind to |
| `--port` | `integer` | `8000` | Port to bind to |
| `--stream-queue-depth` | `integer` | - | Bounded per-stream response frame queue depth (minimum 1, default 64) |
| `--log-level` | `choice(trace | debug | info | warn | warning | error | critical)` | - | Log level (default: info) |
| `--log-format` | `choice(auto | plain | json | pretty)` | - | Log output format (auto, plain, json, or pretty) |
| `--access-log`, `--no-access-log` | `flag` | - | Enable or disable HTTP access logs |
| `--access-log-format` | `text` | - | HTTP access log format |
| `--asgi` | `flag` | `False` | Run in ASGI mode (disable native pipeline) |
| `--interface` | `choice(auto | asgi | rsgi | rsgi-sync | wsgi)` | `"auto"` | Gateway protocol interface (auto, asgi, rsgi, rsgi-sync, or wsgi) |
| `--loop` | `choice(auto | uvloop | winloop | rloop | zuvloop | asyncio)` | - | Event loop backend (auto, uvloop, winloop, rloop, zuvloop, or asyncio; inherits VERTEBRA_LOOP, default auto) |
| `--with-workers`, `--no-workers` | `flag` | - | Co-locate background WorkerRunner lanes inside the server process |
| `--queues` | `text` | - | Comma-separated queue lane names for co-located workers (e.g. default,embeddings) |
| `--lane-concurrency` | `text` | - | Comma-separated lane=limit assignments (e.g. default=4,embeddings=1) |
| `--workers` | `integer` | - | Number of worker processes |
| `--threads` | `integer` | - | Number of threads per process |
| `--topology` | `choice(auto | embedded | shm)` | - | Runtime topology (auto, embedded, or shm) |
| `--jit`, `--no-jit` | `flag` | - | Enable or disable CPython experimental JIT (PYTHON_JIT) |
| `--config` | `path` | - | Path to application config |
| `--drain-timeout` | `integer` | `5000` | Drain timeout in milliseconds |
| `--shutdown-timeout` | `integer` | - | Shutdown timeout in milliseconds (default: max(30000, drain_timeout + 5000)) |
| `--tls-cert` | `path` | - | Path to PEM certificate for HTTPS |
| `--tls-key` | `path` | - | Path to PEM private key for HTTPS |
| `--tls-profile` | `choice(compatible | strict)` | `"compatible"` | TLS profile for HTTPS: compatible (TLS 1.2 and 1.3) or strict (TLS 1.3 with X25519MLKEM768, SECP384R1MLKEM1024, or SECP384R1 key exchange) |
| `--worker-only` | `flag` | `False` | Run background worker lanes with health probes only |
| `--health-host` | `text` | - | Host for the --worker-only health probe (default: --host) |
| `--health-port` | `integer range` | - | Port for the --worker-only health probe (default: --port) |
| `--oneshot-job` | `text` | - | Execute a single registered job inside the app lifespan and exit |
| `--payload` | `text` | - | Optional JSON payload passed to --oneshot-job |
| `--stdio` | `flag` | `False` | Serve the app's agent protocol (ACP or MCP) over standard input/output |
| `--bots-only` | `flag` | `False` | Run outbound Slack Socket Mode and Discord Gateway chat bot loops without binding HTTP |
| `--bot-platform` | `choice(slack | discord)` | - | Limit --bots-only to specific chat platforms (repeatable) |
| `--concurrency` | `integer range` | - | Concurrency limit for every worker lane without a --lane-concurrency entry |
| `--zpages` | `flag` | `False` | Enable HTTP diagnostic Z-Pages (/taskz, /statusz, /varz, /rpcz, /brokerz) |
| `--zpages-token` | `text` | - | Bearer token required for HTTP diagnostic Z-Pages |
| `--mount` | `text` | - | Mount a sub-application as PREFIX=MODULE:ATTR[@PROTOCOL] (repeatable) |
| `--no-banner` | `flag` | `False` | Disable startup banner |

#### `vtb dev`

Run Vertebra in development mode.

Single worker, auto-reload enabled, frontend HMR active.

APP is the application import string (e.g., myapp:app).

```bash
vtb dev [OPTIONS] [APP]
```

| Argument | Type | Required | Default |
| --- | --- | --- | --- |
| `app` | `text` | No | - |

| Option | Type | Default | Description |
| --- | --- | --- | --- |
| `--app` | `text` | - | Application import path in MODULE:ATTR format |
| `--app-dir` | `directory` | - | Directory added to sys.path for application discovery |
| `--host` | `text` | `"127.0.0.1"` | Host to bind to |
| `--port` | `integer` | `8000` | Port to bind to |
| `--stream-queue-depth` | `integer` | - | Bounded per-stream response frame queue depth (minimum 1, default 64) |
| `--log-level` | `choice(trace | debug | info | warn | warning | error | critical)` | - | Log level (default: info) |
| `--log-format` | `choice(auto | plain | json | pretty)` | - | Log output format (auto, plain, json, or pretty) |
| `--access-log`, `--no-access-log` | `flag` | - | Enable or disable HTTP access logs |
| `--access-log-format` | `text` | - | HTTP access log format |
| `--asgi` | `flag` | `False` | Run in ASGI mode (disable native pipeline) |
| `--interface` | `choice(auto | asgi | rsgi | rsgi-sync | wsgi)` | `"auto"` | Gateway protocol interface (auto, asgi, rsgi, rsgi-sync, or wsgi) |
| `--loop` | `choice(auto | uvloop | winloop | rloop | zuvloop | asyncio)` | - | Event loop backend (auto, uvloop, winloop, rloop, zuvloop, or asyncio; inherits VERTEBRA_LOOP, default auto) |
| `--with-workers`, `--no-workers` | `flag` | - | Co-locate background WorkerRunner lanes inside the server process |
| `--queues` | `text` | - | Comma-separated queue lane names for co-located workers (e.g. default,embeddings) |
| `--lane-concurrency` | `text` | - | Comma-separated lane=limit assignments (e.g. default=4,embeddings=1) |
| `--no-reload` | `flag` | `False` | Disable file watching and auto-reload |
| `--no-bots` | `flag` | `False` | Disable local Socket Mode and Gateway chat bot loops |
| `--no-banner` | `flag` | `False` | Suppress startup banner |
| `--verbose` | `flag` | `False` | Enable verbose tracebacks with local variables |

#### `vtb init`

Initialize a new Vertebra project.

```bash
vtb init [OPTIONS] <NAME>
```

| Argument | Type | Required | Default |
| --- | --- | --- | --- |
| `name` | `text` | Yes | - |

| Option | Type | Default | Description |
| --- | --- | --- | --- |
| `--template` | `choice(default | web)` | `"default"` | Project template. |
| `--db` | `choice(none | sqlite | postgres)` | `"none"` | Optional database backend integration. |

#### `vtb build`

Build Vertebra application assets, standalone distributions, or onefile binaries.

```bash
vtb build [OPTIONS]
```

| Option | Type | Default | Description |
| --- | --- | --- | --- |
| `--target` | `text` | - | Build target: frontend, static, tauri, backend, all, or platform triple (repeatable for onefile, Tauri sidecar, or prefetch builds; default: frontend) |
| `--entry` | `text` | - | Select a configured frontend entry for --target static or --target tauri. |
| `--api-base-url` | `text` | - | Set the static or Tauri SPA API endpoint. |
| `--asset-base-url` | `text` | - | Set the static SPA asset base path (defaults to ./). |
| `--profile` | `text` | `"release"` | Build profile: debug, release |
| `--standalone` | `flag` | `False` | Assemble a relocatable standalone distribution directory |
| `--onefile` | `flag` | `False` | Package application into a self-extracting single-file executable via vacpack |
| `--tauri-sidecar` | `flag` | `False` | Emit a native Tauri sidecar binary using target-triple naming (requires --onefile) |
| `--archive` | `path` | - | Emit a reproducible .tar.gz or .tar.zst runtime archive alongside or instead of a single-file binary |
| `--runtime-archive` | `file` | - | Local target Python archive for onefile or Tauri sidecar packaging |
| `--runtime-sha256` | `text` | - | Pinned SHA-256 checksum of --runtime-archive. |
| `--wheels-dir` | `directory` | - | Local directory of wheels for offline or air-gapped packaging (repeatable) |
| `--requirements-lock` | `file` | - | Requirements lock file with pinned versions and optional SHA-256 hashes |
| `--server-sha256` | `text` | - | Pinned SHA-256 checksum of --server-binary. |
| `--server-binary` | `file` | - | Compiled vertebra-server executable to bundle under bin/ in the staged distribution |
| `--entrypoint` | `text` | `"app:app"` | Application entrypoint module:attribute (default: app:app) |
| `--python-version` | `text` | `"3.12"` | Target Python runtime version (3.12, 3.13, 3.14, 3.14t, 3.15, 3.15t) |
| `--output` | `path` | - | Output directory for --standalone or --tauri-sidecar, or binary path for --onefile |
| `--project-dir` | `directory` | - | Project directory containing pyproject.toml and any frontend workspace |
| `--include-agent-skills` | `flag` | `False` | Stage .agents/skills into the standalone bundle (application repositories only) |
| `--entry-kind` | `choice(auto | server | command)` | - | Onefile or Tauri sidecar entry kind (default: auto, resolved by probing the entrypoint) |
| `--offline` | `flag` | `False` | Disable network access during onefile Python and dependency staging |
| `--no-pypi` | `flag` | `False` | Disable PyPI index lookups during dependency installation |
| `--sign-mode` | `choice(auto | adhoc | sign | none)` | `"auto"` | Code-signing mode for onefile binaries (auto, adhoc, sign, none) |
| `--sign-identity` | `text` | - | Signing identity or certificate reference for --sign-mode sign |
| `--compile-bytecode` | `choice(none | checked-hash | unchecked-hash)` | `"none"` | Bytecode precompilation mode for onefile bundles |
| `--skip-compat-check` | `flag` | `False` | Skip ELF/Mach-O/PE binary compatibility checks during onefile packaging |
| `--compression` | `choice(gzip | zstd)` | - | Compression algorithm for onefile payloads and archives (gzip or zstd) |
| `--compression-level` | `integer` | - | Compression level for onefile payloads (gzip: 1-9, zstd: 1-19) |
| `--python-size` | `choice(full | standard | minimal)` | - | Python runtime footprint for onefile bundles (full, standard, or minimal) |
| `--min-macos` | `text` | - | Minimum macOS deployment target version for Mach-O compatibility checks (for example 13.0) |
| `--lockfile` | `file` | - | Project lockfile (uv.lock or pylock.toml) for locked onefile dependency installation |
| `--no-lock` | `flag` | `False` | Disable automatic uv.lock or pylock.toml discovery during onefile packaging |
| `--extra` | `text` | - | Optional project dependency extra to include during onefile packaging (repeatable) |
| `--all-extras` | `flag` | `False` | Include all optional project dependency extras during onefile packaging |
| `--group` | `text` | - | PEP 735 dependency group to include during onefile packaging (repeatable) |
| `--cache-dir` | `directory` | - | Directory for caching downloaded Python runtimes and vacpack launchers |
| `--runtime` | `text` | - | Companion runtime to bundle or prefetch, such as bun or node (repeatable) |
| `--runtime-path` | `text` | - | Local companion runtime archive, binary, or directory in NAME=PATH form (repeatable) |
| `--assets-cmd` | `text` | - | Build-time asset command to run before staging (repeatable) |
| `--assets-mount` | `text` | - | Static asset or .wasm mount in SRC:DEST form (repeatable) |
| `--prefetch` | `flag` | `False` | Prefetch Python runtimes, companion runtimes, and vacpack launchers into the cache without building |

#### `vtb doctor`

Run project, build, Tauri, SSR, and optional application MCP and chat bot diagnostics.

```bash
vtb doctor [OPTIONS]
```

| Option | Type | Default | Description |
| --- | --- | --- | --- |
| `--project-dir` | `directory` | - | Project directory to inspect (defaults to the current working directory). |
| `--app` | `text` | - | Application import path in MODULE:ATTR format |
| `--app-dir` | `directory` | - | Directory added to sys.path for application discovery |
| `--strict` | `flag` | `False` | Treat warning-level findings as failures and exit non-zero. |
| `--json` | `flag` | `False` | Emit the diagnostic report as JSON. |

#### `vtb info`

Display application metadata, route and mount counts, and registered plugins.

```bash
vtb info [OPTIONS]
```

| Option | Type | Default | Description |
| --- | --- | --- | --- |
| `--app` | `text` | - | Application import path in MODULE:ATTR format |
| `--app-dir` | `directory` | - | Directory added to sys.path for application discovery |
| `--json` | `flag` | `False` | Emit application information as JSON. |

#### `vtb routes`

List application routes or compiled security posture sorted by path, method, and name.

```bash
vtb routes [OPTIONS]
```

| Option | Type | Default | Description |
| --- | --- | --- | --- |
| `--app` | `text` | - | Application import path in MODULE:ATTR format |
| `--app-dir` | `directory` | - | Directory added to sys.path for application discovery |
| `--method` | `text` | - | Filter routes by HTTP/WebSocket method (case-insensitive). |
| `--tag` | `text` | - | Filter routes by tag (case-insensitive). |
| `--security` | `flag` | `False` | Display compiled authentication, CSRF, and guard security posture per route. |
| `--format` | `choice(table | tree | json)` | - | Output format: table, tree, or json (defaults to table). |
| `--json` | `flag` | `False` | Alias for --format json. |

#### `vtb schema`

Export the application OpenAPI, AsyncAPI, or MCP tool specification.

```bash
vtb schema [OPTIONS]
```

| Option | Type | Default | Description |
| --- | --- | --- | --- |
| `--app` | `text` | - | Application import path in MODULE:ATTR format |
| `--app-dir` | `directory` | - | Directory added to sys.path for application discovery |
| `--type` | `choice(openapi | asyncapi | mcp)` | `"openapi"` | Specification type to emit. |
| `--format` | `choice(json | yaml)` | `"json"` | Serialization format for the emitted specification. |
| `--compact` | `flag` | `False` | Emit compact single-line JSON output (requires --format json). |
| `--strict-bounds` | `flag` | `False` | Fail when any MCP tool or nested JSON Schema description exceeds character limits (--type mcp only). |
| `--max-spec-bytes` | `integer` | - | Fail when the rendered UTF-8 MCP specification exceeds this byte limit (--type mcp only). |
| `--output` | `file` | - | Write the rendered specification to a UTF-8 file instead of stdout. |

#### `vtb shell`

Start an interactive Python shell with the resolved application loaded.

```bash
vtb shell [OPTIONS]
```

| Option | Type | Default | Description |
| --- | --- | --- | --- |
| `--app` | `text` | - | Application import path in MODULE:ATTR format |
| `--app-dir` | `directory` | - | Directory added to sys.path for application discovery |

#### `vtb convert`

Convert existing application code to native Vertebra APIs.

```bash
vtb convert [OPTIONS] <PATH>
```

| Argument | Type | Required | Default |
| --- | --- | --- | --- |
| `path` | `path` | Yes | - |

| Option | Type | Default | Description |
| --- | --- | --- | --- |
| `--from` | `choice(litestar)` | `"litestar"` | Source framework to convert from. |
| `--dry-run` | `flag` | `False` | Preview conversion without writing files (default when neither --in-place nor --output is specified). |
| `--in-place`, `-i` | `flag` | `False` | Rewrite converted Python files in place. |
| `--output`, `-o` | `path` | - | Write converted Python files into a separate output directory. |
| `--diff` | `flag` | `False` | Print unified diffs for modified files. |
| `--json` | `flag` | `False` | Emit the full ConversionReport as JSON. |
| `--exclude` | `text` | - | Glob pattern or path to exclude while scanning (repeatable). |
| `--strict` | `flag` | `False` | Exit non-zero if any unconvertible constructs are detected. |

## JavaScript & Frontend Tooling

#### `vtb js add`

Add ESM dependencies to ``[tool.vertebra.js]`` in pyproject.toml.

PACKAGES are package names, optionally with versions (e.g., ``react@18``).

```bash
vtb js add [OPTIONS] <PACKAGES>...
```

| Argument | Type | Required | Default |
| --- | --- | --- | --- |
| `packages` | `text` | Yes | - |

| Option | Type | Default | Description |
| --- | --- | --- | --- |
| `--dev`, `-D` | `flag` | `False` | Add as dev dependency. |

#### `vtb js remove`

Remove ESM dependencies from ``[tool.vertebra.js]`` in pyproject.toml.

PACKAGES are package names to remove.

```bash
vtb js remove <PACKAGES>...
```

| Argument | Type | Required | Default |
| --- | --- | --- | --- |
| `packages` | `text` | Yes | - |

#### `vtb js list`

List ESM dependencies from ``[tool.vertebra.js]`` in pyproject.toml.

```bash
vtb js list
```

#### `vtb js install`

Install JS dependencies, sync the wheel-bundled @vertebra/client SDK, and generate import map.

```bash
vtb js install [OPTIONS]
```

| Option | Type | Default | Description |
| --- | --- | --- | --- |
| `--frozen` | `flag` | `False` | Require an existing lockfile that satisfies all declared dependencies. |
| `--offline` | `flag` | `False` | Resolve exclusively from lockfile and local cache without network access. |
| `--registry` | `text` | - | Override the npm registry base URL. |
| `--no-dev` | `flag` | `False` | Skip dev-dependencies during installation. |
| `--lockfile` | `file` | - | Explicit lockfile path override. |

#### `vtb js generate-types`

Generate TypeScript types and validation schemas from Python route handlers.

```bash
vtb js generate-types [OPTIONS]
```

| Option | Type | Default | Description |
| --- | --- | --- | --- |
| `--output`, `-o` | `path` | - | Output directory. |
| `--target`, `-t` | `choice(zod | valibot | openapi | protobuf | asyncapi | inertia)` | - | Schema targets to emit (repeatable; overrides [tool.vertebra] codegen_targets). |

#### `vtb js typecheck`

Run managed TypeScript typechecking via ``tsgo --noEmit``.

```bash
vtb js typecheck [OPTIONS] [EXTRA_ARGS]...
```

| Argument | Type | Required | Default |
| --- | --- | --- | --- |
| `extra_args` | `text` | No | - |

| Option | Type | Default | Description |
| --- | --- | --- | --- |
| `--project`, `-p` | `text` | - | Path to tsconfig.json (defaults to [tool.vertebra.js].tsconfig or tsconfig.json). |
| `--tsgo-bin` | `text` | - | Explicit path to a pre-installed tsgo binary. |
| `--tsgo-version` | `text` | - | Override the managed tsgo release version. |
| `--offline` | `flag` | `False` | Fail loudly if the managed tsgo binary is not already cached. |

#### `vtb js test`

Run JavaScript and TypeScript tests via native QuickJS, Bun, or Node.

```bash
vtb js test [OPTIONS] [PATHS]...
```

| Argument | Type | Required | Default |
| --- | --- | --- | --- |
| `paths` | `path` | No | - |

| Option | Type | Default | Description |
| --- | --- | --- | --- |
| `--runner` | `choice(auto | native | bun | node)` | `"auto"` | JavaScript test runner backend. |
| `-k`, `--filter` | `text` | - | Filter test cases by substring or name pattern. |
| `--bail` | `flag` | `False` | Stop execution after the first failing test. |
| `--timeout` | `integer` | `5000` | Per-test timeout in milliseconds. |
| `-v`, `--verbose` | `flag` | `False` | Display passing test details and runner output. |

#### `vtb js exec`

Execute a JavaScript tool using local ``node_modules/.bin`` or the detected package manager.

CMD is the command and arguments to run.

```bash
vtb js exec <CMD>...
```

| Argument | Type | Required | Default |
| --- | --- | --- | --- |
| `cmd` | `text` | Yes | - |

## AI & Agent Protocols

#### `vtb ai inspect`

Inspect local or remote MCP, A2A, ACP, and chat bot surfaces.

```bash
vtb ai inspect [OPTIONS]
```

| Option | Type | Default | Description |
| --- | --- | --- | --- |
| `--app` | `text` | - | Application import path in MODULE:ATTR format |
| `--app-dir` | `directory` | - | Directory added to sys.path for application discovery |
| `--url` | `text` | - | Remote MCP Streamable HTTP or A2A Agent Card URL |
| `--token` | `text` | - | Optional Bearer token for remote --url requests |
| `--timeout` | `float` | `30.0` | Request timeout in seconds |
| `--json` | `flag` | `False` | Emit inspection report as JSON |
| `--only` | `choice(mcp | a2a | acp | bots)` | - | Limit inspection to one or more surfaces (repeatable or comma-separated: mcp, a2a, acp, bots) |
| `--protocol` | `choice(auto | mcp | a2a)` | `"auto"` | Remote protocol selection for --url targets |

#### `vtb ai call`

Invoke an MCP tool on a local application (in-memory) or remote Streamable HTTP server.

```bash
vtb ai call [OPTIONS] <TOOL_NAME>
```

| Argument | Type | Required | Default |
| --- | --- | --- | --- |
| `tool_name` | `text` | Yes | - |

| Option | Type | Default | Description |
| --- | --- | --- | --- |
| `--app` | `text` | - | Application import path in MODULE:ATTR format |
| `--app-dir` | `directory` | - | Directory added to sys.path for application discovery |
| `--url` | `text` | - | Remote MCP Streamable HTTP endpoint URL |
| `--token` | `text` | - | Optional Bearer token for remote --url requests |
| `--timeout` | `float` | `30.0` | Request timeout in seconds |
| `--json` | `flag` | `False` | Emit raw MCP tool result as JSON |
| `--args` | `text` | - | JSON object of arguments passed to the tool |

#### `vtb ai send`

Send a message to a local or remote A2A agent, or prompt an ACP agent.

```bash
vtb ai send [OPTIONS] <MESSAGE>
```

| Argument | Type | Required | Default |
| --- | --- | --- | --- |
| `message` | `text` | Yes | - |

| Option | Type | Default | Description |
| --- | --- | --- | --- |
| `--app` | `text` | - | Application import path in MODULE:ATTR format |
| `--app-dir` | `directory` | - | Directory added to sys.path for application discovery |
| `--url` | `text` | - | Remote A2A http(s):// or ACP ws(s):// endpoint URL |
| `--token` | `text` | - | Optional Bearer access token for remote calls |
| `--timeout` | `float` | `30.0` | Request timeout in seconds |
| `--json` | `flag` | `False` | Emit raw JSON response |
| `--command` | `text` | - | Local ACP subprocess command string |
| `--tenant` | `text` | - | Optional A2A tenant identifier (sent via X-A2A-Tenant) |
| `--context-id` | `text` | - | Optional A2A conversation context identifier |
| `--skill-id` | `text` | - | Optional A2A skill identifier attached in message metadata |
| `--cwd` | `text` | - | Workspace directory passed to ACP session/new |

#### `vtb ai bridge`

Bridge newline-delimited JSON-RPC 2.0 stdio to a remote MCP HTTP/SSE or ACP WebSocket URL.

```bash
vtb ai bridge [OPTIONS] <URL>
```

| Argument | Type | Required | Default |
| --- | --- | --- | --- |
| `url` | `text` | Yes | - |

| Option | Type | Default | Description |
| --- | --- | --- | --- |
| `--audience` | `text` | - | Target OIDC audience URL for AsyncGcpIdTokenCache |
| `--token` | `text` | - | Bearer / OAuth2 / OIDC access token |
| `--timeout` | `float` | `30.0` | Per-request timeout in seconds |

#### `vtb ai install`

Register a local or remote MCP server into Claude, Cursor, Gemini CLI, or VS Code config.

```bash
vtb ai install [OPTIONS]
```

| Option | Type | Default | Description |
| --- | --- | --- | --- |
| `--host` | `choice(claude | cursor | gemini | vscode)` | - | **Required.** Target host application configuration format |
| `--name` | `text` | - | Server identifier key written to host configuration |
| `--app` | `text` | - | Application import path in MODULE:ATTR format |
| `--app-dir` | `directory` | - | Directory added to sys.path for application discovery |
| `--url` | `text` | - | Remote MCP Streamable HTTP endpoint URL to register |
| `--command` | `text` | - | Explicit stdio command string to register |
| `--config-path` | `file` | - | Override destination host JSON config file path |
| `--dry-run` | `flag` | `False` | Print the proposed merged JSON configuration without modifying disk |

#### `vtb ai export`

Export a Vertebra application as a turnkey external workspace bundle.

```bash
vtb ai export [OPTIONS] [APP_TARGET]
```

| Argument | Type | Required | Default |
| --- | --- | --- | --- |
| `app_target` | `text` | No | - |

| Option | Type | Default | Description |
| --- | --- | --- | --- |
| `--app` | `text` | - | Application import path in MODULE:ATTR format |
| `--app-dir` | `directory` | - | Directory added to sys.path for application discovery |
| `--target` | `choice(aistudio | skills)` | `"aistudio"` | Target external AI build platform |
| `--exclude-skill` | `text` | - | Skill name to exclude when using --target skills (repeatable). |
| `--runtime` | `choice(python | web)` | `"web"` | Target Google AI Studio Build runtime (python for Python 3.12+, web for Node 22 + React + Vite) |
| `--out` | `path` | - | **Required.** Destination directory path or .zip archive path |
| `--mocks`, `--no-mocks` | `flag` | `True` | Include deterministic JSON Schema-derived tool mock fixtures |
| `--force` | `flag` | `False` | Allow writing into an existing non-empty directory or overwriting an existing .zip archive |
| `--name` | `text` | - | Override the exported application display name |
| `--description` | `text` | - | Override the exported application description |
| `--json` | `flag` | `False` | Emit export summary as JSON |

#### `vtb ai models list`

Display the built-in embedding model catalog and local cache / SHM status.

```bash
vtb ai models list [OPTIONS]
```

| Option | Type | Default | Description |
| --- | --- | --- | --- |
| `--provider` | `choice(vertex | gemini | gemma | fastembed | static)` | - | Filter models by provider |
| `--json` | `flag` | `False` | Emit catalog as JSON |
| `--cache-dir` | `path` | - | Local model cache directory |

#### `vtb ai models pull`

Pull model artifacts from an unauthenticated mirror or cloud bucket into the local cache.

```bash
vtb ai models pull [OPTIONS] <MODEL>
```

| Argument | Type | Required | Default |
| --- | --- | --- | --- |
| `model` | `text` | Yes | - |

| Option | Type | Default | Description |
| --- | --- | --- | --- |
| `--quant` | `choice(int8 | q4 | bf16 | fp32)` | - | Target model quantization |
| `--cache-dir` | `path` | - | Local model cache directory |
| `--source` | `text` | - | Override source mirror or bucket URI |

#### `vtb ai models stage`

Stage a verified model bundle and manifest.json to a cloud bucket.

```bash
vtb ai models stage [OPTIONS] <MODEL>
```

| Argument | Type | Required | Default |
| --- | --- | --- | --- |
| `model` | `text` | Yes | - |

| Option | Type | Default | Description |
| --- | --- | --- | --- |
| `--to` | `text` | - | **Required.** Destination cloud or local store URI (gs://, s3://, file://) |
| `--quant` | `choice(int8 | q4 | bf16 | fp32)` | - | Target model quantization |
| `--cache-dir` | `path` | - | Local model cache directory |
| `--source` | `text` | - | Optional source mirror URI when not yet pulled |

#### `vtb ai models warm`

Fetch a staged model bundle, verify SHA-256 digests, and optionally warm /dev/shm.

```bash
vtb ai models warm [OPTIONS] <MODEL>
```

| Argument | Type | Required | Default |
| --- | --- | --- | --- |
| `model` | `text` | Yes | - |

| Option | Type | Default | Description |
| --- | --- | --- | --- |
| `--from` | `text` | - | Staged cloud or local store URI (defaults to VERTEBRA_MODEL_SOURCE) |
| `--shm` | `flag` | `False` | Map verified model artifacts into /dev/shm (1x RAM across workers) |
| `--cache-dir` | `path` | - | Local model cache directory |

## Background Queues

#### `vtb queues status`

Display queue counts across lifecycle states and dead-letter storage.

```bash
vtb queues status [OPTIONS]
```

| Option | Type | Default | Description |
| --- | --- | --- | --- |
| `--app` | `text` | - | Application import path in MODULE:ATTR format |
| `--app-dir` | `directory` | - | Directory added to sys.path for application discovery |
| `--queue` | `text` | - | Optional logical queue filter. |
| `--json` | `flag` | `False` | Emit queue statistics as JSON. |

#### `vtb queues list`

List queued, running, terminal, or dead-letter queue tasks.

```bash
vtb queues list [OPTIONS]
```

| Option | Type | Default | Description |
| --- | --- | --- | --- |
| `--app` | `text` | - | Application import path in MODULE:ATTR format |
| `--app-dir` | `directory` | - | Directory added to sys.path for application discovery |
| `--status` | `text` | - | Filter tasks by lifecycle status. |
| `--queue` | `text` | - | Filter tasks by logical queue name. |
| `--lane` | `text` | - | Filter tasks by execution lane (cpu, io, agent). |
| `--task-name` | `text` | - | Filter tasks by registered task name. |
| `--key` | `text` | - | Filter tasks by idempotency or uniqueness key. |
| `--limit` | `integer` | `50` | Maximum number of tasks to list. |
| `--offset` | `integer` | `0` | Pagination offset. |
| `--dlq` | `flag` | `False` | List dead-letter queue entries instead of active tasks. |
| `--json` | `flag` | `False` | Emit task listing as JSON. |

#### `vtb queues inspect`

Inspect a single task record, its result, and optional lifecycle events.

```bash
vtb queues inspect [OPTIONS] <TASK_ID>
```

| Argument | Type | Required | Default |
| --- | --- | --- | --- |
| `task_id` | `text` | Yes | - |

| Option | Type | Default | Description |
| --- | --- | --- | --- |
| `--app` | `text` | - | Application import path in MODULE:ATTR format |
| `--app-dir` | `directory` | - | Directory added to sys.path for application discovery |
| `--events` | `flag` | `False` | Include recorded lifecycle events. |
| `--json` | `flag` | `False` | Emit task details as JSON. |

#### `vtb queues cancel`

Cancel a pending, scheduled, or optionally running task.

```bash
vtb queues cancel [OPTIONS] <TASK_ID>
```

| Argument | Type | Required | Default |
| --- | --- | --- | --- |
| `task_id` | `text` | Yes | - |

| Option | Type | Default | Description |
| --- | --- | --- | --- |
| `--app` | `text` | - | Application import path in MODULE:ATTR format |
| `--app-dir` | `directory` | - | Directory added to sys.path for application discovery |
| `--include-running` | `flag` | `False` | Also signal cancellation for currently running tasks. |
| `--json` | `flag` | `False` | Emit cancellation result as JSON. |

#### `vtb queues retry`

Retry a failed, cancelled, or expired task, or replay a dead-letter entry with --dlq.

```bash
vtb queues retry [OPTIONS] <TASK_ID>
```

| Argument | Type | Required | Default |
| --- | --- | --- | --- |
| `task_id` | `text` | Yes | - |

| Option | Type | Default | Description |
| --- | --- | --- | --- |
| `--app` | `text` | - | Application import path in MODULE:ATTR format |
| `--app-dir` | `directory` | - | Directory added to sys.path for application discovery |
| `--dlq` | `flag` | `False` | Replay a dead-letter entry by DLQ ID instead of retrying an active task. |
| `--json` | `flag` | `False` | Emit re-enqueued envelope as JSON. |

#### `vtb queues purge`

Purge terminal task records from queue storage.

```bash
vtb queues purge [OPTIONS]
```

| Option | Type | Default | Description |
| --- | --- | --- | --- |
| `--app` | `text` | - | Application import path in MODULE:ATTR format |
| `--app-dir` | `directory` | - | Directory added to sys.path for application discovery |
| `--older-than` | `float` | - | Purge terminal tasks older than this many seconds. |
| `--limit` | `integer` | - | Maximum number of terminal tasks to purge. |
| `--json` | `flag` | `False` | Emit purge count as JSON. |
