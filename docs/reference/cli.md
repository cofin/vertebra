# CLI Reference

```python
from vertebra.cli import cli
```

Command-line interface (`vtb`) for running Vertebra applications, hot-reload development, frontend asset and TypeScript client generation, standalone PyApp binary builds, MCP stdio-to-HTTP bridges, and background task queue workers. See the [CLI Guide](../getting-started/cli.md) for interactive usage examples.

## Global Usage

```bash
vtb [OPTIONS] COMMAND [ARGS]...
```

Vertebra: High-performance polyglot application backbone.

Python-first architecture with Rust IPC primitives.

| Option | Type | Default | Description |
| --- | --- | --- | --- |
| `--app` | `text` | - | Application import path in MODULE:ATTR format |
| `--app-dir` | `directory` | - | Directory added to sys.path for application discovery |
| `--version` | `flag` | `False` | Show the version and exit. |

## Application Lifecycle & Packaging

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
| `--host` | `text` | `"127.0.0.1"` | Host to bind to |
| `--port` | `integer` | `8000` | Port to bind to |
| `--stream-queue-depth` | `integer` | - | Bounded per-stream response frame queue depth (minimum 1, default 64) |
| `--log-level` | `choice(trace | debug | info | warn | warning | error | critical)` | - | Log level (default: info) |
| `--log-format` | `choice(auto | plain | json | rich)` | - | Log output format (auto, plain, json, or rich) |
| `--access-log`, `--no-access-log` | `flag` | - | Enable or disable HTTP access logs |
| `--access-log-format` | `text` | - | HTTP access log format |
| `--asgi` | `flag` | `False` | Run in ASGI mode (disable native pipeline) |
| `--interface` | `choice(auto | asgi | rsgi | wsgi)` | `"auto"` | Gateway protocol interface (auto, asgi, rsgi, or wsgi) |
| `--loop` | `choice(auto | uvloop | winloop | rloop | zuvloop | asyncio)` | `"auto"` | Event loop backend (auto, uvloop, winloop, rloop, zuvloop, or asyncio) |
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
| `--tls-profile` | `choice(compatible | strict)` | `"compatible"` | TLS profile for HTTPS: compatible (TLS 1.2 and 1.3) or strict (TLS 1.3 with X25519MLKEM768 or SECP384R1 key exchange) |
| `--worker-only` | `flag` | `False` | Run background worker lanes with health probes only |
| `--health-host` | `text` | - | Host for the --worker-only health probe (default: --host) |
| `--health-port` | `integer range` | - | Port for the --worker-only health probe (default: --port) |
| `--oneshot-job` | `text` | - | Execute a single registered job inside the app lifespan and exit |
| `--payload` | `text` | - | Optional JSON payload passed to --oneshot-job |
| `--stdio` | `flag` | `False` | Serve the app's agent protocol (ACP or MCP) over standard input/output |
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
| `--host` | `text` | `"127.0.0.1"` | Host to bind to |
| `--port` | `integer` | `8000` | Port to bind to |
| `--stream-queue-depth` | `integer` | - | Bounded per-stream response frame queue depth (minimum 1, default 64) |
| `--log-level` | `choice(trace | debug | info | warn | warning | error | critical)` | - | Log level (default: info) |
| `--log-format` | `choice(auto | plain | json | rich)` | - | Log output format (auto, plain, json, or rich) |
| `--access-log`, `--no-access-log` | `flag` | - | Enable or disable HTTP access logs |
| `--access-log-format` | `text` | - | HTTP access log format |
| `--asgi` | `flag` | `False` | Run in ASGI mode (disable native pipeline) |
| `--interface` | `choice(auto | asgi | rsgi | wsgi)` | `"auto"` | Gateway protocol interface (auto, asgi, rsgi, or wsgi) |
| `--loop` | `choice(auto | uvloop | winloop | rloop | zuvloop | asyncio)` | `"auto"` | Event loop backend (auto, uvloop, winloop, rloop, zuvloop, or asyncio) |
| `--with-workers`, `--no-workers` | `flag` | - | Co-locate background WorkerRunner lanes inside the server process |
| `--queues` | `text` | - | Comma-separated queue lane names for co-located workers (e.g. default,embeddings) |
| `--lane-concurrency` | `text` | - | Comma-separated lane=limit assignments (e.g. default=4,embeddings=1) |
| `--no-reload` | `flag` | `False` | Disable file watching and auto-reload |
| `--no-banner` | `flag` | `False` | Suppress startup banner |
| `--no-tui` | `flag` | `False` | Disable interactive TUI dashboard |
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
| `--template` | `text` | `"default"` | Project template: default, web |

#### `vtb build`

Build Vertebra application assets, standalone distributions, or onefile binaries.

```bash
vtb build [OPTIONS]
```

| Option | Type | Default | Description |
| --- | --- | --- | --- |
| `--target` | `text` | `"frontend"` | Build target: frontend, backend, all, or platform triple (e.g. linux-x86_64, darwin-aarch64) |
| `--profile` | `text` | `"release"` | Build profile: debug, release |
| `--standalone` | `flag` | `False` | Assemble a relocatable standalone distribution directory |
| `--onefile` | `flag` | `False` | Package application into a self-extracting single-file executable |
| `--tauri-sidecar` | `flag` | `False` | Emit a native Tauri binary. Requires --standalone --onefile. |
| `--runtime-archive` | `file` | - | Local target Python archive for the native Tauri sidecar. |
| `--runtime-sha256` | `text` | - | Pinned SHA-256 checksum of --runtime-archive. |
| `--wheelhouse` | `directory` | - | Local directory of offline wheels for the native Tauri sidecar. |
| `--requirements-lock` | `file` | - | Requirements lock with exact versions and SHA-256 wheel hashes. |
| `--server-sha256` | `text` | - | Pinned SHA-256 checksum of --server-binary for the native Tauri sidecar. |
| `--server-binary` | `file` | - | Compiled vertebra-server executable to bundle under bin/ in the staged distribution |
| `--entrypoint` | `text` | `"app:app"` | Application entrypoint module:attribute (default: app:app) |
| `--python-version` | `text` | `"3.12"` | Target Python runtime version (3.12, 3.13, 3.14, 3.14t, 3.15, 3.15t) |
| `--output` | `path` | - | Output directory for --standalone or --tauri-sidecar, or binary path for ordinary --onefile |
| `--project-dir` | `directory` | - | Project directory containing pyproject.toml and any frontend workspace |
| `--include-agent-skills` | `flag` | `False` | Stage .agents/skills into the standalone bundle (application repositories only) |
| `--compression` | `choice(zlib | zstd)` | - | Compression for --onefile payloads (default: zstd with --tauri-sidecar, zlib otherwise) |
| `--entry-kind` | `choice(auto | server | command)` | - | Tauri sidecar entry kind (default: auto, resolved by importing the entry once at build time). |

#### `vtb doctor`

Run frontend, build, lockfile, Tauri, and SSR configuration diagnostics.

```bash
vtb doctor [OPTIONS]
```

| Option | Type | Default | Description |
| --- | --- | --- | --- |
| `--project-dir` | `directory` | - | Project directory to inspect (defaults to the current working directory). |
| `--json` | `flag` | `False` | Emit the diagnostic report as JSON. |

#### `vtb convert litestar`

Convert Litestar source files or directories to native Vertebra code.

```bash
vtb convert litestar [OPTIONS] <PATH>
```

| Argument | Type | Required | Default |
| --- | --- | --- | --- |
| `path` | `path` | Yes | - |

| Option | Type | Default | Description |
| --- | --- | --- | --- |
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

#### `vtb js build`

Build frontend assets or export a static or Tauri SPA for production.

```bash
vtb js build [OPTIONS]
```

| Option | Type | Default | Description |
| --- | --- | --- | --- |
| `--target` | `choice(assets | static | tauri)` | `"assets"` | Build assets, export a static SPA, or export a Tauri SPA. |
| `--entry` | `text` | - | Select a configured frontend entry for the static or Tauri SPA. |
| `--api-base-url` | `text` | - | Set the static or Tauri SPA API endpoint. |
| `--asset-base-url` | `text` | - | Set the static SPA asset base path (defaults to ./). |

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

## Agent MCP & Background Workers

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

List application routes sorted by path, method, and name.

```bash
vtb routes [OPTIONS]
```

| Option | Type | Default | Description |
| --- | --- | --- | --- |
| `--app` | `text` | - | Application import path in MODULE:ATTR format |
| `--app-dir` | `directory` | - | Directory added to sys.path for application discovery |
| `--method` | `text` | - | Filter routes by HTTP/WebSocket method (case-insensitive). |
| `--tag` | `text` | - | Filter routes by tag (case-insensitive). |
| `--format` | `choice(table | tree | json)` | - | Output format: table, tree, or json (defaults to table). |
| `--json` | `flag` | `False` | Alias for --format json. |

#### `vtb schema`

Export the application OpenAPI or AsyncAPI specification.

```bash
vtb schema [OPTIONS]
```

| Option | Type | Default | Description |
| --- | --- | --- | --- |
| `--app` | `text` | - | Application import path in MODULE:ATTR format |
| `--app-dir` | `directory` | - | Directory added to sys.path for application discovery |
| `--type` | `choice(openapi | asyncapi)` | `"openapi"` | Specification type to emit. |
| `--format` | `choice(json | yaml)` | `"json"` | Serialization format for the emitted specification. |
| `--output` | `file` | - | Write the rendered specification to a UTF-8 file instead of stdout. |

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

#### `vtb ai mcp list-tools`

List MCP tools registered on the discovered application.

```bash
vtb ai mcp list-tools [OPTIONS]
```

| Option | Type | Default | Description |
| --- | --- | --- | --- |
| `--app` | `text` | - | Application import path in MODULE:ATTR format |
| `--app-dir` | `directory` | - | Directory added to sys.path for application discovery |
| `--json` | `flag` | `False` | Emit tool descriptors as JSON |

#### `vtb ai mcp list-resources`

List MCP resources registered on the discovered application.

```bash
vtb ai mcp list-resources [OPTIONS]
```

| Option | Type | Default | Description |
| --- | --- | --- | --- |
| `--app` | `text` | - | Application import path in MODULE:ATTR format |
| `--app-dir` | `directory` | - | Directory added to sys.path for application discovery |
| `--json` | `flag` | `False` | Emit resource descriptors as JSON |

#### `vtb ai mcp list-skills`

List MCP skill packages registered on the discovered application.

```bash
vtb ai mcp list-skills [OPTIONS]
```

| Option | Type | Default | Description |
| --- | --- | --- | --- |
| `--app` | `text` | - | Application import path in MODULE:ATTR format |
| `--app-dir` | `directory` | - | Directory added to sys.path for application discovery |
| `--json` | `flag` | `False` | Emit skill descriptors as JSON |

#### `vtb ai mcp export-tool-spec`

Export registered MCP tool specifications as JSON.

```bash
vtb ai mcp export-tool-spec [OPTIONS]
```

| Option | Type | Default | Description |
| --- | --- | --- | --- |
| `--app` | `text` | - | Application import path in MODULE:ATTR format |
| `--app-dir` | `directory` | - | Directory added to sys.path for application discovery |
| `--compact` | `flag` | `False` | Emit compact single-line JSON output |
| `--strict-bounds` | `flag` | `False` | Fail when any tool or nested JSON Schema description exceeds default character limits |
| `--output` | `file` | - | Write exported specification to a file instead of stdout |

#### `vtb ai mcp validate`

Validate MCP deployment readiness (OAuth RFC 9728, schemas, bounds, annotations, and UI links).

```bash
vtb ai mcp validate [OPTIONS]
```

| Option | Type | Default | Description |
| --- | --- | --- | --- |
| `--app` | `text` | - | Application import path in MODULE:ATTR format |
| `--app-dir` | `directory` | - | Directory added to sys.path for application discovery |
| `--json` | `flag` | `False` | Emit readiness report as JSON |
| `--strict` | `flag` | `False` | Treat readiness warnings as validation failures |

#### `vtb ai mcp inspect`

Inspect a local MCP app (in-memory) or remote MCP server URL for capabilities, tools, resources, and prompts.

```bash
vtb ai mcp inspect [OPTIONS]
```

| Option | Type | Default | Description |
| --- | --- | --- | --- |
| `--app` | `text` | - | Application import path in MODULE:ATTR format |
| `--app-dir` | `directory` | - | Directory added to sys.path for application discovery |
| `--url` | `text` | - | Remote MCP Streamable HTTP endpoint URL |
| `--token` | `text` | - | Optional Bearer token for remote --url requests |
| `--timeout` | `float` | `30.0` | Request timeout in seconds |
| `--json` | `flag` | `False` | Emit inspection report as JSON |

#### `vtb ai mcp call`

Invoke an MCP tool on a local application (in-memory) or remote Streamable HTTP server.

```bash
vtb ai mcp call [OPTIONS] <TOOL_NAME>
```

| Argument | Type | Required | Default |
| --- | --- | --- | --- |
| `tool_name` | `text` | Yes | - |

| Option | Type | Default | Description |
| --- | --- | --- | --- |
| `--app` | `text` | - | Application import path in MODULE:ATTR format |
| `--app-dir` | `directory` | - | Directory added to sys.path for application discovery |
| `--url` | `text` | - | Remote MCP Streamable HTTP endpoint URL |
| `--args` | `text` | - | JSON object of arguments passed to the tool |
| `--token` | `text` | - | Optional Bearer token for remote --url requests |
| `--timeout` | `float` | `30.0` | Request timeout in seconds |
| `--json` | `flag` | `False` | Emit raw MCP tool result as JSON |

#### `vtb ai mcp install`

Register a local or remote MCP server into Claude, Cursor, Gemini CLI, or VS Code config.

```bash
vtb ai mcp install [OPTIONS]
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

#### `vtb ai a2a card`

Inspect an A2A 1.0 Agent Card from a local application or remote URL.

```bash
vtb ai a2a card [OPTIONS]
```

| Option | Type | Default | Description |
| --- | --- | --- | --- |
| `--app` | `text` | - | Application import path in MODULE:ATTR format |
| `--app-dir` | `directory` | - | Directory added to sys.path for application discovery |
| `--url` | `text` | - | Remote A2A server base URL or direct Agent Card JSON URL |
| `--json` | `flag` | `False` | Emit raw Agent Card JSON |
| `--timeout` | `float` | `30.0` | HTTP request timeout in seconds for --url |

#### `vtb ai a2a send`

Send a text message to a local or remote A2A 1.0 agent via SendMessage.

```bash
vtb ai a2a send [OPTIONS] <MESSAGE>
```

| Argument | Type | Required | Default |
| --- | --- | --- | --- |
| `message` | `text` | Yes | - |

| Option | Type | Default | Description |
| --- | --- | --- | --- |
| `--app` | `text` | - | Application import path in MODULE:ATTR format |
| `--app-dir` | `directory` | - | Directory added to sys.path for application discovery |
| `--url` | `text` | - | Remote A2A 1.0 JSON-RPC endpoint URL |
| `--tenant` | `text` | - | Optional A2A tenant identifier (sent via X-A2A-Tenant) |
| `--token` | `text` | - | Optional Bearer access token for remote calls |
| `--context-id` | `text` | - | Optional conversation context identifier |
| `--skill-id` | `text` | - | Optional skill identifier attached in message metadata |
| `--json` | `flag` | `False` | Emit raw JSON response |
| `--timeout` | `float` | `30.0` | HTTP request timeout in seconds for --url |

#### `vtb ai acp connect`

Connect to a local subprocess command or remote ws(s):// ACP endpoint and run one prompt.

```bash
vtb ai acp connect [OPTIONS] <TARGET>
```

| Argument | Type | Required | Default |
| --- | --- | --- | --- |
| `target` | `text` | Yes | - |

| Option | Type | Default | Description |
| --- | --- | --- | --- |
| `--prompt` | `text` | - | **Required.** Prompt text to send to the ACP agent |
| `--cwd` | `directory` | `"."` | Workspace directory passed to session/new |
| `--token` | `text` | - | Optional Bearer token for ws:// or wss:// targets |
| `--timeout` | `float` | `300.0` | Per-request timeout in seconds |
| `--json` | `flag` | `False` | Emit streamed updates and final result as JSON |

#### `vtb ai bot inspect`

Inspect configured Slack, Discord, and Google Chat bot adapters on the application.

```bash
vtb ai bot inspect [OPTIONS]
```

| Option | Type | Default | Description |
| --- | --- | --- | --- |
| `--app` | `text` | - | Application import path in MODULE:ATTR format |
| `--app-dir` | `directory` | - | Directory added to sys.path for application discovery |
| `--json` | `flag` | `False` | Emit configured bot adapters as JSON |

#### `vtb ai bot verify`

Verify configured chat bot credentials, signing keys, and webhook handling.

```bash
vtb ai bot verify [OPTIONS]
```

| Option | Type | Default | Description |
| --- | --- | --- | --- |
| `--app` | `text` | - | Application import path in MODULE:ATTR format |
| `--app-dir` | `directory` | - | Directory added to sys.path for application discovery |
| `--platform` | `choice(slack | discord | gchat)` | - | Verify only adapters matching the specified chat platform |
| `--dry-run` | `flag` | `False` | Run an in-process webhook verification check against each adapter |
| `--json` | `flag` | `False` | Emit verification results as JSON |

#### `vtb ai bot dev`

Start local Socket Mode or Gateway development loops for configured chat bots.

```bash
vtb ai bot dev [OPTIONS]
```

| Option | Type | Default | Description |
| --- | --- | --- | --- |
| `--app` | `text` | - | Application import path in MODULE:ATTR format |
| `--app-dir` | `directory` | - | Directory added to sys.path for application discovery |
| `--platform` | `choice(slack | discord)` | - | Run local dev loop only for the specified chat platform |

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
| `--token` | `text` | - | Bearer / OAuth2 / OIDC access token |
| `--audience` | `text` | - | Target OIDC audience URL for AsyncGcpIdTokenCache |
| `--timeout` | `float` | `30.0` | Per-request timeout in seconds |

#### `vtb ai export aistudio`

Export a Vertebra application as a Google AI Studio Build directory or .zip bundle.

```bash
vtb ai export aistudio [OPTIONS] [APP_TARGET]
```

| Argument | Type | Required | Default |
| --- | --- | --- | --- |
| `app_target` | `text` | No | - |

| Option | Type | Default | Description |
| --- | --- | --- | --- |
| `--app` | `text` | - | Application import path in MODULE:ATTR format |
| `--app-dir` | `directory` | - | Directory added to sys.path for application discovery |
| `--runtime` | `choice(python | web)` | `"web"` | Target Google AI Studio Build runtime (python for Python 3.12+, web for Node 22 + React + Vite) |
| `--out` | `path` | - | **Required.** Destination directory path or .zip archive path |
| `--mocks`, `--no-mocks` | `flag` | `True` | Include deterministic JSON Schema-derived tool mock fixtures |
| `--force` | `flag` | `False` | Allow writing into an existing non-empty directory or overwriting an existing .zip archive |
| `--name` | `text` | - | Override the exported application display name |
| `--description` | `text` | - | Override the exported application description |
| `--json` | `flag` | `False` | Emit export summary as JSON |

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

List queued, running, and terminal tasks with optional filtering.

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

Retry a dead-lettered, failed, cancelled, or expired task.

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
| `--json` | `flag` | `False` | Emit re-enqueued envelope as JSON. |

#### `vtb queues dlq`

List dead-letter queue entries.

```bash
vtb queues dlq [OPTIONS]
```

| Option | Type | Default | Description |
| --- | --- | --- | --- |
| `--app` | `text` | - | Application import path in MODULE:ATTR format |
| `--app-dir` | `directory` | - | Directory added to sys.path for application discovery |
| `--limit` | `integer` | `100` | Maximum dead-letter entries to list. |
| `--json` | `flag` | `False` | Emit dead-letter entries as JSON. |

#### `vtb queues replay-dlq`

Replay a dead-letter queue entry back onto its active lane.

```bash
vtb queues replay-dlq [OPTIONS] <DLQ_ID>
```

| Argument | Type | Required | Default |
| --- | --- | --- | --- |
| `dlq_id` | `text` | Yes | - |

| Option | Type | Default | Description |
| --- | --- | --- | --- |
| `--app` | `text` | - | Application import path in MODULE:ATTR format |
| `--app-dir` | `directory` | - | Directory added to sys.path for application discovery |
| `--json` | `flag` | `False` | Emit replayed envelope as JSON. |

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

#### `vtb security routes`

Display the compiled security posture of every registered application route.

```bash
vtb security routes [OPTIONS]
```

| Option | Type | Default | Description |
| --- | --- | --- | --- |
| `--app` | `text` | - | Application import path in MODULE:ATTR format |
| `--app-dir` | `directory` | - | Directory added to sys.path for application discovery |
| `--json` | `flag` | `False` | Emit route security posture as JSON. |

#### `vtb flask routes`

List URL routes registered on the resolved Flask application.

```bash
vtb flask routes [OPTIONS]
```

| Option | Type | Default | Description |
| --- | --- | --- | --- |
| `--app` | `text` | - | Application import path in MODULE:ATTR format |
| `--app-dir` | `directory` | - | Directory added to sys.path for application discovery |
| `--method` | `text` | - | Filter routes by HTTP/WebSocket method (case-insensitive). |
| `--format` | `choice(table | tree | json)` | - | Output format: table, tree, or json (defaults to table). |
| `--json` | `flag` | `False` | Alias for --format json. |

#### `vtb flask shell`

Start an interactive Python shell inside the Flask application context.

```bash
vtb flask shell [OPTIONS]
```

| Option | Type | Default | Description |
| --- | --- | --- | --- |
| `--app` | `text` | - | Application import path in MODULE:ATTR format |
| `--app-dir` | `directory` | - | Directory added to sys.path for application discovery |

#### `vtb flask run`

Run the resolved Flask application on the Vertebra server.

```bash
vtb flask run [OPTIONS] [APP]
```

| Argument | Type | Required | Default |
| --- | --- | --- | --- |
| `app` | `text` | No | - |

| Option | Type | Default | Description |
| --- | --- | --- | --- |
| `--app` | `text` | - | Application import path in MODULE:ATTR format |
| `--app-dir` | `directory` | - | Directory added to sys.path for application discovery |
| `-H`, `--host` | `text` | `"127.0.0.1"` | Host to bind to. |
| `-p`, `--port` | `integer` | `8000` | Port to bind to. |
| `-W`, `--workers` | `integer` | - | Number of worker processes. |
| `--no-banner` | `flag` | `False` | Disable startup banner. |
