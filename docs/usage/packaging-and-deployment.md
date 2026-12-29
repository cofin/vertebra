# Packaging & Deployment

Deploy Vertebra applications as standard Python packages (`vtb run`), containers with automatic cgroup sizing, or self-contained standalone and single-file binaries.

## Standalone & Single-File Binaries

Install the optional `pack` extra to enable `vacpack`-backed single-file executables and reproducible runtime archives:

=== "uv"

    ```bash
    uv add 'vertebra-server[pack]'
    ```

=== "pip"

    ```bash
    pip install 'vertebra-server[pack]'
    ```

=== "pdm"

    ```bash
    pdm add 'vertebra-server[pack]'
    ```

=== "poetry"

    ```bash
    poetry add 'vertebra-server[pack]'
    ```

Build a relocatable directory (`--standalone`), a `VACPCK01` single-file executable (`--onefile`), or a reproducible `.tar.gz` or `.tar.zst` runtime archive (`--archive`). Pass `--target` more than once to emit separate executables for multiple platforms in one command, sharing `--cache-dir`:

```bash
vtb build --onefile
vtb build --onefile --target linux-x64 --target darwin-arm64 --output dist
vtb build --onefile --target darwin-universal --entry-kind server --output dist/myapp-universal-apple-darwin
vtb build --onefile --runtime bun --assets-cmd "bun run build" --assets-mount dist:static
vtb build --standalone --onefile --archive dist/app-runtime.tar.gz
vtb build --onefile --compression zstd --compression-level 3 --python-size minimal --archive dist/app-runtime.tar.zst
```

`vtb build --onefile` uses `vacpack` (`>=0.3.0`) programmatically with Vertebra's registered `vacpack.plugins` entry point (`PackagingPlugin`) to stage application sources, relocate macOS `libpython` linkage for `vertebra-server`, and embed a static native Go launcher stub across the 8 single-architecture targets (`linux-x64`, `linux-arm64`, `linux-x64-musl`, `linux-arm64-musl`, `darwin-x64`, `darwin-arm64`, `windows-x64`, `windows-arm64`) plus macOS universal FAT Mach-O (`darwin-universal` / `macos-universal`, assembled without `lipo`). Platform wheels bundle the host launcher; prefetch launchers, Python runtimes, and companion runtimes for offline or cross-target builds with `vtb build --prefetch` or `OnefileBuilder.download(...)` (passing `darwin-universal` expands automatically to `darwin-arm64` and `darwin-x64`).

Common packaging flags:

- `--target <triple>` (repeatable for `--onefile`, `--tauri-sidecar`, and `--prefetch`): select one or more platform targets. Multi-target builds cannot be combined with `--standalone`, `--runtime-archive`, `--server-binary`, `--archive`, or a file `--output` (or `custom_launcher` in `OnefileConfig`). Universal macOS (`darwin-universal` / `macos-universal`) builds from a project directory only, requires an explicit `--entry-kind` (`server` or `command`), and cannot be combined with `--standalone`, `--archive`, `--runtime-archive`, `--server-binary`, or a custom launcher.
- `--entry-kind auto|server|command`: control how a onefile executable or Tauri sidecar starts. The default (`auto`) imports the entrypoint once on the build host to classify it: a zero-argument callable or an object with a zero-argument `run` method runs as a command, and anything else is served by `vertebra-server`. Pass `server` or `command` to skip the build-host import when importing has side effects or when cross-compiling.
- `--runtime <name>` (repeatable): bundle or prefetch a pinned companion runtime such as `bun` (all 8 targets) or `node` (Node 26 Active LTS `26.15.1` across 7 targets including `linux-x64-musl`; `linux-arm64-musl` has no upstream Node.js tarball). The launcher prepends the bundled runtime's `bin` directory to `PATH`, so `shutil.which("bun")` and `shutil.which("node")` resolve it inside `runtimes/`.
- `--runtime-path <NAME=PATH>` (repeatable): bundle a local companion runtime archive, binary, or directory.
- `--assets-cmd <cmd>` and `--assets-mount <SRC:DEST>` (repeatable): run build-time asset commands (defaulting to the project directory as `cwd`) and copy built files or directories into the bundle root.
- `--prefetch`: download Python runtimes, companion runtimes, and launchers for the selected targets into `--cache-dir` without building an executable.
- `--compression gzip|zstd` and `--compression-level <int>`: select payload and archive compression (`gzip`: `1`-`9`, `zstd`: `1`-`19`).
- `--python-size full|standard|minimal`: select the Python runtime footprint for onefile bundles. `PackagingPlugin` verifies the linked `libpython` shared library (Linux and macOS) or `python3XX.dll` (Windows) remains present when staging `vertebra-server`.
- `--min-macos <major.minor>`: set the minimum macOS deployment target version for Mach-O compatibility checks (for example `13.0`).
- `--lockfile <path>` and `--no-lock`: select an explicit `uv.lock` or `pylock.toml` lockfile, or disable automatic lockfile discovery.
- `--extra <name>`, `--all-extras`, and `--group <name>`: include optional project dependency extras (repeatable), all extras, or PEP 735 dependency groups (repeatable).
- `--cache-dir <dir>`: select the cache directory for downloaded Python runtimes, companion runtimes, and `vacpack` launchers (created automatically when missing).
- `--offline`, `--no-pypi`, and `--wheels-dir <dir>` (repeatable): disable network access or PyPI index lookups when staging from `--runtime-archive`, `--wheels-dir`, and `--requirements-lock`.
- `--sign-mode auto|adhoc|sign|none` and `--sign-identity <id>`: control native code signing (macOS `codesign` ad-hoc by default, or an explicit signing identity).
- `--compile-bytecode none|checked-hash|unchecked-hash`: precompile deterministic `.pyc` files into the bundle.
- `--skip-compat-check`: bypass ELF, Mach-O, and PE binary compatibility verification when needed.
- `--include-agent-skills`: bundle `.agents/skills` inside the output (`AGENTS.md` and `CLAUDE.md` are excluded, and `VERTEBRA_APP_ROOT` is set at launch).

When cross-building macOS executables from Linux or Windows, `otool` and `install_name_tool` are unavailable on the host. `vertebra-server` wheels built with `tools/scripts/build_server_binary.py` carry `@loader_path/../python/lib` in `LC_RPATH` so `@rpath/libpython*.dylib` resolves without host relocation; older binaries need relocation on macOS before Hardened Runtime signing because `dyld` strips `DYLD_LIBRARY_PATH`.

Projects may also declare `[tool.vacpack]` settings in `pyproject.toml` (such as extra assets, environment variables, compression, lockfile, or target overrides). Omitted CLI flags preserve `[tool.vacpack]` settings, while explicit CLI flags override them.

Drive standalone and single-file builds programmatically from Python:

```python
from pathlib import Path
from vertebra.build import BuildConfig
from vertebra.build.packaging import (
    BuildTarget,
    OnefileBuilder,
    OnefileConfig,
    PackagingPlugin,
    StandaloneBuilder,
)

config = BuildConfig.load(Path("."))
target = BuildTarget.detect_host()

# 1. Relocatable standalone directory (no vacpack required)
standalone = StandaloneBuilder(
    project_dir=Path("."),
    target=target,
    entrypoint=config.app or "app:app",
)
dist_dir = standalone.build(Path("dist/standalone"))

# 2. Single-file VACPCK01 executable via programmatic vacpack
onefile_cfg = OnefileConfig(
    project_dir=Path("."),
    target=target,
    entrypoint=config.app or "app:app",
    compile_bytecode="checked-hash",
    sign_mode="auto",
)
result = OnefileBuilder.from_config(onefile_cfg).pack(Path("dist/myapp"))
```

Prefetch Python runtimes, companion runtimes, and native launchers for offline or cross-target builds into a local cache before running `vtb build --onefile --offline --cache-dir .cache/vacpack`:

```bash
vtb build --prefetch --target linux-x86_64 --target darwin-aarch64 \
  --python-version 3.12 --python-size minimal --runtime bun --cache-dir .cache/vacpack
```

```python
from pathlib import Path
from vertebra.build.packaging import OnefileBuilder

OnefileBuilder.download(
    ["linux-x86_64", "darwin-aarch64"],
    python_version="3.12",
    python_size="minimal",
    cache_dir=Path(".cache/vacpack"),
    runtimes=("bun",),
)
```

### Bundling WASM guests and macOS JIT entitlements

Compiled WASI `.wasm` modules are architecture-independent and run across the 6 glibc, macOS, and Windows onefile targets (plus macOS universal) where `wasmtime` ships wheels under `WASMPluginHost`. Because default staging excludes `dist/` and `build/`, mount compiled `.wasm` files explicitly (or keep them inside `app/`) and derive absolute `WASMSandboxPolicy.allowed_preopen_dirs` entries from `VERTEBRA_APP_ROOT` at runtime:

```bash
vtb build --onefile --assets-mount target/wasm32-wasip2/release/plugin.wasm:plugins/plugin.wasm
```

`wasmtime` is optional, provides wheels for Linux, macOS, and Windows `x64` and `arm64` (not `musllinux`), and may re-enable the GIL on free-threaded Python if it lacks `Py_MOD_GIL_NOT_USED`.

On macOS, `--sign-mode sign` enables Hardened Runtime (`--options=runtime`). Because `bun`, `node`, and `wasmtime` allocate JIT executable memory, `vacpack` emits a warning when `--sign-mode sign` runs without an entitlements plist while any of them is staged. Configure an entitlements plist in `[tool.vacpack.sign]` with `com.apple.security.cs.allow-jit` (and `com.apple.security.cs.disable-library-validation` if inner `.dylib` libraries are not signed with your Team ID without `sign_inner_macho = true`):

```xml
<?xml version="1.0" encoding="UTF-8"?>
<!DOCTYPE plist PUBLIC "-//Apple//DTD PLIST 1.0//EN" "http://www.apple.com/DTDs/PropertyList-1.0.dtd">
<plist version="1.0">
<dict>
    <key>com.apple.security.cs.allow-jit</key>
    <true/>
</dict>
</plist>
```

`PackagingPlugin` is also registered under `[project.entry-points."vacpack.plugins"]` as `vertebra`, so direct `vacpack` workflows discover it automatically.

## TypeScript, Zod, Valibot, OpenAPI & Protobuf Codegen

Generate TypeScript route types and validation schemas from your Python routes and `msgspec.Struct` models:

```bash
vtb js generate-types
```

By default the command writes `types.d.ts`, `routes.ts`, `manifest.json`, and `schemas.zod.ts` to `.vertebra/generated` (or `--output`). Select schema targets in `[tool.vertebra]` with `codegen_targets` (or `codegen-targets`), or override them per run with repeatable `--target` (`-t`) flags:

```toml
[tool.vertebra]
app = "myapp:app"
codegen = true
codegen_output = "frontend/src/generated"
codegen_targets = ["zod", "valibot", "openapi", "protobuf"]
```

```bash
vtb js generate-types --target valibot
vtb js generate-types -t zod -t valibot -t openapi -t protobuf
```

| Target | Output File | Notes |
| --- | --- | --- |
| `zod` (default) | `schemas.zod.ts` | Zod 4 API (`z.int()`, `z.uuid()`, `z.iso.datetime()`, two-argument `z.record()`, `z.enum()`). Requires `zod` 4 or later. |
| `valibot` | `schemas.valibot.ts` | Valibot v1 tree-shakeable API (`v.integer()`, `v.uuid()`, `v.isoDate()`, aware and naive ISO datetime/time/duration validators, `v.picklist()`, `v.record()`). Requires `valibot` 1 or later. |
| `openapi` | `openapi.json` | OpenAPI 3.1.0 document with `integer` and scalar string formats. |
| `protobuf` | `service.proto` | Protobuf v3 message and RPC service definitions. |

Set `codegen_targets = []` to emit only `types.d.ts`, `routes.ts`, and `manifest.json` without schema validators. UUIDs, dates, datetimes, times, durations, and enums validate the strings msgspec encodes, and handler parameters with defaults are emitted as optional.

`BuildOrchestrator` and `CodegenPlugin.emit_all` share the same emission path. From Python, call `CodegenConfig.load(project_dir)` to read `[tool.vertebra]` settings or construct `CodegenConfig` directly (which also supports `procedures.client.ts` via `enable_procedures=True`).

## Release Wheels & Shared Python

Release wheels for `vertebra-server` on Linux (`x86_64`, `aarch64`) and macOS (`arm64`, `x86_64`) include the pre-compiled `vertebra-server` binary. Running it requires a Python installation built with a shared `libpython` (such as `uv python install`), unless you override the binary path with `VERTEBRA_SERVER_BINARY`.

## Container Deployment & Process Supervision

When running inside Docker, Kubernetes, or Cloud Run:

1. **CPU limits**: Reads container cgroup quotas automatically so `VERTEBRA_THREADS` matches the container's CPU limit.
2. **Shared memory**: Uses anonymous memory descriptors (or `/dev/shm` when available), so `--topology shm` works on read-only container filesystems.
3. **Process supervision**: With `--workers > 1`, the supervisor monitors worker processes, coordinates graceful `SIGTERM` drains, and restarts crashed workers.
4. **Google Cloud TLS certificates**: Spanner Data and BigQuery Storage gRPC clients trust both system roots and bundled roots. Spanner admin DDL runs over REST using the OS certificate store, so minimal container images running Spanner DDL must include a CA bundle such as `ca-certificates`. Standard proxy variables (`HTTPS_PROXY`, `HTTP_PROXY`, `ALL_PROXY`, `NO_PROXY`) apply to REST calls.

## Free-Threaded Python 3.15t Docker Recipe

Use a multi-stage `debian:bookworm-slim` build with `uv` to ship free-threaded Python `3.15t` (`--topology embedded`) without shipping compilers in the runtime image. Install `build-essential` and `libffi-dev` in the builder stage only when your lockfile includes sdist-only C extensions:

```dockerfile
FROM debian:bookworm-slim AS builder

COPY --from=ghcr.io/astral-sh/uv:latest /uv /usr/local/bin/uv

ENV UV_PYTHON_INSTALL_DIR=/opt/python \
    UV_COMPILE_BYTECODE=1 \
    UV_LINK_MODE=copy

RUN apt-get update && apt-get install -y --no-install-recommends \
        ca-certificates \
        build-essential \
        libffi-dev \
    && rm -rf /var/lib/apt/lists/*

RUN uv python install 3.15t

WORKDIR /app
COPY pyproject.toml uv.lock ./
RUN uv sync --frozen --no-dev --python 3.15t --no-install-project
COPY . .
RUN uv sync --frozen --no-dev --python 3.15t

FROM debian:bookworm-slim AS runtime

RUN apt-get update && apt-get install -y --no-install-recommends \
        ca-certificates \
    && rm -rf /var/lib/apt/lists/*

ENV UV_PYTHON_INSTALL_DIR=/opt/python \
    PATH="/app/.venv/bin:/opt/python/bin:$PATH" \
    PYTHON_GIL=0

WORKDIR /app
COPY --from=builder /opt/python /opt/python
COPY --from=builder /app/.venv /app/.venv
COPY --from=builder /app/pyproject.toml /app/
COPY --from=builder /app/app /app/app

EXPOSE 8000
CMD [
    "vtb", "run", "app:app",
    "--topology", "embedded",
    "--host", "0.0.0.0",
    "--port", "8000",
]
```

Verify the container keeps the GIL disabled at runtime:

```bash
docker run --rm myapp:3.15t \
    python -c "import sys; assert sys._is_gil_enabled() is False"
```

Setting `PYTHON_GIL=0` prevents CPython from re-enabling the GIL if a third-party C extension does not declare `Py_MOD_GIL_NOT_USED`. Before building containers, run `vtb build --standalone --target linux-x86_64 --python-version 3.15t`: Vertebra inspects `uv.lock` and `pylock.toml` before staging and prints an early warning (while exiting `0`, and recording `freethreaded_sdist_warnings` in `manifest.json`) for any dependency that lacks compatible pure-Python or free-threaded (`cp315t` / `abi3t`) wheels.

## WebAssembly Plugin Sandboxes

Run untrusted plugins or custom data transforms inside WASI WebAssembly sandboxes bounded by memory, fuel, and timeout limits:

```python
from vertebra.wasm import WASMModuleConfig, WASMPluginHost, WASMSandboxPolicy

host = WASMPluginHost(
    policy=WASMSandboxPolicy(
        max_memory_bytes=32 * 1024 * 1024,
        max_fuel=5_000_000,
        epoch_timeout_ms=250,
        allow_network=False,
    )
)
host.register_module(
    WASMModuleConfig(name="transform", wasm_source="plugins/transform.wasm")
)
host.register_module(
    WASMModuleConfig(
        name="formatter",
        wasm_source="plugins/formatter.wasm",
        policy=WASMSandboxPolicy(
            max_memory_bytes=8 * 1024 * 1024,
            max_fuel=1_000_000,
            epoch_timeout_ms=100,
        ),
    )
)
```

The host policy is the default and the ceiling for every module. `transform` has no policy of its own, so it runs under the host policy. `formatter` narrows it. A module policy that widens the host policy raises `ImproperConfigurationError` at registration and names each widened field: a larger `max_memory_bytes`, `max_table_elements`, `max_fuel`, or `epoch_timeout_ms`, `allow_network=True` or `allow_preopen_write=True` when the host forbids it, an `allowed_preopen_dirs` entry outside the host's directories, or an `env_vars` key the host does not set. `max_table_elements` defaults to 10,000 and must be greater than zero. `WASMPluginHost()` without a policy sets no ceiling and runs modules without a policy under `WASMSandboxPolicy()`.

`allowed_preopen_dirs` entries must be absolute paths, and `WASMSandboxPolicy` raises `ValueError` for a relative one. Registration resolves each directory, following symlinks, raises `ImproperConfigurationError` if it does not exist, and stores the resolved path, which `get_module(name).policy` reports. Before each call, the host refuses with `WASMExecutionError` if a stored directory no longer resolves to itself or has left the host directories, for example because it was replaced with a symlink. Each directory mounts inside the guest at `/preopen/{index}` using its zero-based position in `allowed_preopen_dirs`. Mounts are read-only by default (`allow_preopen_write=False`), and `allow_preopen_write=True` grants read-write access.

A guest compiled for WASI (for example, with `wasm32-wasip1`) runs under the default policy: it gets a WASI context with no environment variables, arguments, preopened directories, or network, and its writes to stdout and stderr are discarded. Each widening option adds only what it names.

`env_vars={"APP_MODE": "edge"}` gives a WASI guest exactly those environment variables and none of the host's. Keys must be non-empty and contain neither `=` nor NUL, and values must not contain NUL.

The same policy works in unit tests that register plain Python functions with `host.register_module(module, exports={...})`. A Python export is never interrupted: the timeout is checked when it returns, and an overrun raises `WASMExecutionError`. Python exports run in-process with no WASI sandbox, so registering one with an option that widens access (`allow_network=True`, `allow_preopen_write=True`, `allowed_preopen_dirs`, or `env_vars`) raises `ImproperConfigurationError` naming the option. Guest modules raise the same error when the installed wasmtime cannot enforce an option, including `max_table_elements` when `Store.set_limits` lacks `table_elements` support. Wasmtime 51 enforces `env_vars` and `allowed_preopen_dirs` but not `allow_network=True`.
