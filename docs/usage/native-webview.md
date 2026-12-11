# Native webviews

See [Passkeys and OAuth](native-webview-identity/index.md) and
[Authenticated LiveState](queues-and-realtime.md#authenticated-livestate-for-a-native-webview)
for identity and realtime connections to a remote API.

## Export the frontend

Use `vtb js build --target static` to produce `dist/index.html`, the bundled TypeScript SDK, stylesheets, lazy modules, WASM, and files from `public/`. The static build uses Bun's browser bundler with metafile support. Set `outdir` to choose another output directory.

```toml
[tool.vertebra]
entry = "src/main.ts"
asset_base_url = "./"
api_base_url = "http://127.0.0.1:39479"
```

```sh
vtb js build --target static
```

To serve the build from a `Vertebra` app, see [Serving static files and SPAs](frontend-and-ssr.md#serving-static-files-and-spas).

### Tauri target configuration and diagnostics

Use `vtb js build --target tauri` to export a Tauri-ready SPA bundle aligned
with `TauriConfig` (`src-tauri/tauri.conf.json`, `frontend_dist`,
`disable_service_worker=True`). Validate dev server origins with
`validate_tauri_dev_url`, and run `vtb doctor` to check Tauri bundle alignment,
manifest paths, and exposed metadata files before packaging:

```python
from vertebra.build.tauri import TauriConfig, validate_tauri_dev_url

tauri = TauriConfig(
    conf_path="src-tauri/tauri.conf.json",
    frontend_dist="native-dist",
    disable_service_worker=True,
)
dev_url = validate_tauri_dev_url("http://127.0.0.1:5173")
```

```sh
vtb js build --target tauri
vtb doctor
```

Set `[tool.vertebra.tauri].public_dir` to copy a desktop-specific public directory instead of `<frontend_root>/public`. The value resolves under `frontend_root` first and falls back to a project-prefixed path, following the [path resolution table](frontend-and-ssr.md#frontend-root-html-shell-customization). It must name a dedicated directory: a value that contains `frontend_root`, overlaps `<frontend_root>/src` or `<frontend_root>/node_modules`, overlaps the Tauri configuration directory such as `src-tauri/`, or overlaps a protected project directory (`src`, `.git`, `node_modules`, `dist`, or `.vertebra`) raises an error. A directory inside `frontend_root` stays allowed when `frontend_root` itself sits below one of those directories, as `src/js/public-desktop` does with `frontend_root = "src/js"`. `vtb doctor` resolves `public_dir` the same way and reports a rejected value instead of scanning it.

When `entry` is an array of paths, pass `--entry src/main.ts` to select the module for the exported HTML. The API endpoint is resolved from `--api-base-url`, then `API_BASE_URL`, then `api_base_url` in `pyproject.toml`. Build output exposes the endpoint in `globalThis.__VERTEBRA_CONFIG__.apiBaseURL`. Choose the endpoint in trusted startup code before constructing the SDK client. A desktop initialization script can predefine `globalThis.__VERTEBRA_CONFIG__` to supply a launcher-selected loopback address. API endpoint changes leave the HTML and compiled assets byte-identical.

```ts
import { HttpClient } from "@vertebra/client";

const runtime = globalThis as typeof globalThis & {
  __VERTEBRA_CONFIG__: { apiBaseURL: string };
};
const api = new HttpClient({ baseURL: runtime.__VERTEBRA_CONFIG__.apiBaseURL });
```

Use hash routing with the relative `./` asset base in Tauri so reloads resolve to the bundled `index.html`. For an HTTP deployment below `/portal/`, set `asset_base_url = "/portal/"` and have the static host return `/portal/index.html` for browser navigation to otherwise-unmatched paths under `/portal/`. Serve the generated assets directly and serve `.wasm` as `application/wasm`.

When the Vertebra ingress serves the build directory outside dev mode, it indexes the directory once at startup. The frontend asset directory is always indexed. A static mount is indexed when its directory holds a Vite manifest; a mount without one, such as an uploads directory, resolves each request against the filesystem. Hits, misses, `304` replies, and the SPA `index.html` with its `Link` preload headers are answered from the index. A file added to an indexed directory after startup returns `404` until the server restarts. A file replaced in place is detected on its next full read and served with a new `ETag`. A directory with more than 50,000 files is served without an index. In dev mode every directory resolves against the filesystem.

Bodies above 256 KiB (`STREAM_THRESHOLD_BYTES`) stream from disk in frames of up to 128 KiB (`STREAM_FRAME_BYTES`). One blocking read queues at most 32 frames (`STREAM_HOP_FRAMES`, 4 MiB) before it yields, and at most two streams (`STREAM_READ_CONCURRENCY`) read from disk at once. `HEAD` and `304` replies open no file. Fingerprinted files listed in the Vite manifest, up to 1 MiB each, are cached in memory within a 64 MiB budget per directory.

## Package an offline Tauri sidecar

Prepare the release inputs on the target host. Pin the CPython archive and `vertebra-server` with trusted SHA-256 checksums. Both artifacts must match the target CPU, operating system, Python version, and free-threaded ABI. Use an install-only python-build-standalone archive and a server executable linked to shared libpython. The `.tar.zst` input requires the Vertebra `zstandard` extra. [Python distribution archives](https://gregoryszorc.com/docs/python-build-standalone/main/distributions.html)

Export the project's lock to exact, hashed requirements. Download compatible wheels into a local directory during input preparation. Use a release Python environment with `pip` available for the download command.

```sh
mkdir -p inputs/wheels
uv export --locked --no-dev --no-emit-project \
  --format requirements.txt --output-file inputs/requirements.lock
python -m pip download --only-binary=:all: --require-hashes \
  --requirement inputs/requirements.lock --dest inputs/wheels
```

Use version-pinned wheel requirements with SHA-256 hashes for local dependencies as well. Prefetch the launcher's locked Rust dependencies before disconnecting the build host, and run the fetch again after upgrading Vertebra, because the launcher lockfile changes with it. The installed Vertebra package carries the launcher manifest and lockfile.

```sh
launcher_manifest="$(python - <<'PY'
from pathlib import Path
from vertebra.build.packaging import onefile

print(Path(onefile.__file__).with_name("_tauri_launcher") / "Cargo.toml")
PY
)"
cargo fetch --locked --manifest-path "$launcher_manifest" \
  --target aarch64-apple-darwin
```

Build the executable using the pinned hashes from your prepared release manifest. In this example, `inputs/python.sha256` and `inputs/server.sha256` each contain the trusted digest followed by the file name.

```sh
read -r runtime_hash _ < inputs/python.sha256
read -r server_hash _ < inputs/server.sha256
vtb build --standalone --onefile --tauri-sidecar \
  --target aarch64-apple-darwin --python-version 3.12 \
  --entrypoint app:app \
  --runtime-archive inputs/python.tar.zst --runtime-sha256 "$runtime_hash" \
  --wheelhouse inputs/wheels --requirements-lock inputs/requirements.lock \
  --server-binary inputs/vertebra-server --server-sha256 "$server_hash"
```

For a project named `demo-desktop`, this creates `src-tauri/binaries/demo-desktop-aarch64-apple-darwin`. Project names come from `[project].name` when configured. `--output` selects a directory in Tauri mode. The packaged sidecar starts the pinned interpreter from a private extraction directory keyed by the payload checksum. Before each start, the launcher checks every cached file's content, size, mode, ownership, and link count, and the exact set of cached paths, against a per-file manifest compiled into the executable. On first launch it verifies the embedded archive's checksum, then verifies each extracted file against the same manifest before publishing the directory. The packaged runtime and wheels support launch with an empty `PATH` and outbound networking disabled.

Tauri sidecars compress their payload with zstd by default. The build host then needs the Vertebra `zstandard` extra and a C compiler, which builds the launcher's zstd decoder. Pass `--compression zlib` to build without either.

The bundle ships bytecode for the standard library, the installed wheels, and the application, so the sidecar imports without compiling. Nothing is written into the extraction directory at run time.

`--entry-kind` fixes how the sidecar starts. The default, `auto`, imports the entrypoint once on the build host to classify it: a zero-argument callable, or an object with a zero-argument `run`, is a command; anything else is served by `vertebra-server`. A server-kind launch starts the server without importing the application first. Pass `--entry-kind server` or `--entry-kind command` to skip the build-time import, for example when importing the entrypoint has side effects on the build host.

## Wire Tauri to the export

In `src-tauri/tauri.conf.json`, set `frontendDist` and the logical `externalBin` name. Tauri finds the generated binary by appending the target triple. Set a precise `connect-src` for the API origin and Tauri IPC.

```json
{
  "build": { "frontendDist": "../dist" },
  "app": {
    "security": {
      "csp": {
        "default-src": ["'self'"],
        "connect-src": ["ipc:", "http://ipc.localhost", "http://127.0.0.1:39479"]
      }
    }
  },
  "bundle": { "externalBin": ["binaries/demo-desktop"] }
}
```

Add the Tauri v2 shell plugin to the Rust and frontend projects and initialize `tauri_plugin_shell::init()` in the Rust builder. If JavaScript starts the sidecar, scope `shell:allow-spawn` to the logical binary and the arguments your app uses. This example allows a launch with an empty argument list.

```json
{
  "identifier": "main-sidecar",
  "windows": ["main"],
  "permissions": [
    "core:default",
    "shell:allow-kill",
    {
      "identifier": "shell:allow-spawn",
      "allow": [{ "name": "binaries/demo-desktop", "sidecar": true, "args": false }]
    }
  ]
}
```

```ts
import { Command } from "@tauri-apps/plugin-shell";

const child = await Command.sidecar("binaries/demo-desktop", [], {
  env: { VERTEBRA_HOST: "127.0.0.1", VERTEBRA_PORT: "39479" },
}).spawn();
```

Bind the app server to the loopback address configured in the SPA and wait for its health endpoint before issuing application requests. Retain the child handle with the app lifecycle and call `await child.kill()` on shutdown. For this macOS configuration, allow `tauri://localhost` in the API's CORS policy. Handle the webview's `OPTIONS` preflight and permit the methods and headers the frontend sends. [Tauri external binaries](https://v2.tauri.app/develop/sidecar/)

Keep writable application files outside the extracted runtime cache. The
launcher checks every cached file against its compiled-in manifest before each start.

## Verify a packaged launch

The verified target is `aarch64-apple-darwin`. A Tauri 2.13.0 app with the Shell 2.6.0 plugin loaded the exported frontend in WKWebView. The frontend spawned the packaged sidecar through the scoped capability, fetched its loopback health route with `@vertebra/client`, stopped the sidecar, and repeated the check with outbound networking restricted to loopback. The health response included a value imported from the bundled, hash-verified wheel. Both launches passed an empty `PATH` to the child.

Run the same check for your application by exposing a health route that imports one of your locked dependencies. Open the bundled frontend, wait for it to display the health response, stop the sidecar, and confirm the port is no longer accepting connections. Repeat the check with internet access disabled and `PATH: ""` included in the sidecar environment. Run a native smoke on each release target before distributing the executable.
