# Bundler, Inertia v3, QuickJS SSR & HTMX

Vertebra includes a built-in JavaScript bundler, an embedded QuickJS server-side rendering pool, and server helpers for Inertia v3 and HTMX. See [TypeScript SDK & Framework Adapters](typescript-sdk.md) for `@vertebra/client` usage.

## Embedded JavaScript Bundler

Bundle TypeScript, JSX/TSX, and CSS assets directly from Python without running a Node.js build server:

```python
from vertebra.build import BundleConfig, Bundler

bundler = Bundler(
    BundleConfig(
        entry="frontend/src/main.tsx",
        outdir="static/dist",
        minify=True,
        sourcemap=True,
    )
)
result = bundler.build()
```

Or run it from the CLI:

```bash
vtb build
```

### Frontend root & HTML shell customization

Place JavaScript sources in a subdirectory by setting `frontend_root` under
`[tool.vertebra]` in `pyproject.toml` (`frontend-root`, `js_dir`, and `js-dir`
are accepted as equivalent keys). Setting `frontend_root = "frontend"` anchors
`package.json`, `node_modules/`, `public/`, `tsconfig.json`, lockfiles, and
JavaScript tests inside `frontend/` (used by `vtb js` commands and `vtb doctor`),
while `outdir` and `.vertebra/` remain at the project root:

```toml
[tool.vertebra]
frontend_root = "frontend"
entry = "src/main.tsx"
outdir = "dist"
title = "Vertebra App"
root_id = "app"
html_template = "index.html"
```

Each configured path resolves from one of two bases:

| Base | Keys | Rule |
| --- | --- | --- |
| Frontend-first | `entry`, `[[tool.vertebra.entries]].src`, `html_template`, `[tool.vertebra.tauri].public_dir` | Resolves under `frontend_root`. When that path is missing, a project-prefixed path such as `frontend/src/main.tsx` is used if it exists. Absolute paths, `..` segments, backslashes, and symbolic links are rejected. |
| Frontend-first | `[tool.vertebra.js].tsconfig` | Uses the same lookup order and also accepts an absolute path. |
| Project root | `outdir`, `codegen_output`, `[tool.vertebra.tauri].conf_path`, `[tool.vertebra.tauri].frontend_dist` | Resolves from the directory that contains `pyproject.toml`. |

Static and Tauri builds put `<frontend_root>/node_modules` first on the Bun
`NODE_PATH`, so sources outside `frontend_root` resolve frontend packages when no
closer `node_modules/` provides them; no `NODE_PATH` configuration is needed.

Static SPA exports (`vtb build --target static`) generate `index.html` using:

- `title`: document `<title>` in the generated shell (default `"Vertebra"`).
- `root_id` (or `root-id`): mount container element ID (`<div id="...">`, default `"app"`).
- `html_template` (or `html-template`): optional relative path to a custom HTML
  shell containing a closing `</head>` tag outside HTML comments. Vertebra injects
  `vertebra-config.js`, bundled entry stylesheet and script tags, and the
  development HMR script immediately before `</head>`.

A template keeps its own `<title>` and mount element; `title` and `root_id` apply
only to the generated default shell.

A Vite-style `index.html` works as `html_template` unchanged. The template script
that loads the configured entry source, such as
`<script type="module" src="/src/main.tsx"></script>`, is dropped and replaced by
the hashed bundle tags. A `src` that starts with `/` resolves from
`frontend_root`, and any other relative `src` resolves from the template's
directory. Only a quoted `src` attribute (`src="..."` or `src='...'`) is
recognized. Scripts that load other files or URLs stay as written.

A template stored under `public/` is used as the shell and is not copied as a
static file. A Create React App `public/index.html` works once `%PUBLIC_URL%` is
replaced and `public/manifest.json` is renamed, for example to
`manifest.webmanifest` with an updated `<link rel="manifest">`, because the build
writes its own `manifest.json`.

### Multi-entry builds, JS toolchain & package managers

Declare multiple browser, dedicated Web Worker, or service-worker entry points
under `[[tool.vertebra.entries]]` in `pyproject.toml`. Entries with
`target = "worker"` compile dedicated ESM Web Workers with manifest SRI hashes
and automatic `new URL(..., import.meta.url)` rewriting in browser entries.
Entries with `target = "service-worker"` emit non-hashed, HMR-free scripts
suitable for root-scoped service workers:

```toml
[[tool.vertebra.entries]]
src = "src/main.tsx"
target = "browser"

[[tool.vertebra.entries]]
src = "src/worker.ts"
target = "worker"

[[tool.vertebra.entries]]
src = "src/sw.ts"
target = "service-worker"
output = "sw.js"
```

Vertebra ships a built-in JavaScript toolchain alongside lockfile-aware
package manager detection (`bun.lock`, `pnpm-lock.yaml`, `yarn.lock`,
`deno.lock`, `package-lock.json`) for `pnpm`, `yarn`, `bun`, `deno`, and `npm`:

```bash
vtb js install --frozen
vtb js install --offline
vtb js typecheck
vtb js test
vtb doctor
```

- `vtb js install` resolves npm dependencies natively with SRI-verified
  caching and `vertebra-js.lock`, `package-lock.json`, or `bun.lock` support.
- `vtb js typecheck` runs a managed, SHA-256-verified `tsgo` binary.
- `vtb js test` executes unit tests with the embedded Oxc + QuickJS runner.
- `vtb doctor` audits lockfile alignment, manifests, Tauri config, and codegen.

## Serving static files and SPAs

`StaticFilesPlugin` serves one URL prefix from one or more directories.
`SPAPlugin` serves one build directory with history fallback for client-side
routes. Under `vtb run`, the Rust server answers both before route dispatch.
In-process test clients and apps running without the native server use a
Python fallback with the same rules.

```python
from vertebra import Vertebra
from vertebra.framework.frontend.static import StaticFilesConfig, StaticFilesPlugin

app = Vertebra(
    plugins=[
        StaticFilesPlugin(
            StaticFilesConfig(path="/assets", directories=("static/dist",))
        ),
    ],
)
```

`directories` are searched in order and the first match wins. Add another
plugin instance for each extra prefix.

To serve the output of `vtb build --target static`, point `SPAPlugin` at the
build directory and list the prefixes your API owns in `exclude_prefixes`:

```python
from vertebra import Vertebra, get
from vertebra.framework.problem_details import (
    ProblemDetailsConfig,
    ProblemDetailsPlugin,
)
from vertebra.framework.frontend.static import SPAConfig, SPAPlugin


@get("/api/health")
async def health() -> dict[str, str]:
    return {"status": "ok"}


app = Vertebra(
    route_handlers=[health],
    plugins=[
        SPAPlugin(
            SPAConfig(
                directory="dist",
                exclude_prefixes=(
                    "/api",
                    "/ws",
                    "/_live",
                    "/mcp",
                    "/a2a",
                    "/.well-known",
                ),
            )
        ),
        ProblemDetailsPlugin(
            ProblemDetailsConfig(enable_for_all_http_exceptions=True)
        ),
    ],
)
```

A request for an existing file serves that file. An unmatched request falls
back to `index.html` only when it is a browser navigation: the last path
segment has no extension, and the request sends `Accept: text/html` or
`Sec-Fetch-Dest: document`. JSON clients get the app's normal 404. Requests
under an excluded prefix never fall back, so `GET /api/missing` from a browser
returns the API's 404. With `ProblemDetailsPlugin`, that 404 is
`application/problem+json`. `exclude_prefixes` defaults to `()`. The example
lists the recommended prefixes for an app that also serves an API, WebSockets,
live state, agents, or well-known files. Prefixes match at path-segment
boundaries, so `/api` excludes `/api/users` but not `/apiary`.

To render the HTML shell from a build manifest instead of a disk
`index.html`, pass `manifest`. The plugin injects the entry's script and
stylesheet tags, stamps a CSP nonce on them, and sends the entry's preloads as
a `Link` header for `103 Early Hints`:

```python
from vertebra import Vertebra
from vertebra.framework.security import (
    ContentSecurityPolicy,
    SecurityConfig,
    SecurityHeadersConfig,
    SecurityPlugin,
)
from vertebra.framework.frontend.static import SPAConfig, SPAPlugin

csp = ContentSecurityPolicy(
    directives={"default-src": ("'self'",), "script-src": ("'self'",)},
    nonce_directives=("script-src",),
)

app = Vertebra(
    plugins=[
        SecurityPlugin(
            SecurityConfig(headers=SecurityHeadersConfig.hardened(csp=csp))
        ),
        SPAPlugin(
            SPAConfig(
                directory="dist",
                manifest="dist",
                entry="src/main.ts",
                title="Dashboard",
                root_id="app",
                csp_nonce=lambda request: request.state.get("csp_nonce"),
                emit_early_hints=True,
            )
        ),
    ],
)
```

The nonce comes from request state. When the CSP has `nonce_directives`,
`SecurityPlugin` generates one nonce per request and stores it in
`request.state["csp_nonce"]` before the shell renders. It then writes the same
nonce into the `Content-Security-Policy` header, so the shell's tags and the
header always agree. Never take the nonce from a request header: a client
could choose the value, and the header would not match.

`manifest` accepts an `AssetManifest`, a manifest file, or a directory that
holds `.vite/manifest.json` or `manifest.json`. `entry` is optional when the
manifest has one entry point. `csp_nonce` takes a fixed string or a callable
that receives the request.

Both plugins share these rules:

- **Precompressed sidecars.** With `precompressed=True` (the default), a request
  for `app.js` serves `app.js.zst`, `app.js.br`, or `app.js.gz` when the
  client's `Accept-Encoding` allows it, keeps the `Content-Type` of `app.js`,
  and sends `Vary: Accept-Encoding`. A direct request for `app.js.br` returns
  the compressed bytes as `application/octet-stream` with no
  `Content-Encoding`.
- **Caching.** Fingerprinted file names such as `main-3f9a1c2b.js` get
  `Cache-Control: public, max-age=31536000, immutable`. Other files get
  `max-age=0, must-revalidate` unless you set `default_max_age`. Every file
  carries a weak `ETag`, and a matching `If-None-Match` returns `304`.
- **Content types.** One extension table, matched case-insensitively, sets
  `Content-Type` in both the Rust server and the Python fallback. It covers
  HTML, JavaScript, CSS, JSON, source maps, web manifests, text, XML, SVG,
  common image, font, audio, and video formats, and PDF. `.wasm` is always
  `application/wasm`, which streaming WebAssembly compilation requires. Other
  extensions are `application/octet-stream`.
- **Blocked paths.** Build metadata (`manifest.json`, `.vite/manifest.json`,
  `ssr-manifest.json`, `hot`, `.litestar.json`, `tauri.conf.json`), anything
  under `.vertebra/`, Windows device names such as `CON`, `nul.txt`, or
  `com1.js`, and traversal attempts such as `%2e%2e` return 404 and are never
  read from disk. Under a plugin mounted at `/`, those names also hide native
  routes with a matching segment, so list route prefixes in
  `exclude_prefixes`.

The Python fallback raises `NotFoundException` for these 404s, so the app's
exception handlers render them like any other missing route.

## Threaded WebAssembly

Enable cross-origin isolation on the frontend served by Vertebra. The policy
adds `Cross-Origin-Opener-Policy: same-origin` and `Cross-Origin-Embedder-Policy`
to frontend documents, the embedder header to worker scripts, and
`Cross-Origin-Resource-Policy: same-origin` to private assets. The default is
`off`. [HTML cross-origin policies](https://html.spec.whatwg.org/multipage/browsers.html#cross-origin-opener-policies)

```python
from vertebra import CrossOriginIsolationPolicy, Vertebra

app = Vertebra(
    cross_origin_isolation=CrossOriginIsolationPolicy(
        mode="require-corp",
        frontend_prefix="/lab",
        worker_paths=("/lab/worker.js",),
        shared_asset_prefixes=("/lab/shared",),
    ),
)
```

The scope covers the selected static mount and frontend fallback. Registered
API and auth routes and other mounts keep their response policies.
`shared_asset_prefixes` excludes the named subtrees from the isolation headers.
Set a suitable CORS or CORP policy at the origin that serves each shared asset.
With `require-corp`, cross-origin subresources need a successful CORS request
or a CORP header that permits the embedding origin. With `credentialless`,
cross-origin `no-cors` requests omit credentials. CORS requests still follow
CORS. Use HTTPS in deployment and check `crossOriginIsolated` in the page and
worker before starting threads. [Embedder policy checks](https://html.spec.whatwg.org/multipage/browsers.html#embedder-policy-checks)

Configure the frontend browser entry and dedicated worker entry in `pyproject.toml`.

```toml
[tool.vertebra]
entry = "src/main.ts"
outdir = "dist"

[[tool.vertebra.entries]]
src = "src/worker.ts"
target = "worker"
output = "worker.js"
```

Run `vtb dev main:app` and open `http://127.0.0.1:8000/lab/`. With the native dev
builder, changing a referenced WASM file rebuilds the hashed assets and
signals a full reload through `/__vertebra/hmr`. With `bundler = "vite"`,
Vertebra starts a loopback Vite server and proxies the scoped frontend. The
`Vertebra` policy replaces conflicting upstream isolation headers and logs the
conflict. Vite provides its dev client and its loopback HMR connection.
[Vite development server options](https://vite.dev/config/server-options.html)

To serve a production build at the same prefix, build the graph and launch
the application with the same policy.

```bash
vtb build --target static --asset-base-url /lab/
vtb run main:app
```

The static build writes `.zst`, `.br`, and `.gz` siblings next to each
compressible file of 1 KiB or more (JavaScript, CSS, HTML, JSON, source maps,
SVG, text, XML, WASM, web manifests, and fonts) when the compressed file is
smaller than the source. The Vertebra asset server picks one by the request's
`Accept-Encoding`. Development builds skip this step and minification. Set
`precompress = false` under `[tool.vertebra]` to turn it off.

Import the WASM file as a URL so the static build emits a hashed artifact.
For Vite development or a Vite production build, use
`import wasmURL from "./counter.wasm?url&no-inline"` to keep a separate asset.
Declare dedicated ESM Web Workers with `target = "worker"` under
`[[tool.vertebra.entries]]` and load them from the browser entry with
`new Worker(new URL("./worker.ts", import.meta.url), { type: "module" })`. The
static build bundles the worker (including TypeScript imports and WASM assets),
rewrites the `new URL(...)` specifier to the emitted artifact URL, and records
the worker's SRI hash in the asset manifest. A `.js`, `.mjs`, or `.jsx`
specifier also matches a configured worker whose source uses the matching
TypeScript extension, so `new URL("./worker.js", import.meta.url)` loads the
`src/worker.ts` entry. Setting a fixed `output` such as `worker.js` keeps a
stable URL (`/lab/worker.js`) that matches `CrossOriginIsolationPolicy.worker_paths`.

Omitting `output` emits a content-hashed worker filename. `manifest.json` marks
each worker bundle with `"target": "worker"` and each service worker with
`"target": "service-worker"`, so the application can list the hashed worker URLs
at startup:

```python
from vertebra import CrossOriginIsolationPolicy, Vertebra
from vertebra.build import AssetManifest

manifest = AssetManifest.from_file("dist/manifest.json")
app = Vertebra(
    cross_origin_isolation=CrossOriginIsolationPolicy(
        mode="require-corp",
        frontend_prefix="/lab",
        worker_paths=manifest.worker_paths("/lab/"),
    ),
)
```

Browsers that send `Sec-Fetch-Dest: worker` already receive the embedder header
for any worker script under the frontend prefix. `worker_paths` lists the
workers explicitly for clients that do not send that header.

In the network inspector, the WASM URL should return `application/wasm` for
identity and precompressed representations. `WASMClient.instantiateStreaming()`
uses the browser's streaming API with this MIME type. It reads the existing
response as bytes when the MIME type or browser makes streaming unavailable.
[Vite asset URLs](https://vite.dev/guide/assets.html) · [WebAssembly streaming](https://www.w3.org/TR/wasm-web-api-2/#dom-webassembly-instantiatestreaming)

Save the following module as `src/counter.wat`. It imports a shared memory and
atomically increments its first 32-bit integer.

```wat
(module
  (import "env" "memory" (memory 1 1 shared))
  (func (export "increment") (result i32)
    i32.const 0
    i32.const 1
    i32.atomic.rmw.add))
```

```bash
wat2wasm --enable-threads src/counter.wat -o src/counter.wasm
```

```typescript
// src/worker.ts
self.onmessage = ({ data }: MessageEvent<SharedArrayBuffer>) => {
  const previous = Atomics.add(new Int32Array(data), 0, 41);
  self.postMessage({ previous, isolated: self.crossOriginIsolated });
};
```

```typescript
import { WASMClient } from "@vertebra/client/wasm";
import wasmURL from "./counter.wasm";

if (!crossOriginIsolated || typeof SharedArrayBuffer !== "function") {
  throw new Error("The threaded example needs a cross-origin isolated page");
}

const memory = new WebAssembly.Memory({ initial: 1, maximum: 1, shared: true });
const client = new WASMClient({ maxMemoryPages: 1, imports: { env: { memory } } });
const { instance } = await client.instantiateStreaming(fetch(wasmURL));
const increment = instance.exports.increment;
if (typeof increment !== "function") {
  throw new TypeError("Missing increment export");
}
increment();

const worker = new Worker(new URL("./worker.ts", import.meta.url), {
  type: "module",
});
try {
  type Reply = { previous: number; isolated: boolean };
  const reply = await new Promise<Reply>((resolve, reject) => {
    worker.onmessage = ({ data }) => resolve(data);
    worker.onerror = ({ message }) => reject(new Error(message));
    worker.postMessage(memory.buffer);
  });
  const observed = Atomics.load(new Int32Array(memory.buffer), 0);
  if (!reply.isolated || reply.previous !== 1 || observed !== 42) {
    throw new Error("The worker and WASM module did not update the same memory");
  }
} finally {
  worker.terminate();
}
```

Chrome for Testing 158 on macOS verified both policies through Vite-backed
`vtb dev` and native `vtb run` on loopback. The page and worker reported
isolation, streaming compilation used the hashed WASM asset, and the shared
counter reached `42`. The fixture checked allowed and denied CORS requests,
a permitted CORP response, and cookie omission on a cross-origin
`credentialless` request. An API page outside the frontend scope remained
non-isolated.

### Tauri-owned frontend assets

When Tauri serves a bundled `frontendDist`, merge these headers into the
application's `tauri.conf.json`. They apply to responses from Tauri's bundled
asset protocol. If a webview navigates to a frontend served by Vertebra, use
the `Vertebra` policy at that HTTP serving boundary.
[Tauri response headers](https://v2.tauri.app/reference/config/#headers-1) · [Tauri configuration schema](https://schema.tauri.app/config/2)

```json
{
  "app": {
    "security": {
      "headers": {
        "Cross-Origin-Opener-Policy": "same-origin",
        "Cross-Origin-Embedder-Policy": "require-corp",
        "Cross-Origin-Resource-Policy": "same-origin"
      }
    }
  }
}
```

Run the worker check separately on each target webview. Record its actual
`location.origin`, `isSecureContext`, `crossOriginIsolated`, WASM MIME type,
and the observed shared-memory value. The Tauri schema accepts the example;
runtime isolation on macOS and iOS WKWebView, Linux WebKitGTK, Windows WebView2,
and Android System WebView remains unverified here.
[Tauri webview versions](https://v2.tauri.app/reference/webview-versions/)

### WebGPU capability check

WebGPU requires a secure context. An exposed `navigator.gpu` can still return
a null adapter or fail to create a device. Check these independently of
`crossOriginIsolated`. This example writes `42` to a storage buffer on the GPU
and reads it back when a device is available.
[WebGPU adapter selection](https://www.w3.org/TR/webgpu/#dom-gpu-requestadapter)

```javascript
async function tryWebGPU() {
  if (!globalThis.isSecureContext || !navigator.gpu) {
    return { status: "unavailable" };
  }
  const adapter = await navigator.gpu.requestAdapter();
  if (!adapter) return { status: "no-adapter" };
  let device;
  try {
    device = await adapter.requestDevice();
  } catch {
    return { status: "no-device" };
  }

  const output = device.createBuffer({
    size: 4, usage: GPUBufferUsage.STORAGE | GPUBufferUsage.COPY_SRC,
  });
  const readback = device.createBuffer({
    size: 4, usage: GPUBufferUsage.COPY_DST | GPUBufferUsage.MAP_READ,
  });
  try {
    const pipeline = device.createComputePipeline({
      layout: "auto",
      compute: {
        module: device.createShaderModule({
          code: `
            @group(0) @binding(0) var<storage, read_write> output: array<u32>;
            @compute @workgroup_size(1) fn main() { output[0] = 42u; }
          `,
        }),
        entryPoint: "main",
      },
    });
    const bindings = device.createBindGroup({
      layout: pipeline.getBindGroupLayout(0),
      entries: [{ binding: 0, resource: { buffer: output } }],
    });
    const encoder = device.createCommandEncoder();
    const pass = encoder.beginComputePass();
    pass.setPipeline(pipeline);
    pass.setBindGroup(0, bindings);
    pass.dispatchWorkgroups(1);
    pass.end();
    encoder.copyBufferToBuffer(output, 0, readback, 0, 4);
    device.queue.submit([encoder.finish()]);
    await readback.mapAsync(GPUMapMode.READ);
    const value = new Uint32Array(readback.getMappedRange())[0];
    return { status: "computed", value };
  } finally {
    readback.destroy();
    output.destroy();
    device.destroy();
  }
}
```

The Chrome fixture produced `42` with an available device and exercised the
`no-adapter` result with a controlled null adapter in the same secure context.

## Inertia v3

Register `InertiaPlugin` on `Vertebra(plugins=[...])` and return `InertiaResponse`
(`inertia("Component", props)`) directly from route handlers. Native dispatch
negotiates initial HTML shell rendering (with embedded or sidecar SSR when
configured), `X-Inertia: true` JSON visits, partial prop reloads, and `409 Conflict`
asset version redirects automatically.

```python
from vertebra import Vertebra, get
from vertebra.framework.frontend.inertia import (
    DeferredProp,
    InertiaConfig,
    InertiaPlugin,
    InertiaResponse,
    MergeProp,
    OnceProp,
    ScrollProp,
    inertia,
)


@get("/dashboard")
async def dashboard() -> InertiaResponse:
    return inertia(
        "Dashboard/Index",
        {
            "summary": {"active_users": 42},
            "nav": OnceProp(lambda: ["Home", "Orders", "Settings"]),
            "events": MergeProp(lambda: [{"id": 1, "kind": "OrderCreated"}]),
            "feed": ScrollProp(lambda: [{"id": 1}], next_page=2),
            "metrics": DeferredProp(lambda: {"p99_ms": 1.4}, group="analytics"),
        },
    )


app = Vertebra(
    route_handlers=[dashboard],
    plugins=[InertiaPlugin(InertiaConfig(version="1.0"))],
)
```

Send `X-Inertia: true` to receive the page as JSON. In a browser, configure
the asset manifest and root template for the initial HTML response. Inertia
page props travel with the page response. For server-pushed changes after
the page loads, see [Live State & Pub/Sub Channels](queues-and-realtime.md#livestate-pubsub-channels).

### Shared state, PRG redirects, TypeGen & AsyncAPI

Use `share`, `flash`, `error`, and `clear_history` during a request, and return
`InertiaRedirect`, `InertiaBack`, or `InertiaExternalRedirect` for Post/Redirect/Get
flows. `InertiaPlugin` rewrites `301`/`302` redirects after `PUT`, `PATCH`, or
`DELETE` to HTTP `303 See Other`, preserves `msgspec.Struct` field aliases in
props, and supports signed-cookie `InertiaConfig(sessionless=True, flash_secret=...)`
handoffs when server sessions are disabled:

```python
from vertebra import post
from vertebra._vertebra import Request
from vertebra.framework.frontend.inertia import (
    InertiaBack,
    InertiaRedirect,
    clear_history,
    error,
    flash,
    share,
)


@post("/settings")
async def save_settings(request: Request) -> InertiaRedirect | InertiaBack:
    share(request, "section", "profile")
    flash(request, "Settings saved.", category="success")
    clear_history(request)
    return InertiaRedirect(request, "/dashboard")
```

Generate typed Inertia page manifests (`inertia-pages.json`, `page-props.ts`,
`inertia.d.ts`) and AsyncAPI 3.0 channel clients (`channels.ts`, covering
`servers`, `operations`, and protocol bindings) from your application:

```bash
vtb js generate-types --target inertia --output frontend/src/generated
vtb js generate-types --target asyncapi --output frontend/src/generated
```

## QuickJS Server-Side Rendering

Attach `SSRPlugin` on `Vertebra(plugins=[...])` to manage the embedded QuickJS
worker pool (or a Node.js or Bun subprocess that Vertebra starts on
`sidecar_port` with `SSRConfig(mode="sidecar", ...)`), close it on
`Vertebra.shutdown()`, and share the SSR client with `InertiaPlugin`:

```python
from vertebra import TypeDependency, Vertebra, get
from vertebra.framework.frontend.inertia import InertiaConfig, InertiaPlugin
from vertebra.framework.frontend.ssr import AsyncSSRClient, SSRConfig, SSRPlugin


@get("/preview")
async def preview(ssr: TypeDependency[AsyncSSRClient]) -> dict[str, str]:
    rendered = await ssr.render(
        {
            "component": "Dashboard/Index",
            "props": {"title": "Overview"},
            "url": "/preview",
            "version": "1.0",
        }
    )
    return {"head": "".join(rendered.head), "body": rendered.body}


app = Vertebra(
    route_handlers=[preview],
    plugins=[
        SSRPlugin(SSRConfig(bundle_path="static/ssr/ssr.js", pool_size=4)),
        InertiaPlugin(InertiaConfig(version="1.0", ssr=SSRConfig())),
    ],
)
```

`SSRPlugin` and `InertiaPlugin` share the client in either plugin order.
`InertiaPlugin` renders first visits through it when `InertiaConfig.ssr` is set;
`ssr=SSRConfig()` without a bundle path turns that on and leaves the client to
`SSRPlugin`. If the embedded pool cannot load the bundle, `SSRPlugin` starts the
subprocess renderer instead.

### Circuit breaker, stdio IPC & component fragments

Guard sidecar SSR calls with `SSRCircuitBreaker`, communicate with Node or Bun
workers over newline-delimited JSON (NDJSON) stdio via `StdioIPCTransport`, and render isolated
HTML islands with `FragmentEngine`, `ComponentResponse`, and `vite_fragment`:

```python
from vertebra.framework.frontend.fragments import (
    ComponentResponse,
    FragmentEngine,
    vite_fragment,
)
from vertebra.framework.frontend.ssr import SSRCircuitBreaker, StdioIPCTransport

breaker = SSRCircuitBreaker(failure_threshold=3, reset_timeout=30.0)
transport = StdioIPCTransport(["node", "static/ssr/worker.mjs"])
engine = FragmentEngine(circuit_breaker=breaker, fallback_to_csr=True)
snippet = vite_fragment("PricingCard", {"plan": "pro"}, mode="static")
```

### Scoped query cache, SSR transfer & realtime cleanup

All four `@vertebra/client` UI adapters (`react`, `vue`, `svelte`, and `angular`) share a per-provider `QueryCache` created via `createQueryCache()` with no process-global query cache singleton. During SSR, construct a fresh `QueryCache` (and `createSessionStore()` from `@vertebra/client/store` when using `SessionStore`) per request so responses cannot leak across concurrent renders.

To pass pre-fetched public `GET` data from server rendering to the browser, opt in explicitly on both sides with `dehydrate(cache, publicPaths)` and `hydrate(cache, payload, publicPaths)`:

```tsx
import {
  ClientProvider,
  createQueryCache,
  dehydrate,
  hydrate,
} from "@vertebra/client/react";

const PUBLIC_PATHS = ["/api/catalog", "/api/announcements"] as const;

export function serializeServerCache(cache: ReturnType<typeof createQueryCache>): string {
  // Emits a version-1, HTML-script-safe JSON envelope containing only fulfilled
  // anonymous public GET entries whose paths match PUBLIC_PATHS.
  return dehydrate(cache, PUBLIC_PATHS);
}

export function mountBrowserApp(payload: string) {
  const cache = createQueryCache();
  // Atomically rejects unknown versions, extra fields, disallowed or duplicate paths,
  // prototype keys, and credential-named fields before writing, without overwriting
  // active cache entries.
  hydrate(cache, payload, PUBLIC_PATHS);

  return (
    <ClientProvider config={{ baseURL: "/" }} cache={cache}>
      {/* App tree */}
    </ClientProvider>
  );
}
```

Transfer and invalidation boundaries:

- **Anonymous public `GET` allowlist only**: `dehydrate` exports only fulfilled `GET` entries with no input payload, custom `headers`, or `requireBearer: true`. Parameterized, authenticated, private-header, pending, and failed entries remain excluded from transfer.
- **Provider isolation and invalidation filters**: `ClientProvider` resets its owned cache whenever client identity changes, and all providers (`ClientProvider`, `provideClient`, `setClient`, `provideVertebra` / `provideQueryCache`) clear owned caches and close owned `HttpClient` instances on teardown (`useEffect`, `onScopeDispose`, `onDestroy`, or `DestroyRef.onDestroy`). `QueryCache.invalidate(filter?)` accepts a key prefix (`"GET:/api/items"`), a path prefix (`"/api/items"`), a `*` glob (`"/api/items/*"`), or a predicate `(key) => boolean`.
- **Adapter mutation and tracking notes**: React `useMutation` accepts `invalidatePattern?: QueryFilter | false`, while Vue (`useMutation`), Svelte (`createMutation`), and Angular (`injectMutation`) leave invalidation explicit via `useQueryCache().invalidate(...)`, `getQueryCache().invalidate(...)`, or `injectQueryCache().invalidate(...)` in `onSuccess`. In Svelte, `createQuery` function `input` or `enabled` callbacks without a `Readable` store do not auto-track reactive updates; pass a `Readable` store or call `refresh()`. React `useQuery` omits `select`, `placeholderData`/`initialData`, polling, focus/reconnect refetch, and stale-while-revalidate.

Each adapter also provides lifecycle-managed realtime bindings that return a `RealtimeDisposer`, accept an optional `AbortSignal`, act as SSR no-ops when `window` or `document` is undefined, and leave underlying socket connection lifecycle to the caller:

| Adapter | Query Cache & Provider | Realtime Helpers | Automatic Cleanup Hook |
| --- | --- | --- | --- |
| `@vertebra/client/react` | `ClientProvider`, `useQueryCache`, `useInvalidateQueries` | `useSubscription`, `useSse`, `useLiveState`, `useACP` | `useEffect` unmount cleanup |
| `@vertebra/client/vue` | `provideClient(config, cache?)`, `useQueryCache` | `useSubscription`, `useSse`, `useLiveState`, `useACP` | `onScopeDispose` |
| `@vertebra/client/svelte` | `setClient(config, cache?)`, `getQueryCache` | `createSubscription`, `createSse`, `createLiveState`, `createACP` | `onDestroy` (or manual `destroy()` / disposer outside component init) |
| `@vertebra/client/angular` | `provideVertebra`, `provideQueryCache`, `injectQueryCache` | `injectSubscription`, `injectSse`, `injectLiveState`, `injectACP` | `DestroyRef.onDestroy` |

See the [`@vertebra/client` API Reference](../reference/typescript-client.md#frontend-framework-adapters) for full adapter exports.

## HTMX & Vite Helpers

Register `HTMXPlugin` to inject `TypeDependency[HTMXRequest]` and return
`HTMXResponse` directly from native routes, and `VitePlugin` to inject
`TypeDependency[ViteBridge]` for Vite manifest asset URLs and HMR script tags:

```python
from vertebra import TypeDependency, Vertebra, get, post
from vertebra.framework.frontend.htmx import HTMXPlugin, HTMXRequest, HTMXResponse
from vertebra.framework.frontend.vite import ViteBridge, ViteConfig, VitePlugin


@post("/items")
def add_item(hx: TypeDependency[HTMXRequest]) -> HTMXResponse:
    target = f"#{hx.target}" if hx.target else "#items-list"
    return HTMXResponse(
        html="<li>New item</li>",
        trigger="itemAdded",
        retarget=target,
        reswap="beforeend",
    )


@get("/assets-head")
def assets_head(vite: TypeDependency[ViteBridge]) -> dict[str, str]:
    return {"tags": vite.asset_tags("src/main.tsx")}


app = Vertebra(
    route_handlers=[add_item, assets_head],
    plugins=[
        HTMXPlugin(),
        VitePlugin(ViteConfig(dev_mode=True)),
    ],
)
```
