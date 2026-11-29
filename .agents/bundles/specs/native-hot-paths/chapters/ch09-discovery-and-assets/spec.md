---
type: Spec
flow_id: native-hot-paths
title: Discovery documents and asset serving
description: Serve discovery documents from the Rust cache, index production assets at startup, and remove lock and rebuild costs from OAuth discovery and passkey challenges.
status: draft
state: completed
planning_quality: standard
planning_degraded_reason: null
has_chapters: false
parent_flow: native-hot-paths
chapter_id: ch09-discovery-and-assets
planning_status: complete
depends_on_chapters: [ch03-mcp-request-path, ch04-a2a-request-path]
replan_trigger: null
plan_revision: 1
plan_commit: null
current_task: null
last_verified_checkpoint: bd076ef6
last_reviewed_commit: "b4dcd32a2e2f7a6b17bbd5ea86e0c2239840c450"
generated: {by: flow/0.35.0, at: "2026-11-29T03:32:52Z"}
verified: []
sources:
  - id: research
    resource: .agents/bundles/research/native-hot-paths_20261128.md
    title: Branch hot-path and naming review, section 10
  - id: root-spec
    resource: .agents/bundles/specs/native-hot-paths/spec.md
    title: Native hot paths and protocol naming
  - id: topologies
    resource: .agents/bundles/knowledge/architecture/runtime/topologies-and-embedding.md
    title: Runtime topologies and Python embedding
  - id: hot-path
    resource: .agents/bundles/knowledge/patterns/python/hot-path-and-async-dispatch.md
    title: Hot-path caching and single-wake async dispatch
  - id: guidelines
    resource: .agents/bundles/product/product-guidelines.md
    title: Product and engineering guidelines
tags: [performance, rust-boundary, discovery, assets, oauth, passkeys]
---
# Discovery documents and asset serving

<!-- truth: start -->
- Discovery documents mounted on a Vertebra `App` are served by `WellKnownDiscoveryCache` without the GIL, with ETag, 304, HEAD, and optional preflight.
- The ingress reads `App.discovery_documents` once at startup in both topologies. Later changes reach it through `_vertebra.discovery_publish`.
- An embedded worker replaces the cached document. A shared-memory worker withdraws it, and the Python route answers from then on.
- Python discovery routes stay registered as sync handlers that serve memoized bytes and ETags.
- A production build directory is indexed once at startup. Requests for it perform no canonicalize, no `exists`, and no metadata call.
- The SPA index response and its `Link` headers are computed once.
- Bodies above 256 KiB stream from disk. Fingerprinted bodies up to 1 MiB are cached within a 64 MiB budget.
- OAuth discovery is single-flight per issuer, caches failures with backoff, serves stale endpoints during refresh, and keeps clients per event loop.
- Passkey and OAuth memory stores expire entries through one heap-ordered helper.
- With cross-origin isolation off and no documents registered, the request path gains one atomic load.
<!-- truth: end -->

## 1. Specification, Context & Provenance

### 1.1 Problem Statement & Objectives

Brief section 10 lists ten findings in discovery, asset serving, OAuth discovery, and passkeys. [^research] This chapter fixes all ten under root requirement R9 and records evidence under R13. [^root-spec]

### 1.2 Upstream Execution Baseline

Work starts after ch01, ch03, and ch04 are completed and reviewed. Symbol names in this chapter are the ch01 names (`v03_path`, `_handle_v03`, `v03_card`).

### 1.3 Verified Findings

Each finding was checked against commit `dd43135e`.

| # | Finding | Verified state | Task |
| --- | --- | --- | --- |
| 1 | App associations use an async handler with no ETag | Confirmed in `associations.py::_document_handler` | t05 |
| 2 | MCP metadata, catalog, server card, and `mcp.json` run in Python; `well_known()` rebuilds per GET | Confirmed in `MCPHttpHandler.mount` and `well_known` | t02, t06 |
| 3 | A2A cards are rebuilt and hashed per GET | Confirmed in `A2AHttpHandler.handle_request`; `register_in_discovery_cache` has no production caller | t07 |
| 4 | Isolation mode canonicalizes root, path, and sidecar per request and calls sync `exists()` | Confirmed in `serve_static_representation` | t08, t09 |
| 5 | Each router 404 under isolation probes the filesystem and rebuilds `Link` headers | Confirmed in the `RouterError::NotFound` branch | t09 |
| 6 | Each 200 reads the whole file, HEAD included | Confirmed at `tokio::fs::read` | t10 |
| 7 | Isolation header names are inserted as `&'static str` | Confirmed in `CrossOriginIsolationPolicy::apply` | t08 |
| 8 | `contains("..")` rejects `chunk..abc.js`; letter-only hashes lose `immutable` | First part confirmed; second part confirmed and widened (see 2.6) | t08 |
| 9 | One lock spans every issuer's discovery fetch; failures are not cached; one client serves all loops | Confirmed in `OAuthClient._resolve_endpoints` and `__init__` | t12 |
| 10 | Passkey options round-trip through JSON; the challenge store rebuilds its dict at capacity | Confirmed in `PasskeyService` and `PasskeyMemoryStore.put_challenge` | t11 |

No Python code feeds the `discovery` map of the offload plan today. `ServerState::new` is its only reader.

### 1.4 Knowledge and Skills

Read the topology chapter for the two startup paths and the hot-path chapter for the loop-sharding rule. [^topologies] [^hot-path] Use `.agents/skills/http-ingress`, `.agents/skills/pyo3-bridge`, and `.agents/skills/python-framework`. Naming and value-object rules come from the guidelines. [^guidelines]

## 2. Requirements, Concrete Contracts & Architecture

### 2.1 Requirements

- **R9.1**: A document published on an `App` is served by the ingress with its own content type, ETag, cache policy, extra headers, and optional preflight reply, at any absolute path.
- **R9.2**: Startup registration and change handling work in the embedded and shared-memory topologies.
- **R9.3**: Python discovery routes on a native `App` are sync, serve memoized `(bytes, etag)`, and answer conditional requests.
- **R9.4**: App associations, MCP protected-resource metadata, authorization-server metadata, `ai-catalog.json`, the server card, `mcp.json`, the WebMCP manifest, and origin-fixed A2A cards are published.
- **R9.5**: A live static directory resolves each request in one blocking hop against a root canonicalized once.
- **R9.6**: A production build directory is served from a startup index.
- **R9.7**: The SPA index response headers are computed once.
- **R9.8**: Large bodies stream; cached bodies are bounded.
- **R9.9**: Isolation header names are `HeaderName` constants.
- **R9.10**: Path traversal is rejected per segment; fingerprint status comes from the build manifest when one exists.
- **R9.11**: OAuth discovery meets the single-flight, negative-cache, stale, and loop-ownership rules in 2.5.
- **R9.12**: Passkey challenges use the expiry helper; options are built without a JSON round trip.
- **R9.13**: Each task records a before and after measurement and ships a public-seam test.

### 2.2 Discovery Contract (Rust)

Module `src/rs/vertebra-http/src/discovery.rs` owns these items.

```rust
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(default)]
pub struct DiscoveryDocumentConfig {
    pub path: String,
    pub body: String,
    pub content_type: String,
    pub etag: String,
    pub headers: Vec<(String, String)>,
    pub preflight_headers: Vec<(String, String)>,
}

pub struct DiscoveryDocument {
    pub path: String,
    pub body: Bytes,
    pub content_type: String,
    pub etag: String,
    pub headers: Vec<(String, String)>,
    pub preflight_headers: Vec<(String, String)>,
}

#[derive(Debug, PartialEq, Eq)]
pub enum DiscoveryError { InvalidPath, InvalidHeader(String) }

impl WellKnownDiscoveryCache {
    pub fn register_document(&self, document: DiscoveryDocument) -> Result<(), DiscoveryError>;
    pub fn withdraw_unless_etag(&self, path: &str, etag: &str) -> bool;
    pub fn may_serve(&self, path: &str) -> bool;
    pub fn serve(&self, method: &Method, path: &str, if_none_match: Option<&str>) -> Option<DiscoveryResponse>;
}
```

Rules:

- `register_agent_card`, `register_mcp_manifest`, `register_mcp_manifest_with_version`, and `register_oauth_protected_resource` are removed. Callers pass headers in the document.
- A path is valid when it starts with `/`, holds no `?` or `#`, is at most 180 bytes, and is outside `/__vertebra/`.
- An empty `content_type` means `application/json`. An empty `etag` means the FNV-1a strong tag used today.
- `headers` may set `cache-control`. Without it the cache sends `public, max-age=60, must-revalidate`.
- The full `HeaderMap` is built at registration. `serve` clones it.
- `If-None-Match` uses weak comparison over a comma-separated list and honors `*`.
- `OPTIONS` returns 204 with `preflight_headers` only when that list is non-empty. Otherwise `serve` returns `None`.
- `may_serve` is false when the cache is empty. It is true for `/.well-known/` paths, and for other paths only when one is registered.
- `ServerConfig.discovery` and `OffloadPlanPayload.discovery` become `Vec<DiscoveryDocumentConfig>`.
- `ServerState.discovery_cache` becomes `Arc<WellKnownDiscoveryCache>`.

### 2.3 Registration Flow

```mermaid
flowchart TD
    Mount["Python mount: App.publish_discovery_document"] --> Store["App.discovery_documents"]
    Store -->|"startup, both topologies"| Read["main.rs reads the app after import"]
    Read --> Cache["WellKnownDiscoveryCache"]
    Mount -->|"change, embedded"| Sink["BatchBridge discovery sink"]
    Sink --> Cache
    Mount -->|"change, shared memory"| Frame["withdraw frame on the lease table"]
    Frame --> Cache
```

Startup, both topologies: `run_server` imports the app in the ingress process before it builds the route table. [^topologies] It reads `discovery_documents` from the same object and appends each entry to `ServerConfig.discovery`. `ServerState::new` registers them.

Change, embedded: `_vertebra.discovery_publish` hands a `DiscoveryUpdate` to `BatchBridge::publish_discovery`. The bridge keeps updates in a pending list until `ServerState::new` installs the sink, then delivers them in order.

Change, shared memory: each worker owns its registry, so the ingress cannot hold one true document after a worker diverges. `discovery_publish` writes a frame holding the path and ETag to channel `__vtb_discovery__`. The ingress drains that channel every 250 ms and calls `withdraw_unless_etag`. A worker whose document matches the ingress copy causes no change. A worker whose document differs removes the entry, and the Python route serves each worker's own bytes.

Core contract in `src/rs/vertebra-core/src/bridge.rs`:

```rust
pub struct DiscoveryUpdate {
    pub path: String,
    pub body: Bytes,
    pub content_type: String,
    pub etag: String,
    pub headers: Vec<(String, String)>,
    pub preflight_headers: Vec<(String, String)>,
}
pub type DiscoverySink = Arc<dyn Fn(DiscoveryUpdate) -> bool + Send + Sync>;
pub const SHM_DISCOVERY_CHANNEL: &[u8] = b"__vtb_discovery__";
pub const SHM_DISCOVERY_MAX_PATH_BYTES: usize = 180;
pub fn encode_shm_discovery_frame(path: &str, etag: &str) -> Result<Vec<u8>, usize>;
pub fn decode_shm_discovery_frame(raw: &[u8]) -> Option<(&str, &str)>;

impl BatchBridge {
    pub fn set_discovery_sink(&self, sink: DiscoverySink);
    pub fn clear_discovery_sink(&self);
    pub fn publish_discovery(&self, update: DiscoveryUpdate) -> bool;
}
```

Python binding in `src/rs/vertebra-py/src/discovery.rs`, stubbed in `src/py/vertebra/_vertebra.pyi`:

```python
def discovery_publish(
    path: str,
    body: Buffer,
    content_type: str,
    etag: str,
    headers: Sequence[tuple[str, str]] | None = None,
    preflight_headers: Sequence[tuple[str, str]] | None = None,
) -> bool: ...
```

It returns `True` when the ingress holds the document after the call. It returns `False` in a shared-memory worker and when no server is running. The call copies the body under the GIL and performs no blocking work, so it does not use `py.detach`.

### 2.4 Discovery Contract (Python)

Module `src/py/vertebra/server/_discovery.py`:

```python
class DiscoveryDocument(msgspec.Struct, frozen=True, gc=False, kw_only=True):
    path: str
    body: bytes
    content_type: str = "application/json"
    etag: str = ""
    headers: tuple[tuple[str, str], ...] = ()
    preflight_headers: tuple[tuple[str, str], ...] = ()

    def response(self, method: str, if_none_match: str = "") -> tuple[int, dict[str, str], bytes]: ...
```

An empty `etag` is replaced in `__post_init__` by the quoted SHA-256 hex digest of the body. `response` applies the same comparison and preflight rules as the Rust cache, so both hosts return the same status, ETag, and headers.

`App` in `src/py/vertebra/framework/_app.py` gains:

```python
def publish_discovery_document(self, document: DiscoveryDocument) -> bool: ...
@property
def discovery_documents(self) -> tuple[DiscoveryDocument, ...]: ...
```

`publish_discovery_document` stores the document by path, replaces any earlier one, and calls `discovery_publish`. Mounts still register their own sync routes.

Scope of Python routes:

| Host | Route form |
| --- | --- |
| Native `App` | Sync handler returning `document.response(...)` |
| Litestar `AgentPlugin` | Sync handler with `sync_to_thread=False` |
| Starlette, FastAPI | Async handlers stay, because those frameworks run sync endpoints on a thread pool |
| Flask | Already sync with precomputed bytes |

Documents of sub-apps under `App.mount` are not read by the ingress. Their Python routes serve them.

### 2.5 OAuth Discovery Rules

| Rule | Value |
| --- | --- |
| Fresh lifetime | 300 s |
| Stale window after fresh | 3600 s |
| Failure backoff | 1 s doubling to 60 s, reset on success |
| Single-flight scope | One fetch per issuer per event loop |
| Cached read | Dictionary lookup with no lock and no await |
| Loop ownership | HTTP client, JWKS verifiers, and in-flight map live in one `AsyncLoopShardedResource` entry per loop |

The first caller after the fresh lifetime refreshes inline. Concurrent callers receive the stale endpoints at once. A failed refresh inside the stale window returns the stale endpoints and records the backoff. The HTTP module is loaded by one function, `_http_module()`, which ch07 points at `httpx2`. [^hot-path]

### 2.6 Asset Serving Rules

| Directory | Condition | Mode |
| --- | --- | --- |
| Any | `ServerConfig.dev_mode` is true, or a dev proxy is set | Live |
| `frontend_asset_dir` | Not dev | Indexed |
| Static mount directory | Not dev and a Vite manifest parses | Indexed |
| Static mount directory | Not dev and no manifest | Live |

Static mounts without a manifest stay live because applications write uploads into them at run time.

Live mode: the root is canonicalized once. One `spawn_blocking` hop resolves the target, its metadata, and its sidecar.

Indexed mode: a startup walk records, per file, the resolved path, length, mtime, MIME and ETag `HeaderValue`s, cache policy, and sidecars. Entries that resolve outside the root are dropped. A path missing from the index is a miss with no filesystem call. A directory above 50,000 files stays live and logs a warning. When an opened file's length or mtime differs from the index, the entry is refreshed from the live metadata.

Fingerprint status: a file listed as `file`, `css`, or `assets` in the Vite manifest is fingerprinted. Without a manifest the filename heuristic applies and keeps its digit requirement, because a letter-only segment such as `plugin` in `jquery.plugin.js` is not a hash.

Body handling:

| Body | Handling |
| --- | --- |
| HEAD, 304 | No file open |
| Fingerprinted or `index.html`, at most 1 MiB, budget available | Read once, cached as `Bytes` |
| Above 256 KiB and not cached | Streamed in 64 KiB frames |
| Other | One read per request |

The cache budget is 64 MiB per `AssetManager`, set by `StaticAssetServeConfig.body_cache_bytes`. Zero disables caching.

### 2.7 Edge Cases

| Case | Behavior |
| --- | --- |
| Document registered with an invalid header | Rust returns `InvalidHeader`; Python raises `ValueError`; startup logs and skips the entry |
| Worker startup hook changes the MCP registry before the sink exists | The update waits in the bridge pending list |
| Signed A2A card differs per worker | Shared-memory workers withdraw it; Python serves it |
| Non-Vertebra ASGI server | `discovery_publish` returns `False`; Python routes serve |
| Free-threaded build | The document map is a `DashMap`; Python memo fields are replaced by single assignment |
| Symlink leaving an indexed root | Not indexed, served as a miss |
| Isolation off, no documents | One atomic load in `may_serve`; `frontend_assets` stays `None` |
| OAuth refresh cancelled mid-fetch | The in-flight entry is removed and waiters retry |

### 2.8 Alternatives Considered

- Carrying document bodies in `VERTEBRA_OFFLOAD_CONFIG`: rejected, because an environment string is size-limited and the ingress already imports the app.
- Sending full documents over the lease-table channel: rejected, because a frame holds 256 bytes and workers can disagree.
- Dropping the digit rule from the filename heuristic: rejected, because it marks ordinary names immutable.

## 3. Documentation & OKF Knowledge Plan

[6/6 files documented]

- `docs/reference/mcp.md` and `docs/usage/agent-protocols.md`: discovery documents are served by the ingress; Python routes cover other hosts (t06, t07).
- `docs/usage/native-webview.md`: asset index, streaming, and cache budget (t09, t10).
- `knowledge/architecture/http/protocol-and-offload-modules.md`: discovery contract and registration flow (t02, t04).
- `knowledge/domains/agent/mcp-and-a2a-protocol-harness.md`: published documents and the shared-memory withdraw rule (t06, t07).
- `knowledge/domains/framework/subdomains.md`: OAuth discovery rules and `ExpiringStore` (t11, t12).

## 4. Requirement-to-Task Traceability Matrix

| Requirement | Brief item | Tasks |
| --- | --- | --- |
| R9.1 | 1, 2 | t02 |
| R9.2 | 1, 2, 3 | t03, t04 |
| R9.3 | 1, 2, 3 | t05, t06, t07 |
| R9.4 | 1, 2, 3 | t05, t06, t07 |
| R9.5 | 4 | t08 |
| R9.6 | 4, 5 | t09 |
| R9.7 | 5 | t09 |
| R9.8 | 6 | t10 |
| R9.9 | 7 | t08 |
| R9.10 | 8 | t08, t09 |
| R9.11 | 9 | t12 |
| R9.12 | 10 | t11 |
| R9.13 | all | t01 and every task |

## 5. Implementation Plan

- [x] [843fb8ec] t01 — Static and discovery serving benchmark (tasks/t01-static-serving-bench.md)
- [x] [bd076ef6] t02 — Discovery cache document contract (tasks/t02-discovery-cache-contract.md)
- [x] [766d0986] t03 — Discovery publish bridge and binding (tasks/t03-discovery-publish-bridge.md)
- [x] [bd076ef6] t04 — Ingress startup read and change sink (tasks/t04-ingress-discovery-wiring.md)
- [x] [766d0986] t05 — Discovery document and app associations (tasks/t05-discovery-document-and-associations.md)
- [x] [766d0986] t06 — MCP discovery documents (tasks/t06-mcp-discovery-documents.md)
- [x] [766d0986] t07 — A2A agent card publication (tasks/t07-a2a-agent-card-publication.md)
- [x] [766d0986] t08 — Asset path rules and header constants (tasks/t08-asset-path-rules.md)
- [x] [766d0986] t09 — Startup asset index and SPA response (tasks/t09-asset-startup-index.md)
- [x] [bd076ef6] t10 — Streamed and cached asset bodies (tasks/t10-asset-body-streaming.md)
- [x] [b45d97e1] t11 — Expiry store and passkey options (tasks/t11-expiry-store-and-passkeys.md)
- [x] [b45d97e1] t12 — OAuth discovery single-flight (tasks/t12-oauth-discovery-single-flight.md)

Order and file ownership:

| Step | Tasks that may run together | Reason |
| --- | --- | --- |
| 1 | t01, t03, t11 | Disjoint files |
| 2 | t02, t12 | t02 follows t01; t12 follows t11 |
| 3 | t04, t05, t08 | t04 needs t02 and t03; t05 needs t03; t08 needs t01 |
| 4 | t06, t07, t09 | t06 and t07 need t05; t09 needs t04 and t08 |
| 5 | t10 | t10 needs t02 and t09 |

### Chapter Recovery Checkpoint

Run on a warm build directory. Rebuild the core extension first when any `.rs` file changed.

```bash
make dev-ext EXT=core
cargo test --manifest-path src/rs/Cargo.toml -p vertebra-http --lib -- discovery assets
cargo test --manifest-path src/rs/Cargo.toml -p vertebra-core --lib -- discovery
uv run --no-sync pytest src/py/tests/unit/server/test_discovery_documents.py src/py/tests/unit/framework/test_app_associations.py src/py/tests/unit/framework/test_expiry_store.py src/py/tests/unit/framework/test_passkeys.py src/py/tests/unit/framework/test_oauth_pkce.py -q
uv run --no-sync ruff check src/py/vertebra/server/_discovery.py src/py/vertebra/framework
```

## 6. Current State & Remaining Plan Snapshot

All twelve tasks are completed, in `843fb8ec`, `b45d97e1`, `766d0986`, `1210eaf4`, and `bd076ef6`. t02 and t04: `discovery_get` reads 1.6 percent and `discovery_not_modified` 6.1 percent above `dd43135e` (bound 15 percent), and `isolation_off_route_miss` 2.5 percent below (bound 5 percent), after `bd076ef6` removed the per-request lock and the 404 string allocations. t09 `frontend_miss` is 0.54 to 0.56 µs above the router-miss floor (bound 0.6 µs) and 37 percent of t01 (bound 40 percent). t10 first-burst RSS growth is 2.5 to 3.6 MiB above the 1.9 MiB small-file burst floor (bound 4 MiB). t11 `begin_authentication` saves 3.3 µs against the 2.4 µs round trip it removes. All six section 3 files are documented; the `knowledge/domains/framework/subdomains.md` update for the OAuth discovery rules and `ExpiringStore` is recorded in t05.

[^research]: [Branch hot-path and naming review](../../../../research/native-hot-paths_20261128.md), section 10.
[^root-spec]: [Native hot paths and protocol naming](../../spec.md).
[^topologies]: [Runtime topologies and Python embedding](../../../../knowledge/architecture/runtime/topologies-and-embedding.md).
[^hot-path]: [Hot-path caching and single-wake async dispatch](../../../../knowledge/patterns/python/hot-path-and-async-dispatch.md).
[^guidelines]: [Product and engineering guidelines](../../../../product/product-guidelines.md).
