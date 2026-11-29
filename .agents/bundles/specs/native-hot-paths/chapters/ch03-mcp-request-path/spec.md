---
type: Spec
flow_id: native-hot-paths
title: MCP request path
description: Remove per-request rebuilds, scans, client churn, and synchronous cache I/O from the MCP server, client, and stdio bridge, and maintain the schema digest in Rust.
status: draft
state: active
planning_quality: standard
planning_degraded_reason: null
has_chapters: false
parent_flow: native-hot-paths
chapter_id: ch03-mcp-request-path
planning_status: complete
depends_on_chapters: [ch01-protocol-naming, ch02-sse-framing-and-broker]
replan_trigger: null
plan_revision: 1
plan_commit: null
current_task: "native-hot-paths:ch03:t02"
last_verified_checkpoint: null
last_reviewed_commit: null
generated: {by: flow/0.35.0, at: "2026-11-29T03:40:00Z"}
verified: []
sources:
  - id: research
    resource: .agents/bundles/research/native-hot-paths_20261128.md
    title: Branch hot-path and naming review, section 4
  - id: root-spec
    resource: .agents/bundles/specs/native-hot-paths/spec.md
    title: Native hot paths and protocol naming root spec
  - id: guidelines
    resource: .agents/bundles/product/product-guidelines.md
    title: Product and engineering guidelines
  - id: mcp-service
    resource: src/py/vertebra/agent/mcp/service.py::MCPCore
    title: MCP protocol engine
  - id: rust-agent
    resource: src/rs/vertebra-py/src/agent.rs::SchemaDigestCache
    title: Rust schema digest cache and JSON-RPC frame classifier
  - id: cache-store
    resource: src/py/vertebra/cache/_async.py::AsyncCacheStore
    title: Asynchronous cache store API
  - id: native-stepper
    resource: src/rs/vertebra-py/src/asgi.rs::drive_native_batch
    title: Eager native coroutine stepping
tags: [performance, mcp, rust-boundary, caching, sessions, tasks]
---
# MCP request path

<!-- truth: start -->
An MCP request does work proportional to the request, not to the catalog, the session count, or the task count.
`SchemaDigestCache` keeps the combined digest current on `put`, and `combined_etag` reads a stored string.
List endpoints serve cached page bytes per visibility key and answer `304` before building a body.
Skill packages are built once per catalog change.
Session and task stores expire lazily, keep owner indexes, and reach shared caches only through awaited calls with atomic `incr` and `add` claims.
`MCPStreamableHttpClient` and `MCPToolBridge` hold one pooled `httpx2` client behind `_http_client()`.
The stdio bridge decodes each line once and keeps one connection.
The forced task yield before MCP dispatch stays for requests that reach user code, because the native stepper does not isolate context variables.
No task is deferred.
<!-- truth: end -->

## 1. Specification, Context & Provenance

### 1.1 Problem and objective

The review brief lists thirteen MCP request-path findings and three correctness notes. [^research] Each one maps to a task in section 4. The chapter fulfils root requirement R3 and the R13 evidence rule. [^root-spec]

### 1.2 Baseline

Work starts after ch01 renames MCP symbols and ch02 delivers byte framing for `SseFrame`. This spec uses the ch01 names: stateless mode for `2026-07-28`, session mode for older revisions.

Baseline timings from the brief, debug extension, CPython 3.12:

| Path | Cost |
| --- | --- |
| `tools/call` through `MCPCore.handle`, 40 tools | 59 µs |
| `tools/list`, 40 tools | 110 µs |
| `server/discover` | 35 µs |
| Skill package rebuild, 20 skills × 11 files | 0.5–3.9 ms |
| Client construction per outbound call | 4.7 ms |
| `inspect.signature` per dispatch | 6.8 µs |
| `combined_etag` at 2000 tools | 282 µs |
| Task prune scan at 5000 tasks | 314 µs |
| Session prune at 10k sessions | 339 µs |
| Template regex compile at 30 templates | 34 µs |

### 1.3 Verified code facts

Every finding was checked against the code at `dd43135e`. Three facts change how a fix is shaped.

- `AsyncCacheStore` offers `get`, `set`, `add`, `delete`, `touch`, `incr`, `get_many`, `set_many`, `delete_many`, and `delete_prefix`. It has no set, list, or key-scan operation. `add` and `incr` are the atomic primitives. `get_many` issues one `GET` per key on remote drivers. [^cache-store]
- The native ingress steps each handler coroutine once with `PyIter_Send`, outside any task and without a private `contextvars.Context`. [^native-stepper] `_enter_request_task` yields only in that case. The yield is required before any `anyio` primitive and before `bind_agent_context`, or one caller's context leaks into the next request.
- `combined_etag` chains FNV over keys in sorted order, so it cannot be updated in place. The digest formula changes to an order-independent sum. [^rust-agent]

### 1.4 Knowledge and skills

Read `knowledge/patterns/python/hot-path-and-async-dispatch.md`, `knowledge/patterns/rust/ffi-and-gil-discipline.md`, and `knowledge/domains/agent/mcp-and-a2a-protocol-harness.md`. Use `.agents/skills/python-framework` and `.agents/skills/pyo3-bridge`. [^guidelines]

## 2. Requirements, Concrete Contracts & Architecture

### 2.1 Requirements

| Id | Brief item | Requirement |
| --- | --- | --- |
| M1 | 1 | Skill packages are built once per catalog change; frontmatter is parsed once per skill version. |
| M2 | 2 | Each MCP client and tool bridge instance holds one pooled `httpx2` client, closed in `aclose`. |
| M3 | 3 | Handler and callback call shapes are computed at registration. |
| M4 | 4 | The combined digest is maintained on `put`; the registry ETag is read only in cacheable branches. |
| M5 | 5 | List endpoints build and encode a page once per visibility key and decide `304` first. |
| M6 | 6 | Task stores expire without scans, index by owner, use awaited atomic cache calls, and wake waiters without a 20 ms poll. |
| M7 | 7 | Headers are lowered once, one `AgentContext` is built per request, and the task yield is skipped for synchronous rejections. |
| M8 | 8 | Session lookups do not scan; `log` visits open streams, not all sessions. |
| M9 | 9 | Resource templates are compiled at registration. |
| M10 | 10 | A Struct tool result is encoded once. |
| M11 | 11 | Verified tokens and identity assertions are cached for a short bounded time. |
| M12 | 12 | The stdio bridge decodes each line once, keeps one connection, and reads SSE without a thread hop per line. |
| M13 | 13 | The event key scope is encoded through `vertebra.utils.serializers`. |
| M14 | notes | `_emit_list_changed` selects targets without private task-store state; the dead classifier variable is removed; the classifier docstrings match its behavior. |
| M15 | section 3 | MCP publish sites build frames from bytes and emit worker-unique event ids. |

### 2.2 Contract: combined digest

Owner: t01. Rust and Python implementations produce identical values.

```text
contribution(key, digest) = fnv1a_64(key_utf8 ++ digest.to_le_bytes())
combined                  = wrapping sum of contribution over all entries
combined_etag()           = format!("\"W/{:016x}\"", combined)
```

Replacing a key subtracts its old contribution and adds the new one. An empty cache returns `"W/0000000000000000"`. The public signatures in `_vertebra.pyi` stay as they are.

### 2.3 Contract: frame classifier

Owner: t01. `classify_jsonrpc_frame(payload: bytes) -> tuple[int, str | None, str | None]` keeps its signature. It reads `method`, `id`, and the presence of `result` and `error`, and skips every other value with `IgnoredAny` from `serde`. It builds no JSON value tree.

| Input | Result |
| --- | --- |
| Leading `[` | `(2, None, None)` without parsing |
| Not `{` or `[` | `ValueError` |
| Invalid JSON or trailing bytes | `ValueError` |
| `method` and `id` present | `(1, method, id_text)` |
| `method` only | `(0, method, None)` |
| `result` or `error` present, no `method` | `(3, None, id_text)` |
| None of these | `(1, None, id_text)` |
| `id` is a string | its text |
| `id` is a number | its JSON text |
| `id` is `null` | `"null"` |
| `id` is an array, object, or boolean | `ValueError` |
| Duplicate `method`, `id`, `result`, or `error` key | `ValueError` |

Payloads of 64 KiB or more parse inside `py.detach`. Smaller payloads parse with the GIL held.

### 2.4 Contract: call shapes

Owner: t02, module `vertebra/agent/core/jsonrpc.py`.

```python
class CallableShape(msgspec.Struct, frozen=True, gc=False):
    positional: tuple[str, ...]
    has_varargs: bool
    parameters: frozenset[str]
    context_names: tuple[str, ...]

def callable_shape(fn: Callable[..., Any]) -> CallableShape: ...
```

`callable_shape` calls `inspect.signature` once and returns an empty shape when the signature is unavailable. `context_names` holds parameters named `context` or annotated with a class named `AgentContext`. `JSONRPCRouter.register` stores the shape beside the handler. `SkillCatalog.add_listener`, `ToolRegistry.register_completion`, and `MCPCore.__init__` (for `subscription_authorizer`) store shapes the same way.

### 2.5 Contract: cache slot index

Owner: t05, module `vertebra/agent/mcp/_cache_index.py`. Consumers: t06, t08.

```python
class CacheSlotIndex:
    def __init__(
        self,
        store: AsyncCacheStore,
        name: str,
        *,
        horizon_s: float,
        buckets: int = 16,
        clock: Callable[[], float] = time.time,
    ) -> None: ...
    async def append(self, member: str) -> SlotPosition: ...
    async def members(
        self, *, after: SlotPosition | None = None, limit: int | None = None
    ) -> list[tuple[SlotPosition, str]]: ...
    async def count(self) -> int: ...
    async def mark_removed(self, position: SlotPosition) -> None: ...

class SlotPosition(msgspec.Struct, frozen=True, gc=False, array_like=True):
    bucket: int
    slot: int

CLAIM_LEASE_S: float = 5.0
CLAIM_WRITE_WINDOW_S: float = CLAIM_LEASE_S / 2

async def claim_revision(store: AsyncCacheStore, key: str, revision: int, *, ttl: float) -> bool: ...
```

Keys under `name`: `{bucket}:n` is the slot counter, `{bucket}:x` counts removals, `{bucket}:{slot}` holds one member. `bucket` is `floor(now / (horizon_s / buckets))`.

- `append` runs `incr` on the counter, sets the member key, and calls `touch` on the counter when `incr` returns 1. Counter and member keys live `horizon_s` plus two bucket widths.
- `members` reads counters from the current bucket back over the horizon and returns members newest first. A missing member key is skipped.
- `count` returns the sum of slot counters minus removal counters over the horizon. It can exceed the live count by at most one bucket of expired members.
- `claim_revision` is a lease: `store.add(f"{key}:rev:{revision}", b"1", ttl=min(ttl, CLAIM_LEASE_S))`. A claim abandoned by a stopped worker blocks that revision for at most `CLAIM_LEASE_S`. A loser reloads and retries at most three times.
- The store has no conditional write, so the holder fences itself in four steps: (1) read a clock, then claim; (2) on success reload the record and write nothing when its revision is not `revision - 1`; (3) issue the write only within `CLAIM_WRITE_WINDOW_S` of the clock reading; (4) treat a write that returns `CLAIM_LEASE_S` or later after the reading as unconfirmed and apply the change again to the stored record. Each failed step starts over from a reload. Two holders can store the same revision only when one write stays in flight longer than `CLAIM_LEASE_S - CLAIM_WRITE_WINDOW_S`.

No method reads a list, rewrites it, and stores it back.

### 2.6 Contract: session stores

Owner: t06. Method names and return types stay. Two additions:

```python
async def log_levels(self, session_ids: Sequence[str]) -> dict[str, MCPLogLevel]: ...
```

`MCPSession` gains `revision: int = 0`.

- `MCPSessionStore` guards state with `threading.Lock` held only across synchronous sections. Sessions have a fixed lifetime, so insertion order is deadline order. Each call pops expired entries from the front and stops at the first live one.
- `CacheMCPSessionStore` holds no store-wide lock. `create` checks capacity with `CacheSlotIndex.count`. `update` uses `claim_revision`. Each subscribed URI has a `CacheSlotIndex` named by the SHA-256 of the URI; `subscribed_session_ids` filters members against live session records.

### 2.7 Contract: task stores

Owner: t07 and t08. The store API is asynchronous.

```python
class MCPTaskStore:
    async def create(self, tool_name: str, owner_id: str | None, ttl_ms: int | None = None,
                     poll_interval_ms: int | None = None, *, notification_session: str | None = None) -> TaskRecord: ...
    async def get(self, task_id: str, owner_id: str | None = _UNSCOPED_OWNER) -> TaskRecord: ...
    async def list_for_owner(self, owner_id: str | None, cursor: str | None = None,
                             limit: int = 50) -> tuple[list[TaskRecord], str | None]: ...
    async def require_input(self, task_id: str, input_requests: dict[str, dict[str, Any]],
                            status_message: str | None = None) -> TaskRecord: ...
    async def submit_input(self, task_id: str, owner_id: str | None, inputs: dict[str, Any]) -> TaskRecord: ...
    async def submit_input_responses(self, task_id: str, owner_id: str | None, responses: Mapping[str, Any],
                                     validate: Callable[[dict[str, Any], Any], dict[str, Any]]) -> TaskRecord: ...
    async def cancel(self, task_id: str, owner_id: str | None = None, reason: str | None = None) -> TaskRecord: ...
    async def cancel_if_active(self, task_id: str, owner_id: str | None = None,
                               reason: str | None = None) -> tuple[TaskRecord, bool]: ...
    async def complete(self, task_id: str, result: dict[str, Any]) -> TaskRecord: ...
    async def fail(self, task_id: str, error: dict[str, Any]) -> TaskRecord: ...
    async def prune_expired(self) -> int: ...
```

`wait_for_result`, `wait_for_input`, and `enqueue_execution` keep their signatures. `TaskRecord` gains `revision: int = 0`.

- In memory: a min-heap of `(deadline_ms, task_id)` drives expiry, and `dict[owner_id, dict[task_id, None]]` drives listing. State is guarded by `threading.Lock` across synchronous sections only.
- `CacheMCPTaskStore` takes an `AsyncCacheStore`. Item keys carry the remaining TTL. The owner index is a `CacheSlotIndex`. Every transition claims `revision + 1` with `claim_revision`. `atomic_transitions` is true for memory, SHM, Valkey, and Redis URLs and false for object-store URLs.
- Waiters in the same process wake on the transition. A waiter for a task changed by another worker polls with a delay that doubles from 20 ms to `poll_interval_ms`.

### 2.8 Contract: catalog page cache

Owner: t09, module `vertebra/agent/mcp/_catalog_pages.py`.

```python
class CatalogPage(msgspec.Struct, frozen=True, gc=False):
    body: bytes
    digest: bytes

class CatalogPageCache:
    def __init__(self, capacity: int = 256) -> None: ...
    def get(self, key: Hashable) -> CatalogPage | None: ...
    def put(self, key: Hashable, body: bytes) -> CatalogPage: ...
    def clear(self) -> None: ...

def page_etag(page: CatalogPage, owner: str | None) -> str: ...
```

`body` is the encoded JSON-RPC `result` object. `digest` is its SHA-256. `page_etag` hashes the owner key and the digest and returns the first 24 hex characters in quotes. The cache is an LRU guarded by `threading.Lock`.

The key is `(method, protocol_version, cursor, private, apps_enabled, audience, active_binding_ids)`. A request bypasses the cache when any of these holds: a catalog scope applies, an active binding defines `project_tool`, skills are protected by an authorizer, or `params` carries a field other than `cursor` and `_meta`.

Registry and skill-catalog listeners clear the cache. A cached page is written into the response envelope as `msgspec.Raw`, so the page is encoded once.

### 2.9 Contract: request plumbing

Owner: t10, modules `vertebra/agent/core/context.py`, `vertebra/agent/mcp/routes.py`, `vertebra/agent/mcp/service.py`.

```python
class LoweredHeaders(dict[str, str]):
    duplicates: frozenset[str]
    @classmethod
    def from_pairs(cls, pairs: Iterable[tuple[str, str]], *, lowered: bool = False) -> Self: ...

async def enter_request_task() -> None: ...
```

- `AgentContext.from_headers` accepts `metadata` and skips lowering when it receives `LoweredHeaders`.
- `MCPCore.handle(request, *, adopt_context: bool = False)` uses the passed context without copying when `adopt_context` is true.
- `MCPCore.reject_early(method: str, headers: LoweredHeaders) -> MCPHttpResponse | None` is synchronous. It returns the response for a disallowed host or origin, an unsupported `MCP-Protocol-Version`, and `GET` or `DELETE` in stateless mode. `_handle_http` calls it first, so there is one implementation.
- The mount builds `LoweredHeaders` once, calls `reject_early`, and awaits `enter_request_task()` only when it returns `None`.

### 2.10 Contract: outbound clients

Owner: t13.

- `MCPStreamableHttpClient._http_client()` returns the injected client, or one `httpx2.AsyncClient` per running event loop created on first use. `aclose` ends the session and closes every client the instance created.
- `MCPToolBridge(card, *, transport=None, prefix=None, endpoint=None, client=None, dialect="1.0", tenant="")` is an instance with `tools: list[Tool]`, `aclose()`, and async context-manager support. It owns one pooled client behind `_http_client()` when neither `transport` nor `client` is given.
- `MCPToolBridge.from_agent_card` and `a2a_card_to_mcp_tools` return `list[Tool]` and require `transport` or `client`. Without either they raise `ValueError` that names `MCPToolBridge(card)`.
- No module imports `httpx`.

### 2.11 Caller to collaborator map

Native ingress → `MCPHttpMount` transport (lower headers once, early rejection, task entry) → `MCPCore.handle` (admission, page cache, dispatch) → `JSONRPCRouter` (stored call shape) → handler → registry, skill index, session store, task store → `AsyncCacheStore` or `SchemaDigestCache`.

### 2.12 Edge cases

| Case | Required behavior |
| --- | --- |
| Two workers create tasks for one owner at once | Both appear in `tasks/list`; neither index write is lost |
| Two workers complete and cancel one task at once | One transition wins; the other returns the stored terminal record |
| Session expires between lookups | Next lookup returns `None`; no scan runs |
| Skill catalog changes during a request | The next request rebuilds the index; no request sees a half-built index |
| Tool registered after a cached page | The next `tools/list` carries the new tool and a new ETag |
| Protected skills configured | No shared page cache for skill-bearing lists; authorization runs per request |
| Client used from two event loops | Each loop gets its own pooled client |
| Free-threaded build | Store and cache state is guarded by `threading.Lock`; no `anyio.Lock` guards synchronous state |
| Shared stream broker with A2A streams | MCP list-changed frames reach MCP session streams only |
| Token revoked | Server accepts it for at most the configured cache time |

### 2.13 Alternatives considered

- Keep the sorted FNV chain and cache the string until the next `put`. Rejected: the brief asks for maintenance on `put`, and the sum keeps `put` at one map operation.
- Keep the synchronous task-store API and run cache calls in threads. Rejected: one thread hop per call costs more than the call.
- Remove the task yield for all requests. Rejected: the native stepper shares one context across stepped coroutines, so an early `bind_agent_context` leaks identity.

## 3. Documentation & OKF Knowledge Plan

[4/4 files documented]

- `docs/reference/mcp.md` — asynchronous task-store methods, token cache option, `MCPToolBridge` lifecycle.
- `docs/reference/agent.md` — `MCPToolBridge` instance use and `aclose`.
- `knowledge/domains/agent/mcp-and-a2a-protocol-harness.md` — cache slot index, page cache, lazy expiry, digest formula.
- `knowledge/patterns/python/hot-path-and-async-dispatch.md` — why MCP dispatch enters a task before binding context.

## 4. Requirement-to-Task Traceability Matrix

| Requirement | Tasks |
| --- | --- |
| M1 | t03 |
| M2 | t13 |
| M3 | t02, t03, t04, t12 |
| M4 | t01, t09 |
| M5 | t04, t09 |
| M6 | t05, t07, t08 |
| M7 | t10 |
| M8 | t06, t11 |
| M9 | t04 |
| M10 | t12 |
| M11 | t14 |
| M12 | t15 |
| M13 | t16 |
| M14 | t01, t11, t12 |
| M15 | t11 |
| R13 evidence | every task records a before and after measurement and a public-seam test |

## 5. Implementation Plan

Tasks that edit `agent/mcp/service.py` run in this order: t07, t08, t09, t10, t11, t12.

- [x] [b45d97e1] t01 — Maintain the combined digest on put and skip-parse frames (tasks/t01-schema-digest-and-frame-classifier.md)
- [~] t02 — Compute JSON-RPC call shapes at registration (tasks/t02-jsonrpc-call-shapes.md)
- [x] [11dfa042] t03 — Cache the skill package index per catalog change (tasks/t03-skill-package-index.md)
- [x] [11dfa042] t04 — Cache registry listings and compile templates once (tasks/t04-registry-catalog-caches.md)
- [x] [11dfa042] t05 — Add the cache slot index (tasks/t05-cache-slot-index.md)
- [x] [11dfa042] t06 — Expire sessions lazily and index them atomically (tasks/t06-session-store-expiry-and-index.md)
- [x] [11dfa042] t07 — Make the task store asynchronous and indexed (tasks/t07-task-store-async-and-indexes.md)
- [x] [11dfa042] t08 — Move the cache task store to atomic awaited calls (tasks/t08-cache-task-store-atomic.md)
- [x] [11dfa042] t09 — Serve list pages from cached bytes and decide 304 first (tasks/t09-catalog-page-cache.md)
- [x] [11dfa042] t10 — Lower headers once and build one context per request (tasks/t10-request-plumbing.md)
- [x] [11dfa042] t11 — Fix stream publish targets, log fan-out, and framing (tasks/t11-stream-publish-targets-and-framing.md)
- [x] [11dfa042] t12 — Encode tool output once and store callback shapes (tasks/t12-tool-output-and-callback-shapes.md)
- [x] [b45d97e1] t13 — Pool outbound clients on httpx2 (tasks/t13-outbound-client-pooling.md)
- [x] [b45d97e1] t14 — Cache verified tokens and identity assertions (tasks/t14-auth-verification-caches.md)
- [x] [11dfa042] t15 — Decode once and keep one connection in the stdio bridge (tasks/t15-stdio-bridge-single-decode.md)
- [x] [11dfa042] t16 — Encode the event key scope through serializers (tasks/t16-events-key-encoding.md)

### Chapter Recovery Checkpoint

Runs in under 60 seconds after `make dev` has rebuilt the core extension once.

```bash
make lint-py
uv run --no-sync pytest src/py/tests/unit/agent/test_mcp_core_and_plugin.py src/py/tests/unit/agent/test_mcp_tasks_wire.py src/py/tests/unit/agent/test_mcp_protocol_sessions_and_sse.py src/py/tests/unit/agent/test_mcp_native_mount.py -q
cargo test --manifest-path src/rs/Cargo.toml -p vertebra-py agent::
```

## 6. Current State & Remaining Plan Snapshot

Fifteen of sixteen tasks are completed, in `b45d97e1` and `11dfa042`, with docs in `7c1af26d`. t02 is in progress: its 5 µs saving bound exceeds the whole pre-change dispatch (4.41 µs; now 0.53 µs), so `/flow:revise ch03-mcp-request-path` restates the bound before the task closes. ch07 replaces the t13 `httpx2` pool with the native client.

[^research]: [Branch hot-path and naming review](../../../../research/native-hot-paths_20261128.md), section 4 and section 3 bullets that cite `mcp/service.py`.
[^root-spec]: [Root spec](../../spec.md), requirements R3 and R13.
[^guidelines]: [Product and engineering guidelines](../../../../product/product-guidelines.md).
[^mcp-service]: `src/py/vertebra/agent/mcp/service.py` — `MCPCore`.
[^rust-agent]: `src/rs/vertebra-py/src/agent.rs` — `SchemaDigestCache` and `classify_jsonrpc_frame`.
[^cache-store]: `src/py/vertebra/cache/_async.py` — `AsyncCacheStore`.
[^native-stepper]: `src/rs/vertebra-py/src/asgi.rs` — `drive_native_batch`, `step_coro_once`, `SteppedCoroutine`.
