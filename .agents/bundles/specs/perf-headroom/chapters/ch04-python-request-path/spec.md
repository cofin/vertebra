---
type: Spec
parent_flow: perf-headroom
chapter_id: ch04-python-request-path
title: Python Request Path
description: Plain JSON results skip the special-return ladder, query strings without escapes skip parse_qsl, compression resolves its backend on first use, and middleware, DI, the ASGI fastpath, and mounted apps drop repeated per-request work.
status: stable
state: planned
planning_status: complete
depends_on_chapters: [ch01-bench-baseline, ch07-bridge-submit-path]
replan_trigger: null
planning_quality: standard
planning_degraded_reason: null
plan_revision: 3
plan_commit: 4bec977f3
current_task: null
last_verified_checkpoint: null
last_reviewed_commit: null
generated: { by: flow/0.40.0, at: "2026-12-11T22:00:00Z" }
verified: [{ by: agent:code-reviewer, at: 2026-12-11T22:13:03Z, commit: 93a3ffab8 }]
sources:
  - id: headroom
    resource: repo:.agents/bundles/specs/perf-headroom/research/performance-headroom_20261211.md
    title: "Measured and estimated Python request-path savings"
  - id: responses
    resource: repo:src/py/vertebra/server/_responses.py::_dispatch_special_return
    title: "Special-return ladder, async submit, and coerced submit"
  - id: finalize
    resource: repo:src/rs/vertebra-py/src/asgi/finalize.rs::try_submit_native_special_checked
    title: "Rust return classification and the bound JSON encoder"
  - id: params
    resource: repo:src/py/vertebra/framework/params/_request.py::_parse_query_dict
    title: "Query string parsing"
  - id: builtin-mw
    resource: repo:src/py/vertebra/framework/middleware/_builtin.py::CompressionMiddleware
    title: "Python compression fallback"
  - id: dispatch
    resource: repo:src/py/vertebra/server/_dispatch.py::_compile_worker_middleware_pipeline
    title: "Worker middleware endpoint and batch dispatch"
  - id: json
    resource: repo:src/py/vertebra/utils/serializers/_json.py::encode_json_bytes
    title: "Default JSON encoding entry point"
  - id: di-context
    resource: repo:src/py/vertebra/framework/di/_context.py::DIContext
    title: "Request-scope DI context construction"
  - id: request-seeds
    resource: repo:src/py/vertebra/server/_args.py::_build_request_seeds
    title: "Per-route fixed seed key set"
  - id: mount
    resource: repo:src/py/vertebra/server/_vertebra_mount.py::MountedAppRunner
    title: "Mounted Vertebra app runner"
  - id: micro
    resource: repo:tools/benchmarks/micro.py
    title: "Python micro-benchmark harness"
  - id: bench-env
    resource: repo:.agents/bundles/specs/perf-headroom/chapters/ch01-bench-baseline/spec.md
    title: "Release Benchmark Environment"
  - id: ch07
    resource: repo:.agents/bundles/specs/perf-headroom/chapters/ch07-bridge-submit-path/spec.md
    title: "Chapter that edits the micro harness and hot-path tests first"
  - id: mount-pipeline
    resource: repo:src/py/vertebra/server/_mount_pipeline.py
    title: "Shared mount stream hand-off that reuses the worker middleware request runner"
tags: [performance, python, dispatch, middleware, benchmarks]
---

# Python Request Path

<!-- truth: start -->
- Exact `dict` and `list` results skip the special-return ladder in `_await_async_item` and `_submit_coerced`.
- A capped memo of plain-JSON types lets sync and async return classification skip the ladder for plain `msgspec.Struct` results too.
- The memo admits a type only when the full ladder, the sync predicate, and the Rust classifier all treat every instance as plain JSON.
- Query strings without `%` or `+` are split directly and return exactly what today's parsers return.
- `CompressionMiddleware` resolves its backend on the first eligible response and caches the result, including "no backend".
- Construction of `CompressionMiddleware` imports no compression module.
- `encode_json_bytes` calls the encoder directly only when the default serializer is exactly `JSONSerializer` with its original `encode_bytes`.
- Middleware endpoints build coercion partials only on error and skip no-op awaits for plain results.
- The wrapped ASGI fastpath calls the native `send_raw_response` directly.
- Compiled invokers build `DIContext` through a private constructor and a per-route `_ScopePlan`; `DIContext(...)` is unchanged.
- A mounted Vertebra app resolves each request's route once per nesting level.
- Fourteen new micro-benchmark cases give every task a before number; the harness then registers 33 cases.
- A change stays only if its median improves by more than the spread; otherwise it is restored and its result recorded.
- Every command runs inside the release environment from `.tmp/bench-env.sh`, never the shared `.venv`.
- Annotations on functions defined inside per-request or per-batch functions are quoted.
- The chapter starts after ch07; the mounted-app code it builds on is in the plan commit.
<!-- truth: end -->

## 1. Specification, Context & Provenance

Plain JSON responses, query strings, compressed responses, middleware, scoped DI, and mounted apps each repeat work per request that is fixed per type, per route, or per process [^headroom].
The measured items are the special-return ladder for exact `dict` and `list` results [^responses], query parsing [^params], and the compression backend lookup [^builtin-mw].
The estimated items are the middleware endpoints [^dispatch], default JSON encoding [^json], request-scope DI contexts [^di-context], and mounted-app routing [^mount].
New cases in the micro-benchmark harness [^micro] measure each of them before and after.

| Path | Today | Measured or estimated after |
| --- | --- | --- |
| Async or thread-offloaded `dict` result | 1.7 µs in the special-return ladder | About 0.03 µs |
| Query string, 1 / 2 / 4 parameters | 989 / 1,656 / 2,590 ns | 271 / 415 / 503 ns |
| zstd response on Python 3.12 | 75.8 µs failed import per response | One lookup on the first eligible response |
| brotli response, no brotli module | 35.9 µs per missing module per response | One lookup on the first eligible response |
| Sync `Struct` return classification | About 0.8 µs | About 0.07 µs (estimate) |
| App or route middleware request | 0.5 to 0.65 µs of avoidable work | Estimate |

The query and compression rows were timed in pure Python on 3.12. Every row follows the keep rule.

### Stack position and the mounted-app code

This chapter runs after ch07 in the linear stack [^ch07]. ch07:t01 adds two micro cases and a `_BenchItem` Struct to `tools/benchmarks/micro.py`, adds their names to `test_benchmarks_cli.py`, and drops `from __future__ import annotations` from both. ch07:t03 runs `test_hotpath_dispatch_and_freethreaded.py`. Tasks here that touch those files rebase on ch07's text.

The mounted-app work is in the plan commit. The symbols this chapter shares with it have this shape:

| Symbol | Shape at the plan commit | Task here |
| --- | --- | --- |
| `_responses.py::_stream_async_iterable` | One `active_submit` call ends the stream and carries trailers when the iterable has them; the module has no `from __future__ import annotations` | t06 skips its annotation step |
| `dispatch_batch` in `_dispatch.py` and `Worker` in `worker.py` | `_dispatch.py` has no `from __future__ import annotations`, but its four per-item and per-batch nested functions still carry unquoted annotations; `worker.py` keeps the import | t09 |
| `_dispatch.py::_run_worker_middleware_request` | Called from `worker.py`, `_vertebra_mount.py`, and `_mount_pipeline.py` [^mount-pipeline] | t10 |
| `_vertebra_mount.py::MountedAppRunner` | `handle` strips its prefix by slicing and resolves once; `_dispatch_endpoint` resolves again for every request that is not a route hit; `_child_for` delegates to `_route_matcher.mount_takes_precedence` | t03, t14 |

`Request.app` is in the plan commit: `ProxyHeadersMiddleware` and `_rebuild_request` in `_builtin.py` take the app from the incoming request, and `build_builtin_middlewares` takes no `app` argument. t05 edits `CompressionMiddleware` in the same file and t09 edits `worker.py`; neither touches those symbols.
Every task opens by re-reading its named symbols and stops for `/flow:revise` when a symbol has moved or changed shape.

## 2. Requirements, Concrete Contracts & Architecture

| ID | Requirement | Type |
| --- | --- | --- |
| R4.1 | `_await_async_item` and `_submit_coerced` send an exact `dict` or `list` straight to the JSON submit. | M |
| R4.2 | Query strings without `%` or `+` are parsed by a split path that returns exactly what `parse_qsl(keep_blank_values=True)` returns. | M |
| R4.3 | `CompressionMiddleware` resolves its backend module once, on the first eligible response, and caches the result. Nothing is imported at construction. | M |
| R4.4 | Sync return classification checks a capped memo of plain-JSON types first; the memo follows the full ladder's type-level verdict. | E |
| R4.5 | JSON response encoding reaches the default serializer's encoder without intermediate Python frames when the default serializer is exactly `JSONSerializer`; a subclass, a replaced method, or a reset of `JSONSerializer._default` is followed as today. | E |
| R4.6 | The middleware path builds coercion partials only on error, guards the storage-resolve await, and skips `inspect.isawaitable` for exact plain types. | E |
| R4.7 | The ASGI fastpath calls the native send directly. | E |
| R4.8 | Compiled invokers build `DIContext` through an internal fast constructor; `DIContext(...)` keeps its signature and behaviour. | E |
| R4.9 | A mounted Vertebra app resolves the route once per request per nesting level. | E |
| R4.10 | `tools/benchmarks/micro.py` gains cases for the middleware pipeline, the compression fallback, and query parsing. | |

### Plain-JSON type memo (`vertebra.server._responses`)

```python
_JSON_TYPE_MEMO_CAP: Final = 256
_PLAIN_JSON_TYPES: Final[dict[type, None]] = {dict: None, list: None}
_JSON_TYPE_VERDICTS: Final[dict[type, bool]] = {dict: True, list: True}
_JSON_TYPE_MEMO_LOCK: Final = threading.Lock()

def _plain_json_type_verdict(tp: type) -> bool: ...
def _note_json_type(tp: type) -> None: ...
```

- `_plain_json_type_verdict` returns `True` only for exact `dict`, exact `list`, and `msgspec.Struct` subclasses that pass all four checks below.
- A Struct subclass is rejected when it subclasses a `_DIRECT_SUBMIT_TYPES` member, subclasses `collections.abc.AsyncIterable`, has a non-`None` class attribute `to_fastpath_tuple`, or subclasses `BackgroundResponse` while `vertebra.framework.queues.background` is loaded.
- Each check reads only the class and its bases. A verdict is therefore type-level: every instance of the type takes the same branch of `_dispatch_special_return`, `_is_potential_special_return`, and `_runs_before_send`.
- Instance-level probes (`status`, `status_code`, tuple contents, dataclass instances) apply only to types the verdict rejects.
- The memo is full when `len(_JSON_TYPE_VERDICTS) >= _JSON_TYPE_MEMO_CAP`. The starting `dict` and `list` entries count, so a full memo holds `_JSON_TYPE_MEMO_CAP` verdicts in total and at most `_JSON_TYPE_MEMO_CAP - 2` learned ones.
- `_note_json_type(tp)` returns at once when `tp` is in `_JSON_TYPE_VERDICTS` or the memo is full. Otherwise it computes the verdict, takes the lock, re-checks both conditions, and stores the verdict. A `True` verdict also adds `tp` to `_PLAIN_JSON_TYPES`.
- The memo never evicts. When it is full, unseen types take today's ladder on every call and nothing is stored.
- Hot paths read `type(raw) in _PLAIN_JSON_TYPES` without a lock. Dict reads are atomic on GIL builds and lock-free on free-threaded builds; only the insert path takes the lock, so the cap holds exactly.
- `_dispatch.py` and `worker.py` (t09) and `_handler_spec.py` (t10) import `_PLAIN_JSON_TYPES` by name. A test that checks memo contents uses one fixture, `fresh_json_type_memo`, that puts the same fresh `{dict: None, list: None}` dict into `_responses`, `_dispatch`, `worker`, and `_handler_spec`, and a fresh `{dict: True, list: True}` verdict dict into `_responses`, so results do not depend on test order. t08 creates it for `_responses`, t09 adds `_dispatch` and `worker`, and t10 adds `_handler_spec` in the same task that adds that import.
- The JSON fall-through of each ladder calls `_note_json_type(type(raw))` only for `msgspec.Struct` instances, after the submit.
- Every memo type makes `_runs_before_send` return `True`, so a memo hit is reached only when no `before_send` hook is configured.
- Every memo type is also `NotSpecial` in the Rust classifier [^finalize]: `dict` and `list` match its first check, and a Struct without `to_fastpath_tuple` that is not a `BackgroundResponse` returns `NotSpecial`.

### Query fast path (`vertebra.framework.params._request`)

- `_parse_query_dict` and `_parse_query_multi_dict` keep their signatures, the `if not raw_query` check, the `lstrip("?")` step, and the `if not qs` check.
- When the stripped string contains neither `%` nor `+`, they split on `&`, skip empty pieces, and split each piece once with `partition("=")`.
- Otherwise they call `parse_qsl(qs, keep_blank_values=True)` as today.
- `;` is not a separator, matching `parse_qsl`'s default since Python 3.10.

### Compression backend (`vertebra.framework.middleware._builtin`)

- `CompressionMiddleware` gains a `_compress` slot of type `Callable[[bytes], tuple[str, bytes]] | None | EmptyType`. `__init__` sets it to `Empty` and imports nothing.
- The first response that passes every eligibility check and whose `accept-encoding` accepts the configured backend calls `_resolve_compressor(config)` and stores the result in `_compress`. Later responses read the slot.
- `_resolve_compressor` returns a compressor callable, or `None` when no backend module imports. A `None` result is cached like any other, so a missing module is looked up once per middleware instance.
- Fallback order is unchanged: gzip uses `gzip`; brotli tries `brotli`, then `brotlicffi`; zstd tries `compression.zstd`, then `zstandard`.
- With no backend, the response keeps its body and gains `Vary: Accept-Encoding`, as today.
- Two threads may resolve at once on a free-threaded build. Both compute the same result and the single slot write publishes it, so no lock is needed.
- No worker imports `brotli` or `zstandard` until a client asks for that encoding, so a free-threaded build does not enable the GIL at startup for an unused backend, and a backend that fails to import with an error other than `ImportError` fails the request that needs it, not startup.
- A backend module installed into a running process after the first eligible response is not picked up. No public name, response byte for a fixed environment, log line, or setting changes, so this meets the non-breaking rule.

### Default JSON encoding (`vertebra.utils.serializers._json`)

- `_ENCODE_BYTES: Final = JSONSerializer.encode_bytes` is bound once after the class body.
- `encode_json_bytes(data)` reads `serializer = JSONSerializer._default` and calls `JSONSerializer.default()` when it is `None`.
- When `type(serializer) is JSONSerializer and JSONSerializer.encode_bytes is _ENCODE_BYTES`, it returns `serializer._encoder.encode(data)`. Otherwise it returns `serializer.encode_bytes(data)`, which follows a subclass instance or a replaced method as today.

### DI fast constructor (`vertebra.framework.di._context`)

```python
class _ScopePlan:
    __slots__ = ("_registry", "_scope", "_scope_index", "_seed_keys", "_state")

    def __init__(
        self, registry: "DIRegistry", scope: str, scope_index: int, seed_keys: "frozenset[DependencyKey]"
    ) -> None: ...
    def state(self) -> "tuple[frozenset[DependencyKey], frozenset[DependencyKey] | None]": ...

class DIContext:
    @classmethod
    def _compiled(
        cls, plan: "_ScopePlan", parent: "DIContext | None",
        seeds: "Mapping[DependencyKey, Any] | None", request_params: "Mapping[ParamKey, Any] | None",
    ) -> "DIContext": ...
```

- Invoker builders create one `_ScopePlan` per route and scope. Building it reads nothing from the registry, so registration order and freeze timing stay as today.
- `_ScopePlan.state()` freezes the registry when needed on first call, as `DIContext.__init__` does. It then stores the scope's declared seeds and the declared keys missing from `seed_keys` (or `None`) as one tuple, so free-threaded readers see either nothing or the final pair.
- Precondition: every call passes seeds whose key set equals `plan.seed_keys` (`None` or empty when `seed_keys` is empty). `_compiled` takes the missing-seed set from the plan, not from the seeds passed. The precondition holds because `_args.py::_build_request_seeds` returns a fixed key set per route [^request-seeds]: its branches depend only on `seed_request`, `seed_route`, and `bound_route`, which are fixed when the route compiles.
- `_compiled` raises `DIContextClosedError` for a closed parent, adopts a non-empty exact `dict` seeds argument without copying, and skips `_infer_scope`, the parent missing-seed check (compiled invokers always allow lazy seeds), `scope_seeds`, and the missing-set comprehension.
- `_missing_seeds` is never mutated in place. `seed()` and `rebind_registry` replace it, so a shared per-route frozenset is copy-on-write.
- `seeds` builds its read-only view on first access and `seed()` clears it when it replaces the seed dict.
- `DIContext(...)` keeps its signature, validation, and errors.

### Mounted app resolution (`vertebra.server._vertebra_mount`)

- `_MOUNT_RESOLUTION: ContextVar[tuple[Request, RouteResolution] | None]` carries the first resolution from `handle` to `_dispatch_endpoint`. Today `handle` resolves the stripped path once and `_dispatch_endpoint` resolves it again for a 404, a 405, a discovery document, or a child mount.
- `handle` sets it only when the rebuilt request is not a plain route hit, and resets it after the pipeline returns or raises.
- `_dispatch_endpoint` reuses it only when the stored request is the same object it received. Middleware that passes a new request causes a fresh resolve, as today.

### Environment

Every verification block, benchmark run, and the chapter check starts from the worktree root with `source .tmp/bench-env.sh`, the release environment ch01 creates [^bench-env]. The interpreter is `"$PYO3_PYTHON"`; `uv run --no-sync` resolves to the same environment once the file is sourced. No command uses `.venv/bin/python`, `make dev`, `make dev-ext`, or `make install`. This chapter edits only Python, which the release environment imports from `src/py/vertebra`, so no task rebuilds an extension.

### Measurement protocol

Every performance task follows these steps and names its cases.

1. `source .tmp/bench-env.sh` on a quiet host.
2. One run is `"$PYO3_PYTHON" -c "from tools.benchmarks.micro import benchmark_<case> as b; s = b(iterations=20000); print(s.name, round(s.median_ns, 1), round(s.p99_ns, 1))"`.
3. After the annotation step passes, copy each source file the performance step edits to a `before/` scratch directory outside the repository.
4. After the performance step, copy the same files to an `after/` scratch directory.
5. Alternate before and after runs, copying the matching files into place before each run, until each side has five runs. Leave the after files in place.
6. Before and after are the medians of each side's five run medians. The spread is the larger of the two sides' maximum minus minimum.
7. The commit body records each case as `<case>: before <ns>, after <ns>, spread <ns>, Python <version>, kept|restored`.

Original-tree numbers are the five-run medians t01, t02, and t03 record before any source file in this chapter changes. t01 also records them for the existing cases `dispatch_compiled_batch`, `dispatch_compiled_async_batch`, `params_extract_invoke`, `di_guard_invoke`, and `serializers_msgpack_json`.

**Keep rule.** A change stays only if the median of its benchmark improves by more than the spread. Otherwise the task restores the before files, keeps its benchmark and every test that passes against the restored code, drops tests that name a symbol the restored code lacks, and records the measured result. A restored change completes its requirement.

### Annotation step

The first task that edits a file drops `from __future__ import annotations` from it. ch07:t01 drops it from `micro.py` and `test_benchmarks_cli.py`; ch07 may also drop it from `test_hotpath_dispatch_and_freethreaded.py`. A task that finds the import already gone records that and skips the step for that file.

The step quotes, whole unions included (for example `"DIContext | None"`), every annotation that names:

- a `TYPE_CHECKING`-only import;
- the enclosing class;
- a name defined later in the module. `_context.py::PreparedDIContext` annotates `DIContext`, defined below it; `_compiled(plan: "_ScopePlan")` needs quoting when `_ScopePlan` sits after `DIContext`.

It also quotes every annotation on a function defined inside a per-request or per-batch function. On Python 3.12 and 3.13 a `def` without the future import evaluates its annotations each time it runs; quoted annotations compile to one constant.

| File | Task | Nested functions to quote | Step 4 case | Does the case create a listed function? |
| --- | --- | --- | --- | --- |
| `server/_dispatch.py` (import already gone; quoting still applies) | t09 | `dispatch_batch._dispatch_sync_item`, `dispatch_batch._dispatch_rsgi_item`, `dispatch_batch._dispatch_wsgi_item`, and `_compile_worker_middleware_pipeline._worker_endpoint`, rebuilt per batch when `dispatch_batch` gets `app_middleware=` without `app_middleware_pipeline=` | `dispatch_compiled_thread_batch` | Yes: its `sync_thread` loop defines `_dispatch_sync_item` once per item. It creates none of the other three |
| `server/_fastpath.py` | t11 | `_fastpath_asgi_app._buffering_receive`, `_fastpath_asgi_app._tracked_send`, `_fastpath_asgi_app._replay_receive` (inside `wrap_asgi_fastpath`) | `asgi_fastpath_wrapped` | No: it takes the native-send, pre-buffered branch |
| `framework/di/_context.py` | t12 | `DIContext._resolve_plan_async._factory` | `di_scoped_guarded_invoke` | No: its provider is a sync generator, so `_factory` is never created |
| `utils/serializers/_json.py` | t07 | `_build_custom_encoder._enc_hook`, built per call for unhashable `type_encoders` | `serializers_msgpack_json` | No: it never calls `_build_custom_encoder` |

The other touched files define nested functions only in startup code or per-route builders (`worker.py`, `_handler_spec.py`, `_guards.py`, `_args.py`, `_request.py`) or none (`_responses.py`, which already lacks the import).

After the edit, the step runs, in order:

1. Mypy on the file and the module's tests.
2. For a file in the table, the nested-annotation check below with the file as its argument. This check is the proof that every listed nested function has quoted annotations.
3. For a file under `src/py/vertebra/server/` or `src/py/vertebra/framework/`: `uv run --no-sync pytest src/py/tests/unit/server src/py/tests/unit/framework -q -x` once. The release environment is Python 3.12, where builder closures in `_guards.py`, `_args.py`, and `_handler_spec.py` evaluate their annotations only when a route compiles, so Mypy and one test module alone miss a `NameError`.
4. For a file in the table, five runs of its step 4 case. The annotation step is done only when the median is not slower than the original-tree number by more than the spread. Only `dispatch_compiled_thread_batch` creates a listed function, so it is a direct comparison for `_dispatch_sync_item`: if it is slower, find the unevaluated annotation (`dis.dis` on the enclosing function shows a `LOAD_GLOBAL` or `LOAD_ATTR` before `MAKE_FUNCTION`) and fix it before the performance edit. The other three cases never create their file's nested functions, so their comparison guards only against a general regression from the edit; a slowdown there is traced and fixed before the performance edit, but its absence proves nothing about the nested annotations.

Nested-annotation check, with `CHECK_FILE` set to the task's file from the table:

```bash
"$PYO3_PYTHON" -I - "$CHECK_FILE" <<'EOF'
import ast
import sys

NESTED = {
    "src/py/vertebra/server/_dispatch.py": {"_dispatch_sync_item", "_dispatch_rsgi_item", "_dispatch_wsgi_item", "_worker_endpoint"},
    "src/py/vertebra/server/_fastpath.py": {"_buffering_receive", "_tracked_send", "_replay_receive"},
    "src/py/vertebra/framework/di/_context.py": {"_factory"},
    "src/py/vertebra/utils/serializers/_json.py": {"_enc_hook"},
}
for path in sys.argv[1:]:
    for node in ast.walk(ast.parse(open(path).read())):
        if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef)) and node.name in NESTED[path]:
            args = node.args.posonlyargs + node.args.args + node.args.kwonlyargs
            anns = [a.annotation for a in args if a.annotation is not None]
            anns += [node.returns] if node.returns is not None else []
            bad = [ast.unparse(a) for a in anns if not (isinstance(a, ast.Constant) and isinstance(a.value, str))]
            assert not bad, (path, node.name, bad)
print("nested annotations quoted")
EOF
```

Files already without the import are `_responses.py`, `_dispatch.py`, `_builtin.py`, `_vertebra_mount.py`, `test_dispatch.py`, `test_native_middleware_and_logging.py`, `test_vertebra_mount.py`, and `test_dispatch_handler_spec.py`.

### Non-Goals / Out-of-Scope

- Removing `_guard_native_coro` or `_try_submit_native_special_return` (ch10).
- Removing the `submit=` seam of `dispatch_batch` or the branches behind it. It stays (root Non-Goal); t02 and t06 to t09 benchmark and test through it.
- Rust classification probes and response copies in `vertebra-py` (ch07).
- Changing what a bare `TopicSubscription` or `GrpcResponseStream` does on the native sync batch path.
- Replacing the string-kind ladder in `_assemble_sync_args`; it measured 344 to 288 ns for three arguments.
- Caching compressor instances, or changing the Starlette extension's own gzip path.

### Failure Modes / Invariants

- A type outside the memo takes exactly today's ladder.
- A memo hit never changes the submitted bytes, status, headers, `before_send` behaviour, or completion callback.
- The query fast path is never taken for a string that contains `%` or `+`.
- A full memo holds exactly `_JSON_TYPE_MEMO_CAP` verdicts, `dict` and `list` included, under concurrent inserts.
- A request-scope context built by `_compiled` behaves like one built by `DIContext(...)` with the same arguments, including after `seed()`.
- A second request on the same route sees the full missing-seed set after the first request seeded some keys.
- Rust still finds `_is_background_response` and `_DIRECT_SUBMIT_TYPES` on `vertebra.server._dispatch`.
- Constructing `CompressionMiddleware` imports no compression module.

## 3. Documentation & OKF Knowledge Plan

- `knowledge/patterns/python/hot-path-and-async-dispatch.md` gains the plain-type guards, the memo and its admission rule, the query fast path, the compression backend resolution, the middleware trims, the DI fast constructor, and the mount resolution stash, each naming its benchmark case (ch04:t15). It rebases on ch09:t19's edits to the same file.
- `knowledge/testing/benchmarks-and-free-threaded.md` gains the new micro-benchmark case names and the corrected sample count (ch04:t15). It rebases on the edits ch01, ch02, ch06, ch07, and ch12 make to the same file. No results table and no throughput figure are added.
- No `docs/` page changes, because no public behaviour changes.

## 4. Requirement-to-Task Traceability Matrix

| Requirement | Tasks |
| --- | --- |
| R4.1 | ch04:t06, ch04:t08 |
| R4.2 | ch04:t04 |
| R4.3 | ch04:t05 |
| R4.4 | ch04:t08, ch04:t09 |
| R4.5 | ch04:t07 |
| R4.6 | ch04:t10 |
| R4.7 | ch04:t11 |
| R4.8 | ch04:t12, ch04:t13 |
| R4.9 | ch04:t14 |
| R4.10 | ch04:t01, ch04:t02, ch04:t03 |
| Knowledge rows | ch04:t15 |

## 5. Implementation Plan

- [ ] **ch04:t01** — Benchmarks for middleware, compression, and query parsing. ([t01-bench-middleware-compression-query.md](tasks/t01-bench-middleware-compression-query.md))
- [ ] **ch04:t02** — Benchmarks for Struct batches, thread-offloaded batches, and the wrapped ASGI fastpath. ([t02-bench-struct-and-fastpath.md](tasks/t02-bench-struct-and-fastpath.md))
- [ ] **ch04:t03** — Benchmarks for scoped DI and mounted apps. ([t03-bench-scoped-di-and-mount.md](tasks/t03-bench-scoped-di-and-mount.md))
- [ ] **ch04:t04** — Query strings without escapes skip `parse_qsl`. ([t04-query-split-fast-path.md](tasks/t04-query-split-fast-path.md))
- [ ] **ch04:t05** — Compression backend resolved on the first eligible response. ([t05-compression-backend-once.md](tasks/t05-compression-backend-once.md))
- [ ] **ch04:t06** — Exact `dict` and `list` skip the async and coerced ladders. ([t06-async-plain-json-guard.md](tasks/t06-async-plain-json-guard.md))
- [ ] **ch04:t07** — Default JSON encoding without intermediate frames. ([t07-json-encoder-direct.md](tasks/t07-json-encoder-direct.md))
- [ ] **ch04:t08** — Plain-JSON type memo on async and coerced submits. ([t08-plain-json-type-memo.md](tasks/t08-plain-json-type-memo.md))
- [ ] **ch04:t09** — Sync batch ladders check the memo first. ([t09-sync-ladder-memo.md](tasks/t09-sync-ladder-memo.md))
- [ ] **ch04:t10** — Middleware endpoints skip per-request partials and no-op awaits. ([t10-middleware-path-trims.md](tasks/t10-middleware-path-trims.md))
- [ ] **ch04:t11** — Wrapped ASGI fastpath calls the native send directly. ([t11-asgi-fastpath-native-send.md](tasks/t11-asgi-fastpath-native-send.md))
- [ ] **ch04:t12** — DI fast constructor and guarded invokers. ([t12-di-fast-constructor-guarded.md](tasks/t12-di-fast-constructor-guarded.md))
- [ ] **ch04:t13** — Unguarded scoped invokers use the DI fast constructor. ([t13-di-fast-constructor-unguarded.md](tasks/t13-di-fast-constructor-unguarded.md))
- [ ] **ch04:t14** — Mounted apps resolve each route once. ([t14-mount-single-resolve.md](tasks/t14-mount-single-resolve.md))
- [ ] **ch04:t15** — Knowledge chapters record the new paths and cases. ([t15-knowledge-rows.md](tasks/t15-knowledge-rows.md))

Chapter check:

```bash
source .tmp/bench-env.sh
uv run --no-sync ruff check src/py/vertebra/server/_responses.py src/py/vertebra/server/_dispatch.py src/py/vertebra/server/worker.py src/py/vertebra/server/_handler_spec.py src/py/vertebra/server/_fastpath.py src/py/vertebra/server/_guards.py src/py/vertebra/server/_args.py src/py/vertebra/server/_vertebra_mount.py src/py/vertebra/framework/params/_request.py src/py/vertebra/framework/middleware/_builtin.py src/py/vertebra/framework/di/_context.py src/py/vertebra/utils/serializers/_json.py tools/benchmarks/micro.py
uv run --no-sync mypy src/py/vertebra/server/_responses.py src/py/vertebra/server/_dispatch.py src/py/vertebra/server/worker.py src/py/vertebra/server/_handler_spec.py src/py/vertebra/server/_fastpath.py src/py/vertebra/server/_guards.py src/py/vertebra/server/_args.py src/py/vertebra/server/_vertebra_mount.py src/py/vertebra/framework/params/_request.py src/py/vertebra/framework/middleware/_builtin.py src/py/vertebra/framework/di/_context.py src/py/vertebra/utils/serializers/_json.py
uv run --no-sync pytest src/py/tests/unit/server/test_dispatch.py src/py/tests/unit/framework/test_params.py src/py/tests/unit/utils/test_serializers.py -q --tb=short
```

Benchmarks and the wider test modules run per task, not in this check.

## 6. Current State & Remaining Plan Snapshot

- State: planned. No task has started.
- The chapter waits for ch01's release environment and for ch07. The mounted-app code it builds on is in the plan commit.
- t01 to t03 add benchmarks and record original-tree numbers first. t04 to t07 are independent of each other. t08 to t15 follow the `depends_on` order in each worksheet.

[^headroom]: repo:.agents/bundles/specs/perf-headroom/research/performance-headroom_20261211.md
[^responses]: repo:src/py/vertebra/server/_responses.py::_dispatch_special_return
[^finalize]: repo:src/rs/vertebra-py/src/asgi/finalize.rs::try_submit_native_special_checked
[^params]: repo:src/py/vertebra/framework/params/_request.py::_parse_query_dict
[^builtin-mw]: repo:src/py/vertebra/framework/middleware/_builtin.py::CompressionMiddleware
[^dispatch]: repo:src/py/vertebra/server/_dispatch.py::_compile_worker_middleware_pipeline
[^json]: repo:src/py/vertebra/utils/serializers/_json.py::encode_json_bytes
[^di-context]: repo:src/py/vertebra/framework/di/_context.py::DIContext
[^request-seeds]: repo:src/py/vertebra/server/_args.py::_build_request_seeds
[^mount]: repo:src/py/vertebra/server/_vertebra_mount.py::MountedAppRunner
[^micro]: repo:tools/benchmarks/micro.py
[^bench-env]: repo:.agents/bundles/specs/perf-headroom/chapters/ch01-bench-baseline/spec.md
[^ch07]: repo:.agents/bundles/specs/perf-headroom/chapters/ch07-bridge-submit-path/spec.md
[^mount-pipeline]: repo:src/py/vertebra/server/_mount_pipeline.py
