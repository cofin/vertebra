---
type: Task
id: native-hot-paths:ch12:t06
chapter_id: ch12-a2a-native-grpc
title: Select the ingress binding in config and card
description: Add A2ABindingsConfig.grpc_ingress, mount the native gRPC routes from A2AHttpHandler.mount when it is set, advertise the GRPC interface, and reject it on the Litestar mount.
status: draft
state: completed
priority: high
verification_strategy: mount-and-card-unit-tests
worksheet_format: compact
depends_on: ["native-hot-paths:ch12:t05"]
read_set:
  - .agents/bundles/specs/native-hot-paths/chapters/ch12-a2a-native-grpc/spec.md
  - src/py/vertebra/agent/a2a/sdk.py
  - src/py/vertebra/agent/a2a/routes.py
  - src/py/vertebra/agent/a2a/__init__.py
  - src/py/vertebra/agent/plugin.py
  - src/py/vertebra/agent/a2a/grpc_routes.py
  - src/py/tests/unit/agent/test_a2a_http_bindings.py
files:
  - src/py/vertebra/agent/a2a/sdk.py
  - src/py/vertebra/agent/a2a/routes.py
  - src/py/vertebra/agent/a2a/__init__.py
  - src/py/vertebra/agent/plugin.py
tests:
  - src/py/tests/unit/agent/test_a2a_http_bindings.py
  - src/py/tests/unit/agent/test_a2a_grpc_binding.py
estimated_loc: 120
plan_revision: 1
plan_commit: null
commit: 9cfb5a8a
sources:
  - id: chapter-spec
    resource: .agents/bundles/specs/native-hot-paths/chapters/ch12-a2a-native-grpc/spec.md
    title: Chapter spec sections 2.4 and 2.7
tags: [a2a, grpc, configuration, agent-card]
---
# Select the ingress binding in config and card

## Objective & Scope Boundary

Let an application turn on ingress gRPC with one field, and keep the caller-managed `grpc.aio.Server` path as it is. These four files are also edited by ch01, ch04, and ch09; this task runs after them and adds only what is listed. Contracts are fixed in the chapter spec. [^chapter-spec]

## Bounded Read Manifest

- `sdk.py` — `A2ABindingsConfig`.
- `routes.py` — `A2AHttpHandler.__init__`, `_interfaces`, `mount`.
- `plugin.py` — `_build_a2a_handler`, `_mount_litestar_a2a`, and where `mount` receives `identity_source`.
- `__init__.py` — the lazy export table that lists `register_a2a_grpc`.

## Contracts & Edge Cases

`A2ABindingsConfig` gains `grpc_ingress: bool = False`. Its docstring states that the ingress needs HTTP/2, through TLS or `VERTEBRA_H2C=1`.

How the plugin chooses:

| `grpc_ingress` | `grpc_target` | Result |
| --- | --- | --- |
| false | unset | No gRPC interface |
| false | set | Card advertises `grpc_target`; the host runs `register_a2a_grpc` on its own server |
| true | unset | Native routes mounted; card advertises the request origin's authority (`host[:port]`) |
| true | set | Native routes mounted; card advertises `grpc_target` (for a public name behind a proxy) |

- `A2AHttpHandler.mount` imports `vertebra.agent.a2a.grpc_routes` only when `grpc_ingress` is true, then calls `mount_a2a_grpc(app, self.request_handler, identity_source=identity_source, require_auth=self.bindings.grpc_require_auth)`.
- `A2ABindingsConfig` also gains `grpc_require_auth: bool = False`, passed as `require_auth`. It mirrors the `require_auth` argument of `register_a2a_grpc`. `mount_a2a_grpc` raises `ValueError` when it is set without an identity source.
- `_interfaces` appends one `AgentInterface(protocol_binding="GRPC", protocol_version="1.0")` when either field enables gRPC. The authority comes from the origin `AgentCard._resolve_origin` already returns, with the scheme removed.
- `plugin._mount_litestar_a2a` raises `ValueError` when `grpc_ingress` is true. The message says the Litestar mount has no native route table and names `register_a2a_grpc`.
- `a2a_v03_only=True` with `grpc_ingress` is already rejected by the existing bindings conflict check.
- `__init__.py` exports `mount_a2a_grpc` lazily beside `register_a2a_grpc`.
- With `grpc_ingress` false, mount time and request paths are unchanged.

Repository rules: no inline `#` comments, Google-style docstrings, no `legacy`, `fallback`, `compat`, or `modern` in names.

## Test Matrix

| Test | File | Asserts |
| --- | --- | --- |
| `test_grpc_ingress_mounts_service_routes` | `test_a2a_http_bindings.py` | Eleven gRPC routes exist on the app after plugin mount |
| `test_grpc_ingress_off_registers_no_grpc_routes` | same | No path starts with `/lf.a2a.v1.A2AService/`; `vertebra.agent.a2a.grpc_routes` is not in `sys.modules` in a subprocess check |
| `test_card_advertises_ingress_authority` | same | GRPC interface url equals the request host and port |
| `test_card_prefers_configured_grpc_target` | same | GRPC interface url equals `grpc_target` |
| `test_litestar_mount_rejects_grpc_ingress` | same | `ValueError` that names `register_a2a_grpc` |
| `test_grpc_require_auth_needs_identity_source` | same | `ValueError` at mount |
| Existing grpcio binding test | `test_a2a_grpc_binding.py` | Unchanged and passing |

## Verification

```bash
uv run --no-sync pytest src/py/tests/unit/agent/test_a2a_http_bindings.py src/py/tests/unit/agent/test_a2a_grpc_binding.py -q
uv run --no-sync ruff check src/py/vertebra/agent
uv run --no-sync mypy src/py/vertebra/agent/a2a src/py/vertebra/agent/plugin.py
```

## Acceptance Criteria

- All six new tests pass and the grpcio test still passes.
- Measurement: `python -X importtime -c "import vertebra.agent.plugin"` before and after shows no added module when `grpc_ingress` is false. Record both totals in the commit message body.
- The card for an app with `grpc_ingress=True` validates against the SDK `AgentCard` type.

## Notes & Discoveries

Done. `A2ABindingsConfig` has `grpc_ingress` and `grpc_require_auth`; `A2AHttpHandler.mount` imports `grpc_routes` only when `grpc_ingress` is set; `_interfaces` advertises `grpc_target`, or the request authority under `grpc_ingress`; `_mount_litestar_a2a` rejects `grpc_ingress` naming `register_a2a_grpc`; `__init__.py` exports `mount_a2a_grpc` lazily.

Binding verification: `pytest test_a2a_http_bindings.py test_a2a_grpc_binding.py` (63 pass with the six new tests; the card test is parametrized over four rows), ruff clean, mypy clean on the files this task changes. ch06 t12 fixes the four `TopicSubscription` type errors in `agent/plugin.py`. `test_grpc_ingress_off_registers_no_grpc_routes` covers the no-import contract in a subprocess.

Request plumbing (ch04 t09 follow-up, coordinator requirement):

- `Request.from_parts` lowercases header names (`vertebra-py/src/request.rs`), so `Request.headers` keys are lowercase on every path; the HTTP/1.1, HTTP/2, and HTTP/3 ingress already delivers lowercase names. The native A2A endpoint no longer checks or lowercases keys.
- `mount` registers one endpoint per HTTP+JSON route template. Each endpoint closes over `_rest_resolver(method, template)` and calls `_handle_rest` directly, skipping `_resolve_rest`, path normalization, and `_route`. Bound-context inline reads skip the shared `resolve` coroutine. Discovery, JSON-RPC, 0.3, and `OPTIONS` keep the shared endpoint.
- Router-matched path parameters reach Python on `Request.path_params` in both topologies. `RouteMatch::encoded_params` (`vertebra-http/src/routing.rs`) encodes matchit's captures with `vertebra_core::transport::encode_path_params` (the compact header format) and skips mount catch-alls; `response.rs` stores them on `PendingRequest.path_params`. The SHM dispatcher writes them as a slab component after each body, and `TransportNode.path_params_len` takes the four padding bytes after `_pad`, so the node stays 56 bytes and their offset is `body_offset + body_len`. The bridge dispatcher passes them to `InProcessRequest.path_params_raw`. `BatchSnapshot::path_params_raw` reads them from every backing, and `validate_nodes` bounds-checks them. `Request.path_params` builds a new `dict` per access with values percent-encoded as in `path`, reusing one shared `str` per parameter name (`headers.rs::path_param_name`, at most 256 names); `Request.from_parts(..., path_params=...)` stands in for the router in tests. Caching the built dict on `Request` is not used: each hot path reads it once, and the cache added 26 ns to that first read.
- `_rest_resolver(method, template)` now reads `tenant`, `task_segment`, `task_id`, and `config_id` from `Request.path_params`, splits the raw task verb before unquoting (so `t%3Acancel` is `GetTask` for id `t:cancel`), and returns `None` (404) for a request without the template's parameters. The `_EndpointCapture` test double passes `RouterTable.match_with_params` captures through `path_params`.
- `Request.headers_dict()` returns the same dict as `headers.as_dict()` straight from the request slot, without the `Headers` view or its copy of the header bytes; the A2A endpoints call it. Both go through `headers.rs::compact_pairs_dict`, which uses interned keys for common lowercase header names, sizes dicts above five entries up front (`_PyDict_NewPresized`), and copies ASCII names and values into compact strings (`wire_str`, `PyUnicode_New` plus a byte copy; other bytes decode as UTF-8 with replacement).
- The REST operation binds `_handle_rest` and the inline-operation set once at mount, and reads the bound context through `current_agent_context()` only for inline operations.
- The Rust files above (`vertebra-core/src/transport/mod.rs`, `vertebra-core/src/bridge.rs` test, `vertebra-http/src/{batcher,response,routing,realtime}.rs`, `vertebra-http/src/dispatcher/{bridge,shm,types,tests}.rs`, `vertebra-py/src/{request,synthetic,headers}.rs`, struct-literal updates in core benches/tests, `ring_pair.rs`, `rsgi/http.rs`, and `vertebra-http/tests/it/*`) and `_vertebra.pyi` sit outside this worksheet's `files:` list; the coordinator brief assigned them.

Measured (`scratchpad/ch12/plumbing_bench2.py`, `GET /a2a/http/tenant-a/tasks/{id}` endpoint entry to `_handle_rest` entry with a stub, 50,000 calls, best of 7, release-built `_vertebra`, load average 6–15). Each real-`Request` call uses a fresh `Request` from `Request.from_parts` with six lowercase headers and two path parameters. HEAD `routes.py` is loaded from `git show HEAD:` into the same process:

| Request | HEAD `routes.py`, HEAD extension | HEAD `routes.py`, new extension | Router path parameters |
| --- | --- | --- | --- |
| Plain-attribute request (the 1.11 µs harness) | 1.05–1.06 µs | 0.99–1.01 µs | 0.66 µs |
| Fresh real `Request` | 1.47 µs | 1.28–1.30 µs | 0.94–0.97 µs |

Accessor cost on a fresh `Request` (`scratchpad/ch12/first_access.py`): `path_params` 175 ns before, 119 ns after; `headers.as_dict()` 457 ns before, 310 ns after; `headers_dict()` 225 ns. The debug build reads about 3.9 µs for the real `Request` because the accessors run unoptimized.

Verification: `cargo clippy -p vertebra-core -p vertebra-http -p vertebra-py --all-targets --features tls,http3,compression -- -D warnings` clean; `cargo test -p vertebra-core --features compression` (all pass, with `shm_batch_writer_places_path_params_after_each_body` and `path_params_past_the_slab_are_rejected`); `cargo test -p vertebra-http --lib -- dispatcher` (with `bridge_dispatch_carries_router_path_params_into_the_snapshot` and `shm_dispatch_carries_router_path_params_after_each_body`); `cargo test -p vertebra-http --test it -- dispatcher streaming_body grpc router server tls` (with `test_encoded_params_skip_mount_catch_alls` and `test_ingress_hands_matched_params_to_the_worker`); `mypy.stubtest vertebra._vertebra` clean; `pytest src/py/tests/unit/agent src/py/tests/unit/ffi test_grpc_service.py test_runner.py` pass, with `test_rest_endpoint_reads_router_matched_path_params` (eight cases) and `test_request_path_params_round_trip_through_the_slab`; live `test_a2a_grpc_ingress.py` and `test_vertebra_server.py` pass on a release `vertebra-server` built with the venv `PYO3_PYTHON`, with `test_http_json_routes_read_router_matched_path_params` in the embedded and SHM topologies.

- Remaining: none. The plumbing reads 0.94–0.97 µs with a fresh real `Request` and 0.66 µs with a plain-attribute request against the 1.0 µs bound. The binding-selection code is in `9ca1c7e4`.

[^chapter-spec]: [Chapter spec](../spec.md).
