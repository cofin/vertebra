---
type: Task
id: native-hot-paths:ch12:t06
chapter_id: ch12-a2a-native-grpc
title: Select the ingress binding in config and card
description: Add A2ABindingsConfig.grpc_ingress, mount the native gRPC routes from A2AHttpHandler.mount when it is set, advertise the GRPC interface, and reject it on the Litestar mount.
status: draft
state: pending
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
commit: null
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

[^chapter-spec]: [Chapter spec](../spec.md).
