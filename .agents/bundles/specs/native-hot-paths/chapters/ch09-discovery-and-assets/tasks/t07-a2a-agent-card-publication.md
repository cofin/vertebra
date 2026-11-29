---
type: Task
id: native-hot-paths:ch09:t07
chapter_id: ch09-discovery-and-assets
title: A2A agent card publication
description: Publish origin-fixed A2A agent cards as discovery documents at mount and remove the unused duck-typed cache hook.
status: draft
state: pending
priority: medium
verification_strategy: unit-test
worksheet_format: compact
depends_on: ["native-hot-paths:ch09:t05"]
read_set:
  - src/py/vertebra/agent/a2a/routes.py
  - src/py/vertebra/agent/a2a/models.py
  - src/py/vertebra/server/_discovery.py
  - src/py/tests/unit/agent/test_a2a_protocol.py
  - src/py/tests/unit/agent/test_a2a_http_bindings.py
  - .agents/bundles/specs/native-hot-paths/chapters/ch04-a2a-request-path/spec.md
files:
  - src/py/vertebra/agent/a2a/routes.py
tests:
  - src/py/tests/unit/agent/test_a2a_protocol.py
  - src/py/tests/unit/agent/test_a2a_http_bindings.py
estimated_loc: 90
plan_revision: 1
plan_commit: null
commit: null
sources:
  - id: research
    resource: .agents/bundles/research/native-hot-paths_20261128.md
    title: Branch hot-path and naming review, section 10 item 3
tags: [discovery, a2a, python-framework]
---
# t07 — A2A agent card publication

## Objective & Scope Boundary

`A2AHttpHandler.register_in_discovery_cache` exists but nothing calls it, so every card GET runs in Python. [^research] After this task a card whose origin is fixed is published at mount and served by the ingress. Cards whose origin depends on request headers stay on the per-origin memo that ch04 builds. This task does not change that memo.

## Bounded Read Manifest

- `routes.py`: `A2AHttpHandler.__init__`, `mount`, `route_bindings`, `register_in_discovery_cache`, `_card_bytes`, the card branch of `handle_request`, `_VERSION_HEADER`.
- `models.py::AgentCard.has_explicit_interfaces` and `_resolve_origin`.
- The ch04 chapter spec, for the name of its per-origin card memo.

## Contracts & Edge Cases

Replace `register_in_discovery_cache(cache: Any)` with:

```python
def discovery_document(self) -> DiscoveryDocument | None:
    """Return the agent card as a discovery document when its origin is fixed."""
```

Origin is fixed when either rule holds:

- `self.request_handler is not None` and `self.config.base_url` is set.
- `self.request_handler is None`, a card is configured, and `base_url` is set or `card.has_explicit_interfaces()` is true.

The document uses `path=self._card_path`, the bytes from the fixed-origin entry of the ch04 memo, and the ETag that entry holds. When ch04 exposes no accessor for that entry, call `self._card_bytes({})` once and compute the ETag with the same expression the card branch uses. Headers are `Cache-Control: public, max-age=300`, the `Vary` value the card branch sends, and the `_VERSION_HEADER` pair. `preflight_headers` is empty, so `OPTIONS` stays on the Python endpoint and keeps its origin check.

`mount(app, ...)` calls `app.publish_discovery_document(document)` after route registration when `discovery_document()` is not `None`.

| Case | Behavior |
| --- | --- |
| No `base_url` and no explicit interfaces | Nothing is published; ch04's per-origin memo serves |
| `_card_bytes({})` returns `None` | Nothing is published |
| Signed card whose bytes differ per worker | Shared-memory workers withdraw the ingress entry; each worker serves its own card |
| v0.3-only handler with the default card path | The document path is `/.well-known/agent-card.json` |
| Custom `agent_card_path` | The document path is that path; the ingress serves it because the cache accepts any path |

Repository rules: no inline `#` comments, Google-style docstrings, version names (`v03`) in place of age words.

## Test Matrix

| Test | File | Expectation |
| --- | --- | --- |
| `test_a2a_http_handler_agent_card_etag_304_and_rust_discovery` | `test_a2a_protocol.py` | Replace the mock cache with `handler.discovery_document()`; its body equals `card.to_json_bytes()` and its ETag equals the route's `ETag` header |
| `test_a2a_agent_card_auto_interfaces_and_dynamic_request_url` | `test_a2a_protocol.py` | The dynamic handler returns `None`; the `base_url` handler returns a document whose first interface URL is `https://static.agents.example.com/a2a` |
| `test_fixed_origin_card_is_published_on_mount` | `test_a2a_http_bindings.py` | After `handler.mount(app)`, `app.discovery_documents` holds the card path with the `A2A-Version` header |
| `test_dynamic_origin_card_is_not_published` | `test_a2a_http_bindings.py` | `app.discovery_documents` holds no card path |

## Verification

```bash
uv run --no-sync pytest src/py/tests/unit/agent/test_a2a_protocol.py src/py/tests/unit/agent/test_a2a_http_bindings.py -q
uv run --no-sync ruff check src/py/vertebra/agent/a2a/routes.py
uv run --no-sync mypy src/py/vertebra/agent/a2a/routes.py
```

## Acceptance Criteria

- All four tests pass.
- No reference to `register_in_discovery_cache` remains in `src/py` or `docs`.
- With `vtb run` on an app whose `A2AConfig` sets `base_url`, `curl -i /.well-known/agent-card.json` returns the `A2A-Version` header without entering Python. Record the check and the `oha -n 20000 -c 16` latency before and after here at sync time.

[^research]: [Branch hot-path and naming review](../../../../../research/native-hot-paths_20261128.md), section 10.
