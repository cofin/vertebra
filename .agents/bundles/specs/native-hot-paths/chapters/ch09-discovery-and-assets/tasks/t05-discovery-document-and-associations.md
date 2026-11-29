---
type: Task
id: native-hot-paths:ch09:t05
chapter_id: ch09-discovery-and-assets
title: Discovery document and app associations
description: Add the DiscoveryDocument value object and App publication API, and serve app association documents through them with ETag and sync handlers.
status: draft
state: completed
priority: high
verification_strategy: unit-test
worksheet_format: full
depends_on: ["native-hot-paths:ch09:t03"]
read_set:
  - src/py/vertebra/framework/_app.py
  - src/py/vertebra/framework/auth/associations.py
  - src/py/vertebra/server/_offload.py
  - src/py/vertebra/agent/mcp/server_card.py
  - src/py/vertebra/_vertebra.pyi
  - src/py/tests/unit/framework/test_app_associations.py
  - src/py/tests/unit/server/test_discovery_documents.py
files:
  - src/py/vertebra/server/_discovery.py
  - src/py/vertebra/framework/_app.py
  - src/py/vertebra/framework/auth/associations.py
tests:
  - src/py/tests/unit/server/test_discovery_documents.py
  - src/py/tests/unit/framework/test_app_associations.py
estimated_loc: 220
plan_revision: 1
plan_commit: null
commit: 766d0986
sources:
  - id: research
    resource: .agents/bundles/research/native-hot-paths_20261128.md
    title: Branch hot-path and naming review, section 10 item 1
tags: [discovery, python-framework, associations]
---
# t05 — Discovery document and app associations

## Objective & Scope Boundary

App association documents are served by an async Python handler with no ETag. [^research] After this task a mount publishes a `DiscoveryDocument` on the `App`, the ingress serves it, and the Python route is a sync handler with conditional support. The task defines the Python contract every later discovery task uses. MCP and A2A adopt it in t06 and t07.

## Bounded Read Manifest

- `_app.py`: `__slots__`, `__init__`, `handler_index`, `get`, `add_route`.
- `associations.py`: `mount_app_associations`, `_document_handler`.
- `server_card.py::_DiscoveryDocument`: the conditional logic to match.
- `_offload.py`: the layout of framework-neutral structs in `vertebra.server`.

## Symbol & Signature Contracts

New module `src/py/vertebra/server/_discovery.py` with `__all__ = ("DiscoveryDocument",)` and the struct from chapter spec section 2.4.

- `__post_init__` validates that `path` starts with `/`, holds no `?` or `#`, and is at most 180 UTF-8 bytes. It raises `ValueError` otherwise.
- `__post_init__` fills an empty `etag` with `'"' + hashlib.sha256(body).hexdigest() + '"'` through `msgspec.structs.force_setattr`.
- `response(method, if_none_match="")` returns `(status, headers, body)`:
  - `OPTIONS` with `preflight_headers`: `204`, those headers, `b""`.
  - `OPTIONS` without them: `405`, `{"Allow": "GET, HEAD"}`, `b""`.
  - Match against `if_none_match` by weak comparison over the comma list, or `*`: `304`, full headers, `b""`.
  - `HEAD`: `200`, full headers, `b""`.
  - Otherwise `200`, full headers, `body`.
- Full headers are `Content-Type`, `ETag`, then each pair of `headers` in order.

`App` in `_app.py`: add slot `_discovery_documents: dict[str, DiscoveryDocument]` and the two members from chapter spec section 2.4.

```python
def publish_discovery_document(self, document: DiscoveryDocument) -> bool:
    """Store a discovery document and hand it to the ingress when one is running."""
```

It stores by `document.path`, then returns `discovery_publish(document.path, document.body, document.content_type, document.etag, document.headers, document.preflight_headers)`. Import `discovery_publish` from `vertebra._vertebra` at module top level.

`associations.py`:

- `mount_app_associations` builds one `DiscoveryDocument` per path with `headers=(("Cache-Control", "public, max-age=300"),)`, registers the sync route, then calls `app.publish_discovery_document`.
- `_document_handler(document)` returns a sync function `serve(request: Request) -> tuple[int, dict[str, str], bytes]` that returns `document.response(request.method, request.headers.get("if-none-match") or "")`.
- The route conflict check stays before any registration.

Repository rules: no inline `#` comments, Google-style docstrings, PEP 585 and 604 types, JSON through `vertebra.utils.serializers`.

## Edge Cases & Error Semantics

| Case | Result |
| --- | --- |
| Same path published twice | The later document replaces the earlier one in `discovery_documents` |
| No server running | `publish_discovery_document` returns `False`; the route serves |
| `If-None-Match` with the weak form of the ETag | 304 |
| Existing GET route on an association path | `ValueError` as today; nothing is published |
| `App` under a non-Vertebra ASGI server | The sync route serves through the ASGI adapter |

## Public-Seam Test Blueprint

`src/py/tests/unit/server/test_discovery_documents.py`:

- `test_document_fills_etag_and_serves_conditionals`: 200 with body, 304 for exact, weak, list, and `*` forms, HEAD with empty body.
- `test_document_preflight_and_method_rules`.
- `test_document_rejects_invalid_paths`.
- `test_app_exposes_published_documents_with_ingress_attribute_shapes`: each item of `app.discovery_documents` has `path: str`, `body: bytes`, `content_type: str`, `etag: str`, and `headers` and `preflight_headers` as tuples of string pairs. This is the shape `main.rs::collect_discovery_documents` extracts.
- `test_republishing_replaces_by_path`.

`src/py/tests/unit/framework/test_app_associations.py`:

- Update the existing document test: the invoker result is a tuple, not an awaitable. Assert `ETag` and `Cache-Control` headers.
- `test_association_routes_answer_conditional_requests`: a second request carrying the ETag returns 304 with an empty body.
- `test_association_documents_are_published_on_the_app`: both paths appear in `app.discovery_documents` with bodies equal to the route bodies.

## Verification

```bash
make dev-ext EXT=core
uv run --no-sync pytest src/py/tests/unit/server/test_discovery_documents.py src/py/tests/unit/framework/test_app_associations.py -q
uv run --no-sync ruff check src/py/vertebra/server/_discovery.py src/py/vertebra/framework/_app.py src/py/vertebra/framework/auth/associations.py
uv run --no-sync mypy src/py/vertebra/server/_discovery.py src/py/vertebra/framework/auth/associations.py
```

## Acceptance Criteria

- All listed tests pass.
- Handler cost, measured before and after with the script below, drops because the handler no longer creates a coroutine. Record both numbers here at sync time.

```bash
uv run --no-sync python - <<'PY'
import asyncio, inspect, timeit
from vertebra._vertebra import Request
from vertebra.framework import App
from vertebra.framework.auth import AndroidAppAssociation, AppAssociations, mount_app_associations
from vertebra.server._dispatch import compile_handler_spec
app = App()
mount_app_associations(app, AppAssociations(android=(AndroidAppAssociation(package_name="com.example.app", sha256_cert_fingerprints=("ab" * 32,)),)))
entry = next(iter(app.handler_index.values()))
invoke = compile_handler_spec(app._handlers[entry.handler_id]).invoker
request = Request.from_parts("GET", entry.path, b"", handler_id=entry.handler_id)
loop = asyncio.new_event_loop()
def run():
    result = invoke(request)
    if inspect.isawaitable(result):
        loop.run_until_complete(result)
print(timeit.timeit(run, number=20000) / 20000 * 1e6, "us per call")
PY
```

- End-to-end check after t04, recorded here: with `vtb run` serving an app that mounts associations, `curl -i http://127.0.0.1:8000/.well-known/assetlinks.json` returns the Python-computed ETag, and a second request with `If-None-Match` returns 304. A `print` placed temporarily in the Python handler does not fire.

## Notes & Discoveries

- The ETag is computed in Python and passed to Rust so both hosts return the same validator.
- `framework/_app.py` gains one slot, one method, and one property.

- Done: `vertebra.server._discovery.DiscoveryDocument` with `response_headers` and `response`, `App.publish_discovery_document`, `App.discovery_documents`, and the association mount publishing documents and registering sync routes. The weak comparison helper is the private `_etag_matches`.
- `discovery_documents` keeps first-publication order; republishing a path replaces the value in place.
- Verified: `uv run --no-sync pytest src/py/tests/unit/server/test_discovery_documents.py src/py/tests/unit/framework/test_app_associations.py -q` (20 passed); ruff, mypy, and pyright clean on the three source files and both test files. `make dev-ext EXT=core` ran (the extension was already current).
- Handler cost, minimum of 5 x 20,000 calls through `compile_handler_spec(...).invoker` with an event loop for awaitables, load average 25: the async handler of `dd43135e` 33.71 µs per call, the sync `DiscoveryDocument` handler 2.31 µs per call.
- End-to-end check: `vtb run` on an app mounting associations, an `AgentPlugin` with an MCP server card, and A2A with `base_url`, served by a debug `vertebra-server` built with `PYO3_PYTHON=.venv/bin/python` in a scratch target directory (the shared `src/rs/target` binary links the system Python 3.13 framework and cannot start this venv). `DiscoveryDocument.response` was patched in the app module to log each call. `/.well-known/assetlinks.json`, `/mcp/server-card`, `/.well-known/mcp.json`, and `/.well-known/agent-card.json` returned 200 with the Python-computed ETags; `If-None-Match` on the association document returned 304; the patched method logged zero calls across those requests and 40,000 load requests.
- Chapter spec section 3 names `knowledge/domains/framework/subdomains.md` (OAuth discovery rules and `ExpiringStore`, from t11 and t12) and no task owns it; it is written alongside this task. The chapter now has a section "Expiring Stores and OAuth Discovery" covering `ExpiringStore` `put`/`take` semantics and its three memory stores, plus the OAuth discovery table (300 s fresh, 3600 s stale, 1–60 s backoff, single flight per issuer per loop, lock-free cached read, per-loop `_LoopState` with one shared requester). Two truth bullets, four sources, and footnotes cite `framework/_expiry.py`, `framework/auth/oauth.py`, `test_expiry_store.py`, and `test_oauth_pkce.py`. The frontmatter `verified` list is re-indented so it parses as YAML. Section 3 is 6/6 once the coordinator updates its counter.

[^research]: [Branch hot-path and naming review](../../../../../research/native-hot-paths_20261128.md), section 10.
