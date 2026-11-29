---
type: Task
id: "native-hot-paths:ch04:t11"
chapter_id: ch04-a2a-request-path
title: Agent card memo and early 304
description: Memoize the agent card bytes and ETag per origin and registry generation, and answer If-None-Match before building, signing, or hashing.
status: draft
state: completed
priority: medium
verification_strategy: card-endpoint-tests-with-build-counter
worksheet_format: compact
depends_on: ["native-hot-paths:ch04:t10"]
read_set:
  - .agents/bundles/specs/native-hot-paths/chapters/ch04-a2a-request-path/spec.md
  - src/py/vertebra/agent/a2a/routes.py
  - src/py/vertebra/agent/a2a/sdk.py
  - src/py/vertebra/agent/a2a/service.py
  - src/py/vertebra/agent/a2a/models.py
  - src/py/vertebra/agent/mcp/registry.py
  - src/py/tests/unit/agent/test_a2a_protocol.py
files:
  - src/py/vertebra/agent/a2a/routes.py
tests:
  - src/py/tests/unit/agent/test_a2a_protocol.py
  - src/py/tests/unit/agent/test_a2a_http_bindings.py
estimated_loc: 120
plan_revision: 1
plan_commit: null
commit: 60b84ac5
sources:
  - id: chapter-spec
    resource: .agents/bundles/specs/native-hot-paths/chapters/ch04-a2a-request-path/spec.md
    title: Chapter spec section 2.10
tags: [a2a, agent-card, caching, etag]
---
# Agent card memo and early 304

## Objective & Scope Boundary

Implement chapter spec section 2.10 in `A2AHttpHandler`. [^chapter-spec] Covers brief item 7. Edit the card branch of `dispatch`, `_card_bytes`, `register_in_discovery_cache`, `_match_etag`, and the `GetExtendedAgentCard` result in `agent/a2a/routes.py`. Calling `register_in_discovery_cache` at mount is ch09's work; this task keeps the method correct and cheap.

## Bounded Read Manifest

In `routes.py` read `__init__`, `_interfaces`, `_card_bytes`, `register_in_discovery_cache`, the card branch, and `_match_etag`. In `sdk.py` read `build_agent_card` and `A2ARequestHandler.card`. In `service.py` read `resolve_agent_card`. In `models.py` read `AgentCard._resolve_origin`. In `mcp/registry.py` read `add_listener` and where listeners are notified.

## Contracts & Edge Cases

```python
class _CardEntry(msgspec.Struct, frozen=True, gc=False):
    body: bytes
    etag: str

def _card_entry(self, headers: Mapping[str, str]) -> _CardEntry | None:
    """Return the memoized public card for the request origin, building it on a miss."""
```

- The key is `(origin, self._card_generation)`, where `origin` is `AgentCard._resolve_origin(base_url=self.config.base_url, headers=headers)`. With a configured `base_url` every request shares one entry.
- The memo is a lock-guarded `OrderedDict` capped at 64 entries, because the origin can come from request headers.
- `__init__` registers a listener with `self.registry.add_listener` when the registry has that method. The listener increments `self._card_generation` and clears the memo.
- A miss builds through today's `_card_bytes` logic, hashes once, and stores the entry. A `None` card is not stored.
- The card branch computes the key, reads the entry, and checks `If-None-Match` against `entry.etag` first. A match returns 304 with the metadata headers and no body.
- Response headers are unchanged: `ETag`, `Cache-Control: public, max-age=300`, `Vary`, and `A2A-Version`.
- `_match_etag` becomes a module function with the same weak-comparison rules.
- `register_in_discovery_cache(cache)` keeps its signature and conditions and takes its bytes from `_card_entry({})`.
- `GetExtendedAgentCard` is per caller and is not memoized.
- A `card_signer` runs once per memo entry, so a signer must give the same signature for the same card.

| Case | Behavior |
| --- | --- |
| `If-None-Match` matches a memoized ETag | 304; no build, sign, hash, or encode |
| `If-None-Match` present, memo empty | Build once, then compare |
| Tool registered after the first GET | Next GET returns a new body and ETag |
| 65 distinct `Host` values | Oldest entry dropped; no unbounded growth |
| No card configured | 404, "AgentCard not configured" |
| 0.3-only handler (`bindings is None`) | Same memo over `resolve_agent_card` and `to_json_bytes` |
| Two threads miss at once | Both build; one entry is stored; both responses are valid |

## Test Matrix

| Test | File | Asserts |
| --- | --- | --- |
| `test_card_is_built_once_per_origin` | `test_a2a_protocol.py` | A counting `card_signer` or patched `build_agent_card` runs once for 100 GETs |
| `test_matching_if_none_match_skips_the_build` | `test_a2a_protocol.py` | After one GET, a conditional GET returns 304 with the build counter unchanged |
| `test_registry_change_refreshes_the_card` | `test_a2a_protocol.py` | Registering an `a2a`-exposed tool changes the body and ETag |
| `test_card_memo_is_bounded_by_origin` | `test_a2a_protocol.py` | 70 `Host` values leave at most 64 entries |
| `test_dynamic_origin_cards_differ_per_host` | `test_a2a_http_bindings.py` | Two hosts get interface URLs for their own origin |

Keep the three existing `register_in_discovery_cache` tests green.

## Verification

```bash
uv run --no-sync ruff check src/py/vertebra/agent/a2a/routes.py
uv run --no-sync mypy src/py/vertebra/agent/a2a/routes.py
uv run --no-sync pytest src/py/tests/unit/agent/test_a2a_protocol.py src/py/tests/unit/agent/test_a2a_http_bindings.py -q
```

## Acceptance Criteria

- The new tests pass and both suites pass.
- Measurement, recorded here before and after: 20,000 card GETs through `handle_request` with a signed card and 20 projected skills. The after value is at least 20× lower.
- Measurement: the same with a matching `If-None-Match`. After is under 3 µs per call.

## Notes & Discoveries

Done: `_CardEntry(body, etag)`; `A2AHttpHandler._card_entry(headers)` memoizes by `(AgentCard._resolve_origin(base_url, headers), self._card_generation)` in a lock-guarded 64-entry `OrderedDict`. `__init__` registers `_refresh_card` with `add_listener` on `self.registry` and on `service.tool_registry` (deduplicated); the listener bumps the generation and clears the memo, and an entry built under an older generation is not stored. The card branch reads the entry and checks `If-None-Match` before anything else; a miss builds through `_card_bytes` and hashes once. `_match_etag` is a module function with the same weak comparison.

Change against the worksheet: `register_in_discovery_cache` no longer exists in `routes.py`; ch09 replaced it with `discovery_document()`, which `mount` publishes. `discovery_document()` now takes its body and ETag from `_card_entry({})`. The three discovery tests (`test_a2a_protocol.py` lines around 212, 271, 281, and the HTTP binding mount test) stay green.

Verification: ruff, ruff format, mypy pass on `routes.py`; protocol and HTTP binding suites pass (67 tests) with the five new tests (`test_card_memo_is_bounded_by_origin` counts builds through a wrapped `A2AService.resolve_agent_card` on a 0.3 handler, because a card signer requires a fixed base URL and so a single origin).

Measurements (`t11_bench.py` scratch script; signed card, 20 projected skills, 2,000 calls, best of 5; load average 5):

| Measurement | Before | After |
| --- | --- | --- |
| Card GET through `handle_request` | 690.4 µs | 1.3 µs |
| Card GET with a matching `If-None-Match` | 689.3 µs | 1.61 µs |

[^chapter-spec]: [Chapter spec](../spec.md), section 2.10.
