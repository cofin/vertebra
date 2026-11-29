---
type: Task
id: native-hot-paths:ch03:t14
chapter_id: ch03-mcp-request-path
title: Cache verified tokens and identity assertions
description: Add a short bounded cache of verified access tokens to MCPAuthPolicy.authorize and of verified identity assertions to MCPTokenProvider, with a lock-free hit path.
status: draft
state: completed
priority: high
verification_strategy: tdd
worksheet_format: compact
depends_on: []
read_set:
  - src/py/vertebra/agent/mcp/auth.py
  - src/py/tests/unit/agent/test_mcp_auth_extensions.py
files:
  - src/py/vertebra/agent/mcp/auth.py
tests:
  - src/py/tests/unit/agent/test_mcp_auth_extensions.py
estimated_loc: 150
plan_revision: 1
plan_commit: null
commit: b45d97e1
sources:
  - id: research
    resource: .agents/bundles/research/native-hot-paths_20261128.md
    title: Section 4 item 11
  - id: chapter-spec
    resource: .agents/bundles/specs/native-hot-paths/chapters/ch03-mcp-request-path/spec.md
    title: Requirement M11
tags: [mcp, auth, caching]
---
# t14 — Cache verified tokens and identity assertions

## Objective & Scope Boundary

`MCPAuthPolicy.authorize` verifies the bearer token on every request. `MCPTokenProvider.__call__` verifies the enterprise identity assertion on every outbound call while holding one lock, even when the access token is cached. [^research] Both gain a short cache.

Out of scope: discovery documents (`metadata_documents`, ch09) and the OAuth HTTP transport (ch07).

## Bounded Read Manifest

- `auth.py` — `_verified`, `_expiry`, `MCPAuthPolicy.__init__` and `authorize`, `MCPTokenProvider.__init__`, `invalidate`, `__call__`, `caller_identity_from_principal`.

## Contracts & Edge Cases

`MCPAuthPolicy`:

- New keyword `verification_cache_seconds: float = 30.0`. Valid range is 0 to 300; outside it raise `MCPAuthError`. Zero disables the cache. [^chapter-spec]
- Cache: `dict[bytes, tuple[float, CallerIdentity]]` keyed by `hashlib.sha256(token.encode()).digest()`, capped at 1024 entries, guarded by `threading.Lock`. On overflow drop the oldest inserted entry.
- Entry lifetime is `min(verification_cache_seconds, _expiry(principal) - clock())`. Entries with a lifetime of zero or less are not stored.
- `authorize`: after the bearer syntax check, look up the digest. A live hit returns the stored `CallerIdentity`. A miss verifies as now, runs the scope check, and stores only when the scope check passes.
- Failures are never cached.
- Add `invalidate_verification(token: str | None = None) -> None`, which drops one token or all.
- The raw token is never stored.

`MCPTokenProvider`:

- Hit path without the lock: read `self._cache` into a local. When it is set, the stored expiry is in the future, and no enterprise identity is configured, return the token.
- With an enterprise identity: fetch the assertion, compute its digest, and return the cached token when the digest equals the cached key and the entry is live. `enterprise.verify_identity` runs only on a miss.
- Miss path: take `self._lock`, check the cache again, then verify and exchange as now.
- `self._lock` is created per running loop: store locks in `dict[asyncio.AbstractEventLoop, anyio.Lock]` behind `_loop_lock()`, so a provider shared across loops does not bind one lock to one loop. Cache assignment is one attribute write and is safe across loops.
- `invalidate` clears the cache without taking a loop-bound lock.
- A cached token is only returned while the identity assertion text is unchanged, so a rotated assertion forces verification.
- Rules: no inline `#` comments, Google-style docstrings.

## Test Matrix

| Test | Assertion |
| --- | --- |
| Two `authorize` calls, same token | `verify_access` called once |
| Call after `verification_cache_seconds` with injected clock | Verified again |
| Token expiring in 5 s, cache 30 s | Verified again after 5 s |
| Invalid token twice | Verified twice; both `401` |
| Valid token missing a required scope | `403` both times; not cached |
| `verification_cache_seconds=0` | Verified every call |
| `invalidate_verification(token)` | Next call verifies |
| 1100 distinct tokens | Cache holds 1024; the first is verified again |
| Provider with enterprise identity, same assertion twice | `verify_identity` called once; one token exchange |
| Assertion changes | Verified and exchanged again |
| Provider `invalidate` | Next call exchanges again |
| Ten concurrent provider calls on a cold cache | One exchange |

## Verification

```bash
make lint-py
uv run --no-sync pytest src/py/tests/unit/agent/test_mcp_auth_extensions.py -q
```

## Acceptance Criteria

- A cached `authorize` call takes under 5 µs. Record before and after with a verifier that performs an ES256 or HS256 check, timed over 5000 awaited calls.
- A cached `MCPTokenProvider()` call does not await `verify_identity`; record before and after timings.
- Revocation latency is bounded by `verification_cache_seconds` and stated in the `MCPAuthPolicy` docstring and in `docs/reference/mcp.md`.

[^research]: [Review brief](../../../../../research/native-hot-paths_20261128.md), section 4 item 11.
[^chapter-spec]: [Chapter spec](../spec.md), requirement M11.

## Notes & Discoveries

Timings on CPython 3.12 with the debug extension, HS256 verifier (PyJWT), 5000 awaited calls each:

| Path | Before | After |
| --- | --- | --- |
| `MCPAuthPolicy.authorize`, repeated token | 29.41 µs | 1.48 µs |
| `MCPTokenProvider()` with enterprise identity, cached token | 59.30 µs | 1.67 µs |

- `MCPTokenProvider.invalidate` stays a coroutine so existing `await provider.invalidate()` callers keep working. It takes no lock, so it increments a generation counter, and an exchange that started before the call does not store its token.
- `_loop_lock()` drops locks of closed event loops when it creates a lock for a new loop, so a long-lived provider does not retain closed loops.
- The client-credentials profile stores its cache entry under an empty key; only the enterprise profile compares the assertion digest.
- `docs/reference/mcp.md` gains an `Authorization` section that states the revocation bound and renders `MCPAuthPolicy` and `MCPTokenProvider`.
- `MCPTokenProvider` requests tokens through the native client (ch07, `1c45da59`); the test module uses the native test doubles.
