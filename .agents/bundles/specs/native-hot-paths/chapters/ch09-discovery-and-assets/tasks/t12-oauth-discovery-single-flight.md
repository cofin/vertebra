---
type: Task
id: native-hot-paths:ch09:t12
chapter_id: ch09-discovery-and-assets
title: OAuth discovery single-flight
description: Make OAuth provider discovery single-flight per issuer with negative caching, stale serving, a lock-free cached read, and per-loop HTTP clients.
status: draft
state: pending
priority: high
verification_strategy: unit-test
worksheet_format: full
depends_on: ["native-hot-paths:ch09:t11"]
read_set:
  - src/py/vertebra/framework/auth/oauth.py
  - src/py/vertebra/framework/security.py
  - src/py/vertebra/utils/sync_tools.py
  - src/py/vertebra/framework/_expiry.py
  - src/py/tests/unit/framework/test_oauth_pkce.py
  - src/py/tests/unit/utils/test_sync_tools.py
  - .agents/bundles/knowledge/patterns/python/hot-path-and-async-dispatch.md
  - pyproject.toml
files:
  - src/py/vertebra/framework/auth/oauth.py
  - src/py/vertebra/utils/sync_tools.py
tests:
  - src/py/tests/unit/framework/test_oauth_pkce.py
  - src/py/tests/unit/utils/test_sync_tools.py
estimated_loc: 240
plan_revision: 1
plan_commit: null
commit: null
sources:
  - id: research
    resource: .agents/bundles/research/native-hot-paths_20261128.md
    title: Branch hot-path and naming review, section 10 item 9
  - id: hot-path
    resource: .agents/bundles/knowledge/patterns/python/hot-path-and-async-dispatch.md
    title: Hot-path caching and single-wake async dispatch
tags: [oauth, python-framework, single-flight]
---
# t12 — OAuth discovery single-flight

## Objective & Scope Boundary

`OAuthClient._resolve_endpoints` holds one `anyio.Lock` across the network fetch, so a slow issuer blocks sign-in for every issuer. [^research] Failures are refetched on each call, the cache expires hard at 300 s, and one HTTP client and one lock serve every event loop. After this task the rules in chapter spec section 2.5 hold. Token exchange, callback parsing, and identity mapping are unchanged.

## Bounded Read Manifest

- `oauth.py`: `OAuthClient.__init__`, `aclose`, `_resolve_endpoints`, `_verify_identity`, `_request_json`, `MemoryOAuthTransactionStore`.
- `security.py::JWKSVerifier.__init__`: how `async_client` is held.
- `sync_tools.py::AsyncLoopShardedResource`: the loop-sharding rule. [^hot-path]
- `pyproject.toml`: whether the `httpx2` extra exists yet.

## Symbol & Signature Contracts

Module constants in `oauth.py`:

```python
_DISCOVERY_FRESH_SECONDS: Final = 300.0
_DISCOVERY_STALE_SECONDS: Final = 3600.0
_DISCOVERY_BACKOFF_SECONDS: Final = (1.0, 60.0)
```

Value objects:

```python
class _DiscoveryEntry(msgspec.Struct, frozen=True, gc=False):
    endpoints: OAuthEndpoints
    fresh_until: float
    stale_until: float

class _DiscoveryFailure(msgspec.Struct, frozen=True, gc=False):
    retry_at: float
    delay: float
```

Per-loop state, a plain slotted class because it holds mutable loop-affine objects:

```python
class _LoopState:
    __slots__ = ("flights", "http", "verifiers")
    http: Any
    flights: dict[str, anyio.Event]
    verifiers: dict[tuple[str, str, str, tuple[str, ...]], JWKSVerifier]
```

`OAuthClient`:

- `__init__` gains keyword `monotonic: Callable[[], float] = time.monotonic`. It stores `transport` and builds no client.
- Slots `_http`, `_httpx`, `_discovery_lock`, and `_verifiers` are removed. Slots `_loops: AsyncLoopShardedResource[_LoopState]`, `_failures: dict[str, _DiscoveryFailure]`, `_monotonic`, and `_transport` are added. `_discovery` becomes `dict[str, _DiscoveryEntry]`.
- `_http_module() -> Any` is the only place that names the HTTP library. It returns `ensure_module("httpx2", package="httpx2", extra="httpx2")` when `pyproject.toml` declares the `httpx2` extra at execution time. When ch07 has not landed, it keeps the current `ensure_module("httpx", package="httpx", extra="httpx")` line and ch07 changes that one line.
- The loop factory builds `AsyncClient(transport=self._transport, timeout=10.0, follow_redirects=False, trust_env=False)` from `_http_module()`.
- The `TYPE_CHECKING` import of the HTTP library is removed. `transport` is typed `Any`.
- `_request_json` and `_verify_identity` take the loop state from `await self._loops.get()`. `_request_json` catches `_http_module().HTTPError`.
- `aclose` drains every loop state. It awaits `http.aclose()` for the current loop. For another running loop it schedules `http.aclose()` with `asyncio.run_coroutine_threadsafe` and awaits the wrapped future. It skips closed loops.

`_resolve_endpoints(config)` algorithm:

1. Return `config.endpoints` when set.
2. `now = self._monotonic()`; `entry = self._discovery.get(config.issuer)`. Return `entry.endpoints` when `entry.fresh_until > now`. This path takes no lock and awaits nothing.
3. `stale = entry.endpoints` when `entry` exists and `entry.stale_until > now`, else `None`.
4. `state = await self._loops.get()`. When `state.flights` holds an event for the issuer: return `stale` if set; otherwise await the event, re-read the cache, and return the fresh entry or raise `OAuthError`.
5. When `self._failures` holds an entry with `retry_at > now`: return `stale` if set, else raise `OAuthError`.
6. Register a new `anyio.Event` in `state.flights`, then fetch and validate the document as today.
7. On success store a `_DiscoveryEntry`, delete the failure entry, and return the endpoints.
8. On `OAuthError` store a `_DiscoveryFailure` whose delay doubles from 1 s up to 60 s. Return `stale` if set, else re-raise.
9. In `finally`, remove the flight entry and set the event. This also runs on cancellation.

`MemoryOAuthTransactionStore` holds `ExpiringStore[str, OAuthTransaction]` from t11. `put` maps to `put(key, transaction, expires_at=transaction.expires_at, now=now)`. `consume` maps to `take(key, now=now, match=lambda record: record.binding == binding)`. The `heapq` import is removed when unused.

`sync_tools.py`, on both `SyncLoopShardedResource` and `AsyncLoopShardedResource`:

```python
def drain(self) -> list[tuple[asyncio.AbstractEventLoop, T]]:
    """Remove and return every loop shard."""
```

Repository rules: no inline `#` comments, Google-style docstrings, PEP 585 and 604 types, JSON through `vertebra.utils.serializers`, and `httpx2` as the only Python HTTP client once ch07 lands.

## Edge Cases & Error Semantics

| Case | Result |
| --- | --- |
| Twenty concurrent `begin` calls for one uncached issuer | One fetch; all succeed |
| Slow issuer A and fast issuer B | B completes without waiting for A |
| Issuer fails, then is called again within the backoff | `OAuthError` with no network call |
| Issuer fails repeatedly | Delays of 1, 2, 4 up to 60 s; a success resets them |
| Fresh lifetime passed, inside the stale window, refresh in flight | Concurrent callers receive the stale endpoints at once |
| Fresh lifetime passed and the refresh fails | The refresher returns the stale endpoints; the backoff is recorded |
| Stale window passed and the refresh fails | `OAuthError` |
| Refresher cancelled | The flight entry is removed; a waiter finds no fresh entry and raises `OAuthError`; the next call fetches |
| Two event loops | Each has its own client, verifiers, and flight map; the endpoint cache is shared |
| Document with a wrong issuer or without `S256` | `OAuthError`; counted as a failure for backoff |
| `aclose` from a loop that made no request | Other loops' clients are closed through their own loops |

## Public-Seam Test Blueprint

`src/py/tests/unit/framework/test_oauth_pkce.py`, extending `_IssuerFixture` with a request counter and an optional delay on the discovery URL. Tests drive `OAuthClient.begin` and pass `monotonic=` a list-backed clock.

- `test_discovery_is_fetched_once_for_concurrent_begins`.
- `test_slow_issuer_does_not_block_another_issuer`: issuer A's transport waits on an `anyio.Event`; `begin` for issuer B returns under `anyio.fail_after(1)`; then A is released.
- `test_failed_discovery_is_cached_with_backoff`: two failing calls produce one request; after advancing the clock by 1 s a third call produces a second request; after that failure a call 1.5 s later produces none.
- `test_stale_endpoints_are_served_while_refresh_is_in_flight`.
- `test_stale_endpoints_survive_a_failed_refresh_until_the_stale_window_ends`.
- `test_clients_are_owned_per_event_loop`: run `begin` on two loops in two threads against one `OAuthClient`; both succeed and the transport factory records two clients.
- `test_aclose_closes_every_loop_client`.
- Existing tests pass, including `test_discovery_rejects_unknown_or_downgraded_pkce` and `test_auth_store_can_serialize_state_and_metric_labels_are_bounded`.

`src/py/tests/unit/utils/test_sync_tools.py`: `test_loop_sharded_resource_drain_returns_and_clears_shards` for both classes.

## Verification

```bash
uv run --no-sync pytest src/py/tests/unit/framework/test_oauth_pkce.py src/py/tests/unit/utils/test_sync_tools.py -q
uv run --no-sync ruff check src/py/vertebra/framework/auth/oauth.py src/py/vertebra/utils/sync_tools.py
uv run --no-sync mypy src/py/vertebra/framework/auth/oauth.py src/py/vertebra/utils/sync_tools.py
uv run --no-sync python tools/scripts/check_extras.py
```

## Acceptance Criteria

- All listed tests pass.
- Cached `_resolve_endpoints` costs under 1 µs per call, against the `anyio.Lock` acquire and release before. Record both numbers with `timeit` over 100,000 awaits on a warmed client.
- With issuer A delayed 200 ms, `begin` for issuer B completes in under 20 ms, against at least 200 ms before. Record both numbers from the slow-issuer test with `time.perf_counter`.
- Twenty sequential `begin` calls against a failing issuer make one network request, against twenty before.

## Notes & Discoveries

- `OAuthClient` uses `anyio` primitives, so single-flight uses `anyio.Event` and no background task. The first caller after expiry pays for the refresh.
- `JWKSVerifier` keeps the client it is given, so verifiers are per loop.
- ch07 owns the `httpx2` swap and the `pyproject.toml` extra. This task leaves `pyproject.toml` alone.
- The `httpx2` extra exists and `httpx2` 2.16.2 is installed, so `_http_module()` returns `httpx2` and the tests use `httpx2.MockTransport`.
- `httpx2.HTTPError` is unrelated to `httpx.HTTPError`. `security.py::JWKSVerifier` loads `httpx` and catches `httpx.HTTPError`, so a JWKS fetch failure on the `httpx2` client it receives from `OAuthClient` is not converted to `RuntimeError`. `_verify_identity` catches `_http_module().HTTPError` so `complete` still raises `OAuthError`. That clause is redundant once `JWKSVerifier` uses `httpx2`.
- `OAuthClient.__init__` calls `_http_module()` once so a missing dependency is reported at construction, as it was when the client was built there.
- The fresh and failure deadlines are read from the clock after the fetch returns, so a slow fetch does not shorten the fresh lifetime or the backoff.
- `aclose` closes a pool on another loop only while that loop is running. A stopped or closed loop's pool is dropped.
- Measurements, minimum of interleaved before/after rounds on a loaded host (load average about 20), `before` being the pre-task module:

  | Measurement | Before | After |
  | --- | --- | --- |
  | Cached `_resolve_endpoints`, 100,000 awaits, 15 rounds | 24.14 µs per call | 0.149 µs per call (median 0.202) |
  | `begin` for issuer B started 10 ms into issuer A's 200 ms delay, 9 rounds | 190.4 ms | 0.34 ms (median 0.69) |
  | Network requests for 20 sequential `begin` calls against a failing issuer | 20 | 1 |

  Status: every contract, test, and measurement in this worksheet is implemented and uncommitted. Nothing in the worksheet is left undone. Next step: the coordinator commits the four owned files, then `security.py::JWKSVerifier` and the `vertebra-core[httpx,iap]` install line in `docs/usage/native-webview-identity.md` move to `httpx2` under their owning task.

  The cached read is timed with `time.perf_counter` around a loop of awaits in one coroutine. The issuer B timing comes from a script with a real 200 ms delay; the unit test uses an `anyio.Event` gate and `anyio.fail_after(1)`.

[^research]: [Branch hot-path and naming review](../../../../../research/native-hot-paths_20261128.md), section 10.
[^hot-path]: [Hot-path caching and single-wake async dispatch](../../../../../knowledge/patterns/python/hot-path-and-async-dispatch.md).
