---
type: Task
id: "native-hot-paths:ch04:t06"
chapter_id: ch04-a2a-request-path
title: Webhook delivery queue and pooled clients
description: Deliver A2A push notifications from a bounded background queue with per-host pooled httpx2 clients and a DNS validation TTL cache, so task execution never waits on a webhook.
status: draft
state: completed
priority: high
verification_strategy: dispatcher-public-api-tests-with-mock-transport
worksheet_format: full
depends_on: ["native-hot-paths:ch04:t01", "native-hot-paths:ch04:t05"]
read_set:
  - .agents/bundles/specs/native-hot-paths/chapters/ch04-a2a-request-path/spec.md
  - src/py/vertebra/agent/a2a/service.py
  - src/py/vertebra/cache/_sync.py
  - src/py/tests/unit/agent/test_a2a_lifecycle.py
  - src/py/tests/unit/agent/test_a2a_protocol.py
  - src/py/tests/integration/agent/a2a_conformance_app.py
files:
  - src/py/vertebra/agent/a2a/service.py
tests:
  - src/py/tests/unit/agent/test_a2a_lifecycle.py
  - src/py/tests/unit/agent/test_a2a_protocol.py
  - src/py/tests/integration/agent/a2a_conformance_app.py
estimated_loc: 260
plan_revision: 1
plan_commit: null
commit: 60b84ac5
sources:
  - id: chapter-spec
    resource: .agents/bundles/specs/native-hot-paths/chapters/ch04-a2a-request-path/spec.md
    title: Chapter spec section 2.9
tags: [a2a, webhooks, httpx2, ssrf, performance]
---
# Webhook delivery queue and pooled clients

## Objective & Scope Boundary

Implement chapter spec section 2.9 in `PushNotificationDispatcher` and switch `A2AService` to it. [^chapter-spec] Covers brief item 5. Edit only the dispatcher class, `_dispatch_update`, its three call sites, `_validate_push_url`, and the dispatcher part of `close` and `aclose` in `agent/a2a/service.py`. This task waits for t01 because both edit `test_a2a_protocol.py`.

All HTTP code imports `httpx2`. The `TYPE_CHECKING` import of `httpx` and `ensure_module("httpx")` are removed from this file. ch07 later replaces the body of `_client` with the native client.

## Bounded Read Manifest

In `service.py` read `PushNotificationDispatcher` in full, `A2AService.__init__`, `close`, `aclose`, `_cancel_task`, `_run_message`, `_dispatch_update`, and `_validate_push_url`. In `cache/_sync.py` read `SyncCacheStore` for thread safety of `get`, `set`, and `delete`. Read every test that builds a `PushNotificationDispatcher`.

## Symbol & Signature Contracts

Public signatures are in chapter spec section 2.9. Private structure:

```python
class _WebhookTarget(msgspec.Struct, frozen=True, gc=False):
    scheme: str
    host: str
    port: int
    path: str
    address: str

class _LoopDelivery:
    shards: list[deque[tuple[str, A2ATaskUpdate, str]]]
    drainers: list[asyncio.Task[None] | None]
    clients: OrderedDict[tuple[str, str, int], httpx2.AsyncClient]
    pending: int

class PushNotificationDispatcher:
    def _resolve_target(self, url: str) -> _WebhookTarget: ...
    def _client(self, scheme: str, host: str, port: int) -> httpx2.AsyncClient: ...
    async def _deliver(self, config: PushNotificationConfig, event: A2ATaskUpdate, *, v1: bool) -> None: ...
    async def _drain_shard(self, state: _LoopDelivery, index: int) -> None: ...
```

- `validate_webhook_url` keeps its signature and return tuple. `_resolve_target` wraps it with the TTL cache keyed by `(url, effective allow_insecure)`. Successes live `dns_ttl_seconds`; a `ValueError` is cached for 10 seconds and re-raised. The cache is a lock-guarded `OrderedDict` capped at 1,024 entries.
- `_validate_push_url` and `set_config` go through `_resolve_target`, so registration warms the cache.
- `_deliver` calls `_resolve_target` inline on a cache hit and through `anyio.to_thread.run_sync` on a miss.
- `_client` is the only place that constructs or selects an HTTP client. An injected `http_client` is returned as is. Otherwise it returns the per-loop client for `(scheme, host, port)`, building `httpx2.AsyncClient(transport=self._transport, timeout=10.0, follow_redirects=False)` on first use, moving it to the end of the LRU, and scheduling `aclose` for a client evicted past 64.
- `_deliver` posts to the validated address with the `Host` header and the `sni_hostname` extension, exactly as today, and suppresses `httpx2.HTTPError`.
- `enqueue` looks up the `_LoopDelivery` for `asyncio.get_running_loop()` under `self._delivery_lock`, picks `shards[hash(task_id) % delivery_shards]`, and starts `_drain_shard` when that shard has no live drainer.
- `_drain_shard` pops events until its deque is empty, then exits. For each event it loads the task's configs (through `anyio.to_thread.run_sync` when `self._store` is not `None`) and delivers to each, as `dispatch` does today.
- `dispatch` keeps its signature and awaited behavior and shares `_deliver`.
- `A2AService._dispatch_update` becomes a plain method that calls `enqueue` when push notifications are enabled. `_cancel_task` and `_run_message` no longer await delivery.
- `A2AService` records `self._built_push_dispatcher` when it constructs the dispatcher. `aclose` awaits `push_dispatcher.aclose()` only in that case, before `close()`.

## Edge Cases & Error Semantics

| Case | Behavior |
| --- | --- |
| Queue holds `max_pending` events on this loop | New event dropped, `dropped` incremented, rate-limited warning, `enqueue` returns `False` |
| `enqueue` with no running loop | `RuntimeError` from `asyncio.get_running_loop` |
| `enqueue` after `aclose` | Returns `False`; nothing queued |
| Webhook hangs | Only its shard waits, up to the 10 s timeout; other shards deliver |
| Two hosts resolve to one address | Two clients; no connection is shared across SNI hosts |
| Validation fails at delivery time | Event skipped; failure cached 10 s |
| DNS answer changes inside the TTL | Delivery keeps the validated address until the entry expires |
| `aclose` timeout passes with events queued | Remaining events are counted in `dropped`; drain tasks are cancelled; clients closed |
| Injected `http_client` | Never closed by the dispatcher |
| Loop closed while its state exists | State is dropped on the next `enqueue` or `aclose` from any loop; clients of a closed loop are discarded without `await` |

## Public-Seam Test Blueprint

Add to `test_a2a_lifecycle.py`, using `httpx2.MockTransport`:

- `test_send_message_returns_before_a_slow_webhook_completes`: a transport handler that awaits an event; `send_message` returns while it is blocked; `drain()` completes after release.
- `test_webhook_events_for_one_task_arrive_in_order`
- `test_one_client_is_reused_across_deliveries_to_a_host`: count client constructions through a `transport` factory or by patching `httpx2.AsyncClient`; 50 events build one client.
- `test_hosts_sharing_an_address_do_not_share_a_client`
- `test_dns_validation_is_cached_for_the_ttl`: patch `socket.getaddrinfo` with a counter; 50 deliveries resolve once; after the TTL they resolve again.
- `test_full_queue_drops_and_counts`
- `test_aclose_drains_then_closes_built_clients_only`

Update existing tests in `test_a2a_lifecycle.py`, `test_a2a_protocol.py`, and `a2a_conformance_app.py` to import `httpx2` for the dispatcher transport and to `await dispatcher.drain()` before asserting on captured requests. The SNI assertion in `test_a2a_protocol.py` stays.

## Verification

```bash
uv run --no-sync ruff check src/py/vertebra/agent/a2a/service.py src/py/tests/integration/agent/a2a_conformance_app.py
uv run --no-sync mypy src/py/vertebra/agent/a2a/service.py
uv run --no-sync pytest src/py/tests/unit/agent/test_a2a_lifecycle.py src/py/tests/unit/agent/test_a2a_protocol.py -q
```

## Acceptance Criteria

- The new tests pass and both suites pass.
- `git grep -nE "\bhttpx\b" src/py/vertebra/agent/a2a/` returns nothing; `httpx2` appears only in `service.py`.
- `httpx2.AsyncClient(` appears once in `service.py`, inside `_client`.
- Measurement, recorded here before and after: with a mock webhook that takes 50 ms, time `send_message` for a task with one push config over 50 runs. Before is above 100 ms (two awaited deliveries); after is within 1 ms of the same call with no push config.
- Measurement: client constructions and `getaddrinfo` calls for 100 events to one host. Before is 100 and 100; after is 1 and 1.

## Notes & Discoveries

SNI check: `httpx2` passes `request.extensions` through `httpx2/_transports/default.py::AsyncHTTPTransport.handle_async_request` to `httpcore2`, and `httpcore2/_async/connection.py::AsyncHTTPConnection._connect` uses `request.extensions.get("sni_hostname")` as the TLS `server_hostname`. The `httpcore2` pool keys connections by origin (the validated IP and port), which is why clients are per host.

Done:

- `PushNotificationDispatcher` takes `max_pending`, `delivery_shards`, and `dns_ttl_seconds` and adds `enqueue`, `drain`, `aclose(timeout=)`, and `dropped`. Per-loop state is `_LoopDelivery` (shards, drain tasks, LRU of clients, pending count) in a dict keyed by loop under `_delivery_lock`; states of closed loops are dropped on the next lookup.
- `_resolve_target` and `_cached_target` implement the DNS validation cache (`OrderedDict`, 1,024 entries, successes for `dns_ttl_seconds`, `ValueError` for 10 s). `_deliver` resolves inline on a hit and through `anyio.to_thread.run_sync` on a miss. `set_config` and `A2AService._validate_push_url` go through the cache. `dns_ttl_seconds=0` disables caching.
- `_client(scheme, host, port)` is the only client construction (`httpx2.AsyncClient(` appears once). `httpx2` is loaded with `ensure_module("httpx2", package="httpx2", extra="httpx2")` because it is an optional extra; the `TYPE_CHECKING` import is `httpx2`.
- `dispatch` keeps its awaited behavior and loads configs through `anyio.to_thread.run_sync` when a cache store backs the dispatcher. The webhook body is `encode_json_bytes(event)` (same bytes as the previous decode/encode round trip).
- `A2AService._dispatch_update` is a plain method calling `enqueue`; `_cancel_task` and `_run_message` no longer await delivery. `_built_push_dispatcher` is set when the service builds the dispatcher, and `aclose` awaits `push_dispatcher.aclose()` before `close()`.

Test changes: `test_a2a_push_dispatcher_pins_validated_ip_and_blocks_dns_rebinding` builds its dispatcher with `dns_ttl_seconds=0`, because a cached address is reused inside the TTL by design (spec 2.12); the SNI assertion stays. `test_named_push_configs_keep_credentials_in_delivery_only` awaits `drain()`. All three listed test files import `httpx2`.

Verification: ruff and mypy pass on `service.py` and the conformance app; `test_a2a_lifecycle.py` and `test_a2a_protocol.py` pass with the seven new tests (87 tests across the A2A unit suites except wire). `git grep -nE "\bhttpx\b" src/py/vertebra/agent/a2a/` returns nothing.

Measurements (`t06_bench.py` scratch script; before loads the HEAD `service.py` from `git show`; load average 27):

| Measurement | Before | After |
| --- | --- | --- |
| `send_message` with one push config and a 50 ms webhook, median of 50 | 105.7 ms | 0.88 ms (0.20 ms with no push config) |
| Client constructions, `getaddrinfo` calls for 100 events to one host | 100, 100 | 1, 1 |

[^chapter-spec]: [Chapter spec](../spec.md), section 2.9.
