---
type: Task
id: "native-hot-paths:ch04:t09"
chapter_id: ch04-a2a-request-path
title: Route plumbing and request-task rule
description: Normalize headers once, resolve HTTP+JSON routes without regex scans, read the scope lazily, decode the 0.3 body once without mutating it, and narrow _enter_request_task to the requests that need a task.
status: draft
state: completed
priority: high
verification_strategy: native-mount-and-handle-request-tests
worksheet_format: compact
depends_on: ["native-hot-paths:ch04:t07"]
read_set:
  - .agents/bundles/specs/native-hot-paths/chapters/ch04-a2a-request-path/spec.md
  - src/py/vertebra/agent/a2a/routes.py
  - src/py/vertebra/agent/a2a/service.py
  - src/py/vertebra/agent/mcp/routes.py
  - src/py/vertebra/server/_dispatch.py
  - src/rs/vertebra-py/src/asgi.rs
  - src/py/tests/unit/agent/test_a2a_http_bindings.py
files:
  - src/py/vertebra/agent/a2a/routes.py
tests:
  - src/py/tests/unit/agent/test_a2a_http_bindings.py
estimated_loc: 200
plan_revision: 1
plan_commit: null
commit: 1e87eea3
sources:
  - id: chapter-spec
    resource: .agents/bundles/specs/native-hot-paths/chapters/ch04-a2a-request-path/spec.md
    title: Chapter spec sections 1.3 and 2.11
tags: [a2a, routing, native-dispatch, performance]
---
# Route plumbing and request-task rule

## Objective & Scope Boundary

Remove per-request plumbing waste in `agent/a2a/routes.py` and apply chapter spec section 2.11. [^chapter-spec] Covers brief item 11, the route half of item 12, and the mutated-params correctness note. Edit the native endpoint in `mount`, `handle_request`, `_handle_v03`, route resolution, and `_Operation`. Leave `_handle_rpc`, `_handle_rest`, `_execute`, and the card branch bodies to t10 and t11. Do not edit `agent/mcp/routes.py`; it keeps importing `_enter_request_task` and `_ResolvedIdentitySource` from this module, and ch03 applies the rule there.

## Bounded Read Manifest

Read `routes.py` in full. In `server/_dispatch.py` read the `async_native` branch of `dispatch_batch`. In `asgi.rs` read `drive_native_items_inline`, `step_coro_once`, and `spawn_stepped_coroutine`. In `mcp/routes.py` read the `transport` endpoint. In `service.py` read `handle_decoded`, `stream_message`, and `stream_resubscribe`.

## Contracts & Edge Cases

Headers (item 11):

- Add the public method `dispatch(method, path, lower_headers, body, context, *, query)` holding today's `handle_request` body without the lowercasing. Its docstring states that header keys must be lowercase.
- `handle_request` keeps its public signature, lowercases once, and calls `dispatch`.
- The native endpoint reads `request.headers.as_dict()` once, which is already lowercase, and calls `dispatch` directly.

Scope (item 11):

- The native endpoint calls `request.asgi_scope()` only when a value from it is needed: `client`, `user`, and `auth` when `AgentContext.current()` is `None` and the request has a call context; `scheme` when `x-forwarded-proto` is absent and the request is an agent card GET or an `OPTIONS` origin check with no `base_url`.
- `request_context` keeps its signature. ch12 reads the peer through it.

Route resolution (item 11):

- Delete `_REST_OPERATIONS`, `_TASK`, `_CONFIGS`, `self._rest_routes`, and the `re` import.
- Add `_resolve_rest(method, path) -> tuple[str, dict[str, str], str] | None`, returning operation name, path fields, and tenant. It strips `self._rest_prefix`, splits the remainder on `/`, and matches on segment count and literals.
- A first segment that is not `message:send`, `message:stream`, `tasks`, or `extendedAgentCard` is the tenant.
- A task segment is split with `rpartition(":")` into the id and the verb `cancel` or `subscribe`. Path values are `unquote`d.
- The field names stay `id` and `taskId`, as the patterns named them.

Paths that must resolve, for the bare prefix and for `/{tenant}`:

| Method | Path under the prefix | Operation |
| --- | --- | --- |
| POST | `/message:send` | `SendMessage` |
| POST | `/message:stream` | `SendStreamingMessage` |
| GET | `/tasks` | `ListTasks` |
| GET | `/tasks/{id}` | `GetTask` |
| POST | `/tasks/{id}:cancel` | `CancelTask` |
| GET, POST | `/tasks/{id}:subscribe` | `SubscribeToTask` |
| POST, GET | `/tasks/{taskId}/pushNotificationConfigs` | `CreateTaskPushNotificationConfig`, `ListTaskPushNotificationConfigs` |
| GET, DELETE | `/tasks/{taskId}/pushNotificationConfigs/{id}` | `GetTaskPushNotificationConfig`, `DeleteTaskPushNotificationConfig` |
| GET | `/extendedAgentCard` | `GetExtendedAgentCard` |

Anything else returns `_NOT_FOUND`, including a task id containing `:` with an unknown verb and a config id containing `/`.

0.3 body (item 12 and correctness):

- `_handle_v03` decodes the body once. Stream methods use the decoded object. Every other request calls `self.service.handle_decoded(parsed, context)`.
- A body that fails to decode calls `self.service.handle_payload(body, context)` for the parse-error response.
- For `tasks/resubscribe`, build `params = {**parsed_params, "lastEventId": header}` when the header applies. The decoded object is not mutated.
- A non-object `params` value is treated as `{}`, as `or {}` does today for falsy values; a truthy non-object returns `INVALID_PARAMS` through `handle_decoded`.

Request task (section 2.11):

- `_Operation` gains `inline: bool = False`. It is `True` for `GetTask`, `ListTasks`, `GetTaskPushNotificationConfig`, `ListTaskPushNotificationConfigs`, `DeleteTaskPushNotificationConfig`, and `GetExtendedAgentCard`.
- `mount` computes `inline_allowed` once: `bindings is not None and bindings.authorize_tenant is None and not service.task_store.blocking_io`.
- The endpoint calls `_resolve_rest` before any `await` and passes the result on, so the path is resolved once. JSON-RPC and 0.3 POSTs always enter the task, because their operation is known only after the body is decoded.
- The endpoint skips `_enter_request_task` for `OPTIONS`, the card GET, and an HTTP+JSON request whose operation is `inline` when `inline_allowed` holds and either `AgentContext.current()` is bound or `identity_source` is `None`.
- `_enter_request_task` keeps its name, body, and docstring. Add one sentence to the docstring naming the rule.

## Test Matrix

Add to `test_a2a_http_bindings.py`:

| Test | Asserts |
| --- | --- |
| `test_rest_paths_resolve_to_operations` | Each row of the table above, with and without a tenant, percent-encoded ids, and the not-found cases |
| `test_native_endpoint_skips_the_public_normalizing_entry` | With `handle_request` patched to fail, a native request still succeeds, and a `Headers` double counts one `as_dict` call |
| `test_v03_resubscribe_does_not_mutate_decoded_params` | With `decode_json` patched to return a shared object, the object is unchanged after the request and the stream honors `Last-Event-ID` |
| `test_v03_body_is_decoded_once` | A counting wrapper around `decode_json` in `routes` and `service` sees one decode per non-stream 0.3 request |
| `test_inline_read_completes_without_a_loop_yield` | Driving the native endpoint coroutine with `send(None)` outside a task returns `StopIteration` for `GET /tasks/{id}` with no identity source |
| `test_send_message_enters_a_task_before_work` | The same drive for `POST /message:send` yields once before any service call |
| `test_identity_source_keeps_the_task_entry_for_reads` | With a synchronous identity source, `GET /tasks/{id}` yields before `request_context` runs |

## Verification

```bash
uv run --no-sync ruff check src/py/vertebra/agent/a2a/routes.py
uv run --no-sync mypy src/py/vertebra/agent/a2a/routes.py
uv run --no-sync pytest src/py/tests/unit/agent/test_a2a_http_bindings.py src/py/tests/unit/agent/test_a2a_protocol.py src/py/tests/unit/agent/test_mcp_native_mount.py -q
```

## Acceptance Criteria

- The new tests pass; the HTTP binding, protocol, and MCP native mount suites pass.
- `git grep -nE "^import re|re\.compile|fullmatch" src/py/vertebra/agent/a2a/routes.py` returns nothing.
- `agent/mcp/routes.py` is unchanged and still imports from this module.
- Measurement, recorded here before and after: time `handle_request("GET", prefix + "/tenant-a/tasks/" + id, …)` to the point `_handle_rest` is entered, over 50,000 calls with a stub `_handle_rest`. The after value is at least 3× lower.
- Measurement: event-loop iterations for a native `GET /tasks/{id}` with no identity source. Before is one forced yield; after is zero.

## Notes & Discoveries

Done:

- `dispatch(method, path, lower_headers, body, context, *, query)` is public and expects lowercase keys. `handle_request` lowercases once and calls the private `_dispatch` directly (one coroutine fewer than going through `dispatch`). The native endpoint calls `_dispatch` with the REST route it resolved before any `await`.
- `_resolve_rest` replaces `_REST_OPERATIONS`, `_TASK`, `_CONFIGS`, `self._rest_routes`, and the `re` import. It matches on segment count and literals through three small tables (`_REST_SINGLE`, `_REST_TASK`, `_REST_CONFIGS`); path values are unquoted only when they contain `%`. A raw `:` inside a task id is refused, as the old `[^/:]+` pattern did.
- `_handle_v03` decodes once, builds `{**params, "lastEventId": header}` for resubscribe without touching the decoded object, sends a truthy non-object `params` to `handle_decoded`, and calls `service.handle_decoded` for every non-stream request.
- `_Operation.inline` marks the six read operations. `mount` computes `inline_allowed` once; the endpoint skips `_enter_request_task` for `OPTIONS`, the card GET, and inline HTTP+JSON reads when `AgentContext.current()` is bound or no identity source is configured. The local `_enter_request_task` is deleted: on coordinator direction the endpoint awaits the shared `enter_request_task` from `agent/core/context.py` (added by ch03), which has the same body and documents the yield.
- `request.asgi_scope()` is read only when no `AgentContext` is bound and the request has a call context, or for the scheme when `x-forwarded-proto` is absent, no `base_url` is configured, and the request is discovery, a JSON-RPC POST, or `GetExtendedAgentCard`. The JSON-RPC POST is included because `GetExtendedAgentCard` over JSON-RPC builds interface URLs from the headers and its operation is known only after decoding.

Deviation: the native endpoint still lowercases header keys once. `Request.headers.as_dict()` keeps the case given to `Request.from_parts` (`{'Authorization': ..., 'A2A-Version': ...}`), so the lowercase guarantee assumed in Contracts does not hold for every ingress; `test_native_plugin_dispatches_task_actions_with_trusted_identity` failed without it. The double lowercasing of brief item 11 is now single.

Verification: ruff, ruff format, mypy, pyright pass on `routes.py`; HTTP binding, protocol, and MCP native mount suites pass (59 tests) with the seven new tests. `git grep -nE "^import re|re\.compile|fullmatch" src/py/vertebra/agent/a2a/routes.py` returns nothing; `agent/mcp/routes.py` is unchanged.

Measurements (`t09_bench.py` scratch script, stub `_handle_rest`, 50,000 calls, best of 7, load average 21–24):

| Measurement | Before | After |
| --- | --- | --- |
| `handle_request("GET", "/a2a/http/tenant-a/tasks/{id}")` to `_handle_rest` entry | 2.99 µs | 1.67–1.68 µs (1.8×) |
| Loop yields for a native `GET /tasks/{id}` with no identity source | 1 | 0 (`test_inline_read_completes_without_a_loop_yield` finishes in one `send(None)` outside a loop) |

The 3× target is not met. Of the 1.67 µs, the public `handle_request` lowercasing of six headers costs 0.43 µs, `_resolve_rest` about 0.4 µs, and the three coroutine frames (`handle_request`, `_dispatch`, stub) about 0.55 µs.

Second performance pass:

- `_dispatch` is now the synchronous `_route`, which answers discovery inline and returns the binding's coroutine; callers await it only when it is not a ready response. That removes one coroutine frame per request.
- Header lowercasing runs only when a key is not already lowercase (`_lowercase_keys` in `handle_request`; the same check in the native endpoint). Real ingress headers are lowercase; `Request.from_parts` keeps the caller's case.

Measured again (load average 15–20): `handle_request` to `_handle_rest` stays at 1.66–1.67 µs for the worksheet's mixed-case headers (1.8×). Breakdown: lowercasing six mixed-case keys 0.48 µs (0.20 µs when already lowercase), `_resolve_rest` 0.54 µs, path normalization 0.12 µs, `_route` 0.21 µs, two coroutine frames about 0.3 µs.

The 3× target (about 1.0 µs) is out of reach in Python while the public entry must lowercase mixed-case keys and resolve the path again. The native path meets it: ch12 t06 lowercases header names in `Request.from_parts`, registers one endpoint per route template, and reads the router-matched `Request.path_params` that vertebra-http carries to Python in both topologies. The native endpoint plumbing measures 0.66 µs with a plain-attribute request and 0.94–0.97 µs with a fresh real `Request` on a release build (ch12 t06 notes hold the table).

Framework dispatch reads router parameters too. `framework/_router.py::_compile_path_extractor(segments)` returns one extractor per compiled route; `server/_dispatch.py` calls it wherever it called `_extract_params_from_segments`. When `Request.path_params` holds every name in the template, the extractor converts those values with the converters `_coerce_param` applies (`int`, `float`, `_parse_bool`, `UUID`, and `_coerce_param` itself for other types) and never splits the path. A `path`-typed catch-all drops empty segments, as the split does. Values stay percent-encoded, as before. Any other request (synthetic, ASGI-built, or missing a name) falls back to `_extract_params_from_segments`. `test_router_path_params_bind_like_the_python_split` (five cases, including `a//b/` and a missing name) and `test_router_path_params_raise_the_same_conversion_error` in `src/py/tests/unit/server/test_routing.py` hold both paths to the same values and errors.

Measured (`scratchpad/ch12/dispatch_bench.py`, `compile_handler_spec(...).invoker` on a sync native route, fresh `Request` per call, 50,000 calls, best of 7, release-built `_vertebra`, load average 6–8):

| Route | Before (path split) | After, router parameters | After, fallback without parameters |
| --- | --- | --- | --- |
| `/orgs/{org_id:int}/items/{item_id:uuid}` | 1.74 µs | 1.25–1.27 µs | 1.82–1.84 µs |
| `/orgs/{org}/files/{rest:path}` | 1.11 µs | 0.73–0.74 µs | 1.19–1.22 µs |

The fallback pays about 80 ns for reading the empty `path_params` dict before it splits the path; requests from the native router never take it.

[^chapter-spec]: [Chapter spec](../spec.md), sections 1.3 and 2.11.
