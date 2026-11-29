---
type: Task
id: native-hot-paths:ch03:t02
chapter_id: ch03-mcp-request-path
title: Compute JSON-RPC call shapes at registration
description: Add CallableShape and callable_shape to agent/core/jsonrpc.py and make JSONRPCRouter dispatch from a shape stored at register time.
status: draft
state: in_progress
priority: high
verification_strategy: tdd
worksheet_format: compact
depends_on: ["native-hot-paths:ch03:t01"]
read_set:
  - src/py/vertebra/agent/core/jsonrpc.py
  - src/py/tests/unit/agent/test_core_and_observability.py
files:
  - src/py/vertebra/agent/core/jsonrpc.py
tests:
  - src/py/tests/unit/agent/test_core_and_observability.py
estimated_loc: 110
plan_revision: 1
plan_commit: null
commit: null
sources:
  - id: research
    resource: .agents/bundles/research/native-hot-paths_20261128.md
    title: Section 4 item 3
  - id: chapter-spec
    resource: .agents/bundles/specs/native-hot-paths/chapters/ch03-mcp-request-path/spec.md
    title: Section 2.4
tags: [mcp, jsonrpc, dispatch]
---
# t02 — Compute JSON-RPC call shapes at registration

## Objective & Scope Boundary

`JSONRPCRouter._invoke_handler` stops calling `inspect.signature` per dispatch. [^research] The module exports `CallableShape` and `callable_shape` for t03, t04, and t12.

The dependency on t01 exists only because both tasks edit `test_core_and_observability.py`.

Out of scope: call sites in `skills.py`, `registry.py`, and `service.py`.

## Bounded Read Manifest

- `src/py/vertebra/agent/core/jsonrpc.py` — `JSONRPCRouter.register`, `dispatch`, `_invoke_handler`.
- `src/py/tests/unit/agent/test_core_and_observability.py` — `test_jsonrpc_single_batch_and_notification_silence`, `test_jsonrpc_router_passes_dict_params_without_unwrapping`, `test_jsonrpc_router_does_not_retry_handler_type_errors`.

## Contracts & Edge Cases

Types and function as in chapter spec section 2.4. [^chapter-spec]

- `JSONRPCRouter._handlers` becomes `dict[str, tuple[HandlerCallable, CallableShape]]`. `register` calls `callable_shape` once.
- `_invoke_handler(handler, shape, params, context)` builds context keyword arguments from `shape.context_names` and tests `"params" in shape.parameters`. Argument passing for `None`, `dict`, sequence, and scalar `params` stays as it is now.
- `context_names` uses the current predicate: the parameter is named `context`, or its annotation object has `__name__ == "AgentContext"`. String annotations match by name only, as now.
- `callable_shape` catches `TypeError` and `ValueError` from `inspect.signature` and returns an empty shape.
- Replace `inspect.isawaitable(result)` with the same check; it is not a signature call and stays.
- Add `CallableShape` and `callable_shape` to `__all__`.
- No inline `#` comments; `msgspec.Struct(frozen=True, gc=False)` for the value object.

## Test Matrix

| Test | Assertion |
| --- | --- |
| Handler with `context` parameter | Receives the dispatch context |
| Handler annotated `ctx: AgentContext` | Receives the context under `ctx` |
| Handler with `params` parameter | Receives the dict unexpanded |
| Handler with keyword parameters | Receives the dict expanded |
| Positional list `params` | Passed positionally |
| Builtin handler without a signature | Called with no injected context |
| Handler re-registered under the same method | The new shape is used |
| `callable_shape` on a function with `*args` | `has_varargs` is true and `positional` lists named parameters |

## Verification

```bash
make lint-py
uv run --no-sync pytest src/py/tests/unit/agent/test_core_and_observability.py -q
```

## Acceptance Criteria

- No `inspect.signature` call remains on the dispatch path of `jsonrpc.py`.
- Dispatch of a no-op async handler is at least 5 µs faster. Record before and after:

```bash
uv run --no-sync python -c "import asyncio,timeit; from vertebra.agent.core.jsonrpc import JSONRPCRouter, JSONRPCRequest; r=JSONRPCRouter();
async def h(params=None, context=None): return {}
r.register('m', h); q=JSONRPCRequest(method='m', id=1, params={}); loop=asyncio.new_event_loop(); n=20000
async def run():
    for _ in range(n): await r.dispatch(q, None)
t=timeit.timeit(lambda: loop.run_until_complete(run()), number=1); print(t/n*1e6, 'us')"
```

- Existing router tests pass unchanged.


## Notes & Discoveries

- `JSONRPCRouter.register` stores `(handler, callable_shape(handler))`; `_invoke_handler(handler, shape, params, context)` reads `shape.context_names` and `shape.parameters`. No `inspect.signature` call remains on the dispatch path.
- `callable_shape` returns the module constant `UNKNOWN_CALL_SHAPE` itself when the signature is unavailable. A callable with no parameters returns an equal but distinct `CallableShape()`, so callers that must tell the two apart (t12 completion callbacks) compare with `is`. `UNKNOWN_CALL_SHAPE` is exported.
- The predicate matches an annotation object whose `__name__` is `AgentContext`; `AgentContext | None` is a union without `__name__` and does not match, as before.
- Measurement, no-op async handler, 20000 dispatches, minimum of 7 (load average 5–28 during the run): 4.41 µs before, 0.53 µs after. The whole dispatch cost less than the 5 µs gain the acceptance line names; the saving is 3.9 µs.
- Verified: ruff, mypy, pyright clean on `jsonrpc.py` and the test file; `test_core_and_observability.py` passes.

- Remaining: the 5 µs acceptance bound exceeds the whole pre-change dispatch (4.41 µs), so no change can meet it as written. The dispatch now costs 0.53 µs. `/flow:revise ch03-mcp-request-path` restates the bound against the measured baseline, after which this task closes at `11dfa042`.

[^research]: [Review brief](../../../../../research/native-hot-paths_20261128.md), section 4 item 3.
[^chapter-spec]: [Chapter spec](../spec.md), section 2.4.
