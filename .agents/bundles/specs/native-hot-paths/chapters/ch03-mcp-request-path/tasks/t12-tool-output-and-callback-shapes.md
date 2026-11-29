---
type: Task
id: native-hot-paths:ch03:t12
chapter_id: ch03-mcp-request-path
title: Encode tool output once and store callback shapes
description: Encode a Struct tool result once, call the subscription authorizer and completion callbacks from stored shapes, and delete the dead classifier variable.
status: draft
state: completed
priority: medium
verification_strategy: tdd
worksheet_format: compact
depends_on: ["native-hot-paths:ch03:t04", "native-hot-paths:ch03:t11"]
read_set:
  - src/py/vertebra/agent/mcp/service.py
  - src/py/vertebra/agent/mcp/registry.py
  - src/py/vertebra/agent/core/jsonrpc.py
  - src/py/tests/unit/agent/test_mcp_core_and_plugin.py
files:
  - src/py/vertebra/agent/mcp/service.py
tests:
  - src/py/tests/unit/agent/test_mcp_core_and_plugin.py
estimated_loc: 90
plan_revision: 1
plan_commit: null
commit: 11dfa042
sources:
  - id: research
    resource: .agents/bundles/research/native-hot-paths_20261128.md
    title: Section 4 items 3 and 10 and correctness notes
  - id: chapter-spec
    resource: .agents/bundles/specs/native-hot-paths/chapters/ch03-mcp-request-path/spec.md
    title: Requirements M3, M10, M14 and section 2.4
tags: [mcp, serialization, dispatch]
---
# t12 — Encode tool output once and store callback shapes

## Objective & Scope Boundary

Three small costs in `service.py` are removed. [^research]

1. `_format_tool_output` encodes a `msgspec.Struct` result twice and decodes it once.
2. `_authorize_subscription` and `_invoke_completion_callback` call `inspect.signature` on every request.
3. `_native_classify_jsonrpc_frame = None` at the end of the module is unused.

Out of scope: `JSONRPCRouter` (t02) and registry storage of completion shapes (t04).

## Bounded Read Manifest

- `service.py` — `_format_tool_output`, `_authorize_subscription`, `_handle_completion`, `_invoke_completion_callback`, the module tail, `MCPCore.__init__`.
- `registry.py` — `get_completion_shape` from t04.
- `jsonrpc.py` — `CallableShape`, `callable_shape` from t02.

## Contracts & Edge Cases

- `_format_tool_output`, Struct branch: `encoded = encode_json_bytes(raw_result)`; `structured = decode_json(encoded)`; text is `encoded.decode("utf-8")`. One encode, one decode.
- `MCPCore.__init__` stores `self._subscription_authorizer_shape = callable_shape(authorizer)` when `config.subscription_authorizer` is set. `_authorize_subscription` chooses the call form from `shape.positional` and `shape.has_varargs` with the current rules. [^chapter-spec]
- `_handle_completion` calls `self.registry.get_completion_shape(ref_name)` and passes the shape to `_invoke_completion_callback`, which keeps the current argument rules. A callback without a signature has an empty shape and is called as `callback(arg_name, arg_value)`, as now.
- Remove the `_native_classify_jsonrpc_frame` assignment and any import that only it needs. Remove `import inspect` only if no other use remains; `inspect.isawaitable` uses remain.
- Rules: no inline `#` comments, JSON through `vertebra.utils.serializers`.

## Test Matrix

| Test | Assertion |
| --- | --- |
| Tool returns a `msgspec.Struct` | `structuredContent` equals the Struct as builtins; text content is its JSON |
| Tool returns a Struct with a nested Struct and a `datetime` | Text and structured content agree |
| Authorizer `(uri)` | Called with the URI |
| Authorizer `(context, uri)` | Called in that order |
| Authorizer `(uri, context)` | Called in that order |
| Authorizer with no parameters | Called with none |
| Completion callback `(name, value)` | Called with argument name and value |
| Completion callback `(name, value, context)` | Receives the context |
| Completion callback `(ref, name, value)` | Receives the reference name |
| Completion callback `(value)` | Receives the value only |
| `vertebra.agent.mcp.service` attribute `_native_classify_jsonrpc_frame` | Absent |

## Verification

```bash
make lint-py
uv run --no-sync pytest src/py/tests/unit/agent/test_mcp_core_and_plugin.py -q
```

## Acceptance Criteria

- `_format_tool_output` for a ten-field Struct is faster; record before and after with `timeit` over 20000 calls.
- `completion/complete` and `resources/subscribe` through `MCPCore.handle` no longer call `inspect.signature`; assert with a patch that raises if it is called after startup.
- Wire output for the tested cases is unchanged.


## Notes & Discoveries

- `_invoke_completion_callback` receives the shape from `registry.get_completion_shape` and calls `callback(arg_name, arg_value)` when the shape is `UNKNOWN_CALL_SHAPE` (no signature), and `callback()` for a callback with no parameters, as before.
- `MCPCore.__init__` stores `_subscription_authorizer_shape`; a callable without a signature gets `UNKNOWN_CALL_SHAPE` and is called with no arguments, where before `inspect.signature` raised inside the `try` and the subscription was denied. A callable that rejects zero arguments is still denied.
- Measurement, ten-field Struct, 20000 calls (load average 5–28 during the run): 1.84 µs before, 1.55 µs after.
- Verified: `test_mcp_core_and_plugin.py` passes; the completion and subscription tests patch `inspect.signature` to raise after startup.

[^research]: [Review brief](../../../../../research/native-hot-paths_20261128.md), section 4 items 3 and 10 and correctness notes.
[^chapter-spec]: [Chapter spec](../spec.md), requirements M3, M10, M14, and section 2.4.
