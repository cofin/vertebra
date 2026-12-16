---
type: Task
id: "ch03:t05"
chapter_id: ch03-build-codegen-grpc-apex
title: "Issue #546 (part 2): Lock ProcedureRegistry reads and support nested Protobuf blocks and integer types"
description: "Protect all ProcedureRegistry reads under _lock, parse nested message/enum/oneof/option blocks in ProtobufParser, and map integer primitives to int64 in ProtobufGenerator."
worksheet_format: full
status: draft
state: completed
priority: high
verification_strategy: regression_tdd
depends_on:
  - "ch03:t04"
read_set:
  - "src/py/vertebra/build/codegen/procedures.py:111-183"
  - "src/py/vertebra/build/codegen/protobuf.py:43-110"
  - "src/py/vertebra/build/codegen/protobuf.py:158-245"
  - "src/py/vertebra/build/codegen/protobuf.py:465-525"
  - "src/py/vertebra/build/codegen/protobuf.py:578-615"
  - "src/py/tests/unit/build/codegen/test_codegen_typescript.py:85-183"
files:
  - src/py/vertebra/build/codegen/procedures.py
  - src/py/vertebra/build/codegen/protobuf.py
tests:
  - src/py/tests/unit/build/codegen/test_codegen_suite.py
  - src/py/tests/unit/build/codegen/test_codegen_typescript.py
estimated_loc: 160
plan_revision: 1
plan_commit: "468b320"
state_revision: 1
claimed_by: null
claimed_at: null
commit: 15243f604
sources:
  - id: codegen-procedures
    resource: repo:src/py/vertebra/build/codegen/procedures.py::ProcedureRegistry
    title: "Thread-safe RPC procedure registry"
  - id: codegen-protobuf
    resource: repo:src/py/vertebra/build/codegen/protobuf.py::ProtobufParser.parse
    title: "Protobuf v3 parser and generator"
tags:
  - codegen
  - procedures
  - protobuf
completed_at: 2026-12-16T01:05:25Z
blocked_reason: null
---

## Objective & Scope Boundary

Complete GitHub issue `#546` by guarding all `ProcedureRegistry` read methods with `_lock` in `src/py/vertebra/build/codegen/procedures.py`, replacing flat `[^{}]*` block regexes in `src/py/vertebra/build/codegen/protobuf.py` with balanced-brace scanning for nested `message`, `enum`, `oneof`, and `option` bodies, and mapping integer `PrimitiveType` nodes to `int64` instead of `double`.

## Bounded Read Manifest

- `src/py/vertebra/build/codegen/procedures.py:111-183` — `ProcedureRegistry` locking across `register`, `unregister`, `get`, `get_all`, `get_version`, `clear`, `__len__`, and `__contains__`.
- `src/py/vertebra/build/codegen/protobuf.py:43-110` — proto3 regexes and type lookup tables.
- `src/py/vertebra/build/codegen/protobuf.py:158-245` — `ProtobufParser.parse` message, enum, and service extraction.
- `src/py/vertebra/build/codegen/protobuf.py:465-525` — `ProtobufGenerator.load_runtime_types` and `generate_python_stubs` class emission.
- `src/py/vertebra/build/codegen/protobuf.py:578-615` — `ProtobufGenerator._node_to_proto_type` and `_primitive_to_proto`.
- `src/py/tests/unit/build/codegen/test_codegen_typescript.py:85-183` — bidirectional Protobuf tests.

## Symbol & Signature Contracts

- `ProcedureRegistry`:
  - Wrap `get(self, name: str)`, `get_all(self)`, `get_version(self)`, `__len__(self)`, and `__contains__(self, name: str)` inside `with self._lock:` (also ensure `__init__` sets `_procedures`, `_version`, `_initialized` under `self._lock` if uninitialized).
  - None of those methods call each other while holding `_lock`, avoiding re-entrancy deadlocks.
- `ProtobufParser`:
  - Replace `_PROTO_MESSAGE_RE`, `_PROTO_ENUM_RE`, and `_PROTO_SERVICE_RE` `[^{}]*` extraction with a balanced `{ ... }` block scanner helper `_extract_named_blocks(text: str, keyword: str)` (and recursive message traversal).
  - Inside a `message` body:
    - Extract nested `message <Inner> { ... }` and nested `enum <InnerEnum> { ... }` definitions under Python-valid identifiers in `spec.messages` and `spec.enums` (`Inner` when unambiguous, or `Outer_Inner` on collision). Maintain a separate qualified lookup table (`"Outer.Inner"` -> registered identifier) so field references inside `Outer` resolve nested definitions first without storing dotted keys in `spec.messages`.
    - Flatten `oneof <group> { ... }` fields as optional fields on the enclosing `ProtoMessageSpec` (preserving field number and type).
    - Skip multi-line/brace `option ... = { ... };` and `reserved ...;` statements without truncating or corrupting surrounding fields.
  - Inside a `service` body, parse `rpc ...` statements even when an RPC contains a trailing `{ option ...; }` block.
- `ProtobufGenerator._node_to_proto_type` / `_primitive_to_proto`:
  - Map `PrimitiveType(kind="number", format="integer")` to `"int64"` while keeping `PrimitiveType(kind="number", format=None)` as `"double"`.

## Edge Cases & Error Semantics

- Never store dotted keys such as `"Outer.Inner"` in `spec.messages` or `spec.enums`: `ProtobufGenerator.load_runtime_types` and `ProtobufGenerator.generate_python_stubs` emit `msg_name` verbatim as a Python class name (`class {msg_name}(msgspec.Struct, ...):` and `msgspec.defstruct(msg_name, ...)`). Every key in `spec.messages` must be a valid Python identifier (`Inner` when unambiguous, or `Outer_Inner` on collision), and field type references on `ProtoFieldSpec` must store the resolved identifier.
- Unbalanced `{` or `}` in malformed `.proto` input raises `ValueError` with context rather than looping infinitely or silently dropping trailing declarations.
- String literals inside `option` blocks containing `{` or `}` do not skew brace depth counting.
- Existing `test_bidirectional_protobuf_routes_and_procedures` and `test_protobuf_stubs_defer_only_forward_references` remain passing (`User.id: int` now emits `int64 id = 1;` cleanly, and `ProtobufParser.parse` maps `int64` back to Python `int`).

## Public-Seam Test Blueprint

- In `test_codegen_suite.py`:
  - Verify `ProcedureRegistry` concurrent `register`/`get`/`get_all`/`get_version`/`len`/`in` calls across worker threads complete without `RuntimeError: dictionary changed size during iteration` or race failures.
  - Verify `ProtobufGenerator.generate` emits `int64` for `int` fields and `double` for `float` fields.
- In `test_codegen_typescript.py`:
  - Add a parametrized test for `ProtobufParser.parse` covering nested `message`, nested `enum`, colliding nested message names (`OuterA.Item` and `OuterB.Item`), `oneof`, RPC `{ option ...; }` bodies, and brace-containing `option` statements, verifying parsed `messages`, `enums`, `services`, `declared_types`, and that `ProtobufGenerator.generate_python_stubs` and `load_runtime_types` emit valid Python identifiers with zero dotted class names.

## Verification

```bash
uv run --no-sync ruff check src/py/vertebra/build/codegen/procedures.py src/py/vertebra/build/codegen/protobuf.py src/py/tests/unit/build/codegen/test_codegen_suite.py src/py/tests/unit/build/codegen/test_codegen_typescript.py && uv run --no-sync mypy src/py/vertebra/build/codegen/procedures.py src/py/vertebra/build/codegen/protobuf.py src/py/tests/unit/build/codegen/test_codegen_suite.py src/py/tests/unit/build/codegen/test_codegen_typescript.py && uv run --no-sync pytest src/py/tests/unit/build/codegen/test_codegen_suite.py src/py/tests/unit/build/codegen/test_codegen_typescript.py -q --tb=short
```

## Acceptance Criteria

- [x] All `ProcedureRegistry` read methods acquire `self._lock`.
- [x] `ProtobufParser.parse` handles nested messages, nested enums, `oneof`, and `option` blocks via balanced brace scanning.
- [x] `ProtobufGenerator` emits `int64` for Python `int` (`format="integer"`) and `double` for `float`.
- [x] Targeted Ruff, Mypy, and pytest checks pass.

## Notes & Discoveries

- `test_codegen_suite.py` and `test_codegen_typescript.py` already run in `< 7s`; keep all assertions deterministic without timing sleeps.
- `ProcedureRegistry.__init__` acquires `self._lock` directly around `_initialized` rather than double-checked locking so mypy type narrowing remains reachable.
- `ProtobufParser` strips comments string-aware (`_strip_proto_comments`) before `_extract_named_blocks` / `_iter_scope_items` so `"http://..."` and `"{...}"` inside option string literals do not corrupt comment stripping or brace depth, and registers nested definitions before enclosing messages under Python-valid identifiers (`Inner` or `Outer_Inner` on collision).
- Targeted checks (`ruff format --check`, `ruff check`, `mypy`, `pyright`, and `pytest`) ran with `UV_CACHE_DIR=/tmp/uv-cache` because `~/.cache/uv` is read-only in this sandbox; repo-wide `make lint` (`_lint-fix`) was not run to avoid mutating concurrent workers' files.
