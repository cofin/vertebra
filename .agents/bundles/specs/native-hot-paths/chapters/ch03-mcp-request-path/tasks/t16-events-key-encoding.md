---
type: Task
id: native-hot-paths:ch03:t16
chapter_id: ch03-mcp-request-path
title: Encode the event key scope through serializers
description: Replace stdlib json.dumps in the MCP events binding key derivation with the sorted-order encoder in vertebra.utils.serializers.
status: draft
state: completed
priority: medium
verification_strategy: tdd
worksheet_format: compact
depends_on: []
read_set:
  - src/py/vertebra/agent/mcp/events.py
  - src/py/vertebra/utils/serializers/_json.py
  - .agents/bundles/specs/native-hot-paths/chapters/ch04-a2a-request-path/spec.md
  - src/py/tests/unit/agent/test_mcp_event_binding.py
files:
  - src/py/vertebra/agent/mcp/events.py
tests:
  - src/py/tests/unit/agent/test_mcp_event_binding.py
estimated_loc: 40
plan_revision: 1
plan_commit: null
commit: 11dfa042
sources:
  - id: research
    resource: .agents/bundles/research/native-hot-paths_20261128.md
    title: Section 4 item 13
  - id: root-spec
    resource: .agents/bundles/specs/native-hot-paths/spec.md
    title: Shared contract, sorted-order JSON encode
tags: [mcp, events, serialization]
---
# t16 — Encode the event key scope through serializers

## Objective & Scope Boundary

`EventsBinding._key` builds its HMAC scope with `json.dumps(..., sort_keys=True)`. Repository rules route JSON through `vertebra.utils.serializers`. [^research]

This task consumes the sorted-order encoder that ch04 adds to `vertebra.utils.serializers`. [^root-spec] It runs after that function exists. Read its name and signature from the ch04 chapter spec.

Out of scope: adding the encoder, and any other change to `events.py`.

## Bounded Read Manifest

- `events.py` — imports and `_key`.
- `src/py/vertebra/utils/serializers/_json.py` — the sorted-order encoder from ch04.
- The ch04 chapter spec — the encoder contract.

## Contracts & Edge Cases

- `_key` encodes `[identity.tenant_id, principal, name, arguments]` with the sorted-order encoder and passes the bytes to `hmac.digest(self._secret, b"mcp-events/v1:" + scope, "sha256")`.
- Remove `import json` from `events.py`.
- Key bytes change for scopes with non-ASCII text, because the stdlib escapes it and the serializer writes UTF-8. A cursor signed before the change is rejected once and the client polls from the start. The feature has not shipped.
- Argument mappings with equal content in different key order produce the same key.
- Argument values the serializer cannot encode raise the binding's existing invalid-params error. Check what `_key` callers do with an encoding error and keep that path.
- Rules: no inline `#` comments.

## Test Matrix

| Test | Assertion |
| --- | --- |
| Same arguments in two key orders | Cursors issued for one are accepted for the other |
| Different tenant, same arguments | Cursor rejected |
| Different principal | Cursor rejected |
| Arguments with non-ASCII text | Poll, then poll with the returned cursor, succeeds |
| Nested mapping arguments | Key order inside nested mappings does not matter |
| `events.py` module | Has no `json` attribute |

## Verification

```bash
make lint-py
uv run --no-sync pytest src/py/tests/unit/agent/test_mcp_event_binding.py -q
```

## Acceptance Criteria

- `events.py` contains no `json.dumps` and no `import json`.
- `_key` is faster for a five-field argument mapping; record before and after with `timeit` over 50000 calls.
- A poll and a follow-up poll through the binding's public methods succeed for each test row.


## Notes & Discoveries

- `_key` encodes the scope with `encode_json_sorted` from `vertebra.utils.serializers` (committed by ch04); `import json` is gone. Event arguments arrive as decoded JSON, so encoding cannot fail on them.
- Measurement, five-field arguments, 50000 calls: 2.11 µs before (`json.dumps` + `encode`), 0.36 µs after, scope encoding only.
- Verified: `test_mcp_event_binding.py` passes; ruff and mypy clean.

[^research]: [Review brief](../../../../../research/native-hot-paths_20261128.md), section 4 item 13.
[^root-spec]: [Root spec](../../../spec.md), section 2.2, sorted-order JSON encode owned by ch04.
