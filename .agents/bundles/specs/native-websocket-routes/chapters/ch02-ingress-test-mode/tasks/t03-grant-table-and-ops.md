---
type: Task
id: "native-websocket-routes:ch02:t03"
chapter_id: ch02-ingress-test-mode
title: Grant table and operation codec
description: Add the harness grant table that implements IngressSink.put_grant with the Rust expiry, validity, duplicate, and capacity rules, plus encoders for open, frame, recheck, and close operations and the reply decoder.
status: draft
state: completed
priority: P2
verification_strategy: tdd
worksheet_format: full
depends_on: ["native-websocket-routes:ch02:t02"]
read_set:
  - .agents/bundles/specs/native-websocket-routes/chapters/ch02-ingress-test-mode/spec.md
  - src/rs/vertebra-http/src/realtime.rs
  - src/rs/vertebra-core/src/realtime.rs
  - src/rs/vertebra-py/src/realtime.rs
  - src/py/vertebra/server/_realtime.py
files:
  - src/py/vertebra/testing/_ingress_ops.py
  - src/py/tests/unit/testing/test_ingress_ops.py
tests:
  - src/py/tests/unit/testing/test_ingress_ops.py
estimated_loc: 200
plan_revision: 3
plan_commit: fca54f3a7
claimed_by: null
claimed_at: null
commit: 27c89ae566e91ba137613c43a021e35de9d5ca64
last_verified_at: 2026-12-11T16:08:32Z
last_verified_commit: 27c89ae566e91ba137613c43a021e35de9d5ca64
verification_evidence: "pytest test_ingress_ops.py: 13 passed; ruff, mypy, pyright clean"
sources:
  - id: grant-table
    resource: repo:src/rs/vertebra-http/src/realtime.rs
    title: "LocalGrantTable put/take, GrantStore::consume, RealtimeOp::encode"
  - id: grant-record
    resource: repo:src/rs/vertebra-core/src/realtime.rs::GrantRecord
    title: "Field limits"
  - id: grant-put
    resource: repo:src/rs/vertebra-py/src/realtime.rs::realtime_grant_put
    title: "Python-facing errors"
  - id: realtime-worker
    resource: repo:src/py/vertebra/server/_realtime.py::encode_reply
    title: "Reply framing [kind u8][len u32][bytes]"
tags: [testing, realtime, ingress]
---

## Objective & Scope Boundary

Port the grant table and the operation byte formats [^grant-table]. No admission logic (t04) and no connection loop (t06).

## Bounded Read Manifest

- `vertebra-http/src/realtime.rs`: `LocalGrantTable::put`/`take`, `GrantStore::consume`, `RealtimeOp::encode`, `decode_reply`.
- `vertebra-core/src/realtime.rs`: `GRANT_DIGEST_BYTES`, `GRANT_MAX_FIELD_BYTES`, `GRANT_MAX_SESSION_BYTES`, `GrantRecord::validate` [^grant-record].
- `vertebra-py/src/realtime.rs`: `realtime_grant_put` [^grant-put].
- `_realtime.py`: `encode_reply`, `RealtimeRequest` [^realtime-worker].

## Symbol & Signature Contracts

```python
class IngressGrantTable:
    def __init__(self, capacity: int, clock: Callable[[], float]) -> None: ...
    def put_grant(self, digest: bytes, mount: str, audience: str, origin: str, topic: str,
                  session: bytes, expires_at_ms: int, session_expires_at_ms: int) -> bool: ...
    def consume(self, digest: bytes, *, mount: str, audience: str, origin: str, topic: str) -> bytes | None: ...

def encode_open_op(conn_id: int, client_ip: str, origin: str | None, session: bytes) -> bytes: ...
def encode_frame_op(conn_id: int, payload: bytes) -> bytes: ...
def encode_recheck_op(conn_id: int) -> bytes: ...
def encode_close_op(conn_id: int, code: int) -> bytes: ...
def decode_reply(body: bytes) -> list[tuple[int, bytes]]: ...
```

- `put_grant` follows the chapter section 2.3 table, taking `now_ms` from `clock()`.
- `consume` removes the record first, then returns its session only when it is unexpired and every binding matches byte for byte.
- Encoders match `RealtimeOp::encode` byte for byte: little-endian, client IP clamped to 255 bytes, origin and session clamped to 65535 bytes.
- `decode_reply` parses `[kind u8][len u32][bytes]` records and raises `ValueError` on a truncated record.

## Edge Cases & Error Semantics

| Case | Result |
| --- | --- |
| 31-byte digest | `ValueError` |
| 129-byte topic | `ValueError` |
| Expired at put | `False` |
| Duplicate | `False` |
| Full | `False` |
| Consume with the wrong topic, then the right one | `None`, then `None` |

## Public-Seam Test Blueprint

| Test | Asserts |
| --- | --- |
| `test_grant_table_rules` | Parametrized over the table above |
| `test_consume_returns_session_once` | Session bytes, then `None` |
| `test_open_op_accepted_by_worker_decoder` | `RealtimeConnections.handle` answers an `encode_open_op` request for a test mount with a 2xx status |
| `test_reply_decoder_round_trip_and_truncation` | Records from `encode_reply`; `ValueError` on truncation |

## Verification

```bash
uv run --no-sync ruff check src/py/vertebra/testing/_ingress_ops.py src/py/tests/unit/testing/test_ingress_ops.py
uv run --no-sync ruff format --check src/py/vertebra/testing/_ingress_ops.py src/py/tests/unit/testing/test_ingress_ops.py
uv run --no-sync mypy src/py/vertebra/testing/_ingress_ops.py
uv run --no-sync pytest src/py/tests/unit/testing/test_ingress_ops.py -q --tb=short
```

## Acceptance Criteria

- Matrix tests pass.
- The module has no Rust imports.

## Notes & Discoveries

`decode_reply` also rejects an unknown record kind, as the Rust decoder does. Two extra tests cover duplicate refusal with expiry reclaim and the byte layout and clamping of every encoder.

[^grant-table]: repo:src/rs/vertebra-http/src/realtime.rs
[^grant-record]: repo:src/rs/vertebra-core/src/realtime.rs::GrantRecord
[^grant-put]: repo:src/rs/vertebra-py/src/realtime.rs::realtime_grant_put
[^realtime-worker]: repo:src/py/vertebra/server/_realtime.py::encode_reply
