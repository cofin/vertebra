---
type: Task
id: native-hot-paths:ch02:t01
chapter_id: ch02-sse-framing-and-broker
title: Byte framing in SseFrame.encode
description: Carry SSE payloads as bytes, build the wire frame by concatenation, and split only on LF, CR, and CRLF.
status: draft
state: completed
priority: high
verification_strategy: unit
worksheet_format: compact
depends_on: []
read_set:
  - src/py/vertebra/agent/core/sse.py
  - src/py/vertebra/utils/serializers/_msgpack.py
  - src/py/tests/unit/agent/test_core_and_observability.py
files:
  - src/py/vertebra/agent/core/sse.py
tests:
  - src/py/tests/unit/agent/test_core_and_observability.py
estimated_loc: 150
plan_revision: 1
plan_commit: null
commit: b45d97e1
sources:
  - id: research
    resource: .agents/bundles/research/native-hot-paths_20261128.md
    title: Review brief section 3, findings on splitlines and the framing path
  - id: chapter-spec
    resource: .agents/bundles/specs/native-hot-paths/chapters/ch02-sse-framing-and-broker/spec.md
    title: Chapter spec sections 2.2 and 2.5
tags: [sse, framing, performance]
---
# Byte framing in SseFrame.encode

## Objective & Scope Boundary

A JSON payload that holds U+2028 or U+0085 reaches the client as one `data:` line, and encoding stops going through `str`. Covers findings F1 and F2. [^research]

In scope: `SseFrame.data`, `SseFrame.encode`, and the stored-frame codec used by `CacheSseStreamBroker._load_frames` and `_save_frames`. Out of scope: call sites that still pass `str`; they keep working and are migrated by ch03, ch04, and ch05.

## Bounded Read Manifest

- `src/py/vertebra/agent/core/sse.py` — `SseFrame`, `CacheSseStreamBroker._load_frames`, `_save_frames`.
- `src/py/vertebra/utils/serializers/_msgpack.py` — `encode_msgpack_bytes`, `decode_msgpack`.
- `src/py/tests/unit/agent/test_core_and_observability.py` — `test_sse_replay_buffer_and_stream_broker_resumption`, `test_sse_broker_open_stream_replay_keepalive_limits_and_cleanup`.

## Contracts & Edge Cases

Field and method shapes are in chapter spec section 2.2. [^chapter-spec]

- `SseFrame.data` becomes `bytes | str` with default `""`. The struct options stay `frozen=True, gc=False, kw_only=True, cache_hash=True`.
- `encode` converts a `str` payload with `.encode("utf-8")` once, then works on bytes only.
- Header: `b"id: " + id + b"\n"` when `id` is set, `b"event: " + event + b"\n"` when `event` is not `"message"`, `b"retry: %d\n"` when `retry_ms` is set.
- Body, no LF and no CR in the payload: `b"data: " + payload + b"\n\n"`. This is the fast path and does one membership test per break byte.
- Body with breaks: replace `b"\r\n"` with `b"\n"`, then `b"\r"` with `b"\n"`, then emit `b"data: " + payload.replace(b"\n", b"\ndata: ") + b"\n\n"`.
- Empty payload emits `b"data:\n\n"`, as it does today.
- Build the result with one `b"".join` or one concatenation chain. No f-strings and no intermediate `str`.
- `msgspec` rejects decoding into a `bytes | str` union. Add private `_StoredFrame(msgspec.Struct, frozen=True, gc=False, array_like=True)` with `id: str`, `event: str`, `data: bytes`, `retry_ms: int | None = None`, `origin: str = ""`, `origin_seq: int = 0`.
- `_save_frames` writes `encode_msgpack_bytes([_StoredFrame, ...])`. `_load_frames` reads with `decode_msgpack(raw, type=list[_StoredFrame])` and returns `SseFrame` objects whose `data` is `bytes`. A value that fails to decode yields `[]`.
- Behavior change to assert: a payload that ends in a line break now yields a final empty `data: ` line, so the client receives the trailing break.
- Repository rules: no inline `#` comments, Google-style docstrings, PEP 604 unions, MessagePack through `vertebra.utils.serializers`.

## Test Matrix

Add to `test_core_and_observability.py`.

| Test | Input | Expected |
| --- | --- | --- |
| `test_sse_frame_encode_keeps_unicode_separators_on_one_line` | `data` = JSON text holding each of U+2028, U+2029, U+0085, `\x0b`, `\x0c`, `\x1c`, `\x1d`, `\x1e`, as `str` and as `bytes` | Exactly one `data: ` line; the line parses with `decode_json` to the original value |
| `test_sse_frame_encode_splits_on_lf_cr_and_crlf` | `b"a\nb\rc\r\nd"`, `b"a\n"` | `data: a\ndata: b\ndata: c\ndata: d\n\n`; `data: a\ndata: \n\n` |
| `test_sse_frame_encode_headers_and_empty_payload` | id, non-default event, `retry_ms`, empty data | Byte-exact output; `data:\n\n` for empty |
| `test_sse_frame_str_and_bytes_payloads_encode_identically` | same payload as `str` and `bytes` | Equal output |
| `test_cache_sse_broker_round_trips_byte_payloads` | publish frames with `bytes` data through `CacheSseStreamBroker(SyncCacheStore("memory://"))`, then `replay_after_checked` on a second broker on the same store | Same ids, events, and payload bytes |

Existing assertions `b"id: e2\ndata: second\n\n"` and `cache_hash is True` stay green.

## Verification

```bash
uv run --no-sync ruff check src/py/vertebra/agent/core/sse.py src/py/tests/unit/agent/test_core_and_observability.py
uv run --no-sync ruff format --check src/py/vertebra/agent/core/sse.py src/py/tests/unit/agent/test_core_and_observability.py
uv run --no-sync mypy src/py/vertebra/agent src/py/tests/unit/agent/test_core_and_observability.py
uv run --no-sync pytest src/py/tests/unit/agent/test_core_and_observability.py -q -k "sse"
```

Measurement, run before and after the change and record both in the commit body:

```bash
uv run --no-sync python -c "
import timeit
from vertebra.agent.core.sse import SseFrame
small = SseFrame(id='mcp-evt-1', data=b'{\"jsonrpc\":\"2.0\",\"method\":\"notifications/progress\",\"params\":{\"progress\":1}}'.decode())
big = SseFrame(id='mcp-evt-1', data='{\"x\":\"' + 'a' * 20000 + '\"}')
for name, frame in (('small', small), ('20KB', big)):
    print(name, round(min(timeit.repeat(frame.encode, number=20000, repeat=5)) / 20000 * 1e9), 'ns')
"
```

After the change, run it again with `bytes` payloads.

## Acceptance Criteria

- Every row of the test matrix passes, and the chapter's existing SSE tests pass unchanged.
- With `bytes` payloads the small frame encodes at least 1.5 times faster than the recorded baseline and the 20 KB frame at least 8 times faster. Baseline on the planning host: 418 ns and 12.6 µs.
- `mypy src/py/vertebra/agent` passes with no edits outside `sse.py`.
- `sse.py` contains no call to `splitlines`.

## Notes & Discoveries

- Measurement on the executor host (CPython 3.12.13, macOS arm64, other workers running): the worksheet script reports 382 ns small and 11.8 µs for 20 KB with `str` payloads before the change. After it, `bytes` payloads encode in 249 to 256 ns and 1.49 to 1.56 µs, and `str` payloads in 276 to 301 ns and 1.81 to 1.89 µs.
- A same-process comparison against the previous implementation gives 1.53 to 1.61 times for the small frame and 8.3 to 9.1 times for the 20 KB frame. Against the standalone baseline number the 20 KB ratio is 7.6 to 7.9, so the 8 times target sits at the noise floor of this host.
- The 20 KB cost is two `memchr` scans (about 470 ns each) plus one 20 KB copy (about 570 ns). No further gain is available in Python.
- `b"\n" in payload` costs 156 ns on a 75-byte payload because a bytes needle goes through the buffer protocol. `0x0A in payload` costs 17 ns, so `encode` tests membership with integer byte values.
- Bytes `+` copies the left operand on every step, so the frame is built with one `b"".join`.
- `msgspec` JSON-encodes a `bytes` payload as base64. Code that serializes an `SseFrame` struct to JSON sees base64 once call sites pass `bytes`.

[^research]: [Branch hot-path and naming review](../../../../../research/native-hot-paths_20261128.md), section 3.
[^chapter-spec]: [Chapter spec](../spec.md), sections 2.2 and 2.5.
