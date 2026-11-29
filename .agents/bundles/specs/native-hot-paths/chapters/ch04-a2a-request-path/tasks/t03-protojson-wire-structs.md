---
type: Task
id: "native-hot-paths:ch04:t03"
chapter_id: ch04-a2a-request-path
title: ProtoJSON wire structs and golden fixtures
description: Add SDK-free msgspec structs shaped like A2A 1.0.1 ProtoJSON, converters to and from the service models, and golden fixtures proving equality with the protobuf path.
status: draft
state: completed
priority: high
verification_strategy: golden-fixtures-against-protobuf-oracle
worksheet_format: full
depends_on: []
read_set:
  - .agents/bundles/specs/native-hot-paths/chapters/ch04-a2a-request-path/spec.md
  - src/py/vertebra/agent/a2a/models.py
  - src/py/vertebra/agent/a2a/sdk.py
  - src/py/vertebra/agent/a2a/routes.py
  - src/py/tests/unit/agent/test_a2a_sdk.py
files:
  - src/py/vertebra/agent/a2a/wire.py
tests:
  - src/py/tests/unit/agent/test_a2a_wire.py
  - src/py/tests/unit/agent/fixtures/a2a_protojson.json
estimated_loc: 320
plan_revision: 1
plan_commit: null
commit: 60b84ac5
sources:
  - id: chapter-spec
    resource: .agents/bundles/specs/native-hot-paths/chapters/ch04-a2a-request-path/spec.md
    title: Chapter spec sections 2.4 and 2.5
tags: [a2a, protojson, msgspec, wire-compatibility]
---
# ProtoJSON wire structs and golden fixtures

## Objective & Scope Boundary

Create `agent/a2a/wire.py` with every struct, converter, and encoder in chapter spec section 2.4, and prove section 2.5. [^chapter-spec] Covers the type half of brief item 2 and the encode half of item 4. Do not edit `routes.py` or `sdk.py`; t08 and t10 consume this module. The file is one unit because the fixtures exercise decode and encode together.

## Bounded Read Manifest

Read `models.py` in full. In `sdk.py` read `_part_from_wire`, `_part_to_wire`, `_message_from_wire`, `_message_to_wire`, `_artifact_to_wire`, `_status_to_wire`, `_event_to_wire`, `_push_from_wire`, `_push_to_wire`, `_send_options`, and `_STATES`. In `routes.py` read `_OPERATIONS` and `_execute`. The field lists come from `a2a.types.a2a_pb2` in `a2a-sdk` 1.3.1; section 2.4 already transcribes them.

## Symbol & Signature Contracts

Structs, type aliases, `WireShapeError`, and function signatures are in chapter spec section 2.4. Conversion rules:

| From | To | Rule |
| --- | --- | --- |
| `PartJson` with exactly one of `text`, `raw`, `url`, `data` set | `TextPart`, `FilePart`, `DataPart` | Same mapping as `_part_from_wire`; `raw` is validated with `base64.b64decode(validate=True)` and stored re-encoded in standard base64 |
| `PartJson` with zero or several content fields | — | `WireShapeError` |
| `MessageJson.role` | `"user"` or `"agent"` | `ROLE_USER` and `ROLE_AGENT`; empty `context_id` and `task_id` become `None` |
| `SendMessageParams` | `A2ASendOptions` | Same mapping as `_send_options`; a missing `configuration` gives defaults |
| `PushConfigJson` | `PushNotificationConfig` | Same mapping as `_push_from_wire` |
| `models.TextPart`, `DataPart`, `FilePart` | `PartJson` | Same mapping as `_part_to_wire`; a file with neither bytes nor URL, or invalid base64, raises `WireShapeError` |
| `models.TaskStatus.timestamp` | `TaskStatusJson.timestamp` | `wire_timestamp`; `None` becomes `""` |
| `models.Task` | `TaskJson` | `task_id` becomes `id`; `owner_id` is never emitted; `metadata` is emitted when it is not `None`, as in `_event_to_wire` |
| `TaskStatusUpdateEvent.final` | — | Not emitted; the wire message has no such field |
| `models.Message` event | `StreamResponseJson(message=…)` | |

`wire_timestamp` takes the direct route for strings shaped `YYYY-MM-DDTHH:MM:SS[.f]` with a `Z` or `+00:00` suffix, matched by one compiled pattern. It emits 0, 3, or 6 fractional digits, as protobuf does, and a `Z` suffix. Any other string is parsed with `datetime.fromisoformat`; a naive, unparseable, or sub-microsecond value raises `WireShapeError`.

`state_from_wire("TASK_STATE_UNSPECIFIED")` returns `None`.

## Edge Cases & Error Semantics

| Input | Direct path |
| --- | --- |
| Unknown JSON key, including a snake_case proto name | `msgspec.ValidationError` (`forbid_unknown_fields`) |
| Enum given as a number, integer given as a string, `null` for a scalar | `msgspec.ValidationError` |
| Empty required string, empty `parts` | `msgspec.ValidationError` |
| `historyLength` outside int32 | `msgspec.ValidationError` |
| `"text": ""` | Accepted as a text part; emitted as `"text": ""` |
| `"data": null` | Accepted as a data part holding `None` |
| `"metadata": {}` | Preserved and emitted as `{}` |
| Integer above 2^53 in `metadata` | Preserved exactly; stated difference in section 2.5 |

## Public-Seam Test Blueprint

`src/py/tests/unit/agent/fixtures/a2a_protojson.json` holds named cases grouped as `requests`, `responses`, `timestamps`, `non_canonical`, and `rejected`. Each request case names its operation. Each response case stores the model as 0.3 camelCase JSON, which `msgspec.convert` loads, and the expected ProtoJSON.

Cover at least: text, data, raw, and URL parts; metadata on part, message, task, and event; a message with extensions and reference task ids; every task state; a task with history and artifacts; status and artifact updates with `append` and `lastChunk`; send configuration with a push config and authentication; all eleven operations' params; both list responses, including empty pages.

`test_a2a_wire.py`, parametrized over the fixture file, implements the six checks of section 2.5 by name:

- `test_direct_decode_equals_protobuf_decode`
- `test_direct_encode_equals_protobuf_encode_and_golden`
- `test_wire_timestamp_matches_protobuf_or_refuses`
- `test_non_canonical_protojson_is_refused_by_the_direct_path`
- `test_inputs_protobuf_rejects_are_refused_by_the_direct_path`
- `test_protobuf_normalized_input_converts_to_the_same_result`

The module uses `pytest.importorskip("a2a")` for the oracle.

## Verification

```bash
uv run --no-sync ruff check src/py/vertebra/agent/a2a/wire.py src/py/tests/unit/agent/test_a2a_wire.py
uv run --no-sync mypy src/py/vertebra/agent/a2a/wire.py
uv run --no-sync pytest src/py/tests/unit/agent/test_a2a_wire.py -q
```

## Acceptance Criteria

- All six test groups pass on every fixture case.
- `wire.py` imports nothing from `a2a` or `google.protobuf`: `git grep -nE "^(from|import) (a2a|google)" src/py/vertebra/agent/a2a/wire.py` returns nothing.
- Measurement, recorded here: for a one-part `SendMessage` params object, time `decode_json(body, type=SendMessageParams)` plus `message_from_wire` against `ParseDict` plus `validate_proto_required_fields` plus `_message_from_wire`. The brief measured 128 µs for the protobuf side; the direct side is at least 10× faster.
- Measurement: `encode_stream_event(status_update)` against `encode_json_bytes(MessageToDict(to_stream_response(_event_to_wire(event))))`. The brief measured 60 µs for the protobuf side; the direct side is at least 10× faster.

## Notes & Discoveries

Record any ProtoJSON form found during fixture work where the two paths disagree on a canonical input. Such a case blocks the task until the struct or converter matches protobuf.

Done: `wire.py` holds every struct, converter, and encoder of section 2.4. The fixture has 42 request, 30 response, 50 timestamp, 24 non-canonical, and 42 rejected cases; goldens come from the protobuf oracle. The six named tests plus coverage, refusal, 2^53, and `RpcEnvelope` tests pass. Verification commands pass: ruff, mypy, pyright, 234 tests in `test_a2a_wire.py`, and the import grep returns nothing.

Deviations from section 2.4, each made to match protobuf:

- `ListTasksParams.status_timestamp_after` is `str | None`, not `datetime | None`. msgspec `datetime` rounds nine fractional digits to microseconds and accepts lowercase `t`/`z`, a space separator, and `+0530`, all of which protobuf handles differently. t10 passes the text through `wire_timestamp` and treats `WireShapeError` as the signal for the protobuf path. In the normalized retry the text is already `ToJsonString()` output and is passed as is; a nine-digit value fails `wire_timestamp` there too.
- `wire_timestamp` matches one compiled ASCII pattern, `YYYY-MM-DDTHH:MM:SS[.f{1,9}]` plus `Z` or `±HH:MM`, with month, day, hour (no 24), minute, and second ranges in the pattern. `datetime.fromisoformat` checks the calendar only when the day is above 28 or the year is 0000, and converts non-UTC offsets. Plain `fromisoformat` accepts forms protobuf rejects (no seconds, compact offsets, any separator, hour 24 on Python 3.13+). A 120,030-case mutation run against `Timestamp.FromJsonString` accepts the same 7,108 inputs as the earlier slicing version and finds no returned value that differs.
- Subclasses of `_Wire` restate `frozen=True, kw_only=True`; mypy requires it.
- Metadata and part data are checked against protobuf's nesting limit. `ParseDict` spends two of 100 recursion levels per JSON container: request, message, and `CancelTask` metadata nest 49 containers, part metadata and part data 48. The decode converters use those exact limits (`CancelTaskParams` checks in `__post_init__`); fixtures pin both sides of each limit. Encode uses 48.
- `*_to_wire` refuses with `WireShapeError` an empty required string, empty `parts`, an empty first push scheme, non-finite floats, non-string keys, non-JSON types, and integers of 2^1023 or more, because protobuf omits or rejects those.

Other findings:

- The current routes call `ParseDict(..., ignore_unknown_fields=True)`, so unknown keys and unknown enum names are accepted by protobuf and are non-canonical cases, not rejected ones.
- Protobuf base64 decoding discards characters outside the alphabet (`"aG!!k="` is accepted); the direct path refuses and the retry converts.
- `{"text": "a", "data": null}` is accepted by protobuf as a data part holding `None`; the direct path refuses.
- `MessageToDict` returns `Struct` numbers as floats (`1.0`); goldens store `1`, and comparison is on decoded values.
- A `ROLE_AGENT` request message converts on the direct path and is rejected by `sdk._message_from_wire`; t08 rejects it in the model operation as section 2.6 states. No fixture covers it.

Measurements (best of 15 repeats, `bench.py` from the scratch measurement script, load average 25–28):

| Path | Direct | Protobuf | Ratio |
| --- | --- | --- | --- |
| Decode, one-part `SendMessage` | 1.41–1.44 µs | 45–49 µs | 31–34× |
| Encode, status update (slicing `wire_timestamp`) | 1.96 µs | 14.7 µs | 7.5× |
| Encode, status update (pattern `wire_timestamp`, six-digit early return) | 1.33–1.37 µs | 13.6–13.9 µs | 10.0–10.3× |

`wire_timestamp` costs 0.60 µs of the 1.34 µs (1.0 µs before); the three struct constructions cost 0.42 µs and the msgspec encode 0.32 µs. Against the brief's 60 µs protobuf figure the direct encode is 44× faster. One run under a load spike measured 7.2×; four consecutive runs at steady load measured 10.0–10.3×.

The fixture generator, mutation script, and benchmark are scratch scripts, not in the repository; fixture edits are made by hand or by regenerating goldens from the oracle.

[^chapter-spec]: [Chapter spec](../spec.md), sections 2.4 and 2.5.
