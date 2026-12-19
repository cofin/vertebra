---
type: Task
id: "t01"
chapter_id: ch06-grpc-transport
title: "Bound incremental message decoding"
description: "Bound incremental message decoding."
worksheet_format: compact
status: stable
state: completed
priority: high
verification_strategy: behavior_tdd
depends_on: []
read_set: ["src/py/vertebra/utils/grpc.py::decode_lpm_frames","src/py/vertebra/utils/grpc.py:57-109","src/py/vertebra/extensions/grpc/framing.py:1-15"]
files: ["src/py/vertebra/utils/grpc.py","src/py/vertebra/extensions/grpc/framing.py"]
tests:
  - "src/py/tests/unit/extensions/grpc/test_grpc_framing.py"
estimated_loc: 175
plan_revision: 2
plan_commit: "c6dca30"
state_revision: 2
claimed_by: null
claimed_at: null
commit: "616c5600"
sources:
  - id: seam
    resource: "repo:src/py/vertebra/utils/grpc.py::decode_lpm_frames"
    title: "decode_lpm_frames"
tags: [grpc, compatibility]
---
# Bound incremental message decoding

## Objective & Scope Boundary

Bound incremental message decoding. Limit edits to the listed modules and their regression test.[^seam]

## Bounded Read Manifest

- `src/py/vertebra/utils/grpc.py::decode_lpm_frames`
- `src/py/vertebra/utils/grpc.py:57-109`
- `src/py/vertebra/extensions/grpc/framing.py:1-15`

## Contracts & Edge Cases

Expose LpmDecoder through framing with keyword max_message_bytes: int or None = 4194304. feed(data: bytes) -> list[bytes] retains incomplete headers and payloads. finish() -> None rejects residue. Delegate decode_lpm_frames with the same default and retain existing bytes-like inputs. Check declared size before allocation and gzip output during inflation. Only None disables limits. Reject nonpositive caps with ValueError. Keep INTERNAL for invalid flags, truncation or corrupt gzip and RESOURCE_EXHAUSTED for overflow.

## Test Matrix

Split headers and payloads at every byte and concatenate empty and nonempty frames. Test exact cap, plus one, None and gzip expansion.

## Verification

Run the focused checks from the repository root.

```sh
uv run --no-sync pytest -q --tb=short src/py/tests/unit/extensions/grpc/test_routes.py
uv run --no-sync ruff check src/py/vertebra/utils/grpc.py src/py/vertebra/extensions/grpc/framing.py src/py/tests/unit/extensions/grpc/test_routes.py
```

## Acceptance Criteria

- [x] Split headers and payloads at every byte and concatenate empty and nonempty frames.
- [x] All listed cases pass through the public interface. Report skipped dependencies separately.
