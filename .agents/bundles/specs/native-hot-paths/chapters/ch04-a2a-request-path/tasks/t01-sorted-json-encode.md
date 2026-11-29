---
type: Task
id: "native-hot-paths:ch04:t01"
chapter_id: ch04-a2a-request-path
title: Sorted-order JSON encode and card signing
description: Add encode_json_sorted to vertebra.utils.serializers and make AgentCardSigner use it instead of Python recursion.
status: draft
state: completed
priority: high
verification_strategy: byte-equality-against-recursive-sort
worksheet_format: full
depends_on: []
read_set:
  - .agents/bundles/specs/native-hot-paths/chapters/ch04-a2a-request-path/spec.md
  - src/py/vertebra/utils/serializers/_json.py
  - src/py/vertebra/utils/serializers/__init__.py
  - src/py/vertebra/agent/a2a/signing.py
  - src/py/tests/unit/test_utils_json.py
files:
  - src/py/vertebra/utils/serializers/_json.py
  - src/py/vertebra/utils/serializers/__init__.py
  - src/py/vertebra/agent/a2a/signing.py
tests:
  - src/py/tests/unit/test_utils_json.py
  - src/py/tests/unit/agent/test_a2a_protocol.py
estimated_loc: 70
plan_revision: 1
plan_commit: null
commit: b45d97e1
sources:
  - id: chapter-spec
    resource: .agents/bundles/specs/native-hot-paths/chapters/ch04-a2a-request-path/spec.md
    title: Chapter spec section 2.2
tags: [serializers, a2a, signing]
---
# Sorted-order JSON encode and card signing

## Objective & Scope Boundary

Add the shared sorted-order encoder of chapter spec section 2.2 and use it in `AgentCardSigner`. [^chapter-spec] Covers brief item 10 (encoder half). Do not edit `agent/a2a/service.py`; t07 switches the idempotency digest. Do not edit `agent/mcp/**`; ch03 consumes the function.

## Bounded Read Manifest

Read `_json.py` in full, the export lists in `serializers/__init__.py`, `signing.py` in full, and the `AgentCardSigner` tests in `test_a2a_protocol.py`.

## Symbol & Signature Contracts

```python
class JSONSerializer:
    __slots__ = ("_decoder", "_decoder_lock", "_encoder", "_sorted_encoder", "_typed_decoders")

    def encode_sorted(self, data: Any) -> bytes:
        """Encode data to UTF-8 JSON with mapping keys and struct fields in sorted order."""

def encode_json_sorted(data: Any) -> bytes:
    """Encode data to UTF-8 JSON with mapping keys and struct fields in sorted order."""
```

- `_sorted_encoder` is `Encoder(enc_hook=_normalize_supported_value, order="sorted")`, built in `__init__`.
- Add `encode_json_sorted` to `__all__` in `_json.py` and to the import list and `__all__` in `serializers/__init__.py`.
- `AgentCardSigner.canonical_payload_bytes` returns `encode_json_sorted(data)` after removing `signatures`. `sign` encodes `PROTECTED_HEADER` with `encode_json_sorted`.
- Delete `AgentCardSigner._canonicalize_value`. No alias.

## Edge Cases & Error Semantics

| Case | Behavior |
| --- | --- |
| Nested `dict` inside `list` | Keys sorted at every depth |
| `msgspec.Struct` value | Fields sorted by encoded name |
| Non-ASCII keys | Sorted by code point, the same order as `sorted()` on `str` |
| Unsupported type | `TypeError` from the shared `enc_hook`, as `encode_json_bytes` |
| Card signed before this change | Still verifies; payload bytes are identical |

## Public-Seam Test Blueprint

In `test_utils_json.py`:

- `test_encode_json_sorted_matches_recursive_key_sort`: for nested dicts, lists, and non-ASCII keys, output equals `encode_json_bytes` of a recursively sorted copy.
- `test_encode_json_sorted_orders_struct_fields`: a struct with fields declared `b`, `a` encodes as `{"a":…,"b":…}`.
- `test_encode_json_sorted_is_exported`: `from vertebra.utils.serializers import encode_json_sorted` works.

In `test_a2a_protocol.py`, next to the existing signer tests:

- `test_agent_card_signature_bytes_are_stable`: sign a fixed card with a fixed secret and assert the signature equals a literal captured from the code before this change.

## Verification

```bash
uv run --no-sync ruff check src/py/vertebra/utils/serializers src/py/vertebra/agent/a2a/signing.py
uv run --no-sync mypy src/py/vertebra/utils/serializers src/py/vertebra/agent/a2a/signing.py
uv run --no-sync pytest src/py/tests/unit/test_utils_json.py src/py/tests/unit/agent/test_a2a_protocol.py -q
```

## Acceptance Criteria

- The four tests above pass and the existing signer tests pass unchanged.
- `git grep -n "_canonicalize_value" src/py` returns nothing.
- Measurement, recorded here before and after: time 20,000 calls of `AgentCardSigner.canonical_payload_bytes(card)` on a card with 20 skills using `time.perf_counter_ns`. The after value is lower.
- Measurement for the digest shape: `encode_json_sorted(inputs)` against `encode_json_bytes(_ordered_json(decode_json(encode_json_bytes(inputs))))` on a one-part message. The brief measured 1.1 µs against 5.3 µs.

## Notes & Discoveries

Capture the golden signature literal before editing `signing.py`.

- Golden values for `_sample_card()` with secret `test-secret-signing-key-12345`, captured from the recursive implementation: protected `eyJhbGciOiJIUzI1NiIsInR5cCI6IkpPU0UifQ`, signature `KojK80QH1-adE2u5VLEROtF5wb4LGEnYj-VRtKzx6fA`. `test_agent_card_signature_bytes_are_stable` also pins the canonical payload bytes.
- `AgentCardSigner.canonical_payload_bytes` on a 20-skill card, 20,000 calls, best of 7 rounds on a machine busy with parallel builds: 51.61 µs per call before, 14.55 µs after. The remaining cost is `card.to_dict()`.
- Digest shape on a one-part message, 20,000 calls, best of 7 rounds, same machine: `encode_json_bytes(_ordered_json(decode_json(encode_json_bytes(inputs))))` 2.96 µs, `encode_json_sorted(inputs)` 0.47 µs. Both produce identical bytes for that input.
- `order="sorted"` also sorts the dict that `enc_hook` returns for dataclasses, and sorts set members. msgspec 0.22.0 is installed.

[^chapter-spec]: [Chapter spec](../spec.md), section 2.2.
