---
type: Task
id: "ch03-data-plane:t27"
chapter_id: ch03-data-plane
title: "Require vertebra._vertebra in db and dialers"
description: "Import vertebra._vertebra directly in db/arrow.py, db/dialer/_base.py, and alloydb.py, call RESP companion natives without Python CRC16 or redirect fallbacks while preserving optional native_module, and delete the ECDSA/cryptography and protobuf fallbacks."
worksheet_format: compact
status: stable
state: completed
priority: P1
verification_strategy: regression_tdd
depends_on:
  - "ch03-data-plane:t24"
  - "ch03-data-plane:t26"
read_set:
  - "src/py/vertebra/db/arrow.py::_new_native_ipc_cursor"
  - "src/py/vertebra/db/arrow.py::ArrowCursor"
  - "src/py/vertebra/db/arrow.py::write_arrow_shm"
  - "src/py/vertebra/db/driver/_resp.py::crc16_xmodem"
  - "src/py/vertebra/db/driver/_resp.py::hash_slot"
  - "src/py/vertebra/db/driver/_resp.py::parse_cluster_redirect"
  - "src/py/vertebra/db/dialer/_base.py::generate_ephemeral_keypair"
  - "src/py/vertebra/db/dialer/_base.py::_BaseGCPDialer"
  - "src/py/vertebra/db/dialer/alloydb.py::_BaseAlloyDBDialer"
  - "src/py/vertebra/_redis.pyi"
  - "src/py/vertebra/_valkey.pyi"
  - "src/py/tests/unit/db/test_redis_valkey_resp3.py::test_shared_resp_helpers_match_pure_python_and_native_paths"
files:
  - src/py/vertebra/db/arrow.py
  - src/py/vertebra/db/driver/_resp.py
  - src/py/vertebra/db/dialer/_base.py
  - src/py/vertebra/db/dialer/alloydb.py
  - CHANGELOG.md
tests:
  - src/py/tests/unit/db/test_redis_valkey_resp3.py
  - src/py/tests/unit/db/test_cloud_dialers.py
  - src/py/tests/unit/db/test_enterprise_olap_drivers.py
  - src/py/tests/unit/db/test_postgres_native_arrow_streams.py
estimated_loc: 260
plan_revision: 2
plan_commit: a75234db
state_revision: 1
claimed_by: null
claimed_at: null
blocked_reason: null
unblock_condition: null
next_step: null
last_verified_at: "2026-12-06T16:20:00Z"
last_verified_commit: 1ea217b1
last_reviewed_commit: null
verification_evidence: "PA-10 vertebra._vertebra required in db/arrow & dialers, Python RESP/crypto/protobuf fallbacks removed, 3384 passed"
created_at: "2026-12-06T02:10:00Z"
updated_at: "2026-12-06T16:20:00Z"
commit: 1ea217b1
sources:
  - id: scout
    resource: .agents/bundles/specs/release-debt-cleanup/research/scout-data-plane.md
    title: "Scout audit: Broker, Drivers, Dialers, Cache, and Storage"
  - id: root-spec
    resource: .agents/bundles/specs/release-debt-cleanup/spec.md
    title: "Root spec: requirements R1-R9 and Owner Approval Register"
  - id: resp
    resource: src/py/vertebra/db/driver/_resp.py
    title: "Shared RESP helpers"
  - id: dialer-base
    resource: src/py/vertebra/db/dialer/_base.py
    title: "GCP dialer base"
  - id: alloydb
    resource: src/py/vertebra/db/dialer/alloydb.py
    title: "AlloyDB dialer"
tags:
  - native
  - fallbacks
  - dialers
  - resp
---

# Require vertebra._vertebra in db and dialers

## Objective & Scope Boundary

Implements PA-10 for chapter 3 (approved in the root register)[^root-spec]. `vertebra._vertebra` becomes mandatory for `vertebra.db`, and the pure-Python CRC16, redirect parser, `cryptography` keypair, and protobuf fallbacks go (scout finding 3)[^scout]. Class: `behavior_change`, public. Adapter-side codec fallbacks belong to chapter 4.

## Bounded Read Manifest

- `db/arrow.py`: `_new_native_ipc_cursor`, `ArrowCursor.from_rows`, `write_arrow_shm`, `read_arrow_shm` `import_optional("vertebra._vertebra")` sites.
- `db/driver/_resp.py`: `crc16_xmodem`, `hash_slot`, `parse_cluster_redirect` and their `native_module` parameter[^resp]. Callers pass `"vertebra._redis"` or `"vertebra._valkey"` from `db/adapters/{redis,valkey}/core.py`.
- `_redis.pyi` declares `crc16_xmodem`, `hash_slot`, `redis_hash_slot`, `parse_cluster_redirect`. `_valkey.pyi` declares `crc16_xmodem`, `valkey_hash_slot`, `parse_cluster_redirect`.
- `db/dialer/_base.py`: `generate_ephemeral_keypair`, `_BaseGCPDialer.generate_ephemeral_keypair`, the `default_cache_cls_name` lookup in `_BaseGCPDialer.__init__`, and the `sys.modules.get("vertebra._vertebra")` lookup in the transient-error classifier[^dialer-base].
- `db/dialer/alloydb.py`: `_BaseAlloyDBDialer.encode_metadata_exchange` and `_encode_varint`[^alloydb].

## Contracts & Edge Cases

- `db/arrow.py`: `from vertebra._vertebra import ArrowCursor as NativeArrowCursor, write_arrow_shm as _native_write_arrow_shm` at module top. Delete the `MissingDependencyError` branches for `vertebra._vertebra`. Keep `pyarrow` optional handling.
- `db/driver/_resp.py`: preserve the public `vertebra.db.driver::{crc16_xmodem, hash_slot, parse_cluster_redirect}` signatures by keeping `native_module: Literal["vertebra._redis", "vertebra._valkey"] | None = None` optional. When `native_module is None`, resolve whichever of `vertebra._valkey` or `vertebra._redis` is installed and raise `MissingDependencyError` if neither companion module is installed. Resolve the hash function by module (`hash_slot` for Redis, `valkey_hash_slot` for Valkey). Delete the Python CRC16 loop, the Python redirect parser, and the `suppress(TypeError)` wrappers so zero Python fallback remains and callers like `hash_slot("k")` keep working.
- `generate_ephemeral_keypair`: call native `generate_ephemeral_keypair_pem()` (which generates ECDSA P-384 keys since #224) via `CloudSQLDialer("p:r:i").generate_ephemeral_keypair()` directly. Delete the `cryptography` fallback. No caller passes `bits`, so remove the unused `bits` parameter from both the function and the static method.
- `_BaseGCPDialer.__init__`: read the default cache class from `vertebra._vertebra` directly.
- Transient-error classifier: import the native error classes directly instead of reading `sys.modules`.
- `encode_metadata_exchange`: `AlloyDBAuthType` has only `BUILT_IN` and `IAM`, both handled natively. Call `encode_alloydb_metadata_exchange` directly and delete the Python protobuf encoder and `_encode_varint` if nothing else calls it.
- Delete `test_shared_resp_helpers_match_pure_python_and_native_paths` pure-Python cases and every test that hides `vertebra._vertebra` to reach a fallback.
- Add one `CHANGELOG.md` entry under the unreleased section for PA-10 (chapter 3 part).

## Test Matrix

| Case | Input | Expected outcome |
| --- | --- | --- |
| Redis hash slot | `hash_slot("{user}1", native_module="vertebra._redis")` | Same slot as before. |
| Default hash slot | `hash_slot("{user}1")` with `native_module=None` | Auto-resolves `vertebra._valkey` or `vertebra._redis`; raises `MissingDependencyError` if neither is installed. |
| Valkey redirect | `MOVED 3999 127.0.0.1:6381` | Same `ClusterRedirect`. |
| Ephemeral keypair | `generate_ephemeral_keypair()` | ECDSA P-384 PEM pair from native code. |
| AlloyDB IAM frame | `encode_metadata_exchange(ua, IAM, token)` | Bytes equal to the previous output. |

## Verification

```bash
uv run --no-sync pytest src/py/tests/unit/db/test_redis_valkey_resp3.py src/py/tests/unit/db/test_cloud_dialers.py src/py/tests/unit/db/test_enterprise_olap_drivers.py src/py/tests/unit/db/test_postgres_native_arrow_streams.py -q --tb=short
make lint-py
```

## Acceptance Criteria

- `git grep -n 'import_optional("vertebra._vertebra")' -- src/py/vertebra/db` returns nothing.
- `db/driver/_resp.py` contains no `0x1021` polynomial loop and keeps `native_module: Literal["vertebra._redis", "vertebra._valkey"] | None = None` optional.
- `CHANGELOG.md` records PA-10 for chapter 3.

[^scout]: `.agents/bundles/specs/release-debt-cleanup/research/scout-data-plane.md` — Scout audit: Broker, Drivers, Dialers, Cache, and Storage.
[^root-spec]: `.agents/bundles/specs/release-debt-cleanup/spec.md` — Root spec: requirements R1-R9 and Owner Approval Register.
[^resp]: `src/py/vertebra/db/driver/_resp.py` — Shared RESP helpers.
[^dialer-base]: `src/py/vertebra/db/dialer/_base.py` — GCP dialer base.
[^alloydb]: `src/py/vertebra/db/dialer/alloydb.py` — AlloyDB dialer.
