---
type: Task
id: "ch04-db-adapters:t11"
chapter_id: ch04-db-adapters
title: "Type the Oracle native client and drop probes"
description: "Delete getattr/hasattr/callable probes on Oracle native clients and the always-None TNS packet probes; update oracle_test_doubles.py."
worksheet_format: compact
status: stable
state: pending
priority: P2
verification_strategy: regression_tdd
depends_on:
  - "ch04-db-adapters:t01"
  - "ch04-db-adapters:t10"
read_set:
  - src/py/vertebra/_oracle.pyi
  - src/py/vertebra/db/adapters/oracle/_base.py
  - src/py/vertebra/db/adapters/oracle/_sync.py
  - src/py/vertebra/db/adapters/oracle/_async.py
  - "src/py/vertebra/db/adapters/oracle/core.py::OracleCore.encode_tns_connect_packet"
  - "src/py/vertebra/db/adapters/oracle/core.py::OracleCore.encode_tns_data_packet"
  - src/py/tests/unit/db/oracle_test_doubles.py
files:
  - src/py/vertebra/db/adapters/oracle/_base.py
  - src/py/vertebra/db/adapters/oracle/_sync.py
  - src/py/vertebra/db/adapters/oracle/_async.py
  - src/py/vertebra/db/adapters/oracle/core.py
  - src/py/tests/unit/db/oracle_test_doubles.py
tests:
  - src/py/tests/unit/db/test_oracle_adapter.py
  - src/py/tests/unit/db/test_oracle_context_notify_and_queues.py
estimated_loc: 220
plan_revision: 1
plan_commit: 83450587
state_revision: 1
claimed_by: null
claimed_at: null
blocked_reason: null
unblock_condition: null
next_step: null
last_verified_at: null
last_verified_commit: null
last_reviewed_commit: null
verification_evidence: null
created_at: "2026-12-06T02:10:00Z"
updated_at: "2026-12-06T02:10:00Z"
commit: null
sources:
  - id: scout-db-adapters
    resource: .agents/bundles/specs/release-debt-cleanup/research/scout-db-adapters.md
    title: "Scout audit: Database Adapters"
  - id: chapter-spec
    resource: .agents/bundles/specs/release-debt-cleanup/chapters/ch04-db-adapters/spec.md
    title: "Chapter contracts, keep list, and shared base rules"
tags:
  - adapters
  - oracle
  - over-check
---

# Type the Oracle native client and drop probes

## Objective & Scope Boundary

Call stub-declared methods on Oracle native clients and leases directly. Drop the `getattr(_vertebra_mod, ...)` probe in the two TNS packet encoders, whose names `_vertebra.pyi` does not declare, and keep their Python bodies. Class `behavior_change`, internal. [^scout-db-adapters] [^chapter-spec]

## Bounded Read Manifest

- `_oracle.pyi` client, pool, and cursor classes.
- Delete sites, by symbol, in `SyncOracleDriver`/`AsyncOracleDriver` and `SyncOraclePool`/`AsyncOraclePool`: `getattr(client|lease|active_client, "closed")` in the release and discard paths, `getattr(client|lease, "connection_tag")`, `getattr(client, "was_created" | "requested_tag" | "tag_matched")` in `_run_checkout_session_callback`, `getattr(self._client, "in_transaction", ...)`, `getattr(active|client, "last_piggyback_frame")`, `hasattr(active|client, "set_session_attrs")` with its dead `encode_ttc_piggyback` branch, and `hasattr(self._client, "query_arrow")`. `_oracle.pyi` declares each member.
- Keep sites: `hasattr(self._pool, "acquire_from_pool" | "release_to_pool")` (the pool comes from the public `pool=` or `native_pool=` argument), `getattr(conn, "connection_tag")` and `getattr(result, "close")` in `invoke_session_callback` (user session callback), and `getattr(data, "schema" | "num_rows")` and `getattr(schema, "names")` in bulk load (user data).
- `OracleCore.encode_tns_connect_packet` and `encode_tns_data_packet`.
- `oracle_test_doubles.py` fakes.

## Contracts & Edge Cases

- Type client and pool fields with stub classes.
- The TNS encoders keep only their `struct.pack` bodies; the probe always returned `None` because the core extension exports neither name.
- Keep `oracle/driver.py` `getattr(oracle_mod, "ORACLESQL_NATIVE_TTC_PIPELINE_SUPPORTED", False)`; it is a build-feature flag.
- Other `getattr(_vertebra_mod, ...)` probes in `oracle/core.py` belong to `t34` (PA-10).
- Fakes in `oracle_test_doubles.py` implement every method the drivers call.

## Test Matrix

| Case | Input | Expected Outcome |
| --- | --- | --- |
| TNS connect packet | descriptor string | Same bytes as before |
| Driver close | fake client | `close` called directly |
| Partial fake | fake lacking a called method | Fake extended; test passes |

## Verification

```bash
uv run --no-sync pytest src/py/tests/unit/db/test_oracle_adapter.py src/py/tests/unit/db/test_oracle_context_notify_and_queues.py -q --tb=short
uv run --no-sync ruff check src/py/vertebra/db/adapters/oracle && uv run --no-sync ruff format --check src/py/vertebra/db/adapters/oracle && uv run --no-sync mypy src/py/vertebra/db/adapters/oracle
```

## Acceptance Criteria

- Every delete site listed in the manifest is gone, and every keep site remains.
- The TNS encoders contain no `getattr`.

[^scout-db-adapters]: `.agents/bundles/specs/release-debt-cleanup/research/scout-db-adapters.md` — Scout audit: Database Adapters.
[^chapter-spec]: `.agents/bundles/specs/release-debt-cleanup/chapters/ch04-db-adapters/spec.md` — Chapter contracts, keep list, and shared base rules.
