---
type: Task
id: "ch04-db-adapters:t29"
chapter_id: ch04-db-adapters
title: "Narrow exception catches and verify R2 across SQL engines"
description: "Narrow broad catches in postgres/options.py, oracle/config.py, and oracle/core.py, remove non-error-path suppress(Exception) in mysql drivers, verify t26/t28 R2 cuts, and record verified keep-list swallows."
worksheet_format: compact
status: stable
state: completed
priority: P2
verification_strategy: characterization
depends_on:
  - "ch04-db-adapters:t01"
  - "ch04-db-adapters:t02"
  - "ch04-db-adapters:t04"
  - "ch04-db-adapters:t05"
  - "ch04-db-adapters:t06"
  - "ch04-db-adapters:t09"
  - "ch04-db-adapters:t10"
  - "ch04-db-adapters:t15"
  - "ch04-db-adapters:t24"
  - "ch04-db-adapters:t25"
  - "ch04-db-adapters:t26"
  - "ch04-db-adapters:t28"
read_set:
  - src/py/vertebra/db/adapters/postgres/options.py
  - src/py/vertebra/db/adapters/oracle/config.py
  - src/py/vertebra/db/adapters/oracle/core.py
  - src/py/vertebra/db/adapters/mysql/_sync.py
  - src/py/vertebra/db/adapters/mysql/_async.py
  - src/py/vertebra/db/adapters/postgres
  - src/py/vertebra/db/adapters/oracle
  - src/py/vertebra/db/adapters/mssql
  - src/py/vertebra/db/driver/_common.py
  - src/py/vertebra/db/driver/_queue_rows.py
files:
  - src/py/vertebra/db/adapters/postgres
  - src/py/vertebra/db/adapters/mysql
  - src/py/vertebra/db/adapters/mssql
  - src/py/vertebra/db/adapters/oracle
  - src/py/vertebra/db/driver/_common.py
  - src/py/vertebra/db/driver/_queue_rows.py
tests:
  - src/py/tests/unit/db/test_postgres_driver.py
  - src/py/tests/unit/db/test_mysql_driver.py
  - src/py/tests/unit/db/test_mssql_driver.py
  - src/py/tests/unit/db/test_oracle_adapter.py
  - src/py/tests/unit/db/test_oracle_context_notify_and_queues.py
estimated_loc: 90
plan_revision: 2
plan_commit: a75234db
state_revision: 1
claimed_by: null
claimed_at: null
blocked_reason: null
unblock_condition: null
next_step: null
last_verified_at: "2026-12-06T19:40:00Z"
last_verified_commit: 4d3ea0d7
last_reviewed_commit: 5f5ca22b
verification_evidence: "1,283 SQL adapter tests passed; narrowed postgres/options.py, oracle/config.py, and oracle/core.py catches; verified all remaining 201 SQL handlers match the chapter keep list (BaseException rollback/reraise, error-path teardown suppress, auth retry, idempotent DDL, CDC classification)."
created_at: "2026-12-06T02:10:00Z"
updated_at: "2026-12-06T19:58:00Z"
commit: 4d3ea0d7
sources:
  - id: scout-db-adapters
    resource: .agents/bundles/specs/release-debt-cleanup/research/scout-db-adapters.md
    title: "Scout audit: Database Adapters"
  - id: chapter-spec
    resource: .agents/bundles/specs/release-debt-cleanup/chapters/ch04-db-adapters/spec.md
    title: "Chapter contracts, keep list, and shared base rules"
tags:
  - adapters
  - errors
  - over-check
---

# Narrow exception catches and verify R2 across SQL engines

## Objective & Scope Boundary

Apply concrete R2 narrowings across the SQL engine packages after their logic tasks land, verify that `t26` and `t28` R2 cuts landed, and record the verified keep list in `verification_evidence`. Class `equivalent` or internal `behavior_change`. [^scout-db-adapters] [^chapter-spec]

## Bounded Read Manifest

- `src/py/vertebra/db/adapters/postgres/options.py:1081`
- `src/py/vertebra/db/adapters/oracle/config.py:428`
- `src/py/vertebra/db/adapters/oracle/core.py:666`
- `src/py/vertebra/db/adapters/mysql/_sync.py:546,550,574,578,606,610` and matching lines in `mysql/_async.py`
- `git grep -nE 'except (Base)?Exception|suppress\('` across `postgres/`, `mysql/`, `mssql/`, `oracle/`, and `_queue_rows.py` to confirm only verified keep-list sites remain.

## Contracts & Edge Cases

- `postgres/options.py:1081`: narrow broad `except Exception:` to `except (OSError, KeyError, ImportError):`.
- `oracle/config.py:428`: narrow broad `except Exception:` to `except ValueError:`.
- `oracle/core.py:666`: narrow broad `except Exception:` to `except (ValueError, TypeError):`.
- `mysql/_sync.py` and `mysql/_async.py`: remove non-error-path `suppress(Exception)` at `:546,550,574,578,606,610` (and async twins); retain `suppress(Exception)` only inside `except BaseException:` cleanup blocks.
- Verify `t26` (`postgres/change_stream.py:67` deleted with `_decode_identity_key`) and `t28` (`oracle/notify.py:216,530` normal-path `unsubscribe` `suppress(Exception)` removed) landed cleanly.
- Verified keep list (record every remaining hit in `verification_evidence`): `postgres/_{sync,async}.py` `suppress(Exception)` inside `except BaseException:` cleanup, cancellation-safe `except BaseException:` rollback/evict-and-reraise blocks, user callback boundaries, and fail-closed auth paths.
- Rewrite any docstring in touched files that restates the signature or uses puffery into one plain sentence.

## Test Matrix

| Case | Input | Expected Outcome |
| --- | --- | --- |
| Narrowed catches | `postgres/options.py`, `oracle/config.py`, `oracle/core.py` | Expected errors handled identically; unexpected bugs propagate |
| MySQL cleanup on error | Driver close during normal vs exception path | Normal path surfaces errors; `except BaseException:` preserves original error |

## Verification

```bash
uv run --no-sync pytest src/py/tests/unit/db/test_postgres_driver.py src/py/tests/unit/db/test_mysql_driver.py src/py/tests/unit/db/test_mssql_driver.py src/py/tests/unit/db/test_oracle_adapter.py src/py/tests/unit/db/test_oracle_context_notify_and_queues.py -q --tb=short
uv run --no-sync ruff check src/py/vertebra/db/adapters/postgres src/py/vertebra/db/adapters/mysql src/py/vertebra/db/adapters/mssql src/py/vertebra/db/adapters/oracle && uv run --no-sync ruff format --check src/py/vertebra/db/adapters/postgres src/py/vertebra/db/adapters/mysql src/py/vertebra/db/adapters/mssql src/py/vertebra/db/adapters/oracle && uv run --no-sync mypy src/py/vertebra/db/adapters/postgres src/py/vertebra/db/adapters/mysql src/py/vertebra/db/adapters/mssql src/py/vertebra/db/adapters/oracle
```

## Acceptance Criteria

- All four concrete SQL engine R2 narrowings/removals are applied, `t26`/`t28` cuts are verified, and every remaining `except Exception` / `suppress(Exception)` in the SQL packages is documented on the verified keep list in `verification_evidence`.

[^scout-db-adapters]: `.agents/bundles/specs/release-debt-cleanup/research/scout-db-adapters.md` — Scout audit: Database Adapters.
[^chapter-spec]: `.agents/bundles/specs/release-debt-cleanup/chapters/ch04-db-adapters/spec.md` — Chapter contracts, keep list, and shared base rules.
