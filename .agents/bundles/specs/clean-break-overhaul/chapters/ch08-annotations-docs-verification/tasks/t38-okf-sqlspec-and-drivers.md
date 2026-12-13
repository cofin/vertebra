---
type: Task
id: "ch08:t38"
chapter_id: ch08-annotations-docs-verification
title: "Curate SQLSpec, SQLSpec limitations, and database driver chapters"
description: "Update sqlspec-alchemy-and-dialects.md, sqlspec-limitations.md, and database-drivers-and-dialers.md for direct DB-to-HTTP return_format, json_decode_mode=raw, route-scoped SQLSpecPlugin, ADKSQLDialect, RowWireEncoder, DuckDB prepare_cached, SQLite caches, 2-hop async drivers, and db/driver/_sql_queue.py."
worksheet_format: compact
status: stable
state: completed
priority: P1
verification_strategy: documentation_validation
depends_on:
  - "ch08:t26"
read_set:
  - ".agents/bundles/knowledge/domains/extensions/sqlspec-alchemy-and-dialects.md:90-220"
  - ".agents/bundles/knowledge/domains/extensions/sqlspec-limitations.md:90-179"
  - ".agents/bundles/knowledge/domains/data/database-drivers-and-dialers.md:90-210"
files:
  - .agents/bundles/knowledge/domains/extensions/sqlspec-alchemy-and-dialects.md
  - .agents/bundles/knowledge/domains/extensions/sqlspec-limitations.md
  - .agents/bundles/knowledge/domains/data/database-drivers-and-dialers.md
tests: []
estimated_loc: 180
plan_revision: 3
plan_commit: ac9f8e6
state_revision: 1
claimed_by: null
claimed_at: null
commit: a053cd41
sources:
  - id: sqlspec-doc
    resource: "repo:.agents/bundles/knowledge/domains/extensions/sqlspec-alchemy-and-dialects.md"
    title: "SQLSpec, Alchemy, and SQLAlchemy domain chapter"
  - id: sqlspec-limits
    resource: "repo:.agents/bundles/knowledge/domains/extensions/sqlspec-limitations.md"
    title: "SQLSpec limitations chapter"
  - id: db-drivers
    resource: "repo:.agents/bundles/knowledge/domains/data/database-drivers-and-dialers.md"
    title: "Database drivers and cloud dialers chapter"
tags:
  - okf-docs
  - sqlspec
  - database
  - drivers
---

# ch08:t38 — Curate SQLSpec, SQLSpec Limitations, and Database Driver Chapters

## Objective & Scope Boundary

Update `.agents/bundles/knowledge/domains/extensions/sqlspec-alchemy-and-dialects.md`, `.agents/bundles/knowledge/domains/extensions/sqlspec-limitations.md`, and `.agents/bundles/knowledge/domains/data/database-drivers-and-dialers.md` for shipped `ch03`, `ch04`, `ch05`, and `ch06` database and SQLSpec contracts[^sqlspec-doc][^sqlspec-limits][^db-drivers].

## Bounded Read Manifest

- `.agents/bundles/knowledge/domains/extensions/sqlspec-alchemy-and-dialects.md:90-220` — `SQLSpecPlugin`, drivers, proxy, and Alchemy sections.
- `.agents/bundles/knowledge/domains/extensions/sqlspec-limitations.md:90-179` — operational boundaries and `sources:`.
- `.agents/bundles/knowledge/domains/data/database-drivers-and-dialers.md:90-210` — `vertebra-db`, DuckDB, SQLite, Oracle, Postgres, and queue stores.

## Contracts & Edge Cases

- **`sqlspec-alchemy-and-dialects.md`**: Document direct DB-to-HTTP `execute(..., return_format="json_bytes" | "msgpack_bytes")` returning `RawJsonResponse`/`RawMsgPackResponse`, `json_decode_mode="raw"` + `select_raw_json_value()`, direct vectorcall `select`/`select_one`/`select_one_or_none`, route-scoped freeze-time `SQLSpecPlugin` on `DIContext`, centralized `StatementConfig`, Vertebra codecs replacing `sqlspec.utils.serializers`, `ADKSQLDialect` (`ch05`), `msgspec.msgpack.Ext` in `alchemy/cache.py` (`ch02`), zero-copy `provider/arrow.py`, `Proxy*Driver` vectorcall (`ch03`), and post-`ch06` `sqlspec/proxy/` paths.
- **`sqlspec-limitations.md`**: Remove resolved limitations (global plugin lock, uncached `StoragePipeline`, uncached `ObjectStoreBackend._qualify`, DuckDB `:memory:` autoload) and verify every `sources:` path resolves.
- **`database-drivers-and-dialers.md`**: Document `vertebra-db::RowWireEncoder`, DuckDB `Connection::prepare_cached` + `statement_cache_size` + clean `:memory:` defaults, SQLite `schema_epoch` column cache (cross-worker `SqlitePool.schema_epoch` `Arc<AtomicU64>` invalidation without per-query `PRAGMA` calls) + presized rows + O(1) `PlanLruCache`, 2-hop `spawn_blocking_completion` async drivers (SQLite, DuckDB, Oracle), Postgres direct UUID projection, MySQL/MSSQL/BigQuery `execute_dml`, consolidated `db/driver/_sql_queue.py` (`ch05`), and post-`ch06` `vertebra-postgres/src/replication/` paths.
- Keep truth blocks `<= 40` lines, stamp `verified[0]` with `verified[0].at >= generated.at` (OKF section 5.3 trust currency), and verify zero broken `sources:` URIs or relative links.

## Test Matrix

| Check | Target | Expected Result |
| --- | --- | --- |
| OKF, source URIs & privacy | Targeted `ReviewSetupValidator` (`bundles`, `privacy`) on these 3 files | Exits `0` |

## Verification

```bash
uv run --no-sync python -c 'from pathlib import Path; import sys; from tools.scripts.review_setup.validator import ReviewSetupValidator; targets = set(sys.argv[1:]); issues = [i for i in ReviewSetupValidator(Path.cwd()).validate(frozenset({"bundles", "privacy"})) if i.path in targets]; print("\n".join(i.format() for i in issues)); sys.exit(1 if issues else 0)' .agents/bundles/knowledge/domains/extensions/sqlspec-alchemy-and-dialects.md .agents/bundles/knowledge/domains/extensions/sqlspec-limitations.md .agents/bundles/knowledge/domains/data/database-drivers-and-dialers.md
```

## Acceptance Criteria

- [x] All three database and SQLSpec chapters reflect `ch03`–`ch06` changes with live `sources[].resource` paths and `verified[0].at >= generated.at`.
- [x] Targeted `ReviewSetupValidator` (`bundles`, `privacy`) exits `0` with zero errors.
