---
okf_version: "0.2"
kind: task
flow_id: native-http-and-data-ergonomics
task_id: t03
title: KeyValueStoreProtocol, SQLSpecStore, and SQLAlchemyStore
state: completed
sources:
  - id: stores
    path: ../../../../../src/py/vertebra/framework/stores.py
  - id: sqlspec_init
    path: ../../../../../src/py/vertebra/extensions/sqlspec/__init__.py
  - id: sa_init
    path: ../../../../../src/py/vertebra/extensions/sqlalchemy/__init__.py
commit: 38273b9b
---

# t03: KeyValueStoreProtocol, SQLSpecStore, and SQLAlchemyStore

## Scope

Implement the store protocol and SQL-backed key-value stores for `#273`[^stores][^sqlspec_init][^sa_init]:
- Define `@runtime_checkable KeyValueStoreProtocol` and `ExpirableStoreProtocol` in `src/py/vertebra/framework/stores.py`.
- Broaden `NamespacedStore` and `StoresPlugin` to accept any `KeyValueStoreProtocol`, add `exists`/`expires_in`/`delete_all`/`close` to `NamespacedStore`, register `KeyValueStoreProtocol` in DI, and lazy-export `SQLSpecStore` and `SQLAlchemyStore`.
- Implement standalone `SQLSpecStore` in `src/py/vertebra/extensions/sqlspec/store.py` (strictly zero `litestar` import; operates directly over SQLSpec `config.provide_session()` / `is_async` / `dialect` across Postgres, SQLite, Oracle, Spanner, MySQL with `create_table`, `ddl`, `delete_expired`, `aclose`).
- Implement standalone `SQLAlchemyStore` in `src/py/vertebra/extensions/sqlalchemy/store.py` (strictly zero `advanced_alchemy`/`litestar` import; Core `Table` with `.table`/`.metadata` for Alembic, dialect-aware upserts, sync & async engines/sessionmakers, `delete_expired`, `aclose`).

## Verification

- `uv run --no-sync pytest src/py/tests/unit/framework/test_kv_stores.py -v`
- `uv run --no-sync python tools/scripts/check_extras.py`

[^stores]: `src/py/vertebra/framework/stores.py`
[^sqlspec_init]: `src/py/vertebra/extensions/sqlspec/__init__.py`
[^sa_init]: `src/py/vertebra/extensions/sqlalchemy/__init__.py`
