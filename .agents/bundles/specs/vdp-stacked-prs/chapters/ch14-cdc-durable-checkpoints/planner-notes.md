# Planner Notes — `ch14-cdc-durable-checkpoints`

## Files Written

- `chapters/ch14-cdc-durable-checkpoints/spec.md`
- `chapters/ch14-cdc-durable-checkpoints/tasks/t01-dialect-neutral-sql-checkpoint-stores.md`
- `chapters/ch14-cdc-durable-checkpoints/tasks/t02-etag-cas-object-store-checkpoint-stores.md`
- `chapters/ch14-cdc-durable-checkpoints/tasks/t03-change-stream-wiring-crash-tests-and-docs.md`
- `chapters/ch14-cdc-durable-checkpoints/planner-notes.md`

## Task Summaries

- `ch14:t01`: Adds `CheckpointConflictError`, `DurableCheckpoint`, `SyncSQLCheckpointStore`, and `AsyncSQLCheckpointStore` in `python/vertebra/db/driver/change_stream.py` supporting Oracle (`:1`, `INSERT` + `IntegrityError` and `UPDATE ... WHERE version = :n` checking `rowcount == 1`), PostgreSQL (`$1`), SQLite (`?`), and DuckDB (`?`) with canonical deterministic JSON cursor payloads and adapter-free dialect detection via `dialect_tag`.
- `ch14:t02`: Adds ETag-CAS `SyncObjectStoreCheckpointStore` and `AsyncObjectStoreCheckpointStore` backed by `SyncObjectStore` / `AsyncObjectStore` (`if_not_exists=True` -> `PutMode::Create`, `if_match=etag` -> `PutMode::Update`) raising explicit `CheckpointConflictError` on concurrent writer races or missing tracked ETags.
- `ch14:t03`: Updates `AsyncPollingChangeStreamSource._commit_batch` to cleanly handle sync or async checkpoint commits, wires both durable stores into `SyncOracleChangeStreamSource`, `AsyncOracleChangeStreamSource`, and generic polling `ChangeFeed`s, adds crash-recovery Parquet flush tests in `tests/unit/db/test_cdc.py`, and synchronizes `.agents/bundles/knowledge/domains/data/query-pipeline-cdc-and-tenancy.md`.

## Root Spec Issues

- None. Note: `crates/vertebra-storage/src/store/engine.rs::ObjectStoreEngine::put_opts` and `python/vertebra/storage/{_sync,_async}.py` already implement `if_not_exists=True` (`PutMode::Create`) and `if_match=etag` (`PutMode::Update`) on `main`; keeping `depends_on_chapters: [ch06-storage-enterprise-signing]` aligns with the root roadmap wave order without blocking any interface contract.

## Open Questions

- None.
