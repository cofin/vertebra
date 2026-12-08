# Chapters: `native-drivers-expansion`

Chapter catalog for [Native Drivers for Databricks SQL, MongoDB, IBM Db2 LUW, and Sybase](../spec.md).

Chapters execute in sequence because every new companion wheel updates the same shared repository files.

| Chapter | Title | Depends on | Planning | State |
| --- | --- | --- | --- | --- |
| `ch01-databricks` | [Native Databricks SQL Driver Wheel](ch01-databricks/spec.md) | none | complete | planned |
| `ch02-mongodb` | [Native MongoDB Driver Wheel](ch02-mongodb/spec.md) | `ch01-databricks` | complete | planned |
| `ch03-db2` | [Native IBM Db2 LUW Driver Wheel](ch03-db2/spec.md) | `ch02-mongodb` | complete | planned |
| `ch04-sybase` | [Native Sybase Driver Wheel](ch04-sybase/spec.md) | `ch03-db2` | complete | planned |

## Sequencing Summary

This spec executes after `release-debt-cleanup` finishes, targeting the post-cleanup `vertebra-db` helpers, shared `_base.py` adapters, `[lints] workspace = true`, `verify_wheels.py`, and mirrored `tests/unit/db/adapters/<engine>/` layout.

- `ch01-databricks` (`34` tasks) introduces `vertebra._databricks` (`DATABRICKS_DIALECT_TAG = 13`) with Rust-cached token callbacks and bounded concurrent streaming Arrow IPC into `ShmArrowStreamWriter`.
- `ch02-mongodb` (`34` tasks) introduces `vertebra._mongodb` (`MONGODB_DIALECT_TAG = 14`) with a non-SQL document API, zero-copy `RawDocument` decode, streaming projected Arrow export, ORDS compatibility, and `DocumentConformanceSpec`.
- `ch03-db2` (`33` tasks) introduces `vertebra._db2` (`DB2_DIALECT_TAG = 15`) using `justybase-db2 = "=0.1.0-alpha.3"`, shared `TempSecretFile`, direct `next_ref()` Arrow building, and non-accumulating `ShmArrowStreamWriter` streaming.
- `ch04-sybase` (`45` tasks) introduces `vertebra._sybase` (`SYBASE_DIALECT_TAG = 16`) with an in-house clean-room TDS `5.0` wire client, streaming dynamic SQL Arrow export, and byte recordings from a real Sybase container.
