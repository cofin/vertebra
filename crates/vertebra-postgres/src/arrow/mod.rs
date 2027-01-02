//! Lossless PostgreSQL-to-Arrow schemas, bounded `RecordBatch` builders, and `VTBARROW` SHM serialization.

mod builder;
mod import;
mod ipc_writer;
mod schema;

pub use crate::codecs::{CID_OID, REGPROC_OID, UNKNOWN_OID, XID_OID, XML_OID};

pub use self::builder::PostgresArrowBatchBuilder;
pub use self::import::{
    MAX_ARROW_COPY_BATCH_BYTES, MAX_ARROW_COPY_CALL_BYTES, PostgresArrowImportPlan,
    decode_bounded_ipc_batches, parse_postgres_qualified_table,
};
pub use self::ipc_writer::{ArrowOutput, ArrowStorageMode, PostgresArrowIpcWriter};
#[cfg(feature = "pyo3")]
pub use self::ipc_writer::{arrow_output_into_py_result, shm_output_into_py_cursor};
pub use self::schema::{
    DEFAULT_ARROW_BATCH_BYTES, DEFAULT_ARROW_BATCH_ROWS, DEFAULT_MAX_ARROW_RESULT_BYTES,
    MAX_ARROW_NESTING_DEPTH, MAX_PGVECTOR_ARROW_DIM, POSTGRES_ARROW_VERSION,
    POSTGRES_ARROW_VERSION_KEY, POSTGRES_FIELD_BASE_OID_KEY, POSTGRES_FIELD_ENCODING_KEY,
    POSTGRES_FIELD_OID_KEY, POSTGRES_FIELD_TYPE_NAME_KEY, POSTGRES_FIELD_TYPMOD_KEY,
    PostgresArrowSchema,
};

pub(crate) use self::import::quote_postgres_identifier;
