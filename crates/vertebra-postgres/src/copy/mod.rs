//! Incremental PostgreSQL Protocol 3.0 binary `COPY` framing (`BinaryCopyDecoder`,
//! `BinaryCopyEncoder`), exclusive `COPY TO STDOUT` streaming (`CopyOut`), and duplex
//! `COPY FROM STDIN` chunked transmission with `CopyFail` abort recovery (`CopyFromStream`).

mod arrow_target;
mod binary;
mod copy_in;
mod copy_out;

pub use self::binary::{
    BinaryCopyDecoder, BinaryCopyEncoder, COPY_DATA_CHUNK_BYTES, DEFAULT_MAX_COPY_EXTENSION_BYTES,
    DEFAULT_MAX_COPY_FIELD_BYTES, DEFAULT_MAX_COPY_ROW_BYTES, MAX_COPY_FAIL_REASON_BYTES,
    PGCOPY_SIGNATURE,
};
pub use self::copy_in::CopyFromStream;
pub use self::copy_out::CopyOut;

pub(crate) use self::arrow_target::{
    resolve_arrow_copy_target_columns, validate_requested_copy_columns,
};
pub(crate) use self::copy_in::{abort_copy_in_lease, abort_copy_in_on_connection};
