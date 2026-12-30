//! Zero-copy C-API `msgspec`, `pydantic-core`, gRPC LPM, and `PyObject_Vectorcall` bridge.
//!
//! Eliminates intermediate `PyBytes` and `PyDict` allocations when decoding
//! HTTP or gRPC 5-byte Length-Prefixed Message (LPM) request bodies or hydrating
//! database/ORM rows into `msgspec.Struct`, `pydantic.BaseModel`, `@dataclass`,
//! `attrs`, and Protobuf message types.

mod buffer_decode;
mod dispatch;
mod hydrate;
mod orm;
#[cfg(test)]
mod tests;
mod vectorcall;

/// Length of the gRPC 5-byte Length-Prefixed Message (LPM) header.
pub use vertebra_core::grpc::GRPC_HEADER_LEN as GRPC_LPM_HEADER_LEN;

pub use buffer_decode::{
    decode_grpc_frames_from_buffer, decode_grpc_unary_from_buffer, decode_msgspec_from_buffer,
    decode_pydantic_from_buffer, decode_with_from_buffer, pack_grpc_lpm_frame,
    strip_grpc_lpm_header,
};
pub(crate) use hydrate::RowVectorcallHydrator;
pub use hydrate::{hydrate_one_vectorcall, hydrate_rows_vectorcall};
pub use orm::orm_to_struct_vectorcall;
pub use vectorcall::{call_vectorcall, instantiate_struct_vectorcall};
