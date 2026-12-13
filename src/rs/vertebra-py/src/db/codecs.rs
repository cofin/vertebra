//! Wire codecs, TNS parsers, vector encoders/decoders, and SQL helpers for database drivers.

use std::collections::HashMap;

use pyo3::buffer::PyBuffer;
use pyo3::exceptions::PyValueError;
use pyo3::prelude::*;
use pyo3::types::PyBytes;
use vertebra_db::dialer::{
    AuthType, decode_alloydb_metadata_response as rs_decode_alloydb_metadata_response,
    encode_alloydb_metadata_exchange as rs_encode_alloydb_metadata_exchange,
};
use vertebra_db::duckdb::DuckdbConfig;
use vertebra_db::mssql::rewrite_mssql_placeholders as rs_rewrite_mssql_placeholders;
use vertebra_db::oracle::tns::{
    parse_tnsnames_ora as rs_parse_tnsnames_ora, resolve_tns_alias as rs_resolve_tns_alias,
};
use vertebra_db::oracle::{
    OracleSessionAttrs, decode_oracle_vector_binary as rs_decode_oracle_vector_binary,
    decode_oracle_vector_f32 as rs_decode_oracle_vector_f32,
    decode_oracle_vector_f64 as rs_decode_oracle_vector_f64,
    decode_oracle_vector_i8 as rs_decode_oracle_vector_i8,
    decode_oson_payload as rs_decode_oson_payload,
    encode_oracle_vector_binary as rs_encode_oracle_vector_binary,
    encode_oracle_vector_f32 as rs_encode_oracle_vector_f32,
    encode_oracle_vector_f64 as rs_encode_oracle_vector_f64,
    encode_oracle_vector_i8 as rs_encode_oracle_vector_i8,
    encode_oson_payload as rs_encode_oson_payload,
};
use vertebra_db::postgres::{
    decode_pgcopy_binary_rows, decode_pgvector_bit as rs_decode_pgvector_bit,
    decode_pgvector_f16 as rs_decode_pgvector_f16, decode_pgvector_f32 as rs_decode_pgvector_f32,
    encode_pgcopy_binary_rows, encode_pgvector_bit as rs_encode_pgvector_bit,
    encode_pgvector_f16 as rs_encode_pgvector_f16, encode_pgvector_f32 as rs_encode_pgvector_f32,
    strip_pg_jsonb_header as rs_strip_pg_jsonb_header,
};

use crate::vector::VectorView;

/// Encode a 4-byte length-prefixed AlloyDB `MetadataExchangeRequest` protobuf wire frame.
#[pyfunction]
#[pyo3(signature = (user_agent="vertebra-db/0.1", oauth2_token="", iam_auth=true))]
pub fn encode_alloydb_metadata_exchange<'py>(
    py: Python<'py>,
    user_agent: &str,
    oauth2_token: &str,
    iam_auth: bool,
) -> PyResult<Bound<'py, PyBytes>> {
    let auth = if iam_auth {
        AuthType::Iam
    } else {
        AuthType::Password
    };
    let bytes = rs_encode_alloydb_metadata_exchange(user_agent, oauth2_token, auth);
    PyBytes::new_with(py, bytes.len(), |buf| {
        buf.copy_from_slice(&bytes);
        Ok(())
    })
}

/// Decode a 4-byte length-prefixed AlloyDB `MetadataExchangeResponse` protobuf wire frame.
#[pyfunction]
pub fn decode_alloydb_metadata_response(data: &[u8]) -> PyResult<(u32, String)> {
    rs_decode_alloydb_metadata_response(data).map_err(PyValueError::new_err)
}

/// Strip the 1-byte PostgreSQL binary `JSONB` version header (`0x01`).
#[pyfunction]
pub fn strip_pg_jsonb_header<'py>(py: Python<'py>, data: &[u8]) -> PyResult<Bound<'py, PyBytes>> {
    let stripped = rs_strip_pg_jsonb_header(data).map_err(PyValueError::new_err)?;
    PyBytes::new_with(py, stripped.len(), |buf| {
        buf.copy_from_slice(stripped);
        Ok(())
    })
}

/// Prepend the 1-byte PostgreSQL binary `JSONB` version header (`0x01`).
#[pyfunction]
pub fn encode_pg_jsonb<'py>(py: Python<'py>, data: &[u8]) -> PyResult<Bound<'py, PyBytes>> {
    PyBytes::new_with(py, 1 + data.len(), |buf| {
        buf[0] = 0x01;
        buf[1..].copy_from_slice(data);
        Ok(())
    })
}

/// Type alias for a batch of binary PostgreSQL `COPY` rows.
pub type PgCopyRowBatch = Vec<Vec<Option<Vec<u8>>>>;

/// Type alias for a resolved Oracle TNS alias tuple `(host, port, service_name, sid, security_cert_dn)`.
pub type ResolvedTnsAlias = (String, u16, Option<String>, Option<String>, Option<String>);

/// Encode rows into a PostgreSQL binary `COPY` stream (`PGCOPY\n\xff\r\n\0`).
#[pyfunction]
pub fn encode_pgcopy_rows<'py>(
    py: Python<'py>,
    rows: PgCopyRowBatch,
) -> PyResult<Bound<'py, PyBytes>> {
    let encoded = py.detach(move || encode_pgcopy_binary_rows(&rows));
    PyBytes::new_with(py, encoded.len(), |buf| {
        buf.copy_from_slice(&encoded);
        Ok(())
    })
}

/// Decode a PostgreSQL binary `COPY` stream (`PGCOPY\n\xff\r\n\0`) into rows of optional byte slices.
#[pyfunction]
pub fn decode_pgcopy_rows(py: Python<'_>, data: &[u8]) -> PyResult<PgCopyRowBatch> {
    py.detach(|| decode_pgcopy_binary_rows(data))
        .map_err(PyValueError::new_err)
}

/// Parse an Oracle `tnsnames.ora` file into a dictionary of uppercase alias -> descriptor string.
#[pyfunction]
pub fn parse_tnsnames_ora(py: Python<'_>, contents: &str) -> HashMap<String, String> {
    py.detach(|| rs_parse_tnsnames_ora(contents))
}

/// Resolve a TNS alias from `tnsnames.ora` into `(host, port, service_name, sid, security_cert_dn)`.
#[pyfunction]
pub fn resolve_tns_alias(py: Python<'_>, contents: &str, alias: &str) -> Option<ResolvedTnsAlias> {
    py.detach(|| rs_resolve_tns_alias(contents, alias))
        .map(|d| (d.host, d.port, d.service_name, d.sid, d.security_cert_dn))
}

fn with_contiguous_slice_or_vec<T, R, F>(obj: &Bound<'_, PyAny>, f: F) -> PyResult<R>
where
    T: pyo3::buffer::Element + for<'a, 'py> pyo3::FromPyObject<'a, 'py>,
    for<'a, 'py> <T as pyo3::FromPyObject<'a, 'py>>::Error: Into<PyErr>,
    F: FnOnce(&[T]) -> Result<R, String>,
{
    if let Ok(buf) = PyBuffer::<T>::get(obj)
        && buf.is_c_contiguous()
    {
        let len = buf.item_count();
        let ptr = buf.buf_ptr() as *const T;
        let slice = if len == 0 || ptr.is_null() {
            &[]
        } else {
            // SAFETY: `buf` pins a contiguous `T` PEP 3118 buffer while the GIL is held in `f`.
            unsafe { std::slice::from_raw_parts(ptr, len) }
        };
        return f(slice).map_err(PyValueError::new_err);
    }
    let vec: Vec<T> = obj.extract()?;
    f(&vec).map_err(PyValueError::new_err)
}

fn with_f32_slice_or_vec<R, F>(obj: &Bound<'_, PyAny>, f: F) -> PyResult<R>
where
    F: FnOnce(&[f32]) -> Result<R, String>,
{
    if let Ok(view_ref) = obj.extract::<PyRef<'_, VectorView>>() {
        return f(view_ref.row_f32()?).map_err(PyValueError::new_err);
    }
    with_contiguous_slice_or_vec(obj, f)
}

fn with_i8_slice_or_vec<R, F>(obj: &Bound<'_, PyAny>, f: F) -> PyResult<R>
where
    F: FnOnce(&[i8]) -> Result<R, String>,
{
    if let Ok(view_ref) = obj.extract::<PyRef<'_, VectorView>>() {
        return f(view_ref.row_i8()?).map_err(PyValueError::new_err);
    }
    with_contiguous_slice_or_vec(obj, f)
}

fn with_u8_slice_or_vec<R, F>(obj: &Bound<'_, PyAny>, f: F) -> PyResult<R>
where
    F: FnOnce(&[u8]) -> Result<R, String>,
{
    if let Ok(view_ref) = obj.extract::<PyRef<'_, VectorView>>() {
        return f(view_ref.row_bytes()?).map_err(PyValueError::new_err);
    }
    if let Ok(bytes) = obj.extract::<&[u8]>() {
        return f(bytes).map_err(PyValueError::new_err);
    }
    with_contiguous_slice_or_vec(obj, f)
}

fn bytes_to_py<'py>(py: Python<'py>, data: &[u8]) -> PyResult<Bound<'py, PyBytes>> {
    PyBytes::new_with(py, data.len(), |buf| {
        buf.copy_from_slice(data);
        Ok(())
    })
}

macro_rules! define_vector_codec_pair {
    (
        $(#[$enc_meta:meta])*
        $enc_name:ident ($arg:ident, $helper:ident, $rs_enc:ident => ok),
        $(#[$dec_meta:meta])*
        $dec_name:ident -> $dec_ty:ty, $rs_dec:ident
    ) => {
        $(#[$enc_meta])*
        #[pyfunction]
        pub fn $enc_name<'py>(
            py: Python<'py>,
            $arg: &Bound<'py, PyAny>,
        ) -> PyResult<Bound<'py, PyBytes>> {
            let bytes = $helper($arg, |slice| Ok($rs_enc(slice)))?;
            bytes_to_py(py, &bytes)
        }

        $(#[$dec_meta])*
        #[pyfunction]
        pub fn $dec_name(py: Python<'_>, data: &[u8]) -> PyResult<Vec<$dec_ty>> {
            py.detach(|| $rs_dec(data)).map_err(PyValueError::new_err)
        }
    };
    (
        $(#[$enc_meta:meta])*
        $enc_name:ident ($arg:ident, $helper:ident, $rs_enc:ident => res),
        $(#[$dec_meta:meta])*
        $dec_name:ident -> $dec_ty:ty, $rs_dec:ident
    ) => {
        $(#[$enc_meta])*
        #[pyfunction]
        pub fn $enc_name<'py>(
            py: Python<'py>,
            $arg: &Bound<'py, PyAny>,
        ) -> PyResult<Bound<'py, PyBytes>> {
            let bytes = $helper($arg, $rs_enc)?;
            bytes_to_py(py, &bytes)
        }

        $(#[$dec_meta])*
        #[pyfunction]
        pub fn $dec_name(py: Python<'_>, data: &[u8]) -> PyResult<Vec<$dec_ty>> {
            py.detach(|| $rs_dec(data)).map_err(PyValueError::new_err)
        }
    };
}

define_vector_codec_pair!(
    /// Encode an Oracle 26ai `VECTOR(*, FLOAT32)` binary frame.
    encode_oracle_vector_f32(values, with_f32_slice_or_vec, rs_encode_oracle_vector_f32 => ok),
    /// Decode an Oracle 26ai `VECTOR(*, FLOAT32)` binary frame.
    decode_oracle_vector_f32 -> f32, rs_decode_oracle_vector_f32
);
define_vector_codec_pair!(
    /// Encode an Oracle 26ai `VECTOR(*, FLOAT64)` binary frame.
    encode_oracle_vector_f64(values, with_contiguous_slice_or_vec, rs_encode_oracle_vector_f64 => ok),
    /// Decode an Oracle 26ai `VECTOR(*, FLOAT64)` binary frame.
    decode_oracle_vector_f64 -> f64, rs_decode_oracle_vector_f64
);
define_vector_codec_pair!(
    /// Encode an Oracle 26ai `VECTOR(*, INT8)` binary frame.
    encode_oracle_vector_i8(values, with_i8_slice_or_vec, rs_encode_oracle_vector_i8 => ok),
    /// Decode an Oracle 26ai `VECTOR(*, INT8)` binary frame.
    decode_oracle_vector_i8 -> i8, rs_decode_oracle_vector_i8
);
define_vector_codec_pair!(
    /// Encode an Oracle 26ai `VECTOR(*, BINARY)` packed bit-vector binary frame.
    encode_oracle_vector_binary(bits, with_u8_slice_or_vec, rs_encode_oracle_vector_binary => ok),
    /// Decode an Oracle 26ai `VECTOR(*, BINARY)` packed bit-vector binary frame.
    decode_oracle_vector_binary -> u8, rs_decode_oracle_vector_binary
);
define_vector_codec_pair!(
    /// Encode a `pgvector` binary `vector` (`[u16 dim BE][u16 unused=0 BE][f32 BE; dim]`).
    encode_pgvector_f32(values, with_f32_slice_or_vec, rs_encode_pgvector_f32 => res),
    /// Decode a `pgvector` binary `vector` (`[u16 dim BE][u16 unused=0 BE][f32 BE; dim]`).
    decode_pgvector_f32 -> f32, rs_decode_pgvector_f32
);
define_vector_codec_pair!(
    /// Encode a `pgvector` binary `halfvec` (`[u16 dim BE][u16 unused=0 BE][f16 BE; dim]`).
    encode_pgvector_f16(values, with_f32_slice_or_vec, rs_encode_pgvector_f16 => res),
    /// Decode a `pgvector` binary `halfvec` (`[u16 dim BE][u16 unused=0 BE][f16 BE; dim]`).
    decode_pgvector_f16 -> f32, rs_decode_pgvector_f16
);

/// Encode a PostgreSQL / `pgvector` binary `bit` (`VARBIT`).
#[pyfunction]
pub fn encode_pgvector_bit<'py>(
    py: Python<'py>,
    packed_bytes: &Bound<'py, PyAny>,
    bit_len: usize,
) -> PyResult<Bound<'py, PyBytes>> {
    let bytes = with_u8_slice_or_vec(packed_bytes, |slice| rs_encode_pgvector_bit(slice, bit_len))?;
    bytes_to_py(py, &bytes)
}

/// Decode a PostgreSQL / `pgvector` binary `bit` (`VARBIT`) into `(packed_bytes, bit_len)`.
#[pyfunction]
pub fn decode_pgvector_bit<'py>(
    py: Python<'py>,
    data: &[u8],
) -> PyResult<(Bound<'py, PyBytes>, usize)> {
    let (raw, bit_len) = py
        .detach(|| rs_decode_pgvector_bit(data))
        .map_err(PyValueError::new_err)?;
    Ok((bytes_to_py(py, &raw)?, bit_len))
}

/// Encode JSON bytes with an Oracle 26ai `OSON` binary header (`\xff\x4a\x5a`).
#[pyfunction]
pub fn encode_oson_payload<'py>(py: Python<'py>, data: &[u8]) -> PyResult<Bound<'py, PyBytes>> {
    let bytes = py.detach(|| rs_encode_oson_payload(data));
    bytes_to_py(py, &bytes)
}

/// Validate an Oracle 26ai `OSON` binary header and return the underlying JSON payload bytes.
#[pyfunction]
pub fn decode_oson_payload<'py>(py: Python<'py>, data: &[u8]) -> PyResult<Bound<'py, PyBytes>> {
    let slice = rs_decode_oson_payload(data).map_err(PyValueError::new_err)?;
    bytes_to_py(py, slice)
}

/// Encode zero-RTT piggybacked Oracle TTC session attributes (`CLIENT_IDENTIFIER`, `MODULE`, `ACTION`, `ECID`).
#[pyfunction]
#[pyo3(signature = (client_id=None, module=None, action=None, ecid=None))]
pub fn encode_ttc_session_attrs<'py>(
    py: Python<'py>,
    client_id: Option<String>,
    module: Option<String>,
    action: Option<String>,
    ecid: Option<String>,
) -> PyResult<Bound<'py, PyBytes>> {
    let bytes = py.detach(move || {
        let attrs = OracleSessionAttrs {
            client_identifier: client_id,
            module,
            action,
            ecid,
        };
        attrs.encode_ttc_piggyback_session_attrs()
    });
    PyBytes::new_with(py, bytes.len(), |buf| {
        buf.copy_from_slice(&bytes);
        Ok(())
    })
}

/// Rewrite `?` and `$1`/`$2` placeholders to SQL Server `@P1, @P2, ...` while preserving literals and comments.
#[pyfunction]
pub fn rewrite_mssql_placeholders(py: Python<'_>, sql: &str) -> (String, usize) {
    py.detach(|| rs_rewrite_mssql_placeholders(sql))
}

/// Generate DuckDB 2.0-safe post-initialization `SET` statements.
#[pyfunction]
#[pyo3(signature = (
    path=":memory:",
    memory_limit_mb=2048,
    threads=4,
    parquet_metadata_cache=false,
    httpfs_connection_caching=false,
    enable_http_metadata_cache=false
))]
pub fn duckdb_bootstrap_statements(
    path: &str,
    memory_limit_mb: usize,
    threads: usize,
    parquet_metadata_cache: bool,
    httpfs_connection_caching: bool,
    enable_http_metadata_cache: bool,
) -> Vec<String> {
    let cfg = DuckdbConfig {
        path: path.to_string(),
        memory_limit_mb,
        threads,
        parquet_metadata_cache,
        httpfs_connection_caching,
        enable_http_metadata_cache,
    };
    cfg.bootstrap_statements()
}
