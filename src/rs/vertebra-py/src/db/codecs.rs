//! Wire codecs, TNS parsers, vector encoders/decoders, and SQL helpers for database drivers.

use std::collections::HashMap;

use pyo3::buffer::PyBuffer;
use pyo3::exceptions::PyValueError;
use pyo3::prelude::*;
use pyo3::types::{PyBytes, PyMemoryView};
use vertebra_db::dialer::{
    AuthType, encode_alloydb_metadata_exchange as rs_encode_alloydb_metadata_exchange,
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

const DETACH_THRESHOLD_BYTES: usize = 65_536;

/// Encode rows into a PostgreSQL binary `COPY` stream (`PGCOPY\n\xff\r\n\0`).
#[pyfunction]
pub fn encode_pgcopy_rows<'py>(
    py: Python<'py>,
    rows: PgCopyRowBatch,
) -> PyResult<Bound<'py, PyBytes>> {
    let total_bytes: usize = rows
        .iter()
        .flat_map(|row| row.iter())
        .filter_map(|cell| cell.as_ref())
        .map(Vec::len)
        .sum();
    let encoded = if total_bytes > DETACH_THRESHOLD_BYTES || rows.len() > 256 {
        py.detach(move || encode_pgcopy_binary_rows(&rows))
    } else {
        encode_pgcopy_binary_rows(&rows)
    };
    PyBytes::new_with(py, encoded.len(), |buf| {
        buf.copy_from_slice(&encoded);
        Ok(())
    })
}

/// Decode a PostgreSQL binary `COPY` stream (`PGCOPY\n\xff\r\n\0`) into rows of optional byte slices.
#[pyfunction]
pub fn decode_pgcopy_rows(py: Python<'_>, data: &[u8]) -> PyResult<PgCopyRowBatch> {
    let res = if data.len() > DETACH_THRESHOLD_BYTES {
        py.detach(|| decode_pgcopy_binary_rows(data))
    } else {
        decode_pgcopy_binary_rows(data)
    };
    res.map_err(PyValueError::new_err)
}

/// Parse an Oracle `tnsnames.ora` file into a dictionary of uppercase alias -> descriptor string.
#[pyfunction]
pub fn parse_tnsnames_ora(py: Python<'_>, contents: &str) -> HashMap<String, String> {
    if contents.len() > DETACH_THRESHOLD_BYTES {
        py.detach(|| rs_parse_tnsnames_ora(contents))
    } else {
        rs_parse_tnsnames_ora(contents)
    }
}

/// Resolve a TNS alias from `tnsnames.ora` into `(host, port, service_name, sid, security_cert_dn)`.
#[pyfunction]
pub fn resolve_tns_alias(py: Python<'_>, contents: &str, alias: &str) -> Option<ResolvedTnsAlias> {
    let resolved = if contents.len() > DETACH_THRESHOLD_BYTES {
        py.detach(|| rs_resolve_tns_alias(contents, alias))
    } else {
        rs_resolve_tns_alias(contents, alias)
    };
    resolved.map(|d| (d.host, d.port, d.service_name, d.sid, d.security_cert_dn))
}

fn is_immutable_buffer_exporter(py: Python<'_>, obj: &Bound<'_, PyAny>) -> PyResult<bool> {
    let owner;
    let exporter = if obj.is_instance_of::<PyMemoryView>() {
        owner = obj.getattr(pyo3::intern!(py, "obj"))?;
        &owner
    } else {
        obj
    };
    Ok(exporter.is_exact_instance_of::<PyBytes>() || exporter.is_exact_instance_of::<VectorView>())
}

fn with_contiguous_slice_or_vec<T, R, F>(obj: &Bound<'_, PyAny>, f: F) -> PyResult<R>
where
    T: pyo3::buffer::Element + Copy + for<'a, 'py> pyo3::FromPyObject<'a, 'py>,
    for<'a, 'py> <T as pyo3::FromPyObject<'a, 'py>>::Error: Into<PyErr>,
    F: FnOnce(&[T]) -> Result<R, String>,
{
    if let Ok(buf) = PyBuffer::<T>::get(obj)
        && buf.is_c_contiguous()
    {
        let py = obj.py();
        let len = buf.item_count();
        if len == 0 {
            return f(&[]).map_err(PyValueError::new_err);
        }
        let ptr = buf.buf_ptr().cast::<T>().cast_const();
        if buf.readonly()
            && !ptr.is_null()
            && ptr.is_aligned()
            && is_immutable_buffer_exporter(py, obj)?
        {
            // SAFETY: `buf` is C-contiguous with `len > 0`, `ptr` is non-null and aligned for `T`,
            // `PyBuffer::<T>` verified the element format/size, and the exporter is an exact
            // immutable `bytes` or `VectorView` pinned by `buf` for the duration of `f`.
            let slice = unsafe { std::slice::from_raw_parts(ptr, len) };
            return f(slice).map_err(PyValueError::new_err);
        }
        let vec = crate::response::copy_pybuffer_to_vec(py, obj, &buf)?;
        return f(&vec).map_err(PyValueError::new_err);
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
    if let Ok(bytes) = obj.cast_exact::<PyBytes>() {
        return f(bytes.as_bytes()).map_err(PyValueError::new_err);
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
            let res = if data.len() > DETACH_THRESHOLD_BYTES {
                py.detach(|| $rs_dec(data))
            } else {
                $rs_dec(data)
            };
            res.map_err(PyValueError::new_err)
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
            let res = if data.len() > DETACH_THRESHOLD_BYTES {
                py.detach(|| $rs_dec(data))
            } else {
                $rs_dec(data)
            };
            res.map_err(PyValueError::new_err)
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
    let res = if data.len() > DETACH_THRESHOLD_BYTES {
        py.detach(|| rs_decode_pgvector_bit(data))
    } else {
        rs_decode_pgvector_bit(data)
    };
    let (raw, bit_len) = res.map_err(PyValueError::new_err)?;
    Ok((bytes_to_py(py, &raw)?, bit_len))
}

/// Encode JSON bytes with an Oracle 26ai `OSON` binary header (`\xff\x4a\x5a`).
#[pyfunction]
pub fn encode_oson_payload<'py>(py: Python<'py>, data: &[u8]) -> PyResult<Bound<'py, PyBytes>> {
    let bytes = if data.len() > DETACH_THRESHOLD_BYTES {
        py.detach(|| rs_encode_oson_payload(data))
    } else {
        rs_encode_oson_payload(data)
    };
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
    let total_len = client_id.as_deref().map_or(0, str::len)
        + module.as_deref().map_or(0, str::len)
        + action.as_deref().map_or(0, str::len)
        + ecid.as_deref().map_or(0, str::len);
    let encode = move || {
        let attrs = OracleSessionAttrs {
            client_identifier: client_id,
            module,
            action,
            ecid,
        };
        attrs.encode_ttc_piggyback_session_attrs()
    };
    let bytes = if total_len > DETACH_THRESHOLD_BYTES {
        py.detach(encode)
    } else {
        encode()
    };
    PyBytes::new_with(py, bytes.len(), |buf| {
        buf.copy_from_slice(&bytes);
        Ok(())
    })
}

/// Rewrite `?` and `$1`/`$2` placeholders to SQL Server `@P1, @P2, ...` while preserving literals and comments.
#[pyfunction]
pub fn rewrite_mssql_placeholders(py: Python<'_>, sql: &str) -> (String, usize) {
    if sql.len() > DETACH_THRESHOLD_BYTES {
        py.detach(|| rs_rewrite_mssql_placeholders(sql))
    } else {
        rs_rewrite_mssql_placeholders(sql)
    }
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

#[cfg(test)]
mod tests {
    use pyo3::types::PyDict;

    use super::*;

    #[test]
    fn contiguous_slice_helper_copies_unaligned_mutable_and_subclass_buffers() {
        Python::attach(|py| {
            let locals = PyDict::new(py);
            py.run(
                c"
import array, struct

aligned_arr = array.array('f', [3.5, -4.25])
aligned_ro = memoryview(aligned_arr).toreadonly()
raw = bytearray(b'x' + struct.pack('=2f', 1.5, -2.25))
unaligned = memoryview(raw)[1:].cast('f')
ro_unaligned = unaligned.toreadonly()

class CustomBytes(bytes):
    def __buffer__(self, flags):
        return memoryview(b'override')

sub = CustomBytes(b'base')
",
                Some(&locals),
                Some(&locals),
            )
            .unwrap();
            let raw = locals.get_item("raw").unwrap().unwrap();
            let unaligned = locals.get_item("unaligned").unwrap().unwrap();
            let ro_unaligned = locals.get_item("ro_unaligned").unwrap().unwrap();
            let sub = locals.get_item("sub").unwrap().unwrap();

            let got = with_f32_slice_or_vec(&unaligned, |slice| {
                raw.set_item(1, 0xFF).unwrap();
                Ok(slice.to_vec())
            })
            .unwrap();
            assert_eq!(got, vec![1.5, -2.25]);

            let got_ro = with_f32_slice_or_vec(&ro_unaligned, |slice| Ok(slice.len())).unwrap();
            assert_eq!(got_ro, 2);

            let aligned_arr = locals.get_item("aligned_arr").unwrap().unwrap();
            let aligned_ro = locals.get_item("aligned_ro").unwrap().unwrap();
            let got_aligned = with_f32_slice_or_vec(&aligned_ro, |slice| {
                aligned_arr.set_item(0, 99.0f32).unwrap();
                Ok(slice.to_vec())
            })
            .unwrap();
            assert_eq!(got_aligned, vec![3.5, -4.25]);

            let got_sub = with_u8_slice_or_vec(&sub, |slice| Ok(slice.to_vec())).unwrap();
            assert_eq!(got_sub, b"override");
        });
    }
}
