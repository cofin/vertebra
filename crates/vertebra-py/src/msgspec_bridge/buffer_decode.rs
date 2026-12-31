use std::sync::atomic::Ordering;

use pyo3::buffer::PyBuffer;
use pyo3::exceptions::{PyTypeError, PyValueError};
use pyo3::ffi;
use pyo3::intern;
use pyo3::prelude::*;
use pyo3::sync::PyOnceLock;
use pyo3::types::{PyByteArray, PyBytes, PyList, PyMemoryView, PySlice};

use super::GRPC_LPM_HEADER_LEN;
use super::dispatch::{DispatchKind, TypeDispatchEntry, lookup_dispatch_entry};

static MSGSPEC_JSON_DECODE: PyOnceLock<Py<PyAny>> = PyOnceLock::new();
static MSGSPEC_MSGPACK_DECODE: PyOnceLock<Py<PyAny>> = PyOnceLock::new();

#[inline]
fn is_msgpack_format(format: &str) -> bool {
    format.eq_ignore_ascii_case("msgpack") || format.contains("msgpack")
}

#[inline]
fn is_proto_format(format: &str) -> bool {
    format.eq_ignore_ascii_case("proto")
        || format.eq_ignore_ascii_case("protobuf")
        || format.contains("+proto")
}

#[inline]
fn get_msgspec_decode_fn<'py>(
    py: Python<'py>,
    is_msgpack: bool,
) -> PyResult<&'py Bound<'py, PyAny>> {
    if is_msgpack {
        MSGSPEC_MSGPACK_DECODE
            .get_or_try_init(py, || {
                let m = py.import("msgspec.msgpack")?;
                Ok(m.getattr(intern!(py, "decode"))?.unbind())
            })
            .map(|f| f.bind(py))
    } else {
        MSGSPEC_JSON_DECODE
            .get_or_try_init(py, || {
                let m = py.import("msgspec.json")?;
                Ok(m.getattr(intern!(py, "decode"))?.unbind())
            })
            .map(|f| f.bind(py))
    }
}

fn is_verified_immutable_exporter(py: Python<'_>, obj: &Bound<'_, PyAny>) -> PyResult<bool> {
    let owner;
    let exporter = if obj.is_instance_of::<PyMemoryView>() {
        owner = obj.getattr(intern!(py, "obj"))?;
        &owner
    } else {
        obj
    };
    Ok(exporter.is_exact_instance_of::<PyBytes>()
        || exporter.is_instance_of::<crate::request::Request>()
        || exporter.is_instance_of::<crate::wsgi::input::WsgiInput>()
        || crate::response::RawResponse::extract(exporter).is_some()
        || exporter.is_exact_instance_of::<crate::vector::VectorView>())
}

/// Return a read-only buffer object (`PyBytes` or `PyMemoryView`), snapshotting writable
/// or unverified exporters under `with_critical_section` into an immutable `PyBytes` copy.
pub(super) fn snapshot_readonly_view<'py>(
    owner: &Bound<'py, PyAny>,
) -> PyResult<(Bound<'py, PyAny>, Option<Py<PyBytes>>)> {
    let py = owner.py();
    if owner.is_exact_instance_of::<PyBytes>() {
        return Ok((owner.clone(), None));
    }
    if owner.is_instance_of::<crate::request::Request>()
        || owner.is_instance_of::<crate::wsgi::input::WsgiInput>()
        || crate::response::RawResponse::extract(owner).is_some()
        || owner.is_exact_instance_of::<crate::vector::VectorView>()
    {
        return Ok((PyMemoryView::from(owner)?.into_any(), None));
    }
    if owner.is_exact_instance_of::<PyByteArray>() {
        let copied = pyo3::sync::critical_section::with_critical_section(owner, || {
            // SAFETY: Holding the critical section on this exact `PyByteArray` prevents
            // concurrent mutation while copying into an immutable `PyBytes`.
            unsafe {
                let ba = owner.cast_unchecked::<PyByteArray>();
                PyBytes::new(py, ba.as_bytes())
            }
        });
        return Ok((copied.clone().into_any(), Some(copied.unbind())));
    }
    let py_buf = PyBuffer::<u8>::get(owner)?;
    if py_buf.readonly() && is_verified_immutable_exporter(py, owner)? {
        if owner.is_instance_of::<PyMemoryView>() {
            return Ok((owner.clone(), None));
        }
        return Ok((PyMemoryView::from(owner)?.into_any(), None));
    }
    let bytes = crate::response::copy_pybuffer_to_vec(py, owner, &py_buf)?;
    let copied = PyBytes::new(py, &bytes);
    Ok((copied.clone().into_any(), Some(copied.unbind())))
}

/// Every view passed to Python must retain its exporter. A decoder can return
/// the view, keep a slice or include it in an exception traceback.
pub fn decode_with_from_buffer<'py>(
    owner: &Bound<'py, PyAny>,
    decoder: &Bound<'py, PyAny>,
) -> PyResult<Bound<'py, PyAny>> {
    let (view, _snapshot) = snapshot_readonly_view(owner)?;
    decoder.call1((view,))
}

pub fn decode_msgspec_from_buffer<'py>(
    owner: &Bound<'py, PyAny>,
    target_type: Option<&Bound<'py, PyAny>>,
    format: &str,
) -> PyResult<Bound<'py, PyAny>> {
    let py = owner.py();
    let is_msgpack = is_msgpack_format(format);
    if let Some(ty) = target_type.filter(|ty| !ty.is_none()) {
        let entry = lookup_dispatch_entry(py, ty)?;
        let decoder = entry.get_or_init_msgspec_decoder(py, ty, is_msgpack)?;
        return decode_with_from_buffer(owner, decoder.bind(py));
    }
    decode_with_from_buffer(owner, get_msgspec_decode_fn(py, is_msgpack)?)
}

fn decode_pydantic_with_entry<'py>(
    entry: &TypeDispatchEntry,
    validator: &Bound<'py, PyAny>,
    raw: &[u8],
    view: impl FnOnce() -> PyResult<Bound<'py, PyAny>>,
) -> PyResult<Bound<'py, PyAny>> {
    let py = validator.py();
    let accepts_view = &entry.pydantic_accepts_memoryview;
    if accepts_view.load(Ordering::Relaxed) {
        match validator.call1((view()?,)) {
            Ok(result) => return Ok(result),
            Err(err) if err.is_instance_of::<PyTypeError>(py) => {
                accepts_view.store(false, Ordering::Relaxed);
            }
            Err(err) if err.is_instance_of::<PyValueError>(py) => {
                // pydantic-core reports unsupported input and malformed JSON
                // with the same exception type. Cache only a successful retry.
                let result = validator.call1((PyBytes::new(py, raw),))?;
                accepts_view.store(false, Ordering::Relaxed);
                return Ok(result);
            }
            Err(err) => return Err(err),
        }
    }
    validator.call1((PyBytes::new(py, raw),))
}

pub fn decode_pydantic_from_buffer<'py>(
    owner: &Bound<'py, PyAny>,
    validator_or_type: &Bound<'py, PyAny>,
    raw: &[u8],
) -> PyResult<Bound<'py, PyAny>> {
    let py = owner.py();
    let entry = lookup_dispatch_entry(py, validator_or_type)?;
    let validator = entry
        .get_or_init_pydantic_validate_json(py, validator_or_type)?
        .bind(py);
    if owner.is_exact_instance_of::<PyBytes>() {
        return validator.call1((owner,));
    }
    let (mv, snapshot) = snapshot_readonly_view(owner)?;
    if snapshot.is_some() {
        return validator.call1((mv,));
    }
    decode_pydantic_with_entry(&entry, validator, raw, || Ok(mv))
}

/// Strip a 5-byte gRPC Length-Prefixed Message (LPM) header from `raw` without copying.
///
/// If `raw` begins with a valid 5-byte LPM header (`flag in 0..=1` and `5 + len <= raw.len()`),
/// returns `(compressed, &raw[5..5 + len], 5 + len)`. Otherwise returns `(false, raw, raw.len())`
/// so callers can transparently accept both LPM-framed gRPC bodies and unframed Connect/HTTP bodies.
#[inline]
pub fn strip_grpc_lpm_header(raw: &[u8]) -> PyResult<(bool, &[u8], usize)> {
    if raw.len() >= GRPC_LPM_HEADER_LEN {
        let flag = raw[0];
        let msg_len = u32::from_be_bytes([raw[1], raw[2], raw[3], raw[4]]) as usize;
        if flag <= 1 && GRPC_LPM_HEADER_LEN + msg_len <= raw.len() {
            return Ok((
                flag == 1,
                &raw[GRPC_LPM_HEADER_LEN..GRPC_LPM_HEADER_LEN + msg_len],
                GRPC_LPM_HEADER_LEN + msg_len,
            ));
        }
    }
    Ok((false, raw, raw.len()))
}

/// Slice the exported body so a decoder retaining any frame pins its backing storage.
pub(super) fn decode_grpc_payload<'py>(
    body: &Bound<'py, PyAny>,
    start: usize,
    payload: &[u8],
    target_type: Option<&Bound<'py, PyAny>>,
    format: &str,
) -> PyResult<Bound<'py, PyAny>> {
    let py = body.py();
    let view = || {
        if start == 0
            && let Ok(py_bytes) = body.cast_exact::<PyBytes>()
            && py_bytes.as_bytes().len() == payload.len()
        {
            return Ok(body.clone());
        }
        body.get_item(PySlice::new(
            py,
            start as isize,
            (start + payload.len()) as isize,
            1,
        ))
    };
    let is_msgpack = is_msgpack_format(format);
    let Some(ty) = target_type.filter(|ty| !ty.is_none()) else {
        return get_msgspec_decode_fn(py, is_msgpack)?.call1((view()?,));
    };
    let entry = lookup_dispatch_entry(py, ty)?;
    if (entry.kind == DispatchKind::Protobuf || is_proto_format(format))
        && let Some(Some(proto_fn)) = entry.protobuf_decoder.get(py)
    {
        let decoder = proto_fn.bind(py);
        return match decoder.call1((view()?,)) {
            Err(err) if err.is_instance_of::<PyTypeError>(py) => {
                decoder.call1((PyBytes::new(py, payload),))
            }
            result => result,
        };
    }
    if entry.kind == DispatchKind::Pydantic && !is_msgpack {
        let validator = entry.get_or_init_pydantic_validate_json(py, ty)?.bind(py);
        return decode_pydantic_with_entry(&entry, validator, payload, view);
    }
    entry
        .get_or_init_msgspec_decoder(py, ty, is_msgpack)?
        .bind(py)
        .call1((view()?,))
}

pub fn decode_grpc_unary_from_buffer<'py>(
    owner: &Bound<'py, PyAny>,
    raw: &[u8],
    target_type: Option<&Bound<'py, PyAny>>,
    format: &str,
) -> PyResult<Bound<'py, PyAny>> {
    let py = owner.py();
    let (body, snapshot) = snapshot_readonly_view(owner)?;
    let safe_raw = snapshot.as_ref().map_or(raw, |s| s.bind(py).as_bytes());
    let (_, payload, consumed) = strip_grpc_lpm_header(safe_raw)?;
    let start = consumed - payload.len();
    let sliceable = if (start == 0 && payload.len() == safe_raw.len())
        || body.is_instance_of::<PyMemoryView>()
    {
        body
    } else {
        PyMemoryView::from(&body)?.into_any()
    };
    decode_grpc_payload(&sliceable, start, payload, target_type, format)
}

pub fn decode_grpc_frames_from_buffer<'py>(
    owner: &Bound<'py, PyAny>,
    raw: &[u8],
    target_type: Option<&Bound<'py, PyAny>>,
    format: &str,
) -> PyResult<Bound<'py, PyList>> {
    let py = owner.py();
    let (body, snapshot) = snapshot_readonly_view(owner)?;
    let safe_raw = snapshot.as_ref().map_or(raw, |s| s.bind(py).as_bytes());
    if safe_raw.is_empty() {
        return Ok(PyList::empty(py));
    }
    let sliceable = if body.is_instance_of::<PyMemoryView>() {
        body
    } else {
        PyMemoryView::from(&body)?.into_any()
    };

    let mut slices = Vec::with_capacity(4);
    let mut offset = 0usize;
    while offset + GRPC_LPM_HEADER_LEN <= safe_raw.len() {
        let flag = safe_raw[offset];
        if flag > 1 {
            if offset == 0 {
                slices.push(0..safe_raw.len());
                break;
            }
            return Err(PyValueError::new_err(format!(
                "invalid gRPC compression flag byte: {flag}"
            )));
        }
        let msg_len = u32::from_be_bytes([
            safe_raw[offset + 1],
            safe_raw[offset + 2],
            safe_raw[offset + 3],
            safe_raw[offset + 4],
        ]) as usize;
        if offset + GRPC_LPM_HEADER_LEN + msg_len > safe_raw.len() {
            if offset == 0 {
                slices.push(0..safe_raw.len());
            }
            break;
        }
        let start = offset + GRPC_LPM_HEADER_LEN;
        slices.push(start..start + msg_len);
        offset += GRPC_LPM_HEADER_LEN + msg_len;
    }

    // SAFETY: `py` witnesses the attached GIL; `PyList_New` allocates an owned list of exact
    // `slices.len()`, `PyList_SET_ITEM` steals each freshly owned `item.into_ptr()` at `i < len`,
    // errors decref `out_list`, and `Bound::from_owned_ptr` adopts the populated `PyList*`.
    unsafe {
        let out_list = ffi::PyList_New(slices.len() as ffi::Py_ssize_t);
        if out_list.is_null() {
            return Err(PyErr::fetch(py));
        }
        for (i, range) in slices.into_iter().enumerate() {
            match decode_grpc_payload(
                &sliceable,
                range.start,
                &safe_raw[range],
                target_type,
                format,
            ) {
                Ok(item) => {
                    ffi::PyList_SET_ITEM(out_list, i as ffi::Py_ssize_t, item.into_ptr());
                }
                Err(err) => {
                    ffi::Py_DECREF(out_list);
                    return Err(err);
                }
            }
        }
        Ok(Bound::from_owned_ptr(py, out_list).cast_into_unchecked())
    }
}

/// Frame a payload buffer with a 5-byte gRPC Length-Prefixed Message (LPM) header in a single allocation.
#[pyfunction]
#[pyo3(signature = (payload, compressed=false))]
pub fn pack_grpc_lpm_frame<'py>(
    py: Python<'py>,
    payload: &Bound<'py, PyAny>,
    compressed: bool,
) -> PyResult<Bound<'py, PyBytes>> {
    let bytes = crate::response::extract_buffer_bytes(py, payload)?;
    let payload_len = u32::try_from(bytes.len())
        .map_err(|_| PyValueError::new_err("gRPC LPM payload exceeds u32::MAX bytes"))?;
    let total = GRPC_LPM_HEADER_LEN
        .checked_add(bytes.len())
        .ok_or_else(|| PyValueError::new_err("gRPC LPM frame size overflows usize"))?;
    PyBytes::new_with(py, total, |dst| {
        dst[0] = u8::from(compressed);
        dst[1..5].copy_from_slice(&payload_len.to_be_bytes());
        dst[5..].copy_from_slice(&bytes);
        Ok(())
    })
}
