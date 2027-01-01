//! Shared Python `bytes`, `bytearray`, and C-contiguous buffer extraction helpers for `vertebra-*`
//! PyO3 crates.

use pyo3::buffer::PyBuffer;
use pyo3::exceptions::PyValueError;
use pyo3::prelude::*;
use pyo3::types::{PyByteArray, PyBytes};

/// Copy a Python `bytes` or `bytearray` object into an owned `Vec<u8>`.
///
/// Returns `None` when `source` is neither `bytes` nor `bytearray`.
pub fn copy_bytes_like(source: &Bound<'_, PyAny>) -> Option<Vec<u8>> {
    if let Ok(b) = source.cast::<PyBytes>() {
        return Some(b.as_bytes().to_vec());
    }
    if let Ok(ba) = source.cast::<PyByteArray>() {
        let bytes = pyo3::sync::critical_section::with_critical_section(ba.as_any(), || {
            // SAFETY: `with_critical_section` locks `PyByteArray` on free-threaded Python and we
            // hold the GIL on standard builds while copying the buffer synchronously.
            unsafe { ba.as_bytes() }.to_vec()
        });
        return Some(bytes);
    }
    None
}

/// Copy a Python `bytes` or `bytearray` object into an owned `Vec<u8>` if its length does not
/// exceed `max_len`, checking the bound before allocating.
///
/// Returns `Ok(None)` when `source` is neither `bytes` nor `bytearray`, and `Err(PyValueError)`
/// when the byte length exceeds `max_len`.
pub fn copy_bytes_like_limited(
    source: &Bound<'_, PyAny>,
    max_len: usize,
) -> PyResult<Option<Vec<u8>>> {
    if let Ok(b) = source.cast::<PyBytes>() {
        let slice = b.as_bytes();
        if slice.len() > max_len {
            return Err(PyValueError::new_err(format!(
                "byte payload length {} exceeds limit of {max_len} bytes",
                slice.len()
            )));
        }
        return Ok(Some(slice.to_vec()));
    }
    if let Ok(ba) = source.cast::<PyByteArray>() {
        let res = pyo3::sync::critical_section::with_critical_section(ba.as_any(), || {
            // SAFETY: `with_critical_section` locks `PyByteArray` on free-threaded Python and we
            // hold the GIL on standard builds while reading and copying the buffer synchronously.
            let slice = unsafe { ba.as_bytes() };
            if slice.len() > max_len {
                Err(slice.len())
            } else {
                Ok(slice.to_vec())
            }
        });
        return match res {
            Ok(bytes) => Ok(Some(bytes)),
            Err(len) => Err(PyValueError::new_err(format!(
                "byte payload length {len} exceeds limit of {max_len} bytes"
            ))),
        };
    }
    Ok(None)
}

/// Error returned by [`copy_contiguous_buffer_limited`].
#[derive(Debug)]
pub enum BufferCopyError {
    /// Source byte length exceeded the caller-supplied maximum before allocation.
    TooLarge(usize),
    /// Source exposed a Python buffer that is not C-contiguous.
    NotContiguous,
    /// Underlying Python exception raised while inspecting or copying the buffer.
    Py(PyErr),
}

/// Copy a `bytes`, `bytearray`, or C-contiguous Python `u8` buffer into an owned `Vec<u8>` when
/// its byte length does not exceed `max_len`, validating length before allocating.
///
/// Returns `Ok(None)` when `source` does not expose a compatible buffer.
pub fn copy_contiguous_buffer_limited(
    source: &Bound<'_, PyAny>,
    max_len: usize,
) -> Result<Option<Vec<u8>>, BufferCopyError> {
    if let Ok(b) = source.cast::<PyBytes>() {
        let slice = b.as_bytes();
        if slice.len() > max_len {
            return Err(BufferCopyError::TooLarge(slice.len()));
        }
        return Ok(Some(slice.to_vec()));
    }
    if let Ok(ba) = source.cast::<PyByteArray>() {
        let res = pyo3::sync::critical_section::with_critical_section(ba.as_any(), || {
            // SAFETY: `with_critical_section` locks `PyByteArray` on free-threaded Python and we
            // hold the GIL on standard builds while reading and copying the buffer synchronously.
            let slice = unsafe { ba.as_bytes() };
            if slice.len() > max_len {
                Err(slice.len())
            } else {
                Ok(slice.to_vec())
            }
        });
        return match res {
            Ok(bytes) => Ok(Some(bytes)),
            Err(len) => Err(BufferCopyError::TooLarge(len)),
        };
    }
    let Ok(buf) = PyBuffer::<u8>::get(source) else {
        return Ok(None);
    };
    if !buf.is_c_contiguous() {
        return Err(BufferCopyError::NotContiguous);
    }
    let len = buf.len_bytes();
    if len > max_len {
        return Err(BufferCopyError::TooLarge(len));
    }
    vertebra_core::py_buffer::copy_pybuffer_to_vec(source.py(), source, &buf)
        .map(Some)
        .map_err(BufferCopyError::Py)
}

/// Copy a C-contiguous Python `u8` buffer (such as `memoryview`) into an owned `Vec<u8>`.
///
/// Returns `Ok(None)` when `source` does not expose a compatible `u8` buffer, and returns
/// `Err(PyValueError)` when the buffer is not C-contiguous.
pub fn copy_contiguous_buffer(source: &Bound<'_, PyAny>) -> PyResult<Option<Vec<u8>>> {
    let Ok(buf) = PyBuffer::<u8>::get(source) else {
        return Ok(None);
    };
    if !buf.is_c_contiguous() {
        return Err(PyValueError::new_err("buffer must be C-contiguous"));
    }
    vertebra_core::py_buffer::copy_pybuffer_to_vec(source.py(), source, &buf).map(Some)
}

#[cfg(test)]
mod tests {
    use std::ffi::CString;

    use pyo3::exceptions::PyValueError;
    use pyo3::prelude::*;
    use pyo3::types::{PyByteArray, PyBytes, PyString};

    use super::{copy_bytes_like, copy_contiguous_buffer};

    #[test]
    fn copy_bytes_like_handles_bytes_bytearray_and_others() {
        Python::initialize();
        Python::attach(|py| {
            let b = PyBytes::new(py, b"hello");
            assert_eq!(copy_bytes_like(b.as_any()), Some(b"hello".to_vec()));

            let ba = PyByteArray::new(py, b"world");
            assert_eq!(copy_bytes_like(ba.as_any()), Some(b"world".to_vec()));

            let empty_ba = PyByteArray::new(py, b"");
            assert_eq!(copy_bytes_like(empty_ba.as_any()), Some(Vec::new()));

            let s = PyString::new(py, "not-bytes");
            assert_eq!(copy_bytes_like(s.as_any()), None);

            let mv = py
                .eval(
                    &CString::new("memoryview(b'abc')").expect("cstr"),
                    None,
                    None,
                )
                .expect("memoryview");
            assert_eq!(copy_bytes_like(&mv), None);
        });
    }

    #[test]
    fn copy_contiguous_buffer_handles_contiguous_strided_and_non_buffer() {
        Python::initialize();
        Python::attach(|py| {
            let mv = py
                .eval(
                    &CString::new("memoryview(b'abcdef')").expect("cstr"),
                    None,
                    None,
                )
                .expect("memoryview");
            assert_eq!(
                copy_contiguous_buffer(&mv).expect("contiguous"),
                Some(b"abcdef".to_vec())
            );

            let empty_mv = py
                .eval(&CString::new("memoryview(b'')").expect("cstr"), None, None)
                .expect("empty memoryview");
            assert_eq!(
                copy_contiguous_buffer(&empty_mv).expect("empty contiguous"),
                Some(Vec::new())
            );

            let strided = py
                .eval(
                    &CString::new("memoryview(b'abcdef')[::2]").expect("cstr"),
                    None,
                    None,
                )
                .expect("strided memoryview");
            let err = copy_contiguous_buffer(&strided).expect_err("non-contiguous must fail");
            assert!(err.is_instance_of::<PyValueError>(py));

            let obj = py
                .eval(&CString::new("object()").expect("cstr"), None, None)
                .expect("object");
            assert_eq!(copy_contiguous_buffer(&obj).expect("non-buffer"), None);
        });
    }
}
