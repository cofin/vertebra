//! `vertebra-storage` crate and `vertebra.storage._native` PyO3 extension module.

pub mod gcp_auth;
pub mod oci;
pub mod signing;
pub mod store;

#[cfg(feature = "pyo3")]
use std::collections::HashMap;
#[cfg(feature = "pyo3")]
use std::future::Future;
#[cfg(feature = "pyo3")]
use std::sync::{Arc, Mutex};

#[cfg(feature = "pyo3")]
use bytes::Bytes;
#[cfg(feature = "pyo3")]
use futures_util::StreamExt;
#[cfg(feature = "pyo3")]
use futures_util::stream::BoxStream;
#[cfg(feature = "pyo3")]
use pyo3::IntoPyObjectExt;
#[cfg(feature = "pyo3")]
use pyo3::buffer::PyBuffer;
#[cfg(feature = "pyo3")]
use pyo3::exceptions::{
    PyBufferError, PyFileExistsError, PyFileNotFoundError, PyNotADirectoryError,
    PyNotImplementedError, PyOSError, PyPermissionError, PyRuntimeError, PyStopAsyncIteration,
    PyStopIteration, PyValueError,
};
#[cfg(feature = "pyo3")]
use pyo3::prelude::*;
#[cfg(feature = "pyo3")]
use pyo3::pybacked::PyBackedBytes;
#[cfg(feature = "pyo3")]
use pyo3::sync::PyOnceLock;
#[cfg(feature = "pyo3")]
use pyo3::types::{PyBytes, PyCapsule, PyDict, PyType};
#[cfg(feature = "pyo3")]
use vertebra_core::TlsProfile;
#[cfg(feature = "pyo3")]
use vertebra_core::gcp_auth::SharedGcpTokenCacheHandle;
#[cfg(feature = "pyo3")]
pub use vertebra_core::py_async::TaskAwaitable;
#[cfg(feature = "pyo3")]
use vertebra_core::py_async::{ready_err, ready_ok, spawn_rust_task_with_attr};

#[cfg(feature = "pyo3")]
use crate::oci::{
    OciCavageCredentials, OciParAccessType, OciParConfig, OciParResult, build_oci_par_url,
    extract_oci_par_object_key, sign_oci_cavage_request,
};
#[cfg(feature = "pyo3")]
use crate::signing::{
    AwsSigV4HeaderConfig, AzureEntraUdkConfig, AzureSasConfig, AzureUserDelegationCache,
    AzureUserDelegationKey, GcsSignConfig, GcsV4CanonicalRequest, GcsVerifyConfig, HmacSigner,
    S3SignConfig, resolve_gcs_endpoint_origin,
};
#[cfg(feature = "pyo3")]
use crate::store::{
    HttpTimeoutConfig, MultipartUploadSession, ObjectStoreEngine, PutConditionalOptions,
    StorageError, StoredObjectMeta, block_on_storage, chunk_uniform_parts, runtime_handle,
    validate_expected_hex,
};

#[cfg(feature = "pyo3")]
static PRECONDITION_ERROR_TYPE: PyOnceLock<Py<PyType>> = PyOnceLock::new();
#[cfg(feature = "pyo3")]
static INTEGRITY_ERROR_TYPE: PyOnceLock<Py<PyType>> = PyOnceLock::new();

#[cfg(feature = "pyo3")]
fn make_typing_err(class_name: &'static str, message: String) -> PyErr {
    let cached_slot = match class_name {
        "PreconditionError" => Some(&PRECONDITION_ERROR_TYPE),
        "IntegrityError" => Some(&INTEGRITY_ERROR_TYPE),
        _ => None,
    };
    Python::attach(|py| {
        if let Some(slot) = cached_slot {
            if let Some(exc_ty) = slot.get(py) {
                return PyErr::from_type(exc_ty.bind(py).clone(), (message,));
            }
            if let Ok(typing_mod) = py.import("vertebra.typing")
                && let Ok(exc_attr) = typing_mod.getattr(class_name)
                && let Ok(exc_ty) = exc_attr.cast_into::<PyType>()
            {
                let bound = exc_ty.clone();
                let _ = slot.set(py, exc_ty.unbind());
                return PyErr::from_type(bound, (message,));
            }
        } else if let Ok(typing_mod) = py.import("vertebra.typing")
            && let Ok(exc_attr) = typing_mod.getattr(class_name)
            && let Ok(exc_ty) = exc_attr.cast_into::<PyType>()
        {
            return PyErr::from_type(exc_ty, (message,));
        }
        PyOSError::new_err(message)
    })
}

#[cfg(feature = "pyo3")]
fn has_not_a_directory_source(source: &(dyn std::error::Error + 'static)) -> bool {
    let mut current: Option<&(dyn std::error::Error + 'static)> = Some(source);
    while let Some(err) = current {
        if let Some(io_err) = err.downcast_ref::<std::io::Error>()
            && io_err.kind() == std::io::ErrorKind::NotADirectory
        {
            return true;
        }
        current = err.source();
    }
    false
}

#[cfg(feature = "pyo3")]
fn to_py_err(err: StorageError) -> PyErr {
    match err {
        StorageError::InvalidUrl(u, msg) => PyValueError::new_err(format!("{u}: {msg}")),
        StorageError::InvalidInput(msg) => PyValueError::new_err(msg),
        StorageError::AlreadyExists { path, message } => {
            PyFileExistsError::new_err(format!("Object already exists at '{path}': {message}"))
        }
        StorageError::Precondition { path, message } => make_typing_err(
            "PreconditionError",
            format!("Precondition failed for '{path}': {message}"),
        ),
        err @ StorageError::Integrity { .. } => make_typing_err("IntegrityError", err.to_string()),
        StorageError::ObjectStore(object_store::Error::NotFound { path, source }) => {
            PyFileNotFoundError::new_err(format!("Object not found: {path} ({source})"))
        }
        StorageError::ObjectStore(object_store::Error::AlreadyExists { path, source }) => {
            PyFileExistsError::new_err(format!("Object already exists at '{path}': {source}"))
        }
        StorageError::ObjectStore(object_store::Error::Precondition { path, source }) => {
            make_typing_err(
                "PreconditionError",
                format!("Precondition failed for '{path}': {source}"),
            )
        }
        StorageError::ObjectStore(ref os_err @ object_store::Error::Generic { ref source, .. })
            if has_not_a_directory_source(source.as_ref()) =>
        {
            PyNotADirectoryError::new_err(os_err.to_string())
        }
        StorageError::Io(io_err) => match io_err.kind() {
            std::io::ErrorKind::NotFound => PyFileNotFoundError::new_err(io_err.to_string()),
            std::io::ErrorKind::AlreadyExists => PyFileExistsError::new_err(io_err.to_string()),
            std::io::ErrorKind::PermissionDenied => PyPermissionError::new_err(io_err.to_string()),
            std::io::ErrorKind::NotADirectory => PyNotADirectoryError::new_err(io_err.to_string()),
            _ => PyRuntimeError::new_err(io_err.to_string()),
        },
        StorageError::NotSupported(msg) => PyNotImplementedError::new_err(msg),
        other => PyRuntimeError::new_err(other.to_string()),
    }
}

#[cfg(feature = "pyo3")]
fn run_sync<T: Send>(
    py: Python<'_>,
    fut: impl Future<Output = Result<T, StorageError>> + Send,
) -> PyResult<T> {
    py.detach(|| block_on_storage(fut)).map_err(to_py_err)
}

#[cfg(feature = "pyo3")]
fn validate_chunk_size(chunk_size: Option<usize>) -> PyResult<Option<usize>> {
    if chunk_size == Some(0) {
        return Err(PyValueError::new_err("chunk_size must be >= 1"));
    }
    Ok(chunk_size)
}

#[cfg(feature = "pyo3")]
fn validate_positive_i64(name: &str, value: i64) -> PyResult<usize> {
    if value < 1 {
        return Err(PyValueError::new_err(format!("{name} must be >= 1")));
    }
    usize::try_from(value).map_err(|_| PyValueError::new_err(format!("{name} is too large")))
}

#[cfg(feature = "pyo3")]
fn validate_limit(limit: usize) -> PyResult<usize> {
    if limit == 0 {
        return Err(PyValueError::new_err("limit must be >= 1"));
    }
    Ok(limit)
}

#[cfg(feature = "pyo3")]
fn build_put_opts(
    content_type: Option<String>,
    attributes: Option<HashMap<String, String>>,
    if_not_exists: bool,
    if_match: Option<String>,
    if_none_match: Option<String>,
    checksum: bool,
    expected_sha256: Option<String>,
    expected_crc32c: Option<String>,
    expected_md5: Option<String>,
    kms_key_name: Option<String>,
) -> PutConditionalOptions {
    PutConditionalOptions {
        if_not_exists,
        if_match,
        if_none_match,
        content_type,
        attributes: attributes.unwrap_or_default(),
        checksum,
        expected_sha256,
        expected_crc32c,
        expected_md5,
        kms_key_name,
    }
}

#[cfg(feature = "pyo3")]
fn build_put_file_opts(
    checksum: bool,
    expected_sha256: Option<String>,
    expected_crc32c: Option<String>,
    expected_md5: Option<String>,
    kms_key_name: Option<String>,
) -> PutConditionalOptions {
    PutConditionalOptions {
        checksum,
        expected_sha256,
        expected_crc32c,
        expected_md5,
        kms_key_name,
        ..PutConditionalOptions::default()
    }
}

#[cfg(feature = "pyo3")]
fn metas_into_py(metas: Vec<StoredObjectMeta>) -> Vec<PyObjectMeta> {
    metas.into_iter().map(PyObjectMeta::from).collect()
}

#[cfg(feature = "pyo3")]
trait IntoAsyncPy: Send + 'static {
    fn into_async_py(self, py: Python<'_>) -> PyResult<Py<PyAny>>;
}

#[cfg(feature = "pyo3")]
type PyOciParTuple = (
    String,
    String,
    String,
    String,
    String,
    String,
    Option<String>,
    String,
);

#[cfg(feature = "pyo3")]
fn oci_par_to_tuple(res: OciParResult) -> PyOciParTuple {
    (
        res.url,
        res.id,
        res.name,
        res.access_uri,
        res.object_name,
        res.access_type,
        res.time_created,
        res.time_expires,
    )
}

#[cfg(feature = "pyo3")]
impl IntoAsyncPy for String {
    fn into_async_py(self, py: Python<'_>) -> PyResult<Py<PyAny>> {
        self.into_py_any(py)
    }
}

#[cfg(feature = "pyo3")]
impl IntoAsyncPy for OciParResult {
    fn into_async_py(self, py: Python<'_>) -> PyResult<Py<PyAny>> {
        oci_par_to_tuple(self).into_py_any(py)
    }
}

#[cfg(feature = "pyo3")]
impl IntoAsyncPy for () {
    fn into_async_py(self, py: Python<'_>) -> PyResult<Py<PyAny>> {
        Ok(py.None())
    }
}

#[cfg(feature = "pyo3")]
impl IntoAsyncPy for bool {
    fn into_async_py(self, py: Python<'_>) -> PyResult<Py<PyAny>> {
        self.into_py_any(py)
    }
}

#[cfg(feature = "pyo3")]
impl IntoAsyncPy for usize {
    fn into_async_py(self, py: Python<'_>) -> PyResult<Py<PyAny>> {
        self.into_py_any(py)
    }
}

#[cfg(feature = "pyo3")]
impl IntoAsyncPy for Bytes {
    fn into_async_py(self, py: Python<'_>) -> PyResult<Py<PyAny>> {
        Ok(PyBytes::new(py, &self).into_any().unbind())
    }
}

#[cfg(feature = "pyo3")]
impl IntoAsyncPy for StorageBuffer {
    fn into_async_py(self, py: Python<'_>) -> PyResult<Py<PyAny>> {
        Ok(Py::new(py, self)?.into_any())
    }
}

#[cfg(feature = "pyo3")]
impl IntoAsyncPy for StoredObjectMeta {
    fn into_async_py(self, py: Python<'_>) -> PyResult<Py<PyAny>> {
        Ok(Py::new(py, PyObjectMeta::from(self))?.into_any())
    }
}

#[cfg(feature = "pyo3")]
impl IntoAsyncPy for Vec<StoredObjectMeta> {
    fn into_async_py(self, py: Python<'_>) -> PyResult<Py<PyAny>> {
        metas_into_py(self).into_py_any(py)
    }
}

#[cfg(feature = "pyo3")]
impl<U: Send + 'static> IntoAsyncPy for (Vec<StoredObjectMeta>, U)
where
    for<'py> U: IntoPyObject<'py>,
{
    fn into_async_py(self, py: Python<'_>) -> PyResult<Py<PyAny>> {
        (metas_into_py(self.0), self.1).into_py_any(py)
    }
}

#[cfg(feature = "pyo3")]
impl IntoAsyncPy for MultipartUploadSession {
    fn into_async_py(self, py: Python<'_>) -> PyResult<Py<PyAny>> {
        let session = Arc::new(tokio::sync::Mutex::new(self));
        Ok(Py::new(py, PyAsyncMultipartUpload { session })?.into_any())
    }
}

#[cfg(feature = "pyo3")]
fn build_store_engine(
    py: Python<'_>,
    url: &str,
    options: Option<HashMap<String, String>>,
    token_cache_capsule: Option<&Bound<'_, PyAny>>,
) -> PyResult<ObjectStoreEngine> {
    let token_cache = token_cache_capsule
        .map(extract_token_cache_capsule)
        .transpose()?;
    py.detach(|| ObjectStoreEngine::from_url_with_cache(url, options, token_cache))
        .map_err(to_py_err)
}

#[cfg(feature = "pyo3")]
async fn fetch_bytes(
    engine: &ObjectStoreEngine,
    path: &str,
    expected_sha256: Option<&str>,
) -> Result<Bytes, StorageError> {
    match expected_sha256 {
        Some(expected) => engine.get_verified(path, expected).await,
        None => engine.get(path).await,
    }
}

#[cfg(feature = "pyo3")]
async fn fetch_range(
    engine: &ObjectStoreEngine,
    path: &str,
    offset: u64,
    length: u64,
    expected_sha256: Option<&str>,
) -> Result<Bytes, StorageError> {
    match expected_sha256 {
        Some(expected) => {
            engine
                .get_range_verified(path, offset, length, expected)
                .await
        }
        None => engine.get_range(path, offset, length).await,
    }
}

#[cfg(feature = "pyo3")]
async fn fetch_file(
    engine: &ObjectStoreEngine,
    path: &str,
    file_path: &str,
    expected_sha256: Option<&str>,
) -> Result<StoredObjectMeta, StorageError> {
    match expected_sha256 {
        Some(expected) => engine.get_file_verified(path, file_path, expected).await,
        None => engine.get_file(path, file_path).await,
    }
}

#[cfg(feature = "pyo3")]
async fn open_stream(
    engine: &ObjectStoreEngine,
    path: &str,
    expected_sha256: Option<&str>,
) -> Result<BoxStream<'static, Result<Bytes, StorageError>>, StorageError> {
    match expected_sha256 {
        Some(expected) => engine.get_stream_verified(path, expected).await,
        None => engine.get_stream(path).await,
    }
}

#[cfg(feature = "pyo3")]
fn extract_token_cache_capsule(
    capsule_any: &Bound<'_, PyAny>,
) -> PyResult<SharedGcpTokenCacheHandle> {
    let capsule = capsule_any.cast::<PyCapsule>().map_err(|_| {
        PyValueError::new_err("token_cache_capsule must be a valid GcpTokenCache PyCapsule")
    })?;
    vertebra_core::gcp_auth::extract_token_cache_capsule_py(capsule).map_err(PyValueError::new_err)
}

#[cfg(feature = "pyo3")]
async fn pull_next_from_stream(
    stream_opt: &mut Option<BoxStream<'static, Result<Bytes, StorageError>>>,
    pending: &mut Bytes,
    chunk_size: Option<usize>,
) -> Result<Option<Bytes>, StorageError> {
    loop {
        if let Some(max_len) = chunk_size
            && !pending.is_empty()
        {
            let take = pending.len().min(max_len);
            return Ok(Some(pending.split_to(take)));
        }
        let Some(stream) = stream_opt.as_mut() else {
            return Ok(None);
        };
        match stream.next().await {
            Some(Ok(bytes)) => {
                if bytes.is_empty() {
                    continue;
                }
                if let Some(max_len) = chunk_size {
                    if bytes.len() <= max_len {
                        return Ok(Some(bytes));
                    }
                    *pending = bytes;
                    return Ok(Some(pending.split_to(max_len)));
                }
                return Ok(Some(bytes));
            }
            Some(Err(err)) => {
                *stream_opt = None;
                *pending = Bytes::new();
                return Err(err);
            }
            None => {
                *stream_opt = None;
                return Ok(None);
            }
        }
    }
}

#[cfg(feature = "pyo3")]
const PYBYTES_INLINE_COPY_THRESHOLD: usize = 64 * 1024;

#[cfg(feature = "pyo3")]
fn extract_buffer_bytes(py: Python<'_>, data: &Bound<'_, PyAny>) -> PyResult<Bytes> {
    if let Ok(storage_buf) = data.cast::<StorageBuffer>() {
        return Ok(storage_buf.borrow().data.clone());
    }
    if let Ok(py_bytes) = data.cast::<PyBytes>() {
        let slice = py_bytes.as_bytes();
        if slice.len() <= PYBYTES_INLINE_COPY_THRESHOLD {
            return Ok(Bytes::copy_from_slice(slice));
        }
        return Ok(Bytes::from_owner(PyBackedBytes::from(py_bytes.clone())));
    }
    let buf = PyBuffer::<u8>::get(data)?;
    if !buf.is_c_contiguous() {
        return Err(PyBufferError::new_err(
            "storage input buffer must be C-contiguous",
        ));
    }
    let copied = vertebra_core::py_buffer::copy_pybuffer_to_vec(py, data, &buf)?;
    drop(buf);
    Ok(Bytes::from(copied))
}

#[cfg(feature = "pyo3")]
fn extract_buffer_parts(py: Python<'_>, parts: &[Bound<'_, PyAny>]) -> PyResult<Vec<Bytes>> {
    parts.iter().map(|p| extract_buffer_bytes(py, p)).collect()
}

/// Zero-copy read-only Python buffer wrapping Rust `bytes::Bytes`.
#[cfg(feature = "pyo3")]
#[pyclass(
    name = "StorageBuffer",
    module = "vertebra.storage._native",
    frozen,
    immutable_type,
    from_py_object
)]
#[derive(Clone, Debug)]
pub struct StorageBuffer {
    pub data: Bytes,
}

#[cfg(feature = "pyo3")]
#[pymethods]
impl StorageBuffer {
    pub fn __len__(&self) -> usize {
        self.data.len()
    }

    pub fn to_bytes<'py>(&self, py: Python<'py>) -> Bound<'py, PyBytes> {
        PyBytes::new(py, &self.data)
    }

    unsafe fn __getbuffer__(
        slf: Bound<'_, Self>,
        view: *mut pyo3::ffi::Py_buffer,
        flags: std::os::raw::c_int,
    ) -> PyResult<()> {
        if view.is_null() {
            return Err(PyBufferError::new_err("null Py_buffer pointer"));
        }
        let py = slf.py();
        let slice = &slf.get().data[..];
        let ptr = if slice.is_empty() {
            std::ptr::NonNull::<u8>::dangling().as_ptr()
        } else {
            slice.as_ptr()
        };
        // SAFETY: `view` was verified non-null, `slf.as_ptr()` is a valid borrowed object
        // reference whose refcount `PyBuffer_FillInfo` increments once, and `ptr` remains
        // immutable and valid for `slice.len()` bytes for the lifetime of `slf`.
        let ret = unsafe {
            pyo3::ffi::PyBuffer_FillInfo(
                view,
                slf.as_ptr(),
                ptr as *mut std::os::raw::c_void,
                slice.len() as isize,
                1,
                flags,
            )
        };
        if ret == -1 {
            return Err(PyErr::fetch(py));
        }
        Ok(())
    }

    unsafe fn __releasebuffer__(&self, _view: *mut pyo3::ffi::Py_buffer) {}
}

#[cfg(feature = "pyo3")]
const STORAGE_COMPLETION_DRAINER_ATTR: &str = "_vertebra_storage_drainer";

#[cfg(feature = "pyo3")]
fn spawn_rust_task<F, T, M>(py: Python<'_>, fut: F, map_fn: M) -> PyResult<TaskAwaitable>
where
    F: Future<Output = Result<T, StorageError>> + Send + 'static,
    T: Send + 'static,
    M: FnOnce(Python<'_>, T) -> PyResult<Py<PyAny>> + Send + 'static,
{
    spawn_rust_task_with_attr(
        py,
        fut,
        map_fn,
        |_, err| to_py_err(err),
        STORAGE_COMPLETION_DRAINER_ATTR,
    )
}

/// Payload size above which in-memory SHA-256 verification detaches from Python.
#[cfg(feature = "pyo3")]
const MEMORY_SHA256_DETACH_BYTES: usize = 64 * 1024;

#[cfg(feature = "pyo3")]
fn ready_result<T: IntoAsyncPy>(
    py: Python<'_>,
    result: Result<T, StorageError>,
) -> PyResult<Py<PyAny>> {
    match result {
        Ok(value) => Ok(ready_ok(py, value.into_async_py(py)?)?.into_any()),
        Err(err) => Ok(ready_err(py, to_py_err(err))?.into_any()),
    }
}

#[cfg(feature = "pyo3")]
fn spawn_async<F, T>(py: Python<'_>, fut: F) -> PyResult<TaskAwaitable>
where
    F: Future<Output = Result<T, StorageError>> + Send + 'static,
    T: IntoAsyncPy,
{
    spawn_rust_task(py, fut, |py, value| value.into_async_py(py))
}

#[cfg(feature = "pyo3")]
#[pyclass(
    name = "ObjectMeta",
    module = "vertebra.storage._native",
    frozen,
    immutable_type,
    from_py_object
)]
#[derive(Clone, Debug)]
pub struct PyObjectMeta {
    #[pyo3(get)]
    pub path: String,
    #[pyo3(get)]
    pub size: u64,
    #[pyo3(get)]
    pub last_modified: String,
    #[pyo3(get)]
    pub etag: Option<String>,
    #[pyo3(get)]
    pub version: Option<String>,
    #[pyo3(get)]
    pub content_type: Option<String>,
    #[pyo3(get)]
    pub attributes: HashMap<String, String>,
    #[pyo3(get)]
    pub sha256: Option<String>,
    #[pyo3(get)]
    pub crc32c: Option<String>,
    #[pyo3(get)]
    pub md5: Option<String>,
}

#[cfg(feature = "pyo3")]
impl From<StoredObjectMeta> for PyObjectMeta {
    fn from(value: StoredObjectMeta) -> Self {
        Self {
            path: value.path,
            size: value.size,
            last_modified: value.last_modified,
            etag: value.etag,
            version: value.version,
            content_type: value.content_type,
            attributes: value.attributes,
            sha256: value.sha256,
            crc32c: value.crc32c,
            md5: value.md5,
        }
    }
}

#[cfg(feature = "pyo3")]
#[pymethods]
impl PyObjectMeta {
    fn __repr__(&self) -> String {
        format!("ObjectMeta(path={:?}, size={})", self.path, self.size)
    }

    /// Return every field in declaration order with a single call.
    #[allow(
        clippy::type_complexity,
        reason = "PyO3 tuple return unpacks all ObjectMeta fields in a single FFI crossing"
    )]
    fn fields<'py>(
        &self,
        py: Python<'py>,
    ) -> PyResult<(
        &str,
        u64,
        &str,
        Option<&str>,
        Option<&str>,
        Option<&str>,
        Bound<'py, PyDict>,
        Option<&str>,
        Option<&str>,
        Option<&str>,
    )> {
        let attributes = PyDict::new(py);
        for (k, v) in &self.attributes {
            attributes.set_item(k, v)?;
        }
        Ok((
            self.path.as_str(),
            self.size,
            self.last_modified.as_str(),
            self.etag.as_deref(),
            self.version.as_deref(),
            self.content_type.as_deref(),
            attributes,
            self.sha256.as_deref(),
            self.crc32c.as_deref(),
            self.md5.as_deref(),
        ))
    }
}

#[cfg(feature = "pyo3")]
struct SyncStreamState {
    stream: Option<BoxStream<'static, Result<Bytes, StorageError>>>,
    pending: Bytes,
    chunk_size: Option<usize>,
}

#[cfg(feature = "pyo3")]
#[pyclass(
    name = "SyncStreamReader",
    module = "vertebra.storage._native",
    frozen,
    immutable_type
)]
pub struct PySyncStreamReader {
    state: Mutex<SyncStreamState>,
}

#[cfg(feature = "pyo3")]
#[pymethods]
impl PySyncStreamReader {
    fn __iter__(slf: PyRef<'_, Self>) -> PyRef<'_, Self> {
        slf
    }

    fn __next__(&self, py: Python<'_>) -> PyResult<StorageBuffer> {
        match self.next_chunk(py)? {
            Some(buf) => Ok(buf),
            None => Err(PyStopIteration::new_err(())),
        }
    }

    fn next_chunk(&self, py: Python<'_>) -> PyResult<Option<StorageBuffer>> {
        let next = py
            .detach(|| {
                let mut guard = self.state.lock().unwrap_or_else(|e| e.into_inner());
                let state = &mut *guard;
                block_on_storage(pull_next_from_stream(
                    &mut state.stream,
                    &mut state.pending,
                    state.chunk_size,
                ))
            })
            .map_err(to_py_err)?;
        Ok(next.map(|data| StorageBuffer { data }))
    }

    fn close(&self, py: Python<'_>) {
        py.detach(|| {
            let mut guard = self.state.lock().unwrap_or_else(|e| e.into_inner());
            guard.stream = None;
            guard.pending = Bytes::new();
        });
    }
}

#[cfg(feature = "pyo3")]
enum AsyncStreamInit {
    Pending {
        engine: ObjectStoreEngine,
        path: String,
        expected_sha256: Option<String>,
    },
    Open(Option<BoxStream<'static, Result<Bytes, StorageError>>>),
}

#[cfg(feature = "pyo3")]
struct AsyncStreamState {
    init: AsyncStreamInit,
    pending: Bytes,
    chunk_size: Option<usize>,
}

#[cfg(feature = "pyo3")]
impl AsyncStreamState {
    fn clear(&mut self) {
        self.init = AsyncStreamInit::Open(None);
        self.pending = Bytes::new();
    }

    async fn next_bytes(&mut self) -> Result<Option<Bytes>, StorageError> {
        if matches!(self.init, AsyncStreamInit::Pending { .. })
            && let AsyncStreamInit::Pending {
                engine,
                path,
                expected_sha256,
            } = std::mem::replace(&mut self.init, AsyncStreamInit::Open(None))
        {
            let stream = open_stream(&engine, &path, expected_sha256.as_deref()).await?;
            self.init = AsyncStreamInit::Open(Some(stream));
        }
        let AsyncStreamInit::Open(ref mut stream_opt) = self.init else {
            return Ok(None);
        };
        pull_next_from_stream(stream_opt, &mut self.pending, self.chunk_size).await
    }
}

#[cfg(feature = "pyo3")]
#[pyclass(
    name = "AsyncStreamReader",
    module = "vertebra.storage._native",
    frozen,
    immutable_type
)]
pub struct PyAsyncStreamReader {
    state: Arc<tokio::sync::Mutex<AsyncStreamState>>,
}

#[cfg(feature = "pyo3")]
impl PyAsyncStreamReader {
    fn spawn_next(
        &self,
        py: Python<'_>,
        on_eof: fn(Python<'_>) -> PyResult<Py<PyAny>>,
    ) -> PyResult<TaskAwaitable> {
        let state = Arc::clone(&self.state);
        spawn_rust_task(
            py,
            async move { state.lock().await.next_bytes().await },
            move |py, next| match next {
                Some(data) => StorageBuffer { data }.into_async_py(py),
                None => on_eof(py),
            },
        )
    }
}

#[cfg(feature = "pyo3")]
#[pymethods]
impl PyAsyncStreamReader {
    fn __aiter__(slf: PyRef<'_, Self>) -> PyRef<'_, Self> {
        slf
    }

    fn __anext__(&self, py: Python<'_>) -> PyResult<TaskAwaitable> {
        self.spawn_next(py, |_| Err(PyStopAsyncIteration::new_err(())))
    }

    fn next_chunk(&self, py: Python<'_>) -> PyResult<TaskAwaitable> {
        self.spawn_next(py, |py| Ok(py.None()))
    }

    fn aclose(&self, py: Python<'_>) -> PyResult<TaskAwaitable> {
        let state = Arc::clone(&self.state);
        spawn_async(py, async move {
            state.lock().await.clear();
            Ok(())
        })
    }

    fn close(&self, py: Python<'_>) {
        let state = Arc::clone(&self.state);
        py.detach(move || {
            if let Ok(mut guard) = state.try_lock() {
                guard.clear();
            } else {
                drop(runtime_handle().spawn(async move {
                    state.lock().await.clear();
                }));
            }
        });
    }
}

#[cfg(feature = "pyo3")]
#[pyclass(
    name = "SyncMultipartUpload",
    module = "vertebra.storage._native",
    frozen,
    immutable_type
)]
pub struct PySyncMultipartUpload {
    session: Mutex<MultipartUploadSession>,
}

#[cfg(feature = "pyo3")]
#[pymethods]
impl PySyncMultipartUpload {
    fn write_part(&self, py: Python<'_>, data: &Bound<'_, PyAny>) -> PyResult<()> {
        let chunk = extract_buffer_bytes(py, data)?;
        py.detach(|| {
            let mut guard = self.session.lock().unwrap_or_else(|e| e.into_inner());
            block_on_storage(guard.write_chunk(chunk))
        })
        .map_err(to_py_err)
    }

    fn complete(&self, py: Python<'_>) -> PyResult<PyObjectMeta> {
        let meta = py
            .detach(|| {
                let mut guard = self.session.lock().unwrap_or_else(|e| e.into_inner());
                block_on_storage(guard.complete_with_meta())
            })
            .map_err(to_py_err)?;
        Ok(PyObjectMeta::from(meta))
    }

    fn abort(&self, py: Python<'_>) -> PyResult<()> {
        py.detach(|| {
            let mut guard = self.session.lock().unwrap_or_else(|e| e.into_inner());
            block_on_storage(guard.abort())
        })
        .map_err(to_py_err)
    }
}

#[cfg(feature = "pyo3")]
#[pyclass(
    name = "AsyncMultipartUpload",
    module = "vertebra.storage._native",
    frozen,
    immutable_type
)]
pub struct PyAsyncMultipartUpload {
    session: Arc<tokio::sync::Mutex<MultipartUploadSession>>,
}

#[cfg(feature = "pyo3")]
#[pymethods]
impl PyAsyncMultipartUpload {
    fn write_part(&self, py: Python<'_>, data: &Bound<'_, PyAny>) -> PyResult<TaskAwaitable> {
        let chunk = extract_buffer_bytes(py, data)?;
        let session = Arc::clone(&self.session);
        spawn_async(
            py,
            async move { session.lock().await.write_chunk(chunk).await },
        )
    }

    fn complete(&self, py: Python<'_>) -> PyResult<TaskAwaitable> {
        let session = Arc::clone(&self.session);
        spawn_async(py, async move {
            session.lock().await.complete_with_meta().await
        })
    }

    fn abort(&self, py: Python<'_>) -> PyResult<TaskAwaitable> {
        let session = Arc::clone(&self.session);
        spawn_async(py, async move { session.lock().await.abort().await })
    }
}

#[cfg(feature = "pyo3")]
#[pyclass(
    name = "SyncObjectStore",
    module = "vertebra.storage._native",
    frozen,
    immutable_type,
    weakref
)]
pub struct PySyncObjectStore {
    engine: ObjectStoreEngine,
}

#[cfg(feature = "pyo3")]
#[pymethods]
impl PySyncObjectStore {
    #[new]
    #[pyo3(signature = (url, options=None, token_cache_capsule=None))]
    fn new(
        py: Python<'_>,
        url: &str,
        options: Option<HashMap<String, String>>,
        token_cache_capsule: Option<&Bound<'_, PyAny>>,
    ) -> PyResult<Self> {
        Ok(Self {
            engine: build_store_engine(py, url, options, token_cache_capsule)?,
        })
    }

    #[getter]
    fn scheme(&self) -> &str {
        self.engine.scheme()
    }

    #[getter]
    fn supports_atomic_rename(&self) -> bool {
        self.engine.supports_atomic_rename()
    }

    fn to_async(&self) -> PyAsyncObjectStore {
        PyAsyncObjectStore {
            engine: self.engine.clone(),
        }
    }

    #[pyo3(signature = (path, data, *, content_type=None, attributes=None, if_not_exists=false, if_match=None, if_none_match=None, checksum=false, expected_sha256=None, expected_crc32c=None, expected_md5=None, kms_key_name=None))]
    fn put(
        &self,
        py: Python<'_>,
        path: &str,
        data: &Bound<'_, PyAny>,
        content_type: Option<String>,
        attributes: Option<HashMap<String, String>>,
        if_not_exists: bool,
        if_match: Option<String>,
        if_none_match: Option<String>,
        checksum: bool,
        expected_sha256: Option<String>,
        expected_crc32c: Option<String>,
        expected_md5: Option<String>,
        kms_key_name: Option<String>,
    ) -> PyResult<PyObjectMeta> {
        let payload = extract_buffer_bytes(py, data)?;
        if self.engine.is_memory()
            && !if_not_exists
            && if_match.is_none()
            && if_none_match.is_none()
            && content_type.is_none()
            && attributes.as_ref().is_none_or(HashMap::is_empty)
            && !checksum
            && expected_sha256.is_none()
            && expected_crc32c.is_none()
            && expected_md5.is_none()
            && kms_key_name.is_none()
        {
            return self
                .engine
                .try_put_memory_sync(path, payload)
                .expect("memory backend always handles a default put")
                .map(PyObjectMeta::from)
                .map_err(to_py_err);
        }
        let opts = build_put_opts(
            content_type,
            attributes,
            if_not_exists,
            if_match,
            if_none_match,
            checksum,
            expected_sha256,
            expected_crc32c,
            expected_md5,
            kms_key_name,
        );
        run_sync(py, self.engine.put_opts(path, payload, opts)).map(PyObjectMeta::from)
    }

    #[pyo3(signature = (path, file_path, *, checksum=false, expected_sha256=None, expected_crc32c=None, expected_md5=None, kms_key_name=None))]
    fn put_file(
        &self,
        py: Python<'_>,
        path: &str,
        file_path: &str,
        checksum: bool,
        expected_sha256: Option<String>,
        expected_crc32c: Option<String>,
        expected_md5: Option<String>,
        kms_key_name: Option<String>,
    ) -> PyResult<PyObjectMeta> {
        let opts = build_put_file_opts(
            checksum,
            expected_sha256,
            expected_crc32c,
            expected_md5,
            kms_key_name,
        );
        run_sync(py, self.engine.put_file_opts(path, file_path, opts)).map(PyObjectMeta::from)
    }

    #[pyo3(signature = (path, file_path, *, expected_sha256=None))]
    fn get_file(
        &self,
        py: Python<'_>,
        path: &str,
        file_path: &str,
        expected_sha256: Option<String>,
    ) -> PyResult<PyObjectMeta> {
        run_sync(
            py,
            fetch_file(&self.engine, path, file_path, expected_sha256.as_deref()),
        )
        .map(PyObjectMeta::from)
    }

    #[pyo3(signature = (pairs, *, concurrency=16))]
    fn get_files(
        &self,
        py: Python<'_>,
        pairs: Vec<(String, String)>,
        concurrency: i64,
    ) -> PyResult<Vec<PyObjectMeta>> {
        let concurrency = validate_positive_i64("concurrency", concurrency)?;
        run_sync(py, self.engine.get_files(pairs, concurrency)).map(metas_into_py)
    }

    #[pyo3(signature = (pairs, *, concurrency=16))]
    fn put_files(
        &self,
        py: Python<'_>,
        pairs: Vec<(String, String)>,
        concurrency: i64,
    ) -> PyResult<Vec<PyObjectMeta>> {
        let concurrency = validate_positive_i64("concurrency", concurrency)?;
        run_sync(py, self.engine.put_files(pairs, concurrency)).map(metas_into_py)
    }

    #[pyo3(signature = (sources, dst, *, content_type=None))]
    fn compose(
        &self,
        py: Python<'_>,
        sources: Vec<String>,
        dst: &str,
        content_type: Option<String>,
    ) -> PyResult<PyObjectMeta> {
        run_sync(py, self.engine.compose(sources, dst, content_type)).map(PyObjectMeta::from)
    }

    #[pyo3(signature = (path, *, content_type=None, attributes=None, if_not_exists=false, if_match=None, if_none_match=None, checksum=false, expected_sha256=None, expected_crc32c=None, expected_md5=None, kms_key_name=None))]
    fn create_multipart(
        &self,
        py: Python<'_>,
        path: &str,
        content_type: Option<String>,
        attributes: Option<HashMap<String, String>>,
        if_not_exists: bool,
        if_match: Option<String>,
        if_none_match: Option<String>,
        checksum: bool,
        expected_sha256: Option<String>,
        expected_crc32c: Option<String>,
        expected_md5: Option<String>,
        kms_key_name: Option<String>,
    ) -> PyResult<PySyncMultipartUpload> {
        let opts = build_put_opts(
            content_type,
            attributes,
            if_not_exists,
            if_match,
            if_none_match,
            checksum,
            expected_sha256,
            expected_crc32c,
            expected_md5,
            kms_key_name,
        );
        let session = run_sync(py, self.engine.create_multipart(path, opts))?;
        Ok(PySyncMultipartUpload {
            session: Mutex::new(session),
        })
    }

    fn put_multipart(
        &self,
        py: Python<'_>,
        path: &str,
        parts: Vec<Bound<'_, PyAny>>,
    ) -> PyResult<PyObjectMeta> {
        let chunks = extract_buffer_parts(py, &parts)?;
        run_sync(py, self.engine.put_multipart(path, chunks)).map(PyObjectMeta::from)
    }

    #[pyo3(signature = (path, *, expected_sha256=None))]
    fn get<'py>(
        &self,
        py: Python<'py>,
        path: &str,
        expected_sha256: Option<String>,
    ) -> PyResult<Bound<'py, PyBytes>> {
        if expected_sha256.is_none()
            && let Some(result) = self.engine.try_get_memory_sync(path)
        {
            return Ok(PyBytes::new(py, &result.map_err(to_py_err)?));
        }
        let data = py
            .detach(|| {
                if expected_sha256.is_none()
                    && let Some(result) = self.engine.try_get_local_sync(path)
                {
                    return result;
                }
                block_on_storage(fetch_bytes(&self.engine, path, expected_sha256.as_deref()))
            })
            .map_err(to_py_err)?;
        Ok(PyBytes::new(py, &data))
    }

    fn get_buffer(&self, py: Python<'_>, path: &str) -> PyResult<StorageBuffer> {
        if let Some(result) = self.engine.try_get_memory_sync(path) {
            return result.map(|data| StorageBuffer { data }).map_err(to_py_err);
        }
        let data = py
            .detach(|| {
                if let Some(result) = self.engine.try_get_local_sync(path) {
                    return result;
                }
                block_on_storage(self.engine.get(path))
            })
            .map_err(to_py_err)?;
        Ok(StorageBuffer { data })
    }

    #[pyo3(signature = (path, *, chunk_size=None, expected_sha256=None))]
    fn get_stream(
        &self,
        py: Python<'_>,
        path: &str,
        chunk_size: Option<usize>,
        expected_sha256: Option<String>,
    ) -> PyResult<PySyncStreamReader> {
        let chunk_size = validate_chunk_size(chunk_size)?;
        let stream = run_sync(
            py,
            open_stream(&self.engine, path, expected_sha256.as_deref()),
        )?;
        Ok(PySyncStreamReader {
            state: Mutex::new(SyncStreamState {
                stream: Some(stream),
                pending: Bytes::new(),
                chunk_size,
            }),
        })
    }

    #[pyo3(signature = (path, offset, length, *, expected_sha256=None))]
    fn get_range<'py>(
        &self,
        py: Python<'py>,
        path: &str,
        offset: u64,
        length: u64,
        expected_sha256: Option<String>,
    ) -> PyResult<Bound<'py, PyBytes>> {
        if let Some(ref expected) = expected_sha256 {
            validate_expected_hex("expected_sha256", expected, 64).map_err(to_py_err)?;
        }
        if expected_sha256.is_none()
            && let Some(res) = self.engine.try_get_range_memory_sync(path, offset, length)
        {
            return Ok(PyBytes::new(py, &res.map_err(to_py_err)?));
        }
        let data = py
            .detach(|| {
                if expected_sha256.is_none()
                    && let Some(res) = self.engine.try_get_range_local_sync(path, offset, length)
                {
                    return res;
                }
                block_on_storage(fetch_range(
                    &self.engine,
                    path,
                    offset,
                    length,
                    expected_sha256.as_deref(),
                ))
            })
            .map_err(to_py_err)?;
        Ok(PyBytes::new(py, &data))
    }

    fn head(&self, py: Python<'_>, path: &str) -> PyResult<PyObjectMeta> {
        if let Some(result) = self.engine.try_head_memory_sync(path) {
            return result.map(PyObjectMeta::from).map_err(to_py_err);
        }
        run_sync(py, self.engine.head(path)).map(PyObjectMeta::from)
    }

    fn exists(&self, py: Python<'_>, path: &str) -> PyResult<bool> {
        if let Some(result) = self.engine.try_exists_memory_sync(path) {
            return result.map_err(to_py_err);
        }
        run_sync(py, self.engine.exists(path))
    }

    fn delete(&self, py: Python<'_>, path: &str) -> PyResult<()> {
        if let Some(result) = self.engine.try_delete_memory_sync(path) {
            return result.map_err(to_py_err);
        }
        run_sync(py, self.engine.delete(path))
    }

    #[pyo3(signature = (paths, *, batch_size=1000))]
    fn delete_many(&self, py: Python<'_>, paths: Vec<String>, batch_size: i64) -> PyResult<usize> {
        let batch_size = validate_positive_i64("batch_size", batch_size)?;
        if paths.is_empty() {
            return Ok(0);
        }
        run_sync(py, self.engine.delete_many(paths, batch_size))
    }

    #[pyo3(signature = (prefix, *, batch_size=1000))]
    fn delete_prefix(&self, py: Python<'_>, prefix: &str, batch_size: i64) -> PyResult<usize> {
        let batch_size = validate_positive_i64("batch_size", batch_size)?;
        run_sync(py, self.engine.delete_prefix(prefix, batch_size))
    }

    #[pyo3(signature = (src, dst, *, if_not_exists=false))]
    fn copy(&self, py: Python<'_>, src: &str, dst: &str, if_not_exists: bool) -> PyResult<()> {
        run_sync(py, self.engine.copy(src, dst, if_not_exists))
    }

    #[pyo3(signature = (src, dst, *, if_not_exists=false, atomic_only=false))]
    fn rename(
        &self,
        py: Python<'_>,
        src: &str,
        dst: &str,
        if_not_exists: bool,
        atomic_only: bool,
    ) -> PyResult<()> {
        run_sync(
            py,
            self.engine
                .rename_with_options(src, dst, if_not_exists, atomic_only),
        )
    }

    #[pyo3(signature = (prefix=None))]
    fn list(&self, py: Python<'_>, prefix: Option<&str>) -> PyResult<Vec<PyObjectMeta>> {
        if let Some(result) = self.engine.try_list_memory_sync(prefix) {
            return result.map(metas_into_py).map_err(to_py_err);
        }
        run_sync(py, self.engine.list(prefix)).map(metas_into_py)
    }

    #[pyo3(signature = (prefix=None, offset=None, limit=1000))]
    fn list_page(
        &self,
        py: Python<'_>,
        prefix: Option<&str>,
        offset: Option<&str>,
        limit: usize,
    ) -> PyResult<(Vec<PyObjectMeta>, Option<String>)> {
        let limit = validate_limit(limit)?;
        let (items, cursor) = run_sync(py, self.engine.list_page(prefix, offset, limit))?;
        Ok((metas_into_py(items), cursor))
    }

    #[pyo3(signature = (prefix=None))]
    fn list_with_delimiter(
        &self,
        py: Python<'_>,
        prefix: Option<&str>,
    ) -> PyResult<(Vec<PyObjectMeta>, Vec<String>)> {
        let (items, prefixes) = run_sync(py, self.engine.list_with_delimiter(prefix))?;
        Ok((metas_into_py(items), prefixes))
    }

    #[pyo3(signature = (method, blob_path, expires_in_secs=3600, timestamp=None))]
    fn sign_azure_user_delegation_sas(
        &self,
        py: Python<'_>,
        method: &str,
        blob_path: &str,
        expires_in_secs: u64,
        timestamp: Option<i64>,
    ) -> PyResult<String> {
        let now_unix = timestamp.unwrap_or_else(|| chrono::Utc::now().timestamp());
        run_sync(
            py,
            self.engine.sign_azure_user_delegation_sas(
                method,
                blob_path,
                expires_in_secs,
                now_unix,
            ),
        )
    }

    #[pyo3(signature = (object_path, *, access_type="ObjectRead", expires_in_secs=3600, timestamp=None, name=None))]
    fn create_oci_par(
        &self,
        py: Python<'_>,
        object_path: &str,
        access_type: &str,
        expires_in_secs: u64,
        timestamp: Option<i64>,
        name: Option<&str>,
    ) -> PyResult<PyOciParTuple> {
        let parsed_access = OciParAccessType::parse(access_type).map_err(to_py_err)?;
        let now_unix = timestamp.unwrap_or_else(|| chrono::Utc::now().timestamp());
        run_sync(
            py,
            self.engine
                .create_oci_par(object_path, parsed_access, expires_in_secs, now_unix, name),
        )
        .map(oci_par_to_tuple)
    }
}

#[cfg(feature = "pyo3")]
#[pyclass(
    name = "AsyncObjectStore",
    module = "vertebra.storage._native",
    frozen,
    immutable_type,
    weakref
)]
pub struct PyAsyncObjectStore {
    engine: ObjectStoreEngine,
}

#[cfg(feature = "pyo3")]
impl PyAsyncObjectStore {
    fn spawn<F, Fut, T>(&self, py: Python<'_>, op: F) -> PyResult<TaskAwaitable>
    where
        F: FnOnce(ObjectStoreEngine) -> Fut,
        Fut: Future<Output = Result<T, StorageError>> + Send + 'static,
        T: IntoAsyncPy,
    {
        spawn_async(py, op(self.engine.clone()))
    }

    fn verify_memory_bytes(
        py: Python<'_>,
        path: &str,
        bytes: Bytes,
        expected_sha256: &str,
    ) -> PyResult<Py<PyAny>> {
        let verified = if bytes.len() >= MEMORY_SHA256_DETACH_BYTES {
            py.detach(|| ObjectStoreEngine::verify_sha256(path, bytes, expected_sha256))
        } else {
            ObjectStoreEngine::verify_sha256(path, bytes, expected_sha256)
        };
        ready_result(py, verified)
    }
}

#[cfg(feature = "pyo3")]
#[pymethods]
impl PyAsyncObjectStore {
    #[new]
    #[pyo3(signature = (url, options=None, token_cache_capsule=None))]
    fn new(
        py: Python<'_>,
        url: &str,
        options: Option<HashMap<String, String>>,
        token_cache_capsule: Option<&Bound<'_, PyAny>>,
    ) -> PyResult<Self> {
        Ok(Self {
            engine: build_store_engine(py, url, options, token_cache_capsule)?,
        })
    }

    #[getter]
    fn scheme(&self) -> &str {
        self.engine.scheme()
    }

    #[getter]
    fn supports_atomic_rename(&self) -> bool {
        self.engine.supports_atomic_rename()
    }

    fn to_sync(&self) -> PySyncObjectStore {
        PySyncObjectStore {
            engine: self.engine.clone(),
        }
    }

    #[pyo3(signature = (path, data, *, content_type=None, attributes=None, if_not_exists=false, if_match=None, if_none_match=None, checksum=false, expected_sha256=None, expected_crc32c=None, expected_md5=None, kms_key_name=None))]
    fn put(
        &self,
        py: Python<'_>,
        path: String,
        data: &Bound<'_, PyAny>,
        content_type: Option<String>,
        attributes: Option<HashMap<String, String>>,
        if_not_exists: bool,
        if_match: Option<String>,
        if_none_match: Option<String>,
        checksum: bool,
        expected_sha256: Option<String>,
        expected_crc32c: Option<String>,
        expected_md5: Option<String>,
        kms_key_name: Option<String>,
    ) -> PyResult<TaskAwaitable> {
        let payload = extract_buffer_bytes(py, data)?;
        let opts = build_put_opts(
            content_type,
            attributes,
            if_not_exists,
            if_match,
            if_none_match,
            checksum,
            expected_sha256,
            expected_crc32c,
            expected_md5,
            kms_key_name,
        );
        self.spawn(
            py,
            |e| async move { e.put_opts(&path, payload, opts).await },
        )
    }

    #[pyo3(signature = (path, file_path, *, checksum=false, expected_sha256=None, expected_crc32c=None, expected_md5=None, kms_key_name=None))]
    fn put_file(
        &self,
        py: Python<'_>,
        path: String,
        file_path: String,
        checksum: bool,
        expected_sha256: Option<String>,
        expected_crc32c: Option<String>,
        expected_md5: Option<String>,
        kms_key_name: Option<String>,
    ) -> PyResult<TaskAwaitable> {
        let opts = build_put_file_opts(
            checksum,
            expected_sha256,
            expected_crc32c,
            expected_md5,
            kms_key_name,
        );
        self.spawn(py, |e| async move {
            e.put_file_opts(&path, &file_path, opts).await
        })
    }

    #[pyo3(signature = (path, file_path, *, expected_sha256=None))]
    fn get_file(
        &self,
        py: Python<'_>,
        path: String,
        file_path: String,
        expected_sha256: Option<String>,
    ) -> PyResult<TaskAwaitable> {
        self.spawn(py, |e| async move {
            fetch_file(&e, &path, &file_path, expected_sha256.as_deref()).await
        })
    }

    #[pyo3(signature = (pairs, *, concurrency=16))]
    fn get_files(
        &self,
        py: Python<'_>,
        pairs: Vec<(String, String)>,
        concurrency: i64,
    ) -> PyResult<TaskAwaitable> {
        let concurrency = validate_positive_i64("concurrency", concurrency)?;
        self.spawn(py, |e| async move { e.get_files(pairs, concurrency).await })
    }

    #[pyo3(signature = (pairs, *, concurrency=16))]
    fn put_files(
        &self,
        py: Python<'_>,
        pairs: Vec<(String, String)>,
        concurrency: i64,
    ) -> PyResult<TaskAwaitable> {
        let concurrency = validate_positive_i64("concurrency", concurrency)?;
        self.spawn(py, |e| async move { e.put_files(pairs, concurrency).await })
    }

    #[pyo3(signature = (sources, dst, *, content_type=None))]
    fn compose(
        &self,
        py: Python<'_>,
        sources: Vec<String>,
        dst: String,
        content_type: Option<String>,
    ) -> PyResult<TaskAwaitable> {
        self.spawn(py, |e| async move {
            e.compose(sources, &dst, content_type).await
        })
    }

    #[pyo3(signature = (path, *, content_type=None, attributes=None, if_not_exists=false, if_match=None, if_none_match=None, checksum=false, expected_sha256=None, expected_crc32c=None, expected_md5=None, kms_key_name=None))]
    fn create_multipart(
        &self,
        py: Python<'_>,
        path: String,
        content_type: Option<String>,
        attributes: Option<HashMap<String, String>>,
        if_not_exists: bool,
        if_match: Option<String>,
        if_none_match: Option<String>,
        checksum: bool,
        expected_sha256: Option<String>,
        expected_crc32c: Option<String>,
        expected_md5: Option<String>,
        kms_key_name: Option<String>,
    ) -> PyResult<TaskAwaitable> {
        let opts = build_put_opts(
            content_type,
            attributes,
            if_not_exists,
            if_match,
            if_none_match,
            checksum,
            expected_sha256,
            expected_crc32c,
            expected_md5,
            kms_key_name,
        );
        self.spawn(py, |e| async move { e.create_multipart(&path, opts).await })
    }

    fn put_multipart(
        &self,
        py: Python<'_>,
        path: String,
        parts: Vec<Bound<'_, PyAny>>,
    ) -> PyResult<TaskAwaitable> {
        let chunks = extract_buffer_parts(py, &parts)?;
        self.spawn(py, |e| async move { e.put_multipart(&path, chunks).await })
    }

    #[pyo3(signature = (path, *, expected_sha256=None))]
    fn get(
        &self,
        py: Python<'_>,
        path: &str,
        expected_sha256: Option<&str>,
    ) -> PyResult<Py<PyAny>> {
        if let Some(expected) = expected_sha256
            && self.engine.is_memory()
        {
            if let Err(err) = ObjectStoreEngine::validate_path(path)
                .and_then(|()| validate_expected_hex("expected_sha256", expected, 64))
            {
                return Ok(ready_err(py, to_py_err(err))?.into_any());
            }
            let result = self
                .engine
                .try_get_memory_sync(path)
                .expect("memory-backed store handles sync get");
            return match result {
                Ok(bytes) => Self::verify_memory_bytes(py, path, bytes, expected),
                Err(err) => Ok(ready_err(py, to_py_err(err))?.into_any()),
            };
        }
        if let Some(result) = self.engine.try_get_memory_sync(path) {
            return ready_result(py, result);
        }
        let path = path.to_owned();
        let expected_sha256 = expected_sha256.map(str::to_owned);
        let awaitable = self.spawn(py, |e| async move {
            fetch_bytes(&e, &path, expected_sha256.as_deref()).await
        })?;
        Ok(Py::new(py, awaitable)?.into_any())
    }

    fn get_buffer(&self, py: Python<'_>, path: &str) -> PyResult<Py<PyAny>> {
        if let Some(result) = self.engine.try_get_memory_sync(path) {
            return ready_result(py, result.map(|data| StorageBuffer { data }));
        }
        let path = path.to_owned();
        let awaitable = self.spawn(py, |e| async move {
            Ok(StorageBuffer {
                data: e.get(&path).await?,
            })
        })?;
        Ok(Py::new(py, awaitable)?.into_any())
    }

    #[pyo3(signature = (path, *, chunk_size=None, expected_sha256=None))]
    fn get_stream(
        &self,
        path: String,
        chunk_size: Option<usize>,
        expected_sha256: Option<String>,
    ) -> PyResult<PyAsyncStreamReader> {
        let chunk_size = validate_chunk_size(chunk_size)?;
        if let Some(ref expected) = expected_sha256 {
            validate_expected_hex("expected_sha256", expected, 64).map_err(to_py_err)?;
        }
        Ok(PyAsyncStreamReader {
            state: Arc::new(tokio::sync::Mutex::new(AsyncStreamState {
                init: AsyncStreamInit::Pending {
                    engine: self.engine.clone(),
                    path,
                    expected_sha256,
                },
                pending: Bytes::new(),
                chunk_size,
            })),
        })
    }

    #[pyo3(signature = (path, offset, length, *, expected_sha256=None))]
    fn get_range(
        &self,
        py: Python<'_>,
        path: &str,
        offset: u64,
        length: u64,
        expected_sha256: Option<&str>,
    ) -> PyResult<Py<PyAny>> {
        if let Some(expected) = expected_sha256 {
            validate_expected_hex("expected_sha256", expected, 64).map_err(to_py_err)?;
        }
        if let Some(expected) = expected_sha256
            && self.engine.is_memory()
        {
            if let Err(err) = ObjectStoreEngine::validate_path(path) {
                return Ok(ready_err(py, to_py_err(err))?.into_any());
            }
            let result = self
                .engine
                .try_get_range_memory_sync(path, offset, length)
                .expect("memory-backed store handles sync get_range");
            return match result {
                Ok(bytes) => Self::verify_memory_bytes(py, path, bytes, expected),
                Err(err) => Ok(ready_err(py, to_py_err(err))?.into_any()),
            };
        }
        if let Some(result) = self.engine.try_get_range_memory_sync(path, offset, length) {
            return ready_result(py, result);
        }
        let path = path.to_owned();
        let expected_sha256 = expected_sha256.map(str::to_owned);
        let awaitable = self.spawn(py, |e| async move {
            fetch_range(&e, &path, offset, length, expected_sha256.as_deref()).await
        })?;
        Ok(Py::new(py, awaitable)?.into_any())
    }

    fn head(&self, py: Python<'_>, path: &str) -> PyResult<Py<PyAny>> {
        if let Some(result) = self.engine.try_head_memory_sync(path) {
            return ready_result(py, result);
        }
        let path = path.to_owned();
        let awaitable = self.spawn(py, |e| async move { e.head(&path).await })?;
        Ok(Py::new(py, awaitable)?.into_any())
    }

    fn exists(&self, py: Python<'_>, path: &str) -> PyResult<Py<PyAny>> {
        if let Some(result) = self.engine.try_exists_memory_sync(path) {
            return ready_result(py, result);
        }
        let path = path.to_owned();
        let awaitable = self.spawn(py, |e| async move { e.exists(&path).await })?;
        Ok(Py::new(py, awaitable)?.into_any())
    }

    fn delete(&self, py: Python<'_>, path: String) -> PyResult<TaskAwaitable> {
        self.spawn(py, |e| async move { e.delete(&path).await })
    }

    #[pyo3(signature = (paths, *, batch_size=1000))]
    fn delete_many(
        &self,
        py: Python<'_>,
        paths: Vec<String>,
        batch_size: i64,
    ) -> PyResult<Py<PyAny>> {
        let batch_size = validate_positive_i64("batch_size", batch_size)?;
        if paths.is_empty() {
            return Ok(ready_ok(py, 0usize.into_py_any(py)?)?.into_any());
        }
        let awaitable = self.spawn(
            py,
            |e| async move { e.delete_many(paths, batch_size).await },
        )?;
        Ok(Py::new(py, awaitable)?.into_any())
    }

    #[pyo3(signature = (prefix, *, batch_size=1000))]
    fn delete_prefix(
        &self,
        py: Python<'_>,
        prefix: String,
        batch_size: i64,
    ) -> PyResult<TaskAwaitable> {
        let batch_size = validate_positive_i64("batch_size", batch_size)?;
        self.spawn(
            py,
            |e| async move { e.delete_prefix(&prefix, batch_size).await },
        )
    }

    #[pyo3(signature = (src, dst, *, if_not_exists=false))]
    fn copy(
        &self,
        py: Python<'_>,
        src: String,
        dst: String,
        if_not_exists: bool,
    ) -> PyResult<TaskAwaitable> {
        self.spawn(
            py,
            |e| async move { e.copy(&src, &dst, if_not_exists).await },
        )
    }

    #[pyo3(signature = (src, dst, *, if_not_exists=false, atomic_only=false))]
    fn rename(
        &self,
        py: Python<'_>,
        src: String,
        dst: String,
        if_not_exists: bool,
        atomic_only: bool,
    ) -> PyResult<TaskAwaitable> {
        self.spawn(py, |e| async move {
            e.rename_with_options(&src, &dst, if_not_exists, atomic_only)
                .await
        })
    }

    #[pyo3(signature = (prefix=None))]
    fn list(&self, py: Python<'_>, prefix: Option<String>) -> PyResult<TaskAwaitable> {
        self.spawn(py, |e| async move { e.list(prefix.as_deref()).await })
    }

    #[pyo3(signature = (prefix=None, offset=None, limit=1000))]
    fn list_page(
        &self,
        py: Python<'_>,
        prefix: Option<String>,
        offset: Option<String>,
        limit: usize,
    ) -> PyResult<TaskAwaitable> {
        let limit = validate_limit(limit)?;
        self.spawn(py, |e| async move {
            e.list_page(prefix.as_deref(), offset.as_deref(), limit)
                .await
        })
    }

    #[pyo3(signature = (prefix=None))]
    fn list_with_delimiter(
        &self,
        py: Python<'_>,
        prefix: Option<String>,
    ) -> PyResult<TaskAwaitable> {
        self.spawn(py, |e| async move {
            e.list_with_delimiter(prefix.as_deref()).await
        })
    }

    #[pyo3(signature = (method, blob_path, expires_in_secs=3600, timestamp=None))]
    fn sign_azure_user_delegation_sas(
        &self,
        py: Python<'_>,
        method: String,
        blob_path: String,
        expires_in_secs: u64,
        timestamp: Option<i64>,
    ) -> PyResult<TaskAwaitable> {
        let now_unix = timestamp.unwrap_or_else(|| chrono::Utc::now().timestamp());
        self.spawn(py, |e| async move {
            e.sign_azure_user_delegation_sas(&method, &blob_path, expires_in_secs, now_unix)
                .await
        })
    }

    #[pyo3(signature = (object_path, *, access_type="ObjectRead", expires_in_secs=3600, timestamp=None, name=None))]
    fn create_oci_par(
        &self,
        py: Python<'_>,
        object_path: String,
        access_type: &str,
        expires_in_secs: u64,
        timestamp: Option<i64>,
        name: Option<String>,
    ) -> PyResult<TaskAwaitable> {
        let parsed_access = OciParAccessType::parse(access_type).map_err(to_py_err)?;
        let now_unix = timestamp.unwrap_or_else(|| chrono::Utc::now().timestamp());
        self.spawn(py, |e| async move {
            e.create_oci_par(
                &object_path,
                parsed_access,
                expires_in_secs,
                now_unix,
                name.as_deref(),
            )
            .await
        })
    }
}

#[cfg(feature = "pyo3")]
#[pyfunction]
#[pyo3(signature = (base_url, secret, method, expires_in_secs=3600, timestamp=None))]
fn sign_hmac_url(
    py: Python<'_>,
    base_url: &str,
    secret: &str,
    method: &str,
    expires_in_secs: u64,
    timestamp: Option<i64>,
) -> PyResult<String> {
    let timestamp = timestamp.unwrap_or_else(|| chrono::Utc::now().timestamp());
    py.detach(|| {
        let signer = HmacSigner::new(secret.as_bytes());
        signer.sign_url(base_url, method, expires_in_secs, timestamp)
    })
    .map_err(PyErr::from)
}

#[cfg(feature = "pyo3")]
#[pyfunction]
fn verify_hmac_url(
    py: Python<'_>,
    signed_url: &str,
    secret: &str,
    method: &str,
    timestamp: i64,
) -> PyResult<bool> {
    py.detach(|| {
        let signer = HmacSigner::new(secret.as_bytes());
        signer.verify_url(signed_url, method, timestamp)
    })
    .map_err(PyErr::from)
}

#[cfg(feature = "pyo3")]
#[pyfunction]
#[pyo3(signature = (bucket, region, access_key_id, secret_access_key, method, object_path, expires_in_secs=3600, timestamp=None, endpoint=None, virtual_hosted_style=false, session_token=None))]
#[allow(
    clippy::too_many_arguments,
    reason = "PyO3 S3 presigning entry point preserves positional compatibility while adding optional session_token"
)]
fn sign_s3_v4_url(
    py: Python<'_>,
    bucket: &str,
    region: &str,
    access_key_id: &str,
    secret_access_key: &str,
    method: &str,
    object_path: &str,
    expires_in_secs: u64,
    timestamp: Option<i64>,
    endpoint: Option<String>,
    virtual_hosted_style: bool,
    session_token: Option<String>,
) -> PyResult<String> {
    let timestamp = timestamp.unwrap_or_else(|| chrono::Utc::now().timestamp());
    py.detach(|| {
        let cfg = S3SignConfig {
            bucket: bucket.to_string(),
            region: region.to_string(),
            access_key_id: access_key_id.to_string(),
            secret_access_key: secret_access_key.to_string(),
            session_token,
            endpoint,
            virtual_hosted_style,
        };
        cfg.sign_v4_url(method, object_path, expires_in_secs, timestamp)
    })
    .map_err(PyErr::from)
}

#[cfg(feature = "pyo3")]
#[pyfunction]
#[pyo3(signature = (bucket, region, access_key_id, secret_access_key, method, signed_url, timestamp, endpoint=None, virtual_hosted_style=false, session_token=None))]
#[allow(
    clippy::too_many_arguments,
    reason = "PyO3 S3 verification entry point preserves positional compatibility while adding optional session_token"
)]
fn verify_s3_v4_url(
    py: Python<'_>,
    bucket: &str,
    region: &str,
    access_key_id: &str,
    secret_access_key: &str,
    method: &str,
    signed_url: &str,
    timestamp: i64,
    endpoint: Option<String>,
    virtual_hosted_style: bool,
    session_token: Option<String>,
) -> PyResult<bool> {
    py.detach(|| {
        let cfg = S3SignConfig {
            bucket: bucket.to_string(),
            region: region.to_string(),
            access_key_id: access_key_id.to_string(),
            secret_access_key: secret_access_key.to_string(),
            session_token,
            endpoint,
            virtual_hosted_style,
        };
        cfg.verify_v4_url(method, signed_url, timestamp)
    })
    .map_err(PyErr::from)
}

#[cfg(feature = "pyo3")]
#[pyfunction]
#[pyo3(signature = (bucket, service_account_email, method, object_path, expires_in_secs=3600, timestamp=None, iam_endpoint="https://iamcredentials.googleapis.com", access_token=None, private_key_pem=None, endpoint=None, token_cache_capsule=None, kms_key_name=None))]
fn sign_gcs_v4_iam_url(
    py: Python<'_>,
    bucket: &str,
    service_account_email: &str,
    method: &str,
    object_path: &str,
    expires_in_secs: u64,
    timestamp: Option<i64>,
    iam_endpoint: &str,
    access_token: Option<String>,
    private_key_pem: Option<String>,
    endpoint: Option<String>,
    token_cache_capsule: Option<&Bound<'_, PyAny>>,
    kms_key_name: Option<String>,
) -> PyResult<String> {
    let token_cache = token_cache_capsule
        .map(extract_token_cache_capsule)
        .transpose()?;
    let timestamp = timestamp.unwrap_or_else(|| chrono::Utc::now().timestamp());
    let cfg = GcsSignConfig {
        bucket: bucket.to_string(),
        service_account_email: service_account_email.to_string(),
        private_key_pem,
        access_token,
        endpoint,
        kms_key_name,
    };
    run_sync(py, async {
        crate::signing::sign_gcs_v4_iam_url(
            &cfg,
            None,
            token_cache.as_ref(),
            method,
            object_path,
            expires_in_secs,
            timestamp,
            iam_endpoint,
        )
        .await
        .map_err(StorageError::from)
    })
}

#[cfg(feature = "pyo3")]
#[pyfunction]
#[pyo3(signature = (tenancy_ocid, user_ocid, fingerprint, private_key_pem, method, url, body=None, content_type=None, timestamp=None))]
fn sign_oci_cavage_headers(
    py: Python<'_>,
    tenancy_ocid: &str,
    user_ocid: &str,
    fingerprint: &str,
    private_key_pem: &str,
    method: &str,
    url: &str,
    body: Option<&[u8]>,
    content_type: Option<&str>,
    timestamp: Option<i64>,
) -> PyResult<HashMap<String, String>> {
    let timestamp = timestamp.unwrap_or_else(|| chrono::Utc::now().timestamp());
    let creds = OciCavageCredentials {
        tenancy_ocid: tenancy_ocid.to_string(),
        user_ocid: user_ocid.to_string(),
        fingerprint: fingerprint.to_string(),
        private_key_pem: private_key_pem.to_string(),
    };
    let signed = py
        .detach(|| sign_oci_cavage_request(&creds, method, url, body, content_type, timestamp))
        .map_err(to_py_err)?;
    let mut headers = HashMap::new();
    headers.insert("Authorization".to_string(), signed.authorization);
    headers.insert("Date".to_string(), signed.date);
    headers.insert("Host".to_string(), signed.host);
    if let Some(sha) = signed.x_content_sha256 {
        headers.insert("x-content-sha256".to_string(), sha);
    }
    if let Some(ct) = signed.content_type {
        headers.insert("content-type".to_string(), ct);
    }
    if let Some(cl) = signed.content_length {
        headers.insert("content-length".to_string(), cl);
    }
    Ok(headers)
}

#[cfg(feature = "pyo3")]
#[pyfunction]
#[pyo3(signature = (account, container, access_key, method, blob_path, expires_in_secs=3600, timestamp=None, endpoint=None))]
fn sign_azure_sas_url(
    account: &str,
    container: &str,
    access_key: &str,
    method: &str,
    blob_path: &str,
    expires_in_secs: u64,
    timestamp: Option<i64>,
    endpoint: Option<String>,
) -> PyResult<String> {
    let timestamp = timestamp.unwrap_or_else(|| chrono::Utc::now().timestamp());
    let cfg = AzureSasConfig {
        account: account.to_string(),
        container: container.to_string(),
        access_key_b64: access_key.to_string(),
        endpoint,
    };
    cfg.sign_sas_url(method, blob_path, expires_in_secs, timestamp)
        .map_err(PyErr::from)
}

#[cfg(feature = "pyo3")]
#[pyfunction]
#[pyo3(signature = (bucket, service_account_email, method, signed_url, timestamp=None, verify_key_pem=None, access_key_id=None, secret_access_key=None, endpoint=None, kms_key_name=None))]
fn verify_gcs_v4_url(
    py: Python<'_>,
    bucket: &str,
    service_account_email: &str,
    method: &str,
    signed_url: &str,
    timestamp: Option<i64>,
    verify_key_pem: Option<String>,
    access_key_id: Option<String>,
    secret_access_key: Option<String>,
    endpoint: Option<String>,
    kms_key_name: Option<String>,
) -> PyResult<bool> {
    let now_ts = timestamp.unwrap_or_else(|| chrono::Utc::now().timestamp());
    let cfg = GcsVerifyConfig {
        bucket: bucket.to_string(),
        service_account_email: service_account_email.to_string(),
        verify_key_pem,
        access_key_id,
        secret_access_key,
        endpoint,
        kms_key_name,
    };
    py.detach(|| crate::signing::verify_gcs_v4_url(&cfg, method, signed_url, now_ts))
        .map_err(PyErr::from)
}

#[cfg(feature = "pyo3")]
#[pyfunction]
#[pyo3(signature = (account, container, access_key, method, signed_url, timestamp=None, endpoint=None))]
fn verify_azure_sas_url(
    account: &str,
    container: &str,
    access_key: &str,
    method: &str,
    signed_url: &str,
    timestamp: Option<i64>,
    endpoint: Option<String>,
) -> PyResult<bool> {
    let now_ts = timestamp.unwrap_or_else(|| chrono::Utc::now().timestamp());
    let cfg = AzureSasConfig {
        account: account.to_string(),
        container: container.to_string(),
        access_key_b64: access_key.to_string(),
        endpoint,
    };
    crate::signing::verify_azure_sas_url(&cfg, method, signed_url, now_ts).map_err(PyErr::from)
}

#[cfg(feature = "pyo3")]
#[pyfunction]
#[pyo3(signature = (bucket, namespace, region, par_token, signed_url, object_path=None, expires_at=None, timestamp=None, endpoint=None))]
fn verify_oci_par_url(
    bucket: &str,
    namespace: &str,
    region: &str,
    par_token: &str,
    signed_url: &str,
    object_path: Option<&str>,
    expires_at: Option<i64>,
    timestamp: Option<i64>,
    endpoint: Option<String>,
) -> PyResult<bool> {
    let now_ts = timestamp.unwrap_or_else(|| chrono::Utc::now().timestamp());
    let cfg = OciParConfig {
        region: region.to_string(),
        namespace: namespace.to_string(),
        bucket: bucket.to_string(),
        par_token: par_token.to_string(),
        endpoint,
    };
    let resolved_key = match object_path {
        Some(key) => key.to_string(),
        None => match extract_oci_par_object_key(signed_url, &cfg).map_err(PyErr::from)? {
            Some(extracted) => extracted,
            None => return Ok(false),
        },
    };
    crate::oci::verify_oci_par_url(signed_url, &cfg, &resolved_key, expires_at, now_ts)
        .map_err(PyErr::from)
}

#[cfg(feature = "pyo3")]
#[pyfunction]
#[pyo3(signature = (data, part_size=8388608))]
fn chunk_r2_uniform_parts(
    py: Python<'_>,
    data: &Bound<'_, PyAny>,
    part_size: usize,
) -> PyResult<Vec<StorageBuffer>> {
    let payload = extract_buffer_bytes(py, data)?;
    let parts = chunk_uniform_parts(payload, part_size);
    Ok(parts
        .into_iter()
        .map(|d| StorageBuffer { data: d })
        .collect())
}

#[cfg(feature = "pyo3")]
#[pyfunction]
#[pyo3(signature = (service, region, access_key_id, secret_access_key, method, url, payload, content_type="application/json", timestamp=None, session_token=None))]
fn sign_aws_sigv4_headers(
    py: Python<'_>,
    service: &str,
    region: &str,
    access_key_id: &str,
    secret_access_key: &str,
    method: &str,
    url: &str,
    payload: &[u8],
    content_type: &str,
    timestamp: Option<i64>,
    session_token: Option<String>,
) -> PyResult<HashMap<String, String>> {
    let now_ts = timestamp.unwrap_or_else(|| chrono::Utc::now().timestamp());
    let cfg = AwsSigV4HeaderConfig {
        service: service.to_string(),
        region: region.to_string(),
        access_key_id: access_key_id.to_string(),
        secret_access_key: secret_access_key.to_string(),
        session_token,
    };
    py.detach(|| {
        crate::signing::sign_aws_sigv4_headers(&cfg, method, url, payload, content_type, now_ts)
    })
    .map_err(to_py_err)
}

#[cfg(feature = "pyo3")]
#[pyfunction]
#[pyo3(signature = (bucket, service_account_email, method, object_path, expires_in_secs=3600, timestamp=None, iam_endpoint="https://iamcredentials.googleapis.com", access_token=None, private_key_pem=None, endpoint=None, token_cache_capsule=None, kms_key_name=None))]
fn sign_gcs_v4_iam_url_async(
    py: Python<'_>,
    bucket: String,
    service_account_email: String,
    method: String,
    object_path: String,
    expires_in_secs: u64,
    timestamp: Option<i64>,
    iam_endpoint: &str,
    access_token: Option<String>,
    private_key_pem: Option<String>,
    endpoint: Option<String>,
    token_cache_capsule: Option<&Bound<'_, PyAny>>,
    kms_key_name: Option<String>,
) -> PyResult<TaskAwaitable> {
    let token_cache = token_cache_capsule
        .map(extract_token_cache_capsule)
        .transpose()?;
    let timestamp = timestamp.unwrap_or_else(|| chrono::Utc::now().timestamp());
    let iam_endpoint = iam_endpoint.to_string();
    let cfg = GcsSignConfig {
        bucket,
        service_account_email,
        private_key_pem,
        access_token,
        endpoint,
        kms_key_name,
    };
    spawn_rust_task(
        py,
        async move {
            crate::signing::sign_gcs_v4_iam_url(
                &cfg,
                None,
                token_cache.as_ref(),
                &method,
                &object_path,
                expires_in_secs,
                timestamp,
                &iam_endpoint,
            )
            .await
            .map_err(StorageError::from)
        },
        |py, signed| Ok(signed.into_pyobject(py)?.into_any().unbind()),
    )
}

#[cfg(feature = "pyo3")]
#[pyfunction]
#[pyo3(signature = (bucket, namespace, region, par_token, object_path, expires_in_secs=3600, endpoint=None))]
fn sign_oci_par_url(
    bucket: &str,
    namespace: &str,
    region: &str,
    par_token: &str,
    object_path: &str,
    expires_in_secs: u64,
    endpoint: Option<String>,
) -> PyResult<String> {
    let cfg = OciParConfig {
        region: region.to_string(),
        namespace: namespace.to_string(),
        bucket: bucket.to_string(),
        par_token: par_token.to_string(),
        endpoint,
    };
    build_oci_par_url(&cfg, object_path, expires_in_secs).map_err(PyErr::from)
}

#[cfg(feature = "pyo3")]
#[pyfunction]
#[pyo3(signature = (bucket, service_account_email, method, object_path, expires_in_secs=3600, timestamp=None, endpoint=None, kms_key_name=None))]
fn build_gcs_v4_canonical_request(
    bucket: &str,
    service_account_email: &str,
    method: &str,
    object_path: &str,
    expires_in_secs: u64,
    timestamp: Option<i64>,
    endpoint: Option<&str>,
    kms_key_name: Option<&str>,
) -> PyResult<(String, String, String, String)> {
    let now_unix = timestamp.unwrap_or_else(|| chrono::Utc::now().timestamp());
    let req = crate::signing::build_gcs_v4_canonical_request_with_headers(
        bucket,
        service_account_email,
        method,
        object_path,
        expires_in_secs,
        now_unix,
        endpoint,
        kms_key_name,
    )
    .map_err(PyErr::from)?;
    Ok((
        req.canonical_uri,
        req.canonical_querystring,
        req.canonical_request,
        req.string_to_sign,
    ))
}

#[cfg(feature = "pyo3")]
#[pyfunction]
#[pyo3(signature = (canonical_uri, canonical_querystring, signature_hex, endpoint=None))]
fn assemble_gcs_iam_v4_url(
    canonical_uri: &str,
    canonical_querystring: &str,
    signature_hex: &str,
    endpoint: Option<&str>,
) -> PyResult<String> {
    let (base_url, _, prefix) = resolve_gcs_endpoint_origin(endpoint).map_err(PyErr::from)?;
    let resolved_uri = if !prefix.is_empty()
        && !canonical_uri.starts_with(&format!("/{prefix}/"))
        && canonical_uri != format!("/{prefix}")
    {
        format!("/{prefix}{canonical_uri}")
    } else {
        canonical_uri.to_string()
    };
    let canonical = GcsV4CanonicalRequest {
        canonical_uri: resolved_uri,
        canonical_querystring: canonical_querystring.to_string(),
        canonical_request: String::new(),
        string_to_sign: String::new(),
        base_url,
    };
    crate::signing::assemble_gcs_iam_v4_url(&canonical, signature_hex).map_err(PyErr::from)
}

#[cfg(feature = "pyo3")]
#[pyfunction]
#[pyo3(signature = (account, container, method, blob_path, expires_in_secs=3600, timestamp=None, *, tenant_id=None, client_id=None, client_secret=None, access_token=None, endpoint=None, token_endpoint=None, allow_http=false, tls_profile="compatible"))]
#[allow(
    clippy::too_many_arguments,
    reason = "Standalone PyO3 Azure User Delegation SAS signer mirrors Python keyword contract"
)]
fn sign_azure_user_delegation_sas_url(
    py: Python<'_>,
    account: &str,
    container: &str,
    method: &str,
    blob_path: &str,
    expires_in_secs: u64,
    timestamp: Option<i64>,
    tenant_id: Option<String>,
    client_id: Option<String>,
    client_secret: Option<String>,
    access_token: Option<String>,
    endpoint: Option<String>,
    token_endpoint: Option<String>,
    allow_http: bool,
    tls_profile: &str,
) -> PyResult<String> {
    let parsed_profile =
        TlsProfile::parse(tls_profile).map_err(|e| PyValueError::new_err(e.to_string()))?;
    let now_unix = timestamp.unwrap_or_else(|| chrono::Utc::now().timestamp());
    let cfg = AzureEntraUdkConfig {
        account: account.to_string(),
        container: container.to_string(),
        tenant_id,
        client_id,
        client_secret,
        access_token,
        endpoint,
        token_endpoint,
        allow_http,
        tls_profile: parsed_profile,
        timeouts: HttpTimeoutConfig::default(),
    };
    run_sync(py, async move {
        let cache = AzureUserDelegationCache::new(cfg).map_err(StorageError::from)?;
        cache
            .sign_sas_url(method, blob_path, expires_in_secs, now_unix)
            .await
            .map_err(StorageError::from)
    })
}

#[cfg(feature = "pyo3")]
#[pyfunction]
#[pyo3(signature = (account, container, method, blob_path, expires_in_secs=3600, timestamp=None, *, tenant_id=None, client_id=None, client_secret=None, access_token=None, endpoint=None, token_endpoint=None, allow_http=false, tls_profile="compatible"))]
#[allow(
    clippy::too_many_arguments,
    reason = "Standalone async PyO3 Azure User Delegation SAS signer mirrors Python keyword contract"
)]
fn sign_azure_user_delegation_sas_url_async(
    py: Python<'_>,
    account: String,
    container: String,
    method: String,
    blob_path: String,
    expires_in_secs: u64,
    timestamp: Option<i64>,
    tenant_id: Option<String>,
    client_id: Option<String>,
    client_secret: Option<String>,
    access_token: Option<String>,
    endpoint: Option<String>,
    token_endpoint: Option<String>,
    allow_http: bool,
    tls_profile: &str,
) -> PyResult<TaskAwaitable> {
    let parsed_profile =
        TlsProfile::parse(tls_profile).map_err(|e| PyValueError::new_err(e.to_string()))?;
    let now_unix = timestamp.unwrap_or_else(|| chrono::Utc::now().timestamp());
    let cfg = AzureEntraUdkConfig {
        account,
        container,
        tenant_id,
        client_id,
        client_secret,
        access_token,
        endpoint,
        token_endpoint,
        allow_http,
        tls_profile: parsed_profile,
        timeouts: HttpTimeoutConfig::default(),
    };
    spawn_async(py, async move {
        let cache = AzureUserDelegationCache::new(cfg).map_err(StorageError::from)?;
        cache
            .sign_sas_url(&method, &blob_path, expires_in_secs, now_unix)
            .await
            .map_err(StorageError::from)
    })
}

#[cfg(feature = "pyo3")]
#[pyfunction]
#[pyo3(signature = (account, container, signed_oid, signed_tid, signed_start, signed_expiry, signed_service, signed_version, value_b64, method, signed_url, timestamp=None, endpoint=None))]
#[allow(
    clippy::too_many_arguments,
    reason = "Standalone PyO3 Azure User Delegation SAS verifier takes all 7 UDK fields explicitly"
)]
fn verify_azure_user_delegation_sas_url(
    py: Python<'_>,
    account: &str,
    container: &str,
    signed_oid: &str,
    signed_tid: &str,
    signed_start: &str,
    signed_expiry: &str,
    signed_service: &str,
    signed_version: &str,
    value_b64: &str,
    method: &str,
    signed_url: &str,
    timestamp: Option<i64>,
    endpoint: Option<&str>,
) -> PyResult<bool> {
    let now_ts = timestamp.unwrap_or_else(|| chrono::Utc::now().timestamp());
    let key = AzureUserDelegationKey {
        signed_oid: signed_oid.to_string(),
        signed_tid: signed_tid.to_string(),
        signed_start: signed_start.to_string(),
        signed_expiry: signed_expiry.to_string(),
        signed_service: signed_service.to_string(),
        signed_version: signed_version.to_string(),
        value_b64: value_b64.to_string(),
    };
    py.detach(|| {
        crate::signing::verify_azure_user_delegation_sas_url(
            account, container, &key, method, signed_url, now_ts, endpoint,
        )
    })
    .map_err(PyErr::from)
}

#[cfg(feature = "pyo3")]
#[pyfunction]
#[pyo3(signature = (namespace, bucket, region, tenancy_ocid, user_ocid, fingerprint, private_key_pem, object_path, *, access_type="ObjectRead", expires_in_secs=3600, timestamp=None, name=None, endpoint=None, allow_http=false, tls_profile="compatible"))]
#[allow(
    clippy::too_many_arguments,
    reason = "Standalone PyO3 OCI dynamic PAR creator accepts explicit backend coordinates and Cavage credentials"
)]
fn create_oci_par(
    py: Python<'_>,
    namespace: &str,
    bucket: &str,
    region: &str,
    tenancy_ocid: &str,
    user_ocid: &str,
    fingerprint: &str,
    private_key_pem: &str,
    object_path: &str,
    access_type: &str,
    expires_in_secs: u64,
    timestamp: Option<i64>,
    name: Option<&str>,
    endpoint: Option<&str>,
    allow_http: bool,
    tls_profile: &str,
) -> PyResult<PyOciParTuple> {
    let parsed_profile =
        TlsProfile::parse(tls_profile).map_err(|e| PyValueError::new_err(e.to_string()))?;
    let parsed_access = OciParAccessType::parse(access_type).map_err(to_py_err)?;
    let now_unix = timestamp.unwrap_or_else(|| chrono::Utc::now().timestamp());
    let creds = OciCavageCredentials {
        tenancy_ocid: tenancy_ocid.to_string(),
        user_ocid: user_ocid.to_string(),
        fingerprint: fingerprint.to_string(),
        private_key_pem: private_key_pem.to_string(),
    };
    run_sync(py, async move {
        crate::oci::create_oci_par(
            namespace,
            bucket,
            region,
            endpoint,
            &creds,
            object_path,
            parsed_access,
            expires_in_secs,
            now_unix,
            name,
            allow_http,
            parsed_profile,
            HttpTimeoutConfig::default(),
        )
        .await
    })
    .map(oci_par_to_tuple)
}

#[cfg(feature = "pyo3")]
#[pyfunction]
#[pyo3(signature = (namespace, bucket, region, tenancy_ocid, user_ocid, fingerprint, private_key_pem, object_path, *, access_type="ObjectRead", expires_in_secs=3600, timestamp=None, name=None, endpoint=None, allow_http=false, tls_profile="compatible"))]
#[allow(
    clippy::too_many_arguments,
    reason = "Standalone async PyO3 OCI dynamic PAR creator accepts explicit backend coordinates and Cavage credentials"
)]
fn create_oci_par_async(
    py: Python<'_>,
    namespace: String,
    bucket: String,
    region: String,
    tenancy_ocid: String,
    user_ocid: String,
    fingerprint: String,
    private_key_pem: String,
    object_path: String,
    access_type: &str,
    expires_in_secs: u64,
    timestamp: Option<i64>,
    name: Option<String>,
    endpoint: Option<String>,
    allow_http: bool,
    tls_profile: &str,
) -> PyResult<TaskAwaitable> {
    let parsed_profile =
        TlsProfile::parse(tls_profile).map_err(|e| PyValueError::new_err(e.to_string()))?;
    let parsed_access = OciParAccessType::parse(access_type).map_err(to_py_err)?;
    let now_unix = timestamp.unwrap_or_else(|| chrono::Utc::now().timestamp());
    let creds = OciCavageCredentials {
        tenancy_ocid,
        user_ocid,
        fingerprint,
        private_key_pem,
    };
    spawn_async(py, async move {
        crate::oci::create_oci_par(
            &namespace,
            &bucket,
            &region,
            endpoint.as_deref(),
            &creds,
            &object_path,
            parsed_access,
            expires_in_secs,
            now_unix,
            name.as_deref(),
            allow_http,
            parsed_profile,
            HttpTimeoutConfig::default(),
        )
        .await
    })
}

#[cfg(feature = "pyo3")]
#[pymodule(name = "_native", gil_used = false)]
pub fn _storage(m: &Bound<'_, PyModule>) -> PyResult<()> {
    vertebra_core::py_async::configure_runtime(vertebra_core::py_async::RuntimeConfig {
        label: "storage",
        default_workers: None,
        max_blocking_threads: None,
    });
    m.add("FREE_THREADED", cfg!(Py_GIL_DISABLED))?;
    m.add("GIL_USED", false)?;
    m.add_class::<PySyncObjectStore>()?;
    m.add_class::<PyAsyncObjectStore>()?;
    m.add_class::<PyObjectMeta>()?;
    m.add_class::<PySyncStreamReader>()?;
    m.add_class::<PyAsyncStreamReader>()?;
    m.add_class::<PySyncMultipartUpload>()?;
    m.add_class::<PyAsyncMultipartUpload>()?;
    m.add_class::<TaskAwaitable>()?;
    m.add_class::<StorageBuffer>()?;
    m.add_function(wrap_pyfunction!(sign_hmac_url, m)?)?;
    m.add_function(wrap_pyfunction!(verify_hmac_url, m)?)?;
    m.add_function(wrap_pyfunction!(sign_s3_v4_url, m)?)?;
    m.add_function(wrap_pyfunction!(verify_s3_v4_url, m)?)?;
    m.add_function(wrap_pyfunction!(sign_gcs_v4_iam_url, m)?)?;
    m.add_function(wrap_pyfunction!(sign_gcs_v4_iam_url_async, m)?)?;
    m.add_function(wrap_pyfunction!(sign_oci_cavage_headers, m)?)?;
    m.add_function(wrap_pyfunction!(sign_azure_sas_url, m)?)?;
    m.add_function(wrap_pyfunction!(sign_azure_user_delegation_sas_url, m)?)?;
    m.add_function(wrap_pyfunction!(
        sign_azure_user_delegation_sas_url_async,
        m
    )?)?;
    m.add_function(wrap_pyfunction!(verify_gcs_v4_url, m)?)?;
    m.add_function(wrap_pyfunction!(verify_azure_sas_url, m)?)?;
    m.add_function(wrap_pyfunction!(verify_azure_user_delegation_sas_url, m)?)?;
    m.add_function(wrap_pyfunction!(verify_oci_par_url, m)?)?;
    m.add_function(wrap_pyfunction!(chunk_r2_uniform_parts, m)?)?;
    m.add_function(wrap_pyfunction!(sign_aws_sigv4_headers, m)?)?;
    m.add_function(wrap_pyfunction!(sign_oci_par_url, m)?)?;
    m.add_function(wrap_pyfunction!(create_oci_par, m)?)?;
    m.add_function(wrap_pyfunction!(create_oci_par_async, m)?)?;
    m.add_function(wrap_pyfunction!(build_gcs_v4_canonical_request, m)?)?;
    m.add_function(wrap_pyfunction!(assemble_gcs_iam_v4_url, m)?)?;
    Ok(())
}

#[cfg(all(test, feature = "pyo3"))]
mod tests {
    use std::ffi::CString;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::task::Poll;

    use async_trait::async_trait;
    use bytes::Bytes;
    use futures_util::stream::BoxStream;
    use object_store::memory::InMemory;
    use object_store::path::Path as StorePath;
    use object_store::{
        GetOptions, GetResult, ListResult, MultipartUpload, ObjectMeta, ObjectStore,
        PutMultipartOptions, PutOptions, PutPayload, PutResult,
    };
    use pyo3::prelude::*;
    use pyo3::types::{PyCFunction, PyDict, PyTuple};
    use sha2::{Digest, Sha256};

    use super::{
        MEMORY_SHA256_DETACH_BYTES, ObjectStoreEngine, PyAsyncObjectStore,
        STORAGE_COMPLETION_DRAINER_ATTR, StorageError, spawn_rust_task,
    };
    use crate::store::BackendConfig;

    #[derive(Debug)]
    struct PendingOnceStore {
        inner: InMemory,
        get_polls: AtomicUsize,
        head_polls: AtomicUsize,
    }

    impl std::fmt::Display for PendingOnceStore {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            f.write_str("PendingOnceStore")
        }
    }

    impl PendingOnceStore {
        fn new(inner: InMemory) -> Self {
            Self {
                inner,
                get_polls: AtomicUsize::new(0),
                head_polls: AtomicUsize::new(0),
            }
        }
    }

    #[async_trait]
    impl ObjectStore for PendingOnceStore {
        async fn put_opts(
            &self,
            location: &StorePath,
            payload: PutPayload,
            opts: PutOptions,
        ) -> object_store::Result<PutResult> {
            self.inner.put_opts(location, payload, opts).await
        }

        async fn put_multipart_opts(
            &self,
            location: &StorePath,
            opts: PutMultipartOptions,
        ) -> object_store::Result<Box<dyn MultipartUpload>> {
            self.inner.put_multipart_opts(location, opts).await
        }

        async fn get_opts(
            &self,
            location: &StorePath,
            options: GetOptions,
        ) -> object_store::Result<GetResult> {
            let counter = if options.head {
                &self.head_polls
            } else {
                &self.get_polls
            };
            let mut yielded = false;
            std::future::poll_fn(|cx| {
                counter.fetch_add(1, Ordering::Relaxed);
                if !yielded {
                    yielded = true;
                    cx.waker().wake_by_ref();
                    return Poll::Pending;
                }
                Poll::Ready(())
            })
            .await;
            self.inner.get_opts(location, options).await
        }

        fn delete_stream(
            &self,
            locations: BoxStream<'static, object_store::Result<StorePath>>,
        ) -> BoxStream<'static, object_store::Result<StorePath>> {
            self.inner.delete_stream(locations)
        }

        fn list(
            &self,
            prefix: Option<&StorePath>,
        ) -> BoxStream<'static, object_store::Result<ObjectMeta>> {
            self.inner.list(prefix)
        }

        async fn list_with_delimiter(
            &self,
            prefix: Option<&StorePath>,
        ) -> object_store::Result<ListResult> {
            self.inner.list_with_delimiter(prefix).await
        }

        async fn copy_opts(
            &self,
            from: &StorePath,
            to: &StorePath,
            options: object_store::CopyOptions,
        ) -> object_store::Result<()> {
            self.inner.copy_opts(from, to, options).await
        }
    }

    #[test]
    fn memory_async_reads_return_ready_awaitable_and_preserve_errors() {
        let engine = ObjectStoreEngine::new(BackendConfig::Memory).expect("memory engine");
        let small = Bytes::from_static(b"hello world");
        let small_sha = hex::encode(Sha256::digest(&small));
        let range_sha = hex::encode(Sha256::digest(&small[6..11]));
        let empty_sha = hex::encode(Sha256::digest(b""));
        let large = Bytes::from(vec![b'x'; MEMORY_SHA256_DETACH_BYTES + 17]);
        let large_sha = hex::encode(Sha256::digest(&large));
        let bad_sha = "0".repeat(64);
        engine
            .try_put_memory_sync("greeting", small.clone())
            .expect("memory")
            .expect("put small");
        engine
            .try_put_memory_sync("large", large.clone())
            .expect("memory")
            .expect("put large");

        Python::attach(|py| {
            let store = Py::new(py, PyAsyncObjectStore { engine }).expect("py store");
            let globals = PyDict::new(py);
            globals.set_item("store", store).unwrap();
            globals.set_item("small", small.as_ref()).unwrap();
            globals.set_item("small_sha", small_sha).unwrap();
            globals.set_item("range_sha", range_sha).unwrap();
            globals.set_item("empty_sha", empty_sha).unwrap();
            globals.set_item("large", large.as_ref()).unwrap();
            globals.set_item("large_sha", large_sha).unwrap();
            globals.set_item("bad_sha", bad_sha).unwrap();

            let script = CString::new(concat!(
                "import asyncio, inspect\n",
                "aw_head = store.head('greeting')\n",
                "aw_exists = store.exists('greeting')\n",
                "aw_absent = store.exists('missing')\n",
                "aw_get = store.get('greeting')\n",
                "aw_get_sha = store.get('greeting', expected_sha256=small_sha)\n",
                "aw_large = store.get('large', expected_sha256=large_sha)\n",
                "aw_buf = store.get_buffer('greeting')\n",
                "aw_range = store.get_range('greeting', 6, 5)\n",
                "aw_range_sha = store.get_range('greeting', 6, 5, expected_sha256=range_sha)\n",
                "aw_range_empty = store.get_range('greeting', 0, 0, expected_sha256=empty_sha)\n",
                "aw_missing_get = store.get('missing')\n",
                "aw_missing_head = store.head('missing')\n",
                "aw_missing_buf = store.get_buffer('missing')\n",
                "aw_missing_zero = store.get_range('missing', 0, 0)\n",
                "aw_bad_path_and_hex = store.get('../escape', expected_sha256='not-hex')\n",
                "aw_bad_hex_get = store.get('greeting', expected_sha256='not-hex')\n",
                "aw_bad_digest = store.get('greeting', expected_sha256=bad_sha)\n",
                "aw_bad_range_digest = store.get_range('greeting', 6, 5, expected_sha256=bad_sha)\n",
                "aw_bad_range_path = store.get_range('../escape', 2**64 - 1, 1, expected_sha256=range_sha)\n",
                "sync_range_hex_err = False\n",
                "try:\n",
                "    store.get_range('greeting', 0, 1, expected_sha256='not-hex')\n",
                "except ValueError:\n",
                "    sync_range_hex_err = True\n",
                "assert sync_range_hex_err\n",
                "for aw in (aw_head, aw_exists, aw_absent, aw_get, aw_get_sha, aw_large, aw_buf, aw_range, aw_range_sha, aw_range_empty, aw_missing_get, aw_missing_head, aw_missing_buf, aw_missing_zero, aw_bad_path_and_hex, aw_bad_hex_get, aw_bad_digest, aw_bad_range_digest, aw_bad_range_path):\n",
                "    assert type(aw).__name__ == 'ReadyAwaitable', type(aw)\n",
                "    assert inspect.isawaitable(aw)\n",
                "async def main():\n",
                "    ran = []\n",
                "    loop = asyncio.get_running_loop()\n",
                "    loop.call_soon(ran.append, 1)\n",
                "    assert (await aw_head).size == len(small)\n",
                "    assert (await aw_exists) is True\n",
                "    assert (await aw_absent) is False\n",
                "    assert (await aw_get) == small\n",
                "    assert (await aw_get) == small\n",
                "    assert (await aw_get_sha) == small\n",
                "    assert (await aw_large) == large\n",
                "    buf = await aw_buf\n",
                "    assert bytes(memoryview(buf)) == small\n",
                "    assert (await aw_range) == b'world'\n",
                "    assert (await aw_range_sha) == b'world'\n",
                "    assert (await aw_range_empty) == b''\n",
                "    assert ran == []\n",
                "    for miss in (aw_missing_get, aw_missing_head, aw_missing_buf, aw_missing_zero):\n",
                "        try:\n",
                "            await miss\n",
                "            raise AssertionError('expected FileNotFoundError')\n",
                "        except FileNotFoundError:\n",
                "            pass\n",
                "    try:\n",
                "        await aw_bad_path_and_hex\n",
                "        raise AssertionError('expected ValueError for path')\n",
                "    except ValueError as exc:\n",
                "        assert 'parent' in str(exc).lower() or 'invalid' in str(exc).lower(), exc\n",
                "    for bad_val in (aw_bad_hex_get, aw_bad_range_path):\n",
                "        try:\n",
                "            await bad_val\n",
                "            raise AssertionError('expected ValueError')\n",
                "        except ValueError:\n",
                "            pass\n",
                "    for bad_dig in (aw_bad_digest, aw_bad_range_digest):\n",
                "        try:\n",
                "            await bad_dig\n",
                "            raise AssertionError('expected OSError/IntegrityError')\n",
                "        except OSError:\n",
                "            pass\n",
                "    gathered = await asyncio.gather(store.get('greeting'), store.exists('greeting'))\n",
                "    assert gathered == [small, True]\n",
                "    waited = await asyncio.wait_for(store.head('greeting'), timeout=1.0)\n",
                "    assert waited.path == 'greeting'\n",
                "    try:\n",
                "        asyncio.create_task(store.head('greeting'))\n",
                "        raise AssertionError('expected TypeError')\n",
                "    except TypeError:\n",
                "        pass\n",
                "    await asyncio.sleep(0)\n",
                "    assert ran == [1]\n",
                "asyncio.run(main())\n",
            ))
            .unwrap();
            py.run(&script, Some(&globals), None).unwrap();
        });
    }

    #[test]
    fn memory_pending_fallback_spawns_without_double_poll() {
        let backing = InMemory::new();
        let wrapper = Arc::new(PendingOnceStore::new(backing));
        let engine =
            ObjectStoreEngine::with_store(Arc::clone(&wrapper) as Arc<dyn ObjectStore>, "memory");
        let payload = Bytes::from_static(b"deferred");
        let sha = hex::encode(Sha256::digest(&payload));
        let rt = tokio::runtime::Runtime::new().unwrap();
        rt.block_on(engine.put("item", payload.clone())).unwrap();

        Python::attach(|py| {
            let store = Py::new(py, PyAsyncObjectStore { engine }).expect("py store");
            let globals = PyDict::new(py);
            globals.set_item("store", store).unwrap();
            globals.set_item("payload", payload.as_ref()).unwrap();
            globals.set_item("sha", sha).unwrap();
            let script = CString::new(concat!(
                "import asyncio\n",
                "async def main():\n",
                "    aw_get = store.get('item')\n",
                "    assert type(aw_get).__name__ == 'TaskAwaitable'\n",
                "    assert (await aw_get) == payload\n",
                "    aw_verified = store.get('item', expected_sha256=sha)\n",
                "    assert type(aw_verified).__name__ == 'TaskAwaitable'\n",
                "    assert (await aw_verified) == payload\n",
                "    aw_head = store.head('item')\n",
                "    assert type(aw_head).__name__ == 'TaskAwaitable'\n",
                "    assert (await aw_head).size == len(payload)\n",
                "asyncio.run(main())\n",
            ))
            .unwrap();
            py.run(&script, Some(&globals), None).unwrap();
        });
        assert_eq!(wrapper.get_polls.load(Ordering::Relaxed), 4);
        assert_eq!(wrapper.head_polls.load(Ordering::Relaxed), 2);
    }

    #[test]
    fn storage_drainer_uses_isolated_attr_and_maps_storage_errors() {
        Python::attach(|py| {
            let spawn_ok =
                PyCFunction::new_closure(py, None, None, |args: &Bound<'_, PyTuple>, _| {
                    spawn_rust_task(args.py(), async { Ok::<i64, StorageError>(77) }, |py, v| {
                        Ok(v.into_pyobject(py)?.into_any().unbind())
                    })
                })
                .expect("spawn_ok");
            let spawn_err =
                PyCFunction::new_closure(py, None, None, |args: &Bound<'_, PyTuple>, _| {
                    spawn_rust_task(
                        args.py(),
                        async {
                            Err::<i64, StorageError>(StorageError::Io(std::io::Error::new(
                                std::io::ErrorKind::NotFound,
                                "no object",
                            )))
                        },
                        |py, v| Ok(v.into_pyobject(py)?.into_any().unbind()),
                    )
                })
                .expect("spawn_err");

            let spawn_not_supported =
                PyCFunction::new_closure(py, None, None, |args: &Bound<'_, PyTuple>, _| {
                    spawn_rust_task(
                        args.py(),
                        async {
                            Err::<i64, StorageError>(StorageError::NotSupported(
                                "conditional multipart not supported".to_string(),
                            ))
                        },
                        |py, v| Ok(v.into_pyobject(py)?.into_any().unbind()),
                    )
                })
                .expect("spawn_not_supported");

            let globals = PyDict::new(py);
            globals.set_item("spawn_ok", spawn_ok).unwrap();
            globals.set_item("spawn_err", spawn_err).unwrap();
            globals
                .set_item("spawn_not_supported", spawn_not_supported)
                .unwrap();
            globals
                .set_item("drainer_attr", STORAGE_COMPLETION_DRAINER_ATTR)
                .unwrap();
            let script = CString::new(concat!(
                "import asyncio\n",
                "async def main():\n",
                "    loop = asyncio.get_running_loop()\n",
                "    setattr(loop, '_vertebra_core_completion_drainer', object())\n",
                "    val = await spawn_ok()\n",
                "    not_found = False\n",
                "    try:\n",
                "        await spawn_err()\n",
                "    except FileNotFoundError:\n",
                "        not_found = True\n",
                "    not_impl = False\n",
                "    try:\n",
                "        await spawn_not_supported()\n",
                "    except NotImplementedError:\n",
                "        not_impl = True\n",
                "    return (val, not_found, not_impl, hasattr(loop, drainer_attr))\n",
                "result = asyncio.run(main())\n",
            ))
            .unwrap();
            py.run(&script, Some(&globals), None).unwrap();
            let res: (i64, bool, bool, bool) = globals
                .get_item("result")
                .unwrap()
                .unwrap()
                .extract()
                .unwrap();
            assert_eq!(res, (77, true, true, true));
        });
    }

    #[test]
    fn to_py_err_maps_local_not_a_directory_errors() {
        use crate::store::block_on_storage;
        use crate::to_py_err;
        use pyo3::exceptions::PyNotADirectoryError;

        let dir = tempfile::tempdir().expect("tempdir");
        std::fs::write(dir.path().join("foo"), b"file").expect("write file");
        let engine = ObjectStoreEngine::new(crate::store::BackendConfig::Local {
            root: dir.path().to_string_lossy().into_owned(),
        })
        .expect("local engine");
        let list_err =
            block_on_storage(engine.list(Some("foo/bar"))).expect_err("listing under file fails");
        let head_err = block_on_storage(engine.head("foo/bar")).expect_err("head under file fails");
        let io_err = StorageError::Io(std::io::Error::from(std::io::ErrorKind::NotADirectory));
        Python::attach(|py| {
            assert!(to_py_err(list_err).is_instance_of::<PyNotADirectoryError>(py));
            assert!(to_py_err(head_err).is_instance_of::<PyNotADirectoryError>(py));
            assert!(to_py_err(io_err).is_instance_of::<PyNotADirectoryError>(py));
        });
    }

    #[test]
    fn memory_sync_helpers_distinguish_real_memory_and_fields_returns_dict() {
        let real = ObjectStoreEngine::new(BackendConfig::Memory).expect("memory engine");
        let wrapper = ObjectStoreEngine::with_store(Arc::new(InMemory::new()), "memory");

        real.try_put_memory_sync("alpha", Bytes::from_static(b"123"))
            .expect("real put")
            .expect("ok");
        assert!(real.try_head_memory_sync("alpha").expect("head").is_ok());
        assert!(
            real.try_exists_memory_sync("alpha")
                .expect("exists")
                .unwrap()
        );
        assert_eq!(
            real.try_list_memory_sync(None)
                .expect("list")
                .unwrap()
                .len(),
            1
        );
        assert!(
            real.try_delete_memory_sync("alpha")
                .expect("delete")
                .is_ok()
        );
        assert!(
            !real
                .try_exists_memory_sync("alpha")
                .expect("exists")
                .unwrap()
        );

        assert!(wrapper.try_head_memory_sync("alpha").is_none());
        assert!(wrapper.try_exists_memory_sync("alpha").is_none());
        assert!(wrapper.try_delete_memory_sync("alpha").is_none());
        assert!(wrapper.try_list_memory_sync(None).is_none());

        let meta = crate::PyObjectMeta {
            path: "alpha".to_string(),
            size: 3,
            last_modified: "2026-01-01T00:00:00Z".to_string(),
            etag: Some("e1".to_string()),
            version: None,
            content_type: Some("text/plain".to_string()),
            attributes: std::collections::HashMap::from([("k".to_string(), "v".to_string())]),
            sha256: None,
            crc32c: None,
            md5: None,
        };
        Python::attach(|py| {
            let py_meta = Py::new(py, meta).unwrap();
            let fields = py_meta.bind(py).call_method0("fields").unwrap();
            assert_eq!(fields.len().unwrap(), 10);
            let attrs = fields.get_item(6).unwrap();
            assert!(attrs.is_instance_of::<pyo3::types::PyDict>());
            assert_eq!(
                attrs.get_item("k").unwrap().extract::<String>().unwrap(),
                "v"
            );
        });
    }
}
