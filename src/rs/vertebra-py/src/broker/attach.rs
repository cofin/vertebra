use std::time::Duration;

use pyo3::prelude::*;

#[cfg(windows)]
const WIN_ERROR_INVALID_HANDLE: i32 = 6;

fn extract_secret_bytes(secret: &Bound<'_, PyAny>) -> PyResult<Vec<u8>> {
    if let Ok(bytes) = secret.extract::<Vec<u8>>() {
        return Ok(bytes);
    }
    if let Ok(text) = secret.extract::<String>() {
        return Ok(text.into_bytes());
    }
    Err(pyo3::exceptions::PyTypeError::new_err(
        "secret must be bytes or str",
    ))
}

fn attach_err_to_py(py: Python<'_>, err: vertebra_core::broker_attach::AttachError) -> PyErr {
    use vertebra_core::broker_attach::AttachError;
    let msg = err.to_string();
    match err {
        AttachError::AuthFailed(_) | AttachError::InsecurePermissions(_) => {
            if let Ok(errors_mod) = py.import("vertebra.extensions.broker.errors")
                && let Ok(exc_cls) = errors_mod.getattr("BrokerAuthenticationError")
                && let Ok(inst) = exc_cls.call1((msg.as_str(),))
            {
                return PyErr::from_value(inst);
            }
            pyo3::exceptions::PyPermissionError::new_err(msg)
        }
        AttachError::Timeout(_) => pyo3::exceptions::PyTimeoutError::new_err(msg),
        AttachError::Protocol(_) | AttachError::Io(_) | AttachError::UnsupportedPlatform => {
            pyo3::exceptions::PyRuntimeError::new_err(msg)
        }
    }
}

#[pyclass(frozen, immutable_type)]
pub struct BrokerAttachServer {
    server: std::sync::Mutex<Option<vertebra_core::broker_attach::BrokerAttachServer>>,
    handle: std::sync::Mutex<Option<vertebra_core::broker_attach::AttachServerHandle>>,
    socket_path: String,
}

#[pymethods]
impl BrokerAttachServer {
    #[new]
    #[pyo3(signature = (socket_path, secret, shm_fd, shm_size = 0))]
    pub fn new(
        py: Python<'_>,
        socket_path: &str,
        secret: &Bound<'_, PyAny>,
        shm_fd: isize,
        shm_size: usize,
    ) -> PyResult<Self> {
        let secret_bytes = extract_secret_bytes(secret)?;
        let path_owned = socket_path.to_string();
        #[cfg(unix)]
        let raw_fd = std::os::fd::RawFd::try_from(shm_fd).map_err(|_| {
            pyo3::exceptions::PyOSError::new_err(
                std::io::Error::from_raw_os_error(libc::EBADF).to_string(),
            )
        })?;
        #[cfg(windows)]
        if shm_fd <= 0 {
            return Err(pyo3::exceptions::PyOSError::new_err(
                std::io::Error::from_raw_os_error(WIN_ERROR_INVALID_HANDLE).to_string(),
            ));
        }
        let bound = py
            .detach(|| {
                #[cfg(unix)]
                {
                    vertebra_core::broker_attach::BrokerAttachServer::bind(
                        &path_owned,
                        &secret_bytes,
                        raw_fd,
                        shm_size,
                    )
                }
                #[cfg(windows)]
                {
                    vertebra_core::broker_attach::BrokerAttachServer::bind(
                        &path_owned,
                        &secret_bytes,
                        shm_fd as std::os::windows::io::RawHandle,
                        shm_size,
                    )
                }
                #[cfg(not(any(unix, windows)))]
                {
                    let _ = (path_owned, secret_bytes, shm_fd, shm_size);
                    Err(vertebra_core::broker_attach::AttachError::UnsupportedPlatform)
                }
            })
            .map_err(|err| attach_err_to_py(py, err))?;
        Ok(Self {
            socket_path: bound.socket_path().to_string_lossy().into_owned(),
            server: std::sync::Mutex::new(Some(bound)),
            handle: std::sync::Mutex::new(None),
        })
    }

    #[pyo3(signature = (timeout_ms = 5000))]
    pub fn serve_one(&self, py: Python<'_>, timeout_ms: u64) -> PyResult<()> {
        let dur = Duration::from_millis(timeout_ms);
        let result = py.detach(|| {
            let guard = self
                .server
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            let Some(srv) = guard.as_ref() else {
                return Err(vertebra_core::broker_attach::AttachError::Protocol(
                    "attach server already started in background".to_string(),
                ));
            };
            srv.serve_one(dur)
        });
        result.map_err(|err| attach_err_to_py(py, err))
    }

    pub fn start(&self, py: Python<'_>) -> PyResult<()> {
        let srv = {
            let mut guard = self
                .server
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            guard.take()
        };
        let Some(srv) = srv else {
            return Err(pyo3::exceptions::PyRuntimeError::new_err(
                "attach server already started",
            ));
        };
        let handle = py
            .detach(|| srv.start_background())
            .map_err(|err| attach_err_to_py(py, err))?;
        let mut h_guard = self
            .handle
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        *h_guard = Some(handle);
        Ok(())
    }

    pub fn stop(&self, py: Python<'_>) {
        let handle = {
            let mut h_guard = self
                .handle
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            h_guard.take()
        };
        let srv = {
            let mut s_guard = self
                .server
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            s_guard.take()
        };
        let socket_path = self.socket_path.clone();
        py.detach(move || {
            if let Some(h) = handle {
                h.stop();
            }
            drop(srv);
            let _ = std::fs::remove_file(socket_path);
        });
    }

    #[getter]
    pub fn socket_path(&self) -> &str {
        &self.socket_path
    }

    pub fn __repr__(&self) -> String {
        format!(
            "BrokerAttachServer(socket_path={:?}, secret='[REDACTED]')",
            self.socket_path
        )
    }
}

#[pyclass(frozen, immutable_type)]
pub struct BrokerAttachClient;

#[pymethods]
impl BrokerAttachClient {
    #[staticmethod]
    #[pyo3(signature = (socket_path, secret, timeout_ms = 5000))]
    pub fn attach(
        py: Python<'_>,
        socket_path: &str,
        secret: &Bound<'_, PyAny>,
        timeout_ms: u64,
    ) -> PyResult<(isize, usize)> {
        let secret_bytes = extract_secret_bytes(secret)?;
        let path_owned = socket_path.to_string();
        let dur = Duration::from_millis(timeout_ms);
        let result = py.detach(|| {
            vertebra_core::broker_attach::BrokerAttachClient::attach(
                &path_owned,
                &secret_bytes,
                dur,
            )
        });
        match result {
            Ok((owned_fd, shm_size)) => {
                #[cfg(unix)]
                let raw_fd = vertebra_core::broker_attach::BrokerAttachClient::into_raw_fd(owned_fd)
                    as isize;
                #[cfg(windows)]
                let raw_fd =
                    vertebra_core::broker_attach::BrokerAttachClient::into_raw_handle(owned_fd)
                        as isize;
                #[cfg(not(any(unix, windows)))]
                let raw_fd = owned_fd as isize;
                Ok((raw_fd, shm_size))
            }
            Err(err) => Err(attach_err_to_py(py, err)),
        }
    }

    #[staticmethod]
    pub fn close_handle(handle: isize) -> PyResult<()> {
        #[cfg(unix)]
        {
            let Ok(fd) = std::os::fd::RawFd::try_from(handle) else {
                return Err(pyo3::exceptions::PyOSError::new_err(
                    std::io::Error::from_raw_os_error(libc::EBADF).to_string(),
                ));
            };
            if fd <= 2 {
                return Err(pyo3::exceptions::PyOSError::new_err(
                    std::io::Error::from_raw_os_error(libc::EBADF).to_string(),
                ));
            }
            // SAFETY: `fd` is a caller-supplied non-stdio file descriptor (`fd > 2`) closed once.
            if unsafe { libc::close(fd) } != 0 {
                return Err(pyo3::exceptions::PyOSError::new_err(
                    std::io::Error::last_os_error().to_string(),
                ));
            }
            Ok(())
        }
        #[cfg(windows)]
        {
            if handle <= 0 {
                return Err(pyo3::exceptions::PyOSError::new_err(
                    std::io::Error::from_raw_os_error(WIN_ERROR_INVALID_HANDLE).to_string(),
                ));
            }
            // SAFETY: `handle` is a positive caller-supplied Windows handle closed once.
            unsafe {
                vertebra_core::shm::win_close_handle(handle as std::os::windows::io::RawHandle)
            }
            .map_err(|err| pyo3::exceptions::PyOSError::new_err(err.to_string()))
        }
        #[cfg(not(any(unix, windows)))]
        {
            let _ = handle;
            Err(pyo3::exceptions::PyNotImplementedError::new_err(
                "close_handle requires Unix or Windows",
            ))
        }
    }
}
