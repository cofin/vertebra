//! RSGI 2.0 scope implementation backed lazily by [`BatchSnapshot`].

use std::sync::{Arc, OnceLock};

use pyo3::prelude::*;
use pyo3::sync::PyOnceLock;
use pyo3::types::PyString;

use vertebra_core::transport::{BatchSnapshot, encode_headers_compact, iter_raw_headers};

use crate::headers::{Headers, format_socket_addr_py, wire_str};
use crate::request::SyntheticRequest;
use crate::request::{intern_http_method, intern_http_version};

#[derive(Clone)]
pub(crate) enum ProtoKind {
    Http,
    Ws,
    Custom(Box<str>),
}

impl ProtoKind {
    #[inline]
    pub(crate) fn from_str_tag(proto: &str) -> Self {
        match proto {
            "http" => Self::Http,
            "ws" => Self::Ws,
            other => Self::Custom(other.into()),
        }
    }

    #[inline]
    pub(crate) fn as_str(&self) -> &str {
        match self {
            Self::Http => "http",
            Self::Ws => "ws",
            Self::Custom(s) => s,
        }
    }
}

#[derive(Clone)]
pub(crate) enum SchemeKind {
    Http,
    Https,
    Ws,
    Wss,
    Custom(Box<str>),
}

impl SchemeKind {
    #[inline]
    pub(crate) fn from_str_tag(scheme: &str) -> Self {
        match scheme {
            "http" => Self::Http,
            "https" => Self::Https,
            "ws" => Self::Ws,
            "wss" => Self::Wss,
            other => Self::Custom(other.into()),
        }
    }
}

/// Batch-shared RSGI server metadata allocated once per batch instead of per request.
pub(crate) struct RsgiServerMeta {
    pub(crate) proto_kind: ProtoKind,
    pub(crate) scheme_kind: SchemeKind,
    pub(crate) mount_prefix: Box<str>,
    pub(crate) server_override: Option<Box<str>>,
    pub(crate) client_override: Option<Box<str>>,
}

static DEFAULT_HTTP_META: OnceLock<Arc<RsgiServerMeta>> = OnceLock::new();
static DEFAULT_HTTPS_META: OnceLock<Arc<RsgiServerMeta>> = OnceLock::new();

impl RsgiServerMeta {
    #[inline]
    fn shared_default(
        proto: &str,
        scheme: &str,
        server: &str,
        client: &str,
        mount_prefix: &str,
    ) -> Option<Arc<Self>> {
        if proto == "http"
            && server == "127.0.0.1:8000"
            && client == "127.0.0.1:0"
            && mount_prefix.trim_end_matches('/').is_empty()
        {
            return match scheme {
                "http" => Some(Arc::clone(DEFAULT_HTTP_META.get_or_init(|| {
                    Arc::new(Self::new(
                        "http",
                        "http",
                        "127.0.0.1:8000",
                        "127.0.0.1:0",
                        "",
                    ))
                }))),
                "https" => Some(Arc::clone(DEFAULT_HTTPS_META.get_or_init(|| {
                    Arc::new(Self::new(
                        "http",
                        "https",
                        "127.0.0.1:8000",
                        "127.0.0.1:0",
                        "",
                    ))
                }))),
                _ => None,
            };
        }
        None
    }

    #[inline]
    pub(crate) fn shared_or_new(
        proto: &str,
        scheme: &str,
        server: &str,
        client: &str,
        mount_prefix: &str,
    ) -> Arc<Self> {
        Self::shared_default(proto, scheme, server, client, mount_prefix)
            .unwrap_or_else(|| Arc::new(Self::new(proto, scheme, server, client, mount_prefix)))
    }

    pub(crate) fn new(
        proto: &str,
        scheme: &str,
        server: &str,
        client: &str,
        mount_prefix: &str,
    ) -> Self {
        let trimmed_prefix = mount_prefix.trim_end_matches('/');
        Self {
            proto_kind: ProtoKind::from_str_tag(proto),
            scheme_kind: SchemeKind::from_str_tag(scheme),
            mount_prefix: trimmed_prefix.into(),
            server_override: if server == "127.0.0.1:8000" {
                None
            } else {
                Some(server.into())
            },
            client_override: if client == "127.0.0.1:0" {
                None
            } else {
                Some(client.into())
            },
        }
    }
}

/// RSGI 2.0 HTTP / WebSocket scope (`rsgi_version = "2.0"`).
#[cfg_attr(
    not(Py_GIL_DISABLED),
    pyclass(name = "RsgiScope", frozen, freelist = 128, immutable_type)
)]
#[cfg_attr(Py_GIL_DISABLED, pyclass(name = "RsgiScope", frozen, immutable_type))]
pub struct RsgiScope {
    batch: Arc<BatchSnapshot>,
    index: usize,
    meta: Arc<RsgiServerMeta>,
    authority_cache: OnceLock<Option<String>>,
    headers_cache: PyOnceLock<Py<Headers>>,
}

impl RsgiScope {
    /// Construct an `RsgiScope` sharing batch-invariant server metadata via `Arc<RsgiServerMeta>`.
    #[inline]
    pub(crate) fn from_batch_with_meta(
        batch: &Arc<BatchSnapshot>,
        index: usize,
        meta: Arc<RsgiServerMeta>,
    ) -> Self {
        Self {
            batch: Arc::clone(batch),
            index,
            meta,
            authority_cache: OnceLock::new(),
            headers_cache: PyOnceLock::new(),
        }
    }

    /// Construct an `RsgiScope` directly from a `BatchSnapshot` slot with zero eager string copies.
    #[inline]
    pub fn from_batch(
        batch: &Arc<BatchSnapshot>,
        index: usize,
        proto: &str,
        scheme: &str,
        server: &str,
        client: &str,
        mount_prefix: &str,
    ) -> Self {
        let meta = RsgiServerMeta::shared_or_new(proto, scheme, server, client, mount_prefix);
        Self::from_batch_with_meta(batch, index, meta)
    }

    #[inline]
    fn stripped_path(&self) -> &str {
        let full_path = self.batch.path(self.index);
        let mount_prefix: &str = &self.meta.mount_prefix;
        if !mount_prefix.is_empty() && full_path.starts_with(mount_prefix) {
            let rem = &full_path[mount_prefix.len()..];
            if rem.is_empty() {
                return "/";
            }
            if rem.starts_with('/') {
                return rem;
            }
        }
        full_path
    }
}

#[pymethods]
impl RsgiScope {
    #[new]
    #[pyo3(signature = (
        *,
        proto="http",
        http_version="1.1",
        server="127.0.0.1:8000",
        client="127.0.0.1:0",
        scheme="http",
        method="GET",
        path="/",
        query_string="",
        headers=None,
        authority=None
    ))]
    pub fn py_new(
        proto: &str,
        http_version: &str,
        server: &str,
        client: &str,
        scheme: &str,
        method: &str,
        path: &str,
        query_string: &str,
        headers: Option<Vec<(String, String)>>,
        authority: Option<String>,
    ) -> PyResult<Self> {
        let raw_headers = match headers {
            Some(pairs) => {
                let raw_pairs: Vec<(Vec<u8>, Vec<u8>)> = pairs
                    .into_iter()
                    .map(|(k, v)| (k.into_bytes(), v.into_bytes()))
                    .collect();
                encode_headers_compact(&raw_pairs)
            }
            None => Vec::new(),
        };

        let snapshot = SyntheticRequest::build(
            method,
            path,
            Some(query_string),
            &raw_headers,
            b"",
            0,
            0,
            http_version,
        );

        let is_http2_or_newer = snapshot.node(0).http_version_tag >= 2;
        let scope = Self::from_batch(&snapshot, 0, proto, scheme, server, client, "");
        if is_http2_or_newer && let Some(explicit_auth) = authority {
            let _ = scope.authority_cache.set(Some(explicit_auth));
        }
        Ok(scope)
    }

    #[getter]
    pub fn proto<'py>(&self, py: Python<'py>) -> Bound<'py, PyString> {
        match &self.meta.proto_kind {
            ProtoKind::Http => pyo3::intern!(py, "http").clone(),
            ProtoKind::Ws => pyo3::intern!(py, "ws").clone(),
            ProtoKind::Custom(s) => PyString::new(py, s),
        }
    }

    #[getter]
    pub fn rsgi_version<'py>(&self, py: Python<'py>) -> &'py Bound<'py, PyString> {
        pyo3::intern!(py, "2.0")
    }

    #[getter]
    pub fn http_version<'py>(&self, py: Python<'py>) -> Bound<'py, PyString> {
        match self.batch.node(self.index).http_version() {
            "1.0" => pyo3::intern!(py, "1").clone(),
            ver => intern_http_version(py, ver),
        }
    }

    #[getter]
    pub fn server<'py>(&self, py: Python<'py>) -> Bound<'py, PyString> {
        match &self.meta.server_override {
            None => pyo3::intern!(py, "127.0.0.1:8000").clone(),
            Some(s) => PyString::new(py, s),
        }
    }

    #[getter]
    pub fn client<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyString>> {
        match &self.meta.client_override {
            Some(s) => wire_str(py, s.as_bytes()),
            None => match self.batch.peer_addr(self.index) {
                Some(addr) => format_socket_addr_py(py, addr),
                None => Ok(pyo3::intern!(py, "127.0.0.1:0").clone()),
            },
        }
    }

    #[getter]
    pub fn scheme<'py>(&self, py: Python<'py>) -> Bound<'py, PyString> {
        let tls = self.batch.node(self.index).is_tls();
        match &self.meta.scheme_kind {
            SchemeKind::Http if tls => pyo3::intern!(py, "https").clone(),
            SchemeKind::Http => pyo3::intern!(py, "http").clone(),
            SchemeKind::Https => pyo3::intern!(py, "https").clone(),
            SchemeKind::Ws if tls => pyo3::intern!(py, "wss").clone(),
            SchemeKind::Ws => pyo3::intern!(py, "ws").clone(),
            SchemeKind::Wss => pyo3::intern!(py, "wss").clone(),
            SchemeKind::Custom(s) => PyString::new(py, s),
        }
    }

    #[getter]
    pub fn method<'py>(&self, py: Python<'py>) -> Bound<'py, PyString> {
        intern_http_method(py, self.batch.method(self.index))
    }

    #[getter]
    pub fn path<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyString>> {
        let stripped = self.stripped_path();
        match stripped {
            "" => Ok(pyo3::intern!(py, "").clone()),
            "/" => Ok(pyo3::intern!(py, "/").clone()),
            _ => wire_str(py, stripped.as_bytes()),
        }
    }

    #[getter]
    pub fn query_string<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyString>> {
        match self.batch.query(self.index) {
            None | Some("") => Ok(pyo3::intern!(py, "").clone()),
            Some(q) => wire_str(py, q.as_bytes()),
        }
    }

    #[getter]
    pub fn headers(&self, py: Python<'_>) -> PyResult<Py<Headers>> {
        self.headers_cache
            .get_or_try_init(py, || {
                Py::new(
                    py,
                    Headers::from_snapshot(Arc::clone(&self.batch), self.index),
                )
            })
            .map(|h| h.clone_ref(py))
    }

    #[getter]
    pub fn authority(&self) -> Option<&str> {
        self.authority_cache
            .get_or_init(|| {
                if self.batch.node(self.index).http_version_tag < 2 {
                    return None;
                }
                let raw_headers = self.batch.headers_raw(self.index);
                let mut host_fallback: Option<&[u8]> = None;
                for (name, val) in iter_raw_headers(raw_headers) {
                    if name.eq_ignore_ascii_case(b":authority") {
                        return Some(String::from_utf8_lossy(val).into_owned());
                    }
                    if host_fallback.is_none() && name.eq_ignore_ascii_case(b"host") {
                        host_fallback = Some(val);
                    }
                }
                host_fallback.map(|val| String::from_utf8_lossy(val).into_owned())
            })
            .as_deref()
    }

    fn __repr__(&self) -> String {
        format!(
            "RsgiScope(proto={:?}, method={:?}, path={:?})",
            self.meta.proto_kind.as_str(),
            self.batch.method(self.index),
            self.stripped_path(),
        )
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::request::SyntheticRequest;

    #[test]
    fn rsgi_scope_preserves_custom_method_and_v2_authority_rules() {
        Python::attach(|py| {
            let hdrs = encode_headers_compact(&[(b"host".to_vec(), b"example.com".to_vec())]);
            let snap_h1 =
                SyntheticRequest::build("PROPFIND", "/dav/doc", None, &hdrs, b"", 1, 1, "1.1");
            let scope_h1 = RsgiScope::from_batch(
                &snap_h1,
                0,
                "http",
                "http",
                "127.0.0.1:8000",
                "127.0.0.1:0",
                "",
            );
            assert_eq!(scope_h1.rsgi_version(py).to_str().unwrap(), "2.0");
            assert_eq!(scope_h1.method(py).to_str().unwrap(), "PROPFIND");
            assert_eq!(scope_h1.authority(), None);
            assert!(scope_h1.__repr__().contains("PROPFIND"));

            let snap_h2 = SyntheticRequest::build("GET", "/dav/doc", None, &hdrs, b"", 2, 1, "2");
            let scope_h2 = RsgiScope::from_batch(
                &snap_h2,
                0,
                "http",
                "https",
                "127.0.0.1:8000",
                "127.0.0.1:0",
                "",
            );
            assert_eq!(scope_h2.authority(), Some("example.com"));

            let snap_h10 = SyntheticRequest::build("GET", "/", None, &hdrs, b"", 3, 1, "1.0");
            let scope_h10 = RsgiScope::from_batch(
                &snap_h10,
                0,
                "http",
                "http",
                "127.0.0.1:8000",
                "127.0.0.1:0",
                "",
            );
            assert_eq!(scope_h10.http_version(py).to_str().unwrap(), "1");
            let scope_h10_ctor = RsgiScope::py_new(
                "http",
                "1",
                "127.0.0.1:8000",
                "127.0.0.1:0",
                "http",
                "GET",
                "/",
                "",
                None,
                None,
            )
            .unwrap();
            assert_eq!(scope_h10_ctor.http_version(py).to_str().unwrap(), "1");
        });
    }
}
