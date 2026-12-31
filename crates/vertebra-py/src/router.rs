//! PyO3 bindings for the shared `vertebra_core::router::Router`.

use std::sync::{PoisonError, RwLock};

use pyo3::exceptions::PyValueError;
use pyo3::prelude::*;
use vertebra_core::router::{
    MOUNT_HANDLER_BASE, RouteResolution, Router as CoreRouter, normalize_request_path,
};

/// Result of resolving an HTTP method and path against [`PyRouter`].
#[cfg_attr(
    not(Py_GIL_DISABLED),
    pyclass(name = "RouteMatchResult", frozen, freelist = 128, immutable_type)
)]
#[cfg_attr(
    Py_GIL_DISABLED,
    pyclass(name = "RouteMatchResult", frozen, immutable_type)
)]
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PyRouteMatchResult {
    /// Resolution outcome: `"found"`, `"method_not_allowed"`, or `"not_found"`.
    #[pyo3(get)]
    pub kind: &'static str,
    /// Matched route ID or `MOUNT_HANDLER_BASE | mount_index` when `kind == "found"`.
    #[pyo3(get)]
    pub handler_id: Option<u64>,
    /// Whether the match resolved to a mounted sub-application prefix.
    #[pyo3(get)]
    pub is_mount: bool,
    /// Zero-based mount index when `is_mount` is `true`.
    #[pyo3(get)]
    pub mount_index: Option<usize>,
    /// Concrete normalized prefix byte length when `is_mount` is `true`.
    #[pyo3(get)]
    pub matched_prefix_len: Option<usize>,
    /// Captured route or parameterized-mount `(name, value)` pairs.
    #[pyo3(get)]
    pub params: Vec<(String, String)>,
    /// Sorted allowed HTTP methods when `kind == "method_not_allowed"`.
    #[pyo3(get)]
    pub allowed_methods: Vec<String>,
}

impl PyRouteMatchResult {
    fn from_resolution(resolution: RouteResolution<'_>) -> Self {
        match resolution {
            RouteResolution::Matched(matched) => {
                let handler_id = matched.handler_id;
                let is_mount = handler_id >= MOUNT_HANDLER_BASE;
                let mount_index = is_mount.then(|| (handler_id - MOUNT_HANDLER_BASE) as usize);
                let matched_prefix_len = if is_mount {
                    matched.matched_prefix_len
                } else {
                    None
                };
                let params = matched
                    .params
                    .iter()
                    .map(|(k, v)| (k.to_owned(), v.to_owned()))
                    .collect();
                Self {
                    kind: "found",
                    handler_id: Some(handler_id),
                    is_mount,
                    mount_index,
                    matched_prefix_len,
                    params,
                    allowed_methods: Vec::new(),
                }
            }
            RouteResolution::MethodNotAllowed(allowed_methods) => Self {
                kind: "method_not_allowed",
                handler_id: None,
                is_mount: false,
                mount_index: None,
                matched_prefix_len: None,
                params: Vec::new(),
                allowed_methods,
            },
            RouteResolution::NotFound => Self {
                kind: "not_found",
                handler_id: None,
                is_mount: false,
                mount_index: None,
                matched_prefix_len: None,
                params: Vec::new(),
                allowed_methods: Vec::new(),
            },
        }
    }
}

#[pymethods]
impl PyRouteMatchResult {
    fn __repr__(&self) -> String {
        format!(
            "RouteMatchResult(kind={:?}, handler_id={:?}, is_mount={}, mount_index={:?}, matched_prefix_len={:?}, params={:?}, allowed_methods={:?})",
            self.kind,
            self.handler_id,
            self.is_mount,
            self.mount_index,
            self.matched_prefix_len,
            self.params,
            self.allowed_methods,
        )
    }
}

/// Thread-safe PyO3 wrapper around `vertebra_core::router::Router`.
///
/// Uses `std::sync::RwLock` so callers can register routes and mounts incrementally
/// before serving while allowing concurrent lock-shared resolution under free-threaded
/// Python 3.14t/3.15t.
#[pyclass(name = "Router", frozen, immutable_type)]
pub struct PyRouter {
    inner: RwLock<CoreRouter>,
}

impl Default for PyRouter {
    fn default() -> Self {
        Self::new()
    }
}

#[pymethods]
impl PyRouter {
    /// Create an empty router.
    #[new]
    pub fn new() -> Self {
        Self {
            inner: RwLock::new(CoreRouter::new()),
        }
    }

    /// Register a route for `method` and `path` targeting `handler_id`.
    pub fn add_route(&self, method: &str, path: &str, handler_id: u64) -> PyResult<()> {
        let mut router = self.inner.write().unwrap_or_else(PoisonError::into_inner);
        router
            .add_route(method, path, handler_id)
            .map_err(|err| PyValueError::new_err(err.to_string()))
    }

    /// Register a static or typed parameterized mount prefix at `mount_index`.
    pub fn add_mount(&self, prefix: &str, mount_index: usize) -> PyResult<()> {
        let mut router = self.inner.write().unwrap_or_else(PoisonError::into_inner);
        router
            .add_mount(prefix, mount_index)
            .map_err(|err| PyValueError::new_err(err.to_string()))
    }

    /// Resolve `method` and `path` against registered routes and mounts.
    pub fn resolve(&self, method: &str, path: &str) -> PyRouteMatchResult {
        let router = self.inner.read().unwrap_or_else(PoisonError::into_inner);
        PyRouteMatchResult::from_resolution(router.resolve_str(method, path))
    }

    /// Return sorted HTTP methods whose parent routes match `path`.
    pub fn allowed_methods(&self, path: &str) -> Vec<String> {
        let router = self.inner.read().unwrap_or_else(PoisonError::into_inner);
        router.allowed_methods(path)
    }

    /// Return the number of registered non-mount routes.
    #[getter]
    pub fn route_count(&self) -> usize {
        let router = self.inner.read().unwrap_or_else(PoisonError::into_inner);
        router.route_count()
    }

    /// Return the number of registered mounts.
    #[getter]
    pub fn mount_count(&self) -> usize {
        let router = self.inner.read().unwrap_or_else(PoisonError::into_inner);
        router.mount_count()
    }
}

/// Normalize a request path following Litestar path normalization rules.
#[pyfunction]
#[pyo3(name = "normalize_request_path")]
pub fn normalize_request_path_py(path: &str) -> String {
    normalize_request_path(path).into_owned()
}

#[cfg(test)]
mod tests {
    use super::*;
    use vertebra_core::router::mount_handler_id;

    #[test]
    fn router_resolves_routes_params_and_method_not_allowed() {
        let router = PyRouter::new();
        router.add_route("GET", "/users/{id:int}", 101).unwrap();
        router.add_route("POST", "/users/{id:int}", 102).unwrap();
        router.add_route("PROPFIND", "/dav/{*rest}", 103).unwrap();

        assert_eq!(router.route_count(), 3);
        assert_eq!(router.mount_count(), 0);

        let hit = router.resolve("GET", "//users//42/");
        assert_eq!(hit.kind, "found");
        assert_eq!(hit.handler_id, Some(101));
        assert!(!hit.is_mount);
        assert_eq!(hit.mount_index, None);
        assert_eq!(hit.matched_prefix_len, None);
        assert_eq!(hit.params, vec![("id".to_owned(), "42".to_owned())]);
        assert!(hit.allowed_methods.is_empty());

        let custom = router.resolve("PROPFIND", "/dav/a/b.txt");
        assert_eq!(custom.kind, "found");
        assert_eq!(custom.handler_id, Some(103));
        assert_eq!(
            custom.params,
            vec![("rest".to_owned(), "a/b.txt".to_owned())]
        );

        let mna = router.resolve("DELETE", "/users/42");
        assert_eq!(mna.kind, "method_not_allowed");
        assert_eq!(mna.handler_id, None);
        assert!(!mna.is_mount);
        assert_eq!(
            mna.allowed_methods,
            vec!["GET".to_owned(), "POST".to_owned()]
        );
        assert_eq!(
            router.allowed_methods("//users//42/"),
            vec!["GET".to_owned(), "POST".to_owned()]
        );

        let miss = router.resolve("GET", "/missing");
        assert_eq!(miss.kind, "not_found");
        assert_eq!(miss.handler_id, None);
        assert!(miss.allowed_methods.is_empty());
    }

    #[test]
    fn router_resolves_static_and_parameterized_mounts_with_prefix_len() {
        let router = PyRouter::new();
        router.add_mount("/admin", 0).unwrap();
        router.add_mount("/tenants/{tenant_id:int}", 3).unwrap();
        assert_eq!(router.mount_count(), 2);

        let static_hit = router.resolve("GET", "/admin/dashboard");
        assert_eq!(static_hit.kind, "found");
        assert_eq!(static_hit.handler_id, Some(mount_handler_id(0)));
        assert!(static_hit.is_mount);
        assert_eq!(static_hit.mount_index, Some(0));
        assert_eq!(static_hit.matched_prefix_len, Some("/admin".len()));
        assert!(static_hit.params.is_empty());

        let param_hit = router.resolve("POST", "//tenants//9876/orders/1");
        assert_eq!(param_hit.kind, "found");
        assert_eq!(param_hit.handler_id, Some(mount_handler_id(3)));
        assert!(param_hit.is_mount);
        assert_eq!(param_hit.mount_index, Some(3));
        assert_eq!(param_hit.matched_prefix_len, Some("/tenants/9876".len()));
        assert_eq!(
            param_hit.params,
            vec![("tenant_id".to_owned(), "9876".to_owned())]
        );

        let non_int = router.resolve("GET", "/tenants/abc/orders");
        assert_eq!(non_int.kind, "not_found");
    }

    #[test]
    fn router_rejects_conflicting_routes_and_malformed_mounts_as_value_error() {
        Python::attach(|py| {
            let router = PyRouter::new();
            router.add_route("GET", "/items/{id}", 1).unwrap();
            let dup = router
                .add_route("GET", "/items/{other}", 2)
                .expect_err("conflicting route must fail");
            assert!(dup.is_instance_of::<PyValueError>(py));

            for bad_path in [
                "/items/{id:}",
                "/items/{id:bad type}",
                "/items/{id:bad!type}",
            ] {
                let bad_type = router
                    .add_route("GET", bad_path, 3)
                    .expect_err("malformed param type must fail");
                assert!(bad_type.is_instance_of::<PyValueError>(py));
            }

            let bad_mount = router
                .add_mount("/tenants/{*rest}", 0)
                .expect_err("catch-all mount must fail");
            assert!(bad_mount.is_instance_of::<PyValueError>(py));
        });
    }

    #[test]
    fn router_accepts_custom_converter_tags() {
        let router = PyRouter::new();
        router.add_route("GET", "/items/{id:ulid}", 10).unwrap();
        router.add_mount("/tenants/{slug:slug}", 4).unwrap();

        let route_hit = router.resolve("GET", "/items/01ARZ3NDEKTSV4RRFFQ69G5FAV");
        assert_eq!(route_hit.kind, "found");
        assert_eq!(route_hit.handler_id, Some(10));
        assert!(!route_hit.is_mount);
        assert_eq!(
            route_hit.params,
            vec![("id".to_owned(), "01ARZ3NDEKTSV4RRFFQ69G5FAV".to_owned())]
        );

        let mount_hit = router.resolve("GET", "/tenants/acme-corp/orders");
        assert_eq!(mount_hit.kind, "found");
        assert_eq!(mount_hit.handler_id, Some(mount_handler_id(4)));
        assert!(mount_hit.is_mount);
        assert_eq!(mount_hit.mount_index, Some(4));
        assert_eq!(
            mount_hit.matched_prefix_len,
            Some("/tenants/acme-corp".len())
        );
        assert_eq!(
            mount_hit.params,
            vec![("slug".to_owned(), "acme-corp".to_owned())]
        );
    }

    #[test]
    fn normalize_request_path_matches_litestar_rules() {
        assert_eq!(normalize_request_path_py(""), "/");
        assert_eq!(normalize_request_path_py("/"), "/");
        assert_eq!(normalize_request_path_py("///"), "/");
        assert_eq!(normalize_request_path_py("/users//42/"), "/users/42");
        assert_eq!(
            normalize_request_path_py("//api///v1//items///"),
            "/api/v1/items"
        );
    }

    #[test]
    fn python_seam_exposes_router_and_match_result_attributes() {
        Python::attach(|py| {
            let module = PyModule::new(py, "_vertebra_router_seam").expect("create test module");
            module
                .add(
                    "DISCOVERY_HANDLER_ID",
                    vertebra_core::router::DISCOVERY_HANDLER_ID,
                )
                .unwrap();
            module
                .add("MOUNT_HANDLER_BASE", MOUNT_HANDLER_BASE)
                .unwrap();
            module.add_class::<PyRouter>().unwrap();
            module.add_class::<PyRouteMatchResult>().unwrap();
            module
                .add_function(wrap_pyfunction!(normalize_request_path_py, &module).unwrap())
                .unwrap();

            let router_cls = module.getattr("Router").unwrap();
            let router = router_cls.call0().unwrap();
            router
                .call_method1("add_route", ("GET", "/users/{id:int}", 7u64))
                .unwrap();
            router
                .call_method1("add_mount", ("/tenants/{tenant_id:int}", 2usize))
                .unwrap();

            assert_eq!(
                router
                    .getattr("route_count")
                    .unwrap()
                    .extract::<usize>()
                    .unwrap(),
                1
            );
            assert_eq!(
                router
                    .getattr("mount_count")
                    .unwrap()
                    .extract::<usize>()
                    .unwrap(),
                1
            );

            let hit = router
                .call_method1("resolve", ("GET", "/tenants/55/items"))
                .unwrap();
            assert_eq!(
                hit.getattr("kind").unwrap().extract::<String>().unwrap(),
                "found"
            );
            assert!(hit.getattr("is_mount").unwrap().extract::<bool>().unwrap());
            assert_eq!(
                hit.getattr("mount_index")
                    .unwrap()
                    .extract::<Option<usize>>()
                    .unwrap(),
                Some(2)
            );
            assert_eq!(
                hit.getattr("matched_prefix_len")
                    .unwrap()
                    .extract::<Option<usize>>()
                    .unwrap(),
                Some("/tenants/55".len())
            );
            assert_eq!(
                hit.getattr("params")
                    .unwrap()
                    .extract::<Vec<(String, String)>>()
                    .unwrap(),
                vec![("tenant_id".to_owned(), "55".to_owned())]
            );

            let norm: String = module
                .getattr("normalize_request_path")
                .unwrap()
                .call1(("//a//b/",))
                .unwrap()
                .extract()
                .unwrap();
            assert_eq!(norm, "/a/b");
        });
    }
}
