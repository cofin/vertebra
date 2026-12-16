//! Shared PyO3 client constructor argument validation and BSON document conversion helpers.

use std::sync::Arc;

use pyo3::prelude::*;
use pyo3::types::PyList;

use crate::bson_decode::{DecodeOptions, document_to_py_dict, parse_uuid_representation};
use crate::bson_encode::{py_mapping_to_document, py_seq_to_documents};
use crate::config::{
    DEFAULT_CONNECT_TIMEOUT_MS, DEFAULT_SERVER_SELECTION_TIMEOUT_MS, MongoClientConfig,
};
use crate::engine::MongoEngine;
use crate::error::MongoError;
use crate::tls_ca::resolve_bundled_aws_rds_ca_pem;

/// Shared constructor keyword bundle accepted by `SyncMongoDBClient` and `AsyncMongoDBClient`.
pub(crate) struct ClientArgs<'py> {
    pub(crate) uri: String,
    pub(crate) database: Option<String>,
    pub(crate) app_name: Option<String>,
    pub(crate) username: Option<String>,
    pub(crate) password: Option<String>,
    pub(crate) auth_source: Option<String>,
    pub(crate) auth_mechanism: Option<String>,
    pub(crate) oidc_callback: Option<Bound<'py, PyAny>>,
    pub(crate) server_selection_timeout_ms: u64,
    pub(crate) connect_timeout_ms: Option<u64>,
    pub(crate) socket_timeout_ms: Option<u64>,
    pub(crate) max_pool_size: Option<u32>,
    pub(crate) min_pool_size: Option<u32>,
    pub(crate) max_idle_time_ms: Option<u64>,
    pub(crate) retry_writes: Option<bool>,
    pub(crate) retry_reads: Option<bool>,
    pub(crate) direct_connection: Option<bool>,
    pub(crate) load_balanced: Option<bool>,
    pub(crate) tls: Option<bool>,
    pub(crate) tls_profile: String,
    pub(crate) tls_ca_file: Option<String>,
    pub(crate) tls_ca_pem: Option<String>,
    pub(crate) tls_cert_key_file: Option<String>,
    pub(crate) tls_allow_invalid_certificates: bool,
    pub(crate) tls_allow_invalid_hostnames: bool,
    pub(crate) use_aws_rds_ca: bool,
    pub(crate) preserve_int_types: bool,
    pub(crate) preserve_binary: bool,
    pub(crate) uuid_representation: String,
    pub(crate) gssapi_service_name: Option<String>,
    pub(crate) gssapi_service_realm: Option<String>,
    pub(crate) gssapi_canonicalize_host_name: Option<String>,
}

/// Default `app_name` value exposed on native MongoDB client constructors.
pub(crate) const DEFAULT_APP_NAME: &str = "vertebra-mongodb";

/// Default `tls_profile` value exposed on native MongoDB client constructors.
pub(crate) const DEFAULT_TLS_PROFILE: &str = "compatible";

/// Default `uuid_representation` value exposed on native MongoDB client constructors.
pub(crate) const DEFAULT_UUID_REPRESENTATION: &str = "standard";

/// Re-export constructor timeout defaults for `#[pyo3(signature = ...)]`.
pub(crate) const DEFAULT_CLIENT_SERVER_SELECTION_TIMEOUT_MS: u64 =
    DEFAULT_SERVER_SELECTION_TIMEOUT_MS;
pub(crate) const DEFAULT_CLIENT_CONNECT_TIMEOUT_MS: u64 = DEFAULT_CONNECT_TIMEOUT_MS;

/// Validate and convert [`ClientArgs`] into a [`MongoClientConfig`] while attached to Python.
pub(crate) fn build_config(py: Python<'_>, args: ClientArgs<'_>) -> PyResult<MongoClientConfig> {
    let oidc_callback = match args.oidc_callback {
        Some(cb) if !cb.is_none() => {
            if !cb.is_callable() {
                return Err(MongoError::config("oidc_callback must be callable").to_py_err(py));
            }
            Some(Arc::new(cb.unbind()))
        }
        _ => None,
    };

    let uuid_standard =
        parse_uuid_representation(&args.uuid_representation).map_err(|e| e.to_py_err(py))?;

    let mut tls = args.tls;
    let mut tls_ca_pem = args.tls_ca_pem;
    if args.use_aws_rds_ca && args.tls_ca_file.is_none() && tls_ca_pem.is_none() {
        let pem = resolve_bundled_aws_rds_ca_pem(py).map_err(|e| e.to_py_err(py))?;
        tls_ca_pem = Some(pem);
        if tls.is_none() {
            tls = Some(true);
        }
    }

    let config = MongoClientConfig {
        uri: args.uri,
        default_database: args.database,
        app_name: args.app_name,
        username: args.username,
        password: args.password,
        auth_source: args.auth_source,
        auth_mechanism: args.auth_mechanism,
        gssapi_service_name: args.gssapi_service_name,
        gssapi_service_realm: args.gssapi_service_realm,
        gssapi_canonicalize_host_name: args.gssapi_canonicalize_host_name,
        oidc_callback,
        server_selection_timeout_ms: args.server_selection_timeout_ms,
        connect_timeout_ms: args.connect_timeout_ms,
        socket_timeout_ms: args.socket_timeout_ms,
        max_pool_size: args.max_pool_size,
        min_pool_size: args.min_pool_size,
        max_idle_time_ms: args.max_idle_time_ms,
        retry_writes: args.retry_writes,
        retry_reads: args.retry_reads,
        direct_connection: args.direct_connection,
        load_balanced: args.load_balanced,
        tls,
        tls_profile: args.tls_profile,
        tls_ca_file: args.tls_ca_file,
        tls_ca_pem,
        tls_cert_key_file: args.tls_cert_key_file,
        tls_allow_invalid_certificates: args.tls_allow_invalid_certificates,
        tls_allow_invalid_hostnames: args.tls_allow_invalid_hostnames,
        decode_options: DecodeOptions {
            preserve_int_types: args.preserve_int_types,
            preserve_binary: args.preserve_binary,
            uuid_standard,
        },
    };
    config.validate().map_err(|e| e.to_py_err(py))?;
    Ok(config)
}

/// Validate [`ClientArgs`] and construct a shared [`MongoEngine`] without network I/O.
pub(crate) fn build_engine(py: Python<'_>, args: ClientArgs<'_>) -> PyResult<Arc<MongoEngine>> {
    let config = build_config(py, args)?;
    let engine = MongoEngine::new(config).map_err(|e| e.to_py_err(py))?;
    Ok(Arc::new(engine))
}

/// Convert a required Python mapping into an owned [`bson::Document`].
pub(crate) fn required_document(obj: &Bound<'_, PyAny>) -> PyResult<bson::Document> {
    py_mapping_to_document(obj).map_err(|e| e.to_py_err(obj.py()))
}

/// Convert an optional Python mapping into an owned [`bson::Document`], defaulting `None` to `{}`.
pub(crate) fn filter_or_empty(obj: Option<&Bound<'_, PyAny>>) -> PyResult<bson::Document> {
    match obj {
        Some(bound) if !bound.is_none() => {
            py_mapping_to_document(bound).map_err(|e| e.to_py_err(bound.py()))
        }
        _ => Ok(bson::Document::new()),
    }
}

/// Convert an optional Python mapping into `Option<bson::Document>`.
pub(crate) fn optional_document(
    obj: Option<&Bound<'_, PyAny>>,
) -> PyResult<Option<bson::Document>> {
    match obj {
        Some(bound) if !bound.is_none() => py_mapping_to_document(bound)
            .map(Some)
            .map_err(|e| e.to_py_err(bound.py())),
        _ => Ok(None),
    }
}

/// Convert a Python sequence of stage mappings into `Vec<bson::Document>`.
pub(crate) fn pipeline(obj: &Bound<'_, PyAny>) -> PyResult<Vec<bson::Document>> {
    py_seq_to_documents(obj).map_err(|e| e.to_py_err(obj.py()))
}

/// Convert a slice of owned [`bson::Document`] values into a Python `list[dict]`.
pub(crate) fn docs_to_py_list(
    py: Python<'_>,
    docs: &[bson::Document],
    opts: DecodeOptions,
) -> PyResult<Py<PyList>> {
    let list = PyList::empty(py);
    for doc in docs {
        let dict = document_to_py_dict(py, doc, opts)?;
        list.append(dict)?;
    }
    Ok(list.unbind())
}

#[cfg(test)]
mod tests {
    use super::*;
    use pyo3::types::{PyDict, PyInt};
    use vertebra_db::py_errors::resolve_db_exceptions;

    fn default_args<'py>(uri: &str) -> ClientArgs<'py> {
        ClientArgs {
            uri: uri.to_string(),
            database: None,
            app_name: Some(DEFAULT_APP_NAME.to_string()),
            username: None,
            password: None,
            auth_source: None,
            auth_mechanism: None,
            oidc_callback: None,
            server_selection_timeout_ms: DEFAULT_CLIENT_SERVER_SELECTION_TIMEOUT_MS,
            connect_timeout_ms: Some(DEFAULT_CLIENT_CONNECT_TIMEOUT_MS),
            socket_timeout_ms: None,
            max_pool_size: None,
            min_pool_size: None,
            max_idle_time_ms: None,
            retry_writes: None,
            retry_reads: None,
            direct_connection: None,
            load_balanced: None,
            tls: None,
            tls_profile: DEFAULT_TLS_PROFILE.to_string(),
            tls_ca_file: None,
            tls_ca_pem: None,
            tls_cert_key_file: None,
            tls_allow_invalid_certificates: false,
            tls_allow_invalid_hostnames: false,
            use_aws_rds_ca: false,
            preserve_int_types: false,
            preserve_binary: false,
            uuid_representation: DEFAULT_UUID_REPRESENTATION.to_string(),
            gssapi_service_name: None,
            gssapi_service_realm: None,
            gssapi_canonicalize_host_name: None,
        }
    }

    #[test]
    fn test_valid_build_redacts_password() {
        Python::attach(|py| {
            let engine = build_engine(py, default_args("mongodb://u:p@127.0.0.1:1/app"))
                .expect("valid build_engine");
            let redacted = engine.redacted_uri();
            assert!(!redacted.contains(":p@"));
            assert_eq!(redacted, "mongodb://u:***@127.0.0.1:1/app");
        });
    }

    #[test]
    fn test_bad_uri_rejected() {
        Python::attach(|py| {
            let types = resolve_db_exceptions(py).expect("resolve db exceptions");
            let err = match build_engine(py, default_args("http://localhost")) {
                Ok(_) => panic!("bad URI must fail"),
                Err(err) => err,
            };
            assert!(err.is_instance(py, types.improper_configuration.bind(py)));
        });
    }

    #[test]
    fn test_non_callable_oidc_rejected() {
        Python::attach(|py| {
            let types = resolve_db_exceptions(py).expect("resolve db exceptions");
            let mut args = default_args("mongodb://127.0.0.1:1/app");
            args.oidc_callback = Some(PyInt::new(py, 123).into_any());
            let err = match build_engine(py, args) {
                Ok(_) => panic!("non-callable oidc_callback must fail"),
                Err(err) => err,
            };
            assert!(err.is_instance(py, types.improper_configuration.bind(py)));
        });
    }

    #[test]
    fn test_bad_uuid_representation_rejected() {
        Python::attach(|py| {
            let types = resolve_db_exceptions(py).expect("resolve db exceptions");
            let mut args = default_args("mongodb://127.0.0.1:1/app");
            args.uuid_representation = "java".to_string();
            let err = match build_engine(py, args) {
                Ok(_) => panic!("bad uuid_representation must fail"),
                Err(err) => err,
            };
            assert!(err.is_instance(py, types.improper_configuration.bind(py)));
        });
    }

    #[test]
    fn test_gssapi_args_forwarded_and_validated() {
        Python::attach(|py| {
            let types = resolve_db_exceptions(py).expect("resolve db exceptions");

            let mut args = default_args("mongodb://127.0.0.1:1/app");
            args.gssapi_service_name = Some("mongodb".to_string());
            args.gssapi_service_realm = Some("EXAMPLE.COM".to_string());
            args.gssapi_canonicalize_host_name = Some("forwardAndReverse".to_string());
            let cfg = build_config(py, args).expect("valid GSSAPI properties");
            assert_eq!(cfg.gssapi_service_name.as_deref(), Some("mongodb"));
            assert_eq!(cfg.gssapi_service_realm.as_deref(), Some("EXAMPLE.COM"));
            assert_eq!(
                cfg.gssapi_canonicalize_host_name.as_deref(),
                Some("forwardAndReverse")
            );

            let mut bad_mode = default_args("mongodb://127.0.0.1:1/app");
            bad_mode.gssapi_canonicalize_host_name = Some("invalid".to_string());
            let err = match build_engine(py, bad_mode) {
                Ok(_) => panic!("invalid gssapi_canonicalize_host_name must fail"),
                Err(err) => err,
            };
            assert!(err.is_instance(py, types.improper_configuration.bind(py)));
        });
    }

    #[test]
    fn test_use_aws_rds_ca_populates_tls_ca_pem() {
        Python::attach(|py| {
            if py.import("vertebra._vertebra").is_err() {
                return;
            }
            let mut args = default_args("mongodb://127.0.0.1:1/app");
            args.use_aws_rds_ca = true;
            let cfg = build_config(py, args).expect("build_config with use_aws_rds_ca");
            assert_eq!(cfg.tls, Some(true));
            assert!(
                cfg.tls_ca_pem
                    .as_deref()
                    .is_some_and(|pem| pem.contains("BEGIN CERTIFICATE"))
            );
        });
    }

    #[test]
    fn test_filter_and_document_helpers() {
        Python::attach(|py| {
            let empty = filter_or_empty(None).expect("None yields empty doc");
            assert!(empty.is_empty());

            let dict = PyDict::new(py);
            dict.set_item("a", 1i32).unwrap();
            let parsed = filter_or_empty(Some(dict.as_any())).expect("dict yields {a: 1}");
            assert_eq!(parsed.get_i32("a").unwrap(), 1);

            assert!(optional_document(None).unwrap().is_none());
            assert_eq!(
                optional_document(Some(dict.as_any()))
                    .unwrap()
                    .unwrap()
                    .get_i32("a")
                    .unwrap(),
                1
            );
        });
    }
}
