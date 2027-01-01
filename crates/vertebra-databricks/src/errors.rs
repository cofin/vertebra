//! Native Databricks error taxonomy, secret redaction, and canonical `vertebra._vertebra` exception mapping.

#[cfg(feature = "pyo3")]
use pyo3::prelude::*;
#[cfg(feature = "pyo3")]
use pyo3::types::PyType;
#[cfg(feature = "pyo3")]
use vertebra_db::py_errors::{DbPyExceptionTypes, instantiate_db_exc, resolve_db_exceptions};

/// Error returned by Databricks REST v2.0, Thrift over HTTP, Arrow SHM, and token operations.
#[derive(Debug, thiserror::Error)]
pub enum DatabricksError {
    #[error("authentication error: {0}")]
    Auth(String),

    #[error("Databricks API error (HTTP {status}): {message}")]
    Api {
        status: u16,
        error_code: Option<String>,
        message: String,
        sqlstate: Option<String>,
        statement_id: Option<String>,
    },

    #[error("HTTP transport error: {0}")]
    Http(String),

    #[error("Databricks Thrift error: {message}")]
    Thrift {
        message: String,
        sqlstate: Option<String>,
        error_code: Option<i32>,
    },

    #[error("query cancelled: {0}")]
    Cancelled(String),

    #[error("query timed out: {0}")]
    Timeout(String),

    #[error("invalid argument: {0}")]
    InvalidArgument(String),

    #[error("codec error: {0}")]
    Codec(String),

    #[error("shared memory error: {0}")]
    Shm(String),

    #[error("Databricks client is closed")]
    Closed,
}

const SECRET_QUERY_KEYS: &[&str] = &[
    "x-amz-signature",
    "x-amz-security-token",
    "x-amz-credential",
    "x-goog-signature",
    "sig",
    "se",
];

#[inline]
fn is_token_delimiter(b: u8) -> bool {
    b.is_ascii_whitespace() || matches!(b, b'"' | b'\'' | b',' | b';' | b')' | b']' | b'}')
}

#[inline]
fn is_query_value_delimiter(b: u8) -> bool {
    b == b'&' || b == b'#' || is_token_delimiter(b)
}

fn redact_bearer_tokens(input: &str) -> String {
    let bytes = input.as_bytes();
    let mut out = String::with_capacity(input.len());
    let mut i = 0usize;

    while i < bytes.len() {
        let word_boundary =
            i == 0 || (!bytes[i - 1].is_ascii_alphanumeric() && bytes[i - 1] != b'_');
        if word_boundary && i + 6 <= bytes.len() && bytes[i..i + 6].eq_ignore_ascii_case(b"bearer")
        {
            let mut ws = i + 6;
            while ws < bytes.len() && (bytes[ws] == b' ' || bytes[ws] == b'\t') {
                ws += 1;
            }
            if ws > i + 6 && ws < bytes.len() && !is_token_delimiter(bytes[ws]) {
                let mut end = ws;
                while end < bytes.len() && !is_token_delimiter(bytes[end]) {
                    end += 1;
                }
                out.push_str("Bearer [REDACTED]");
                i = end;
                continue;
            }
        }

        let ch = input[i..].chars().next().expect("valid UTF-8 boundary");
        out.push(ch);
        i += ch.len_utf8();
    }

    out
}

fn redact_secret_query_params(input: &str) -> String {
    let bytes = input.as_bytes();
    let mut out = String::with_capacity(input.len());
    let mut i = 0usize;

    while i < bytes.len() {
        if (bytes[i] == b'?' || bytes[i] == b'&') && i + 1 < bytes.len() {
            let key_start = i + 1;
            let mut eq_pos = key_start;
            while eq_pos < bytes.len()
                && bytes[eq_pos] != b'='
                && !is_query_value_delimiter(bytes[eq_pos])
            {
                eq_pos += 1;
            }
            if eq_pos > key_start && eq_pos < bytes.len() && bytes[eq_pos] == b'=' {
                let key = &input[key_start..eq_pos];
                if SECRET_QUERY_KEYS
                    .iter()
                    .any(|secret| key.eq_ignore_ascii_case(secret))
                {
                    let mut val_end = eq_pos + 1;
                    while val_end < bytes.len() && !is_query_value_delimiter(bytes[val_end]) {
                        val_end += 1;
                    }
                    out.push(bytes[i] as char);
                    out.push_str(key);
                    out.push_str("=[REDACTED]");
                    i = val_end;
                    continue;
                }
            }
        }

        let ch = input[i..].chars().next().expect("valid UTF-8 boundary");
        out.push(ch);
        i += ch.len_utf8();
    }

    out
}

/// Redact bearer credentials and presigned cloud-storage URL signature query parameters.
pub fn sanitize_secret_text(input: &str) -> String {
    let without_bearer = redact_bearer_tokens(input);
    redact_secret_query_params(&without_bearer)
}

#[cfg(feature = "pyo3")]
fn classify_sqlstate<'a>(
    types: &'a DbPyExceptionTypes,
    sqlstate: Option<&str>,
) -> Option<(&'a Py<PyType>, bool)> {
    let code = sqlstate?.trim();
    if code.starts_with("08") {
        return Some((&types.connection_failure, true));
    }
    if code == "57014" || code.eq_ignore_ascii_case("HYT00") || code.eq_ignore_ascii_case("HYT01") {
        return Some((&types.operational, true));
    }
    if code.starts_with("42") {
        Some((&types.programming, false))
    } else if code.starts_with("22") {
        Some((&types.data, false))
    } else if code.starts_with("23") {
        Some((&types.integrity, false))
    } else {
        None
    }
}

#[cfg(feature = "pyo3")]
fn classify_thrift_message<'a>(
    types: &'a DbPyExceptionTypes,
    message: &str,
) -> (&'a Py<PyType>, bool) {
    let lower = message.to_ascii_lowercase();
    if lower.contains("connection reset")
        || lower.contains("broken pipe")
        || lower.contains("unexpected eof")
    {
        (&types.connection_failure, true)
    } else if lower.contains("timeout") || lower.contains("timed out") {
        (&types.operational, true)
    } else {
        (&types.database, false)
    }
}

#[cfg(feature = "pyo3")]
enum ErrorCodeAttr {
    None,
    Str(String),
    Int(i32),
}

#[cfg(feature = "pyo3")]
fn attach_databricks_attrs(
    py: Python<'_>,
    err: PyErr,
    http_status: Option<u16>,
    error_code: ErrorCodeAttr,
    statement_id: Option<&str>,
) -> PyErr {
    let val = err.value(py);
    let status_res = match http_status {
        Some(status) => val.setattr("http_status", status),
        None => val.setattr("http_status", py.None()),
    };
    let code_res = match error_code {
        ErrorCodeAttr::None => val.setattr("error_code", py.None()),
        ErrorCodeAttr::Str(code) => val.setattr("error_code", code),
        ErrorCodeAttr::Int(code) => val.setattr("error_code", code),
    };
    let stmt_res = match statement_id {
        Some(id) => val.setattr("statement_id", id),
        None => val.setattr("statement_id", py.None()),
    };
    if let Err(attr_err) = status_res.and(code_res).and(stmt_res) {
        return attr_err;
    }
    err
}

#[cfg(feature = "pyo3")]
fn databricks_error_with(
    py: Python<'_>,
    types: &DbPyExceptionTypes,
    err: DatabricksError,
) -> PyErr {
    match err {
        DatabricksError::Auth(message) => {
            let sanitized = sanitize_secret_text(&message);
            let py_err = instantiate_db_exc(py, &types.operational, &sanitized, None, None, false);
            attach_databricks_attrs(py, py_err, None, ErrorCodeAttr::None, None)
        }
        DatabricksError::Api {
            status,
            error_code,
            message,
            sqlstate,
            statement_id,
        } => {
            let (ty, is_transient) =
                classify_sqlstate(types, sqlstate.as_deref()).unwrap_or(match status {
                    401 | 403 => (&types.operational, false),
                    408 | 429 | 500 | 502 | 503 | 504 => (&types.operational, true),
                    400 | 404 => (&types.programming, false),
                    _ => (&types.database, false),
                });
            let sanitized = sanitize_secret_text(&message);
            let py_err =
                instantiate_db_exc(py, ty, &sanitized, sqlstate.as_deref(), None, is_transient);
            let code_attr = match error_code {
                Some(code) => ErrorCodeAttr::Str(sanitize_secret_text(&code)),
                None => ErrorCodeAttr::None,
            };
            attach_databricks_attrs(py, py_err, Some(status), code_attr, statement_id.as_deref())
        }
        DatabricksError::Http(message) => {
            let sanitized = sanitize_secret_text(&message);
            let py_err =
                instantiate_db_exc(py, &types.connection_failure, &sanitized, None, None, true);
            attach_databricks_attrs(py, py_err, None, ErrorCodeAttr::None, None)
        }
        DatabricksError::Thrift {
            message,
            sqlstate,
            error_code,
        } => {
            let has_sqlstate = sqlstate.as_deref().is_some_and(|s| !s.trim().is_empty());
            let (ty, is_transient) =
                classify_sqlstate(types, sqlstate.as_deref()).unwrap_or_else(|| {
                    if has_sqlstate {
                        (&types.database, false)
                    } else {
                        classify_thrift_message(types, &message)
                    }
                });
            let sanitized = sanitize_secret_text(&message);
            let py_err = instantiate_db_exc(
                py,
                ty,
                &sanitized,
                sqlstate.as_deref(),
                error_code.map(i64::from),
                is_transient,
            );
            let code_attr = match error_code {
                Some(code) => ErrorCodeAttr::Int(code),
                None => ErrorCodeAttr::None,
            };
            attach_databricks_attrs(py, py_err, None, code_attr, None)
        }
        DatabricksError::Cancelled(message) => {
            let sanitized = sanitize_secret_text(&message);
            let py_err = instantiate_db_exc(
                py,
                &types.query_cancelled,
                &sanitized,
                Some("57014"),
                None,
                false,
            );
            attach_databricks_attrs(py, py_err, None, ErrorCodeAttr::None, None)
        }
        DatabricksError::Timeout(message) => {
            let sanitized = sanitize_secret_text(&message);
            let py_err = instantiate_db_exc(
                py,
                &types.operational,
                &sanitized,
                Some("57014"),
                None,
                true,
            );
            attach_databricks_attrs(py, py_err, None, ErrorCodeAttr::None, None)
        }
        DatabricksError::InvalidArgument(message) => {
            let sanitized = sanitize_secret_text(&message);
            let py_err = instantiate_db_exc(py, &types.interface, &sanitized, None, None, false);
            attach_databricks_attrs(py, py_err, None, ErrorCodeAttr::None, None)
        }
        DatabricksError::Codec(message) => {
            let sanitized = sanitize_secret_text(&message);
            let py_err = instantiate_db_exc(py, &types.data, &sanitized, None, None, false);
            attach_databricks_attrs(py, py_err, None, ErrorCodeAttr::None, None)
        }
        DatabricksError::Shm(message) => {
            let sanitized = sanitize_secret_text(&message);
            let py_err = instantiate_db_exc(py, &types.database, &sanitized, None, None, false);
            attach_databricks_attrs(py, py_err, None, ErrorCodeAttr::None, None)
        }
        DatabricksError::Closed => {
            let py_err = instantiate_db_exc(
                py,
                &types.interface,
                "Databricks client is closed",
                None,
                None,
                false,
            );
            attach_databricks_attrs(py, py_err, None, ErrorCodeAttr::None, None)
        }
    }
}

/// Convert a [`DatabricksError`] into a canonical `vertebra._vertebra` Python exception.
#[cfg(feature = "pyo3")]
pub fn databricks_error_to_py(py: Python<'_>, err: DatabricksError) -> PyErr {
    match resolve_db_exceptions(py) {
        Ok(types) => databricks_error_with(py, types, err),
        Err(resolve_err) => resolve_err,
    }
}

#[cfg(test)]
mod tests {
    #[cfg(feature = "pyo3")]
    use pyo3::prelude::*;
    #[cfg(feature = "pyo3")]
    use vertebra_db::py_errors::resolve_db_exceptions;

    use super::sanitize_secret_text;
    #[cfg(feature = "pyo3")]
    use super::{DatabricksError, databricks_error_to_py};

    #[test]
    fn sanitize_redacts_bearer_tokens_and_url_signatures() {
        let text = "Authorization: Bearer dapi1234 and bearer xyz_token on \
            https://storage.example.com/bucket/chunk-0?X-Amz-Signature=deadbeef&X-Amz-Security-Token=tok99&X-Amz-Credential=cred&X-Goog-Signature=gsig&sig=azsig&se=2026-12-08T00:00:00Z&part=1";
        let sanitized = sanitize_secret_text(text);

        assert!(!sanitized.contains("dapi1234"));
        assert!(!sanitized.contains("xyz_token"));
        assert!(!sanitized.contains("deadbeef"));
        assert!(!sanitized.contains("tok99"));
        assert!(!sanitized.contains("=cred"));
        assert!(!sanitized.contains("gsig"));
        assert!(!sanitized.contains("azsig"));
        assert!(!sanitized.contains("2026-12-08"));

        assert!(sanitized.contains("Bearer [REDACTED]"));
        assert!(sanitized.contains("https://storage.example.com/bucket/chunk-0?"));
        assert!(sanitized.contains("X-Amz-Signature=[REDACTED]"));
        assert!(sanitized.contains("X-Amz-Security-Token=[REDACTED]"));
        assert!(sanitized.contains("X-Amz-Credential=[REDACTED]"));
        assert!(sanitized.contains("X-Goog-Signature=[REDACTED]"));
        assert!(sanitized.contains("sig=[REDACTED]"));
        assert!(sanitized.contains("se=[REDACTED]"));
        assert!(sanitized.contains("&part=1"));
    }

    #[cfg(feature = "pyo3")]
    #[test]
    fn maps_every_error_variant_and_sets_attributes() {
        Python::initialize();
        Python::attach(|py| {
            let types = resolve_db_exceptions(py).expect("resolve exception types");

            let auth =
                databricks_error_to_py(py, DatabricksError::Auth("bad Bearer dapi_secret".into()));
            assert!(auth.is_instance(py, types.operational.bind(py)));
            let auth_val = auth.value(py);
            assert!(!auth_val.to_string().contains("dapi_secret"));
            assert!(auth_val.to_string().contains("Bearer [REDACTED]"));
            assert!(
                !auth_val
                    .getattr("is_transient")
                    .unwrap()
                    .extract::<bool>()
                    .unwrap()
            );
            assert!(auth_val.getattr("http_status").unwrap().is_none());
            assert!(auth_val.getattr("error_code").unwrap().is_none());
            assert!(auth_val.getattr("statement_id").unwrap().is_none());

            let api_401 = databricks_error_to_py(
                py,
                DatabricksError::Api {
                    status: 401,
                    error_code: Some("UNAUTHENTICATED".into()),
                    message: "unauthorized".into(),
                    sqlstate: None,
                    statement_id: Some("stmt-1".into()),
                },
            );
            assert!(api_401.is_instance(py, types.operational.bind(py)));
            assert!(
                !api_401
                    .value(py)
                    .getattr("is_transient")
                    .unwrap()
                    .extract::<bool>()
                    .unwrap()
            );
            assert_eq!(
                api_401
                    .value(py)
                    .getattr("http_status")
                    .unwrap()
                    .extract::<Option<u16>>()
                    .unwrap(),
                Some(401)
            );
            assert_eq!(
                api_401
                    .value(py)
                    .getattr("error_code")
                    .unwrap()
                    .extract::<Option<String>>()
                    .unwrap()
                    .as_deref(),
                Some("UNAUTHENTICATED")
            );
            assert_eq!(
                api_401
                    .value(py)
                    .getattr("statement_id")
                    .unwrap()
                    .extract::<Option<String>>()
                    .unwrap()
                    .as_deref(),
                Some("stmt-1")
            );

            let api_503 = databricks_error_to_py(
                py,
                DatabricksError::Api {
                    status: 503,
                    error_code: Some("TEMPORARILY_UNAVAILABLE".into()),
                    message: "warehouse starting".into(),
                    sqlstate: None,
                    statement_id: None,
                },
            );
            assert!(api_503.is_instance(py, types.operational.bind(py)));
            assert!(
                api_503
                    .value(py)
                    .getattr("is_transient")
                    .unwrap()
                    .extract::<bool>()
                    .unwrap()
            );

            let api_sqlstate_wins = databricks_error_to_py(
                py,
                DatabricksError::Api {
                    status: 500,
                    error_code: Some("BAD_REQUEST".into()),
                    message: "table missing".into(),
                    sqlstate: Some("42P01".into()),
                    statement_id: Some("stmt-2".into()),
                },
            );
            assert!(api_sqlstate_wins.is_instance(py, types.programming.bind(py)));
            assert!(
                !api_sqlstate_wins
                    .value(py)
                    .getattr("is_transient")
                    .unwrap()
                    .extract::<bool>()
                    .unwrap()
            );
            assert_eq!(
                api_sqlstate_wins
                    .value(py)
                    .getattr("sqlstate")
                    .unwrap()
                    .extract::<Option<String>>()
                    .unwrap()
                    .as_deref(),
                Some("42P01")
            );

            let api_400 = databricks_error_to_py(
                py,
                DatabricksError::Api {
                    status: 400,
                    error_code: None,
                    message: "bad query".into(),
                    sqlstate: None,
                    statement_id: None,
                },
            );
            assert!(api_400.is_instance(py, types.programming.bind(py)));

            let api_other = databricks_error_to_py(
                py,
                DatabricksError::Api {
                    status: 418,
                    error_code: None,
                    message: "teapot".into(),
                    sqlstate: None,
                    statement_id: None,
                },
            );
            assert!(api_other.is_instance(py, types.database.bind(py)));

            let thrift_22 = databricks_error_to_py(
                py,
                DatabricksError::Thrift {
                    message: "overflow".into(),
                    sqlstate: Some("22003".into()),
                    error_code: Some(1001),
                },
            );
            assert!(thrift_22.is_instance(py, types.data.bind(py)));
            assert_eq!(
                thrift_22
                    .value(py)
                    .getattr("vendor_code")
                    .unwrap()
                    .extract::<Option<i64>>()
                    .unwrap(),
                Some(1001)
            );
            assert_eq!(
                thrift_22
                    .value(py)
                    .getattr("error_code")
                    .unwrap()
                    .extract::<Option<i32>>()
                    .unwrap(),
                Some(1001)
            );

            let thrift_23 = databricks_error_to_py(
                py,
                DatabricksError::Thrift {
                    message: "constraint".into(),
                    sqlstate: Some("23505".into()),
                    error_code: None,
                },
            );
            assert!(thrift_23.is_instance(py, types.integrity.bind(py)));

            let thrift_other = databricks_error_to_py(
                py,
                DatabricksError::Thrift {
                    message: "generic thrift failure".into(),
                    sqlstate: None,
                    error_code: Some(500),
                },
            );
            assert!(thrift_other.is_instance(py, types.database.bind(py)));

            for timeout_state in ["57014", "HYT00", "HYT01", "hyt00"] {
                let thrift_timeout = databricks_error_to_py(
                    py,
                    DatabricksError::Thrift {
                        message: "thrift sqlstate timeout".into(),
                        sqlstate: Some(timeout_state.into()),
                        error_code: None,
                    },
                );
                assert!(thrift_timeout.is_instance(py, types.operational.bind(py)));
                assert!(
                    thrift_timeout
                        .value(py)
                        .getattr("is_transient")
                        .unwrap()
                        .extract::<bool>()
                        .unwrap()
                );
            }

            let cancelled =
                databricks_error_to_py(py, DatabricksError::Cancelled("aborted".into()));
            assert!(cancelled.is_instance(py, types.query_cancelled.bind(py)));
            assert_eq!(
                cancelled
                    .value(py)
                    .getattr("sqlstate")
                    .unwrap()
                    .extract::<Option<String>>()
                    .unwrap()
                    .as_deref(),
                Some("57014")
            );
            assert!(
                !cancelled
                    .value(py)
                    .getattr("is_transient")
                    .unwrap()
                    .extract::<bool>()
                    .unwrap()
            );

            let timeout = databricks_error_to_py(py, DatabricksError::Timeout("timed out".into()));
            assert!(timeout.is_instance(py, types.operational.bind(py)));
            assert_eq!(
                timeout
                    .value(py)
                    .getattr("sqlstate")
                    .unwrap()
                    .extract::<Option<String>>()
                    .unwrap()
                    .as_deref(),
                Some("57014")
            );
            assert!(
                timeout
                    .value(py)
                    .getattr("is_transient")
                    .unwrap()
                    .extract::<bool>()
                    .unwrap()
            );

            let http = databricks_error_to_py(
                py,
                DatabricksError::Http("reset on https://host/p?sig=secret".into()),
            );
            assert!(http.is_instance(py, types.connection_failure.bind(py)));
            assert!(
                http.value(py)
                    .getattr("is_transient")
                    .unwrap()
                    .extract::<bool>()
                    .unwrap()
            );
            assert!(!http.value(py).to_string().contains("sig=secret"));

            let invalid =
                databricks_error_to_py(py, DatabricksError::InvalidArgument("bad path".into()));
            assert!(invalid.is_instance(py, types.interface.bind(py)));

            let closed = databricks_error_to_py(py, DatabricksError::Closed);
            assert!(closed.is_instance(py, types.interface.bind(py)));

            let codec = databricks_error_to_py(py, DatabricksError::Codec("bad int".into()));
            assert!(codec.is_instance(py, types.data.bind(py)));

            let shm = databricks_error_to_py(py, DatabricksError::Shm("oom".into()));
            assert!(shm.is_instance(py, types.database.bind(py)));
        });
    }

    #[cfg(feature = "pyo3")]
    #[test]
    fn thrift_transient_classification_and_sqlstate_precedence() {
        Python::initialize();
        Python::attach(|py| {
            let types = resolve_db_exceptions(py).expect("resolve exception types");

            let class_08 = databricks_error_to_py(
                py,
                DatabricksError::Thrift {
                    message: "socket dropped with Bearer tok_secret_08".into(),
                    sqlstate: Some("08006".into()),
                    error_code: Some(806),
                },
            );
            assert!(class_08.is_instance(py, types.connection_failure.bind(py)));
            let v08 = class_08.value(py);
            assert!(
                v08.getattr("is_transient")
                    .unwrap()
                    .extract::<bool>()
                    .unwrap()
            );
            assert_eq!(
                v08.getattr("sqlstate")
                    .unwrap()
                    .extract::<Option<String>>()
                    .unwrap()
                    .as_deref(),
                Some("08006")
            );
            assert_eq!(
                v08.getattr("vendor_code")
                    .unwrap()
                    .extract::<Option<i64>>()
                    .unwrap(),
                Some(806)
            );
            assert_eq!(
                v08.getattr("error_code")
                    .unwrap()
                    .extract::<Option<i32>>()
                    .unwrap(),
                Some(806)
            );
            assert!(!v08.to_string().contains("tok_secret_08"));

            for timeout_msg in [
                "RPC Timeout waiting for Bearer secret_to",
                "Operation TIMED OUT on gateway",
            ] {
                let err = databricks_error_to_py(
                    py,
                    DatabricksError::Thrift {
                        message: timeout_msg.into(),
                        sqlstate: None,
                        error_code: Some(408),
                    },
                );
                assert!(err.is_instance(py, types.operational.bind(py)));
                let val = err.value(py);
                assert!(
                    val.getattr("is_transient")
                        .unwrap()
                        .extract::<bool>()
                        .unwrap()
                );
                assert_eq!(
                    val.getattr("vendor_code")
                        .unwrap()
                        .extract::<Option<i64>>()
                        .unwrap(),
                    Some(408)
                );
                assert!(!val.to_string().contains("secret_to"));
            }

            for conn_msg in [
                "Connection Reset by peer",
                "write failed: BROKEN PIPE",
                "stream ended with Unexpected EOF",
            ] {
                let err = databricks_error_to_py(
                    py,
                    DatabricksError::Thrift {
                        message: conn_msg.into(),
                        sqlstate: None,
                        error_code: Some(502),
                    },
                );
                assert!(err.is_instance(py, types.connection_failure.bind(py)));
                let val = err.value(py);
                assert!(
                    val.getattr("is_transient")
                        .unwrap()
                        .extract::<bool>()
                        .unwrap()
                );
                assert_eq!(
                    val.getattr("error_code")
                        .unwrap()
                        .extract::<Option<i32>>()
                        .unwrap(),
                    Some(502)
                );
            }

            let syntax_beats_timeout = databricks_error_to_py(
                py,
                DatabricksError::Thrift {
                    message: "syntax error near timeout keyword".into(),
                    sqlstate: Some("42000".into()),
                    error_code: Some(10),
                },
            );
            assert!(syntax_beats_timeout.is_instance(py, types.programming.bind(py)));
            assert!(
                !syntax_beats_timeout
                    .value(py)
                    .getattr("is_transient")
                    .unwrap()
                    .extract::<bool>()
                    .unwrap()
            );

            let unknown_state_blocks_text = databricks_error_to_py(
                py,
                DatabricksError::Thrift {
                    message: "unexpected EOF inside custom error".into(),
                    sqlstate: Some("99999".into()),
                    error_code: None,
                },
            );
            assert!(unknown_state_blocks_text.is_instance(py, types.database.bind(py)));
            assert!(
                !unknown_state_blocks_text
                    .value(py)
                    .getattr("is_transient")
                    .unwrap()
                    .extract::<bool>()
                    .unwrap()
            );

            let unrelated = databricks_error_to_py(
                py,
                DatabricksError::Thrift {
                    message: "internal planner failure".into(),
                    sqlstate: None,
                    error_code: None,
                },
            );
            assert!(unrelated.is_instance(py, types.database.bind(py)));
            assert!(
                !unrelated
                    .value(py)
                    .getattr("is_transient")
                    .unwrap()
                    .extract::<bool>()
                    .unwrap()
            );
        });
    }
}
