//! Native Snowflake error taxonomy, secret redaction, and canonical `vertebra._vertebra` exception mapping.

#[cfg(feature = "pyo3")]
use pyo3::prelude::*;
#[cfg(feature = "pyo3")]
use pyo3::types::PyType;
#[cfg(feature = "pyo3")]
use vertebra_db::py_errors::{DbPyExceptionTypes, instantiate_db_exc, resolve_db_exceptions};

/// Error returned by Snowflake authentication, SQL REST API v2, Arrow IPC streaming, and client operations.
#[derive(Debug, thiserror::Error)]
pub enum SnowflakeError {
    #[error("configuration error: {0}")]
    Config(String),

    #[error("authentication error: {0}")]
    Auth(String),

    #[error("invalid argument: {0}")]
    InvalidArgument(String),

    #[error("HTTP transport error: {0}")]
    Http(String),

    #[error("Snowflake API error (HTTP {status}): {message}")]
    Api {
        status: u16,
        code: Option<String>,
        sqlstate: Option<String>,
        message: String,
        statement_handle: Option<String>,
    },

    #[error("query cancelled: {0}")]
    Cancelled(String),

    #[error("query timed out: {0}")]
    Timeout(String),

    #[error("codec error: {0}")]
    Codec(String),

    #[error("shared memory error: {0}")]
    Shm(String),

    #[error("Snowflake client is closed")]
    Closed,
}

const SECRET_QUERY_KEYS: &[&str] = &[
    "x-amz-signature",
    "x-amz-security-token",
    "x-amz-credential",
    "x-goog-signature",
    "signature",
    "access_token",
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

fn redact_pem_blocks(input: &str) -> String {
    let mut out = String::with_capacity(input.len());
    let mut rest = input;
    while let Some(begin_idx) = rest.find("-----BEGIN ") {
        out.push_str(&rest[..begin_idx]);
        let after_begin = &rest[begin_idx..];
        if let Some(end_marker) = after_begin.find("-----END ") {
            let after_end_marker = &after_begin[end_marker + 9..];
            if let Some(end_dashes) = after_end_marker.find("-----") {
                out.push_str("[REDACTED PEM]");
                rest = &after_end_marker[end_dashes + 5..];
                continue;
            }
        }
        out.push_str("[REDACTED PEM]");
        return out;
    }
    out.push_str(rest);
    out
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

fn redact_snowflake_session_tokens(input: &str) -> String {
    let bytes = input.as_bytes();
    let mut out = String::with_capacity(input.len());
    let mut i = 0usize;
    let needle = b"snowflake token=";

    while i < bytes.len() {
        let word_boundary =
            i == 0 || (!bytes[i - 1].is_ascii_alphanumeric() && bytes[i - 1] != b'_');
        if word_boundary
            && i + needle.len() <= bytes.len()
            && bytes[i..i + needle.len()].eq_ignore_ascii_case(needle)
        {
            let mut pos = i + needle.len();
            if pos < bytes.len() && bytes[pos] == b'"' {
                pos += 1;
                while pos < bytes.len() && bytes[pos] != b'"' {
                    pos += 1;
                }
                if pos < bytes.len() && bytes[pos] == b'"' {
                    pos += 1;
                }
            } else {
                while pos < bytes.len() && !is_token_delimiter(bytes[pos]) {
                    pos += 1;
                }
            }
            out.push_str("Snowflake Token=\"[REDACTED]\"");
            i = pos;
            continue;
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

/// Redact `Bearer` tokens, `Snowflake Token="..."` headers, PEM blocks, and presigned URL secrets.
pub fn sanitize_secret_text(input: &str) -> String {
    let without_pem = redact_pem_blocks(input);
    let without_bearer = redact_bearer_tokens(&without_pem);
    let without_sf = redact_snowflake_session_tokens(&without_bearer);
    redact_secret_query_params(&without_sf)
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
    if code == "40001" || code.eq_ignore_ascii_case("40P01") {
        return Some((&types.serialization_failure, true));
    }
    if code == "57014" {
        return Some((&types.query_cancelled, false));
    }
    if code.eq_ignore_ascii_case("HYT00") || code.eq_ignore_ascii_case("HYT01") {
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
fn attach_snowflake_attrs(
    py: Python<'_>,
    err: PyErr,
    http_status: Option<u16>,
    error_code: Option<&str>,
    statement_handle: Option<&str>,
) -> PyErr {
    let val = err.value(py);
    let status_res = match http_status {
        Some(status) => val.setattr("http_status", status),
        None => val.setattr("http_status", py.None()),
    };
    let code_res = match error_code {
        Some(code) => val.setattr("error_code", code),
        None => val.setattr("error_code", py.None()),
    };
    let stmt_res = match statement_handle {
        Some(handle) => val.setattr("statement_handle", handle),
        None => val.setattr("statement_handle", py.None()),
    };
    if let Err(attr_err) = status_res.and(code_res).and(stmt_res) {
        return attr_err;
    }
    err
}

#[cfg(feature = "pyo3")]
fn snowflake_error_with(py: Python<'_>, types: &DbPyExceptionTypes, err: SnowflakeError) -> PyErr {
    match err {
        SnowflakeError::Config(message) | SnowflakeError::InvalidArgument(message) => {
            let sanitized = sanitize_secret_text(&message);
            let py_err = instantiate_db_exc(py, &types.interface, &sanitized, None, None, false);
            attach_snowflake_attrs(py, py_err, None, None, None)
        }
        SnowflakeError::Auth(message) => {
            let sanitized = sanitize_secret_text(&message);
            let py_err = instantiate_db_exc(py, &types.operational, &sanitized, None, None, false);
            attach_snowflake_attrs(py, py_err, None, None, None)
        }
        SnowflakeError::Http(message) => {
            let sanitized = sanitize_secret_text(&message);
            let py_err =
                instantiate_db_exc(py, &types.connection_failure, &sanitized, None, None, true);
            attach_snowflake_attrs(py, py_err, None, None, None)
        }
        SnowflakeError::Api {
            status,
            code,
            sqlstate,
            message,
            statement_handle,
        } => {
            let (ty, is_transient) =
                classify_sqlstate(types, sqlstate.as_deref()).unwrap_or(match status {
                    401 | 403 => (&types.operational, false),
                    408 | 429 | 500 | 502 | 503 | 504 => (&types.operational, true),
                    400 | 404 | 422 => (&types.programming, false),
                    _ => (&types.database, false),
                });
            let sanitized = sanitize_secret_text(&message);
            let vendor_code = code.as_deref().and_then(|c| c.parse::<i64>().ok());
            let py_err = instantiate_db_exc(
                py,
                ty,
                &sanitized,
                sqlstate.as_deref(),
                vendor_code,
                is_transient,
            );
            let sanitized_code = code.as_deref().map(sanitize_secret_text);
            attach_snowflake_attrs(
                py,
                py_err,
                Some(status),
                sanitized_code.as_deref(),
                statement_handle.as_deref(),
            )
        }
        SnowflakeError::Cancelled(message) => {
            let sanitized = sanitize_secret_text(&message);
            let py_err = instantiate_db_exc(
                py,
                &types.query_cancelled,
                &sanitized,
                Some("57014"),
                None,
                false,
            );
            attach_snowflake_attrs(py, py_err, None, None, None)
        }
        SnowflakeError::Timeout(message) => {
            let sanitized = sanitize_secret_text(&message);
            let py_err = instantiate_db_exc(
                py,
                &types.operational,
                &sanitized,
                Some("HYT00"),
                None,
                true,
            );
            attach_snowflake_attrs(py, py_err, None, None, None)
        }
        SnowflakeError::Codec(message) => {
            let sanitized = sanitize_secret_text(&message);
            let py_err = instantiate_db_exc(py, &types.data, &sanitized, None, None, false);
            attach_snowflake_attrs(py, py_err, None, None, None)
        }
        SnowflakeError::Shm(message) => {
            let sanitized = sanitize_secret_text(&message);
            let py_err = instantiate_db_exc(py, &types.database, &sanitized, None, None, false);
            attach_snowflake_attrs(py, py_err, None, None, None)
        }
        SnowflakeError::Closed => {
            let py_err = instantiate_db_exc(
                py,
                &types.interface,
                "Snowflake client is closed",
                None,
                None,
                false,
            );
            attach_snowflake_attrs(py, py_err, None, None, None)
        }
    }
}

/// Convert a [`SnowflakeError`] into a canonical `vertebra._vertebra` Python exception.
#[cfg(feature = "pyo3")]
pub fn snowflake_error_to_py(py: Python<'_>, err: SnowflakeError) -> PyErr {
    match resolve_db_exceptions(py) {
        Ok(types) => snowflake_error_with(py, types, err),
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
    use super::{SnowflakeError, snowflake_error_to_py};

    #[test]
    fn sanitize_redacts_bearer_snowflake_token_pem_and_presigned_params() {
        let text = concat!(
            "Authorization: Bearer jwt.secret.sig; ",
            "Header Snowflake Token=\"session-secret-123\"; ",
            "-----BEGIN PRIVATE KEY-----\nMIIEvQIBADANBgkqhkiG9w0BAQE\n-----END PRIVATE KEY----- ",
            "https://s3.example.com/p?X-Amz-Signature=deadbeef&signature=sig123&access_token=tok456&part=2"
        );
        let sanitized = sanitize_secret_text(text);
        assert!(!sanitized.contains("jwt.secret.sig"));
        assert!(!sanitized.contains("session-secret-123"));
        assert!(!sanitized.contains("MIIEvQIBADAN"));
        assert!(!sanitized.contains("deadbeef"));
        assert!(!sanitized.contains("sig123"));
        assert!(!sanitized.contains("tok456"));
        assert!(sanitized.contains("Bearer [REDACTED]"));
        assert!(sanitized.contains("Snowflake Token=\"[REDACTED]\""));
        assert!(sanitized.contains("[REDACTED PEM]"));
        assert!(sanitized.contains("X-Amz-Signature=[REDACTED]"));
        assert!(sanitized.contains("signature=[REDACTED]"));
        assert!(sanitized.contains("access_token=[REDACTED]"));
        assert!(sanitized.contains("&part=2"));
    }

    #[cfg(feature = "pyo3")]
    #[test]
    fn maps_all_snowflake_error_variants_and_sets_attributes() {
        Python::initialize();
        Python::attach(|py| {
            let types = resolve_db_exceptions(py).expect("resolve db exceptions");

            let auth =
                snowflake_error_to_py(py, SnowflakeError::Auth("bad Bearer jwt_secret".into()));
            assert!(auth.is_instance(py, types.operational.bind(py)));
            assert!(!auth.value(py).to_string().contains("jwt_secret"));

            let api_prog = snowflake_error_to_py(
                py,
                SnowflakeError::Api {
                    status: 422,
                    code: Some("002003".into()),
                    sqlstate: Some("42S02".into()),
                    message: "object does not exist".into(),
                    statement_handle: Some("sf-handle-1".into()),
                },
            );
            assert!(api_prog.is_instance(py, types.programming.bind(py)));
            assert_eq!(
                api_prog
                    .value(py)
                    .getattr("http_status")
                    .unwrap()
                    .extract::<Option<u16>>()
                    .unwrap(),
                Some(422)
            );
            assert_eq!(
                api_prog
                    .value(py)
                    .getattr("error_code")
                    .unwrap()
                    .extract::<Option<String>>()
                    .unwrap()
                    .as_deref(),
                Some("002003")
            );
            assert_eq!(
                api_prog
                    .value(py)
                    .getattr("statement_handle")
                    .unwrap()
                    .extract::<Option<String>>()
                    .unwrap()
                    .as_deref(),
                Some("sf-handle-1")
            );

            let api_ser = snowflake_error_to_py(
                py,
                SnowflakeError::Api {
                    status: 500,
                    code: None,
                    sqlstate: Some("40001".into()),
                    message: "serialization conflict".into(),
                    statement_handle: None,
                },
            );
            assert!(api_ser.is_instance(py, types.serialization_failure.bind(py)));

            let api_int = snowflake_error_to_py(
                py,
                SnowflakeError::Api {
                    status: 400,
                    code: None,
                    sqlstate: Some("23000".into()),
                    message: "constraint violation".into(),
                    statement_handle: None,
                },
            );
            assert!(api_int.is_instance(py, types.integrity.bind(py)));

            let cancelled = snowflake_error_to_py(py, SnowflakeError::Cancelled("aborted".into()));
            assert!(cancelled.is_instance(py, types.query_cancelled.bind(py)));

            let timeout = snowflake_error_to_py(py, SnowflakeError::Timeout("timed out".into()));
            assert!(timeout.is_instance(py, types.operational.bind(py)));
            assert_eq!(
                timeout
                    .value(py)
                    .getattr("sqlstate")
                    .unwrap()
                    .extract::<Option<String>>()
                    .unwrap()
                    .as_deref(),
                Some("HYT00")
            );

            let codec = snowflake_error_to_py(py, SnowflakeError::Codec("bomb".into()));
            assert!(codec.is_instance(py, types.data.bind(py)));

            let closed = snowflake_error_to_py(py, SnowflakeError::Closed);
            assert!(closed.is_instance(py, types.interface.bind(py)));
        });
    }
}
