//! OIDC machine callback bridge between `mongodb::options::oidc` and Python callables.

use std::sync::Arc;
use std::time::{Duration, Instant};

use futures_util::FutureExt;
use mongodb::options::oidc::{self, CallbackContext, IdpServerResponse};
use pyo3::prelude::*;
use pyo3::types::{PyBool, PyDict, PyString, PyTuple};

use crate::error::MongoError;

/// Wrap a Python OIDC callback callable into a [`mongodb::options::oidc::Callback`] machine flow.
///
/// The Python callable executes inside `tokio::task::spawn_blocking` with `Python::attach` so
/// Tokio runtime worker threads never block waiting on the GIL.
pub fn build_machine_callback(callback: Arc<Py<PyAny>>) -> oidc::Callback {
    oidc::Callback::machine(move |ctx: CallbackContext| {
        let cb = Arc::clone(&callback);
        async move {
            let joined = tokio::task::spawn_blocking(move || {
                Python::attach(|py| -> Result<IdpServerResponse, MongoError> {
                    let py_ctx = callback_context_to_py(py, &ctx).map_err(|err| {
                        MongoError::operational(
                            format!("failed to build OIDC callback context: {err}"),
                            None,
                            false,
                        )
                    })?;
                    let result = cb.bind(py).call1((py_ctx,)).map_err(|err| {
                        MongoError::operational(
                            format!("OIDC callback raised an exception: {err}"),
                            None,
                            false,
                        )
                    })?;
                    py_return_to_idp_response(&result)
                })
            })
            .await;

            match joined {
                Ok(Ok(response)) => Ok(response),
                Ok(Err(err)) => Err(mongodb::error::Error::custom(err.to_string())),
                Err(join_err) => Err(mongodb::error::Error::custom(format!(
                    "OIDC callback task failed: {join_err}"
                ))),
            }
        }
        .boxed()
    })
}

/// Convert a [`CallbackContext`] into a Python `dict` with keys `version`, `timeout_ms`, and `idp_info`.
pub(crate) fn callback_context_to_py<'py>(
    py: Python<'py>,
    ctx: &CallbackContext,
) -> PyResult<Bound<'py, PyDict>> {
    let dict = PyDict::new(py);
    dict.set_item("version", ctx.version)?;

    match ctx.timeout {
        Some(deadline) => {
            let remaining_ms = u64::try_from(
                deadline
                    .saturating_duration_since(Instant::now())
                    .as_millis(),
            )
            .unwrap_or(u64::MAX);
            dict.set_item("timeout_ms", remaining_ms)?;
        }
        None => dict.set_item("timeout_ms", py.None())?,
    }

    match &ctx.idp_info {
        Some(info) => {
            let idp_dict = PyDict::new(py);
            idp_dict.set_item("issuer", &info.issuer)?;
            match &info.client_id {
                Some(client_id) => idp_dict.set_item("client_id", client_id)?,
                None => idp_dict.set_item("client_id", py.None())?,
            }
            match &info.request_scopes {
                Some(scopes) => idp_dict.set_item("request_scopes", scopes)?,
                None => idp_dict.set_item("request_scopes", py.None())?,
            }
            dict.set_item("idp_info", idp_dict)?;
        }
        None => dict.set_item("idp_info", py.None())?,
    }

    Ok(dict)
}

fn parse_expires_in_seconds(obj: &Bound<'_, PyAny>) -> Result<Option<Instant>, MongoError> {
    if obj.is_none() {
        return Ok(None);
    }
    if obj.is_instance_of::<PyBool>() {
        return Err(MongoError::operational(
            "OIDC expires_in_seconds must be a non-negative float or None, not bool",
            None,
            false,
        ));
    }
    let secs: f64 = obj.extract().map_err(|err| {
        MongoError::operational(
            format!("OIDC expires_in_seconds must be a number or None: {err}"),
            None,
            false,
        )
    })?;
    if !secs.is_finite() || secs < 0.0 {
        return Err(MongoError::operational(
            format!("OIDC expires_in_seconds must be finite and non-negative, got {secs}"),
            None,
            false,
        ));
    }
    let duration = Duration::try_from_secs_f64(secs).map_err(|err| {
        MongoError::operational(
            format!("OIDC expires_in_seconds out of range: {err}"),
            None,
            false,
        )
    })?;
    let deadline = Instant::now().checked_add(duration).ok_or_else(|| {
        MongoError::operational(
            "OIDC expires_in_seconds overflows monotonic clock instant",
            None,
            false,
        )
    })?;
    Ok(Some(deadline))
}

fn extract_non_empty_token(obj: &Bound<'_, PyAny>, field_name: &str) -> Result<String, MongoError> {
    let py_str = obj.cast::<PyString>().map_err(|_| {
        MongoError::operational(
            format!("OIDC {field_name} must be a non-empty str"),
            None,
            false,
        )
    })?;
    let token = py_str.to_str().map_err(|err| {
        MongoError::operational(
            format!("OIDC {field_name} is not valid UTF-8: {err}"),
            None,
            false,
        )
    })?;
    if token.is_empty() {
        return Err(MongoError::operational(
            format!("OIDC {field_name} must not be empty"),
            None,
            false,
        ));
    }
    Ok(token.to_string())
}

/// Convert a Python OIDC callback return value into an [`IdpServerResponse`].
///
/// Accepted return forms:
/// - `str`: access token with no expiry or refresh token.
/// - `tuple[str, float | None]`: `(access_token, expires_in_seconds)`.
/// - `dict`: `{"access_token": str, "expires_in_seconds": float | None, "refresh_token": str | None}`.
pub(crate) fn py_return_to_idp_response(
    obj: &Bound<'_, PyAny>,
) -> Result<IdpServerResponse, MongoError> {
    if obj.is_instance_of::<PyString>() {
        let access_token = extract_non_empty_token(obj, "access_token")?;
        return Ok(IdpServerResponse::builder()
            .access_token(access_token)
            .build());
    }

    if let Ok(tuple) = obj.cast::<PyTuple>() {
        if tuple.len() != 2 {
            return Err(MongoError::operational(
                format!(
                    "OIDC callback tuple return must have length 2 (access_token, expires_in_seconds), got {}",
                    tuple.len()
                ),
                None,
                false,
            ));
        }
        let first = tuple.get_item(0).map_err(|err| {
            MongoError::operational(format!("OIDC callback tuple error: {err}"), None, false)
        })?;
        let second = tuple.get_item(1).map_err(|err| {
            MongoError::operational(format!("OIDC callback tuple error: {err}"), None, false)
        })?;
        let access_token = extract_non_empty_token(&first, "access_token")?;
        let expires = parse_expires_in_seconds(&second)?;
        return Ok(IdpServerResponse::builder()
            .access_token(access_token)
            .expires(expires)
            .build());
    }

    if let Ok(dict) = obj.cast::<PyDict>() {
        let token_obj = dict
            .get_item("access_token")
            .map_err(|err| {
                MongoError::operational(
                    format!("failed to read access_token from OIDC callback dict: {err}"),
                    None,
                    false,
                )
            })?
            .ok_or_else(|| {
                MongoError::operational(
                    "OIDC callback dict must contain required key 'access_token'",
                    None,
                    false,
                )
            })?;
        let access_token = extract_non_empty_token(&token_obj, "access_token")?;

        let expires = match dict.get_item("expires_in_seconds").map_err(|err| {
            MongoError::operational(
                format!("failed to read expires_in_seconds from OIDC callback dict: {err}"),
                None,
                false,
            )
        })? {
            Some(val) => parse_expires_in_seconds(&val)?,
            None => None,
        };

        let refresh_token = match dict.get_item("refresh_token").map_err(|err| {
            MongoError::operational(
                format!("failed to read refresh_token from OIDC callback dict: {err}"),
                None,
                false,
            )
        })? {
            Some(val) if !val.is_none() => Some(extract_non_empty_token(&val, "refresh_token")?),
            _ => None,
        };

        return Ok(IdpServerResponse::builder()
            .access_token(access_token)
            .expires(expires)
            .refresh_token(refresh_token)
            .build());
    }

    Err(MongoError::operational(
        "OIDC callback must return str, tuple[str, float | None], or dict with 'access_token'",
        None,
        false,
    ))
}

#[cfg(test)]
mod tests {
    use mongodb::options::oidc::IdpServerInfo;
    use pyo3::types::{PyDict, PyInt, PyString, PyTuple};

    use super::*;

    #[test]
    fn test_py_return_to_idp_response_variants() {
        Python::attach(|py| {
            let s = PyString::new(py, "t");
            let r1 = py_return_to_idp_response(s.as_any()).expect("str return");
            assert_eq!(r1.access_token, "t");
            assert!(r1.expires.is_none());
            assert!(r1.refresh_token.is_none());

            let tup_with_exp = PyTuple::new(
                py,
                [
                    PyString::new(py, "t").into_any(),
                    300.0_f64.into_pyobject(py).unwrap().into_any(),
                ],
            )
            .unwrap();
            let before = Instant::now();
            let r2 = py_return_to_idp_response(tup_with_exp.as_any()).expect("tuple with expiry");
            assert_eq!(r2.access_token, "t");
            let exp = r2.expires.expect("expires must be set");
            assert!(exp >= before + Duration::from_secs(299));
            assert!(r2.refresh_token.is_none());

            let tup_no_exp = PyTuple::new(
                py,
                [PyString::new(py, "t").into_any(), py.None().into_bound(py)],
            )
            .unwrap();
            let r3 = py_return_to_idp_response(tup_no_exp.as_any()).expect("tuple with None");
            assert_eq!(r3.access_token, "t");
            assert!(r3.expires.is_none());
            assert!(r3.refresh_token.is_none());

            let dict = PyDict::new(py);
            dict.set_item("access_token", "t").unwrap();
            dict.set_item("expires_in_seconds", 60).unwrap();
            dict.set_item("refresh_token", "r").unwrap();
            let r4 = py_return_to_idp_response(dict.as_any()).expect("dict return");
            assert_eq!(r4.access_token, "t");
            assert!(r4.expires.is_some());
            assert_eq!(r4.refresh_token.as_deref(), Some("r"));
        });
    }

    #[test]
    fn test_py_return_to_idp_response_rejects_invalid() {
        Python::attach(|py| {
            let int_val = PyInt::new(py, 123);
            assert!(py_return_to_idp_response(int_val.as_any()).is_err());

            let neg_tuple = PyTuple::new(
                py,
                [
                    PyString::new(py, "t").into_any(),
                    (-1.0_f64).into_pyobject(py).unwrap().into_any(),
                ],
            )
            .unwrap();
            assert!(py_return_to_idp_response(neg_tuple.as_any()).is_err());

            let empty_dict = PyDict::new(py);
            assert!(py_return_to_idp_response(empty_dict.as_any()).is_err());

            let empty_str = PyString::new(py, "");
            assert!(py_return_to_idp_response(empty_str.as_any()).is_err());

            let bad_len_tuple = PyTuple::new(py, [PyString::new(py, "t").into_any()]).unwrap();
            assert!(py_return_to_idp_response(bad_len_tuple.as_any()).is_err());
        });
    }

    #[test]
    fn test_callback_context_to_py_populates_fields() {
        Python::attach(|py| {
            let ctx = CallbackContext::builder()
                .version(1u32)
                .timeout(Instant::now() + Duration::from_secs(30))
                .idp_info(
                    IdpServerInfo::builder()
                        .issuer("https://issuer.example.com")
                        .client_id("client-123".to_string())
                        .request_scopes(vec!["openid".to_string()])
                        .build(),
                )
                .build();
            let dict = callback_context_to_py(py, &ctx).expect("convert CallbackContext");
            assert_eq!(
                dict.get_item("version")
                    .unwrap()
                    .unwrap()
                    .extract::<u32>()
                    .unwrap(),
                1
            );
            let timeout_ms: u64 = dict
                .get_item("timeout_ms")
                .unwrap()
                .unwrap()
                .extract()
                .unwrap();
            assert!(timeout_ms > 0 && timeout_ms <= 30_000);
            let idp = dict
                .get_item("idp_info")
                .unwrap()
                .unwrap()
                .cast_into::<PyDict>()
                .unwrap();
            assert_eq!(
                idp.get_item("issuer")
                    .unwrap()
                    .unwrap()
                    .extract::<String>()
                    .unwrap(),
                "https://issuer.example.com"
            );
            assert_eq!(
                idp.get_item("client_id")
                    .unwrap()
                    .unwrap()
                    .extract::<String>()
                    .unwrap(),
                "client-123"
            );
        });
    }
}
