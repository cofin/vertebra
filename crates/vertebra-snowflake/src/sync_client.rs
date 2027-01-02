//! Synchronous PyO3 client (`SyncSnowflakeClient`) and shared client construction helpers.

use std::sync::Arc;
use std::time::Duration;

use pyo3::exceptions::PyTypeError;
use pyo3::prelude::*;
use pyo3::types::{PyList, PyString, PyTuple};
use vertebra_db::LeaseGuard;
use vertebra_db::py_async::{
    WireResult, construct_py_arrow_delivery, raw_status, run_sync_with_completion_queue,
};
use vertebra_db::py_bytes::{copy_bytes_like, copy_contiguous_buffer};
use vertebra_db::wire_encode::{
    RowWireEncoder, WireCell, WireCellSink, WireQuery, encode_wire_result, extract_raw_json_value,
    write_json_cell,
};

use crate::arrow_ipc::DEFAULT_MAX_DECOMPRESSED_CHUNK_BYTES;
use crate::client::{DEFAULT_ARROW_SHM_THRESHOLD_ROWS, SnowflakeClient};
use crate::codec::{
    SnowflakeCellValue, SnowflakeQueryOptions, SnowflakeQueryResult, parse_parameters_json,
};
use crate::config::{
    SnowflakeAuthConfig, SnowflakeClientConfig, SnowflakeSessionContext, derive_base_url,
    parse_tls_profile,
};
use crate::cursor::{
    SyncSnowflakeCursor, cell_to_py, query_result_to_py, rows_to_dicts, rows_to_tuples,
};
use crate::download::PRESIGNED_PREFETCH_CONCURRENCY;
use crate::errors::{SnowflakeError, snowflake_error_to_py};
use crate::token::{SnowflakeTokenSource, SnowflakeTokenType};

/// Shared constructor inputs parsed by both `SyncSnowflakeClient` and `AsyncSnowflakeClient`.
pub(crate) struct ClientArgs<'py> {
    pub(crate) account: String,
    pub(crate) user: Option<String>,
    pub(crate) password: Option<String>,
    pub(crate) passcode: Option<String>,
    pub(crate) authenticator: Option<String>,
    pub(crate) private_key_pem: Option<&'py Bound<'py, PyAny>>,
    pub(crate) private_key_passphrase: Option<String>,
    pub(crate) token: Option<String>,
    pub(crate) token_type: String,
    pub(crate) token_provider: Option<&'py Bound<'py, PyAny>>,
    pub(crate) warehouse: Option<String>,
    pub(crate) role: Option<String>,
    pub(crate) database: Option<String>,
    pub(crate) schema: Option<String>,
    pub(crate) host: Option<String>,
    pub(crate) wait_timeout_secs: u64,
    pub(crate) query_timeout_ms: Option<u64>,
    pub(crate) ca_pem: Option<&'py Bound<'py, PyAny>>,
    pub(crate) tls_profile: String,
    pub(crate) user_agent: Option<String>,
    pub(crate) session_parameters_json: Option<String>,
    pub(crate) max_decompressed_chunk_bytes: Option<usize>,
    pub(crate) prefetch_concurrency: Option<usize>,
}

pub(crate) fn extract_optional_pem_bytes(
    obj: Option<&Bound<'_, PyAny>>,
    field_name: &str,
) -> PyResult<Option<Vec<u8>>> {
    let Some(val) = obj else {
        return Ok(None);
    };
    if val.is_none() {
        return Ok(None);
    }
    if let Ok(text) = val.cast::<PyString>() {
        return Ok(Some(text.to_str()?.as_bytes().to_vec()));
    }
    if let Some(bytes) = copy_bytes_like(val) {
        return Ok(Some(bytes));
    }
    if let Some(bytes) = copy_contiguous_buffer(val)? {
        return Ok(Some(bytes));
    }
    Err(PyTypeError::new_err(format!(
        "{field_name} must be bytes, str, or None, not '{}'",
        val.get_type().name()?
    )))
}

pub(crate) fn extract_optional_bytes(obj: Option<&Bound<'_, PyAny>>) -> PyResult<Option<Vec<u8>>> {
    let Some(val) = obj else {
        return Ok(None);
    };
    if val.is_none() {
        return Ok(None);
    }
    if let Some(bytes) = copy_bytes_like(val) {
        return Ok(Some(bytes));
    }
    if let Some(bytes) = copy_contiguous_buffer(val)? {
        return Ok(Some(bytes));
    }
    Err(PyTypeError::new_err(format!(
        "ca_pem must be a bytes-like object, not '{}'",
        val.get_type().name()?
    )))
}

/// Validate client constructor arguments and build a native [`SnowflakeClient`].
pub(crate) fn build_client(py: Python<'_>, args: ClientArgs<'_>) -> PyResult<Arc<SnowflakeClient>> {
    let private_key_pem = extract_optional_pem_bytes(args.private_key_pem, "private_key_pem")?;
    let ca_pem = extract_optional_bytes(args.ca_pem)?;
    let tls_profile =
        parse_tls_profile(&args.tls_profile).map_err(|e| snowflake_error_to_py(py, e))?;
    let base_url = derive_base_url(&args.account, args.host.as_deref())
        .map_err(|e| snowflake_error_to_py(py, e))?;
    let session_parameters =
        SnowflakeClient::parse_session_parameters_json(args.session_parameters_json.as_deref())
            .map_err(|e| snowflake_error_to_py(py, e))?;

    let token_provider = args.token_provider.filter(|obj| !obj.is_none());
    let mode_lower = args.token_type.trim().to_ascii_lowercase();

    let (auth_config, explicit_source): (SnowflakeAuthConfig, Option<SnowflakeTokenSource>) =
        if let Some(provider) = token_provider {
            if !provider.is_callable() {
                return Err(PyTypeError::new_err("token_provider must be callable"));
            }
            let tt = match mode_lower.as_str() {
                "" | "auto" | "oauth" => SnowflakeTokenType::OAuth,
                other => {
                    SnowflakeTokenType::parse(other).map_err(|e| snowflake_error_to_py(py, e))?
                }
            };
            (
                SnowflakeAuthConfig::ExternalToken { token_type: tt },
                Some(SnowflakeTokenSource::from_py_callback(
                    provider.clone().unbind(),
                    tt,
                )),
            )
        } else if let Some(pem) = private_key_pem {
            let user = args
                .user
                .clone()
                .filter(|s| !s.trim().is_empty())
                .ok_or_else(|| {
                    snowflake_error_to_py(
                        py,
                        SnowflakeError::Config(
                            "Snowflake key-pair JWT authentication requires `user`".to_string(),
                        ),
                    )
                })?;
            (
                SnowflakeAuthConfig::KeyPairJwt {
                    private_key_pem: pem,
                    passphrase: args.private_key_passphrase,
                    user,
                },
                None,
            )
        } else if let Some(token) = args.token.filter(|s| !s.trim().is_empty()) {
            match mode_lower.as_str() {
                "pat" | "programmatic_access_token" => {
                    (SnowflakeAuthConfig::ProgrammaticAccessToken { token }, None)
                }
                "" | "auto" | "oauth" => (SnowflakeAuthConfig::OAuth { token }, None),
                "snowflake_token" | "session" => {
                    let src = SnowflakeTokenSource::from_static(
                        token,
                        SnowflakeTokenType::SnowflakeSession,
                    )
                    .map_err(|e| snowflake_error_to_py(py, e))?;
                    (
                        SnowflakeAuthConfig::ExternalToken {
                            token_type: SnowflakeTokenType::SnowflakeSession,
                        },
                        Some(src),
                    )
                }
                "keypair_jwt" | "keypair" | "jwt" | "password" => {
                    return Err(snowflake_error_to_py(
                        py,
                        SnowflakeError::Config(format!(
                            "token_type `{mode_lower}` is incompatible with static `token` authentication"
                        )),
                    ));
                }
                other => {
                    let _ = SnowflakeTokenType::parse(other)
                        .map_err(|e| snowflake_error_to_py(py, e))?;
                    return Err(snowflake_error_to_py(
                        py,
                        SnowflakeError::Config(format!(
                            "token_type `{other}` is incompatible with static `token` authentication"
                        )),
                    ));
                }
            }
        } else if let Some(password) = args.password.filter(|s| !s.is_empty()) {
            let user = args
                .user
                .clone()
                .filter(|s| !s.trim().is_empty())
                .ok_or_else(|| {
                    snowflake_error_to_py(
                        py,
                        SnowflakeError::Config(
                            "Snowflake password authentication requires `user`".to_string(),
                        ),
                    )
                })?;
            (
                SnowflakeAuthConfig::PasswordMfa {
                    user,
                    password,
                    passcode: args.passcode,
                    authenticator: args.authenticator,
                },
                None,
            )
        } else {
            return Err(snowflake_error_to_py(
                py,
                SnowflakeError::Config(
                    "Snowflake client requires private_key_pem, token, token_provider, or password"
                        .to_string(),
                ),
            ));
        };

    let cfg = SnowflakeClientConfig {
        account: args.account,
        base_url,
        user: args.user.filter(|s| !s.trim().is_empty()),
        session: SnowflakeSessionContext {
            warehouse: args.warehouse.filter(|s| !s.trim().is_empty()),
            role: args.role.filter(|s| !s.trim().is_empty()),
            database: args.database.filter(|s| !s.trim().is_empty()),
            schema: args.schema.filter(|s| !s.trim().is_empty()),
            session_parameters,
        },
        auth: auth_config,
        wait_timeout_secs: args.wait_timeout_secs,
        query_timeout: args.query_timeout_ms.map(Duration::from_millis),
        ca_pem,
        tls_profile,
        user_agent: args
            .user_agent
            .filter(|s| !s.trim().is_empty())
            .unwrap_or_else(SnowflakeClientConfig::default_user_agent),
        max_decompressed_chunk_bytes: args
            .max_decompressed_chunk_bytes
            .unwrap_or(DEFAULT_MAX_DECOMPRESSED_CHUNK_BYTES),
        prefetch_concurrency: args
            .prefetch_concurrency
            .unwrap_or(PRESIGNED_PREFETCH_CONCURRENCY),
    };

    let client = py
        .detach(move || match explicit_source {
            Some(src) => SnowflakeClient::with_token_source(cfg, src),
            None => SnowflakeClient::new(cfg),
        })
        .map_err(|e| snowflake_error_to_py(py, e))?;
    Ok(Arc::new(client))
}

pub(crate) fn build_query_options(
    py: Python<'_>,
    parameters_json: Option<&str>,
    warehouse: Option<String>,
    role: Option<String>,
    database: Option<String>,
    schema: Option<String>,
    wait_timeout_secs: Option<u64>,
    query_timeout_ms: Option<u64>,
    threshold_rows: Option<usize>,
) -> PyResult<SnowflakeQueryOptions> {
    let parameters = match parameters_json {
        Some(raw) => parse_parameters_json(raw).map_err(|e| snowflake_error_to_py(py, e))?,
        None => Vec::new(),
    };
    Ok(SnowflakeQueryOptions {
        context: SnowflakeSessionContext {
            warehouse: warehouse.filter(|s| !s.trim().is_empty()),
            role: role.filter(|s| !s.trim().is_empty()),
            database: database.filter(|s| !s.trim().is_empty()),
            schema: schema.filter(|s| !s.trim().is_empty()),
            session_parameters: std::collections::BTreeMap::new(),
        },
        wait_timeout_secs,
        query_timeout_ms,
        parameters,
        threshold_rows,
    })
}

pub(crate) fn build_cursor_options(
    warehouse: Option<String>,
    role: Option<String>,
    database: Option<String>,
    schema: Option<String>,
    wait_timeout_secs: Option<u64>,
    query_timeout_ms: Option<u64>,
    param_encoder: Option<&Bound<'_, PyAny>>,
) -> PyResult<(SnowflakeQueryOptions, Option<Py<PyAny>>)> {
    let encoder = match param_encoder.filter(|obj| !obj.is_none()) {
        Some(obj) => {
            if !obj.is_callable() {
                return Err(PyTypeError::new_err("param_encoder must be callable"));
            }
            Some(obj.clone().unbind())
        }
        None => None,
    };
    let opts = SnowflakeQueryOptions {
        context: SnowflakeSessionContext {
            warehouse: warehouse.filter(|s| !s.trim().is_empty()),
            role: role.filter(|s| !s.trim().is_empty()),
            database: database.filter(|s| !s.trim().is_empty()),
            schema: schema.filter(|s| !s.trim().is_empty()),
            session_parameters: std::collections::BTreeMap::new(),
        },
        wait_timeout_secs,
        query_timeout_ms,
        parameters: Vec::new(),
        threshold_rows: None,
    };
    Ok((opts, encoder))
}

pub(crate) fn attach_client_lease(
    py: Python<'_>,
    client: &SnowflakeClient,
    release: &Bound<'_, PyAny>,
) -> PyResult<()> {
    if !release.is_callable() {
        return Err(PyTypeError::new_err(
            "lease release callback must be callable",
        ));
    }
    client.attach_lease(py, LeaseGuard::new(release.clone().unbind()));
    Ok(())
}

pub(crate) fn extract_first_value(
    py: Python<'_>,
    result: &SnowflakeQueryResult,
) -> PyResult<Py<PyAny>> {
    match result.rows.first().and_then(|row| row.first()) {
        Some(cell) => cell_to_py(py, cell),
        None => Ok(py.None()),
    }
}

pub(crate) fn extract_dml_outcome(
    py: Python<'_>,
    result: &SnowflakeQueryResult,
) -> PyResult<Py<PyAny>> {
    let affected = result.num_dml_affected_rows.unwrap_or(0);
    Ok(PyTuple::new(
        py,
        [affected.into_pyobject(py)?.into_any().unbind(), py.None()],
    )?
    .into_any()
    .unbind())
}

struct SnowflakeResultWireEncoder<'a> {
    result: &'a SnowflakeQueryResult,
}

impl RowWireEncoder for SnowflakeResultWireEncoder<'_> {
    fn column_names(&self) -> &[String] {
        &self.result.columns
    }

    fn row_count(&self) -> usize {
        self.result.rows.len()
    }

    fn encode_row(&self, row_idx: usize, sink: &mut dyn WireCellSink) -> Result<(), String> {
        for (idx, cell) in self.result.rows[row_idx].iter().enumerate() {
            emit_snowflake_cell(cell, |wc| sink.write_cell(idx, wc))?;
        }
        Ok(())
    }
}

fn emit_snowflake_cell(
    cell: &SnowflakeCellValue,
    write: impl FnOnce(WireCell<'_>) -> Result<(), String>,
) -> Result<(), String> {
    let wc = match cell {
        SnowflakeCellValue::Null => WireCell::Null,
        SnowflakeCellValue::Bool(b) => WireCell::Bool(*b),
        SnowflakeCellValue::Int64(v) => WireCell::I64(*v),
        SnowflakeCellValue::Float64(v) => WireCell::F64(*v),
        SnowflakeCellValue::String(s) => WireCell::Str(s),
        SnowflakeCellValue::Bytes(b) => WireCell::Bytes(b),
        SnowflakeCellValue::Json(s) => WireCell::JsonText(s.as_bytes()),
    };
    write(wc)
}

fn extract_snowflake_raw_json_value(
    result: &SnowflakeQueryResult,
) -> Result<Option<Vec<u8>>, String> {
    extract_raw_json_value(
        result.columns.len(),
        &result.rows,
        |row| row.first(),
        |cell| match cell {
            SnowflakeCellValue::Json(s) | SnowflakeCellValue::String(s) => Some(s.as_str()),
            _ => None,
        },
        |other, out| emit_snowflake_cell(other, |c| write_json_cell(out, c)),
    )
}

pub(crate) fn encode_snowflake_wire(result: &SnowflakeQueryResult, query: WireQuery) -> WireResult {
    let row_count = if result.columns.is_empty() {
        result
            .num_dml_affected_rows
            .map(|n| n.max(0) as u64)
            .unwrap_or(result.total_rows)
    } else {
        result.rows.len() as u64
    };
    let encoder = SnowflakeResultWireEncoder { result };
    encode_wire_result(&encoder, row_count, query, || {
        extract_snowflake_raw_json_value(result)
    })
}

/// Synchronous pure-Rust Snowflake SQL REST API v2 client.
#[cfg_attr(
    not(Py_GIL_DISABLED),
    pyclass(
        name = "SyncSnowflakeClient",
        module = "vertebra.db.adapters.snowflake._native",
        frozen,
        immutable_type,
        freelist = 128
    )
)]
#[cfg_attr(
    Py_GIL_DISABLED,
    pyclass(
        name = "SyncSnowflakeClient",
        module = "vertebra.db.adapters.snowflake._native",
        frozen,
        immutable_type
    )
)]
pub struct SyncSnowflakeClient {
    inner: Arc<SnowflakeClient>,
}

macro_rules! impl_snowflake_client_pymethods {
    (
        $client:ident,
        cursor = $cursor:ident,
        any_ret = $any_ret:ty,
        list_ret = $list_ret:ty,
        bool_ret = $bool_ret:ty,
        unit_ret = $unit_ret:ty
    ) => {
        #[pymethods]
        impl $client {
            #[new]
            #[pyo3(signature = (
                account,
                *,
                user=None,
                password=None,
                passcode=None,
                authenticator=None,
                private_key_pem=None,
                private_key_passphrase=None,
                token=None,
                token_type="auto",
                token_provider=None,
                warehouse=None,
                role=None,
                database=None,
                schema=None,
                host=None,
                wait_timeout_secs=30,
                query_timeout_ms=None,
                ca_pem=None,
                tls_profile="compatible",
                user_agent=None,
                session_parameters_json=None,
                max_decompressed_chunk_bytes=None,
                prefetch_concurrency=None
            ))]
            fn new(
                py: Python<'_>,
                account: String,
                user: Option<String>,
                password: Option<String>,
                passcode: Option<String>,
                authenticator: Option<String>,
                private_key_pem: Option<&Bound<'_, PyAny>>,
                private_key_passphrase: Option<String>,
                token: Option<String>,
                token_type: &str,
                token_provider: Option<&Bound<'_, PyAny>>,
                warehouse: Option<String>,
                role: Option<String>,
                database: Option<String>,
                schema: Option<String>,
                host: Option<String>,
                wait_timeout_secs: u64,
                query_timeout_ms: Option<u64>,
                ca_pem: Option<&Bound<'_, PyAny>>,
                tls_profile: &str,
                user_agent: Option<String>,
                session_parameters_json: Option<String>,
                max_decompressed_chunk_bytes: Option<usize>,
                prefetch_concurrency: Option<usize>,
            ) -> PyResult<Self> {
                let inner = $crate::sync_client::build_client(
                    py,
                    $crate::sync_client::ClientArgs {
                        account,
                        user,
                        password,
                        passcode,
                        authenticator,
                        private_key_pem,
                        private_key_passphrase,
                        token,
                        token_type: token_type.to_string(),
                        token_provider,
                        warehouse,
                        role,
                        database,
                        schema,
                        host,
                        wait_timeout_secs,
                        query_timeout_ms,
                        ca_pem,
                        tls_profile: tls_profile.to_string(),
                        user_agent,
                        session_parameters_json,
                        max_decompressed_chunk_bytes,
                        prefetch_concurrency,
                    },
                )?;
                Ok(Self { inner })
            }

            #[getter]
            fn account(&self) -> &str {
                self.inner.account()
            }

            #[getter]
            fn base_url(&self) -> &str {
                self.inner.base_url()
            }

            #[getter]
            fn warehouse(&self) -> Option<String> {
                self.inner.session_context().warehouse
            }

            #[getter]
            fn role(&self) -> Option<String> {
                self.inner.session_context().role
            }

            #[getter]
            fn database(&self) -> Option<String> {
                self.inner.session_context().database
            }

            #[getter]
            fn schema(&self) -> Option<String> {
                self.inner.session_context().schema
            }

            #[getter]
            fn closed(&self) -> bool {
                self.inner.is_closed()
            }

            #[pyo3(signature = (sql, *, parameters_json=None, warehouse=None, role=None, database=None, schema=None, wait_timeout_secs=None, query_timeout_ms=None))]
            fn query(
                &self,
                py: Python<'_>,
                sql: String,
                parameters_json: Option<&str>,
                warehouse: Option<String>,
                role: Option<String>,
                database: Option<String>,
                schema: Option<String>,
                wait_timeout_secs: Option<u64>,
                query_timeout_ms: Option<u64>,
            ) -> PyResult<$any_ret> {
                self.inner
                    .ensure_open()
                    .map_err(|e| $crate::errors::snowflake_error_to_py(py, e))?;
                let opts = $crate::sync_client::build_query_options(
                    py,
                    parameters_json,
                    warehouse,
                    role,
                    database,
                    schema,
                    wait_timeout_secs,
                    query_timeout_ms,
                    None,
                )?;
                self.run_query(py, sql, opts)
            }

            #[pyo3(signature = (sql, *, parameters_json=None, warehouse=None, role=None, database=None, schema=None, wait_timeout_secs=None, query_timeout_ms=None, threshold_rows=None))]
            fn query_arrow(
                &self,
                py: Python<'_>,
                sql: String,
                parameters_json: Option<&str>,
                warehouse: Option<String>,
                role: Option<String>,
                database: Option<String>,
                schema: Option<String>,
                wait_timeout_secs: Option<u64>,
                query_timeout_ms: Option<u64>,
                threshold_rows: Option<usize>,
            ) -> PyResult<$any_ret> {
                self.inner
                    .ensure_open()
                    .map_err(|e| $crate::errors::snowflake_error_to_py(py, e))?;
                let opts = $crate::sync_client::build_query_options(
                    py,
                    parameters_json,
                    warehouse,
                    role,
                    database,
                    schema,
                    wait_timeout_secs,
                    query_timeout_ms,
                    threshold_rows,
                )?;
                self.run_query_arrow(py, sql, opts)
            }

            #[pyo3(signature = (sql, *, parameters_json=None, warehouse=None, role=None, database=None, schema=None, query_timeout_ms=None))]
            fn fetch_rows(
                &self,
                py: Python<'_>,
                sql: String,
                parameters_json: Option<&str>,
                warehouse: Option<String>,
                role: Option<String>,
                database: Option<String>,
                schema: Option<String>,
                query_timeout_ms: Option<u64>,
            ) -> PyResult<$list_ret> {
                self.inner
                    .ensure_open()
                    .map_err(|e| $crate::errors::snowflake_error_to_py(py, e))?;
                let opts = $crate::sync_client::build_query_options(
                    py,
                    parameters_json,
                    warehouse,
                    role,
                    database,
                    schema,
                    None,
                    query_timeout_ms,
                    None,
                )?;
                self.run_fetch_rows(py, sql, opts)
            }

            #[pyo3(signature = (sql, *, parameters_json=None, warehouse=None, role=None, database=None, schema=None, query_timeout_ms=None))]
            fn fetch_dicts(
                &self,
                py: Python<'_>,
                sql: String,
                parameters_json: Option<&str>,
                warehouse: Option<String>,
                role: Option<String>,
                database: Option<String>,
                schema: Option<String>,
                query_timeout_ms: Option<u64>,
            ) -> PyResult<$list_ret> {
                self.inner
                    .ensure_open()
                    .map_err(|e| $crate::errors::snowflake_error_to_py(py, e))?;
                let opts = $crate::sync_client::build_query_options(
                    py,
                    parameters_json,
                    warehouse,
                    role,
                    database,
                    schema,
                    None,
                    query_timeout_ms,
                    None,
                )?;
                self.run_fetch_dicts(py, sql, opts)
            }

            #[pyo3(signature = (sql, *, parameters_json=None, warehouse=None, role=None, database=None, schema=None, query_timeout_ms=None))]
            fn fetch_value(
                &self,
                py: Python<'_>,
                sql: String,
                parameters_json: Option<&str>,
                warehouse: Option<String>,
                role: Option<String>,
                database: Option<String>,
                schema: Option<String>,
                query_timeout_ms: Option<u64>,
            ) -> PyResult<$any_ret> {
                self.inner
                    .ensure_open()
                    .map_err(|e| $crate::errors::snowflake_error_to_py(py, e))?;
                let opts = $crate::sync_client::build_query_options(
                    py,
                    parameters_json,
                    warehouse,
                    role,
                    database,
                    schema,
                    None,
                    query_timeout_ms,
                    None,
                )?;
                self.run_fetch_value(py, sql, opts)
            }

            #[pyo3(signature = (sql, *, parameters_json=None, warehouse=None, role=None, database=None, schema=None, query_timeout_ms=None, status=200))]
            fn fetch_json_bytes(
                &self,
                py: Python<'_>,
                sql: String,
                parameters_json: Option<&str>,
                warehouse: Option<String>,
                role: Option<String>,
                database: Option<String>,
                schema: Option<String>,
                query_timeout_ms: Option<u64>,
                status: i64,
            ) -> PyResult<$any_ret> {
                self.fetch_wire(
                    py,
                    sql,
                    parameters_json,
                    warehouse,
                    role,
                    database,
                    schema,
                    query_timeout_ms,
                    status,
                    vertebra_db::wire_encode::WireQuery::Rows(
                        vertebra_db::wire_encode::WireOutputFormat::JsonBytes,
                    ),
                )
            }

            #[pyo3(signature = (sql, *, parameters_json=None, warehouse=None, role=None, database=None, schema=None, query_timeout_ms=None, status=200))]
            fn fetch_msgpack_bytes(
                &self,
                py: Python<'_>,
                sql: String,
                parameters_json: Option<&str>,
                warehouse: Option<String>,
                role: Option<String>,
                database: Option<String>,
                schema: Option<String>,
                query_timeout_ms: Option<u64>,
                status: i64,
            ) -> PyResult<$any_ret> {
                self.fetch_wire(
                    py,
                    sql,
                    parameters_json,
                    warehouse,
                    role,
                    database,
                    schema,
                    query_timeout_ms,
                    status,
                    vertebra_db::wire_encode::WireQuery::Rows(
                        vertebra_db::wire_encode::WireOutputFormat::MsgPackBytes,
                    ),
                )
            }

            #[pyo3(signature = (sql, *, parameters_json=None, warehouse=None, role=None, database=None, schema=None, query_timeout_ms=None, status=200))]
            fn fetch_raw_json_value(
                &self,
                py: Python<'_>,
                sql: String,
                parameters_json: Option<&str>,
                warehouse: Option<String>,
                role: Option<String>,
                database: Option<String>,
                schema: Option<String>,
                query_timeout_ms: Option<u64>,
                status: i64,
            ) -> PyResult<$any_ret> {
                self.fetch_wire(
                    py,
                    sql,
                    parameters_json,
                    warehouse,
                    role,
                    database,
                    schema,
                    query_timeout_ms,
                    status,
                    vertebra_db::wire_encode::WireQuery::JsonValue,
                )
            }

            #[pyo3(signature = (sql, *, parameters_json=None, warehouse=None, role=None, database=None, schema=None, query_timeout_ms=None))]
            fn execute_dml(
                &self,
                py: Python<'_>,
                sql: String,
                parameters_json: Option<&str>,
                warehouse: Option<String>,
                role: Option<String>,
                database: Option<String>,
                schema: Option<String>,
                query_timeout_ms: Option<u64>,
            ) -> PyResult<$any_ret> {
                self.inner
                    .ensure_open()
                    .map_err(|e| $crate::errors::snowflake_error_to_py(py, e))?;
                let opts = $crate::sync_client::build_query_options(
                    py,
                    parameters_json,
                    warehouse,
                    role,
                    database,
                    schema,
                    None,
                    query_timeout_ms,
                    None,
                )?;
                self.run_execute_dml(py, sql, opts)
            }

            fn ping(&self, py: Python<'_>) -> PyResult<$bool_ret> {
                self.run_ping(py)
            }

            #[pyo3(signature = (statement_handle=None))]
            fn cancel(
                &self,
                py: Python<'_>,
                statement_handle: Option<String>,
            ) -> PyResult<$unit_ret> {
                self.run_cancel(py, statement_handle)
            }

            fn attach_lease(&self, py: Python<'_>, release: &Bound<'_, PyAny>) -> PyResult<()> {
                $crate::sync_client::attach_client_lease(py, &self.inner, release)
            }

            fn close(&self, py: Python<'_>) -> PyResult<$unit_ret> {
                self.run_close(py)
            }

            #[pyo3(signature = (*, warehouse=None, role=None, database=None, schema=None, wait_timeout_secs=None, query_timeout_ms=None, param_encoder=None, lazy_begin=false))]
            fn cursor(
                &self,
                py: Python<'_>,
                warehouse: Option<String>,
                role: Option<String>,
                database: Option<String>,
                schema: Option<String>,
                wait_timeout_secs: Option<u64>,
                query_timeout_ms: Option<u64>,
                param_encoder: Option<&Bound<'_, PyAny>>,
                lazy_begin: bool,
            ) -> PyResult<$cursor> {
                let _ = lazy_begin;
                self.inner
                    .ensure_open()
                    .map_err(|e| $crate::errors::snowflake_error_to_py(py, e))?;
                let (opts, encoder) = $crate::sync_client::build_cursor_options(
                    warehouse,
                    role,
                    database,
                    schema,
                    wait_timeout_secs,
                    query_timeout_ms,
                    param_encoder,
                )?;
                Ok($cursor::new(Arc::clone(&self.inner), opts, encoder))
            }
        }
    };
}

pub(crate) use impl_snowflake_client_pymethods;

impl SyncSnowflakeClient {
    fn run_statement<R>(
        &self,
        py: Python<'_>,
        sql: String,
        opts: SnowflakeQueryOptions,
        map_ok: impl FnOnce(Python<'_>, &SnowflakeQueryResult) -> PyResult<R>,
    ) -> PyResult<R> {
        let client = Arc::clone(&self.inner);
        let result = run_sync_with_completion_queue(py, async move {
            client.execute_statement(&sql, &opts).await
        })
        .map_err(|e| snowflake_error_to_py(py, e))?;
        map_ok(py, &result)
    }

    fn run_query(
        &self,
        py: Python<'_>,
        sql: String,
        opts: SnowflakeQueryOptions,
    ) -> PyResult<Py<PyAny>> {
        self.run_statement(py, sql, opts, query_result_to_py)
    }

    fn run_query_arrow(
        &self,
        py: Python<'_>,
        sql: String,
        opts: SnowflakeQueryOptions,
    ) -> PyResult<Py<PyAny>> {
        let threshold = opts
            .threshold_rows
            .unwrap_or(DEFAULT_ARROW_SHM_THRESHOLD_ROWS);
        let client = Arc::clone(&self.inner);
        let delivery = run_sync_with_completion_queue(py, async move {
            client.select_to_arrow(&sql, &opts, threshold).await
        })
        .map_err(|e| snowflake_error_to_py(py, e))?;
        construct_py_arrow_delivery(py, delivery)
    }

    fn run_fetch_rows(
        &self,
        py: Python<'_>,
        sql: String,
        opts: SnowflakeQueryOptions,
    ) -> PyResult<Py<PyList>> {
        self.run_statement(py, sql, opts, |py, result| {
            let tuples = rows_to_tuples(py, result)?;
            Ok(PyList::new(py, tuples)?.unbind())
        })
    }

    fn run_fetch_dicts(
        &self,
        py: Python<'_>,
        sql: String,
        opts: SnowflakeQueryOptions,
    ) -> PyResult<Py<PyList>> {
        self.run_statement(py, sql, opts, |py, result| {
            Ok(rows_to_dicts(py, result)?.unbind())
        })
    }

    fn run_fetch_value(
        &self,
        py: Python<'_>,
        sql: String,
        opts: SnowflakeQueryOptions,
    ) -> PyResult<Py<PyAny>> {
        self.run_statement(py, sql, opts, extract_first_value)
    }

    fn run_execute_dml(
        &self,
        py: Python<'_>,
        sql: String,
        opts: SnowflakeQueryOptions,
    ) -> PyResult<Py<PyAny>> {
        self.run_statement(py, sql, opts, extract_dml_outcome)
    }

    fn run_ping(&self, py: Python<'_>) -> PyResult<bool> {
        let client = Arc::clone(&self.inner);
        run_sync_with_completion_queue(py, async move { client.ping().await })
            .map_err(|e| snowflake_error_to_py(py, e))
    }

    fn run_cancel(&self, py: Python<'_>, statement_handle: Option<String>) -> PyResult<()> {
        let client = Arc::clone(&self.inner);
        run_sync_with_completion_queue(py, async move {
            client.cancel_statement(statement_handle.as_deref()).await
        })
        .map_err(|e| snowflake_error_to_py(py, e))
    }

    fn run_close(&self, py: Python<'_>) -> PyResult<()> {
        let client = Arc::clone(&self.inner);
        let res = run_sync_with_completion_queue(py, async move { client.close().await });
        self.inner.release_lease(py);
        res.map_err(|e| snowflake_error_to_py(py, e))
    }

    fn fetch_wire(
        &self,
        py: Python<'_>,
        sql: String,
        parameters_json: Option<&str>,
        warehouse: Option<String>,
        role: Option<String>,
        database: Option<String>,
        schema: Option<String>,
        query_timeout_ms: Option<u64>,
        status: i64,
        query: WireQuery,
    ) -> PyResult<Py<PyAny>> {
        let status = raw_status(status)?;
        self.inner
            .ensure_open()
            .map_err(|e| snowflake_error_to_py(py, e))?;
        let opts = build_query_options(
            py,
            parameters_json,
            warehouse,
            role,
            database,
            schema,
            None,
            query_timeout_ms,
            None,
        )?;
        let client = Arc::clone(&self.inner);
        let encoded = run_sync_with_completion_queue(py, async move {
            let result = client.execute_statement(&sql, &opts).await?;
            Ok::<WireResult, SnowflakeError>(encode_snowflake_wire(&result, query))
        })
        .map_err(|e| snowflake_error_to_py(py, e))?;
        encoded.into_response(py, status)
    }
}

impl_snowflake_client_pymethods!(
    SyncSnowflakeClient,
    cursor = SyncSnowflakeCursor,
    any_ret = Py<PyAny>,
    list_ret = Py<PyList>,
    bool_ret = bool,
    unit_ret = ()
);

/// Register `SyncSnowflakeClient` on `vertebra.db.adapters.snowflake._native`.
pub(crate) fn register(m: &Bound<'_, PyModule>) -> PyResult<()> {
    m.add_class::<SyncSnowflakeClient>()?;
    Ok(())
}
