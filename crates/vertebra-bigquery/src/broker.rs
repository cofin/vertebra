//! Shared-memory broker backend and `PyCapsule` entrypoint for Google Cloud BigQuery
//! (`DIALECT_TAG_BIGQUERY = 7`).

use std::collections::BTreeMap;
use std::sync::Arc;

use arrow_array::{
    ArrayRef, BinaryArray, BooleanArray, Float64Array, Int64Array, RecordBatch, StringArray,
    TimestampMicrosecondArray,
};
use arrow_ipc::writer::StreamWriter;
use arrow_schema::{DataType, Field, Schema, TimeUnit};
use base64::Engine as _;
use base64::engine::general_purpose::STANDARD as BASE64_STD;
#[cfg(feature = "pyo3")]
use pyo3::prelude::*;
#[cfg(feature = "pyo3")]
use pyo3::types::PyCapsule;
use serde_json::{Map as JsonMap, Value as JsonValue};
use vertebra_core::broker::DIALECT_TAG_BIGQUERY;
use vertebra_db::broker_state::{
    BrokerArrowResult, BrokerDialect, BrokerExecOutcome, BrokerPinnedOp, BrokerRequestContext,
    BrokerUnpinnedOp, GenericBrokerEngine, split_ipc_into_pages,
};
use vertebra_db::gcp::{code_number, gax_error_info, http_code};
#[cfg(feature = "pyo3")]
use vertebra_db::new_broker_engine_pycapsule;
use vertebra_db::runtime::block_on_runtime;
use vertebra_db::sql_text::strip_leading_sql_comments;
use vertebra_db::{
    BrokerEngineBackend, BrokerPoolBackend, DbRpcDecodedRequest, DbRpcScalar, PlaceholderStyle,
    normalize_placeholders,
};

use crate::client::{BigQueryClient, BigQueryClientConfig, BigQueryError, parse_tls_profile};
use crate::codec::{
    BigQueryCellValue, BigQueryFieldSchema, BigQueryParamValue, BigQueryQueryOptions,
    BigQueryQueryParameter, BigQueryQueryResult,
};

const BIGQUERY_MAX_ACTIVE_SHM: usize = 64;

#[derive(Debug, thiserror::Error)]
pub(crate) enum BigQueryBrokerError {
    #[error(transparent)]
    Client(#[from] BigQueryError),
    #[error("{0}")]
    NotSupported(String),
}

struct BigQueryBrokerPool {
    client: Arc<BigQueryClient>,
}

struct BigQueryPinnedConn;

fn parse_bigquery_broker_dsn(dsn: &str, max_size: u32) -> Result<BigQueryClientConfig, String> {
    if max_size == 0 {
        return Err("BigQuery pool max_size must be >= 1".to_string());
    }
    let trimmed = dsn.trim();
    if trimmed.is_empty() || trimmed.contains('\0') {
        return Err("BigQuery DSN must not be empty or contain NUL bytes".to_string());
    }
    let Some((scheme, rest)) = trimmed.split_once("://") else {
        return Err("BigQuery DSN must use the `bigquery://` scheme".to_string());
    };
    if !scheme.eq_ignore_ascii_case("bigquery") {
        return Err(format!(
            "invalid BigQuery DSN scheme `{scheme}://` (expected `bigquery://`)"
        ));
    }

    let without_fragment = rest.split_once('#').map_or(rest, |(before, _)| before);
    let (target, query_opt) = without_fragment
        .split_once('?')
        .map_or((without_fragment, None), |(t, q)| (t, Some(q)));

    let mut path_parts = target.split('/');
    let raw_project = path_parts.next().unwrap_or("").trim();
    if raw_project.is_empty() {
        return Err("BigQuery DSN must specify a non-empty project ID".to_string());
    }
    if raw_project.contains(char::is_whitespace) || raw_project.contains('@') {
        return Err("BigQuery DSN project ID contains invalid characters".to_string());
    }

    let remaining_segments: Vec<&str> = path_parts
        .map(str::trim)
        .filter(|seg| !seg.is_empty())
        .collect();
    if remaining_segments.len() > 1 {
        return Err(
            "BigQuery DSN path accepts at most one dataset segment (`bigquery://<project>/<dataset>`)"
                .to_string(),
        );
    }

    let mut cfg = BigQueryClientConfig::new(raw_project);
    cfg.pool_size = (max_size as usize).max(1);
    if let Some(dataset) = remaining_segments.first() {
        cfg.dataset_id = Some((*dataset).to_string());
    }

    if let Some(raw_query) = query_opt {
        for (raw_key, raw_val) in url::form_urlencoded::parse(raw_query.as_bytes()) {
            let key = raw_key.trim().to_ascii_lowercase();
            let val = raw_val.trim();
            if val.is_empty() {
                continue;
            }
            match key.as_str() {
                "dataset" | "dataset_id" => {
                    cfg.dataset_id = Some(val.to_string());
                }
                "location" => {
                    cfg.location = Some(val.to_string());
                }
                "rest_endpoint" | "endpoint" => {
                    validate_endpoint_url(val, "rest_endpoint")?;
                    cfg.rest_endpoint = val.to_string();
                }
                "storage_endpoint" => {
                    validate_endpoint_url(val, "storage_endpoint")?;
                    cfg.storage_endpoint = val.to_string();
                }
                "access_token" | "auth_token" | "bearer_token" => {
                    cfg.auth_options
                        .insert("access_token".to_string(), val.to_string());
                }
                "quota_project_id" | "quota_project" => {
                    cfg.auth_options
                        .insert("quota_project_id".to_string(), val.to_string());
                }
                "allow_ambient_adc" => {
                    cfg.auth_options
                        .insert("allow_ambient_adc".to_string(), val.to_string());
                }
                "service_account"
                | "service_account_path"
                | "application_credentials"
                | "application_credentials_path" => {
                    cfg.auth_options.insert(key, val.to_string());
                }
                "tls_profile" => {
                    cfg.tls_profile = parse_tls_profile(val).map_err(|e| e.to_string())?;
                }
                "maximum_bytes_billed" => {
                    let parsed = val.parse::<i64>().map_err(|_| {
                        "invalid BigQuery DSN `maximum_bytes_billed` integer".to_string()
                    })?;
                    cfg.maximum_bytes_billed = Some(parsed);
                }
                "job_timeout_ms" => {
                    let parsed = val
                        .parse::<u64>()
                        .map_err(|_| "invalid BigQuery DSN `job_timeout_ms` integer".to_string())?;
                    cfg.job_timeout_ms = Some(parsed);
                }
                "priority" => {
                    cfg.priority = Some(val.to_string());
                }
                _ => {}
            }
        }
    }

    Ok(cfg)
}

fn validate_endpoint_url(raw: &str, label: &str) -> Result<(), String> {
    if let Some((scheme, _)) = raw.split_once("://")
        && !scheme.eq_ignore_ascii_case("http")
        && !scheme.eq_ignore_ascii_case("https")
    {
        return Err(format!(
            "invalid BigQuery DSN `{label}` scheme `{scheme}` (expected http or https)"
        ));
    }
    Ok(())
}

fn sql_returns_rows(sql: &str) -> bool {
    let trimmed = strip_leading_sql_comments(sql).trim_start();
    let unparen = trimmed.trim_start_matches('(').trim_start();
    let keyword: String = unparen
        .chars()
        .take_while(|c| c.is_ascii_alphabetic() || *c == '_')
        .collect();
    matches!(
        keyword.to_ascii_uppercase().as_str(),
        "SELECT" | "WITH" | "TABLE" | "VALUES" | "SHOW" | "DESCRIBE" | "DESC" | "EXPLAIN" | "FROM"
    )
}

fn scalar_to_bigquery_param(scalar: &DbRpcScalar) -> BigQueryParamValue {
    match scalar {
        DbRpcScalar::Null => BigQueryParamValue::Null("STRING".to_string()),
        DbRpcScalar::Bool(b) => BigQueryParamValue::Bool(*b),
        DbRpcScalar::Int(v) => BigQueryParamValue::Int64(*v),
        DbRpcScalar::UInt(v) => match i64::try_from(*v) {
            Ok(i) => BigQueryParamValue::Int64(i),
            Err(_) => BigQueryParamValue::Numeric(v.to_string()),
        },
        DbRpcScalar::Float(f) => BigQueryParamValue::Float64(*f),
        DbRpcScalar::Str(s) => BigQueryParamValue::String(s.clone()),
        DbRpcScalar::Bytes(b) => BigQueryParamValue::Bytes(b.clone()),
    }
}

fn prepare_bigquery_sql_and_params(
    sql: &str,
    params: &[DbRpcScalar],
    named_params: Option<&BTreeMap<String, DbRpcScalar>>,
) -> (String, Vec<BigQueryQueryParameter>) {
    if let Some(named_map) = named_params {
        let encoded = named_map
            .iter()
            .map(|(k, v)| BigQueryQueryParameter::named(k.clone(), scalar_to_bigquery_param(v)))
            .collect();
        (sql.to_owned(), encoded)
    } else if !params.is_empty() {
        let (norm_sql, _) = normalize_placeholders(sql, PlaceholderStyle::QuestionMark);
        let encoded = params
            .iter()
            .map(|v| BigQueryQueryParameter::positional(scalar_to_bigquery_param(v)))
            .collect();
        (norm_sql, encoded)
    } else {
        (sql.to_owned(), Vec::new())
    }
}

fn bigquery_cell_to_json_value(cell: &BigQueryCellValue) -> JsonValue {
    match cell {
        BigQueryCellValue::Null => JsonValue::Null,
        BigQueryCellValue::Bool(b) => JsonValue::Bool(*b),
        BigQueryCellValue::Int64(v) => JsonValue::from(*v),
        BigQueryCellValue::Float64(f) => {
            serde_json::Number::from_f64(*f).map_or(JsonValue::Null, JsonValue::Number)
        }
        BigQueryCellValue::String(s) => JsonValue::String(s.clone()),
        BigQueryCellValue::Json(s) => {
            serde_json::from_str::<JsonValue>(s).unwrap_or_else(|_| JsonValue::String(s.clone()))
        }
        BigQueryCellValue::Bytes(b) => JsonValue::String(BASE64_STD.encode(b)),
        BigQueryCellValue::Array(items) => {
            JsonValue::Array(items.iter().map(bigquery_cell_to_json_value).collect())
        }
        BigQueryCellValue::Struct(fields) => {
            let mut map = JsonMap::with_capacity(fields.len());
            for (k, v) in fields {
                map.insert(k.clone(), bigquery_cell_to_json_value(v));
            }
            JsonValue::Object(map)
        }
    }
}

fn bigquery_cell_to_scalar(cell: &BigQueryCellValue) -> DbRpcScalar {
    match cell {
        BigQueryCellValue::Null => DbRpcScalar::Null,
        BigQueryCellValue::Bool(b) => DbRpcScalar::Bool(*b),
        BigQueryCellValue::Int64(v) => DbRpcScalar::Int(*v),
        BigQueryCellValue::Float64(f) => DbRpcScalar::Float(*f),
        BigQueryCellValue::String(s) | BigQueryCellValue::Json(s) => DbRpcScalar::Str(s.clone()),
        BigQueryCellValue::Bytes(b) => DbRpcScalar::Bytes(b.clone()),
        BigQueryCellValue::Array(_) | BigQueryCellValue::Struct(_) => {
            DbRpcScalar::Str(bigquery_cell_to_json_value(cell).to_string())
        }
    }
}

fn bigquery_cell_to_string(cell: &BigQueryCellValue) -> Option<String> {
    match cell {
        BigQueryCellValue::Null => None,
        BigQueryCellValue::Bool(b) => Some(if *b { "true" } else { "false" }.to_string()),
        BigQueryCellValue::Int64(v) => Some(v.to_string()),
        BigQueryCellValue::Float64(f) => Some(f.to_string()),
        BigQueryCellValue::String(s) | BigQueryCellValue::Json(s) => Some(s.clone()),
        BigQueryCellValue::Bytes(b) => Some(BASE64_STD.encode(b)),
        BigQueryCellValue::Array(_) | BigQueryCellValue::Struct(_) => {
            Some(bigquery_cell_to_json_value(cell).to_string())
        }
    }
}

fn arrow_type_for_bigquery_field(field: &BigQueryFieldSchema) -> DataType {
    if field.mode.eq_ignore_ascii_case("REPEATED") {
        return DataType::Utf8;
    }
    match field.field_type.to_ascii_uppercase().as_str() {
        "BOOL" | "BOOLEAN" => DataType::Boolean,
        "INT64" | "INTEGER" => DataType::Int64,
        "FLOAT64" | "FLOAT" => DataType::Float64,
        "BYTES" => DataType::Binary,
        "TIMESTAMP" => DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into())),
        _ => DataType::Utf8,
    }
}

fn resolve_bigquery_column_type(
    field: &BigQueryFieldSchema,
    rows: &[Vec<BigQueryCellValue>],
    col_idx: usize,
) -> DataType {
    let declared = arrow_type_for_bigquery_field(field);
    if rows.is_empty() {
        return declared;
    }
    let compatible = match declared {
        DataType::Boolean => rows.iter().all(|row| {
            matches!(
                row.get(col_idx),
                None | Some(BigQueryCellValue::Null | BigQueryCellValue::Bool(_))
            )
        }),
        DataType::Int64 => rows.iter().all(|row| {
            matches!(
                row.get(col_idx),
                None | Some(BigQueryCellValue::Null | BigQueryCellValue::Int64(_))
            )
        }),
        DataType::Float64 => rows.iter().all(|row| {
            matches!(
                row.get(col_idx),
                None | Some(
                    BigQueryCellValue::Null
                        | BigQueryCellValue::Float64(_)
                        | BigQueryCellValue::Int64(_)
                )
            )
        }),
        DataType::Binary => rows.iter().all(|row| {
            matches!(
                row.get(col_idx),
                None | Some(BigQueryCellValue::Null | BigQueryCellValue::Bytes(_))
            )
        }),
        DataType::Timestamp(TimeUnit::Microsecond, _) => rows.iter().all(|row| {
            matches!(
                row.get(col_idx),
                None | Some(BigQueryCellValue::Null | BigQueryCellValue::Int64(_))
            )
        }),
        _ => true,
    };
    if compatible { declared } else { DataType::Utf8 }
}

fn encode_bigquery_result_to_ipc(
    result: &BigQueryQueryResult,
) -> Result<Vec<u8>, BigQueryBrokerError> {
    let effective_schema: Vec<BigQueryFieldSchema> = if !result.schema.is_empty() {
        result.schema.clone()
    } else {
        result
            .columns
            .iter()
            .map(|name| BigQueryFieldSchema {
                name: name.clone(),
                field_type: "STRING".to_string(),
                mode: "NULLABLE".to_string(),
                fields: Vec::new(),
            })
            .collect()
    };

    let mut fields = Vec::with_capacity(effective_schema.len());
    let mut arrays: Vec<ArrayRef> = Vec::with_capacity(effective_schema.len());

    for (col_idx, bq_field) in effective_schema.iter().enumerate() {
        let data_type = resolve_bigquery_column_type(bq_field, &result.rows, col_idx);
        let has_null = result
            .rows
            .iter()
            .any(|row| matches!(row.get(col_idx), None | Some(BigQueryCellValue::Null)));
        let nullable = !bq_field.mode.eq_ignore_ascii_case("REQUIRED") || has_null;

        if !result.rows.is_empty() {
            let array: ArrayRef = match &data_type {
                DataType::Boolean => {
                    let arr: BooleanArray = result
                        .rows
                        .iter()
                        .map(|row| match row.get(col_idx) {
                            Some(BigQueryCellValue::Bool(b)) => Some(*b),
                            _ => None,
                        })
                        .collect();
                    Arc::new(arr)
                }
                DataType::Int64 => {
                    let arr: Int64Array = result
                        .rows
                        .iter()
                        .map(|row| match row.get(col_idx) {
                            Some(BigQueryCellValue::Int64(v)) => Some(*v),
                            _ => None,
                        })
                        .collect();
                    Arc::new(arr)
                }
                DataType::Float64 => {
                    let arr: Float64Array = result
                        .rows
                        .iter()
                        .map(|row| match row.get(col_idx) {
                            Some(BigQueryCellValue::Float64(f)) => Some(*f),
                            Some(BigQueryCellValue::Int64(v)) => Some(*v as f64),
                            _ => None,
                        })
                        .collect();
                    Arc::new(arr)
                }
                DataType::Binary => {
                    let arr: BinaryArray = result
                        .rows
                        .iter()
                        .map(|row| match row.get(col_idx) {
                            Some(BigQueryCellValue::Bytes(b)) => Some(b.as_slice()),
                            _ => None,
                        })
                        .collect();
                    Arc::new(arr)
                }
                DataType::Timestamp(TimeUnit::Microsecond, tz) => {
                    let arr: TimestampMicrosecondArray = result
                        .rows
                        .iter()
                        .map(|row| match row.get(col_idx) {
                            Some(BigQueryCellValue::Int64(micros)) => Some(*micros),
                            _ => None,
                        })
                        .collect();
                    Arc::new(arr.with_timezone_opt(tz.clone()))
                }
                _ => {
                    let arr: StringArray = result
                        .rows
                        .iter()
                        .map(|row| row.get(col_idx).and_then(bigquery_cell_to_string))
                        .collect();
                    Arc::new(arr)
                }
            };
            arrays.push(array);
        }
        fields.push(Field::new(&bq_field.name, data_type, nullable));
    }

    let schema = Arc::new(Schema::new(fields));
    let mut writer = StreamWriter::try_new(Vec::new(), schema.as_ref()).map_err(|e| {
        BigQueryBrokerError::Client(BigQueryError::Shm(format!(
            "failed to initialize BigQuery Arrow IPC writer: {e}"
        )))
    })?;
    if !result.rows.is_empty() {
        let batch = RecordBatch::try_new(Arc::clone(&schema), arrays).map_err(|e| {
            BigQueryBrokerError::Client(BigQueryError::Shm(format!(
                "failed to construct BigQuery Arrow RecordBatch: {e}"
            )))
        })?;
        writer.write(&batch).map_err(|e| {
            BigQueryBrokerError::Client(BigQueryError::Shm(format!(
                "failed to write BigQuery Arrow RecordBatch: {e}"
            )))
        })?;
    }
    writer.finish().map_err(|e| {
        BigQueryBrokerError::Client(BigQueryError::Shm(format!(
            "failed to finish BigQuery Arrow IPC stream: {e}"
        )))
    })?;
    writer.into_inner().map_err(|e| {
        BigQueryBrokerError::Client(BigQueryError::Shm(format!(
            "failed to extract BigQuery Arrow IPC bytes: {e}"
        )))
    })
}

fn classify_gcp_code(code: i32) -> (&'static str, Option<String>) {
    match code {
        1 => ("QueryCancelledError", Some("57014".to_string())),
        3 | 9 => ("ProgrammingError", None),
        4 => ("OperationalError", Some("57014".to_string())),
        5 => ("NotFoundError", None),
        6 => ("IntegrityError", None),
        7 | 8 | 16 => ("OperationalError", None),
        10 => ("SerializationFailure", Some("40001".to_string())),
        11 | 15 => ("DataError", None),
        12 => ("NotSupportedError", None),
        13 => ("InternalError", None),
        14 => ("ConnectionFailure", None),
        _ => ("DatabaseError", None),
    }
}

fn classify_bigquery_error(err: &BigQueryBrokerError) -> (&'static str, Option<String>) {
    match err {
        BigQueryBrokerError::NotSupported(_) => ("NotSupportedError", None),
        BigQueryBrokerError::Client(inner) => match inner {
            BigQueryError::Auth(_) => ("OperationalError", None),
            BigQueryError::Http(_) => ("ConnectionFailure", None),
            BigQueryError::Shm(_) | BigQueryError::AppendVerification(_) => {
                ("OperationalError", None)
            }
            BigQueryError::RowErrors(_) => ("DataError", None),
            BigQueryError::InvalidArgument(_) => ("InterfaceError", None),
            BigQueryError::Api {
                status,
                canonical_status,
                ..
            } => {
                let code = canonical_status
                    .as_deref()
                    .and_then(|raw| {
                        if raw.trim().eq_ignore_ascii_case("UNKNOWN") {
                            Some(2)
                        } else {
                            let parsed = code_number(raw);
                            (parsed != 2).then_some(parsed)
                        }
                    })
                    .unwrap_or_else(|| http_code(*status));
                classify_gcp_code(code)
            }
            BigQueryError::Client(gax_err) => {
                let info = gax_error_info(gax_err);
                classify_gcp_code(info.code)
            }
        },
    }
}

fn execute_bigquery_query(
    pool: &Arc<BigQueryBrokerPool>,
    sql: &str,
    params: &[DbRpcScalar],
    named_params: Option<&BTreeMap<String, DbRpcScalar>>,
) -> Result<BigQueryQueryResult, BigQueryBrokerError> {
    let (exec_sql, bound_params) = prepare_bigquery_sql_and_params(sql, params, named_params);
    let client = Arc::clone(&pool.client);
    let opts = BigQueryQueryOptions::default();
    let res = block_on_runtime(async move {
        client
            .query_with_options(&exec_sql, &bound_params, &opts)
            .await
    })?;
    Ok(res)
}

fn query_result_to_outcome(result: BigQueryQueryResult) -> BrokerExecOutcome {
    if result.columns.is_empty() && result.schema.is_empty() {
        return BrokerExecOutcome::Count {
            rowcount: result.num_dml_affected_rows.unwrap_or(0),
            lastrowid: None,
        };
    }
    let columns = if !result.columns.is_empty() {
        result.columns
    } else {
        result.schema.into_iter().map(|f| f.name).collect()
    };
    let rows: Vec<Vec<DbRpcScalar>> = result
        .rows
        .iter()
        .map(|row| row.iter().map(bigquery_cell_to_scalar).collect())
        .collect();
    let rowcount = i64::try_from(rows.len()).unwrap_or(i64::MAX);
    BrokerExecOutcome::Rows {
        rowcount,
        columns,
        rows,
    }
}

struct BigQueryBrokerDialect;

impl BrokerDialect for BigQueryBrokerDialect {
    type Pool = BigQueryBrokerPool;
    type Conn = BigQueryPinnedConn;
    type CancelToken = ();
    type Error = BigQueryBrokerError;

    fn dialect_tag(&self) -> u16 {
        DIALECT_TAG_BIGQUERY
    }

    fn dialect_name(&self) -> &'static str {
        "bigquery"
    }

    fn placeholder_style(&self) -> PlaceholderStyle {
        PlaceholderStyle::QuestionMark
    }

    fn supports_named_params(&self) -> bool {
        true
    }

    fn max_active_shm_per_pool(&self) -> Option<usize> {
        Some(BIGQUERY_MAX_ACTIVE_SHM)
    }

    fn open_pool(&self, dsn: &str, max_size: u32) -> Result<Arc<Self::Pool>, String> {
        let cfg = parse_bigquery_broker_dsn(dsn, max_size)?;
        let client = BigQueryClient::new(cfg).map_err(|e| e.to_string())?;
        Ok(Arc::new(BigQueryBrokerPool {
            client: Arc::new(client),
        }))
    }

    fn begin_close_pool(&self, pool: &Arc<Self::Pool>) {
        pool.client.close();
    }

    fn close_pool(&self, pool: Arc<Self::Pool>) {
        pool.client.close();
    }

    fn acquire_native(
        &self,
        pool: &Arc<Self::Pool>,
        _ctx: BrokerRequestContext,
    ) -> Result<Self::Conn, Self::Error> {
        pool.client.ensure_open()?;
        Ok(BigQueryPinnedConn)
    }

    fn execute_pinned(
        &self,
        pool: &Arc<Self::Pool>,
        _conn: &mut Self::Conn,
        op: BrokerPinnedOp<'_>,
        _ctx: BrokerRequestContext,
    ) -> Result<BrokerExecOutcome, Self::Error> {
        match op {
            BrokerPinnedOp::Execute {
                sql,
                params,
                named_params,
            } => {
                let res = execute_bigquery_query(pool, sql, params, named_params)?;
                Ok(query_result_to_outcome(res))
            }
            BrokerPinnedOp::Begin(_) => Err(BigQueryBrokerError::NotSupported(
                "explicit multi-statement transactions (BEGIN) are not supported by the BigQuery broker pool"
                    .to_string(),
            )),
            BrokerPinnedOp::Commit => Err(BigQueryBrokerError::NotSupported(
                "explicit transactions (COMMIT) are not supported by the BigQuery broker pool"
                    .to_string(),
            )),
            BrokerPinnedOp::Rollback => Err(BigQueryBrokerError::NotSupported(
                "explicit transactions (ROLLBACK) are not supported by the BigQuery broker pool"
                    .to_string(),
            )),
            BrokerPinnedOp::Savepoint(_)
            | BrokerPinnedOp::ReleaseSavepoint(_)
            | BrokerPinnedOp::RollbackToSavepoint(_) => Err(BigQueryBrokerError::NotSupported(
                "savepoints are not supported by the BigQuery broker pool".to_string(),
            )),
            BrokerPinnedOp::ExecuteMany { .. } => Err(BigQueryBrokerError::NotSupported(
                "EXECUTE_MANY is not supported by the BigQuery broker pool".to_string(),
            )),
        }
    }

    fn execute_unpinned(
        &self,
        pool: &Arc<Self::Pool>,
        op: BrokerUnpinnedOp<'_>,
        _ctx: BrokerRequestContext,
    ) -> Result<BrokerExecOutcome, Self::Error> {
        match op {
            BrokerUnpinnedOp::Execute {
                sql,
                params,
                named_params,
            } => {
                let res = execute_bigquery_query(pool, sql, params, named_params)?;
                Ok(query_result_to_outcome(res))
            }
            BrokerUnpinnedOp::ExecuteMany { .. } => Err(BigQueryBrokerError::NotSupported(
                "EXECUTE_MANY is not supported by the BigQuery broker pool".to_string(),
            )),
        }
    }

    fn reset_connection(&self, _pool: &Arc<Self::Pool>, _conn: Self::Conn) {}

    fn classify_error(&self, err: &Self::Error) -> (&'static str, Option<String>) {
        classify_bigquery_error(err)
    }

    fn select_arrow_ipc(
        &self,
        pool: &Arc<Self::Pool>,
        _conn: Option<&mut Self::Conn>,
        req: &DbRpcDecodedRequest,
    ) -> Result<Option<BrokerArrowResult>, Self::Error> {
        if req.chunk_rows == 0 {
            return Ok(None);
        }
        let Some(sql) = req.sql.as_deref() else {
            return Ok(None);
        };
        if !sql_returns_rows(sql) {
            return Ok(None);
        }
        let result = execute_bigquery_query(pool, sql, &req.params, req.named_params.as_ref())?;
        let ipc_bytes = encode_bigquery_result_to_ipc(&result)?;
        let chunk_size = usize::try_from(req.chunk_rows).unwrap_or(usize::MAX).max(1);
        let (columns, pages) = split_ipc_into_pages(&ipc_bytes, chunk_size)
            .map_err(|e| BigQueryBrokerError::Client(BigQueryError::Shm(e)))?;
        Ok(Some(BrokerArrowResult { columns, pages }))
    }
}

/// Shared-memory broker backend for Google Cloud BigQuery (`DIALECT_TAG_BIGQUERY = 7`).
pub struct BigQueryBrokerBackend {
    engine: GenericBrokerEngine<BigQueryBrokerDialect>,
}

impl Default for BigQueryBrokerBackend {
    fn default() -> Self {
        Self::new()
    }
}

impl BigQueryBrokerBackend {
    /// Construct a new [`BigQueryBrokerBackend`].
    #[must_use]
    pub fn new() -> Self {
        Self {
            engine: GenericBrokerEngine::new(BigQueryBrokerDialect),
        }
    }

    /// Release and unlink a retained `VTBARROW` shared-memory segment by name.
    pub fn release_shm(&self, shm_name: &str) -> bool {
        self.engine.release_shm(shm_name)
    }

    /// Return the number of retained `VTBARROW` SHM segments currently held open.
    #[must_use]
    pub fn active_shm_count(&self) -> usize {
        self.engine.active_shm_count()
    }

    /// Return the number of active paged cursors currently retained by the broker.
    #[must_use]
    pub fn active_cursor_count(&self) -> usize {
        self.engine.active_cursor_count()
    }

    /// Close all pools and release all retained shared-memory segments.
    pub fn close(&self) {
        self.engine.close();
    }
}

impl BrokerEngineBackend for BigQueryBrokerBackend {
    fn dialect_tag(&self) -> u16 {
        self.engine.dialect_tag()
    }

    fn dialect_name(&self) -> &'static str {
        self.engine.dialect_name()
    }

    fn normalize_statement(&self, sql: &str) -> (String, usize) {
        self.engine.normalize_statement(sql)
    }
}

impl BrokerPoolBackend for BigQueryBrokerBackend {
    fn open_pool(&self, dsn: &str, max_size: u32) -> Result<u64, String> {
        self.engine.open_pool(dsn, max_size)
    }

    fn execute(&self, pool_id: u64, frame: &[u8]) -> Result<Vec<u8>, String> {
        self.engine.execute(pool_id, frame)
    }

    fn close_pool(&self, pool_id: u64) {
        self.engine.close_pool(pool_id);
    }
}

/// Export the `vertebra.BrokerEngineCapsule` `PyCapsule` for BigQuery (`DIALECT_TAG_BIGQUERY = 7`).
#[cfg(feature = "pyo3")]
#[pyfunction]
pub fn broker_engine_capsule(py: Python<'_>) -> PyResult<Bound<'_, PyCapsule>> {
    new_broker_engine_pycapsule(py, Arc::new(BigQueryBrokerBackend::new()))
}

#[cfg(test)]
mod tests {
    use std::convert::Infallible;
    use std::io::Cursor;
    use std::sync::Mutex;

    use arrow_array::{Array as _, Int64Array, StringArray};
    use arrow_ipc::reader::StreamReader;
    use bytes::Bytes;
    use http::{Request, Response, StatusCode};
    use http_body_util::{BodyExt as _, Full};
    use hyper::body::Incoming;
    use hyper::server::conn::http1;
    use hyper::service::service_fn;
    use hyper_util::rt::TokioIo;
    use serde_json::{Value, json};
    use tokio::net::TcpListener;
    use vertebra_core::TlsProfile;
    use vertebra_core::dbrpc::{DBRPC_VERSION, DbRpcHeader, DbRpcOp};
    use vertebra_db::arrow_shm::read_shm_arrow_frame;
    use vertebra_db::wire_encode::{write_mp_str, write_mp_u64};
    use vertebra_db::{ForeignEngineCapsule, new_broker_engine_capsule};

    use super::*;
    use crate::codec::BigQueryRowError;

    fn encode_test_request(
        op: DbRpcOp,
        request_id: u64,
        lease_slot: u32,
        lease_generation: u64,
        sql: Option<&str>,
        savepoint: Option<&str>,
        chunk_rows: u64,
    ) -> Vec<u8> {
        let mut out = DbRpcHeader::new(op, request_id, lease_slot, lease_generation)
            .encode()
            .to_vec();
        out.push(0x9a);
        write_mp_u64(&mut out, u64::from(DBRPC_VERSION));
        write_mp_u64(&mut out, u64::from(op as u8));
        write_mp_u64(&mut out, request_id);
        write_mp_u64(&mut out, u64::from(lease_slot));
        write_mp_u64(&mut out, lease_generation);
        match sql {
            Some(s) => write_mp_str(&mut out, s),
            None => out.push(0xc0),
        }
        out.push(0xc0);
        match savepoint {
            Some(sp) => write_mp_str(&mut out, sp),
            None => out.push(0xc0),
        }
        write_mp_u64(&mut out, chunk_rows);
        out.push(0xc0);
        out
    }

    fn decode_mp_u64(src: &[u8], pos: &mut usize) -> u64 {
        let tag = src[*pos];
        *pos += 1;
        match tag {
            0x00..=0x7f => u64::from(tag),
            0xcc => {
                let v = src[*pos];
                *pos += 1;
                u64::from(v)
            }
            0xcd => {
                let v = u16::from_be_bytes([src[*pos], src[*pos + 1]]);
                *pos += 2;
                u64::from(v)
            }
            0xce => {
                let v =
                    u32::from_be_bytes([src[*pos], src[*pos + 1], src[*pos + 2], src[*pos + 3]]);
                *pos += 4;
                u64::from(v)
            }
            0xcf => {
                let v = u64::from_be_bytes(src[*pos..*pos + 8].try_into().unwrap());
                *pos += 8;
                v
            }
            other => panic!("unexpected u64 msgpack tag 0x{other:02x}"),
        }
    }

    fn decode_mp_i64(src: &[u8], pos: &mut usize) -> i64 {
        let tag = src[*pos];
        *pos += 1;
        match tag {
            0x00..=0x7f => i64::from(tag),
            0xe0..=0xff => i64::from(tag as i8),
            0xcc => {
                let v = src[*pos];
                *pos += 1;
                i64::from(v)
            }
            0xd0 => {
                let v = src[*pos] as i8;
                *pos += 1;
                i64::from(v)
            }
            0xd1 => {
                let v = i16::from_be_bytes([src[*pos], src[*pos + 1]]);
                *pos += 2;
                i64::from(v)
            }
            0xd2 => {
                let v =
                    i32::from_be_bytes([src[*pos], src[*pos + 1], src[*pos + 2], src[*pos + 3]]);
                *pos += 4;
                i64::from(v)
            }
            0xd3 => {
                let v = i64::from_be_bytes(src[*pos..*pos + 8].try_into().unwrap());
                *pos += 8;
                v
            }
            other => panic!("unexpected i64 msgpack tag 0x{other:02x}"),
        }
    }

    fn decode_mp_opt_str(src: &[u8], pos: &mut usize) -> Option<String> {
        let tag = src[*pos];
        *pos += 1;
        match tag {
            0xc0 => None,
            0xa0..=0xbf => {
                let len = usize::from(tag & 0x1f);
                let s = String::from_utf8(src[*pos..*pos + len].to_vec()).unwrap();
                *pos += len;
                Some(s)
            }
            0xd9 => {
                let len = usize::from(src[*pos]);
                *pos += 1;
                let s = String::from_utf8(src[*pos..*pos + len].to_vec()).unwrap();
                *pos += len;
                Some(s)
            }
            0xda => {
                let len = usize::from(u16::from_be_bytes([src[*pos], src[*pos + 1]]));
                *pos += 2;
                let s = String::from_utf8(src[*pos..*pos + len].to_vec()).unwrap();
                *pos += len;
                Some(s)
            }
            other => panic!("unexpected str msgpack tag 0x{other:02x}"),
        }
    }

    fn decode_mp_opt_str_vec(src: &[u8], pos: &mut usize) -> Option<Vec<String>> {
        let tag = src[*pos];
        *pos += 1;
        let len = match tag {
            0xc0 => return None,
            0x90..=0x9f => usize::from(tag & 0x0f),
            0xdc => {
                let n = usize::from(u16::from_be_bytes([src[*pos], src[*pos + 1]]));
                *pos += 2;
                n
            }
            other => panic!("unexpected array msgpack tag 0x{other:02x}"),
        };
        let mut out = Vec::with_capacity(len);
        for _ in 0..len {
            out.push(decode_mp_opt_str(src, pos).expect("column name string"));
        }
        Some(out)
    }

    fn skip_mp_val(src: &[u8], pos: &mut usize) {
        let tag = src[*pos];
        *pos += 1;
        match tag {
            0x00..=0x7f | 0xc0 | 0xc2 | 0xc3 | 0xe0..=0xff => {}
            0x80..=0x8f => {
                for _ in 0..(tag & 0x0f) {
                    skip_mp_val(src, pos);
                    skip_mp_val(src, pos);
                }
            }
            0x90..=0x9f => {
                for _ in 0..(tag & 0x0f) {
                    skip_mp_val(src, pos);
                }
            }
            0xa0..=0xbf => *pos += usize::from(tag & 0x1f),
            0xc4 => {
                let len = usize::from(src[*pos]);
                *pos += 1 + len;
            }
            0xc5 => {
                let len = usize::from(u16::from_be_bytes([src[*pos], src[*pos + 1]]));
                *pos += 2 + len;
            }
            0xca => *pos += 4,
            0xcb => *pos += 8,
            0xcc | 0xd0 => *pos += 1,
            0xcd | 0xd1 => *pos += 2,
            0xce | 0xd2 => *pos += 4,
            0xcf | 0xd3 => *pos += 8,
            0xd9 => {
                let len = usize::from(src[*pos]);
                *pos += 1 + len;
            }
            0xda => {
                let len = usize::from(u16::from_be_bytes([src[*pos], src[*pos + 1]]));
                *pos += 2 + len;
            }
            0xdc => {
                let count = usize::from(u16::from_be_bytes([src[*pos], src[*pos + 1]]));
                *pos += 2;
                for _ in 0..count {
                    skip_mp_val(src, pos);
                }
            }
            other => panic!("unexpected msgpack tag 0x{other:02x}"),
        }
    }

    #[derive(Debug)]
    struct TestResponse {
        request_id: u64,
        status: u64,
        rowcount: i64,
        columns: Option<Vec<String>>,
        arrow_shm: Option<String>,
        err_class: Option<String>,
        err_msg: Option<String>,
        version: u16,
        has_more: bool,
        sqlstate: Option<String>,
    }

    fn decode_test_response(frame: &[u8]) -> TestResponse {
        assert_eq!(frame[0], 0x9c);
        let mut pos = 1;
        let request_id = decode_mp_u64(frame, &mut pos);
        let status = decode_mp_u64(frame, &mut pos);
        let rowcount = decode_mp_i64(frame, &mut pos);
        let columns = decode_mp_opt_str_vec(frame, &mut pos);
        skip_mp_val(frame, &mut pos);
        let arrow_shm = decode_mp_opt_str(frame, &mut pos);
        skip_mp_val(frame, &mut pos);
        let err_class = decode_mp_opt_str(frame, &mut pos);
        let err_msg = decode_mp_opt_str(frame, &mut pos);
        let version = u16::try_from(decode_mp_u64(frame, &mut pos)).unwrap();
        let has_more = match frame[pos] {
            0xc2 => false,
            0xc3 => true,
            other => panic!("unexpected bool tag 0x{other:02x}"),
        };
        pos += 1;
        let sqlstate = decode_mp_opt_str(frame, &mut pos);
        assert_eq!(pos, frame.len());
        TestResponse {
            request_id,
            status,
            rowcount,
            columns,
            arrow_shm,
            err_class,
            err_msg,
            version,
            has_more,
            sqlstate,
        }
    }

    #[test]
    fn dialect_metadata_and_capsule_abi() {
        assert_eq!(DIALECT_TAG_BIGQUERY, 7);
        let backend = BigQueryBrokerBackend::new();
        assert_eq!(backend.dialect_tag(), 7);
        assert_eq!(backend.dialect_name(), "bigquery");
        assert!(BigQueryBrokerDialect.supports_named_params());
        assert_eq!(
            BigQueryBrokerDialect.placeholder_style(),
            PlaceholderStyle::QuestionMark
        );
        assert_eq!(
            backend.normalize_statement("SELECT * FROM t WHERE a = $1 AND b = $2"),
            ("SELECT * FROM t WHERE a = ? AND b = ?".to_string(), 2)
        );

        let raw_capsule = new_broker_engine_capsule(Arc::new(BigQueryBrokerBackend::new()));
        // SAFETY: `raw_capsule` is a live ABI v1 capsule constructed immediately above.
        let foreign = unsafe { ForeignEngineCapsule::from_capsule_ptr(&raw_capsule) }
            .expect("import BigQuery capsule");
        assert_eq!(foreign.dialect_tag(), 7);
        assert_eq!(foreign.dialect_name(), "bigquery");
    }

    #[cfg(feature = "pyo3")]
    #[test]
    fn pycapsule_exports_bigquery_broker_backend() {
        Python::initialize();
        Python::attach(|py| {
            let cap = broker_engine_capsule(py).expect("create pycapsule");
            let ptr = cap
                .pointer_checked(Some(vertebra_db::BROKER_ENGINE_CAPSULE_NAME))
                .expect("capsule pointer");
            // SAFETY: `ptr` points to a valid `BrokerEngineCapsule` owned by `cap`.
            let foreign = unsafe {
                ForeignEngineCapsule::from_capsule_ptr(
                    ptr.as_ptr().cast::<vertebra_db::BrokerEngineCapsule>(),
                )
            }
            .expect("import from pycapsule");
            assert_eq!(foreign.dialect_tag(), DIALECT_TAG_BIGQUERY);
            assert_eq!(foreign.dialect_name(), "bigquery");
        });
    }

    #[test]
    fn dsn_parsing_accepts_valid_and_rejects_invalid_inputs() {
        let cfg = parse_bigquery_broker_dsn(
            "bigquery://my-proj/analytics?location=US&rest_endpoint=http%3A%2F%2F127.0.0.1%3A9000&storage_endpoint=http://127.0.0.1:9001&auth_token=tok_123&tls_profile=compatible&maximum_bytes_billed=1048576&job_timeout_ms=5000&priority=BATCH",
            4,
        )
        .expect("valid dsn");
        assert_eq!(cfg.project_id, "my-proj");
        assert_eq!(cfg.dataset_id.as_deref(), Some("analytics"));
        assert_eq!(cfg.location.as_deref(), Some("US"));
        assert_eq!(cfg.rest_endpoint, "http://127.0.0.1:9000");
        assert_eq!(cfg.storage_endpoint, "http://127.0.0.1:9001");
        assert_eq!(
            cfg.auth_options.get("access_token").map(String::as_str),
            Some("tok_123")
        );
        assert_eq!(cfg.tls_profile, TlsProfile::Compatible);
        assert_eq!(cfg.maximum_bytes_billed, Some(1_048_576));
        assert_eq!(cfg.job_timeout_ms, Some(5_000));
        assert_eq!(cfg.priority.as_deref(), Some("BATCH"));
        assert_eq!(cfg.pool_size, 4);

        let minimal = parse_bigquery_broker_dsn("bigquery://google.com:my-proj", 2)
            .expect("domain-scoped project dsn");
        assert_eq!(minimal.project_id, "google.com:my-proj");
        assert_eq!(minimal.dataset_id, None);
        assert_eq!(minimal.pool_size, 2);

        let backend = BigQueryBrokerBackend::new();
        for (dsn, max_size) in [
            ("", 1),
            ("   ", 1),
            ("bigquery://proj\0bad", 1),
            ("postgres://localhost/db", 1),
            ("http://example.com", 1),
            ("my-proj", 1),
            ("bigquery://", 1),
            ("bigquery:///dataset_only", 1),
            ("bigquery://proj/ds/extra", 1),
            ("bigquery://proj?tls_profile=invalid", 1),
            ("bigquery://proj?maximum_bytes_billed=abc", 1),
            ("bigquery://proj?job_timeout_ms=abc", 1),
            ("bigquery://proj?rest_endpoint=ftp://bad.example", 1),
            (
                "bigquery://proj?rest_endpoint=http://127.0.0.1:9&tls_profile=strict",
                1,
            ),
            ("bigquery://proj", 0),
        ] {
            assert!(
                backend.open_pool(dsn, max_size).is_err(),
                "expected open_pool({dsn:?}, {max_size}) to fail"
            );
        }
    }

    #[test]
    fn unsupported_pinned_and_executemany_ops_fail_with_not_supported() {
        let backend = BigQueryBrokerBackend::new();
        let pool_id = backend
            .open_pool(
                "bigquery://test-proj?rest_endpoint=http://127.0.0.1:9&storage_endpoint=http://127.0.0.1:9",
                2,
            )
            .expect("open pool");

        let begin_resp = decode_test_response(
            &backend
                .execute(
                    pool_id,
                    &encode_test_request(DbRpcOp::Begin, 1, 0, 1, None, None, 0),
                )
                .expect("begin error frame"),
        );
        assert_eq!(begin_resp.request_id, 1);
        assert_eq!(begin_resp.version, DBRPC_VERSION);
        assert_eq!(begin_resp.status, 1);
        assert_eq!(begin_resp.err_class.as_deref(), Some("NotSupportedError"));
        assert_eq!(begin_resp.sqlstate, None);

        let many_resp = decode_test_response(
            &backend
                .execute(
                    pool_id,
                    &encode_test_request(
                        DbRpcOp::ExecuteMany,
                        2,
                        0,
                        0,
                        Some("INSERT INTO t VALUES (?)"),
                        None,
                        0,
                    ),
                )
                .expect("executemany error frame"),
        );
        assert_eq!(many_resp.request_id, 2);
        assert_eq!(many_resp.version, DBRPC_VERSION);
        assert_eq!(many_resp.status, 1);
        assert_eq!(many_resp.err_class.as_deref(), Some("NotSupportedError"));

        let pool = BigQueryBrokerDialect
            .open_pool(
                "bigquery://test-proj?rest_endpoint=http://127.0.0.1:9&storage_endpoint=http://127.0.0.1:9",
                1,
            )
            .expect("dialect pool");
        let ctx = BrokerRequestContext {
            pool_id: 1,
            lease_slot: 0,
            lease_generation: 1,
            request_id: 10,
            chunk_rows: 0,
        };
        let mut conn = BigQueryBrokerDialect
            .acquire_native(&pool, ctx)
            .expect("pinned handle");
        for op in [
            BrokerPinnedOp::Begin(None),
            BrokerPinnedOp::Commit,
            BrokerPinnedOp::Rollback,
            BrokerPinnedOp::Savepoint("sp1"),
            BrokerPinnedOp::ReleaseSavepoint("sp1"),
            BrokerPinnedOp::RollbackToSavepoint("sp1"),
            BrokerPinnedOp::ExecuteMany {
                sql: "INSERT INTO t VALUES (1)",
                params: &[],
                named_params: None,
            },
        ] {
            let err = BigQueryBrokerDialect
                .execute_pinned(&pool, &mut conn, op, ctx)
                .expect_err("unsupported pinned op must fail");
            assert_eq!(
                BigQueryBrokerDialect.classify_error(&err),
                ("NotSupportedError", None)
            );
        }

        backend.close_pool(pool_id);
        BigQueryBrokerDialect.close_pool(pool);
    }

    #[test]
    fn error_classification_maps_every_variant_to_canonical_classes() {
        let cases = [
            (
                BigQueryBrokerError::NotSupported("no savepoints".into()),
                ("NotSupportedError", None),
            ),
            (
                BigQueryBrokerError::Client(BigQueryError::Auth("bad token".into())),
                ("OperationalError", None),
            ),
            (
                BigQueryBrokerError::Client(BigQueryError::Http("reset".into())),
                ("ConnectionFailure", None),
            ),
            (
                BigQueryBrokerError::Client(BigQueryError::Shm("oom".into())),
                ("OperationalError", None),
            ),
            (
                BigQueryBrokerError::Client(BigQueryError::AppendVerification("mismatch".into())),
                ("OperationalError", None),
            ),
            (
                BigQueryBrokerError::Client(BigQueryError::InvalidArgument("closed".into())),
                ("InterfaceError", None),
            ),
            (
                BigQueryBrokerError::Client(BigQueryError::RowErrors(vec![BigQueryRowError {
                    index: 0,
                    code: 3,
                    message: "bad row".into(),
                }])),
                ("DataError", None),
            ),
            (
                BigQueryBrokerError::Client(BigQueryError::Api {
                    status: 400,
                    message: "syntax error".into(),
                    reason: Some("invalidQuery".into()),
                    canonical_status: Some("INVALID_ARGUMENT".into()),
                }),
                ("ProgrammingError", None),
            ),
            (
                BigQueryBrokerError::Client(BigQueryError::Api {
                    status: 404,
                    message: "not found".into(),
                    reason: Some("notFound".into()),
                    canonical_status: Some("NOT_FOUND".into()),
                }),
                ("NotFoundError", None),
            ),
            (
                BigQueryBrokerError::Client(BigQueryError::Api {
                    status: 409,
                    message: "aborted".into(),
                    reason: None,
                    canonical_status: Some("ABORTED".into()),
                }),
                ("SerializationFailure", Some("40001".to_string())),
            ),
            (
                BigQueryBrokerError::Client(BigQueryError::Api {
                    status: 499,
                    message: "cancelled".into(),
                    reason: None,
                    canonical_status: Some("CANCELLED".into()),
                }),
                ("QueryCancelledError", Some("57014".to_string())),
            ),
            (
                BigQueryBrokerError::Client(BigQueryError::Api {
                    status: 503,
                    message: "unavailable".into(),
                    reason: None,
                    canonical_status: None,
                }),
                ("ConnectionFailure", None),
            ),
            (
                BigQueryBrokerError::Client(BigQueryError::Api {
                    status: 504,
                    message: "timeout".into(),
                    reason: None,
                    canonical_status: Some("DEADLINE_EXCEEDED".into()),
                }),
                ("OperationalError", Some("57014".to_string())),
            ),
            (
                BigQueryBrokerError::Client(BigQueryError::Api {
                    status: 501,
                    message: "unimplemented".into(),
                    reason: None,
                    canonical_status: None,
                }),
                ("NotSupportedError", None),
            ),
        ];

        for (err, expected) in cases {
            assert_eq!(BigQueryBrokerDialect.classify_error(&err), expected);
        }
    }

    #[test]
    fn encode_result_to_ipc_pages_rows_and_preserves_empty_schema() {
        let schema = vec![
            BigQueryFieldSchema {
                name: "id".to_string(),
                field_type: "INT64".to_string(),
                mode: "REQUIRED".to_string(),
                fields: Vec::new(),
            },
            BigQueryFieldSchema {
                name: "label".to_string(),
                field_type: "STRING".to_string(),
                mode: "NULLABLE".to_string(),
                fields: Vec::new(),
            },
        ];
        let five_rows = BigQueryQueryResult {
            columns: vec!["id".to_string(), "label".to_string()],
            schema: schema.clone(),
            rows: (1..=5)
                .map(|i| {
                    vec![
                        BigQueryCellValue::Int64(i),
                        BigQueryCellValue::String(format!("row-{i}")),
                    ]
                })
                .collect(),
            total_rows: 5,
            total_bytes_processed: 0,
            total_bytes_billed: 0,
            slot_ms: 0,
            cache_hit: false,
            job_id: None,
            session_id: None,
            num_dml_affected_rows: None,
        };
        let ipc = encode_bigquery_result_to_ipc(&five_rows).expect("encode 5 rows");
        let (cols, pages) = split_ipc_into_pages(&ipc, 2).expect("split pages");
        assert_eq!(cols, vec!["id", "label"]);
        let counts: Vec<usize> = pages.iter().map(|p| p.row_count).collect();
        assert_eq!(counts, vec![2, 2, 1]);

        let empty = BigQueryQueryResult {
            columns: vec!["id".to_string(), "label".to_string()],
            schema,
            rows: Vec::new(),
            total_rows: 0,
            total_bytes_processed: 0,
            total_bytes_billed: 0,
            slot_ms: 0,
            cache_hit: false,
            job_id: None,
            session_id: None,
            num_dml_affected_rows: None,
        };
        let empty_ipc = encode_bigquery_result_to_ipc(&empty).expect("encode 0 rows");
        let (empty_cols, empty_pages) = split_ipc_into_pages(&empty_ipc, 2).expect("split empty");
        assert_eq!(empty_cols, vec!["id", "label"]);
        assert_eq!(empty_pages.len(), 1);
        assert_eq!(empty_pages[0].row_count, 0);
        let reader =
            StreamReader::try_new(Cursor::new(&empty_pages[0].ipc_bytes), None).expect("reader");
        let reader_schema = reader.schema();
        let field_names: Vec<&str> = reader_schema
            .fields()
            .iter()
            .map(|f| f.name().as_str())
            .collect();
        assert_eq!(field_names, vec!["id", "label"]);

        let pool = BigQueryBrokerDialect
            .open_pool(
                "bigquery://test-proj?rest_endpoint=http://127.0.0.1:9&storage_endpoint=http://127.0.0.1:9",
                1,
            )
            .expect("pool");
        let zero_chunk_req = DbRpcDecodedRequest {
            version: DBRPC_VERSION,
            op: DbRpcOp::Execute,
            request_id: 1,
            lease_slot: 0,
            lease_generation: 0,
            sql: Some("SELECT 1".to_string()),
            params: Vec::new(),
            savepoint: None,
            chunk_rows: 0,
            named_params: None,
        };
        assert!(
            BigQueryBrokerDialect
                .select_arrow_ipc(&pool, None, &zero_chunk_req)
                .expect("chunk_rows=0 returns Ok(None)")
                .is_none()
        );
        let dml_req = DbRpcDecodedRequest {
            sql: Some("INSERT INTO t VALUES (1)".to_string()),
            chunk_rows: 2,
            ..zero_chunk_req
        };
        assert!(
            BigQueryBrokerDialect
                .select_arrow_ipc(&pool, None, &dml_req)
                .expect("DML returns Ok(None)")
                .is_none()
        );
        BigQueryBrokerDialect.close_pool(pool);
    }

    #[test]
    fn mock_rest_server_executes_queries_dml_and_paged_arrow_ipc() {
        let rt = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .enable_all()
            .build()
            .expect("test runtime");

        let auth_headers = Arc::new(Mutex::new(Vec::<String>::new()));
        let auth_srv = Arc::clone(&auth_headers);

        let (addr, server_handle) = rt.block_on(async {
            let listener = TcpListener::bind("127.0.0.1:0")
                .await
                .expect("bind local mock BigQuery REST server");
            let addr = listener.local_addr().expect("local addr");
            let handle = tokio::spawn(async move {
                while let Ok((stream, _)) = listener.accept().await {
                    let auth_srv = Arc::clone(&auth_srv);
                    tokio::spawn(async move {
                        let io = TokioIo::new(stream);
                        let svc = service_fn(move |req: Request<Incoming>| {
                            let auth_srv = Arc::clone(&auth_srv);
                            async move {
                                if let Some(auth) = req
                                    .headers()
                                    .get(http::header::AUTHORIZATION)
                                    .and_then(|v| v.to_str().ok())
                                {
                                    auth_srv.lock().unwrap().push(auth.to_string());
                                }
                                let body_bytes = req
                                    .into_body()
                                    .collect()
                                    .await
                                    .map(|c| c.to_bytes())
                                    .unwrap_or_default();
                                let payload: Value =
                                    serde_json::from_slice(&body_bytes).unwrap_or(Value::Null);
                                let sql = payload
                                    .get("query")
                                    .and_then(Value::as_str)
                                    .unwrap_or_default();

                                let resp_json = if sql.contains("EMPTY_ROWS") {
                                    json!({
                                        "jobComplete": true,
                                        "schema": {
                                            "fields": [
                                                {"name": "id", "type": "INT64", "mode": "REQUIRED"},
                                                {"name": "name", "type": "STRING", "mode": "NULLABLE"}
                                            ]
                                        },
                                        "totalRows": "0"
                                    })
                                } else if sql.starts_with("INSERT") {
                                    json!({
                                        "jobComplete": true,
                                        "numDmlAffectedRows": "3"
                                    })
                                } else {
                                    json!({
                                        "jobComplete": true,
                                        "schema": {
                                            "fields": [
                                                {"name": "id", "type": "INT64", "mode": "REQUIRED"},
                                                {"name": "name", "type": "STRING", "mode": "NULLABLE"}
                                            ]
                                        },
                                        "rows": [
                                            {"f": [{"v": "1"}, {"v": "alpha"}]},
                                            {"f": [{"v": "2"}, {"v": "beta"}]},
                                            {"f": [{"v": "3"}, {"v": "gamma"}]},
                                            {"f": [{"v": "4"}, {"v": "delta"}]},
                                            {"f": [{"v": "5"}, {"v": null}]}
                                        ],
                                        "totalRows": "5"
                                    })
                                };

                                let body = Bytes::from(serde_json::to_vec(&resp_json).unwrap());
                                Ok::<_, Infallible>(
                                    Response::builder()
                                        .status(StatusCode::OK)
                                        .header(http::header::CONTENT_TYPE, "application/json")
                                        .body(Full::new(body))
                                        .unwrap(),
                                )
                            }
                        });
                        let _ = http1::Builder::new().serve_connection(io, svc).await;
                    });
                }
            });
            (addr, handle)
        });

        let backend = BigQueryBrokerBackend::new();
        let dsn = format!(
            "bigquery://demo-proj/demo_ds?rest_endpoint=http://{addr}&storage_endpoint=http://127.0.0.1:9&access_token=bq_test_tok"
        );
        let pool_id = backend.open_pool(&dsn, 2).expect("open pool");

        let rows_resp = decode_test_response(
            &backend
                .execute(
                    pool_id,
                    &encode_test_request(
                        DbRpcOp::Execute,
                        10,
                        0,
                        0,
                        Some("SELECT id, name FROM items"),
                        None,
                        0,
                    ),
                )
                .expect("execute rows"),
        );
        assert_eq!(rows_resp.status, 0, "err={:?}", rows_resp.err_msg);
        assert_eq!(rows_resp.rowcount, 5);
        assert_eq!(
            rows_resp.columns.as_deref(),
            Some(&["id".to_string(), "name".to_string()][..])
        );
        assert!(rows_resp.arrow_shm.is_none());

        let dml_resp = decode_test_response(
            &backend
                .execute(
                    pool_id,
                    &encode_test_request(
                        DbRpcOp::Execute,
                        11,
                        0,
                        0,
                        Some("INSERT INTO items VALUES (1, 'a')"),
                        None,
                        2,
                    ),
                )
                .expect("execute dml"),
        );
        assert_eq!(dml_resp.status, 0, "err={:?}", dml_resp.err_msg);
        assert_eq!(dml_resp.rowcount, 3);
        assert!(dml_resp.arrow_shm.is_none());

        let mut page_counts = Vec::new();
        let mut collected_ids = Vec::new();
        let mut collected_names = Vec::new();
        let first = decode_test_response(
            &backend
                .execute(
                    pool_id,
                    &encode_test_request(
                        DbRpcOp::Execute,
                        12,
                        0,
                        0,
                        Some("SELECT id, name FROM items"),
                        None,
                        2,
                    ),
                )
                .expect("execute arrow paged"),
        );
        assert_eq!(first.status, 0, "err={:?}", first.err_msg);
        assert_eq!(
            first.columns.as_deref(),
            Some(&["id".to_string(), "name".to_string()][..])
        );
        let mut cur = first;
        loop {
            let shm_name = cur.arrow_shm.as_deref().expect("arrow shm name");
            let ipc = read_shm_arrow_frame(shm_name).expect("read shm arrow");
            let reader = StreamReader::try_new(Cursor::new(ipc), None).expect("arrow stream");
            let mut page_rows = 0usize;
            for batch in reader {
                let batch = batch.expect("batch");
                page_rows += batch.num_rows();
                let ids = batch
                    .column(0)
                    .as_any()
                    .downcast_ref::<Int64Array>()
                    .expect("int64 id");
                let names = batch
                    .column(1)
                    .as_any()
                    .downcast_ref::<StringArray>()
                    .expect("utf8 name");
                for i in 0..batch.num_rows() {
                    collected_ids.push(ids.value(i));
                    collected_names.push((!names.is_null(i)).then(|| names.value(i).to_string()));
                }
            }
            assert_eq!(page_rows as i64, cur.rowcount);
            page_counts.push(page_rows);
            if !cur.has_more {
                break;
            }
            cur = decode_test_response(
                &backend
                    .execute(
                        pool_id,
                        &encode_test_request(DbRpcOp::FetchChunk, 12, 0, 0, None, None, 2),
                    )
                    .expect("fetch next arrow page"),
            );
            assert_eq!(cur.status, 0, "err={:?}", cur.err_msg);
        }
        assert_eq!(page_counts, vec![2, 2, 1]);
        assert_eq!(collected_ids, vec![1, 2, 3, 4, 5]);
        assert_eq!(
            collected_names,
            vec![
                Some("alpha".to_string()),
                Some("beta".to_string()),
                Some("gamma".to_string()),
                Some("delta".to_string()),
                None,
            ]
        );

        let empty_resp = decode_test_response(
            &backend
                .execute(
                    pool_id,
                    &encode_test_request(
                        DbRpcOp::Execute,
                        13,
                        0,
                        0,
                        Some("SELECT id, name FROM EMPTY_ROWS"),
                        None,
                        2,
                    ),
                )
                .expect("execute 0-row arrow"),
        );
        assert_eq!(empty_resp.status, 0, "err={:?}", empty_resp.err_msg);
        assert_eq!(empty_resp.rowcount, 0);
        assert!(!empty_resp.has_more);
        assert_eq!(
            empty_resp.columns.as_deref(),
            Some(&["id".to_string(), "name".to_string()][..])
        );
        let empty_ipc =
            read_shm_arrow_frame(empty_resp.arrow_shm.as_deref().expect("empty shm")).unwrap();
        let empty_reader =
            StreamReader::try_new(Cursor::new(empty_ipc), None).expect("empty reader");
        let empty_schema = empty_reader.schema();
        let empty_schema_cols: Vec<&str> = empty_schema
            .fields()
            .iter()
            .map(|f| f.name().as_str())
            .collect();
        assert_eq!(empty_schema_cols, vec!["id", "name"]);

        assert!(
            auth_headers
                .lock()
                .unwrap()
                .iter()
                .all(|h| h == "Bearer bq_test_tok")
        );

        backend.close_pool(pool_id);
        assert_eq!(backend.active_shm_count(), 0);
        assert_eq!(backend.active_cursor_count(), 0);
        server_handle.abort();
    }
}
