//! Statement Execution REST API v2.0 serde models, `wait_timeout` validation, and inline row decoding.

use std::collections::HashMap;

use base64::Engine as _;
use base64::engine::general_purpose::{STANDARD as BASE64_STD, STANDARD_NO_PAD as BASE64_NO_PAD};
use serde::{Deserialize, Serialize};

use crate::codec::{DatabricksCellValue, DatabricksColumnSchema, DatabricksParameter};
use crate::errors::DatabricksError;

/// Maximum Databricks Statement Execution API `INLINE` payload size (`25 MiB`).
pub const MAX_INLINE_BYTES: u64 = 26_214_400;

/// Client default `wait_timeout` in seconds (`30s`; the REST API default is `10s`).
pub const DEFAULT_WAIT_TIMEOUT_SECS: u64 = 30;

/// Minimum non-zero `wait_timeout` accepted by Statement Execution API v2.0.
pub const MIN_NONZERO_WAIT_TIMEOUT_SECS: u64 = 5;

/// Maximum `wait_timeout` accepted by Statement Execution API v2.0.
pub const MAX_WAIT_TIMEOUT_SECS: u64 = 50;

/// Request body for `POST /api/2.0/sql/statements`.
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct StatementRequest {
    pub statement: String,
    pub warehouse_id: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub catalog: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub schema: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub parameters: Option<Vec<DatabricksParameter>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub disposition: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub format: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub wait_timeout: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub on_wait_timeout: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub byte_limit: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub row_limit: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub result_compression: Option<String>,
}

/// Lifecycle state of a Statement Execution API v2.0 statement.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum StatementState {
    Pending,
    Running,
    Succeeded,
    Failed,
    Canceled,
    Closed,
}

/// Error detail nested under `StatementStatus.error`.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct StatementServiceError {
    #[serde(default)]
    pub error_code: Option<String>,
    #[serde(default)]
    pub message: Option<String>,
    #[serde(default)]
    pub sql_state: Option<String>,
}

/// Execution status block returned by Statement Execution API v2.0.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct StatementStatus {
    pub state: StatementState,
    #[serde(default)]
    pub error: Option<StatementServiceError>,
}

/// Column definition inside `StatementSchema`.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct StatementColumnInfo {
    pub name: String,
    #[serde(default)]
    pub type_name: Option<String>,
    #[serde(default)]
    pub type_text: Option<String>,
    #[serde(default)]
    pub position: usize,
    #[serde(default)]
    pub type_precision: Option<i64>,
    #[serde(default)]
    pub type_scale: Option<i64>,
}

/// Result schema block inside `StatementManifest`.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct StatementSchema {
    #[serde(default)]
    pub column_count: usize,
    #[serde(default)]
    pub columns: Vec<StatementColumnInfo>,
}

/// Result manifest returned once a statement succeeds.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct StatementManifest {
    #[serde(default)]
    pub format: Option<String>,
    #[serde(default)]
    pub schema: StatementSchema,
    #[serde(default)]
    pub total_row_count: Option<u64>,
    #[serde(default)]
    pub total_byte_count: Option<u64>,
    #[serde(default)]
    pub total_chunk_count: Option<u64>,
    #[serde(default)]
    pub truncated: Option<bool>,
    #[serde(default)]
    pub result_compression: Option<String>,
}

/// Presigned cloud-storage link entry returned for `EXTERNAL_LINKS` chunks.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ExternalLinkChunk {
    pub external_link: String,
    #[serde(default)]
    pub expiration: Option<String>,
    #[serde(default)]
    pub chunk_index: u64,
    #[serde(default)]
    pub row_count: Option<u64>,
    #[serde(default)]
    pub byte_count: Option<u64>,
    #[serde(default)]
    pub http_headers: Option<HashMap<String, String>>,
    #[serde(default)]
    pub next_chunk_index: Option<u64>,
    #[serde(default)]
    pub next_chunk_internal_link: Option<String>,
}

/// Result chunk payload returned inside `StatementResponse.result` or chunk fetches.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct StatementResultData {
    #[serde(default)]
    pub chunk_index: u64,
    #[serde(default)]
    pub row_count: Option<u64>,
    #[serde(default)]
    pub data_array: Option<Vec<Vec<Option<String>>>>,
    #[serde(default)]
    pub external_links: Option<Vec<ExternalLinkChunk>>,
    #[serde(default)]
    pub next_chunk_index: Option<u64>,
    #[serde(default)]
    pub next_chunk_internal_link: Option<String>,
}

/// Response payload from `POST /api/2.0/sql/statements` and `GET /api/2.0/sql/statements/{id}`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct StatementResponse {
    pub statement_id: String,
    pub status: StatementStatus,
    #[serde(default)]
    pub manifest: Option<StatementManifest>,
    #[serde(default)]
    pub result: Option<StatementResultData>,
}

/// Return the effective compression codec declared by `manifest`, defaulting to `"NONE"`.
pub fn manifest_compression(manifest: Option<&StatementManifest>) -> &str {
    manifest
        .and_then(|m| m.result_compression.as_deref())
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .unwrap_or("NONE")
}

/// Convert a REST [`StatementManifest`] schema into shared [`DatabricksColumnSchema`] descriptors.
pub fn schema_from_manifest(manifest: &StatementManifest) -> Vec<DatabricksColumnSchema> {
    let mut columns: Vec<DatabricksColumnSchema> = manifest
        .schema
        .columns
        .iter()
        .enumerate()
        .map(|(idx, col)| {
            let type_name = col
                .type_name
                .as_deref()
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .unwrap_or("STRING")
                .to_ascii_uppercase();
            let type_text = col
                .type_text
                .as_deref()
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .unwrap_or(&type_name)
                .to_string();
            DatabricksColumnSchema {
                name: col.name.clone(),
                type_name,
                type_text,
                position: if col.position == 0 && idx > 0 {
                    idx
                } else {
                    col.position
                },
                type_precision: col.type_precision,
                type_scale: col.type_scale,
                nullable: true,
            }
        })
        .collect();
    columns.sort_by_key(|c| c.position);
    columns
}

/// Validate and format `wait_timeout` (`0s` or `5s`..=`50s`).
pub fn format_wait_timeout(secs: u64) -> Result<String, DatabricksError> {
    if secs == 0 || (MIN_NONZERO_WAIT_TIMEOUT_SECS..=MAX_WAIT_TIMEOUT_SECS).contains(&secs) {
        Ok(format!("{secs}s"))
    } else {
        Err(DatabricksError::InvalidArgument(format!(
            "wait_timeout must be 0 or between {MIN_NONZERO_WAIT_TIMEOUT_SECS} and {MAX_WAIT_TIMEOUT_SECS} seconds, got {secs}"
        )))
    }
}

fn base_type_name(type_name: &str) -> &str {
    let trimmed = type_name.trim();
    match trimmed.find(['(', '<', ' ']) {
        Some(idx) => &trimmed[..idx],
        None => trimmed,
    }
}

fn decode_inline_cell(
    col: &DatabricksColumnSchema,
    raw: Option<&str>,
) -> Result<DatabricksCellValue, DatabricksError> {
    let Some(text) = raw else {
        return Ok(DatabricksCellValue::Null);
    };
    let upper = base_type_name(&col.type_name).to_ascii_uppercase();
    match upper.as_str() {
        "BOOLEAN" | "BOOL" => match text.trim().to_ascii_lowercase().as_str() {
            "true" | "1" => Ok(DatabricksCellValue::Bool(true)),
            "false" | "0" => Ok(DatabricksCellValue::Bool(false)),
            other => Err(DatabricksError::Codec(format!(
                "invalid BOOLEAN value `{other}` for column `{}`",
                col.name
            ))),
        },
        "BYTE" | "TINYINT" | "SHORT" | "SMALLINT" | "INT" | "INTEGER" | "LONG" | "BIGINT" => text
            .trim()
            .parse::<i64>()
            .map(DatabricksCellValue::Int64)
            .map_err(|e| {
                DatabricksError::Codec(format!(
                    "invalid integer value `{text}` for column `{}` ({upper}): {e}",
                    col.name
                ))
            }),
        "FLOAT" | "DOUBLE" => text
            .trim()
            .parse::<f64>()
            .map(DatabricksCellValue::Float64)
            .map_err(|e| {
                DatabricksError::Codec(format!(
                    "invalid floating-point value `{text}` for column `{}` ({upper}): {e}",
                    col.name
                ))
            }),
        "BINARY" => {
            let trimmed = text.trim();
            BASE64_STD
                .decode(trimmed)
                .or_else(|_| BASE64_NO_PAD.decode(trimmed))
                .map(DatabricksCellValue::Bytes)
                .map_err(|e| {
                    DatabricksError::Codec(format!(
                        "invalid base64 BINARY value for column `{}`: {e}",
                        col.name
                    ))
                })
        }
        "ARRAY" | "MAP" | "STRUCT" => Ok(DatabricksCellValue::Json(text.to_string())),
        _ => Ok(DatabricksCellValue::String(text.to_string())),
    }
}

/// Decode REST `INLINE` `JSON_ARRAY` rows against `schema`.
pub fn decode_inline_rows(
    schema: &[DatabricksColumnSchema],
    data_array: &[Vec<Option<String>>],
) -> Result<Vec<Vec<DatabricksCellValue>>, DatabricksError> {
    let mut rows = Vec::with_capacity(data_array.len());
    for (row_idx, raw_row) in data_array.iter().enumerate() {
        if raw_row.len() != schema.len() {
            return Err(DatabricksError::Codec(format!(
                "inline row {row_idx} has {} column(s), expected {}",
                raw_row.len(),
                schema.len()
            )));
        }
        let mut decoded_row = Vec::with_capacity(schema.len());
        for (col, cell) in schema.iter().zip(raw_row.iter()) {
            decoded_row.push(decode_inline_cell(col, cell.as_deref())?);
        }
        rows.push(decoded_row);
    }
    Ok(rows)
}

/// Extract DML row count from single-row Databricks DML summaries (`num_affected_rows` / `num_inserted_rows`).
pub fn extract_dml_rowcount(
    schema: &[DatabricksColumnSchema],
    rows: &[Vec<DatabricksCellValue>],
) -> Option<i64> {
    if rows.len() != 1 {
        return None;
    }
    let idx = schema.iter().position(|col| {
        col.name.eq_ignore_ascii_case("num_affected_rows")
            || col.name.eq_ignore_ascii_case("num_inserted_rows")
    })?;
    match rows[0].get(idx)? {
        DatabricksCellValue::Int64(n) => Some(*n),
        DatabricksCellValue::String(s) => s.trim().parse::<i64>().ok(),
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn validates_wait_timeout_bounds() {
        assert_eq!(format_wait_timeout(0).unwrap(), "0s");
        assert_eq!(format_wait_timeout(5).unwrap(), "5s");
        assert_eq!(format_wait_timeout(50).unwrap(), "50s");
        assert!(matches!(
            format_wait_timeout(3),
            Err(DatabricksError::InvalidArgument(_))
        ));
        assert!(matches!(
            format_wait_timeout(51),
            Err(DatabricksError::InvalidArgument(_))
        ));
    }

    #[test]
    fn deserializes_statement_responses_and_manifest_compression() {
        let pending: StatementResponse =
            serde_json::from_str(r#"{"statement_id":"s-1","status":{"state":"PENDING"}}"#).unwrap();
        assert_eq!(pending.status.state, StatementState::Pending);
        assert_eq!(manifest_compression(pending.manifest.as_ref()), "NONE");

        let succeeded_with_headers: StatementResponse = serde_json::from_str(
            r#"{
                "statement_id":"s-2",
                "status":{"state":"SUCCEEDED"},
                "manifest":{
                    "format":"ARROW_STREAM",
                    "result_compression":"LZ4_FRAME",
                    "total_row_count":2,
                    "schema":{"column_count":1,"columns":[{"name":"id","type_name":"INT","type_text":"INT","position":0}]}
                },
                "result":{
                    "chunk_index":0,
                    "external_links":[
                        {"external_link":"https://s3/chunk0","chunk_index":0,"http_headers":{"x-ms-version":"2020-04-08"}},
                        {"external_link":"https://s3/chunk1","chunk_index":1}
                    ]
                }
            }"#,
        )
        .unwrap();
        assert_eq!(
            manifest_compression(succeeded_with_headers.manifest.as_ref()),
            "LZ4_FRAME"
        );
        let links = succeeded_with_headers
            .result
            .unwrap()
            .external_links
            .unwrap();
        assert_eq!(links.len(), 2);
        assert!(links[0].http_headers.is_some());
        assert!(links[1].http_headers.is_none());

        let failed: StatementResponse = serde_json::from_str(
            r#"{
                "statement_id":"s-3",
                "status":{
                    "state":"FAILED",
                    "error":{"error_code":"BAD_REQUEST","message":"syntax error","sql_state":"42601"}
                }
            }"#,
        )
        .unwrap();
        assert_eq!(failed.status.state, StatementState::Failed);
        let err = failed.status.error.unwrap();
        assert_eq!(err.error_code.as_deref(), Some("BAD_REQUEST"));
        assert_eq!(err.sql_state.as_deref(), Some("42601"));
    }

    #[test]
    fn omits_none_result_compression_on_request_serialization() {
        let req = StatementRequest {
            statement: "SELECT 1".into(),
            warehouse_id: "wh-1".into(),
            result_compression: None,
            ..Default::default()
        };
        let val = serde_json::to_value(&req).unwrap();
        assert!(val.get("result_compression").is_none());
    }

    #[test]
    fn decodes_inline_rows_and_dml_rowcount() {
        let col = |position: usize, name: &str, type_name: &str| DatabricksColumnSchema {
            name: name.into(),
            type_name: type_name.into(),
            type_text: type_name.into(),
            position,
            type_precision: None,
            type_scale: None,
            nullable: true,
        };
        let schema = vec![
            col(0, "b", "BOOLEAN"),
            col(1, "i", "INT"),
            col(2, "f", "DOUBLE"),
            col(3, "bin", "BINARY"),
            col(4, "st", "STRUCT"),
            col(5, "dec", "DECIMAL"),
            col(6, "dt", "DATE"),
            col(7, "ts", "TIMESTAMP"),
        ];
        let raw = vec![
            vec![
                Some("true".into()),
                Some("42".into()),
                Some("3.25".into()),
                Some(BASE64_STD.encode(b"abc")),
                Some(r#"{"k":1}"#.into()),
                Some("123.45".into()),
                Some("2026-12-08".into()),
                Some("2026-12-08T01:02:03Z".into()),
            ],
            vec![None, None, None, None, None, None, None, None],
        ];
        let rows = decode_inline_rows(&schema, &raw).unwrap();
        assert_eq!(rows.len(), 2);
        assert_eq!(rows[0][0], DatabricksCellValue::Bool(true));
        assert_eq!(rows[0][1], DatabricksCellValue::Int64(42));
        assert_eq!(rows[0][2], DatabricksCellValue::Float64(3.25));
        assert_eq!(rows[0][3], DatabricksCellValue::Bytes(b"abc".to_vec()));
        assert_eq!(
            rows[0][4],
            DatabricksCellValue::Json(r#"{"k":1}"#.to_string())
        );
        assert_eq!(rows[0][5], DatabricksCellValue::String("123.45".into()));
        assert_eq!(rows[0][6], DatabricksCellValue::String("2026-12-08".into()));
        assert_eq!(
            rows[0][7],
            DatabricksCellValue::String("2026-12-08T01:02:03Z".into())
        );
        assert!(rows[1].iter().all(|c| *c == DatabricksCellValue::Null));

        assert!(matches!(
            decode_inline_rows(&schema, &[vec![Some("true".into())]]),
            Err(DatabricksError::Codec(_))
        ));
        assert!(matches!(
            decode_inline_rows(&[col(0, "i", "INT")], &[vec![Some("nope".into())]]),
            Err(DatabricksError::Codec(_))
        ));

        let dml_schema = vec![col(0, "num_affected_rows", "LONG")];
        let dml_rows = vec![vec![DatabricksCellValue::Int64(7)]];
        assert_eq!(extract_dml_rowcount(&dml_schema, &dml_rows), Some(7));
    }
}
