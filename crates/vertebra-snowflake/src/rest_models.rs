//! Serde models for Snowflake SQL REST API v2 requests, responses, partitions, and stats.

use std::collections::{BTreeMap, HashMap};

use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::codec::{SnowflakeBinding, SnowflakeColumnMeta};

/// Request body sent to `POST /api/v2/statements?async=true`.
#[derive(Clone, Debug, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct SnowflakeStatementRequest {
    pub statement: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub timeout: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub database: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub schema: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub warehouse: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub role: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub bindings: Option<BTreeMap<String, SnowflakeBinding>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub parameters: Option<BTreeMap<String, String>>,
    pub nullable: bool,
}

/// Single partition entry in `resultSetMetaData.partitionInfo` or external `chunks`.
#[derive(Clone, Debug, Default, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SnowflakePartitionInfo {
    #[serde(default)]
    pub row_count: Option<u64>,
    #[serde(default)]
    pub uncompressed_size: Option<u64>,
    #[serde(default)]
    pub compressed_size: Option<u64>,
    #[serde(default)]
    pub url: Option<String>,
    #[serde(default)]
    pub headers: Option<HashMap<String, String>>,
    #[serde(default)]
    pub compression: Option<String>,
}

/// Column type metadata entry in `resultSetMetaData.rowType`.
#[derive(Clone, Debug, Default, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SnowflakeRowType {
    pub name: String,
    #[serde(rename = "type", default)]
    pub type_name: String,
    #[serde(default)]
    pub scale: Option<i64>,
    #[serde(default)]
    pub precision: Option<i64>,
    #[serde(default)]
    pub length: Option<i64>,
    #[serde(default)]
    pub byte_length: Option<i64>,
    #[serde(default = "default_true")]
    pub nullable: bool,
    #[serde(default)]
    pub database: Option<String>,
    #[serde(default)]
    pub schema: Option<String>,
    #[serde(default)]
    pub table: Option<String>,
}

fn default_true() -> bool {
    true
}

impl From<&SnowflakeRowType> for SnowflakeColumnMeta {
    fn from(rt: &SnowflakeRowType) -> Self {
        Self {
            name: rt.name.clone(),
            type_name: rt.type_name.clone(),
            scale: rt.scale,
            precision: rt.precision,
            length: rt.length,
            byte_length: rt.byte_length,
            nullable: rt.nullable,
            database: rt.database.clone(),
            schema: rt.schema.clone(),
            table: rt.table.clone(),
        }
    }
}

/// Result set metadata returned by Snowflake SQL REST API v2.
#[derive(Clone, Debug, Default, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SnowflakeResultSetMetaData {
    #[serde(default)]
    pub num_rows: Option<u64>,
    #[serde(default)]
    pub format: Option<String>,
    #[serde(default)]
    pub partition_info: Vec<SnowflakePartitionInfo>,
    #[serde(default)]
    pub row_type: Vec<SnowflakeRowType>,
}

/// DML execution statistics returned in `stats`.
#[derive(Clone, Debug, Default, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SnowflakeStatementStats {
    #[serde(default)]
    pub num_rows_inserted: Option<i64>,
    #[serde(default)]
    pub num_rows_updated: Option<i64>,
    #[serde(default)]
    pub num_rows_deleted: Option<i64>,
    #[serde(default)]
    pub num_duplicate_rows_updated: Option<i64>,
}

impl SnowflakeStatementStats {
    /// Return the total affected DML rows if any DML counters are present.
    #[must_use]
    pub fn dml_affected_rows(&self) -> Option<i64> {
        if self.num_rows_inserted.is_none()
            && self.num_rows_updated.is_none()
            && self.num_rows_deleted.is_none()
            && self.num_duplicate_rows_updated.is_none()
        {
            return None;
        }
        Some(
            self.num_rows_inserted
                .unwrap_or(0)
                .saturating_add(self.num_rows_updated.unwrap_or(0))
                .saturating_add(self.num_rows_deleted.unwrap_or(0))
                .saturating_add(self.num_duplicate_rows_updated.unwrap_or(0)),
        )
    }
}

/// Response envelope returned by `POST /api/v2/statements` and `GET /api/v2/statements/{handle}`.
#[derive(Clone, Debug, Default, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SnowflakeStatementResponse {
    #[serde(default)]
    pub code: Option<String>,
    #[serde(default)]
    pub sql_state: Option<String>,
    #[serde(default)]
    pub message: Option<String>,
    #[serde(default)]
    pub statement_handle: Option<String>,
    #[serde(default)]
    pub statement_status_url: Option<String>,
    #[serde(default)]
    pub created_on: Option<u64>,
    #[serde(default)]
    pub result_set_meta_data: Option<SnowflakeResultSetMetaData>,
    #[serde(default)]
    pub data: Option<Value>,
    #[serde(default)]
    pub rowset_base64: Option<String>,
    #[serde(default)]
    pub chunks: Vec<SnowflakePartitionInfo>,
    #[serde(default)]
    pub chunk_headers: Option<HashMap<String, String>>,
    #[serde(default)]
    pub stats: Option<SnowflakeStatementStats>,
    #[serde(default)]
    pub database: Option<String>,
    #[serde(default)]
    pub schema: Option<String>,
    #[serde(default)]
    pub warehouse: Option<String>,
    #[serde(default)]
    pub role: Option<String>,
}

/// Completed outcome of [`crate::rest_client::SnowflakeRestClient::submit_statement`].
#[derive(Clone, Debug)]
pub struct SnowflakeExecutionOutcome {
    pub statement_handle: String,
    pub response: SnowflakeStatementResponse,
}

impl SnowflakeStatementResponse {
    /// Extract column metadata descriptors from `result_set_meta_data.row_type`.
    #[must_use]
    pub fn column_meta(&self) -> Vec<SnowflakeColumnMeta> {
        self.result_set_meta_data
            .as_ref()
            .map(|m| m.row_type.iter().map(SnowflakeColumnMeta::from).collect())
            .unwrap_or_default()
    }

    /// Return the normalized result format (`"arrow"` or `"jsonv2"`).
    #[must_use]
    pub fn effective_format(&self) -> String {
        if let Some(fmt) = self
            .result_set_meta_data
            .as_ref()
            .and_then(|m| m.format.as_deref())
            .filter(|s| !s.trim().is_empty())
        {
            return fmt.to_ascii_lowercase();
        }
        if self.rowset_base64.is_some() || matches!(self.data, Some(Value::String(_))) {
            "arrow".to_string()
        } else {
            "jsonv2".to_string()
        }
    }

    /// Return inline base64 Arrow IPC payload if present in `rowsetBase64` or string `data`.
    #[must_use]
    pub fn inline_arrow_base64(&self) -> Option<&str> {
        if let Some(ref b64) = self.rowset_base64
            && !b64.is_empty()
        {
            return Some(b64.as_str());
        }
        if let Some(Value::String(ref b64)) = self.data
            && !b64.is_empty()
        {
            return Some(b64.as_str());
        }
        None
    }

    /// Return inline JSON rows array if `data` is a JSON array of arrays.
    #[must_use]
    pub fn inline_json_rows(&self) -> Option<&[Value]> {
        self.data
            .as_ref()
            .and_then(Value::as_array)
            .map(Vec::as_slice)
    }

    /// Return total partition count across `partition_info` and `chunks`.
    #[must_use]
    pub fn partition_count(&self) -> usize {
        let info_len = self
            .result_set_meta_data
            .as_ref()
            .map_or(0, |m| m.partition_info.len());
        info_len.max(self.chunks.len()).max(1)
    }
}
