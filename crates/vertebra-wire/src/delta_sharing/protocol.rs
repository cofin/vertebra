//! Delta Sharing REST Protocol wire DTOs, NDJSON action wrappers, and HTTP error responses.

use std::collections::BTreeMap;
use std::fmt;

use bytes::Bytes;
use http::StatusCode;
use serde::{Deserialize, Serialize};
use thiserror::Error;

/// Delta Sharing Share metadata object.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Share {
    pub name: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub id: Option<String>,
}

/// Delta Sharing Schema metadata object.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Schema {
    pub name: String,
    pub share: String,
}

/// Delta Sharing Table metadata object.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Table {
    pub name: String,
    pub share: String,
    pub schema: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub share_id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub id: Option<String>,
}

/// Pagination query parameters parsed from `maxResults` and `pageToken`.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct PageRequest {
    pub max_results: Option<u32>,
    pub page_token: Option<String>,
}

/// Paginated JSON response envelope (`items` + optional `nextPageToken`).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PageResponse<T> {
    pub items: Vec<T>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub next_page_token: Option<String>,
}

/// Request payload for `POST /shares/{share}/schemas/{schema}/tables/{table}/query`.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct TableQueryRequest {
    #[serde(default)]
    pub predicate_hints: Vec<String>,
    #[serde(default)]
    pub json_predicate_hints: Option<String>,
    #[serde(default)]
    pub limit_hint: Option<u64>,
    #[serde(default)]
    pub version: Option<u64>,
    #[serde(default)]
    pub timestamp: Option<String>,
    #[serde(default)]
    pub starting_version: Option<u64>,
    #[serde(default)]
    pub ending_version: Option<u64>,
}

impl TableQueryRequest {
    /// Validate mutual exclusion of `version`, `timestamp`, and `startingVersion` parameters.
    pub fn validate(&self) -> Result<(), DeltaSharingError> {
        let time_travel_count = usize::from(self.version.is_some())
            + usize::from(self.timestamp.is_some())
            + usize::from(self.starting_version.is_some());
        if time_travel_count > 1 {
            return Err(DeltaSharingError::bad_request(
                "INVALID_PARAMETER_VALUE",
                "at most one of version, timestamp, or startingVersion may be specified",
            ));
        }
        if let Some(ending) = self.ending_version {
            let Some(starting) = self.starting_version else {
                return Err(DeltaSharingError::bad_request(
                    "INVALID_PARAMETER_VALUE",
                    "endingVersion requires startingVersion to be specified",
                ));
            };
            if ending < starting {
                return Err(DeltaSharingError::bad_request(
                    "INVALID_PARAMETER_VALUE",
                    "endingVersion must be greater than or equal to startingVersion",
                ));
            }
        }
        Ok(())
    }
}

/// Delta Sharing `protocol` NDJSON line payload.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ProtocolAction {
    pub min_reader_version: u32,
}

/// Table storage format descriptor embedded inside [`MetadataAction`].
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct FormatDescriptor {
    pub provider: String,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub options: BTreeMap<String, String>,
}

impl Default for FormatDescriptor {
    fn default() -> Self {
        Self {
            provider: "parquet".to_string(),
            options: BTreeMap::new(),
        }
    }
}

/// Delta Sharing `metaData` NDJSON line payload.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct MetadataAction {
    pub id: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub name: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub description: Option<String>,
    pub format: FormatDescriptor,
    pub schema_string: String,
    #[serde(default)]
    pub partition_columns: Vec<String>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub configuration: BTreeMap<String, String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub version: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub size: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub num_files: Option<u64>,
}

/// Delta Sharing `file` NDJSON line payload containing a presigned download URL.
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct FileAction {
    pub url: String,
    pub id: String,
    pub partition_values: BTreeMap<String, String>,
    pub size: u64,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub stats: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub timestamp: Option<i64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub version: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub expiration_timestamp: Option<i64>,
}

impl fmt::Debug for FileAction {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("FileAction")
            .field("url", &"<redacted>")
            .field("id", &self.id)
            .field("partition_values", &self.partition_values)
            .field("size", &self.size)
            .field("stats", &self.stats)
            .field("timestamp", &self.timestamp)
            .field("version", &self.version)
            .field("expiration_timestamp", &self.expiration_timestamp)
            .finish()
    }
}

/// Un-signed table file descriptor returned by [`crate::delta_sharing::ShareTableProvider::query_table`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TableFileDescriptor {
    pub object_path: String,
    pub id: String,
    pub partition_values: BTreeMap<String, String>,
    pub size: u64,
    pub stats: Option<String>,
    pub version: Option<u64>,
    pub timestamp: Option<i64>,
}

/// Metadata response returned by [`crate::delta_sharing::ShareTableProvider::table_metadata`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TableMetadataResponse {
    pub version: u64,
    pub protocol: ProtocolAction,
    pub metadata: MetadataAction,
}

/// Query response returned by [`crate::delta_sharing::ShareTableProvider::query_table`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TableQueryResponse {
    pub version: u64,
    pub protocol: ProtocolAction,
    pub metadata: MetadataAction,
    pub files: Vec<TableFileDescriptor>,
}

#[derive(Serialize)]
pub(crate) struct ShareEnvelope<'a> {
    pub share: &'a Share,
}

#[derive(Serialize)]
pub(crate) struct ProtocolLine<'a> {
    pub protocol: &'a ProtocolAction,
}

#[derive(Serialize)]
pub(crate) struct MetadataLine<'a> {
    #[serde(rename = "metaData")]
    pub meta_data: &'a MetadataAction,
}

#[derive(Serialize)]
pub(crate) struct FileLine<'a> {
    pub file: &'a FileAction,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct ErrorEnvelope<'a> {
    error_code: &'a str,
    message: &'a str,
}

/// Typed Delta Sharing REST protocol error serialized as `{ "errorCode": "...", "message": "..." }`.
#[derive(Debug, Error)]
pub enum DeltaSharingError {
    #[error("bad request ({error_code}): {message}")]
    BadRequest { error_code: String, message: String },
    #[error("unauthenticated: {0}")]
    Unauthenticated(String),
    #[error("forbidden: {0}")]
    Forbidden(String),
    #[error("not found: {0}")]
    NotFound(String),
    #[error("payload too large: {0}")]
    PayloadTooLarge(String),
    #[error("request timeout: {0}")]
    RequestTimeout(String),
    #[error("precondition failed: {0}")]
    PreconditionFailed(String),
    #[error("internal error: {0}")]
    Internal(String),
}

impl DeltaSharingError {
    /// Construct a `400 Bad Request` error with a Delta Sharing error code.
    pub fn bad_request(error_code: impl Into<String>, message: impl Into<String>) -> Self {
        Self::BadRequest {
            error_code: error_code.into(),
            message: message.into(),
        }
    }

    /// Return the canonical HTTP status code for this error.
    pub const fn status_code(&self) -> StatusCode {
        match self {
            Self::BadRequest { .. } => StatusCode::BAD_REQUEST,
            Self::Unauthenticated(_) => StatusCode::UNAUTHORIZED,
            Self::Forbidden(_) => StatusCode::FORBIDDEN,
            Self::NotFound(_) => StatusCode::NOT_FOUND,
            Self::PayloadTooLarge(_) => StatusCode::PAYLOAD_TOO_LARGE,
            Self::RequestTimeout(_) => StatusCode::REQUEST_TIMEOUT,
            Self::PreconditionFailed(_) => StatusCode::PRECONDITION_FAILED,
            Self::Internal(_) => StatusCode::INTERNAL_SERVER_ERROR,
        }
    }

    /// Return the Delta Sharing `errorCode` JSON field.
    pub fn error_code(&self) -> &str {
        match self {
            Self::BadRequest { error_code, .. } => error_code,
            Self::Unauthenticated(_) => "UNAUTHENTICATED",
            Self::Forbidden(_) => "FORBIDDEN",
            Self::NotFound(_) => "RESOURCE_DOES_NOT_EXIST",
            Self::PayloadTooLarge(_) => "PAYLOAD_TOO_LARGE",
            Self::RequestTimeout(_) => "REQUEST_TIMEOUT",
            Self::PreconditionFailed(_) => "PRECONDITION_FAILED",
            Self::Internal(_) => "INTERNAL_ERROR",
        }
    }

    /// Return a safe client-facing error message.
    pub fn client_message(&self) -> &str {
        match self {
            Self::BadRequest { message, .. }
            | Self::Unauthenticated(message)
            | Self::Forbidden(message)
            | Self::NotFound(message)
            | Self::PayloadTooLarge(message)
            | Self::RequestTimeout(message)
            | Self::PreconditionFailed(message) => message,
            Self::Internal(_) => "Internal server error",
        }
    }

    /// Serialize this error as a JSON body (`{ "errorCode": "...", "message": "..." }`).
    pub fn to_json_bytes(&self) -> Bytes {
        let body = ErrorEnvelope {
            error_code: self.error_code(),
            message: self.client_message(),
        };
        Bytes::from(serde_json::to_vec(&body).unwrap_or_else(|_| {
            br#"{"errorCode":"INTERNAL_ERROR","message":"Internal server error"}"#.to_vec()
        }))
    }
}
