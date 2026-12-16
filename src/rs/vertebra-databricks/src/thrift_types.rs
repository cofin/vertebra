//! HiveServer2 `TCLIService` handles, status, Databricks `128x` extensions, and request encoders.

use crate::codec::DatabricksParameter;
use crate::errors::{DatabricksError, sanitize_secret_text};
use crate::thrift_proto::{BinaryReader, BinaryWriter, TMessageType, TType};

/// Databricks Spark CLI service protocol version 7 (`0xA507`, sent on `client_protocol_i64` field `1282`).
pub const SPARK_CLI_SERVICE_PROTOCOL_V7: i64 = 42_247;

/// HiveServer2 `TStatusCode` values.
pub const TSTATUS_SUCCESS: i32 = 0;
pub const TSTATUS_SUCCESS_WITH_INFO: i32 = 1;
pub const TSTATUS_STILL_EXECUTING: i32 = 2;
pub const TSTATUS_ERROR: i32 = 3;
pub const TSTATUS_INVALID_HANDLE: i32 = 4;

const INVALID_HANDLE_MARKER: &str = "INVALID_HANDLE";

/// Opaque GUID/secret pair identifying a HiveServer2 session or operation (`THandleIdentifier`).
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct THandleIdentifier {
    pub guid: Vec<u8>,
    pub secret: Vec<u8>,
}

impl THandleIdentifier {
    /// Format `guid` as a lowercase hex string suitable for statement/operation identifiers.
    #[must_use]
    pub fn guid_hex(&self) -> String {
        let mut out = String::with_capacity(self.guid.len() * 2);
        for b in &self.guid {
            use std::fmt::Write as _;
            let _ = write!(&mut out, "{b:02x}");
        }
        out
    }

    /// Encode this handle identifier into `w`.
    pub fn write(&self, w: &mut BinaryWriter) -> Result<(), DatabricksError> {
        w.write_field_begin(TType::String, 1);
        w.write_bytes(&self.guid)?;
        w.write_field_begin(TType::String, 2);
        w.write_bytes(&self.secret)?;
        w.write_field_stop();
        Ok(())
    }

    /// Decode a `THandleIdentifier` struct from `r`.
    pub fn read(r: &mut BinaryReader<'_>) -> Result<Self, DatabricksError> {
        let mut guid = Vec::new();
        let mut secret = Vec::new();
        while let Some((ttype, id)) = r.read_field_begin()? {
            match (id, ttype) {
                (1, TType::String) => guid = r.read_bytes()?,
                (2, TType::String) => secret = r.read_bytes()?,
                _ => r.skip_value(ttype, 1)?,
            }
        }
        Ok(Self { guid, secret })
    }
}

/// HiveServer2 session handle (`TSessionHandle`).
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct TSessionHandle {
    pub session_id: THandleIdentifier,
}

impl TSessionHandle {
    /// Encode this session handle into `w`.
    pub fn write(&self, w: &mut BinaryWriter) -> Result<(), DatabricksError> {
        w.write_field_begin(TType::Struct, 1);
        self.session_id.write(w)?;
        w.write_field_stop();
        Ok(())
    }

    /// Decode a `TSessionHandle` struct from `r`.
    pub fn read(r: &mut BinaryReader<'_>) -> Result<Self, DatabricksError> {
        let mut session_id = THandleIdentifier::default();
        while let Some((ttype, id)) = r.read_field_begin()? {
            match (id, ttype) {
                (1, TType::Struct) => session_id = THandleIdentifier::read(r)?,
                _ => r.skip_value(ttype, 1)?,
            }
        }
        Ok(Self { session_id })
    }
}

/// HiveServer2 operation handle (`TOperationHandle`).
#[derive(Clone, Debug, Default, PartialEq)]
pub struct TOperationHandle {
    pub operation_id: THandleIdentifier,
    pub operation_type: i32,
    pub has_result_set: bool,
    pub modified_row_count: Option<f64>,
}

impl TOperationHandle {
    /// Encode this operation handle into `w`.
    pub fn write(&self, w: &mut BinaryWriter) -> Result<(), DatabricksError> {
        w.write_field_begin(TType::Struct, 1);
        self.operation_id.write(w)?;
        w.write_field_begin(TType::I32, 2);
        w.write_i32(self.operation_type);
        w.write_field_begin(TType::Bool, 3);
        w.write_bool(self.has_result_set);
        if let Some(count) = self.modified_row_count {
            w.write_field_begin(TType::Double, 4);
            w.write_double(count);
        }
        w.write_field_stop();
        Ok(())
    }

    /// Decode a `TOperationHandle` struct from `r`.
    pub fn read(r: &mut BinaryReader<'_>) -> Result<Self, DatabricksError> {
        let mut operation_id = THandleIdentifier::default();
        let mut operation_type = 0;
        let mut has_result_set = false;
        let mut modified_row_count = None;
        while let Some((ttype, id)) = r.read_field_begin()? {
            match (id, ttype) {
                (1, TType::Struct) => operation_id = THandleIdentifier::read(r)?,
                (2, TType::I32) => operation_type = r.read_i32()?,
                (3, TType::Bool) => has_result_set = r.read_bool()?,
                (4, TType::Double) => modified_row_count = Some(r.read_double()?),
                _ => r.skip_value(ttype, 1)?,
            }
        }
        Ok(Self {
            operation_id,
            operation_type,
            has_result_set,
            modified_row_count,
        })
    }
}

/// HiveServer2 response status (`TStatus`).
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct TStatus {
    pub status_code: i32,
    pub info_messages: Vec<String>,
    pub sql_state: Option<String>,
    pub error_code: Option<i32>,
    pub error_message: Option<String>,
}

impl TStatus {
    /// Encode this status struct into `w`.
    pub fn write(&self, w: &mut BinaryWriter) -> Result<(), DatabricksError> {
        w.write_field_begin(TType::I32, 1);
        w.write_i32(self.status_code);
        if !self.info_messages.is_empty() {
            w.write_field_begin(TType::List, 2);
            w.write_list_begin(TType::String, self.info_messages.len())?;
            for msg in &self.info_messages {
                w.write_string(msg)?;
            }
        }
        if let Some(ref sql_state) = self.sql_state {
            w.write_field_begin(TType::String, 3);
            w.write_string(sql_state)?;
        }
        if let Some(error_code) = self.error_code {
            w.write_field_begin(TType::I32, 4);
            w.write_i32(error_code);
        }
        if let Some(ref error_message) = self.error_message {
            w.write_field_begin(TType::String, 5);
            w.write_string(error_message)?;
        }
        w.write_field_stop();
        Ok(())
    }

    /// Decode a `TStatus` struct from `r`.
    pub fn read(r: &mut BinaryReader<'_>) -> Result<Self, DatabricksError> {
        let mut status_code = 0;
        let mut info_messages = Vec::new();
        let mut sql_state = None;
        let mut error_code = None;
        let mut error_message = None;
        while let Some((ttype, id)) = r.read_field_begin()? {
            match (id, ttype) {
                (1, TType::I32) => status_code = r.read_i32()?,
                (2, TType::List) => {
                    let (elem, len) = r.read_list_begin()?;
                    if elem == TType::String {
                        info_messages.reserve(len);
                        for _ in 0..len {
                            info_messages.push(r.read_string()?);
                        }
                    } else {
                        for _ in 0..len {
                            r.skip_value(elem, 2)?;
                        }
                    }
                }
                (3, TType::String) => sql_state = Some(r.read_string()?),
                (4, TType::I32) => error_code = Some(r.read_i32()?),
                (5, TType::String) => error_message = Some(r.read_string()?),
                _ => r.skip_value(ttype, 1)?,
            }
        }
        Ok(Self {
            status_code,
            info_messages,
            sql_state,
            error_code,
            error_message,
        })
    }

    /// Return `true` when this status signals `INVALID_HANDLE_STATUS` (`4`).
    #[must_use]
    pub fn is_invalid_handle(&self) -> bool {
        self.status_code == TSTATUS_INVALID_HANDLE
    }

    /// Validate status code: `0`, `1`, and `2` succeed; `3` and `4` return [`DatabricksError::Thrift`].
    pub fn check(&self) -> Result<(), DatabricksError> {
        match self.status_code {
            TSTATUS_SUCCESS | TSTATUS_SUCCESS_WITH_INFO | TSTATUS_STILL_EXECUTING => Ok(()),
            TSTATUS_INVALID_HANDLE => {
                let raw_msg = self
                    .error_message
                    .as_deref()
                    .map(str::trim)
                    .filter(|s| !s.is_empty());
                let message = match raw_msg {
                    Some(msg) if msg.contains(INVALID_HANDLE_MARKER) => sanitize_secret_text(msg),
                    Some(msg) => sanitize_secret_text(&format!("{INVALID_HANDLE_MARKER}: {msg}")),
                    None => format!(
                        "{INVALID_HANDLE_MARKER}: Databricks Thrift session or operation handle is invalid"
                    ),
                };
                Err(DatabricksError::Thrift {
                    message,
                    sqlstate: self.sql_state.clone(),
                    error_code: self.error_code.or(Some(TSTATUS_INVALID_HANDLE)),
                })
            }
            code => {
                let message = self
                    .error_message
                    .as_deref()
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
                    .map(sanitize_secret_text)
                    .unwrap_or_else(|| {
                        format!("Databricks Thrift operation failed with status code {code}")
                    });
                Err(DatabricksError::Thrift {
                    message,
                    sqlstate: self.sql_state.clone(),
                    error_code: self.error_code,
                })
            }
        }
    }
}

/// Return `true` when `err` was produced from a Thrift `INVALID_HANDLE` (`4`) status.
#[must_use]
pub fn is_invalid_handle_error(err: &DatabricksError) -> bool {
    matches!(
        err,
        DatabricksError::Thrift { message, .. } if message.contains(INVALID_HANDLE_MARKER)
    )
}

/// Direct-results hint sent on `TExecuteStatementReq` field `1281` (`TSparkGetDirectResults`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct TSparkGetDirectResults {
    pub max_rows: i64,
    pub max_bytes: Option<i64>,
}

impl TSparkGetDirectResults {
    /// Encode this struct into `w`.
    pub fn write(&self, w: &mut BinaryWriter) -> Result<(), DatabricksError> {
        w.write_field_begin(TType::I64, 1);
        w.write_i64(self.max_rows);
        if let Some(max_bytes) = self.max_bytes {
            w.write_field_begin(TType::I64, 2);
            w.write_i64(max_bytes);
        }
        w.write_field_stop();
        Ok(())
    }

    /// Decode a `TSparkGetDirectResults` struct from `r`.
    pub fn read(r: &mut BinaryReader<'_>) -> Result<Self, DatabricksError> {
        let mut max_rows = 0;
        let mut max_bytes = None;
        while let Some((ttype, id)) = r.read_field_begin()? {
            match (id, ttype) {
                (1, TType::I64) => max_rows = r.read_i64()?,
                (2, TType::I64) => max_bytes = Some(r.read_i64()?),
                _ => r.skip_value(ttype, 1)?,
            }
        }
        Ok(Self {
            max_rows,
            max_bytes,
        })
    }
}

/// Native Arrow type opt-in flags sent on `TExecuteStatementReq` field `1286` (`TSparkArrowTypes`).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct TSparkArrowTypes {
    pub timestamp_as_arrow: Option<bool>,
    pub decimal_as_arrow: Option<bool>,
    pub complex_types_as_arrow: Option<bool>,
    pub interval_types_as_arrow: Option<bool>,
}

impl TSparkArrowTypes {
    /// Return a `TSparkArrowTypes` instance enabling all four native Arrow type flags.
    #[must_use]
    pub const fn all_enabled() -> Self {
        Self {
            timestamp_as_arrow: Some(true),
            decimal_as_arrow: Some(true),
            complex_types_as_arrow: Some(true),
            interval_types_as_arrow: Some(true),
        }
    }

    /// Encode this struct into `w`.
    pub fn write(&self, w: &mut BinaryWriter) -> Result<(), DatabricksError> {
        if let Some(v) = self.timestamp_as_arrow {
            w.write_field_begin(TType::Bool, 1);
            w.write_bool(v);
        }
        if let Some(v) = self.decimal_as_arrow {
            w.write_field_begin(TType::Bool, 2);
            w.write_bool(v);
        }
        if let Some(v) = self.complex_types_as_arrow {
            w.write_field_begin(TType::Bool, 3);
            w.write_bool(v);
        }
        if let Some(v) = self.interval_types_as_arrow {
            w.write_field_begin(TType::Bool, 4);
            w.write_bool(v);
        }
        w.write_field_stop();
        Ok(())
    }

    /// Decode a `TSparkArrowTypes` struct from `r`.
    pub fn read(r: &mut BinaryReader<'_>) -> Result<Self, DatabricksError> {
        let mut out = Self::default();
        while let Some((ttype, id)) = r.read_field_begin()? {
            match (id, ttype) {
                (1, TType::Bool) => out.timestamp_as_arrow = Some(r.read_bool()?),
                (2, TType::Bool) => out.decimal_as_arrow = Some(r.read_bool()?),
                (3, TType::Bool) => out.complex_types_as_arrow = Some(r.read_bool()?),
                (4, TType::Bool) => out.interval_types_as_arrow = Some(r.read_bool()?),
                _ => r.skip_value(ttype, 1)?,
            }
        }
        Ok(out)
    }
}

/// Union payload for `TSparkParameter.value` (`TSparkParameterValue`).
#[derive(Clone, Debug, Default, PartialEq)]
pub struct TSparkParameterValue {
    pub string_value: Option<String>,
    pub double_value: Option<f64>,
    pub boolean_value: Option<bool>,
}

impl TSparkParameterValue {
    /// Encode this parameter value struct into `w`.
    pub fn write(&self, w: &mut BinaryWriter) -> Result<(), DatabricksError> {
        if let Some(ref v) = self.string_value {
            w.write_field_begin(TType::String, 1);
            w.write_string(v)?;
        }
        if let Some(v) = self.double_value {
            w.write_field_begin(TType::Double, 2);
            w.write_double(v);
        }
        if let Some(v) = self.boolean_value {
            w.write_field_begin(TType::Bool, 3);
            w.write_bool(v);
        }
        w.write_field_stop();
        Ok(())
    }

    /// Decode a `TSparkParameterValue` struct from `r`.
    pub fn read(r: &mut BinaryReader<'_>) -> Result<Self, DatabricksError> {
        let mut out = Self::default();
        while let Some((ttype, id)) = r.read_field_begin()? {
            match (id, ttype) {
                (1, TType::String) => out.string_value = Some(r.read_string()?),
                (2, TType::Double) => out.double_value = Some(r.read_double()?),
                (3, TType::Bool) => out.boolean_value = Some(r.read_bool()?),
                _ => r.skip_value(ttype, 1)?,
            }
        }
        Ok(out)
    }
}

/// Bound SQL parameter sent on `TExecuteStatementReq` field `1288` (`TSparkParameter`).
#[derive(Clone, Debug, Default, PartialEq)]
pub struct TSparkParameter {
    pub ordinal: Option<i32>,
    pub name: Option<String>,
    pub param_type: Option<String>,
    pub value: Option<TSparkParameterValue>,
}

impl TSparkParameter {
    /// Encode this parameter struct into `w`.
    pub fn write(&self, w: &mut BinaryWriter) -> Result<(), DatabricksError> {
        if let Some(ordinal) = self.ordinal {
            w.write_field_begin(TType::I32, 1);
            w.write_i32(ordinal);
        }
        if let Some(ref name) = self.name {
            w.write_field_begin(TType::String, 2);
            w.write_string(name)?;
        }
        if let Some(ref param_type) = self.param_type {
            w.write_field_begin(TType::String, 3);
            w.write_string(param_type)?;
        }
        if let Some(ref value) = self.value {
            w.write_field_begin(TType::Struct, 4);
            value.write(w)?;
        }
        w.write_field_stop();
        Ok(())
    }

    /// Decode a `TSparkParameter` struct from `r`.
    pub fn read(r: &mut BinaryReader<'_>) -> Result<Self, DatabricksError> {
        let mut out = Self::default();
        while let Some((ttype, id)) = r.read_field_begin()? {
            match (id, ttype) {
                (1, TType::I32) => out.ordinal = Some(r.read_i32()?),
                (2, TType::String) => out.name = Some(r.read_string()?),
                (3, TType::String) => out.param_type = Some(r.read_string()?),
                (4, TType::Struct) => out.value = Some(TSparkParameterValue::read(r)?),
                _ => r.skip_value(ttype, 1)?,
            }
        }
        Ok(out)
    }
}

/// Convert shared [`DatabricksParameter`] descriptors into Thrift [`TSparkParameter`] values.
///
/// Named entries populate `name`; positional entries populate 1-based `ordinal`.
/// Non-null entries use `string_value`; `NULL` entries omit `value` and set `param_type = "VOID"`.
#[must_use]
pub fn spark_parameters(params: &[DatabricksParameter]) -> Vec<TSparkParameter> {
    params
        .iter()
        .enumerate()
        .map(|(idx, param)| {
            let cleaned_name = param
                .name
                .as_deref()
                .map(|raw| raw.trim().strip_prefix(':').unwrap_or(raw.trim()).trim())
                .filter(|s| !s.is_empty())
                .map(str::to_string);
            let (ordinal, name) = match cleaned_name {
                Some(n) => (None, Some(n)),
                None => (Some((idx + 1) as i32), None),
            };
            match &param.value {
                Some(val) => {
                    let param_type = param
                        .param_type
                        .as_deref()
                        .map(str::trim)
                        .filter(|s| !s.is_empty())
                        .map(str::to_string)
                        .or_else(|| Some("STRING".to_string()));
                    TSparkParameter {
                        ordinal,
                        name,
                        param_type,
                        value: Some(TSparkParameterValue {
                            string_value: Some(val.clone()),
                            double_value: None,
                            boolean_value: None,
                        }),
                    }
                }
                None => TSparkParameter {
                    ordinal,
                    name,
                    param_type: Some("VOID".to_string()),
                    value: None,
                },
            }
        })
        .collect()
}

fn encode_rpc_call<F>(method: &str, seq_id: i32, write_req: F) -> Result<Vec<u8>, DatabricksError>
where
    F: FnOnce(&mut BinaryWriter) -> Result<(), DatabricksError>,
{
    let mut w = BinaryWriter::with_capacity(128);
    w.write_message_begin(method, TMessageType::Call, seq_id)?;
    w.write_field_begin(TType::Struct, 1);
    write_req(&mut w)?;
    w.write_field_stop();
    Ok(w.into_bytes())
}

/// Encode an `OpenSession` RPC call using `client_protocol_i64` (`1282`) = [`SPARK_CLI_SERVICE_PROTOCOL_V7`].
pub fn encode_open_session_req(
    seq_id: i32,
    catalog: Option<&str>,
    schema: Option<&str>,
) -> Result<Vec<u8>, DatabricksError> {
    encode_rpc_call("OpenSession", seq_id, |w| {
        w.write_field_begin(TType::I64, 1282);
        w.write_i64(SPARK_CLI_SERVICE_PROTOCOL_V7);

        let cat = catalog.map(str::trim).filter(|s| !s.is_empty());
        let sch = schema.map(str::trim).filter(|s| !s.is_empty());
        if cat.is_some() || sch.is_some() {
            w.write_field_begin(TType::Struct, 1284);
            if let Some(c) = cat {
                w.write_field_begin(TType::String, 1);
                w.write_string(c)?;
            }
            if let Some(s) = sch {
                w.write_field_begin(TType::String, 2);
                w.write_string(s)?;
            }
            w.write_field_stop();
        }

        w.write_field_begin(TType::Bool, 1285);
        w.write_bool(true);
        w.write_field_stop();
        Ok(())
    })
}

/// Encode a `CloseSession` RPC call.
pub fn encode_close_session_req(
    seq_id: i32,
    session: &TSessionHandle,
) -> Result<Vec<u8>, DatabricksError> {
    encode_rpc_call("CloseSession", seq_id, |w| {
        w.write_field_begin(TType::Struct, 1);
        session.write(w)?;
        w.write_field_stop();
        Ok(())
    })
}

/// Encode an `ExecuteStatement` RPC call with `getDirectResults`, Arrow capabilities, and parameters.
pub fn encode_execute_statement_req(
    seq_id: i32,
    session: &TSessionHandle,
    sql: &str,
    query_timeout_secs: i64,
    direct: TSparkGetDirectResults,
    params: &[TSparkParameter],
) -> Result<Vec<u8>, DatabricksError> {
    encode_rpc_call("ExecuteStatement", seq_id, |w| {
        w.write_field_begin(TType::Struct, 1);
        session.write(w)?;

        w.write_field_begin(TType::String, 2);
        w.write_string(sql)?;

        w.write_field_begin(TType::Map, 3);
        w.write_map_begin(TType::String, TType::String, 0)?;

        w.write_field_begin(TType::Bool, 4);
        w.write_bool(true);

        w.write_field_begin(TType::I64, 5);
        w.write_i64(query_timeout_secs);

        w.write_field_begin(TType::Struct, 1281);
        direct.write(w)?;

        w.write_field_begin(TType::Bool, 1282);
        w.write_bool(true);

        w.write_field_begin(TType::Bool, 1283);
        w.write_bool(true);

        w.write_field_begin(TType::Bool, 1284);
        w.write_bool(true);

        w.write_field_begin(TType::Struct, 1286);
        TSparkArrowTypes::all_enabled().write(w)?;

        if !params.is_empty() {
            w.write_field_begin(TType::List, 1288);
            w.write_list_begin(TType::Struct, params.len())?;
            for param in params {
                param.write(w)?;
            }
        }

        w.write_field_stop();
        Ok(())
    })
}

fn encode_operation_req(
    method: &str,
    seq_id: i32,
    op: &TOperationHandle,
) -> Result<Vec<u8>, DatabricksError> {
    encode_rpc_call(method, seq_id, |w| {
        w.write_field_begin(TType::Struct, 1);
        op.write(w)?;
        w.write_field_stop();
        Ok(())
    })
}

/// Encode a `GetOperationStatus` RPC call.
pub fn encode_get_operation_status_req(
    seq_id: i32,
    op: &TOperationHandle,
) -> Result<Vec<u8>, DatabricksError> {
    encode_operation_req("GetOperationStatus", seq_id, op)
}

/// Encode a `GetResultSetMetadata` RPC call.
pub fn encode_get_result_set_metadata_req(
    seq_id: i32,
    op: &TOperationHandle,
) -> Result<Vec<u8>, DatabricksError> {
    encode_operation_req("GetResultSetMetadata", seq_id, op)
}

/// Encode a `CancelOperation` RPC call.
pub fn encode_cancel_operation_req(
    seq_id: i32,
    op: &TOperationHandle,
) -> Result<Vec<u8>, DatabricksError> {
    encode_operation_req("CancelOperation", seq_id, op)
}

/// Encode a `CloseOperation` RPC call.
pub fn encode_close_operation_req(
    seq_id: i32,
    op: &TOperationHandle,
) -> Result<Vec<u8>, DatabricksError> {
    encode_operation_req("CloseOperation", seq_id, op)
}

/// Fetch orientation for `TFetchResultsReq.orientation` (`TFetchOrientation`).
#[repr(i32)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum FetchOrientation {
    Next = 0,
    Prior = 1,
    Relative = 2,
    Absolute = 3,
    First = 4,
}

/// Encode a `FetchResults` RPC call with an explicit [`FetchOrientation`].
pub fn encode_fetch_results_req_with_orientation(
    seq_id: i32,
    op: &TOperationHandle,
    orientation: FetchOrientation,
    max_rows: i64,
) -> Result<Vec<u8>, DatabricksError> {
    encode_rpc_call("FetchResults", seq_id, |w| {
        w.write_field_begin(TType::Struct, 1);
        op.write(w)?;
        w.write_field_begin(TType::I32, 2);
        w.write_i32(orientation as i32);
        w.write_field_begin(TType::I64, 3);
        w.write_i64(max_rows);
        w.write_field_stop();
        Ok(())
    })
}

/// Encode a `FetchResults` RPC call with `FETCH_NEXT` (`orientation = 0`).
pub fn encode_fetch_results_req(
    seq_id: i32,
    op: &TOperationHandle,
    max_rows: i64,
) -> Result<Vec<u8>, DatabricksError> {
    encode_fetch_results_req_with_orientation(seq_id, op, FetchOrientation::Next, max_rows)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn round_trips_core_thrift_structs() {
        let direct = TSparkGetDirectResults {
            max_rows: 10_000,
            max_bytes: Some(1_048_576),
        };
        let mut w = BinaryWriter::new();
        direct.write(&mut w).unwrap();
        let bytes = w.into_bytes();
        assert_eq!(
            TSparkGetDirectResults::read(&mut BinaryReader::new(&bytes)).unwrap(),
            direct
        );

        let arrow = TSparkArrowTypes::all_enabled();
        let mut w = BinaryWriter::new();
        arrow.write(&mut w).unwrap();
        let bytes = w.into_bytes();
        assert_eq!(
            TSparkArrowTypes::read(&mut BinaryReader::new(&bytes)).unwrap(),
            arrow
        );

        let op = TOperationHandle {
            operation_id: THandleIdentifier {
                guid: vec![1, 2, 3, 4],
                secret: vec![9, 8],
            },
            operation_type: 0,
            has_result_set: true,
            modified_row_count: Some(5.0),
        };
        let mut w = BinaryWriter::new();
        op.write(&mut w).unwrap();
        let bytes = w.into_bytes();
        assert_eq!(
            TOperationHandle::read(&mut BinaryReader::new(&bytes)).unwrap(),
            op
        );
        assert_eq!(op.operation_id.guid_hex(), "01020304");

        let status = TStatus {
            status_code: TSTATUS_ERROR,
            info_messages: vec!["info1".into()],
            sql_state: Some("42P01".into()),
            error_code: Some(100),
            error_message: Some("table not found".into()),
        };
        let mut w = BinaryWriter::new();
        status.write(&mut w).unwrap();
        let bytes = w.into_bytes();
        assert_eq!(
            TStatus::read(&mut BinaryReader::new(&bytes)).unwrap(),
            status
        );
    }

    #[test]
    fn spark_parameters_handles_named_positional_and_null() {
        let params = vec![
            DatabricksParameter {
                name: Some(":user_id".into()),
                value: Some("42".into()),
                param_type: Some("BIGINT".into()),
            },
            DatabricksParameter {
                name: None,
                value: Some("alice".into()),
                param_type: Some("STRING".into()),
            },
            DatabricksParameter {
                name: None,
                value: None,
                param_type: Some("INT".into()),
            },
        ];
        let converted = spark_parameters(&params);
        assert_eq!(converted.len(), 3);

        assert_eq!(converted[0].ordinal, None);
        assert_eq!(converted[0].name.as_deref(), Some("user_id"));
        assert_eq!(converted[0].param_type.as_deref(), Some("BIGINT"));
        assert_eq!(
            converted[0]
                .value
                .as_ref()
                .and_then(|v| v.string_value.as_deref()),
            Some("42")
        );

        assert_eq!(converted[1].ordinal, Some(2));
        assert_eq!(converted[1].name, None);
        assert_eq!(
            converted[1]
                .value
                .as_ref()
                .and_then(|v| v.string_value.as_deref()),
            Some("alice")
        );

        assert_eq!(converted[2].ordinal, Some(3));
        assert_eq!(converted[2].param_type.as_deref(), Some("VOID"));
        assert_eq!(converted[2].value, None);

        for p in &converted {
            let mut w = BinaryWriter::new();
            p.write(&mut w).unwrap();
            let bytes = w.into_bytes();
            assert_eq!(
                TSparkParameter::read(&mut BinaryReader::new(&bytes)).unwrap(),
                *p
            );
        }
    }

    #[test]
    fn open_session_writes_v7_i64_and_omits_field_1() {
        let bytes = encode_open_session_req(7, Some("main"), Some("default")).unwrap();
        let mut r = BinaryReader::new(&bytes);
        let (method, msg_type, seq) = r.read_message_begin().unwrap();
        assert_eq!(method, "OpenSession");
        assert_eq!(msg_type, TMessageType::Call);
        assert_eq!(seq, 7);

        assert_eq!(r.read_field_begin().unwrap(), Some((TType::Struct, 1)));
        let mut saw_field_1 = false;
        let mut protocol_i64 = None;
        let mut catalog = None;
        let mut schema = None;
        let mut multi_cat = None;
        while let Some((tt, id)) = r.read_field_begin().unwrap() {
            match (id, tt) {
                (1, _) => {
                    saw_field_1 = true;
                    r.skip_value(tt, 1).unwrap();
                }
                (1282, TType::I64) => protocol_i64 = Some(r.read_i64().unwrap()),
                (1284, TType::Struct) => {
                    while let Some((ntt, nid)) = r.read_field_begin().unwrap() {
                        match (nid, ntt) {
                            (1, TType::String) => catalog = Some(r.read_string().unwrap()),
                            (2, TType::String) => schema = Some(r.read_string().unwrap()),
                            _ => r.skip_value(ntt, 2).unwrap(),
                        }
                    }
                }
                (1285, TType::Bool) => multi_cat = Some(r.read_bool().unwrap()),
                _ => r.skip_value(tt, 1).unwrap(),
            }
        }
        assert!(!saw_field_1);
        assert_eq!(protocol_i64, Some(SPARK_CLI_SERVICE_PROTOCOL_V7));
        assert_eq!(catalog.as_deref(), Some("main"));
        assert_eq!(schema.as_deref(), Some("default"));
        assert_eq!(multi_cat, Some(true));
        assert_eq!(r.read_field_begin().unwrap(), None);
    }

    #[test]
    fn execute_statement_writes_direct_results_arrow_types_and_optional_params() {
        let session = TSessionHandle {
            session_id: THandleIdentifier {
                guid: vec![0xaa],
                secret: vec![0xbb],
            },
        };
        let direct = TSparkGetDirectResults {
            max_rows: 500,
            max_bytes: None,
        };
        let params = spark_parameters(&[DatabricksParameter {
            name: None,
            value: Some("7".into()),
            param_type: Some("INT".into()),
        }]);

        let with_params =
            encode_execute_statement_req(2, &session, "SELECT ?", 30, direct, &params).unwrap();
        let mut r = BinaryReader::new(&with_params);
        let (method, _, _) = r.read_message_begin().unwrap();
        assert_eq!(method, "ExecuteStatement");
        assert_eq!(r.read_field_begin().unwrap(), Some((TType::Struct, 1)));

        let mut decoded_direct = None;
        let mut decoded_arrow = None;
        let mut decoded_params = None;
        while let Some((tt, id)) = r.read_field_begin().unwrap() {
            match (id, tt) {
                (1281, TType::Struct) => {
                    decoded_direct = Some(TSparkGetDirectResults::read(&mut r).unwrap());
                }
                (1286, TType::Struct) => {
                    decoded_arrow = Some(TSparkArrowTypes::read(&mut r).unwrap());
                }
                (1288, TType::List) => {
                    let (elem, len) = r.read_list_begin().unwrap();
                    assert_eq!(elem, TType::Struct);
                    let mut list = Vec::with_capacity(len);
                    for _ in 0..len {
                        list.push(TSparkParameter::read(&mut r).unwrap());
                    }
                    decoded_params = Some(list);
                }
                _ => r.skip_value(tt, 1).unwrap(),
            }
        }
        assert_eq!(decoded_direct, Some(direct));
        assert_eq!(decoded_arrow, Some(TSparkArrowTypes::all_enabled()));
        assert_eq!(decoded_params, Some(params));

        let without_params =
            encode_execute_statement_req(3, &session, "SELECT 1", 0, direct, &[]).unwrap();
        let mut r2 = BinaryReader::new(&without_params);
        r2.read_message_begin().unwrap();
        r2.read_field_begin().unwrap();
        let mut saw_1288 = false;
        while let Some((tt, id)) = r2.read_field_begin().unwrap() {
            if id == 1288 {
                saw_1288 = true;
            }
            r2.skip_value(tt, 1).unwrap();
        }
        assert!(!saw_1288);
    }

    #[test]
    fn tstatus_check_covers_codes_zero_through_four() {
        for code in [0, 1, 2] {
            let st = TStatus {
                status_code: code,
                ..Default::default()
            };
            assert!(st.check().is_ok());
            assert!(!st.is_invalid_handle());
        }

        let err_status = TStatus {
            status_code: 3,
            sql_state: Some("42601".into()),
            error_code: Some(400),
            error_message: Some("syntax error".into()),
            ..Default::default()
        };
        let err = err_status.check().expect_err("status 3 must fail");
        assert!(!is_invalid_handle_error(&err));
        match err {
            DatabricksError::Thrift {
                message,
                sqlstate,
                error_code,
            } => {
                assert_eq!(message, "syntax error");
                assert_eq!(sqlstate.as_deref(), Some("42601"));
                assert_eq!(error_code, Some(400));
            }
            other => panic!("expected Thrift error, got {other:?}"),
        }

        let invalid = TStatus {
            status_code: 4,
            sql_state: Some("HY000".into()),
            error_code: Some(99),
            error_message: Some("session expired".into()),
            ..Default::default()
        };
        assert!(invalid.is_invalid_handle());
        let inv_err = invalid.check().expect_err("status 4 must fail");
        assert!(is_invalid_handle_error(&inv_err));
    }
}
