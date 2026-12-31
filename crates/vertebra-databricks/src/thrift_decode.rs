//! HiveServer2 `TCLIService` response decoders, `TSparkDirectResults`, and columnar `TColumn` decoding.

use std::collections::HashMap;

use crate::codec::{DatabricksCellValue, DatabricksColumnSchema};
use crate::errors::DatabricksError;
use crate::thrift_proto::{BinaryReader, TType};
use crate::thrift_types::{TOperationHandle, TSessionHandle, TStatus};

/// Lifecycle state reported by `GetOperationStatus` and `TSparkDirectResults.operationStatus`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum TOperationState {
    Running,
    Finished,
    Canceled,
    Closed,
    Error,
    Unknown,
    TimedOut,
}

impl TOperationState {
    /// Map a HiveServer2 `TOperationState` wire integer into [`TOperationState`].
    #[must_use]
    pub const fn from_wire(code: i32) -> Self {
        match code {
            0 | 1 | 7 => Self::Running,
            2 => Self::Finished,
            3 => Self::Canceled,
            4 => Self::Closed,
            5 => Self::Error,
            8 => Self::TimedOut,
            _ => Self::Unknown,
        }
    }
}

/// Decoded `TOpenSessionResp`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct OpenSessionResp {
    pub status: TStatus,
    pub session: Option<TSessionHandle>,
}

/// Decoded `TGetOperationStatusResp`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct OperationStatus {
    pub status: TStatus,
    pub state: Option<TOperationState>,
    pub sql_state: Option<String>,
    pub error_code: Option<i32>,
    pub error_message: Option<String>,
}

/// Decoded `TGetResultSetMetadataResp`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ResultSetMetadata {
    pub status: TStatus,
    pub schema: Vec<DatabricksColumnSchema>,
    pub result_format: Option<i32>,
    pub lz4_compressed: bool,
    pub arrow_schema: Option<Vec<u8>>,
}

/// One inline Arrow batch returned on `TRowSet` field `1281` (`TSparkArrowBatch`).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ArrowBatch {
    pub batch: Vec<u8>,
    pub row_count: i64,
}

/// One Cloud Fetch presigned link returned on `TRowSet` field `1282` (`TSparkArrowResultLink`).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ThriftResultLink {
    pub file_link: String,
    pub expiry_time: i64,
    pub start_row_offset: i64,
    pub row_count: i64,
    pub bytes_num: i64,
    pub http_headers: Option<HashMap<String, String>>,
}

/// Columnar HiveServer2 `TColumn` union payload.
#[derive(Clone, Debug, PartialEq)]
pub enum TColumnData {
    Bool {
        values: Vec<bool>,
        nulls: Vec<u8>,
    },
    Byte {
        values: Vec<i8>,
        nulls: Vec<u8>,
    },
    I16 {
        values: Vec<i16>,
        nulls: Vec<u8>,
    },
    I32 {
        values: Vec<i32>,
        nulls: Vec<u8>,
    },
    I64 {
        values: Vec<i64>,
        nulls: Vec<u8>,
    },
    Double {
        values: Vec<f64>,
        nulls: Vec<u8>,
    },
    String {
        values: Vec<String>,
        nulls: Vec<u8>,
    },
    Binary {
        values: Vec<Vec<u8>>,
        nulls: Vec<u8>,
    },
}

impl TColumnData {
    /// Return the number of rows stored in this column.
    #[must_use]
    pub fn len(&self) -> usize {
        match self {
            Self::Bool { values, .. } => values.len(),
            Self::Byte { values, .. } => values.len(),
            Self::I16 { values, .. } => values.len(),
            Self::I32 { values, .. } => values.len(),
            Self::I64 { values, .. } => values.len(),
            Self::Double { values, .. } => values.len(),
            Self::String { values, .. } => values.len(),
            Self::Binary { values, .. } => values.len(),
        }
    }

    /// Return `true` when this column holds zero rows.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }
}

/// Row payload inside `TRowSet`.
#[derive(Clone, Debug, PartialEq)]
pub enum TRowSetData {
    Columns(Vec<TColumnData>),
    ArrowBatches(Vec<ArrowBatch>),
    ResultLinks(Vec<ThriftResultLink>),
    Empty,
}

/// Decoded `TFetchResultsResp`.
#[derive(Clone, Debug, PartialEq)]
pub struct FetchResultsPage {
    pub status: TStatus,
    pub has_more_rows: bool,
    pub rows: TRowSetData,
}

/// Decoded `TSparkDirectResults` returned inline on `TExecuteStatementResp` field `1281`.
#[derive(Clone, Debug, PartialEq)]
pub struct DirectResults {
    pub operation_status: Option<OperationStatus>,
    pub result_set_metadata: Option<ResultSetMetadata>,
    pub result_set: Option<FetchResultsPage>,
    pub close_operation: Option<TStatus>,
}

/// Decoded `TExecuteStatementResp`.
#[derive(Clone, Debug, PartialEq)]
pub struct ExecuteStatementResp {
    pub status: TStatus,
    pub operation: Option<TOperationHandle>,
    pub direct_results: Option<DirectResults>,
}

fn map_thrift_type_id(type_id: i32) -> &'static str {
    match type_id {
        0 => "BOOLEAN",
        1 => "BYTE",
        2 => "SHORT",
        3 => "INT",
        4 => "LONG",
        5 => "FLOAT",
        6 => "DOUBLE",
        8 => "TIMESTAMP",
        9 => "BINARY",
        10 => "ARRAY",
        11 => "MAP",
        12 => "STRUCT",
        15 => "DECIMAL",
        16 => "NULL",
        17 => "DATE",
        _ => "STRING",
    }
}

fn read_type_qualifiers(
    r: &mut BinaryReader<'_>,
) -> Result<(Option<i64>, Option<i64>), DatabricksError> {
    let mut precision = None;
    let mut scale = None;
    while let Some((tt, id)) = r.read_field_begin()? {
        match (id, tt) {
            (1, TType::Map) => {
                let (k_type, v_type, len) = r.read_map_begin()?;
                for _ in 0..len {
                    let key = if k_type == TType::String {
                        r.read_string()?
                    } else {
                        r.skip_value(k_type, 4)?;
                        String::new()
                    };
                    let mut int_val = None;
                    if v_type == TType::Struct {
                        while let Some((vtt, vid)) = r.read_field_begin()? {
                            match (vid, vtt) {
                                (1, TType::I32) => int_val = Some(i64::from(r.read_i32()?)),
                                _ => r.skip_value(vtt, 5)?,
                            }
                        }
                    } else {
                        r.skip_value(v_type, 4)?;
                    }
                    if key.eq_ignore_ascii_case("precision") {
                        precision = int_val;
                    } else if key.eq_ignore_ascii_case("scale") {
                        scale = int_val;
                    }
                }
            }
            _ => r.skip_value(tt, 3)?,
        }
    }
    Ok((precision, scale))
}

fn read_primitive_type_entry(
    r: &mut BinaryReader<'_>,
) -> Result<(&'static str, Option<i64>, Option<i64>), DatabricksError> {
    let mut type_name = "STRING";
    let mut precision = None;
    let mut scale = None;
    while let Some((tt, id)) = r.read_field_begin()? {
        match (id, tt) {
            (1, TType::I32) => type_name = map_thrift_type_id(r.read_i32()?),
            (2, TType::Struct) => {
                let (p, s) = read_type_qualifiers(r)?;
                precision = p;
                scale = s;
            }
            _ => r.skip_value(tt, 3)?,
        }
    }
    Ok((type_name, precision, scale))
}

fn read_type_desc(
    r: &mut BinaryReader<'_>,
) -> Result<(&'static str, Option<i64>, Option<i64>), DatabricksError> {
    let mut type_name = "STRING";
    let mut precision = None;
    let mut scale = None;
    while let Some((tt, id)) = r.read_field_begin()? {
        match (id, tt) {
            (1, TType::List) => {
                let (elem, len) = r.read_list_begin()?;
                for idx in 0..len {
                    if elem == TType::Struct {
                        let mut entry_type = None;
                        let mut entry_prec = None;
                        let mut entry_scale = None;
                        while let Some((ett, eid)) = r.read_field_begin()? {
                            match (eid, ett) {
                                (1, TType::Struct) => {
                                    let (tn, p, s) = read_primitive_type_entry(r)?;
                                    entry_type = Some(tn);
                                    entry_prec = p;
                                    entry_scale = s;
                                }
                                (2, TType::Struct) => {
                                    r.skip_value(ett, 3)?;
                                    entry_type = Some("ARRAY");
                                }
                                (3, TType::Struct) => {
                                    r.skip_value(ett, 3)?;
                                    entry_type = Some("MAP");
                                }
                                (4, TType::Struct) => {
                                    r.skip_value(ett, 3)?;
                                    entry_type = Some("STRUCT");
                                }
                                _ => r.skip_value(ett, 3)?,
                            }
                        }
                        if idx == 0
                            && let Some(tn) = entry_type
                        {
                            type_name = tn;
                            precision = entry_prec;
                            scale = entry_scale;
                        }
                    } else {
                        r.skip_value(elem, 2)?;
                    }
                }
            }
            _ => r.skip_value(tt, 2)?,
        }
    }
    Ok((type_name, precision, scale))
}

fn read_column_desc(
    r: &mut BinaryReader<'_>,
    fallback_pos: usize,
) -> Result<DatabricksColumnSchema, DatabricksError> {
    let mut name = String::new();
    let mut type_name = "STRING";
    let mut precision = None;
    let mut scale = None;
    let mut position = fallback_pos;
    while let Some((tt, id)) = r.read_field_begin()? {
        match (id, tt) {
            (1, TType::String) => name = r.read_string()?,
            (2, TType::Struct) => {
                let (tn, p, s) = read_type_desc(r)?;
                type_name = tn;
                precision = p;
                scale = s;
            }
            (3, TType::I32) => {
                let raw = r.read_i32()?;
                if raw >= 1 {
                    position = (raw - 1) as usize;
                } else if raw == 0 {
                    position = 0;
                }
            }
            _ => r.skip_value(tt, 2)?,
        }
    }
    let type_text = if type_name == "DECIMAL"
        && let (Some(p), Some(s)) = (precision, scale)
    {
        format!("DECIMAL({p},{s})")
    } else {
        type_name.to_string()
    };
    Ok(DatabricksColumnSchema {
        name,
        type_name: type_name.to_string(),
        type_text,
        position,
        type_precision: precision,
        type_scale: scale,
        nullable: true,
    })
}

fn read_table_schema(
    r: &mut BinaryReader<'_>,
) -> Result<Vec<DatabricksColumnSchema>, DatabricksError> {
    let mut cols = Vec::new();
    while let Some((tt, id)) = r.read_field_begin()? {
        match (id, tt) {
            (1, TType::List) => {
                let (elem, len) = r.read_list_begin()?;
                if elem == TType::Struct {
                    cols.reserve(len);
                    for idx in 0..len {
                        cols.push(read_column_desc(r, idx)?);
                    }
                } else {
                    for _ in 0..len {
                        r.skip_value(elem, 2)?;
                    }
                }
            }
            _ => r.skip_value(tt, 2)?,
        }
    }
    cols.sort_by_key(|c| c.position);
    Ok(cols)
}

fn read_arrow_batch(r: &mut BinaryReader<'_>) -> Result<ArrowBatch, DatabricksError> {
    let mut batch = Vec::new();
    let mut row_count = 0;
    while let Some((tt, id)) = r.read_field_begin()? {
        match (id, tt) {
            (1, TType::String) => batch = r.read_bytes()?,
            (2, TType::I64) => row_count = r.read_i64()?,
            _ => r.skip_value(tt, 2)?,
        }
    }
    Ok(ArrowBatch { batch, row_count })
}

fn read_result_link(r: &mut BinaryReader<'_>) -> Result<ThriftResultLink, DatabricksError> {
    let mut file_link = String::new();
    let mut expiry_time = 0;
    let mut start_row_offset = 0;
    let mut row_count = 0;
    let mut bytes_num = 0;
    let mut http_headers = None;
    while let Some((tt, id)) = r.read_field_begin()? {
        match (id, tt) {
            (1, TType::String) => file_link = r.read_string()?,
            (2, TType::I64) => expiry_time = r.read_i64()?,
            (3, TType::I64) => start_row_offset = r.read_i64()?,
            (4, TType::I64) => row_count = r.read_i64()?,
            (5, TType::I64) => bytes_num = r.read_i64()?,
            (6, TType::Map) => {
                let (k_type, v_type, len) = r.read_map_begin()?;
                let mut map = HashMap::with_capacity(len);
                for _ in 0..len {
                    if k_type == TType::String && v_type == TType::String {
                        let k = r.read_string()?;
                        let v = r.read_string()?;
                        map.insert(k, v);
                    } else {
                        r.skip_value(k_type, 3)?;
                        r.skip_value(v_type, 3)?;
                    }
                }
                if !map.is_empty() {
                    http_headers = Some(map);
                }
            }
            _ => r.skip_value(tt, 2)?,
        }
    }
    Ok(ThriftResultLink {
        file_link,
        expiry_time,
        start_row_offset,
        row_count,
        bytes_num,
        http_headers,
    })
}

fn read_typed_column<'a, T, F>(
    r: &mut BinaryReader<'a>,
    expected_elem: TType,
    mut read_elem: F,
) -> Result<(Vec<T>, Vec<u8>), DatabricksError>
where
    F: FnMut(&mut BinaryReader<'a>) -> Result<T, DatabricksError>,
{
    let mut values = Vec::new();
    let mut nulls = Vec::new();
    while let Some((tt, id)) = r.read_field_begin()? {
        match (id, tt) {
            (1, TType::List) => {
                let (elem, len) = r.read_list_begin()?;
                if elem == expected_elem {
                    values.reserve(len);
                    for _ in 0..len {
                        values.push(read_elem(r)?);
                    }
                } else {
                    for _ in 0..len {
                        r.skip_value(elem, 3)?;
                    }
                }
            }
            (2, TType::String) => nulls = r.read_bytes()?,
            _ => r.skip_value(tt, 3)?,
        }
    }
    Ok((values, nulls))
}

fn read_tcolumn(r: &mut BinaryReader<'_>) -> Result<TColumnData, DatabricksError> {
    let mut column = None;
    while let Some((tt, id)) = r.read_field_begin()? {
        match (id, tt) {
            (1, TType::Struct) => {
                let (values, nulls) = read_typed_column(r, TType::Bool, BinaryReader::read_bool)?;
                column = Some(TColumnData::Bool { values, nulls });
            }
            (2, TType::Struct) => {
                let (values, nulls) = read_typed_column(r, TType::Byte, BinaryReader::read_byte)?;
                column = Some(TColumnData::Byte { values, nulls });
            }
            (3, TType::Struct) => {
                let (values, nulls) = read_typed_column(r, TType::I16, BinaryReader::read_i16)?;
                column = Some(TColumnData::I16 { values, nulls });
            }
            (4, TType::Struct) => {
                let (values, nulls) = read_typed_column(r, TType::I32, BinaryReader::read_i32)?;
                column = Some(TColumnData::I32 { values, nulls });
            }
            (5, TType::Struct) => {
                let (values, nulls) = read_typed_column(r, TType::I64, BinaryReader::read_i64)?;
                column = Some(TColumnData::I64 { values, nulls });
            }
            (6, TType::Struct) => {
                let (values, nulls) =
                    read_typed_column(r, TType::Double, BinaryReader::read_double)?;
                column = Some(TColumnData::Double { values, nulls });
            }
            (7, TType::Struct) => {
                let (values, nulls) =
                    read_typed_column(r, TType::String, BinaryReader::read_string)?;
                column = Some(TColumnData::String { values, nulls });
            }
            (8, TType::Struct) => {
                let (values, nulls) =
                    read_typed_column(r, TType::String, BinaryReader::read_bytes)?;
                column = Some(TColumnData::Binary { values, nulls });
            }
            _ => r.skip_value(tt, 2)?,
        }
    }
    column.ok_or_else(|| DatabricksError::Codec("empty TColumn union in TRowSet".to_string()))
}

fn read_row_set(r: &mut BinaryReader<'_>) -> Result<TRowSetData, DatabricksError> {
    let mut columns = Vec::new();
    let mut arrow_batches = Vec::new();
    let mut result_links = Vec::new();
    while let Some((tt, id)) = r.read_field_begin()? {
        match (id, tt) {
            (3, TType::List) => {
                let (elem, len) = r.read_list_begin()?;
                if elem == TType::Struct {
                    columns.reserve(len);
                    for _ in 0..len {
                        columns.push(read_tcolumn(r)?);
                    }
                } else {
                    for _ in 0..len {
                        r.skip_value(elem, 2)?;
                    }
                }
            }
            (1281, TType::List) => {
                let (elem, len) = r.read_list_begin()?;
                if elem == TType::Struct {
                    arrow_batches.reserve(len);
                    for _ in 0..len {
                        arrow_batches.push(read_arrow_batch(r)?);
                    }
                } else {
                    for _ in 0..len {
                        r.skip_value(elem, 2)?;
                    }
                }
            }
            (1282, TType::List) => {
                let (elem, len) = r.read_list_begin()?;
                if elem == TType::Struct {
                    result_links.reserve(len);
                    for _ in 0..len {
                        result_links.push(read_result_link(r)?);
                    }
                } else {
                    for _ in 0..len {
                        r.skip_value(elem, 2)?;
                    }
                }
            }
            _ => r.skip_value(tt, 2)?,
        }
    }
    if !result_links.is_empty() {
        Ok(TRowSetData::ResultLinks(result_links))
    } else if !arrow_batches.is_empty() {
        Ok(TRowSetData::ArrowBatches(arrow_batches))
    } else if !columns.is_empty() {
        Ok(TRowSetData::Columns(columns))
    } else {
        Ok(TRowSetData::Empty)
    }
}

fn read_open_session_struct(r: &mut BinaryReader<'_>) -> Result<OpenSessionResp, DatabricksError> {
    let mut status = TStatus::default();
    let mut session = None;
    while let Some((tt, id)) = r.read_field_begin()? {
        match (id, tt) {
            (1, TType::Struct) => status = TStatus::read(r)?,
            (3, TType::Struct) => session = Some(TSessionHandle::read(r)?),
            _ => r.skip_value(tt, 1)?,
        }
    }
    Ok(OpenSessionResp { status, session })
}

fn read_status_only_struct(r: &mut BinaryReader<'_>) -> Result<TStatus, DatabricksError> {
    let mut status = TStatus::default();
    while let Some((tt, id)) = r.read_field_begin()? {
        match (id, tt) {
            (1, TType::Struct) => status = TStatus::read(r)?,
            _ => r.skip_value(tt, 1)?,
        }
    }
    Ok(status)
}

fn read_operation_status_struct(
    r: &mut BinaryReader<'_>,
) -> Result<OperationStatus, DatabricksError> {
    let mut status = TStatus::default();
    let mut state = None;
    let mut sql_state = None;
    let mut error_code = None;
    let mut error_message = None;
    while let Some((tt, id)) = r.read_field_begin()? {
        match (id, tt) {
            (1, TType::Struct) => status = TStatus::read(r)?,
            (2, TType::I32) => state = Some(TOperationState::from_wire(r.read_i32()?)),
            (3, TType::String) => sql_state = Some(r.read_string()?),
            (4, TType::I32) => error_code = Some(r.read_i32()?),
            (5, TType::String) => error_message = Some(r.read_string()?),
            _ => r.skip_value(tt, 1)?,
        }
    }
    Ok(OperationStatus {
        status,
        state,
        sql_state,
        error_code,
        error_message,
    })
}

fn read_result_set_metadata_struct(
    r: &mut BinaryReader<'_>,
) -> Result<ResultSetMetadata, DatabricksError> {
    let mut status = TStatus::default();
    let mut schema = Vec::new();
    let mut result_format = None;
    let mut lz4_compressed = false;
    let mut arrow_schema = None;
    while let Some((tt, id)) = r.read_field_begin()? {
        match (id, tt) {
            (1, TType::Struct) => status = TStatus::read(r)?,
            (2, TType::Struct) => schema = read_table_schema(r)?,
            (1281, TType::I32) => result_format = Some(r.read_i32()?),
            (1282, TType::Bool) => lz4_compressed = r.read_bool()?,
            (1283, TType::String) => arrow_schema = Some(r.read_bytes()?),
            _ => r.skip_value(tt, 1)?,
        }
    }
    Ok(ResultSetMetadata {
        status,
        schema,
        result_format,
        lz4_compressed,
        arrow_schema,
    })
}

fn read_fetch_results_struct(
    r: &mut BinaryReader<'_>,
) -> Result<FetchResultsPage, DatabricksError> {
    let mut status = TStatus::default();
    let mut has_more_rows = false;
    let mut rows = TRowSetData::Empty;
    while let Some((tt, id)) = r.read_field_begin()? {
        match (id, tt) {
            (1, TType::Struct) => status = TStatus::read(r)?,
            (2, TType::Bool) => has_more_rows = r.read_bool()?,
            (3, TType::Struct) => rows = read_row_set(r)?,
            _ => r.skip_value(tt, 1)?,
        }
    }
    Ok(FetchResultsPage {
        status,
        has_more_rows,
        rows,
    })
}

fn read_direct_results_struct(r: &mut BinaryReader<'_>) -> Result<DirectResults, DatabricksError> {
    let mut operation_status = None;
    let mut result_set_metadata = None;
    let mut result_set = None;
    let mut close_operation = None;
    while let Some((tt, id)) = r.read_field_begin()? {
        match (id, tt) {
            (1, TType::Struct) => operation_status = Some(read_operation_status_struct(r)?),
            (2, TType::Struct) => result_set_metadata = Some(read_result_set_metadata_struct(r)?),
            (3, TType::Struct) => result_set = Some(read_fetch_results_struct(r)?),
            (4, TType::Struct) => close_operation = Some(read_status_only_struct(r)?),
            _ => r.skip_value(tt, 1)?,
        }
    }
    Ok(DirectResults {
        operation_status,
        result_set_metadata,
        result_set,
        close_operation,
    })
}

fn read_execute_statement_struct(
    r: &mut BinaryReader<'_>,
) -> Result<ExecuteStatementResp, DatabricksError> {
    let mut status = TStatus::default();
    let mut operation = None;
    let mut direct_results = None;
    while let Some((tt, id)) = r.read_field_begin()? {
        match (id, tt) {
            (1, TType::Struct) => status = TStatus::read(r)?,
            (2, TType::Struct) => operation = Some(TOperationHandle::read(r)?),
            (1281, TType::Struct) => direct_results = Some(read_direct_results_struct(r)?),
            _ => r.skip_value(tt, 1)?,
        }
    }
    Ok(ExecuteStatementResp {
        status,
        operation,
        direct_results,
    })
}

fn decode_reply_success<T, F>(bytes: &[u8], read_success: F) -> Result<T, DatabricksError>
where
    F: FnOnce(&mut BinaryReader<'_>) -> Result<T, DatabricksError>,
{
    let mut r = BinaryReader::new(bytes);
    let (method, _seq_id) = r.read_reply_header()?;
    let mut result = None;
    let mut reader_fn = Some(read_success);
    while let Some((tt, id)) = r.read_field_begin()? {
        if id == 0 && tt == TType::Struct {
            if let Some(f) = reader_fn.take() {
                result = Some(f(&mut r)?);
            } else {
                r.skip_value(tt, 1)?;
            }
        } else {
            r.skip_value(tt, 1)?;
        }
    }
    result.ok_or_else(|| {
        DatabricksError::Codec(format!(
            "Thrift reply for `{method}` missing field 0 (success)"
        ))
    })
}

/// Decode an `OpenSession` RPC reply.
pub fn decode_open_session_resp(bytes: &[u8]) -> Result<OpenSessionResp, DatabricksError> {
    decode_reply_success(bytes, read_open_session_struct)
}

/// Decode a status-only RPC reply (`CloseSession`, `CancelOperation`, `CloseOperation`).
pub fn decode_status_only_resp(bytes: &[u8]) -> Result<TStatus, DatabricksError> {
    decode_reply_success(bytes, read_status_only_struct)
}

/// Decode an `ExecuteStatement` RPC reply, including optional `directResults` (`1281`).
pub fn decode_execute_statement_resp(
    bytes: &[u8],
) -> Result<ExecuteStatementResp, DatabricksError> {
    decode_reply_success(bytes, read_execute_statement_struct)
}

/// Decode a `GetOperationStatus` RPC reply.
pub fn decode_operation_status_resp(bytes: &[u8]) -> Result<OperationStatus, DatabricksError> {
    decode_reply_success(bytes, read_operation_status_struct)
}

/// Decode a `GetResultSetMetadata` RPC reply.
pub fn decode_result_set_metadata_resp(bytes: &[u8]) -> Result<ResultSetMetadata, DatabricksError> {
    decode_reply_success(bytes, read_result_set_metadata_struct)
}

/// Decode a `FetchResults` RPC reply.
pub fn decode_fetch_results_resp(bytes: &[u8]) -> Result<FetchResultsPage, DatabricksError> {
    decode_reply_success(bytes, read_fetch_results_struct)
}

#[inline]
fn is_null_bit_set(nulls: &[u8], row: usize) -> bool {
    nulls
        .get(row / 8)
        .is_some_and(|byte| (byte & (1u8 << (row % 8))) != 0)
}

/// Transpose columnar HiveServer2 [`TColumnData`] values into row-major [`DatabricksCellValue`] rows,
/// honoring LSB-first null bitsets (`nulls[row / 8] & (1 << (row % 8))`).
pub fn tcolumns_to_rows(
    columns: &[TColumnData],
) -> Result<Vec<Vec<DatabricksCellValue>>, DatabricksError> {
    if columns.is_empty() {
        return Ok(Vec::new());
    }
    let row_count = columns[0].len();
    for (idx, col) in columns.iter().enumerate().skip(1) {
        if col.len() != row_count {
            return Err(DatabricksError::Codec(format!(
                "columnar TRowSet length mismatch: column 0 has {row_count} row(s), column {idx} has {} row(s)",
                col.len()
            )));
        }
    }

    let mut rows = Vec::with_capacity(row_count);
    for row_idx in 0..row_count {
        let mut row = Vec::with_capacity(columns.len());
        for col in columns {
            let cell = match col {
                TColumnData::Bool { values, nulls } => {
                    if is_null_bit_set(nulls, row_idx) {
                        DatabricksCellValue::Null
                    } else {
                        DatabricksCellValue::Bool(values[row_idx])
                    }
                }
                TColumnData::Byte { values, nulls } => {
                    if is_null_bit_set(nulls, row_idx) {
                        DatabricksCellValue::Null
                    } else {
                        DatabricksCellValue::Int64(i64::from(values[row_idx]))
                    }
                }
                TColumnData::I16 { values, nulls } => {
                    if is_null_bit_set(nulls, row_idx) {
                        DatabricksCellValue::Null
                    } else {
                        DatabricksCellValue::Int64(i64::from(values[row_idx]))
                    }
                }
                TColumnData::I32 { values, nulls } => {
                    if is_null_bit_set(nulls, row_idx) {
                        DatabricksCellValue::Null
                    } else {
                        DatabricksCellValue::Int64(i64::from(values[row_idx]))
                    }
                }
                TColumnData::I64 { values, nulls } => {
                    if is_null_bit_set(nulls, row_idx) {
                        DatabricksCellValue::Null
                    } else {
                        DatabricksCellValue::Int64(values[row_idx])
                    }
                }
                TColumnData::Double { values, nulls } => {
                    if is_null_bit_set(nulls, row_idx) {
                        DatabricksCellValue::Null
                    } else {
                        DatabricksCellValue::Float64(values[row_idx])
                    }
                }
                TColumnData::String { values, nulls } => {
                    if is_null_bit_set(nulls, row_idx) {
                        DatabricksCellValue::Null
                    } else {
                        DatabricksCellValue::String(values[row_idx].clone())
                    }
                }
                TColumnData::Binary { values, nulls } => {
                    if is_null_bit_set(nulls, row_idx) {
                        DatabricksCellValue::Null
                    } else {
                        DatabricksCellValue::Bytes(values[row_idx].clone())
                    }
                }
            };
            row.push(cell);
        }
        rows.push(row);
    }

    Ok(rows)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::thrift_proto::{BinaryWriter, TMessageType};
    use crate::thrift_types::THandleIdentifier;

    fn write_ok_status(w: &mut BinaryWriter) -> Result<(), DatabricksError> {
        TStatus {
            status_code: 0,
            ..Default::default()
        }
        .write(w)
    }

    fn write_reply(
        method: &str,
        body: impl FnOnce(&mut BinaryWriter) -> Result<(), DatabricksError>,
    ) -> Vec<u8> {
        let mut w = BinaryWriter::new();
        w.write_message_begin(method, TMessageType::Reply, 1)
            .expect("message begin");
        w.write_field_begin(TType::Struct, 0);
        body(&mut w).expect("write reply body");
        w.write_field_stop();
        w.into_bytes()
    }

    fn write_table_schema_for_test(
        w: &mut BinaryWriter,
        cols: &[(&str, i32)],
    ) -> Result<(), DatabricksError> {
        w.write_field_begin(TType::List, 1);
        w.write_list_begin(TType::Struct, cols.len())?;
        for (idx, (name, type_id)) in cols.iter().enumerate() {
            w.write_field_begin(TType::String, 1);
            w.write_string(name)?;
            w.write_field_begin(TType::Struct, 2);
            w.write_field_begin(TType::List, 1);
            w.write_list_begin(TType::Struct, 1)?;
            w.write_field_begin(TType::Struct, 1);
            w.write_field_begin(TType::I32, 1);
            w.write_i32(*type_id);
            w.write_field_stop();
            w.write_field_stop();
            w.write_field_stop();
            w.write_field_begin(TType::I32, 3);
            w.write_i32((idx + 1) as i32);
            w.write_field_stop();
        }
        w.write_field_stop();
        Ok(())
    }

    #[test]
    fn decodes_execute_statement_with_and_without_direct_results() {
        let op = TOperationHandle {
            operation_id: THandleIdentifier {
                guid: vec![1, 2],
                secret: vec![3, 4],
            },
            operation_type: 0,
            has_result_set: true,
            modified_row_count: None,
        };

        let plain_bytes = write_reply("ExecuteStatement", |w| {
            w.write_field_begin(TType::Struct, 1);
            write_ok_status(w)?;
            w.write_field_begin(TType::Struct, 2);
            op.write(w)?;
            w.write_field_stop();
            Ok(())
        });
        let plain = decode_execute_statement_resp(&plain_bytes).expect("decode plain");
        assert_eq!(plain.operation, Some(op.clone()));
        assert!(plain.direct_results.is_none());

        let direct_bytes = write_reply("ExecuteStatement", |w| {
            w.write_field_begin(TType::Struct, 1);
            write_ok_status(w)?;
            w.write_field_begin(TType::Struct, 2);
            op.write(w)?;
            w.write_field_begin(TType::Struct, 1281);
            w.write_field_begin(TType::Struct, 1);
            w.write_field_begin(TType::Struct, 1);
            write_ok_status(w)?;
            w.write_field_begin(TType::I32, 2);
            w.write_i32(2);
            w.write_field_stop();
            w.write_field_begin(TType::Struct, 2);
            w.write_field_begin(TType::Struct, 1);
            write_ok_status(w)?;
            w.write_field_begin(TType::Struct, 2);
            write_table_schema_for_test(w, &[("flag", 0), ("unknown_col", 999)])?;
            w.write_field_begin(TType::Bool, 1282);
            w.write_bool(true);
            w.write_field_begin(TType::String, 1283);
            w.write_bytes(b"arrow-schema")?;
            w.write_field_stop();
            w.write_field_begin(TType::Struct, 3);
            w.write_field_begin(TType::Struct, 1);
            write_ok_status(w)?;
            w.write_field_begin(TType::Bool, 2);
            w.write_bool(false);
            w.write_field_begin(TType::Struct, 3);
            w.write_field_begin(TType::List, 1281);
            w.write_list_begin(TType::Struct, 1)?;
            w.write_field_begin(TType::String, 1);
            w.write_bytes(b"batch-bytes")?;
            w.write_field_begin(TType::I64, 2);
            w.write_i64(2);
            w.write_field_stop();
            w.write_field_stop();
            w.write_field_stop();
            w.write_field_begin(TType::Struct, 4);
            w.write_field_begin(TType::Struct, 1);
            write_ok_status(w)?;
            w.write_field_stop();
            w.write_field_stop();
            w.write_field_stop();
            Ok(())
        });

        let full = decode_execute_statement_resp(&direct_bytes).expect("decode full direct");
        let direct = full.direct_results.expect("direct_results present");
        assert_eq!(
            direct.operation_status.as_ref().and_then(|s| s.state),
            Some(TOperationState::Finished)
        );
        let meta = direct.result_set_metadata.expect("metadata");
        assert!(meta.lz4_compressed);
        assert_eq!(
            meta.arrow_schema.as_deref(),
            Some(b"arrow-schema".as_slice())
        );
        assert_eq!(meta.schema.len(), 2);
        assert_eq!(meta.schema[0].type_name, "BOOLEAN");
        assert_eq!(meta.schema[1].type_name, "STRING");
        let page = direct.result_set.expect("result_set");
        assert!(!page.has_more_rows);
        assert_eq!(
            page.rows,
            TRowSetData::ArrowBatches(vec![ArrowBatch {
                batch: b"batch-bytes".to_vec(),
                row_count: 2,
            }])
        );
        assert_eq!(direct.close_operation.map(|s| s.status_code), Some(0));
    }

    #[test]
    fn decodes_direct_results_running_and_all_row_set_variants() {
        let running_bytes = write_reply("ExecuteStatement", |w| {
            w.write_field_begin(TType::Struct, 1);
            write_ok_status(w)?;
            w.write_field_begin(TType::Struct, 1281);
            w.write_field_begin(TType::Struct, 1);
            w.write_field_begin(TType::Struct, 1);
            write_ok_status(w)?;
            w.write_field_begin(TType::I32, 2);
            w.write_i32(7);
            w.write_field_stop();
            w.write_field_stop();
            w.write_field_stop();
            Ok(())
        });
        let running = decode_execute_statement_resp(&running_bytes).expect("running");
        let direct = running.direct_results.expect("direct");
        assert_eq!(
            direct.operation_status.unwrap().state,
            Some(TOperationState::Running)
        );
        assert!(direct.result_set.is_none());

        let links_bytes = write_reply("FetchResults", |w| {
            w.write_field_begin(TType::Struct, 1);
            write_ok_status(w)?;
            w.write_field_begin(TType::Bool, 2);
            w.write_bool(true);
            w.write_field_begin(TType::Struct, 3);
            w.write_field_begin(TType::List, 1282);
            w.write_list_begin(TType::Struct, 1)?;
            w.write_field_begin(TType::String, 1);
            w.write_string("https://storage.example.com/chunk-0")?;
            w.write_field_begin(TType::I64, 2);
            w.write_i64(1_700_000_000);
            w.write_field_begin(TType::I64, 3);
            w.write_i64(0);
            w.write_field_begin(TType::I64, 4);
            w.write_i64(10);
            w.write_field_begin(TType::I64, 5);
            w.write_i64(2048);
            w.write_field_begin(TType::Map, 6);
            w.write_map_begin(TType::String, TType::String, 1)?;
            w.write_string("x-ms-version")?;
            w.write_string("2020-04-08")?;
            w.write_field_stop();
            w.write_field_stop();
            w.write_field_stop();
            Ok(())
        });
        let links_page = decode_fetch_results_resp(&links_bytes).expect("links page");
        assert!(links_page.has_more_rows);
        match links_page.rows {
            TRowSetData::ResultLinks(links) => {
                assert_eq!(links.len(), 1);
                assert_eq!(links[0].file_link, "https://storage.example.com/chunk-0");
                assert_eq!(
                    links[0]
                        .http_headers
                        .as_ref()
                        .and_then(|h| h.get("x-ms-version"))
                        .map(String::as_str),
                    Some("2020-04-08")
                );
            }
            other => panic!("expected ResultLinks, got {other:?}"),
        }

        let cols_bytes = write_reply("FetchResults", |w| {
            w.write_field_begin(TType::Struct, 1);
            write_ok_status(w)?;
            w.write_field_begin(TType::Bool, 2);
            w.write_bool(false);
            w.write_field_begin(TType::Struct, 3);
            w.write_field_begin(TType::List, 3);
            w.write_list_begin(TType::Struct, 2)?;
            w.write_field_begin(TType::Struct, 5);
            w.write_field_begin(TType::List, 1);
            w.write_list_begin(TType::I64, 2)?;
            w.write_i64(10);
            w.write_i64(0);
            w.write_field_begin(TType::String, 2);
            w.write_bytes(&[0b0000_0010])?;
            w.write_field_stop();
            w.write_field_stop();
            w.write_field_begin(TType::Struct, 7);
            w.write_field_begin(TType::List, 1);
            w.write_list_begin(TType::String, 2)?;
            w.write_string("")?;
            w.write_string("bob")?;
            w.write_field_begin(TType::String, 2);
            w.write_bytes(&[0b0000_0001])?;
            w.write_field_stop();
            w.write_field_stop();
            w.write_field_stop();
            w.write_field_stop();
            Ok(())
        });
        let cols_page = decode_fetch_results_resp(&cols_bytes).expect("cols page");
        match cols_page.rows {
            TRowSetData::Columns(cols) => {
                let rows = tcolumns_to_rows(&cols).expect("transpose");
                assert_eq!(
                    rows,
                    vec![
                        vec![DatabricksCellValue::Int64(10), DatabricksCellValue::Null],
                        vec![
                            DatabricksCellValue::Null,
                            DatabricksCellValue::String("bob".into())
                        ],
                    ]
                );
            }
            other => panic!("expected Columns, got {other:?}"),
        }

        let mismatch = tcolumns_to_rows(&[
            TColumnData::I64 {
                values: vec![1, 2],
                nulls: vec![],
            },
            TColumnData::String {
                values: vec!["only_one".into()],
                nulls: vec![],
            },
        ]);
        assert!(matches!(mismatch, Err(DatabricksError::Codec(_))));
    }

    #[test]
    fn exception_reply_returns_thrift_error() {
        let mut w = BinaryWriter::new();
        w.write_message_begin("FetchResults", TMessageType::Exception, 3)
            .unwrap();
        w.write_field_begin(TType::String, 1);
        w.write_string("internal server error").unwrap();
        w.write_field_begin(TType::I32, 2);
        w.write_i32(6);
        w.write_field_stop();
        let bytes = w.into_bytes();

        let err = decode_fetch_results_resp(&bytes).expect_err("exception must fail");
        match err {
            DatabricksError::Thrift {
                message,
                sqlstate,
                error_code,
            } => {
                assert_eq!(message, "internal server error");
                assert_eq!(sqlstate, None);
                assert_eq!(error_code, Some(6));
            }
            other => panic!("expected Thrift error, got {other:?}"),
        }
    }
}
