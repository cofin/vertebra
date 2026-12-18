use std::sync::Arc;

use arrow_array::RecordBatch;
use arrow_ipc::reader::StreamReader;
use arrow_schema::{DataType, Field, IntervalUnit, Schema, TimeUnit};
use bytes::BytesMut;
use vertebra_db::arrow_ffi::record_batch_logical_memory_size;

use crate::codecs::{
    BIT_OID, BOOL_OID, BOX_OID, BPCHAR_OID, BYTEA_OID, CID_OID, CodecContext, DATE_OID, FLOAT4_OID,
    FLOAT8_OID, INT2_OID, INT4_OID, INT8_OID, INTERVAL_OID, JSON_OID, JSONB_OID, NAME_OID,
    NUMERIC_OID, OID_OID, RECORD_OID, REGPROC_OID, TEXT_OID, TIME_OID, TIMESTAMP_OID,
    TIMESTAMPTZ_OID, UNKNOWN_OID, UUID_OID, VARBIT_OID, VARCHAR_OID, XID_OID, XML_OID,
};
use crate::errors::PostgresError;
use crate::result::{Column, VectorKind};
use crate::types::{TypeCatalog, TypeInfo, TypeKind};

use super::super::schema::{
    MAX_ARROW_NESTING_DEPTH, MAX_PGVECTOR_ARROW_DIM, POSTGRES_ARROW_VERSION,
    POSTGRES_ARROW_VERSION_KEY, POSTGRES_FIELD_BASE_OID_KEY, POSTGRES_FIELD_ENCODING_KEY,
    POSTGRES_FIELD_OID_KEY, bitstring_struct_data_type, interval_struct_data_type,
    temporal_struct_data_type,
};
use super::encoder::{BoundBatchEncoder, BoundColumnEncoder};

/// Hard per-call Arrow IPC stream byte ceiling accepted by `copy_from_arrow` and `write_arrow_ipc` (`16 MiB`).
pub const MAX_ARROW_COPY_CALL_BYTES: usize = 16 * 1024 * 1024;
/// Hard per-batch decoded Arrow array memory ceiling accepted during `COPY` import (`8 MiB`).
pub const MAX_ARROW_COPY_BATCH_BYTES: usize = 8 * 1024 * 1024;

pub(super) const UNIX_TO_PG_EPOCH_DAYS: i64 = 10_957;
pub(super) const UNIX_TO_PG_EPOCH_MICROS: i128 = 946_684_800_000_000;
pub(super) const MILLIS_PER_DAY: i64 = 86_400_000;

/// Quote a non-empty, NUL-free PostgreSQL identifier (`"..."` with `"` doubled to `""`).
pub(crate) fn quote_postgres_identifier(ident: &str) -> Result<String, PostgresError> {
    if ident.is_empty() {
        return Err(PostgresError::Data(
            "PostgreSQL identifier cannot be empty".to_string(),
        ));
    }
    if ident.as_bytes().contains(&0) {
        return Err(PostgresError::Data(
            "PostgreSQL identifier cannot contain embedded NUL byte".to_string(),
        ));
    }
    let mut out = String::with_capacity(ident.len() + 2);
    out.push('"');
    for ch in ident.chars() {
        if ch == '"' {
            out.push_str("\"\"");
        } else {
            out.push(ch);
        }
    }
    out.push('"');
    Ok(out)
}

/// Parse and validate a `COPY` target relation identifier into `(schema_name, table_name)`.
///
/// When `schema_name` is `Some(s)`, both `s` and `table_name` are validated strictly as literal
/// PostgreSQL identifiers without splitting `.` or altering `"` characters. When `schema_name` is
/// `None`, `table_name` is parsed with a strict PostgreSQL double-quote-aware `1`-or-`2`-segment
/// splitter rejecting empty segments, unclosed quotes, embedded NULs, whitespace in unquoted
/// segments, or `> 2` segments.
pub fn parse_postgres_qualified_table(
    table_name: &str,
    schema_name: Option<&str>,
) -> Result<(Option<String>, String), PostgresError> {
    if let Some(schema) = schema_name {
        if schema.is_empty() {
            return Err(PostgresError::Data(
                "PostgreSQL schema_name cannot be empty".to_string(),
            ));
        }
        if schema.as_bytes().contains(&0) {
            return Err(PostgresError::Data(
                "PostgreSQL schema_name cannot contain embedded NUL byte".to_string(),
            ));
        }
        if table_name.is_empty() {
            return Err(PostgresError::Data(
                "PostgreSQL table_name cannot be empty".to_string(),
            ));
        }
        if table_name.as_bytes().contains(&0) {
            return Err(PostgresError::Data(
                "PostgreSQL table_name cannot contain embedded NUL byte".to_string(),
            ));
        }
        return Ok((Some(schema.to_owned()), table_name.to_owned()));
    }

    if table_name.is_empty() {
        return Err(PostgresError::Data(
            "PostgreSQL table_name cannot be empty".to_string(),
        ));
    }
    if table_name.as_bytes().contains(&0) {
        return Err(PostgresError::Data(
            "PostgreSQL table_name cannot contain embedded NUL byte".to_string(),
        ));
    }

    let mut chars = table_name.chars().peekable();
    let mut segments: Vec<String> = Vec::with_capacity(2);

    loop {
        match chars.peek().copied() {
            None => {
                return Err(PostgresError::Data(format!(
                    "empty identifier segment in qualified table name {table_name:?}"
                )));
            }
            Some('.') => {
                return Err(PostgresError::Data(format!(
                    "empty identifier segment before '.' in table name {table_name:?}"
                )));
            }
            Some('"') => {
                chars.next();
                let mut seg = String::new();
                let mut closed = false;
                while let Some(ch) = chars.next() {
                    if ch == '"' {
                        if chars.peek() == Some(&'"') {
                            chars.next();
                            seg.push('"');
                        } else {
                            closed = true;
                            break;
                        }
                    } else {
                        seg.push(ch);
                    }
                }
                if !closed {
                    return Err(PostgresError::Data(format!(
                        "unclosed double quote in PostgreSQL identifier {table_name:?}"
                    )));
                }
                if seg.is_empty() {
                    return Err(PostgresError::Data(format!(
                        "empty double-quoted PostgreSQL identifier in {table_name:?}"
                    )));
                }
                segments.push(seg);
                match chars.next() {
                    None => break,
                    Some('.') => {
                        if segments.len() >= 2 {
                            return Err(PostgresError::Data(format!(
                                "qualified PostgreSQL table name {table_name:?} exceeds 2 segments"
                            )));
                        }
                    }
                    Some(extra) => {
                        return Err(PostgresError::Data(format!(
                            "unexpected character {extra:?} after quoted identifier in {table_name:?}"
                        )));
                    }
                }
            }
            Some(_) => {
                let mut seg = String::new();
                let mut hit_dot = false;
                for ch in chars.by_ref() {
                    if ch == '.' {
                        hit_dot = true;
                        break;
                    }
                    if ch == '"'
                        || ch.is_whitespace()
                        || ch.is_control()
                        || matches!(ch, ';' | '(' | ')' | ',')
                    {
                        return Err(PostgresError::Data(format!(
                            "invalid unquoted character {ch:?} in PostgreSQL identifier {table_name:?}"
                        )));
                    }
                    seg.push(ch);
                }
                if seg.is_empty() {
                    return Err(PostgresError::Data(format!(
                        "empty identifier segment in {table_name:?}"
                    )));
                }
                segments.push(seg);
                if hit_dot {
                    if segments.len() >= 2 {
                        return Err(PostgresError::Data(format!(
                            "qualified PostgreSQL table name {table_name:?} exceeds 2 segments"
                        )));
                    }
                } else {
                    break;
                }
            }
        }
    }

    match segments.len() {
        1 => Ok((None, segments.pop().expect("len == 1"))),
        2 => {
            let tbl = segments.pop().expect("len == 2");
            let sch = segments.pop().expect("len == 2");
            Ok((Some(sch), tbl))
        }
        other => Err(PostgresError::Data(format!(
            "invalid segment count {other} in PostgreSQL table name {table_name:?}"
        ))),
    }
}

/// Decode a self-contained Arrow IPC stream subject to [`MAX_ARROW_COPY_CALL_BYTES`] (`16 MiB`) and
/// per-batch [`MAX_ARROW_COPY_BATCH_BYTES`] (`8 MiB`) caps before allocating unbounded reader state.
pub fn decode_bounded_ipc_batches(
    ipc_bytes: &[u8],
) -> Result<(Arc<Schema>, Vec<RecordBatch>), PostgresError> {
    if ipc_bytes.is_empty() {
        return Err(PostgresError::Data(
            "Arrow IPC stream payload cannot be empty".to_string(),
        ));
    }
    if ipc_bytes.len() > MAX_ARROW_COPY_CALL_BYTES {
        return Err(PostgresError::Data(format!(
            "Arrow IPC payload size {} bytes exceeds MAX_ARROW_COPY_CALL_BYTES ({MAX_ARROW_COPY_CALL_BYTES})",
            ipc_bytes.len()
        )));
    }
    let mut cursor = std::io::Cursor::new(ipc_bytes);
    let (schema, batches) = {
        let mut reader = StreamReader::try_new(&mut cursor, None)
            .map_err(|e| PostgresError::Data(format!("invalid Arrow IPC stream header: {e}")))?;
        let schema = reader.schema();
        let mut batches = Vec::new();
        for item in &mut reader {
            let batch = item.map_err(|e| {
                PostgresError::Data(format!("invalid Arrow IPC RecordBatch frame: {e}"))
            })?;
            let mem = record_batch_logical_memory_size(&batch).map_err(PostgresError::Data)?;
            if mem > MAX_ARROW_COPY_BATCH_BYTES {
                return Err(PostgresError::Data(format!(
                    "Arrow RecordBatch memory size {mem} bytes exceeds MAX_ARROW_COPY_BATCH_BYTES ({MAX_ARROW_COPY_BATCH_BYTES})"
                )));
            }
            batches.push(batch);
        }
        (schema, batches)
    };
    let consumed = cursor.position() as usize;
    if consumed < ipc_bytes.len() && ipc_bytes[consumed..].iter().any(|&b| b != 0) {
        return Err(PostgresError::Data(
            "unexpected trailing bytes after Arrow IPC end-of-stream marker".to_string(),
        ));
    }
    Ok((schema, batches))
}

#[derive(Clone, Debug)]
pub(super) enum DictKeyType {
    Int8,
    Int16,
    Int32,
    Int64,
    UInt8,
    UInt16,
    UInt32,
    UInt64,
}

#[derive(Clone, Copy, Debug)]
pub(super) enum IntTargetKind {
    Int2,
    Int4,
    Int8,
    OidU32,
    Numeric,
}

#[derive(Clone, Copy, Debug)]
pub(super) enum FloatTargetKind {
    Float4,
    Float8,
}

#[derive(Clone, Copy, Debug)]
pub(super) enum StringTargetKind {
    Text,
    Json,
    NumericDecimal,
}

#[derive(Clone, Copy, Debug)]
pub(super) enum BinaryTargetKind {
    Bytea,
    Uuid,
}

#[derive(Clone, Copy, Debug)]
pub(super) enum TemporalStructTarget {
    Date,
    Timestamp,
    TimestampTz,
}

#[derive(Clone, Copy, Debug)]
pub(super) enum ListOffsetsKind {
    I32,
    I64,
    Fixed(i32),
}

#[derive(Clone, Debug)]
pub(super) enum FieldImporter {
    Null,
    Bool,
    Int8(IntTargetKind),
    Int16(IntTargetKind),
    Int32(IntTargetKind),
    Int64(IntTargetKind),
    UInt8(IntTargetKind),
    UInt16(IntTargetKind),
    UInt32(IntTargetKind),
    UInt64(IntTargetKind),
    Float16(FloatTargetKind),
    Float32(FloatTargetKind),
    Float64(FloatTargetKind),
    Utf8(StringTargetKind),
    LargeUtf8(StringTargetKind),
    Utf8View(StringTargetKind),
    Binary(BinaryTargetKind),
    LargeBinary,
    BinaryView,
    FixedSizeBinary {
        size: i32,
        target: BinaryTargetKind,
    },
    Decimal128 {
        precision: u8,
        scale: i8,
    },
    Decimal256 {
        precision: u8,
        scale: i8,
    },
    Date32,
    Date64,
    Time32Sec,
    Time32Ms,
    Time64Us,
    Time64Ns,
    Timestamp {
        unit: TimeUnit,
        is_tz: bool,
    },
    IntervalYearMonth,
    IntervalDayTime,
    IntervalMonthDayNano,
    Duration(TimeUnit),
    PgTemporalStruct(TemporalStructTarget),
    PgIntervalStruct,
    PgBitStringStruct {
        fixed_bit_typmod: Option<i32>,
    },
    PgVector {
        offsets: ListOffsetsKind,
        kind: VectorKind,
        expected_dim: Option<usize>,
    },
    PgLosslessArray {
        element_oid: u32,
        element: Box<FieldImporter>,
    },
    OrdinaryArray {
        offsets: ListOffsetsKind,
        element_oid: u32,
        element: Box<FieldImporter>,
    },
    CompositeStruct {
        type_oid: u32,
        field_names: Vec<String>,
        field_oids: Vec<u32>,
        children: Vec<FieldImporter>,
    },
    Dictionary {
        key_type: DictKeyType,
        values: Box<FieldImporter>,
    },
}

/// Validated Arrow-to-PostgreSQL binary `COPY` import plan compiled from an Arrow [`Schema`] and
/// ordered target [`Column`] metadata before issuing `COPY ... FROM STDIN (FORMAT binary)`.
#[derive(Clone, Debug)]
pub struct PostgresArrowImportPlan {
    expected_schema: Schema,
    column_oids: Vec<u32>,
    importers: Vec<FieldImporter>,
}

impl PostgresArrowImportPlan {
    /// Compile and validate a lossless or ordinary Arrow [`Schema`] against target PostgreSQL
    /// [`Column`] metadata and discovered [`TypeCatalog`] entries (`0`-row safe).
    pub fn from_schema(
        schema: &Schema,
        target_columns: &[Column],
        catalog: &TypeCatalog,
    ) -> Result<Self, PostgresError> {
        if target_columns.is_empty() {
            return Err(PostgresError::Data(
                "COPY FROM Arrow requires at least one target column".to_string(),
            ));
        }
        if i16::try_from(target_columns.len()).is_err() {
            return Err(PostgresError::Data(format!(
                "COPY FROM Arrow target column count {} exceeds i16::MAX ({})",
                target_columns.len(),
                i16::MAX
            )));
        }
        let mut seen_names = std::collections::HashSet::with_capacity(target_columns.len());
        for col in target_columns {
            if col.name.is_empty() || col.name.as_bytes().contains(&0) {
                return Err(PostgresError::Data(format!(
                    "invalid PostgreSQL COPY target column name {:?}",
                    col.name
                )));
            }
            if !seen_names.insert(col.name.as_str()) {
                return Err(PostgresError::Data(format!(
                    "duplicate target column `{}` in COPY FROM Arrow plan",
                    col.name
                )));
            }
        }
        if schema.fields().len() != target_columns.len() {
            return Err(PostgresError::Data(format!(
                "Arrow schema column count {} does not match COPY target column count {}",
                schema.fields().len(),
                target_columns.len()
            )));
        }
        if let Some(ver) = schema.metadata().get(POSTGRES_ARROW_VERSION_KEY)
            && ver != POSTGRES_ARROW_VERSION
        {
            return Err(PostgresError::Data(format!(
                "unsupported {POSTGRES_ARROW_VERSION_KEY}={ver:?} (expected {POSTGRES_ARROW_VERSION:?})"
            )));
        }

        let mut column_oids = Vec::with_capacity(target_columns.len());
        let mut importers = Vec::with_capacity(target_columns.len());
        for (arrow_field, col) in schema.fields().iter().zip(target_columns.iter()) {
            let importer = compile_field_importer(
                arrow_field.as_ref(),
                col.type_oid,
                col.type_modifier,
                catalog,
                0,
            )?;
            column_oids.push(col.type_oid);
            importers.push(importer);
        }

        Ok(Self {
            expected_schema: schema.clone(),
            column_oids,
            importers,
        })
    }

    /// Validate that `batch` matches this plan's compiled Arrow schema.
    pub(crate) fn validate_batch_schema(&self, batch: &RecordBatch) -> Result<(), PostgresError> {
        let batch_schema = batch.schema();
        if batch.num_columns() != self.expected_schema.fields().len()
            || batch_schema.fields().len() != self.expected_schema.fields().len()
        {
            return Err(PostgresError::Data(format!(
                "Arrow RecordBatch column count {} does not match plan column count {}",
                batch.num_columns(),
                self.expected_schema.fields().len()
            )));
        }
        if batch_schema.metadata() != self.expected_schema.metadata() {
            return Err(PostgresError::Data(
                "Arrow RecordBatch schema metadata changed across batches".to_string(),
            ));
        }
        for (idx, (got, exp)) in batch_schema
            .fields()
            .iter()
            .zip(self.expected_schema.fields().iter())
            .enumerate()
        {
            if got.data_type() != exp.data_type()
                || got.metadata() != exp.metadata()
                || batch.column(idx).data_type() != exp.data_type()
            {
                return Err(PostgresError::Data(format!(
                    "Arrow RecordBatch column {idx} (`{}`) schema disagrees with compiled import plan",
                    exp.name()
                )));
            }
        }
        Ok(())
    }

    /// Bind pre-downcast per-column encoders once for `batch` so row encoding avoids per-cell
    /// downcasting and intermediate `PgValue` / `String` allocations.
    pub(crate) fn bind_batch<'a>(
        &'a self,
        batch: &'a RecordBatch,
        catalog: &TypeCatalog,
    ) -> Result<BoundBatchEncoder<'a>, PostgresError> {
        self.validate_batch_schema(batch)?;
        let mut columns = Vec::with_capacity(self.importers.len());
        for (col_idx, (importer, &oid)) in self
            .importers
            .iter()
            .zip(self.column_oids.iter())
            .enumerate()
        {
            let base_oid = catalog.resolve_domain_base(oid)?;
            columns.push(BoundColumnEncoder::bind(
                importer,
                batch.column(col_idx).as_ref(),
                oid,
                base_oid,
            )?);
        }
        let col_count_i16 = i16::try_from(columns.len()).map_err(|_| {
            PostgresError::Data(format!(
                "COPY FROM Arrow column count {} exceeds i16::MAX",
                columns.len()
            ))
        })?;
        Ok(BoundBatchEncoder {
            columns,
            col_count_i16,
            num_rows: batch.num_rows(),
        })
    }

    /// Encode a single [`RecordBatch`] into PostgreSQL binary `COPY` frames via `encoder`, leaving
    /// both `out` and `encoder` untouched on any schema, cap, overflow, or `wire_text` validation error.
    pub fn encode_batch(
        &self,
        batch: &RecordBatch,
        encoder: &mut crate::copy::BinaryCopyEncoder,
        ctx: &CodecContext,
        catalog: &TypeCatalog,
        out: &mut BytesMut,
    ) -> Result<(), PostgresError> {
        let mem_bytes = record_batch_logical_memory_size(batch).map_err(PostgresError::Data)?;
        if mem_bytes > MAX_ARROW_COPY_BATCH_BYTES {
            return Err(PostgresError::Data(format!(
                "Arrow RecordBatch memory size {mem_bytes} bytes exceeds MAX_ARROW_COPY_BATCH_BYTES ({MAX_ARROW_COPY_BATCH_BYTES})"
            )));
        }
        let bound = self.bind_batch(batch, catalog)?;
        if bound.num_rows == 0 {
            return Ok(());
        }
        if encoder.is_finished() {
            return Err(PostgresError::Data(
                "cannot encode row after PGCOPY binary trailer was written".to_string(),
            ));
        }
        if bound.columns.len() != encoder.expected_columns() {
            return Err(PostgresError::Data(format!(
                "COPY column_oids length {} does not match expected column count {}",
                bound.columns.len(),
                encoder.expected_columns()
            )));
        }

        let saved_out_len = out.len();
        let saved_header_written = encoder.is_header_written();
        let max_field_bytes = encoder.max_field_bytes();
        let max_row_bytes = encoder.max_row_bytes();
        let mut field_ctx = ctx.clone();
        field_ctx.max_field_bytes = field_ctx.max_field_bytes.min(max_field_bytes);

        encoder.write_header(out);
        let reserve_hint = mem_bytes.saturating_add(
            bound
                .num_rows
                .saturating_mul(2 + bound.columns.len().saturating_mul(4)),
        );
        out.reserve(reserve_hint.min(MAX_ARROW_COPY_BATCH_BYTES * 2));

        for row_idx in 0..bound.num_rows {
            if let Err(err) = bound.encode_row_into(
                row_idx,
                max_field_bytes,
                max_row_bytes,
                &field_ctx,
                catalog,
                out,
            ) {
                out.truncate(saved_out_len);
                encoder.set_header_written(saved_header_written);
                return Err(err);
            }
        }

        Ok(())
    }
}

fn validate_import_target_oid(
    target_oid: u32,
    catalog: &TypeCatalog,
    depth: usize,
) -> Result<u32, PostgresError> {
    if depth > MAX_ARROW_NESTING_DEPTH {
        return Err(PostgresError::Data(format!(
            "Arrow COPY import nesting depth {depth} exceeds MAX_ARROW_NESTING_DEPTH ({MAX_ARROW_NESTING_DEPTH})"
        )));
    }
    if target_oid == 0 {
        return Err(PostgresError::Data(
            "COPY target column OID must be positive (>= 1)".to_string(),
        ));
    }
    let base_oid = catalog.resolve_domain_base(target_oid)?;
    if base_oid == UNKNOWN_OID {
        return Err(PostgresError::Data(
            "PostgreSQL pseudo-type `unknown` (OID 705) cannot be a binary COPY target column"
                .to_string(),
        ));
    }
    if base_oid == BOX_OID {
        return Err(PostgresError::Data(
            "PostgreSQL `box` (OID 603) is not supported for binary COPY import".to_string(),
        ));
    }
    if base_oid == RECORD_OID {
        return Err(PostgresError::Data(
            "PostgreSQL anonymous `record` (OID 2249) cannot be encoded for binary COPY import"
                .to_string(),
        ));
    }

    match catalog.type_info(base_oid) {
        Some(TypeInfo {
            name,
            kind: TypeKind::Range,
            ..
        }) => {
            return Err(PostgresError::Data(format!(
                "PostgreSQL range type `{name}` (OID {base_oid}) is not supported for binary COPY import"
            )));
        }
        Some(TypeInfo {
            name,
            kind: TypeKind::Enum,
            ..
        }) => {
            if depth > 0 {
                return Err(PostgresError::Data(format!(
                    "nested PostgreSQL enum `{name}` (OID {base_oid}) is not supported inside binary COPY containers"
                )));
            }
            return Ok(base_oid);
        }
        Some(TypeInfo {
            name,
            kind: TypeKind::Array { element_oid, .. },
            ..
        }) => {
            if !crate::codecs::supports_binary_with_catalog(base_oid, catalog) {
                return Err(PostgresError::Data(format!(
                    "PostgreSQL container type `{name}` (OID {base_oid}) contains non-binary fields unsupported by binary COPY"
                )));
            }
            let _ = validate_import_target_oid(*element_oid, catalog, depth + 1)?;
            return Ok(base_oid);
        }
        Some(TypeInfo {
            name,
            kind: TypeKind::Composite { fields },
            ..
        }) => {
            if fields.is_empty() || !crate::codecs::supports_binary_with_catalog(base_oid, catalog)
            {
                return Err(PostgresError::Data(format!(
                    "PostgreSQL container type `{name}` (OID {base_oid}) contains non-binary fields unsupported by binary COPY"
                )));
            }
            for attr in fields {
                let _ = validate_import_target_oid(attr.type_oid, catalog, depth + 1)?;
            }
            return Ok(base_oid);
        }
        Some(TypeInfo {
            kind: TypeKind::Extension { name, .. },
            ..
        }) if name == "vector" || name == "halfvec" => {
            return Ok(base_oid);
        }
        _ => {}
    }

    if !crate::codecs::supports_binary_with_catalog(base_oid, catalog) {
        return Err(PostgresError::Data(format!(
            "PostgreSQL target OID {target_oid} (base {base_oid}) does not support binary COPY import"
        )));
    }
    Ok(base_oid)
}

fn validate_arrow_timezone(tz: &str) -> Result<(), PostgresError> {
    if tz.is_empty() || tz.as_bytes().contains(&0) {
        return Err(PostgresError::Data(
            "Arrow Timestamp timezone string cannot be empty or contain NUL".to_string(),
        ));
    }
    if tz.eq_ignore_ascii_case("UTC") || tz == "Z" {
        return Ok(());
    }
    if let Some(rest) = tz.strip_prefix('+').or_else(|| tz.strip_prefix('-'))
        && parse_fixed_tz_offset(rest)
    {
        return Ok(());
    }
    if jiff::tz::TimeZone::get(tz).is_ok() {
        return Ok(());
    }
    Err(PostgresError::Data(format!(
        "unrecognized Arrow Timestamp timezone {tz:?}"
    )))
}

fn parse_fixed_tz_offset(s: &str) -> bool {
    let parts: Vec<&str> = if s.contains(':') {
        s.split(':').collect()
    } else if s.len() == 4 {
        vec![&s[..2], &s[2..]]
    } else if s.len() == 2 {
        vec![s, "00"]
    } else {
        return false;
    };
    if parts.len() != 2 && parts.len() != 3 {
        return false;
    }
    if parts.iter().any(|p| p.len() != 2) {
        return false;
    }
    let Ok(hh) = parts[0].parse::<u8>() else {
        return false;
    };
    let Ok(mm) = parts[1].parse::<u8>() else {
        return false;
    };
    let ss = if parts.len() == 3 {
        let Ok(v) = parts[2].parse::<u8>() else {
            return false;
        };
        v
    } else {
        0
    };
    hh <= 23 && mm <= 59 && ss <= 59
}

fn compile_field_importer(
    field: &Field,
    target_oid: u32,
    target_typmod: i32,
    catalog: &TypeCatalog,
    depth: usize,
) -> Result<FieldImporter, PostgresError> {
    let field_name = field.name();
    if let Some(enc) = field.metadata().get(POSTGRES_FIELD_ENCODING_KEY) {
        match enc.as_str() {
            "regproc-text" | "pg-range" | "record-text" | "unknown-text" => {
                return Err(PostgresError::Data(format!(
                    "Arrow field `{field_name}` carries text-only `{enc}` metadata incompatible with binary COPY"
                )));
            }
            _ => {}
        }
    }

    let base_target_oid = validate_import_target_oid(target_oid, catalog, depth)?;

    if let Some(enc) = field.metadata().get(POSTGRES_FIELD_ENCODING_KEY) {
        return compile_pg_tagged_importer(
            field,
            enc,
            target_oid,
            base_target_oid,
            target_typmod,
            catalog,
            depth,
        );
    }

    if let Some(raw_oid) = field.metadata().get(POSTGRES_FIELD_OID_KEY) {
        let (src_oid, src_base) = resolve_field_metadata_oids(field, raw_oid, catalog)?;
        let unk_to_text = src_base == UNKNOWN_OID
            && matches!(
                base_target_oid,
                TEXT_OID | VARCHAR_OID | BPCHAR_OID | NAME_OID | XML_OID
            );
        if src_base != base_target_oid && !unk_to_text {
            return Err(PostgresError::Data(format!(
                "Arrow field `{field_name}` metadata OID {src_oid} disagrees with COPY target OID {target_oid}"
            )));
        }
    }

    compile_ordinary_importer(
        field_name,
        field.data_type(),
        target_oid,
        base_target_oid,
        target_typmod,
        catalog,
        depth,
    )
}

fn resolve_field_metadata_oids(
    field: &Field,
    raw_oid: &str,
    catalog: &TypeCatalog,
) -> Result<(u32, u32), PostgresError> {
    let field_name = field.name();
    let src_oid = raw_oid.parse::<u32>().map_err(|_| {
        PostgresError::Data(format!(
            "invalid `{POSTGRES_FIELD_OID_KEY}`={raw_oid:?} on Arrow field `{field_name}`"
        ))
    })?;
    if src_oid == 0 {
        return Err(PostgresError::Data(format!(
            "Arrow field `{field_name}` has zero `{POSTGRES_FIELD_OID_KEY}`"
        )));
    }
    let src_base_oid = if let Some(raw_base) = field.metadata().get(POSTGRES_FIELD_BASE_OID_KEY) {
        let parsed = raw_base.parse::<u32>().map_err(|_| {
            PostgresError::Data(format!(
                "Arrow field `{field_name}` has invalid `{POSTGRES_FIELD_BASE_OID_KEY}`={raw_base:?}"
            ))
        })?;
        if parsed == 0 {
            return Err(PostgresError::Data(format!(
                "Arrow field `{field_name}` has zero `{POSTGRES_FIELD_BASE_OID_KEY}`"
            )));
        }
        catalog.resolve_domain_base(parsed)?
    } else {
        catalog.resolve_domain_base(src_oid)?
    };
    Ok((src_oid, src_base_oid))
}

fn compile_pg_tagged_importer(
    field: &Field,
    enc: &str,
    target_oid: u32,
    base_target_oid: u32,
    target_typmod: i32,
    catalog: &TypeCatalog,
    depth: usize,
) -> Result<FieldImporter, PostgresError> {
    let field_name = field.name();
    let raw_oid = field.metadata().get(POSTGRES_FIELD_OID_KEY).ok_or_else(|| {
        PostgresError::Data(format!(
            "Arrow field `{field_name}` has `{POSTGRES_FIELD_ENCODING_KEY}={enc}` without `{POSTGRES_FIELD_OID_KEY}`"
        ))
    })?;
    let (src_oid, src_base_oid) = resolve_field_metadata_oids(field, raw_oid, catalog)?;

    let unk_to_text = src_base_oid == UNKNOWN_OID
        && enc == "scalar"
        && matches!(
            base_target_oid,
            TEXT_OID | VARCHAR_OID | BPCHAR_OID | NAME_OID | XML_OID
        );
    if src_base_oid != base_target_oid && !unk_to_text {
        return Err(PostgresError::Data(format!(
            "Arrow field `{field_name}` source OID {src_oid} (base {src_base_oid}) is incompatible with COPY target OID {target_oid} (base {base_target_oid})"
        )));
    }

    let dt = field.data_type();
    match enc {
        "scalar" => match (base_target_oid, dt) {
            (BOOL_OID, DataType::Boolean) => Ok(FieldImporter::Bool),
            (INT2_OID, DataType::Int16) => Ok(FieldImporter::Int16(IntTargetKind::Int2)),
            (INT4_OID, DataType::Int32) => Ok(FieldImporter::Int32(IntTargetKind::Int4)),
            (INT8_OID, DataType::Int64) => Ok(FieldImporter::Int64(IntTargetKind::Int8)),
            (OID_OID | REGPROC_OID | XID_OID | CID_OID, DataType::UInt32) => {
                Ok(FieldImporter::UInt32(IntTargetKind::OidU32))
            }
            (FLOAT4_OID, DataType::Float32) => Ok(FieldImporter::Float32(FloatTargetKind::Float4)),
            (FLOAT8_OID, DataType::Float64) => Ok(FieldImporter::Float64(FloatTargetKind::Float8)),
            (TEXT_OID | VARCHAR_OID | BPCHAR_OID | NAME_OID | XML_OID, DataType::Utf8) => {
                Ok(FieldImporter::Utf8(StringTargetKind::Text))
            }
            (BYTEA_OID, DataType::Binary) => Ok(FieldImporter::Binary(BinaryTargetKind::Bytea)),
            (UUID_OID, DataType::FixedSizeBinary(16)) => Ok(FieldImporter::FixedSizeBinary {
                size: 16,
                target: BinaryTargetKind::Uuid,
            }),
            _ => Err(PostgresError::Data(format!(
                "Arrow field `{field_name}` DataType {dt:?} is invalid for `scalar` OID {base_target_oid}"
            ))),
        },
        "pg-enum" => {
            if depth > 0 {
                return Err(PostgresError::Data(format!(
                    "nested `pg-enum` field `{field_name}` is not supported in binary COPY"
                )));
            }
            let is_enum = matches!(
                catalog.type_info(base_target_oid),
                Some(TypeInfo {
                    kind: TypeKind::Enum,
                    ..
                })
            );
            if !is_enum || *dt != DataType::Utf8 {
                return Err(PostgresError::Data(format!(
                    "Arrow field `{field_name}` (`pg-enum`, {dt:?}) does not match enum target OID {base_target_oid}"
                )));
            }
            Ok(FieldImporter::Utf8(StringTargetKind::Text))
        }
        "json" => {
            if base_target_oid != JSON_OID || *dt != DataType::Utf8 {
                return Err(PostgresError::Data(format!(
                    "Arrow field `{field_name}` (`json`, {dt:?}) requires JSON_OID + Utf8"
                )));
            }
            Ok(FieldImporter::Utf8(StringTargetKind::Json))
        }
        "jsonb" => {
            if base_target_oid != JSONB_OID || *dt != DataType::Utf8 {
                return Err(PostgresError::Data(format!(
                    "Arrow field `{field_name}` (`jsonb`, {dt:?}) requires JSONB_OID + Utf8"
                )));
            }
            Ok(FieldImporter::Utf8(StringTargetKind::Json))
        }
        "numeric-decimal" => {
            if base_target_oid != NUMERIC_OID || *dt != DataType::Utf8 {
                return Err(PostgresError::Data(format!(
                    "Arrow field `{field_name}` (`numeric-decimal`, {dt:?}) requires NUMERIC_OID + Utf8"
                )));
            }
            Ok(FieldImporter::Utf8(StringTargetKind::NumericDecimal))
        }
        "pg-date" => {
            if base_target_oid != DATE_OID || *dt != temporal_struct_data_type(DataType::Int32) {
                return Err(PostgresError::Data(format!(
                    "Arrow field `{field_name}` (`pg-date`) has mismatched target OID or struct layout"
                )));
            }
            Ok(FieldImporter::PgTemporalStruct(TemporalStructTarget::Date))
        }
        "pg-time-micros" => {
            if base_target_oid != TIME_OID || *dt != DataType::Int64 {
                return Err(PostgresError::Data(format!(
                    "Arrow field `{field_name}` (`pg-time-micros`, {dt:?}) requires TIME_OID + Int64"
                )));
            }
            Ok(FieldImporter::Time64Us)
        }
        "pg-timestamp" => {
            if base_target_oid != TIMESTAMP_OID || *dt != temporal_struct_data_type(DataType::Int64)
            {
                return Err(PostgresError::Data(format!(
                    "Arrow field `{field_name}` (`pg-timestamp`) has mismatched target OID or struct layout"
                )));
            }
            Ok(FieldImporter::PgTemporalStruct(
                TemporalStructTarget::Timestamp,
            ))
        }
        "pg-timestamptz" => {
            if base_target_oid != TIMESTAMPTZ_OID
                || *dt != temporal_struct_data_type(DataType::Int64)
            {
                return Err(PostgresError::Data(format!(
                    "Arrow field `{field_name}` (`pg-timestamptz`) has mismatched target OID or struct layout"
                )));
            }
            Ok(FieldImporter::PgTemporalStruct(
                TemporalStructTarget::TimestampTz,
            ))
        }
        "pg-interval" => {
            if base_target_oid != INTERVAL_OID || *dt != interval_struct_data_type() {
                return Err(PostgresError::Data(format!(
                    "Arrow field `{field_name}` (`pg-interval`) has mismatched target OID or struct layout"
                )));
            }
            Ok(FieldImporter::PgIntervalStruct)
        }
        "pg-bits" => {
            if !matches!(base_target_oid, BIT_OID | VARBIT_OID)
                || *dt != bitstring_struct_data_type()
            {
                return Err(PostgresError::Data(format!(
                    "Arrow field `{field_name}` (`pg-bits`) has mismatched target OID or struct layout"
                )));
            }
            let fixed_bit_typmod =
                (base_target_oid == BIT_OID && target_typmod > 0).then_some(target_typmod);
            Ok(FieldImporter::PgBitStringStruct { fixed_bit_typmod })
        }
        "pgvector" | "pghalfvec" => {
            let (expected_ext, vec_kind) = if enc == "pgvector" {
                ("vector", VectorKind::Vector)
            } else {
                ("halfvec", VectorKind::HalfVec)
            };
            let matches_ext = matches!(
                catalog.type_info(base_target_oid),
                Some(TypeInfo {
                    kind: TypeKind::Extension { name, .. },
                    ..
                }) if name == expected_ext
            );
            if !matches_ext {
                return Err(PostgresError::Data(format!(
                    "Arrow field `{field_name}` (`{enc}`) does not match target extension OID {base_target_oid}"
                )));
            }
            compile_vector_list_importer(field_name, dt, vec_kind, target_typmod)
        }
        "pg-array" => {
            let Some(TypeInfo {
                kind: TypeKind::Array { element_oid, .. },
                ..
            }) = catalog.type_info(base_target_oid)
            else {
                return Err(PostgresError::Data(format!(
                    "Arrow field `{field_name}` (`pg-array`) targets non-array OID {base_target_oid}"
                )));
            };
            let DataType::Struct(children) = dt else {
                return Err(PostgresError::Data(format!(
                    "Arrow field `{field_name}` (`pg-array`) must be a 3-field Struct, got {dt:?}"
                )));
            };
            if children.len() != 3
                || children[0].name() != "dimensions"
                || children[1].name() != "lower_bounds"
                || children[2].name() != "values"
            {
                return Err(PostgresError::Data(format!(
                    "Arrow field `{field_name}` (`pg-array`) struct fields must be (dimensions, lower_bounds, values)"
                )));
            }
            let valid_dims = matches!(
                children[0].data_type(),
                DataType::List(f) if *f.data_type() == DataType::Int32
            );
            let valid_lbs = matches!(
                children[1].data_type(),
                DataType::List(f) if *f.data_type() == DataType::Int32
            );
            let DataType::List(val_item) = children[2].data_type() else {
                return Err(PostgresError::Data(format!(
                    "Arrow field `{field_name}` (`pg-array`) `values` field must be DataType::List"
                )));
            };
            if !valid_dims || !valid_lbs {
                return Err(PostgresError::Data(format!(
                    "Arrow field `{field_name}` (`pg-array`) dimensions/lower_bounds must be List(Int32)"
                )));
            }
            let resolved_elem_oid = catalog.resolve_domain_base(*element_oid)?;
            let elem_imp = compile_field_importer(
                val_item.as_ref(),
                *element_oid,
                target_typmod,
                catalog,
                depth + 1,
            )?;
            Ok(FieldImporter::PgLosslessArray {
                element_oid: resolved_elem_oid,
                element: Box::new(elem_imp),
            })
        }
        "pg-composite" => {
            let Some(TypeInfo {
                kind: TypeKind::Composite { fields },
                ..
            }) = catalog.type_info(base_target_oid)
            else {
                return Err(PostgresError::Data(format!(
                    "Arrow field `{field_name}` (`pg-composite`) targets non-composite OID {base_target_oid}"
                )));
            };
            if fields.is_empty() {
                return Err(PostgresError::Data(format!(
                    "Arrow field `{field_name}` targets composite OID {base_target_oid} with zero catalog attributes"
                )));
            }
            let DataType::Struct(arrow_children) = dt else {
                return Err(PostgresError::Data(format!(
                    "Arrow field `{field_name}` (`pg-composite`) requires DataType::Struct, got {dt:?}"
                )));
            };
            if arrow_children.len() != fields.len() {
                return Err(PostgresError::Data(format!(
                    "Arrow composite `{field_name}` field count {} does not match PostgreSQL composite attribute count {}",
                    arrow_children.len(),
                    fields.len()
                )));
            }
            let mut field_names = Vec::with_capacity(fields.len());
            let mut field_oids = Vec::with_capacity(fields.len());
            let mut child_importers = Vec::with_capacity(fields.len());
            for (arrow_child, pg_attr) in arrow_children.iter().zip(fields.iter()) {
                if arrow_child.name() != &pg_attr.name {
                    return Err(PostgresError::Data(format!(
                        "Arrow composite `{field_name}` attribute `{}` does not match expected `{}`",
                        arrow_child.name(),
                        pg_attr.name
                    )));
                }
                let imp = compile_field_importer(
                    arrow_child.as_ref(),
                    pg_attr.type_oid,
                    pg_attr.type_modifier,
                    catalog,
                    depth + 1,
                )?;
                field_names.push(pg_attr.name.clone());
                field_oids.push(pg_attr.type_oid);
                child_importers.push(imp);
            }
            Ok(FieldImporter::CompositeStruct {
                type_oid: base_target_oid,
                field_names,
                field_oids,
                children: child_importers,
            })
        }
        other => Err(PostgresError::Data(format!(
            "unrecognized `{POSTGRES_FIELD_ENCODING_KEY}`={other:?} on Arrow field `{field_name}`"
        ))),
    }
}

fn compile_vector_list_importer(
    field_name: &str,
    dt: &DataType,
    kind: VectorKind,
    target_typmod: i32,
) -> Result<FieldImporter, PostgresError> {
    let expected_dim = if target_typmod == -1 {
        None
    } else if (1..=MAX_PGVECTOR_ARROW_DIM).contains(&target_typmod) {
        Some(target_typmod as usize)
    } else {
        return Err(PostgresError::Data(format!(
            "invalid vector typmod {target_typmod} on column `{field_name}`"
        )));
    };
    let (offsets, item_dt) = match dt {
        DataType::List(item) => (ListOffsetsKind::I32, item.data_type()),
        DataType::LargeList(item) => (ListOffsetsKind::I64, item.data_type()),
        DataType::FixedSizeList(item, dim) => {
            if !(*dim >= 1 && *dim <= MAX_PGVECTOR_ARROW_DIM) {
                return Err(PostgresError::Data(format!(
                    "Arrow FixedSizeList dimension {dim} on `{field_name}` is outside 1..={MAX_PGVECTOR_ARROW_DIM}"
                )));
            }
            if let Some(exp) = expected_dim
                && (*dim as usize) != exp
            {
                return Err(PostgresError::Data(format!(
                    "Arrow FixedSizeList dimension {dim} on `{field_name}` does not match vector({exp})"
                )));
            }
            (ListOffsetsKind::Fixed(*dim), item.data_type())
        }
        _ => {
            return Err(PostgresError::Data(format!(
                "Arrow field `{field_name}` cannot map {dt:?} to PostgreSQL {kind:?}"
            )));
        }
    };
    if !matches!(
        item_dt,
        DataType::Float16 | DataType::Float32 | DataType::Float64
    ) {
        return Err(PostgresError::Data(format!(
            "Arrow vector field `{field_name}` requires Float16/Float32/Float64 elements, got {item_dt:?}"
        )));
    }
    Ok(FieldImporter::PgVector {
        offsets,
        kind,
        expected_dim,
    })
}

fn int_target_for_oid(base_target_oid: u32) -> Option<IntTargetKind> {
    match base_target_oid {
        INT2_OID => Some(IntTargetKind::Int2),
        INT4_OID => Some(IntTargetKind::Int4),
        INT8_OID => Some(IntTargetKind::Int8),
        OID_OID | REGPROC_OID | XID_OID | CID_OID => Some(IntTargetKind::OidU32),
        NUMERIC_OID => Some(IntTargetKind::Numeric),
        _ => None,
    }
}

fn string_target_for_oid(
    base_target_oid: u32,
    catalog: &TypeCatalog,
    depth: usize,
) -> Option<StringTargetKind> {
    match base_target_oid {
        TEXT_OID | VARCHAR_OID | BPCHAR_OID | NAME_OID | XML_OID => Some(StringTargetKind::Text),
        JSON_OID | JSONB_OID => Some(StringTargetKind::Json),
        NUMERIC_OID => Some(StringTargetKind::NumericDecimal),
        _ => match catalog.type_info(base_target_oid) {
            Some(TypeInfo {
                kind: TypeKind::Enum,
                ..
            }) if depth == 0 => Some(StringTargetKind::Text),
            _ => None,
        },
    }
}

fn float_target_for_oid(base_target_oid: u32) -> Option<FloatTargetKind> {
    match base_target_oid {
        FLOAT4_OID => Some(FloatTargetKind::Float4),
        FLOAT8_OID => Some(FloatTargetKind::Float8),
        _ => None,
    }
}

fn dict_key_type_for_dt(dt: &DataType, field_name: &str) -> Result<DictKeyType, PostgresError> {
    macro_rules! map_dict_keys {
        ($dt:expr, [ $( $v:ident ),* $(,)? ]) => {
            match $dt {
                $( DataType::$v => Ok(DictKeyType::$v), )*
                other => Err(PostgresError::Data(format!(
                    "unsupported Arrow Dictionary key DataType {other:?} on `{field_name}`"
                ))),
            }
        };
    }
    map_dict_keys!(
        dt,
        [Int8, Int16, Int32, Int64, UInt8, UInt16, UInt32, UInt64]
    )
}

macro_rules! match_ordinary_importer {
    (
        $dt:expr, $field_name:expr, $target_oid:expr, $base_target_oid:expr, $catalog:expr, $depth:expr;
        ints: [ $( $int_v:ident ),* $(,)? ];
        floats: [ $( $flt_v:ident ),* $(,)? ];
        strings: [ $( $str_v:ident ),* $(,)? ];
        rest: { $( $pat:pat $(if $guard:expr)? => $body:expr ),* $(,)? }
    ) => {
        match $dt {
            $(
                DataType::$int_v => int_target_for_oid($base_target_oid)
                    .map(FieldImporter::$int_v)
                    .ok_or_else(|| incompatible_arrow_type($field_name, $dt, $target_oid)),
            )*
            $(
                DataType::$flt_v => float_target_for_oid($base_target_oid)
                    .map(FieldImporter::$flt_v)
                    .ok_or_else(|| incompatible_arrow_type($field_name, $dt, $target_oid)),
            )*
            $(
                DataType::$str_v => string_target_for_oid($base_target_oid, $catalog, $depth)
                    .map(FieldImporter::$str_v)
                    .ok_or_else(|| incompatible_arrow_type($field_name, $dt, $target_oid)),
            )*
            $(
                $pat $(if $guard)? => $body,
            )*
        }
    };
}

fn compile_ordinary_importer(
    field_name: &str,
    dt: &DataType,
    target_oid: u32,
    base_target_oid: u32,
    target_typmod: i32,
    catalog: &TypeCatalog,
    depth: usize,
) -> Result<FieldImporter, PostgresError> {
    if depth > MAX_ARROW_NESTING_DEPTH {
        return Err(PostgresError::Data(format!(
            "Arrow schema nesting depth {depth} exceeds MAX_ARROW_NESTING_DEPTH ({MAX_ARROW_NESTING_DEPTH})"
        )));
    }

    match_ordinary_importer!(
        dt, field_name, target_oid, base_target_oid, catalog, depth;
        ints: [Int8, Int16, Int32, Int64, UInt8, UInt16, UInt32, UInt64];
        floats: [Float16, Float32, Float64];
        strings: [Utf8, LargeUtf8, Utf8View];
        rest: {
            DataType::Null => Ok(FieldImporter::Null),
            DataType::Boolean if base_target_oid == BOOL_OID => Ok(FieldImporter::Bool),
            DataType::Binary if base_target_oid == BYTEA_OID => {
                Ok(FieldImporter::Binary(BinaryTargetKind::Bytea))
            },
            DataType::LargeBinary if base_target_oid == BYTEA_OID => Ok(FieldImporter::LargeBinary),
            DataType::BinaryView if base_target_oid == BYTEA_OID => Ok(FieldImporter::BinaryView),
            DataType::FixedSizeBinary(size) => match (base_target_oid, *size) {
                (UUID_OID, 16) => Ok(FieldImporter::FixedSizeBinary {
                    size: 16,
                    target: BinaryTargetKind::Uuid,
                }),
                (BYTEA_OID, n) if n >= 0 => Ok(FieldImporter::FixedSizeBinary {
                    size: n,
                    target: BinaryTargetKind::Bytea,
                }),
                _ => Err(incompatible_arrow_type(field_name, dt, target_oid)),
            },
            DataType::Decimal128(precision, scale) if base_target_oid == NUMERIC_OID => {
                if *precision == 0 || *precision > 38 {
                    return Err(PostgresError::Data(format!(
                        "invalid Arrow Decimal128 precision {precision} on `{field_name}`"
                    )));
                }
                Ok(FieldImporter::Decimal128 {
                    precision: *precision,
                    scale: *scale,
                })
            },
            DataType::Decimal256(precision, scale) if base_target_oid == NUMERIC_OID => {
                if *precision == 0 || *precision > 76 {
                    return Err(PostgresError::Data(format!(
                        "invalid Arrow Decimal256 precision {precision} on `{field_name}`"
                    )));
                }
                Ok(FieldImporter::Decimal256 {
                    precision: *precision,
                    scale: *scale,
                })
            },
            DataType::Date32 if base_target_oid == DATE_OID => Ok(FieldImporter::Date32),
            DataType::Date64 if base_target_oid == DATE_OID => Ok(FieldImporter::Date64),
            DataType::Time32(TimeUnit::Second) if base_target_oid == TIME_OID => {
                Ok(FieldImporter::Time32Sec)
            },
            DataType::Time32(TimeUnit::Millisecond) if base_target_oid == TIME_OID => {
                Ok(FieldImporter::Time32Ms)
            },
            DataType::Time64(TimeUnit::Microsecond) if base_target_oid == TIME_OID => {
                Ok(FieldImporter::Time64Us)
            },
            DataType::Time64(TimeUnit::Nanosecond) if base_target_oid == TIME_OID => {
                Ok(FieldImporter::Time64Ns)
            },
            DataType::Timestamp(unit, tz_opt) => match (tz_opt.as_deref(), base_target_oid) {
                (Some(tz), TIMESTAMPTZ_OID) => {
                    validate_arrow_timezone(tz)?;
                    Ok(FieldImporter::Timestamp {
                        unit: *unit,
                        is_tz: true,
                    })
                }
                (Some(tz), TIMESTAMP_OID) => Err(PostgresError::Data(format!(
                    "refusing timezone-losing import of tz-aware Arrow Timestamp({unit:?}, {tz:?}) into naive `timestamp` column `{field_name}`"
                ))),
                (None, TIMESTAMP_OID) => Ok(FieldImporter::Timestamp {
                    unit: *unit,
                    is_tz: false,
                }),
                (None, TIMESTAMPTZ_OID) => Err(PostgresError::Data(format!(
                    "refusing implicit-timezone import of naive Arrow Timestamp({unit:?}, None) into `timestamptz` column `{field_name}`"
                ))),
                _ => Err(incompatible_arrow_type(field_name, dt, target_oid)),
            },
            DataType::Interval(IntervalUnit::YearMonth) if base_target_oid == INTERVAL_OID => {
                Ok(FieldImporter::IntervalYearMonth)
            },
            DataType::Interval(IntervalUnit::DayTime) if base_target_oid == INTERVAL_OID => {
                Ok(FieldImporter::IntervalDayTime)
            },
            DataType::Interval(IntervalUnit::MonthDayNano) if base_target_oid == INTERVAL_OID => {
                Ok(FieldImporter::IntervalMonthDayNano)
            },
            DataType::Duration(unit) if base_target_oid == INTERVAL_OID => {
                Ok(FieldImporter::Duration(*unit))
            },
            DataType::Dictionary(key_dt, val_dt) => {
                if matches!(val_dt.as_ref(), DataType::Dictionary(_, _)) {
                    return Err(PostgresError::Data(format!(
                        "nested Arrow Dictionary values are not supported on `{field_name}`"
                    )));
                }
                let key_type = dict_key_type_for_dt(key_dt.as_ref(), field_name)?;
                let val_imp = compile_ordinary_importer(
                    field_name,
                    val_dt.as_ref(),
                    target_oid,
                    base_target_oid,
                    target_typmod,
                    catalog,
                    depth,
                )?;
                Ok(FieldImporter::Dictionary {
                    key_type,
                    values: Box::new(val_imp),
                })
            },
            DataType::List(_) | DataType::LargeList(_) | DataType::FixedSizeList(_, _) => {
                match catalog.type_info(base_target_oid) {
                    Some(TypeInfo {
                        kind: TypeKind::Extension { name, .. },
                        ..
                    }) if name == "vector" => {
                        compile_vector_list_importer(field_name, dt, VectorKind::Vector, target_typmod)
                    }
                    Some(TypeInfo {
                        kind: TypeKind::Extension { name, .. },
                        ..
                    }) if name == "halfvec" => {
                        compile_vector_list_importer(field_name, dt, VectorKind::HalfVec, target_typmod)
                    }
                    Some(TypeInfo {
                        kind: TypeKind::Array { element_oid, .. },
                        ..
                    }) => {
                        if !crate::codecs::supports_binary_with_catalog(base_target_oid, catalog) {
                            return Err(PostgresError::Data(format!(
                                "PostgreSQL array target OID {target_oid} (base {base_target_oid}) does not support binary COPY encoding on `{field_name}`"
                            )));
                        }
                        let (offsets, item_field) = match dt {
                            DataType::List(f) => (ListOffsetsKind::I32, f.as_ref()),
                            DataType::LargeList(f) => (ListOffsetsKind::I64, f.as_ref()),
                            DataType::FixedSizeList(f, d) => {
                                if *d < 0 {
                                    return Err(PostgresError::Data(format!(
                                        "negative FixedSizeList length {d} on `{field_name}`"
                                    )));
                                }
                                (ListOffsetsKind::Fixed(*d), f.as_ref())
                            }
                            _ => unreachable!(),
                        };
                        let resolved_elem_oid = catalog.resolve_domain_base(*element_oid)?;
                        let elem_imp = compile_field_importer(
                            item_field,
                            *element_oid,
                            target_typmod,
                            catalog,
                            depth + 1,
                        )?;
                        Ok(FieldImporter::OrdinaryArray {
                            offsets,
                            element_oid: resolved_elem_oid,
                            element: Box::new(elem_imp),
                        })
                    }
                    _ => Err(incompatible_arrow_type(field_name, dt, target_oid)),
                }
            },
            DataType::Struct(arrow_children) => match catalog.type_info(base_target_oid) {
                Some(TypeInfo {
                    kind: TypeKind::Composite { fields },
                    ..
                }) if !fields.is_empty() => {
                    if !crate::codecs::supports_binary_with_catalog(base_target_oid, catalog) {
                        return Err(PostgresError::Data(format!(
                            "PostgreSQL composite target OID {target_oid} (base {base_target_oid}) does not support binary COPY encoding on `{field_name}`"
                        )));
                    }
                    if arrow_children.len() != fields.len() {
                        return Err(PostgresError::Data(format!(
                            "Arrow Struct `{field_name}` attribute count {} does not match composite attribute count {}",
                            arrow_children.len(),
                            fields.len()
                        )));
                    }
                    let mut field_names = Vec::with_capacity(fields.len());
                    let mut field_oids = Vec::with_capacity(fields.len());
                    let mut child_importers = Vec::with_capacity(fields.len());
                    for (arrow_child, pg_attr) in arrow_children.iter().zip(fields.iter()) {
                        if arrow_child.name() != &pg_attr.name {
                            return Err(PostgresError::Data(format!(
                                "Arrow Struct `{field_name}` attribute `{}` does not match expected composite attribute `{}`",
                                arrow_child.name(),
                                pg_attr.name
                            )));
                        }
                        let imp = compile_field_importer(
                            arrow_child.as_ref(),
                            pg_attr.type_oid,
                            pg_attr.type_modifier,
                            catalog,
                            depth + 1,
                        )?;
                        field_names.push(pg_attr.name.clone());
                        field_oids.push(pg_attr.type_oid);
                        child_importers.push(imp);
                    }
                    Ok(FieldImporter::CompositeStruct {
                        type_oid: base_target_oid,
                        field_names,
                        field_oids,
                        children: child_importers,
                    })
                }
                _ => Err(incompatible_arrow_type(field_name, dt, target_oid)),
            },
            _ => Err(incompatible_arrow_type(field_name, dt, target_oid)),
        }
    )
}

fn incompatible_arrow_type(field_name: &str, dt: &DataType, target_oid: u32) -> PostgresError {
    PostgresError::Data(format!(
        "Arrow field `{field_name}` with DataType {dt:?} is incompatible with PostgreSQL COPY target OID {target_oid}"
    ))
}

#[cfg(test)]
mod tests {
    use arrow_array::{
        BinaryViewArray, Decimal128Array, Decimal256Array, LargeBinaryArray, LargeListArray,
        LargeStringArray, ListArray, StringArray, StringViewArray, Time64MicrosecondArray,
        TimestampMicrosecondArray, TimestampNanosecondArray, UInt32Array,
    };
    use arrow_buffer::{NullBuffer, OffsetBuffer, ScalarBuffer, i256};
    use arrow_schema::Fields;

    use super::super::super::builder::PostgresArrowBatchBuilder;
    use super::super::super::schema::{
        DEFAULT_ARROW_BATCH_BYTES, DEFAULT_ARROW_BATCH_ROWS, PostgresArrowSchema,
    };
    use super::*;
    use crate::codecs::decode_value_with_catalog;
    use crate::codecs::numeric::decode_numeric_text;
    use crate::copy::{BinaryCopyDecoder, BinaryCopyEncoder};
    use crate::result::{Format, PgNumeric, PgValue};
    use crate::types::{
        CID_ARRAY_OID, NUMERIC_ARRAY_OID, OID_ARRAY_OID, REGPROC_ARRAY_OID, TEXT_ARRAY_OID,
        TIMESTAMPTZ_ARRAY_OID, XID_ARRAY_OID,
    };

    const DOM_SCALAR_INNER: u32 = 61_001;
    const DOM_SCALAR_OUTER: u32 = 61_002;
    const DOM_ARRAY_INNER: u32 = 61_003;
    const DOM_ARRAY_OUTER: u32 = 61_004;
    const DOM_ELEM_ARRAY: u32 = 61_005;
    const DOM_BOX: u32 = 61_006;
    const DOM_RECORD: u32 = 61_007;
    const UNKNOWN_ARRAY_OID: u32 = 61_008;

    fn col(name: &str, oid: u32, format: Format, typmod: i32) -> Column {
        Column::try_new(name, oid, format, typmod, 0, 0).unwrap()
    }

    fn test_catalog() -> TypeCatalog {
        let mut catalog = TypeCatalog::new_with_builtins();
        catalog.insert_custom_type(TypeInfo {
            oid: DOM_SCALAR_INNER,
            schema: "public".to_string(),
            name: "dom_tstz_inner".to_string(),
            kind: TypeKind::Domain {
                base_oid: TIMESTAMPTZ_OID,
            },
            delimiter: b',',
        });
        catalog.insert_custom_type(TypeInfo {
            oid: DOM_SCALAR_OUTER,
            schema: "public".to_string(),
            name: "dom_tstz_outer".to_string(),
            kind: TypeKind::Domain {
                base_oid: DOM_SCALAR_INNER,
            },
            delimiter: b',',
        });
        catalog.insert_custom_type(TypeInfo {
            oid: DOM_ARRAY_INNER,
            schema: "public".to_string(),
            name: "dom_oid_arr_inner".to_string(),
            kind: TypeKind::Domain {
                base_oid: OID_ARRAY_OID,
            },
            delimiter: b',',
        });
        catalog.insert_custom_type(TypeInfo {
            oid: DOM_ARRAY_OUTER,
            schema: "public".to_string(),
            name: "dom_oid_arr_outer".to_string(),
            kind: TypeKind::Domain {
                base_oid: DOM_ARRAY_INNER,
            },
            delimiter: b',',
        });
        catalog.insert_custom_type(TypeInfo {
            oid: DOM_ELEM_ARRAY,
            schema: "public".to_string(),
            name: "_dom_tstz_outer".to_string(),
            kind: TypeKind::Array {
                element_oid: DOM_SCALAR_OUTER,
                delimiter: b',',
            },
            delimiter: b',',
        });
        catalog.insert_custom_type(TypeInfo {
            oid: DOM_BOX,
            schema: "public".to_string(),
            name: "dom_box".to_string(),
            kind: TypeKind::Domain { base_oid: BOX_OID },
            delimiter: b';',
        });
        catalog.insert_custom_type(TypeInfo {
            oid: DOM_RECORD,
            schema: "public".to_string(),
            name: "dom_record".to_string(),
            kind: TypeKind::Domain {
                base_oid: RECORD_OID,
            },
            delimiter: b',',
        });
        catalog.insert_custom_type(TypeInfo {
            oid: UNKNOWN_ARRAY_OID,
            schema: "public".to_string(),
            name: "_unknown".to_string(),
            kind: TypeKind::Array {
                element_oid: UNKNOWN_OID,
                delimiter: b',',
            },
            delimiter: b',',
        });
        catalog
    }

    fn decode_pgcopy_rows(
        wire: &[u8],
        cols: &[Column],
        ctx: &CodecContext,
        catalog: &TypeCatalog,
    ) -> Vec<Vec<PgValue>> {
        let mut dec = BinaryCopyDecoder::new(cols.len());
        dec.push(wire).unwrap();
        let mut out = Vec::new();
        while let Some(raw_fields) = dec.next_row().unwrap() {
            let mut vals = Vec::with_capacity(cols.len());
            for (c, cell) in cols.iter().zip(raw_fields.iter()) {
                vals.push(
                    decode_value_with_catalog(
                        c.type_oid,
                        Format::Binary,
                        cell.as_deref(),
                        ctx,
                        catalog,
                    )
                    .unwrap(),
                );
            }
            out.push(vals);
        }
        assert_eq!(dec.finish().unwrap() as usize, out.len());
        out
    }

    #[test]
    fn arrow_lossless_nested_domains_u32_numeric_and_all_null_roundtrip() {
        let catalog = test_catalog();
        let ctx = CodecContext::default();
        let num_typmod = ((38 << 16) | 4) + 4;
        let columns = vec![
            col("dom_tstz", DOM_SCALAR_OUTER, Format::Binary, 6),
            col("dom_oid_arr", DOM_ARRAY_OUTER, Format::Binary, -1),
            col("dom_elem_arr", DOM_ELEM_ARRAY, Format::Binary, 6),
            col("c_oid", OID_OID, Format::Binary, -1),
            col("c_xid", XID_OID, Format::Binary, -1),
            col("c_cid", CID_OID, Format::Binary, -1),
            col("c_regproc", REGPROC_OID, Format::Binary, -1),
            col("c_xid_arr", XID_ARRAY_OID, Format::Binary, -1),
            col("c_cid_arr", CID_ARRAY_OID, Format::Binary, -1),
            col("c_regproc_arr", REGPROC_ARRAY_OID, Format::Binary, -1),
            col("c_time", TIME_OID, Format::Binary, 6),
            col("c_num", NUMERIC_OID, Format::Binary, num_typmod),
        ];

        let schema = PostgresArrowSchema::from_columns(&columns, &catalog).unwrap();
        let dom_tstz_field = schema.field_with_name("dom_tstz").unwrap();
        assert!(dom_tstz_field.is_nullable());
        assert_eq!(
            dom_tstz_field
                .metadata()
                .get(POSTGRES_FIELD_OID_KEY)
                .map(String::as_str),
            Some("61002")
        );
        assert_eq!(
            dom_tstz_field
                .metadata()
                .get(POSTGRES_FIELD_BASE_OID_KEY)
                .map(String::as_str),
            Some("1184")
        );

        let dom_arr_field = schema.field_with_name("dom_oid_arr").unwrap();
        assert!(dom_arr_field.is_nullable());
        assert_eq!(
            dom_arr_field
                .metadata()
                .get(POSTGRES_FIELD_BASE_OID_KEY)
                .map(String::as_str),
            Some("1028")
        );

        let dom_elem_arr_field = schema.field_with_name("dom_elem_arr").unwrap();
        assert!(dom_elem_arr_field.is_nullable());
        let DataType::Struct(arr_children) = dom_elem_arr_field.data_type() else {
            panic!("expected pg-array Struct");
        };
        let DataType::List(elem_item) = arr_children[2].data_type() else {
            panic!("expected List values");
        };
        assert!(elem_item.is_nullable());
        assert_eq!(
            elem_item
                .metadata()
                .get(POSTGRES_FIELD_OID_KEY)
                .map(String::as_str),
            Some("61002")
        );
        assert_eq!(
            elem_item
                .metadata()
                .get(POSTGRES_FIELD_BASE_OID_KEY)
                .map(String::as_str),
            Some("1184")
        );

        let mut all_null_builder = PostgresArrowBatchBuilder::try_new(
            &columns,
            &catalog,
            DEFAULT_ARROW_BATCH_ROWS,
            DEFAULT_ARROW_BATCH_BYTES,
        )
        .unwrap();
        let null_row = vec![PgValue::Null; columns.len()];
        all_null_builder.append_pg_row(&null_row).unwrap();
        all_null_builder.append_pg_row(&null_row).unwrap();
        let null_batch = all_null_builder.flush_batch().unwrap().unwrap();
        assert_eq!(null_batch.schema().as_ref(), schema.as_ref());

        let mut data_builder = PostgresArrowBatchBuilder::try_new(
            &columns,
            &catalog,
            DEFAULT_ARROW_BATCH_ROWS,
            DEFAULT_ARROW_BATCH_BYTES,
        )
        .unwrap();
        let data_row = vec![
            PgValue::TimestampTz(123_456_789),
            PgValue::Array {
                element_oid: OID_OID,
                dimensions: vec![2],
                lower_bounds: vec![1],
                values: vec![PgValue::Int8(i64::from(u32::MAX)), PgValue::Null],
            },
            PgValue::Array {
                element_oid: DOM_SCALAR_OUTER,
                dimensions: vec![],
                lower_bounds: vec![],
                values: vec![],
            },
            PgValue::Int8(i64::from(u32::MAX)),
            PgValue::Int8(4_000_000_000),
            PgValue::Int8(7),
            PgValue::Int8(1247),
            PgValue::Array {
                element_oid: XID_OID,
                dimensions: vec![1],
                lower_bounds: vec![1],
                values: vec![PgValue::Int8(99)],
            },
            PgValue::Array {
                element_oid: CID_OID,
                dimensions: vec![1],
                lower_bounds: vec![1],
                values: vec![PgValue::Int8(3)],
            },
            PgValue::Array {
                element_oid: REGPROC_OID,
                dimensions: vec![1],
                lower_bounds: vec![1],
                values: vec![PgValue::Int8(24)],
            },
            PgValue::Time(43_200_123_456),
            PgValue::Numeric(decode_numeric_text("9876543210.1234").unwrap()),
        ];
        data_builder.append_pg_row(&data_row).unwrap();
        let data_batch = data_builder.flush_batch().unwrap().unwrap();
        assert_eq!(data_batch.schema().as_ref(), schema.as_ref());

        let plan = PostgresArrowImportPlan::from_schema(&schema, &columns, &catalog).unwrap();
        let mut encoder = BinaryCopyEncoder::new(columns.len()).unwrap();
        let mut wire = BytesMut::new();
        plan.encode_batch(&null_batch, &mut encoder, &ctx, &catalog, &mut wire)
            .unwrap();
        plan.encode_batch(&data_batch, &mut encoder, &ctx, &catalog, &mut wire)
            .unwrap();
        encoder.finish_trailer(&mut wire).unwrap();

        let decoded = decode_pgcopy_rows(&wire, &columns, &ctx, &catalog);
        assert_eq!(decoded.len(), 3);
        assert_eq!(decoded[0], null_row);
        assert_eq!(decoded[1], null_row);
        assert_eq!(decoded[2], data_row);
    }

    #[test]
    fn arrow_ordinary_large_views_numeric_utf8_timezone_and_arrays_roundtrip() {
        let catalog = test_catalog();
        let ctx = CodecContext::default();
        let bytea_array_oid = 1001_u32;
        let target_cols = vec![
            col("num_utf8", NUMERIC_OID, Format::Binary, -1),
            col("num_large", NUMERIC_OID, Format::Binary, -1),
            col("num_view", NUMERIC_OID, Format::Binary, -1),
            col("num_d128", NUMERIC_OID, Format::Binary, -1),
            col("num_d256", NUMERIC_OID, Format::Binary, -1),
            col("num_arr_utf8", NUMERIC_ARRAY_OID, Format::Binary, -1),
            col("txt_arr_large", TEXT_ARRAY_OID, Format::Binary, -1),
            col("txt_large_list_view", TEXT_ARRAY_OID, Format::Binary, -1),
            col("bin_arr_large", bytea_array_oid, Format::Binary, -1),
            col("bin_large_list_view", bytea_array_oid, Format::Binary, -1),
            col("tstz_offset", DOM_SCALAR_OUTER, Format::Binary, -1),
            col("tstz_arr_iana", TIMESTAMPTZ_ARRAY_OID, Format::Binary, -1),
            col("time_us", TIME_OID, Format::Binary, -1),
            col("oid_arr_list", DOM_ARRAY_OUTER, Format::Binary, -1),
        ];

        let num_item = Arc::new(Field::new("item", DataType::Utf8, true));
        let large_str_item = Arc::new(Field::new("item", DataType::LargeUtf8, true));
        let str_view_item = Arc::new(Field::new("item", DataType::Utf8View, true));
        let large_bin_item = Arc::new(Field::new("item", DataType::LargeBinary, true));
        let bin_view_item = Arc::new(Field::new("item", DataType::BinaryView, true));
        let tstz_item = Arc::new(Field::new(
            "item",
            DataType::Timestamp(TimeUnit::Microsecond, Some("Europe/Berlin".into())),
            true,
        ));
        let oid_item = Arc::new(Field::new("item", DataType::UInt32, true));

        let schema = Arc::new(Schema::new(vec![
            Field::new("num_utf8", DataType::Utf8, true),
            Field::new("num_large", DataType::LargeUtf8, true),
            Field::new("num_view", DataType::Utf8View, true),
            Field::new("num_d128", DataType::Decimal128(18, 4), true),
            Field::new("num_d256", DataType::Decimal256(42, 3), true),
            Field::new("num_arr_utf8", DataType::List(Arc::clone(&num_item)), true),
            Field::new(
                "txt_arr_large",
                DataType::List(Arc::clone(&large_str_item)),
                true,
            ),
            Field::new(
                "txt_large_list_view",
                DataType::LargeList(Arc::clone(&str_view_item)),
                true,
            ),
            Field::new(
                "bin_arr_large",
                DataType::List(Arc::clone(&large_bin_item)),
                true,
            ),
            Field::new(
                "bin_large_list_view",
                DataType::LargeList(Arc::clone(&bin_view_item)),
                true,
            ),
            Field::new(
                "tstz_offset",
                DataType::Timestamp(TimeUnit::Microsecond, Some("+05:30".into())),
                true,
            ),
            Field::new(
                "tstz_arr_iana",
                DataType::List(Arc::clone(&tstz_item)),
                true,
            ),
            Field::new("time_us", DataType::Time64(TimeUnit::Microsecond), true),
            Field::new(
                "oid_arr_list",
                DataType::LargeList(Arc::clone(&oid_item)),
                true,
            ),
        ]));

        let empty_batch = RecordBatch::new_empty(Arc::clone(&schema));

        let list_offsets_3 = OffsetBuffer::new(ScalarBuffer::from(vec![0_i32, 2, 2, 2]));
        let large_offsets_3 = OffsetBuffer::new(ScalarBuffer::from(vec![0_i64, 2, 2, 2]));
        let row_nulls = Some(NullBuffer::from(vec![true, true, false]));

        let unix_us = 1_700_000_000_123_456_i64;
        let expected_pg_us = unix_us - UNIX_TO_PG_EPOCH_MICROS as i64;

        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![
                Arc::new(StringArray::from(vec![Some("123.4500"), Some("NaN"), None])),
                Arc::new(LargeStringArray::from(vec![
                    Some("-0.0001"),
                    Some("Infinity"),
                    None,
                ])),
                Arc::new(StringViewArray::from(vec![
                    Some("42"),
                    Some("-Infinity"),
                    None,
                ])),
                Arc::new(
                    Decimal128Array::from(vec![Some(123_450_i128), Some(-5_i128), None])
                        .with_precision_and_scale(18, 4)
                        .unwrap(),
                ),
                Arc::new(
                    Decimal256Array::from(vec![
                        Some(i256::from_i128(1_234_567_i128)),
                        Some(i256::from_i128(0)),
                        None,
                    ])
                    .with_precision_and_scale(42, 3)
                    .unwrap(),
                ),
                Arc::new(ListArray::new(
                    num_item,
                    list_offsets_3.clone(),
                    Arc::new(StringArray::from(vec![Some("1.25"), None])),
                    row_nulls.clone(),
                )),
                Arc::new(ListArray::new(
                    large_str_item,
                    list_offsets_3.clone(),
                    Arc::new(LargeStringArray::from(vec![Some("alpha"), None])),
                    row_nulls.clone(),
                )),
                Arc::new(LargeListArray::new(
                    str_view_item,
                    large_offsets_3.clone(),
                    Arc::new(StringViewArray::from(vec![Some("view-a"), Some("view-b")])),
                    row_nulls.clone(),
                )),
                Arc::new(ListArray::new(
                    large_bin_item,
                    list_offsets_3.clone(),
                    Arc::new(LargeBinaryArray::from(vec![
                        Some(b"\x00\x01".as_slice()),
                        None,
                    ])),
                    row_nulls.clone(),
                )),
                Arc::new(LargeListArray::new(
                    bin_view_item,
                    large_offsets_3.clone(),
                    Arc::new(BinaryViewArray::from(vec![
                        Some(b"\xaa\xbb".as_slice()),
                        Some(b"".as_slice()),
                    ])),
                    row_nulls.clone(),
                )),
                Arc::new(
                    TimestampMicrosecondArray::from(vec![Some(unix_us), None, None])
                        .with_timezone("+05:30"),
                ),
                Arc::new(ListArray::new(
                    tstz_item,
                    list_offsets_3,
                    Arc::new(
                        TimestampMicrosecondArray::from(vec![Some(unix_us), None])
                            .with_timezone("Europe/Berlin"),
                    ),
                    row_nulls.clone(),
                )),
                Arc::new(Time64MicrosecondArray::from(vec![
                    Some(65_432_100),
                    None,
                    None,
                ])),
                Arc::new(LargeListArray::new(
                    oid_item,
                    large_offsets_3,
                    Arc::new(UInt32Array::from(vec![Some(u32::MAX), Some(42)])),
                    row_nulls,
                )),
            ],
        )
        .unwrap();

        let plan = PostgresArrowImportPlan::from_schema(&schema, &target_cols, &catalog).unwrap();
        let mut encoder = BinaryCopyEncoder::new(target_cols.len()).unwrap();
        let mut wire = BytesMut::new();
        plan.encode_batch(&empty_batch, &mut encoder, &ctx, &catalog, &mut wire)
            .unwrap();
        assert!(wire.is_empty());
        plan.encode_batch(&batch, &mut encoder, &ctx, &catalog, &mut wire)
            .unwrap();
        encoder.finish_trailer(&mut wire).unwrap();

        let rows = decode_pgcopy_rows(&wire, &target_cols, &ctx, &catalog);
        assert_eq!(rows.len(), 3);
        assert_eq!(
            rows[0][0],
            PgValue::Numeric(decode_numeric_text("123.4500").unwrap())
        );
        assert_eq!(rows[1][0], PgValue::Numeric(PgNumeric::NaN));
        assert_eq!(rows[2][0], PgValue::Null);
        assert_eq!(rows[1][1], PgValue::Numeric(PgNumeric::PosInf));
        assert_eq!(rows[1][2], PgValue::Numeric(PgNumeric::NegInf));
        assert_eq!(
            rows[0][3],
            PgValue::Numeric(decode_numeric_text("12.3450").unwrap())
        );
        assert_eq!(
            rows[0][4],
            PgValue::Numeric(decode_numeric_text("1234.567").unwrap())
        );
        assert_eq!(
            rows[0][5],
            PgValue::Array {
                element_oid: NUMERIC_OID,
                dimensions: vec![2],
                lower_bounds: vec![1],
                values: vec![
                    PgValue::Numeric(decode_numeric_text("1.25").unwrap()),
                    PgValue::Null,
                ],
            }
        );
        assert_eq!(
            rows[1][5],
            PgValue::Array {
                element_oid: NUMERIC_OID,
                dimensions: vec![],
                lower_bounds: vec![],
                values: vec![],
            }
        );
        assert_eq!(rows[2][5], PgValue::Null);
        assert_eq!(
            rows[0][7],
            PgValue::Array {
                element_oid: TEXT_OID,
                dimensions: vec![2],
                lower_bounds: vec![1],
                values: vec![
                    PgValue::Text("view-a".to_string()),
                    PgValue::Text("view-b".to_string()),
                ],
            }
        );
        assert_eq!(
            rows[0][9],
            PgValue::Array {
                element_oid: BYTEA_OID,
                dimensions: vec![2],
                lower_bounds: vec![1],
                values: vec![PgValue::Bytes(vec![0xaa, 0xbb]), PgValue::Bytes(Vec::new()),],
            }
        );
        assert_eq!(rows[0][10], PgValue::TimestampTz(expected_pg_us));
        assert_eq!(
            rows[0][11],
            PgValue::Array {
                element_oid: TIMESTAMPTZ_OID,
                dimensions: vec![2],
                lower_bounds: vec![1],
                values: vec![PgValue::TimestampTz(expected_pg_us), PgValue::Null],
            }
        );
        assert_eq!(rows[0][12], PgValue::Time(65_432_100));
        assert_eq!(
            rows[0][13],
            PgValue::Array {
                element_oid: OID_OID,
                dimensions: vec![2],
                lower_bounds: vec![1],
                values: vec![PgValue::Int8(i64::from(u32::MAX)), PgValue::Int8(42)],
            }
        );
    }

    #[test]
    fn arrow_rejects_binary_record_box_domain_and_submicrosecond_truncation() {
        let catalog = test_catalog();
        for bad_oid in [RECORD_OID, BOX_OID, DOM_BOX, DOM_RECORD] {
            assert!(
                matches!(
                    validate_import_target_oid(bad_oid, &catalog, 0),
                    Err(PostgresError::Data(_))
                ),
                "OID {bad_oid} must be rejected"
            );
            assert!(
                matches!(
                    PostgresArrowSchema::from_columns(
                        &[col("bad", bad_oid, Format::Binary, -1)],
                        &catalog
                    ),
                    Err(PostgresError::Data(_))
                ),
                "binary schema for OID {bad_oid} must fail"
            );
        }
        assert!(matches!(
            validate_import_target_oid(UNKNOWN_ARRAY_OID, &catalog, 0),
            Err(PostgresError::Data(_))
        ));

        let ns_schema = Arc::new(Schema::new(vec![Field::new(
            "ts",
            DataType::Timestamp(TimeUnit::Nanosecond, Some("UTC".into())),
            true,
        )]));
        let ns_batch = RecordBatch::try_new(
            Arc::clone(&ns_schema),
            vec![Arc::new(
                TimestampNanosecondArray::from(vec![Some(1_700_000_000_000_000_123)])
                    .with_timezone("UTC"),
            )],
        )
        .unwrap();
        let plan = PostgresArrowImportPlan::from_schema(
            &ns_schema,
            &[col("ts", TIMESTAMPTZ_OID, Format::Binary, -1)],
            &catalog,
        )
        .unwrap();
        let mut enc = BinaryCopyEncoder::new(1).unwrap();
        let mut out = BytesMut::new();
        assert!(matches!(
            plan.encode_batch(
                &ns_batch,
                &mut enc,
                &CodecContext::default(),
                &catalog,
                &mut out
            ),
            Err(PostgresError::Data(_))
        ));

        let mut drift_fields = Fields::from(vec![Field::new(
            "ts",
            DataType::Timestamp(TimeUnit::Nanosecond, Some("America/New_York".into())),
            true,
        )]);
        let _ = &mut drift_fields;
        let drift_schema = Arc::new(Schema::new(drift_fields));
        let drift_batch = RecordBatch::new_empty(drift_schema);
        assert!(matches!(
            plan.encode_batch(
                &drift_batch,
                &mut enc,
                &CodecContext::default(),
                &catalog,
                &mut out
            ),
            Err(PostgresError::Data(_))
        ));
    }
}
