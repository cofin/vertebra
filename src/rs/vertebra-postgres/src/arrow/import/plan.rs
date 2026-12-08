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
            kind: TypeKind::Array { .. } | TypeKind::Composite { .. },
            ..
        }) => {
            if !crate::codecs::supports_binary_with_catalog(base_oid, catalog) {
                return Err(PostgresError::Data(format!(
                    "PostgreSQL container type `{name}` (OID {base_oid}) contains non-binary fields unsupported by binary COPY"
                )));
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
        let parsed = raw_oid.parse::<u32>().map_err(|_| {
            PostgresError::Data(format!(
                "invalid {POSTGRES_FIELD_OID_KEY}={raw_oid:?} on Arrow field `{field_name}`"
            ))
        })?;
        let src_base = catalog.resolve_domain_base(parsed).unwrap_or(parsed);
        let unk_to_text = src_base == UNKNOWN_OID
            && matches!(
                base_target_oid,
                TEXT_OID | VARCHAR_OID | BPCHAR_OID | NAME_OID | XML_OID
            );
        if src_base != base_target_oid && !unk_to_text {
            return Err(PostgresError::Data(format!(
                "Arrow field `{field_name}` metadata OID {parsed} disagrees with COPY target OID {target_oid}"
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
    let src_oid = raw_oid.parse::<u32>().map_err(|_| {
        PostgresError::Data(format!(
            "Arrow field `{field_name}` has invalid `{POSTGRES_FIELD_OID_KEY}`={raw_oid:?}"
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
        parsed
    } else {
        catalog.resolve_domain_base(src_oid).unwrap_or(src_oid)
    };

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
