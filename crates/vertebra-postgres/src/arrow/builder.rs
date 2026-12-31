use std::borrow::Cow;
use std::sync::Arc;

use arrow_array::builder::{
    BinaryBuilder, BooleanBuilder, FixedSizeBinaryBuilder, Float32Builder, Float64Builder,
    Int8Builder, Int16Builder, Int32Builder, Int64Builder, NullBufferBuilder, StringBuilder,
    UInt32Builder,
};
use arrow_array::{ArrayRef, FixedSizeListArray, ListArray, RecordBatch, StructArray};
use arrow_buffer::OffsetBuffer;
use arrow_schema::{DataType, Field, FieldRef, Fields, Schema};

use crate::codecs::array::MAX_ARRAY_DIMS;
use crate::codecs::temporal::{
    validate_date_days, validate_interval_parts, validate_time_micros, validate_timestamp_micros,
};
use crate::codecs::{
    BIT_OID, BYTEA_OID, CodecContext, JSONB_OID, VARBIT_OID, decode_value_with_catalog,
};
use crate::errors::PostgresError;
use crate::result::{
    Column, Format, PG_DATE_NEG_INF, PG_DATE_POS_INF, PG_TS_NEG_INF, PG_TS_POS_INF, PgValue,
    TemporalKind, VectorKind,
};
use crate::types::TypeCatalog;

use super::schema::{
    MAX_ARROW_NESTING_DEPTH, MAX_PGVECTOR_ARROW_DIM, POSTGRES_FIELD_ENCODING_KEY,
    PostgresArrowSchema,
};

const MAX_I32_OFFSET_BYTES: usize = i32::MAX as usize;
const INITIAL_BUILDER_CAPACITY_CAP: usize = 1024;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum WireCapKind {
    ExactWireLen,
    BinaryJsonb,
    TextBytea,
    BinaryBitString,
    TextBitString,
    PostDecode,
}

#[derive(Clone, Debug)]
struct ColumnWireMeta {
    type_oid: u32,
    format: Format,
    wire_cap: WireCapKind,
}

impl ColumnWireMeta {
    fn from_column_and_field(base_oid: u32, col: &Column, field: &Field) -> Self {
        let enc = field
            .metadata()
            .get(POSTGRES_FIELD_ENCODING_KEY)
            .map(String::as_str)
            .unwrap_or("");
        let wire_cap = match (field.data_type(), base_oid, col.format, enc) {
            (_, JSONB_OID, Format::Binary, _) => WireCapKind::BinaryJsonb,
            (_, BYTEA_OID, Format::Binary, _) => WireCapKind::ExactWireLen,
            (_, BYTEA_OID, Format::Text, _) => WireCapKind::TextBytea,
            (_, BIT_OID | VARBIT_OID, Format::Binary, _) => WireCapKind::BinaryBitString,
            (_, BIT_OID | VARBIT_OID, Format::Text, _) => WireCapKind::TextBitString,
            (DataType::Utf8, _, _, enc) if enc != "numeric-decimal" => WireCapKind::ExactWireLen,
            _ => WireCapKind::PostDecode,
        };
        Self {
            type_oid: col.type_oid,
            format: col.format,
            wire_cap,
        }
    }
}

fn checked_i32_offset_sum(base: usize, add: usize, label: &str) -> Result<usize, PostgresError> {
    match base.checked_add(add) {
        Some(sum) if sum <= MAX_I32_OFFSET_BYTES => Ok(sum),
        _ => Err(PostgresError::Data(format!(
            "{label} buffer exceeds 32-bit Arrow i32 offset ceiling ({MAX_I32_OFFSET_BYTES} bytes)"
        ))),
    }
}

struct TemporalMetaBuilders {
    fields: Fields,
    nulls: NullBufferBuilder,
    kind: Int8Builder,
    wire_text: StringBuilder,
    date_style: StringBuilder,
    time_zone: StringBuilder,
    wt_bytes: usize,
    ds_bytes: usize,
    tz_bytes: usize,
}

impl TemporalMetaBuilders {
    fn with_capacity(fields: Fields, row_cap: usize) -> Self {
        Self {
            fields,
            nulls: NullBufferBuilder::new(row_cap),
            kind: Int8Builder::with_capacity(row_cap),
            wire_text: StringBuilder::with_capacity(row_cap, 0),
            date_style: StringBuilder::with_capacity(row_cap, 0),
            time_zone: StringBuilder::with_capacity(row_cap, 0),
            wt_bytes: 0,
            ds_bytes: 0,
            tz_bytes: 0,
        }
    }

    fn prepare_wire_text<T>(
        base_overhead: usize,
        wire_text: &str,
        date_style: &str,
        time_zone: &str,
        max_bytes: usize,
        labels: (&'static str, &'static str, &'static str),
    ) -> Result<(PreparedTemporalValue<T>, usize), PostgresError> {
        let bytes = base_overhead
            .saturating_add(wire_text.len())
            .saturating_add(date_style.len())
            .saturating_add(time_zone.len());
        if bytes > max_bytes {
            return Err(PostgresError::Data(format!(
                "{} value of {bytes} bytes exceeds Arrow batch max_bytes ({max_bytes})",
                labels.0
            )));
        }
        checked_i32_offset_sum(0, wire_text.len(), labels.0)?;
        checked_i32_offset_sum(0, date_style.len(), labels.1)?;
        checked_i32_offset_sum(0, time_zone.len(), labels.2)?;
        Ok((
            PreparedTemporalValue::WireText {
                wire_text: wire_text.to_owned(),
                date_style: date_style.to_owned(),
                time_zone: time_zone.to_owned(),
            },
            bytes,
        ))
    }

    fn validate_wire_text_offsets<'a, T: 'a>(
        &self,
        temporals: impl Iterator<Item = &'a PreparedTemporalValue<T>>,
        reset_current: bool,
        labels: (&'static str, &'static str, &'static str),
    ) -> Result<(), PostgresError> {
        let mut wt = if reset_current { 0 } else { self.wt_bytes };
        let mut ds = if reset_current { 0 } else { self.ds_bytes };
        let mut tz = if reset_current { 0 } else { self.tz_bytes };
        for tv in temporals {
            if let PreparedTemporalValue::WireText {
                wire_text,
                date_style,
                time_zone,
            } = tv
            {
                wt = checked_i32_offset_sum(wt, wire_text.len(), labels.0)?;
                ds = checked_i32_offset_sum(ds, date_style.len(), labels.1)?;
                tz = checked_i32_offset_sum(tz, time_zone.len(), labels.2)?;
            }
        }
        Ok(())
    }

    fn append_null(&mut self) {
        self.nulls.append_null();
        self.kind.append_null();
        self.wire_text.append_null();
        self.date_style.append_null();
        self.time_zone.append_null();
    }

    fn append_epoch(&mut self, kind: i8) {
        self.nulls.append_non_null();
        self.kind.append_value(kind);
        self.wire_text.append_null();
        self.date_style.append_null();
        self.time_zone.append_null();
    }

    fn append_wire_text(&mut self, wt: &str, ds: &str, tz: &str) {
        self.nulls.append_non_null();
        self.kind.append_value(2);
        self.wt_bytes += wt.len();
        self.ds_bytes += ds.len();
        self.tz_bytes += tz.len();
        self.wire_text.append_value(wt);
        self.date_style.append_value(ds);
        self.time_zone.append_value(tz);
    }

    fn finish_struct(
        &mut self,
        value_array: ArrayRef,
        row_count: usize,
        label: &str,
    ) -> Result<ArrayRef, PostgresError> {
        self.wt_bytes = 0;
        self.ds_bytes = 0;
        self.tz_bytes = 0;
        let children: Vec<ArrayRef> = vec![
            Arc::new(self.kind.finish()),
            value_array,
            Arc::new(self.wire_text.finish()),
            Arc::new(self.date_style.finish()),
            Arc::new(self.time_zone.finish()),
        ];
        let arr = StructArray::try_new_with_length(
            self.fields.clone(),
            children,
            self.nulls.finish(),
            row_count,
        )
        .map_err(|e| PostgresError::Data(format!("failed to build {label} StructArray: {e}")))?;
        Ok(Arc::new(arr))
    }
}

enum PreparedTemporalValue<T> {
    Null,
    Epoch {
        kind: i8,
        value: T,
    },
    WireText {
        wire_text: String,
        date_style: String,
        time_zone: String,
    },
}

enum PreparedArrowCell {
    Null,
    Bool(bool),
    Int16(i16),
    Int32(i32),
    Int64(i64),
    UInt32(u32),
    Float32(f32),
    Float64(f64),
    Utf8(String),
    Binary(Vec<u8>),
    Uuid([u8; 16]),
    Date(PreparedTemporalValue<i32>),
    Timestamp(PreparedTemporalValue<i64>),
    Interval {
        months: i32,
        days: i32,
        microseconds: i64,
    },
    BitString {
        data: Vec<u8>,
        bit_length: i32,
    },
    Vector(Vec<f32>),
    Array {
        dimensions: Vec<i32>,
        lower_bounds: Vec<i32>,
        values: Vec<PreparedArrowCell>,
    },
    Composite(Vec<PreparedArrowCell>),
}

enum ArrowColumnBuilder {
    Boolean(BooleanBuilder),
    Int16(Int16Builder),
    Int32(Int32Builder),
    Int64 {
        builder: Int64Builder,
        is_pg_time: bool,
    },
    UInt32(UInt32Builder),
    Float32(Float32Builder),
    Float64(Float64Builder),
    Utf8 {
        builder: StringBuilder,
        encoding: String,
        offset_bytes: usize,
    },
    Binary {
        builder: BinaryBuilder,
        offset_bytes: usize,
    },
    Uuid {
        builder: FixedSizeBinaryBuilder,
        row_cap: usize,
    },
    Date {
        meta: TemporalMetaBuilders,
        value: Int32Builder,
    },
    Timestamp {
        meta: TemporalMetaBuilders,
        expected_kind: TemporalKind,
        value: Int64Builder,
    },
    Interval {
        fields: Fields,
        nulls: NullBufferBuilder,
        months: Int32Builder,
        days: Int32Builder,
        microseconds: Int64Builder,
    },
    BitString {
        fields: Fields,
        nulls: NullBufferBuilder,
        bytes: BinaryBuilder,
        bytes_offset: usize,
        bit_length: Int32Builder,
    },
    VectorFixed {
        item_field: FieldRef,
        dim: i32,
        expected_kind: VectorKind,
        nulls: NullBufferBuilder,
        values: Float32Builder,
    },
    VectorDynamic {
        item_field: FieldRef,
        expected_kind: VectorKind,
        nulls: NullBufferBuilder,
        offsets: Vec<i32>,
        values: Float32Builder,
        elem_count: usize,
    },
    PgArray {
        fields: Fields,
        dim_item_field: FieldRef,
        lb_item_field: FieldRef,
        val_item_field: FieldRef,
        nulls: NullBufferBuilder,
        dim_nulls: NullBufferBuilder,
        dim_offsets: Vec<i32>,
        dim_values: Int32Builder,
        dim_count: usize,
        lb_nulls: NullBufferBuilder,
        lb_offsets: Vec<i32>,
        lb_values: Int32Builder,
        lb_count: usize,
        val_nulls: NullBufferBuilder,
        val_offsets: Vec<i32>,
        val_builder: Box<ArrowColumnBuilder>,
        val_count: usize,
    },
    Composite {
        fields: Fields,
        nulls: NullBufferBuilder,
        children: Vec<ArrowColumnBuilder>,
    },
}

fn validate_bitstring_payload(
    data: &[u8],
    bit_length: i32,
    max_bytes: usize,
) -> Result<usize, PostgresError> {
    if bit_length < 0 {
        return Err(PostgresError::Data(format!(
            "PostgreSQL bit/varbit bit_length must be >= 0, got {bit_length}"
        )));
    }
    let bit_len = bit_length as usize;
    let expected_bytes = bit_len.div_ceil(8);
    if data.len() != expected_bytes {
        return Err(PostgresError::Data(format!(
            "PostgreSQL bit/varbit byte length {} does not match bit_length {bit_length} (expected {expected_bytes})",
            data.len()
        )));
    }
    let rem = bit_len % 8;
    if rem != 0
        && let Some(&last) = data.last()
        && (last & ((1u8 << (8 - rem)) - 1)) != 0
    {
        return Err(PostgresError::Data(format!(
            "PostgreSQL bit/varbit has nonzero unused low-order padding bits in 0x{last:02x} for bit_length {bit_length}"
        )));
    }
    if data.len() > MAX_I32_OFFSET_BYTES {
        return Err(PostgresError::Data(format!(
            "bitstring bytes exceed 32-bit Arrow i32 offset ceiling ({MAX_I32_OFFSET_BYTES} bytes)"
        )));
    }
    let cell_bytes = data.len().saturating_add(4);
    if cell_bytes > max_bytes {
        return Err(PostgresError::Data(format!(
            "bit/varbit value of {cell_bytes} bytes exceeds Arrow batch max_bytes ({max_bytes})"
        )));
    }
    Ok(cell_bytes)
}

fn validate_vector_payload(
    values: &[f32],
    kind: VectorKind,
    expected_kind: VectorKind,
    fixed_dim: Option<i32>,
    max_bytes: usize,
) -> Result<(Vec<f32>, usize), PostgresError> {
    let type_label = match expected_kind {
        VectorKind::Vector => "vector",
        VectorKind::HalfVec => "halfvec",
    };
    if kind != expected_kind {
        return Err(PostgresError::Data(format!(
            "PgValue::Vector kind {kind:?} does not match Arrow `{type_label}` column ({expected_kind:?})"
        )));
    }
    let max_dim = MAX_PGVECTOR_ARROW_DIM as usize;
    if !(1..=max_dim).contains(&values.len()) {
        return Err(PostgresError::Data(format!(
            "{type_label} dimension {} outside valid range 1..={max_dim}",
            values.len()
        )));
    }
    if let Some(dim) = fixed_dim
        && values.len() != dim as usize
    {
        return Err(PostgresError::Data(format!(
            "{type_label}({dim}) column rejected vector of mismatched dimension {}",
            values.len()
        )));
    }
    let cell_bytes = values
        .len()
        .checked_mul(4)
        .ok_or_else(|| PostgresError::Data(format!("{type_label} byte length overflow")))?;
    if cell_bytes > max_bytes {
        return Err(PostgresError::Data(format!(
            "{type_label} value of {cell_bytes} bytes exceeds Arrow batch max_bytes ({max_bytes})"
        )));
    }

    let mut normalized = Vec::with_capacity(values.len());
    for (idx, &v) in values.iter().enumerate() {
        if !v.is_finite() {
            return Err(PostgresError::Data(format!(
                "{type_label} element [{idx}] must be finite (got {v})"
            )));
        }
        match expected_kind {
            VectorKind::Vector => normalized.push(v),
            VectorKind::HalfVec => {
                let h = half::f16::from_f32(v);
                if !h.is_finite() {
                    return Err(PostgresError::Data(format!(
                        "halfvec element [{idx}] value {v} overflows finite IEEE 754 binary16"
                    )));
                }
                normalized.push(h.to_f32());
            }
        }
    }
    Ok((normalized, cell_bytes))
}

fn init_list_offsets(row_cap: usize) -> Vec<i32> {
    let mut offsets = Vec::with_capacity(row_cap.saturating_add(1));
    offsets.push(0);
    offsets
}

fn vector_kind_from_encoding(enc: &str) -> VectorKind {
    if enc == "pghalfvec" {
        VectorKind::HalfVec
    } else {
        VectorKind::Vector
    }
}

fn extract_list_item_field(
    field: &Field,
    parent_name: &str,
    expected: &str,
) -> Result<FieldRef, PostgresError> {
    match field.data_type() {
        DataType::List(item_field) => Ok(Arc::clone(item_field)),
        _ => Err(PostgresError::Data(format!(
            "pg-array `{parent_name}` {expected}"
        ))),
    }
}

fn check_single_cell_cap(
    bytes: usize,
    max_bytes: usize,
    label: &str,
) -> Result<usize, PostgresError> {
    if bytes > max_bytes {
        Err(PostgresError::Data(format!(
            "{label} value of {bytes} bytes exceeds Arrow batch max_bytes ({max_bytes})"
        )))
    } else {
        Ok(bytes)
    }
}

fn accumulate_child_bytes(
    total: usize,
    child_bytes: usize,
    max_bytes: usize,
    label: &str,
) -> Result<usize, PostgresError> {
    let next = total
        .checked_add(child_bytes)
        .ok_or_else(|| PostgresError::Data(format!("{label} aggregate byte count overflow")))?;
    check_single_cell_cap(next, max_bytes, label)?;
    Ok(next)
}

fn prepare_temporal_epoch<T: Copy + PartialEq>(
    val: T,
    neg_inf: T,
    pos_inf: T,
    zero: T,
) -> PreparedTemporalValue<T> {
    let (kind, value) = if val == neg_inf {
        (-1i8, zero)
    } else if val == pos_inf {
        (1i8, zero)
    } else {
        (0i8, val)
    };
    PreparedTemporalValue::Epoch { kind, value }
}

fn prepare_vector_cell(
    val: &PgValue,
    expected_kind: VectorKind,
    fixed_dim: Option<i32>,
    max_bytes: usize,
    mode_label: &str,
) -> Result<(PreparedArrowCell, usize), PostgresError> {
    match val {
        PgValue::Vector { values, kind } => {
            let (normalized, bytes) =
                validate_vector_payload(values, *kind, expected_kind, fixed_dim, max_bytes)?;
            Ok((PreparedArrowCell::Vector(normalized), bytes))
        }
        other => Err(PostgresError::Data(format!(
            "expected PgValue::Vector for {mode_label} pgvector/halfvec column, got {}",
            pg_value_tag(other)
        ))),
    }
}

fn push_null_list(nulls: &mut NullBufferBuilder, offsets: &mut Vec<i32>, count: usize) {
    nulls.append_null();
    offsets.push(count as i32);
}

fn push_i32_list_slice(
    nulls: &mut NullBufferBuilder,
    offsets: &mut Vec<i32>,
    values: &mut Int32Builder,
    count: &mut usize,
    slice: &[i32],
) {
    nulls.append_non_null();
    *count += slice.len();
    offsets.push(*count as i32);
    values.append_slice(slice);
}

fn finish_struct_array(
    fields: &Fields,
    children: Vec<ArrayRef>,
    nulls: &mut NullBufferBuilder,
    row_count: usize,
    label: &str,
) -> Result<ArrayRef, PostgresError> {
    let arr = StructArray::try_new_with_length(fields.clone(), children, nulls.finish(), row_count)
        .map_err(|e| PostgresError::Data(format!("failed to build {label}: {e}")))?;
    Ok(Arc::new(arr))
}

fn finish_list_array(
    item_field: &FieldRef,
    offsets: &mut Vec<i32>,
    values: ArrayRef,
    nulls: &mut NullBufferBuilder,
    label: &str,
) -> Result<ArrayRef, PostgresError> {
    let arr = ListArray::try_new(
        Arc::clone(item_field),
        OffsetBuffer::new(std::mem::replace(offsets, vec![0]).into()),
        values,
        nulls.finish(),
    )
    .map_err(|e| PostgresError::Data(format!("failed to build {label}: {e}")))?;
    Ok(Arc::new(arr))
}

macro_rules! match_simple_from_field {
    (
        $dt:expr, $enc:expr, $row_cap:expr;
        simple: [ $( $arrow_dt:path => $variant:ident ($builder:ty) ),* $(,)? ];
        rest: { $( $pat:pat => $body:expr ),* $(,)? }
    ) => {
        match ($dt, $enc) {
            $(
                ($arrow_dt, _) => Ok(ArrowColumnBuilder::$variant(<$builder>::with_capacity($row_cap))),
            )*
            $(
                $pat => $body,
            )*
        }
    };
}

macro_rules! match_prepare_cell {
    (
        $self_:expr, $val:expr, $max_bytes:expr;
        scalars: [ $( $b_pat:pat => ($pg_pat:path, $cell_ctor:path, $size:expr, $label:expr, $expected:expr) ),* $(,)? ];
        rest: { $( $pat:pat => $body:expr ),* $(,)? }
    ) => {
        match $self_ {
            $(
                $b_pat => match $val {
                    $pg_pat(v) => Ok(($cell_ctor(*v), check_single_cell_cap($size, $max_bytes, $label)?)),
                    other => Err(PostgresError::Data(format!(
                        "expected {}, got {}",
                        $expected,
                        pg_value_tag(other)
                    ))),
                },
            )*
            $(
                $pat => $body,
            )*
        }
    };
}

macro_rules! validate_offset_cells {
    ($cells:expr, $base:expr, $reset:expr, $pat:pat => $len:expr, $label:expr) => {{
        let mut cur = if $reset { 0 } else { *$base };
        for c in $cells {
            if let $pat = c {
                cur = checked_i32_offset_sum(cur, $len, $label)?;
            }
        }
        Ok(())
    }};
}

macro_rules! append_temporal_cell {
    ($meta:expr, $value:expr, $cell:expr, $variant:path, $label:expr) => {{
        let tv = match $cell {
            PreparedArrowCell::Null => PreparedTemporalValue::Null,
            $variant(t) => t,
            _ => unreachable!(concat!("prepared cell matches ", $label, " builder")),
        };
        match tv {
            PreparedTemporalValue::Null => {
                $meta.append_null();
                $value.append_null();
            }
            PreparedTemporalValue::Epoch {
                kind: k,
                value: raw,
            } => {
                $meta.append_epoch(k);
                $value.append_value(raw);
            }
            PreparedTemporalValue::WireText {
                wire_text: wt,
                date_style: ds,
                time_zone: tz,
            } => {
                $value.append_null();
                $meta.append_wire_text(&wt, &ds, &tz);
            }
        }
    }};
}

macro_rules! match_append_prepared {
    (
        $builder:expr, $cell:expr;
        primitives: [ $( $b_var:ident => $c_var:ident ),* $(,)? ];
        rest: { $( $pat:pat => $body:expr ),* $(,)? }
    ) => {
        match ($builder, $cell) {
            $(
                (ArrowColumnBuilder::$b_var(b), PreparedArrowCell::Null) => b.append_null(),
                (ArrowColumnBuilder::$b_var(b), PreparedArrowCell::$c_var(v)) => b.append_value(v),
            )*
            $(
                $pat => $body,
            )*
        }
    };
}

macro_rules! match_finish_array {
    (
        $builder:expr;
        simple: [ $( $s_var:ident ),* $(,)? ];
        rest: { $( $pat:pat => $body:expr ),* $(,)? }
    ) => {
        match $builder {
            $(
                ArrowColumnBuilder::$s_var(b) => Ok(Arc::new(b.finish())),
            )*
            $(
                $pat => $body,
            )*
        }
    };
}

impl ArrowColumnBuilder {
    fn from_field(field: &Field, row_cap: usize, depth: usize) -> Result<Self, PostgresError> {
        if depth > MAX_ARROW_NESTING_DEPTH {
            return Err(PostgresError::Data(format!(
                "PostgreSQL Arrow builder nesting depth {depth} exceeds maximum {MAX_ARROW_NESTING_DEPTH}"
            )));
        }
        let encoding = field
            .metadata()
            .get(POSTGRES_FIELD_ENCODING_KEY)
            .cloned()
            .unwrap_or_default();

        match_simple_from_field!(
            field.data_type(), encoding.as_str(), row_cap;
            simple: [
                DataType::Boolean => Boolean(BooleanBuilder),
                DataType::Int16 => Int16(Int16Builder),
                DataType::Int32 => Int32(Int32Builder),
                DataType::UInt32 => UInt32(UInt32Builder),
                DataType::Float32 => Float32(Float32Builder),
                DataType::Float64 => Float64(Float64Builder),
            ];
            rest: {
                (DataType::Int64, enc) => Ok(Self::Int64 {
                    builder: Int64Builder::with_capacity(row_cap),
                    is_pg_time: enc == "pg-time-micros",
                }),
                (DataType::Utf8, _) => Ok(Self::Utf8 {
                    builder: StringBuilder::with_capacity(row_cap, row_cap.saturating_mul(16)),
                    encoding,
                    offset_bytes: 0,
                }),
                (DataType::Binary, _) => Ok(Self::Binary {
                    builder: BinaryBuilder::with_capacity(row_cap, row_cap.saturating_mul(16)),
                    offset_bytes: 0,
                }),
                (DataType::FixedSizeBinary(16), _) => Ok(Self::Uuid {
                    builder: FixedSizeBinaryBuilder::with_capacity(row_cap, 16),
                    row_cap,
                }),
                (DataType::Struct(fields), "pg-date") => Ok(Self::Date {
                    meta: TemporalMetaBuilders::with_capacity(fields.clone(), row_cap),
                    value: Int32Builder::with_capacity(row_cap),
                }),
                (DataType::Struct(fields), "pg-timestamp" | "pg-timestamptz") => Ok(Self::Timestamp {
                    meta: TemporalMetaBuilders::with_capacity(fields.clone(), row_cap),
                    expected_kind: if encoding == "pg-timestamptz" {
                        TemporalKind::TimestampTz
                    } else {
                        TemporalKind::Timestamp
                    },
                    value: Int64Builder::with_capacity(row_cap),
                }),
                (DataType::Struct(fields), "pg-interval") => Ok(Self::Interval {
                    fields: fields.clone(),
                    nulls: NullBufferBuilder::new(row_cap),
                    months: Int32Builder::with_capacity(row_cap),
                    days: Int32Builder::with_capacity(row_cap),
                    microseconds: Int64Builder::with_capacity(row_cap),
                }),
                (DataType::Struct(fields), "pg-bits") => Ok(Self::BitString {
                    fields: fields.clone(),
                    nulls: NullBufferBuilder::new(row_cap),
                    bytes: BinaryBuilder::with_capacity(row_cap, row_cap.saturating_mul(8)),
                    bytes_offset: 0,
                    bit_length: Int32Builder::with_capacity(row_cap),
                }),
                (DataType::FixedSizeList(item_field, dim), enc @ ("pgvector" | "pghalfvec")) => {
                    if !(1..=MAX_PGVECTOR_ARROW_DIM).contains(dim) {
                        return Err(PostgresError::Data(format!(
                            "invalid fixed {enc} Arrow dimension {dim} on field `{}`",
                            field.name()
                        )));
                    }
                    let elem_cap = row_cap.saturating_mul((*dim as usize).min(64));
                    Ok(Self::VectorFixed {
                        item_field: Arc::clone(item_field),
                        dim: *dim,
                        expected_kind: vector_kind_from_encoding(enc),
                        nulls: NullBufferBuilder::new(row_cap),
                        values: Float32Builder::with_capacity(elem_cap),
                    })
                },
                (DataType::List(item_field), enc @ ("pgvector" | "pghalfvec")) => Ok(Self::VectorDynamic {
                    item_field: Arc::clone(item_field),
                    expected_kind: vector_kind_from_encoding(enc),
                    nulls: NullBufferBuilder::new(row_cap),
                    offsets: init_list_offsets(row_cap),
                    values: Float32Builder::with_capacity(row_cap.saturating_mul(8)),
                    elem_count: 0,
                }),
                (DataType::Struct(fields), "pg-array") => {
                    if fields.len() != 3 {
                        return Err(PostgresError::Data(format!(
                            "invalid pg-array Struct field count {} on `{}` (expected 3)",
                            fields.len(),
                            field.name()
                        )));
                    }
                    let dim_item_field = extract_list_item_field(
                        &fields[0],
                        field.name(),
                        "dimensions field must be List<Int32>",
                    )?;
                    let lb_item_field = extract_list_item_field(
                        &fields[1],
                        field.name(),
                        "lower_bounds field must be List<Int32>",
                    )?;
                    let val_item_field =
                        extract_list_item_field(&fields[2], field.name(), "values field must be List")?;
                    let val_builder = Box::new(Self::from_field(
                        val_item_field.as_ref(),
                        row_cap,
                        depth + 1,
                    )?);
                    Ok(Self::PgArray {
                        fields: fields.clone(),
                        dim_item_field,
                        lb_item_field,
                        val_item_field,
                        nulls: NullBufferBuilder::new(row_cap),
                        dim_nulls: NullBufferBuilder::new(row_cap),
                        dim_offsets: init_list_offsets(row_cap),
                        dim_values: Int32Builder::with_capacity(row_cap),
                        dim_count: 0,
                        lb_nulls: NullBufferBuilder::new(row_cap),
                        lb_offsets: init_list_offsets(row_cap),
                        lb_values: Int32Builder::with_capacity(row_cap),
                        lb_count: 0,
                        val_nulls: NullBufferBuilder::new(row_cap),
                        val_offsets: init_list_offsets(row_cap),
                        val_builder,
                        val_count: 0,
                    })
                },
                (DataType::Struct(fields), "pg-composite") => {
                    let mut children = Vec::with_capacity(fields.len());
                    for child_field in fields {
                        children.push(Self::from_field(child_field.as_ref(), row_cap, depth + 1)?);
                    }
                    Ok(Self::Composite {
                        fields: fields.clone(),
                        nulls: NullBufferBuilder::new(row_cap),
                        children,
                    })
                },
                (dt, enc) => Err(PostgresError::Data(format!(
                    "unsupported PostgreSQL Arrow column `{}` ({dt:?}, encoding `{enc}`)",
                    field.name()
                ))),
            }
        )
    }

    fn prepare_cell(
        &self,
        val: &PgValue,
        max_bytes: usize,
    ) -> Result<(PreparedArrowCell, usize), PostgresError> {
        if matches!(val, PgValue::Null) {
            return Ok((PreparedArrowCell::Null, 0));
        }

        match_prepare_cell!(
            self, val, max_bytes;
            scalars: [
                Self::Boolean(_) => (PgValue::Bool, PreparedArrowCell::Bool, 1, "bool", "PgValue::Bool for Boolean Arrow column"),
                Self::Int16(_) => (PgValue::Int2, PreparedArrowCell::Int16, 2, "int2", "PgValue::Int2 for Int16 Arrow column"),
                Self::Int32(_) => (PgValue::Int4, PreparedArrowCell::Int32, 4, "int4", "PgValue::Int4 for Int32 Arrow column"),
                Self::Int64 { is_pg_time: false, .. } => (PgValue::Int8, PreparedArrowCell::Int64, 8, "int8", "PgValue::Int8 for Int64 Arrow column"),
                Self::Float32(_) => (PgValue::Float4, PreparedArrowCell::Float32, 4, "float4", "PgValue::Float4 for Float32 Arrow column"),
                Self::Float64(_) => (PgValue::Float8, PreparedArrowCell::Float64, 8, "float8", "PgValue::Float8 for Float64 Arrow column"),
                Self::Uuid { .. } => (PgValue::Uuid, PreparedArrowCell::Uuid, 16, "uuid", "PgValue::Uuid for FixedSizeBinary(16) Arrow column"),
            ];
            rest: {
                Self::Int64 { is_pg_time: true, .. } => match val {
                    PgValue::Time(us) => Ok((
                        PreparedArrowCell::Int64(validate_time_micros(*us)?),
                        check_single_cell_cap(8, max_bytes, "time")?,
                    )),
                    other => Err(PostgresError::Data(format!(
                        "expected PgValue::Time for pg-time-micros column, got {}",
                        pg_value_tag(other)
                    ))),
                },
                Self::UInt32(_) => {
                    let parsed = match val {
                        PgValue::Int8(v) => u32::try_from(*v).map_err(|_| {
                            PostgresError::Data(format!(
                                "PostgreSQL unsigned 32-bit OID/regproc/xid/cid value {v} outside 0..={}",
                                u32::MAX
                            ))
                        })?,
                        PgValue::Text(s) => s.trim().parse::<u32>().map_err(|_| {
                            PostgresError::Data(format!(
                                "invalid PostgreSQL unsigned 32-bit OID/regproc/xid/cid text {s:?}"
                            ))
                        })?,
                        other => {
                            return Err(PostgresError::Data(format!(
                                "expected PgValue::Int8 or Text for UInt32 Arrow column, got {}",
                                pg_value_tag(other)
                            )));
                        }
                    };
                    Ok((
                        PreparedArrowCell::UInt32(parsed),
                        check_single_cell_cap(4, max_bytes, "uint32")?,
                    ))
                },
                Self::Utf8 { encoding, .. } => {
                    let text = match (encoding.as_str(), val) {
                        ("numeric-decimal", PgValue::Numeric(num)) => {
                            let rendered = num.to_canonical_string();
                            check_single_cell_cap(rendered.len(), max_bytes, "numeric")?;
                            rendered
                        }
                        ("json" | "jsonb", PgValue::Json(raw)) => {
                            check_single_cell_cap(raw.len(), max_bytes, encoding)?;
                            std::str::from_utf8(raw)
                                .map_err(|e| {
                                    PostgresError::Data(format!("invalid UTF-8 in PgValue::Json: {e}"))
                                })?
                                .to_owned()
                        }
                        ("numeric-decimal" | "json" | "jsonb", other) => {
                            return Err(PostgresError::Data(format!(
                                "incompatible PgValue {} for `{encoding}` Utf8 Arrow column",
                                pg_value_tag(other)
                            )));
                        }
                        (_, PgValue::Text(s)) => {
                            check_single_cell_cap(s.len(), max_bytes, "text")?;
                            s.clone()
                        }
                        (_, other) => {
                            return Err(PostgresError::Data(format!(
                                "expected PgValue::Text for Utf8 Arrow column, got {}",
                                pg_value_tag(other)
                            )));
                        }
                    };
                    checked_i32_offset_sum(0, text.len(), "Utf8")?;
                    let len = text.len();
                    Ok((PreparedArrowCell::Utf8(text), len))
                },
                Self::Binary { .. } => match val {
                    PgValue::Bytes(raw) => {
                        check_single_cell_cap(raw.len(), max_bytes, "bytea")?;
                        checked_i32_offset_sum(0, raw.len(), "Binary")?;
                        Ok((PreparedArrowCell::Binary(raw.clone()), raw.len()))
                    }
                    other => Err(PostgresError::Data(format!(
                        "expected PgValue::Bytes for Binary Arrow column, got {}",
                        pg_value_tag(other)
                    ))),
                },
                Self::Date { .. } => match val {
                    PgValue::Date(days) => Ok((
                        PreparedArrowCell::Date(prepare_temporal_epoch(
                            validate_date_days(*days)?,
                            PG_DATE_NEG_INF,
                            PG_DATE_POS_INF,
                            0i32,
                        )),
                        check_single_cell_cap(5, max_bytes, "date")?,
                    )),
                    PgValue::TemporalText {
                        kind: TemporalKind::Date,
                        wire_text,
                        date_style,
                        time_zone,
                    } => {
                        let (tv, bytes) = TemporalMetaBuilders::prepare_wire_text(
                            5,
                            wire_text,
                            date_style,
                            time_zone,
                            max_bytes,
                            ("date wire_text", "date date_style", "date time_zone"),
                        )?;
                        Ok((PreparedArrowCell::Date(tv), bytes))
                    }
                    other => Err(PostgresError::Data(format!(
                        "expected PgValue::Date or Date TemporalText for pg-date column, got {}",
                        pg_value_tag(other)
                    ))),
                },
                Self::Timestamp { expected_kind, .. } => match (*expected_kind, val) {
                    (TemporalKind::Timestamp, PgValue::Timestamp(us))
                    | (TemporalKind::TimestampTz, PgValue::TimestampTz(us)) => Ok((
                        PreparedArrowCell::Timestamp(prepare_temporal_epoch(
                            validate_timestamp_micros(*us)?,
                            PG_TS_NEG_INF,
                            PG_TS_POS_INF,
                            0i64,
                        )),
                        check_single_cell_cap(9, max_bytes, "timestamp")?,
                    )),
                    (
                        exp,
                        PgValue::TemporalText {
                            kind,
                            wire_text,
                            date_style,
                            time_zone,
                        },
                    ) if exp == *kind => {
                        let (tv, bytes) = TemporalMetaBuilders::prepare_wire_text(
                            9,
                            wire_text,
                            date_style,
                            time_zone,
                            max_bytes,
                            (
                                "timestamp wire_text",
                                "timestamp date_style",
                                "timestamp time_zone",
                            ),
                        )?;
                        Ok((PreparedArrowCell::Timestamp(tv), bytes))
                    }
                    (_, other) => Err(PostgresError::Data(format!(
                        "expected matching Timestamp/TemporalText ({expected_kind:?}), got {}",
                        pg_value_tag(other)
                    ))),
                },
                Self::Interval { .. } => match val {
                    PgValue::Interval {
                        months,
                        days,
                        microseconds,
                    } => {
                        let (m, d, us) = validate_interval_parts(*months, *days, *microseconds)?;
                        Ok((
                            PreparedArrowCell::Interval {
                                months: m,
                                days: d,
                                microseconds: us,
                            },
                            check_single_cell_cap(16, max_bytes, "interval")?,
                        ))
                    }
                    other => Err(PostgresError::Data(format!(
                        "expected PgValue::Interval for pg-interval column, got {}",
                        pg_value_tag(other)
                    ))),
                },
                Self::BitString { .. } => match val {
                    PgValue::BitString { data, bit_length } => {
                        let bytes = validate_bitstring_payload(data, *bit_length, max_bytes)?;
                        Ok((
                            PreparedArrowCell::BitString {
                                data: data.clone(),
                                bit_length: *bit_length,
                            },
                            bytes,
                        ))
                    }
                    other => Err(PostgresError::Data(format!(
                        "expected PgValue::BitString for pg-bits column, got {}",
                        pg_value_tag(other)
                    ))),
                },
                Self::VectorFixed { dim, expected_kind, .. } => {
                    prepare_vector_cell(val, *expected_kind, Some(*dim), max_bytes, "fixed")
                },
                Self::VectorDynamic { expected_kind, .. } => {
                    prepare_vector_cell(val, *expected_kind, None, max_bytes, "dynamic")
                },
                Self::PgArray { val_builder, .. } => match val {
                    PgValue::Array {
                        values,
                        dimensions,
                        lower_bounds,
                        element_oid,
                    } => {
                        if *element_oid == 0 {
                            return Err(PostgresError::Data(
                                "PostgreSQL array element_oid must be >= 1".to_string(),
                            ));
                        }
                        if dimensions.len() != lower_bounds.len() {
                            return Err(PostgresError::Data(format!(
                                "PostgreSQL array dimensions length {} does not match lower_bounds length {}",
                                dimensions.len(),
                                lower_bounds.len()
                            )));
                        }
                        if dimensions.len() > MAX_ARRAY_DIMS {
                            return Err(PostgresError::Data(format!(
                                "PostgreSQL array rank {} exceeds maximum {MAX_ARRAY_DIMS}",
                                dimensions.len()
                            )));
                        }
                        if dimensions.is_empty() {
                            if !values.is_empty() {
                                return Err(PostgresError::Data(
                                    "0D PostgreSQL array must contain zero elements".to_string(),
                                ));
                            }
                            return Ok((
                                PreparedArrowCell::Array {
                                    dimensions: Vec::new(),
                                    lower_bounds: Vec::new(),
                                    values: Vec::new(),
                                },
                                0,
                            ));
                        }

                        let mut expected_len = 1usize;
                        for (&dim, &lb) in dimensions.iter().zip(lower_bounds.iter()) {
                            if dim < 1 {
                                return Err(PostgresError::Data(format!(
                                    "PostgreSQL array dimension must be >= 1, got {dim}"
                                )));
                            }
                            if lb.checked_add(dim - 1).is_none() {
                                return Err(PostgresError::Data(format!(
                                    "PostgreSQL array upper bound overflows i32 (lower_bound={lb}, dim={dim})"
                                )));
                            }
                            expected_len = expected_len.checked_mul(dim as usize).ok_or_else(|| {
                                PostgresError::Data(
                                    "PostgreSQL array dimensions product overflow".to_string(),
                                )
                            })?;
                        }
                        if expected_len != values.len() {
                            return Err(PostgresError::Data(format!(
                                "PostgreSQL array values length {} does not match dimensions product {expected_len}",
                                values.len()
                            )));
                        }
                        checked_i32_offset_sum(0, values.len(), "pg-array element list")?;

                        let mut total_bytes =
                            dimensions.len().saturating_mul(8).min(MAX_I32_OFFSET_BYTES);
                        check_single_cell_cap(total_bytes, max_bytes, "pg-array header")?;

                        let mut prepared_vals = Vec::with_capacity(values.len());
                        for elem in values {
                            let (p_elem, elem_bytes) = val_builder.prepare_cell(elem, max_bytes)?;
                            total_bytes =
                                accumulate_child_bytes(total_bytes, elem_bytes, max_bytes, "pg-array")?;
                            prepared_vals.push(p_elem);
                        }
                        Ok((
                            PreparedArrowCell::Array {
                                dimensions: dimensions.clone(),
                                lower_bounds: lower_bounds.clone(),
                                values: prepared_vals,
                            },
                            total_bytes,
                        ))
                    }
                    other => Err(PostgresError::Data(format!(
                        "expected PgValue::Array for pg-array column, got {}",
                        pg_value_tag(other)
                    ))),
                },
                Self::Composite { fields, children, .. } => match val {
                    PgValue::Composite { field_names, values, .. } => {
                        if values.len() != children.len() {
                            return Err(PostgresError::Data(format!(
                                "PgValue::Composite attribute count {} does not match catalog composite field count {}",
                                values.len(),
                                children.len()
                            )));
                        }
                        if !field_names.is_empty() && field_names.len() != fields.len() {
                            return Err(PostgresError::Data(format!(
                                "PgValue::Composite field_names length {} does not match catalog composite field count {}",
                                field_names.len(),
                                fields.len()
                            )));
                        }
                        let mut total_bytes = 0usize;
                        let mut prepared_children = Vec::with_capacity(children.len());
                        for (child_builder, child_val) in children.iter().zip(values.iter()) {
                            let (p_child, child_bytes) =
                                child_builder.prepare_cell(child_val, max_bytes)?;
                            total_bytes = accumulate_child_bytes(
                                total_bytes,
                                child_bytes,
                                max_bytes,
                                "pg-composite",
                            )?;
                            prepared_children.push(p_child);
                        }
                        Ok((PreparedArrowCell::Composite(prepared_children), total_bytes))
                    }
                    other => Err(PostgresError::Data(format!(
                        "expected PgValue::Composite for pg-composite column, got {}",
                        pg_value_tag(other)
                    ))),
                },
            }
        )
    }

    fn validate_cells_offsets(
        &self,
        cells: &[&PreparedArrowCell],
        reset_current: bool,
    ) -> Result<(), PostgresError> {
        match self {
            Self::Utf8 { offset_bytes, .. } => validate_offset_cells!(
                cells,
                offset_bytes,
                reset_current,
                PreparedArrowCell::Utf8(s) => s.len(),
                "Utf8"
            ),
            Self::Binary { offset_bytes, .. } => validate_offset_cells!(
                cells,
                offset_bytes,
                reset_current,
                PreparedArrowCell::Binary(b) => b.len(),
                "Binary"
            ),
            Self::BitString { bytes_offset, .. } => validate_offset_cells!(
                cells,
                bytes_offset,
                reset_current,
                PreparedArrowCell::BitString { data, .. } => data.len(),
                "bitstring bytes"
            ),
            Self::VectorDynamic { elem_count, .. } => validate_offset_cells!(
                cells,
                elem_count,
                reset_current,
                PreparedArrowCell::Vector(v) => v.len(),
                "dynamic vector list"
            ),
            Self::Date { meta, .. } => meta.validate_wire_text_offsets(
                cells.iter().filter_map(|c| match c {
                    PreparedArrowCell::Date(tv) => Some(tv),
                    _ => None,
                }),
                reset_current,
                ("date wire_text", "date date_style", "date time_zone"),
            ),
            Self::Timestamp { meta, .. } => meta.validate_wire_text_offsets(
                cells.iter().filter_map(|c| match c {
                    PreparedArrowCell::Timestamp(tv) => Some(tv),
                    _ => None,
                }),
                reset_current,
                (
                    "timestamp wire_text",
                    "timestamp date_style",
                    "timestamp time_zone",
                ),
            ),
            Self::PgArray {
                dim_count,
                lb_count,
                val_count,
                val_builder,
                ..
            } => {
                let mut dc = if reset_current { 0 } else { *dim_count };
                let mut lc = if reset_current { 0 } else { *lb_count };
                let mut vc = if reset_current { 0 } else { *val_count };
                let mut flat_refs: Vec<&PreparedArrowCell> = Vec::new();
                for c in cells {
                    if let PreparedArrowCell::Array {
                        dimensions,
                        lower_bounds,
                        values,
                    } = c
                    {
                        dc = checked_i32_offset_sum(dc, dimensions.len(), "pg-array dimensions")?;
                        lc = checked_i32_offset_sum(
                            lc,
                            lower_bounds.len(),
                            "pg-array lower_bounds",
                        )?;
                        vc = checked_i32_offset_sum(vc, values.len(), "pg-array values")?;
                        flat_refs.extend(values.iter());
                    }
                }
                if !flat_refs.is_empty() {
                    val_builder.validate_cells_offsets(&flat_refs, reset_current)?;
                }
                Ok(())
            }
            Self::Composite { children, .. } => {
                for (idx, cb) in children.iter().enumerate() {
                    let mut col_refs: Vec<&PreparedArrowCell> = Vec::new();
                    for c in cells {
                        if let PreparedArrowCell::Composite(attrs) = c {
                            col_refs.push(&attrs[idx]);
                        }
                    }
                    if !col_refs.is_empty() {
                        cb.validate_cells_offsets(&col_refs, reset_current)?;
                    }
                }
                Ok(())
            }
            _ => Ok(()),
        }
    }

    fn append_prepared(&mut self, cell: PreparedArrowCell) {
        match_append_prepared!(
            self, cell;
            primitives: [
                Boolean => Bool,
                Int16 => Int16,
                Int32 => Int32,
                UInt32 => UInt32,
                Float32 => Float32,
                Float64 => Float64,
            ];
            rest: {
                (Self::Int64 { builder, .. }, PreparedArrowCell::Null) => builder.append_null(),
                (Self::Int64 { builder, .. }, PreparedArrowCell::Int64(v)) => builder.append_value(v),
                (Self::Utf8 { builder, .. }, PreparedArrowCell::Null) => builder.append_null(),
                (Self::Utf8 { builder, offset_bytes, .. }, PreparedArrowCell::Utf8(s)) => {
                    *offset_bytes += s.len();
                    builder.append_value(&s);
                },
                (Self::Binary { builder, .. }, PreparedArrowCell::Null) => builder.append_null(),
                (Self::Binary { builder, offset_bytes }, PreparedArrowCell::Binary(raw)) => {
                    *offset_bytes += raw.len();
                    builder.append_value(&raw);
                },
                (Self::Uuid { builder, .. }, PreparedArrowCell::Null) => builder.append_null(),
                (Self::Uuid { builder, .. }, PreparedArrowCell::Uuid(bytes)) => {
                    builder
                        .append_value(bytes)
                        .expect("validated 16-byte UUID matches FixedSizeBinaryBuilder(16)");
                },
                (Self::Date { meta, value }, cell) => {
                    append_temporal_cell!(meta, value, cell, PreparedArrowCell::Date, "Date");
                },
                (Self::Timestamp { meta, value, .. }, cell) => {
                    append_temporal_cell!(meta, value, cell, PreparedArrowCell::Timestamp, "Timestamp");
                },
                (Self::Interval { nulls, months, days, microseconds, .. }, PreparedArrowCell::Null) => {
                    nulls.append_null();
                    months.append_null();
                    days.append_null();
                    microseconds.append_null();
                },
                (
                    Self::Interval { nulls, months, days, microseconds, .. },
                    PreparedArrowCell::Interval { months: m, days: d, microseconds: us },
                ) => {
                    nulls.append_non_null();
                    months.append_value(m);
                    days.append_value(d);
                    microseconds.append_value(us);
                },
                (Self::BitString { nulls, bytes, bit_length, .. }, PreparedArrowCell::Null) => {
                    nulls.append_null();
                    bytes.append_null();
                    bit_length.append_null();
                },
                (
                    Self::BitString { nulls, bytes, bytes_offset, bit_length, .. },
                    PreparedArrowCell::BitString { data, bit_length: bl },
                ) => {
                    nulls.append_non_null();
                    *bytes_offset += data.len();
                    bytes.append_value(&data);
                    bit_length.append_value(bl);
                },
                (Self::VectorFixed { dim, nulls, values, .. }, PreparedArrowCell::Null) => {
                    nulls.append_null();
                    for _ in 0..*dim {
                        values.append_null();
                    }
                },
                (Self::VectorFixed { nulls, values, .. }, PreparedArrowCell::Vector(vec)) => {
                    nulls.append_non_null();
                    values.append_slice(&vec);
                },
                (Self::VectorDynamic { nulls, offsets, elem_count, .. }, PreparedArrowCell::Null) => {
                    push_null_list(nulls, offsets, *elem_count);
                },
                (
                    Self::VectorDynamic { nulls, offsets, values, elem_count, .. },
                    PreparedArrowCell::Vector(vec),
                ) => {
                    nulls.append_non_null();
                    *elem_count += vec.len();
                    offsets.push(*elem_count as i32);
                    values.append_slice(&vec);
                },
                (
                    Self::PgArray {
                        nulls,
                        dim_nulls,
                        dim_offsets,
                        dim_count,
                        lb_nulls,
                        lb_offsets,
                        lb_count,
                        val_nulls,
                        val_offsets,
                        val_count,
                        ..
                    },
                    PreparedArrowCell::Null,
                ) => {
                    nulls.append_null();
                    push_null_list(dim_nulls, dim_offsets, *dim_count);
                    push_null_list(lb_nulls, lb_offsets, *lb_count);
                    push_null_list(val_nulls, val_offsets, *val_count);
                },
                (
                    Self::PgArray {
                        nulls,
                        dim_nulls,
                        dim_offsets,
                        dim_values,
                        dim_count,
                        lb_nulls,
                        lb_offsets,
                        lb_values,
                        lb_count,
                        val_nulls,
                        val_offsets,
                        val_builder,
                        val_count,
                        ..
                    },
                    PreparedArrowCell::Array { dimensions, lower_bounds, values },
                ) => {
                    nulls.append_non_null();
                    push_i32_list_slice(dim_nulls, dim_offsets, dim_values, dim_count, &dimensions);
                    push_i32_list_slice(lb_nulls, lb_offsets, lb_values, lb_count, &lower_bounds);
                    val_nulls.append_non_null();
                    *val_count += values.len();
                    val_offsets.push(*val_count as i32);
                    for v in values {
                        val_builder.append_prepared(v);
                    }
                },
                (Self::Composite { nulls, children, .. }, PreparedArrowCell::Null) => {
                    nulls.append_null();
                    for child in children {
                        child.append_prepared(PreparedArrowCell::Null);
                    }
                },
                (Self::Composite { nulls, children, .. }, PreparedArrowCell::Composite(attrs)) => {
                    nulls.append_non_null();
                    for (child, attr) in children.iter_mut().zip(attrs) {
                        child.append_prepared(attr);
                    }
                },
                _ => unreachable!("prepared cell variant matches ArrowColumnBuilder variant"),
            }
        );
    }

    fn finish_array(&mut self, row_count: usize) -> Result<ArrayRef, PostgresError> {
        match_finish_array!(
            self;
            simple: [Boolean, Int16, Int32, UInt32, Float32, Float64];
            rest: {
                Self::Int64 { builder, .. } => Ok(Arc::new(builder.finish())),
                Self::Utf8 { builder, offset_bytes, .. } => {
                    *offset_bytes = 0;
                    Ok(Arc::new(builder.finish()))
                },
                Self::Binary { builder, offset_bytes } => {
                    *offset_bytes = 0;
                    Ok(Arc::new(builder.finish()))
                },
                Self::Uuid { builder, row_cap } => {
                    let fresh = FixedSizeBinaryBuilder::with_capacity(*row_cap, 16);
                    let finished = std::mem::replace(builder, fresh).finish();
                    Ok(Arc::new(finished))
                },
                Self::Date { meta, value } => {
                    meta.finish_struct(Arc::new(value.finish()), row_count, "date")
                },
                Self::Timestamp { meta, value, .. } => {
                    meta.finish_struct(Arc::new(value.finish()), row_count, "timestamp")
                },
                Self::Interval { fields, nulls, months, days, microseconds } => finish_struct_array(
                    fields,
                    vec![
                        Arc::new(months.finish()),
                        Arc::new(days.finish()),
                        Arc::new(microseconds.finish()),
                    ],
                    nulls,
                    row_count,
                    "interval StructArray",
                ),
                Self::BitString { fields, nulls, bytes, bytes_offset, bit_length } => {
                    *bytes_offset = 0;
                    finish_struct_array(
                        fields,
                        vec![Arc::new(bytes.finish()), Arc::new(bit_length.finish())],
                        nulls,
                        row_count,
                        "bitstring StructArray",
                    )
                },
                Self::VectorFixed { item_field, dim, nulls, values, .. } => {
                    let arr = FixedSizeListArray::try_new(
                        Arc::clone(item_field),
                        *dim,
                        Arc::new(values.finish()),
                        nulls.finish(),
                    )
                    .map_err(|e| {
                        PostgresError::Data(format!("failed to build vector FixedSizeListArray: {e}"))
                    })?;
                    Ok(Arc::new(arr))
                },
                Self::VectorDynamic { item_field, nulls, offsets, values, elem_count, .. } => {
                    *elem_count = 0;
                    finish_list_array(
                        item_field,
                        offsets,
                        Arc::new(values.finish()),
                        nulls,
                        "dynamic vector ListArray",
                    )
                },
                Self::PgArray {
                    fields,
                    dim_item_field,
                    lb_item_field,
                    val_item_field,
                    nulls,
                    dim_nulls,
                    dim_offsets,
                    dim_values,
                    dim_count,
                    lb_nulls,
                    lb_offsets,
                    lb_values,
                    lb_count,
                    val_nulls,
                    val_offsets,
                    val_builder,
                    val_count,
                } => {
                    *dim_count = 0;
                    *lb_count = 0;
                    let cur_vals = std::mem::replace(val_count, 0);
                    let dims_arr = finish_list_array(
                        dim_item_field,
                        dim_offsets,
                        Arc::new(dim_values.finish()),
                        dim_nulls,
                        "pg-array dimensions",
                    )?;
                    let lbs_arr = finish_list_array(
                        lb_item_field,
                        lb_offsets,
                        Arc::new(lb_values.finish()),
                        lb_nulls,
                        "pg-array lower_bounds",
                    )?;
                    let elem_arr = val_builder.finish_array(cur_vals)?;
                    let vals_arr = finish_list_array(
                        val_item_field,
                        val_offsets,
                        elem_arr,
                        val_nulls,
                        "pg-array values",
                    )?;
                    finish_struct_array(
                        fields,
                        vec![dims_arr, lbs_arr, vals_arr],
                        nulls,
                        row_count,
                        "pg-array StructArray",
                    )
                },
                Self::Composite { fields, nulls, children } => {
                    let mut child_arrays = Vec::with_capacity(children.len());
                    for child in children {
                        child_arrays.push(child.finish_array(row_count)?);
                    }
                    finish_struct_array(fields, child_arrays, nulls, row_count, "pg-composite StructArray")
                },
            }
        )
    }
}

fn pg_value_tag(val: &PgValue) -> &'static str {
    match val {
        PgValue::Null => "Null",
        PgValue::Bool(_) => "Bool",
        PgValue::Int2(_) => "Int2",
        PgValue::Int4(_) => "Int4",
        PgValue::Int8(_) => "Int8",
        PgValue::Float4(_) => "Float4",
        PgValue::Float8(_) => "Float8",
        PgValue::Text(_) => "Text",
        PgValue::Bytes(_) => "Bytes",
        PgValue::Uuid(_) => "Uuid",
        PgValue::Numeric(_) => "Numeric",
        PgValue::Date(_) => "Date",
        PgValue::Time(_) => "Time",
        PgValue::Timestamp(_) => "Timestamp",
        PgValue::TimestampTz(_) => "TimestampTz",
        PgValue::TemporalText { .. } => "TemporalText",
        PgValue::Interval { .. } => "Interval",
        PgValue::Json(_) => "Json",
        PgValue::Array { .. } => "Array",
        PgValue::Composite { .. } => "Composite",
        PgValue::BitString { .. } => "BitString",
        PgValue::Vector { .. } => "Vector",
    }
}

fn wire_payload_exceeds_max_bytes(wire_cap: WireCapKind, bytes: &[u8], max_bytes: usize) -> bool {
    match wire_cap {
        WireCapKind::ExactWireLen => bytes.len() > max_bytes,
        WireCapKind::BinaryJsonb => bytes.len().saturating_sub(1) > max_bytes,
        WireCapKind::TextBytea => {
            if let Some(hex_body) = bytes.strip_prefix(b"\\x") {
                let hex_digits = hex_body
                    .iter()
                    .filter(|b| !matches!(b, b' ' | b'\t' | b'\r' | b'\n'))
                    .count();
                hex_digits / 2 > max_bytes
            } else {
                bytes.len().div_ceil(4) > max_bytes
            }
        }
        WireCapKind::BinaryBitString => bytes.len() >= 4 && bytes.len() > max_bytes,
        WireCapKind::TextBitString => bytes.len().div_ceil(8).saturating_add(4) > max_bytes,
        WireCapKind::PostDecode => false,
    }
}

fn decode_wire_cell_for_arrow(
    wire: &ColumnWireMeta,
    raw: Option<&[u8]>,
    ctx: &CodecContext,
    catalog: &TypeCatalog,
    max_bytes: usize,
) -> Result<PgValue, PostgresError> {
    let Some(bytes) = raw else {
        return Ok(PgValue::Null);
    };
    if wire_payload_exceeds_max_bytes(wire.wire_cap, bytes, max_bytes) {
        return Err(PostgresError::Data(format!(
            "wire field of {} bytes exceeds Arrow batch max_bytes ({max_bytes})",
            bytes.len()
        )));
    }
    decode_value_with_catalog(wire.type_oid, wire.format, Some(bytes), ctx, catalog)
}

/// Bounded pure-Rust PostgreSQL `RecordBatch` builder with zero Python row materialization.
pub struct PostgresArrowBatchBuilder {
    schema: Arc<Schema>,
    wire_columns: Vec<ColumnWireMeta>,
    builders: Vec<ArrowColumnBuilder>,
    max_rows: usize,
    max_bytes: usize,
    buffered_rows: usize,
    buffered_bytes: usize,
    emitted_any_batch: bool,
}

impl PostgresArrowBatchBuilder {
    /// Construct a bounded [`PostgresArrowBatchBuilder`] over `columns` and `catalog`.
    pub fn try_new(
        columns: &[Column],
        catalog: &TypeCatalog,
        max_rows: usize,
        max_bytes: usize,
    ) -> Result<Self, PostgresError> {
        if max_rows == 0 {
            return Err(PostgresError::Data(
                "PostgresArrowBatchBuilder max_rows must be >= 1, got 0".to_string(),
            ));
        }
        if max_bytes == 0 {
            return Err(PostgresError::Data(
                "PostgresArrowBatchBuilder max_bytes must be >= 1, got 0".to_string(),
            ));
        }

        let schema = PostgresArrowSchema::from_columns(columns, catalog)?;
        let row_cap = max_rows.min(INITIAL_BUILDER_CAPACITY_CAP);
        let mut wire_columns = Vec::with_capacity(columns.len());
        let mut builders = Vec::with_capacity(columns.len());
        for (col, field) in columns.iter().zip(schema.fields().iter()) {
            let base_oid = catalog.resolve_domain_base(col.type_oid)?;
            wire_columns.push(ColumnWireMeta::from_column_and_field(
                base_oid,
                col,
                field.as_ref(),
            ));
            builders.push(ArrowColumnBuilder::from_field(field.as_ref(), row_cap, 0)?);
        }

        Ok(Self {
            schema,
            wire_columns,
            builders,
            max_rows,
            max_bytes,
            buffered_rows: 0,
            buffered_bytes: 0,
            emitted_any_batch: false,
        })
    }

    /// Return the resolved lossless Arrow [`Schema`].
    pub fn schema(&self) -> &Arc<Schema> {
        &self.schema
    }

    /// Return the number of rows currently buffered in the in-flight batch.
    pub const fn buffered_rows(&self) -> usize {
        self.buffered_rows
    }

    /// Return the accumulated decoded value bytes buffered in the in-flight batch.
    pub const fn buffered_bytes(&self) -> usize {
        self.buffered_bytes
    }

    /// Check whether adding `row_bytes` requires flushing the current buffered batch first.
    ///
    /// Fails with [`PostgresError::Data`] before growing any Arrow buffer when `row_bytes`
    /// alone exceeds `max_bytes`.
    pub fn would_exceed_bytes(&self, row_bytes: usize) -> Result<bool, PostgresError> {
        if row_bytes > self.max_bytes {
            return Err(PostgresError::Data(format!(
                "single PostgreSQL Arrow row/value of {row_bytes} bytes exceeds max_bytes ({})",
                self.max_bytes
            )));
        }
        Ok(self.buffered_rows > 0
            && self
                .buffered_bytes
                .checked_add(row_bytes)
                .is_none_or(|sum| sum > self.max_bytes))
    }

    /// Decode a raw `DataRow` slice directly into positional Arrow column builders.
    pub fn append_data_row(
        &mut self,
        fields: &[Option<&[u8]>],
        ctx: &CodecContext,
        catalog: &TypeCatalog,
    ) -> Result<Option<RecordBatch>, PostgresError> {
        if fields.len() != self.wire_columns.len() {
            return Err(PostgresError::Data(format!(
                "DataRow field count {} does not match Arrow schema column count {}",
                fields.len(),
                self.wire_columns.len()
            )));
        }
        let clamped_ctx = if ctx.max_nesting_depth > MAX_ARROW_NESTING_DEPTH {
            let mut c = ctx.clone();
            c.max_nesting_depth = MAX_ARROW_NESTING_DEPTH;
            Cow::Owned(c)
        } else {
            Cow::Borrowed(ctx)
        };
        let mut decoded = Vec::with_capacity(fields.len());
        for (wire, raw) in self.wire_columns.iter().zip(fields.iter()) {
            decoded.push(decode_wire_cell_for_arrow(
                wire,
                *raw,
                clamped_ctx.as_ref(),
                catalog,
                self.max_bytes,
            )?);
        }
        self.append_pg_row(&decoded)
    }

    /// Append a decoded [`PgValue`] slice directly into positional Arrow column builders.
    pub fn append_pg_row(&mut self, row: &[PgValue]) -> Result<Option<RecordBatch>, PostgresError> {
        if row.len() != self.builders.len() {
            return Err(PostgresError::Data(format!(
                "PgValue row width {} does not match Arrow schema column count {}",
                row.len(),
                self.builders.len()
            )));
        }

        let mut prepared = Vec::with_capacity(row.len());
        let mut row_bytes = 0usize;
        for (builder, val) in self.builders.iter().zip(row.iter()) {
            let (cell, cell_bytes) = builder.prepare_cell(val, self.max_bytes)?;
            row_bytes = row_bytes.checked_add(cell_bytes).ok_or_else(|| {
                PostgresError::Data("PostgreSQL Arrow row byte count overflow".to_string())
            })?;
            prepared.push(cell);
        }

        let flush_first = self.would_exceed_bytes(row_bytes)?;
        for (builder, cell) in self.builders.iter().zip(prepared.iter()) {
            builder.validate_cells_offsets(&[cell], flush_first)?;
        }

        let prior_flushed = if flush_first {
            self.flush_batch()?
        } else {
            None
        };

        for (builder, cell) in self.builders.iter_mut().zip(prepared) {
            builder.append_prepared(cell);
        }
        self.buffered_rows += 1;
        self.buffered_bytes += row_bytes;

        if self.buffered_rows == self.max_rows {
            debug_assert!(prior_flushed.is_none());
            return self.flush_batch();
        }
        Ok(prior_flushed)
    }

    /// Emit `Some(RecordBatch)` when `buffered_rows > 0`, resetting column builders in place.
    pub fn flush_batch(&mut self) -> Result<Option<RecordBatch>, PostgresError> {
        if self.buffered_rows == 0 {
            return Ok(None);
        }
        let row_count = self.buffered_rows;
        let mut arrays = Vec::with_capacity(self.builders.len());
        for builder in &mut self.builders {
            arrays.push(builder.finish_array(row_count)?);
        }
        self.buffered_rows = 0;
        self.buffered_bytes = 0;
        self.emitted_any_batch = true;

        if arrays.is_empty() {
            let opts = arrow_array::RecordBatchOptions::new().with_row_count(Some(row_count));
            let batch = RecordBatch::try_new_with_options(Arc::clone(&self.schema), arrays, &opts)
                .map_err(|e| {
                    PostgresError::Data(format!("failed to construct zero-column RecordBatch: {e}"))
                })?;
            return Ok(Some(batch));
        }

        let batch = RecordBatch::try_new(Arc::clone(&self.schema), arrays)
            .map_err(|e| PostgresError::Data(format!("failed to construct RecordBatch: {e}")))?;
        Ok(Some(batch))
    }

    /// Construct an explicit `0`-row [`RecordBatch`] retaining the full schema and duplicate names.
    pub fn finish_empty(&self) -> RecordBatch {
        RecordBatch::new_empty(Arc::clone(&self.schema))
    }

    /// Flush any remaining tail rows, or emit a single `0`-row [`RecordBatch`] if zero rows were ever appended.
    pub fn finish_empty_or_tail(&mut self) -> Result<Option<RecordBatch>, PostgresError> {
        if self.buffered_rows > 0 {
            return self.flush_batch();
        }
        if !self.emitted_any_batch {
            self.emitted_any_batch = true;
            return Ok(Some(self.finish_empty()));
        }
        Ok(None)
    }
}
