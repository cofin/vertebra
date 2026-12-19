//! Streaming BSON-to-Arrow IPC `VTBARROW` shared-memory export preserving zero-row schemas.

use std::sync::Arc;

use arrow_array::builder::{
    BinaryBuilder, BooleanBuilder, Float64Builder, Int32Builder, Int64Builder, StringBuilder,
    TimestampMicrosecondBuilder,
};
use arrow_array::{ArrayRef, RecordBatch};
use arrow_ipc::writer::StreamWriter;
use arrow_schema::Schema;
use bson::{Bson, Document, RawBsonRef, RawDocument};
use serde_json::{Map as JsonMap, Value as JsonValue, json};
use vertebra_core::shm::ShmRegion;
use vertebra_db::arrow_shm::ShmArrowStreamWriter;
use vertebra_db::py_broker::next_shm_name;

use crate::arrow_schema::{
    ArrowColumnType, ArrowFieldSpec, arrow_schema_for, lookup_dotted_field, lookup_dotted_raw_field,
};
use crate::error::MongoError;

/// Default number of rows buffered per flushed Arrow IPC [`RecordBatch`].
pub const DEFAULT_ARROW_BATCH_ROWS: usize = 4_096;

/// Tuple `(shm_name, byte_len, row_count, Arc<ShmRegion>)` matching `construct_py_arrow_cursor`.
pub type ShmArrowBatchPart = (String, usize, usize, Arc<ShmRegion>);

const MONGODB_SHM_PREFIX: &str = "/vtb-mg";
const MONGODB_SHM_SEP: char = '-';
const DEFAULT_SHM_INITIAL_CAPACITY: usize = 64 * 1024;

const MAX_EXACT_F64_INT: i64 = 1_i64 << 53;

fn i64_to_exact_f64(n: i64, col_name: &str) -> Result<f64, MongoError> {
    if !(-MAX_EXACT_F64_INT..=MAX_EXACT_F64_INT).contains(&n) {
        return Err(MongoError::data(format!(
            "Int64 value {n} cannot be represented exactly as Float64 for Arrow column {col_name:?}"
        )));
    }
    Ok(n as f64)
}

/// Allocate the next process-unique POSIX shared-memory name (`/vtb-mg-<pid>-<seq>`).
#[inline]
pub fn next_mongodb_shm_name() -> String {
    next_shm_name(MONGODB_SHM_PREFIX, MONGODB_SHM_SEP)
}

enum ColumnBuilder {
    Utf8(StringBuilder),
    Int32(Int32Builder),
    Int64(Int64Builder),
    Float64(Float64Builder),
    Bool(BooleanBuilder),
    Binary(BinaryBuilder),
    TimestampUsUtc(TimestampMicrosecondBuilder),
    Json(StringBuilder),
}

impl ColumnBuilder {
    fn new(col_type: &ArrowColumnType, capacity: usize) -> Self {
        match col_type {
            ArrowColumnType::Utf8 => {
                Self::Utf8(StringBuilder::with_capacity(capacity, capacity * 16))
            }
            ArrowColumnType::Int32 => Self::Int32(Int32Builder::with_capacity(capacity)),
            ArrowColumnType::Int64 => Self::Int64(Int64Builder::with_capacity(capacity)),
            ArrowColumnType::Float64 => Self::Float64(Float64Builder::with_capacity(capacity)),
            ArrowColumnType::Bool => Self::Bool(BooleanBuilder::with_capacity(capacity)),
            ArrowColumnType::Binary => {
                Self::Binary(BinaryBuilder::with_capacity(capacity, capacity * 16))
            }
            ArrowColumnType::TimestampUsUtc => Self::TimestampUsUtc(
                TimestampMicrosecondBuilder::with_capacity(capacity).with_timezone("UTC"),
            ),
            ArrowColumnType::Json => {
                Self::Json(StringBuilder::with_capacity(capacity, capacity * 32))
            }
        }
    }

    fn append_null(&mut self) {
        match self {
            Self::Utf8(b) | Self::Json(b) => b.append_null(),
            Self::Int32(b) => b.append_null(),
            Self::Int64(b) => b.append_null(),
            Self::Float64(b) => b.append_null(),
            Self::Bool(b) => b.append_null(),
            Self::Binary(b) => b.append_null(),
            Self::TimestampUsUtc(b) => b.append_null(),
        }
    }

    fn append_raw_value(
        &mut self,
        col_name: &str,
        value: Option<RawBsonRef<'_>>,
    ) -> Result<(), MongoError> {
        let Some(val) = value else {
            self.append_null();
            return Ok(());
        };
        if matches!(val, RawBsonRef::Null | RawBsonRef::Undefined) {
            self.append_null();
            return Ok(());
        }

        match self {
            Self::Utf8(builder) => match val {
                RawBsonRef::String(s) => builder.append_value(s),
                RawBsonRef::ObjectId(oid) => builder.append_value(oid.to_hex()),
                RawBsonRef::Decimal128(dec) => builder.append_value(dec.to_string()),
                RawBsonRef::Int32(n) => builder.append_value(n.to_string()),
                RawBsonRef::Int64(n) => builder.append_value(n.to_string()),
                RawBsonRef::Double(f) => builder.append_value(f.to_string()),
                RawBsonRef::Boolean(b) => builder.append_value(if b { "true" } else { "false" }),
                RawBsonRef::DateTime(dt) => builder.append_value(
                    dt.try_to_rfc3339_string()
                        .unwrap_or_else(|_| dt.timestamp_millis().to_string()),
                ),
                RawBsonRef::Symbol(s) | RawBsonRef::JavaScriptCode(s) => builder.append_value(s),
                RawBsonRef::RegularExpression(re) => {
                    builder.append_value(format!(
                        "/{}/{}",
                        re.pattern.as_str(),
                        re.options.as_str()
                    ));
                }
                RawBsonRef::Timestamp(ts) => {
                    builder.append_value(format!("Timestamp({}, {})", ts.time, ts.increment));
                }
                other => {
                    let text = raw_bson_to_relaxed_extjson_string(other)?;
                    builder.append_value(text);
                }
            },
            Self::Int32(builder) => match val {
                RawBsonRef::Int32(n) => builder.append_value(n),
                RawBsonRef::Int64(n) => {
                    let narrowed = i32::try_from(n).map_err(|_| {
                        MongoError::data(format!(
                            "Int64 value {n} overflows Int32 for Arrow column {col_name:?}"
                        ))
                    })?;
                    builder.append_value(narrowed);
                }
                other => {
                    return Err(MongoError::data(format!(
                        "cannot coerce BSON {:?} to Int32 for Arrow column {col_name:?}",
                        other.element_type()
                    )));
                }
            },
            Self::Int64(builder) => match val {
                RawBsonRef::Int64(n) => builder.append_value(n),
                RawBsonRef::Int32(n) => builder.append_value(i64::from(n)),
                other => {
                    return Err(MongoError::data(format!(
                        "cannot coerce BSON {:?} to Int64 for Arrow column {col_name:?}",
                        other.element_type()
                    )));
                }
            },
            Self::Float64(builder) => match val {
                RawBsonRef::Double(f) => builder.append_value(f),
                RawBsonRef::Int32(n) => builder.append_value(f64::from(n)),
                RawBsonRef::Int64(n) => builder.append_value(i64_to_exact_f64(n, col_name)?),
                other => {
                    return Err(MongoError::data(format!(
                        "cannot coerce BSON {:?} to Float64 for Arrow column {col_name:?}",
                        other.element_type()
                    )));
                }
            },
            Self::Bool(builder) => match val {
                RawBsonRef::Boolean(b) => builder.append_value(b),
                other => {
                    return Err(MongoError::data(format!(
                        "cannot coerce BSON {:?} to Bool for Arrow column {col_name:?}",
                        other.element_type()
                    )));
                }
            },
            Self::Binary(builder) => match val {
                RawBsonRef::Binary(bin) => builder.append_value(bin.bytes),
                RawBsonRef::ObjectId(oid) => builder.append_value(oid.bytes()),
                other => {
                    return Err(MongoError::data(format!(
                        "cannot coerce BSON {:?} to Binary for Arrow column {col_name:?}",
                        other.element_type()
                    )));
                }
            },
            Self::TimestampUsUtc(builder) => match val {
                RawBsonRef::DateTime(dt) => {
                    let micros = dt.timestamp_millis().checked_mul(1_000).ok_or_else(|| {
                        MongoError::data(format!(
                            "BSON DateTime {} ms overflows microsecond timestamp for Arrow column {col_name:?}",
                            dt.timestamp_millis()
                        ))
                    })?;
                    builder.append_value(micros);
                }
                other => {
                    return Err(MongoError::data(format!(
                        "cannot coerce BSON {:?} to TimestampUsUtc for Arrow column {col_name:?}",
                        other.element_type()
                    )));
                }
            },
            Self::Json(builder) => {
                let text = raw_bson_to_relaxed_extjson_string(val)?;
                builder.append_value(text);
            }
        }
        Ok(())
    }

    fn append_bson_value(
        &mut self,
        col_name: &str,
        value: Option<&Bson>,
    ) -> Result<(), MongoError> {
        let Some(val) = value else {
            self.append_null();
            return Ok(());
        };
        if matches!(val, Bson::Null | Bson::Undefined) {
            self.append_null();
            return Ok(());
        }

        match self {
            Self::Utf8(builder) => match val {
                Bson::String(s) => builder.append_value(s),
                Bson::ObjectId(oid) => builder.append_value(oid.to_hex()),
                Bson::Decimal128(dec) => builder.append_value(dec.to_string()),
                Bson::Int32(n) => builder.append_value(n.to_string()),
                Bson::Int64(n) => builder.append_value(n.to_string()),
                Bson::Double(f) => builder.append_value(f.to_string()),
                Bson::Boolean(b) => builder.append_value(if *b { "true" } else { "false" }),
                Bson::DateTime(dt) => builder.append_value(
                    dt.try_to_rfc3339_string()
                        .unwrap_or_else(|_| dt.timestamp_millis().to_string()),
                ),
                Bson::Symbol(s) | Bson::JavaScriptCode(s) => builder.append_value(s),
                Bson::RegularExpression(re) => {
                    builder.append_value(format!(
                        "/{}/{}",
                        re.pattern.as_str(),
                        re.options.as_str()
                    ));
                }
                Bson::Timestamp(ts) => {
                    builder.append_value(format!("Timestamp({}, {})", ts.time, ts.increment));
                }
                other => {
                    let text = bson_ref_to_relaxed_extjson_string(other)?;
                    builder.append_value(text);
                }
            },
            Self::Int32(builder) => match val {
                Bson::Int32(n) => builder.append_value(*n),
                Bson::Int64(n) => {
                    let narrowed = i32::try_from(*n).map_err(|_| {
                        MongoError::data(format!(
                            "Int64 value {n} overflows Int32 for Arrow column {col_name:?}"
                        ))
                    })?;
                    builder.append_value(narrowed);
                }
                other => {
                    return Err(MongoError::data(format!(
                        "cannot coerce BSON {:?} to Int32 for Arrow column {col_name:?}",
                        other.element_type()
                    )));
                }
            },
            Self::Int64(builder) => match val {
                Bson::Int64(n) => builder.append_value(*n),
                Bson::Int32(n) => builder.append_value(i64::from(*n)),
                other => {
                    return Err(MongoError::data(format!(
                        "cannot coerce BSON {:?} to Int64 for Arrow column {col_name:?}",
                        other.element_type()
                    )));
                }
            },
            Self::Float64(builder) => match val {
                Bson::Double(f) => builder.append_value(*f),
                Bson::Int32(n) => builder.append_value(f64::from(*n)),
                Bson::Int64(n) => builder.append_value(i64_to_exact_f64(*n, col_name)?),
                other => {
                    return Err(MongoError::data(format!(
                        "cannot coerce BSON {:?} to Float64 for Arrow column {col_name:?}",
                        other.element_type()
                    )));
                }
            },
            Self::Bool(builder) => match val {
                Bson::Boolean(b) => builder.append_value(*b),
                other => {
                    return Err(MongoError::data(format!(
                        "cannot coerce BSON {:?} to Bool for Arrow column {col_name:?}",
                        other.element_type()
                    )));
                }
            },
            Self::Binary(builder) => match val {
                Bson::Binary(bin) => builder.append_value(&bin.bytes),
                Bson::ObjectId(oid) => builder.append_value(oid.bytes()),
                other => {
                    return Err(MongoError::data(format!(
                        "cannot coerce BSON {:?} to Binary for Arrow column {col_name:?}",
                        other.element_type()
                    )));
                }
            },
            Self::TimestampUsUtc(builder) => match val {
                Bson::DateTime(dt) => {
                    let micros = dt.timestamp_millis().checked_mul(1_000).ok_or_else(|| {
                        MongoError::data(format!(
                            "BSON DateTime {} ms overflows microsecond timestamp for Arrow column {col_name:?}",
                            dt.timestamp_millis()
                        ))
                    })?;
                    builder.append_value(micros);
                }
                other => {
                    return Err(MongoError::data(format!(
                        "cannot coerce BSON {:?} to TimestampUsUtc for Arrow column {col_name:?}",
                        other.element_type()
                    )));
                }
            },
            Self::Json(builder) => {
                let text = bson_ref_to_relaxed_extjson_string(val)?;
                builder.append_value(text);
            }
        }
        Ok(())
    }

    fn finish_array(&mut self) -> ArrayRef {
        match self {
            Self::Utf8(b) | Self::Json(b) => Arc::new(b.finish()),
            Self::Int32(b) => Arc::new(b.finish()),
            Self::Int64(b) => Arc::new(b.finish()),
            Self::Float64(b) => Arc::new(b.finish()),
            Self::Bool(b) => Arc::new(b.finish()),
            Self::Binary(b) => Arc::new(b.finish()),
            Self::TimestampUsUtc(b) => Arc::new(b.finish()),
        }
    }
}

fn raw_bson_to_relaxed_extjson_string(val: RawBsonRef<'_>) -> Result<String, MongoError> {
    let owned = Bson::try_from(val).map_err(MongoError::from)?;
    let ext = owned.into_relaxed_extjson();
    serde_json::to_string(&ext).map_err(|err| {
        MongoError::data(format!("failed to serialize Relaxed Extended JSON: {err}"))
    })
}

fn bson_ref_to_relaxed_extjson(val: &Bson) -> JsonValue {
    match val {
        Bson::Double(v) => Bson::Double(*v).into_relaxed_extjson(),
        Bson::String(s) => JsonValue::String(s.clone()),
        Bson::Array(arr) => JsonValue::Array(arr.iter().map(bson_ref_to_relaxed_extjson).collect()),
        Bson::Document(doc) => {
            let mut map = JsonMap::with_capacity(doc.len());
            for (k, v) in doc {
                map.insert(k.clone(), bson_ref_to_relaxed_extjson(v));
            }
            JsonValue::Object(map)
        }
        Bson::Boolean(b) => JsonValue::Bool(*b),
        Bson::Null => JsonValue::Null,
        Bson::Int32(n) => (*n).into(),
        Bson::Int64(n) => (*n).into(),
        Bson::ObjectId(oid) => Bson::ObjectId(*oid).into_relaxed_extjson(),
        Bson::DateTime(dt) => Bson::DateTime(*dt).into_relaxed_extjson(),
        Bson::Decimal128(dec) => Bson::Decimal128(*dec).into_relaxed_extjson(),
        Bson::Timestamp(ts) => Bson::Timestamp(*ts).into_relaxed_extjson(),
        Bson::Undefined => json!({ "$undefined": true }),
        Bson::MinKey => json!({ "$minKey": 1 }),
        Bson::MaxKey => json!({ "$maxKey": 1 }),
        Bson::Symbol(s) => json!({ "$symbol": s }),
        Bson::JavaScriptCode(code) => json!({ "$code": code }),
        Bson::JavaScriptCodeWithScope(js) => {
            let mut map = JsonMap::with_capacity(js.scope.len());
            for (k, v) in &js.scope {
                map.insert(k.clone(), bson_ref_to_relaxed_extjson(v));
            }
            json!({
                "$code": js.code,
                "$scope": JsonValue::Object(map),
            })
        }
        Bson::RegularExpression(re) => {
            let mut chars: Vec<char> = re.options.as_str().chars().collect();
            chars.sort_unstable();
            let options: String = chars.into_iter().collect();
            json!({
                "$regularExpression": {
                    "pattern": re.pattern.as_str(),
                    "options": options,
                }
            })
        }
        Bson::Binary(bin) => Bson::Binary(bson::Binary {
            subtype: bin.subtype,
            bytes: bin.bytes.clone(),
        })
        .into_relaxed_extjson(),
        Bson::DbPointer(ptr) => Bson::DbPointer(ptr.clone()).into_relaxed_extjson(),
    }
}

fn bson_ref_to_relaxed_extjson_string(val: &Bson) -> Result<String, MongoError> {
    let ext = bson_ref_to_relaxed_extjson(val);
    serde_json::to_string(&ext).map_err(|err| {
        MongoError::data(format!("failed to serialize Relaxed Extended JSON: {err}"))
    })
}

/// Streaming exporter writing projected BSON fields directly into an unregistered `VTBARROW`
/// [`ShmArrowStreamWriter`] in fixed-size [`RecordBatch`] frames.
pub struct StreamingArrowExporter {
    specs: Vec<ArrowFieldSpec>,
    schema: Arc<Schema>,
    builders: Vec<ColumnBuilder>,
    stream_writer: StreamWriter<Vec<u8>>,
    shm_writer: ShmArrowStreamWriter,
    batch_rows: usize,
    pending_rows: usize,
}

impl StreamingArrowExporter {
    /// Open a new streaming exporter using [`DEFAULT_ARROW_BATCH_ROWS`] and write the Arrow IPC
    /// schema frame immediately so zero-row streams preserve every declared column.
    pub fn new(specs: Vec<ArrowFieldSpec>) -> Result<Self, MongoError> {
        Self::with_batch_rows(specs, DEFAULT_ARROW_BATCH_ROWS)
    }

    pub(crate) fn with_batch_rows(
        specs: Vec<ArrowFieldSpec>,
        batch_rows: usize,
    ) -> Result<Self, MongoError> {
        if specs.is_empty() {
            return Err(MongoError::config(
                "StreamingArrowExporter requires at least one ArrowFieldSpec",
            ));
        }
        let batch_rows = batch_rows.max(1);
        let schema = Arc::new(arrow_schema_for(&specs));
        let mut stream_writer =
            StreamWriter::try_new(Vec::new(), schema.as_ref()).map_err(|e| {
                MongoError::data(format!("failed to initialize Arrow IPC StreamWriter: {e}"))
            })?;
        let schema_frame = std::mem::take(stream_writer.get_mut());
        let shm_name = next_mongodb_shm_name();
        let shm_writer =
            ShmArrowStreamWriter::create(&shm_name, DEFAULT_SHM_INITIAL_CAPACITY, &schema_frame)
                .map_err(|err| MongoError::operational(err, None, false))?;

        let builders = specs
            .iter()
            .map(|spec| ColumnBuilder::new(&spec.data_type, batch_rows.min(1024)))
            .collect();

        Ok(Self {
            specs,
            schema,
            builders,
            stream_writer,
            shm_writer,
            batch_rows,
            pending_rows: 0,
        })
    }

    /// Extract only the projected fields from `raw_doc` via [`lookup_dotted_raw_field`] without
    /// decoding sibling fields, flushing a [`RecordBatch`] every `batch_rows` rows.
    pub fn push_raw_document(&mut self, raw_doc: &RawDocument) -> Result<(), MongoError> {
        for (spec, builder) in self.specs.iter().zip(self.builders.iter_mut()) {
            let value = lookup_dotted_raw_field(raw_doc, &spec.path)?;
            builder.append_raw_value(&spec.column_name, value)?;
        }
        self.pending_rows += 1;
        if self.pending_rows >= self.batch_rows {
            self.flush_pending()?;
        }
        Ok(())
    }

    /// Append projected fields from an owned [`bson::Document`], flushing every `batch_rows` rows.
    pub fn push_document(&mut self, doc: &Document) -> Result<(), MongoError> {
        for (spec, builder) in self.specs.iter().zip(self.builders.iter_mut()) {
            let value = lookup_dotted_field(doc, &spec.path);
            builder.append_bson_value(&spec.column_name, value)?;
        }
        self.pending_rows += 1;
        if self.pending_rows >= self.batch_rows {
            self.flush_pending()?;
        }
        Ok(())
    }

    fn flush_pending(&mut self) -> Result<(), MongoError> {
        if self.pending_rows == 0 {
            return Ok(());
        }
        let columns: Vec<ArrayRef> = self
            .builders
            .iter_mut()
            .map(ColumnBuilder::finish_array)
            .collect();
        let batch = RecordBatch::try_new(Arc::clone(&self.schema), columns).map_err(|err| {
            MongoError::data(format!("failed to construct Arrow RecordBatch: {err}"))
        })?;
        self.stream_writer.write(&batch).map_err(|err| {
            MongoError::data(format!(
                "failed to encode Arrow RecordBatch IPC frame: {err}"
            ))
        })?;
        let batch_frame = std::mem::take(self.stream_writer.get_mut());
        self.shm_writer
            .append_ipc_frame(&batch_frame, batch.num_rows())
            .map_err(|err| MongoError::operational(err, None, false))?;
        self.pending_rows = 0;
        Ok(())
    }

    /// Flush remaining buffered rows and finalize the unregistered `VTBARROW` shared-memory region.
    pub fn finish(mut self) -> Result<ShmArrowBatchPart, MongoError> {
        self.flush_pending()?;
        let row_count = self.shm_writer.row_count();
        let (shm_name, byte_len, region) = self
            .shm_writer
            .finish_unregistered()
            .map_err(|err| MongoError::operational(err, None, false))?;
        Ok((shm_name, byte_len, row_count, region))
    }
}

/// Convert owned [`bson::Document`] slices and explicit [`ArrowFieldSpec`]s into a single
/// [`RecordBatch`], returning `RecordBatch::new_empty(schema)` when `docs` is empty.
pub fn documents_to_record_batch(
    docs: &[Document],
    specs: &[ArrowFieldSpec],
) -> Result<RecordBatch, MongoError> {
    if specs.is_empty() {
        return Err(MongoError::config(
            "documents_to_record_batch requires at least one ArrowFieldSpec",
        ));
    }
    let schema = Arc::new(arrow_schema_for(specs));
    if docs.is_empty() {
        return Ok(RecordBatch::new_empty(schema));
    }

    let mut builders: Vec<ColumnBuilder> = specs
        .iter()
        .map(|spec| ColumnBuilder::new(&spec.data_type, docs.len()))
        .collect();

    for doc in docs {
        for (spec, builder) in specs.iter().zip(builders.iter_mut()) {
            let value = lookup_dotted_field(doc, &spec.path);
            builder.append_bson_value(&spec.column_name, value)?;
        }
    }

    let columns: Vec<ArrayRef> = builders
        .iter_mut()
        .map(ColumnBuilder::finish_array)
        .collect();
    RecordBatch::try_new(schema, columns)
        .map_err(|err| MongoError::data(format!("failed to construct Arrow RecordBatch: {err}")))
}

/// Materialize owned [`bson::Document`] slices into an unregistered `VTBARROW` shared-memory region.
pub fn documents_to_shm_arrow(
    docs: &[Document],
    specs: &[ArrowFieldSpec],
) -> Result<ShmArrowBatchPart, MongoError> {
    let mut exporter = StreamingArrowExporter::new(specs.to_vec())?;
    for doc in docs {
        exporter.push_document(doc)?;
    }
    exporter.finish()
}

/// Stream raw BSON document byte buffers through [`StreamingArrowExporter`] into an unregistered
/// `VTBARROW` shared-memory region without decoding unprojected fields.
pub fn raw_documents_to_shm_arrow(
    raw_docs: &[Vec<u8>],
    specs: &[ArrowFieldSpec],
) -> Result<ShmArrowBatchPart, MongoError> {
    let mut exporter = StreamingArrowExporter::new(specs.to_vec())?;
    for bytes in raw_docs {
        let raw_doc = RawDocument::from_bytes(bytes).map_err(MongoError::from)?;
        exporter.push_raw_document(raw_doc)?;
    }
    exporter.finish()
}

#[cfg(test)]
mod tests {
    use std::io::Cursor;

    use arrow_array::{
        Array, BinaryArray, BooleanArray, Float64Array, Int32Array, Int64Array, StringArray,
        TimestampMicrosecondArray,
    };
    use arrow_ipc::reader::StreamReader;
    use bson::{
        Binary, DateTime, Decimal128, RawDocumentBuf, doc, oid::ObjectId, spec::BinarySubtype,
    };
    use vertebra_db::arrow_shm::{SHM_ARROW_MAGIC, ShmArrowFrameHeader};

    use crate::arrow_schema::parse_schema_specs;

    use super::*;

    fn read_batches_from_shm(part: &ShmArrowBatchPart) -> (Arc<Schema>, Vec<RecordBatch>) {
        let (_name, byte_len, _row_count, region) = part;
        // SAFETY: `region` holds an initialized immutable `VTBARROW` frame owned by this test.
        let slice = unsafe { region.as_slice() };
        let header = ShmArrowFrameHeader::from_slice(&slice[..ShmArrowFrameHeader::SIZE])
            .expect("valid VTBARROW header");
        assert_eq!(&header.magic, SHM_ARROW_MAGIC);
        assert_eq!(header.byte_len as usize, *byte_len);

        let payload = &slice[ShmArrowFrameHeader::SIZE..ShmArrowFrameHeader::SIZE + *byte_len];
        let reader = StreamReader::try_new(Cursor::new(payload), None).expect("open StreamReader");
        let schema = reader.schema();
        let batches: Vec<RecordBatch> = reader.map(|res| res.expect("read RecordBatch")).collect();
        (schema, batches)
    }

    #[test]
    fn test_explicit_schema_all_column_types_and_ipc_roundtrip() {
        let specs = parse_schema_specs(&[
            ("s".to_string(), "utf8".to_string()),
            ("i32".to_string(), "int32".to_string()),
            ("i64".to_string(), "int64".to_string()),
            ("f64".to_string(), "float64".to_string()),
            ("b".to_string(), "bool".to_string()),
            ("bin".to_string(), "binary".to_string()),
            ("ts".to_string(), "timestamp_us_utc".to_string()),
            ("j".to_string(), "json".to_string()),
        ])
        .expect("parse schema specs");

        let oid = ObjectId::new();
        let dec: Decimal128 = "12.50".parse().unwrap();
        let dt = DateTime::from_millis(1_700_000_000_123);
        let d1 = doc! {
            "s": oid,
            "i32": 7i32,
            "i64": 9_000_000_000i64,
            "f64": 3.25f64,
            "b": true,
            "bin": Binary { subtype: BinarySubtype::Generic, bytes: vec![1, 2, 3] },
            "ts": dt,
            "j": { "dec": dec, "n": 5i64 },
        };
        let d2 = doc! {
            "s": Bson::Null,
            "i32": Bson::Null,
            "i64": 42i32,
            "f64": 10i32,
            "b": false,
            "bin": oid,
            "ts": Bson::Null,
            "j": Bson::Null,
        };

        let raw1 = RawDocumentBuf::try_from(&d1).unwrap();
        let raw2 = RawDocumentBuf::try_from(&d2).unwrap();

        let mut exporter = StreamingArrowExporter::new(specs).expect("create exporter");
        exporter.push_raw_document(raw1.as_ref()).unwrap();
        exporter.push_raw_document(raw2.as_ref()).unwrap();
        let part = exporter.finish().expect("finish export");
        assert_eq!(part.2, 2);

        let (schema, batches) = read_batches_from_shm(&part);
        assert_eq!(schema.fields().len(), 8);
        assert_eq!(batches.len(), 1);
        let batch = &batches[0];
        assert_eq!(batch.num_rows(), 2);

        let s_col = batch
            .column(0)
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        assert_eq!(s_col.value(0), oid.to_hex());
        assert!(s_col.is_null(1));

        let i32_col = batch
            .column(1)
            .as_any()
            .downcast_ref::<Int32Array>()
            .unwrap();
        assert_eq!(i32_col.value(0), 7);
        assert!(i32_col.is_null(1));

        let i64_col = batch
            .column(2)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        assert_eq!(i64_col.value(0), 9_000_000_000);
        assert_eq!(i64_col.value(1), 42);

        let f64_col = batch
            .column(3)
            .as_any()
            .downcast_ref::<Float64Array>()
            .unwrap();
        assert_eq!(f64_col.value(0), 3.25);
        assert_eq!(f64_col.value(1), 10.0);

        let b_col = batch
            .column(4)
            .as_any()
            .downcast_ref::<BooleanArray>()
            .unwrap();
        assert!(b_col.value(0));
        assert!(!b_col.value(1));

        let bin_col = batch
            .column(5)
            .as_any()
            .downcast_ref::<BinaryArray>()
            .unwrap();
        assert_eq!(bin_col.value(0), &[1, 2, 3]);
        assert_eq!(bin_col.value(1), oid.bytes().as_slice());

        let ts_col = batch
            .column(6)
            .as_any()
            .downcast_ref::<TimestampMicrosecondArray>()
            .unwrap();
        assert_eq!(ts_col.value(0), 1_700_000_000_123_000);
        assert!(ts_col.is_null(1));

        let j_col = batch
            .column(7)
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        let parsed_j: JsonValue = serde_json::from_str(j_col.value(0)).unwrap();
        assert_eq!(parsed_j["n"], json!(5));
        assert_eq!(parsed_j["dec"], json!({ "$numberDecimal": "12.50" }));
        assert!(j_col.is_null(1));
    }

    #[test]
    fn test_zero_row_preserves_explicit_schema() {
        let specs = parse_schema_specs(&[
            ("a".to_string(), "int64".to_string()),
            ("b".to_string(), "utf8".to_string()),
            ("c".to_string(), "timestamp_us_utc".to_string()),
        ])
        .unwrap();

        let expected_schema = arrow_schema_for(&specs);
        let empty_batch = documents_to_record_batch(&[], &specs).unwrap();
        assert_eq!(empty_batch.num_rows(), 0);
        assert_eq!(empty_batch.schema().fields(), expected_schema.fields());

        let exporter = StreamingArrowExporter::new(specs).unwrap();
        let part = exporter.finish().unwrap();
        assert_eq!(part.2, 0);

        let (schema, batches) = read_batches_from_shm(&part);
        assert_eq!(schema.fields(), expected_schema.fields());
        let total_rows: usize = batches.iter().map(RecordBatch::num_rows).sum();
        assert_eq!(total_rows, 0);
    }

    #[test]
    fn test_streaming_multi_batch_flush_and_projection() {
        let specs = parse_schema_specs(&[
            ("id".to_string(), "int64".to_string()),
            ("nested.label".to_string(), "utf8".to_string()),
        ])
        .unwrap();

        let total = 25usize;
        let mut exporter = StreamingArrowExporter::with_batch_rows(specs, 10).unwrap();
        for i in 0..total {
            let doc = doc! {
                "id": i as i64,
                "nested": { "label": format!("row-{i}"), "ignored": "skip" },
                "unprojected_blob": vec![1i32, 2i32, 3i32],
            };
            let raw = RawDocumentBuf::try_from(&doc).unwrap();
            exporter.push_raw_document(raw.as_ref()).unwrap();
        }
        let part = exporter.finish().unwrap();
        assert_eq!(part.2, total);

        let (_schema, batches) = read_batches_from_shm(&part);
        assert_eq!(batches.len(), 3);
        assert_eq!(batches[0].num_rows(), 10);
        assert_eq!(batches[1].num_rows(), 10);
        assert_eq!(batches[2].num_rows(), 5);

        let last_ids = batches[2]
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        assert_eq!(last_ids.value(4), 24);
    }

    #[test]
    fn test_coercion_errors() {
        let i32_spec = parse_schema_specs(&[("x".to_string(), "int32".to_string())]).unwrap();
        let overflow_doc = doc! { "x": i64::from(i32::MAX) + 1 };
        let err = documents_to_record_batch(&[overflow_doc], &i32_spec)
            .expect_err("Int64 overflow into Int32 must fail");
        assert!(matches!(err, MongoError::Data { .. }));

        let f64_spec = parse_schema_specs(&[("x".to_string(), "float64".to_string())]).unwrap();
        let bad_float = doc! { "x": "not-a-number" };
        let err = documents_to_record_batch(&[bad_float], &f64_spec)
            .expect_err("string in Float64 must fail");
        assert!(matches!(err, MongoError::Data { .. }));
    }

    #[test]
    fn test_json_column_uses_relaxed_extjson() {
        let specs = parse_schema_specs(&[("payload".to_string(), "json".to_string())]).unwrap();
        let docs = vec![doc! { "payload": { "n": 5i64 } }];

        let batch = documents_to_record_batch(&docs, &specs).unwrap();
        let col = batch
            .column(0)
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        assert_eq!(col.value(0), r#"{"n":5}"#);

        let raw_bytes = vec![docs[0].to_vec().unwrap()];
        let part = raw_documents_to_shm_arrow(&raw_bytes, &specs).unwrap();
        let (_schema, batches) = read_batches_from_shm(&part);
        let raw_col = batches[0]
            .column(0)
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        assert_eq!(raw_col.value(0), r#"{"n":5}"#);
    }

    #[test]
    fn test_raw_documents_to_shm_arrow() {
        let specs = parse_schema_specs(&[
            ("k".to_string(), "utf8".to_string()),
            ("v".to_string(), "int64".to_string()),
        ])
        .unwrap();
        let docs = vec![
            doc! { "k": "alpha", "v": 1i64 },
            doc! { "k": "beta", "v": 2i64 },
        ];
        let raw_docs: Vec<Vec<u8>> = docs.iter().map(|d| d.to_vec().unwrap()).collect();

        let from_docs = documents_to_shm_arrow(&docs, &specs).unwrap();
        let from_raw = raw_documents_to_shm_arrow(&raw_docs, &specs).unwrap();

        let (schema_d, batches_d) = read_batches_from_shm(&from_docs);
        let (schema_r, batches_r) = read_batches_from_shm(&from_raw);
        assert_eq!(schema_d, schema_r);
        assert_eq!(batches_d, batches_r);
    }

    #[test]
    fn test_shm_name_prefix() {
        let name1 = next_mongodb_shm_name();
        let name2 = next_mongodb_shm_name();
        assert!(name1.starts_with("/vtb-mg-"), "got {name1}");
        assert!(name2.starts_with("/vtb-mg-"), "got {name2}");
        assert_ne!(name1, name2);
        assert!(
            name1.len() <= 31,
            "macOS PSHMNAMLEN limit exceeded: {name1}"
        );
    }

    #[test]
    fn test_float64_rejects_lossy_int64_beyond_2_pow_53() {
        let specs = parse_schema_specs(&[("metric".to_string(), "float64".to_string())]).unwrap();

        let exact_docs = vec![
            doc! { "metric": (1_i64 << 53) },
            doc! { "metric": -(1_i64 << 53) },
        ];
        let batch = documents_to_record_batch(&exact_docs, &specs).expect("exact ±2^53 succeeds");
        assert_eq!(batch.num_rows(), 2);

        for lossy in [i64::MAX, i64::MIN, (1_i64 << 53) + 1, -(1_i64 << 53) - 1] {
            let docs = vec![doc! { "metric": lossy }];
            let err = documents_to_record_batch(&docs, &specs)
                .expect_err("lossy Int64->Float64 must fail for Bson");
            assert!(matches!(err, MongoError::Data { .. }));

            let mut raw_builder = ColumnBuilder::new(&ArrowColumnType::Float64, 4);
            let raw_err = raw_builder
                .append_raw_value("metric", Some(RawBsonRef::Int64(lossy)))
                .expect_err("lossy Int64->Float64 must fail for RawBson");
            assert!(matches!(raw_err, MongoError::Data { .. }));
        }
    }
}
