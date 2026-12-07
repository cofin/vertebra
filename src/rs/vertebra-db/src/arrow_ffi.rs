//! Shared Arrow C Data Interface (`__arrow_c_stream__` / `__arrow_c_array__` / `PyCapsule`)
//! ingestion, deduplicated logical `RecordBatch` memory accounting, and zero-copy column projection
//! for `vertebra-*` native database extensions.

use std::collections::HashSet;
use std::ffi::CStr;
use std::io::Cursor;
use std::sync::Arc;

use arrow_array::ffi_stream::RecordBatchStreamReader;
use arrow_array::types::{
    ArrowDictionaryKeyType, Int8Type, Int16Type, Int32Type, Int64Type, UInt8Type, UInt16Type,
    UInt32Type, UInt64Type,
};
use arrow_array::{
    Array, ArrayRef, DictionaryArray, RecordBatch, RecordBatchOptions, RecordBatchReader,
    make_array,
};
use arrow_buffer::ArrowNativeType;
use arrow_data::ArrayData;
use arrow_data::transform::MutableArrayData;
use arrow_ipc::reader::{FileReader, StreamReader};
use arrow_schema::{ArrowError, DataType, Field, Schema, SchemaRef, UnionMode};

#[cfg(feature = "pyo3")]
use arrow_array::StructArray;
#[cfg(feature = "pyo3")]
use arrow_array::ffi::{FFI_ArrowArray, FFI_ArrowSchema, from_ffi_and_data_type};
#[cfg(feature = "pyo3")]
use pyo3::exceptions::PyValueError;
#[cfg(feature = "pyo3")]
use pyo3::prelude::*;
#[cfg(feature = "pyo3")]
use pyo3::types::{PyCapsule, PyTuple};

/// Canonical Arrow PyCapsule name for a C Stream (`ArrowArrayStream`).
pub const ARROW_ARRAY_STREAM_CAPSULE_NAME: &CStr = c"arrow_array_stream";

/// Canonical Arrow PyCapsule name for a C Schema (`ArrowSchema`).
pub const ARROW_SCHEMA_CAPSULE_NAME: &CStr = c"arrow_schema";

/// Canonical Arrow PyCapsule name for a C Array (`ArrowArray`).
pub const ARROW_ARRAY_CAPSULE_NAME: &CStr = c"arrow_array";

/// Streaming source of Arrow [`RecordBatch`] values imported via the C Data / C Stream Interface
/// or wrapped from in-memory batches.
#[derive(Debug)]
pub enum ArrowFfiInput {
    Stream(RecordBatchStreamReader),
    Single {
        schema: SchemaRef,
        batch: Option<RecordBatch>,
    },
    Vec {
        schema: SchemaRef,
        batches: std::vec::IntoIter<RecordBatch>,
    },
}

const _: fn() = || {
    fn assert_send<T: Send>() {}
    assert_send::<ArrowFfiInput>();
};

impl ArrowFfiInput {
    /// Construct an input backed by a C Stream [`RecordBatchStreamReader`].
    #[must_use]
    pub fn from_stream(reader: RecordBatchStreamReader) -> Self {
        Self::Stream(reader)
    }

    /// Construct an input yielding a single [`RecordBatch`].
    #[must_use]
    pub fn from_batch(batch: RecordBatch) -> Self {
        let schema = batch.schema();
        Self::Single {
            schema,
            batch: Some(batch),
        }
    }

    /// Construct an input yielding a pre-decoded sequence of [`RecordBatch`] values.
    #[must_use]
    pub fn from_batches(schema: SchemaRef, batches: Vec<RecordBatch>) -> Self {
        Self::Vec {
            schema,
            batches: batches.into_iter(),
        }
    }

    /// Return the schema declared by this Arrow source.
    #[must_use]
    pub fn schema(&self) -> SchemaRef {
        match self {
            Self::Stream(reader) => reader.schema(),
            Self::Single { schema, .. } | Self::Vec { schema, .. } => Arc::clone(schema),
        }
    }
}

impl Iterator for ArrowFfiInput {
    type Item = Result<RecordBatch, ArrowError>;

    fn next(&mut self) -> Option<Self::Item> {
        match self {
            Self::Stream(reader) => reader.next(),
            Self::Single { batch, .. } => batch.take().map(Ok),
            Self::Vec { batches, .. } => batches.next().map(Ok),
        }
    }
}

impl RecordBatchReader for ArrowFfiInput {
    fn schema(&self) -> SchemaRef {
        ArrowFfiInput::schema(self)
    }
}

/// Decode raw Arrow IPC stream or file bytes into an [`ArrowFfiInput`].
///
/// Empty input yields an empty [`ArrowFfiInput`] with an empty schema and zero batches.
pub fn decode_arrow_ipc(bytes: &[u8]) -> Result<ArrowFfiInput, String> {
    if bytes.is_empty() {
        return Ok(ArrowFfiInput::from_batches(
            Arc::new(Schema::empty()),
            Vec::new(),
        ));
    }
    if bytes.starts_with(b"ARROW1") {
        let reader = FileReader::try_new(Cursor::new(bytes), None)
            .map_err(|e| format!("invalid Arrow IPC file: {e}"))?;
        let schema = reader.schema();
        let mut batches = Vec::new();
        for batch_res in reader {
            let batch = batch_res.map_err(|e| format!("invalid Arrow IPC batch: {e}"))?;
            batches.push(batch);
        }
        Ok(ArrowFfiInput::from_batches(schema, batches))
    } else {
        let reader = StreamReader::try_new(Cursor::new(bytes), None)
            .map_err(|e| format!("invalid Arrow IPC stream: {e}"))?;
        let schema = reader.schema();
        let mut batches = Vec::new();
        for batch_res in reader {
            let batch = batch_res.map_err(|e| format!("invalid Arrow IPC batch: {e}"))?;
            batches.push(batch);
        }
        Ok(ArrowFfiInput::from_batches(schema, batches))
    }
}

/// Decode raw Arrow IPC stream/file bytes or a `VTBARROW`-framed buffer into an [`ArrowFfiInput`].
///
/// Empty input (or a `VTBARROW` frame with zero payload bytes) yields an empty [`ArrowFfiInput`]
/// with an empty schema and zero batches.
#[cfg(feature = "arrow-shm")]
pub fn decode_arrow_ipc_or_vtbarrow(bytes: &[u8]) -> Result<ArrowFfiInput, String> {
    if bytes.is_empty() {
        return Ok(ArrowFfiInput::from_batches(
            Arc::new(Schema::empty()),
            Vec::new(),
        ));
    }
    let payload = if bytes.starts_with(crate::arrow_shm::SHM_ARROW_MAGIC) {
        let header = crate::arrow_shm::ShmArrowFrameHeader::from_slice(bytes)?;
        let byte_len = usize::try_from(header.byte_len)
            .map_err(|_| "VTBARROW frame byte_len overflows usize".to_string())?;
        let frame_end = crate::arrow_shm::ShmArrowFrameHeader::SIZE
            .checked_add(byte_len)
            .ok_or_else(|| "VTBARROW frame size overflow".to_string())?;
        bytes
            .get(crate::arrow_shm::ShmArrowFrameHeader::SIZE..frame_end)
            .ok_or_else(|| {
                format!(
                    "VTBARROW frame declares {frame_end} bytes but buffer holds {}",
                    bytes.len()
                )
            })?
    } else {
        bytes
    };
    decode_arrow_ipc(payload)
}

fn contains_variadic_type(data_type: &DataType) -> bool {
    match data_type {
        DataType::Utf8View | DataType::BinaryView => true,
        DataType::List(f)
        | DataType::LargeList(f)
        | DataType::ListView(f)
        | DataType::LargeListView(f)
        | DataType::FixedSizeList(f, _)
        | DataType::Map(f, _) => contains_variadic_type(f.data_type()),
        DataType::Struct(fields) => fields.iter().any(|f| contains_variadic_type(f.data_type())),
        DataType::Union(fields, _) => fields
            .iter()
            .any(|(_, f)| contains_variadic_type(f.data_type())),
        DataType::Dictionary(_, value) => contains_variadic_type(value.as_ref()),
        DataType::RunEndEncoded(_, value) => contains_variadic_type(value.data_type()),
        _ => false,
    }
}

fn array_data_logical_memory_size(
    data: &ArrayData,
    seen_variadic: &mut HashSet<(usize, usize)>,
) -> Result<usize, ArrowError> {
    if !contains_variadic_type(data.data_type()) {
        return data.get_slice_memory_size();
    }

    let len = data.len();
    let mut total: usize = match data.data_type() {
        DataType::Utf8View | DataType::BinaryView => {
            let mut size = len.checked_mul(16).ok_or_else(|| {
                ArrowError::ComputeError("Integer overflow computing view buffer size".to_string())
            })?;
            for buffer in data.buffers().iter().skip(1) {
                let key = (buffer.as_ptr() as usize, buffer.len());
                if seen_variadic.insert(key) {
                    size = size.checked_add(buffer.len()).ok_or_else(|| {
                        ArrowError::ComputeError(
                            "Integer overflow computing variadic buffer size".to_string(),
                        )
                    })?;
                }
            }
            size
        }
        DataType::List(_) | DataType::Map(_, _) => {
            (len.saturating_add(1)).checked_mul(4).ok_or_else(|| {
                ArrowError::ComputeError("Integer overflow computing list offset size".to_string())
            })?
        }
        DataType::LargeList(_) => (len.saturating_add(1)).checked_mul(8).ok_or_else(|| {
            ArrowError::ComputeError(
                "Integer overflow computing large list offset size".to_string(),
            )
        })?,
        DataType::ListView(_) => len.checked_mul(8).ok_or_else(|| {
            ArrowError::ComputeError("Integer overflow computing list view size".to_string())
        })?,
        DataType::LargeListView(_) => len.checked_mul(16).ok_or_else(|| {
            ArrowError::ComputeError("Integer overflow computing large list view size".to_string())
        })?,
        DataType::Dictionary(key_type, _) => {
            let width = key_type.primitive_width().unwrap_or(0);
            len.checked_mul(width).ok_or_else(|| {
                ArrowError::ComputeError(
                    "Integer overflow computing dictionary key size".to_string(),
                )
            })?
        }
        DataType::Union(_, mode) => {
            let multiplier = match mode {
                UnionMode::Sparse => 1,
                UnionMode::Dense => 5,
            };
            len.checked_mul(multiplier).ok_or_else(|| {
                ArrowError::ComputeError("Integer overflow computing union buffer size".to_string())
            })?
        }
        DataType::Struct(_) | DataType::FixedSizeList(_, _) | DataType::RunEndEncoded(_, _) => 0,
        _ => return data.get_slice_memory_size(),
    };

    if data.nulls().is_some() {
        total = total.checked_add(len.div_ceil(8)).ok_or_else(|| {
            ArrowError::ComputeError("Integer overflow computing null bitmap size".to_string())
        })?;
    }

    for child in data.child_data() {
        let child_size = array_data_logical_memory_size(child, seen_variadic)?;
        total = total.checked_add(child_size).ok_or_else(|| {
            ArrowError::ComputeError("Integer overflow computing child array size".to_string())
        })?;
    }

    Ok(total)
}

/// Compute the logical memory footprint of `batch` in bytes without overcounting shared IPC
/// backing allocations across sibling columns.
///
/// Unlike [`RecordBatch::get_array_memory_size`], which sums [`arrow_buffer::Buffer::capacity`]
/// per array and multiplies a shared IPC message buffer by the number of columns, this function
/// sums each column's exact logical slice footprint and deduplicates variadic buffers on
/// `Utf8View`/`BinaryView` columns by `(ptr, len)`.
pub fn record_batch_logical_memory_size(batch: &RecordBatch) -> Result<usize, String> {
    let mut total: usize = 0;
    let mut seen_variadic: HashSet<(usize, usize)> = HashSet::new();
    for column in batch.columns() {
        let col_bytes = array_data_logical_memory_size(&column.to_data(), &mut seen_variadic)
            .map_err(|err| format!("failed to measure Arrow batch logical memory size: {err}"))?;
        total = total
            .checked_add(col_bytes)
            .ok_or_else(|| "Arrow batch logical memory size overflowed usize".to_string())?;
    }
    Ok(total)
}

/// Resolve optional requested column names against an Arrow `schema`, returning the ordered
/// `(column_names, column_indices)` projection.
pub fn resolve_column_indices(
    schema: &Schema,
    requested: Option<&[String]>,
) -> Result<(Vec<String>, Vec<usize>), String> {
    if let Some(cols) = requested {
        if cols.is_empty() {
            return Err("columns must not be empty".to_string());
        }
        let mut names = Vec::with_capacity(cols.len());
        let mut indices = Vec::with_capacity(cols.len());
        for col in cols {
            let idx = schema
                .index_of(col)
                .map_err(|_| format!("Arrow column '{col}' not found in schema"))?;
            names.push(col.clone());
            indices.push(idx);
        }
        Ok((names, indices))
    } else {
        if schema.fields().is_empty() {
            return Err("Arrow source has no columns".to_string());
        }
        let names = schema.fields().iter().map(|f| f.name().clone()).collect();
        let indices = (0..schema.fields().len()).collect();
        Ok((names, indices))
    }
}

/// Project `batch` onto `indices` without reallocating when `indices` is the identity projection.
pub fn project_record_batch(
    batch: &RecordBatch,
    indices: &[usize],
) -> Result<RecordBatch, ArrowError> {
    if indices.len() == batch.num_columns()
        && indices.iter().enumerate().all(|(pos, &idx)| pos == idx)
    {
        return Ok(batch.clone());
    }
    batch.project(indices)
}

fn unpack_typed_dictionary<K>(array: &ArrayRef) -> Result<ArrayRef, ArrowError>
where
    K: ArrowDictionaryKeyType,
{
    let dict = array
        .as_any()
        .downcast_ref::<DictionaryArray<K>>()
        .ok_or_else(|| {
            ArrowError::CastError(format!(
                "failed to downcast DictionaryArray for data type {}",
                array.data_type()
            ))
        })?;
    let values = dict.values();
    let values_data = values.to_data();
    let values_len = values_data.len();
    let len = dict.len();
    let use_nulls = dict.null_count() > 0 || values_data.null_count() > 0;
    let mut mutable = MutableArrayData::try_new(vec![&values_data], use_nulls, len)?;
    let keys = dict.keys();
    for i in 0..len {
        if dict.is_null(i) {
            mutable.try_extend_nulls(1)?;
        } else {
            let key = keys.value(i).as_usize();
            if key >= values_len {
                return Err(ArrowError::InvalidArgumentError(format!(
                    "dictionary key {key} out of bounds for dictionary of length {values_len}"
                )));
            }
            mutable.try_extend(0, key, key + 1)?;
        }
    }
    Ok(make_array(mutable.freeze()))
}

fn unpack_dictionary_array(array: &ArrayRef) -> Result<ArrayRef, ArrowError> {
    let mut current = Arc::clone(array);
    while let DataType::Dictionary(key_type, _) = current.data_type() {
        current = match key_type.as_ref() {
            DataType::Int8 => unpack_typed_dictionary::<Int8Type>(&current)?,
            DataType::Int16 => unpack_typed_dictionary::<Int16Type>(&current)?,
            DataType::Int32 => unpack_typed_dictionary::<Int32Type>(&current)?,
            DataType::Int64 => unpack_typed_dictionary::<Int64Type>(&current)?,
            DataType::UInt8 => unpack_typed_dictionary::<UInt8Type>(&current)?,
            DataType::UInt16 => unpack_typed_dictionary::<UInt16Type>(&current)?,
            DataType::UInt32 => unpack_typed_dictionary::<UInt32Type>(&current)?,
            DataType::UInt64 => unpack_typed_dictionary::<UInt64Type>(&current)?,
            other => {
                return Err(ArrowError::NotYetImplemented(format!(
                    "unsupported Arrow dictionary key type {other}"
                )));
            }
        };
    }
    Ok(current)
}

/// Unpack any top-level `DataType::Dictionary` columns in `batch` into their underlying value arrays.
///
/// Returns `batch.clone()` with zero allocations when no column uses dictionary encoding.
pub fn unpack_dictionary_batch(batch: &RecordBatch) -> Result<RecordBatch, ArrowError> {
    let schema = batch.schema();
    if !schema
        .fields()
        .iter()
        .any(|f| matches!(f.data_type(), DataType::Dictionary(_, _)))
    {
        return Ok(batch.clone());
    }
    let mut fields = Vec::with_capacity(schema.fields().len());
    let mut columns = Vec::with_capacity(batch.num_columns());
    for (field, col) in schema.fields().iter().zip(batch.columns().iter()) {
        if matches!(field.data_type(), DataType::Dictionary(_, _)) {
            let unpacked = unpack_dictionary_array(col)?;
            let new_field = Field::new(
                field.name(),
                unpacked.data_type().clone(),
                field.is_nullable() || unpacked.null_count() > 0,
            )
            .with_metadata(field.metadata().clone());
            fields.push(new_field);
            columns.push(unpacked);
        } else {
            fields.push((**field).clone());
            columns.push(Arc::clone(col));
        }
    }
    let new_schema = Arc::new(Schema::new_with_metadata(fields, schema.metadata().clone()));
    RecordBatch::try_new_with_options(
        new_schema,
        columns,
        &RecordBatchOptions::new().with_row_count(Some(batch.num_rows())),
    )
}

#[cfg(feature = "pyo3")]
fn import_stream_capsule(capsule: &Bound<'_, PyCapsule>) -> PyResult<ArrowFfiInput> {
    let raw_ptr = capsule
        .pointer_checked(Some(ARROW_ARRAY_STREAM_CAPSULE_NAME))
        .map_err(|err| {
            PyValueError::new_err(format!(
                "expected 'arrow_array_stream' PyCapsule from Arrow C Stream Interface: {err}"
            ))
        })?;
    let stream_ptr = raw_ptr
        .as_ptr()
        .cast::<arrow_array::ffi_stream::FFI_ArrowArrayStream>();
    if !stream_ptr.is_aligned() {
        return Err(PyValueError::new_err(
            "arrow_array_stream PyCapsule pointer is not properly aligned",
        ));
    }
    // SAFETY: `capsule` is verified by name (`"arrow_array_stream"`), non-null, and aligned.
    // `RecordBatchStreamReader::from_raw` moves the `FFI_ArrowArrayStream` out via
    // `std::ptr::replace(..., FFI_ArrowArrayStream::empty())`, marking the capsule's release
    // callback NULL so Python's capsule destructor will not double-release it.
    let reader = unsafe { RecordBatchStreamReader::from_raw(stream_ptr) }.map_err(|err| {
        PyValueError::new_err(format!("failed to import Arrow C stream capsule: {err}"))
    })?;
    Ok(ArrowFfiInput::from_stream(reader))
}

#[cfg(feature = "pyo3")]
fn import_array_capsules(
    schema_capsule: &Bound<'_, PyCapsule>,
    array_capsule: &Bound<'_, PyCapsule>,
) -> PyResult<ArrowFfiInput> {
    let raw_schema = schema_capsule
        .pointer_checked(Some(ARROW_SCHEMA_CAPSULE_NAME))
        .map_err(|err| {
            PyValueError::new_err(format!(
                "expected 'arrow_schema' PyCapsule in Arrow C array pair: {err}"
            ))
        })?;
    let raw_array = array_capsule
        .pointer_checked(Some(ARROW_ARRAY_CAPSULE_NAME))
        .map_err(|err| {
            PyValueError::new_err(format!(
                "expected 'arrow_array' PyCapsule in Arrow C array pair: {err}"
            ))
        })?;

    let schema_ptr = raw_schema.as_ptr().cast::<FFI_ArrowSchema>();
    let array_ptr = raw_array.as_ptr().cast::<FFI_ArrowArray>();
    if !schema_ptr.is_aligned() || !array_ptr.is_aligned() {
        return Err(PyValueError::new_err(
            "Arrow C array PyCapsule pointers are not properly aligned",
        ));
    }

    // SAFETY: `schema_capsule` is validated by name (`"arrow_schema"`), non-null, and aligned.
    // We only borrow `&FFI_ArrowSchema` to parse metadata/fields and leave ownership with the
    // Python capsule destructor.
    let field = unsafe {
        let ffi_schema = &*schema_ptr;
        if ffi_schema.release().is_none() {
            return Err(PyValueError::new_err(
                "arrow_schema PyCapsule has already been released",
            ));
        }
        Field::try_from(ffi_schema)
    }
    .map_err(|err| PyValueError::new_err(format!("failed to import Arrow C schema: {err}")))?;

    let DataType::Struct(fields) = field.data_type().clone() else {
        return Err(PyValueError::new_err(format!(
            "Arrow C array must have a top-level Struct schema (RecordBatch), got {}",
            field.data_type()
        )));
    };
    let schema = Arc::new(Schema::new(fields.clone()).with_metadata(field.metadata().clone()));

    // SAFETY: `array_capsule` is validated by name (`"arrow_array"`), non-null, and aligned.
    // `FFI_ArrowArray::from_raw` moves the struct out and zeroes `release` in place so the
    // Python capsule destructor becomes a no-op.
    let ffi_array = unsafe { FFI_ArrowArray::from_raw(array_ptr) };
    if ffi_array.is_released() {
        return Err(PyValueError::new_err(
            "arrow_array PyCapsule has already been released",
        ));
    }

    // SAFETY: `ffi_array` was moved out of a valid `arrow_array` capsule matching `fields`.
    let array_data = unsafe { from_ffi_and_data_type(ffi_array, DataType::Struct(fields)) }
        .map_err(|err| PyValueError::new_err(format!("failed to import Arrow C array: {err}")))?;

    let row_count = array_data.len();
    let columns = StructArray::from(array_data).into_parts().1;
    let batch = RecordBatch::try_new_with_options(
        schema,
        columns,
        &RecordBatchOptions::new().with_row_count(Some(row_count)),
    )
    .map_err(|err| {
        PyValueError::new_err(format!(
            "failed to construct RecordBatch from Arrow C array: {err}"
        ))
    })?;
    Ok(ArrowFfiInput::from_batch(batch))
}

/// Attempt to extract an [`ArrowFfiInput`] from a Python object implementing the Arrow PyCapsule
/// Interface (`__arrow_c_stream__`, `__arrow_c_array__`), a raw `arrow_array_stream` `PyCapsule`,
/// or a `(arrow_schema, arrow_array)` `PyCapsule` 2-tuple.
///
/// Returns `Ok(None)` when `obj` does not expose any Arrow C Data Interface surface so callers
/// can fall back cleanly to raw IPC byte buffers or other supported inputs.
#[cfg(feature = "pyo3")]
pub fn try_extract_arrow_ffi(
    py: Python<'_>,
    obj: &Bound<'_, PyAny>,
) -> PyResult<Option<ArrowFfiInput>> {
    if let Ok(capsule) = obj.cast::<PyCapsule>() {
        if capsule.is_valid_checked(Some(ARROW_ARRAY_STREAM_CAPSULE_NAME)) {
            return import_stream_capsule(capsule).map(Some);
        }
        if capsule.is_valid_checked(Some(ARROW_ARRAY_CAPSULE_NAME))
            || capsule.is_valid_checked(Some(ARROW_SCHEMA_CAPSULE_NAME))
        {
            return Err(PyValueError::new_err(
                "single 'arrow_array' or 'arrow_schema' PyCapsule must be passed as a (arrow_schema, arrow_array) tuple",
            ));
        }
        return Ok(None);
    }

    if let Ok(pair) = obj.cast::<PyTuple>()
        && pair.len() == 2
        && let (Ok(first), Ok(second)) = (pair.get_item(0), pair.get_item(1))
        && let (Ok(schema_cap), Ok(array_cap)) =
            (first.cast::<PyCapsule>(), second.cast::<PyCapsule>())
        && schema_cap.is_valid_checked(Some(ARROW_SCHEMA_CAPSULE_NAME))
        && array_cap.is_valid_checked(Some(ARROW_ARRAY_CAPSULE_NAME))
    {
        return import_array_capsules(schema_cap, array_cap).map(Some);
    }

    let stream_attr = pyo3::intern!(py, "__arrow_c_stream__");
    if obj.hasattr(stream_attr)? {
        let capsule_obj = obj.call_method0(stream_attr)?;
        let capsule = capsule_obj.cast::<PyCapsule>().map_err(|_| {
            PyValueError::new_err("__arrow_c_stream__() did not return a PyCapsule")
        })?;
        return import_stream_capsule(capsule).map(Some);
    }

    let array_attr = pyo3::intern!(py, "__arrow_c_array__");
    if obj.hasattr(array_attr)? {
        let pair_obj = obj.call_method0(array_attr)?;
        let pair = pair_obj.cast::<PyTuple>().map_err(|_| {
            PyValueError::new_err(
                "__arrow_c_array__() did not return a (arrow_schema, arrow_array) tuple",
            )
        })?;
        if pair.len() != 2 {
            return Err(PyValueError::new_err(
                "__arrow_c_array__() must return a 2-tuple of (arrow_schema, arrow_array) PyCapsules",
            ));
        }
        let first = pair.get_item(0)?;
        let second = pair.get_item(1)?;
        let schema_cap = first
            .cast::<PyCapsule>()
            .map_err(|_| PyValueError::new_err("__arrow_c_array__()[0] is not a PyCapsule"))?;
        let array_cap = second
            .cast::<PyCapsule>()
            .map_err(|_| PyValueError::new_err("__arrow_c_array__()[1] is not a PyCapsule"))?;
        return import_array_capsules(schema_cap, array_cap).map(Some);
    }

    Ok(None)
}
