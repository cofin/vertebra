//! Single-pass Arrow IPC validation, decoding, and zero-copy slice carriers.

use std::collections::HashMap;
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use arrow_array::{RecordBatch, RecordBatchIterator, RecordBatchReader};
use arrow_buffer::Buffer as ArrowBuffer;
use arrow_ipc::reader::RecordBatchDecoder;

use super::cursor::ArrowBacking;

pub(super) const IPC_CONTINUATION_MARKER: [u8; 4] = [0xFF; 4];

#[inline]
fn read_ipc_meta_header(payload: &[u8], mut pos: usize) -> Result<(usize, usize), String> {
    if payload.len().saturating_sub(pos) < 4 {
        return Err("corrupt Arrow IPC stream: truncated message length".to_string());
    }
    let mut word = [0u8; 4];
    word.copy_from_slice(&payload[pos..pos + 4]);
    pos += 4;
    if word == IPC_CONTINUATION_MARKER {
        if payload.len() - pos < 4 {
            return Err("corrupt Arrow IPC stream: truncated continuation length".to_string());
        }
        word.copy_from_slice(&payload[pos..pos + 4]);
        pos += 4;
    }
    let raw_meta_len = i32::from_le_bytes(word);
    if raw_meta_len == 0 {
        return Ok((pos, 0));
    }
    let meta_len = usize::try_from(raw_meta_len).map_err(|_| {
        format!("invalid Arrow IPC stream: negative metadata length {raw_meta_len}")
    })?;
    if payload.len() - pos < meta_len {
        return Err("corrupt Arrow IPC stream: truncated message metadata".to_string());
    }
    Ok((pos, meta_len))
}

#[inline]
fn read_ipc_message_body_len(meta: &[u8]) -> Result<usize, String> {
    const VT_BODYLENGTH: usize = arrow_ipc::Message::VT_BODYLENGTH as usize;

    if meta.len() < 4 {
        return Err("corrupt Arrow IPC stream: truncated message root offset".to_string());
    }
    let table_pos = u32::from_le_bytes([meta[0], meta[1], meta[2], meta[3]]) as usize;
    let table_hdr_end = table_pos
        .checked_add(4)
        .ok_or_else(|| "corrupt Arrow IPC stream: message table offset overflow".to_string())?;
    if table_hdr_end > meta.len() {
        return Err("corrupt Arrow IPC stream: message table offset out of bounds".to_string());
    }
    let vtable_rel = i32::from_le_bytes([
        meta[table_pos],
        meta[table_pos + 1],
        meta[table_pos + 2],
        meta[table_pos + 3],
    ]);
    let vtable_pos_i128 = (table_pos as i128)
        .checked_sub(i128::from(vtable_rel))
        .ok_or_else(|| "corrupt Arrow IPC stream: vtable offset overflow".to_string())?;
    let vtable_pos = usize::try_from(vtable_pos_i128)
        .map_err(|_| "corrupt Arrow IPC stream: negative vtable offset".to_string())?;
    let vtable_hdr_end = vtable_pos
        .checked_add(4)
        .ok_or_else(|| "corrupt Arrow IPC stream: vtable header overflow".to_string())?;
    if vtable_hdr_end > meta.len() {
        return Err("corrupt Arrow IPC stream: vtable offset out of bounds".to_string());
    }
    let vtable_len = u16::from_le_bytes([meta[vtable_pos], meta[vtable_pos + 1]]) as usize;
    let table_len = u16::from_le_bytes([meta[vtable_pos + 2], meta[vtable_pos + 3]]) as usize;
    if vtable_len < 4
        || vtable_pos
            .checked_add(vtable_len)
            .is_none_or(|end| end > meta.len())
        || table_pos
            .checked_add(table_len)
            .is_none_or(|end| end > meta.len())
    {
        return Err("corrupt Arrow IPC stream: invalid message vtable or table bounds".to_string());
    }
    if VT_BODYLENGTH + 2 > vtable_len {
        return Ok(0);
    }
    let field_rel = u16::from_le_bytes([
        meta[vtable_pos + VT_BODYLENGTH],
        meta[vtable_pos + VT_BODYLENGTH + 1],
    ]) as usize;
    if field_rel == 0 {
        return Ok(0);
    }
    let field_pos = table_pos
        .checked_add(field_rel)
        .ok_or_else(|| "corrupt Arrow IPC stream: bodyLength offset overflow".to_string())?;
    let field_end = field_pos
        .checked_add(8)
        .ok_or_else(|| "corrupt Arrow IPC stream: bodyLength end overflow".to_string())?;
    if field_end > meta.len() {
        return Err("corrupt Arrow IPC stream: bodyLength field out of bounds".to_string());
    }
    let raw_body_len = i64::from_le_bytes([
        meta[field_pos],
        meta[field_pos + 1],
        meta[field_pos + 2],
        meta[field_pos + 3],
        meta[field_pos + 4],
        meta[field_pos + 5],
        meta[field_pos + 6],
        meta[field_pos + 7],
    ]);
    usize::try_from(raw_body_len).map_err(|_| {
        format!("corrupt Arrow IPC stream: negative message body length {raw_body_len}")
    })
}

pub(super) fn scan_ipc_frame_bounds(payload: &[u8]) -> Result<(), String> {
    if payload.is_empty() {
        return Err("invalid Arrow IPC stream: empty stream".to_string());
    }
    let mut pos = 0usize;
    let mut frame_count = 0usize;
    while pos < payload.len() {
        let (meta_start, meta_len) = read_ipc_meta_header(payload, pos)?;
        if meta_len == 0 {
            break;
        }
        let meta_end = meta_start + meta_len;
        let body_len = read_ipc_message_body_len(&payload[meta_start..meta_end])?;
        if payload.len() - meta_end < body_len {
            return Err("corrupt Arrow IPC stream: truncated message body".to_string());
        }
        frame_count += 1;
        pos = meta_end + body_len;
    }
    if frame_count == 0 {
        return Err("invalid Arrow IPC stream: missing schema message".to_string());
    }
    Ok(())
}

pub(super) fn parse_ipc_schema_frame(payload: &[u8]) -> Result<(CompiledIpcLayout, usize), String> {
    if payload.is_empty() {
        return Err("invalid Arrow IPC stream: empty stream".to_string());
    }
    let (meta_start, meta_len) = read_ipc_meta_header(payload, 0)?;
    if meta_len == 0 {
        return Err("invalid Arrow IPC stream: missing schema message".to_string());
    }
    let meta_end = meta_start + meta_len;
    let message = arrow_ipc::root_as_message(&payload[meta_start..meta_end])
        .map_err(|e| format!("invalid Arrow IPC stream: {e:?}"))?;
    if message.header_type() != arrow_ipc::MessageHeader::Schema {
        return Err(format!(
            "invalid Arrow IPC stream: expected Schema header first, got {:?}",
            message.header_type()
        ));
    }
    let ipc_schema = message
        .header_as_schema()
        .ok_or_else(|| "invalid Arrow IPC stream: missing schema header".to_string())?;
    let body_len = usize::try_from(message.bodyLength()).map_err(|_| {
        format!(
            "corrupt Arrow IPC stream: negative message body length {}",
            message.bodyLength()
        )
    })?;
    if payload.len() - meta_end < body_len {
        return Err("corrupt Arrow IPC stream: truncated message body".to_string());
    }
    let layout = CompiledIpcLayout::compile(ipc_schema)?;
    Ok((layout, meta_end + body_len))
}

pub(super) fn parse_ipc_schema_only(payload: &[u8]) -> Result<arrow_schema::SchemaRef, String> {
    let (layout, _) = parse_ipc_schema_frame(payload)?;
    Ok(layout.schema)
}

type IpcArrowError = arrow_schema::ArrowError;
type IpcBatchResult = Result<arrow_array::RecordBatch, IpcArrowError>;

#[inline]
fn ipc_range_within_body(offset: i64, length: i64, body_len: usize) -> bool {
    match (usize::try_from(offset), usize::try_from(length)) {
        (Ok(offset), Ok(length)) => offset
            .checked_add(length)
            .is_some_and(|end| end <= body_len),
        _ => false,
    }
}

/// Rejects record-batch metadata whose buffers fall outside the message body or whose field
/// nodes carry negative, overflowing, or inconsistent counts, which `arrow-ipc` slices without
/// checking.
fn validate_arrow_ipc_batch_ranges(
    batch: &arrow_ipc::RecordBatch<'_>,
    body_len: usize,
) -> Result<(), String> {
    if usize::try_from(batch.length()).is_err() {
        return Err(format!(
            "corrupt Arrow IPC stream: invalid record batch length {}",
            batch.length()
        ));
    }
    if let Some(buffers) = batch.buffers() {
        for (index, buffer) in buffers.iter().enumerate() {
            if !ipc_range_within_body(buffer.offset(), buffer.length(), body_len) {
                return Err(format!(
                    "corrupt Arrow IPC stream: buffer {index} (offset {}, length {}) exceeds message body length {body_len}",
                    buffer.offset(),
                    buffer.length()
                ));
            }
        }
    }
    if let Some(nodes) = batch.nodes() {
        for (index, node) in nodes.iter().enumerate() {
            let valid = match (
                usize::try_from(node.length()),
                usize::try_from(node.null_count()),
            ) {
                (Ok(node_len), Ok(null_count)) => null_count <= node_len,
                _ => false,
            };
            if !valid {
                return Err(format!(
                    "corrupt Arrow IPC stream: field node {index} has invalid length {} or null count {}",
                    node.length(),
                    node.null_count()
                ));
            }
        }
    }
    Ok(())
}

#[inline]
fn ipc_int_byte_width(int: Option<arrow_ipc::Int<'_>>, default: i64) -> i64 {
    match int.map(|int| int.bitWidth()) {
        Some(8) => 1,
        Some(16) => 2,
        Some(32) => 4,
        Some(64) => 8,
        Some(_) => 1,
        None => default,
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum IpcFieldRole {
    Plain,
    DictionaryValues,
    RunEnds,
}

#[derive(Clone, Copy)]
enum LayoutOp {
    NoBuffers,
    SkipBuffers(u8),
    FixedSize {
        element_width: usize,
        trailing_buffers: u8,
        label: &'static str,
    },
    TypedBuffer {
        width: i64,
        trailing_buffers: u8,
        label: &'static str,
    },
    ListView {
        width: i64,
    },
    VariadicView,
    Union {
        dense: bool,
    },
}

pub(super) struct CompiledIpcLayout {
    schema: arrow_schema::SchemaRef,
    root_ops: Vec<LayoutOp>,
    dict_ops: HashMap<i64, Vec<LayoutOp>>,
}

impl CompiledIpcLayout {
    fn compile(ipc_schema: arrow_ipc::Schema<'_>) -> Result<Self, String> {
        let mut root_ops = Vec::new();
        let mut dict_ops = HashMap::new();
        for field in ipc_schema.fields().into_iter().flatten() {
            Self::compile_field(&mut root_ops, &mut dict_ops, &field, IpcFieldRole::Plain)?;
        }
        let schema = match catch_unwind(AssertUnwindSafe(|| {
            arrow_ipc::convert::try_fb_to_schema(ipc_schema)
        })) {
            Ok(Ok(schema)) => Arc::new(schema),
            Ok(Err(err)) => return Err(format!("invalid Arrow IPC stream: {err}")),
            Err(payload) => {
                return Err(format!(
                    "invalid Arrow IPC stream: schema decoder panicked: {}",
                    ipc_panic_message(payload.as_ref())
                ));
            }
        };
        Ok(Self {
            schema,
            root_ops,
            dict_ops,
        })
    }

    fn compile_children(
        ops: &mut Vec<LayoutOp>,
        dict_ops: &mut HashMap<i64, Vec<LayoutOp>>,
        field: &arrow_ipc::Field<'_>,
    ) -> Result<(), String> {
        for child in field.children().into_iter().flatten() {
            Self::compile_field(ops, dict_ops, &child, IpcFieldRole::Plain)?;
        }
        Ok(())
    }

    fn compile_field(
        ops: &mut Vec<LayoutOp>,
        dict_ops: &mut HashMap<i64, Vec<LayoutOp>>,
        field: &arrow_ipc::Field<'_>,
        role: IpcFieldRole,
    ) -> Result<(), String> {
        use arrow_ipc::Type;

        if role != IpcFieldRole::DictionaryValues
            && let Some(dictionary) = field.dictionary()
        {
            let width = ipc_int_byte_width(dictionary.indexType(), 4);
            ops.push(LayoutOp::TypedBuffer {
                width,
                trailing_buffers: 0,
                label: "dictionary key",
            });
            let mut value_ops = Vec::new();
            Self::compile_field(
                &mut value_ops,
                dict_ops,
                field,
                IpcFieldRole::DictionaryValues,
            )?;
            dict_ops.insert(dictionary.id(), value_ops);
            return Ok(());
        }
        match field.type_type() {
            Type::Null => ops.push(LayoutOp::NoBuffers),
            Type::Utf8 | Type::Binary => ops.push(LayoutOp::TypedBuffer {
                width: 4,
                trailing_buffers: 1,
                label: "offset",
            }),
            Type::LargeUtf8 | Type::LargeBinary => ops.push(LayoutOp::TypedBuffer {
                width: 8,
                trailing_buffers: 1,
                label: "offset",
            }),
            Type::Utf8View | Type::BinaryView => ops.push(LayoutOp::VariadicView),
            Type::List | Type::Map => {
                ops.push(LayoutOp::TypedBuffer {
                    width: 4,
                    trailing_buffers: 0,
                    label: "offset",
                });
                Self::compile_children(ops, dict_ops, field)?;
            }
            Type::LargeList => {
                ops.push(LayoutOp::TypedBuffer {
                    width: 8,
                    trailing_buffers: 0,
                    label: "offset",
                });
                Self::compile_children(ops, dict_ops, field)?;
            }
            Type::ListView => {
                ops.push(LayoutOp::ListView { width: 4 });
                Self::compile_children(ops, dict_ops, field)?;
            }
            Type::LargeListView => {
                ops.push(LayoutOp::ListView { width: 8 });
                Self::compile_children(ops, dict_ops, field)?;
            }
            Type::FixedSizeList => {
                let raw_width = field
                    .type_as_fixed_size_list()
                    .map(|list| list.listSize())
                    .unwrap_or(0);
                let element_width = usize::try_from(raw_width).map_err(|_| {
                    format!(
                        "invalid Arrow IPC stream: field {:?} declares negative fixed size {raw_width}",
                        field.name().unwrap_or_default()
                    )
                })?;
                ops.push(LayoutOp::FixedSize {
                    element_width,
                    trailing_buffers: 0,
                    label: "fixed-size list",
                });
                Self::compile_children(ops, dict_ops, field)?;
            }
            Type::FixedSizeBinary => {
                let raw_width = field
                    .type_as_fixed_size_binary()
                    .map(|binary| binary.byteWidth())
                    .unwrap_or(0);
                let element_width = usize::try_from(raw_width).map_err(|_| {
                    format!(
                        "invalid Arrow IPC stream: field {:?} declares negative fixed size {raw_width}",
                        field.name().unwrap_or_default()
                    )
                })?;
                ops.push(LayoutOp::FixedSize {
                    element_width,
                    trailing_buffers: 1,
                    label: "fixed-size binary",
                });
            }
            Type::Struct_ => {
                ops.push(LayoutOp::SkipBuffers(1));
                Self::compile_children(ops, dict_ops, field)?;
            }
            Type::RunEndEncoded => {
                ops.push(LayoutOp::NoBuffers);
                let mut child_role = IpcFieldRole::RunEnds;
                for child in field.children().into_iter().flatten() {
                    Self::compile_field(ops, dict_ops, &child, child_role)?;
                    child_role = IpcFieldRole::Plain;
                }
            }
            Type::Union => {
                let dense = field
                    .type_as_union()
                    .is_some_and(|union| union.mode() == arrow_ipc::UnionMode::Dense);
                ops.push(LayoutOp::Union { dense });
                Self::compile_children(ops, dict_ops, field)?;
            }
            Type::Int if role == IpcFieldRole::RunEnds => {
                let width = ipc_int_byte_width(field.type_as_int(), 1);
                ops.push(LayoutOp::TypedBuffer {
                    width,
                    trailing_buffers: 0,
                    label: "run end",
                });
            }
            _ => ops.push(LayoutOp::SkipBuffers(2)),
        }
        Ok(())
    }
}

#[inline]
fn skip_ipc_buffers<'a, B>(buffers: &mut B, count: usize) -> bool
where
    B: Iterator<Item = &'a arrow_ipc::Buffer>,
{
    for _ in 0..count {
        if buffers.next().is_none() {
            return false;
        }
    }
    true
}

/// Compressed buffers are skipped: this build of `arrow-ipc` has no codecs and rejects
/// every non-empty compressed buffer before interpreting it.
#[inline]
fn check_ipc_typed_buffer<'a, B>(
    buffers: &mut B,
    compressed: bool,
    width: i64,
    label: &str,
) -> Result<bool, String>
where
    B: Iterator<Item = &'a arrow_ipc::Buffer>,
{
    let Some(buffer) = buffers.next() else {
        return Ok(false);
    };
    if !compressed && buffer.length() % width != 0 {
        return Err(format!(
            "corrupt Arrow IPC stream: {label} buffer length {} is not a multiple of {width} bytes",
            buffer.length()
        ));
    }
    Ok(true)
}

#[inline]
fn check_ipc_union_buffer<'a, B>(
    buffers: &mut B,
    compressed: bool,
    rows: i64,
    width: i64,
    label: &str,
) -> Result<bool, String>
where
    B: Iterator<Item = &'a arrow_ipc::Buffer>,
{
    let Some(buffer) = buffers.next() else {
        return Ok(false);
    };
    if rows == 0 {
        return Ok(true);
    }
    if compressed {
        return Err(
            "invalid Arrow IPC stream: compressed union columns are not supported".to_string(),
        );
    }
    let required = usize::try_from(rows)
        .ok()
        .and_then(|rows| rows.checked_mul(width as usize));
    let buf_len = usize::try_from(buffer.length()).ok();
    if required.is_none_or(|required| buf_len.is_none_or(|len| len < required))
        || buffer.offset() % width != 0
    {
        return Err(format!(
            "corrupt Arrow IPC stream: union {label} buffer (offset {}, length {}) cannot hold {rows} rows",
            buffer.offset(),
            buffer.length()
        ));
    }
    Ok(true)
}

/// Validates one record batch against a pre-compiled `LayoutOp` sequence, rejecting buffer shapes
/// and length overflows that `arrow-ipc` and `arrow-data` assert on instead of returning an error.
fn validate_compiled_batch_layout(
    batch: &arrow_ipc::RecordBatch<'_>,
    ops: &[LayoutOp],
    version: arrow_ipc::MetadataVersion,
) -> Result<(), String> {
    let mut nodes = batch.nodes().into_iter().flatten();
    let mut buffers = batch.buffers().into_iter().flatten();
    let mut variadic_counts = batch.variadicBufferCounts().into_iter().flatten();
    let legacy_union_validity = version < arrow_ipc::MetadataVersion::V5;
    let compressed = batch.compression().is_some();

    for &op in ops {
        let Some(node) = nodes.next() else {
            break;
        };
        match op {
            LayoutOp::NoBuffers => {}
            LayoutOp::SkipBuffers(count) => {
                if !skip_ipc_buffers(&mut buffers, usize::from(count)) {
                    break;
                }
            }
            LayoutOp::FixedSize {
                element_width,
                trailing_buffers,
                label,
            } => {
                let node_len = usize::try_from(node.length()).map_err(|_| {
                    format!(
                        "corrupt Arrow IPC stream: {label} length {} overflows usize",
                        node.length()
                    )
                })?;
                if node_len.checked_mul(element_width).is_none() {
                    return Err(format!(
                        "corrupt Arrow IPC stream: {label} length {node_len} * width {element_width} overflows usize"
                    ));
                }
                if !skip_ipc_buffers(&mut buffers, 1 + usize::from(trailing_buffers)) {
                    break;
                }
            }
            LayoutOp::TypedBuffer {
                width,
                trailing_buffers,
                label,
            } => {
                if !skip_ipc_buffers(&mut buffers, 1)
                    || !check_ipc_typed_buffer(&mut buffers, compressed, width, label)?
                    || !skip_ipc_buffers(&mut buffers, usize::from(trailing_buffers))
                {
                    break;
                }
            }
            LayoutOp::ListView { width } => {
                if !skip_ipc_buffers(&mut buffers, 1)
                    || !check_ipc_typed_buffer(&mut buffers, compressed, width, "offset")?
                    || !check_ipc_typed_buffer(&mut buffers, compressed, width, "size")?
                {
                    break;
                }
            }
            LayoutOp::VariadicView => {
                let Some(count) = variadic_counts
                    .next()
                    .and_then(|count| usize::try_from(count).ok())
                else {
                    break;
                };
                if !skip_ipc_buffers(&mut buffers, 1)
                    || !check_ipc_typed_buffer(&mut buffers, compressed, 16, "view")?
                    || !skip_ipc_buffers(&mut buffers, count)
                {
                    break;
                }
            }
            LayoutOp::Union { dense } => {
                if legacy_union_validity && !skip_ipc_buffers(&mut buffers, 1) {
                    break;
                }
                if !check_ipc_union_buffer(&mut buffers, compressed, node.length(), 1, "type id")? {
                    break;
                }
                if dense
                    && !check_ipc_union_buffer(
                        &mut buffers,
                        compressed,
                        node.length(),
                        4,
                        "offset",
                    )?
                {
                    break;
                }
            }
        }
    }
    Ok(())
}

pub(super) fn ipc_panic_message(payload: &(dyn std::any::Any + Send)) -> &str {
    payload
        .downcast_ref::<&str>()
        .copied()
        .or_else(|| payload.downcast_ref::<String>().map(String::as_str))
        .unwrap_or("unknown panic")
}

/// Zero-copy single-pass Arrow IPC batch iterator that parses each message FlatBuffer once,
/// validates buffer ranges and compiled field layouts, and runs decoding inside `catch_unwind`.
pub(super) struct SinglePassIpcBatches {
    pub(super) buffer: ArrowBuffer,
    pub(super) pos: usize,
    pub(super) layout: CompiledIpcLayout,
    pub(super) dictionaries_by_id: HashMap<i64, arrow_array::ArrayRef>,
    pub(super) validated_flag: Option<Arc<AtomicBool>>,
    pub(super) poisoned: bool,
}

impl SinglePassIpcBatches {
    pub(super) fn decode_next_batch(&mut self) -> Result<Option<RecordBatch>, IpcArrowError> {
        loop {
            let slice = self.buffer.as_slice();
            if self.pos >= slice.len() {
                if let Some(ref flag) = self.validated_flag {
                    flag.store(true, Ordering::Release);
                }
                return Ok(None);
            }
            let (meta_start, meta_len) =
                read_ipc_meta_header(slice, self.pos).map_err(IpcArrowError::IpcError)?;
            if meta_len == 0 {
                self.pos = slice.len();
                if let Some(ref flag) = self.validated_flag {
                    flag.store(true, Ordering::Release);
                }
                return Ok(None);
            }
            let meta_end = meta_start + meta_len;
            let message =
                arrow_ipc::root_as_message(&slice[meta_start..meta_end]).map_err(|e| {
                    IpcArrowError::ParseError(format!("invalid Arrow IPC message: {e:?}"))
                })?;
            let body_len = usize::try_from(message.bodyLength()).map_err(|_| {
                IpcArrowError::IpcError(format!(
                    "corrupt Arrow IPC stream: negative message body length {}",
                    message.bodyLength()
                ))
            })?;
            if slice.len() - meta_end < body_len {
                return Err(IpcArrowError::IpcError(
                    "corrupt Arrow IPC stream: truncated message body".to_string(),
                ));
            }
            let body_end = meta_end + body_len;
            self.pos = body_end;
            let version = message.version();
            let raw_body = self.buffer.slice_with_length(meta_end, body_len);
            let body = if !raw_body.is_empty() && ((raw_body.as_ptr() as usize) & 7) != 0 {
                ArrowBuffer::from_slice_ref(raw_body.as_slice())
            } else {
                raw_body
            };
            match message.header_type() {
                arrow_ipc::MessageHeader::RecordBatch => {
                    let batch = message.header_as_record_batch().ok_or_else(|| {
                        IpcArrowError::IpcError(
                            "invalid Arrow IPC stream: missing record batch header".to_string(),
                        )
                    })?;
                    validate_arrow_ipc_batch_ranges(&batch, body_len)
                        .map_err(IpcArrowError::IpcError)?;
                    validate_compiled_batch_layout(&batch, &self.layout.root_ops, version)
                        .map_err(IpcArrowError::IpcError)?;
                    let record_batch = RecordBatchDecoder::try_new(
                        &body,
                        batch,
                        Arc::clone(&self.layout.schema),
                        &self.dictionaries_by_id,
                        &version,
                    )?
                    .with_require_alignment(false)
                    .read_record_batch()?;
                    return Ok(Some(record_batch));
                }
                arrow_ipc::MessageHeader::DictionaryBatch => {
                    let dict = message.header_as_dictionary_batch().ok_or_else(|| {
                        IpcArrowError::IpcError(
                            "invalid Arrow IPC stream: missing dictionary batch header".to_string(),
                        )
                    })?;
                    if let Some(batch) = dict.data() {
                        validate_arrow_ipc_batch_ranges(&batch, body_len)
                            .map_err(IpcArrowError::IpcError)?;
                        if let Some(ops) = self.layout.dict_ops.get(&dict.id()) {
                            validate_compiled_batch_layout(&batch, ops, version)
                                .map_err(IpcArrowError::IpcError)?;
                        }
                    }
                    arrow_ipc::reader::read_dictionary(
                        &body,
                        dict,
                        self.layout.schema.as_ref(),
                        &mut self.dictionaries_by_id,
                        &version,
                    )?;
                }
                arrow_ipc::MessageHeader::Schema => {
                    return Err(IpcArrowError::IpcError(
                        "invalid Arrow IPC stream: unexpected Schema message after stream header"
                            .to_string(),
                    ));
                }
                other => {
                    return Err(IpcArrowError::ParseError(format!(
                        "unsupported Arrow IPC message header: {other:?}"
                    )));
                }
            }
        }
    }
}

impl Iterator for SinglePassIpcBatches {
    type Item = IpcBatchResult;

    fn next(&mut self) -> Option<Self::Item> {
        if self.poisoned {
            return None;
        }
        match catch_unwind(AssertUnwindSafe(|| self.decode_next_batch())) {
            Ok(Ok(Some(batch))) => Some(Ok(batch)),
            Ok(Ok(None)) => None,
            Ok(Err(err)) => {
                self.poisoned = true;
                Some(Err(err))
            }
            Err(payload) => {
                self.poisoned = true;
                Some(Err(IpcArrowError::IpcError(format!(
                    "decoder panicked: {}",
                    ipc_panic_message(payload.as_ref())
                ))))
            }
        }
    }
}

pub(super) type GuardedIpcReader = RecordBatchIterator<SinglePassIpcBatches>;

pub(super) fn open_single_pass_ipc_stream(
    buffer: ArrowBuffer,
    skip_frame_scan: bool,
    validated_flag: Option<Arc<AtomicBool>>,
) -> Result<GuardedIpcReader, String> {
    if !skip_frame_scan {
        scan_ipc_frame_bounds(buffer.as_slice())?;
    }
    let (layout, pos) = parse_ipc_schema_frame(buffer.as_slice())?;
    let schema = Arc::clone(&layout.schema);
    Ok(RecordBatchIterator::new(
        SinglePassIpcBatches {
            buffer,
            pos,
            layout,
            dictionaries_by_id: HashMap::new(),
            validated_flag,
            poisoned: false,
        },
        schema,
    ))
}

#[derive(Clone, Debug)]
pub(super) struct OwnedArrowIpcSlice {
    pub(super) backing: ArrowBacking,
    pub(super) start: usize,
    pub(super) end: usize,
}

impl OwnedArrowIpcSlice {
    pub(super) fn try_new(backing: ArrowBacking, byte_len: usize) -> Result<Self, String> {
        let (start, end) = backing
            .checked_bounds(byte_len)
            .ok_or_else(|| "ArrowCursor byte_len overflow".to_string())?;
        let (ptr, total_len) = backing.as_const_ptr_and_len();
        if ptr.is_null() || total_len < end {
            return Err("ArrowCursor backing smaller than declared byte_len".to_string());
        }
        Ok(Self {
            backing,
            start,
            end,
        })
    }
}

impl AsRef<[u8]> for OwnedArrowIpcSlice {
    #[inline]
    fn as_ref(&self) -> &[u8] {
        match &self.backing {
            ArrowBacking::Bytes(bytes) => &bytes[self.start..self.end],
            ArrowBacking::Region(region) => {
                // SAFETY: `try_new` verified `start <= end <= region.len()`, `end <= isize::MAX`,
                // and a non-null `region.as_ptr()`; `Arc<ShmRegion>` pins the immutable mapping.
                let frame =
                    unsafe { core::slice::from_raw_parts(region.as_ptr().cast_const(), self.end) };
                &frame[self.start..self.end]
            }
            ArrowBacking::Capsule(cap) => {
                // SAFETY: `try_new` verified `start <= end <= cap.len`, `end <= isize::MAX`,
                // and a non-null `cap.ptr`; `Arc<CapsuleBacking>` pins the immutable mapping.
                let frame = unsafe { core::slice::from_raw_parts(cap.ptr.cast_const(), self.end) };
                &frame[self.start..self.end]
            }
        }
    }
}

pub(super) fn open_lazy_arrow_ipc_stream(
    carrier: OwnedArrowIpcSlice,
    skip_frame_scan: bool,
    validated_flag: Option<Arc<AtomicBool>>,
) -> Result<GuardedIpcReader, String> {
    let buffer = ArrowBuffer::from(bytes::Bytes::from_owner(carrier));
    open_single_pass_ipc_stream(buffer, skip_frame_scan, validated_flag)
}

pub(super) fn validate_and_summarize_ipc_bytes(
    payload: Arc<[u8]>,
) -> Result<(usize, Arc<[String]>), String> {
    let byte_len = payload.len();
    let carrier = OwnedArrowIpcSlice::try_new(ArrowBacking::Bytes(payload), byte_len)?;
    let reader = open_lazy_arrow_ipc_stream(carrier, false, None)?;
    let columns: Arc<[String]> = reader
        .schema()
        .fields()
        .iter()
        .map(|f| f.name().clone())
        .collect::<Vec<_>>()
        .into();
    let mut row_count = 0usize;
    for batch_res in reader {
        let batch = batch_res.map_err(|e| format!("corrupt Arrow IPC batch: {e}"))?;
        row_count = row_count
            .checked_add(batch.num_rows())
            .ok_or_else(|| "ArrowCursor row_count overflow".to_string())?;
    }
    Ok((row_count, columns))
}
