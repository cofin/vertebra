//! Encode database rows as arrays of named records without materializing Python objects.

use std::fmt;
use std::io::Write;

use base64::{display::Base64Display, engine::general_purpose::STANDARD};
use serde::de::{DeserializeSeed, Deserializer, MapAccess, SeqAccess, Visitor};
use serde_json::value::RawValue;
use uuid::Uuid;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WireOutputFormat {
    JsonBytes,
    MsgPackBytes,
}

/// Pure-Rust query projection mode shared by all SQL driver crates.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WireQuery {
    Rows(WireOutputFormat),
    JsonValue,
}

/// An encoded query outcome ready for delivery after Python reattaches.
/// Empty arrays can represent zero selected rows or a write affecting many rows.
#[derive(Debug)]
pub struct WireResult {
    pub payload: Result<Option<Vec<u8>>, String>,
    pub format: WireOutputFormat,
    pub row_count: u64,
}

#[cfg(feature = "pyo3")]
impl WireResult {
    pub fn into_response(
        self,
        py: pyo3::Python<'_>,
        status: u16,
    ) -> pyo3::PyResult<pyo3::Py<pyo3::PyAny>> {
        let Some(data) = self
            .payload
            .map_err(pyo3::exceptions::PyValueError::new_err)?
        else {
            return Ok(py.None());
        };
        Ok(
            crate::py_async::vec_to_raw_response(py, data, self.format, status, self.row_count)?
                .unbind(),
        )
    }
}

/// A single database value, borrowed only for the duration of a write.
#[derive(Debug, Clone, Copy, PartialEq)]
pub enum WireCell<'a> {
    Null,
    Bool(bool),
    I64(i64),
    U64(u64),
    F64(f64),
    Str(&'a str),
    Bytes(&'a [u8]),
    /// Already validated by the database or produced by a JSON encoder.
    RawJson(&'a [u8]),
    /// Untrusted text from a column or expression that claims to contain JSON.
    JsonText(&'a [u8]),
    Uuid([u8; 16]),
    DateIso(&'a str),
    DecimalStr(&'a str),
}

pub trait WireCellSink {
    fn write_cell(&mut self, col_idx: usize, cell: WireCell<'_>) -> Result<(), String>;
}

/// A rectangular result. Emit one cell per column in projection order.
pub trait RowWireEncoder {
    fn column_names(&self) -> &[String];

    fn column_count(&self) -> usize {
        self.column_names().len()
    }

    fn column_name(&self, idx: usize) -> &str {
        self.column_names()[idx].as_str()
    }

    fn row_count(&self) -> usize;

    fn encode_row(&self, row_idx: usize, sink: &mut dyn WireCellSink) -> Result<(), String>;

    fn encode_row_into<S: WireCellSink>(&self, row_idx: usize, sink: &mut S) -> Result<(), String> {
        self.encode_row(row_idx, sink)
    }
}

pub fn encode_rows<E: RowWireEncoder>(
    encoder: &E,
    format: WireOutputFormat,
) -> Result<Vec<u8>, String> {
    match format {
        WireOutputFormat::JsonBytes => encode_rows_to_json(encoder),
        WireOutputFormat::MsgPackBytes => encode_rows_to_msgpack(encoder),
    }
}

/// Extract a single-row, single-column raw JSON payload, returning `Ok(None)` when empty.
///
/// String/JSON cells returned by `as_json_str` are validated via [`validate_json`] and copied
/// verbatim; all other cells are serialized via `emit_other`.
pub fn extract_raw_json_value<T, R, S, F>(
    column_count: usize,
    rows: &[R],
    first_cell: impl FnOnce(&R) -> Option<&T>,
    as_json_str: S,
    emit_other: F,
) -> Result<Option<Vec<u8>>, String>
where
    S: FnOnce(&T) -> Option<&str>,
    F: FnOnce(&T, &mut Vec<u8>) -> Result<(), String>,
{
    if rows.is_empty() {
        return Ok(None);
    }
    if column_count != 1 || rows.len() > 1 {
        return Err("Expected one column and at most one row for a JSON value".to_owned());
    }
    let Some(cell) = first_cell(&rows[0]) else {
        return Err("Expected one JSON column".to_owned());
    };
    let data = if let Some(s) = as_json_str(cell) {
        validate_json(s.as_bytes())?;
        s.as_bytes().to_vec()
    } else {
        let mut out = Vec::new();
        emit_other(cell, &mut out)?;
        out
    };
    Ok(Some(data))
}

/// Encode a query result according to [`WireQuery`], delegating [`WireQuery::JsonValue`] to `extract_json`.
pub fn encode_wire_result<E: RowWireEncoder>(
    encoder: &E,
    row_count: u64,
    query: WireQuery,
    extract_json: impl FnOnce() -> Result<Option<Vec<u8>>, String>,
) -> WireResult {
    let (format, payload) = match query {
        WireQuery::Rows(format) => (format, encode_rows(encoder, format).map(Some)),
        WireQuery::JsonValue => (WireOutputFormat::JsonBytes, extract_json()),
    };
    WireResult {
        payload,
        format,
        row_count,
    }
}

/// Check that untrusted text contains exactly one JSON value and borrow its original spelling.
pub fn validate_json(raw: &[u8]) -> Result<&[u8], String> {
    serde_json::from_slice::<&RawValue>(raw)
        .map(|value| value.get().as_bytes())
        .map_err(|error| format!("Invalid JSON value: {error}"))
}

/// Keys include the JSON separator and colon or the MessagePack string header, packed into a
/// single contiguous byte buffer to avoid per-column heap allocations.
struct RowBuffer {
    output: Vec<u8>,
    key_bytes: Vec<u8>,
    key_ranges: Vec<(usize, usize)>,
    next: usize,
}

impl RowBuffer {
    fn new(key_bytes: Vec<u8>, key_ranges: Vec<(usize, usize)>, rows: usize) -> Self {
        const MAX_PREALLOC: usize = 16 * 1024 * 1024;
        let estimate = key_bytes
            .len()
            .saturating_add(key_ranges.len().saturating_mul(8))
            .saturating_add(3);
        let capacity = rows
            .saturating_mul(estimate)
            .saturating_add(2)
            .min(MAX_PREALLOC);
        Self {
            output: Vec::with_capacity(capacity),
            key_bytes,
            key_ranges,
            next: 0,
        }
    }

    #[inline]
    fn start_cell(&mut self, index: usize) -> Result<&mut Vec<u8>, String> {
        let Some(&(start, end)) = self.key_ranges.get(index) else {
            return Err(format!(
                "Unexpected column index {index}, expected {} of {}",
                self.next,
                self.key_ranges.len()
            ));
        };
        if index != self.next {
            return Err(format!(
                "Unexpected column index {index}, expected {} of {}",
                self.next,
                self.key_ranges.len()
            ));
        }
        self.output.extend_from_slice(&self.key_bytes[start..end]);
        self.next += 1;
        Ok(&mut self.output)
    }

    #[inline]
    fn finish_row(&mut self) -> Result<(), String> {
        if self.next != self.key_ranges.len() {
            return Err(format!(
                "Row has {} cells for {} columns",
                self.next,
                self.key_ranges.len()
            ));
        }
        self.next = 0;
        Ok(())
    }
}

#[inline]
fn write_json_str(out: &mut Vec<u8>, text: &str) {
    let bytes = text.as_bytes();
    let needs_escape = bytes
        .iter()
        .position(|&b| b < 0x20 || b == b'"' || b == b'\\');
    let Some(mut idx) = needs_escape else {
        out.reserve(bytes.len() + 2);
        out.push(b'"');
        out.extend_from_slice(bytes);
        out.push(b'"');
        return;
    };
    out.reserve(bytes.len() + 8);
    out.push(b'"');
    let mut start = 0usize;
    loop {
        if idx > start {
            out.extend_from_slice(&bytes[start..idx]);
        }
        match bytes[idx] {
            b'"' => out.extend_from_slice(b"\\\""),
            b'\\' => out.extend_from_slice(b"\\\\"),
            0x08 => out.extend_from_slice(b"\\b"),
            0x0c => out.extend_from_slice(b"\\f"),
            b'\n' => out.extend_from_slice(b"\\n"),
            b'\r' => out.extend_from_slice(b"\\r"),
            b'\t' => out.extend_from_slice(b"\\t"),
            ctrl => {
                const HEX: &[u8; 16] = b"0123456789abcdef";
                out.extend_from_slice(&[
                    b'\\',
                    b'u',
                    b'0',
                    b'0',
                    HEX[(ctrl >> 4) as usize],
                    HEX[(ctrl & 0x0f) as usize],
                ]);
            }
        }
        start = idx + 1;
        match bytes[start..]
            .iter()
            .position(|&b| b < 0x20 || b == b'"' || b == b'\\')
        {
            Some(rel) => idx = start + rel,
            None => {
                if start < bytes.len() {
                    out.extend_from_slice(&bytes[start..]);
                }
                break;
            }
        }
    }
    out.push(b'"');
}

/// Encode records as a JSON array. Non-finite floats and malformed JSON text fail the result.
pub fn encode_rows_to_json<E: RowWireEncoder>(encoder: &E) -> Result<Vec<u8>, String> {
    let rows = encoder.row_count();
    if rows == 0 {
        return Ok(b"[]".to_vec());
    }
    let col_count = encoder.column_count();
    let mut key_bytes = Vec::with_capacity(col_count.saturating_mul(16));
    let mut key_ranges = Vec::with_capacity(col_count);
    for i in 0..col_count {
        let name = encoder.column_name(i);
        let start = key_bytes.len();
        if i != 0 {
            key_bytes.push(b',');
        }
        write_json_str(&mut key_bytes, name);
        key_bytes.push(b':');
        key_ranges.push((start, key_bytes.len()));
    }
    let mut buffer = RowBuffer::new(key_bytes, key_ranges, rows);
    buffer.output.push(b'[');
    for row in 0..rows {
        if row != 0 {
            buffer.output.push(b',');
        }
        buffer.output.push(b'{');
        encoder.encode_row_into(row, &mut JsonRowSink(&mut buffer))?;
        buffer.finish_row()?;
        buffer.output.push(b'}');
    }
    buffer.output.push(b']');
    Ok(buffer.output)
}

struct JsonRowSink<'a>(&'a mut RowBuffer);

impl WireCellSink for JsonRowSink<'_> {
    #[inline]
    fn write_cell(&mut self, col_idx: usize, cell: WireCell<'_>) -> Result<(), String> {
        write_json_cell(self.0.start_cell(col_idx)?, cell)
    }
}

/// Append one JSON value to an existing scalar or nested document.
pub fn write_json_cell(out: &mut Vec<u8>, cell: WireCell<'_>) -> Result<(), String> {
    match cell {
        WireCell::Null => out.extend_from_slice(b"null"),
        WireCell::Bool(value) => out.extend_from_slice(if value { b"true" } else { b"false" }),
        WireCell::I64(value) => {
            let mut buf = itoa::Buffer::new();
            out.extend_from_slice(buf.format(value).as_bytes());
        }
        WireCell::U64(value) => {
            let mut buf = itoa::Buffer::new();
            out.extend_from_slice(buf.format(value).as_bytes());
        }
        WireCell::F64(value) => {
            if !value.is_finite() {
                return Err("Non-finite float cannot be encoded as JSON".into());
            }
            let mut buf = ryu::Buffer::new();
            out.extend_from_slice(buf.format_finite(value).as_bytes());
        }
        WireCell::Str(text) | WireCell::DateIso(text) | WireCell::DecimalStr(text) => {
            write_json_str(out, text);
        }
        WireCell::Bytes(data) => {
            write!(out, "\"{}\"", Base64Display::new(data, &STANDARD))
                .map_err(|e| e.to_string())?;
        }
        WireCell::Uuid(bytes) => {
            let uuid = Uuid::from_bytes(bytes).hyphenated();
            out.push(b'"');
            out.extend_from_slice(uuid.encode_lower(&mut [0; 36]).as_bytes());
            out.push(b'"');
        }
        WireCell::RawJson(raw) => {
            let raw = raw.trim_ascii();
            out.extend_from_slice(if raw.is_empty() { b"null" } else { raw });
        }
        WireCell::JsonText(raw) => out.extend_from_slice(validate_json(raw)?),
    }
    Ok(())
}

/// Encode records as a MessagePack array, including nested JSON values as structured data.
pub fn encode_rows_to_msgpack<E: RowWireEncoder>(encoder: &E) -> Result<Vec<u8>, String> {
    let rows = encoder.row_count();
    if rows == 0 {
        return Ok(vec![0x90]);
    }
    let col_count = encoder.column_count();
    check_mp_len(rows)?;
    check_mp_len(col_count)?;
    let mut key_bytes = Vec::with_capacity(col_count.saturating_mul(16));
    let mut key_ranges = Vec::with_capacity(col_count);
    for i in 0..col_count {
        let name = encoder.column_name(i);
        check_mp_len(name.len())?;
        let start = key_bytes.len();
        write_mp_str(&mut key_bytes, name);
        key_ranges.push((start, key_bytes.len()));
    }
    let mut buffer = RowBuffer::new(key_bytes, key_ranges, rows);
    write_mp_array_hdr(&mut buffer.output, rows);
    for row in 0..rows {
        write_mp_map_hdr(&mut buffer.output, col_count);
        encoder.encode_row_into(row, &mut MsgPackRowSink(&mut buffer))?;
        buffer.finish_row()?;
    }
    Ok(buffer.output)
}

struct MsgPackRowSink<'a>(&'a mut RowBuffer);

impl WireCellSink for MsgPackRowSink<'_> {
    #[inline]
    fn write_cell(&mut self, col_idx: usize, cell: WireCell<'_>) -> Result<(), String> {
        let out = self.0.start_cell(col_idx)?;
        match cell {
            WireCell::Null => out.push(0xc0),
            WireCell::Bool(value) => out.push(if value { 0xc3 } else { 0xc2 }),
            WireCell::I64(value) => write_mp_i64(out, value),
            WireCell::U64(value) => write_mp_u64(out, value),
            WireCell::F64(value) => write_mp_f64(out, value),
            WireCell::Str(text) | WireCell::DateIso(text) | WireCell::DecimalStr(text) => {
                check_mp_len(text.len())?;
                write_mp_str(out, text);
            }
            WireCell::Bytes(data) => {
                check_mp_len(data.len())?;
                write_mp_bin(out, data);
            }
            WireCell::Uuid(bytes) => {
                let uuid = Uuid::from_bytes(bytes).hyphenated();
                write_mp_str(out, uuid.encode_lower(&mut [0; 36]));
            }
            WireCell::RawJson(raw) | WireCell::JsonText(raw) => {
                check_mp_len(raw.len())?;
                stream_json_to_msgpack(out, raw)?;
            }
        }
        Ok(())
    }
}

/// Verify a MessagePack string, binary, array, or map length fits in `u32`.
pub fn check_mp_len(len: usize) -> Result<(), String> {
    if len > u32::MAX as usize {
        return Err("MessagePack length exceeds u32::MAX".into());
    }
    Ok(())
}

// serde_json can promote integers outside i64/u64 to f64. Revisit the original
// tokens only once, and only for documents containing a float of that magnitude.
fn check_mp_integers(mut raw: &[u8]) -> Result<(), String> {
    while let Some(&byte) = raw.first() {
        if !matches!(byte, b'"' | b'-' | b'0'..=b'9') {
            raw = &raw[1..];
            continue;
        }
        let mut tokens = serde_json::Deserializer::from_slice(raw).into_iter::<&RawValue>();
        let Some(next) = tokens.next() else {
            break;
        };
        let token = next.map_err(|e| e.to_string())?.get();
        if byte != b'"'
            && token.len() >= 20
            && !token.contains(['.', 'e', 'E'])
            && token.parse::<u64>().is_err()
            && token.parse::<i64>().is_err()
        {
            return Err("JSON integer is out of range for MessagePack".into());
        }
        raw = &raw[tokens.byte_offset()..];
    }
    Ok(())
}

fn patch_mp_container_hdr(
    buf: &mut Vec<u8>,
    hdr_pos: usize,
    len: usize,
    fix: u8,
    tag16: u8,
    tag32: u8,
) -> Result<(), String> {
    if len <= 15 {
        buf[hdr_pos] = fix | (len as u8);
        return Ok(());
    }
    check_mp_len(len)?;
    let old_len = buf.len();
    if let Ok(n) = u16::try_from(len) {
        buf.resize(old_len + 2, 0);
        buf.copy_within(hdr_pos + 1..old_len, hdr_pos + 3);
        buf[hdr_pos] = tag16;
        buf[hdr_pos + 1..hdr_pos + 3].copy_from_slice(&n.to_be_bytes());
    } else {
        buf.resize(old_len + 4, 0);
        buf.copy_within(hdr_pos + 1..old_len, hdr_pos + 5);
        buf[hdr_pos] = tag32;
        buf[hdr_pos + 1..hdr_pos + 5].copy_from_slice(&(len as u32).to_be_bytes());
    }
    Ok(())
}

struct MsgPackKeySeed<'a> {
    out: &'a mut Vec<u8>,
}

impl<'de> DeserializeSeed<'de> for MsgPackKeySeed<'_> {
    type Value = ();

    fn deserialize<D: Deserializer<'de>>(self, deserializer: D) -> Result<(), D::Error> {
        struct KeyVisitor<'a>(&'a mut Vec<u8>);

        impl Visitor<'_> for KeyVisitor<'_> {
            type Value = ();

            fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                f.write_str("a JSON object key string")
            }

            fn visit_str<E: serde::de::Error>(self, v: &str) -> Result<(), E> {
                write_mp_str(self.0, v);
                Ok(())
            }
        }

        deserializer.deserialize_str(KeyVisitor(self.out))
    }
}

struct MsgPackJsonSeed<'a, 'raw> {
    out: &'a mut Vec<u8>,
    source: &'a mut Option<&'raw [u8]>,
}

impl<'de> DeserializeSeed<'de> for MsgPackJsonSeed<'_, '_> {
    type Value = ();

    fn deserialize<D: Deserializer<'de>>(self, deserializer: D) -> Result<(), D::Error> {
        deserializer.deserialize_any(MsgPackJsonVisitor {
            out: self.out,
            source: self.source,
        })
    }
}

struct MsgPackJsonVisitor<'a, 'raw> {
    out: &'a mut Vec<u8>,
    source: &'a mut Option<&'raw [u8]>,
}

impl<'de> Visitor<'de> for MsgPackJsonVisitor<'_, '_> {
    type Value = ();

    fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("any valid JSON value")
    }

    fn visit_bool<E: serde::de::Error>(self, v: bool) -> Result<(), E> {
        self.out.push(if v { 0xc3 } else { 0xc2 });
        Ok(())
    }

    fn visit_i64<E: serde::de::Error>(self, v: i64) -> Result<(), E> {
        write_mp_i64(self.out, v);
        Ok(())
    }

    fn visit_u64<E: serde::de::Error>(self, v: u64) -> Result<(), E> {
        write_mp_u64(self.out, v);
        Ok(())
    }

    fn visit_f64<E: serde::de::Error>(self, v: f64) -> Result<(), E> {
        if v.abs() >= i64::MAX as f64
            && let Some(raw) = self.source.take()
        {
            check_mp_integers(raw).map_err(E::custom)?;
        }
        write_mp_f64(self.out, v);
        Ok(())
    }

    fn visit_str<E: serde::de::Error>(self, v: &str) -> Result<(), E> {
        write_mp_str(self.out, v);
        Ok(())
    }

    fn visit_unit<E: serde::de::Error>(self) -> Result<(), E> {
        self.out.push(0xc0);
        Ok(())
    }

    fn visit_none<E: serde::de::Error>(self) -> Result<(), E> {
        self.out.push(0xc0);
        Ok(())
    }

    fn visit_seq<A: SeqAccess<'de>>(self, mut seq: A) -> Result<(), A::Error> {
        let hdr_pos = self.out.len();
        self.out.push(0);
        let mut len = 0usize;
        while seq
            .next_element_seed(MsgPackJsonSeed {
                out: self.out,
                source: self.source,
            })?
            .is_some()
        {
            len += 1;
        }
        patch_mp_container_hdr(self.out, hdr_pos, len, 0x90, 0xdc, 0xdd)
            .map_err(serde::de::Error::custom)
    }

    fn visit_map<A: MapAccess<'de>>(self, mut map: A) -> Result<(), A::Error> {
        let hdr_pos = self.out.len();
        self.out.push(0);
        let mut len = 0usize;
        while let Some(()) = map.next_key_seed(MsgPackKeySeed { out: self.out })? {
            map.next_value_seed(MsgPackJsonSeed {
                out: self.out,
                source: self.source,
            })?;
            len += 1;
        }
        patch_mp_container_hdr(self.out, hdr_pos, len, 0x80, 0xde, 0xdf)
            .map_err(serde::de::Error::custom)
    }
}

/// Stream a JSON byte slice directly into MessagePack bytes without allocating an intermediate
/// `serde_json::Value` DOM tree.
pub fn stream_json_to_msgpack(out: &mut Vec<u8>, raw: &[u8]) -> Result<(), String> {
    let mut de = serde_json::Deserializer::from_slice(raw);
    let mut source = Some(raw);
    de.deserialize_any(MsgPackJsonVisitor {
        out,
        source: &mut source,
    })
    .map_err(|error| format!("Invalid JSON value: {error}"))?;
    de.end()
        .map_err(|error| format!("Invalid JSON value: {error}"))
}

pub fn write_mp_f64(buf: &mut Vec<u8>, v: f64) {
    buf.push(0xcb);
    buf.extend_from_slice(&v.to_be_bytes());
}

pub fn write_mp_u64(buf: &mut Vec<u8>, v: u64) {
    if v <= 0x7f {
        buf.push(v as u8);
    } else if v <= u64::from(u8::MAX) {
        buf.push(0xcc);
        buf.push(v as u8);
    } else if v <= u64::from(u16::MAX) {
        buf.push(0xcd);
        buf.extend_from_slice(&(v as u16).to_be_bytes());
    } else if v <= u64::from(u32::MAX) {
        buf.push(0xce);
        buf.extend_from_slice(&(v as u32).to_be_bytes());
    } else {
        buf.push(0xcf);
        buf.extend_from_slice(&v.to_be_bytes());
    }
}

pub fn write_mp_i64(buf: &mut Vec<u8>, v: i64) {
    if v >= 0 {
        write_mp_u64(buf, v as u64);
    } else if v >= -32 {
        buf.push(v as i8 as u8);
    } else if v >= i64::from(i8::MIN) {
        buf.push(0xd0);
        buf.push(v as i8 as u8);
    } else if v >= i64::from(i16::MIN) {
        buf.push(0xd1);
        buf.extend_from_slice(&(v as i16).to_be_bytes());
    } else if v >= i64::from(i32::MIN) {
        buf.push(0xd2);
        buf.extend_from_slice(&(v as i32).to_be_bytes());
    } else {
        buf.push(0xd3);
        buf.extend_from_slice(&v.to_be_bytes());
    }
}

pub fn write_mp_str(buf: &mut Vec<u8>, s: &str) {
    let bytes = s.as_bytes();
    let len = bytes.len();
    if len <= 31 {
        buf.push(0xa0 | (len as u8));
    } else if len <= usize::from(u8::MAX) {
        buf.push(0xd9);
        buf.push(len as u8);
    } else if len <= usize::from(u16::MAX) {
        buf.push(0xda);
        buf.extend_from_slice(&(len as u16).to_be_bytes());
    } else {
        buf.push(0xdb);
        buf.extend_from_slice(&(len as u32).to_be_bytes());
    }
    buf.extend_from_slice(bytes);
}

/// Write a MessagePack UTF-8 string after verifying its byte length fits in `u32`.
pub fn write_mp_str_checked(buf: &mut Vec<u8>, s: &str) -> Result<(), String> {
    check_mp_len(s.len())?;
    write_mp_str(buf, s);
    Ok(())
}

pub fn write_mp_bin(buf: &mut Vec<u8>, bytes: &[u8]) {
    let len = bytes.len();
    if len <= usize::from(u8::MAX) {
        buf.push(0xc4);
        buf.push(len as u8);
    } else if len <= usize::from(u16::MAX) {
        buf.push(0xc5);
        buf.extend_from_slice(&(len as u16).to_be_bytes());
    } else {
        buf.push(0xc6);
        buf.extend_from_slice(&(len as u32).to_be_bytes());
    }
    buf.extend_from_slice(bytes);
}

/// Write a MessagePack binary blob after verifying its byte length fits in `u32`.
pub fn write_mp_bin_checked(buf: &mut Vec<u8>, bytes: &[u8]) -> Result<(), String> {
    check_mp_len(bytes.len())?;
    write_mp_bin(buf, bytes);
    Ok(())
}

pub fn write_mp_map_hdr(buf: &mut Vec<u8>, len: usize) {
    write_mp_container(buf, len, 0x80, 0xde, 0xdf);
}

pub fn write_mp_array_hdr(buf: &mut Vec<u8>, len: usize) {
    write_mp_container(buf, len, 0x90, 0xdc, 0xdd);
}

pub fn write_mp_container(buf: &mut Vec<u8>, len: usize, fix: u8, tag16: u8, tag32: u8) {
    if len <= 15 {
        buf.push(fix | len as u8);
    } else if let Ok(n) = u16::try_from(len) {
        buf.push(tag16);
        buf.extend_from_slice(&n.to_be_bytes());
    } else {
        buf.push(tag32);
        buf.extend_from_slice(&(len as u32).to_be_bytes());
    }
}

#[cfg(test)]
mod tests {
    use serde_json::Value;

    use super::*;

    #[test]
    fn json_cell_appends_one_scalar_and_validates_text() {
        let mut out = b"[".to_vec();
        write_json_cell(&mut out, WireCell::Bytes(b"a")).unwrap();
        out.push(b',');
        write_json_cell(&mut out, WireCell::JsonText(br#" {"x" : 42} "#)).unwrap();
        out.push(b']');
        assert_eq!(out, br#"["YQ==",{"x" : 42}]"#);
        assert!(write_json_cell(&mut out, WireCell::JsonText(b"true, false")).is_err());
    }

    struct Rows<'a> {
        columns: Vec<String>,
        cells: &'a [WireCell<'a>],
        count: usize,
    }

    impl RowWireEncoder for Rows<'_> {
        fn column_names(&self) -> &[String] {
            &self.columns
        }
        fn row_count(&self) -> usize {
            self.count
        }
        fn encode_row(&self, _: usize, sink: &mut dyn WireCellSink) -> Result<(), String> {
            for (i, cell) in self.cells.iter().enumerate() {
                sink.write_cell(i, *cell)?;
            }
            Ok(())
        }
    }

    fn rows<'a>(cells: &'a [WireCell<'a>]) -> Rows<'a> {
        Rows {
            columns: (0..cells.len()).map(|i| i.to_string()).collect(),
            cells,
            count: 1,
        }
    }

    #[test]
    fn empty_results_and_empty_records() {
        let mut empty = rows(&[]);
        empty.count = 0;
        assert_eq!(encode_rows_to_json(&empty).unwrap(), b"[]");
        assert_eq!(encode_rows_to_msgpack(&empty).unwrap(), [0x90]);
        empty.count = 2;
        assert_eq!(encode_rows_to_json(&empty).unwrap(), b"[{},{}]");
        assert_eq!(encode_rows_to_msgpack(&empty).unwrap(), [0x92, 0x80, 0x80]);
    }

    #[test]
    fn json_preserves_wire_types_and_raw_json_spelling() {
        use WireCell::*;
        let values = [
            Null,
            Bool(true),
            Bool(false),
            I64(i64::MIN),
            U64(u64::MAX),
            F64(2.25),
            Str("\x00\n\t\"\\λ"),
            Bytes(&[255, 254]),
            Uuid([0xab; 16]),
            DateIso("2030-01-01"),
            DecimalStr("1.000"),
            RawJson(br#" {"x": [1.00]} "#),
            RawJson(b" "),
            JsonText(b" 12 "),
        ];
        let data = encode_rows(&rows(&values), WireOutputFormat::JsonBytes).unwrap();
        assert_eq!(
            serde_json::from_slice::<Value>(&data).unwrap(),
            serde_json::json!([{
                "0":null, "1":true, "2":false, "3":i64::MIN, "4":u64::MAX, "5":2.25,
                "6":"\x00\n\t\"\\λ", "7":"//4=", "8":"abababab-abab-abab-abab-abababababab",
                "9":"2030-01-01", "10":"1.000", "11":{"x":[1.0]}, "12":null, "13":12
            }])
        );
        assert!(data.ends_with(br#""11":{"x": [1.00]},"12":null,"13":12}]"#));
    }

    #[test]
    fn escaped_column_names_repeat_in_each_record() {
        let mut data = rows(&[WireCell::Null]);
        data.columns[0] = "\"\\\nλ".into();
        data.count = 2;
        assert_eq!(
            encode_rows_to_json(&data).unwrap(),
            r#"[{"\"\\\nλ":null},{"\"\\\nλ":null}]"#.as_bytes()
        );
        assert_eq!(
            encode_rows_to_msgpack(&data).unwrap(),
            b"\x92\x81\xa5\"\\\n\xce\xbb\xc0\x81\xa5\"\\\n\xce\xbb\xc0"
        );
    }

    #[test]
    fn invalid_json_text_and_malformed_rows_fail_closed() {
        for invalid in [&b"{broken"[..], b"1,2", b"\xff", b"  ", br#"{},"extra":42"#] {
            let values = [WireCell::JsonText(invalid)];
            assert!(encode_rows_to_json(&rows(&values)).is_err());
            assert!(encode_rows_to_msgpack(&rows(&values)).is_err());
            assert!(encode_rows_to_msgpack(&rows(&[WireCell::RawJson(invalid)])).is_err());
        }
        let mut short = rows(&[]);
        short.columns.push(String::from("id"));
        let mut long = rows(&[WireCell::Null]);
        long.columns.clear();
        for invalid in [short, long] {
            assert!(encode_rows_to_json(&invalid).is_err());
            assert!(encode_rows_to_msgpack(&invalid).is_err());
        }
    }

    fn packed(cell: WireCell<'_>) -> Vec<u8> {
        let data = encode_rows(&rows(&[cell]), WireOutputFormat::MsgPackBytes).unwrap();
        assert_eq!(data[..4], [0x91, 0x81, 0xa1, b'0']);
        data[4..].to_vec()
    }

    #[test]
    fn non_finite_floats_require_messagepack() {
        for value in [f64::NAN, f64::INFINITY, f64::NEG_INFINITY] {
            let cell = WireCell::F64(value);
            assert_eq!(
                encode_rows_to_json(&rows(&[cell])).unwrap_err(),
                "Non-finite float cannot be encoded as JSON"
            );
            assert_eq!(packed(cell), [&[0xcb][..], &value.to_be_bytes()].concat());
        }
    }

    #[test]
    fn messagepack_scalars_and_nested_json() {
        use WireCell::*;
        assert_eq!(packed(Bool(true)), [0xc3]);
        assert_eq!(packed(Bool(false)), [0xc2]);
        assert_eq!(packed(I64(-32)), [0xe0]);
        assert_eq!(packed(I64(-33)), [0xd0, 0xdf]);
        assert_eq!(packed(I64(-129)), [0xd1, 0xff, 0x7f]);
        assert_eq!(packed(I64(i64::MIN)), [0xd3, 128, 0, 0, 0, 0, 0, 0, 0]);
        assert_eq!(packed(U64(127)), [127]);
        assert_eq!(packed(I64(128)), [0xcc, 128]);
        assert_eq!(
            packed(U64(u64::MAX)),
            [0xcf, 255, 255, 255, 255, 255, 255, 255, 255]
        );
        assert_eq!(packed(DecimalStr("2.0")), b"\xa32.0");
        assert_eq!(packed(DateIso("2000")), b"\xa42000");
        assert_eq!(
            packed(Uuid([0xab; 16])),
            b"\xd9\x24abababab-abab-abab-abab-abababababab"
        );
        let json = br#"{"values":[null,false,true,"x",-1,1,0.5]}"#;
        let encoded = b"\x81\xa6values\x97\xc0\xc2\xc3\xa1x\xff\x01\xcb\x3f\xe0\0\0\0\0\0\0";
        assert_eq!(packed(RawJson(json)), encoded);
        assert_eq!(packed(JsonText(json)), encoded);
    }

    #[test]
    fn messagepack_rejects_json_integer_overflow_without_rounding() {
        for raw in [
            &br#"{"items":[18446744073709551616]}"#[..],
            br#"[-9223372036854775809]"#,
            br#"[1.5e30,{"nested":[12345678901234567890123456789]}]"#,
        ] {
            for cell in [WireCell::JsonText(raw), WireCell::RawJson(raw)] {
                assert!(encode_rows_to_msgpack(&rows(&[cell])).is_err());
                assert!(encode_rows_to_json(&rows(&[cell])).is_ok());
            }
        }
        let limits = br#"[-9223372036854775808,18446744073709551615]"#;
        let mut expected = vec![0x92];
        expected.extend(packed(WireCell::I64(i64::MIN)));
        expected.extend(packed(WireCell::U64(u64::MAX)));
        assert_eq!(packed(WireCell::JsonText(limits)), expected);
        let floats = br#"{"quoted":"\"18446744073709551616","values":[1.5e30,-1e20,18446744073709551616.0]}"#;
        assert!(encode_rows_to_msgpack(&rows(&[WireCell::JsonText(floats)])).is_ok());
    }

    #[test]
    fn messagepack_size_transitions() {
        let mut wide = rows(&[WireCell::Null; 16]);
        wide.count = 16;
        assert!(
            encode_rows_to_msgpack(&wide)
                .unwrap()
                .starts_with(&[0xdc, 0, 16, 0xde, 0, 16])
        );
        let mut many = rows(&[]);
        many.count = 65536;
        assert!(
            encode_rows_to_msgpack(&many)
                .unwrap()
                .starts_with(&[0xdd, 0, 1, 0, 0])
        );
        let mut map_header = Vec::new();
        write_mp_map_hdr(&mut map_header, 65536);
        assert_eq!(map_header, [0xdf, 0, 1, 0, 0]);
        if usize::BITS > 32 {
            many.count = usize::MAX;
            assert!(encode_rows_to_msgpack(&many).unwrap_err().contains("u32"));
        }
        for (n, text, bin) in [
            (31, &[0xbf][..], &[0xc4, 31][..]),
            (32, &[0xd9, 32], &[0xc4, 32]),
            (256, &[0xda, 1, 0], &[0xc5, 1, 0]),
            (65536, &[0xdb, 0, 1, 0, 0], &[0xc6, 0, 1, 0, 0]),
        ] {
            let value = "a".repeat(n);
            assert_eq!(
                packed(WireCell::Str(&value)),
                [text, value.as_bytes()].concat()
            );
            assert_eq!(
                packed(WireCell::Bytes(value.as_bytes())),
                [bin, value.as_bytes()].concat()
            );
        }
    }

    #[test]
    fn streaming_msgpack_handles_wide_nested_json_arrays_and_objects() {
        let mut arr_json = String::from("[");
        let mut obj_json = String::from("{");
        for i in 0..20 {
            if i != 0 {
                arr_json.push(',');
                obj_json.push(',');
            }
            arr_json.push_str(&i.to_string());
            obj_json.push_str(&format!("\"k{i}\":{i}"));
        }
        arr_json.push(']');
        obj_json.push('}');

        let arr_mp = packed(WireCell::JsonText(arr_json.as_bytes()));
        assert_eq!(&arr_mp[..3], &[0xdc, 0, 20]);
        assert_eq!(arr_mp.len(), 3 + 20);
        for i in 0u8..20 {
            assert_eq!(arr_mp[3 + usize::from(i)], i);
        }

        let obj_mp = packed(WireCell::RawJson(obj_json.as_bytes()));
        assert_eq!(&obj_mp[..3], &[0xde, 0, 20]);
    }
}
