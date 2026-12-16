//! Clean-room Thrift `TBinaryProtocol` writer and bounded reader for HiveServer2 `TCLIService`.

use crate::errors::DatabricksError;

/// Strict binary protocol version tag (`0x80010000`).
pub const VERSION_1: u32 = 0x8001_0000;

const VERSION_MASK: u32 = 0xffff_0000;

/// Maximum permitted nesting depth for structs, lists, sets, and maps.
pub const MAX_THRIFT_DEPTH: usize = 64;

/// Maximum permitted byte or collection length decoded from a Thrift frame (`256 MiB`).
pub const MAX_THRIFT_FRAME_BYTES: usize = 256 * 1024 * 1024;

/// Thrift `TBinaryProtocol` wire field and container element types.
#[repr(u8)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum TType {
    Stop = 0,
    Bool = 2,
    Byte = 3,
    Double = 4,
    I16 = 6,
    I32 = 8,
    I64 = 10,
    String = 11,
    Struct = 12,
    Map = 13,
    Set = 14,
    List = 15,
}

impl TryFrom<u8> for TType {
    type Error = DatabricksError;

    fn try_from(value: u8) -> Result<Self, Self::Error> {
        match value {
            0 => Ok(Self::Stop),
            2 => Ok(Self::Bool),
            3 => Ok(Self::Byte),
            4 => Ok(Self::Double),
            6 => Ok(Self::I16),
            8 => Ok(Self::I32),
            10 => Ok(Self::I64),
            11 => Ok(Self::String),
            12 => Ok(Self::Struct),
            13 => Ok(Self::Map),
            14 => Ok(Self::Set),
            15 => Ok(Self::List),
            other => Err(DatabricksError::Codec(format!(
                "unknown Thrift wire type tag {other}"
            ))),
        }
    }
}

/// Thrift RPC message envelope types.
#[repr(u8)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum TMessageType {
    Call = 1,
    Reply = 2,
    Exception = 3,
}

impl TryFrom<u8> for TMessageType {
    type Error = DatabricksError;

    fn try_from(value: u8) -> Result<Self, Self::Error> {
        match value {
            1 => Ok(Self::Call),
            2 => Ok(Self::Reply),
            3 => Ok(Self::Exception),
            other => Err(DatabricksError::Codec(format!(
                "unknown Thrift message type {other}"
            ))),
        }
    }
}

/// Validate that a Thrift element or payload length fits in signed 32 bits.
pub fn checked_i32_len(len: usize, kind: &str) -> Result<i32, DatabricksError> {
    i32::try_from(len)
        .map_err(|_| DatabricksError::Codec(format!("Thrift {kind} length {len} exceeds i32::MAX")))
}

/// Strict `TBinaryProtocol` writer over an owned byte buffer.
#[derive(Clone, Debug, Default)]
pub struct BinaryWriter {
    buf: Vec<u8>,
}

impl BinaryWriter {
    /// Create an empty Thrift binary writer.
    #[must_use]
    pub fn new() -> Self {
        Self { buf: Vec::new() }
    }

    /// Create a Thrift binary writer with preallocated capacity.
    #[must_use]
    pub fn with_capacity(capacity: usize) -> Self {
        Self {
            buf: Vec::with_capacity(capacity),
        }
    }

    /// Consume the writer and return the encoded bytes.
    #[must_use]
    pub fn into_bytes(self) -> Vec<u8> {
        self.buf
    }

    /// Borrow the encoded bytes written so far.
    #[must_use]
    pub fn as_slice(&self) -> &[u8] {
        &self.buf
    }

    /// Write a strict `TBinaryProtocol` message header (`VERSION_1 | msg_type`).
    pub fn write_message_begin(
        &mut self,
        name: &str,
        msg_type: TMessageType,
        seq_id: i32,
    ) -> Result<(), DatabricksError> {
        let len = checked_i32_len(name.len(), "binary")?;
        let header = VERSION_1 | u32::from(msg_type as u8);
        self.buf.extend_from_slice(&header.to_be_bytes());
        self.write_i32(len);
        self.buf.extend_from_slice(name.as_bytes());
        self.write_i32(seq_id);
        Ok(())
    }

    /// Write a struct field header `(ttype, field_id)`.
    pub fn write_field_begin(&mut self, ttype: TType, id: i16) {
        self.buf.push(ttype as u8);
        self.write_i16(id);
    }

    /// Write a struct terminator (`TType::Stop`).
    pub fn write_field_stop(&mut self) {
        self.buf.push(TType::Stop as u8);
    }

    /// Write a boolean byte (`0` or `1`).
    pub fn write_bool(&mut self, value: bool) {
        self.buf.push(u8::from(value));
    }

    /// Write a signed byte (`i8`).
    pub fn write_byte(&mut self, value: i8) {
        self.buf.push(value as u8);
    }

    /// Write a big-endian 16-bit signed integer.
    pub fn write_i16(&mut self, value: i16) {
        self.buf.extend_from_slice(&value.to_be_bytes());
    }

    /// Write a big-endian 32-bit signed integer.
    pub fn write_i32(&mut self, value: i32) {
        self.buf.extend_from_slice(&value.to_be_bytes());
    }

    /// Write a big-endian 64-bit signed integer.
    pub fn write_i64(&mut self, value: i64) {
        self.buf.extend_from_slice(&value.to_be_bytes());
    }

    /// Write a big-endian IEEE 754 double-precision float.
    pub fn write_double(&mut self, value: f64) {
        self.buf.extend_from_slice(&value.to_bits().to_be_bytes());
    }

    /// Write a length-prefixed binary payload.
    pub fn write_bytes(&mut self, data: &[u8]) -> Result<(), DatabricksError> {
        let len = checked_i32_len(data.len(), "binary")?;
        self.write_i32(len);
        self.buf.extend_from_slice(data);
        Ok(())
    }

    /// Write a length-prefixed UTF-8 string.
    pub fn write_string(&mut self, value: &str) -> Result<(), DatabricksError> {
        self.write_bytes(value.as_bytes())
    }

    /// Write a list header `(element_type, len)`.
    pub fn write_list_begin(&mut self, elem: TType, len: usize) -> Result<(), DatabricksError> {
        let count = checked_i32_len(len, "list")?;
        self.buf.push(elem as u8);
        self.write_i32(count);
        Ok(())
    }

    /// Write a map header `(key_type, val_type, len)`.
    pub fn write_map_begin(
        &mut self,
        key: TType,
        val: TType,
        len: usize,
    ) -> Result<(), DatabricksError> {
        let count = checked_i32_len(len, "map")?;
        self.buf.push(key as u8);
        self.buf.push(val as u8);
        self.write_i32(count);
        Ok(())
    }
}

/// Bounded `TBinaryProtocol` reader enforcing nesting depth and frame length limits before allocation.
#[derive(Clone, Debug)]
pub struct BinaryReader<'a> {
    buf: &'a [u8],
    pos: usize,
}

impl<'a> BinaryReader<'a> {
    /// Create a reader over a Thrift binary slice.
    #[must_use]
    pub fn new(buf: &'a [u8]) -> Self {
        Self { buf, pos: 0 }
    }

    /// Return the number of unread bytes remaining.
    #[must_use]
    pub fn remaining(&self) -> usize {
        self.buf.len().saturating_sub(self.pos)
    }

    fn read_exact(&mut self, len: usize) -> Result<&'a [u8], DatabricksError> {
        let end = self
            .pos
            .checked_add(len)
            .ok_or_else(|| DatabricksError::Codec("Thrift reader cursor overflow".to_string()))?;
        if end > self.buf.len() {
            return Err(DatabricksError::Codec(format!(
                "truncated Thrift frame: needed {len} byte(s), {} remaining",
                self.remaining()
            )));
        }
        let slice = &self.buf[self.pos..end];
        self.pos = end;
        Ok(slice)
    }

    fn validate_length(&self, raw_len: i32, kind: &str) -> Result<usize, DatabricksError> {
        if raw_len < 0 {
            return Err(DatabricksError::Codec(format!(
                "negative Thrift {kind} length {raw_len}"
            )));
        }
        let len = raw_len as usize;
        if len > MAX_THRIFT_FRAME_BYTES {
            return Err(DatabricksError::Codec(format!(
                "Thrift {kind} length {len} exceeds maximum of {MAX_THRIFT_FRAME_BYTES} bytes"
            )));
        }
        if len > self.remaining() {
            return Err(DatabricksError::Codec(format!(
                "Thrift {kind} length {len} exceeds remaining {} byte(s)",
                self.remaining()
            )));
        }
        Ok(len)
    }

    /// Read a strict `TBinaryProtocol` message header (`VERSION_1`).
    pub fn read_message_begin(&mut self) -> Result<(String, TMessageType, i32), DatabricksError> {
        let raw_version = self.read_i32()?;
        let version_bits = raw_version as u32;
        if (version_bits & VERSION_MASK) != VERSION_1 {
            return Err(DatabricksError::Codec(format!(
                "non-strict or unsupported Thrift TBinaryProtocol message header: 0x{version_bits:08x}"
            )));
        }
        let msg_type = TMessageType::try_from((version_bits & 0xff) as u8)?;
        let name = self.read_string()?;
        let seq_id = self.read_i32()?;
        Ok((name, msg_type, seq_id))
    }

    /// Read the next struct field header, returning `None` on `TType::Stop`.
    pub fn read_field_begin(&mut self) -> Result<Option<(TType, i16)>, DatabricksError> {
        let tag = self.read_exact(1)?[0];
        let ttype = TType::try_from(tag)?;
        if ttype == TType::Stop {
            return Ok(None);
        }
        let id = self.read_i16()?;
        Ok(Some((ttype, id)))
    }

    /// Read a boolean byte.
    pub fn read_bool(&mut self) -> Result<bool, DatabricksError> {
        Ok(self.read_exact(1)?[0] != 0)
    }

    /// Read a signed byte (`i8`).
    pub fn read_byte(&mut self) -> Result<i8, DatabricksError> {
        Ok(self.read_exact(1)?[0] as i8)
    }

    /// Read a big-endian 16-bit signed integer.
    pub fn read_i16(&mut self) -> Result<i16, DatabricksError> {
        let b = self.read_exact(2)?;
        Ok(i16::from_be_bytes([b[0], b[1]]))
    }

    /// Read a big-endian 32-bit signed integer.
    pub fn read_i32(&mut self) -> Result<i32, DatabricksError> {
        let b = self.read_exact(4)?;
        Ok(i32::from_be_bytes([b[0], b[1], b[2], b[3]]))
    }

    /// Read a big-endian 64-bit signed integer.
    pub fn read_i64(&mut self) -> Result<i64, DatabricksError> {
        let b = self.read_exact(8)?;
        Ok(i64::from_be_bytes([
            b[0], b[1], b[2], b[3], b[4], b[5], b[6], b[7],
        ]))
    }

    /// Read a big-endian IEEE 754 double-precision float.
    pub fn read_double(&mut self) -> Result<f64, DatabricksError> {
        let b = self.read_exact(8)?;
        Ok(f64::from_bits(u64::from_be_bytes([
            b[0], b[1], b[2], b[3], b[4], b[5], b[6], b[7],
        ])))
    }

    /// Read a bounded length-prefixed byte vector.
    pub fn read_bytes(&mut self) -> Result<Vec<u8>, DatabricksError> {
        let raw_len = self.read_i32()?;
        let len = self.validate_length(raw_len, "binary")?;
        Ok(self.read_exact(len)?.to_vec())
    }

    /// Read a bounded length-prefixed UTF-8 string.
    pub fn read_string(&mut self) -> Result<String, DatabricksError> {
        let raw_len = self.read_i32()?;
        let len = self.validate_length(raw_len, "string")?;
        let bytes = self.read_exact(len)?;
        String::from_utf8(bytes.to_vec())
            .map_err(|err| DatabricksError::Codec(format!("invalid UTF-8 in Thrift string: {err}")))
    }

    /// Read a bounded list header `(element_type, len)`.
    pub fn read_list_begin(&mut self) -> Result<(TType, usize), DatabricksError> {
        let elem = TType::try_from(self.read_exact(1)?[0])?;
        let raw_len = self.read_i32()?;
        let len = self.validate_length(raw_len, "list")?;
        Ok((elem, len))
    }

    /// Read a bounded map header `(key_type, val_type, len)`.
    pub fn read_map_begin(&mut self) -> Result<(TType, TType, usize), DatabricksError> {
        let key = TType::try_from(self.read_exact(1)?[0])?;
        let val = TType::try_from(self.read_exact(1)?[0])?;
        let raw_len = self.read_i32()?;
        let len = self.validate_length(raw_len, "map")?;
        if len.saturating_mul(2) > self.remaining() {
            return Err(DatabricksError::Codec(format!(
                "Thrift map length {len} exceeds remaining {} byte(s)",
                self.remaining()
            )));
        }
        Ok((key, val, len))
    }

    /// Skip an arbitrary Thrift value while enforcing [`MAX_THRIFT_DEPTH`].
    pub fn skip_value(&mut self, ttype: TType, depth: usize) -> Result<(), DatabricksError> {
        if depth > MAX_THRIFT_DEPTH {
            return Err(DatabricksError::Codec(format!(
                "Thrift nesting depth {depth} exceeds limit of {MAX_THRIFT_DEPTH}"
            )));
        }
        match ttype {
            TType::Stop => Err(DatabricksError::Codec(
                "unexpected TType::Stop while skipping Thrift value".to_string(),
            )),
            TType::Bool | TType::Byte => {
                self.read_exact(1)?;
                Ok(())
            }
            TType::I16 => {
                self.read_exact(2)?;
                Ok(())
            }
            TType::I32 => {
                self.read_exact(4)?;
                Ok(())
            }
            TType::I64 | TType::Double => {
                self.read_exact(8)?;
                Ok(())
            }
            TType::String => {
                let raw_len = self.read_i32()?;
                let len = self.validate_length(raw_len, "string")?;
                self.read_exact(len)?;
                Ok(())
            }
            TType::Struct => {
                let next_depth = depth + 1;
                if next_depth > MAX_THRIFT_DEPTH {
                    return Err(DatabricksError::Codec(format!(
                        "Thrift struct nesting depth {next_depth} exceeds limit of {MAX_THRIFT_DEPTH}"
                    )));
                }
                while let Some((field_type, _field_id)) = self.read_field_begin()? {
                    self.skip_value(field_type, next_depth)?;
                }
                Ok(())
            }
            TType::List | TType::Set => {
                let next_depth = depth + 1;
                if next_depth > MAX_THRIFT_DEPTH {
                    return Err(DatabricksError::Codec(format!(
                        "Thrift collection nesting depth {next_depth} exceeds limit of {MAX_THRIFT_DEPTH}"
                    )));
                }
                let (elem_type, len) = self.read_list_begin()?;
                for _ in 0..len {
                    self.skip_value(elem_type, next_depth)?;
                }
                Ok(())
            }
            TType::Map => {
                let next_depth = depth + 1;
                if next_depth > MAX_THRIFT_DEPTH {
                    return Err(DatabricksError::Codec(format!(
                        "Thrift map nesting depth {next_depth} exceeds limit of {MAX_THRIFT_DEPTH}"
                    )));
                }
                let (key_type, val_type, len) = self.read_map_begin()?;
                for _ in 0..len {
                    self.skip_value(key_type, next_depth)?;
                    self.skip_value(val_type, next_depth)?;
                }
                Ok(())
            }
        }
    }

    /// Decode a `TApplicationException` struct (`1`: message, `2`: exception type) into `(message, type_code)`.
    pub fn read_application_exception_detail(
        &mut self,
    ) -> Result<(String, Option<i32>), DatabricksError> {
        let mut message = String::new();
        let mut error_code = None;
        while let Some((field_type, field_id)) = self.read_field_begin()? {
            match (field_id, field_type) {
                (1, TType::String) => message = self.read_string()?,
                (2, TType::I32) => error_code = Some(self.read_i32()?),
                _ => self.skip_value(field_type, 1)?,
            }
        }
        if message.is_empty() {
            message = "Thrift application exception".to_string();
        }
        Ok((message, error_code))
    }

    /// Decode a `TApplicationException` struct and return its message text.
    pub fn read_application_exception(&mut self) -> Result<String, DatabricksError> {
        let (message, _) = self.read_application_exception_detail()?;
        Ok(message)
    }

    /// Read a reply message header, converting `TMessageType::Exception` into [`DatabricksError::Thrift`].
    pub fn read_reply_header(&mut self) -> Result<(String, i32), DatabricksError> {
        let (name, msg_type, seq_id) = self.read_message_begin()?;
        match msg_type {
            TMessageType::Reply => Ok((name, seq_id)),
            TMessageType::Exception => {
                let (message, error_code) = self.read_application_exception_detail()?;
                Err(DatabricksError::Thrift {
                    message,
                    sqlstate: None,
                    error_code,
                })
            }
            TMessageType::Call => Err(DatabricksError::Codec(format!(
                "unexpected Thrift Call message `{name}` when expecting Reply"
            ))),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn round_trips_message_header_and_all_primitives_and_containers() {
        let mut w = BinaryWriter::new();
        w.write_message_begin("ExecuteStatement", TMessageType::Call, 42)
            .unwrap();

        w.write_field_begin(TType::Bool, 1);
        w.write_bool(true);
        w.write_field_begin(TType::Byte, 2);
        w.write_byte(-7);
        w.write_field_begin(TType::I16, 3);
        w.write_i16(-1234);
        w.write_field_begin(TType::I32, 4);
        w.write_i32(123_456);
        w.write_field_begin(TType::I64, 5);
        w.write_i64(-9_876_543_210);
        w.write_field_begin(TType::Double, 6);
        w.write_double(3.5);
        w.write_field_begin(TType::String, 7);
        w.write_string("hello").unwrap();
        w.write_field_begin(TType::String, 8);
        w.write_bytes(&[0xde, 0xad, 0xbe, 0xef]).unwrap();
        w.write_field_begin(TType::List, 9);
        w.write_list_begin(TType::I32, 2).unwrap();
        w.write_i32(10);
        w.write_i32(20);
        w.write_field_begin(TType::Map, 10);
        w.write_map_begin(TType::String, TType::I64, 1).unwrap();
        w.write_string("k").unwrap();
        w.write_i64(99);
        w.write_field_begin(TType::Struct, 11);
        w.write_field_begin(TType::String, 1);
        w.write_string("nested").unwrap();
        w.write_field_stop();
        w.write_field_stop();

        let bytes = w.into_bytes();
        let mut r = BinaryReader::new(&bytes);
        let (name, msg_type, seq_id) = r.read_message_begin().expect("header");
        assert_eq!(name, "ExecuteStatement");
        assert_eq!(msg_type, TMessageType::Call);
        assert_eq!(seq_id, 42);

        assert_eq!(r.read_field_begin().unwrap(), Some((TType::Bool, 1)));
        assert!(r.read_bool().unwrap());
        assert_eq!(r.read_field_begin().unwrap(), Some((TType::Byte, 2)));
        assert_eq!(r.read_byte().unwrap(), -7);
        assert_eq!(r.read_field_begin().unwrap(), Some((TType::I16, 3)));
        assert_eq!(r.read_i16().unwrap(), -1234);
        assert_eq!(r.read_field_begin().unwrap(), Some((TType::I32, 4)));
        assert_eq!(r.read_i32().unwrap(), 123_456);
        assert_eq!(r.read_field_begin().unwrap(), Some((TType::I64, 5)));
        assert_eq!(r.read_i64().unwrap(), -9_876_543_210);
        assert_eq!(r.read_field_begin().unwrap(), Some((TType::Double, 6)));
        assert!((r.read_double().unwrap() - 3.5).abs() < f64::EPSILON);
        assert_eq!(r.read_field_begin().unwrap(), Some((TType::String, 7)));
        assert_eq!(r.read_string().unwrap(), "hello");
        assert_eq!(r.read_field_begin().unwrap(), Some((TType::String, 8)));
        assert_eq!(r.read_bytes().unwrap(), vec![0xde, 0xad, 0xbe, 0xef]);
        assert_eq!(r.read_field_begin().unwrap(), Some((TType::List, 9)));
        assert_eq!(r.read_list_begin().unwrap(), (TType::I32, 2));
        assert_eq!(r.read_i32().unwrap(), 10);
        assert_eq!(r.read_i32().unwrap(), 20);
        assert_eq!(r.read_field_begin().unwrap(), Some((TType::Map, 10)));
        assert_eq!(r.read_map_begin().unwrap(), (TType::String, TType::I64, 1));
        assert_eq!(r.read_string().unwrap(), "k");
        assert_eq!(r.read_i64().unwrap(), 99);
        assert_eq!(r.read_field_begin().unwrap(), Some((TType::Struct, 11)));
        assert_eq!(r.read_field_begin().unwrap(), Some((TType::String, 1)));
        assert_eq!(r.read_string().unwrap(), "nested");
        assert_eq!(r.read_field_begin().unwrap(), None);
        assert_eq!(r.read_field_begin().unwrap(), None);
        assert_eq!(r.remaining(), 0);
    }

    #[test]
    fn skip_value_skips_unknown_struct_list_and_map_to_next_known_field() {
        let mut w = BinaryWriter::new();
        w.write_field_begin(TType::Struct, 99);
        w.write_field_begin(TType::List, 1);
        w.write_list_begin(TType::String, 2).unwrap();
        w.write_string("a").unwrap();
        w.write_string("b").unwrap();
        w.write_field_begin(TType::Map, 2);
        w.write_map_begin(TType::I32, TType::Bool, 1).unwrap();
        w.write_i32(7);
        w.write_bool(false);
        w.write_field_stop();

        w.write_field_begin(TType::I64, 5);
        w.write_i64(777);
        w.write_field_stop();

        let bytes = w.into_bytes();
        let mut r = BinaryReader::new(&bytes);
        let (tt, id) = r.read_field_begin().unwrap().unwrap();
        assert_eq!((tt, id), (TType::Struct, 99));
        r.skip_value(tt, 0).expect("skip unknown struct");

        assert_eq!(r.read_field_begin().unwrap(), Some((TType::I64, 5)));
        assert_eq!(r.read_i64().unwrap(), 777);
        assert_eq!(r.read_field_begin().unwrap(), None);
    }

    #[test]
    fn rejects_malformed_lengths_non_strict_header_and_excessive_depth() {
        let mut trunc = BinaryReader::new(&[0x80, 0x01]);
        assert!(matches!(
            trunc.read_message_begin(),
            Err(DatabricksError::Codec(_))
        ));

        let mut non_strict = BinaryWriter::new();
        non_strict.write_string("OpenSession").unwrap();
        let non_strict_bytes = non_strict.into_bytes();
        let mut ns_reader = BinaryReader::new(&non_strict_bytes);
        assert!(matches!(
            ns_reader.read_message_begin(),
            Err(DatabricksError::Codec(_))
        ));

        let mut neg = BinaryWriter::new();
        neg.write_i32(-5);
        let neg_bytes = neg.into_bytes();
        assert!(matches!(
            BinaryReader::new(&neg_bytes).read_string(),
            Err(DatabricksError::Codec(_))
        ));

        let mut huge = BinaryWriter::new();
        huge.write_i32((MAX_THRIFT_FRAME_BYTES as i32) + 1);
        let huge_bytes = huge.into_bytes();
        assert!(matches!(
            BinaryReader::new(&huge_bytes).read_bytes(),
            Err(DatabricksError::Codec(_))
        ));

        let mut deep = BinaryWriter::new();
        for _ in 0..=MAX_THRIFT_DEPTH {
            deep.write_field_begin(TType::Struct, 1);
        }
        for _ in 0..=MAX_THRIFT_DEPTH {
            deep.write_field_stop();
        }
        let deep_bytes = deep.into_bytes();
        let mut deep_reader = BinaryReader::new(&deep_bytes);
        assert!(matches!(
            deep_reader.skip_value(TType::Struct, 0),
            Err(DatabricksError::Codec(_))
        ));
    }

    #[test]
    fn decodes_application_exception_reply_into_thrift_error() {
        let mut w = BinaryWriter::new();
        w.write_message_begin("ExecuteStatement", TMessageType::Exception, 9)
            .unwrap();
        w.write_field_begin(TType::String, 1);
        w.write_string("unknown method ExecuteStatement").unwrap();
        w.write_field_begin(TType::I32, 2);
        w.write_i32(1);
        w.write_field_stop();

        let bytes = w.into_bytes();
        let mut r = BinaryReader::new(&bytes);
        let err = r.read_reply_header().expect_err("exception reply");
        match err {
            DatabricksError::Thrift {
                message,
                sqlstate,
                error_code,
            } => {
                assert_eq!(message, "unknown method ExecuteStatement");
                assert_eq!(sqlstate, None);
                assert_eq!(error_code, Some(1));
            }
            other => panic!("expected Thrift error, got {other:?}"),
        }

        let mut r2 = BinaryReader::new(&bytes);
        let (_name, msg_type, seq) = r2.read_message_begin().unwrap();
        assert_eq!(msg_type, TMessageType::Exception);
        assert_eq!(seq, 9);
        assert_eq!(
            r2.read_application_exception().unwrap(),
            "unknown method ExecuteStatement"
        );
    }

    #[test]
    fn checked_i32_len_and_writer_reject_lengths_exceeding_i32_max() {
        assert_eq!(checked_i32_len(0, "list").unwrap(), 0);
        assert_eq!(
            checked_i32_len(i32::MAX as usize, "binary").unwrap(),
            i32::MAX
        );

        let too_long = (i32::MAX as usize) + 1;
        for kind in ["binary", "list", "map"] {
            let err = checked_i32_len(too_long, kind).expect_err("must reject > i32::MAX");
            match err {
                DatabricksError::Codec(msg) => {
                    assert!(msg.contains(kind));
                    assert!(msg.contains("exceeds i32::MAX"));
                }
                other => panic!("expected Codec error, got {other:?}"),
            }
        }
        assert!(matches!(
            checked_i32_len(usize::MAX, "map"),
            Err(DatabricksError::Codec(_))
        ));

        let mut w = BinaryWriter::new();
        assert!(matches!(
            w.write_list_begin(TType::I32, too_long),
            Err(DatabricksError::Codec(_))
        ));
        assert!(matches!(
            w.write_map_begin(TType::String, TType::String, too_long),
            Err(DatabricksError::Codec(_))
        ));
        assert!(w.as_slice().is_empty());
    }
}
