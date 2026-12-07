use bytes::{Buf, BufMut, Bytes, BytesMut};

use crate::codecs::{CodecContext, encode_value_with_catalog};
use crate::errors::PostgresError;
use crate::result::{Format, PgValue};
use crate::types::TypeCatalog;

/// Canonical 11-byte PostgreSQL binary `COPY` file signature (`PGCOPY\n\xff\r\n\0`).
pub const PGCOPY_SIGNATURE: [u8; 11] = *b"PGCOPY\n\xff\r\n\0";

/// Default maximum decoded or encoded payload bytes per `COPY` row (`16 MiB`).
pub const DEFAULT_MAX_COPY_ROW_BYTES: usize = 16 * 1024 * 1024;

/// Default maximum byte length of a single binary `COPY` column payload (`16 MiB`).
pub const DEFAULT_MAX_COPY_FIELD_BYTES: usize = 16 * 1024 * 1024;

/// Default maximum `PGCOPY` binary header extension length (`64 KiB`).
pub const DEFAULT_MAX_COPY_EXTENSION_BYTES: usize = 64 * 1024;

/// Maximum payload size of a single outbound `CopyData` (`'d'`) wire frame (`64 KiB`).
pub const COPY_DATA_CHUNK_BYTES: usize = 64 * 1024;

/// Maximum UTF-8 byte length sent inside a `CopyFail` (`'f'`) message (`256` bytes).
pub const MAX_COPY_FAIL_REASON_BYTES: usize = 256;

pub(super) const PGCOPY_HEADER_BYTES: usize = 19;
const CRITICAL_COPY_FLAGS_MASK: u32 = 0xFFFF_0000;
const DECODER_PUSH_WINDOW_BYTES: usize = 64 * 1024;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum DecoderState {
    Header,
    Extension {
        remaining: usize,
    },
    FieldCount,
    FieldLength {
        remaining_fields: usize,
    },
    FieldBytes {
        remaining_fields: usize,
        remaining_bytes: usize,
    },
    Done,
    Failed,
}

/// Incremental PostgreSQL binary `COPY` (`PGCOPY`) row decoder retaining at most one in-progress row.
#[derive(Debug)]
pub struct BinaryCopyDecoder {
    expected_columns: usize,
    max_row_bytes: usize,
    max_field_bytes: usize,
    max_ext_bytes: usize,
    state: DecoderState,
    buf: BytesMut,
    field_buf: BytesMut,
    current_row: Vec<Option<Bytes>>,
    current_row_bytes: usize,
    ready_row: Option<Vec<Option<Bytes>>>,
    rows_decoded: u64,
}

impl BinaryCopyDecoder {
    /// Construct an incremental decoder expecting `expected_columns` per tuple with default caps
    /// (`16 MiB` row/field, `64 KiB` header extension).
    pub fn new(expected_columns: usize) -> Self {
        Self::with_limits(
            expected_columns,
            DEFAULT_MAX_COPY_ROW_BYTES,
            DEFAULT_MAX_COPY_FIELD_BYTES,
            DEFAULT_MAX_COPY_EXTENSION_BYTES,
        )
    }

    /// Construct an incremental decoder with explicit row, field, and extension byte ceilings.
    pub fn with_limits(
        expected_columns: usize,
        max_row_bytes: usize,
        max_field_bytes: usize,
        max_ext_bytes: usize,
    ) -> Self {
        Self {
            expected_columns,
            max_row_bytes,
            max_field_bytes,
            max_ext_bytes,
            state: DecoderState::Header,
            buf: BytesMut::new(),
            field_buf: BytesMut::new(),
            current_row: Vec::new(),
            current_row_bytes: 0,
            ready_row: None,
            rows_decoded: 0,
        }
    }

    /// Feed a `CopyData` payload chunk into the incremental state machine.
    pub fn push(&mut self, chunk: &[u8]) -> Result<(), PostgresError> {
        if self.state == DecoderState::Failed {
            return Err(PostgresError::Data(
                "BinaryCopyDecoder cannot accept data after a prior framing failure".to_string(),
            ));
        }
        if chunk.is_empty() {
            return Ok(());
        }
        if self.state == DecoderState::Done {
            self.state = DecoderState::Failed;
            return Err(PostgresError::Data(
                "unexpected trailing bytes after PGCOPY binary trailer (-1)".to_string(),
            ));
        }

        let mut offset = 0usize;
        while offset < chunk.len() {
            if self.ready_row.is_some() {
                let remaining = &chunk[offset..];
                self.buf.extend_from_slice(remaining);
                return Ok(());
            }
            let take = (chunk.len() - offset).min(DECODER_PUSH_WINDOW_BYTES);
            self.buf.extend_from_slice(&chunk[offset..offset + take]);
            offset += take;
            self.advance_until_row_or_need_more()?;
        }
        Ok(())
    }

    /// Pull the next decoded row (`Some(fields)`) if complete, or `Ok(None)` when awaiting more
    /// `CopyData` bytes or once the `-1i16` trailer has been consumed.
    pub fn next_row(&mut self) -> Result<Option<Vec<Option<Bytes>>>, PostgresError> {
        if let Some(row) = self.ready_row.take() {
            return Ok(Some(row));
        }
        if self.state == DecoderState::Failed {
            return Err(PostgresError::Data(
                "BinaryCopyDecoder is in failed state".to_string(),
            ));
        }
        self.advance_until_row_or_need_more()?;
        Ok(self.ready_row.take())
    }

    /// Verify that the `PGCOPY` header, all tuples, and the exact `-1i16` trailer completed with
    /// zero truncated or trailing bytes, returning the total decoded row count.
    pub fn finish(mut self) -> Result<u64, PostgresError> {
        if self.state == DecoderState::Failed {
            return Err(PostgresError::Data(
                "BinaryCopyDecoder cannot finish after a framing error".to_string(),
            ));
        }
        if self.ready_row.is_some() {
            return Err(PostgresError::Data(
                "BinaryCopyDecoder finished with an unconsumed decoded row".to_string(),
            ));
        }
        if !self.buf.is_empty() && self.state != DecoderState::Done {
            self.advance_until_row_or_need_more()?;
            if self.ready_row.is_some() {
                return Err(PostgresError::Data(
                    "BinaryCopyDecoder finished with unread row data in buffer".to_string(),
                ));
            }
        }
        match self.state {
            DecoderState::Done => {
                if !self.buf.is_empty() {
                    return Err(PostgresError::Data(
                        "unexpected trailing bytes after PGCOPY binary trailer (-1)".to_string(),
                    ));
                }
                Ok(self.rows_decoded)
            }
            DecoderState::Header => Err(PostgresError::Data(
                "truncated PGCOPY binary header before CopyDone".to_string(),
            )),
            DecoderState::Extension { .. } => Err(PostgresError::Data(
                "truncated PGCOPY binary header extension before CopyDone".to_string(),
            )),
            DecoderState::FieldCount => Err(PostgresError::Data(
                "missing or truncated PGCOPY -1 trailer before CopyDone".to_string(),
            )),
            DecoderState::FieldLength { .. } | DecoderState::FieldBytes { .. } => Err(
                PostgresError::Data("truncated PGCOPY binary row before CopyDone".to_string()),
            ),
            DecoderState::Failed => Err(PostgresError::Data(
                "BinaryCopyDecoder cannot finish after failure".to_string(),
            )),
        }
    }

    fn fail(&mut self, msg: impl Into<String>) -> Result<(), PostgresError> {
        self.state = DecoderState::Failed;
        self.buf.clear();
        self.field_buf.clear();
        self.current_row.clear();
        self.ready_row = None;
        Err(PostgresError::Data(msg.into()))
    }

    fn complete_current_field(
        &mut self,
        value: Option<Bytes>,
        remaining_fields: usize,
    ) -> Result<(), PostgresError> {
        self.current_row.push(value);
        let next_remaining = remaining_fields - 1;
        if next_remaining == 0 {
            self.rows_decoded = self.rows_decoded.checked_add(1).ok_or_else(|| {
                self.state = DecoderState::Failed;
                PostgresError::Data("PGCOPY decoded row counter overflowed u64".to_string())
            })?;
            self.current_row_bytes = 0;
            self.state = DecoderState::FieldCount;
            self.ready_row = Some(std::mem::take(&mut self.current_row));
        } else {
            self.state = DecoderState::FieldLength {
                remaining_fields: next_remaining,
            };
        }
        Ok(())
    }

    fn advance_until_row_or_need_more(&mut self) -> Result<(), PostgresError> {
        while self.ready_row.is_none() {
            match self.state {
                DecoderState::Header => {
                    let check_sig = self.buf.len().min(PGCOPY_SIGNATURE.len());
                    if self.buf[..check_sig] != PGCOPY_SIGNATURE[..check_sig] {
                        return self.fail("invalid PGCOPY binary signature");
                    }
                    if self.buf.len() < PGCOPY_HEADER_BYTES {
                        return Ok(());
                    }
                    let flags = u32::from_be_bytes([
                        self.buf[11],
                        self.buf[12],
                        self.buf[13],
                        self.buf[14],
                    ]);
                    if flags & CRITICAL_COPY_FLAGS_MASK != 0 {
                        return self.fail(format!(
                            "unsupported critical or OID flags 0x{flags:08x} in PGCOPY binary header"
                        ));
                    }
                    let raw_ext = i32::from_be_bytes([
                        self.buf[15],
                        self.buf[16],
                        self.buf[17],
                        self.buf[18],
                    ]);
                    if raw_ext < 0 {
                        return self
                            .fail(format!("negative PGCOPY header extension length {raw_ext}"));
                    }
                    let ext_len = raw_ext as usize;
                    if ext_len > self.max_ext_bytes {
                        return self.fail(format!(
                            "PGCOPY header extension length {ext_len} exceeds cap {}",
                            self.max_ext_bytes
                        ));
                    }
                    self.buf.advance(PGCOPY_HEADER_BYTES);
                    self.state = if ext_len == 0 {
                        DecoderState::FieldCount
                    } else {
                        DecoderState::Extension { remaining: ext_len }
                    };
                }
                DecoderState::Extension { mut remaining } => {
                    if self.buf.is_empty() {
                        return Ok(());
                    }
                    let drop_n = remaining.min(self.buf.len());
                    self.buf.advance(drop_n);
                    remaining -= drop_n;
                    self.state = if remaining == 0 {
                        DecoderState::FieldCount
                    } else {
                        DecoderState::Extension { remaining }
                    };
                }
                DecoderState::FieldCount => {
                    if self.buf.len() < 2 {
                        return Ok(());
                    }
                    let count = i16::from_be_bytes([self.buf[0], self.buf[1]]);
                    self.buf.advance(2);
                    if count == -1 {
                        if !self.buf.is_empty() {
                            return self.fail(
                                "unexpected trailing bytes after PGCOPY binary trailer (-1)",
                            );
                        }
                        self.state = DecoderState::Done;
                        return Ok(());
                    }
                    if count < -1 {
                        return self.fail(format!("invalid negative PGCOPY field count {count}"));
                    }
                    let cols = count as usize;
                    if cols != self.expected_columns {
                        return self.fail(format!(
                            "PGCOPY tuple field count {cols} does not match expected column count {}",
                            self.expected_columns
                        ));
                    }
                    self.current_row.clear();
                    self.current_row.reserve(cols.min(64));
                    self.current_row_bytes = 0;
                    if cols == 0 {
                        self.rows_decoded = self.rows_decoded.checked_add(1).ok_or_else(|| {
                            self.state = DecoderState::Failed;
                            PostgresError::Data(
                                "PGCOPY decoded row counter overflowed u64".to_string(),
                            )
                        })?;
                        self.ready_row = Some(Vec::new());
                        return Ok(());
                    }
                    self.state = DecoderState::FieldLength {
                        remaining_fields: cols,
                    };
                }
                DecoderState::FieldLength { remaining_fields } => {
                    if self.buf.len() < 4 {
                        return Ok(());
                    }
                    let flen =
                        i32::from_be_bytes([self.buf[0], self.buf[1], self.buf[2], self.buf[3]]);
                    self.buf.advance(4);
                    if flen == -1 {
                        self.complete_current_field(None, remaining_fields)?;
                    } else if flen < -1 {
                        return self.fail(format!("invalid negative PGCOPY field length {flen}"));
                    } else if flen == 0 {
                        self.complete_current_field(Some(Bytes::new()), remaining_fields)?;
                    } else {
                        let flen_usize = flen as usize;
                        if flen_usize > self.max_field_bytes {
                            return self.fail(format!(
                                "PGCOPY field length {flen_usize} exceeds max_field_bytes {}",
                                self.max_field_bytes
                            ));
                        }
                        let Some(next_row_bytes) = self.current_row_bytes.checked_add(flen_usize)
                        else {
                            return self.fail("PGCOPY cumulative row byte length overflow");
                        };
                        if next_row_bytes > self.max_row_bytes {
                            return self.fail(format!(
                                "PGCOPY row payload size {next_row_bytes} exceeds max_row_bytes {}",
                                self.max_row_bytes
                            ));
                        }
                        self.current_row_bytes = next_row_bytes;
                        if self.buf.len() >= flen_usize {
                            let bytes = self.buf.split_to(flen_usize).freeze();
                            self.complete_current_field(Some(bytes), remaining_fields)?;
                        } else {
                            self.field_buf.clear();
                            if !self.buf.is_empty() {
                                let avail = self.buf.len();
                                self.field_buf.extend_from_slice(&self.buf);
                                self.buf.clear();
                                self.state = DecoderState::FieldBytes {
                                    remaining_fields,
                                    remaining_bytes: flen_usize - avail,
                                };
                            } else {
                                self.state = DecoderState::FieldBytes {
                                    remaining_fields,
                                    remaining_bytes: flen_usize,
                                };
                            }
                            return Ok(());
                        }
                    }
                }
                DecoderState::FieldBytes {
                    remaining_fields,
                    mut remaining_bytes,
                } => {
                    if self.buf.is_empty() {
                        return Ok(());
                    }
                    let take = remaining_bytes.min(self.buf.len());
                    self.field_buf.extend_from_slice(&self.buf[..take]);
                    self.buf.advance(take);
                    remaining_bytes -= take;
                    if remaining_bytes == 0 {
                        let completed = self.field_buf.split().freeze();
                        self.complete_current_field(Some(completed), remaining_fields)?;
                    } else {
                        self.state = DecoderState::FieldBytes {
                            remaining_fields,
                            remaining_bytes,
                        };
                        return Ok(());
                    }
                }
                DecoderState::Done => {
                    if !self.buf.is_empty() {
                        return self
                            .fail("unexpected trailing bytes after PGCOPY binary trailer (-1)");
                    }
                    return Ok(());
                }
                DecoderState::Failed => {
                    return Err(PostgresError::Data(
                        "BinaryCopyDecoder is in failed state".to_string(),
                    ));
                }
            }
        }
        Ok(())
    }
}

/// Incremental PostgreSQL binary `COPY` (`PGCOPY`) tuple encoder delegating field serialization
/// to [`encode_value_with_catalog`] in [`Format::Binary`] without `DataRow` framing.
#[derive(Debug)]
pub struct BinaryCopyEncoder {
    expected_columns: usize,
    max_row_bytes: usize,
    max_field_bytes: usize,
    header_written: bool,
    finished: bool,
    row_scratch: BytesMut,
    field_scratch: BytesMut,
}

impl BinaryCopyEncoder {
    /// Construct a binary `COPY` encoder for `expected_columns` (`0..=i16::MAX`).
    pub fn new(expected_columns: usize) -> Result<Self, PostgresError> {
        Self::with_limits(
            expected_columns,
            DEFAULT_MAX_COPY_ROW_BYTES,
            DEFAULT_MAX_COPY_FIELD_BYTES,
        )
    }

    /// Construct a binary `COPY` encoder with explicit row and field byte caps.
    pub fn with_limits(
        expected_columns: usize,
        max_row_bytes: usize,
        max_field_bytes: usize,
    ) -> Result<Self, PostgresError> {
        if i16::try_from(expected_columns).is_err() {
            return Err(PostgresError::Data(format!(
                "PGCOPY expected_columns {expected_columns} exceeds i16::MAX ({})",
                i16::MAX
            )));
        }
        Ok(Self {
            expected_columns,
            max_row_bytes,
            max_field_bytes,
            header_written: false,
            finished: false,
            row_scratch: BytesMut::new(),
            field_scratch: BytesMut::new(),
        })
    }

    /// Idempotently write the 19-byte `PGCOPY` header (`signature + 0u32 flags + 0u32 ext_len`).
    pub fn write_header(&mut self, out: &mut BytesMut) {
        if self.header_written {
            return;
        }
        out.reserve(PGCOPY_HEADER_BYTES);
        out.extend_from_slice(&PGCOPY_SIGNATURE);
        out.put_u32(0);
        out.put_u32(0);
        self.header_written = true;
    }

    /// Encode one row of [`PgValue`] cells using [`encode_value_with_catalog`] in [`Format::Binary`],
    /// validating arity, binary type compatibility, `TemporalText` refusal, and byte ceilings before
    /// appending to `out`.
    pub fn encode_row_values(
        &mut self,
        column_oids: &[u32],
        row: &[PgValue],
        ctx: &CodecContext,
        catalog: &TypeCatalog,
        out: &mut BytesMut,
    ) -> Result<(), PostgresError> {
        if self.finished {
            return Err(PostgresError::Data(
                "cannot encode row after PGCOPY binary trailer was written".to_string(),
            ));
        }
        if column_oids.len() != self.expected_columns {
            return Err(PostgresError::Data(format!(
                "COPY column_oids length {} does not match expected column count {}",
                column_oids.len(),
                self.expected_columns
            )));
        }
        if row.len() != self.expected_columns {
            return Err(PostgresError::Data(format!(
                "COPY row length {} does not match expected column count {}",
                row.len(),
                self.expected_columns
            )));
        }

        let mut field_ctx = ctx.clone();
        field_ctx.max_field_bytes = field_ctx.max_field_bytes.min(self.max_field_bytes);

        self.row_scratch.clear();
        self.row_scratch
            .put_i16(i16::try_from(self.expected_columns).expect("validated <= i16::MAX"));
        let mut row_payload_bytes = 0usize;

        for (val, &oid) in row.iter().zip(column_oids.iter()) {
            if matches!(val, PgValue::Null) {
                self.row_scratch.put_i32(-1);
                continue;
            }
            self.field_scratch.clear();
            encode_value_with_catalog(
                val,
                oid,
                Format::Binary,
                &mut self.field_scratch,
                &field_ctx,
                catalog,
            )?;
            let flen = self.field_scratch.len();
            if flen > self.max_field_bytes {
                self.field_scratch.clear();
                self.row_scratch.clear();
                return Err(PostgresError::Data(format!(
                    "encoded COPY field length {flen} exceeds max_field_bytes {}",
                    self.max_field_bytes
                )));
            }
            let flen_i32 = i32::try_from(flen).map_err(|_| {
                PostgresError::Data(format!("encoded COPY field length {flen} exceeds i32::MAX"))
            })?;
            row_payload_bytes = row_payload_bytes.checked_add(flen).ok_or_else(|| {
                PostgresError::Data("encoded COPY row payload size overflowed".to_string())
            })?;
            if row_payload_bytes > self.max_row_bytes {
                self.field_scratch.clear();
                self.row_scratch.clear();
                return Err(PostgresError::Data(format!(
                    "encoded COPY row payload {row_payload_bytes} exceeds max_row_bytes {}",
                    self.max_row_bytes
                )));
            }
            self.row_scratch.put_i32(flen_i32);
            self.row_scratch.extend_from_slice(&self.field_scratch);
        }

        self.write_header(out);
        out.extend_from_slice(&self.row_scratch);
        self.row_scratch.clear();
        self.field_scratch.clear();
        Ok(())
    }

    /// Encode one row of pre-serialized binary field payloads (`None` -> `-1i32` NULL) into `out`.
    pub fn encode_raw_row(
        &mut self,
        fields: &[Option<&[u8]>],
        out: &mut BytesMut,
    ) -> Result<(), PostgresError> {
        if self.finished {
            return Err(PostgresError::Data(
                "cannot encode raw row after PGCOPY binary trailer was written".to_string(),
            ));
        }
        if fields.len() != self.expected_columns {
            return Err(PostgresError::Data(format!(
                "COPY raw row length {} does not match expected column count {}",
                fields.len(),
                self.expected_columns
            )));
        }

        let mut row_payload_bytes = 0usize;
        let mut wire_tuple_bytes = 2usize;
        for field in fields {
            wire_tuple_bytes = wire_tuple_bytes
                .checked_add(4)
                .ok_or_else(|| PostgresError::Data("COPY tuple frame overflow".to_string()))?;
            if let Some(slice) = field {
                if slice.len() > self.max_field_bytes {
                    return Err(PostgresError::Data(format!(
                        "COPY raw field length {} exceeds max_field_bytes {}",
                        slice.len(),
                        self.max_field_bytes
                    )));
                }
                if i32::try_from(slice.len()).is_err() {
                    return Err(PostgresError::Data(format!(
                        "COPY raw field length {} exceeds i32::MAX",
                        slice.len()
                    )));
                }
                row_payload_bytes =
                    row_payload_bytes.checked_add(slice.len()).ok_or_else(|| {
                        PostgresError::Data("COPY cumulative row byte length overflow".to_string())
                    })?;
                if row_payload_bytes > self.max_row_bytes {
                    return Err(PostgresError::Data(format!(
                        "COPY raw row payload {row_payload_bytes} exceeds max_row_bytes {}",
                        self.max_row_bytes
                    )));
                }
                wire_tuple_bytes = wire_tuple_bytes
                    .checked_add(slice.len())
                    .ok_or_else(|| PostgresError::Data("COPY tuple frame overflow".to_string()))?;
            }
        }

        self.write_header(out);
        out.reserve(wire_tuple_bytes);
        out.put_i16(i16::try_from(self.expected_columns).expect("validated <= i16::MAX"));
        for field in fields {
            match field {
                None => out.put_i32(-1),
                Some(slice) => {
                    out.put_i32(i32::try_from(slice.len()).expect("validated <= i32::MAX"));
                    out.extend_from_slice(slice);
                }
            }
        }
        Ok(())
    }

    /// Write the `PGCOPY` header if no rows were written yet and append the single `-1i16` (`0xFFFF`) trailer.
    pub fn finish_trailer(&mut self, out: &mut BytesMut) -> Result<(), PostgresError> {
        if self.finished {
            return Err(PostgresError::Data(
                "PGCOPY binary trailer (-1) has already been written".to_string(),
            ));
        }
        self.write_header(out);
        out.put_i16(-1);
        self.finished = true;
        Ok(())
    }

    pub(crate) const fn expected_columns(&self) -> usize {
        self.expected_columns
    }

    pub(crate) const fn max_row_bytes(&self) -> usize {
        self.max_row_bytes
    }

    pub(crate) const fn max_field_bytes(&self) -> usize {
        self.max_field_bytes
    }

    pub(crate) const fn is_finished(&self) -> bool {
        self.finished
    }

    pub(crate) const fn is_header_written(&self) -> bool {
        self.header_written
    }

    pub(crate) fn set_header_written(&mut self, written: bool) {
        self.header_written = written;
    }
}

/// Parse an exact `"COPY <n>"` command completion tag into its `u64` row count.
pub(crate) fn parse_copy_command_tag(tag: &str) -> Result<u64, PostgresError> {
    let rest = tag.strip_prefix("COPY ").ok_or_else(|| {
        PostgresError::Protocol(format!(
            "expected `COPY <n>` CommandComplete tag, got {tag:?}"
        ))
    })?;
    if rest.is_empty() || !rest.bytes().all(|b| b.is_ascii_digit()) {
        return Err(PostgresError::Protocol(format!(
            "malformed row count in COPY CommandComplete tag {tag:?}"
        )));
    }
    rest.parse::<u64>().map_err(|e| {
        PostgresError::Protocol(format!(
            "row count overflow in COPY CommandComplete tag {tag:?}: {e}"
        ))
    })
}

/// Sanitize a `CopyFail` abort diagnostic to NUL-free valid UTF-8 of at most [`MAX_COPY_FAIL_REASON_BYTES`] (`256`) bytes.
pub(crate) fn sanitize_copy_fail_reason(reason: &str) -> String {
    let cleaned = if reason.is_empty() {
        "COPY FROM aborted".to_string()
    } else if reason.as_bytes().contains(&0) {
        reason.replace('\0', "?")
    } else {
        reason.to_owned()
    };
    if cleaned.len() <= MAX_COPY_FAIL_REASON_BYTES {
        return cleaned;
    }
    let mut end = MAX_COPY_FAIL_REASON_BYTES;
    while end > 0 && !cleaned.is_char_boundary(end) {
        end -= 1;
    }
    cleaned[..end].to_owned()
}
