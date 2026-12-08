//! TDS 5.0 control token decoders and streaming [`TokenStreamReader`].

use std::collections::VecDeque;

use tokio::io::AsyncRead;

use crate::codecs::temporal::decode_column_value;
use crate::codecs::text::{decode_utf8_non_null, decode_utf16le_non_null};
use crate::codecs::{SybaseCellValue, SybaseColumnMeta, SybaseTypeId};
use crate::errors::SybaseError;
use crate::tds::packet::TdsPacketStream;
use crate::tds::rowfmt::{
    TDS_ROW_COLUMNSTATUS, decode_paramfmt, decode_rowfmt, decode_rowfmt2, empty_cell_for_column,
};

/// Bitfield wrapper for `DONE` / `DONEPROC` / `DONEINPROC` status flags.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct DoneStatus(pub u16);

impl DoneStatus {
    pub const MORE: u16 = 0x0001;
    pub const ERROR: u16 = 0x0002;
    pub const INXACT: u16 = 0x0004;
    pub const PROC: u16 = 0x0008;
    pub const COUNT: u16 = 0x0010;
    pub const ATTN: u16 = 0x0020;
    pub const EVENT: u16 = 0x0040;

    pub const fn has_more(self) -> bool {
        (self.0 & Self::MORE) != 0
    }

    pub const fn has_error(self) -> bool {
        (self.0 & Self::ERROR) != 0
    }

    pub const fn in_xact(self) -> bool {
        (self.0 & Self::INXACT) != 0
    }

    pub const fn has_count(self) -> bool {
        (self.0 & Self::COUNT) != 0
    }

    pub const fn is_attn(self) -> bool {
        (self.0 & Self::ATTN) != 0
    }
}

/// Decoded `DONE` (`0xFD`), `DONEPROC` (`0xFE`), or `DONEINPROC` (`0xFF`) token.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct DoneToken {
    pub status: DoneStatus,
    pub transtate: u16,
    pub count: i32,
}

/// Decoded `TDS_EED` (`0xE5`) or normalized legacy `TDS_ERROR` (`0xAA`) / `TDS_INFO` (`0xAB`) token.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct EedToken {
    pub msgno: i32,
    pub state: u8,
    pub severity: u8,
    pub sqlstate: String,
    pub has_params: bool,
    pub transtate: u16,
    pub message: String,
    pub server_name: String,
    pub proc_name: String,
    pub line_num: u16,
}

/// Decoded `TDS_ENVCHANGE` (`0xE3`) entry.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum EnvChange {
    Database { new: String, old: String },
    Language { new: String, old: String },
    Charset { new: String, old: String },
    PacketSize { new: u16, old: u16 },
    Other(u8),
}

/// Decoded TDS 5.0 reply token.
#[derive(Clone, Debug, PartialEq)]
pub enum TdsToken {
    RowFmt(Vec<SybaseColumnMeta>),
    Row(Vec<SybaseCellValue>),
    ParamFmt(Vec<SybaseColumnMeta>),
    Params(Vec<SybaseCellValue>),
    Done(DoneToken),
    DoneProc(DoneToken),
    DoneInProc(DoneToken),
    Eed(EedToken),
    Msg {
        status: u8,
        msg_id: u16,
    },
    EnvChange(EnvChange),
    ReturnStatus(i32),
    LoginAck {
        status: u8,
        tds_version: [u8; 4],
        server_name: String,
        server_version: [u8; 4],
    },
    Capability(Vec<u8>),
    DynamicAck {
        op: u8,
        status: u8,
        id: String,
    },
}

fn read_u8_slice(cur: &mut &[u8]) -> Result<u8, SybaseError> {
    let Some((&b, rest)) = cur.split_first() else {
        return Err(SybaseError::protocol("truncated token body (u8)"));
    };
    *cur = rest;
    Ok(b)
}

fn read_u16_le_slice(cur: &mut &[u8]) -> Result<u16, SybaseError> {
    if cur.len() < 2 {
        return Err(SybaseError::protocol("truncated token body (u16)"));
    }
    let val = u16::from_le_bytes([cur[0], cur[1]]);
    *cur = &cur[2..];
    Ok(val)
}

fn read_i32_le_slice(cur: &mut &[u8]) -> Result<i32, SybaseError> {
    if cur.len() < 4 {
        return Err(SybaseError::protocol("truncated token body (i32)"));
    }
    let val = i32::from_le_bytes([cur[0], cur[1], cur[2], cur[3]]);
    *cur = &cur[4..];
    Ok(val)
}

fn read_bytes_slice<'a>(cur: &mut &'a [u8], len: usize) -> Result<&'a [u8], SybaseError> {
    if cur.len() < len {
        return Err(SybaseError::protocol(format!(
            "truncated token body: expected {len} bytes, got {}",
            cur.len()
        )));
    }
    let slice = &cur[..len];
    *cur = &cur[len..];
    Ok(slice)
}

fn decode_lossy_utf8(bytes: &[u8]) -> String {
    String::from_utf8_lossy(bytes).into_owned()
}

fn decode_eed_body(mut body: &[u8]) -> Result<EedToken, SybaseError> {
    let msgno = read_i32_le_slice(&mut body)?;
    let state = read_u8_slice(&mut body)?;
    let severity = read_u8_slice(&mut body)?;
    let sqlstate_len = usize::from(read_u8_slice(&mut body)?);
    let sqlstate = decode_lossy_utf8(read_bytes_slice(&mut body, sqlstate_len)?);
    let status = read_u8_slice(&mut body)?;
    let transtate = read_u16_le_slice(&mut body)?;
    let msg_len = usize::from(read_u16_le_slice(&mut body)?);
    let message = decode_lossy_utf8(read_bytes_slice(&mut body, msg_len)?);
    let server_len = usize::from(read_u8_slice(&mut body)?);
    let server_name = decode_lossy_utf8(read_bytes_slice(&mut body, server_len)?);
    let proc_len = usize::from(read_u8_slice(&mut body)?);
    let proc_name = decode_lossy_utf8(read_bytes_slice(&mut body, proc_len)?);
    let line_num = read_u16_le_slice(&mut body)?;
    Ok(EedToken {
        msgno,
        state,
        severity,
        sqlstate,
        has_params: (status & 0x01) != 0,
        transtate,
        message,
        server_name,
        proc_name,
        line_num,
    })
}

fn decode_legacy_error_info_body(mut body: &[u8]) -> Result<EedToken, SybaseError> {
    let msgno = read_i32_le_slice(&mut body)?;
    let state = read_u8_slice(&mut body)?;
    let severity = read_u8_slice(&mut body)?;
    let msg_len = usize::from(read_u16_le_slice(&mut body)?);
    let message = decode_lossy_utf8(read_bytes_slice(&mut body, msg_len)?);
    let server_len = usize::from(read_u8_slice(&mut body)?);
    let server_name = decode_lossy_utf8(read_bytes_slice(&mut body, server_len)?);
    let proc_len = usize::from(read_u8_slice(&mut body)?);
    let proc_name = decode_lossy_utf8(read_bytes_slice(&mut body, proc_len)?);
    let line_num = read_u16_le_slice(&mut body)?;
    Ok(EedToken {
        msgno,
        state,
        severity,
        sqlstate: String::new(),
        has_params: false,
        transtate: 0,
        message,
        server_name,
        proc_name,
        line_num,
    })
}

fn decode_envchange_body(mut body: &[u8]) -> Result<Vec<EnvChange>, SybaseError> {
    let mut entries = Vec::new();
    while !body.is_empty() {
        let env_type = read_u8_slice(&mut body)?;
        let new_len = usize::from(read_u8_slice(&mut body)?);
        let new_bytes = read_bytes_slice(&mut body, new_len)?;
        let old_len = usize::from(read_u8_slice(&mut body)?);
        let old_bytes = read_bytes_slice(&mut body, old_len)?;
        let new_str = decode_lossy_utf8(new_bytes);
        let old_str = decode_lossy_utf8(old_bytes);
        let entry = match env_type {
            1 => EnvChange::Database {
                new: new_str,
                old: old_str,
            },
            2 => EnvChange::Language {
                new: new_str,
                old: old_str,
            },
            3 => EnvChange::Charset {
                new: new_str,
                old: old_str,
            },
            4 => {
                let new_sz = new_str.trim().parse::<u16>().map_err(|e| {
                    SybaseError::protocol(format!("invalid ENVCHANGE packet size `{new_str}`: {e}"))
                })?;
                let old_sz = if old_str.trim().is_empty() {
                    512
                } else {
                    old_str.trim().parse::<u16>().map_err(|e| {
                        SybaseError::protocol(format!(
                            "invalid ENVCHANGE old packet size `{old_str}`: {e}"
                        ))
                    })?
                };
                EnvChange::PacketSize {
                    new: new_sz,
                    old: old_sz,
                }
            }
            other => EnvChange::Other(other),
        };
        entries.push(entry);
    }
    Ok(entries)
}

fn decode_loginack_body(mut body: &[u8]) -> Result<TdsToken, SybaseError> {
    let status = read_u8_slice(&mut body)?;
    let tds_v = read_bytes_slice(&mut body, 4)?;
    let tds_version = [tds_v[0], tds_v[1], tds_v[2], tds_v[3]];
    let name_len = usize::from(read_u8_slice(&mut body)?);
    let server_name = decode_lossy_utf8(read_bytes_slice(&mut body, name_len)?);
    let srv_v = read_bytes_slice(&mut body, 4)?;
    let server_version = [srv_v[0], srv_v[1], srv_v[2], srv_v[3]];
    Ok(TdsToken::LoginAck {
        status,
        tds_version,
        server_name,
        server_version,
    })
}

fn decode_dynamic_ack_body(mut body: &[u8]) -> Result<TdsToken, SybaseError> {
    let op = read_u8_slice(&mut body)?;
    let status = read_u8_slice(&mut body)?;
    let id_len = usize::from(read_u8_slice(&mut body)?);
    let id = decode_lossy_utf8(read_bytes_slice(&mut body, id_len)?);
    Ok(TdsToken::DynamicAck { op, status, id })
}

/// Streaming TDS 5.0 reply token reader retaining active row and parameter formats.
#[derive(Debug, Default)]
pub struct TokenStreamReader {
    packet_stream: TdsPacketStream,
    current_rowfmt: Option<Vec<SybaseColumnMeta>>,
    current_paramfmt: Option<Vec<SybaseColumnMeta>>,
    pending_tokens: VecDeque<TdsToken>,
}

impl TokenStreamReader {
    /// Construct a new [`TokenStreamReader`].
    pub fn new() -> Self {
        Self::default()
    }

    /// Borrow the underlying [`TdsPacketStream`].
    pub fn packet_stream_mut(&mut self) -> &mut TdsPacketStream {
        &mut self.packet_stream
    }

    /// Clear cached row and parameter formats without discarding packet buffer state.
    pub fn clear_formats(&mut self) {
        self.current_rowfmt = None;
        self.current_paramfmt = None;
    }

    /// Reset packet buffer, cached formats, and queued tokens.
    pub fn reset(&mut self) {
        self.packet_stream.reset();
        self.current_rowfmt = None;
        self.current_paramfmt = None;
        self.pending_tokens.clear();
    }

    /// Return the most recently received row format, if any.
    pub fn current_rowfmt(&self) -> Option<&[SybaseColumnMeta]> {
        self.current_rowfmt.as_deref()
    }

    /// Return the most recently received parameter format, if any.
    pub fn current_paramfmt(&self) -> Option<&[SybaseColumnMeta]> {
        self.current_paramfmt.as_deref()
    }

    async fn read_len_prefixed_u16<R: AsyncRead + Unpin>(
        &mut self,
        reader: &mut R,
    ) -> Result<Vec<u8>, SybaseError> {
        let len = usize::from(self.packet_stream.read_u16_le(reader).await?);
        let mut buf = vec![0u8; len];
        if len > 0 {
            self.packet_stream
                .read_exact_bytes(reader, &mut buf)
                .await?;
        }
        Ok(buf)
    }

    async fn read_len_prefixed_u32<R: AsyncRead + Unpin>(
        &mut self,
        reader: &mut R,
    ) -> Result<Vec<u8>, SybaseError> {
        let len = self.packet_stream.read_u32_le(reader).await? as usize;
        let mut buf = vec![0u8; len];
        if len > 0 {
            self.packet_stream
                .read_exact_bytes(reader, &mut buf)
                .await?;
        }
        Ok(buf)
    }

    async fn read_done<R: AsyncRead + Unpin>(
        &mut self,
        reader: &mut R,
    ) -> Result<DoneToken, SybaseError> {
        let status = DoneStatus(self.packet_stream.read_u16_le(reader).await?);
        let transtate = self.packet_stream.read_u16_le(reader).await?;
        let count = self.packet_stream.read_i32_le(reader).await?;
        Ok(DoneToken {
            status,
            transtate,
            count,
        })
    }

    async fn read_tuple_values<R: AsyncRead + Unpin>(
        &mut self,
        reader: &mut R,
        columns: &[SybaseColumnMeta],
    ) -> Result<Vec<SybaseCellValue>, SybaseError> {
        let mut row = Vec::with_capacity(columns.len());
        let mut scratch = Vec::new();
        for col in columns {
            if (col.status & TDS_ROW_COLUMNSTATUS) != 0 {
                match self.packet_stream.read_u8(reader).await? {
                    0x00 => {}
                    0x01 => {
                        row.push(SybaseCellValue::Null);
                        continue;
                    }
                    0x02 => {
                        row.push(empty_cell_for_column(col));
                        continue;
                    }
                    other => {
                        return Err(SybaseError::protocol(format!(
                            "invalid TDS column status byte 0x{other:02X}"
                        )));
                    }
                }
            }

            let cell = match col.data_type {
                SybaseTypeId::Null => SybaseCellValue::Null,
                SybaseTypeId::Bit | SybaseTypeId::Int1 | SybaseTypeId::SInt1 => {
                    let mut raw = [0u8; 1];
                    self.packet_stream
                        .read_exact_bytes(reader, &mut raw)
                        .await?;
                    decode_column_value(col, &raw)?
                }
                SybaseTypeId::Int2 | SybaseTypeId::UInt2 => {
                    let mut raw = [0u8; 2];
                    self.packet_stream
                        .read_exact_bytes(reader, &mut raw)
                        .await?;
                    decode_column_value(col, &raw)?
                }
                SybaseTypeId::Int4
                | SybaseTypeId::UInt4
                | SybaseTypeId::Flt4
                | SybaseTypeId::Money4
                | SybaseTypeId::Date
                | SybaseTypeId::Time
                | SybaseTypeId::DateTime4 => {
                    let mut raw = [0u8; 4];
                    self.packet_stream
                        .read_exact_bytes(reader, &mut raw)
                        .await?;
                    decode_column_value(col, &raw)?
                }
                SybaseTypeId::Int8
                | SybaseTypeId::UInt8
                | SybaseTypeId::Flt8
                | SybaseTypeId::Money
                | SybaseTypeId::DateTime => {
                    let mut raw = [0u8; 8];
                    self.packet_stream
                        .read_exact_bytes(reader, &mut raw)
                        .await?;
                    decode_column_value(col, &raw)?
                }
                SybaseTypeId::IntN
                | SybaseTypeId::UIntN
                | SybaseTypeId::FltN
                | SybaseTypeId::MoneyN
                | SybaseTypeId::DecimalN
                | SybaseTypeId::NumericN
                | SybaseTypeId::DateN
                | SybaseTypeId::TimeN
                | SybaseTypeId::DateTimeN
                | SybaseTypeId::BigDateTimeN
                | SybaseTypeId::BigTimeN
                | SybaseTypeId::Char
                | SybaseTypeId::VarChar
                | SybaseTypeId::Binary
                | SybaseTypeId::VarBinary => {
                    let len = usize::from(self.packet_stream.read_u8(reader).await?);
                    scratch.resize(len, 0);
                    if len > 0 {
                        self.packet_stream
                            .read_exact_bytes(reader, &mut scratch)
                            .await?;
                    }
                    decode_column_value(col, &scratch)?
                }
                SybaseTypeId::LongChar | SybaseTypeId::LongBinary => {
                    let len = self.packet_stream.read_u32_le(reader).await? as usize;
                    scratch.resize(len, 0);
                    if len > 0 {
                        self.packet_stream
                            .read_exact_bytes(reader, &mut scratch)
                            .await?;
                    }
                    decode_column_value(col, &scratch)?
                }
                SybaseTypeId::Text | SybaseTypeId::UniText | SybaseTypeId::Image => {
                    let txtptr_len = usize::from(self.packet_stream.read_u8(reader).await?);
                    if txtptr_len == 0 {
                        SybaseCellValue::Null
                    } else {
                        scratch.resize(txtptr_len + 8, 0);
                        self.packet_stream
                            .read_exact_bytes(reader, &mut scratch)
                            .await?;
                        let data_len = self.packet_stream.read_u32_le(reader).await? as usize;
                        scratch.resize(data_len, 0);
                        if data_len > 0 {
                            self.packet_stream
                                .read_exact_bytes(reader, &mut scratch)
                                .await?;
                        }
                        match col.data_type {
                            SybaseTypeId::Text => decode_utf8_non_null(&scratch)?,
                            SybaseTypeId::UniText => decode_utf16le_non_null(&scratch)?,
                            SybaseTypeId::Image if col.is_unitext_image() => {
                                decode_utf16le_non_null(&scratch)?
                            }
                            SybaseTypeId::Image => SybaseCellValue::Bytes(scratch.clone()),
                            _ => unreachable!(),
                        }
                    }
                }
            };
            row.push(cell);
        }
        Ok(row)
    }

    /// Read and decode the next [`TdsToken`] from `reader`, skipping informational tokens.
    pub async fn next_token<R: AsyncRead + Unpin>(
        &mut self,
        reader: &mut R,
    ) -> Result<TdsToken, SybaseError> {
        if let Some(tok) = self.pending_tokens.pop_front() {
            return Ok(tok);
        }

        loop {
            let token_byte = self.packet_stream.read_u8(reader).await?;
            match token_byte {
                0xEE => {
                    let body = self.read_len_prefixed_u16(reader).await?;
                    let cols = decode_rowfmt(&body)?;
                    self.current_rowfmt = Some(cols.clone());
                    return Ok(TdsToken::RowFmt(cols));
                }
                0x61 => {
                    let body = self.read_len_prefixed_u32(reader).await?;
                    let cols = decode_rowfmt2(&body)?;
                    self.current_rowfmt = Some(cols.clone());
                    return Ok(TdsToken::RowFmt(cols));
                }
                0xEC => {
                    let body = self.read_len_prefixed_u16(reader).await?;
                    let params = decode_paramfmt(&body, false)?;
                    self.current_paramfmt = Some(params.clone());
                    return Ok(TdsToken::ParamFmt(params));
                }
                0x20 => {
                    let body = self.read_len_prefixed_u32(reader).await?;
                    let params = decode_paramfmt(&body, true)?;
                    self.current_paramfmt = Some(params.clone());
                    return Ok(TdsToken::ParamFmt(params));
                }
                0xD1 => {
                    let Some(cols) = self.current_rowfmt.clone() else {
                        return Err(SybaseError::protocol(
                            "received TDS_ROW (0xD1) without a preceding ROWFMT/ROWFMT2 token",
                        ));
                    };
                    let row = self.read_tuple_values(reader, &cols).await?;
                    return Ok(TdsToken::Row(row));
                }
                0xD7 => {
                    let Some(params) = self.current_paramfmt.clone() else {
                        return Err(SybaseError::protocol(
                            "received TDS_PARAMS (0xD7) without a preceding PARAMFMT/PARAMFMT2 token",
                        ));
                    };
                    let vals = self.read_tuple_values(reader, &params).await?;
                    return Ok(TdsToken::Params(vals));
                }
                0xFD => return Ok(TdsToken::Done(self.read_done(reader).await?)),
                0xFE => return Ok(TdsToken::DoneProc(self.read_done(reader).await?)),
                0xFF => return Ok(TdsToken::DoneInProc(self.read_done(reader).await?)),
                0xE5 => {
                    let body = self.read_len_prefixed_u16(reader).await?;
                    return Ok(TdsToken::Eed(decode_eed_body(&body)?));
                }
                0xAA | 0xAB => {
                    let body = self.read_len_prefixed_u16(reader).await?;
                    return Ok(TdsToken::Eed(decode_legacy_error_info_body(&body)?));
                }
                0x65 => {
                    let len = usize::from(self.packet_stream.read_u8(reader).await?);
                    if len < 3 {
                        return Err(SybaseError::protocol(format!(
                            "invalid TDS_MSG length {len}: expected at least 3"
                        )));
                    }
                    let mut body = vec![0u8; len];
                    self.packet_stream
                        .read_exact_bytes(reader, &mut body)
                        .await?;
                    let status = body[0];
                    let msg_id = u16::from_le_bytes([body[1], body[2]]);
                    return Ok(TdsToken::Msg { status, msg_id });
                }
                0xE3 => {
                    let body = self.read_len_prefixed_u16(reader).await?;
                    let mut entries = decode_envchange_body(&body)?.into_iter();
                    if let Some(first) = entries.next() {
                        for extra in entries {
                            self.pending_tokens.push_back(TdsToken::EnvChange(extra));
                        }
                        return Ok(TdsToken::EnvChange(first));
                    }
                }
                0x79 => {
                    let status = self.packet_stream.read_i32_le(reader).await?;
                    return Ok(TdsToken::ReturnStatus(status));
                }
                0xAD => {
                    let body = self.read_len_prefixed_u16(reader).await?;
                    return decode_loginack_body(&body);
                }
                0xE2 => {
                    let body = self.read_len_prefixed_u16(reader).await?;
                    return Ok(TdsToken::Capability(body));
                }
                0xE7 => {
                    let body = self.read_len_prefixed_u16(reader).await?;
                    return decode_dynamic_ack_body(&body);
                }
                0x62 => {
                    let body = self.read_len_prefixed_u32(reader).await?;
                    return decode_dynamic_ack_body(&body);
                }
                0xA9 | 0xAE | 0xA6 => {
                    let _ = self.read_len_prefixed_u16(reader).await?;
                }
                0x22 => {
                    let _ = self.read_len_prefixed_u32(reader).await?;
                }
                other => {
                    return Err(SybaseError::protocol(format!(
                        "unknown TDS 5.0 reply token 0x{other:02X}"
                    )));
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::errors::SybaseErrorKind;
    use crate::tds::packet::{PacketType, write_tds_message};

    async fn frame_reply(tokens: &[u8]) -> Vec<u8> {
        let mut wire = Vec::new();
        write_tds_message(&mut wire, PacketType::Reply, tokens, 512)
            .await
            .unwrap();
        wire
    }

    #[tokio::test]
    async fn plain_login_reply_tokens_decode_in_order() {
        let mut payload = Vec::new();
        // ENVCHANGE database: master -> appdb
        let mut env_db = Vec::new();
        env_db.push(1);
        env_db.push(5);
        env_db.extend_from_slice(b"appdb");
        env_db.push(6);
        env_db.extend_from_slice(b"master");
        payload.push(0xE3);
        payload.extend_from_slice(&(env_db.len() as u16).to_le_bytes());
        payload.extend_from_slice(&env_db);

        // ENVCHANGE packet size: 512 -> 4096
        let mut env_pkt = Vec::new();
        env_pkt.push(4);
        env_pkt.push(4);
        env_pkt.extend_from_slice(b"4096");
        env_pkt.push(3);
        env_pkt.extend_from_slice(b"512");
        payload.push(0xE3);
        payload.extend_from_slice(&(env_pkt.len() as u16).to_le_bytes());
        payload.extend_from_slice(&env_pkt);

        // LOGINACK status 5
        let mut ack = Vec::new();
        ack.push(5);
        ack.extend_from_slice(&[5, 0, 0, 0]);
        ack.push(3);
        ack.extend_from_slice(b"ASE");
        ack.extend_from_slice(&[16, 0, 0, 0]);
        payload.push(0xAD);
        payload.extend_from_slice(&(ack.len() as u16).to_le_bytes());
        payload.extend_from_slice(&ack);

        // CAPABILITY
        payload.push(0xE2);
        payload.extend_from_slice(&4_u16.to_le_bytes());
        payload.extend_from_slice(&[1, 1, 0xFF, 2]);

        // DONE
        payload.push(0xFD);
        payload.extend_from_slice(&0_u16.to_le_bytes());
        payload.extend_from_slice(&0_u16.to_le_bytes());
        payload.extend_from_slice(&0_i32.to_le_bytes());

        let wire = frame_reply(&payload).await;
        let mut slice = &wire[..];
        let mut reader = TokenStreamReader::new();

        assert_eq!(
            reader.next_token(&mut slice).await.unwrap(),
            TdsToken::EnvChange(EnvChange::Database {
                new: "appdb".to_string(),
                old: "master".to_string(),
            })
        );
        assert_eq!(
            reader.next_token(&mut slice).await.unwrap(),
            TdsToken::EnvChange(EnvChange::PacketSize {
                new: 4096,
                old: 512,
            })
        );
        assert_eq!(
            reader.next_token(&mut slice).await.unwrap(),
            TdsToken::LoginAck {
                status: 5,
                tds_version: [5, 0, 0, 0],
                server_name: "ASE".to_string(),
                server_version: [16, 0, 0, 0],
            }
        );
        assert!(matches!(
            reader.next_token(&mut slice).await.unwrap(),
            TdsToken::Capability(_)
        ));
        assert_eq!(
            reader.next_token(&mut slice).await.unwrap(),
            TdsToken::Done(DoneToken {
                status: DoneStatus(0),
                transtate: 0,
                count: 0,
            })
        );
    }

    #[tokio::test]
    async fn encrypt4_negotiation_reply_decodes_loginack_7_and_msg_35() {
        let mut payload = Vec::new();
        let mut ack = Vec::new();
        ack.push(7);
        ack.extend_from_slice(&[5, 0, 0, 0]);
        ack.push(3);
        ack.extend_from_slice(b"ASE");
        ack.extend_from_slice(&[16, 0, 0, 0]);
        payload.push(0xAD);
        payload.extend_from_slice(&(ack.len() as u16).to_le_bytes());
        payload.extend_from_slice(&ack);

        // TDS_MSG status=1, msg_id=35
        payload.extend_from_slice(&[0x65, 3, 0x01, 35, 0]);

        let wire = frame_reply(&payload).await;
        let mut slice = &wire[..];
        let mut reader = TokenStreamReader::new();

        assert!(matches!(
            reader.next_token(&mut slice).await.unwrap(),
            TdsToken::LoginAck { status: 7, .. }
        ));
        assert_eq!(
            reader.next_token(&mut slice).await.unwrap(),
            TdsToken::Msg {
                status: 1,
                msg_id: 35,
            }
        );
    }

    #[tokio::test]
    async fn eed_token_populates_fields() {
        let mut eed = Vec::new();
        eed.extend_from_slice(&2601_i32.to_le_bytes());
        eed.push(1);
        eed.push(14);
        eed.push(5);
        eed.extend_from_slice(b"23000");
        eed.push(0);
        eed.extend_from_slice(&1_u16.to_le_bytes());
        let msg = b"duplicate key";
        eed.extend_from_slice(&(msg.len() as u16).to_le_bytes());
        eed.extend_from_slice(msg);
        eed.push(3);
        eed.extend_from_slice(b"ASE");
        eed.push(0);
        eed.extend_from_slice(&42_u16.to_le_bytes());

        let mut payload = vec![0xE5];
        payload.extend_from_slice(&(eed.len() as u16).to_le_bytes());
        payload.extend_from_slice(&eed);

        let wire = frame_reply(&payload).await;
        let mut slice = &wire[..];
        let mut reader = TokenStreamReader::new();
        let TdsToken::Eed(tok) = reader.next_token(&mut slice).await.unwrap() else {
            panic!("expected EED token");
        };
        assert_eq!(tok.msgno, 2601);
        assert_eq!(tok.severity, 14);
        assert_eq!(tok.sqlstate, "23000");
        assert_eq!(tok.message, "duplicate key");
        assert_eq!(tok.server_name, "ASE");
        assert_eq!(tok.line_num, 42);
    }

    #[tokio::test]
    async fn done_flags_and_orphan_row_error() {
        let mut payload = vec![0xFD];
        let flags = DoneStatus::COUNT | DoneStatus::ATTN;
        payload.extend_from_slice(&flags.to_le_bytes());
        payload.extend_from_slice(&0_u16.to_le_bytes());
        payload.extend_from_slice(&7_i32.to_le_bytes());

        let wire = frame_reply(&payload).await;
        let mut slice = &wire[..];
        let mut reader = TokenStreamReader::new();
        let TdsToken::Done(done) = reader.next_token(&mut slice).await.unwrap() else {
            panic!("expected Done");
        };
        assert!(done.status.has_count());
        assert!(done.status.is_attn());
        assert_eq!(done.count, 7);

        let orphan_wire = frame_reply(&[0xD1, 0x01, 0x00, 0x00, 0x00]).await;
        let mut orphan_slice = &orphan_wire[..];
        let err = reader.next_token(&mut orphan_slice).await.unwrap_err();
        assert_eq!(err.kind, SybaseErrorKind::Operational);
    }
}
