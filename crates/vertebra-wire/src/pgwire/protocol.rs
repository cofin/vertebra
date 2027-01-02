//! PostgreSQL Wire Protocol v3.0 startup demuxer, bounded frontend frame decoder,
//! and backend frame encoders.

use arrow_schema::Schema;
use bytes::{BufMut, Bytes, BytesMut};
use tokio::io::{AsyncRead, AsyncReadExt};
use vertebra_db::postgres::{Format, arrow_field_to_pg_type};

use super::error::PgWireError;

/// PostgreSQL Protocol 3.0 version code (`3 << 16`).
pub const PROTOCOL_VERSION_3_0: i32 = 196_608;
/// PostgreSQL `SSLRequest` startup code (`(1234 << 16) | 5679`).
pub const SSL_REQUEST_CODE: i32 = 80_877_103;
/// PostgreSQL `CancelRequest` startup code (`(1234 << 16) | 5678`).
pub const CANCEL_REQUEST_CODE: i32 = 80_877_102;
/// PostgreSQL `GSSENCRequest` startup code (`(1234 << 16) | 5680`).
pub const GSSENC_REQUEST_CODE: i32 = 80_877_104;

/// Default maximum startup packet size (`10_000` bytes, matching PostgreSQL `MAX_STARTUP_PACKET_LENGTH`).
pub const DEFAULT_MAX_STARTUP_BYTES: usize = 10_000;
/// Default maximum frontend message size (`16 MiB`).
pub const DEFAULT_MAX_MESSAGE_BYTES: usize = 16 * 1024 * 1024;
/// Maximum permitted authentication handshake message size (`8 KiB`).
pub const MAX_AUTH_MESSAGE_BYTES: usize = 8 * 1024;

const READ_CHUNK_BYTES: usize = 16 * 1024;

/// Parsed initial startup packet received on a fresh PostgreSQL connection.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum StartupPacket {
    /// Client requested STARTTLS upgrade (`SSLRequest`).
    SslRequest,
    /// Client requested GSSAPI encryption upgrade (`GSSENCRequest`).
    GssEncRequest,
    /// Out-of-band query cancellation request (`CancelRequest`).
    CancelRequest { backend_pid: i32, secret_key: i32 },
    /// PostgreSQL Protocol 3.0 startup message with session parameters.
    Startup {
        user: String,
        database: String,
        params: Vec<(String, String)>,
    },
}

/// Target object kind for `Describe('D')` and `Close('C')` messages.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum DescribeKind {
    /// Prepared statement (`'S'`).
    Statement,
    /// Bound portal (`'P'`).
    Portal,
}

/// Decoded PostgreSQL Protocol 3.0 frontend message.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum FrontendMessage {
    /// Password, `SASLInitialResponse`, or `SASLResponse` (`'p'`).
    PasswordMessage(Bytes),
    /// Simple query (`'Q'`).
    Query(String),
    /// Extended query prepare (`'P'`).
    Parse {
        name: String,
        query: String,
        param_oids: Vec<u32>,
    },
    /// Extended query bind (`'B'`).
    Bind {
        portal: String,
        statement: String,
        param_formats: Vec<Format>,
        params: Vec<Option<Bytes>>,
        result_formats: Vec<Format>,
    },
    /// Describe statement or portal (`'D'`).
    Describe { kind: DescribeKind, name: String },
    /// Execute portal (`'E'`).
    Execute { portal: String, max_rows: u32 },
    /// Close statement or portal (`'C'`).
    Close { kind: DescribeKind, name: String },
    /// Flush pending backend responses (`'H'`).
    Flush,
    /// Synchronize extended query pipeline (`'S'`).
    Sync,
    /// Clean session termination (`'X'`).
    Terminate,
}

async fn read_bounded_exact<R: AsyncRead + Unpin>(
    reader: &mut R,
    total_len: usize,
) -> Result<Vec<u8>, PgWireError> {
    let mut out = Vec::with_capacity(total_len.min(READ_CHUNK_BYTES));
    let mut remaining = total_len;
    while remaining > 0 {
        let step = remaining.min(READ_CHUNK_BYTES);
        let start = out.len();
        out.resize(start + step, 0);
        let n = reader.read(&mut out[start..start + step]).await?;
        if n == 0 {
            return Err(PgWireError::Io(std::io::Error::new(
                std::io::ErrorKind::UnexpectedEof,
                "unexpected EOF while reading PGWire frame payload",
            )));
        }
        out.truncate(start + n);
        remaining -= n;
    }
    Ok(out)
}

/// Read and decode one startup packet (`SSLRequest`, `CancelRequest`, `GSSENCRequest`, or `StartupMessage`).
///
/// Returns `Ok(None)` if the peer closed the connection cleanly before sending any bytes.
pub async fn read_startup_packet<R: AsyncRead + Unpin>(
    reader: &mut R,
    max_startup_bytes: usize,
) -> Result<Option<StartupPacket>, PgWireError> {
    let mut len_buf = [0u8; 4];
    match reader.read_exact(&mut len_buf).await {
        Ok(_) => {}
        Err(err) if err.kind() == std::io::ErrorKind::UnexpectedEof => return Ok(None),
        Err(err) => return Err(PgWireError::Io(err)),
    }
    let total_len_i32 = i32::from_be_bytes(len_buf);
    if total_len_i32 < 8 {
        return Err(PgWireError::protocol(
            "08P01",
            format!("startup packet length {total_len_i32} is smaller than minimum 8 bytes"),
        ));
    }
    let total_len = total_len_i32 as usize;
    if total_len > max_startup_bytes {
        return Err(PgWireError::protocol(
            "08P01",
            format!(
                "startup packet length {total_len} exceeds max_startup_bytes {max_startup_bytes}"
            ),
        ));
    }
    let body = read_bounded_exact(reader, total_len - 4).await?;
    decode_startup_body(&body).map(Some)
}

/// Decode a startup packet body (excluding the 4-byte length prefix).
pub fn decode_startup_body(body: &[u8]) -> Result<StartupPacket, PgWireError> {
    if body.len() < 4 {
        return Err(PgWireError::protocol(
            "08P01",
            "truncated startup packet body",
        ));
    }
    let code = i32::from_be_bytes([body[0], body[1], body[2], body[3]]);
    match code {
        SSL_REQUEST_CODE => {
            if body.len() != 4 {
                return Err(PgWireError::protocol(
                    "08P01",
                    "SSLRequest packet must be exactly 8 bytes",
                ));
            }
            Ok(StartupPacket::SslRequest)
        }
        GSSENC_REQUEST_CODE => {
            if body.len() != 4 {
                return Err(PgWireError::protocol(
                    "08P01",
                    "GSSENCRequest packet must be exactly 8 bytes",
                ));
            }
            Ok(StartupPacket::GssEncRequest)
        }
        CANCEL_REQUEST_CODE => {
            if body.len() != 12 {
                return Err(PgWireError::protocol(
                    "08P01",
                    "CancelRequest packet must be exactly 16 bytes",
                ));
            }
            let backend_pid = i32::from_be_bytes([body[4], body[5], body[6], body[7]]);
            let secret_key = i32::from_be_bytes([body[8], body[9], body[10], body[11]]);
            Ok(StartupPacket::CancelRequest {
                backend_pid,
                secret_key,
            })
        }
        PROTOCOL_VERSION_3_0 => {
            let mut pos = 4;
            let mut user = None;
            let mut database = None;
            let mut params = Vec::new();
            let mut saw_terminator = false;
            while pos < body.len() {
                if body[pos] == 0 {
                    pos += 1;
                    saw_terminator = true;
                    break;
                }
                let key = read_cstr(body, &mut pos)?;
                let value = read_cstr(body, &mut pos)?;
                if key == "user" {
                    if user.replace(value.to_string()).is_some() {
                        return Err(PgWireError::protocol(
                            "08P01",
                            "duplicate `user` parameter in StartupMessage",
                        ));
                    }
                } else if key == "database" && database.replace(value.to_string()).is_some() {
                    return Err(PgWireError::protocol(
                        "08P01",
                        "duplicate `database` parameter in StartupMessage",
                    ));
                }
                params.push((key.to_string(), value.to_string()));
            }
            if !saw_terminator {
                return Err(PgWireError::protocol(
                    "08P01",
                    "missing NUL terminator at end of StartupMessage parameters",
                ));
            }
            if pos != body.len() {
                return Err(PgWireError::protocol(
                    "08P01",
                    "trailing bytes after StartupMessage parameter terminator",
                ));
            }
            let user = user.filter(|u| !u.is_empty()).ok_or_else(|| {
                PgWireError::auth(
                    "28000",
                    "no PostgreSQL user name specified in startup packet",
                )
            })?;
            let database = database
                .filter(|d| !d.is_empty())
                .unwrap_or_else(|| user.clone());
            Ok(StartupPacket::Startup {
                user,
                database,
                params,
            })
        }
        other => Err(PgWireError::protocol(
            "0A000",
            format!("unsupported PostgreSQL startup protocol version {other}"),
        )),
    }
}

/// Read and decode one length-prefixed PostgreSQL frontend message.
///
/// Returns `Ok(None)` when the peer closes the stream cleanly on a message boundary.
pub async fn read_frontend_message<R: AsyncRead + Unpin>(
    reader: &mut R,
    max_message_bytes: usize,
) -> Result<Option<FrontendMessage>, PgWireError> {
    let mut header = [0u8; 5];
    match reader.read_exact(&mut header[..1]).await {
        Ok(_) => {}
        Err(err) if err.kind() == std::io::ErrorKind::UnexpectedEof => return Ok(None),
        Err(err) => return Err(PgWireError::Io(err)),
    }
    reader.read_exact(&mut header[1..5]).await?;
    let tag = header[0];
    let len_i32 = i32::from_be_bytes([header[1], header[2], header[3], header[4]]);
    if len_i32 < 4 {
        return Err(PgWireError::protocol(
            "08P01",
            format!("frontend message length {len_i32} is smaller than 4"),
        ));
    }
    let len = len_i32 as usize;
    if len > max_message_bytes {
        return Err(PgWireError::protocol(
            "08P01",
            format!("frontend message length {len} exceeds max_message_bytes {max_message_bytes}"),
        ));
    }
    let payload_len = len - 4;
    let payload = if payload_len > 0 {
        read_bounded_exact(reader, payload_len).await?
    } else {
        Vec::new()
    };
    decode_frontend_message(tag, &payload).map(Some)
}

/// Decode one frontend message from its 1-byte tag and payload slice without panicking.
pub fn decode_frontend_message(tag: u8, payload: &[u8]) -> Result<FrontendMessage, PgWireError> {
    match tag {
        b'p' => Ok(FrontendMessage::PasswordMessage(Bytes::copy_from_slice(
            payload,
        ))),
        b'Q' => {
            let mut pos = 0;
            let sql = read_cstr(payload, &mut pos)?;
            if pos != payload.len() {
                return Err(PgWireError::protocol(
                    "08P01",
                    "trailing bytes in Query message",
                ));
            }
            Ok(FrontendMessage::Query(sql.to_string()))
        }
        b'P' => {
            let mut pos = 0;
            let name = read_cstr(payload, &mut pos)?.to_string();
            let query = read_cstr(payload, &mut pos)?.to_string();
            let count = read_non_negative_i16(payload, &mut pos, "Parse parameter count")?;
            let needed = count.checked_mul(4).ok_or_else(|| {
                PgWireError::protocol("08P01", "Parse parameter OID array length overflow")
            })?;
            if payload.len().saturating_sub(pos) != needed {
                return Err(PgWireError::protocol(
                    "08P01",
                    "Parse message length does not match parameter OID count",
                ));
            }
            let mut param_oids = Vec::with_capacity(count);
            for _ in 0..count {
                param_oids.push(read_u32(payload, &mut pos)?);
            }
            Ok(FrontendMessage::Parse {
                name,
                query,
                param_oids,
            })
        }
        b'B' => {
            let mut pos = 0;
            let portal = read_cstr(payload, &mut pos)?.to_string();
            let statement = read_cstr(payload, &mut pos)?.to_string();
            let param_fmt_count =
                read_non_negative_i16(payload, &mut pos, "Bind parameter format count")?;
            let param_fmt_bytes = param_fmt_count.checked_mul(2).ok_or_else(|| {
                PgWireError::protocol("08P01", "Bind parameter format list length overflow")
            })?;
            if payload.len().saturating_sub(pos) < param_fmt_bytes {
                return Err(PgWireError::protocol(
                    "08P01",
                    "truncated Bind parameter format list",
                ));
            }
            let mut param_formats = Vec::with_capacity(param_fmt_count);
            for _ in 0..param_fmt_count {
                param_formats.push(read_format_code(payload, &mut pos)?);
            }
            let param_count =
                read_non_negative_i16(payload, &mut pos, "Bind parameter value count")?;
            let param_header_bytes = param_count.checked_mul(4).ok_or_else(|| {
                PgWireError::protocol("08P01", "Bind parameter value list length overflow")
            })?;
            if payload.len().saturating_sub(pos) < param_header_bytes {
                return Err(PgWireError::protocol(
                    "08P01",
                    "truncated Bind parameter value list",
                ));
            }
            let mut params = Vec::with_capacity(param_count);
            for _ in 0..param_count {
                let value_len = read_i32(payload, &mut pos)?;
                if value_len == -1 {
                    params.push(None);
                } else if value_len < -1 {
                    return Err(PgWireError::protocol(
                        "08P01",
                        format!("invalid negative Bind parameter length {value_len}"),
                    ));
                } else {
                    let len = value_len as usize;
                    let end = pos.checked_add(len).ok_or_else(|| {
                        PgWireError::protocol("08P01", "Bind parameter slice overflow")
                    })?;
                    if end > payload.len() {
                        return Err(PgWireError::protocol(
                            "08P01",
                            "truncated Bind parameter payload",
                        ));
                    }
                    params.push(Some(Bytes::copy_from_slice(&payload[pos..end])));
                    pos = end;
                }
            }
            let result_fmt_count =
                read_non_negative_i16(payload, &mut pos, "Bind result format count")?;
            let result_fmt_bytes = result_fmt_count.checked_mul(2).ok_or_else(|| {
                PgWireError::protocol("08P01", "Bind result format list length overflow")
            })?;
            if payload.len().saturating_sub(pos) < result_fmt_bytes {
                return Err(PgWireError::protocol(
                    "08P01",
                    "truncated Bind result format list",
                ));
            }
            let mut result_formats = Vec::with_capacity(result_fmt_count);
            for _ in 0..result_fmt_count {
                result_formats.push(read_format_code(payload, &mut pos)?);
            }
            if pos != payload.len() {
                return Err(PgWireError::protocol(
                    "08P01",
                    "trailing bytes in Bind message",
                ));
            }
            Ok(FrontendMessage::Bind {
                portal,
                statement,
                param_formats,
                params,
                result_formats,
            })
        }
        b'D' => {
            let (kind, name) = parse_describe_or_close(payload, "Describe")?;
            Ok(FrontendMessage::Describe { kind, name })
        }
        b'C' => {
            let (kind, name) = parse_describe_or_close(payload, "Close")?;
            Ok(FrontendMessage::Close { kind, name })
        }
        b'E' => {
            let mut pos = 0;
            let portal = read_cstr(payload, &mut pos)?.to_string();
            let max_rows_i32 = read_i32(payload, &mut pos)?;
            if max_rows_i32 < 0 {
                return Err(PgWireError::protocol(
                    "08P01",
                    format!("negative max_rows {max_rows_i32} in Execute message"),
                ));
            }
            if pos != payload.len() {
                return Err(PgWireError::protocol(
                    "08P01",
                    "trailing bytes in Execute message",
                ));
            }
            Ok(FrontendMessage::Execute {
                portal,
                max_rows: max_rows_i32 as u32,
            })
        }
        b'H' => {
            if !payload.is_empty() {
                return Err(PgWireError::protocol(
                    "08P01",
                    "Flush message must have empty payload",
                ));
            }
            Ok(FrontendMessage::Flush)
        }
        b'S' => {
            if !payload.is_empty() {
                return Err(PgWireError::protocol(
                    "08P01",
                    "Sync message must have empty payload",
                ));
            }
            Ok(FrontendMessage::Sync)
        }
        b'X' => {
            if !payload.is_empty() {
                return Err(PgWireError::protocol(
                    "08P01",
                    "Terminate message must have empty payload",
                ));
            }
            Ok(FrontendMessage::Terminate)
        }
        other => Err(PgWireError::protocol(
            "08P01",
            format!("unsupported PostgreSQL frontend message tag 0x{other:02x}"),
        )),
    }
}

/// Parse a `PasswordMessage` (`'p'`) payload as a NUL-terminated cleartext UTF-8 password string.
pub fn parse_password_cstring(payload: &[u8]) -> Result<&str, PgWireError> {
    let mut pos = 0;
    let password = read_cstr(payload, &mut pos)?;
    if pos != payload.len() {
        return Err(PgWireError::protocol(
            "08P01",
            "trailing bytes in PasswordMessage",
        ));
    }
    Ok(password)
}

/// Parse a `SASLInitialResponse` (`'p'`) payload into `(mechanism_name, optional_client_initial_data)`.
pub fn parse_sasl_initial_response(payload: &[u8]) -> Result<(&str, Option<&[u8]>), PgWireError> {
    let mut pos = 0;
    let mechanism = read_cstr(payload, &mut pos)?;
    let data_len = read_i32(payload, &mut pos)?;
    if data_len == -1 {
        if pos != payload.len() {
            return Err(PgWireError::protocol(
                "08P01",
                "trailing bytes in SASLInitialResponse",
            ));
        }
        return Ok((mechanism, None));
    }
    if data_len < -1 {
        return Err(PgWireError::protocol(
            "08P01",
            format!("invalid negative SASLInitialResponse data length {data_len}"),
        ));
    }
    let len = data_len as usize;
    let end = pos
        .checked_add(len)
        .ok_or_else(|| PgWireError::protocol("08P01", "SASLInitialResponse length overflow"))?;
    if end != payload.len() {
        return Err(PgWireError::protocol(
            "08P01",
            "SASLInitialResponse length does not match frame size",
        ));
    }
    Ok((mechanism, Some(&payload[pos..end])))
}

fn parse_describe_or_close(
    payload: &[u8],
    label: &str,
) -> Result<(DescribeKind, String), PgWireError> {
    if payload.is_empty() {
        return Err(PgWireError::protocol(
            "08P01",
            format!("truncated {label} message"),
        ));
    }
    let kind = match payload[0] {
        b'S' => DescribeKind::Statement,
        b'P' => DescribeKind::Portal,
        other => {
            return Err(PgWireError::protocol(
                "08P01",
                format!("invalid {label} target kind 0x{other:02x}"),
            ));
        }
    };
    let mut pos = 1;
    let name = read_cstr(payload, &mut pos)?.to_string();
    if pos != payload.len() {
        return Err(PgWireError::protocol(
            "08P01",
            format!("trailing bytes in {label} message"),
        ));
    }
    Ok((kind, name))
}

fn read_cstr<'a>(buf: &'a [u8], pos: &mut usize) -> Result<&'a str, PgWireError> {
    let slice = buf
        .get(*pos..)
        .ok_or_else(|| PgWireError::protocol("08P01", "unexpected EOF while reading C-string"))?;
    let nul_offset = slice
        .iter()
        .position(|&b| b == 0)
        .ok_or_else(|| PgWireError::protocol("08P01", "unterminated C-string in wire frame"))?;
    let raw = &slice[..nul_offset];
    *pos += nul_offset + 1;
    std::str::from_utf8(raw)
        .map_err(|_| PgWireError::protocol("08P01", "non-UTF-8 string in wire frame"))
}

fn read_i16(buf: &[u8], pos: &mut usize) -> Result<i16, PgWireError> {
    let end = pos
        .checked_add(2)
        .ok_or_else(|| PgWireError::protocol("08P01", "wire buffer offset overflow"))?;
    if end > buf.len() {
        return Err(PgWireError::protocol(
            "08P01",
            "unexpected EOF while reading i16",
        ));
    }
    let val = i16::from_be_bytes([buf[*pos], buf[*pos + 1]]);
    *pos = end;
    Ok(val)
}

fn read_non_negative_i16(buf: &[u8], pos: &mut usize, label: &str) -> Result<usize, PgWireError> {
    let v = read_i16(buf, pos)?;
    if v < 0 {
        return Err(PgWireError::protocol(
            "08P01",
            format!("negative {label}: {v}"),
        ));
    }
    Ok(v as usize)
}

fn read_i32(buf: &[u8], pos: &mut usize) -> Result<i32, PgWireError> {
    let end = pos
        .checked_add(4)
        .ok_or_else(|| PgWireError::protocol("08P01", "wire buffer offset overflow"))?;
    if end > buf.len() {
        return Err(PgWireError::protocol(
            "08P01",
            "unexpected EOF while reading i32",
        ));
    }
    let val = i32::from_be_bytes([buf[*pos], buf[*pos + 1], buf[*pos + 2], buf[*pos + 3]]);
    *pos = end;
    Ok(val)
}

fn read_u32(buf: &[u8], pos: &mut usize) -> Result<u32, PgWireError> {
    let end = pos
        .checked_add(4)
        .ok_or_else(|| PgWireError::protocol("08P01", "wire buffer offset overflow"))?;
    if end > buf.len() {
        return Err(PgWireError::protocol(
            "08P01",
            "unexpected EOF while reading u32",
        ));
    }
    let val = u32::from_be_bytes([buf[*pos], buf[*pos + 1], buf[*pos + 2], buf[*pos + 3]]);
    *pos = end;
    Ok(val)
}

fn read_format_code(buf: &[u8], pos: &mut usize) -> Result<Format, PgWireError> {
    match read_i16(buf, pos)? {
        0 => Ok(Format::Text),
        1 => Ok(Format::Binary),
        other => Err(PgWireError::protocol(
            "08P01",
            format!("unsupported PostgreSQL format code {other}"),
        )),
    }
}

fn write_framed(
    tag: u8,
    out: &mut BytesMut,
    body: impl FnOnce(&mut BytesMut) -> Result<(), PgWireError>,
) -> Result<(), PgWireError> {
    let saved = out.len();
    out.put_u8(tag);
    let len_pos = out.len();
    out.put_i32(0);
    if let Err(err) = body(out) {
        out.truncate(saved);
        return Err(err);
    }
    let frame_len = out.len() - len_pos;
    let Ok(frame_len_i32) = i32::try_from(frame_len) else {
        out.truncate(saved);
        return Err(PgWireError::protocol(
            "08P01",
            format!("backend message frame length {frame_len} exceeds i32::MAX"),
        ));
    };
    out[len_pos..len_pos + 4].copy_from_slice(&frame_len_i32.to_be_bytes());
    Ok(())
}

fn put_cstr(out: &mut BytesMut, s: &str) {
    for &b in s.as_bytes() {
        if b != 0 {
            out.put_u8(b);
        }
    }
    out.put_u8(0);
}

/// Write `AuthenticationOk` (`R`, code `0`).
pub fn write_auth_ok(out: &mut BytesMut) {
    out.put_u8(b'R');
    out.put_i32(8);
    out.put_i32(0);
}

/// Write `AuthenticationCleartextPassword` (`R`, code `3`).
pub fn write_auth_cleartext(out: &mut BytesMut) {
    out.put_u8(b'R');
    out.put_i32(8);
    out.put_i32(3);
}

/// Write `AuthenticationSASL` (`R`, code `10`) advertising `mechanisms`.
pub fn write_auth_sasl(out: &mut BytesMut, mechanisms: &[&str]) -> Result<(), PgWireError> {
    write_framed(b'R', out, |buf| {
        buf.put_i32(10);
        for mech in mechanisms {
            put_cstr(buf, mech);
        }
        buf.put_u8(0);
        Ok(())
    })
}

/// Write `AuthenticationSASLContinue` (`R`, code `11`).
pub fn write_auth_sasl_continue(out: &mut BytesMut, data: &[u8]) -> Result<(), PgWireError> {
    write_framed(b'R', out, |buf| {
        buf.put_i32(11);
        buf.extend_from_slice(data);
        Ok(())
    })
}

/// Write `AuthenticationSASLFinal` (`R`, code `12`).
pub fn write_auth_sasl_final(out: &mut BytesMut, data: &[u8]) -> Result<(), PgWireError> {
    write_framed(b'R', out, |buf| {
        buf.put_i32(12);
        buf.extend_from_slice(data);
        Ok(())
    })
}

/// Write `BackendKeyData` (`K`).
pub fn write_backend_key_data(out: &mut BytesMut, backend_pid: i32, secret_key: i32) {
    out.put_u8(b'K');
    out.put_i32(12);
    out.put_i32(backend_pid);
    out.put_i32(secret_key);
}

/// Write `ParameterStatus` (`S`).
pub fn write_parameter_status(
    out: &mut BytesMut,
    name: &str,
    value: &str,
) -> Result<(), PgWireError> {
    write_framed(b'S', out, |buf| {
        put_cstr(buf, name);
        put_cstr(buf, value);
        Ok(())
    })
}

/// Write `ReadyForQuery` (`Z`, `b'I'` idle / `b'T'` in tx / `b'E'` failed tx).
pub fn write_ready_for_query(out: &mut BytesMut, tx_status: u8) {
    out.put_u8(b'Z');
    out.put_i32(5);
    out.put_u8(tx_status);
}

/// Write `ParseComplete` (`1`).
pub fn write_parse_complete(out: &mut BytesMut) {
    out.put_u8(b'1');
    out.put_i32(4);
}

/// Write `BindComplete` (`2`).
pub fn write_bind_complete(out: &mut BytesMut) {
    out.put_u8(b'2');
    out.put_i32(4);
}

/// Write `CloseComplete` (`3`).
pub fn write_close_complete(out: &mut BytesMut) {
    out.put_u8(b'3');
    out.put_i32(4);
}

/// Write `NoData` (`n`).
pub fn write_no_data(out: &mut BytesMut) {
    out.put_u8(b'n');
    out.put_i32(4);
}

/// Write `EmptyQueryResponse` (`I`).
pub fn write_empty_query_response(out: &mut BytesMut) {
    out.put_u8(b'I');
    out.put_i32(4);
}

/// Write `PortalSuspended` (`s`).
pub fn write_portal_suspended(out: &mut BytesMut) {
    out.put_u8(b's');
    out.put_i32(4);
}

/// Write `CommandComplete` (`C`).
pub fn write_command_complete(out: &mut BytesMut, tag: &str) -> Result<(), PgWireError> {
    write_framed(b'C', out, |buf| {
        put_cstr(buf, tag);
        Ok(())
    })
}

/// Write `ParameterDescription` (`t`).
pub fn write_parameter_description(
    out: &mut BytesMut,
    param_oids: &[u32],
) -> Result<(), PgWireError> {
    let count = i16::try_from(param_oids.len()).map_err(|_| {
        PgWireError::protocol(
            "08P01",
            format!("parameter count {} exceeds i16::MAX", param_oids.len()),
        )
    })?;
    write_framed(b't', out, |buf| {
        buf.put_i16(count);
        for &oid in param_oids {
            buf.put_u32(oid);
        }
        Ok(())
    })
}

/// Resolve PGWire result format codes for `num_cols` columns following PostgreSQL `Bind` rules.
pub fn resolve_column_formats(
    column_formats: &[Format],
    num_cols: usize,
) -> Result<Vec<Format>, PgWireError> {
    if column_formats.is_empty() {
        Ok(vec![Format::Text; num_cols])
    } else if column_formats.len() == 1 {
        Ok(vec![column_formats[0]; num_cols])
    } else if column_formats.len() == num_cols {
        Ok(column_formats.to_vec())
    } else {
        Err(PgWireError::query(
            "08P01",
            format!(
                "result format count {} does not match column count {num_cols}",
                column_formats.len()
            ),
        ))
    }
}

/// Write `RowDescription` (`T`) using [`arrow_field_to_pg_type`] so bounded `VARCHAR(N)` fields
/// advertise exact `(oid = 1043, typlen = -1, typmod = N + 4)` metadata on the wire.
pub fn write_row_description(
    out: &mut BytesMut,
    schema: &Schema,
    column_formats: &[Format],
) -> Result<(), PgWireError> {
    let fields = schema.fields();
    let count = i16::try_from(fields.len()).map_err(|_| {
        PgWireError::protocol(
            "08P01",
            format!("column count {} exceeds i16::MAX", fields.len()),
        )
    })?;
    let formats = resolve_column_formats(column_formats, fields.len())?;
    write_framed(b'T', out, |buf| {
        buf.put_i16(count);
        for (field, &fmt) in fields.iter().zip(formats.iter()) {
            let desc = arrow_field_to_pg_type(field.as_ref())?;
            put_cstr(buf, field.name());
            buf.put_i32(0);
            buf.put_i16(0);
            buf.put_u32(desc.oid);
            buf.put_i16(desc.typlen);
            buf.put_i32(desc.typmod);
            buf.put_i16(match fmt {
                Format::Text => 0,
                Format::Binary => 1,
            });
        }
        Ok(())
    })
}

/// Write `ErrorResponse` (`E`) from a [`PgWireError`].
pub fn write_error_response(out: &mut BytesMut, err: &PgWireError) -> Result<(), PgWireError> {
    write_error_fields(
        out,
        err.severity(),
        err.sqlstate(),
        &err.wire_message(),
        err.detail(),
        err.hint(),
    )
}

/// Write `ErrorResponse` (`E`) with explicit severity, SQLSTATE, message, detail, and hint.
pub fn write_error_fields(
    out: &mut BytesMut,
    severity: &str,
    sqlstate: &str,
    message: &str,
    detail: Option<&str>,
    hint: Option<&str>,
) -> Result<(), PgWireError> {
    write_framed(b'E', out, |buf| {
        buf.put_u8(b'S');
        put_cstr(buf, severity);
        buf.put_u8(b'V');
        put_cstr(buf, severity);
        buf.put_u8(b'C');
        put_cstr(buf, sqlstate);
        buf.put_u8(b'M');
        put_cstr(buf, message);
        if let Some(d) = detail {
            buf.put_u8(b'D');
            put_cstr(buf, d);
        }
        if let Some(h) = hint {
            buf.put_u8(b'H');
            put_cstr(buf, h);
        }
        buf.put_u8(0);
        Ok(())
    })
}

/// Write `NoticeResponse` (`N`).
pub fn write_notice_response(
    out: &mut BytesMut,
    severity: &str,
    sqlstate: &str,
    message: &str,
) -> Result<(), PgWireError> {
    write_framed(b'N', out, |buf| {
        buf.put_u8(b'S');
        put_cstr(buf, severity);
        buf.put_u8(b'V');
        put_cstr(buf, severity);
        buf.put_u8(b'C');
        put_cstr(buf, sqlstate);
        buf.put_u8(b'M');
        put_cstr(buf, message);
        buf.put_u8(0);
        Ok(())
    })
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;
    use std::io::Cursor;

    use arrow_schema::{DataType, Field, Schema};
    use vertebra_db::postgres::{INT4_OID, VARCHAR_OID, VERTEBRA_PG_MAX_LENGTH_KEY};

    use super::*;

    #[test]
    fn startup_packet_demux_ssl_cancel_startup_and_unknown() {
        let ssl = decode_startup_body(&SSL_REQUEST_CODE.to_be_bytes()).unwrap();
        assert_eq!(ssl, StartupPacket::SslRequest);

        let mut cancel_body = Vec::new();
        cancel_body.extend_from_slice(&CANCEL_REQUEST_CODE.to_be_bytes());
        cancel_body.extend_from_slice(&4242i32.to_be_bytes());
        cancel_body.extend_from_slice(&999_999i32.to_be_bytes());
        assert_eq!(
            decode_startup_body(&cancel_body).unwrap(),
            StartupPacket::CancelRequest {
                backend_pid: 4242,
                secret_key: 999_999
            }
        );

        let mut startup_body = Vec::new();
        startup_body.extend_from_slice(&PROTOCOL_VERSION_3_0.to_be_bytes());
        startup_body
            .extend_from_slice(b"user\0alice\0database\0analytics\0application_name\0psql\0\0");
        assert_eq!(
            decode_startup_body(&startup_body).unwrap(),
            StartupPacket::Startup {
                user: "alice".to_string(),
                database: "analytics".to_string(),
                params: vec![
                    ("user".to_string(), "alice".to_string()),
                    ("database".to_string(), "analytics".to_string()),
                    ("application_name".to_string(), "psql".to_string()),
                ],
            }
        );

        let err = decode_startup_body(&123_456i32.to_be_bytes()).unwrap_err();
        assert_eq!(err.sqlstate(), "0A000");

        let mut missing_user = Vec::new();
        missing_user.extend_from_slice(&PROTOCOL_VERSION_3_0.to_be_bytes());
        missing_user.extend_from_slice(b"database\0db\0\0");
        let err = decode_startup_body(&missing_user).unwrap_err();
        assert_eq!(err.sqlstate(), "28000");

        let mut missing_term = Vec::new();
        missing_term.extend_from_slice(&PROTOCOL_VERSION_3_0.to_be_bytes());
        missing_term.extend_from_slice(b"user\0alice\0");
        let err = decode_startup_body(&missing_term).unwrap_err();
        assert_eq!(err.sqlstate(), "08P01");

        let mut dup_user = Vec::new();
        dup_user.extend_from_slice(&PROTOCOL_VERSION_3_0.to_be_bytes());
        dup_user.extend_from_slice(b"user\0alice\0user\0bob\0\0");
        let err = decode_startup_body(&dup_user).unwrap_err();
        assert_eq!(err.sqlstate(), "08P01");

        let mut dup_db = Vec::new();
        dup_db.extend_from_slice(&PROTOCOL_VERSION_3_0.to_be_bytes());
        dup_db.extend_from_slice(b"user\0alice\0database\0a\0database\0b\0\0");
        let err = decode_startup_body(&dup_db).unwrap_err();
        assert_eq!(err.sqlstate(), "08P01");
    }

    #[tokio::test]
    async fn startup_and_frontend_frame_length_bounds_enforced() {
        let mut oversized_startup = Vec::new();
        oversized_startup.extend_from_slice(&20_000i32.to_be_bytes());
        let mut cursor = Cursor::new(oversized_startup);
        let err = read_startup_packet(&mut cursor, DEFAULT_MAX_STARTUP_BYTES)
            .await
            .unwrap_err();
        assert_eq!(err.sqlstate(), "08P01");

        let mut oversized_msg = vec![b'Q'];
        oversized_msg.extend_from_slice(&2_048i32.to_be_bytes());
        let mut cursor = Cursor::new(oversized_msg);
        let err = read_frontend_message(&mut cursor, 1024).await.unwrap_err();
        assert_eq!(err.sqlstate(), "08P01");

        let mut tiny_msg = vec![b'Q'];
        tiny_msg.extend_from_slice(&2i32.to_be_bytes());
        let mut cursor = Cursor::new(tiny_msg);
        let err = read_frontend_message(&mut cursor, 1024).await.unwrap_err();
        assert_eq!(err.sqlstate(), "08P01");
    }

    #[test]
    fn row_description_emits_bounded_varchar_typmod() {
        let mut meta = HashMap::new();
        meta.insert(VERTEBRA_PG_MAX_LENGTH_KEY.to_string(), "32".to_string());
        let schema = Schema::new(vec![
            Field::new("id", DataType::Int32, false),
            Field::new("code", DataType::Utf8, true).with_metadata(meta),
        ]);
        let mut out = BytesMut::new();
        write_row_description(&mut out, &schema, &[Format::Binary, Format::Text]).unwrap();
        assert_eq!(out[0], b'T');
        let frame_len = i32::from_be_bytes([out[1], out[2], out[3], out[4]]) as usize;
        assert_eq!(frame_len + 1, out.len());
        let field_count = i16::from_be_bytes([out[5], out[6]]);
        assert_eq!(field_count, 2);

        let mut pos = 7;
        let name1 = read_cstr(&out, &mut pos).unwrap();
        assert_eq!(name1, "id");
        pos += 6;
        let oid1 = read_u32(&out, &mut pos).unwrap();
        let typlen1 = read_i16(&out, &mut pos).unwrap();
        let typmod1 = read_i32(&out, &mut pos).unwrap();
        let fmt1 = read_i16(&out, &mut pos).unwrap();
        assert_eq!((oid1, typlen1, typmod1, fmt1), (INT4_OID, 4, -1, 1));

        let name2 = read_cstr(&out, &mut pos).unwrap();
        assert_eq!(name2, "code");
        pos += 6;
        let oid2 = read_u32(&out, &mut pos).unwrap();
        let typlen2 = read_i16(&out, &mut pos).unwrap();
        let typmod2 = read_i32(&out, &mut pos).unwrap();
        let fmt2 = read_i16(&out, &mut pos).unwrap();
        assert_eq!((oid2, typlen2, typmod2, fmt2), (VARCHAR_OID, -1, 36, 0));
        assert_eq!(pos, out.len());
    }

    #[test]
    fn frontend_bind_and_malformed_frames_never_panic() {
        let mut bind = BytesMut::new();
        put_cstr(&mut bind, "p1");
        put_cstr(&mut bind, "s1");
        bind.put_i16(1);
        bind.put_i16(1);
        bind.put_i16(2);
        bind.put_i32(4);
        bind.put_i32(99);
        bind.put_i32(-1);
        bind.put_i16(2);
        bind.put_i16(1);
        bind.put_i16(0);

        let decoded = decode_frontend_message(b'B', &bind).unwrap();
        assert_eq!(
            decoded,
            FrontendMessage::Bind {
                portal: "p1".to_string(),
                statement: "s1".to_string(),
                param_formats: vec![Format::Binary],
                params: vec![Some(Bytes::copy_from_slice(&99i32.to_be_bytes())), None],
                result_formats: vec![Format::Binary, Format::Text],
            }
        );

        assert!(decode_frontend_message(b'B', b"truncated").is_err());
        assert!(decode_frontend_message(b'D', b"Xname\0").is_err());
        assert!(decode_frontend_message(b'E', b"p1\0\xff\xff\xff\xff").is_err());
        assert!(decode_frontend_message(b'S', b"extra").is_err());

        let mut huge_bind = BytesMut::new();
        put_cstr(&mut huge_bind, "");
        put_cstr(&mut huge_bind, "");
        huge_bind.put_i16(32_000);
        let err = decode_frontend_message(b'B', &huge_bind).unwrap_err();
        assert_eq!(err.sqlstate(), "08P01");

        let fmt_err = resolve_column_formats(&[Format::Text, Format::Binary], 3).unwrap_err();
        assert_eq!(fmt_err.sqlstate(), "08P01");
        assert_eq!(fmt_err.severity(), "ERROR");
    }
}
