//! Pure TDS (SQL Server / Sybase) packet framing and token builders.

use std::io;

use tokio::io::{AsyncRead, AsyncReadExt};

/// TDS SQL Batch packet type (`0x01`).
pub const PKT_SQL_BATCH: u8 = 0x01;
/// TDS RPC packet type (`0x03`).
pub const PKT_RPC: u8 = 0x03;
/// TDS Tabular Result packet type (`0x04`).
pub const PKT_TABULAR_RESULT: u8 = 0x04;
/// TDS Attention signal packet type (`0x06`).
pub const PKT_ATTENTION: u8 = 0x06;
/// TDS Transaction Manager request packet type (`0x0E`).
pub const PKT_TRANS_MGR: u8 = 0x0E;
/// TDS7 Login packet type (`0x10`).
pub const PKT_LOGIN7: u8 = 0x10;
/// TDS Pre-Login packet type (`0x12`).
pub const PKT_PRELOGIN: u8 = 0x12;

/// Wrap `payload` in a single-packet (EOM `0x01`) 8-byte TDS header.
#[must_use]
pub fn wrap_tds_packet(pkt_type: u8, payload: &[u8]) -> Vec<u8> {
    let total_len = u16::try_from(8 + payload.len()).expect("TDS packet fits in u16");
    let mut out = Vec::with_capacity(usize::from(total_len));
    out.push(pkt_type);
    out.push(0x01);
    out.extend_from_slice(&total_len.to_be_bytes());
    out.extend_from_slice(&0u16.to_be_bytes());
    out.push(1);
    out.push(0);
    out.extend_from_slice(payload);
    out
}

/// Read one complete (possibly multi-packet) TDS message until the EOM flag (`0x01`) is set.
pub async fn read_tds_message<S>(stream: &mut S) -> io::Result<(u8, Vec<u8>)>
where
    S: AsyncRead + Unpin,
{
    let mut full_payload = Vec::new();
    let mut msg_type;
    loop {
        let mut hdr = [0u8; 8];
        stream.read_exact(&mut hdr).await?;
        msg_type = hdr[0];
        let status = hdr[1];
        let total_len = usize::from(u16::from_be_bytes([hdr[2], hdr[3]]));
        let body_len = total_len.saturating_sub(8);
        let mut chunk = vec![0u8; body_len];
        if body_len > 0 {
            stream.read_exact(&mut chunk).await?;
        }
        full_payload.extend_from_slice(&chunk);
        if (status & 0x01) != 0 {
            break;
        }
    }
    Ok((msg_type, full_payload))
}

/// Build a TDS Pre-Login response reporting `ENCRYPT_NOT_SUP` (`0x02`).
#[must_use]
pub fn build_prelogin_response_not_supported() -> Vec<u8> {
    let body = [
        0x00, 0x00, 0x10, 0x00, 0x06, 0x01, 0x00, 0x16, 0x00, 0x01, 0x02, 0x00, 0x17, 0x00, 0x01,
        0xFF, 16, 0, 0x03, 0xE8, 0, 0, 0x02, 0x00,
    ];
    wrap_tds_packet(PKT_TABULAR_RESULT, &body)
}

/// Append a TDS `B_VARCHAR` (1-byte UTF-16 code unit count + UTF-16LE bytes).
pub fn put_b_varchar(buf: &mut Vec<u8>, s: &str) {
    let units: Vec<u16> = s.encode_utf16().collect();
    buf.push(u8::try_from(units.len()).expect("B_VARCHAR fits in u8"));
    for u in units {
        buf.extend_from_slice(&u.to_le_bytes());
    }
}

/// Append a TDS 7.4 `LOGINACK` (`0xAD`) token advertising Microsoft SQL Server.
pub fn append_loginack_token(buf: &mut Vec<u8>) {
    let mut ack = Vec::new();
    ack.push(1);
    ack.extend_from_slice(&0x7400_0004u32.to_be_bytes());
    put_b_varchar(&mut ack, "Microsoft SQL Server");
    ack.extend_from_slice(&0x1000_03E8u32.to_le_bytes());

    buf.push(0xAD);
    buf.extend_from_slice(&(ack.len() as u16).to_le_bytes());
    buf.extend_from_slice(&ack);
}

/// Append a TDS `DONE` (`0xFD`), `DONEPROC` (`0xFE`), or `DONEINPROC` (`0xFF`) token.
pub fn append_done_token(buf: &mut Vec<u8>, token_byte: u8, status: u16, cur_cmd: u16, rows: u64) {
    buf.push(token_byte);
    buf.extend_from_slice(&status.to_le_bytes());
    buf.extend_from_slice(&cur_cmd.to_le_bytes());
    buf.extend_from_slice(&rows.to_le_bytes());
}

/// Append a `COLMETADATA` + single `INT4` (`0x38`) `ROW` token for column `"val"`.
pub fn append_single_int_resultset(buf: &mut Vec<u8>, value: i32) {
    buf.push(0x81);
    buf.extend_from_slice(&1u16.to_le_bytes());
    buf.extend_from_slice(&0u32.to_le_bytes());
    buf.extend_from_slice(&0x0008u16.to_le_bytes());
    buf.push(0x38);
    put_b_varchar(buf, "val");

    buf.push(0xD1);
    buf.extend_from_slice(&value.to_le_bytes());
}

/// Lossily extract printable ASCII characters from a UTF-16LE byte slice.
#[must_use]
pub fn decode_utf16le_ascii_lossy(payload: &[u8]) -> String {
    let mut out = String::new();
    for &pair in payload.as_chunks::<2>().0 {
        let u = u16::from_le_bytes(pair);
        if (0x20..=0x7E).contains(&u) {
            out.push(char::from_u32(u32::from(u)).unwrap_or(' '));
        }
    }
    out
}

/// Extract printable ASCII at both even and odd byte alignments from a TDS RPC payload.
#[must_use]
pub fn decode_utf16le_search_text(payload: &[u8]) -> String {
    let even = decode_utf16le_ascii_lossy(payload);
    if payload.len() > 1 {
        let odd = decode_utf16le_ascii_lossy(&payload[1..]);
        format!("{even}\n{odd}")
    } else {
        even
    }
}
