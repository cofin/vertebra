//! Pure DRDA (DB2) DSS/DDM wire frame builders and parsers.

use std::io;

use tokio::io::{AsyncRead, AsyncReadExt};

/// DRDA DSS magic byte (`0xD0`).
pub const DSS_MAGIC: u8 = 0xD0;
/// Request DSS format byte (unchained).
pub const DSS_FORMAT_REQUEST: u8 = 0x01;
/// Reply DSS format byte (unchained).
pub const DSS_FORMAT_REPLY: u8 = 0x02;
/// Chained DSS bit flag (`0x40`).
pub const DSS_CHAINED_FLAG: u8 = 0x40;

pub const CP_SECMEC: u16 = 0x11A2;
pub const CP_SECCHKCD: u16 = 0x11A4;
pub const CP_ACCSECRD: u16 = 0x14AC;
pub const CP_SECCHKRM: u16 = 0x1219;
pub const CP_ACCRDBRM: u16 = 0x2201;
pub const CP_OPNQRY: u16 = 0x200C;
pub const CP_CNTQRY: u16 = 0x2006;
pub const CP_CLSQRY: u16 = 0x2005;
pub const CP_EXCSQLIMM: u16 = 0x200A;
pub const CP_RDBCMM: u16 = 0x200E;
pub const CP_RDBRLLBCK: u16 = 0x200F;
pub const CP_QRYDSC: u16 = 0x241A;
pub const CP_OPNQRYRM: u16 = 0x2205;
pub const CP_ENDQRYRM: u16 = 0x220B;
pub const CP_SQLCARD: u16 = 0x2408;
pub const CP_SQLSTT: u16 = 0x2414;
pub const CP_QRYINSID: u16 = 0x215B;

/// Parsed DRDA DSS packet containing its top-level DDM codepoint and payload.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DrdaPacket {
    pub dss_format: u8,
    pub chained: bool,
    pub correlation_id: u16,
    pub codepoint: u16,
    pub payload: Vec<u8>,
}

/// Pack a DDM object (`[len: u16 BE, codepoint: u16 BE, payload...]`).
#[must_use]
pub fn pack_ddm_object(codepoint: u16, payload: &[u8]) -> Vec<u8> {
    let total_len = u16::try_from(4 + payload.len()).expect("DDM object fits in u16");
    let mut out = Vec::with_capacity(usize::from(total_len));
    out.extend_from_slice(&total_len.to_be_bytes());
    out.extend_from_slice(&codepoint.to_be_bytes());
    out.extend_from_slice(payload);
    out
}

/// Pack a 2-byte big-endian unsigned integer DDM parameter.
#[must_use]
pub fn pack_ddm_u16(codepoint: u16, value: u16) -> Vec<u8> {
    pack_ddm_object(codepoint, &value.to_be_bytes())
}

/// Wrap DDM bytes in a 6-byte DRDA Reply DSS header.
#[must_use]
pub fn encode_reply_dss(ddm_bytes: &[u8], chained: bool, correlation_id: u16) -> Vec<u8> {
    encode_dss(DSS_FORMAT_REPLY, ddm_bytes, chained, correlation_id)
}

/// Wrap DDM bytes in a 6-byte DRDA Request DSS header.
#[must_use]
pub fn encode_request_dss(ddm_bytes: &[u8], chained: bool, correlation_id: u16) -> Vec<u8> {
    encode_dss(DSS_FORMAT_REQUEST, ddm_bytes, chained, correlation_id)
}

fn encode_dss(base_format: u8, ddm_bytes: &[u8], chained: bool, correlation_id: u16) -> Vec<u8> {
    let total_len = u16::try_from(6 + ddm_bytes.len()).expect("DSS packet fits in u16");
    let format = if chained {
        base_format | DSS_CHAINED_FLAG
    } else {
        base_format
    };
    let mut out = Vec::with_capacity(usize::from(total_len));
    out.extend_from_slice(&total_len.to_be_bytes());
    out.push(DSS_MAGIC);
    out.push(format);
    out.extend_from_slice(&correlation_id.to_be_bytes());
    out.extend_from_slice(ddm_bytes);
    out
}

/// Build a 54-byte DRDA `SQLCARD` payload with little-endian `sqlcode` and 5-byte ASCII `sqlstate`.
#[must_use]
pub fn sql_card(code: i32, state: &str) -> [u8; 54] {
    let mut out = [0u8; 54];
    out[1..5].copy_from_slice(&code.to_le_bytes());
    let state_bytes = state.as_bytes();
    let copy_len = state_bytes.len().min(5);
    out[5..5 + copy_len].copy_from_slice(&state_bytes[..copy_len]);
    out
}

/// Read a single DRDA DSS packet from `stream`.
pub async fn read_dss_packet<S>(stream: &mut S) -> io::Result<DrdaPacket>
where
    S: AsyncRead + Unpin,
{
    let mut hdr = [0u8; 6];
    stream.read_exact(&mut hdr).await?;
    let total_len = usize::from(u16::from_be_bytes([hdr[0], hdr[1]]));
    if hdr[2] != DSS_MAGIC || total_len < 10 {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            format!(
                "invalid DRDA DSS header magic=0x{:02x} len={total_len}",
                hdr[2]
            ),
        ));
    }
    let dss_format = hdr[3];
    let chained = (dss_format & DSS_CHAINED_FLAG) != 0;
    let correlation_id = u16::from_be_bytes([hdr[4], hdr[5]]);
    let mut body = vec![0u8; total_len - 6];
    stream.read_exact(&mut body).await?;
    let codepoint = u16::from_be_bytes([body[2], body[3]]);
    let payload = body[4..].to_vec();
    Ok(DrdaPacket {
        dss_format,
        chained,
        correlation_id,
        codepoint,
        payload,
    })
}

/// Read a complete chained sequence of DRDA DSS packets until `chained == false`.
pub async fn read_dss_chain<S>(stream: &mut S) -> io::Result<Vec<DrdaPacket>>
where
    S: AsyncRead + Unpin,
{
    let mut out = Vec::new();
    loop {
        let pkt = read_dss_packet(stream).await?;
        let chained = pkt.chained;
        out.push(pkt);
        if !chained {
            return Ok(out);
        }
    }
}

/// Extract the UTF-8 SQL statement text from an `SQLSTT` packet in a DRDA chain.
#[must_use]
pub fn extract_sqlstt(chain: &[DrdaPacket]) -> Option<String> {
    for pkt in chain {
        if pkt.codepoint == CP_SQLSTT && pkt.payload.len() >= 5 && pkt.payload[0] == 0 {
            let len = u32::from_be_bytes(pkt.payload[1..5].try_into().ok()?) as usize;
            let end = 5usize.checked_add(len)?;
            if end <= pkt.payload.len() {
                return Some(String::from_utf8_lossy(&pkt.payload[5..end]).into_owned());
            }
        }
    }
    None
}
