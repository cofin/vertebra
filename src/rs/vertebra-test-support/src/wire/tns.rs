//! Pure Oracle TNS (Transparent Network Substrate) packet builders and readers.

use std::io;

use tokio::io::{AsyncRead, AsyncReadExt};

pub const TNS_TYPE_CONNECT: u8 = 1;
pub const TNS_TYPE_ACCEPT: u8 = 2;
pub const TNS_TYPE_ACK: u8 = 3;
pub const TNS_TYPE_REFUSE: u8 = 4;
pub const TNS_TYPE_REDIRECT: u8 = 5;
pub const TNS_TYPE_DATA: u8 = 6;
pub const TNS_TYPE_RESEND: u8 = 11;
pub const TNS_TYPE_MARKER: u8 = 12;

/// Encode a standard 8-byte-header TNS packet (`[len: u16 BE, pkt_csum: 0, type, flags, hdr_csum: 0, payload...]`).
#[must_use]
pub fn encode_tns_packet(pkt_type: u8, flags: u8, payload: &[u8]) -> Vec<u8> {
    let total_len = u16::try_from(8 + payload.len()).expect("TNS packet fits in u16");
    let mut out = Vec::with_capacity(usize::from(total_len));
    out.extend_from_slice(&total_len.to_be_bytes());
    out.extend_from_slice(&0u16.to_be_bytes());
    out.push(pkt_type);
    out.push(flags);
    out.extend_from_slice(&0u16.to_be_bytes());
    out.extend_from_slice(payload);
    out
}

/// Encode a minimal TNS `ACCEPT` packet (`type = 2`) with negotiated version, service options, SDU, and TDU.
#[must_use]
pub fn encode_tns_accept(version: u16, service_options: u16, sdu: u16, tdu: u16) -> Vec<u8> {
    let mut payload = Vec::with_capacity(24);
    payload.extend_from_slice(&version.to_be_bytes());
    payload.extend_from_slice(&service_options.to_be_bytes());
    payload.extend_from_slice(&sdu.to_be_bytes());
    payload.extend_from_slice(&tdu.to_be_bytes());
    payload.extend_from_slice(&0u16.to_be_bytes());
    payload.extend_from_slice(&0u16.to_be_bytes());
    payload.extend_from_slice(&0u16.to_be_bytes());
    payload.extend_from_slice(&[0u8; 10]);
    encode_tns_packet(TNS_TYPE_ACCEPT, 0, &payload)
}

/// Encode a TNS `DATA` packet (`type = 6`) with 2-byte big-endian `data_flags` followed by `body`.
#[must_use]
pub fn encode_tns_data(data_flags: u16, body: &[u8]) -> Vec<u8> {
    let mut payload = Vec::with_capacity(2 + body.len());
    payload.extend_from_slice(&data_flags.to_be_bytes());
    payload.extend_from_slice(body);
    encode_tns_packet(TNS_TYPE_DATA, 0, &payload)
}

/// Encode a TNS `MARKER` packet (`type = 12`, e.g., break/reset out-of-band cancel).
#[must_use]
pub fn encode_tns_marker(marker_type: u8, marker_data: u8) -> Vec<u8> {
    encode_tns_packet(TNS_TYPE_MARKER, 0, &[marker_type, 0, marker_data])
}

/// Read a single 8-byte-header TNS packet, returning `(pkt_type, flags, payload)`.
pub async fn read_tns_packet<S>(stream: &mut S) -> io::Result<(u8, u8, Vec<u8>)>
where
    S: AsyncRead + Unpin,
{
    let mut hdr = [0u8; 8];
    stream.read_exact(&mut hdr).await?;
    let total_len = usize::from(u16::from_be_bytes([hdr[0], hdr[1]]));
    if total_len < 8 {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            format!("invalid TNS packet length {total_len}"),
        ));
    }
    let pkt_type = hdr[4];
    let flags = hdr[5];
    let mut payload = vec![0u8; total_len - 8];
    if !payload.is_empty() {
        stream.read_exact(&mut payload).await?;
    }
    Ok((pkt_type, flags, payload))
}
