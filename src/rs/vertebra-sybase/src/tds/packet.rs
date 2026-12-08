//! TDS 5.0 8-byte packet framing, coalesced chunked writes, and bounded async reassembly.

use bytes::{Bytes, BytesMut};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};

use crate::errors::SybaseError;

/// Fixed TDS packet header length in bytes.
pub const TDS_HEADER_LEN: usize = 8;
/// Initial TDS 5.0 packet size before `ENVCHANGE` negotiation.
pub const TDS_INITIAL_PACKET_SIZE: usize = 512;
/// Default upper bound for a single reassembled TDS message (64 MiB).
pub const DEFAULT_MAX_MESSAGE_BYTES: usize = 64 * 1024 * 1024;

/// Continuation packet (more packets follow in this message).
pub const STATUS_NORMAL: u8 = 0x00;
/// End-of-message bit.
pub const STATUS_EOM: u8 = 0x01;
/// Attention acknowledgement bit.
pub const STATUS_ATTNACK: u8 = 0x02;
/// Event notification bit.
pub const STATUS_EVENT: u8 = 0x04;

/// TDS 5.0 packet types carried in byte 0 of the 8-byte header.
#[repr(u8)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum PacketType {
    Query = 0x01,
    Login = 0x02,
    Rpc = 0x03,
    Reply = 0x04,
    Attention = 0x06,
    Bulk = 0x07,
    Normal = 0x0F,
}

impl TryFrom<u8> for PacketType {
    type Error = SybaseError;

    fn try_from(value: u8) -> Result<Self, Self::Error> {
        match value {
            0x01 => Ok(Self::Query),
            0x02 => Ok(Self::Login),
            0x03 => Ok(Self::Rpc),
            0x04 => Ok(Self::Reply),
            0x06 => Ok(Self::Attention),
            0x07 => Ok(Self::Bulk),
            0x0F => Ok(Self::Normal),
            other => Err(SybaseError::protocol(format!(
                "unknown TDS 5.0 packet type 0x{other:02X}"
            ))),
        }
    }
}

/// Decoded 8-byte big-endian TDS packet header.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct PacketHeader {
    pub packet_type: PacketType,
    pub status: u8,
    pub length: u16,
    pub channel: u16,
    pub packet_number: u8,
    pub window: u8,
}

impl PacketHeader {
    /// Decode an 8-byte big-endian TDS header, rejecting lengths below `8`.
    pub fn decode(raw: &[u8; TDS_HEADER_LEN]) -> Result<Self, SybaseError> {
        let packet_type = PacketType::try_from(raw[0])?;
        let status = raw[1];
        let length = u16::from_be_bytes([raw[2], raw[3]]);
        if usize::from(length) < TDS_HEADER_LEN {
            return Err(SybaseError::protocol(format!(
                "invalid TDS packet length {length}: must be at least {TDS_HEADER_LEN}"
            )));
        }
        let channel = u16::from_be_bytes([raw[4], raw[5]]);
        let packet_number = raw[6];
        let window = raw[7];
        Ok(Self {
            packet_type,
            status,
            length,
            channel,
            packet_number,
            window,
        })
    }

    /// Encode this header as 8 big-endian bytes.
    pub const fn encode(self) -> [u8; TDS_HEADER_LEN] {
        let [len_hi, len_lo] = self.length.to_be_bytes();
        let [ch_hi, ch_lo] = self.channel.to_be_bytes();
        [
            self.packet_type as u8,
            self.status,
            len_hi,
            len_lo,
            ch_hi,
            ch_lo,
            self.packet_number,
            self.window,
        ]
    }
}

/// Encode an out-of-band TDS 5.0 `ATTENTION` packet (`[0x06, 0x01, 0x00, 0x08, 0, 0, 0, 0]`).
pub const fn encode_attention_packet() -> [u8; TDS_HEADER_LEN] {
    [0x06, STATUS_EOM, 0x00, 0x08, 0x00, 0x00, 0x00, 0x00]
}

/// Write a TDS 5.0 message split into `packet_size.max(512)` packets, coalescing each
/// 8-byte header with its payload chunk into a single write buffer and flushing once.
pub async fn write_tds_message<W: AsyncWrite + Unpin>(
    writer: &mut W,
    packet_type: PacketType,
    payload: &[u8],
    packet_size: usize,
) -> Result<(), SybaseError> {
    let effective_size = packet_size.clamp(TDS_INITIAL_PACKET_SIZE, usize::from(u16::MAX));
    let max_chunk = effective_size - TDS_HEADER_LEN;

    if payload.is_empty() {
        let header = PacketHeader {
            packet_type,
            status: STATUS_EOM,
            length: TDS_HEADER_LEN as u16,
            channel: 0,
            packet_number: 0,
            window: 0,
        };
        writer.write_all(&header.encode()).await?;
        writer.flush().await?;
        return Ok(());
    }

    let mut frame = Vec::with_capacity(effective_size.min(payload.len() + TDS_HEADER_LEN));
    let mut offset = 0usize;
    let mut packet_number = 1u8;

    while offset < payload.len() {
        let end = (offset + max_chunk).min(payload.len());
        let chunk = &payload[offset..end];
        let is_last = end == payload.len();
        let header = PacketHeader {
            packet_type,
            status: if is_last { STATUS_EOM } else { STATUS_NORMAL },
            length: (TDS_HEADER_LEN + chunk.len()) as u16,
            channel: 0,
            packet_number,
            window: 0,
        };

        frame.clear();
        frame.extend_from_slice(&header.encode());
        frame.extend_from_slice(chunk);
        writer.write_all(&frame).await?;

        offset = end;
        packet_number = packet_number.wrapping_add(1);
    }

    writer.flush().await?;
    Ok(())
}

/// Stateful async reader that reassembles TDS 5.0 packet payloads across packet boundaries.
#[derive(Debug)]
pub struct TdsPacketStream {
    buf: BytesMut,
    pos: usize,
    eom_reached: bool,
    last_packet_type: Option<PacketType>,
    last_status: u8,
    max_message_bytes: usize,
    message_bytes_read: usize,
}

impl Default for TdsPacketStream {
    fn default() -> Self {
        Self::new()
    }
}

impl TdsPacketStream {
    /// Construct a new [`TdsPacketStream`] with [`DEFAULT_MAX_MESSAGE_BYTES`].
    pub fn new() -> Self {
        Self::with_max_message_bytes(DEFAULT_MAX_MESSAGE_BYTES)
    }

    /// Construct a new [`TdsPacketStream`] with a custom maximum message size.
    pub fn with_max_message_bytes(max_message_bytes: usize) -> Self {
        Self {
            buf: BytesMut::new(),
            pos: 0,
            eom_reached: false,
            last_packet_type: None,
            last_status: 0,
            max_message_bytes,
            message_bytes_read: 0,
        }
    }

    /// Clear buffered bytes and message flags.
    pub fn reset(&mut self) {
        self.buf.clear();
        self.pos = 0;
        self.eom_reached = false;
        self.last_packet_type = None;
        self.last_status = 0;
        self.message_bytes_read = 0;
    }

    /// Return `true` if `STATUS_EOM` was observed on the last packet and all buffered bytes were read.
    pub fn is_eom_consumed(&self) -> bool {
        self.eom_reached && self.pos >= self.buf.len()
    }

    /// Return the last observed TDS packet status byte.
    pub const fn last_status(&self) -> u8 {
        self.last_status
    }

    async fn read_next_packet<R: AsyncRead + Unpin>(
        &mut self,
        reader: &mut R,
    ) -> Result<PacketHeader, SybaseError> {
        let mut raw_header = [0u8; TDS_HEADER_LEN];
        reader
            .read_exact(&mut raw_header)
            .await
            .map_err(|e| SybaseError::connection_failure(format!("TDS packet header EOF: {e}")))?;
        let header = PacketHeader::decode(&raw_header)?;
        let payload_len = usize::from(header.length) - TDS_HEADER_LEN;

        if self.eom_reached {
            self.message_bytes_read = 0;
        }
        let next_total = self
            .message_bytes_read
            .checked_add(payload_len)
            .ok_or_else(|| SybaseError::protocol("TDS message byte counter overflow"))?;
        if next_total > self.max_message_bytes {
            return Err(SybaseError::protocol(format!(
                "TDS message size {next_total} exceeds limit {}",
                self.max_message_bytes
            )));
        }

        self.buf.clear();
        self.pos = 0;
        if payload_len > 0 {
            self.buf.resize(payload_len, 0);
            reader.read_exact(&mut self.buf).await.map_err(|e| {
                SybaseError::connection_failure(format!("TDS packet payload EOF: {e}"))
            })?;
        }
        self.message_bytes_read = next_total;
        self.last_packet_type = Some(header.packet_type);
        self.last_status = header.status;
        self.eom_reached = (header.status & STATUS_EOM) != 0;
        Ok(header)
    }

    /// Read exactly `dst.len()` payload bytes, crossing TDS packet boundaries transparently.
    pub async fn read_exact_bytes<R: AsyncRead + Unpin>(
        &mut self,
        reader: &mut R,
        dst: &mut [u8],
    ) -> Result<(), SybaseError> {
        let mut written = 0usize;
        while written < dst.len() {
            if self.pos >= self.buf.len() {
                self.read_next_packet(reader).await?;
                continue;
            }
            let available = self.buf.len() - self.pos;
            let to_copy = available.min(dst.len() - written);
            dst[written..written + to_copy]
                .copy_from_slice(&self.buf[self.pos..self.pos + to_copy]);
            self.pos += to_copy;
            written += to_copy;
        }
        Ok(())
    }

    /// Read a single `u8` across packet boundaries.
    pub async fn read_u8<R: AsyncRead + Unpin>(
        &mut self,
        reader: &mut R,
    ) -> Result<u8, SybaseError> {
        let mut b = [0u8; 1];
        self.read_exact_bytes(reader, &mut b).await?;
        Ok(b[0])
    }

    /// Read a little-endian `u16` across packet boundaries.
    pub async fn read_u16_le<R: AsyncRead + Unpin>(
        &mut self,
        reader: &mut R,
    ) -> Result<u16, SybaseError> {
        let mut b = [0u8; 2];
        self.read_exact_bytes(reader, &mut b).await?;
        Ok(u16::from_le_bytes(b))
    }

    /// Read a little-endian `u32` across packet boundaries.
    pub async fn read_u32_le<R: AsyncRead + Unpin>(
        &mut self,
        reader: &mut R,
    ) -> Result<u32, SybaseError> {
        let mut b = [0u8; 4];
        self.read_exact_bytes(reader, &mut b).await?;
        Ok(u32::from_le_bytes(b))
    }

    /// Read a little-endian `i32` across packet boundaries.
    pub async fn read_i32_le<R: AsyncRead + Unpin>(
        &mut self,
        reader: &mut R,
    ) -> Result<i32, SybaseError> {
        let mut b = [0u8; 4];
        self.read_exact_bytes(reader, &mut b).await?;
        Ok(i32::from_le_bytes(b))
    }

    /// Reassemble one complete TDS message directly into a [`BytesMut`] buffer and return
    /// `(packet_type, status, Bytes)` via `freeze()` without an intermediate `Vec<u8>` copy.
    pub async fn read_full_message<R: AsyncRead + Unpin>(
        &mut self,
        reader: &mut R,
        max_bytes: usize,
    ) -> Result<(PacketType, u8, Bytes), SybaseError> {
        let mut msg = BytesMut::new();
        let mut first_type: Option<PacketType> = None;

        if self.pos < self.buf.len() {
            let rem = self.buf.len() - self.pos;
            if rem > max_bytes {
                return Err(SybaseError::protocol(format!(
                    "TDS message size {rem} exceeds limit {max_bytes}"
                )));
            }
            msg.extend_from_slice(&self.buf[self.pos..]);
            self.buf.clear();
            self.pos = 0;
            first_type = self.last_packet_type;
            if self.eom_reached {
                let pt = first_type.unwrap_or(PacketType::Reply);
                return Ok((pt, self.last_status, msg.freeze()));
            }
        }

        loop {
            let mut raw_header = [0u8; TDS_HEADER_LEN];
            reader.read_exact(&mut raw_header).await.map_err(|e| {
                SybaseError::connection_failure(format!("TDS packet header EOF: {e}"))
            })?;
            let header = PacketHeader::decode(&raw_header)?;
            let payload_len = usize::from(header.length) - TDS_HEADER_LEN;

            let new_len = msg
                .len()
                .checked_add(payload_len)
                .ok_or_else(|| SybaseError::protocol("TDS message length overflow"))?;
            if new_len > max_bytes {
                return Err(SybaseError::protocol(format!(
                    "TDS message size {new_len} exceeds limit {max_bytes}"
                )));
            }

            if first_type.is_none() {
                first_type = Some(header.packet_type);
            }

            if payload_len > 0 {
                let start = msg.len();
                msg.resize(new_len, 0);
                reader
                    .read_exact(&mut msg[start..new_len])
                    .await
                    .map_err(|e| {
                        SybaseError::connection_failure(format!("TDS packet payload EOF: {e}"))
                    })?;
            }

            self.last_packet_type = Some(header.packet_type);
            self.last_status = header.status;
            self.eom_reached = (header.status & STATUS_EOM) != 0;
            if self.eom_reached {
                self.message_bytes_read = 0;
                return Ok((
                    first_type.unwrap_or(header.packet_type),
                    header.status,
                    msg.freeze(),
                ));
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use std::io;
    use std::path::Path;
    use std::pin::Pin;
    use std::task::{Context, Poll};

    use tokio::io::AsyncWrite;

    use super::*;
    use crate::errors::SybaseErrorKind;

    struct CountingWriter {
        bytes: Vec<u8>,
        write_calls: usize,
        flush_calls: usize,
    }

    impl CountingWriter {
        fn new() -> Self {
            Self {
                bytes: Vec::new(),
                write_calls: 0,
                flush_calls: 0,
            }
        }
    }

    impl AsyncWrite for CountingWriter {
        fn poll_write(
            mut self: Pin<&mut Self>,
            _cx: &mut Context<'_>,
            buf: &[u8],
        ) -> Poll<io::Result<usize>> {
            self.write_calls += 1;
            self.bytes.extend_from_slice(buf);
            Poll::Ready(Ok(buf.len()))
        }

        fn poll_flush(mut self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<io::Result<()>> {
            self.flush_calls += 1;
            Poll::Ready(Ok(()))
        }

        fn poll_shutdown(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<io::Result<()>> {
            Poll::Ready(Ok(()))
        }
    }

    #[test]
    fn header_round_trip_matches_big_endian_layout() {
        let hdr = PacketHeader {
            packet_type: PacketType::Reply,
            status: STATUS_EOM,
            length: 512,
            channel: 0,
            packet_number: 1,
            window: 0,
        };
        let encoded = hdr.encode();
        assert_eq!(encoded, [0x04, 0x01, 0x02, 0x00, 0x00, 0x00, 0x01, 0x00]);
        assert_eq!(PacketHeader::decode(&encoded).unwrap(), hdr);
    }

    #[test]
    fn header_rejects_short_length_and_unknown_type() {
        let short = [0x04, 0x01, 0x00, 0x07, 0x00, 0x00, 0x01, 0x00];
        let err = PacketHeader::decode(&short).unwrap_err();
        assert_eq!(err.kind, SybaseErrorKind::Operational);

        let unknown = [0xEE, 0x01, 0x00, 0x08, 0x00, 0x00, 0x01, 0x00];
        let err2 = PacketHeader::decode(&unknown).unwrap_err();
        assert_eq!(err2.kind, SybaseErrorKind::Operational);
    }

    #[tokio::test]
    async fn multi_packet_split_coalesces_writes_and_sets_eom_last() {
        let payload: Vec<u8> = (0..1200).map(|i| (i % 251) as u8).collect();
        let mut writer = CountingWriter::new();
        write_tds_message(&mut writer, PacketType::Normal, &payload, 512)
            .await
            .unwrap();

        assert_eq!(writer.write_calls, 3);
        assert_eq!(writer.flush_calls, 1);

        let p1 = PacketHeader::decode(writer.bytes[0..8].try_into().unwrap()).unwrap();
        assert_eq!(p1.length, 512);
        assert_eq!(p1.status, STATUS_NORMAL);
        assert_eq!(p1.packet_number, 1);

        let p2 = PacketHeader::decode(writer.bytes[512..520].try_into().unwrap()).unwrap();
        assert_eq!(p2.length, 512);
        assert_eq!(p2.status, STATUS_NORMAL);
        assert_eq!(p2.packet_number, 2);

        let p3 = PacketHeader::decode(writer.bytes[1024..1032].try_into().unwrap()).unwrap();
        assert_eq!(p3.length, 200);
        assert_eq!(p3.status, STATUS_EOM);
        assert_eq!(p3.packet_number, 3);
        assert_eq!(writer.bytes.len(), 512 + 512 + 200);
    }

    #[tokio::test]
    async fn read_exact_bytes_crosses_packet_boundaries() {
        let payload: Vec<u8> = (0..700).map(|i| (i % 253) as u8).collect();
        let mut wire = Vec::new();
        write_tds_message(&mut wire, PacketType::Reply, &payload, 512)
            .await
            .unwrap();

        let mut reader = &wire[..];
        let mut stream = TdsPacketStream::new();
        let mut out = vec![0u8; 700];
        stream
            .read_exact_bytes(&mut reader, &mut out)
            .await
            .unwrap();
        assert_eq!(out, payload);
        assert!(stream.is_eom_consumed());
    }

    #[tokio::test]
    async fn empty_attention_payload_matches_attention_packet() {
        let mut wire = Vec::new();
        write_tds_message(&mut wire, PacketType::Attention, &[], 512)
            .await
            .unwrap();
        assert_eq!(wire.as_slice(), &encode_attention_packet());
        assert_eq!(wire.as_slice(), &[0x06, 0x01, 0x00, 0x08, 0, 0, 0, 0]);
    }

    #[tokio::test]
    async fn oversized_message_returns_protocol_error() {
        let payload = vec![0xAB; 600];
        let mut wire = Vec::new();
        write_tds_message(&mut wire, PacketType::Reply, &payload, 512)
            .await
            .unwrap();

        let mut reader = &wire[..];
        let mut stream = TdsPacketStream::new();
        let err = stream
            .read_full_message(&mut reader, 512)
            .await
            .unwrap_err();
        assert_eq!(err.kind, SybaseErrorKind::Operational);
    }

    #[tokio::test]
    async fn truncated_stream_returns_connection_failure() {
        let truncated = [0x04_u8, 0x01, 0x00, 0x20];
        let mut reader = &truncated[..];
        let mut stream = TdsPacketStream::new();
        let err = stream
            .read_full_message(&mut reader, DEFAULT_MAX_MESSAGE_BYTES)
            .await
            .unwrap_err();
        assert_eq!(err.kind, SybaseErrorKind::ConnectionFailure);
    }

    #[tokio::test]
    async fn reply_message_reassembly_and_optional_golden_fixture() {
        let fixture_path =
            Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/login_plain_server.bin");
        let wire = if fixture_path.exists() {
            std::fs::read(&fixture_path).expect("read login_plain_server.bin")
        } else {
            let mut synthetic = Vec::new();
            let body = [0xAD_u8, 0x09, 0x00, 0x05, 5, 0, 0, 0, 3, b'A', b'S', b'E'];
            write_tds_message(&mut synthetic, PacketType::Reply, &body, 512)
                .await
                .unwrap();
            synthetic
        };

        let mut reader = &wire[..];
        let mut stream = TdsPacketStream::new();
        let (packet_type, status, body) = stream
            .read_full_message(&mut reader, DEFAULT_MAX_MESSAGE_BYTES)
            .await
            .unwrap();
        assert_eq!(packet_type, PacketType::Reply);
        assert_ne!(status & STATUS_EOM, 0);
        assert!(!body.is_empty());
    }
}
