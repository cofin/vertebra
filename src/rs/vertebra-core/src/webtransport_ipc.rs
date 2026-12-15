//! Shared wire codecs for bridging HTTP/3 WebTransport sessions across SHM workers.

use bytes::{BufMut, Bytes, BytesMut};

/// Ingress -> worker WebTransport operation tags (`[op: u8][wt_conn_id: u64 LE]...`).
pub const WT_IN_OPEN: u8 = 1;
pub const WT_IN_BI_OPEN: u8 = 2;
pub const WT_IN_UNI_OPEN: u8 = 3;
pub const WT_IN_STREAM_DATA: u8 = 4;
pub const WT_IN_STREAM_RESET: u8 = 5;
pub const WT_IN_SERVER_BI_OPENED: u8 = 6;
pub const WT_IN_SERVER_UNI_OPENED: u8 = 7;
pub const WT_IN_DATAGRAM: u8 = 8;
pub const WT_IN_CLOSE: u8 = 9;

/// Flag set on `WT_IN_STREAM_DATA` / `WT_OUT_STREAM_DATA` when FIN is reached.
pub const WT_STREAM_FLAG_FIN: u8 = 1 << 0;

/// Worker -> ingress WebTransport record tags (`[kind: u8][len: u32 LE][payload...]`).
pub const WT_OUT_OPEN_BI: u8 = 1;
pub const WT_OUT_OPEN_UNI: u8 = 2;
pub const WT_OUT_STREAM_DATA: u8 = 3;
pub const WT_OUT_STREAM_RESET: u8 = 4;
pub const WT_OUT_STREAM_STOP_SENDING: u8 = 5;
pub const WT_OUT_DATAGRAM: u8 = 6;
pub const WT_OUT_CLOSE: u8 = 7;

/// Maximum permitted `WT_OUT_*` single record payload (16 MiB).
pub const WT_OUT_MAX_RECORD_BYTES: usize = 16 * 1024 * 1024;

/// Decoded ingress -> worker WebTransport operation.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum WtInboundOp<'a> {
    Open {
        wt_conn_id: u64,
        session_id: u64,
    },
    BiOpen {
        wt_conn_id: u64,
        stream_id: u64,
    },
    UniOpen {
        wt_conn_id: u64,
        stream_id: u64,
    },
    StreamData {
        wt_conn_id: u64,
        stream_id: u64,
        fin: bool,
        data: &'a [u8],
    },
    StreamReset {
        wt_conn_id: u64,
        stream_id: u64,
        error_code: u64,
    },
    ServerBiOpened {
        wt_conn_id: u64,
        req_seq_id: u64,
        stream_id: u64,
        ok: bool,
        error: &'a [u8],
    },
    ServerUniOpened {
        wt_conn_id: u64,
        req_seq_id: u64,
        stream_id: u64,
        ok: bool,
        error: &'a [u8],
    },
    Datagram {
        wt_conn_id: u64,
        payload: &'a [u8],
    },
    Close {
        wt_conn_id: u64,
        error_code: u32,
        reason: &'a [u8],
    },
}

/// Encode `WT_IN_OPEN`.
pub fn encode_wt_in_open(wt_conn_id: u64, session_id: u64) -> Bytes {
    let mut out = BytesMut::with_capacity(17);
    out.put_u8(WT_IN_OPEN);
    out.put_u64_le(wt_conn_id);
    out.put_u64_le(session_id);
    out.freeze()
}

/// Encode `WT_IN_BI_OPEN` or `WT_IN_UNI_OPEN`.
pub fn encode_wt_in_stream_open(op: u8, wt_conn_id: u64, stream_id: u64) -> Bytes {
    let mut out = BytesMut::with_capacity(17);
    out.put_u8(op);
    out.put_u64_le(wt_conn_id);
    out.put_u64_le(stream_id);
    out.freeze()
}

/// Encode `WT_IN_STREAM_DATA`.
pub fn encode_wt_in_stream_data(
    wt_conn_id: u64,
    stream_id: u64,
    fin: bool,
    payload: &[u8],
) -> Bytes {
    let mut out = BytesMut::with_capacity(18 + payload.len());
    out.put_u8(WT_IN_STREAM_DATA);
    out.put_u64_le(wt_conn_id);
    out.put_u64_le(stream_id);
    out.put_u8(if fin { WT_STREAM_FLAG_FIN } else { 0 });
    out.extend_from_slice(payload);
    out.freeze()
}

/// Encode `WT_IN_STREAM_RESET`.
pub fn encode_wt_in_stream_reset(wt_conn_id: u64, stream_id: u64, error_code: u64) -> Bytes {
    let mut out = BytesMut::with_capacity(25);
    out.put_u8(WT_IN_STREAM_RESET);
    out.put_u64_le(wt_conn_id);
    out.put_u64_le(stream_id);
    out.put_u64_le(error_code);
    out.freeze()
}

/// Encode `WT_IN_SERVER_BI_OPENED` or `WT_IN_SERVER_UNI_OPENED`.
pub fn encode_wt_in_server_stream_opened(
    op: u8,
    wt_conn_id: u64,
    req_seq_id: u64,
    stream_id: u64,
    ok: bool,
    error: &[u8],
) -> Bytes {
    let mut out = BytesMut::with_capacity(26 + error.len());
    out.put_u8(op);
    out.put_u64_le(wt_conn_id);
    out.put_u64_le(req_seq_id);
    out.put_u64_le(stream_id);
    out.put_u8(u8::from(ok));
    out.extend_from_slice(error);
    out.freeze()
}

/// Encode `WT_IN_DATAGRAM`.
pub fn encode_wt_in_datagram(wt_conn_id: u64, payload: &[u8]) -> Bytes {
    let mut out = BytesMut::with_capacity(9 + payload.len());
    out.put_u8(WT_IN_DATAGRAM);
    out.put_u64_le(wt_conn_id);
    out.extend_from_slice(payload);
    out.freeze()
}

/// Encode `WT_IN_CLOSE`.
pub fn encode_wt_in_close(wt_conn_id: u64, error_code: u32, reason: &[u8]) -> Bytes {
    let mut out = BytesMut::with_capacity(13 + reason.len());
    out.put_u8(WT_IN_CLOSE);
    out.put_u64_le(wt_conn_id);
    out.put_u32_le(error_code);
    out.extend_from_slice(reason);
    out.freeze()
}

/// Decode an ingress -> worker WebTransport operation body.
pub fn decode_wt_in_op(body: &[u8]) -> Option<WtInboundOp<'_>> {
    if body.len() < 9 {
        return None;
    }
    let op = body[0];
    let wt_conn_id = u64::from_le_bytes(body[1..9].try_into().ok()?);
    let rest = &body[9..];
    match op {
        WT_IN_OPEN => {
            if rest.len() != 8 {
                return None;
            }
            let session_id = u64::from_le_bytes(rest.try_into().ok()?);
            Some(WtInboundOp::Open {
                wt_conn_id,
                session_id,
            })
        }
        WT_IN_BI_OPEN => {
            if rest.len() != 8 {
                return None;
            }
            let stream_id = u64::from_le_bytes(rest.try_into().ok()?);
            Some(WtInboundOp::BiOpen {
                wt_conn_id,
                stream_id,
            })
        }
        WT_IN_UNI_OPEN => {
            if rest.len() != 8 {
                return None;
            }
            let stream_id = u64::from_le_bytes(rest.try_into().ok()?);
            Some(WtInboundOp::UniOpen {
                wt_conn_id,
                stream_id,
            })
        }
        WT_IN_STREAM_DATA => {
            if rest.len() < 9 {
                return None;
            }
            let stream_id = u64::from_le_bytes(rest[0..8].try_into().ok()?);
            let fin = (rest[8] & WT_STREAM_FLAG_FIN) != 0;
            Some(WtInboundOp::StreamData {
                wt_conn_id,
                stream_id,
                fin,
                data: &rest[9..],
            })
        }
        WT_IN_STREAM_RESET => {
            if rest.len() != 16 {
                return None;
            }
            let stream_id = u64::from_le_bytes(rest[0..8].try_into().ok()?);
            let error_code = u64::from_le_bytes(rest[8..16].try_into().ok()?);
            Some(WtInboundOp::StreamReset {
                wt_conn_id,
                stream_id,
                error_code,
            })
        }
        WT_IN_SERVER_BI_OPENED | WT_IN_SERVER_UNI_OPENED => {
            if rest.len() < 17 {
                return None;
            }
            let req_seq_id = u64::from_le_bytes(rest[0..8].try_into().ok()?);
            let stream_id = u64::from_le_bytes(rest[8..16].try_into().ok()?);
            let ok = rest[16] != 0;
            let error = &rest[17..];
            if op == WT_IN_SERVER_BI_OPENED {
                Some(WtInboundOp::ServerBiOpened {
                    wt_conn_id,
                    req_seq_id,
                    stream_id,
                    ok,
                    error,
                })
            } else {
                Some(WtInboundOp::ServerUniOpened {
                    wt_conn_id,
                    req_seq_id,
                    stream_id,
                    ok,
                    error,
                })
            }
        }
        WT_IN_DATAGRAM => Some(WtInboundOp::Datagram {
            wt_conn_id,
            payload: rest,
        }),
        WT_IN_CLOSE => {
            if rest.len() < 4 {
                return None;
            }
            let error_code = u32::from_le_bytes(rest[0..4].try_into().ok()?);
            Some(WtInboundOp::Close {
                wt_conn_id,
                error_code,
                reason: &rest[4..],
            })
        }
        _ => None,
    }
}

/// Decoded worker -> ingress WebTransport outbound record.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum WtOutboundRecord {
    OpenBi {
        req_seq_id: u64,
    },
    OpenUni {
        req_seq_id: u64,
    },
    StreamData {
        stream_id: u64,
        fin: bool,
        data: Bytes,
    },
    StreamReset {
        stream_id: u64,
        error_code: u64,
    },
    StreamStopSending {
        stream_id: u64,
        error_code: u64,
    },
    Datagram(Bytes),
    Close {
        error_code: u32,
        reason: String,
    },
}

fn encode_out_record(kind: u8, payload: &[u8]) -> Bytes {
    let mut out = BytesMut::with_capacity(5 + payload.len());
    out.put_u8(kind);
    out.put_u32_le(payload.len() as u32);
    out.extend_from_slice(payload);
    out.freeze()
}

/// Encode `WT_OUT_OPEN_BI` or `WT_OUT_OPEN_UNI`.
pub fn encode_wt_out_open_stream(kind: u8, req_seq_id: u64) -> Bytes {
    encode_out_record(kind, &req_seq_id.to_le_bytes())
}

/// Encode `WT_OUT_STREAM_DATA`.
pub fn encode_wt_out_stream_data(stream_id: u64, fin: bool, data: &[u8]) -> Bytes {
    let payload_len = 9 + data.len();
    let mut out = BytesMut::with_capacity(5 + payload_len);
    out.put_u8(WT_OUT_STREAM_DATA);
    out.put_u32_le(payload_len as u32);
    out.put_u64_le(stream_id);
    out.put_u8(if fin { WT_STREAM_FLAG_FIN } else { 0 });
    out.extend_from_slice(data);
    out.freeze()
}

/// Encode `WT_OUT_STREAM_RESET` or `WT_OUT_STREAM_STOP_SENDING`.
pub fn encode_wt_out_stream_control(kind: u8, stream_id: u64, error_code: u64) -> Bytes {
    let mut out = BytesMut::with_capacity(21);
    out.put_u8(kind);
    out.put_u32_le(16);
    out.put_u64_le(stream_id);
    out.put_u64_le(error_code);
    out.freeze()
}

/// Encode `WT_OUT_DATAGRAM`.
pub fn encode_wt_out_datagram(data: &[u8]) -> Bytes {
    encode_out_record(WT_OUT_DATAGRAM, data)
}

/// Encode `WT_OUT_CLOSE`.
pub fn encode_wt_out_close(error_code: u32, reason: &str) -> Bytes {
    let reason_bytes = reason.as_bytes();
    let payload_len = 4 + reason_bytes.len();
    let mut out = BytesMut::with_capacity(5 + payload_len);
    out.put_u8(WT_OUT_CLOSE);
    out.put_u32_le(payload_len as u32);
    out.put_u32_le(error_code);
    out.extend_from_slice(reason_bytes);
    out.freeze()
}

/// Outcome of calling [`WtOutFrameDecoder::next_record`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum WtOutDecode {
    Record(WtOutboundRecord),
    NeedMore,
    Malformed,
}

/// Incremental decoder for worker -> ingress `WT_OUT_*` records across arbitrary `VRE2` chunk splits.
#[derive(Default)]
pub struct WtOutFrameDecoder {
    buf: Vec<u8>,
}

impl WtOutFrameDecoder {
    pub fn push(&mut self, chunk: &[u8]) {
        self.buf.extend_from_slice(chunk);
    }

    pub fn next_record(&mut self) -> WtOutDecode {
        if self.buf.len() < 5 {
            return WtOutDecode::NeedMore;
        }
        let kind = self.buf[0];
        let payload_len =
            u32::from_le_bytes([self.buf[1], self.buf[2], self.buf[3], self.buf[4]]) as usize;
        if payload_len > WT_OUT_MAX_RECORD_BYTES {
            return WtOutDecode::Malformed;
        }
        let Some(end) = 5usize.checked_add(payload_len) else {
            return WtOutDecode::Malformed;
        };
        if self.buf.len() < end {
            return WtOutDecode::NeedMore;
        }

        let payload = &self.buf[5..end];
        let decoded = match kind {
            WT_OUT_OPEN_BI => {
                if payload.len() != 8 {
                    None
                } else {
                    Some(WtOutboundRecord::OpenBi {
                        req_seq_id: u64::from_le_bytes(payload.try_into().unwrap()),
                    })
                }
            }
            WT_OUT_OPEN_UNI => {
                if payload.len() != 8 {
                    None
                } else {
                    Some(WtOutboundRecord::OpenUni {
                        req_seq_id: u64::from_le_bytes(payload.try_into().unwrap()),
                    })
                }
            }
            WT_OUT_STREAM_DATA => {
                if payload.len() < 9 {
                    None
                } else {
                    let stream_id = u64::from_le_bytes(payload[0..8].try_into().unwrap());
                    let fin = (payload[8] & WT_STREAM_FLAG_FIN) != 0;
                    let data = Bytes::copy_from_slice(&payload[9..]);
                    Some(WtOutboundRecord::StreamData {
                        stream_id,
                        fin,
                        data,
                    })
                }
            }
            WT_OUT_STREAM_RESET => {
                if payload.len() != 16 {
                    None
                } else {
                    let stream_id = u64::from_le_bytes(payload[0..8].try_into().unwrap());
                    let error_code = u64::from_le_bytes(payload[8..16].try_into().unwrap());
                    Some(WtOutboundRecord::StreamReset {
                        stream_id,
                        error_code,
                    })
                }
            }
            WT_OUT_STREAM_STOP_SENDING => {
                if payload.len() != 16 {
                    None
                } else {
                    let stream_id = u64::from_le_bytes(payload[0..8].try_into().unwrap());
                    let error_code = u64::from_le_bytes(payload[8..16].try_into().unwrap());
                    Some(WtOutboundRecord::StreamStopSending {
                        stream_id,
                        error_code,
                    })
                }
            }
            WT_OUT_DATAGRAM => Some(WtOutboundRecord::Datagram(Bytes::copy_from_slice(payload))),
            WT_OUT_CLOSE => {
                if payload.len() < 4 {
                    None
                } else {
                    let error_code = u32::from_le_bytes(payload[0..4].try_into().unwrap());
                    let reason = String::from_utf8_lossy(&payload[4..]).into_owned();
                    Some(WtOutboundRecord::Close { error_code, reason })
                }
            }
            _ => None,
        };
        self.buf.drain(..end);
        match decoded {
            Some(rec) => WtOutDecode::Record(rec),
            None => WtOutDecode::Malformed,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn inbound_op_roundtrip_all_variants() {
        let open = encode_wt_in_open(11, 4);
        assert_eq!(
            decode_wt_in_op(&open),
            Some(WtInboundOp::Open {
                wt_conn_id: 11,
                session_id: 4,
            })
        );

        let bi = encode_wt_in_stream_open(WT_IN_BI_OPEN, 11, 8);
        assert_eq!(
            decode_wt_in_op(&bi),
            Some(WtInboundOp::BiOpen {
                wt_conn_id: 11,
                stream_id: 8,
            })
        );

        let uni = encode_wt_in_stream_open(WT_IN_UNI_OPEN, 11, 10);
        assert_eq!(
            decode_wt_in_op(&uni),
            Some(WtInboundOp::UniOpen {
                wt_conn_id: 11,
                stream_id: 10,
            })
        );

        let data = encode_wt_in_stream_data(11, 8, true, b"hello");
        assert_eq!(
            decode_wt_in_op(&data),
            Some(WtInboundOp::StreamData {
                wt_conn_id: 11,
                stream_id: 8,
                fin: true,
                data: b"hello",
            })
        );

        let rst = encode_wt_in_stream_reset(11, 10, 42);
        assert_eq!(
            decode_wt_in_op(&rst),
            Some(WtInboundOp::StreamReset {
                wt_conn_id: 11,
                stream_id: 10,
                error_code: 42,
            })
        );

        let srv_bi = encode_wt_in_server_stream_opened(WT_IN_SERVER_BI_OPENED, 11, 3, 9, true, b"");
        assert_eq!(
            decode_wt_in_op(&srv_bi),
            Some(WtInboundOp::ServerBiOpened {
                wt_conn_id: 11,
                req_seq_id: 3,
                stream_id: 9,
                ok: true,
                error: b"",
            })
        );

        let srv_uni =
            encode_wt_in_server_stream_opened(WT_IN_SERVER_UNI_OPENED, 11, 4, 15, false, b"closed");
        assert_eq!(
            decode_wt_in_op(&srv_uni),
            Some(WtInboundOp::ServerUniOpened {
                wt_conn_id: 11,
                req_seq_id: 4,
                stream_id: 15,
                ok: false,
                error: b"closed",
            })
        );

        let dg = encode_wt_in_datagram(11, b"pulse");
        assert_eq!(
            decode_wt_in_op(&dg),
            Some(WtInboundOp::Datagram {
                wt_conn_id: 11,
                payload: b"pulse",
            })
        );

        let close = encode_wt_in_close(11, 1000, b"done");
        assert_eq!(
            decode_wt_in_op(&close),
            Some(WtInboundOp::Close {
                wt_conn_id: 11,
                error_code: 1000,
                reason: b"done",
            })
        );
    }

    #[test]
    fn outbound_decoder_reassembles_byte_by_byte() {
        let mut wire = Vec::new();
        wire.extend_from_slice(&encode_wt_out_open_stream(WT_OUT_OPEN_BI, 1));
        wire.extend_from_slice(&encode_wt_out_open_stream(WT_OUT_OPEN_UNI, 2));
        wire.extend_from_slice(&encode_wt_out_stream_data(9, true, b"abc"));
        wire.extend_from_slice(&encode_wt_out_stream_control(WT_OUT_STREAM_RESET, 11, 7));
        wire.extend_from_slice(&encode_wt_out_stream_control(
            WT_OUT_STREAM_STOP_SENDING,
            10,
            8,
        ));
        wire.extend_from_slice(&encode_wt_out_datagram(b"dg"));
        wire.extend_from_slice(&encode_wt_out_close(404, "missing"));

        let mut decoder = WtOutFrameDecoder::default();
        let mut decoded = Vec::new();
        for b in wire {
            decoder.push(&[b]);
            while let WtOutDecode::Record(rec) = decoder.next_record() {
                decoded.push(rec);
            }
        }
        assert_eq!(
            decoded,
            vec![
                WtOutboundRecord::OpenBi { req_seq_id: 1 },
                WtOutboundRecord::OpenUni { req_seq_id: 2 },
                WtOutboundRecord::StreamData {
                    stream_id: 9,
                    fin: true,
                    data: Bytes::from_static(b"abc"),
                },
                WtOutboundRecord::StreamReset {
                    stream_id: 11,
                    error_code: 7,
                },
                WtOutboundRecord::StreamStopSending {
                    stream_id: 10,
                    error_code: 8,
                },
                WtOutboundRecord::Datagram(Bytes::from_static(b"dg")),
                WtOutboundRecord::Close {
                    error_code: 404,
                    reason: "missing".to_string(),
                },
            ]
        );
    }
}
