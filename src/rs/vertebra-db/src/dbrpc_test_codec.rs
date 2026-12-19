//! Shared DBRPC MessagePack request/response test codec for broker pinning test suites.
//!
//! Enabled only under the opt-in `test-support` feature (intended for `[dev-dependencies]`).

use vertebra_core::dbrpc::{DBRPC_VERSION, DbRpcHeader, DbRpcOp};

/// Encode an unsigned integer in MessagePack wire format.
pub fn mp_write_u64(buf: &mut Vec<u8>, v: u64) {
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

/// Encode an optional UTF-8 string in MessagePack wire format (`nil` or `fixstr`/`str8`/`str16`).
pub fn mp_write_opt_str(buf: &mut Vec<u8>, val: Option<&str>) {
    match val {
        None => buf.push(0xc0),
        Some(s) => {
            let b = s.as_bytes();
            if b.len() <= 31 {
                buf.push(0xa0 | (b.len() as u8));
            } else if b.len() <= usize::from(u8::MAX) {
                buf.push(0xd9);
                buf.push(b.len() as u8);
            } else {
                buf.push(0xda);
                buf.extend_from_slice(&(b.len() as u16).to_be_bytes());
            }
            buf.extend_from_slice(b);
        }
    }
}

/// Encode a 23-byte-prefixed DBRPC request frame with positional `u64` parameters.
#[must_use]
pub fn encode_request_frame_with_params(
    op: DbRpcOp,
    request_id: u64,
    lease_slot: u32,
    lease_generation: u64,
    sql: Option<&str>,
    params: &[u64],
    savepoint: Option<&str>,
) -> Vec<u8> {
    let mut out = DbRpcHeader::new(op, request_id, lease_slot, lease_generation)
        .encode()
        .to_vec();
    out.push(0x99);
    mp_write_u64(&mut out, u64::from(DBRPC_VERSION));
    mp_write_u64(&mut out, u64::from(op as u8));
    mp_write_u64(&mut out, request_id);
    mp_write_u64(&mut out, u64::from(lease_slot));
    mp_write_u64(&mut out, lease_generation);
    mp_write_opt_str(&mut out, sql);
    assert!(
        params.len() <= 15,
        "test helper supports up to 15 positional params"
    );
    out.push(0x90 | (params.len() as u8));
    for p in params {
        mp_write_u64(&mut out, *p);
    }
    mp_write_opt_str(&mut out, savepoint);
    mp_write_u64(&mut out, 0);
    out
}

/// Encode a 23-byte-prefixed DBRPC request frame with no bound parameters.
#[must_use]
pub fn encode_request_frame(
    op: DbRpcOp,
    request_id: u64,
    lease_slot: u32,
    lease_generation: u64,
    sql: Option<&str>,
    savepoint: Option<&str>,
) -> Vec<u8> {
    encode_request_frame_with_params(
        op,
        request_id,
        lease_slot,
        lease_generation,
        sql,
        &[],
        savepoint,
    )
}

/// Decode a MessagePack unsigned integer at `*pos`, advancing `*pos`.
pub fn decode_mp_u64(src: &[u8], pos: &mut usize) -> u64 {
    let tag = src[*pos];
    *pos += 1;
    match tag {
        0x00..=0x7f => u64::from(tag),
        0xcc => {
            let v = src[*pos];
            *pos += 1;
            u64::from(v)
        }
        0xcd => {
            let v = u16::from_be_bytes([src[*pos], src[*pos + 1]]);
            *pos += 2;
            u64::from(v)
        }
        0xce => {
            let v = u32::from_be_bytes([src[*pos], src[*pos + 1], src[*pos + 2], src[*pos + 3]]);
            *pos += 4;
            u64::from(v)
        }
        0xcf => {
            let v = u64::from_be_bytes(src[*pos..*pos + 8].try_into().unwrap());
            *pos += 8;
            v
        }
        other => panic!("unexpected u64 msgpack tag 0x{other:02x}"),
    }
}

/// Decode a MessagePack signed or unsigned integer as `i64` at `*pos`, advancing `*pos`.
pub fn decode_mp_i64(src: &[u8], pos: &mut usize) -> i64 {
    let tag = src[*pos];
    *pos += 1;
    match tag {
        0x00..=0x7f => i64::from(tag),
        0xe0..=0xff => i64::from(tag as i8),
        0xcc => {
            let v = src[*pos];
            *pos += 1;
            i64::from(v)
        }
        0xcd => {
            let v = u16::from_be_bytes([src[*pos], src[*pos + 1]]);
            *pos += 2;
            i64::from(v)
        }
        0xce => {
            let v = u32::from_be_bytes([src[*pos], src[*pos + 1], src[*pos + 2], src[*pos + 3]]);
            *pos += 4;
            i64::from(v)
        }
        0xcf => {
            let v = u64::from_be_bytes(src[*pos..*pos + 8].try_into().unwrap());
            *pos += 8;
            i64::try_from(v).unwrap()
        }
        0xd0 => {
            let v = src[*pos] as i8;
            *pos += 1;
            i64::from(v)
        }
        0xd1 => {
            let v = i16::from_be_bytes([src[*pos], src[*pos + 1]]);
            *pos += 2;
            i64::from(v)
        }
        0xd2 => {
            let v = i32::from_be_bytes([src[*pos], src[*pos + 1], src[*pos + 2], src[*pos + 3]]);
            *pos += 4;
            i64::from(v)
        }
        0xd3 => {
            let v = i64::from_be_bytes(src[*pos..*pos + 8].try_into().unwrap());
            *pos += 8;
            v
        }
        other => panic!("unexpected i64 msgpack tag 0x{other:02x}"),
    }
}

/// Skip a single MessagePack value at `*pos`, advancing `*pos`.
pub fn skip_mp_val(src: &[u8], pos: &mut usize) {
    let tag = src[*pos];
    *pos += 1;
    match tag {
        0x00..=0x7f | 0xc0 | 0xc2 | 0xc3 | 0xe0..=0xff => {}
        0x80..=0x8f => {
            for _ in 0..(tag & 0x0f) {
                skip_mp_val(src, pos);
                skip_mp_val(src, pos);
            }
        }
        0x90..=0x9f => {
            for _ in 0..(tag & 0x0f) {
                skip_mp_val(src, pos);
            }
        }
        0xa0..=0xbf => *pos += usize::from(tag & 0x1f),
        0xc4 => {
            let len = usize::from(src[*pos]);
            *pos += 1 + len;
        }
        0xc5 => {
            let len = usize::from(u16::from_be_bytes([src[*pos], src[*pos + 1]]));
            *pos += 2 + len;
        }
        0xc6 => {
            let len = u32::from_be_bytes([src[*pos], src[*pos + 1], src[*pos + 2], src[*pos + 3]])
                as usize;
            *pos += 4 + len;
        }
        0xca => *pos += 4,
        0xcb => *pos += 8,
        0xcc | 0xd0 => *pos += 1,
        0xcd | 0xd1 => *pos += 2,
        0xce | 0xd2 => *pos += 4,
        0xcf | 0xd3 => *pos += 8,
        0xd9 => {
            let len = usize::from(src[*pos]);
            *pos += 1 + len;
        }
        0xda => {
            let len = usize::from(u16::from_be_bytes([src[*pos], src[*pos + 1]]));
            *pos += 2 + len;
        }
        0xdb => {
            let len = u32::from_be_bytes([src[*pos], src[*pos + 1], src[*pos + 2], src[*pos + 3]])
                as usize;
            *pos += 4 + len;
        }
        0xdc => {
            let count = usize::from(u16::from_be_bytes([src[*pos], src[*pos + 1]]));
            *pos += 2;
            for _ in 0..count {
                skip_mp_val(src, pos);
            }
        }
        0xdd => {
            let count = u32::from_be_bytes([src[*pos], src[*pos + 1], src[*pos + 2], src[*pos + 3]])
                as usize;
            *pos += 4;
            for _ in 0..count {
                skip_mp_val(src, pos);
            }
        }
        other => panic!("unexpected msgpack tag 0x{other:02x}"),
    }
}

/// Decode an optional MessagePack string at `*pos`, advancing `*pos`.
pub fn decode_mp_opt_str(src: &[u8], pos: &mut usize) -> Option<String> {
    let tag = src[*pos];
    *pos += 1;
    match tag {
        0xc0 => None,
        0xa0..=0xbf => {
            let len = usize::from(tag & 0x1f);
            let s = String::from_utf8(src[*pos..*pos + len].to_vec()).unwrap();
            *pos += len;
            Some(s)
        }
        0xd9 => {
            let len = usize::from(src[*pos]);
            *pos += 1;
            let s = String::from_utf8(src[*pos..*pos + len].to_vec()).unwrap();
            *pos += len;
            Some(s)
        }
        0xda => {
            let len = usize::from(u16::from_be_bytes([src[*pos], src[*pos + 1]]));
            *pos += 2;
            let s = String::from_utf8(src[*pos..*pos + len].to_vec()).unwrap();
            *pos += len;
            Some(s)
        }
        other => panic!("unexpected str msgpack tag 0x{other:02x}"),
    }
}

/// Decoded summary of a 9-element DBRPC MessagePack response frame.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DecodedResponse {
    pub status: u64,
    pub arrow_shm: Option<String>,
    pub err_msg: Option<String>,
}

/// Decode status, optional Arrow SHM segment name, and optional error message from a response frame.
#[must_use]
pub fn decode_response(frame: &[u8]) -> DecodedResponse {
    assert_eq!(frame[0], 0x99);
    let mut pos = 1;
    let _req_id = decode_mp_u64(frame, &mut pos);
    let status = decode_mp_u64(frame, &mut pos);
    skip_mp_val(frame, &mut pos);
    skip_mp_val(frame, &mut pos);
    skip_mp_val(frame, &mut pos);
    let arrow_shm = decode_mp_opt_str(frame, &mut pos);
    skip_mp_val(frame, &mut pos);
    let _err_cls = decode_mp_opt_str(frame, &mut pos);
    let err_msg = decode_mp_opt_str(frame, &mut pos);
    DecodedResponse {
        status,
        arrow_shm,
        err_msg,
    }
}

/// Decode `(status, err_msg)` from a DBRPC response frame.
#[must_use]
pub fn decode_response_status(frame: &[u8]) -> (u64, Option<String>) {
    let resp = decode_response(frame);
    (resp.status, resp.err_msg)
}

/// Decode a compact inline single-`i64`-column result set from a DBRPC response frame.
#[must_use]
pub fn decode_single_int_rows(frame: &[u8]) -> Vec<i64> {
    assert_eq!(frame[0], 0x99);
    let mut pos = 1;
    let _req_id = decode_mp_u64(frame, &mut pos);
    let status = decode_mp_u64(frame, &mut pos);
    assert_eq!(status, 0, "expected ok response");
    skip_mp_val(frame, &mut pos);
    skip_mp_val(frame, &mut pos);
    let rows_tag = frame[pos];
    pos += 1;
    let row_count = match rows_tag {
        0x90..=0x9f => usize::from(rows_tag & 0x0f),
        0xdc => {
            let count = usize::from(u16::from_be_bytes([frame[pos], frame[pos + 1]]));
            pos += 2;
            count
        }
        other => panic!("expected compact rows array, got 0x{other:02x}"),
    };
    let mut out = Vec::with_capacity(row_count);
    for _ in 0..row_count {
        let row_tag = frame[pos];
        pos += 1;
        assert_eq!(row_tag, 0x91, "expected 1-column row");
        out.push(decode_mp_i64(frame, &mut pos));
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn request_frame_roundtrip_header_and_params() {
        let frame = encode_request_frame_with_params(
            DbRpcOp::Execute,
            17,
            3,
            9,
            Some("SELECT ?"),
            &[42, 300],
            None,
        );
        let hdr = DbRpcHeader::decode(&frame[..23]).expect("header");
        assert_eq!(hdr.op, DbRpcOp::Execute);
        assert_eq!(hdr.request_id, 17);
        assert_eq!(hdr.lease_slot, 3);
        assert_eq!(hdr.lease_generation, 9);
    }
}
