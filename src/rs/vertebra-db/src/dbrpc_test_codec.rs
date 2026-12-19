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

/// Encode a 23-byte-prefixed DBRPC v2 request frame with positional `u64` parameters.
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
    encode_request_frame_with_chunk_rows(
        op,
        request_id,
        lease_slot,
        lease_generation,
        sql,
        if params.is_empty() {
            None
        } else {
            Some(params)
        },
        savepoint,
        0,
    )
}

/// Encode a 23-byte-prefixed DBRPC v2 request frame with optional positional `u64` parameters and `chunk_rows`.
#[must_use]
#[allow(
    clippy::too_many_arguments,
    reason = "mirrors DBRPC v2 positional wire fields"
)]
pub fn encode_request_frame_with_chunk_rows(
    op: DbRpcOp,
    request_id: u64,
    lease_slot: u32,
    lease_generation: u64,
    sql: Option<&str>,
    params: Option<&[u64]>,
    savepoint: Option<&str>,
    chunk_rows: u64,
) -> Vec<u8> {
    let mut out = DbRpcHeader::new(op, request_id, lease_slot, lease_generation)
        .encode()
        .to_vec();
    out.push(0x9a);
    mp_write_u64(&mut out, u64::from(DBRPC_VERSION));
    mp_write_u64(&mut out, u64::from(op as u8));
    mp_write_u64(&mut out, request_id);
    mp_write_u64(&mut out, u64::from(lease_slot));
    mp_write_u64(&mut out, lease_generation);
    mp_write_opt_str(&mut out, sql);
    match params {
        None => out.push(0xc0),
        Some(slice) => {
            assert!(
                slice.len() <= 15,
                "test helper supports up to 15 positional params"
            );
            out.push(0x90 | (slice.len() as u8));
            for p in slice {
                mp_write_u64(&mut out, *p);
            }
        }
    }
    mp_write_opt_str(&mut out, savepoint);
    mp_write_u64(&mut out, chunk_rows);
    out.push(0xc0);
    out
}

/// Encode a 23-byte-prefixed DBRPC v2 request frame with named `u64` parameters (`params = nil`).
#[must_use]
#[allow(
    clippy::too_many_arguments,
    reason = "mirrors DBRPC v2 positional wire fields"
)]
pub fn encode_request_frame_with_named_params(
    op: DbRpcOp,
    request_id: u64,
    lease_slot: u32,
    lease_generation: u64,
    sql: Option<&str>,
    named_params: &[(&str, u64)],
    savepoint: Option<&str>,
    chunk_rows: u64,
) -> Vec<u8> {
    let mut out = DbRpcHeader::new(op, request_id, lease_slot, lease_generation)
        .encode()
        .to_vec();
    out.push(0x9a);
    mp_write_u64(&mut out, u64::from(DBRPC_VERSION));
    mp_write_u64(&mut out, u64::from(op as u8));
    mp_write_u64(&mut out, request_id);
    mp_write_u64(&mut out, u64::from(lease_slot));
    mp_write_u64(&mut out, lease_generation);
    mp_write_opt_str(&mut out, sql);
    out.push(0xc0);
    mp_write_opt_str(&mut out, savepoint);
    mp_write_u64(&mut out, chunk_rows);
    assert!(
        named_params.len() <= 15,
        "test helper supports up to 15 named params"
    );
    out.push(0x80 | (named_params.len() as u8));
    for (k, v) in named_params {
        mp_write_opt_str(&mut out, Some(k));
        mp_write_u64(&mut out, *v);
    }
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

/// Decode a MessagePack boolean at `*pos`, advancing `*pos`.
pub fn decode_mp_bool(src: &[u8], pos: &mut usize) -> bool {
    let tag = src[*pos];
    *pos += 1;
    match tag {
        0xc2 => false,
        0xc3 => true,
        other => panic!("unexpected bool msgpack tag 0x{other:02x}"),
    }
}

/// Decoded summary of a 12-element DBRPC v2 MessagePack response frame.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DecodedResponse {
    pub request_id: u64,
    pub status: u64,
    pub rowcount: i64,
    pub arrow_shm: Option<String>,
    pub err_class: Option<String>,
    pub err_msg: Option<String>,
    pub version: u16,
    pub has_more: bool,
    pub sqlstate: Option<String>,
}

/// Decode status, metadata, optional Arrow SHM segment name, and error fields from a v2 response frame.
#[must_use]
pub fn decode_response(frame: &[u8]) -> DecodedResponse {
    assert_eq!(
        frame[0], 0x9c,
        "expected 12-element DBRPC v2 response array"
    );
    let mut pos = 1;
    let request_id = decode_mp_u64(frame, &mut pos);
    let status = decode_mp_u64(frame, &mut pos);
    let rowcount = decode_mp_i64(frame, &mut pos);
    skip_mp_val(frame, &mut pos);
    skip_mp_val(frame, &mut pos);
    let arrow_shm = decode_mp_opt_str(frame, &mut pos);
    skip_mp_val(frame, &mut pos);
    let err_class = decode_mp_opt_str(frame, &mut pos);
    let err_msg = decode_mp_opt_str(frame, &mut pos);
    let version = u16::try_from(decode_mp_u64(frame, &mut pos)).expect("u16 version");
    let has_more = decode_mp_bool(frame, &mut pos);
    let sqlstate = decode_mp_opt_str(frame, &mut pos);
    assert_eq!(pos, frame.len(), "trailing bytes after DBRPC v2 response");
    DecodedResponse {
        request_id,
        status,
        rowcount,
        arrow_shm,
        err_class,
        err_msg,
        version,
        has_more,
        sqlstate,
    }
}

/// Decode `(status, err_msg)` from a DBRPC v2 response frame.
#[must_use]
pub fn decode_response_status(frame: &[u8]) -> (u64, Option<String>) {
    let resp = decode_response(frame);
    (resp.status, resp.err_msg)
}

/// Decode a compact inline single-`i64`-column result set from a DBRPC v2 response frame.
#[must_use]
pub fn decode_single_int_rows(frame: &[u8]) -> Vec<i64> {
    assert_eq!(
        frame[0], 0x9c,
        "expected 12-element DBRPC v2 response array"
    );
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

/// Configuration for the shared broker contract test harnesses.
#[cfg(feature = "broker")]
#[derive(Debug, Clone, Copy)]
pub struct BrokerContractOptions {
    pub supports_named_params: bool,
    pub supports_savepoints: bool,
    pub supports_release_savepoint: bool,
    pub probe_sql: &'static str,
}

#[cfg(feature = "broker")]
impl Default for BrokerContractOptions {
    fn default() -> Self {
        Self {
            supports_named_params: false,
            supports_savepoints: true,
            supports_release_savepoint: true,
            probe_sql: "SELECT 1",
        }
    }
}

/// Canonical PEP 249 and Vertebra native error classes permitted in DBRPC v2 error responses.
#[cfg(feature = "broker")]
pub const CANONICAL_ERROR_CLASSES: &[&str] = &[
    "DatabaseError",
    "DataError",
    "IntegrityError",
    "OperationalError",
    "ProgrammingError",
    "InterfaceError",
    "NotSupportedError",
    "QueryCancelledError",
    "SerializationFailure",
    "ConnectionFailure",
    "PoolExhaustedError",
    "InternalError",
    "NotFoundError",
];

/// Shared DBRPC v2 wire contract assertions runnable against any [`crate::BrokerPoolBackend`].
#[cfg(feature = "broker")]
pub fn assert_broker_v2_wire_contract<B: crate::BrokerPoolBackend>(
    backend: &B,
    pool_id: u64,
    opts: &BrokerContractOptions,
) {
    // 1. Legacy v1 header rejected before touching pool.
    let mut v1_frame =
        encode_request_frame(DbRpcOp::Execute, 9001, 0, 1, Some(opts.probe_sql), None);
    v1_frame[0..2].copy_from_slice(&1u16.to_le_bytes());
    assert!(
        backend.execute(pool_id, &v1_frame).is_err(),
        "v1 frame must be rejected before pool dispatch"
    );

    // 2. Trailing bytes rejected before touching pool.
    let mut trailing =
        encode_request_frame(DbRpcOp::Execute, 9002, 0, 1, Some(opts.probe_sql), None);
    trailing.push(0x00);
    assert!(
        backend.execute(pool_id, &trailing).is_err(),
        "trailing bytes must be rejected before pool dispatch"
    );

    // 3. Mismatched lease_slot between header and body rejected before touching pool.
    let mut mismatched =
        encode_request_frame(DbRpcOp::Execute, 9003, 0, 1, Some(opts.probe_sql), None);
    mismatched[11..15].copy_from_slice(&7u32.to_le_bytes());
    assert!(
        backend.execute(pool_id, &mismatched).is_err(),
        "mismatched header lease_slot must be rejected"
    );

    // 4. ROLLBACK (op 5) rejects savepoint names.
    let rb_named = backend
        .execute(
            pool_id,
            &encode_request_frame(DbRpcOp::Rollback, 9004, 0, 1, None, Some("sp_bad")),
        )
        .expect("rollback with savepoint returns encoded error frame");
    let rb_resp = decode_response(&rb_named);
    assert_eq!(rb_resp.status, 1);
    assert_eq!(rb_resp.version, DBRPC_VERSION);
    assert_eq!(rb_resp.request_id, 9004);
    assert_eq!(rb_resp.err_class.as_deref(), Some("ProgrammingError"));

    // 5. Malformed savepoint names rejected on SAVEPOINT / RELEASE_SAVEPOINT / ROLLBACK_TO_SAVEPOINT.
    if opts.supports_savepoints {
        for (idx, op) in [
            DbRpcOp::Savepoint,
            DbRpcOp::ReleaseSavepoint,
            DbRpcOp::RollbackToSavepoint,
        ]
        .into_iter()
        .enumerate()
        {
            for (bad_idx, bad_name) in ["", " sp1", "sp1 ", "1bad", "sp;DROP TABLE x"]
                .into_iter()
                .enumerate()
            {
                let req_id = 9100 + (idx as u64) * 10 + bad_idx as u64;
                let raw = backend
                    .execute(
                        pool_id,
                        &encode_request_frame(op, req_id, 0, 1, None, Some(bad_name)),
                    )
                    .expect("malformed savepoint returns encoded error frame");
                let resp = decode_response(&raw);
                assert_eq!(resp.status, 1);
                assert_eq!(resp.version, DBRPC_VERSION);
                assert_eq!(resp.request_id, req_id);
                assert_eq!(resp.err_class.as_deref(), Some("ProgrammingError"));
            }
        }
    }

    // 6. Named params rejected with NotSupportedError when unsupported.
    if !opts.supports_named_params {
        let raw = backend
            .execute(
                pool_id,
                &encode_request_frame_with_named_params(
                    DbRpcOp::Execute,
                    9200,
                    0,
                    1,
                    Some(opts.probe_sql),
                    &[("a", 1)],
                    None,
                    0,
                ),
            )
            .expect("unsupported named_params returns encoded error frame");
        let resp = decode_response(&raw);
        assert_eq!(resp.status, 1);
        assert_eq!(resp.version, DBRPC_VERSION);
        assert_eq!(resp.request_id, 9200);
        assert_eq!(resp.err_class.as_deref(), Some("NotSupportedError"));
    }

    // 7. CLOSE (op 9) releases cursor resources without closing the pool.
    let close_raw = backend
        .execute(
            pool_id,
            &encode_request_frame(DbRpcOp::Close, 9300, 0, 1, None, None),
        )
        .expect("cursor close");
    let close_resp = decode_response(&close_raw);
    assert_eq!(close_resp.status, 0);
    assert_eq!(close_resp.version, DBRPC_VERSION);
    assert_eq!(close_resp.request_id, 9300);

    // 8. Pool remains usable after CLOSE.
    let after_close = backend
        .execute(
            pool_id,
            &encode_request_frame(DbRpcOp::Execute, 9301, 0, 0, Some(opts.probe_sql), None),
        )
        .expect("execute after cursor close");
    let after_resp = decode_response(&after_close);
    assert_eq!(after_resp.status, 0);
    assert_eq!(after_resp.version, DBRPC_VERSION);
    assert_eq!(after_resp.request_id, 9301);
}

/// Shared DBRPC v2 transaction lifecycle and generation fencing assertions runnable against any
/// [`crate::BrokerPoolBackend`].
#[cfg(feature = "broker")]
pub fn assert_broker_tx_pinning_contract<B: crate::BrokerPoolBackend>(
    backend: &B,
    pool_id: u64,
    opts: &BrokerContractOptions,
) {
    // 1. Begin with gen=0 must be rejected.
    assert!(
        backend
            .execute(
                pool_id,
                &encode_request_frame(DbRpcOp::Begin, 8001, 0, 0, None, None),
            )
            .is_err(),
        "BEGIN with lease_generation=0 must be rejected"
    );

    // 2. Idle Rollback(None) succeeds cleanly.
    let idle_rb = decode_response(
        &backend
            .execute(
                pool_id,
                &encode_request_frame(DbRpcOp::Rollback, 8002, 0, 1, None, None),
            )
            .expect("idle rollback"),
    );
    assert_eq!(idle_rb.status, 0);

    // 3. Idle Commit, Savepoint, RollbackToSavepoint fail with canonical PEP 249 error classes.
    for (req_id, op, sp) in [
        (8003, DbRpcOp::Commit, None),
        (8004, DbRpcOp::Savepoint, Some("sp_idle")),
        (8005, DbRpcOp::RollbackToSavepoint, Some("sp_idle")),
    ] {
        let resp = decode_response(
            &backend
                .execute(pool_id, &encode_request_frame(op, req_id, 0, 1, None, sp))
                .expect("idle op error frame"),
        );
        assert_eq!(resp.status, 1, "idle {op:?} must fail");
        assert_eq!(resp.request_id, req_id);
        let cls = resp.err_class.as_deref().unwrap_or("");
        assert!(
            CANONICAL_ERROR_CLASSES.contains(&cls),
            "expected canonical PEP 249 error class for idle {op:?}, got {cls:?}"
        );
    }

    // 4. Full pinned lifecycle: BEGIN -> EXECUTE -> SAVEPOINT -> ROLLBACK_TO_SAVEPOINT -> RELEASE_SAVEPOINT -> COMMIT.
    let b1 = decode_response(
        &backend
            .execute(
                pool_id,
                &encode_request_frame(DbRpcOp::Begin, 8010, 0, 2, None, None),
            )
            .expect("begin"),
    );
    assert_eq!(b1.status, 0);

    let e1 = decode_response(
        &backend
            .execute(
                pool_id,
                &encode_request_frame(DbRpcOp::Execute, 8011, 0, 2, Some(opts.probe_sql), None),
            )
            .expect("execute in tx"),
    );
    assert_eq!(e1.status, 0);

    if opts.supports_savepoints {
        let sp = decode_response(
            &backend
                .execute(
                    pool_id,
                    &encode_request_frame(DbRpcOp::Savepoint, 8012, 0, 2, None, Some("sp1")),
                )
                .expect("savepoint"),
        );
        assert_eq!(sp.status, 0, "SAVEPOINT failed: {:?}", sp.err_msg);

        let rb_sp = decode_response(
            &backend
                .execute(
                    pool_id,
                    &encode_request_frame(
                        DbRpcOp::RollbackToSavepoint,
                        8013,
                        0,
                        2,
                        None,
                        Some("sp1"),
                    ),
                )
                .expect("rollback to savepoint"),
        );
        assert_eq!(
            rb_sp.status, 0,
            "ROLLBACK_TO_SAVEPOINT failed: {:?}",
            rb_sp.err_msg
        );

        let rel_sp = decode_response(
            &backend
                .execute(
                    pool_id,
                    &encode_request_frame(DbRpcOp::ReleaseSavepoint, 8014, 0, 2, None, Some("sp1")),
                )
                .expect("release savepoint"),
        );
        if opts.supports_release_savepoint {
            assert_eq!(
                rel_sp.status, 0,
                "RELEASE_SAVEPOINT failed: {:?}",
                rel_sp.err_msg
            );
        } else {
            assert_eq!(rel_sp.status, 1);
            assert_eq!(rel_sp.err_class.as_deref(), Some("NotSupportedError"));
        }
    }

    let c1 = decode_response(
        &backend
            .execute(
                pool_id,
                &encode_request_frame(DbRpcOp::Commit, 8015, 0, 2, None, None),
            )
            .expect("commit"),
    );
    assert_eq!(c1.status, 0, "COMMIT failed: {:?}", c1.err_msg);

    // 5. Generation fencing on (slot=0, gen=5): stale gen=2 ops rejected, unleased Rollback(0) leaves gen=5 intact.
    let b5 = decode_response(
        &backend
            .execute(
                pool_id,
                &encode_request_frame(DbRpcOp::Begin, 8020, 0, 5, None, None),
            )
            .expect("begin gen=5"),
    );
    assert_eq!(b5.status, 0);

    for (req_id, op, sql, sp) in [
        (8021, DbRpcOp::Begin, None, None),
        (8022, DbRpcOp::Execute, Some(opts.probe_sql), None),
        (8023, DbRpcOp::Savepoint, None, Some("sp_stale")),
        (8024, DbRpcOp::ReleaseSavepoint, None, Some("sp_stale")),
        (8025, DbRpcOp::RollbackToSavepoint, None, Some("sp_stale")),
        (8026, DbRpcOp::Commit, None, None),
        (8027, DbRpcOp::Rollback, None, None),
    ] {
        let stale = decode_response(
            &backend
                .execute(pool_id, &encode_request_frame(op, req_id, 0, 2, sql, sp))
                .expect("stale op error frame"),
        );
        assert_eq!(stale.status, 1, "stale {op:?} must fail");
        assert_eq!(stale.request_id, req_id);
        let cls = stale.err_class.as_deref().unwrap_or("");
        assert!(
            CANONICAL_ERROR_CLASSES.contains(&cls),
            "stale {op:?} must emit canonical PEP 249 class, got {cls:?}"
        );
        assert!(
            stale
                .err_msg
                .as_deref()
                .unwrap_or("")
                .contains("stale lease generation"),
            "stale {op:?} message must mention stale lease generation, got {:?}",
            stale.err_msg
        );
    }

    let unleased_rb = decode_response(
        &backend
            .execute(
                pool_id,
                &encode_request_frame(DbRpcOp::Rollback, 8028, 0, 0, None, None),
            )
            .expect("unleased rollback"),
    );
    assert_eq!(unleased_rb.status, 0);

    let c5 = decode_response(
        &backend
            .execute(
                pool_id,
                &encode_request_frame(DbRpcOp::Commit, 8029, 0, 5, None, None),
            )
            .expect("commit gen=5"),
    );
    assert_eq!(c5.status, 0);

    // 6. Rollback on missing slot records high-water generation fencing delayed Begin.
    let rb_missing = decode_response(
        &backend
            .execute(
                pool_id,
                &encode_request_frame(DbRpcOp::Rollback, 8030, 6, 2, None, None),
            )
            .expect("rollback missing slot"),
    );
    assert_eq!(rb_missing.status, 0);

    let delayed_begin = decode_response(
        &backend
            .execute(
                pool_id,
                &encode_request_frame(DbRpcOp::Begin, 8031, 6, 1, None, None),
            )
            .expect("delayed begin"),
    );
    assert_eq!(delayed_begin.status, 1);
    assert!(
        delayed_begin
            .err_msg
            .as_deref()
            .unwrap_or("")
            .contains("stale lease generation")
    );
}

/// Shared DBRPC v2 higher-generation eviction assertions runnable against any
/// [`crate::BrokerPoolBackend`].
#[cfg(feature = "broker")]
pub fn assert_broker_higher_gen_eviction_contract<B: crate::BrokerPoolBackend>(
    backend: &B,
    pool_id: u64,
    slot: u32,
    start_gen: u64,
    opts: &BrokerContractOptions,
) {
    struct EvictionCase<'a> {
        base_req: u64,
        stale_gen: u64,
        newer_gen: u64,
        op: DbRpcOp,
        savepoint: Option<&'a str>,
        expected: &'a str,
    }

    let mut cases = vec![EvictionCase {
        base_req: 8110,
        stale_gen: start_gen,
        newer_gen: start_gen + 1,
        op: DbRpcOp::Commit,
        savepoint: None,
        expected: "cannot COMMIT: no transaction is in progress for lease generation",
    }];
    if opts.supports_savepoints {
        cases.push(EvictionCase {
            base_req: 8120,
            stale_gen: start_gen + 2,
            newer_gen: start_gen + 3,
            op: DbRpcOp::Savepoint,
            savepoint: Some("sp_newer"),
            expected: "cannot SAVEPOINT: no transaction is in progress for lease generation",
        });
        cases.push(EvictionCase {
            base_req: 8130,
            stale_gen: start_gen + 4,
            newer_gen: start_gen + 5,
            op: DbRpcOp::RollbackToSavepoint,
            savepoint: Some("sp_newer"),
            expected: "cannot ROLLBACK TO SAVEPOINT: no transaction is in progress for lease generation",
        });
    }

    for EvictionCase {
        base_req,
        stale_gen,
        newer_gen,
        op,
        savepoint: sp,
        expected,
    } in cases
    {
        let b = decode_response(
            &backend
                .execute(
                    pool_id,
                    &encode_request_frame(DbRpcOp::Begin, base_req, slot, stale_gen, None, None),
                )
                .expect("begin stale_gen"),
        );
        assert_eq!(b.status, 0, "Begin gen={stale_gen} failed: {:?}", b.err_msg);

        let newer = decode_response(
            &backend
                .execute(
                    pool_id,
                    &encode_request_frame(op, base_req + 1, slot, newer_gen, None, sp),
                )
                .expect("newer gen eviction op"),
        );
        assert_eq!(newer.status, 1, "newer {op:?} must report missing tx");
        assert!(
            newer.err_msg.as_deref().unwrap_or("").contains(expected),
            "expected {expected:?} for {op:?}(gen={newer_gen}), got {:?}",
            newer.err_msg
        );
        let cls = newer.err_class.as_deref().unwrap_or("");
        assert!(
            CANONICAL_ERROR_CLASSES.contains(&cls),
            "expected canonical error class, got {cls:?}"
        );

        let stale_commit = decode_response(
            &backend
                .execute(
                    pool_id,
                    &encode_request_frame(
                        DbRpcOp::Commit,
                        base_req + 2,
                        slot,
                        stale_gen,
                        None,
                        None,
                    ),
                )
                .expect("stale commit after eviction"),
        );
        assert_eq!(stale_commit.status, 1);
        assert!(
            stale_commit
                .err_msg
                .as_deref()
                .unwrap_or("")
                .contains("stale lease generation"),
            "evicted stale gen={stale_gen} must remain fenced, got {:?}",
            stale_commit.err_msg
        );

        let newer_idle_commit = decode_response(
            &backend
                .execute(
                    pool_id,
                    &encode_request_frame(
                        DbRpcOp::Commit,
                        base_req + 3,
                        slot,
                        newer_gen,
                        None,
                        None,
                    ),
                )
                .expect("idle commit on newer gen"),
        );
        assert_eq!(newer_idle_commit.status, 1);
        assert!(
            newer_idle_commit
                .err_msg
                .as_deref()
                .unwrap_or("")
                .contains("cannot COMMIT: no transaction")
        );
    }
}

/// Shared barrier-synchronized concurrent multi-slot pinning and same-slot generation `Begin`
/// race assertions runnable against any multi-connection [`crate::BrokerPoolBackend`].
#[cfg(feature = "broker")]
pub fn assert_broker_concurrent_slot_pinning_and_begin_race<B: crate::BrokerPoolBackend + Sync>(
    backend: &B,
    pool_id: u64,
    slot_a: u32,
    slot_b: u32,
    race_slot: u32,
    opts: &BrokerContractOptions,
) {
    let barrier = std::sync::Barrier::new(2);
    std::thread::scope(|scope| {
        for slot in [slot_a, slot_b] {
            let barrier_ref = &barrier;
            scope.spawn(move || {
                let req_base = 8200 + u64::from(slot) * 10;
                barrier_ref.wait();
                let b = backend
                    .execute(
                        pool_id,
                        &encode_request_frame(DbRpcOp::Begin, req_base, slot, 1, None, None),
                    )
                    .expect("concurrent begin");
                assert_eq!(decode_response_status(&b), (0, None));
                barrier_ref.wait();
                let e = backend
                    .execute(
                        pool_id,
                        &encode_request_frame(
                            DbRpcOp::Execute,
                            req_base + 1,
                            slot,
                            1,
                            Some(opts.probe_sql),
                            None,
                        ),
                    )
                    .expect("concurrent execute");
                assert_eq!(decode_response_status(&e), (0, None));
                barrier_ref.wait();
                let c = backend
                    .execute(
                        pool_id,
                        &encode_request_frame(DbRpcOp::Commit, req_base + 2, slot, 1, None, None),
                    )
                    .expect("concurrent commit");
                assert_eq!(decode_response_status(&c), (0, None));
            });
        }
    });

    let race_barrier = std::sync::Barrier::new(2);
    std::thread::scope(|scope| {
        let b1 = &race_barrier;
        scope.spawn(move || {
            b1.wait();
            let _ = backend
                .execute(
                    pool_id,
                    &encode_request_frame(DbRpcOp::Begin, 8300, race_slot, 10, None, None),
                )
                .expect("race begin gen=10");
        });
        let b2 = &race_barrier;
        scope.spawn(move || {
            b2.wait();
            let resp = backend
                .execute(
                    pool_id,
                    &encode_request_frame(DbRpcOp::Begin, 8301, race_slot, 11, None, None),
                )
                .expect("race begin gen=11");
            assert_eq!(decode_response_status(&resp), (0, None));
        });
    });

    let commit_gen10 = backend
        .execute(
            pool_id,
            &encode_request_frame(DbRpcOp::Commit, 8302, race_slot, 10, None, None),
        )
        .expect("stale commit gen=10");
    assert_ne!(decode_response_status(&commit_gen10).0, 0);
    let commit_gen11 = backend
        .execute(
            pool_id,
            &encode_request_frame(DbRpcOp::Commit, 8303, race_slot, 11, None, None),
        )
        .expect("commit gen=11");
    assert_eq!(decode_response_status(&commit_gen11), (0, None));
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
