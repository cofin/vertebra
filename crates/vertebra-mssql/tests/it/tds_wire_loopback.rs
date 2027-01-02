//! Golden TDS 7.4 loopback wire tests for `vertebra-mssql`:
//! - `PRELOGIN` (`0x12`), `LOGIN7` (`0x10`), and `ENVCHANGE` routing (`0xE3` type `20`) redirects
//! - `sp_executesql` RPC (`0x03`) with `@P1` positional and `@name` named parameter rewriting
//! - `execute`, `execute_many`, `fetch_all`, `fetch_one`, `fetch_optional`, and `select_value`
//! - Transaction Manager (`0x0E`) `BEGIN` / `COMMIT` / `ROLLBACK` / `SAVE` and savepoint rollback
//! - Out-of-band `ATTENTION` (`0x06`) query cancellation and timeout handling
//! - Server `ERROR` token (`0xAA`) classification into `vertebra._vertebra.DatabaseError` subclasses

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use _mssql::client::MssqlClient;
use _mssql::config::{MssqlClientConfig, MssqlEncryptionMode};
use _mssql::errors::MssqlErrorKind;
#[cfg(feature = "pyo3")]
use _mssql::errors::mssql_error_to_py;
use _mssql::params::MssqlParam;
use _mssql::transport::MssqlSession;
#[cfg(feature = "pyo3")]
use pyo3::prelude::*;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;
use vertebra_db::arrow_shm::ArrowIpcDelivery;

const PKT_SQL_BATCH: u8 = 0x01;
const PKT_RPC: u8 = 0x03;
const PKT_TABULAR_RESULT: u8 = 0x04;
const PKT_ATTENTION: u8 = 0x06;
const PKT_BULK_LOAD: u8 = 0x07;
const PKT_TRANS_MGR: u8 = 0x0E;
const PKT_LOGIN7: u8 = 0x10;
const PKT_PRELOGIN: u8 = 0x12;

fn wrap_tds_packet(pkt_type: u8, payload: &[u8]) -> Vec<u8> {
    let total_len = (8 + payload.len()) as u16;
    let mut out = Vec::with_capacity(total_len as usize);
    out.push(pkt_type);
    out.push(0x01); // EOM
    out.extend_from_slice(&total_len.to_be_bytes());
    out.extend_from_slice(&0u16.to_be_bytes()); // SPID
    out.push(1); // PacketID
    out.push(0); // Window
    out.extend_from_slice(payload);
    out
}

async fn read_tds_message<S>(stream: &mut S) -> std::io::Result<(u8, Vec<u8>)>
where
    S: AsyncReadExt + Unpin,
{
    let mut full_payload = Vec::new();
    let mut msg_type;
    loop {
        let mut hdr = [0u8; 8];
        stream.read_exact(&mut hdr).await?;
        msg_type = hdr[0];
        let status = hdr[1];
        let total_len = u16::from_be_bytes([hdr[2], hdr[3]]) as usize;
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

fn build_prelogin_response_not_supported() -> Vec<u8> {
    // Option table:
    // VERSION (0): offset 16, len 6
    // ENCRYPTION (1): offset 22, len 1 (2 = ENCRYPT_NOT_SUP)
    // INSTOPT (2): offset 23, len 1 (0x00)
    // TERMINATOR (0xFF)
    let body = vec![
        0x00, 0x00, 0x10, 0x00, 0x06, // VERSION
        0x01, 0x00, 0x16, 0x00, 0x01, // ENCRYPTION
        0x02, 0x00, 0x17, 0x00, 0x01, // INSTOPT
        0xFF, // TERMINATOR
        16, 0, 0x03, 0xE8, 0, 0,    // version 16.0.1000.0
        0x02, // EncryptionLevel::NotSupported
        0x00, // INSTOPT valid
    ];
    wrap_tds_packet(PKT_TABULAR_RESULT, &body)
}

fn put_b_varchar(buf: &mut Vec<u8>, s: &str) {
    let units: Vec<u16> = s.encode_utf16().collect();
    buf.push(units.len() as u8);
    for u in units {
        buf.extend_from_slice(&u.to_le_bytes());
    }
}

fn put_us_varchar(buf: &mut Vec<u8>, s: &str) {
    let units: Vec<u16> = s.encode_utf16().collect();
    buf.extend_from_slice(&(units.len() as u16).to_le_bytes());
    for u in units {
        buf.extend_from_slice(&u.to_le_bytes());
    }
}

fn append_loginack_token(buf: &mut Vec<u8>) {
    let mut ack = Vec::new();
    ack.push(1); // SQL_TSQL interface
    ack.extend_from_slice(&0x7400_0004u32.to_be_bytes()); // TDS 7.4 (`FeatureLevel::SqlServerN`)
    put_b_varchar(&mut ack, "Microsoft SQL Server");
    ack.extend_from_slice(&0x1000_03E8u32.to_le_bytes());

    buf.push(0xAD); // LOGINACK
    buf.extend_from_slice(&(ack.len() as u16).to_le_bytes());
    buf.extend_from_slice(&ack);
}

fn append_done_token(buf: &mut Vec<u8>, token_byte: u8, status: u16, cur_cmd: u16, rows: u64) {
    buf.push(token_byte);
    buf.extend_from_slice(&status.to_le_bytes());
    buf.extend_from_slice(&cur_cmd.to_le_bytes());
    buf.extend_from_slice(&rows.to_le_bytes());
}

fn append_routing_envchange(buf: &mut Vec<u8>, host: &str, port: u16) {
    let host_utf16: Vec<u16> = host.encode_utf16().collect();
    let mut routing_val = Vec::new();
    routing_val.push(0); // protocol = TCP (0)
    routing_val.extend_from_slice(&port.to_le_bytes());
    routing_val.extend_from_slice(&(host_utf16.len() as u16).to_le_bytes());
    for u in host_utf16 {
        routing_val.extend_from_slice(&u.to_le_bytes());
    }

    let mut env_body = Vec::new();
    env_body.push(20); // EnvChangeTy::Routing
    env_body.extend_from_slice(&(routing_val.len() as u16).to_le_bytes());
    env_body.extend_from_slice(&routing_val);
    env_body.extend_from_slice(&0u16.to_le_bytes()); // old value length = 0

    buf.push(0xE3); // ENVCHANGE
    buf.extend_from_slice(&(env_body.len() as u16).to_le_bytes());
    buf.extend_from_slice(&env_body);
}

fn append_error_token(buf: &mut Vec<u8>, number: u32, state: u8, class: u8, message: &str) {
    let mut err_body = Vec::new();
    err_body.extend_from_slice(&number.to_le_bytes());
    err_body.push(state);
    err_body.push(class);
    put_us_varchar(&mut err_body, message);
    put_b_varchar(&mut err_body, "loopback-sql");
    put_b_varchar(&mut err_body, "sp_executesql");
    err_body.extend_from_slice(&1u32.to_le_bytes()); // line 1

    buf.push(0xAA); // ERROR token
    buf.extend_from_slice(&(err_body.len() as u16).to_le_bytes());
    buf.extend_from_slice(&err_body);
}

fn append_two_col_resultset(buf: &mut Vec<u8>, rows: &[(i32, &str)]) {
    // COLMETADATA (0x81) for 2 columns:
    // Col 0: `id` FixedLenType::Int4 (0x38)
    // Col 1: `name` VarLenType::NVarchar (0xE7), max_len = 256, collation = [0x09, 0x04, 0xD0, 0x00, 0x34]
    buf.push(0x81);
    buf.extend_from_slice(&2u16.to_le_bytes());

    // Column 0: `id`
    buf.extend_from_slice(&0u32.to_le_bytes()); // UserType
    buf.extend_from_slice(&0x0008u16.to_le_bytes()); // Flags (Updateable)
    buf.push(0x38); // FixedLenType::Int4
    put_b_varchar(buf, "id");

    // Column 1: `name`
    buf.extend_from_slice(&0u32.to_le_bytes()); // UserType
    buf.extend_from_slice(&0x0009u16.to_le_bytes()); // Flags (Nullable | Updateable)
    buf.push(0xE7); // VarLenType::NVarchar
    buf.extend_from_slice(&256u16.to_le_bytes()); // max byte len
    buf.extend_from_slice(&[0x09, 0x04, 0xD0, 0x00, 0x34]); // collation
    put_b_varchar(buf, "name");

    for &(id, name) in rows {
        buf.push(0xD1); // ROW token
        buf.extend_from_slice(&id.to_le_bytes());
        let utf16: Vec<u16> = name.encode_utf16().collect();
        let byte_len = (utf16.len() * 2) as u16;
        buf.extend_from_slice(&byte_len.to_le_bytes());
        for u in utf16 {
            buf.extend_from_slice(&u.to_le_bytes());
        }
    }
}

fn uuid_to_tds_wire_bytes(u: uuid::Uuid) -> [u8; 16] {
    let mut bytes = *u.as_bytes();
    bytes.swap(0, 3);
    bytes.swap(1, 2);
    bytes.swap(4, 5);
    bytes.swap(6, 7);
    bytes
}

fn append_typed_arrow_resultset(buf: &mut Vec<u8>) {
    // COLMETADATA (0x81) for 3 typed columns:
    // Col 0: `amount` Decimaln (0x6A), max_len=17, precision=18, scale=4
    // Col 1: `event_time` Timen (0x29), scale=7 (100ns ticks)
    // Col 2: `item_id` Guid (0x24), max_len=16
    buf.push(0x81);
    buf.extend_from_slice(&3u16.to_le_bytes());

    // Col 0: `amount`
    buf.extend_from_slice(&0u32.to_le_bytes());
    buf.extend_from_slice(&0x0009u16.to_le_bytes()); // Nullable | Updateable
    buf.push(0x6A); // Decimaln
    buf.push(17); // max_len
    buf.push(18); // precision
    buf.push(4); // scale
    put_b_varchar(buf, "amount");

    // Col 1: `event_time`
    buf.extend_from_slice(&0u32.to_le_bytes());
    buf.extend_from_slice(&0x0009u16.to_le_bytes());
    buf.push(0x29); // Timen
    buf.push(7); // scale = 7
    put_b_varchar(buf, "event_time");

    // Col 2: `item_id`
    buf.extend_from_slice(&0u32.to_le_bytes());
    buf.extend_from_slice(&0x0009u16.to_le_bytes());
    buf.push(0x24); // Guid
    buf.push(16); // max_len
    put_b_varchar(buf, "item_id");

    struct TypedWireRow {
        dec: Option<(bool, u32)>,
        time_100ns: Option<u64>,
        guid: Option<uuid::Uuid>,
    }

    let u1 = uuid::Uuid::parse_str("01020304-0506-0708-090a-0b0c0d0e0f10").expect("u1");
    let u2 = uuid::Uuid::parse_str("f1e2d3c4-b5a6-9788-7766-554433221100").expect("u2");

    let rows = [
        // Row 0: 12345.6789, 12:34:56.1234567, u1
        TypedWireRow {
            dec: Some((true, 123_456_789)),
            time_100ns: Some(452_961_234_567),
            guid: Some(u1),
        },
        // Row 1: -9876.5432, 23:59:59.9999999, u2
        TypedWireRow {
            dec: Some((false, 98_765_432)),
            time_100ns: Some(863_999_999_999),
            guid: Some(u2),
        },
        // Row 2: NULL, NULL, NULL
        TypedWireRow {
            dec: None,
            time_100ns: None,
            guid: None,
        },
    ];

    for row in rows {
        buf.push(0xD1); // ROW token
        match row.dec {
            Some((positive, mag)) => {
                buf.push(5); // 1 sign + 4-byte u32 magnitude
                buf.push(u8::from(positive));
                buf.extend_from_slice(&mag.to_le_bytes());
            }
            None => buf.push(0),
        }
        match row.time_100ns {
            Some(ticks_100ns) => {
                buf.push(5); // 5-byte value for scale 7
                buf.extend_from_slice(&(ticks_100ns as u32).to_le_bytes());
                buf.push((ticks_100ns >> 32) as u8);
            }
            None => buf.push(0),
        }
        match row.guid {
            Some(u) => {
                buf.push(16);
                buf.extend_from_slice(&uuid_to_tds_wire_bytes(u));
            }
            None => buf.push(0),
        }
    }
}

fn append_bulk_typed_target_colmeta(buf: &mut Vec<u8>) {
    buf.push(0x81);
    buf.extend_from_slice(&3u16.to_le_bytes());

    // Col 0: `amount` Decimaln(18, 4)
    buf.extend_from_slice(&0u32.to_le_bytes());
    buf.extend_from_slice(&0x0009u16.to_le_bytes());
    buf.push(0x6A);
    buf.push(17);
    buf.push(18);
    buf.push(4);
    put_b_varchar(buf, "amount");

    // Col 1: `event_time` NVarchar(64) accepting formatted 100ns TIME(7)
    buf.extend_from_slice(&0u32.to_le_bytes());
    buf.extend_from_slice(&0x0009u16.to_le_bytes());
    buf.push(0xE7);
    buf.extend_from_slice(&128u16.to_le_bytes());
    buf.extend_from_slice(&[0x09, 0x04, 0xD0, 0x00, 0x34]);
    put_b_varchar(buf, "event_time");

    // Col 2: `item_id` Guid (UNIQUEIDENTIFIER)
    buf.extend_from_slice(&0u32.to_le_bytes());
    buf.extend_from_slice(&0x0009u16.to_le_bytes());
    buf.push(0x24);
    buf.push(16);
    put_b_varchar(buf, "item_id");
}

fn assert_typed_arrow_batch(batch: &arrow_array::RecordBatch) {
    use arrow_array::Array;
    use arrow_array::cast::AsArray;
    use arrow_array::types::{Decimal128Type, Time64NanosecondType};
    use arrow_schema::{DataType, TimeUnit};

    let u1 = uuid::Uuid::parse_str("01020304-0506-0708-090a-0b0c0d0e0f10").expect("u1");
    let u2 = uuid::Uuid::parse_str("f1e2d3c4-b5a6-9788-7766-554433221100").expect("u2");

    assert_eq!(batch.num_rows(), 3);
    let schema = batch.schema();
    assert_eq!(schema.field(0).name(), "amount");
    assert_eq!(schema.field(0).data_type(), &DataType::Decimal128(9, 4));
    assert_eq!(schema.field(1).name(), "event_time");
    assert_eq!(
        schema.field(1).data_type(),
        &DataType::Time64(TimeUnit::Nanosecond)
    );
    assert_eq!(schema.field(2).name(), "item_id");
    assert_eq!(schema.field(2).data_type(), &DataType::FixedSizeBinary(16));
    assert_eq!(
        schema.field(2).metadata().get("ARROW:extension:name"),
        Some(&"arrow.uuid".to_string())
    );

    let dec = batch.column(0).as_primitive::<Decimal128Type>();
    assert_eq!(dec.value(0), 123_456_789);
    assert_eq!(dec.value(1), -98_765_432);
    assert!(dec.is_null(2));

    let tm = batch.column(1).as_primitive::<Time64NanosecondType>();
    assert_eq!(tm.value(0), 45_296_123_456_700);
    assert_eq!(tm.value(1), 86_399_999_999_900);
    assert!(tm.is_null(2));

    let guid = batch.column(2).as_fixed_size_binary();
    assert_eq!(guid.value(0), u1.as_bytes());
    assert_eq!(guid.value(1), u2.as_bytes());
    assert!(guid.is_null(2));
}

fn contains_subslice(haystack: &[u8], needle: &[u8]) -> bool {
    !needle.is_empty() && haystack.windows(needle.len()).any(|w| w == needle)
}

fn assert_typed_bulk_load_wire_payloads(payloads: &[Vec<u8>]) {
    assert_eq!(
        payloads.len(),
        1,
        "expected exactly one PKT_BULK_LOAD packet"
    );
    let wire = &payloads[0];

    let u1 = uuid::Uuid::parse_str("01020304-0506-0708-090a-0b0c0d0e0f10").expect("u1");
    let u2 = uuid::Uuid::parse_str("f1e2d3c4-b5a6-9788-7766-554433221100").expect("u2");

    let mut guid1_wire = vec![16u8];
    guid1_wire.extend_from_slice(&uuid_to_tds_wire_bytes(u1));
    let mut guid2_wire = vec![16u8];
    guid2_wire.extend_from_slice(&uuid_to_tds_wire_bytes(u2));
    assert!(
        contains_subslice(wire, &guid1_wire),
        "0x07 bulk payload must carry mixed-endian TDS GUID bytes for u1"
    );
    assert!(
        contains_subslice(wire, &guid2_wire),
        "0x07 bulk payload must carry mixed-endian TDS GUID bytes for u2"
    );

    let t1_utf16: Vec<u8> = "12:34:56.1234567"
        .encode_utf16()
        .flat_map(u16::to_le_bytes)
        .collect();
    let t2_utf16: Vec<u8> = "23:59:59.9999999"
        .encode_utf16()
        .flat_map(u16::to_le_bytes)
        .collect();
    assert!(
        contains_subslice(wire, &t1_utf16),
        "0x07 bulk payload must carry UTF-16LE bytes for 12:34:56.1234567"
    );
    assert!(
        contains_subslice(wire, &t2_utf16),
        "0x07 bulk payload must carry UTF-16LE bytes for 23:59:59.9999999"
    );

    let mut dec_pos = vec![1u8];
    dec_pos.extend_from_slice(&123_456_789u32.to_le_bytes());
    let mut dec_neg = vec![0u8];
    dec_neg.extend_from_slice(&98_765_432u32.to_le_bytes());
    assert!(
        contains_subslice(wire, &dec_pos),
        "0x07 bulk payload must carry Decimaln sign=1 and magnitude 123_456_789"
    );
    assert!(
        contains_subslice(wire, &dec_neg),
        "0x07 bulk payload must carry Decimaln sign=0 and magnitude 98_765_432"
    );
}

fn decode_utf16le_ascii_lossy(payload: &[u8]) -> String {
    let mut out = String::new();
    for &pair in payload.as_chunks::<2>().0 {
        let u = u16::from_le_bytes(pair);
        if (0x20..=0x7E).contains(&u) {
            out.push(char::from_u32(u as u32).unwrap_or(' '));
        }
    }
    out
}

async fn serve_mock_tds_connection<S>(
    mut stream: S,
    redirect_to: Option<(String, u16)>,
    attention_counter: Arc<AtomicUsize>,
    bulk_load_counter: Arc<AtomicUsize>,
    bulk_load_payloads: Arc<tokio::sync::Mutex<Vec<Vec<u8>>>>,
) where
    S: AsyncReadExt + AsyncWriteExt + Unpin,
{
    let mut bulk_expected_rows: u64 = 2;
    // 1. PRELOGIN
    let Ok((pkt_ty, _)) = read_tds_message(&mut stream).await else {
        return;
    };
    assert_eq!(pkt_ty, PKT_PRELOGIN);
    let _ = stream
        .write_all(&build_prelogin_response_not_supported())
        .await;

    // 2. LOGIN7
    let Ok((pkt_ty, _)) = read_tds_message(&mut stream).await else {
        return;
    };
    assert_eq!(pkt_ty, PKT_LOGIN7);

    let mut login_resp = Vec::new();
    if let Some((r_host, r_port)) = redirect_to {
        append_routing_envchange(&mut login_resp, &r_host, r_port);
        append_loginack_token(&mut login_resp);
        append_done_token(&mut login_resp, 0xFD, 0, 0, 0);
        let _ = stream
            .write_all(&wrap_tds_packet(PKT_TABULAR_RESULT, &login_resp))
            .await;
        return;
    }

    append_loginack_token(&mut login_resp);
    append_done_token(&mut login_resp, 0xFD, 0, 0, 0);
    if stream
        .write_all(&wrap_tds_packet(PKT_TABULAR_RESULT, &login_resp))
        .await
        .is_err()
    {
        return;
    }

    // 3. Command loop
    while let Ok((cmd_ty, payload)) = read_tds_message(&mut stream).await {
        match cmd_ty {
            PKT_SQL_BATCH => {
                let ascii_text = decode_utf16le_ascii_lossy(&payload);
                let mut resp = Vec::new();
                if ascii_text.contains("SELECT TOP 0") && ascii_text.contains("bulk_typed_target") {
                    bulk_expected_rows = 3;
                    append_bulk_typed_target_colmeta(&mut resp);
                } else if ascii_text.contains("SELECT TOP 0") {
                    bulk_expected_rows = 2;
                    // Emit COLMETADATA for bulk insert target: `id` BIGINT (Int8 0x7F) + `name` NVARCHAR(256)
                    resp.push(0x81);
                    resp.extend_from_slice(&2u16.to_le_bytes());

                    // Col 0: `id` BIGINT (`FixedLenType::Int8 = 0x7F`, Updateable)
                    resp.extend_from_slice(&0u32.to_le_bytes());
                    resp.extend_from_slice(&0x0008u16.to_le_bytes());
                    resp.push(0x7F);
                    put_b_varchar(&mut resp, "id");

                    // Col 1: `name` NVARCHAR(256) (`0xE7`, Nullable | Updateable)
                    resp.extend_from_slice(&0u32.to_le_bytes());
                    resp.extend_from_slice(&0x0009u16.to_le_bytes());
                    resp.push(0xE7);
                    resp.extend_from_slice(&256u16.to_le_bytes());
                    resp.extend_from_slice(&[0x09, 0x04, 0xD0, 0x00, 0x34]);
                    put_b_varchar(&mut resp, "name");
                }
                append_done_token(&mut resp, 0xFD, 0, 0, 0);
                let _ = stream
                    .write_all(&wrap_tds_packet(PKT_TABULAR_RESULT, &resp))
                    .await;
            }
            PKT_BULK_LOAD => {
                bulk_load_counter.fetch_add(1, Ordering::SeqCst);
                bulk_load_payloads.lock().await.push(payload);
                let mut resp = Vec::new();
                append_done_token(&mut resp, 0xFD, 0x0010, 0xF0, bulk_expected_rows);
                let _ = stream
                    .write_all(&wrap_tds_packet(PKT_TABULAR_RESULT, &resp))
                    .await;
            }
            PKT_TRANS_MGR => {
                // ALL_HEADERS is 22 bytes, followed by u16 LE request_type
                let req_type = if payload.len() >= 24 {
                    u16::from_le_bytes([payload[22], payload[23]])
                } else {
                    0
                };
                let mut resp = Vec::new();
                match req_type {
                    5 => {
                        // TM_BEGIN_XACT -> ENVCHANGE BeginTransaction (8)
                        resp.push(0xE3);
                        resp.extend_from_slice(&11u16.to_le_bytes());
                        resp.push(8);
                        resp.push(8);
                        resp.extend_from_slice(&0x1122_3344_5566_7788u64.to_le_bytes());
                        resp.push(0);
                    }
                    7 => {
                        // TM_COMMIT_XACT -> ENVCHANGE CommitTransaction (9)
                        resp.push(0xE3);
                        resp.extend_from_slice(&11u16.to_le_bytes());
                        resp.push(9);
                        resp.push(0);
                        resp.push(8);
                        resp.extend_from_slice(&0x1122_3344_5566_7788u64.to_le_bytes());
                    }
                    8 => {
                        // TM_ROLLBACK_XACT -> ENVCHANGE RollbackTransaction (10)
                        resp.push(0xE3);
                        resp.extend_from_slice(&11u16.to_le_bytes());
                        resp.push(10);
                        resp.push(0);
                        resp.push(8);
                        resp.extend_from_slice(&0x1122_3344_5566_7788u64.to_le_bytes());
                    }
                    _ => {
                        // TM_SAVE_XACT (9)
                    }
                }
                append_done_token(&mut resp, 0xFD, 0, 0, 0);
                let _ = stream
                    .write_all(&wrap_tds_packet(PKT_TABULAR_RESULT, &resp))
                    .await;
            }
            PKT_RPC => {
                let ascii_text = decode_utf16le_ascii_lossy(&payload);
                if ascii_text.contains("WAITFOR DELAY") {
                    // Wait for PKT_ATTENTION (0x06) from client
                    if let Ok((attn_ty, _)) = read_tds_message(&mut stream).await
                        && attn_ty == PKT_ATTENTION
                    {
                        attention_counter.fetch_add(1, Ordering::SeqCst);
                        let mut resp = Vec::new();
                        // DONE with DONE_ATTN (0x0020)
                        append_done_token(&mut resp, 0xFD, 0x0020, 0, 0);
                        let _ = stream
                            .write_all(&wrap_tds_packet(PKT_TABULAR_RESULT, &resp))
                            .await;
                    }
                } else if let Some(idx) = ascii_text.find("RAISE_ERROR_") {
                    let digits: String = ascii_text[idx + "RAISE_ERROR_".len()..]
                        .chars()
                        .take_while(char::is_ascii_digit)
                        .collect();
                    let code: u32 = digits.parse().unwrap_or(50000);
                    let mut resp = Vec::new();
                    append_error_token(
                        &mut resp,
                        code,
                        1,
                        16,
                        &format!("Synthetic SQL Server error {code}"),
                    );
                    append_done_token(&mut resp, 0xFD, 0x0002, 0, 0);
                    let _ = stream
                        .write_all(&wrap_tds_packet(PKT_TABULAR_RESULT, &resp))
                        .await;
                } else if ascii_text.contains("ZERO_ROWS") {
                    let mut resp = Vec::new();
                    append_two_col_resultset(&mut resp, &[]);
                    append_done_token(&mut resp, 0xFF, 0x0010, 0xC1, 0);
                    append_done_token(&mut resp, 0xFE, 0, 0, 0);
                    let _ = stream
                        .write_all(&wrap_tds_packet(PKT_TABULAR_RESULT, &resp))
                        .await;
                } else if ascii_text.contains("SELECT_TYPED_ARROW") {
                    let mut resp = Vec::new();
                    append_typed_arrow_resultset(&mut resp);
                    append_done_token(&mut resp, 0xFF, 0x0010, 0xC1, 3);
                    append_done_token(&mut resp, 0xFE, 0, 0, 0);
                    let _ = stream
                        .write_all(&wrap_tds_packet(PKT_TABULAR_RESULT, &resp))
                        .await;
                } else if ascii_text.contains("SELECT") {
                    let mut resp = Vec::new();
                    append_two_col_resultset(&mut resp, &[(42, "Ada"), (99, "Grace")]);
                    append_done_token(&mut resp, 0xFF, 0x0010, 0xC1, 2);
                    append_done_token(&mut resp, 0xFE, 0, 0, 0);
                    let _ = stream
                        .write_all(&wrap_tds_packet(PKT_TABULAR_RESULT, &resp))
                        .await;
                } else {
                    let mut resp = Vec::new();
                    append_done_token(&mut resp, 0xFF, 0x0010, 0xC3, 1);
                    append_done_token(&mut resp, 0xFE, 0, 0, 0);
                    let _ = stream
                        .write_all(&wrap_tds_packet(PKT_TABULAR_RESULT, &resp))
                        .await;
                }
            }
            PKT_ATTENTION => {
                attention_counter.fetch_add(1, Ordering::SeqCst);
                let mut resp = Vec::new();
                append_done_token(&mut resp, 0xFD, 0x0020, 0, 0);
                let _ = stream
                    .write_all(&wrap_tds_packet(PKT_TABULAR_RESULT, &resp))
                    .await;
            }
            _ => break,
        }
    }
}

async fn spawn_mock_tds_server(
    redirect_to: Option<(String, u16)>,
    attention_counter: Arc<AtomicUsize>,
) -> std::net::SocketAddr {
    spawn_mock_tds_server_with_counters(
        redirect_to,
        attention_counter,
        Arc::new(AtomicUsize::new(0)),
        Arc::new(tokio::sync::Mutex::new(Vec::new())),
    )
    .await
}

async fn spawn_mock_tds_server_with_counters(
    redirect_to: Option<(String, u16)>,
    attention_counter: Arc<AtomicUsize>,
    bulk_load_counter: Arc<AtomicUsize>,
    bulk_load_payloads: Arc<tokio::sync::Mutex<Vec<Vec<u8>>>>,
) -> std::net::SocketAddr {
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let addr = listener.local_addr().expect("local_addr");

    tokio::spawn(async move {
        while let Ok((stream, _)) = listener.accept().await {
            tokio::spawn(serve_mock_tds_connection(
                stream,
                redirect_to.clone(),
                Arc::clone(&attention_counter),
                Arc::clone(&bulk_load_counter),
                Arc::clone(&bulk_load_payloads),
            ));
        }
    });

    addr
}

fn loopback_config(addr: std::net::SocketAddr) -> MssqlClientConfig {
    let dsn = format!(
        "mssql://sa:Secret123!@127.0.0.1:{}/tempdb?encrypt=not_supported",
        addr.port()
    );
    let mut cfg = MssqlClientConfig::from_dsn(&dsn).expect("valid DSN");
    cfg.encryption = MssqlEncryptionMode::Disabled;
    cfg.query_timeout = Duration::from_secs(5);
    cfg
}

#[tokio::test]
async fn tds_prelogin_login7_envchange_routing_and_rpc_lifecycle() {
    let attn_counter = Arc::new(AtomicUsize::new(0));
    let target_addr = spawn_mock_tds_server(None, Arc::clone(&attn_counter)).await;
    let router_addr = spawn_mock_tds_server(
        Some(("127.0.0.1".to_string(), target_addr.port())),
        Arc::clone(&attn_counter),
    )
    .await;

    let client = MssqlClient::new(loopback_config(router_addr)).expect("client");

    assert!(client.ping().await.expect("ping across ENVCHANGE routing"));

    let affected = client
        .execute(
            "INSERT INTO users (id, name) VALUES (?, ?)".to_string(),
            vec![MssqlParam::I64(42), MssqlParam::String("Ada".to_string())],
        )
        .await
        .expect("execute DML");
    assert_eq!(affected, 1);

    let batch_affected = client
        .execute_many(vec![
            (
                "INSERT INTO users (id, name) VALUES (@P1, @P2)".to_string(),
                vec![MssqlParam::I64(1), MssqlParam::String("One".to_string())],
            ),
            (
                "INSERT INTO users (id, name) VALUES (@P1, @P2)".to_string(),
                vec![MssqlParam::I64(2), MssqlParam::String("Two".to_string())],
            ),
        ])
        .await
        .expect("execute_many");
    assert_eq!(batch_affected, 2);

    let res = client
        .query(
            "SELECT id, name FROM users WHERE id = ?".to_string(),
            vec![MssqlParam::I64(42)],
        )
        .await
        .expect("query");
    assert_eq!(res.columns.len(), 2);
    assert_eq!(res.rows.len(), 2);

    let one = client
        .fetch_one("SELECT id, name FROM users".to_string(), vec![])
        .await
        .expect("fetch_one");
    assert_eq!(one.rows.len(), 1);

    let missing_err = client
        .fetch_one("SELECT ZERO_ROWS FROM users".to_string(), vec![])
        .await
        .expect_err("fetch_one on empty set must fail with NotFound");
    assert_eq!(missing_err.kind, MssqlErrorKind::NotFound);

    let opt_empty = client
        .fetch_optional("SELECT ZERO_ROWS FROM users".to_string(), vec![])
        .await
        .expect("fetch_optional on empty set");
    assert!(opt_empty.rows.is_empty());

    let missing_val_err = client
        .select_value("SELECT ZERO_ROWS FROM users".to_string(), vec![])
        .await
        .expect_err("select_value on empty set must fail with NotFound");
    assert_eq!(missing_val_err.kind, MssqlErrorKind::NotFound);

    // Transaction Manager lifecycle: BEGIN, SAVEPOINT, ROLLBACK TO SAVEPOINT, RELEASE, COMMIT, ROLLBACK
    client
        .begin_transaction(Some("READ_COMMITTED".to_string()))
        .await
        .expect("begin_transaction");
    client
        .savepoint("vtb_sp1".to_string())
        .await
        .expect("savepoint");
    client
        .rollback_to_savepoint("vtb_sp1".to_string())
        .await
        .expect("rollback_to_savepoint");
    client
        .release_savepoint("vtb_sp1".to_string())
        .await
        .expect("release_savepoint");
    client
        .commit_transaction()
        .await
        .expect("commit_transaction");

    client
        .begin_transaction(Some("SNAPSHOT".to_string()))
        .await
        .expect("begin_transaction snapshot");
    client
        .rollback_transaction()
        .await
        .expect("rollback_transaction");

    client.close().await.expect("close");
    assert!(client.is_closed());
}

#[tokio::test]
async fn tds_attention_cancellation_and_server_error_hierarchy_mapping() {
    let attn_counter = Arc::new(AtomicUsize::new(0));
    let addr = spawn_mock_tds_server(None, Arc::clone(&attn_counter)).await;
    let mut cfg = loopback_config(addr);
    cfg.query_timeout = Duration::from_millis(120);
    let client = Arc::new(MssqlClient::new(cfg).expect("client"));

    // 1. Timeout triggers out-of-band TDS ATTENTION (0x06) packet and returns QueryCancelled
    let timeout_err = client
        .execute("WAITFOR DELAY '00:00:10'".to_string(), vec![])
        .await
        .expect_err("WAITFOR DELAY must time out and send ATTENTION");
    assert_eq!(timeout_err.kind, MssqlErrorKind::QueryCancelled);
    assert!(attn_counter.load(Ordering::SeqCst) >= 1);

    // 2. Connection remains reusable after ATTENTION drain!
    let error_cases = [
        (2627u32, MssqlErrorKind::Integrity, "IntegrityError"),
        (
            1205u32,
            MssqlErrorKind::SerializationFailure,
            "SerializationFailure",
        ),
        (208u32, MssqlErrorKind::Programming, "ProgrammingError"),
        (8115u32, MssqlErrorKind::Data, "DataError"),
        (
            1222u32,
            MssqlErrorKind::QueryCancelled,
            "QueryCancelledError",
        ),
    ];

    #[cfg(feature = "pyo3")]
    Python::initialize();
    for (code, expected_kind, expected_py_class) in error_cases {
        let err = client
            .execute(format!("SELECT RAISE_ERROR_{code}"), vec![])
            .await
            .expect_err("expected server TokenError");
        assert_eq!(err.kind, expected_kind);
        assert_eq!(err.vendor_code, Some(code as i64));

        #[cfg(feature = "pyo3")]
        Python::attach(|py| {
            let py_err = mssql_error_to_py(py, err);
            let exc_val = py_err.value(py);
            let cls_name = exc_val.get_type().name().expect("type name").to_string();
            assert_eq!(cls_name, expected_py_class);
        });
        #[cfg(not(feature = "pyo3"))]
        let _ = expected_py_class;
    }
}

#[tokio::test]
async fn tds_vtbarrow_shm_export_and_bulk_load_roundtrip() {
    use _mssql::broker::{DIALECT_TAG_MSSQL, MssqlBrokerBackend};
    use _mssql::bulk_load::decode_shm_arrow_batches;

    let attn_counter = Arc::new(AtomicUsize::new(0));
    let addr = spawn_mock_tds_server(None, Arc::clone(&attn_counter)).await;
    let client = MssqlClient::new(loopback_config(addr)).expect("client");

    // Verify MssqlBrokerBackend dialect contract
    let backend: &MssqlBrokerBackend = client.broker();
    assert_eq!(backend.dialect_tag(), DIALECT_TAG_MSSQL);
    assert_eq!(backend.dialect(), "mssql");

    // 1. select_to_arrow exports result set into a VTBARROW POSIX SHM segment
    let delivery = client
        .select_to_arrow("SELECT id, name FROM users".to_string(), vec![], 0)
        .await
        .expect("select_to_arrow");
    let ArrowIpcDelivery::Shm {
        shm_name,
        byte_len,
        row_count,
        region,
    } = delivery
    else {
        panic!("threshold_rows=0 must always use shared memory");
    };
    assert_eq!(row_count, 2);
    assert!(byte_len > 64);

    // 2. load_from_arrow_shm reads the VTBARROW SHM segment and streams it over TDS 0x07 BulkLoad
    let decoded_batches = decode_shm_arrow_batches(&shm_name).expect("decode_shm_arrow_batches");
    assert_eq!(decoded_batches.len(), 1);
    assert_eq!(decoded_batches[0].num_rows(), 2);

    let loaded = client
        .load_from_arrow_shm("bulk_target".to_string(), shm_name.clone(), None)
        .await
        .expect("load_from_arrow_shm");
    assert_eq!(loaded, 2);
    drop(region);

    // 3. stream_arrow_batches chunks rows into VTBARROW SHM segments
    let chunks = client
        .stream_arrow_batches("SELECT id, name FROM users".to_string(), vec![], 1)
        .await
        .expect("stream_arrow_batches");
    assert_eq!(chunks.len(), 2);
    assert_eq!(chunks[0].2, 1);
    assert_eq!(chunks[1].2, 1);
}

#[tokio::test]
async fn tds_typed_arrow_export_and_bulk_load_roundtrip() {
    use _mssql::bulk_load::{decode_arrow_ipc_batches, decode_shm_arrow_batches};

    let attn_counter = Arc::new(AtomicUsize::new(0));
    let bulk_counter = Arc::new(AtomicUsize::new(0));
    let bulk_payloads = Arc::new(tokio::sync::Mutex::new(Vec::<Vec<u8>>::new()));
    let addr = spawn_mock_tds_server_with_counters(
        None,
        Arc::clone(&attn_counter),
        Arc::clone(&bulk_counter),
        Arc::clone(&bulk_payloads),
    )
    .await;
    let client = MssqlClient::new(loopback_config(addr)).expect("client");

    // 1. Inline delivery
    let inline = client
        .select_to_arrow("SELECT_TYPED_ARROW".to_string(), vec![], 10)
        .await
        .expect("inline typed arrow");
    let ArrowIpcDelivery::Inline {
        ipc_bytes,
        row_count,
        columns,
    } = inline
    else {
        panic!("3 rows with threshold_rows=10 must stay inline");
    };
    assert_eq!(row_count, 3);
    assert_eq!(columns, ["amount", "event_time", "item_id"]);
    let inline_batches = decode_arrow_ipc_batches(&ipc_bytes).expect("decode inline batches");
    assert_eq!(inline_batches.len(), 1);
    assert_typed_arrow_batch(&inline_batches[0]);

    // 2. SHM delivery + BulkLoad round-trip over TDS 0x07
    let shm = client
        .select_to_arrow("SELECT_TYPED_ARROW".to_string(), vec![], 0)
        .await
        .expect("shm typed arrow");
    let ArrowIpcDelivery::Shm {
        shm_name,
        row_count,
        region,
        ..
    } = shm
    else {
        panic!("threshold_rows=0 must use shared memory");
    };
    assert_eq!(row_count, 3);
    let shm_batches = decode_shm_arrow_batches(&shm_name).expect("decode shm batches");
    assert_eq!(shm_batches.len(), 1);
    assert_typed_arrow_batch(&shm_batches[0]);

    let loaded = client
        .load_from_arrow_shm("bulk_typed_target".to_string(), shm_name, None)
        .await
        .expect("bulk load typed arrow batch");
    assert_eq!(loaded, 3);
    assert_eq!(bulk_counter.load(Ordering::SeqCst), 1);
    assert_typed_bulk_load_wire_payloads(&bulk_payloads.lock().await);
    drop(region);
}

#[tokio::test]
async fn tds_typed_arrow_wire_encoding_roundtrips_over_duplex() {
    use _mssql::arrow_export::query_result_to_arrow;
    use _mssql::bulk_load::{MssqlBatchReader, decode_arrow_ipc_batches};
    use _mssql::codecs::MssqlQueryResult;
    use futures_util::TryStreamExt;
    use tokio_util::compat::TokioAsyncWriteCompatExt;

    let (client_io, server_io) = tokio::io::duplex(64 * 1024);
    let bulk_counter = Arc::new(AtomicUsize::new(0));
    let bulk_payloads = Arc::new(tokio::sync::Mutex::new(Vec::<Vec<u8>>::new()));

    let server_task = tokio::spawn(serve_mock_tds_connection(
        server_io,
        None,
        Arc::new(AtomicUsize::new(0)),
        Arc::clone(&bulk_counter),
        Arc::clone(&bulk_payloads),
    ));

    let mut tib_cfg = tiberius::Config::new();
    tib_cfg.host("127.0.0.1");
    tib_cfg.port(1433);
    tib_cfg.authentication(tiberius::AuthMethod::sql_server("sa", "Secret123!"));
    tib_cfg.encryption(tiberius::EncryptionLevel::NotSupported);

    let mut tib_client = tiberius::Client::connect(tib_cfg, client_io.compat_write())
        .await
        .expect("tiberius duplex connect");

    let mut stream = tib_client
        .query("SELECT_TYPED_ARROW", &[])
        .await
        .expect("query SELECT_TYPED_ARROW");
    let mut query_result = MssqlQueryResult::default();
    while let Some(item) = stream.try_next().await.expect("next query item") {
        match item {
            tiberius::QueryItem::Metadata(meta) => {
                query_result.columns = MssqlQueryResult::extract_columns(meta.columns());
            }
            tiberius::QueryItem::Row(row) => {
                if query_result.columns.is_empty() {
                    query_result.columns = MssqlQueryResult::extract_columns(row.columns());
                }
                query_result
                    .rows
                    .push(MssqlQueryResult::decode_row(&row).expect("decode row"));
            }
        }
    }
    drop(stream);

    let ArrowIpcDelivery::Inline {
        ipc_bytes,
        row_count,
        ..
    } = query_result_to_arrow(&query_result, 10).expect("inline typed arrow")
    else {
        panic!("3 rows with threshold_rows=10 must stay inline");
    };
    assert_eq!(row_count, 3);

    let batches = decode_arrow_ipc_batches(&ipc_bytes).expect("decode ipc");
    assert_eq!(batches.len(), 1);
    let batch = &batches[0];
    assert_typed_arrow_batch(batch);

    let reader = MssqlBatchReader::bind(batch, None).expect("bind bulk reader");
    let mut bulk_req = tib_client
        .bulk_insert("bulk_typed_target")
        .await
        .expect("bulk_insert");
    for row_idx in 0..reader.num_rows() {
        let token_row = reader.build_row(row_idx).expect("build token row");
        bulk_req.send(token_row).await.expect("send bulk row");
    }
    let bulk_res = bulk_req.finalize().await.expect("finalize bulk load");
    assert_eq!(bulk_res.total(), 3);
    assert_eq!(bulk_counter.load(Ordering::SeqCst), 1);
    assert_typed_bulk_load_wire_payloads(&bulk_payloads.lock().await);

    drop(tib_client);
    server_task.await.expect("server task clean exit");
}

#[tokio::test]
async fn tds_fedauth_aad_token_login7_wire_and_set_aad_token_reconnect() {
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let addr = listener.local_addr().expect("local_addr");
    let captured_logins = Arc::new(tokio::sync::Mutex::new(Vec::<Vec<u8>>::new()));
    let captured_clone = Arc::clone(&captured_logins);

    let server_task = tokio::spawn(async move {
        for conn_idx in 0..2 {
            let Ok((mut stream, _)) = listener.accept().await else {
                break;
            };
            let (pkt_ty, _prelogin_payload) =
                read_tds_message(&mut stream).await.expect("read prelogin");
            assert_eq!(pkt_ty, PKT_PRELOGIN);
            stream
                .write_all(&build_prelogin_response_not_supported())
                .await
                .expect("write prelogin resp");

            let (pkt_ty, login_payload) = read_tds_message(&mut stream).await.expect("read login7");
            assert_eq!(pkt_ty, PKT_LOGIN7);
            captured_clone.lock().await.push(login_payload);

            let mut login_resp = Vec::new();
            append_loginack_token(&mut login_resp);
            append_done_token(&mut login_resp, 0xFD, 0, 0, 0);
            stream
                .write_all(&wrap_tds_packet(PKT_TABULAR_RESULT, &login_resp))
                .await
                .expect("write loginack");

            if let Ok((cmd_ty, _)) = read_tds_message(&mut stream).await {
                assert_eq!(cmd_ty, PKT_RPC);
                let mut resp = Vec::new();
                append_two_col_resultset(&mut resp, &[(1, "ok")]);
                append_done_token(&mut resp, 0xFF, 0x0010, 0xC1, 1);
                append_done_token(&mut resp, 0xFE, 0, 0, 0);
                let _ = stream
                    .write_all(&wrap_tds_packet(PKT_TABULAR_RESULT, &resp))
                    .await;
            }
            if conn_idx == 0 {
                drop(stream);
            }
        }
    });

    let mut cfg = loopback_config(addr);
    cfg.password = "SqlServerSecretShouldNotBeSent".to_string();
    cfg.aad_token = Some("test-token-placeholder-aad-1".to_string());
    cfg.validate().expect("valid aad_token config");

    let dbg_str = format!("{cfg:?}");
    assert!(dbg_str.contains("[REDACTED]"));
    assert!(!dbg_str.contains("test-token-placeholder-aad-1"));
    assert!(!dbg_str.contains("SqlServerSecretShouldNotBeSent"));

    let tib_dbg = format!(
        "{:?}",
        cfg.to_tiberius_config("127.0.0.1", addr.port(), false)
    );
    assert!(tib_dbg.contains("AADToken"));
    assert!(!tib_dbg.contains("test-token-placeholder-aad-1"));

    let mut blank_cfg = cfg.clone();
    blank_cfg.aad_token = Some("   ".to_string());
    assert!(blank_cfg.validate().is_err());

    let client = MssqlClient::new(cfg).expect("client");
    let rows = client
        .query("SELECT 1".to_string(), vec![])
        .await
        .expect("first query with aad_token_1");
    assert_eq!(rows.rows.len(), 1);

    client
        .config()
        .set_aad_token(Some("   ".to_string()))
        .expect_err("blank aad_token must be rejected");
    client
        .config()
        .set_aad_token(Some("test-token-placeholder-aad-2".to_string()))
        .expect("set_aad_token updates stored token");

    let _ = client.query("SELECT 1".to_string(), vec![]).await;
    let _ = client.query("SELECT 1".to_string(), vec![]).await;

    let logins = captured_logins.lock().await;
    assert_eq!(logins.len(), 2);
    let first_utf16: Vec<u8> = "test-token-placeholder-aad-1"
        .encode_utf16()
        .flat_map(u16::to_le_bytes)
        .collect();
    let second_utf16: Vec<u8> = "test-token-placeholder-aad-2"
        .encode_utf16()
        .flat_map(u16::to_le_bytes)
        .collect();
    assert!(
        logins[0]
            .windows(first_utf16.len())
            .any(|w| w == first_utf16.as_slice()),
        "first LOGIN7 must carry FEDAUTH AAD token 1"
    );
    assert!(
        logins[1]
            .windows(second_utf16.len())
            .any(|w| w == second_utf16.as_slice()),
        "second LOGIN7 after set_aad_token must carry FEDAUTH AAD token 2"
    );

    client
        .config()
        .set_aad_token(None)
        .expect("clearing aad_token restores SQL auth");
    let sql_tib_dbg = format!(
        "{:?}",
        client
            .config()
            .to_tiberius_config("127.0.0.1", addr.port(), false)
    );
    assert!(sql_tib_dbg.contains("SqlServer"));
    assert!(!sql_tib_dbg.contains("AADToken"));

    server_task.abort();
}

async fn spawn_tls_first_server(
    versions: &[&'static rustls::SupportedProtocolVersion],
) -> (
    std::net::SocketAddr,
    Vec<u8>,
    tokio::task::JoinHandle<Option<(rustls::ProtocolVersion, rustls::NamedGroup)>>,
) {
    let rcgen::CertifiedKey { cert, signing_key } =
        rcgen::generate_simple_self_signed(vec!["localhost".to_string()]).expect("self-signed");
    let key = rustls::pki_types::PrivateKeyDer::try_from(signing_key.serialize_der())
        .expect("server key");
    let server_cfg = rustls::ServerConfig::builder_with_provider(Arc::new(
        rustls::crypto::aws_lc_rs::default_provider(),
    ))
    .with_protocol_versions(versions)
    .expect("versions")
    .with_no_client_auth()
    .with_single_cert(vec![cert.der().clone()], key)
    .expect("single cert");
    let acceptor = tokio_rustls::TlsAcceptor::from(Arc::new(server_cfg));
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let addr = listener.local_addr().expect("local addr");
    let server = tokio::spawn(async move {
        let (sock, _) = listener.accept().await.expect("accept");
        let mut tls = acceptor.accept(sock).await.ok()?;
        let negotiated = {
            let session = tls.get_ref().1;
            (
                session.protocol_version()?,
                session.negotiated_key_exchange_group()?.name(),
            )
        };
        let _ = tls.shutdown().await;
        Some(negotiated)
    });
    (addr, cert.pem().into_bytes(), server)
}

fn strict_encryption_config(
    addr: std::net::SocketAddr,
    ca_pem: Vec<u8>,
    tls_profile: &str,
) -> MssqlClientConfig {
    let dsn = format!(
        "mssql://sa:Secret123!@127.0.0.1:{}/tempdb?encrypt=strict&tls_profile={tls_profile}",
        addr.port()
    );
    let mut cfg = MssqlClientConfig::from_dsn(&dsn).expect("valid DSN");
    cfg.ca_pem = Some(ca_pem);
    cfg.server_name = Some("localhost".to_string());
    cfg.connect_timeout = Duration::from_secs(5);
    cfg
}

#[tokio::test]
async fn tds8_strict_encryption_applies_the_tls_profile_before_prelogin() {
    let (addr, ca_pem, server) = spawn_tls_first_server(rustls::DEFAULT_VERSIONS).await;
    let cfg = strict_encryption_config(addr, ca_pem, "strict");
    let _ = MssqlSession::connect(&cfg).await;
    assert_eq!(
        server.await.expect("server task"),
        Some((
            rustls::ProtocolVersion::TLSv1_3,
            rustls::NamedGroup::X25519MLKEM768
        ))
    );

    let (addr, ca_pem, server) = spawn_tls_first_server(&[&rustls::version::TLS12]).await;
    let cfg = strict_encryption_config(addr, ca_pem, "strict");
    let err = MssqlSession::connect(&cfg)
        .await
        .err()
        .expect("strict profile must not fall back to TLS 1.2");
    assert_eq!(err.kind, MssqlErrorKind::ConnectionFailure, "{err}");
    assert_eq!(server.await.expect("server task"), None);

    let (addr, ca_pem, server) = spawn_tls_first_server(&[&rustls::version::TLS12]).await;
    let cfg = strict_encryption_config(addr, ca_pem, "compatible");
    let _ = MssqlSession::connect(&cfg).await;
    assert_eq!(
        server
            .await
            .expect("server task")
            .map(|(version, _)| version),
        Some(rustls::ProtocolVersion::TLSv1_2)
    );
}

fn extract_prelogin_instopt(payload: &[u8]) -> Option<Vec<u8>> {
    let mut idx = 0;
    while idx < payload.len() {
        let token = payload[idx];
        if token == 0xFF {
            break;
        }
        if idx + 5 > payload.len() {
            return None;
        }
        let offset = usize::from(u16::from_be_bytes([payload[idx + 1], payload[idx + 2]]));
        let len = usize::from(u16::from_be_bytes([payload[idx + 3], payload[idx + 4]]));
        if token == 0x02 {
            return payload.get(offset..offset + len).map(<[u8]>::to_vec);
        }
        idx += 5;
    }
    None
}

async fn spawn_named_instance_tds_server()
-> (std::net::SocketAddr, Arc<std::sync::Mutex<Option<Vec<u8>>>>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let addr = listener.local_addr().expect("local_addr");
    let captured_instopt = Arc::new(std::sync::Mutex::new(None));
    let captured_clone = Arc::clone(&captured_instopt);

    tokio::spawn(async move {
        while let Ok((mut stream, _)) = listener.accept().await {
            let instopt_slot = Arc::clone(&captured_clone);
            tokio::spawn(async move {
                let Ok((pkt_ty, prelogin_payload)) = read_tds_message(&mut stream).await else {
                    return;
                };
                assert_eq!(pkt_ty, PKT_PRELOGIN);
                if let Ok(mut guard) = instopt_slot.lock() {
                    *guard = extract_prelogin_instopt(&prelogin_payload);
                }
                let _ = stream
                    .write_all(&build_prelogin_response_not_supported())
                    .await;

                let Ok((pkt_ty, _)) = read_tds_message(&mut stream).await else {
                    return;
                };
                assert_eq!(pkt_ty, PKT_LOGIN7);

                let mut login_resp = Vec::new();
                append_loginack_token(&mut login_resp);
                append_done_token(&mut login_resp, 0xFD, 0, 0, 0);
                let _ = stream
                    .write_all(&wrap_tds_packet(PKT_TABULAR_RESULT, &login_resp))
                    .await;
            });
        }
    });

    (addr, captured_instopt)
}

async fn spawn_mock_sql_browser(
    instance_name: &str,
    live_port: u16,
) -> (std::net::SocketAddr, Arc<AtomicUsize>) {
    let socket = tokio::net::UdpSocket::bind("127.0.0.1:0")
        .await
        .expect("bind udp");
    let addr = socket.local_addr().expect("udp local_addr");
    let counter = Arc::new(AtomicUsize::new(0));
    let counter_clone = Arc::clone(&counter);
    let instance_owned = instance_name.to_string();

    tokio::spawn(async move {
        let mut buf = [0_u8; 512];
        while let Ok((len, peer)) = socket.recv_from(&mut buf).await {
            let req = &buf[..len];
            assert_eq!(req.first().copied(), Some(_mssql::browser::CLNT_UCAST_INST));
            assert_eq!(req.last().copied(), Some(0x00));
            counter_clone.fetch_add(1, Ordering::SeqCst);

            let payload = format!(
                "ServerName;127.0.0.1;InstanceName;{instance_owned};IsClustered;No;Version;16.0.1000.0;tcp;{live_port};;"
            );
            let payload_bytes = payload.as_bytes();
            let resp_len = u16::try_from(payload_bytes.len()).expect("len fits u16");
            let mut resp = Vec::with_capacity(3 + payload_bytes.len());
            resp.push(_mssql::browser::SVR_RESP);
            resp.extend_from_slice(&resp_len.to_le_bytes());
            resp.extend_from_slice(payload_bytes);
            let _ = socket.send_to(&resp, peer).await;
        }
    });

    (addr, counter)
}

#[tokio::test]
async fn tds_named_instance_browser_resolution_stale_cache_retry_and_explicit_port_bypass() {
    _mssql::browser::clear_browser_cache();

    let dead_listener = TcpListener::bind("127.0.0.1:0").await.expect("bind dead");
    let dead_port = dead_listener.local_addr().expect("dead addr").port();
    drop(dead_listener);

    let (live_addr, captured_instopt) = spawn_named_instance_tds_server().await;
    let live_port = live_addr.port();
    let (browser_addr, udp_requests) = spawn_mock_sql_browser("SQLEXPRESS", live_port).await;

    _mssql::browser::cache_instance_port("127.0.0.1", "SQLEXPRESS", dead_port);

    let mut cfg = MssqlClientConfig::from_dsn(
        r"mssql://sa:Secret123!@127.0.0.1\SQLEXPRESS/tempdb?encrypt=not_supported",
    )
    .expect("valid named-instance DSN");
    cfg.browser_port = browser_addr.port();
    cfg.encryption = MssqlEncryptionMode::Disabled;
    cfg.connect_timeout = Duration::from_secs(2);
    cfg.query_timeout = Duration::from_secs(5);

    let session = MssqlSession::connect(&cfg).await.expect(
        "connect should invalidate stale cached port, re-query Browser, and dial live_port",
    );
    assert_eq!(session.routed_port(), live_port);
    assert_eq!(udp_requests.load(Ordering::SeqCst), 1);
    assert_eq!(
        captured_instopt.lock().unwrap().as_deref(),
        Some(b"SQLEXPRESS\0".as_slice())
    );
    assert_eq!(
        _mssql::browser::resolve_instance_port(
            "127.0.0.1",
            "SQLEXPRESS",
            browser_addr.port(),
            Duration::from_secs(1),
        )
        .await
        .expect("cache should hold refreshed live_port"),
        (live_port, true)
    );

    if let Ok(mut guard) = captured_instopt.lock() {
        *guard = None;
    }

    let mut explicit_cfg = cfg.clone();
    explicit_cfg.port = Some(live_port);
    let explicit_session = MssqlSession::connect(&explicit_cfg)
        .await
        .expect("explicit port should connect directly with zero UDP queries");
    assert_eq!(explicit_session.routed_port(), live_port);
    assert_eq!(udp_requests.load(Ordering::SeqCst), 1);
    assert_eq!(
        captured_instopt.lock().unwrap().as_deref(),
        Some(b"SQLEXPRESS\0".as_slice())
    );

    _mssql::browser::clear_browser_cache();
}
