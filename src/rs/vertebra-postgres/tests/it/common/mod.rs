//! Shared PostgreSQL wire-protocol mock builders and handshake helpers for integration tests.

#![allow(
    dead_code,
    reason = "shared wire builders are imported selectively by multiple integration test binaries"
)]

use std::collections::BTreeMap;
use std::time::Duration;

use _postgres::PoolerMode;
use _postgres::config::{PostgresConfig, RawPostgresOptions};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;

pub const BOOL_OID: i32 = 16;
pub const NAME_OID: i32 = 19;
pub const INT2_OID: i32 = 21;
pub const INT4_OID: i32 = 23;
pub const TEXT_OID: i32 = 25;
pub const OID_OID: i32 = 26;
pub const NAME_ARRAY_OID: i32 = 1003;

pub fn push_cstring(out: &mut Vec<u8>, s: &str) {
    out.extend_from_slice(s.as_bytes());
    out.push(0);
}

pub fn build_backend_frame(tag: u8, payload: &[u8]) -> Vec<u8> {
    let len = (4 + payload.len()) as u32;
    let mut out = Vec::with_capacity(5 + payload.len());
    out.push(tag);
    out.extend_from_slice(&len.to_be_bytes());
    out.extend_from_slice(payload);
    out
}

pub fn auth_ok_frame() -> Vec<u8> {
    build_backend_frame(b'R', &0_i32.to_be_bytes())
}

pub fn parameter_status_frame(name: &str, value: &str) -> Vec<u8> {
    let mut body = Vec::with_capacity(name.len() + value.len() + 2);
    push_cstring(&mut body, name);
    push_cstring(&mut body, value);
    build_backend_frame(b'S', &body)
}

pub fn backend_key_frame(pid: i32, secret: i32) -> Vec<u8> {
    let mut body = Vec::with_capacity(8);
    body.extend_from_slice(&pid.to_be_bytes());
    body.extend_from_slice(&secret.to_be_bytes());
    build_backend_frame(b'K', &body)
}

pub fn ready_for_query_frame(status: u8) -> Vec<u8> {
    build_backend_frame(b'Z', &[status])
}

pub fn command_complete_frame(tag: &str) -> Vec<u8> {
    let mut body = Vec::with_capacity(tag.len() + 1);
    push_cstring(&mut body, tag);
    build_backend_frame(b'C', &body)
}

pub fn notice_frame(message: &str) -> Vec<u8> {
    let mut body = Vec::new();
    body.extend_from_slice(b"SNOTICE\0C00000\0M");
    body.extend_from_slice(message.as_bytes());
    body.extend_from_slice(b"\0\0");
    build_backend_frame(b'N', &body)
}

pub fn error_response_frame(severity: &str, sqlstate: &str, message: &str) -> Vec<u8> {
    let mut body = Vec::new();
    for (tag, val) in [
        (b'S', severity),
        (b'V', severity),
        (b'C', sqlstate),
        (b'M', message),
    ] {
        body.push(tag);
        push_cstring(&mut body, val);
    }
    body.push(0);
    build_backend_frame(b'E', &body)
}

pub fn copy_both_response_frame(format: u8, col_formats: &[u16]) -> Vec<u8> {
    let mut body = Vec::with_capacity(3 + 2 * col_formats.len());
    body.push(format);
    body.extend_from_slice(&(col_formats.len() as u16).to_be_bytes());
    for &cf in col_formats {
        body.extend_from_slice(&cf.to_be_bytes());
    }
    build_backend_frame(b'W', &body)
}

pub fn copy_data_frame(payload: &[u8]) -> Vec<u8> {
    build_backend_frame(b'd', payload)
}

pub fn copy_done_frame() -> Vec<u8> {
    build_backend_frame(b'c', &[])
}

pub fn row_description_with_fmts(cols: &[(&str, i32)], res_fmts: &[i16]) -> Vec<u8> {
    let mut rd = Vec::new();
    rd.extend_from_slice(&(cols.len() as i16).to_be_bytes());
    for (idx, &(name, oid)) in cols.iter().enumerate() {
        let fmt = if res_fmts.len() == 1 {
            res_fmts[0]
        } else {
            res_fmts.get(idx).copied().unwrap_or(0)
        };
        push_cstring(&mut rd, name);
        rd.extend_from_slice(&0_i32.to_be_bytes());
        rd.extend_from_slice(&0_i16.to_be_bytes());
        rd.extend_from_slice(&oid.to_be_bytes());
        rd.extend_from_slice(&(-1_i16).to_be_bytes());
        rd.extend_from_slice(&(-1_i32).to_be_bytes());
        rd.extend_from_slice(&fmt.to_be_bytes());
    }
    build_backend_frame(b'T', &rd)
}

pub fn row_description_frame(cols: &[(&str, i32)]) -> Vec<u8> {
    row_description_with_fmts(cols, &[])
}

pub fn data_row_formatted(
    cols: &[(&str, i32)],
    res_fmts: &[i16],
    cells: &[Option<&str>],
) -> Vec<u8> {
    let mut dr = Vec::new();
    dr.extend_from_slice(&(cells.len() as i16).to_be_bytes());
    for (idx, cell) in cells.iter().enumerate() {
        let fmt = if res_fmts.len() == 1 {
            res_fmts[0]
        } else {
            res_fmts.get(idx).copied().unwrap_or(0)
        };
        match cell {
            Some(s) => {
                let encoded: Vec<u8> = if fmt == 1 {
                    match cols[idx].1 {
                        OID_OID => s.parse::<u32>().expect("u32").to_be_bytes().to_vec(),
                        INT4_OID => s.parse::<i32>().expect("i32").to_be_bytes().to_vec(),
                        INT2_OID => s.parse::<i16>().expect("i16").to_be_bytes().to_vec(),
                        BOOL_OID => vec![u8::from(*s == "t")],
                        _ => s.as_bytes().to_vec(),
                    }
                } else {
                    s.as_bytes().to_vec()
                };
                dr.extend_from_slice(&(encoded.len() as i32).to_be_bytes());
                dr.extend_from_slice(&encoded);
            }
            None => dr.extend_from_slice(&(-1_i32).to_be_bytes()),
        }
    }
    build_backend_frame(b'D', &dr)
}

pub fn data_row_frame(cells: &[Option<&str>]) -> Vec<u8> {
    let mut dr = Vec::new();
    dr.extend_from_slice(&(cells.len() as i16).to_be_bytes());
    for cell in cells {
        match cell {
            Some(s) => {
                dr.extend_from_slice(&(s.len() as i32).to_be_bytes());
                dr.extend_from_slice(s.as_bytes());
            }
            None => dr.extend_from_slice(&(-1_i32).to_be_bytes()),
        }
    }
    build_backend_frame(b'D', &dr)
}

pub fn extended_select_response(
    param_oids: &[u32],
    cols: &[(&str, i32)],
    rows: &[Vec<Option<&str>>],
    include_close_complete: bool,
) -> Vec<u8> {
    let mut out = Vec::new();
    out.extend_from_slice(&build_backend_frame(b'1', &[]));
    let mut pd = Vec::with_capacity(2 + 4 * param_oids.len());
    pd.extend_from_slice(&(param_oids.len() as i16).to_be_bytes());
    for &oid in param_oids {
        pd.extend_from_slice(&oid.to_be_bytes());
    }
    out.extend_from_slice(&build_backend_frame(b't', &pd));
    out.extend_from_slice(&row_description_frame(cols));
    out.extend_from_slice(&build_backend_frame(b'2', &[]));
    out.extend_from_slice(&row_description_frame(cols));
    for row in rows {
        out.extend_from_slice(&data_row_frame(row));
    }
    out.extend_from_slice(&command_complete_frame(&format!("SELECT {}", rows.len())));
    if include_close_complete {
        out.extend_from_slice(&build_backend_frame(b'3', &[]));
    }
    out.extend_from_slice(&ready_for_query_frame(b'I'));
    out
}

pub fn identify_system_response(
    systemid: &str,
    timeline: &str,
    xlogpos: &str,
    dbname: Option<&str>,
) -> Vec<u8> {
    let cols = [
        ("systemid", TEXT_OID),
        ("timeline", INT4_OID),
        ("xlogpos", TEXT_OID),
        ("dbname", TEXT_OID),
    ];
    let mut out = Vec::new();
    out.extend_from_slice(&row_description_frame(&cols));
    out.extend_from_slice(&data_row_frame(&[
        Some(systemid),
        Some(timeline),
        Some(xlogpos),
        dbname,
    ]));
    out.extend_from_slice(&command_complete_frame("IDENTIFY_SYSTEM"));
    out.extend_from_slice(&ready_for_query_frame(b'I'));
    out
}

pub fn slot_columns() -> Vec<(&'static str, i32)> {
    vec![
        ("current_database", NAME_OID),
        ("database", NAME_OID),
        ("slot_type", TEXT_OID),
        ("plugin", NAME_OID),
        ("active", BOOL_OID),
        ("restart_lsn", TEXT_OID),
        ("confirmed_flush_lsn", TEXT_OID),
        ("wal_status", TEXT_OID),
    ]
}

pub fn pub_columns_pg15() -> Vec<(&'static str, i32)> {
    vec![
        ("pubname", NAME_OID),
        ("puballtables", BOOL_OID),
        ("pubinsert", BOOL_OID),
        ("pubupdate", BOOL_OID),
        ("pubdelete", BOOL_OID),
        ("pubtruncate", BOOL_OID),
        ("pubviaroot", BOOL_OID),
        ("schemaname", NAME_OID),
        ("tablename", NAME_OID),
        ("attnames", NAME_ARRAY_OID),
        ("rowfilter", TEXT_OID),
    ]
}

pub fn pub_columns_pg14() -> Vec<(&'static str, i32)> {
    vec![
        ("pubname", NAME_OID),
        ("puballtables", BOOL_OID),
        ("pubinsert", BOOL_OID),
        ("pubupdate", BOOL_OID),
        ("pubdelete", BOOL_OID),
        ("pubtruncate", BOOL_OID),
        ("pubviaroot", BOOL_OID),
        ("schemaname", NAME_OID),
        ("tablename", NAME_OID),
    ]
}

pub async fn read_startup_params(socket: &mut TcpStream) -> BTreeMap<String, String> {
    let mut first8 = [0_u8; 8];
    socket
        .read_exact(&mut first8)
        .await
        .expect("read startup header");
    let mut len = u32::from_be_bytes([first8[0], first8[1], first8[2], first8[3]]) as usize;
    let mut code = u32::from_be_bytes([first8[4], first8[5], first8[6], first8[7]]);
    if len == 8 && code == 80_877_103 {
        socket.write_all(b"N").await.expect("reject SSLRequest");
        socket.flush().await.expect("flush SSL N");
        socket
            .read_exact(&mut first8)
            .await
            .expect("read post-SSL startup header");
        len = u32::from_be_bytes([first8[0], first8[1], first8[2], first8[3]]) as usize;
        code = u32::from_be_bytes([first8[4], first8[5], first8[6], first8[7]]);
    }
    assert_eq!(code, 0x0003_0000, "expected PostgreSQL Protocol 3.0");
    let mut body = vec![0_u8; len - 8];
    socket
        .read_exact(&mut body)
        .await
        .expect("read startup body");
    assert_eq!(body.last().copied(), Some(0));
    let mut parts = body[..body.len() - 1].split(|&b| b == 0);
    let mut map = BTreeMap::new();
    while let Some(k) = parts.next() {
        if k.is_empty() {
            break;
        }
        let v = parts.next().expect("startup parameter value");
        map.insert(
            String::from_utf8(k.to_vec()).expect("utf8 startup key"),
            String::from_utf8(v.to_vec()).expect("utf8 startup val"),
        );
    }
    map
}

pub async fn complete_startup_ready_version(
    socket: &mut TcpStream,
    pid: i32,
    server_version: &str,
) -> BTreeMap<String, String> {
    let params = read_startup_params(socket).await;
    let mut banner = Vec::new();
    banner.extend_from_slice(&auth_ok_frame());
    banner.extend_from_slice(&parameter_status_frame("server_version", server_version));
    banner.extend_from_slice(&parameter_status_frame("client_encoding", "UTF8"));
    if let Some(app) = params.get("application_name") {
        banner.extend_from_slice(&parameter_status_frame("application_name", app));
    }
    banner.extend_from_slice(&backend_key_frame(pid, 0x2233_4455));
    banner.extend_from_slice(&ready_for_query_frame(b'I'));
    socket
        .write_all(&banner)
        .await
        .expect("write startup banner");
    socket.flush().await.expect("flush startup banner");
    params
}

pub fn read_cstring(buf: &[u8], pos: &mut usize) -> String {
    let start = *pos;
    while *pos < buf.len() && buf[*pos] != 0 {
        *pos += 1;
    }
    let s = String::from_utf8(buf[start..*pos].to_vec()).expect("utf8 cstring");
    assert!(*pos < buf.len(), "unterminated cstring");
    *pos += 1;
    s
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CapturedExtendedQuery {
    pub sql: String,
    pub param_oids: Vec<u32>,
    pub params: Vec<Option<String>>,
    pub saw_close_portal: bool,
}

#[derive(Debug, PartialEq, Eq)]
pub enum FrontendExchange {
    SimpleQuery(String),
    Extended(CapturedExtendedQuery),
    CopyDone,
    Terminate,
    Other(u8, Vec<u8>),
    Eof,
}

pub async fn read_frontend_exchange(socket: &mut TcpStream) -> FrontendExchange {
    let mut hdr = [0_u8; 5];
    if socket.read_exact(&mut hdr).await.is_err() {
        return FrontendExchange::Eof;
    }
    let first_tag = hdr[0];
    let first_len = u32::from_be_bytes([hdr[1], hdr[2], hdr[3], hdr[4]]) as usize;
    assert!(
        first_len >= 4,
        "invalid frontend frame length {first_len} for tag {}",
        first_tag as char
    );
    let mut first_body = vec![0_u8; first_len - 4];
    if !first_body.is_empty() && socket.read_exact(&mut first_body).await.is_err() {
        return FrontendExchange::Eof;
    }

    match first_tag {
        b'Q' => {
            assert_eq!(first_body.last().copied(), Some(0));
            let sql = String::from_utf8(first_body[..first_body.len() - 1].to_vec())
                .expect("utf8 simple query");
            FrontendExchange::SimpleQuery(sql)
        }
        b'c' => FrontendExchange::CopyDone,
        b'X' => FrontendExchange::Terminate,
        b'P' | b'C' => {
            let mut sql = String::new();
            let mut param_oids = Vec::new();
            let mut params = Vec::new();
            let mut saw_close_portal = false;

            let mut cur_tag = first_tag;
            let mut cur_body = first_body;
            loop {
                match cur_tag {
                    b'P' => {
                        let mut pos = 0;
                        let _stmt = read_cstring(&cur_body, &mut pos);
                        sql = read_cstring(&cur_body, &mut pos);
                        let n = i16::from_be_bytes([cur_body[pos], cur_body[pos + 1]]) as usize;
                        pos += 2;
                        param_oids.clear();
                        for _ in 0..n {
                            let oid = u32::from_be_bytes([
                                cur_body[pos],
                                cur_body[pos + 1],
                                cur_body[pos + 2],
                                cur_body[pos + 3],
                            ]);
                            pos += 4;
                            param_oids.push(oid);
                        }
                    }
                    b'B' => {
                        let mut pos = 0;
                        let _portal = read_cstring(&cur_body, &mut pos);
                        let _stmt = read_cstring(&cur_body, &mut pos);
                        let fmt_n = i16::from_be_bytes([cur_body[pos], cur_body[pos + 1]]) as usize;
                        pos += 2 + 2 * fmt_n;
                        let val_n = i16::from_be_bytes([cur_body[pos], cur_body[pos + 1]]) as usize;
                        pos += 2;
                        params.clear();
                        for _ in 0..val_n {
                            let vlen = i32::from_be_bytes([
                                cur_body[pos],
                                cur_body[pos + 1],
                                cur_body[pos + 2],
                                cur_body[pos + 3],
                            ]);
                            pos += 4;
                            if vlen < 0 {
                                params.push(None);
                            } else {
                                let vlen = vlen as usize;
                                let s = String::from_utf8(cur_body[pos..pos + vlen].to_vec())
                                    .expect("utf8 bind param");
                                pos += vlen;
                                params.push(Some(s));
                            }
                        }
                    }
                    b'C' => {
                        if cur_body.first().copied() == Some(b'P') {
                            saw_close_portal = true;
                        }
                    }
                    b'D' | b'E' => {}
                    b'S' => {
                        return FrontendExchange::Extended(CapturedExtendedQuery {
                            sql,
                            param_oids,
                            params,
                            saw_close_portal,
                        });
                    }
                    other => panic!("unexpected frame inside extended batch: {}", other as char),
                }

                let mut next_hdr = [0_u8; 5];
                socket
                    .read_exact(&mut next_hdr)
                    .await
                    .expect("read next extended frame header");
                cur_tag = next_hdr[0];
                let next_len =
                    u32::from_be_bytes([next_hdr[1], next_hdr[2], next_hdr[3], next_hdr[4]])
                        as usize;
                cur_body = vec![0_u8; next_len - 4];
                if !cur_body.is_empty() {
                    socket
                        .read_exact(&mut cur_body)
                        .await
                        .expect("read next extended frame body");
                }
            }
        }
        other => FrontendExchange::Other(other, first_body),
    }
}

pub async fn assert_clean_terminate_to_eof(socket: &mut TcpStream) {
    let msg = tokio::time::timeout(Duration::from_secs(2), read_frontend_exchange(socket))
        .await
        .expect("timed out awaiting Terminate/EOF");
    assert_eq!(msg, FrontendExchange::Terminate);
    let eof = tokio::time::timeout(Duration::from_secs(2), read_frontend_exchange(socket))
        .await
        .expect("timed out awaiting EOF after Terminate");
    assert_eq!(eof, FrontendExchange::Eof);
}

pub fn config_with_mode(port: u16, mode: PoolerMode, timeout: Duration) -> PostgresConfig {
    let mut raw = RawPostgresOptions::new("127.0.0.1", "alice", "appdb");
    raw.port = i64::from(port);
    raw.sslmode = "disable".to_string();
    raw.connect_timeout = timeout.as_secs_f64();
    raw.pooler_mode = mode.as_str().to_string();
    raw.application_name = "vtb-repl-test".to_string();
    raw.session_gucs
        .insert("TimeZone".to_string(), "UTC".to_string());
    PostgresConfig::validate(raw).expect("valid config")
}

pub fn direct_config(port: u16) -> PostgresConfig {
    config_with_mode(port, PoolerMode::Direct, Duration::from_secs(3))
}
