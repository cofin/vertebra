//! In-process Tokio TDS 5.0 loopback server supporting plain TCP, TLS 1.3 (`rcgen`),
//! ENCRYPT4 RSA-OAEP-SHA1 negotiation, dynamic statements, scripted EED errors, and `ATTENTION`.

use std::io::BufReader;
use std::net::SocketAddr;
use std::path::Path;
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use _sybase::codecs::SybaseTypeId;
use _sybase::codecs::temporal::{encode_bigdatetime, encode_bigtime};
use _sybase::tds::auth::{
    TDS_MSG_HASARGS, TDS_MSG_SEC_ENCRYPT2, TDS_MSG_SEC_ENCRYPT3, TDS_MSG_SEC_ENCRYPT4,
    TDS_MSG_SEC_LOGPWD3, TDS_MSG_SEC_REMPWD3, TDS_MSG_SEC_SYMKEY, TDS_TOKEN_MSG,
};
use _sybase::tds::login::{TDS_LOG_FAIL, TDS_LOG_NEGOTIATE, TDS_LOG_SUCCEED};
use _sybase::tds::packet::{
    DEFAULT_MAX_MESSAGE_BYTES, PacketType, TDS_INITIAL_PACKET_SIZE, TdsPacketStream,
    write_tds_message,
};
use _sybase::tds::requests::{
    TDS_DYN_DEALLOC, TDS_DYN_EXEC, TDS_DYN_PREPARE, TDS_TOKEN_DYNAMIC, TDS_TOKEN_DYNAMIC2,
    TDS_TOKEN_LANGUAGE,
};
use _sybase::tds::rowfmt::TDS_ROW_NULLALLOWED;
use _sybase::tds::tokens::{DoneStatus, TdsToken, TokenStreamReader};
use chrono::{NaiveDate, NaiveTime};
use rsa::pkcs1::EncodeRsaPublicKey;
use rsa::{Oaep, RsaPrivateKey, RsaPublicKey};
use rustls::ServerConfig;
use rustls::pki_types::CertificateDer;
use sha1::Sha1;
use tokio::io::{AsyncRead, AsyncWrite, AsyncWriteExt};
use tokio::net::TcpListener;
use tokio::task::JoinHandle;
use tokio_rustls::TlsAcceptor;
use vertebra_core::tls::TlsProfile;

/// Golden multi-type SELECT SQL used to trigger the nine-column reply.
pub const GOLDEN_SELECT_SQL: &str = "SELECT CAST(7 AS INT) AS i, CAST(-12.34 AS NUMERIC(10,2)) AS n, CONVERT(MONEY, -1.0) AS m, CAST('hé' AS UNIVARCHAR(8)) AS u, CAST('x' AS UNITEXT) AS ut, CAST('2026-12-05 12:34:56.789012' AS BIGDATETIME) AS bdt, CAST('12:34:56.123456' AS BIGTIME) AS bt, CAST(NULL AS VARCHAR(8)) AS v, CAST(1 AS BIT) AS b";

/// Authentication mode simulated by [`LoopbackServer`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum MockAuthMode {
    Plain,
    Encrypt3,
    Encrypt4,
    OfferEncrypt2,
    RejectPlain,
}

/// Configuration for an in-process [`LoopbackServer`].
#[derive(Clone, Debug)]
pub struct LoopbackConfig {
    pub auth_mode: MockAuthMode,
    pub tls: bool,
    pub expected_user: String,
    pub expected_password: String,
    pub delay_query_ms: u64,
    pub chained_ddl_error: bool,
}

impl Default for LoopbackConfig {
    fn default() -> Self {
        Self {
            auth_mode: MockAuthMode::Plain,
            tls: false,
            expected_user: "sa".to_string(),
            expected_password: String::new(),
            delay_query_ms: 0,
            chained_ddl_error: false,
        }
    }
}

/// Recorded server-side wire telemetry captured during loopback tests.
#[derive(Clone, Debug, Default)]
pub struct LoopbackRecord {
    pub batches: Vec<String>,
    pub raw_login_packets: Vec<Vec<u8>>,
    pub decrypted_logpwd: Option<Vec<u8>>,
    pub decrypted_rempwd: Option<Vec<u8>>,
    pub decrypted_symkey: Option<Vec<u8>>,
    pub challenge_nonce: Option<Vec<u8>>,
}

/// Handle to a running loopback TDS 5.0 server; aborts its accept loop on `Drop`.
pub struct LoopbackServer {
    addr: SocketAddr,
    ca_pem: Option<Vec<u8>>,
    record: Arc<Mutex<LoopbackRecord>>,
    accept_task: JoinHandle<()>,
}

impl Drop for LoopbackServer {
    fn drop(&mut self) {
        self.accept_task.abort();
    }
}

fn lock_rec(m: &Mutex<LoopbackRecord>) -> std::sync::MutexGuard<'_, LoopbackRecord> {
    m.lock().unwrap_or_else(PoisonError::into_inner)
}

fn build_tls_acceptor() -> (TlsAcceptor, Vec<u8>) {
    vertebra_db::install_rustls_provider();
    let cert =
        rcgen::generate_simple_self_signed(vec!["localhost".to_string(), "127.0.0.1".to_string()])
            .expect("generate self-signed cert");
    let ca_pem = cert.cert.pem().into_bytes();
    let key_pem = cert.signing_key.serialize_pem().into_bytes();

    let certs: Vec<CertificateDer<'static>> =
        rustls_pemfile::certs(&mut BufReader::new(ca_pem.as_slice()))
            .collect::<Result<Vec<_>, _>>()
            .expect("parse cert");
    let key = rustls_pemfile::private_key(&mut BufReader::new(key_pem.as_slice()))
        .expect("parse key")
        .expect("private key");

    let provider = Arc::new(TlsProfile::Strict.crypto_provider());
    let server_cfg = ServerConfig::builder_with_provider(provider)
        .with_protocol_versions(TlsProfile::Strict.protocol_versions())
        .expect("tls 1.3 versions")
        .with_no_client_auth()
        .with_single_cert(certs, key)
        .expect("server cert");

    (TlsAcceptor::from(Arc::new(server_cfg)), ca_pem)
}

impl LoopbackServer {
    /// Bind `127.0.0.1:0` and spawn the loopback TDS 5.0 server task.
    pub async fn start(cfg: LoopbackConfig) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
        let addr = listener.local_addr().expect("local addr");
        let (tls_acceptor, ca_pem) = if cfg.tls {
            let (acc, pem) = build_tls_acceptor();
            (Some(acc), Some(pem))
        } else {
            (None, None)
        };
        let record = Arc::new(Mutex::new(LoopbackRecord::default()));
        let rec_clone = Arc::clone(&record);
        let cfg = Arc::new(cfg);

        let accept_task = tokio::spawn(async move {
            loop {
                let Ok((tcp, _)) = listener.accept().await else {
                    break;
                };
                let _ = tcp.set_nodelay(true);
                let cfg_conn = Arc::clone(&cfg);
                let rec_conn = Arc::clone(&rec_clone);
                let acc_conn = tls_acceptor.clone();
                tokio::spawn(async move {
                    if let Some(acceptor) = acc_conn {
                        if let Ok(tls_stream) = acceptor.accept(tcp).await {
                            handle_connection(tls_stream, cfg_conn, rec_conn).await;
                        }
                    } else {
                        handle_connection(tcp, cfg_conn, rec_conn).await;
                    }
                });
            }
        });

        Self {
            addr,
            ca_pem,
            record,
            accept_task,
        }
    }

    /// Return the bound loopback TCP port.
    #[must_use]
    pub fn port(&self) -> u16 {
        self.addr.port()
    }

    /// Return the self-signed CA certificate PEM when `tls == true`.
    #[must_use]
    pub fn ca_pem(&self) -> Option<&[u8]> {
        self.ca_pem.as_deref()
    }

    /// Return a snapshot of all recorded SQL batches and dynamic operations.
    #[must_use]
    pub fn recorded_batches(&self) -> Vec<String> {
        lock_rec(&self.record).batches.clone()
    }

    /// Return a full snapshot of the recorded server telemetry.
    #[must_use]
    pub fn snapshot(&self) -> LoopbackRecord {
        lock_rec(&self.record).clone()
    }
}

fn push_envchange(buf: &mut Vec<u8>, env_type: u8, new_val: &str, old_val: &str) {
    let mut body = Vec::new();
    body.push(env_type);
    body.push(new_val.len() as u8);
    body.extend_from_slice(new_val.as_bytes());
    body.push(old_val.len() as u8);
    body.extend_from_slice(old_val.as_bytes());
    buf.push(0xE3);
    buf.extend_from_slice(&(body.len() as u16).to_le_bytes());
    buf.extend_from_slice(&body);
}

fn push_loginack(buf: &mut Vec<u8>, status: u8) {
    let mut body = Vec::new();
    body.push(status);
    body.extend_from_slice(&[5, 0, 0, 0]);
    body.push(3);
    body.extend_from_slice(b"ASE");
    body.extend_from_slice(&[16, 0, 0, 0]);
    buf.push(0xAD);
    buf.extend_from_slice(&(body.len() as u16).to_le_bytes());
    buf.extend_from_slice(&body);
}

fn push_capability(buf: &mut Vec<u8>) {
    buf.push(0xE2);
    buf.extend_from_slice(&4_u16.to_le_bytes());
    buf.extend_from_slice(&[1, 1, 0xFF, 2]);
}

fn push_done(buf: &mut Vec<u8>, status: u16, count: i32) {
    buf.push(0xFD);
    buf.extend_from_slice(&status.to_le_bytes());
    buf.extend_from_slice(&0_u16.to_le_bytes());
    buf.extend_from_slice(&count.to_le_bytes());
}

fn push_eed(buf: &mut Vec<u8>, msgno: i32, severity: u8, sqlstate: &str, message: &str) {
    let mut body = Vec::new();
    body.extend_from_slice(&msgno.to_le_bytes());
    body.push(1);
    body.push(severity);
    body.push(sqlstate.len() as u8);
    body.extend_from_slice(sqlstate.as_bytes());
    body.push(0);
    body.extend_from_slice(&1_u16.to_le_bytes());
    body.extend_from_slice(&(message.len() as u16).to_le_bytes());
    body.extend_from_slice(message.as_bytes());
    body.push(3);
    body.extend_from_slice(b"ASE");
    body.push(0);
    body.extend_from_slice(&1_u16.to_le_bytes());
    buf.push(0xE5);
    buf.extend_from_slice(&(body.len() as u16).to_le_bytes());
    buf.extend_from_slice(&body);
}

fn push_encrypt_challenge_params(buf: &mut Vec<u8>, pem: &[u8], nonce: &[u8]) {
    let mut pfmt = Vec::new();
    pfmt.extend_from_slice(&3_u16.to_le_bytes());
    pfmt.extend_from_slice(&[0, 0, 0, 0, 0, 0, SybaseTypeId::Int4 as u8, 0]);
    pfmt.extend_from_slice(&[0, 0, 0, 0, 0, 0, SybaseTypeId::LongBinary as u8]);
    pfmt.extend_from_slice(&(pem.len() as u32).to_le_bytes());
    pfmt.push(0);
    pfmt.extend_from_slice(&[0, 0, 0, 0, 0, 0, SybaseTypeId::LongBinary as u8]);
    pfmt.extend_from_slice(&(nonce.len() as u32).to_le_bytes());
    pfmt.push(0);

    buf.push(0xEC);
    buf.extend_from_slice(&(pfmt.len() as u16).to_le_bytes());
    buf.extend_from_slice(&pfmt);

    buf.push(0xD7);
    buf.extend_from_slice(&1_i32.to_le_bytes());
    buf.extend_from_slice(&(pem.len() as u32).to_le_bytes());
    buf.extend_from_slice(pem);
    buf.extend_from_slice(&(nonce.len() as u32).to_le_bytes());
    buf.extend_from_slice(nonce);
}

fn push_u8_str(buf: &mut Vec<u8>, s: &str) {
    buf.push(s.len() as u8);
    buf.extend_from_slice(s.as_bytes());
}

fn build_golden_select_reply() -> Vec<u8> {
    let mut reply = Vec::new();
    let mut fmt = Vec::new();
    fmt.extend_from_slice(&9_u16.to_le_bytes());

    // 1. i: Int4 = 7
    push_u8_str(&mut fmt, "i");
    fmt.push(0x00);
    fmt.extend_from_slice(&0_u32.to_le_bytes());
    fmt.push(SybaseTypeId::Int4 as u8);
    fmt.push(0);

    // 2. n: NumericN(10, 2) = -12.34
    push_u8_str(&mut fmt, "n");
    fmt.push(TDS_ROW_NULLALLOWED as u8);
    fmt.extend_from_slice(&0_u32.to_le_bytes());
    fmt.push(SybaseTypeId::NumericN as u8);
    fmt.extend_from_slice(&[6, 10, 2]);
    fmt.push(0);

    // 3. m: Money = -1.0000
    push_u8_str(&mut fmt, "m");
    fmt.push(0x00);
    fmt.extend_from_slice(&0_u32.to_le_bytes());
    fmt.push(SybaseTypeId::Money as u8);
    fmt.push(0);

    // 4. u: LongBinary usertype 35 (UNIVARCHAR) = "hé"
    push_u8_str(&mut fmt, "u");
    fmt.push(TDS_ROW_NULLALLOWED as u8);
    fmt.extend_from_slice(&35_u32.to_le_bytes());
    fmt.push(SybaseTypeId::LongBinary as u8);
    fmt.extend_from_slice(&16_u32.to_le_bytes());
    fmt.push(0);

    // 5. ut: Image usertype 36 (UNITEXT as IMAGE) = "x"
    push_u8_str(&mut fmt, "ut");
    fmt.push(TDS_ROW_NULLALLOWED as u8);
    fmt.extend_from_slice(&36_u32.to_le_bytes());
    fmt.push(SybaseTypeId::Image as u8);
    fmt.extend_from_slice(&1024_u32.to_le_bytes());
    fmt.extend_from_slice(&0_u16.to_le_bytes());
    fmt.push(0);

    // 6. bdt: BigDateTimeN = 2026-12-05 12:34:56.789012
    push_u8_str(&mut fmt, "bdt");
    fmt.push(TDS_ROW_NULLALLOWED as u8);
    fmt.extend_from_slice(&0_u32.to_le_bytes());
    fmt.push(SybaseTypeId::BigDateTimeN as u8);
    fmt.extend_from_slice(&[8, 6]);
    fmt.push(0);

    // 7. bt: BigTimeN = 12:34:56.123456
    push_u8_str(&mut fmt, "bt");
    fmt.push(TDS_ROW_NULLALLOWED as u8);
    fmt.extend_from_slice(&0_u32.to_le_bytes());
    fmt.push(SybaseTypeId::BigTimeN as u8);
    fmt.extend_from_slice(&[8, 6]);
    fmt.push(0);

    // 8. v: VarChar = NULL
    push_u8_str(&mut fmt, "v");
    fmt.push(TDS_ROW_NULLALLOWED as u8);
    fmt.extend_from_slice(&0_u32.to_le_bytes());
    fmt.push(SybaseTypeId::VarChar as u8);
    fmt.push(8);
    fmt.push(0);

    // 9. b: Bit = true
    push_u8_str(&mut fmt, "b");
    fmt.push(0x00);
    fmt.extend_from_slice(&0_u32.to_le_bytes());
    fmt.push(SybaseTypeId::Bit as u8);
    fmt.push(0);

    reply.push(0xEE);
    reply.extend_from_slice(&(fmt.len() as u16).to_le_bytes());
    reply.extend_from_slice(&fmt);

    let expected_dt = NaiveDate::from_ymd_opt(2026, 12, 5)
        .unwrap()
        .and_hms_micro_opt(12, 34, 56, 789_012)
        .unwrap();
    let expected_t = NaiveTime::from_hms_micro_opt(12, 34, 56, 123_456).unwrap();

    reply.push(0xD1);
    reply.extend_from_slice(&7_i32.to_le_bytes());
    reply.extend_from_slice(&[3, 0x01, 0x04, 0xD2]);
    reply.extend_from_slice(&(-1_i32).to_le_bytes());
    reply.extend_from_slice(&0xFFFF_D8F0_u32.to_le_bytes());

    let he_utf16: Vec<u8> = "hé".encode_utf16().flat_map(u16::to_le_bytes).collect();
    reply.extend_from_slice(&(he_utf16.len() as u32).to_le_bytes());
    reply.extend_from_slice(&he_utf16);

    let x_utf16: Vec<u8> = "x".encode_utf16().flat_map(u16::to_le_bytes).collect();
    reply.push(16);
    reply.extend_from_slice(&[0xAA; 16]);
    reply.extend_from_slice(&[0xBB; 8]);
    reply.extend_from_slice(&(x_utf16.len() as u32).to_le_bytes());
    reply.extend_from_slice(&x_utf16);

    reply.push(8);
    reply.extend_from_slice(&encode_bigdatetime(expected_dt).unwrap());

    reply.push(8);
    reply.extend_from_slice(&encode_bigtime(expected_t));

    reply.push(0);
    reply.push(1);

    push_done(&mut reply, DoneStatus::COUNT, 1);
    reply
}

fn build_zero_row_reply() -> Vec<u8> {
    let mut reply = Vec::new();
    let mut fmt = Vec::new();
    fmt.extend_from_slice(&3_u16.to_le_bytes());

    // 1. id: Int4 NOT NULL
    push_u8_str(&mut fmt, "id");
    fmt.push(0x00);
    fmt.extend_from_slice(&0_u32.to_le_bytes());
    fmt.push(SybaseTypeId::Int4 as u8);
    fmt.push(0);

    // 2. label: VarChar NULL
    push_u8_str(&mut fmt, "label");
    fmt.push(TDS_ROW_NULLALLOWED as u8);
    fmt.extend_from_slice(&0_u32.to_le_bytes());
    fmt.push(SybaseTypeId::VarChar as u8);
    fmt.push(32);
    fmt.push(0);

    // 3. amount: Money NULL
    push_u8_str(&mut fmt, "amount");
    fmt.push(TDS_ROW_NULLALLOWED as u8);
    fmt.extend_from_slice(&0_u32.to_le_bytes());
    fmt.push(SybaseTypeId::MoneyN as u8);
    fmt.push(8);
    fmt.push(0);

    reply.push(0xEE);
    reply.extend_from_slice(&(fmt.len() as u16).to_le_bytes());
    reply.extend_from_slice(&fmt);
    push_done(&mut reply, DoneStatus::COUNT, 0);
    reply
}

fn build_single_int_reply(val: i32, in_xact: bool) -> Vec<u8> {
    let mut reply = Vec::new();
    let mut fmt = Vec::new();
    fmt.extend_from_slice(&1_u16.to_le_bytes());
    push_u8_str(&mut fmt, "v");
    fmt.push(0x00);
    fmt.extend_from_slice(&0_u32.to_le_bytes());
    fmt.push(SybaseTypeId::Int4 as u8);
    fmt.push(0);
    reply.push(0xEE);
    reply.extend_from_slice(&(fmt.len() as u16).to_le_bytes());
    reply.extend_from_slice(&fmt);
    reply.push(0xD1);
    reply.extend_from_slice(&val.to_le_bytes());
    let mut status = DoneStatus::COUNT;
    if in_xact {
        status |= DoneStatus::INXACT;
    }
    push_done(&mut reply, status, 1);
    reply
}

async fn handle_connection<S: AsyncRead + AsyncWrite + Unpin>(
    mut stream: S,
    cfg: Arc<LoopbackConfig>,
    record: Arc<Mutex<LoopbackRecord>>,
) {
    let mut pkt = TdsPacketStream::new();
    let Ok((PacketType::Login, _, login_body)) = pkt
        .read_full_message(&mut stream, DEFAULT_MAX_MESSAGE_BYTES)
        .await
    else {
        return;
    };
    lock_rec(&record)
        .raw_login_packets
        .push(login_body.to_vec());

    let login_user = if login_body.len() >= 62 {
        let ulen = usize::from(login_body[61]).min(30);
        String::from_utf8_lossy(&login_body[31..31 + ulen]).into_owned()
    } else {
        String::new()
    };

    let mut negotiated_packet_size = 4096_usize;
    let fixture_dir = Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures");

    if !cfg.expected_user.is_empty() && !login_user.is_empty() && login_user != cfg.expected_user {
        let mut fail = Vec::new();
        push_eed(&mut fail, 4002, 14, "28000", "Login failed.");
        push_loginack(&mut fail, TDS_LOG_FAIL);
        push_done(&mut fail, DoneStatus::ERROR, 0);
        let _ = write_tds_message(
            &mut stream,
            PacketType::Reply,
            &fail,
            TDS_INITIAL_PACKET_SIZE,
        )
        .await;
        return;
    }

    match cfg.auth_mode {
        MockAuthMode::Plain => {
            let plain_fixture = fixture_dir.join("login_plain_server.bin");
            if plain_fixture.exists() {
                if let Ok(raw) = std::fs::read(&plain_fixture) {
                    let _ = stream.write_all(&raw).await;
                    let _ = stream.flush().await;
                }
            } else {
                let mut reply = Vec::new();
                push_envchange(&mut reply, 1, "master", "");
                push_envchange(&mut reply, 4, "4096", "512");
                push_loginack(&mut reply, TDS_LOG_SUCCEED);
                push_capability(&mut reply);
                push_done(&mut reply, 0, 0);
                if write_tds_message(
                    &mut stream,
                    PacketType::Reply,
                    &reply,
                    TDS_INITIAL_PACKET_SIZE,
                )
                .await
                .is_err()
                {
                    return;
                }
            }
        }
        MockAuthMode::OfferEncrypt2 => {
            let mut chal = Vec::new();
            push_loginack(&mut chal, TDS_LOG_NEGOTIATE);
            chal.extend_from_slice(&[TDS_TOKEN_MSG, 3, TDS_MSG_HASARGS]);
            chal.extend_from_slice(&TDS_MSG_SEC_ENCRYPT2.to_le_bytes());
            push_done(&mut chal, 0, 0);
            let _ = write_tds_message(
                &mut stream,
                PacketType::Reply,
                &chal,
                TDS_INITIAL_PACKET_SIZE,
            )
            .await;
            return;
        }
        MockAuthMode::RejectPlain => {
            let mut fail = Vec::new();
            push_eed(&mut fail, 4002, 14, "28000", "Login failed.");
            push_loginack(&mut fail, TDS_LOG_FAIL);
            push_done(&mut fail, DoneStatus::ERROR, 0);
            let _ = write_tds_message(
                &mut stream,
                PacketType::Reply,
                &fail,
                TDS_INITIAL_PACKET_SIZE,
            )
            .await;
            return;
        }
        MockAuthMode::Encrypt3 | MockAuthMode::Encrypt4 => {
            let include_symkey = cfg.auth_mode == MockAuthMode::Encrypt4;
            let mut rng = rsa::rand_core::OsRng;
            let priv_key = RsaPrivateKey::new(&mut rng, 2048).expect("rsa key");
            let pub_key = RsaPublicKey::from(&priv_key);
            let pem = pub_key
                .to_pkcs1_pem(rsa::pkcs1::LineEnding::LF)
                .expect("pkcs1 pem")
                .into_bytes();
            let nonce = b"sybase-nonce-001".to_vec();
            lock_rec(&record).challenge_nonce = Some(nonce.clone());

            let mut chal = Vec::new();
            push_loginack(&mut chal, TDS_LOG_NEGOTIATE);
            chal.extend_from_slice(&[TDS_TOKEN_MSG, 3, TDS_MSG_HASARGS]);
            let chal_msg_id = if include_symkey {
                TDS_MSG_SEC_ENCRYPT4
            } else {
                TDS_MSG_SEC_ENCRYPT3
            };
            chal.extend_from_slice(&chal_msg_id.to_le_bytes());
            push_encrypt_challenge_params(&mut chal, &pem, &nonce);
            push_done(&mut chal, 0, 0);
            if write_tds_message(
                &mut stream,
                PacketType::Reply,
                &chal,
                TDS_INITIAL_PACKET_SIZE,
            )
            .await
            .is_err()
            {
                return;
            }

            let mut reader = TokenStreamReader::new();
            let mut expected_pwd = nonce.clone();
            expected_pwd.extend_from_slice(cfg.expected_password.as_bytes());
            let mut pwd_ok = false;

            let expected_msgs: &[u16] = if include_symkey {
                &[TDS_MSG_SEC_LOGPWD3, TDS_MSG_SEC_REMPWD3, TDS_MSG_SEC_SYMKEY]
            } else {
                &[TDS_MSG_SEC_LOGPWD3, TDS_MSG_SEC_REMPWD3]
            };

            for &expected_msg in expected_msgs {
                let Ok(TdsToken::Msg { msg_id, .. }) = reader.next_token(&mut stream).await else {
                    return;
                };
                if msg_id != expected_msg {
                    return;
                }
                let Ok(TdsToken::ParamFmt(_)) = reader.next_token(&mut stream).await else {
                    return;
                };
                let Ok(TdsToken::Params(vals)) = reader.next_token(&mut stream).await else {
                    return;
                };
                match msg_id {
                    TDS_MSG_SEC_LOGPWD3 => {
                        if let Some(_sybase::codecs::SybaseCellValue::Bytes(ct)) = vals.first()
                            && let Ok(pt) = priv_key.decrypt(Oaep::new::<Sha1>(), ct)
                        {
                            pwd_ok = pt == expected_pwd;
                            lock_rec(&record).decrypted_logpwd = Some(pt);
                        }
                    }
                    TDS_MSG_SEC_REMPWD3 => {
                        if let Some(_sybase::codecs::SybaseCellValue::Bytes(ct)) = vals.get(1)
                            && let Ok(pt) = priv_key.decrypt(Oaep::new::<Sha1>(), ct)
                        {
                            lock_rec(&record).decrypted_rempwd = Some(pt);
                        }
                    }
                    TDS_MSG_SEC_SYMKEY => {
                        if let Some(_sybase::codecs::SybaseCellValue::Bytes(ct)) = vals.first()
                            && let Ok(pt) = priv_key.decrypt(Oaep::new::<Sha1>(), ct)
                        {
                            lock_rec(&record).decrypted_symkey = Some(pt);
                        }
                    }
                    _ => {}
                }
            }

            if !pwd_ok {
                let mut fail = Vec::new();
                push_eed(&mut fail, 4002, 14, "28000", "Login failed.");
                push_loginack(&mut fail, TDS_LOG_FAIL);
                push_done(&mut fail, DoneStatus::ERROR, 0);
                let _ = write_tds_message(
                    &mut stream,
                    PacketType::Reply,
                    &fail,
                    TDS_INITIAL_PACKET_SIZE,
                )
                .await;
                return;
            }

            let mut ok_reply = Vec::new();
            push_envchange(&mut ok_reply, 1, "master", "");
            push_envchange(&mut ok_reply, 4, "4096", "512");
            push_loginack(&mut ok_reply, TDS_LOG_SUCCEED);
            push_capability(&mut ok_reply);
            push_done(&mut ok_reply, 0, 0);
            if write_tds_message(
                &mut stream,
                PacketType::Reply,
                &ok_reply,
                TDS_INITIAL_PACKET_SIZE,
            )
            .await
            .is_err()
            {
                return;
            }
            negotiated_packet_size = 4096;
        }
    }

    let mut in_xact = false;
    loop {
        let Ok((pt, _, body)) = pkt
            .read_full_message(&mut stream, DEFAULT_MAX_MESSAGE_BYTES)
            .await
        else {
            break;
        };

        if pt == PacketType::Attention {
            lock_rec(&record).batches.push("ATTENTION".to_string());
            let mut ack = Vec::new();
            push_done(&mut ack, DoneStatus::ATTN, 0);
            if write_tds_message(&mut stream, PacketType::Reply, &ack, negotiated_packet_size)
                .await
                .is_err()
            {
                break;
            }
            continue;
        }

        if body.is_empty() {
            continue;
        }

        match body[0] {
            TDS_TOKEN_LANGUAGE => {
                let sql = if body.len() > 6 {
                    String::from_utf8_lossy(&body[6..]).into_owned()
                } else {
                    String::new()
                };
                lock_rec(&record).batches.push(format!("LANG:{sql}"));

                let is_bootstrap = sql.starts_with("SET CHAINED OFF");
                if cfg.delay_query_ms > 0 && !is_bootstrap && sql.contains("DELAY") {
                    let sleep = tokio::time::sleep(Duration::from_millis(cfg.delay_query_ms));
                    let read_attn = pkt.read_full_message(&mut stream, DEFAULT_MAX_MESSAGE_BYTES);
                    let cancelled = tokio::select! {
                        res = read_attn => matches!(res, Ok((PacketType::Attention, _, _))),
                        _ = sleep => false,
                    };
                    if cancelled {
                        lock_rec(&record).batches.push("ATTENTION".to_string());
                        let mut ack = Vec::new();
                        push_done(&mut ack, DoneStatus::ATTN, 0);
                        if write_tds_message(
                            &mut stream,
                            PacketType::Reply,
                            &ack,
                            negotiated_packet_size,
                        )
                        .await
                        .is_err()
                        {
                            break;
                        }
                        continue;
                    }
                }

                let upper = sql.trim().to_ascii_uppercase();
                let reply = if upper.starts_with("BEGIN TRANSACTION") {
                    in_xact = true;
                    let mut d = Vec::new();
                    push_done(&mut d, DoneStatus::INXACT, 0);
                    d
                } else if upper.starts_with("COMMIT TRANSACTION") || upper == "ROLLBACK TRANSACTION"
                {
                    in_xact = false;
                    let mut d = Vec::new();
                    push_done(&mut d, 0, 0);
                    d
                } else if upper.starts_with("SAVE TRANSACTION")
                    || upper.starts_with("ROLLBACK TRANSACTION ")
                {
                    let mut d = Vec::new();
                    push_done(&mut d, if in_xact { DoneStatus::INXACT } else { 0 }, 0);
                    d
                } else if cfg.chained_ddl_error && upper.starts_with("CREATE ") {
                    let mut d = Vec::new();
                    push_eed(
                        &mut d,
                        2762,
                        16,
                        "25000",
                        "The 'CREATE TABLE' command is not allowed within a multi-statement transaction",
                    );
                    push_done(&mut d, DoneStatus::ERROR, 0);
                    d
                } else if sql == GOLDEN_SELECT_SQL {
                    let golden_path = fixture_dir.join("select_types_server.bin");
                    if golden_path.exists()
                        && let Ok(raw) = std::fs::read(&golden_path)
                    {
                        if stream.write_all(&raw).await.is_err() || stream.flush().await.is_err() {
                            break;
                        }
                        continue;
                    }
                    build_golden_select_reply()
                } else if upper.contains("WHERE 1 = 0") || upper.contains("ZERO_ROWS") {
                    build_zero_row_reply()
                } else if upper.starts_with("SELECT") {
                    build_single_int_reply(1, in_xact)
                } else {
                    let mut d = Vec::new();
                    let mut st = DoneStatus::COUNT;
                    if in_xact {
                        st |= DoneStatus::INXACT;
                    }
                    push_done(&mut d, st, 0);
                    d
                };

                if write_tds_message(
                    &mut stream,
                    PacketType::Reply,
                    &reply,
                    negotiated_packet_size,
                )
                .await
                .is_err()
                {
                    break;
                }
            }
            TDS_TOKEN_DYNAMIC | TDS_TOKEN_DYNAMIC2 => {
                let offset = if body[0] == TDS_TOKEN_DYNAMIC2 { 5 } else { 3 };
                if body.len() < offset + 3 {
                    break;
                }
                let op = body[offset];
                let id_len = usize::from(body[offset + 2]);
                let id =
                    String::from_utf8_lossy(&body[offset + 3..offset + 3 + id_len]).into_owned();

                let reply = match op {
                    TDS_DYN_PREPARE => {
                        lock_rec(&record).batches.push(format!("PREPARE:{id}"));
                        let mut d = Vec::new();
                        push_done(&mut d, if in_xact { DoneStatus::INXACT } else { 0 }, 0);
                        d
                    }
                    TDS_DYN_EXEC => {
                        lock_rec(&record).batches.push(format!("EXEC:{id}"));
                        build_single_int_reply(42, in_xact)
                    }
                    TDS_DYN_DEALLOC => {
                        lock_rec(&record).batches.push(format!("DEALLOC:{id}"));
                        let mut d = Vec::new();
                        push_done(&mut d, if in_xact { DoneStatus::INXACT } else { 0 }, 0);
                        d
                    }
                    _ => {
                        let mut d = Vec::new();
                        push_done(&mut d, 0, 0);
                        d
                    }
                };
                if write_tds_message(
                    &mut stream,
                    PacketType::Reply,
                    &reply,
                    negotiated_packet_size,
                )
                .await
                .is_err()
                {
                    break;
                }
            }
            _ => {
                let mut d = Vec::new();
                push_done(&mut d, 0, 0);
                if write_tds_message(&mut stream, PacketType::Reply, &d, negotiated_packet_size)
                    .await
                    .is_err()
                {
                    break;
                }
            }
        }
    }
}
