//! Sybase TDS 5.0 session connection, ENCRYPT4 password negotiation, and autocommit bootstrap.

use std::sync::Arc;
use std::time::Duration;

use tokio::io::AsyncWriteExt;

use crate::codecs::SybaseCellValue;
use crate::config::{SybaseClientConfig, SybasePasswordEncryption, validate_database_name};
use crate::errors::{SybaseError, is_fatal_severity};
use crate::tds::auth::{check_negotiation_msg, encode_encrypt_reply, parse_encrypt4_params};
use crate::tds::login::{TDS_LOG_FAIL, TDS_LOG_NEGOTIATE, TDS_LOG_SUCCEED, encode_login_packet};
use crate::tds::packet::{PacketType, TDS_INITIAL_PACKET_SIZE, write_tds_message};
use crate::tds::requests::encode_language_request;
use crate::tds::tokens::{EnvChange, TdsToken, TokenStreamReader};
use crate::transport::{self, SybaseCancelState, SybaseStream};

/// Session bootstrap SQL executed immediately after login so every session starts in unchained
/// autocommit mode with ANSI semantics and full LOB text capacity.
pub const SESSION_BOOTSTRAP_SQL: &str =
    "SET CHAINED OFF\nSET QUOTED_IDENTIFIER ON\nSET ANSINULL ON\nSET TEXTSIZE 2147483647";

/// Default timeout for draining a Sybase `ATTENTION` acknowledgement.
pub(crate) const DEFAULT_ATTENTION_DRAIN_TIMEOUT: Duration = Duration::from_secs(5);

/// Live TDS 5.0 wire session bound to a single TCP or TLS connection.
pub struct SybaseSession {
    pub(crate) stream: SybaseStream,
    pub(crate) reader: TokenStreamReader,
    pub(crate) packet_size: usize,
    pub(crate) database: String,
    pub(crate) cancel: Arc<SybaseCancelState>,
    pub(crate) in_transaction: bool,
    pub(crate) broken: bool,
    pub(crate) query_timeout: Duration,
    pub(crate) attention_drain_timeout: Duration,
    pub(crate) enable_lowercase_column_names: bool,
}

enum LoginAttemptOutcome {
    Connected(Box<SybaseSession>),
    RetryPlain,
}

struct LoginReplySummary {
    login_status: Option<u8>,
    negotiate_msg_id: Option<u16>,
    negotiate_params: Option<Vec<SybaseCellValue>>,
    packet_size: usize,
    database: String,
    in_transaction: bool,
    first_error: Option<SybaseError>,
}

async fn read_login_reply(
    stream: &mut SybaseStream,
    reader: &mut TokenStreamReader,
    initial_packet_size: usize,
    initial_database: String,
) -> Result<LoginReplySummary, SybaseError> {
    let mut summary = LoginReplySummary {
        login_status: None,
        negotiate_msg_id: None,
        negotiate_params: None,
        packet_size: initial_packet_size,
        database: initial_database,
        in_transaction: false,
        first_error: None,
    };

    loop {
        let token = reader.next_token(stream).await?;
        match token {
            TdsToken::EnvChange(EnvChange::Database { new, .. }) => {
                summary.database = new;
            }
            TdsToken::EnvChange(EnvChange::PacketSize { new, .. }) => {
                summary.packet_size = usize::from(new).max(TDS_INITIAL_PACKET_SIZE);
            }
            TdsToken::LoginAck { status, .. } => {
                summary.login_status = Some(status);
            }
            TdsToken::Msg { msg_id, .. } => {
                summary.negotiate_msg_id = Some(msg_id);
            }
            TdsToken::Params(vals) => {
                summary.negotiate_params = Some(vals);
            }
            TdsToken::Eed(eed) => {
                if is_fatal_severity(eed.severity) && summary.first_error.is_none() {
                    let sqlstate = (!eed.sqlstate.is_empty()).then_some(eed.sqlstate.as_str());
                    summary.first_error = Some(SybaseError::from_server_message(
                        eed.msgno,
                        eed.severity,
                        eed.state,
                        sqlstate,
                        eed.message,
                    ));
                }
            }
            TdsToken::Done(done) => {
                summary.in_transaction = done.status.in_xact();
                if !done.status.has_more() {
                    break;
                }
            }
            TdsToken::DoneProc(done) | TdsToken::DoneInProc(done) => {
                summary.in_transaction = done.status.in_xact();
            }
            TdsToken::Capability(_)
            | TdsToken::ParamFmt(_)
            | TdsToken::RowFmt(_)
            | TdsToken::Row(_)
            | TdsToken::ReturnStatus(_)
            | TdsToken::DynamicAck { .. }
            | TdsToken::EnvChange(_) => {}
        }
    }

    Ok(summary)
}

async fn connect_attempt(
    config: &SybaseClientConfig,
    cancel: Arc<SybaseCancelState>,
    request_encryption: bool,
) -> Result<LoginAttemptOutcome, SybaseError> {
    let mut stream = transport::dial(config).await?;
    let mut reader = TokenStreamReader::new();

    let login_payload = encode_login_packet(config, request_encryption)?;
    write_tds_message(
        &mut stream,
        PacketType::Login,
        &login_payload,
        TDS_INITIAL_PACKET_SIZE,
    )
    .await?;

    let first = tokio::time::timeout(
        config.connect_timeout,
        read_login_reply(
            &mut stream,
            &mut reader,
            TDS_INITIAL_PACKET_SIZE,
            String::new(),
        ),
    )
    .await
    .map_err(|_| {
        SybaseError::connection_failure(format!(
            "Sybase login handshake timed out after {:?}",
            config.connect_timeout
        ))
    })??;

    let (packet_size, database, in_transaction) = match first.login_status {
        Some(TDS_LOG_NEGOTIATE) => {
            let msg_id = first.negotiate_msg_id.ok_or_else(|| {
                SybaseError::auth("Sybase server requested negotiation without a TDS_MSG token")
            })?;
            let include_symkey = check_negotiation_msg(msg_id)?;

            let params = first.negotiate_params.ok_or_else(|| {
                SybaseError::auth(
                    "Sybase password encryption negotiation reply missing challenge parameters",
                )
            })?;
            let challenge = parse_encrypt4_params(&params)?;
            let reply_payload = encode_encrypt_reply(&challenge, &config.password, include_symkey)?;

            write_tds_message(
                &mut stream,
                PacketType::Normal,
                &reply_payload,
                first.packet_size,
            )
            .await?;

            let second = tokio::time::timeout(
                config.connect_timeout,
                read_login_reply(
                    &mut stream,
                    &mut reader,
                    first.packet_size,
                    first.database.clone(),
                ),
            )
            .await
            .map_err(|_| {
                SybaseError::connection_failure(format!(
                    "Sybase ENCRYPT4 authentication reply timed out after {:?}",
                    config.connect_timeout
                ))
            })??;

            if let Some(err) = second.first_error {
                return Err(err);
            }
            if second.login_status != Some(TDS_LOG_SUCCEED) {
                return Err(SybaseError::auth("Sybase ENCRYPT4 authentication failed"));
            }
            (second.packet_size, second.database, second.in_transaction)
        }
        Some(TDS_LOG_SUCCEED) => {
            if config.password_encryption == SybasePasswordEncryption::Required {
                drop(stream);
                return Err(SybaseError::auth(
                    "server did not negotiate password encryption",
                ));
            }
            if let Some(err) = first.first_error {
                return Err(err);
            }
            (first.packet_size, first.database, first.in_transaction)
        }
        Some(TDS_LOG_FAIL) => {
            if request_encryption
                && config.password_encryption == SybasePasswordEncryption::Auto
                && config.allow_plaintext_login
            {
                drop(stream);
                return Ok(LoginAttemptOutcome::RetryPlain);
            }
            if let Some(err) = first.first_error {
                return Err(err);
            }
            return Err(SybaseError::auth("Sybase login failed"));
        }
        Some(other) => {
            if let Some(err) = first.first_error {
                return Err(err);
            }
            return Err(SybaseError::auth(format!(
                "unexpected Sybase LOGINACK status {other}"
            )));
        }
        None => {
            if let Some(err) = first.first_error {
                return Err(err);
            }
            return Err(SybaseError::auth(
                "Sybase server closed login reply without LOGINACK",
            ));
        }
    };

    let mut session = SybaseSession {
        stream,
        reader,
        packet_size,
        database,
        cancel,
        in_transaction,
        broken: false,
        query_timeout: config.query_timeout,
        attention_drain_timeout: DEFAULT_ATTENTION_DRAIN_TIMEOUT,
        enable_lowercase_column_names: config.enable_lowercase_column_names,
    };

    if !config.database.is_empty() && config.database != session.database {
        validate_database_name(&config.database)?;
        let use_sql = format!("USE [{}]", config.database);
        session.run_bootstrap_language_batch(&use_sql).await?;
        session.database = config.database.clone();
    }

    session
        .run_bootstrap_language_batch(SESSION_BOOTSTRAP_SQL)
        .await?;

    Ok(LoginAttemptOutcome::Connected(Box::new(session)))
}

impl SybaseSession {
    /// Connect, negotiate ENCRYPT4 when configured, select the target database, and run
    /// [`SESSION_BOOTSTRAP_SQL`] so the session opens in unchained autocommit mode.
    pub async fn connect(
        config: &SybaseClientConfig,
        cancel: Arc<SybaseCancelState>,
    ) -> Result<Self, SybaseError> {
        config.validate()?;
        validate_database_name(&config.database)?;

        let request_encryption = config.password_encryption != SybasePasswordEncryption::Disabled;
        match connect_attempt(config, Arc::clone(&cancel), request_encryption).await? {
            LoginAttemptOutcome::Connected(session) => Ok(*session),
            LoginAttemptOutcome::RetryPlain => {
                if !(config.password_encryption == SybasePasswordEncryption::Auto
                    && config.allow_plaintext_login)
                {
                    return Err(SybaseError::auth(
                        "Sybase plaintext login fallback requires allow_plaintext_login",
                    ));
                }
                match connect_attempt(config, cancel, false).await? {
                    LoginAttemptOutcome::Connected(session) => Ok(*session),
                    LoginAttemptOutcome::RetryPlain => {
                        Err(SybaseError::auth("Sybase login failed"))
                    }
                }
            }
        }
    }

    /// Minimal language-batch round trip used during session bootstrap (`USE` and `SET CHAINED OFF`).
    pub(crate) async fn run_bootstrap_language_batch(
        &mut self,
        sql: &str,
    ) -> Result<(), SybaseError> {
        let req = encode_language_request(sql, false);
        if let Err(err) =
            write_tds_message(&mut self.stream, PacketType::Normal, &req, self.packet_size).await
        {
            self.broken = true;
            return Err(err);
        }

        let mut first_error: Option<SybaseError> = None;
        loop {
            let token = match tokio::time::timeout(
                self.query_timeout,
                self.reader.next_token(&mut self.stream),
            )
            .await
            {
                Ok(Ok(tok)) => tok,
                Ok(Err(err)) => {
                    self.broken = true;
                    return Err(err);
                }
                Err(_) => {
                    self.broken = true;
                    return Err(SybaseError::cancelled("Sybase session bootstrap timed out"));
                }
            };
            match token {
                TdsToken::EnvChange(EnvChange::Database { new, .. }) => {
                    self.database = new;
                }
                TdsToken::EnvChange(EnvChange::PacketSize { new, .. }) => {
                    self.packet_size = usize::from(new).max(TDS_INITIAL_PACKET_SIZE);
                }
                TdsToken::Eed(eed) => {
                    if is_fatal_severity(eed.severity) && first_error.is_none() {
                        let sqlstate = (!eed.sqlstate.is_empty()).then_some(eed.sqlstate.as_str());
                        first_error = Some(SybaseError::from_server_message(
                            eed.msgno,
                            eed.severity,
                            eed.state,
                            sqlstate,
                            eed.message,
                        ));
                    }
                }
                TdsToken::Done(done) => {
                    self.in_transaction = done.status.in_xact();
                    if !done.status.has_more() {
                        break;
                    }
                }
                TdsToken::DoneProc(done) | TdsToken::DoneInProc(done) => {
                    self.in_transaction = done.status.in_xact();
                }
                _ => {}
            }
        }

        if let Some(err) = first_error {
            return Err(err);
        }
        Ok(())
    }

    /// Return a clone of this session's dedicated cancellation state.
    #[must_use]
    pub(crate) fn cancel_state(&self) -> Arc<SybaseCancelState> {
        Arc::clone(&self.cancel)
    }

    /// Return `true` when this session experienced an unrecoverable wire desync or transport error.
    #[must_use]
    pub const fn is_broken(&self) -> bool {
        self.broken
    }

    /// Return `true` when an explicit transaction is currently open on this session.
    #[must_use]
    pub const fn in_transaction(&self) -> bool {
        self.in_transaction
    }

    /// Return the active negotiated TDS packet size in bytes.
    #[must_use]
    pub const fn packet_size(&self) -> usize {
        self.packet_size
    }

    /// Return the currently selected database name.
    #[must_use]
    pub fn database(&self) -> &str {
        &self.database
    }

    /// Shut down the underlying TCP or TLS transport stream cleanly.
    pub(crate) async fn close(mut self) {
        self.broken = true;
        let _ = self.stream.shutdown().await;
    }
}

#[cfg(test)]
mod tests {
    use std::path::Path;

    use rsa::pkcs1::EncodeRsaPublicKey;
    use rsa::{Oaep, RsaPrivateKey, RsaPublicKey};
    use sha1::Sha1;
    use tokio::net::TcpListener;

    use super::*;
    use crate::codecs::SybaseTypeId;
    use crate::errors::SybaseErrorKind;
    use crate::tds::auth::{
        TDS_MSG_HASARGS, TDS_MSG_SEC_ENCRYPT3, TDS_MSG_SEC_ENCRYPT4, TDS_MSG_SEC_LOGPWD3,
        TDS_MSG_SEC_REMPWD3, TDS_MSG_SEC_SYMKEY, TDS_TOKEN_MSG,
    };
    use crate::tds::packet::{DEFAULT_MAX_MESSAGE_BYTES, TdsPacketStream};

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

    fn push_encrypt_challenge_params(buf: &mut Vec<u8>, pem: &[u8], nonce: &[u8]) {
        let mut pfmt = Vec::new();
        pfmt.extend_from_slice(&3_u16.to_le_bytes());
        // INT4
        pfmt.extend_from_slice(&[0, 0, 0, 0, 0, 0, SybaseTypeId::Int4 as u8, 0]);
        // LONGBINARY #1 (public key)
        pfmt.extend_from_slice(&[0, 0, 0, 0, 0, 0, SybaseTypeId::LongBinary as u8]);
        pfmt.extend_from_slice(&(pem.len() as u32).to_le_bytes());
        pfmt.push(0);
        // LONGBINARY #2 (nonce)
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

    #[test]
    fn bootstrap_sql_starts_with_set_chained_off() {
        assert_eq!(
            SESSION_BOOTSTRAP_SQL,
            "SET CHAINED OFF\nSET QUOTED_IDENTIFIER ON\nSET ANSINULL ON\nSET TEXTSIZE 2147483647"
        );
        let stmts: Vec<&str> = SESSION_BOOTSTRAP_SQL
            .lines()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .collect();
        assert_eq!(stmts.len(), 4);
        assert_eq!(stmts[0], "SET CHAINED OFF");
    }

    #[tokio::test]
    async fn plain_login_applies_envchange_and_runs_bootstrap() {
        let fixture_path =
            Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/login_plain_server.bin");
        let fixture_bytes = fixture_path
            .exists()
            .then(|| std::fs::read(&fixture_path).expect("read fixture"));

        let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
        let addr = listener.local_addr().expect("addr");

        let has_fixture = fixture_bytes.is_some();
        let server = tokio::spawn(async move {
            let (mut sock, _) = listener.accept().await.expect("accept");
            let mut pkt = TdsPacketStream::new();
            let (pt, _, _) = pkt
                .read_full_message(&mut sock, DEFAULT_MAX_MESSAGE_BYTES)
                .await
                .expect("login");
            assert_eq!(pt, PacketType::Login);

            if let Some(raw) = fixture_bytes {
                use tokio::io::AsyncWriteExt;
                sock.write_all(&raw).await.expect("write fixture");
                sock.flush().await.expect("flush");
            } else {
                let mut reply = Vec::new();
                push_envchange(&mut reply, 1, "master", "");
                push_envchange(&mut reply, 4, "4096", "512");
                push_loginack(&mut reply, TDS_LOG_SUCCEED);
                push_capability(&mut reply);
                push_done(&mut reply, 0, 0);
                write_tds_message(&mut sock, PacketType::Reply, &reply, 512)
                    .await
                    .expect("write reply");
            }

            let mut received_sql = Vec::new();
            while let Ok((PacketType::Normal, _, body)) = pkt
                .read_full_message(&mut sock, DEFAULT_MAX_MESSAGE_BYTES)
                .await
            {
                if body.len() > 6 && body[0] == 0x21 {
                    let sql = String::from_utf8_lossy(&body[6..]).into_owned();
                    received_sql.push(sql);
                }
                let mut done = Vec::new();
                push_done(&mut done, 0, 0);
                write_tds_message(&mut sock, PacketType::Reply, &done, 4096)
                    .await
                    .expect("write done");
                if received_sql.last().map(String::as_str) == Some(SESSION_BOOTSTRAP_SQL) {
                    break;
                }
            }
            received_sql
        });

        let cfg = SybaseClientConfig {
            host: "127.0.0.1".to_string(),
            port: addr.port(),
            database: "master".to_string(),
            password_encryption: SybasePasswordEncryption::Disabled,
            ..SybaseClientConfig::default()
        };
        let cancel = Arc::new(SybaseCancelState::new());
        let session = SybaseSession::connect(&cfg, cancel)
            .await
            .expect("plain login succeeds");
        assert!(!session.is_broken());
        assert!(!session.in_transaction());
        assert_eq!(session.database(), "master");
        assert_eq!(session.packet_size(), if has_fixture { 2048 } else { 4096 });

        let recorded = server.await.expect("server join");
        assert_eq!(
            recorded.last().map(String::as_str),
            Some(SESSION_BOOTSTRAP_SQL)
        );
    }

    #[tokio::test]
    async fn encrypt4_login_sends_31_32_34_in_order_and_opens_session() {
        let mut rng = rsa::rand_core::OsRng;
        let priv_key = RsaPrivateKey::new(&mut rng, 2048).expect("rsa key");
        let pub_key = RsaPublicKey::from(&priv_key);
        let pem = pub_key
            .to_pkcs1_pem(rsa::pkcs1::LineEnding::LF)
            .expect("pem")
            .into_bytes();
        let nonce = b"nonce-1234567890".to_vec();
        let expected_nonce = nonce.clone();

        let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
        let addr = listener.local_addr().expect("addr");

        let server = tokio::spawn(async move {
            let (mut sock, _) = listener.accept().await.expect("accept");
            let mut pkt = TdsPacketStream::new();
            let (pt, _, login_body) = pkt
                .read_full_message(&mut sock, DEFAULT_MAX_MESSAGE_BYTES)
                .await
                .expect("login");
            assert_eq!(pt, PacketType::Login);
            assert!(
                !login_body
                    .windows(b"MyPass42".len())
                    .any(|w| w == b"MyPass42")
            );

            let mut chal = Vec::new();
            push_loginack(&mut chal, TDS_LOG_NEGOTIATE);
            chal.extend_from_slice(&[TDS_TOKEN_MSG, 3, TDS_MSG_HASARGS]);
            chal.extend_from_slice(&TDS_MSG_SEC_ENCRYPT4.to_le_bytes());
            push_encrypt_challenge_params(&mut chal, &pem, &nonce);
            push_done(&mut chal, 0, 0);
            write_tds_message(&mut sock, PacketType::Reply, &chal, 512)
                .await
                .expect("send challenge");

            let mut reader = TokenStreamReader::new();
            let mut msg_ids = Vec::new();
            for _ in 0..3 {
                let TdsToken::Msg { msg_id, .. } = reader.next_token(&mut sock).await.expect("msg")
                else {
                    panic!("expected TDS_MSG");
                };
                msg_ids.push(msg_id);
                assert!(matches!(
                    reader.next_token(&mut sock).await.expect("pfmt"),
                    TdsToken::ParamFmt(_)
                ));
                let TdsToken::Params(vals) = reader.next_token(&mut sock).await.expect("params")
                else {
                    panic!("expected TDS_PARAMS");
                };
                if msg_id == TDS_MSG_SEC_LOGPWD3 {
                    let SybaseCellValue::Bytes(ct) = &vals[0] else {
                        panic!("expected bytes");
                    };
                    let pt = priv_key.decrypt(Oaep::new::<Sha1>(), ct).expect("decrypt");
                    let mut expected = expected_nonce.clone();
                    expected.extend_from_slice(b"MyPass42");
                    assert_eq!(pt, expected);
                }
            }
            assert_eq!(
                msg_ids,
                vec![TDS_MSG_SEC_LOGPWD3, TDS_MSG_SEC_REMPWD3, TDS_MSG_SEC_SYMKEY]
            );

            let mut ok_reply = Vec::new();
            push_envchange(&mut ok_reply, 1, "master", "");
            push_envchange(&mut ok_reply, 4, "4096", "512");
            push_loginack(&mut ok_reply, TDS_LOG_SUCCEED);
            push_capability(&mut ok_reply);
            push_done(&mut ok_reply, 0, 0);
            write_tds_message(&mut sock, PacketType::Reply, &ok_reply, 512)
                .await
                .expect("send ok");

            // Handle bootstrap batch
            let _ = pkt
                .read_full_message(&mut sock, DEFAULT_MAX_MESSAGE_BYTES)
                .await
                .expect("bootstrap");
            let mut done = Vec::new();
            push_done(&mut done, 0, 0);
            write_tds_message(&mut sock, PacketType::Reply, &done, 4096)
                .await
                .expect("send bootstrap done");
        });

        let cfg = SybaseClientConfig {
            host: "127.0.0.1".to_string(),
            port: addr.port(),
            password: "MyPass42".to_string(),
            password_encryption: SybasePasswordEncryption::Required,
            ..SybaseClientConfig::default()
        };
        let session = SybaseSession::connect(&cfg, Arc::new(SybaseCancelState::new()))
            .await
            .expect("encrypt4 login succeeds");
        assert_eq!(session.packet_size(), 4096);
        server.await.expect("server join");
    }

    #[tokio::test]
    async fn required_policy_rejects_server_without_negotiation() {
        let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
        let addr = listener.local_addr().expect("addr");
        let _server = tokio::spawn(async move {
            let (mut sock, _) = listener.accept().await.expect("accept");
            let mut pkt = TdsPacketStream::new();
            let _ = pkt
                .read_full_message(&mut sock, DEFAULT_MAX_MESSAGE_BYTES)
                .await;
            let mut reply = Vec::new();
            push_loginack(&mut reply, TDS_LOG_SUCCEED);
            push_done(&mut reply, 0, 0);
            let _ = write_tds_message(&mut sock, PacketType::Reply, &reply, 512).await;
        });

        let cfg = SybaseClientConfig {
            host: "127.0.0.1".to_string(),
            port: addr.port(),
            password_encryption: SybasePasswordEncryption::Required,
            ..SybaseClientConfig::default()
        };
        let err = SybaseSession::connect(&cfg, Arc::new(SybaseCancelState::new()))
            .await
            .err()
            .expect("must fail closed");
        assert_eq!(err.kind, SybaseErrorKind::Operational);
        assert!(
            err.message
                .contains("did not negotiate password encryption")
        );
    }

    #[tokio::test]
    async fn older_encryption_level_offered_is_rejected() {
        let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
        let addr = listener.local_addr().expect("addr");
        let _server = tokio::spawn(async move {
            let (mut sock, _) = listener.accept().await.expect("accept");
            let mut pkt = TdsPacketStream::new();
            let _ = pkt
                .read_full_message(&mut sock, DEFAULT_MAX_MESSAGE_BYTES)
                .await;
            let mut chal = Vec::new();
            push_loginack(&mut chal, TDS_LOG_NEGOTIATE);
            chal.extend_from_slice(&[TDS_TOKEN_MSG, 3, TDS_MSG_HASARGS]);
            chal.extend_from_slice(&TDS_MSG_SEC_ENCRYPT3.to_le_bytes());
            push_done(&mut chal, 0, 0);
            let _ = write_tds_message(&mut sock, PacketType::Reply, &chal, 512).await;
        });

        let cfg = SybaseClientConfig {
            host: "127.0.0.1".to_string(),
            port: addr.port(),
            password_encryption: SybasePasswordEncryption::Required,
            ..SybaseClientConfig::default()
        };
        let err = SybaseSession::connect(&cfg, Arc::new(SybaseCancelState::new()))
            .await
            .err()
            .expect("must reject ENCRYPT3");
        assert_eq!(err.kind, SybaseErrorKind::Operational);
    }

    #[tokio::test]
    async fn database_identifier_guard_fails_before_dialing() {
        let cfg = SybaseClientConfig {
            database: "bad]name".to_string(),
            ..SybaseClientConfig::default()
        };
        let err = SybaseSession::connect(&cfg, Arc::new(SybaseCancelState::new()))
            .await
            .err()
            .expect("must fail validation");
        assert_eq!(err.kind, SybaseErrorKind::Interface);
    }

    #[tokio::test]
    async fn auto_policy_rejects_plaintext_fallback_without_opt_in() {
        use std::sync::atomic::{AtomicUsize, Ordering};

        let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
        let addr = listener.local_addr().expect("addr");
        let attempts = Arc::new(AtomicUsize::new(0));
        let attempts_srv = Arc::clone(&attempts);

        let server = tokio::spawn(async move {
            let (mut sock, _) = listener.accept().await.expect("accept");
            attempts_srv.fetch_add(1, Ordering::SeqCst);
            let mut pkt = TdsPacketStream::new();
            let (pt, _, login_body) = pkt
                .read_full_message(&mut sock, DEFAULT_MAX_MESSAGE_BYTES)
                .await
                .expect("login");
            assert_eq!(pt, PacketType::Login);
            assert!(
                !login_body
                    .windows(b"SecretPlainTest".len())
                    .any(|w| w == b"SecretPlainTest")
            );
            let mut reply = Vec::new();
            push_loginack(&mut reply, TDS_LOG_FAIL);
            push_done(&mut reply, 0, 0);
            write_tds_message(&mut sock, PacketType::Reply, &reply, 512)
                .await
                .expect("write fail");
        });

        let cfg = SybaseClientConfig {
            host: "127.0.0.1".to_string(),
            port: addr.port(),
            password: "SecretPlainTest".to_string(),
            password_encryption: SybasePasswordEncryption::Auto,
            allow_plaintext_login: false,
            ..SybaseClientConfig::default()
        };
        let err = SybaseSession::connect(&cfg, Arc::new(SybaseCancelState::new()))
            .await
            .err()
            .expect("auto without allow_plaintext_login must fail");
        assert_eq!(err.kind, SybaseErrorKind::Operational);
        server.await.expect("server join");
        assert_eq!(attempts.load(Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn auto_policy_retries_plaintext_when_opt_in_enabled() {
        use std::sync::atomic::{AtomicUsize, Ordering};

        let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
        let addr = listener.local_addr().expect("addr");
        let attempts = Arc::new(AtomicUsize::new(0));
        let attempts_srv = Arc::clone(&attempts);

        let server = tokio::spawn(async move {
            let (mut sock1, _) = listener.accept().await.expect("accept first");
            attempts_srv.fetch_add(1, Ordering::SeqCst);
            let mut pkt1 = TdsPacketStream::new();
            let (pt1, _, body1) = pkt1
                .read_full_message(&mut sock1, DEFAULT_MAX_MESSAGE_BYTES)
                .await
                .expect("first login");
            assert_eq!(pt1, PacketType::Login);
            assert!(
                !body1
                    .windows(b"SecretPlainTest".len())
                    .any(|w| w == b"SecretPlainTest")
            );
            let mut fail_reply = Vec::new();
            push_loginack(&mut fail_reply, TDS_LOG_FAIL);
            push_done(&mut fail_reply, 0, 0);
            write_tds_message(&mut sock1, PacketType::Reply, &fail_reply, 512)
                .await
                .expect("write fail");
            drop(sock1);

            let (mut sock2, _) = listener.accept().await.expect("accept second");
            attempts_srv.fetch_add(1, Ordering::SeqCst);
            let mut pkt2 = TdsPacketStream::new();
            let (pt2, _, body2) = pkt2
                .read_full_message(&mut sock2, DEFAULT_MAX_MESSAGE_BYTES)
                .await
                .expect("second login");
            assert_eq!(pt2, PacketType::Login);
            assert!(
                body2
                    .windows(b"SecretPlainTest".len())
                    .any(|w| w == b"SecretPlainTest")
            );
            let mut ok_reply = Vec::new();
            push_envchange(&mut ok_reply, 1, "master", "");
            push_envchange(&mut ok_reply, 4, "4096", "512");
            push_loginack(&mut ok_reply, TDS_LOG_SUCCEED);
            push_done(&mut ok_reply, 0, 0);
            write_tds_message(&mut sock2, PacketType::Reply, &ok_reply, 512)
                .await
                .expect("write ok");

            let _ = pkt2
                .read_full_message(&mut sock2, DEFAULT_MAX_MESSAGE_BYTES)
                .await
                .expect("bootstrap");
            let mut done = Vec::new();
            push_done(&mut done, 0, 0);
            write_tds_message(&mut sock2, PacketType::Reply, &done, 4096)
                .await
                .expect("write done");
        });

        let cfg = SybaseClientConfig {
            host: "127.0.0.1".to_string(),
            port: addr.port(),
            password: "SecretPlainTest".to_string(),
            password_encryption: SybasePasswordEncryption::Auto,
            allow_plaintext_login: true,
            ..SybaseClientConfig::default()
        };
        let session = SybaseSession::connect(&cfg, Arc::new(SybaseCancelState::new()))
            .await
            .expect("auto with allow_plaintext_login=true retries plaintext and connects");
        assert_eq!(session.database(), "master");
        server.await.expect("server join");
        assert_eq!(attempts.load(Ordering::SeqCst), 2);
    }
}
