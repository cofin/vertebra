//! Sybase TDS 5.0 statement execution, dynamic SQL, transactions, EED draining, and `ATTENTION` cancel.

use tokio::io::AsyncWriteExt;

use crate::codecs::{SybaseCellValue, SybaseColumnMeta, SybaseQueryResult};
use crate::config::{SybaseIsolationLevel, validate_database_name};
use crate::errors::{SybaseError, SybaseErrorKind, is_fatal_severity};
use crate::params::{SybaseParam, rewrite_qmark_to_named_params};
use crate::session::SybaseSession;
use crate::tds::packet::{
    PacketType, TDS_INITIAL_PACKET_SIZE, encode_attention_packet, write_tds_message,
};
use crate::tds::requests::{
    encode_dynamic_dealloc, encode_dynamic_exec, encode_dynamic_prepare,
    encode_language_params_request, encode_language_request,
};
use crate::tds::tokens::{EnvChange, TdsToken};

/// Metadata summary returned by streaming execution helpers without retaining decoded rows.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct SybaseStreamSummary {
    pub columns: Vec<SybaseColumnMeta>,
    pub rows_affected: i64,
    pub return_status: Option<i32>,
    pub warnings: Vec<String>,
}

pub(crate) fn validate_savepoint_name(name: &str) -> Result<(), SybaseError> {
    if name.is_empty() {
        return Err(SybaseError::config(
            "Sybase savepoint name must not be empty",
        ));
    }
    let bytes = name.as_bytes();
    let valid_start = bytes[0].is_ascii_alphabetic() || bytes[0] == b'_';
    let valid_rest = bytes
        .iter()
        .all(|b| b.is_ascii_alphanumeric() || *b == b'_');
    if !valid_start || !valid_rest {
        return Err(SybaseError::config(format!(
            "invalid Sybase savepoint name `{name}`"
        )));
    }
    Ok(())
}

impl SybaseSession {
    async fn write_request(&mut self, payload: &[u8]) -> Result<(), SybaseError> {
        if self.broken {
            return Err(SybaseError::connection_failure(
                "Sybase session is broken and must be reconnected",
            ));
        }
        self.cancel.clear();
        self.reader.clear_formats();
        if let Err(err) = write_tds_message(
            &mut self.stream,
            PacketType::Normal,
            payload,
            self.packet_size,
        )
        .await
        {
            self.broken = true;
            return Err(err);
        }
        Ok(())
    }

    async fn send_attention_and_drain(&mut self) {
        let attn = encode_attention_packet();
        if self.stream.write_all(&attn).await.is_err() || self.stream.flush().await.is_err() {
            self.broken = true;
            return;
        }

        let drain_timeout = self.attention_drain_timeout;
        let drain_res = tokio::time::timeout(drain_timeout, async {
            loop {
                match self.reader.next_token(&mut self.stream).await {
                    Ok(
                        TdsToken::Done(done)
                        | TdsToken::DoneProc(done)
                        | TdsToken::DoneInProc(done),
                    ) => {
                        self.in_transaction = done.status.in_xact();
                        if done.status.is_attn() {
                            return Ok(());
                        }
                    }
                    Ok(_) => {}
                    Err(err) => return Err(err),
                }
            }
        })
        .await;

        match drain_res {
            Ok(Ok(())) => {}
            Ok(Err(_)) | Err(_) => {
                self.broken = true;
            }
        }
    }

    async fn next_token_cancellable(&mut self) -> Result<TdsToken, SybaseError> {
        if self.cancel.take_armed() {
            self.send_attention_and_drain().await;
            return Err(SybaseError::cancelled("Sybase query cancelled"));
        }

        let timeout = self.query_timeout;
        let outcome = {
            let cancel_fut = self.cancel.notified();
            let timeout_fut = tokio::time::sleep(timeout);
            let read_fut = self.reader.next_token(&mut self.stream);
            tokio::select! {
                biased;
                _ = cancel_fut => Err(true),
                tok = read_fut => Ok(tok),
                _ = timeout_fut => Err(false),
            }
        };

        match outcome {
            Ok(Ok(token)) => Ok(token),
            Ok(Err(err)) => {
                if matches!(
                    err.kind,
                    SybaseErrorKind::ConnectionFailure | SybaseErrorKind::Operational
                ) {
                    self.broken = true;
                }
                Err(err)
            }
            Err(is_explicit_cancel) => {
                if is_explicit_cancel {
                    let _ = self.cancel.take_armed();
                }
                self.send_attention_and_drain().await;
                Err(SybaseError::cancelled("Sybase query cancelled"))
            }
        }
    }

    async fn read_reply_streaming<FS, FR>(
        &mut self,
        mut on_schema: FS,
        mut on_row: FR,
    ) -> Result<SybaseStreamSummary, SybaseError>
    where
        FS: FnMut(&[SybaseColumnMeta]) -> Result<(), SybaseError>,
        FR: FnMut(Vec<SybaseCellValue>) -> Result<(), SybaseError>,
    {
        let mut columns: Vec<SybaseColumnMeta> = Vec::new();
        let mut rows_affected: i64 = -1;
        let mut return_status: Option<i32> = None;
        let mut warnings: Vec<String> = Vec::new();
        let mut first_error: Option<SybaseError> = None;
        let mut callback_error: Option<SybaseError> = None;

        loop {
            let token = self.next_token_cancellable().await?;
            match token {
                TdsToken::RowFmt(mut cols) => {
                    if self.enable_lowercase_column_names {
                        for col in &mut cols {
                            col.label = col.label.to_lowercase();
                            col.name = col.name.to_lowercase();
                        }
                    }
                    columns = cols;
                    if first_error.is_none()
                        && callback_error.is_none()
                        && let Err(err) = on_schema(&columns)
                    {
                        callback_error = Some(err);
                    }
                }
                TdsToken::Row(row) => {
                    if first_error.is_none()
                        && callback_error.is_none()
                        && let Err(err) = on_row(row)
                    {
                        callback_error = Some(err);
                    }
                }
                TdsToken::Eed(eed) => {
                    if is_fatal_severity(eed.severity) {
                        if first_error.is_none() {
                            let sqlstate =
                                (!eed.sqlstate.is_empty()).then_some(eed.sqlstate.as_str());
                            first_error = Some(SybaseError::from_server_message(
                                eed.msgno,
                                eed.severity,
                                eed.state,
                                sqlstate,
                                eed.message,
                            ));
                        }
                    } else {
                        warnings.push(eed.message);
                    }
                }
                TdsToken::EnvChange(EnvChange::Database { new, .. }) => {
                    self.database = new;
                }
                TdsToken::EnvChange(EnvChange::PacketSize { new, .. }) => {
                    self.packet_size = usize::from(new).max(TDS_INITIAL_PACKET_SIZE);
                }
                TdsToken::ReturnStatus(status) => {
                    return_status = Some(status);
                }
                TdsToken::DoneInProc(done) => {
                    self.in_transaction = done.status.in_xact();
                    if done.status.has_count() {
                        rows_affected = i64::from(done.count);
                    }
                }
                TdsToken::DoneProc(done) | TdsToken::Done(done) => {
                    self.in_transaction = done.status.in_xact();
                    if done.status.has_count() {
                        rows_affected = i64::from(done.count);
                    }
                    if !done.status.has_more() {
                        break;
                    }
                }
                TdsToken::ParamFmt(_)
                | TdsToken::Params(_)
                | TdsToken::Msg { .. }
                | TdsToken::EnvChange(_)
                | TdsToken::LoginAck { .. }
                | TdsToken::Capability(_)
                | TdsToken::DynamicAck { .. } => {}
            }
        }

        if let Some(err) = first_error {
            return Err(err);
        }
        if let Some(err) = callback_error {
            return Err(err);
        }

        Ok(SybaseStreamSummary {
            columns,
            rows_affected,
            return_status,
            warnings,
        })
    }

    /// Execute a `TDS_LANGUAGE` batch and buffer all returned rows into a [`SybaseQueryResult`].
    pub async fn execute_language(&mut self, sql: &str) -> Result<SybaseQueryResult, SybaseError> {
        let mut rows = Vec::new();
        let summary = self
            .execute_language_streaming(
                sql,
                |_| Ok(()),
                |row| {
                    rows.push(row);
                    Ok(())
                },
            )
            .await?;
        let rows_affected = if summary.rows_affected >= 0 {
            summary.rows_affected
        } else if !summary.columns.is_empty() {
            rows.len() as i64
        } else {
            -1
        };
        Ok(SybaseQueryResult {
            columns: summary.columns,
            rows,
            rows_affected,
            return_status: summary.return_status,
            warnings: summary.warnings,
        })
    }

    /// Execute a `TDS_LANGUAGE` batch and stream column metadata and decoded rows directly into callbacks.
    pub async fn execute_language_streaming<FS, FR>(
        &mut self,
        sql: &str,
        on_schema: FS,
        on_row: FR,
    ) -> Result<SybaseStreamSummary, SybaseError>
    where
        FS: FnMut(&[SybaseColumnMeta]) -> Result<(), SybaseError>,
        FR: FnMut(Vec<SybaseCellValue>) -> Result<(), SybaseError>,
    {
        let payload = encode_language_request(sql, false);
        self.write_request(&payload).await?;
        self.read_reply_streaming(on_schema, on_row).await
    }

    /// Execute a parameterized `TDS_LANGUAGE` batch (`@p0`, `@p1`, ...) and buffer all rows.
    pub async fn execute_language_params(
        &mut self,
        sql: &str,
        params: &[SybaseParam],
    ) -> Result<SybaseQueryResult, SybaseError> {
        let mut rows = Vec::new();
        let summary = self
            .execute_language_params_streaming(
                sql,
                params,
                |_| Ok(()),
                |row| {
                    rows.push(row);
                    Ok(())
                },
            )
            .await?;
        let rows_affected = if summary.rows_affected >= 0 {
            summary.rows_affected
        } else if !summary.columns.is_empty() {
            rows.len() as i64
        } else {
            -1
        };
        Ok(SybaseQueryResult {
            columns: summary.columns,
            rows,
            rows_affected,
            return_status: summary.return_status,
            warnings: summary.warnings,
        })
    }

    /// Execute a parameterized `TDS_LANGUAGE` batch (`@p0`, `@p1`, ...) and stream rows into callbacks.
    pub async fn execute_language_params_streaming<FS, FR>(
        &mut self,
        sql: &str,
        params: &[SybaseParam],
        on_schema: FS,
        on_row: FR,
    ) -> Result<SybaseStreamSummary, SybaseError>
    where
        FS: FnMut(&[SybaseColumnMeta]) -> Result<(), SybaseError>,
        FR: FnMut(Vec<SybaseCellValue>) -> Result<(), SybaseError>,
    {
        let named_sql = rewrite_qmark_to_named_params(sql);
        let payload = encode_language_params_request(&named_sql, params, false)?;
        self.write_request(&payload).await?;
        self.read_reply_streaming(on_schema, on_row).await
    }

    /// Prepare a `TDS_DYNAMIC` statement under `id` for the given `?`-parameterized `sql`.
    pub async fn prepare_dynamic(&mut self, id: &str, sql: &str) -> Result<(), SybaseError> {
        let wide = sql.len() > 60_000;
        let payload = encode_dynamic_prepare(id, sql, wide);
        self.write_request(&payload).await?;
        let _ = self.read_reply_streaming(|_| Ok(()), |_| Ok(())).await?;
        Ok(())
    }

    /// Execute a previously prepared `TDS_DYNAMIC` statement and buffer all returned rows.
    pub async fn execute_dynamic(
        &mut self,
        id: &str,
        params: &[SybaseParam],
    ) -> Result<SybaseQueryResult, SybaseError> {
        let mut rows = Vec::new();
        let summary = self
            .execute_dynamic_streaming(
                id,
                params,
                |_| Ok(()),
                |row| {
                    rows.push(row);
                    Ok(())
                },
            )
            .await?;
        let rows_affected = if summary.rows_affected >= 0 {
            summary.rows_affected
        } else if !summary.columns.is_empty() {
            rows.len() as i64
        } else {
            -1
        };
        Ok(SybaseQueryResult {
            columns: summary.columns,
            rows,
            rows_affected,
            return_status: summary.return_status,
            warnings: summary.warnings,
        })
    }

    /// Execute a previously prepared `TDS_DYNAMIC` statement and stream rows directly into callbacks.
    pub async fn execute_dynamic_streaming<FS, FR>(
        &mut self,
        id: &str,
        params: &[SybaseParam],
        on_schema: FS,
        on_row: FR,
    ) -> Result<SybaseStreamSummary, SybaseError>
    where
        FS: FnMut(&[SybaseColumnMeta]) -> Result<(), SybaseError>,
        FR: FnMut(Vec<SybaseCellValue>) -> Result<(), SybaseError>,
    {
        let payload = encode_dynamic_exec(id, params, false)?;
        self.write_request(&payload).await?;
        self.read_reply_streaming(on_schema, on_row).await
    }

    /// Deallocate a previously prepared `TDS_DYNAMIC` statement on the server.
    pub async fn dealloc_dynamic(&mut self, id: &str) -> Result<(), SybaseError> {
        let payload = encode_dynamic_dealloc(id, false);
        self.write_request(&payload).await?;
        let _ = self.read_reply_streaming(|_| Ok(()), |_| Ok(())).await?;
        Ok(())
    }

    /// Switch the session's active database catalog using bracket-quoted `USE [<database>]`.
    pub async fn use_database(&mut self, database: &str) -> Result<(), SybaseError> {
        validate_database_name(database)?;
        let sql = format!("USE [{database}]");
        let _ = self.execute_language(&sql).await?;
        self.database = database.to_string();
        Ok(())
    }

    /// Begin an explicit transaction, optionally setting the Sybase isolation level first.
    pub async fn begin(
        &mut self,
        isolation: Option<SybaseIsolationLevel>,
    ) -> Result<(), SybaseError> {
        if let Some(level) = isolation {
            let _ = self.execute_language(level.set_sql()).await?;
        }
        let _ = self.execute_language("BEGIN TRANSACTION").await?;
        self.in_transaction = true;
        Ok(())
    }

    /// Commit the active explicit transaction.
    pub async fn commit(&mut self) -> Result<(), SybaseError> {
        let _ = self.execute_language("COMMIT TRANSACTION").await?;
        self.in_transaction = false;
        Ok(())
    }

    /// Roll back the active explicit transaction.
    pub async fn rollback(&mut self) -> Result<(), SybaseError> {
        let _ = self.execute_language("ROLLBACK TRANSACTION").await?;
        self.in_transaction = false;
        Ok(())
    }

    /// Create a transaction savepoint (`SAVE TRANSACTION <name>`).
    pub async fn savepoint(&mut self, name: &str) -> Result<(), SybaseError> {
        validate_savepoint_name(name)?;
        let sql = format!("SAVE TRANSACTION {name}");
        let _ = self.execute_language(&sql).await?;
        Ok(())
    }

    /// Roll back to a transaction savepoint (`ROLLBACK TRANSACTION <name>`).
    pub async fn rollback_to_savepoint(&mut self, name: &str) -> Result<(), SybaseError> {
        validate_savepoint_name(name)?;
        let sql = format!("ROLLBACK TRANSACTION {name}");
        let _ = self.execute_language(&sql).await?;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;
    use std::time::Duration;

    use tokio::net::{TcpListener, TcpStream};

    use super::*;
    use crate::codecs::SybaseTypeId;
    use crate::tds::packet::{DEFAULT_MAX_MESSAGE_BYTES, TdsPacketStream, write_tds_message};
    use crate::tds::requests::{
        TDS_DYN_EXEC, TDS_DYN_PREPARE, TDS_TOKEN_DYNAMIC, TDS_TOKEN_LANGUAGE, TDS_TOKEN_PARAMFMT,
        TDS_TOKEN_PARAMS,
    };
    use crate::tds::rowfmt::{decode_paramfmt, decode_row};
    use crate::tds::tokens::{DoneStatus, TokenStreamReader};
    use crate::transport::{SybaseCancelHandle, SybaseCancelState, SybaseStream};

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

    async fn connected_pair_with_lowercase(
        cancel: Arc<SybaseCancelState>,
        query_timeout: Duration,
        attention_drain_timeout: Duration,
        enable_lowercase_column_names: bool,
    ) -> (SybaseSession, TcpStream) {
        let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
        let addr = listener.local_addr().expect("addr");
        let (client_sock, server_res) = tokio::join!(TcpStream::connect(addr), listener.accept());
        let client_sock = client_sock.expect("connect");
        let (server_sock, _) = server_res.expect("accept");
        let session = SybaseSession {
            stream: SybaseStream::Plain(client_sock),
            reader: TokenStreamReader::new(),
            packet_size: 4096,
            database: "master".to_string(),
            cancel,
            in_transaction: false,
            broken: false,
            query_timeout,
            attention_drain_timeout,
            enable_lowercase_column_names,
        };
        (session, server_sock)
    }

    async fn connected_pair(
        cancel: Arc<SybaseCancelState>,
        query_timeout: Duration,
        attention_drain_timeout: Duration,
    ) -> (SybaseSession, TcpStream) {
        connected_pair_with_lowercase(cancel, query_timeout, attention_drain_timeout, false).await
    }

    #[tokio::test]
    async fn fatal_eed_drains_to_final_done_and_keeps_session_healthy() {
        let cancel = Arc::new(SybaseCancelState::new());
        let (mut session, mut peer) =
            connected_pair(cancel, Duration::from_secs(5), Duration::from_secs(1)).await;

        let server = tokio::spawn(async move {
            let mut pkt = TdsPacketStream::new();
            let _ = pkt
                .read_full_message(&mut peer, DEFAULT_MAX_MESSAGE_BYTES)
                .await
                .expect("req 1");
            let mut reply = Vec::new();
            push_eed(&mut reply, 2601, 16, "23000", "duplicate key");
            push_done(&mut reply, DoneStatus::ERROR, 0);
            write_tds_message(&mut peer, PacketType::Reply, &reply, 4096)
                .await
                .expect("reply 1");

            // Second batch verifies stream remained in sync.
            let _ = pkt
                .read_full_message(&mut peer, DEFAULT_MAX_MESSAGE_BYTES)
                .await
                .expect("req 2");
            let mut ok = Vec::new();
            push_done(&mut ok, DoneStatus::COUNT, 1);
            write_tds_message(&mut peer, PacketType::Reply, &ok, 4096)
                .await
                .expect("reply 2");
        });

        let err = session
            .execute_language("INSERT INTO t VALUES (1)")
            .await
            .unwrap_err();
        assert_eq!(err.kind, SybaseErrorKind::Integrity);
        assert!(!session.is_broken());

        let res = session
            .execute_language("SELECT 1")
            .await
            .expect("follow-up succeeds");
        assert_eq!(res.rows_affected, 1);
        server.await.expect("server join");
    }

    #[tokio::test]
    async fn informational_eed_is_collected_as_warning() {
        let cancel = Arc::new(SybaseCancelState::new());
        let (mut session, mut peer) =
            connected_pair(cancel, Duration::from_secs(5), Duration::from_secs(1)).await;

        let server = tokio::spawn(async move {
            let mut pkt = TdsPacketStream::new();
            let _ = pkt
                .read_full_message(&mut peer, DEFAULT_MAX_MESSAGE_BYTES)
                .await
                .expect("req");
            let mut reply = Vec::new();
            push_eed(&mut reply, 5701, 10, "01000", "Changed database context");
            push_done(&mut reply, DoneStatus::COUNT, 0);
            write_tds_message(&mut peer, PacketType::Reply, &reply, 4096)
                .await
                .expect("reply");
        });

        let res = session.execute_language("PRINT 'hi'").await.expect("ok");
        assert_eq!(res.warnings, vec!["Changed database context".to_string()]);
        assert!(!session.is_broken());
        server.await.expect("server join");
    }

    #[tokio::test]
    async fn begin_and_done_inxact_track_transaction_state() {
        let cancel = Arc::new(SybaseCancelState::new());
        let (mut session, mut peer) =
            connected_pair(cancel, Duration::from_secs(5), Duration::from_secs(1)).await;

        let server = tokio::spawn(async move {
            let mut pkt = TdsPacketStream::new();
            let (_, _, req1) = pkt
                .read_full_message(&mut peer, DEFAULT_MAX_MESSAGE_BYTES)
                .await
                .expect("begin");
            assert_eq!(&req1[6..], b"BEGIN TRANSACTION");
            let mut r1 = Vec::new();
            push_done(&mut r1, DoneStatus::INXACT, 0);
            write_tds_message(&mut peer, PacketType::Reply, &r1, 4096)
                .await
                .expect("r1");

            let (_, _, req2) = pkt
                .read_full_message(&mut peer, DEFAULT_MAX_MESSAGE_BYTES)
                .await
                .expect("commit");
            assert_eq!(&req2[6..], b"COMMIT TRANSACTION");
            let mut r2 = Vec::new();
            push_done(&mut r2, 0, 0);
            write_tds_message(&mut peer, PacketType::Reply, &r2, 4096)
                .await
                .expect("r2");
        });

        assert!(!session.in_transaction());
        session.begin(None).await.expect("begin");
        assert!(session.in_transaction());
        session.commit().await.expect("commit");
        assert!(!session.in_transaction());
        server.await.expect("server join");
    }

    #[tokio::test]
    async fn attention_cancel_sends_packet_drains_ack_and_allows_next_batch() {
        let cancel = Arc::new(SybaseCancelState::new());
        let handle = SybaseCancelHandle::new(Arc::clone(&cancel));
        let (mut session, mut peer) =
            connected_pair(cancel, Duration::from_secs(5), Duration::from_secs(2)).await;

        let server = tokio::spawn(async move {
            let mut pkt = TdsPacketStream::new();
            let (pt1, _, _) = pkt
                .read_full_message(&mut peer, DEFAULT_MAX_MESSAGE_BYTES)
                .await
                .expect("stalled query");
            assert_eq!(pt1, PacketType::Normal);

            // Wait for ATTENTION packet from client
            let (pt2, status2, body2) = pkt
                .read_full_message(&mut peer, DEFAULT_MAX_MESSAGE_BYTES)
                .await
                .expect("attention");
            assert_eq!(pt2, PacketType::Attention);
            assert_eq!(status2, 0x01);
            assert!(body2.is_empty());

            // Acknowledge ATTENTION with Done carrying ATTN (0x0020)
            let mut ack = Vec::new();
            push_done(&mut ack, DoneStatus::ATTN, 0);
            write_tds_message(&mut peer, PacketType::Reply, &ack, 4096)
                .await
                .expect("attn ack");

            // Handle follow-up batch on the same session
            let (_, _, next_req) = pkt
                .read_full_message(&mut peer, DEFAULT_MAX_MESSAGE_BYTES)
                .await
                .expect("next batch");
            assert_eq!(&next_req[6..], b"SELECT 1");
            let mut ok = Vec::new();
            push_done(&mut ok, DoneStatus::COUNT, 1);
            write_tds_message(&mut peer, PacketType::Reply, &ok, 4096)
                .await
                .expect("next reply");
        });

        let trigger = tokio::spawn(async move {
            tokio::time::sleep(Duration::from_millis(30)).await;
            handle.cancel();
        });

        let err = session
            .execute_language("WAITFOR DELAY '00:00:10'")
            .await
            .unwrap_err();
        assert_eq!(err.kind, SybaseErrorKind::QueryCancelled);
        assert_eq!(err.sqlstate.as_deref(), Some("57014"));
        assert!(!session.is_broken());

        let ok = session
            .execute_language("SELECT 1")
            .await
            .expect("next batch succeeds");
        assert_eq!(ok.rows_affected, 1);

        let _ = trigger.await;
        server.await.expect("server join");
    }

    #[tokio::test]
    async fn attention_drain_timeout_marks_session_broken() {
        let cancel = Arc::new(SybaseCancelState::new());
        let handle = SybaseCancelHandle::new(Arc::clone(&cancel));
        let (mut session, mut peer) =
            connected_pair(cancel, Duration::from_secs(5), Duration::from_millis(80)).await;

        let _server = tokio::spawn(async move {
            let mut pkt = TdsPacketStream::new();
            let _ = pkt
                .read_full_message(&mut peer, DEFAULT_MAX_MESSAGE_BYTES)
                .await;
            let _ = pkt
                .read_full_message(&mut peer, DEFAULT_MAX_MESSAGE_BYTES)
                .await;
            // Intentionally never acknowledge ATTENTION
            tokio::time::sleep(Duration::from_secs(5)).await;
        });

        tokio::spawn(async move {
            tokio::time::sleep(Duration::from_millis(20)).await;
            handle.cancel();
        });

        let err = session
            .execute_language("WAITFOR DELAY '00:00:10'")
            .await
            .unwrap_err();
        assert_eq!(err.kind, SybaseErrorKind::QueryCancelled);
        assert!(session.is_broken());
    }

    #[tokio::test]
    async fn dynamic_prepare_and_exec_send_op_1_then_op_2() {
        let cancel = Arc::new(SybaseCancelState::new());
        let (mut session, mut peer) =
            connected_pair(cancel, Duration::from_secs(5), Duration::from_secs(1)).await;

        let server = tokio::spawn(async move {
            let mut pkt = TdsPacketStream::new();
            let (_, _, prep_body) = pkt
                .read_full_message(&mut peer, DEFAULT_MAX_MESSAGE_BYTES)
                .await
                .expect("prepare");
            assert_eq!(prep_body[0], TDS_TOKEN_DYNAMIC);
            assert_eq!(prep_body[3], TDS_DYN_PREPARE);
            let mut ack1 = Vec::new();
            push_done(&mut ack1, 0, 0);
            write_tds_message(&mut peer, PacketType::Reply, &ack1, 4096)
                .await
                .expect("ack1");

            let (_, _, exec_body) = pkt
                .read_full_message(&mut peer, DEFAULT_MAX_MESSAGE_BYTES)
                .await
                .expect("exec");
            assert_eq!(exec_body[0], TDS_TOKEN_DYNAMIC);
            assert_eq!(exec_body[3], TDS_DYN_EXEC);

            let mut reply = Vec::new();
            // 1 INT4 column "v"
            let mut fmt = Vec::new();
            fmt.extend_from_slice(&1_u16.to_le_bytes());
            fmt.push(1);
            fmt.push(b'v');
            fmt.push(0);
            fmt.extend_from_slice(&0_u32.to_le_bytes());
            fmt.push(SybaseTypeId::Int4 as u8);
            fmt.push(0);
            reply.push(0xEE);
            reply.extend_from_slice(&(fmt.len() as u16).to_le_bytes());
            reply.extend_from_slice(&fmt);
            reply.push(0xD1);
            reply.extend_from_slice(&42_i32.to_le_bytes());
            push_done(&mut reply, DoneStatus::COUNT, 1);
            write_tds_message(&mut peer, PacketType::Reply, &reply, 4096)
                .await
                .expect("exec reply");
        });

        session
            .prepare_dynamic("vtb_d1", "SELECT ? + ?")
            .await
            .expect("prepare");
        let res = session
            .execute_dynamic("vtb_d1", &[SybaseParam::Int64(40), SybaseParam::Int64(2)])
            .await
            .expect("exec");
        assert_eq!(res.rows, vec![vec![SybaseCellValue::Int64(42)]]);
        server.await.expect("server join");
    }

    #[tokio::test]
    async fn execute_language_params_rewrites_qmark_and_sends_named_params() {
        let cancel = Arc::new(SybaseCancelState::new());
        let (mut session, mut peer) =
            connected_pair(cancel, Duration::from_secs(5), Duration::from_secs(1)).await;

        let server = tokio::spawn(async move {
            let mut pkt = TdsPacketStream::new();
            let (pt, _, body) = pkt
                .read_full_message(&mut peer, DEFAULT_MAX_MESSAGE_BYTES)
                .await
                .expect("language params request");
            assert_eq!(pt, PacketType::Normal);
            assert_eq!(body[0], TDS_TOKEN_LANGUAGE);
            let lang_len = u32::from_le_bytes([body[1], body[2], body[3], body[4]]) as usize;
            assert_eq!(body[5], 1);
            let sql = std::str::from_utf8(&body[6..5 + lang_len]).expect("utf-8 sql");
            assert_eq!(sql, "INSERT INTO items (id, tag) VALUES (@p0, @p1)");

            let rest = &body[5 + lang_len..];
            assert_eq!(rest[0], TDS_TOKEN_PARAMFMT);
            let pfmt_len = u16::from_le_bytes([rest[1], rest[2]]) as usize;
            let cols = decode_paramfmt(&rest[3..3 + pfmt_len], false).expect("decode paramfmt");
            let names: Vec<&str> = cols.iter().map(|c| c.name.as_str()).collect();
            assert_eq!(names, vec!["@p0", "@p1"]);

            let params_tok = &rest[3 + pfmt_len..];
            assert_eq!(params_tok[0], TDS_TOKEN_PARAMS);
            let mut cursor = &params_tok[1..];
            let decoded = decode_row(&mut cursor, &cols).expect("decode params");
            assert!(cursor.is_empty());
            assert_eq!(
                decoded,
                vec![
                    SybaseCellValue::Int64(9),
                    SybaseCellValue::String("alpha".to_string()),
                ]
            );

            let mut reply = Vec::new();
            push_done(&mut reply, DoneStatus::COUNT, 1);
            write_tds_message(&mut peer, PacketType::Reply, &reply, 4096)
                .await
                .expect("reply");
        });

        let res = session
            .execute_language_params(
                "INSERT INTO items (id, tag) VALUES (?, ?)",
                &[
                    SybaseParam::Int64(9),
                    SybaseParam::String("alpha".to_string()),
                ],
            )
            .await
            .expect("execute_language_params");
        assert_eq!(res.rows_affected, 1);
        assert!(!session.is_broken());
        server.await.expect("server join");
    }

    fn push_u8_str(buf: &mut Vec<u8>, value: &str) {
        buf.push(value.len() as u8);
        buf.extend_from_slice(value.as_bytes());
    }

    fn build_mixed_case_rowfmt_reply() -> Vec<u8> {
        let mut fmt = Vec::new();
        fmt.extend_from_slice(&4_u16.to_le_bytes());

        // 1. "USER_ID"
        push_u8_str(&mut fmt, "USER_ID");
        fmt.push(0x00);
        fmt.extend_from_slice(&0_u32.to_le_bytes());
        fmt.push(SybaseTypeId::Int4 as u8);
        fmt.push(0);

        // 2. "DisplayName"
        push_u8_str(&mut fmt, "DisplayName");
        fmt.push(0x00);
        fmt.extend_from_slice(&0_u32.to_le_bytes());
        fmt.push(SybaseTypeId::Int4 as u8);
        fmt.push(0);

        // 3. "ÜBER_COL" (non-ASCII Unicode)
        push_u8_str(&mut fmt, "ÜBER_COL");
        fmt.push(0x00);
        fmt.extend_from_slice(&0_u32.to_le_bytes());
        fmt.push(SybaseTypeId::Int4 as u8);
        fmt.push(0);

        // 4. "" (unnamed expression column)
        push_u8_str(&mut fmt, "");
        fmt.push(0x00);
        fmt.extend_from_slice(&0_u32.to_le_bytes());
        fmt.push(SybaseTypeId::Int4 as u8);
        fmt.push(0);

        let mut reply = Vec::new();
        reply.push(0xEE);
        reply.extend_from_slice(&(fmt.len() as u16).to_le_bytes());
        reply.extend_from_slice(&fmt);
        reply.push(0xD1);
        reply.extend_from_slice(&1_i32.to_le_bytes());
        reply.extend_from_slice(&2_i32.to_le_bytes());
        reply.extend_from_slice(&3_i32.to_le_bytes());
        reply.extend_from_slice(&4_i32.to_le_bytes());
        push_done(&mut reply, DoneStatus::COUNT, 1);
        reply
    }

    fn build_mixed_case_rowfmt2_reply() -> Vec<u8> {
        let mut fmt2 = Vec::new();
        fmt2.extend_from_slice(&3_u16.to_le_bytes());

        for (label, name) in [
            ("USER_ID", "USER_ID"),
            ("DisplayName", "DisplayName"),
            ("TotalCount", "RAW_COL"),
        ] {
            push_u8_str(&mut fmt2, label);
            push_u8_str(&mut fmt2, "");
            push_u8_str(&mut fmt2, "");
            push_u8_str(&mut fmt2, "");
            push_u8_str(&mut fmt2, name);
            fmt2.extend_from_slice(&0_u32.to_le_bytes());
            fmt2.extend_from_slice(&0_u32.to_le_bytes());
            fmt2.push(SybaseTypeId::Int4 as u8);
            fmt2.push(0);
        }

        let mut reply = Vec::new();
        reply.push(0x61);
        reply.extend_from_slice(&(fmt2.len() as u32).to_le_bytes());
        reply.extend_from_slice(&fmt2);
        reply.push(0xD1);
        reply.extend_from_slice(&10_i32.to_le_bytes());
        reply.extend_from_slice(&20_i32.to_le_bytes());
        reply.extend_from_slice(&30_i32.to_le_bytes());
        push_done(&mut reply, DoneStatus::COUNT, 1);
        reply
    }

    #[tokio::test]
    async fn rowfmt_lowercase_flag_controls_column_names_and_streaming_schema() {
        for (lowercase, expected_rowfmt, expected_rowfmt2) in [
            (
                false,
                vec!["USER_ID", "DisplayName", "ÜBER_COL", ""],
                vec![
                    ("USER_ID", "USER_ID"),
                    ("DisplayName", "DisplayName"),
                    ("TotalCount", "RAW_COL"),
                ],
            ),
            (
                true,
                vec!["user_id", "displayname", "über_col", ""],
                vec![
                    ("user_id", "user_id"),
                    ("displayname", "displayname"),
                    ("totalcount", "raw_col"),
                ],
            ),
        ] {
            let cancel = Arc::new(SybaseCancelState::new());
            let (mut session, mut peer) = connected_pair_with_lowercase(
                cancel,
                Duration::from_secs(5),
                Duration::from_secs(1),
                lowercase,
            )
            .await;

            let server = tokio::spawn(async move {
                let mut pkt = TdsPacketStream::new();
                for reply in [
                    build_mixed_case_rowfmt_reply(),
                    build_mixed_case_rowfmt2_reply(),
                    build_mixed_case_rowfmt2_reply(),
                ] {
                    let _ = pkt
                        .read_full_message(&mut peer, DEFAULT_MAX_MESSAGE_BYTES)
                        .await
                        .expect("req");
                    write_tds_message(&mut peer, PacketType::Reply, &reply, 4096)
                        .await
                        .expect("reply");
                }
            });

            let mut streamed_rowfmt = Vec::new();
            let summary1 = session
                .execute_language_streaming(
                    "SELECT USER_ID, DisplayName, ÜBER_COL, 4 FROM t",
                    |cols| {
                        streamed_rowfmt = cols.iter().map(|c| c.name.clone()).collect();
                        Ok(())
                    },
                    |_| Ok(()),
                )
                .await
                .expect("rowfmt query");
            assert_eq!(streamed_rowfmt, expected_rowfmt);
            let res_names1: Vec<&str> = summary1.columns.iter().map(|c| c.name.as_str()).collect();
            assert_eq!(res_names1, expected_rowfmt);

            let mut streamed_rowfmt2 = Vec::new();
            let _ = session
                .execute_language_streaming(
                    "SELECT USER_ID, DisplayName, RAW_COL AS TotalCount FROM t",
                    |cols| {
                        streamed_rowfmt2 = cols
                            .iter()
                            .map(|c| (c.label.clone(), c.name.clone()))
                            .collect();
                        Ok(())
                    },
                    |_| Ok(()),
                )
                .await
                .expect("rowfmt2 streaming query");
            let streamed_pairs2: Vec<(&str, &str)> = streamed_rowfmt2
                .iter()
                .map(|(l, n)| (l.as_str(), n.as_str()))
                .collect();
            assert_eq!(streamed_pairs2, expected_rowfmt2);

            let res2 = session
                .execute_language("SELECT USER_ID, DisplayName, RAW_COL AS TotalCount FROM t")
                .await
                .expect("rowfmt2 query");
            let pairs2: Vec<(&str, &str)> = res2
                .columns
                .iter()
                .map(|c| (c.label.as_str(), c.name.as_str()))
                .collect();
            assert_eq!(pairs2, expected_rowfmt2);

            server.await.expect("server join");
        }
    }
}
