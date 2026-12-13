//! Dedicated non-pooled PostgreSQL `CopyBoth` logical replication session handshake, catalog
//! preflight, publication custom-type preloading, `IDENTIFY_SYSTEM` verification, `pgoutput`
//! tuple hydration, and clean `CopyDone` shutdown.

pub mod feedback;
pub mod pgoutput;
pub mod stream;
pub mod supervisor;

mod preflight;
mod py_bridge;

pub use stream::{ReplicationDelivery, ReplicationSession};
pub use supervisor::{
    MAX_RAW_RECONNECT_ATTEMPTS, PostgresReplicationResume, ReplicationEventDelivery,
    ReplicationStreamEvent, ReplicationSupervisor, raw_reconnect_delay,
};

pub use pgoutput::{
    ActiveLogicalTx, BoundedReplicationQueue, DEFAULT_MAX_QUEUE_BYTES, DEFAULT_MAX_QUEUE_RECORDS,
    DEFAULT_MAX_RECORD_BYTES, DEFAULT_MAX_RELATIONS, OldTupleKind, PgOutputColumn, PgOutputDecoder,
    PgOutputFrame, PgOutputRelationSchema, PgOutputTupleValue, ReplicationDedupKey,
    ReplicationRecord,
};

pub use py_bridge::{
    AsyncPostgresReplication, pgoutput_tuple_to_python_dict, pgoutput_tuple_value_to_python,
    replication_stream_event_to_python, verified_identity_to_python,
};
pub(crate) use py_bridge::{
    extract_opt_lsn, extract_replication_queue_capacity, register_pymodule, spawn_open_replication,
    spawn_replication_identity,
};

use crate::codecs::CodecContext;
use crate::config::PostgresConfig;
use crate::errors::PostgresError;
use crate::protocol::{
    MAX_BACKEND_FRAME_LENGTH, ReplicationBackendMessage, TERMINATE_FRAME, parse_error_fields,
    read_replication_message,
};
use crate::result::TransactionStatus;
use crate::session::{ExchangeState, PostgresConnection, establish_standalone_connection};
use crate::types::TypeCatalog;
use postgres_protocol::message::backend::Message;
use postgres_protocol::message::frontend;
use preflight::{
    VerifiedConnectFailure, build_start_replication_command, build_verified_identity,
    ensure_session_capable_pooler, run_catalog_preflight, run_connect_preflight,
    run_identify_system, run_verified_connect_preflight, validate_replication_identifier,
    verify_system_database,
};
use std::collections::HashMap;
use std::time::Duration;
use tokio::io::AsyncWriteExt;
use tokio::time::Instant;

/// Maximum UTF-8 byte length of a PostgreSQL replication slot or publication identifier (`NAMEDATALEN - 1`).
pub const MAX_REPLICATION_IDENTIFIER_BYTES: usize = 63;

const SOCKET_DISCARD_GRACE: Duration = Duration::from_millis(50);

/// Verified server, slot, and publication identity captured from catalog preflight and `IDENTIFY_SYSTEM`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct VerifiedReplicationIdentity {
    /// Cluster `systemid` reported by `IDENTIFY_SYSTEM`.
    pub system_identifier: String,
    /// Current timeline ID reported by `IDENTIFY_SYSTEM`.
    pub timeline: i32,
    /// Verified database name matching both `pg_replication_slots.database` and `IDENTIFY_SYSTEM`.
    pub database: String,
    /// Caller-provisioned logical `pgoutput` replication slot name.
    pub slot: String,
    /// Deterministic lowercase SHA-256 hex digest over publication flags and member definitions.
    pub publication_fingerprint: String,
    /// Slot `confirmed_flush_lsn` observed during preflight.
    pub confirmed_flush_lsn: u64,
    /// Slot `restart_lsn` observed during preflight.
    pub restart_lsn: u64,
}

/// Format a 64-bit PostgreSQL WAL LSN as uppercase `"X/Y"` hexadecimal text.
pub fn format_pg_lsn(lsn: u64) -> String {
    let hi = (lsn >> 32) as u32;
    let lo = lsn as u32;
    format!("{hi:X}/{lo:X}")
}

/// Parse canonical PostgreSQL `"X/Y"` hexadecimal LSN text into a 64-bit byte offset.
///
/// Requires strictly one `'/'` separator with `1..=8` ASCII hexadecimal digits on each side and
/// rejects whitespace, signs, underscores, or `0x` prefixes.
pub fn parse_pg_lsn(raw: &str) -> Result<u64, PostgresError> {
    let Some((hi_str, lo_str)) = raw.split_once('/') else {
        return Err(PostgresError::Data(format!(
            "invalid PostgreSQL LSN {raw:?}: expected `X/Y` hexadecimal format"
        )));
    };
    if lo_str.contains('/') {
        return Err(PostgresError::Data(format!(
            "invalid PostgreSQL LSN {raw:?}: expected a single `/` separator"
        )));
    }
    let hi = parse_lsn_half(hi_str, raw)?;
    let lo = parse_lsn_half(lo_str, raw)?;
    Ok((u64::from(hi) << 32) | u64::from(lo))
}

/// Dedicated non-pooled PostgreSQL logical replication (`replication=database`) connection in active
/// `CopyBoth` mode.
#[derive(Debug)]
pub struct PostgresReplicationConnection {
    conn: PostgresConnection,
    identity: VerifiedReplicationIdentity,
    type_catalog: TypeCatalog,
    type_identities: HashMap<u32, (String, String)>,
    codec_ctx: CodecContext,
    effective_start_lsn: u64,
}

impl PostgresReplicationConnection {
    /// Validate a caller-provisioned logical `pgoutput` slot and publication alongside `IDENTIFY_SYSTEM`
    /// without starting replication or borrowing a query-pool connection.
    pub async fn probe_identity(
        config: &PostgresConfig,
        slot: &str,
        publication: &str,
    ) -> Result<VerifiedReplicationIdentity, PostgresError> {
        ensure_session_capable_pooler(config)?;
        validate_replication_identifier(slot, "slot")?;
        validate_replication_identifier(publication, "publication")?;

        let preflight = run_catalog_preflight(config, slot, publication).await?;
        let mut repl_conn = establish_standalone_connection(config, true).await?;
        let sys_res = run_identify_system(&mut repl_conn, config.connect_timeout).await;
        close_connection_bounded(&mut repl_conn, config.connect_timeout).await;
        let system = sys_res?;
        verify_system_database(&system, &preflight.database)?;

        Ok(build_verified_identity(slot, preflight, system))
    }

    /// Establish a dedicated `replication=database` logical `pgoutput` `CopyBoth` session after
    /// verifying catalog slot/publication metadata, preloading published custom types, and running `IDENTIFY_SYSTEM`.
    pub async fn connect_logical(
        config: &PostgresConfig,
        slot: &str,
        publication: &str,
        start_lsn: Option<u64>,
    ) -> Result<Self, PostgresError> {
        ensure_session_capable_pooler(config)?;
        validate_replication_identifier(slot, "slot")?;
        validate_replication_identifier(publication, "publication")?;

        let (preflight, type_catalog, type_identities) =
            run_connect_preflight(config, slot, publication, start_lsn).await?;

        let mut repl_conn = establish_standalone_connection(config, true).await?;
        let system = match run_identify_system(&mut repl_conn, config.connect_timeout).await {
            Ok(sys) => sys,
            Err(err) => {
                close_connection_bounded(&mut repl_conn, config.connect_timeout).await;
                return Err(err);
            }
        };
        if let Err(err) = verify_system_database(&system, &preflight.database) {
            close_connection_bounded(&mut repl_conn, config.connect_timeout).await;
            return Err(err);
        }
        if let Some(requested_lsn) = start_lsn
            && requested_lsn > system.xlogpos
        {
            close_connection_bounded(&mut repl_conn, config.connect_timeout).await;
            return Err(PostgresError::Operational(format!(
                "requested start_lsn {} exceeds server current WAL flush position {} on slot {slot:?}",
                format_pg_lsn(requested_lsn),
                format_pg_lsn(system.xlogpos),
            )));
        }

        let start_sql = build_start_replication_command(slot, publication, start_lsn);
        let start_deadline = Instant::now() + config.connect_timeout;
        enter_copy_both(&mut repl_conn, &start_sql, start_deadline).await?;

        let codec_ctx = CodecContext::from_parameters(repl_conn.parameters());
        let effective_start_lsn = start_lsn.unwrap_or(preflight.confirmed_flush_lsn);
        let identity = build_verified_identity(slot, preflight, system);
        Ok(Self {
            conn: repl_conn,
            identity,
            type_catalog,
            type_identities,
            codec_ctx,
            effective_start_lsn,
        })
    }

    /// Re-establish a dedicated `replication=database` logical `pgoutput` `CopyBoth` session after
    /// verifying that server `system_identifier`, database, slot, and publication fingerprint match
    /// `expected` without timeline regression, resuming monotonically from `max(start_lsn, confirmed_flush_lsn)`.
    pub async fn connect_logical_verified(
        config: &PostgresConfig,
        slot: &str,
        publication: &str,
        start_lsn: u64,
        expected: &VerifiedReplicationIdentity,
    ) -> Result<Self, PostgresError> {
        Self::connect_logical_verified_outcome(config, slot, publication, start_lsn, expected)
            .await
            .map_err(VerifiedConnectFailure::into_error)
    }

    async fn connect_logical_verified_outcome(
        config: &PostgresConfig,
        slot: &str,
        publication: &str,
        start_lsn: u64,
        expected: &VerifiedReplicationIdentity,
    ) -> Result<Self, VerifiedConnectFailure> {
        ensure_session_capable_pooler(config).map_err(VerifiedConnectFailure::Other)?;
        validate_replication_identifier(slot, "slot").map_err(VerifiedConnectFailure::Other)?;
        validate_replication_identifier(publication, "publication")
            .map_err(VerifiedConnectFailure::Other)?;
        if slot != expected.slot {
            return Err(VerifiedConnectFailure::Other(PostgresError::Operational(
                format!(
                    "PostgreSQL logical replication slot mismatch on resume: requested {slot:?}, expected {:?} (identity_mismatch)",
                    expected.slot
                ),
            )));
        }

        let (preflight, resume_lsn, type_catalog, type_identities) =
            run_verified_connect_preflight(config, slot, publication, start_lsn, expected).await?;

        let mut repl_conn = establish_standalone_connection(config, true)
            .await
            .map_err(VerifiedConnectFailure::Other)?;
        let system = match run_identify_system(&mut repl_conn, config.connect_timeout).await {
            Ok(sys) => sys,
            Err(err) => {
                close_connection_bounded(&mut repl_conn, config.connect_timeout).await;
                return Err(VerifiedConnectFailure::Other(err));
            }
        };
        if let Err(err) = verify_system_database(&system, &preflight.database) {
            close_connection_bounded(&mut repl_conn, config.connect_timeout).await;
            return Err(VerifiedConnectFailure::Other(err));
        }
        if system.system_identifier != expected.system_identifier {
            close_connection_bounded(&mut repl_conn, config.connect_timeout).await;
            return Err(VerifiedConnectFailure::Other(PostgresError::Operational(
                format!(
                    "IDENTIFY_SYSTEM systemid mismatch on resume: got {:?}, expected {:?} (identity_mismatch)",
                    system.system_identifier, expected.system_identifier
                ),
            )));
        }
        if system.timeline < expected.timeline {
            close_connection_bounded(&mut repl_conn, config.connect_timeout).await;
            return Err(VerifiedConnectFailure::Other(PostgresError::Operational(
                format!(
                    "IDENTIFY_SYSTEM timeline regressed on resume: got {}, expected >= {} (identity_mismatch)",
                    system.timeline, expected.timeline
                ),
            )));
        }
        if resume_lsn > system.xlogpos {
            close_connection_bounded(&mut repl_conn, config.connect_timeout).await;
            return Err(VerifiedConnectFailure::Other(PostgresError::Operational(
                format!(
                    "requested resume LSN {} exceeds server current WAL flush position {} on slot {slot:?} (wal_unavailable)",
                    format_pg_lsn(resume_lsn),
                    format_pg_lsn(system.xlogpos),
                ),
            )));
        }

        let start_sql = build_start_replication_command(slot, publication, Some(resume_lsn));
        let start_deadline = Instant::now() + config.connect_timeout;
        enter_copy_both(&mut repl_conn, &start_sql, start_deadline)
            .await
            .map_err(VerifiedConnectFailure::Other)?;

        let codec_ctx = CodecContext::from_parameters(repl_conn.parameters());
        let identity = build_verified_identity(slot, preflight, system);
        Ok(Self {
            conn: repl_conn,
            identity,
            type_catalog,
            type_identities,
            codec_ctx,
            effective_start_lsn: resume_lsn,
        })
    }

    pub(super) const fn effective_start_lsn(&self) -> u64 {
        self.effective_start_lsn
    }

    /// Borrow the verified server, slot, and publication identity captured during session startup.
    pub const fn identity(&self) -> &VerifiedReplicationIdentity {
        &self.identity
    }

    /// Borrow the preloaded session [`TypeCatalog`] populated on the metadata socket before `CopyBoth`.
    pub const fn type_catalog(&self) -> &TypeCatalog {
        &self.type_catalog
    }

    /// Mutably borrow the session [`TypeCatalog`] for streaming `pgoutput` `'Y'` mismatch invalidation.
    pub fn type_catalog_mut(&mut self) -> &mut TypeCatalog {
        &mut self.type_catalog
    }

    /// Borrow the preloaded `(namespace, name)` identity map keyed by custom `pg_type.oid`.
    pub const fn type_identities(&self) -> &HashMap<u32, (String, String)> {
        &self.type_identities
    }

    /// Borrow the session [`CodecContext`] captured from replication backend `ParameterStatus` frames.
    pub const fn codec_context(&self) -> &CodecContext {
        &self.codec_ctx
    }

    /// Return `true` once this replication connection has closed or discarded its physical socket.
    pub const fn is_closed(&self) -> bool {
        self.conn.is_closed()
    }

    /// Lookup a backend `ParameterStatus` value reported on the replication socket.
    pub fn parameter(&self, name: &str) -> Option<&str> {
        self.conn.parameter(name)
    }

    /// Return the number of unread backend bytes preserved in `read_buf` (including post-`'W'` frames).
    pub fn buffered_read_len(&self) -> usize {
        self.conn.buffered_read_len()
    }

    /// Send frontend `CopyDone` and drain backend `CopyDone`, `CommandComplete`, and `ReadyForQuery`
    /// within `deadline`, closing and discarding the socket on completion, error, or timeout.
    pub async fn shutdown(&mut self, deadline: Instant) -> Result<(), PostgresError> {
        if self.conn.is_closed() {
            return Ok(());
        }
        if Instant::now() >= deadline {
            self.discard_socket().await;
            return Err(PostgresError::Operational(
                "PostgreSQL replication shutdown deadline expired before sending CopyDone"
                    .to_string(),
            ));
        }

        self.conn.write_buf.clear();
        frontend::copy_done(&mut self.conn.write_buf);
        let write_res = tokio::time::timeout_at(deadline, async {
            self.conn.stream.write_all(&self.conn.write_buf).await?;
            self.conn.stream.flush().await
        })
        .await;
        self.conn.write_buf.clear();

        match write_res {
            Ok(Ok(())) => {}
            Ok(Err(io_err)) => {
                self.discard_socket().await;
                return Err(PostgresError::Transport(format!(
                    "PostgreSQL replication CopyDone write failed: {io_err}"
                )));
            }
            Err(_) => {
                self.discard_socket().await;
                return Err(PostgresError::Operational(
                    "PostgreSQL replication shutdown timed out while sending CopyDone".to_string(),
                ));
            }
        }

        match self.drain_connection_shutdown(deadline).await {
            Ok(outcome) => {
                for (name, val) in outcome.parameter_updates {
                    self.conn.apply_parameter_status_kv(name, val);
                    self.codec_ctx = CodecContext::from_parameters(self.conn.parameters());
                }
                for (pid, channel, payload) in outcome.notification_updates {
                    self.conn.dispatch_notification(pid, channel, payload);
                }
                self.terminate_at_deadline(deadline).await;
                outcome.tx_status?;
                if let Some(err) = outcome.backend_err {
                    return Err(err);
                }
                if !outcome.saw_copy_done || !outcome.saw_command_complete {
                    return Err(PostgresError::Protocol(format!(
                        "PostgreSQL replication CopyBoth shutdown reached ReadyForQuery with copy_done={} command_complete={}",
                        outcome.saw_copy_done, outcome.saw_command_complete
                    )));
                }
                Ok(())
            }
            Err(err) => {
                let timed_out =
                    matches!(&err, PostgresError::Transport(m) if m.contains("timed out"));
                self.discard_socket().await;
                if timed_out {
                    return Err(PostgresError::Operational(
                        "PostgreSQL replication shutdown timed out awaiting ReadyForQuery"
                            .to_string(),
                    ));
                }
                Err(err)
            }
        }
    }

    async fn drain_connection_shutdown(
        &mut self,
        deadline: Instant,
    ) -> Result<CopyBothShutdownOutcome, PostgresError> {
        drain_copy_both_shutdown(
            &mut self.conn.stream,
            &mut self.conn.read_buf,
            Some(deadline),
            false,
            true,
            false,
            "unexpected backend frame during PostgreSQL replication CopyDone shutdown",
        )
        .await
    }

    async fn terminate_at_deadline(&mut self, deadline: Instant) {
        if self.conn.is_closed() {
            return;
        }
        self.conn.mark_closed();
        self.conn.read_buf.clear();
        self.conn.write_buf.clear();
        let terminate_deadline = if Instant::now() < deadline {
            deadline
        } else {
            Instant::now() + SOCKET_DISCARD_GRACE
        };
        let _ = tokio::time::timeout_at(terminate_deadline, async {
            let _ = self.conn.stream.write_all(&TERMINATE_FRAME).await;
            let _ = self.conn.stream.flush().await;
            let _ = self.conn.stream.shutdown().await;
        })
        .await;
    }

    async fn discard_socket(&mut self) {
        if self.conn.is_closed() {
            return;
        }
        self.conn.mark_closed();
        self.conn.read_buf.clear();
        self.conn.write_buf.clear();
        let _ = tokio::time::timeout(SOCKET_DISCARD_GRACE, self.conn.stream.shutdown()).await;
    }
}

pub(super) struct CopyBothShutdownOutcome {
    pub(super) backend_err: Option<PostgresError>,
    pub(super) tx_status: Result<(), PostgresError>,
    pub(super) saw_copy_done: bool,
    pub(super) saw_command_complete: bool,
    pub(super) parameter_updates: Vec<(String, String)>,
    pub(super) notification_updates: Vec<(i32, String, String)>,
}

pub(super) async fn drain_copy_both_shutdown<R>(
    reader: &mut R,
    read_buf: &mut bytes::BytesMut,
    deadline: Option<Instant>,
    mut saw_copy_done: bool,
    defer_backend_error: bool,
    map_truncated_eof: bool,
    unexpected_msg: &str,
) -> Result<CopyBothShutdownOutcome, PostgresError>
where
    R: tokio::io::AsyncRead + Unpin,
{
    let mut saw_command_complete = false;
    let mut backend_err: Option<PostgresError> = None;
    let mut parameter_updates = Vec::new();
    let mut notification_updates = Vec::new();
    loop {
        let msg =
            match read_replication_message(reader, read_buf, MAX_BACKEND_FRAME_LENGTH, deadline)
                .await
            {
                Ok(msg) => msg,
                Err(error) => {
                    if let Some(err) = backend_err.take() {
                        return Err(err);
                    }
                    return Err(match error {
                        PostgresError::Transport(message)
                            if map_truncated_eof && !read_buf.is_empty() =>
                        {
                            PostgresError::Protocol(format!(
                                "truncated replication backend frame: {message}"
                            ))
                        }
                        other => other,
                    });
                }
            };
        match msg {
            ReplicationBackendMessage::Standard(Message::CopyData(body))
                if !saw_copy_done
                    || matches!(
                        feedback::decode_replication_copy_data(body.data()),
                        Ok(feedback::ReplicationCopyData::PrimaryKeepalive { .. })
                    ) => {}
            ReplicationBackendMessage::Standard(Message::CopyDone) if !saw_copy_done => {
                saw_copy_done = true;
            }
            ReplicationBackendMessage::Standard(Message::RowDescription(_))
            | ReplicationBackendMessage::Standard(Message::DataRow(_))
                if saw_copy_done && !saw_command_complete => {}
            ReplicationBackendMessage::Standard(Message::CommandComplete(_)) if saw_copy_done => {
                saw_command_complete = true;
            }
            ReplicationBackendMessage::Standard(Message::NoticeResponse(_)) => {}
            ReplicationBackendMessage::Standard(Message::ParameterStatus(body)) => {
                let name = body
                    .name()
                    .map_err(|e| {
                        PostgresError::Protocol(format!("invalid ParameterStatus name UTF-8: {e}"))
                    })?
                    .to_owned();
                let val = body
                    .value()
                    .map_err(|e| {
                        PostgresError::Protocol(format!("invalid ParameterStatus value UTF-8: {e}"))
                    })?
                    .to_owned();
                parameter_updates.push((name, val));
            }
            ReplicationBackendMessage::Standard(Message::NotificationResponse(body)) => {
                let channel = body
                    .channel()
                    .map_err(|e| {
                        PostgresError::Protocol(format!(
                            "invalid NotificationResponse channel UTF-8: {e}"
                        ))
                    })?
                    .to_owned();
                let payload = body
                    .message()
                    .map_err(|e| {
                        PostgresError::Protocol(format!(
                            "invalid NotificationResponse payload UTF-8: {e}"
                        ))
                    })?
                    .to_owned();
                notification_updates.push((body.process_id(), channel, payload));
            }
            ReplicationBackendMessage::Standard(Message::ErrorResponse(body)) => {
                let err = parse_error_fields(body.fields())?;
                if !defer_backend_error {
                    return Err(err);
                }
                if backend_err.is_none() {
                    backend_err = Some(err);
                }
            }
            ReplicationBackendMessage::Standard(Message::ReadyForQuery(body)) => {
                let tx_status = TransactionStatus::from_wire_tag(body.status()).map(|_| ());
                return Ok(CopyBothShutdownOutcome {
                    backend_err,
                    tx_status,
                    saw_copy_done,
                    saw_command_complete,
                    parameter_updates,
                    notification_updates,
                });
            }
            _ => {
                return Err(PostgresError::Protocol(unexpected_msg.to_string()));
            }
        }
    }
}

fn parse_lsn_half(part: &str, full: &str) -> Result<u32, PostgresError> {
    if part.is_empty() || part.len() > 8 || !part.bytes().all(|b| b.is_ascii_hexdigit()) {
        return Err(PostgresError::Data(format!(
            "invalid PostgreSQL LSN {full:?}: each half must be 1..=8 hexadecimal digits"
        )));
    }
    u32::from_str_radix(part, 16).map_err(|e| {
        PostgresError::Data(format!(
            "invalid PostgreSQL LSN component {part:?} in {full:?}: {e}"
        ))
    })
}

async fn enter_copy_both(
    repl_conn: &mut PostgresConnection,
    start_sql: &str,
    deadline: Instant,
) -> Result<(), PostgresError> {
    if let Err(err) = repl_conn
        .send_simple_command(start_sql, Some(deadline))
        .await
    {
        discard_raw_connection(repl_conn).await;
        return Err(err);
    }
    repl_conn.set_exchange_state(ExchangeState::CopyActive);

    loop {
        let msg = match read_replication_message(
            &mut repl_conn.stream,
            &mut repl_conn.read_buf,
            MAX_BACKEND_FRAME_LENGTH,
            Some(deadline),
        )
        .await
        {
            Ok(m) => m,
            Err(err) => {
                discard_raw_connection(repl_conn).await;
                return Err(err);
            }
        };

        match msg {
            ReplicationBackendMessage::CopyBothResponse {
                format: 0,
                column_formats,
            } if column_formats.is_empty() => {
                return Ok(());
            }
            ReplicationBackendMessage::CopyBothResponse {
                format,
                column_formats,
            } => {
                discard_raw_connection(repl_conn).await;
                return Err(PostgresError::Protocol(format!(
                    "logical CopyBoth requires format=0 and 0 columns, got format={format} columns={}",
                    column_formats.len()
                )));
            }
            ReplicationBackendMessage::Standard(Message::NoticeResponse(_)) => {}
            ReplicationBackendMessage::Standard(Message::ParameterStatus(body)) => {
                if let Err(err) = repl_conn.handle_parameter_status_frame(&body) {
                    discard_raw_connection(repl_conn).await;
                    return Err(err);
                }
            }
            ReplicationBackendMessage::Standard(Message::NotificationResponse(body)) => {
                if let Err(err) = repl_conn.handle_notification_frame(&body) {
                    discard_raw_connection(repl_conn).await;
                    return Err(err);
                }
            }
            ReplicationBackendMessage::Standard(Message::ErrorResponse(body)) => {
                let err = match parse_error_fields(body.fields()) {
                    Ok(srv_err) => srv_err,
                    Err(proto_err) => {
                        discard_raw_connection(repl_conn).await;
                        return Err(proto_err);
                    }
                };
                drain_after_start_error(repl_conn, deadline).await;
                close_connection_until(repl_conn, deadline).await;
                return Err(err);
            }
            ReplicationBackendMessage::Standard(_) => {
                discard_raw_connection(repl_conn).await;
                return Err(PostgresError::Protocol(
                    "unexpected backend frame while awaiting CopyBothResponse ('W')".to_string(),
                ));
            }
        }
    }
}

async fn drain_after_start_error(repl_conn: &mut PostgresConnection, deadline: Instant) {
    loop {
        match read_replication_message(
            &mut repl_conn.stream,
            &mut repl_conn.read_buf,
            MAX_BACKEND_FRAME_LENGTH,
            Some(deadline),
        )
        .await
        {
            Ok(ReplicationBackendMessage::Standard(Message::ReadyForQuery(body))) => {
                repl_conn.set_exchange_state(ExchangeState::Idle);
                if let Ok(status) = TransactionStatus::from_wire_tag(body.status()) {
                    repl_conn.set_transaction_status_from_wire(status);
                }
                return;
            }
            Ok(ReplicationBackendMessage::Standard(Message::NoticeResponse(_)))
            | Ok(ReplicationBackendMessage::Standard(Message::ErrorResponse(_))) => {}
            Ok(ReplicationBackendMessage::Standard(Message::ParameterStatus(body))) => {
                if repl_conn.handle_parameter_status_frame(&body).is_err() {
                    return;
                }
            }
            Ok(_) | Err(_) => {
                discard_raw_connection(repl_conn).await;
                return;
            }
        }
    }
}

async fn close_connection_bounded(conn: &mut PostgresConnection, timeout: Duration) {
    if conn.is_closed() {
        return;
    }
    if tokio::time::timeout(timeout, conn.close()).await.is_err() {
        discard_raw_connection(conn).await;
    }
}

async fn close_connection_until(conn: &mut PostgresConnection, deadline: Instant) {
    if conn.is_closed() {
        return;
    }
    let effective = if Instant::now() < deadline {
        deadline
    } else {
        Instant::now() + SOCKET_DISCARD_GRACE
    };
    if tokio::time::timeout_at(effective, conn.close())
        .await
        .is_err()
    {
        discard_raw_connection(conn).await;
    }
}

async fn discard_raw_connection(conn: &mut PostgresConnection) {
    if !conn.is_closed() {
        conn.mark_closed();
    }
    conn.read_buf.clear();
    conn.write_buf.clear();
    let _ = tokio::time::timeout(SOCKET_DISCARD_GRACE, conn.stream.shutdown()).await;
}

#[cfg(test)]
mod tests;
