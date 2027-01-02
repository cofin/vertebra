use std::collections::BTreeMap;
use std::sync::Arc;

use bytes::BytesMut;
use postgres_protocol::message::backend::{Message, NotificationResponseBody, ParameterStatusBody};
use postgres_protocol::message::frontend;
use tokio::io::AsyncWriteExt;
use tokio::time::Instant;
use vertebra_db::connection::TransportStream;

use crate::cloud::material::CloudConnector;
use crate::config::PostgresConfig;
use crate::errors::PostgresError;
use crate::protocol::{TERMINATE_FRAME, read_message};
use crate::transaction::TransactionState;

use super::CommandDeadlineGuard;
use super::cancel::{CancelKeyData, CancelSecret, PostgresCancelHandle, StandaloneCancelState};
use super::statements::{self, PoolerCapabilities, PoolerMode, StatementCache};

/// Backend transaction status indicator reported by `ReadyForQuery` (`'Z'`).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum TransactionStatus {
    /// `'I'` — idle (not in a transaction block).
    #[default]
    Idle,
    /// `'T'` — inside an open transaction block.
    InTransaction,
    /// `'E'` — inside a failed transaction block awaiting `ROLLBACK`.
    Failed,
}

impl TransactionStatus {
    /// Parse the 1-byte `ReadyForQuery` transaction indicator (`b'I'`, `b'T'`, `b'E'`).
    pub fn from_wire_tag(tag: u8) -> Result<Self, PostgresError> {
        match tag {
            b'I' => Ok(Self::Idle),
            b'T' => Ok(Self::InTransaction),
            b'E' => Ok(Self::Failed),
            other => Err(PostgresError::Protocol(format!(
                "invalid ReadyForQuery transaction status indicator 0x{other:02x}"
            ))),
        }
    }
}

/// Backend process ID and cancellation secret key delivered by `BackendKeyData` (`'K'`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct BackendKey {
    pub process_id: i32,
    pub secret_key: i32,
}

/// Asynchronous notification delivered via `NotificationResponse` (`'A'`).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct NotificationEvent {
    pub process_id: i32,
    pub channel: String,
    pub payload: String,
}

/// Active protocol exchange state on a [`PostgresConnection`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ExchangeState {
    /// Connection is at a clean `ReadyForQuery` command boundary.
    Idle,
    /// Extended query (`Parse`..`ReadyForQuery`) is currently active.
    InExtendedExchange,
    /// Suspended portal is currently open on the connection.
    PortalActive,
    /// `COPY` (`CopyIn`, `CopyOut`, or `CopyBoth`) is currently active.
    CopyActive,
    /// Single-`Sync` pipeline batch is currently active.
    PipelineActive,
}

/// Async byte stream trait enabling instrumented duplex streams in deterministic wire tests.
pub trait AsyncConnectionIo:
    tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin + Send + std::fmt::Debug
{
}

impl<T> AsyncConnectionIo for T where
    T: tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin + Send + std::fmt::Debug
{
}

/// Underlying session byte stream (`TransportStream` on all production dials, or custom `AsyncConnectionIo` in wire harnesses).
#[derive(Debug)]
pub(crate) enum ConnectionStream {
    Transport(TransportStream),
    Custom(Box<dyn AsyncConnectionIo>),
}

impl ConnectionStream {
    #[cfg(all(unix, feature = "pyo3"))]
    pub(crate) fn raw_fd_if_plain(&self) -> Option<std::os::fd::RawFd> {
        match self {
            Self::Transport(s) => s.raw_fd_if_plain(),
            Self::Custom(_) => None,
        }
    }

    #[cfg(all(unix, feature = "pyo3"))]
    pub(crate) fn try_write_plain(&self, buf: &[u8]) -> Option<std::io::Result<usize>> {
        match self {
            Self::Transport(s) => s.try_write_plain(buf),
            Self::Custom(_) => None,
        }
    }

    #[cfg(all(unix, feature = "pyo3"))]
    pub(crate) fn try_read_buf_plain(&self, buf: &mut BytesMut) -> Option<std::io::Result<usize>> {
        match self {
            Self::Transport(s) => s.try_read_buf_plain(buf),
            Self::Custom(_) => None,
        }
    }
}

impl tokio::io::AsyncRead for ConnectionStream {
    fn poll_read(
        self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
        buf: &mut tokio::io::ReadBuf<'_>,
    ) -> std::task::Poll<std::io::Result<()>> {
        match self.get_mut() {
            Self::Transport(s) => std::pin::Pin::new(s).poll_read(cx, buf),
            Self::Custom(s) => std::pin::Pin::new(s.as_mut()).poll_read(cx, buf),
        }
    }
}

impl tokio::io::AsyncWrite for ConnectionStream {
    fn poll_write(
        self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
        buf: &[u8],
    ) -> std::task::Poll<std::io::Result<usize>> {
        match self.get_mut() {
            Self::Transport(s) => std::pin::Pin::new(s).poll_write(cx, buf),
            Self::Custom(s) => std::pin::Pin::new(s.as_mut()).poll_write(cx, buf),
        }
    }

    fn poll_write_vectored(
        self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
        bufs: &[std::io::IoSlice<'_>],
    ) -> std::task::Poll<std::io::Result<usize>> {
        match self.get_mut() {
            Self::Transport(s) => std::pin::Pin::new(s).poll_write_vectored(cx, bufs),
            Self::Custom(s) => std::pin::Pin::new(s.as_mut()).poll_write_vectored(cx, bufs),
        }
    }

    fn is_write_vectored(&self) -> bool {
        match self {
            Self::Transport(s) => s.is_write_vectored(),
            Self::Custom(s) => s.is_write_vectored(),
        }
    }

    fn poll_flush(
        self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<std::io::Result<()>> {
        match self.get_mut() {
            Self::Transport(s) => std::pin::Pin::new(s).poll_flush(cx),
            Self::Custom(s) => std::pin::Pin::new(s.as_mut()).poll_flush(cx),
        }
    }

    fn poll_shutdown(
        self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<std::io::Result<()>> {
        match self.get_mut() {
            Self::Transport(s) => std::pin::Pin::new(s).poll_shutdown(cx),
            Self::Custom(s) => std::pin::Pin::new(s.as_mut()).poll_shutdown(cx),
        }
    }
}

/// Established, authenticated PostgreSQL wire connection at `ReadyForQuery(Idle)`.
#[derive(Debug)]
pub struct PostgresConnection {
    pub(crate) stream: ConnectionStream,
    pub(crate) read_buf: BytesMut,
    pub(crate) write_buf: BytesMut,
    pub(crate) parameters: BTreeMap<String, String>,
    pub(crate) codec_ctx: Arc<crate::codecs::CodecContext>,
    pub(crate) startup_parameters: BTreeMap<String, String>,
    pub(crate) configured_session_gucs: BTreeMap<String, String>,
    pub(crate) baseline_application_name: String,
    pub(crate) backend_key: Option<BackendKey>,
    pub(crate) cancel_key: Option<CancelKeyData>,
    pub(crate) standalone_cancel: Arc<StandaloneCancelState>,
    pub(crate) transaction_status: TransactionStatus,
    pub(crate) transaction_state: TransactionState,
    pub(crate) generation: u64,
    pub(crate) tls_negotiated: bool,
    pub(crate) tls_server_end_point: Option<Vec<u8>>,
    pub(crate) unnamed_statement_valid: bool,
    pub(crate) type_catalog: crate::types::TypeCatalog,
    pub(crate) exchange_state: ExchangeState,
    pub(crate) statement_descriptions:
        std::collections::HashMap<String, crate::extended::PreparedDescription>,
    pub(crate) pooler_capabilities: PoolerCapabilities,
    pub(crate) statement_cache: StatementCache,
    pub(crate) configured_pooler_mode: PoolerMode,
    pub(crate) configured_statement_cache_size: usize,
    pub(crate) configured_protocol_level_pooler_cache: bool,
    pub(crate) next_savepoint_token: u64,
    pub(crate) next_portal_id: u64,
    pub(crate) open_portals: Vec<String>,
    pub(crate) notifications: Vec<NotificationEvent>,
    pub(crate) active_deadline: Option<Instant>,
    pub(crate) deadline_wire_started: bool,
    pub(crate) deadline_timed_out: bool,
    pub(crate) deadline_write_uncertain: bool,
    pub(crate) defer_deadline_read_close: bool,
    pub(crate) copy_in_owned_tx: bool,
    pub(crate) cockroach_restart_active: bool,
    pub(crate) last_query_clean_oneshot_sql: Option<bool>,
    pub(crate) closed: bool,
}

impl PostgresConnection {
    /// Monotonic connection generation assigned by the parent [`crate::session::SessionHandle`].
    pub const fn generation(&self) -> u64 {
        self.generation
    }

    /// Current backend transaction status reported by the most recent `ReadyForQuery`.
    pub const fn transaction_status(&self) -> TransactionStatus {
        self.transaction_status
    }

    /// Borrow the synchronized [`TransactionState`] (including active savepoint tokens).
    pub const fn transaction_state(&self) -> &TransactionState {
        &self.transaction_state
    }

    /// Optional `(process_id, secret_key)` pair received during startup.
    pub const fn backend_key(&self) -> Option<BackendKey> {
        self.backend_key
    }

    /// Return `true` when the underlying transport negotiated TLS.
    pub const fn is_tls(&self) -> bool {
        self.tls_negotiated
    }

    /// Return `true` when the connected backend advertised CockroachDB `crdb_version` in `ParameterStatus`.
    pub fn is_cockroachdb(&self) -> bool {
        self.parameters.contains_key("crdb_version")
    }

    /// Construct an authenticated [`PostgresConnection`] over a custom async duplex stream (used by protocol wire harnesses).
    pub fn from_stream<S: AsyncConnectionIo + 'static>(
        stream: S,
        config: &PostgresConfig,
        parameters: BTreeMap<String, String>,
        backend_key: Option<BackendKey>,
    ) -> Self {
        let pooler_capabilities = PoolerCapabilities::resolve(
            config.pooler_mode,
            config.statement_cache_size,
            config.protocol_level_pooler_cache,
            &parameters,
        );
        let statement_cache = StatementCache::new(pooler_capabilities.effective_capacity);
        let codec_ctx = Arc::new(crate::codecs::CodecContext::from_parameters(&parameters));
        let startup_parameters = parameters.clone();
        let configured_session_gucs: BTreeMap<String, String> = config
            .session_gucs
            .iter()
            .map(|(k, v)| (k.clone(), v.clone()))
            .collect();
        let cancel_key = backend_key.map(CancelKeyData::from);
        let standalone_cancel = Arc::new(StandaloneCancelState {
            config: config.clone(),
            cloud_connector: Arc::new(CloudConnector::new()),
            key: cancel_key.clone(),
            in_exchange: std::sync::atomic::AtomicBool::new(false),
            cancel_sent: std::sync::atomic::AtomicBool::new(false),
        });
        Self {
            stream: ConnectionStream::Custom(Box::new(stream)),
            read_buf: BytesMut::with_capacity(8192),
            write_buf: BytesMut::with_capacity(1024),
            parameters,
            codec_ctx,
            startup_parameters,
            configured_session_gucs,
            baseline_application_name: config.application_name.clone(),
            backend_key,
            cancel_key,
            standalone_cancel,
            transaction_status: TransactionStatus::Idle,
            transaction_state: TransactionState::new(),
            generation: 1,
            tls_negotiated: false,
            tls_server_end_point: None,
            unnamed_statement_valid: false,
            type_catalog: crate::types::TypeCatalog::new_with_builtins(),
            exchange_state: ExchangeState::Idle,
            statement_descriptions: std::collections::HashMap::new(),
            pooler_capabilities,
            statement_cache,
            configured_pooler_mode: config.pooler_mode,
            configured_statement_cache_size: config.statement_cache_size,
            configured_protocol_level_pooler_cache: config.protocol_level_pooler_cache,
            next_savepoint_token: 0,
            next_portal_id: 0,
            open_portals: Vec::new(),
            notifications: Vec::new(),
            active_deadline: None,
            deadline_wire_started: false,
            deadline_timed_out: false,
            deadline_write_uncertain: false,
            defer_deadline_read_close: false,
            copy_in_owned_tx: false,
            cockroach_restart_active: false,
            last_query_clean_oneshot_sql: None,
            closed: false,
        }
    }

    /// Return the currently active per-command I/O deadline (`None` for untimed operations).
    pub const fn active_deadline(&self) -> Option<Instant> {
        self.active_deadline
    }

    /// Install an RAII-scoped command deadline (`active_deadline`) on this connection.
    pub fn enter_command_deadline(
        &mut self,
        deadline: Option<Instant>,
    ) -> CommandDeadlineGuard<'_> {
        let prev_deadline = self.active_deadline;
        let prev_defer_read_close = self.defer_deadline_read_close;
        self.active_deadline = deadline;
        self.deadline_wire_started = false;
        self.deadline_timed_out = false;
        self.deadline_write_uncertain = false;
        self.defer_deadline_read_close = false;
        CommandDeadlineGuard {
            conn: self,
            prev_deadline,
            prev_defer_read_close,
        }
    }

    pub(crate) fn enter_session_command_deadline(
        &mut self,
        deadline: Option<Instant>,
    ) -> CommandDeadlineGuard<'_> {
        let prev_deadline = self.active_deadline;
        let prev_defer_read_close = self.defer_deadline_read_close;
        self.active_deadline = deadline;
        self.deadline_wire_started = false;
        self.deadline_timed_out = false;
        self.deadline_write_uncertain = false;
        self.defer_deadline_read_close = deadline.is_some();
        CommandDeadlineGuard {
            conn: self,
            prev_deadline,
            prev_defer_read_close,
        }
    }

    pub(crate) async fn write_command_buf(
        &mut self,
        op_label: &str,
        was_unnamed_pre_marked: bool,
    ) -> Result<(), PostgresError> {
        let mut started_now = false;
        let res = crate::query::write_command_buffer(
            &mut self.stream,
            &mut self.write_buf,
            self.active_deadline,
            &mut started_now,
            op_label,
        )
        .await;
        if started_now {
            self.deadline_wire_started = true;
        }
        match res {
            Ok(_) => Ok(()),
            Err(crate::query::CommandIoOutcome::DeadlineExceeded) => {
                self.deadline_timed_out = true;
                if started_now {
                    self.deadline_write_uncertain = true;
                    self.mark_closed();
                } else {
                    if was_unnamed_pre_marked {
                        self.unnamed_statement_valid = false;
                    }
                    self.set_exchange_state(ExchangeState::Idle);
                    self.standalone_cancel
                        .in_exchange
                        .store(false, std::sync::atomic::Ordering::Release);
                }
                Err(PostgresError::Operational(
                    crate::query::COMMAND_IO_DEADLINE_EXCEEDED_MSG.to_string(),
                ))
            }
            Err(crate::query::CommandIoOutcome::Other(err)) => {
                self.mark_closed();
                Err(err)
            }
        }
    }

    pub(crate) async fn read_command_frame(&mut self) -> Result<Message, PostgresError> {
        self.deadline_wire_started = true;
        match crate::query::read_command_message(
            &mut self.stream,
            &mut self.read_buf,
            self.active_deadline,
        )
        .await
        {
            Ok(msg) => Ok(msg),
            Err(crate::query::CommandIoOutcome::DeadlineExceeded) => {
                self.deadline_timed_out = true;
                if !self.defer_deadline_read_close {
                    self.mark_closed();
                }
                Err(PostgresError::Operational(
                    crate::query::COMMAND_IO_DEADLINE_EXCEEDED_MSG.to_string(),
                ))
            }
            Err(crate::query::CommandIoOutcome::Other(err)) => {
                self.mark_closed();
                Err(err)
            }
        }
    }

    /// Read and decode the next raw PostgreSQL backend [`Message`] frame from the dedicated socket.
    ///
    /// Safe to cancel at `deadline == None` inside a `tokio::select!` pump loop because partial
    /// frame bytes remain buffered inside `self.read_buf` until a complete bounded frame arrives.
    pub(crate) async fn read_raw_message(
        &mut self,
        deadline: Option<Instant>,
    ) -> Result<Message, PostgresError> {
        if self.closed {
            return Err(PostgresError::Transport(
                "PostgreSQL connection is closed".to_string(),
            ));
        }
        let res = read_message(&mut self.stream, &mut self.read_buf, deadline).await;
        self.close_on_err(res)
    }

    /// Encode and flush a single simple `Query` (`'Q'`) command frame without consuming backend replies,
    /// allowing a dedicated notification or replication pump to drive response framing directly.
    pub(crate) async fn send_simple_command(
        &mut self,
        sql: &str,
        deadline: Option<Instant>,
    ) -> Result<(), PostgresError> {
        if self.closed {
            return Err(PostgresError::Transport(
                "PostgreSQL connection is closed".to_string(),
            ));
        }
        if sql.as_bytes().contains(&0) {
            return Err(PostgresError::Data(
                "SQL query string cannot contain embedded NUL byte".to_string(),
            ));
        }
        self.unnamed_statement_valid = false;
        self.write_buf.clear();
        if let Err(err) = frontend::query(sql, &mut self.write_buf) {
            self.write_buf.clear();
            return Err(PostgresError::Protocol(format!(
                "failed to encode simple Query frame: {err}"
            )));
        }
        let write_res = match deadline {
            Some(dl) => {
                if Instant::now() >= dl {
                    self.write_buf.clear();
                    self.mark_closed();
                    return Err(PostgresError::Transport(
                        "PostgreSQL simple command write timed out".to_string(),
                    ));
                }
                tokio::time::timeout_at(dl, async {
                    self.stream.write_all(&self.write_buf).await?;
                    self.stream.flush().await
                })
                .await
                .map_err(|_| {
                    PostgresError::Transport(
                        "PostgreSQL simple command write timed out".to_string(),
                    )
                })
                .and_then(|res| {
                    res.map_err(|e| {
                        PostgresError::Transport(format!(
                            "PostgreSQL simple command write failed: {e}"
                        ))
                    })
                })
            }
            None => async {
                self.stream.write_all(&self.write_buf).await?;
                self.stream.flush().await
            }
            .await
            .map_err(|e| {
                PostgresError::Transport(format!("PostgreSQL simple command write failed: {e}"))
            }),
        };
        self.write_buf.clear();
        self.close_on_err(write_res)
    }

    /// Borrow the underlying [`TransportStream`] when backed by TCP, TLS, or Unix transport.
    pub fn stream(&self) -> &TransportStream {
        match &self.stream {
            ConnectionStream::Transport(s) => s,
            ConnectionStream::Custom(_) => {
                panic!("PostgresConnection::stream() called on custom test duplex stream")
            }
        }
    }

    /// Verified peer leaf `tls-server-end-point` digest when available on a TLS connection.
    pub fn tls_server_end_point(&self) -> Option<&[u8]> {
        self.tls_server_end_point.as_deref()
    }

    /// Lookup a session `ParameterStatus` value reported by the backend.
    pub fn parameter(&self, name: &str) -> Option<&str> {
        self.parameters.get(name).map(String::as_str)
    }

    /// Borrow all retained `ParameterStatus` key-value pairs.
    pub const fn parameters(&self) -> &BTreeMap<String, String> {
        &self.parameters
    }

    /// Return a reference-counted handle to the cached session [`crate::codecs::CodecContext`].
    #[inline]
    pub(crate) fn codec_context(&self) -> Arc<crate::codecs::CodecContext> {
        Arc::clone(&self.codec_ctx)
    }

    /// Return `true` once [`PostgresConnection::close`] has completed or the socket is closed.
    pub const fn is_closed(&self) -> bool {
        self.closed
    }

    /// Return `true` when the connection is closed or left in an unrecoverable mid-exchange state.
    pub const fn is_broken(&self) -> bool {
        self.closed || !matches!(self.exchange_state, ExchangeState::Idle)
    }

    /// Mark the connection closed and reset `exchange_state` to `Idle`.
    pub fn mark_closed(&mut self) {
        self.closed = true;
        self.copy_in_owned_tx = false;
        self.exchange_state = ExchangeState::Idle;
        self.standalone_cancel
            .in_exchange
            .store(false, std::sync::atomic::Ordering::Release);
    }

    /// Mark the connection closed on error and propagate the error unchanged.
    #[inline]
    pub(crate) fn close_on_err<T>(
        &mut self,
        result: Result<T, PostgresError>,
    ) -> Result<T, PostgresError> {
        if result.is_err() {
            self.mark_closed();
        }
        result
    }

    /// Return a typed [`PostgresCancelHandle`] targeting this physical connection.
    pub fn postgres_cancel_handle(&self) -> PostgresCancelHandle {
        PostgresCancelHandle::from_standalone(Arc::clone(&self.standalone_cancel))
    }

    /// Return `true` when a standalone [`PostgresCancelHandle`] sent a `CancelRequest` for this connection.
    pub fn has_cancel_sent(&self) -> bool {
        self.standalone_cancel
            .cancel_sent
            .load(std::sync::atomic::Ordering::Acquire)
    }

    /// Override the connection's Rust-private cancellation key with a variable-length Protocol 3.2
    /// secret (`1..=256` bytes) without exposing `process_id` or key bytes to Python.
    pub fn set_variable_cancel_secret(
        &mut self,
        process_id: i32,
        secret: impl Into<Box<[u8]>>,
    ) -> Result<(), PostgresError> {
        let secret_box = secret.into();
        if secret_box.is_empty()
            || secret_box.len() > super::cancel::MAX_VARIABLE_CANCEL_SECRET_BYTES
        {
            return Err(PostgresError::Protocol(format!(
                "variable-length cancellation key must be 1..={} bytes",
                super::cancel::MAX_VARIABLE_CANCEL_SECRET_BYTES
            )));
        }
        let key = CancelKeyData {
            process_id,
            secret: CancelSecret::Variable(secret_box),
        };
        let new_standalone = Arc::new(StandaloneCancelState {
            config: self.standalone_cancel.config.clone(),
            cloud_connector: Arc::clone(&self.standalone_cancel.cloud_connector),
            key: Some(key.clone()),
            in_exchange: std::sync::atomic::AtomicBool::new(
                !matches!(self.exchange_state, ExchangeState::Idle) && !self.closed,
            ),
            cancel_sent: std::sync::atomic::AtomicBool::new(self.has_cancel_sent()),
        });
        self.cancel_key = Some(key);
        self.standalone_cancel = new_standalone;
        Ok(())
    }

    /// Synchronize both `transaction_status` and `transaction_state` from a `ReadyForQuery` status byte.
    pub fn set_transaction_status_from_wire(&mut self, status: TransactionStatus) {
        self.transaction_status = status;
        self.transaction_state.sync_from_wire(status);
        if status == TransactionStatus::Idle {
            self.cockroach_restart_active = false;
        }
    }

    /// Return the resolved [`PoolerCapabilities`] for this session.
    pub const fn pooler_capabilities(&self) -> &PoolerCapabilities {
        &self.pooler_capabilities
    }

    /// Borrow the per-session [`StatementCache`].
    pub const fn statement_cache(&self) -> &StatementCache {
        &self.statement_cache
    }

    /// Allocate the next monotonic numeric savepoint token (`>= 1`).
    pub fn next_savepoint_token(&mut self) -> u64 {
        self.next_savepoint_token = self.next_savepoint_token.saturating_add(1);
        self.next_savepoint_token
    }

    /// Allocate the next unique server portal name (`vtb_p_<id>`).
    pub fn next_portal_name(&mut self) -> String {
        self.next_portal_id = self.next_portal_id.saturating_add(1);
        let name = format!("vtb_p_{}", self.next_portal_id);
        self.open_portals.push(name.clone());
        name
    }

    /// Unregister a closed portal name from `open_portals`.
    pub fn unregister_portal_name(&mut self, portal_name: &str) {
        self.open_portals.retain(|p| p != portal_name);
    }

    /// Return the number of unconsumed backend bytes currently buffered.
    pub fn buffered_read_len(&self) -> usize {
        self.read_buf.len()
    }

    /// Return `true` if a previously prepared unnamed statement (`""`) remains valid on the wire.
    pub const fn is_unnamed_statement_valid(&self) -> bool {
        self.unnamed_statement_valid
    }

    /// Update the local validity state of the unnamed prepared statement (`""`).
    pub fn set_unnamed_statement_valid(&mut self, valid: bool) {
        self.unnamed_statement_valid = valid;
    }

    /// Borrow the session-local [`crate::types::TypeCatalog`].
    pub const fn type_catalog(&self) -> &crate::types::TypeCatalog {
        &self.type_catalog
    }

    /// Mutably borrow the session-local [`crate::types::TypeCatalog`].
    pub fn type_catalog_mut(&mut self) -> &mut crate::types::TypeCatalog {
        &mut self.type_catalog
    }

    /// Return the current protocol [`ExchangeState`].
    pub const fn exchange_state(&self) -> ExchangeState {
        self.exchange_state
    }

    /// Update the protocol [`ExchangeState`] guard.
    pub fn set_exchange_state(&mut self, state: ExchangeState) {
        self.exchange_state = state;
        self.standalone_cancel.in_exchange.store(
            !matches!(state, ExchangeState::Idle) && !self.closed,
            std::sync::atomic::Ordering::Release,
        );
    }

    /// Central hook invoked whenever a `NotificationResponse` frame is observed on the wire.
    pub fn dispatch_notification(&mut self, pid: i32, channel: String, payload: String) {
        self.notifications.push(NotificationEvent {
            process_id: pid,
            channel,
            payload,
        });
    }

    /// Drain all buffered asynchronous `NotificationResponse` events in arrival order.
    pub fn drain_notifications(&mut self) -> Vec<NotificationEvent> {
        std::mem::take(&mut self.notifications)
    }

    /// Handle an asynchronous `ParameterStatus` frame, updating `TypeCatalog` and `PoolerCapabilities` when applicable.
    pub fn handle_parameter_status_frame(
        &mut self,
        body: &ParameterStatusBody,
    ) -> Result<(), PostgresError> {
        let name = self
            .close_on_err(body.name().map_err(|e| {
                PostgresError::Protocol(format!("invalid ParameterStatus name UTF-8: {e}"))
            }))?
            .to_owned();
        let val = self
            .close_on_err(body.value().map_err(|e| {
                PostgresError::Protocol(format!("invalid ParameterStatus value UTF-8: {e}"))
            }))?
            .to_owned();
        self.apply_parameter_status_kv(name, val);
        Ok(())
    }

    pub(crate) fn apply_parameter_status_kv(&mut self, name: String, val: String) {
        if name.eq_ignore_ascii_case("search_path") {
            self.type_catalog.invalidate_extension_names();
            self.statement_descriptions.clear();
            self.statement_cache.invalidate_all();
        }
        let is_codec_key = is_codec_context_parameter(&name);
        let is_pooler_key = statements::is_pooler_banner_parameter(&name);
        self.parameters.insert(name, val);
        if is_codec_key {
            self.codec_ctx = Arc::new(crate::codecs::CodecContext::from_parameters(
                &self.parameters,
            ));
        }
        if is_pooler_key {
            self.pooler_capabilities = PoolerCapabilities::resolve(
                self.configured_pooler_mode,
                self.configured_statement_cache_size,
                self.configured_protocol_level_pooler_cache,
                &self.parameters,
            );
            self.statement_cache
                .set_capacity(self.pooler_capabilities.effective_capacity);
        }
    }

    /// Handle an asynchronous `NotificationResponse` frame.
    pub fn handle_notification_frame(
        &mut self,
        body: &NotificationResponseBody,
    ) -> Result<(), PostgresError> {
        let channel = self
            .close_on_err(body.channel().map_err(|e| {
                PostgresError::Protocol(format!("invalid NotificationResponse channel UTF-8: {e}"))
            }))?
            .to_owned();
        let payload = self
            .close_on_err(body.message().map_err(|e| {
                PostgresError::Protocol(format!("invalid NotificationResponse payload UTF-8: {e}"))
            }))?
            .to_owned();
        self.dispatch_notification(body.process_id(), channel, payload);
        Ok(())
    }

    /// Send a single 5-byte `Terminate` (`'X'`) frame and shut down the socket once.
    pub async fn close(&mut self) -> Result<(), PostgresError> {
        if self.closed {
            return Ok(());
        }
        self.mark_closed();
        let _ = self.stream.write_all(&TERMINATE_FRAME).await;
        let _ = self.stream.flush().await;
        let _ = self.stream.shutdown().await;
        Ok(())
    }
}

#[inline]
fn is_codec_context_parameter(name: &str) -> bool {
    name.eq_ignore_ascii_case("DateStyle")
        || name.eq_ignore_ascii_case("IntervalStyle")
        || name.eq_ignore_ascii_case("TimeZone")
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::RawPostgresOptions;

    fn apply_param_frame(conn: &mut PostgresConnection, name: &str, value: &str) {
        let payload_len = name.len() + 1 + value.len() + 1;
        let frame_len = (4 + payload_len) as i32;
        let mut buf = BytesMut::with_capacity(1 + 4 + payload_len);
        buf.extend_from_slice(b"S");
        buf.extend_from_slice(&frame_len.to_be_bytes());
        buf.extend_from_slice(name.as_bytes());
        buf.extend_from_slice(&[0]);
        buf.extend_from_slice(value.as_bytes());
        buf.extend_from_slice(&[0]);
        let Message::ParameterStatus(body) = Message::parse(&mut buf).unwrap().unwrap() else {
            panic!("expected ParameterStatus frame");
        };
        conn.handle_parameter_status_frame(&body).unwrap();
    }

    #[test]
    fn codec_context_cache_refreshes_only_on_codec_parameter_status() {
        let (client, _server) = tokio::io::duplex(64);
        let config =
            PostgresConfig::validate(RawPostgresOptions::new("127.0.0.1", "alice", "appdb"))
                .unwrap();
        let startup = BTreeMap::from([
            ("DateStyle".to_string(), "ISO, MDY".to_string()),
            ("IntervalStyle".to_string(), "postgres".to_string()),
            ("TimeZone".to_string(), "UTC".to_string()),
        ]);
        let mut conn = PostgresConnection::from_stream(client, &config, startup, None);

        let initial = conn.codec_context();
        assert_eq!(initial.date_style, "ISO, MDY");
        assert_eq!(initial.interval_style, "postgres");
        assert_eq!(initial.time_zone, "UTC");

        for (key, val) in [
            ("application_name", "vertebra-test"),
            ("search_path", "public, app"),
            ("client_encoding", "UTF8"),
            ("server_version", "17.2"),
        ] {
            apply_param_frame(&mut conn, key, val);
            assert!(
                Arc::ptr_eq(&initial, &conn.codec_context()),
                "unrelated ParameterStatus `{key}` must not reallocate cached codec_ctx"
            );
        }

        apply_param_frame(&mut conn, "DateStyle", "Postgres, DMY");
        let after_date = conn.codec_context();
        assert!(!Arc::ptr_eq(&initial, &after_date));
        assert_eq!(after_date.date_style, "Postgres, DMY");
        assert_eq!(after_date.interval_style, "postgres");
        assert_eq!(after_date.time_zone, "UTC");

        apply_param_frame(&mut conn, "IntervalStyle", "iso_8601");
        let after_interval = conn.codec_context();
        assert!(!Arc::ptr_eq(&after_date, &after_interval));
        assert_eq!(after_interval.date_style, "Postgres, DMY");
        assert_eq!(after_interval.interval_style, "iso_8601");
        assert_eq!(after_interval.time_zone, "UTC");

        apply_param_frame(&mut conn, "TimeZone", "America/New_York");
        let after_tz = conn.codec_context();
        assert!(!Arc::ptr_eq(&after_interval, &after_tz));
        assert_eq!(after_tz.date_style, "Postgres, DMY");
        assert_eq!(after_tz.interval_style, "iso_8601");
        assert_eq!(after_tz.time_zone, "America/New_York");

        conn.apply_parameter_status_kv("standard_conforming_strings".to_string(), "on".to_string());
        assert!(Arc::ptr_eq(&after_tz, &conn.codec_context()));
    }
}
