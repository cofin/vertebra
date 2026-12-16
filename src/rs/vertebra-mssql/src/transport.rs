//! TDS 7.4 transport session, `PRELOGIN` / TLS negotiation, `ENVCHANGE` routing redirects,
//! and out-of-band `ATTENTION` (`0x06`) cancellation for `vertebra-mssql`.

use std::fmt::Write as _;
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::task::{Context, Poll};
use std::time::Duration;

use futures_util::TryStreamExt;
use tiberius::error::Error as TiberiusError;
use tiberius::{Client as TiberiusClient, Command, CommandItem, ToSql};
use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};
use tokio::sync::Notify;
use tokio_util::compat::{Compat, TokioAsyncWriteCompatExt};
use vertebra_db::arrow_ffi::ArrowFfiInput;
use vertebra_db::{
    BoxFuture, CancelHandle, Connection, TransportError, TransportStream, install_rustls_provider,
};

use crate::bulk_load::MssqlBatchReader;
use crate::codecs::MssqlQueryResult;
use crate::config::{MssqlClientConfig, MssqlIsolationLevel};
use crate::errors::{MssqlError, MssqlErrorKind};
use crate::params::MssqlParam;

/// Maximum number of TDS `ENVCHANGE` routing redirects followed during connection establishment.
pub const MAX_ROUTING_REDIRECTS: usize = 3;

/// Shared out-of-band cancellation state for an [`MssqlSession`].
#[derive(Debug, Default)]
pub struct MssqlCancelState {
    armed: AtomicBool,
    notify: Notify,
}

impl MssqlCancelState {
    /// Create a new cancellation state.
    pub fn new() -> Self {
        Self {
            armed: AtomicBool::new(false),
            notify: Notify::new(),
        }
    }

    /// Signal cancellation to any in-flight operation on the parent session.
    pub fn trigger(&self) {
        self.armed.store(true, Ordering::SeqCst);
        self.notify.notify_waiters();
    }

    /// Clear any armed cancellation flag and return the previous state.
    pub fn take_armed(&self) -> bool {
        self.armed.swap(false, Ordering::SeqCst)
    }
}

/// [`vertebra_db::CancelHandle`] implementation for [`MssqlSession`].
#[derive(Clone, Debug)]
pub struct MssqlCancelHandle {
    state: Arc<MssqlCancelState>,
}

impl MssqlCancelHandle {
    /// Construct a handle sharing `state`.
    pub fn new(state: Arc<MssqlCancelState>) -> Self {
        Self { state }
    }

    /// Trigger cancellation synchronously without awaiting a future.
    pub fn trigger_now(&self) {
        self.state.trigger();
    }
}

impl CancelHandle for MssqlCancelHandle {
    fn cancel(&self) -> BoxFuture<'_, Result<(), TransportError>> {
        self.state.trigger();
        Box::pin(async { Ok(()) })
    }
}

const TDS_PKT_SQL_BATCH: u8 = 0x01;
const TDS_PKT_RPC_REQUEST: u8 = 0x03;
const TDS_STATUS_EOM: u8 = 0x01;
const TDS_STATUS_RESETCONNECTION: u8 = 0x08;

/// Stream wrapper that ORs the TDS `RESETCONNECTION` (`0x08`) status bit onto packet 0 of the
/// next outgoing `SQLBatch` (`0x01`) or `RPCRequest` (`0x03`) message when armed.
pub struct ResettableTdsStream<S = TransportStream> {
    inner: S,
    reset_next_packet: Arc<AtomicBool>,
    in_packet_remaining: usize,
    awaiting_continuation: bool,
    patch_byte_one: bool,
}

impl<S> ResettableTdsStream<S> {
    /// Wrap `inner` with a shared `reset_next_packet` flag.
    pub fn new(inner: S, reset_next_packet: Arc<AtomicBool>) -> Self {
        Self {
            inner,
            reset_next_packet,
            in_packet_remaining: 0,
            awaiting_continuation: false,
            patch_byte_one: false,
        }
    }

    fn advance_framing(&mut self, buf: &[u8], written_len: usize) {
        let mut offset = 0;
        while offset < written_len {
            if self.in_packet_remaining > 0 {
                let take = self.in_packet_remaining.min(written_len - offset);
                self.in_packet_remaining -= take;
                offset += take;
            } else {
                let avail = &buf[offset..];
                if avail.len() < 4 {
                    self.in_packet_remaining = 0;
                    self.awaiting_continuation = false;
                    break;
                }
                let status = avail[1];
                let raw_len = usize::from(u16::from_be_bytes([avail[2], avail[3]]));
                let pkt_len = if raw_len >= 8 { raw_len } else { avail.len() };
                self.awaiting_continuation = (status & TDS_STATUS_EOM) == 0;
                let consumed_in_pkt = written_len - offset;
                if consumed_in_pkt >= pkt_len {
                    offset += pkt_len;
                    self.in_packet_remaining = 0;
                } else {
                    self.in_packet_remaining = pkt_len - consumed_in_pkt;
                    break;
                }
            }
        }
    }
}

impl<S: AsyncRead + Unpin> AsyncRead for ResettableTdsStream<S> {
    fn poll_read(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<std::io::Result<()>> {
        Pin::new(&mut self.get_mut().inner).poll_read(cx, buf)
    }
}

impl<S: AsyncWrite + Unpin> AsyncWrite for ResettableTdsStream<S> {
    fn poll_write(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<std::io::Result<usize>> {
        let this = self.get_mut();
        if buf.is_empty() {
            return Pin::new(&mut this.inner).poll_write(cx, buf);
        }

        if this.in_packet_remaining > 0 {
            if this.patch_byte_one {
                let mut patched = buf.to_vec();
                patched[0] |= TDS_STATUS_RESETCONNECTION;
                let poll = Pin::new(&mut this.inner).poll_write(cx, &patched);
                if let Poll::Ready(Ok(n)) = &poll
                    && *n > 0
                {
                    this.patch_byte_one = false;
                    this.reset_next_packet.store(false, Ordering::Release);
                    this.advance_framing(&patched, *n);
                }
                return poll;
            }
            let poll = Pin::new(&mut this.inner).poll_write(cx, buf);
            if let Poll::Ready(Ok(n)) = &poll
                && *n > 0
            {
                this.advance_framing(buf, *n);
            }
            return poll;
        }

        let should_patch = !this.awaiting_continuation
            && buf.len() >= 8
            && matches!(buf[0], TDS_PKT_SQL_BATCH | TDS_PKT_RPC_REQUEST)
            && this.reset_next_packet.load(Ordering::Acquire);

        if should_patch {
            let mut patched = buf.to_vec();
            patched[1] |= TDS_STATUS_RESETCONNECTION;
            let poll = Pin::new(&mut this.inner).poll_write(cx, &patched);
            if let Poll::Ready(Ok(n)) = &poll
                && *n > 0
            {
                if *n >= 2 {
                    this.reset_next_packet.store(false, Ordering::Release);
                } else {
                    this.patch_byte_one = true;
                }
                this.advance_framing(&patched, *n);
            }
            poll
        } else {
            let poll = Pin::new(&mut this.inner).poll_write(cx, buf);
            if let Poll::Ready(Ok(n)) = &poll
                && *n > 0
            {
                this.advance_framing(buf, *n);
            }
            poll
        }
    }

    fn poll_flush(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<std::io::Result<()>> {
        Pin::new(&mut self.get_mut().inner).poll_flush(cx)
    }

    fn poll_shutdown(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<std::io::Result<()>> {
        Pin::new(&mut self.get_mut().inner).poll_shutdown(cx)
    }
}

/// Active TDS 7.4 wire session wrapping `tiberius::Client<Compat<ResettableTdsStream<TransportStream>>>`.
pub struct MssqlSession {
    client: TiberiusClient<Compat<ResettableTdsStream<TransportStream>>>,
    cancel_state: Arc<MssqlCancelState>,
    reset_next_packet: Arc<AtomicBool>,
    broken: bool,
    in_transaction: bool,
    routed: bool,
    routed_host: String,
    routed_port: u16,
    query_timeout: Duration,
}

impl MssqlSession {
    /// Connect a new TDS 7.4 session, negotiating `PRELOGIN` encryption (or Cloud SQL `:3307` mTLS),
    /// authenticating via `LOGIN7`, and following up to [`MAX_ROUTING_REDIRECTS`] `ENVCHANGE` routing tokens.
    pub async fn connect(config: &MssqlClientConfig) -> Result<Self, MssqlError> {
        install_rustls_provider();
        let mut target_host = config.host.clone();
        let mut used_browser_cache = false;
        let mut target_port =
            if let Some(proxy_addr) = config.cloudsql.as_ref().and_then(|c| c.proxy_addr) {
                config.port.unwrap_or(proxy_addr.port())
            } else if let Some(explicit_port) = config.port {
                explicit_port
            } else if let Some(ref inst) = config.instance_name {
                let (resolved_port, from_cache) = crate::browser::resolve_instance_port(
                    &config.host,
                    inst,
                    config.browser_port,
                    config.connect_timeout,
                )
                .await?;
                used_browser_cache = from_cache;
                resolved_port
            } else {
                return Err(MssqlError::config(
                    "MSSQL port is required unless instance_name or cloudsql is configured",
                ));
            };

        for hop in 0..=MAX_ROUTING_REDIRECTS {
            let conn_opts = config.to_connect_options(&target_host, target_port)?;
            let stream = match TransportStream::connect(&conn_opts).await {
                Ok(stream) => stream,
                Err(err) => {
                    let mssql_err = MssqlError::from(err);
                    if hop == 0
                        && used_browser_cache
                        && mssql_err.kind == MssqlErrorKind::ConnectionFailure
                        && let Some(ref inst) = config.instance_name
                    {
                        crate::browser::invalidate_cached_port(&config.host, inst);
                        let refreshed_port = crate::browser::query_sql_browser_on_port(
                            &config.host,
                            inst,
                            config.browser_port,
                            config.connect_timeout,
                        )
                        .await?;
                        crate::browser::cache_instance_port(&config.host, inst, refreshed_port);
                        target_port = refreshed_port;
                        used_browser_cache = false;
                        let retry_opts = config.to_connect_options(&target_host, target_port)?;
                        TransportStream::connect(&retry_opts).await?
                    } else {
                        return Err(mssql_err);
                    }
                }
            };
            let pre_encrypted = stream.is_tls();
            let tib_cfg = config.to_tiberius_config(&target_host, target_port, pre_encrypted);
            let reset_next_packet = Arc::new(AtomicBool::new(false));
            let resettable = ResettableTdsStream::new(stream, Arc::clone(&reset_next_packet));

            let connect_res = tokio::time::timeout(
                config.connect_timeout,
                TiberiusClient::connect(tib_cfg, resettable.compat_write()),
            )
            .await;

            match connect_res {
                Ok(Ok(client)) => {
                    return Ok(Self {
                        client,
                        cancel_state: Arc::new(MssqlCancelState::new()),
                        reset_next_packet,
                        broken: false,
                        in_transaction: false,
                        routed: hop > 0,
                        routed_host: target_host,
                        routed_port: target_port,
                        query_timeout: config.query_timeout,
                    });
                }
                Ok(Err(TiberiusError::Routing { host, port })) => {
                    if hop == MAX_ROUTING_REDIRECTS {
                        return Err(MssqlError::new(
                            MssqlErrorKind::ConnectionFailure,
                            format!(
                                "exceeded maximum MSSQL ENVCHANGE routing redirects ({MAX_ROUTING_REDIRECTS}) at {host}:{port}"
                            ),
                            Some("08001"),
                            None,
                            false,
                        ));
                    }
                    target_host = host;
                    target_port = port;
                }
                Ok(Err(err)) => return Err(MssqlError::from(err)),
                Err(_) => {
                    return Err(MssqlError::new(
                        MssqlErrorKind::ConnectionFailure,
                        format!(
                            "MSSQL TDS PRELOGIN/LOGIN7 handshake timed out after {:?}",
                            config.connect_timeout
                        ),
                        Some("08001"),
                        None,
                        true,
                    ));
                }
            }
        }

        Err(MssqlError::new(
            MssqlErrorKind::ConnectionFailure,
            "failed to establish MSSQL session",
            Some("08001"),
            None,
            false,
        ))
    }

    /// Hostname after any `ENVCHANGE` routing redirects.
    pub fn routed_host(&self) -> &str {
        &self.routed_host
    }

    /// TCP port after any `ENVCHANGE` routing redirects.
    pub const fn routed_port(&self) -> u16 {
        self.routed_port
    }

    /// Return `true` when this session has an open transaction.
    pub const fn in_transaction(&self) -> bool {
        self.in_transaction
    }

    /// Return `Some((host, port))` when this session followed a TDS `ENVCHANGE` routing redirect.
    pub fn routing_destination(&self) -> Option<(String, u16)> {
        if self.routed {
            Some((self.routed_host.clone(), self.routed_port))
        } else {
            None
        }
    }

    /// Arm TDS `RESETCONNECTION` (`0x08`) on the next outgoing `SQLBatch` or `RPCRequest` packet.
    pub fn mark_reset_pending(&self) {
        self.reset_next_packet.store(true, Ordering::Release);
    }

    /// Reset session state by clearing tracked transaction state and arming TDS `RESETCONNECTION`
    /// (`0x08`) on the next outgoing `SQLBatch` or `RPCRequest` packet.
    pub async fn reset_session(&mut self) -> Result<(), MssqlError> {
        if self.broken {
            return Err(MssqlError::new(
                MssqlErrorKind::ConnectionFailure,
                "cannot reset broken MSSQL session",
                Some("08001"),
                None,
                true,
            ));
        }
        self.in_transaction = false;
        self.mark_reset_pending();
        Ok(())
    }

    /// Return a cloneable [`MssqlCancelHandle`] for out-of-band `ATTENTION` cancellation.
    pub fn mssql_cancel_handle(&self) -> MssqlCancelHandle {
        MssqlCancelHandle::new(Arc::clone(&self.cancel_state))
    }

    /// Transmit a TDS `0x06` `ATTENTION` packet and drain the server's `DONE_ATTN` response token.
    pub async fn send_attention(&mut self) -> Result<(), MssqlError> {
        self.cancel_state.take_armed();
        match tokio::time::timeout(Duration::from_secs(5), self.client.cancel_query()).await {
            Ok(Ok(())) => Ok(()),
            Ok(Err(err)) => {
                self.broken = true;
                Err(MssqlError::from(err))
            }
            Err(_) => {
                self.broken = true;
                Err(MssqlError::cancelled(
                    "MSSQL TDS ATTENTION acknowledgement timed out after 5s; session marked broken",
                ))
            }
        }
    }

    async fn run_cancellable<T, F>(&mut self, op: F) -> Result<T, MssqlError>
    where
        F: FnOnce(
            &mut TiberiusClient<Compat<ResettableTdsStream<TransportStream>>>,
        ) -> BoxFuture<'_, Result<T, MssqlError>>,
    {
        if self.cancel_state.take_armed() {
            if !matches!(
                tokio::time::timeout(Duration::from_secs(5), self.client.cancel_query()).await,
                Ok(Ok(())),
            ) {
                self.broken = true;
            }
            return Err(MssqlError::cancelled(
                "MSSQL query cancelled via TDS ATTENTION before execution",
            ));
        }

        let timeout = self.query_timeout;
        let cancel_state = Arc::clone(&self.cancel_state);
        let outcome = {
            let fut = op(&mut self.client);
            tokio::select! {
                biased;
                () = cancel_state.notify.notified() => {
                    Err(CancelReason::Attention)
                }
                res = tokio::time::timeout(timeout, fut) => {
                    match res {
                        Ok(inner) => Ok(inner),
                        Err(_) => Err(CancelReason::Timeout(timeout)),
                    }
                }
            }
        };

        match outcome {
            Ok(Ok(val)) => Ok(val),
            Ok(Err(err)) => {
                if matches!(err.kind, MssqlErrorKind::ConnectionFailure) {
                    self.broken = true;
                }
                Err(err)
            }
            Err(reason) => {
                cancel_state.take_armed();
                if !matches!(
                    tokio::time::timeout(Duration::from_secs(5), self.client.cancel_query()).await,
                    Ok(Ok(())),
                ) {
                    self.broken = true;
                }
                match reason {
                    CancelReason::Attention => Err(MssqlError::cancelled(
                        "MSSQL query cancelled via out-of-band TDS ATTENTION packet",
                    )),
                    CancelReason::Timeout(dur) => Err(MssqlError::cancelled(format!(
                        "MSSQL query timed out after {dur:?}; sent TDS ATTENTION packet"
                    ))),
                }
            }
        }
    }

    /// Execute a DML/DDL statement (`INSERT`, `UPDATE`, `DELETE`, `CREATE`, etc.) and return affected row count.
    pub async fn execute_dml(
        &mut self,
        sql: &str,
        params: &[MssqlParam],
    ) -> Result<u64, MssqlError> {
        let sql_owned = sql.to_string();
        let params_owned = params.to_vec();
        self.run_cancellable(|client| {
            Box::pin(async move {
                let refs: Vec<&dyn ToSql> =
                    params_owned.iter().map(MssqlParam::as_to_sql).collect();
                let res = client.execute(sql_owned, &refs).await?;
                Ok(res.rows_affected().iter().sum())
            })
        })
        .await
    }

    /// Execute a query (`SELECT`, DML, DDL, or `OUTPUT`) via `sp_executesql` [`Command`],
    /// preserving all ordered result sets (`extra_sets`) and `DONE` row counts.
    pub async fn execute_query(
        &mut self,
        sql: &str,
        params: &[MssqlParam],
    ) -> Result<MssqlQueryResult, MssqlError> {
        let sql_owned = sql.to_string();
        let params_owned = params.to_vec();
        self.run_cancellable(|client| {
            Box::pin(async move {
                let mut cmd = Command::new("sp_executesql");
                cmd.bind_param("@stmt", sql_owned.as_str());
                if !params_owned.is_empty() {
                    let mut param_defs = String::new();
                    for (idx, param) in params_owned.iter().enumerate() {
                        if idx > 0 {
                            param_defs.push(',');
                        }
                        let _ = write!(param_defs, "@P{} {}", idx + 1, param.tds_type_name());
                    }
                    cmd.bind_param("@params", param_defs);
                    for (idx, param) in params_owned.iter().enumerate() {
                        cmd.bind_param(format!("@P{}", idx + 1), param.as_to_sql().to_sql());
                    }
                }

                let mut stream = cmd.exec(client).await?;
                let mut sets: Vec<MssqlQueryResult> = Vec::new();
                let mut active_row_set: Option<(usize, usize)> = None;
                let mut dml_rows_affected = 0_u64;
                let mut has_dml_count = false;

                while let Some(item) = stream.try_next().await? {
                    match item {
                        CommandItem::Metadata(meta) => {
                            if !meta.columns().is_empty() {
                                if has_dml_count {
                                    sets.push(MssqlQueryResult {
                                        columns: Vec::new(),
                                        rows: Vec::new(),
                                        rows_affected: dml_rows_affected,
                                        extra_sets: Vec::new(),
                                    });
                                    dml_rows_affected = 0;
                                    has_dml_count = false;
                                }
                                sets.push(MssqlQueryResult {
                                    columns: MssqlQueryResult::extract_columns(meta.columns()),
                                    rows: Vec::new(),
                                    rows_affected: 0,
                                    extra_sets: Vec::new(),
                                });
                                active_row_set = Some((meta.result_index(), sets.len() - 1));
                            }
                        }
                        CommandItem::Row(row) => {
                            let row_idx = row.result_index();
                            let target_pos = match active_row_set {
                                Some((active_idx, pos)) if active_idx == row_idx => Some(pos),
                                _ if !row.columns().is_empty() => {
                                    if has_dml_count {
                                        sets.push(MssqlQueryResult {
                                            columns: Vec::new(),
                                            rows: Vec::new(),
                                            rows_affected: dml_rows_affected,
                                            extra_sets: Vec::new(),
                                        });
                                        dml_rows_affected = 0;
                                        has_dml_count = false;
                                    }
                                    sets.push(MssqlQueryResult {
                                        columns: MssqlQueryResult::extract_columns(row.columns()),
                                        rows: Vec::new(),
                                        rows_affected: 0,
                                        extra_sets: Vec::new(),
                                    });
                                    let pos = sets.len() - 1;
                                    active_row_set = Some((row_idx, pos));
                                    Some(pos)
                                }
                                _ => None,
                            };
                            if let Some(pos) = target_pos {
                                sets[pos].rows.push(MssqlQueryResult::decode_row(&row)?);
                                sets[pos].rows_affected = sets[pos].rows.len() as u64;
                            }
                        }
                        CommandItem::RowsAffected(count) => {
                            if active_row_set.is_some() {
                                active_row_set = None;
                            } else {
                                dml_rows_affected = dml_rows_affected.saturating_add(count);
                                has_dml_count = true;
                            }
                        }
                        CommandItem::ReturnStatus(_) | CommandItem::ReturnValue(_) => {}
                    }
                }

                if has_dml_count {
                    sets.push(MssqlQueryResult {
                        columns: Vec::new(),
                        rows: Vec::new(),
                        rows_affected: dml_rows_affected,
                        extra_sets: Vec::new(),
                    });
                }

                let mut iter = sets.into_iter();
                let mut root = iter.next().unwrap_or_default();
                root.extra_sets = iter.collect();
                Ok(root)
            })
        })
        .await
    }

    /// Begin a TDS transaction with an optional [`MssqlIsolationLevel`].
    pub async fn begin_transaction(
        &mut self,
        isolation: Option<MssqlIsolationLevel>,
    ) -> Result<(), MssqlError> {
        self.run_cancellable(|client| {
            Box::pin(async move {
                match isolation {
                    Some(iso) => {
                        client
                            .begin_transaction_with_isolation(iso.to_tiberius())
                            .await?;
                    }
                    None => {
                        client.begin_transaction().await?;
                    }
                }
                Ok(())
            })
        })
        .await?;
        self.in_transaction = true;
        Ok(())
    }

    /// Commit the active TDS transaction.
    pub async fn commit_transaction(&mut self) -> Result<(), MssqlError> {
        self.run_cancellable(|client| {
            Box::pin(async move {
                client.commit_transaction().await?;
                Ok(())
            })
        })
        .await?;
        self.in_transaction = false;
        Ok(())
    }

    /// Roll back the active TDS transaction.
    pub async fn rollback_transaction(&mut self) -> Result<(), MssqlError> {
        self.run_cancellable(|client| {
            Box::pin(async move {
                client.rollback_transaction().await?;
                Ok(())
            })
        })
        .await?;
        self.in_transaction = false;
        Ok(())
    }

    /// Create a named transaction savepoint (`SAVE TRANSACTION <name>`).
    pub async fn save_transaction(&mut self, name: &str) -> Result<(), MssqlError> {
        validate_savepoint_identifier(name)?;
        let stmt = format!("SAVE TRANSACTION [{name}]");
        self.run_cancellable(|client| {
            Box::pin(async move {
                let mut stream = client.simple_query(stmt).await?;
                while stream.try_next().await?.is_some() {}
                Ok(())
            })
        })
        .await
    }

    /// Roll back to a named transaction savepoint (`ROLLBACK TRANSACTION <name>`).
    pub async fn rollback_to_savepoint(&mut self, name: &str) -> Result<(), MssqlError> {
        validate_savepoint_identifier(name)?;
        let stmt = format!("ROLLBACK TRANSACTION [{name}]");
        self.run_cancellable(|client| {
            Box::pin(async move {
                let mut stream = client.simple_query(stmt).await?;
                while stream.try_next().await?.is_some() {}
                Ok(())
            })
        })
        .await
    }

    /// Validate a named transaction savepoint for release (T-SQL releases savepoints on transaction completion).
    pub async fn release_savepoint(&mut self, name: &str) -> Result<(), MssqlError> {
        validate_savepoint_identifier(name)?;
        Ok(())
    }

    /// Stream an [`ArrowFfiInput`] directly into `table` via TDS `0x07` `BulkLoadRequest`
    /// one Arrow `RecordBatch` and row at a time with bounded memory.
    pub async fn bulk_load_stream(
        &mut self,
        table: &str,
        input: ArrowFfiInput,
        columns: Option<&[String]>,
    ) -> Result<u64, MssqlError> {
        if table.trim().is_empty() {
            return Err(MssqlError::programming(
                "bulk load target table name must not be empty",
            ));
        }

        let schema = input.schema();
        let projected_indices: Option<Vec<usize>> = if let Some(cols) = columns {
            let by_name: Option<Vec<usize>> =
                cols.iter().map(|c| schema.index_of(c).ok()).collect();
            if let Some(indices) = by_name {
                Some(indices)
            } else if cols.len() == schema.fields().len() {
                None
            } else {
                return Err(MssqlError::programming(format!(
                    "requested bulk load columns {cols:?} do not match Arrow schema"
                )));
            }
        } else {
            None
        };

        let table_owned = table.to_string();
        let cols_owned: Option<Vec<String>> = columns.map(<[String]>::to_vec);

        self.run_cancellable(|client| {
            Box::pin(async move {
                let col_refs: Vec<&str> = cols_owned
                    .as_deref()
                    .unwrap_or(&[])
                    .iter()
                    .map(String::as_str)
                    .collect();

                let mut req_opt = None;

                match input {
                    ArrowFfiInput::Stream(_) => {
                        let (tx, mut rx) = tokio::sync::mpsc::channel(2);
                        let producer = tokio::task::spawn_blocking(move || {
                            for batch_res in input {
                                if tx.blocking_send(batch_res).is_err() {
                                    break;
                                }
                            }
                        });
                        while let Some(batch_res) = rx.recv().await {
                            let batch = batch_res.map_err(|e| {
                                MssqlError::data(format!("Arrow C stream batch failed: {e}"))
                            })?;
                            if batch.num_rows() == 0 {
                                continue;
                            }
                            let reader =
                                MssqlBatchReader::bind(&batch, projected_indices.as_deref())?;
                            if req_opt.is_none() {
                                req_opt = Some(if cols_owned.is_some() {
                                    client.bulk_insert_columns(&table_owned, &col_refs).await?
                                } else {
                                    client.bulk_insert(&table_owned).await?
                                });
                            }
                            let req = req_opt.as_mut().expect("bulk request initialized");
                            for row_idx in 0..reader.num_rows() {
                                let row = reader.build_row(row_idx)?;
                                req.send(row).await?;
                            }
                        }
                        let _ = producer.await;
                    }
                    other => {
                        for batch_res in other {
                            let batch = batch_res.map_err(|e| {
                                MssqlError::data(format!("Arrow batch failed: {e}"))
                            })?;
                            if batch.num_rows() == 0 {
                                continue;
                            }
                            let reader =
                                MssqlBatchReader::bind(&batch, projected_indices.as_deref())?;
                            if req_opt.is_none() {
                                req_opt = Some(if cols_owned.is_some() {
                                    client.bulk_insert_columns(&table_owned, &col_refs).await?
                                } else {
                                    client.bulk_insert(&table_owned).await?
                                });
                            }
                            let req = req_opt.as_mut().expect("bulk request initialized");
                            for row_idx in 0..reader.num_rows() {
                                let row = reader.build_row(row_idx)?;
                                req.send(row).await?;
                            }
                        }
                    }
                }

                if let Some(req) = req_opt {
                    let res = req.finalize().await?;
                    Ok(res.rows_affected().iter().sum())
                } else {
                    Ok(0)
                }
            })
        })
        .await
    }
}

enum CancelReason {
    Attention,
    Timeout(Duration),
}

fn validate_savepoint_identifier(name: &str) -> Result<(), MssqlError> {
    let trimmed = name.trim();
    if trimmed.is_empty()
        || trimmed.len() > 128
        || !trimmed
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || c == '_')
    {
        return Err(MssqlError::programming(format!(
            "invalid SQL Server savepoint identifier `{name}`"
        )));
    }
    Ok(())
}

impl Connection for MssqlSession {
    fn ping(&mut self) -> BoxFuture<'_, Result<(), TransportError>> {
        Box::pin(async move {
            let mut stream = self.client.simple_query("SELECT 1").await.map_err(|e| {
                self.broken = true;
                TransportError::Io(std::io::Error::other(e.to_string()))
            })?;
            while stream
                .try_next()
                .await
                .map_err(|e| {
                    self.broken = true;
                    TransportError::Io(std::io::Error::other(e.to_string()))
                })?
                .is_some()
            {}
            Ok(())
        })
    }

    fn is_broken(&self) -> bool {
        self.broken
    }

    fn cancel_handle(&self) -> Arc<dyn CancelHandle> {
        Arc::new(self.mssql_cancel_handle())
    }

    fn close(self) -> BoxFuture<'static, Result<(), TransportError>> {
        Box::pin(async move {
            match tokio::time::timeout(Duration::from_secs(5), self.client.close()).await {
                Ok(Ok(())) => Ok(()),
                Ok(Err(e)) => Err(TransportError::Io(std::io::Error::other(e.to_string()))),
                Err(_) => Ok(()),
            }
        })
    }
}

#[allow(dead_code, reason = "compile-time Future + Send assertion")]
fn _assert_session_future_send<F: Future + Send>(_: F) {}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::io::AsyncWriteExt;

    #[derive(Default)]
    struct CaptureWriteStream {
        written: Vec<u8>,
        max_chunk: Option<usize>,
    }

    impl AsyncRead for CaptureWriteStream {
        fn poll_read(
            self: Pin<&mut Self>,
            _cx: &mut Context<'_>,
            _buf: &mut ReadBuf<'_>,
        ) -> Poll<std::io::Result<()>> {
            Poll::Ready(Ok(()))
        }
    }

    impl AsyncWrite for CaptureWriteStream {
        fn poll_write(
            self: Pin<&mut Self>,
            _cx: &mut Context<'_>,
            buf: &[u8],
        ) -> Poll<std::io::Result<usize>> {
            let this = self.get_mut();
            let take = this
                .max_chunk
                .map_or(buf.len(), |limit| limit.min(buf.len()));
            this.written.extend_from_slice(&buf[..take]);
            Poll::Ready(Ok(take))
        }

        fn poll_flush(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<std::io::Result<()>> {
            Poll::Ready(Ok(()))
        }

        fn poll_shutdown(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<std::io::Result<()>> {
            Poll::Ready(Ok(()))
        }
    }

    fn tds_packet(pkt_type: u8, status: u8, payload: &[u8]) -> Vec<u8> {
        let total_len = u16::try_from(8 + payload.len()).expect("packet fits in u16");
        let mut out = Vec::with_capacity(usize::from(total_len));
        out.push(pkt_type);
        out.push(status);
        out.extend_from_slice(&total_len.to_be_bytes());
        out.extend_from_slice(&[0x00, 0x00, 0x01, 0x00]);
        out.extend_from_slice(payload);
        out
    }

    #[tokio::test]
    async fn resettable_tds_stream_sets_resetconnection_once_for_sqlbatch_and_rpc() {
        let flag = Arc::new(AtomicBool::new(true));
        let mut stream = ResettableTdsStream::new(CaptureWriteStream::default(), Arc::clone(&flag));

        let prelogin = tds_packet(0x12, TDS_STATUS_EOM, &[1, 2]);
        let login7 = tds_packet(0x10, TDS_STATUS_EOM, &[3, 4]);
        stream.write_all(&prelogin).await.unwrap();
        stream.write_all(&login7).await.unwrap();
        assert!(flag.load(Ordering::Acquire));

        let sql_part0 = tds_packet(TDS_PKT_SQL_BATCH, 0x00, &[0xAA, 0xBB]);
        let sql_part1 = tds_packet(TDS_PKT_SQL_BATCH, TDS_STATUS_EOM, &[0xCC, 0xDD]);
        stream.write_all(&sql_part0).await.unwrap();
        stream.write_all(&sql_part1).await.unwrap();
        assert!(!flag.load(Ordering::Acquire));

        let next_rpc = tds_packet(TDS_PKT_RPC_REQUEST, TDS_STATUS_EOM, &[0xEE]);
        stream.write_all(&next_rpc).await.unwrap();

        flag.store(true, Ordering::Release);
        let armed_rpc = tds_packet(TDS_PKT_RPC_REQUEST, TDS_STATUS_EOM, &[0xFF]);
        stream.write_all(&armed_rpc).await.unwrap();
        assert!(!flag.load(Ordering::Acquire));

        let wire = &stream.inner.written;
        let off_prelogin = 0;
        let off_login7 = prelogin.len();
        let off_sql0 = off_login7 + login7.len();
        let off_sql1 = off_sql0 + sql_part0.len();
        let off_next_rpc = off_sql1 + sql_part1.len();
        let off_armed_rpc = off_next_rpc + next_rpc.len();

        assert_eq!(wire[off_prelogin + 1] & TDS_STATUS_RESETCONNECTION, 0);
        assert_eq!(wire[off_login7 + 1] & TDS_STATUS_RESETCONNECTION, 0);
        assert_eq!(wire[off_sql0 + 1], TDS_STATUS_RESETCONNECTION);
        assert_eq!(wire[off_sql1 + 1] & TDS_STATUS_RESETCONNECTION, 0);
        assert_eq!(wire[off_next_rpc + 1] & TDS_STATUS_RESETCONNECTION, 0);
        assert_eq!(
            wire[off_armed_rpc + 1],
            TDS_STATUS_EOM | TDS_STATUS_RESETCONNECTION
        );
    }

    #[tokio::test]
    async fn resettable_tds_stream_handles_single_byte_partial_write_and_continuation() {
        let flag = Arc::new(AtomicBool::new(true));
        let inner = CaptureWriteStream {
            written: Vec::new(),
            max_chunk: Some(1),
        };
        let mut stream = ResettableTdsStream::new(inner, Arc::clone(&flag));

        let sql_part0 = tds_packet(TDS_PKT_SQL_BATCH, 0x00, &[0x11, 0x22]);
        let sql_part1 = tds_packet(TDS_PKT_SQL_BATCH, TDS_STATUS_EOM, &[0x33]);
        stream.write_all(&sql_part0).await.unwrap();
        flag.store(true, Ordering::Release);
        stream.write_all(&sql_part1).await.unwrap();

        let wire = &stream.inner.written;
        assert_eq!(
            wire[1] & TDS_STATUS_RESETCONNECTION,
            TDS_STATUS_RESETCONNECTION
        );
        assert_eq!(wire[sql_part0.len() + 1] & TDS_STATUS_RESETCONNECTION, 0);
        assert!(flag.load(Ordering::Acquire));
    }
}
