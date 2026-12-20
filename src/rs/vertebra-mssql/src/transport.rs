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
use tiberius::{Client as TiberiusClient, Command, CommandItem, QueryItem, ToSql};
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
use crate::params::{MssqlParam, inline_null_params};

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

    pub(crate) fn disarm(&self) {
        self.state.take_armed();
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
/// next outgoing `SQLBatch` (`0x01`) or `RPCRequest` (`0x03`) message when armed and framing is
/// enabled.
pub struct ResettableTdsStream<S = TransportStream> {
    inner: S,
    reset_next_packet: Arc<AtomicBool>,
    framing_enabled: Arc<AtomicBool>,
    reset_framing_pending: Arc<AtomicBool>,
    in_packet_remaining: usize,
    awaiting_continuation: bool,
    patch_byte_one: bool,
}

impl<S> ResettableTdsStream<S> {
    /// Wrap `inner` with a shared `reset_next_packet` flag and active TDS packet framing.
    pub fn new(inner: S, reset_next_packet: Arc<AtomicBool>) -> Self {
        Self::with_framing(
            inner,
            reset_next_packet,
            Arc::new(AtomicBool::new(true)),
            Arc::new(AtomicBool::new(false)),
        )
    }

    /// Wrap `inner` with shared control flags governing TDS header patching and framing resets.
    pub fn with_framing(
        inner: S,
        reset_next_packet: Arc<AtomicBool>,
        framing_enabled: Arc<AtomicBool>,
        reset_framing_pending: Arc<AtomicBool>,
    ) -> Self {
        Self {
            inner,
            reset_next_packet,
            framing_enabled,
            reset_framing_pending,
            in_packet_remaining: 0,
            awaiting_continuation: false,
            patch_byte_one: false,
        }
    }

    /// Return `true` when TDS packet framing and `RESETCONNECTION` header patching are active.
    pub fn is_framing_enabled(&self) -> bool {
        self.framing_enabled.load(Ordering::Acquire)
    }

    /// Clear accumulated TDS packet framing state so the next write starts at a packet boundary.
    pub fn reset_framing(&mut self) {
        self.in_packet_remaining = 0;
        self.awaiting_continuation = false;
        self.patch_byte_one = false;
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
        if this.reset_framing_pending.swap(false, Ordering::AcqRel) {
            this.reset_framing();
        }
        if !this.framing_enabled.load(Ordering::Acquire) || buf.is_empty() {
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
    tds_header_patching_enabled: bool,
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
            let tiberius_owns_tls = config.encryption.tiberius_owns_tls(pre_encrypted);
            let tib_cfg = config.to_tiberius_config(&target_host, target_port, pre_encrypted);
            let reset_next_packet = Arc::new(AtomicBool::new(false));
            let framing_enabled = Arc::new(AtomicBool::new(false));
            let reset_framing_pending = Arc::new(AtomicBool::new(false));
            let resettable = ResettableTdsStream::with_framing(
                stream,
                Arc::clone(&reset_next_packet),
                Arc::clone(&framing_enabled),
                Arc::clone(&reset_framing_pending),
            );

            let connect_res = tokio::time::timeout(
                config.connect_timeout,
                TiberiusClient::connect(tib_cfg, resettable.compat_write()),
            )
            .await;

            match connect_res {
                Ok(Ok(client)) => {
                    if !tiberius_owns_tls {
                        reset_framing_pending.store(true, Ordering::Release);
                        framing_enabled.store(true, Ordering::Release);
                    }
                    return Ok(Self {
                        client,
                        cancel_state: Arc::new(MssqlCancelState::new()),
                        reset_next_packet,
                        tds_header_patching_enabled: !tiberius_owns_tls,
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

    /// Return `true` when session resets arm the TDS `RESETCONNECTION` (`0x08`) packet header
    /// bit via [`ResettableTdsStream`] rather than executing `EXEC sp_reset_connection`.
    pub const fn uses_tds_header_reset(&self) -> bool {
        self.tds_header_patching_enabled
    }

    /// Arm TDS `RESETCONNECTION` (`0x08`) on the next outgoing `SQLBatch` or `RPCRequest` packet
    /// when header patching is enabled.
    pub fn mark_reset_pending(&self) {
        if self.tds_header_patching_enabled {
            self.reset_next_packet.store(true, Ordering::Release);
        }
    }

    /// Reset session state by clearing tracked transaction state and either arming TDS
    /// `RESETCONNECTION` (`0x08`) on the next outgoing `SQLBatch` or `RPCRequest` packet or
    /// executing `EXEC sp_reset_connection` when `tiberius` owns TLS above
    /// [`ResettableTdsStream`].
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
        if self.tds_header_patching_enabled {
            self.mark_reset_pending();
            return Ok(());
        }
        let res = self
            .run_cancellable(|client| {
                Box::pin(async move {
                    let mut stream = client.simple_query("EXEC sp_reset_connection").await?;
                    while stream.try_next().await?.is_some() {}
                    Ok(())
                })
            })
            .await;
        if res.is_err() {
            self.broken = true;
        }
        res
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
        // Pin and enable before checking the flag so notify_waiters cannot fall between them.
        let notified = self.cancel_state.notify.notified();
        tokio::pin!(notified);
        notified.as_mut().enable();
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
        let outcome = {
            let fut = op(&mut self.client);
            tokio::select! {
                biased;
                () = &mut notified => {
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
                self.cancel_state.take_armed();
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
        let (sql_owned, params_owned) = inline_null_params(sql, params);
        if params_owned.is_empty() && is_batch_scoped_sql(&sql_owned) {
            self.run_cancellable(|client| {
                Box::pin(async move {
                    let mut stream = client.simple_query(sql_owned).await?;
                    while stream.try_next().await?.is_some() {}
                    Ok(())
                })
            })
            .await?;
            return Ok(0);
        }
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
    ///
    /// Unparameterized session- or transaction-scoped statements (`BEGIN TRANSACTION`, `COMMIT`,
    /// `ROLLBACK`, `SAVE TRANSACTION`, `USE`, `SET TRANSACTION`, `SET IMPLICIT_TRANSACTIONS`,
    /// `CREATE/ALTER/DROP DATABASE`) run via a top-level TDS SQL batch (`simple_query`) so SQL
    /// Server does not reject transaction-count transitions with Error 266 or revert session state
    /// when `sp_executesql` exits.
    pub async fn execute_query(
        &mut self,
        sql: &str,
        params: &[MssqlParam],
    ) -> Result<MssqlQueryResult, MssqlError> {
        let (sql_owned, params_owned) = inline_null_params(sql, params);
        if params_owned.is_empty() && is_batch_scoped_sql(&sql_owned) {
            return self
                .run_cancellable(|client| {
                    Box::pin(async move {
                        let mut stream = client.simple_query(sql_owned).await?;
                        let mut sets: Vec<MssqlQueryResult> = Vec::new();
                        let mut active_row_set: Option<(usize, usize)> = None;
                        while let Some(item) = stream.try_next().await? {
                            match item {
                                QueryItem::Metadata(meta) => {
                                    if !meta.columns().is_empty() {
                                        sets.push(MssqlQueryResult {
                                            columns: MssqlQueryResult::extract_columns(
                                                meta.columns(),
                                            ),
                                            rows: Vec::new(),
                                            rows_affected: 0,
                                            extra_sets: Vec::new(),
                                        });
                                        active_row_set =
                                            Some((meta.result_index(), sets.len() - 1));
                                    }
                                }
                                QueryItem::Row(row) => {
                                    let row_idx = row.result_index();
                                    let target_pos = match active_row_set {
                                        Some((active_idx, pos)) if active_idx == row_idx => {
                                            Some(pos)
                                        }
                                        _ if !row.columns().is_empty() => {
                                            sets.push(MssqlQueryResult {
                                                columns: MssqlQueryResult::extract_columns(
                                                    row.columns(),
                                                ),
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
                            }
                        }
                        let mut iter = sets.into_iter();
                        let mut root = iter.next().unwrap_or_default();
                        root.extra_sets = iter.collect();
                        Ok(root)
                    })
                })
                .await;
        }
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

pub(crate) fn validate_savepoint_identifier(name: &str) -> Result<(), MssqlError> {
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

fn strip_leading_sql_trivia(mut sql: &str) -> &str {
    loop {
        let trimmed = sql.trim_start();
        if let Some(rest) = trimmed.strip_prefix("--") {
            match rest.find('\n') {
                Some(nl) => sql = &rest[nl + 1..],
                None => return "",
            }
            continue;
        }
        if let Some(rest) = trimmed.strip_prefix("/*") {
            let bytes = rest.as_bytes();
            let mut depth = 1usize;
            let mut idx = 0usize;
            while idx + 1 < bytes.len() && depth > 0 {
                if bytes[idx] == b'/' && bytes[idx + 1] == b'*' {
                    depth += 1;
                    idx += 2;
                } else if bytes[idx] == b'*' && bytes[idx + 1] == b'/' {
                    depth -= 1;
                    idx += 2;
                } else {
                    idx += 1;
                }
            }
            if depth == 0 {
                sql = &rest[idx..];
                continue;
            }
            return "";
        }
        return trimmed;
    }
}

fn leading_sql_words(sql: &str) -> [Option<&str>; 4] {
    let mut words = [None, None, None, None];
    let mut rest = strip_leading_sql_trivia(sql);
    for slot in &mut words {
        rest = strip_leading_sql_trivia(rest);
        if rest.is_empty() {
            break;
        }
        let end = rest
            .find(|c: char| !(c.is_ascii_alphanumeric() || c == '_'))
            .unwrap_or(rest.len());
        if end == 0 {
            break;
        }
        *slot = Some(&rest[..end]);
        rest = &rest[end..];
    }
    words
}

fn skip_sql_comment(bytes: &[u8], idx: usize) -> Option<usize> {
    if bytes.get(idx) == Some(&b'-') && bytes.get(idx + 1) == Some(&b'-') {
        let mut cur = idx + 2;
        while cur < bytes.len() && bytes[cur] != b'\n' {
            cur += 1;
        }
        return Some(cur.saturating_add(1).min(bytes.len()));
    }
    if bytes.get(idx) == Some(&b'/') && bytes.get(idx + 1) == Some(&b'*') {
        let mut cur = idx + 2;
        let mut depth = 1usize;
        while cur + 1 < bytes.len() && depth > 0 {
            if bytes[cur] == b'/' && bytes[cur + 1] == b'*' {
                depth += 1;
                cur += 2;
            } else if bytes[cur] == b'*' && bytes[cur + 1] == b'/' {
                depth -= 1;
                cur += 2;
            } else {
                cur += 1;
            }
        }
        return Some(if depth == 0 { cur } else { bytes.len() });
    }
    None
}

fn skip_sql_quoted(bytes: &[u8], idx: usize, close: u8) -> usize {
    let mut cur = idx + 1;
    while cur < bytes.len() {
        if bytes[cur] == close {
            if bytes.get(cur + 1) == Some(&close) {
                cur += 2;
                continue;
            }
            return cur + 1;
        }
        cur += 1;
    }
    bytes.len()
}

fn is_single_statement(sql: &str) -> bool {
    let bytes = sql.as_bytes();
    let mut idx = 0usize;
    let mut saw_semicolon = false;
    while idx < bytes.len() {
        let b = bytes[idx];
        if b.is_ascii_whitespace() {
            idx += 1;
            continue;
        }
        if b >= 0x80 {
            let ch = sql[idx..].chars().next().unwrap_or('\0');
            if ch.is_whitespace() {
                idx += ch.len_utf8();
                continue;
            }
            if saw_semicolon {
                return false;
            }
            idx += ch.len_utf8();
            continue;
        }
        if let Some(next) = skip_sql_comment(bytes, idx) {
            idx = next;
            continue;
        }
        if b == b';' {
            saw_semicolon = true;
            idx += 1;
            continue;
        }
        if saw_semicolon {
            return false;
        }
        if b == b'\'' {
            idx = skip_sql_quoted(bytes, idx, b'\'');
        } else if b == b'"' {
            idx = skip_sql_quoted(bytes, idx, b'"');
        } else if b == b'[' {
            idx = skip_sql_quoted(bytes, idx, b']');
        } else {
            idx += 1;
        }
    }
    true
}

fn is_tsql_word_byte(b: u8) -> bool {
    b.is_ascii_alphanumeric() || matches!(b, b'_' | b'@' | b'#' | b'$')
}

fn contains_if_tx_control(sql: &str) -> bool {
    let bytes = sql.as_bytes();
    let mut idx = 0usize;
    let mut prev_word: Option<&str> = None;
    while idx < bytes.len() {
        let b = bytes[idx];
        if b.is_ascii_whitespace() {
            idx += 1;
            continue;
        }
        if let Some(next) = skip_sql_comment(bytes, idx) {
            idx = next;
            continue;
        }
        if b == b'\'' {
            idx = skip_sql_quoted(bytes, idx, b'\'');
            prev_word = None;
            continue;
        }
        if b == b'"' {
            idx = skip_sql_quoted(bytes, idx, b'"');
            prev_word = None;
            continue;
        }
        if b == b'[' {
            idx = skip_sql_quoted(bytes, idx, b']');
            prev_word = None;
            continue;
        }
        if is_tsql_word_byte(b) {
            let start = idx;
            idx += 1;
            while idx < bytes.len() && is_tsql_word_byte(bytes[idx]) {
                idx += 1;
            }
            let word = &sql[start..idx];
            if word.eq_ignore_ascii_case("ROLLBACK") || word.eq_ignore_ascii_case("COMMIT") {
                return true;
            }
            if prev_word.is_some_and(|p| p.eq_ignore_ascii_case("BEGIN"))
                && (word.eq_ignore_ascii_case("TRAN")
                    || word.eq_ignore_ascii_case("TRANSACTION")
                    || word.eq_ignore_ascii_case("DISTRIBUTED"))
            {
                return true;
            }
            prev_word = Some(word);
            continue;
        }
        prev_word = None;
        if b >= 0x80 {
            let ch = sql[idx..].chars().next().unwrap_or('\0');
            idx += ch.len_utf8();
        } else {
            idx += 1;
        }
    }
    false
}

fn is_standalone_set_directive(sql: &str, w2: &str, w3: Option<&str>, w4: Option<&str>) -> bool {
    if !is_single_statement(sql) {
        return false;
    }
    if w2.eq_ignore_ascii_case("TRANSACTION") {
        return w3.is_some_and(|w| w.eq_ignore_ascii_case("ISOLATION"))
            && w4.is_some_and(|w| w.eq_ignore_ascii_case("LEVEL"));
    }
    w2.eq_ignore_ascii_case("IMPLICIT_TRANSACTIONS")
        || w2.eq_ignore_ascii_case("IDENTITY_INSERT")
        || w2.eq_ignore_ascii_case("NOCOUNT")
        || w2.eq_ignore_ascii_case("XACT_ABORT")
        || w2.eq_ignore_ascii_case("QUOTED_IDENTIFIER")
        || w2.eq_ignore_ascii_case("ANSI_NULLS")
        || w2.eq_ignore_ascii_case("DATEFORMAT")
}

fn is_batch_scoped_sql(sql: &str) -> bool {
    let [first, second, third, fourth] = leading_sql_words(sql);
    let Some(w1) = first else {
        return false;
    };
    if w1.eq_ignore_ascii_case("COMMIT")
        || w1.eq_ignore_ascii_case("ROLLBACK")
        || w1.eq_ignore_ascii_case("USE")
    {
        return true;
    }
    if w1.eq_ignore_ascii_case("IF") {
        return contains_if_tx_control(sql);
    }
    let Some(w2) = second else {
        return false;
    };
    if w1.eq_ignore_ascii_case("BEGIN")
        && (w2.eq_ignore_ascii_case("TRAN")
            || w2.eq_ignore_ascii_case("TRANSACTION")
            || w2.eq_ignore_ascii_case("DISTRIBUTED"))
    {
        return true;
    }
    if w1.eq_ignore_ascii_case("SAVE")
        && (w2.eq_ignore_ascii_case("TRAN") || w2.eq_ignore_ascii_case("TRANSACTION"))
    {
        return true;
    }
    if w1.eq_ignore_ascii_case("SET") {
        return is_standalone_set_directive(sql, w2, third, fourth);
    }
    (w1.eq_ignore_ascii_case("CREATE")
        || w1.eq_ignore_ascii_case("ALTER")
        || w1.eq_ignore_ascii_case("DROP"))
        && w2.eq_ignore_ascii_case("DATABASE")
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::io::AsyncWriteExt;

    #[test]
    fn batch_scoped_sql_matches_tsql_control_statements() {
        assert!(is_batch_scoped_sql("BEGIN TRANSACTION;"));
        assert!(is_batch_scoped_sql("  -- lead\n/* c */ begin tran"));
        assert!(is_batch_scoped_sql("COMMIT;"));
        assert!(is_batch_scoped_sql("ROLLBACK TRANSACTION;"));
        assert!(is_batch_scoped_sql(
            "IF @@TRANCOUNT > 0 ROLLBACK TRANSACTION;"
        ));
        assert!(is_batch_scoped_sql("SAVE TRANSACTION sp1;"));
        assert!(is_batch_scoped_sql("USE [master];"));
        assert!(is_batch_scoped_sql(
            "SET TRANSACTION ISOLATION LEVEL SERIALIZABLE"
        ));
        assert!(is_batch_scoped_sql("ALTER DATABASE [app] SET SINGLE_USER"));
        assert!(!is_batch_scoped_sql("SELECT 1"));
        assert!(!is_batch_scoped_sql(
            "BEGIN TRY SELECT 1; END TRY BEGIN CATCH END CATCH;"
        ));
        assert!(!is_batch_scoped_sql("DELETE FROM items"));
    }

    #[test]
    fn batch_scoped_sql_identity_insert_matches_only_standalone() {
        assert!(is_batch_scoped_sql("SET IDENTITY_INSERT [dbo].[items] ON"));
        assert!(is_batch_scoped_sql(
            "SET IDENTITY_INSERT [dbo].[items] OFF; -- trailing comment\n/* block */"
        ));
        assert!(!is_batch_scoped_sql(
            "SET IDENTITY_INSERT [mssql_item] ON; INSERT INTO [mssql_item] ([id]) VALUES (1); SET IDENTITY_INSERT [mssql_item] OFF;"
        ));
        assert!(!is_batch_scoped_sql(
            "SET IDENTITY_INSERT [mssql_item] ON; BEGIN TRY INSERT INTO [mssql_item] ([id]) VALUES (1); SET IDENTITY_INSERT [mssql_item] OFF; END TRY BEGIN CATCH SET IDENTITY_INSERT [mssql_item] OFF; THROW; END CATCH;"
        ));
    }

    #[test]
    fn batch_scoped_sql_if_ignores_literals_identifiers_and_comments() {
        assert!(is_batch_scoped_sql(
            "IF @@TRANCOUNT > 0 ROLLBACK TRANSACTION;"
        ));
        assert!(is_batch_scoped_sql("IF @x = 1 COMMIT;"));
        assert!(is_batch_scoped_sql("IF @x = 1 BEGIN /* nested */ TRAN END"));
        assert!(is_batch_scoped_sql(
            "IF @x = 1 SELECT '/* not a comment'; ROLLBACK"
        ));
        assert!(is_batch_scoped_sql(
            "IF @x = 1 SET @s = 'ok' /* ' */ ; COMMIT"
        ));
        assert!(!is_batch_scoped_sql(
            "IF EXISTS (SELECT 1 FROM audit WHERE action = 'commit') DELETE FROM audit;"
        ));
        assert!(!is_batch_scoped_sql(
            "IF EXISTS (SELECT 1 FROM audit WHERE note = 'it''s rollback') UPDATE audit SET x = 1;"
        ));
        assert!(!is_batch_scoped_sql(
            "IF @x = 1 SELECT [commit], \"rollback\", [begin tran] FROM t -- begin tran\n/* /* commit */ rollback */"
        ));
        assert!(!is_batch_scoped_sql(
            "IF @x = 1 SELECT * FROM t WHERE @commit = 1 AND status = 'READ COMMITTED'"
        ));
        assert!(!is_batch_scoped_sql("IF @x = 1 BEGIN SELECT 1; END"));
    }

    #[test]
    fn batch_scoped_sql_matches_standalone_session_set_directives() {
        for stmt in [
            "SET TRANSACTION ISOLATION LEVEL SERIALIZABLE",
            "SET TRANSACTION ISOLATION LEVEL READ COMMITTED;",
            "SET IMPLICIT_TRANSACTIONS ON",
            "SET NOCOUNT ON",
            "SET NOCOUNT OFF; -- comment",
            "SET XACT_ABORT ON",
            "SET QUOTED_IDENTIFIER ON",
            "SET ANSI_NULLS ON",
            "SET DATEFORMAT ymd;",
        ] {
            assert!(is_batch_scoped_sql(stmt), "expected batch-scoped: {stmt}");
        }
        for stmt in [
            "SET TRANSACTION ISOLATION LEVEL SERIALIZABLE; SELECT 1",
            "SET TRANSACTION ISOLATION FOO",
            "SET NOCOUNT ON; INSERT INTO items VALUES (1);",
            "SET XACT_ABORT ON; UPDATE items SET x = 1;",
            "SET QUOTED_IDENTIFIER ON; SELECT 1;",
            "SET ANSI_NULLS ON; SELECT 1;",
            "SET DATEFORMAT ymd; SELECT 1;",
        ] {
            assert!(
                !is_batch_scoped_sql(stmt),
                "expected not batch-scoped: {stmt}"
            );
        }
    }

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

    #[tokio::test]
    async fn resettable_tds_stream_passthrough_when_framing_disabled_for_tiberius_tls() {
        let reset_flag = Arc::new(AtomicBool::new(true));
        let framing_enabled = Arc::new(AtomicBool::new(false));
        let reset_framing_pending = Arc::new(AtomicBool::new(false));
        let inner = CaptureWriteStream {
            written: Vec::new(),
            max_chunk: Some(3),
        };
        let mut stream = ResettableTdsStream::with_framing(
            inner,
            Arc::clone(&reset_flag),
            Arc::clone(&framing_enabled),
            Arc::clone(&reset_framing_pending),
        );
        assert!(!stream.is_framing_enabled());

        let tls_record = [
            0x17, 0x03, 0x03, 0x00, 0x10, 0xAA, 0xBB, 0xCC, 0xDD, 0xEE, 0xFF,
        ];
        let ciphertext_like_sqlbatch = [0x01, 0x00, 0x00, 0x10, 0x11, 0x22, 0x33, 0x44];
        let ciphertext_like_rpc = [0x03, 0x01, 0x00, 0x12, 0x55, 0x66, 0x77, 0x88];

        stream.write_all(&tls_record).await.unwrap();
        stream.write_all(&ciphertext_like_sqlbatch).await.unwrap();
        stream.write_all(&ciphertext_like_rpc).await.unwrap();

        let mut expected = Vec::new();
        expected.extend_from_slice(&tls_record);
        expected.extend_from_slice(&ciphertext_like_sqlbatch);
        expected.extend_from_slice(&ciphertext_like_rpc);

        assert_eq!(stream.inner.written, expected);
        assert!(reset_flag.load(Ordering::Acquire));
        assert_eq!(stream.in_packet_remaining, 0);
        assert!(!stream.awaiting_continuation);
        assert!(!stream.patch_byte_one);
    }

    #[tokio::test]
    async fn resettable_tds_stream_login_only_resets_stale_framing_state_before_post_login_packet()
    {
        let reset_flag = Arc::new(AtomicBool::new(false));
        let mut stream =
            ResettableTdsStream::new(CaptureWriteStream::default(), Arc::clone(&reset_flag));

        let stale_handshake = [0x16, 0x00, 0x04, 0x00, 0x11, 0x22, 0x33, 0x44];
        stream.write_all(&stale_handshake).await.unwrap();
        assert!(stream.in_packet_remaining > 0);
        assert!(stream.awaiting_continuation);

        stream.reset_framing();
        assert_eq!(stream.in_packet_remaining, 0);
        assert!(!stream.awaiting_continuation);
        assert!(!stream.patch_byte_one);

        reset_flag.store(true, Ordering::Release);
        let post_login_sql = tds_packet(TDS_PKT_SQL_BATCH, TDS_STATUS_EOM, &[0xAB, 0xCD]);
        stream.write_all(&post_login_sql).await.unwrap();

        let offset = stale_handshake.len();
        assert_eq!(
            stream.inner.written[offset + 1],
            TDS_STATUS_EOM | TDS_STATUS_RESETCONNECTION
        );
        assert!(!reset_flag.load(Ordering::Acquire));

        let framing_enabled = Arc::new(AtomicBool::new(false));
        let reset_framing_pending = Arc::new(AtomicBool::new(false));
        let mut shared_stream = ResettableTdsStream::with_framing(
            CaptureWriteStream::default(),
            Arc::clone(&reset_flag),
            Arc::clone(&framing_enabled),
            Arc::clone(&reset_framing_pending),
        );
        let encrypted_login7 = [0x17, 0x03, 0x03, 0x02, 0x00, 0x99, 0x88, 0x77];
        shared_stream.write_all(&encrypted_login7).await.unwrap();

        reset_framing_pending.store(true, Ordering::Release);
        framing_enabled.store(true, Ordering::Release);
        reset_flag.store(true, Ordering::Release);

        let post_login_rpc = tds_packet(TDS_PKT_RPC_REQUEST, TDS_STATUS_EOM, &[0xDE, 0xAD]);
        shared_stream.write_all(&post_login_rpc).await.unwrap();

        let rpc_off = encrypted_login7.len();
        assert_eq!(&shared_stream.inner.written[..rpc_off], &encrypted_login7);
        assert_eq!(
            shared_stream.inner.written[rpc_off + 1],
            TDS_STATUS_EOM | TDS_STATUS_RESETCONNECTION
        );
        assert!(!reset_flag.load(Ordering::Acquire));
    }

    struct ServerTdsPreloginTlsStream<S> {
        inner: S,
        pending_handshake: bool,
        header_buf: [u8; 8],
        header_pos: usize,
        read_remaining: usize,
        wr_buf: Vec<u8>,
    }

    impl<S> ServerTdsPreloginTlsStream<S> {
        fn new(inner: S) -> Self {
            Self {
                inner,
                pending_handshake: true,
                header_buf: [0u8; 8],
                header_pos: 0,
                read_remaining: 0,
                wr_buf: vec![0u8; 8],
            }
        }
    }

    impl<S: AsyncRead + Unpin> AsyncRead for ServerTdsPreloginTlsStream<S> {
        fn poll_read(
            self: Pin<&mut Self>,
            cx: &mut Context<'_>,
            buf: &mut ReadBuf<'_>,
        ) -> Poll<std::io::Result<()>> {
            let this = self.get_mut();
            if !this.pending_handshake {
                return Pin::new(&mut this.inner).poll_read(cx, buf);
            }
            if buf.remaining() == 0 {
                return Poll::Ready(Ok(()));
            }
            if this.read_remaining == 0 {
                while this.header_pos < 8 {
                    let target_end = if this.header_pos == 0 { 1 } else { 8 };
                    let mut hdr = ReadBuf::new(&mut this.header_buf[this.header_pos..target_end]);
                    std::task::ready!(Pin::new(&mut this.inner).poll_read(cx, &mut hdr))?;
                    let n = hdr.filled().len();
                    if n == 0 {
                        return Poll::Ready(Ok(()));
                    }
                    this.header_pos += n;
                    if this.header_pos == 1 && this.header_buf[0] != 0x12 {
                        this.pending_handshake = false;
                        this.header_pos = 0;
                        buf.put_slice(&[this.header_buf[0]]);
                        return Poll::Ready(Ok(()));
                    }
                }
                let total_len =
                    usize::from(u16::from_be_bytes([this.header_buf[2], this.header_buf[3]]));
                this.read_remaining = total_len.saturating_sub(8);
                if this.read_remaining == 0 {
                    this.header_pos = 0;
                    return Poll::Ready(Ok(()));
                }
            }
            let max_read = this.read_remaining.min(buf.remaining());
            let mut tmp = vec![0u8; max_read];
            let mut tmp_buf = ReadBuf::new(&mut tmp);
            std::task::ready!(Pin::new(&mut this.inner).poll_read(cx, &mut tmp_buf))?;
            let n = tmp_buf.filled().len();
            buf.put_slice(&tmp[..n]);
            this.read_remaining -= n;
            if this.read_remaining == 0 {
                this.header_pos = 0;
            }
            Poll::Ready(Ok(()))
        }
    }

    impl<S: AsyncWrite + Unpin> AsyncWrite for ServerTdsPreloginTlsStream<S> {
        fn poll_write(
            self: Pin<&mut Self>,
            cx: &mut Context<'_>,
            buf: &[u8],
        ) -> Poll<std::io::Result<usize>> {
            let this = self.get_mut();
            if !this.pending_handshake {
                return Pin::new(&mut this.inner).poll_write(cx, buf);
            }
            this.wr_buf.extend_from_slice(buf);
            Poll::Ready(Ok(buf.len()))
        }

        fn poll_flush(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<std::io::Result<()>> {
            let this = self.get_mut();
            if this.pending_handshake && this.wr_buf.len() > 8 {
                let total_len = u16::try_from(this.wr_buf.len()).map_err(|_| {
                    std::io::Error::new(std::io::ErrorKind::InvalidInput, "packet too large")
                })?;
                this.wr_buf[0] = 0x12;
                this.wr_buf[1] = TDS_STATUS_EOM;
                let len_bytes = total_len.to_be_bytes();
                this.wr_buf[2] = len_bytes[0];
                this.wr_buf[3] = len_bytes[1];
                this.wr_buf[4..8].copy_from_slice(&[0x00, 0x00, 0x00, 0x00]);
                while !this.wr_buf.is_empty() {
                    let written =
                        std::task::ready!(Pin::new(&mut this.inner).poll_write(cx, &this.wr_buf))?;
                    if written == 0 {
                        return Poll::Ready(Err(std::io::Error::from(
                            std::io::ErrorKind::WriteZero,
                        )));
                    }
                    this.wr_buf.drain(..written);
                }
                this.wr_buf.resize(8, 0);
            }
            Pin::new(&mut this.inner).poll_flush(cx)
        }

        fn poll_shutdown(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<std::io::Result<()>> {
            Pin::new(&mut self.get_mut().inner).poll_shutdown(cx)
        }
    }

    fn test_tls_acceptor() -> tokio_rustls::TlsAcceptor {
        install_rustls_provider();
        let rcgen::CertifiedKey { cert, signing_key } = rcgen::generate_simple_self_signed(vec![
            "127.0.0.1".to_string(),
            "localhost".to_string(),
        ])
        .expect("self-signed cert");
        let key = rustls::pki_types::PrivateKeyDer::try_from(signing_key.serialize_der())
            .expect("server key");
        let mut server_cfg = rustls::ServerConfig::builder_with_provider(Arc::new(
            rustls::crypto::aws_lc_rs::default_provider(),
        ))
        .with_safe_default_protocol_versions()
        .expect("protocol versions")
        .with_no_client_auth()
        .with_single_cert(vec![cert.der().clone()], key)
        .expect("single cert");
        server_cfg.send_tls13_tickets = 0;
        tokio_rustls::TlsAcceptor::from(Arc::new(server_cfg))
    }

    async fn read_wire_tds_message<S: AsyncRead + Unpin>(
        stream: &mut S,
    ) -> std::io::Result<(u8, u8, Vec<u8>)> {
        use tokio::io::AsyncReadExt;

        let mut full_payload = Vec::new();
        let mut msg_type;
        let mut first_status = None;
        loop {
            let mut hdr = [0u8; 8];
            stream.read_exact(&mut hdr).await?;
            msg_type = hdr[0];
            let status = hdr[1];
            if first_status.is_none() {
                first_status = Some(status);
            }
            let total_len = usize::from(u16::from_be_bytes([hdr[2], hdr[3]]));
            let body_len = total_len.saturating_sub(8);
            let mut chunk = vec![0u8; body_len];
            if body_len > 0 {
                stream.read_exact(&mut chunk).await?;
            }
            full_payload.extend_from_slice(&chunk);
            if (status & TDS_STATUS_EOM) != 0 {
                break;
            }
        }
        Ok((msg_type, first_status.unwrap_or(0), full_payload))
    }

    fn build_prelogin_response_packet(encryption_byte: u8) -> Vec<u8> {
        let body = vec![
            0x00,
            0x00,
            0x10,
            0x00,
            0x06,
            0x01,
            0x00,
            0x16,
            0x00,
            0x01,
            0x02,
            0x00,
            0x17,
            0x00,
            0x01,
            0xFF,
            16,
            0,
            0x03,
            0xE8,
            0,
            0,
            encryption_byte,
            0x00,
        ];
        tds_packet(0x04, TDS_STATUS_EOM, &body)
    }

    fn build_login_ack_packet() -> Vec<u8> {
        let mut ack = Vec::new();
        ack.push(1);
        ack.extend_from_slice(&0x7400_0004u32.to_be_bytes());
        let name = "Microsoft SQL Server";
        let units: Vec<u16> = name.encode_utf16().collect();
        ack.push(units.len() as u8);
        for unit in units {
            ack.extend_from_slice(&unit.to_le_bytes());
        }
        ack.extend_from_slice(&0x1000_03E8u32.to_le_bytes());

        let mut resp = Vec::new();
        resp.push(0xAD);
        resp.extend_from_slice(&(ack.len() as u16).to_le_bytes());
        resp.extend_from_slice(&ack);

        resp.push(0xFD);
        resp.extend_from_slice(&0u16.to_le_bytes());
        resp.extend_from_slice(&0u16.to_le_bytes());
        resp.extend_from_slice(&0u64.to_le_bytes());
        tds_packet(0x04, TDS_STATUS_EOM, &resp)
    }

    fn build_done_packet(rows: u64) -> Vec<u8> {
        let mut resp = Vec::new();
        resp.push(0xFD);
        resp.extend_from_slice(&0x0010u16.to_le_bytes());
        resp.extend_from_slice(&0u16.to_le_bytes());
        resp.extend_from_slice(&rows.to_le_bytes());
        tds_packet(0x04, TDS_STATUS_EOM, &resp)
    }

    fn build_error_done_packet(message: &str) -> Vec<u8> {
        let mut err_body = Vec::new();
        err_body.extend_from_slice(&50000u32.to_le_bytes());
        err_body.push(1);
        err_body.push(16);
        let msg_units: Vec<u16> = message.encode_utf16().collect();
        err_body.extend_from_slice(&(msg_units.len() as u16).to_le_bytes());
        for unit in msg_units {
            err_body.extend_from_slice(&unit.to_le_bytes());
        }
        err_body.push(0);
        err_body.push(0);
        err_body.extend_from_slice(&1u32.to_le_bytes());

        let mut resp = Vec::new();
        resp.push(0xAA);
        resp.extend_from_slice(&(err_body.len() as u16).to_le_bytes());
        resp.extend_from_slice(&err_body);
        resp.push(0xFD);
        resp.extend_from_slice(&0x0002u16.to_le_bytes());
        resp.extend_from_slice(&0u16.to_le_bytes());
        resp.extend_from_slice(&0u64.to_le_bytes());
        tds_packet(0x04, TDS_STATUS_EOM, &resp)
    }

    fn decode_utf16le_ascii(payload: &[u8]) -> String {
        payload
            .as_chunks::<2>()
            .0
            .iter()
            .filter_map(|&pair| char::from_u32(u32::from(u16::from_le_bytes(pair))))
            .filter(char::is_ascii)
            .collect()
    }

    #[tokio::test]
    async fn tiberius_owned_tls_required_mode_resets_via_sp_reset_connection_without_corrupting_tls()
     {
        use std::sync::Mutex as StdMutex;
        use tokio::net::TcpListener;

        let acceptor = test_tls_acceptor();
        let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
        let addr = listener.local_addr().expect("local_addr");
        let observed = Arc::new(StdMutex::new(Vec::<(u8, u8, String)>::new()));
        let observed_srv = Arc::clone(&observed);
        let fail_next_reset = Arc::new(AtomicBool::new(false));
        let fail_next_reset_srv = Arc::clone(&fail_next_reset);

        let server = tokio::spawn(async move {
            while let Ok((mut sock, _)) = listener.accept().await {
                let acc = acceptor.clone();
                let obs = Arc::clone(&observed_srv);
                let fail_reset = Arc::clone(&fail_next_reset_srv);
                tokio::spawn(async move {
                    let Ok((pkt_ty, _, _)) = read_wire_tds_message(&mut sock).await else {
                        return;
                    };
                    assert_eq!(pkt_ty, 0x12);
                    let _ = sock.write_all(&build_prelogin_response_packet(0x01)).await;

                    let prelogin_tls = ServerTdsPreloginTlsStream::new(sock);
                    let Ok(mut tls) = acc.accept(prelogin_tls).await else {
                        return;
                    };
                    tls.get_mut().0.pending_handshake = false;

                    let Ok((login_ty, _, _)) = read_wire_tds_message(&mut tls).await else {
                        return;
                    };
                    assert_eq!(login_ty, 0x10);
                    if tls.write_all(&build_login_ack_packet()).await.is_err() {
                        return;
                    }
                    let _ = tls.flush().await;

                    while let Ok((cmd_ty, status, payload)) = read_wire_tds_message(&mut tls).await
                    {
                        let text = decode_utf16le_ascii(&payload);
                        let is_reset = text.contains("sp_reset_connection");
                        if let Ok(mut guard) = obs.lock() {
                            guard.push((cmd_ty, status, text));
                        }
                        let resp = if is_reset && fail_reset.load(Ordering::Acquire) {
                            build_error_done_packet("sp_reset_connection rejected")
                        } else {
                            build_done_packet(1)
                        };
                        if tls.write_all(&resp).await.is_err() {
                            break;
                        }
                        let _ = tls.flush().await;
                    }
                });
            }
        });

        let mut cfg = MssqlClientConfig::from_dsn(&format!(
            "mssql://sa:Secret123!@127.0.0.1:{}/tempdb?encrypt=required&trust_server_certificate=true",
            addr.port()
        ))
        .expect("valid dsn");
        cfg.connect_timeout = Duration::from_secs(5);
        cfg.query_timeout = Duration::from_secs(5);

        let mut sess = MssqlSession::connect(&cfg)
            .await
            .expect("Required TLS connect succeeds");
        assert!(!sess.uses_tds_header_reset());
        sess.execute_dml("SELECT 1", &[])
            .await
            .expect("first TLS query succeeds");
        sess.reset_session()
            .await
            .expect("TLS reset_session executes sp_reset_connection");
        sess.execute_dml("SELECT 2", &[])
            .await
            .expect("post-reset TLS query succeeds");

        fail_next_reset.store(true, Ordering::Release);
        let reset_err = sess
            .reset_session()
            .await
            .expect_err("failed sp_reset_connection must fail session reset");
        assert_eq!(reset_err.kind, MssqlErrorKind::Database);
        assert!(sess.is_broken());
        let _ = sess.close().await;

        let client = crate::client::MssqlClient::new(cfg).expect("client");
        client
            .execute("SELECT 3".to_string(), Vec::new())
            .await
            .expect("client TLS query succeeds");
        client
            .reset_session()
            .await
            .expect("client recycles session when sp_reset_connection fails");
        fail_next_reset.store(false, Ordering::Release);
        client
            .execute("SELECT 4".to_string(), Vec::new())
            .await
            .expect("client reconnects cleanly after recycled reset");
        client.close().await.expect("client close");

        let commands = observed.lock().expect("observed").clone();
        assert!(
            commands
                .iter()
                .any(|(ty, status, text)| *ty == TDS_PKT_SQL_BATCH
                    && (*status & TDS_STATUS_RESETCONNECTION) == 0
                    && text.contains("EXEC sp_reset_connection")),
            "expected EXEC sp_reset_connection SQLBatch inside TLS without 0x08 corruption: {commands:?}"
        );
        assert!(
            commands
                .iter()
                .filter(|(ty, _, _)| *ty == TDS_PKT_RPC_REQUEST)
                .all(|(_, status, _)| (*status & TDS_STATUS_RESETCONNECTION) == 0),
            "expected no 0x08 bit patched onto RPC packets under Required TLS: {commands:?}"
        );

        server.abort();
    }

    #[tokio::test]
    async fn login_only_and_strict_pre_encrypted_sessions_patch_resetconnection_after_connect() {
        use std::sync::Mutex as StdMutex;
        use tokio::net::TcpListener;

        let acceptor = test_tls_acceptor();
        let login_only_listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
        let login_only_addr = login_only_listener.local_addr().expect("local_addr");
        let login_only_headers = Arc::new(StdMutex::new(Vec::<(u8, u8)>::new()));
        let login_only_headers_srv = Arc::clone(&login_only_headers);
        let login_only_acc = acceptor.clone();

        let login_only_server = tokio::spawn(async move {
            let Ok((mut sock, _)) = login_only_listener.accept().await else {
                return;
            };
            let Ok((pkt_ty, _, _)) = read_wire_tds_message(&mut sock).await else {
                return;
            };
            assert_eq!(pkt_ty, 0x12);
            let _ = sock.write_all(&build_prelogin_response_packet(0x00)).await;

            let prelogin_tls = ServerTdsPreloginTlsStream::new(sock);
            let Ok(mut tls) = login_only_acc.accept(prelogin_tls).await else {
                return;
            };
            tls.get_mut().0.pending_handshake = false;

            let Ok((login_ty, _, _)) = read_wire_tds_message(&mut tls).await else {
                return;
            };
            assert_eq!(login_ty, 0x10);
            let mut raw_sock = tls.into_inner().0.inner;
            if raw_sock.write_all(&build_login_ack_packet()).await.is_err() {
                return;
            }

            while let Ok((cmd_ty, status, _)) = read_wire_tds_message(&mut raw_sock).await {
                if let Ok(mut guard) = login_only_headers_srv.lock() {
                    guard.push((cmd_ty, status));
                }
                if raw_sock.write_all(&build_done_packet(1)).await.is_err() {
                    break;
                }
            }
        });

        let mut login_only_cfg = MssqlClientConfig::from_dsn(&format!(
            "mssql://sa:Secret123!@127.0.0.1:{}/tempdb?encrypt=login_only&trust_server_certificate=true",
            login_only_addr.port()
        ))
        .expect("valid login_only dsn");
        login_only_cfg.connect_timeout = Duration::from_secs(5);
        login_only_cfg.query_timeout = Duration::from_secs(5);

        let mut login_only_sess = MssqlSession::connect(&login_only_cfg)
            .await
            .expect("LoginOnly connect succeeds");
        assert!(login_only_sess.uses_tds_header_reset());
        login_only_sess
            .reset_session()
            .await
            .expect("LoginOnly reset_session arms header flag");
        login_only_sess
            .execute_dml("SELECT 1", &[])
            .await
            .expect("LoginOnly post-reset query succeeds");
        login_only_sess
            .execute_dml("SELECT 2", &[])
            .await
            .expect("LoginOnly follow-up query succeeds");
        let _ = login_only_sess.close().await;

        let captured_login_only = login_only_headers.lock().expect("headers").clone();
        assert_eq!(captured_login_only.len(), 2);
        assert_eq!(
            captured_login_only[0],
            (
                TDS_PKT_RPC_REQUEST,
                TDS_STATUS_EOM | TDS_STATUS_RESETCONNECTION
            )
        );
        assert_eq!(
            captured_login_only[1],
            (TDS_PKT_RPC_REQUEST, TDS_STATUS_EOM)
        );
        login_only_server.abort();

        let strict_listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
        let strict_addr = strict_listener.local_addr().expect("local_addr");
        let strict_headers = Arc::new(StdMutex::new(Vec::<(u8, u8)>::new()));
        let strict_headers_srv = Arc::clone(&strict_headers);

        let strict_server = tokio::spawn(async move {
            let Ok((sock, _)) = strict_listener.accept().await else {
                return;
            };
            let Ok(mut tls) = acceptor.accept(sock).await else {
                return;
            };
            let Ok((pkt_ty, _, _)) = read_wire_tds_message(&mut tls).await else {
                return;
            };
            assert_eq!(pkt_ty, 0x12);
            let _ = tls.write_all(&build_prelogin_response_packet(0x02)).await;
            let _ = tls.flush().await;

            let Ok((login_ty, _, _)) = read_wire_tds_message(&mut tls).await else {
                return;
            };
            assert_eq!(login_ty, 0x10);
            if tls.write_all(&build_login_ack_packet()).await.is_err() {
                return;
            }
            let _ = tls.flush().await;

            while let Ok((cmd_ty, status, _)) = read_wire_tds_message(&mut tls).await {
                if let Ok(mut guard) = strict_headers_srv.lock() {
                    guard.push((cmd_ty, status));
                }
                if tls.write_all(&build_done_packet(1)).await.is_err() {
                    break;
                }
                let _ = tls.flush().await;
            }
        });

        let mut strict_cfg = MssqlClientConfig::from_dsn(&format!(
            "mssql://sa:Secret123!@127.0.0.1:{}/tempdb?encrypt=strict&trust_server_certificate=true",
            strict_addr.port()
        ))
        .expect("valid strict dsn");
        strict_cfg.connect_timeout = Duration::from_secs(5);
        strict_cfg.query_timeout = Duration::from_secs(5);

        let mut strict_sess = MssqlSession::connect(&strict_cfg)
            .await
            .expect("Strict pre-encrypted connect succeeds");
        assert!(strict_sess.uses_tds_header_reset());
        strict_sess
            .reset_session()
            .await
            .expect("Strict reset_session arms header flag");
        strict_sess
            .execute_dml("SELECT 1", &[])
            .await
            .expect("Strict post-reset query succeeds");
        let _ = strict_sess.close().await;

        let captured_strict = strict_headers.lock().expect("strict headers").clone();
        assert_eq!(captured_strict.len(), 1);
        assert_eq!(
            captured_strict[0],
            (
                TDS_PKT_RPC_REQUEST,
                TDS_STATUS_EOM | TDS_STATUS_RESETCONNECTION
            )
        );
        strict_server.abort();
    }

    fn contains_utf16le(payload: &[u8], needle: &str) -> bool {
        let encoded: Vec<u8> = needle.encode_utf16().flat_map(u16::to_le_bytes).collect();
        payload.windows(encoded.len()).any(|w| w == encoded)
    }

    #[tokio::test]
    async fn sp_executesql_inlines_null_params_on_wire_for_dml_and_query() {
        use std::sync::Mutex as StdMutex;
        use tokio::net::TcpListener;

        let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
        let addr = listener.local_addr().expect("local_addr");
        let payloads = Arc::new(StdMutex::new(Vec::<Vec<u8>>::new()));
        let payloads_srv = Arc::clone(&payloads);

        let server = tokio::spawn(async move {
            let Ok((mut sock, _)) = listener.accept().await else {
                return;
            };
            let Ok((pkt_ty, _, _)) = read_wire_tds_message(&mut sock).await else {
                return;
            };
            assert_eq!(pkt_ty, 0x12);
            let _ = sock.write_all(&build_prelogin_response_packet(0x02)).await;

            let Ok((login_ty, _, _)) = read_wire_tds_message(&mut sock).await else {
                return;
            };
            assert_eq!(login_ty, 0x10);
            if sock.write_all(&build_login_ack_packet()).await.is_err() {
                return;
            }
            let _ = sock.flush().await;

            while let Ok((cmd_ty, _, payload)) = read_wire_tds_message(&mut sock).await {
                assert_eq!(cmd_ty, TDS_PKT_RPC_REQUEST);
                if let Ok(mut guard) = payloads_srv.lock() {
                    guard.push(payload);
                }
                if sock.write_all(&build_done_packet(1)).await.is_err() {
                    break;
                }
                let _ = sock.flush().await;
            }
        });

        let mut cfg = MssqlClientConfig::from_dsn(&format!(
            "mssql://sa:Secret123!@127.0.0.1:{}/tempdb?encrypt=not_supported",
            addr.port()
        ))
        .expect("valid dsn");
        cfg.connect_timeout = Duration::from_secs(5);
        cfg.query_timeout = Duration::from_secs(5);

        let mut sess = MssqlSession::connect(&cfg).await.expect("connect");
        sess.execute_dml(
            "INSERT INTO blobs (payload, id) VALUES (@P1, @P2)",
            &[MssqlParam::null(), MssqlParam::I64(42)],
        )
        .await
        .expect("execute_dml with null");
        sess.execute_query(
            "SELECT id FROM blobs WHERE payload = @P1",
            &[MssqlParam::null()],
        )
        .await
        .expect("execute_query with null");
        let _ = sess.close().await;
        server.abort();

        let captured = payloads.lock().expect("payloads").clone();
        assert_eq!(captured.len(), 2);
        assert!(contains_utf16le(
            &captured[0],
            "INSERT INTO blobs (payload, id) VALUES (NULL, @P1)"
        ));
        assert!(contains_utf16le(&captured[0], "@P1 bigint"));
        assert!(!contains_utf16le(&captured[0], "nvarchar(4000)"));

        assert!(contains_utf16le(
            &captured[1],
            "SELECT id FROM blobs WHERE payload = NULL"
        ));
        assert!(!contains_utf16le(&captured[1], "@params"));
        assert!(!contains_utf16le(&captured[1], "nvarchar(4000)"));
    }

    #[tokio::test]
    async fn run_cancellable_does_not_lose_trigger_between_take_armed_and_select() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind");
        let addr = listener.local_addr().expect("local_addr");
        let server = tokio::spawn(async move {
            let Ok((mut sock, _)) = listener.accept().await else {
                return;
            };
            if read_wire_tds_message(&mut sock).await.is_err() {
                return;
            }
            let _ = sock.write_all(&build_prelogin_response_packet(0x02)).await;
            if read_wire_tds_message(&mut sock).await.is_err() {
                return;
            }
            let _ = sock.write_all(&build_login_ack_packet()).await;
            let _ = sock.flush().await;
            // Read the ATTENTION packet and close so cancel_query returns promptly.
            let _ = read_wire_tds_message(&mut sock).await;
        });

        let mut cfg = MssqlClientConfig::from_dsn(&format!(
            "mssql://sa:Secret123!@127.0.0.1:{}/tempdb?encrypt=not_supported",
            addr.port()
        ))
        .expect("valid dsn");
        cfg.connect_timeout = Duration::from_secs(5);
        cfg.query_timeout = Duration::from_secs(30);

        let mut sess = MssqlSession::connect(&cfg).await.expect("connect");
        let handle = sess.mssql_cancel_handle();
        let err = tokio::time::timeout(
            Duration::from_secs(2),
            sess.run_cancellable::<(), _>(|_client| {
                // Runs after take_armed() and before tokio::select! first polls `notified`.
                handle.trigger_now();
                Box::pin(std::future::pending())
            }),
        )
        .await
        .expect("cancel wakeup must not be lost before first poll")
        .expect_err("operation must report cancellation");
        assert_eq!(err.kind, MssqlErrorKind::QueryCancelled);
        assert!(!sess.cancel_state.take_armed());
        server.abort();
    }
}
