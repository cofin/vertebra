use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use arrow_array::RecordBatch;
use arrow_schema::Schema;
use fallible_iterator::FallibleIterator;
use postgres_protocol::message::backend::Message;
use postgres_protocol::message::frontend;
use tokio::io::AsyncWriteExt;
use tokio::time::Instant;

use super::row::{
    Portal, close_and_rollback_portal_on_conn, drain_until_ready_for_query,
    finish_completed_portal_on_conn, message_debug_name,
};
use crate::arrow::{
    ArrowOutput, ArrowStorageMode, DEFAULT_ARROW_BATCH_BYTES, PostgresArrowBatchBuilder,
    PostgresArrowIpcWriter,
};
use crate::codecs::{CodecContext, TypeCatalog, decode_value_with_catalog};
use crate::errors::PostgresError;
use crate::extended::Parameter;
use crate::protocol::read_message;
use crate::query::{parse_command_tag_affected_rows, parse_error_response};
use crate::result::{Column, PgValue};
use crate::session::cancel::OperationGeneration;
use crate::session::{ExchangeState, PostgresConnection, SessionHandle};
use crate::transaction::{TransactionOwner, TransactionScope, TransactionScopeKind};

/// Pinned streaming cursor yielding bounded `VTBARROW` shared-memory Arrow IPC batches over a
/// single [`Portal`] and [`TransactionScope`] (`<= batch_size` rows and `<= 8 MiB` per batch).
pub struct ArrowPortalStream {
    portal: Option<Portal>,
    builder: Option<PostgresArrowBatchBuilder>,
    schema: Arc<Schema>,
    column_names: Vec<String>,
    batch_size: i32,
    exhausted: Arc<AtomicBool>,
    closed: Arc<AtomicBool>,
}

impl std::fmt::Debug for ArrowPortalStream {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ArrowPortalStream")
            .field("column_names", &self.column_names)
            .field("batch_size", &self.batch_size)
            .field("exhausted", &self.is_exhausted())
            .field("closed", &self.is_closed())
            .finish()
    }
}

enum WirePortalItem {
    Row(Vec<PgValue>),
    DecodeError(PostgresError),
    Suspended,
    Complete,
    ServerError(PostgresError),
}

enum ArrowStepOutcome {
    SuspendedOrMidExecuteBatch(ArrowOutput),
    CompletedWithBatch(ArrowOutput),
    CompletedEmpty,
    RowBuildError(PostgresError),
    ServerError(PostgresError),
}

impl ArrowPortalStream {
    /// Open a session-pinned [`ArrowPortalStream`] inside a single `BEGIN` or `SAVEPOINT` scope.
    pub async fn open(
        session: &Arc<SessionHandle>,
        sql: &str,
        parameters: &[Parameter],
        parameter_oids: Option<&[u32]>,
        batch_size: i32,
        columns: Option<Vec<String>>,
    ) -> Result<Self, PostgresError> {
        let op_gen = session.reserve_operation_generation();
        Self::open_with_generation(
            session,
            op_gen,
            sql,
            parameters,
            parameter_oids,
            batch_size,
            columns,
        )
        .await
    }

    /// Open a session-pinned [`ArrowPortalStream`] under a fenced [`OperationGeneration`] inside
    /// [`Portal`]'s single `BEGIN` or nested `SAVEPOINT` scope.
    pub(crate) async fn open_with_generation(
        session: &Arc<SessionHandle>,
        op_gen: OperationGeneration,
        sql: &str,
        parameters: &[Parameter],
        parameter_oids: Option<&[u32]>,
        batch_size: i32,
        columns: Option<Vec<String>>,
    ) -> Result<Self, PostgresError> {
        Self::open_as_with_generation(
            session,
            op_gen,
            None,
            sql,
            parameters,
            parameter_oids,
            batch_size,
            columns,
        )
        .await
    }

    /// Open a session-pinned [`ArrowPortalStream`] under a fenced [`OperationGeneration`] and optional caller [`TransactionOwner`].
    #[allow(clippy::too_many_arguments)]
    pub(crate) async fn open_as_with_generation(
        session: &Arc<SessionHandle>,
        op_gen: OperationGeneration,
        caller_owner: Option<TransactionOwner>,
        sql: &str,
        parameters: &[Parameter],
        parameter_oids: Option<&[u32]>,
        batch_size: i32,
        columns: Option<Vec<String>>,
    ) -> Result<Self, PostgresError> {
        if batch_size <= 0 {
            session.unreserve_operation_generation(op_gen);
            return Err(PostgresError::Data(
                "stream_arrow_batches requires batch_size >= 1".to_string(),
            ));
        }
        let mut portal = session
            .open_portal_as_with_generation(
                op_gen,
                caller_owner,
                sql,
                parameters,
                parameter_oids,
                batch_size,
            )
            .await?;

        let effective_columns: Vec<Column> = match columns {
            Some(names) => {
                if names.len() != portal.columns().len() {
                    let expected = portal.columns().len();
                    let actual = names.len();
                    let _ = portal.close().await;
                    return Err(PostgresError::Data(format!(
                        "columns length {actual} does not match query column count {expected}"
                    )));
                }
                portal
                    .columns()
                    .iter()
                    .zip(names)
                    .map(|(col, name)| {
                        let mut renamed = col.clone();
                        renamed.name = name;
                        renamed
                    })
                    .collect()
            }
            None => portal.columns().to_vec(),
        };

        let builder = match PostgresArrowBatchBuilder::try_new(
            &effective_columns,
            portal.type_catalog(),
            batch_size as usize,
            DEFAULT_ARROW_BATCH_BYTES,
        ) {
            Ok(b) => b,
            Err(err) => {
                let _ = portal.close().await;
                return Err(err);
            }
        };

        let schema = Arc::clone(builder.schema());
        let column_names = effective_columns.iter().map(|c| c.name.clone()).collect();
        let (exhausted, closed) = portal.status_flags();

        Ok(Self {
            portal: Some(portal),
            builder: Some(builder),
            schema,
            column_names,
            batch_size,
            exhausted,
            closed,
        })
    }

    /// Borrow the negotiated Arrow [`Schema`] (`postgres.arrow.version = "1"`).
    pub fn schema(&self) -> &Arc<Schema> {
        &self.schema
    }

    /// Borrow the ordered Arrow output column names (preserving duplicates verbatim).
    pub fn column_names(&self) -> &[String] {
        &self.column_names
    }

    /// Return `true` when the underlying portal reached `CommandComplete` / `EmptyQueryResponse`.
    pub fn is_exhausted(&self) -> bool {
        self.exhausted.load(Ordering::Acquire)
    }

    /// Return `true` when the stream has finished, errored, or been explicitly closed.
    pub fn is_closed(&self) -> bool {
        self.closed.load(Ordering::Acquire)
    }

    /// Shared lock-free `(exhausted, closed)` flags for Python stream wrappers.
    pub fn status_flags(&self) -> (Arc<AtomicBool>, Arc<AtomicBool>) {
        (Arc::clone(&self.exhausted), Arc::clone(&self.closed))
    }

    /// Borrow the pinned [`SessionHandle`] while the stream remains active.
    pub fn session(&self) -> Option<&Arc<SessionHandle>> {
        self.portal.as_ref().map(Portal::session)
    }

    pub(crate) fn portal_identity(&self) -> Option<(String, TransactionOwner)> {
        self.portal
            .as_ref()
            .filter(|p| !p.is_closed())
            .map(|p| (p.portal_name.clone(), p.scope.owner))
    }

    /// Advance the portal incrementally and emit the next `VTBARROW` shared-memory Arrow IPC batch,
    /// returning `Ok(None)` when the portal completes cleanly.
    pub async fn next_batch_shm(&mut self) -> Result<Option<ArrowOutput>, PostgresError> {
        if self.is_exhausted() {
            return Ok(None);
        }
        let Some(session) = self.session().cloned() else {
            return Err(PostgresError::Interface(
                "cannot fetch from a closed Arrow portal stream".to_string(),
            ));
        };
        let op_gen = session.reserve_operation_generation();
        self.next_batch_shm_with_generation(op_gen).await
    }

    /// Generation-fenced implementation of [`ArrowPortalStream::next_batch_shm`].
    pub(crate) async fn next_batch_shm_with_generation(
        &mut self,
        op_gen: OperationGeneration,
    ) -> Result<Option<ArrowOutput>, PostgresError> {
        if self.is_exhausted() {
            if let Some(s) = self.session() {
                s.unreserve_operation_generation(op_gen);
            }
            return Ok(None);
        }
        if self.is_closed() || self.portal.is_none() || self.builder.is_none() {
            if let Some(s) = self.session() {
                s.unreserve_operation_generation(op_gen);
            }
            return Err(PostgresError::Interface(
                "cannot fetch from a closed Arrow portal stream".to_string(),
            ));
        }

        let (session, portal_name, scope, had_caller_ambient, connect_timeout) = {
            let p = self.portal.as_ref().expect("checked portal present");
            let s = Arc::clone(&p.session);
            let ct = s.config().connect_timeout;
            let ambient = matches!(p.scope.kind, TransactionScopeKind::NestedSavepoint { .. });
            (s, p.portal_name.clone(), p.scope.clone(), ambient, ct)
        };

        let (mut guard, cancel_notify) = match session
            .acquire_portal_operation_with_generation(
                Some(op_gen),
                scope.owner,
                &portal_name,
                had_caller_ambient,
            )
            .await
        {
            Ok(pair) => pair,
            Err(err) => return Err(err),
        };

        let batch_size = self.batch_size;
        let col_names = self.column_names.clone();

        let timed_res = {
            let conn = guard.connection_mut();
            let portal = self.portal.as_mut().expect("checked portal present");
            let builder = self.builder.as_mut().expect("checked builder present");
            let step_fut =
                drive_arrow_portal_step_on_conn(conn, portal, builder, batch_size, &col_names);
            tokio::pin!(step_fut);
            let cancel_drain_timeout = async {
                cancel_notify.notified().await;
                tokio::time::sleep(connect_timeout).await;
            };
            tokio::pin!(cancel_drain_timeout);
            tokio::select! {
                biased;
                res = &mut step_fut => Ok(res),
                () = &mut cancel_drain_timeout => Err(()),
            }
        };

        let cancelled = session.did_op_claim_cancel(op_gen);
        match timed_res {
            Err(()) => {
                guard.connection_mut().mark_closed();
                guard.retire_socket_bounded().await;
                drop(guard);
                self.force_mark_closed_and_clear(false);
                Err(PostgresError::Operational(
                    "cancelled Arrow portal stream timed out while draining wire response"
                        .to_string(),
                ))
            }
            Ok(Ok(ArrowStepOutcome::SuspendedOrMidExecuteBatch(out))) => {
                if cancelled {
                    guard.connection_mut().mark_closed();
                    guard.retire_socket_bounded().await;
                    drop(guard);
                    self.force_mark_closed_and_clear(false);
                    return Err(PostgresError::Operational(
                        "Arrow portal stream was cancelled".to_string(),
                    ));
                }
                drop(guard);
                Ok(Some(out))
            }
            Ok(Ok(ArrowStepOutcome::CompletedWithBatch(out))) => {
                if cancelled {
                    guard.connection_mut().mark_closed();
                    guard.retire_socket_bounded().await;
                }
                drop(guard);
                self.force_mark_closed_and_clear(true);
                Ok(Some(out))
            }
            Ok(Ok(ArrowStepOutcome::CompletedEmpty)) => {
                if cancelled {
                    guard.connection_mut().mark_closed();
                    guard.retire_socket_bounded().await;
                }
                drop(guard);
                self.force_mark_closed_and_clear(true);
                Ok(None)
            }
            Ok(Ok(ArrowStepOutcome::RowBuildError(data_err))) => {
                let dl = Instant::now() + connect_timeout;
                let drained_clean = !cancelled
                    && matches!(
                        tokio::time::timeout_at(dl, async {
                            let conn = guard.connection_mut();
                            conn.drain_to_ready_for_query_until(Some(dl)).await?;
                            close_and_rollback_portal_on_conn(conn, &portal_name, &scope, true)
                                .await
                        })
                        .await,
                        Ok(Ok(()))
                    )
                    && !session.did_op_claim_cancel(op_gen);
                if !drained_clean {
                    let _ = session.fenced_cancel_handle(op_gen).cancel_until(dl).await;
                    if !guard.connection_mut().is_closed() && Instant::now() < dl {
                        let _ = guard
                            .connection_mut()
                            .drain_to_ready_for_query_until(Some(dl))
                            .await;
                    }
                    guard.connection_mut().mark_closed();
                    guard.retire_socket_bounded().await;
                }
                drop(guard);
                self.force_mark_closed_and_clear(false);
                Err(data_err)
            }
            Ok(Ok(ArrowStepOutcome::ServerError(srv_err))) => {
                if cancelled {
                    guard.connection_mut().mark_closed();
                    guard.retire_socket_bounded().await;
                }
                drop(guard);
                self.force_mark_closed_and_clear(false);
                Err(srv_err)
            }
            Ok(Err(wire_err)) => {
                guard.connection_mut().mark_closed();
                if cancelled {
                    guard.retire_socket_bounded().await;
                }
                drop(guard);
                self.force_mark_closed_and_clear(false);
                Err(wire_err)
            }
        }
    }

    /// Idempotently close the Arrow portal stream. When paused mid-`Execute` at the `8 MiB` byte cap,
    /// issues a generation-fenced `CancelRequest` + `connect_timeout` bounded drain and socket
    /// retirement so live portals never leak back into pools.
    pub async fn close(&mut self) -> Result<(), PostgresError> {
        if self.is_closed() {
            self.builder = None;
            self.portal = None;
            return Ok(());
        }
        let Some(session) = self.session().cloned() else {
            self.closed.store(true, Ordering::Release);
            self.builder = None;
            self.portal = None;
            return Ok(());
        };
        let op_gen = session.reserve_operation_generation();
        self.close_with_generation(op_gen).await
    }

    /// Generation-fenced implementation of [`ArrowPortalStream::close`].
    pub(crate) async fn close_with_generation(
        &mut self,
        op_gen: OperationGeneration,
    ) -> Result<(), PostgresError> {
        self.builder = None;
        let Some(mut portal) = self.portal.take() else {
            self.closed.store(true, Ordering::Release);
            return Ok(());
        };
        if portal.is_closed() {
            portal.session.unreserve_operation_generation(op_gen);
            self.closed.store(true, Ordering::Release);
            return Ok(());
        }

        let session = Arc::clone(&portal.session);
        let portal_name = portal.portal_name.clone();
        let scope = portal.scope.clone();
        let in_flight = portal.in_flight_execute;
        let had_caller_ambient = matches!(scope.kind, TransactionScopeKind::NestedSavepoint { .. });
        let connect_timeout = session.config().connect_timeout;

        let (mut guard, _cancel_notify) = match session
            .acquire_portal_operation_with_generation(
                Some(op_gen),
                scope.owner,
                &portal_name,
                had_caller_ambient,
            )
            .await
        {
            Ok(pair) => pair,
            Err(_) => {
                portal.in_flight_execute = false;
                portal.mark_closed_and_unpin();
                return Ok(());
            }
        };

        if in_flight {
            portal.in_flight_execute = false;
            let dl = Instant::now() + connect_timeout;
            let _ = session.fenced_cancel_handle(op_gen).cancel_until(dl).await;
            if !guard.connection_mut().is_closed() && Instant::now() < dl {
                let _ = guard
                    .connection_mut()
                    .drain_to_ready_for_query_until(Some(dl))
                    .await;
            }
            guard.connection_mut().mark_closed();
            guard.retire_socket_bounded().await;
            drop(guard);
            portal.mark_closed_and_unpin();
            return Ok(());
        }

        let close_res = {
            let conn = guard.connection_mut();
            let close_fut = close_and_rollback_portal_on_conn(conn, &portal_name, &scope, true);
            tokio::pin!(close_fut);
            let close_deadline = tokio::time::sleep(connect_timeout);
            tokio::pin!(close_deadline);
            tokio::select! {
                biased;
                res = &mut close_fut => Ok(res),
                () = &mut close_deadline => Err(()),
            }
        };

        let cancelled = session.did_op_claim_cancel(op_gen);
        match close_res {
            Err(()) => {
                guard.connection_mut().mark_closed();
                guard.retire_socket_bounded().await;
                drop(guard);
                portal.mark_closed_and_unpin();
                Err(PostgresError::Operational(
                    "cancelled ArrowPortalStream::close timed out while rolling back portal"
                        .to_string(),
                ))
            }
            Ok(res) => {
                if cancelled || res.is_err() {
                    guard.connection_mut().mark_closed();
                    guard.retire_socket_bounded().await;
                }
                drop(guard);
                portal.mark_closed_and_unpin();
                res
            }
        }
    }

    fn force_mark_closed_and_clear(&mut self, mark_exhausted: bool) {
        self.builder = None;
        if mark_exhausted {
            self.exhausted.store(true, Ordering::Release);
        }
        self.closed.store(true, Ordering::Release);
        if let Some(mut portal) = self.portal.take() {
            portal.in_flight_execute = false;
            if mark_exhausted {
                portal.exhausted.store(true, Ordering::Release);
            }
            portal.mark_closed_and_unpin();
        }
    }
}

impl Drop for ArrowPortalStream {
    fn drop(&mut self) {
        self.builder = None;
        let Some(mut portal) = self.portal.take() else {
            return;
        };
        if portal.is_closed() {
            return;
        }
        if !portal.in_flight_execute {
            drop(portal);
            return;
        }

        portal.in_flight_execute = false;
        portal.closed.store(true, Ordering::Release);
        self.closed.store(true, Ordering::Release);

        let session = Arc::clone(&portal.session);
        let portal_name = portal.portal_name.clone();
        let scope = portal.scope.clone();
        let had_caller_ambient = matches!(scope.kind, TransactionScopeKind::NestedSavepoint { .. });
        let op_gen = session.reserve_operation_generation();
        session.begin_portal_drop_cleanup(&portal_name, scope.owner);

        let cleanup = async move {
            let connect_timeout = session.config().connect_timeout;
            match session
                .acquire_portal_operation_with_generation(
                    Some(op_gen),
                    scope.owner,
                    &portal_name,
                    had_caller_ambient,
                )
                .await
            {
                Ok((mut guard, _)) => {
                    let dl = Instant::now() + connect_timeout;
                    let _ = session.fenced_cancel_handle(op_gen).cancel_until(dl).await;
                    if !guard.connection_mut().is_closed() && Instant::now() < dl {
                        let _ = guard
                            .connection_mut()
                            .drain_to_ready_for_query_until(Some(dl))
                            .await;
                    }
                    guard.connection_mut().mark_closed();
                    guard.retire_socket_bounded().await;
                }
                Err(_) => {
                    session.unreserve_operation_generation(op_gen);
                }
            }
            session
                .finish_portal_drop_cleanup(&portal_name, scope.owner)
                .await;
        };
        if let Ok(handle) = tokio::runtime::Handle::try_current() {
            handle.spawn(cleanup);
        } else {
            vertebra_db::py_async::db_runtime_handle().spawn(cleanup);
        }
    }
}

async fn drive_arrow_portal_step_on_conn(
    conn: &mut PostgresConnection,
    portal: &mut Portal,
    builder: &mut PostgresArrowBatchBuilder,
    batch_size: i32,
    col_names: &[String],
) -> Result<ArrowStepOutcome, PostgresError> {
    let portal_name = portal.portal_name.clone();
    let portal_scope = portal.scope.clone();

    loop {
        if !portal.in_flight_execute {
            send_portal_execute_on_conn(conn, &portal_name, batch_size).await?;
            portal.in_flight_execute = true;
        }

        let item = read_next_portal_wire_item_on_conn(
            conn,
            &portal.columns,
            &portal.codec_context,
            &portal.type_catalog,
        )
        .await?;

        match item {
            WirePortalItem::Row(pg_row) => match builder.append_pg_row(&pg_row) {
                Ok(Some(batch)) => {
                    if builder.buffered_rows() > 0 {
                        let out = serialize_record_batch_to_shm(&batch, col_names)?;
                        return Ok(ArrowStepOutcome::SuspendedOrMidExecuteBatch(out));
                    }
                    match finalize_full_batch_terminal_on_conn(conn, &portal_name, &portal_scope)
                        .await?
                    {
                        FullBatchTerminal::Suspended => {
                            portal.in_flight_execute = false;
                            let out = serialize_record_batch_to_shm(&batch, col_names)?;
                            return Ok(ArrowStepOutcome::SuspendedOrMidExecuteBatch(out));
                        }
                        FullBatchTerminal::Completed => {
                            portal.in_flight_execute = false;
                            let out = match serialize_record_batch_to_shm(&batch, col_names) {
                                Ok(o) => o,
                                Err(err) => {
                                    let _ = close_and_rollback_portal_on_conn(
                                        conn,
                                        &portal_name,
                                        &portal_scope,
                                        true,
                                    )
                                    .await;
                                    return Ok(ArrowStepOutcome::ServerError(err));
                                }
                            };
                            finish_completed_portal_on_conn(conn, &portal_name, &portal_scope)
                                .await?;
                            return Ok(ArrowStepOutcome::CompletedWithBatch(out));
                        }
                        FullBatchTerminal::ServerError(srv_err) => {
                            portal.in_flight_execute = false;
                            let _ = close_and_rollback_portal_on_conn(
                                conn,
                                &portal_name,
                                &portal_scope,
                                false,
                            )
                            .await;
                            return Ok(ArrowStepOutcome::ServerError(srv_err));
                        }
                    }
                }
                Ok(None) => {}
                Err(data_err) => {
                    return Ok(ArrowStepOutcome::RowBuildError(data_err));
                }
            },
            WirePortalItem::DecodeError(decode_err) => {
                return Ok(ArrowStepOutcome::RowBuildError(decode_err));
            }
            WirePortalItem::Suspended => {
                drain_until_ready_for_query(conn).await?;
                portal.in_flight_execute = false;
                if let Some(batch) = builder.flush_batch()? {
                    let out = serialize_record_batch_to_shm(&batch, col_names)?;
                    return Ok(ArrowStepOutcome::SuspendedOrMidExecuteBatch(out));
                }
            }
            WirePortalItem::Complete => {
                drain_until_ready_for_query(conn).await?;
                portal.in_flight_execute = false;
                let maybe_out = match builder.flush_batch()? {
                    Some(batch) => match serialize_record_batch_to_shm(&batch, col_names) {
                        Ok(o) => Some(o),
                        Err(err) => {
                            let _ = close_and_rollback_portal_on_conn(
                                conn,
                                &portal_name,
                                &portal_scope,
                                true,
                            )
                            .await;
                            return Ok(ArrowStepOutcome::ServerError(err));
                        }
                    },
                    None => None,
                };
                finish_completed_portal_on_conn(conn, &portal_name, &portal_scope).await?;
                return match maybe_out {
                    Some(out) => Ok(ArrowStepOutcome::CompletedWithBatch(out)),
                    None => Ok(ArrowStepOutcome::CompletedEmpty),
                };
            }
            WirePortalItem::ServerError(srv_err) => {
                let _ = drain_until_ready_for_query(conn).await;
                portal.in_flight_execute = false;
                let _ = close_and_rollback_portal_on_conn(conn, &portal_name, &portal_scope, false)
                    .await;
                return Ok(ArrowStepOutcome::ServerError(srv_err));
            }
        }
    }
}

enum FullBatchTerminal {
    Suspended,
    Completed,
    ServerError(PostgresError),
}

async fn finalize_full_batch_terminal_on_conn(
    conn: &mut PostgresConnection,
    _portal_name: &str,
    _portal_scope: &TransactionScope,
) -> Result<FullBatchTerminal, PostgresError> {
    loop {
        let msg = read_message(&mut conn.stream, &mut conn.read_buf, None).await?;
        match msg {
            Message::PortalSuspended => {
                drain_until_ready_for_query(conn).await?;
                return Ok(FullBatchTerminal::Suspended);
            }
            Message::CommandComplete(body) => {
                let tag = body.tag().map_err(|e| {
                    PostgresError::Protocol(format!("invalid Portal CommandComplete UTF-8: {e}"))
                })?;
                let _ = parse_command_tag_affected_rows(tag)?;
                drain_until_ready_for_query(conn).await?;
                return Ok(FullBatchTerminal::Completed);
            }
            Message::EmptyQueryResponse => {
                drain_until_ready_for_query(conn).await?;
                return Ok(FullBatchTerminal::Completed);
            }
            Message::ErrorResponse(body) => {
                let srv = parse_error_response(&body)?;
                let _ = drain_until_ready_for_query(conn).await;
                return Ok(FullBatchTerminal::ServerError(PostgresError::Server(srv)));
            }
            Message::NoticeResponse(_) => {}
            Message::ParameterStatus(body) => {
                conn.handle_parameter_status_frame(&body)?;
            }
            Message::NotificationResponse(body) => {
                conn.handle_notification_frame(&body)?;
            }
            other => {
                return Err(PostgresError::Protocol(format!(
                    "unexpected backend frame after max_rows portal batch: {}",
                    message_debug_name(&other)
                )));
            }
        }
    }
}

async fn send_portal_execute_on_conn(
    conn: &mut PostgresConnection,
    portal_name: &str,
    max_rows: i32,
) -> Result<(), PostgresError> {
    conn.write_buf.clear();
    frontend::execute(portal_name, max_rows, &mut conn.write_buf)
        .map_err(|e| PostgresError::Protocol(format!("failed to encode Execute frame: {e}")))?;
    frontend::sync(&mut conn.write_buf);
    conn.set_exchange_state(ExchangeState::InExtendedExchange);
    let write_res = conn.stream.write_all(&conn.write_buf).await.map_err(|err| {
        PostgresError::Transport(format!("ArrowPortalStream Execute write failed: {err}"))
    });
    conn.write_buf.clear();
    conn.close_on_err(write_res)?;
    let flush_res = conn.stream.flush().await.map_err(|err| {
        PostgresError::Transport(format!("ArrowPortalStream Execute flush failed: {err}"))
    });
    conn.close_on_err(flush_res)?;
    Ok(())
}

async fn read_next_portal_wire_item_on_conn(
    conn: &mut PostgresConnection,
    columns: &[Column],
    codec_context: &CodecContext,
    type_catalog: &TypeCatalog,
) -> Result<WirePortalItem, PostgresError> {
    loop {
        let msg = read_message(&mut conn.stream, &mut conn.read_buf, None).await?;
        match msg {
            Message::DataRow(body) => {
                let buffer = body.buffer();
                let mut ranges = body.ranges();
                let mut row = Vec::with_capacity(columns.len());
                let mut idx = 0usize;
                let mut decode_err: Option<PostgresError> = None;

                while let Some(range_opt) = ranges.next().map_err(|e| {
                    PostgresError::Protocol(format!("malformed Portal DataRow range: {e}"))
                })? {
                    let Some(col) = columns.get(idx) else {
                        return Err(PostgresError::Protocol(format!(
                            "Portal DataRow field count exceeds column count {}",
                            columns.len()
                        )));
                    };
                    let raw_slice = range_opt.map(|r| &buffer[r]);
                    match decode_value_with_catalog(
                        col.type_oid,
                        col.format,
                        raw_slice,
                        codec_context,
                        type_catalog,
                    ) {
                        Ok(val) => row.push(val),
                        Err(err) => {
                            decode_err = Some(err);
                            break;
                        }
                    }
                    idx += 1;
                }
                if let Some(err) = decode_err {
                    return Ok(WirePortalItem::DecodeError(err));
                }
                if idx != columns.len() {
                    return Err(PostgresError::Protocol(format!(
                        "Portal DataRow field count {idx} does not match column count {}",
                        columns.len()
                    )));
                }
                return Ok(WirePortalItem::Row(row));
            }
            Message::PortalSuspended => return Ok(WirePortalItem::Suspended),
            Message::CommandComplete(body) => {
                let tag = body.tag().map_err(|e| {
                    PostgresError::Protocol(format!("invalid Portal CommandComplete UTF-8: {e}"))
                })?;
                let _ = parse_command_tag_affected_rows(tag)?;
                return Ok(WirePortalItem::Complete);
            }
            Message::EmptyQueryResponse => return Ok(WirePortalItem::Complete),
            Message::ErrorResponse(body) => {
                let srv = parse_error_response(&body)?;
                return Ok(WirePortalItem::ServerError(PostgresError::Server(srv)));
            }
            Message::NoticeResponse(_) => {}
            Message::ParameterStatus(body) => {
                conn.handle_parameter_status_frame(&body)?;
            }
            Message::NotificationResponse(body) => {
                conn.handle_notification_frame(&body)?;
            }
            other => {
                return Err(PostgresError::Protocol(format!(
                    "unexpected backend frame during ArrowPortalStream Execute: {}",
                    message_debug_name(&other)
                )));
            }
        }
    }
}

fn serialize_record_batch_to_shm(
    batch: &RecordBatch,
    col_names: &[String],
) -> Result<ArrowOutput, PostgresError> {
    let mut writer = PostgresArrowIpcWriter::try_new(
        batch.schema(),
        col_names.to_vec(),
        ArrowStorageMode::AlwaysShm,
        usize::MAX,
    )?;
    writer.write_batch(batch)?;
    writer.finish()
}
