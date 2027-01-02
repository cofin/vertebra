use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::task::{Context, Poll};

use arrow_array::RecordBatch;
use arrow_schema::{Schema, SchemaRef};
use fallible_iterator::FallibleIterator;
use postgres_protocol::message::backend::Message;
use postgres_protocol::message::frontend;
use tokio::io::AsyncWriteExt;
use tokio::sync::mpsc;
use tokio::time::Instant;
use vertebra_db::{
    ArrowStreamSource, BoxFuture, CancelHandle, ChannelArrowStreamSource, TransportError,
    VecArrowStreamSource,
};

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
    SuspendedOrMidExecuteBatch(RecordBatch),
    CompletedWithBatch(RecordBatch),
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

    /// Return an out-of-band [`CancelHandle`] targeting the pinned session, if the stream is open.
    pub fn cancel_handle(&self) -> Option<Arc<dyn CancelHandle>> {
        self.session()
            .map(|session| Arc::new(session.postgres_cancel_handle()) as Arc<dyn CancelHandle>)
    }

    #[cfg(feature = "pyo3")]
    pub(crate) fn portal_identity(&self) -> Option<(String, TransactionOwner)> {
        self.portal
            .as_ref()
            .filter(|p| !p.is_closed())
            .map(|p| (p.portal_name.clone(), p.scope.owner))
    }

    /// Advance the portal incrementally and yield the next Arrow [`RecordBatch`] directly in
    /// memory without shared-memory serialization, returning `Ok(None)` when the portal completes.
    pub async fn next_record_batch(&mut self) -> Result<Option<RecordBatch>, PostgresError> {
        if self.is_exhausted() {
            return Ok(None);
        }
        let Some(session) = self.session().cloned() else {
            return Err(PostgresError::Interface(
                "cannot fetch from a closed Arrow portal stream".to_string(),
            ));
        };
        let op_gen = session.reserve_operation_generation();
        self.next_record_batch_with_generation(op_gen).await
    }

    /// Generation-fenced implementation of [`ArrowPortalStream::next_record_batch`].
    pub(crate) async fn next_record_batch_with_generation(
        &mut self,
        op_gen: OperationGeneration,
    ) -> Result<Option<RecordBatch>, PostgresError> {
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

        let timed_res = {
            let conn = guard.connection_mut();
            let portal = self.portal.as_mut().expect("checked portal present");
            let builder = self.builder.as_mut().expect("checked builder present");
            let step_fut = drive_arrow_portal_step_on_conn(conn, portal, builder, batch_size);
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
            Ok(Ok(ArrowStepOutcome::SuspendedOrMidExecuteBatch(batch))) => {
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
                Ok(Some(batch))
            }
            Ok(Ok(ArrowStepOutcome::CompletedWithBatch(batch))) => {
                if cancelled {
                    guard.connection_mut().mark_closed();
                    guard.retire_socket_bounded().await;
                }
                drop(guard);
                self.force_mark_closed_and_clear(true);
                Ok(Some(batch))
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
        let Some(batch) = self.next_record_batch_with_generation(op_gen).await? else {
            return Ok(None);
        };
        match serialize_record_batch_to_shm(&batch, &self.column_names) {
            Ok(out) => Ok(Some(out)),
            Err(err) => {
                let _ = self.close().await;
                Err(err)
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
            vertebra_db::runtime::db_runtime_handle().spawn(cleanup);
        }
    }
}

async fn drive_arrow_portal_step_on_conn(
    conn: &mut PostgresConnection,
    portal: &mut Portal,
    builder: &mut PostgresArrowBatchBuilder,
    batch_size: i32,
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
                        return Ok(ArrowStepOutcome::SuspendedOrMidExecuteBatch(batch));
                    }
                    match finalize_full_batch_terminal_on_conn(conn, &portal_name, &portal_scope)
                        .await?
                    {
                        FullBatchTerminal::Suspended => {
                            portal.in_flight_execute = false;
                            return Ok(ArrowStepOutcome::SuspendedOrMidExecuteBatch(batch));
                        }
                        FullBatchTerminal::Completed => {
                            portal.in_flight_execute = false;
                            finish_completed_portal_on_conn(conn, &portal_name, &portal_scope)
                                .await?;
                            return Ok(ArrowStepOutcome::CompletedWithBatch(batch));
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
                    return Ok(ArrowStepOutcome::SuspendedOrMidExecuteBatch(batch));
                }
            }
            WirePortalItem::Complete => {
                drain_until_ready_for_query(conn).await?;
                portal.in_flight_execute = false;
                let maybe_batch = builder.flush_batch()?;
                finish_completed_portal_on_conn(conn, &portal_name, &portal_scope).await?;
                return match maybe_batch {
                    Some(batch) => Ok(ArrowStepOutcome::CompletedWithBatch(batch)),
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

/// Map a [`PostgresError`] onto a canonical [`TransportError`] without panicking.
#[must_use]
pub fn postgres_error_to_transport(err: PostgresError) -> TransportError {
    match err {
        PostgresError::Server(srv) if srv.sqlstate == "57014" => TransportError::Cancelled,
        PostgresError::Server(srv) if srv.sqlstate == "08006" => TransportError::Closed,
        PostgresError::Operational(ref msg) if msg.to_ascii_lowercase().contains("cancel") => {
            TransportError::Cancelled
        }
        PostgresError::Config(msg)
        | PostgresError::Interface(msg)
        | PostgresError::Data(msg)
        | PostgresError::UnsupportedAuth(msg)
        | PostgresError::UnsupportedFeature(msg) => TransportError::InvalidConfig(msg),
        PostgresError::Transport(msg) => {
            let lower = msg.to_ascii_lowercase();
            if lower.contains("closed") || lower.contains("eof") {
                TransportError::Closed
            } else {
                TransportError::Io(std::io::Error::other(msg))
            }
        }
        PostgresError::AfterCompletion { source, .. }
        | PostgresError::PipelineValidation { source, .. } => postgres_error_to_transport(*source),
        PostgresError::PipelineAborted(fail) => postgres_error_to_transport(fail.first_error),
        other => TransportError::Io(std::io::Error::other(other.to_string())),
    }
}

/// Stream-scoped [`CancelHandle`] that fences cancellation to a single [`PostgresArrowStream`]
/// lifetime so between-batch cancel is never dropped and a retained handle cannot cancel a later
/// unrelated query on the reused session.
struct PostgresPortalCancelHandle {
    cancelled: Arc<AtomicBool>,
    stream_closed: Arc<AtomicBool>,
    portal_closed: Arc<AtomicBool>,
    inner: Arc<dyn CancelHandle>,
}

impl CancelHandle for PostgresPortalCancelHandle {
    fn cancel(&self) -> BoxFuture<'_, Result<(), TransportError>> {
        self.cancelled.store(true, Ordering::SeqCst);
        if self.stream_closed.load(Ordering::Acquire) || self.portal_closed.load(Ordering::Acquire)
        {
            return Box::pin(async { Ok(()) });
        }
        Box::pin(async move { self.inner.cancel().await })
    }
}

type PortalFetchResult = Result<Option<RecordBatch>, PostgresError>;
type PortalFetchFuture = BoxFuture<'static, (Box<ArrowPortalStream>, PortalFetchResult)>;

enum PortalFetchState {
    Idle(Box<ArrowPortalStream>),
    Fetching(PortalFetchFuture),
    Exhausted,
}

enum PostgresArrowStreamInner {
    Portal {
        state: PortalFetchState,
        cancelled: Arc<AtomicBool>,
        stream_closed: Arc<AtomicBool>,
    },
    Channel(ChannelArrowStreamSource),
    Batches(VecArrowStreamSource),
}

/// Pure-Rust [`ArrowStreamSource`] for PostgreSQL yielding Arrow [`RecordBatch`]es directly from
/// an [`ArrowPortalStream`], bounded channel, or pre-decoded rows without SHM round-trips.
pub struct PostgresArrowStream {
    schema: SchemaRef,
    cancel: Option<Arc<dyn CancelHandle>>,
    inner: PostgresArrowStreamInner,
}

impl Drop for PostgresArrowStream {
    fn drop(&mut self) {
        if let PostgresArrowStreamInner::Portal { stream_closed, .. } = &self.inner {
            stream_closed.store(true, Ordering::Release);
        }
    }
}

impl std::fmt::Debug for PostgresArrowStream {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let kind = match &self.inner {
            PostgresArrowStreamInner::Portal { .. } => "portal",
            PostgresArrowStreamInner::Channel(_) => "channel",
            PostgresArrowStreamInner::Batches(_) => "batches",
        };
        f.debug_struct("PostgresArrowStream")
            .field("kind", &kind)
            .field("columns", &self.schema.fields().len())
            .field("has_cancel", &self.cancel.is_some())
            .finish()
    }
}

impl PostgresArrowStream {
    /// Wrap a live [`ArrowPortalStream`], exposing a stream-fenced [`CancelHandle`] and pulling
    /// Arrow [`RecordBatch`] values directly without SHM serialization.
    #[must_use]
    pub fn from_portal(portal: ArrowPortalStream) -> Self {
        let schema = Arc::clone(portal.schema());
        let (_exhausted, portal_closed) = portal.status_flags();
        let cancelled = Arc::new(AtomicBool::new(false));
        let already_done = portal.is_exhausted() || portal.is_closed();
        let stream_closed = Arc::new(AtomicBool::new(already_done));
        let cancel = portal.cancel_handle().map(|inner| {
            Arc::new(PostgresPortalCancelHandle {
                cancelled: Arc::clone(&cancelled),
                stream_closed: Arc::clone(&stream_closed),
                portal_closed,
                inner,
            }) as Arc<dyn CancelHandle>
        });
        let state = if already_done {
            PortalFetchState::Exhausted
        } else {
            PortalFetchState::Idle(Box::new(portal))
        };
        Self {
            schema,
            cancel,
            inner: PostgresArrowStreamInner::Portal {
                state,
                cancelled,
                stream_closed,
            },
        }
    }

    /// Wrap a bounded `tokio::sync::mpsc::Receiver` paired with an optional [`CancelHandle`].
    #[must_use]
    pub fn from_channel(
        schema: SchemaRef,
        rx: mpsc::Receiver<Result<RecordBatch, TransportError>>,
        cancel: Option<Arc<dyn CancelHandle>>,
    ) -> Self {
        let source = ChannelArrowStreamSource::new(Arc::clone(&schema), rx, None);
        Self {
            schema,
            cancel,
            inner: PostgresArrowStreamInner::Channel(source),
        }
    }

    /// Wrap pre-decoded [`RecordBatch`]es under a declared `schema`, preserving `schema()` even
    /// when `batches` is empty.
    #[must_use]
    pub fn from_batches(
        schema: SchemaRef,
        batches: Vec<RecordBatch>,
        cancel: Option<Arc<dyn CancelHandle>>,
    ) -> Self {
        let source = VecArrowStreamSource::new(Arc::clone(&schema), batches);
        Self {
            schema,
            cancel,
            inner: PostgresArrowStreamInner::Batches(source),
        }
    }

    /// Encode decoded PostgreSQL `columns` and `rows` into bounded [`RecordBatch`] chunks using
    /// [`PostgresArrowBatchBuilder`], preserving the full PostgreSQL Arrow schema on zero rows.
    pub fn from_rows(
        columns: &[Column],
        type_catalog: &TypeCatalog,
        rows: &[Vec<PgValue>],
        batch_size: usize,
        cancel: Option<Arc<dyn CancelHandle>>,
    ) -> Result<Self, PostgresError> {
        let mut builder = PostgresArrowBatchBuilder::try_new(
            columns,
            type_catalog,
            batch_size.max(1),
            DEFAULT_ARROW_BATCH_BYTES,
        )?;
        let schema = Arc::clone(builder.schema());
        let mut batches = Vec::new();
        for row in rows {
            if let Some(batch) = builder.append_pg_row(row)? {
                batches.push(batch);
            }
        }
        if let Some(tail) = builder.flush_batch()? {
            batches.push(tail);
        }
        Ok(Self::from_batches(schema, batches, cancel))
    }

    /// Attach or replace the stream's out-of-band [`CancelHandle`].
    #[must_use]
    pub fn with_cancel(mut self, cancel: Arc<dyn CancelHandle>) -> Self {
        self.cancel = Some(cancel);
        self
    }
}

impl From<ArrowPortalStream> for PostgresArrowStream {
    fn from(portal: ArrowPortalStream) -> Self {
        Self::from_portal(portal)
    }
}

impl ArrowStreamSource for PostgresArrowStream {
    fn schema(&self) -> SchemaRef {
        Arc::clone(&self.schema)
    }

    fn poll_next_batch(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Result<RecordBatch, TransportError>>> {
        match &mut self.inner {
            PostgresArrowStreamInner::Channel(source) => Pin::new(source).poll_next_batch(cx),
            PostgresArrowStreamInner::Batches(source) => Pin::new(source).poll_next_batch(cx),
            PostgresArrowStreamInner::Portal {
                state,
                cancelled,
                stream_closed,
            } => loop {
                match state {
                    PortalFetchState::Exhausted => return Poll::Ready(None),
                    PortalFetchState::Idle(_) => {
                        if cancelled.load(Ordering::Acquire) {
                            stream_closed.store(true, Ordering::Release);
                            *state = PortalFetchState::Exhausted;
                            return Poll::Ready(Some(Err(TransportError::Cancelled)));
                        }
                        let PortalFetchState::Idle(mut portal) =
                            std::mem::replace(state, PortalFetchState::Exhausted)
                        else {
                            unreachable!("matched Idle state");
                        };
                        let fut: PortalFetchFuture = Box::pin(async move {
                            let res = portal.next_record_batch().await;
                            (portal, res)
                        });
                        *state = PortalFetchState::Fetching(fut);
                    }
                    PortalFetchState::Fetching(fut) => match fut.as_mut().poll(cx) {
                        Poll::Pending => return Poll::Pending,
                        Poll::Ready((portal, Ok(Some(batch)))) => {
                            if portal.is_exhausted() || portal.is_closed() {
                                stream_closed.store(true, Ordering::Release);
                                *state = PortalFetchState::Exhausted;
                            } else {
                                *state = PortalFetchState::Idle(portal);
                            }
                            return Poll::Ready(Some(Ok(batch)));
                        }
                        Poll::Ready((_portal, Ok(None))) => {
                            stream_closed.store(true, Ordering::Release);
                            *state = PortalFetchState::Exhausted;
                            return Poll::Ready(None);
                        }
                        Poll::Ready((_portal, Err(err))) => {
                            stream_closed.store(true, Ordering::Release);
                            *state = PortalFetchState::Exhausted;
                            return Poll::Ready(Some(Err(postgres_error_to_transport(err))));
                        }
                    },
                }
            },
        }
    }

    fn cancel_handle(&self) -> Option<Arc<dyn CancelHandle>> {
        self.cancel.as_ref().map(Arc::clone)
    }
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicBool, Ordering};

    use arrow_array::{Array, Int64Array, StringArray};
    use arrow_schema::DataType;
    use vertebra_db::ArrowStreamSourceExt;

    use super::*;
    use crate::arrow::POSTGRES_ARROW_VERSION_KEY;
    use crate::codecs::{INT8_OID, TEXT_OID};
    use crate::config::{PostgresConfig, RawPostgresOptions};
    use crate::errors::ServerError;
    use crate::result::Format;

    struct FlagCancelHandle {
        cancelled: Arc<AtomicBool>,
    }

    impl CancelHandle for FlagCancelHandle {
        fn cancel(&self) -> BoxFuture<'_, Result<(), TransportError>> {
            self.cancelled.store(true, Ordering::SeqCst);
            Box::pin(async { Ok(()) })
        }
    }

    fn sample_columns() -> Vec<Column> {
        vec![
            Column {
                name: "id".to_string(),
                type_oid: INT8_OID,
                format: Format::Binary,
                type_modifier: -1,
                table_oid: 0,
                attribute_number: 1,
            },
            Column {
                name: "label".to_string(),
                type_oid: TEXT_OID,
                format: Format::Text,
                type_modifier: -1,
                table_oid: 0,
                attribute_number: 2,
            },
        ]
    }

    fn assert_send_unpin<T: ArrowStreamSource + Send + Unpin>() {}

    #[tokio::test]
    async fn postgres_arrow_stream_multi_batch_and_schema() {
        assert_send_unpin::<PostgresArrowStream>();

        let columns = sample_columns();
        let catalog = TypeCatalog::default();
        let rows = vec![
            vec![PgValue::Int8(10), PgValue::Text("alpha".to_string())],
            vec![PgValue::Int8(20), PgValue::Null],
            vec![PgValue::Int8(30), PgValue::Text("gamma".to_string())],
        ];

        let mut stream =
            PostgresArrowStream::from_rows(&columns, &catalog, &rows, 2, None).expect("from_rows");
        let schema = stream.schema();
        assert_eq!(schema.fields().len(), 2);
        assert_eq!(schema.field(0).name(), "id");
        assert_eq!(schema.field(0).data_type(), &DataType::Int64);
        assert_eq!(schema.field(1).name(), "label");
        assert_eq!(schema.field(1).data_type(), &DataType::Utf8);
        assert_eq!(
            schema
                .metadata()
                .get(POSTGRES_ARROW_VERSION_KEY)
                .map(String::as_str),
            Some("1")
        );

        let b1 = stream.next_batch().await.expect("batch 1").expect("ok");
        assert_eq!(b1.num_rows(), 2);
        let ids1 = b1
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .expect("int64");
        assert_eq!(ids1.values(), &[10, 20]);
        let labels1 = b1
            .column(1)
            .as_any()
            .downcast_ref::<StringArray>()
            .expect("utf8");
        assert_eq!(labels1.value(0), "alpha");
        assert!(labels1.is_null(1));

        let b2 = stream.next_batch().await.expect("batch 2").expect("ok");
        assert_eq!(b2.num_rows(), 1);
        let ids2 = b2
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .expect("int64");
        assert_eq!(ids2.values(), &[30]);

        assert!(stream.next_batch().await.is_none());
        assert!(stream.next_batch().await.is_none());
    }

    #[tokio::test]
    async fn postgres_arrow_stream_zero_row_preserves_schema() {
        let columns = sample_columns();
        let catalog = TypeCatalog::default();
        let mut stream =
            PostgresArrowStream::from_rows(&columns, &catalog, &[], 4, None).expect("zero rows");
        let schema = stream.schema();
        assert_eq!(schema.fields().len(), 2);
        assert_eq!(schema.field(0).name(), "id");
        assert_eq!(schema.field(1).name(), "label");
        assert!(stream.next_batch().await.is_none());
        assert_eq!(stream.schema(), schema);
    }

    #[tokio::test]
    async fn postgres_arrow_stream_channel_cancel_and_error_mapping() {
        let columns = sample_columns();
        let catalog = TypeCatalog::default();
        let base = PostgresArrowStream::from_rows(&columns, &catalog, &[], 2, None).unwrap();
        let schema = base.schema();

        let cfg =
            PostgresConfig::validate(RawPostgresOptions::new("127.0.0.1", "postgres", "postgres"))
                .expect("config");
        let session = SessionHandle::from_config(cfg);
        let pg_cancel: Arc<dyn CancelHandle> = Arc::new(session.postgres_cancel_handle());
        pg_cancel.cancel().await.expect("idle session cancel");

        let cancelled = Arc::new(AtomicBool::new(false));
        let flag_cancel: Arc<dyn CancelHandle> = Arc::new(FlagCancelHandle {
            cancelled: Arc::clone(&cancelled),
        });

        let (tx, rx) = mpsc::channel(2);
        let mut stream: Box<dyn ArrowStreamSource> = Box::new(PostgresArrowStream::from_channel(
            Arc::clone(&schema),
            rx,
            Some(flag_cancel),
        ));
        assert_eq!(stream.schema(), schema);
        stream
            .cancel_handle()
            .expect("cancel handle")
            .cancel()
            .await
            .expect("cancel");
        assert!(cancelled.load(Ordering::SeqCst));

        tx.send(Err(postgres_error_to_transport(PostgresError::Server(
            ServerError {
                severity: "ERROR".to_string(),
                sqlstate: "57014".to_string(),
                message: "canceling statement due to user request".to_string(),
                diagnostics: Vec::new(),
            },
        ))))
        .await
        .unwrap();
        drop(tx);

        let err = stream.next_batch().await.unwrap().unwrap_err();
        assert!(matches!(err, TransportError::Cancelled));
        assert_eq!(err.sqlstate(), Some("57014"));

        assert!(matches!(
            postgres_error_to_transport(PostgresError::Operational(
                "Arrow portal stream was cancelled".to_string()
            )),
            TransportError::Cancelled
        ));
        assert!(matches!(
            postgres_error_to_transport(PostgresError::Transport(
                "unexpected EOF: connection closed".to_string()
            )),
            TransportError::Closed
        ));
        assert!(matches!(
            postgres_error_to_transport(PostgresError::Transport("broken socket".to_string())),
            TransportError::Io(_)
        ));
        assert!(matches!(
            postgres_error_to_transport(PostgresError::Data("bad column schema".to_string())),
            TransportError::InvalidConfig(_)
        ));
    }

    #[tokio::test]
    async fn portal_cancel_handle_records_cancel_and_fences_after_stream_or_portal_close() {
        let inner_calls = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        struct CountingCancel {
            calls: Arc<std::sync::atomic::AtomicUsize>,
        }
        impl CancelHandle for CountingCancel {
            fn cancel(&self) -> BoxFuture<'_, Result<(), TransportError>> {
                self.calls.fetch_add(1, Ordering::SeqCst);
                Box::pin(async { Ok(()) })
            }
        }

        let cancelled = Arc::new(AtomicBool::new(false));
        let stream_closed = Arc::new(AtomicBool::new(false));
        let portal_closed = Arc::new(AtomicBool::new(false));
        let handle = PostgresPortalCancelHandle {
            cancelled: Arc::clone(&cancelled),
            stream_closed: Arc::clone(&stream_closed),
            portal_closed: Arc::clone(&portal_closed),
            inner: Arc::new(CountingCancel {
                calls: Arc::clone(&inner_calls),
            }),
        };

        handle.cancel().await.expect("open portal cancel");
        assert!(cancelled.load(Ordering::Acquire));
        assert_eq!(inner_calls.load(Ordering::SeqCst), 1);

        // Once the wrapper stream closes/drops, a retained cancel handle must NOT touch the reused session
        // even before the underlying portal finishes closing.
        stream_closed.store(true, Ordering::Release);
        handle.cancel().await.expect("closed stream cancel");
        assert_eq!(inner_calls.load(Ordering::SeqCst), 1);

        // Likewise, if the underlying portal closes itself while stream_closed is false, cancel is fenced.
        stream_closed.store(false, Ordering::Release);
        portal_closed.store(true, Ordering::Release);
        handle.cancel().await.expect("closed portal cancel");
        assert_eq!(inner_calls.load(Ordering::SeqCst), 1);
    }

    fn make_pinned_arrow_portal(
        portal_name: &str,
        in_flight_execute: bool,
    ) -> (Arc<SessionHandle>, ArrowPortalStream, Arc<AtomicBool>) {
        let cfg =
            PostgresConfig::validate(RawPostgresOptions::new("127.0.0.1", "postgres", "postgres"))
                .expect("config");
        let session = Arc::new(SessionHandle::from_config(cfg));
        let owner = TransactionOwner::new(1, 0);
        session.pin_portal_for_test(owner, portal_name);

        let columns = sample_columns();
        let catalog = TypeCatalog::default();
        let builder =
            PostgresArrowBatchBuilder::try_new(&columns, &catalog, 8, DEFAULT_ARROW_BATCH_BYTES)
                .expect("builder");
        let schema = Arc::clone(builder.schema());
        let column_names = columns.iter().map(|c| c.name.clone()).collect();
        let mut portal = Portal::new(
            Arc::clone(&session),
            portal_name.to_string(),
            0,
            TransactionScope::new(owner, TransactionScopeKind::ExplicitTransaction),
            columns,
            Arc::new(CodecContext::default()),
            catalog,
            DEFAULT_ARROW_BATCH_BYTES,
        );
        portal.in_flight_execute = in_flight_execute;
        let (exhausted, closed) = portal.status_flags();
        let arrow_portal = ArrowPortalStream {
            portal: Some(portal),
            builder: Some(builder),
            schema,
            column_names,
            batch_size: 8,
            exhausted,
            closed: Arc::clone(&closed),
        };
        (session, arrow_portal, closed)
    }

    #[tokio::test]
    async fn from_portal_early_drop_runs_portal_cleanup_and_unpins_session() {
        for (portal_name, in_flight) in [
            ("vtb_p_early_drop_idle", false),
            ("vtb_p_early_drop_inflight", true),
        ] {
            let (session, arrow_portal, portal_closed) =
                make_pinned_arrow_portal(portal_name, in_flight);
            let stream = PostgresArrowStream::from_portal(arrow_portal);
            let cancel = stream.cancel_handle().expect("portal cancel handle");

            assert!(!portal_closed.load(Ordering::Acquire));
            assert_eq!(session.portal_pin_state_for_test(), (true, false));
            assert!(
                session.ensure_ordinary_reservable().is_err(),
                "active portal must pin session before drop"
            );

            drop(stream);

            // Both ArrowPortalStream::drop and Portal::drop mark portal_closed and call
            // begin_portal_drop_cleanup synchronously; pre-setting portal_closed in
            // PostgresArrowStream::drop would skip Portal::drop and leave active_portal wedged.
            assert!(portal_closed.load(Ordering::Acquire));
            tokio::time::timeout(
                std::time::Duration::from_secs(5),
                session.wait_portal_cleanup_for_test(),
            )
            .await
            .expect("portal drop cleanup must unpin session without hanging");

            assert_eq!(session.portal_pin_state_for_test(), (false, false));
            assert!(
                session.ensure_ordinary_reservable().is_ok(),
                "session must be unpinned and reusable after early drop"
            );
            cancel
                .cancel()
                .await
                .expect("fenced cancel after drop must succeed as no-op");
        }
    }

    #[tokio::test]
    async fn from_portal_between_batch_cancel_runs_portal_cleanup_and_unpins_session() {
        let (session, arrow_portal, portal_closed) =
            make_pinned_arrow_portal("vtb_p_cancel_between_batches", false);
        let mut stream = PostgresArrowStream::from_portal(arrow_portal);
        let cancel = stream.cancel_handle().expect("portal cancel handle");

        assert!(!portal_closed.load(Ordering::Acquire));
        assert_eq!(session.portal_pin_state_for_test(), (true, false));
        assert!(session.ensure_ordinary_reservable().is_err());

        cancel.cancel().await.expect("between-batch cancel");
        let err = stream
            .next_batch()
            .await
            .expect("cancelled batch item")
            .unwrap_err();
        assert!(matches!(err, TransportError::Cancelled));

        // Dropping the idle Box<ArrowPortalStream> during cancel transition must trigger
        // Portal::drop cleanup and unpin the session.
        assert!(portal_closed.load(Ordering::Acquire));
        tokio::time::timeout(
            std::time::Duration::from_secs(5),
            session.wait_portal_cleanup_for_test(),
        )
        .await
        .expect("portal cleanup after between-batch cancel must unpin session");

        assert_eq!(session.portal_pin_state_for_test(), (false, false));
        assert!(session.ensure_ordinary_reservable().is_ok());
        assert!(stream.next_batch().await.is_none());
    }
}
