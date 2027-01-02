use std::sync::Arc;

use fallible_iterator::FallibleIterator;
use postgres_protocol::message::backend::{DataRowBody, Message};
use postgres_protocol::message::frontend;
use tokio::io::AsyncWriteExt;
use tokio::time::Instant;

use crate::errors::PostgresError;
use crate::protocol::read_message;
use crate::types::TypeCatalogDiscoverExt;

use super::statements::{self, StatementKey};
use super::{CommandBudget, ExchangeState, PostgresConnection, TransactionStatus};

/// State of a cached extended query driven directly from the Python event-loop thread.
#[cfg(all(unix, feature = "pyo3"))]
pub(crate) struct LoopCachedExchange {
    pub(crate) clean_oneshot_sql: bool,
    collector: Option<crate::extended::ExtendedQueryCollector>,
    ctx: Arc<crate::codecs::CodecContext>,
    pub(crate) saw_session_change: bool,
}

/// Outcome of preparing a cached named-statement exchange for loop-driven non-blocking I/O.
#[cfg(all(unix, feature = "pyo3"))]
pub(crate) enum LoopPrepareOutcome {
    Ready {
        fd: std::os::fd::RawFd,
        exchange: Box<LoopCachedExchange>,
    },
    Fallback,
}

/// Outcome of attempting a single non-blocking write for a prepared loop-driven query.
#[cfg(all(unix, feature = "pyo3"))]
pub(crate) enum LoopWriteOutcome {
    SentAll,
    WouldBlock,
    PartialWrite,
    IoError(PostgresError),
}

/// Step result from draining socket reads inside an `asyncio` reader callback.
#[cfg(all(unix, feature = "pyo3"))]
pub(crate) enum LoopReadStep {
    Pending,
    Done(Result<crate::result::QueryResult, PostgresError>),
}

impl PostgresConnection {
    /// Execute an extended query under an RAII [`CommandBudget`].
    pub async fn query_with_deadline(
        &mut self,
        sql: &str,
        parameters: &[crate::extended::Parameter],
        parameter_oids: Option<&[u32]>,
        budget: CommandBudget,
    ) -> Result<crate::result::QueryResult, PostgresError> {
        let mut guard = self.enter_command_deadline(budget.deadline());
        guard.query(sql, parameters, parameter_oids).await
    }

    /// Execute a simple query (`'Q'`) under an RAII [`CommandBudget`].
    pub async fn simple_query_with_deadline(
        &mut self,
        sql: &str,
        budget: CommandBudget,
    ) -> Result<Vec<crate::result::QueryResult>, PostgresError> {
        let mut guard = self.enter_command_deadline(budget.deadline());
        guard.simple_query(sql).await
    }

    /// Execute a PostgreSQL Protocol 3.0 simple `Query` (`'Q'`) and drain all frames through `ReadyForQuery`.
    pub async fn simple_query(
        &mut self,
        sql: &str,
    ) -> Result<Vec<crate::result::QueryResult>, PostgresError> {
        self.ensure_idle_query_ready("simple_query", sql)?;

        let prev_unnamed = self.unnamed_statement_valid;
        self.unnamed_statement_valid = false;
        self.write_buf.clear();
        postgres_protocol::message::frontend::query(sql, &mut self.write_buf).map_err(|e| {
            PostgresError::Protocol(format!("failed to encode simple Query frame: {e}"))
        })?;

        self.standalone_cancel
            .in_exchange
            .store(true, std::sync::atomic::Ordering::Release);
        if let Err(err) = self.write_command_buf("simple_query", false).await {
            if !self.deadline_write_uncertain && !self.closed {
                self.unnamed_statement_valid = prev_unnamed;
            }
            return Err(err);
        }

        let mut collector = crate::query::SimpleQueryCollector::with_catalog(
            self.type_catalog.snapshot_for_batch(),
        );
        loop {
            let msg = self.read_command_frame().await?;

            match msg {
                Message::RowDescription(body) => {
                    if !collector.has_error() {
                        let res = collector.handle_row_description(&body, &self.parameters);
                        self.close_on_err(res)?;
                    }
                }
                Message::DataRow(body) => {
                    if !collector.has_error() {
                        self.close_on_err(collector.handle_data_row(&body))?;
                    }
                }
                Message::CommandComplete(body) => {
                    let tag = self.close_on_err(body.tag().map_err(|e| {
                        PostgresError::Protocol(format!("invalid CommandComplete tag UTF-8: {e}"))
                    }))?;
                    if is_ddl_or_session_reset_tag(tag) {
                        self.statement_descriptions.clear();
                        self.statement_cache.invalidate_all();
                    }
                    self.close_on_err(collector.handle_command_complete(tag))?;
                }
                Message::EmptyQueryResponse => {
                    self.close_on_err(collector.handle_empty_query())?;
                }
                Message::ErrorResponse(body) => {
                    let server_err =
                        self.close_on_err(crate::query::parse_error_response(&body))?;
                    collector.handle_error_response(server_err);
                }
                Message::NoticeResponse(_) => {}
                Message::ParameterStatus(body) => {
                    self.handle_parameter_status_frame(&body)?;
                }
                Message::NotificationResponse(body) => {
                    self.handle_notification_frame(&body)?;
                }
                Message::ReadyForQuery(body) => {
                    self.standalone_cancel
                        .in_exchange
                        .store(false, std::sync::atomic::Ordering::Release);
                    let status =
                        self.close_on_err(TransactionStatus::from_wire_tag(body.status()))?;
                    self.set_transaction_status_from_wire(status);
                    match collector.finish(status) {
                        Ok(results) => return Ok(results),
                        Err(err) => {
                            if matches!(
                                err,
                                PostgresError::Protocol(_) | PostgresError::Transport(_)
                            ) {
                                self.mark_closed();
                            }
                            return Err(err);
                        }
                    }
                }
                _ => {
                    self.mark_closed();
                    return Err(PostgresError::Protocol(
                        "unexpected backend message frame during simple_query".to_string(),
                    ));
                }
            }
        }
    }

    fn ensure_idle_query_ready(&self, op_name: &str, sql: &str) -> Result<(), PostgresError> {
        if self.closed {
            return Err(PostgresError::Interface(format!(
                "cannot execute {op_name} on a closed PostgresConnection"
            )));
        }
        if self.exchange_state != ExchangeState::Idle {
            return Err(PostgresError::Interface(format!(
                "cannot execute {op_name} while exchange_state is {:?}",
                self.exchange_state
            )));
        }
        if sql.as_bytes().contains(&0) {
            return Err(PostgresError::Data(
                "SQL query string cannot contain embedded NUL byte".to_string(),
            ));
        }
        Ok(())
    }

    fn negotiate_described_formats(
        &self,
        description: &crate::extended::PreparedDescription,
        resolved: &crate::metadata::ResolvedParameters,
    ) -> (
        Vec<u32>,
        Vec<crate::result::Format>,
        Vec<crate::result::Format>,
    ) {
        let effective_param_oids: Vec<u32> = resolved
            .parameter_oids
            .iter()
            .enumerate()
            .map(|(i, &oid)| {
                if oid != 0 {
                    oid
                } else {
                    description.parameter_oids.get(i).copied().unwrap_or(0)
                }
            })
            .collect();
        let param_formats: Vec<crate::result::Format> = effective_param_oids
            .iter()
            .zip(resolved.parameters.iter())
            .map(|(&oid, param)| {
                crate::metadata::param_bind_format(oid, &param.value, &self.type_catalog)
            })
            .collect();
        let result_formats: Vec<crate::result::Format> = description
            .result_columns
            .iter()
            .map(|col| crate::codecs::format_for_oid_with_catalog(col.type_oid, &self.type_catalog))
            .collect();
        (effective_param_oids, param_formats, result_formats)
    }

    fn encode_parse_describe_execute_sync(
        &mut self,
        evicted: &[String],
        stmt_name: &str,
        sql: &str,
        parameters: &[crate::extended::Parameter],
        parameter_oids: &[u32],
        param_formats: &[crate::result::Format],
        result_formats: &[crate::result::Format],
        ctx: &crate::codecs::CodecContext,
    ) -> Result<(), PostgresError> {
        self.write_buf.clear();
        for ev_name in evicted {
            frontend::close(b'S', ev_name, &mut self.write_buf).map_err(|e| {
                PostgresError::Protocol(format!("failed to encode Close(S) frame: {e}"))
            })?;
        }
        frontend::parse(
            stmt_name,
            sql,
            parameter_oids.iter().copied(),
            &mut self.write_buf,
        )
        .map_err(|e| PostgresError::Protocol(format!("failed to encode Parse frame: {e}")))?;
        frontend::describe(b'S', stmt_name, &mut self.write_buf)
            .map_err(|e| PostgresError::Protocol(format!("failed to encode Describe(S): {e}")))?;
        crate::extended::encode_bind(
            "",
            stmt_name,
            parameters,
            parameter_oids,
            param_formats,
            result_formats,
            ctx,
            &self.type_catalog,
            &mut self.write_buf,
        )?;
        frontend::describe(b'P', "", &mut self.write_buf)
            .map_err(|e| PostgresError::Protocol(format!("failed to encode Describe(P): {e}")))?;
        frontend::execute("", 0, &mut self.write_buf)
            .map_err(|e| PostgresError::Protocol(format!("failed to encode Execute frame: {e}")))?;
        frontend::close(b'P', "", &mut self.write_buf)
            .map_err(|e| PostgresError::Protocol(format!("failed to encode Close(P): {e}")))?;
        frontend::sync(&mut self.write_buf);
        Ok(())
    }

    pub(crate) fn reset_standalone_cancel_for_reuse(&self) {
        self.standalone_cancel
            .cancel_sent
            .store(false, std::sync::atomic::Ordering::Release);
    }

    pub(crate) fn in_standalone_exchange(&self) -> bool {
        self.standalone_cancel
            .in_exchange
            .load(std::sync::atomic::Ordering::Acquire)
    }

    async fn read_command_frame_with_deadline(
        &mut self,
        deadline: Option<Instant>,
    ) -> Result<Message, PostgresError> {
        self.deadline_wire_started = true;
        match crate::query::read_command_message(&mut self.stream, &mut self.read_buf, deadline)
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

    async fn read_loop_frame_cancellable(
        &mut self,
        cancel_ctx: Option<(&crate::pool::OneshotCancelToken, std::time::Duration)>,
        cancel_drain_deadline: &mut Option<Instant>,
    ) -> Result<Message, PostgresError> {
        loop {
            if cancel_drain_deadline.is_none()
                && let Some((token, reset_timeout)) = cancel_ctx
                && token.cancel_dispatched()
            {
                *cancel_drain_deadline = Some(Instant::now() + reset_timeout);
            }
            let effective_deadline = match (self.active_deadline, *cancel_drain_deadline) {
                (Some(a), Some(b)) => Some(a.min(b)),
                (Some(a), None) => Some(a),
                (None, Some(b)) => Some(b),
                (None, None) => None,
            };
            if cancel_drain_deadline.is_none()
                && let Some((token, reset_timeout)) = cancel_ctx
            {
                let notified = token.notified();
                tokio::pin!(notified);
                notified.as_mut().enable();
                if token.cancel_dispatched() {
                    *cancel_drain_deadline = Some(Instant::now() + reset_timeout);
                    continue;
                }
                return tokio::select! {
                    frame_res = self.read_command_frame_with_deadline(effective_deadline) => {
                        match frame_res {
                            Ok(msg) => Ok(msg),
                            Err(err) => {
                                if cancel_drain_deadline.is_some() && self.deadline_timed_out {
                                    self.mark_closed();
                                }
                                Err(err)
                            }
                        }
                    }
                    () = &mut notified => {
                        *cancel_drain_deadline = Some(Instant::now() + reset_timeout);
                        continue;
                    }
                };
            }
            return match self
                .read_command_frame_with_deadline(effective_deadline)
                .await
            {
                Ok(msg) => Ok(msg),
                Err(err) => {
                    if cancel_drain_deadline.is_some() && self.deadline_timed_out {
                        self.mark_closed();
                    }
                    Err(err)
                }
            };
        }
    }

    async fn write_command_buf_cancellable(
        &mut self,
        op_label: &str,
        was_unnamed_pre_marked: bool,
        cancel_ctx: Option<(&crate::pool::OneshotCancelToken, std::time::Duration)>,
    ) -> Result<(), PostgresError> {
        let Some((token, reset_timeout)) = cancel_ctx else {
            return self
                .write_command_buf(op_label, was_unnamed_pre_marked)
                .await;
        };
        let mut deadline_fut = std::pin::pin!(async {
            if !token.cancel_dispatched() {
                let notified = token.notified();
                tokio::pin!(notified);
                notified.as_mut().enable();
                if !token.cancel_dispatched() {
                    notified.await;
                }
            }
            tokio::time::sleep(reset_timeout).await;
        });
        let write_fut = self.write_command_buf(op_label, was_unnamed_pre_marked);
        tokio::select! {
            res = write_fut => res,
            () = &mut deadline_fut => {
                self.write_buf.clear();
                self.deadline_timed_out = true;
                self.deadline_write_uncertain = true;
                self.mark_closed();
                Err(PostgresError::Operational(format!(
                    "{op_label} cancelled write timed out after {reset_timeout:?}"
                )))
            }
        }
    }

    async fn drive_extended_response_loop<S: ExtendedRowSink>(
        &mut self,
        mut collector: crate::extended::ExtendedQueryCollector,
        mut sink: S,
        mut row_ctx: Arc<crate::codecs::CodecContext>,
        mut pending_closes: Option<usize>,
        cfg: ExtendedLoopConfig,
        cancel_ctx: Option<(&crate::pool::OneshotCancelToken, std::time::Duration)>,
    ) -> Result<ExtendedExchangeResult<S>, PostgresError> {
        let mut cancel_drain_deadline: Option<Instant> = None;
        loop {
            let msg = self
                .read_loop_frame_cancellable(cancel_ctx, &mut cancel_drain_deadline)
                .await?;

            match msg {
                Message::ParseComplete if cfg.expect_parse_and_describe => {
                    self.close_on_err(collector.handle_parse_complete())?;
                }
                Message::ParameterDescription(body) if cfg.expect_parse_and_describe => {
                    if !collector.has_error() {
                        self.close_on_err(collector.handle_parameter_description(&body))?;
                    }
                }
                Message::BindComplete => {
                    self.close_on_err(collector.handle_bind_complete())?;
                }
                Message::RowDescription(body) if cfg.expect_parse_and_describe => {
                    if !collector.has_error() {
                        row_ctx = self.codec_context();
                        self.close_on_err(collector.handle_row_description(&body))?;
                        sink.on_row_description(&mut collector);
                    }
                }
                Message::NoData if cfg.expect_parse_and_describe => {
                    if !collector.has_error() {
                        self.close_on_err(collector.handle_no_data())?;
                    }
                }
                Message::DataRow(body) => {
                    if !collector.has_error() {
                        sink.on_data_row(self, &mut collector, &body, &row_ctx)?;
                    }
                }
                Message::CommandComplete(body) => {
                    let tag = self.close_on_err(body.tag().map_err(|e| {
                        PostgresError::Protocol(format!("invalid CommandComplete tag UTF-8: {e}"))
                    }))?;
                    if cfg.invalidate_on_ddl_tag && is_ddl_or_session_reset_tag(tag) {
                        self.statement_descriptions.clear();
                        self.statement_cache.invalidate_all();
                    }
                    sink.on_command_complete(&mut collector);
                    self.close_on_err(collector.handle_command_complete(tag))?;
                }
                Message::EmptyQueryResponse => {
                    sink.on_empty_query(&mut collector);
                    self.close_on_err(collector.handle_empty_query())?;
                }
                Message::CloseComplete
                    if match &mut pending_closes {
                        None => true,
                        Some(rem) if *rem > 0 => {
                            *rem -= 1;
                            true
                        }
                        Some(_) => false,
                    } => {}
                Message::ErrorResponse(body) => {
                    let server_err =
                        self.close_on_err(crate::query::parse_error_response(&body))?;
                    if cfg.invalidate_on_error_sqlstate
                        && statements::is_statement_invalidation_sqlstate(&server_err.sqlstate)
                    {
                        self.statement_cache.invalidate_all();
                        self.statement_descriptions.clear();
                    }
                    collector.handle_error_response(server_err);
                }
                Message::NoticeResponse(_) => {}
                Message::ParameterStatus(body) => {
                    self.handle_parameter_status_frame(&body)?;
                    row_ctx = self.codec_context();
                }
                Message::NotificationResponse(body) => {
                    self.handle_notification_frame(&body)?;
                }
                Message::ReadyForQuery(body) => {
                    self.set_exchange_state(ExchangeState::Idle);
                    let status =
                        self.close_on_err(TransactionStatus::from_wire_tag(body.status()))?;
                    self.set_transaction_status_from_wire(status);
                    let description = cfg
                        .capture_description
                        .then(|| collector.prepared_description());
                    let portal_columns = if cfg.capture_portal_columns {
                        collector.portal_columns().to_vec()
                    } else {
                        Vec::new()
                    };
                    match collector.finish(status) {
                        Ok(result) => {
                            return Ok(ExtendedExchangeResult {
                                result,
                                sink,
                                row_ctx,
                                description,
                                portal_columns,
                                status,
                            });
                        }
                        Err(err) => {
                            if matches!(
                                err,
                                PostgresError::Protocol(_) | PostgresError::Transport(_)
                            ) {
                                self.mark_closed();
                            }
                            return Err(err);
                        }
                    }
                }
                _ => {
                    self.mark_closed();
                    return Err(PostgresError::Protocol(format!(
                        "unexpected backend message frame during {}",
                        cfg.unexpected_frame_label
                    )));
                }
            }
        }
    }

    /// Execute a single-statement extended query and stream each `DataRow` frame into `on_row` without materializing `Vec<Vec<PgValue>>`.
    pub async fn query_with_row_sink<F>(
        &mut self,
        sql: &str,
        params: &[crate::extended::Parameter],
        result_formats: &[crate::result::Format],
        on_columns: impl FnOnce(&[crate::result::Column]) -> Result<(), PostgresError>,
        on_row: F,
    ) -> Result<String, PostgresError>
    where
        F: FnMut(&DataRowBody) -> Result<(), PostgresError>,
    {
        self.ensure_idle_query_ready("query_with_row_sink", sql)?;

        let resolved = crate::metadata::resolve_parameter_metadata(self, params, None).await?;
        let param_formats: Vec<crate::result::Format> = resolved
            .parameter_oids
            .iter()
            .zip(resolved.parameters.iter())
            .map(|(&oid, param)| {
                if result_formats.is_empty() {
                    crate::result::Format::Text
                } else {
                    crate::metadata::param_bind_format(oid, &param.value, &self.type_catalog)
                }
            })
            .collect();
        let req_result_formats: Vec<crate::result::Format> = if result_formats.is_empty() {
            if let Some(desc) = self.statement_descriptions.get(sql) {
                desc.result_columns
                    .iter()
                    .map(|c| {
                        crate::codecs::format_for_oid_with_catalog(c.type_oid, &self.type_catalog)
                    })
                    .collect()
            } else {
                vec![crate::result::Format::Text]
            }
        } else {
            result_formats.to_vec()
        };

        let ctx = self.codec_context();
        self.encode_parse_describe_execute_sync(
            &[],
            "",
            sql,
            &resolved.parameters,
            &resolved.parameter_oids,
            &param_formats,
            &req_result_formats,
            &ctx,
        )?;

        let prev_unnamed = self.unnamed_statement_valid;
        self.unnamed_statement_valid = true;
        self.set_exchange_state(ExchangeState::InExtendedExchange);
        self.write_command_buf("extended query", !prev_unnamed)
            .await?;

        let collector = crate::extended::ExtendedQueryCollector::new(
            resolved.parameters.len(),
            req_result_formats,
            true,
            true,
        );
        let done = self
            .drive_extended_response_loop(
                collector,
                CallbackRowSink {
                    on_columns: Some(on_columns),
                    on_row,
                },
                ctx,
                None,
                ExtendedLoopConfig {
                    expect_parse_and_describe: true,
                    invalidate_on_error_sqlstate: false,
                    invalidate_on_ddl_tag: false,
                    capture_description: true,
                    capture_portal_columns: false,
                    unexpected_frame_label: "extended query",
                },
                None,
            )
            .await?;
        if let Some(desc) = done.description {
            self.statement_descriptions.insert(sql.to_owned(), desc);
        }
        Ok(done.result.command_tag)
    }

    /// Execute a single-statement PostgreSQL Protocol 3.0 extended query (`Parse`/`Describe`/`Bind`/`Execute`/`Close`/`Sync` or warm named `Bind`).
    pub async fn query(
        &mut self,
        sql: &str,
        parameters: &[crate::extended::Parameter],
        parameter_oids: Option<&[u32]>,
    ) -> Result<crate::result::QueryResult, PostgresError> {
        self.query_cancellable(sql, parameters, parameter_oids, None)
            .await
            .map(|opt| opt.expect("uncancellable query always yields a result"))
    }

    /// Execute a single-statement extended query with cooperative pre-wire fencing and bounded cancel drain.
    pub(crate) async fn query_cancellable(
        &mut self,
        sql: &str,
        parameters: &[crate::extended::Parameter],
        parameter_oids: Option<&[u32]>,
        cancel_ctx: Option<(&crate::pool::OneshotCancelToken, std::time::Duration)>,
    ) -> Result<Option<crate::result::QueryResult>, PostgresError> {
        self.ensure_idle_query_ready("query", sql)?;
        if cancel_ctx.is_some_and(|(token, _)| token.is_cancelled()) {
            return Ok(None);
        }

        let resolved =
            crate::metadata::resolve_parameter_metadata(self, parameters, parameter_oids).await?;
        if cancel_ctx.is_some_and(|(token, _)| token.is_cancelled()) {
            return Ok(None);
        }
        let cache_enabled = self.statement_cache.capacity() > 0;
        let stmt_key = StatementKey::new(
            sql.to_owned(),
            resolved.parameter_oids.clone(),
            self.statement_cache.schema_generation(),
        );

        if cache_enabled && let Some(cached) = self.statement_cache.get_by_key(&stmt_key) {
            self.last_query_clean_oneshot_sql = Some(cached.clean_oneshot_sql);
            return self
                .execute_cached_named_statement_inner(
                    &cached.name,
                    &cached.description,
                    &resolved,
                    cancel_ctx,
                )
                .await;
        }
        self.last_query_clean_oneshot_sql = None;

        let prev_unnamed = self.unnamed_statement_valid;
        let stmt_name = if cache_enabled {
            self.statement_cache.next_statement_name()
        } else {
            self.unnamed_statement_valid = true;
            String::new()
        };

        let evicted = self.statement_cache.take_evicted_names();
        let param_formats = vec![crate::result::Format::Text; resolved.parameters.len()];
        let result_formats = vec![crate::result::Format::Text];
        let captured_ctx = self.codec_context();

        self.encode_parse_describe_execute_sync(
            &evicted,
            &stmt_name,
            sql,
            &resolved.parameters,
            &resolved.parameter_oids,
            &param_formats,
            &result_formats,
            &captured_ctx,
        )?;

        self.set_exchange_state(ExchangeState::InExtendedExchange);
        if let Some((token, _)) = cancel_ctx
            && !token.mark_on_wire()
        {
            self.write_buf.clear();
            if !cache_enabled && !prev_unnamed {
                self.unnamed_statement_valid = false;
            }
            self.set_exchange_state(ExchangeState::Idle);
            return Ok(None);
        }
        self.write_command_buf_cancellable(
            "extended query",
            !cache_enabled && !prev_unnamed,
            cancel_ctx,
        )
        .await?;

        let collector = crate::extended::ExtendedQueryCollector::new(
            resolved.parameters.len(),
            result_formats,
            true,
            true,
        );
        let done = self
            .drive_extended_response_loop(
                collector,
                CollectTextRowsSink(Vec::new()),
                captured_ctx,
                None,
                ExtendedLoopConfig {
                    expect_parse_and_describe: true,
                    invalidate_on_error_sqlstate: true,
                    invalidate_on_ddl_tag: false,
                    capture_description: true,
                    capture_portal_columns: true,
                    unexpected_frame_label: "extended query",
                },
                cancel_ctx,
            )
            .await?;

        let tag = done.result.command_tag;
        if is_ddl_or_session_reset_tag(&tag) {
            self.statement_descriptions.clear();
            self.statement_cache.invalidate_all();
        } else if let Some(desc) = done.description {
            self.statement_descriptions
                .insert(sql.to_owned(), desc.clone());
            if cache_enabled
                && let Some(inserted) = self.statement_cache.insert_named(
                    stmt_name,
                    stmt_key.sql,
                    stmt_key.param_oids,
                    desc,
                )
            {
                self.last_query_clean_oneshot_sql = Some(inserted.clean_oneshot_sql);
            }
        }
        let mut owned = crate::metadata::OwnedTextResult::new(
            done.portal_columns,
            done.sink.0,
            done.result.affected_rows,
            tag,
            done.row_ctx,
        );
        owned.mark_completed(done.status);

        self.deadline_wire_started = false;
        if self.active_deadline.is_some_and(|dl| Instant::now() >= dl)
            || cancel_ctx.is_some_and(|(token, _)| token.is_cancelled())
        {
            return crate::extended::decode_completed_text_result_without_enrichment(
                owned,
                &self.type_catalog,
            )
            .map(Some);
        }
        match crate::metadata::normalize_materialized_result(self, owned).await {
            Err(PostgresError::AfterCompletion {
                completed_result, ..
            }) if self.deadline_timed_out && !self.deadline_wire_started => {
                self.closed = false;
                self.deadline_timed_out = false;
                Ok(Some(completed_result))
            }
            Ok(res) => Ok(Some(res)),
            Err(err) => Err(err),
        }
    }

    async fn execute_cached_named_statement_inner(
        &mut self,
        stmt_name: &str,
        description: &crate::extended::PreparedDescription,
        resolved: &crate::metadata::ResolvedParameters,
        cancel_ctx: Option<(&crate::pool::OneshotCancelToken, std::time::Duration)>,
    ) -> Result<Option<crate::result::QueryResult>, PostgresError> {
        let (effective_param_oids, param_formats, result_formats) =
            self.negotiate_described_formats(description, resolved);

        let evicted = self.statement_cache.take_evicted_names();
        let ctx = self.codec_context();
        self.write_buf.clear();
        for ev_name in &evicted {
            frontend::close(b'S', ev_name, &mut self.write_buf).map_err(|e| {
                PostgresError::Protocol(format!("failed to encode Close(S) frame: {e}"))
            })?;
        }
        crate::extended::encode_bind(
            "",
            stmt_name,
            &resolved.parameters,
            &effective_param_oids,
            &param_formats,
            &result_formats,
            &ctx,
            &self.type_catalog,
            &mut self.write_buf,
        )?;
        frontend::execute("", 0, &mut self.write_buf)
            .map_err(|e| PostgresError::Protocol(format!("failed to encode Execute frame: {e}")))?;
        frontend::sync(&mut self.write_buf);

        self.set_exchange_state(ExchangeState::InExtendedExchange);
        if let Some((token, _)) = cancel_ctx
            && !token.mark_on_wire()
        {
            self.write_buf.clear();
            self.set_exchange_state(ExchangeState::Idle);
            return Ok(None);
        }
        self.write_command_buf_cancellable("cached extended query", false, cancel_ctx)
            .await?;

        let known_columns = description.portal_columns(&result_formats);
        let collector = crate::extended::ExtendedQueryCollector::with_known_columns(
            resolved.parameters.len(),
            result_formats,
            known_columns,
        );
        let done = self
            .drive_extended_response_loop(
                collector,
                DecodeRowsSink,
                ctx,
                Some(evicted.len()),
                ExtendedLoopConfig {
                    expect_parse_and_describe: false,
                    invalidate_on_error_sqlstate: true,
                    invalidate_on_ddl_tag: true,
                    capture_description: false,
                    capture_portal_columns: false,
                    unexpected_frame_label: "cached extended query",
                },
                cancel_ctx,
            )
            .await?;
        Ok(Some(done.result))
    }

    /// Prepare a cached named-statement exchange for loop-driven non-blocking I/O on a plain socket.
    ///
    /// Leaves the connection completely untouched when returning [`LoopPrepareOutcome::Fallback`].
    #[cfg(all(unix, feature = "pyo3"))]
    pub(crate) fn prepare_loop_cached_query(
        &mut self,
        sql: &str,
        parameters: &[crate::extended::Parameter],
    ) -> Result<LoopPrepareOutcome, PostgresError> {
        if self.closed
            || self.exchange_state != ExchangeState::Idle
            || self.transaction_status != TransactionStatus::Idle
            || !self.open_portals.is_empty()
            || !self.read_buf.is_empty()
            || !self.write_buf.is_empty()
            || self.statement_cache.capacity() == 0
            || !self.statement_cache.evicted_names().is_empty()
        {
            return Ok(LoopPrepareOutcome::Fallback);
        }
        let Some(fd) = self.stream.raw_fd_if_plain() else {
            return Ok(LoopPrepareOutcome::Fallback);
        };
        if sql.as_bytes().contains(&0) {
            return Err(PostgresError::Data(
                "SQL query string cannot contain embedded NUL byte".to_string(),
            ));
        }
        let Some(resolved) =
            crate::metadata::try_resolve_parameter_metadata_sync(&self.type_catalog, parameters)?
        else {
            return Ok(LoopPrepareOutcome::Fallback);
        };
        let stmt_key = StatementKey::new(
            sql.to_owned(),
            resolved.parameter_oids.clone(),
            self.statement_cache.schema_generation(),
        );
        let Some(cached) = self.statement_cache.get_by_key(&stmt_key) else {
            return Ok(LoopPrepareOutcome::Fallback);
        };
        let description = &cached.description;
        let (effective_param_oids, param_formats, result_formats) =
            self.negotiate_described_formats(description, &resolved);

        let ctx = self.codec_context();
        self.write_buf.clear();
        if let Err(err) = crate::extended::encode_bind(
            "",
            &cached.name,
            &resolved.parameters,
            &effective_param_oids,
            &param_formats,
            &result_formats,
            &ctx,
            &self.type_catalog,
            &mut self.write_buf,
        ) {
            self.write_buf.clear();
            return Err(err);
        }
        if let Err(e) = frontend::execute("", 0, &mut self.write_buf) {
            self.write_buf.clear();
            return Err(PostgresError::Protocol(format!(
                "failed to encode Execute frame: {e}"
            )));
        }
        frontend::sync(&mut self.write_buf);

        let known_columns = description.portal_columns(&result_formats);
        let collector = crate::extended::ExtendedQueryCollector::with_known_columns(
            resolved.parameters.len(),
            result_formats,
            known_columns,
        );
        Ok(LoopPrepareOutcome::Ready {
            fd,
            exchange: Box::new(LoopCachedExchange {
                clean_oneshot_sql: cached.clean_oneshot_sql,
                collector: Some(collector),
                ctx,
                saw_session_change: false,
            }),
        })
    }

    /// Perform a non-blocking write of the buffer encoded by [`Self::prepare_loop_cached_query`].
    #[cfg(all(unix, feature = "pyo3"))]
    pub(crate) fn try_write_prepared_loop_query(&mut self) -> LoopWriteOutcome {
        loop {
            match self.stream.try_write_plain(&self.write_buf) {
                Some(Ok(n)) if n == self.write_buf.len() => {
                    self.write_buf.clear();
                    self.set_exchange_state(ExchangeState::InExtendedExchange);
                    return LoopWriteOutcome::SentAll;
                }
                Some(Ok(0)) => {
                    self.write_buf.clear();
                    self.mark_closed();
                    return LoopWriteOutcome::IoError(PostgresError::Transport(
                        "cached extended query write closed by peer".to_string(),
                    ));
                }
                Some(Ok(n)) => {
                    bytes::Buf::advance(&mut self.write_buf, n);
                    self.set_exchange_state(ExchangeState::InExtendedExchange);
                    return LoopWriteOutcome::PartialWrite;
                }
                Some(Err(err)) if err.kind() == std::io::ErrorKind::Interrupted => continue,
                Some(Err(err)) if err.kind() == std::io::ErrorKind::WouldBlock => {
                    self.write_buf.clear();
                    return LoopWriteOutcome::WouldBlock;
                }
                Some(Err(err)) => {
                    self.write_buf.clear();
                    self.mark_closed();
                    return LoopWriteOutcome::IoError(PostgresError::Transport(format!(
                        "cached extended query write failed: {err}"
                    )));
                }
                None => {
                    self.write_buf.clear();
                    return LoopWriteOutcome::WouldBlock;
                }
            }
        }
    }

    /// Apply one decoded backend frame to an in-flight [`LoopCachedExchange`].
    #[cfg(all(unix, feature = "pyo3"))]
    fn apply_loop_cached_message(
        &mut self,
        msg: Message,
        exchange: &mut LoopCachedExchange,
    ) -> Result<Option<crate::result::QueryResult>, PostgresError> {
        match msg {
            Message::BindComplete => {
                if let Some(collector) = exchange.collector.as_mut() {
                    self.close_on_err(collector.handle_bind_complete())?;
                }
                Ok(None)
            }
            Message::DataRow(body) => {
                if let Some(collector) = exchange.collector.as_mut()
                    && !collector.has_error()
                {
                    let res = collector.handle_data_row(&body, &exchange.ctx, &self.type_catalog);
                    self.close_on_err(res)?;
                }
                Ok(None)
            }
            Message::CommandComplete(body) => {
                let tag = self.close_on_err(body.tag().map_err(|e| {
                    PostgresError::Protocol(format!("invalid CommandComplete tag UTF-8: {e}"))
                }))?;
                if is_ddl_or_session_reset_tag(tag) {
                    self.statement_descriptions.clear();
                    self.statement_cache.invalidate_all();
                }
                if let Some(collector) = exchange.collector.as_mut() {
                    self.close_on_err(collector.handle_command_complete(tag))?;
                }
                Ok(None)
            }
            Message::EmptyQueryResponse => {
                if let Some(collector) = exchange.collector.as_mut() {
                    self.close_on_err(collector.handle_empty_query())?;
                }
                Ok(None)
            }
            Message::ErrorResponse(body) => {
                let server_err = self.close_on_err(crate::query::parse_error_response(&body))?;
                if statements::is_statement_invalidation_sqlstate(&server_err.sqlstate) {
                    self.statement_cache.invalidate_all();
                    self.statement_descriptions.clear();
                }
                if let Some(collector) = exchange.collector.as_mut() {
                    collector.handle_error_response(server_err);
                }
                Ok(None)
            }
            Message::NoticeResponse(_) => Ok(None),
            Message::ParameterStatus(body) => {
                exchange.saw_session_change = true;
                self.handle_parameter_status_frame(&body)?;
                exchange.ctx = self.codec_context();
                Ok(None)
            }
            Message::NotificationResponse(body) => {
                exchange.saw_session_change = true;
                self.handle_notification_frame(&body)?;
                Ok(None)
            }
            Message::ReadyForQuery(body) => {
                self.set_exchange_state(ExchangeState::Idle);
                let status = self.close_on_err(TransactionStatus::from_wire_tag(body.status()))?;
                self.set_transaction_status_from_wire(status);
                let Some(collector) = exchange.collector.take() else {
                    self.mark_closed();
                    return Err(PostgresError::Protocol(
                        "cached extended query collector already consumed".to_string(),
                    ));
                };
                match collector.finish(status) {
                    Ok(res) => Ok(Some(res)),
                    Err(err) => {
                        if matches!(
                            err,
                            PostgresError::Protocol(_) | PostgresError::Transport(_)
                        ) {
                            self.mark_closed();
                        }
                        Err(err)
                    }
                }
            }
            _ => {
                self.mark_closed();
                Err(PostgresError::Protocol(
                    "unexpected backend message frame during cached extended query".to_string(),
                ))
            }
        }
    }

    /// Drain readable socket bytes and advance an in-flight [`LoopCachedExchange`] without blocking.
    #[cfg(all(unix, feature = "pyo3"))]
    pub(crate) fn drive_loop_cached_read(
        &mut self,
        exchange: &mut LoopCachedExchange,
    ) -> LoopReadStep {
        loop {
            loop {
                let parsed = crate::query::parse_buffered_message(&mut self.read_buf);
                match self.close_on_err(parsed) {
                    Ok(Some(msg)) => {
                        if let Some(done) =
                            self.apply_loop_cached_message(msg, exchange).transpose()
                        {
                            return LoopReadStep::Done(done);
                        }
                    }
                    Ok(None) => break,
                    Err(err) => return LoopReadStep::Done(Err(err)),
                }
            }

            if self.read_buf.capacity().saturating_sub(self.read_buf.len()) < 1024 {
                self.read_buf.reserve(4096);
            }

            match self.stream.try_read_buf_plain(&mut self.read_buf) {
                Some(Ok(0)) => {
                    self.mark_closed();
                    return LoopReadStep::Done(Err(PostgresError::Transport(
                        "unexpected EOF from PostgreSQL backend".to_string(),
                    )));
                }
                Some(Ok(_)) => continue,
                Some(Err(err)) if err.kind() == std::io::ErrorKind::Interrupted => continue,
                Some(Err(err)) if err.kind() == std::io::ErrorKind::WouldBlock => {
                    return LoopReadStep::Pending;
                }
                Some(Err(err)) => {
                    self.mark_closed();
                    return LoopReadStep::Done(Err(PostgresError::Transport(format!(
                        "socket read error: {err}"
                    ))));
                }
                None => {
                    self.mark_closed();
                    return LoopReadStep::Done(Err(PostgresError::Transport(
                        "plain socket unavailable during loop-driven read".to_string(),
                    )));
                }
            }
        }
    }

    /// Finish flushing and reading an in-flight cached exchange on Tokio after a partial write.
    #[cfg(all(unix, feature = "pyo3"))]
    pub(crate) async fn finish_partial_loop_cached_query(
        &mut self,
        mut exchange: LoopCachedExchange,
        cancel_ctx: Option<(&crate::pool::OneshotCancelToken, std::time::Duration)>,
    ) -> Result<(crate::result::QueryResult, bool), PostgresError> {
        self.write_command_buf_cancellable("cached extended query", false, cancel_ctx)
            .await?;
        let mut cancel_drain_deadline: Option<Instant> = None;
        loop {
            let msg = self
                .read_loop_frame_cancellable(cancel_ctx, &mut cancel_drain_deadline)
                .await?;
            if let Some(res) = self.apply_loop_cached_message(msg, &mut exchange)? {
                return Ok((res, exchange.saw_session_change));
            }
        }
    }

    /// Execute a warm extended query using known [`crate::extended::PreparedDescription`] metadata to negotiate mixed binary/text formats.
    pub async fn query_with_description(
        &mut self,
        sql: &str,
        parameters: &[crate::extended::Parameter],
        parameter_oids: Option<&[u32]>,
        description: &crate::extended::PreparedDescription,
    ) -> Result<crate::result::QueryResult, PostgresError> {
        self.ensure_idle_query_ready("query_with_description", sql)?;

        let resolved =
            crate::metadata::resolve_parameter_metadata(self, parameters, parameter_oids).await?;
        let (effective_param_oids, param_formats, result_formats) =
            self.negotiate_described_formats(description, &resolved);

        let ctx = self.codec_context();
        self.encode_parse_describe_execute_sync(
            &[],
            "",
            sql,
            &resolved.parameters,
            &effective_param_oids,
            &param_formats,
            &result_formats,
            &ctx,
        )?;

        let prev_unnamed = self.unnamed_statement_valid;
        self.unnamed_statement_valid = true;
        self.set_exchange_state(ExchangeState::InExtendedExchange);
        self.write_command_buf("warm extended query", !prev_unnamed)
            .await?;

        let collector = crate::extended::ExtendedQueryCollector::new(
            resolved.parameters.len(),
            result_formats,
            true,
            true,
        );
        let done = self
            .drive_extended_response_loop(
                collector,
                DecodeRowsSink,
                ctx,
                None,
                ExtendedLoopConfig {
                    expect_parse_and_describe: true,
                    invalidate_on_error_sqlstate: false,
                    invalidate_on_ddl_tag: false,
                    capture_description: false,
                    capture_portal_columns: false,
                    unexpected_frame_label: "warm extended query",
                },
                None,
            )
            .await?;
        Ok(done.result)
    }
}

pub(super) async fn setup_named_portal_on_conn(
    conn: &mut PostgresConnection,
    portal_name: &str,
    sql: &str,
    resolved: &crate::metadata::ResolvedParameters,
) -> Result<
    (
        Vec<crate::result::Column>,
        Arc<crate::codecs::CodecContext>,
        crate::types::TypeCatalog,
    ),
    PostgresError,
> {
    let param_formats: Vec<crate::result::Format> = resolved
        .parameter_oids
        .iter()
        .zip(resolved.parameters.iter())
        .map(|(&oid, param)| {
            crate::metadata::param_bind_format(oid, &param.value, &conn.type_catalog)
        })
        .collect();
    let result_formats = vec![crate::result::Format::Text];
    let ctx = conn.codec_context();

    conn.write_buf.clear();
    frontend::parse(
        "",
        sql,
        resolved.parameter_oids.iter().copied(),
        &mut conn.write_buf,
    )
    .map_err(|e| PostgresError::Protocol(format!("failed to encode Portal Parse: {e}")))?;
    frontend::describe(b'S', "", &mut conn.write_buf).map_err(|e| {
        PostgresError::Protocol(format!("failed to encode Portal Describe(S): {e}"))
    })?;
    crate::extended::encode_bind(
        portal_name,
        "",
        &resolved.parameters,
        &resolved.parameter_oids,
        &param_formats,
        &result_formats,
        &ctx,
        &conn.type_catalog,
        &mut conn.write_buf,
    )?;
    frontend::describe(b'P', portal_name, &mut conn.write_buf).map_err(|e| {
        PostgresError::Protocol(format!("failed to encode Portal Describe(P): {e}"))
    })?;
    frontend::sync(&mut conn.write_buf);

    conn.unnamed_statement_valid = true;
    conn.set_exchange_state(ExchangeState::InExtendedExchange);

    if let Err(err) = conn.stream.write_all(&conn.write_buf).await {
        conn.write_buf.clear();
        conn.mark_closed();
        return Err(PostgresError::Transport(format!(
            "open_portal write failed: {err}"
        )));
    }
    conn.write_buf.clear();
    let flush_res = conn
        .stream
        .flush()
        .await
        .map_err(|err| PostgresError::Transport(format!("open_portal flush failed: {err}")));
    conn.close_on_err(flush_res)?;

    let mut collector = crate::extended::ExtendedQueryCollector::new(
        resolved.parameters.len(),
        result_formats,
        true,
        true,
    );
    let mut portal_err: Option<PostgresError> = None;
    let mut custom_oids_to_discover: Vec<u32> = Vec::new();

    loop {
        let msg = read_message(&mut conn.stream, &mut conn.read_buf, None).await;
        let msg = conn.close_on_err(msg)?;

        match msg {
            Message::ParseComplete => {
                conn.close_on_err(collector.handle_parse_complete())?;
            }
            Message::ParameterDescription(body) => {
                if !collector.has_error() {
                    conn.close_on_err(collector.handle_parameter_description(&body))?;
                }
            }
            Message::BindComplete => {
                conn.close_on_err(collector.handle_bind_complete())?;
            }
            Message::RowDescription(body) => {
                if !collector.has_error() {
                    conn.close_on_err(collector.handle_row_description(&body))?;
                }
            }
            Message::NoData => {
                if !collector.has_error() {
                    conn.close_on_err(collector.handle_no_data())?;
                }
            }
            Message::ErrorResponse(body) => {
                let server_err = conn.close_on_err(crate::query::parse_error_response(&body))?;
                if portal_err.is_none() {
                    portal_err = Some(PostgresError::Server(server_err.clone()));
                }
                collector.handle_error_response(server_err);
            }
            Message::NoticeResponse(_) => {}
            Message::ParameterStatus(body) => {
                conn.handle_parameter_status_frame(&body)?;
            }
            Message::NotificationResponse(body) => {
                conn.handle_notification_frame(&body)?;
            }
            Message::ReadyForQuery(body) => {
                conn.set_exchange_state(ExchangeState::Idle);
                let status = conn.close_on_err(TransactionStatus::from_wire_tag(body.status()))?;
                conn.set_transaction_status_from_wire(status);
                if let Some(err) = portal_err {
                    return Err(err);
                }
                let cols = collector.portal_columns().to_vec();
                for col in &cols {
                    if conn.type_catalog.type_info(col.type_oid).is_none() {
                        custom_oids_to_discover.push(col.type_oid);
                    }
                }
                if !custom_oids_to_discover.is_empty() {
                    let mut cat = conn.type_catalog.clone();
                    let _ = cat.discover(conn, &custom_oids_to_discover, &[]).await;
                }
                let codec_ctx = conn.codec_context();
                let catalog_snapshot = conn.type_catalog.clone();
                return Ok((cols, codec_ctx, catalog_snapshot));
            }
            _ => {
                conn.mark_closed();
                return Err(PostgresError::Protocol(
                    "unexpected backend frame during open_portal setup".to_string(),
                ));
            }
        }
    }
}

#[inline]
fn is_ddl_or_session_reset_tag(tag: &str) -> bool {
    tag.starts_with("ALTER ")
        || tag.starts_with("DROP ")
        || tag.starts_with("CREATE ")
        || tag.eq_ignore_ascii_case("DISCARD ALL")
        || tag.eq_ignore_ascii_case("RESET ALL")
        || tag.starts_with("DEALLOCATE")
}

#[derive(Clone, Copy)]
struct ExtendedLoopConfig {
    expect_parse_and_describe: bool,
    invalidate_on_error_sqlstate: bool,
    invalidate_on_ddl_tag: bool,
    capture_description: bool,
    capture_portal_columns: bool,
    unexpected_frame_label: &'static str,
}

struct ExtendedExchangeResult<S> {
    result: crate::result::QueryResult,
    sink: S,
    row_ctx: Arc<crate::codecs::CodecContext>,
    description: Option<crate::extended::PreparedDescription>,
    portal_columns: Vec<crate::result::Column>,
    status: TransactionStatus,
}

trait ExtendedRowSink {
    #[inline]
    fn on_row_description(&mut self, _collector: &mut crate::extended::ExtendedQueryCollector) {}

    fn on_data_row(
        &mut self,
        conn: &mut PostgresConnection,
        collector: &mut crate::extended::ExtendedQueryCollector,
        body: &DataRowBody,
        row_ctx: &crate::codecs::CodecContext,
    ) -> Result<(), PostgresError>;

    #[inline]
    fn on_command_complete(&mut self, _collector: &mut crate::extended::ExtendedQueryCollector) {}

    #[inline]
    fn on_empty_query(&mut self, _collector: &mut crate::extended::ExtendedQueryCollector) {}
}

struct DecodeRowsSink;

impl ExtendedRowSink for DecodeRowsSink {
    #[inline]
    fn on_data_row(
        &mut self,
        conn: &mut PostgresConnection,
        collector: &mut crate::extended::ExtendedQueryCollector,
        body: &DataRowBody,
        row_ctx: &crate::codecs::CodecContext,
    ) -> Result<(), PostgresError> {
        let res = collector.handle_data_row(body, row_ctx, &conn.type_catalog);
        conn.close_on_err(res)
    }
}

struct CollectTextRowsSink(Vec<Vec<crate::metadata::OwnedTextField>>);

impl ExtendedRowSink for CollectTextRowsSink {
    #[inline]
    fn on_data_row(
        &mut self,
        conn: &mut PostgresConnection,
        collector: &mut crate::extended::ExtendedQueryCollector,
        body: &DataRowBody,
        _row_ctx: &crate::codecs::CodecContext,
    ) -> Result<(), PostgresError> {
        let cols = collector.portal_columns();
        if cols.is_empty() {
            conn.mark_closed();
            return Err(PostgresError::Protocol(
                "received DataRow without preceding RowDescription".to_string(),
            ));
        }
        let buffer = body.buffer();
        let mut ranges = body.ranges();
        let mut owned_row = Vec::with_capacity(cols.len());
        while let Some(range_opt) =
            conn.close_on_err(ranges.next().map_err(|e| {
                PostgresError::Protocol(format!("malformed DataRow field range: {e}"))
            }))?
        {
            owned_row.push(crate::metadata::OwnedTextField {
                bytes: range_opt.map(|r| buffer[r].to_vec()),
            });
        }
        if owned_row.len() != cols.len() {
            conn.mark_closed();
            return Err(PostgresError::Protocol(format!(
                "DataRow field count {} does not match column count {}",
                owned_row.len(),
                cols.len()
            )));
        }
        self.0.push(owned_row);
        Ok(())
    }
}

struct CallbackRowSink<OnCols, OnRow> {
    on_columns: Option<OnCols>,
    on_row: OnRow,
}

impl<OnCols, OnRow> CallbackRowSink<OnCols, OnRow>
where
    OnCols: FnOnce(&[crate::result::Column]) -> Result<(), PostgresError>,
{
    #[inline]
    fn fire_columns(
        &mut self,
        collector: &mut crate::extended::ExtendedQueryCollector,
        empty: bool,
    ) {
        if let Some(cb) = self.on_columns.take() {
            let res = if empty {
                cb(&[])
            } else {
                cb(collector.portal_columns())
            };
            if let Err(err) = res {
                collector.handle_error(err);
            }
        }
    }
}

impl<OnCols, OnRow> ExtendedRowSink for CallbackRowSink<OnCols, OnRow>
where
    OnCols: FnOnce(&[crate::result::Column]) -> Result<(), PostgresError>,
    OnRow: FnMut(&DataRowBody) -> Result<(), PostgresError>,
{
    #[inline]
    fn on_row_description(&mut self, collector: &mut crate::extended::ExtendedQueryCollector) {
        if !collector.portal_columns().is_empty() {
            self.fire_columns(collector, false);
        }
    }

    #[inline]
    fn on_data_row(
        &mut self,
        _conn: &mut PostgresConnection,
        collector: &mut crate::extended::ExtendedQueryCollector,
        body: &DataRowBody,
        _row_ctx: &crate::codecs::CodecContext,
    ) -> Result<(), PostgresError> {
        self.fire_columns(collector, false);
        if !collector.has_error()
            && let Err(err) = (self.on_row)(body)
        {
            collector.handle_error(err);
        }
        Ok(())
    }

    #[inline]
    fn on_command_complete(&mut self, collector: &mut crate::extended::ExtendedQueryCollector) {
        if !collector.has_error() {
            self.fire_columns(collector, false);
        }
    }

    #[inline]
    fn on_empty_query(&mut self, collector: &mut crate::extended::ExtendedQueryCollector) {
        if !collector.has_error() {
            self.fire_columns(collector, true);
        }
    }
}

#[cfg(all(test, unix, feature = "pyo3"))]
mod loop_tests {
    use bytes::{BufMut, BytesMut};
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpListener;

    use crate::codecs::{CodecContext, DATE_OID, decode_value};
    use crate::config::RawPostgresOptions;
    use crate::result::{Format, PgValue};
    use crate::session::SessionHandle;
    use crate::types::{BOX_OID, CompositeField, TypeInfo, TypeKind};

    use super::{LoopPrepareOutcome, LoopReadStep, LoopWriteOutcome};

    fn frame(tag: u8, body: &[u8]) -> Vec<u8> {
        let mut out = Vec::with_capacity(5 + body.len());
        out.push(tag);
        out.extend_from_slice(&((body.len() + 4) as i32).to_be_bytes());
        out.extend_from_slice(body);
        out
    }

    fn row_desc(cols: &[(&str, u32, i16)]) -> Vec<u8> {
        let mut body = BytesMut::new();
        body.put_i16(cols.len() as i16);
        for &(name, oid, fmt) in cols {
            body.put_slice(name.as_bytes());
            body.put_u8(0);
            body.put_u32(0);
            body.put_i16(0);
            body.put_u32(oid);
            body.put_i16(-1);
            body.put_i32(-1);
            body.put_i16(fmt);
        }
        frame(b'T', &body)
    }

    fn data_row(cells: &[Option<&[u8]>]) -> Vec<u8> {
        let mut body = BytesMut::new();
        body.put_i16(cells.len() as i16);
        for cell in cells {
            match cell {
                None => body.put_i32(-1),
                Some(bytes) => {
                    body.put_i32(bytes.len() as i32);
                    body.put_slice(bytes);
                }
            }
        }
        frame(b'D', &body)
    }

    async fn read_until_sync(sock: &mut tokio::net::TcpStream) -> Vec<u8> {
        let mut tags = Vec::new();
        loop {
            let mut hdr = [0u8; 5];
            sock.read_exact(&mut hdr).await.unwrap();
            let len = i32::from_be_bytes([hdr[1], hdr[2], hdr[3], hdr[4]]) as usize;
            let mut body = vec![0u8; len - 4];
            sock.read_exact(&mut body).await.unwrap();
            tags.push(hdr[0]);
            if hdr[0] == b'S' {
                return tags;
            }
        }
    }

    #[tokio::test]
    async fn loop_cached_query_refreshes_codec_context_on_inflight_parameter_status() {
        const COMPOSITE_OID: u32 = 50_002;
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();

        let srv = tokio::spawn(async move {
            let (mut sock, _) = listener.accept().await.unwrap();
            let mut len_buf = [0u8; 4];
            sock.read_exact(&mut len_buf).await.unwrap();
            let len = i32::from_be_bytes(len_buf) as usize;
            let mut startup = vec![0u8; len - 4];
            sock.read_exact(&mut startup).await.unwrap();

            let mut ready = Vec::new();
            ready.extend_from_slice(&frame(b'R', &0i32.to_be_bytes()));
            ready.extend_from_slice(&frame(b'S', b"client_encoding\0UTF8\0"));
            ready.extend_from_slice(&frame(b'S', b"DateStyle\0Postgres, MDY\0"));
            ready.extend_from_slice(&frame(b'K', &[0, 0, 0, 1, 0, 0, 0, 2]));
            ready.extend_from_slice(&frame(b'Z', b"I"));
            sock.write_all(&ready).await.unwrap();

            assert_eq!(
                read_until_sync(&mut sock).await,
                vec![b'P', b'D', b'B', b'D', b'E', b'C', b'S']
            );
            let mut cold = Vec::new();
            cold.extend_from_slice(&frame(b'1', b""));
            cold.extend_from_slice(&frame(b't', &0i16.to_be_bytes()));
            cold.extend_from_slice(&row_desc(&[("rec", COMPOSITE_OID, Format::Text.code())]));
            cold.extend_from_slice(&frame(b'2', b""));
            cold.extend_from_slice(&row_desc(&[("rec", COMPOSITE_OID, Format::Text.code())]));
            cold.extend_from_slice(&data_row(&[Some(b"(05-04-2026,\"(1,1),(0,0)\")")]));
            cold.extend_from_slice(&frame(b'C', b"SELECT 1\0"));
            cold.extend_from_slice(&frame(b'3', b""));
            cold.extend_from_slice(&frame(b'Z', b"I"));
            sock.write_all(&cold).await.unwrap();

            assert_eq!(read_until_sync(&mut sock).await, vec![b'B', b'E', b'S']);
            let mut warm = Vec::new();
            warm.extend_from_slice(&frame(b'2', b""));
            warm.extend_from_slice(&frame(b'S', b"DateStyle\0Postgres, DMY\0"));
            warm.extend_from_slice(&data_row(&[Some(b"(05-04-2026,\"(1,1),(0,0)\")")]));
            warm.extend_from_slice(&frame(b'C', b"SELECT 1\0"));
            warm.extend_from_slice(&frame(b'Z', b"I"));
            sock.write_all(&warm).await.unwrap();
        });

        let mut raw = RawPostgresOptions::new("127.0.0.1", "alice", "appdb");
        raw.port = i64::from(port);
        raw.sslmode = "disable".to_string();
        let mut handle = SessionHandle::new(raw).unwrap();
        let conn = handle.connect().await.unwrap();
        conn.type_catalog_mut().insert_custom_type(TypeInfo {
            oid: COMPOSITE_OID,
            schema: "public".to_string(),
            name: "date_box_loop".to_string(),
            kind: TypeKind::Composite {
                fields: vec![
                    CompositeField {
                        name: "d".to_string(),
                        type_oid: DATE_OID,
                        type_modifier: -1,
                    },
                    CompositeField {
                        name: "b".to_string(),
                        type_oid: BOX_OID,
                        type_modifier: -1,
                    },
                ],
            },
            delimiter: b',',
        });

        let _ = conn.query("SELECT rec", &[], None).await.unwrap();

        let LoopPrepareOutcome::Ready { mut exchange, .. } =
            conn.prepare_loop_cached_query("SELECT rec", &[]).unwrap()
        else {
            panic!("expected loop cached query to be ready");
        };
        assert!(matches!(
            conn.try_write_prepared_loop_query(),
            LoopWriteOutcome::SentAll
        ));
        let result = loop {
            match conn.drive_loop_cached_read(&mut exchange) {
                LoopReadStep::Pending => tokio::task::yield_now().await,
                LoopReadStep::Done(res) => break res.unwrap(),
            }
        };
        assert!(exchange.saw_session_change);
        assert_eq!(conn.parameter("DateStyle"), Some("Postgres, DMY"));
        let expected_dmy = decode_value(
            DATE_OID,
            Format::Text,
            Some(b"2026-04-05"),
            &CodecContext::default(),
        )
        .unwrap();
        match &result.rows[0][0] {
            PgValue::Composite { values, .. } => assert_eq!(values[0], expected_dmy),
            other => panic!("expected Composite row value, got {other:?}"),
        }
        srv.await.unwrap();
    }
}

#[cfg(all(test, unix))]
mod tests {
    use bytes::BytesMut;

    use crate::codecs::CodecContext;
    use crate::config::RawPostgresOptions;
    use crate::result::{Format, PgValue};

    #[tokio::test]
    async fn negotiate_described_formats_forces_text_for_pgvalue_text_against_uuid_and_jsonb() {
        let (client_io, _server_io) = tokio::io::duplex(4096);
        let mut raw = RawPostgresOptions::new("127.0.0.1", "alice", "appdb");
        raw.sslmode = "disable".to_string();
        let cfg = crate::config::PostgresConfig::validate(raw).unwrap();
        let conn = crate::session::PostgresConnection::from_stream(
            client_io,
            &cfg,
            std::collections::BTreeMap::new(),
            None,
        );

        let params = vec![
            crate::extended::Parameter::new(PgValue::Text(
                "550e8400-e29b-41d4-a716-446655440000".to_string(),
            )),
            crate::extended::Parameter::new(PgValue::Text("{\"k\":1}".to_string())),
            crate::extended::Parameter::new(PgValue::Int4(42)),
        ];
        let resolved = crate::metadata::resolve_parameter_metadata_from_catalog(
            conn.type_catalog(),
            &params,
            None,
        )
        .unwrap();
        assert_eq!(resolved.parameter_oids, vec![0, 0, crate::codecs::INT4_OID]);
        assert!(!resolved.all_formats_known);

        let description = crate::extended::PreparedDescription {
            parameter_oids: vec![
                crate::codecs::UUID_OID,
                crate::codecs::JSONB_OID,
                crate::codecs::INT4_OID,
            ],
            result_columns: vec![
                crate::result::Column::try_new(
                    "id",
                    crate::codecs::UUID_OID,
                    Format::Text,
                    -1,
                    0,
                    0,
                )
                .unwrap(),
            ],
        };
        let (effective_oids, param_formats, result_formats) =
            conn.negotiate_described_formats(&description, &resolved);
        assert_eq!(
            effective_oids,
            vec![
                crate::codecs::UUID_OID,
                crate::codecs::JSONB_OID,
                crate::codecs::INT4_OID
            ]
        );
        assert_eq!(
            param_formats,
            vec![Format::Text, Format::Text, Format::Binary]
        );
        assert_eq!(result_formats, vec![Format::Binary]);

        let mut bind_buf = BytesMut::new();
        crate::extended::encode_bind(
            "",
            "vtb_ps_1",
            &resolved.parameters,
            &effective_oids,
            &param_formats,
            &result_formats,
            &CodecContext::default(),
            conn.type_catalog(),
            &mut bind_buf,
        )
        .expect("warm Bind with PgValue::Text against UUID_OID/JSONB_OID must encode cleanly");
        assert_eq!(bind_buf[0], b'B');
    }
}
