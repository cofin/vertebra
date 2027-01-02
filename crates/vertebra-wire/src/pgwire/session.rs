//! Per-connection PGWire v3.0 simple and extended query state machine, portal cursor streaming,
//! and out-of-band cancellation slot management.

use std::collections::HashMap;
use std::sync::Arc;

use arrow_array::RecordBatch;
use bytes::{Bytes, BytesMut};
use parking_lot::Mutex;
use tokio::io::{AsyncRead, AsyncWrite, AsyncWriteExt};
use vertebra_db::postgres::{
    CodecContext, DEFAULT_MAX_FIELD_BYTES, Format, PgDataRowEncoder, TypeCatalog,
};
use vertebra_db::{ArrowStreamSource, ArrowStreamSourceExt, CancelHandle};

use super::error::PgWireError;
use super::protocol::{
    DescribeKind, FrontendMessage, read_frontend_message, resolve_column_formats,
    write_bind_complete, write_close_complete, write_command_complete, write_empty_query_response,
    write_error_response, write_no_data, write_parameter_description, write_parse_complete,
    write_portal_suspended, write_ready_for_query, write_row_description,
};
use super::traits::{CatalogProvider, PgQueryOutcome, PreparedPlan, QueryExecutor, SessionInfo};

const FLUSH_THRESHOLD_BYTES: usize = 64 * 1024;
const DEFAULT_MAX_ROW_BYTES: usize = 64 * 1024 * 1024;
const WRITE_BUF_INIT_CAPACITY: usize = 8 * 1024;
const WRITE_BUF_SHRINK_THRESHOLD: usize = 256 * 1024;

/// Default maximum number of concurrently prepared named statements per PGWire session.
pub const DEFAULT_MAX_PREPARED_STATEMENTS: usize = 1_024;
/// Default maximum number of concurrently open named portals per PGWire session.
pub const DEFAULT_MAX_PORTALS: usize = 256;

#[derive(Default)]
struct CancelSlotInner {
    in_query: bool,
    cancel_requested: bool,
    handle: Option<Arc<dyn CancelHandle>>,
}

/// Thread-safe active cancellation slot shared between a PGWire connection and the server cancel registry.
#[derive(Default)]
pub struct ActiveCancelSlot {
    inner: Mutex<CancelSlotInner>,
}

impl ActiveCancelSlot {
    /// Create an empty cancellation slot.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Arm the slot before invoking the query executor so early `CancelRequest` frames are never lost.
    pub fn begin_query(&self) {
        let mut guard = self.inner.lock();
        guard.in_query = true;
        guard.cancel_requested = false;
        guard.handle = None;
    }

    /// Register the active query stream's [`CancelHandle`].
    ///
    /// Returns `true` if a `CancelRequest` already arrived while the query was starting,
    /// triggering cancellation on `handle` immediately when present.
    pub async fn set(&self, handle: Option<Arc<dyn CancelHandle>>) -> bool {
        let (already_cancelled, immediate_handle) = {
            let mut guard = self.inner.lock();
            guard.handle = handle.clone();
            if guard.cancel_requested {
                (true, handle)
            } else {
                (false, None)
            }
        };
        if let Some(cancel) = immediate_handle {
            let _ = cancel.cancel().await;
        }
        already_cancelled
    }

    /// Clear the active query state and [`CancelHandle`].
    pub fn clear(&self) {
        let mut guard = self.inner.lock();
        guard.in_query = false;
        guard.cancel_requested = false;
        guard.handle = None;
    }

    /// Trigger cancellation on the currently active query or handle, if any.
    pub async fn trigger_cancel(&self) {
        let handle = {
            let mut guard = self.inner.lock();
            if !guard.in_query && guard.handle.is_none() {
                return;
            }
            guard.cancel_requested = true;
            guard.handle.clone()
        };
        if let Some(cancel) = handle {
            let _ = cancel.cancel().await;
        }
    }

    /// Spawn a best-effort cancellation task when dropping a connection synchronously.
    pub fn cancel_on_drop(&self) {
        let handle = {
            let mut guard = self.inner.lock();
            guard.in_query = false;
            guard.cancel_requested = true;
            guard.handle.take()
        };
        if let Some(cancel) = handle
            && let Ok(rt) = tokio::runtime::Handle::try_current()
        {
            rt.spawn(async move {
                let _ = cancel.cancel().await;
            });
        }
    }
}

enum PortalState {
    Unstarted,
    Streaming {
        stream: Box<dyn ArrowStreamSource>,
        current_batch: Option<RecordBatch>,
        row_offset: usize,
        rows_sent: u64,
        command_tag: String,
    },
    Completed,
}

struct ActivePortal {
    plan: PreparedPlan,
    params: Vec<Option<Bytes>>,
    param_formats: Vec<Format>,
    result_formats: Vec<Format>,
    state: PortalState,
}

impl ActivePortal {
    fn cancel_active_stream(&mut self) {
        if let PortalState::Streaming { stream, .. } = &self.state
            && let Some(cancel) = stream.cancel_handle()
            && let Ok(rt) = tokio::runtime::Handle::try_current()
        {
            rt.spawn(async move {
                let _ = cancel.cancel().await;
            });
        }
        self.state = PortalState::Completed;
    }

    async fn cancel_active_stream_async(&mut self) {
        let cancel = if let PortalState::Streaming { stream, .. } = &self.state {
            stream.cancel_handle()
        } else {
            None
        };
        if let Some(handle) = cancel {
            let _ = handle.cancel().await;
        }
        self.state = PortalState::Completed;
    }
}

/// Active PostgreSQL Wire Protocol v3.0 session state machine.
pub struct PgWireSession {
    info: SessionInfo,
    catalog: Arc<dyn CatalogProvider>,
    executor: Arc<dyn QueryExecutor>,
    type_catalog: Arc<TypeCatalog>,
    codec_ctx: CodecContext,
    max_message_bytes: usize,
    max_prepared_statements: usize,
    max_portals: usize,
    statements: HashMap<String, PreparedPlan>,
    portals: HashMap<String, ActivePortal>,
    tx_status: u8,
    in_error_skip: bool,
    active_cancel: Arc<ActiveCancelSlot>,
    write_buf: BytesMut,
}

impl Drop for PgWireSession {
    fn drop(&mut self) {
        for portal in self.portals.values_mut() {
            portal.cancel_active_stream();
        }
        self.active_cancel.cancel_on_drop();
    }
}

impl PgWireSession {
    /// Construct an authenticated session ready to process frontend messages.
    pub fn new(
        info: SessionInfo,
        catalog: Arc<dyn CatalogProvider>,
        executor: Arc<dyn QueryExecutor>,
        max_message_bytes: usize,
        active_cancel: Arc<ActiveCancelSlot>,
    ) -> Self {
        let type_catalog = catalog.type_catalog();
        Self {
            info,
            catalog,
            executor,
            type_catalog,
            codec_ctx: CodecContext::default(),
            max_message_bytes,
            max_prepared_statements: DEFAULT_MAX_PREPARED_STATEMENTS,
            max_portals: DEFAULT_MAX_PORTALS,
            statements: HashMap::new(),
            portals: HashMap::new(),
            tx_status: b'I',
            in_error_skip: false,
            active_cancel,
            write_buf: BytesMut::with_capacity(WRITE_BUF_INIT_CAPACITY),
        }
    }

    /// Override per-session limits on named prepared statements and named portals.
    #[must_use]
    pub fn with_limits(mut self, max_prepared_statements: usize, max_portals: usize) -> Self {
        self.max_prepared_statements = max_prepared_statements.max(1);
        self.max_portals = max_portals.max(1);
        self
    }

    /// Drive the session loop until the client sends `Terminate` (`'X'`) or closes the stream.
    pub async fn run<S: AsyncRead + AsyncWrite + Unpin>(
        &mut self,
        stream: &mut S,
    ) -> Result<(), PgWireError> {
        loop {
            let maybe_msg = match read_frontend_message(stream, self.max_message_bytes).await {
                Ok(msg) => msg,
                Err(err) => {
                    if !matches!(err, PgWireError::Io(_)) {
                        let _ = write_error_response(&mut self.write_buf, &err);
                        let _ = self.flush_buf(stream).await;
                    }
                    return Err(err);
                }
            };
            let Some(msg) = maybe_msg else {
                return Ok(());
            };
            match msg {
                FrontendMessage::Terminate => {
                    self.flush_buf(stream).await?;
                    return Ok(());
                }
                FrontendMessage::Query(sql) => {
                    self.in_error_skip = false;
                    self.statements.remove("");
                    if let Some(mut old) = self.portals.remove("") {
                        old.cancel_active_stream_async().await;
                    }
                    if let Err(err) = self.handle_simple_query(stream, &sql).await {
                        if err.severity() == "FATAL" {
                            if !matches!(err, PgWireError::Io(_)) {
                                let _ = write_error_response(&mut self.write_buf, &err);
                                let _ = self.flush_buf(stream).await;
                            }
                            return Err(err);
                        }
                        write_error_response(&mut self.write_buf, &err)?;
                    }
                    write_ready_for_query(&mut self.write_buf, self.tx_status);
                    self.flush_buf(stream).await?;
                }
                FrontendMessage::Sync => {
                    self.in_error_skip = false;
                    write_ready_for_query(&mut self.write_buf, self.tx_status);
                    self.flush_buf(stream).await?;
                }
                FrontendMessage::Flush => {
                    self.flush_buf(stream).await?;
                }
                other => {
                    if self.in_error_skip {
                        continue;
                    }
                    if let Err(err) = self.handle_extended_message(stream, other).await {
                        if err.severity() == "FATAL" {
                            if !matches!(err, PgWireError::Io(_)) {
                                let _ = write_error_response(&mut self.write_buf, &err);
                                let _ = self.flush_buf(stream).await;
                            }
                            return Err(err);
                        }
                        self.in_error_skip = true;
                        write_error_response(&mut self.write_buf, &err)?;
                        self.flush_buf(stream).await?;
                    } else {
                        self.maybe_flush_buf(stream).await?;
                    }
                }
            }
        }
    }

    fn shrink_write_buf_if_oversized(&mut self) {
        if self.write_buf.capacity() > WRITE_BUF_SHRINK_THRESHOLD {
            self.write_buf = BytesMut::with_capacity(WRITE_BUF_INIT_CAPACITY);
        }
    }

    async fn flush_buf<S: AsyncWrite + Unpin>(
        &mut self,
        stream: &mut S,
    ) -> Result<(), PgWireError> {
        if !self.write_buf.is_empty() {
            stream.write_all(&self.write_buf).await?;
            stream.flush().await?;
            self.write_buf.clear();
            self.shrink_write_buf_if_oversized();
        }
        Ok(())
    }

    async fn maybe_flush_buf<S: AsyncWrite + Unpin>(
        &mut self,
        stream: &mut S,
    ) -> Result<(), PgWireError> {
        if self.write_buf.len() >= FLUSH_THRESHOLD_BYTES {
            stream.write_all(&self.write_buf).await?;
            self.write_buf.clear();
            self.shrink_write_buf_if_oversized();
        }
        Ok(())
    }

    async fn handle_simple_query<S: AsyncWrite + Unpin>(
        &mut self,
        stream: &mut S,
        sql: &str,
    ) -> Result<(), PgWireError> {
        let trimmed = sql.trim();
        if trimmed.is_empty() || trimmed.chars().all(|c| c == ';' || c.is_whitespace()) {
            write_empty_query_response(&mut self.write_buf);
            return Ok(());
        }

        self.active_cancel.begin_query();
        let exec_res = self.run_simple_query_inner(stream, trimmed).await;
        self.active_cancel.clear();
        exec_res
    }

    async fn run_simple_query_inner<S: AsyncWrite + Unpin>(
        &mut self,
        stream: &mut S,
        trimmed: &str,
    ) -> Result<(), PgWireError> {
        let outcome = match self.catalog.try_handle_catalog_query(&self.info, trimmed) {
            Some(outcome) => outcome,
            None => self.executor.execute_simple(&self.info, trimmed).await?,
        };

        match outcome {
            PgQueryOutcome::Empty => {
                write_empty_query_response(&mut self.write_buf);
            }
            PgQueryOutcome::CommandComplete { tag } => {
                write_command_complete(&mut self.write_buf, &tag)?;
            }
            PgQueryOutcome::Rows {
                schema,
                stream: mut row_stream,
                command_tag,
            } => {
                let already_cancelled = self.active_cancel.set(row_stream.cancel_handle()).await;
                if already_cancelled {
                    return Err(PgWireError::cancelled());
                }
                let formats = vec![Format::Text; schema.fields().len()];
                let mut rows_sent = 0u64;
                let stream_res: Result<(), PgWireError> = async {
                    write_row_description(&mut self.write_buf, &schema, &formats)?;
                    self.flush_buf(stream).await?;
                    loop {
                        if !self.write_buf.is_empty() {
                            self.flush_buf(stream).await?;
                        }
                        let Some(batch_res) = row_stream.next_batch().await else {
                            break;
                        };
                        let batch = batch_res?;
                        if batch.num_rows() == 0 {
                            continue;
                        }
                        let encoder = PgDataRowEncoder::from_record_batch(&batch, &formats)?;
                        for row_idx in 0..encoder.num_rows() {
                            encoder.encode_data_row_into(
                                row_idx,
                                DEFAULT_MAX_FIELD_BYTES,
                                DEFAULT_MAX_ROW_BYTES,
                                &self.codec_ctx,
                                &self.type_catalog,
                                &mut self.write_buf,
                            )?;
                            rows_sent += 1;
                            self.maybe_flush_buf(stream).await?;
                        }
                    }
                    Ok(())
                }
                .await;
                if let Err(err) = stream_res {
                    if let Some(cancel) = row_stream.cancel_handle() {
                        let _ = cancel.cancel().await;
                    }
                    return Err(err);
                }
                let tag = format_command_tag(&command_tag, rows_sent);
                write_command_complete(&mut self.write_buf, &tag)?;
            }
        }
        Ok(())
    }

    async fn handle_extended_message<S: AsyncWrite + Unpin>(
        &mut self,
        stream: &mut S,
        msg: FrontendMessage,
    ) -> Result<(), PgWireError> {
        match msg {
            FrontendMessage::Parse {
                name,
                query,
                param_oids,
            } => {
                if !name.is_empty() {
                    if self.statements.contains_key(&name) {
                        return Err(PgWireError::duplicate_statement(&name));
                    }
                    let named_count = self.statements.keys().filter(|k| !k.is_empty()).count();
                    if named_count >= self.max_prepared_statements {
                        return Err(PgWireError::query(
                            "53200",
                            format!(
                                "maximum prepared statements limit ({}) exceeded",
                                self.max_prepared_statements
                            ),
                        ));
                    }
                }
                let plan = self
                    .executor
                    .prepare(&self.info, &query, &param_oids)
                    .await?;
                self.statements.insert(name, plan);
                write_parse_complete(&mut self.write_buf);
                Ok(())
            }
            FrontendMessage::Bind {
                portal,
                statement,
                param_formats,
                params,
                result_formats,
            } => {
                if !param_formats.is_empty()
                    && param_formats.len() != 1
                    && param_formats.len() != params.len()
                {
                    return Err(PgWireError::query(
                        "08P01",
                        format!(
                            "parameter format count {} does not match parameter count {}",
                            param_formats.len(),
                            params.len()
                        ),
                    ));
                }
                let plan = self
                    .statements
                    .get(&statement)
                    .cloned()
                    .ok_or_else(|| PgWireError::undefined_statement(&statement))?;
                if !portal.is_empty() {
                    if self.portals.contains_key(&portal) {
                        return Err(PgWireError::duplicate_cursor(&portal));
                    }
                    let named_count = self.portals.keys().filter(|k| !k.is_empty()).count();
                    if named_count >= self.max_portals {
                        return Err(PgWireError::query(
                            "53200",
                            format!("maximum portals limit ({}) exceeded", self.max_portals),
                        ));
                    }
                }
                if let Some(schema) = &plan.result_schema {
                    let _ = resolve_column_formats(&result_formats, schema.fields().len())?;
                }
                if portal.is_empty()
                    && let Some(mut old) = self.portals.remove("")
                {
                    old.cancel_active_stream_async().await;
                }
                self.portals.insert(
                    portal,
                    ActivePortal {
                        plan,
                        params,
                        param_formats,
                        result_formats,
                        state: PortalState::Unstarted,
                    },
                );
                write_bind_complete(&mut self.write_buf);
                Ok(())
            }
            FrontendMessage::Describe { kind, name } => match kind {
                DescribeKind::Statement => {
                    let plan = self
                        .statements
                        .get(&name)
                        .ok_or_else(|| PgWireError::undefined_statement(&name))?;
                    write_parameter_description(&mut self.write_buf, &plan.param_oids)?;
                    if let Some(schema) = &plan.result_schema {
                        write_row_description(&mut self.write_buf, schema, &[])?;
                    } else {
                        write_no_data(&mut self.write_buf);
                    }
                    Ok(())
                }
                DescribeKind::Portal => {
                    let portal = self
                        .portals
                        .get(&name)
                        .ok_or_else(|| PgWireError::undefined_portal(&name))?;
                    if let Some(schema) = &portal.plan.result_schema {
                        write_row_description(&mut self.write_buf, schema, &portal.result_formats)?;
                    } else {
                        write_no_data(&mut self.write_buf);
                    }
                    Ok(())
                }
            },
            FrontendMessage::Execute { portal, max_rows } => {
                self.handle_execute_portal(stream, &portal, max_rows).await
            }
            FrontendMessage::Close { kind, name } => {
                match kind {
                    DescribeKind::Statement => {
                        self.statements.remove(&name);
                    }
                    DescribeKind::Portal => {
                        if let Some(mut old) = self.portals.remove(&name) {
                            old.cancel_active_stream_async().await;
                        }
                    }
                }
                write_close_complete(&mut self.write_buf);
                Ok(())
            }
            FrontendMessage::PasswordMessage(_) => Err(PgWireError::protocol(
                "08P01",
                "unexpected PasswordMessage after authentication completed",
            )),
            FrontendMessage::Query(_)
            | FrontendMessage::Flush
            | FrontendMessage::Sync
            | FrontendMessage::Terminate => Ok(()),
        }
    }

    async fn handle_execute_portal<S: AsyncWrite + Unpin>(
        &mut self,
        stream: &mut S,
        portal_name: &str,
        max_rows: u32,
    ) -> Result<(), PgWireError> {
        let mut portal = self
            .portals
            .remove(portal_name)
            .ok_or_else(|| PgWireError::undefined_portal(portal_name))?;

        self.active_cancel.begin_query();
        let exec_result = self.drive_portal(stream, &mut portal, max_rows).await;
        if exec_result.is_err() {
            portal.cancel_active_stream_async().await;
        }
        self.active_cancel.clear();
        self.portals.insert(portal_name.to_string(), portal);
        exec_result
    }

    async fn drive_portal<S: AsyncWrite + Unpin>(
        &mut self,
        stream: &mut S,
        portal: &mut ActivePortal,
        max_rows: u32,
    ) -> Result<(), PgWireError> {
        if matches!(portal.state, PortalState::Unstarted) {
            let trimmed = portal.plan.sql.trim();
            if trimmed.is_empty() || trimmed.chars().all(|c| c == ';' || c.is_whitespace()) {
                portal.state = PortalState::Completed;
                write_empty_query_response(&mut self.write_buf);
                return Ok(());
            }
            let outcome = match self.catalog.try_handle_catalog_query(&self.info, trimmed) {
                Some(outcome) => outcome,
                None => {
                    self.executor
                        .execute_portal(
                            &self.info,
                            &portal.plan,
                            &portal.params,
                            &portal.param_formats,
                        )
                        .await?
                }
            };
            match outcome {
                PgQueryOutcome::Empty => {
                    portal.state = PortalState::Completed;
                    write_empty_query_response(&mut self.write_buf);
                    return Ok(());
                }
                PgQueryOutcome::CommandComplete { tag } => {
                    portal.state = PortalState::Completed;
                    write_command_complete(&mut self.write_buf, &tag)?;
                    return Ok(());
                }
                PgQueryOutcome::Rows {
                    schema,
                    stream: row_stream,
                    command_tag,
                } => {
                    let resolved =
                        match resolve_column_formats(&portal.result_formats, schema.fields().len())
                        {
                            Ok(r) => r,
                            Err(err) => {
                                if let Some(cancel) = row_stream.cancel_handle() {
                                    let _ = cancel.cancel().await;
                                }
                                portal.state = PortalState::Completed;
                                return Err(err);
                            }
                        };
                    portal.result_formats = resolved;
                    portal.state = PortalState::Streaming {
                        stream: row_stream,
                        current_batch: None,
                        row_offset: 0,
                        rows_sent: 0,
                        command_tag,
                    };
                }
            }
        }

        match &mut portal.state {
            PortalState::Completed => {
                write_command_complete(&mut self.write_buf, "SELECT 0")?;
                Ok(())
            }
            PortalState::Unstarted => Ok(()),
            PortalState::Streaming {
                stream: row_stream,
                current_batch,
                row_offset,
                rows_sent,
                command_tag,
            } => {
                let already_cancelled = self.active_cancel.set(row_stream.cancel_handle()).await;
                if already_cancelled {
                    return Err(PgWireError::cancelled());
                }
                let limit = if max_rows == 0 {
                    None
                } else {
                    Some(max_rows as usize)
                };
                let mut emitted_this_call = 0usize;
                let mut reached_eof = false;

                loop {
                    if limit.is_some_and(|cap| emitted_this_call >= cap) {
                        break;
                    }
                    if current_batch.is_none() {
                        if !self.write_buf.is_empty() {
                            self.flush_buf(stream).await?;
                        }
                        match row_stream.next_batch().await {
                            Some(Ok(batch)) => {
                                if batch.num_rows() == 0 {
                                    continue;
                                }
                                *current_batch = Some(batch);
                                *row_offset = 0;
                            }
                            Some(Err(err)) => {
                                return Err(PgWireError::Transport(err));
                            }
                            None => {
                                reached_eof = true;
                                break;
                            }
                        }
                    }

                    let batch_ref = current_batch
                        .as_ref()
                        .expect("current_batch populated above");
                    let encoder =
                        PgDataRowEncoder::from_record_batch(batch_ref, &portal.result_formats)?;
                    let total_rows = encoder.num_rows();
                    while *row_offset < total_rows {
                        if limit.is_some_and(|cap| emitted_this_call >= cap) {
                            break;
                        }
                        encoder.encode_data_row_into(
                            *row_offset,
                            DEFAULT_MAX_FIELD_BYTES,
                            DEFAULT_MAX_ROW_BYTES,
                            &self.codec_ctx,
                            &self.type_catalog,
                            &mut self.write_buf,
                        )?;
                        *row_offset += 1;
                        *rows_sent += 1;
                        emitted_this_call += 1;
                        self.maybe_flush_buf(stream).await?;
                    }
                    if *row_offset >= total_rows {
                        *current_batch = None;
                        *row_offset = 0;
                    }
                }

                if reached_eof {
                    let tag = format_command_tag(command_tag, *rows_sent);
                    portal.state = PortalState::Completed;
                    write_command_complete(&mut self.write_buf, &tag)?;
                } else {
                    write_portal_suspended(&mut self.write_buf);
                }
                Ok(())
            }
        }
    }
}

fn format_command_tag(base_tag: &str, rows_sent: u64) -> String {
    let trimmed = base_tag.trim();
    if trimmed.is_empty() || trimmed.eq_ignore_ascii_case("SELECT") {
        format!("SELECT {rows_sent}")
    } else if trimmed.eq_ignore_ascii_case("FETCH") {
        format!("FETCH {rows_sent}")
    } else {
        trimmed.to_string()
    }
}
