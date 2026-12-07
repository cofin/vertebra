use std::sync::Arc;

use fallible_iterator::FallibleIterator;
use postgres_protocol::message::backend::Message;
use postgres_protocol::message::frontend;
use tokio::time::Instant;

use super::row::message_debug_name;
use crate::arrow::{
    ArrowOutput, ArrowStorageMode, DEFAULT_ARROW_BATCH_BYTES, DEFAULT_ARROW_BATCH_ROWS,
    PostgresArrowBatchBuilder, PostgresArrowIpcWriter, PostgresArrowSchema,
};
use crate::codecs::format_for_oid_with_catalog;
use crate::errors::PostgresError;
use crate::extended::{Parameter, PreparedDescription, parse_parameter_description};
use crate::query::{
    COMMAND_IO_DEADLINE_EXCEEDED_MSG, parse_command_tag_affected_rows, parse_error_response,
    parse_row_description,
};
use crate::result::{Column, Format, PgValue, TransactionStatus};
use crate::session::cancel::OperationGeneration;
use crate::session::statements::PoolerMode;
use crate::session::{
    CommandBudget, ExchangeState, PostgresConnection, SessionAccess, SessionHandle,
};
use crate::transaction::TransactionOwner;

fn is_ddl_or_cache_clear_tag(tag: &str) -> bool {
    tag.starts_with("ALTER ")
        || tag.starts_with("DROP ")
        || tag.starts_with("CREATE ")
        || tag.eq_ignore_ascii_case("DISCARD ALL")
        || tag.starts_with("DEALLOCATE")
}

/// Execute `sql` directly into an inline or `VTBARROW` shared-memory Arrow IPC stream without
/// materializing `QueryResult.rows`, guarding cold custom result OIDs behind a non-executing
/// `Parse("", sql, param_oids) + Describe(b'S', "") + Sync` preflight before `Bind + Execute`.
pub(crate) async fn execute_select_to_arrow(
    session: &Arc<SessionHandle>,
    op_gen: OperationGeneration,
    sql: &str,
    parameters: &[Parameter],
    parameter_oids: Option<&[u32]>,
    owner: Option<TransactionOwner>,
    budget: CommandBudget,
    threshold_rows: usize,
    max_result_bytes: usize,
) -> Result<ArrowOutput, PostgresError> {
    if max_result_bytes == 0 {
        session.unreserve_operation_generation(op_gen);
        return Err(PostgresError::Data(
            "max_result_bytes must be >= 1".to_string(),
        ));
    }
    if sql.as_bytes().contains(&0) {
        session.unreserve_operation_generation(op_gen);
        return Err(PostgresError::Data(
            "SQL query string cannot contain embedded NUL byte".to_string(),
        ));
    }
    if let Some(explicit) = parameter_oids
        && explicit.len() != parameters.len()
    {
        session.unreserve_operation_generation(op_gen);
        return Err(PostgresError::Data(format!(
            "parameter_oids length {} does not match parameters length {}",
            explicit.len(),
            parameters.len()
        )));
    }

    let sql_owned = sql.to_owned();
    let params_owned = parameters.to_vec();
    let oids_owned = parameter_oids.map(ToOwned::to_owned);
    let shared = Arc::clone(&session.shared);

    session
        .run_cancellable_operation(op_gen, SessionAccess::Ordinary, owner, move |conn, meta| {
            Box::pin(async move {
                let (res, timed_out, wire_started, write_uncertain) = {
                    let mut dl_guard = conn.enter_session_command_deadline(budget.deadline());
                    let res = execute_select_to_arrow_on_conn(
                        &mut dl_guard,
                        &sql_owned,
                        &params_owned,
                        oids_owned.as_deref(),
                        threshold_rows,
                        max_result_bytes,
                    )
                    .await;
                    (
                        res,
                        dl_guard.timed_out(),
                        dl_guard.wire_started(),
                        dl_guard.write_uncertain(),
                    )
                };
                if timed_out {
                    SessionHandle::cleanup_deadline_expired_command(
                        &shared,
                        op_gen,
                        wire_started,
                        write_uncertain,
                        conn,
                        meta,
                    )
                    .await;
                }
                res
            })
        })
        .await
}

async fn execute_select_to_arrow_on_conn(
    conn: &mut PostgresConnection,
    sql: &str,
    parameters: &[Parameter],
    parameter_oids: Option<&[u32]>,
    threshold_rows: usize,
    max_result_bytes: usize,
) -> Result<ArrowOutput, PostgresError> {
    if conn.is_closed() {
        return Err(PostgresError::Interface(
            "cannot execute select_to_arrow on a closed PostgresConnection".to_string(),
        ));
    }
    if conn.exchange_state != ExchangeState::Idle {
        return Err(PostgresError::Interface(format!(
            "cannot execute select_to_arrow while exchange state is {:?}",
            conn.exchange_state
        )));
    }
    if conn
        .active_deadline()
        .is_some_and(|dl| Instant::now() >= dl)
    {
        conn.deadline_timed_out = true;
        return Err(PostgresError::Operational(
            COMMAND_IO_DEADLINE_EXCEEDED_MSG.to_string(),
        ));
    }

    let resolved =
        crate::metadata::resolve_parameter_metadata(conn, parameters, parameter_oids).await?;

    let cached_desc = conn.statement_descriptions.get(sql).cloned();
    let (description, preflight_unnamed_ready) = match cached_desc {
        Some(desc)
            if desc.parameter_oids.len() == resolved.parameter_oids.len()
                && desc.result_columns.iter().all(|c| {
                    c.type_oid == 0 || conn.type_catalog.type_info(c.type_oid).is_some()
                })
                && desc
                    .parameter_oids
                    .iter()
                    .all(|&o| o == 0 || conn.type_catalog.type_info(o).is_some()) =>
        {
            (desc, false)
        }
        _ => {
            let desc = describe_statement_preflight(conn, sql, &resolved.parameter_oids).await?;
            let mut missing_oids: Vec<u32> = Vec::new();
            for col in &desc.result_columns {
                if col.type_oid != 0
                    && conn.type_catalog.type_info(col.type_oid).is_none()
                    && !missing_oids.contains(&col.type_oid)
                {
                    missing_oids.push(col.type_oid);
                }
            }
            for &poid in &desc.parameter_oids {
                if poid != 0
                    && conn.type_catalog.type_info(poid).is_none()
                    && !missing_oids.contains(&poid)
                {
                    missing_oids.push(poid);
                }
            }

            let mut unnamed_survived = conn.unnamed_statement_valid
                && (conn.pooler_capabilities.effective_mode == PoolerMode::Session
                    || conn.transaction_status() == TransactionStatus::InTransaction);

            if !missing_oids.is_empty() {
                discover_arrow_oids_on_conn(conn, &missing_oids).await?;
                unnamed_survived = false;
            }
            conn.statement_descriptions
                .insert(sql.to_owned(), desc.clone());
            (desc, unnamed_survived)
        }
    };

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
    let param_formats: Vec<Format> = effective_param_oids
        .iter()
        .zip(resolved.parameters.iter())
        .map(|(&oid, param)| {
            if matches!(param.value, PgValue::Text(_)) || oid == 0 {
                Format::Text
            } else {
                format_for_oid_with_catalog(oid, &conn.type_catalog)
            }
        })
        .collect();
    let result_formats: Vec<Format> = description
        .result_columns
        .iter()
        .map(|col| format_for_oid_with_catalog(col.type_oid, &conn.type_catalog))
        .collect();

    let need_parse = !preflight_unnamed_ready;
    let ctx = conn.codec_context();
    conn.write_buf.clear();
    if need_parse {
        frontend::parse(
            "",
            sql,
            effective_param_oids.iter().copied(),
            &mut conn.write_buf,
        )
        .map_err(|e| {
            PostgresError::Protocol(format!("failed to encode select_to_arrow Parse: {e}"))
        })?;
        conn.unnamed_statement_valid = true;
    }
    crate::extended::encode_bind(
        "",
        "",
        &resolved.parameters,
        &effective_param_oids,
        &param_formats,
        &result_formats,
        &ctx,
        &conn.type_catalog,
        &mut conn.write_buf,
    )?;
    frontend::describe(b'P', "", &mut conn.write_buf).map_err(|e| {
        PostgresError::Protocol(format!("failed to encode select_to_arrow Describe(P): {e}"))
    })?;
    frontend::execute("", 0, &mut conn.write_buf).map_err(|e| {
        PostgresError::Protocol(format!("failed to encode select_to_arrow Execute: {e}"))
    })?;
    frontend::close(b'P', "", &mut conn.write_buf).map_err(|e| {
        PostgresError::Protocol(format!("failed to encode select_to_arrow Close(P): {e}"))
    })?;
    frontend::sync(&mut conn.write_buf);

    conn.set_exchange_state(ExchangeState::InExtendedExchange);
    conn.write_command_buf("select_to_arrow execute", need_parse)
        .await?;

    let mut saw_parse_complete = !need_parse;
    let mut saw_bind_complete = false;
    let mut saw_portal_describe = false;
    let mut saw_execution_end = false;
    let mut first_server_err: Option<PostgresError> = None;
    let mut stream_err: Option<PostgresError> = None;
    let mut builder_opt: Option<PostgresArrowBatchBuilder> = None;
    let mut writer_opt: Option<PostgresArrowIpcWriter> = None;
    let mut expected_col_count = 0usize;
    let mut row_ctx = ctx;

    loop {
        let msg = conn.read_command_frame().await?;
        match msg {
            Message::ParseComplete => {
                if saw_parse_complete {
                    conn.mark_closed();
                    return Err(PostgresError::Protocol(
                        "unexpected duplicate ParseComplete in select_to_arrow".to_string(),
                    ));
                }
                saw_parse_complete = true;
            }
            Message::BindComplete => {
                if saw_bind_complete {
                    conn.mark_closed();
                    return Err(PostgresError::Protocol(
                        "unexpected duplicate BindComplete in select_to_arrow".to_string(),
                    ));
                }
                saw_bind_complete = true;
            }
            Message::RowDescription(body) => {
                if first_server_err.is_none() {
                    if saw_portal_describe {
                        conn.mark_closed();
                        return Err(PostgresError::Protocol(
                            "unexpected duplicate RowDescription in select_to_arrow".to_string(),
                        ));
                    }
                    saw_portal_describe = true;
                    row_ctx = conn.codec_context();
                    let portal_cols = conn.close_on_err(parse_row_description(&body))?;
                    conn.close_on_err(validate_negotiated_result_formats(
                        &portal_cols,
                        &result_formats,
                    ))?;
                    expected_col_count = portal_cols.len();
                    let col_names: Vec<String> =
                        portal_cols.iter().map(|c| c.name.clone()).collect();
                    match PostgresArrowBatchBuilder::try_new(
                        &portal_cols,
                        &conn.type_catalog,
                        DEFAULT_ARROW_BATCH_ROWS,
                        DEFAULT_ARROW_BATCH_BYTES,
                    ) {
                        Ok(b) => {
                            let schema = Arc::clone(b.schema());
                            match PostgresArrowIpcWriter::try_new(
                                schema,
                                col_names,
                                ArrowStorageMode::Adaptive { threshold_rows },
                                max_result_bytes,
                            ) {
                                Ok(w) => {
                                    builder_opt = Some(b);
                                    writer_opt = Some(w);
                                }
                                Err(err) => stream_err = Some(err),
                            }
                        }
                        Err(err) => stream_err = Some(err),
                    }
                }
            }
            Message::NoData => {
                if first_server_err.is_none() {
                    if saw_portal_describe {
                        conn.mark_closed();
                        return Err(PostgresError::Protocol(
                            "unexpected duplicate NoData in select_to_arrow".to_string(),
                        ));
                    }
                    saw_portal_describe = true;
                    expected_col_count = 0;
                    match PostgresArrowSchema::from_columns(&[], &conn.type_catalog) {
                        Ok(schema) => match PostgresArrowIpcWriter::try_new(
                            schema,
                            Vec::new(),
                            ArrowStorageMode::Adaptive { threshold_rows },
                            max_result_bytes,
                        ) {
                            Ok(w) => writer_opt = Some(w),
                            Err(err) => stream_err = Some(err),
                        },
                        Err(err) => stream_err = Some(err),
                    }
                }
            }
            Message::DataRow(body) => {
                if !saw_bind_complete || !saw_portal_describe {
                    conn.mark_closed();
                    return Err(PostgresError::Protocol(
                        "received DataRow before BindComplete/RowDescription in select_to_arrow"
                            .to_string(),
                    ));
                }
                if first_server_err.is_none() && stream_err.is_none() {
                    let buffer = body.buffer();
                    let mut ranges = body.ranges();
                    let mut fields: Vec<Option<&[u8]>> = Vec::with_capacity(expected_col_count);
                    while let Some(range_opt) = conn.close_on_err(ranges.next().map_err(|e| {
                        PostgresError::Protocol(format!(
                            "malformed DataRow field range in select_to_arrow: {e}"
                        ))
                    }))? {
                        if fields.len() >= expected_col_count {
                            conn.mark_closed();
                            return Err(PostgresError::Protocol(format!(
                                "select_to_arrow DataRow contains more fields than RowDescription ({expected_col_count})"
                            )));
                        }
                        fields.push(range_opt.map(|r| &buffer[r]));
                    }
                    if fields.len() != expected_col_count {
                        conn.mark_closed();
                        return Err(PostgresError::Protocol(format!(
                            "select_to_arrow DataRow field count {} does not match RowDescription count {expected_col_count}",
                            fields.len()
                        )));
                    }

                    let Some(builder) = builder_opt.as_mut() else {
                        conn.mark_closed();
                        return Err(PostgresError::Protocol(
                            "received DataRow after NoData in select_to_arrow".to_string(),
                        ));
                    };
                    match builder.append_data_row(&fields, &row_ctx, &conn.type_catalog) {
                        Ok(Some(batch)) => {
                            if let Some(writer) = writer_opt.as_mut()
                                && let Err(err) = writer.write_batch(&batch)
                            {
                                writer_opt = None;
                                builder_opt = None;
                                stream_err = Some(err);
                            }
                        }
                        Ok(None) => {}
                        Err(err) => {
                            writer_opt = None;
                            builder_opt = None;
                            stream_err = Some(err);
                        }
                    }
                }
            }
            Message::CommandComplete(body) => {
                let tag = conn.close_on_err(body.tag().map_err(|e| {
                    PostgresError::Protocol(format!(
                        "invalid select_to_arrow CommandComplete UTF-8: {e}"
                    ))
                }))?;
                let _ = conn.close_on_err(parse_command_tag_affected_rows(tag))?;
                if is_ddl_or_cache_clear_tag(tag) {
                    conn.statement_descriptions.clear();
                    conn.statement_cache.invalidate_all();
                }
                saw_execution_end = true;
            }
            Message::EmptyQueryResponse => {
                saw_execution_end = true;
            }
            Message::CloseComplete => {}
            Message::NoticeResponse(_) => {}
            Message::ParameterStatus(body) => {
                let res = conn.handle_parameter_status_frame(&body);
                conn.close_on_err(res)?;
            }
            Message::NotificationResponse(body) => {
                let res = conn.handle_notification_frame(&body);
                conn.close_on_err(res)?;
            }
            Message::ErrorResponse(body) => {
                let srv = conn.close_on_err(parse_error_response(&body))?;
                if first_server_err.is_none() {
                    first_server_err = Some(PostgresError::Server(srv));
                }
                writer_opt = None;
                builder_opt = None;
                conn.unnamed_statement_valid = false;
                conn.statement_descriptions.remove(sql);
            }
            Message::ReadyForQuery(body) => {
                conn.set_exchange_state(ExchangeState::Idle);
                let status = conn.close_on_err(TransactionStatus::from_wire_tag(body.status()))?;
                conn.set_transaction_status_from_wire(status);
                conn.deadline_wire_started = false;

                if let Some(err) = first_server_err {
                    return Err(err);
                }
                if !saw_parse_complete || !saw_bind_complete || !saw_execution_end {
                    conn.mark_closed();
                    return Err(PostgresError::Protocol(
                        "select_to_arrow ReadyForQuery arrived before extended exchange completed"
                            .to_string(),
                    ));
                }
                if let Some(err) = stream_err {
                    return Err(err);
                }
                let Some(mut writer) = writer_opt else {
                    conn.mark_closed();
                    return Err(PostgresError::Protocol(
                        "select_to_arrow completed without RowDescription or NoData".to_string(),
                    ));
                };
                if let Some(mut builder) = builder_opt
                    && let Some(tail_batch) = builder.flush_batch()?
                {
                    writer.write_batch(&tail_batch)?;
                }
                return writer.finish();
            }
            other => {
                conn.mark_closed();
                return Err(PostgresError::Protocol(format!(
                    "unexpected backend frame during select_to_arrow: {}",
                    message_debug_name(&other)
                )));
            }
        }
    }
}

async fn describe_statement_preflight(
    conn: &mut PostgresConnection,
    sql: &str,
    param_oids: &[u32],
) -> Result<PreparedDescription, PostgresError> {
    conn.write_buf.clear();
    frontend::parse("", sql, param_oids.iter().copied(), &mut conn.write_buf).map_err(|e| {
        PostgresError::Protocol(format!("failed to encode preflight Parse frame: {e}"))
    })?;
    frontend::describe(b'S', "", &mut conn.write_buf).map_err(|e| {
        PostgresError::Protocol(format!("failed to encode preflight Describe(S) frame: {e}"))
    })?;
    frontend::sync(&mut conn.write_buf);

    conn.unnamed_statement_valid = true;
    conn.set_exchange_state(ExchangeState::InExtendedExchange);
    conn.write_command_buf("select_to_arrow Describe preflight", true)
        .await?;

    let mut saw_parse_complete = false;
    let mut saw_param_desc = false;
    let mut saw_row_desc_or_nodata = false;
    let mut desc_param_oids: Vec<u32> = Vec::new();
    let mut desc_columns: Vec<Column> = Vec::new();
    let mut first_server_err: Option<PostgresError> = None;

    loop {
        let msg = conn.read_command_frame().await?;
        match msg {
            Message::ParseComplete => {
                if saw_parse_complete {
                    conn.mark_closed();
                    return Err(PostgresError::Protocol(
                        "duplicate ParseComplete during Describe preflight".to_string(),
                    ));
                }
                saw_parse_complete = true;
            }
            Message::ParameterDescription(body) => {
                if first_server_err.is_none() {
                    let oids = conn.close_on_err(parse_parameter_description(&body))?;
                    if oids.len() != param_oids.len() {
                        conn.mark_closed();
                        return Err(PostgresError::Protocol(format!(
                            "preflight ParameterDescription count {} does not match bound parameter count {}",
                            oids.len(),
                            param_oids.len()
                        )));
                    }
                    desc_param_oids = oids;
                    saw_param_desc = true;
                }
            }
            Message::RowDescription(body) => {
                if first_server_err.is_none() {
                    let cols = conn.close_on_err(parse_row_description(&body))?;
                    desc_columns = cols;
                    saw_row_desc_or_nodata = true;
                }
            }
            Message::NoData => {
                if first_server_err.is_none() {
                    desc_columns.clear();
                    saw_row_desc_or_nodata = true;
                }
            }
            Message::ErrorResponse(body) => {
                let srv = conn.close_on_err(parse_error_response(&body))?;
                if first_server_err.is_none() {
                    first_server_err = Some(PostgresError::Server(srv));
                }
                conn.unnamed_statement_valid = false;
            }
            Message::NoticeResponse(_) => {}
            Message::ParameterStatus(body) => {
                let res = conn.handle_parameter_status_frame(&body);
                conn.close_on_err(res)?;
            }
            Message::NotificationResponse(body) => {
                let res = conn.handle_notification_frame(&body);
                conn.close_on_err(res)?;
            }
            Message::ReadyForQuery(body) => {
                conn.set_exchange_state(ExchangeState::Idle);
                let status = conn.close_on_err(TransactionStatus::from_wire_tag(body.status()))?;
                conn.set_transaction_status_from_wire(status);
                if let Some(err) = first_server_err {
                    conn.deadline_wire_started = false;
                    return Err(err);
                }
                if !saw_parse_complete || !saw_param_desc || !saw_row_desc_or_nodata {
                    conn.mark_closed();
                    return Err(PostgresError::Protocol(
                        "incomplete Parse+Describe(S) preflight before ReadyForQuery".to_string(),
                    ));
                }
                return Ok(PreparedDescription {
                    parameter_oids: desc_param_oids,
                    result_columns: desc_columns,
                });
            }
            other => {
                conn.mark_closed();
                return Err(PostgresError::Protocol(format!(
                    "unexpected backend frame during Describe preflight: {}",
                    message_debug_name(&other)
                )));
            }
        }
    }
}

async fn discover_arrow_oids_on_conn(
    conn: &mut PostgresConnection,
    missing_oids: &[u32],
) -> Result<(), PostgresError> {
    match conn.transaction_status() {
        TransactionStatus::Idle => {
            let mut cat = conn.type_catalog.clone();
            cat.discover(conn, missing_oids, &[]).await
        }
        TransactionStatus::InTransaction => {
            conn.simple_query("SAVEPOINT _vtb_arrow_meta").await?;
            let mut cat = conn.type_catalog.clone();
            match cat.discover(conn, missing_oids, &[]).await {
                Ok(()) => {
                    conn.simple_query("RELEASE SAVEPOINT _vtb_arrow_meta")
                        .await?;
                    Ok(())
                }
                Err(err) => {
                    if conn
                        .simple_query(
                            "ROLLBACK TO SAVEPOINT _vtb_arrow_meta; RELEASE SAVEPOINT _vtb_arrow_meta",
                        )
                        .await
                        .is_err()
                    {
                        conn.closed = true;
                    }
                    Err(err)
                }
            }
        }
        TransactionStatus::Failed => Err(PostgresError::Interface(
            "cannot run Arrow catalog discovery inside an aborted transaction".to_string(),
        )),
    }
}

fn validate_negotiated_result_formats(
    portal_cols: &[Column],
    requested: &[Format],
) -> Result<(), PostgresError> {
    if requested.is_empty() {
        return Ok(());
    }
    if requested.len() == 1 {
        let expected = requested[0];
        for col in portal_cols {
            if col.format != expected {
                return Err(PostgresError::Protocol(format!(
                    "portal RowDescription column `{}` format {:?} does not match requested format {:?}",
                    col.name, col.format, expected
                )));
            }
        }
        return Ok(());
    }
    if requested.len() != portal_cols.len() {
        return Err(PostgresError::Protocol(format!(
            "portal RowDescription column count {} does not match requested result_formats count {}",
            portal_cols.len(),
            requested.len()
        )));
    }
    for (col, &expected) in portal_cols.iter().zip(requested.iter()) {
        if col.format != expected {
            return Err(PostgresError::Protocol(format!(
                "portal RowDescription column `{}` format {:?} does not match requested format {:?}",
                col.name, col.format, expected
            )));
        }
    }
    Ok(())
}
