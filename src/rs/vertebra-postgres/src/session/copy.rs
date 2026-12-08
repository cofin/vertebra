use std::sync::Arc;

use bytes::BytesMut;
use vertebra_db::arrow_ffi::ArrowFfiInput;

use crate::copy::{
    BinaryCopyEncoder, CopyFromStream, abort_copy_in_lease, resolve_arrow_copy_target_columns,
    validate_requested_copy_columns,
};
use crate::errors::PostgresError;
use crate::result::TransactionStatus;
use crate::session::{CopySessionLease, OperationGeneration, SessionAccess, SessionHandle};
use crate::transaction::TransactionOwner;

impl SessionHandle {
    /// Resolve target PostgreSQL columns via a single bound `pg_catalog` join, compile a
    /// [`crate::arrow::PostgresArrowImportPlan`], pre-encode `first_batch_ipc` before starting
    /// `COPY ... FROM STDIN (FORMAT binary)`, and return an active [`CopyFromStream`].
    pub async fn copy_from_arrow(
        self: &Arc<Self>,
        table_name: &str,
        schema_name: Option<&str>,
        first_batch_ipc: &[u8],
        columns: Option<&[String]>,
    ) -> Result<CopyFromStream, PostgresError> {
        let op_gen = self.reserve_operation_generation();
        self.copy_from_arrow_with_generation_as(
            op_gen,
            table_name,
            schema_name,
            first_batch_ipc,
            columns,
            None,
        )
        .await
    }

    /// Open a binary `COPY FROM STDIN` Arrow import stream inside an optional explicit [`TransactionOwner`].
    pub async fn copy_from_arrow_as(
        self: &Arc<Self>,
        table_name: &str,
        schema_name: Option<&str>,
        first_batch_ipc: &[u8],
        columns: Option<&[String]>,
        owner: Option<TransactionOwner>,
    ) -> Result<CopyFromStream, PostgresError> {
        let op_gen = self.reserve_operation_generation();
        self.copy_from_arrow_with_generation_as(
            op_gen,
            table_name,
            schema_name,
            first_batch_ipc,
            columns,
            owner,
        )
        .await
    }

    /// Generation-fenced implementation of [`SessionHandle::copy_from_arrow_as`] fencing both the
    /// bound `pg_catalog` + [`TypeCatalog::discover`] preflight and `CopySessionLease` startup.
    pub async fn copy_from_arrow_with_generation_as(
        self: &Arc<Self>,
        op_gen: OperationGeneration,
        table_name: &str,
        schema_name: Option<&str>,
        first_batch_ipc: &[u8],
        columns: Option<&[String]>,
        owner: Option<TransactionOwner>,
    ) -> Result<CopyFromStream, PostgresError> {
        if let Err(err) = self.ensure_not_in_pipeline_for_copy() {
            self.unreserve_operation_generation(op_gen);
            return Err(err);
        }
        let (parsed_schema, parsed_table) =
            match crate::arrow::parse_postgres_qualified_table(table_name, schema_name) {
                Ok(parsed) => parsed,
                Err(err) => {
                    self.unreserve_operation_generation(op_gen);
                    return Err(err);
                }
            };
        let requested_cols = match validate_requested_copy_columns(columns) {
            Ok(cols) => cols,
            Err(err) => {
                self.unreserve_operation_generation(op_gen);
                return Err(err);
            }
        };
        let (arrow_schema, first_batches) =
            match crate::arrow::decode_bounded_ipc_batches(first_batch_ipc) {
                Ok(decoded) => decoded,
                Err(err) => {
                    self.unreserve_operation_generation(op_gen);
                    return Err(err);
                }
            };

        let (copy_sql, expected_cols, plan, encoder, first_payload) = self
            .run_cancellable_operation(op_gen, SessionAccess::Ordinary, owner, move |conn, meta| {
                Box::pin(async move {
                    if conn.transaction_status() == TransactionStatus::Failed {
                        return Err(PostgresError::Interface(
                            "cannot start COPY FROM Arrow while transaction is aborted ('E')"
                                .to_string(),
                        ));
                    }
                    let (sql, target_cols) = resolve_arrow_copy_target_columns(
                        conn,
                        parsed_schema.as_deref(),
                        &parsed_table,
                        requested_cols.as_deref(),
                    )
                    .await?;
                    let plan = crate::arrow::PostgresArrowImportPlan::from_schema(
                        &arrow_schema,
                        &target_cols,
                        &conn.type_catalog,
                    )?;
                    let mut encoder = BinaryCopyEncoder::new(target_cols.len())?;
                    let ctx = conn.codec_context();
                    let mut payload = BytesMut::new();
                    for batch in &first_batches {
                        plan.encode_batch(
                            batch,
                            &mut encoder,
                            &ctx,
                            &conn.type_catalog,
                            &mut payload,
                        )?;
                    }
                    meta.rereserve_op_gen_on_ok = true;
                    Ok((sql, target_cols.len(), plan, encoder, payload))
                })
            })
            .await?;

        let mut lease = self.checkout_for_copy(op_gen, owner).await?;
        let start_res = {
            let already_cancelled = lease.cancel_claimed();
            let cancel_notify = lease.cancel_notify();
            let timeout = lease.connect_timeout();
            let conn = lease.connection_mut();
            let timed = {
                let start_fut = conn.start_copy_in(&copy_sql);
                tokio::pin!(start_fut);
                let cancel_timeout = async move {
                    if !already_cancelled {
                        cancel_notify.notified().await;
                    }
                    tokio::time::sleep(timeout).await;
                };
                tokio::pin!(cancel_timeout);
                tokio::select! {
                    biased;
                    res = &mut start_fut => Some(res),
                    () = &mut cancel_timeout => None,
                }
            };
            match timed {
                Some(res) => res,
                None => {
                    conn.mark_closed();
                    Err(PostgresError::Operational(
                        "cancelled COPY FROM Arrow start timed out while draining wire response"
                            .to_string(),
                    ))
                }
            }
        };

        let mut stream = match start_res {
            Ok(wire_cols) => {
                let (owns_tx, ctx, catalog) = {
                    let conn = lease.connection_mut();
                    let owns = conn.copy_in_owned_tx;
                    conn.copy_in_owned_tx = false;
                    let ctx = conn.codec_context();
                    let cat = conn.type_catalog.clone();
                    (owns, ctx, cat)
                };
                if lease.cancel_claimed() {
                    abort_copy_in_lease(lease, owns_tx, "COPY FROM cancelled").await;
                    return Err(PostgresError::Operational(
                        "COPY FROM Arrow was cancelled during start".to_string(),
                    ));
                }
                if wire_cols != expected_cols {
                    abort_copy_in_lease(lease, owns_tx, "COPY FROM column count mismatch").await;
                    return Err(PostgresError::Protocol(format!(
                        "CopyInResponse column count {wire_cols} does not match expected {expected_cols}"
                    )));
                }
                CopyFromStream::new_with_encoder_and_plan(
                    lease,
                    wire_cols,
                    owns_tx,
                    ctx,
                    catalog,
                    encoder,
                    Some(Arc::new(plan)),
                )
            }
            Err(err) => {
                if lease.connection_mut().is_closed() || lease.cancel_claimed() {
                    lease.finish_retired().await;
                } else {
                    lease.finish_clean().await;
                }
                return Err(err);
            }
        };

        if !first_payload.is_empty() {
            stream
                .flush_encoded_slice_internal(&first_payload, false)
                .await?;
            if stream
                .lease
                .as_ref()
                .is_some_and(CopySessionLease::cancel_claimed)
            {
                let _ = stream.abort_internal("COPY FROM cancelled").await;
                return Err(PostgresError::Operational(
                    "COPY FROM Arrow was cancelled during initial batch flush".to_string(),
                ));
            }
        }
        Ok(stream)
    }

    async fn open_arrow_copy_stream_from_schema(
        self: &Arc<Self>,
        op_gen: OperationGeneration,
        table_name: &str,
        schema_name: Option<&str>,
        arrow_schema: Arc<arrow_schema::Schema>,
        columns: Option<&[String]>,
        owner: Option<TransactionOwner>,
    ) -> Result<CopyFromStream, PostgresError> {
        if let Err(err) = self.ensure_not_in_pipeline_for_copy() {
            self.unreserve_operation_generation(op_gen);
            return Err(err);
        }
        let (parsed_schema, parsed_table) =
            match crate::arrow::parse_postgres_qualified_table(table_name, schema_name) {
                Ok(parsed) => parsed,
                Err(err) => {
                    self.unreserve_operation_generation(op_gen);
                    return Err(err);
                }
            };
        let requested_cols = match validate_requested_copy_columns(columns) {
            Ok(cols) => cols,
            Err(err) => {
                self.unreserve_operation_generation(op_gen);
                return Err(err);
            }
        };

        let (copy_sql, expected_cols, plan, encoder) = self
            .run_cancellable_operation(op_gen, SessionAccess::Ordinary, owner, move |conn, meta| {
                Box::pin(async move {
                    if conn.transaction_status() == TransactionStatus::Failed {
                        return Err(PostgresError::Interface(
                            "cannot start COPY FROM Arrow while transaction is aborted ('E')"
                                .to_string(),
                        ));
                    }
                    let (sql, target_cols) = resolve_arrow_copy_target_columns(
                        conn,
                        parsed_schema.as_deref(),
                        &parsed_table,
                        requested_cols.as_deref(),
                    )
                    .await?;
                    let plan = crate::arrow::PostgresArrowImportPlan::from_schema(
                        &arrow_schema,
                        &target_cols,
                        &conn.type_catalog,
                    )?;
                    let encoder = BinaryCopyEncoder::new(target_cols.len())?;
                    meta.rereserve_op_gen_on_ok = true;
                    Ok((sql, target_cols.len(), Arc::new(plan), encoder))
                })
            })
            .await?;

        let mut lease = self.checkout_for_copy(op_gen, owner).await?;
        let start_res = {
            let already_cancelled = lease.cancel_claimed();
            let cancel_notify = lease.cancel_notify();
            let timeout = lease.connect_timeout();
            let conn = lease.connection_mut();
            let timed = {
                let start_fut = conn.start_copy_in(&copy_sql);
                tokio::pin!(start_fut);
                let cancel_timeout = async move {
                    if !already_cancelled {
                        cancel_notify.notified().await;
                    }
                    tokio::time::sleep(timeout).await;
                };
                tokio::pin!(cancel_timeout);
                tokio::select! {
                    biased;
                    res = &mut start_fut => Some(res),
                    () = &mut cancel_timeout => None,
                }
            };
            match timed {
                Some(res) => res,
                None => {
                    conn.mark_closed();
                    Err(PostgresError::Operational(
                        "cancelled COPY FROM Arrow start timed out while draining wire response"
                            .to_string(),
                    ))
                }
            }
        };

        match start_res {
            Ok(wire_cols) => {
                let (owns_tx, ctx, catalog) = {
                    let conn = lease.connection_mut();
                    let owns = conn.copy_in_owned_tx;
                    conn.copy_in_owned_tx = false;
                    let ctx = conn.codec_context();
                    let cat = conn.type_catalog.clone();
                    (owns, ctx, cat)
                };
                if lease.cancel_claimed() {
                    abort_copy_in_lease(lease, owns_tx, "COPY FROM cancelled").await;
                    return Err(PostgresError::Operational(
                        "COPY FROM Arrow was cancelled during start".to_string(),
                    ));
                }
                if wire_cols != expected_cols {
                    abort_copy_in_lease(lease, owns_tx, "COPY FROM column count mismatch").await;
                    return Err(PostgresError::Protocol(format!(
                        "CopyInResponse column count {wire_cols} does not match expected {expected_cols}"
                    )));
                }
                Ok(CopyFromStream::new_with_encoder_and_plan(
                    lease,
                    wire_cols,
                    owns_tx,
                    ctx,
                    catalog,
                    encoder,
                    Some(plan),
                ))
            }
            Err(err) => {
                if lease.connection_mut().is_closed() || lease.cancel_claimed() {
                    lease.finish_retired().await;
                } else {
                    lease.finish_clean().await;
                }
                Err(err)
            }
        }
    }

    /// Open a binary `COPY FROM STDIN` stream directly from an [`ArrowFfiInput`] (zero IPC
    /// serialization) and flush its initial batch(es) while leaving the stream open for subsequent
    /// [`CopyFromStream::write_arrow_batch`] / [`CopyFromStream::write_arrow_input`] calls.
    pub async fn copy_from_arrow_input_with_generation_as(
        self: &Arc<Self>,
        op_gen: OperationGeneration,
        table_name: &str,
        schema_name: Option<&str>,
        input: ArrowFfiInput,
        columns: Option<&[String]>,
        owner: Option<TransactionOwner>,
    ) -> Result<CopyFromStream, PostgresError> {
        let arrow_schema = input.schema();
        let mut stream = self
            .open_arrow_copy_stream_from_schema(
                op_gen,
                table_name,
                schema_name,
                arrow_schema,
                columns,
                owner,
            )
            .await?;
        stream.write_arrow_input(input).await?;
        Ok(stream)
    }

    /// Stream an entire [`ArrowFfiInput`] through binary `COPY FROM STDIN` and finish with the
    /// inserted row count reported by PostgreSQL `CommandComplete("COPY <n>")`.
    pub async fn load_from_arrow_stream_with_generation_as(
        self: &Arc<Self>,
        op_gen: OperationGeneration,
        table_name: &str,
        schema_name: Option<&str>,
        input: ArrowFfiInput,
        columns: Option<&[String]>,
        owner: Option<TransactionOwner>,
    ) -> Result<u64, PostgresError> {
        let arrow_schema = input.schema();
        let mut stream = self
            .open_arrow_copy_stream_from_schema(
                op_gen,
                table_name,
                schema_name,
                arrow_schema,
                columns,
                owner,
            )
            .await?;
        if let Err(err) = stream.write_arrow_input(input).await {
            let _ = stream.abort("COPY FROM Arrow stream failed").await;
            return Err(err);
        }
        stream.finish().await
    }
}
