use std::collections::VecDeque;
use std::fmt;
use std::io;
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Condvar, Mutex, Weak};
use std::task::{Context, Poll, Waker};

use arrow_array::RecordBatch;
use arrow_schema::{DataType, Field, Schema, SchemaRef};
use duckdb::types::Value as DuckValue;
use duckdb::{CachedStatement, Connection, InterruptHandle, Statement, params_from_iter};
use vertebra_db::arrow_ffi::{
    ArrowFfiInput, decode_arrow_ipc_or_vtbarrow, project_record_batch, resolve_column_indices,
};
use vertebra_db::arrow_shm::next_shm_name;
use vertebra_db::arrow_shm::{
    ArrowIpcDelivery, ShmArrowBatchWriter, write_batches_to_shm_ipc,
    write_batches_to_shm_unregistered, write_shm_arrow_region_unregistered,
};
use vertebra_db::{ArrowStreamSource, BoxFuture, CancelHandle, TransportError};

use crate::errors::DuckDBClientError;
use crate::inner::{
    ArrowResultPayload, BoundParams, BulkLoadSource, CancelFlag, ColumnHint, DuckDBInner,
    QueryResultSet, ShmArrowPayload, TxBulkLoadSource, column_hint_for_field,
};
use crate::sql::{normalize_named_sql, validate_sql_identifier};

fn resolve_ordered_params<'a>(
    stmt: &duckdb::Statement<'_>,
    params: &'a BoundParams,
) -> Result<Vec<&'a DuckValue>, DuckDBClientError> {
    let expected = stmt.parameter_count();
    match params {
        BoundParams::Empty => {
            if expected != 0 {
                return Err(DuckDBClientError::Programming(format!(
                    "Statement expects {expected} parameters, but none were supplied"
                )));
            }
            Ok(Vec::new())
        }
        BoundParams::Positional(values) => {
            if expected == 0 && values.is_empty() {
                return Ok(Vec::new());
            }
            let mut has_explicit_indices = true;
            let mut resolved = Vec::with_capacity(expected);
            for idx in 1..=expected {
                if let Ok(name) = stmt.parameter_name(idx)
                    && let Ok(parsed_pos) = name.parse::<usize>()
                    && parsed_pos >= 1
                    && parsed_pos <= values.len()
                {
                    resolved.push(&values[parsed_pos - 1]);
                } else {
                    has_explicit_indices = false;
                    break;
                }
            }
            if has_explicit_indices && resolved.len() == expected {
                return Ok(resolved);
            }
            if values.len() != expected {
                return Err(DuckDBClientError::Programming(format!(
                    "Invalid parameter count: passed {}, expected {expected}",
                    values.len()
                )));
            }
            Ok(values.iter().collect())
        }
        BoundParams::Named(map) => {
            let mut ordered = Vec::with_capacity(expected);
            for idx in 1..=expected {
                let raw_name = stmt
                    .parameter_name(idx)
                    .map_err(DuckDBClientError::from_duckdb)?;
                let clean = raw_name
                    .strip_prefix('$')
                    .or_else(|| raw_name.strip_prefix(':'))
                    .unwrap_or(&raw_name);
                let val = map
                    .get(clean)
                    .or_else(|| map.get(&format!("${clean}")))
                    .or_else(|| map.get(&format!(":{clean}")))
                    .ok_or_else(|| {
                        DuckDBClientError::Programming(format!(
                            "Missing named parameter {clean:?} for statement"
                        ))
                    })?;
                ordered.push(val);
            }
            Ok(ordered)
        }
    }
}

enum PreparedStatement<'conn> {
    Cached(CachedStatement<'conn>),
    Fresh(Statement<'conn>),
}

impl PreparedStatement<'_> {
    fn run<T>(
        mut self,
        f: impl FnOnce(&mut Statement<'_>) -> Result<T, DuckDBClientError>,
    ) -> Result<T, DuckDBClientError> {
        let result = match &mut self {
            Self::Cached(stmt) => f(stmt),
            Self::Fresh(stmt) => f(stmt),
        };
        if result.is_err()
            && let Self::Cached(stmt) = self
        {
            stmt.discard();
        }
        result
    }
}

fn prepare_statement<'conn>(
    conn: &'conn Connection,
    sql: &str,
    use_statement_cache: bool,
) -> duckdb::Result<PreparedStatement<'conn>> {
    if use_statement_cache {
        conn.prepare_cached(sql).map(PreparedStatement::Cached)
    } else {
        conn.prepare(sql).map(PreparedStatement::Fresh)
    }
}

pub(crate) fn execute_statement_on_conn(
    conn: &mut Connection,
    sql: &str,
    params: &BoundParams,
    use_statement_cache: bool,
) -> Result<i64, DuckDBClientError> {
    let prepared = match prepare_statement(conn, sql, use_statement_cache) {
        Ok(s) => s,
        Err(duckdb::Error::MultipleStatement) if params.is_empty() => {
            conn.execute_batch(sql)
                .map_err(DuckDBClientError::from_duckdb)?;
            return Ok(0);
        }
        Err(e) => return Err(DuckDBClientError::from_duckdb(e)),
    };
    prepared.run(|stmt| run_execute(stmt, params))
}

fn run_execute(stmt: &mut Statement<'_>, params: &BoundParams) -> Result<i64, DuckDBClientError> {
    let ordered = resolve_ordered_params(stmt, params)?;
    let changed = stmt
        .execute(params_from_iter(ordered))
        .map_err(DuckDBClientError::from_duckdb)?;
    Ok(i64::try_from(changed).unwrap_or(i64::MAX))
}

pub(crate) fn query_rows_on_conn(
    conn: &mut Connection,
    sql: &str,
    params: &BoundParams,
    cancel_flag: &Arc<CancelFlag>,
    use_statement_cache: bool,
) -> Result<QueryResultSet, DuckDBClientError> {
    let prepared = prepare_statement(conn, sql, use_statement_cache)
        .map_err(DuckDBClientError::from_duckdb)?;
    prepared.run(|stmt| collect_rows(stmt, params, cancel_flag))
}

fn collect_rows(
    stmt: &mut Statement<'_>,
    params: &BoundParams,
    cancel_flag: &Arc<CancelFlag>,
) -> Result<QueryResultSet, DuckDBClientError> {
    let ordered = resolve_ordered_params(stmt, params)?;
    stmt.execute(params_from_iter(ordered))
        .map_err(DuckDBClientError::from_duckdb)?;

    // The executed schema is available even when no rows match.
    let schema = stmt.schema();
    let col_count = schema.fields().len();
    let mut columns = Vec::with_capacity(col_count);
    let mut null_columns = Vec::with_capacity(col_count);
    let mut column_hints = Vec::new();
    for (idx, field) in schema.fields().iter().enumerate() {
        columns.push(field.name().clone());
        null_columns.push(matches!(field.data_type(), DataType::Null));
        let logical_type = stmt.column_logical_type(idx);
        let hint = column_hint_for_field(field, &logical_type);
        if hint != ColumnHint::Plain {
            column_hints.resize(col_count, ColumnHint::Plain);
            column_hints[idx] = hint;
        }
    }

    let mut rows = stmt.raw_query();
    let mut out_rows = Vec::new();
    while let Some(row) = rows.next().map_err(DuckDBClientError::from_duckdb)? {
        if cancel_flag.load(Ordering::Acquire) {
            return Err(DuckDBClientError::QueryTimeout(
                "DuckDB query interrupted while fetching rows".to_string(),
            ));
        }
        let mut row_vals = Vec::with_capacity(col_count);
        for (idx, &is_null) in null_columns.iter().enumerate() {
            let val: DuckValue = if is_null {
                DuckValue::Null
            } else {
                row.get(idx).map_err(DuckDBClientError::from_duckdb)?
            };
            row_vals.push(val);
        }
        out_rows.push(row_vals);
    }

    Ok(QueryResultSet {
        columns,
        column_hints,
        rows: out_rows,
    })
}

fn serialize_batches_to_shm_payload(
    schema: &Arc<Schema>,
    batches: &[RecordBatch],
) -> Result<ShmArrowPayload, DuckDBClientError> {
    let seg_name = next_shm_name("/vtb-dd", '-');
    let (shm_name, byte_len, row_count, region) =
        write_batches_to_shm_unregistered(&seg_name, schema, batches)
            .map_err(DuckDBClientError::ShmArrow)?;
    Ok(ShmArrowPayload {
        shm_name,
        byte_len,
        row_count,
        region,
    })
}

fn rechunk_record_batches(batches: Vec<RecordBatch>, target_batch_size: usize) -> Vec<RecordBatch> {
    if target_batch_size == 0 || batches.is_empty() {
        return batches;
    }
    let mut out = Vec::new();
    for batch in batches {
        let num_rows = batch.num_rows();
        if num_rows <= target_batch_size {
            out.push(batch);
        } else {
            let mut offset = 0;
            while offset < num_rows {
                let len = (num_rows - offset).min(target_batch_size);
                out.push(batch.slice(offset, len));
                offset += len;
            }
        }
    }
    out
}

#[derive(Clone, Copy)]
pub(crate) enum ArrowPayloadMode {
    Auto { threshold_rows: usize },
    NamedShm,
}

pub(crate) fn query_arrow_payload_on_conn(
    conn: &mut Connection,
    sql: &str,
    params: &BoundParams,
    batch_size: usize,
    mode: ArrowPayloadMode,
    cancel_flag: &Arc<CancelFlag>,
    use_statement_cache: bool,
) -> Result<ArrowResultPayload, DuckDBClientError> {
    let prepared = prepare_statement(conn, sql, use_statement_cache)
        .map_err(DuckDBClientError::from_duckdb)?;
    prepared.run(|stmt| collect_arrow_payload(stmt, params, batch_size, mode, cancel_flag))
}

fn collect_arrow_payload(
    stmt: &mut Statement<'_>,
    params: &BoundParams,
    batch_size: usize,
    mode: ArrowPayloadMode,
    cancel_flag: &Arc<CancelFlag>,
) -> Result<ArrowResultPayload, DuckDBClientError> {
    let ordered = resolve_ordered_params(stmt, params)?;
    let arrow_iter = stmt
        .query_arrow(params_from_iter(ordered))
        .map_err(DuckDBClientError::from_duckdb)?;
    let schema = arrow_iter.get_schema();
    let mut raw_batches = Vec::new();
    for batch in arrow_iter {
        if cancel_flag.load(Ordering::Acquire) {
            return Err(DuckDBClientError::QueryTimeout(
                "DuckDB Arrow query interrupted".to_string(),
            ));
        }
        raw_batches.push(batch);
    }
    let batches = rechunk_record_batches(raw_batches, batch_size);
    let threshold_rows = match mode {
        ArrowPayloadMode::Auto { threshold_rows } => threshold_rows,
        ArrowPayloadMode::NamedShm => {
            let seg_name = next_shm_name("/vtb-dd", '-');
            let mut writer =
                ShmArrowBatchWriter::create_named(&seg_name, 64 * 1024, schema.as_ref())
                    .map_err(DuckDBClientError::ShmArrow)?;
            for batch in &batches {
                writer.write(batch).map_err(DuckDBClientError::ShmArrow)?;
            }
            let (shm_name, byte_len, row_count, region) = writer
                .finish_unregistered()
                .map_err(DuckDBClientError::ShmArrow)?;
            return Ok(ArrowResultPayload::Shm {
                shm_name,
                byte_len,
                row_count,
                region,
            });
        }
    };
    let seg_name = next_shm_name("/vtb-dd", '-');
    match write_batches_to_shm_ipc(&seg_name, &schema, &batches, threshold_rows)
        .map_err(DuckDBClientError::ShmArrow)?
    {
        ArrowIpcDelivery::Shm {
            shm_name,
            byte_len,
            row_count,
            region,
        } => Ok(ArrowResultPayload::Shm {
            shm_name,
            byte_len,
            row_count,
            region,
        }),
        ArrowIpcDelivery::Inline {
            ipc_bytes,
            row_count,
            columns,
        } => {
            if ipc_bytes.len() < 65_536 {
                return Ok(ArrowResultPayload::Inline {
                    ipc_bytes,
                    row_count,
                    columns,
                });
            }
            let (shm_name, byte_len, region) =
                write_shm_arrow_region_unregistered(&seg_name, &ipc_bytes)
                    .map_err(DuckDBClientError::ShmArrow)?;
            Ok(ArrowResultPayload::Shm {
                shm_name,
                byte_len,
                row_count,
                region,
            })
        }
    }
}

pub(crate) fn stream_arrow_shm_batches_on_conn(
    conn: &mut Connection,
    sql: &str,
    params: &BoundParams,
    batch_size: usize,
    cancel_flag: &Arc<CancelFlag>,
    use_statement_cache: bool,
) -> Result<Vec<ShmArrowPayload>, DuckDBClientError> {
    let prepared = prepare_statement(conn, sql, use_statement_cache)
        .map_err(DuckDBClientError::from_duckdb)?;
    prepared.run(|stmt| collect_arrow_shm_batches(stmt, params, batch_size, cancel_flag))
}

fn collect_arrow_shm_batches(
    stmt: &mut Statement<'_>,
    params: &BoundParams,
    batch_size: usize,
    cancel_flag: &Arc<CancelFlag>,
) -> Result<Vec<ShmArrowPayload>, DuckDBClientError> {
    let ordered = resolve_ordered_params(stmt, params)?;
    let arrow_iter = stmt
        .query_arrow(params_from_iter(ordered))
        .map_err(DuckDBClientError::from_duckdb)?;
    let schema = arrow_iter.get_schema();
    let mut raw_batches = Vec::new();
    for batch in arrow_iter {
        if cancel_flag.load(Ordering::Acquire) {
            return Err(DuckDBClientError::QueryTimeout(
                "DuckDB Arrow stream interrupted".to_string(),
            ));
        }
        raw_batches.push(batch);
    }
    let chunks = rechunk_record_batches(raw_batches, batch_size.max(1));
    if chunks.is_empty() {
        return Ok(vec![serialize_batches_to_shm_payload(&schema, &[])?]);
    }
    let mut payloads = Vec::with_capacity(chunks.len());
    for chunk in chunks {
        payloads.push(serialize_batches_to_shm_payload(
            &schema,
            std::slice::from_ref(&chunk),
        )?);
    }
    Ok(payloads)
}

fn arrow_type_to_duckdb_ddl(dt: &DataType) -> String {
    match dt {
        DataType::Boolean => "BOOLEAN".to_string(),
        DataType::Int8 => "TINYINT".to_string(),
        DataType::Int16 => "SMALLINT".to_string(),
        DataType::Int32 => "INTEGER".to_string(),
        DataType::Int64 => "BIGINT".to_string(),
        DataType::UInt8 => "UTINYINT".to_string(),
        DataType::UInt16 => "USMALLINT".to_string(),
        DataType::UInt32 => "UINTEGER".to_string(),
        DataType::UInt64 => "UBIGINT".to_string(),
        DataType::Float16 | DataType::Float32 => "FLOAT".to_string(),
        DataType::Float64 => "DOUBLE".to_string(),
        DataType::Decimal128(p, s) | DataType::Decimal256(p, s) => format!("DECIMAL({p}, {s})"),
        DataType::Date32 | DataType::Date64 => "DATE".to_string(),
        DataType::Time32(_) | DataType::Time64(_) => "TIME".to_string(),
        DataType::Timestamp(_, Some(_)) => "TIMESTAMPTZ".to_string(),
        DataType::Timestamp(_, None) => "TIMESTAMP".to_string(),
        DataType::Binary
        | DataType::LargeBinary
        | DataType::BinaryView
        | DataType::FixedSizeBinary(_) => "BLOB".to_string(),
        _ => "VARCHAR".to_string(),
    }
}

#[allow(
    clippy::type_complexity,
    reason = "internal helper returns decomposed catalog, schema, table, and quoted table parts"
)]
fn quote_qualified_table(
    table: &str,
) -> Result<(Option<String>, Option<String>, String, String), DuckDBClientError> {
    let parts: Vec<&str> = table
        .split('.')
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .collect();
    if parts.is_empty() || parts.len() > 3 {
        return Err(DuckDBClientError::InvalidInput(format!(
            "Invalid DuckDB table name: {table:?}"
        )));
    }
    for part in &parts {
        let unquoted = part.trim_matches('"');
        validate_sql_identifier(unquoted, "table identifier")?;
    }
    let clean_parts: Vec<String> = parts
        .iter()
        .map(|p| p.trim_matches('"').to_string())
        .collect();
    let quoted_sql = clean_parts
        .iter()
        .map(|p| format!("\"{p}\""))
        .collect::<Vec<_>>()
        .join(".");
    match clean_parts.len() {
        1 => Ok((None, None, clean_parts[0].clone(), quoted_sql)),
        2 => Ok((
            None,
            Some(clean_parts[0].clone()),
            clean_parts[1].clone(),
            quoted_sql,
        )),
        _ => Ok((
            Some(clean_parts[0].clone()),
            Some(clean_parts[1].clone()),
            clean_parts[2].clone(),
            quoted_sql,
        )),
    }
}

pub(crate) fn parse_arrow_ipc_batches(
    bytes: &[u8],
) -> Result<(Arc<Schema>, Vec<RecordBatch>), DuckDBClientError> {
    if bytes.is_empty() {
        return Err(DuckDBClientError::InvalidInput(
            "Arrow IPC payload is empty".to_string(),
        ));
    }
    let input = decode_arrow_ipc_or_vtbarrow(bytes).map_err(|msg| {
        if msg.contains("payload is empty") {
            DuckDBClientError::InvalidInput(msg)
        } else {
            DuckDBClientError::Data(msg)
        }
    })?;
    let schema = input.schema();
    let mut batches = Vec::new();
    for batch_res in input {
        let batch = batch_res
            .map_err(|e| DuckDBClientError::Data(format!("Invalid Arrow IPC batch: {e}")))?;
        batches.push(batch);
    }
    Ok((schema, batches))
}

fn load_arrow_stream_on_conn(
    conn: &mut Connection,
    catalog_opt: Option<&str>,
    schema_opt: Option<&str>,
    table_name: &str,
    quoted_table: &str,
    input: ArrowFfiInput,
    columns: Option<&[String]>,
    create_if_missing: bool,
    capture_batches: bool,
    cancel_flag: &Arc<CancelFlag>,
) -> Result<(i64, Option<TxBulkLoadSource>), DuckDBClientError> {
    let schema = input.schema();
    let (effective_col_names, col_indices) =
        resolve_column_indices(&schema, columns).map_err(DuckDBClientError::Programming)?;
    let effective_fields: Vec<Field> = col_indices
        .iter()
        .map(|&idx| schema.field(idx).clone())
        .collect();

    if create_if_missing && !effective_fields.is_empty() {
        let col_defs = effective_fields
            .iter()
            .map(|f| {
                let clean_col = f.name().replace('"', "\"\"");
                let sql_ty = arrow_type_to_duckdb_ddl(f.data_type());
                format!("\"{clean_col}\" {sql_ty}")
            })
            .collect::<Vec<_>>()
            .join(", ");
        let ddl = format!("CREATE TABLE IF NOT EXISTS {quoted_table} ({col_defs})");
        conn.execute_batch(&ddl)
            .map_err(DuckDBClientError::from_duckdb)?;
    }

    let col_refs: Vec<&str> = effective_col_names.iter().map(String::as_str).collect();
    let mut appender = open_table_appender(
        conn,
        catalog_opt,
        schema_opt,
        table_name,
        if columns.is_some() {
            Some(col_refs.as_slice())
        } else {
            None
        },
    )?;

    let mut total_rows: i64 = 0;
    let mut captured: Option<Vec<RecordBatch>> = capture_batches.then(Vec::new);
    for batch_res in input {
        if cancel_flag.load(Ordering::Acquire) {
            return Err(DuckDBClientError::QueryTimeout(
                "DuckDB bulk load interrupted".to_string(),
            ));
        }
        let batch = batch_res
            .map_err(|e| DuckDBClientError::Data(format!("Invalid Arrow stream batch: {e}")))?;
        if batch.num_rows() == 0 {
            continue;
        }
        if let Some(ref mut replay) = captured {
            replay.push(batch.clone());
        }
        let projected = if columns.is_some() {
            project_record_batch(&batch, &col_indices).map_err(|e| {
                DuckDBClientError::Data(format!("Failed to project Arrow batch: {e}"))
            })?
        } else {
            batch
        };
        total_rows += i64::try_from(projected.num_rows()).unwrap_or(0);
        appender
            .append_record_batch(projected)
            .map_err(DuckDBClientError::from_duckdb)?;
    }
    appender.flush().map_err(DuckDBClientError::from_duckdb)?;
    let tx_source = captured.map(|batches| TxBulkLoadSource::ArrowBatches {
        schema,
        batches: Arc::new(batches),
    });
    Ok((total_rows, tx_source))
}

pub(crate) fn load_arrow_on_conn(
    conn: &mut Connection,
    table: &str,
    source: BulkLoadSource,
    columns: Option<&[String]>,
    create_if_missing: bool,
    capture_for_tx: bool,
    cancel_flag: &Arc<CancelFlag>,
) -> Result<(i64, Option<TxBulkLoadSource>), DuckDBClientError> {
    let (catalog_opt, schema_opt, table_name, quoted_table) = quote_qualified_table(table)?;

    match source {
        BulkLoadSource::ArrowStream(input) => load_arrow_stream_on_conn(
            conn,
            catalog_opt.as_deref(),
            schema_opt.as_deref(),
            &table_name,
            &quoted_table,
            input,
            columns,
            create_if_missing,
            capture_for_tx,
            cancel_flag,
        ),
        BulkLoadSource::ArrowIpc(ipc_bytes) => {
            let (schema, batches) = parse_arrow_ipc_batches(&ipc_bytes)?;
            let input = ArrowFfiInput::from_batches(schema, batches);
            let (total_rows, _) = load_arrow_stream_on_conn(
                conn,
                catalog_opt.as_deref(),
                schema_opt.as_deref(),
                &table_name,
                &quoted_table,
                input,
                columns,
                create_if_missing,
                false,
                cancel_flag,
            )?;
            let tx_source = capture_for_tx.then_some(TxBulkLoadSource::ArrowIpc(ipc_bytes));
            Ok((total_rows, tx_source))
        }
        BulkLoadSource::Rows {
            columns: row_cols,
            rows,
        } => {
            let active_cols: Vec<String> = if let Some(cols) = columns {
                cols.to_vec()
            } else {
                row_cols.clone()
            };
            if create_if_missing && !active_cols.is_empty() {
                let col_defs = active_cols
                    .iter()
                    .enumerate()
                    .map(|(idx, col_name)| {
                        let clean_col = col_name.replace('"', "\"\"");
                        let inferred_ty = rows
                            .first()
                            .and_then(|r| r.get(idx))
                            .map_or("VARCHAR", infer_duck_value_ddl);
                        format!("\"{clean_col}\" {inferred_ty}")
                    })
                    .collect::<Vec<_>>()
                    .join(", ");
                let ddl = format!("CREATE TABLE IF NOT EXISTS {quoted_table} ({col_defs})");
                conn.execute_batch(&ddl)
                    .map_err(DuckDBClientError::from_duckdb)?;
            }
            if rows.is_empty() || active_cols.is_empty() {
                let tx_source = capture_for_tx.then_some(TxBulkLoadSource::Rows {
                    columns: row_cols,
                    rows,
                });
                return Ok((0, tx_source));
            }
            let quoted_cols = active_cols
                .iter()
                .map(|c| format!("\"{}\"", c.replace('"', "\"\"")))
                .collect::<Vec<_>>()
                .join(", ");
            let placeholders = vec!["?"; active_cols.len()].join(", ");
            let insert_sql =
                format!("INSERT INTO {quoted_table} ({quoted_cols}) VALUES ({placeholders})");
            let mut stmt = conn
                .prepare(&insert_sql)
                .map_err(DuckDBClientError::from_duckdb)?;
            let mut count: i64 = 0;
            for row in &rows {
                if cancel_flag.load(Ordering::Acquire) {
                    return Err(DuckDBClientError::QueryTimeout(
                        "DuckDB bulk load interrupted".to_string(),
                    ));
                }
                stmt.execute(params_from_iter(row.iter()))
                    .map_err(DuckDBClientError::from_duckdb)?;
                count += 1;
            }
            let tx_source = capture_for_tx.then_some(TxBulkLoadSource::Rows {
                columns: row_cols,
                rows,
            });
            Ok((count, tx_source))
        }
    }
}

fn open_table_appender<'a>(
    conn: &'a Connection,
    catalog: Option<&str>,
    schema: Option<&str>,
    table: &str,
    columns: Option<&[&str]>,
) -> Result<duckdb::Appender<'a>, DuckDBClientError> {
    let res = match (catalog, schema, columns) {
        (Some(cat), Some(sch), Some(cols)) => {
            conn.appender_with_columns_to_catalog_and_db(table, cat, sch, cols)
        }
        (None, Some(sch), Some(cols)) => conn.appender_with_columns_to_db(table, sch, cols),
        (None, None, Some(cols)) => conn.appender_with_columns(table, cols),
        (Some(cat), Some(sch), None) => conn.appender_to_catalog_and_db(table, cat, sch),
        (None, Some(sch), None) => conn.appender_to_db(table, sch),
        _ => conn.appender(table),
    };
    res.map_err(DuckDBClientError::from_duckdb)
}

const fn infer_duck_value_ddl(val: &DuckValue) -> &'static str {
    match val {
        DuckValue::Boolean(_) => "BOOLEAN",
        DuckValue::TinyInt(_)
        | DuckValue::SmallInt(_)
        | DuckValue::Int(_)
        | DuckValue::BigInt(_) => "BIGINT",
        DuckValue::UTinyInt(_)
        | DuckValue::USmallInt(_)
        | DuckValue::UInt(_)
        | DuckValue::UBigInt(_) => "UBIGINT",
        DuckValue::Float(_) | DuckValue::Double(_) => "DOUBLE",
        DuckValue::Blob(_) => "BLOB",
        _ => "VARCHAR",
    }
}

const DEFAULT_ARROW_STREAM_BATCH_SIZE: usize = 8_192;
const DEFAULT_ARROW_STREAM_CHANNEL_CAPACITY: usize = 4;

/// Map a [`DuckDBClientError`] into an engine-neutral [`TransportError`].
#[must_use]
pub fn duckdb_error_to_transport(err: DuckDBClientError) -> TransportError {
    match err {
        DuckDBClientError::QueryTimeout(_) => TransportError::Cancelled,
        DuckDBClientError::InvalidInput(msg) => TransportError::InvalidConfig(msg),
        DuckDBClientError::Operational(msg) if msg.to_ascii_lowercase().contains("closed") => {
            TransportError::Closed
        }
        other => TransportError::Io(io::Error::other(other.to_string())),
    }
}

struct BoundedBatchQueueState {
    buf: VecDeque<Result<RecordBatch, TransportError>>,
    capacity: usize,
    closed_by_producer: bool,
    closed_by_consumer: bool,
    consumer_waker: Option<Waker>,
}

struct BoundedBatchQueue {
    state: Mutex<BoundedBatchQueueState>,
    space_available: Condvar,
}

impl BoundedBatchQueue {
    fn new(capacity: usize) -> Self {
        let cap = capacity.max(1);
        Self {
            state: Mutex::new(BoundedBatchQueueState {
                buf: VecDeque::with_capacity(cap),
                capacity: cap,
                closed_by_producer: false,
                closed_by_consumer: false,
                consumer_waker: None,
            }),
            space_available: Condvar::new(),
        }
    }

    fn push(&self, item: Result<RecordBatch, TransportError>, cancelled: &AtomicBool) -> bool {
        let mut guard = self
            .state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        while !guard.closed_by_consumer
            && !cancelled.load(Ordering::Acquire)
            && guard.buf.len() >= guard.capacity
        {
            guard = self
                .space_available
                .wait(guard)
                .unwrap_or_else(std::sync::PoisonError::into_inner);
        }
        if guard.closed_by_consumer {
            return false;
        }
        if cancelled.load(Ordering::Acquire) && item.is_ok() {
            return false;
        }
        guard.buf.push_back(item);
        let waker = guard.consumer_waker.take();
        drop(guard);
        if let Some(waker) = waker {
            waker.wake();
        }
        true
    }

    fn close_producer(&self) {
        let mut guard = self
            .state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        guard.closed_by_producer = true;
        let waker = guard.consumer_waker.take();
        drop(guard);
        if let Some(waker) = waker {
            waker.wake();
        }
    }

    fn notify_cancelled(&self) {
        let mut guard = self
            .state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let waker = guard.consumer_waker.take();
        self.space_available.notify_all();
        drop(guard);
        if let Some(waker) = waker {
            waker.wake();
        }
    }

    fn close_consumer(&self) {
        let mut guard = self
            .state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        guard.closed_by_consumer = true;
        guard.buf.clear();
        guard.consumer_waker = None;
        self.space_available.notify_all();
    }

    fn poll_pop(&self, cx: &mut Context<'_>) -> Poll<Option<Result<RecordBatch, TransportError>>> {
        let mut guard = self
            .state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if let Some(item) = guard.buf.pop_front() {
            self.space_available.notify_one();
            return Poll::Ready(Some(item));
        }
        if guard.closed_by_producer {
            return Poll::Ready(None);
        }
        match &mut guard.consumer_waker {
            Some(existing) if existing.will_wake(cx.waker()) => {}
            slot => *slot = Some(cx.waker().clone()),
        }
        Poll::Pending
    }
}

struct ProducerCloseGuard {
    queue: Arc<BoundedBatchQueue>,
}

impl Drop for ProducerCloseGuard {
    fn drop(&mut self) {
        self.queue.close_producer();
    }
}

/// Out-of-band [`CancelHandle`] backed by a DuckDB [`InterruptHandle`].
pub struct DuckDBCancelHandle {
    interrupt_handle: Arc<InterruptHandle>,
    cancelled: Arc<AtomicBool>,
    queue: Mutex<Option<Weak<BoundedBatchQueue>>>,
}

impl fmt::Debug for DuckDBCancelHandle {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("DuckDBCancelHandle")
            .field("cancelled", &self.cancelled.load(Ordering::Acquire))
            .finish()
    }
}

impl DuckDBCancelHandle {
    /// Create a cancellation handle bound to `conn`'s [`InterruptHandle`].
    #[must_use]
    pub fn from_connection(conn: &Connection) -> Self {
        Self::new(conn.interrupt_handle())
    }

    /// Wrap an existing [`duckdb::InterruptHandle`].
    #[must_use]
    pub fn new(interrupt_handle: Arc<InterruptHandle>) -> Self {
        Self {
            interrupt_handle,
            cancelled: Arc::new(AtomicBool::new(false)),
            queue: Mutex::new(None),
        }
    }

    /// Return `true` once cancellation has been signaled.
    #[must_use]
    pub fn is_cancelled(&self) -> bool {
        self.cancelled.load(Ordering::Acquire)
    }

    fn bind_queue(&self, queue: &Arc<BoundedBatchQueue>) {
        let mut guard = self
            .queue
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        *guard = Some(Arc::downgrade(queue));
    }

    fn interrupt_background(&self) {
        self.interrupt_handle.interrupt();
    }
}

impl CancelHandle for DuckDBCancelHandle {
    fn cancel(&self) -> BoxFuture<'_, Result<(), TransportError>> {
        self.cancelled.store(true, Ordering::SeqCst);
        self.interrupt_handle.interrupt();
        let queue = self
            .queue
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .as_ref()
            .and_then(Weak::upgrade);
        if let Some(q) = queue {
            q.notify_cancelled();
        }
        Box::pin(async { Ok(()) })
    }
}

/// Pure-Rust [`ArrowStreamSource`] streaming bounded Arrow [`RecordBatch`] chunks from a live
/// DuckDB query paired with a [`DuckDBCancelHandle`].
pub struct DuckDBArrowStream {
    schema: SchemaRef,
    queue: Arc<BoundedBatchQueue>,
    cancel: Arc<DuckDBCancelHandle>,
    stopped: Arc<AtomicBool>,
    finished: bool,
}

impl DuckDBArrowStream {
    /// Open a streaming Arrow query against a cloned connection from `inner`.
    pub fn open(
        inner: &DuckDBInner,
        sql: impl Into<String>,
        params: BoundParams,
        batch_size: usize,
    ) -> Result<Self, TransportError> {
        let sql = sql.into();
        if inner.closed.load(Ordering::Acquire) {
            return Err(TransportError::Closed);
        }
        if sql.contains('\0') {
            return Err(TransportError::InvalidConfig(
                "SQL statement must not contain NUL bytes".to_string(),
            ));
        }
        let facts = inner.statement_facts(&sql);
        if inner.read_only && facts.mutating {
            return Err(TransportError::InvalidConfig(
                "Cannot execute mutating SQL statement in read-only mode".to_string(),
            ));
        }
        let effective_sql = match &params {
            BoundParams::Named(_) => facts.named_sql.to_string(),
            _ => sql,
        };
        let conn = inner
            .clone_pinned_connection()
            .map_err(duckdb_error_to_transport)?;
        let cancel = Arc::new(DuckDBCancelHandle::from_connection(&conn));
        Self::open_connection_with_cancel(conn, effective_sql, params, batch_size, cancel)
    }

    /// Open a streaming Arrow query on an owned [`duckdb::Connection`].
    pub fn open_connection(
        conn: Connection,
        sql: impl Into<String>,
        params: BoundParams,
        batch_size: usize,
    ) -> Result<Self, TransportError> {
        let cancel = Arc::new(DuckDBCancelHandle::from_connection(&conn));
        Self::open_connection_with_cancel(conn, sql, params, batch_size, cancel)
    }

    /// Open a streaming Arrow query on an owned [`duckdb::Connection`] with a caller-supplied
    /// [`DuckDBCancelHandle`] so cancellation can interrupt even initial execution.
    pub fn open_connection_with_cancel(
        conn: Connection,
        sql: impl Into<String>,
        params: BoundParams,
        batch_size: usize,
        cancel: Arc<DuckDBCancelHandle>,
    ) -> Result<Self, TransportError> {
        let sql = sql.into();
        if sql.contains('\0') {
            return Err(TransportError::InvalidConfig(
                "SQL statement must not contain NUL bytes".to_string(),
            ));
        }
        if cancel.is_cancelled() {
            return Err(TransportError::Cancelled);
        }
        let effective_sql = match &params {
            BoundParams::Named(_) => normalize_named_sql(&sql),
            _ => sql,
        };
        let target_batch_size = if batch_size == 0 {
            DEFAULT_ARROW_STREAM_BATCH_SIZE
        } else {
            batch_size
        };

        let queue = Arc::new(BoundedBatchQueue::new(
            DEFAULT_ARROW_STREAM_CHANNEL_CAPACITY,
        ));
        cancel.bind_queue(&queue);
        let stopped = Arc::new(AtomicBool::new(false));
        let (schema_tx, schema_rx) =
            std::sync::mpsc::sync_channel::<Result<SchemaRef, TransportError>>(1);

        let producer_queue = Arc::clone(&queue);
        let producer_cancel = Arc::clone(&cancel);
        let producer_stopped = Arc::clone(&stopped);
        std::thread::Builder::new()
            .name("vertebra-duckdb-arrow".to_string())
            .spawn(move || {
                let _close_guard = ProducerCloseGuard {
                    queue: Arc::clone(&producer_queue),
                };
                if producer_cancel.is_cancelled() {
                    let _ = schema_tx.send(Err(TransportError::Cancelled));
                    return;
                }
                let mut stmt = match conn.prepare(&effective_sql) {
                    Ok(stmt) => stmt,
                    Err(err) => {
                        let mapped = if producer_cancel.is_cancelled() {
                            TransportError::Cancelled
                        } else {
                            duckdb_error_to_transport(DuckDBClientError::from_duckdb(err))
                        };
                        let _ = schema_tx.send(Err(mapped));
                        return;
                    }
                };
                let ordered = match resolve_ordered_params(&stmt, &params) {
                    Ok(ordered) => ordered,
                    Err(err) => {
                        let _ = schema_tx.send(Err(duckdb_error_to_transport(err)));
                        return;
                    }
                };
                let arrow_iter = match stmt.query_arrow(params_from_iter(ordered)) {
                    Ok(iter) => iter,
                    Err(err) => {
                        let mapped = if producer_cancel.is_cancelled() {
                            TransportError::Cancelled
                        } else {
                            duckdb_error_to_transport(DuckDBClientError::from_duckdb(err))
                        };
                        let _ = schema_tx.send(Err(mapped));
                        return;
                    }
                };
                let schema = arrow_iter.get_schema();
                if schema_tx.send(Ok(schema)).is_err() {
                    return;
                }

                for batch in arrow_iter {
                    if producer_stopped.load(Ordering::Acquire) {
                        return;
                    }
                    if producer_cancel.is_cancelled() {
                        let _ = producer_queue
                            .push(Err(TransportError::Cancelled), &producer_cancel.cancelled);
                        return;
                    }
                    let num_rows = batch.num_rows();
                    if num_rows == 0 {
                        continue;
                    }
                    if num_rows <= target_batch_size {
                        if !producer_queue.push(Ok(batch), &producer_cancel.cancelled) {
                            return;
                        }
                    } else {
                        let mut offset = 0;
                        while offset < num_rows {
                            if producer_stopped.load(Ordering::Acquire) {
                                return;
                            }
                            if producer_cancel.is_cancelled() {
                                let _ = producer_queue.push(
                                    Err(TransportError::Cancelled),
                                    &producer_cancel.cancelled,
                                );
                                return;
                            }
                            let len = (num_rows - offset).min(target_batch_size);
                            if !producer_queue
                                .push(Ok(batch.slice(offset, len)), &producer_cancel.cancelled)
                            {
                                return;
                            }
                            offset += len;
                        }
                    }
                }

                if producer_cancel.is_cancelled() && !producer_stopped.load(Ordering::Acquire) {
                    let _ = producer_queue
                        .push(Err(TransportError::Cancelled), &producer_cancel.cancelled);
                }
            })?;

        let schema = schema_rx.recv().map_err(|_| TransportError::Closed)??;
        Ok(Self {
            schema,
            queue,
            cancel,
            stopped,
            finished: false,
        })
    }
}

impl ArrowStreamSource for DuckDBArrowStream {
    fn schema(&self) -> SchemaRef {
        Arc::clone(&self.schema)
    }

    fn poll_next_batch(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Result<RecordBatch, TransportError>>> {
        if self.finished {
            return Poll::Ready(None);
        }
        if self.cancel.is_cancelled() {
            self.finished = true;
            self.stopped.store(true, Ordering::Release);
            self.queue.close_consumer();
            return Poll::Ready(Some(Err(TransportError::Cancelled)));
        }
        match self.queue.poll_pop(cx) {
            Poll::Ready(Some(Ok(batch))) => Poll::Ready(Some(Ok(batch))),
            Poll::Ready(Some(Err(err))) => {
                self.finished = true;
                self.stopped.store(true, Ordering::Release);
                self.queue.close_consumer();
                Poll::Ready(Some(Err(err)))
            }
            Poll::Ready(None) => {
                self.finished = true;
                Poll::Ready(None)
            }
            Poll::Pending => {
                if self.cancel.is_cancelled() {
                    self.finished = true;
                    self.stopped.store(true, Ordering::Release);
                    self.queue.close_consumer();
                    return Poll::Ready(Some(Err(TransportError::Cancelled)));
                }
                Poll::Pending
            }
        }
    }

    fn cancel_handle(&self) -> Option<Arc<dyn CancelHandle>> {
        Some(Arc::clone(&self.cancel) as Arc<dyn CancelHandle>)
    }
}

impl Drop for DuckDBArrowStream {
    fn drop(&mut self) {
        self.stopped.store(true, Ordering::Release);
        self.queue.close_consumer();
        if !self.finished {
            self.cancel.interrupt_background();
        }
    }
}

#[cfg(test)]
mod arrow_stream_tests {
    use std::time::Duration;

    use arrow_array::{
        Array, BooleanArray, Float64Array, Int64Array, RecordBatchReader, StringArray,
    };
    use vertebra_db::runtime::block_on_runtime;
    use vertebra_db::{ArrowStreamBlockingReader, ArrowStreamSourceExt};

    use super::*;

    fn open_test_inner() -> Arc<DuckDBInner> {
        DuckDBInner::open(
            ":memory:",
            false,
            2,
            None,
            Some(2),
            None,
            false,
            false,
            false,
            None,
            None,
            None,
        )
        .expect("open in-memory DuckDBInner")
    }

    #[test]
    fn duckdb_arrow_stream_multi_batch_and_schema_parity() {
        let inner = open_test_inner();
        let flag = CancelFlag::new(0);
        inner
            .execute_sql(
                "CREATE TABLE items (id BIGINT, label VARCHAR, score DOUBLE, active BOOLEAN)"
                    .to_string(),
                BoundParams::Empty,
                &flag,
            )
            .expect("create table");
        inner
            .execute_sql(
                "INSERT INTO items SELECT i, CASE WHEN i % 3 = 0 THEN NULL ELSE 'item_' || CAST(i AS VARCHAR) END, i * 1.5, i % 2 = 0 FROM range(1, 12) t(i)"
                    .to_string(),
                BoundParams::Empty,
                &flag,
            )
            .expect("seed rows");

        let mut stream = DuckDBArrowStream::open(
            &inner,
            "SELECT id, label, score, active FROM items ORDER BY id",
            BoundParams::Empty,
            4,
        )
        .expect("open DuckDBArrowStream");

        let schema = stream.schema();
        assert_eq!(schema.fields().len(), 4);
        assert_eq!(schema.field(0).name(), "id");
        assert_eq!(schema.field(0).data_type(), &DataType::Int64);
        assert_eq!(schema.field(1).name(), "label");
        assert_eq!(schema.field(1).data_type(), &DataType::Utf8);
        assert_eq!(schema.field(2).name(), "score");
        assert_eq!(schema.field(2).data_type(), &DataType::Float64);
        assert_eq!(schema.field(3).name(), "active");
        assert_eq!(schema.field(3).data_type(), &DataType::Boolean);

        let batches = block_on_runtime(async {
            let mut out = Vec::new();
            while let Some(res) = stream.next_batch().await {
                let batch = res.expect("valid batch");
                assert_eq!(batch.schema(), schema);
                out.push(batch);
            }
            assert!(stream.next_batch().await.is_none());
            out
        });

        let row_counts: Vec<usize> = batches.iter().map(RecordBatch::num_rows).collect();
        assert_eq!(row_counts, vec![4, 4, 3]);

        let ids: Vec<i64> = batches
            .iter()
            .flat_map(|b| {
                let arr = b
                    .column(0)
                    .as_any()
                    .downcast_ref::<Int64Array>()
                    .expect("Int64Array");
                (0..arr.len()).map(|i| arr.value(i)).collect::<Vec<_>>()
            })
            .collect();
        assert_eq!(ids, (1..=11).collect::<Vec<_>>());

        let first_labels = batches[0]
            .column(1)
            .as_any()
            .downcast_ref::<StringArray>()
            .expect("StringArray");
        assert_eq!(first_labels.value(0), "item_1");
        assert!(first_labels.is_null(2));

        let first_scores = batches[0]
            .column(2)
            .as_any()
            .downcast_ref::<Float64Array>()
            .expect("Float64Array");
        assert!((first_scores.value(0) - 1.5).abs() < f64::EPSILON);

        let first_flags = batches[0]
            .column(3)
            .as_any()
            .downcast_ref::<BooleanArray>()
            .expect("BooleanArray");
        assert!(!first_flags.value(0));
        assert!(first_flags.value(1));
    }

    #[test]
    fn duckdb_arrow_stream_zero_row_preserves_schema() {
        let conn = Connection::open_in_memory().expect("open memory");
        conn.execute_batch("CREATE TABLE empty_tbl (id BIGINT, name VARCHAR, amount DOUBLE)")
            .expect("create empty_tbl");

        let mut stream = DuckDBArrowStream::open_connection(
            conn,
            "SELECT id, name, amount FROM empty_tbl WHERE 1 = 0",
            BoundParams::Empty,
            16,
        )
        .expect("open zero-row stream");

        let schema = stream.schema();
        assert_eq!(schema.fields().len(), 3);
        assert_eq!(schema.field(0).name(), "id");
        assert_eq!(schema.field(0).data_type(), &DataType::Int64);
        assert_eq!(schema.field(1).name(), "name");
        assert_eq!(schema.field(1).data_type(), &DataType::Utf8);
        assert_eq!(schema.field(2).name(), "amount");
        assert_eq!(schema.field(2).data_type(), &DataType::Float64);

        block_on_runtime(async {
            assert!(stream.next_batch().await.is_none());
            assert!(stream.next_batch().await.is_none());
        });
    }

    #[test]
    fn duckdb_arrow_stream_cancel_handle_interrupts_stream_and_live_query() {
        let conn = Connection::open_in_memory().expect("open memory");
        let mut stream = DuckDBArrowStream::open_connection(
            conn,
            "SELECT i, 'v' || CAST(i AS VARCHAR) AS label FROM range(10000) t(i)",
            BoundParams::Empty,
            8,
        )
        .expect("open stream");

        let cancel = stream.cancel_handle().expect("cancel handle");
        block_on_runtime(async {
            let first = stream
                .next_batch()
                .await
                .expect("first batch")
                .expect("ok batch");
            assert_eq!(first.num_rows(), 8);

            cancel.cancel().await.expect("cancel signal");
            let err = stream
                .next_batch()
                .await
                .expect("error after cancel")
                .expect_err("must fail with Cancelled");
            assert!(matches!(err, TransportError::Cancelled));
            assert_eq!(err.sqlstate(), Some("57014"));
            assert!(stream.next_batch().await.is_none());
        });

        let heavy_conn = Connection::open_in_memory().expect("open heavy conn");
        let heavy_cancel = Arc::new(DuckDBCancelHandle::from_connection(&heavy_conn));
        let cancel_bg = Arc::clone(&heavy_cancel);
        let stop_loop = Arc::new(AtomicBool::new(false));
        let stop_bg = Arc::clone(&stop_loop);
        let interrupter = std::thread::spawn(move || {
            while !stop_bg.load(Ordering::Acquire) {
                std::thread::sleep(Duration::from_millis(2));
                block_on_runtime(cancel_bg.cancel()).expect("cancel");
            }
        });

        let res = DuckDBArrowStream::open_connection_with_cancel(
            heavy_conn,
            "SELECT max(random() * i) FROM range(100000000000) t(i)",
            BoundParams::Empty,
            1024,
            heavy_cancel,
        );
        stop_loop.store(true, Ordering::Release);
        interrupter.join().expect("join interrupter");
        let err = match res {
            Ok(_) => panic!("interrupted heavy query must fail with Cancelled"),
            Err(err) => err,
        };
        assert!(matches!(err, TransportError::Cancelled));
        assert_eq!(err.sqlstate(), Some("57014"));
    }

    #[test]
    fn duckdb_arrow_stream_error_mapping_and_blocking_reader() {
        let conn = Connection::open_in_memory().expect("open memory");
        let bad_sql = DuckDBArrowStream::open_connection(
            conn,
            "SELECT * FROM missing_table_xyz",
            BoundParams::Empty,
            16,
        );
        assert!(matches!(bad_sql, Err(TransportError::Io(_))));

        let nul_conn = Connection::open_in_memory().expect("open memory");
        let nul_err =
            DuckDBArrowStream::open_connection(nul_conn, "SELECT 1\0", BoundParams::Empty, 16);
        assert!(matches!(nul_err, Err(TransportError::InvalidConfig(_))));

        let inner = open_test_inner();
        inner.close_all();
        let closed_err = DuckDBArrowStream::open(&inner, "SELECT 1", BoundParams::Empty, 16);
        assert!(matches!(closed_err, Err(TransportError::Closed)));

        let reader_conn = Connection::open_in_memory().expect("open memory");
        let stream = DuckDBArrowStream::open_connection(
            reader_conn,
            "SELECT i FROM range(5) t(i)",
            BoundParams::Empty,
            2,
        )
        .expect("open reader stream");
        let reader = ArrowStreamBlockingReader::new(Box::new(stream));
        assert_eq!(reader.schema().fields().len(), 1);
        let counts: Vec<usize> = reader.map(|r| r.expect("batch").num_rows()).collect();
        assert_eq!(counts, vec![2, 2, 1]);
    }
}
