use std::io::Cursor;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use arrow_array::RecordBatch;
use arrow_ipc::reader::{FileReader, StreamReader};
use arrow_ipc::writer::StreamWriter;
use arrow_schema::{DataType, Field, Schema};
use duckdb::core::LogicalTypeId;
use duckdb::types::Value as DuckValue;
use duckdb::{CachedStatement, Connection, Statement, params_from_iter};
use vertebra_db::arrow_ffi::{ArrowFfiInput, project_record_batch, resolve_column_indices};
use vertebra_db::arrow_shm::{ShmArrowFrameHeader, ShmArrowStreamWriter};
use vertebra_db::py_broker::next_shm_name;

use crate::errors::DuckDBClientError;
use crate::inner::{
    ArrowResultPayload, BoundParams, BulkLoadSource, ColumnHint, QueryResultSet, ShmArrowPayload,
    TxBulkLoadSource,
};
use crate::sql::validate_sql_identifier;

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
    cancel_flag: &Arc<AtomicBool>,
    use_statement_cache: bool,
) -> Result<QueryResultSet, DuckDBClientError> {
    let prepared = prepare_statement(conn, sql, use_statement_cache)
        .map_err(DuckDBClientError::from_duckdb)?;
    prepared.run(|stmt| collect_rows(stmt, params, cancel_flag))
}

fn collect_rows(
    stmt: &mut Statement<'_>,
    params: &BoundParams,
    cancel_flag: &Arc<AtomicBool>,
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
        let hint = if matches!(
            field.data_type(),
            DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View
        ) && logical_type
            .get_alias()
            .is_some_and(|alias| alias.eq_ignore_ascii_case("JSON"))
        {
            ColumnHint::Json
        } else {
            match logical_type.id() {
                LogicalTypeId::Uuid => ColumnHint::Uuid,
                LogicalTypeId::TimestampTZ => ColumnHint::TimestampTz,
                _ => ColumnHint::Plain,
            }
        };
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

fn serialize_batches_to_ipc_bytes(
    schema: &Arc<Schema>,
    batches: &[RecordBatch],
) -> Result<(Vec<u8>, usize), DuckDBClientError> {
    let total_rows: usize = batches.iter().map(RecordBatch::num_rows).sum();
    let mut ipc_buf = Vec::new();
    {
        let mut writer = StreamWriter::try_new(&mut ipc_buf, schema)
            .map_err(|e| DuckDBClientError::ShmArrow(e.to_string()))?;
        for batch in batches {
            writer
                .write(batch)
                .map_err(|e| DuckDBClientError::ShmArrow(e.to_string()))?;
        }
        writer
            .finish()
            .map_err(|e| DuckDBClientError::ShmArrow(e.to_string()))?;
    }
    Ok((ipc_buf, total_rows))
}

fn serialize_batches_to_shm_payload(
    schema: &Arc<Schema>,
    batches: &[RecordBatch],
) -> Result<ShmArrowPayload, DuckDBClientError> {
    let (ipc_buf, total_rows) = serialize_batches_to_ipc_bytes(schema, batches)?;
    let seg_name = next_shm_name("/vtb-dd", '-');
    let mut shm_writer = ShmArrowStreamWriter::create(&seg_name, ipc_buf.len() + 64, &[])
        .map_err(DuckDBClientError::ShmArrow)?;
    shm_writer
        .append_raw_stream_chunk(&ipc_buf, total_rows)
        .map_err(DuckDBClientError::ShmArrow)?;
    let (shm_name, byte_len, region) = shm_writer
        .finish_unregistered()
        .map_err(DuckDBClientError::ShmArrow)?;
    Ok(ShmArrowPayload {
        shm_name,
        byte_len,
        row_count: total_rows,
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

pub(crate) fn query_arrow_payload_on_conn(
    conn: &mut Connection,
    sql: &str,
    params: &BoundParams,
    batch_size: usize,
    threshold_rows: usize,
    cancel_flag: &Arc<AtomicBool>,
    use_statement_cache: bool,
) -> Result<ArrowResultPayload, DuckDBClientError> {
    let prepared = prepare_statement(conn, sql, use_statement_cache)
        .map_err(DuckDBClientError::from_duckdb)?;
    prepared
        .run(|stmt| collect_arrow_payload(stmt, params, batch_size, threshold_rows, cancel_flag))
}

fn collect_arrow_payload(
    stmt: &mut Statement<'_>,
    params: &BoundParams,
    batch_size: usize,
    threshold_rows: usize,
    cancel_flag: &Arc<AtomicBool>,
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
    let (ipc_buf, total_rows) = serialize_batches_to_ipc_bytes(&schema, &batches)?;
    if threshold_rows > 0 && total_rows < threshold_rows && ipc_buf.len() < 65_536 {
        let columns = schema.fields().iter().map(|f| f.name().clone()).collect();
        return Ok(ArrowResultPayload::Inline {
            ipc_bytes: ipc_buf,
            row_count: total_rows,
            columns,
        });
    }
    let seg_name = next_shm_name("/vtb-dd", '-');
    let mut shm_writer = ShmArrowStreamWriter::create(&seg_name, ipc_buf.len() + 64, &[])
        .map_err(DuckDBClientError::ShmArrow)?;
    shm_writer
        .append_raw_stream_chunk(&ipc_buf, total_rows)
        .map_err(DuckDBClientError::ShmArrow)?;
    let (shm_name, byte_len, region) = shm_writer
        .finish_unregistered()
        .map_err(DuckDBClientError::ShmArrow)?;
    Ok(ArrowResultPayload::Shm {
        shm_name,
        byte_len,
        row_count: total_rows,
        region,
    })
}

pub(crate) fn stream_arrow_shm_batches_on_conn(
    conn: &mut Connection,
    sql: &str,
    params: &BoundParams,
    batch_size: usize,
    cancel_flag: &Arc<AtomicBool>,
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
    cancel_flag: &Arc<AtomicBool>,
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
    let payload = if bytes.len() >= 8 && &bytes[..8] == b"VTBARROW" {
        let header = ShmArrowFrameHeader::from_slice(bytes).map_err(DuckDBClientError::Data)?;
        let byte_len = usize::try_from(header.byte_len).map_err(|_| {
            DuckDBClientError::Data("VTBARROW frame byte_len overflows usize".to_string())
        })?;
        let frame_end = ShmArrowFrameHeader::SIZE
            .checked_add(byte_len)
            .ok_or_else(|| DuckDBClientError::Data("VTBARROW frame size overflow".to_string()))?;
        bytes
            .get(ShmArrowFrameHeader::SIZE..frame_end)
            .ok_or_else(|| {
                DuckDBClientError::Data(format!(
                    "VTBARROW frame declares {frame_end} bytes but buffer holds {}",
                    bytes.len()
                ))
            })?
    } else {
        bytes
    };
    if payload.is_empty() {
        return Err(DuckDBClientError::InvalidInput(
            "Arrow IPC payload is empty".to_string(),
        ));
    }
    if payload.starts_with(b"ARROW1") {
        let reader = FileReader::try_new(Cursor::new(payload), None)
            .map_err(|e| DuckDBClientError::Data(format!("Invalid Arrow IPC file: {e}")))?;
        let schema = reader.schema();
        let mut batches = Vec::new();
        for batch_res in reader {
            let batch = batch_res
                .map_err(|e| DuckDBClientError::Data(format!("Invalid Arrow IPC batch: {e}")))?;
            batches.push(batch);
        }
        Ok((schema, batches))
    } else {
        let reader = StreamReader::try_new(Cursor::new(payload), None)
            .map_err(|e| DuckDBClientError::Data(format!("Invalid Arrow IPC stream: {e}")))?;
        let schema = reader.schema();
        let mut batches = Vec::new();
        for batch_res in reader {
            let batch = batch_res
                .map_err(|e| DuckDBClientError::Data(format!("Invalid Arrow IPC batch: {e}")))?;
            batches.push(batch);
        }
        Ok((schema, batches))
    }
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
    cancel_flag: &Arc<AtomicBool>,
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
    cancel_flag: &Arc<AtomicBool>,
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
