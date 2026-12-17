//! Shared statement execution runner (`Db2StatementRunner`) for PEP 249 cursors and single-call
//! client/pool/broker operations.

use std::future::Future;
use std::time::Duration;

use vertebra_db::py_cursor::PlanLruCache;

use crate::codecs::{
    Db2CellValue, Db2ColumnMeta, Db2Param, Db2SqlType, cell_from_upstream,
    count_qmark_placeholders, param_to_upstream,
};
use crate::connection::{Db2Connection, PreparedPlanEntry};
use crate::errors::Db2Error;
use crate::transport::Db2CancelHandle;

/// Complete outcome of executing a single SQL statement through [`Db2StatementRunner`].
#[derive(Clone, Debug)]
pub struct Db2StatementOutcome {
    pub columns: Vec<Db2ColumnMeta>,
    pub rows: Vec<Vec<Db2CellValue>>,
    pub rowcount: i64,
    pub lastrowid: Option<i64>,
    pub has_result_set: bool,
}

/// Extract the leading SQL keyword (uppercased), skipping whitespace, `--` line comments, and
/// `/* ... */` block comments.
pub(crate) fn leading_sql_keyword(sql: &str) -> Option<String> {
    let bytes = sql.as_bytes();
    let len = bytes.len();
    let mut i = 0usize;

    loop {
        while i < len && bytes[i].is_ascii_whitespace() {
            i += 1;
        }
        if i + 1 < len && bytes[i] == b'-' && bytes[i + 1] == b'-' {
            i += 2;
            while i < len && bytes[i] != b'\n' {
                i += 1;
            }
            continue;
        }
        if i + 1 < len && bytes[i] == b'/' && bytes[i + 1] == b'*' {
            i += 2;
            while i + 1 < len {
                if bytes[i] == b'*' && bytes[i + 1] == b'/' {
                    i += 2;
                    break;
                }
                i += 1;
            }
            continue;
        }
        break;
    }

    let start = i;
    while i < len && (bytes[i].is_ascii_alphabetic() || bytes[i] == b'_') {
        i += 1;
    }
    if i == start {
        return None;
    }
    Some(sql[start..i].to_ascii_uppercase())
}

/// Return `true` when `sql` is a statement that produces a DRDA query result set.
pub(crate) fn sql_returns_rows(sql: &str) -> bool {
    matches!(
        leading_sql_keyword(sql).as_deref(),
        Some("SELECT" | "WITH" | "VALUES" | "TABLE" | "EXPLAIN" | "SHOW")
    )
}

fn sql_is_insert(sql: &str) -> bool {
    matches!(leading_sql_keyword(sql).as_deref(), Some("INSERT"))
}

/// Validate SQL text (non-empty, no NUL bytes) and compare cached `?` placeholder arity against
/// `param_len`.
pub(crate) fn validate_sql_and_arity(
    plan_cache: &mut PlanLruCache<PreparedPlanEntry>,
    sql: &str,
    param_len: usize,
) -> Result<usize, Db2Error> {
    if sql.contains('\0') {
        return Err(Db2Error::programming(
            "SQL statement must not contain NUL bytes",
        ));
    }
    if sql.trim().is_empty() {
        return Err(Db2Error::programming("SQL statement must not be empty"));
    }

    let expected = if let Some(entry) = plan_cache.get(sql) {
        entry.param_count
    } else {
        let count = count_qmark_placeholders(sql);
        let entry = PreparedPlanEntry {
            sql: sql.into(),
            param_count: count,
        };
        plan_cache.insert(entry.sql.clone(), entry);
        count
    };

    if expected != param_len {
        return Err(Db2Error::programming(format!(
            "Db2 parameter count mismatch: expected {expected} `?` placeholder(s), got {param_len}"
        )));
    }
    Ok(expected)
}

/// Validate `sql` and check `params.len()` against the connection's cached `?` placeholder count.
pub(crate) fn validate_and_plan(
    conn: &mut Db2Connection,
    sql: &str,
    params: &[Db2Param],
) -> Result<(), Db2Error> {
    validate_sql_and_arity(&mut conn.plan_cache, sql, params.len())?;
    Ok(())
}

/// Run an async Db2 operation bounded by `timeout`, triggering `cancel.interrupt()` on expiry.
///
/// Returns `Ok(result)` if the future finishes in time, or `Err(QueryCancelled)` on timeout.
pub(crate) async fn run_with_timeout_handle<T>(
    timeout: Duration,
    cancel: &Db2CancelHandle,
    fut: impl Future<Output = Result<T, Db2Error>>,
) -> Result<(T, bool), (Db2Error, bool)> {
    match tokio::time::timeout(timeout, fut).await {
        Ok(Ok(val)) => Ok((val, false)),
        Ok(Err(err)) => Err((err, false)),
        Err(_) => {
            if cancel.is_supported() {
                let _ = cancel.interrupt().await;
            }
            Err((Db2Error::cancelled("query timed out"), true))
        }
    }
}

/// Synthesize fallback column metadata when a DRDA peer (such as a replay fixture) omits
/// `SQLDARD` and only sends `QRYDSC` + `QRYDTA`.
pub(crate) fn infer_columns_from_values(values: &[justybase_db2::Db2Value]) -> Vec<Db2ColumnMeta> {
    values
        .iter()
        .enumerate()
        .map(|(idx, val)| {
            let sql_type = match val {
                justybase_db2::Db2Value::Boolean(_) => crate::codecs::Db2SqlType::Boolean,
                justybase_db2::Db2Value::Integer(_) => crate::codecs::Db2SqlType::Integer,
                justybase_db2::Db2Value::Float(_) => crate::codecs::Db2SqlType::Double,
                justybase_db2::Db2Value::Decimal(_) => crate::codecs::Db2SqlType::Decimal {
                    precision: 31,
                    scale: 0,
                },
                justybase_db2::Db2Value::Bytes(_) => crate::codecs::Db2SqlType::VarBinary,
                justybase_db2::Db2Value::Lob(_)
                | justybase_db2::Db2Value::ProgressiveLobReference { .. } => {
                    crate::codecs::Db2SqlType::Blob
                }
                justybase_db2::Db2Value::Null | justybase_db2::Db2Value::Text(_) => {
                    crate::codecs::Db2SqlType::VarChar
                }
            };
            Db2ColumnMeta {
                name: format!("col_{idx}"),
                sql_type,
                nullable: true,
                display_size: None,
                precision: None,
                scale: None,
            }
        })
        .collect()
}

/// Run `fut` bounded by `conn.config.query_timeout_ms`, triggering `conn.cancel.interrupt()`
/// when supported and returning `Db2Error::cancelled("query timed out")` on expiry.
#[allow(
    dead_code,
    reason = "pub(crate) timeout helper specified by t12, tested in runner::tests and available to downstream tasks"
)]
pub(crate) async fn with_timeout<T>(
    conn: &Db2Connection,
    fut: impl Future<Output = Result<T, Db2Error>>,
) -> Result<T, Db2Error> {
    let timeout = Duration::from_millis(conn.config.query_timeout_ms);
    match run_with_timeout_handle(timeout, &conn.cancel, fut).await {
        Ok((val, _)) => Ok(val),
        Err((err, _)) => Err(err),
    }
}

/// Extract the first column of the first row from `outcome`, or return `NotFoundError`.
pub fn extract_first_scalar(outcome: Db2StatementOutcome) -> Result<Db2CellValue, Db2Error> {
    outcome
        .rows
        .into_iter()
        .next()
        .and_then(|row| row.into_iter().next())
        .ok_or_else(|| Db2Error::not_found("query returned no rows"))
}

fn parse_identity_value(cell: &Db2CellValue) -> Option<i64> {
    match cell {
        Db2CellValue::Null => None,
        Db2CellValue::Int64(v) => Some(*v),
        Db2CellValue::Decimal(text) | Db2CellValue::String(text) => {
            let integral = text.trim().split('.').next().unwrap_or_default();
            integral.parse::<i64>().ok()
        }
        _ => None,
    }
}

async fn read_identity_val_local(conn: &mut Db2Connection) -> Result<Option<i64>, Db2Error> {
    let mut identity: Option<i64> = None;
    let res: Result<(), Result<Db2Error, justybase_db2::Db2Error>> = {
        match conn
            .upstream_mut()
            .query_stream("SELECT IDENTITY_VAL_LOCAL() AS LAST_ID FROM SYSIBM.SYSDUMMY1")
            .await
        {
            Ok(mut reader) => {
                let columns: Vec<Db2ColumnMeta> = reader
                    .columns()
                    .iter()
                    .map(Db2ColumnMeta::from_upstream)
                    .collect();
                let read_res: Result<(), Db2Error> = async {
                    if let Some(row_ref) = reader.next_ref().await.map_err(Db2Error::from)?
                        && let (Some(col), Some(val_ref)) = (columns.first(), row_ref.get(0))
                    {
                        let cell = cell_from_upstream(&val_ref, col)?;
                        identity = parse_identity_value(&cell);
                    }
                    Ok(())
                }
                .await;
                let close_res = reader.close().await;
                match (read_res, close_res) {
                    (Ok(()), Ok(())) => Ok(()),
                    (Err(err), _) => Err(Ok(err)),
                    (Ok(()), Err(err)) => Err(Err(err)),
                }
            }
            Err(err) => Err(Err(err)),
        }
    };
    conn.sync_broken_from_upstream();
    match res {
        Ok(()) => Ok(identity),
        Err(Ok(err)) => Err(err),
        Err(Err(upstream_err)) => Err(conn.record_upstream_error(upstream_err)),
    }
}

fn decode_utf16be_to_string(bytes: &[u8], col_name: &str) -> Result<String, Db2Error> {
    if !bytes.len().is_multiple_of(2) {
        return Err(Db2Error::data(format!(
            "Db2 DBCLOB column `{col_name}` has odd byte length {}",
            bytes.len()
        )));
    }
    let (chunks, _) = bytes.as_chunks::<2>();
    let units: Vec<u16> = chunks
        .iter()
        .map(|pair| u16::from_be_bytes(*pair))
        .collect();
    String::from_utf16(&units).map_err(|err| {
        Db2Error::data(format!(
            "Db2 DBCLOB column `{col_name}` contains invalid UTF-16: {err}"
        ))
    })
}

trait LobChunkSource {
    async fn next_chunk(&mut self) -> Result<Option<Vec<u8>>, Db2Error>;
    async fn close(self) -> Result<(), Db2Error>;
}

impl LobChunkSource for justybase_db2::Db2LobReader<'_, '_> {
    async fn next_chunk(&mut self) -> Result<Option<Vec<u8>>, Db2Error> {
        justybase_db2::Db2LobReader::next_chunk(self)
            .await
            .map_err(Db2Error::from)
    }

    async fn close(self) -> Result<(), Db2Error> {
        justybase_db2::Db2LobReader::close(self)
            .await
            .map_err(Db2Error::from)
    }
}

async fn read_bounded_lob_bytes<R: LobChunkSource>(
    mut lob_reader: R,
    capacity: usize,
    col_name: &str,
    max_lob_bytes: usize,
) -> Result<Vec<u8>, Db2Error> {
    let mut raw = Vec::with_capacity(capacity);
    loop {
        match lob_reader.next_chunk().await {
            Ok(Some(chunk)) => {
                if raw.len().saturating_add(chunk.len()) > max_lob_bytes {
                    let _ = lob_reader.close().await;
                    return Err(Db2Error::data(format!(
                        "Db2 progressive LOB in column `{col_name}` exceeded broker cap ({max_lob_bytes} bytes)"
                    )));
                }
                raw.extend_from_slice(&chunk);
            }
            Ok(None) => break,
            Err(err) => {
                let _ = lob_reader.close().await;
                return Err(err);
            }
        }
    }
    lob_reader.close().await?;
    Ok(raw)
}

async fn materialize_lob_cell(
    reader: &mut justybase_db2::Db2RowReader<'_>,
    lob: &justybase_db2::Db2LobValue,
    col_name: &str,
    max_lob_bytes: usize,
) -> Result<Db2CellValue, Db2Error> {
    if lob.byte_length > max_lob_bytes as u64 {
        return Err(Db2Error::data(format!(
            "Db2 progressive LOB in column `{col_name}` ({} bytes) exceeds broker cap ({max_lob_bytes} bytes)",
            lob.byte_length
        )));
    }
    let capacity = usize::try_from(lob.byte_length).unwrap_or(max_lob_bytes);
    let lob_reader = reader.open_lob(lob).await.map_err(Db2Error::from)?;
    let raw = read_bounded_lob_bytes(lob_reader, capacity, col_name, max_lob_bytes).await?;
    match lob.encoding {
        justybase_db2::Db2LobEncoding::Binary => Ok(Db2CellValue::Bytes(raw)),
        justybase_db2::Db2LobEncoding::Utf8 => {
            let text = String::from_utf8(raw).map_err(|err| {
                Db2Error::data(format!(
                    "Db2 CLOB/XML column `{col_name}` contains invalid UTF-8: {err}"
                ))
            })?;
            Ok(Db2CellValue::String(text))
        }
        justybase_db2::Db2LobEncoding::Utf16Be => {
            let text = decode_utf16be_to_string(&raw, col_name)?;
            Ok(Db2CellValue::String(text))
        }
        _ => Ok(Db2CellValue::Bytes(raw)),
    }
}

/// Single shared execution entry point for cursors, single-call methods, and broker RPCs.
pub struct Db2StatementRunner;

impl Db2StatementRunner {
    /// Execute a SQL statement (query or DML/DDL) using streaming `Db2RowReader` for result sets.
    pub async fn run_statement(
        conn: &mut Db2Connection,
        sql: &str,
        params: &[Db2Param],
        lazy_begin: bool,
    ) -> Result<Db2StatementOutcome, Db2Error> {
        Self::run_statement_inner(conn, sql, params, lazy_begin, false).await
    }

    /// Execute a SQL statement and materialize progressive LOB cells within `config.lob_chunk_size`.
    pub async fn run_statement_materializing_lobs(
        conn: &mut Db2Connection,
        sql: &str,
        params: &[Db2Param],
        lazy_begin: bool,
    ) -> Result<Db2StatementOutcome, Db2Error> {
        Self::run_statement_inner(conn, sql, params, lazy_begin, true).await
    }

    async fn run_statement_inner(
        conn: &mut Db2Connection,
        sql: &str,
        params: &[Db2Param],
        lazy_begin: bool,
        materialize_lobs: bool,
    ) -> Result<Db2StatementOutcome, Db2Error> {
        validate_and_plan(conn, sql, params)?;
        if lazy_begin && !conn.in_transaction {
            conn.begin(None).await?;
        }

        if !sql_returns_rows(sql) {
            let (rowcount, lastrowid) = Self::run_dml(conn, sql, params, false).await?;
            return Ok(Db2StatementOutcome {
                columns: Vec::new(),
                rows: Vec::new(),
                rowcount,
                lastrowid,
                has_result_set: false,
            });
        }

        let values: Vec<justybase_db2::Db2Value> = params.iter().map(param_to_upstream).collect();
        let lowercase_columns = conn.config.enable_lowercase_column_names;
        let max_lob_bytes = conn.config.lob_chunk_size;
        let timeout = Duration::from_millis(conn.config.query_timeout_ms);
        let cancel = conn.cancel.clone();

        let res = run_with_timeout_handle(timeout, &cancel, async {
            enum QueryPhase {
                Ok(Vec<Db2ColumnMeta>, Vec<Vec<Db2CellValue>>),
                Err {
                    local: Option<Db2Error>,
                    upstream: Option<justybase_db2::Db2Error>,
                },
            }

            let phase = {
                let opened = if values.is_empty() {
                    conn.upstream_mut().query_stream(sql).await
                } else {
                    conn.upstream_mut()
                        .query_stream_with_params(sql, &values)
                        .await
                };
                match opened {
                    Ok(mut reader) => {
                        let mut columns: Vec<Db2ColumnMeta> = reader
                            .columns()
                            .iter()
                            .map(|c| Db2ColumnMeta::from_upstream_with_casing(c, lowercase_columns))
                            .collect();
                        let mut rows = Vec::new();
                        let fetch_res: Result<(), Db2Error> = async {
                            loop {
                                let mut row = {
                                    let Some(row_ref) =
                                        reader.next_ref().await.map_err(Db2Error::from)?
                                    else {
                                        break;
                                    };
                                    if columns.is_empty() && !row_ref.is_empty() {
                                        let owned: Vec<justybase_db2::Db2Value> = row_ref
                                            .iter()
                                            .map(|v| match v {
                                                justybase_db2::Db2ValueRef::Null => {
                                                    justybase_db2::Db2Value::Null
                                                }
                                                justybase_db2::Db2ValueRef::Boolean(b) => {
                                                    justybase_db2::Db2Value::Boolean(b)
                                                }
                                                justybase_db2::Db2ValueRef::Integer(i) => {
                                                    justybase_db2::Db2Value::Integer(i)
                                                }
                                                justybase_db2::Db2ValueRef::Float(f) => {
                                                    justybase_db2::Db2Value::Float(f)
                                                }
                                                justybase_db2::Db2ValueRef::Decimal(s) => {
                                                    justybase_db2::Db2Value::Decimal(s.to_string())
                                                }
                                                justybase_db2::Db2ValueRef::Text(s) => {
                                                    justybase_db2::Db2Value::Text(s.to_string())
                                                }
                                                justybase_db2::Db2ValueRef::Bytes(b) => {
                                                    justybase_db2::Db2Value::Bytes(b.to_vec())
                                                }
                                                justybase_db2::Db2ValueRef::Lob(l) => {
                                                    justybase_db2::Db2Value::Lob(l)
                                                }
                                                justybase_db2::Db2ValueRef::ProgressiveLobReference {
                                                    length,
                                                    reference,
                                                } => justybase_db2::Db2Value::ProgressiveLobReference {
                                                    length,
                                                    reference,
                                                },
                                            })
                                            .collect();
                                        columns = infer_columns_from_values(&owned);
                                    }
                                    if row_ref.len() != columns.len() {
                                        return Err(Db2Error::data(format!(
                                            "row width {} does not match column count {}",
                                            row_ref.len(),
                                            columns.len()
                                        )));
                                    }
                                    let mut row = Vec::with_capacity(columns.len());
                                    for (col, val_ref) in columns.iter().zip(row_ref.iter()) {
                                        row.push(cell_from_upstream(&val_ref, col)?);
                                    }
                                    row
                                };
                                if materialize_lobs {
                                    for (col, cell) in columns.iter().zip(row.iter_mut()) {
                                        match cell {
                                            Db2CellValue::Lob(lob) => {
                                                let lob_val = *lob;
                                                *cell = materialize_lob_cell(
                                                    &mut reader,
                                                    &lob_val,
                                                    &col.name,
                                                    max_lob_bytes,
                                                )
                                                .await?;
                                            }
                                            Db2CellValue::Bytes(bytes)
                                                if matches!(
                                                    col.sql_type,
                                                    Db2SqlType::Blob
                                                        | Db2SqlType::Clob
                                                        | Db2SqlType::DbClob
                                                        | Db2SqlType::Xml
                                                ) && bytes.len() > max_lob_bytes =>
                                            {
                                                return Err(Db2Error::data(format!(
                                                    "Db2 inline LOB in column `{}` ({} bytes) exceeds broker cap ({max_lob_bytes} bytes)",
                                                    col.name,
                                                    bytes.len()
                                                )));
                                            }
                                            Db2CellValue::String(text)
                                                if matches!(
                                                    col.sql_type,
                                                    Db2SqlType::Clob
                                                        | Db2SqlType::DbClob
                                                        | Db2SqlType::Xml
                                                ) && text.len() > max_lob_bytes =>
                                            {
                                                return Err(Db2Error::data(format!(
                                                    "Db2 inline LOB in column `{}` ({} bytes) exceeds broker cap ({max_lob_bytes} bytes)",
                                                    col.name,
                                                    text.len()
                                                )));
                                            }
                                            _ => {}
                                        }
                                    }
                                }
                                rows.push(row);
                            }
                            Ok(())
                        }
                        .await;
                        let close_res = reader.close().await;
                        match (fetch_res, close_res) {
                            (Ok(()), Ok(())) => QueryPhase::Ok(columns, rows),
                            (Err(err), close_r) => QueryPhase::Err {
                                local: Some(err),
                                upstream: close_r.err(),
                            },
                            (Ok(()), Err(close_err)) => QueryPhase::Err {
                                local: None,
                                upstream: Some(close_err),
                            },
                        }
                    }
                    Err(open_err) => QueryPhase::Err {
                        local: None,
                        upstream: Some(open_err),
                    },
                }
            };

            conn.sync_broken_from_upstream();
            match phase {
                QueryPhase::Ok(columns, rows) => Ok(Db2StatementOutcome {
                    columns,
                    rows,
                    rowcount: -1,
                    lastrowid: None,
                    has_result_set: true,
                }),
                QueryPhase::Err {
                    local: Some(err),
                    upstream: maybe_close_err,
                } => {
                    if let Some(close_err) = maybe_close_err {
                        let _ = conn.record_upstream_error(close_err);
                    }
                    Err(err)
                }
                QueryPhase::Err {
                    local: None,
                    upstream: Some(upstream_err),
                } => Err(conn.record_upstream_error(upstream_err)),
                QueryPhase::Err {
                    local: None,
                    upstream: None,
                } => Err(Db2Error::internal("unknown Db2 query error")),
            }
        })
        .await;

        match res {
            Ok((outcome, _)) => Ok(outcome),
            Err((err, timed_out)) => {
                if timed_out {
                    conn.broken = true;
                }
                Err(err)
            }
        }
    }

    /// Execute a DML/DDL statement, returning `(rows_affected, lastrowid)`.
    pub async fn run_dml(
        conn: &mut Db2Connection,
        sql: &str,
        params: &[Db2Param],
        lazy_begin: bool,
    ) -> Result<(i64, Option<i64>), Db2Error> {
        validate_and_plan(conn, sql, params)?;
        if lazy_begin && !conn.in_transaction {
            conn.begin(None).await?;
        }

        let values: Vec<justybase_db2::Db2Value> = params.iter().map(param_to_upstream).collect();
        let is_insert = sql_is_insert(sql);
        let timeout = Duration::from_millis(conn.config.query_timeout_ms);
        let cancel = conn.cancel.clone();

        let res = run_with_timeout_handle(timeout, &cancel, async {
            let rows_affected = match if values.is_empty() {
                conn.upstream_mut().execute(sql).await
            } else {
                conn.upstream_mut().execute_with_params(sql, &values).await
            } {
                Ok(n) => n,
                Err(err) => return Err(conn.record_upstream_error(err)),
            };
            conn.sync_broken_from_upstream();

            let lastrowid = if is_insert {
                read_identity_val_local(conn).await?
            } else {
                None
            };
            Ok((rows_affected, lastrowid))
        })
        .await;

        match res {
            Ok((pair, _)) => Ok(pair),
            Err((err, timed_out)) => {
                if timed_out {
                    conn.broken = true;
                }
                Err(err)
            }
        }
    }

    /// Execute a parameterized batch statement (`executemany`), returning total affected rows.
    ///
    /// Empty `param_sets` returns `Ok(0)` without performing any network I/O.
    pub async fn run_many(
        conn: &mut Db2Connection,
        sql: &str,
        param_sets: &[Vec<Db2Param>],
        lazy_begin: bool,
    ) -> Result<i64, Db2Error> {
        if sql.contains('\0') {
            return Err(Db2Error::programming(
                "SQL statement must not contain NUL bytes",
            ));
        }
        if sql.trim().is_empty() {
            return Err(Db2Error::programming("SQL statement must not be empty"));
        }
        if param_sets.is_empty() {
            return Ok(0);
        }

        for set in param_sets {
            validate_and_plan(conn, sql, set)?;
        }
        if lazy_begin && !conn.in_transaction {
            conn.begin(None).await?;
        }

        let upstream_sets: Vec<Vec<justybase_db2::Db2Value>> = param_sets
            .iter()
            .map(|set| set.iter().map(param_to_upstream).collect())
            .collect();
        let timeout = Duration::from_millis(conn.config.query_timeout_ms);
        let cancel = conn.cancel.clone();

        let res = run_with_timeout_handle(timeout, &cancel, async {
            match conn
                .upstream_mut()
                .execute_batch_with_params(sql, &upstream_sets)
                .await
            {
                Ok(affected) => {
                    conn.sync_broken_from_upstream();
                    Ok(affected)
                }
                Err(batch_err) => Err(conn.record_upstream_error(batch_err.cause)),
            }
        })
        .await;

        match res {
            Ok((affected, _)) => Ok(affected),
            Err((err, timed_out)) => {
                if timed_out {
                    conn.broken = true;
                }
                Err(err)
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use justybase_db2::replay::{ReplayFixture, connect_replay, spawn_replay_server};

    use super::*;
    use crate::config::parse_db2_dsn;
    use crate::errors::Db2ErrorKind;
    use crate::secrets::Db2StagedSecrets;

    #[test]
    fn test_validate_and_plan_rejects_empty_nul_and_arity_mismatch() {
        let mut cache = PlanLruCache::<PreparedPlanEntry>::new(8);
        assert_eq!(
            validate_sql_and_arity(&mut cache, "", 0)
                .expect_err("empty")
                .kind,
            Db2ErrorKind::Programming
        );
        assert_eq!(
            validate_sql_and_arity(&mut cache, "   ", 0)
                .expect_err("blank")
                .kind,
            Db2ErrorKind::Programming
        );
        assert_eq!(
            validate_sql_and_arity(&mut cache, "SELECT 1\0", 0)
                .expect_err("nul")
                .kind,
            Db2ErrorKind::Programming
        );
        assert_eq!(
            validate_sql_and_arity(&mut cache, "SELECT ? FROM t WHERE id = ?", 1)
                .expect_err("arity")
                .kind,
            Db2ErrorKind::Programming
        );
        assert_eq!(
            validate_sql_and_arity(&mut cache, "SELECT ? FROM t WHERE id = ?", 2).expect("ok"),
            2
        );
    }

    #[test]
    fn test_validate_and_plan_caches_qmark_count() {
        let mut cache = PlanLruCache::<PreparedPlanEntry>::new(4);
        assert!(cache.is_empty());
        assert_eq!(
            validate_sql_and_arity(&mut cache, "SELECT * FROM t WHERE a = ? AND b = ?", 2)
                .expect("first"),
            2
        );
        assert_eq!(cache.len(), 1);
        assert_eq!(
            cache
                .get("SELECT * FROM t WHERE a = ? AND b = ?")
                .expect("cached")
                .param_count,
            2
        );
        assert_eq!(
            validate_sql_and_arity(&mut cache, "SELECT * FROM t WHERE a = ? AND b = ?", 2)
                .expect("second"),
            2
        );
    }

    #[test]
    fn test_extract_first_scalar_returns_value_or_not_found() {
        let empty = Db2StatementOutcome {
            columns: Vec::new(),
            rows: Vec::new(),
            rowcount: -1,
            lastrowid: None,
            has_result_set: true,
        };
        assert_eq!(
            extract_first_scalar(empty).expect_err("empty").kind,
            Db2ErrorKind::NotFound
        );

        let populated = Db2StatementOutcome {
            columns: Vec::new(),
            rows: vec![vec![Db2CellValue::Int64(99), Db2CellValue::Int64(100)]],
            rowcount: -1,
            lastrowid: None,
            has_result_set: true,
        };
        assert_eq!(
            extract_first_scalar(populated).expect("scalar"),
            Db2CellValue::Int64(99)
        );
    }

    #[tokio::test]
    async fn test_run_many_empty_sets_returns_zero_without_io() {
        let (port, _server) = spawn_replay_server(ReplayFixture::Wide, 1, 4096).await;
        let session = connect_replay(port).await;
        let cfg = Arc::new(
            parse_db2_dsn(&format!("db2://db2inst1:password@127.0.0.1:{port}/TESTDB"))
                .expect("parse"),
        );
        let secrets = Db2StagedSecrets::stage(&cfg).expect("stage");
        let mut conn = Db2Connection::from_upstream_for_test(cfg, secrets, session);

        let affected =
            Db2StatementRunner::run_many(&mut conn, "INSERT INTO t (a) VALUES (?)", &[], false)
                .await
                .expect("empty run_many");
        assert_eq!(affected, 0);
        assert!(!conn.in_transaction);
    }

    #[tokio::test]
    async fn test_with_timeout_returns_query_cancelled() {
        let (port, _server) = spawn_replay_server(ReplayFixture::Wide, 1, 4096).await;
        let session = connect_replay(port).await;
        let mut cfg = parse_db2_dsn(&format!(
            "db2://db2inst1:password@127.0.0.1:{port}/TESTDB?query_timeout_ms=50"
        ))
        .expect("parse");
        cfg.query_timeout_ms = 50;
        let cfg = Arc::new(cfg);
        let secrets = Db2StagedSecrets::stage(&cfg).expect("stage");
        let conn = Db2Connection::from_upstream_for_test(cfg, secrets, session);

        tokio::time::pause();
        let err = with_timeout(&conn, std::future::pending::<Result<(), Db2Error>>())
            .await
            .expect_err("should time out");
        assert_eq!(err.kind, Db2ErrorKind::QueryCancelled);
        assert_eq!(err.sqlstate.as_deref(), Some("57014"));
    }

    #[test]
    fn test_decode_utf16be_to_string_valid_and_invalid() {
        let mut utf16be = Vec::new();
        for unit in "hi 🌍".encode_utf16() {
            utf16be.extend_from_slice(&unit.to_be_bytes());
        }
        assert_eq!(
            decode_utf16be_to_string(&utf16be, "doc").expect("valid utf16be"),
            "hi 🌍"
        );
        assert_eq!(
            decode_utf16be_to_string(&[0x00], "doc")
                .expect_err("odd bytes")
                .kind,
            Db2ErrorKind::Data
        );
        assert_eq!(
            decode_utf16be_to_string(&[0xd8, 0x00], "doc")
                .expect_err("unpaired surrogate")
                .kind,
            Db2ErrorKind::Data
        );
    }

    #[tokio::test]
    async fn test_read_bounded_lob_bytes_closes_reader_on_oversized_chunk_and_error() {
        use std::collections::VecDeque;
        use std::sync::atomic::{AtomicBool, Ordering};

        struct FakeLobReader {
            chunks: VecDeque<Result<Option<Vec<u8>>, Db2Error>>,
            closed: Arc<AtomicBool>,
            close_result: Result<(), Db2Error>,
        }

        impl LobChunkSource for FakeLobReader {
            async fn next_chunk(&mut self) -> Result<Option<Vec<u8>>, Db2Error> {
                self.chunks.pop_front().unwrap_or(Ok(None))
            }

            async fn close(self) -> Result<(), Db2Error> {
                self.closed.store(true, Ordering::Release);
                self.close_result
            }
        }

        let oversized_closed = Arc::new(AtomicBool::new(false));
        let oversized = FakeLobReader {
            chunks: VecDeque::from([Ok(Some(vec![1, 2, 3])), Ok(Some(vec![4, 5, 6]))]),
            closed: Arc::clone(&oversized_closed),
            close_result: Ok(()),
        };
        let err = read_bounded_lob_bytes(oversized, 4, "payload", 4)
            .await
            .expect_err("oversized LOB must fail");
        assert_eq!(err.kind, Db2ErrorKind::Data);
        assert!(oversized_closed.load(Ordering::Acquire));

        let next_err_closed = Arc::new(AtomicBool::new(false));
        let next_err = FakeLobReader {
            chunks: VecDeque::from([
                Ok(Some(vec![1, 2])),
                Err(Db2Error::internal("chunk stream failed")),
            ]),
            closed: Arc::clone(&next_err_closed),
            close_result: Ok(()),
        };
        let err = read_bounded_lob_bytes(next_err, 4, "payload", 8)
            .await
            .expect_err("next_chunk error must propagate");
        assert_eq!(err.kind, Db2ErrorKind::Internal);
        assert!(next_err_closed.load(Ordering::Acquire));

        let ok_closed = Arc::new(AtomicBool::new(false));
        let ok_reader = FakeLobReader {
            chunks: VecDeque::from([Ok(Some(vec![1, 2])), Ok(Some(vec![3, 4])), Ok(None)]),
            closed: Arc::clone(&ok_closed),
            close_result: Ok(()),
        };
        let bytes = read_bounded_lob_bytes(ok_reader, 4, "payload", 4)
            .await
            .expect("bounded LOB succeeds");
        assert_eq!(bytes, vec![1, 2, 3, 4]);
        assert!(ok_closed.load(Ordering::Acquire));
    }
}
