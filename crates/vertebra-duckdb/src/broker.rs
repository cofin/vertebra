use std::collections::HashMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};

use arrow_array::{
    ArrayRef, BinaryArray, BooleanArray, Float64Array, Int64Array, NullArray, RecordBatch,
    StringArray, UInt64Array,
};
use arrow_schema::{DataType, Field, Schema};
use duckdb::InterruptHandle;
use duckdb::types::Value as DuckValue;
#[cfg(feature = "pyo3")]
use pyo3::prelude::*;
#[cfg(feature = "pyo3")]
use pyo3::types::PyCapsule;
use vertebra_core::broker::DIALECT_TAG_DUCKDB;
use vertebra_core::shm::ShmRegion;
use vertebra_db::arrow_shm::{ShmArrowBatchWriter, ShmArrowFrameHeader, next_shm_name};
use vertebra_db::broker_state::{
    BrokerArrowResult, BrokerDialect, BrokerExecOutcome, BrokerPinnedOp, BrokerRequestContext,
    BrokerUnpinnedOp, GenericBrokerEngine, split_ipc_into_pages,
};
#[cfg(feature = "pyo3")]
use vertebra_db::new_broker_engine_pycapsule;
use vertebra_db::{
    BrokerEngineBackend, BrokerPoolBackend, DbRpcDecodedRequest, DbRpcScalar, PlaceholderStyle,
    normalize_placeholders,
};

use crate::errors::DuckDBClientError;
use crate::inner::{ArrowResultPayload, BoundParams, CancelFlag, DuckDBInner, PinnedDuckTx};
use crate::sql::sql_returns_rows;

const DUCKDB_BROKER_ARROW_SPILL_ROWS: usize = 256;
const DUCKDB_MAX_ACTIVE_SHM: usize = 64;

struct DuckActiveCancel {
    lease: Option<(u32, u64)>,
    unpinned: bool,
    flag: Arc<CancelFlag>,
}

fn cancel_lease(ctx: BrokerRequestContext) -> Option<(u32, u64)> {
    (ctx.lease_generation != 0).then_some((ctx.lease_slot, ctx.lease_generation))
}

struct DuckDBPoolEntry {
    inner: Arc<DuckDBInner>,
    active_cancels: Mutex<HashMap<u64, DuckActiveCancel>>,
    next_cancel_id: AtomicU64,
}

impl DuckDBPoolEntry {
    fn arm_pinned_cancel(&self, ctx: BrokerRequestContext) -> ActiveCancelGuard<'_> {
        let flag = CancelFlag::new(0);
        let Some(lease) = cancel_lease(ctx) else {
            return ActiveCancelGuard {
                entry: self,
                token: 0,
                flag,
            };
        };
        self.insert_cancel(Some(lease), false, flag)
    }

    fn arm_unpinned_cancel(&self, ctx: BrokerRequestContext) -> ActiveCancelGuard<'_> {
        let flag = self.inner.register_cancel_flag();
        self.insert_cancel(cancel_lease(ctx), true, flag)
    }

    fn insert_cancel(
        &self,
        lease: Option<(u32, u64)>,
        unpinned: bool,
        flag: Arc<CancelFlag>,
    ) -> ActiveCancelGuard<'_> {
        let token = self.next_cancel_id.fetch_add(1, Ordering::Relaxed);
        self.active_cancels
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .insert(
                token,
                DuckActiveCancel {
                    lease,
                    unpinned,
                    flag: Arc::clone(&flag),
                },
            );
        ActiveCancelGuard {
            entry: self,
            token,
            flag,
        }
    }

    fn cancel_scope(&self, target: Option<(u32, u64)>) {
        let entries: Vec<(bool, Arc<CancelFlag>)> = self
            .active_cancels
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .values()
            .filter(|entry| entry.lease == target)
            .map(|entry| (entry.unpinned, Arc::clone(&entry.flag)))
            .collect();
        for (unpinned, flag) in entries {
            if unpinned {
                if !flag.swap(true, Ordering::AcqRel) {
                    self.inner.interrupt_matching(&flag);
                }
            } else {
                flag.store(true, Ordering::Release);
            }
        }
    }

    fn cancel_all_flags(&self) {
        let guard = self
            .active_cancels
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        for entry in guard.values() {
            entry.flag.store(true, Ordering::Release);
        }
    }
}

struct ActiveCancelGuard<'a> {
    entry: &'a DuckDBPoolEntry,
    token: u64,
    flag: Arc<CancelFlag>,
}

impl Drop for ActiveCancelGuard<'_> {
    fn drop(&mut self) {
        if self.token != 0 {
            self.entry
                .active_cancels
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .remove(&self.token);
        }
    }
}

enum DuckExecTarget<'a> {
    Inner(&'a DuckDBInner),
    Pinned(&'a mut PinnedDuckTx),
}

impl DuckExecTarget<'_> {
    fn query_sql(
        &mut self,
        sql: String,
        params: BoundParams,
        cancel_flag: &Arc<CancelFlag>,
    ) -> Result<crate::inner::QueryResultSet, DuckDBClientError> {
        match self {
            Self::Inner(inner) => inner.query_sql(sql, params, cancel_flag),
            Self::Pinned(tx) => tx.query_sql(sql, params, cancel_flag),
        }
    }

    fn query_arrow_payload(
        &mut self,
        sql: String,
        params: BoundParams,
        batch_size: usize,
        cancel_flag: &Arc<CancelFlag>,
    ) -> Result<ArrowResultPayload, DuckDBClientError> {
        match self {
            Self::Inner(inner) => {
                inner.query_arrow_payload(sql, params, batch_size, usize::MAX, cancel_flag)
            }
            Self::Pinned(tx) => {
                tx.query_arrow_payload(sql, params, batch_size, usize::MAX, cancel_flag)
            }
        }
    }

    fn execute_sql(
        &mut self,
        sql: String,
        params: BoundParams,
        cancel_flag: &Arc<CancelFlag>,
    ) -> Result<i64, DuckDBClientError> {
        match self {
            Self::Inner(inner) => inner.execute_sql(sql, params, cancel_flag),
            Self::Pinned(tx) => tx.execute_sql(sql, params, cancel_flag),
        }
    }
}

fn arrow_payload_to_pages(
    payload: ArrowResultPayload,
    chunk_rows: usize,
) -> Result<BrokerArrowResult, DuckDBClientError> {
    let ipc_slice = match &payload {
        ArrowResultPayload::Inline { ipc_bytes, .. } => ipc_bytes.as_slice(),
        ArrowResultPayload::Shm {
            byte_len, region, ..
        } => {
            let start = ShmArrowFrameHeader::SIZE;
            let end = start.checked_add(*byte_len).ok_or_else(|| {
                DuckDBClientError::ShmArrow("SHM Arrow frame overflow".to_string())
            })?;
            // SAFETY: `region` was finalized exclusively by `query_arrow_payload` and has no
            // concurrent writers while we borrow its immutable byte slice.
            let raw = unsafe { region.as_slice() };
            raw.get(start..end).ok_or_else(|| {
                DuckDBClientError::ShmArrow(format!(
                    "SHM Arrow frame exceeds mapped region ({end} > {})",
                    region.len()
                ))
            })?
        }
    };
    let (columns, pages) =
        split_ipc_into_pages(ipc_slice, chunk_rows).map_err(DuckDBClientError::ShmArrow)?;
    Ok(BrokerArrowResult { columns, pages })
}

fn execute_on_target(
    mut target: DuckExecTarget<'_>,
    norm_sql: String,
    bound: BoundParams,
    chunk_rows: u64,
    cancel_flag: &Arc<CancelFlag>,
) -> Result<BrokerExecOutcome, DuckDBClientError> {
    if sql_returns_rows(&norm_sql) {
        if chunk_rows > 0 {
            let page_rows = usize::try_from(chunk_rows).unwrap_or(usize::MAX).max(1);
            let payload = target.query_arrow_payload(norm_sql, bound, page_rows, cancel_flag)?;
            let arrow = arrow_payload_to_pages(payload, page_rows)?;
            return Ok(BrokerExecOutcome::Arrow(arrow));
        }
        let res = target.query_sql(norm_sql, bound, cancel_flag)?;
        if res.rows.len() > DUCKDB_BROKER_ARROW_SPILL_ROWS {
            let row_count = res.rows.len();
            let (shm_name, region) = encode_rows_to_arrow_shm(&res.columns, &res.rows)?;
            return Ok(BrokerExecOutcome::ArrowShm {
                rowcount: i64::try_from(row_count).unwrap_or(i64::MAX),
                columns: res.columns,
                shm_name,
                region,
            });
        }
        let rows: Vec<Vec<DbRpcScalar>> = res
            .rows
            .iter()
            .map(|row| row.iter().map(duck_value_to_scalar).collect())
            .collect();
        let rowcount = i64::try_from(rows.len()).unwrap_or(i64::MAX);
        Ok(BrokerExecOutcome::Rows {
            rowcount,
            columns: res.columns,
            rows,
        })
    } else {
        let changed = target.execute_sql(norm_sql, bound, cancel_flag)?;
        Ok(BrokerExecOutcome::Count {
            rowcount: changed,
            lastrowid: None,
        })
    }
}

fn parse_duckdb_broker_dsn(dsn: &str) -> Result<String, String> {
    let trimmed = dsn.trim();
    if trimmed.is_empty() || trimmed.contains('\0') {
        return Err("DuckDB DSN must not be empty or contain NUL bytes".to_string());
    }
    if trimmed == ":memory:" {
        return Ok(":memory:".to_string());
    }
    if let Some((scheme, rest)) = trimmed.split_once("://") {
        let lower_scheme = scheme.to_ascii_lowercase();
        if lower_scheme != "duckdb" && lower_scheme != "file" {
            return Err(format!("invalid DuckDB DSN scheme `{scheme}://`"));
        }
        let target = rest.split_once('?').map_or(rest, |(path, _)| path).trim();
        if target.is_empty()
            || target == ":memory:"
            || target == "/:memory:"
            || target.eq_ignore_ascii_case("memory")
        {
            return Ok(":memory:".to_string());
        }
        return Ok(target.to_string());
    }
    Ok(trimmed.to_string())
}

fn scalar_to_duck_value(scalar: &DbRpcScalar) -> DuckValue {
    match scalar {
        DbRpcScalar::Null => DuckValue::Null,
        DbRpcScalar::Bool(b) => DuckValue::Boolean(*b),
        DbRpcScalar::Int(v) => DuckValue::BigInt(*v),
        DbRpcScalar::UInt(v) => DuckValue::UBigInt(*v),
        DbRpcScalar::Float(v) => DuckValue::Double(*v),
        DbRpcScalar::Str(s) => DuckValue::Text(s.clone()),
        DbRpcScalar::Bytes(b) => DuckValue::Blob(b.clone()),
    }
}

fn duck_value_to_scalar(val: &DuckValue) -> DbRpcScalar {
    match val {
        DuckValue::Null => DbRpcScalar::Null,
        DuckValue::Boolean(b) => DbRpcScalar::Bool(*b),
        DuckValue::TinyInt(v) => DbRpcScalar::Int(i64::from(*v)),
        DuckValue::SmallInt(v) => DbRpcScalar::Int(i64::from(*v)),
        DuckValue::Int(v) => DbRpcScalar::Int(i64::from(*v)),
        DuckValue::BigInt(v) => DbRpcScalar::Int(*v),
        DuckValue::HugeInt(v) => match i64::try_from(*v) {
            Ok(i) => DbRpcScalar::Int(i),
            Err(_) => DbRpcScalar::Str(v.to_string()),
        },
        DuckValue::UTinyInt(v) => DbRpcScalar::Int(i64::from(*v)),
        DuckValue::USmallInt(v) => DbRpcScalar::Int(i64::from(*v)),
        DuckValue::UInt(v) => DbRpcScalar::Int(i64::from(*v)),
        DuckValue::UBigInt(v) => match i64::try_from(*v) {
            Ok(i) => DbRpcScalar::Int(i),
            Err(_) => DbRpcScalar::UInt(*v),
        },
        DuckValue::Float(v) => DbRpcScalar::Float(f64::from(*v)),
        DuckValue::Double(v) => DbRpcScalar::Float(*v),
        DuckValue::Decimal(d) => DbRpcScalar::Str(d.to_string()),
        DuckValue::Text(s) | DuckValue::Enum(s) => DbRpcScalar::Str(s.clone()),
        DuckValue::Blob(b) => DbRpcScalar::Bytes(b.clone()),
        DuckValue::Union(inner) => duck_value_to_scalar(inner),
        other => DbRpcScalar::Str(format!("{other:?}")),
    }
}

fn duckdb_error_class(err: &DuckDBClientError) -> &'static str {
    match err {
        DuckDBClientError::InvalidInput(_) => "InterfaceError",
        DuckDBClientError::Operational(_) | DuckDBClientError::ShmArrow(_) => "OperationalError",
        DuckDBClientError::Programming(_) => "ProgrammingError",
        DuckDBClientError::Integrity(_) => "IntegrityError",
        DuckDBClientError::Data(_) => "DataError",
        DuckDBClientError::NotFound(_) => "NotFoundError",
        DuckDBClientError::Transaction(_) => "SerializationFailure",
        DuckDBClientError::QueryTimeout(_) => "QueryCancelledError",
        DuckDBClientError::PoolExhausted(_) => "PoolExhaustedError",
        DuckDBClientError::NotSupported(_) => "NotSupportedError",
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum ArrowColKind {
    Null,
    Bool,
    Int64,
    UInt64,
    Float64,
    Binary,
    Utf8,
}

fn duck_value_col_kind(val: &DuckValue) -> ArrowColKind {
    match val {
        DuckValue::Null => ArrowColKind::Null,
        DuckValue::Boolean(_) => ArrowColKind::Bool,
        DuckValue::TinyInt(_)
        | DuckValue::SmallInt(_)
        | DuckValue::Int(_)
        | DuckValue::BigInt(_) => ArrowColKind::Int64,
        DuckValue::UTinyInt(_)
        | DuckValue::USmallInt(_)
        | DuckValue::UInt(_)
        | DuckValue::UBigInt(_) => ArrowColKind::UInt64,
        DuckValue::Float(_) | DuckValue::Double(_) => ArrowColKind::Float64,
        DuckValue::Blob(_) => ArrowColKind::Binary,
        DuckValue::Union(inner) => duck_value_col_kind(inner),
        _ => ArrowColKind::Utf8,
    }
}

fn duck_value_to_string(val: &DuckValue) -> Option<String> {
    match val {
        DuckValue::Null => None,
        DuckValue::Boolean(b) => Some(b.to_string()),
        DuckValue::TinyInt(v) => Some(v.to_string()),
        DuckValue::SmallInt(v) => Some(v.to_string()),
        DuckValue::Int(v) => Some(v.to_string()),
        DuckValue::BigInt(v) => Some(v.to_string()),
        DuckValue::HugeInt(v) => Some(v.to_string()),
        DuckValue::UTinyInt(v) => Some(v.to_string()),
        DuckValue::USmallInt(v) => Some(v.to_string()),
        DuckValue::UInt(v) => Some(v.to_string()),
        DuckValue::UBigInt(v) => Some(v.to_string()),
        DuckValue::Float(v) => Some(v.to_string()),
        DuckValue::Double(v) => Some(v.to_string()),
        DuckValue::Decimal(d) => Some(d.to_string()),
        DuckValue::Text(s) | DuckValue::Enum(s) => Some(s.clone()),
        DuckValue::Blob(b) => Some(String::from_utf8_lossy(b).into_owned()),
        DuckValue::Union(inner) => duck_value_to_string(inner),
        other => Some(format!("{other:?}")),
    }
}

fn encode_rows_to_arrow_shm(
    columns: &[String],
    rows: &[Vec<DuckValue>],
) -> Result<(String, Arc<ShmRegion>), DuckDBClientError> {
    let row_count = rows.len();
    let mut fields = Vec::with_capacity(columns.len());
    let mut arrays: Vec<ArrayRef> = Vec::with_capacity(columns.len());

    for (col_idx, col_name) in columns.iter().enumerate() {
        let mut kind = ArrowColKind::Null;
        for row in rows {
            let cell = row.get(col_idx).unwrap_or(&DuckValue::Null);
            let cell_kind = duck_value_col_kind(cell);
            if cell_kind == ArrowColKind::Null {
                continue;
            }
            if kind == ArrowColKind::Null {
                kind = cell_kind;
            } else if kind != cell_kind {
                kind = ArrowColKind::Utf8;
                break;
            }
        }

        let (data_type, array): (DataType, ArrayRef) = match kind {
            ArrowColKind::Null => (DataType::Null, Arc::new(NullArray::new(row_count))),
            ArrowColKind::Bool => {
                let arr: BooleanArray = rows
                    .iter()
                    .map(|row| match row.get(col_idx) {
                        Some(DuckValue::Boolean(b)) => Some(*b),
                        Some(DuckValue::Union(inner)) => match inner.as_ref() {
                            DuckValue::Boolean(b) => Some(*b),
                            _ => None,
                        },
                        _ => None,
                    })
                    .collect();
                (DataType::Boolean, Arc::new(arr))
            }
            ArrowColKind::Int64 => {
                let arr: Int64Array = rows
                    .iter()
                    .map(|row| match row.get(col_idx) {
                        Some(DuckValue::TinyInt(v)) => Some(i64::from(*v)),
                        Some(DuckValue::SmallInt(v)) => Some(i64::from(*v)),
                        Some(DuckValue::Int(v)) => Some(i64::from(*v)),
                        Some(DuckValue::BigInt(v)) => Some(*v),
                        Some(DuckValue::Union(inner)) => match inner.as_ref() {
                            DuckValue::TinyInt(v) => Some(i64::from(*v)),
                            DuckValue::SmallInt(v) => Some(i64::from(*v)),
                            DuckValue::Int(v) => Some(i64::from(*v)),
                            DuckValue::BigInt(v) => Some(*v),
                            _ => None,
                        },
                        _ => None,
                    })
                    .collect();
                (DataType::Int64, Arc::new(arr))
            }
            ArrowColKind::UInt64 => {
                let arr: UInt64Array = rows
                    .iter()
                    .map(|row| match row.get(col_idx) {
                        Some(DuckValue::UTinyInt(v)) => Some(u64::from(*v)),
                        Some(DuckValue::USmallInt(v)) => Some(u64::from(*v)),
                        Some(DuckValue::UInt(v)) => Some(u64::from(*v)),
                        Some(DuckValue::UBigInt(v)) => Some(*v),
                        Some(DuckValue::Union(inner)) => match inner.as_ref() {
                            DuckValue::UTinyInt(v) => Some(u64::from(*v)),
                            DuckValue::USmallInt(v) => Some(u64::from(*v)),
                            DuckValue::UInt(v) => Some(u64::from(*v)),
                            DuckValue::UBigInt(v) => Some(*v),
                            _ => None,
                        },
                        _ => None,
                    })
                    .collect();
                (DataType::UInt64, Arc::new(arr))
            }
            ArrowColKind::Float64 => {
                let arr: Float64Array = rows
                    .iter()
                    .map(|row| match row.get(col_idx) {
                        Some(DuckValue::Float(v)) => Some(f64::from(*v)),
                        Some(DuckValue::Double(v)) => Some(*v),
                        Some(DuckValue::Union(inner)) => match inner.as_ref() {
                            DuckValue::Float(v) => Some(f64::from(*v)),
                            DuckValue::Double(v) => Some(*v),
                            _ => None,
                        },
                        _ => None,
                    })
                    .collect();
                (DataType::Float64, Arc::new(arr))
            }
            ArrowColKind::Binary => {
                let arr: BinaryArray = rows
                    .iter()
                    .map(|row| match row.get(col_idx) {
                        Some(DuckValue::Blob(b)) => Some(b.as_slice()),
                        Some(DuckValue::Union(inner)) => match inner.as_ref() {
                            DuckValue::Blob(b) => Some(b.as_slice()),
                            _ => None,
                        },
                        _ => None,
                    })
                    .collect();
                (DataType::Binary, Arc::new(arr))
            }
            ArrowColKind::Utf8 => {
                let arr: StringArray = rows
                    .iter()
                    .map(|row| row.get(col_idx).and_then(duck_value_to_string))
                    .collect();
                (DataType::Utf8, Arc::new(arr))
            }
        };
        fields.push(Field::new(col_name, data_type, true));
        arrays.push(array);
    }

    let schema = Arc::new(Schema::new(fields));
    let batch = RecordBatch::try_new(Arc::clone(&schema), arrays)
        .map_err(|e| DuckDBClientError::ShmArrow(e.to_string()))?;

    let seg_name = next_shm_name("/vtb-dd", '-');
    let mut writer = ShmArrowBatchWriter::create_named(&seg_name, 64 * 1024, schema.as_ref())
        .map_err(DuckDBClientError::ShmArrow)?;
    let chunk_size = 1024usize;
    let mut offset = 0usize;
    while offset < row_count {
        let len = (row_count - offset).min(chunk_size);
        writer
            .write(&batch.slice(offset, len))
            .map_err(DuckDBClientError::ShmArrow)?;
        offset += len;
    }
    let (shm_name, _byte_len, _row_count, region) = writer
        .finish_unregistered()
        .map_err(DuckDBClientError::ShmArrow)?;
    Ok((shm_name, region))
}

struct DuckPinnedConn {
    tx: Option<PinnedDuckTx>,
}

struct DuckDBBrokerDialect;

impl BrokerDialect for DuckDBBrokerDialect {
    type Pool = DuckDBPoolEntry;
    type Conn = DuckPinnedConn;
    type CancelToken = Arc<InterruptHandle>;
    type Error = DuckDBClientError;

    fn dialect_tag(&self) -> u16 {
        DIALECT_TAG_DUCKDB
    }

    fn dialect_name(&self) -> &'static str {
        "duckdb"
    }

    fn placeholder_style(&self) -> PlaceholderStyle {
        PlaceholderStyle::QuestionMark
    }

    fn max_active_shm_per_pool(&self) -> Option<usize> {
        Some(DUCKDB_MAX_ACTIVE_SHM)
    }

    fn open_pool(&self, dsn: &str, max_size: u32) -> Result<Arc<Self::Pool>, String> {
        if max_size == 0 {
            return Err("DuckDB pool max_size must be >= 1".to_string());
        }
        let db_path = parse_duckdb_broker_dsn(dsn)?;
        let inner = DuckDBInner::open(
            &db_path,
            false,
            max_size as usize,
            None,
            None,
            None,
            false,
            false,
            false,
            None,
            None,
            None,
        )
        .map_err(|e| e.to_string())?;
        Ok(Arc::new(DuckDBPoolEntry {
            inner,
            active_cancels: Mutex::new(HashMap::new()),
            next_cancel_id: AtomicU64::new(1),
        }))
    }

    fn begin_close_pool(&self, entry: &Arc<Self::Pool>) {
        entry.cancel_all_flags();
        entry.inner.interrupt_all();
    }

    fn close_pool(&self, entry: Arc<Self::Pool>) {
        entry.inner.close_all();
    }

    fn acquire_native(
        &self,
        pool: &Arc<Self::Pool>,
        ctx: BrokerRequestContext,
    ) -> Result<Self::Conn, Self::Error> {
        let cancel_guard = pool.arm_pinned_cancel(ctx);
        let tx = pool.inner.begin_pinned_tx(&cancel_guard.flag)?;
        Ok(DuckPinnedConn { tx: Some(tx) })
    }

    fn execute_pinned(
        &self,
        pool: &Arc<Self::Pool>,
        conn: &mut Self::Conn,
        op: BrokerPinnedOp<'_>,
        ctx: BrokerRequestContext,
    ) -> Result<BrokerExecOutcome, Self::Error> {
        let cancel_guard = pool.arm_pinned_cancel(ctx);
        match op {
            BrokerPinnedOp::Begin(_) => Ok(BrokerExecOutcome::Count {
                rowcount: 0,
                lastrowid: None,
            }),
            BrokerPinnedOp::Execute { sql, params, .. } => {
                let tx = conn.tx.as_mut().ok_or_else(|| {
                    DuckDBClientError::Operational("pinned transaction already released".into())
                })?;
                let (norm_sql, _) = normalize_placeholders(sql, PlaceholderStyle::QuestionMark);
                let bound = if params.is_empty() {
                    BoundParams::Empty
                } else {
                    BoundParams::Positional(params.iter().map(scalar_to_duck_value).collect())
                };
                execute_on_target(
                    DuckExecTarget::Pinned(tx),
                    norm_sql,
                    bound,
                    ctx.chunk_rows,
                    &cancel_guard.flag,
                )
            }
            BrokerPinnedOp::ExecuteMany { .. } => Err(DuckDBClientError::NotSupported(
                "EXECUTE_MANY is not supported in DuckDB broker pool".to_string(),
            )),
            BrokerPinnedOp::Commit => {
                if let Some(tx) = conn.tx.take() {
                    tx.commit(&cancel_guard.flag)?;
                }
                Ok(BrokerExecOutcome::Count {
                    rowcount: 0,
                    lastrowid: None,
                })
            }
            BrokerPinnedOp::Rollback => {
                if let Some(tx) = conn.tx.take() {
                    tx.rollback()?;
                }
                Ok(BrokerExecOutcome::Count {
                    rowcount: 0,
                    lastrowid: None,
                })
            }
            BrokerPinnedOp::Savepoint(name) => {
                if let Some(tx) = conn.tx.as_mut() {
                    tx.savepoint(name)?;
                }
                Ok(BrokerExecOutcome::Count {
                    rowcount: 0,
                    lastrowid: None,
                })
            }
            BrokerPinnedOp::ReleaseSavepoint(name) => {
                if let Some(tx) = conn.tx.as_mut() {
                    tx.release_savepoint(name)?;
                }
                Ok(BrokerExecOutcome::Count {
                    rowcount: 0,
                    lastrowid: None,
                })
            }
            BrokerPinnedOp::RollbackToSavepoint(name) => {
                if let Some(tx) = conn.tx.as_mut() {
                    tx.rollback_to_savepoint(name, &cancel_guard.flag)?;
                }
                Ok(BrokerExecOutcome::Count {
                    rowcount: 0,
                    lastrowid: None,
                })
            }
        }
    }

    fn execute_unpinned(
        &self,
        pool: &Arc<Self::Pool>,
        op: BrokerUnpinnedOp<'_>,
        ctx: BrokerRequestContext,
    ) -> Result<BrokerExecOutcome, Self::Error> {
        match op {
            BrokerUnpinnedOp::Execute { sql, params, .. } => {
                let (norm_sql, _) = normalize_placeholders(sql, PlaceholderStyle::QuestionMark);
                let bound = if params.is_empty() {
                    BoundParams::Empty
                } else {
                    BoundParams::Positional(params.iter().map(scalar_to_duck_value).collect())
                };
                let cancel_guard = pool.arm_unpinned_cancel(ctx);
                execute_on_target(
                    DuckExecTarget::Inner(&pool.inner),
                    norm_sql,
                    bound,
                    ctx.chunk_rows,
                    &cancel_guard.flag,
                )
            }
            BrokerUnpinnedOp::ExecuteMany { .. } => Err(DuckDBClientError::NotSupported(
                "EXECUTE_MANY is not supported in DuckDB broker pool".to_string(),
            )),
        }
    }

    fn reset_connection(&self, _pool: &Arc<Self::Pool>, mut conn: Self::Conn) {
        if let Some(tx) = conn.tx.take() {
            let _ = tx.rollback();
        }
    }

    fn discard_connection(&self, pool: &Arc<Self::Pool>, conn: Self::Conn) {
        self.reset_connection(pool, conn);
    }

    fn cancel_handle(&self, conn: &Self::Conn) -> Option<Self::CancelToken> {
        conn.tx.as_ref().map(PinnedDuckTx::interrupt_handle)
    }

    fn trigger_cancel(&self, token: &Self::CancelToken) -> Result<(), Self::Error> {
        token.interrupt();
        Ok(())
    }

    fn cancel_request(
        &self,
        pool: &Arc<Self::Pool>,
        ctx: BrokerRequestContext,
    ) -> Result<(), Self::Error> {
        pool.cancel_scope(cancel_lease(ctx));
        Ok(())
    }

    fn classify_error(&self, err: &Self::Error) -> (&'static str, Option<String>) {
        (
            duckdb_error_class(err),
            err.sqlstate().map(ToOwned::to_owned),
        )
    }

    fn select_arrow_ipc(
        &self,
        pool: &Arc<Self::Pool>,
        conn: Option<&mut Self::Conn>,
        req: &DbRpcDecodedRequest,
    ) -> Result<Option<BrokerArrowResult>, Self::Error> {
        if req.chunk_rows == 0 {
            return Ok(None);
        }
        let Some(raw_sql) = req.sql.as_deref() else {
            return Ok(None);
        };
        let (norm_sql, _) = normalize_placeholders(raw_sql, PlaceholderStyle::QuestionMark);
        if !sql_returns_rows(&norm_sql) {
            return Ok(None);
        }
        let bound = if req.params.is_empty() {
            BoundParams::Empty
        } else {
            BoundParams::Positional(req.params.iter().map(scalar_to_duck_value).collect())
        };
        let page_rows = usize::try_from(req.chunk_rows).unwrap_or(usize::MAX).max(1);
        let ctx = BrokerRequestContext {
            pool_id: 0,
            lease_slot: req.lease_slot,
            lease_generation: req.lease_generation,
            request_id: req.request_id,
            chunk_rows: req.chunk_rows,
        };
        let payload = if let Some(pinned) = conn {
            let cancel_guard = pool.arm_pinned_cancel(ctx);
            let tx = pinned.tx.as_mut().ok_or_else(|| {
                DuckDBClientError::Operational("pinned transaction already released".into())
            })?;
            tx.query_arrow_payload(norm_sql, bound, page_rows, usize::MAX, &cancel_guard.flag)?
        } else {
            let cancel_guard = pool.arm_unpinned_cancel(ctx);
            pool.inner.query_arrow_payload(
                norm_sql,
                bound,
                page_rows,
                usize::MAX,
                &cancel_guard.flag,
            )?
        };
        arrow_payload_to_pages(payload, page_rows).map(Some)
    }
}

/// Shared-memory broker backend managing single-writer DuckDB pools (`DIALECT_TAG_DUCKDB = 6`)
/// with per-lease pinned cloned connections for concurrent transactions.
pub struct DuckDBBrokerBackend {
    engine: GenericBrokerEngine<DuckDBBrokerDialect>,
}

impl Default for DuckDBBrokerBackend {
    fn default() -> Self {
        Self::new()
    }
}

impl DuckDBBrokerBackend {
    /// Construct a new [`DuckDBBrokerBackend`].
    #[must_use]
    pub fn new() -> Self {
        Self {
            engine: GenericBrokerEngine::new(DuckDBBrokerDialect),
        }
    }
}

impl BrokerEngineBackend for DuckDBBrokerBackend {
    fn dialect_tag(&self) -> u16 {
        self.engine.dialect_tag()
    }

    fn dialect_name(&self) -> &'static str {
        self.engine.dialect_name()
    }

    fn normalize_statement(&self, sql: &str) -> (String, usize) {
        self.engine.normalize_statement(sql)
    }
}

impl BrokerPoolBackend for DuckDBBrokerBackend {
    fn open_pool(&self, dsn: &str, max_size: u32) -> Result<u64, String> {
        self.engine.open_pool(dsn, max_size)
    }

    fn execute(&self, pool_id: u64, frame: &[u8]) -> Result<Vec<u8>, String> {
        self.engine.execute(pool_id, frame)
    }

    fn close_pool(&self, pool_id: u64) {
        self.engine.close_pool(pool_id);
    }
}

/// Export the `vertebra.BrokerEngineCapsule` PyCapsule for DuckDB (`DIALECT_TAG_DUCKDB = 6`).
#[cfg(feature = "pyo3")]
#[pyfunction]
pub fn broker_engine_capsule(py: Python<'_>) -> PyResult<Bound<'_, PyCapsule>> {
    new_broker_engine_pycapsule(py, Arc::new(DuckDBBrokerBackend::new()))
}

#[cfg(test)]
mod tests {
    use super::*;
    use vertebra_core::dbrpc::DbRpcOp;
    use vertebra_test_support::broker::{decode_response, encode_request_frame};

    #[test]
    fn broker_pool_leaves_optional_extensions_unloaded() {
        let broker = DuckDBBrokerBackend::new();
        let pool = broker.open_pool(":memory:", 1).unwrap();
        let resp = decode_response(
            &broker
                .execute(
                    pool,
                    &encode_request_frame(
                        DbRpcOp::Execute,
                        1,
                        0,
                        0,
                        Some("SELECT extension_name FROM duckdb_extensions() WHERE loaded AND extension_name IN ('parquet', 'httpfs')"),
                        None,
                    ),
                )
                .unwrap(),
        );
        broker.close_pool(pool);
        assert_eq!(resp.status, 0);
        assert_eq!(resp.rowcount, 0);
    }

    #[test]
    fn broker_enforces_active_shm_cap_for_unclosed_unleased_queries() {
        assert_eq!(
            DuckDBBrokerDialect.max_active_shm_per_pool(),
            Some(DUCKDB_MAX_ACTIVE_SHM)
        );
        let broker = DuckDBBrokerBackend::new();
        let pool = broker.open_pool(":memory:", 1).unwrap();
        for req_id in 1..=(DUCKDB_MAX_ACTIVE_SHM as u64 + 4) {
            let resp = decode_response(
                &broker
                    .execute(
                        pool,
                        &encode_request_frame(
                            DbRpcOp::Execute,
                            req_id,
                            0,
                            0,
                            Some("SELECT i AS n FROM range(260) AS t(i)"),
                            None,
                        ),
                    )
                    .unwrap(),
            );
            assert_eq!(resp.status, 0, "req {req_id} failed: {:?}", resp.err_msg);
            assert!(resp.arrow_shm.is_some());
        }
        assert_eq!(broker.engine.active_shm_count(), DUCKDB_MAX_ACTIVE_SHM);
        assert_eq!(broker.engine.active_cursor_count(), DUCKDB_MAX_ACTIVE_SHM);
        broker.close_pool(pool);
        assert_eq!(broker.engine.active_shm_count(), 0);
        assert_eq!(broker.engine.active_cursor_count(), 0);
    }

    #[test]
    fn cancel_scope_isolates_unleased_from_leased_and_pinned() {
        let entry = DuckDBBrokerDialect.open_pool(":memory:", 2).unwrap();
        let ctx = |slot, generation| BrokerRequestContext {
            pool_id: 1,
            lease_slot: slot,
            lease_generation: generation,
            request_id: 1,
            chunk_rows: 0,
        };
        let unleased = entry.arm_unpinned_cancel(ctx(0, 0));
        let leased_unpinned = entry.arm_unpinned_cancel(ctx(1, 2));
        let pinned = entry.arm_pinned_cancel(ctx(2, 3));

        DuckDBBrokerDialect
            .cancel_request(&entry, ctx(0, 0))
            .unwrap();
        assert!(unleased.flag.load(Ordering::Acquire));
        assert!(!leased_unpinned.flag.load(Ordering::Acquire));
        assert!(!pinned.flag.load(Ordering::Acquire));

        DuckDBBrokerDialect
            .cancel_request(&entry, ctx(1, 2))
            .unwrap();
        assert!(leased_unpinned.flag.load(Ordering::Acquire));
        assert!(!pinned.flag.load(Ordering::Acquire));

        drop((unleased, leased_unpinned, pinned));
        assert!(entry.active_cancels.lock().unwrap().is_empty());
        DuckDBBrokerDialect.close_pool(entry);
    }

    #[test]
    fn select_arrow_ipc_pages_results_and_preserves_columns_unpinned_and_pinned() {
        let entry = DuckDBBrokerDialect.open_pool(":memory:", 2).unwrap();
        let make_req = |sql: &str, chunk_rows: u64| DbRpcDecodedRequest {
            version: 2,
            op: DbRpcOp::Execute,
            request_id: 1,
            lease_slot: 0,
            lease_generation: 0,
            sql: Some(sql.to_string()),
            params: Vec::new(),
            named_params: None,
            chunk_rows,
            savepoint: None,
        };

        // Unpinned 5-row query paged by chunk_rows = 2 -> [2, 2, 1] with exact column names.
        let unpinned = DuckDBBrokerDialect
            .select_arrow_ipc(
                &entry,
                None,
                &make_req(
                    "SELECT i AS id, 'row-' || i AS label FROM range(5) AS t(i)",
                    2,
                ),
            )
            .unwrap()
            .expect("chunk_rows > 0 SELECT returns BrokerArrowResult");
        assert_eq!(
            unpinned.columns,
            vec!["id".to_string(), "label".to_string()]
        );
        let counts: Vec<usize> = unpinned.pages.iter().map(|p| p.row_count).collect();
        assert_eq!(counts, vec![2, 2, 1]);

        // Zero-row query preserves schema/column names in one empty Arrow IPC page.
        let empty = DuckDBBrokerDialect
            .select_arrow_ipc(
                &entry,
                None,
                &make_req(
                    "SELECT i AS id, 'x' AS label FROM range(5) AS t(i) WHERE i > 99",
                    2,
                ),
            )
            .unwrap()
            .expect("zero-row SELECT returns BrokerArrowResult");
        assert_eq!(empty.columns, vec!["id".to_string(), "label".to_string()]);
        assert_eq!(empty.pages.len(), 1);
        assert_eq!(empty.pages[0].row_count, 0);

        // chunk_rows == 0 or non-SELECT returns Ok(None).
        assert!(
            DuckDBBrokerDialect
                .select_arrow_ipc(&entry, None, &make_req("SELECT 1", 0))
                .unwrap()
                .is_none()
        );
        assert!(
            DuckDBBrokerDialect
                .select_arrow_ipc(&entry, None, &make_req("CREATE TABLE t_ddl (x INT)", 2))
                .unwrap()
                .is_none()
        );

        // Pinned connection path also pages accurately and sees transaction-local rows.
        let ctx = BrokerRequestContext {
            pool_id: 1,
            lease_slot: 1,
            lease_generation: 1,
            request_id: 10,
            chunk_rows: 2,
        };
        let mut pinned = DuckDBBrokerDialect.acquire_native(&entry, ctx).unwrap();
        DuckDBBrokerDialect
            .execute_pinned(
                &entry,
                &mut pinned,
                BrokerPinnedOp::Execute {
                    sql: "CREATE TABLE tx_items (n BIGINT)",
                    params: &[],
                    named_params: None,
                },
                ctx,
            )
            .unwrap();
        DuckDBBrokerDialect
            .execute_pinned(
                &entry,
                &mut pinned,
                BrokerPinnedOp::Execute {
                    sql: "INSERT INTO tx_items SELECT i FROM range(5) AS t(i)",
                    params: &[],
                    named_params: None,
                },
                ctx,
            )
            .unwrap();
        let pinned_res = DuckDBBrokerDialect
            .select_arrow_ipc(
                &entry,
                Some(&mut pinned),
                &make_req("SELECT n FROM tx_items ORDER BY n", 2),
            )
            .unwrap()
            .expect("pinned SELECT returns paged BrokerArrowResult");
        assert_eq!(pinned_res.columns, vec!["n".to_string()]);
        let pinned_counts: Vec<usize> = pinned_res.pages.iter().map(|p| p.row_count).collect();
        assert_eq!(pinned_counts, vec![2, 2, 1]);
        DuckDBBrokerDialect.reset_connection(&entry, pinned);
        DuckDBBrokerDialect.close_pool(entry);
    }
}
