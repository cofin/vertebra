//! Shared-memory broker backend and PyCapsule entrypoint for SQLite.

use std::collections::HashMap;
use std::sync::Arc;

use parking_lot::Mutex;
use pyo3::prelude::*;
use pyo3::types::PyCapsule;
use vertebra_core::broker::DIALECT_TAG_SQLITE;
use vertebra_core::dbrpc::DbRpcOp;
use vertebra_core::shm::ShmRegion;
use vertebra_db::arrow_shm::{
    ACTIVE_ARROW_SHM_REGIONS, normalize_shm_name, release_shm_arrow_frame,
    write_shm_arrow_region_unregistered,
};
use vertebra_db::broker_capsule::{BrokerEngineBackend, BrokerPoolBackend};
use vertebra_db::py_broker::{BrokerPoolRegistry, next_shm_name};
use vertebra_db::{
    DbRpcEncodedResponse, DbRpcScalar, PlaceholderStyle, decode_dbrpc_request_frame,
    encode_dbrpc_response_frame, new_broker_engine_pycapsule, normalize_placeholders,
};

use crate::arrow_bridge::ArrowResultPayload;
use crate::config::SqliteClientConfig;
use crate::errors::SqliteClientError;
use crate::value::{BoundParams, SqliteValue};
use crate::worker::SqlitePool;

fn scalar_to_sqlite_value(scalar: &DbRpcScalar) -> SqliteValue {
    match scalar {
        DbRpcScalar::Null => SqliteValue::Null,
        DbRpcScalar::Bool(b) => SqliteValue::Integer(if *b { 1 } else { 0 }),
        DbRpcScalar::Int(i) => SqliteValue::Integer(*i),
        DbRpcScalar::UInt(u) => SqliteValue::Integer(*u as i64),
        DbRpcScalar::Float(f) => SqliteValue::Real(*f),
        DbRpcScalar::Str(s) => SqliteValue::Text(s.clone()),
        DbRpcScalar::Bytes(b) => SqliteValue::Blob(b.clone()),
    }
}

fn sqlite_err_class(err: &SqliteClientError) -> &'static str {
    match err {
        SqliteClientError::InvalidInput(_) => "InterfaceError",
        SqliteClientError::Operational { .. } | SqliteClientError::ShmArrow(_) => {
            "OperationalError"
        }
        SqliteClientError::Integrity { .. } => "IntegrityError",
        SqliteClientError::Programming { .. } => "ProgrammingError",
        SqliteClientError::Data { .. } => "DataError",
        SqliteClientError::NotFound(_) => "NotFoundError",
        SqliteClientError::Cancelled(_) => "QueryCancelledError",
    }
}

fn validate_savepoint_name(raw: &str) -> Result<String, SqliteClientError> {
    let trimmed = raw.trim();
    if trimmed.is_empty()
        || !trimmed
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'_')
    {
        return Err(SqliteClientError::programming(format!(
            "invalid SQLite savepoint identifier `{raw}`"
        )));
    }
    Ok(trimmed.to_string())
}

/// Shared-memory broker backend for SQLite (`DIALECT_TAG_SQLITE = 3`).
pub struct SqliteBrokerBackend {
    pools: BrokerPoolRegistry<SqlitePool>,
    active_shm: Mutex<HashMap<String, (u64, Arc<ShmRegion>)>>,
}

impl Default for SqliteBrokerBackend {
    fn default() -> Self {
        Self::new()
    }
}

impl SqliteBrokerBackend {
    /// Construct a new [`SqliteBrokerBackend`].
    #[must_use]
    pub fn new() -> Self {
        Self {
            pools: BrokerPoolRegistry::new(),
            active_shm: Mutex::new(HashMap::new()),
        }
    }

    /// Retain `region` in the active SHM map until explicit release or backend/pool close.
    pub fn retain_shm(&self, pool_id: u64, shm_name: &str, region: Arc<ShmRegion>) -> String {
        let norm = normalize_shm_name(shm_name);
        ACTIVE_ARROW_SHM_REGIONS.insert(norm.clone(), Arc::clone(&region));
        self.active_shm
            .lock()
            .insert(norm.clone(), (pool_id, region));
        norm
    }

    /// Release and unlink a retained `VTBARROW` shared-memory segment by name.
    pub fn release_shm(&self, shm_name: &str) -> bool {
        let norm = normalize_shm_name(shm_name);
        let removed_local = self.active_shm.lock().remove(&norm);
        let removed_global = release_shm_arrow_frame(&norm);
        if let Some((_, region)) = removed_local {
            #[cfg(unix)]
            let _ = region.unlink_now();
            drop(region);
            true
        } else {
            removed_global
        }
    }

    /// Return the number of retained `VTBARROW` SHM segments currently held open.
    #[must_use]
    pub fn active_shm_count(&self) -> usize {
        self.active_shm.lock().len()
    }

    fn release_pool_shm(&self, pool_id: u64) {
        let names: Vec<String> = {
            let guard = self.active_shm.lock();
            guard
                .iter()
                .filter_map(|(k, (pid, _))| (*pid == pool_id).then_some(k.clone()))
                .collect()
        };
        for name in names {
            self.release_shm(&name);
        }
    }

    /// Close all pools and release all retained shared-memory segments.
    pub fn close(&self) {
        self.pools.clear();
        let shms: Vec<(String, Arc<ShmRegion>)> = self
            .active_shm
            .lock()
            .drain()
            .map(|(k, (_, region))| (k, region))
            .collect();
        for (name, region) in shms {
            let _ = release_shm_arrow_frame(&name);
            #[cfg(unix)]
            let _ = region.unlink_now();
            drop(region);
        }
    }
}

impl Drop for SqliteBrokerBackend {
    fn drop(&mut self) {
        self.close();
    }
}

impl BrokerEngineBackend for SqliteBrokerBackend {
    fn dialect_tag(&self) -> u16 {
        DIALECT_TAG_SQLITE
    }

    fn dialect_name(&self) -> &'static str {
        "sqlite"
    }

    fn normalize_statement(&self, sql: &str) -> (String, usize) {
        normalize_placeholders(sql, PlaceholderStyle::QuestionMark)
    }
}

impl BrokerPoolBackend for SqliteBrokerBackend {
    fn open_pool(&self, dsn: &str, max_size: u32) -> Result<u64, String> {
        let trimmed = dsn.trim();
        let path = if trimmed.is_empty() || trimmed == ":memory:" {
            ":memory:".to_string()
        } else if let Some((scheme, rest)) = trimmed.split_once("://") {
            let lower = scheme.to_ascii_lowercase();
            if lower != "sqlite" && lower != "file" {
                return Err(format!("invalid SQLite DSN scheme `{scheme}://`"));
            }
            rest.split_once('?')
                .map_or(rest, |(p, _)| p)
                .trim()
                .to_string()
        } else {
            trimmed.to_string()
        };

        let config = SqliteClientConfig {
            path,
            max_readers: (max_size as usize).max(1),
            ..Default::default()
        };

        let pool = SqlitePool::open(config).map_err(|e| e.to_string())?;
        Ok(self.pools.register(pool))
    }

    fn execute(&self, pool_id: u64, frame: &[u8]) -> Result<Vec<u8>, String> {
        let pool = self
            .pools
            .get(pool_id)
            .ok_or_else(|| format!("unknown SQLite broker pool_id {pool_id}"))?;

        let req = decode_dbrpc_request_frame(frame)
            .map_err(|e| format!("DBRPC request decode error: {e:?}"))?;

        match req.op {
            DbRpcOp::Begin => {
                let mode = match req.sql.as_deref() {
                    Some(raw) => {
                        let trimmed = raw.trim().trim_end_matches(';').trim();
                        let upper = trimmed.to_ascii_uppercase();
                        if upper == "BEGIN" {
                            String::new()
                        } else if let Some(rest) = upper.strip_prefix("BEGIN ") {
                            rest.trim().to_string()
                        } else {
                            trimmed.to_string()
                        }
                    }
                    None => "IMMEDIATE".to_string(),
                };
                return match pool.begin(mode) {
                    Ok(()) => Ok(encode_dbrpc_response_frame(
                        &DbRpcEncodedResponse::ok_count(req.request_id, 0, None),
                    )),
                    Err(e) => Ok(encode_dbrpc_response_frame(&DbRpcEncodedResponse::error(
                        req.request_id,
                        sqlite_err_class(&e),
                        e.to_string(),
                    ))),
                };
            }
            DbRpcOp::Commit => {
                return match pool.commit() {
                    Ok(()) => Ok(encode_dbrpc_response_frame(
                        &DbRpcEncodedResponse::ok_count(req.request_id, 0, None),
                    )),
                    Err(e) => Ok(encode_dbrpc_response_frame(&DbRpcEncodedResponse::error(
                        req.request_id,
                        sqlite_err_class(&e),
                        e.to_string(),
                    ))),
                };
            }
            DbRpcOp::Rollback => {
                let res = if let Some(sp) = req.savepoint.as_deref().filter(|s| !s.is_empty()) {
                    validate_savepoint_name(sp).and_then(|ident| {
                        pool.execute(
                            format!("ROLLBACK TO SAVEPOINT \"{ident}\""),
                            BoundParams::Empty,
                        )
                        .map(|_| ())
                    })
                } else {
                    pool.rollback()
                };
                return match res {
                    Ok(()) => Ok(encode_dbrpc_response_frame(
                        &DbRpcEncodedResponse::ok_count(req.request_id, 0, None),
                    )),
                    Err(e) => Ok(encode_dbrpc_response_frame(&DbRpcEncodedResponse::error(
                        req.request_id,
                        sqlite_err_class(&e),
                        e.to_string(),
                    ))),
                };
            }
            DbRpcOp::Savepoint => {
                let raw_sp = req
                    .savepoint
                    .as_deref()
                    .or(req.sql.as_deref())
                    .ok_or_else(|| "DBRPC Savepoint frame missing savepoint name".to_string())?;
                let res = validate_savepoint_name(raw_sp).and_then(|ident| {
                    pool.execute(format!("SAVEPOINT \"{ident}\""), BoundParams::Empty)
                        .map(|_| ())
                });
                return match res {
                    Ok(()) => Ok(encode_dbrpc_response_frame(
                        &DbRpcEncodedResponse::ok_count(req.request_id, 0, None),
                    )),
                    Err(e) => Ok(encode_dbrpc_response_frame(&DbRpcEncodedResponse::error(
                        req.request_id,
                        sqlite_err_class(&e),
                        e.to_string(),
                    ))),
                };
            }
            DbRpcOp::FetchChunk => {
                if let Some(shm_name) = req.savepoint.as_deref().or(req.sql.as_deref())
                    && !shm_name.trim().is_empty()
                {
                    self.release_shm(shm_name);
                }
                return Ok(encode_dbrpc_response_frame(
                    &DbRpcEncodedResponse::ok_count(req.request_id, 0, None),
                ));
            }
            DbRpcOp::Cancel => {
                pool.cancel();
                return Ok(encode_dbrpc_response_frame(
                    &DbRpcEncodedResponse::ok_count(req.request_id, 0, None),
                ));
            }
            DbRpcOp::Close => {
                self.close_pool(pool_id);
                return Ok(encode_dbrpc_response_frame(
                    &DbRpcEncodedResponse::ok_count(req.request_id, 0, None),
                ));
            }
            DbRpcOp::Execute | DbRpcOp::ExecuteMany => {}
        }

        let raw_sql = req
            .sql
            .as_deref()
            .ok_or_else(|| "DBRPC request frame missing SQL".to_string())?;
        let (norm_sql, _) = self.normalize_statement(raw_sql);
        let params = if req.params.is_empty() {
            BoundParams::Empty
        } else {
            BoundParams::Positional(req.params.iter().map(scalar_to_sqlite_value).collect())
        };

        let trimmed = norm_sql.trim_start();
        let upper = trimmed.to_ascii_uppercase();
        let is_query = req.op == DbRpcOp::Execute
            && (upper.starts_with("SELECT")
                || upper.starts_with("EXPLAIN")
                || upper.starts_with("WITH"));

        if is_query {
            match pool.select_to_arrow(norm_sql, params, 8192) {
                Ok(ArrowResultPayload::Shm {
                    shm_name,
                    row_count,
                    region,
                    ..
                }) => {
                    let retained_name = self.retain_shm(pool_id, &shm_name, region);
                    Ok(encode_dbrpc_response_frame(
                        &DbRpcEncodedResponse::ok_arrow_shm(
                            req.request_id,
                            row_count as i64,
                            Vec::new(),
                            retained_name,
                        ),
                    ))
                }
                Ok(ArrowResultPayload::Inline {
                    ipc_bytes,
                    row_count,
                    ..
                }) => {
                    let candidate = next_shm_name("/vtb_sqlite_bkr", '_');
                    match write_shm_arrow_region_unregistered(&candidate, &ipc_bytes) {
                        Ok((name, _, region)) => {
                            let retained_name = self.retain_shm(pool_id, &name, region);
                            Ok(encode_dbrpc_response_frame(
                                &DbRpcEncodedResponse::ok_arrow_shm(
                                    req.request_id,
                                    row_count as i64,
                                    Vec::new(),
                                    retained_name,
                                ),
                            ))
                        }
                        Err(err) => Ok(encode_dbrpc_response_frame(&DbRpcEncodedResponse::error(
                            req.request_id,
                            "OperationalError",
                            err,
                        ))),
                    }
                }
                Err(e) => Ok(encode_dbrpc_response_frame(&DbRpcEncodedResponse::error(
                    req.request_id,
                    sqlite_err_class(&e),
                    e.to_string(),
                ))),
            }
        } else {
            match pool.execute(norm_sql, params) {
                Ok(affected) => Ok(encode_dbrpc_response_frame(
                    &DbRpcEncodedResponse::ok_count(req.request_id, affected as i64, None),
                )),
                Err(e) => Ok(encode_dbrpc_response_frame(&DbRpcEncodedResponse::error(
                    req.request_id,
                    sqlite_err_class(&e),
                    e.to_string(),
                ))),
            }
        }
    }

    fn close_pool(&self, pool_id: u64) {
        if let Some(pool) = self.pools.remove(pool_id) {
            pool.close();
        }
        self.release_pool_shm(pool_id);
    }
}

/// Return a PyCapsule wrapping a BrokerPoolBackend for SQLite.
#[pyfunction]
pub fn broker_engine_capsule(py: Python<'_>) -> PyResult<Bound<'_, PyCapsule>> {
    new_broker_engine_pycapsule(py, Arc::new(SqliteBrokerBackend::new()))
}

#[cfg(test)]
mod tests {
    use super::*;
    use vertebra_core::dbrpc::{DBRPC_VERSION, DbRpcHeader};
    use vertebra_db::arrow_shm::read_shm_arrow_frame;

    fn make_dbrpc_frame(
        op: DbRpcOp,
        request_id: u64,
        sql: Option<&str>,
        savepoint: Option<&str>,
    ) -> Vec<u8> {
        let hdr = DbRpcHeader::new(op, request_id, 0, 1);
        let mut frame = Vec::new();
        frame.extend_from_slice(&hdr.encode());
        frame.push(0x99); // 9-element array
        frame.push(DBRPC_VERSION as u8);
        frame.push(op as u8);
        frame.push(request_id as u8);
        frame.push(0);
        frame.push(1);
        match sql {
            Some(s) => {
                let b = s.as_bytes();
                frame.push(0xd9);
                frame.push(b.len() as u8);
                frame.extend_from_slice(b);
            }
            None => frame.push(0xc0),
        }
        frame.push(0x90); // empty params
        match savepoint {
            Some(sp) => {
                let b = sp.as_bytes();
                frame.push(0xd9);
                frame.push(b.len() as u8);
                frame.extend_from_slice(b);
            }
            None => frame.push(0xc0),
        }
        frame.push(0); // chunk_rows
        frame
    }

    #[test]
    fn test_sqlite_broker_retains_shm_and_dispatches_control_ops_without_sql() {
        let backend = SqliteBrokerBackend::new();
        let pool_id = backend.open_pool(":memory:", 2).unwrap();

        // Control ops without `req.sql` must succeed instead of failing with missing SQL.
        let begin_resp = backend
            .execute(pool_id, &make_dbrpc_frame(DbRpcOp::Begin, 1, None, None))
            .unwrap();
        assert!(!begin_resp.is_empty());

        let create_resp = backend
            .execute(
                pool_id,
                &make_dbrpc_frame(
                    DbRpcOp::Execute,
                    2,
                    Some("CREATE TABLE items (id INT PRIMARY KEY, name TEXT)"),
                    None,
                ),
            )
            .unwrap();
        assert!(!create_resp.is_empty());

        let sp_resp = backend
            .execute(
                pool_id,
                &make_dbrpc_frame(DbRpcOp::Savepoint, 3, None, Some("sp1")),
            )
            .unwrap();
        assert!(!sp_resp.is_empty());

        backend
            .execute(
                pool_id,
                &make_dbrpc_frame(
                    DbRpcOp::Execute,
                    4,
                    Some("INSERT INTO items VALUES (1, 'discarded')"),
                    None,
                ),
            )
            .unwrap();

        backend
            .execute(
                pool_id,
                &make_dbrpc_frame(DbRpcOp::Rollback, 5, None, Some("sp1")),
            )
            .unwrap();

        backend
            .execute(
                pool_id,
                &make_dbrpc_frame(
                    DbRpcOp::Execute,
                    6,
                    Some("INSERT INTO items VALUES (2, 'kept')"),
                    None,
                ),
            )
            .unwrap();

        backend
            .execute(pool_id, &make_dbrpc_frame(DbRpcOp::Commit, 7, None, None))
            .unwrap();

        // SELECT over DBRPC must retain the Arrow SHM region until explicit release or close.
        let sel_resp = backend
            .execute(
                pool_id,
                &make_dbrpc_frame(
                    DbRpcOp::Execute,
                    8,
                    Some("SELECT id, name FROM items"),
                    None,
                ),
            )
            .unwrap();
        assert_eq!(backend.active_shm_count(), 1);
        let shm_name = {
            let guard = backend.active_shm.lock();
            guard.keys().next().unwrap().clone()
        };
        assert!(!sel_resp.is_empty());
        let ipc = read_shm_arrow_frame(&shm_name).expect("SHM segment must remain attached");
        assert!(!ipc.is_empty());

        // Release via FetchChunk control frame with shm_name in savepoint.
        backend
            .execute(
                pool_id,
                &make_dbrpc_frame(DbRpcOp::FetchChunk, 9, None, Some(&shm_name)),
            )
            .unwrap();
        assert_eq!(backend.active_shm_count(), 0);

        backend
            .execute(pool_id, &make_dbrpc_frame(DbRpcOp::Cancel, 10, None, None))
            .unwrap();
        backend
            .execute(pool_id, &make_dbrpc_frame(DbRpcOp::Close, 11, None, None))
            .unwrap();
        assert!(backend.pools.is_empty());
    }
}
