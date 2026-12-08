//! Shared PEP 249 cursor core, rewrite plan LRU cache, row materialization, and column descriptions.

use std::sync::atomic::AtomicBool;
use std::sync::{Arc, Mutex, OnceLock};

use pyo3::prelude::*;
use pyo3::types::{PyList, PyTuple};
use vertebra_db::py_cursor::{
    DEFAULT_PLAN_CACHE_CAPACITY, PlanLruCache, build_description_7tuple, rows_to_tuples,
};
use vertebra_db::py_errors::cursor_interface_err;

pub(crate) use vertebra_db::py_cursor::{BufferedCursorState, BufferedExecutingGuard, lock_state};

use crate::client::SybaseClient;
use crate::codecs::temporal::cell_to_py;
use crate::codecs::{SybaseColumnMeta, SybaseQueryResult, SybaseTypeId};
use crate::errors::{SybaseError, sybase_error_to_py};
use crate::params::{RewrittenSql, SybaseParam, ensure_single_style, rewrite_sybase_sql};
use crate::py_params::{
    prepare_many_sql_and_params, prepare_sql_and_params, py_any_to_sybase_param,
};

static REWRITE_PLAN_CACHE: OnceLock<Mutex<PlanLruCache<Arc<RewrittenSql>>>> = OnceLock::new();

fn plan_cache() -> &'static Mutex<PlanLruCache<Arc<RewrittenSql>>> {
    REWRITE_PLAN_CACHE.get_or_init(|| Mutex::new(PlanLruCache::new(DEFAULT_PLAN_CACHE_CAPACITY)))
}

/// Look up or compute the cached [`RewrittenSql`] plan for `sql`.
pub(crate) fn rewrite_plan_for(sql: &str) -> Arc<RewrittenSql> {
    {
        let mut cache = lock_state(plan_cache());
        if let Some(hit) = cache.get(sql) {
            return hit;
        }
    }

    let plan = Arc::new(rewrite_sybase_sql(sql));
    let mut cache = lock_state(plan_cache());
    cache.insert(sql.into(), plan)
}

/// Return the canonical Sybase display type name for a column, or `None` for untyped `NULL`.
pub(crate) const fn column_type_name(col: &SybaseColumnMeta) -> Option<&'static str> {
    match col.data_type {
        SybaseTypeId::Null => None,
        SybaseTypeId::Bit => Some("bit"),
        SybaseTypeId::Int1 => Some("tinyint"),
        SybaseTypeId::SInt1 => Some("sint1"),
        SybaseTypeId::Int2 => Some("smallint"),
        SybaseTypeId::Int4 => Some("int"),
        SybaseTypeId::Int8 | SybaseTypeId::IntN => Some("bigint"),
        SybaseTypeId::UInt2 => Some("usmallint"),
        SybaseTypeId::UInt4 => Some("uint"),
        SybaseTypeId::UInt8 | SybaseTypeId::UIntN => Some("ubigint"),
        SybaseTypeId::Flt4 => Some("real"),
        SybaseTypeId::Flt8 | SybaseTypeId::FltN => Some("float"),
        SybaseTypeId::DecimalN => Some("decimal"),
        SybaseTypeId::NumericN => Some("numeric"),
        SybaseTypeId::Money | SybaseTypeId::MoneyN => Some("money"),
        SybaseTypeId::Money4 => Some("smallmoney"),
        SybaseTypeId::Date | SybaseTypeId::DateN => Some("date"),
        SybaseTypeId::Time | SybaseTypeId::TimeN => Some("time"),
        SybaseTypeId::BigTimeN => Some("bigtime"),
        SybaseTypeId::DateTime | SybaseTypeId::DateTimeN => Some("datetime"),
        SybaseTypeId::DateTime4 => Some("smalldatetime"),
        SybaseTypeId::BigDateTimeN => Some("bigdatetime"),
        SybaseTypeId::Char => Some("char"),
        SybaseTypeId::VarChar => Some("varchar"),
        SybaseTypeId::LongChar => Some("longchar"),
        SybaseTypeId::Text => Some("text"),
        SybaseTypeId::UniText => Some("unitext"),
        SybaseTypeId::Binary => Some("binary"),
        SybaseTypeId::VarBinary => Some("varbinary"),
        SybaseTypeId::LongBinary if col.is_unicode_binary() => Some("univarchar"),
        SybaseTypeId::LongBinary => Some("longbinary"),
        SybaseTypeId::Image if col.is_unitext_image() => Some("unitext"),
        SybaseTypeId::Image => Some("image"),
    }
}

/// Resolve the display column name (preferring `label`, then `name`, then `col_<idx>`).
pub(crate) fn display_column_name(col: &SybaseColumnMeta, idx: usize) -> String {
    if !col.label.is_empty() {
        col.label.clone()
    } else if !col.name.is_empty() {
        col.name.clone()
    } else {
        format!("col_{idx}")
    }
}

/// Convert all rows in `result` into Python tuples once via [`cell_to_py`].
pub(crate) fn materialize_rows(
    py: Python<'_>,
    result: &SybaseQueryResult,
) -> PyResult<Vec<Py<PyTuple>>> {
    rows_to_tuples(py, &result.rows, cell_to_py)
}

/// Build the PEP 249 `description` tuple of 7-tuples, or `None` when `columns` is empty.
pub(crate) fn build_cursor_description(
    py: Python<'_>,
    columns: &[SybaseColumnMeta],
) -> PyResult<Option<Py<PyTuple>>> {
    if columns.is_empty() {
        return Ok(None);
    }
    let mut items: Vec<(String, Option<Py<PyAny>>, Option<bool>)> =
        Vec::with_capacity(columns.len());
    for (idx, col) in columns.iter().enumerate() {
        let name = display_column_name(col, idx);
        let type_obj = match column_type_name(col) {
            Some(type_name) => Some(type_name.into_pyobject(py)?.into_any().unbind()),
            None => None,
        };
        items.push((name, type_obj, Some(col.nullable)));
    }
    Ok(Some(build_description_7tuple(py, items)?))
}

/// Prepare SQL and parameters using the cached rewrite plan for fast positional paths and
/// delegating general/mapping containers to [`prepare_sql_and_params`].
pub(crate) fn prepare_sql_and_params_cached(
    py: Python<'_>,
    sql: &str,
    params: Option<&Bound<'_, PyAny>>,
) -> PyResult<(String, Vec<SybaseParam>)> {
    let outcome: Result<(String, Vec<SybaseParam>), SybaseError> = (|| {
        let plan = rewrite_plan_for(sql);
        ensure_single_style(&plan)?;
        match params {
            None => {
                if plan.param_count != 0 {
                    return Err(SybaseError::programming(format!(
                        "SQL statement expects {} parameter(s), got None",
                        plan.param_count
                    )));
                }
                Ok((plan.sql.clone(), Vec::new()))
            }
            Some(p) if p.is_none() => {
                if plan.param_count != 0 {
                    return Err(SybaseError::programming(format!(
                        "SQL statement expects {} parameter(s), got None",
                        plan.param_count
                    )));
                }
                Ok((plan.sql.clone(), Vec::new()))
            }
            Some(p) if plan.named_order.is_empty() => {
                if let Ok(tuple) = p.cast_exact::<PyTuple>() {
                    if tuple.len() != plan.param_count {
                        return Err(SybaseError::programming(format!(
                            "SQL statement expects {} parameter(s), got {}",
                            plan.param_count,
                            tuple.len()
                        )));
                    }
                    let mut out = Vec::with_capacity(tuple.len());
                    for item in tuple.iter() {
                        out.push(py_any_to_sybase_param(&item)?);
                    }
                    return Ok((plan.sql.clone(), out));
                }
                if let Ok(list) = p.cast_exact::<PyList>() {
                    if list.len() != plan.param_count {
                        return Err(SybaseError::programming(format!(
                            "SQL statement expects {} parameter(s), got {}",
                            plan.param_count,
                            list.len()
                        )));
                    }
                    let mut out = Vec::with_capacity(list.len());
                    for item in list.iter() {
                        out.push(py_any_to_sybase_param(&item)?);
                    }
                    return Ok((plan.sql.clone(), out));
                }
                prepare_sql_and_params(sql, p)
            }
            Some(p) => prepare_sql_and_params(sql, p),
        }
    })();

    outcome.map_err(|err| sybase_error_to_py(py, err))
}

/// Shared non-I/O cursor core reused by [`crate::cursor_sync::SyncSybaseCursor`] and
/// [`crate::cursor_async::AsyncSybaseCursor`].
#[derive(Clone)]
pub(crate) struct SybaseCursorCore {
    pub(crate) client: Arc<SybaseClient>,
    pub(crate) state: Arc<Mutex<BufferedCursorState>>,
    pub(crate) executing: Arc<AtomicBool>,
    pub(crate) lazy_begin: bool,
}

impl SybaseCursorCore {
    pub(crate) fn new(client: Arc<SybaseClient>, lazy_begin: bool) -> Self {
        Self {
            client,
            state: Arc::new(Mutex::new(BufferedCursorState::new())),
            executing: Arc::new(AtomicBool::new(false)),
            lazy_begin,
        }
    }

    pub(crate) fn description(&self, py: Python<'_>) -> Option<Py<PyTuple>> {
        lock_state(&self.state).description(py)
    }

    pub(crate) fn rowcount(&self) -> i64 {
        lock_state(&self.state).rowcount()
    }

    pub(crate) fn lastrowid(&self, py: Python<'_>) -> Option<Py<PyAny>> {
        lock_state(&self.state).lastrowid(py)
    }

    pub(crate) fn arraysize(&self) -> usize {
        lock_state(&self.state).arraysize()
    }

    pub(crate) fn set_arraysize(&self, py: Python<'_>, value: i64) -> PyResult<()> {
        if value < 1 {
            return Err(cursor_interface_err(
                py,
                "arraysize must be a positive integer",
            ));
        }
        lock_state(&self.state).set_arraysize(py, value)
    }

    pub(crate) fn fetchone(&self, py: Python<'_>) -> PyResult<Option<Py<PyTuple>>> {
        lock_state(&self.state).fetchone(py)
    }

    pub(crate) fn fetchmany(&self, py: Python<'_>, size: Option<i64>) -> PyResult<Py<PyList>> {
        lock_state(&self.state).fetchmany(py, size)
    }

    pub(crate) fn fetchall(&self, py: Python<'_>) -> PyResult<Py<PyList>> {
        lock_state(&self.state).fetchall(py)
    }

    pub(crate) fn close(&self) {
        lock_state(&self.state).close();
    }

    pub(crate) fn ensure_open(&self, py: Python<'_>) -> PyResult<()> {
        lock_state(&self.state).ensure_open(py)
    }

    pub(crate) fn prepare_execute(
        &self,
        py: Python<'_>,
        sql: &str,
        params: Option<&Bound<'_, PyAny>>,
    ) -> PyResult<(String, Vec<SybaseParam>)> {
        match prepare_sql_and_params_cached(py, sql, params) {
            Ok(prepared) => Ok(prepared),
            Err(err) => {
                lock_state(&self.state).clear_result();
                Err(err)
            }
        }
    }

    pub(crate) fn prepare_executemany(
        &self,
        py: Python<'_>,
        sql: &str,
        seq_of_params: &Bound<'_, PyAny>,
    ) -> PyResult<(String, Vec<Vec<SybaseParam>>)> {
        match prepare_many_sql_and_params(sql, seq_of_params) {
            Ok(prepared) => Ok(prepared),
            Err(err) => {
                lock_state(&self.state).clear_result();
                Err(sybase_error_to_py(py, err))
            }
        }
    }

    pub(crate) fn store_query_result(
        state: &mut BufferedCursorState,
        py: Python<'_>,
        result: &SybaseQueryResult,
    ) -> PyResult<()> {
        let desc = build_cursor_description(py, &result.columns)?;
        let rows = materialize_rows(py, result)?;
        state.store(desc, rows, result.rows_affected, None);
        Ok(())
    }

    pub(crate) fn store_many_result(state: &mut BufferedCursorState, total: i64) {
        state.store(None, Vec::new(), total, None);
    }
}

/// Shared async execution helper for both sync and async cursors.
pub(crate) async fn run_cursor_statement(
    client: Arc<SybaseClient>,
    lazy_begin: bool,
    sql: String,
    params: Vec<SybaseParam>,
) -> Result<SybaseQueryResult, SybaseError> {
    if lazy_begin && !client.in_transaction() {
        client.begin(None).await?;
    }
    client.execute_statement(&sql, &params).await
}

/// Shared async `executemany` helper for both sync and async cursors.
pub(crate) async fn run_cursor_executemany(
    client: Arc<SybaseClient>,
    lazy_begin: bool,
    sql: String,
    param_sets: Vec<Vec<SybaseParam>>,
) -> Result<i64, SybaseError> {
    if lazy_begin && !client.in_transaction() {
        client.begin(None).await?;
    }
    client.execute_many(&sql, &param_sets).await
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::runtime::SYBASE_COMPLETION_DRAINER_ATTR;

    fn col(name: &str, data_type: SybaseTypeId, nullable: bool) -> SybaseColumnMeta {
        SybaseColumnMeta {
            name: name.to_string(),
            label: name.to_string(),
            catalog: String::new(),
            schema: String::new(),
            table: String::new(),
            status: 0,
            usertype: 0,
            data_type,
            max_len: 0,
            precision: 0,
            scale: 0,
            nullable,
        }
    }

    #[test]
    fn drainer_attribute_matches_contract() {
        assert_eq!(
            SYBASE_COMPLETION_DRAINER_ATTR,
            "_vertebra_sybase_completion_drainer"
        );
    }

    #[test]
    fn rewrite_plan_cache_reuses_arc_for_same_sql() {
        let p1 = rewrite_plan_for("SELECT * FROM sybase_plan_cache_test WHERE id = :id");
        let p2 = rewrite_plan_for("SELECT * FROM sybase_plan_cache_test WHERE id = :id");
        assert!(Arc::ptr_eq(&p1, &p2));
        assert_eq!(p1.sql, "SELECT * FROM sybase_plan_cache_test WHERE id = ?");
        assert_eq!(p1.param_count, 1);
    }

    #[test]
    fn description_is_none_for_dml_and_seven_tuples_for_columns() {
        Python::initialize();
        Python::attach(|py| {
            assert!(build_cursor_description(py, &[]).unwrap().is_none());

            let cols = vec![
                col("id", SybaseTypeId::Int4, false),
                col("name", SybaseTypeId::VarChar, true),
            ];
            let desc = build_cursor_description(py, &cols)
                .unwrap()
                .expect("description tuple");
            let bound = desc.bind(py);
            assert_eq!(bound.len(), 2);

            let first = bound.get_item(0).unwrap();
            let first_tup = first.cast::<PyTuple>().unwrap();
            assert_eq!(first_tup.len(), 7);
            assert_eq!(
                first_tup.get_item(0).unwrap().extract::<String>().unwrap(),
                "id"
            );
            assert_eq!(
                first_tup
                    .get_item(1)
                    .unwrap()
                    .extract::<Option<String>>()
                    .unwrap()
                    .as_deref(),
                Some("int")
            );

            let second = bound.get_item(1).unwrap();
            let second_tup = second.cast::<PyTuple>().unwrap();
            assert_eq!(second_tup.len(), 7);
            assert_eq!(
                second_tup.get_item(0).unwrap().extract::<String>().unwrap(),
                "name"
            );
            assert_eq!(
                second_tup
                    .get_item(1)
                    .unwrap()
                    .extract::<Option<String>>()
                    .unwrap()
                    .as_deref(),
                Some("varchar")
            );
        });
    }
}
