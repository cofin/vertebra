//! SQLite parameter binding and result value conversions.

#[cfg(feature = "pyo3")]
use std::cell::RefCell;
use std::collections::HashMap;
use std::sync::Arc;

#[cfg(feature = "pyo3")]
use pyo3::exceptions::PyValueError;
#[cfg(feature = "pyo3")]
use pyo3::prelude::*;
#[cfg(feature = "pyo3")]
use pyo3::sync::PyOnceLock;
#[cfg(feature = "pyo3")]
use pyo3::types::{
    PyBool, PyByteArray, PyBytes, PyDict, PyFloat, PyInt, PyList, PyMapping, PySequence, PyString,
    PyTuple,
};
use rusqlite::ToSql;
use rusqlite::types::{Assign, ValueRef};

#[cfg(feature = "pyo3")]
use vertebra_db::py_cursor::{encode_json_param, rows_to_structs_or_raw};
#[cfg(feature = "pyo3")]
use vertebra_db::wire_encode::{
    RowWireEncoder, WireCell, WireCellSink, validate_json, write_json_cell,
};

use crate::errors::SqliteClientError;

/// Scalar SQLite data value exchanged between worker threads and PyO3.
#[derive(Clone, Debug, PartialEq)]
pub enum SqliteValue {
    /// Null SQL value.
    Null,
    /// 64-bit signed integer (`INTEGER`).
    Integer(i64),
    /// 64-bit IEEE floating point (`REAL`).
    Real(f64),
    /// UTF-8 encoded text string (`TEXT`).
    Text(String),
    /// Raw binary blob (`BLOB` or SQLite 3.45+ `JSONB`).
    Blob(Vec<u8>),
}

impl ToSql for SqliteValue {
    fn to_sql(&self, a: Assign<'_>) -> rusqlite::Result<()> {
        match self {
            Self::Null => rusqlite::types::Null.to_sql(a),
            Self::Integer(i) => i.to_sql(a),
            Self::Real(r) => r.to_sql(a),
            Self::Text(s) => s.as_str().to_sql(a),
            Self::Blob(b) => b.as_slice().to_sql(a),
        }
    }
}

impl From<ValueRef<'_>> for SqliteValue {
    fn from(v: ValueRef<'_>) -> Self {
        match v {
            ValueRef::Null => Self::Null,
            ValueRef::Integer(i) => Self::Integer(i),
            ValueRef::Real(r) => Self::Real(r),
            ValueRef::Text(s) => Self::Text(String::from_utf8_lossy(s).into_owned()),
            ValueRef::Blob(b) => Self::Blob(b.to_vec()),
        }
    }
}

#[cfg(feature = "pyo3")]
impl SqliteValue {
    /// Convert this `SqliteValue` into a Python object.
    pub fn into_py(self, py: Python<'_>) -> Py<PyAny> {
        self.to_py(py)
    }

    fn to_py(&self, py: Python<'_>) -> Py<PyAny> {
        match self {
            Self::Null => py.None(),
            Self::Integer(i) => PyInt::new(py, *i).into_any().unbind(),
            Self::Real(r) => PyFloat::new(py, *r).into_any().unbind(),
            Self::Text(s) => PyString::new(py, s).into_any().unbind(),
            Self::Blob(b) => PyBytes::new(py, b).into_any().unbind(),
        }
    }

    fn wire_cell(&self, column: JsonColumn) -> WireCell<'_> {
        match self {
            Self::Null => WireCell::Null,
            Self::Integer(v) => WireCell::I64(*v),
            Self::Real(v) => WireCell::F64(*v),
            Self::Text(text) if column.contains_json(text) => WireCell::JsonText(text.as_bytes()),
            Self::Text(text) => WireCell::Str(text),
            Self::Blob(bytes) => WireCell::Bytes(bytes),
        }
    }

    fn json_number(&self) -> Result<Vec<u8>, String> {
        let mut data = Vec::with_capacity(24);
        write_json_cell(&mut data, self.wire_cell(JsonColumn::Declared))?;
        Ok(data)
    }

    fn to_py_with_raw_json(&self, py: Python<'_>, column: JsonColumn) -> PyResult<Py<PyAny>> {
        static MSGSPEC_RAW: PyOnceLock<Py<PyAny>> = PyOnceLock::new();
        let numeric;
        let bytes = match self {
            Self::Text(text) if column.contains_json(text) => {
                validate_json(text.as_bytes()).map_err(PyValueError::new_err)?;
                text.as_bytes()
            }
            Self::Integer(_) | Self::Real(_) if column == JsonColumn::Declared => {
                numeric = self.json_number().map_err(PyValueError::new_err)?;
                &numeric[..]
            }
            _ => return Ok(self.to_py(py)),
        };
        let raw = MSGSPEC_RAW.import(py, "msgspec", "Raw")?;
        Ok(raw.call1((PyBytes::new(py, bytes),))?.unbind())
    }

    /// Extract a `SqliteValue` from a Python object.
    pub fn from_py(obj: &Bound<'_, PyAny>) -> Result<Self, SqliteClientError> {
        if obj.is_none() {
            return Ok(Self::Null);
        }
        if let Ok(s) = obj.cast_exact::<PyString>() {
            return Ok(Self::Text(s.to_string()));
        }
        if let Ok(i) = obj.cast_exact::<PyInt>()
            && let Ok(val) = i.extract::<i64>()
        {
            return Ok(Self::Integer(val));
        }
        if let Ok(f) = obj.cast_exact::<PyFloat>() {
            return Ok(Self::Real(f.value()));
        }
        if let Ok(b) = obj.cast_exact::<PyBytes>() {
            return Ok(Self::Blob(b.as_bytes().to_vec()));
        }
        if let Ok(b) = obj.cast::<PyBool>() {
            return Ok(Self::Integer(if b.is_true() { 1 } else { 0 }));
        }
        if let Ok(i) = obj.extract::<i64>() {
            return Ok(Self::Integer(i));
        }
        if let Ok(f) = obj.cast::<PyFloat>() {
            return Ok(Self::Real(f.value()));
        }
        if let Ok(s) = obj.cast::<PyString>() {
            return Ok(Self::Text(s.to_string()));
        }
        if let Ok(b) = obj.cast::<PyBytes>() {
            return Ok(Self::Blob(b.as_bytes().to_vec()));
        }
        if let Ok(ba) = obj.cast::<PyByteArray>() {
            return Ok(Self::Blob(ba.to_vec()));
        }
        if obj.is_instance_of::<PyDict>() || obj.is_instance_of::<PyList>() {
            return encode_json_param(obj).map(Self::Text).map_err(|err| {
                SqliteClientError::InvalidInput(format!(
                    "failed to serialize JSON parameter: {err}"
                ))
            });
        }
        // If object has `isoformat()`, call it (datetime.datetime, datetime.date, datetime.time)
        if let Ok(iso_fn) = obj.getattr("isoformat")
            && let Ok(iso_res) = iso_fn.call0()
            && let Ok(s) = iso_res.extract::<String>()
        {
            return Ok(Self::Text(s));
        }
        let type_name = obj
            .get_type()
            .name()
            .map_or_else(|_| "unknown".to_string(), |n| n.to_string());
        if type_name == "TypedParameter"
            && let Ok(inner) = obj.getattr("value")
        {
            return Self::from_py(&inner);
        }
        if type_name == "Decimal" || type_name == "UUID" {
            return Ok(Self::Text(obj.to_string()));
        }
        Err(SqliteClientError::InvalidInput(format!(
            "unsupported Python parameter type `{type_name}` for SQLite binding"
        )))
    }
}

/// Parameter collection bound to a prepared SQLite statement.
#[derive(Clone, Debug, Default)]
pub enum BoundParams {
    /// No bound parameters.
    #[default]
    Empty,
    /// Positional parameters (`?` or `?NNN`).
    Positional(Vec<SqliteValue>),
    /// Named parameters (`:name`, `@name`, or `$name`).
    Named(HashMap<String, SqliteValue>),
}

impl BoundParams {
    /// Return whether this parameter collection is empty.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        match self {
            Self::Empty => true,
            Self::Positional(p) => p.is_empty(),
            Self::Named(m) => m.is_empty(),
        }
    }

    /// Extract `BoundParams` from an optional Python parameter collection.
    #[cfg(feature = "pyo3")]
    pub fn from_py(parameters: Option<&Bound<'_, PyAny>>) -> Result<Self, SqliteClientError> {
        let Some(param_obj) = parameters else {
            return Ok(Self::Empty);
        };
        if param_obj.is_none() {
            return Ok(Self::Empty);
        }

        if let Ok(tuple) = param_obj.cast_exact::<PyTuple>() {
            let len = tuple.len();
            if len == 0 {
                return Ok(Self::Empty);
            }
            let mut positional = Vec::with_capacity(len);
            for item in tuple.iter() {
                positional.push(SqliteValue::from_py(&item)?);
            }
            return Ok(Self::Positional(positional));
        }

        if let Ok(list) = param_obj.cast_exact::<PyList>() {
            let len = list.len();
            if len == 0 {
                return Ok(Self::Empty);
            }
            let mut positional = Vec::with_capacity(len);
            for item in list.iter() {
                positional.push(SqliteValue::from_py(&item)?);
            }
            return Ok(Self::Positional(positional));
        }

        if let Ok(dict) = param_obj.cast_exact::<PyDict>() {
            let len = dict.len();
            if len == 0 {
                return Ok(Self::Empty);
            }
            let named = RefCell::new(HashMap::with_capacity(len));
            let first_err = RefCell::new(None);
            if let Err(py_err) = dict.locked_for_each(|key_obj, val_obj| {
                let key: String = match key_obj.extract() {
                    Ok(key) => key,
                    Err(e) => {
                        *first_err.borrow_mut() = Some(SqliteClientError::InvalidInput(format!(
                            "parameter key must be str: {e}"
                        )));
                        return Err(e);
                    }
                };
                match SqliteValue::from_py(&val_obj) {
                    Ok(val) => {
                        named.borrow_mut().insert(key, val);
                        Ok(())
                    }
                    Err(err) => {
                        let msg = err.to_string();
                        *first_err.borrow_mut() = Some(err);
                        Err(PyValueError::new_err(msg))
                    }
                }
            }) {
                return Err(first_err.into_inner().unwrap_or_else(|| {
                    SqliteClientError::InvalidInput(format!("failed to iterate dict: {py_err}"))
                }));
            }
            return Ok(Self::Named(named.into_inner()));
        }

        // Check if Mapping / Dict
        if let Ok(mapping) = param_obj.clone().cast_into::<PyMapping>() {
            let keys = mapping.keys().map_err(|e| {
                SqliteClientError::InvalidInput(format!("failed to extract mapping keys: {e}"))
            })?;
            let mut named = HashMap::new();
            let len = keys.len();
            for i in 0..len {
                let key_obj = keys.get_item(i).map_err(|e| {
                    SqliteClientError::InvalidInput(format!("failed to get key {i}: {e}"))
                })?;
                let key: String = key_obj.extract().map_err(|e| {
                    SqliteClientError::InvalidInput(format!("parameter key must be str: {e}"))
                })?;
                let val_obj = mapping.get_item(&key).map_err(|e| {
                    SqliteClientError::InvalidInput(format!("failed to get value for {key}: {e}"))
                })?;
                let val = SqliteValue::from_py(&val_obj)?;
                named.insert(key, val);
            }
            return Ok(Self::Named(named));
        }

        // Check if Sequence
        if let Ok(seq) = param_obj.clone().cast_into::<PySequence>() {
            let len = seq.len().unwrap_or(0);
            let mut positional = Vec::with_capacity(len);
            for i in 0..len {
                let item = seq.get_item(i).map_err(|e| {
                    SqliteClientError::InvalidInput(format!("failed to get item {i}: {e}"))
                })?;
                positional.push(SqliteValue::from_py(&item)?);
            }
            return Ok(Self::Positional(positional));
        }

        Err(SqliteClientError::InvalidInput(
            "parameters must be a sequence or mapping".to_string(),
        ))
    }

    /// Bind this parameter collection to a prepared statement.
    pub fn bind_to_stmt(
        &self,
        stmt: &mut rusqlite::Statement<'_>,
    ) -> Result<(), SqliteClientError> {
        match self {
            Self::Empty => Ok(()),
            Self::Positional(vals) => {
                for (idx, val) in vals.iter().enumerate() {
                    let col_idx = idx + 1;
                    stmt.raw_bind_parameter(col_idx, val)
                        .map_err(SqliteClientError::from_rusqlite)?;
                }
                Ok(())
            }
            Self::Named(map) => {
                for (key, val) in map {
                    let find_idx =
                        |name: &str| -> Option<usize> { stmt.parameter_index(name).ok().flatten() };
                    let idx = find_idx(key)
                        .or_else(|| find_idx(&format!(":{key}")))
                        .or_else(|| find_idx(&format!("${key}")))
                        .or_else(|| find_idx(&format!("@{key}")));
                    match idx {
                        Some(i) => {
                            stmt.raw_bind_parameter(i, val)
                                .map_err(SqliteClientError::from_rusqlite)?;
                        }
                        None => {
                            return Err(SqliteClientError::programming(format!(
                                "unknown parameter name `{key}`"
                            )));
                        }
                    }
                }
                Ok(())
            }
        }
    }
}

/// Query result set returned from a worker thread.
#[derive(Clone, Debug, Default)]
pub struct QueryResult {
    /// Ordered column names.
    pub columns: Arc<[String]>,
    /// Rows aligned with `columns`.
    pub rows: Vec<Vec<SqliteValue>>,
}

/// Outcome of one statement reported by the engine.
#[derive(Clone, Debug, Default)]
pub struct StatementOutcome {
    /// Ordered column names, or `None` when the statement produces no result set.
    pub columns: Option<Arc<[String]>>,
    /// Rows aligned with `columns`; empty when the statement produces no result set.
    pub rows: Vec<Vec<SqliteValue>>,
    /// Changed-row count, `0` when nothing changed, or `-1` for a read-only statement.
    pub rowcount: i64,
    /// Rowid of the row inserted by this statement, when it is an insert that changed rows.
    pub lastrowid: Option<i64>,
}

/// A declared storage type takes priority over the column label. SQLite omits
/// declared types for computed expressions and returns aliases in place of SQL.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum JsonColumn {
    Plain,
    Declared,
    Expression,
}

impl JsonColumn {
    pub(crate) fn classify(name: &str, declared_type: Option<&str>) -> Self {
        if let Some(kind) = declared_type {
            return if kind
                .as_bytes()
                .windows(4)
                .any(|part| part.eq_ignore_ascii_case(b"json"))
            {
                Self::Declared
            } else {
                Self::Plain
            };
        }
        let name = name.trim_start();
        if name
            .as_bytes()
            .get(..5)
            .is_some_and(|prefix| prefix.eq_ignore_ascii_case(b"json_"))
            || name
                .split_once('(')
                .is_some_and(|(function, _)| function.trim_end().eq_ignore_ascii_case("json"))
        {
            return Self::Expression;
        }
        Self::Plain
    }

    #[cfg(feature = "pyo3")]
    fn contains_json(self, text: &str) -> bool {
        match self {
            Self::Plain => false,
            Self::Declared => true,
            Self::Expression => text.trim_ascii_start().starts_with(['{', '[']),
        }
    }
}

#[cfg(feature = "pyo3")]
pub(crate) struct SqliteRowsWireEncoder {
    pub outcome: StatementOutcome,
    pub json_columns: Vec<JsonColumn>,
}

#[cfg(feature = "pyo3")]
impl SqliteRowsWireEncoder {
    fn json_column(&self, col: usize) -> JsonColumn {
        self.json_columns
            .get(col)
            .copied()
            .unwrap_or(JsonColumn::Plain)
    }

    pub fn to_structs<'py>(
        &self,
        py: Python<'py>,
        schema: &Bound<'py, PyAny>,
        return_raw_on_mismatch: bool,
    ) -> PyResult<Bound<'py, PyAny>> {
        rows_to_structs_or_raw(
            py,
            self.column_names(),
            &self.outcome.rows,
            schema,
            return_raw_on_mismatch,
            |py, col, value| value.to_py_with_raw_json(py, self.json_column(col)),
        )
    }

    pub fn to_raw_rows<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyList>> {
        let mut rows = Vec::with_capacity(self.outcome.rows.len());
        let mut items = Vec::with_capacity(self.json_columns.len());
        for row in &self.outcome.rows {
            for (col, value) in row.iter().enumerate() {
                items.push(value.to_py_with_raw_json(py, self.json_column(col))?);
            }
            rows.push(PyTuple::new(py, items.drain(..))?);
        }
        PyList::new(py, rows)
    }

    pub fn into_raw_json_value(mut self) -> Result<Option<Vec<u8>>, String> {
        if self.column_names().len() != 1 || self.row_count() > 1 {
            return Err("Expected one column and at most one row for a JSON value".into());
        }
        let Some(mut row) = self.outcome.rows.pop() else {
            return Ok(None);
        };
        let bytes = match row.pop() {
            Some(SqliteValue::Null) => b"null".to_vec(),
            Some(SqliteValue::Text(text)) => {
                validate_json(text.as_bytes())?;
                text.into_bytes()
            }
            Some(value @ (SqliteValue::Integer(_) | SqliteValue::Real(_))) => {
                value.json_number()?
            }
            _ => return Err("Expected JSON text, a number or SQL NULL".into()),
        };
        Ok(Some(bytes))
    }
}

#[cfg(feature = "pyo3")]
impl SqliteRowsWireEncoder {
    fn encode_row_with<S: WireCellSink + ?Sized>(
        &self,
        row_idx: usize,
        sink: &mut S,
    ) -> Result<(), String> {
        for (col, value) in self.outcome.rows[row_idx].iter().enumerate() {
            sink.write_cell(col, value.wire_cell(self.json_column(col)))?;
        }
        Ok(())
    }
}

#[cfg(feature = "pyo3")]
impl RowWireEncoder for SqliteRowsWireEncoder {
    fn column_names(&self) -> &[String] {
        self.outcome.columns.as_deref().unwrap_or_default()
    }

    fn row_count(&self) -> usize {
        self.outcome.rows.len()
    }

    fn encode_row(&self, row_idx: usize, sink: &mut dyn WireCellSink) -> Result<(), String> {
        self.encode_row_with(row_idx, sink)
    }

    fn encode_row_into<S: WireCellSink>(&self, row_idx: usize, sink: &mut S) -> Result<(), String> {
        self.encode_row_with(row_idx, sink)
    }
}

#[cfg(feature = "pyo3")]
impl QueryResult {
    /// Convert this `QueryResult` into a Python `(columns, rows)` tuple.
    pub fn into_py(self, py: Python<'_>) -> PyResult<Py<PyAny>> {
        let names = PyList::new(
            py,
            self.columns.iter().map(|name| PyString::intern(py, name)),
        )?;
        let mut rows = Vec::with_capacity(self.rows.len());
        for row in self.rows {
            rows.push(PyTuple::new(
                py,
                row.into_iter().map(|value| value.into_py(py)),
            )?);
        }
        let rows = PyList::new(py, rows)?;
        Ok(PyTuple::new(py, [names, rows])?.unbind().into_any())
    }

    /// Convert this `QueryResult` into a Python list of dicts.
    pub fn to_py_dicts(self, py: Python<'_>) -> PyResult<Py<PyAny>> {
        let keys: Vec<_> = self
            .columns
            .iter()
            .map(|name| PyString::intern(py, name))
            .collect();
        let mut rows = Vec::with_capacity(self.rows.len());
        for row in self.rows {
            let dict = PyDict::new(py);
            for (key, value) in keys.iter().zip(row) {
                dict.set_item(key, value.into_py(py))?;
            }
            rows.push(dict);
        }
        Ok(PyList::new(py, rows)?.unbind().into_any())
    }
}

/// Pipeline result item representing either an affected row count or a query result set.
#[derive(Clone, Debug)]
pub enum PipelineResultItem {
    /// Row count modified by DDL or DML statement.
    RowCount(usize),
    /// Query result set returned by SELECT statement.
    Query(QueryResult),
}

#[cfg(feature = "pyo3")]
impl PipelineResultItem {
    /// Convert this pipeline item into a Python object.
    pub fn into_py(self, py: Python<'_>) -> PyResult<Py<PyAny>> {
        match self {
            Self::RowCount(n) => Ok(n.into_pyobject(py)?.into_any().unbind()),
            Self::Query(qr) => qr.to_py_dicts(py),
        }
    }
}
