use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use pyo3::prelude::*;
use pyo3::types::{PyDict, PyList, PyNone, PyString, PyTuple};
use vertebra_db::py_async::{TaskAwaitable, spawn_rust_db_task_with_attr};
use vertebra_db::py_cursor::{build_description_7tuple, rows_to_tuples};

use super::binds::{OracleOutBindVar, OutBindVars, has_out_binds, prepare_bind_args_and_out_binds};
use super::{CursorState, cursor_interface_err, cursor_not_found_err};
use crate::client::{
    BindArgs, ORACLE_COMPLETION_DRAINER_ATTR, OracleWorkerHandle, OutBindSpec, OutBindsPayload,
    StatementFacts, StatementKind, WorkerCommand, WorkerReply, statement_facts,
};
use crate::types::{OracleCellValue, OracleColumn, OracleValueOptions, coerce_cell_to_py};

/// Build the PEP 249 7-item column description tuple for an Oracle result set.
///
/// Each item has the shape `(name, type_name, None, None, None, None, None)`, where
/// `name` is lower-cased when `lowercase` is true and `type_name` is the canonical
/// Oracle type name as a Python `str`.
pub(crate) fn describe_columns(
    py: Python<'_>,
    columns: &[OracleColumn],
    lowercase: bool,
) -> PyResult<Py<PyTuple>> {
    let mut cols = Vec::with_capacity(columns.len());
    for col in columns {
        let col_name = if lowercase {
            col.name.to_ascii_lowercase()
        } else {
            col.name.clone()
        };
        let type_code = col
            .type_name
            .as_str()
            .into_pyobject(py)?
            .into_any()
            .unbind();
        cols.push((col_name, Some(type_code), None));
    }
    build_description_7tuple(py, cols)
}

/// Pack already-converted Python cells for a single row into a `Py<PyTuple>`.
pub(crate) fn cells_to_tuple(py: Python<'_>, cells: Vec<Py<PyAny>>) -> PyResult<Py<PyTuple>> {
    let bound_cells: Vec<Bound<'_, PyAny>> = cells.into_iter().map(|c| c.into_bound(py)).collect();
    Ok(PyTuple::new(py, bound_cells)?.unbind())
}

type OutBindRowEntry = (String, String, Py<PyAny>);

fn describe_out_bind_columns(
    py: Python<'_>,
    entries: &[OutBindRowEntry],
    lowercase: bool,
) -> PyResult<Py<PyTuple>> {
    let none = PyNone::get(py);
    let mut cols = Vec::with_capacity(entries.len());
    for (name, type_name, _) in entries {
        let col_name = if lowercase {
            name.to_ascii_lowercase()
        } else {
            name.clone()
        };
        let item = PyTuple::new(
            py,
            [
                col_name.into_pyobject(py)?.into_any(),
                type_name.as_str().into_pyobject(py)?.into_any(),
                none.as_any().clone(),
                none.as_any().clone(),
                none.as_any().clone(),
                none.as_any().clone(),
                none.as_any().clone(),
            ],
        )?;
        cols.push(item.into_any());
    }
    Ok(PyTuple::new(py, cols)?.unbind())
}

fn apply_var_out_value(
    py: Python<'_>,
    var_obj: &Py<PyAny>,
    coerced: Py<PyAny>,
) -> PyResult<Py<PyAny>> {
    let bound = var_obj.bind(py);
    if bound.is_instance_of::<OracleOutBindVar>() {
        bound.call_method1("setvalue", (0_usize, coerced.bind(py)))?;
        return Ok(bound.call_method1("getvalue", (0_usize,))?.unbind());
    }
    let final_val = if !coerced.is_none(py)
        && let Ok(conv) = bound.getattr("outconverter")
        && conv.is_callable()
    {
        conv.call1((coerced.bind(py),))?.unbind()
    } else {
        coerced
    };
    bound.call_method1("setvalue", (0_usize, final_val.bind(py)))?;
    Ok(final_val)
}

fn process_out_binds(
    py: Python<'_>,
    payload: OutBindsPayload,
    out_spec: &OutBindSpec,
    out_vars: &OutBindVars,
    options: OracleValueOptions,
) -> PyResult<(Option<Py<PyAny>>, Vec<OutBindRowEntry>)> {
    match payload {
        OutBindsPayload::None => Ok((None, Vec::new())),
        OutBindsPayload::Named(pairs) => {
            let spec_hints: HashMap<String, &str> = match out_spec {
                OutBindSpec::Named(spec_pairs) => spec_pairs
                    .iter()
                    .map(|(k, v)| {
                        (
                            k.strip_prefix(':').unwrap_or(k).to_ascii_lowercase(),
                            v.as_str(),
                        )
                    })
                    .collect(),
                _ => HashMap::new(),
            };
            let filter_to_declared = !spec_hints.is_empty();
            let mut reply_entries: Vec<(String, Option<OracleCellValue>)> = pairs
                .into_iter()
                .map(|(k, v)| (k.strip_prefix(':').unwrap_or(&k).to_owned(), Some(v)))
                .collect();
            let mut lower_index: HashMap<String, usize> =
                HashMap::with_capacity(reply_entries.len());
            for (idx, (name, _)) in reply_entries.iter().enumerate() {
                lower_index.entry(name.to_ascii_lowercase()).or_insert(idx);
            }

            let dict = PyDict::new(py);
            let mut row_entries: Vec<(String, String, Py<PyAny>)> = Vec::new();
            let mut handled_lower: HashSet<String> = HashSet::new();

            if let OutBindVars::Named(vars) = out_vars {
                for (clean_k, var_obj, hint) in vars {
                    let lower_k = clean_k.to_ascii_lowercase();
                    let cell = lower_index
                        .get(&lower_k)
                        .and_then(|&idx| reply_entries[idx].1.take())
                        .unwrap_or(OracleCellValue::Null);
                    let coerced = coerce_cell_to_py(py, cell, Some(hint.as_str()), options)?;
                    let delivered = apply_var_out_value(py, var_obj, coerced)?;
                    dict.set_item(clean_k, delivered.bind(py))?;
                    row_entries.push((clean_k.clone(), hint.clone(), delivered));
                    handled_lower.insert(lower_k);
                }
            }

            for (norm_k, maybe_cell) in reply_entries {
                let lower_k = norm_k.to_ascii_lowercase();
                if handled_lower.contains(&lower_k) {
                    continue;
                }
                if filter_to_declared && !spec_hints.contains_key(&lower_k) {
                    continue;
                }
                let cell = maybe_cell.unwrap_or(OracleCellValue::Null);
                let hint = spec_hints.get(&lower_k).copied();
                let coerced = coerce_cell_to_py(py, cell, hint, options)?;
                dict.set_item(&norm_k, coerced.bind(py))?;
                row_entries.push((norm_k, hint.unwrap_or("VARCHAR2").to_owned(), coerced));
                handled_lower.insert(lower_k);
            }

            Ok((Some(dict.into_any().unbind()), row_entries))
        }
        OutBindsPayload::Positional(vals) => {
            let spec_hints: &[String] = match out_spec {
                OutBindSpec::Positional(hints) => hints.as_slice(),
                _ => &[],
            };
            let vars_slice: &[(Py<PyAny>, String)] = match out_vars {
                OutBindVars::Positional(vars) => vars.as_slice(),
                _ => &[],
            };
            let mut coerced_vals = Vec::with_capacity(vals.len());
            let mut row_entries = Vec::with_capacity(vals.len());
            for (idx, cell) in vals.into_iter().enumerate() {
                let hint = vars_slice
                    .get(idx)
                    .map(|(_, h)| h.as_str())
                    .or_else(|| spec_hints.get(idx).map(String::as_str));
                let coerced = coerce_cell_to_py(py, cell, hint, options)?;
                let delivered = if let Some((var_obj, _)) = vars_slice.get(idx) {
                    apply_var_out_value(py, var_obj, coerced)?
                } else {
                    coerced
                };
                row_entries.push((
                    format!("out_{}", idx + 1),
                    hint.unwrap_or("VARCHAR2").to_owned(),
                    delivered.clone_ref(py),
                ));
                coerced_vals.push(delivered);
            }
            let tup = cells_to_tuple(py, coerced_vals)?;
            Ok((Some(tup.into_any()), row_entries))
        }
    }
}

/// A statement prepared for worker dispatch together with its reply-coercion context.
pub(crate) struct PreparedExecute {
    pub(crate) cmd: WorkerCommand,
    pub(crate) facts: StatementFacts,
    pub(crate) out_spec: OutBindSpec,
    pub(crate) out_vars: OutBindVars,
    pub(crate) options: OracleValueOptions,
    pub(crate) lowercase: bool,
}

/// Prepare bind arguments, out-binds, statement facts, and the worker command for a statement.
pub(crate) fn prepare_execute(
    py: Python<'_>,
    sql: &str,
    params: Option<&Bound<'_, PyAny>>,
    out_binds: Option<&Bound<'_, PyAny>>,
    options: OracleValueOptions,
    lowercase: bool,
) -> PyResult<PreparedExecute> {
    prepare_execute_with_suspend(py, sql, params, out_binds, options, lowercase, false)
}

/// Prepare a statement for worker dispatch with optional `suspend_on_success` sessionless suspension.
pub(crate) fn prepare_execute_with_suspend(
    py: Python<'_>,
    sql: &str,
    params: Option<&Bound<'_, PyAny>>,
    out_binds: Option<&Bound<'_, PyAny>>,
    options: OracleValueOptions,
    lowercase: bool,
    suspend_on_success: bool,
) -> PyResult<PreparedExecute> {
    let facts = statement_facts(sql);
    if suspend_on_success && (facts.kind == StatementKind::Query || sql.trim().is_empty()) {
        return Err(cursor_interface_err(
            py,
            "suspend_on_success=True is not supported on SELECT or query statements",
        ));
    }
    let (bind_args, out_spec, out_vars) =
        prepare_bind_args_and_out_binds(py, params, out_binds, options, false)?;
    let cmd = build_execute_command_with_suspend(
        sql.to_owned(),
        bind_args,
        out_spec.clone(),
        facts,
        options,
        lowercase,
        suspend_on_success,
    );
    if suspend_on_success && !matches!(cmd, WorkerCommand::Execute { .. }) {
        return Err(cursor_interface_err(
            py,
            "suspend_on_success=True requires a DML or PL/SQL statement",
        ));
    }
    Ok(PreparedExecute {
        cmd,
        facts,
        out_spec,
        out_vars,
        options,
        lowercase,
    })
}

/// Coerced Python values built from a single worker reply.
pub(crate) struct BuiltReply {
    pub(crate) description: Option<Py<PyTuple>>,
    pub(crate) rows: Vec<Py<PyTuple>>,
    pub(crate) rowcount: i64,
    pub(crate) lastrowid: Option<Py<PyAny>>,
    pub(crate) out_binds: Option<Py<PyAny>>,
    pub(crate) touches_session_context: bool,
}

/// Coerce a worker reply into Python objects and populate any out-bind variables in place.
pub(crate) fn build_reply(
    py: Python<'_>,
    reply: WorkerReply,
    facts: StatementFacts,
    options: OracleValueOptions,
    lowercase: bool,
    out_spec: &OutBindSpec,
    out_vars: &OutBindVars,
) -> PyResult<BuiltReply> {
    match reply {
        WorkerReply::QueryOutcome(outcome) => {
            let (coerced_out_binds, out_row_entries) =
                process_out_binds(py, outcome.out_binds, out_spec, out_vars, options)?;
            let rowcount = i64::try_from(outcome.rowcount).unwrap_or(i64::MAX);
            let lastrowid = outcome
                .lastrowid
                .map(|s| PyString::new(py, &s).into_any().unbind());
            let (description, rows) = if !outcome.rows.is_empty() {
                let desc = describe_columns(py, &outcome.columns, lowercase)?;
                let col_types: Vec<&str> = outcome
                    .columns
                    .iter()
                    .map(|c| c.type_name.as_str())
                    .collect();
                let py_rows = rows_to_tuples(
                    py,
                    outcome
                        .rows
                        .into_iter()
                        .map(|row| row.into_iter().enumerate()),
                    |py, (idx, cell)| {
                        coerce_cell_to_py(py, cell, col_types.get(idx).copied(), options)
                    },
                )?;
                (Some(desc), py_rows)
            } else if !out_row_entries.is_empty() {
                let desc = if !outcome.columns.is_empty() {
                    describe_columns(py, &outcome.columns, lowercase)?
                } else {
                    describe_out_bind_columns(py, &out_row_entries, lowercase)?
                };
                let single_row =
                    cells_to_tuple(py, out_row_entries.into_iter().map(|(_, _, v)| v).collect())?;
                (Some(desc), vec![single_row])
            } else if facts.kind == StatementKind::Query || !outcome.columns.is_empty() {
                let desc = describe_columns(py, &outcome.columns, lowercase)?;
                (Some(desc), Vec::new())
            } else {
                (None, Vec::new())
            };
            Ok(BuiltReply {
                description,
                rows,
                rowcount,
                lastrowid,
                out_binds: coerced_out_binds,
                touches_session_context: facts.touches_session_context,
            })
        }
        WorkerReply::RowCount(n) => {
            let rowcount = i64::try_from(n).unwrap_or(i64::MAX);
            Ok(BuiltReply {
                description: None,
                rows: Vec::new(),
                rowcount,
                lastrowid: None,
                out_binds: None,
                touches_session_context: facts.touches_session_context,
            })
        }
        _ => Ok(BuiltReply {
            description: None,
            rows: Vec::new(),
            rowcount: 0,
            lastrowid: None,
            out_binds: None,
            touches_session_context: facts.touches_session_context,
        }),
    }
}

#[cfg(test)]
fn column_names_from_description<'py>(
    py: Python<'py>,
    description: &Py<PyTuple>,
) -> PyResult<Vec<Bound<'py, PyAny>>> {
    let desc = description.bind(py);
    let mut names = Vec::with_capacity(desc.len());
    for entry in desc.iter() {
        names.push(entry.get_item(0)?);
    }
    Ok(names)
}

/// Shape a built reply into `(list_of_row_tuples, tuple_of_column_names)`.
#[cfg(test)]
pub(crate) fn reply_rows_and_names(py: Python<'_>, built: BuiltReply) -> PyResult<Py<PyAny>> {
    let Some(desc) = built.description else {
        return Ok((PyList::empty(py), PyTuple::empty(py))
            .into_pyobject(py)?
            .into_any()
            .unbind());
    };
    let names = PyTuple::new(py, column_names_from_description(py, &desc)?)?;
    let rows = PyList::new(py, built.rows)?;
    Ok((rows, names).into_pyobject(py)?.into_any().unbind())
}

/// Shape a built reply into a list of column-keyed row dictionaries (last column wins on duplicates).
#[cfg(test)]
pub(crate) fn reply_dicts(py: Python<'_>, built: BuiltReply) -> PyResult<Py<PyAny>> {
    let Some(desc) = built.description else {
        return Ok(PyList::empty(py).into_any().unbind());
    };
    if built.rows.is_empty() {
        return Ok(PyList::empty(py).into_any().unbind());
    }
    let names = column_names_from_description(py, &desc)?;
    let mut dicts = Vec::with_capacity(built.rows.len());
    for row in built.rows {
        let row_bound = row.bind(py);
        let dict = PyDict::new(py);
        for (col_name, cell) in names.iter().zip(row_bound.iter()) {
            dict.set_item(col_name, cell)?;
        }
        dicts.push(dict);
    }
    Ok(PyList::new(py, dicts)?.into_any().unbind())
}

/// Shape a built reply into the first cell of the first row, or raise `NotFoundError` when empty.
#[cfg(test)]
pub(crate) fn reply_first_value(py: Python<'_>, built: BuiltReply) -> PyResult<Py<PyAny>> {
    let Some(first_row) = built.rows.into_iter().next() else {
        return Err(cursor_not_found_err(py, "Query returned no rows"));
    };
    let bound_row = first_row.bind(py);
    if bound_row.is_empty() {
        return Ok(py.None());
    }
    Ok(bound_row.get_item(0)?.unbind())
}

/// Shape a built reply into `(rowcount, lastrowid, out_binds, touches_session_context)`.
#[cfg(test)]
pub(crate) fn reply_dml(py: Python<'_>, built: BuiltReply) -> PyResult<Py<PyAny>> {
    let rowcount = built.rowcount.max(0);
    let lastrowid = built.lastrowid.unwrap_or_else(|| py.None());
    let out_binds = built.out_binds.unwrap_or_else(|| py.None());
    Ok((
        rowcount,
        lastrowid,
        out_binds,
        built.touches_session_context,
    )
        .into_pyobject(py)?
        .into_any()
        .unbind())
}

/// Target Python shape for a single-call Oracle reply, decoded in one pass without intermediate tuples.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum ReplyShape {
    RowsAndNames { list_names: bool },
    Dicts,
    FirstValue,
    Dml,
}

fn column_name_strings<'py>(
    py: Python<'py>,
    columns: &[OracleColumn],
    lowercase: bool,
) -> Vec<Bound<'py, PyString>> {
    columns
        .iter()
        .map(|col| {
            if lowercase {
                PyString::new(py, &col.name.to_ascii_lowercase())
            } else {
                PyString::new(py, &col.name)
            }
        })
        .collect()
}

fn out_bind_name_strings<'py>(
    py: Python<'py>,
    entries: &[OutBindRowEntry],
    lowercase: bool,
) -> Vec<Bound<'py, PyString>> {
    entries
        .iter()
        .map(|(name, _, _)| {
            if lowercase {
                PyString::new(py, &name.to_ascii_lowercase())
            } else {
                PyString::new(py, name)
            }
        })
        .collect()
}

/// Coerce and shape a single-call worker reply directly into `shape` in a single pass.
pub(crate) fn shape_reply(
    py: Python<'_>,
    reply: WorkerReply,
    facts: StatementFacts,
    options: OracleValueOptions,
    lowercase: bool,
    out_spec: &OutBindSpec,
    out_vars: &OutBindVars,
    shape: ReplyShape,
) -> PyResult<Py<PyAny>> {
    match reply {
        WorkerReply::QueryOutcome(outcome) => {
            let (coerced_out_binds, out_row_entries) =
                process_out_binds(py, outcome.out_binds, out_spec, out_vars, options)?;
            let rowcount = i64::try_from(outcome.rowcount).unwrap_or(i64::MAX);
            match shape {
                ReplyShape::Dml => {
                    let lastrowid = outcome
                        .lastrowid
                        .map_or_else(|| py.None(), |s| PyString::new(py, &s).into_any().unbind());
                    let out_binds = coerced_out_binds.unwrap_or_else(|| py.None());
                    Ok((
                        rowcount.max(0),
                        lastrowid,
                        out_binds,
                        facts.touches_session_context,
                    )
                        .into_pyobject(py)?
                        .into_any()
                        .unbind())
                }
                ReplyShape::FirstValue => {
                    if let Some(first_row) = outcome.rows.into_iter().next() {
                        let Some(first_cell) = first_row.into_iter().next() else {
                            return Ok(py.None());
                        };
                        let col_type = outcome.columns.first().map(|c| c.type_name.as_str());
                        coerce_cell_to_py(py, first_cell, col_type, options)
                    } else if let Some((_, _, val)) = out_row_entries.into_iter().next() {
                        Ok(val)
                    } else {
                        Err(cursor_not_found_err(py, "Query returned no rows"))
                    }
                }
                ReplyShape::Dicts => {
                    if !outcome.rows.is_empty() {
                        let col_keys = column_name_strings(py, &outcome.columns, lowercase);
                        let col_types: Vec<&str> = outcome
                            .columns
                            .iter()
                            .map(|c| c.type_name.as_str())
                            .collect();
                        let mut dicts = Vec::with_capacity(outcome.rows.len());
                        for row in outcome.rows {
                            let dict = PyDict::new(py);
                            for (idx, (key, cell)) in col_keys.iter().zip(row).enumerate() {
                                let coerced = coerce_cell_to_py(
                                    py,
                                    cell,
                                    col_types.get(idx).copied(),
                                    options,
                                )?;
                                dict.set_item(key, coerced)?;
                            }
                            dicts.push(dict);
                        }
                        Ok(PyList::new(py, dicts)?.into_any().unbind())
                    } else if !out_row_entries.is_empty() {
                        let col_keys = if !outcome.columns.is_empty() {
                            column_name_strings(py, &outcome.columns, lowercase)
                        } else {
                            out_bind_name_strings(py, &out_row_entries, lowercase)
                        };
                        let dict = PyDict::new(py);
                        for (key, (_, _, val)) in col_keys.iter().zip(out_row_entries) {
                            dict.set_item(key, val)?;
                        }
                        Ok(PyList::new(py, [dict])?.into_any().unbind())
                    } else {
                        Ok(PyList::empty(py).into_any().unbind())
                    }
                }
                ReplyShape::RowsAndNames { list_names } => {
                    let pack_names = |keys: Vec<Bound<'_, PyString>>| -> PyResult<Py<PyAny>> {
                        if list_names {
                            Ok(PyList::new(py, keys)?.into_any().unbind())
                        } else {
                            Ok(PyTuple::new(py, keys)?.into_any().unbind())
                        }
                    };
                    if !outcome.rows.is_empty() {
                        let names =
                            pack_names(column_name_strings(py, &outcome.columns, lowercase))?;
                        let col_types: Vec<&str> = outcome
                            .columns
                            .iter()
                            .map(|c| c.type_name.as_str())
                            .collect();
                        let py_rows = rows_to_tuples(
                            py,
                            outcome
                                .rows
                                .into_iter()
                                .map(|row| row.into_iter().enumerate()),
                            |py, (idx, cell)| {
                                coerce_cell_to_py(py, cell, col_types.get(idx).copied(), options)
                            },
                        )?;
                        let rows = PyList::new(py, py_rows)?;
                        Ok((rows, names).into_pyobject(py)?.into_any().unbind())
                    } else if !out_row_entries.is_empty() {
                        let col_keys = if !outcome.columns.is_empty() {
                            column_name_strings(py, &outcome.columns, lowercase)
                        } else {
                            out_bind_name_strings(py, &out_row_entries, lowercase)
                        };
                        let names = pack_names(col_keys)?;
                        let single_row = cells_to_tuple(
                            py,
                            out_row_entries.into_iter().map(|(_, _, v)| v).collect(),
                        )?;
                        let rows = PyList::new(py, [single_row])?;
                        Ok((rows, names).into_pyobject(py)?.into_any().unbind())
                    } else if facts.kind == StatementKind::Query || !outcome.columns.is_empty() {
                        let names =
                            pack_names(column_name_strings(py, &outcome.columns, lowercase))?;
                        Ok((PyList::empty(py), names)
                            .into_pyobject(py)?
                            .into_any()
                            .unbind())
                    } else {
                        let empty_names = pack_names(Vec::new())?;
                        Ok((PyList::empty(py), empty_names)
                            .into_pyobject(py)?
                            .into_any()
                            .unbind())
                    }
                }
            }
        }
        WorkerReply::RowCount(n) => shape_empty_reply(
            py,
            shape,
            i64::try_from(n).unwrap_or(i64::MAX),
            facts.touches_session_context,
        ),
        _ => shape_empty_reply(py, shape, 0, facts.touches_session_context),
    }
}

fn shape_empty_reply(
    py: Python<'_>,
    shape: ReplyShape,
    rowcount: i64,
    touches_session_context: bool,
) -> PyResult<Py<PyAny>> {
    match shape {
        ReplyShape::Dml => Ok((
            rowcount.max(0),
            py.None(),
            py.None(),
            touches_session_context,
        )
            .into_pyobject(py)?
            .into_any()
            .unbind()),
        ReplyShape::FirstValue => Err(cursor_not_found_err(py, "Query returned no rows")),
        ReplyShape::Dicts => Ok(PyList::empty(py).into_any().unbind()),
        ReplyShape::RowsAndNames { list_names } => {
            let empty_names: Py<PyAny> = if list_names {
                PyList::empty(py).into_any().unbind()
            } else {
                PyTuple::empty(py).into_any().unbind()
            };
            Ok((PyList::empty(py), empty_names)
                .into_pyobject(py)?
                .into_any()
                .unbind())
        }
    }
}

/// Dispatch a prepared statement synchronously without creating a cursor, then shape the reply.
pub(crate) fn run_single_call_sync(
    py: Python<'_>,
    worker: &Arc<OracleWorkerHandle>,
    prepared: PreparedExecute,
    shape: ReplyShape,
) -> PyResult<Py<PyAny>> {
    let PreparedExecute {
        cmd,
        facts,
        out_spec,
        out_vars,
        options,
        lowercase,
    } = prepared;
    let reply = py
        .detach(|| worker.dispatch_sync(cmd))
        .map_err(|e| e.to_py_err(py))?;
    shape_reply(
        py, reply, facts, options, lowercase, &out_spec, &out_vars, shape,
    )
}

/// Dispatch a prepared statement asynchronously without creating a cursor, then shape the reply.
pub(crate) fn spawn_single_call(
    py: Python<'_>,
    worker: Arc<OracleWorkerHandle>,
    prepared: PreparedExecute,
    shape: ReplyShape,
) -> PyResult<TaskAwaitable> {
    let PreparedExecute {
        cmd,
        facts,
        out_spec,
        out_vars,
        options,
        lowercase,
    } = prepared;
    spawn_rust_db_task_with_attr(
        py,
        async move { worker.dispatch_async_raw(cmd).await },
        move |py, reply| {
            shape_reply(
                py, reply, facts, options, lowercase, &out_spec, &out_vars, shape,
            )
        },
        |py, err| err.to_py_err(py),
        ORACLE_COMPLETION_DRAINER_ATTR,
    )
}

pub(super) fn store_built_reply(state: &mut CursorState, built: BuiltReply) {
    state.store(
        built.description,
        built.rows,
        built.rowcount,
        built.lastrowid,
    );
    state.out_binds = built.out_binds;
    state.touches_session_context = built.touches_session_context;
}

#[cfg(test)]
pub(super) fn store_reply(
    py: Python<'_>,
    state: &mut CursorState,
    reply: WorkerReply,
    facts: StatementFacts,
    options: OracleValueOptions,
    lowercase: bool,
    out_spec: &OutBindSpec,
    out_vars: &OutBindVars,
) -> PyResult<()> {
    let built = build_reply(py, reply, facts, options, lowercase, out_spec, out_vars)?;
    store_built_reply(state, built);
    Ok(())
}

#[cfg(test)]
pub(super) fn build_execute_command(
    sql: String,
    params: BindArgs,
    out_binds: OutBindSpec,
    facts: StatementFacts,
    options: OracleValueOptions,
    lowercase: bool,
) -> WorkerCommand {
    build_execute_command_with_suspend(sql, params, out_binds, facts, options, lowercase, false)
}

pub(super) fn build_execute_command_with_suspend(
    sql: String,
    params: BindArgs,
    out_binds: OutBindSpec,
    facts: StatementFacts,
    options: OracleValueOptions,
    lowercase: bool,
    suspend_on_success: bool,
) -> WorkerCommand {
    if has_out_binds(&out_binds) {
        return WorkerCommand::Execute {
            sql,
            params,
            out_binds,
            fetch_decimals: options.fetch_decimals,
            lowercase_column_names: lowercase,
            suspend_on_success,
        };
    }
    match facts.kind {
        StatementKind::Query => WorkerCommand::Query {
            sql,
            params,
            out_binds: OutBindSpec::None,
            fetch_decimals: options.fetch_decimals,
            lowercase_column_names: lowercase,
            max_rows: None,
        },
        StatementKind::DmlOrPlsql => WorkerCommand::Execute {
            sql,
            params,
            out_binds: OutBindSpec::None,
            fetch_decimals: options.fetch_decimals,
            lowercase_column_names: lowercase,
            suspend_on_success,
        },
    }
}

/// Reply-coercion context paired with a [`WorkerCommand`] from [`PreparedExecute`].
pub(super) struct ReplyContext {
    facts: StatementFacts,
    out_spec: OutBindSpec,
    out_vars: OutBindVars,
    options: OracleValueOptions,
    lowercase: bool,
}

impl ReplyContext {
    pub(super) fn build(&self, py: Python<'_>, reply: WorkerReply) -> PyResult<BuiltReply> {
        build_reply(
            py,
            reply,
            self.facts,
            self.options,
            self.lowercase,
            &self.out_spec,
            &self.out_vars,
        )
    }
}

impl PreparedExecute {
    pub(super) fn into_parts(self) -> (WorkerCommand, ReplyContext) {
        (
            self.cmd,
            ReplyContext {
                facts: self.facts,
                out_spec: self.out_spec,
                out_vars: self.out_vars,
                options: self.options,
                lowercase: self.lowercase,
            },
        )
    }
}

pub(super) fn store_rowcount_reply(
    state: &mut CursorState,
    reply: WorkerReply,
    facts: StatementFacts,
) {
    if state.closed {
        state.clear_result();
    } else {
        let rowcount = match reply {
            WorkerReply::RowCount(n) => i64::try_from(n).unwrap_or(i64::MAX),
            _ => 0,
        };
        state.store(None, Vec::new(), rowcount, None);
        state.touches_session_context = facts.touches_session_context;
    }
}
