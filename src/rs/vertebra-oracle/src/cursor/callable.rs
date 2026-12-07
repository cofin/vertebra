use std::collections::HashMap;

use pyo3::exceptions::PyTypeError;
use pyo3::prelude::*;
use pyo3::types::{PyByteArray, PyBytes, PyDict, PyList, PyString, PyType};
use vertebra_db::py_errors::cursor_programming_err;

use super::binds::{
    OracleOutBindVar, OutBindVars, coerce_single_bind, extract_out_bind_initial_value,
    is_out_bind_var, out_bind_type_hint, remap_bind_py_err,
};
use super::cursor_interface_err;
use super::reply::PreparedExecute;
use crate::client::{BindArgs, OutBindSpec, WorkerCommand, statement_facts};
use crate::errors::OracleError;
use crate::types::{OracleCellValue, OracleValueOptions, normalize_named_bind_map};

/// Type names `callfunc` accepts as `return_type`, compared upper-cased without the `DB_TYPE_` prefix.
const CALLFUNC_RETURN_TYPE_NAMES: &[&str] = &[
    "BFILE",
    "BINARY",
    "BINARY_DOUBLE",
    "BINARY_FLOAT",
    "BINARY_INTEGER",
    "BLOB",
    "BOOL",
    "BOOLEAN",
    "BYTEARRAY",
    "BYTES",
    "CHAR",
    "CLOB",
    "CURSOR",
    "DATE",
    "DATETIME",
    "DECIMAL",
    "FLOAT",
    "INT",
    "INTEGER",
    "INTERVAL_DS",
    "INTERVAL_YM",
    "JSON",
    "LONG",
    "LONG_NVARCHAR",
    "LONG_RAW",
    "NCHAR",
    "NCLOB",
    "NUMBER",
    "NVARCHAR",
    "NVARCHAR2",
    "OBJECT",
    "RAW",
    "ROWID",
    "STR",
    "STRING",
    "TIMESTAMP",
    "TIMESTAMP_LTZ",
    "TIMESTAMP_TZ",
    "UROWID",
    "VARCHAR",
    "VARCHAR2",
    "VECTOR",
    "XMLTYPE",
];

/// Check a `callfunc` `return_type` that is not already an out-bind variable.
///
/// Runs while the call is prepared, so an unusable value is reported before any statement is
/// dispatched to the connection. A value that names no type raises `TypeError`; a name outside
/// `CALLFUNC_RETURN_TYPE_NAMES` raises `ProgrammingError`.
fn validate_callfunc_return_type(py: Python<'_>, return_type: &Bound<'_, PyAny>) -> PyResult<()> {
    let raw_name = if let Ok(text) = return_type.cast::<PyString>() {
        text.to_str()?.to_owned()
    } else if return_type.is_instance_of::<PyType>() {
        return_type.getattr("__name__")?.str()?.to_str()?.to_owned()
    } else if let Some(named) = ["_name", "name"].into_iter().find_map(|attr| {
        return_type
            .getattr(attr)
            .ok()
            .and_then(|value| value.cast_into::<PyString>().ok())
    }) {
        named.to_str()?.to_owned()
    } else {
        return Err(PyTypeError::new_err(
            "callfunc return_type must be a type name, a Python type, a DB type constant, or an out-bind variable",
        ));
    };
    let upper = raw_name.trim().to_ascii_uppercase();
    let normalized = upper.strip_prefix("DB_TYPE_").unwrap_or(&upper);
    if CALLFUNC_RETURN_TYPE_NAMES.contains(&normalized) {
        return Ok(());
    }
    Err(cursor_programming_err(
        py,
        &format!("Unsupported callfunc return_type '{}'", raw_name.trim()),
    ))
}

/// Validate an Oracle procedure, function, or parameter identifier (unquoted or double-quoted).
pub(crate) fn validate_oracle_callable_name(
    raw: &str,
    allow_dots: bool,
) -> Result<String, OracleError> {
    let trimmed = raw.trim();
    if trimmed.is_empty() || trimmed.contains(['\0', '\r', '\n']) {
        return Err(OracleError::InvalidIdentifier(format!(
            "Invalid Oracle identifier `{raw}`"
        )));
    }
    let bytes = trimmed.as_bytes();
    let mut idx = 0usize;
    let mut segments = 0usize;
    let max_segments = if allow_dots { 3 } else { 1 };

    while idx < bytes.len() {
        segments += 1;
        if segments > max_segments {
            return Err(OracleError::InvalidIdentifier(format!(
                "Invalid Oracle identifier `{raw}`: too many dot-separated segments"
            )));
        }
        if bytes[idx] == b'"' {
            idx += 1;
            let start = idx;
            while idx < bytes.len() && bytes[idx] != b'"' {
                idx += 1;
            }
            if idx >= bytes.len() || idx == start || idx - start > 128 {
                return Err(OracleError::InvalidIdentifier(format!(
                    "Invalid quoted Oracle identifier `{raw}`"
                )));
            }
            idx += 1;
        } else {
            let start = idx;
            if !matches!(bytes[idx], b'A'..=b'Z' | b'a'..=b'z' | b'_') {
                return Err(OracleError::InvalidIdentifier(format!(
                    "Invalid Oracle identifier `{raw}`"
                )));
            }
            idx += 1;
            while idx < bytes.len()
                && matches!(
                    bytes[idx],
                    b'A'..=b'Z' | b'a'..=b'z' | b'0'..=b'9' | b'_' | b'$' | b'#'
                )
            {
                idx += 1;
            }
            if idx - start > 128 {
                return Err(OracleError::InvalidIdentifier(format!(
                    "Oracle identifier `{raw}` exceeds 128 bytes"
                )));
            }
        }
        if idx < bytes.len() {
            if !allow_dots || bytes[idx] != b'.' {
                return Err(OracleError::InvalidIdentifier(format!(
                    "Invalid Oracle identifier `{raw}`"
                )));
            }
            idx += 1;
            if idx >= bytes.len() {
                return Err(OracleError::InvalidIdentifier(format!(
                    "Invalid Oracle identifier `{raw}`: trailing dot"
                )));
            }
        }
    }

    Ok(trimmed.to_owned())
}

pub(crate) enum CallprocPositionalSlot {
    Value(Py<PyAny>),
    OutVar { bind_name: String, var: Py<PyAny> },
}

pub(crate) struct PreparedCallable {
    pub(crate) prepared: PreparedExecute,
    pub(crate) positional_plan: Vec<CallprocPositionalSlot>,
    pub(crate) return_var: Option<Py<PyAny>>,
}

#[allow(clippy::too_many_arguments)]
pub(crate) fn prepare_callable(
    py: Python<'_>,
    name: &str,
    return_type: Option<&Bound<'_, PyAny>>,
    parameters: Option<&Bound<'_, PyAny>>,
    keyword_parameters: Option<&Bound<'_, PyAny>>,
    options: OracleValueOptions,
    lowercase: bool,
) -> PyResult<PreparedCallable> {
    let validated_name = validate_oracle_callable_name(name, true).map_err(|e| e.to_py_err(py))?;

    let mut bind_map: HashMap<String, OracleCellValue> = HashMap::new();
    let mut out_hints: Vec<(String, String)> = Vec::new();
    let mut out_vars: Vec<(String, Py<PyAny>, String)> = Vec::new();
    let mut arg_exprs: Vec<String> = Vec::new();
    let mut positional_plan: Vec<CallprocPositionalSlot> = Vec::new();

    let return_var = if let Some(rt) = return_type {
        if rt.is_none() {
            return Err(cursor_interface_err(
                py,
                "callfunc return_type must not be None",
            ));
        }
        let var_obj = if is_out_bind_var(rt) {
            rt.clone().unbind()
        } else {
            validate_callfunc_return_type(py, rt)?;
            Py::new(
                py,
                OracleOutBindVar::new(py, rt.clone().unbind(), 0, 1, None)?,
            )?
            .into_any()
        };
        let hint = out_bind_type_hint(var_obj.bind(py));
        out_hints.push(("vtb_ret".to_owned(), hint.clone()));
        out_vars.push(("vtb_ret".to_owned(), var_obj.clone_ref(py), hint));
        Some(var_obj)
    } else {
        None
    };

    if let Some(params_obj) = parameters
        && !params_obj.is_none()
    {
        if params_obj.is_instance_of::<PyString>()
            || params_obj.is_instance_of::<PyBytes>()
            || params_obj.is_instance_of::<PyByteArray>()
            || params_obj.is_instance_of::<PyDict>()
        {
            return Err(cursor_interface_err(
                py,
                "callproc/callfunc parameters must be a Sequence, not str/bytes/dict",
            ));
        }
        let iter = params_obj.try_iter().map_err(|_| {
            cursor_interface_err(py, "callproc/callfunc parameters must be a Sequence")
        })?;
        for (idx, item_res) in iter.enumerate() {
            let item = item_res.map_err(|e| remap_bind_py_err(py, e))?;
            let bind_name = format!("vtb_p{}", idx + 1);
            arg_exprs.push(format!(":{bind_name}"));
            if is_out_bind_var(&item) {
                let hint = out_bind_type_hint(&item);
                if let Some(initial_cell) = extract_out_bind_initial_value(py, &item, options)? {
                    bind_map.insert(bind_name.clone(), initial_cell);
                }
                let var_py = item.unbind();
                out_hints.push((bind_name.clone(), hint.clone()));
                out_vars.push((bind_name.clone(), var_py.clone_ref(py), hint));
                positional_plan.push(CallprocPositionalSlot::OutVar {
                    bind_name,
                    var: var_py,
                });
            } else {
                let cell = coerce_single_bind(py, &item, options)?;
                bind_map.insert(bind_name, cell);
                positional_plan.push(CallprocPositionalSlot::Value(item.unbind()));
            }
        }
    }

    if let Some(kw_obj) = keyword_parameters
        && !kw_obj.is_none()
    {
        let mut kw_pairs: Vec<(String, Bound<'_, PyAny>)> = Vec::new();
        if let Ok(dict) = kw_obj.cast::<PyDict>() {
            for (k, v) in dict.iter() {
                let k_str = k
                    .extract::<String>()
                    .map_err(|e| remap_bind_py_err(py, e))?;
                kw_pairs.push((k_str, v));
            }
        } else if kw_obj.hasattr("items").unwrap_or(false)
            && let Ok(items) = kw_obj.call_method0("items")
            && let Ok(iter) = items.try_iter()
        {
            for pair_res in iter {
                let pair = pair_res.map_err(|e| remap_bind_py_err(py, e))?;
                let k_str = pair
                    .get_item(0)
                    .and_then(|k| k.extract::<String>())
                    .map_err(|e| remap_bind_py_err(py, e))?;
                let v = pair.get_item(1).map_err(|e| remap_bind_py_err(py, e))?;
                kw_pairs.push((k_str, v));
            }
        } else {
            return Err(cursor_interface_err(
                py,
                "callproc/callfunc keyword_parameters must be a Mapping",
            ));
        }

        for (idx, (kw_raw, val)) in kw_pairs.into_iter().enumerate() {
            let kw_name =
                validate_oracle_callable_name(&kw_raw, false).map_err(|e| e.to_py_err(py))?;
            let bind_name = format!("vtb_kw{}", idx + 1);
            arg_exprs.push(format!("{kw_name} => :{bind_name}"));
            if is_out_bind_var(&val) {
                let hint = out_bind_type_hint(&val);
                if let Some(initial_cell) = extract_out_bind_initial_value(py, &val, options)? {
                    bind_map.insert(bind_name.clone(), initial_cell);
                }
                out_hints.push((bind_name.clone(), hint.clone()));
                out_vars.push((bind_name, val.unbind(), hint));
            } else {
                let cell = coerce_single_bind(py, &val, options)?;
                bind_map.insert(bind_name, cell);
            }
        }
    }

    let call_expr = format!("{validated_name}({})", arg_exprs.join(", "));
    let sql = if return_var.is_some() {
        format!("BEGIN :vtb_ret := {call_expr}; END;")
    } else {
        format!("BEGIN {call_expr}; END;")
    };
    let out_spec = if out_hints.is_empty() {
        OutBindSpec::None
    } else {
        OutBindSpec::Named(out_hints)
    };
    let out_vars_enum = if out_vars.is_empty() {
        OutBindVars::None
    } else {
        OutBindVars::Named(out_vars)
    };
    let facts = statement_facts(&sql);
    let cmd = WorkerCommand::Execute {
        sql,
        params: BindArgs::Named(normalize_named_bind_map(bind_map)),
        out_binds: out_spec.clone(),
        fetch_decimals: options.fetch_decimals,
        lowercase_column_names: lowercase,
    };

    Ok(PreparedCallable {
        prepared: PreparedExecute {
            cmd,
            facts,
            out_spec,
            out_vars: out_vars_enum,
            options,
            lowercase,
        },
        positional_plan,
        return_var,
    })
}

pub(super) fn build_callproc_result(
    py: Python<'_>,
    positional_plan: Vec<CallprocPositionalSlot>,
    out_binds: Option<&Py<PyAny>>,
) -> PyResult<Py<PyList>> {
    let mut results = Vec::with_capacity(positional_plan.len());
    for slot in positional_plan {
        match slot {
            CallprocPositionalSlot::Value(val) => results.push(val),
            CallprocPositionalSlot::OutVar { bind_name, var } => {
                if let Some(ob) = out_binds
                    && let Ok(dict) = ob.bind(py).cast::<PyDict>()
                    && let Ok(Some(v)) = dict.get_item(&bind_name)
                {
                    results.push(v.unbind());
                } else {
                    let bound = var.bind(py);
                    if bound.hasattr("getvalue").unwrap_or(false) {
                        results.push(bound.call_method1("getvalue", (0_usize,))?.unbind());
                    } else {
                        results.push(py.None());
                    }
                }
            }
        }
    }
    Ok(PyList::new(py, results)?.unbind())
}

pub(super) fn build_callfunc_result(
    py: Python<'_>,
    ret_var: &Py<PyAny>,
    out_binds: Option<&Py<PyAny>>,
) -> PyResult<Py<PyAny>> {
    if let Some(ob) = out_binds
        && let Ok(dict) = ob.bind(py).cast::<PyDict>()
        && let Ok(Some(v)) = dict.get_item("vtb_ret")
    {
        return Ok(v.unbind());
    }
    let bound = ret_var.bind(py);
    if bound.hasattr("getvalue").unwrap_or(false) {
        return Ok(bound.call_method1("getvalue", (0_usize,))?.unbind());
    }
    Ok(py.None())
}
