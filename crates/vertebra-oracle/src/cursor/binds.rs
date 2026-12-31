use std::collections::HashMap;
use std::sync::{Mutex, PoisonError};

use pyo3::exceptions::{PyTypeError, PyValueError};
use pyo3::prelude::*;
use pyo3::types::{
    PyBool, PyByteArray, PyBytes, PyDict, PyFloat, PyInt, PyList, PyString, PyTuple, PyType,
};

use super::{cursor_interface_err, cursor_not_supported_err};
use crate::client::{BindArgs, OutBindSpec, extract_out_bind_spec};
use crate::errors::OracleError;
use crate::types::{
    OracleCellValue, OracleValueOptions, coerce_bind_from_py, normalize_named_bind_map,
};

struct OracleOutBindVarState {
    type_code: Py<PyAny>,
    size: i64,
    arraysize: i64,
    outconverter: Option<Py<PyAny>>,
    values: Py<PyList>,
}

/// Mutable PEP 249 output bind variable returned by `cursor.var()`.
#[pyclass(
    name = "OracleOutBindVar",
    module = "vertebra.db.adapters.oracle._native",
    frozen,
    immutable_type
)]
pub struct OracleOutBindVar {
    state: Mutex<OracleOutBindVarState>,
}

#[pymethods]
impl OracleOutBindVar {
    #[new]
    #[pyo3(signature = (type_code, size = 0, arraysize = 1, outconverter = None))]
    pub fn new(
        py: Python<'_>,
        type_code: Py<PyAny>,
        size: i64,
        arraysize: i64,
        outconverter: Option<Py<PyAny>>,
    ) -> PyResult<Self> {
        let effective_arraysize = arraysize.max(1);
        let count = usize::try_from(effective_arraysize).unwrap_or(1);
        let none = py.None();
        let items: Vec<Py<PyAny>> = (0..count).map(|_| none.clone_ref(py)).collect();
        let values = PyList::new(py, items)?.unbind();
        Ok(Self {
            state: Mutex::new(OracleOutBindVarState {
                type_code,
                size,
                arraysize: effective_arraysize,
                outconverter,
                values,
            }),
        })
    }

    #[getter]
    pub fn type_code(&self, py: Python<'_>) -> Py<PyAny> {
        self.state
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .type_code
            .clone_ref(py)
    }

    #[setter]
    pub fn set_type_code(&self, value: Py<PyAny>) {
        self.state
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .type_code = value;
    }

    #[getter]
    pub fn size(&self) -> i64 {
        self.state.lock().unwrap_or_else(|e| e.into_inner()).size
    }

    #[setter]
    pub fn set_size(&self, value: i64) {
        self.state.lock().unwrap_or_else(|e| e.into_inner()).size = value;
    }

    #[getter]
    pub fn arraysize(&self) -> i64 {
        self.state
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .arraysize
    }

    #[setter]
    pub fn set_arraysize(&self, value: i64) {
        self.state
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .arraysize = value;
    }

    #[getter]
    pub fn outconverter(&self, py: Python<'_>) -> Option<Py<PyAny>> {
        self.state
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .outconverter
            .as_ref()
            .map(|cb| cb.clone_ref(py))
    }

    #[setter]
    pub fn set_outconverter(&self, value: Option<Py<PyAny>>) {
        self.state
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .outconverter = value;
    }

    #[getter]
    pub fn values(&self, py: Python<'_>) -> Py<PyList> {
        self.state
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .values
            .clone_ref(py)
    }

    #[setter]
    pub fn set_values(&self, value: Py<PyList>) {
        self.state.lock().unwrap_or_else(|e| e.into_inner()).values = value;
    }

    #[pyo3(signature = (pos = 0))]
    pub fn getvalue(&self, py: Python<'_>, pos: isize) -> PyResult<Py<PyAny>> {
        let (values, outconverter) = {
            let guard = self.state.lock().unwrap_or_else(|e| e.into_inner());
            (
                guard.values.clone_ref(py),
                guard.outconverter.as_ref().map(|cb| cb.clone_ref(py)),
            )
        };
        let list = values.bind(py);
        let val = list.as_any().get_item(pos)?;
        if !val.is_none()
            && let Some(conv) = outconverter
        {
            return Ok(conv.bind(py).call1((val,))?.unbind());
        }
        Ok(val.unbind())
    }

    pub fn setvalue(&self, py: Python<'_>, pos: isize, value: Py<PyAny>) -> PyResult<()> {
        let values = self
            .state
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .values
            .clone_ref(py);
        let list = values.bind(py);
        if pos >= 0 {
            let idx = pos as usize;
            let current_len = list.len();
            if idx >= current_len {
                let none = py.None();
                for _ in current_len..=idx {
                    list.append(none.clone_ref(py))?;
                }
            }
        }
        list.as_any().set_item(pos, value)?;
        Ok(())
    }
}

pub(super) fn remap_bind_py_err(py: Python<'_>, err: PyErr) -> PyErr {
    if err.is_instance_of::<PyTypeError>(py) || err.is_instance_of::<PyValueError>(py) {
        let msg = err.value(py).to_string();
        return cursor_interface_err(py, &msg);
    }
    err
}

fn map_bind_oracle_err(py: Python<'_>, err: OracleError) -> PyErr {
    if let OracleError::Server {
        code: 1722,
        ref message,
    } = err
        && (message.contains("TypeError")
            || message.contains("ValueError")
            || message.contains("Unsupported Oracle bind type"))
    {
        return cursor_interface_err(py, message);
    }
    err.to_py_err(py)
}

pub(super) fn coerce_single_bind(
    py: Python<'_>,
    value: &Bound<'_, PyAny>,
    options: OracleValueOptions,
) -> PyResult<OracleCellValue> {
    if !value.is_none()
        && !value.is_exact_instance_of::<PyBool>()
        && !value.is_exact_instance_of::<PyInt>()
        && !value.is_exact_instance_of::<PyFloat>()
        && !value.is_exact_instance_of::<PyString>()
        && !value.is_exact_instance_of::<PyBytes>()
        && value
            .get_type()
            .name()
            .is_ok_and(|name| name == "TypedParameter")
        && let Ok(inner) = value.getattr("value")
    {
        return coerce_single_bind(py, &inner, options);
    }
    coerce_bind_from_py(py, value, options).map_err(|e| map_bind_oracle_err(py, e))
}

pub(crate) enum OutBindVars {
    None,
    Named(Vec<(String, Py<PyAny>, String)>),
    Positional(Vec<(Py<PyAny>, String)>),
}

pub(super) fn is_out_bind_var(value: &Bound<'_, PyAny>) -> bool {
    if value.is_none()
        || value.is_exact_instance_of::<PyBool>()
        || value.is_exact_instance_of::<PyInt>()
        || value.is_exact_instance_of::<PyFloat>()
        || value.is_exact_instance_of::<PyString>()
        || value.is_exact_instance_of::<PyBytes>()
    {
        return false;
    }
    let Ok(setvalue) = value.getattr("setvalue") else {
        return false;
    };
    setvalue.is_callable() && value.hasattr("type_code").unwrap_or(false)
}

pub(super) fn out_bind_type_hint(var: &Bound<'_, PyAny>) -> String {
    let Ok(type_code) = var.getattr("type_code") else {
        return "VARCHAR2".to_owned();
    };
    let raw_name = if let Ok(name_attr) = type_code.getattr("_name")
        && !name_attr.is_none()
    {
        name_attr
            .str()
            .ok()
            .and_then(|s| s.to_str().ok().map(str::to_owned))
            .unwrap_or_default()
    } else if type_code.is_instance_of::<PyType>() {
        type_code
            .getattr("__name__")
            .ok()
            .and_then(|n| n.str().ok())
            .and_then(|s| s.to_str().ok().map(str::to_owned))
            .unwrap_or_default()
    } else if type_code.is_none() {
        String::new()
    } else {
        type_code
            .str()
            .ok()
            .and_then(|s| s.to_str().ok().map(str::to_owned))
            .unwrap_or_default()
    };
    let upper = raw_name.trim().to_ascii_uppercase();
    let normalized = upper.strip_prefix("DB_TYPE_").unwrap_or(&upper);
    match normalized {
        "BLOB" => "BLOB".to_owned(),
        "CLOB" | "NCLOB" => "CLOB".to_owned(),
        "BINARY" | "BFILE" | "BYTES" | "RAW" => "RAW".to_owned(),
        "NUMBER" | "INT" | "FLOAT" | "DECIMAL" | "BINARY_DOUBLE" | "BINARY_FLOAT"
        | "BINARY_INTEGER" => "NUMBER".to_owned(),
        "DATETIME" | "DATE" | "TIMESTAMP" | "TIMESTAMP_TZ" | "TIMESTAMP_LTZ" => {
            "TIMESTAMP".to_owned()
        }
        "BOOL" | "BOOLEAN" => "BOOLEAN".to_owned(),
        _ => "VARCHAR2".to_owned(),
    }
}

pub(super) fn extract_out_bind_initial_value(
    py: Python<'_>,
    var: &Bound<'_, PyAny>,
    options: OracleValueOptions,
) -> PyResult<Option<OracleCellValue>> {
    if let Ok(native_var) = var.cast::<OracleOutBindVar>() {
        let values = {
            let guard = native_var
                .get()
                .state
                .lock()
                .unwrap_or_else(PoisonError::into_inner);
            guard.values.clone_ref(py)
        };
        let list = values.bind(py);
        if list.is_empty() {
            return Ok(None);
        }
        let first = list.get_item(0)?;
        if first.is_none() {
            return Ok(None);
        }
        return Ok(Some(coerce_single_bind(py, &first, options)?));
    }
    if let Ok(values) = var.getattr("values")
        && let Ok(len) = values.len()
        && len > 0
        && let Ok(first) = values.get_item(0)
    {
        if first.is_none() {
            return Ok(None);
        }
        return Ok(Some(coerce_single_bind(py, &first, options)?));
    }
    if let Ok(getvalue) = var.getattr("getvalue")
        && getvalue.is_callable()
    {
        let first = getvalue.call1((0_usize,))?;
        if first.is_none() {
            return Ok(None);
        }
        return Ok(Some(coerce_single_bind(py, &first, options)?));
    }
    Ok(None)
}

fn parse_explicit_out_binds(
    py: Python<'_>,
    out_binds: Option<&Bound<'_, PyAny>>,
) -> PyResult<OutBindSpec> {
    let Some(obj) = out_binds else {
        return Ok(OutBindSpec::None);
    };
    if obj.is_none() {
        return Ok(OutBindSpec::None);
    }
    if obj.is_instance_of::<PyString>()
        || obj.is_instance_of::<PyBytes>()
        || obj.is_instance_of::<PyByteArray>()
    {
        return Err(cursor_interface_err(
            py,
            "out_binds must be a Sequence or Mapping, not str/bytes",
        ));
    }
    extract_out_bind_spec(Some(obj)).map_err(|e| e.to_py_err(py))
}

pub(super) fn has_out_binds(spec: &OutBindSpec) -> bool {
    match spec {
        OutBindSpec::None => false,
        OutBindSpec::Positional(v) => !v.is_empty(),
        OutBindSpec::Named(v) => !v.is_empty(),
    }
}

pub(super) fn coerce_bind_args(
    py: Python<'_>,
    params: Option<&Bound<'_, PyAny>>,
    options: OracleValueOptions,
) -> PyResult<BindArgs> {
    let (bind_args, _, _) = prepare_bind_args_and_out_binds(py, params, None, options, true)?;
    Ok(bind_args)
}

fn collect_positional_binds<'py>(
    py: Python<'py>,
    iter: impl Iterator<Item = PyResult<Bound<'py, PyAny>>>,
    capacity_hint: usize,
    explicit_spec: OutBindSpec,
    options: OracleValueOptions,
    reject_out_bind_vars: bool,
) -> PyResult<(BindArgs, OutBindSpec, OutBindVars)> {
    let mut vals = Vec::with_capacity(capacity_hint);
    let (mut merged_hints, fallback_spec) = match explicit_spec {
        OutBindSpec::Positional(hints) => (hints, OutBindSpec::None),
        other => (Vec::new(), other),
    };
    let mut pos_vars: Vec<(Py<PyAny>, String)> = Vec::new();
    let mut out_var_idx = 0usize;
    for item_res in iter {
        let item = item_res.map_err(|e| remap_bind_py_err(py, e))?;
        if is_out_bind_var(&item) {
            if reject_out_bind_vars {
                return Err(cursor_not_supported_err(
                    py,
                    "out-bind variables are not supported in executemany",
                ));
            }
            let hint = if let Some(existing) = merged_hints.get(out_var_idx) {
                existing.clone()
            } else {
                let inferred = out_bind_type_hint(&item);
                merged_hints.push(inferred.clone());
                inferred
            };
            out_var_idx += 1;
            pos_vars.push((item.unbind(), hint));
        } else {
            vals.push(coerce_single_bind(py, &item, options)?);
        }
    }
    let out_spec = if !pos_vars.is_empty() || !merged_hints.is_empty() {
        OutBindSpec::Positional(merged_hints)
    } else {
        fallback_spec
    };
    let out_vars = if pos_vars.is_empty() {
        OutBindVars::None
    } else {
        OutBindVars::Positional(pos_vars)
    };
    Ok((BindArgs::Positional(vals), out_spec, out_vars))
}

fn collect_dict_binds(
    py: Python<'_>,
    dict: &Bound<'_, PyDict>,
    explicit_spec: OutBindSpec,
    options: OracleValueOptions,
    reject_out_bind_vars: bool,
) -> PyResult<(BindArgs, OutBindSpec, OutBindVars)> {
    let mut map = HashMap::with_capacity(dict.len());
    let (mut merged_hints, fallback_spec) = match explicit_spec {
        OutBindSpec::Named(pairs) => (pairs, OutBindSpec::None),
        other => (Vec::new(), other),
    };
    let mut named_vars: Vec<(String, Py<PyAny>, String)> = Vec::new();
    for (k, v) in dict.iter() {
        let key_str = k
            .extract::<String>()
            .map_err(|e| remap_bind_py_err(py, e))?;
        let clean_key = key_str.strip_prefix(':').unwrap_or(&key_str).to_owned();
        if is_out_bind_var(&v) {
            if reject_out_bind_vars {
                return Err(cursor_not_supported_err(
                    py,
                    "out-bind variables are not supported in executemany",
                ));
            }
            let hint = if let Some((_, existing)) = merged_hints
                .iter()
                .find(|(name, _)| name.eq_ignore_ascii_case(&clean_key))
            {
                existing.clone()
            } else {
                let inferred = out_bind_type_hint(&v);
                merged_hints.push((clean_key.clone(), inferred.clone()));
                inferred
            };
            if let Some(initial_cell) = extract_out_bind_initial_value(py, &v, options)? {
                map.insert(clean_key.clone(), initial_cell);
            }
            named_vars.push((clean_key, v.unbind(), hint));
        } else {
            let cell = coerce_single_bind(py, &v, options)?;
            map.insert(clean_key, cell);
        }
    }
    let out_spec = if !named_vars.is_empty() || !merged_hints.is_empty() {
        OutBindSpec::Named(merged_hints)
    } else {
        fallback_spec
    };
    let out_vars = if named_vars.is_empty() {
        OutBindVars::None
    } else {
        OutBindVars::Named(named_vars)
    };
    Ok((
        BindArgs::Named(normalize_named_bind_map(map)),
        out_spec,
        out_vars,
    ))
}

pub(super) fn prepare_bind_args_and_out_binds(
    py: Python<'_>,
    params: Option<&Bound<'_, PyAny>>,
    explicit_out_binds: Option<&Bound<'_, PyAny>>,
    options: OracleValueOptions,
    reject_out_bind_vars: bool,
) -> PyResult<(BindArgs, OutBindSpec, OutBindVars)> {
    let explicit_spec = parse_explicit_out_binds(py, explicit_out_binds)?;
    let Some(obj) = params else {
        return Ok((
            BindArgs::Positional(Vec::new()),
            explicit_spec,
            OutBindVars::None,
        ));
    };
    if obj.is_none() {
        return Ok((
            BindArgs::Positional(Vec::new()),
            explicit_spec,
            OutBindVars::None,
        ));
    }
    if obj.is_exact_instance_of::<PyTuple>() {
        let tuple = obj.cast::<PyTuple>()?;
        if tuple.is_empty() {
            return Ok((
                BindArgs::Positional(Vec::new()),
                explicit_spec,
                OutBindVars::None,
            ));
        }
        return collect_positional_binds(
            obj.py(),
            tuple.iter().map(Ok),
            tuple.len(),
            explicit_spec,
            options,
            reject_out_bind_vars,
        );
    }
    if obj.is_exact_instance_of::<PyList>() {
        let list = obj.cast::<PyList>()?;
        if list.is_empty() {
            return Ok((
                BindArgs::Positional(Vec::new()),
                explicit_spec,
                OutBindVars::None,
            ));
        }
        return collect_positional_binds(
            obj.py(),
            list.iter().map(Ok),
            list.len(),
            explicit_spec,
            options,
            reject_out_bind_vars,
        );
    }
    if obj.is_exact_instance_of::<PyDict>() {
        let dict = obj.cast::<PyDict>()?;
        if dict.is_empty() {
            return Ok((
                BindArgs::Positional(Vec::new()),
                explicit_spec,
                OutBindVars::None,
            ));
        }
        return collect_dict_binds(py, dict, explicit_spec, options, reject_out_bind_vars);
    }
    if let Ok(dict) = obj.cast::<PyDict>() {
        return collect_dict_binds(py, dict, explicit_spec, options, reject_out_bind_vars);
    }
    if obj.hasattr("keys").unwrap_or(false)
        && obj.hasattr("items").unwrap_or(false)
        && let Ok(items) = obj.call_method0("items")
        && let Ok(iter) = items.try_iter()
    {
        let mut map = HashMap::new();
        let (mut merged_hints, fallback_spec) = match explicit_spec {
            OutBindSpec::Named(pairs) => (pairs, OutBindSpec::None),
            other => (Vec::new(), other),
        };
        let mut named_vars: Vec<(String, Py<PyAny>, String)> = Vec::new();
        for pair_res in iter {
            let pair = pair_res.map_err(|e| remap_bind_py_err(py, e))?;
            let key_obj = pair.get_item(0).map_err(|e| remap_bind_py_err(py, e))?;
            let val_obj = pair.get_item(1).map_err(|e| remap_bind_py_err(py, e))?;
            let key_str = key_obj
                .extract::<String>()
                .map_err(|e| remap_bind_py_err(py, e))?;
            let clean_key = key_str.strip_prefix(':').unwrap_or(&key_str).to_owned();
            if is_out_bind_var(&val_obj) {
                if reject_out_bind_vars {
                    return Err(cursor_not_supported_err(
                        py,
                        "out-bind variables are not supported in executemany",
                    ));
                }
                let hint = if let Some((_, existing)) = merged_hints
                    .iter()
                    .find(|(name, _)| name.eq_ignore_ascii_case(&clean_key))
                {
                    existing.clone()
                } else {
                    let inferred = out_bind_type_hint(&val_obj);
                    merged_hints.push((clean_key.clone(), inferred.clone()));
                    inferred
                };
                if let Some(initial_cell) = extract_out_bind_initial_value(py, &val_obj, options)? {
                    map.insert(clean_key.clone(), initial_cell);
                }
                named_vars.push((clean_key, val_obj.unbind(), hint));
            } else {
                let cell = coerce_single_bind(py, &val_obj, options)?;
                map.insert(clean_key, cell);
            }
        }
        let out_spec = if !named_vars.is_empty() || !merged_hints.is_empty() {
            OutBindSpec::Named(merged_hints)
        } else {
            fallback_spec
        };
        let out_vars = if named_vars.is_empty() {
            OutBindVars::None
        } else {
            OutBindVars::Named(named_vars)
        };
        return Ok((
            BindArgs::Named(normalize_named_bind_map(map)),
            out_spec,
            out_vars,
        ));
    }
    if obj.is_instance_of::<PyString>()
        || obj.is_instance_of::<PyBytes>()
        || obj.is_instance_of::<PyByteArray>()
    {
        return Err(cursor_interface_err(
            py,
            "Oracle bind parameters must be a Sequence or Mapping, not str/bytes",
        ));
    }
    let iter = obj.try_iter().map_err(|_| {
        cursor_interface_err(py, "Oracle bind parameters must be a Sequence or Mapping")
    })?;
    collect_positional_binds(
        obj.py(),
        iter,
        0,
        explicit_spec,
        options,
        reject_out_bind_vars,
    )
}

pub(super) fn coerce_bind_seq(
    py: Python<'_>,
    seq_of_params: &Bound<'_, PyAny>,
    options: OracleValueOptions,
) -> PyResult<Vec<BindArgs>> {
    if seq_of_params.is_instance_of::<PyString>()
        || seq_of_params.is_instance_of::<PyBytes>()
        || seq_of_params.is_instance_of::<PyByteArray>()
        || seq_of_params.is_instance_of::<PyDict>()
    {
        return Err(cursor_interface_err(
            py,
            "Oracle executemany parameters must be a Sequence of parameter sets",
        ));
    }
    let iter = seq_of_params.try_iter().map_err(|_| {
        cursor_interface_err(
            py,
            "Oracle executemany parameters must be a Sequence of parameter sets",
        )
    })?;
    let mut out = Vec::new();
    for item_res in iter {
        let item = item_res.map_err(|e| remap_bind_py_err(py, e))?;
        out.push(coerce_bind_args(py, Some(&item), options)?);
    }
    Ok(out)
}
