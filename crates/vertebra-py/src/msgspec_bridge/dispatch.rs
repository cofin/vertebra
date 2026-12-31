use std::cell::RefCell;
use std::collections::{HashSet, VecDeque};
use std::sync::atomic::AtomicBool;
use std::sync::{Arc, Mutex, OnceLock, PoisonError, RwLock};

use pyo3::exceptions::PyTypeError;
use pyo3::ffi;
use pyo3::intern;
use pyo3::prelude::*;
use pyo3::pyclass::{PyTraverseError, PyVisit};
use pyo3::sync::PyOnceLock;
use pyo3::types::{
    PyCFunction, PyDict, PyList, PyString, PyTuple, PyType, PyWeakrefMethods, PyWeakrefReference,
};
use rustc_hash::FxHashMap;

use super::vectorcall::dict_get_item_ref;

static MSGSPEC_JSON_DECODER: PyOnceLock<Py<PyAny>> = PyOnceLock::new();
static MSGSPEC_MSGPACK_DECODER: PyOnceLock<Py<PyAny>> = PyOnceLock::new();
static MSGSPEC_STRUCT_TYPE: PyOnceLock<Option<Py<PyType>>> = PyOnceLock::new();
static SQLALCHEMY_BASE_ROW: PyOnceLock<Py<PyType>> = PyOnceLock::new();
static PYDANTIC_IS_SCHEMA_TYPE: PyOnceLock<Py<PyAny>> = PyOnceLock::new();
static PYDANTIC_GET_TYPE_ADAPTER: PyOnceLock<Py<PyAny>> = PyOnceLock::new();
static PYDANTIC_GET_LIST_ADAPTER: PyOnceLock<Py<PyAny>> = PyOnceLock::new();
static DATACLASSES_FIELD_SENTINEL: PyOnceLock<Py<PyAny>> = PyOnceLock::new();

const L1_SIZE: usize = 128;
const L2_SHARDS: usize = 16;
pub(super) const UNWEAKREFABLE_LRU_CAP: usize = 256;
pub(super) const UNWEAKREFABLE_SHARDS: usize = 16;
const UNWEAKREFABLE_SHARD_CAP: usize = UNWEAKREFABLE_LRU_CAP / UNWEAKREFABLE_SHARDS;
const PERM_PLAN_CACHE_CAP: usize = 16;

/// Unified type classification for fast gRPC, HTTP, and row-hydration dispatch.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub(crate) enum DispatchKind {
    Msgspec,
    Pydantic,
    Protobuf,
    Generic,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) enum ColumnPermutationPlan {
    Identity(usize),
    Permuted(Arc<[usize]>),
    Keywords,
}

type PermPlanCacheEntry = (u64, Box<[Box<str>]>, ColumnPermutationPlan);

pub(super) struct TypeDispatchEntry {
    pub(super) kind: DispatchKind,
    pub(super) positional_safe: bool,
    pub(super) has_pydantic_core_schema: bool,
    pub(super) skip_builtin_container_isinstance: bool,
    pub(super) json_decoder: PyOnceLock<Py<PyAny>>,
    pub(super) msgpack_decoder: PyOnceLock<Py<PyAny>>,
    pub(super) pydantic_validate_json: PyOnceLock<Option<Py<PyAny>>>,
    pub(super) pydantic_validate_python: PyOnceLock<Option<Py<PyAny>>>,
    pub(super) pydantic_list_validate_python: PyOnceLock<Option<Py<PyAny>>>,
    pub(super) protobuf_decoder: PyOnceLock<Option<Py<PyAny>>>,
    pub(super) struct_fields: PyOnceLock<Py<PyTuple>>,
    pub(super) pydantic_accepts_memoryview: AtomicBool,
    perm_plan_cache: RwLock<Vec<PermPlanCacheEntry>>,
}

#[inline]
fn get_msgspec_struct_type(py: Python<'_>) -> Option<&Py<PyType>> {
    MSGSPEC_STRUCT_TYPE
        .get_or_init(py, || {
            py.import("msgspec")
                .ok()
                .and_then(|m| m.getattr(intern!(py, "Struct")).ok())
                .and_then(|s| s.cast_into::<PyType>().ok())
                .map(Bound::unbind)
        })
        .as_ref()
}

#[inline]
fn is_msgspec_struct_type(py: Python<'_>, target_type: &Bound<'_, PyAny>) -> bool {
    let Some(struct_type) = get_msgspec_struct_type(py) else {
        return false;
    };
    let ty_ptr = target_type.as_ptr();
    // SAFETY: `py` witnesses the attached thread state; `ty_ptr` and `struct_type` are valid
    // `PyObject*` references, and `PyType_Check` guards the `PyTypeObject*` cast.
    unsafe {
        ffi::PyType_Check(ty_ptr) != 0
            && ffi::PyType_IsSubtype(
                ty_ptr as *mut ffi::PyTypeObject,
                struct_type.as_ptr() as *mut ffi::PyTypeObject,
            ) != 0
    }
}

#[inline]
fn is_python_int_subtype(target_type: &Bound<'_, PyAny>) -> bool {
    let ty_ptr = target_type.as_ptr();
    // SAFETY: `target_type` is bound to an active `Python<'_>` token and `PyType_Check` guards
    // casting `ty_ptr` to `*mut ffi::PyTypeObject` before calling `PyType_IsSubtype`.
    unsafe {
        ffi::PyType_Check(ty_ptr) != 0
            && ffi::PyType_IsSubtype(ty_ptr as *mut ffi::PyTypeObject, &raw mut ffi::PyLong_Type)
                != 0
    }
}

fn can_skip_builtin_container_isinstance(py: Python<'_>, target_type: &Bound<'_, PyAny>) -> bool {
    let ty_ptr = target_type.as_ptr();
    // SAFETY: `py` witnesses the attached thread state; `PyType_Check` guards `PyTypeObject*`
    // casts before calling `PyType_IsSubtype` and reading `Py_TYPE(ty_ptr)`.
    unsafe {
        if ffi::PyType_Check(ty_ptr) == 0 {
            return false;
        }
        let ty_obj = ty_ptr as *mut ffi::PyTypeObject;
        if ty_obj == &raw mut ffi::PyBaseObject_Type
            || ffi::PyType_IsSubtype(ty_obj, &raw mut ffi::PyDict_Type) != 0
            || ffi::PyType_IsSubtype(ty_obj, &raw mut ffi::PyTuple_Type) != 0
            || ffi::PyType_IsSubtype(ty_obj, &raw mut ffi::PyList_Type) != 0
        {
            return false;
        }
        let meta_ptr = ffi::Py_TYPE(ty_ptr);
        if meta_ptr == &raw mut ffi::PyType_Type {
            return true;
        }
        let meta_bound = Bound::from_borrowed_ptr(py, meta_ptr.cast());
        if let (Ok(type_ic), Ok(meta_ic)) = (
            py.get_type::<PyType>()
                .getattr(intern!(py, "__instancecheck__")),
            meta_bound.getattr(intern!(py, "__instancecheck__")),
        ) {
            return meta_ic.is(&type_ic);
        }
        false
    }
}

fn is_pydantic_schema_type_py(py: Python<'_>, target_type: &Bound<'_, PyAny>) -> PyResult<bool> {
    let fn_obj = PYDANTIC_IS_SCHEMA_TYPE
        .get_or_try_init(py, || -> PyResult<Py<PyAny>> {
            let m = py.import("vertebra.utils.serializers.pydantic")?;
            Ok(m.getattr(intern!(py, "is_pydantic_schema_type"))?.unbind())
        })?
        .bind(py);
    fn_obj.call1((target_type,))?.is_truthy()
}

fn get_pydantic_type_adapter_py<'py>(
    py: Python<'py>,
    target_type: &Bound<'py, PyAny>,
) -> PyResult<Bound<'py, PyAny>> {
    let fn_obj = PYDANTIC_GET_TYPE_ADAPTER
        .get_or_try_init(py, || -> PyResult<Py<PyAny>> {
            let m = py.import("vertebra.utils.serializers.pydantic")?;
            Ok(m.getattr(intern!(py, "get_pydantic_type_adapter"))?
                .unbind())
        })?
        .bind(py);
    fn_obj.call1((target_type,))
}

fn get_pydantic_list_adapter_py<'py>(
    py: Python<'py>,
    target_type: &Bound<'py, PyAny>,
) -> PyResult<Bound<'py, PyAny>> {
    let fn_obj = PYDANTIC_GET_LIST_ADAPTER
        .get_or_try_init(py, || -> PyResult<Py<PyAny>> {
            let m = py.import("vertebra.utils.serializers.pydantic")?;
            Ok(m.getattr(intern!(py, "get_pydantic_list_adapter"))?
                .unbind())
        })?
        .bind(py);
    fn_obj.call1((target_type,))
}

fn get_dataclasses_field_sentinel(py: Python<'_>) -> PyResult<&Py<PyAny>> {
    DATACLASSES_FIELD_SENTINEL.get_or_try_init(py, || -> PyResult<Py<PyAny>> {
        let m = py.import("dataclasses")?;
        Ok(m.getattr(intern!(py, "_FIELD"))?.unbind())
    })
}

fn verify_positional_init_code(
    py: Python<'_>,
    code: &Bound<'_, PyAny>,
    expected_names: &[Bound<'_, PyAny>],
) -> bool {
    let expected_argcount = 1 + expected_names.len();
    let Ok(argcount) = code
        .getattr(intern!(py, "co_argcount"))
        .and_then(|v| v.extract::<usize>())
    else {
        return false;
    };
    if argcount != expected_argcount {
        return false;
    }
    let Ok(posonly) = code
        .getattr(intern!(py, "co_posonlyargcount"))
        .and_then(|v| v.extract::<usize>())
    else {
        return false;
    };
    if posonly != 0 {
        return false;
    }
    let Ok(kwonly) = code
        .getattr(intern!(py, "co_kwonlyargcount"))
        .and_then(|v| v.extract::<usize>())
    else {
        return false;
    };
    if kwonly != 0 {
        return false;
    }
    let Ok(flags) = code
        .getattr(intern!(py, "co_flags"))
        .and_then(|v| v.extract::<u32>())
    else {
        return false;
    };
    if (flags & (0x04 | 0x08)) != 0 {
        return false;
    }
    let Ok(varnames_any) = code.getattr(intern!(py, "co_varnames")) else {
        return false;
    };
    let Ok(varnames) = varnames_any.cast::<PyTuple>() else {
        return false;
    };
    if varnames.len() < expected_argcount {
        return false;
    }
    for (idx, name) in expected_names.iter().enumerate() {
        let Ok(vn) = varnames.get_item(1 + idx) else {
            return false;
        };
        let Ok(vn_s) = vn.cast::<PyString>() else {
            return false;
        };
        let Ok(name_s) = name.cast::<PyString>() else {
            return false;
        };
        if vn_s.to_str().ok() != name_s.to_str().ok() || vn_s.to_str().is_err() {
            return false;
        }
    }
    true
}

fn is_safe_positional_dataclass<'py>(
    py: Python<'py>,
    target_type: &Bound<'py, PyAny>,
    fields_dict: &Bound<'py, PyDict>,
    params: &Bound<'py, PyAny>,
    struct_fields: &PyOnceLock<Py<PyTuple>>,
) -> bool {
    let params_init = params
        .getattr(intern!(py, "init"))
        .and_then(|v| v.is_truthy())
        .unwrap_or(false);
    let params_kw_only = params
        .getattr(intern!(py, "kw_only"))
        .and_then(|v| v.is_truthy())
        .unwrap_or(true);
    if !params_init || params_kw_only {
        return false;
    }

    let Ok(field_sentinel) = get_dataclasses_field_sentinel(py) else {
        return false;
    };
    let field_sentinel_bound = field_sentinel.bind(py);
    let mut field_names: Vec<Bound<'py, PyAny>> = Vec::with_capacity(fields_dict.len());
    for (name, field_obj) in fields_dict.iter() {
        let Ok(f_init) = field_obj
            .getattr(intern!(py, "init"))
            .and_then(|v| v.extract::<bool>())
        else {
            return false;
        };
        if !f_init {
            return false;
        }
        let Ok(f_kw_only) = field_obj
            .getattr(intern!(py, "kw_only"))
            .and_then(|v| v.extract::<bool>())
        else {
            return false;
        };
        if f_kw_only {
            return false;
        }
        let Ok(field_type) = field_obj.getattr(intern!(py, "_field_type")) else {
            return false;
        };
        if !field_type.is(field_sentinel_bound) {
            return false;
        }
        field_names.push(name);
    }

    let Ok(init_fn) = target_type.getattr(intern!(py, "__init__")) else {
        return false;
    };
    let Ok(code) = init_fn.getattr(intern!(py, "__code__")) else {
        return false;
    };
    let Ok(filename_any) = code.getattr(intern!(py, "co_filename")) else {
        return false;
    };
    let Ok(filename) = filename_any.extract::<&str>() else {
        return false;
    };
    if filename != "<string>" {
        return false;
    }
    let Ok(firstlineno) = code
        .getattr(intern!(py, "co_firstlineno"))
        .and_then(|v| v.extract::<i64>())
    else {
        return false;
    };
    if firstlineno > 2 {
        return false;
    }
    if !verify_positional_init_code(py, &code, &field_names) {
        return false;
    }

    let Ok(tuple) = PyTuple::new(py, field_names) else {
        return false;
    };
    if validate_unique_kwnames(&tuple).is_err() {
        return false;
    }
    let _ = struct_fields.set(py, tuple.unbind());
    true
}

fn is_safe_positional_attrs<'py>(
    py: Python<'py>,
    target_type: &Bound<'py, PyAny>,
    attrs_tuple: &Bound<'py, PyTuple>,
    struct_fields: &PyOnceLock<Py<PyTuple>>,
) -> bool {
    let Ok(init_fn) = target_type.getattr(intern!(py, "__init__")) else {
        return false;
    };
    let Ok(code) = init_fn.getattr(intern!(py, "__code__")) else {
        return false;
    };
    if let Ok(props) = target_type.getattr(intern!(py, "__attrs_props__"))
        && !props.is_none()
    {
        let added_init = props
            .getattr(intern!(py, "added_init"))
            .and_then(|v| v.is_truthy())
            .unwrap_or(false);
        if !added_init {
            return false;
        }
    } else {
        let Ok(filename_any) = code.getattr(intern!(py, "co_filename")) else {
            return false;
        };
        let Ok(filename) = filename_any.extract::<&str>() else {
            return false;
        };
        if !filename.starts_with("<attrs generated ") {
            return false;
        }
    }

    let mut attr_names: Vec<Bound<'py, PyAny>> = Vec::with_capacity(attrs_tuple.len());
    for attr in attrs_tuple.iter() {
        let Ok(a_init) = attr
            .getattr(intern!(py, "init"))
            .and_then(|v| v.extract::<bool>())
        else {
            return false;
        };
        if !a_init {
            return false;
        }
        let Ok(a_kw_only) = attr
            .getattr(intern!(py, "kw_only"))
            .and_then(|v| v.extract::<bool>())
        else {
            return false;
        };
        if a_kw_only {
            return false;
        }
        let Ok(validator) = attr.getattr(intern!(py, "validator")) else {
            return false;
        };
        if !validator.is_none() {
            return false;
        }
        let Ok(converter) = attr.getattr(intern!(py, "converter")) else {
            return false;
        };
        if !converter.is_none() {
            return false;
        }
        let Ok(name) = attr.getattr(intern!(py, "name")) else {
            return false;
        };
        let Ok(alias) = attr.getattr(intern!(py, "alias")) else {
            return false;
        };
        let Ok(name_s) = name.cast::<PyString>() else {
            return false;
        };
        let Ok(alias_s) = alias.cast::<PyString>() else {
            return false;
        };
        if name_s.to_str().ok() != alias_s.to_str().ok() || name_s.to_str().is_err() {
            return false;
        }
        attr_names.push(name);
    }

    if !verify_positional_init_code(py, &code, &attr_names) {
        return false;
    }

    let Ok(tuple) = PyTuple::new(py, attr_names) else {
        return false;
    };
    if validate_unique_kwnames(&tuple).is_err() {
        return false;
    }
    let _ = struct_fields.set(py, tuple.unbind());
    true
}

impl TypeDispatchEntry {
    fn new(
        kind: DispatchKind,
        positional_safe: bool,
        has_pydantic_core_schema: bool,
        skip_builtin_container_isinstance: bool,
    ) -> Self {
        Self {
            kind,
            positional_safe,
            has_pydantic_core_schema,
            skip_builtin_container_isinstance,
            json_decoder: PyOnceLock::new(),
            msgpack_decoder: PyOnceLock::new(),
            pydantic_validate_json: PyOnceLock::new(),
            pydantic_validate_python: PyOnceLock::new(),
            pydantic_list_validate_python: PyOnceLock::new(),
            protobuf_decoder: PyOnceLock::new(),
            struct_fields: PyOnceLock::new(),
            pydantic_accepts_memoryview: AtomicBool::new(true),
            perm_plan_cache: RwLock::new(Vec::new()),
        }
    }

    fn classify(py: Python<'_>, target_type: &Bound<'_, PyAny>) -> PyResult<Self> {
        let skip_isinstance = can_skip_builtin_container_isinstance(py, target_type);
        if is_msgspec_struct_type(py, target_type) {
            let mut entry = Self::new(DispatchKind::Msgspec, false, false, skip_isinstance);
            let fields_len = if let Ok(sf) = target_type.getattr(intern!(py, "__struct_fields__"))
                && let Ok(t) = sf.cast::<PyTuple>()
            {
                let len = t.len();
                let _ = entry.struct_fields.set(py, t.clone().unbind());
                len
            } else {
                0
            };
            let kw_only = if let Ok(ma) = target_type.getattr(intern!(py, "__match_args__"))
                && let Ok(ma_tuple) = ma.cast::<PyTuple>()
            {
                ma_tuple.len() < fields_len
            } else {
                true
            };
            entry.positional_safe = !kw_only;
            let proto = target_type
                .getattr(intern!(py, "FromString"))
                .or_else(|_| target_type.getattr(intern!(py, "from_bytes")))
                .ok()
                .map(Bound::unbind);
            let _ = entry.protobuf_decoder.set(py, proto);
            let _ = entry.pydantic_validate_python.set(py, None);
            let _ = entry.pydantic_list_validate_python.set(py, None);
            return Ok(entry);
        }

        if let Ok(from_string) = target_type.getattr(intern!(py, "FromString")) {
            let entry = Self::new(DispatchKind::Protobuf, false, false, skip_isinstance);
            let _ = entry.protobuf_decoder.set(py, Some(from_string.unbind()));
            let _ = entry.pydantic_validate_python.set(py, None);
            let _ = entry.pydantic_list_validate_python.set(py, None);
            return Ok(entry);
        }

        if let Ok(validator) = target_type.getattr(intern!(py, "__pydantic_validator__")) {
            let has_core_schema = target_type
                .hasattr(intern!(py, "__pydantic_core_schema__"))
                .unwrap_or(false)
                || target_type
                    .hasattr(intern!(py, "__get_pydantic_core_schema__"))
                    .unwrap_or(false);
            let entry = Self::new(
                DispatchKind::Pydantic,
                false,
                has_core_schema,
                skip_isinstance,
            );
            if let Ok(val_json) = validator.getattr(intern!(py, "validate_json")) {
                let _ = entry
                    .pydantic_validate_json
                    .set(py, Some(val_json.unbind()));
            }
            let val_py = validator
                .getattr(intern!(py, "validate_python"))
                .ok()
                .map(Bound::unbind);
            let _ = entry.pydantic_validate_python.set(py, val_py);
            if !has_core_schema {
                let _ = entry.pydantic_list_validate_python.set(py, None);
            }
            let _ = entry.protobuf_decoder.set(py, None);
            return Ok(entry);
        }

        if let Ok(model_val_json) = target_type.getattr(intern!(py, "model_validate_json")) {
            let entry = Self::new(DispatchKind::Pydantic, false, false, skip_isinstance);
            let _ = entry
                .pydantic_validate_json
                .set(py, Some(model_val_json.unbind()));
            let _ = entry.pydantic_validate_python.set(py, None);
            let _ = entry.pydantic_list_validate_python.set(py, None);
            let _ = entry.protobuf_decoder.set(py, None);
            return Ok(entry);
        }

        // SAFETY: `target_type` is bound to an active `Python<'_>` token.
        let is_non_type = unsafe { ffi::PyType_Check(target_type.as_ptr()) == 0 };
        let has_get_core_schema = !is_non_type
            && target_type
                .hasattr(intern!(py, "__get_pydantic_core_schema__"))
                .unwrap_or(false);
        if (is_non_type || has_get_core_schema) && is_pydantic_schema_type_py(py, target_type)? {
            let adapter = get_pydantic_type_adapter_py(py, target_type)?;
            let validator = adapter.getattr(intern!(py, "validator"))?;
            let entry = Self::new(DispatchKind::Pydantic, false, true, skip_isinstance);
            if let Ok(val_json) = validator.getattr(intern!(py, "validate_json")) {
                let _ = entry
                    .pydantic_validate_json
                    .set(py, Some(val_json.unbind()));
            }
            let val_py = validator
                .getattr(intern!(py, "validate_python"))
                .ok()
                .map(Bound::unbind);
            let _ = entry.pydantic_validate_python.set(py, val_py);
            let _ = entry.protobuf_decoder.set(py, None);
            return Ok(entry);
        }

        if !is_python_int_subtype(target_type)
            && let Ok(from_bytes) = target_type.getattr(intern!(py, "from_bytes"))
        {
            let entry = Self::new(DispatchKind::Protobuf, false, false, skip_isinstance);
            let _ = entry.protobuf_decoder.set(py, Some(from_bytes.unbind()));
            let _ = entry.pydantic_validate_python.set(py, None);
            let _ = entry.pydantic_list_validate_python.set(py, None);
            return Ok(entry);
        }

        if let Ok(df) = target_type.getattr(intern!(py, "__dataclass_fields__"))
            && let Ok(df_dict) = df.cast::<PyDict>()
            && let Ok(params) = target_type.getattr(intern!(py, "__dataclass_params__"))
        {
            let mut entry = Self::new(DispatchKind::Generic, false, false, skip_isinstance);
            entry.positional_safe = is_safe_positional_dataclass(
                py,
                target_type,
                df_dict,
                &params,
                &entry.struct_fields,
            );
            let _ = entry.protobuf_decoder.set(py, None);
            let _ = entry.pydantic_validate_python.set(py, None);
            let _ = entry.pydantic_list_validate_python.set(py, None);
            return Ok(entry);
        }

        if let Ok(af) = target_type.getattr(intern!(py, "__attrs_attrs__"))
            && let Ok(af_tuple) = af.cast::<PyTuple>()
        {
            let mut entry = Self::new(DispatchKind::Generic, false, false, skip_isinstance);
            entry.positional_safe =
                is_safe_positional_attrs(py, target_type, af_tuple, &entry.struct_fields);
            let _ = entry.protobuf_decoder.set(py, None);
            let _ = entry.pydantic_validate_python.set(py, None);
            let _ = entry.pydantic_list_validate_python.set(py, None);
            return Ok(entry);
        }

        let entry = Self::new(DispatchKind::Generic, false, false, skip_isinstance);
        let _ = entry.protobuf_decoder.set(py, None);
        let _ = entry.pydantic_validate_python.set(py, None);
        let _ = entry.pydantic_list_validate_python.set(py, None);
        Ok(entry)
    }

    pub(super) fn get_or_init_msgspec_decoder(
        &self,
        py: Python<'_>,
        target_type: &Bound<'_, PyAny>,
        is_msgpack: bool,
    ) -> PyResult<&Py<PyAny>> {
        let cell = if is_msgpack {
            &self.msgpack_decoder
        } else {
            &self.json_decoder
        };
        cell.get_or_try_init(py, || -> PyResult<Py<PyAny>> {
            let decoder_cls = if is_msgpack {
                MSGSPEC_MSGPACK_DECODER
                    .get_or_try_init(py, || -> PyResult<Py<PyAny>> {
                        let m = py.import("msgspec.msgpack")?;
                        Ok(m.getattr(intern!(py, "Decoder"))?.unbind())
                    })?
                    .bind(py)
            } else {
                MSGSPEC_JSON_DECODER
                    .get_or_try_init(py, || -> PyResult<Py<PyAny>> {
                        let m = py.import("msgspec.json")?;
                        Ok(m.getattr(intern!(py, "Decoder"))?.unbind())
                    })?
                    .bind(py)
            };
            let decoder_instance = decoder_cls.call1((target_type,))?;
            Ok(decoder_instance.getattr(intern!(py, "decode"))?.unbind())
        })
    }

    pub(super) fn get_or_init_pydantic_validate_json(
        &self,
        py: Python<'_>,
        validator_or_type: &Bound<'_, PyAny>,
    ) -> PyResult<&Py<PyAny>> {
        let opt = self.pydantic_validate_json.get_or_try_init(
            py,
            || -> PyResult<Option<Py<PyAny>>> {
                let resolved = if let Ok(v) =
                    validator_or_type.getattr(intern!(py, "__pydantic_validator__"))
                {
                    v.getattr(intern!(py, "validate_json"))?.unbind()
                } else if let Ok(m) = validator_or_type.getattr(intern!(py, "model_validate_json"))
                {
                    m.unbind()
                } else if let Ok(m) = validator_or_type.getattr(intern!(py, "validate_json")) {
                    m.unbind()
                } else if is_pydantic_schema_type_py(py, validator_or_type)? {
                    let adapter = get_pydantic_type_adapter_py(py, validator_or_type)?;
                    let v = adapter.getattr(intern!(py, "validator"))?;
                    v.getattr(intern!(py, "validate_json"))?.unbind()
                } else {
                    validator_or_type.clone().unbind()
                };
                Ok(Some(resolved))
            },
        )?;
        match opt {
            Some(f) => Ok(f),
            None => Err(pyo3::exceptions::PyValueError::new_err(
                "target type does not expose a pydantic validate_json callable",
            )),
        }
    }

    pub(super) fn get_or_init_pydantic_validate_python(
        &self,
        py: Python<'_>,
        schema_type: &Bound<'_, PyAny>,
    ) -> PyResult<Option<&Py<PyAny>>> {
        let opt = self.pydantic_validate_python.get_or_try_init(
            py,
            || -> PyResult<Option<Py<PyAny>>> {
                if let Ok(v) = schema_type.getattr(intern!(py, "__pydantic_validator__")) {
                    return Ok(v
                        .getattr(intern!(py, "validate_python"))
                        .ok()
                        .map(Bound::unbind));
                }
                Ok(None)
            },
        )?;
        Ok(opt.as_ref())
    }

    pub(super) fn get_or_init_pydantic_list_validate_python(
        &self,
        py: Python<'_>,
        schema_type: &Bound<'_, PyAny>,
    ) -> PyResult<Option<&Py<PyAny>>> {
        if !self.has_pydantic_core_schema {
            return Ok(None);
        }
        let opt = self.pydantic_list_validate_python.get_or_try_init(
            py,
            || -> PyResult<Option<Py<PyAny>>> {
                let Ok(adapter) = get_pydantic_list_adapter_py(py, schema_type) else {
                    return Ok(None);
                };
                let Ok(validator) = adapter.getattr(intern!(py, "validator")) else {
                    return Ok(None);
                };
                Ok(validator
                    .getattr(intern!(py, "validate_python"))
                    .ok()
                    .map(Bound::unbind))
            },
        )?;
        Ok(opt.as_ref())
    }

    pub(super) fn get_or_init_struct_fields<'py>(
        &self,
        py: Python<'py>,
        schema_type: &Bound<'py, PyAny>,
    ) -> PyResult<Bound<'py, PyTuple>> {
        self.struct_fields
            .get_or_try_init(py, || -> PyResult<Py<PyTuple>> {
                let tuple: Bound<'py, PyTuple> = if let Ok(sf) =
                    schema_type.getattr(intern!(py, "__struct_fields__"))
                    && let Ok(t) = sf.cast::<PyTuple>()
                {
                    t.clone()
                } else if let Ok(df) = schema_type.getattr(intern!(py, "__dataclass_fields__"))
                    && let Ok(d) = df.cast::<PyDict>()
                {
                    let keys: Vec<Bound<'py, PyAny>> = d.keys().iter().collect();
                    PyTuple::new(py, keys)?
                } else if let Ok(af) = schema_type.getattr(intern!(py, "__attrs_attrs__"))
                    && let Ok(t) = af.cast::<PyTuple>()
                {
                    let mut names = Vec::with_capacity(t.len());
                    for item in t.iter() {
                        names.push(item.getattr(intern!(py, "name"))?);
                    }
                    PyTuple::new(py, names)?
                } else if let Ok(mf) = schema_type.getattr(intern!(py, "model_fields"))
                    && let Ok(d) = mf.cast::<PyDict>()
                {
                    let keys: Vec<Bound<'py, PyAny>> = d.keys().iter().collect();
                    PyTuple::new(py, keys)?
                } else {
                    PyTuple::empty(py)
                };
                validate_unique_kwnames(&tuple)?;
                Ok(tuple.unbind())
            })
            .map(|t| t.bind(py).clone())
    }
}

#[pyclass(
    frozen,
    immutable_type,
    name = "_CachedCallableBox",
    module = "vertebra._vertebra",
    weakref
)]
pub(super) struct CachedCallableBox {
    inner: RwLock<Option<Arc<TypeDispatchEntry>>>,
}

impl CachedCallableBox {
    #[inline]
    pub(super) fn entry(&self) -> Option<Arc<TypeDispatchEntry>> {
        self.inner.read().ok().and_then(|g| g.clone())
    }
}

#[pymethods]
impl CachedCallableBox {
    fn __traverse__(&self, visit: PyVisit<'_>) -> Result<(), PyTraverseError> {
        // SAFETY: CPython invokes `tp_traverse` only while the current thread is attached to the
        // Python interpreter (holding the GIL or during a stop-the-world GC pause), and
        // `PyOnceLock::get` performs only a pure lock-free read with zero Python API calls.
        let py = unsafe { Python::assume_attached() };
        if let Ok(guard) = self.inner.try_read()
            && let Some(ref entry) = *guard
        {
            visit.call(entry.json_decoder.get(py))?;
            visit.call(entry.msgpack_decoder.get(py))?;
            if let Some(validator) = entry.pydantic_validate_json.get(py) {
                visit.call(validator)?;
            }
            if let Some(validator) = entry.pydantic_validate_python.get(py) {
                visit.call(validator)?;
            }
            if let Some(validator) = entry.pydantic_list_validate_python.get(py) {
                visit.call(validator)?;
            }
            if let Some(decoder) = entry.protobuf_decoder.get(py) {
                visit.call(decoder)?;
            }
            visit.call(entry.struct_fields.get(py))?;
        }
        Ok(())
    }

    pub(super) fn __clear__(&self) {
        let taken = self
            .inner
            .write()
            .unwrap_or_else(PoisonError::into_inner)
            .take();
        drop(taken);
    }
}

struct L1Entry {
    ptr: usize,
    target_ref: Py<PyWeakrefReference>,
    box_ref: Py<PyWeakrefReference>,
}

struct WeakCacheEntry {
    target_ref: Py<PyWeakrefReference>,
    box_ref: Py<PyWeakrefReference>,
}

type L2Shards = [RwLock<FxHashMap<usize, WeakCacheEntry>>; L2_SHARDS];
type UnweakrefableLruDeque = VecDeque<(isize, Py<PyAny>, Py<CachedCallableBox>)>;
type UnweakrefableLruShards = [Mutex<UnweakrefableLruDeque>; UNWEAKREFABLE_SHARDS];

thread_local! {
    static TYPE_DISPATCH_L1: RefCell<[Option<L1Entry>; L1_SIZE]> =
        const { RefCell::new([const { None }; L1_SIZE]) };
}

static TYPE_DISPATCH_L2: OnceLock<L2Shards> = OnceLock::new();
static UNWEAKREFABLE_LRU: OnceLock<UnweakrefableLruShards> = OnceLock::new();

#[inline]
fn l1_index(ptr: usize) -> usize {
    (((ptr as u64).wrapping_mul(0x9E37_79B9_7F4A_7C15u64) >> 57) as usize) & (L1_SIZE - 1)
}

#[inline]
fn l2_shard_index(ptr: usize) -> usize {
    ((ptr >> 4) ^ (ptr >> 12)) & (L2_SHARDS - 1)
}

#[inline]
fn l2_shards() -> &'static L2Shards {
    TYPE_DISPATCH_L2.get_or_init(|| std::array::from_fn(|_| RwLock::new(FxHashMap::default())))
}

#[inline]
fn unweakrefable_shards() -> &'static UnweakrefableLruShards {
    UNWEAKREFABLE_LRU.get_or_init(|| {
        std::array::from_fn(|_| Mutex::new(VecDeque::with_capacity(UNWEAKREFABLE_SHARD_CAP)))
    })
}

#[inline]
pub(super) fn unweakrefable_shard_index(hash: isize) -> usize {
    (hash as usize) & (UNWEAKREFABLE_SHARDS - 1)
}

#[cfg(test)]
pub(super) fn unweakrefable_total_len() -> usize {
    unweakrefable_shards()
        .iter()
        .map(|s| s.lock().unwrap_or_else(PoisonError::into_inner).len())
        .sum()
}

#[inline]
fn populate_l1(
    py: Python<'_>,
    ptr: usize,
    target_ref: &Py<PyWeakrefReference>,
    box_ref: &Py<PyWeakrefReference>,
) {
    let idx = l1_index(ptr);
    let new_entry = L1Entry {
        ptr,
        target_ref: target_ref.clone_ref(py),
        box_ref: box_ref.clone_ref(py),
    };
    let evicted = TYPE_DISPATCH_L1.with(|cell| {
        let Ok(mut table) = cell.try_borrow_mut() else {
            return Some(new_entry);
        };
        table[idx].replace(new_entry)
    });
    drop(evicted);
}

fn try_store_l2_and_l1(
    py: Python<'_>,
    ptr: usize,
    shard_idx: usize,
    target: &Bound<'_, PyAny>,
    boxed: &Py<CachedCallableBox>,
) -> bool {
    let Ok(box_ref) = PyWeakrefReference::new(boxed.bind(py).as_any()) else {
        return false;
    };
    let Ok(cleanup_cb) = PyCFunction::new_closure(py, None, None, move |args, _| {
        let Ok(wref) = args.get_item(0) else {
            return;
        };
        let wref_ptr = wref.as_ptr();
        let removed = if let Ok(mut guard) = l2_shards()[shard_idx].write() {
            let matches_weakref = guard
                .get(&ptr)
                .is_some_and(|entry| entry.target_ref.as_ptr() == wref_ptr);
            if matches_weakref {
                guard.remove(&ptr)
            } else {
                None
            }
        } else {
            None
        };
        drop(removed);
    }) else {
        return false;
    };
    let Ok(target_ref) = PyWeakrefReference::new_with(target, cleanup_cb) else {
        return false;
    };
    if target
        .setattr(intern!(py, "_vertebra_type_dispatch_box"), boxed.bind(py))
        .is_err()
    {
        return false;
    }

    let target_ref_py = target_ref.unbind();
    let box_ref_py = box_ref.unbind();
    populate_l1(py, ptr, &target_ref_py, &box_ref_py);

    let new_entry = WeakCacheEntry {
        target_ref: target_ref_py,
        box_ref: box_ref_py,
    };
    let old_entry = if let Ok(mut guard) = l2_shards()[shard_idx].write() {
        guard.insert(ptr, new_entry)
    } else {
        None
    };
    drop(old_entry);
    true
}

pub(super) fn lookup_or_create_dispatch_box<'py>(
    py: Python<'py>,
    target: &Bound<'py, PyAny>,
) -> PyResult<Bound<'py, CachedCallableBox>> {
    let ptr = target.as_ptr() as usize;
    let l1_idx = l1_index(ptr);

    let l1_upgraded = TYPE_DISPATCH_L1.with(|cell| {
        let Ok(table) = cell.try_borrow() else {
            return None;
        };
        let entry = table[l1_idx].as_ref()?;
        if entry.ptr != ptr {
            return None;
        }
        Some((
            entry.target_ref.bind(py).upgrade(),
            entry.box_ref.bind(py).upgrade(),
        ))
    });
    if let Some((Some(live_target), Some(live_box))) = l1_upgraded
        && live_target.as_ptr() == target.as_ptr()
        && let Ok(box_cell) = live_box.cast_into::<CachedCallableBox>()
        && box_cell.get().entry().is_some()
    {
        return Ok(box_cell);
    }

    let shard_idx = l2_shard_index(ptr);
    let l2_refs = l2_shards()[shard_idx].read().ok().and_then(|guard| {
        let entry = guard.get(&ptr)?;
        Some((entry.target_ref.clone_ref(py), entry.box_ref.clone_ref(py)))
    });
    if let Some((target_ref, box_ref)) = l2_refs
        && let Some(live_target) = target_ref.bind(py).upgrade()
        && live_target.as_ptr() == target.as_ptr()
        && let Some(live_box) = box_ref.bind(py).upgrade()
        && let Ok(box_cell) = live_box.cast_into::<CachedCallableBox>()
        && box_cell.get().entry().is_some()
    {
        populate_l1(py, ptr, &target_ref, &box_ref);
        return Ok(box_cell);
    }

    // SAFETY: `target` is a valid live `PyObject*` bound to `py`. Checking
    // `Py_TYPE(target) == &raw mut PyType_Type` plus heap/mutable flags identifies mutable
    // user-defined types that support `setattr` (L1/L2) without allocating a throwaway weakref,
    // while routing immutable builtins and C-extension types (`dict`, `list`, `int`,
    // `immutable_type`) straight to `UNWEAKREFABLE_LRU`.
    let is_mutable_heap_type = unsafe {
        let raw = target.as_ptr();
        if ffi::Py_TYPE(raw) == &raw mut ffi::PyType_Type {
            let flags = ffi::PyType_GetFlags(raw.cast::<ffi::PyTypeObject>());
            (flags & ffi::Py_TPFLAGS_HEAPTYPE) != 0 && (flags & ffi::Py_TPFLAGS_IMMUTABLETYPE) == 0
        } else {
            false
        }
    };
    let target_hash = if is_mutable_heap_type {
        None
    } else {
        target.hash().ok()
    };

    if let Some(h) = target_hash {
        let lru_shard = &unweakrefable_shards()[unweakrefable_shard_index(h)];
        let candidates: Vec<(Py<PyAny>, Py<CachedCallableBox>)> = lru_shard
            .lock()
            .ok()
            .map(|deque| {
                let mut matched = Vec::new();
                for (eh, ek, eb) in deque.iter().rev() {
                    if *eh == h {
                        matched.push((ek.clone_ref(py), eb.clone_ref(py)));
                    }
                }
                matched
            })
            .unwrap_or_default();

        for (cand_key, cand_box) in &candidates {
            // SAFETY: `py` witnesses the attached thread state, both `cand_key` and `target` are
            // live `PyObject*` references, and the LRU shard mutex is NOT held here so arbitrary
            // Python `__eq__` implementations may safely re-enter `msgspec_bridge`.
            let cmp = unsafe {
                ffi::PyObject_RichCompareBool(cand_key.as_ptr(), target.as_ptr(), ffi::Py_EQ)
            };
            if cmp < 0 {
                let err = PyErr::fetch(py);
                drop(candidates);
                return Err(err);
            }
            if cmp == 1 && cand_box.get().entry().is_some() {
                let matched_key_ptr = cand_key.as_ptr();
                if let Ok(mut deque) = lru_shard.lock()
                    && let Some(pos) = deque
                        .iter()
                        .position(|(eh, ek, _)| *eh == h && ek.as_ptr() == matched_key_ptr)
                    && pos + 1 < deque.len()
                    && let Some(item) = deque.remove(pos)
                {
                    deque.push_back(item);
                }
                let result = cand_box.clone_ref(py).into_bound(py);
                drop(candidates);
                return Ok(result);
            }
        }
        drop(candidates);
    }

    let entry = Arc::new(TypeDispatchEntry::classify(py, target)?);
    let boxed = Py::new(
        py,
        CachedCallableBox {
            inner: RwLock::new(Some(entry)),
        },
    )?;

    if try_store_l2_and_l1(py, ptr, shard_idx, target, &boxed) {
        return Ok(boxed.into_bound(py));
    }

    if let Some(h) = target_hash.or_else(|| target.hash().ok()) {
        let lru_shard = &unweakrefable_shards()[unweakrefable_shard_index(h)];
        let ptr_raw = target.as_ptr();
        let new_item = (h, target.clone().unbind(), boxed.clone_ref(py));
        let (replaced, evicted) = if let Ok(mut deque) = lru_shard.lock() {
            let replaced = deque
                .iter()
                .position(|(eh, ek, _)| *eh == h && ek.as_ptr() == ptr_raw)
                .and_then(|pos| deque.remove(pos));
            deque.push_back(new_item);
            let evicted = if deque.len() > UNWEAKREFABLE_SHARD_CAP {
                deque.pop_front()
            } else {
                None
            };
            (replaced, evicted)
        } else {
            (Some(new_item), None)
        };
        drop(replaced);
        drop(evicted);
    }

    Ok(boxed.into_bound(py))
}

#[inline]
pub(super) fn lookup_dispatch_entry(
    py: Python<'_>,
    target: &Bound<'_, PyAny>,
) -> PyResult<Arc<TypeDispatchEntry>> {
    let boxed = lookup_or_create_dispatch_box(py, target)?;
    if let Some(entry) = boxed.get().entry() {
        return Ok(entry);
    }
    Ok(Arc::new(TypeDispatchEntry::classify(py, target)?))
}

pub(super) fn resolve_loaded_type<'py>(
    py: Python<'py>,
    slot: &'static PyOnceLock<Py<PyType>>,
    module_name: &str,
    attr_name: &str,
) -> Option<&'static Py<PyType>> {
    if let Some(ty) = slot.get(py) {
        return Some(ty);
    }
    // SAFETY: `py` witnesses the attached thread state; `PyImport_GetModuleDict` returns a
    // borrowed `PyDict*` for `sys.modules`, and `dict_get_item_ref` never triggers imports.
    let mod_ptr = unsafe {
        let sys_modules = ffi::PyImport_GetModuleDict();
        if sys_modules.is_null() {
            return None;
        }
        let mod_str = PyString::intern(py, module_name);
        match dict_get_item_ref(py, sys_modules, mod_str.as_ptr()) {
            Ok(Some(ptr_val)) => ptr_val,
            Ok(None) => return None,
            Err(_) => {
                ffi::PyErr_Clear();
                return None;
            }
        }
    };
    // SAFETY: `mod_ptr` is a non-null freshly owned `PyObject*` from `dict_get_item_ref`.
    let mod_bound = unsafe { Bound::from_owned_ptr(py, mod_ptr) };
    let Ok(attr) = mod_bound.getattr(attr_name) else {
        return None;
    };
    let Ok(ty) = attr.cast_into::<PyType>() else {
        return None;
    };
    let _ = slot.set(py, ty.unbind());
    slot.get(py)
}

#[inline]
pub(super) fn get_sqlalchemy_base_row_type(py: Python<'_>) -> Option<&'static Py<PyType>> {
    resolve_loaded_type(py, &SQLALCHEMY_BASE_ROW, "sqlalchemy.engine.row", "BaseRow")
}

#[inline]
pub(super) fn hash_kwnames_tuple(py: Python<'_>, kwnames: &Bound<'_, PyTuple>) -> PyResult<u64> {
    let n = kwnames.len();
    let kwnames_ptr = kwnames.as_ptr();
    let mut h: u64 = 0xcbf2_9ce4_8422_2325;
    for i in 0..n {
        // SAFETY: `i < n` is in bounds of live `PyTuple` `kwnames`.
        let item_ptr = unsafe { ffi::PyTuple_GET_ITEM(kwnames_ptr, i as ffi::Py_ssize_t) };
        // SAFETY: `py` witnesses the attached GIL and `item_ptr` is a non-null borrowed `PyObject*` inside live `kwnames`.
        let item = unsafe { Bound::from_borrowed_ptr(py, item_ptr) };
        let s = item
            .cast::<PyString>()
            .map_err(|_| PyTypeError::new_err("keywords must be strings"))?
            .to_str()?;
        for &b in s.as_bytes() {
            h ^= u64::from(b);
            h = h.wrapping_mul(0x0000_0100_0000_01b3);
        }
        h ^= 0xff;
        h = h.wrapping_mul(0x0000_0100_0000_01b3);
    }
    Ok(h)
}

fn kwnames_match_cached(py: Python<'_>, kwnames: &Bound<'_, PyTuple>, cached: &[Box<str>]) -> bool {
    if kwnames.len() != cached.len() {
        return false;
    }
    let kwnames_ptr = kwnames.as_ptr();
    for (i, expected) in cached.iter().enumerate() {
        // SAFETY: `i < kwnames.len()` is in bounds of live `PyTuple` `kwnames`.
        let item_ptr = unsafe { ffi::PyTuple_GET_ITEM(kwnames_ptr, i as ffi::Py_ssize_t) };
        // SAFETY: `py` witnesses the attached GIL and `item_ptr` is a borrowed element of live `kwnames`.
        if unsafe { ffi::PyUnicode_Check(item_ptr) == 0 } {
            return false;
        }
        // SAFETY: `PyUnicode_Check(item_ptr) != 0` was just verified.
        let s = unsafe { Bound::from_borrowed_ptr(py, item_ptr).cast_into_unchecked::<PyString>() };
        if s.to_str().ok() != Some(expected.as_ref()) {
            return false;
        }
    }
    true
}

pub(super) fn build_column_permutation_plan(
    py: Python<'_>,
    entry: &TypeDispatchEntry,
    schema_type: &Bound<'_, PyAny>,
    kwnames: &Bound<'_, PyTuple>,
) -> ColumnPermutationPlan {
    if !entry.positional_safe || kwnames.is_empty() {
        return ColumnPermutationPlan::Keywords;
    }
    let Ok(struct_fields) = entry.get_or_init_struct_fields(py, schema_type) else {
        return ColumnPermutationPlan::Keywords;
    };
    let col_count = kwnames.len();
    let field_count = struct_fields.len();
    if col_count > field_count {
        return ColumnPermutationPlan::Keywords;
    }

    let kwnames_ptr = kwnames.as_ptr();
    let fields_ptr = struct_fields.as_ptr();

    // Fast pointer-identity check avoids hashing or locking on the common case.
    let mut all_ptr_eq = true;
    // SAFETY: `col_count <= field_count` for live `PyTuple` instances `kwnames` and `struct_fields`.
    unsafe {
        for col_idx in 0..col_count {
            if ffi::PyTuple_GET_ITEM(kwnames_ptr, col_idx as ffi::Py_ssize_t)
                != ffi::PyTuple_GET_ITEM(fields_ptr, col_idx as ffi::Py_ssize_t)
            {
                all_ptr_eq = false;
                break;
            }
        }
    }
    if all_ptr_eq {
        return ColumnPermutationPlan::Identity(col_count);
    }

    let kw_hash = hash_kwnames_tuple(py, kwnames).ok();
    if let Some(h) = kw_hash
        && let Ok(cache) = entry.perm_plan_cache.read()
        && let Some((_, _, plan)) = cache
            .iter()
            .find(|(ch, names, _)| *ch == h && kwnames_match_cached(py, kwnames, names))
    {
        return plan.clone();
    }

    let computed = compute_column_permutation_plan(py, &struct_fields, kwnames);
    if let Some(h) = kw_hash {
        let names_opt: Option<Box<[Box<str>]>> = (0..col_count)
            .map(|i| {
                kwnames
                    .get_item(i)
                    .ok()
                    .and_then(|o| o.cast_into::<PyString>().ok())
                    .and_then(|s| s.to_str().ok().map(Box::<str>::from))
            })
            .collect();
        if let Some(names) = names_opt
            && let Ok(mut cache) = entry.perm_plan_cache.write()
        {
            if let Some(existing) = cache
                .iter_mut()
                .find(|(ch, cn, _)| *ch == h && cn.as_ref() == names.as_ref())
            {
                existing.2 = computed.clone();
            } else {
                if cache.len() >= PERM_PLAN_CACHE_CAP {
                    cache.remove(0);
                }
                cache.push((h, names, computed.clone()));
            }
        }
    }
    computed
}

fn compute_column_permutation_plan(
    py: Python<'_>,
    struct_fields: &Bound<'_, PyTuple>,
    kwnames: &Bound<'_, PyTuple>,
) -> ColumnPermutationPlan {
    let col_count = kwnames.len();
    let kwnames_ptr = kwnames.as_ptr();
    let fields_ptr = struct_fields.as_ptr();

    // SAFETY: `py` witnesses the attached thread state; `kwnames` and `struct_fields` are live
    // `PyTuple` instances with `col_count <= field_count`, so `PyTuple_GET_ITEM` reads in-bounds
    // borrowed pointers, and `PyUnicode_Check` guards `cast_into_unchecked::<PyString>()`.
    unsafe {
        let mut first_mismatch: Option<usize> = None;
        for col_idx in 0..col_count {
            let col_ptr = ffi::PyTuple_GET_ITEM(kwnames_ptr, col_idx as ffi::Py_ssize_t);
            let field_ptr = ffi::PyTuple_GET_ITEM(fields_ptr, col_idx as ffi::Py_ssize_t);
            if col_ptr == field_ptr {
                continue;
            }
            if ffi::PyUnicode_Check(col_ptr) == 0 || ffi::PyUnicode_Check(field_ptr) == 0 {
                return ColumnPermutationPlan::Keywords;
            }
            let col_bound = Bound::from_borrowed_ptr(py, col_ptr).cast_into_unchecked::<PyString>();
            let Ok(col_str) = col_bound.to_str() else {
                return ColumnPermutationPlan::Keywords;
            };
            let field_bound =
                Bound::from_borrowed_ptr(py, field_ptr).cast_into_unchecked::<PyString>();
            if field_bound.to_str().ok() == Some(col_str) {
                continue;
            }
            first_mismatch = Some(col_idx);
            break;
        }

        let Some(start) = first_mismatch else {
            return ColumnPermutationPlan::Identity(col_count);
        };

        let mut perm = vec![usize::MAX; col_count];
        for (i, slot) in perm.iter_mut().take(start).enumerate() {
            *slot = i;
        }

        for col_idx in start..col_count {
            let col_ptr = ffi::PyTuple_GET_ITEM(kwnames_ptr, col_idx as ffi::Py_ssize_t);
            let mut found_dst: Option<usize> = None;

            for dst in 0..col_count {
                let field_ptr = ffi::PyTuple_GET_ITEM(fields_ptr, dst as ffi::Py_ssize_t);
                if col_ptr == field_ptr {
                    found_dst = Some(dst);
                    break;
                }
            }

            if found_dst.is_none() {
                if ffi::PyUnicode_Check(col_ptr) == 0 {
                    return ColumnPermutationPlan::Keywords;
                }
                let col_bound =
                    Bound::from_borrowed_ptr(py, col_ptr).cast_into_unchecked::<PyString>();
                let Ok(col_str) = col_bound.to_str() else {
                    return ColumnPermutationPlan::Keywords;
                };
                for dst in 0..col_count {
                    let field_ptr = ffi::PyTuple_GET_ITEM(fields_ptr, dst as ffi::Py_ssize_t);
                    if ffi::PyUnicode_Check(field_ptr) == 0 {
                        return ColumnPermutationPlan::Keywords;
                    }
                    let field_bound =
                        Bound::from_borrowed_ptr(py, field_ptr).cast_into_unchecked::<PyString>();
                    if field_bound.to_str().ok() == Some(col_str) {
                        found_dst = Some(dst);
                        break;
                    }
                }
            }

            let Some(dst) = found_dst else {
                return ColumnPermutationPlan::Keywords;
            };
            if perm[dst] != usize::MAX {
                return ColumnPermutationPlan::Keywords;
            }
            perm[dst] = col_idx;
        }

        ColumnPermutationPlan::Permuted(Arc::from(perm))
    }
}

/// Vectorcall requires unique string keywords. Borrow the tuple entries once per batch.
pub(super) fn validate_unique_kwnames(kwnames: &Bound<'_, PyTuple>) -> PyResult<()> {
    let names = kwnames.as_slice();
    let mut short = [""; 32];
    let mut long = (names.len() > short.len()).then(|| HashSet::with_capacity(names.len()));
    for (i, key) in names.iter().enumerate() {
        let name = key
            .cast::<PyString>()
            .map_err(|_| PyTypeError::new_err("keywords must be strings"))?
            .to_str()?;
        let duplicate = if let Some(seen) = &mut long {
            !seen.insert(name)
        } else {
            short[i] = name;
            short[..i].contains(&name)
        };
        if duplicate {
            return Err(PyTypeError::new_err(format!(
                "got multiple values for keyword argument '{name}'"
            )));
        }
    }
    Ok(())
}

pub(super) fn normalize_columns_tuple_with_entry<'py>(
    py: Python<'py>,
    columns: Option<&Bound<'py, PyAny>>,
    schema_type: &Bound<'py, PyAny>,
    entry: &TypeDispatchEntry,
) -> PyResult<Bound<'py, PyTuple>> {
    if let Some(cols) = columns
        && !cols.is_none()
    {
        if let Ok(t) = cols.cast::<PyTuple>() {
            return Ok(t.clone());
        }
        if let Ok(l) = cols.cast::<PyList>() {
            return Ok(l.to_tuple());
        }
        let mut items = Vec::new();
        for item in cols.try_iter()? {
            let s = item?;
            let interned = PyString::intern(py, s.extract::<&str>()?);
            items.push(interned.into_any());
        }
        return PyTuple::new(py, items);
    }
    entry.get_or_init_struct_fields(py, schema_type)
}
