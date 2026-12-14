//! Zero-copy C-API `msgspec`, `pydantic-core`, gRPC LPM, and `PyObject_Vectorcall` bridge.
//!
//! Eliminates intermediate `PyBytes` and `PyDict` allocations when decoding
//! HTTP or gRPC 5-byte Length-Prefixed Message (LPM) request bodies or hydrating
//! database/ORM rows into `msgspec.Struct`, `pydantic.BaseModel`, `@dataclass`,
//! `attrs`, and Protobuf message types.

use std::cell::RefCell;
use std::collections::{HashMap, HashSet, VecDeque};
use std::ptr;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, OnceLock, RwLock};

use pyo3::exceptions::{PyTypeError, PyValueError};
use pyo3::ffi;
use pyo3::intern;
use pyo3::prelude::*;
use pyo3::pyclass::{PyTraverseError, PyVisit};
use pyo3::sync::PyOnceLock;
use pyo3::types::{
    PyByteArray, PyBytes, PyCFunction, PyDict, PyList, PyMemoryView, PySlice, PyString, PyTuple,
    PyType, PyWeakrefMethods, PyWeakrefReference,
};

/// Length of the gRPC 5-byte Length-Prefixed Message (LPM) header.
pub use vertebra_core::grpc::GRPC_HEADER_LEN as GRPC_LPM_HEADER_LEN;

static MSGSPEC_JSON_DECODE: PyOnceLock<Py<PyAny>> = PyOnceLock::new();
static MSGSPEC_MSGPACK_DECODE: PyOnceLock<Py<PyAny>> = PyOnceLock::new();
static MSGSPEC_JSON_DECODER: PyOnceLock<Py<PyAny>> = PyOnceLock::new();
static MSGSPEC_MSGPACK_DECODER: PyOnceLock<Py<PyAny>> = PyOnceLock::new();
static MSGSPEC_STRUCT_TYPE: PyOnceLock<Option<Py<PyType>>> = PyOnceLock::new();
static SQLALCHEMY_BASE_ROW: PyOnceLock<Py<PyType>> = PyOnceLock::new();
static PYDANTIC_IS_SCHEMA_TYPE: PyOnceLock<Py<PyAny>> = PyOnceLock::new();
static PYDANTIC_GET_TYPE_ADAPTER: PyOnceLock<Py<PyAny>> = PyOnceLock::new();
static PYDANTIC_GET_LIST_ADAPTER: PyOnceLock<Py<PyAny>> = PyOnceLock::new();
static DATACLASSES_FIELD_SENTINEL: PyOnceLock<Py<PyAny>> = PyOnceLock::new();
static COLLECTIONS_ABC_MAPPING: PyOnceLock<Option<Py<PyType>>> = PyOnceLock::new();
static SA_INSTRUMENTED_ATTR: PyOnceLock<Py<PyType>> = PyOnceLock::new();
static SA_COLUMN_PROPERTY: PyOnceLock<Py<PyType>> = PyOnceLock::new();
static SA_RELATIONSHIP_PROPERTY: PyOnceLock<Py<PyType>> = PyOnceLock::new();
static DJANGO_DEFERRED_ATTR: PyOnceLock<Py<PyType>> = PyOnceLock::new();
static DJANGO_FWD_MANY_TO_ONE: PyOnceLock<Py<PyType>> = PyOnceLock::new();
static DJANGO_REV_ONE_TO_ONE: PyOnceLock<Py<PyType>> = PyOnceLock::new();
static DJANGO_REV_MANY_TO_ONE: PyOnceLock<Py<PyType>> = PyOnceLock::new();
static DJANGO_MANY_TO_MANY: PyOnceLock<Py<PyType>> = PyOnceLock::new();

const L1_SIZE: usize = 128;
const L2_SHARDS: usize = 16;
const UNWEAKREFABLE_LRU_CAP: usize = 256;
const ORM_PLAN_SHARDS: usize = 16;
const ORM_PLAN_SHARD_CAP: usize = 64;

/// Unified type classification for fast gRPC, HTTP, and row-hydration dispatch.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub(crate) enum DispatchKind {
    Msgspec,
    Pydantic,
    Protobuf,
    Generic,
}

struct TypeDispatchEntry {
    kind: DispatchKind,
    positional_safe: bool,
    has_pydantic_core_schema: bool,
    json_decoder: PyOnceLock<Py<PyAny>>,
    msgpack_decoder: PyOnceLock<Py<PyAny>>,
    pydantic_validate_json: PyOnceLock<Option<Py<PyAny>>>,
    pydantic_validate_python: PyOnceLock<Option<Py<PyAny>>>,
    pydantic_list_validate_python: PyOnceLock<Option<Py<PyAny>>>,
    protobuf_decoder: PyOnceLock<Option<Py<PyAny>>>,
    struct_fields: PyOnceLock<Py<PyTuple>>,
    pydantic_accepts_memoryview: AtomicBool,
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

fn is_pydantic_schema_type_py(py: Python<'_>, target_type: &Bound<'_, PyAny>) -> PyResult<bool> {
    let fn_obj = PYDANTIC_IS_SCHEMA_TYPE
        .get_or_try_init(py, || -> PyResult<Py<PyAny>> {
            let m = py.import("vertebra.utils.serializers._pydantic")?;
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
            let m = py.import("vertebra.utils.serializers._pydantic")?;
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
            let m = py.import("vertebra.utils.serializers._pydantic")?;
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
    fn classify(py: Python<'_>, target_type: &Bound<'_, PyAny>) -> PyResult<Self> {
        let json_decoder = PyOnceLock::new();
        let msgpack_decoder = PyOnceLock::new();
        let pydantic_validate_json = PyOnceLock::new();
        let pydantic_validate_python = PyOnceLock::new();
        let pydantic_list_validate_python = PyOnceLock::new();
        let protobuf_decoder = PyOnceLock::new();
        let struct_fields = PyOnceLock::new();

        if is_msgspec_struct_type(py, target_type) {
            let fields_len = if let Ok(sf) = target_type.getattr(intern!(py, "__struct_fields__"))
                && let Ok(t) = sf.cast::<PyTuple>()
            {
                let len = t.len();
                let _ = struct_fields.set(py, t.clone().unbind());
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
            let proto = target_type
                .getattr(intern!(py, "FromString"))
                .or_else(|_| target_type.getattr(intern!(py, "from_bytes")))
                .ok()
                .map(Bound::unbind);
            let _ = protobuf_decoder.set(py, proto);
            let _ = pydantic_validate_python.set(py, None);
            let _ = pydantic_list_validate_python.set(py, None);
            return Ok(Self {
                kind: DispatchKind::Msgspec,
                positional_safe: !kw_only,
                has_pydantic_core_schema: false,
                json_decoder,
                msgpack_decoder,
                pydantic_validate_json,
                pydantic_validate_python,
                pydantic_list_validate_python,
                protobuf_decoder,
                struct_fields,
                pydantic_accepts_memoryview: AtomicBool::new(true),
            });
        }

        if let Ok(from_string) = target_type.getattr(intern!(py, "FromString")) {
            let _ = protobuf_decoder.set(py, Some(from_string.unbind()));
            let _ = pydantic_validate_python.set(py, None);
            let _ = pydantic_list_validate_python.set(py, None);
            return Ok(Self {
                kind: DispatchKind::Protobuf,
                positional_safe: false,
                has_pydantic_core_schema: false,
                json_decoder,
                msgpack_decoder,
                pydantic_validate_json,
                pydantic_validate_python,
                pydantic_list_validate_python,
                protobuf_decoder,
                struct_fields,
                pydantic_accepts_memoryview: AtomicBool::new(true),
            });
        }

        if let Ok(validator) = target_type.getattr(intern!(py, "__pydantic_validator__")) {
            let has_core_schema = target_type
                .hasattr(intern!(py, "__pydantic_core_schema__"))
                .unwrap_or(false)
                || target_type
                    .hasattr(intern!(py, "__get_pydantic_core_schema__"))
                    .unwrap_or(false);
            let val_json = validator
                .getattr(intern!(py, "validate_json"))
                .ok()
                .map(Bound::unbind);
            let val_py = validator
                .getattr(intern!(py, "validate_python"))
                .ok()
                .map(Bound::unbind);
            if val_json.is_some() {
                let _ = pydantic_validate_json.set(py, val_json);
            }
            let _ = pydantic_validate_python.set(py, val_py);
            if !has_core_schema {
                let _ = pydantic_list_validate_python.set(py, None);
            }
            let _ = protobuf_decoder.set(py, None);
            return Ok(Self {
                kind: DispatchKind::Pydantic,
                positional_safe: false,
                has_pydantic_core_schema: has_core_schema,
                json_decoder,
                msgpack_decoder,
                pydantic_validate_json,
                pydantic_validate_python,
                pydantic_list_validate_python,
                protobuf_decoder,
                struct_fields,
                pydantic_accepts_memoryview: AtomicBool::new(true),
            });
        }

        if let Ok(model_val_json) = target_type.getattr(intern!(py, "model_validate_json")) {
            let _ = pydantic_validate_json.set(py, Some(model_val_json.unbind()));
            let _ = pydantic_validate_python.set(py, None);
            let _ = pydantic_list_validate_python.set(py, None);
            let _ = protobuf_decoder.set(py, None);
            return Ok(Self {
                kind: DispatchKind::Pydantic,
                positional_safe: false,
                has_pydantic_core_schema: false,
                json_decoder,
                msgpack_decoder,
                pydantic_validate_json,
                pydantic_validate_python,
                pydantic_list_validate_python,
                protobuf_decoder,
                struct_fields,
                pydantic_accepts_memoryview: AtomicBool::new(true),
            });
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
            let val_json = validator
                .getattr(intern!(py, "validate_json"))
                .ok()
                .map(Bound::unbind);
            let val_py = validator
                .getattr(intern!(py, "validate_python"))
                .ok()
                .map(Bound::unbind);
            if val_json.is_some() {
                let _ = pydantic_validate_json.set(py, val_json);
            }
            let _ = pydantic_validate_python.set(py, val_py);
            let _ = protobuf_decoder.set(py, None);
            return Ok(Self {
                kind: DispatchKind::Pydantic,
                positional_safe: false,
                has_pydantic_core_schema: true,
                json_decoder,
                msgpack_decoder,
                pydantic_validate_json,
                pydantic_validate_python,
                pydantic_list_validate_python,
                protobuf_decoder,
                struct_fields,
                pydantic_accepts_memoryview: AtomicBool::new(true),
            });
        }

        if !is_python_int_subtype(target_type)
            && let Ok(from_bytes) = target_type.getattr(intern!(py, "from_bytes"))
        {
            let _ = protobuf_decoder.set(py, Some(from_bytes.unbind()));
            let _ = pydantic_validate_python.set(py, None);
            let _ = pydantic_list_validate_python.set(py, None);
            return Ok(Self {
                kind: DispatchKind::Protobuf,
                positional_safe: false,
                has_pydantic_core_schema: false,
                json_decoder,
                msgpack_decoder,
                pydantic_validate_json,
                pydantic_validate_python,
                pydantic_list_validate_python,
                protobuf_decoder,
                struct_fields,
                pydantic_accepts_memoryview: AtomicBool::new(true),
            });
        }

        if let Ok(df) = target_type.getattr(intern!(py, "__dataclass_fields__"))
            && let Ok(df_dict) = df.cast::<PyDict>()
            && let Ok(params) = target_type.getattr(intern!(py, "__dataclass_params__"))
        {
            let positional_safe =
                is_safe_positional_dataclass(py, target_type, df_dict, &params, &struct_fields);
            let _ = protobuf_decoder.set(py, None);
            let _ = pydantic_validate_python.set(py, None);
            let _ = pydantic_list_validate_python.set(py, None);
            return Ok(Self {
                kind: DispatchKind::Generic,
                positional_safe,
                has_pydantic_core_schema: false,
                json_decoder,
                msgpack_decoder,
                pydantic_validate_json,
                pydantic_validate_python,
                pydantic_list_validate_python,
                protobuf_decoder,
                struct_fields,
                pydantic_accepts_memoryview: AtomicBool::new(true),
            });
        }

        if let Ok(af) = target_type.getattr(intern!(py, "__attrs_attrs__"))
            && let Ok(af_tuple) = af.cast::<PyTuple>()
        {
            let positional_safe =
                is_safe_positional_attrs(py, target_type, af_tuple, &struct_fields);
            let _ = protobuf_decoder.set(py, None);
            let _ = pydantic_validate_python.set(py, None);
            let _ = pydantic_list_validate_python.set(py, None);
            return Ok(Self {
                kind: DispatchKind::Generic,
                positional_safe,
                has_pydantic_core_schema: false,
                json_decoder,
                msgpack_decoder,
                pydantic_validate_json,
                pydantic_validate_python,
                pydantic_list_validate_python,
                protobuf_decoder,
                struct_fields,
                pydantic_accepts_memoryview: AtomicBool::new(true),
            });
        }

        let _ = protobuf_decoder.set(py, None);
        let _ = pydantic_validate_python.set(py, None);
        let _ = pydantic_list_validate_python.set(py, None);
        Ok(Self {
            kind: DispatchKind::Generic,
            positional_safe: false,
            has_pydantic_core_schema: false,
            json_decoder,
            msgpack_decoder,
            pydantic_validate_json,
            pydantic_validate_python,
            pydantic_list_validate_python,
            protobuf_decoder,
            struct_fields,
            pydantic_accepts_memoryview: AtomicBool::new(true),
        })
    }

    fn get_or_init_msgspec_decoder(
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

    fn get_or_init_pydantic_validate_json(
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
            None => Err(PyValueError::new_err(
                "target type does not expose a pydantic validate_json callable",
            )),
        }
    }

    fn get_or_init_pydantic_validate_python(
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

    fn get_or_init_pydantic_list_validate_python(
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

    fn get_or_init_struct_fields<'py>(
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
struct CachedCallableBox {
    entry: TypeDispatchEntry,
}

#[pymethods]
impl CachedCallableBox {
    fn __traverse__(&self, visit: PyVisit<'_>) -> Result<(), PyTraverseError> {
        // SAFETY: CPython invokes `tp_traverse` only while the current thread is attached to the
        // Python interpreter (holding the GIL or during a stop-the-world GC pause), and
        // `PyOnceLock::get` performs only a pure lock-free read with zero Python API calls.
        let py = unsafe { Python::assume_attached() };
        visit.call(self.entry.json_decoder.get(py))?;
        visit.call(self.entry.msgpack_decoder.get(py))?;
        if let Some(validator) = self.entry.pydantic_validate_json.get(py) {
            visit.call(validator)?;
        }
        if let Some(validator) = self.entry.pydantic_validate_python.get(py) {
            visit.call(validator)?;
        }
        if let Some(validator) = self.entry.pydantic_list_validate_python.get(py) {
            visit.call(validator)?;
        }
        if let Some(decoder) = self.entry.protobuf_decoder.get(py) {
            visit.call(decoder)?;
        }
        visit.call(self.entry.struct_fields.get(py))?;
        Ok(())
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

type L2Shards = [RwLock<HashMap<usize, WeakCacheEntry>>; L2_SHARDS];
type UnweakrefableLruDeque = VecDeque<(isize, Py<PyAny>, Py<CachedCallableBox>)>;

thread_local! {
    static TYPE_DISPATCH_L1: RefCell<[Option<L1Entry>; L1_SIZE]> =
        const { RefCell::new([const { None }; L1_SIZE]) };
}

static TYPE_DISPATCH_L2: OnceLock<L2Shards> = OnceLock::new();
static UNWEAKREFABLE_LRU: OnceLock<Mutex<UnweakrefableLruDeque>> = OnceLock::new();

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
    TYPE_DISPATCH_L2
        .get_or_init(|| std::array::from_fn(|_| RwLock::new(HashMap::with_capacity(16))))
}

#[inline]
fn unweakrefable_lru() -> &'static Mutex<UnweakrefableLruDeque> {
    UNWEAKREFABLE_LRU.get_or_init(|| Mutex::new(VecDeque::with_capacity(UNWEAKREFABLE_LRU_CAP)))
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

fn lookup_or_create_dispatch_box<'py>(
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
    {
        populate_l1(py, ptr, &target_ref, &box_ref);
        return Ok(box_cell);
    }

    let target_hash = target.hash().ok();
    if let Some(h) = target_hash {
        let candidates: Vec<(Py<PyAny>, Py<CachedCallableBox>)> = unweakrefable_lru()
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
            // live `PyObject*` references, and `UNWEAKREFABLE_LRU`'s mutex is NOT held here so
            // arbitrary Python `__eq__` implementations may safely re-enter `msgspec_bridge`.
            let cmp = unsafe {
                ffi::PyObject_RichCompareBool(cand_key.as_ptr(), target.as_ptr(), ffi::Py_EQ)
            };
            if cmp < 0 {
                let err = PyErr::fetch(py);
                drop(candidates);
                return Err(err);
            }
            if cmp == 1 {
                let matched_key_ptr = cand_key.as_ptr();
                if let Ok(mut deque) = unweakrefable_lru().lock()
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

    let entry = TypeDispatchEntry::classify(py, target)?;
    let boxed = Py::new(py, CachedCallableBox { entry })?;

    if try_store_l2_and_l1(py, ptr, shard_idx, target, &boxed) {
        return Ok(boxed.into_bound(py));
    }

    if let Some(h) = target_hash {
        let ptr_raw = target.as_ptr();
        let new_item = (h, target.clone().unbind(), boxed.clone_ref(py));
        let (replaced, evicted) = if let Ok(mut deque) = unweakrefable_lru().lock() {
            let replaced = deque
                .iter()
                .position(|(eh, ek, _)| *eh == h && ek.as_ptr() == ptr_raw)
                .and_then(|pos| deque.remove(pos));
            deque.push_back(new_item);
            let evicted = if deque.len() > UNWEAKREFABLE_LRU_CAP {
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
fn is_msgpack_format(format: &str) -> bool {
    format.eq_ignore_ascii_case("msgpack") || format.contains("msgpack")
}

#[inline]
fn is_proto_format(format: &str) -> bool {
    format.eq_ignore_ascii_case("proto")
        || format.eq_ignore_ascii_case("protobuf")
        || format.contains("+proto")
}

#[inline]
fn get_msgspec_decode_fn<'py>(
    py: Python<'py>,
    is_msgpack: bool,
) -> PyResult<&'py Bound<'py, PyAny>> {
    if is_msgpack {
        MSGSPEC_MSGPACK_DECODE
            .get_or_try_init(py, || {
                let m = py.import("msgspec.msgpack")?;
                Ok(m.getattr(intern!(py, "decode"))?.unbind())
            })
            .map(|f| f.bind(py))
    } else {
        MSGSPEC_JSON_DECODE
            .get_or_try_init(py, || {
                let m = py.import("msgspec.json")?;
                Ok(m.getattr(intern!(py, "decode"))?.unbind())
            })
            .map(|f| f.bind(py))
    }
}

/// Every view passed to Python must retain its exporter. A decoder can return
/// the view, keep a slice or include it in an exception traceback.
pub fn decode_with_from_buffer<'py>(
    owner: &Bound<'py, PyAny>,
    decoder: &Bound<'py, PyAny>,
) -> PyResult<Bound<'py, PyAny>> {
    decoder.call1((PyMemoryView::from(owner)?,))
}

pub fn decode_msgspec_from_buffer<'py>(
    owner: &Bound<'py, PyAny>,
    target_type: Option<&Bound<'py, PyAny>>,
    format: &str,
) -> PyResult<Bound<'py, PyAny>> {
    let py = owner.py();
    let is_msgpack = is_msgpack_format(format);
    if let Some(ty) = target_type.filter(|ty| !ty.is_none()) {
        let dispatch_box = lookup_or_create_dispatch_box(py, ty)?;
        let decoder = dispatch_box
            .get()
            .entry
            .get_or_init_msgspec_decoder(py, ty, is_msgpack)?;
        return decode_with_from_buffer(owner, decoder.bind(py));
    }
    decode_with_from_buffer(owner, get_msgspec_decode_fn(py, is_msgpack)?)
}

#[cfg(test)]
fn decode_msgspec_from_slice<'py>(
    py: Python<'py>,
    slice: &[u8],
    target_type: Option<&Bound<'py, PyAny>>,
    format: &str,
) -> PyResult<Bound<'py, PyAny>> {
    decode_msgspec_from_buffer(PyBytes::new(py, slice).as_any(), target_type, format)
}

fn decode_pydantic_with_entry<'py>(
    entry: &TypeDispatchEntry,
    validator: &Bound<'py, PyAny>,
    raw: &[u8],
    view: impl FnOnce() -> PyResult<Bound<'py, PyAny>>,
) -> PyResult<Bound<'py, PyAny>> {
    let py = validator.py();
    let accepts_view = &entry.pydantic_accepts_memoryview;
    if accepts_view.load(Ordering::Relaxed) {
        match validator.call1((view()?,)) {
            Ok(result) => return Ok(result),
            Err(err) if err.is_instance_of::<PyTypeError>(py) => {
                accepts_view.store(false, Ordering::Relaxed);
            }
            Err(err) if err.is_instance_of::<PyValueError>(py) => {
                // pydantic-core reports unsupported input and malformed JSON
                // with the same exception type. Cache only a successful retry.
                let result = validator.call1((PyBytes::new(py, raw),))?;
                accepts_view.store(false, Ordering::Relaxed);
                return Ok(result);
            }
            Err(err) => return Err(err),
        }
    }
    validator.call1((PyBytes::new(py, raw),))
}

pub fn decode_pydantic_from_buffer<'py>(
    owner: &Bound<'py, PyAny>,
    validator_or_type: &Bound<'py, PyAny>,
    raw: &[u8],
) -> PyResult<Bound<'py, PyAny>> {
    let py = owner.py();
    let dispatch_box = lookup_or_create_dispatch_box(py, validator_or_type)?;
    let entry = &dispatch_box.get().entry;
    let validator = entry
        .get_or_init_pydantic_validate_json(py, validator_or_type)?
        .bind(py);
    if owner.is_instance_of::<PyBytes>() || owner.is_instance_of::<PyByteArray>() {
        return validator.call1((owner,));
    }
    decode_pydantic_with_entry(entry, validator, raw, || {
        Ok(PyMemoryView::from(owner)?.into_any())
    })
}

/// Strip a 5-byte gRPC Length-Prefixed Message (LPM) header from `raw` without copying.
///
/// If `raw` begins with a valid 5-byte LPM header (`flag in 0..=1` and `5 + len <= raw.len()`),
/// returns `(compressed, &raw[5..5 + len], 5 + len)`. Otherwise returns `(false, raw, raw.len())`
/// so callers can transparently accept both LPM-framed gRPC bodies and unframed Connect/HTTP bodies.
#[inline]
pub fn strip_grpc_lpm_header(raw: &[u8]) -> PyResult<(bool, &[u8], usize)> {
    if raw.len() >= GRPC_LPM_HEADER_LEN {
        let flag = raw[0];
        let msg_len = u32::from_be_bytes([raw[1], raw[2], raw[3], raw[4]]) as usize;
        if flag <= 1 && GRPC_LPM_HEADER_LEN + msg_len <= raw.len() {
            return Ok((
                flag == 1,
                &raw[GRPC_LPM_HEADER_LEN..GRPC_LPM_HEADER_LEN + msg_len],
                GRPC_LPM_HEADER_LEN + msg_len,
            ));
        }
    }
    Ok((false, raw, raw.len()))
}

/// Slice the exported body so a decoder retaining any frame pins its backing storage.
fn decode_grpc_payload<'py>(
    body: &Bound<'py, PyMemoryView>,
    start: usize,
    payload: &[u8],
    target_type: Option<&Bound<'py, PyAny>>,
    format: &str,
) -> PyResult<Bound<'py, PyAny>> {
    let py = body.py();
    let view = || {
        body.get_item(PySlice::new(
            py,
            start as isize,
            (start + payload.len()) as isize,
            1,
        ))
    };
    let is_msgpack = is_msgpack_format(format);
    let Some(ty) = target_type.filter(|ty| !ty.is_none()) else {
        return get_msgspec_decode_fn(py, is_msgpack)?.call1((view()?,));
    };
    let dispatch_box = lookup_or_create_dispatch_box(py, ty)?;
    let entry = &dispatch_box.get().entry;
    if (entry.kind == DispatchKind::Protobuf || is_proto_format(format))
        && let Some(Some(proto_fn)) = entry.protobuf_decoder.get(py)
    {
        let decoder = proto_fn.bind(py);
        return match decoder.call1((view()?,)) {
            Err(err) if err.is_instance_of::<PyTypeError>(py) => {
                decoder.call1((PyBytes::new(py, payload),))
            }
            result => result,
        };
    }
    if entry.kind == DispatchKind::Pydantic && !is_msgpack {
        let validator = entry.get_or_init_pydantic_validate_json(py, ty)?.bind(py);
        return decode_pydantic_with_entry(entry, validator, payload, view);
    }
    entry
        .get_or_init_msgspec_decoder(py, ty, is_msgpack)?
        .bind(py)
        .call1((view()?,))
}

#[cfg(test)]
fn decode_grpc_payload_slice<'py>(
    py: Python<'py>,
    payload: &[u8],
    target_type: Option<&Bound<'py, PyAny>>,
    format: &str,
) -> PyResult<Bound<'py, PyAny>> {
    let body = PyMemoryView::from(PyBytes::new(py, payload).as_any())?;
    decode_grpc_payload(&body, 0, payload, target_type, format)
}

pub fn decode_grpc_unary_from_buffer<'py>(
    owner: &Bound<'py, PyAny>,
    raw: &[u8],
    target_type: Option<&Bound<'py, PyAny>>,
    format: &str,
) -> PyResult<Bound<'py, PyAny>> {
    let (_, payload, consumed) = strip_grpc_lpm_header(raw)?;
    decode_grpc_payload(
        &PyMemoryView::from(owner)?,
        consumed - payload.len(),
        payload,
        target_type,
        format,
    )
}

pub fn decode_grpc_frames_from_buffer<'py>(
    owner: &Bound<'py, PyAny>,
    raw: &[u8],
    target_type: Option<&Bound<'py, PyAny>>,
    format: &str,
) -> PyResult<Bound<'py, PyList>> {
    let py = owner.py();
    if raw.is_empty() {
        return Ok(PyList::empty(py));
    }

    let mut slices = Vec::with_capacity(4);
    let mut offset = 0usize;
    while offset + GRPC_LPM_HEADER_LEN <= raw.len() {
        let flag = raw[offset];
        if flag > 1 {
            if offset == 0 {
                slices.push(0..raw.len());
                break;
            }
            return Err(PyValueError::new_err(format!(
                "invalid gRPC compression flag byte: {flag}"
            )));
        }
        let msg_len = u32::from_be_bytes([
            raw[offset + 1],
            raw[offset + 2],
            raw[offset + 3],
            raw[offset + 4],
        ]) as usize;
        if offset + GRPC_LPM_HEADER_LEN + msg_len > raw.len() {
            if offset == 0 {
                slices.push(0..raw.len());
            }
            break;
        }
        let start = offset + GRPC_LPM_HEADER_LEN;
        slices.push(start..start + msg_len);
        offset += GRPC_LPM_HEADER_LEN + msg_len;
    }

    let body = PyMemoryView::from(owner)?;
    // SAFETY: `py` witnesses the attached GIL; `PyList_New` allocates an owned list of exact
    // `slices.len()`, `PyList_SET_ITEM` steals each freshly owned `item.into_ptr()` at `i < len`,
    // errors decref `out_list`, and `Bound::from_owned_ptr` adopts the populated `PyList*`.
    unsafe {
        let out_list = ffi::PyList_New(slices.len() as ffi::Py_ssize_t);
        if out_list.is_null() {
            return Err(PyErr::fetch(py));
        }
        for (i, range) in slices.into_iter().enumerate() {
            match decode_grpc_payload(&body, range.start, &raw[range], target_type, format) {
                Ok(item) => {
                    ffi::PyList_SET_ITEM(out_list, i as ffi::Py_ssize_t, item.into_ptr());
                }
                Err(err) => {
                    ffi::Py_DECREF(out_list);
                    return Err(err);
                }
            }
        }
        Ok(Bound::from_owned_ptr(py, out_list).cast_into_unchecked())
    }
}

/// Frame a payload buffer with a 5-byte gRPC Length-Prefixed Message (LPM) header in a single allocation.
#[pyfunction]
#[pyo3(signature = (payload, compressed=false))]
pub fn pack_grpc_lpm_frame<'py>(
    py: Python<'py>,
    payload: &Bound<'py, PyAny>,
    compressed: bool,
) -> PyResult<Bound<'py, PyBytes>> {
    let bytes = crate::response::extract_buffer_bytes(py, payload)?;
    let total = GRPC_LPM_HEADER_LEN + bytes.len();
    PyBytes::new_with(py, total, |dst| {
        dst[0] = u8::from(compressed);
        let len_be = (bytes.len() as u32).to_be_bytes();
        dst[1..5].copy_from_slice(&len_be);
        dst[5..].copy_from_slice(&bytes);
        Ok(())
    })
}

/// Instantiate a `msgspec.Struct`, `@dataclass`, `attrs`, or Python type via `PyObject_Vectorcall`.
#[pyfunction]
#[pyo3(signature = (cls, args=None, kwargs=None))]
pub fn instantiate_struct_vectorcall<'py>(
    py: Python<'py>,
    cls: &Bound<'py, PyAny>,
    args: Option<&Bound<'py, PyTuple>>,
    kwargs: Option<&Bound<'py, PyDict>>,
) -> PyResult<Bound<'py, PyAny>> {
    call_vectorcall(py, cls, args, kwargs)
}

/// Invoke a Python callable via `PyObject_Vectorcall` / `PyObject_VectorcallDict` using a stack buffer.
#[pyfunction]
#[pyo3(signature = (callable, args=None, kwargs=None))]
pub fn call_vectorcall<'py>(
    py: Python<'py>,
    callable: &Bound<'py, PyAny>,
    args: Option<&Bound<'py, PyTuple>>,
    kwargs: Option<&Bound<'py, PyDict>>,
) -> PyResult<Bound<'py, PyAny>> {
    // SAFETY: `py` witnesses the attached GIL; `callable`, `args`, and `kwargs` stay borrowed,
    // `PyTuple_GET_ITEM` reads in-bounds `0..nargs`, slot 0 is reserved for
    // `PY_VECTORCALL_ARGUMENTS_OFFSET`, and `Bound::from_owned_ptr` adopts the non-null result.
    unsafe {
        let nargs = args.map_or(0, |t| t.len());
        let kwargs_ptr = match kwargs {
            Some(d) if !d.is_empty() => d.as_ptr(),
            _ => ptr::null_mut(),
        };

        if nargs == 0 && kwargs_ptr.is_null() {
            let mut stack_buf: [*mut ffi::PyObject; 1] = [ptr::null_mut()];
            let res = ffi::PyObject_Vectorcall(
                callable.as_ptr(),
                stack_buf.as_mut_ptr().add(1),
                ffi::PY_VECTORCALL_ARGUMENTS_OFFSET,
                ptr::null_mut(),
            );
            if res.is_null() {
                return Err(PyErr::fetch(py));
            }
            return Ok(Bound::from_owned_ptr(py, res));
        }

        if nargs <= 16 {
            let mut stack_buf: [*mut ffi::PyObject; 17] = [ptr::null_mut(); 17];
            if let Some(t) = args {
                let tuple_ptr = t.as_ptr();
                for i in 0..nargs {
                    stack_buf[i + 1] = ffi::PyTuple_GET_ITEM(tuple_ptr, i as ffi::Py_ssize_t);
                }
            }
            let res = if kwargs_ptr.is_null() {
                ffi::PyObject_Vectorcall(
                    callable.as_ptr(),
                    stack_buf.as_mut_ptr().add(1),
                    nargs | ffi::PY_VECTORCALL_ARGUMENTS_OFFSET,
                    ptr::null_mut(),
                )
            } else {
                ffi::PyObject_VectorcallDict(
                    callable.as_ptr(),
                    stack_buf.as_mut_ptr().add(1),
                    nargs | ffi::PY_VECTORCALL_ARGUMENTS_OFFSET,
                    kwargs_ptr,
                )
            };
            if res.is_null() {
                return Err(PyErr::fetch(py));
            }
            return Ok(Bound::from_owned_ptr(py, res));
        }

        let mut heap_buf: Vec<*mut ffi::PyObject> = Vec::with_capacity(nargs + 1);
        heap_buf.push(ptr::null_mut());
        if let Some(t) = args {
            let tuple_ptr = t.as_ptr();
            for i in 0..nargs {
                heap_buf.push(ffi::PyTuple_GET_ITEM(tuple_ptr, i as ffi::Py_ssize_t));
            }
        }
        let res = if kwargs_ptr.is_null() {
            ffi::PyObject_Vectorcall(
                callable.as_ptr(),
                heap_buf.as_mut_ptr().add(1),
                nargs | ffi::PY_VECTORCALL_ARGUMENTS_OFFSET,
                ptr::null_mut(),
            )
        } else {
            ffi::PyObject_VectorcallDict(
                callable.as_ptr(),
                heap_buf.as_mut_ptr().add(1),
                nargs | ffi::PY_VECTORCALL_ARGUMENTS_OFFSET,
                kwargs_ptr,
            )
        };
        if res.is_null() {
            return Err(PyErr::fetch(py));
        }
        Ok(Bound::from_owned_ptr(py, res))
    }
}

/// Snapshot every element of a `PyList` as owned `Py_NewRef` pointers inside a critical section.
///
/// # Safety
/// `py` witnesses an attached thread state and `list_ptr` must be a valid borrowed `PyList*`.
/// Callers must `Py_DECREF` every returned pointer before detaching from Python.
#[inline]
unsafe fn snapshot_pylist_items(
    py: Python<'_>,
    list_ptr: *mut ffi::PyObject,
) -> Vec<*mut ffi::PyObject> {
    // SAFETY: `list_ptr` is a valid borrowed `PyList*` kept alive by the caller under `py`.
    let list_bound = unsafe { Bound::from_borrowed_ptr(py, list_ptr) };
    pyo3::sync::critical_section::with_critical_section(&list_bound, || {
        // SAFETY: Holding the critical section on `list_ptr` prevents concurrent mutations on
        // free-threaded Python while reading `PyList_GET_SIZE` and `Py_NewRef(PyList_GET_ITEM)`.
        unsafe {
            let len = ffi::PyList_GET_SIZE(list_ptr) as usize;
            let mut items = Vec::with_capacity(len);
            for i in 0..len {
                items.push(ffi::Py_NewRef(ffi::PyList_GET_ITEM(
                    list_ptr,
                    i as ffi::Py_ssize_t,
                )));
            }
            items
        }
    })
}

/// RAII guard for owned `Py_NewRef` pointers snapshotted from a `PyList`.
struct PyListSnapshot {
    items: Vec<*mut ffi::PyObject>,
}

impl Drop for PyListSnapshot {
    fn drop(&mut self) {
        // SAFETY: Every pointer in `self.items` is an owned reference acquired via `Py_NewRef`
        // under an active `Python<'_>` token that outlives this guard.
        unsafe {
            for &ptr in &self.items {
                if !ptr.is_null() {
                    ffi::Py_DECREF(ptr);
                }
            }
        }
    }
}

/// Stack-or-heap RAII snapshot for single-row `PyList` vectorcall arguments (slot 0 reserved).
#[allow(
    clippy::large_enum_variant,
    reason = "inline 33-slot stack buffer avoids heap allocation on rows with <= 32 columns"
)]
enum ListRowSnapshot {
    Stack {
        buf: [*mut ffi::PyObject; 33],
        len: usize,
    },
    Heap(Vec<*mut ffi::PyObject>),
}

impl ListRowSnapshot {
    // SAFETY: `py` witnesses an attached thread state and `list_ptr` is a valid borrowed `PyList*`.
    #[inline]
    unsafe fn capture(py: Python<'_>, list_ptr: *mut ffi::PyObject) -> Self {
        // SAFETY: `list_ptr` is a valid borrowed `PyList*` kept alive by the caller under `py`.
        let list_bound = unsafe { Bound::from_borrowed_ptr(py, list_ptr) };
        pyo3::sync::critical_section::with_critical_section(&list_bound, || {
            // SAFETY: Inside the critical section on `list_ptr`, reading size and elements with
            // `Py_NewRef` is safe against concurrent list mutation on free-threaded Python.
            unsafe {
                let len = ffi::PyList_GET_SIZE(list_ptr) as usize;
                if len <= 32 {
                    let mut buf: [*mut ffi::PyObject; 33] = [ptr::null_mut(); 33];
                    for (i, slot) in buf.iter_mut().skip(1).take(len).enumerate() {
                        *slot =
                            ffi::Py_NewRef(ffi::PyList_GET_ITEM(list_ptr, i as ffi::Py_ssize_t));
                    }
                    Self::Stack { buf, len }
                } else {
                    let mut heap = Vec::with_capacity(len + 1);
                    heap.push(ptr::null_mut());
                    for i in 0..len {
                        heap.push(ffi::Py_NewRef(ffi::PyList_GET_ITEM(
                            list_ptr,
                            i as ffi::Py_ssize_t,
                        )));
                    }
                    Self::Heap(heap)
                }
            }
        })
    }

    #[inline]
    fn len(&self) -> usize {
        match self {
            Self::Stack { len, .. } => *len,
            Self::Heap(v) => v.len() - 1,
        }
    }

    #[inline]
    fn as_mut_buf_ptr(&mut self) -> *mut *mut ffi::PyObject {
        match self {
            Self::Stack { buf, .. } => buf.as_mut_ptr(),
            Self::Heap(v) => v.as_mut_ptr(),
        }
    }

    #[inline]
    fn as_items_slice(&self) -> &[*mut ffi::PyObject] {
        match self {
            Self::Stack { buf, len } => &buf[1..=*len],
            Self::Heap(v) => &v[1..],
        }
    }
}

impl Drop for ListRowSnapshot {
    fn drop(&mut self) {
        // SAFETY: Every pointer in slots `1..=len` is an owned reference acquired via `Py_NewRef`
        // under an active `Python<'_>` token that outlives this guard.
        unsafe {
            match self {
                Self::Stack { buf, len } => {
                    for &ptr_val in buf.iter().skip(1).take(*len) {
                        if !ptr_val.is_null() {
                            ffi::Py_DECREF(ptr_val);
                        }
                    }
                }
                Self::Heap(v) => {
                    for &ptr_val in &v[1..] {
                        if !ptr_val.is_null() {
                            ffi::Py_DECREF(ptr_val);
                        }
                    }
                }
            }
        }
    }
}

#[derive(Debug, PartialEq, Eq)]
enum ColumnPermutationPlan {
    Identity(usize),
    Permuted(Vec<usize>),
    Keywords,
}

fn build_column_permutation_plan(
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

    let mut perm = vec![usize::MAX; col_count];
    let mut is_identity = true;
    let kwnames_ptr = kwnames.as_ptr();
    let fields_ptr = struct_fields.as_ptr();

    // SAFETY: `py` witnesses the attached thread state; `kwnames` and `struct_fields` are live
    // `PyTuple` instances with `col_count <= field_count`, so `PyTuple_GET_ITEM` reads in-bounds
    // borrowed pointers, and `PyUnicode_Check` guards `cast_into_unchecked::<PyString>()`.
    unsafe {
        for col_idx in 0..col_count {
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
            if dst != col_idx {
                is_identity = false;
            }
        }
    }

    if is_identity {
        ColumnPermutationPlan::Identity(col_count)
    } else {
        ColumnPermutationPlan::Permuted(perm)
    }
}

/// Vectorcall requires unique string keywords. Borrow the tuple entries once per batch.
fn validate_unique_kwnames(kwnames: &Bound<'_, PyTuple>) -> PyResult<()> {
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

/// Look up `key_ptr` in `dict_ptr` and return a fresh owned reference when present.
///
/// # Safety
/// `py` witnesses the attached thread state, `dict_ptr` must be a valid `PyDict*`, and
/// `key_ptr` must be a valid `PyObject*`. Callers own the returned `Some(ptr)` and must
/// `Py_DECREF` it.
#[inline]
pub(crate) unsafe fn dict_get_item_ref(
    py: Python<'_>,
    dict_ptr: *mut ffi::PyObject,
    key_ptr: *mut ffi::PyObject,
) -> PyResult<Option<*mut ffi::PyObject>> {
    #[cfg(Py_3_13)]
    {
        let mut out: *mut ffi::PyObject = ptr::null_mut();
        // SAFETY: `dict_ptr` is a `PyDict*` and `key_ptr` is a live `PyObject*` under `py`.
        let rc = unsafe { ffi::PyDict_GetItemRef(dict_ptr, key_ptr, &mut out) };
        match rc {
            1 => Ok(Some(out)),
            0 => Ok(None),
            _ => Err(PyErr::fetch(py)),
        }
    }
    #[cfg(not(Py_3_13))]
    {
        // SAFETY: `dict_ptr` is a `PyDict*` and `key_ptr` is a live `PyObject*` under `py`.
        let borrowed = unsafe { ffi::PyDict_GetItemWithError(dict_ptr, key_ptr) };
        if !borrowed.is_null() {
            // SAFETY: `borrowed` is a valid non-null `PyObject*` while attached to Python.
            return Ok(Some(unsafe { ffi::Py_NewRef(borrowed) }));
        }
        // SAFETY: `PyErr_Occurred` is safe while attached to Python.
        if unsafe { !ffi::PyErr_Occurred().is_null() } {
            Err(PyErr::fetch(py))
        } else {
            Ok(None)
        }
    }
}

/// Stack-or-heap RAII guard for owned `PyObject*` vectorcall arguments (slot 0 reserved).
#[allow(
    clippy::large_enum_variant,
    reason = "inline 33-slot stack buffer avoids heap allocation on rows with <= 32 columns"
)]
enum OwnedPtrs {
    Stack {
        buf: [*mut ffi::PyObject; 33],
        cap: usize,
    },
    Heap(Vec<*mut ffi::PyObject>),
}

impl OwnedPtrs {
    #[inline]
    fn with_capacity(n: usize) -> Self {
        if n <= 32 {
            Self::Stack {
                buf: [ptr::null_mut(); 33],
                cap: n,
            }
        } else {
            Self::Heap(vec![ptr::null_mut(); n + 1])
        }
    }

    #[inline]
    fn set(&mut self, idx: usize, ptr_val: *mut ffi::PyObject) {
        match self {
            Self::Stack { buf, .. } => buf[idx + 1] = ptr_val,
            Self::Heap(v) => v[idx + 1] = ptr_val,
        }
    }

    #[inline]
    fn as_mut_buf_ptr(&mut self) -> *mut *mut ffi::PyObject {
        match self {
            Self::Stack { buf, .. } => buf.as_mut_ptr(),
            Self::Heap(v) => v.as_mut_ptr(),
        }
    }

    #[inline]
    fn as_items_slice(&self) -> &[*mut ffi::PyObject] {
        match self {
            Self::Stack { buf, cap } => &buf[1..=*cap],
            Self::Heap(v) => &v[1..],
        }
    }
}

impl Drop for OwnedPtrs {
    fn drop(&mut self) {
        // SAFETY: Every non-null pointer in slots `1..` is an owned reference under an active
        // `Python<'_>` token that outlives this guard.
        unsafe {
            let slice = match self {
                Self::Stack { buf, cap } => &buf[1..=*cap],
                Self::Heap(v) => &v[1..],
            };
            for &ptr_val in slice {
                if !ptr_val.is_null() {
                    ffi::Py_DECREF(ptr_val);
                }
            }
        }
    }
}

#[inline]
// SAFETY: `callable_ptr` is a valid callable `PyObject*` and every pointer in `items` at
// `indices` is a valid `PyObject*` kept alive across `PyObject_Vectorcall`.
unsafe fn call_vectorcall_permuted_borrowed(
    callable_ptr: *mut ffi::PyObject,
    items: &[*mut ffi::PyObject],
    indices: &[usize],
) -> *mut ffi::PyObject {
    // SAFETY: Caller guarantees live `callable_ptr` and `items[src]` for every `src` in `indices`;
    // slot 0 is reserved for `PY_VECTORCALL_ARGUMENTS_OFFSET`.
    unsafe {
        if indices.len() <= 32 {
            let mut buf: [*mut ffi::PyObject; 33] = [ptr::null_mut(); 33];
            for (dst, &src) in indices.iter().enumerate() {
                buf[dst + 1] = items[src];
            }
            ffi::PyObject_Vectorcall(
                callable_ptr,
                buf.as_mut_ptr().add(1),
                indices.len() | ffi::PY_VECTORCALL_ARGUMENTS_OFFSET,
                ptr::null_mut(),
            )
        } else {
            let mut heap_buf: Vec<*mut ffi::PyObject> = Vec::with_capacity(indices.len() + 1);
            heap_buf.push(ptr::null_mut());
            for &src in indices {
                heap_buf.push(items[src]);
            }
            ffi::PyObject_Vectorcall(
                callable_ptr,
                heap_buf.as_mut_ptr().add(1),
                indices.len() | ffi::PY_VECTORCALL_ARGUMENTS_OFFSET,
                ptr::null_mut(),
            )
        }
    }
}

#[inline]
// SAFETY: `callable_ptr`, `tuple_ptr` (an exact `PyTuple*` of length >= `count`), and optional
// `kwnames_ptr` are valid `PyObject*` references kept alive across `PyObject_Vectorcall`.
unsafe fn call_vectorcall_slice_from_tuple(
    callable_ptr: *mut ffi::PyObject,
    tuple_ptr: *mut ffi::PyObject,
    count: usize,
    kwnames_ptr: *mut ffi::PyObject,
) -> *mut ffi::PyObject {
    let nargsf = if kwnames_ptr.is_null() {
        count | ffi::PY_VECTORCALL_ARGUMENTS_OFFSET
    } else {
        ffi::PY_VECTORCALL_ARGUMENTS_OFFSET
    };
    // SAFETY: `count <= PyTuple_GET_SIZE(tuple_ptr)` is verified by caller and slot 0 is
    // reserved for `PY_VECTORCALL_ARGUMENTS_OFFSET`.
    unsafe {
        if count <= 32 {
            let mut buf: [*mut ffi::PyObject; 33] = [ptr::null_mut(); 33];
            for (i, slot) in buf.iter_mut().skip(1).take(count).enumerate() {
                *slot = ffi::PyTuple_GET_ITEM(tuple_ptr, i as ffi::Py_ssize_t);
            }
            ffi::PyObject_Vectorcall(callable_ptr, buf.as_mut_ptr().add(1), nargsf, kwnames_ptr)
        } else {
            let mut heap_buf: Vec<*mut ffi::PyObject> = Vec::with_capacity(count + 1);
            heap_buf.push(ptr::null_mut());
            for i in 0..count {
                heap_buf.push(ffi::PyTuple_GET_ITEM(tuple_ptr, i as ffi::Py_ssize_t));
            }
            ffi::PyObject_Vectorcall(
                callable_ptr,
                heap_buf.as_mut_ptr().add(1),
                nargsf,
                kwnames_ptr,
            )
        }
    }
}

#[inline]
// SAFETY: `callable_ptr`, `tuple_ptr` (an exact `PyTuple*` with `src < len` for all `src` in
// `indices`), and optional `kwnames_ptr` are valid `PyObject*` references kept alive across
// `PyObject_Vectorcall`.
unsafe fn call_vectorcall_indices_from_tuple(
    callable_ptr: *mut ffi::PyObject,
    tuple_ptr: *mut ffi::PyObject,
    indices: &[usize],
    kwnames_ptr: *mut ffi::PyObject,
) -> *mut ffi::PyObject {
    let nargsf = if kwnames_ptr.is_null() {
        indices.len() | ffi::PY_VECTORCALL_ARGUMENTS_OFFSET
    } else {
        ffi::PY_VECTORCALL_ARGUMENTS_OFFSET
    };
    // SAFETY: Caller verified all `src` in `indices` are in bounds of `tuple_ptr`; slot 0 is
    // reserved for `PY_VECTORCALL_ARGUMENTS_OFFSET`.
    unsafe {
        if indices.len() <= 32 {
            let mut buf: [*mut ffi::PyObject; 33] = [ptr::null_mut(); 33];
            for (dst, &src) in indices.iter().enumerate() {
                buf[dst + 1] = ffi::PyTuple_GET_ITEM(tuple_ptr, src as ffi::Py_ssize_t);
            }
            ffi::PyObject_Vectorcall(callable_ptr, buf.as_mut_ptr().add(1), nargsf, kwnames_ptr)
        } else {
            let mut heap_buf: Vec<*mut ffi::PyObject> = Vec::with_capacity(indices.len() + 1);
            heap_buf.push(ptr::null_mut());
            for &src in indices {
                heap_buf.push(ffi::PyTuple_GET_ITEM(tuple_ptr, src as ffi::Py_ssize_t));
            }
            ffi::PyObject_Vectorcall(
                callable_ptr,
                heap_buf.as_mut_ptr().add(1),
                nargsf,
                kwnames_ptr,
            )
        }
    }
}

#[inline]
fn get_sqlalchemy_base_row_type(py: Python<'_>) -> Option<&Py<PyType>> {
    if let Some(ty) = SQLALCHEMY_BASE_ROW.get(py) {
        return Some(ty);
    }
    // SAFETY: `py` witnesses the attached thread state; `PyImport_GetModuleDict` returns a
    // borrowed `PyDict*` for `sys.modules`, and `dict_get_item_ref` never triggers imports.
    let row_mod_ptr = unsafe {
        let sys_modules = ffi::PyImport_GetModuleDict();
        if sys_modules.is_null() {
            return None;
        }
        let mod_name = intern!(py, "sqlalchemy.engine.row");
        match dict_get_item_ref(py, sys_modules, mod_name.as_ptr()) {
            Ok(Some(ptr_val)) => ptr_val,
            Ok(None) => return None,
            Err(_) => {
                ffi::PyErr_Clear();
                return None;
            }
        }
    };
    // SAFETY: `row_mod_ptr` is a non-null freshly owned `PyObject*` from `dict_get_item_ref`.
    let row_mod = unsafe { Bound::from_owned_ptr(py, row_mod_ptr) };
    let Ok(base_row_attr) = row_mod.getattr(intern!(py, "BaseRow")) else {
        return None;
    };
    let Ok(base_row_type) = base_row_attr.cast_into::<PyType>() else {
        return None;
    };
    let _ = SQLALCHEMY_BASE_ROW.set(py, base_row_type.unbind());
    SQLALCHEMY_BASE_ROW.get(py)
}

enum BaseRowPlan {
    Identity(usize),
    Positional { src_indices: Vec<usize> },
    Keywords { src_indices: Vec<usize> },
    Fallback,
}

struct BaseRowBatchCache<'py> {
    parent_ptr: usize,
    _parent_pin: Option<Bound<'py, PyAny>>,
    plan: BaseRowPlan,
}

impl<'py> BaseRowBatchCache<'py> {
    #[inline]
    fn new() -> Self {
        Self {
            parent_ptr: 0,
            _parent_pin: None,
            plan: BaseRowPlan::Fallback,
        }
    }
}

fn extract_parent_keys<'py>(
    py: Python<'py>,
    parent: &Bound<'py, PyAny>,
) -> Option<Vec<Bound<'py, PyString>>> {
    if let Ok(keys_attr) = parent.getattr(intern!(py, "_keys")) {
        if let Ok(list) = keys_attr.cast::<PyList>() {
            let mut out = Vec::with_capacity(list.len());
            for item in list.iter() {
                out.push(item.cast_into::<PyString>().ok()?);
            }
            return Some(out);
        }
        if let Ok(tuple) = keys_attr.cast::<PyTuple>() {
            let mut out = Vec::with_capacity(tuple.len());
            for item in tuple.iter() {
                out.push(item.cast_into::<PyString>().ok()?);
            }
            return Some(out);
        }
    }

    let keys_view = parent.getattr(intern!(py, "keys")).ok()?;
    let iter = keys_view.try_iter().ok()?;
    let mut out = Vec::new();
    for item_res in iter {
        let item = item_res.ok()?;
        out.push(item.cast_into::<PyString>().ok()?);
    }
    Some(out)
}

fn build_base_row_plan(
    py: Python<'_>,
    parent: &Bound<'_, PyAny>,
    kwnames: &Bound<'_, PyTuple>,
    plan: &ColumnPermutationPlan,
) -> BaseRowPlan {
    if kwnames.is_empty() {
        return BaseRowPlan::Fallback;
    }
    let Some(parent_keys) = extract_parent_keys(py, parent) else {
        return BaseRowPlan::Fallback;
    };

    let kw_len = kwnames.len();
    let kwnames_ptr = kwnames.as_ptr();
    let mut data_indices = Vec::with_capacity(kw_len);

    for i in 0..kw_len {
        // SAFETY: `i < kw_len` is in bounds of live `PyTuple` `kwnames`.
        let kw_bound = unsafe {
            Bound::from_borrowed_ptr(py, ffi::PyTuple_GET_ITEM(kwnames_ptr, i as ffi::Py_ssize_t))
        };
        let Ok(kw_str_obj) = kw_bound.cast::<PyString>() else {
            return BaseRowPlan::Fallback;
        };
        let kw_ptr = kw_str_obj.as_ptr();
        let mut found = parent_keys.iter().position(|pk| pk.as_ptr() == kw_ptr);
        if found.is_none() {
            let Ok(kw_str) = kw_str_obj.to_str() else {
                return BaseRowPlan::Fallback;
            };
            found = parent_keys
                .iter()
                .position(|pk| pk.to_str().ok() == Some(kw_str));
        }
        let Some(idx) = found else {
            return BaseRowPlan::Fallback;
        };
        data_indices.push(idx);
    }

    match plan {
        ColumnPermutationPlan::Identity(n) => {
            if data_indices
                .iter()
                .enumerate()
                .all(|(dst, &src)| dst == src)
            {
                BaseRowPlan::Identity(*n)
            } else {
                BaseRowPlan::Positional {
                    src_indices: data_indices,
                }
            }
        }
        ColumnPermutationPlan::Permuted(perm) => {
            let combined: Vec<usize> = perm.iter().map(|&kw_idx| data_indices[kw_idx]).collect();
            if combined.iter().enumerate().all(|(dst, &src)| dst == src) {
                BaseRowPlan::Identity(combined.len())
            } else {
                BaseRowPlan::Positional {
                    src_indices: combined,
                }
            }
        }
        ColumnPermutationPlan::Keywords => BaseRowPlan::Keywords {
            src_indices: data_indices,
        },
    }
}

#[inline]
// SAFETY: `py` witnesses the attached GIL and `item_ptr` is a valid non-null borrowed
// `PyObject*` kept alive by the caller for the hydration call; returns a fresh owned `PyObject*`.
unsafe fn hydrate_single_item<'py>(
    py: Python<'py>,
    schema_type: &Bound<'py, PyAny>,
    pydantic_validate_python: Option<&Bound<'py, PyAny>>,
    item_ptr: *mut ffi::PyObject,
    kwnames: &Bound<'py, PyTuple>,
    plan: &ColumnPermutationPlan,
    explicit_columns: bool,
    base_row_cache: &mut BaseRowBatchCache<'py>,
) -> PyResult<*mut ffi::PyObject> {
    // SAFETY: `item_ptr` is a valid borrowed `PyObject*` under `py`; dict probes use owned
    // `dict_get_item_ref` guarded by `OwnedPtrs`, tuple and `BaseRow._data` elements remain
    // borrowed from live tuples across `PyObject_Vectorcall`, snapshotted list items and
    // mapping/ORM attributes are freed before returning, and `Ok` returns a fresh owned pointer.
    unsafe {
        match ffi::PyObject_IsInstance(item_ptr, schema_type.as_ptr()) {
            -1 => return Err(PyErr::fetch(py)),
            1 => return Ok(ffi::Py_NewRef(item_ptr)),
            _ => {}
        }

        if ffi::PyDict_Check(item_ptr) != 0 {
            if let Some(val_fn) = pydantic_validate_python {
                let mut args = [ptr::null_mut(), item_ptr];
                let res = ffi::PyObject_Vectorcall(
                    val_fn.as_ptr(),
                    args.as_mut_ptr().add(1),
                    1 | ffi::PY_VECTORCALL_ARGUMENTS_OFFSET,
                    ptr::null_mut(),
                );
                if res.is_null() {
                    return Err(PyErr::fetch(py));
                }
                return Ok(res);
            }

            let kw_len = kwnames.len();
            if kw_len > 0 {
                let kwnames_ptr = kwnames.as_ptr();
                if explicit_columns {
                    let mut owned = OwnedPtrs::with_capacity(kw_len);
                    let mut present_count = 0usize;
                    let mut present_mask_stack: [bool; 32] = [false; 32];
                    let mut present_mask_heap: Vec<bool> = if kw_len > 32 {
                        vec![false; kw_len]
                    } else {
                        Vec::new()
                    };
                    let present_mask: &mut [bool] = if kw_len <= 32 {
                        &mut present_mask_stack[..kw_len]
                    } else {
                        &mut present_mask_heap[..]
                    };

                    for (i, is_present) in present_mask.iter_mut().enumerate() {
                        let key_ptr = ffi::PyTuple_GET_ITEM(kwnames_ptr, i as ffi::Py_ssize_t);
                        if let Some(val_ptr) = dict_get_item_ref(py, item_ptr, key_ptr)? {
                            owned.set(i, val_ptr);
                            *is_present = true;
                            present_count += 1;
                        }
                    }

                    let res = if present_count == kw_len {
                        match plan {
                            ColumnPermutationPlan::Identity(n) => ffi::PyObject_Vectorcall(
                                schema_type.as_ptr(),
                                owned.as_mut_buf_ptr().add(1),
                                *n | ffi::PY_VECTORCALL_ARGUMENTS_OFFSET,
                                ptr::null_mut(),
                            ),
                            ColumnPermutationPlan::Permuted(perm) => {
                                call_vectorcall_permuted_borrowed(
                                    schema_type.as_ptr(),
                                    owned.as_items_slice(),
                                    perm,
                                )
                            }
                            ColumnPermutationPlan::Keywords => ffi::PyObject_Vectorcall(
                                schema_type.as_ptr(),
                                owned.as_mut_buf_ptr().add(1),
                                ffi::PY_VECTORCALL_ARGUMENTS_OFFSET,
                                kwnames_ptr,
                            ),
                        }
                    } else if present_count == 0 {
                        let mut empty_buf: [*mut ffi::PyObject; 1] = [ptr::null_mut()];
                        ffi::PyObject_Vectorcall(
                            schema_type.as_ptr(),
                            empty_buf.as_mut_ptr().add(1),
                            ffi::PY_VECTORCALL_ARGUMENTS_OFFSET,
                            ptr::null_mut(),
                        )
                    } else {
                        let subset_kwnames = ffi::PyTuple_New(present_count as ffi::Py_ssize_t);
                        if subset_kwnames.is_null() {
                            return Err(PyErr::fetch(py));
                        }
                        let subset_kwnames_guard = Bound::from_owned_ptr(py, subset_kwnames);
                        let items = owned.as_items_slice();
                        let res = if present_count <= 32 {
                            let mut sub_vals: [*mut ffi::PyObject; 33] = [ptr::null_mut(); 33];
                            let mut sub_idx = 0usize;
                            for (i, &is_present) in present_mask.iter().enumerate() {
                                if is_present {
                                    let key_ptr =
                                        ffi::PyTuple_GET_ITEM(kwnames_ptr, i as ffi::Py_ssize_t);
                                    ffi::PyTuple_SET_ITEM(
                                        subset_kwnames_guard.as_ptr(),
                                        sub_idx as ffi::Py_ssize_t,
                                        ffi::Py_NewRef(key_ptr),
                                    );
                                    sub_vals[sub_idx + 1] = items[i];
                                    sub_idx += 1;
                                }
                            }
                            ffi::PyObject_Vectorcall(
                                schema_type.as_ptr(),
                                sub_vals.as_mut_ptr().add(1),
                                ffi::PY_VECTORCALL_ARGUMENTS_OFFSET,
                                subset_kwnames_guard.as_ptr(),
                            )
                        } else {
                            let mut sub_vals: Vec<*mut ffi::PyObject> =
                                Vec::with_capacity(present_count + 1);
                            sub_vals.push(ptr::null_mut());
                            let mut sub_idx = 0usize;
                            for (i, &is_present) in present_mask.iter().enumerate() {
                                if is_present {
                                    let key_ptr =
                                        ffi::PyTuple_GET_ITEM(kwnames_ptr, i as ffi::Py_ssize_t);
                                    ffi::PyTuple_SET_ITEM(
                                        subset_kwnames_guard.as_ptr(),
                                        sub_idx as ffi::Py_ssize_t,
                                        ffi::Py_NewRef(key_ptr),
                                    );
                                    sub_vals.push(items[i]);
                                    sub_idx += 1;
                                }
                            }
                            ffi::PyObject_Vectorcall(
                                schema_type.as_ptr(),
                                sub_vals.as_mut_ptr().add(1),
                                ffi::PY_VECTORCALL_ARGUMENTS_OFFSET,
                                subset_kwnames_guard.as_ptr(),
                            )
                        };
                        drop(subset_kwnames_guard);
                        res
                    };
                    drop(owned);
                    if res.is_null() {
                        return Err(PyErr::fetch(py));
                    }
                    return Ok(res);
                } else if matches!(
                    plan,
                    ColumnPermutationPlan::Identity(_) | ColumnPermutationPlan::Permuted(_)
                ) {
                    let dict_len = ffi::PyDict_Size(item_ptr);
                    if dict_len >= 0 && (dict_len as usize) == kw_len {
                        let mut owned = OwnedPtrs::with_capacity(kw_len);
                        let mut all_hit = true;
                        for i in 0..kw_len {
                            let key_ptr = ffi::PyTuple_GET_ITEM(kwnames_ptr, i as ffi::Py_ssize_t);
                            match dict_get_item_ref(py, item_ptr, key_ptr)? {
                                Some(val_ptr) => owned.set(i, val_ptr),
                                None => {
                                    all_hit = false;
                                    break;
                                }
                            }
                        }
                        if all_hit {
                            let res = match plan {
                                ColumnPermutationPlan::Identity(n) => ffi::PyObject_Vectorcall(
                                    schema_type.as_ptr(),
                                    owned.as_mut_buf_ptr().add(1),
                                    *n | ffi::PY_VECTORCALL_ARGUMENTS_OFFSET,
                                    ptr::null_mut(),
                                ),
                                ColumnPermutationPlan::Permuted(perm) => {
                                    call_vectorcall_permuted_borrowed(
                                        schema_type.as_ptr(),
                                        owned.as_items_slice(),
                                        perm,
                                    )
                                }
                                ColumnPermutationPlan::Keywords => unreachable!(),
                            };
                            drop(owned);
                            if res.is_null() {
                                return Err(PyErr::fetch(py));
                            }
                            return Ok(res);
                        }
                        drop(owned);
                    }
                }
            }

            let res = ffi::PyObject_VectorcallDict(schema_type.as_ptr(), ptr::null(), 0, item_ptr);
            if res.is_null() {
                return Err(PyErr::fetch(py));
            }
            return Ok(res);
        }

        if ffi::PyTuple_Check(item_ptr) != 0 {
            let seq_len = ffi::PyTuple_GET_SIZE(item_ptr) as usize;
            let kw_len = kwnames.len();
            let use_kw = kw_len > 0 && kw_len == seq_len;

            if seq_len <= 32 {
                let mut buf: [*mut ffi::PyObject; 33] = [ptr::null_mut(); 33];
                let res = if use_kw {
                    match plan {
                        ColumnPermutationPlan::Identity(n) => {
                            for i in 0..seq_len {
                                buf[i + 1] = ffi::PyTuple_GET_ITEM(item_ptr, i as ffi::Py_ssize_t);
                            }
                            ffi::PyObject_Vectorcall(
                                schema_type.as_ptr(),
                                buf.as_mut_ptr().add(1),
                                *n | ffi::PY_VECTORCALL_ARGUMENTS_OFFSET,
                                ptr::null_mut(),
                            )
                        }
                        ColumnPermutationPlan::Permuted(perm) => {
                            for (dst, &src) in perm.iter().enumerate() {
                                buf[dst + 1] =
                                    ffi::PyTuple_GET_ITEM(item_ptr, src as ffi::Py_ssize_t);
                            }
                            ffi::PyObject_Vectorcall(
                                schema_type.as_ptr(),
                                buf.as_mut_ptr().add(1),
                                perm.len() | ffi::PY_VECTORCALL_ARGUMENTS_OFFSET,
                                ptr::null_mut(),
                            )
                        }
                        ColumnPermutationPlan::Keywords => {
                            for i in 0..seq_len {
                                buf[i + 1] = ffi::PyTuple_GET_ITEM(item_ptr, i as ffi::Py_ssize_t);
                            }
                            ffi::PyObject_Vectorcall(
                                schema_type.as_ptr(),
                                buf.as_mut_ptr().add(1),
                                ffi::PY_VECTORCALL_ARGUMENTS_OFFSET,
                                kwnames.as_ptr(),
                            )
                        }
                    }
                } else {
                    for i in 0..seq_len {
                        buf[i + 1] = ffi::PyTuple_GET_ITEM(item_ptr, i as ffi::Py_ssize_t);
                    }
                    ffi::PyObject_Vectorcall(
                        schema_type.as_ptr(),
                        buf.as_mut_ptr().add(1),
                        seq_len | ffi::PY_VECTORCALL_ARGUMENTS_OFFSET,
                        ptr::null_mut(),
                    )
                };
                if res.is_null() {
                    return Err(PyErr::fetch(py));
                }
                return Ok(res);
            }

            let mut heap_buf: Vec<*mut ffi::PyObject> = Vec::with_capacity(seq_len + 1);
            heap_buf.push(ptr::null_mut());
            let res = if use_kw {
                match plan {
                    ColumnPermutationPlan::Identity(n) => {
                        for i in 0..seq_len {
                            heap_buf.push(ffi::PyTuple_GET_ITEM(item_ptr, i as ffi::Py_ssize_t));
                        }
                        ffi::PyObject_Vectorcall(
                            schema_type.as_ptr(),
                            heap_buf.as_mut_ptr().add(1),
                            *n | ffi::PY_VECTORCALL_ARGUMENTS_OFFSET,
                            ptr::null_mut(),
                        )
                    }
                    ColumnPermutationPlan::Permuted(perm) => {
                        for &src in perm {
                            heap_buf.push(ffi::PyTuple_GET_ITEM(item_ptr, src as ffi::Py_ssize_t));
                        }
                        ffi::PyObject_Vectorcall(
                            schema_type.as_ptr(),
                            heap_buf.as_mut_ptr().add(1),
                            perm.len() | ffi::PY_VECTORCALL_ARGUMENTS_OFFSET,
                            ptr::null_mut(),
                        )
                    }
                    ColumnPermutationPlan::Keywords => {
                        for i in 0..seq_len {
                            heap_buf.push(ffi::PyTuple_GET_ITEM(item_ptr, i as ffi::Py_ssize_t));
                        }
                        ffi::PyObject_Vectorcall(
                            schema_type.as_ptr(),
                            heap_buf.as_mut_ptr().add(1),
                            ffi::PY_VECTORCALL_ARGUMENTS_OFFSET,
                            kwnames.as_ptr(),
                        )
                    }
                }
            } else {
                for i in 0..seq_len {
                    heap_buf.push(ffi::PyTuple_GET_ITEM(item_ptr, i as ffi::Py_ssize_t));
                }
                ffi::PyObject_Vectorcall(
                    schema_type.as_ptr(),
                    heap_buf.as_mut_ptr().add(1),
                    seq_len | ffi::PY_VECTORCALL_ARGUMENTS_OFFSET,
                    ptr::null_mut(),
                )
            };
            if res.is_null() {
                return Err(PyErr::fetch(py));
            }
            return Ok(res);
        }

        if ffi::PyList_Check(item_ptr) != 0 {
            let mut snapshot = ListRowSnapshot::capture(py, item_ptr);
            let seq_len = snapshot.len();
            let kw_len = kwnames.len();
            let use_kw = kw_len > 0 && kw_len == seq_len;
            let res = if use_kw {
                match plan {
                    ColumnPermutationPlan::Identity(n) => ffi::PyObject_Vectorcall(
                        schema_type.as_ptr(),
                        snapshot.as_mut_buf_ptr().add(1),
                        *n | ffi::PY_VECTORCALL_ARGUMENTS_OFFSET,
                        ptr::null_mut(),
                    ),
                    ColumnPermutationPlan::Permuted(perm) => call_vectorcall_permuted_borrowed(
                        schema_type.as_ptr(),
                        snapshot.as_items_slice(),
                        perm,
                    ),
                    ColumnPermutationPlan::Keywords => ffi::PyObject_Vectorcall(
                        schema_type.as_ptr(),
                        snapshot.as_mut_buf_ptr().add(1),
                        ffi::PY_VECTORCALL_ARGUMENTS_OFFSET,
                        kwnames.as_ptr(),
                    ),
                }
            } else {
                ffi::PyObject_Vectorcall(
                    schema_type.as_ptr(),
                    snapshot.as_mut_buf_ptr().add(1),
                    seq_len | ffi::PY_VECTORCALL_ARGUMENTS_OFFSET,
                    ptr::null_mut(),
                )
            };
            drop(snapshot);
            if res.is_null() {
                return Err(PyErr::fetch(py));
            }
            return Ok(res);
        }

        if pydantic_validate_python.is_none()
            && !kwnames.is_empty()
            && let Some(base_row_ty) = get_sqlalchemy_base_row_type(py)
            && ffi::PyObject_TypeCheck(item_ptr, base_row_ty.as_ptr() as *mut ffi::PyTypeObject)
                != 0
        {
            let item_bound = Bound::from_borrowed_ptr(py, item_ptr);
            let data_res = item_bound.getattr(intern!(py, "_data"));
            let parent_res = item_bound.getattr(intern!(py, "_parent"));
            if let (Ok(data_obj), Ok(parent_obj)) = (data_res, parent_res)
                && ffi::PyTuple_CheckExact(data_obj.as_ptr()) != 0
            {
                let parent_ptr = parent_obj.as_ptr() as usize;
                if parent_ptr != base_row_cache.parent_ptr {
                    base_row_cache.plan = build_base_row_plan(py, &parent_obj, kwnames, plan);
                    base_row_cache.parent_ptr = parent_ptr;
                    base_row_cache._parent_pin = Some(parent_obj);
                }
                let data_ptr = data_obj.as_ptr();
                let data_len = ffi::PyTuple_GET_SIZE(data_ptr) as usize;
                let mut fallback = false;
                let res = match &base_row_cache.plan {
                    BaseRowPlan::Identity(n) => {
                        if *n <= data_len {
                            call_vectorcall_slice_from_tuple(
                                schema_type.as_ptr(),
                                data_ptr,
                                *n,
                                ptr::null_mut(),
                            )
                        } else {
                            fallback = true;
                            ptr::null_mut()
                        }
                    }
                    BaseRowPlan::Positional { src_indices } => {
                        if src_indices.iter().all(|&s| s < data_len) {
                            call_vectorcall_indices_from_tuple(
                                schema_type.as_ptr(),
                                data_ptr,
                                src_indices,
                                ptr::null_mut(),
                            )
                        } else {
                            fallback = true;
                            ptr::null_mut()
                        }
                    }
                    BaseRowPlan::Keywords { src_indices } => {
                        if src_indices.iter().all(|&s| s < data_len) {
                            call_vectorcall_indices_from_tuple(
                                schema_type.as_ptr(),
                                data_ptr,
                                src_indices,
                                kwnames.as_ptr(),
                            )
                        } else {
                            fallback = true;
                            ptr::null_mut()
                        }
                    }
                    BaseRowPlan::Fallback => {
                        fallback = true;
                        ptr::null_mut()
                    }
                };
                if !fallback {
                    if res.is_null() {
                        return Err(PyErr::fetch(py));
                    }
                    return Ok(res);
                }
            }
        }

        if ffi::PyMapping_Check(item_ptr) != 0 && !kwnames.is_empty() {
            let kw_len = kwnames.len();
            let kwnames_ptr = kwnames.as_ptr();
            if kw_len <= 32 {
                let mut buf: [*mut ffi::PyObject; 33] = [ptr::null_mut(); 33];
                let mut fetched = 0usize;
                for i in 0..kw_len {
                    let key_ptr = ffi::PyTuple_GET_ITEM(kwnames_ptr, i as ffi::Py_ssize_t);
                    let val_ptr = ffi::PyObject_GetItem(item_ptr, key_ptr);
                    if val_ptr.is_null() {
                        if ffi::PyErr_ExceptionMatches(ffi::PyExc_KeyError) == 0 {
                            for &ptr_val in buf.iter().take(fetched + 1).skip(1) {
                                ffi::Py_DECREF(ptr_val);
                            }
                            return Err(PyErr::fetch(py));
                        }
                        ffi::PyErr_Clear();
                        let attr_ptr = ffi::PyObject_GetAttr(item_ptr, key_ptr);
                        if attr_ptr.is_null() {
                            for &ptr_val in buf.iter().take(fetched + 1).skip(1) {
                                ffi::Py_DECREF(ptr_val);
                            }
                            return Err(PyErr::fetch(py));
                        }
                        buf[i + 1] = attr_ptr;
                    } else {
                        buf[i + 1] = val_ptr;
                    }
                    fetched += 1;
                }
                let res = ffi::PyObject_Vectorcall(
                    schema_type.as_ptr(),
                    buf.as_mut_ptr().add(1),
                    ffi::PY_VECTORCALL_ARGUMENTS_OFFSET,
                    kwnames_ptr,
                );
                for &ptr_val in buf.iter().take(fetched + 1).skip(1) {
                    ffi::Py_DECREF(ptr_val);
                }
                if res.is_null() {
                    return Err(PyErr::fetch(py));
                }
                return Ok(res);
            }

            let mut heap_buf: Vec<*mut ffi::PyObject> = Vec::with_capacity(kw_len + 1);
            heap_buf.push(ptr::null_mut());
            for i in 0..kw_len {
                let key_ptr = ffi::PyTuple_GET_ITEM(kwnames_ptr, i as ffi::Py_ssize_t);
                let val_ptr = ffi::PyObject_GetItem(item_ptr, key_ptr);
                if val_ptr.is_null() {
                    if ffi::PyErr_ExceptionMatches(ffi::PyExc_KeyError) == 0 {
                        for &ptr_val in &heap_buf[1..] {
                            ffi::Py_DECREF(ptr_val);
                        }
                        return Err(PyErr::fetch(py));
                    }
                    ffi::PyErr_Clear();
                    let attr_ptr = ffi::PyObject_GetAttr(item_ptr, key_ptr);
                    if attr_ptr.is_null() {
                        for &ptr_val in &heap_buf[1..] {
                            ffi::Py_DECREF(ptr_val);
                        }
                        return Err(PyErr::fetch(py));
                    }
                    heap_buf.push(attr_ptr);
                } else {
                    heap_buf.push(val_ptr);
                }
            }
            let res = ffi::PyObject_Vectorcall(
                schema_type.as_ptr(),
                heap_buf.as_mut_ptr().add(1),
                ffi::PY_VECTORCALL_ARGUMENTS_OFFSET,
                kwnames_ptr,
            );
            for &ptr_val in &heap_buf[1..] {
                ffi::Py_DECREF(ptr_val);
            }
            if res.is_null() {
                return Err(PyErr::fetch(py));
            }
            return Ok(res);
        }

        hydrate_orm_ptr(py, schema_type, item_ptr, kwnames)
    }
}

#[inline]
// SAFETY: `py` witnesses the attached GIL and `orm_ptr` is a valid non-null borrowed `PyObject*`
// kept alive by the caller for attribute lookup and vectorcall; returns a fresh owned `PyObject*`.
unsafe fn hydrate_orm_ptr<'py>(
    py: Python<'py>,
    schema_type: &Bound<'py, PyAny>,
    orm_ptr: *mut ffi::PyObject,
    kwnames: &Bound<'py, PyTuple>,
) -> PyResult<*mut ffi::PyObject> {
    // SAFETY: `orm_ptr` and `kwnames` are valid borrowed pointers under `py`; `PyTuple_GET_ITEM`
    // reads in-bounds `0..n`, every owned attribute from `PyObject_GetAttr` is decref'd on error
    // or after `PyObject_Vectorcall` (slot 0 reserved for `PY_VECTORCALL_ARGUMENTS_OFFSET`), and
    // `Ok` returns a freshly owned `PyObject*`.
    unsafe {
        let n = kwnames.len();
        let kwnames_ptr = kwnames.as_ptr();
        if n <= 32 {
            let mut buf: [*mut ffi::PyObject; 33] = [ptr::null_mut(); 33];
            let mut fetched = 0usize;
            for i in 0..n {
                let attr_name = ffi::PyTuple_GET_ITEM(kwnames_ptr, i as ffi::Py_ssize_t);
                let val = ffi::PyObject_GetAttr(orm_ptr, attr_name);
                if val.is_null() {
                    for &ptr_val in buf.iter().take(fetched + 1).skip(1) {
                        ffi::Py_DECREF(ptr_val);
                    }
                    return Err(PyErr::fetch(py));
                }
                buf[i + 1] = val;
                fetched += 1;
            }
            let res = ffi::PyObject_Vectorcall(
                schema_type.as_ptr(),
                buf.as_mut_ptr().add(1),
                ffi::PY_VECTORCALL_ARGUMENTS_OFFSET,
                kwnames_ptr,
            );
            for &ptr_val in buf.iter().take(fetched + 1).skip(1) {
                ffi::Py_DECREF(ptr_val);
            }
            if res.is_null() {
                return Err(PyErr::fetch(py));
            }
            return Ok(res);
        }

        let mut heap_buf: Vec<*mut ffi::PyObject> = Vec::with_capacity(n + 1);
        heap_buf.push(ptr::null_mut());
        for i in 0..n {
            let attr_name = ffi::PyTuple_GET_ITEM(kwnames_ptr, i as ffi::Py_ssize_t);
            let val = ffi::PyObject_GetAttr(orm_ptr, attr_name);
            if val.is_null() {
                for &ptr_val in &heap_buf[1..] {
                    ffi::Py_DECREF(ptr_val);
                }
                return Err(PyErr::fetch(py));
            }
            heap_buf.push(val);
        }
        let res = ffi::PyObject_Vectorcall(
            schema_type.as_ptr(),
            heap_buf.as_mut_ptr().add(1),
            ffi::PY_VECTORCALL_ARGUMENTS_OFFSET,
            kwnames_ptr,
        );
        for &ptr_val in &heap_buf[1..] {
            ffi::Py_DECREF(ptr_val);
        }
        if res.is_null() {
            return Err(PyErr::fetch(py));
        }
        Ok(res)
    }
}

fn normalize_columns_tuple_with_entry<'py>(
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

/// Hydrate a single database row (`dict`, `tuple`, `list`, `Record`, or ORM object) into `schema_type`.
#[pyfunction]
#[pyo3(signature = (schema_type, row, columns=None))]
pub fn hydrate_one_vectorcall<'py>(
    py: Python<'py>,
    schema_type: &Bound<'py, PyAny>,
    row: &Bound<'py, PyAny>,
    columns: Option<&Bound<'py, PyAny>>,
) -> PyResult<Bound<'py, PyAny>> {
    let dispatch_box = lookup_or_create_dispatch_box(py, schema_type)?;
    let entry = &dispatch_box.get().entry;
    let explicit_columns = columns.is_some_and(|c| !c.is_none());
    let kwnames = normalize_columns_tuple_with_entry(py, columns, schema_type, entry)?;
    let plan = build_column_permutation_plan(py, entry, schema_type, &kwnames);
    if explicit_columns && matches!(plan, ColumnPermutationPlan::Keywords) {
        validate_unique_kwnames(&kwnames)?;
    }
    let pydantic_val = entry
        .get_or_init_pydantic_validate_python(py, schema_type)?
        .map(|v| v.bind(py));
    let mut base_row_cache = BaseRowBatchCache::new();
    // SAFETY: `py` witnesses the attached GIL, `row.as_ptr()` is a valid borrowed `PyObject*` kept
    // alive by `row`, and `hydrate_single_item` returns a freshly owned `PyObject*` adopted by
    // `Bound::from_owned_ptr`.
    unsafe {
        let ptr = hydrate_single_item(
            py,
            schema_type,
            pydantic_val,
            row.as_ptr(),
            &kwnames,
            &plan,
            explicit_columns,
            &mut base_row_cache,
        )?;
        Ok(Bound::from_owned_ptr(py, ptr))
    }
}

fn can_use_pydantic_list_shortcut<'py>(
    py: Python<'py>,
    schema_type: &Bound<'py, PyAny>,
    entry: &TypeDispatchEntry,
    rows_arg: &Bound<'py, PyAny>,
) -> PyResult<bool> {
    // SAFETY: `py` witnesses the attached GIL and `schema_type.as_ptr()` is a valid `PyObject*`.
    if unsafe { ffi::PyType_Check(schema_type.as_ptr()) == 0 } {
        return Ok(true);
    }
    let has_class_validator = entry
        .get_or_init_pydantic_validate_python(py, schema_type)?
        .is_some();
    for item_res in rows_arg.try_iter()? {
        let item = item_res?;
        let ptr = item.as_ptr();
        // SAFETY: `py` witnesses the attached GIL and `ptr` is a live `PyObject*` owned by `item`.
        if unsafe { ffi::PyDict_CheckExact(ptr) != 0 } {
            continue;
        }
        // SAFETY: `py` witnesses the attached GIL; `ptr` and `schema_type` are valid `PyObject*`s.
        let is_same = unsafe { ffi::PyObject_IsInstance(ptr, schema_type.as_ptr()) };
        if is_same < 0 {
            return Err(PyErr::fetch(py));
        }
        if is_same != 0 {
            continue;
        }
        // SAFETY: `py` witnesses the attached GIL and `ptr` is a valid borrowed `PyObject*`.
        let is_seq = unsafe { ffi::PyTuple_Check(ptr) != 0 || ffi::PyList_Check(ptr) != 0 };
        if is_seq {
            return Ok(false);
        }
        if !has_class_validator {
            // SAFETY: `py` witnesses the attached GIL and `ptr` is a valid borrowed `PyObject*`.
            let is_primitive = unsafe {
                ptr == ffi::Py_None()
                    || ffi::PyBool_Check(ptr) != 0
                    || ffi::PyLong_CheckExact(ptr) != 0
                    || ffi::PyFloat_CheckExact(ptr) != 0
                    || ffi::PyUnicode_CheckExact(ptr) != 0
                    || ffi::PyBytes_CheckExact(ptr) != 0
            };
            if is_primitive {
                continue;
            }
        }
        return Ok(false);
    }
    Ok(true)
}

/// Hydrate a sequence of database rows (`list`/`tuple` of `dict`, `tuple`, `Record`, or ORM objects) into `list[schema_type]`.
#[pyfunction]
#[pyo3(signature = (schema_type, rows, columns=None))]
pub fn hydrate_rows_vectorcall<'py>(
    py: Python<'py>,
    schema_type: &Bound<'py, PyAny>,
    rows: &Bound<'py, PyAny>,
    columns: Option<&Bound<'py, PyAny>>,
) -> PyResult<Bound<'py, PyList>> {
    let dispatch_box = lookup_or_create_dispatch_box(py, schema_type)?;
    let entry = &dispatch_box.get().entry;
    let mut rows_source = rows.clone();
    let explicit_columns = columns.is_some_and(|c| !c.is_none());
    if entry.kind == DispatchKind::Pydantic
        && !explicit_columns
        && let Some(list_val) = entry.get_or_init_pydantic_list_validate_python(py, schema_type)?
    {
        let rows_arg: Bound<'py, PyAny> = if let Ok(list) = rows_source.cast::<PyList>() {
            if list.is_empty() {
                return Ok(PyList::empty(py));
            }
            rows_source.clone()
        } else if let Ok(tuple) = rows_source.cast::<PyTuple>() {
            if tuple.is_empty() {
                return Ok(PyList::empty(py));
            }
            rows_source.clone()
        } else {
            let materialized = PyList::empty(py);
            for item_res in rows_source.try_iter()? {
                materialized.append(item_res?)?;
            }
            if materialized.is_empty() {
                return Ok(materialized);
            }
            materialized.into_any()
        };
        if can_use_pydantic_list_shortcut(py, schema_type, entry, &rows_arg)? {
            let validated = list_val.bind(py).call1((rows_arg,))?;
            return Ok(validated.cast_into::<PyList>()?);
        }
        rows_source = rows_arg;
    }
    let kwnames = normalize_columns_tuple_with_entry(py, columns, schema_type, entry)?;
    let plan = build_column_permutation_plan(py, entry, schema_type, &kwnames);
    if explicit_columns && matches!(plan, ColumnPermutationPlan::Keywords) {
        validate_unique_kwnames(&kwnames)?;
    }
    let pydantic_val = entry
        .get_or_init_pydantic_validate_python(py, schema_type)?
        .map(|v| v.bind(py));
    let mut base_row_cache = BaseRowBatchCache::new();

    // SAFETY: `py` witnesses the attached GIL; `rows_ptr` is a live `PyList*` or `PyTuple*`,
    // `PyList` items are snapshotted via `Py_NewRef` inside a critical section before vectorcall,
    // `PyTuple` items are immutable borrowed references, `PyList_SET_ITEM` steals each freshly
    // owned hydrated pointer at `i < len` (decref'ing `out_list` on error), and
    // `Bound::from_owned_ptr` adopts the populated `PyList*`.
    unsafe {
        let rows_ptr = rows_source.as_ptr();
        if ffi::PyList_Check(rows_ptr) != 0 {
            let snapshot = PyListSnapshot {
                items: snapshot_pylist_items(py, rows_ptr),
            };
            let len = snapshot.items.len();
            let out_list = ffi::PyList_New(len as ffi::Py_ssize_t);
            if out_list.is_null() {
                return Err(PyErr::fetch(py));
            }
            for (i, &item_ptr) in snapshot.items.iter().enumerate() {
                match hydrate_single_item(
                    py,
                    schema_type,
                    pydantic_val,
                    item_ptr,
                    &kwnames,
                    &plan,
                    explicit_columns,
                    &mut base_row_cache,
                ) {
                    Ok(hydrated) => {
                        ffi::PyList_SET_ITEM(out_list, i as ffi::Py_ssize_t, hydrated);
                    }
                    Err(err) => {
                        ffi::Py_DECREF(out_list);
                        return Err(err);
                    }
                }
            }
            return Ok(Bound::from_owned_ptr(py, out_list).cast_into_unchecked());
        }

        if ffi::PyTuple_Check(rows_ptr) != 0 {
            let len = ffi::PyTuple_GET_SIZE(rows_ptr);
            let out_list = ffi::PyList_New(len);
            if out_list.is_null() {
                return Err(PyErr::fetch(py));
            }
            for i in 0..len {
                let item_ptr = ffi::PyTuple_GET_ITEM(rows_ptr, i);
                match hydrate_single_item(
                    py,
                    schema_type,
                    pydantic_val,
                    item_ptr,
                    &kwnames,
                    &plan,
                    explicit_columns,
                    &mut base_row_cache,
                ) {
                    Ok(hydrated) => {
                        ffi::PyList_SET_ITEM(out_list, i, hydrated);
                    }
                    Err(err) => {
                        ffi::Py_DECREF(out_list);
                        return Err(err);
                    }
                }
            }
            return Ok(Bound::from_owned_ptr(py, out_list).cast_into_unchecked());
        }
    }

    let out = PyList::empty(py);
    for item_res in rows_source.try_iter()? {
        let item = item_res?;
        // SAFETY: `py` witnesses the attached GIL and `item.as_ptr()` is a valid borrowed
        // `PyObject*` kept alive by `item` for `hydrate_single_item`.
        let hydrated_ptr = unsafe {
            hydrate_single_item(
                py,
                schema_type,
                pydantic_val,
                item.as_ptr(),
                &kwnames,
                &plan,
                explicit_columns,
                &mut base_row_cache,
            )?
        };
        // SAFETY: `hydrate_single_item` returned a non-null freshly owned `PyObject*` under `py`.
        let hydrated = unsafe { Bound::from_owned_ptr(py, hydrated_ptr) };
        out.append(hydrated)?;
    }
    Ok(out)
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum FieldExtractKind {
    DictFirstScalar,
    DictFirstPlain,
    GetAttr,
    GetAttrDjangoRelation,
}

struct OrmExtractionPlan {
    orm_cls_ref: Option<Py<PyWeakrefReference>>,
    schema_cls_ref: Option<Py<PyWeakrefReference>>,
    orm_cls_ptr: usize,
    schema_cls_ptr: usize,
    field_names: Vec<String>,
    strategies: Vec<FieldExtractKind>,
    needs_dict: bool,
    is_sqlalchemy_orm: bool,
    is_django_orm: bool,
    col_plan: ColumnPermutationPlan,
}

struct OrmPlanShard {
    map: HashMap<(usize, usize, u64), Arc<OrmExtractionPlan>>,
    order: VecDeque<(usize, usize, u64)>,
}

static ORM_PLAN_CACHE: OnceLock<[RwLock<OrmPlanShard>; ORM_PLAN_SHARDS]> = OnceLock::new();

#[inline]
fn orm_plan_shards() -> &'static [RwLock<OrmPlanShard>; ORM_PLAN_SHARDS] {
    ORM_PLAN_CACHE.get_or_init(|| {
        std::array::from_fn(|_| {
            RwLock::new(OrmPlanShard {
                map: HashMap::with_capacity(ORM_PLAN_SHARD_CAP),
                order: VecDeque::with_capacity(ORM_PLAN_SHARD_CAP),
            })
        })
    })
}

struct OwnedPyPtr(*mut ffi::PyObject);

impl Drop for OwnedPyPtr {
    fn drop(&mut self) {
        if !self.0.is_null() {
            // SAFETY: `self.0` is an owned `PyObject*` under an active `Python<'_>` token.
            unsafe {
                ffi::Py_DECREF(self.0);
            }
        }
    }
}

#[inline]
fn hash_kwnames_tuple(py: Python<'_>, kwnames: &Bound<'_, PyTuple>) -> PyResult<u64> {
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

#[inline]
fn orm_plan_shard_index(orm_cls_ptr: usize, schema_cls_ptr: usize, fields_hash: u64) -> usize {
    let mixed = (orm_cls_ptr as u64).rotate_right(4)
        ^ (schema_cls_ptr as u64).rotate_right(7)
        ^ fields_hash;
    (mixed as usize) & (ORM_PLAN_SHARDS - 1)
}

fn get_collections_abc_mapping(py: Python<'_>) -> Option<&Py<PyType>> {
    COLLECTIONS_ABC_MAPPING
        .get_or_init(py, || {
            py.import("collections.abc")
                .ok()
                .and_then(|m| m.getattr(intern!(py, "Mapping")).ok())
                .and_then(|t| t.cast_into::<PyType>().ok())
                .map(Bound::unbind)
        })
        .as_ref()
}

fn resolve_loaded_type<'py>(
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

fn lookup_in_mro<'py>(
    py: Python<'py>,
    mro: &Bound<'py, PyTuple>,
    key_ptr: *mut ffi::PyObject,
) -> PyResult<Option<Bound<'py, PyAny>>> {
    for base in mro.iter() {
        let base_ptr = base.as_ptr();
        // SAFETY: `base_ptr` is a live `PyTypeObject*` from `__mro__` under `py`;
        // `PyType_GetDict` returns a new strong reference to the type's `__dict__`.
        let dict_ptr = unsafe {
            if ffi::PyType_Check(base_ptr) == 0 {
                continue;
            }
            ffi::PyType_GetDict(base_ptr as *mut ffi::PyTypeObject)
        };
        if dict_ptr.is_null() {
            // SAFETY: `PyErr_Occurred` is safe while attached to Python.
            if unsafe { !ffi::PyErr_Occurred().is_null() } {
                return Err(PyErr::fetch(py));
            }
            continue;
        }
        // SAFETY: `dict_ptr` is a freshly owned `PyObject*` from `PyType_GetDict`.
        let dict_bound = unsafe { Bound::from_owned_ptr(py, dict_ptr) };
        // SAFETY: `py` witnesses the attached GIL and `dict_bound` holds a live owned `PyObject*`.
        if unsafe { ffi::PyDict_Check(dict_bound.as_ptr()) == 0 } {
            continue;
        }
        // SAFETY: `dict_bound.as_ptr()` is a valid `PyDict*` and `key_ptr` is a live `PyObject*`.
        if let Some(val_ptr) = unsafe { dict_get_item_ref(py, dict_bound.as_ptr(), key_ptr)? } {
            // SAFETY: `val_ptr` is a freshly owned `PyObject*` from `dict_get_item_ref`.
            return Ok(Some(unsafe { Bound::from_owned_ptr(py, val_ptr) }));
        }
    }
    Ok(None)
}

fn classify_orm_field<'py>(
    py: Python<'py>,
    mro: &Bound<'py, PyTuple>,
    key_ptr: *mut ffi::PyObject,
) -> PyResult<(FieldExtractKind, bool, bool)> {
    let Some(desc) = lookup_in_mro(py, mro, key_ptr)? else {
        return Ok((FieldExtractKind::DictFirstPlain, false, false));
    };

    if let Some(sa_inst_ty) = resolve_loaded_type(
        py,
        &SA_INSTRUMENTED_ATTR,
        "sqlalchemy.orm.attributes",
        "InstrumentedAttribute",
    ) && desc.is_instance(sa_inst_ty.bind(py))?
    {
        let prop = desc.getattr(intern!(py, "property"))?;
        let sa_col_ty = resolve_loaded_type(
            py,
            &SA_COLUMN_PROPERTY,
            "sqlalchemy.orm.properties",
            "ColumnProperty",
        );
        let sa_rel_ty = resolve_loaded_type(
            py,
            &SA_RELATIONSHIP_PROPERTY,
            "sqlalchemy.orm.relationships",
            "RelationshipProperty",
        );
        let is_scalar_col = sa_col_ty
            .is_some_and(|col_ty| prop.is_instance(col_ty.bind(py)).unwrap_or(false))
            && sa_rel_ty.is_some_and(|rel_ty| !prop.is_instance(rel_ty.bind(py)).unwrap_or(true));
        if is_scalar_col {
            return Ok((FieldExtractKind::DictFirstScalar, true, false));
        }
        return Ok((FieldExtractKind::GetAttr, true, false));
    }

    for (slot, attr) in [
        (&DJANGO_FWD_MANY_TO_ONE, "ForwardManyToOneDescriptor"),
        (&DJANGO_REV_ONE_TO_ONE, "ReverseOneToOneDescriptor"),
        (&DJANGO_REV_MANY_TO_ONE, "ReverseManyToOneDescriptor"),
        (&DJANGO_MANY_TO_MANY, "ManyToManyDescriptor"),
    ] {
        if let Some(rel_ty) = resolve_loaded_type(
            py,
            slot,
            "django.db.models.fields.related_descriptors",
            attr,
        ) && desc.is_instance(rel_ty.bind(py))?
        {
            return Ok((FieldExtractKind::GetAttrDjangoRelation, false, true));
        }
    }

    if let Some(def_ty) = resolve_loaded_type(
        py,
        &DJANGO_DEFERRED_ATTR,
        "django.db.models.query_utils",
        "DeferredAttribute",
    ) && desc.is_instance(def_ty.bind(py))?
    {
        return Ok((FieldExtractKind::DictFirstScalar, false, true));
    }

    Ok((FieldExtractKind::GetAttr, false, false))
}

impl OrmExtractionPlan {
    fn matches(
        &self,
        py: Python<'_>,
        orm_cls_ptr: usize,
        schema_cls_ptr: usize,
        kwnames: &Bound<'_, PyTuple>,
    ) -> bool {
        if !self.matches_classes(py, orm_cls_ptr, schema_cls_ptr) {
            return false;
        }
        if self.field_names.len() != kwnames.len() {
            return false;
        }
        let kwnames_ptr = kwnames.as_ptr();
        for (i, expected) in self.field_names.iter().enumerate() {
            // SAFETY: `i < kwnames.len()` is in bounds of live `PyTuple` `kwnames`.
            let item_ptr = unsafe { ffi::PyTuple_GET_ITEM(kwnames_ptr, i as ffi::Py_ssize_t) };
            // SAFETY: `py` witnesses the attached GIL and `item_ptr` is a non-null borrowed element of live `kwnames`.
            if unsafe { ffi::PyUnicode_Check(item_ptr) == 0 } {
                return false;
            }
            // SAFETY: `PyUnicode_Check(item_ptr) != 0` was just verified and `item_ptr` stays alive via `kwnames`.
            let s =
                unsafe { Bound::from_borrowed_ptr(py, item_ptr).cast_into_unchecked::<PyString>() };
            if s.to_str().ok() != Some(expected.as_str()) {
                return false;
            }
        }
        true
    }

    fn matches_classes(&self, py: Python<'_>, orm_cls_ptr: usize, schema_cls_ptr: usize) -> bool {
        if self.orm_cls_ptr != orm_cls_ptr || self.schema_cls_ptr != schema_cls_ptr {
            return false;
        }
        let Some(orm_ref) = &self.orm_cls_ref else {
            return false;
        };
        let Some(schema_ref) = &self.schema_cls_ref else {
            return false;
        };
        orm_ref
            .bind(py)
            .upgrade()
            .is_some_and(|o| o.as_ptr() as usize == orm_cls_ptr)
            && schema_ref
                .bind(py)
                .upgrade()
                .is_some_and(|s| s.as_ptr() as usize == schema_cls_ptr)
    }
}

fn compile_orm_extraction_plan<'py>(
    py: Python<'py>,
    orm_cls: &Bound<'py, PyType>,
    schema_type: &Bound<'py, PyAny>,
    schema_entry: &TypeDispatchEntry,
    kwnames: &Bound<'py, PyTuple>,
) -> PyResult<OrmExtractionPlan> {
    let mro_any = orm_cls.getattr(intern!(py, "__mro__"))?;
    let mro = mro_any.cast::<PyTuple>()?;
    let n = kwnames.len();
    let kwnames_ptr = kwnames.as_ptr();
    let mut field_names = Vec::with_capacity(n);
    let mut strategies = Vec::with_capacity(n);
    let mut needs_dict = false;
    let mut seen_sa = false;
    let mut seen_django = false;

    for i in 0..n {
        // SAFETY: `i < n` is in bounds of live `PyTuple` `kwnames`.
        let key_ptr = unsafe { ffi::PyTuple_GET_ITEM(kwnames_ptr, i as ffi::Py_ssize_t) };
        // SAFETY: `py` witnesses the attached GIL and `key_ptr` is a non-null borrowed element of `kwnames`.
        let key_bound = unsafe { Bound::from_borrowed_ptr(py, key_ptr) };
        let name = key_bound
            .cast::<PyString>()
            .map_err(|_| PyTypeError::new_err("keywords must be strings"))?
            .to_str()?
            .to_owned();
        let (kind, is_sa, is_django) = classify_orm_field(py, mro, key_ptr)?;
        if matches!(
            kind,
            FieldExtractKind::DictFirstScalar | FieldExtractKind::DictFirstPlain
        ) {
            needs_dict = true;
        }
        seen_sa |= is_sa;
        seen_django |= is_django;
        field_names.push(name);
        strategies.push(kind);
    }

    let is_sqlalchemy_orm =
        seen_sa || lookup_in_mro(py, mro, intern!(py, "_sa_class_manager").as_ptr())?.is_some();
    let is_django_orm =
        seen_django || lookup_in_mro(py, mro, intern!(py, "_meta").as_ptr())?.is_some();
    let col_plan = build_column_permutation_plan(py, schema_entry, schema_type, kwnames);
    let orm_cls_ref = PyWeakrefReference::new(orm_cls.as_any())
        .ok()
        .map(Bound::unbind);
    let schema_cls_ref = PyWeakrefReference::new(schema_type).ok().map(Bound::unbind);

    Ok(OrmExtractionPlan {
        orm_cls_ref,
        schema_cls_ref,
        orm_cls_ptr: orm_cls.as_ptr() as usize,
        schema_cls_ptr: schema_type.as_ptr() as usize,
        field_names,
        strategies,
        needs_dict,
        is_sqlalchemy_orm,
        is_django_orm,
        col_plan,
    })
}

fn lookup_or_compile_orm_plan<'py>(
    py: Python<'py>,
    orm_cls: &Bound<'py, PyType>,
    schema_type: &Bound<'py, PyAny>,
    schema_entry: &TypeDispatchEntry,
    kwnames: &Bound<'py, PyTuple>,
    fields_hash: u64,
) -> PyResult<Arc<OrmExtractionPlan>> {
    let orm_cls_ptr = orm_cls.as_ptr() as usize;
    let schema_cls_ptr = schema_type.as_ptr() as usize;
    let shard_idx = orm_plan_shard_index(orm_cls_ptr, schema_cls_ptr, fields_hash);
    let key = (orm_cls_ptr, schema_cls_ptr, fields_hash);

    let cached = orm_plan_shards()[shard_idx]
        .read()
        .ok()
        .and_then(|guard| guard.map.get(&key).cloned());
    if let Some(plan) = cached
        && plan.matches(py, orm_cls_ptr, schema_cls_ptr, kwnames)
    {
        return Ok(plan);
    }

    let plan = Arc::new(compile_orm_extraction_plan(
        py,
        orm_cls,
        schema_type,
        schema_entry,
        kwnames,
    )?);
    if plan.orm_cls_ref.is_some() && plan.schema_cls_ref.is_some() {
        let mut evicted: Vec<Arc<OrmExtractionPlan>> = Vec::new();
        if let Ok(mut shard) = orm_plan_shards()[shard_idx].write() {
            if let Some(prev) = shard.map.insert(key, Arc::clone(&plan)) {
                evicted.push(prev);
            } else {
                shard.order.push_back(key);
                while shard.map.len() > ORM_PLAN_SHARD_CAP {
                    let Some(old_key) = shard.order.pop_front() else {
                        break;
                    };
                    if old_key != key
                        && let Some(old_plan) = shard.map.remove(&old_key)
                    {
                        evicted.push(old_plan);
                    }
                }
            }
        }
        drop(evicted);
    }
    Ok(plan)
}

#[inline]
fn sa_unloaded_contains<'py>(
    py: Python<'py>,
    orm_ptr: *mut ffi::PyObject,
    inst_dict_ptr: *mut ffi::PyObject,
    is_sqlalchemy_orm: bool,
    sa_unloaded_cache: &mut Option<Option<Bound<'py, PyAny>>>,
    key_ptr: *mut ffi::PyObject,
) -> PyResult<bool> {
    let unloaded_opt = if let Some(cached) = sa_unloaded_cache.as_ref() {
        cached
    } else {
        let resolved = if !inst_dict_ptr.is_null() {
            // SAFETY: `inst_dict_ptr` is a valid `PyDict*` under `py`.
            unsafe {
                dict_get_item_ref(
                    py,
                    inst_dict_ptr,
                    intern!(py, "_sa_instance_state").as_ptr(),
                )?
            }
            .and_then(|state_ptr| {
                // SAFETY: `state_ptr` is a freshly owned `PyObject*`.
                let state = unsafe { Bound::from_owned_ptr(py, state_ptr) };
                state.getattr(intern!(py, "unloaded")).ok()
            })
        } else if is_sqlalchemy_orm {
            // SAFETY: `orm_ptr` is a live `PyObject*` under `py`.
            let orm_bound = unsafe { Bound::from_borrowed_ptr(py, orm_ptr) };
            orm_bound
                .getattr(intern!(py, "_sa_instance_state"))
                .ok()
                .and_then(|s| s.getattr(intern!(py, "unloaded")).ok())
        } else {
            None
        };
        *sa_unloaded_cache = Some(resolved);
        sa_unloaded_cache.as_ref().expect("initialized above")
    };
    let Some(unloaded_set) = unloaded_opt else {
        return Ok(false);
    };
    // SAFETY: `unloaded_set.as_ptr()` and `key_ptr` are live `PyObject*` references under `py`.
    if unsafe { ffi::PyAnySet_Check(unloaded_set.as_ptr()) != 0 } {
        // SAFETY: `PyAnySet_Check` succeeded above and `key_ptr` is a valid hashable `PyObject*` under `py`.
        let rc = unsafe { ffi::PySet_Contains(unloaded_set.as_ptr(), key_ptr) };
        return match rc {
            1 => Ok(true),
            0 => Ok(false),
            _ => Err(PyErr::fetch(py)),
        };
    }
    // SAFETY: `py` witnesses the attached GIL and `key_ptr` is a live borrowed `PyObject*`.
    let key_bound = unsafe { Bound::from_borrowed_ptr(py, key_ptr) };
    unloaded_set.contains(&key_bound)
}

#[inline]
fn mapping_or_dict_contains<'py>(
    py: Python<'py>,
    container: &Bound<'py, PyAny>,
    key_ptr: *mut ffi::PyObject,
) -> PyResult<bool> {
    // SAFETY: `container.as_ptr()` and `key_ptr` are live `PyObject*` references under `py`.
    if unsafe { ffi::PyDict_Check(container.as_ptr()) != 0 } {
        // SAFETY: `container.as_ptr()` is a valid `PyDict*` and `key_ptr` is a live `PyObject*` under `py`.
        if let Some(val_ptr) = unsafe { dict_get_item_ref(py, container.as_ptr(), key_ptr)? } {
            // SAFETY: `dict_get_item_ref` returned a freshly owned reference to release.
            unsafe { ffi::Py_DECREF(val_ptr) };
            return Ok(true);
        }
        return Ok(false);
    }
    // SAFETY: `py` witnesses the attached GIL and `key_ptr` is a live borrowed `PyObject*`.
    let key_bound = unsafe { Bound::from_borrowed_ptr(py, key_ptr) };
    container.contains(&key_bound)
}

struct DjangoRelationCaches<'py> {
    fields_cache: Option<Bound<'py, PyAny>>,
    prefetch_cache: Option<Bound<'py, PyAny>>,
}

#[inline]
fn django_relation_is_cached<'py>(
    py: Python<'py>,
    orm_ptr: *mut ffi::PyObject,
    inst_dict_ptr: *mut ffi::PyObject,
    django_caches: &mut Option<DjangoRelationCaches<'py>>,
    key_ptr: *mut ffi::PyObject,
) -> PyResult<bool> {
    let caches = if let Some(cached) = django_caches.as_ref() {
        cached
    } else {
        let state_opt: Option<Bound<'py, PyAny>> = if !inst_dict_ptr.is_null() {
            // SAFETY: `inst_dict_ptr` is a valid `PyDict*` under `py`.
            unsafe { dict_get_item_ref(py, inst_dict_ptr, intern!(py, "_state").as_ptr())? }
                // SAFETY: `p` is a non-null freshly owned `PyObject*` from `dict_get_item_ref`.
                .map(|p| unsafe { Bound::from_owned_ptr(py, p) })
        } else {
            // SAFETY: `orm_ptr` is a live `PyObject*` under `py`.
            let orm_bound = unsafe { Bound::from_borrowed_ptr(py, orm_ptr) };
            orm_bound.getattr(intern!(py, "_state")).ok()
        };
        let fields_cache = state_opt
            .as_ref()
            .and_then(|s| s.getattr(intern!(py, "fields_cache")).ok());
        let prefetch_cache = if !inst_dict_ptr.is_null() {
            // SAFETY: `inst_dict_ptr` is a valid `PyDict*` under `py`.
            unsafe {
                dict_get_item_ref(
                    py,
                    inst_dict_ptr,
                    intern!(py, "_prefetched_objects_cache").as_ptr(),
                )?
            }
            // SAFETY: `p` is a non-null freshly owned `PyObject*` from `dict_get_item_ref`.
            .map(|p| unsafe { Bound::from_owned_ptr(py, p) })
        } else {
            None
        }
        .or_else(|| {
            state_opt
                .as_ref()
                .and_then(|s| s.getattr(intern!(py, "_prefetched_objects_cache")).ok())
        })
        .or_else(|| {
            // SAFETY: `py` witnesses the attached GIL and `orm_ptr` is a live borrowed `PyObject*`.
            let orm_bound = unsafe { Bound::from_borrowed_ptr(py, orm_ptr) };
            orm_bound
                .getattr(intern!(py, "_prefetched_objects_cache"))
                .ok()
        });
        *django_caches = Some(DjangoRelationCaches {
            fields_cache,
            prefetch_cache,
        });
        django_caches.as_ref().expect("initialized above")
    };

    if let Some(fc) = &caches.fields_cache
        && mapping_or_dict_contains(py, fc, key_ptr)?
    {
        return Ok(true);
    }
    if let Some(pc) = &caches.prefetch_cache
        && mapping_or_dict_contains(py, pc, key_ptr)?
    {
        return Ok(true);
    }
    Ok(false)
}

/// # Safety
/// `py` witnesses the attached thread state; `orm_ptr` is a valid non-null borrowed
/// `PyObject*`, `kwnames` contains validated `PyString` keys matching `plan.field_names`,
/// and the caller adopts the returned freshly owned `PyObject*`.
unsafe fn hydrate_orm_with_plan<'py>(
    py: Python<'py>,
    schema_type: &Bound<'py, PyAny>,
    orm_ptr: *mut ffi::PyObject,
    kwnames: &Bound<'py, PyTuple>,
    plan: &OrmExtractionPlan,
    no_lazy_load: bool,
) -> PyResult<*mut ffi::PyObject> {
    let n = kwnames.len();
    if n == 0 {
        let mut dummy: [*mut ffi::PyObject; 1] = [ptr::null_mut()];
        // SAFETY: `schema_type` is a valid callable `PyObject*` under `py`.
        let res = unsafe {
            ffi::PyObject_Vectorcall(
                schema_type.as_ptr(),
                dummy.as_mut_ptr().add(1),
                ffi::PY_VECTORCALL_ARGUMENTS_OFFSET,
                ptr::null_mut(),
            )
        };
        if res.is_null() {
            return Err(PyErr::fetch(py));
        }
        return Ok(res);
    }

    let _inst_dict_guard = if plan.needs_dict || no_lazy_load {
        // SAFETY: `orm_ptr` is a valid `PyObject*` under `py`; `PyObject_GenericGetDict` returns
        // a fresh owned `PyDict*` or NULL with `AttributeError` on slotted objects.
        let dict_ptr = unsafe { ffi::PyObject_GenericGetDict(orm_ptr, ptr::null_mut()) };
        if dict_ptr.is_null() {
            // SAFETY: `py` witnesses the attached GIL when clearing the pending `AttributeError`.
            unsafe { ffi::PyErr_Clear() };
            OwnedPyPtr(ptr::null_mut())
        } else {
            OwnedPyPtr(dict_ptr)
        }
    } else {
        OwnedPyPtr(ptr::null_mut())
    };
    let inst_dict_ptr =
        // SAFETY: `_inst_dict_guard.0` is a live non-null owned `PyObject*` when `!is_null()`.
        if !_inst_dict_guard.0.is_null() && unsafe { ffi::PyDict_Check(_inst_dict_guard.0) != 0 } {
            _inst_dict_guard.0
        } else {
            ptr::null_mut()
        };

    let kwnames_ptr = kwnames.as_ptr();
    let mut owned_ptrs = OwnedPtrs::with_capacity(n);
    let mut sa_unloaded_cache: Option<Option<Bound<'py, PyAny>>> = None;
    let mut django_caches: Option<DjangoRelationCaches<'py>> = None;

    for i in 0..n {
        // SAFETY: `i < n` is in bounds of live `PyTuple` `kwnames`.
        let key_ptr = unsafe { ffi::PyTuple_GET_ITEM(kwnames_ptr, i as ffi::Py_ssize_t) };
        let strategy = plan.strategies[i];
        match strategy {
            FieldExtractKind::DictFirstScalar | FieldExtractKind::DictFirstPlain => {
                // SAFETY: `inst_dict_ptr` is a verified `PyDict*` and `key_ptr` is a live `PyObject*` under `py`.
                if !inst_dict_ptr.is_null()
                    && let Some(val_ptr) = unsafe { dict_get_item_ref(py, inst_dict_ptr, key_ptr)? }
                {
                    owned_ptrs.set(i, val_ptr);
                    continue;
                }
                if no_lazy_load
                    && (strategy == FieldExtractKind::DictFirstScalar
                        || sa_unloaded_contains(
                            py,
                            orm_ptr,
                            inst_dict_ptr,
                            plan.is_sqlalchemy_orm,
                            &mut sa_unloaded_cache,
                            key_ptr,
                        )?)
                {
                    return Err(crate::errors::lazy_load_error(
                        py,
                        format!(
                            "Cannot access unloaded attribute '{}' with no_lazy_load=True",
                            plan.field_names[i]
                        ),
                    ));
                }
            }
            FieldExtractKind::GetAttr => {
                if no_lazy_load
                    && sa_unloaded_contains(
                        py,
                        orm_ptr,
                        inst_dict_ptr,
                        plan.is_sqlalchemy_orm,
                        &mut sa_unloaded_cache,
                        key_ptr,
                    )?
                {
                    return Err(crate::errors::lazy_load_error(
                        py,
                        format!(
                            "Cannot access unloaded attribute '{}' with no_lazy_load=True",
                            plan.field_names[i]
                        ),
                    ));
                }
            }
            FieldExtractKind::GetAttrDjangoRelation => {
                if no_lazy_load
                    && plan.is_django_orm
                    && !django_relation_is_cached(
                        py,
                        orm_ptr,
                        inst_dict_ptr,
                        &mut django_caches,
                        key_ptr,
                    )?
                {
                    return Err(crate::errors::lazy_load_error(
                        py,
                        format!(
                            "Cannot access unloaded Django relation '{}' with no_lazy_load=True",
                            plan.field_names[i]
                        ),
                    ));
                }
            }
        }

        // SAFETY: `orm_ptr` and `key_ptr` are valid live `PyObject*` references under `py`.
        let attr_ptr = unsafe { ffi::PyObject_GetAttr(orm_ptr, key_ptr) };
        if attr_ptr.is_null() {
            return Err(PyErr::fetch(py));
        }
        owned_ptrs.set(i, attr_ptr);
    }

    let res = match &plan.col_plan {
        // SAFETY: `schema_type` is callable and `owned_ptrs` holds live owned `PyObject*` values
        // across `PyObject_Vectorcall`; slot 0 is reserved for `PY_VECTORCALL_ARGUMENTS_OFFSET`.
        ColumnPermutationPlan::Identity(count) => unsafe {
            ffi::PyObject_Vectorcall(
                schema_type.as_ptr(),
                owned_ptrs.as_mut_buf_ptr().add(1),
                *count | ffi::PY_VECTORCALL_ARGUMENTS_OFFSET,
                ptr::null_mut(),
            )
        },
        // SAFETY: `perm` indices are `< n` and all `owned_ptrs` slots `0..n` are populated.
        ColumnPermutationPlan::Permuted(perm) => unsafe {
            call_vectorcall_permuted_borrowed(
                schema_type.as_ptr(),
                owned_ptrs.as_items_slice(),
                perm,
            )
        },
        // SAFETY: `kwnames_ptr` is a `PyTuple*` of length `n` matching `owned_ptrs`.
        ColumnPermutationPlan::Keywords => unsafe {
            ffi::PyObject_Vectorcall(
                schema_type.as_ptr(),
                owned_ptrs.as_mut_buf_ptr().add(1),
                ffi::PY_VECTORCALL_ARGUMENTS_OFFSET,
                kwnames_ptr,
            )
        },
    };
    if res.is_null() {
        return Err(PyErr::fetch(py));
    }
    Ok(res)
}

fn is_batch_iterable(py: Python<'_>, orm_obj: &Bound<'_, PyAny>) -> PyResult<bool> {
    let ptr = orm_obj.as_ptr();
    // SAFETY: `ptr` is a live `PyObject*` bound to `py`.
    let is_builtin_non_batch = unsafe {
        ffi::PyUnicode_Check(ptr) != 0
            || ffi::PyBytes_Check(ptr) != 0
            || ffi::PyByteArray_Check(ptr) != 0
            || ffi::PyMemoryView_Check(ptr) != 0
            || ffi::PyDict_Check(ptr) != 0
    };
    if is_builtin_non_batch {
        return Ok(false);
    }
    if let Some(mapping_abc) = get_collections_abc_mapping(py)
        && orm_obj.is_instance(mapping_abc.bind(py))?
    {
        return Ok(false);
    }
    if let Some(base_row_ty) = get_sqlalchemy_base_row_type(py)
        && orm_obj.is_instance(base_row_ty.bind(py))?
    {
        return Ok(false);
    }
    for attr in [
        intern!(py, "_sa_instance_state"),
        intern!(py, "_state"),
        intern!(py, "__pydantic_serializer__"),
        intern!(py, "__struct_fields__"),
        intern!(py, "__dataclass_fields__"),
        intern!(py, "__attrs_attrs__"),
    ] {
        if orm_obj.hasattr(attr)? {
            return Ok(false);
        }
    }
    // SAFETY: `ptr` is a live `PyObject*` bound to `py`.
    if unsafe { ffi::PyIter_Check(ptr) != 0 || ffi::PyAnySet_Check(ptr) != 0 } {
        return Ok(true);
    }
    orm_obj.hasattr(intern!(py, "__iter__"))
}

#[inline]
fn resolve_batch_item_plan<'py>(
    py: Python<'py>,
    elem_ptr: *mut ffi::PyObject,
    schema_type: &Bound<'py, PyAny>,
    entry: &TypeDispatchEntry,
    kwnames: &Bound<'py, PyTuple>,
    fields_hash: u64,
    last_plan: &mut Option<(usize, Arc<OrmExtractionPlan>)>,
    verify_weakrefs: bool,
) -> PyResult<Arc<OrmExtractionPlan>> {
    // SAFETY: `elem_ptr` is a live `PyObject*` under `py`, so `Py_TYPE(elem_ptr)` is valid.
    let orm_cls_ptr = unsafe { ffi::Py_TYPE(elem_ptr) as usize };
    if let Some((last_ptr, cached)) = last_plan.as_ref()
        && *last_ptr == orm_cls_ptr
        && (!verify_weakrefs
            || cached.matches_classes(py, orm_cls_ptr, schema_type.as_ptr() as usize))
    {
        return Ok(Arc::clone(cached));
    }
    // SAFETY: `Py_TYPE(elem_ptr)` is a valid `PyTypeObject*`.
    let elem_cls = unsafe {
        Bound::from_borrowed_ptr(py, orm_cls_ptr as *mut ffi::PyObject)
            .cast_into_unchecked::<PyType>()
    };
    let plan = lookup_or_compile_orm_plan(py, &elem_cls, schema_type, entry, kwnames, fields_hash)?;
    *last_plan = Some((orm_cls_ptr, Arc::clone(&plan)));
    Ok(plan)
}

/// Project an ORM instance (or batch iterable of ORM instances) into `schema_type` via weakref-guarded `DictFirst`/`GetAttr` plans and `PyObject_Vectorcall`.
#[pyfunction]
#[pyo3(signature = (schema_type, orm_obj, fields=None, *, no_lazy_load=false))]
pub fn orm_to_struct_vectorcall<'py>(
    py: Python<'py>,
    schema_type: &Bound<'py, PyAny>,
    orm_obj: &Bound<'py, PyAny>,
    fields: Option<&Bound<'py, PyAny>>,
    no_lazy_load: bool,
) -> PyResult<Bound<'py, PyAny>> {
    let dispatch_box = lookup_or_create_dispatch_box(py, schema_type)?;
    let entry = &dispatch_box.get().entry;
    let explicit_fields = fields.is_some_and(|f| !f.is_none());
    let kwnames = normalize_columns_tuple_with_entry(py, fields, schema_type, entry)?;
    if explicit_fields {
        validate_unique_kwnames(&kwnames)?;
    }
    let fields_hash = hash_kwnames_tuple(py, &kwnames)?;
    let obj_ptr = orm_obj.as_ptr();

    // SAFETY: `py` witnesses the attached GIL; `PyList` items are snapshotted via `Py_NewRef`
    // inside a critical section, `PyTuple` elements stay borrowed from `orm_obj`,
    // `PyList_SET_ITEM` steals each freshly owned hydrated pointer into `out_list` (decref'd on
    // error), and `Bound::from_owned_ptr` adopts the non-null owned result.
    unsafe {
        if ffi::PyList_Check(obj_ptr) != 0 {
            let snapshot = PyListSnapshot {
                items: snapshot_pylist_items(py, obj_ptr),
            };
            let len = snapshot.items.len();
            let out_list = ffi::PyList_New(len as ffi::Py_ssize_t);
            if out_list.is_null() {
                return Err(PyErr::fetch(py));
            }
            let mut last_plan: Option<(usize, Arc<OrmExtractionPlan>)> = None;
            for (i, &elem_ptr) in snapshot.items.iter().enumerate() {
                let plan = match resolve_batch_item_plan(
                    py,
                    elem_ptr,
                    schema_type,
                    entry,
                    &kwnames,
                    fields_hash,
                    &mut last_plan,
                    false,
                ) {
                    Ok(p) => p,
                    Err(err) => {
                        ffi::Py_DECREF(out_list);
                        return Err(err);
                    }
                };
                match hydrate_orm_with_plan(
                    py,
                    schema_type,
                    elem_ptr,
                    &kwnames,
                    &plan,
                    no_lazy_load,
                ) {
                    Ok(hydrated) => {
                        ffi::PyList_SET_ITEM(out_list, i as ffi::Py_ssize_t, hydrated);
                    }
                    Err(err) => {
                        ffi::Py_DECREF(out_list);
                        return Err(err);
                    }
                }
            }
            return Ok(Bound::from_owned_ptr(py, out_list));
        }

        if ffi::PyTuple_Check(obj_ptr) != 0 {
            let len = ffi::PyTuple_GET_SIZE(obj_ptr);
            let out_list = ffi::PyList_New(len);
            if out_list.is_null() {
                return Err(PyErr::fetch(py));
            }
            let mut last_plan: Option<(usize, Arc<OrmExtractionPlan>)> = None;
            for i in 0..len {
                let elem_ptr = ffi::PyTuple_GET_ITEM(obj_ptr, i);
                let plan = match resolve_batch_item_plan(
                    py,
                    elem_ptr,
                    schema_type,
                    entry,
                    &kwnames,
                    fields_hash,
                    &mut last_plan,
                    false,
                ) {
                    Ok(p) => p,
                    Err(err) => {
                        ffi::Py_DECREF(out_list);
                        return Err(err);
                    }
                };
                match hydrate_orm_with_plan(
                    py,
                    schema_type,
                    elem_ptr,
                    &kwnames,
                    &plan,
                    no_lazy_load,
                ) {
                    Ok(hydrated) => {
                        ffi::PyList_SET_ITEM(out_list, i, hydrated);
                    }
                    Err(err) => {
                        ffi::Py_DECREF(out_list);
                        return Err(err);
                    }
                }
            }
            return Ok(Bound::from_owned_ptr(py, out_list));
        }
    }

    if is_batch_iterable(py, orm_obj)? {
        let out = PyList::empty(py);
        let mut last_plan: Option<(usize, Arc<OrmExtractionPlan>)> = None;
        for item_res in orm_obj.try_iter()? {
            let item = item_res?;
            let elem_ptr = item.as_ptr();
            let plan = resolve_batch_item_plan(
                py,
                elem_ptr,
                schema_type,
                entry,
                &kwnames,
                fields_hash,
                &mut last_plan,
                true,
            )?;
            // SAFETY: `elem_ptr` is alive in `item` and `kwnames` contains validated `PyString`s.
            let hydrated_ptr = unsafe {
                hydrate_orm_with_plan(py, schema_type, elem_ptr, &kwnames, &plan, no_lazy_load)?
            };
            // SAFETY: `hydrated_ptr` is a freshly owned `PyObject*` under `py`.
            let hydrated = unsafe { Bound::from_owned_ptr(py, hydrated_ptr) };
            out.append(hydrated)?;
        }
        return Ok(out.into_any());
    }

    // SAFETY: `obj_ptr` is a live `PyObject*` under `py`, so `Py_TYPE(obj_ptr)` is valid.
    let orm_cls = unsafe {
        Bound::from_borrowed_ptr(py, ffi::Py_TYPE(obj_ptr) as *mut ffi::PyObject)
            .cast_into_unchecked::<PyType>()
    };
    let plan = lookup_or_compile_orm_plan(py, &orm_cls, schema_type, entry, &kwnames, fields_hash)?;
    // SAFETY: `obj_ptr` is alive in `orm_obj` and `kwnames` contains validated `PyString`s.
    let res_ptr =
        unsafe { hydrate_orm_with_plan(py, schema_type, obj_ptr, &kwnames, &plan, no_lazy_load)? };
    // SAFETY: `res_ptr` is a freshly owned `PyObject*` under `py`.
    Ok(unsafe { Bound::from_owned_ptr(py, res_ptr) })
}

#[cfg(test)]
mod tests {
    use std::ffi::CString;
    use std::sync::{Arc, Barrier, Mutex};

    use pyo3::exceptions::PyRuntimeError;
    use pyo3::types::{PyCFunction, PyDict, PyModule};

    use super::*;

    /// Serializes tests that assert exact `UNWEAKREFABLE_LRU` residency or eviction behavior
    /// against concurrent LRU-filling tests in the same test binary.
    static LRU_TEST_GUARD: Mutex<()> = Mutex::new(());

    fn run_py_module<'py>(py: Python<'py>, code: &str, name: &str) -> Bound<'py, PyModule> {
        let c_code = CString::new(code).expect("valid CString python code");
        let c_file = CString::new(format!("{name}.py")).expect("valid CString filename");
        let c_name = CString::new(name).expect("valid CString module name");
        PyModule::from_code(py, c_code.as_c_str(), c_file.as_c_str(), c_name.as_c_str())
            .expect("compile python test module")
    }

    #[test]
    fn test_l1_l2_hit_parity_and_type_classification() {
        let (box_ptr_main, struct_cls_py) = Python::attach(|py| {
            let m = run_py_module(
                py,
                r#"
import dataclasses
import msgspec

class NormalStruct(msgspec.Struct):
    a: int
    b: str

class KwOnlyStruct(msgspec.Struct, kw_only=True):
    a: int
    b: str = "x"

class PartialKwStruct(NormalStruct, kw_only=True):
    c: int = 1

class ProtoFromString:
    @classmethod
    def FromString(cls, buf):
        return ("proto_fs", bytes(buf))

class ProtoFromBytes:
    @classmethod
    def from_bytes(cls, buf):
        return ("proto_fb", bytes(buf))

class FakeValidator:
    def validate_json(self, buf):
        return ("pyd_json", bytes(buf))
    def validate_python(self, obj):
        return ("pyd_py", obj)

class FakePydanticModel:
    __pydantic_validator__ = FakeValidator()

class FakePydanticFallback:
    @classmethod
    def model_validate_json(cls, buf):
        return ("pyd_mvj", bytes(buf))

@dataclasses.dataclass
class PlainDC:
    a: int
    b: str
"#,
                "test_classify_mod",
            );

            let normal = m.getattr("NormalStruct").unwrap();
            let b1 = lookup_or_create_dispatch_box(py, &normal).unwrap();
            assert_eq!(b1.get().entry.kind, DispatchKind::Msgspec);
            assert!(b1.get().entry.positional_safe);

            let b1_again = lookup_or_create_dispatch_box(py, &normal).unwrap();
            assert_eq!(b1.as_ptr(), b1_again.as_ptr());

            let kw = m.getattr("KwOnlyStruct").unwrap();
            let b_kw = lookup_or_create_dispatch_box(py, &kw).unwrap();
            assert_eq!(b_kw.get().entry.kind, DispatchKind::Msgspec);
            assert!(!b_kw.get().entry.positional_safe);

            let partial = m.getattr("PartialKwStruct").unwrap();
            let b_partial = lookup_or_create_dispatch_box(py, &partial).unwrap();
            assert_eq!(b_partial.get().entry.kind, DispatchKind::Msgspec);
            assert!(!b_partial.get().entry.positional_safe);

            let proto_fs = m.getattr("ProtoFromString").unwrap();
            let b_pfs = lookup_or_create_dispatch_box(py, &proto_fs).unwrap();
            assert_eq!(b_pfs.get().entry.kind, DispatchKind::Protobuf);

            let proto_fb = m.getattr("ProtoFromBytes").unwrap();
            let b_pfb = lookup_or_create_dispatch_box(py, &proto_fb).unwrap();
            assert_eq!(b_pfb.get().entry.kind, DispatchKind::Protobuf);

            let pyd = m.getattr("FakePydanticModel").unwrap();
            let b_pyd = lookup_or_create_dispatch_box(py, &pyd).unwrap();
            assert_eq!(b_pyd.get().entry.kind, DispatchKind::Pydantic);
            assert!(
                b_pyd
                    .get()
                    .entry
                    .pydantic_validate_python
                    .get(py)
                    .is_some_and(Option::is_some)
            );

            let pyd2 = m.getattr("FakePydanticFallback").unwrap();
            let b_pyd2 = lookup_or_create_dispatch_box(py, &pyd2).unwrap();
            assert_eq!(b_pyd2.get().entry.kind, DispatchKind::Pydantic);

            let dc = m.getattr("PlainDC").unwrap();
            let b_dc = lookup_or_create_dispatch_box(py, &dc).unwrap();
            assert_eq!(b_dc.get().entry.kind, DispatchKind::Generic);
            assert!(b_dc.get().entry.positional_safe);

            let builtins = py.import("builtins").unwrap();
            let int_ty = builtins.getattr("int").unwrap();
            let b_int = lookup_or_create_dispatch_box(py, &int_ty).unwrap();
            assert_eq!(b_int.get().entry.kind, DispatchKind::Generic);

            (b1.as_ptr() as usize, normal.unbind())
        });

        let worker = std::thread::spawn(move || {
            Python::attach(|py| {
                let cls = struct_cls_py.bind(py);
                let b_from_l2 = lookup_or_create_dispatch_box(py, cls).unwrap();
                assert_eq!(b_from_l2.as_ptr() as usize, box_ptr_main);
                let b_from_l1 = lookup_or_create_dispatch_box(py, cls).unwrap();
                assert_eq!(b_from_l1.as_ptr() as usize, box_ptr_main);
            });
        });
        worker.join().expect("worker thread joined");
    }

    #[test]
    fn test_dynamic_defstruct_gc_and_aba_safety() {
        Python::attach(|py| {
            let gc = py.import("gc").unwrap();
            let weakref = py.import("weakref").unwrap();
            let msgspec = py.import("msgspec").unwrap();
            let defstruct = msgspec.getattr("defstruct").unwrap();
            let builtins = py.import("builtins").unwrap();
            let int_ty = builtins.getattr("int").unwrap();
            let str_ty = builtins.getattr("str").unwrap();

            let mut weakrefs: Vec<(Py<PyAny>, usize)> = Vec::with_capacity(150);
            for i in 0..150usize {
                let fields = vec![
                    PyTuple::new(py, [PyString::new(py, "id").into_any(), int_ty.clone()])
                        .unwrap()
                        .into_any(),
                    PyTuple::new(py, [PyString::new(py, "name").into_any(), str_ty.clone()])
                        .unwrap()
                        .into_any(),
                ];
                let kwargs = PyDict::new(py);
                kwargs.set_item("module", "test_gc_mod").unwrap();
                let cls = defstruct
                    .call((format!("DynGcStruct_{i}"), fields), Some(&kwargs))
                    .unwrap();
                let cls_ptr = cls.as_ptr() as usize;
                let wr = weakref.getattr("ref").unwrap().call1((&cls,)).unwrap();

                let json_bytes = format!(r#"{{"id": {i}, "name": "n{i}"}}"#);
                let decoded =
                    decode_msgspec_from_slice(py, json_bytes.as_bytes(), Some(&cls), "json")
                        .unwrap();
                assert_eq!(
                    decoded.getattr("id").unwrap().extract::<usize>().unwrap(),
                    i
                );

                let grpc_decoded =
                    decode_grpc_payload_slice(py, json_bytes.as_bytes(), Some(&cls), "json")
                        .unwrap();
                assert_eq!(
                    grpc_decoded
                        .getattr("name")
                        .unwrap()
                        .extract::<String>()
                        .unwrap(),
                    format!("n{i}")
                );

                let row = PyTuple::new(
                    py,
                    [
                        i.into_pyobject(py).unwrap().into_any(),
                        format!("r{i}").into_pyobject(py).unwrap().into_any(),
                    ],
                )
                .unwrap();
                let hydrated = hydrate_one_vectorcall(py, &cls, row.as_any(), None).unwrap();
                assert_eq!(
                    hydrated.getattr("id").unwrap().extract::<usize>().unwrap(),
                    i
                );

                weakrefs.push((wr.unbind(), cls_ptr));
            }

            gc.call_method0("collect").unwrap();
            gc.call_method0("collect").unwrap();

            for (wr, cls_ptr) in &weakrefs {
                let alive = wr.bind(py).call0().unwrap();
                assert!(
                    alive.is_none(),
                    "dynamic defstruct at {cls_ptr:#x} leaked instead of being collected"
                );
            }

            let fresh_fields = vec![
                PyTuple::new(py, [PyString::new(py, "x").into_any(), int_ty.clone()])
                    .unwrap()
                    .into_any(),
            ];
            let fresh_kwargs = PyDict::new(py);
            fresh_kwargs.set_item("module", "test_gc_mod").unwrap();
            let fresh_cls = defstruct
                .call(("FreshAfterGc", fresh_fields), Some(&fresh_kwargs))
                .unwrap();
            let decoded =
                decode_msgspec_from_slice(py, br#"{"x": 99}"#, Some(&fresh_cls), "json").unwrap();
            assert_eq!(decoded.getattr("x").unwrap().extract::<i64>().unwrap(), 99);
        });
    }

    #[test]
    fn test_unweakrefable_lru_caching_eviction_and_unhashable_fallback() {
        let _lru_lock = LRU_TEST_GUARD.lock().unwrap_or_else(|e| e.into_inner());
        Python::attach(|py| {
            let m = run_py_module(
                py,
                r#"
from typing import Annotated
import msgspec

class Item(msgspec.Struct):
    v: int

def make_list_alias():
    return list[Item]

def make_union_type():
    return Item | int

def make_annotated(tag):
    return Annotated[Item, tag]

def make_annotated_int(tag):
    return Annotated[int, tag]

def make_unhashable():
    return Annotated[int, {"k": "v"}]
"#,
                "test_unweakrefable_mod",
            );

            let ga1 = m.call_method0("make_list_alias").unwrap();
            let ga2 = m.call_method0("make_list_alias").unwrap();
            let box1 = lookup_or_create_dispatch_box(py, &ga1).unwrap();
            let dec1 = box1
                .get()
                .entry
                .get_or_init_msgspec_decoder(py, &ga1, false)
                .unwrap()
                .as_ptr();
            let box2 = lookup_or_create_dispatch_box(py, &ga2).unwrap();
            let dec2 = box2
                .get()
                .entry
                .get_or_init_msgspec_decoder(py, &ga2, false)
                .unwrap()
                .as_ptr();
            assert_eq!(box1.as_ptr(), box2.as_ptr());
            assert_eq!(dec1, dec2);

            let list_decoded =
                decode_msgspec_from_slice(py, br#"[{"v": 1}, {"v": 2}]"#, Some(&ga2), "json")
                    .unwrap();
            assert_eq!(list_decoded.len().unwrap(), 2);

            let u1 = m.call_method0("make_union_type").unwrap();
            let u2 = m.call_method0("make_union_type").unwrap();
            let ub1 = lookup_or_create_dispatch_box(py, &u1).unwrap();
            let ub2 = lookup_or_create_dispatch_box(py, &u2).unwrap();
            assert_eq!(ub1.as_ptr(), ub2.as_ptr());
            let union_int = decode_msgspec_from_slice(py, b"42", Some(&u2), "json").unwrap();
            assert_eq!(union_int.extract::<i64>().unwrap(), 42);
            let union_item =
                decode_msgspec_from_slice(py, br#"{"v": 7}"#, Some(&u2), "json").unwrap();
            assert_eq!(
                union_item.getattr("v").unwrap().extract::<i64>().unwrap(),
                7
            );

            let a1 = m.call_method1("make_annotated", ("same-tag",)).unwrap();
            let a2 = m.call_method1("make_annotated", ("same-tag",)).unwrap();
            let ab1 = lookup_or_create_dispatch_box(py, &a1).unwrap();
            let ab2 = lookup_or_create_dispatch_box(py, &a2).unwrap();
            assert_eq!(ab1.as_ptr(), ab2.as_ptr());

            let unhashable = m.call_method0("make_unhashable").unwrap();
            let unhash_res =
                decode_msgspec_from_slice(py, b"123", Some(&unhashable), "json").unwrap();
            assert_eq!(unhash_res.extract::<i64>().unwrap(), 123);
            // SAFETY: `py` witnesses the attached thread state.
            assert!(unsafe { ffi::PyErr_Occurred().is_null() });

            let first_tag = ("lru_evict_cap_test", 0usize);
            let first_target = m.call_method1("make_annotated_int", (first_tag,)).unwrap();
            let first_box_ptr = lookup_or_create_dispatch_box(py, &first_target)
                .unwrap()
                .as_ptr() as usize;

            let mut last_box_ptr = 0usize;
            for i in 1..=260usize {
                let t = m
                    .call_method1("make_annotated_int", (("lru_evict_cap_test", i),))
                    .unwrap();
                let b = lookup_or_create_dispatch_box(py, &t).unwrap();
                if i == 260 {
                    last_box_ptr = b.as_ptr() as usize;
                }
            }

            let lru_len = unweakrefable_lru().lock().unwrap().len();
            assert!(
                lru_len <= UNWEAKREFABLE_LRU_CAP,
                "LRU exceeded cap: {lru_len} > {UNWEAKREFABLE_LRU_CAP}"
            );

            let last_again = m
                .call_method1("make_annotated_int", (("lru_evict_cap_test", 260usize),))
                .unwrap();
            let last_box_again = lookup_or_create_dispatch_box(py, &last_again).unwrap();
            assert_eq!(last_box_again.as_ptr() as usize, last_box_ptr);

            let first_again = m.call_method1("make_annotated_int", (first_tag,)).unwrap();
            let first_box_again = lookup_or_create_dispatch_box(py, &first_again).unwrap();
            assert_ne!(
                first_box_again.as_ptr() as usize,
                first_box_ptr,
                "oldest LRU entry should have been evicted after 260 inserts"
            );
        });
    }

    #[test]
    fn test_unweakrefable_lru_reentrant_eq_and_del_no_deadlock() {
        let _lru_lock = LRU_TEST_GUARD.lock().unwrap_or_else(|e| e.into_inner());
        Python::attach(|py| {
            let reenter_cb =
                PyCFunction::new_closure(py, None, None, |args, _| -> PyResult<Py<PyAny>> {
                    let inner_py = args.py();
                    let target = args.get_item(0)?;
                    let payload_obj = args.get_item(1)?;
                    let payload = payload_obj.extract::<Vec<u8>>()?;
                    let decoded =
                        decode_msgspec_from_slice(inner_py, &payload, Some(&target), "json")?;
                    Ok(decoded.unbind())
                })
                .unwrap();

            let m = run_py_module(
                py,
                r#"
from typing import Annotated

eq_reenter_count = 0
del_reenter_count = 0
reenter_fn = None

class ReentrantEqMeta:
    def __init__(self, key):
        self.key = key
    def __hash__(self):
        return hash(("reentrant_eq_meta", self.key))
    def __eq__(self, other):
        global eq_reenter_count
        if not isinstance(other, ReentrantEqMeta):
            return False
        if reenter_fn is not None:
            res = reenter_fn(list[int], b"[1, 2, 3]")
            assert res == [1, 2, 3]
            eq_reenter_count += 1
        return self.key == other.key

class ReentrantDelMeta:
    def __init__(self, key):
        self.key = key
    def __hash__(self):
        return hash(("reentrant_del_meta", self.key))
    def __eq__(self, other):
        return isinstance(other, ReentrantDelMeta) and self.key == other.key
    def __del__(self):
        global del_reenter_count
        if reenter_fn is not None:
            res = reenter_fn(list[int], b"[4, 5]")
            assert res == [4, 5]
            del_reenter_count += 1

def make_eq_annotated():
    return Annotated[int, ReentrantEqMeta("same")]

def make_del_annotated():
    return Annotated[int, ReentrantDelMeta("evict_me")]

def make_filler(i):
    return Annotated[int, ("del_filler", i)]
"#,
                "test_reentrant_lru_mod",
            );
            m.setattr("reenter_fn", reenter_cb).unwrap();

            let eq_t1 = m.call_method0("make_eq_annotated").unwrap();
            let eq_b1 = lookup_or_create_dispatch_box(py, &eq_t1).unwrap();
            let eq_t2 = m.call_method0("make_eq_annotated").unwrap();
            let eq_b2 = lookup_or_create_dispatch_box(py, &eq_t2).unwrap();
            assert_eq!(eq_b1.as_ptr(), eq_b2.as_ptr());
            assert!(
                m.getattr("eq_reenter_count")
                    .unwrap()
                    .extract::<usize>()
                    .unwrap()
                    >= 1,
                "re-entrant __eq__ callback must have run"
            );

            {
                let del_t = m.call_method0("make_del_annotated").unwrap();
                let res = decode_msgspec_from_slice(py, b"77", Some(&del_t), "json").unwrap();
                assert_eq!(res.extract::<i64>().unwrap(), 77);
            }

            for i in 0..265usize {
                let filler = m.call_method1("make_filler", (i,)).unwrap();
                let _ = lookup_or_create_dispatch_box(py, &filler).unwrap();
            }
            py.import("gc").unwrap().call_method0("collect").unwrap();

            assert!(
                m.getattr("del_reenter_count")
                    .unwrap()
                    .extract::<usize>()
                    .unwrap()
                    >= 1,
                "re-entrant __del__ callback must have run on LRU eviction without deadlocking"
            );
        });
    }

    #[test]
    fn test_grpc_dispatch_zero_probes_after_warmup() {
        Python::attach(|py| {
            let m = run_py_module(
                py,
                r#"
import dataclasses
import msgspec

class PlainStruct(msgspec.Struct):
    id: int
    label: str

try:
    class CountingMeta(type(msgspec.Struct)):
        probes = []
        def __getattribute__(cls, name):
            CountingMeta.probes.append(name)
            return super().__getattribute__(name)

    class TrackedStruct(msgspec.Struct, metaclass=CountingMeta):
        id: int
        label: str
except TypeError:
    class CountingMeta(type):
        probes = []
        def __getattribute__(cls, name):
            CountingMeta.probes.append(name)
            return super().__getattribute__(name)

    @dataclasses.dataclass
    class TrackedStruct(metaclass=CountingMeta):
        id: int
        label: str

class FakeProto:
    @classmethod
    def FromString(cls, buf):
        return ("proto", bytes(buf))

class FakePydValidator:
    def validate_json(self, buf):
        return ("pyd", bytes(buf))

class FakePyd:
    __pydantic_validator__ = FakePydValidator()
"#,
                "test_grpc_probes_mod",
            );

            let plain = m.getattr("PlainStruct").unwrap();
            let plain_decoded =
                decode_grpc_payload_slice(py, br#"{"id": 7, "label": "ok"}"#, Some(&plain), "json")
                    .unwrap();
            assert_eq!(
                plain_decoded
                    .getattr("id")
                    .unwrap()
                    .extract::<i64>()
                    .unwrap(),
                7
            );

            let tracked = m.getattr("TrackedStruct").unwrap();
            let meta = m.getattr("CountingMeta").unwrap();
            let msgpack_payload = py
                .import("msgspec.msgpack")
                .unwrap()
                .call_method1("encode", (tracked.call1((1, "warm")).unwrap(),))
                .unwrap()
                .extract::<Vec<u8>>()
                .unwrap();

            let json_payload = br#"{"id": 1, "label": "warm"}"#;
            let _ = decode_grpc_payload_slice(py, json_payload, Some(&tracked), "json").unwrap();
            let _ =
                decode_grpc_payload_slice(py, &msgpack_payload, Some(&tracked), "msgpack").unwrap();

            meta.getattr("probes")
                .unwrap()
                .call_method0("clear")
                .unwrap();

            for _ in 0..10 {
                let obj =
                    decode_grpc_payload_slice(py, json_payload, Some(&tracked), "json").unwrap();
                assert_eq!(obj.getattr("id").unwrap().extract::<i64>().unwrap(), 1);
                let mp_obj =
                    decode_grpc_payload_slice(py, &msgpack_payload, Some(&tracked), "msgpack")
                        .unwrap();
                assert_eq!(
                    mp_obj
                        .getattr("label")
                        .unwrap()
                        .extract::<String>()
                        .unwrap(),
                    "warm"
                );
            }

            let probes: Vec<String> = meta.getattr("probes").unwrap().extract().unwrap();
            for forbidden in [
                "FromString",
                "from_bytes",
                "__pydantic_validator__",
                "model_validate_json",
            ] {
                assert!(
                    !probes.iter().any(|p| p == forbidden),
                    "unexpected attribute probe {forbidden:?} after warmup; all probes: {probes:?}"
                );
            }

            let proto_cls = m.getattr("FakeProto").unwrap();
            let proto_res =
                decode_grpc_payload_slice(py, b"abc", Some(&proto_cls), "proto").unwrap();
            let (tag, data): (String, Vec<u8>) = proto_res.extract().unwrap();
            assert_eq!(tag, "proto");
            assert_eq!(data, b"abc");

            let pyd_cls = m.getattr("FakePyd").unwrap();
            let pyd_res = decode_grpc_payload_slice(py, b"{}", Some(&pyd_cls), "json").unwrap();
            let (ptag, pdata): (String, Vec<u8>) = pyd_res.extract().unwrap();
            assert_eq!(ptag, "pyd");
            assert_eq!(pdata, b"{}");
        });
    }

    #[test]
    fn test_mapping_hydration_wide_keyerror_and_non_keyerror_propagation() {
        Python::attach(|py| {
            let m = run_py_module(
                py,
                r#"
from collections.abc import Mapping
import msgspec

SmallStruct = msgspec.defstruct("SmallStruct", [("a", int), ("b", int), ("c", int)])
WideStruct = msgspec.defstruct("WideStruct", [(f"f{i}", int) for i in range(40)])

class CustomMapping(Mapping):
    def __init__(self, data, fallback_attrs=None, raise_on=None):
        self._data = data
        self._raise_on = raise_on
        if fallback_attrs:
            for k, v in fallback_attrs.items():
                setattr(self, k, v)
    def __getitem__(self, key):
        if key == self._raise_on:
            raise RuntimeError(f"boom-{key}")
        return self._data[key]
    def __iter__(self):
        return iter(self._data)
    def __len__(self):
        return len(self._data)

def make_wide_mapping():
    return CustomMapping({f"f{i}": i * 10 for i in range(40)})

def make_wide_keyerror_fallback():
    data = {f"f{i}": i for i in range(39)}
    return CustomMapping(data, fallback_attrs={"f39": 3900})

def make_wide_runtime_error():
    data = {f"f{i}": i for i in range(40)}
    return CustomMapping(data, raise_on="f25")

def make_small_keyerror_fallback():
    return CustomMapping({"a": 1, "b": 2}, fallback_attrs={"c": 300})

def make_small_runtime_error():
    return CustomMapping({"a": 1, "b": 2, "c": 3}, raise_on="b")
"#,
                "test_mapping_hydration_mod",
            );

            let wide_cls = m.getattr("WideStruct").unwrap();
            let wide_map = m.call_method0("make_wide_mapping").unwrap();
            let hydrated_wide = hydrate_one_vectorcall(py, &wide_cls, &wide_map, None).unwrap();
            assert_eq!(
                hydrated_wide
                    .getattr("f0")
                    .unwrap()
                    .extract::<i64>()
                    .unwrap(),
                0
            );
            assert_eq!(
                hydrated_wide
                    .getattr("f39")
                    .unwrap()
                    .extract::<i64>()
                    .unwrap(),
                390
            );

            let wide_fb = m.call_method0("make_wide_keyerror_fallback").unwrap();
            let hydrated_wide_fb = hydrate_one_vectorcall(py, &wide_cls, &wide_fb, None).unwrap();
            assert_eq!(
                hydrated_wide_fb
                    .getattr("f39")
                    .unwrap()
                    .extract::<i64>()
                    .unwrap(),
                3900
            );

            let wide_err_map = m.call_method0("make_wide_runtime_error").unwrap();
            let wide_err = hydrate_one_vectorcall(py, &wide_cls, &wide_err_map, None)
                .expect_err("RuntimeError inside wide __getitem__ must propagate");
            assert!(wide_err.is_instance_of::<PyRuntimeError>(py));
            assert!(wide_err.to_string().contains("boom-f25"));

            let small_cls = m.getattr("SmallStruct").unwrap();
            let small_fb = m.call_method0("make_small_keyerror_fallback").unwrap();
            let hydrated_small = hydrate_one_vectorcall(py, &small_cls, &small_fb, None).unwrap();
            assert_eq!(
                hydrated_small
                    .getattr("c")
                    .unwrap()
                    .extract::<i64>()
                    .unwrap(),
                300
            );

            let small_err_map = m.call_method0("make_small_runtime_error").unwrap();
            let small_err = hydrate_one_vectorcall(py, &small_cls, &small_err_map, None)
                .expect_err("RuntimeError inside small __getitem__ must propagate");
            assert!(small_err.is_instance_of::<PyRuntimeError>(py));
            assert!(small_err.to_string().contains("boom-b"));
        });
    }

    #[test]
    fn test_pylist_hydration_and_refcount_balance() {
        Python::attach(|py| {
            let sys = py.import("sys").unwrap();
            let m = run_py_module(
                py,
                r#"
import msgspec

class Row(msgspec.Struct):
    a: object
    b: object

class OrmRow:
    def __init__(self, a, b):
        self.a = a
        self.b = b

class BadOrmRow:
    def __init__(self, a):
        self.a = a
"#,
                "test_pylist_refcount_mod",
            );

            let row_cls = m.getattr("Row").unwrap();
            let sentinel = PyDict::new(py);
            let baseline_rc: isize = sys
                .call_method1("getrefcount", (&sentinel,))
                .unwrap()
                .extract()
                .unwrap();

            let row1 = PyList::new(py, [sentinel.as_any(), sentinel.as_any()]).unwrap();
            let rows = PyList::new(py, [row1.as_any()]).unwrap();
            {
                let hydrated = hydrate_rows_vectorcall(py, &row_cls, rows.as_any(), None).unwrap();
                assert_eq!(hydrated.len(), 1);
            }
            drop(rows);
            drop(row1);
            let after_ok_rc: isize = sys
                .call_method1("getrefcount", (&sentinel,))
                .unwrap()
                .extract()
                .unwrap();
            assert_eq!(after_ok_rc, baseline_rc);

            let good_orm = m.call_method1("OrmRow", (&sentinel, &sentinel)).unwrap();
            let bad_orm = m.call_method1("BadOrmRow", (&sentinel,)).unwrap();
            let orm_list = PyList::new(py, [good_orm.as_any(), bad_orm.as_any()]).unwrap();
            {
                let err = orm_to_struct_vectorcall(py, &row_cls, orm_list.as_any(), None, false)
                    .expect_err("missing attribute on second ORM row must error");
                assert!(err.is_instance_of::<pyo3::exceptions::PyAttributeError>(py));
            }
            drop(orm_list);
            drop(good_orm);
            drop(bad_orm);
            let after_err_rc: isize = sys
                .call_method1("getrefcount", (&sentinel,))
                .unwrap()
                .extract()
                .unwrap();
            assert_eq!(after_err_rc, baseline_rc);
        });
    }

    #[test]
    fn test_multithreaded_hydrate_and_decode_stress() {
        let (struct_cls_py, list_alias_py, union_ty_py, rows_list_py) = Python::attach(|py| {
            let m = run_py_module(
                py,
                r#"
from collections.abc import Mapping
import msgspec

class StressRow(msgspec.Struct):
    id: int
    label: str

class MapRow(Mapping):
    def __init__(self, id, label):
        self._d = {"id": id, "label": label}
    def __getitem__(self, k):
        return self._d[k]
    def __iter__(self):
        return iter(self._d)
    def __len__(self):
        return len(self._d)

rows = [
    (1, "t"),
    [2, "l"],
    {"id": 3, "label": "d"},
    MapRow(4, "m"),
]
list_alias = list[StressRow]
union_ty = StressRow | int
"#,
                "test_mt_stress_mod",
            );
            (
                m.getattr("StressRow").unwrap().unbind(),
                m.getattr("list_alias").unwrap().unbind(),
                m.getattr("union_ty").unwrap().unbind(),
                m.getattr("rows").unwrap().unbind(),
            )
        });

        let thread_count = 8;
        let barrier = Arc::new(Barrier::new(thread_count));
        let mut handles = Vec::with_capacity(thread_count);

        for tid in 0..thread_count {
            let b = Arc::clone(&barrier);
            let (cls_ref, list_ref, union_ref, rows_ref) = Python::attach(|py| {
                (
                    struct_cls_py.clone_ref(py),
                    list_alias_py.clone_ref(py),
                    union_ty_py.clone_ref(py),
                    rows_list_py.clone_ref(py),
                )
            });

            handles.push(std::thread::spawn(move || {
                b.wait();
                for iter in 0..40usize {
                    Python::attach(|py| {
                        let cls = cls_ref.bind(py);
                        let list_alias = list_ref.bind(py);
                        let union_ty = union_ref.bind(py);
                        let rows = rows_ref.bind(py);

                        let hydrated =
                            hydrate_rows_vectorcall(py, cls, rows, None).expect("hydrate rows");
                        assert_eq!(hydrated.len(), 4);
                        assert_eq!(
                            hydrated
                                .get_item(3)
                                .unwrap()
                                .getattr("id")
                                .unwrap()
                                .extract::<i64>()
                                .unwrap(),
                            4
                        );

                        let payload = format!(r#"{{"id": {tid}, "label": "it-{iter}"}}"#);
                        let dec =
                            decode_msgspec_from_slice(py, payload.as_bytes(), Some(cls), "json")
                                .expect("decode struct");
                        assert_eq!(dec.getattr("id").unwrap().extract::<usize>().unwrap(), tid);

                        let list_payload = format!(r#"[{{"id": {iter}, "label": "a"}}]"#);
                        let list_dec = decode_msgspec_from_slice(
                            py,
                            list_payload.as_bytes(),
                            Some(list_alias),
                            "json",
                        )
                        .expect("decode list alias");
                        assert_eq!(list_dec.len().unwrap(), 1);

                        let u_dec = decode_msgspec_from_slice(
                            py,
                            payload.as_bytes(),
                            Some(union_ty),
                            "json",
                        )
                        .expect("decode union");
                        assert_eq!(
                            u_dec.getattr("id").unwrap().extract::<usize>().unwrap(),
                            tid
                        );
                    });
                }
            }));
        }

        for h in handles {
            h.join().expect("stress thread panicked");
        }
    }

    #[test]
    fn test_hydration_rejects_invalid_keyword_names_before_dispatch() {
        Python::attach(|py| {
            let m = run_py_module(
                py,
                r#"
class Schema:
    def __init__(self, **kwargs):
        raise AssertionError("constructor called")

class Record:
    def __getattr__(self, name):
        raise AssertionError("attribute read")

record = Record()
"#,
                "test_invalid_keyword_names",
            );
            let schema = m.getattr("Schema").unwrap();
            let record = m.getattr("record").unwrap();
            for width in [1, 2, 32, 33] {
                let row = PyTuple::new(py, 0..width).unwrap();
                let rows = PyList::new(py, [&row]).unwrap();
                let names = PyList::new(py, (0..width).map(|i| format!("key{i}"))).unwrap();
                names.set_item(width - 1, 42).unwrap();
                let fields = names.to_tuple();
                for columns in [names.as_any(), fields.as_any()] {
                    let single = hydrate_one_vectorcall(py, &schema, row.as_any(), Some(columns))
                        .expect_err("non-string column");
                    let batch = hydrate_rows_vectorcall(py, &schema, rows.as_any(), Some(columns))
                        .expect_err("non-string column in batch");
                    for err in [single, batch] {
                        assert!(err.is_instance_of::<PyTypeError>(py));
                        assert!(err.to_string().contains("keywords must be strings"));
                    }
                }
                let err =
                    orm_to_struct_vectorcall(py, &schema, &record, Some(fields.as_any()), false)
                        .expect_err("non-string ORM field");
                assert!(err.is_instance_of::<PyTypeError>(py));
                if width > 1 {
                    names.set_item(width - 1, "key0").unwrap();
                    let err = orm_to_struct_vectorcall(
                        py,
                        &schema,
                        &record,
                        Some(names.to_tuple().as_any()),
                        false,
                    )
                    .expect_err("duplicate ORM field");
                    assert!(err.is_instance_of::<PyTypeError>(py));
                    assert!(
                        err.to_string()
                            .contains("multiple values for keyword argument 'key0'")
                    );
                }
            }
        });
    }

    #[test]
    fn test_hydration_preserves_instance_check_exceptions() {
        Python::attach(|py| {
            let m = run_py_module(
                py,
                r#"
class Meta(type):
    def __instancecheck__(cls, row):
        raise RuntimeError("instance check failed")

class Schema(metaclass=Meta):
    pass
"#,
                "test_instance_check",
            );
            let schema = m.getattr("Schema").unwrap();
            let row = PyDict::new(py);
            let rows = PyList::new(py, [&row]).unwrap();
            let single = hydrate_one_vectorcall(py, &schema, row.as_any(), None).unwrap_err();
            let batch = hydrate_rows_vectorcall(py, &schema, rows.as_any(), None).unwrap_err();
            for err in [single, batch] {
                assert!(err.is_instance_of::<PyRuntimeError>(py));
                assert!(err.to_string().contains("instance check failed"));
            }
        });
    }

    #[test]
    fn test_column_permutation_plan_and_hydration() {
        Python::attach(|py| {
            let m = run_py_module(
                py,
                r#"
import dataclasses
import msgspec

class SmallStruct(msgspec.Struct):
    a: int
    b: str
    c: float

class DefaultStruct(msgspec.Struct):
    a: int
    b: int = 0
    c: int = 0

class KwOnlyPermStruct(msgspec.Struct, kw_only=True):
    a: int
    b: int = 0

class StrictStruct(msgspec.Struct, forbid_unknown_fields=True):
    a: int
    b: int

@dataclasses.dataclass
class PlainDataclass:
    a: int
    b: str
    c: float

WideStruct = msgspec.defstruct(
    "WideStruct",
    [(f"f{i}", int) for i in range(36)],
)
"#,
                "test_col_perm_mod",
            );

            let small_cls = m.getattr("SmallStruct").unwrap();
            let small_box = lookup_or_create_dispatch_box(py, &small_cls).unwrap();
            let small_entry = &small_box.get().entry;

            let cols_id = PyTuple::new(py, ["a", "b", "c"]).unwrap();
            assert_eq!(
                build_column_permutation_plan(py, small_entry, &small_cls, &cols_id),
                ColumnPermutationPlan::Identity(3)
            );

            let cols_perm = PyTuple::new(py, ["c", "a", "b"]).unwrap();
            assert_eq!(
                build_column_permutation_plan(py, small_entry, &small_cls, &cols_perm),
                ColumnPermutationPlan::Permuted(vec![1, 2, 0])
            );

            let dyn_c = PyString::new(py, "c");
            let dyn_a = PyString::new(py, "a");
            let dyn_b = PyString::new(py, "b");
            let cols_dyn = PyTuple::new(py, [dyn_c, dyn_a, dyn_b]).unwrap();
            assert_eq!(
                build_column_permutation_plan(py, small_entry, &small_cls, &cols_dyn),
                ColumnPermutationPlan::Permuted(vec![1, 2, 0])
            );

            let tuple_id = (1i64, "hi", 2.5f64).into_pyobject(py).unwrap().into_any();
            let tuple_perm = (2.5f64, 1i64, "hi").into_pyobject(py).unwrap().into_any();
            let list_id = PyList::new(
                py,
                [
                    1i64.into_pyobject(py).unwrap().into_any(),
                    "hi".into_pyobject(py).unwrap().into_any(),
                    2.5f64.into_pyobject(py).unwrap().into_any(),
                ],
            )
            .unwrap()
            .into_any();
            let list_perm = PyList::new(
                py,
                [
                    2.5f64.into_pyobject(py).unwrap().into_any(),
                    1i64.into_pyobject(py).unwrap().into_any(),
                    "hi".into_pyobject(py).unwrap().into_any(),
                ],
            )
            .unwrap()
            .into_any();

            let h_tid =
                hydrate_one_vectorcall(py, &small_cls, &tuple_id, Some(cols_id.as_any())).unwrap();
            let h_tperm =
                hydrate_one_vectorcall(py, &small_cls, &tuple_perm, Some(cols_perm.as_any()))
                    .unwrap();
            let h_lid =
                hydrate_one_vectorcall(py, &small_cls, &list_id, Some(cols_id.as_any())).unwrap();
            let h_lperm =
                hydrate_one_vectorcall(py, &small_cls, &list_perm, Some(cols_perm.as_any()))
                    .unwrap();
            assert!(h_tid.eq(&h_tperm).unwrap());
            assert!(h_tid.eq(&h_lid).unwrap());
            assert!(h_tid.eq(&h_lperm).unwrap());

            let rows_perm = PyList::new(py, [&tuple_perm, &list_perm]).unwrap();
            let batch_perm = hydrate_rows_vectorcall(
                py,
                &small_cls,
                rows_perm.as_any(),
                Some(cols_perm.as_any()),
            )
            .unwrap();
            assert_eq!(batch_perm.len(), 2);
            assert!(batch_perm.get_item(0).unwrap().eq(&h_tid).unwrap());
            assert!(batch_perm.get_item(1).unwrap().eq(&h_tid).unwrap());

            let def_cls = m.getattr("DefaultStruct").unwrap();
            let def_box = lookup_or_create_dispatch_box(py, &def_cls).unwrap();
            let def_entry = &def_box.get().entry;

            let cols_trailing = PyTuple::new(py, ["b", "a"]).unwrap();
            assert_eq!(
                build_column_permutation_plan(py, def_entry, &def_cls, &cols_trailing),
                ColumnPermutationPlan::Permuted(vec![1, 0])
            );
            let row_trailing = (20i64, 10i64).into_pyobject(py).unwrap().into_any();
            let h_trailing =
                hydrate_one_vectorcall(py, &def_cls, &row_trailing, Some(cols_trailing.as_any()))
                    .unwrap();
            assert_eq!(
                h_trailing.getattr("a").unwrap().extract::<i64>().unwrap(),
                10
            );
            assert_eq!(
                h_trailing.getattr("b").unwrap().extract::<i64>().unwrap(),
                20
            );
            assert_eq!(
                h_trailing.getattr("c").unwrap().extract::<i64>().unwrap(),
                0
            );

            let cols_middle = PyTuple::new(py, ["c", "a"]).unwrap();
            assert_eq!(
                build_column_permutation_plan(py, def_entry, &def_cls, &cols_middle),
                ColumnPermutationPlan::Keywords
            );
            let row_middle = (30i64, 10i64).into_pyobject(py).unwrap().into_any();
            let h_middle =
                hydrate_one_vectorcall(py, &def_cls, &row_middle, Some(cols_middle.as_any()))
                    .unwrap();
            assert_eq!(h_middle.getattr("a").unwrap().extract::<i64>().unwrap(), 10);
            assert_eq!(h_middle.getattr("b").unwrap().extract::<i64>().unwrap(), 0);
            assert_eq!(h_middle.getattr("c").unwrap().extract::<i64>().unwrap(), 30);

            let kw_cls = m.getattr("KwOnlyPermStruct").unwrap();
            let kw_box = lookup_or_create_dispatch_box(py, &kw_cls).unwrap();
            let cols_ab = PyTuple::new(py, ["a", "b"]).unwrap();
            assert_eq!(
                build_column_permutation_plan(py, &kw_box.get().entry, &kw_cls, &cols_ab),
                ColumnPermutationPlan::Keywords
            );
            let row_kw = (7i64, 9i64).into_pyobject(py).unwrap().into_any();
            let h_kw =
                hydrate_one_vectorcall(py, &kw_cls, &row_kw, Some(cols_ab.as_any())).unwrap();
            assert_eq!(h_kw.getattr("a").unwrap().extract::<i64>().unwrap(), 7);
            assert_eq!(h_kw.getattr("b").unwrap().extract::<i64>().unwrap(), 9);

            let strict_cls = m.getattr("StrictStruct").unwrap();
            let strict_box = lookup_or_create_dispatch_box(py, &strict_cls).unwrap();
            let cols_dup = PyTuple::new(py, ["a", "a"]).unwrap();
            assert_eq!(
                build_column_permutation_plan(py, &strict_box.get().entry, &strict_cls, &cols_dup),
                ColumnPermutationPlan::Keywords
            );
            let err_dup = hydrate_one_vectorcall(py, &strict_cls, &row_kw, Some(cols_dup.as_any()))
                .expect_err("duplicate columns must raise TypeError");
            assert!(err_dup.is_instance_of::<PyTypeError>(py));

            let cols_unknown = PyTuple::new(py, ["a", "unknown_col"]).unwrap();
            assert_eq!(
                build_column_permutation_plan(
                    py,
                    &strict_box.get().entry,
                    &strict_cls,
                    &cols_unknown
                ),
                ColumnPermutationPlan::Keywords
            );
            let err_unknown =
                hydrate_one_vectorcall(py, &strict_cls, &row_kw, Some(cols_unknown.as_any()))
                    .expect_err("unknown column must raise TypeError");
            assert!(err_unknown.is_instance_of::<PyTypeError>(py));

            let dc_cls = m.getattr("PlainDataclass").unwrap();
            let dc_box = lookup_or_create_dispatch_box(py, &dc_cls).unwrap();
            assert!(dc_box.get().entry.positional_safe);
            assert_eq!(
                build_column_permutation_plan(py, &dc_box.get().entry, &dc_cls, &cols_id),
                ColumnPermutationPlan::Identity(3)
            );
            assert_eq!(
                build_column_permutation_plan(py, &dc_box.get().entry, &dc_cls, &cols_perm),
                ColumnPermutationPlan::Permuted(vec![1, 2, 0])
            );
            let dc_hydrated =
                hydrate_one_vectorcall(py, &dc_cls, &tuple_perm, Some(cols_perm.as_any())).unwrap();
            assert_eq!(
                dc_hydrated.getattr("a").unwrap().extract::<i64>().unwrap(),
                1
            );
            assert_eq!(
                dc_hydrated
                    .getattr("b")
                    .unwrap()
                    .extract::<String>()
                    .unwrap(),
                "hi"
            );
            assert_eq!(
                dc_hydrated.getattr("c").unwrap().extract::<f64>().unwrap(),
                2.5
            );

            let wide_cls = m.getattr("WideStruct").unwrap();
            let wide_box = lookup_or_create_dispatch_box(py, &wide_cls).unwrap();
            let wide_entry = &wide_box.get().entry;
            let wide_names: Vec<String> = (0..36).map(|i| format!("f{i}")).collect();
            let wide_rev_names: Vec<String> = (0..36).rev().map(|i| format!("f{i}")).collect();
            let wide_cols_id = PyTuple::new(py, &wide_names).unwrap();
            let wide_cols_rev = PyTuple::new(py, &wide_rev_names).unwrap();
            assert_eq!(
                build_column_permutation_plan(py, wide_entry, &wide_cls, &wide_cols_id),
                ColumnPermutationPlan::Identity(36)
            );
            assert_eq!(
                build_column_permutation_plan(py, wide_entry, &wide_cls, &wide_cols_rev),
                ColumnPermutationPlan::Permuted((0..36).rev().collect())
            );

            let wide_vals_id: Vec<i64> = (0..36).collect();
            let wide_vals_rev: Vec<i64> = (0..36).rev().collect();
            let wide_tuple_id = PyTuple::new(py, &wide_vals_id).unwrap();
            let wide_tuple_rev = PyTuple::new(py, &wide_vals_rev).unwrap();
            let wide_list_id = PyList::new(py, &wide_vals_id).unwrap();
            let wide_list_rev = PyList::new(py, &wide_vals_rev).unwrap();

            let hw_tid = hydrate_one_vectorcall(
                py,
                &wide_cls,
                wide_tuple_id.as_any(),
                Some(wide_cols_id.as_any()),
            )
            .unwrap();
            let hw_trev = hydrate_one_vectorcall(
                py,
                &wide_cls,
                wide_tuple_rev.as_any(),
                Some(wide_cols_rev.as_any()),
            )
            .unwrap();
            let hw_lid = hydrate_one_vectorcall(
                py,
                &wide_cls,
                wide_list_id.as_any(),
                Some(wide_cols_id.as_any()),
            )
            .unwrap();
            let hw_lrev = hydrate_one_vectorcall(
                py,
                &wide_cls,
                wide_list_rev.as_any(),
                Some(wide_cols_rev.as_any()),
            )
            .unwrap();
            assert!(hw_tid.eq(&hw_trev).unwrap());
            assert!(hw_tid.eq(&hw_lid).unwrap());
            assert!(hw_tid.eq(&hw_lrev).unwrap());
            assert_eq!(hw_trev.getattr("f0").unwrap().extract::<i64>().unwrap(), 0);
            assert_eq!(
                hw_trev.getattr("f35").unwrap().extract::<i64>().unwrap(),
                35
            );
        });
    }

    #[test]
    fn test_hydrate_reuses_cached_pydantic_validator() {
        Python::attach(|py| {
            let m = run_py_module(
                py,
                r#"
class CountingMeta(type):
    def __getattribute__(cls, name):
        if name == "__pydantic_validator__":
            cls.validator_lookups += 1
        return super().__getattribute__(name)

class StubValidator:
    def validate_python(self, obj):
        return ("validated", obj["x"])

class CountedPydanticModel(metaclass=CountingMeta):
    validator_lookups = 0
    __pydantic_validator__ = StubValidator()
"#,
                "test_cached_pyd_val_mod",
            );

            let cls = m.getattr("CountedPydanticModel").unwrap();
            let d1 = PyDict::new(py);
            d1.set_item("x", 10i64).unwrap();
            let d2 = PyDict::new(py);
            d2.set_item("x", 20i64).unwrap();

            let r1 = hydrate_one_vectorcall(py, &cls, d1.as_any(), None).unwrap();
            assert_eq!(
                r1.extract::<(String, i64)>().unwrap(),
                ("validated".to_owned(), 10)
            );

            let lookups_after_first: usize =
                cls.getattr("validator_lookups").unwrap().extract().unwrap();

            let rows = PyList::new(py, [d1.as_any(), d2.as_any()]).unwrap();
            let batch = hydrate_rows_vectorcall(py, &cls, rows.as_any(), None).unwrap();
            assert_eq!(batch.len(), 2);
            assert_eq!(
                batch
                    .get_item(1)
                    .unwrap()
                    .extract::<(String, i64)>()
                    .unwrap(),
                ("validated".to_owned(), 20)
            );
            let _ = hydrate_one_vectorcall(py, &cls, d2.as_any(), None).unwrap();

            let lookups_after_more: usize =
                cls.getattr("validator_lookups").unwrap().extract().unwrap();
            assert_eq!(
                lookups_after_more, lookups_after_first,
                "__pydantic_validator__ must be cached and never re-probed per call"
            );
        });
    }

    #[test]
    fn test_decode_pydantic_from_buffer_zero_copy_and_fallback() {
        Python::attach(|py| {
            let m = run_py_module(
                py,
                r#"
import json
import pydantic
import pydantic_core

class IdentityCheckValidator:
    def __init__(self):
        self.seen_objects = []
    def validate_json(self, buf):
        self.seen_objects.append(buf)
        return json.loads(bytes(buf))

class IdentityModel:
    __pydantic_validator__ = IdentityCheckValidator()

class BufferCapableValidator:
    def __init__(self):
        self.seen_types = []
    def validate_json(self, buf):
        self.seen_types.append(type(buf).__name__)
        raw = bytes(buf)
        if raw == b"{bad":
            raise ValueError("malformed json")
        return json.loads(raw)

class BufferCapableModel:
    __pydantic_validator__ = BufferCapableValidator()

class TypeErrorValidator:
    def __init__(self):
        self.seen_types = []
    def validate_json(self, buf):
        self.seen_types.append(type(buf).__name__)
        if isinstance(buf, memoryview):
            raise TypeError("memoryview unsupported")
        return json.loads(buf)

class TypeErrorModel:
    __pydantic_validator__ = TypeErrorValidator()

class RealPydanticUser(pydantic.BaseModel):
    id: int
    name: str

ValidationError = pydantic_core.ValidationError
"#,
                "test_pyd_zero_copy_mod",
            );

            let id_model = m.getattr("IdentityModel").unwrap();
            let raw = br#"{"k": 1}"#;
            let py_bytes = PyBytes::new(py, raw);
            let res_bytes = decode_pydantic_from_buffer(py_bytes.as_any(), &id_model, raw).unwrap();
            assert_eq!(
                res_bytes.get_item("k").unwrap().extract::<i64>().unwrap(),
                1
            );
            let seen_objs = id_model
                .getattr("__pydantic_validator__")
                .unwrap()
                .getattr("seen_objects")
                .unwrap();
            assert_eq!(seen_objs.get_item(0).unwrap().as_ptr(), py_bytes.as_ptr());

            let py_ba = pyo3::types::PyByteArray::new(py, raw);
            let res_ba = decode_pydantic_from_buffer(py_ba.as_any(), &id_model, raw).unwrap();
            assert_eq!(res_ba.get_item("k").unwrap().extract::<i64>().unwrap(), 1);
            assert_eq!(seen_objs.get_item(1).unwrap().as_ptr(), py_ba.as_ptr());

            let buf_model = m.getattr("BufferCapableModel").unwrap();
            fn decode_view<'py>(
                model: &Bound<'py, PyAny>,
                raw: &[u8],
            ) -> PyResult<Bound<'py, PyAny>> {
                let py = model.py();
                let owner = PyMemoryView::from(PyBytes::new(py, raw).as_any())?;
                decode_pydantic_from_buffer(owner.as_any(), model, raw)
            }
            let err_bad = decode_view(&buf_model, b"{bad")
                .expect_err("malformed JSON must propagate ValueError");
            assert!(err_bad.is_instance_of::<PyValueError>(py));
            let buf_box = lookup_or_create_dispatch_box(py, &buf_model).unwrap();
            assert!(
                buf_box
                    .get()
                    .entry
                    .pydantic_accepts_memoryview
                    .load(Ordering::Relaxed),
                "malformed JSON on call #1 must not disable memoryview zero-copy"
            );
            let ok_buf = decode_view(&buf_model, br#"{"ok": true}"#).unwrap();
            assert!(ok_buf.get_item("ok").unwrap().extract::<bool>().unwrap());
            let buf_seen: Vec<String> = buf_model
                .getattr("__pydantic_validator__")
                .unwrap()
                .getattr("seen_types")
                .unwrap()
                .extract()
                .unwrap();
            assert_eq!(buf_seen, vec!["memoryview", "bytes", "memoryview"]);

            let te_model = m.getattr("TypeErrorModel").unwrap();
            let ok_te1 = decode_view(&te_model, br#"{"v": 1}"#).unwrap();
            assert_eq!(ok_te1.get_item("v").unwrap().extract::<i64>().unwrap(), 1);
            let te_box = lookup_or_create_dispatch_box(py, &te_model).unwrap();
            assert!(
                !te_box
                    .get()
                    .entry
                    .pydantic_accepts_memoryview
                    .load(Ordering::Relaxed)
            );
            let ok_te2 = decode_view(&te_model, br#"{"v": 2}"#).unwrap();
            assert_eq!(ok_te2.get_item("v").unwrap().extract::<i64>().unwrap(), 2);
            let te_seen: Vec<String> = te_model
                .getattr("__pydantic_validator__")
                .unwrap()
                .getattr("seen_types")
                .unwrap()
                .extract()
                .unwrap();
            assert_eq!(te_seen, vec!["memoryview", "bytes", "bytes"]);

            let real_model = m.getattr("RealPydanticUser").unwrap();
            let val_err_cls = m.getattr("ValidationError").unwrap();
            let u1 = decode_view(&real_model, br#"{"id": 1, "name": "Ada"}"#).unwrap();
            assert_eq!(u1.getattr("id").unwrap().extract::<i64>().unwrap(), 1);
            assert_eq!(
                u1.getattr("name").unwrap().extract::<String>().unwrap(),
                "Ada"
            );
            let real_box = lookup_or_create_dispatch_box(py, &real_model).unwrap();
            assert!(
                !real_box
                    .get()
                    .entry
                    .pydantic_accepts_memoryview
                    .load(Ordering::Relaxed),
                "pydantic_core must flip pydantic_accepts_memoryview to false after first probe"
            );

            let u2 = decode_view(&real_model, br#"{"id": 2, "name": "Grace"}"#).unwrap();
            assert_eq!(u2.getattr("id").unwrap().extract::<i64>().unwrap(), 2);

            let u_grpc = decode_grpc_payload_slice(
                py,
                br#"{"id": 3, "name": "Alan"}"#,
                Some(&real_model),
                "json",
            )
            .unwrap();
            assert_eq!(u_grpc.getattr("id").unwrap().extract::<i64>().unwrap(), 3);

            let schema_err = decode_view(&real_model, br#"{"id": "not-an-int", "name": "Bad"}"#)
                .expect_err("invalid pydantic schema must raise ValidationError");
            assert!(schema_err.value(py).is_instance(&val_err_cls).unwrap());
        });
    }

    #[test]
    fn test_decode_with_bytes_and_bytearray() {
        Python::attach(|py| {
            let m = run_py_module(
                py,
                r#"
import msgspec

class Item(msgspec.Struct):
    id: int
    label: str

decoder = msgspec.json.Decoder(Item).decode
DecodeError = msgspec.DecodeError
"#,
                "test_decode_with_mod",
            );

            let decoder = m.getattr("decoder").unwrap();
            let decode_err_cls = m.getattr("DecodeError").unwrap();

            let decode =
                |raw: &[u8]| decode_with_from_buffer(PyBytes::new(py, raw).as_any(), &decoder);
            let item = decode(br#"{"id": 42, "label": "ok"}"#).unwrap();
            assert_eq!(item.getattr("id").unwrap().extract::<i64>().unwrap(), 42);
            assert_eq!(
                item.getattr("label").unwrap().extract::<String>().unwrap(),
                "ok"
            );

            let bad_err =
                decode(b"{malformed").expect_err("malformed JSON must raise msgspec.DecodeError");
            assert!(bad_err.value(py).is_instance(&decode_err_cls).unwrap());

            let empty_err =
                decode(b"").expect_err("empty JSON buffer must raise msgspec.DecodeError");
            assert!(empty_err.value(py).is_instance(&decode_err_cls).unwrap());

            let ba = pyo3::types::PyByteArray::new(py, br#"{"id": 99, "label": "buf"}"#);
            let item_buf = decode_with_from_buffer(ba.as_any(), &decoder).unwrap();
            assert_eq!(
                item_buf.getattr("id").unwrap().extract::<i64>().unwrap(),
                99
            );
            assert_eq!(
                item_buf
                    .getattr("label")
                    .unwrap()
                    .extract::<String>()
                    .unwrap(),
                "buf"
            );
        });
    }

    #[test]
    fn test_dataclass_and_attrs_positional_permutation_and_safety() {
        Python::attach(|py| {
            let m = run_py_module(
                py,
                r#"
import dataclasses
import attrs
import attr
import pydantic

@dataclasses.dataclass
class SafePlainDC:
    a: int
    b: str
    c: int = 9

@dataclasses.dataclass(slots=True, frozen=True)
class SafeSlotsFrozenDC:
    a: int
    b: str
    c: int = 7

SafeMakeDC = dataclasses.make_dataclass("SafeMakeDC", [("a", int), ("b", str), ("c", int, 5)])

@dataclasses.dataclass(kw_only=True)
class KwOnlyClsDC:
    a: int
    b: str

@dataclasses.dataclass
class KwOnlyFieldDC:
    a: int
    b: str = dataclasses.field(kw_only=True)

@dataclasses.dataclass
class InitFalseFieldDC:
    a: int
    b: str = dataclasses.field(init=False, default="fixed")

@dataclasses.dataclass
class InitVarDC:
    a: int
    tag: dataclasses.InitVar[str]

    def __post_init__(self, tag: str) -> None:
        self.resolved = f"{self.a}:{tag}"

@dataclasses.dataclass
class CustomInitDC:
    a: int
    b: str

    def __init__(self, a: int, b: str) -> None:
        self.a = a + 1
        self.b = b

@pydantic.dataclasses.dataclass
class PydanticDC:
    a: int
    b: str

@attrs.define
class SafeAttrsDefine:
    a: int
    b: str
    c: int = 11

@attr.s(auto_attribs=True)
class SafeAttrS:
    a: int
    b: str

@attrs.define(kw_only=True)
class KwOnlyAttrs:
    a: int
    b: str

@attrs.define
class InitFalseAttrs:
    a: int
    b: str = attrs.field(init=False, default="fixed")

@attrs.define
class ValidatorAttrs:
    a: int = attrs.field(validator=attrs.validators.instance_of(int))
    b: str

@attrs.define
class ConverterAttrs:
    a: int = attrs.field(converter=int)
    b: str

@attrs.define
class PrivateAliasAttrs:
    _a: int
    b: str

@attrs.define
class CustomInitAttrs:
    a: int
    b: str

    def __init__(self, a: int, b: str) -> None:
        self.a = a + 2
        self.b = b
"#,
                "test_dc_attrs_safety_mod",
            );

            let cols_abc = PyTuple::new(py, ["a", "b", "c"]).unwrap();
            let cols_cab = PyTuple::new(py, ["c", "a", "b"]).unwrap();
            let cols_ba = PyTuple::new(py, ["b", "a"]).unwrap();
            let cols_ab = PyTuple::new(py, ["a", "b"]).unwrap();

            for cls_name in [
                "SafePlainDC",
                "SafeSlotsFrozenDC",
                "SafeMakeDC",
                "SafeAttrsDefine",
            ] {
                let cls = m.getattr(cls_name).unwrap();
                let b = lookup_or_create_dispatch_box(py, &cls).unwrap();
                let entry = &b.get().entry;
                assert!(entry.positional_safe, "{cls_name} must be positional_safe");
                assert_eq!(
                    build_column_permutation_plan(py, entry, &cls, &cols_abc),
                    ColumnPermutationPlan::Identity(3)
                );
                assert_eq!(
                    build_column_permutation_plan(py, entry, &cls, &cols_cab),
                    ColumnPermutationPlan::Permuted(vec![1, 2, 0])
                );
                assert_eq!(
                    build_column_permutation_plan(py, entry, &cls, &cols_ba),
                    ColumnPermutationPlan::Permuted(vec![1, 0])
                );
                let row = (42i64, 10i64, "ok").into_pyobject(py).unwrap().into_any();
                let hydrated =
                    hydrate_one_vectorcall(py, &cls, &row, Some(cols_cab.as_any())).unwrap();
                assert_eq!(hydrated.getattr("a").unwrap().extract::<i64>().unwrap(), 10);
                assert_eq!(
                    hydrated.getattr("b").unwrap().extract::<String>().unwrap(),
                    "ok"
                );
                assert_eq!(hydrated.getattr("c").unwrap().extract::<i64>().unwrap(), 42);

                let row_trailing = ("hi", 7i64).into_pyobject(py).unwrap().into_any();
                let hydrated_tr =
                    hydrate_one_vectorcall(py, &cls, &row_trailing, Some(cols_ba.as_any()))
                        .unwrap();
                assert_eq!(
                    hydrated_tr.getattr("a").unwrap().extract::<i64>().unwrap(),
                    7
                );
                assert_eq!(
                    hydrated_tr
                        .getattr("b")
                        .unwrap()
                        .extract::<String>()
                        .unwrap(),
                    "hi"
                );
            }

            let attrs_s = m.getattr("SafeAttrS").unwrap();
            let attrs_s_box = lookup_or_create_dispatch_box(py, &attrs_s).unwrap();
            assert!(attrs_s_box.get().entry.positional_safe);
            assert_eq!(
                build_column_permutation_plan(py, &attrs_s_box.get().entry, &attrs_s, &cols_ab),
                ColumnPermutationPlan::Identity(2)
            );
            assert_eq!(
                build_column_permutation_plan(py, &attrs_s_box.get().entry, &attrs_s, &cols_ba),
                ColumnPermutationPlan::Permuted(vec![1, 0])
            );

            for unsafe_name in [
                "KwOnlyClsDC",
                "KwOnlyFieldDC",
                "InitFalseFieldDC",
                "InitVarDC",
                "CustomInitDC",
                "PydanticDC",
                "KwOnlyAttrs",
                "InitFalseAttrs",
                "ValidatorAttrs",
                "ConverterAttrs",
                "PrivateAliasAttrs",
                "CustomInitAttrs",
            ] {
                let cls = m.getattr(unsafe_name).unwrap();
                let b = lookup_or_create_dispatch_box(py, &cls).unwrap();
                assert!(
                    !b.get().entry.positional_safe,
                    "{unsafe_name} must not be positional_safe"
                );
                assert_eq!(
                    build_column_permutation_plan(py, &b.get().entry, &cls, &cols_ab),
                    ColumnPermutationPlan::Keywords
                );
            }

            let val_cls = m.getattr("ValidatorAttrs").unwrap();
            let conv_cls = m.getattr("ConverterAttrs").unwrap();
            let custom_dc = m.getattr("CustomInitDC").unwrap();
            let custom_attrs = m.getattr("CustomInitAttrs").unwrap();
            let r_val = hydrate_one_vectorcall(
                py,
                &val_cls,
                (5i64, "v").into_pyobject(py).unwrap().as_any(),
                Some(cols_ab.as_any()),
            )
            .unwrap();
            assert_eq!(r_val.getattr("a").unwrap().extract::<i64>().unwrap(), 5);
            let r_conv = hydrate_one_vectorcall(
                py,
                &conv_cls,
                ("12", "c").into_pyobject(py).unwrap().as_any(),
                Some(cols_ab.as_any()),
            )
            .unwrap();
            assert_eq!(r_conv.getattr("a").unwrap().extract::<i64>().unwrap(), 12);
            let r_cdc = hydrate_one_vectorcall(
                py,
                &custom_dc,
                (10i64, "d").into_pyobject(py).unwrap().as_any(),
                Some(cols_ab.as_any()),
            )
            .unwrap();
            assert_eq!(r_cdc.getattr("a").unwrap().extract::<i64>().unwrap(), 11);
            let r_cat = hydrate_one_vectorcall(
                py,
                &custom_attrs,
                (10i64, "a").into_pyobject(py).unwrap().as_any(),
                Some(cols_ab.as_any()),
            )
            .unwrap();
            assert_eq!(r_cat.getattr("a").unwrap().extract::<i64>().unwrap(), 12);
        });
    }

    #[test]
    fn test_rust_typeadapter_compound_and_batch_pydantic_hydration() {
        Python::attach(|py| {
            let m = run_py_module(
                py,
                r#"
import pydantic
from pydantic_core import core_schema

class ModelA(pydantic.BaseModel):
    kind: str
    value: int

class ModelB(pydantic.BaseModel):
    label: str
    flag: bool

@pydantic.dataclasses.dataclass
class PydDC:
    id: int
    name: str

class CustomSchemaToken:
    def __init__(self, raw: str) -> None:
        self.raw = raw

    @classmethod
    def __get_pydantic_core_schema__(cls, source_type, handler):
        return core_schema.no_info_after_validator_function(
            cls,
            core_schema.str_schema(),
        )

ListModel = list[ModelA]
DictModel = dict[str, ModelA]
UnionModel = ModelA | ModelB
ValidationError = pydantic.ValidationError
"#,
                "test_rust_typeadapter_mod",
            );

            let list_ty = m.getattr("ListModel").unwrap();
            let list_raw = br#"[{"kind":"k1","value":1},{"kind":"k2","value":2}]"#;
            let list_mv = PyMemoryView::from(PyBytes::new(py, list_raw).as_any()).unwrap();
            let list_res = decode_pydantic_from_buffer(list_mv.as_any(), &list_ty, list_raw)
                .unwrap()
                .cast_into::<PyList>()
                .unwrap();
            assert_eq!(list_res.len(), 2);
            assert_eq!(
                list_res
                    .get_item(1)
                    .unwrap()
                    .getattr("value")
                    .unwrap()
                    .extract::<i64>()
                    .unwrap(),
                2
            );

            let dict_ty = m.getattr("DictModel").unwrap();
            let dict_raw = br#"{"first":{"kind":"k","value":7}}"#;
            let dict_res = decode_pydantic_from_buffer(
                PyBytes::new(py, dict_raw).as_any(),
                &dict_ty,
                dict_raw,
            )
            .unwrap();
            assert_eq!(
                dict_res
                    .get_item("first")
                    .unwrap()
                    .getattr("value")
                    .unwrap()
                    .extract::<i64>()
                    .unwrap(),
                7
            );

            let union_ty = m.getattr("UnionModel").unwrap();
            let union_raw = br#"{"label":"ok","flag":true}"#;
            let union_res = decode_pydantic_from_buffer(
                PyBytes::new(py, union_raw).as_any(),
                &union_ty,
                union_raw,
            )
            .unwrap();
            assert!(
                union_res
                    .getattr("flag")
                    .unwrap()
                    .extract::<bool>()
                    .unwrap()
            );

            let pdc_ty = m.getattr("PydDC").unwrap();
            let pdc_raw = br#"{"id":5,"name":"ada"}"#;
            let pdc_res =
                decode_pydantic_from_buffer(PyBytes::new(py, pdc_raw).as_any(), &pdc_ty, pdc_raw)
                    .unwrap();
            assert_eq!(
                pdc_res
                    .getattr("name")
                    .unwrap()
                    .extract::<String>()
                    .unwrap(),
                "ada"
            );

            let custom_ty = m.getattr("CustomSchemaToken").unwrap();
            let custom_raw = br#""tok-123""#;
            let custom_res = decode_pydantic_from_buffer(
                PyBytes::new(py, custom_raw).as_any(),
                &custom_ty,
                custom_raw,
            )
            .unwrap();
            assert_eq!(
                custom_res
                    .getattr("raw")
                    .unwrap()
                    .extract::<String>()
                    .unwrap(),
                "tok-123"
            );

            let model_a = m.getattr("ModelA").unwrap();
            let model_a_box = lookup_or_create_dispatch_box(py, &model_a).unwrap();
            assert!(model_a_box.get().entry.has_pydantic_core_schema);
            let pdc_box = lookup_or_create_dispatch_box(py, &pdc_ty).unwrap();
            assert!(pdc_box.get().entry.has_pydantic_core_schema);

            let d1 = PyDict::new(py);
            d1.set_item("kind", "x").unwrap();
            d1.set_item("value", 10i64).unwrap();
            let d2 = PyDict::new(py);
            d2.set_item("kind", "y").unwrap();
            d2.set_item("value", 20i64).unwrap();
            let rows_list = PyList::new(py, [&d1, &d2]).unwrap();
            let batch_a = hydrate_rows_vectorcall(py, &model_a, rows_list.as_any(), None).unwrap();
            assert_eq!(batch_a.len(), 2);
            assert_eq!(
                batch_a
                    .get_item(0)
                    .unwrap()
                    .getattr("value")
                    .unwrap()
                    .extract::<i64>()
                    .unwrap(),
                10
            );

            let empty_list = PyList::empty(py);
            assert_eq!(
                hydrate_rows_vectorcall(py, &model_a, empty_list.as_any(), None)
                    .unwrap()
                    .len(),
                0
            );
            let empty_tuple = PyTuple::empty(py);
            assert_eq!(
                hydrate_rows_vectorcall(py, &model_a, empty_tuple.as_any(), None)
                    .unwrap()
                    .len(),
                0
            );

            let gen_mod = run_py_module(
                py,
                r#"
def gen_pdc():
    yield {"id": 1, "name": "one"}
    yield {"id": 2, "name": "two"}
"#,
                "test_gen_pdc_mod",
            );
            let gen_iter = gen_mod.call_method0("gen_pdc").unwrap();
            let batch_pdc = hydrate_rows_vectorcall(py, &pdc_ty, &gen_iter, None).unwrap();
            assert_eq!(batch_pdc.len(), 2);
            assert_eq!(
                batch_pdc
                    .get_item(1)
                    .unwrap()
                    .getattr("name")
                    .unwrap()
                    .extract::<String>()
                    .unwrap(),
                "two"
            );
        });
    }

    #[test]
    fn test_projected_pydict_extraction_and_wide_refcount_balance() {
        let (schema_cls_py, cols_py, rows_py) = Python::attach(|py| {
            let m = run_py_module(
                py,
                r#"
import dataclasses
import gc
import sys
import msgspec

class ProjStruct(msgspec.Struct, frozen=True, gc=False):
    a: int
    b: str = "default-b"
    c: int = 99

@dataclasses.dataclass
class ProjDC:
    a: int
    b: str = "default-b"
    c: int = 99

class Box:
    pass

wide_fields = [(f"f{i}", object) for i in range(40)]
WideStruct = msgspec.defstruct("WideProjStruct", wide_fields, frozen=True)

@dataclasses.dataclass
class WideExplodingDC:
    f0: object
    f1: object
    f2: object
    f3: object
    f4: object
    f5: object
    f6: object
    f7: object
    f8: object
    f9: object
    f10: object
    f11: object
    f12: object
    f13: object
    f14: object
    f15: object
    f16: object
    f17: object
    f18: object
    f19: object
    f20: object
    f21: object
    f22: object
    f23: object
    f24: object
    f25: object
    f26: object
    f27: object
    f28: object
    f29: object
    f30: object
    f31: object
    f32: object
    f33: object
    f34: object
    f35: object
    f36: object
    f37: object
    f38: object
    f39: object

    def __post_init__(self) -> None:
        raise ValueError("boom wide")

def make_wide_dict_and_vals():
    vals = [Box() for _ in range(40)]
    d = {f"f{i}": vals[i] for i in range(40)}
    d["extra_col"] = Box()
    return vals, d
"#,
                "test_proj_dict_mod",
            );

            let proj_struct = m.getattr("ProjStruct").unwrap();
            let proj_dc = m.getattr("ProjDC").unwrap();

            let exact_dict = PyDict::new(py);
            exact_dict.set_item("a", 1i64).unwrap();
            exact_dict.set_item("b", "x").unwrap();
            exact_dict.set_item("c", 2i64).unwrap();

            let r_exact = hydrate_one_vectorcall(py, &proj_struct, &exact_dict, None).unwrap();
            assert_eq!(r_exact.getattr("a").unwrap().extract::<i64>().unwrap(), 1);
            assert_eq!(
                r_exact.getattr("b").unwrap().extract::<String>().unwrap(),
                "x"
            );
            assert_eq!(r_exact.getattr("c").unwrap().extract::<i64>().unwrap(), 2);

            let extra_dict = PyDict::new(py);
            extra_dict.set_item("a", 10i64).unwrap();
            extra_dict.set_item("b", "y").unwrap();
            extra_dict.set_item("c", 20i64).unwrap();
            extra_dict.set_item("extra", 999i64).unwrap();

            assert!(hydrate_one_vectorcall(py, &proj_struct, &extra_dict, None).is_err());
            assert!(hydrate_one_vectorcall(py, &proj_dc, &extra_dict, None).is_err());

            let cols_cba = PyTuple::new(py, ["c", "b", "a"]).unwrap();
            let r_proj =
                hydrate_one_vectorcall(py, &proj_struct, &extra_dict, Some(cols_cba.as_any()))
                    .unwrap();
            assert_eq!(r_proj.getattr("a").unwrap().extract::<i64>().unwrap(), 10);
            assert_eq!(
                r_proj.getattr("b").unwrap().extract::<String>().unwrap(),
                "y"
            );
            assert_eq!(r_proj.getattr("c").unwrap().extract::<i64>().unwrap(), 20);

            let partial_dict = PyDict::new(py);
            partial_dict.set_item("a", 7i64).unwrap();
            partial_dict.set_item("extra", 999i64).unwrap();
            let cols_abc = PyTuple::new(py, ["a", "b", "c"]).unwrap();
            let r_def =
                hydrate_one_vectorcall(py, &proj_dc, &partial_dict, Some(cols_abc.as_any()))
                    .unwrap();
            assert_eq!(r_def.getattr("a").unwrap().extract::<i64>().unwrap(), 7);
            assert_eq!(
                r_def.getattr("b").unwrap().extract::<String>().unwrap(),
                "default-b"
            );
            assert_eq!(r_def.getattr("c").unwrap().extract::<i64>().unwrap(), 99);

            let missing_req = PyDict::new(py);
            missing_req.set_item("b", "only-b").unwrap();
            assert!(
                hydrate_one_vectorcall(py, &proj_struct, &missing_req, Some(cols_abc.as_any()))
                    .is_err()
            );

            let sys_mod = py.import("sys").unwrap();
            let gc_mod = py.import("gc").unwrap();
            let getrefcount = sys_mod.getattr("getrefcount").unwrap();

            let wide_struct = m.getattr("WideStruct").unwrap();
            let wide_exploding = m.getattr("WideExplodingDC").unwrap();
            let wide_cols_vec: Vec<String> = (0..40).rev().map(|i| format!("f{i}")).collect();
            let wide_cols = PyTuple::new(py, wide_cols_vec).unwrap();

            let pair = m.call_method0("make_wide_dict_and_vals").unwrap();
            let vals = pair.get_item(0).unwrap();
            let wide_dict = pair.get_item(1).unwrap();

            let before_refs: Vec<usize> = (0..40)
                .map(|i| {
                    getrefcount
                        .call1((vals.get_item(i).unwrap(),))
                        .unwrap()
                        .extract::<usize>()
                        .unwrap()
                })
                .collect();

            let wide_res =
                hydrate_one_vectorcall(py, &wide_struct, &wide_dict, Some(wide_cols.as_any()))
                    .unwrap();
            assert!(
                wide_res
                    .getattr("f39")
                    .unwrap()
                    .is(vals.get_item(39).unwrap())
            );
            drop(wide_res);
            gc_mod.call_method0("collect").unwrap();

            let after_ok_refs: Vec<usize> = (0..40)
                .map(|i| {
                    getrefcount
                        .call1((vals.get_item(i).unwrap(),))
                        .unwrap()
                        .extract::<usize>()
                        .unwrap()
                })
                .collect();
            assert_eq!(after_ok_refs, before_refs);

            let err =
                hydrate_one_vectorcall(py, &wide_exploding, &wide_dict, Some(wide_cols.as_any()))
                    .unwrap_err();
            assert!(err.is_instance_of::<PyValueError>(py));
            drop(err);
            gc_mod.call_method0("collect").unwrap();

            let after_err_refs: Vec<usize> = (0..40)
                .map(|i| {
                    getrefcount
                        .call1((vals.get_item(i).unwrap(),))
                        .unwrap()
                        .extract::<usize>()
                        .unwrap()
                })
                .collect();
            assert_eq!(after_err_refs, before_refs);

            let stress_rows = PyList::new(py, [&extra_dict, &partial_dict]).unwrap();
            (
                proj_struct.unbind(),
                cols_abc.into_any().unbind(),
                stress_rows.into_any().unbind(),
            )
        });

        let thread_count = 8;
        let barrier = Arc::new(Barrier::new(thread_count));
        let mut handles = Vec::with_capacity(thread_count);
        for _ in 0..thread_count {
            let b = Arc::clone(&barrier);
            let (cls_ref, cols_ref, rows_ref) = Python::attach(|py| {
                (
                    schema_cls_py.clone_ref(py),
                    cols_py.clone_ref(py),
                    rows_py.clone_ref(py),
                )
            });
            handles.push(std::thread::spawn(move || {
                b.wait();
                for _ in 0..50 {
                    Python::attach(|py| {
                        let out = hydrate_rows_vectorcall(
                            py,
                            cls_ref.bind(py),
                            rows_ref.bind(py),
                            Some(cols_ref.bind(py)),
                        )
                        .unwrap();
                        assert_eq!(out.len(), 2);
                        assert_eq!(
                            out.get_item(0)
                                .unwrap()
                                .getattr("b")
                                .unwrap()
                                .extract::<String>()
                                .unwrap(),
                            "y"
                        );
                        assert_eq!(
                            out.get_item(1)
                                .unwrap()
                                .getattr("b")
                                .unwrap()
                                .extract::<String>()
                                .unwrap(),
                            "default-b"
                        );
                    });
                }
            }));
        }
        for h in handles {
            h.join().unwrap();
        }
    }

    #[test]
    fn test_sqlalchemy_baserow_and_rowmapping_unpacking() {
        Python::attach(|py| {
            let m = run_py_module(
                py,
                r#"
import msgspec
import sqlalchemy as sa

class ItemRow(msgspec.Struct, frozen=True, gc=False):
    id: int
    name: str
    score: int

wide_specs = [(f"c{i}", int) for i in range(40)]
WideSaStruct = msgspec.defstruct("WideSaStruct", wide_specs, frozen=True, gc=False)

def build_sa_fixtures():
    eng = sa.create_engine("sqlite://")
    with eng.connect() as conn:
        exact_rows = conn.execute(sa.text("SELECT 1 AS id, 'ada' AS name, 100 AS score")).fetchall()
        rev_rows = conn.execute(sa.text("SELECT 200 AS score, 'grace' AS name, 2 AS id")).fetchall()
        extra_rows = conn.execute(
            sa.text("SELECT 'ignored' AS extra_a, 'linus' AS name, 3 AS id, 300 AS score, 999 AS extra_b")
        ).fetchall()
        wide_select = ", ".join(f"{i * 2} AS c{i}" for i in reversed(range(40)))
        wide_rows = conn.execute(sa.text(f"SELECT {wide_select}")).fetchall()
        return exact_rows, rev_rows, extra_rows, wide_rows
"#,
                "test_sa_baserow_mod",
            );

            let item_cls = m.getattr("ItemRow").unwrap();
            let wide_cls = m.getattr("WideSaStruct").unwrap();
            let fixtures = m.call_method0("build_sa_fixtures").unwrap();
            let exact_rows = fixtures.get_item(0).unwrap();
            let rev_rows = fixtures.get_item(1).unwrap();
            let extra_rows = fixtures.get_item(2).unwrap();
            let wide_rows = fixtures.get_item(3).unwrap();

            let exact_row = exact_rows.get_item(0).unwrap();
            let rev_row = rev_rows.get_item(0).unwrap();
            let extra_row = extra_rows.get_item(0).unwrap();
            let wide_row = wide_rows.get_item(0).unwrap();

            let exact_map = exact_row.getattr("_mapping").unwrap();
            let rev_map = rev_row.getattr("_mapping").unwrap();
            let extra_map = extra_row.getattr("_mapping").unwrap();
            let wide_map = wide_row.getattr("_mapping").unwrap();

            for obj in [&exact_row, &exact_map] {
                let r = hydrate_one_vectorcall(py, &item_cls, obj, None).unwrap();
                assert_eq!(r.getattr("id").unwrap().extract::<i64>().unwrap(), 1);
                assert_eq!(
                    r.getattr("name").unwrap().extract::<String>().unwrap(),
                    "ada"
                );
                assert_eq!(r.getattr("score").unwrap().extract::<i64>().unwrap(), 100);
            }

            let cols_id_name = PyTuple::new(py, ["id", "name", "score"]).unwrap();
            let heterogeneous_batch = PyList::new(
                py,
                [
                    &exact_row, &rev_row, &extra_row, &exact_map, &rev_map, &extra_map,
                ],
            )
            .unwrap();
            let hydrated = hydrate_rows_vectorcall(
                py,
                &item_cls,
                heterogeneous_batch.as_any(),
                Some(cols_id_name.as_any()),
            )
            .unwrap();
            assert_eq!(hydrated.len(), 6);
            assert_eq!(
                hydrated
                    .get_item(1)
                    .unwrap()
                    .getattr("name")
                    .unwrap()
                    .extract::<String>()
                    .unwrap(),
                "grace"
            );
            assert_eq!(
                hydrated
                    .get_item(2)
                    .unwrap()
                    .getattr("id")
                    .unwrap()
                    .extract::<i64>()
                    .unwrap(),
                3
            );
            assert_eq!(
                hydrated
                    .get_item(5)
                    .unwrap()
                    .getattr("score")
                    .unwrap()
                    .extract::<i64>()
                    .unwrap(),
                300
            );

            let wide_batch = PyList::new(py, [&wide_row, &wide_map]).unwrap();
            let wide_hydrated =
                hydrate_rows_vectorcall(py, &wide_cls, wide_batch.as_any(), None).unwrap();
            assert_eq!(wide_hydrated.len(), 2);
            for idx in 0..2 {
                let item = wide_hydrated.get_item(idx).unwrap();
                for i in 0..40 {
                    assert_eq!(
                        item.getattr(format!("c{i}").as_str())
                            .unwrap()
                            .extract::<i64>()
                            .unwrap(),
                        (i * 2) as i64
                    );
                }
            }
        });
    }

    #[test]
    fn test_orm_extraction_plan_classification_and_aba_invalidation() {
        Python::attach(|py| {
            let m = run_py_module(
                py,
                r#"
import gc
import msgspec
import sqlalchemy as sa
from sqlalchemy.orm import DeclarativeBase, Mapped, mapped_column, relationship
import django.db.models
from django.db.models.query_utils import DeferredAttribute
from django.db.models.fields.related_descriptors import ForwardManyToOneDescriptor

class Schema(msgspec.Struct, frozen=True, gc=False):
    id: int
    name: str

class PlainObj:
    def __init__(self, id, name):
        self.id = id
        self.name = name

class PropObj:
    def __init__(self, id):
        self.id = id
    @property
    def name(self):
        return f"n-{self.id}"

class SlottedObj:
    __slots__ = ("id", "name")
    def __init__(self, id, name):
        self.id = id
        self.name = name

class Base(DeclarativeBase):
    pass

class SaParent(Base):
    __tablename__ = "t_parent_rs"
    id: Mapped[int] = mapped_column(primary_key=True)
    name: Mapped[str] = mapped_column()
    children: Mapped[list["SaChild"]] = relationship(back_populates="parent")

class SaChild(Base):
    __tablename__ = "t_child_rs"
    id: Mapped[int] = mapped_column(primary_key=True)
    parent_id: Mapped[int] = mapped_column(sa.ForeignKey("t_parent_rs.id"))
    parent: Mapped[SaParent] = relationship(back_populates="children")

class _DummyField:
    attname = "title"
    def get_attname(self):
        return "title"

class _DummyState:
    def __init__(self):
        self.fields_cache = {}

class _FakeRel:
    def __init__(self):
        self.name = "parent"
        self.cache_name = "parent"
        self.attname = "parent_id"
        self.related_model = object
    def is_cached(self, instance):
        return self.cache_name in instance._state.fields_cache

class FakeDjangoObj:
    _state = None
    title = DeferredAttribute(_DummyField())
    parent = ForwardManyToOneDescriptor(_FakeRel())
    def __init__(self, id, title=None, parent_cached=None):
        self._state = _DummyState()
        self.id = id
        if title is not None:
            self.__dict__["title"] = title
        if parent_cached is not None:
            self._state.fields_cache["parent"] = parent_cached

def make_dynamic_pair(tag):
    dyn_orm = type(f"DynOrm_{tag}", (), {"tag": tag})
    dyn_schema = msgspec.defstruct(f"DynSchema_{tag}", [("id", int), ("name", str)])
    return dyn_orm, dyn_schema
"#,
                "test_orm_plan_classify_mod",
            );

            let schema = m.getattr("Schema").unwrap();
            let schema_box = lookup_or_create_dispatch_box(py, &schema).unwrap();
            let schema_entry = &schema_box.get().entry;

            let fields_id_name = PyTuple::new(py, ["id", "name"]).unwrap();
            let h_id_name = hash_kwnames_tuple(py, &fields_id_name).unwrap();

            let plain_cls = m
                .getattr("PlainObj")
                .unwrap()
                .cast_into::<PyType>()
                .unwrap();
            let plain_plan = lookup_or_compile_orm_plan(
                py,
                &plain_cls,
                &schema,
                schema_entry,
                &fields_id_name,
                h_id_name,
            )
            .unwrap();
            assert_eq!(
                plain_plan.strategies,
                vec![
                    FieldExtractKind::DictFirstPlain,
                    FieldExtractKind::DictFirstPlain
                ]
            );
            assert!(plain_plan.needs_dict);
            assert!(!plain_plan.is_sqlalchemy_orm);
            assert!(!plain_plan.is_django_orm);

            let prop_cls = m.getattr("PropObj").unwrap().cast_into::<PyType>().unwrap();
            let prop_plan = lookup_or_compile_orm_plan(
                py,
                &prop_cls,
                &schema,
                schema_entry,
                &fields_id_name,
                h_id_name,
            )
            .unwrap();
            assert_eq!(
                prop_plan.strategies,
                vec![FieldExtractKind::DictFirstPlain, FieldExtractKind::GetAttr]
            );

            let slot_cls = m
                .getattr("SlottedObj")
                .unwrap()
                .cast_into::<PyType>()
                .unwrap();
            let slot_plan = lookup_or_compile_orm_plan(
                py,
                &slot_cls,
                &schema,
                schema_entry,
                &fields_id_name,
                h_id_name,
            )
            .unwrap();
            assert_eq!(
                slot_plan.strategies,
                vec![FieldExtractKind::GetAttr, FieldExtractKind::GetAttr]
            );
            assert!(!slot_plan.needs_dict);

            let sa_cls = m
                .getattr("SaParent")
                .unwrap()
                .cast_into::<PyType>()
                .unwrap();
            let sa_fields = PyTuple::new(py, ["id", "name", "children"]).unwrap();
            let sa_hash = hash_kwnames_tuple(py, &sa_fields).unwrap();
            let sa_plan =
                lookup_or_compile_orm_plan(py, &sa_cls, &schema, schema_entry, &sa_fields, sa_hash)
                    .unwrap();
            assert_eq!(
                sa_plan.strategies,
                vec![
                    FieldExtractKind::DictFirstScalar,
                    FieldExtractKind::DictFirstScalar,
                    FieldExtractKind::GetAttr,
                ]
            );
            assert!(sa_plan.is_sqlalchemy_orm);

            let dj_cls = m
                .getattr("FakeDjangoObj")
                .unwrap()
                .cast_into::<PyType>()
                .unwrap();
            let dj_fields = PyTuple::new(py, ["id", "title", "parent"]).unwrap();
            let dj_hash = hash_kwnames_tuple(py, &dj_fields).unwrap();
            let dj_plan =
                lookup_or_compile_orm_plan(py, &dj_cls, &schema, schema_entry, &dj_fields, dj_hash)
                    .unwrap();
            assert_eq!(
                dj_plan.strategies,
                vec![
                    FieldExtractKind::DictFirstPlain,
                    FieldExtractKind::DictFirstScalar,
                    FieldExtractKind::GetAttrDjangoRelation,
                ]
            );
            assert!(dj_plan.is_django_orm);

            let pair_a = m.call_method1("make_dynamic_pair", ("a",)).unwrap();
            let dyn_orm_a = pair_a.get_item(0).unwrap().cast_into::<PyType>().unwrap();
            let dyn_schema_a = pair_a.get_item(1).unwrap();
            let dyn_box_a = lookup_or_create_dispatch_box(py, &dyn_schema_a).unwrap();
            let dyn_orm_a_ptr = dyn_orm_a.as_ptr() as usize;
            let dyn_schema_a_ptr = dyn_schema_a.as_ptr() as usize;
            let dyn_plan_a = lookup_or_compile_orm_plan(
                py,
                &dyn_orm_a,
                &dyn_schema_a,
                &dyn_box_a.get().entry,
                &fields_id_name,
                h_id_name,
            )
            .unwrap();
            assert!(dyn_plan_a.matches(py, dyn_orm_a_ptr, dyn_schema_a_ptr, &fields_id_name));

            drop(dyn_box_a);
            drop(dyn_orm_a);
            drop(dyn_schema_a);
            drop(pair_a);
            py.import("gc").unwrap().call_method0("collect").unwrap();

            assert!(!dyn_plan_a.matches(py, dyn_orm_a_ptr, dyn_schema_a_ptr, &fields_id_name));

            let pair_b = m.call_method1("make_dynamic_pair", ("b",)).unwrap();
            let dyn_orm_b = pair_b.get_item(0).unwrap().cast_into::<PyType>().unwrap();
            let dyn_schema_b = pair_b.get_item(1).unwrap();
            let dyn_box_b = lookup_or_create_dispatch_box(py, &dyn_schema_b).unwrap();
            let dyn_plan_b = lookup_or_compile_orm_plan(
                py,
                &dyn_orm_b,
                &dyn_schema_b,
                &dyn_box_b.get().entry,
                &fields_id_name,
                h_id_name,
            )
            .unwrap();
            assert!(dyn_plan_b.matches(
                py,
                dyn_orm_b.as_ptr() as usize,
                dyn_schema_b.as_ptr() as usize,
                &fields_id_name
            ));
        });
    }

    #[test]
    fn test_orm_vectorcall_positional_iterables_and_refcount_on_error() {
        Python::attach(|py| {
            let m = run_py_module(
                py,
                r#"
from collections import deque
import dataclasses
from typing import Any
import attrs
import msgspec
import pydantic
import django.db.models
from django.db.models.query_utils import DeferredAttribute

class StructTarget(msgspec.Struct, frozen=True, gc=False):
    id: int
    name: str

@dataclasses.dataclass(frozen=True)
class DataclassTarget:
    id: int
    name: str

@attrs.define(frozen=True)
class AttrsTarget:
    id: int
    name: str

class PydanticTarget(pydantic.BaseModel):
    id: Any
    name: str

class OrmItem:
    def __init__(self, id, name):
        self.id = id
        self.name = name

class _DummyField:
    attname = "name"
    def get_attname(self):
        return "name"

class DeferredOrmItem:
    name = DeferredAttribute(_DummyField())
    def __init__(self, id):
        self.id = id
"#,
                "test_orm_iterables_mod",
            );

            let sys = py.import("sys").unwrap();
            let sentinel = m.getattr("OrmItem").unwrap().call1((1i64, "s")).unwrap();
            let baseline_rc: isize = sys
                .call_method1("getrefcount", (&sentinel,))
                .unwrap()
                .extract()
                .unwrap();

            let orm_1 = m
                .getattr("OrmItem")
                .unwrap()
                .call1((&sentinel, "one"))
                .unwrap();
            let orm_2 = m
                .getattr("OrmItem")
                .unwrap()
                .call1((&sentinel, "two"))
                .unwrap();

            for target_name in [
                "StructTarget",
                "DataclassTarget",
                "AttrsTarget",
                "PydanticTarget",
            ] {
                let target = m.getattr(target_name).unwrap();
                let orm_cls = m.getattr("OrmItem").unwrap().cast_into::<PyType>().unwrap();
                let target_box = lookup_or_create_dispatch_box(py, &target).unwrap();
                let perm_fields = PyTuple::new(py, ["name", "id"]).unwrap();
                let perm_hash = hash_kwnames_tuple(py, &perm_fields).unwrap();
                let plan = lookup_or_compile_orm_plan(
                    py,
                    &orm_cls,
                    &target,
                    &target_box.get().entry,
                    &perm_fields,
                    perm_hash,
                )
                .unwrap();
                if target_name == "PydanticTarget" {
                    assert_eq!(plan.col_plan, ColumnPermutationPlan::Keywords);
                } else {
                    assert_eq!(plan.col_plan, ColumnPermutationPlan::Permuted(vec![1, 0]));
                }

                let hydrated_perm = orm_to_struct_vectorcall(
                    py,
                    &target,
                    &orm_1,
                    Some(perm_fields.as_any()),
                    false,
                )
                .unwrap();
                assert_eq!(
                    hydrated_perm
                        .getattr("name")
                        .unwrap()
                        .extract::<String>()
                        .unwrap(),
                    "one"
                );
            }

            let struct_target = m.getattr("StructTarget").unwrap();
            let pydantic_target = m.getattr("PydanticTarget").unwrap();

            let pydantic_kwargs = PyDict::new(py);
            pydantic_kwargs.set_item("id", 99i64).unwrap();
            pydantic_kwargs.set_item("name", "single").unwrap();
            let pydantic_instance = pydantic_target.call((), Some(&pydantic_kwargs)).unwrap();
            let single_from_pydantic =
                orm_to_struct_vectorcall(py, &struct_target, &pydantic_instance, None, false)
                    .unwrap();
            assert!(single_from_pydantic.is_instance(&struct_target).unwrap());
            assert_eq!(
                single_from_pydantic
                    .getattr("id")
                    .unwrap()
                    .extract::<i64>()
                    .unwrap(),
                99
            );

            let locals = PyDict::new(py);
            locals
                .set_item("items", PyList::new(py, [&orm_1, &orm_2]).unwrap())
                .unwrap();
            let gen_obj = py.eval(c"(x for x in items)", None, Some(&locals)).unwrap();
            let from_gen = orm_to_struct_vectorcall(py, &struct_target, &gen_obj, None, false)
                .unwrap()
                .cast_into::<PyList>()
                .unwrap();
            assert_eq!(from_gen.len(), 2);

            let deque_obj = m
                .getattr("deque")
                .unwrap()
                .call1((PyList::new(py, [&orm_1, &orm_2]).unwrap(),))
                .unwrap();
            let from_deque = orm_to_struct_vectorcall(py, &struct_target, &deque_obj, None, false)
                .unwrap()
                .cast_into::<PyList>()
                .unwrap();
            assert_eq!(from_deque.len(), 2);

            let set_obj = pyo3::types::PySet::new(py, [&orm_1]).unwrap();
            let from_set =
                orm_to_struct_vectorcall(py, &struct_target, set_obj.as_any(), None, false)
                    .unwrap()
                    .cast_into::<PyList>()
                    .unwrap();
            assert_eq!(from_set.len(), 1);

            drop(from_gen);
            drop(from_deque);
            drop(from_set);
            drop(gen_obj);
            drop(deque_obj);
            drop(set_obj);
            drop(locals);

            let bad_deferred = m
                .getattr("DeferredOrmItem")
                .unwrap()
                .call1((&sentinel,))
                .unwrap();
            let err = orm_to_struct_vectorcall(py, &struct_target, &bad_deferred, None, true)
                .expect_err("deferred attribute under no_lazy_load=True must raise LazyLoadError");
            let lazy_ty = crate::errors::lazy_load_error_type(py).unwrap().bind(py);
            assert!(err.is_instance(py, lazy_ty));
            drop(err);
            drop(bad_deferred);
            drop(orm_1);
            drop(orm_2);

            let after_rc: isize = sys
                .call_method1("getrefcount", (&sentinel,))
                .unwrap()
                .extract()
                .unwrap();
            assert_eq!(after_rc, baseline_rc);
        });
    }

    #[test]
    fn test_hydrate_rows_vectorcall_pydantic_skips_shortcut_for_non_dict_rows() {
        Python::attach(|py| {
            let m = run_py_module(
                py,
                r#"
from collections.abc import Mapping
import pydantic
from pydantic import BaseModel

class ItemModel(BaseModel):
    id: int
    name: str

@pydantic.dataclasses.dataclass
class ItemPydanticDc:
    id: int
    name: str

class RowMappingDouble(Mapping):
    def __init__(self, id, name):
        self._data = {"id": id, "name": name}
    def __getitem__(self, key):
        return self._data[key]
    def __iter__(self):
        return iter(self._data)
    def __len__(self):
        return len(self._data)

class OrmItem:
    def __init__(self, id, name):
        self.id = id
        self.name = name
"#,
                "test_pyd_batch_non_dict_mod",
            );

            for schema_name in ["ItemModel", "ItemPydanticDc"] {
                let schema_cls = m.getattr(schema_name).unwrap();
                let mapping_row = m
                    .getattr("RowMappingDouble")
                    .unwrap()
                    .call1((1i64, "map"))
                    .unwrap();
                let orm_row = m.getattr("OrmItem").unwrap().call1((2i64, "orm")).unwrap();
                let tuple_row = (3i64, "tup");

                let mapping_batch = PyList::new(py, [&mapping_row]).unwrap();
                let res_mapping =
                    hydrate_rows_vectorcall(py, &schema_cls, mapping_batch.as_any(), None).unwrap();
                assert_eq!(res_mapping.len(), 1);
                assert_eq!(
                    res_mapping
                        .get_item(0)
                        .unwrap()
                        .getattr("name")
                        .unwrap()
                        .extract::<String>()
                        .unwrap(),
                    "map"
                );

                let orm_batch = PyList::new(py, [&orm_row]).unwrap();
                let res_orm =
                    hydrate_rows_vectorcall(py, &schema_cls, orm_batch.as_any(), None).unwrap();
                assert_eq!(res_orm.len(), 1);
                assert_eq!(
                    res_orm
                        .get_item(0)
                        .unwrap()
                        .getattr("name")
                        .unwrap()
                        .extract::<String>()
                        .unwrap(),
                    "orm"
                );

                let tuple_batch = PyList::new(py, [tuple_row]).unwrap();
                let res_tuple =
                    hydrate_rows_vectorcall(py, &schema_cls, tuple_batch.as_any(), None).unwrap();
                assert_eq!(res_tuple.len(), 1);
                assert_eq!(
                    res_tuple
                        .get_item(0)
                        .unwrap()
                        .getattr("name")
                        .unwrap()
                        .extract::<String>()
                        .unwrap(),
                    "tup"
                );

                let locals = PyDict::new(py);
                locals.set_item("src", mapping_batch).unwrap();
                let gen_obj = py.eval(c"(r for r in src)", None, Some(&locals)).unwrap();
                let res_gen = hydrate_rows_vectorcall(py, &schema_cls, &gen_obj, None).unwrap();
                assert_eq!(res_gen.len(), 1);
                assert_eq!(
                    res_gen
                        .get_item(0)
                        .unwrap()
                        .getattr("id")
                        .unwrap()
                        .extract::<i64>()
                        .unwrap(),
                    1
                );
            }
        });
    }
}
