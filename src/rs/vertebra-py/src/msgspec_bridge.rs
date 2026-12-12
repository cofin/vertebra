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
use std::sync::{Mutex, OnceLock, RwLock};

use pyo3::exceptions::{PyTypeError, PyValueError};
use pyo3::ffi;
use pyo3::intern;
use pyo3::prelude::*;
use pyo3::pyclass::{PyTraverseError, PyVisit};
use pyo3::sync::PyOnceLock;
use pyo3::types::{
    PyBytes, PyCFunction, PyDict, PyList, PyString, PyTuple, PyType, PyWeakrefMethods,
    PyWeakrefReference,
};

/// Length of the gRPC 5-byte Length-Prefixed Message (LPM) header.
pub use vertebra_core::grpc::GRPC_HEADER_LEN as GRPC_LPM_HEADER_LEN;

static MSGSPEC_JSON_DECODE: PyOnceLock<Py<PyAny>> = PyOnceLock::new();
static MSGSPEC_MSGPACK_DECODE: PyOnceLock<Py<PyAny>> = PyOnceLock::new();
static MSGSPEC_JSON_DECODER: PyOnceLock<Py<PyAny>> = PyOnceLock::new();
static MSGSPEC_MSGPACK_DECODER: PyOnceLock<Py<PyAny>> = PyOnceLock::new();
static MSGSPEC_STRUCT_TYPE: PyOnceLock<Option<Py<PyType>>> = PyOnceLock::new();

const L1_SIZE: usize = 128;
const L2_SHARDS: usize = 16;
const UNWEAKREFABLE_LRU_CAP: usize = 256;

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
    is_msgspec_struct: bool,
    kw_only: bool,
    json_decoder: PyOnceLock<Py<PyAny>>,
    msgpack_decoder: PyOnceLock<Py<PyAny>>,
    pydantic_validate_json: PyOnceLock<Option<Py<PyAny>>>,
    pydantic_validate_python: PyOnceLock<Option<Py<PyAny>>>,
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

impl TypeDispatchEntry {
    fn classify(py: Python<'_>, target_type: &Bound<'_, PyAny>) -> PyResult<Self> {
        let json_decoder = PyOnceLock::new();
        let msgpack_decoder = PyOnceLock::new();
        let pydantic_validate_json = PyOnceLock::new();
        let pydantic_validate_python = PyOnceLock::new();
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
            return Ok(Self {
                kind: DispatchKind::Msgspec,
                is_msgspec_struct: true,
                kw_only,
                json_decoder,
                msgpack_decoder,
                pydantic_validate_json,
                pydantic_validate_python,
                protobuf_decoder,
                struct_fields,
                pydantic_accepts_memoryview: AtomicBool::new(true),
            });
        }

        if let Ok(from_string) = target_type.getattr(intern!(py, "FromString")) {
            let _ = protobuf_decoder.set(py, Some(from_string.unbind()));
            let _ = pydantic_validate_python.set(py, None);
            return Ok(Self {
                kind: DispatchKind::Protobuf,
                is_msgspec_struct: false,
                kw_only: false,
                json_decoder,
                msgpack_decoder,
                pydantic_validate_json,
                pydantic_validate_python,
                protobuf_decoder,
                struct_fields,
                pydantic_accepts_memoryview: AtomicBool::new(true),
            });
        }

        if let Ok(validator) = target_type.getattr(intern!(py, "__pydantic_validator__")) {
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
                is_msgspec_struct: false,
                kw_only: false,
                json_decoder,
                msgpack_decoder,
                pydantic_validate_json,
                pydantic_validate_python,
                protobuf_decoder,
                struct_fields,
                pydantic_accepts_memoryview: AtomicBool::new(true),
            });
        }

        if let Ok(model_val_json) = target_type.getattr(intern!(py, "model_validate_json")) {
            let _ = pydantic_validate_json.set(py, Some(model_val_json.unbind()));
            let _ = pydantic_validate_python.set(py, None);
            let _ = protobuf_decoder.set(py, None);
            return Ok(Self {
                kind: DispatchKind::Pydantic,
                is_msgspec_struct: false,
                kw_only: false,
                json_decoder,
                msgpack_decoder,
                pydantic_validate_json,
                pydantic_validate_python,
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
            return Ok(Self {
                kind: DispatchKind::Protobuf,
                is_msgspec_struct: false,
                kw_only: false,
                json_decoder,
                msgpack_decoder,
                pydantic_validate_json,
                pydantic_validate_python,
                protobuf_decoder,
                struct_fields,
                pydantic_accepts_memoryview: AtomicBool::new(true),
            });
        }

        let _ = protobuf_decoder.set(py, None);
        let _ = pydantic_validate_python.set(py, None);
        Ok(Self {
            kind: DispatchKind::Generic,
            is_msgspec_struct: false,
            kw_only: false,
            json_decoder,
            msgpack_decoder,
            pydantic_validate_json,
            pydantic_validate_python,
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

#[inline]
// SAFETY: `py` witnesses the attached GIL, `callable_ptr` is a valid borrowed callable
// `PyObject*`, and `slice` remains valid and immutable for the synchronous `PyObject_Vectorcall`.
unsafe fn vectorcall_with_memoryview<'py>(
    py: Python<'py>,
    callable_ptr: *mut ffi::PyObject,
    slice: &[u8],
    fallback_on_type_error: bool,
) -> PyResult<Bound<'py, PyAny>> {
    // SAFETY: `PyMemoryView_FromMemory` / `PyBytes_FromStringAndSize` yield freshly owned pointers
    // decref'd right after `PyObject_Vectorcall` (slot 0 reserved for `PY_VECTORCALL_ARGUMENTS_OFFSET`),
    // and `Bound::from_owned_ptr` adopts the non-null owned result under the attached GIL (`py`).
    unsafe {
        let ptr = if slice.is_empty() {
            std::ptr::NonNull::<u8>::dangling().as_ptr()
        } else {
            slice.as_ptr()
        };
        let mv = ffi::PyMemoryView_FromMemory(
            ptr as *mut std::os::raw::c_char,
            slice.len() as ffi::Py_ssize_t,
            ffi::PyBUF_READ,
        );
        if mv.is_null() {
            return Err(PyErr::fetch(py));
        }
        let args = [ptr::null_mut(), mv];
        let res = ffi::PyObject_Vectorcall(
            callable_ptr,
            args.as_ptr().add(1),
            1 | ffi::PY_VECTORCALL_ARGUMENTS_OFFSET,
            ptr::null_mut(),
        );
        ffi::Py_DECREF(mv);
        if !res.is_null() {
            return Ok(Bound::from_owned_ptr(py, res));
        }

        let err = PyErr::fetch(py);
        if fallback_on_type_error && err.is_instance_of::<pyo3::exceptions::PyTypeError>(py) {
            let py_bytes = ffi::PyBytes_FromStringAndSize(
                ptr as *const std::os::raw::c_char,
                slice.len() as ffi::Py_ssize_t,
            );
            if py_bytes.is_null() {
                return Err(PyErr::fetch(py));
            }
            let retry_args = [ptr::null_mut(), py_bytes];
            let retry_res = ffi::PyObject_Vectorcall(
                callable_ptr,
                retry_args.as_ptr().add(1),
                1 | ffi::PY_VECTORCALL_ARGUMENTS_OFFSET,
                ptr::null_mut(),
            );
            ffi::Py_DECREF(py_bytes);
            if retry_res.is_null() {
                return Err(PyErr::fetch(py));
            }
            return Ok(Bound::from_owned_ptr(py, retry_res));
        }
        Err(err)
    }
}

/// Decode a raw byte slice directly via `msgspec` using an ephemeral read-only `PyMemoryView_FromMemory` + `PyObject_Vectorcall`.
pub fn decode_msgspec_from_slice<'py>(
    py: Python<'py>,
    slice: &[u8],
    target_type: Option<&Bound<'py, PyAny>>,
    format: &str,
) -> PyResult<Bound<'py, PyAny>> {
    let is_msgpack = is_msgpack_format(format);
    if let Some(ty) = target_type
        && !ty.is_none()
    {
        let dispatch_box = lookup_or_create_dispatch_box(py, ty)?;
        let callable = dispatch_box
            .get()
            .entry
            .get_or_init_msgspec_decoder(py, ty, is_msgpack)?;
        // SAFETY: `py` witnesses the attached GIL, `dispatch_box` keeps `callable` alive for
        // the synchronous vectorcall, and `slice` outlives the call.
        return unsafe { vectorcall_with_memoryview(py, callable.as_ptr(), slice, false) };
    }
    let callable = get_msgspec_decode_fn(py, is_msgpack)?;
    // SAFETY: `py` witnesses the attached GIL, `callable` is backed by a `PyOnceLock`, and
    // `slice` outlives the synchronous vectorcall.
    unsafe { vectorcall_with_memoryview(py, callable.as_ptr(), slice, false) }
}

/// Decode a PEP 3118 buffer owner (`Request` or `WsgiInput`) directly via `msgspec` using `PyObject_Vectorcall`.
#[allow(
    clippy::not_unsafe_ptr_arg_deref,
    reason = "callers pass a borrowed PyObject* while holding Python<'py> GIL proof"
)]
pub fn decode_msgspec_from_buffer<'py>(
    py: Python<'py>,
    buffer_owner_ptr: *mut ffi::PyObject,
    target_type: Option<&Bound<'py, PyAny>>,
    format: &str,
) -> PyResult<Bound<'py, PyAny>> {
    let is_msgpack = is_msgpack_format(format);
    let dispatch_box = match target_type {
        Some(ty) if !ty.is_none() => Some((ty, lookup_or_create_dispatch_box(py, ty)?)),
        _ => None,
    };
    let callable_ptr = match &dispatch_box {
        Some((ty, boxed)) => boxed
            .get()
            .entry
            .get_or_init_msgspec_decoder(py, ty, is_msgpack)?
            .as_ptr(),
        None => get_msgspec_decode_fn(py, is_msgpack)?.as_ptr(),
    };

    // SAFETY: `py` witnesses the attached GIL, `buffer_owner_ptr` is a valid borrowed PEP 3118
    // `PyObject*`, `callable_ptr` is kept alive by `dispatch_box` or `PyOnceLock`,
    // `PyMemoryView_FromObject` returns a fresh owned view decref'd after `PyObject_Vectorcall`
    // (slot 0 reserved for `PY_VECTORCALL_ARGUMENTS_OFFSET`), and `Bound::from_owned_ptr` adopts
    // the non-null owned result.
    unsafe {
        let mv = ffi::PyMemoryView_FromObject(buffer_owner_ptr);
        if mv.is_null() {
            return Err(PyErr::fetch(py));
        }
        let args = [ptr::null_mut(), mv];
        let res = ffi::PyObject_Vectorcall(
            callable_ptr,
            args.as_ptr().add(1),
            1 | ffi::PY_VECTORCALL_ARGUMENTS_OFFSET,
            ptr::null_mut(),
        );
        ffi::Py_DECREF(mv);
        if res.is_null() {
            return Err(PyErr::fetch(py));
        }
        Ok(Bound::from_owned_ptr(py, res))
    }
}

/// Decode a PEP 3118 buffer owner directly via a pre-compiled decoder callable using `PyObject_Vectorcall`.
#[allow(
    clippy::not_unsafe_ptr_arg_deref,
    reason = "callers pass a borrowed PyObject* while holding Python<'py> GIL proof"
)]
pub fn decode_with_from_buffer<'py>(
    py: Python<'py>,
    buffer_owner_ptr: *mut ffi::PyObject,
    decoder: &Bound<'py, PyAny>,
) -> PyResult<Bound<'py, PyAny>> {
    // SAFETY: `py` witnesses the attached GIL, `buffer_owner_ptr` is a valid borrowed PEP 3118
    // `PyObject*`, `decoder` stays alive across the synchronous vectorcall, `PyMemoryView_FromObject`
    // returns a fresh owned view decref'd after `PyObject_Vectorcall` (slot 0 reserved for
    // `PY_VECTORCALL_ARGUMENTS_OFFSET`), and `Bound::from_owned_ptr` adopts the non-null result.
    unsafe {
        let mv = ffi::PyMemoryView_FromObject(buffer_owner_ptr);
        if mv.is_null() {
            return Err(PyErr::fetch(py));
        }
        let args = [ptr::null_mut(), mv];
        let res = ffi::PyObject_Vectorcall(
            decoder.as_ptr(),
            args.as_ptr().add(1),
            1 | ffi::PY_VECTORCALL_ARGUMENTS_OFFSET,
            ptr::null_mut(),
        );
        ffi::Py_DECREF(mv);
        if res.is_null() {
            return Err(PyErr::fetch(py));
        }
        Ok(Bound::from_owned_ptr(py, res))
    }
}

/// Decode a raw byte slice directly via a pre-compiled decoder callable using an ephemeral `memoryview`.
pub fn decode_with_from_slice<'py>(
    py: Python<'py>,
    slice: &[u8],
    decoder: &Bound<'py, PyAny>,
) -> PyResult<Bound<'py, PyAny>> {
    // SAFETY: `py` witnesses the attached GIL, `decoder` stays alive across the synchronous
    // vectorcall, and `slice` outlives the ephemeral read-only `PyMemoryView_FromMemory`.
    unsafe { vectorcall_with_memoryview(py, decoder.as_ptr(), slice, false) }
}

#[inline]
// SAFETY: `py` witnesses the attached GIL and `callable_ptr` is a valid borrowed callable `PyObject*`.
unsafe fn vectorcall_with_pybytes<'py>(
    py: Python<'py>,
    callable_ptr: *mut ffi::PyObject,
    raw: &[u8],
) -> PyResult<Bound<'py, PyAny>> {
    // SAFETY: `PyBytes_FromStringAndSize` returns a fresh owned `PyBytes*` decref'd after
    // `PyObject_Vectorcall` (slot 0 reserved for `PY_VECTORCALL_ARGUMENTS_OFFSET`), and
    // `Bound::from_owned_ptr` adopts the non-null owned result under `py`.
    unsafe {
        let data_ptr = if raw.is_empty() {
            std::ptr::NonNull::<u8>::dangling().as_ptr()
        } else {
            raw.as_ptr()
        };
        let py_bytes = ffi::PyBytes_FromStringAndSize(
            data_ptr as *const std::os::raw::c_char,
            raw.len() as ffi::Py_ssize_t,
        );
        if py_bytes.is_null() {
            return Err(PyErr::fetch(py));
        }
        let args = [ptr::null_mut(), py_bytes];
        let res = ffi::PyObject_Vectorcall(
            callable_ptr,
            args.as_ptr().add(1),
            1 | ffi::PY_VECTORCALL_ARGUMENTS_OFFSET,
            ptr::null_mut(),
        );
        ffi::Py_DECREF(py_bytes);
        if res.is_null() {
            return Err(PyErr::fetch(py));
        }
        Ok(Bound::from_owned_ptr(py, res))
    }
}

// SAFETY: `py` witnesses the attached GIL and `buffer_owner_ptr` is either null or a valid
// borrowed `PyObject*` kept alive for the synchronous call.
unsafe fn decode_pydantic_with_entry<'py>(
    py: Python<'py>,
    buffer_owner_ptr: *mut ffi::PyObject,
    entry: &TypeDispatchEntry,
    validator_or_type: &Bound<'py, PyAny>,
    raw_fallback: &[u8],
) -> PyResult<Bound<'py, PyAny>> {
    let validate_fn = entry.get_or_init_pydantic_validate_json(py, validator_or_type)?;
    let validate_ptr = validate_fn.as_ptr();

    // SAFETY: `py` witnesses the attached GIL, `validate_ptr` stays alive via `entry`'s
    // `PyOnceLock`, `buffer_owner_ptr` (when non-null) is a valid borrowed `PyObject*`, and any
    // freshly created `memoryview` or `PyBytes` is decref'd immediately after `PyObject_Vectorcall`.
    unsafe {
        if !buffer_owner_ptr.is_null()
            && (ffi::PyBytes_Check(buffer_owner_ptr) != 0
                || ffi::PyByteArray_Check(buffer_owner_ptr) != 0)
        {
            let args = [ptr::null_mut(), buffer_owner_ptr];
            let res = ffi::PyObject_Vectorcall(
                validate_ptr,
                args.as_ptr().add(1),
                1 | ffi::PY_VECTORCALL_ARGUMENTS_OFFSET,
                ptr::null_mut(),
            );
            if res.is_null() {
                return Err(PyErr::fetch(py));
            }
            return Ok(Bound::from_owned_ptr(py, res));
        }

        if entry.pydantic_accepts_memoryview.load(Ordering::Relaxed) {
            let mv = if !buffer_owner_ptr.is_null() {
                ffi::PyMemoryView_FromObject(buffer_owner_ptr)
            } else {
                let data_ptr = if raw_fallback.is_empty() {
                    std::ptr::NonNull::<u8>::dangling().as_ptr()
                } else {
                    raw_fallback.as_ptr()
                };
                ffi::PyMemoryView_FromMemory(
                    data_ptr as *mut std::os::raw::c_char,
                    raw_fallback.len() as ffi::Py_ssize_t,
                    ffi::PyBUF_READ,
                )
            };
            if mv.is_null() {
                return Err(PyErr::fetch(py));
            }
            let args = [ptr::null_mut(), mv];
            let res = ffi::PyObject_Vectorcall(
                validate_ptr,
                args.as_ptr().add(1),
                1 | ffi::PY_VECTORCALL_ARGUMENTS_OFFSET,
                ptr::null_mut(),
            );
            ffi::Py_DECREF(mv);
            if !res.is_null() {
                return Ok(Bound::from_owned_ptr(py, res));
            }

            let mv_err = PyErr::fetch(py);
            let is_type_err = mv_err.is_instance_of::<PyTypeError>(py);
            let is_value_err = !is_type_err && mv_err.is_instance_of::<PyValueError>(py);
            if !is_type_err && !is_value_err {
                return Err(mv_err);
            }
            if is_type_err {
                entry
                    .pydantic_accepts_memoryview
                    .store(false, Ordering::Relaxed);
            }
            let retry = vectorcall_with_pybytes(py, validate_ptr, raw_fallback);
            if is_value_err && retry.is_ok() {
                entry
                    .pydantic_accepts_memoryview
                    .store(false, Ordering::Relaxed);
            }
            return retry;
        }

        vectorcall_with_pybytes(py, validate_ptr, raw_fallback)
    }
}

/// Decode a PEP 3118 buffer owner (`Request` or `WsgiInput`) via `pydantic-core` `validate_json`.
#[allow(
    clippy::not_unsafe_ptr_arg_deref,
    reason = "callers pass a borrowed PyObject* while holding Python<'py> GIL proof"
)]
pub fn decode_pydantic_from_buffer<'py>(
    py: Python<'py>,
    buffer_owner_ptr: *mut ffi::PyObject,
    validator_or_type: &Bound<'py, PyAny>,
    raw_fallback: &[u8],
) -> PyResult<Bound<'py, PyAny>> {
    let dispatch_box = lookup_or_create_dispatch_box(py, validator_or_type)?;
    let entry = &dispatch_box.get().entry;
    // SAFETY: `py` witnesses the attached GIL and `buffer_owner_ptr` is null or a valid borrowed
    // `PyObject*` kept alive by the caller.
    unsafe {
        decode_pydantic_with_entry(py, buffer_owner_ptr, entry, validator_or_type, raw_fallback)
    }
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

/// Decode a single gRPC payload slice into `target_type` using `msgspec` (MsgPack/JSON), `pydantic-core`, or Protobuf `FromString`.
pub fn decode_grpc_payload_slice<'py>(
    py: Python<'py>,
    payload: &[u8],
    target_type: Option<&Bound<'py, PyAny>>,
    format: &str,
) -> PyResult<Bound<'py, PyAny>> {
    if let Some(ty) = target_type
        && !ty.is_none()
    {
        let dispatch_box = lookup_or_create_dispatch_box(py, ty)?;
        let entry = &dispatch_box.get().entry;
        if (entry.kind == DispatchKind::Protobuf || is_proto_format(format))
            && let Some(Some(proto_fn)) = entry.protobuf_decoder.get(py)
        {
            // SAFETY: `py` witnesses the attached GIL, `dispatch_box` keeps `proto_fn` alive,
            // and `payload` outlives the synchronous vectorcall.
            return unsafe { vectorcall_with_memoryview(py, proto_fn.as_ptr(), payload, true) };
        }
        if entry.kind == DispatchKind::Pydantic && !is_msgpack_format(format) {
            // SAFETY: `py` witnesses the attached GIL and `ptr::null_mut()` selects the slice
            // memoryview/bytes path in `decode_pydantic_with_entry`.
            return unsafe { decode_pydantic_with_entry(py, ptr::null_mut(), entry, ty, payload) };
        }
        let is_msgpack = is_msgpack_format(format);
        let callable = entry.get_or_init_msgspec_decoder(py, ty, is_msgpack)?;
        // SAFETY: `py` witnesses the attached GIL, `dispatch_box` keeps `callable` alive,
        // and `payload` outlives the synchronous vectorcall.
        return unsafe { vectorcall_with_memoryview(py, callable.as_ptr(), payload, false) };
    }
    decode_msgspec_from_slice(py, payload, target_type, format)
}

/// Decode a unary gRPC LPM frame from `raw` in zero copy via `PyMemoryView_FromMemory` + `PyObject_Vectorcall`.
pub fn decode_grpc_unary_from_slice<'py>(
    py: Python<'py>,
    raw: &[u8],
    target_type: Option<&Bound<'py, PyAny>>,
    format: &str,
) -> PyResult<Bound<'py, PyAny>> {
    let (_compressed, payload, _consumed) = strip_grpc_lpm_header(raw)?;
    decode_grpc_payload_slice(py, payload, target_type, format)
}

/// Decode all concatenated 5-byte LPM gRPC frames in `raw` into a Python `list` in zero copy.
pub fn decode_grpc_frames_from_slice<'py>(
    py: Python<'py>,
    raw: &[u8],
    target_type: Option<&Bound<'py, PyAny>>,
    format: &str,
) -> PyResult<Bound<'py, PyList>> {
    if raw.is_empty() {
        return Ok(PyList::empty(py));
    }

    let mut slices: Vec<&[u8]> = Vec::with_capacity(4);
    let mut offset = 0usize;
    while offset + GRPC_LPM_HEADER_LEN <= raw.len() {
        let flag = raw[offset];
        if flag > 1 {
            if offset == 0 {
                slices.push(raw);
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
                slices.push(raw);
            }
            break;
        }
        slices.push(&raw[offset + GRPC_LPM_HEADER_LEN..offset + GRPC_LPM_HEADER_LEN + msg_len]);
        offset += GRPC_LPM_HEADER_LEN + msg_len;
    }

    // SAFETY: `py` witnesses the attached GIL; `PyList_New` allocates an owned list of exact
    // `slices.len()`, `PyList_SET_ITEM` steals each freshly owned `item.into_ptr()` at `i < len`,
    // errors decref `out_list`, and `Bound::from_owned_ptr` adopts the populated `PyList*`.
    unsafe {
        let out_list = ffi::PyList_New(slices.len() as ffi::Py_ssize_t);
        if out_list.is_null() {
            return Err(PyErr::fetch(py));
        }
        for (i, payload) in slices.into_iter().enumerate() {
            match decode_grpc_payload_slice(py, payload, target_type, format) {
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

/// Resolve and cache the field names `PyTuple` for a struct, dataclass, attrs, or Pydantic model.
fn resolve_struct_fields<'py>(
    py: Python<'py>,
    schema_type: &Bound<'py, PyAny>,
    explicit_fields: Option<&Bound<'py, PyTuple>>,
) -> PyResult<Bound<'py, PyTuple>> {
    if let Some(f) = explicit_fields {
        return Ok(f.clone());
    }
    let dispatch_box = lookup_or_create_dispatch_box(py, schema_type)?;
    dispatch_box
        .get()
        .entry
        .get_or_init_struct_fields(py, schema_type)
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
    if !entry.is_msgspec_struct || entry.kw_only || kwnames.is_empty() {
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

fn validate_unique_kwnames(py: Python<'_>, kwnames: &Bound<'_, PyTuple>) -> PyResult<()> {
    let n = kwnames.len();
    if n < 2 {
        return Ok(());
    }
    let ptr = kwnames.as_ptr();
    // SAFETY: `py` witnesses the attached thread state, `kwnames` is a live `PyTuple` of length `n`,
    // `PyTuple_GET_ITEM` reads in-bounds `0..n`, and `PyUnicode_Check` guards `PyString` casts.
    unsafe {
        if n <= 32 {
            for i in 0..n {
                let lhs_ptr = ffi::PyTuple_GET_ITEM(ptr, i as ffi::Py_ssize_t);
                if ffi::PyUnicode_Check(lhs_ptr) == 0 {
                    continue;
                }
                let lhs_bound =
                    Bound::from_borrowed_ptr(py, lhs_ptr).cast_into_unchecked::<PyString>();
                let Ok(lhs_str) = lhs_bound.to_str() else {
                    continue;
                };
                for j in (i + 1)..n {
                    let rhs_ptr = ffi::PyTuple_GET_ITEM(ptr, j as ffi::Py_ssize_t);
                    if lhs_ptr == rhs_ptr {
                        return Err(PyTypeError::new_err(format!(
                            "got multiple values for keyword argument '{lhs_str}'"
                        )));
                    }
                    if ffi::PyUnicode_Check(rhs_ptr) == 0 {
                        continue;
                    }
                    let rhs_bound =
                        Bound::from_borrowed_ptr(py, rhs_ptr).cast_into_unchecked::<PyString>();
                    if rhs_bound.to_str().ok() == Some(lhs_str) {
                        return Err(PyTypeError::new_err(format!(
                            "got multiple values for keyword argument '{lhs_str}'"
                        )));
                    }
                }
            }
            return Ok(());
        }

        let mut seen: HashSet<&str> = HashSet::with_capacity(n);
        let mut owned_strings: Vec<Bound<'_, PyString>> = Vec::with_capacity(n);
        for i in 0..n {
            let item_ptr = ffi::PyTuple_GET_ITEM(ptr, i as ffi::Py_ssize_t);
            if ffi::PyUnicode_Check(item_ptr) != 0 {
                owned_strings
                    .push(Bound::from_borrowed_ptr(py, item_ptr).cast_into_unchecked::<PyString>());
            }
        }
        for s in &owned_strings {
            if let Ok(name) = s.to_str()
                && !seen.insert(name)
            {
                return Err(PyTypeError::new_err(format!(
                    "got multiple values for keyword argument '{name}'"
                )));
            }
        }
    }
    Ok(())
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
) -> PyResult<*mut ffi::PyObject> {
    // SAFETY: `item_ptr` is a valid borrowed `PyObject*` under `py`; tuple elements, snapshotted
    // list `Py_NewRef` items, and owned `PyObject_GetItem`/`PyObject_GetAttr` values remain valid
    // across `PyObject_Vectorcall` (slot 0 reserved for `PY_VECTORCALL_ARGUMENTS_OFFSET`), owned
    // temporaries are decref'd on every path, and `Ok` returns a freshly owned `PyObject*`.
    unsafe {
        if ffi::PyObject_IsInstance(item_ptr, schema_type.as_ptr()) == 1 {
            ffi::Py_INCREF(item_ptr);
            return Ok(item_ptr);
        }

        if ffi::PyDict_Check(item_ptr) != 0 {
            if let Some(val_fn) = pydantic_validate_python {
                let args = [ptr::null_mut(), item_ptr];
                let res = ffi::PyObject_Vectorcall(
                    val_fn.as_ptr(),
                    args.as_ptr().add(1),
                    1 | ffi::PY_VECTORCALL_ARGUMENTS_OFFSET,
                    ptr::null_mut(),
                );
                if res.is_null() {
                    return Err(PyErr::fetch(py));
                }
                return Ok(res);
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
                    ColumnPermutationPlan::Permuted(perm) => {
                        let items = snapshot.as_items_slice();
                        if seq_len <= 32 {
                            let mut perm_buf: [*mut ffi::PyObject; 33] = [ptr::null_mut(); 33];
                            for (dst, &src) in perm.iter().enumerate() {
                                perm_buf[dst + 1] = items[src];
                            }
                            ffi::PyObject_Vectorcall(
                                schema_type.as_ptr(),
                                perm_buf.as_mut_ptr().add(1),
                                perm.len() | ffi::PY_VECTORCALL_ARGUMENTS_OFFSET,
                                ptr::null_mut(),
                            )
                        } else {
                            let mut heap_perm: Vec<*mut ffi::PyObject> =
                                Vec::with_capacity(perm.len() + 1);
                            heap_perm.push(ptr::null_mut());
                            for &src in perm {
                                heap_perm.push(items[src]);
                            }
                            ffi::PyObject_Vectorcall(
                                schema_type.as_ptr(),
                                heap_perm.as_mut_ptr().add(1),
                                perm.len() | ffi::PY_VECTORCALL_ARGUMENTS_OFFSET,
                                ptr::null_mut(),
                            )
                        }
                    }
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
            let items: Vec<Bound<'py, PyAny>> = l.iter().collect();
            return PyTuple::new(py, items);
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
    let kwnames = normalize_columns_tuple_with_entry(py, columns, schema_type, entry)?;
    let plan = build_column_permutation_plan(py, entry, schema_type, &kwnames);
    if columns.is_some() && matches!(plan, ColumnPermutationPlan::Keywords) {
        validate_unique_kwnames(py, &kwnames)?;
    }
    let pydantic_val = entry
        .get_or_init_pydantic_validate_python(py, schema_type)?
        .map(|v| v.bind(py));
    // SAFETY: `py` witnesses the attached GIL, `row.as_ptr()` is a valid borrowed `PyObject*` kept
    // alive by `row`, and `hydrate_single_item` returns a freshly owned `PyObject*` adopted by
    // `Bound::from_owned_ptr`.
    unsafe {
        let ptr =
            hydrate_single_item(py, schema_type, pydantic_val, row.as_ptr(), &kwnames, &plan)?;
        Ok(Bound::from_owned_ptr(py, ptr))
    }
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
    let kwnames = normalize_columns_tuple_with_entry(py, columns, schema_type, entry)?;
    let plan = build_column_permutation_plan(py, entry, schema_type, &kwnames);
    if columns.is_some() && matches!(plan, ColumnPermutationPlan::Keywords) {
        validate_unique_kwnames(py, &kwnames)?;
    }
    let pydantic_val = entry
        .get_or_init_pydantic_validate_python(py, schema_type)?
        .map(|v| v.bind(py));

    // SAFETY: `py` witnesses the attached GIL; `rows_ptr` is a live `PyList*` or `PyTuple*`,
    // `PyList` items are snapshotted via `Py_NewRef` inside a critical section before vectorcall,
    // `PyTuple` items are immutable borrowed references, `PyList_SET_ITEM` steals each freshly
    // owned hydrated pointer at `i < len` (decref'ing `out_list` on error), and
    // `Bound::from_owned_ptr` adopts the populated `PyList*`.
    unsafe {
        let rows_ptr = rows.as_ptr();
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
                match hydrate_single_item(py, schema_type, pydantic_val, item_ptr, &kwnames, &plan)
                {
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
                match hydrate_single_item(py, schema_type, pydantic_val, item_ptr, &kwnames, &plan)
                {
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
    for item_res in rows.try_iter()? {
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
            )?
        };
        // SAFETY: `hydrate_single_item` returned a non-null freshly owned `PyObject*` under `py`.
        let hydrated = unsafe { Bound::from_owned_ptr(py, hydrated_ptr) };
        out.append(hydrated)?;
    }
    Ok(out)
}

/// Project an ORM instance (or `list`/`tuple` of ORM instances) into `schema_type` via `PyObject_GetAttr` + `PyObject_Vectorcall`.
#[pyfunction]
#[pyo3(signature = (schema_type, orm_obj, fields=None))]
pub fn orm_to_struct_vectorcall<'py>(
    py: Python<'py>,
    schema_type: &Bound<'py, PyAny>,
    orm_obj: &Bound<'py, PyAny>,
    fields: Option<&Bound<'py, PyTuple>>,
) -> PyResult<Bound<'py, PyAny>> {
    let kwnames = resolve_struct_fields(py, schema_type, fields)?;
    // SAFETY: `py` witnesses the attached GIL; `PyList` items are snapshotted via `Py_NewRef`
    // inside a critical section, `PyTuple` elements stay borrowed from `orm_obj`,
    // `PyList_SET_ITEM` steals each freshly owned hydrated pointer into `out_list` (decref'd on
    // error), and `Bound::from_owned_ptr` adopts the non-null owned result.
    unsafe {
        let obj_ptr = orm_obj.as_ptr();
        if ffi::PyList_Check(obj_ptr) != 0 {
            let snapshot = PyListSnapshot {
                items: snapshot_pylist_items(py, obj_ptr),
            };
            let len = snapshot.items.len();
            let out_list = ffi::PyList_New(len as ffi::Py_ssize_t);
            if out_list.is_null() {
                return Err(PyErr::fetch(py));
            }
            for (i, &elem_ptr) in snapshot.items.iter().enumerate() {
                match hydrate_orm_ptr(py, schema_type, elem_ptr, &kwnames) {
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
            for i in 0..len {
                let elem_ptr = ffi::PyTuple_GET_ITEM(obj_ptr, i);
                match hydrate_orm_ptr(py, schema_type, elem_ptr, &kwnames) {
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

        let res_ptr = hydrate_orm_ptr(py, schema_type, obj_ptr, &kwnames)?;
        Ok(Bound::from_owned_ptr(py, res_ptr))
    }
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
            assert!(b1.get().entry.is_msgspec_struct);
            assert!(!b1.get().entry.kw_only);

            let b1_again = lookup_or_create_dispatch_box(py, &normal).unwrap();
            assert_eq!(b1.as_ptr(), b1_again.as_ptr());

            let kw = m.getattr("KwOnlyStruct").unwrap();
            let b_kw = lookup_or_create_dispatch_box(py, &kw).unwrap();
            assert_eq!(b_kw.get().entry.kind, DispatchKind::Msgspec);
            assert!(b_kw.get().entry.is_msgspec_struct);
            assert!(b_kw.get().entry.kw_only);

            let partial = m.getattr("PartialKwStruct").unwrap();
            let b_partial = lookup_or_create_dispatch_box(py, &partial).unwrap();
            assert_eq!(b_partial.get().entry.kind, DispatchKind::Msgspec);
            assert!(b_partial.get().entry.is_msgspec_struct);
            assert!(b_partial.get().entry.kw_only);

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
            assert!(!b_dc.get().entry.is_msgspec_struct);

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
                let err = orm_to_struct_vectorcall(py, &row_cls, orm_list.as_any(), None)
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
            assert_eq!(
                build_column_permutation_plan(py, &dc_box.get().entry, &dc_cls, &cols_id),
                ColumnPermutationPlan::Keywords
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
            let res_bytes =
                decode_pydantic_from_buffer(py, py_bytes.as_ptr(), &id_model, raw).unwrap();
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
            let res_ba = decode_pydantic_from_buffer(py, py_ba.as_ptr(), &id_model, raw).unwrap();
            assert_eq!(res_ba.get_item("k").unwrap().extract::<i64>().unwrap(), 1);
            assert_eq!(seen_objs.get_item(1).unwrap().as_ptr(), py_ba.as_ptr());

            let buf_model = m.getattr("BufferCapableModel").unwrap();
            let err_bad = decode_pydantic_from_buffer(py, ptr::null_mut(), &buf_model, b"{bad")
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
            let ok_buf =
                decode_pydantic_from_buffer(py, ptr::null_mut(), &buf_model, br#"{"ok": true}"#)
                    .unwrap();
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
            let ok_te1 =
                decode_pydantic_from_buffer(py, ptr::null_mut(), &te_model, br#"{"v": 1}"#)
                    .unwrap();
            assert_eq!(ok_te1.get_item("v").unwrap().extract::<i64>().unwrap(), 1);
            let te_box = lookup_or_create_dispatch_box(py, &te_model).unwrap();
            assert!(
                !te_box
                    .get()
                    .entry
                    .pydantic_accepts_memoryview
                    .load(Ordering::Relaxed)
            );
            let ok_te2 =
                decode_pydantic_from_buffer(py, ptr::null_mut(), &te_model, br#"{"v": 2}"#)
                    .unwrap();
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
            let u1 = decode_pydantic_from_buffer(
                py,
                ptr::null_mut(),
                &real_model,
                br#"{"id": 1, "name": "Ada"}"#,
            )
            .unwrap();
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

            let u2 = decode_pydantic_from_buffer(
                py,
                ptr::null_mut(),
                &real_model,
                br#"{"id": 2, "name": "Grace"}"#,
            )
            .unwrap();
            assert_eq!(u2.getattr("id").unwrap().extract::<i64>().unwrap(), 2);

            let u_grpc = decode_grpc_payload_slice(
                py,
                br#"{"id": 3, "name": "Alan"}"#,
                Some(&real_model),
                "json",
            )
            .unwrap();
            assert_eq!(u_grpc.getattr("id").unwrap().extract::<i64>().unwrap(), 3);

            let schema_err = decode_pydantic_from_buffer(
                py,
                ptr::null_mut(),
                &real_model,
                br#"{"id": "not-an-int", "name": "Bad"}"#,
            )
            .expect_err("invalid pydantic schema must raise ValidationError");
            assert!(schema_err.value(py).is_instance(&val_err_cls).unwrap());
        });
    }

    #[test]
    fn test_decode_with_from_slice_and_buffer() {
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

            let item =
                decode_with_from_slice(py, br#"{"id": 42, "label": "ok"}"#, &decoder).unwrap();
            assert_eq!(item.getattr("id").unwrap().extract::<i64>().unwrap(), 42);
            assert_eq!(
                item.getattr("label").unwrap().extract::<String>().unwrap(),
                "ok"
            );

            let bad_err = decode_with_from_slice(py, b"{malformed", &decoder)
                .expect_err("malformed JSON must raise msgspec.DecodeError");
            assert!(bad_err.value(py).is_instance(&decode_err_cls).unwrap());

            let empty_err = decode_with_from_slice(py, b"", &decoder)
                .expect_err("empty JSON buffer must raise msgspec.DecodeError");
            assert!(empty_err.value(py).is_instance(&decode_err_cls).unwrap());

            let ba = pyo3::types::PyByteArray::new(py, br#"{"id": 99, "label": "buf"}"#);
            let item_buf = decode_with_from_buffer(py, ba.as_ptr(), &decoder).unwrap();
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
}
