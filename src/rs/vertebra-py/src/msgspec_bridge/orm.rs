use std::collections::VecDeque;
use std::ptr;
use std::sync::{Arc, OnceLock, RwLock};

use pyo3::exceptions::PyTypeError;
use pyo3::ffi;
use pyo3::intern;
use pyo3::prelude::*;
use pyo3::sync::PyOnceLock;
use pyo3::types::{PyString, PyTuple, PyType, PyWeakrefMethods, PyWeakrefReference};
use rustc_hash::FxHashMap;
use vertebra_db::py_cursor::{call_vectorcall_noargs, check_vectorcall_ptr};

use super::dispatch::{
    ColumnPermutationPlan, TypeDispatchEntry, build_column_permutation_plan,
    get_sqlalchemy_base_row_type, hash_kwnames_tuple, lookup_dispatch_entry,
    normalize_columns_tuple_with_entry, resolve_loaded_type, validate_unique_kwnames,
};
use super::vectorcall::{OwnedPtrs, OwnedPyPtr, dict_get_item_ref, map_batch_to_pylist};

static COLLECTIONS_ABC_MAPPING: PyOnceLock<Option<Py<PyType>>> = PyOnceLock::new();
static SA_INSTRUMENTED_ATTR: PyOnceLock<Py<PyType>> = PyOnceLock::new();
static SA_COLUMN_PROPERTY: PyOnceLock<Py<PyType>> = PyOnceLock::new();
static SA_RELATIONSHIP_PROPERTY: PyOnceLock<Py<PyType>> = PyOnceLock::new();
static DJANGO_DEFERRED_ATTR: PyOnceLock<Py<PyType>> = PyOnceLock::new();
static DJANGO_FWD_MANY_TO_ONE: PyOnceLock<Py<PyType>> = PyOnceLock::new();
static DJANGO_REV_ONE_TO_ONE: PyOnceLock<Py<PyType>> = PyOnceLock::new();
static DJANGO_REV_MANY_TO_ONE: PyOnceLock<Py<PyType>> = PyOnceLock::new();
static DJANGO_MANY_TO_MANY: PyOnceLock<Py<PyType>> = PyOnceLock::new();

const ORM_PLAN_SHARDS: usize = 16;
const ORM_PLAN_SHARD_CAP: usize = 64;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum FieldExtractKind {
    DictFirstScalar,
    DictFirstPlain,
    GetAttr,
    GetAttrDjangoRelation,
}

pub(super) struct OrmExtractionPlan {
    orm_cls_ref: Option<Py<PyWeakrefReference>>,
    schema_cls_ref: Option<Py<PyWeakrefReference>>,
    orm_cls_ptr: usize,
    schema_cls_ptr: usize,
    field_names: Vec<String>,
    pub(super) strategies: Vec<FieldExtractKind>,
    pub(super) needs_dict: bool,
    pub(super) is_sqlalchemy_orm: bool,
    pub(super) is_django_orm: bool,
    pub(super) col_plan: ColumnPermutationPlan,
}

struct OrmPlanShard {
    map: FxHashMap<(usize, usize, u64), Arc<OrmExtractionPlan>>,
    order: VecDeque<(usize, usize, u64)>,
}

static ORM_PLAN_CACHE: OnceLock<[RwLock<OrmPlanShard>; ORM_PLAN_SHARDS]> = OnceLock::new();

#[inline]
fn orm_plan_shards() -> &'static [RwLock<OrmPlanShard>; ORM_PLAN_SHARDS] {
    ORM_PLAN_CACHE.get_or_init(|| {
        std::array::from_fn(|_| {
            RwLock::new(OrmPlanShard {
                map: FxHashMap::default(),
                order: VecDeque::with_capacity(ORM_PLAN_SHARD_CAP),
            })
        })
    })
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
    pub(super) fn matches(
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

pub(super) fn lookup_or_compile_orm_plan<'py>(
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
        // SAFETY: `schema_type` is a valid callable `PyObject*` under `py`.
        return check_vectorcall_ptr(py, unsafe { call_vectorcall_noargs(schema_type.as_ptr()) });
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

    // SAFETY: `schema_type` is callable, `owned_ptrs` holds live owned `PyObject*` values for
    // `0..n`, and `kwnames_ptr` matches `plan.col_plan`.
    let res =
        unsafe { owned_ptrs.invoke_with_plan(schema_type.as_ptr(), kwnames_ptr, &plan.col_plan) };
    check_vectorcall_ptr(py, res)
}

pub(super) fn is_batch_iterable(py: Python<'_>, orm_obj: &Bound<'_, PyAny>) -> PyResult<bool> {
    let ptr = orm_obj.as_ptr();
    // Exact-type fast paths avoid ABC checks and `hasattr` probes for built-in types.
    // SAFETY: `ptr` is a live `PyObject*` bound to `py`.
    unsafe {
        if ptr == ffi::Py_None()
            || ffi::PyUnicode_CheckExact(ptr) != 0
            || ffi::PyBytes_CheckExact(ptr) != 0
            || ffi::PyByteArray_CheckExact(ptr) != 0
            || ffi::PyDict_CheckExact(ptr) != 0
            || ffi::PyLong_CheckExact(ptr) != 0
            || ffi::PyFloat_CheckExact(ptr) != 0
            || ffi::PyBool_Check(ptr) != 0
            || ffi::PyMemoryView_Check(ptr) != 0
        {
            return Ok(false);
        }
        if ffi::PyList_CheckExact(ptr) != 0
            || ffi::PyTuple_CheckExact(ptr) != 0
            || ffi::PySet_CheckExact(ptr) != 0
            || ffi::PyFrozenSet_CheckExact(ptr) != 0
        {
            return Ok(true);
        }
        if ffi::PyUnicode_Check(ptr) != 0
            || ffi::PyBytes_Check(ptr) != 0
            || ffi::PyByteArray_Check(ptr) != 0
            || ffi::PyDict_Check(ptr) != 0
        {
            return Ok(false);
        }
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
    let entry = lookup_dispatch_entry(py, schema_type)?;
    let explicit_fields = fields.is_some_and(|f| !f.is_none());
    let kwnames = normalize_columns_tuple_with_entry(py, fields, schema_type, &entry)?;
    if explicit_fields {
        validate_unique_kwnames(&kwnames)?;
    }
    let fields_hash = hash_kwnames_tuple(py, &kwnames)?;
    let obj_ptr = orm_obj.as_ptr();

    // SAFETY: `obj_ptr` is a live `PyObject*` under `py`.
    let is_seq_batch =
        unsafe { ffi::PyList_Check(obj_ptr) != 0 || ffi::PyTuple_Check(obj_ptr) != 0 };
    if is_seq_batch || is_batch_iterable(py, orm_obj)? {
        let mut last_plan: Option<(usize, Arc<OrmExtractionPlan>)> = None;
        // SAFETY: `py` witnesses the attached GIL and `orm_obj` is a live batch iterable.
        let out = unsafe {
            map_batch_to_pylist(py, orm_obj, |elem_ptr, verify_weakrefs| {
                let plan = resolve_batch_item_plan(
                    py,
                    elem_ptr,
                    schema_type,
                    &entry,
                    &kwnames,
                    fields_hash,
                    &mut last_plan,
                    verify_weakrefs,
                )?;
                hydrate_orm_with_plan(py, schema_type, elem_ptr, &kwnames, &plan, no_lazy_load)
            })?
        };
        return Ok(out.into_any());
    }

    // SAFETY: `obj_ptr` is a live `PyObject*` under `py`, so `Py_TYPE(obj_ptr)` is valid.
    let orm_cls = unsafe {
        Bound::from_borrowed_ptr(py, ffi::Py_TYPE(obj_ptr) as *mut ffi::PyObject)
            .cast_into_unchecked::<PyType>()
    };
    let plan =
        lookup_or_compile_orm_plan(py, &orm_cls, schema_type, &entry, &kwnames, fields_hash)?;
    // SAFETY: `obj_ptr` is alive in `orm_obj` and `kwnames` contains validated `PyString`s.
    let res_ptr =
        unsafe { hydrate_orm_with_plan(py, schema_type, obj_ptr, &kwnames, &plan, no_lazy_load)? };
    // SAFETY: `res_ptr` is a freshly owned `PyObject*` under `py`.
    Ok(unsafe { Bound::from_owned_ptr(py, res_ptr) })
}
