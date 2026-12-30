use std::ffi::CString;
use std::ptr;
use std::sync::atomic::Ordering;
use std::sync::{Arc, Barrier, Mutex};

use pyo3::exceptions::{PyRuntimeError, PyTypeError, PyValueError};
use pyo3::ffi;
use pyo3::prelude::*;
use pyo3::types::{PyCFunction, PyDict, PyList, PyMemoryView, PyModule, PyString, PyTuple, PyType};
use vertebra_db::py_cursor::{SMALL_PY_ARGS_CAP, SmallPyArgs, check_vectorcall_ptr};

use super::buffer_decode::{
    decode_grpc_payload, decode_grpc_unary_from_buffer, decode_msgspec_from_buffer,
    decode_pydantic_from_buffer, decode_with_from_buffer, pack_grpc_lpm_frame,
};
use super::dispatch::{
    ColumnPermutationPlan, DispatchKind, UNWEAKREFABLE_LRU_CAP, build_column_permutation_plan,
    hash_kwnames_tuple, lookup_dispatch_entry, lookup_or_create_dispatch_box,
    unweakrefable_total_len,
};
use super::hydrate::{hydrate_one_vectorcall, hydrate_rows_vectorcall};
use super::orm::{FieldExtractKind, lookup_or_compile_orm_plan, orm_to_struct_vectorcall};
use super::vectorcall::OwnedPtrs;

fn decode_msgspec_from_slice<'py>(
    py: Python<'py>,
    slice: &[u8],
    target_type: Option<&Bound<'py, PyAny>>,
    format: &str,
) -> PyResult<Bound<'py, PyAny>> {
    decode_msgspec_from_buffer(
        pyo3::types::PyBytes::new(py, slice).as_any(),
        target_type,
        format,
    )
}

fn decode_grpc_payload_slice<'py>(
    py: Python<'py>,
    payload: &[u8],
    target_type: Option<&Bound<'py, PyAny>>,
    format: &str,
) -> PyResult<Bound<'py, PyAny>> {
    let body = PyMemoryView::from(pyo3::types::PyBytes::new(py, payload).as_any())?;
    decode_grpc_payload(&body, 0, payload, target_type, format)
}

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
        assert_eq!(b1.get().entry().unwrap().kind, DispatchKind::Msgspec);
        assert!(b1.get().entry().unwrap().positional_safe);

        let b1_again = lookup_or_create_dispatch_box(py, &normal).unwrap();
        assert_eq!(b1.as_ptr(), b1_again.as_ptr());

        let kw = m.getattr("KwOnlyStruct").unwrap();
        let b_kw = lookup_or_create_dispatch_box(py, &kw).unwrap();
        assert_eq!(b_kw.get().entry().unwrap().kind, DispatchKind::Msgspec);
        assert!(!b_kw.get().entry().unwrap().positional_safe);

        let partial = m.getattr("PartialKwStruct").unwrap();
        let b_partial = lookup_or_create_dispatch_box(py, &partial).unwrap();
        assert_eq!(b_partial.get().entry().unwrap().kind, DispatchKind::Msgspec);
        assert!(!b_partial.get().entry().unwrap().positional_safe);

        let proto_fs = m.getattr("ProtoFromString").unwrap();
        let b_pfs = lookup_or_create_dispatch_box(py, &proto_fs).unwrap();
        assert_eq!(b_pfs.get().entry().unwrap().kind, DispatchKind::Protobuf);

        let proto_fb = m.getattr("ProtoFromBytes").unwrap();
        let b_pfb = lookup_or_create_dispatch_box(py, &proto_fb).unwrap();
        assert_eq!(b_pfb.get().entry().unwrap().kind, DispatchKind::Protobuf);

        let pyd = m.getattr("FakePydanticModel").unwrap();
        let b_pyd = lookup_or_create_dispatch_box(py, &pyd).unwrap();
        assert_eq!(b_pyd.get().entry().unwrap().kind, DispatchKind::Pydantic);
        assert!(
            b_pyd
                .get()
                .entry()
                .unwrap()
                .pydantic_validate_python
                .get(py)
                .is_some_and(Option::is_some)
        );

        let pyd2 = m.getattr("FakePydanticFallback").unwrap();
        let b_pyd2 = lookup_or_create_dispatch_box(py, &pyd2).unwrap();
        assert_eq!(b_pyd2.get().entry().unwrap().kind, DispatchKind::Pydantic);

        let dc = m.getattr("PlainDC").unwrap();
        let b_dc = lookup_or_create_dispatch_box(py, &dc).unwrap();
        assert_eq!(b_dc.get().entry().unwrap().kind, DispatchKind::Generic);
        assert!(b_dc.get().entry().unwrap().positional_safe);

        let builtins = py.import("builtins").unwrap();
        let int_ty = builtins.getattr("int").unwrap();
        let b_int = lookup_or_create_dispatch_box(py, &int_ty).unwrap();
        assert_eq!(b_int.get().entry().unwrap().kind, DispatchKind::Generic);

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
                decode_msgspec_from_slice(py, json_bytes.as_bytes(), Some(&cls), "json").unwrap();
            assert_eq!(
                decoded.getattr("id").unwrap().extract::<usize>().unwrap(),
                i
            );

            let grpc_decoded =
                decode_grpc_payload_slice(py, json_bytes.as_bytes(), Some(&cls), "json").unwrap();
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
            .entry()
            .unwrap()
            .get_or_init_msgspec_decoder(py, &ga1, false)
            .unwrap()
            .as_ptr();
        let box2 = lookup_or_create_dispatch_box(py, &ga2).unwrap();
        let dec2 = box2
            .get()
            .entry()
            .unwrap()
            .get_or_init_msgspec_decoder(py, &ga2, false)
            .unwrap()
            .as_ptr();
        assert_eq!(box1.as_ptr(), box2.as_ptr());
        assert_eq!(dec1, dec2);

        let list_decoded =
            decode_msgspec_from_slice(py, br#"[{"v": 1}, {"v": 2}]"#, Some(&ga2), "json").unwrap();
        assert_eq!(list_decoded.len().unwrap(), 2);

        let u1 = m.call_method0("make_union_type").unwrap();
        let u2 = m.call_method0("make_union_type").unwrap();
        let ub1 = lookup_or_create_dispatch_box(py, &u1).unwrap();
        let ub2 = lookup_or_create_dispatch_box(py, &u2).unwrap();
        assert_eq!(ub1.as_ptr(), ub2.as_ptr());
        let union_int = decode_msgspec_from_slice(py, b"42", Some(&u2), "json").unwrap();
        assert_eq!(union_int.extract::<i64>().unwrap(), 42);
        let union_item = decode_msgspec_from_slice(py, br#"{"v": 7}"#, Some(&u2), "json").unwrap();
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
        let unhash_res = decode_msgspec_from_slice(py, b"123", Some(&unhashable), "json").unwrap();
        assert_eq!(unhash_res.extract::<i64>().unwrap(), 123);
        // SAFETY: `py` witnesses the attached thread state.
        assert!(unsafe { ffi::PyErr_Occurred().is_null() });

        let first_tag = ("lru_evict_cap_test", 0usize);
        let first_target = m.call_method1("make_annotated_int", (first_tag,)).unwrap();
        let first_box_ptr = lookup_or_create_dispatch_box(py, &first_target)
            .unwrap()
            .as_ptr() as usize;

        let mut last_box_ptr = 0usize;
        for i in 1..=640usize {
            let t = m
                .call_method1("make_annotated_int", (("lru_evict_cap_test", i),))
                .unwrap();
            let b = lookup_or_create_dispatch_box(py, &t).unwrap();
            if i == 640 {
                last_box_ptr = b.as_ptr() as usize;
            }
        }

        let lru_len = unweakrefable_total_len();
        assert!(
            lru_len <= UNWEAKREFABLE_LRU_CAP,
            "LRU exceeded cap: {lru_len} > {UNWEAKREFABLE_LRU_CAP}"
        );

        let last_again = m
            .call_method1("make_annotated_int", (("lru_evict_cap_test", 640usize),))
            .unwrap();
        let last_box_again = lookup_or_create_dispatch_box(py, &last_again).unwrap();
        assert_eq!(last_box_again.as_ptr() as usize, last_box_ptr);

        let first_again = m.call_method1("make_annotated_int", (first_tag,)).unwrap();
        let first_box_again = lookup_or_create_dispatch_box(py, &first_again).unwrap();
        assert_ne!(
            first_box_again.as_ptr() as usize,
            first_box_ptr,
            "oldest LRU entry should have been evicted after 640 inserts"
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
                let decoded = decode_msgspec_from_slice(inner_py, &payload, Some(&target), "json")?;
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

        for i in 0..640usize {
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
        let _ = decode_grpc_payload_slice(py, &msgpack_payload, Some(&tracked), "msgpack").unwrap();

        meta.getattr("probes")
            .unwrap()
            .call_method0("clear")
            .unwrap();

        for _ in 0..10 {
            let obj = decode_grpc_payload_slice(py, json_payload, Some(&tracked), "json").unwrap();
            assert_eq!(obj.getattr("id").unwrap().extract::<i64>().unwrap(), 1);
            let mp_obj =
                decode_grpc_payload_slice(py, &msgpack_payload, Some(&tracked), "msgpack").unwrap();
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
        let proto_res = decode_grpc_payload_slice(py, b"abc", Some(&proto_cls), "proto").unwrap();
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
                    let dec = decode_msgspec_from_slice(py, payload.as_bytes(), Some(cls), "json")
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

                    let u_dec =
                        decode_msgspec_from_slice(py, payload.as_bytes(), Some(union_ty), "json")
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
            let err = orm_to_struct_vectorcall(py, &schema, &record, Some(fields.as_any()), false)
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
        let small_entry = small_box.get().entry().unwrap();

        let cols_id = PyTuple::new(py, ["a", "b", "c"]).unwrap();
        assert_eq!(
            build_column_permutation_plan(py, &small_entry, &small_cls, &cols_id),
            ColumnPermutationPlan::Identity(3)
        );

        let cols_perm = PyTuple::new(py, ["c", "a", "b"]).unwrap();
        assert_eq!(
            build_column_permutation_plan(py, &small_entry, &small_cls, &cols_perm),
            ColumnPermutationPlan::Permuted(Arc::from([1, 2, 0].as_slice()))
        );

        let dyn_c = PyString::new(py, "c");
        let dyn_a = PyString::new(py, "a");
        let dyn_b = PyString::new(py, "b");
        let cols_dyn = PyTuple::new(py, [dyn_c, dyn_a, dyn_b]).unwrap();
        assert_eq!(
            build_column_permutation_plan(py, &small_entry, &small_cls, &cols_dyn),
            ColumnPermutationPlan::Permuted(Arc::from([1, 2, 0].as_slice()))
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
            hydrate_one_vectorcall(py, &small_cls, &tuple_perm, Some(cols_perm.as_any())).unwrap();
        let h_lid =
            hydrate_one_vectorcall(py, &small_cls, &list_id, Some(cols_id.as_any())).unwrap();
        let h_lperm =
            hydrate_one_vectorcall(py, &small_cls, &list_perm, Some(cols_perm.as_any())).unwrap();
        assert!(h_tid.eq(&h_tperm).unwrap());
        assert!(h_tid.eq(&h_lid).unwrap());
        assert!(h_tid.eq(&h_lperm).unwrap());

        let rows_perm = PyList::new(py, [&tuple_perm, &list_perm]).unwrap();
        let batch_perm =
            hydrate_rows_vectorcall(py, &small_cls, rows_perm.as_any(), Some(cols_perm.as_any()))
                .unwrap();
        assert_eq!(batch_perm.len(), 2);
        assert!(batch_perm.get_item(0).unwrap().eq(&h_tid).unwrap());
        assert!(batch_perm.get_item(1).unwrap().eq(&h_tid).unwrap());

        let def_cls = m.getattr("DefaultStruct").unwrap();
        let def_box = lookup_or_create_dispatch_box(py, &def_cls).unwrap();
        let def_entry = def_box.get().entry().unwrap();

        let cols_trailing = PyTuple::new(py, ["b", "a"]).unwrap();
        assert_eq!(
            build_column_permutation_plan(py, &def_entry, &def_cls, &cols_trailing),
            ColumnPermutationPlan::Permuted(Arc::from([1, 0].as_slice()))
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
            build_column_permutation_plan(py, &def_entry, &def_cls, &cols_middle),
            ColumnPermutationPlan::Keywords
        );
        let row_middle = (30i64, 10i64).into_pyobject(py).unwrap().into_any();
        let h_middle =
            hydrate_one_vectorcall(py, &def_cls, &row_middle, Some(cols_middle.as_any())).unwrap();
        assert_eq!(h_middle.getattr("a").unwrap().extract::<i64>().unwrap(), 10);
        assert_eq!(h_middle.getattr("b").unwrap().extract::<i64>().unwrap(), 0);
        assert_eq!(h_middle.getattr("c").unwrap().extract::<i64>().unwrap(), 30);

        let kw_cls = m.getattr("KwOnlyPermStruct").unwrap();
        let kw_box = lookup_or_create_dispatch_box(py, &kw_cls).unwrap();
        let cols_ab = PyTuple::new(py, ["a", "b"]).unwrap();
        assert_eq!(
            build_column_permutation_plan(
                py,
                kw_box.get().entry().unwrap().as_ref(),
                &kw_cls,
                &cols_ab
            ),
            ColumnPermutationPlan::Keywords
        );
        let row_kw = (7i64, 9i64).into_pyobject(py).unwrap().into_any();
        let h_kw = hydrate_one_vectorcall(py, &kw_cls, &row_kw, Some(cols_ab.as_any())).unwrap();
        assert_eq!(h_kw.getattr("a").unwrap().extract::<i64>().unwrap(), 7);
        assert_eq!(h_kw.getattr("b").unwrap().extract::<i64>().unwrap(), 9);

        let strict_cls = m.getattr("StrictStruct").unwrap();
        let strict_box = lookup_or_create_dispatch_box(py, &strict_cls).unwrap();
        let cols_dup = PyTuple::new(py, ["a", "a"]).unwrap();
        assert_eq!(
            build_column_permutation_plan(
                py,
                strict_box.get().entry().unwrap().as_ref(),
                &strict_cls,
                &cols_dup
            ),
            ColumnPermutationPlan::Keywords
        );
        let err_dup = hydrate_one_vectorcall(py, &strict_cls, &row_kw, Some(cols_dup.as_any()))
            .expect_err("duplicate columns must raise TypeError");
        assert!(err_dup.is_instance_of::<PyTypeError>(py));

        let cols_unknown = PyTuple::new(py, ["a", "unknown_col"]).unwrap();
        assert_eq!(
            build_column_permutation_plan(
                py,
                strict_box.get().entry().unwrap().as_ref(),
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
        assert!(dc_box.get().entry().unwrap().positional_safe);
        assert_eq!(
            build_column_permutation_plan(
                py,
                dc_box.get().entry().unwrap().as_ref(),
                &dc_cls,
                &cols_id
            ),
            ColumnPermutationPlan::Identity(3)
        );
        assert_eq!(
            build_column_permutation_plan(
                py,
                dc_box.get().entry().unwrap().as_ref(),
                &dc_cls,
                &cols_perm
            ),
            ColumnPermutationPlan::Permuted(Arc::from([1, 2, 0].as_slice()))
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
        let wide_entry = wide_box.get().entry().unwrap();
        let wide_names: Vec<String> = (0..36).map(|i| format!("f{i}")).collect();
        let wide_rev_names: Vec<String> = (0..36).rev().map(|i| format!("f{i}")).collect();
        let wide_cols_id = PyTuple::new(py, &wide_names).unwrap();
        let wide_cols_rev = PyTuple::new(py, &wide_rev_names).unwrap();
        assert_eq!(
            build_column_permutation_plan(py, &wide_entry, &wide_cls, &wide_cols_id),
            ColumnPermutationPlan::Identity(36)
        );
        assert_eq!(
            build_column_permutation_plan(py, &wide_entry, &wide_cls, &wide_cols_rev),
            ColumnPermutationPlan::Permuted((0..36).rev().collect::<Vec<_>>().into())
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
        let py_bytes = pyo3::types::PyBytes::new(py, raw);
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
        fn decode_view<'py>(model: &Bound<'py, PyAny>, raw: &[u8]) -> PyResult<Bound<'py, PyAny>> {
            let py = model.py();
            let owner = PyMemoryView::from(pyo3::types::PyBytes::new(py, raw).as_any())?;
            decode_pydantic_from_buffer(owner.as_any(), model, raw)
        }
        let err_bad =
            decode_view(&buf_model, b"{bad").expect_err("malformed JSON must propagate ValueError");
        assert!(err_bad.is_instance_of::<PyValueError>(py));
        let buf_box = lookup_or_create_dispatch_box(py, &buf_model).unwrap();
        assert!(
            buf_box
                .get()
                .entry()
                .unwrap()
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
                .entry()
                .unwrap()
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
                .entry()
                .unwrap()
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

        let decode = |raw: &[u8]| {
            decode_with_from_buffer(pyo3::types::PyBytes::new(py, raw).as_any(), &decoder)
        };
        let item = decode(br#"{"id": 42, "label": "ok"}"#).unwrap();
        assert_eq!(item.getattr("id").unwrap().extract::<i64>().unwrap(), 42);
        assert_eq!(
            item.getattr("label").unwrap().extract::<String>().unwrap(),
            "ok"
        );

        let bad_err =
            decode(b"{malformed").expect_err("malformed JSON must raise msgspec.DecodeError");
        assert!(bad_err.value(py).is_instance(&decode_err_cls).unwrap());

        let empty_err = decode(b"").expect_err("empty JSON buffer must raise msgspec.DecodeError");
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
            let entry = b.get().entry().unwrap();
            assert!(entry.positional_safe, "{cls_name} must be positional_safe");
            assert_eq!(
                build_column_permutation_plan(py, &entry, &cls, &cols_abc),
                ColumnPermutationPlan::Identity(3)
            );
            assert_eq!(
                build_column_permutation_plan(py, &entry, &cls, &cols_cab),
                ColumnPermutationPlan::Permuted(Arc::from([1, 2, 0].as_slice()))
            );
            assert_eq!(
                build_column_permutation_plan(py, &entry, &cls, &cols_ba),
                ColumnPermutationPlan::Permuted(Arc::from([1, 0].as_slice()))
            );
            let row = (42i64, 10i64, "ok").into_pyobject(py).unwrap().into_any();
            let hydrated = hydrate_one_vectorcall(py, &cls, &row, Some(cols_cab.as_any())).unwrap();
            assert_eq!(hydrated.getattr("a").unwrap().extract::<i64>().unwrap(), 10);
            assert_eq!(
                hydrated.getattr("b").unwrap().extract::<String>().unwrap(),
                "ok"
            );
            assert_eq!(hydrated.getattr("c").unwrap().extract::<i64>().unwrap(), 42);

            let row_trailing = ("hi", 7i64).into_pyobject(py).unwrap().into_any();
            let hydrated_tr =
                hydrate_one_vectorcall(py, &cls, &row_trailing, Some(cols_ba.as_any())).unwrap();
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
        assert!(attrs_s_box.get().entry().unwrap().positional_safe);
        assert_eq!(
            build_column_permutation_plan(
                py,
                attrs_s_box.get().entry().unwrap().as_ref(),
                &attrs_s,
                &cols_ab
            ),
            ColumnPermutationPlan::Identity(2)
        );
        assert_eq!(
            build_column_permutation_plan(
                py,
                attrs_s_box.get().entry().unwrap().as_ref(),
                &attrs_s,
                &cols_ba
            ),
            ColumnPermutationPlan::Permuted(Arc::from([1, 0].as_slice()))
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
                !b.get().entry().unwrap().positional_safe,
                "{unsafe_name} must not be positional_safe"
            );
            assert_eq!(
                build_column_permutation_plan(
                    py,
                    b.get().entry().unwrap().as_ref(),
                    &cls,
                    &cols_ab
                ),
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
        let list_mv = PyMemoryView::from(pyo3::types::PyBytes::new(py, list_raw).as_any()).unwrap();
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
            pyo3::types::PyBytes::new(py, dict_raw).as_any(),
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
            pyo3::types::PyBytes::new(py, union_raw).as_any(),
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
        let pdc_res = decode_pydantic_from_buffer(
            pyo3::types::PyBytes::new(py, pdc_raw).as_any(),
            &pdc_ty,
            pdc_raw,
        )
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
            pyo3::types::PyBytes::new(py, custom_raw).as_any(),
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
        assert!(model_a_box.get().entry().unwrap().has_pydantic_core_schema);
        let pdc_box = lookup_or_create_dispatch_box(py, &pdc_ty).unwrap();
        assert!(pdc_box.get().entry().unwrap().has_pydantic_core_schema);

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
            hydrate_one_vectorcall(py, &proj_struct, &extra_dict, Some(cols_cba.as_any())).unwrap();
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
            hydrate_one_vectorcall(py, &proj_dc, &partial_dict, Some(cols_abc.as_any())).unwrap();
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
            hydrate_one_vectorcall(py, &wide_struct, &wide_dict, Some(wide_cols.as_any())).unwrap();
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

        let err = hydrate_one_vectorcall(py, &wide_exploding, &wide_dict, Some(wide_cols.as_any()))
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
        let schema_entry = schema_box.get().entry().unwrap();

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
            &schema_entry,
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
            &schema_entry,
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
            &schema_entry,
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
            lookup_or_compile_orm_plan(py, &sa_cls, &schema, &schema_entry, &sa_fields, sa_hash)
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
            lookup_or_compile_orm_plan(py, &dj_cls, &schema, &schema_entry, &dj_fields, dj_hash)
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
            dyn_box_a.get().entry().unwrap().as_ref(),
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
            dyn_box_b.get().entry().unwrap().as_ref(),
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
                target_box.get().entry().unwrap().as_ref(),
                &perm_fields,
                perm_hash,
            )
            .unwrap();
            if target_name == "PydanticTarget" {
                assert_eq!(plan.col_plan, ColumnPermutationPlan::Keywords);
            } else {
                assert_eq!(
                    plan.col_plan,
                    ColumnPermutationPlan::Permuted(Arc::from([1, 0].as_slice()))
                );
            }

            let hydrated_perm =
                orm_to_struct_vectorcall(py, &target, &orm_1, Some(perm_fields.as_any()), false)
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
            orm_to_struct_vectorcall(py, &struct_target, &pydantic_instance, None, false).unwrap();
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
        let from_set = orm_to_struct_vectorcall(py, &struct_target, set_obj.as_any(), None, false)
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

#[test]
fn test_build_column_permutation_plan_identity_utf8_and_partial_prefix() {
    Python::initialize();
    Python::attach(|py| {
        let code = CString::new(concat!(
            "import msgspec\n",
            "class Quad(msgspec.Struct):\n",
            "    alpha: int\n",
            "    beta: int\n",
            "    gamma: int\n",
            "    delta: int\n",
            "Wide = msgspec.defstruct('Wide', [(f'col_{i}', int) for i in range(36)])\n",
        ))
        .unwrap();
        let module = PyModule::from_code(py, &code, c"perm_fast.py", c"perm_fast").unwrap();
        let quad_cls = module.getattr("Quad").unwrap();
        let quad_box = lookup_or_create_dispatch_box(py, &quad_cls).unwrap();
        let quad_entry = quad_box.get().entry().unwrap();

        // Dynamic non-interned strings matching in identity order exercise the UTF-8 fallback.
        let dyn_id = py
            .eval(
                c"tuple(''.join(list(name)) for name in ('alpha', 'beta', 'gamma', 'delta'))",
                None,
                None,
            )
            .unwrap()
            .cast_into::<PyTuple>()
            .unwrap();
        assert_eq!(
            build_column_permutation_plan(py, &quad_entry, &quad_cls, &dyn_id),
            ColumnPermutationPlan::Identity(4)
        );

        // Matching prefix 0..2 followed by mismatch at index 2.
        let partial_perm = PyTuple::new(py, ["alpha", "beta", "delta", "gamma"]).unwrap();
        assert_eq!(
            build_column_permutation_plan(py, &quad_entry, &quad_cls, &partial_perm),
            ColumnPermutationPlan::Permuted(Arc::from([0, 1, 3, 2].as_slice()))
        );

        // Duplicate after a matching prefix falls back to Keywords.
        let dup_after_prefix = PyTuple::new(py, ["alpha", "beta", "alpha"]).unwrap();
        assert_eq!(
            build_column_permutation_plan(py, &quad_entry, &quad_cls, &dup_after_prefix),
            ColumnPermutationPlan::Keywords
        );

        // Wide (> 32) dynamic identity and partial-prefix permutation.
        let wide_cls = module.getattr("Wide").unwrap();
        let wide_box = lookup_or_create_dispatch_box(py, &wide_cls).unwrap();
        let wide_entry = wide_box.get().entry().unwrap();
        let wide_dyn_id = py
            .eval(c"tuple(f'col_{i}' + '' for i in range(36))", None, None)
            .unwrap()
            .cast_into::<PyTuple>()
            .unwrap();
        assert_eq!(
            build_column_permutation_plan(py, &wide_entry, &wide_cls, &wide_dyn_id),
            ColumnPermutationPlan::Identity(36)
        );
        let mut wide_swap_names: Vec<String> = (0..36).map(|i| format!("col_{i}")).collect();
        wide_swap_names.swap(34, 35);
        let wide_swap = PyTuple::new(py, wide_swap_names).unwrap();
        let mut expected_perm: Vec<usize> = (0..36).collect();
        expected_perm.swap(34, 35);
        assert_eq!(
            build_column_permutation_plan(py, &wide_entry, &wide_cls, &wide_swap),
            ColumnPermutationPlan::Permuted(Arc::from(expected_perm.as_slice()))
        );
    });
}

#[test]
fn test_small_py_args_stack_heap_and_owned_ptrs_decref() {
    Python::initialize();
    Python::attach(|py| {
        let code = CString::new(concat!(
            "def collect(*args, **kwargs):\n",
            "    return (args, kwargs)\n",
            "def fail(*args, **kwargs):\n",
            "    raise ValueError('boom')\n",
            "class Marker:\n",
            "    pass\n",
        ))
        .unwrap();
        let module =
            PyModule::from_code(py, &code, c"small_args_test.py", c"small_args_test").unwrap();
        let collect_fn = module.getattr("collect").unwrap();
        let fail_fn = module.getattr("fail").unwrap();
        let marker_cls = module.getattr("Marker").unwrap();

        for count in [3usize, SMALL_PY_ARGS_CAP, SMALL_PY_ARGS_CAP + 1, 40] {
            let objs: Vec<Bound<'_, PyAny>> =
                (0..count).map(|_| marker_cls.call0().unwrap()).collect();
            let kwnames = PyTuple::new(py, (0..count).map(|i| format!("k{i}"))).unwrap();

            // Verify SmallPyArgs selects Stack for <= 32 and Heap for > 32.
            let mut pos_args = SmallPyArgs::with_len(count);
            assert_eq!(
                matches!(pos_args, SmallPyArgs::Stack { .. }),
                count <= SMALL_PY_ARGS_CAP
            );
            for (i, obj) in objs.iter().enumerate() {
                pos_args.set(i, obj.as_ptr());
            }
            // SAFETY: `py` is attached, `collect_fn` and all `count` borrowed pointers in
            // `pos_args` remain live across `invoke`, and `check_vectorcall_ptr` returns a
            // non-null owned `PyObject*`.
            let pos_res = unsafe {
                Bound::from_owned_ptr(
                    py,
                    check_vectorcall_ptr(
                        py,
                        pos_args.invoke(collect_fn.as_ptr(), count, ptr::null_mut()),
                    )
                    .unwrap(),
                )
            };
            let got_pos = pos_res.get_item(0).unwrap().cast_into::<PyTuple>().unwrap();
            assert_eq!(got_pos.len(), count);
            assert!(got_pos.get_item(0).unwrap().is(&objs[0]));
            assert!(got_pos.get_item(count - 1).unwrap().is(&objs[count - 1]));

            let mut kw_args = SmallPyArgs::with_len(count);
            for (i, obj) in objs.iter().enumerate() {
                kw_args.set(i, obj.as_ptr());
            }
            // SAFETY: `py` is attached, `collect_fn`, `kwnames`, and all `count` borrowed
            // pointers in `kw_args` remain live across `invoke`, and `check_vectorcall_ptr`
            // returns a non-null owned `PyObject*`.
            let kw_res = unsafe {
                Bound::from_owned_ptr(
                    py,
                    check_vectorcall_ptr(
                        py,
                        kw_args.invoke(collect_fn.as_ptr(), 0, kwnames.as_ptr()),
                    )
                    .unwrap(),
                )
            };
            let got_kw = kw_res.get_item(1).unwrap().cast_into::<PyDict>().unwrap();
            assert_eq!(got_kw.len(), count);
            assert!(got_kw.get_item("k0").unwrap().unwrap().is(&objs[0]));
            assert!(
                got_kw
                    .get_item(format!("k{}", count - 1))
                    .unwrap()
                    .unwrap()
                    .is(&objs[count - 1])
            );

            // Verify OwnedPtrs cleanly decrefs all owned references on error.
            let baseline_refcnts: Vec<isize> = objs
                .iter()
                .map(|o| {
                    // SAFETY: `py` is attached and `o` is a live `PyObject*`.
                    unsafe { ffi::Py_REFCNT(o.as_ptr()) }
                })
                .collect();
            {
                let mut owned = OwnedPtrs::with_capacity(count);
                for (i, obj) in objs.iter().enumerate() {
                    // SAFETY: `py` is attached and `obj` is a live `PyObject*`; `owned` takes
                    // ownership of the new reference and decrefs it on drop.
                    owned.set(i, unsafe { ffi::Py_NewRef(obj.as_ptr()) });
                }
                // SAFETY: `py` is attached, `fail_fn` and `kwnames` are live, and all `count`
                // slots of `owned` hold valid owned references.
                let err = unsafe {
                    check_vectorcall_ptr(py, owned.invoke(fail_fn.as_ptr(), 0, kwnames.as_ptr()))
                }
                .unwrap_err();
                assert!(err.is_instance_of::<PyValueError>(py));
            }
            let after_refcnts: Vec<isize> = objs
                .iter()
                .map(|o| {
                    // SAFETY: `py` is attached and `o` is a live `PyObject*`.
                    unsafe { ffi::Py_REFCNT(o.as_ptr()) }
                })
                .collect();
            assert_eq!(after_refcnts, baseline_refcnts);
        }
    });
}

#[test]
fn test_writable_bytearray_snapshot_and_cached_box_clear_and_perm_cache() {
    Python::attach(|py| {
        let m = run_py_module(
            py,
            r#"
import msgspec

class Pair(msgspec.Struct):
    a: int
    b: str

retained = []
def retaining_decoder(view):
    retained.append(view)
    return msgspec.json.decode(view)
"#,
            "test_new_bridge_fixes_mod",
        );

        let ba = pyo3::types::PyByteArray::new(py, br#"{"a": 1, "b": "ok"}"#);
        let dec = m.getattr("retaining_decoder").unwrap();
        let res = decode_with_from_buffer(ba.as_any(), &dec).unwrap();
        assert_eq!(res.get_item("a").unwrap().extract::<i64>().unwrap(), 1);
        let retained_view = m.getattr("retained").unwrap().get_item(0).unwrap();
        assert!(
            retained_view
                .getattr("readonly")
                .unwrap()
                .is_truthy()
                .unwrap()
        );
        ba.set_item(6, b'9').unwrap();
        assert_eq!(
            retained_view
                .call_method0("tobytes")
                .unwrap()
                .extract::<Vec<u8>>()
                .unwrap(),
            br#"{"a": 1, "b": "ok"}"#
        );

        let grpc_ba = pyo3::types::PyByteArray::new(py, br#"{"a": 2, "b": "g"}"#);
        let pair_cls = m.getattr("Pair").unwrap();
        // SAFETY: `py` is attached and `grpc_ba` is not mutated concurrently in this test.
        let grpc_raw = unsafe { grpc_ba.as_bytes().to_vec() };
        let grpc_res =
            decode_grpc_unary_from_buffer(grpc_ba.as_any(), &grpc_raw, Some(&pair_cls), "json")
                .unwrap();
        assert_eq!(grpc_res.getattr("a").unwrap().extract::<i64>().unwrap(), 2);

        let packed =
            pack_grpc_lpm_frame(py, pyo3::types::PyBytes::new(py, b"hello").as_any(), false)
                .unwrap();
        assert_eq!(packed.as_bytes(), b"\x00\x00\x00\x00\x05hello");

        let boxed = lookup_or_create_dispatch_box(py, &pair_cls).unwrap();
        let cols_ba = PyTuple::new(py, ["b", "a"]).unwrap();
        let e1 = lookup_dispatch_entry(py, &pair_cls).unwrap();
        assert_eq!(
            build_column_permutation_plan(py, &e1, &pair_cls, &cols_ba),
            ColumnPermutationPlan::Permuted(Arc::from([1usize, 0usize].as_slice()))
        );
        assert_eq!(
            build_column_permutation_plan(py, &e1, &pair_cls, &cols_ba),
            ColumnPermutationPlan::Permuted(Arc::from([1usize, 0usize].as_slice()))
        );
        boxed.get().__clear__();
        assert!(boxed.get().entry().is_none());
        let refreshed = lookup_or_create_dispatch_box(py, &pair_cls).unwrap();
        assert!(refreshed.get().entry().is_some());
        assert_ne!(refreshed.as_ptr(), boxed.as_ptr());

        assert!(
            super::orm::is_batch_iterable(py, pyo3::types::PySet::empty(py).unwrap().as_any())
                .unwrap()
        );
        assert!(
            !super::orm::is_batch_iterable(py, 42i64.into_pyobject(py).unwrap().as_any()).unwrap()
        );
    });
}
