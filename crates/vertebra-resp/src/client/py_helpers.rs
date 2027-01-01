use std::collections::HashMap;
use std::sync::Arc;

use parking_lot::Mutex as SyncMutex;
use pyo3::exceptions::PyTypeError;
use pyo3::prelude::*;
use pyo3::types::{
    PyBool, PyByteArray, PyBytes, PyDict, PyFloat, PyInt, PyList, PyMemoryView, PySequence,
    PyString, PyTuple,
};

use super::{
    PipelineDecoder, QueuedCommand, RespEngine, build_hset_cmd, build_script_exec_cmd,
    build_set_cmd, classify_generic_command,
};
use crate::codec::{
    RespValue, build_hash_expire_cmd, build_hash_field_query_cmd, decode_int_list, resp_to_py,
};
use crate::error::RespError;
use crate::pubsub::extract_string_args;
use crate::streams::{build_xack, build_xadd, build_xdel, build_zadd};

pub fn slot_map_to_py_dict(
    py: Python<'_>,
    map: HashMap<u16, (String, u16)>,
) -> PyResult<Py<PyAny>> {
    let dict = PyDict::new(py);
    for (slot, (host, port)) in map {
        let tuple = (host, port).into_pyobject(py)?;
        dict.set_item(slot, tuple)?;
    }
    Ok(dict.into_any().unbind())
}

pub fn decode_hgetall_py(py: Python<'_>, resp: RespValue) -> PyResult<Py<PyAny>> {
    let val = resp.into_result().map_err(|e| e.to_py_err(py))?;
    let dict = PyDict::new(py);
    match val {
        RespValue::Map(pairs) => {
            for (k, v) in pairs {
                if let (Some(kb), Some(vb)) = (k.as_bytes(), v.as_bytes()) {
                    dict.set_item(PyBytes::new(py, kb), PyBytes::new(py, vb))?;
                }
            }
        }
        RespValue::Array(items) => {
            for [k, v] in items.as_chunks::<2>().0 {
                if let (Some(kb), Some(vb)) = (k.as_bytes(), v.as_bytes()) {
                    dict.set_item(PyBytes::new(py, kb), PyBytes::new(py, vb))?;
                }
            }
        }
        RespValue::Null => {}
        other => {
            return Err(
                RespError::data(format!("Unexpected HGETALL response: {other:?}")).to_py_err(py),
            );
        }
    }
    Ok(dict.into_any().unbind())
}

pub fn decode_pipeline_py(
    py: Python<'_>,
    items: Vec<(PipelineDecoder, RespValue)>,
) -> PyResult<Py<PyAny>> {
    let mut out = Vec::with_capacity(items.len());
    for (decoder, resp) in items {
        let obj = match decoder {
            PipelineDecoder::BoolOk => {
                let v = resp.into_result().map_err(|e| e.to_py_err(py))?;
                PyBool::new(py, v.as_bool_ok().unwrap_or(false))
                    .to_owned()
                    .into_any()
                    .unbind()
            }
            PipelineDecoder::Int => {
                let v = resp.into_result().map_err(|e| e.to_py_err(py))?;
                let n = v.as_i64().ok_or_else(|| {
                    RespError::data("Expected integer reply inside pipeline").to_py_err(py)
                })?;
                n.into_pyobject(py)?.into_any().unbind()
            }
            PipelineDecoder::BytesOrNone => {
                let v = resp.into_result().map_err(|e| e.to_py_err(py))?;
                if matches!(v, RespValue::Null) {
                    py.None()
                } else if let Some(b) = v.as_bytes() {
                    PyBytes::new(py, b).into_any().unbind()
                } else {
                    py.None()
                }
            }
            PipelineDecoder::HGetAllDict => decode_hgetall_py(py, resp)?,
            PipelineDecoder::IntList => {
                let ints = decode_int_list(resp).map_err(|e| e.to_py_err(py))?;
                ints.into_pyobject(py)?.into_any().unbind()
            }
            PipelineDecoder::StringOrBytes => {
                let v = resp.into_result().map_err(|e| e.to_py_err(py))?;
                if matches!(v, RespValue::Null) {
                    py.None()
                } else if let Some(s) = v.as_str() {
                    s.as_ref().into_pyobject(py)?.into_any().unbind()
                } else {
                    py.None()
                }
            }
            PipelineDecoder::GenericPy => resp_to_py(py, resp)?,
        };
        out.push(obj);
    }
    Ok(PyList::new(py, out)?.into_any().unbind())
}

pub fn extract_bytes_arg(obj: &Bound<'_, PyAny>) -> PyResult<Vec<u8>> {
    if let Ok(s) = obj.cast::<PyString>() {
        return Ok(s.to_str()?.as_bytes().to_vec());
    }
    if let Ok(b) = obj.cast::<PyBytes>() {
        return Ok(b.as_bytes().to_vec());
    }
    obj.extract::<Vec<u8>>()
}

pub fn extract_command_arg(obj: &Bound<'_, PyAny>) -> PyResult<Vec<u8>> {
    if let Ok(s) = obj.cast::<PyString>() {
        return Ok(s.to_str()?.as_bytes().to_vec());
    }
    if let Ok(b) = obj.cast::<PyBytes>() {
        return Ok(b.as_bytes().to_vec());
    }
    if !obj.is_instance_of::<PyBool>()
        && let Ok(i) = obj.cast::<PyInt>()
    {
        let v = i.extract::<i64>()?;
        return Ok(itoa::Buffer::new().format(v).as_bytes().to_vec());
    }
    if let Ok(f) = obj.cast::<PyFloat>() {
        return Ok(f.extract::<f64>()?.to_string().into_bytes());
    }
    obj.extract::<Vec<u8>>()
}

/// Permissive Python-to-RESP byte serializer preserving `_redis` coercion semantics.
pub fn py_to_redis_arg(obj: &Bound<'_, PyAny>) -> PyResult<Vec<u8>> {
    if let Ok(bytes) = obj.cast::<PyBytes>() {
        Ok(bytes.as_bytes().to_vec())
    } else if let Ok(s) = obj.cast::<PyString>() {
        Ok(s.to_str()?.as_bytes().to_vec())
    } else if let Ok(b) = obj.cast::<PyBool>() {
        Ok(if b.is_true() {
            b"1".to_vec()
        } else {
            b"0".to_vec()
        })
    } else if let Ok(i) = obj.cast::<PyInt>() {
        let val: i64 = i.extract()?;
        Ok(val.to_string().into_bytes())
    } else if let Ok(f) = obj.cast::<PyFloat>() {
        let val: f64 = f.extract()?;
        Ok(val.to_string().into_bytes())
    } else if obj.is_none() {
        Ok(Vec::new())
    } else {
        let s = obj.str()?;
        Ok(s.to_str()?.as_bytes().to_vec())
    }
}

/// Convert a Python iterable of Redis arguments into byte vectors.
pub fn py_seq_to_redis_args(seq: &Bound<'_, PyAny>) -> PyResult<Vec<Vec<u8>>> {
    let mut args = Vec::with_capacity(seq.len().unwrap_or(0));
    for item in seq.try_iter()? {
        let item = item?;
        args.push(py_to_redis_arg(&item)?);
    }
    Ok(args)
}

pub fn parse_redis_fields(fields: &Bound<'_, PyAny>) -> PyResult<Vec<(Vec<u8>, Vec<u8>)>> {
    if let Ok(dict) = fields.cast::<PyDict>() {
        let mut out = Vec::with_capacity(dict.len());
        for (k, v) in dict.iter() {
            out.push((py_to_redis_arg(&k)?, py_to_redis_arg(&v)?));
        }
        Ok(out)
    } else if let Ok(seq) = fields.cast::<PySequence>() {
        let mut out = Vec::with_capacity(seq.len().unwrap_or(0));
        for item in seq.try_iter()? {
            let item = item?;
            if let Ok(tuple) = item.cast::<PyTuple>()
                && tuple.len() >= 2
            {
                let k = py_to_redis_arg(&tuple.get_item(0)?)?;
                let v = py_to_redis_arg(&tuple.get_item(1)?)?;
                out.push((k, v));
            }
        }
        Ok(out)
    } else {
        Ok(Vec::new())
    }
}

pub fn parse_redis_zadd_mapping(mapping: &Bound<'_, PyAny>) -> PyResult<Vec<(Vec<u8>, f64)>> {
    if let Ok(dict) = mapping.cast::<PyDict>() {
        let mut out = Vec::with_capacity(dict.len());
        for (k, v) in dict.iter() {
            let member_bytes = py_to_redis_arg(&k)?;
            let score: f64 = v.extract()?;
            out.push((member_bytes, score));
        }
        Ok(out)
    } else {
        Ok(Vec::new())
    }
}

pub fn parse_redis_streams_arg(streams_obj: &Bound<'_, PyAny>) -> PyResult<Vec<(Vec<u8>, String)>> {
    let mut out = Vec::new();
    if let Ok(dict) = streams_obj.cast::<PyDict>() {
        for (k, v) in dict.iter() {
            let stream_name = k.str()?.to_str()?.as_bytes().to_vec();
            let id = v.str()?.to_str()?.to_string();
            out.push((stream_name, id));
        }
    } else if let Ok(seq) = streams_obj.cast::<PySequence>() {
        for item in seq.try_iter()? {
            let item = item?;
            if let Ok(tuple) = item.cast::<PyTuple>()
                && tuple.len() >= 2
            {
                let s = tuple.get_item(0)?.str()?.to_str()?.as_bytes().to_vec();
                let id = tuple.get_item(1)?.str()?.to_str()?.to_string();
                out.push((s, id));
            }
        }
    }
    Ok(out)
}

pub fn extract_bytes_list(seq: &Bound<'_, PyAny>) -> PyResult<Vec<Vec<u8>>> {
    if seq.is_instance_of::<PyString>() || seq.is_instance_of::<PyBytes>() {
        return Err(PyTypeError::new_err(
            "Expected sequence of bytes or str keys",
        ));
    }
    let items = seq.extract::<Vec<Bound<'_, PyAny>>>()?;
    let mut out = Vec::with_capacity(items.len());
    for item in items {
        out.push(extract_bytes_arg(&item)?);
    }
    Ok(out)
}

pub fn extract_command_arg_list(seq: &Bound<'_, PyAny>) -> PyResult<Vec<Vec<u8>>> {
    if seq.is_instance_of::<PyString>()
        || seq.is_instance_of::<PyBytes>()
        || seq.is_instance_of::<PyByteArray>()
        || seq.is_instance_of::<PyMemoryView>()
    {
        return Err(PyTypeError::new_err(
            "Expected sequence of bytes, str, int, or float arguments",
        ));
    }
    let items = seq.extract::<Vec<Bound<'_, PyAny>>>()?;
    let mut out = Vec::with_capacity(items.len());
    for item in items {
        out.push(extract_command_arg(&item)?);
    }
    Ok(out)
}

pub fn extract_varargs_bytes(args: &Bound<'_, PyAny>) -> PyResult<Vec<Vec<u8>>> {
    let items = args.extract::<Vec<Bound<'_, PyAny>>>()?;
    if items.len() == 1
        && !items[0].is_instance_of::<PyString>()
        && !items[0].is_instance_of::<PyBytes>()
        && items[0].cast::<PySequence>().is_ok()
    {
        return extract_bytes_list(&items[0]);
    }
    let mut out = Vec::with_capacity(items.len());
    for item in items {
        out.push(extract_bytes_arg(&item)?);
    }
    Ok(out)
}

pub fn extract_pairs_bytes(
    py: Python<'_>,
    mapping: &Bound<'_, PyAny>,
) -> PyResult<Vec<(Vec<u8>, Vec<u8>)>> {
    let mut out = Vec::new();
    if let Ok(dict) = mapping.cast::<PyDict>() {
        for (k, v) in dict.iter() {
            out.push((extract_bytes_arg(&k)?, extract_bytes_arg(&v)?));
        }
    } else if let Ok(items_iter) = mapping.call_method0("items") {
        for entry in items_iter.try_iter()? {
            let pair = entry?;
            let (k, v): (Bound<'_, PyAny>, Bound<'_, PyAny>) = pair.extract()?;
            out.push((extract_bytes_arg(&k)?, extract_bytes_arg(&v)?));
        }
    } else {
        for entry in mapping.try_iter()? {
            let pair = entry?;
            let (k, v): (Bound<'_, PyAny>, Bound<'_, PyAny>) = pair.extract()?;
            out.push((extract_bytes_arg(&k)?, extract_bytes_arg(&v)?));
        }
    }
    if out.is_empty() {
        return Err(RespError::programming("Field mapping cannot be empty").to_py_err(py));
    }
    Ok(out)
}

pub fn extract_hset_pairs(
    py: Python<'_>,
    mapping_or_field: &Bound<'_, PyAny>,
    value: Option<&Bound<'_, PyAny>>,
) -> PyResult<Vec<(Vec<u8>, Vec<u8>)>> {
    if let Some(val_obj) = value {
        return Ok(vec![(
            extract_bytes_arg(mapping_or_field)?,
            extract_bytes_arg(val_obj)?,
        )]);
    }
    extract_pairs_bytes(py, mapping_or_field)
}

pub fn extract_streams_arg(streams: &Bound<'_, PyAny>) -> PyResult<Vec<(Vec<u8>, String)>> {
    let mut out = Vec::new();
    if let Ok(dict) = streams.cast::<PyDict>() {
        for (k, v) in dict.iter() {
            out.push((extract_bytes_arg(&k)?, v.extract::<String>()?));
        }
    } else if let Ok(items_iter) = streams.call_method0("items") {
        for entry in items_iter.try_iter()? {
            let pair = entry?;
            let (k, v): (Bound<'_, PyAny>, String) = pair.extract()?;
            out.push((extract_bytes_arg(&k)?, v));
        }
    } else {
        for entry in streams.try_iter()? {
            let pair = entry?;
            let (k, v): (Bound<'_, PyAny>, String) = pair.extract()?;
            out.push((extract_bytes_arg(&k)?, v));
        }
    }
    Ok(out)
}

pub fn extract_zadd_members(
    py: Python<'_>,
    members: &Bound<'_, PyAny>,
) -> PyResult<Vec<(Vec<u8>, f64)>> {
    let mut out = Vec::new();
    if let Ok(dict) = members.cast::<PyDict>() {
        for (k, v) in dict.iter() {
            out.push((extract_bytes_arg(&k)?, v.extract::<f64>()?));
        }
    } else if let Ok(items_iter) = members.call_method0("items") {
        for entry in items_iter.try_iter()? {
            let pair = entry?;
            let (k, v): (Bound<'_, PyAny>, f64) = pair.extract()?;
            out.push((extract_bytes_arg(&k)?, v));
        }
    } else {
        for entry in members.try_iter()? {
            let pair = entry?;
            let (k, v): (Bound<'_, PyAny>, f64) = pair.extract()?;
            out.push((extract_bytes_arg(&k)?, v));
        }
    }
    if out.is_empty() {
        return Err(
            RespError::programming("ZADD requires at least one score/member pair").to_py_err(py),
        );
    }
    Ok(out)
}

pub fn parse_optional_keys(keys: Option<Bound<'_, PyAny>>) -> PyResult<Option<Vec<Vec<u8>>>> {
    match keys {
        None => Ok(None),
        Some(k) if k.is_none() => Ok(None),
        Some(k) => {
            let mut out = Vec::new();
            for item in k.try_iter()? {
                let item = item?;
                if let Ok(bytes) = item.extract::<&[u8]>() {
                    out.push(bytes.to_vec());
                } else if let Ok(s) = item.extract::<&str>() {
                    out.push(s.as_bytes().to_vec());
                } else {
                    return Err(PyTypeError::new_err("keys must contain str or bytes"));
                }
            }
            Ok(Some(out))
        }
    }
}

/// Mutable interior command queue shared by sync and async pipeline classes.
pub struct PipelineBuilder {
    pub engine: Arc<RespEngine>,
    pub transaction: bool,
    queue: SyncMutex<Vec<QueuedCommand>>,
}

impl PipelineBuilder {
    #[must_use]
    pub fn new(engine: Arc<RespEngine>, transaction: bool) -> Self {
        Self {
            engine,
            transaction,
            queue: SyncMutex::new(Vec::new()),
        }
    }

    pub fn push(&self, cmd: QueuedCommand) {
        self.queue.lock().push(cmd);
    }

    #[must_use]
    pub fn len(&self) -> usize {
        self.queue.lock().len()
    }

    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.queue.lock().is_empty()
    }

    pub fn clear(&self) {
        self.queue.lock().clear();
    }

    pub fn drain_all(&self) -> Vec<QueuedCommand> {
        let mut guard = self.queue.lock();
        std::mem::take(&mut *guard)
    }

    pub fn queue_get(&self, key: &Bound<'_, PyAny>) -> PyResult<()> {
        let kb = extract_bytes_arg(key)?;
        self.push(QueuedCommand {
            args: vec![b"GET".to_vec(), kb.clone()],
            keys: vec![kb],
            read_only: true,
            decoder: PipelineDecoder::BytesOrNone,
        });
        Ok(())
    }

    pub fn queue_set(
        &self,
        py: Python<'_>,
        key: &Bound<'_, PyAny>,
        value: &Bound<'_, PyAny>,
        px: Option<i64>,
        ex: Option<i64>,
        nx: bool,
        xx: bool,
    ) -> PyResult<()> {
        let kb = extract_bytes_arg(key)?;
        let vb = extract_bytes_arg(value)?;
        let cmd = build_set_cmd(&kb, &vb, px, ex, nx, xx).map_err(|e| e.to_py_err(py))?;
        self.push(QueuedCommand {
            args: cmd,
            keys: vec![kb],
            read_only: false,
            decoder: PipelineDecoder::BoolOk,
        });
        Ok(())
    }

    pub fn queue_multi_key_int(
        &self,
        op: &str,
        keys: &Bound<'_, PyAny>,
        read_only: bool,
    ) -> PyResult<()> {
        let key_list = extract_varargs_bytes(keys)?;
        let mut args = Vec::with_capacity(1 + key_list.len());
        args.push(op.as_bytes().to_vec());
        args.extend(key_list.iter().cloned());
        self.push(QueuedCommand {
            args,
            keys: key_list,
            read_only,
            decoder: PipelineDecoder::Int,
        });
        Ok(())
    }

    pub fn queue_expire_like(&self, op: &str, key: &Bound<'_, PyAny>, val: i64) -> PyResult<()> {
        let kb = extract_bytes_arg(key)?;
        self.push(QueuedCommand {
            args: vec![
                op.as_bytes().to_vec(),
                kb.clone(),
                val.to_string().into_bytes(),
            ],
            keys: vec![kb],
            read_only: false,
            decoder: PipelineDecoder::BoolOk,
        });
        Ok(())
    }

    pub fn queue_ttl_like(&self, op: &str, key: &Bound<'_, PyAny>) -> PyResult<()> {
        let kb = extract_bytes_arg(key)?;
        self.push(QueuedCommand {
            args: vec![op.as_bytes().to_vec(), kb.clone()],
            keys: vec![kb],
            read_only: true,
            decoder: PipelineDecoder::Int,
        });
        Ok(())
    }

    pub fn queue_incr_like(&self, op: &str, key: &Bound<'_, PyAny>, amount: i64) -> PyResult<()> {
        let kb = extract_bytes_arg(key)?;
        self.push(QueuedCommand {
            args: vec![
                op.as_bytes().to_vec(),
                kb.clone(),
                amount.to_string().into_bytes(),
            ],
            keys: vec![kb],
            read_only: false,
            decoder: PipelineDecoder::Int,
        });
        Ok(())
    }

    pub fn queue_hset(
        &self,
        py: Python<'_>,
        key: &Bound<'_, PyAny>,
        mapping: &Bound<'_, PyAny>,
        value: Option<&Bound<'_, PyAny>>,
    ) -> PyResult<()> {
        let kb = extract_bytes_arg(key)?;
        let pairs = extract_hset_pairs(py, mapping, value)?;
        let cmd = build_hset_cmd(&kb, &pairs);
        self.push(QueuedCommand {
            args: cmd,
            keys: vec![kb],
            read_only: false,
            decoder: PipelineDecoder::Int,
        });
        Ok(())
    }

    pub fn queue_hget(&self, key: &Bound<'_, PyAny>, field: &Bound<'_, PyAny>) -> PyResult<()> {
        let kb = extract_bytes_arg(key)?;
        let fb = extract_bytes_arg(field)?;
        self.push(QueuedCommand {
            args: vec![b"HGET".to_vec(), kb.clone(), fb],
            keys: vec![kb],
            read_only: true,
            decoder: PipelineDecoder::BytesOrNone,
        });
        Ok(())
    }

    pub fn queue_hgetall(&self, key: &Bound<'_, PyAny>) -> PyResult<()> {
        let kb = extract_bytes_arg(key)?;
        self.push(QueuedCommand {
            args: vec![b"HGETALL".to_vec(), kb.clone()],
            keys: vec![kb],
            read_only: true,
            decoder: PipelineDecoder::HGetAllDict,
        });
        Ok(())
    }

    pub fn queue_hdel(
        &self,
        py: Python<'_>,
        key: &Bound<'_, PyAny>,
        fields: &Bound<'_, PyAny>,
    ) -> PyResult<()> {
        let kb = extract_bytes_arg(key)?;
        let fl = extract_varargs_bytes(fields)?;
        if fl.is_empty() {
            return Err(RespError::programming("HDEL requires at least one field").to_py_err(py));
        }
        let mut args = Vec::with_capacity(2 + fl.len());
        args.push(b"HDEL".to_vec());
        args.push(kb.clone());
        args.extend(fl);
        self.push(QueuedCommand {
            args,
            keys: vec![kb],
            read_only: false,
            decoder: PipelineDecoder::Int,
        });
        Ok(())
    }

    pub fn queue_hash_expire(
        &self,
        py: Python<'_>,
        cmd_name: &str,
        key: &Bound<'_, PyAny>,
        ttl_val: i64,
        fields: &Bound<'_, PyAny>,
        condition: Option<String>,
    ) -> PyResult<()> {
        let kb = extract_bytes_arg(key)?;
        let fl = extract_varargs_bytes(fields)?;
        let cmd = build_hash_expire_cmd(cmd_name, &kb, ttl_val, condition.as_deref(), &fl)
            .map_err(|e| e.to_py_err(py))?;
        self.push(QueuedCommand {
            args: cmd,
            keys: vec![kb],
            read_only: false,
            decoder: PipelineDecoder::IntList,
        });
        Ok(())
    }

    pub fn queue_hash_query(
        &self,
        py: Python<'_>,
        cmd_name: &str,
        key: &Bound<'_, PyAny>,
        fields: &Bound<'_, PyAny>,
        read_only: bool,
    ) -> PyResult<()> {
        let kb = extract_bytes_arg(key)?;
        let fl = extract_varargs_bytes(fields)?;
        let cmd = build_hash_field_query_cmd(cmd_name, &kb, &fl).map_err(|e| e.to_py_err(py))?;
        self.push(QueuedCommand {
            args: cmd,
            keys: vec![kb],
            read_only,
            decoder: PipelineDecoder::IntList,
        });
        Ok(())
    }

    pub fn queue_publish(&self, channel: String, message: &Bound<'_, PyAny>) -> PyResult<()> {
        let msg = extract_bytes_arg(message)?;
        self.push(QueuedCommand {
            args: vec![b"PUBLISH".to_vec(), channel.into_bytes(), msg],
            keys: Vec::new(),
            read_only: false,
            decoder: PipelineDecoder::Int,
        });
        Ok(())
    }

    pub fn queue_xadd(
        &self,
        py: Python<'_>,
        key: &Bound<'_, PyAny>,
        fields: &Bound<'_, PyAny>,
        id: &str,
        maxlen: Option<u64>,
        approximate: bool,
        nomkstream: bool,
    ) -> PyResult<()> {
        let kb = extract_bytes_arg(key)?;
        let pairs = extract_pairs_bytes(py, fields)?;
        let cmd = build_xadd(&kb, &pairs, id, maxlen, approximate, nomkstream)
            .map_err(|e| e.to_py_err(py))?;
        self.push(QueuedCommand {
            args: cmd,
            keys: vec![kb],
            read_only: false,
            decoder: PipelineDecoder::StringOrBytes,
        });
        Ok(())
    }

    pub fn queue_xack(
        &self,
        py: Python<'_>,
        key: &Bound<'_, PyAny>,
        group: String,
        ids: &Bound<'_, PyAny>,
    ) -> PyResult<()> {
        let kb = extract_bytes_arg(key)?;
        let id_list = extract_string_args(ids)?;
        let cmd = build_xack(&kb, &group, &id_list).map_err(|e| e.to_py_err(py))?;
        self.push(QueuedCommand {
            args: cmd,
            keys: vec![kb],
            read_only: false,
            decoder: PipelineDecoder::Int,
        });
        Ok(())
    }

    pub fn queue_xdel(
        &self,
        py: Python<'_>,
        key: &Bound<'_, PyAny>,
        ids: &Bound<'_, PyAny>,
    ) -> PyResult<()> {
        let kb = extract_bytes_arg(key)?;
        let id_list = extract_string_args(ids)?;
        let cmd = build_xdel(&kb, &id_list).map_err(|e| e.to_py_err(py))?;
        self.push(QueuedCommand {
            args: cmd,
            keys: vec![kb],
            read_only: false,
            decoder: PipelineDecoder::Int,
        });
        Ok(())
    }

    pub fn queue_zadd(
        &self,
        py: Python<'_>,
        key: &Bound<'_, PyAny>,
        members: &Bound<'_, PyAny>,
        nx: bool,
        xx: bool,
        gt: bool,
        lt: bool,
        ch: bool,
    ) -> PyResult<()> {
        let kb = extract_bytes_arg(key)?;
        let ms = extract_zadd_members(py, members)?;
        let cmd = build_zadd(&kb, &ms, nx, xx, gt, lt, ch).map_err(|e| e.to_py_err(py))?;
        self.push(QueuedCommand {
            args: cmd,
            keys: vec![kb],
            read_only: false,
            decoder: PipelineDecoder::Int,
        });
        Ok(())
    }

    pub fn queue_eval(
        &self,
        script: &Bound<'_, PyAny>,
        keys: Option<&Bound<'_, PyAny>>,
        args: Option<&Bound<'_, PyAny>>,
    ) -> PyResult<()> {
        let script_bytes = extract_bytes_arg(script)?;
        let key_list = match keys {
            Some(k) if !k.is_none() => extract_bytes_list(k)?,
            _ => Vec::new(),
        };
        let arg_list = match args {
            Some(a) if !a.is_none() => extract_command_arg_list(a)?,
            _ => Vec::new(),
        };
        let cmd = build_script_exec_cmd("EVAL", &script_bytes, &key_list, &arg_list);
        self.push(QueuedCommand {
            args: cmd,
            keys: key_list,
            read_only: false,
            decoder: PipelineDecoder::GenericPy,
        });
        Ok(())
    }

    pub fn queue_evalsha(
        &self,
        sha1: String,
        keys: Option<&Bound<'_, PyAny>>,
        args: Option<&Bound<'_, PyAny>>,
    ) -> PyResult<()> {
        let key_list = match keys {
            Some(k) if !k.is_none() => extract_bytes_list(k)?,
            _ => Vec::new(),
        };
        let arg_list = match args {
            Some(a) if !a.is_none() => extract_command_arg_list(a)?,
            _ => Vec::new(),
        };
        let cmd = build_script_exec_cmd("EVALSHA", sha1.as_bytes(), &key_list, &arg_list);
        self.push(QueuedCommand {
            args: cmd,
            keys: key_list,
            read_only: false,
            decoder: PipelineDecoder::GenericPy,
        });
        Ok(())
    }

    pub fn queue_execute_command(&self, py: Python<'_>, args: &Bound<'_, PyAny>) -> PyResult<()> {
        let items = args.extract::<Vec<Bound<'_, PyAny>>>()?;
        if items.is_empty() {
            return Err(
                RespError::programming("execute_command requires a command name").to_py_err(py),
            );
        }
        let mut cmd = Vec::with_capacity(items.len());
        for item in items {
            cmd.push(extract_command_arg(&item)?);
        }
        let (keys, read_only) = classify_generic_command(&cmd[0], &cmd);
        self.push(QueuedCommand {
            args: cmd,
            keys,
            read_only,
            decoder: PipelineDecoder::GenericPy,
        });
        Ok(())
    }
}
