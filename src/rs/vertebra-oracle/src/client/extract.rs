use std::collections::{BTreeMap, HashMap};

use pyo3::prelude::*;
use pyo3::types::{PyAny, PyByteArray, PyBytes, PyDict, PyString};
use vertebra_db::arrow_ffi::{ArrowFfiInput, try_extract_arrow_ffi};
use vertebra_db::py_bytes::{copy_bytes_like, copy_contiguous_buffer};

use super::{BindArgs, OutBindSpec, PipelineOpSpec};
use crate::config::RawOracleOptions;
use crate::errors::OracleError;
use crate::types::{extract_bind_value, normalize_named_bind_map};

pub(crate) fn extract_pipeline_ops(
    operations: &Bound<'_, PyAny>,
    default_fetch_decimals: bool,
    default_lowercase: bool,
) -> Result<Vec<PipelineOpSpec>, OracleError> {
    if operations.is_instance_of::<PyString>()
        || operations.is_instance_of::<PyBytes>()
        || operations.is_instance_of::<PyByteArray>()
    {
        return Err(OracleError::Interface(
            "Oracle pipeline operations must be a Sequence of operation tuples".to_owned(),
        ));
    }
    let iter = operations.try_iter().map_err(|_| {
        OracleError::Interface(
            "Oracle pipeline operations must be a Sequence of operation tuples".to_owned(),
        )
    })?;
    let mut ops = Vec::new();
    for item_res in iter {
        let item = item_res.map_err(|e| OracleError::data_error(e.to_string()))?;
        let item_len = item.len().map_err(|_| {
            OracleError::Interface("Each pipeline operation must be a tuple".to_owned())
        })?;
        if item_len == 0 {
            return Err(OracleError::Interface(
                "Pipeline operation tuple cannot be empty".to_owned(),
            ));
        }
        let sql_obj = item
            .get_item(0)
            .map_err(|e| OracleError::data_error(e.to_string()))?;
        let sql = sql_obj
            .extract::<String>()
            .map_err(|e| OracleError::data_error(e.to_string()))?;
        let params = if item_len >= 2 {
            let p_obj = item
                .get_item(1)
                .map_err(|e| OracleError::data_error(e.to_string()))?;
            extract_bind_args(Some(&p_obj))?
        } else {
            BindArgs::Positional(Vec::new())
        };
        let returns_rows = if item_len >= 3 {
            let r_obj = item
                .get_item(2)
                .map_err(|e| OracleError::data_error(e.to_string()))?;
            if r_obj.is_none() {
                None
            } else {
                Some(
                    r_obj
                        .extract::<bool>()
                        .map_err(|e| OracleError::data_error(e.to_string()))?,
                )
            }
        } else {
            None
        };
        ops.push(PipelineOpSpec {
            sql,
            params,
            returns_rows,
            fetch_decimals: default_fetch_decimals,
            lowercase_column_names: default_lowercase,
        });
    }
    Ok(ops)
}

pub(crate) fn extract_bind_args(
    params: Option<&Bound<'_, PyAny>>,
) -> Result<BindArgs, OracleError> {
    let Some(obj) = params else {
        return Ok(BindArgs::Positional(Vec::new()));
    };
    if obj.is_none() {
        return Ok(BindArgs::Positional(Vec::new()));
    }
    if let Ok(dict) = obj.cast::<PyDict>() {
        let mut map = HashMap::with_capacity(dict.len());
        for (k, v) in dict.iter() {
            let key_str = k
                .extract::<String>()
                .map_err(|e| OracleError::data_error(e.to_string()))?;
            let cell = extract_bind_value(&v)?;
            map.insert(key_str, cell);
        }
        return Ok(BindArgs::Named(normalize_named_bind_map(map)));
    }
    if obj.hasattr("keys").unwrap_or(false)
        && obj.hasattr("items").unwrap_or(false)
        && let Ok(items) = obj.call_method0("items")
        && let Ok(iter) = items.try_iter()
    {
        let mut map = HashMap::new();
        for pair_res in iter {
            let pair = pair_res.map_err(|e| OracleError::data_error(e.to_string()))?;
            let key_obj = pair
                .get_item(0)
                .map_err(|e| OracleError::data_error(e.to_string()))?;
            let val_obj = pair
                .get_item(1)
                .map_err(|e| OracleError::data_error(e.to_string()))?;
            let key_str = key_obj
                .extract::<String>()
                .map_err(|e| OracleError::data_error(e.to_string()))?;
            let cell = extract_bind_value(&val_obj)?;
            map.insert(key_str, cell);
        }
        return Ok(BindArgs::Named(normalize_named_bind_map(map)));
    }
    if obj.is_instance_of::<PyString>()
        || obj.is_instance_of::<PyBytes>()
        || obj.is_instance_of::<PyByteArray>()
    {
        return Err(OracleError::Interface(
            "Oracle bind parameters must be a Sequence or Mapping, not str/bytes".to_owned(),
        ));
    }
    let iter = obj.try_iter().map_err(|_| {
        OracleError::Interface("Oracle bind parameters must be a Sequence or Mapping".to_owned())
    })?;
    let mut vals = Vec::new();
    for item_res in iter {
        let item = item_res.map_err(|e| OracleError::data_error(e.to_string()))?;
        vals.push(extract_bind_value(&item)?);
    }
    Ok(BindArgs::Positional(vals))
}

pub(crate) fn extract_out_bind_spec(
    out_binds: Option<&Bound<'_, PyAny>>,
) -> Result<OutBindSpec, OracleError> {
    let Some(obj) = out_binds else {
        return Ok(OutBindSpec::None);
    };
    if obj.is_none() {
        return Ok(OutBindSpec::None);
    }
    if let Ok(dict) = obj.cast::<PyDict>() {
        let mut pairs = Vec::with_capacity(dict.len());
        for (k, v) in dict.iter() {
            let key_str = k
                .extract::<String>()
                .map_err(|e| OracleError::data_error(e.to_string()))?;
            let val_str = v
                .extract::<String>()
                .unwrap_or_else(|_| "VARCHAR2".to_owned());
            let clean = key_str.strip_prefix(':').unwrap_or(&key_str).to_owned();
            pairs.push((clean, val_str));
        }
        return Ok(OutBindSpec::Named(pairs));
    }
    if obj.hasattr("items").unwrap_or(false)
        && let Ok(items) = obj.call_method0("items")
        && let Ok(iter) = items.try_iter()
    {
        let mut pairs = Vec::new();
        for item_res in iter {
            let item = item_res.map_err(|e| OracleError::data_error(e.to_string()))?;
            let k = item
                .get_item(0)
                .and_then(|x| x.extract::<String>())
                .map_err(|e| OracleError::data_error(e.to_string()))?;
            let v = item
                .get_item(1)
                .and_then(|x| x.extract::<String>())
                .unwrap_or_else(|_| "VARCHAR2".to_owned());
            let clean = k.strip_prefix(':').unwrap_or(&k).to_owned();
            pairs.push((clean, v));
        }
        return Ok(OutBindSpec::Named(pairs));
    }
    let iter = obj.try_iter().map_err(|_| {
        OracleError::Interface("out_binds must be a Sequence or Mapping".to_owned())
    })?;
    let mut hints = Vec::new();
    for item_res in iter {
        let item = item_res.map_err(|e| OracleError::data_error(e.to_string()))?;
        let hint = item
            .extract::<String>()
            .unwrap_or_else(|_| "VARCHAR2".to_owned());
        hints.push(hint);
    }
    Ok(OutBindSpec::Positional(hints))
}

pub(crate) fn extract_bind_seq(
    params_seq: &Bound<'_, PyAny>,
) -> Result<Vec<BindArgs>, OracleError> {
    if params_seq.is_instance_of::<PyString>()
        || params_seq.is_instance_of::<PyBytes>()
        || params_seq.is_instance_of::<PyByteArray>()
    {
        return Err(OracleError::Interface(
            "execute_many parameter_sets must be a Sequence of parameter sets".to_owned(),
        ));
    }
    let iter = params_seq.try_iter().map_err(|_| {
        OracleError::Interface(
            "execute_many parameter_sets must be an iterable of parameter sets".to_owned(),
        )
    })?;
    let mut out = Vec::new();
    for item_res in iter {
        let item = item_res.map_err(|e| OracleError::data_error(e.to_string()))?;
        out.push(extract_bind_args(Some(&item))?);
    }
    Ok(out)
}

pub(crate) fn extract_oracle_arrow_input(
    py: Python<'_>,
    source: &Bound<'_, PyAny>,
) -> Result<ArrowFfiInput, OracleError> {
    if let Some(ffi_input) =
        try_extract_arrow_ffi(py, source).map_err(|e| OracleError::data_error(e.to_string()))?
    {
        return Ok(ffi_input);
    }
    if let Some(bytes) = copy_bytes_like(source) {
        return crate::arrow::decode_arrow_ipc_or_vtbarrow(&bytes);
    }
    if source.hasattr("read_bytes").unwrap_or(false) {
        let raw: Vec<u8> = source
            .call_method0("read_bytes")
            .and_then(|b| b.extract::<Vec<u8>>())
            .map_err(|e: PyErr| OracleError::data_error(e.to_string()))?;
        return crate::arrow::decode_arrow_ipc_or_vtbarrow(&raw);
    }
    if let Some(bytes) =
        copy_contiguous_buffer(source).map_err(|e| OracleError::data_error(e.to_string()))?
    {
        return crate::arrow::decode_arrow_ipc_or_vtbarrow(&bytes);
    }
    Err(OracleError::Interface(
        "Oracle load_from_arrow source must implement __arrow_c_stream__ / __arrow_c_array__, be a PyCapsule, or provide Arrow IPC / VTBARROW bytes".to_owned(),
    ))
}

#[allow(clippy::too_many_arguments)]
pub(crate) fn build_raw_oracle_options(
    user: Option<String>,
    password: Option<String>,
    dsn: Option<String>,
    host: String,
    port: i32,
    service_name: String,
    sid: Option<String>,
    tns_admin: Option<String>,
    connect_descriptor: Option<String>,
    protocol: String,
    ssl_server_dn_match: bool,
    ssl_server_cert_dn: Option<String>,
    tls_profile: String,
    wallet_location: Option<String>,
    wallet_password: Option<String>,
    pem_cert_data: Option<Vec<u8>>,
    cwallet_sso_data: Option<Vec<u8>>,
    auth_mode: String,
    externalauth: bool,
    access_token: Option<String>,
    token_auth_options: Option<BTreeMap<String, String>>,
    cclass: Option<String>,
    purity: String,
    connection_tag: Option<String>,
    stmtcachesize: i32,
    prefetchrows: i64,
    arraysize: i64,
    call_timeout_ms: Option<i64>,
    connect_timeout: f64,
    enable_lowercase_column_names: bool,
    client_identifier: Option<String>,
    module: Option<String>,
    action: Option<String>,
    ecid: Option<String>,
) -> RawOracleOptions {
    RawOracleOptions {
        user,
        password,
        dsn,
        host,
        port,
        service_name,
        sid,
        tns_admin,
        connect_descriptor,
        protocol,
        ssl_server_dn_match,
        ssl_server_cert_dn,
        tls_profile,
        wallet_location,
        wallet_password,
        pem_cert_data,
        cwallet_sso_data,
        auth_mode,
        externalauth,
        access_token,
        token_auth_options,
        cclass,
        purity,
        connection_tag,
        stmtcachesize,
        prefetchrows,
        arraysize,
        call_timeout_ms,
        connect_timeout,
        enable_lowercase_column_names,
        client_identifier,
        module,
        action,
        ecid,
    }
}
