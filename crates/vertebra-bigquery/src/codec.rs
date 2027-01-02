//! BigQuery GoogleSQL parameter encoding, REST v2 response decoding, and SQL classification helpers.

use std::collections::HashMap;
use std::time::Duration;

use base64::Engine as _;
use base64::engine::general_purpose::{STANDARD as BASE64_STD, STANDARD_NO_PAD as BASE64_NO_PAD};
use serde_json::{Map, Value, json};
use vertebra_db::sql_text::strip_leading_sql_comments;

use crate::client::BigQueryError;

/// Typed GoogleSQL query parameter value for BigQuery REST v2.
#[derive(Debug, Clone, PartialEq)]
pub enum BigQueryParamValue {
    Null(String),
    Bool(bool),
    Int64(i64),
    Float64(f64),
    Numeric(String),
    BigNumeric(String),
    String(String),
    Bytes(Vec<u8>),
    Date(String),
    Time(String),
    DateTime(String),
    TimestampMicros(i64),
    Json(String),
    Geography(String),
    Interval(String),
    Range {
        elem_type: String,
        start: Option<String>,
        end: Option<String>,
    },
    Array {
        elem_type: String,
        values: Vec<BigQueryParamValue>,
    },
    Struct {
        fields: Vec<(String, BigQueryParamValue)>,
    },
}

impl BigQueryParamValue {
    /// Return the scalar GoogleSQL type name for this value.
    pub fn sql_type_name(&self) -> &str {
        match self {
            Self::Null(t) => t.as_str(),
            Self::Bool(_) => "BOOL",
            Self::Int64(_) => "INT64",
            Self::Float64(_) => "FLOAT64",
            Self::Numeric(_) => "NUMERIC",
            Self::BigNumeric(_) => "BIGNUMERIC",
            Self::String(_) => "STRING",
            Self::Bytes(_) => "BYTES",
            Self::Date(_) => "DATE",
            Self::Time(_) => "TIME",
            Self::DateTime(_) => "DATETIME",
            Self::TimestampMicros(_) => "TIMESTAMP",
            Self::Json(_) => "JSON",
            Self::Geography(_) => "GEOGRAPHY",
            Self::Interval(_) => "INTERVAL",
            Self::Range { .. } => "RANGE",
            Self::Array { .. } => "ARRAY",
            Self::Struct { .. } => "STRUCT",
        }
    }

    /// Encode the `QueryParameterType` JSON structure for BigQuery REST v2.
    pub fn to_parameter_type_json(&self) -> Value {
        match self {
            Self::Range { elem_type, .. } => json!({
                "type": "RANGE",
                "rangeElementType": { "type": elem_type }
            }),
            Self::Array { elem_type, values } => {
                let array_type = match values.first() {
                    Some(
                        first @ (Self::Struct { .. } | Self::Range { .. } | Self::Array { .. }),
                    ) => first.to_parameter_type_json(),
                    _ => json!({ "type": elem_type }),
                };
                json!({
                    "type": "ARRAY",
                    "arrayType": array_type
                })
            }
            Self::Struct { fields } => {
                let struct_types: Vec<Value> = fields
                    .iter()
                    .map(|(name, val)| {
                        json!({
                            "name": name,
                            "type": val.to_parameter_type_json()
                        })
                    })
                    .collect();
                json!({
                    "type": "STRUCT",
                    "structTypes": struct_types
                })
            }
            other => json!({ "type": other.sql_type_name() }),
        }
    }

    /// Encode the `QueryParameterValue` JSON structure for BigQuery REST v2.
    ///
    /// Typed `NULL` values emit `{}` (omitting `"value"`) as required by BigQuery REST v2.
    pub fn to_parameter_value_json(&self) -> Value {
        match self {
            Self::Null(_) => json!({}),
            Self::Bool(b) => json!({ "value": if *b { "true" } else { "false" } }),
            Self::Int64(n) => json!({ "value": n.to_string() }),
            Self::Float64(f) => json!({ "value": f.to_string() }),
            Self::Numeric(s)
            | Self::BigNumeric(s)
            | Self::String(s)
            | Self::Date(s)
            | Self::Time(s)
            | Self::DateTime(s)
            | Self::Json(s)
            | Self::Geography(s)
            | Self::Interval(s) => json!({ "value": s }),
            Self::Bytes(b) => json!({ "value": BASE64_STD.encode(b) }),
            Self::TimestampMicros(micros) => {
                let formatted = chrono::DateTime::from_timestamp_micros(*micros)
                    .map(|dt| dt.format("%Y-%m-%dT%H:%M:%S%.6fZ").to_string())
                    .unwrap_or_else(|| micros.to_string());
                json!({ "value": formatted })
            }
            Self::Range { start, end, .. } => {
                let start_str = start.as_deref().unwrap_or("UNBOUNDED");
                let end_str = end.as_deref().unwrap_or("UNBOUNDED");
                json!({
                    "value": format!("[{start_str}, {end_str})"),
                    "rangeValue": {
                        "start": start.as_ref().map(|s| json!({ "value": s })).unwrap_or_else(|| json!({})),
                        "end": end.as_ref().map(|e| json!({ "value": e })).unwrap_or_else(|| json!({})),
                    }
                })
            }
            Self::Array { values, .. } => {
                let arr: Vec<Value> = values.iter().map(Self::to_parameter_value_json).collect();
                json!({ "arrayValues": arr })
            }
            Self::Struct { fields } => {
                let mut map = Map::with_capacity(fields.len());
                for (name, val) in fields {
                    map.insert(name.clone(), val.to_parameter_value_json());
                }
                Value::Object({
                    let mut outer = Map::with_capacity(1);
                    outer.insert("structValues".to_string(), Value::Object(map));
                    outer
                })
            }
        }
    }

    /// Parse a [`BigQueryParamValue`] from a JSON descriptor or raw JSON scalar/array/object.
    pub fn from_json_descriptor(val: &Value) -> Result<Self, BigQueryError> {
        if let Some(obj) = val.as_object()
            && let Some(type_str) = obj.get("type").and_then(Value::as_str)
        {
            let upper = type_str.to_ascii_uppercase();
            let raw_val = obj.get("value").unwrap_or(&Value::Null);
            if raw_val.is_null() && upper != "ARRAY" && upper != "STRUCT" && upper != "RANGE" {
                return Ok(Self::Null(upper));
            }
            return match upper.as_str() {
                "NULL" => {
                    let sql_type = obj
                        .get("sql_type")
                        .and_then(Value::as_str)
                        .unwrap_or("STRING")
                        .to_ascii_uppercase();
                    Ok(Self::Null(sql_type))
                }
                "BOOL" | "BOOLEAN" => {
                    let b = match raw_val {
                        Value::Bool(b) => *b,
                        Value::String(s) => {
                            let trimmed = s.trim();
                            if trimmed.eq_ignore_ascii_case("true") || trimmed == "1" {
                                true
                            } else if trimmed.eq_ignore_ascii_case("false") || trimmed == "0" {
                                false
                            } else {
                                return Err(BigQueryError::InvalidArgument(format!(
                                    "invalid BOOL parameter string: {s:?}"
                                )));
                            }
                        }
                        Value::Number(n) => match n.as_i64() {
                            Some(0) => false,
                            Some(1) => true,
                            _ => {
                                return Err(BigQueryError::InvalidArgument(format!(
                                    "invalid BOOL numeric parameter: {n}"
                                )));
                            }
                        },
                        other => {
                            return Err(BigQueryError::InvalidArgument(format!(
                                "invalid BOOL parameter: {other}"
                            )));
                        }
                    };
                    Ok(Self::Bool(b))
                }
                "INT64" | "INTEGER" => {
                    let i = match raw_val {
                        Value::Number(n) => n.as_i64().ok_or_else(|| {
                            BigQueryError::InvalidArgument(format!("invalid INT64 value: {n}"))
                        })?,
                        Value::String(s) => s.parse::<i64>().map_err(|e| {
                            BigQueryError::InvalidArgument(format!("invalid INT64 string: {e}"))
                        })?,
                        other => {
                            return Err(BigQueryError::InvalidArgument(format!(
                                "invalid INT64 parameter: {other}"
                            )));
                        }
                    };
                    Ok(Self::Int64(i))
                }
                "FLOAT64" | "FLOAT" => {
                    let f = match raw_val {
                        Value::Number(n) => n.as_f64().ok_or_else(|| {
                            BigQueryError::InvalidArgument(format!("invalid FLOAT64 value: {n}"))
                        })?,
                        Value::String(s) => s.parse::<f64>().map_err(|e| {
                            BigQueryError::InvalidArgument(format!("invalid FLOAT64 string: {e}"))
                        })?,
                        other => {
                            return Err(BigQueryError::InvalidArgument(format!(
                                "invalid FLOAT64 parameter: {other}"
                            )));
                        }
                    };
                    Ok(Self::Float64(f))
                }
                "NUMERIC" => Ok(Self::Numeric(value_to_string(raw_val))),
                "BIGNUMERIC" => Ok(Self::BigNumeric(value_to_string(raw_val))),
                "STRING" => Ok(Self::String(value_to_string(raw_val))),
                "BYTES" => {
                    let s = raw_val.as_str().ok_or_else(|| {
                        BigQueryError::InvalidArgument(format!(
                            "invalid BYTES parameter: expected base64 string, got {raw_val}"
                        ))
                    })?;
                    let decoded = BASE64_STD
                        .decode(s)
                        .or_else(|_| BASE64_NO_PAD.decode(s))
                        .map_err(|e| {
                            BigQueryError::InvalidArgument(format!(
                                "invalid base64 BYTES parameter: {e}"
                            ))
                        })?;
                    Ok(Self::Bytes(decoded))
                }
                "DATE" => Ok(Self::Date(value_to_string(raw_val))),
                "TIME" => Ok(Self::Time(value_to_string(raw_val))),
                "DATETIME" => Ok(Self::DateTime(value_to_string(raw_val))),
                "TIMESTAMP" | "TIMESTAMP_MICROS" => match raw_val {
                    Value::Number(n) => {
                        if let Some(i) = n.as_i64() {
                            Ok(Self::TimestampMicros(i))
                        } else if let Some(f) = n.as_f64() {
                            Ok(Self::TimestampMicros((f * 1_000_000.0).round() as i64))
                        } else {
                            Err(BigQueryError::InvalidArgument(
                                "invalid TIMESTAMP number".to_string(),
                            ))
                        }
                    }
                    Value::String(s) => {
                        if let Ok(i) = s.parse::<i64>() {
                            Ok(Self::TimestampMicros(i))
                        } else if let Ok(dt) = chrono::DateTime::parse_from_rfc3339(s) {
                            Ok(Self::TimestampMicros(dt.timestamp_micros()))
                        } else {
                            Ok(Self::DateTime(s.clone()))
                        }
                    }
                    other => Err(BigQueryError::InvalidArgument(format!(
                        "invalid TIMESTAMP parameter: {other}"
                    ))),
                },
                "JSON" => {
                    let s = match raw_val {
                        Value::String(s) => s.clone(),
                        other => serde_json::to_string(other).unwrap_or_default(),
                    };
                    Ok(Self::Json(s))
                }
                "GEOGRAPHY" => Ok(Self::Geography(value_to_string(raw_val))),
                "INTERVAL" => Ok(Self::Interval(value_to_string(raw_val))),
                "RANGE" => {
                    let elem_type = obj
                        .get("elem_type")
                        .or_else(|| obj.get("element_type"))
                        .and_then(Value::as_str)
                        .unwrap_or("DATE")
                        .to_ascii_uppercase();
                    let start = obj.get("start").and_then(|v| {
                        if v.is_null() {
                            None
                        } else {
                            Some(value_to_string(v))
                        }
                    });
                    let end = obj.get("end").and_then(|v| {
                        if v.is_null() {
                            None
                        } else {
                            Some(value_to_string(v))
                        }
                    });
                    Ok(Self::Range {
                        elem_type,
                        start,
                        end,
                    })
                }
                "ARRAY" => {
                    let elem_type = obj
                        .get("elem_type")
                        .or_else(|| obj.get("element_type"))
                        .and_then(Value::as_str)
                        .unwrap_or("STRING")
                        .to_ascii_uppercase();
                    let items = obj
                        .get("values")
                        .or_else(|| obj.get("value"))
                        .and_then(Value::as_array)
                        .cloned()
                        .unwrap_or_default();
                    let mut values = Vec::with_capacity(items.len());
                    for item in &items {
                        values.push(Self::from_json_descriptor(item)?);
                    }
                    Ok(Self::Array { elem_type, values })
                }
                "STRUCT" | "RECORD" => {
                    let mut fields = Vec::new();
                    if let Some(arr) = obj
                        .get("fields")
                        .or_else(|| obj.get("value"))
                        .and_then(Value::as_array)
                    {
                        for item in arr {
                            if let Some(fobj) = item.as_object()
                                && let Some(fname) = fobj.get("name").and_then(Value::as_str)
                            {
                                let fval_raw = fobj.get("value").unwrap_or(item);
                                fields.push((
                                    fname.to_string(),
                                    Self::from_json_descriptor(fval_raw)?,
                                ));
                            }
                        }
                    } else if let Some(map) = obj
                        .get("fields")
                        .or_else(|| obj.get("value"))
                        .and_then(Value::as_object)
                    {
                        for (k, v) in map {
                            fields.push((k.clone(), Self::from_json_descriptor(v)?));
                        }
                    }
                    Ok(Self::Struct { fields })
                }
                other => Ok(Self::String(format!("{other}:{raw_val}"))),
            };
        }

        match val {
            Value::Null => Ok(Self::Null("STRING".to_string())),
            Value::Bool(b) => Ok(Self::Bool(*b)),
            Value::Number(n) => {
                if let Some(i) = n.as_i64() {
                    Ok(Self::Int64(i))
                } else if let Some(f) = n.as_f64() {
                    Ok(Self::Float64(f))
                } else {
                    Ok(Self::Numeric(n.to_string()))
                }
            }
            Value::String(s) => Ok(Self::String(s.clone())),
            Value::Array(arr) => {
                let mut values = Vec::with_capacity(arr.len());
                for item in arr {
                    values.push(Self::from_json_descriptor(item)?);
                }
                let elem_type = values
                    .first()
                    .map(|v| v.sql_type_name().to_string())
                    .unwrap_or_else(|| "STRING".to_string());
                Ok(Self::Array { elem_type, values })
            }
            Value::Object(map) => {
                let mut fields = Vec::with_capacity(map.len());
                for (k, v) in map {
                    fields.push((k.clone(), Self::from_json_descriptor(v)?));
                }
                Ok(Self::Struct { fields })
            }
        }
    }
}

fn value_to_string(v: &Value) -> String {
    match v {
        Value::String(s) => s.clone(),
        Value::Null => String::new(),
        other => other.to_string(),
    }
}

/// Named (`@name`) or positional (`?`) BigQuery query parameter.
#[derive(Debug, Clone, PartialEq)]
pub struct BigQueryQueryParameter {
    pub name: Option<String>,
    pub value: BigQueryParamValue,
}

impl BigQueryQueryParameter {
    /// Construct a named (`@name`) query parameter.
    pub fn named(name: impl Into<String>, value: BigQueryParamValue) -> Self {
        let raw = name.into();
        let cleaned = raw.strip_prefix('@').unwrap_or(&raw).to_string();
        Self {
            name: Some(cleaned),
            value,
        }
    }

    /// Construct a positional (`?`) query parameter.
    pub fn positional(value: BigQueryParamValue) -> Self {
        Self { name: None, value }
    }

    /// Serialize this parameter to the BigQuery REST v2 `QueryParameter` JSON representation.
    pub fn to_rest_json(&self) -> Value {
        let mut obj = Map::with_capacity(3);
        if let Some(ref name) = self.name {
            obj.insert("name".to_string(), Value::String(name.clone()));
        }
        obj.insert(
            "parameterType".to_string(),
            self.value.to_parameter_type_json(),
        );
        obj.insert(
            "parameterValue".to_string(),
            self.value.to_parameter_value_json(),
        );
        Value::Object(obj)
    }
}

fn parse_range_endpoint(endpoint: Option<&Value>) -> Result<Option<String>, BigQueryError> {
    let Some(val) = endpoint else {
        return Ok(None);
    };
    if val.is_null() {
        return Ok(None);
    }
    if let Some(obj) = val.as_object() {
        if obj.is_empty() {
            return Ok(None);
        }
        return match obj.get("value") {
            Some(v) if v.is_null() => Ok(None),
            Some(v) => Ok(Some(value_to_string(v))),
            None => Err(BigQueryError::InvalidArgument(format!(
                "invalid RANGE endpoint object: {val}"
            ))),
        };
    }
    Ok(Some(value_to_string(val)))
}

fn parse_range_literal(raw: &str) -> Result<(Option<String>, Option<String>), BigQueryError> {
    let trimmed = raw.trim();
    let inner = trimmed
        .strip_prefix('[')
        .and_then(|s| s.strip_suffix(')'))
        .ok_or_else(|| {
            BigQueryError::InvalidArgument(format!("invalid RANGE literal string: {raw:?}"))
        })?;
    let (left, right) = inner.split_once(',').ok_or_else(|| {
        BigQueryError::InvalidArgument(format!("invalid RANGE literal string: {raw:?}"))
    })?;
    let parse_bound = |part: &str| {
        let p = part.trim();
        if p.is_empty() || p.eq_ignore_ascii_case("UNBOUNDED") {
            None
        } else {
            Some(p.to_string())
        }
    };
    Ok((parse_bound(left), parse_bound(right)))
}

fn parse_rest_parameter_value(
    param_type: &Value,
    param_value: &Value,
) -> Result<BigQueryParamValue, BigQueryError> {
    let ptype = param_type
        .get("type")
        .and_then(Value::as_str)
        .unwrap_or("STRING")
        .to_ascii_uppercase();

    if param_value.is_null() {
        return Ok(BigQueryParamValue::Null(ptype));
    }

    if let Some(obj) = param_value.as_object()
        && obj.is_empty()
    {
        return Ok(BigQueryParamValue::Null(ptype));
    }

    match ptype.as_str() {
        "ARRAY" => {
            let default_elem = json!({ "type": "STRING" });
            let array_type = param_type.get("arrayType").unwrap_or(&default_elem);
            let elem_type = array_type
                .get("type")
                .and_then(Value::as_str)
                .unwrap_or("STRING")
                .to_ascii_uppercase();
            let raw_items = param_value
                .get("arrayValues")
                .or_else(|| param_value.get("values"))
                .or_else(|| param_value.get("value"));
            let Some(items_val) = raw_items else {
                return Err(BigQueryError::InvalidArgument(format!(
                    "ARRAY parameterValue must contain 'arrayValues': {param_value}"
                )));
            };
            if items_val.is_null() {
                return Ok(BigQueryParamValue::Null("ARRAY".to_string()));
            }
            let items = items_val.as_array().ok_or_else(|| {
                BigQueryError::InvalidArgument(format!(
                    "ARRAY parameterValue.arrayValues must be a JSON array: {items_val}"
                ))
            })?;
            let mut values = Vec::with_capacity(items.len());
            for item in items {
                values.push(parse_rest_parameter_value(array_type, item)?);
            }
            Ok(BigQueryParamValue::Array { elem_type, values })
        }
        "STRUCT" | "RECORD" => {
            let sv_val = param_value
                .get("structValues")
                .or_else(|| param_value.get("fields"))
                .ok_or_else(|| {
                    BigQueryError::InvalidArgument(format!(
                        "STRUCT parameterValue must contain 'structValues': {param_value}"
                    ))
                })?;
            if sv_val.is_null() {
                return Ok(BigQueryParamValue::Null("STRUCT".to_string()));
            }
            let sv_map = sv_val.as_object().ok_or_else(|| {
                BigQueryError::InvalidArgument(format!(
                    "STRUCT parameterValue.structValues must be a JSON object: {sv_val}"
                ))
            })?;
            let mut fields = Vec::new();
            if let Some(struct_types) = param_type.get("structTypes").and_then(Value::as_array) {
                fields.reserve(struct_types.len());
                for st in struct_types {
                    let fname = st.get("name").and_then(Value::as_str).ok_or_else(|| {
                        BigQueryError::InvalidArgument(format!(
                            "STRUCT structTypes entry missing 'name': {st}"
                        ))
                    })?;
                    let raw_ftype = st.get("type").unwrap_or(&Value::Null);
                    let owned_ftype;
                    let ftype = if let Some(s) = raw_ftype.as_str() {
                        owned_ftype = json!({ "type": s });
                        &owned_ftype
                    } else {
                        raw_ftype
                    };
                    let fval = sv_map.get(fname).unwrap_or(&Value::Null);
                    fields.push((fname.to_string(), parse_rest_parameter_value(ftype, fval)?));
                }
            } else {
                fields.reserve(sv_map.len());
                for (fname, fval) in sv_map {
                    let parsed = if fval
                        .as_object()
                        .is_some_and(|m| m.contains_key("value") || m.is_empty())
                    {
                        parse_rest_parameter_value(&json!({ "type": "STRING" }), fval)?
                    } else {
                        BigQueryParamValue::from_json_descriptor(fval)?
                    };
                    fields.push((fname.clone(), parsed));
                }
            }
            Ok(BigQueryParamValue::Struct { fields })
        }
        "RANGE" => {
            let elem_type = param_type
                .get("rangeElementType")
                .and_then(|t| t.get("type"))
                .and_then(Value::as_str)
                .unwrap_or("DATE")
                .to_ascii_uppercase();
            if let Some(rv) = param_value.get("rangeValue") {
                if rv.is_null() {
                    return Ok(BigQueryParamValue::Null("RANGE".to_string()));
                }
                let rv_obj = rv.as_object().ok_or_else(|| {
                    BigQueryError::InvalidArgument(format!(
                        "RANGE parameterValue.rangeValue must be a JSON object: {rv}"
                    ))
                })?;
                let start = parse_range_endpoint(rv_obj.get("start"))?;
                let end = parse_range_endpoint(rv_obj.get("end"))?;
                Ok(BigQueryParamValue::Range {
                    elem_type,
                    start,
                    end,
                })
            } else if let Some(raw) = param_value.get("value").and_then(Value::as_str) {
                let (start, end) = parse_range_literal(raw)?;
                Ok(BigQueryParamValue::Range {
                    elem_type,
                    start,
                    end,
                })
            } else {
                Err(BigQueryError::InvalidArgument(format!(
                    "RANGE parameterValue must contain 'rangeValue' or 'value': {param_value}"
                )))
            }
        }
        _ => {
            if let Some(v) = param_value.get("value") {
                if v.is_null() {
                    Ok(BigQueryParamValue::Null(ptype))
                } else {
                    BigQueryParamValue::from_json_descriptor(&json!({
                        "type": ptype,
                        "value": v
                    }))
                }
            } else {
                Ok(BigQueryParamValue::Null(ptype))
            }
        }
    }
}

/// Parse a JSON string of query parameters into `Vec<BigQueryQueryParameter>`.
pub fn parse_query_parameters_json(
    params_json: Option<&str>,
) -> Result<Vec<BigQueryQueryParameter>, BigQueryError> {
    let Some(raw) = params_json else {
        return Ok(Vec::new());
    };
    let trimmed = raw.trim();
    if trimmed.is_empty() || trimmed == "null" || trimmed == "[]" || trimmed == "{}" {
        return Ok(Vec::new());
    }
    let parsed: Value = serde_json::from_str(trimmed)
        .map_err(|e| BigQueryError::InvalidArgument(format!("invalid params_json: {e}")))?;

    match parsed {
        Value::Array(items) => {
            let mut out = Vec::with_capacity(items.len());
            for item in &items {
                if let Some(obj) = item.as_object()
                    && (obj.contains_key("parameterType") || obj.contains_key("parameterValue"))
                {
                    let name = obj
                        .get("name")
                        .and_then(Value::as_str)
                        .map(|s| s.strip_prefix('@').unwrap_or(s).to_string());
                    let ptype_obj = obj.get("parameterType").unwrap_or(&Value::Null);
                    let pval = obj.get("parameterValue").unwrap_or(&Value::Null);
                    let val = parse_rest_parameter_value(ptype_obj, pval)?;
                    out.push(BigQueryQueryParameter { name, value: val });
                } else if let Some(obj) = item.as_object()
                    && obj.contains_key("type")
                {
                    let name = obj
                        .get("name")
                        .and_then(Value::as_str)
                        .map(|s| s.strip_prefix('@').unwrap_or(s).to_string());
                    let val = BigQueryParamValue::from_json_descriptor(item)?;
                    out.push(BigQueryQueryParameter { name, value: val });
                } else {
                    let val = BigQueryParamValue::from_json_descriptor(item)?;
                    out.push(BigQueryQueryParameter::positional(val));
                }
            }
            Ok(out)
        }
        Value::Object(map) => {
            let mut out = Vec::with_capacity(map.len());
            for (k, v) in &map {
                let val = if let Some(obj) = v.as_object()
                    && (obj.contains_key("parameterType") || obj.contains_key("parameterValue"))
                {
                    let ptype_obj = obj.get("parameterType").unwrap_or(&Value::Null);
                    let pval = obj.get("parameterValue").unwrap_or(&Value::Null);
                    parse_rest_parameter_value(ptype_obj, pval)?
                } else {
                    BigQueryParamValue::from_json_descriptor(v)?
                };
                out.push(BigQueryQueryParameter::named(k.clone(), val));
            }
            Ok(out)
        }
        other => Err(BigQueryError::InvalidArgument(format!(
            "params_json must be a JSON array or object, got: {other}"
        ))),
    }
}

/// Decoded cell value from a BigQuery REST v2 result row.
#[derive(Debug, Clone, PartialEq)]
pub enum BigQueryCellValue {
    Null,
    Bool(bool),
    Int64(i64),
    Float64(f64),
    String(String),
    Bytes(Vec<u8>),
    Json(String),
    Array(Vec<BigQueryCellValue>),
    Struct(Vec<(String, BigQueryCellValue)>),
}

/// Column schema descriptor returned by BigQuery REST v2.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BigQueryFieldSchema {
    pub name: String,
    pub field_type: String,
    pub mode: String,
    pub fields: Vec<BigQueryFieldSchema>,
}

impl BigQueryFieldSchema {
    pub fn from_rest_json(val: &Value) -> Option<Self> {
        let obj = val.as_object()?;
        let name = obj.get("name")?.as_str()?.to_string();
        let field_type = obj
            .get("type")
            .and_then(Value::as_str)
            .unwrap_or("STRING")
            .to_ascii_uppercase();
        let mode = obj
            .get("mode")
            .and_then(Value::as_str)
            .unwrap_or("NULLABLE")
            .to_ascii_uppercase();
        let fields = obj
            .get("fields")
            .and_then(Value::as_array)
            .map(|arr| {
                arr.iter()
                    .filter_map(Self::from_rest_json)
                    .collect::<Vec<_>>()
            })
            .unwrap_or_default();
        Some(Self {
            name,
            field_type,
            mode,
            fields,
        })
    }

    pub fn to_rest_json(&self) -> Value {
        let mut obj = Map::with_capacity(4);
        obj.insert("name".to_string(), Value::String(self.name.clone()));
        obj.insert("type".to_string(), Value::String(self.field_type.clone()));
        obj.insert("mode".to_string(), Value::String(self.mode.clone()));
        if !self.fields.is_empty() {
            obj.insert(
                "fields".to_string(),
                Value::Array(self.fields.iter().map(Self::to_rest_json).collect()),
            );
        }
        Value::Object(obj)
    }
}

/// Decoded result set and FinOps telemetry from a BigQuery query execution.
#[derive(Debug, Clone)]
pub struct BigQueryQueryResult {
    pub columns: Vec<String>,
    pub schema: Vec<BigQueryFieldSchema>,
    pub rows: Vec<Vec<BigQueryCellValue>>,
    pub total_rows: u64,
    pub total_bytes_processed: i64,
    pub total_bytes_billed: i64,
    pub slot_ms: i64,
    pub cache_hit: bool,
    pub job_id: Option<String>,
    pub session_id: Option<String>,
    pub num_dml_affected_rows: Option<i64>,
}

/// Result of a BigQuery `dryRun: true` cost-estimation request.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BigQueryDryRunResult {
    pub total_bytes_processed: i64,
    pub total_bytes_billed: i64,
    pub cache_hit: bool,
    pub referenced_tables: Vec<String>,
    pub schema: Vec<BigQueryFieldSchema>,
}

/// Result of a Storage Write API v1 `append_arrow_stream` operation.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BigQueryAppendResult {
    pub appended_rows: u64,
    pub write_stream: String,
}

/// Per-row error returned inside `AppendRowsResponse.row_errors`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BigQueryRowError {
    pub index: i64,
    pub code: i32,
    pub message: String,
}

/// Retry and backoff policy for resuming a BigQuery Storage Read stream on transient gRPC errors.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BigQueryReadResumePolicy {
    pub max_retries_per_stream: usize,
    pub initial_backoff: Duration,
    pub max_backoff: Duration,
}

impl Default for BigQueryReadResumePolicy {
    fn default() -> Self {
        Self {
            max_retries_per_stream: 3,
            initial_backoff: Duration::from_millis(100),
            max_backoff: Duration::from_secs(2),
        }
    }
}

/// Options for streaming a BigQuery table over Storage Read API v1 via
/// [`crate::client::BigQueryClient::read_table_stream`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BigQueryReadStreamOptions {
    pub selected_fields: Vec<String>,
    pub row_restriction: Option<String>,
    pub max_streams: i32,
    pub compression: BigQueryArrowCompression,
    pub snapshot_time_unix_micros: Option<i64>,
    pub channel_capacity: usize,
    pub resume_policy: BigQueryReadResumePolicy,
}

impl Default for BigQueryReadStreamOptions {
    fn default() -> Self {
        Self {
            selected_fields: Vec::new(),
            row_restriction: None,
            max_streams: 4,
            compression: BigQueryArrowCompression::Lz4Frame,
            snapshot_time_unix_micros: None,
            channel_capacity: 8,
            resume_policy: BigQueryReadResumePolicy::default(),
        }
    }
}

/// Reference to the destination table produced by a completed BigQuery query job.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DestinationTableRef {
    pub project_id: String,
    pub dataset_id: String,
    pub table_id: String,
    pub job_id: Option<String>,
    pub location: Option<String>,
}

impl DestinationTableRef {
    /// Return the canonical Storage Read/Write resource path for this destination table.
    pub fn table_resource(&self) -> String {
        format!(
            "projects/{}/datasets/{}/tables/{}",
            self.project_id, self.dataset_id, self.table_id
        )
    }
}

/// Result returned by BigQuery REST v2 `jobs.cancel`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BigQueryCancelJobResult {
    pub project_id: String,
    pub job_id: String,
    pub location: Option<String>,
    pub state: String,
}

/// Extract a [`DestinationTableRef`] from a BigQuery REST v2 `Job` JSON payload
/// (`configuration.query.destinationTable` and `jobReference`).
pub fn extract_destination_table_ref(resp: &Value) -> Result<DestinationTableRef, BigQueryError> {
    let dest = resp
        .get("configuration")
        .and_then(|c| c.get("query"))
        .and_then(|q| q.get("destinationTable"))
        .ok_or_else(|| {
            BigQueryError::InvalidArgument(
                "BigQuery job response is missing configuration.query.destinationTable".to_string(),
            )
        })?;
    let required_field = |key: &str| -> Result<String, BigQueryError> {
        dest.get(key)
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(str::to_string)
            .ok_or_else(|| {
                BigQueryError::InvalidArgument(format!(
                    "BigQuery destinationTable is missing non-empty '{key}'"
                ))
            })
    };
    let project_id = required_field("projectId")?;
    let dataset_id = required_field("datasetId")?;
    let table_id = required_field("tableId")?;
    let job_ref = resp.get("jobReference");
    let job_id = job_ref
        .and_then(|jr| jr.get("jobId"))
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_string);
    let location = job_ref
        .and_then(|jr| jr.get("location"))
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_string);
    Ok(DestinationTableRef {
        project_id,
        dataset_id,
        table_id,
        job_id,
        location,
    })
}

/// Per-query execution options for [`crate::client::BigQueryClient::query_with_options`].
#[derive(Debug, Clone, Default)]
pub struct BigQueryQueryOptions {
    pub session_id: Option<String>,
    pub create_session: bool,
    pub dry_run: bool,
    pub destination_table: Option<String>,
    pub write_disposition: Option<String>,
    pub maximum_bytes_billed: Option<i64>,
    pub job_timeout_ms: Option<u64>,
    pub priority: Option<String>,
    pub labels: HashMap<String, String>,
    pub max_results: Option<u32>,
}

/// Arrow compression codec for BigQuery Storage Read API v1.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(i32)]
pub enum BigQueryArrowCompression {
    Unspecified = 0,
    Lz4Frame = 1,
    Zstd = 2,
}

impl BigQueryArrowCompression {
    /// Parse an optional compression codec name (`LZ4_FRAME`, `ZSTD`, `UNSPECIFIED`).
    pub fn from_str_opt(val: Option<&str>) -> Result<Self, BigQueryError> {
        match val.unwrap_or("").trim().to_ascii_uppercase().as_str() {
            "LZ4_FRAME" | "LZ4" => Ok(Self::Lz4Frame),
            "ZSTD" => Ok(Self::Zstd),
            "UNSPECIFIED" | "NONE" | "" => Ok(Self::Unspecified),
            other => Err(BigQueryError::InvalidArgument(format!(
                "unsupported BigQuery Arrow compression codec: {other}"
            ))),
        }
    }
}

/// Write stream mode for BigQuery Storage Write API v1.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BigQueryWriteMode {
    Default,
    Committed,
    Pending,
    Buffered,
}

impl BigQueryWriteMode {
    pub fn from_str_mode(mode: &str) -> Result<Self, BigQueryError> {
        match mode.trim().to_ascii_uppercase().as_str() {
            "_DEFAULT" | "DEFAULT" | "" => Ok(Self::Default),
            "COMMITTED" => Ok(Self::Committed),
            "PENDING" => Ok(Self::Pending),
            "BUFFERED" => Ok(Self::Buffered),
            other => Err(BigQueryError::InvalidArgument(format!(
                "unsupported BigQuery Storage Write mode `{other}` (expected _default, COMMITTED, PENDING, or BUFFERED)"
            ))),
        }
    }
}

/// Split a BigQuery table reference into `[project, dataset, table]`, `[dataset, table]`, or `[table]`,
/// preserving domain-scoped Google Cloud project IDs (`google.com:my-project`) and legacy `:` separators.
pub fn split_bigquery_table_parts(raw: &str) -> Vec<String> {
    let cleaned = raw.trim().replace('`', "");
    if cleaned.is_empty() {
        return Vec::new();
    }
    if let Some((first, rest)) = cleaned.split_once(':') {
        if first.contains('.') {
            if let Some((proj_slug, ds_and_table)) = rest.split_once(':') {
                let mut parts = vec![format!("{first}:{proj_slug}")];
                parts.extend(
                    ds_and_table
                        .split('.')
                        .filter(|s| !s.is_empty())
                        .map(str::to_string),
                );
                return parts;
            }
            let mut dot_iter = rest.split('.').filter(|s| !s.is_empty());
            if let Some(proj_slug) = dot_iter.next() {
                let mut parts = vec![format!("{first}:{proj_slug}")];
                parts.extend(dot_iter.map(str::to_string));
                return parts;
            }
            return vec![cleaned];
        }
        let mut parts = vec![first.to_string()];
        parts.extend(
            rest.split('.')
                .filter(|s| !s.is_empty())
                .map(str::to_string),
        );
        return parts;
    }
    cleaned
        .split('.')
        .filter(|s| !s.is_empty())
        .map(str::to_string)
        .collect()
}

pub(crate) fn rest_error_details(error: &Value) -> (Option<String>, Option<String>) {
    let canonical_status = error
        .get("status")
        .and_then(Value::as_str)
        .filter(|s| !s.is_empty())
        .map(str::to_string);
    let reason = error
        .get("errors")
        .and_then(Value::as_array)
        .and_then(|arr| arr.first())
        .and_then(|first| first.get("reason"))
        .and_then(Value::as_str)
        .filter(|s| !s.is_empty())
        .map(str::to_string);
    (canonical_status, reason)
}

pub(crate) fn check_rest_error(resp: &Value) -> Result<(), BigQueryError> {
    if let Some(err) = resp.get("error") {
        let code = err.get("code").and_then(Value::as_u64).unwrap_or(500) as u16;
        let msg = err
            .get("message")
            .and_then(Value::as_str)
            .unwrap_or("unknown BigQuery error")
            .to_string();
        let (canonical_status, reason) = rest_error_details(err);
        return Err(BigQueryError::Api {
            status: code,
            message: msg,
            reason,
            canonical_status,
        });
    }
    if let Some(status) = resp.get("status")
        && let Some(err_res) = status.get("errorResult")
    {
        let msg = err_res
            .get("message")
            .and_then(Value::as_str)
            .unwrap_or("BigQuery job failed")
            .to_string();
        let reason = err_res
            .get("reason")
            .and_then(Value::as_str)
            .filter(|s| !s.is_empty())
            .map(str::to_string);
        return Err(BigQueryError::Api {
            status: 400,
            message: msg,
            reason,
            canonical_status: None,
        });
    }
    Ok(())
}

pub(crate) fn parse_json_i64(val: &Value) -> Option<i64> {
    match val {
        Value::Number(n) => n.as_i64(),
        Value::String(s) => s.parse::<i64>().ok(),
        _ => None,
    }
}

pub(crate) fn parse_json_u64(val: &Value) -> Option<u64> {
    match val {
        Value::Number(n) => n.as_u64(),
        Value::String(s) => s.parse::<u64>().ok(),
        _ => None,
    }
}

pub(crate) fn decode_single_query_response(
    resp: &Value,
) -> Result<BigQueryQueryResult, BigQueryError> {
    let schema: Vec<BigQueryFieldSchema> = resp
        .get("schema")
        .and_then(|s| s.get("fields"))
        .and_then(Value::as_array)
        .map(|arr| {
            arr.iter()
                .filter_map(BigQueryFieldSchema::from_rest_json)
                .collect()
        })
        .unwrap_or_default();

    let columns: Vec<String> = schema.iter().map(|f| f.name.clone()).collect();
    let mut rows = Vec::new();
    if let Some(raw_rows) = resp.get("rows").and_then(Value::as_array) {
        rows.reserve(raw_rows.len());
        for raw_row in raw_rows {
            rows.push(decode_table_row(raw_row, &schema)?);
        }
    }

    let stats = resp.get("statistics");
    let query_stats = stats.and_then(|s| s.get("query"));

    let total_rows = resp
        .get("totalRows")
        .and_then(parse_json_u64)
        .unwrap_or(rows.len() as u64);
    let total_bytes_processed = resp
        .get("totalBytesProcessed")
        .or_else(|| query_stats.and_then(|q| q.get("totalBytesProcessed")))
        .or_else(|| stats.and_then(|s| s.get("totalBytesProcessed")))
        .and_then(parse_json_i64)
        .unwrap_or(0);
    let total_bytes_billed = resp
        .get("totalBytesBilled")
        .or_else(|| query_stats.and_then(|q| q.get("totalBytesBilled")))
        .and_then(parse_json_i64)
        .unwrap_or(total_bytes_processed);
    let slot_ms = resp
        .get("totalSlotMs")
        .or_else(|| query_stats.and_then(|q| q.get("totalSlotMs")))
        .or_else(|| stats.and_then(|s| s.get("totalSlotMs")))
        .and_then(parse_json_i64)
        .unwrap_or(0);
    let cache_hit = resp
        .get("cacheHit")
        .or_else(|| query_stats.and_then(|q| q.get("cacheHit")))
        .and_then(Value::as_bool)
        .unwrap_or(false);
    let job_id = resp
        .get("jobReference")
        .and_then(|jr| jr.get("jobId"))
        .and_then(Value::as_str)
        .map(str::to_string);
    let session_id = resp
        .get("sessionInfo")
        .or_else(|| stats.and_then(|s| s.get("sessionInfo")))
        .and_then(|si| si.get("sessionId"))
        .and_then(Value::as_str)
        .map(str::to_string);
    let num_dml_affected_rows = resp
        .get("numDmlAffectedRows")
        .or_else(|| query_stats.and_then(|q| q.get("numDmlAffectedRows")))
        .and_then(parse_json_i64);

    Ok(BigQueryQueryResult {
        columns,
        schema,
        rows,
        total_rows,
        total_bytes_processed,
        total_bytes_billed,
        slot_ms,
        cache_hit,
        job_id,
        session_id,
        num_dml_affected_rows,
    })
}

pub(crate) fn decode_table_row(
    row_val: &Value,
    schema: &[BigQueryFieldSchema],
) -> Result<Vec<BigQueryCellValue>, BigQueryError> {
    let Some(cells) = row_val.get("f").and_then(Value::as_array) else {
        return Ok(Vec::new());
    };
    let mut decoded = Vec::with_capacity(cells.len());
    for (idx, cell) in cells.iter().enumerate() {
        let v = cell.get("v").unwrap_or(&Value::Null);
        if let Some(field_schema) = schema.get(idx) {
            decoded.push(decode_cell_value(v, field_schema)?);
        } else {
            decoded.push(decode_untyped_cell(v)?);
        }
    }
    Ok(decoded)
}

pub(crate) fn decode_cell_value(
    v: &Value,
    field: &BigQueryFieldSchema,
) -> Result<BigQueryCellValue, BigQueryError> {
    if field.mode.eq_ignore_ascii_case("REPEATED") {
        if v.is_null() {
            return Ok(BigQueryCellValue::Array(Vec::new()));
        }
        let arr = v.as_array().ok_or_else(|| {
            BigQueryError::InvalidArgument(format!(
                "expected JSON array for REPEATED field '{}', got: {v}",
                field.name
            ))
        })?;
        let mut scalar_field = field.clone();
        scalar_field.mode = "NULLABLE".to_string();
        let mut items = Vec::with_capacity(arr.len());
        for item in arr {
            let inner = item.get("v").unwrap_or(item);
            items.push(decode_cell_value(inner, &scalar_field)?);
        }
        return Ok(BigQueryCellValue::Array(items));
    }

    if v.is_null() {
        return Ok(BigQueryCellValue::Null);
    }

    match field.field_type.as_str() {
        "RECORD" | "STRUCT" => {
            let mut fields_out = Vec::with_capacity(field.fields.len());
            if let Some(sub_cells) = v.get("f").and_then(Value::as_array) {
                for (idx, sub_field) in field.fields.iter().enumerate() {
                    let sub_v = sub_cells
                        .get(idx)
                        .and_then(|c| c.get("v"))
                        .unwrap_or(&Value::Null);
                    fields_out.push((sub_field.name.clone(), decode_cell_value(sub_v, sub_field)?));
                }
                Ok(BigQueryCellValue::Struct(fields_out))
            } else if let Some(obj) = v.as_object() {
                for sub_field in &field.fields {
                    let sub_v = obj.get(&sub_field.name).unwrap_or(&Value::Null);
                    fields_out.push((sub_field.name.clone(), decode_cell_value(sub_v, sub_field)?));
                }
                Ok(BigQueryCellValue::Struct(fields_out))
            } else {
                Err(BigQueryError::InvalidArgument(format!(
                    "expected STRUCT/RECORD object for field '{}', got: {v}",
                    field.name
                )))
            }
        }
        "BOOL" | "BOOLEAN" => match v {
            Value::Bool(b) => Ok(BigQueryCellValue::Bool(*b)),
            Value::String(s) => {
                let trimmed = s.trim();
                if trimmed.eq_ignore_ascii_case("true") || trimmed == "1" {
                    Ok(BigQueryCellValue::Bool(true))
                } else if trimmed.eq_ignore_ascii_case("false") || trimmed == "0" {
                    Ok(BigQueryCellValue::Bool(false))
                } else {
                    Err(BigQueryError::InvalidArgument(format!(
                        "invalid BOOL cell value for field '{}': {s:?}",
                        field.name
                    )))
                }
            }
            Value::Number(n) => match n.as_i64() {
                Some(0) => Ok(BigQueryCellValue::Bool(false)),
                Some(1) => Ok(BigQueryCellValue::Bool(true)),
                _ => Err(BigQueryError::InvalidArgument(format!(
                    "invalid BOOL numeric cell value for field '{}': {n}",
                    field.name
                ))),
            },
            other => Err(BigQueryError::InvalidArgument(format!(
                "invalid BOOL cell value for field '{}': {other}",
                field.name
            ))),
        },
        "INT64" | "INTEGER" => match v {
            Value::Number(n) => n.as_i64().map(BigQueryCellValue::Int64).ok_or_else(|| {
                BigQueryError::InvalidArgument(format!(
                    "invalid INT64 numeric cell value for field '{}': {n}",
                    field.name
                ))
            }),
            Value::String(s) => s
                .trim()
                .parse::<i64>()
                .map(BigQueryCellValue::Int64)
                .map_err(|e| {
                    BigQueryError::InvalidArgument(format!(
                        "invalid INT64 cell value for field '{}' ({s:?}): {e}",
                        field.name
                    ))
                }),
            other => Err(BigQueryError::InvalidArgument(format!(
                "invalid INT64 cell value for field '{}': {other}",
                field.name
            ))),
        },
        "FLOAT64" | "FLOAT" => match v {
            Value::Number(n) => n.as_f64().map(BigQueryCellValue::Float64).ok_or_else(|| {
                BigQueryError::InvalidArgument(format!(
                    "invalid FLOAT64 numeric cell value for field '{}': {n}",
                    field.name
                ))
            }),
            Value::String(s) => s
                .trim()
                .parse::<f64>()
                .map(BigQueryCellValue::Float64)
                .map_err(|e| {
                    BigQueryError::InvalidArgument(format!(
                        "invalid FLOAT64 cell value for field '{}' ({s:?}): {e}",
                        field.name
                    ))
                }),
            other => Err(BigQueryError::InvalidArgument(format!(
                "invalid FLOAT64 cell value for field '{}': {other}",
                field.name
            ))),
        },
        "BYTES" => {
            let raw = v.as_str().ok_or_else(|| {
                BigQueryError::InvalidArgument(format!(
                    "invalid BYTES cell value for field '{}': expected base64 string, got {v}",
                    field.name
                ))
            })?;
            let bytes = BASE64_STD
                .decode(raw)
                .or_else(|_| BASE64_NO_PAD.decode(raw))
                .map_err(|e| {
                    BigQueryError::InvalidArgument(format!(
                        "invalid base64 BYTES cell value for field '{}': {e}",
                        field.name
                    ))
                })?;
            Ok(BigQueryCellValue::Bytes(bytes))
        }
        "TIMESTAMP" => match v {
            Value::Number(n) => {
                if let Some(i) = n.as_i64() {
                    Ok(BigQueryCellValue::Int64(i))
                } else if let Some(f) = n.as_f64().filter(|f| f.is_finite()) {
                    let micros = (f * 1_000_000.0).round();
                    if !micros.is_finite()
                        || micros < i64::MIN as f64
                        || micros >= (i64::MAX as f64)
                    {
                        return Err(BigQueryError::InvalidArgument(format!(
                            "TIMESTAMP value out of range for field '{}': {n}",
                            field.name
                        )));
                    }
                    Ok(BigQueryCellValue::Int64(micros as i64))
                } else {
                    Err(BigQueryError::InvalidArgument(format!(
                        "invalid numeric TIMESTAMP cell value for field '{}': {n}",
                        field.name
                    )))
                }
            }
            Value::String(s) => {
                if let Ok(i) = s.parse::<i64>() {
                    Ok(BigQueryCellValue::Int64(i))
                } else if let Ok(f) = s.parse::<f64>() {
                    if !f.is_finite() {
                        return Err(BigQueryError::InvalidArgument(format!(
                            "non-finite TIMESTAMP cell value for field '{}': {s}",
                            field.name
                        )));
                    }
                    let micros = (f * 1_000_000.0).round();
                    if !micros.is_finite()
                        || micros < i64::MIN as f64
                        || micros >= (i64::MAX as f64)
                    {
                        return Err(BigQueryError::InvalidArgument(format!(
                            "TIMESTAMP value out of range for field '{}': {s}",
                            field.name
                        )));
                    }
                    Ok(BigQueryCellValue::Int64(micros as i64))
                } else if chrono::DateTime::parse_from_rfc3339(s).is_ok() {
                    Ok(BigQueryCellValue::String(s.clone()))
                } else {
                    Err(BigQueryError::InvalidArgument(format!(
                        "invalid TIMESTAMP cell value for field '{}': {s}",
                        field.name
                    )))
                }
            }
            other => Err(BigQueryError::InvalidArgument(format!(
                "invalid TIMESTAMP cell value for field '{}': {other}",
                field.name
            ))),
        },
        "JSON" => Ok(match v {
            Value::String(s) => BigQueryCellValue::Json(s.clone()),
            other => BigQueryCellValue::Json(serde_json::to_string(other).unwrap_or_default()),
        }),
        _ => Ok(BigQueryCellValue::String(value_to_string(v))),
    }
}

pub(crate) fn decode_untyped_cell(v: &Value) -> Result<BigQueryCellValue, BigQueryError> {
    match v {
        Value::Null => Ok(BigQueryCellValue::Null),
        Value::Bool(b) => Ok(BigQueryCellValue::Bool(*b)),
        Value::Number(n) => {
            if let Some(i) = n.as_i64() {
                Ok(BigQueryCellValue::Int64(i))
            } else if let Some(f) = n.as_f64().filter(|f| f.is_finite()) {
                Ok(BigQueryCellValue::Float64(f))
            } else {
                Err(BigQueryError::InvalidArgument(format!(
                    "unrepresentable untyped numeric cell value: {n}"
                )))
            }
        }
        Value::String(s) => Ok(BigQueryCellValue::String(s.clone())),
        Value::Array(arr) => Ok(BigQueryCellValue::Array(
            arr.iter()
                .map(decode_untyped_cell)
                .collect::<Result<Vec<_>, _>>()?,
        )),
        Value::Object(map) => Ok(BigQueryCellValue::Struct(
            map.iter()
                .map(|(k, val)| Ok((k.clone(), decode_untyped_cell(val)?)))
                .collect::<Result<Vec<_>, BigQueryError>>()?,
        )),
    }
}

/// Return `true` when `sql` requires promotion from `jobs.query` to `jobs.insert`.
pub fn requires_jobs_insert_sql(sql: &str) -> bool {
    let trimmed = strip_leading_sql_comments(sql).trim();
    let upper = trimmed.to_ascii_uppercase();
    if upper.starts_with("EXPORT DATA")
        || upper.starts_with("LOAD DATA")
        || upper.starts_with("DECLARE ")
        || upper.starts_with("CREATE TEMP ")
        || upper.starts_with("CREATE TEMPORARY ")
    {
        return true;
    }
    if let Some(rest) = upper.strip_prefix("BEGIN TRANSACTION")
        && rest
            .chars()
            .next()
            .is_none_or(|c| c.is_whitespace() || c == ';')
    {
        if let Some((_, after_semi)) = rest.split_once(';') {
            return !after_semi.trim().is_empty();
        }
        return false;
    }
    upper.starts_with("BEGIN")
        && upper != "BEGIN"
        && upper != "BEGIN;"
        && upper.contains(';')
        && (upper.ends_with("END") || upper.ends_with("END;"))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn split_bigquery_table_parts_handles_domain_scoped_projects() {
        assert_eq!(
            split_bigquery_table_parts("`google.com:analytics-prod.events.clicks`"),
            vec!["google.com:analytics-prod", "events", "clicks"]
        );
        assert_eq!(
            split_bigquery_table_parts("my-proj:ds.tbl"),
            vec!["my-proj", "ds", "tbl"]
        );
    }

    #[test]
    fn requires_jobs_insert_sql_ignores_leading_comments() {
        assert!(requires_jobs_insert_sql(
            "/* trace */ -- line\nEXPORT DATA OPTIONS(uri='gs://b/p*') AS SELECT 1"
        ));
        assert!(!requires_jobs_insert_sql("SELECT 1"));
        assert!(!requires_jobs_insert_sql("BEGIN TRANSACTION"));
        assert!(!requires_jobs_insert_sql("BEGIN TRANSACTION;"));
        assert!(requires_jobs_insert_sql(
            "BEGIN TRANSACTION; INSERT INTO ds.t VALUES (1); COMMIT TRANSACTION;"
        ));
        assert!(requires_jobs_insert_sql(
            "BEGIN DECLARE x INT64 DEFAULT 1; SELECT x; END;"
        ));
    }

    #[test]
    fn arrow_compression_from_str_opt_rejects_unknown_codec() {
        assert_eq!(
            BigQueryArrowCompression::from_str_opt(Some("LZ4_FRAME")).unwrap(),
            BigQueryArrowCompression::Lz4Frame
        );
        assert_eq!(
            BigQueryArrowCompression::from_str_opt(Some("zstd")).unwrap(),
            BigQueryArrowCompression::Zstd
        );
        assert_eq!(
            BigQueryArrowCompression::from_str_opt(None).unwrap(),
            BigQueryArrowCompression::Unspecified
        );
        let err = BigQueryArrowCompression::from_str_opt(Some("SNAPPY")).unwrap_err();
        assert!(matches!(err, BigQueryError::InvalidArgument(_)));
    }

    #[test]
    fn decode_cell_value_rejects_malformed_scalar_cells() {
        let bool_field = BigQueryFieldSchema {
            name: "flag".to_string(),
            field_type: "BOOL".to_string(),
            mode: "NULLABLE".to_string(),
            fields: vec![],
        };
        assert_eq!(
            decode_cell_value(&json!("true"), &bool_field).unwrap(),
            BigQueryCellValue::Bool(true)
        );
        assert_eq!(
            decode_cell_value(&json!("0"), &bool_field).unwrap(),
            BigQueryCellValue::Bool(false)
        );
        assert!(matches!(
            decode_cell_value(&json!("maybe"), &bool_field),
            Err(BigQueryError::InvalidArgument(_))
        ));
        assert!(matches!(
            decode_cell_value(&json!([]), &bool_field),
            Err(BigQueryError::InvalidArgument(_))
        ));

        let int_field = BigQueryFieldSchema {
            name: "cnt".to_string(),
            field_type: "INT64".to_string(),
            mode: "NULLABLE".to_string(),
            fields: vec![],
        };
        assert_eq!(
            decode_cell_value(&json!("42"), &int_field).unwrap(),
            BigQueryCellValue::Int64(42)
        );
        assert!(matches!(
            decode_cell_value(&json!("not-an-int"), &int_field),
            Err(BigQueryError::InvalidArgument(_))
        ));

        let float_field = BigQueryFieldSchema {
            name: "score".to_string(),
            field_type: "FLOAT64".to_string(),
            mode: "NULLABLE".to_string(),
            fields: vec![],
        };
        assert_eq!(
            decode_cell_value(&json!("3.5"), &float_field).unwrap(),
            BigQueryCellValue::Float64(3.5)
        );
        assert!(
            decode_cell_value(&json!("NaN"), &float_field)
                .unwrap()
                .eq(&BigQueryCellValue::Float64(f64::NAN))
                || matches!(
                    decode_cell_value(&json!("NaN"), &float_field).unwrap(),
                    BigQueryCellValue::Float64(v) if v.is_nan()
                )
        );
        assert!(matches!(
            decode_cell_value(&json!("not-a-float"), &float_field),
            Err(BigQueryError::InvalidArgument(_))
        ));

        let bytes_field = BigQueryFieldSchema {
            name: "raw".to_string(),
            field_type: "BYTES".to_string(),
            mode: "NULLABLE".to_string(),
            fields: vec![],
        };
        assert_eq!(
            decode_cell_value(&json!("aGVsbG8="), &bytes_field).unwrap(),
            BigQueryCellValue::Bytes(b"hello".to_vec())
        );
        assert!(matches!(
            decode_cell_value(&json!("!not_valid_base64!"), &bytes_field),
            Err(BigQueryError::InvalidArgument(_))
        ));
    }

    #[test]
    fn parse_query_parameters_json_preserves_nested_rest_descriptors() {
        let rest_params = json!([
            {
                "name": "@ids",
                "parameterType": {
                    "type": "ARRAY",
                    "arrayType": { "type": "INT64" }
                },
                "parameterValue": {
                    "arrayValues": [{ "value": "1" }, { "value": "2" }]
                }
            },
            {
                "name": "meta",
                "parameterType": {
                    "type": "STRUCT",
                    "structTypes": [
                        { "name": "score", "type": { "type": "FLOAT64" } },
                        {
                            "name": "tags",
                            "type": {
                                "type": "ARRAY",
                                "arrayType": { "type": "STRING" }
                            }
                        }
                    ]
                },
                "parameterValue": {
                    "structValues": {
                        "score": { "value": "98.5" },
                        "tags": { "arrayValues": [{ "value": "a" }, { "value": "b" }] }
                    }
                }
            },
            {
                "name": "window",
                "parameterType": {
                    "type": "RANGE",
                    "rangeElementType": { "type": "DATE" }
                },
                "parameterValue": {
                    "rangeValue": {
                        "start": { "value": "2025-01-01" },
                        "end": {}
                    }
                }
            }
        ]);

        let parsed = parse_query_parameters_json(Some(&rest_params.to_string())).unwrap();
        assert_eq!(parsed.len(), 3);
        assert_eq!(parsed[0].name.as_deref(), Some("ids"));
        assert_eq!(
            parsed[0].value,
            BigQueryParamValue::Array {
                elem_type: "INT64".to_string(),
                values: vec![BigQueryParamValue::Int64(1), BigQueryParamValue::Int64(2)],
            }
        );
        assert_eq!(
            parsed[1].value,
            BigQueryParamValue::Struct {
                fields: vec![
                    ("score".to_string(), BigQueryParamValue::Float64(98.5)),
                    (
                        "tags".to_string(),
                        BigQueryParamValue::Array {
                            elem_type: "STRING".to_string(),
                            values: vec![
                                BigQueryParamValue::String("a".to_string()),
                                BigQueryParamValue::String("b".to_string()),
                            ],
                        },
                    ),
                ],
            }
        );
        assert_eq!(
            parsed[2].value,
            BigQueryParamValue::Range {
                elem_type: "DATE".to_string(),
                start: Some("2025-01-01".to_string()),
                end: None,
            }
        );

        let reserialized = Value::Array(parsed.iter().map(|p| p.to_rest_json()).collect());
        let reparsed = parse_query_parameters_json(Some(&reserialized.to_string())).unwrap();
        assert_eq!(reparsed, parsed);
    }

    #[test]
    fn decode_cell_value_validates_timestamp_bounds_and_untyped_numbers() {
        let ts_field = BigQueryFieldSchema {
            name: "created_at".to_string(),
            field_type: "TIMESTAMP".to_string(),
            mode: "NULLABLE".to_string(),
            fields: vec![],
        };

        assert_eq!(
            decode_cell_value(&json!(1_700_000_000_i64), &ts_field).unwrap(),
            BigQueryCellValue::Int64(1_700_000_000)
        );
        assert_eq!(
            decode_cell_value(&json!(1_700_000_000.25_f64), &ts_field).unwrap(),
            BigQueryCellValue::Int64(1_700_000_000_250_000)
        );
        assert_eq!(
            decode_cell_value(&json!("1700000000"), &ts_field).unwrap(),
            BigQueryCellValue::Int64(1_700_000_000)
        );
        assert_eq!(
            decode_cell_value(&json!("1700000000.125"), &ts_field).unwrap(),
            BigQueryCellValue::Int64(1_700_000_000_125_000)
        );
        assert_eq!(
            decode_cell_value(&json!("2026-01-02T03:04:05.123456Z"), &ts_field).unwrap(),
            BigQueryCellValue::String("2026-01-02T03:04:05.123456Z".to_string())
        );
        let min_boundary_secs = (i64::MIN as f64) / 1_000_000.0;
        let max_overflow_secs = (i64::MAX as f64) / 1_000_000.0;
        assert_eq!(
            decode_cell_value(&json!("-9223372036854.775808"), &ts_field).unwrap(),
            BigQueryCellValue::Int64(i64::MIN)
        );
        assert_eq!(
            decode_cell_value(&json!(min_boundary_secs), &ts_field).unwrap(),
            BigQueryCellValue::Int64(i64::MIN)
        );

        for invalid in [
            json!("9223372036854.775808"),
            json!(max_overflow_secs),
            json!(1e20_f64),
            json!("-1e20"),
            json!(u64::MAX),
            json!("NaN"),
            json!("inf"),
            json!("-inf"),
            json!("Infinity"),
            json!("not-a-timestamp"),
            json!("2026-99-99T00:00:00Z"),
            json!([]),
            json!({}),
            json!(true),
        ] {
            assert!(
                matches!(
                    decode_cell_value(&invalid, &ts_field),
                    Err(BigQueryError::InvalidArgument(_))
                ),
                "expected InvalidArgument for TIMESTAMP cell {invalid}"
            );
        }

        assert_eq!(
            decode_untyped_cell(&json!(-42)).unwrap(),
            BigQueryCellValue::Int64(-42)
        );
        assert_eq!(
            decode_untyped_cell(&json!(3.25)).unwrap(),
            BigQueryCellValue::Float64(3.25)
        );
        assert_eq!(
            decode_untyped_cell(&json!(u64::MAX)).unwrap(),
            BigQueryCellValue::Float64(u64::MAX as f64)
        );
        if let Ok(huge_val) = serde_json::from_str::<Value>("1e500") {
            assert!(matches!(
                decode_untyped_cell(&huge_val),
                Err(BigQueryError::InvalidArgument(_))
            ));
        }
    }

    #[test]
    fn extract_destination_table_ref_handles_explicit_anonymous_and_missing_fields() {
        let anon = json!({
            "jobReference": {
                "projectId": "analytics-proj",
                "jobId": "job-anon-1",
                "location": "US"
            },
            "configuration": {
                "query": {
                    "destinationTable": {
                        "projectId": "analytics-proj",
                        "datasetId": "_a1b2c3d4",
                        "tableId": "anon_999"
                    }
                }
            },
            "status": { "state": "DONE" }
        });
        let dest = extract_destination_table_ref(&anon).expect("anonymous destination table");
        assert_eq!(dest.project_id, "analytics-proj");
        assert_eq!(dest.dataset_id, "_a1b2c3d4");
        assert_eq!(dest.table_id, "anon_999");
        assert_eq!(dest.job_id.as_deref(), Some("job-anon-1"));
        assert_eq!(dest.location.as_deref(), Some("US"));
        assert_eq!(
            dest.table_resource(),
            "projects/analytics-proj/datasets/_a1b2c3d4/tables/anon_999"
        );

        let explicit = json!({
            "configuration": {
                "query": {
                    "destinationTable": {
                        "projectId": "p1",
                        "datasetId": "d1",
                        "tableId": "t1"
                    }
                }
            }
        });
        let explicit_dest = extract_destination_table_ref(&explicit).expect("explicit table");
        assert_eq!(explicit_dest.job_id, None);
        assert_eq!(explicit_dest.location, None);
        assert_eq!(
            explicit_dest.table_resource(),
            "projects/p1/datasets/d1/tables/t1"
        );

        for invalid in [
            json!({}),
            json!({ "configuration": { "query": {} } }),
            json!({
                "configuration": {
                    "query": {
                        "destinationTable": { "projectId": "", "datasetId": "d1", "tableId": "t1" }
                    }
                }
            }),
            json!({
                "configuration": {
                    "query": {
                        "destinationTable": { "projectId": "p1", "tableId": "t1" }
                    }
                }
            }),
            json!({
                "configuration": {
                    "query": {
                        "destinationTable": { "projectId": "p1", "datasetId": "d1", "tableId": "   " }
                    }
                }
            }),
        ] {
            assert!(
                matches!(
                    extract_destination_table_ref(&invalid),
                    Err(BigQueryError::InvalidArgument(_))
                ),
                "expected InvalidArgument for {invalid}"
            );
        }
    }

    #[test]
    fn read_stream_options_and_resume_policy_defaults() {
        let opts = BigQueryReadStreamOptions::default();
        assert!(opts.selected_fields.is_empty());
        assert_eq!(opts.row_restriction, None);
        assert_eq!(opts.max_streams, 4);
        assert_eq!(opts.compression, BigQueryArrowCompression::Lz4Frame);
        assert_eq!(opts.snapshot_time_unix_micros, None);
        assert_eq!(opts.channel_capacity, 8);
        assert_eq!(opts.resume_policy.max_retries_per_stream, 3);
        assert_eq!(
            opts.resume_policy.initial_backoff,
            Duration::from_millis(100)
        );
        assert_eq!(opts.resume_policy.max_backoff, Duration::from_secs(2));
    }
}
