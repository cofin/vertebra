//! Parameter extraction, `@P1` placeholder rewriting, and `tiberius::ToSql` binding for `vertebra-mssql`.

#[cfg(feature = "pyo3")]
use chrono::Timelike;
use chrono::{DateTime, FixedOffset, NaiveDate, NaiveDateTime, NaiveTime};
#[cfg(feature = "pyo3")]
use pyo3::prelude::*;
#[cfg(feature = "pyo3")]
use pyo3::types::{
    PyBool, PyByteArray, PyBytes, PyDict, PyFloat, PyInt, PyList, PySequence, PyString, PyTuple,
};
use std::borrow::Cow;
use std::collections::HashMap;
use std::fmt::Write as _;
use tiberius::ToSql;
use tiberius::numeric::Numeric;
use tiberius::xml::XmlData;
use uuid::Uuid;
#[cfg(feature = "pyo3")]
use vertebra_db::py_bytes::copy_bytes_like;
use vertebra_db::rewrite_mssql_placeholders;

use crate::errors::MssqlError;

const MAX_DECIMAL_DIGITS: usize = 38;
const MAX_DECIMAL_MAGNITUDE_EXCLUSIVE: u128 = 100_000_000_000_000_000_000_000_000_000_000_000_000;

/// Parse a fixed-point decimal string (`[+-]<digits>[.<digits>]`) into a 128-bit TDS [`Numeric`] (`<= 38` digits).
pub fn parse_decimal_numeric(raw: &str) -> Result<Numeric, MssqlError> {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return Err(MssqlError::data("Decimal parameter string is empty"));
    }
    let (negative, unsigned) = if let Some(rest) = trimmed.strip_prefix('-') {
        (true, rest)
    } else if let Some(rest) = trimmed.strip_prefix('+') {
        (false, rest)
    } else {
        (false, trimmed)
    };

    let (int_part, frac_raw) = match unsigned.split_once('.') {
        Some((i, f)) => (i, f),
        None => (unsigned, ""),
    };
    if (int_part.is_empty() && frac_raw.is_empty())
        || !int_part.bytes().all(|b| b.is_ascii_digit())
        || !frac_raw.bytes().all(|b| b.is_ascii_digit())
    {
        return Err(MssqlError::data(format!(
            "invalid Decimal parameter `{raw}`"
        )));
    }

    let mut frac_part = frac_raw;
    while frac_part.len() > usize::from(Numeric::MAX_NUMERIC_SCALE) && frac_part.ends_with('0') {
        frac_part = &frac_part[..frac_part.len() - 1];
    }
    if frac_part.len() > usize::from(Numeric::MAX_NUMERIC_SCALE) {
        return Err(MssqlError::data(format!(
            "Decimal parameter `{raw}` scale {} exceeds SQL Server maximum scale 38",
            frac_part.len()
        )));
    }

    let sig_int = int_part.trim_start_matches('0');
    if sig_int.len() + frac_part.len() > MAX_DECIMAL_DIGITS {
        return Err(MssqlError::data(format!(
            "Decimal parameter `{raw}` exceeds SQL Server DECIMAL(38) precision"
        )));
    }

    let mut magnitude: u128 = 0;
    for b in sig_int.bytes().chain(frac_part.bytes()) {
        magnitude = magnitude
            .checked_mul(10)
            .and_then(|v| v.checked_add(u128::from(b - b'0')))
            .ok_or_else(|| MssqlError::data(format!("Decimal parameter `{raw}` overflows i128")))?;
    }
    if magnitude >= MAX_DECIMAL_MAGNITUDE_EXCLUSIVE {
        return Err(MssqlError::data(format!(
            "Decimal parameter `{raw}` exceeds SQL Server DECIMAL(38) range"
        )));
    }

    let signed = if negative && magnitude > 0 {
        -(magnitude as i128)
    } else {
        magnitude as i128
    };
    Ok(Numeric::new_with_scale(signed, frac_part.len() as u8))
}

/// Owned parameter value bound to a TDS `sp_executesql` RPC call (`@P1`, `@P2`, ...).
#[derive(Clone, Debug)]
pub enum MssqlParam {
    Null(Option<String>),
    Bool(bool),
    I64(i64),
    F64(f64),
    String(String),
    Bytes(Vec<u8>),
    Decimal(Numeric),
    Uuid(Uuid),
    Date(NaiveDate),
    Time(NaiveTime),
    DateTime(NaiveDateTime),
    DateTimeOffset(DateTime<FixedOffset>),
    Xml(XmlData),
}

impl MssqlParam {
    /// Construct a `NULL` parameter.
    pub const fn null() -> Self {
        Self::Null(None)
    }

    /// Borrow this parameter as a [`tiberius::ToSql`] trait object for `Client::query` / `Client::execute`.
    pub fn as_to_sql(&self) -> &dyn ToSql {
        match self {
            Self::Null(opt) => opt,
            Self::Bool(b) => b,
            Self::I64(n) => n,
            Self::F64(f) => f,
            Self::String(s) => s,
            Self::Bytes(b) => b,
            Self::Decimal(d) => d,
            Self::Uuid(u) => u,
            Self::Date(d) => d,
            Self::Time(t) => t,
            Self::DateTime(dt) => dt,
            Self::DateTimeOffset(dto) => dto,
            Self::Xml(x) => x,
        }
    }

    /// Return the T-SQL type declaration string matching `tiberius::ColumnData::type_name()`.
    pub fn tds_type_name(&self) -> Cow<'static, str> {
        match self {
            Self::Null(_) => Cow::Borrowed("nvarchar(4000)"),
            Self::Bool(_) => Cow::Borrowed("bit"),
            Self::I64(_) => Cow::Borrowed("bigint"),
            Self::F64(_) => Cow::Borrowed("float(53)"),
            Self::String(s) if s.len() <= 4000 => Cow::Borrowed("nvarchar(4000)"),
            Self::String(s) if s.len() <= 1_073_741_823 => Cow::Borrowed("nvarchar(max)"),
            Self::String(_) => Cow::Borrowed("ntext(max)"),
            Self::Bytes(b) if b.len() <= 8000 => Cow::Borrowed("varbinary(8000)"),
            Self::Bytes(_) => Cow::Borrowed("varbinary(max)"),
            Self::Decimal(n) => Cow::Owned(format!("numeric({},{})", n.precision(), n.scale())),
            Self::Uuid(_) => Cow::Borrowed("uniqueidentifier"),
            Self::Date(_) => Cow::Borrowed("date"),
            Self::Time(_) => Cow::Borrowed("time"),
            Self::DateTime(_) => Cow::Borrowed("datetime2"),
            Self::DateTimeOffset(_) => Cow::Borrowed("datetimeoffset"),
            Self::Xml(_) => Cow::Borrowed("xml"),
        }
    }
}

/// Extract a single [`MssqlParam`] from an arbitrary Python object.
#[cfg(feature = "pyo3")]
pub fn py_any_to_mssql_param(obj: &Bound<'_, PyAny>) -> Result<MssqlParam, MssqlError> {
    if obj.is_none() {
        return Ok(MssqlParam::null());
    }
    if let Ok(b) = obj.cast::<PyBool>() {
        return Ok(MssqlParam::Bool(b.is_true()));
    }
    if let Ok(i) = obj.cast::<PyInt>() {
        let val = i.extract::<i64>().map_err(|_| {
            MssqlError::data("integer parameter exceeds 64-bit signed BIGINT range")
        })?;
        return Ok(MssqlParam::I64(val));
    }
    if let Ok(f) = obj.cast::<PyFloat>() {
        let val = f
            .extract::<f64>()
            .map_err(|e| MssqlError::data(e.to_string()))?;
        return Ok(MssqlParam::F64(val));
    }
    if let Ok(s) = obj.cast::<PyString>() {
        let text = s.to_str().map_err(|e| MssqlError::data(e.to_string()))?;
        return Ok(MssqlParam::String(text.to_string()));
    }
    if let Ok(b) = obj.cast::<PyBytes>() {
        return Ok(MssqlParam::Bytes(b.as_bytes().to_vec()));
    }
    if let Ok(ba) = obj.cast::<PyByteArray>() {
        let bytes = copy_bytes_like(ba.as_any())
            .ok_or_else(|| MssqlError::data("failed to copy bytearray parameter"))?;
        return Ok(MssqlParam::Bytes(bytes));
    }

    let type_name = obj
        .get_type()
        .qualname()
        .map(|s| s.to_string())
        .unwrap_or_default();
    if (type_name == "TypedParameter" || type_name.ends_with(".TypedParameter"))
        && let Ok(inner) = obj.getattr("value")
        && !inner.is(obj)
    {
        return py_any_to_mssql_param(&inner);
    }
    let module_name = obj
        .get_type()
        .module()
        .map(|s| s.to_string())
        .unwrap_or_default();

    if type_name == "Decimal" || module_name == "decimal" {
        let formatted = obj
            .call_method1("__format__", ("f",))
            .and_then(|s| s.extract::<String>())
            .or_else(|_| obj.str().and_then(|s| Ok(s.to_str()?.to_string())))
            .map_err(|e| MssqlError::data(e.to_string()))?;
        let dec = parse_decimal_numeric(&formatted)?;
        return Ok(MssqlParam::Decimal(dec));
    }

    if type_name == "UUID" || module_name == "uuid" {
        let text = obj
            .str()
            .and_then(|s| Ok(s.to_str()?.to_string()))
            .map_err(|e| MssqlError::data(e.to_string()))?;
        let uuid = Uuid::parse_str(&text)
            .map_err(|e| MssqlError::data(format!("invalid UUID parameter `{text}`: {e}")))?;
        return Ok(MssqlParam::Uuid(uuid));
    }

    if type_name == "datetime"
        || (module_name == "datetime"
            && obj.hasattr("hour").unwrap_or(false)
            && obj.hasattr("year").unwrap_or(false))
    {
        return extract_py_datetime(obj);
    }

    if type_name == "date" || (module_name == "datetime" && obj.hasattr("year").unwrap_or(false)) {
        let year: i32 = obj
            .getattr("year")
            .and_then(|v| v.extract())
            .map_err(|e| MssqlError::data(e.to_string()))?;
        let month: u32 = obj
            .getattr("month")
            .and_then(|v| v.extract())
            .map_err(|e| MssqlError::data(e.to_string()))?;
        let day: u32 = obj
            .getattr("day")
            .and_then(|v| v.extract())
            .map_err(|e| MssqlError::data(e.to_string()))?;
        let date = NaiveDate::from_ymd_opt(year, month, day).ok_or_else(|| {
            MssqlError::data(format!("invalid date {year:04}-{month:02}-{day:02}"))
        })?;
        return Ok(MssqlParam::Date(date));
    }

    if type_name == "time" || (module_name == "datetime" && obj.hasattr("hour").unwrap_or(false)) {
        let hour: u32 = obj
            .getattr("hour")
            .and_then(|v| v.extract())
            .map_err(|e| MssqlError::data(e.to_string()))?;
        let minute: u32 = obj
            .getattr("minute")
            .and_then(|v| v.extract())
            .map_err(|e| MssqlError::data(e.to_string()))?;
        let second: u32 = obj
            .getattr("second")
            .and_then(|v| v.extract())
            .map_err(|e| MssqlError::data(e.to_string()))?;
        let micro: u32 = obj
            .getattr("microsecond")
            .and_then(|v| v.extract())
            .map_err(|e| MssqlError::data(e.to_string()))?;
        let time = NaiveTime::from_hms_micro_opt(hour, minute, second, micro)
            .ok_or_else(|| MssqlError::data("invalid time value"))?;
        return Ok(MssqlParam::Time(time));
    }

    if obj.cast::<PyDict>().is_ok() || obj.cast::<PySequence>().is_ok() {
        let json_mod = obj
            .py()
            .import("json")
            .map_err(|e| MssqlError::data(e.to_string()))?;
        let serialized: String = json_mod
            .call_method1("dumps", (obj,))
            .and_then(|v| v.extract())
            .map_err(|e| MssqlError::data(format!("failed to serialize JSON parameter: {e}")))?;
        return Ok(MssqlParam::String(serialized));
    }

    let fallback = obj
        .str()
        .and_then(|s| Ok(s.to_str()?.to_string()))
        .map_err(|e| MssqlError::data(format!("unsupported MSSQL parameter type: {e}")))?;
    Ok(MssqlParam::String(fallback))
}

#[cfg(feature = "pyo3")]
fn extract_py_datetime(obj: &Bound<'_, PyAny>) -> Result<MssqlParam, MssqlError> {
    let year: i32 = obj
        .getattr("year")
        .and_then(|v| v.extract())
        .map_err(|e| MssqlError::data(e.to_string()))?;
    let month: u32 = obj
        .getattr("month")
        .and_then(|v| v.extract())
        .map_err(|e| MssqlError::data(e.to_string()))?;
    let day: u32 = obj
        .getattr("day")
        .and_then(|v| v.extract())
        .map_err(|e| MssqlError::data(e.to_string()))?;
    let hour: u32 = obj
        .getattr("hour")
        .and_then(|v| v.extract())
        .map_err(|e| MssqlError::data(e.to_string()))?;
    let minute: u32 = obj
        .getattr("minute")
        .and_then(|v| v.extract())
        .map_err(|e| MssqlError::data(e.to_string()))?;
    let second: u32 = obj
        .getattr("second")
        .and_then(|v| v.extract())
        .map_err(|e| MssqlError::data(e.to_string()))?;
    let micro: u32 = obj
        .getattr("microsecond")
        .and_then(|v| v.extract())
        .map_err(|e| MssqlError::data(e.to_string()))?;

    let date = NaiveDate::from_ymd_opt(year, month, day).ok_or_else(|| {
        MssqlError::data(format!(
            "invalid datetime date {year:04}-{month:02}-{day:02}"
        ))
    })?;
    let time = NaiveTime::from_hms_micro_opt(hour, minute, second, micro)
        .ok_or_else(|| MssqlError::data("invalid datetime time component"))?;
    let naive = NaiveDateTime::new(date, time);

    let tzinfo = obj.getattr("tzinfo").ok();
    if let Some(tz) = tzinfo
        && !tz.is_none()
        && let Ok(offset_obj) = obj.call_method0("utcoffset")
        && !offset_obj.is_none()
        && let Ok(total_seconds) = offset_obj
            .call_method0("total_seconds")
            .and_then(|v| v.extract::<f64>())
    {
        let secs = total_seconds.round() as i32;
        let offset = FixedOffset::east_opt(secs)
            .ok_or_else(|| MssqlError::data(format!("invalid UTC offset {secs}s")))?;
        let dto = DateTime::<FixedOffset>::from_naive_utc_and_offset(
            naive - chrono::Duration::seconds(i64::from(secs)),
            offset,
        );
        return Ok(MssqlParam::DateTimeOffset(dto));
    }

    let _ = naive.nanosecond();
    Ok(MssqlParam::DateTime(naive))
}

#[cfg(feature = "pyo3")]
fn positional_params<'py>(
    sql: &str,
    len: usize,
    items: impl Iterator<Item = Bound<'py, PyAny>>,
) -> Result<(String, Vec<MssqlParam>), MssqlError> {
    let mut out = Vec::with_capacity(len);
    for item in items {
        out.push(py_any_to_mssql_param(&item)?);
    }
    let (rewritten, _) = rewrite_mssql_placeholders(sql);
    Ok((rewritten, out))
}

#[cfg(feature = "pyo3")]
fn named_params(
    sql: &str,
    dict: &Bound<'_, PyDict>,
) -> Result<(String, Vec<MssqlParam>), MssqlError> {
    let mut named_map = HashMap::with_capacity(dict.len());
    for (k, v) in dict.iter() {
        let key_str = k
            .extract::<String>()
            .map_err(|_| MssqlError::programming("named SQL parameter keys must be strings"))?;
        let clean_key = key_str
            .trim_start_matches('@')
            .trim_start_matches(':')
            .to_string();
        named_map.insert(clean_key, py_any_to_mssql_param(&v)?);
    }
    let (rewritten_named, ordered_params) = rewrite_named_mssql_placeholders(sql, &named_map)?;
    Ok((rewritten_named, ordered_params))
}

/// Rewrite SQL placeholders (`?`, `$1`, `:name`, `@name`) into TDS `@P1, @P2, ...` and align
/// Python positional or named parameters accordingly.
#[cfg(feature = "pyo3")]
pub fn prepare_sql_and_params(
    sql: &str,
    params: Option<&Bound<'_, PyAny>>,
) -> Result<(String, Vec<MssqlParam>), MssqlError> {
    let Some(params_obj) = params else {
        let (rewritten, _) = rewrite_mssql_placeholders(sql);
        return Ok((rewritten, Vec::new()));
    };
    if params_obj.is_none() {
        let (rewritten, _) = rewrite_mssql_placeholders(sql);
        return Ok((rewritten, Vec::new()));
    }

    if let Ok(tuple) = params_obj.cast_exact::<PyTuple>() {
        if tuple.is_empty() {
            let (rewritten, _) = rewrite_mssql_placeholders(sql);
            return Ok((rewritten, Vec::new()));
        }
        return positional_params(sql, tuple.len(), tuple.iter());
    }

    if let Ok(list) = params_obj.cast_exact::<PyList>() {
        if list.is_empty() {
            let (rewritten, _) = rewrite_mssql_placeholders(sql);
            return Ok((rewritten, Vec::new()));
        }
        return positional_params(sql, list.len(), list.iter());
    }

    if let Ok(dict) = params_obj.cast_exact::<PyDict>() {
        if dict.is_empty() {
            let (rewritten, _) = rewrite_mssql_placeholders(sql);
            return Ok((rewritten, Vec::new()));
        }
        return named_params(sql, dict);
    }

    if let Ok(dict) = params_obj.cast::<PyDict>() {
        return named_params(sql, dict);
    }

    if let Ok(seq) = params_obj.cast::<PySequence>() {
        let len = seq
            .len()
            .map_err(|e| MssqlError::programming(e.to_string()))?;
        let mut out = Vec::with_capacity(len);
        for idx in 0..len {
            let item = seq
                .get_item(idx)
                .map_err(|e| MssqlError::programming(e.to_string()))?;
            out.push(py_any_to_mssql_param(&item)?);
        }
        let (rewritten, _) = rewrite_mssql_placeholders(sql);
        return Ok((rewritten, out));
    }

    Err(MssqlError::programming(
        "MSSQL query parameters must be a sequence (list/tuple) or mapping (dict)",
    ))
}

/// Extract a batch of parameter sets for `execute_many`.
#[cfg(feature = "pyo3")]
pub fn prepare_many_sql_and_params(
    sql: &str,
    param_sets: &Bound<'_, PyAny>,
) -> Result<Vec<(String, Vec<MssqlParam>)>, MssqlError> {
    let seq = param_sets.cast::<PySequence>().map_err(|_| {
        MssqlError::programming("execute_many parameters must be a sequence of parameter sets")
    })?;
    let len = seq
        .len()
        .map_err(|e| MssqlError::programming(e.to_string()))?;
    let mut batches = Vec::with_capacity(len);
    for idx in 0..len {
        let item = seq
            .get_item(idx)
            .map_err(|e| MssqlError::programming(e.to_string()))?;
        batches.push(prepare_sql_and_params(sql, Some(&item))?);
    }
    Ok(batches)
}

/// Rewrite `@name` or `:name` placeholders matching keys in `named_map` into `@P1, @P2, ...`.
pub fn rewrite_named_mssql_placeholders(
    sql: &str,
    named_map: &HashMap<String, MssqlParam>,
) -> Result<(String, Vec<MssqlParam>), MssqlError> {
    if named_map.is_empty() {
        let (rewritten, _) = rewrite_mssql_placeholders(sql);
        return Ok((rewritten, Vec::new()));
    }

    let bytes = sql.as_bytes();
    let len = bytes.len();
    let mut out = String::with_capacity(len + 16);
    let mut ordered_params: Vec<MssqlParam> = Vec::new();
    let mut assigned_indices: HashMap<String, usize> = HashMap::new();
    let mut i = 0;

    while i < len {
        let b = bytes[i];
        if b == b'\'' {
            out.push('\'');
            i += 1;
            while i < len {
                let c = sql[i..].chars().next().unwrap();
                out.push(c);
                i += c.len_utf8();
                if c == '\'' {
                    if i < len && bytes[i] == b'\'' {
                        out.push('\'');
                        i += 1;
                    } else {
                        break;
                    }
                }
            }
            continue;
        }
        if b == b'"' {
            out.push('"');
            i += 1;
            while i < len {
                let c = sql[i..].chars().next().unwrap();
                out.push(c);
                i += c.len_utf8();
                if c == '"' {
                    break;
                }
            }
            continue;
        }
        if b == b'[' {
            out.push('[');
            i += 1;
            while i < len {
                let c = sql[i..].chars().next().unwrap();
                out.push(c);
                i += c.len_utf8();
                if c == ']' {
                    break;
                }
            }
            continue;
        }
        if b == b'-' && i + 1 < len && bytes[i + 1] == b'-' {
            while i < len && bytes[i] != b'\n' {
                let c = sql[i..].chars().next().unwrap();
                out.push(c);
                i += c.len_utf8();
            }
            continue;
        }
        if (b == b'@' && (i + 1 >= len || bytes[i + 1] != b'@'))
            || (b == b':' && (i + 1 >= len || bytes[i + 1] != b':'))
        {
            let start = i + 1;
            let mut end = start;
            while end < len && (bytes[end].is_ascii_alphanumeric() || bytes[end] == b'_') {
                end += 1;
            }
            if end > start {
                let ident = &sql[start..end];
                if let Some(param_val) = named_map.get(ident) {
                    let p_idx = if let Some(&existing) = assigned_indices.get(ident) {
                        existing
                    } else {
                        ordered_params.push(param_val.clone());
                        let next_idx = ordered_params.len();
                        assigned_indices.insert(ident.to_string(), next_idx);
                        next_idx
                    };
                    out.push_str(&format!("@P{p_idx}"));
                    i = end;
                    continue;
                }
            }
        }

        let c = sql[i..].chars().next().unwrap();
        out.push(c);
        i += c.len_utf8();
    }

    let (final_sql, _) = rewrite_mssql_placeholders(&out);
    let _ = Cow::Borrowed(sql);
    Ok((final_sql, ordered_params))
}

fn is_tsql_ident_char(c: char) -> bool {
    c.is_alphanumeric() || matches!(c, '_' | '$' | '#' | '@')
}

fn skip_quoted_or_comment(sql: &str, i: usize) -> Option<usize> {
    let bytes = sql.as_bytes();
    let len = bytes.len();
    let b = bytes[i];
    if b == b'\'' || b == b'"' {
        let quote = b as char;
        let mut cur = i + 1;
        while cur < len {
            let c = sql[cur..].chars().next().unwrap();
            cur += c.len_utf8();
            if c == quote {
                if cur < len && bytes[cur] == b {
                    cur += 1;
                } else {
                    break;
                }
            }
        }
        return Some(cur);
    }
    if b == b'[' {
        let mut cur = i + 1;
        while cur < len {
            let c = sql[cur..].chars().next().unwrap();
            cur += c.len_utf8();
            if c == ']' {
                if cur < len && bytes[cur] == b']' {
                    cur += 1;
                } else {
                    break;
                }
            }
        }
        return Some(cur);
    }
    if b == b'-' && i + 1 < len && bytes[i + 1] == b'-' {
        let mut cur = i + 2;
        while cur < len && bytes[cur] != b'\n' {
            let c = sql[cur..].chars().next().unwrap();
            cur += c.len_utf8();
        }
        return Some(cur);
    }
    if b == b'/' && i + 1 < len && bytes[i + 1] == b'*' {
        let mut cur = i + 2;
        let mut depth = 1usize;
        while cur < len && depth > 0 {
            if bytes[cur] == b'/' && cur + 1 < len && bytes[cur + 1] == b'*' {
                cur += 2;
                depth += 1;
            } else if bytes[cur] == b'*' && cur + 1 < len && bytes[cur + 1] == b'/' {
                cur += 2;
                depth -= 1;
            } else {
                let c = sql[cur..].chars().next().unwrap();
                cur += c.len_utf8();
            }
        }
        return Some(cur);
    }
    None
}

fn skip_ws_and_comments(sql: &str, mut i: usize) -> usize {
    let bytes = sql.as_bytes();
    let len = bytes.len();
    while i < len {
        let b = bytes[i];
        if b.is_ascii_whitespace() {
            i += 1;
            continue;
        }
        if ((b == b'-' && i + 1 < len && bytes[i + 1] == b'-')
            || (b == b'/' && i + 1 < len && bytes[i + 1] == b'*'))
            && let Some(next) = skip_quoted_or_comment(sql, i)
        {
            i = next;
            continue;
        }
        break;
    }
    i
}

fn starts_with_tsql_assign_op(sql: &str, pos: usize) -> bool {
    let bytes = sql.as_bytes();
    let len = bytes.len();
    if pos >= len {
        return false;
    }
    match bytes[pos] {
        b'=' => bytes.get(pos + 1).copied() != Some(b'='),
        b'+' | b'-' | b'*' | b'/' | b'%' | b'&' | b'^' | b'|' => {
            bytes.get(pos + 1).copied() == Some(b'=')
        }
        _ => false,
    }
}

/// Collect lowercase T-SQL local variable names (without leading `@`) declared via `DECLARE @var`
/// or assigned as L-values via `SET @var =` / `SELECT @var =`.
fn collect_tsql_local_vars(sql: &str) -> std::collections::HashSet<String> {
    #[derive(Clone, Copy, PartialEq, Eq)]
    enum ClauseState {
        Other,
        InDeclare { expect_var: bool },
        AfterSet,
        InSelectList,
    }

    let mut vars = std::collections::HashSet::new();
    let bytes = sql.as_bytes();
    let len = bytes.len();
    let mut i = 0;
    let mut paren_depth = 0usize;
    let mut clause = ClauseState::Other;

    while i < len {
        if let Some(next) = skip_quoted_or_comment(sql, i) {
            i = next;
            continue;
        }
        let b = bytes[i];
        if b.is_ascii_whitespace() {
            i += 1;
            continue;
        }
        if b == b'(' {
            paren_depth += 1;
            i += 1;
            continue;
        }
        if b == b')' {
            paren_depth = paren_depth.saturating_sub(1);
            i += 1;
            continue;
        }
        if paren_depth > 0 {
            let c = sql[i..].chars().next().unwrap();
            i += c.len_utf8();
            continue;
        }
        if b == b';' {
            clause = ClauseState::Other;
            i += 1;
            continue;
        }
        if b == b',' {
            if matches!(clause, ClauseState::InDeclare { .. }) {
                clause = ClauseState::InDeclare { expect_var: true };
            }
            i += 1;
            continue;
        }
        let c = sql[i..].chars().next().unwrap();
        if c == '@' {
            let start = i;
            i += 1;
            while i < len {
                let nc = sql[i..].chars().next().unwrap();
                if is_tsql_ident_char(nc) {
                    i += nc.len_utf8();
                } else {
                    break;
                }
            }
            let token = &sql[start..i];
            let is_local = token.len() > 1 && !token.starts_with("@@");
            match clause {
                ClauseState::InDeclare { expect_var: true } => {
                    if is_local {
                        vars.insert(token[1..].to_ascii_lowercase());
                        clause = ClauseState::InDeclare { expect_var: false };
                    } else {
                        clause = ClauseState::Other;
                    }
                }
                ClauseState::AfterSet => {
                    let after = skip_ws_and_comments(sql, i);
                    if is_local && starts_with_tsql_assign_op(sql, after) {
                        vars.insert(token[1..].to_ascii_lowercase());
                    }
                    clause = ClauseState::Other;
                }
                ClauseState::InSelectList => {
                    let after = skip_ws_and_comments(sql, i);
                    if is_local && starts_with_tsql_assign_op(sql, after) {
                        vars.insert(token[1..].to_ascii_lowercase());
                    }
                }
                _ => {}
            }
            continue;
        }
        if c.is_alphabetic() || c == '_' {
            let start = i;
            i += c.len_utf8();
            while i < len {
                let nc = sql[i..].chars().next().unwrap();
                if is_tsql_ident_char(nc) {
                    i += nc.len_utf8();
                } else {
                    break;
                }
            }
            let word = &sql[start..i];
            if word.eq_ignore_ascii_case("DECLARE") {
                clause = ClauseState::InDeclare { expect_var: true };
            } else if word.eq_ignore_ascii_case("SET") {
                if !matches!(clause, ClauseState::InDeclare { .. }) {
                    clause = ClauseState::AfterSet;
                }
            } else if word.eq_ignore_ascii_case("SELECT") {
                clause = ClauseState::InSelectList;
            } else if matches!(
                clause,
                ClauseState::AfterSet | ClauseState::InDeclare { expect_var: true }
            ) || matches!(
                word.to_ascii_uppercase().as_str(),
                "FROM"
                    | "WHERE"
                    | "GROUP"
                    | "HAVING"
                    | "ORDER"
                    | "UNION"
                    | "EXCEPT"
                    | "INTERSECT"
                    | "INTO"
                    | "FOR"
                    | "OPTION"
                    | "VALUES"
                    | "INSERT"
                    | "UPDATE"
                    | "DELETE"
                    | "MERGE"
                    | "IF"
                    | "WHILE"
                    | "BEGIN"
                    | "END"
                    | "RETURN"
                    | "EXEC"
                    | "EXECUTE"
                    | "CREATE"
                    | "ALTER"
                    | "DROP"
                    | "WITH"
                    | "PRINT"
                    | "THROW"
                    | "RAISERROR"
                    | "COMMIT"
                    | "ROLLBACK"
                    | "SAVE"
                    | "GO"
            ) {
                clause = ClauseState::Other;
            }
            continue;
        }
        i += c.len_utf8();
    }

    vars
}

/// Inline [`MssqlParam::Null(None)`] placeholders as untyped SQL `NULL` literals and compact
/// remaining bound parameters to contiguous `@P1, @P2, ...` indices.
///
/// In `sp_executesql`, declaring `NULL` as `nvarchar(4000)` triggers SQL Server Error 257 on
/// `varbinary(max)`, `binary`, and `image` targets, while `varbinary(max)` or `sql_variant` break
/// other column types. Emitting literal `NULL` avoids implicit conversion failures across T-SQL
/// target types.
pub fn inline_null_params(sql: &str, params: &[MssqlParam]) -> (String, Vec<MssqlParam>) {
    if !params.iter().any(|p| matches!(p, MssqlParam::Null(None))) {
        return (sql.to_string(), params.to_vec());
    }

    let local_vars = collect_tsql_local_vars(sql);

    let mut compacted = Vec::with_capacity(params.len());
    let mut remap: Vec<Option<usize>> = Vec::with_capacity(params.len());
    for param in params {
        if matches!(param, MssqlParam::Null(None)) {
            remap.push(None);
        } else {
            compacted.push(param.clone());
            remap.push(Some(compacted.len()));
        }
    }

    let bytes = sql.as_bytes();
    let len = bytes.len();
    let mut out = String::with_capacity(len + 16);
    let mut i = 0;

    while i < len {
        if let Some(next) = skip_quoted_or_comment(sql, i) {
            out.push_str(&sql[i..next]);
            i = next;
            continue;
        }
        let b = bytes[i];
        if b == b'@'
            && !sql[..i].chars().next_back().is_some_and(is_tsql_ident_char)
            && i + 2 < len
            && matches!(bytes[i + 1], b'P' | b'p')
            && bytes[i + 2].is_ascii_digit()
            && bytes[i + 2] != b'0'
        {
            let mut end = i + 3;
            while end < len && bytes[end].is_ascii_digit() {
                end += 1;
            }
            let next_is_ident = sql[end..].chars().next().is_some_and(is_tsql_ident_char);
            if !next_is_ident
                && let Ok(idx) = sql[i + 2..end].parse::<usize>()
                && !local_vars.contains(&format!("p{idx}"))
                && let Some(target) = idx.checked_sub(1).and_then(|pos| remap.get(pos))
            {
                match target {
                    None => out.push_str("NULL"),
                    Some(new_idx) => {
                        let _ = write!(out, "@P{new_idx}");
                    }
                }
                i = end;
                continue;
            }
        }

        let c = sql[i..].chars().next().unwrap();
        out.push(c);
        i += c.len_utf8();
    }

    (out, compacted)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn named_placeholder_rewriting_reuses_parameter_index() {
        let mut map = HashMap::new();
        map.insert("tenant_id".to_string(), MssqlParam::I64(42));
        map.insert(
            "status".to_string(),
            MssqlParam::String("active".to_string()),
        );

        let (sql, params) = rewrite_named_mssql_placeholders(
            "SELECT * FROM orders WHERE tenant_id = :tenant_id AND status = @status AND parent_tenant = :tenant_id",
            &map,
        )
        .expect("rewrite named");
        assert_eq!(
            sql,
            "SELECT * FROM orders WHERE tenant_id = @P1 AND status = @P2 AND parent_tenant = @P1"
        );
        assert_eq!(params.len(), 2);
    }

    #[cfg(feature = "pyo3")]
    #[test]
    fn prepare_sql_and_params_exact_containers_and_empty_inputs() {
        Python::initialize();
        Python::attach(|py| {
            let (none_sql, none_params) = prepare_sql_and_params("SELECT 1", None).unwrap();
            assert_eq!(none_sql, "SELECT 1");
            assert!(none_params.is_empty());

            let empty_tuple = PyTuple::empty(py);
            let (et_sql, et_params) =
                prepare_sql_and_params("SELECT 1", Some(empty_tuple.as_any())).unwrap();
            assert_eq!(et_sql, none_sql);
            assert!(et_params.is_empty());

            let empty_list = PyList::empty(py);
            let (el_sql, el_params) =
                prepare_sql_and_params("SELECT 1", Some(empty_list.as_any())).unwrap();
            assert_eq!(el_sql, none_sql);
            assert!(el_params.is_empty());

            let empty_dict = PyDict::new(py);
            let (ed_sql, ed_params) =
                prepare_sql_and_params("SELECT 1", Some(empty_dict.as_any())).unwrap();
            assert_eq!(ed_sql, none_sql);
            assert!(ed_params.is_empty());

            let single_tuple = PyTuple::new(py, [1_i64]).unwrap();
            let (st_sql, st_params) =
                prepare_sql_and_params("SELECT ?", Some(single_tuple.as_any())).unwrap();
            assert_eq!(st_sql, "SELECT @P1");
            assert_eq!(st_params.len(), 1);
            assert!(matches!(st_params[0], MssqlParam::I64(1)));

            let single_list = PyList::new(py, [1_i64]).unwrap();
            let (sl_sql, sl_params) =
                prepare_sql_and_params("SELECT ?", Some(single_list.as_any())).unwrap();
            assert_eq!(sl_sql, "SELECT @P1");
            assert_eq!(sl_params.len(), 1);
            assert!(matches!(sl_params[0], MssqlParam::I64(1)));

            let named_dict = PyDict::new(py);
            named_dict.set_item("a", 1_i64).unwrap();
            let (nd_sql, nd_params) =
                prepare_sql_and_params("SELECT @a", Some(named_dict.as_any())).unwrap();
            assert_eq!(nd_sql, "SELECT @P1");
            assert_eq!(nd_params.len(), 1);
            assert!(matches!(nd_params[0], MssqlParam::I64(1)));

            let collections = py.import("collections").unwrap();
            let ordered_dict = collections
                .call_method1("OrderedDict", (vec![("a", 1_i64)],))
                .unwrap();
            let (od_sql, od_params) =
                prepare_sql_and_params("SELECT @a", Some(&ordered_dict)).unwrap();
            assert_eq!(od_sql, nd_sql);
            assert_eq!(od_params.len(), 1);
            assert!(matches!(od_params[0], MssqlParam::I64(1)));
        });
    }

    #[test]
    fn inline_null_params_rewrites_nulls_and_compacts_remaining_indices() {
        let (all_null_sql, all_null_params) = inline_null_params(
            "INSERT INTO blobs (payload) VALUES (@P1)",
            &[MssqlParam::null()],
        );
        assert_eq!(all_null_sql, "INSERT INTO blobs (payload) VALUES (NULL)");
        assert!(all_null_params.is_empty());

        let (mixed_sql, mixed_params) = inline_null_params(
            "UPDATE blobs SET payload = @P1, note = @P2, tag = @P3 WHERE id = @P4 OR alt_id = @p4",
            &[
                MssqlParam::null(),
                MssqlParam::String("ok".to_string()),
                MssqlParam::null(),
                MssqlParam::I64(99),
            ],
        );
        assert_eq!(
            mixed_sql,
            "UPDATE blobs SET payload = NULL, note = @P1, tag = NULL WHERE id = @P2 OR alt_id = @P2"
        );
        assert_eq!(mixed_params.len(), 2);
        assert!(matches!(&mixed_params[0], MssqlParam::String(s) if s == "ok"));
        assert!(matches!(mixed_params[1], MssqlParam::I64(99)));

        let (literal_sql, literal_params) = inline_null_params(
            "SELECT '@P1', N'@P1', \"@P1\", [@P1], @P1, @P10, @P01, @P99 -- @P1\n/* @P1 /* @P2 */ @P1 */ ,@P2",
            &[MssqlParam::null(), MssqlParam::I64(7)],
        );
        assert_eq!(
            literal_sql,
            "SELECT '@P1', N'@P1', \"@P1\", [@P1], NULL, @P10, @P01, @P99 -- @P1\n/* @P1 /* @P2 */ @P1 */ ,@P1"
        );
        assert_eq!(literal_params.len(), 1);
        assert!(matches!(literal_params[0], MssqlParam::I64(7)));

        let (some_null_sql, some_null_params) = inline_null_params(
            "SELECT @P1, @P2",
            &[
                MssqlParam::Null(Some("keep".to_string())),
                MssqlParam::null(),
            ],
        );
        assert_eq!(some_null_sql, "SELECT @P1, NULL");
        assert_eq!(some_null_params.len(), 1);
        assert!(matches!(&some_null_params[0], MssqlParam::Null(Some(s)) if s == "keep"));

        let (unchanged_sql, unchanged_params) = inline_null_params(
            "INSERT INTO blobs (payload) VALUES (@P1)",
            &[MssqlParam::Bytes(vec![1, 2, 3])],
        );
        assert_eq!(unchanged_sql, "INSERT INTO blobs (payload) VALUES (@P1)");
        assert_eq!(unchanged_params.len(), 1);
        assert!(matches!(&unchanged_params[0], MssqlParam::Bytes(b) if b == &[1, 2, 3]));
    }

    #[test]
    fn inline_null_params_respects_unicode_and_tsql_ident_boundaries() {
        let (sql, params) = inline_null_params(
            "SELECT café@p1, foo$@P1, bar#@P1, @P1é, @P1, @P2",
            &[MssqlParam::null(), MssqlParam::I64(42)],
        );
        assert_eq!(sql, "SELECT café@p1, foo$@P1, bar#@P1, @P1é, NULL, @P1");
        assert_eq!(params.len(), 1);
        assert!(matches!(params[0], MssqlParam::I64(42)));
    }

    #[test]
    fn inline_null_params_preserves_declared_and_assigned_tsql_local_variables() {
        let (decl_sql, decl_params) = inline_null_params(
            "DECLARE @p1 INT = 1, @p3 DECIMAL(10, 2); SET @p1 = 2; SELECT @p1, @P2, @P3",
            &[MssqlParam::null(), MssqlParam::null(), MssqlParam::null()],
        );
        assert_eq!(
            decl_sql,
            "DECLARE @p1 INT = 1, @p3 DECIMAL(10, 2); SET @p1 = 2; SELECT @p1, NULL, @P3"
        );
        assert!(decl_params.is_empty());

        let (set_sql, set_params) = inline_null_params(
            "SET @p1 = @P2; SELECT @p1",
            &[MssqlParam::null(), MssqlParam::null()],
        );
        assert_eq!(set_sql, "SET @p1 = NULL; SELECT @p1");
        assert!(set_params.is_empty());

        let (select_assign_sql, _) = inline_null_params(
            "SELECT @p1 = col FROM t WHERE id = @P2",
            &[MssqlParam::null(), MssqlParam::null()],
        );
        assert_eq!(select_assign_sql, "SELECT @p1 = col FROM t WHERE id = NULL");

        let (where_cmp_sql, _) = inline_null_params(
            "UPDATE t SET col = @P1 WHERE @p1 = @P2",
            &[MssqlParam::null(), MssqlParam::I64(5)],
        );
        assert_eq!(where_cmp_sql, "UPDATE t SET col = NULL WHERE NULL = @P1");
    }
}
