//! Snowflake SQL REST API v2 binding serialization, placeholder rewriting, and tabular result types.

use std::collections::{BTreeMap, BTreeSet};

use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::config::SnowflakeSessionContext;
use crate::errors::SnowflakeError;

/// Decoded scalar or JSON cell value returned by Snowflake SQL execution.
#[derive(Clone, Debug, PartialEq)]
pub enum SnowflakeCellValue {
    Null,
    Bool(bool),
    Int64(i64),
    Float64(f64),
    String(String),
    Bytes(Vec<u8>),
    Json(String),
}

/// Column metadata descriptor from Snowflake `resultSetMetaData.rowType`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct SnowflakeColumnMeta {
    pub name: String,
    pub type_name: String,
    pub scale: Option<i64>,
    pub precision: Option<i64>,
    pub length: Option<i64>,
    pub byte_length: Option<i64>,
    pub nullable: bool,
    pub database: Option<String>,
    pub schema: Option<String>,
    pub table: Option<String>,
}

/// Single Snowflake SQL REST API v2 typed parameter binding (`{"type": "...", "value": ...}`).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct SnowflakeBinding {
    #[serde(rename = "type")]
    pub binding_type: String,
    pub value: Option<String>,
}

/// Intermediate parameter descriptor parsed from JSON before positional `?` -> `:1` rewriting.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SnowflakeParameter {
    pub name: Option<String>,
    pub binding_type: String,
    pub value: Option<String>,
}

/// Per-statement execution options overriding client session defaults.
#[derive(Clone, Debug, Default)]
pub struct SnowflakeQueryOptions {
    pub context: SnowflakeSessionContext,
    pub wait_timeout_secs: Option<u64>,
    pub query_timeout_ms: Option<u64>,
    pub parameters: Vec<SnowflakeParameter>,
    pub threshold_rows: Option<usize>,
}

/// Decoded tabular query result returned by [`crate::client::SnowflakeClient::execute_statement`].
#[derive(Clone, Debug, Default)]
pub struct SnowflakeQueryResult {
    pub columns: Vec<String>,
    pub schema: Vec<SnowflakeColumnMeta>,
    pub rows: Vec<Vec<SnowflakeCellValue>>,
    pub total_rows: u64,
    pub statement_handle: Option<String>,
    pub num_dml_affected_rows: Option<i64>,
    pub format: String,
    pub partition_count: usize,
    pub sql_state: Option<String>,
}

/// Normalize a binding type name into Snowflake SQL REST API v2 binding type syntax.
pub fn normalize_binding_type(raw: &str) -> Result<String, SnowflakeError> {
    let upper = raw.trim().to_ascii_uppercase();
    let canonical = match upper.as_str() {
        "FIXED" | "INT" | "INTEGER" | "BIGINT" | "SMALLINT" | "TINYINT" | "NUMBER" | "DECIMAL"
        | "NUMERIC" => "FIXED",
        "REAL" | "FLOAT" | "FLOAT4" | "FLOAT8" | "DOUBLE" => "REAL",
        "TEXT" | "STRING" | "VARCHAR" | "CHAR" | "CHARACTER" | "VOID" | "NULL" | "VARIANT"
        | "OBJECT" | "ARRAY" => "TEXT",
        "BOOLEAN" | "BOOL" => "BOOLEAN",
        "BINARY" | "VARBINARY" | "BYTES" => "BINARY",
        "DATE" => "DATE",
        "TIME" => "TIME",
        "TIMESTAMP_NTZ" | "TIMESTAMP" | "DATETIME" => "TIMESTAMP_NTZ",
        "TIMESTAMP_LTZ" => "TIMESTAMP_LTZ",
        "TIMESTAMP_TZ" => "TIMESTAMP_TZ",
        other => {
            return Err(SnowflakeError::InvalidArgument(format!(
                "unsupported Snowflake binding type `{other}`"
            )));
        }
    };
    Ok(canonical.to_string())
}

fn clean_param_name(raw: &str) -> Option<String> {
    let trimmed = raw.trim();
    let stripped = trimmed.strip_prefix(':').unwrap_or(trimmed).trim();
    if stripped.is_empty() {
        None
    } else {
        Some(stripped.to_string())
    }
}

fn json_value_to_binding_string(val: &Value) -> Result<Option<String>, SnowflakeError> {
    match val {
        Value::Null => Ok(None),
        Value::String(s) => Ok(Some(s.clone())),
        Value::Bool(b) => Ok(Some(if *b { "true" } else { "false" }.to_string())),
        Value::Number(n) => Ok(Some(n.to_string())),
        Value::Array(_) | Value::Object(_) => serde_json::to_string(val)
            .map(Some)
            .map_err(|e| SnowflakeError::InvalidArgument(format!("invalid parameter JSON: {e}"))),
    }
}

fn parse_single_parameter(
    item: &Value,
    default_name: Option<String>,
) -> Result<SnowflakeParameter, SnowflakeError> {
    if let Some(obj) = item.as_object()
        && (obj.contains_key("type") || obj.contains_key("value") || obj.contains_key("name"))
    {
        let name = match obj.get("name") {
            Some(Value::String(s)) => clean_param_name(s),
            Some(Value::Null) | None => default_name,
            Some(other) => {
                return Err(SnowflakeError::InvalidArgument(format!(
                    "parameter name must be a string, got {other}"
                )));
            }
        };
        let binding_type = match obj.get("type") {
            Some(Value::String(s)) if !s.trim().is_empty() => normalize_binding_type(s)?,
            Some(Value::Null) | None | Some(Value::String(_)) => "TEXT".to_string(),
            Some(other) => {
                return Err(SnowflakeError::InvalidArgument(format!(
                    "parameter type must be a string, got {other}"
                )));
            }
        };
        let value = match obj.get("value") {
            Some(v) => json_value_to_binding_string(v)?,
            None => None,
        };
        return Ok(SnowflakeParameter {
            name,
            binding_type,
            value,
        });
    }

    let (binding_type, value) = match item {
        Value::Null => ("TEXT".to_string(), None),
        Value::Bool(b) => (
            "BOOLEAN".to_string(),
            Some(if *b { "true" } else { "false" }.to_string()),
        ),
        Value::Number(n) => {
            if n.is_i64() || n.is_u64() {
                ("FIXED".to_string(), Some(n.to_string()))
            } else {
                ("REAL".to_string(), Some(n.to_string()))
            }
        }
        Value::String(s) => ("TEXT".to_string(), Some(s.clone())),
        Value::Array(_) | Value::Object(_) => (
            "TEXT".to_string(),
            Some(serde_json::to_string(item).map_err(|e| {
                SnowflakeError::InvalidArgument(format!("invalid parameter JSON: {e}"))
            })?),
        ),
    };

    Ok(SnowflakeParameter {
        name: default_name,
        binding_type,
        value,
    })
}

/// Parse a JSON array or object of Snowflake query parameter descriptors.
pub fn parse_parameters_json(raw: &str) -> Result<Vec<SnowflakeParameter>, SnowflakeError> {
    let trimmed = raw.trim();
    if trimmed.is_empty() || trimmed == "null" || trimmed == "[]" || trimmed == "{}" {
        return Ok(Vec::new());
    }
    let parsed: Value = serde_json::from_str(trimmed)
        .map_err(|e| SnowflakeError::InvalidArgument(format!("invalid parameters JSON: {e}")))?;
    match parsed {
        Value::Array(items) => {
            let mut out = Vec::with_capacity(items.len());
            for item in &items {
                out.push(parse_single_parameter(item, None)?);
            }
            Ok(out)
        }
        Value::Object(map) => {
            let mut out = Vec::with_capacity(map.len());
            for (key, val) in &map {
                let name = clean_param_name(key).ok_or_else(|| {
                    SnowflakeError::InvalidArgument("parameter name must not be empty".to_string())
                })?;
                out.push(parse_single_parameter(val, Some(name))?);
            }
            Ok(out)
        }
        other => Err(SnowflakeError::InvalidArgument(format!(
            "parameters JSON must be an array or object, got {other}"
        ))),
    }
}

fn is_ident_start(b: u8) -> bool {
    b.is_ascii_alphabetic() || b == b'_'
}

fn is_ident_cont(b: u8) -> bool {
    b.is_ascii_alphanumeric() || b == b'_'
}

fn is_variant_path_prefix(b: u8) -> bool {
    b.is_ascii_alphanumeric() || matches!(b, b'_' | b'"' | b']' | b')' | b':')
}

/// Rewrite positional `?` (or named `:name`) placeholders into Snowflake REST API v2 `:1`, `:2`, ...
/// placeholders and produce the 1-indexed `bindings` map, skipping string literals, quoted
/// identifiers, `$$...$$` dollar-quoted blocks, `--` / `//` line comments, nested `/* ... */`
/// block comments, `::TYPE` casts, and VARIANT path expressions (`payload:name`, `arr[0]:id`,
/// `"doc":type`).
pub fn rewrite_params_for_snowflake_rest(
    sql: &str,
    params: &[SnowflakeParameter],
) -> Result<(String, Option<BTreeMap<String, SnowflakeBinding>>), SnowflakeError> {
    if params.is_empty() {
        return Ok((sql.to_string(), None));
    }

    let has_named = params.iter().any(|p| {
        p.name
            .as_deref()
            .is_some_and(|n| !n.trim().is_empty() && n.trim().parse::<usize>().is_err())
    });
    let has_numeric = params.iter().any(|p| {
        p.name
            .as_deref()
            .is_some_and(|n| !n.trim().is_empty() && n.trim().parse::<usize>().is_ok())
    });
    let has_positional = params
        .iter()
        .any(|p| p.name.as_deref().is_none_or(|n| n.trim().is_empty()));

    if has_named && (has_positional || has_numeric) {
        return Err(SnowflakeError::InvalidArgument(
            "cannot mix named and positional or numeric Snowflake query parameters".to_string(),
        ));
    }

    let mut named_lookup: BTreeMap<&str, &SnowflakeParameter> = BTreeMap::new();
    let mut used_named: BTreeSet<&str> = BTreeSet::new();
    if has_named {
        for p in params {
            if let Some(name) = p.name.as_deref() {
                named_lookup.insert(name, p);
            }
        }
    }

    let bytes = sql.as_bytes();
    let mut out = String::with_capacity(sql.len() + params.len() * 4);
    let mut bindings: BTreeMap<String, SnowflakeBinding> = BTreeMap::new();
    let mut qmark_count = 0usize;
    let mut named_bind_idx = 0usize;
    let mut i = 0usize;

    while i < bytes.len() {
        let b = bytes[i];
        if b == b'\'' || b == b'"' {
            let quote = b;
            out.push(quote as char);
            i += 1;
            while i < bytes.len() {
                let cur = bytes[i];
                if cur == b'\\' && quote == b'\'' && i + 1 < bytes.len() {
                    out.push('\\');
                    let next_ch = sql[i + 1..].chars().next().expect("valid UTF-8");
                    out.push(next_ch);
                    i += 1 + next_ch.len_utf8();
                    continue;
                }
                if cur == quote {
                    out.push(quote as char);
                    i += 1;
                    if i < bytes.len() && bytes[i] == quote {
                        out.push(quote as char);
                        i += 1;
                        continue;
                    }
                    break;
                }
                let ch = sql[i..].chars().next().expect("valid UTF-8");
                out.push(ch);
                i += ch.len_utf8();
            }
            continue;
        }

        if b == b'$' && i + 1 < bytes.len() && bytes[i + 1] == b'$' {
            out.push_str("$$");
            i += 2;
            while i < bytes.len() {
                if bytes[i] == b'$' && i + 1 < bytes.len() && bytes[i + 1] == b'$' {
                    out.push_str("$$");
                    i += 2;
                    break;
                }
                let ch = sql[i..].chars().next().expect("valid UTF-8");
                out.push(ch);
                i += ch.len_utf8();
            }
            continue;
        }

        if (b == b'-' && i + 1 < bytes.len() && bytes[i + 1] == b'-')
            || (b == b'/' && i + 1 < bytes.len() && bytes[i + 1] == b'/')
        {
            out.push(b as char);
            out.push(b as char);
            i += 2;
            while i < bytes.len() {
                let ch = sql[i..].chars().next().expect("valid UTF-8");
                out.push(ch);
                i += ch.len_utf8();
                if ch == '\n' {
                    break;
                }
            }
            continue;
        }

        if b == b'/' && i + 1 < bytes.len() && bytes[i + 1] == b'*' {
            out.push_str("/*");
            i += 2;
            let mut depth = 1usize;
            while i < bytes.len() && depth > 0 {
                if bytes[i] == b'/' && i + 1 < bytes.len() && bytes[i + 1] == b'*' {
                    out.push_str("/*");
                    i += 2;
                    depth += 1;
                    continue;
                }
                if bytes[i] == b'*' && i + 1 < bytes.len() && bytes[i + 1] == b'/' {
                    out.push_str("*/");
                    i += 2;
                    depth -= 1;
                    continue;
                }
                let ch = sql[i..].chars().next().expect("valid UTF-8");
                out.push(ch);
                i += ch.len_utf8();
            }
            continue;
        }

        if b == b'?' {
            if has_named {
                return Err(SnowflakeError::InvalidArgument(
                    "cannot mix positional '?' placeholders with named parameters".to_string(),
                ));
            }
            qmark_count += 1;
            out.push_str(&format!(":{qmark_count}"));
            i += 1;
            continue;
        }

        if has_named && b == b':' {
            let preceded_by_expr = i > 0 && is_variant_path_prefix(bytes[i - 1]);
            let next_is_colon = i + 1 < bytes.len() && bytes[i + 1] == b':';
            if !preceded_by_expr
                && !next_is_colon
                && i + 1 < bytes.len()
                && is_ident_start(bytes[i + 1])
            {
                let start = i + 1;
                let mut end = start + 1;
                while end < bytes.len() && is_ident_cont(bytes[end]) {
                    end += 1;
                }
                let key = &sql[start..end];
                let Some(param) = named_lookup.get(key) else {
                    return Err(SnowflakeError::InvalidArgument(format!(
                        "unresolved named Snowflake query parameter `:{key}`"
                    )));
                };
                used_named.insert(key);
                named_bind_idx += 1;
                out.push_str(&format!(":{named_bind_idx}"));
                bindings.insert(
                    named_bind_idx.to_string(),
                    SnowflakeBinding {
                        binding_type: param.binding_type.clone(),
                        value: param.value.clone(),
                    },
                );
                i = end;
                continue;
            }
        }

        let ch = sql[i..].chars().next().expect("valid UTF-8");
        out.push(ch);
        i += ch.len_utf8();
    }

    if has_named {
        let unused: Vec<&str> = named_lookup
            .keys()
            .copied()
            .filter(|name| !used_named.contains(name))
            .collect();
        if !unused.is_empty() {
            return Err(SnowflakeError::InvalidArgument(format!(
                "unused named Snowflake query parameter(s): {}",
                unused.join(", ")
            )));
        }
        return Ok((out, Some(bindings)));
    }

    if qmark_count > 0 {
        if qmark_count != params.len() {
            return Err(SnowflakeError::InvalidArgument(format!(
                "positional parameter count mismatch: SQL has {qmark_count} '?' placeholder(s), got {} parameter(s)",
                params.len()
            )));
        }
        for (idx, p) in params.iter().enumerate() {
            bindings.insert(
                (idx + 1).to_string(),
                SnowflakeBinding {
                    binding_type: p.binding_type.clone(),
                    value: p.value.clone(),
                },
            );
        }
        return Ok((out, Some(bindings)));
    }

    for (idx, p) in params.iter().enumerate() {
        let key = p
            .name
            .as_deref()
            .filter(|n| n.parse::<usize>().is_ok_and(|num| num >= 1))
            .map(str::to_string)
            .unwrap_or_else(|| (idx + 1).to_string());
        bindings.insert(
            key,
            SnowflakeBinding {
                binding_type: p.binding_type.clone(),
                value: p.value.clone(),
            },
        );
    }

    Ok((out, Some(bindings)))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn serializes_all_snowflake_binding_types_and_null() {
        let raw = r#"[
            {"type": "FIXED", "value": "42"},
            {"type": "REAL", "value": "3.14"},
            {"type": "TEXT", "value": "hello"},
            {"type": "BOOLEAN", "value": "true"},
            {"type": "BINARY", "value": "DEADBEEF"},
            {"type": "DATE", "value": "19723"},
            {"type": "TIME", "value": "45296000000000"},
            {"type": "TIMESTAMP_NTZ", "value": "1704067200000000000"},
            {"type": "TIMESTAMP_TZ", "value": "1704067200000000000 1440"},
            {"type": "TEXT", "value": null}
        ]"#;
        let parsed = parse_parameters_json(raw).expect("parse params");
        assert_eq!(parsed.len(), 10);
        let sql = "SELECT ?, ?, ?, ?, ?, ?, ?, ?, ?, ?";
        let (rewritten, bindings) =
            rewrite_params_for_snowflake_rest(sql, &parsed).expect("rewrite");
        assert_eq!(rewritten, "SELECT :1, :2, :3, :4, :5, :6, :7, :8, :9, :10");
        let bindings = bindings.expect("bindings map");
        assert_eq!(bindings["1"].binding_type, "FIXED");
        assert_eq!(bindings["1"].value.as_deref(), Some("42"));
        assert_eq!(bindings["2"].binding_type, "REAL");
        assert_eq!(bindings["3"].binding_type, "TEXT");
        assert_eq!(bindings["4"].binding_type, "BOOLEAN");
        assert_eq!(bindings["5"].binding_type, "BINARY");
        assert_eq!(bindings["6"].binding_type, "DATE");
        assert_eq!(bindings["7"].binding_type, "TIME");
        assert_eq!(bindings["8"].binding_type, "TIMESTAMP_NTZ");
        assert_eq!(bindings["9"].binding_type, "TIMESTAMP_TZ");
        assert_eq!(bindings["10"].binding_type, "TEXT");
        assert_eq!(bindings["10"].value, None);

        let serialized = serde_json::to_value(&bindings).expect("serialize bindings");
        assert_eq!(serialized["10"]["value"], Value::Null);
    }

    #[test]
    fn rewrites_positional_and_named_skipping_literals_identifiers_dollar_quotes_and_comments() {
        let sql = "SELECT ?, '?', \"?\", $$?$$ -- ?\n/* ? */ , ?";
        let params = vec![
            SnowflakeParameter {
                name: None,
                binding_type: "FIXED".into(),
                value: Some("1".into()),
            },
            SnowflakeParameter {
                name: None,
                binding_type: "TEXT".into(),
                value: Some("a".into()),
            },
        ];
        let (rewritten, bindings) =
            rewrite_params_for_snowflake_rest(sql, &params).expect("rewrite positional");
        assert_eq!(rewritten, "SELECT :1, '?', \"?\", $$?$$ -- ?\n/* ? */ , :2");
        let map = bindings.expect("bindings");
        assert_eq!(map.len(), 2);
        assert_eq!(map["1"].value.as_deref(), Some("1"));
        assert_eq!(map["2"].value.as_deref(), Some("a"));

        let named = parse_parameters_json(r#"{"id": 7, "name": "alice"}"#).expect("named");
        let (named_sql, named_bindings) =
            rewrite_params_for_snowflake_rest("SELECT :id::INTEGER, :name, ':id'", &named)
                .expect("rewrite named");
        assert_eq!(named_sql, "SELECT :1::INTEGER, :2, ':id'");
        let named_map = named_bindings.expect("named bindings");
        assert_eq!(named_map["1"].value.as_deref(), Some("7"));
        assert_eq!(named_map["2"].value.as_deref(), Some("alice"));
    }

    #[test]
    fn rejects_mismatched_or_mixed_parameters() {
        let params = parse_parameters_json("[1]").unwrap();
        assert!(matches!(
            rewrite_params_for_snowflake_rest("SELECT ?, ?", &params),
            Err(SnowflakeError::InvalidArgument(_))
        ));

        let mixed_numeric_named = parse_parameters_json(r#"{"1": 10, "foo": "bar"}"#).unwrap();
        assert!(matches!(
            rewrite_params_for_snowflake_rest("SELECT :foo", &mixed_numeric_named),
            Err(SnowflakeError::InvalidArgument(_))
        ));

        let named = parse_parameters_json(r#"{"id": 7, "unused": "x"}"#).unwrap();
        assert!(matches!(
            rewrite_params_for_snowflake_rest("SELECT :id", &named),
            Err(SnowflakeError::InvalidArgument(_))
        ));

        let single_named = parse_parameters_json(r#"{"id": 7}"#).unwrap();
        assert!(matches!(
            rewrite_params_for_snowflake_rest("SELECT :id, :missing", &single_named),
            Err(SnowflakeError::InvalidArgument(_))
        ));
    }

    #[test]
    fn preserves_variant_paths_double_slash_and_nested_block_comments() {
        let named = parse_parameters_json(r#"{"id": 7, "name": "alice"}"#).unwrap();
        let sql = concat!(
            "SELECT payload:name, arr[0]:id, \"doc\":type, fn():id, ",
            "// :missing_in_line_comment\n",
            "/* outer /* inner :missing_nested */ still comment :name */ ",
            ":id, :name"
        );
        let (rewritten, bindings) =
            rewrite_params_for_snowflake_rest(sql, &named).expect("rewrite");
        assert!(rewritten.contains("payload:name, arr[0]:id, \"doc\":type, fn():id,"));
        assert!(rewritten.contains("// :missing_in_line_comment\n"));
        assert!(rewritten.contains("/* outer /* inner :missing_nested */ still comment :name */ "));
        assert!(rewritten.ends_with(":1, :2"));
        let map = bindings.expect("bindings");
        assert_eq!(map.len(), 2);
        assert_eq!(map["1"].value.as_deref(), Some("7"));
        assert_eq!(map["2"].value.as_deref(), Some("alice"));

        let qmark_with_non_sequential_names = vec![
            SnowflakeParameter {
                name: Some("10".into()),
                binding_type: "FIXED".into(),
                value: Some("100".into()),
            },
            SnowflakeParameter {
                name: Some("20".into()),
                binding_type: "TEXT".into(),
                value: Some("hi".into()),
            },
        ];
        let (q_sql, q_map) =
            rewrite_params_for_snowflake_rest("SELECT ?, ?", &qmark_with_non_sequential_names)
                .expect("sequential qmark keys");
        assert_eq!(q_sql, "SELECT :1, :2");
        let q_map = q_map.expect("qmap");
        assert_eq!(q_map["1"].value.as_deref(), Some("100"));
        assert_eq!(q_map["2"].value.as_deref(), Some("hi"));
        assert!(!q_map.contains_key("10"));
    }
}
