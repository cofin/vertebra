//! Shared Databricks value types, HTTP path routing, parameter parsing, and REST placeholder rewriting.

use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::errors::DatabricksError;

/// Transport selection mode between Statement Execution REST v2.0 and HiveServer2 Thrift over HTTP.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum ProtocolMode {
    #[default]
    Auto,
    Rest,
    Thrift,
}

impl ProtocolMode {
    /// Parse a protocol mode string (`"auto"`, `"rest"`, `"thrift"`).
    pub fn parse(raw: &str) -> Result<Self, DatabricksError> {
        match raw.trim().to_ascii_lowercase().as_str() {
            "" | "auto" => Ok(Self::Auto),
            "rest" => Ok(Self::Rest),
            "thrift" => Ok(Self::Thrift),
            other => Err(DatabricksError::InvalidArgument(format!(
                "unsupported Databricks protocol mode `{other}` (expected auto, rest, or thrift)"
            ))),
        }
    }
}

/// Result disposition for Statement Execution REST v2.0 queries.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum ResultDisposition {
    #[default]
    ExternalLinks,
    Inline,
}

impl ResultDisposition {
    /// Parse a disposition name (`"EXTERNAL_LINKS"` or `"INLINE"`).
    pub fn parse(raw: &str) -> Result<Self, DatabricksError> {
        match raw.trim().to_ascii_uppercase().as_str() {
            "" | "EXTERNAL_LINKS" | "EXTERNAL" => Ok(Self::ExternalLinks),
            "INLINE" => Ok(Self::Inline),
            other => Err(DatabricksError::InvalidArgument(format!(
                "unsupported Databricks result disposition `{other}` (expected EXTERNAL_LINKS or INLINE)"
            ))),
        }
    }

    /// Return the Statement Execution REST v2.0 wire value.
    pub fn as_api_str(self) -> &'static str {
        match self {
            Self::ExternalLinks => "EXTERNAL_LINKS",
            Self::Inline => "INLINE",
        }
    }
}

/// Parsed Databricks SQL HTTP path target.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum HttpPathTarget {
    Warehouse {
        warehouse_id: String,
        http_path: String,
    },
    Cluster {
        org_id: String,
        cluster_id: String,
        http_path: String,
    },
    CustomThrift {
        http_path: String,
    },
}

fn is_valid_warehouse_id(id: &str) -> bool {
    !id.is_empty()
        && id
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'_' || b == b'-')
}

fn normalize_http_path(raw: &str) -> String {
    let trimmed = raw.trim();
    let with_leading = if trimmed.starts_with('/') {
        trimmed.to_string()
    } else {
        format!("/{trimmed}")
    };
    let stripped = with_leading.trim_end_matches('/');
    if stripped.is_empty() {
        "/".to_string()
    } else {
        stripped.to_string()
    }
}

/// Parse a Databricks HTTP path and optional explicit warehouse ID into a transport target.
pub fn parse_http_path(
    http_path: &str,
    explicit_warehouse_id: Option<&str>,
    protocol: ProtocolMode,
) -> Result<HttpPathTarget, DatabricksError> {
    let explicit_wh = explicit_warehouse_id
        .map(str::trim)
        .filter(|s| !s.is_empty());
    if let Some(wh) = explicit_wh
        && !is_valid_warehouse_id(wh)
    {
        return Err(DatabricksError::InvalidArgument(format!(
            "invalid Databricks warehouse_id `{wh}`"
        )));
    }

    let trimmed = http_path.trim();
    if trimmed.is_empty() {
        if let Some(wh) = explicit_wh {
            return Ok(HttpPathTarget::Warehouse {
                warehouse_id: wh.to_string(),
                http_path: format!("/sql/1.0/warehouses/{wh}"),
            });
        }
        return Err(DatabricksError::InvalidArgument(
            "Databricks http_path or warehouse_id is required".to_string(),
        ));
    }

    let normalized = normalize_http_path(trimmed);
    let segments: Vec<&str> = normalized
        .trim_start_matches('/')
        .split('/')
        .filter(|s| !s.is_empty())
        .collect();

    if segments.len() == 4
        && segments[0] == "sql"
        && segments[1] == "1.0"
        && (segments[2] == "endpoints" || segments[2] == "warehouses")
        && is_valid_warehouse_id(segments[3])
    {
        return Ok(HttpPathTarget::Warehouse {
            warehouse_id: explicit_wh.unwrap_or(segments[3]).to_string(),
            http_path: normalized,
        });
    }

    if segments.len() == 5
        && segments[0] == "sql"
        && segments[1] == "protocolv1"
        && segments[2] == "o"
        && !segments[3].is_empty()
        && !segments[4].is_empty()
    {
        if let Some(wh) = explicit_wh
            && protocol != ProtocolMode::Thrift
        {
            return Ok(HttpPathTarget::Warehouse {
                warehouse_id: wh.to_string(),
                http_path: normalized,
            });
        }
        if protocol == ProtocolMode::Rest {
            return Err(DatabricksError::InvalidArgument(format!(
                "cluster http_path `{normalized}` requires Thrift protocol or an explicit warehouse_id for REST"
            )));
        }
        return Ok(HttpPathTarget::Cluster {
            org_id: segments[3].to_string(),
            cluster_id: segments[4].to_string(),
            http_path: normalized,
        });
    }

    if protocol == ProtocolMode::Rest {
        if let Some(wh) = explicit_wh {
            return Ok(HttpPathTarget::Warehouse {
                warehouse_id: wh.to_string(),
                http_path: normalized,
            });
        }
        return Err(DatabricksError::InvalidArgument(format!(
            "http_path `{normalized}` is not a SQL warehouse path and no warehouse_id was supplied"
        )));
    }

    Ok(HttpPathTarget::CustomThrift {
        http_path: normalized,
    })
}

/// Decoded scalar or JSON cell value shared by REST and Thrift execution paths.
#[derive(Clone, Debug, PartialEq)]
pub enum DatabricksCellValue {
    Null,
    Bool(bool),
    Int64(i64),
    Float64(f64),
    String(String),
    Bytes(Vec<u8>),
    Json(String),
}

/// Column metadata returned by REST manifests or Thrift result set metadata.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct DatabricksColumnSchema {
    pub name: String,
    pub type_name: String,
    pub type_text: String,
    pub position: usize,
    pub type_precision: Option<i64>,
    pub type_scale: Option<i64>,
    pub nullable: bool,
}

/// Typed SQL parameter descriptor shared across REST v2.0 and Thrift `TSparkParameter`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct DatabricksParameter {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub name: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub value: Option<String>,
    #[serde(rename = "type", skip_serializing_if = "Option::is_none")]
    pub param_type: Option<String>,
}

/// Per-statement execution options shared across REST and Thrift transports.
#[derive(Clone, Debug, Default)]
pub struct DatabricksQueryOptions {
    pub catalog: Option<String>,
    pub schema: Option<String>,
    pub wait_timeout_secs: Option<u64>,
    pub query_timeout_ms: Option<u64>,
    pub disposition: Option<ResultDisposition>,
    pub byte_limit: Option<u64>,
    pub row_limit: Option<u64>,
    pub parameters: Vec<DatabricksParameter>,
}

/// Decoded query result and execution metadata returned by `DatabricksClient::execute_statement`.
#[derive(Clone, Debug, Default)]
pub struct DatabricksQueryResult {
    pub columns: Vec<String>,
    pub schema: Vec<DatabricksColumnSchema>,
    pub rows: Vec<Vec<DatabricksCellValue>>,
    pub total_rows: u64,
    pub total_byte_count: Option<u64>,
    pub truncated: bool,
    pub statement_id: Option<String>,
    pub num_dml_affected_rows: Option<i64>,
    pub disposition: String,
    pub format: String,
    pub compression: Option<String>,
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

fn json_value_to_param_string(val: &Value) -> Result<Option<String>, DatabricksError> {
    match val {
        Value::Null => Ok(None),
        Value::String(s) => Ok(Some(s.clone())),
        Value::Bool(b) => Ok(Some(if *b { "true" } else { "false" }.to_string())),
        Value::Number(n) => Ok(Some(n.to_string())),
        Value::Array(_) | Value::Object(_) => serde_json::to_string(val)
            .map(Some)
            .map_err(|e| DatabricksError::InvalidArgument(format!("invalid parameter JSON: {e}"))),
    }
}

fn parse_single_parameter(
    item: &Value,
    default_name: Option<String>,
) -> Result<DatabricksParameter, DatabricksError> {
    if let Some(obj) = item.as_object()
        && (obj.contains_key("type") || obj.contains_key("value") || obj.contains_key("name"))
    {
        let name = match obj.get("name") {
            Some(Value::String(s)) => clean_param_name(s),
            Some(Value::Null) | None => default_name,
            Some(other) => {
                return Err(DatabricksError::InvalidArgument(format!(
                    "parameter name must be a string, got {other}"
                )));
            }
        };
        let param_type = match obj.get("type") {
            Some(Value::String(s)) => {
                let t = s.trim();
                if t.is_empty() {
                    None
                } else {
                    Some(t.to_string())
                }
            }
            Some(Value::Null) | None => None,
            Some(other) => {
                return Err(DatabricksError::InvalidArgument(format!(
                    "parameter type must be a string, got {other}"
                )));
            }
        };
        let value = match obj.get("value") {
            Some(v) => json_value_to_param_string(v)?,
            None => None,
        };
        return Ok(DatabricksParameter {
            name,
            value,
            param_type,
        });
    }

    let (value, param_type) = match item {
        Value::Null => (None, Some("STRING".to_string())),
        Value::Bool(b) => (
            Some(if *b { "true" } else { "false" }.to_string()),
            Some("BOOLEAN".to_string()),
        ),
        Value::Number(n) => {
            if n.is_i64() || n.is_u64() {
                (Some(n.to_string()), Some("BIGINT".to_string()))
            } else {
                (Some(n.to_string()), Some("DOUBLE".to_string()))
            }
        }
        Value::String(s) => (Some(s.clone()), Some("STRING".to_string())),
        Value::Array(_) | Value::Object(_) => (
            Some(serde_json::to_string(item).map_err(|e| {
                DatabricksError::InvalidArgument(format!("invalid parameter JSON: {e}"))
            })?),
            Some("STRING".to_string()),
        ),
    };

    Ok(DatabricksParameter {
        name: default_name,
        value,
        param_type,
    })
}

/// Parse a JSON array or object of Databricks query parameter descriptors.
pub fn parse_parameters_json(raw: &str) -> Result<Vec<DatabricksParameter>, DatabricksError> {
    let trimmed = raw.trim();
    if trimmed.is_empty() || trimmed == "null" || trimmed == "[]" || trimmed == "{}" {
        return Ok(Vec::new());
    }
    let parsed: Value = serde_json::from_str(trimmed)
        .map_err(|e| DatabricksError::InvalidArgument(format!("invalid parameters JSON: {e}")))?;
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
                    DatabricksError::InvalidArgument("parameter name must not be empty".to_string())
                })?;
                out.push(parse_single_parameter(val, Some(name))?);
            }
            Ok(out)
        }
        other => Err(DatabricksError::InvalidArgument(format!(
            "parameters JSON must be an array or object, got {other}"
        ))),
    }
}

/// Rewrite positional `?` placeholders outside quotes and SQL comments into `:vtb_p<n>` named
/// parameters for Databricks Statement Execution REST API v2.0.
pub fn rewrite_positional_params_for_rest(
    sql: &str,
    params: &[DatabricksParameter],
) -> Result<(String, Vec<DatabricksParameter>), DatabricksError> {
    let has_named = params
        .iter()
        .any(|p| p.name.as_deref().is_some_and(|n| !n.trim().is_empty()));
    let has_positional = params
        .iter()
        .any(|p| p.name.as_deref().is_none_or(|n| n.trim().is_empty()));

    if has_named && has_positional {
        return Err(DatabricksError::InvalidArgument(
            "cannot mix named and positional Databricks query parameters".to_string(),
        ));
    }

    let bytes = sql.as_bytes();
    let mut out = String::with_capacity(sql.len() + params.len() * 8);
    let mut placeholder_count = 0usize;
    let mut i = 0usize;

    while i < bytes.len() {
        let b = bytes[i];
        if b == b'\'' || b == b'"' || b == b'`' {
            let quote = b;
            out.push(quote as char);
            i += 1;
            while i < bytes.len() {
                let cur = bytes[i];
                if cur == b'\\' && quote != b'`' && i + 1 < bytes.len() {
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

        if b == b'-' && i + 1 < bytes.len() && bytes[i + 1] == b'-' {
            out.push_str("--");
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
            while i < bytes.len() {
                if bytes[i] == b'*' && i + 1 < bytes.len() && bytes[i + 1] == b'/' {
                    out.push_str("*/");
                    i += 2;
                    break;
                }
                let ch = sql[i..].chars().next().expect("valid UTF-8");
                out.push(ch);
                i += ch.len_utf8();
            }
            continue;
        }

        if b == b'?' {
            if has_named {
                return Err(DatabricksError::InvalidArgument(
                    "cannot mix positional '?' placeholders with named parameters".to_string(),
                ));
            }
            out.push_str(&format!(":vtb_p{placeholder_count}"));
            placeholder_count += 1;
            i += 1;
            continue;
        }

        let ch = sql[i..].chars().next().expect("valid UTF-8");
        out.push(ch);
        i += ch.len_utf8();
    }

    if has_named {
        let named = params
            .iter()
            .map(|p| DatabricksParameter {
                name: p.name.as_deref().and_then(clean_param_name),
                value: p.value.clone(),
                param_type: p.param_type.clone(),
            })
            .collect();
        return Ok((sql.to_string(), named));
    }

    if placeholder_count != params.len() {
        return Err(DatabricksError::InvalidArgument(format!(
            "positional parameter count mismatch: SQL has {placeholder_count} '?' placeholder(s), got {} parameter(s)",
            params.len()
        )));
    }

    let rewritten_params = params
        .iter()
        .enumerate()
        .map(|(idx, p)| DatabricksParameter {
            name: Some(format!("vtb_p{idx}")),
            value: p.value.clone(),
            param_type: p.param_type.clone(),
        })
        .collect();

    Ok((out, rewritten_params))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_warehouse_cluster_and_custom_http_paths() {
        assert_eq!(
            parse_http_path("/sql/1.0/endpoints/abc123", None, ProtocolMode::Auto).unwrap(),
            HttpPathTarget::Warehouse {
                warehouse_id: "abc123".into(),
                http_path: "/sql/1.0/endpoints/abc123".into(),
            }
        );
        assert_eq!(
            parse_http_path(" /sql/1.0/warehouses/wh-9/ ", None, ProtocolMode::Auto).unwrap(),
            HttpPathTarget::Warehouse {
                warehouse_id: "wh-9".into(),
                http_path: "/sql/1.0/warehouses/wh-9".into(),
            }
        );
        assert_eq!(
            parse_http_path("sql/protocolv1/o/12345/0102-abc", None, ProtocolMode::Auto).unwrap(),
            HttpPathTarget::Cluster {
                org_id: "12345".into(),
                cluster_id: "0102-abc".into(),
                http_path: "/sql/protocolv1/o/12345/0102-abc".into(),
            }
        );
        assert!(matches!(
            parse_http_path("/sql/protocolv1/o/12345/0102-abc", None, ProtocolMode::Rest),
            Err(DatabricksError::InvalidArgument(_))
        ));
        assert_eq!(
            parse_http_path(
                "/sql/protocolv1/o/12345/0102-abc",
                Some("wh-override"),
                ProtocolMode::Rest
            )
            .unwrap(),
            HttpPathTarget::Warehouse {
                warehouse_id: "wh-override".into(),
                http_path: "/sql/protocolv1/o/12345/0102-abc".into(),
            }
        );
        assert_eq!(
            parse_http_path("", Some("wh_42"), ProtocolMode::Auto).unwrap(),
            HttpPathTarget::Warehouse {
                warehouse_id: "wh_42".into(),
                http_path: "/sql/1.0/warehouses/wh_42".into(),
            }
        );
        assert_eq!(
            parse_http_path("/sql/2.0/custom", None, ProtocolMode::Thrift).unwrap(),
            HttpPathTarget::CustomThrift {
                http_path: "/sql/2.0/custom".into(),
            }
        );
        assert!(matches!(
            parse_http_path("/sql/2.0/custom", None, ProtocolMode::Rest),
            Err(DatabricksError::InvalidArgument(_))
        ));
    }

    #[test]
    fn rewrites_positional_params_skipping_literals_identifiers_and_comments() {
        let sql = "SELECT ?, '?', `?`, \"?\" -- ?\n/* ? */ , ?";
        let params = vec![
            DatabricksParameter {
                name: None,
                value: Some("10".into()),
                param_type: Some("INT".into()),
            },
            DatabricksParameter {
                name: None,
                value: Some("hello".into()),
                param_type: Some("STRING".into()),
            },
        ];
        let (rewritten, out_params) = rewrite_positional_params_for_rest(sql, &params).unwrap();
        assert_eq!(
            rewritten,
            "SELECT :vtb_p0, '?', `?`, \"?\" -- ?\n/* ? */ , :vtb_p1"
        );
        assert_eq!(out_params[0].name.as_deref(), Some("vtb_p0"));
        assert_eq!(out_params[1].name.as_deref(), Some("vtb_p1"));

        let named_params = vec![DatabricksParameter {
            name: Some(":user_id".into()),
            value: Some("7".into()),
            param_type: Some("INT".into()),
        }];
        let (named_sql, normalized) = rewrite_positional_params_for_rest(
            "SELECT * FROM t WHERE id = :user_id",
            &named_params,
        )
        .unwrap();
        assert_eq!(named_sql, "SELECT * FROM t WHERE id = :user_id");
        assert_eq!(normalized[0].name.as_deref(), Some("user_id"));

        assert!(matches!(
            rewrite_positional_params_for_rest("SELECT ?, ?", &params[..1]),
            Err(DatabricksError::InvalidArgument(_))
        ));
        assert!(matches!(
            rewrite_positional_params_for_rest(
                "SELECT ?, :a",
                &[params[0].clone(), named_params[0].clone()]
            ),
            Err(DatabricksError::InvalidArgument(_))
        ));
    }

    #[test]
    fn parses_parameters_json_and_omits_null_value_on_serialize() {
        let parsed = parse_parameters_json(
            r#"[{"name":"p1","type":"STRING","value":null},{"name":"p2","type":"INT","value":"42"}]"#,
        )
        .unwrap();
        assert_eq!(parsed.len(), 2);
        assert_eq!(parsed[0].name.as_deref(), Some("p1"));
        assert_eq!(parsed[0].value, None);
        assert_eq!(parsed[0].param_type.as_deref(), Some("STRING"));

        let serialized = serde_json::to_value(&parsed[0]).unwrap();
        assert!(serialized.get("value").is_none());
        assert_eq!(
            serialized.get("type").and_then(Value::as_str),
            Some("STRING")
        );

        assert!(matches!(
            parse_parameters_json("{bad json"),
            Err(DatabricksError::InvalidArgument(_))
        ));
    }
}
