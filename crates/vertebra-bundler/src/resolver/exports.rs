//! Ordered JSON parsing and Node.js `package.json` `exports` condition resolution.

use super::{match_single_wildcard, substitute_wildcard};
use serde::de::{self, Deserialize, Deserializer, MapAccess, SeqAccess, Visitor};
use std::fmt;

const ACTIVE_EXPORT_CONDITIONS: &[&str] = &["import", "browser", "module", "require", "default"];

#[derive(Debug, Clone)]
pub(super) enum OrderedJsonValue {
    Null,
    Bool,
    Number,
    String(String),
    Array(Vec<OrderedJsonValue>),
    Object(Vec<(String, OrderedJsonValue)>),
}

impl OrderedJsonValue {
    pub(super) fn is_null(&self) -> bool {
        matches!(self, Self::Null)
    }

    pub(super) fn as_str(&self) -> Option<&str> {
        match self {
            Self::String(s) => Some(s.as_str()),
            _ => None,
        }
    }

    pub(super) fn get(&self, key: &str) -> Option<&Self> {
        match self {
            Self::Object(entries) => entries.iter().find(|(k, _)| k == key).map(|(_, v)| v),
            _ => None,
        }
    }
}

impl<'de> Deserialize<'de> for OrderedJsonValue {
    fn deserialize<D>(deserializer: D) -> std::result::Result<Self, D::Error>
    where
        D: Deserializer<'de>,
    {
        struct OrderedJsonVisitor;

        impl<'de> Visitor<'de> for OrderedJsonVisitor {
            type Value = OrderedJsonValue;

            fn expecting(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
                formatter.write_str("any valid JSON value")
            }

            fn visit_bool<E>(self, _v: bool) -> std::result::Result<Self::Value, E> {
                Ok(OrderedJsonValue::Bool)
            }

            fn visit_i64<E>(self, _v: i64) -> std::result::Result<Self::Value, E> {
                Ok(OrderedJsonValue::Number)
            }

            fn visit_u64<E>(self, _v: u64) -> std::result::Result<Self::Value, E> {
                Ok(OrderedJsonValue::Number)
            }

            fn visit_f64<E>(self, _v: f64) -> std::result::Result<Self::Value, E> {
                Ok(OrderedJsonValue::Number)
            }

            fn visit_str<E>(self, v: &str) -> std::result::Result<Self::Value, E>
            where
                E: de::Error,
            {
                Ok(OrderedJsonValue::String(v.to_string()))
            }

            fn visit_string<E>(self, v: String) -> std::result::Result<Self::Value, E> {
                Ok(OrderedJsonValue::String(v))
            }

            fn visit_none<E>(self) -> std::result::Result<Self::Value, E> {
                Ok(OrderedJsonValue::Null)
            }

            fn visit_unit<E>(self) -> std::result::Result<Self::Value, E> {
                Ok(OrderedJsonValue::Null)
            }

            fn visit_seq<A>(self, mut seq: A) -> std::result::Result<Self::Value, A::Error>
            where
                A: SeqAccess<'de>,
            {
                let mut items = Vec::new();
                while let Some(elem) = seq.next_element()? {
                    items.push(elem);
                }
                Ok(OrderedJsonValue::Array(items))
            }

            fn visit_map<A>(self, mut map: A) -> std::result::Result<Self::Value, A::Error>
            where
                A: MapAccess<'de>,
            {
                let mut entries = Vec::new();
                while let Some((key, val)) = map.next_entry()? {
                    entries.push((key, val));
                }
                Ok(OrderedJsonValue::Object(entries))
            }
        }

        deserializer.deserialize_any(OrderedJsonVisitor)
    }
}

pub(super) fn resolve_exports_field(exports: &OrderedJsonValue, key: &str) -> Option<String> {
    match exports {
        OrderedJsonValue::String(s) => (key == ".").then(|| s.clone()),
        OrderedJsonValue::Object(entries) => {
            let is_subpath_map = entries.iter().any(|(k, _)| k.starts_with('.'));
            if !is_subpath_map {
                return (key == ".")
                    .then(|| resolve_exports_condition(exports))
                    .flatten();
            }

            if let Some((_, exact)) = entries.iter().find(|(k, _)| k == key) {
                return resolve_exports_condition(exact);
            }

            let mut best_match: Option<((usize, usize), &str, &OrderedJsonValue)> = None;
            for (pattern, target) in entries {
                if !pattern.contains('*') {
                    continue;
                }
                if let Some(captured) = match_single_wildcard(pattern, key) {
                    let prefix_len = pattern.find('*').unwrap_or(0);
                    let suffix_len = pattern.len().saturating_sub(prefix_len + 1);
                    let score = (prefix_len, suffix_len);
                    if best_match.is_none_or(|(best_score, _, _)| score > best_score) {
                        best_match = Some((score, captured, target));
                    }
                }
            }

            if let Some((_, captured, target)) = best_match
                && let Some(resolved) = resolve_exports_condition(target)
            {
                return Some(substitute_wildcard(&resolved, captured));
            }
            None
        }
        OrderedJsonValue::Array(_) => (key == ".")
            .then(|| resolve_exports_condition(exports))
            .flatten(),
        _ => None,
    }
}

pub(super) fn resolve_exports_condition(value: &OrderedJsonValue) -> Option<String> {
    match value {
        OrderedJsonValue::String(s) => Some(s.clone()),
        OrderedJsonValue::Array(items) => items.iter().find_map(resolve_exports_condition),
        OrderedJsonValue::Object(entries) => {
            for (key, child) in entries {
                if ACTIVE_EXPORT_CONDITIONS.contains(&key.as_str())
                    && let Some(resolved) = resolve_exports_condition(child)
                {
                    return Some(resolved);
                }
            }
            None
        }
        _ => None,
    }
}
