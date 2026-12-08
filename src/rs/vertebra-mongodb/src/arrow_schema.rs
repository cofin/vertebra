//! Arrow column schema parsing, zero-row projection inference, and dotted BSON field lookup.

use std::collections::{HashMap, HashSet};

use arrow_schema::{DataType, Field, Schema, TimeUnit};
use bson::{Bson, Document, RawBsonRef, RawDocument, RawDocumentBuf};

use crate::error::MongoError;

/// Supported Arrow column types for MongoDB document export.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ArrowColumnType {
    Utf8,
    Int32,
    Int64,
    Float64,
    Bool,
    Binary,
    TimestampUsUtc,
    Json,
}

impl ArrowColumnType {
    /// Convert this logical column type into its Arrow [`DataType`].
    pub fn to_arrow_data_type(&self) -> DataType {
        match self {
            Self::Utf8 | Self::Json => DataType::Utf8,
            Self::Int32 => DataType::Int32,
            Self::Int64 => DataType::Int64,
            Self::Float64 => DataType::Float64,
            Self::Bool => DataType::Boolean,
            Self::Binary => DataType::Binary,
            Self::TimestampUsUtc => DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into())),
        }
    }
}

/// Specification mapping a dotted BSON document field path onto an Arrow column.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ArrowFieldSpec {
    pub path: String,
    pub column_name: String,
    pub data_type: ArrowColumnType,
    pub nullable: bool,
}

/// Parse a logical Arrow column type name (case-insensitive) into an [`ArrowColumnType`].
pub fn parse_arrow_column_type(raw: &str) -> Result<ArrowColumnType, MongoError> {
    match raw.trim().to_ascii_lowercase().as_str() {
        "utf8" | "string" => Ok(ArrowColumnType::Utf8),
        "int32" => Ok(ArrowColumnType::Int32),
        "int64" => Ok(ArrowColumnType::Int64),
        "float64" => Ok(ArrowColumnType::Float64),
        "bool" | "boolean" => Ok(ArrowColumnType::Bool),
        "binary" | "bytes" => Ok(ArrowColumnType::Binary),
        "timestamp_us_utc" | "timestamp" | "datetime" => Ok(ArrowColumnType::TimestampUsUtc),
        "json" => Ok(ArrowColumnType::Json),
        _ => Err(MongoError::config(format!(
            "unsupported Arrow column type {raw:?}; expected utf8, int32, int64, float64, bool, binary, timestamp_us_utc, or json"
        ))),
    }
}

/// Parse explicit `(field_path, type_name)` pairs into validated [`ArrowFieldSpec`] definitions.
pub fn parse_schema_specs(specs: &[(String, String)]) -> Result<Vec<ArrowFieldSpec>, MongoError> {
    if specs.is_empty() {
        return Err(MongoError::config(
            "Arrow schema specification must include at least one column",
        ));
    }

    let mut seen: HashSet<&str> = HashSet::with_capacity(specs.len());
    let mut out = Vec::with_capacity(specs.len());

    for (path, raw_type) in specs {
        let trimmed_path = path.trim();
        if trimmed_path.is_empty() {
            return Err(MongoError::config(
                "Arrow schema field path must not be empty",
            ));
        }
        if !seen.insert(trimmed_path) {
            return Err(MongoError::config(format!(
                "duplicate Arrow column name {trimmed_path:?}"
            )));
        }
        let data_type = parse_arrow_column_type(raw_type)?;
        out.push(ArrowFieldSpec {
            path: trimmed_path.to_string(),
            column_name: trimmed_path.to_string(),
            data_type,
            nullable: true,
        });
    }

    Ok(out)
}

fn is_projection_exclude(val: &Bson) -> bool {
    match val {
        Bson::Boolean(false) | Bson::Int32(0) | Bson::Int64(0) => true,
        Bson::Double(d) => *d == 0.0,
        _ => false,
    }
}

fn is_projection_include(val: &Bson) -> bool {
    match val {
        Bson::Boolean(true) => true,
        Bson::Int32(n) => *n != 0,
        Bson::Int64(n) => *n != 0,
        Bson::Double(d) => *d != 0.0,
        _ => false,
    }
}

fn projection_excludes_id(projection: Option<&Document>) -> bool {
    projection
        .and_then(|proj| proj.get("_id"))
        .is_some_and(is_projection_exclude)
}

fn specs_from_projection(projection: Option<&Document>) -> Result<Vec<ArrowFieldSpec>, MongoError> {
    let Some(proj) = projection else {
        return Err(MongoError::config(
            "cannot infer Arrow schema from zero documents without a `schema` or `projection`",
        ));
    };

    let mut id_excluded = false;
    let mut id_included = false;
    let mut keys: Vec<String> = Vec::with_capacity(proj.len() + 1);

    for (key, value) in proj {
        if key == "_id" {
            if is_projection_exclude(value) {
                id_excluded = true;
            } else if is_projection_include(value) {
                id_included = true;
                keys.push(key.clone());
            }
        } else if is_projection_include(value) {
            keys.push(key.clone());
        }
    }

    if keys.is_empty() {
        return Err(MongoError::config(
            "cannot infer Arrow schema from zero documents: projection includes no fields; specify `schema` or an inclusion `projection`",
        ));
    }

    if !id_excluded && !id_included {
        keys.insert(0, "_id".to_string());
    }

    Ok(keys
        .into_iter()
        .map(|key| ArrowFieldSpec {
            path: key.clone(),
            column_name: key,
            data_type: ArrowColumnType::Utf8,
            nullable: true,
        })
        .collect())
}

fn merge_column_type(existing: ArrowColumnType, next: ArrowColumnType) -> ArrowColumnType {
    if existing == next {
        return existing;
    }
    match (existing, next) {
        (ArrowColumnType::Int32, ArrowColumnType::Int64)
        | (ArrowColumnType::Int64, ArrowColumnType::Int32) => ArrowColumnType::Int64,
        _ => ArrowColumnType::Utf8,
    }
}

fn bson_to_inferred_type(value: &Bson) -> Option<ArrowColumnType> {
    match value {
        Bson::Null | Bson::Undefined => None,
        Bson::Boolean(_) => Some(ArrowColumnType::Bool),
        Bson::Int32(_) => Some(ArrowColumnType::Int32),
        Bson::Int64(_) => Some(ArrowColumnType::Int64),
        Bson::Double(_) => Some(ArrowColumnType::Float64),
        Bson::Binary(_) => Some(ArrowColumnType::Binary),
        Bson::DateTime(_) => Some(ArrowColumnType::TimestampUsUtc),
        Bson::Document(_) | Bson::Array(_) => Some(ArrowColumnType::Json),
        Bson::String(_)
        | Bson::ObjectId(_)
        | Bson::Decimal128(_)
        | Bson::RegularExpression(_)
        | Bson::JavaScriptCode(_)
        | Bson::JavaScriptCodeWithScope(_)
        | Bson::Timestamp(_)
        | Bson::Symbol(_)
        | Bson::MinKey
        | Bson::MaxKey
        | Bson::DbPointer(_) => Some(ArrowColumnType::Utf8),
    }
}

fn raw_bson_to_inferred_type(value: RawBsonRef<'_>) -> Option<ArrowColumnType> {
    match value {
        RawBsonRef::Null | RawBsonRef::Undefined => None,
        RawBsonRef::Boolean(_) => Some(ArrowColumnType::Bool),
        RawBsonRef::Int32(_) => Some(ArrowColumnType::Int32),
        RawBsonRef::Int64(_) => Some(ArrowColumnType::Int64),
        RawBsonRef::Double(_) => Some(ArrowColumnType::Float64),
        RawBsonRef::Binary(_) => Some(ArrowColumnType::Binary),
        RawBsonRef::DateTime(_) => Some(ArrowColumnType::TimestampUsUtc),
        RawBsonRef::Document(_) | RawBsonRef::Array(_) => Some(ArrowColumnType::Json),
        RawBsonRef::String(_)
        | RawBsonRef::ObjectId(_)
        | RawBsonRef::Decimal128(_)
        | RawBsonRef::RegularExpression(_)
        | RawBsonRef::JavaScriptCode(_)
        | RawBsonRef::JavaScriptCodeWithScope(_)
        | RawBsonRef::Timestamp(_)
        | RawBsonRef::Symbol(_)
        | RawBsonRef::MinKey
        | RawBsonRef::MaxKey
        | RawBsonRef::DbPointer(_) => Some(ArrowColumnType::Utf8),
    }
}

fn record_inferred_field(
    order: &mut Vec<String>,
    types: &mut HashMap<String, Option<ArrowColumnType>>,
    key: &str,
    inferred: Option<ArrowColumnType>,
) {
    match types.get_mut(key) {
        Some(slot) => {
            if let Some(next_ty) = inferred {
                *slot = Some(match slot.take() {
                    Some(prev_ty) => merge_column_type(prev_ty, next_ty),
                    None => next_ty,
                });
            }
        }
        None => {
            order.push(key.to_string());
            types.insert(key.to_string(), inferred);
        }
    }
}

fn finalize_inferred_specs(
    order: Vec<String>,
    mut types: HashMap<String, Option<ArrowColumnType>>,
    projection: Option<&Document>,
) -> Result<Vec<ArrowFieldSpec>, MongoError> {
    if order.is_empty() {
        return specs_from_projection(projection);
    }
    Ok(order
        .into_iter()
        .map(|key| {
            let data_type = types
                .remove(&key)
                .flatten()
                .unwrap_or(ArrowColumnType::Utf8);
            ArrowFieldSpec {
                path: key.clone(),
                column_name: key,
                data_type,
                nullable: true,
            }
        })
        .collect())
}

/// Infer [`ArrowFieldSpec`] definitions from owned [`bson::Document`] values or a fallback
/// `projection` when `docs` is empty.
pub fn infer_schema_specs(
    docs: &[Document],
    projection: Option<&Document>,
) -> Result<Vec<ArrowFieldSpec>, MongoError> {
    if docs.is_empty() {
        return specs_from_projection(projection);
    }

    let exclude_id = projection_excludes_id(projection);
    let mut order: Vec<String> = Vec::new();
    let mut types: HashMap<String, Option<ArrowColumnType>> = HashMap::new();

    for doc in docs {
        for (key, value) in doc {
            if exclude_id && key == "_id" {
                continue;
            }
            record_inferred_field(&mut order, &mut types, key, bson_to_inferred_type(value));
        }
    }

    finalize_inferred_specs(order, types, projection)
}

/// Infer [`ArrowFieldSpec`] definitions directly by scanning [`bson::RawDocumentBuf`] elements
/// without decoding owned [`bson::Document`] maps.
pub fn infer_schema_specs_from_raw(
    raw_docs: &[RawDocumentBuf],
    projection: Option<&Document>,
) -> Result<Vec<ArrowFieldSpec>, MongoError> {
    if raw_docs.is_empty() {
        return specs_from_projection(projection);
    }

    let exclude_id = projection_excludes_id(projection);
    let mut order: Vec<String> = Vec::new();
    let mut types: HashMap<String, Option<ArrowColumnType>> = HashMap::new();

    for raw_doc in raw_docs {
        for entry_res in raw_doc.iter() {
            let (key, value) = entry_res.map_err(MongoError::from)?;
            let key_str = key.as_str();
            if exclude_id && key_str == "_id" {
                continue;
            }
            record_inferred_field(
                &mut order,
                &mut types,
                key_str,
                raw_bson_to_inferred_type(value),
            );
        }
    }

    finalize_inferred_specs(order, types, projection)
}

/// Resolve a dotted field path (such as `"meta.owner.id"`) in an owned [`bson::Document`].
pub fn lookup_dotted_field<'a>(doc: &'a Document, path: &str) -> Option<&'a Bson> {
    if path.is_empty() {
        return None;
    }
    let mut segments = path.split('.');
    let first = segments.next()?;
    let mut current = doc.get(first)?;
    for segment in segments {
        match current {
            Bson::Document(sub) => {
                current = sub.get(segment)?;
            }
            _ => return None,
        }
    }
    Some(current)
}

/// Resolve a dotted field path directly in a borrowed [`bson::RawDocument`] via
/// [`RawDocument::get`] without decoding sibling fields.
pub fn lookup_dotted_raw_field<'a>(
    doc: &'a RawDocument,
    path: &str,
) -> Result<Option<RawBsonRef<'a>>, MongoError> {
    if path.is_empty() {
        return Ok(None);
    }
    let mut segments = path.split('.');
    let Some(first) = segments.next() else {
        return Ok(None);
    };
    let Some(mut current) = doc.get(first).map_err(MongoError::from)? else {
        return Ok(None);
    };
    for segment in segments {
        match current {
            RawBsonRef::Document(sub) => {
                let Some(next) = sub.get(segment).map_err(MongoError::from)? else {
                    return Ok(None);
                };
                current = next;
            }
            _ => return Ok(None),
        }
    }
    Ok(Some(current))
}

/// Construct an Arrow [`Schema`] from a slice of [`ArrowFieldSpec`] definitions.
pub fn arrow_schema_for(specs: &[ArrowFieldSpec]) -> Schema {
    let fields: Vec<Field> = specs
        .iter()
        .map(|spec| {
            Field::new(
                &spec.column_name,
                spec.data_type.to_arrow_data_type(),
                spec.nullable,
            )
        })
        .collect();
    Schema::new(fields)
}

#[cfg(test)]
mod tests {
    use bson::doc;

    use super::*;

    #[test]
    fn test_parse_column_type_aliases_and_unknown() {
        let cases = [
            ("utf8", ArrowColumnType::Utf8),
            ("STRING", ArrowColumnType::Utf8),
            ("int32", ArrowColumnType::Int32),
            ("Int64", ArrowColumnType::Int64),
            ("float64", ArrowColumnType::Float64),
            ("bool", ArrowColumnType::Bool),
            ("BOOLEAN", ArrowColumnType::Bool),
            ("binary", ArrowColumnType::Binary),
            ("bytes", ArrowColumnType::Binary),
            ("timestamp_us_utc", ArrowColumnType::TimestampUsUtc),
            ("timestamp", ArrowColumnType::TimestampUsUtc),
            ("datetime", ArrowColumnType::TimestampUsUtc),
            ("json", ArrowColumnType::Json),
        ];
        for (raw, expected) in cases {
            assert_eq!(parse_arrow_column_type(raw).unwrap(), expected, "raw={raw}");
        }

        let err = parse_arrow_column_type("decimal256").expect_err("unknown type must fail");
        assert!(matches!(err, MongoError::ImproperConfiguration { .. }));
    }

    #[test]
    fn test_parse_schema_specs_rejects_duplicates() {
        let specs = vec![
            ("id".to_string(), "int64".to_string()),
            ("id".to_string(), "utf8".to_string()),
        ];
        let err = parse_schema_specs(&specs).expect_err("duplicate column must fail");
        assert!(matches!(err, MongoError::ImproperConfiguration { .. }));
    }

    #[test]
    fn test_infer_schema_from_projection_and_mixed_types() {
        let proj_no_id = doc! { "_id": 0, "name": 1, "active": true };
        let empty_specs = infer_schema_specs(&[], Some(&proj_no_id)).expect("projection schema");
        let names: Vec<&str> = empty_specs.iter().map(|s| s.column_name.as_str()).collect();
        assert_eq!(names, vec!["name", "active"]);
        assert!(
            empty_specs
                .iter()
                .all(|s| s.data_type == ArrowColumnType::Utf8 && s.nullable)
        );

        let proj_with_default_id = doc! { "name": 1 };
        let with_id = infer_schema_specs(&[], Some(&proj_with_default_id)).expect("default _id");
        let id_names: Vec<&str> = with_id.iter().map(|s| s.column_name.as_str()).collect();
        assert_eq!(id_names, vec!["_id", "name"]);

        let docs = vec![
            doc! { "n": 1i32, "mixed": 10i32 },
            doc! { "n": 2i64, "mixed": "ten" },
        ];
        let inferred = infer_schema_specs(&docs, None).expect("infer mixed docs");
        assert_eq!(inferred[0].column_name, "n");
        assert_eq!(inferred[0].data_type, ArrowColumnType::Int64);
        assert_eq!(inferred[1].column_name, "mixed");
        assert_eq!(inferred[1].data_type, ArrowColumnType::Utf8);
    }

    #[test]
    fn test_infer_schema_empty_without_projection_errors() {
        let err = infer_schema_specs(&[], None).expect_err("empty without projection must fail");
        assert!(matches!(err, MongoError::ImproperConfiguration { .. }));
        assert!(err.to_string().contains("schema"));
    }

    #[test]
    fn test_dotted_nested_field_lookup() {
        let doc = doc! {
            "meta": {
                "owner": { "id": 42i64 }
            },
            "scalar": "hello",
        };
        let raw = RawDocumentBuf::try_from(&doc).expect("encode raw doc");

        assert_eq!(
            lookup_dotted_field(&doc, "meta.owner.id"),
            Some(&Bson::Int64(42))
        );
        assert_eq!(
            lookup_dotted_raw_field(raw.as_ref(), "meta.owner.id").unwrap(),
            Some(RawBsonRef::Int64(42))
        );

        assert_eq!(lookup_dotted_field(&doc, "meta.missing.id"), None);
        assert_eq!(
            lookup_dotted_raw_field(raw.as_ref(), "meta.missing.id").unwrap(),
            None
        );

        assert_eq!(lookup_dotted_field(&doc, "scalar.nested"), None);
        assert_eq!(
            lookup_dotted_raw_field(raw.as_ref(), "scalar.nested").unwrap(),
            None
        );
    }

    #[test]
    fn test_infer_schema_from_raw_matches_owned() {
        let docs = vec![
            doc! { "a": 1i32, "b": "x", "c": true, "d": { "k": 1 }, "e": Bson::Null },
            doc! { "a": 2i64, "b": 99i32, "c": true, "d": { "k": 2 }, "e": 3.5f64 },
        ];
        let raw_docs: Vec<RawDocumentBuf> = docs
            .iter()
            .map(|d| RawDocumentBuf::try_from(d).expect("encode raw"))
            .collect();

        let owned_specs = infer_schema_specs(&docs, None).expect("owned infer");
        let raw_specs = infer_schema_specs_from_raw(&raw_docs, None).expect("raw infer");
        assert_eq!(raw_specs, owned_specs);

        let proj = doc! { "_id": 0, "x": 1, "y": true };
        let owned_zero = infer_schema_specs(&[], Some(&proj)).expect("owned zero-row");
        let raw_zero = infer_schema_specs_from_raw(&[], Some(&proj)).expect("raw zero-row");
        assert_eq!(raw_zero, owned_zero);

        let schema = arrow_schema_for(&raw_specs);
        assert_eq!(schema.fields().len(), raw_specs.len());
    }
}
