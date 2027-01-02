//! Standard DuckLake SQL catalog DDL, inlined data tables, and Arrow <-> DuckLake type mapping.

use std::collections::HashMap;
use std::sync::Arc;

use arrow_schema::{DataType, Field, Schema, SchemaRef, TimeUnit};

use crate::ducklake::sql_backend::DuckLakeSqlDialect;
use crate::error::LakeError;
use crate::scan::ScalarValue;

/// DuckLake catalog specification version emitted into `ducklake_metadata`.
pub const DUCKLAKE_SPEC_VERSION: &str = "0.2";

/// Validate a SQL identifier before interpolating it into DuckLake DDL.
pub fn validate_sql_identifier(ident: &str) -> Result<(), LakeError> {
    if ident.is_empty() || ident.len() > 128 {
        return Err(LakeError::InvalidInput(format!(
            "SQL identifier '{ident}' must be 1..=128 characters"
        )));
    }
    let mut chars = ident.chars();
    let Some(first) = chars.next() else {
        return Err(LakeError::InvalidInput(
            "SQL identifier must not be empty".to_string(),
        ));
    };
    if !(first.is_ascii_alphabetic() || first == '_') {
        return Err(LakeError::InvalidInput(format!(
            "SQL identifier '{ident}' must start with an ASCII letter or '_'"
        )));
    }
    if !chars.all(|c| c.is_ascii_alphanumeric() || c == '_') {
        return Err(LakeError::InvalidInput(format!(
            "SQL identifier '{ident}' contains invalid characters"
        )));
    }
    Ok(())
}

/// Return the standard DuckLake inlined data table name for `(table_id, schema_version)`.
#[must_use]
pub fn ducklake_inlined_table_name(table_id: i64, schema_version: i64) -> String {
    format!("ducklake_inlined_data_{table_id}_{schema_version}")
}

/// Generate dialect-specific `CREATE TABLE IF NOT EXISTS` statements for all 10 standard
/// DuckLake catalog tables.
#[must_use]
pub fn init_catalog_ddl(dialect: DuckLakeSqlDialect) -> Vec<String> {
    let bi = dialect.bigint_type();
    let vc = dialect.varchar_type();
    let tx = dialect.text_type();
    let bl = dialect.boolean_type();
    let ts = dialect.timestamp_type();
    let if_not_exists = if dialect == DuckLakeSqlDialect::Oracle {
        ""
    } else {
        "IF NOT EXISTS "
    };

    vec![
        format!(
            "CREATE TABLE {if_not_exists}ducklake_metadata(\
             {key} {vc} NOT NULL, {value} {tx} NOT NULL, scope {vc}, scope_id {bi})",
            key = dialect.quote_ident("key"),
            value = dialect.quote_ident("value"),
        ),
        format!(
            "CREATE TABLE {if_not_exists}ducklake_snapshot(\
             snapshot_id {bi} PRIMARY KEY, snapshot_time {ts}, \
             schema_version {bi}, next_catalog_id {bi}, next_file_id {bi})"
        ),
        format!(
            "CREATE TABLE {if_not_exists}ducklake_snapshot_changes(\
             snapshot_id {bi} PRIMARY KEY, changes_made {tx})"
        ),
        format!(
            "CREATE TABLE {if_not_exists}ducklake_schema(\
             schema_id {bi} PRIMARY KEY, schema_uuid {vc}, \
             begin_snapshot {bi}, end_snapshot {bi}, \
             schema_name {vc}, path {tx}, path_is_relative {bl})"
        ),
        format!(
            "CREATE TABLE {if_not_exists}ducklake_table(\
             table_id {bi}, table_uuid {vc}, \
             begin_snapshot {bi}, end_snapshot {bi}, \
             schema_id {bi}, table_name {vc}, path {tx}, path_is_relative {bl})"
        ),
        format!(
            "CREATE TABLE {if_not_exists}ducklake_column(\
             column_id {bi}, begin_snapshot {bi}, end_snapshot {bi}, \
             table_id {bi}, column_order {bi}, column_name {vc}, \
             column_type {vc}, initial_default {tx}, default_value {tx}, \
             nulls_allowed {bl}, parent_column {bi})"
        ),
        format!(
            "CREATE TABLE {if_not_exists}ducklake_data_file(\
             data_file_id {bi} PRIMARY KEY, table_id {bi}, \
             begin_snapshot {bi}, end_snapshot {bi}, file_order {bi}, \
             path {tx}, path_is_relative {bl}, file_format {vc}, \
             record_count {bi}, file_size_bytes {bi}, footer_size {bi}, \
             row_id_start {bi}, partition_id {bi}, encryption_key {vc}, \
             partial_file_info {tx}, mapping_id {bi})"
        ),
        format!(
            "CREATE TABLE {if_not_exists}ducklake_delete_file(\
             delete_file_id {bi} PRIMARY KEY, table_id {bi}, \
             begin_snapshot {bi}, end_snapshot {bi}, data_file_id {bi}, \
             path {tx}, path_is_relative {bl}, format {vc}, \
             delete_count {bi}, file_size_bytes {bi}, footer_size {bi}, \
             encryption_key {vc})"
        ),
        format!(
            "CREATE TABLE {if_not_exists}ducklake_file_column_stats(\
             data_file_id {bi}, table_id {bi}, column_id {bi}, \
             column_size_bytes {bi}, value_count {bi}, null_count {bi}, \
             min_value {tx}, max_value {tx}, contains_nan {bl})"
        ),
        format!(
            "CREATE TABLE {if_not_exists}ducklake_inlined_data_tables(\
             table_id {bi}, table_name {vc}, schema_version {bi})"
        ),
    ]
}

/// Generate DDL for an inlined data table storing small writes directly in the SQL catalog.
pub fn create_inlined_table_ddl(
    dialect: DuckLakeSqlDialect,
    table_id: i64,
    schema_version: i64,
    schema: &Schema,
) -> Result<String, LakeError> {
    let table_name = ducklake_inlined_table_name(table_id, schema_version);
    validate_sql_identifier(&table_name)?;
    let bi = dialect.bigint_type();
    let if_not_exists = if dialect == DuckLakeSqlDialect::Oracle {
        ""
    } else {
        "IF NOT EXISTS "
    };
    let mut cols = vec![
        format!("row_id {bi} NOT NULL"),
        format!("begin_snapshot {bi} NOT NULL"),
        format!("end_snapshot {bi}"),
    ];
    for field in schema.fields() {
        validate_sql_identifier(field.name())?;
        let col_ty = arrow_type_to_sql_ddl(dialect, field.data_type());
        cols.push(format!("{} {col_ty}", dialect.quote_ident(field.name())));
    }
    Ok(format!(
        "CREATE TABLE {if_not_exists}{} ({})",
        dialect.quote_ident(&table_name),
        cols.join(", ")
    ))
}

fn arrow_type_to_sql_ddl(dialect: DuckLakeSqlDialect, dt: &DataType) -> &'static str {
    match dt {
        DataType::Boolean => dialect.boolean_type(),
        DataType::Int8
        | DataType::Int16
        | DataType::Int32
        | DataType::Int64
        | DataType::Date32
        | DataType::Time64(_)
        | DataType::Timestamp(_, _) => dialect.bigint_type(),
        DataType::Float32 | DataType::Float64 => dialect.double_type(),
        DataType::Binary | DataType::LargeBinary | DataType::FixedSizeBinary(_) => {
            dialect.blob_type()
        }
        _ => dialect.text_type(),
    }
}

/// Convert an Arrow [`DataType`] + field metadata into its DuckLake SQL catalog type string.
pub fn arrow_type_to_ducklake(
    dt: &DataType,
    metadata: &arrow_schema::Metadata,
) -> Result<String, LakeError> {
    match dt {
        DataType::Boolean => Ok("boolean".to_string()),
        DataType::Int8 | DataType::Int16 | DataType::Int32 => Ok("int32".to_string()),
        DataType::Int64 => Ok("int64".to_string()),
        DataType::Float32 => Ok("float32".to_string()),
        DataType::Float64 => Ok("float64".to_string()),
        DataType::Decimal128(p, s) => Ok(format!("decimal({p},{s})")),
        DataType::Utf8 | DataType::LargeUtf8 => Ok("varchar".to_string()),
        DataType::FixedSizeBinary(16)
            if metadata
                .get("ARROW:extension:name")
                .is_some_and(|n| n == "arrow.uuid") =>
        {
            Ok("uuid".to_string())
        }
        DataType::Binary | DataType::LargeBinary | DataType::FixedSizeBinary(_) => {
            Ok("blob".to_string())
        }
        DataType::Date32 => Ok("date".to_string()),
        DataType::Time64(TimeUnit::Microsecond) => Ok("time".to_string()),
        DataType::Timestamp(TimeUnit::Microsecond, None) => Ok("timestamp".to_string()),
        DataType::Timestamp(TimeUnit::Microsecond, Some(_)) => Ok("timestamptz".to_string()),
        other => Err(LakeError::InvalidSchema(format!(
            "unsupported Arrow data type for DuckLake column: {other:?}"
        ))),
    }
}

/// Convert a DuckLake SQL catalog type string back into an Arrow [`DataType`] + field metadata.
pub fn ducklake_type_to_arrow(raw: &str) -> Result<(DataType, HashMap<String, String>), LakeError> {
    let lower = raw.trim().to_ascii_lowercase();
    let mut meta = HashMap::new();
    let dt = match lower.as_str() {
        "boolean" | "bool" => DataType::Boolean,
        "int32" | "int" | "integer" => DataType::Int32,
        "int64" | "bigint" | "long" => DataType::Int64,
        "float32" | "float" => DataType::Float32,
        "float64" | "double" => DataType::Float64,
        "varchar" | "string" | "text" => DataType::Utf8,
        "blob" | "binary" | "bytea" => DataType::Binary,
        "date" => DataType::Date32,
        "time" => DataType::Time64(TimeUnit::Microsecond),
        "timestamp" => DataType::Timestamp(TimeUnit::Microsecond, None),
        "timestamptz" | "timestamp with time zone" => {
            DataType::Timestamp(TimeUnit::Microsecond, Some(Arc::from("UTC")))
        }
        "uuid" => {
            meta.insert("ARROW:extension:name".to_string(), "arrow.uuid".to_string());
            DataType::FixedSizeBinary(16)
        }
        _ => {
            if let Some(inner) = lower
                .strip_prefix("decimal(")
                .and_then(|s| s.strip_suffix(')'))
            {
                let (p_str, s_str) = inner.split_once(',').ok_or_else(|| {
                    LakeError::InvalidSchema(format!("invalid DuckLake decimal type '{raw}'"))
                })?;
                let p = p_str.trim().parse::<u8>().map_err(|_| {
                    LakeError::InvalidSchema(format!("invalid decimal precision '{raw}'"))
                })?;
                let s = s_str.trim().parse::<i8>().map_err(|_| {
                    LakeError::InvalidSchema(format!("invalid decimal scale '{raw}'"))
                })?;
                DataType::Decimal128(p, s)
            } else {
                return Err(LakeError::InvalidSchema(format!(
                    "unsupported DuckLake column type '{raw}'"
                )));
            }
        }
    };
    Ok((dt, meta))
}

/// Build an Arrow [`SchemaRef`] from ordered `(column_id, column_name, column_type, nulls_allowed)` tuples.
pub fn ducklake_columns_to_arrow_schema(
    columns: &[(i64, String, String, bool)],
) -> Result<SchemaRef, LakeError> {
    let mut fields = Vec::with_capacity(columns.len());
    for (col_id, name, ty_str, nullable) in columns {
        let (dt, mut meta) = ducklake_type_to_arrow(ty_str)?;
        meta.insert("PARQUET:field_id".to_string(), col_id.to_string());
        fields.push(Field::new(name, dt, *nullable).with_metadata(meta));
    }
    Ok(Arc::new(Schema::new(fields)))
}

/// Encode a [`ScalarValue`] as a DuckLake `ducklake_file_column_stats.{min_value, max_value}` text string.
#[must_use]
pub fn scalar_to_stat_string(val: &ScalarValue) -> String {
    match val {
        ScalarValue::Bool(b) => b.to_string(),
        ScalarValue::Int32(v) | ScalarValue::Date32(v) => v.to_string(),
        ScalarValue::Int64(v) | ScalarValue::Time64Micros(v) | ScalarValue::TimestampMicros(v) => {
            v.to_string()
        }
        ScalarValue::Float32(v) => v.to_string(),
        ScalarValue::Float64(v) => v.to_string(),
        ScalarValue::Decimal128 { value, .. } => value.to_string(),
        ScalarValue::String(s) => s.clone(),
        ScalarValue::Binary(b) => hex_encode(b),
        ScalarValue::Uuid(u) => uuid::Uuid::from_bytes(*u).to_string(),
    }
}

/// Decode a DuckLake `min_value`/`max_value` text string into a typed [`ScalarValue`].
#[must_use]
pub fn stat_string_to_scalar(raw: &str, dt: &DataType) -> Option<ScalarValue> {
    match dt {
        DataType::Boolean => match raw.to_ascii_lowercase().as_str() {
            "true" | "1" => Some(ScalarValue::Bool(true)),
            "false" | "0" => Some(ScalarValue::Bool(false)),
            _ => None,
        },
        DataType::Int32 => raw.parse::<i32>().ok().map(ScalarValue::Int32),
        DataType::Int64 => raw.parse::<i64>().ok().map(ScalarValue::Int64),
        DataType::Float32 => raw.parse::<f32>().ok().map(ScalarValue::Float32),
        DataType::Float64 => raw.parse::<f64>().ok().map(ScalarValue::Float64),
        DataType::Decimal128(precision, scale) => {
            raw.parse::<i128>()
                .ok()
                .map(|value| ScalarValue::Decimal128 {
                    value,
                    precision: *precision,
                    scale: *scale,
                })
        }
        DataType::Utf8 | DataType::LargeUtf8 => Some(ScalarValue::String(raw.to_string())),
        DataType::Date32 => raw.parse::<i32>().ok().map(ScalarValue::Date32),
        DataType::Time64(TimeUnit::Microsecond) => {
            raw.parse::<i64>().ok().map(ScalarValue::Time64Micros)
        }
        DataType::Timestamp(TimeUnit::Microsecond, _) => {
            raw.parse::<i64>().ok().map(ScalarValue::TimestampMicros)
        }
        DataType::FixedSizeBinary(16) => uuid::Uuid::parse_str(raw)
            .ok()
            .map(|u| ScalarValue::Uuid(*u.as_bytes())),
        DataType::Binary | DataType::LargeBinary => hex_decode(raw).map(ScalarValue::Binary),
        _ => None,
    }
}

fn hex_encode(bytes: &[u8]) -> String {
    let mut out = String::with_capacity(bytes.len() * 2);
    for b in bytes {
        out.push_str(&format!("{b:02x}"));
    }
    out
}

fn hex_decode(s: &str) -> Option<Vec<u8>> {
    if !s.len().is_multiple_of(2) {
        return None;
    }
    let mut out = Vec::with_capacity(s.len() / 2);
    let bytes = s.as_bytes();
    for pair in bytes.as_chunks::<2>().0 {
        let hex_str = std::str::from_utf8(pair).ok()?;
        out.push(u8::from_str_radix(hex_str, 16).ok()?);
    }
    Some(out)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn init_catalog_ddl_covers_all_five_dialects() {
        for dialect in [
            DuckLakeSqlDialect::Sqlite,
            DuckLakeSqlDialect::Postgres,
            DuckLakeSqlDialect::DuckDb,
            DuckLakeSqlDialect::Mysql,
            DuckLakeSqlDialect::Oracle,
        ] {
            let stmts = init_catalog_ddl(dialect);
            assert_eq!(stmts.len(), 10);
            assert!(stmts.iter().any(|s| s.contains("ducklake_metadata")));
            assert!(stmts.iter().any(|s| s.contains("ducklake_snapshot")));
            assert!(stmts.iter().any(|s| s.contains("ducklake_data_file")));
            assert!(stmts.iter().any(|s| s.contains("ducklake_delete_file")));
            assert!(
                stmts
                    .iter()
                    .any(|s| s.contains("ducklake_file_column_stats"))
            );
            assert!(
                stmts
                    .iter()
                    .any(|s| s.contains("ducklake_inlined_data_tables"))
            );
        }
    }

    #[test]
    fn identifier_validation_rejects_injection() {
        assert!(validate_sql_identifier("valid_table_1").is_ok());
        assert!(validate_sql_identifier("bad; DROP TABLE x").is_err());
        assert!(validate_sql_identifier("1leading_digit").is_err());
        assert!(validate_sql_identifier("").is_err());
    }
}
