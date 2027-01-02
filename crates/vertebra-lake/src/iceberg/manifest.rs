//! Pure-Rust Apache Iceberg v1/v2 Avro manifest-list and manifest codecs plus Appendix D bounds.

use std::collections::HashMap;
use std::io::Cursor;

use apache_avro::types::Value as AvroValue;
use apache_avro::{Codec, Reader, Schema as AvroSchema, Writer};
use arrow_schema::{DataType, TimeUnit};
use serde::{Deserialize, Serialize};

use crate::error::LakeError;
use crate::iceberg::metadata::{IcebergPartitionSpec, IcebergSchema};
use crate::partition::{i128_to_minimal_be_bytes, minimal_be_bytes_to_i128};
use crate::scan::ScalarValue;

/// Per-partition-field summary stored in an Iceberg manifest list entry.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct FieldSummary {
    pub contains_null: bool,
    pub contains_nan: Option<bool>,
    pub lower_bound: Option<Vec<u8>>,
    pub upper_bound: Option<Vec<u8>>,
}

/// Single entry inside an Iceberg Avro manifest list (`snap-*.avro`).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ManifestListEntry {
    pub manifest_path: String,
    pub manifest_length: i64,
    pub partition_spec_id: i32,
    /// `0` = data manifest, `1` = delete manifest (Iceberg v2; defaults to `0` in v1).
    pub content: i32,
    pub sequence_number: i64,
    pub min_sequence_number: i64,
    pub added_snapshot_id: i64,
    pub added_files_count: i32,
    pub existing_files_count: i32,
    pub deleted_files_count: i32,
    pub added_rows_count: i64,
    pub existing_rows_count: i64,
    pub deleted_rows_count: i64,
    pub partitions: Vec<FieldSummary>,
}

/// Status of an entry inside an Iceberg manifest file.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum ManifestStatus {
    Existing = 0,
    Added = 1,
    Deleted = 2,
}

impl ManifestStatus {
    fn from_i32(v: i32) -> Result<Self, LakeError> {
        match v {
            0 => Ok(Self::Existing),
            1 => Ok(Self::Added),
            2 => Ok(Self::Deleted),
            other => Err(LakeError::Avro(format!("invalid manifest status {other}"))),
        }
    }
}

/// Content type of a file listed in an Iceberg v2 manifest.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum DataFileContent {
    Data = 0,
    PositionDeletes = 1,
    EqualityDeletes = 2,
}

impl DataFileContent {
    fn from_i32(v: i32) -> Result<Self, LakeError> {
        match v {
            0 => Ok(Self::Data),
            1 => Ok(Self::PositionDeletes),
            2 => Ok(Self::EqualityDeletes),
            other => Err(LakeError::Avro(format!(
                "invalid Iceberg data_file content {other}"
            ))),
        }
    }
}

/// Data or delete file record inside an Iceberg Avro manifest.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct IcebergDataFile {
    pub content: DataFileContent,
    pub file_path: String,
    pub file_format: String,
    pub partition: HashMap<String, Option<ScalarValue>>,
    pub record_count: i64,
    pub file_size_in_bytes: i64,
    pub column_sizes: HashMap<i32, i64>,
    pub value_counts: HashMap<i32, i64>,
    pub null_value_counts: HashMap<i32, i64>,
    pub nan_value_counts: HashMap<i32, i64>,
    pub lower_bounds: HashMap<i32, Vec<u8>>,
    pub upper_bounds: HashMap<i32, Vec<u8>>,
    pub equality_ids: Vec<i32>,
    pub sort_order_id: Option<i32>,
}

/// Single entry inside an Iceberg Avro manifest (`*-m*.avro`).
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct ManifestEntry {
    pub status: ManifestStatus,
    pub snapshot_id: Option<i64>,
    pub sequence_number: Option<i64>,
    pub file_sequence_number: Option<i64>,
    pub data_file: IcebergDataFile,
}

/// Encode a [`ScalarValue`] into Apache Iceberg Appendix D single-value binary serialization.
#[must_use]
pub fn encode_iceberg_single_value(value: &ScalarValue) -> Vec<u8> {
    match value {
        ScalarValue::Bool(b) => vec![u8::from(*b)],
        ScalarValue::Int32(v) | ScalarValue::Date32(v) => v.to_le_bytes().to_vec(),
        ScalarValue::Int64(v) | ScalarValue::Time64Micros(v) | ScalarValue::TimestampMicros(v) => {
            v.to_le_bytes().to_vec()
        }
        ScalarValue::Float32(v) => v.to_le_bytes().to_vec(),
        ScalarValue::Float64(v) => v.to_le_bytes().to_vec(),
        ScalarValue::Decimal128 { value, .. } => i128_to_minimal_be_bytes(*value),
        ScalarValue::String(s) => s.as_bytes().to_vec(),
        ScalarValue::Binary(b) => b.clone(),
        ScalarValue::Uuid(u) => u.to_vec(),
    }
}

/// Decode Apache Iceberg Appendix D single-value binary bytes into a typed [`ScalarValue`].
pub fn decode_iceberg_single_value(
    bytes: &[u8],
    data_type: &DataType,
) -> Result<ScalarValue, LakeError> {
    decode_iceberg_single_value_for_field(
        bytes,
        data_type,
        matches!(data_type, DataType::FixedSizeBinary(16)),
    )
}

/// Decode Apache Iceberg Appendix D single-value binary bytes while distinguishing UUID from
/// non-UUID `fixed[16]` binary columns.
pub fn decode_iceberg_single_value_for_field(
    bytes: &[u8],
    data_type: &DataType,
    is_uuid: bool,
) -> Result<ScalarValue, LakeError> {
    match data_type {
        DataType::Boolean => {
            if bytes.is_empty() {
                return Err(LakeError::Avro("empty boolean bound".to_string()));
            }
            Ok(ScalarValue::Bool(bytes[0] != 0))
        }
        DataType::Int32 => {
            let arr: [u8; 4] = bytes.try_into().map_err(|_| {
                LakeError::Avro(format!("invalid int32 bound length {}", bytes.len()))
            })?;
            Ok(ScalarValue::Int32(i32::from_le_bytes(arr)))
        }
        DataType::Date32 => {
            let arr: [u8; 4] = bytes.try_into().map_err(|_| {
                LakeError::Avro(format!("invalid date32 bound length {}", bytes.len()))
            })?;
            Ok(ScalarValue::Date32(i32::from_le_bytes(arr)))
        }
        DataType::Int64 => {
            let arr: [u8; 8] = bytes.try_into().map_err(|_| {
                LakeError::Avro(format!("invalid int64 bound length {}", bytes.len()))
            })?;
            Ok(ScalarValue::Int64(i64::from_le_bytes(arr)))
        }
        DataType::Time64(TimeUnit::Microsecond) => {
            let arr: [u8; 8] = bytes.try_into().map_err(|_| {
                LakeError::Avro(format!("invalid time64 bound length {}", bytes.len()))
            })?;
            Ok(ScalarValue::Time64Micros(i64::from_le_bytes(arr)))
        }
        DataType::Timestamp(TimeUnit::Microsecond, _) => {
            let arr: [u8; 8] = bytes.try_into().map_err(|_| {
                LakeError::Avro(format!("invalid timestamp bound length {}", bytes.len()))
            })?;
            Ok(ScalarValue::TimestampMicros(i64::from_le_bytes(arr)))
        }
        DataType::Float32 => {
            let arr: [u8; 4] = bytes.try_into().map_err(|_| {
                LakeError::Avro(format!("invalid float32 bound length {}", bytes.len()))
            })?;
            Ok(ScalarValue::Float32(f32::from_le_bytes(arr)))
        }
        DataType::Float64 => {
            let arr: [u8; 8] = bytes.try_into().map_err(|_| {
                LakeError::Avro(format!("invalid float64 bound length {}", bytes.len()))
            })?;
            Ok(ScalarValue::Float64(f64::from_le_bytes(arr)))
        }
        DataType::Decimal128(precision, scale) => {
            let value = minimal_be_bytes_to_i128(bytes)?;
            Ok(ScalarValue::Decimal128 {
                value,
                precision: *precision,
                scale: *scale,
            })
        }
        DataType::Utf8 | DataType::LargeUtf8 => {
            let s = std::str::from_utf8(bytes)
                .map_err(|e| LakeError::Avro(format!("invalid UTF-8 string bound: {e}")))?;
            Ok(ScalarValue::String(s.to_string()))
        }
        DataType::FixedSizeBinary(16) if is_uuid => {
            let arr: [u8; 16] = bytes.try_into().map_err(|_| {
                LakeError::Avro(format!("invalid uuid bound length {}", bytes.len()))
            })?;
            Ok(ScalarValue::Uuid(arr))
        }
        DataType::Binary | DataType::LargeBinary | DataType::FixedSizeBinary(_) => {
            Ok(ScalarValue::Binary(bytes.to_vec()))
        }
        other => Err(LakeError::Unsupported(format!(
            "cannot decode Iceberg single value for Arrow type {other:?}"
        ))),
    }
}

const MANIFEST_LIST_V2_SCHEMA: &str = r#"{
  "type": "record",
  "name": "manifest_file",
  "fields": [
    {"name": "manifest_path", "type": "string", "field-id": 500},
    {"name": "manifest_length", "type": "long", "field-id": 501},
    {"name": "partition_spec_id", "type": "int", "field-id": 502},
    {"name": "content", "type": "int", "default": 0, "field-id": 517},
    {"name": "sequence_number", "type": "long", "default": 0, "field-id": 515},
    {"name": "min_sequence_number", "type": "long", "default": 0, "field-id": 516},
    {"name": "added_snapshot_id", "type": "long", "field-id": 503},
    {"name": "added_files_count", "type": "int", "default": 0, "field-id": 504},
    {"name": "existing_files_count", "type": "int", "default": 0, "field-id": 505},
    {"name": "deleted_files_count", "type": "int", "default": 0, "field-id": 506},
    {"name": "added_rows_count", "type": "long", "default": 0, "field-id": 512},
    {"name": "existing_rows_count", "type": "long", "default": 0, "field-id": 513},
    {"name": "deleted_rows_count", "type": "long", "default": 0, "field-id": 514},
    {
      "name": "partitions",
      "type": [
        "null",
        {
          "type": "array",
          "items": {
            "type": "record",
            "name": "r508",
            "fields": [
              {"name": "contains_null", "type": "boolean", "field-id": 509},
              {"name": "contains_nan", "type": ["null", "boolean"], "default": null, "field-id": 518},
              {"name": "lower_bound", "type": ["null", "bytes"], "default": null, "field-id": 510},
              {"name": "upper_bound", "type": ["null", "bytes"], "default": null, "field-id": 511}
            ]
          },
          "element-id": 508
        }
      ],
      "default": null,
      "field-id": 507
    }
  ]
}"#;

fn build_manifest_avro_schema(
    spec: &IcebergPartitionSpec,
    schema: &IcebergSchema,
) -> Result<AvroSchema, LakeError> {
    let mut partition_fields = Vec::with_capacity(spec.fields.len());
    for pf in &spec.fields {
        let avro_ty = partition_field_avro_type(pf.source_id, &pf.transform, schema);
        partition_fields.push(serde_json::json!({
            "name": pf.name,
            "type": ["null", avro_ty],
            "default": null,
            "field-id": pf.field_id,
        }));
    }

    let manifest_schema_json = serde_json::json!({
        "type": "record",
        "name": "manifest_entry",
        "fields": [
            {"name": "status", "type": "int", "field-id": 0},
            {"name": "snapshot_id", "type": ["null", "long"], "default": null, "field-id": 1},
            {"name": "sequence_number", "type": ["null", "long"], "default": null, "field-id": 3},
            {"name": "file_sequence_number", "type": ["null", "long"], "default": null, "field-id": 4},
            {
                "name": "data_file",
                "field-id": 2,
                "type": {
                    "type": "record",
                    "name": "r2",
                    "fields": [
                        {"name": "content", "type": "int", "default": 0, "field-id": 134},
                        {"name": "file_path", "type": "string", "field-id": 100},
                        {"name": "file_format", "type": "string", "field-id": 101},
                        {
                            "name": "partition",
                            "field-id": 102,
                            "type": {
                                "type": "record",
                                "name": "r102",
                                "fields": partition_fields
                            }
                        },
                        {"name": "record_count", "type": "long", "field-id": 103},
                        {"name": "file_size_in_bytes", "type": "long", "field-id": 104},
                        {
                            "name": "column_sizes",
                            "type": ["null", int_long_map_schema("k117_v118", 117, 118)],
                            "default": null,
                            "field-id": 108
                        },
                        {
                            "name": "value_counts",
                            "type": ["null", int_long_map_schema("k119_v120", 119, 120)],
                            "default": null,
                            "field-id": 109
                        },
                        {
                            "name": "null_value_counts",
                            "type": ["null", int_long_map_schema("k121_v122", 121, 122)],
                            "default": null,
                            "field-id": 110
                        },
                        {
                            "name": "nan_value_counts",
                            "type": ["null", int_long_map_schema("k138_v139", 138, 139)],
                            "default": null,
                            "field-id": 137
                        },
                        {
                            "name": "lower_bounds",
                            "type": ["null", int_bytes_map_schema("k126_v127", 126, 127)],
                            "default": null,
                            "field-id": 125
                        },
                        {
                            "name": "upper_bounds",
                            "type": ["null", int_bytes_map_schema("k129_v130", 129, 130)],
                            "default": null,
                            "field-id": 128
                        },
                        {
                            "name": "equality_ids",
                            "type": ["null", {"type": "array", "items": "int", "element-id": 136}],
                            "default": null,
                            "field-id": 135
                        },
                        {
                            "name": "sort_order_id",
                            "type": ["null", "int"],
                            "default": null,
                            "field-id": 140
                        }
                    ]
                }
            }
        ]
    });

    AvroSchema::parse_str(&manifest_schema_json.to_string())
        .map_err(|e| LakeError::Avro(format!("failed to parse Iceberg manifest Avro schema: {e}")))
}

fn int_long_map_schema(name: &str, key_id: i32, val_id: i32) -> serde_json::Value {
    serde_json::json!({
        "type": "array",
        "logicalType": "map",
        "items": {
            "type": "record",
            "name": name,
            "fields": [
                {"name": "key", "type": "int", "field-id": key_id},
                {"name": "value", "type": "long", "field-id": val_id}
            ]
        }
    })
}

fn int_bytes_map_schema(name: &str, key_id: i32, val_id: i32) -> serde_json::Value {
    serde_json::json!({
        "type": "array",
        "logicalType": "map",
        "items": {
            "type": "record",
            "name": name,
            "fields": [
                {"name": "key", "type": "int", "field-id": key_id},
                {"name": "value", "type": "bytes", "field-id": val_id}
            ]
        }
    })
}

fn partition_field_avro_type(
    source_id: i32,
    transform: &str,
    schema: &IcebergSchema,
) -> serde_json::Value {
    let lower = transform.trim().to_ascii_lowercase();
    if lower.starts_with("bucket[") || matches!(lower.as_str(), "year" | "month" | "day" | "hour") {
        return serde_json::json!("int");
    }
    if lower == "void" {
        return serde_json::json!("int");
    }
    if let Some(field) = schema.field_by_id(source_id)
        && let crate::iceberg::metadata::IcebergType::Primitive(p) = &field.field_type
    {
        let p_lower = p.to_ascii_lowercase();
        if p_lower.starts_with("decimal(") || p_lower.starts_with("fixed[") {
            return serde_json::json!("bytes");
        }
        return match p_lower.as_str() {
            "boolean" => serde_json::json!("boolean"),
            "int" | "date" => serde_json::json!("int"),
            "long" | "time" | "timestamp" | "timestamptz" => serde_json::json!("long"),
            "float" => serde_json::json!("float"),
            "double" => serde_json::json!("double"),
            "binary" | "uuid" => serde_json::json!("bytes"),
            _ => serde_json::json!("string"),
        };
    }
    serde_json::json!("string")
}

/// Serialize Iceberg manifest list entries into an Avro OCF byte buffer.
pub fn write_manifest_list(
    entries: &[ManifestListEntry],
    format_version: i32,
) -> Result<Vec<u8>, LakeError> {
    let avro_schema = AvroSchema::parse_str(MANIFEST_LIST_V2_SCHEMA)
        .map_err(|e| LakeError::Avro(format!("invalid manifest-list Avro schema: {e}")))?;
    let mut writer =
        Writer::with_codec(&avro_schema, Vec::new(), Codec::Deflate(Default::default()))
            .map_err(|e| LakeError::Avro(format!("failed to create Avro writer: {e}")))?;
    writer
        .add_user_metadata("format-version".to_string(), format_version.to_string())
        .map_err(|e| LakeError::Avro(format!("failed setting Avro metadata: {e}")))?;

    for entry in entries {
        let partitions_val = if entry.partitions.is_empty() {
            AvroValue::Union(0, Box::new(AvroValue::Null))
        } else {
            let items: Vec<AvroValue> = entry
                .partitions
                .iter()
                .map(|p| {
                    AvroValue::Record(vec![
                        (
                            "contains_null".to_string(),
                            AvroValue::Boolean(p.contains_null),
                        ),
                        (
                            "contains_nan".to_string(),
                            match p.contains_nan {
                                Some(b) => AvroValue::Union(1, Box::new(AvroValue::Boolean(b))),
                                None => AvroValue::Union(0, Box::new(AvroValue::Null)),
                            },
                        ),
                        (
                            "lower_bound".to_string(),
                            match &p.lower_bound {
                                Some(b) => {
                                    AvroValue::Union(1, Box::new(AvroValue::Bytes(b.clone())))
                                }
                                None => AvroValue::Union(0, Box::new(AvroValue::Null)),
                            },
                        ),
                        (
                            "upper_bound".to_string(),
                            match &p.upper_bound {
                                Some(b) => {
                                    AvroValue::Union(1, Box::new(AvroValue::Bytes(b.clone())))
                                }
                                None => AvroValue::Union(0, Box::new(AvroValue::Null)),
                            },
                        ),
                    ])
                })
                .collect();
            AvroValue::Union(1, Box::new(AvroValue::Array(items)))
        };

        let record = AvroValue::Record(vec![
            (
                "manifest_path".to_string(),
                AvroValue::String(entry.manifest_path.clone()),
            ),
            (
                "manifest_length".to_string(),
                AvroValue::Long(entry.manifest_length),
            ),
            (
                "partition_spec_id".to_string(),
                AvroValue::Int(entry.partition_spec_id),
            ),
            ("content".to_string(), AvroValue::Int(entry.content)),
            (
                "sequence_number".to_string(),
                AvroValue::Long(entry.sequence_number),
            ),
            (
                "min_sequence_number".to_string(),
                AvroValue::Long(entry.min_sequence_number),
            ),
            (
                "added_snapshot_id".to_string(),
                AvroValue::Long(entry.added_snapshot_id),
            ),
            (
                "added_files_count".to_string(),
                AvroValue::Int(entry.added_files_count),
            ),
            (
                "existing_files_count".to_string(),
                AvroValue::Int(entry.existing_files_count),
            ),
            (
                "deleted_files_count".to_string(),
                AvroValue::Int(entry.deleted_files_count),
            ),
            (
                "added_rows_count".to_string(),
                AvroValue::Long(entry.added_rows_count),
            ),
            (
                "existing_rows_count".to_string(),
                AvroValue::Long(entry.existing_rows_count),
            ),
            (
                "deleted_rows_count".to_string(),
                AvroValue::Long(entry.deleted_rows_count),
            ),
            ("partitions".to_string(), partitions_val),
        ]);
        writer
            .append_value(record)
            .map_err(|e| LakeError::Avro(format!("failed appending manifest list entry: {e}")))?;
    }

    writer
        .into_inner()
        .map_err(|e| LakeError::Avro(format!("failed finishing manifest list Avro buffer: {e}")))
}

/// Read an Iceberg v1 or v2 Avro OCF manifest list by field name.
pub fn read_manifest_list(bytes: &[u8]) -> Result<Vec<ManifestListEntry>, LakeError> {
    let reader = Reader::new(Cursor::new(bytes))
        .map_err(|e| LakeError::Avro(format!("failed to read Avro manifest list: {e}")))?;
    let mut out = Vec::new();
    for item in reader {
        let val = item
            .map_err(|e| LakeError::Avro(format!("failed decoding manifest list record: {e}")))?;
        let fields = record_fields(&val)?;
        let manifest_path = get_string(fields, "manifest_path")?.ok_or_else(|| {
            LakeError::Avro("manifest list entry missing manifest_path".to_string())
        })?;
        let manifest_length = get_i64(fields, "manifest_length")?.unwrap_or(0);
        let partition_spec_id = get_i32(fields, "partition_spec_id")?.unwrap_or(0);
        let content = get_i32(fields, "content")?.unwrap_or(0);
        let sequence_number = get_i64(fields, "sequence_number")?.unwrap_or(0);
        let min_sequence_number = get_i64(fields, "min_sequence_number")?.unwrap_or(0);
        let added_snapshot_id = get_i64(fields, "added_snapshot_id")?.unwrap_or(0);
        let added_files_count = get_i32(fields, "added_files_count")?.unwrap_or(0);
        let existing_files_count = get_i32(fields, "existing_files_count")?.unwrap_or(0);
        let deleted_files_count = get_i32(fields, "deleted_files_count")?.unwrap_or(0);
        let added_rows_count = get_i64(fields, "added_rows_count")?.unwrap_or(0);
        let existing_rows_count = get_i64(fields, "existing_rows_count")?.unwrap_or(0);
        let deleted_rows_count = get_i64(fields, "deleted_rows_count")?.unwrap_or(0);

        let mut partitions = Vec::new();
        if let Some(AvroValue::Array(items)) = find_unwrapped(fields, "partitions") {
            for elem in items {
                let pf = record_fields(elem)?;
                partitions.push(FieldSummary {
                    contains_null: get_bool(pf, "contains_null")?.unwrap_or(true),
                    contains_nan: get_bool(pf, "contains_nan")?,
                    lower_bound: get_bytes(pf, "lower_bound")?,
                    upper_bound: get_bytes(pf, "upper_bound")?,
                });
            }
        }

        out.push(ManifestListEntry {
            manifest_path,
            manifest_length,
            partition_spec_id,
            content,
            sequence_number,
            min_sequence_number,
            added_snapshot_id,
            added_files_count,
            existing_files_count,
            deleted_files_count,
            added_rows_count,
            existing_rows_count,
            deleted_rows_count,
            partitions,
        });
    }
    Ok(out)
}

/// Serialize Iceberg manifest entries into an Avro OCF byte buffer.
pub fn write_manifest(
    schema: &IcebergSchema,
    spec: &IcebergPartitionSpec,
    entries: &[ManifestEntry],
    format_version: i32,
) -> Result<Vec<u8>, LakeError> {
    let avro_schema = build_manifest_avro_schema(spec, schema)?;
    let mut writer =
        Writer::with_codec(&avro_schema, Vec::new(), Codec::Deflate(Default::default()))
            .map_err(|e| LakeError::Avro(format!("failed to create manifest Avro writer: {e}")))?;

    let content_label = if entries
        .first()
        .is_some_and(|e| e.data_file.content != DataFileContent::Data)
    {
        "deletes"
    } else {
        "data"
    };
    writer
        .add_user_metadata("format-version".to_string(), format_version.to_string())
        .map_err(|e| LakeError::Avro(format!("failed setting Avro metadata: {e}")))?;
    writer
        .add_user_metadata("content".to_string(), content_label)
        .map_err(|e| LakeError::Avro(format!("failed setting Avro metadata: {e}")))?;
    writer
        .add_user_metadata("schema".to_string(), serde_json::to_string(schema)?)
        .map_err(|e| LakeError::Avro(format!("failed setting Avro metadata: {e}")))?;
    writer
        .add_user_metadata(
            "partition-spec".to_string(),
            serde_json::to_string(&spec.fields)?,
        )
        .map_err(|e| LakeError::Avro(format!("failed setting Avro metadata: {e}")))?;
    writer
        .add_user_metadata("partition-spec-id".to_string(), spec.spec_id.to_string())
        .map_err(|e| LakeError::Avro(format!("failed setting Avro metadata: {e}")))?;

    for entry in entries {
        let df = &entry.data_file;
        let partition_record = AvroValue::Record(
            spec.fields
                .iter()
                .map(|pf| {
                    let val = df
                        .partition
                        .get(&pf.name)
                        .and_then(Option::as_ref)
                        .map_or(AvroValue::Union(0, Box::new(AvroValue::Null)), |s| {
                            AvroValue::Union(1, Box::new(scalar_to_avro(s)))
                        });
                    (pf.name.clone(), val)
                })
                .collect(),
        );

        let df_record = AvroValue::Record(vec![
            ("content".to_string(), AvroValue::Int(df.content as i32)),
            (
                "file_path".to_string(),
                AvroValue::String(df.file_path.clone()),
            ),
            (
                "file_format".to_string(),
                AvroValue::String(df.file_format.clone()),
            ),
            ("partition".to_string(), partition_record),
            ("record_count".to_string(), AvroValue::Long(df.record_count)),
            (
                "file_size_in_bytes".to_string(),
                AvroValue::Long(df.file_size_in_bytes),
            ),
            (
                "column_sizes".to_string(),
                encode_int_long_map(&df.column_sizes),
            ),
            (
                "value_counts".to_string(),
                encode_int_long_map(&df.value_counts),
            ),
            (
                "null_value_counts".to_string(),
                encode_int_long_map(&df.null_value_counts),
            ),
            (
                "nan_value_counts".to_string(),
                encode_int_long_map(&df.nan_value_counts),
            ),
            (
                "lower_bounds".to_string(),
                encode_int_bytes_map(&df.lower_bounds),
            ),
            (
                "upper_bounds".to_string(),
                encode_int_bytes_map(&df.upper_bounds),
            ),
            (
                "equality_ids".to_string(),
                if df.equality_ids.is_empty() {
                    AvroValue::Union(0, Box::new(AvroValue::Null))
                } else {
                    AvroValue::Union(
                        1,
                        Box::new(AvroValue::Array(
                            df.equality_ids
                                .iter()
                                .copied()
                                .map(AvroValue::Int)
                                .collect(),
                        )),
                    )
                },
            ),
            (
                "sort_order_id".to_string(),
                match df.sort_order_id {
                    Some(id) => AvroValue::Union(1, Box::new(AvroValue::Int(id))),
                    None => AvroValue::Union(0, Box::new(AvroValue::Null)),
                },
            ),
        ]);

        let entry_record = AvroValue::Record(vec![
            ("status".to_string(), AvroValue::Int(entry.status as i32)),
            (
                "snapshot_id".to_string(),
                match entry.snapshot_id {
                    Some(id) => AvroValue::Union(1, Box::new(AvroValue::Long(id))),
                    None => AvroValue::Union(0, Box::new(AvroValue::Null)),
                },
            ),
            (
                "sequence_number".to_string(),
                match entry.sequence_number {
                    Some(id) => AvroValue::Union(1, Box::new(AvroValue::Long(id))),
                    None => AvroValue::Union(0, Box::new(AvroValue::Null)),
                },
            ),
            (
                "file_sequence_number".to_string(),
                match entry.file_sequence_number {
                    Some(id) => AvroValue::Union(1, Box::new(AvroValue::Long(id))),
                    None => AvroValue::Union(0, Box::new(AvroValue::Null)),
                },
            ),
            ("data_file".to_string(), df_record),
        ]);

        writer
            .append_value(entry_record)
            .map_err(|e| LakeError::Avro(format!("failed appending manifest entry: {e}")))?;
    }

    writer
        .into_inner()
        .map_err(|e| LakeError::Avro(format!("failed finishing manifest Avro buffer: {e}")))
}

/// Read an Iceberg v1 or v2 Avro OCF manifest file by field name.
pub fn read_manifest(bytes: &[u8]) -> Result<Vec<ManifestEntry>, LakeError> {
    let reader = Reader::new(Cursor::new(bytes))
        .map_err(|e| LakeError::Avro(format!("failed to read Avro manifest: {e}")))?;
    let mut out = Vec::new();
    for item in reader {
        let val =
            item.map_err(|e| LakeError::Avro(format!("failed decoding manifest entry: {e}")))?;
        let fields = record_fields(&val)?;
        let status = ManifestStatus::from_i32(get_i32(fields, "status")?.unwrap_or(1))?;
        let snapshot_id = get_i64(fields, "snapshot_id")?;
        let sequence_number = get_i64(fields, "sequence_number")?;
        let file_sequence_number = get_i64(fields, "file_sequence_number")?;

        let df_val = find_unwrapped(fields, "data_file")
            .ok_or_else(|| LakeError::Avro("manifest entry missing data_file".to_string()))?;
        let df_fields = record_fields(df_val)?;

        let content = DataFileContent::from_i32(get_i32(df_fields, "content")?.unwrap_or(0))?;
        let file_path = get_string(df_fields, "file_path")?
            .ok_or_else(|| LakeError::Avro("data_file missing file_path".to_string()))?;
        let file_format =
            get_string(df_fields, "file_format")?.unwrap_or_else(|| "PARQUET".to_string());
        let record_count = get_i64(df_fields, "record_count")?.unwrap_or(0);
        let file_size_in_bytes = get_i64(df_fields, "file_size_in_bytes")?.unwrap_or(0);

        let mut partition = HashMap::new();
        if let Some(AvroValue::Record(part_fields)) = find_unwrapped(df_fields, "partition") {
            for (name, pval) in part_fields {
                partition.insert(name.clone(), avro_to_scalar(unwrap_union(pval)));
            }
        }

        let column_sizes = decode_int_long_map(find_unwrapped(df_fields, "column_sizes"))?;
        let value_counts = decode_int_long_map(find_unwrapped(df_fields, "value_counts"))?;
        let null_value_counts =
            decode_int_long_map(find_unwrapped(df_fields, "null_value_counts"))?;
        let nan_value_counts = decode_int_long_map(find_unwrapped(df_fields, "nan_value_counts"))?;
        let lower_bounds = decode_int_bytes_map(find_unwrapped(df_fields, "lower_bounds"))?;
        let upper_bounds = decode_int_bytes_map(find_unwrapped(df_fields, "upper_bounds"))?;

        let mut equality_ids = Vec::new();
        if let Some(AvroValue::Array(ids)) = find_unwrapped(df_fields, "equality_ids") {
            for id_val in ids {
                if let AvroValue::Int(i) = unwrap_union(id_val) {
                    equality_ids.push(*i);
                }
            }
        }
        let sort_order_id = get_i32(df_fields, "sort_order_id")?;

        out.push(ManifestEntry {
            status,
            snapshot_id,
            sequence_number,
            file_sequence_number,
            data_file: IcebergDataFile {
                content,
                file_path,
                file_format,
                partition,
                record_count,
                file_size_in_bytes,
                column_sizes,
                value_counts,
                null_value_counts,
                nan_value_counts,
                lower_bounds,
                upper_bounds,
                equality_ids,
                sort_order_id,
            },
        });
    }
    Ok(out)
}

fn scalar_to_avro(value: &ScalarValue) -> AvroValue {
    match value {
        ScalarValue::Bool(b) => AvroValue::Boolean(*b),
        ScalarValue::Int32(v) | ScalarValue::Date32(v) => AvroValue::Int(*v),
        ScalarValue::Int64(v) | ScalarValue::Time64Micros(v) | ScalarValue::TimestampMicros(v) => {
            AvroValue::Long(*v)
        }
        ScalarValue::Float32(v) => AvroValue::Float(*v),
        ScalarValue::Float64(v) => AvroValue::Double(*v),
        ScalarValue::String(s) => AvroValue::String(s.clone()),
        ScalarValue::Binary(b) => AvroValue::Bytes(b.clone()),
        ScalarValue::Uuid(u) => AvroValue::Bytes(u.to_vec()),
        ScalarValue::Decimal128 { value, .. } => AvroValue::Bytes(i128_to_minimal_be_bytes(*value)),
    }
}

fn avro_to_scalar(val: &AvroValue) -> Option<ScalarValue> {
    match val {
        AvroValue::Null => None,
        AvroValue::Boolean(b) => Some(ScalarValue::Bool(*b)),
        AvroValue::Int(i) | AvroValue::Date(i) => Some(ScalarValue::Int32(*i)),
        AvroValue::Long(l)
        | AvroValue::TimeMicros(l)
        | AvroValue::TimestampMicros(l)
        | AvroValue::LocalTimestampMicros(l) => Some(ScalarValue::Int64(*l)),
        AvroValue::Float(f) => Some(ScalarValue::Float32(*f)),
        AvroValue::Double(d) => Some(ScalarValue::Float64(*d)),
        AvroValue::String(s) => Some(ScalarValue::String(s.clone())),
        AvroValue::Bytes(b) | AvroValue::Fixed(_, b) => Some(ScalarValue::Binary(b.clone())),
        AvroValue::Uuid(u) => Some(ScalarValue::Uuid(*u.as_bytes())),
        _ => None,
    }
}

fn encode_int_long_map(map: &HashMap<i32, i64>) -> AvroValue {
    if map.is_empty() {
        return AvroValue::Union(0, Box::new(AvroValue::Null));
    }
    let mut keys: Vec<i32> = map.keys().copied().collect();
    keys.sort_unstable();
    let items: Vec<AvroValue> = keys
        .into_iter()
        .map(|k| {
            AvroValue::Record(vec![
                ("key".to_string(), AvroValue::Int(k)),
                ("value".to_string(), AvroValue::Long(map[&k])),
            ])
        })
        .collect();
    AvroValue::Union(1, Box::new(AvroValue::Array(items)))
}

fn encode_int_bytes_map(map: &HashMap<i32, Vec<u8>>) -> AvroValue {
    if map.is_empty() {
        return AvroValue::Union(0, Box::new(AvroValue::Null));
    }
    let mut keys: Vec<i32> = map.keys().copied().collect();
    keys.sort_unstable();
    let items: Vec<AvroValue> = keys
        .into_iter()
        .map(|k| {
            AvroValue::Record(vec![
                ("key".to_string(), AvroValue::Int(k)),
                ("value".to_string(), AvroValue::Bytes(map[&k].clone())),
            ])
        })
        .collect();
    AvroValue::Union(1, Box::new(AvroValue::Array(items)))
}

fn decode_int_long_map(val: Option<&AvroValue>) -> Result<HashMap<i32, i64>, LakeError> {
    let mut out = HashMap::new();
    let Some(v) = val else {
        return Ok(out);
    };
    match v {
        AvroValue::Null => {}
        AvroValue::Array(items) => {
            for item in items {
                let fields = record_fields(item)?;
                if let (Some(k), Some(val)) = (get_i32(fields, "key")?, get_i64(fields, "value")?) {
                    out.insert(k, val);
                }
            }
        }
        AvroValue::Map(m) => {
            for (k, mv) in m {
                if let Ok(ki) = k.parse::<i32>()
                    && let AvroValue::Long(lv) = unwrap_union(mv)
                {
                    out.insert(ki, *lv);
                }
            }
        }
        _ => {}
    }
    Ok(out)
}

fn decode_int_bytes_map(val: Option<&AvroValue>) -> Result<HashMap<i32, Vec<u8>>, LakeError> {
    let mut out = HashMap::new();
    let Some(v) = val else {
        return Ok(out);
    };
    match v {
        AvroValue::Null => {}
        AvroValue::Array(items) => {
            for item in items {
                let fields = record_fields(item)?;
                if let (Some(k), Some(val)) = (get_i32(fields, "key")?, get_bytes(fields, "value")?)
                {
                    out.insert(k, val);
                }
            }
        }
        AvroValue::Map(m) => {
            for (k, mv) in m {
                if let Ok(ki) = k.parse::<i32>()
                    && let AvroValue::Bytes(bv) = unwrap_union(mv)
                {
                    out.insert(ki, bv.clone());
                }
            }
        }
        _ => {}
    }
    Ok(out)
}

fn unwrap_union(mut val: &AvroValue) -> &AvroValue {
    while let AvroValue::Union(_, inner) = val {
        val = inner.as_ref();
    }
    val
}

fn record_fields(val: &AvroValue) -> Result<&[(String, AvroValue)], LakeError> {
    match unwrap_union(val) {
        AvroValue::Record(fields) => Ok(fields),
        other => Err(LakeError::Avro(format!(
            "expected Avro record, got {other:?}"
        ))),
    }
}

fn find_unwrapped<'a>(fields: &'a [(String, AvroValue)], name: &str) -> Option<&'a AvroValue> {
    fields
        .iter()
        .find(|(k, _)| k == name)
        .map(|(_, v)| unwrap_union(v))
}

fn get_string(fields: &[(String, AvroValue)], name: &str) -> Result<Option<String>, LakeError> {
    match find_unwrapped(fields, name) {
        None | Some(AvroValue::Null) => Ok(None),
        Some(AvroValue::String(s)) => Ok(Some(s.clone())),
        Some(other) => Err(LakeError::Avro(format!(
            "expected string for field '{name}', got {other:?}"
        ))),
    }
}

fn get_bool(fields: &[(String, AvroValue)], name: &str) -> Result<Option<bool>, LakeError> {
    match find_unwrapped(fields, name) {
        None | Some(AvroValue::Null) => Ok(None),
        Some(AvroValue::Boolean(b)) => Ok(Some(*b)),
        Some(other) => Err(LakeError::Avro(format!(
            "expected bool for field '{name}', got {other:?}"
        ))),
    }
}

fn get_i32(fields: &[(String, AvroValue)], name: &str) -> Result<Option<i32>, LakeError> {
    match find_unwrapped(fields, name) {
        None | Some(AvroValue::Null) => Ok(None),
        Some(AvroValue::Int(i)) => Ok(Some(*i)),
        Some(AvroValue::Long(l)) => i32::try_from(*l)
            .map(Some)
            .map_err(|_| LakeError::Avro(format!("i32 overflow in field '{name}': {l}"))),
        Some(other) => Err(LakeError::Avro(format!(
            "expected int for field '{name}', got {other:?}"
        ))),
    }
}

fn get_i64(fields: &[(String, AvroValue)], name: &str) -> Result<Option<i64>, LakeError> {
    match find_unwrapped(fields, name) {
        None | Some(AvroValue::Null) => Ok(None),
        Some(AvroValue::Long(l)) => Ok(Some(*l)),
        Some(AvroValue::Int(i)) => Ok(Some(i64::from(*i))),
        Some(other) => Err(LakeError::Avro(format!(
            "expected long for field '{name}', got {other:?}"
        ))),
    }
}

fn get_bytes(fields: &[(String, AvroValue)], name: &str) -> Result<Option<Vec<u8>>, LakeError> {
    match find_unwrapped(fields, name) {
        None | Some(AvroValue::Null) => Ok(None),
        Some(AvroValue::Bytes(b)) | Some(AvroValue::Fixed(_, b)) => Ok(Some(b.clone())),
        Some(other) => Err(LakeError::Avro(format!(
            "expected bytes for field '{name}', got {other:?}"
        ))),
    }
}
