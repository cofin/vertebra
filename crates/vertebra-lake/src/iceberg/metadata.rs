//! Apache Iceberg v1/v2 table metadata JSON model and Arrow <-> Iceberg schema conversion.

use std::collections::HashMap;
use std::sync::Arc;

use arrow_schema::{DataType, Field, Fields, Schema, SchemaRef, TimeUnit};
use serde::{Deserialize, Serialize};

use crate::catalog::{PartitionField, PartitionSpec, PartitionTransform, TableSnapshot};
pub use crate::catalog::{join_location_uri, normalize_object_key};
use crate::error::LakeError;

/// Iceberg logical type representation matching Appendix C / JSON serialization.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(untagged)]
pub enum IcebergType {
    Primitive(String),
    Struct {
        #[serde(rename = "type")]
        kind: String,
        fields: Vec<IcebergNestedField>,
    },
    List {
        #[serde(rename = "type")]
        kind: String,
        #[serde(rename = "element-id")]
        element_id: i32,
        element: Box<Self>,
        #[serde(rename = "element-required")]
        element_required: bool,
    },
    Map {
        #[serde(rename = "type")]
        kind: String,
        #[serde(rename = "key-id")]
        key_id: i32,
        key: Box<Self>,
        #[serde(rename = "value-id")]
        value_id: i32,
        value: Box<Self>,
        #[serde(rename = "value-required")]
        value_required: bool,
    },
}

/// Single field in an Iceberg struct or root schema.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct IcebergNestedField {
    pub id: i32,
    pub name: String,
    pub required: bool,
    #[serde(rename = "type")]
    pub field_type: IcebergType,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub doc: Option<String>,
}

/// Iceberg root table schema.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub struct IcebergSchema {
    #[serde(rename = "type", default = "default_struct_kind")]
    pub kind: String,
    #[serde(default)]
    pub schema_id: i32,
    pub fields: Vec<IcebergNestedField>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub identifier_field_ids: Vec<i32>,
}

fn default_struct_kind() -> String {
    "struct".to_string()
}

impl IcebergSchema {
    /// Look up a top-level field by its Iceberg field ID.
    #[must_use]
    pub fn field_by_id(&self, id: i32) -> Option<&IcebergNestedField> {
        self.fields.iter().find(|f| f.id == id)
    }

    /// Look up a top-level field by name.
    #[must_use]
    pub fn field_by_name(&self, name: &str) -> Option<&IcebergNestedField> {
        self.fields.iter().find(|f| f.name == name)
    }

    /// Return the maximum field ID present in this schema (including nested fields).
    #[must_use]
    pub fn max_field_id(&self) -> i32 {
        self.fields
            .iter()
            .map(max_nested_field_id)
            .max()
            .unwrap_or(0)
    }

    /// Build a column-name to `PARQUET:field_id` mapping for top-level columns.
    #[must_use]
    pub fn field_id_map(&self) -> HashMap<String, i32> {
        self.fields.iter().map(|f| (f.name.clone(), f.id)).collect()
    }
}

fn max_nested_field_id(field: &IcebergNestedField) -> i32 {
    let mut best = field.id;
    match &field.field_type {
        IcebergType::Primitive(_) => {}
        IcebergType::Struct { fields, .. } => {
            for f in fields {
                best = best.max(max_nested_field_id(f));
            }
        }
        IcebergType::List {
            element_id,
            element,
            ..
        } => {
            best = best.max(*element_id);
            best = best.max(max_type_field_id(element));
        }
        IcebergType::Map {
            key_id,
            key,
            value_id,
            value,
            ..
        } => {
            best = best.max(*key_id).max(*value_id);
            best = best
                .max(max_type_field_id(key))
                .max(max_type_field_id(value));
        }
    }
    best
}

fn max_type_field_id(ty: &IcebergType) -> i32 {
    match ty {
        IcebergType::Primitive(_) => 0,
        IcebergType::Struct { fields, .. } => {
            fields.iter().map(max_nested_field_id).max().unwrap_or(0)
        }
        IcebergType::List {
            element_id,
            element,
            ..
        } => (*element_id).max(max_type_field_id(element)),
        IcebergType::Map {
            key_id,
            key,
            value_id,
            value,
            ..
        } => (*key_id)
            .max(*value_id)
            .max(max_type_field_id(key))
            .max(max_type_field_id(value)),
    }
}

/// Partition field serialized in Iceberg table metadata JSON.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub struct IcebergPartitionField {
    pub source_id: i32,
    pub field_id: i32,
    pub name: String,
    pub transform: String,
}

/// Partition spec serialized in Iceberg table metadata JSON.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub struct IcebergPartitionSpec {
    #[serde(default)]
    pub spec_id: i32,
    #[serde(default)]
    pub fields: Vec<IcebergPartitionField>,
}

impl IcebergPartitionSpec {
    /// Convert from format-neutral [`PartitionSpec`].
    #[must_use]
    pub fn from_partition_spec(spec: &PartitionSpec) -> Self {
        Self {
            spec_id: spec.spec_id,
            fields: spec
                .fields
                .iter()
                .map(|f| IcebergPartitionField {
                    source_id: f.source_id,
                    field_id: f.field_id,
                    name: f.name.clone(),
                    transform: f.transform.as_iceberg_str(),
                })
                .collect(),
        }
    }

    /// Convert to format-neutral [`PartitionSpec`].
    pub fn to_partition_spec(&self) -> Result<PartitionSpec, LakeError> {
        let mut fields = Vec::with_capacity(self.fields.len());
        for f in &self.fields {
            fields.push(PartitionField {
                source_id: f.source_id,
                field_id: f.field_id,
                name: f.name.clone(),
                transform: PartitionTransform::parse_iceberg_str(&f.transform)?,
            });
        }
        Ok(PartitionSpec {
            spec_id: self.spec_id,
            fields,
        })
    }
}

/// Snapshot entry in Iceberg table metadata JSON.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub struct IcebergSnapshot {
    pub snapshot_id: i64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub parent_snapshot_id: Option<i64>,
    #[serde(default)]
    pub sequence_number: i64,
    pub timestamp_ms: i64,
    pub manifest_list: String,
    #[serde(default)]
    pub summary: HashMap<String, String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub schema_id: Option<i32>,
}

impl IcebergSnapshot {
    /// Convert into a format-neutral [`TableSnapshot`].
    #[must_use]
    pub fn to_table_snapshot(&self) -> TableSnapshot {
        TableSnapshot {
            snapshot_id: self.snapshot_id,
            parent_snapshot_id: self.parent_snapshot_id,
            sequence_number: self.sequence_number,
            timestamp_ms: self.timestamp_ms,
            manifest_list: Some(self.manifest_list.clone()),
            summary: self.summary.clone(),
        }
    }
}

/// Snapshot log entry recording historical current-snapshot transitions.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub struct SnapshotLogEntry {
    pub timestamp_ms: i64,
    pub snapshot_id: i64,
}

/// Metadata log entry recording previous metadata JSON locations.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub struct MetadataLogEntry {
    pub timestamp_ms: i64,
    pub metadata_file: String,
}

/// Named branch or tag reference in Iceberg v2 metadata.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub struct SnapshotRef {
    pub snapshot_id: i64,
    #[serde(rename = "type")]
    pub ref_type: String,
}

/// Apache Iceberg v1/v2 `TableMetadata` JSON document.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub struct IcebergTableMetadata {
    pub format_version: i32,
    pub table_uuid: String,
    pub location: String,
    #[serde(default)]
    pub last_sequence_number: i64,
    pub last_updated_ms: i64,
    pub last_column_id: i32,
    #[serde(default)]
    pub schemas: Vec<IcebergSchema>,
    #[serde(default)]
    pub current_schema_id: i32,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub schema: Option<IcebergSchema>,
    #[serde(default)]
    pub partition_specs: Vec<IcebergPartitionSpec>,
    #[serde(default)]
    pub default_spec_id: i32,
    #[serde(default)]
    pub last_partition_id: i32,
    #[serde(default)]
    pub properties: HashMap<String, String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub current_snapshot_id: Option<i64>,
    #[serde(default)]
    pub snapshots: Vec<IcebergSnapshot>,
    #[serde(default)]
    pub snapshot_log: Vec<SnapshotLogEntry>,
    #[serde(default)]
    pub metadata_log: Vec<MetadataLogEntry>,
    #[serde(default, skip_serializing_if = "HashMap::is_empty")]
    pub refs: HashMap<String, SnapshotRef>,
}

impl IcebergTableMetadata {
    /// Validate that this table metadata uses a supported Iceberg format version (1 or 2).
    pub fn validate(&self) -> Result<(), LakeError> {
        if !(1..=2).contains(&self.format_version) {
            return Err(LakeError::Unsupported(format!(
                "unsupported Iceberg format-version {}; only v1 and v2 are supported",
                self.format_version
            )));
        }
        let _ = self.current_schema()?;
        Ok(())
    }

    /// Return the active [`IcebergSchema`], falling back to the v1 `schema` field when `schemas` is empty.
    pub fn current_schema(&self) -> Result<&IcebergSchema, LakeError> {
        if let Some(found) = self
            .schemas
            .iter()
            .find(|s| s.schema_id == self.current_schema_id)
        {
            return Ok(found);
        }
        if let Some(first) = self.schemas.first() {
            return Ok(first);
        }
        if let Some(v1) = &self.schema {
            return Ok(v1);
        }
        Err(LakeError::InvalidSchema(
            "Iceberg table metadata contains no schema".to_string(),
        ))
    }

    /// Return the [`IcebergSchema`] associated with `snap`, falling back to [`Self::current_schema`].
    pub fn schema_for_snapshot(&self, snap: &IcebergSnapshot) -> Result<&IcebergSchema, LakeError> {
        if let Some(sid) = snap.schema_id
            && let Some(found) = self.schemas.iter().find(|s| s.schema_id == sid)
        {
            return Ok(found);
        }
        self.current_schema()
    }

    /// Return the default [`IcebergPartitionSpec`], or an unpartitioned spec if none is registered.
    #[must_use]
    pub fn default_partition_spec(&self) -> IcebergPartitionSpec {
        self.partition_specs
            .iter()
            .find(|s| s.spec_id == self.default_spec_id)
            .cloned()
            .or_else(|| self.partition_specs.first().cloned())
            .unwrap_or_default()
    }

    /// Construct fresh v2 metadata for a newly created table.
    pub fn new_v2(
        location: String,
        schema: &SchemaRef,
        partition_spec: Option<PartitionSpec>,
        properties: HashMap<String, String>,
    ) -> Result<Self, LakeError> {
        if schema.fields().is_empty() {
            return Err(LakeError::InvalidSchema(
                "Iceberg table schema must have at least one column".to_string(),
            ));
        }
        let iceberg_schema = arrow_schema_to_iceberg(schema, 1)?;
        let last_column_id = iceberg_schema.max_field_id();
        let spec = partition_spec
            .as_ref()
            .map(IcebergPartitionSpec::from_partition_spec)
            .unwrap_or_default();
        let last_partition_id = spec.fields.iter().map(|f| f.field_id).max().unwrap_or(999);
        let now_ms = chrono::Utc::now().timestamp_millis();
        Ok(Self {
            format_version: 2,
            table_uuid: uuid::Uuid::new_v4().to_string(),
            location,
            last_sequence_number: 0,
            last_updated_ms: now_ms,
            last_column_id,
            schemas: vec![iceberg_schema],
            current_schema_id: 0,
            schema: None,
            partition_specs: vec![spec],
            default_spec_id: 0,
            last_partition_id,
            properties,
            current_snapshot_id: None,
            snapshots: Vec::new(),
            snapshot_log: Vec::new(),
            metadata_log: Vec::new(),
            refs: HashMap::new(),
        })
    }
}

/// Convert an Arrow [`SchemaRef`] into an [`IcebergSchema`], assigning sequential field IDs
/// starting at `start_field_id` when `PARQUET:field_id` metadata is absent.
pub fn arrow_schema_to_iceberg(
    schema: &SchemaRef,
    start_field_id: i32,
) -> Result<IcebergSchema, LakeError> {
    let mut next_id = start_field_id.max(1);
    let mut fields = Vec::with_capacity(schema.fields().len());
    for field in schema.fields() {
        fields.push(arrow_field_to_iceberg(field, &mut next_id)?);
    }
    Ok(IcebergSchema {
        kind: "struct".to_string(),
        schema_id: 0,
        fields,
        identifier_field_ids: Vec::new(),
    })
}

fn alloc_field_id(field: &Field, next_id: &mut i32) -> i32 {
    if let Some(existing) = field
        .metadata()
        .get("PARQUET:field_id")
        .and_then(|s| s.parse::<i32>().ok())
    {
        if existing >= *next_id {
            *next_id = existing + 1;
        }
        existing
    } else {
        let id = *next_id;
        *next_id += 1;
        id
    }
}

fn arrow_field_to_iceberg(
    field: &Field,
    next_id: &mut i32,
) -> Result<IcebergNestedField, LakeError> {
    let id = alloc_field_id(field, next_id);
    let field_type = arrow_type_to_iceberg(field.data_type(), field.metadata(), next_id)?;
    Ok(IcebergNestedField {
        id,
        name: field.name().clone(),
        required: !field.is_nullable(),
        field_type,
        doc: field.metadata().get("doc").cloned(),
    })
}

fn arrow_type_to_iceberg(
    dt: &DataType,
    metadata: &arrow_schema::Metadata,
    next_id: &mut i32,
) -> Result<IcebergType, LakeError> {
    match dt {
        DataType::Boolean => Ok(IcebergType::Primitive("boolean".to_string())),
        DataType::Int8 | DataType::Int16 | DataType::Int32 => {
            Ok(IcebergType::Primitive("int".to_string()))
        }
        DataType::Int64 => Ok(IcebergType::Primitive("long".to_string())),
        DataType::Float32 => Ok(IcebergType::Primitive("float".to_string())),
        DataType::Float64 => Ok(IcebergType::Primitive("double".to_string())),
        DataType::Decimal128(p, s) => Ok(IcebergType::Primitive(format!("decimal({p},{s})"))),
        DataType::Date32 => Ok(IcebergType::Primitive("date".to_string())),
        DataType::Time64(TimeUnit::Microsecond) => Ok(IcebergType::Primitive("time".to_string())),
        DataType::Timestamp(TimeUnit::Microsecond, None) => {
            Ok(IcebergType::Primitive("timestamp".to_string()))
        }
        DataType::Timestamp(TimeUnit::Microsecond, Some(_)) => {
            Ok(IcebergType::Primitive("timestamptz".to_string()))
        }
        DataType::Utf8 | DataType::LargeUtf8 => Ok(IcebergType::Primitive("string".to_string())),
        DataType::Binary | DataType::LargeBinary => {
            Ok(IcebergType::Primitive("binary".to_string()))
        }
        DataType::FixedSizeBinary(16)
            if metadata
                .get("ARROW:extension:name")
                .is_some_and(|n| n == "arrow.uuid") =>
        {
            Ok(IcebergType::Primitive("uuid".to_string()))
        }
        DataType::FixedSizeBinary(len) => Ok(IcebergType::Primitive(format!("fixed[{len}]"))),
        DataType::List(elem) | DataType::LargeList(elem) => {
            let elem_id = alloc_field_id(elem, next_id);
            let elem_ty = arrow_type_to_iceberg(elem.data_type(), elem.metadata(), next_id)?;
            Ok(IcebergType::List {
                kind: "list".to_string(),
                element_id: elem_id,
                element: Box::new(elem_ty),
                element_required: !elem.is_nullable(),
            })
        }
        DataType::Struct(children) => {
            let mut nested = Vec::with_capacity(children.len());
            for child in children {
                nested.push(arrow_field_to_iceberg(child, next_id)?);
            }
            Ok(IcebergType::Struct {
                kind: "struct".to_string(),
                fields: nested,
            })
        }
        DataType::Map(entries, _) => {
            let DataType::Struct(kv) = entries.data_type() else {
                return Err(LakeError::InvalidSchema(
                    "Arrow Map entries field must be a Struct".to_string(),
                ));
            };
            if kv.len() != 2 {
                return Err(LakeError::InvalidSchema(
                    "Arrow Map entries struct must have 2 fields".to_string(),
                ));
            }
            let key_id = alloc_field_id(&kv[0], next_id);
            let key_ty = arrow_type_to_iceberg(kv[0].data_type(), kv[0].metadata(), next_id)?;
            let value_id = alloc_field_id(&kv[1], next_id);
            let value_ty = arrow_type_to_iceberg(kv[1].data_type(), kv[1].metadata(), next_id)?;
            Ok(IcebergType::Map {
                kind: "map".to_string(),
                key_id,
                key: Box::new(key_ty),
                value_id,
                value: Box::new(value_ty),
                value_required: !kv[1].is_nullable(),
            })
        }
        other => Err(LakeError::InvalidSchema(format!(
            "unsupported Arrow data type for Iceberg schema: {other:?}"
        ))),
    }
}

/// Convert an [`IcebergSchema`] into an Arrow [`SchemaRef`] preserving `PARQUET:field_id` metadata.
pub fn iceberg_schema_to_arrow(schema: &IcebergSchema) -> Result<SchemaRef, LakeError> {
    let mut fields = Vec::with_capacity(schema.fields.len());
    for field in &schema.fields {
        fields.push(iceberg_field_to_arrow(field)?);
    }
    Ok(Arc::new(Schema::new(fields)))
}

fn iceberg_field_to_arrow(field: &IcebergNestedField) -> Result<Field, LakeError> {
    let (dt, mut meta) = iceberg_type_to_arrow(&field.field_type)?;
    meta.insert("PARQUET:field_id".to_string(), field.id.to_string());
    if let Some(doc) = &field.doc {
        meta.insert("doc".to_string(), doc.clone());
    }
    Ok(Field::new(&field.name, dt, !field.required).with_metadata(meta))
}

/// Convert a single [`IcebergType`] to an Arrow [`DataType`] plus optional extension metadata.
pub fn iceberg_type_to_arrow(
    ty: &IcebergType,
) -> Result<(DataType, HashMap<String, String>), LakeError> {
    let mut meta = HashMap::new();
    match ty {
        IcebergType::Primitive(raw) => {
            let lower = raw.trim().to_ascii_lowercase();
            let dt = match lower.as_str() {
                "boolean" => DataType::Boolean,
                "int" => DataType::Int32,
                "long" => DataType::Int64,
                "float" => DataType::Float32,
                "double" => DataType::Float64,
                "date" => DataType::Date32,
                "time" => DataType::Time64(TimeUnit::Microsecond),
                "timestamp" => DataType::Timestamp(TimeUnit::Microsecond, None),
                "timestamptz" => DataType::Timestamp(TimeUnit::Microsecond, Some(Arc::from("UTC"))),
                "string" => DataType::Utf8,
                "binary" => DataType::Binary,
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
                            LakeError::InvalidSchema(format!(
                                "invalid Iceberg decimal type '{raw}'"
                            ))
                        })?;
                        let p = p_str.trim().parse::<u8>().map_err(|_| {
                            LakeError::InvalidSchema(format!("invalid decimal precision '{raw}'"))
                        })?;
                        let s = s_str.trim().parse::<i8>().map_err(|_| {
                            LakeError::InvalidSchema(format!("invalid decimal scale '{raw}'"))
                        })?;
                        DataType::Decimal128(p, s)
                    } else if let Some(inner) = lower
                        .strip_prefix("fixed[")
                        .and_then(|s| s.strip_suffix(']'))
                    {
                        let len = inner.trim().parse::<i32>().map_err(|_| {
                            LakeError::InvalidSchema(format!("invalid Iceberg fixed type '{raw}'"))
                        })?;
                        DataType::FixedSizeBinary(len)
                    } else {
                        return Err(LakeError::InvalidSchema(format!(
                            "unsupported Iceberg primitive type '{raw}'"
                        )));
                    }
                }
            };
            Ok((dt, meta))
        }
        IcebergType::List {
            element_id,
            element,
            element_required,
            ..
        } => {
            let (elem_dt, mut elem_meta) = iceberg_type_to_arrow(element)?;
            elem_meta.insert("PARQUET:field_id".to_string(), element_id.to_string());
            let elem_field =
                Field::new("element", elem_dt, !*element_required).with_metadata(elem_meta);
            Ok((DataType::List(Arc::new(elem_field)), meta))
        }
        IcebergType::Struct { fields, .. } => {
            let mut arrow_fields = Vec::with_capacity(fields.len());
            for f in fields {
                arrow_fields.push(iceberg_field_to_arrow(f)?);
            }
            Ok((DataType::Struct(Fields::from(arrow_fields)), meta))
        }
        IcebergType::Map {
            key_id,
            key,
            value_id,
            value,
            value_required,
            ..
        } => {
            let (k_dt, mut k_meta) = iceberg_type_to_arrow(key)?;
            k_meta.insert("PARQUET:field_id".to_string(), key_id.to_string());
            let (v_dt, mut v_meta) = iceberg_type_to_arrow(value)?;
            v_meta.insert("PARQUET:field_id".to_string(), value_id.to_string());
            let entries = Field::new(
                "entries",
                DataType::Struct(Fields::from(vec![
                    Field::new("key", k_dt, false).with_metadata(k_meta),
                    Field::new("value", v_dt, !*value_required).with_metadata(v_meta),
                ])),
                false,
            );
            Ok((DataType::Map(Arc::new(entries), false), meta))
        }
    }
}
