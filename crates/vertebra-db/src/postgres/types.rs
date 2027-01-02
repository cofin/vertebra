//! Session-local PostgreSQL `pg_catalog` type registry (`TypeCatalog`, `TypeInfo`, `TypeKind`,
//! `CompositeField`) and decoupled [`CodecContext`] execution settings.

use std::collections::{BTreeMap, HashMap};
use std::sync::{Arc, LazyLock};

use rustc_hash::{FxHashMap, FxHashSet};

use super::error::PgCodecError;
use super::oids::{
    BIT_ARRAY_OID, BIT_OID, BOOL_ARRAY_OID, BOOL_OID, BOX_ARRAY_OID, BOX_OID, BPCHAR_ARRAY_OID,
    BPCHAR_OID, BYTEA_ARRAY_OID, BYTEA_OID, CHAR_ARRAY_OID, CID_ARRAY_OID, CID_OID, DATE_ARRAY_OID,
    DATE_OID, DEFAULT_MAX_FIELD_BYTES, DEFAULT_MAX_NESTING_DEPTH, FLOAT4_ARRAY_OID, FLOAT4_OID,
    FLOAT8_ARRAY_OID, FLOAT8_OID, Format, INT2_ARRAY_OID, INT2_OID, INT4_ARRAY_OID, INT4_OID,
    INT8_ARRAY_OID, INT8_OID, INTERVAL_ARRAY_OID, INTERVAL_OID, JSON_ARRAY_OID, JSON_OID,
    JSONB_ARRAY_OID, JSONB_OID, NAME_ARRAY_OID, NAME_OID, NUMERIC_ARRAY_OID, NUMERIC_OID,
    OID_ARRAY_OID, OID_OID, RECORD_ARRAY_OID, RECORD_OID, REGPROC_ARRAY_OID, REGPROC_OID,
    TEXT_ARRAY_OID, TEXT_OID, TIME_ARRAY_OID, TIME_OID, TIMESTAMP_ARRAY_OID, TIMESTAMP_OID,
    TIMESTAMPTZ_ARRAY_OID, TIMESTAMPTZ_OID, UNKNOWN_OID, UUID_ARRAY_OID, UUID_OID,
    VARBIT_ARRAY_OID, VARBIT_OID, VARCHAR_ARRAY_OID, VARCHAR_OID, XID_ARRAY_OID, XID_OID,
    XML_ARRAY_OID, XML_OID,
};

/// Maximum domain inheritance chain depth (`16`).
pub const MAX_DOMAIN_DEPTH: usize = 16;

/// Shared immutable built-in PostgreSQL [`TypeCatalog`] instance.
pub static BUILTIN_CATALOG: LazyLock<TypeCatalog> = LazyLock::new(TypeCatalog::new_with_builtins);

/// Trait abstracting session parameter lookups across `HashMap` and `BTreeMap`.
pub trait ParameterMap {
    /// Lookup a parameter by exact or case-insensitive key.
    fn lookup_param(&self, key: &str) -> Option<&str>;
}

impl ParameterMap for HashMap<String, String> {
    fn lookup_param(&self, key: &str) -> Option<&str> {
        self.get(key).map(String::as_str).or_else(|| {
            self.iter()
                .find(|(k, _)| k.eq_ignore_ascii_case(key))
                .map(|(_, v)| v.as_str())
        })
    }
}

impl ParameterMap for BTreeMap<String, String> {
    fn lookup_param(&self, key: &str) -> Option<&str> {
        self.get(key).map(String::as_str).or_else(|| {
            self.iter()
                .find(|(k, _)| k.eq_ignore_ascii_case(key))
                .map(|(_, v)| v.as_str())
        })
    }
}

/// Session-aware codec execution context derived from PostgreSQL `ParameterStatus`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CodecContext {
    /// Captured `DateStyle` setting (default `"ISO, MDY"`).
    pub date_style: String,
    /// Captured `IntervalStyle` setting (default `"postgres"`).
    pub interval_style: String,
    /// Captured `TimeZone` setting (default `"UTC"`).
    pub time_zone: String,
    /// Maximum allowed byte length for a single field (`16 MiB` default).
    pub max_field_bytes: usize,
    /// Maximum allowed recursion depth for JSON/array/composite containers (`32` default).
    pub max_nesting_depth: usize,
}

impl Default for CodecContext {
    fn default() -> Self {
        Self {
            date_style: "ISO, MDY".to_string(),
            interval_style: "postgres".to_string(),
            time_zone: "UTC".to_string(),
            max_field_bytes: DEFAULT_MAX_FIELD_BYTES,
            max_nesting_depth: DEFAULT_MAX_NESTING_DEPTH,
        }
    }
}

impl CodecContext {
    /// Construct a [`CodecContext`] from a session parameter map (`ParameterStatus`).
    pub fn from_parameters<M: ParameterMap + ?Sized>(params: &M) -> Self {
        Self {
            date_style: params
                .lookup_param("DateStyle")
                .unwrap_or("ISO, MDY")
                .to_string(),
            interval_style: params
                .lookup_param("IntervalStyle")
                .unwrap_or("postgres")
                .to_string(),
            time_zone: params.lookup_param("TimeZone").unwrap_or("UTC").to_string(),
            max_field_bytes: DEFAULT_MAX_FIELD_BYTES,
            max_nesting_depth: DEFAULT_MAX_NESTING_DEPTH,
        }
    }
}

/// Non-dropped attribute metadata for a named PostgreSQL composite type.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CompositeField {
    /// Attribute name (`pg_attribute.attname`).
    pub name: String,
    /// Positive attribute type OID (`pg_attribute.atttypid`).
    pub type_oid: u32,
    /// Attribute type modifier (`pg_attribute.atttypmod`).
    pub type_modifier: i32,
}

/// Classification of a PostgreSQL `pg_type` entry.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum TypeKind {
    /// Built-in or base scalar type.
    Scalar,
    /// 1D..=6D PostgreSQL array type with element OID and `typdelim` byte (`b','` or `b';'`).
    Array { element_oid: u32, delimiter: u8 },
    /// Named composite or anonymous `record` (`OID 2249`) with ordered non-dropped attributes.
    Composite { fields: Vec<CompositeField> },
    /// Domain type aliasing `base_oid`.
    Domain { base_oid: u32 },
    /// PostgreSQL `ENUM` type (`typtype = 'e'`).
    Enum,
    /// PostgreSQL range or multirange type (`typtype = 'r'` / `'m'`).
    Range,
    /// Extension-owned base type (such as `pgvector` `"vector"` or `"halfvec"`).
    Extension { schema: String, name: String },
}

/// Complete metadata descriptor for a single PostgreSQL type OID.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TypeInfo {
    /// Positive PostgreSQL `pg_type.oid`.
    pub oid: u32,
    /// Schema name (`pg_namespace.nspname`).
    pub schema: String,
    /// Type name (`pg_type.typname`).
    pub name: String,
    /// Structural classification.
    pub kind: TypeKind,
    /// Array/element delimiter (`pg_type.typdelim`, usually `b','` or `b';'`).
    pub delimiter: u8,
}

/// Per-session PostgreSQL type catalog seeded with built-in OIDs and dynamically extensible with custom types.
#[derive(Clone, Debug)]
pub struct TypeCatalog {
    types: FxHashMap<u32, TypeInfo>,
    builtin_oids: FxHashSet<u32>,
    extension_oids: HashMap<String, u32>,
    generation: u64,
    has_domains: bool,
}

impl Default for TypeCatalog {
    fn default() -> Self {
        Self::new_with_builtins()
    }
}

impl TypeCatalog {
    /// Construct a new [`TypeCatalog`] pre-seeded with all built-in scalar, temporal, JSON, bit, record, and array OIDs.
    pub fn new_with_builtins() -> Self {
        let mut types = FxHashMap::with_capacity_and_hasher(64, Default::default());
        let mut builtin_oids = FxHashSet::with_capacity_and_hasher(64, Default::default());

        let mut add_scalar = |oid: u32, name: &str, delim: u8| {
            builtin_oids.insert(oid);
            types.insert(
                oid,
                TypeInfo {
                    oid,
                    schema: "pg_catalog".to_string(),
                    name: name.to_string(),
                    kind: TypeKind::Scalar,
                    delimiter: delim,
                },
            );
        };

        add_scalar(BOOL_OID, "bool", b',');
        add_scalar(BYTEA_OID, "bytea", b',');
        add_scalar(NAME_OID, "name", b',');
        add_scalar(INT8_OID, "int8", b',');
        add_scalar(INT2_OID, "int2", b',');
        add_scalar(INT4_OID, "int4", b',');
        add_scalar(REGPROC_OID, "regproc", b',');
        add_scalar(TEXT_OID, "text", b',');
        add_scalar(OID_OID, "oid", b',');
        add_scalar(XID_OID, "xid", b',');
        add_scalar(CID_OID, "cid", b',');
        add_scalar(JSON_OID, "json", b',');
        add_scalar(XML_OID, "xml", b',');
        add_scalar(BOX_OID, "box", b';');
        add_scalar(FLOAT4_OID, "float4", b',');
        add_scalar(FLOAT8_OID, "float8", b',');
        add_scalar(UNKNOWN_OID, "unknown", b',');
        add_scalar(BPCHAR_OID, "bpchar", b',');
        add_scalar(VARCHAR_OID, "varchar", b',');
        add_scalar(DATE_OID, "date", b',');
        add_scalar(TIME_OID, "time", b',');
        add_scalar(TIMESTAMP_OID, "timestamp", b',');
        add_scalar(TIMESTAMPTZ_OID, "timestamptz", b',');
        add_scalar(INTERVAL_OID, "interval", b',');
        add_scalar(BIT_OID, "bit", b',');
        add_scalar(VARBIT_OID, "varbit", b',');
        add_scalar(NUMERIC_OID, "numeric", b',');
        add_scalar(UUID_OID, "uuid", b',');
        add_scalar(JSONB_OID, "jsonb", b',');

        builtin_oids.insert(RECORD_OID);
        types.insert(
            RECORD_OID,
            TypeInfo {
                oid: RECORD_OID,
                schema: "pg_catalog".to_string(),
                name: "record".to_string(),
                kind: TypeKind::Composite { fields: Vec::new() },
                delimiter: b',',
            },
        );

        let mut add_array = |oid: u32, name: &str, element_oid: u32, delimiter: u8| {
            builtin_oids.insert(oid);
            types.insert(
                oid,
                TypeInfo {
                    oid,
                    schema: "pg_catalog".to_string(),
                    name: name.to_string(),
                    kind: TypeKind::Array {
                        element_oid,
                        delimiter,
                    },
                    delimiter,
                },
            );
        };

        add_array(XML_ARRAY_OID, "_xml", XML_OID, b',');
        add_array(BOOL_ARRAY_OID, "_bool", BOOL_OID, b',');
        add_array(BYTEA_ARRAY_OID, "_bytea", BYTEA_OID, b',');
        add_array(CHAR_ARRAY_OID, "_char", NAME_OID, b',');
        add_array(NAME_ARRAY_OID, "_name", NAME_OID, b',');
        add_array(INT2_ARRAY_OID, "_int2", INT2_OID, b',');
        add_array(INT4_ARRAY_OID, "_int4", INT4_OID, b',');
        add_array(REGPROC_ARRAY_OID, "_regproc", REGPROC_OID, b',');
        add_array(TEXT_ARRAY_OID, "_text", TEXT_OID, b',');
        add_array(XID_ARRAY_OID, "_xid", XID_OID, b',');
        add_array(CID_ARRAY_OID, "_cid", CID_OID, b',');
        add_array(OID_ARRAY_OID, "_oid", OID_OID, b',');
        add_array(JSON_ARRAY_OID, "_json", JSON_OID, b',');
        add_array(BOX_ARRAY_OID, "_box", BOX_OID, b';');
        add_array(FLOAT4_ARRAY_OID, "_float4", FLOAT4_OID, b',');
        add_array(FLOAT8_ARRAY_OID, "_float8", FLOAT8_OID, b',');
        add_array(BPCHAR_ARRAY_OID, "_bpchar", BPCHAR_OID, b',');
        add_array(VARCHAR_ARRAY_OID, "_varchar", VARCHAR_OID, b',');
        add_array(INT8_ARRAY_OID, "_int8", INT8_OID, b',');
        add_array(DATE_ARRAY_OID, "_date", DATE_OID, b',');
        add_array(TIME_ARRAY_OID, "_time", TIME_OID, b',');
        add_array(TIMESTAMP_ARRAY_OID, "_timestamp", TIMESTAMP_OID, b',');
        add_array(TIMESTAMPTZ_ARRAY_OID, "_timestamptz", TIMESTAMPTZ_OID, b',');
        add_array(INTERVAL_ARRAY_OID, "_interval", INTERVAL_OID, b',');
        add_array(BIT_ARRAY_OID, "_bit", BIT_OID, b',');
        add_array(VARBIT_ARRAY_OID, "_varbit", VARBIT_OID, b',');
        add_array(NUMERIC_ARRAY_OID, "_numeric", NUMERIC_OID, b',');
        add_array(RECORD_ARRAY_OID, "_record", RECORD_OID, b',');
        add_array(UUID_ARRAY_OID, "_uuid", UUID_OID, b',');
        add_array(JSONB_ARRAY_OID, "_jsonb", JSONB_OID, b',');

        Self {
            types,
            builtin_oids,
            extension_oids: HashMap::new(),
            generation: 0,
            has_domains: false,
        }
    }

    /// Return the current catalog invalidation generation (`0` initially).
    pub const fn generation(&self) -> u64 {
        self.generation
    }

    /// Look up a [`TypeInfo`] entry by PostgreSQL `oid`.
    pub fn type_info(&self, oid: u32) -> Option<&TypeInfo> {
        self.types.get(&oid)
    }

    /// Return `true` if `oid` is currently registered in this catalog.
    pub fn contains_oid(&self, oid: u32) -> bool {
        self.types.contains_key(&oid)
    }

    /// Return `true` if extension type name `ext_name` is already bound in this catalog.
    pub fn contains_extension_name(&self, ext_name: &str) -> bool {
        self.extension_oids.contains_key(ext_name)
    }

    /// Collect all registered type OIDs currently in this catalog.
    pub fn all_oids(&self) -> Vec<u32> {
        self.types.keys().copied().collect()
    }

    /// Insert or update a custom [`TypeInfo`] entry in this catalog.
    pub fn insert_custom_type(&mut self, info: TypeInfo) {
        if matches!(info.kind, TypeKind::Domain { .. }) {
            self.has_domains = true;
        }
        if let TypeKind::Extension {
            ref schema,
            ref name,
        } = info.kind
        {
            self.extension_oids.insert(name.clone(), info.oid);
            self.extension_oids
                .insert(format!("{schema}.{name}"), info.oid);
        }
        self.types.insert(info.oid, info);
    }

    /// Resolve a domain chain (`TypeKind::Domain`) to its underlying non-domain base OID (`<= 16` hops).
    pub fn resolve_domain_base(&self, oid: u32) -> Result<u32, PgCodecError> {
        if !self.has_domains {
            return Ok(oid);
        }
        let mut current = oid;
        let mut visited = [0u32; MAX_DOMAIN_DEPTH + 1];
        for step in 0..=MAX_DOMAIN_DEPTH {
            if visited[..step].contains(&current) {
                return Err(PgCodecError::Data(format!(
                    "cyclic PostgreSQL domain definition detected at OID {current}"
                )));
            }
            visited[step] = current;
            match self.types.get(&current) {
                Some(TypeInfo {
                    kind: TypeKind::Domain { base_oid },
                    ..
                }) => {
                    if *base_oid == 0 {
                        return Err(PgCodecError::Data(format!(
                            "domain OID {current} has invalid base_oid 0"
                        )));
                    }
                    if step == MAX_DOMAIN_DEPTH {
                        return Err(PgCodecError::Data(format!(
                            "domain chain for OID {oid} exceeds maximum depth {MAX_DOMAIN_DEPTH}"
                        )));
                    }
                    current = *base_oid;
                }
                _ => return Ok(current),
            }
        }
        Err(PgCodecError::Data(format!(
            "domain chain for OID {oid} exceeds maximum depth {MAX_DOMAIN_DEPTH}"
        )))
    }

    /// Look up a discovered extension type (`"vector"`, `"halfvec"`, or `"<schema>.<name>"`).
    pub fn lookup_extension_type(&self, ext_type_name: &str) -> Option<&TypeInfo> {
        let oid = self.extension_oids.get(ext_type_name).copied()?;
        self.types.get(&oid)
    }

    /// Clear all dynamically discovered custom types and extension bindings while retaining built-in OIDs.
    pub fn invalidate(&mut self) {
        self.types.retain(|oid, _| self.builtin_oids.contains(oid));
        self.extension_oids.clear();
        self.has_domains = false;
        self.generation = self.generation.saturating_add(1);
    }

    /// Alias for [`TypeCatalog::invalidate`] that clears discovered types and increments [`TypeCatalog::generation`].
    pub fn invalidate_all(&mut self) {
        self.invalidate();
    }

    /// Remove a single dynamically discovered custom `oid` (no-op for built-ins).
    pub fn invalidate_oid(&mut self, oid: u32) {
        if !self.builtin_oids.contains(&oid) {
            self.types.remove(&oid);
            self.extension_oids.retain(|_, &mut v| v != oid);
            self.generation = self.generation.saturating_add(1);
        }
    }

    /// Clear unqualified extension type bindings when session `search_path` changes while preserving verified OIDs.
    pub fn invalidate_extension_names(&mut self) {
        self.extension_oids.retain(|k, _| k.contains('.'));
        self.generation = self.generation.saturating_add(1);
    }

    /// Validate a composite schema against the catalog and invalidate the stale OID on mismatch.
    pub fn validate_composite_schema(
        &mut self,
        type_oid: u32,
        field_names: Option<&[String]>,
        field_oids: &[u32],
    ) -> Result<Vec<CompositeField>, PgCodecError> {
        let resolved_oid = self.resolve_domain_base(type_oid)?;
        let Some(fields) = self
            .types
            .get(&resolved_oid)
            .and_then(|info| match &info.kind {
                TypeKind::Composite { fields } => Some(fields.clone()),
                _ => None,
            })
        else {
            return Err(PgCodecError::Data(format!(
                "OID {type_oid} is not a known composite type in TypeCatalog"
            )));
        };
        if fields.len() != field_oids.len() {
            let expected_len = fields.len();
            self.invalidate_oid(resolved_oid);
            return Err(PgCodecError::Data(format!(
                "composite OID {type_oid} field count mismatch: expected {expected_len}, got {}",
                field_oids.len()
            )));
        }
        if let Some(names) = field_names
            && names.len() != fields.len()
        {
            let expected_len = fields.len();
            self.invalidate_oid(resolved_oid);
            return Err(PgCodecError::Data(format!(
                "composite OID {type_oid} field_names count {} does not match {expected_len}",
                names.len(),
            )));
        }
        for (idx, field) in fields.iter().enumerate() {
            let wire_oid = field_oids[idx];
            let compatible = wire_oid == field.type_oid
                || self.resolve_domain_base(field.type_oid).ok() == Some(wire_oid);
            if !compatible {
                let fname = field.name.clone();
                let foid = field.type_oid;
                self.invalidate_oid(resolved_oid);
                return Err(PgCodecError::Data(format!(
                    "composite OID {type_oid} field {idx} (`{fname}`) OID mismatch: expected {foid}, got {wire_oid}"
                )));
            }
            if let Some(names) = field_names
                && names[idx] != field.name
            {
                let fname = field.name.clone();
                self.invalidate_oid(resolved_oid);
                return Err(PgCodecError::Data(format!(
                    "composite OID {type_oid} field {idx} name mismatch: expected `{fname}`, got `{}`",
                    names[idx]
                )));
            }
        }
        Ok(fields)
    }

    /// Capture an immutable [`Arc<TypeCatalog>`] snapshot for cold pipelines or batch execution.
    pub fn snapshot_for_batch(&self) -> Arc<Self> {
        Arc::new(self.clone())
    }

    /// Merge all custom types and extension bindings from `other` into `self`.
    pub fn merge_from(&mut self, other: &Self) {
        for (&oid, info) in &other.types {
            if !self.builtin_oids.contains(&oid) {
                if matches!(info.kind, TypeKind::Domain { .. }) {
                    self.has_domains = true;
                }
                self.types.insert(oid, info.clone());
            }
        }
        for (k, &v) in &other.extension_oids {
            self.extension_oids.insert(k.clone(), v);
        }
    }
}

/// Return the preferred wire [`Format`] for a built-in PostgreSQL type `oid` (`Format::Text` for unknown OIDs).
pub const fn format_for_oid(oid: u32) -> Format {
    match oid {
        BOOL_OID | BYTEA_OID | NAME_OID | INT8_OID | INT2_OID | INT4_OID | TEXT_OID | OID_OID
        | XID_OID | CID_OID | JSON_OID | XML_OID | FLOAT4_OID | FLOAT8_OID | UNKNOWN_OID
        | BPCHAR_OID | VARCHAR_OID | DATE_OID | TIME_OID | TIMESTAMP_OID | TIMESTAMPTZ_OID
        | INTERVAL_OID | BIT_OID | VARBIT_OID | NUMERIC_OID | UUID_OID | JSONB_OID => {
            Format::Binary
        }
        _ => Format::Text,
    }
}

/// Return the preferred wire [`Format`] for `oid` consulting the session [`TypeCatalog`].
pub fn format_for_oid_with_catalog(oid: u32, catalog: &TypeCatalog) -> Format {
    format_for_oid_with_catalog_depth(oid, catalog, 0, false)
}

/// Return `true` if `oid` supports PostgreSQL binary format encoding/decoding under `catalog`.
pub fn supports_binary_with_catalog(oid: u32, catalog: &TypeCatalog) -> bool {
    format_for_oid_with_catalog_depth(oid, catalog, 0, true) == Format::Binary
}

fn format_for_oid_with_catalog_depth(
    oid: u32,
    catalog: &TypeCatalog,
    depth: usize,
    allow_explicit_regproc: bool,
) -> Format {
    if depth > DEFAULT_MAX_NESTING_DEPTH {
        return Format::Text;
    }
    let Ok(base_oid) = catalog.resolve_domain_base(oid) else {
        return Format::Text;
    };
    if base_oid == RECORD_OID || base_oid == BOX_OID {
        return Format::Text;
    }
    if format_for_oid(base_oid) == Format::Binary
        || (allow_explicit_regproc && base_oid == REGPROC_OID)
    {
        return Format::Binary;
    }
    match catalog.type_info(base_oid) {
        Some(TypeInfo {
            kind: TypeKind::Array { element_oid, .. },
            ..
        }) => format_for_oid_with_catalog_depth(
            *element_oid,
            catalog,
            depth + 1,
            allow_explicit_regproc,
        ),
        Some(TypeInfo {
            kind: TypeKind::Composite { fields },
            ..
        }) => {
            if fields.iter().all(|f| {
                format_for_oid_with_catalog_depth(
                    f.type_oid,
                    catalog,
                    depth + 1,
                    allow_explicit_regproc,
                ) == Format::Binary
            }) {
                Format::Binary
            } else {
                Format::Text
            }
        }
        Some(TypeInfo {
            kind: TypeKind::Extension { name, .. },
            ..
        }) if name == "vector" || name == "halfvec" => Format::Binary,
        _ => Format::Text,
    }
}
