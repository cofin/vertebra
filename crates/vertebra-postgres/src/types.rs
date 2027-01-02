//! Session-local PostgreSQL `pg_catalog` type registry re-exports and network `discover` extension.

use rustc_hash::{FxHashMap, FxHashSet};
use vertebra_db::BoxFuture;
pub use vertebra_db::postgres::{
    BIT_ARRAY_OID, BIT_OID, BOOL_ARRAY_OID, BOX_ARRAY_OID, BOX_OID, BPCHAR_ARRAY_OID,
    BYTEA_ARRAY_OID, CHAR_ARRAY_OID, CID_ARRAY_OID, CompositeField, DATE_ARRAY_OID,
    FLOAT4_ARRAY_OID, FLOAT8_ARRAY_OID, INT2_ARRAY_OID, INT4_ARRAY_OID, INT8_ARRAY_OID,
    INTERVAL_ARRAY_OID, JSON_ARRAY_OID, JSONB_ARRAY_OID, MAX_DOMAIN_DEPTH, NAME_ARRAY_OID,
    NUMERIC_ARRAY_OID, OID_ARRAY_OID, RECORD_ARRAY_OID, RECORD_OID, REGPROC_ARRAY_OID,
    TEXT_ARRAY_OID, TIME_ARRAY_OID, TIMESTAMP_ARRAY_OID, TIMESTAMPTZ_ARRAY_OID, TypeCatalog,
    TypeInfo, TypeKind, UUID_ARRAY_OID, VARBIT_ARRAY_OID, VARBIT_OID, VARCHAR_ARRAY_OID,
    XID_ARRAY_OID, XML_ARRAY_OID,
};

use crate::errors::PostgresError;
use crate::result::PgValue;
use crate::session::{ExchangeState, PostgresConnection};

/// Maximum transitive catalog discovery rounds (`8`).
pub const MAX_DISCOVERY_ROUNDS: usize = 8;
/// Maximum total catalog rows processed during a single discovery (`1024`).
pub const MAX_DISCOVERY_ROWS: usize = 1024;

/// Extension trait adding network `pg_catalog` discovery to [`TypeCatalog`].
pub trait TypeCatalogDiscoverExt {
    /// Discover missing custom OIDs and extension types (`"vector"`, `"halfvec"`) via
    /// `conn.simple_query` at idle exchange boundaries.
    fn discover<'a>(
        &'a mut self,
        conn: &'a mut PostgresConnection,
        missing_oids: &'a [u32],
        extension_names: &'a [&'a str],
    ) -> BoxFuture<'a, Result<(), PostgresError>>;
}

impl TypeCatalogDiscoverExt for TypeCatalog {
    fn discover<'a>(
        &'a mut self,
        conn: &'a mut PostgresConnection,
        missing_oids: &'a [u32],
        extension_names: &'a [&'a str],
    ) -> BoxFuture<'a, Result<(), PostgresError>> {
        Box::pin(async move {
            if conn.is_closed() {
                return Err(PostgresError::Interface(
                    "cannot run TypeCatalog::discover on a closed PostgresConnection".to_string(),
                ));
            }
            if conn.exchange_state() != ExchangeState::Idle {
                return Err(PostgresError::Interface(format!(
                    "cannot run TypeCatalog::discover while session exchange state is {:?}",
                    conn.exchange_state()
                )));
            }

            let mut ext_targets: Vec<&str> = Vec::new();
            for &ext in extension_names {
                if !matches!(ext, "vector" | "halfvec") {
                    return Err(PostgresError::Data(format!(
                        "unsupported extension type name {ext:?} in TypeCatalog::discover"
                    )));
                }
                if !self.contains_extension_name(ext) && !ext_targets.contains(&ext) {
                    ext_targets.push(ext);
                }
            }

            let mut pending_oids: Vec<u32> = Vec::new();
            let mut queried_oids: FxHashSet<u32> = FxHashSet::default();
            for &oid in missing_oids {
                if oid == 0 {
                    continue;
                }
                if !self.contains_oid(oid) && queried_oids.insert(oid) {
                    pending_oids.push(oid);
                }
            }

            if pending_oids.is_empty() && ext_targets.is_empty() {
                return Ok(());
            }

            let mut total_rows = 0usize;
            let mut round = 0usize;

            while !pending_oids.is_empty() || !ext_targets.is_empty() {
                if round >= MAX_DISCOVERY_ROUNDS {
                    return Err(PostgresError::Data(format!(
                        "TypeCatalog::discover exceeded maximum transitive rounds ({MAX_DISCOVERY_ROUNDS})"
                    )));
                }
                round += 1;

                let sql = build_discovery_query(&pending_oids, &ext_targets);
                pending_oids.clear();
                ext_targets.clear();

                let results = conn.simple_query(&sql).await?;
                let mut next_candidates: Vec<u32> = Vec::new();

                for result in &results {
                    total_rows = total_rows.saturating_add(result.rows.len());
                    if total_rows > MAX_DISCOVERY_ROWS {
                        return Err(PostgresError::Data(format!(
                            "TypeCatalog::discover exceeded maximum catalog row cap ({MAX_DISCOVERY_ROWS})"
                        )));
                    }
                    parse_catalog_result(self, result, &mut next_candidates)?;
                }

                for child_oid in next_candidates {
                    if child_oid != 0
                        && !self.contains_oid(child_oid)
                        && queried_oids.insert(child_oid)
                    {
                        pending_oids.push(child_oid);
                    }
                }
            }

            for oid in self.all_oids() {
                let _ = self.resolve_domain_base(oid)?;
            }

            conn.type_catalog_mut().merge_from(self);
            Ok(())
        })
    }
}

fn build_discovery_query(oids: &[u32], ext_names: &[&str]) -> String {
    let mut predicates = Vec::new();
    if !oids.is_empty() {
        let oid_list = oids
            .iter()
            .map(u32::to_string)
            .collect::<Vec<_>>()
            .join(", ");
        predicates.push(format!("t.oid IN ({oid_list})"));
    }
    if !ext_names.is_empty() {
        let ext_list = ext_names
            .iter()
            .map(|name| match *name {
                "vector" => "'vector'",
                "halfvec" => "'halfvec'",
                _ => unreachable!("validated allowlist"),
            })
            .collect::<Vec<_>>()
            .join(", ");
        predicates.push(format!(
            "(t.typname IN ({ext_list}) AND ext.extname IS NOT NULL)"
        ));
    }
    let where_clause = predicates.join(" OR ");
    format!(
        "SELECT t.oid, n.nspname, t.typname, t.typtype, t.typdelim, t.typelem, t.typbasetype, \
         ext.extname, a.attname, a.atttypid, a.atttypmod, a.attnum, a.attisdropped \
         FROM pg_catalog.pg_type t \
         JOIN pg_catalog.pg_namespace n ON n.oid = t.typnamespace \
         LEFT JOIN pg_catalog.pg_depend dep ON dep.classid = 1247 AND dep.objid = t.oid AND dep.deptype = 'e' \
         LEFT JOIN pg_catalog.pg_extension ext ON ext.oid = dep.refobjid \
         LEFT JOIN pg_catalog.pg_attribute a ON a.attrelid = t.typrelid AND a.attnum > 0 AND NOT a.attisdropped \
         WHERE {where_clause} \
         ORDER BY t.oid, a.attnum"
    )
}

fn cell_as_u32(val: Option<&PgValue>) -> Result<u32, PostgresError> {
    match val {
        None | Some(PgValue::Null) => Ok(0),
        Some(PgValue::Int2(v)) => {
            u32::try_from(*v).map_err(|_| PostgresError::Data(format!("negative catalog OID {v}")))
        }
        Some(PgValue::Int4(v)) => {
            u32::try_from(*v).map_err(|_| PostgresError::Data(format!("negative catalog OID {v}")))
        }
        Some(PgValue::Int8(v)) => u32::try_from(*v)
            .map_err(|_| PostgresError::Data(format!("out-of-range catalog OID {v}"))),
        Some(PgValue::Text(s)) => {
            let trimmed = s.trim();
            if trimmed.is_empty() {
                Ok(0)
            } else {
                trimmed.parse::<u32>().map_err(|_| {
                    PostgresError::Data(format!("invalid catalog u32 literal {trimmed:?}"))
                })
            }
        }
        other => Err(PostgresError::Data(format!(
            "unexpected catalog OID cell value {other:?}"
        ))),
    }
}

fn cell_as_i32(val: Option<&PgValue>, default: i32) -> Result<i32, PostgresError> {
    match val {
        None | Some(PgValue::Null) => Ok(default),
        Some(PgValue::Int2(v)) => Ok(i32::from(*v)),
        Some(PgValue::Int4(v)) => Ok(*v),
        Some(PgValue::Int8(v)) => i32::try_from(*v)
            .map_err(|_| PostgresError::Data(format!("out-of-range catalog i32 {v}"))),
        Some(PgValue::Text(s)) => {
            let trimmed = s.trim();
            if trimmed.is_empty() {
                Ok(default)
            } else {
                trimmed.parse::<i32>().map_err(|_| {
                    PostgresError::Data(format!("invalid catalog i32 literal {trimmed:?}"))
                })
            }
        }
        other => Err(PostgresError::Data(format!(
            "unexpected catalog i32 cell value {other:?}"
        ))),
    }
}

fn cell_as_opt_str(val: Option<&PgValue>) -> Option<&str> {
    match val {
        Some(PgValue::Text(s)) => Some(s.as_str()),
        _ => None,
    }
}

fn cell_as_bool(val: Option<&PgValue>) -> bool {
    match val {
        Some(PgValue::Bool(b)) => *b,
        Some(PgValue::Text(s)) => matches!(
            s.trim().to_ascii_lowercase().as_str(),
            "t" | "true" | "1" | "y" | "yes"
        ),
        _ => false,
    }
}

fn parse_catalog_result(
    catalog: &mut TypeCatalog,
    result: &crate::result::QueryResult,
    next_candidates: &mut Vec<u32>,
) -> Result<(), PostgresError> {
    let col_index = |name: &str, fallback: usize| -> Option<usize> {
        result
            .columns
            .iter()
            .position(|c| c.name.eq_ignore_ascii_case(name))
            .or_else(|| (fallback < result.columns.len()).then_some(fallback))
    };

    let idx_oid = col_index("oid", 0);
    let idx_nsp = col_index("nspname", 1);
    let idx_name = col_index("typname", 2);
    let idx_typtype = col_index("typtype", 3);
    let idx_delim = col_index("typdelim", 4);
    let idx_elem = col_index("typelem", 5);
    let idx_base = col_index("typbasetype", 6);
    let idx_ext = col_index("extname", 7);
    let idx_attname = col_index("attname", 8);
    let idx_atttypid = col_index("atttypid", 9);
    let idx_atttypmod = col_index("atttypmod", 10);
    let idx_attnum = col_index("attnum", 11);
    let idx_attdropped = col_index("attisdropped", 12);

    let mut composite_fields: FxHashMap<u32, Vec<(i32, CompositeField)>> = FxHashMap::default();
    let mut composite_headers: FxHashMap<u32, (String, String, u8)> = FxHashMap::default();

    for row in &result.rows {
        let oid = cell_as_u32(idx_oid.and_then(|i| row.get(i)))?;
        if oid == 0 {
            return Err(PostgresError::Data(
                "pg_catalog discovery row returned invalid type oid 0".to_string(),
            ));
        }
        let schema = idx_nsp
            .and_then(|i| cell_as_opt_str(row.get(i)))
            .unwrap_or("public")
            .to_string();
        let name = idx_name
            .and_then(|i| cell_as_opt_str(row.get(i)))
            .unwrap_or("")
            .to_string();
        let typtype = idx_typtype
            .and_then(|i| cell_as_opt_str(row.get(i)))
            .unwrap_or("b");
        let delimiter = idx_delim
            .and_then(|i| cell_as_opt_str(row.get(i)))
            .and_then(|s| s.as_bytes().first().copied())
            .unwrap_or(b',');
        let typelem = cell_as_u32(idx_elem.and_then(|i| row.get(i)))?;
        let typbasetype = cell_as_u32(idx_base.and_then(|i| row.get(i)))?;
        let extname = idx_ext
            .and_then(|i| cell_as_opt_str(row.get(i)))
            .filter(|s| !s.is_empty());

        match typtype {
            "c" => {
                composite_headers
                    .entry(oid)
                    .or_insert_with(|| (schema.clone(), name.clone(), delimiter));
                let entry = composite_fields.entry(oid).or_default();
                let dropped = idx_attdropped
                    .and_then(|i| row.get(i))
                    .is_some_and(|v| cell_as_bool(Some(v)));
                let attnum = cell_as_i32(idx_attnum.and_then(|i| row.get(i)), 1)?;
                if !dropped
                    && attnum > 0
                    && let Some(att_name) = idx_attname
                        .and_then(|i| cell_as_opt_str(row.get(i)))
                        .filter(|s| !s.is_empty())
                {
                    let atttypid = cell_as_u32(idx_atttypid.and_then(|i| row.get(i)))?;
                    if atttypid == 0 {
                        return Err(PostgresError::Data(format!(
                            "composite OID {oid} attribute `{att_name}` has invalid atttypid 0"
                        )));
                    }
                    let atttypmod = cell_as_i32(idx_atttypmod.and_then(|i| row.get(i)), -1)?;
                    next_candidates.push(atttypid);
                    entry.push((
                        attnum,
                        CompositeField {
                            name: att_name.to_string(),
                            type_oid: atttypid,
                            type_modifier: atttypmod,
                        },
                    ));
                }
            }
            "d" => {
                if typbasetype == 0 {
                    return Err(PostgresError::Data(format!(
                        "domain OID {oid} (`{name}`) has invalid typbasetype 0"
                    )));
                }
                next_candidates.push(typbasetype);
                catalog.insert_custom_type(TypeInfo {
                    oid,
                    schema,
                    name,
                    kind: TypeKind::Domain {
                        base_oid: typbasetype,
                    },
                    delimiter,
                });
            }
            "e" => {
                catalog.insert_custom_type(TypeInfo {
                    oid,
                    schema,
                    name,
                    kind: TypeKind::Enum,
                    delimiter,
                });
            }
            "r" | "m" => {
                catalog.insert_custom_type(TypeInfo {
                    oid,
                    schema,
                    name,
                    kind: TypeKind::Range,
                    delimiter,
                });
            }
            _ => {
                if typelem != 0 && (name.starts_with('_') || extname.is_none()) {
                    next_candidates.push(typelem);
                    catalog.insert_custom_type(TypeInfo {
                        oid,
                        schema,
                        name,
                        kind: TypeKind::Array {
                            element_oid: typelem,
                            delimiter,
                        },
                        delimiter,
                    });
                } else if extname.is_some() || matches!(name.as_str(), "vector" | "halfvec") {
                    catalog.insert_custom_type(TypeInfo {
                        oid,
                        schema: schema.clone(),
                        name: name.clone(),
                        kind: TypeKind::Extension { schema, name },
                        delimiter,
                    });
                } else {
                    catalog.insert_custom_type(TypeInfo {
                        oid,
                        schema,
                        name,
                        kind: TypeKind::Scalar,
                        delimiter,
                    });
                }
            }
        }
    }

    for (oid, (schema, name, delimiter)) in composite_headers {
        let mut numbered = composite_fields.remove(&oid).unwrap_or_default();
        numbered.sort_by_key(|(attnum, _)| *attnum);
        let fields = numbered.into_iter().map(|(_, f)| f).collect();
        catalog.insert_custom_type(TypeInfo {
            oid,
            schema,
            name,
            kind: TypeKind::Composite { fields },
            delimiter,
        });
    }

    Ok(())
}
