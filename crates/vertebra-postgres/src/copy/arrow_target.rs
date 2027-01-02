use crate::codecs::TEXT_OID;
use crate::errors::PostgresError;
use crate::extended::Parameter;
use crate::result::{Column, Format, PgValue};
use crate::session::{PostgresConnection, validate_single_copy_sql};
use crate::types::TypeCatalogDiscoverExt;

const QUALIFIED_COPY_COLUMNS_SQL: &str = "SELECT n.nspname, c.oid, a.attname, a.atttypid, a.atttypmod, a.attnum \
FROM pg_catalog.pg_class c \
JOIN pg_catalog.pg_namespace n ON c.relnamespace = n.oid \
JOIN pg_catalog.pg_attribute a ON a.attrelid = c.oid \
WHERE n.nspname = $1 AND c.relname = $2 \
AND c.relkind IN ('r', 'p', 'v', 'm', 'f') \
AND a.attnum > 0 AND NOT a.attisdropped \
ORDER BY c.oid, a.attnum";

const UNQUALIFIED_COPY_COLUMNS_SQL: &str = "SELECT n.nspname, c.oid, a.attname, a.atttypid, a.atttypmod, a.attnum \
FROM pg_catalog.pg_class c \
JOIN pg_catalog.pg_namespace n ON c.relnamespace = n.oid \
JOIN pg_catalog.pg_attribute a ON a.attrelid = c.oid \
WHERE c.relname = $1 \
AND n.nspname = ANY(pg_catalog.current_schemas(false)) \
AND c.relkind IN ('r', 'p', 'v', 'm', 'f') \
AND a.attnum > 0 AND NOT a.attisdropped \
ORDER BY array_position(pg_catalog.current_schemas(false), n.nspname), c.oid, a.attnum";

pub(crate) fn validate_requested_copy_columns(
    columns: Option<&[String]>,
) -> Result<Option<Vec<String>>, PostgresError> {
    let Some(cols) = columns else {
        return Ok(None);
    };
    if cols.is_empty() {
        return Err(PostgresError::Data(
            "COPY FROM Arrow explicit column list cannot be empty".to_string(),
        ));
    }
    if i16::try_from(cols.len()).is_err() {
        return Err(PostgresError::Data(format!(
            "COPY FROM Arrow column list length {} exceeds i16::MAX ({})",
            cols.len(),
            i16::MAX
        )));
    }
    let mut seen = std::collections::HashSet::with_capacity(cols.len());
    for col_name in cols {
        let _ = crate::arrow::quote_postgres_identifier(col_name)?;
        if !seen.insert(col_name.as_str()) {
            return Err(PostgresError::Data(format!(
                "duplicate column `{col_name}` in COPY FROM Arrow column list"
            )));
        }
    }
    Ok(Some(cols.to_vec()))
}

fn extract_pg_oid_cell(val: &PgValue, label: &str) -> Result<u32, PostgresError> {
    match val {
        PgValue::Int8(n) => u32::try_from(*n).map_err(|_| {
            PostgresError::Protocol(format!("invalid {label} OID {n} in pg_catalog response"))
        }),
        PgValue::Int4(n) => u32::try_from(*n).map_err(|_| {
            PostgresError::Protocol(format!("invalid {label} OID {n} in pg_catalog response"))
        }),
        PgValue::Text(s) => s.parse::<u32>().map_err(|_| {
            PostgresError::Protocol(format!("invalid {label} OID {s:?} in pg_catalog response"))
        }),
        other => Err(PostgresError::Protocol(format!(
            "unexpected {label} cell {other:?} in pg_catalog response"
        ))),
    }
}

fn extract_pg_i32_cell(val: &PgValue, label: &str) -> Result<i32, PostgresError> {
    match val {
        PgValue::Int4(n) => Ok(*n),
        PgValue::Int2(n) => Ok(i32::from(*n)),
        PgValue::Int8(n) => i32::try_from(*n).map_err(|_| {
            PostgresError::Protocol(format!("overflowing {label} {n} in pg_catalog response"))
        }),
        PgValue::Text(s) => s.parse::<i32>().map_err(|_| {
            PostgresError::Protocol(format!("invalid {label} {s:?} in pg_catalog response"))
        }),
        other => Err(PostgresError::Protocol(format!(
            "unexpected {label} cell {other:?} in pg_catalog response"
        ))),
    }
}

pub(crate) async fn resolve_arrow_copy_target_columns(
    conn: &mut PostgresConnection,
    parsed_schema: Option<&str>,
    parsed_table: &str,
    requested_columns: Option<&[String]>,
) -> Result<(String, Vec<Column>), PostgresError> {
    let qr = if let Some(schema) = parsed_schema {
        let params = [
            Parameter::with_oid(PgValue::Text(schema.to_owned()), TEXT_OID)?,
            Parameter::with_oid(PgValue::Text(parsed_table.to_owned()), TEXT_OID)?,
        ];
        let oids = [TEXT_OID, TEXT_OID];
        conn.query(QUALIFIED_COPY_COLUMNS_SQL, &params, Some(&oids))
            .await?
    } else {
        let params = [Parameter::with_oid(
            PgValue::Text(parsed_table.to_owned()),
            TEXT_OID,
        )?];
        let oids = [TEXT_OID];
        conn.query(UNQUALIFIED_COPY_COLUMNS_SQL, &params, Some(&oids))
            .await?
    };

    if qr.rows.is_empty() {
        return Err(PostgresError::Data(match parsed_schema {
            Some(sch) => format!(
                "PostgreSQL COPY target relation `{sch}`.`{parsed_table}` was not found or has zero columns"
            ),
            None => format!(
                "PostgreSQL COPY target relation `{parsed_table}` was not found on current_schemas(false) or has zero columns"
            ),
        }));
    }

    let mut chosen_schema: Option<String> = None;
    let mut chosen_rel_oid: Option<u32> = None;
    let mut table_cols: Vec<Column> = Vec::with_capacity(qr.rows.len());

    for row in &qr.rows {
        if row.len() != 6 {
            return Err(PostgresError::Protocol(format!(
                "expected 6 columns from pg_catalog COPY lookup, got {}",
                row.len()
            )));
        }
        let PgValue::Text(ref nsp) = row[0] else {
            return Err(PostgresError::Protocol(
                "expected Text nspname in pg_catalog COPY lookup".to_string(),
            ));
        };
        let rel_oid = extract_pg_oid_cell(&row[1], "pg_class.oid")?;
        if let Some(first_oid) = chosen_rel_oid {
            if rel_oid != first_oid {
                continue;
            }
        } else {
            chosen_rel_oid = Some(rel_oid);
            chosen_schema = Some(nsp.clone());
        }
        let PgValue::Text(ref attname) = row[2] else {
            return Err(PostgresError::Protocol(
                "expected Text attname in pg_catalog COPY lookup".to_string(),
            ));
        };
        let atttypid = extract_pg_oid_cell(&row[3], "pg_attribute.atttypid")?;
        let atttypmod = extract_pg_i32_cell(&row[4], "pg_attribute.atttypmod")?;
        let attnum_i32 = extract_pg_i32_cell(&row[5], "pg_attribute.attnum")?;
        let attnum = i16::try_from(attnum_i32).unwrap_or(0);
        table_cols.push(Column::try_new(
            attname.clone(),
            atttypid,
            Format::Binary,
            atttypmod,
            rel_oid,
            attnum,
        )?);
    }

    let resolved_schema = chosen_schema.ok_or_else(|| {
        PostgresError::Data("pg_catalog COPY lookup resolved no relation".to_string())
    })?;

    let selected_cols = if let Some(req) = requested_columns {
        let mut ordered = Vec::with_capacity(req.len());
        for want in req {
            let found = table_cols.iter().find(|c| c.name == *want).ok_or_else(|| {
                PostgresError::Data(format!(
                    "column `{want}` does not exist on PostgreSQL relation `{resolved_schema}`.`{parsed_table}`"
                ))
            })?;
            ordered.push(found.clone());
        }
        ordered
    } else {
        table_cols
    };

    let mut missing_oids: Vec<u32> = Vec::new();
    for col in &selected_cols {
        if conn.type_catalog.type_info(col.type_oid).is_none()
            && !missing_oids.contains(&col.type_oid)
        {
            missing_oids.push(col.type_oid);
        }
    }
    if !missing_oids.is_empty() {
        let mut catalog = conn.type_catalog.clone();
        catalog.discover(conn, &missing_oids, &[]).await?;
        conn.type_catalog = catalog;
    }

    let quoted_schema = crate::arrow::quote_postgres_identifier(&resolved_schema)?;
    let quoted_table = crate::arrow::quote_postgres_identifier(parsed_table)?;
    let mut quoted_cols = Vec::with_capacity(selected_cols.len());
    for col in &selected_cols {
        quoted_cols.push(crate::arrow::quote_postgres_identifier(&col.name)?);
    }
    let copy_sql = format!(
        "COPY {quoted_schema}.{quoted_table} ({}) FROM STDIN (FORMAT binary)",
        quoted_cols.join(", ")
    );
    validate_single_copy_sql(&copy_sql)?;
    Ok((copy_sql, selected_cols))
}
