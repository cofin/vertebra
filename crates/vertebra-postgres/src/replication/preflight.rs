use super::{
    MAX_REPLICATION_IDENTIFIER_BYTES, VerifiedReplicationIdentity, close_connection_bounded,
    format_pg_lsn, parse_pg_lsn,
};
use crate::codecs::{OID_OID, TEXT_OID};
use crate::config::PostgresConfig;
use crate::errors::PostgresError;
use crate::extended::Parameter;
use crate::result::{PgValue, QueryResult};
use crate::session::statements::PoolerMode;
use crate::session::{CommandBudget, PostgresConnection, establish_standalone_connection};
use crate::types::{CompositeField, MAX_DISCOVERY_ROUNDS, TypeCatalog, TypeInfo, TypeKind};
use sha2::{Digest, Sha256};
use std::collections::{BTreeMap, HashMap, HashSet};
use std::time::Duration;
use tokio::time::Instant;

const SLOT_PREFLIGHT_SQL: &str = "SELECT pg_catalog.current_database(), s.database, s.slot_type, s.plugin, s.active, s.restart_lsn::pg_catalog.text, s.confirmed_flush_lsn::pg_catalog.text, s.wal_status FROM pg_catalog.pg_replication_slots s WHERE s.slot_name = $1";

const PUBLICATION_PREFLIGHT_PG14_SQL: &str = "SELECT p.pubname, p.puballtables, p.pubinsert, p.pubupdate, p.pubdelete, p.pubtruncate, p.pubviaroot, pt.schemaname, pt.tablename FROM pg_catalog.pg_publication p LEFT JOIN pg_catalog.pg_publication_tables pt ON pt.pubname = p.pubname WHERE p.pubname = $1 ORDER BY pt.schemaname ASC NULLS FIRST, pt.tablename ASC NULLS FIRST";

const PUBLICATION_PREFLIGHT_PG15_SQL: &str = "SELECT p.pubname, p.puballtables, p.pubinsert, p.pubupdate, p.pubdelete, p.pubtruncate, p.pubviaroot, pt.schemaname, pt.tablename, pt.attnames, pt.rowfilter FROM pg_catalog.pg_publication p LEFT JOIN pg_catalog.pg_publication_tables pt ON pt.pubname = p.pubname WHERE p.pubname = $1 ORDER BY pt.schemaname ASC NULLS FIRST, pt.tablename ASC NULLS FIRST";

const PUBLICATION_TYPES_PRELOAD_SQL: &str = "SELECT DISTINCT t.oid, tn.nspname, t.typname, t.typtype::pg_catalog.text, t.typcategory::pg_catalog.text, t.typdelim::pg_catalog.text, t.typelem, t.typbasetype, rng.rngsubtype, mrng.rngtypid, mrng.rngsubtype, ext.extname, ca.attname, ca.atttypid, ca.atttypmod, ca.attnum FROM pg_catalog.pg_publication_tables pt JOIN pg_catalog.pg_namespace rn ON rn.nspname = pt.schemaname JOIN pg_catalog.pg_class c ON c.relnamespace = rn.oid AND c.relname = pt.tablename JOIN pg_catalog.pg_attribute col ON col.attrelid = c.oid AND col.attnum > 0 AND NOT col.attisdropped JOIN pg_catalog.pg_type t ON t.oid = col.atttypid JOIN pg_catalog.pg_namespace tn ON tn.oid = t.typnamespace LEFT JOIN pg_catalog.pg_range rng ON rng.rngtypid = t.oid LEFT JOIN pg_catalog.pg_range mrng ON mrng.rngmultitypid = t.oid LEFT JOIN pg_catalog.pg_depend dep ON dep.classid = 1247 AND dep.objid = t.oid AND dep.deptype = 'e' LEFT JOIN pg_catalog.pg_extension ext ON ext.oid = dep.refobjid LEFT JOIN pg_catalog.pg_attribute ca ON t.typtype = 'c' AND ca.attrelid = t.typrelid AND ca.attnum > 0 AND NOT ca.attisdropped WHERE pt.pubname = $1 ORDER BY t.oid ASC, ca.attnum ASC NULLS FIRST";

const MAX_PRELOAD_DISCOVERY_ROWS: usize = 4096;
const MAX_PRELOAD_OID_BATCH: usize = 128;

const FINGERPRINT_DOMAIN: &[u8] = b"vertebra-postgres:publication_fingerprint:v1\0";

pub(super) struct VerifiedPreflight {
    pub(super) database: String,
    restart_lsn: u64,
    pub(super) confirmed_flush_lsn: u64,
    publication_fingerprint: String,
    has_published_tables: bool,
}

pub(super) struct SystemIdentification {
    pub(super) system_identifier: String,
    pub(super) timeline: i32,
    pub(super) xlogpos: u64,
    dbname: Option<String>,
}

pub(super) enum VerifiedConnectFailure {
    SlotActive(PostgresError),
    Other(PostgresError),
}

impl VerifiedConnectFailure {
    pub(super) fn into_error(self) -> PostgresError {
        match self {
            Self::SlotActive(err) | Self::Other(err) => err,
        }
    }
}

pub(super) fn ensure_session_capable_pooler(config: &PostgresConfig) -> Result<(), PostgresError> {
    if !matches!(config.pooler_mode, PoolerMode::Direct | PoolerMode::Session) {
        return Err(PostgresError::Interface(format!(
            "PostgreSQL logical replication requires explicit pooler_mode `direct` or `session`, got `{}`",
            config.pooler_mode.as_str()
        )));
    }
    Ok(())
}

pub(super) fn validate_replication_identifier(name: &str, kind: &str) -> Result<(), PostgresError> {
    if name.is_empty() {
        return Err(PostgresError::Data(format!(
            "PostgreSQL replication {kind} identifier cannot be empty"
        )));
    }
    let byte_len = name.len();
    if byte_len > MAX_REPLICATION_IDENTIFIER_BYTES {
        return Err(PostgresError::Data(format!(
            "PostgreSQL replication {kind} identifier {name:?} is {byte_len} UTF-8 bytes (exceeds maximum {MAX_REPLICATION_IDENTIFIER_BYTES})"
        )));
    }
    if name.as_bytes().contains(&0) {
        return Err(PostgresError::Data(format!(
            "PostgreSQL replication {kind} identifier cannot contain embedded NUL byte"
        )));
    }
    if name.chars().any(char::is_control) {
        return Err(PostgresError::Data(format!(
            "PostgreSQL replication {kind} identifier {name:?} cannot contain control characters"
        )));
    }
    Ok(())
}

/// Quote a validated replication slot name as a `repl_scanner.l` double-quoted identifier (`"..."`).
fn quote_replication_identifier(name: &str) -> String {
    let mut out = String::with_capacity(name.len() + 2);
    out.push('"');
    for ch in name.chars() {
        if ch == '"' {
            out.push_str("\"\"");
        } else {
            out.push(ch);
        }
    }
    out.push('"');
    out
}

/// Format a validated single publication identifier for `START_REPLICATION ... (publication_names '...')`.
///
/// PostgreSQL parses option values in two stages:
/// 1. `src/backend/replication/repl_scanner.l` scans standard `'...'` strings where `''` escapes
///    single quotes and backslashes remain literal (`xqinside = [^\']+`, with no `E'...'` prefix).
/// 2. `pgoutput.c` passes the decoded string into `SplitIdentifierString(..., ',')`, which folds
///    unquoted identifiers to lowercase and splits on unquoted commas/whitespace while preserving
///    case, commas, spaces, quotes (`""`), and backslashes inside `"..."`.
///
/// Simple lowercase ASCII SQL identifiers emit bare `'pub_name'`; any identifier containing
/// uppercase letters, commas, whitespace, quotes, backslashes, or other punctuation wraps inside
/// double quotes (`""` escaping `"`) before outer single-quote doubling (`''`), preventing option
/// or multi-publication injection while matching catalog `pubname` identically.
fn quote_publication_names_option(publication: &str) -> String {
    let ident_token = if is_simple_lowercase_sql_identifier(publication) {
        publication.to_owned()
    } else {
        quote_replication_identifier(publication)
    };
    let mut out = String::with_capacity(ident_token.len() + 2);
    out.push('\'');
    for ch in ident_token.chars() {
        if ch == '\'' {
            out.push_str("''");
        } else {
            out.push(ch);
        }
    }
    out.push('\'');
    out
}

fn is_simple_lowercase_sql_identifier(name: &str) -> bool {
    let bytes = name.as_bytes();
    let Some(&first) = bytes.first() else {
        return false;
    };
    let valid_start = first.is_ascii_lowercase() || first == b'_';
    valid_start
        && bytes[1..]
            .iter()
            .all(|&b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'_')
}

pub(super) fn build_start_replication_command_with_options(
    slot: &str,
    publication: &str,
    start_lsn: Option<u64>,
    options: super::ReplicationProtocolOptions,
) -> String {
    let quoted_slot = quote_replication_identifier(slot);
    let lsn_str = start_lsn.map_or_else(|| "0/0".to_string(), format_pg_lsn);
    let quoted_pub = quote_publication_names_option(publication);
    let streaming_str = if options.streaming { "on" } else { "false" };
    format!(
        "START_REPLICATION SLOT {quoted_slot} LOGICAL {lsn_str} (proto_version '{}', publication_names {quoted_pub}, binary 'false', streaming '{streaming_str}', messages 'true')",
        options.proto_version
    )
}

pub(super) async fn run_catalog_preflight(
    config: &PostgresConfig,
    slot: &str,
    publication: &str,
) -> Result<VerifiedPreflight, PostgresError> {
    let mut meta_conn = establish_standalone_connection(config, false).await?;
    let outcome =
        inspect_slot_and_publication(&mut meta_conn, config.connect_timeout, slot, publication)
            .await;
    close_connection_bounded(&mut meta_conn, config.connect_timeout).await;
    outcome
}

pub(super) async fn run_connect_preflight(
    config: &PostgresConfig,
    slot: &str,
    publication: &str,
    start_lsn: Option<u64>,
) -> Result<
    (
        VerifiedPreflight,
        TypeCatalog,
        HashMap<u32, (String, String)>,
    ),
    PostgresError,
> {
    let mut meta_conn = establish_standalone_connection(config, false).await?;
    let outcome = async {
        let preflight =
            inspect_slot_and_publication(&mut meta_conn, config.connect_timeout, slot, publication)
                .await?;
        if let Some(requested_lsn) = start_lsn {
            validate_start_lsn_floor(slot, requested_lsn, &preflight)?;
        }
        let (catalog, identities) = if preflight.has_published_tables {
            preload_publication_types(&mut meta_conn, config.connect_timeout, publication).await?
        } else {
            (crate::codecs::BUILTIN_CATALOG.clone(), HashMap::new())
        };
        Ok((preflight, catalog, identities))
    }
    .await;
    close_connection_bounded(&mut meta_conn, config.connect_timeout).await;
    outcome
}

pub(super) async fn run_verified_connect_preflight(
    config: &PostgresConfig,
    slot: &str,
    publication: &str,
    start_lsn: u64,
    expected: &VerifiedReplicationIdentity,
) -> Result<
    (
        VerifiedPreflight,
        u64,
        TypeCatalog,
        HashMap<u32, (String, String)>,
    ),
    VerifiedConnectFailure,
> {
    let mut meta_conn = establish_standalone_connection(config, false)
        .await
        .map_err(VerifiedConnectFailure::Other)?;
    let outcome = async {
        let preflight = inspect_slot_and_publication_inner(
            &mut meta_conn,
            config.connect_timeout,
            slot,
            publication,
            Some(&expected.database),
        )
        .await?;
        if preflight.publication_fingerprint != expected.publication_fingerprint {
            return Err(VerifiedConnectFailure::Other(PostgresError::Operational(
                format!(
                    "PostgreSQL publication {publication:?} fingerprint changed across resume: got {}, expected {} (identity_mismatch)",
                    preflight.publication_fingerprint, expected.publication_fingerprint
                ),
            )));
        }
        let resume_lsn = start_lsn.max(preflight.confirmed_flush_lsn);
        if resume_lsn < preflight.restart_lsn {
            return Err(VerifiedConnectFailure::Other(PostgresError::Operational(
                format!(
                    "resume LSN {} is behind slot {slot:?} restart_lsn {} (wal_unavailable)",
                    format_pg_lsn(resume_lsn),
                    format_pg_lsn(preflight.restart_lsn),
                ),
            )));
        }
        let (catalog, identities) = if preflight.has_published_tables {
            preload_publication_types(&mut meta_conn, config.connect_timeout, publication)
                .await
                .map_err(VerifiedConnectFailure::Other)?
        } else {
            (crate::codecs::BUILTIN_CATALOG.clone(), HashMap::new())
        };
        Ok((preflight, resume_lsn, catalog, identities))
    }
    .await;
    close_connection_bounded(&mut meta_conn, config.connect_timeout).await;
    outcome
}

async fn inspect_slot_and_publication(
    meta_conn: &mut PostgresConnection,
    timeout: Duration,
    slot: &str,
    publication: &str,
) -> Result<VerifiedPreflight, PostgresError> {
    inspect_slot_and_publication_inner(meta_conn, timeout, slot, publication, None)
        .await
        .map_err(VerifiedConnectFailure::into_error)
}

async fn inspect_slot_and_publication_inner(
    meta_conn: &mut PostgresConnection,
    timeout: Duration,
    slot: &str,
    publication: &str,
    expected_database: Option<&str>,
) -> Result<VerifiedPreflight, VerifiedConnectFailure> {
    let slot_params = [Parameter::new(PgValue::Text(slot.to_owned()))];
    let text_oids = [TEXT_OID];
    let slot_res = meta_conn
        .query_with_deadline(
            SLOT_PREFLIGHT_SQL,
            &slot_params,
            Some(&text_oids),
            CommandBudget::from_deadline(Some(Instant::now() + timeout)),
        )
        .await
        .map_err(VerifiedConnectFailure::Other)?;

    if slot_res.rows.is_empty() {
        return Err(VerifiedConnectFailure::Other(PostgresError::Operational(
            format!("PostgreSQL logical replication slot {slot:?} does not exist"),
        )));
    }
    if slot_res.rows.len() > 1 {
        return Err(VerifiedConnectFailure::Other(PostgresError::Protocol(
            format!(
                "expected 1 pg_replication_slots row for {slot:?}, got {}",
                slot_res.rows.len()
            ),
        )));
    }
    let row = &slot_res.rows[0];
    if row.len() != 8 {
        return Err(VerifiedConnectFailure::Other(PostgresError::Protocol(
            format!(
                "expected 8 columns from pg_replication_slots preflight, got {}",
                row.len()
            ),
        )));
    }

    let current_db =
        expect_non_null_text(&row[0], "current_database").map_err(VerifiedConnectFailure::Other)?;
    let slot_type = expect_non_null_text(&row[2], "pg_replication_slots.slot_type")
        .map_err(VerifiedConnectFailure::Other)?;
    if slot_type != "logical" {
        return Err(VerifiedConnectFailure::Other(PostgresError::Operational(
            format!(
                "PostgreSQL replication slot {slot:?} has slot_type {slot_type:?}; logical `pgoutput` slot required"
            ),
        )));
    }

    let slot_db = match &row[1] {
        PgValue::Text(s) => s.as_str(),
        PgValue::Null => {
            return Err(VerifiedConnectFailure::Other(PostgresError::Operational(
                format!("PostgreSQL logical replication slot {slot:?} has NULL database"),
            )));
        }
        other => {
            return Err(VerifiedConnectFailure::Other(PostgresError::Protocol(
                format!("unexpected pg_replication_slots.database value: {other:?}"),
            )));
        }
    };
    if slot_db != current_db {
        return Err(VerifiedConnectFailure::Other(PostgresError::Operational(
            format!(
                "PostgreSQL logical replication slot {slot:?} belongs to database {slot_db:?}, connected to {current_db:?}"
            ),
        )));
    }
    if let Some(exp_db) = expected_database
        && current_db != exp_db
    {
        return Err(VerifiedConnectFailure::Other(PostgresError::Operational(
            format!(
                "PostgreSQL logical replication database mismatch on resume: connected to {current_db:?}, expected {exp_db:?} (identity_mismatch)"
            ),
        )));
    }

    let plugin = match &row[3] {
        PgValue::Text(s) => s.as_str(),
        PgValue::Null => {
            return Err(VerifiedConnectFailure::Other(PostgresError::Operational(
                format!(
                    "PostgreSQL logical replication slot {slot:?} has NULL output plugin; `pgoutput` required"
                ),
            )));
        }
        other => {
            return Err(VerifiedConnectFailure::Other(PostgresError::Protocol(
                format!("unexpected pg_replication_slots.plugin value: {other:?}"),
            )));
        }
    };
    if plugin != "pgoutput" {
        return Err(VerifiedConnectFailure::Other(PostgresError::Operational(
            format!(
                "PostgreSQL logical replication slot {slot:?} uses output plugin {plugin:?}; `pgoutput` is required"
            ),
        )));
    }

    let active = expect_bool(&row[4], "pg_replication_slots.active")
        .map_err(VerifiedConnectFailure::Other)?;
    if active {
        return Err(VerifiedConnectFailure::SlotActive(
            PostgresError::Operational(format!(
                "PostgreSQL logical replication slot {slot:?} is already active"
            )),
        ));
    }

    if let PgValue::Text(wal_status) = &row[7]
        && wal_status.eq_ignore_ascii_case("lost")
    {
        return Err(VerifiedConnectFailure::Other(PostgresError::Operational(
            format!(
                "PostgreSQL logical replication slot {slot:?} WAL is invalidated (wal_unavailable: wal_status={wal_status:?})"
            ),
        )));
    }

    let restart_lsn_raw = match &row[5] {
        PgValue::Text(s) => s.as_str(),
        PgValue::Null => {
            return Err(VerifiedConnectFailure::Other(PostgresError::Operational(
                format!(
                    "PostgreSQL logical replication slot {slot:?} has NULL restart_lsn (wal_unavailable)"
                ),
            )));
        }
        other => {
            return Err(VerifiedConnectFailure::Other(PostgresError::Protocol(
                format!("unexpected pg_replication_slots.restart_lsn value: {other:?}"),
            )));
        }
    };
    let restart_lsn = parse_pg_lsn(restart_lsn_raw).map_err(|_| {
        VerifiedConnectFailure::Other(PostgresError::Protocol(format!(
            "malformed pg_replication_slots.restart_lsn {restart_lsn_raw:?} for slot {slot:?}"
        )))
    })?;

    let confirmed_raw = match &row[6] {
        PgValue::Text(s) => s.as_str(),
        PgValue::Null => {
            return Err(VerifiedConnectFailure::Other(PostgresError::Operational(
                format!(
                    "PostgreSQL logical replication slot {slot:?} has NULL confirmed_flush_lsn"
                ),
            )));
        }
        other => {
            return Err(VerifiedConnectFailure::Other(PostgresError::Protocol(
                format!("unexpected pg_replication_slots.confirmed_flush_lsn value: {other:?}"),
            )));
        }
    };
    let confirmed_flush_lsn = parse_pg_lsn(confirmed_raw).map_err(|_| {
        VerifiedConnectFailure::Other(PostgresError::Protocol(format!(
            "malformed pg_replication_slots.confirmed_flush_lsn {confirmed_raw:?} for slot {slot:?}"
        )))
    })?;

    let server_version_num = parse_server_version_num(meta_conn.parameters());
    let include_pg15_cols = server_version_num >= 150_000;
    let pub_sql = if include_pg15_cols {
        PUBLICATION_PREFLIGHT_PG15_SQL
    } else {
        PUBLICATION_PREFLIGHT_PG14_SQL
    };
    let pub_params = [Parameter::new(PgValue::Text(publication.to_owned()))];
    let pub_res = meta_conn
        .query_with_deadline(
            pub_sql,
            &pub_params,
            Some(&text_oids),
            CommandBudget::from_deadline(Some(Instant::now() + timeout)),
        )
        .await
        .map_err(VerifiedConnectFailure::Other)?;

    if pub_res.rows.is_empty() {
        return Err(VerifiedConnectFailure::Other(PostgresError::Operational(
            format!("PostgreSQL publication {publication:?} does not exist"),
        )));
    }
    let publication_fingerprint =
        hash_publication_rows(publication, &pub_res.rows, include_pg15_cols)
            .map_err(VerifiedConnectFailure::Other)?;
    let has_published_tables = pub_res.rows.iter().any(|r| {
        matches!(
            (r.get(7), r.get(8)),
            (Some(PgValue::Text(s)), Some(PgValue::Text(t))) if !s.is_empty() && !t.is_empty()
        )
    });

    Ok(VerifiedPreflight {
        database: current_db.to_owned(),
        restart_lsn,
        confirmed_flush_lsn,
        publication_fingerprint,
        has_published_tables,
    })
}

async fn preload_publication_types(
    meta_conn: &mut PostgresConnection,
    timeout: Duration,
    publication: &str,
) -> Result<(TypeCatalog, HashMap<u32, (String, String)>), PostgresError> {
    let mut catalog = TypeCatalog::new_with_builtins();
    let mut identities: HashMap<u32, (String, String)> = HashMap::new();
    let mut queried_oids: HashSet<u32> = HashSet::new();
    let mut total_rows = 0usize;

    let pub_params = [Parameter::new(PgValue::Text(publication.to_owned()))];
    let text_oids = [TEXT_OID];
    let root_res = meta_conn
        .query_with_deadline(
            PUBLICATION_TYPES_PRELOAD_SQL,
            &pub_params,
            Some(&text_oids),
            CommandBudget::from_deadline(Some(Instant::now() + timeout)),
        )
        .await?;

    total_rows = total_rows.saturating_add(root_res.rows.len());
    if total_rows > MAX_PRELOAD_DISCOVERY_ROWS {
        return Err(PostgresError::Operational(format!(
            "publication custom-type preload exceeded maximum catalog row cap ({MAX_PRELOAD_DISCOVERY_ROWS})"
        )));
    }

    let mut next_candidates = Vec::new();
    ingest_preloaded_type_rows(
        &mut catalog,
        &mut identities,
        &mut queried_oids,
        &root_res,
        &mut next_candidates,
    )?;

    let mut pending_oids = collect_unseen_child_oids(&catalog, &mut queried_oids, next_candidates);
    let mut round = 0usize;

    while !pending_oids.is_empty() {
        if round >= MAX_DISCOVERY_ROUNDS {
            return Err(PostgresError::Data(format!(
                "publication custom-type preload exceeded maximum transitive rounds ({MAX_DISCOVERY_ROUNDS})"
            )));
        }
        round += 1;

        let current_batch = std::mem::take(&mut pending_oids);
        let mut round_candidates = Vec::new();

        for chunk in current_batch.chunks(MAX_PRELOAD_OID_BATCH) {
            let sql = build_oid_preload_query(chunk.len());
            let params: Vec<Parameter> = chunk
                .iter()
                .map(|&oid| Parameter::new(PgValue::Int8(i64::from(oid))))
                .collect();
            let param_oids = vec![OID_OID; chunk.len()];
            let res = meta_conn
                .query_with_deadline(
                    &sql,
                    &params,
                    Some(&param_oids),
                    CommandBudget::from_deadline(Some(Instant::now() + timeout)),
                )
                .await?;
            total_rows = total_rows.saturating_add(res.rows.len());
            if total_rows > MAX_PRELOAD_DISCOVERY_ROWS {
                return Err(PostgresError::Operational(format!(
                    "publication custom-type preload exceeded maximum catalog row cap ({MAX_PRELOAD_DISCOVERY_ROWS})"
                )));
            }
            ingest_preloaded_type_rows(
                &mut catalog,
                &mut identities,
                &mut queried_oids,
                &res,
                &mut round_candidates,
            )?;
        }

        pending_oids = collect_unseen_child_oids(&catalog, &mut queried_oids, round_candidates);
    }

    let custom_oids: Vec<u32> = identities.keys().copied().collect();
    for oid in custom_oids {
        let _ = catalog.resolve_domain_base(oid)?;
    }

    Ok((catalog, identities))
}

fn collect_unseen_child_oids(
    catalog: &TypeCatalog,
    queried_oids: &mut HashSet<u32>,
    candidates: Vec<u32>,
) -> Vec<u32> {
    let mut pending = Vec::new();
    for oid in candidates {
        if oid != 0 && catalog.type_info(oid).is_none() && queried_oids.insert(oid) {
            pending.push(oid);
        }
    }
    pending
}

fn build_oid_preload_query(param_count: usize) -> String {
    let mut placeholders = String::with_capacity(param_count * 5);
    for idx in 1..=param_count {
        if idx > 1 {
            placeholders.push_str(", ");
        }
        placeholders.push('$');
        placeholders.push_str(&idx.to_string());
    }
    format!(
        "SELECT DISTINCT t.oid, tn.nspname, t.typname, t.typtype::pg_catalog.text, t.typcategory::pg_catalog.text, t.typdelim::pg_catalog.text, t.typelem, t.typbasetype, rng.rngsubtype, mrng.rngtypid, mrng.rngsubtype, ext.extname, ca.attname, ca.atttypid, ca.atttypmod, ca.attnum FROM pg_catalog.pg_type t JOIN pg_catalog.pg_namespace tn ON tn.oid = t.typnamespace LEFT JOIN pg_catalog.pg_range rng ON rng.rngtypid = t.oid LEFT JOIN pg_catalog.pg_range mrng ON mrng.rngmultitypid = t.oid LEFT JOIN pg_catalog.pg_depend dep ON dep.classid = 1247 AND dep.objid = t.oid AND dep.deptype = 'e' LEFT JOIN pg_catalog.pg_extension ext ON ext.oid = dep.refobjid LEFT JOIN pg_catalog.pg_attribute ca ON t.typtype = 'c' AND ca.attrelid = t.typrelid AND ca.attnum > 0 AND NOT ca.attisdropped WHERE t.oid IN ({placeholders}) ORDER BY t.oid ASC, ca.attnum ASC NULLS FIRST"
    )
}

fn ingest_preloaded_type_rows(
    catalog: &mut TypeCatalog,
    identities: &mut HashMap<u32, (String, String)>,
    queried_oids: &mut HashSet<u32>,
    result: &QueryResult,
    next_candidates: &mut Vec<u32>,
) -> Result<(), PostgresError> {
    let mut composite_headers: HashMap<u32, (String, String, u8)> = HashMap::new();
    let mut composite_fields: HashMap<u32, Vec<(i32, CompositeField)>> = HashMap::new();

    for (row_idx, row) in result.rows.iter().enumerate() {
        if row.len() < 16 {
            return Err(PostgresError::Protocol(format!(
                "expected 16 columns from publication custom-type preload row {row_idx}, got {}",
                row.len()
            )));
        }

        let oid = preload_cell_u32(row.first())?;
        if oid == 0 {
            return Err(PostgresError::Protocol(format!(
                "publication custom-type preload row {row_idx} returned invalid type oid 0"
            )));
        }
        queried_oids.insert(oid);

        let is_seeded_builtin = catalog.type_info(oid).is_some() && !identities.contains_key(&oid);
        if is_seeded_builtin {
            continue;
        }

        let schema = preload_cell_opt_str(row.get(1))
            .ok_or_else(|| {
                PostgresError::Protocol(format!(
                    "publication custom-type preload OID {oid} missing nspname"
                ))
            })?
            .to_owned();
        let name = preload_cell_opt_str(row.get(2))
            .filter(|s| !s.is_empty())
            .ok_or_else(|| {
                PostgresError::Protocol(format!(
                    "publication custom-type preload OID {oid} missing typname"
                ))
            })?
            .to_owned();
        let typtype = preload_cell_opt_str(row.get(3)).unwrap_or("b");
        let typcategory = preload_cell_opt_str(row.get(4)).unwrap_or("");
        let delimiter = preload_cell_opt_str(row.get(5))
            .and_then(|s| s.as_bytes().first().copied())
            .unwrap_or(b',');
        let typelem = preload_cell_u32(row.get(6))?;
        let typbasetype = preload_cell_u32(row.get(7))?;
        let rngsubtype = preload_cell_u32(row.get(8))?;
        let mrngtypid = preload_cell_u32(row.get(9))?;
        let mrngsubtype = preload_cell_u32(row.get(10))?;
        let extname = preload_cell_opt_str(row.get(11)).filter(|s| !s.is_empty());

        identities.insert(oid, (schema.clone(), name.clone()));

        match typtype {
            "c" => {
                composite_headers
                    .entry(oid)
                    .or_insert_with(|| (schema, name, delimiter));
                let entry = composite_fields.entry(oid).or_default();
                let attnum = preload_cell_i32(row.get(15), 0)?;
                if attnum > 0
                    && let Some(att_name) =
                        preload_cell_opt_str(row.get(12)).filter(|s| !s.is_empty())
                {
                    let atttypid = preload_cell_u32(row.get(13))?;
                    if atttypid == 0 {
                        return Err(PostgresError::Data(format!(
                            "composite OID {oid} attribute {att_name:?} has invalid atttypid 0"
                        )));
                    }
                    let atttypmod = preload_cell_i32(row.get(14), -1)?;
                    next_candidates.push(atttypid);
                    entry.push((
                        attnum,
                        CompositeField {
                            name: att_name.to_owned(),
                            type_oid: atttypid,
                            type_modifier: atttypmod,
                        },
                    ));
                }
            }
            "d" => {
                if typbasetype == 0 {
                    return Err(PostgresError::Data(format!(
                        "domain OID {oid} ({name:?}) has invalid typbasetype 0"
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
            "r" => {
                if rngsubtype != 0 {
                    next_candidates.push(rngsubtype);
                }
                catalog.insert_custom_type(TypeInfo {
                    oid,
                    schema,
                    name,
                    kind: TypeKind::Range,
                    delimiter,
                });
            }
            "m" => {
                if mrngtypid != 0 {
                    next_candidates.push(mrngtypid);
                }
                if mrngsubtype != 0 {
                    next_candidates.push(mrngsubtype);
                }
                catalog.insert_custom_type(TypeInfo {
                    oid,
                    schema,
                    name,
                    kind: TypeKind::Range,
                    delimiter,
                });
            }
            _ => {
                let is_array = typelem != 0
                    && (typcategory == "A" || (name.starts_with('_') && extname.is_none()));
                if is_array {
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
        numbered.dedup_by_key(|(attnum, _)| *attnum);
        let fields = numbered.into_iter().map(|(_, field)| field).collect();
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

fn preload_cell_u32(val: Option<&PgValue>) -> Result<u32, PostgresError> {
    match val {
        None | Some(PgValue::Null) => Ok(0),
        Some(PgValue::Int2(v)) => u32::try_from(*v)
            .map_err(|_| PostgresError::Protocol(format!("negative catalog OID {v}"))),
        Some(PgValue::Int4(v)) => u32::try_from(*v)
            .map_err(|_| PostgresError::Protocol(format!("negative catalog OID {v}"))),
        Some(PgValue::Int8(v)) => u32::try_from(*v)
            .map_err(|_| PostgresError::Protocol(format!("out-of-range catalog OID {v}"))),
        Some(PgValue::Text(s)) => {
            let trimmed = s.trim();
            if trimmed.is_empty() {
                Ok(0)
            } else {
                trimmed.parse::<u32>().map_err(|_| {
                    PostgresError::Protocol(format!("invalid catalog u32 literal {trimmed:?}"))
                })
            }
        }
        other => Err(PostgresError::Protocol(format!(
            "unexpected catalog u32 cell value {other:?}"
        ))),
    }
}

fn preload_cell_i32(val: Option<&PgValue>, default: i32) -> Result<i32, PostgresError> {
    match val {
        None | Some(PgValue::Null) => Ok(default),
        Some(PgValue::Int2(v)) => Ok(i32::from(*v)),
        Some(PgValue::Int4(v)) => Ok(*v),
        Some(PgValue::Int8(v)) => i32::try_from(*v)
            .map_err(|_| PostgresError::Protocol(format!("out-of-range catalog i32 {v}"))),
        Some(PgValue::Text(s)) => {
            let trimmed = s.trim();
            if trimmed.is_empty() {
                Ok(default)
            } else {
                trimmed.parse::<i32>().map_err(|_| {
                    PostgresError::Protocol(format!("invalid catalog i32 literal {trimmed:?}"))
                })
            }
        }
        other => Err(PostgresError::Protocol(format!(
            "unexpected catalog i32 cell value {other:?}"
        ))),
    }
}

fn preload_cell_opt_str(val: Option<&PgValue>) -> Option<&str> {
    match val {
        Some(PgValue::Text(s)) => Some(s.as_str()),
        _ => None,
    }
}

fn validate_start_lsn_floor(
    slot: &str,
    requested_lsn: u64,
    preflight: &VerifiedPreflight,
) -> Result<(), PostgresError> {
    if requested_lsn < preflight.restart_lsn {
        return Err(PostgresError::Operational(format!(
            "requested start_lsn {} is behind slot {slot:?} restart_lsn {} (wal_unavailable)",
            format_pg_lsn(requested_lsn),
            format_pg_lsn(preflight.restart_lsn),
        )));
    }
    if requested_lsn < preflight.confirmed_flush_lsn {
        return Err(PostgresError::Operational(format!(
            "requested start_lsn {} rewinds behind slot {slot:?} confirmed_flush_lsn {} (stale checkpoint rewind; wal_unavailable)",
            format_pg_lsn(requested_lsn),
            format_pg_lsn(preflight.confirmed_flush_lsn),
        )));
    }
    Ok(())
}

fn parse_server_version_num(parameters: &BTreeMap<String, String>) -> u32 {
    if let Some(raw_num) = parameters.get("server_version_num")
        && let Ok(parsed) = raw_num.trim().parse::<u32>()
    {
        return parsed;
    }
    let Some(raw_ver) = parameters.get("server_version") else {
        return 0;
    };
    let token = raw_ver.split_whitespace().next().unwrap_or("");
    let mut parts = token.split('.');
    let Some(major) = parts.next().and_then(parse_leading_u32) else {
        return 0;
    };
    let minor = parts.next().and_then(parse_leading_u32).unwrap_or(0);
    if major >= 10 {
        major.saturating_mul(10_000).saturating_add(minor)
    } else {
        let patch = parts.next().and_then(parse_leading_u32).unwrap_or(0);
        major
            .saturating_mul(10_000)
            .saturating_add(minor.saturating_mul(100))
            .saturating_add(patch)
    }
}

fn parse_leading_u32(segment: &str) -> Option<u32> {
    let digits_len = segment.bytes().take_while(u8::is_ascii_digit).count();
    if digits_len == 0 {
        return None;
    }
    segment[..digits_len].parse::<u32>().ok()
}

fn hash_publication_rows(
    expected_publication: &str,
    rows: &[Vec<PgValue>],
    include_pg15_cols: bool,
) -> Result<String, PostgresError> {
    let expected_cols = if include_pg15_cols { 11 } else { 9 };
    let mut hasher = Sha256::new();
    hasher.update(FINGERPRINT_DOMAIN);
    hasher.update([u8::from(include_pg15_cols)]);
    hasher.update((rows.len() as u64).to_be_bytes());

    for (row_idx, row) in rows.iter().enumerate() {
        if row.len() != expected_cols {
            return Err(PostgresError::Protocol(format!(
                "expected {expected_cols} columns from pg_publication preflight row {row_idx}, got {}",
                row.len()
            )));
        }
        hasher.update((row_idx as u64).to_be_bytes());
        let pubname = expect_non_null_text(&row[0], "pg_publication.pubname")?;
        if pubname != expected_publication {
            return Err(PostgresError::Protocol(format!(
                "pg_publication returned {pubname:?} while querying {expected_publication:?}"
            )));
        }
        hash_scalar_text(&mut hasher, pubname);
        for (col_idx, label) in [
            (1, "puballtables"),
            (2, "pubinsert"),
            (3, "pubupdate"),
            (4, "pubdelete"),
            (5, "pubtruncate"),
            (6, "pubviaroot"),
        ] {
            let flag = expect_bool(&row[col_idx], label)?;
            hasher.update([0x02, u8::from(flag)]);
        }
        hash_nullable_text(&mut hasher, &row[7], "pg_publication_tables.schemaname")?;
        hash_nullable_text(&mut hasher, &row[8], "pg_publication_tables.tablename")?;
        if include_pg15_cols {
            hash_attnames_value(&mut hasher, &row[9])?;
            hash_nullable_text(&mut hasher, &row[10], "pg_publication_tables.rowfilter")?;
        }
    }

    let digest = hasher.finalize();
    Ok(encode_hex_lower(&digest))
}

fn hash_scalar_text(hasher: &mut Sha256, val: &str) {
    hasher.update([0x01]);
    hasher.update((val.len() as u64).to_be_bytes());
    hasher.update(val.as_bytes());
}

fn hash_nullable_text(
    hasher: &mut Sha256,
    val: &PgValue,
    label: &str,
) -> Result<(), PostgresError> {
    match val {
        PgValue::Null => {
            hasher.update([0x00]);
            Ok(())
        }
        PgValue::Text(s) => {
            hash_scalar_text(hasher, s);
            Ok(())
        }
        other => Err(PostgresError::Protocol(format!(
            "unexpected {label} value in publication preflight: {other:?}"
        ))),
    }
}

fn hash_attnames_value(hasher: &mut Sha256, val: &PgValue) -> Result<(), PostgresError> {
    match val {
        PgValue::Null => {
            hasher.update([0x00]);
            Ok(())
        }
        PgValue::Text(s) => {
            hash_scalar_text(hasher, s);
            Ok(())
        }
        PgValue::Array {
            dimensions, values, ..
        } => {
            hasher.update([0x03]);
            hasher.update((dimensions.len() as u64).to_be_bytes());
            for &dim in dimensions {
                hasher.update((dim as u64).to_be_bytes());
            }
            hasher.update((values.len() as u64).to_be_bytes());
            for elem in values {
                hash_attnames_value(hasher, elem)?;
            }
            Ok(())
        }
        other => Err(PostgresError::Protocol(format!(
            "unexpected pg_publication_tables.attnames value: {other:?}"
        ))),
    }
}

fn encode_hex_lower(bytes: &[u8]) -> String {
    const HEX: &[u8; 16] = b"0123456789abcdef";
    let mut out = String::with_capacity(bytes.len() * 2);
    for &b in bytes {
        out.push(HEX[(b >> 4) as usize] as char);
        out.push(HEX[(b & 0x0F) as usize] as char);
    }
    out
}

fn expect_non_null_text<'a>(val: &'a PgValue, label: &str) -> Result<&'a str, PostgresError> {
    match val {
        PgValue::Text(s) => Ok(s.as_str()),
        other => Err(PostgresError::Protocol(format!(
            "expected non-null text for {label}, got {other:?}"
        ))),
    }
}

fn expect_bool(val: &PgValue, label: &str) -> Result<bool, PostgresError> {
    match val {
        PgValue::Bool(b) => Ok(*b),
        other => Err(PostgresError::Protocol(format!(
            "expected boolean for {label}, got {other:?}"
        ))),
    }
}

pub(super) async fn run_identify_system(
    repl_conn: &mut PostgresConnection,
    timeout: Duration,
) -> Result<SystemIdentification, PostgresError> {
    let mut results = repl_conn
        .simple_query_with_deadline(
            "IDENTIFY_SYSTEM",
            CommandBudget::from_deadline(Some(Instant::now() + timeout)),
        )
        .await?;
    if results.len() != 1 {
        return Err(PostgresError::Protocol(format!(
            "expected 1 result set from IDENTIFY_SYSTEM, got {}",
            results.len()
        )));
    }
    let res = results.remove(0);
    if res.rows.len() != 1 {
        return Err(PostgresError::Protocol(format!(
            "expected 1 row from IDENTIFY_SYSTEM, got {}",
            res.rows.len()
        )));
    }
    let row = &res.rows[0];
    if row.len() < 3 {
        return Err(PostgresError::Protocol(format!(
            "expected at least 3 columns from IDENTIFY_SYSTEM, got {}",
            row.len()
        )));
    }

    let system_identifier = expect_non_null_text(&row[0], "IDENTIFY_SYSTEM.systemid")?.to_owned();
    if system_identifier.is_empty() {
        return Err(PostgresError::Protocol(
            "IDENTIFY_SYSTEM returned an empty systemid".to_string(),
        ));
    }

    let timeline = match &row[1] {
        PgValue::Int4(v) => *v,
        PgValue::Int2(v) => i32::from(*v),
        PgValue::Int8(v) => i32::try_from(*v).map_err(|_| {
            PostgresError::Protocol(format!("IDENTIFY_SYSTEM timeline {v} overflows i32"))
        })?,
        PgValue::Text(s) => s.parse::<i32>().map_err(|e| {
            PostgresError::Protocol(format!("invalid IDENTIFY_SYSTEM timeline {s:?}: {e}"))
        })?,
        other => {
            return Err(PostgresError::Protocol(format!(
                "unexpected IDENTIFY_SYSTEM.timeline value: {other:?}"
            )));
        }
    };
    if timeline < 1 {
        return Err(PostgresError::Protocol(format!(
            "IDENTIFY_SYSTEM returned non-positive timeline {timeline}"
        )));
    }

    let xlogpos_raw = expect_non_null_text(&row[2], "IDENTIFY_SYSTEM.xlogpos")?;
    let xlogpos = parse_pg_lsn(xlogpos_raw).map_err(|_| {
        PostgresError::Protocol(format!("malformed IDENTIFY_SYSTEM.xlogpos {xlogpos_raw:?}"))
    })?;

    let dbname = match row.get(3) {
        None | Some(PgValue::Null) => None,
        Some(PgValue::Text(s)) => Some(s.clone()),
        Some(other) => {
            return Err(PostgresError::Protocol(format!(
                "unexpected IDENTIFY_SYSTEM.dbname value: {other:?}"
            )));
        }
    };

    Ok(SystemIdentification {
        system_identifier,
        timeline,
        xlogpos,
        dbname,
    })
}

pub(super) fn verify_system_database(
    system: &SystemIdentification,
    expected_database: &str,
) -> Result<(), PostgresError> {
    match system.dbname.as_deref() {
        Some(db) if db == expected_database => Ok(()),
        Some(db) => Err(PostgresError::Operational(format!(
            "IDENTIFY_SYSTEM reported database {db:?}, expected {expected_database:?}"
        ))),
        None => Err(PostgresError::Operational(format!(
            "IDENTIFY_SYSTEM returned NULL dbname on database-scoped replication session for {expected_database:?}"
        ))),
    }
}

pub(super) fn build_verified_identity(
    slot: &str,
    preflight: VerifiedPreflight,
    system: SystemIdentification,
) -> VerifiedReplicationIdentity {
    VerifiedReplicationIdentity {
        system_identifier: system.system_identifier,
        timeline: system.timeline,
        database: preflight.database,
        slot: slot.to_owned(),
        publication_fingerprint: preflight.publication_fingerprint,
        confirmed_flush_lsn: preflight.confirmed_flush_lsn,
        restart_lsn: preflight.restart_lsn,
    }
}
