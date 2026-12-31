use std::sync::{LazyLock, Mutex};

use vertebra_db::py_cursor::{DEFAULT_PLAN_CACHE_CAPACITY, PlanLruCache};

use crate::errors::OracleError;

/// Validate an Oracle savepoint identifier against ASCII `[A-Za-z_][A-Za-z0-9_$#]*`.
pub fn validate_savepoint_identifier(name: &str) -> Result<(), OracleError> {
    let bytes = name.as_bytes();
    if bytes.is_empty() || bytes.len() > 128 {
        return Err(OracleError::Server {
            code: 900,
            message: format!("ORA-00900: invalid savepoint identifier `{name}`"),
        });
    }
    if !matches!(bytes[0], b'A'..=b'Z' | b'a'..=b'z' | b'_') {
        return Err(OracleError::Server {
            code: 900,
            message: format!("ORA-00900: invalid savepoint identifier `{name}`"),
        });
    }
    if !bytes[1..]
        .iter()
        .all(|b| matches!(b, b'A'..=b'Z' | b'a'..=b'z' | b'0'..=b'9' | b'_' | b'$' | b'#'))
    {
        return Err(OracleError::Server {
            code: 900,
            message: format!("ORA-00900: invalid savepoint identifier `{name}`"),
        });
    }
    Ok(())
}

#[derive(Clone, Debug)]
pub(super) struct ReturningClause {
    pub(super) columns: Vec<String>,
    pub(super) out_vars: Vec<String>,
}

pub(super) fn parse_returning_clause(sql: &str) -> Option<ReturningClause> {
    let upper = sql.to_ascii_uppercase();
    let ret_pos = find_keyword_outside_quotes(&upper, "RETURNING")
        .or_else(|| find_keyword_outside_quotes(&upper, "RETURN"))?;
    let kw_len = if upper[ret_pos..].starts_with("RETURNING") {
        "RETURNING".len()
    } else {
        "RETURN".len()
    };
    let after_ret_offset = ret_pos + kw_len;
    let after_ret_upper = &upper[after_ret_offset..];
    let into_rel = find_keyword_outside_quotes(after_ret_upper, "INTO")?;
    let into_pos = after_ret_offset + into_rel;
    let cols_part = sql[after_ret_offset..into_pos].trim();
    let vars_part = sql[into_pos + "INTO".len()..]
        .trim()
        .trim_end_matches(';')
        .trim();
    if cols_part.is_empty() || vars_part.is_empty() {
        return None;
    }
    let columns: Vec<String> = split_top_level_commas(cols_part)
        .into_iter()
        .map(|c| extract_column_alias_or_name(c.trim()))
        .collect();
    let out_vars: Vec<String> = split_top_level_commas(vars_part)
        .into_iter()
        .map(|v| v.trim().strip_prefix(':').unwrap_or(v.trim()).to_owned())
        .collect();
    Some(ReturningClause { columns, out_vars })
}

fn find_keyword_outside_quotes(upper_sql: &str, keyword: &str) -> Option<usize> {
    let bytes = upper_sql.as_bytes();
    let kw = keyword.as_bytes();
    let mut in_single = false;
    let mut in_double = false;
    let mut i = 0;
    while i + kw.len() <= bytes.len() {
        let b = bytes[i];
        if b == b'\'' && !in_double {
            in_single = !in_single;
            i += 1;
            continue;
        }
        if b == b'"' && !in_single {
            in_double = !in_double;
            i += 1;
            continue;
        }
        if !in_single && !in_double && &bytes[i..i + kw.len()] == kw {
            let prev_ok = i == 0 || !is_ident_char(bytes[i - 1]);
            let next_ok = i + kw.len() == bytes.len() || !is_ident_char(bytes[i + kw.len()]);
            if prev_ok && next_ok {
                return Some(i);
            }
        }
        i += 1;
    }
    None
}

pub(super) fn is_ident_char(b: u8) -> bool {
    matches!(b, b'A'..=b'Z' | b'a'..=b'z' | b'0'..=b'9' | b'_' | b'$' | b'#' | b':')
}

fn split_top_level_commas(input: &str) -> Vec<&str> {
    let mut out = Vec::new();
    let bytes = input.as_bytes();
    let mut depth = 0i32;
    let mut in_single = false;
    let mut start = 0usize;
    for (idx, &b) in bytes.iter().enumerate() {
        if b == b'\'' {
            in_single = !in_single;
        } else if !in_single {
            if b == b'(' {
                depth += 1;
            } else if b == b')' {
                depth = (depth - 1).max(0);
            } else if b == b',' && depth == 0 {
                out.push(&input[start..idx]);
                start = idx + 1;
            }
        }
    }
    out.push(&input[start..]);
    out
}

fn extract_column_alias_or_name(expr: &str) -> String {
    let trimmed = expr.trim();
    let upper = trimmed.to_ascii_uppercase();
    if let Some(as_pos) = find_keyword_outside_quotes(&upper, "AS") {
        let alias = trimmed[as_pos + 2..].trim().trim_matches('"');
        if !alias.is_empty() {
            return alias.to_ascii_uppercase();
        }
    }
    let clean = trimmed.trim_matches('"');
    let after_dot = clean.rsplit('.').next().unwrap_or(clean).trim();
    after_dot.to_ascii_uppercase()
}

pub(super) fn strip_leading_sql_comments(sql: &str) -> &str {
    let mut s = sql.trim();
    loop {
        if s.starts_with("/*")
            && let Some(end) = s.find("*/")
        {
            s = s[end + 2..].trim();
            continue;
        }
        if s.starts_with("--") {
            if let Some(nl) = s.find('\n') {
                s = s[nl + 1..].trim();
                continue;
            }
            return "";
        }
        break;
    }
    s
}

/// High-level Oracle statement kind used by the worker and native cursor.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub(crate) enum StatementKind {
    Query,
    DmlOrPlsql,
}

/// Cached per-SQL-text classification facts computed without Python scanning.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub(crate) struct StatementFacts {
    pub kind: StatementKind,
    pub touches_session_context: bool,
}

pub(super) fn is_plsql_block(sql: &str) -> bool {
    let trimmed = strip_leading_sql_comments(sql);
    let end = trimmed
        .find(|c: char| !(c.is_ascii_alphanumeric() || c == '_'))
        .unwrap_or(trimmed.len());
    let head = &trimmed[..end];
    head.eq_ignore_ascii_case("BEGIN")
        || head.eq_ignore_ascii_case("DECLARE")
        || head.eq_ignore_ascii_case("CALL")
}

fn starts_with_ascii_ci(s: &str, prefix: &str) -> bool {
    s.get(..prefix.len())
        .is_some_and(|head| head.eq_ignore_ascii_case(prefix))
}

fn compute_statement_facts(sql: &str) -> StatementFacts {
    let trimmed = strip_leading_sql_comments(sql);
    let kind = if starts_with_ascii_ci(trimmed, "SELECT") || starts_with_ascii_ci(trimmed, "WITH") {
        StatementKind::Query
    } else {
        StatementKind::DmlOrPlsql
    };
    let upper = sql.to_ascii_uppercase();
    let touches_session_context = upper.contains("DBMS_SESSION")
        || upper.contains("SET_IDENTIFIER")
        || upper.contains("CLEAR_IDENTIFIER");
    StatementFacts {
        kind,
        touches_session_context,
    }
}

static STATEMENT_FACTS_CACHE: LazyLock<Mutex<PlanLruCache<StatementFacts>>> =
    LazyLock::new(|| Mutex::new(PlanLruCache::new(DEFAULT_PLAN_CACHE_CAPACITY)));

/// Return cached [`StatementFacts`] for `sql`, computing and caching on a miss (LRU capacity 512).
pub(crate) fn statement_facts(sql: &str) -> StatementFacts {
    {
        let mut cache = STATEMENT_FACTS_CACHE
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        if let Some(hit) = cache.get(sql) {
            return hit;
        }
    }
    let facts = compute_statement_facts(sql);
    let mut cache = STATEMENT_FACTS_CACHE
        .lock()
        .unwrap_or_else(|e| e.into_inner());
    cache.insert(sql.into(), facts)
}

#[cfg(test)]
mod tests {
    use vertebra_db::py_cursor::{DEFAULT_PLAN_CACHE_CAPACITY, PlanLruCache};

    use super::{
        StatementFacts, StatementKind, compute_statement_facts, statement_facts,
        validate_savepoint_identifier,
    };
    use crate::errors::OracleError;

    #[test]
    fn savepoint_identifier_validation_enforces_oracle_rules() {
        assert!(validate_savepoint_identifier("sp_1").is_ok());
        assert!(validate_savepoint_identifier("_vtb_pipe_1$#").is_ok());
        assert!(matches!(
            validate_savepoint_identifier(""),
            Err(OracleError::Server { code: 900, .. })
        ));
        assert!(matches!(
            validate_savepoint_identifier("1bad"),
            Err(OracleError::Server { code: 900, .. })
        ));
        assert!(matches!(
            validate_savepoint_identifier("sp;drop"),
            Err(OracleError::Server { code: 900, .. })
        ));
    }

    #[test]
    fn statement_facts_classifies_queries_dml_plsql_and_session_context() {
        let select_facts = statement_facts("  /* c */ select 1 from dual");
        assert_eq!(
            select_facts,
            StatementFacts {
                kind: StatementKind::Query,
                touches_session_context: false,
            }
        );

        let with_facts = statement_facts("WITH x AS (SELECT 1 FROM dual) SELECT * FROM x");
        assert_eq!(
            with_facts,
            StatementFacts {
                kind: StatementKind::Query,
                touches_session_context: false,
            }
        );

        let plsql_facts = statement_facts("BEGIN NULL; END;");
        assert_eq!(
            plsql_facts,
            StatementFacts {
                kind: StatementKind::DmlOrPlsql,
                touches_session_context: false,
            }
        );

        let dml_facts = statement_facts("insert into t values (1)");
        assert_eq!(
            dml_facts,
            StatementFacts {
                kind: StatementKind::DmlOrPlsql,
                touches_session_context: false,
            }
        );

        let session_facts = statement_facts("BEGIN DBMS_SESSION.SET_IDENTIFIER(:value); END;");
        assert_eq!(
            session_facts,
            StatementFacts {
                kind: StatementKind::DmlOrPlsql,
                touches_session_context: true,
            }
        );

        let clear_facts = statement_facts("BEGIN clear_identifier; END;");
        assert!(clear_facts.touches_session_context);
    }

    #[test]
    fn statement_facts_lru_caches_without_rescan_and_evicts_at_capacity() {
        let mut lru: PlanLruCache<StatementFacts> = PlanLruCache::new(DEFAULT_PLAN_CACHE_CAPACITY);
        let sql = "SELECT 42 FROM dual";
        let first = lru.insert(sql.into(), compute_statement_facts(sql));
        let second = lru.get(sql).expect("cache hit");
        assert_eq!(first, second);
        assert_eq!(first.kind, StatementKind::Query);
        assert_eq!(lru.len(), 1);

        let mut small: PlanLruCache<StatementFacts> = PlanLruCache::new(2);
        small.insert(
            "SELECT 1 FROM dual".into(),
            compute_statement_facts("SELECT 1 FROM dual"),
        );
        small.insert(
            "SELECT 2 FROM dual".into(),
            compute_statement_facts("SELECT 2 FROM dual"),
        );
        assert!(small.get("SELECT 1 FROM dual").is_some());
        small.insert(
            "SELECT 3 FROM dual".into(),
            compute_statement_facts("SELECT 3 FROM dual"),
        );
        assert_eq!(small.len(), 2);
        assert!(small.get("SELECT 1 FROM dual").is_some());
        assert!(small.get("SELECT 2 FROM dual").is_none());
        assert!(small.get("SELECT 3 FROM dual").is_some());
    }

    #[test]
    fn is_plsql_block_classifies_blocks_and_comments() {
        for sql in [
            "BEGIN :out := 99; END;",
            "  begin null; end;",
            "DECLARE v NUMBER := 1; BEGIN :out := v; END;",
            "CALL my_proc(:1)",
            "/* leading comment */\n-- another\nBEGIN NULL; END;",
            "-- single line\nDECLARE x INT; BEGIN NULL; END;",
        ] {
            assert!(
                super::is_plsql_block(sql),
                "expected PL/SQL block for: {sql}"
            );
        }
        for sql in [
            "",
            "SELECT 1 FROM dual",
            "INSERT INTO t VALUES (:1)",
            "UPDATE t SET a = :1",
            "DELETE FROM t WHERE id = :1",
            "MERGE INTO t USING dual ON (1=1) WHEN MATCHED THEN UPDATE SET a = 1",
            "CREATE PROCEDURE p AS BEGIN NULL; END;",
            "BEGIN_COL",
            "CALL1()",
        ] {
            assert!(
                !super::is_plsql_block(sql),
                "unexpected PL/SQL block for: {sql}"
            );
        }
    }
}
