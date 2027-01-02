#[cfg(any(feature = "pyo3", test))]
use std::sync::LazyLock;

#[cfg(any(feature = "pyo3", test))]
use vertebra_db::plan_cache::{DEFAULT_PLAN_CACHE_CAPACITY, ShardedPlanCache};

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

fn strip_leading_oracle_comments(mut sql: &str) -> &str {
    loop {
        sql = sql.trim_start();
        if let Some(after_dash) = sql.strip_prefix("--") {
            match after_dash.find('\n') {
                Some(nl) => sql = &after_dash[nl + 1..],
                None => return "",
            }
        } else if let Some(after_open) = sql.strip_prefix("/*") {
            match after_open.find("*/") {
                Some(close) => sql = &after_open[close + 2..],
                None => return "",
            }
        } else {
            return sql;
        }
    }
}

pub(super) fn strip_leading_sql_comments(sql: &str) -> &str {
    strip_leading_oracle_comments(sql).trim()
}

fn q_quote_closing_delimiter(open: char) -> char {
    match open {
        '[' => ']',
        '{' => '}',
        '<' => '>',
        '(' => ')',
        other => other,
    }
}

fn is_word_boundary_before(bytes: &[u8], pos: usize) -> bool {
    pos == 0
        || !(bytes[pos - 1].is_ascii_alphanumeric() || matches!(bytes[pos - 1], b'_' | b'$' | b'#'))
}

fn advance_q_quote(sql: &str, after_quote_idx: usize) -> Result<usize, OracleError> {
    let rest = &sql[after_quote_idx..];
    let Some(open) = rest.chars().next() else {
        return Err(OracleError::Interface(
            "Oracle describe() received an unterminated q-quote string literal".to_owned(),
        ));
    };
    let close = q_quote_closing_delimiter(open);
    let mut cursor = after_quote_idx + open.len_utf8();
    let close_len = close.len_utf8();
    while cursor < sql.len() {
        let ch = sql[cursor..].chars().next().unwrap_or('\0');
        let next = cursor + ch.len_utf8();
        if ch == close && sql.as_bytes().get(next) == Some(&b'\'') {
            return Ok(cursor + close_len + 1);
        }
        cursor = next;
    }
    Err(OracleError::Interface(
        "Oracle describe() received an unterminated q-quote string literal".to_owned(),
    ))
}

/// Validate that `sql` is a read-only `SELECT` or `WITH` query safe for parse-only `describe()`.
///
/// Rejects empty SQL, DDL (`CREATE`, `DROP`, `ALTER`, `TRUNCATE`, `GRANT`, `REVOKE`, `RENAME`,
/// `COMMENT`, `AUDIT`, `NOAUDIT`, `FLASHBACK`, `PURGE`), DML (`INSERT`, `UPDATE`, `DELETE`,
/// `MERGE`), PL/SQL (`BEGIN`, `DECLARE`, `CALL`), `EXPLAIN`, unbalanced parentheses, and any
/// unquoted `;` locally before any wire round-trip so Oracle's server-side parse-describe path
/// cannot execute DDL side effects.
pub(crate) fn validate_describable_query_sql(sql: &str) -> Result<(), OracleError> {
    if sql.contains('\0') {
        return Err(OracleError::Interface(
            "Oracle describe() SQL must not contain NUL bytes".to_owned(),
        ));
    }

    let bytes = sql.as_bytes();
    let mut i = 0usize;
    let mut depth = 0isize;
    let mut head_validated = false;

    while i < bytes.len() {
        let b = bytes[i];
        if b.is_ascii_whitespace() {
            i += 1;
            continue;
        }
        if b == b'-' && bytes.get(i + 1) == Some(&b'-') {
            i += 2;
            while i < bytes.len() && bytes[i] != b'\n' {
                i += 1;
            }
            continue;
        }
        if b == b'/' && bytes.get(i + 1) == Some(&b'*') {
            let Some(close_rel) = sql[i + 2..].find("*/") else {
                return Err(OracleError::Interface(
                    "Oracle describe() received an unterminated block comment".to_owned(),
                ));
            };
            i = i + 2 + close_rel + 2;
            continue;
        }
        if !head_validated {
            if b == b'(' {
                depth += 1;
                i += 1;
                continue;
            }
            if b.is_ascii_alphanumeric() || matches!(b, b'_' | b'$' | b'#') {
                let start = i;
                while i < bytes.len()
                    && (bytes[i].is_ascii_alphanumeric() || matches!(bytes[i], b'_' | b'$' | b'#'))
                {
                    i += 1;
                }
                let head = &sql[start..i];
                if head.eq_ignore_ascii_case("SELECT") || head.eq_ignore_ascii_case("WITH") {
                    head_validated = true;
                    continue;
                }
                return Err(OracleError::Interface(format!(
                    "Oracle describe() only supports SELECT or WITH queries; refusing `{head}` statement"
                )));
            }
            return Err(OracleError::Interface(
                "Oracle describe() only supports SELECT or WITH queries; refusing `<unknown>` statement"
                    .to_owned(),
            ));
        }

        if matches!(b, b'q' | b'Q')
            && bytes.get(i + 1) == Some(&b'\'')
            && is_word_boundary_before(bytes, i)
        {
            i = advance_q_quote(sql, i + 2)?;
            continue;
        }
        if matches!(b, b'n' | b'N')
            && matches!(bytes.get(i + 1), Some(b'q' | b'Q'))
            && bytes.get(i + 2) == Some(&b'\'')
            && is_word_boundary_before(bytes, i)
        {
            i = advance_q_quote(sql, i + 3)?;
            continue;
        }
        if b == b'\'' {
            i += 1;
            let mut closed = false;
            while i < bytes.len() {
                if bytes[i] == b'\'' {
                    if bytes.get(i + 1) == Some(&b'\'') {
                        i += 2;
                        continue;
                    }
                    i += 1;
                    closed = true;
                    break;
                }
                i += 1;
            }
            if !closed {
                return Err(OracleError::Interface(
                    "Oracle describe() received an unterminated single-quoted string literal"
                        .to_owned(),
                ));
            }
            continue;
        }
        if b == b'"' {
            i += 1;
            let mut closed = false;
            while i < bytes.len() {
                if bytes[i] == b'"' {
                    if bytes.get(i + 1) == Some(&b'"') {
                        i += 2;
                        continue;
                    }
                    i += 1;
                    closed = true;
                    break;
                }
                i += 1;
            }
            if !closed {
                return Err(OracleError::Interface(
                    "Oracle describe() received an unterminated double-quoted identifier"
                        .to_owned(),
                ));
            }
            continue;
        }
        match b {
            b';' => {
                return Err(OracleError::Interface(
                    "Oracle describe() refuses multi-statement or semicolon-terminated SQL"
                        .to_owned(),
                ));
            }
            b'(' => depth += 1,
            b')' => {
                depth -= 1;
                if depth < 0 {
                    return Err(OracleError::Interface(
                        "Oracle describe() received unbalanced parentheses in SQL query".to_owned(),
                    ));
                }
            }
            _ => {}
        }
        i += 1;
    }

    if !head_validated {
        return Err(OracleError::Interface(
            "Oracle describe() requires a non-empty SELECT or WITH query".to_owned(),
        ));
    }
    if depth != 0 {
        return Err(OracleError::Interface(
            "Oracle describe() received unbalanced parentheses in SQL query".to_owned(),
        ));
    }
    Ok(())
}

/// High-level Oracle statement kind used by the worker and native cursor.
#[cfg(any(feature = "pyo3", test))]
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub(crate) enum StatementKind {
    Query,
    DmlOrPlsql,
}

/// Cached per-SQL-text classification facts computed without Python scanning.
#[cfg(any(feature = "pyo3", test))]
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

#[cfg(any(feature = "pyo3", test))]
fn starts_with_ascii_ci(s: &str, prefix: &str) -> bool {
    s.get(..prefix.len())
        .is_some_and(|head| head.eq_ignore_ascii_case(prefix))
}

#[cfg(any(feature = "pyo3", test))]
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

#[cfg(any(feature = "pyo3", test))]
static STATEMENT_FACTS_CACHE: LazyLock<ShardedPlanCache<StatementFacts>> =
    LazyLock::new(|| ShardedPlanCache::new(DEFAULT_PLAN_CACHE_CAPACITY));

/// Return cached [`StatementFacts`] for `sql`, computing and caching on a miss (LRU capacity 512).
#[cfg(any(feature = "pyo3", test))]
pub(crate) fn statement_facts(sql: &str) -> StatementFacts {
    if let Some(hit) = STATEMENT_FACTS_CACHE.get(sql) {
        return hit;
    }
    let facts = compute_statement_facts(sql);
    STATEMENT_FACTS_CACHE.insert(sql, facts)
}

#[cfg(test)]
mod tests {
    use vertebra_db::plan_cache::{DEFAULT_PLAN_CACHE_CAPACITY, PlanLruCache};

    use super::{
        StatementFacts, StatementKind, compute_statement_facts, statement_facts,
        validate_describable_query_sql, validate_savepoint_identifier,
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

    #[test]
    fn validate_describable_query_sql_accepts_queries_and_rejects_ddl_dml_plsql() {
        for ok_sql in [
            "SELECT 1 FROM dual",
            "  select id, name from employees where id = :1",
            "WITH cte AS (SELECT 1 AS n FROM dual) SELECT * FROM cte",
            "/*+ FIRST_ROWS(10) */\n-- comment\nSELECT 1 FROM dual",
            "/*/ DROP TABLE t */ SELECT 1 FROM dual",
            "(SELECT 1 FROM dual)",
            "((/* inner */ SELECT 1 FROM dual))",
            "(SELECT '(' AS paren FROM dual)",
            "(SELECT q'[it's (open]' FROM dual)",
            "SELECT Q'{semi; (open}' AS txt, q'!bang;!' AS txt2 FROM dual",
            "SELECT ';' AS semi, \"semi;col\" FROM dual -- trailing ;\n",
        ] {
            assert!(
                validate_describable_query_sql(ok_sql).is_ok(),
                "expected describable query to pass: {ok_sql}"
            );
        }

        for rejected_sql in [
            "",
            "   -- only a comment",
            "/* only block comment */",
            "/* unterminated block comment SELECT 1 FROM dual",
            "/*/ SELECT 1 FROM dual */ DROP TABLE t",
            "EXPLAIN PLAN FOR SELECT 1 FROM dual",
            "SELECT 1 FROM dual; DROP TABLE t",
            "(SELECT 1 FROM dual); DROP TABLE t",
            "SELECT 1 FROM dual;",
            "SELECT 1 FROM dual)",
            "CREATE TABLE t (id NUMBER)",
            "DROP TABLE t",
            "ALTER SESSION SET TIME_ZONE = '+00:00'",
            "TRUNCATE TABLE t",
            "GRANT SELECT ON t TO app",
            "REVOKE SELECT ON t FROM app",
            "RENAME t TO t2",
            "COMMENT ON TABLE t IS 'note'",
            "AUDIT TABLE",
            "NOAUDIT TABLE",
            "FLASHBACK TABLE t TO BEFORE DROP",
            "PURGE RECYCLEBIN",
            "INSERT INTO t VALUES (1)",
            "UPDATE t SET a = 1",
            "DELETE FROM t",
            "MERGE INTO t USING dual ON (1=1) WHEN MATCHED THEN UPDATE SET a = 1",
            "BEGIN NULL; END;",
            "DECLARE v NUMBER; BEGIN NULL; END;",
            "CALL my_proc()",
            "/* hint */ -- c\n DROP TABLE t",
            "(DROP TABLE t)",
            "(SELECT 1 FROM dual",
            "SELECT_TABLE FROM dual",
            "WITH_CTE AS (SELECT 1 FROM dual)",
            "SELECT 1\0 FROM dual",
        ] {
            assert!(
                matches!(
                    validate_describable_query_sql(rejected_sql),
                    Err(OracleError::Interface(_))
                ),
                "expected Interface error for non-describable SQL: {rejected_sql:?}"
            );
        }
    }
}
