use vertebra_core::text::{classify_sql_statement, first_sql_keyword};

use crate::errors::DuckDBClientError;

/// Validate a SQL identifier (extension name, savepoint, or table component) against injection.
pub fn validate_sql_identifier(ident: &str, label: &str) -> Result<(), DuckDBClientError> {
    if ident.contains('\0') {
        return Err(DuckDBClientError::InvalidInput(format!(
            "DuckDB {label} must not contain NUL bytes"
        )));
    }
    let trimmed = ident.trim();
    if trimmed.is_empty() {
        return Err(DuckDBClientError::InvalidInput(format!(
            "DuckDB {label} must not be empty"
        )));
    }
    let mut chars = trimmed.chars();
    let Some(first) = chars.next() else {
        return Err(DuckDBClientError::InvalidInput(format!(
            "DuckDB {label} must not be empty"
        )));
    };
    if !(first.is_ascii_alphabetic() || first == '_')
        || !chars.all(|c| c.is_ascii_alphanumeric() || c == '_')
    {
        return Err(DuckDBClientError::InvalidInput(format!(
            "Invalid DuckDB {label}: {ident:?}"
        )));
    }
    Ok(())
}

/// Skip quoted tokens and comments without decoding individual UTF-8 bytes.
fn skip_quoted_or_comment(bytes: &[u8], start: usize) -> Option<usize> {
    let mut i = start;
    match bytes[i] {
        b'-' if bytes[i..].starts_with(b"--") => {
            i += 2;
            while i < bytes.len() && bytes[i] != b'\n' {
                i += 1;
            }
        }
        b'/' if bytes[i..].starts_with(b"/*") => {
            i += 2;
            let mut depth = 1;
            while i < bytes.len() && depth != 0 {
                if bytes[i..].starts_with(b"/*") {
                    depth += 1;
                    i += 2;
                } else if bytes[i..].starts_with(b"*/") {
                    depth -= 1;
                    i += 2;
                } else {
                    i += 1;
                }
            }
        }
        quote @ (b'\'' | b'"') => {
            let escapes = quote == b'\''
                && match &bytes[..start] {
                    [b'e' | b'E'] => true,
                    [.., prev, b'e' | b'E'] => {
                        prev.is_ascii()
                            && !prev.is_ascii_alphanumeric()
                            && !matches!(prev, b'_' | b'$')
                    }
                    _ => false,
                };
            i += 1;
            while i < bytes.len() {
                i += 1;
                if escapes && bytes[i - 1] == b'\\' {
                    i += usize::from(i < bytes.len());
                } else if bytes[i - 1] == quote {
                    if bytes.get(i) != Some(&quote) {
                        break;
                    }
                    i += 1;
                }
            }
        }
        b'$' => {
            i += 1;
            while i < bytes.len() && (bytes[i].is_ascii_alphanumeric() || bytes[i] == b'_') {
                i += 1;
            }
            if bytes.get(i) != Some(&b'$') {
                return None;
            }
            i += 1;
            let tag = &bytes[start..i];
            i = bytes[i..]
                .windows(tag.len())
                .position(|s| s == tag)
                .map_or(bytes.len(), |pos| i + pos + tag.len());
        }
        _ => return None,
    }
    Some(i)
}

#[must_use]
fn has_multiple_statements(sql: &str) -> bool {
    let bytes = sql.as_bytes();
    if !bytes.contains(&b';') {
        return false;
    }
    let mut i = 0;
    let mut terminated = false;
    while i < bytes.len() {
        if bytes[i].is_ascii_whitespace() {
            i += 1;
        } else if let Some(end) = skip_quoted_or_comment(bytes, i) {
            if terminated && !matches!(bytes[i], b'-' | b'/') {
                return true;
            }
            i = end;
        } else if terminated {
            return true;
        } else {
            terminated = bytes[i] == b';';
            i += 1;
        }
    }
    false
}

#[must_use]
pub(crate) fn invalidates_schema_cache(sql: &str) -> bool {
    has_multiple_statements(sql)
        || matches!(
            leading_sql_keyword(sql).as_str(),
            "ALTER"
                | "DROP"
                | "CREATE"
                | "SET"
                | "USE"
                | "ATTACH"
                | "DETACH"
                | "LOAD"
                | "INSTALL"
                | "PRAGMA"
                | "RESET"
                | "REPLACE"
                | "COPY"
                | "IMPORT"
                | "EXPORT"
                | "ROLLBACK"
                | "ABORT"
        )
}

#[must_use]
pub(crate) fn cacheable_single_statement(sql: &str) -> Option<&str> {
    let sql = sql.trim();
    (!sql.is_empty() && !invalidates_schema_cache(sql)).then_some(sql)
}

#[must_use]
fn is_temporary_secret_ddl(sql: &str, tokens: &[String]) -> bool {
    if has_multiple_statements(sql) {
        return false;
    }
    match tokens {
        [a, b, c, ..] if a == "CREATE" && (b == "TEMPORARY" || b == "TEMP") && c == "SECRET" => {
            true
        }
        [a, b, c, d, e, ..]
            if a == "CREATE"
                && b == "OR"
                && c == "REPLACE"
                && (d == "TEMPORARY" || d == "TEMP")
                && e == "SECRET" =>
        {
            true
        }
        [a, b, c, ..] if a == "DROP" && (b == "TEMPORARY" || b == "TEMP") && c == "SECRET" => true,
        _ => false,
    }
}

#[must_use]
pub(crate) fn is_mutating_sql(sql: &str) -> bool {
    match leading_sql_keyword(sql).as_str() {
        "CREATE" | "DROP" => {
            !is_temporary_secret_ddl(sql, &scan_sql_keywords_outside_literals(sql))
        }
        "WITH" => scan_sql_keywords_outside_literals(sql)
            .iter()
            .skip(1)
            .any(|tok| is_mutating_verb(tok)),
        first => is_mutating_verb(first),
    }
}

#[must_use]
fn is_mutating_verb(word: &str) -> bool {
    matches!(
        word,
        "INSERT"
            | "UPDATE"
            | "DELETE"
            | "CREATE"
            | "DROP"
            | "ALTER"
            | "TRUNCATE"
            | "MERGE"
            | "COPY"
            | "VACUUM"
            | "ATTACH"
            | "DETACH"
    )
}

pub(crate) fn leading_sql_keyword(sql: &str) -> String {
    first_sql_keyword(sql)
        .unwrap_or_default()
        .to_ascii_uppercase()
}

fn scan_sql_keywords_outside_literals(sql: &str) -> Vec<String> {
    let bytes = sql.as_bytes();
    let mut tokens = Vec::new();
    let mut i = 0;
    while i < bytes.len() {
        let b = bytes[i];
        if let Some(end) = skip_quoted_or_comment(bytes, i) {
            i = end;
            continue;
        }
        if b.is_ascii_alphabetic() || b == b'_' {
            let start = i;
            i += 1;
            while i < bytes.len() && (bytes[i].is_ascii_alphanumeric() || bytes[i] == b'_') {
                i += 1;
            }
            tokens.push(sql[start..i].to_ascii_uppercase());
            continue;
        }
        i += 1;
    }
    tokens
}

/// Rewrite `:name` bind placeholders into `$name` outside string literals, quoted identifiers,
/// comments, and `::` type casts so DuckDB's native `$name` parser handles both syntaxes.
#[must_use]
pub fn normalize_named_sql(sql: &str) -> String {
    let bytes = sql.as_bytes();
    let mut out = String::with_capacity(sql.len());
    let mut start = 0;
    let mut i = 0;
    while i < bytes.len() {
        if let Some(end) = skip_quoted_or_comment(bytes, i) {
            i = end;
            continue;
        }
        if bytes[i] == b':'
            && let Some(&next) = bytes.get(i + 1)
        {
            if matches!(next, b':' | b'=') {
                i += 2;
                continue;
            }
            if next.is_ascii_alphabetic() || next == b'_' {
                out.push_str(&sql[start..i]);
                out.push('$');
                start = i + 1;
            }
        }
        i += 1;
    }
    out.push_str(&sql[start..]);
    out
}

pub(crate) fn sql_returns_rows(sql: &str) -> bool {
    classify_sql_statement(sql).0
        || first_sql_keyword(sql).is_some_and(|first| first.eq_ignore_ascii_case("SUMMARIZE"))
}
