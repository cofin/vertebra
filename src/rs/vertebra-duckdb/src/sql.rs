use vertebra_core::text::classify_sql_statement;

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

#[must_use]
pub(crate) fn is_read_only_sql(sql: &str) -> bool {
    if is_mutating_sql(sql) {
        return false;
    }
    let first_word = leading_sql_keyword(sql);
    matches!(
        first_word.as_str(),
        "SELECT" | "WITH" | "SHOW" | "DESCRIBE" | "DESC" | "EXPLAIN" | "SUMMARIZE" | "VALUES"
    )
}

#[must_use]
fn has_multiple_statements(sql: &str) -> bool {
    let bytes = sql.as_bytes();
    let mut i = 0;
    let mut saw_semicolon = false;
    while i < bytes.len() {
        let b = bytes[i];
        if b.is_ascii_whitespace() {
            i += 1;
            continue;
        }
        if b == b'-' && i + 1 < bytes.len() && bytes[i + 1] == b'-' {
            i += 2;
            while i < bytes.len() && bytes[i] != b'\n' {
                i += 1;
            }
            continue;
        }
        if b == b'/' && i + 1 < bytes.len() && bytes[i + 1] == b'*' {
            i += 2;
            while i + 1 < bytes.len() && !(bytes[i] == b'*' && bytes[i + 1] == b'/') {
                i += 1;
            }
            i = (i + 2).min(bytes.len());
            continue;
        }
        if saw_semicolon {
            return true;
        }
        if b == b'\'' {
            i += 1;
            while i < bytes.len() {
                if bytes[i] == b'\'' {
                    i += 1;
                    if i < bytes.len() && bytes[i] == b'\'' {
                        i += 1;
                    } else {
                        break;
                    }
                } else {
                    i += 1;
                }
            }
            continue;
        }
        if b == b'"' {
            i += 1;
            while i < bytes.len() {
                if bytes[i] == b'"' {
                    i += 1;
                    if i < bytes.len() && bytes[i] == b'"' {
                        i += 1;
                    } else {
                        break;
                    }
                } else {
                    i += 1;
                }
            }
            continue;
        }
        if b == b';' {
            saw_semicolon = true;
            i += 1;
            continue;
        }
        i += 1;
    }
    false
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
    let tokens = scan_sql_keywords_outside_literals(sql);
    let Some(first) = tokens.first().map(String::as_str) else {
        return false;
    };
    if is_temporary_secret_ddl(sql, &tokens) {
        return false;
    }
    if is_mutating_verb(first) {
        return true;
    }
    if first == "WITH" {
        return tokens.iter().skip(1).any(|tok| is_mutating_verb(tok));
    }
    false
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
    scan_sql_keywords_outside_literals(sql)
        .into_iter()
        .next()
        .unwrap_or_default()
}

fn scan_sql_keywords_outside_literals(sql: &str) -> Vec<String> {
    let bytes = sql.as_bytes();
    let mut tokens = Vec::new();
    let mut i = 0;
    while i < bytes.len() {
        let b = bytes[i];
        if b.is_ascii_whitespace() {
            i += 1;
            continue;
        }
        if b == b'-' && i + 1 < bytes.len() && bytes[i + 1] == b'-' {
            i += 2;
            while i < bytes.len() && bytes[i] != b'\n' {
                i += 1;
            }
            continue;
        }
        if b == b'/' && i + 1 < bytes.len() && bytes[i + 1] == b'*' {
            i += 2;
            while i + 1 < bytes.len() && !(bytes[i] == b'*' && bytes[i + 1] == b'/') {
                i += 1;
            }
            i = (i + 2).min(bytes.len());
            continue;
        }
        if b == b'\'' {
            i += 1;
            while i < bytes.len() {
                if bytes[i] == b'\'' {
                    i += 1;
                    if i < bytes.len() && bytes[i] == b'\'' {
                        i += 1;
                    } else {
                        break;
                    }
                } else {
                    i += 1;
                }
            }
            continue;
        }
        if b == b'"' {
            i += 1;
            while i < bytes.len() {
                if bytes[i] == b'"' {
                    i += 1;
                    if i < bytes.len() && bytes[i] == b'"' {
                        i += 1;
                    } else {
                        break;
                    }
                } else {
                    i += 1;
                }
            }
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
    let mut i = 0;
    while i < bytes.len() {
        let b = bytes[i];
        if b == b'\'' {
            out.push('\'');
            i += 1;
            while i < bytes.len() {
                let c = bytes[i];
                out.push(c as char);
                i += 1;
                if c == b'\'' {
                    if i < bytes.len() && bytes[i] == b'\'' {
                        out.push('\'');
                        i += 1;
                    } else {
                        break;
                    }
                }
            }
            continue;
        }
        if b == b'"' {
            out.push('"');
            i += 1;
            while i < bytes.len() {
                let c = bytes[i];
                out.push(c as char);
                i += 1;
                if c == b'"' {
                    if i < bytes.len() && bytes[i] == b'"' {
                        out.push('"');
                        i += 1;
                    } else {
                        break;
                    }
                }
            }
            continue;
        }
        if b == b'-' && i + 1 < bytes.len() && bytes[i + 1] == b'-' {
            while i < bytes.len() && bytes[i] != b'\n' {
                out.push(bytes[i] as char);
                i += 1;
            }
            continue;
        }
        if b == b'/' && i + 1 < bytes.len() && bytes[i + 1] == b'*' {
            out.push('/');
            out.push('*');
            i += 2;
            while i + 1 < bytes.len() && !(bytes[i] == b'*' && bytes[i + 1] == b'/') {
                out.push(bytes[i] as char);
                i += 1;
            }
            if i + 1 < bytes.len() {
                out.push('*');
                out.push('/');
                i += 2;
            }
            continue;
        }
        if b == b':' {
            if i + 1 < bytes.len() && (bytes[i + 1] == b':' || bytes[i + 1] == b'=') {
                out.push(':');
                out.push(bytes[i + 1] as char);
                i += 2;
                continue;
            }
            if i + 1 < bytes.len() && (bytes[i + 1].is_ascii_alphabetic() || bytes[i + 1] == b'_') {
                out.push('$');
                i += 1;
                while i < bytes.len() && (bytes[i].is_ascii_alphanumeric() || bytes[i] == b'_') {
                    out.push(bytes[i] as char);
                    i += 1;
                }
                continue;
            }
        }
        let ch = sql[i..].chars().next().unwrap_or('\0');
        out.push(ch);
        i += ch.len_utf8();
    }
    out
}

pub(crate) fn sql_returns_rows(sql: &str) -> bool {
    classify_sql_statement(sql).0
        || (!is_mutating_sql(sql) && leading_sql_keyword(sql) == "SUMMARIZE")
}
