//! Sybase SQL placeholder rewriter (`?`, `:name`, `@name` -> `?`) and [`SybaseParam`].

use chrono::{NaiveDate, NaiveDateTime, NaiveTime};

use crate::codecs::SybaseDecimal;
use crate::errors::SybaseError;

/// Owned parameter value bound to a Sybase `TDS_DYNAMIC` or `TDS_LANGUAGE` parameter block.
#[derive(Clone, Debug, PartialEq)]
pub enum SybaseParam {
    Null,
    Bool(bool),
    Int64(i64),
    Float64(f64),
    Decimal(SybaseDecimal),
    String(String),
    Bytes(Vec<u8>),
    Date(NaiveDate),
    Time(NaiveTime),
    DateTime(NaiveDateTime),
}

/// Result of rewriting SQL placeholders for Sybase `TDS_DYNAMIC`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RewrittenSql {
    pub sql: String,
    pub param_count: usize,
    pub named_order: Vec<String>,
    pub has_positional: bool,
}

fn is_ident_start(b: u8) -> bool {
    b.is_ascii_alphabetic() || b == b'_'
}

fn is_ident_continue(b: u8) -> bool {
    b.is_ascii_alphanumeric() || b == b'_'
}

/// Rewrite `?`, `:name`, and single `@name` placeholders to positional `?` markers in a single
/// pass while preserving string literals, quoted/bracketed identifiers, comments, and `@@` globals.
pub fn rewrite_sybase_sql(sql: &str) -> RewrittenSql {
    let bytes = sql.as_bytes();
    let len = bytes.len();
    let mut out = String::with_capacity(len);
    let mut param_count = 0usize;
    let mut named_order = Vec::new();
    let mut has_positional = false;
    let mut i = 0usize;

    while i < len {
        let b = bytes[i];

        if b == b'\'' {
            out.push('\'');
            i += 1;
            while i < len {
                let c = sql[i..].chars().next().expect("valid utf-8 boundary");
                out.push(c);
                i += c.len_utf8();
                if c == '\'' {
                    if i < len && bytes[i] == b'\'' {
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
            while i < len {
                let c = sql[i..].chars().next().expect("valid utf-8 boundary");
                out.push(c);
                i += c.len_utf8();
                if c == '"' {
                    if i < len && bytes[i] == b'"' {
                        out.push('"');
                        i += 1;
                    } else {
                        break;
                    }
                }
            }
            continue;
        }

        if b == b'[' {
            out.push('[');
            i += 1;
            while i < len {
                let c = sql[i..].chars().next().expect("valid utf-8 boundary");
                out.push(c);
                i += c.len_utf8();
                if c == ']' {
                    if i < len && bytes[i] == b']' {
                        out.push(']');
                        i += 1;
                    } else {
                        break;
                    }
                }
            }
            continue;
        }

        if b == b'-' && i + 1 < len && bytes[i + 1] == b'-' {
            out.push_str("--");
            i += 2;
            while i < len {
                let c = sql[i..].chars().next().expect("valid utf-8 boundary");
                out.push(c);
                i += c.len_utf8();
                if c == '\n' {
                    break;
                }
            }
            continue;
        }

        if b == b'/' && i + 1 < len && bytes[i + 1] == b'*' {
            out.push_str("/*");
            i += 2;
            while i < len {
                if bytes[i] == b'*' && i + 1 < len && bytes[i + 1] == b'/' {
                    out.push_str("*/");
                    i += 2;
                    break;
                }
                let c = sql[i..].chars().next().expect("valid utf-8 boundary");
                out.push(c);
                i += c.len_utf8();
            }
            continue;
        }

        if b == b'?' {
            out.push('?');
            param_count += 1;
            has_positional = true;
            i += 1;
            continue;
        }

        if b == b'@' && i + 1 < len && bytes[i + 1] == b'@' {
            out.push_str("@@");
            i += 2;
            while i < len && is_ident_continue(bytes[i]) {
                out.push(bytes[i] as char);
                i += 1;
            }
            continue;
        }

        if b == b':' && i + 1 < len && bytes[i + 1] == b':' {
            out.push_str("::");
            i += 2;
            continue;
        }

        if (b == b':' || b == b'@') && i + 1 < len && is_ident_start(bytes[i + 1]) {
            let start = i + 1;
            let mut end = start + 1;
            while end < len && is_ident_continue(bytes[end]) {
                end += 1;
            }
            named_order.push(sql[start..end].to_string());
            out.push('?');
            param_count += 1;
            i = end;
            continue;
        }

        let c = sql[i..].chars().next().expect("valid utf-8 boundary");
        out.push(c);
        i += c.len_utf8();
    }

    RewrittenSql {
        sql: out,
        param_count,
        named_order,
        has_positional,
    }
}

/// Rewrite SQL placeholders to positional `?` markers and return `(rewritten_sql, param_count)`.
pub fn rewrite_sybase_placeholders(sql: &str) -> (String, usize) {
    let rewritten = rewrite_sybase_sql(sql);
    (rewritten.sql, rewritten.param_count)
}

/// Reject SQL statements that mix positional (`?`) and named (`:name` / `@name`) placeholders.
pub fn ensure_single_style(rewritten: &RewrittenSql) -> Result<(), SybaseError> {
    if rewritten.has_positional && !rewritten.named_order.is_empty() {
        return Err(SybaseError::programming(
            "cannot mix positional `?` and named `:name`/`@name` SQL placeholders in the same statement",
        ));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::errors::SybaseErrorKind;

    #[test]
    fn positional_placeholders_pass_through_and_count() {
        assert_eq!(
            rewrite_sybase_placeholders("SELECT ? + ?"),
            ("SELECT ? + ?".to_string(), 2)
        );
    }

    #[test]
    fn named_colon_and_at_placeholders_rewrite_in_order() {
        let rewritten = rewrite_sybase_sql("WHERE id = :id AND n = @name");
        assert_eq!(rewritten.sql, "WHERE id = ? AND n = ?");
        assert_eq!(rewritten.param_count, 2);
        assert_eq!(rewritten.named_order, vec!["id", "name"]);
        assert!(!rewritten.has_positional);
        ensure_single_style(&rewritten).unwrap();
    }

    #[test]
    fn sybase_double_at_globals_are_preserved() {
        let (sql, count) = rewrite_sybase_placeholders("SELECT @@version, @@spid, :x");
        assert_eq!(sql, "SELECT @@version, @@spid, ?");
        assert_eq!(count, 1);
    }

    #[test]
    fn literals_quoted_identifiers_and_comments_are_skipped() {
        let input = "SELECT '?', ''':x''', \"@id\", [:col], :a -- :b\n/* ? @c */";
        let rewritten = rewrite_sybase_sql(input);
        assert_eq!(
            rewritten.sql,
            "SELECT '?', ''':x''', \"@id\", [:col], ? -- :b\n/* ? @c */"
        );
        assert_eq!(rewritten.param_count, 1);
        assert_eq!(rewritten.named_order, vec!["a"]);
    }

    #[test]
    fn mixed_placeholder_styles_return_programming_error() {
        let rewritten = rewrite_sybase_sql("SELECT ?, :a");
        let err = ensure_single_style(&rewritten).unwrap_err();
        assert_eq!(err.kind, SybaseErrorKind::Programming);
    }
}
