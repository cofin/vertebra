//! Shared SQL text helpers for database drivers.

/// Strip leading whitespace, `--` line comments, and `/* ... */` block comments from `sql`.
///
/// An unterminated `--` or `/*` comment consumes the remainder of the input and returns `""`.
pub fn strip_leading_sql_comments(mut sql: &str) -> &str {
    loop {
        sql = sql.trim_start();
        if sql.starts_with("--") {
            if let Some(nl) = sql.find('\n') {
                sql = &sql[nl + 1..];
            } else {
                return "";
            }
        } else if sql.starts_with("/*") {
            if let Some(end) = sql.find("*/") {
                sql = &sql[end + 2..];
            } else {
                return "";
            }
        } else {
            return sql;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::strip_leading_sql_comments;

    #[test]
    fn strips_leading_whitespace_without_trimming_tail() {
        assert_eq!(
            strip_leading_sql_comments("  \t\r\n  SELECT 1  "),
            "SELECT 1  "
        );
    }

    #[test]
    fn strips_line_comments() {
        assert_eq!(
            strip_leading_sql_comments("-- first\n  -- second\nSELECT 1"),
            "SELECT 1"
        );
        assert_eq!(strip_leading_sql_comments("-- only comment"), "");
    }

    #[test]
    fn strips_block_comments_and_mixed_headers() {
        assert_eq!(
            strip_leading_sql_comments("/* trace */ -- line\n/* more */\nEXPORT DATA"),
            "EXPORT DATA"
        );
    }

    #[test]
    fn unterminated_block_comment_returns_empty() {
        assert_eq!(strip_leading_sql_comments("/* unterminated"), "");
        assert_eq!(
            strip_leading_sql_comments("  /* unterminated\nSELECT 1"),
            ""
        );
    }
}
