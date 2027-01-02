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

/// Return `true` when `sql` begins (after leading comments/parentheses) with a row-producing
/// keyword (`SELECT`, `WITH`, `TABLE`, `VALUES`, `SHOW`, `DESCRIBE`, `DESC`, `EXPLAIN`, `FROM`).
#[must_use]
pub fn sql_returns_rows(sql: &str) -> bool {
    let trimmed = strip_leading_sql_comments(sql).trim_start();
    let unparen = trimmed.trim_start_matches('(').trim_start();
    let keyword_len = unparen
        .bytes()
        .take_while(|b| b.is_ascii_alphabetic() || *b == b'_')
        .count();
    let keyword = &unparen[..keyword_len];
    keyword.eq_ignore_ascii_case("SELECT")
        || keyword.eq_ignore_ascii_case("WITH")
        || keyword.eq_ignore_ascii_case("TABLE")
        || keyword.eq_ignore_ascii_case("VALUES")
        || keyword.eq_ignore_ascii_case("SHOW")
        || keyword.eq_ignore_ascii_case("DESCRIBE")
        || keyword.eq_ignore_ascii_case("DESC")
        || keyword.eq_ignore_ascii_case("EXPLAIN")
        || keyword.eq_ignore_ascii_case("FROM")
}

/// Format a signed 128-bit decimal with `scale` fractional digits into `buf`, clearing `buf` first.
///
/// When `trim_trailing_zeros` is `true`, trailing fractional zeros (and the decimal point when all
/// fractional digits are zero) are omitted. Negative `scale` appends `|scale|` trailing zeros.
pub fn format_decimal128_into(val: i128, scale: i8, trim_trailing_zeros: bool, buf: &mut String) {
    buf.clear();
    let mut num_buf = itoa::Buffer::new();
    if scale <= 0 {
        buf.push_str(num_buf.format(val));
        if scale < 0 {
            for _ in 0..scale.unsigned_abs() {
                buf.push('0');
            }
        }
        return;
    }
    let scale_u = usize::from(scale as u8);
    if val < 0 {
        buf.push('-');
    }
    let digits = num_buf.format(val.unsigned_abs());
    if digits.len() <= scale_u {
        buf.push('0');
        let frac_start = buf.len();
        buf.push('.');
        for _ in 0..(scale_u - digits.len()) {
            buf.push('0');
        }
        buf.push_str(digits);
        if trim_trailing_zeros {
            while buf.ends_with('0') {
                buf.pop();
            }
            if buf.len() == frac_start + 1 {
                buf.pop();
            }
        }
    } else {
        let split = digits.len() - scale_u;
        buf.push_str(&digits[..split]);
        let frac = if trim_trailing_zeros {
            digits[split..].trim_end_matches('0')
        } else {
            &digits[split..]
        };
        if !frac.is_empty() {
            buf.push('.');
            buf.push_str(frac);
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

    #[test]
    fn format_decimal128_formats_scales_and_trim() {
        let mut buf = String::new();
        for (val, scale, trim, expected) in [
            (0_i128, 2_i8, true, "0"),
            (0, 2, false, "0.00"),
            (-5, 2, true, "-0.05"),
            (-50, 2, true, "-0.5"),
            (-50, 2, false, "-0.50"),
            (100, 2, true, "1"),
            (100, 2, false, "1.00"),
            (12, -2, false, "1200"),
            (0, -2, false, "000"),
            (12345, 0, true, "12345"),
        ] {
            super::format_decimal128_into(val, scale, trim, &mut buf);
            assert_eq!(buf, expected, "val={val} scale={scale} trim={trim}");
        }
    }
}
