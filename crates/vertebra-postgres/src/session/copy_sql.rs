use crate::errors::PostgresError;

/// Validate that `sql` contains zero NUL bytes and represents exactly one SQL statement
/// (permitting semicolons inside quotes/comments/dollar-quotes and optional trailing `;` + trivia).
pub(crate) fn validate_single_copy_sql(sql: &str) -> Result<(), PostgresError> {
    if sql.as_bytes().contains(&0) {
        return Err(PostgresError::Data(
            "SQL query string cannot contain embedded NUL byte".to_string(),
        ));
    }
    let bytes = sql.as_bytes();
    let len = bytes.len();
    let mut pos = 0usize;
    let mut saw_token = false;
    let mut saw_top_semicolon = false;

    while pos < len {
        let b = bytes[pos];
        if b.is_ascii_whitespace() {
            pos += 1;
            continue;
        }
        if b == b'-' && pos + 1 < len && bytes[pos + 1] == b'-' {
            pos += 2;
            while pos < len && bytes[pos] != b'\n' && bytes[pos] != b'\r' {
                pos += 1;
            }
            continue;
        }
        if b == b'/' && pos + 1 < len && bytes[pos + 1] == b'*' {
            pos += 2;
            let mut depth = 1usize;
            while pos < len && depth > 0 {
                if pos + 1 < len && bytes[pos] == b'/' && bytes[pos + 1] == b'*' {
                    depth += 1;
                    pos += 2;
                } else if pos + 1 < len && bytes[pos] == b'*' && bytes[pos + 1] == b'/' {
                    depth -= 1;
                    pos += 2;
                } else {
                    pos += 1;
                }
            }
            continue;
        }
        if saw_top_semicolon {
            return Err(PostgresError::Interface(
                "COPY statement cannot contain multiple SQL commands".to_string(),
            ));
        }
        if b == b';' {
            if !saw_token {
                return Err(PostgresError::Interface(
                    "COPY statement cannot start with an empty `;` command".to_string(),
                ));
            }
            saw_top_semicolon = true;
            pos += 1;
            continue;
        }
        saw_token = true;
        if b == b'\'' {
            let escaped_string = pos > 0
                && (bytes[pos - 1] == b'E' || bytes[pos - 1] == b'e')
                && (pos < 2 || {
                    let prev = bytes[pos - 2];
                    !(prev.is_ascii_alphanumeric() || prev == b'_' || prev == b'$' || prev >= 0x80)
                });
            pos += 1;
            while pos < len {
                if escaped_string && bytes[pos] == b'\\' {
                    pos = (pos + 2).min(len);
                    continue;
                }
                if bytes[pos] == b'\'' {
                    pos += 1;
                    if pos < len && bytes[pos] == b'\'' {
                        pos += 1;
                        continue;
                    }
                    break;
                }
                pos += 1;
            }
            continue;
        }
        if b == b'"' {
            pos += 1;
            while pos < len {
                if bytes[pos] == b'"' {
                    pos += 1;
                    if pos < len && bytes[pos] == b'"' {
                        pos += 1;
                        continue;
                    }
                    break;
                }
                pos += 1;
            }
            continue;
        }
        if b == b'$'
            && let Some(tag_end) = parse_dollar_quote_tag(bytes, pos)
        {
            let tag = &bytes[pos..tag_end];
            pos = tag_end;
            while pos + tag.len() <= len {
                if &bytes[pos..pos + tag.len()] == tag {
                    pos += tag.len();
                    break;
                }
                pos += 1;
            }
            if pos + tag.len() > len && !bytes[..len].ends_with(tag) {
                pos = len;
            }
            continue;
        }
        pos += 1;
    }

    if !saw_token {
        return Err(PostgresError::Interface(
            "COPY SQL statement cannot be empty".to_string(),
        ));
    }
    Ok(())
}

fn parse_dollar_quote_tag(bytes: &[u8], start: usize) -> Option<usize> {
    debug_assert_eq!(bytes[start], b'$');
    let mut idx = start + 1;
    if idx < bytes.len() && bytes[idx] == b'$' {
        return Some(idx + 1);
    }
    let first = *bytes.get(idx)?;
    if !(first.is_ascii_alphabetic() || first == b'_' || first >= 0x80) {
        return None;
    }
    idx += 1;
    while idx < bytes.len() {
        let c = bytes[idx];
        if c == b'$' {
            return Some(idx + 1);
        }
        if !(c.is_ascii_alphanumeric() || c == b'_' || c >= 0x80) {
            return None;
        }
        idx += 1;
    }
    None
}
