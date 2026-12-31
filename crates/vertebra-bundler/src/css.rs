//! CSS minification for vertebra-bundler

use pyo3::prelude::*;

fn ends_with_css_math_fn(out: &str) -> bool {
    const MATH_FNS: &[&str] = &["calc", "min", "max", "clamp"];
    let bytes = out.as_bytes();
    for &name in MATH_FNS {
        if bytes.len() >= name.len() {
            let start = bytes.len() - name.len();
            if bytes[start..].eq_ignore_ascii_case(name.as_bytes()) {
                let preceded_by_ident = start > 0
                    && (bytes[start - 1].is_ascii_alphanumeric()
                        || matches!(bytes[start - 1], b'_' | b'-'));
                if !preceded_by_ident {
                    return true;
                }
            }
        }
    }
    false
}

/// Minify CSS source by stripping comments and collapsing redundant whitespace outside strings.
#[must_use]
pub fn minify_css(css_source: &str) -> String {
    let mut out = String::with_capacity(css_source.len());
    let mut chars = css_source.chars().peekable();
    let mut in_space = false;
    let mut last_char: Option<char> = None;
    let mut paren_depth: usize = 0;
    let mut math_fn_start_depth: Option<usize> = None;

    while let Some(ch) = chars.next() {
        if ch == '/' && chars.peek() == Some(&'*') {
            chars.next();
            while let Some(c) = chars.next() {
                if c == '*' && chars.peek() == Some(&'/') {
                    chars.next();
                    break;
                }
            }
            continue;
        }

        if ch.is_ascii_whitespace() {
            in_space = true;
            continue;
        }

        let in_math_fn = math_fn_start_depth.is_some();

        if in_space {
            let prev = last_char.unwrap_or(' ');
            let prev_strips = matches!(prev, '{' | '}' | ':' | ';' | ',' | '>' | '~' | ' ')
                || (!in_math_fn && prev == '+');
            let next_strips =
                matches!(ch, '{' | '}' | ':' | ';' | ',' | '>' | '~') || (!in_math_fn && ch == '+');
            if !prev_strips && !next_strips {
                out.push(' ');
            }
            in_space = false;
        }

        if ch == '"' || ch == '\'' {
            let quote = ch;
            out.push(quote);
            while let Some(sc) = chars.next() {
                out.push(sc);
                if sc == '\\' {
                    if let Some(escaped) = chars.next() {
                        out.push(escaped);
                    }
                } else if sc == quote {
                    break;
                }
            }
            last_char = Some(quote);
            continue;
        }

        if ch == '(' {
            if math_fn_start_depth.is_none() && ends_with_css_math_fn(&out) {
                math_fn_start_depth = Some(paren_depth);
            }
            paren_depth += 1;
        } else if ch == ')' {
            paren_depth = paren_depth.saturating_sub(1);
            if math_fn_start_depth == Some(paren_depth) {
                math_fn_start_depth = None;
            }
        }

        out.push(ch);
        last_char = Some(ch);
    }

    let trimmed_end = out.trim_end().len();
    out.truncate(trimmed_end);
    let leading = out.len() - out.trim_start().len();
    if leading > 0 {
        out.drain(..leading);
    }
    out
}

/// Python binding for CSS minification that releases the GIL during processing.
#[pyfunction(name = "minify_css")]
pub(crate) fn py_minify_css(py: Python<'_>, css_source: &str) -> String {
    py.detach(|| minify_css(css_source))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_minify_css_strips_comments_and_whitespace() {
        let css = r#"
            /* header styling */
            .header {
                color: red;
                margin: 0px 10px;
            }
        "#;
        let min = minify_css(css);
        assert_eq!(min, ".header{color:red;margin:0px 10px;}");
    }

    #[test]
    fn test_minify_css_preserves_utf8_and_strings() {
        let css = r#"
            /* comment */
            .café::before {
                content: "✓ café /* keep */  spaced";
                font-family: 'Noto Sans', sans-serif;
            }
        "#;
        let min = minify_css(css);
        assert_eq!(
            min,
            r#".café::before{content:"✓ café /* keep */  spaced";font-family:'Noto Sans',sans-serif;}"#
        );
    }

    #[test]
    fn test_minify_css_preserves_math_function_operator_spaces() {
        let css = r#"
            .a + .b {
                width: calc(100% - 16px);
                padding: calc(1rem + 2px);
                font-size: clamp(1rem, 2vw + 1rem, 3rem);
                height: min(100vh - 2rem, max(10rem + 1px, 50%));
            }
        "#;
        let min = minify_css(css);
        assert_eq!(
            min,
            ".a+.b{width:calc(100% - 16px);padding:calc(1rem + 2px);font-size:clamp(1rem,2vw + 1rem,3rem);height:min(100vh - 2rem,max(10rem + 1px,50%));}"
        );
    }
}
