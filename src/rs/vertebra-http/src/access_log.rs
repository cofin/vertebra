//! Zero-GIL compiled HTTP access logger (`access_log.rs`).

use std::collections::HashSet;
use std::fmt::Write as _;
use std::time::Duration;

use http::{HeaderMap, HeaderName, header};
use serde::{Deserialize, Serialize};
use vertebra_core::logger::{AsyncLogCore, OverflowPolicy};
use vertebra_core::telemetry::W3cTraceContext;

const ACCESS_LOG_CAPACITY: usize = 4096;
const ACCESS_LOG_FLUSH_INTERVAL: Duration = Duration::from_millis(10);

/// Precompiled path matcher supporting exact matches, trailing-`*` wildcards, and trailing-`/` prefixes.
#[derive(Debug, Clone, Default)]
pub struct CompiledPathMatcher {
    match_all: bool,
    exact: Vec<String>,
    prefixes: Vec<String>,
}

impl CompiledPathMatcher {
    /// Compile a list of exclude-path patterns once at startup.
    pub fn compile(patterns: &[String]) -> Self {
        let mut match_all = false;
        let mut exact = Vec::new();
        let mut prefixes = Vec::new();
        for raw in patterns {
            let trimmed = raw.trim();
            if trimmed.is_empty() {
                continue;
            }
            if trimmed == "*" {
                match_all = true;
            } else if let Some(prefix) = trimmed.strip_suffix('*') {
                if prefix.is_empty() {
                    match_all = true;
                } else {
                    prefixes.push(prefix.to_owned());
                }
            } else if trimmed.ends_with('/') && trimmed.len() > 1 {
                prefixes.push(trimmed.to_owned());
            } else {
                exact.push(trimmed.to_owned());
            }
        }
        Self {
            match_all,
            exact,
            prefixes,
        }
    }

    /// Return `true` when no patterns are configured.
    #[inline]
    pub fn is_empty(&self) -> bool {
        !self.match_all && self.exact.is_empty() && self.prefixes.is_empty()
    }

    /// Return `true` when `path` matches any compiled pattern without heap allocation.
    #[inline]
    pub fn matches(&self, path: &str) -> bool {
        if self.match_all {
            return true;
        }
        if self.exact.iter().any(|p| p == path) {
            return true;
        }
        self.prefixes.iter().any(|prefix| path.starts_with(prefix))
    }
}

fn default_true() -> bool {
    true
}

fn default_redacted_value() -> String {
    "***".to_string()
}

fn default_obfuscate_headers() -> Vec<String> {
    vec![
        "authorization".to_string(),
        "cookie".to_string(),
        "set-cookie".to_string(),
        "x-api-key".to_string(),
        "proxy-authorization".to_string(),
    ]
}

fn default_obfuscate_cookies() -> Vec<String> {
    vec![
        "session".to_string(),
        "__host-session".to_string(),
        "csrf_token".to_string(),
        "vtb_csrf".to_string(),
        "__host-vtb-session-binding".to_string(),
        "inertia_flash".to_string(),
    ]
}

fn default_request_fields() -> Vec<String> {
    vec![
        "method".to_string(),
        "path".to_string(),
        "query".to_string(),
        "client_ip".to_string(),
        "scheme".to_string(),
        "host".to_string(),
        "request_id".to_string(),
        "trace_id".to_string(),
        "span_id".to_string(),
    ]
}

fn default_response_fields() -> Vec<String> {
    vec![
        "status".to_string(),
        "body_size".to_string(),
        "duration_ms".to_string(),
    ]
}

/// Structured HTTP request/response logging configuration offloaded to Rust.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct RequestLoggingOffloadConfig {
    #[serde(default = "default_true")]
    pub enabled: bool,
    #[serde(default = "default_request_fields")]
    pub request_fields: Vec<String>,
    #[serde(default = "default_response_fields")]
    pub response_fields: Vec<String>,
    #[serde(default = "default_obfuscate_headers")]
    pub obfuscate_headers: Vec<String>,
    #[serde(default = "default_obfuscate_cookies")]
    pub obfuscate_cookies: Vec<String>,
    #[serde(default = "default_redacted_value")]
    pub redacted_value: String,
    pub exclude_paths: Vec<String>,
    pub format: Option<String>,
}

impl Default for RequestLoggingOffloadConfig {
    fn default() -> Self {
        Self {
            enabled: true,
            request_fields: default_request_fields(),
            response_fields: default_response_fields(),
            obfuscate_headers: default_obfuscate_headers(),
            obfuscate_cookies: default_obfuscate_cookies(),
            redacted_value: default_redacted_value(),
            exclude_paths: Vec::new(),
            format: None,
        }
    }
}

const REQ_METHOD: u32 = 1 << 0;
const REQ_PATH: u32 = 1 << 1;
const REQ_QUERY: u32 = 1 << 2;
const REQ_HEADERS: u32 = 1 << 3;
const REQ_COOKIES: u32 = 1 << 4;
const REQ_CLIENT_IP: u32 = 1 << 5;
const REQ_SCHEME: u32 = 1 << 6;
const REQ_HOST: u32 = 1 << 7;
const REQ_REQUEST_ID: u32 = 1 << 8;
const REQ_TRACE_ID: u32 = 1 << 9;
const REQ_SPAN_ID: u32 = 1 << 10;
const REQ_PROTOCOL: u32 = 1 << 11;
const REQ_REFERER: u32 = 1 << 12;
const REQ_USER_AGENT: u32 = 1 << 13;

const RESP_STATUS: u32 = 1 << 0;
const RESP_HEADERS: u32 = 1 << 1;
const RESP_COOKIES: u32 = 1 << 2;
const RESP_BODY_SIZE: u32 = 1 << 3;
const RESP_DURATION_MS: u32 = 1 << 4;
const RESP_DURATION_US: u32 = 1 << 5;

/// Startup-compiled structured request logging policy with bitflag field masks and lowercased redaction sets.
#[derive(Debug, Clone)]
pub struct CompiledRequestLogging {
    req_flags: u32,
    resp_flags: u32,
    obfuscate_headers: HashSet<String>,
    obfuscate_cookies: HashSet<String>,
    redacted_value: String,
    exclude_paths: CompiledPathMatcher,
}

/// Borrowed request and response metadata formatted by [`CompiledRequestLogging`].
#[derive(Debug, Clone)]
pub struct StructuredLogContext<'a> {
    pub method: &'a str,
    pub path: &'a str,
    pub query: Option<&'a str>,
    pub protocol: &'a str,
    pub scheme: &'a str,
    pub host: &'a str,
    pub client_ip: &'a str,
    pub referer: &'a str,
    pub user_agent: &'a str,
    pub request_id: Option<&'a str>,
    pub trace_context: Option<W3cTraceContext>,
    pub request_headers: Option<&'a HeaderMap>,
    pub status: u16,
    pub response_bytes: usize,
    pub duration_micros: u64,
    pub response_headers: Option<&'a HeaderMap>,
}

impl CompiledRequestLogging {
    /// Compile a [`RequestLoggingOffloadConfig`] once at startup.
    pub fn compile(cfg: &RequestLoggingOffloadConfig) -> Self {
        let mut req_flags = 0u32;
        let mut resp_flags = 0u32;

        for field in &cfg.request_fields {
            match field.trim().to_ascii_lowercase().as_str() {
                "method" => req_flags |= REQ_METHOD,
                "path" => req_flags |= REQ_PATH,
                "query" => req_flags |= REQ_QUERY,
                "headers" | "request_headers" => req_flags |= REQ_HEADERS,
                "cookies" | "request_cookies" => req_flags |= REQ_COOKIES,
                "client_ip" | "remote_addr" | "client" => req_flags |= REQ_CLIENT_IP,
                "scheme" => req_flags |= REQ_SCHEME,
                "host" => req_flags |= REQ_HOST,
                "request_id" => req_flags |= REQ_REQUEST_ID,
                "trace_id" => req_flags |= REQ_TRACE_ID,
                "span_id" => req_flags |= REQ_SPAN_ID,
                "protocol" | "http_version" => req_flags |= REQ_PROTOCOL,
                "referer" => req_flags |= REQ_REFERER,
                "user_agent" => req_flags |= REQ_USER_AGENT,
                "response_headers" => resp_flags |= RESP_HEADERS,
                "response_cookies" => resp_flags |= RESP_COOKIES,
                _ => {}
            }
        }

        for field in &cfg.response_fields {
            match field.trim().to_ascii_lowercase().as_str() {
                "status" | "status_code" => resp_flags |= RESP_STATUS,
                "headers" | "response_headers" => resp_flags |= RESP_HEADERS,
                "cookies" | "response_cookies" => resp_flags |= RESP_COOKIES,
                "body_size" | "bytes" | "content_length" => resp_flags |= RESP_BODY_SIZE,
                "duration_ms" | "duration" => resp_flags |= RESP_DURATION_MS,
                "duration_us" => resp_flags |= RESP_DURATION_US,
                _ => {}
            }
        }

        let obfuscate_headers = cfg
            .obfuscate_headers
            .iter()
            .map(|h| h.trim().to_ascii_lowercase())
            .filter(|h| !h.is_empty())
            .collect();
        let obfuscate_cookies = cfg
            .obfuscate_cookies
            .iter()
            .map(|c| c.trim().to_ascii_lowercase())
            .filter(|c| !c.is_empty())
            .collect();
        let exclude_paths = CompiledPathMatcher::compile(&cfg.exclude_paths);

        Self {
            req_flags,
            resp_flags,
            obfuscate_headers,
            obfuscate_cookies,
            redacted_value: cfg.redacted_value.clone(),
            exclude_paths,
        }
    }

    /// Return `true` when `path` matches a precompiled exclude pattern.
    #[inline]
    pub fn is_path_excluded(&self, path: &str) -> bool {
        self.exclude_paths.matches(path)
    }

    /// Return `true` when request headers must be retained for structured logging.
    #[inline]
    pub fn needs_request_headers(&self) -> bool {
        (self.req_flags & (REQ_HEADERS | REQ_COOKIES)) != 0
    }

    /// Return `true` when `x-request-id` should be extracted.
    #[inline]
    pub fn needs_request_id(&self) -> bool {
        (self.req_flags & REQ_REQUEST_ID) != 0
    }

    /// Return `true` when W3C `traceparent` should be parsed for `trace_id` or `span_id`.
    #[inline]
    pub fn needs_trace_context(&self) -> bool {
        (self.req_flags & (REQ_TRACE_ID | REQ_SPAN_ID)) != 0
    }

    /// Return `true` when `referer` or `user_agent` is included.
    #[inline]
    pub fn needs_referer_or_ua(&self) -> bool {
        (self.req_flags & (REQ_REFERER | REQ_USER_AGENT)) != 0
    }

    #[inline]
    fn is_header_obfuscated(&self, lower_name: &str) -> bool {
        self.obfuscate_headers.contains(lower_name)
    }

    #[inline]
    fn is_cookie_obfuscated(&self, name: &str) -> bool {
        if self.obfuscate_cookies.is_empty() {
            return false;
        }
        if !name.bytes().any(|b| b.is_ascii_uppercase()) {
            return self.obfuscate_cookies.contains(name);
        }
        self.obfuscate_cookies.contains(&name.to_ascii_lowercase())
    }

    /// Format a structured single-line JSON log record with configured fields and redactions.
    pub fn format_json(&self, ctx: &StructuredLogContext<'_>) -> String {
        let mut out = String::with_capacity(320);
        out.push('{');
        let mut first = true;
        let push_key = |buf: &mut String, is_first: &mut bool, key: &str| {
            if !*is_first {
                buf.push(',');
            }
            *is_first = false;
            buf.push('"');
            buf.push_str(key);
            buf.push_str("\":");
        };

        if (self.req_flags & REQ_METHOD) != 0 {
            push_key(&mut out, &mut first, "method");
            push_json_escaped(&mut out, ctx.method);
        }
        if (self.req_flags & REQ_PATH) != 0 {
            push_key(&mut out, &mut first, "path");
            push_json_escaped(&mut out, ctx.path);
        }
        if (self.req_flags & REQ_QUERY) != 0 {
            push_key(&mut out, &mut first, "query");
            push_json_escaped(&mut out, ctx.query.unwrap_or(""));
        }
        if (self.req_flags & REQ_CLIENT_IP) != 0 {
            push_key(&mut out, &mut first, "client_ip");
            push_json_escaped(&mut out, ctx.client_ip);
        }
        if (self.req_flags & REQ_SCHEME) != 0 {
            push_key(&mut out, &mut first, "scheme");
            push_json_escaped(&mut out, ctx.scheme);
        }
        if (self.req_flags & REQ_HOST) != 0 {
            push_key(&mut out, &mut first, "host");
            push_json_escaped(&mut out, ctx.host);
        }
        if (self.req_flags & REQ_PROTOCOL) != 0 {
            push_key(&mut out, &mut first, "protocol");
            push_json_escaped(&mut out, ctx.protocol);
        }
        if (self.req_flags & REQ_REFERER) != 0 {
            push_key(&mut out, &mut first, "referer");
            push_json_escaped(&mut out, ctx.referer);
        }
        if (self.req_flags & REQ_USER_AGENT) != 0 {
            push_key(&mut out, &mut first, "user_agent");
            push_json_escaped(&mut out, ctx.user_agent);
        }
        if (self.req_flags & REQ_REQUEST_ID) != 0
            && let Some(req_id) = ctx.request_id
        {
            push_key(&mut out, &mut first, "request_id");
            push_json_escaped(&mut out, req_id);
        }
        if (self.req_flags & REQ_TRACE_ID) != 0
            && let Some(tc) = ctx.trace_context
        {
            push_key(&mut out, &mut first, "trace_id");
            out.push('"');
            push_hex_bytes(&mut out, &tc.trace_id);
            out.push('"');
        }
        if (self.req_flags & REQ_SPAN_ID) != 0
            && let Some(tc) = ctx.trace_context
        {
            push_key(&mut out, &mut first, "span_id");
            out.push('"');
            push_hex_bytes(&mut out, &tc.span_id);
            out.push('"');
        }
        if (self.req_flags & REQ_HEADERS) != 0 {
            push_key(&mut out, &mut first, "headers");
            if let Some(hdrs) = ctx.request_headers {
                self.push_headers_json(&mut out, hdrs);
            } else {
                out.push_str("{}");
            }
        }
        if (self.req_flags & REQ_COOKIES) != 0 {
            push_key(&mut out, &mut first, "cookies");
            if let Some(hdrs) = ctx.request_headers {
                self.push_request_cookies_json(&mut out, hdrs);
            } else {
                out.push_str("{}");
            }
        }
        if (self.resp_flags & RESP_STATUS) != 0 {
            push_key(&mut out, &mut first, "status");
            let _ = write!(out, "{}", ctx.status);
        }
        if (self.resp_flags & RESP_BODY_SIZE) != 0 {
            push_key(&mut out, &mut first, "body_size");
            let _ = write!(out, "{}", ctx.response_bytes);
        }
        if (self.resp_flags & RESP_DURATION_MS) != 0 {
            push_key(&mut out, &mut first, "duration_ms");
            let _ = write!(out, "{:.3}", ctx.duration_micros as f64 / 1_000.0);
        }
        if (self.resp_flags & RESP_DURATION_US) != 0 {
            push_key(&mut out, &mut first, "duration_us");
            let _ = write!(out, "{}", ctx.duration_micros);
        }
        if (self.resp_flags & RESP_HEADERS) != 0 {
            push_key(&mut out, &mut first, "response_headers");
            if let Some(hdrs) = ctx.response_headers {
                self.push_headers_json(&mut out, hdrs);
            } else {
                out.push_str("{}");
            }
        }
        if (self.resp_flags & RESP_COOKIES) != 0 {
            push_key(&mut out, &mut first, "response_cookies");
            if let Some(hdrs) = ctx.response_headers {
                self.push_response_cookies_json(&mut out, hdrs);
            } else {
                out.push_str("{}");
            }
        }

        out.push('}');
        out
    }

    /// Format a structured single-line `key=value` text log record with configured fields and redactions.
    pub fn format_text(&self, ctx: &StructuredLogContext<'_>) -> String {
        let mut out = String::with_capacity(256);
        let mut first = true;
        let push_key = |buf: &mut String, is_first: &mut bool, key: &str| {
            if !*is_first {
                buf.push(' ');
            }
            *is_first = false;
            buf.push_str(key);
            buf.push('=');
        };

        if (self.req_flags & REQ_METHOD) != 0 {
            push_key(&mut out, &mut first, "method");
            push_token_escaped(&mut out, ctx.method);
        }
        if (self.req_flags & REQ_PATH) != 0 {
            push_key(&mut out, &mut first, "path");
            push_token_escaped(&mut out, ctx.path);
        }
        if (self.req_flags & REQ_QUERY) != 0 {
            push_key(&mut out, &mut first, "query");
            push_token_escaped(&mut out, ctx.query.unwrap_or(""));
        }
        if (self.req_flags & REQ_CLIENT_IP) != 0 {
            push_key(&mut out, &mut first, "client_ip");
            push_token_escaped(&mut out, ctx.client_ip);
        }
        if (self.req_flags & REQ_SCHEME) != 0 {
            push_key(&mut out, &mut first, "scheme");
            push_token_escaped(&mut out, ctx.scheme);
        }
        if (self.req_flags & REQ_HOST) != 0 {
            push_key(&mut out, &mut first, "host");
            push_token_escaped(&mut out, ctx.host);
        }
        if (self.req_flags & REQ_PROTOCOL) != 0 {
            push_key(&mut out, &mut first, "protocol");
            push_token_escaped(&mut out, ctx.protocol);
        }
        if (self.req_flags & REQ_REFERER) != 0 {
            push_key(&mut out, &mut first, "referer");
            push_token_escaped(&mut out, ctx.referer);
        }
        if (self.req_flags & REQ_USER_AGENT) != 0 {
            push_key(&mut out, &mut first, "user_agent");
            push_token_escaped(&mut out, ctx.user_agent);
        }
        if (self.req_flags & REQ_REQUEST_ID) != 0
            && let Some(req_id) = ctx.request_id
        {
            push_key(&mut out, &mut first, "request_id");
            push_token_escaped(&mut out, req_id);
        }
        if (self.req_flags & REQ_TRACE_ID) != 0
            && let Some(tc) = ctx.trace_context
        {
            push_key(&mut out, &mut first, "trace_id");
            push_hex_bytes(&mut out, &tc.trace_id);
        }
        if (self.req_flags & REQ_SPAN_ID) != 0
            && let Some(tc) = ctx.trace_context
        {
            push_key(&mut out, &mut first, "span_id");
            push_hex_bytes(&mut out, &tc.span_id);
        }
        if (self.req_flags & REQ_HEADERS) != 0 {
            push_key(&mut out, &mut first, "headers");
            if let Some(hdrs) = ctx.request_headers {
                self.push_headers_json(&mut out, hdrs);
            } else {
                out.push_str("{}");
            }
        }
        if (self.req_flags & REQ_COOKIES) != 0 {
            push_key(&mut out, &mut first, "cookies");
            if let Some(hdrs) = ctx.request_headers {
                self.push_request_cookies_json(&mut out, hdrs);
            } else {
                out.push_str("{}");
            }
        }
        if (self.resp_flags & RESP_STATUS) != 0 {
            push_key(&mut out, &mut first, "status");
            let _ = write!(out, "{}", ctx.status);
        }
        if (self.resp_flags & RESP_BODY_SIZE) != 0 {
            push_key(&mut out, &mut first, "body_size");
            let _ = write!(out, "{}", ctx.response_bytes);
        }
        if (self.resp_flags & RESP_DURATION_MS) != 0 {
            push_key(&mut out, &mut first, "duration_ms");
            let _ = write!(out, "{:.3}", ctx.duration_micros as f64 / 1_000.0);
        }
        if (self.resp_flags & RESP_DURATION_US) != 0 {
            push_key(&mut out, &mut first, "duration_us");
            let _ = write!(out, "{}", ctx.duration_micros);
        }
        if (self.resp_flags & RESP_HEADERS) != 0 {
            push_key(&mut out, &mut first, "response_headers");
            if let Some(hdrs) = ctx.response_headers {
                self.push_headers_json(&mut out, hdrs);
            } else {
                out.push_str("{}");
            }
        }
        if (self.resp_flags & RESP_COOKIES) != 0 {
            push_key(&mut out, &mut first, "response_cookies");
            if let Some(hdrs) = ctx.response_headers {
                self.push_response_cookies_json(&mut out, hdrs);
            } else {
                out.push_str("{}");
            }
        }

        out
    }

    fn push_headers_json(&self, out: &mut String, headers: &HeaderMap) {
        out.push('{');
        let mut first = true;
        for name in headers.keys() {
            if !first {
                out.push(',');
            }
            first = false;
            let key_str = name.as_str();
            push_json_escaped(out, key_str);
            out.push(':');

            if self.is_header_obfuscated(key_str) {
                push_json_escaped(out, &self.redacted_value);
                continue;
            }

            let sep = if *name == header::COOKIE { "; " } else { ", " };
            let mut combined = String::new();
            let mut count = 0usize;
            for val in headers.get_all(name) {
                if let Ok(s) = val.to_str() {
                    if count > 0 {
                        combined.push_str(sep);
                    }
                    if *name == header::COOKIE && !self.obfuscate_cookies.is_empty() {
                        self.push_redacted_cookie_header(&mut combined, s);
                    } else if *name == header::SET_COOKIE && !self.obfuscate_cookies.is_empty() {
                        self.push_redacted_set_cookie_header(&mut combined, s);
                    } else {
                        combined.push_str(s);
                    }
                    count += 1;
                }
            }
            push_json_escaped(out, &combined);
        }
        out.push('}');
    }

    fn push_redacted_cookie_header(&self, out: &mut String, raw: &str) {
        let mut first = true;
        for segment in raw.split(';') {
            let trimmed = segment.trim();
            if trimmed.is_empty() {
                continue;
            }
            if !first {
                out.push_str("; ");
            }
            first = false;
            if let Some((k, v)) = trimmed.split_once('=') {
                let cname = k.trim();
                out.push_str(cname);
                out.push('=');
                if self.is_cookie_obfuscated(cname) {
                    out.push_str(&self.redacted_value);
                } else {
                    out.push_str(v.trim());
                }
            } else {
                out.push_str(trimmed);
            }
        }
    }

    fn push_redacted_set_cookie_header(&self, out: &mut String, raw: &str) {
        let (first_part, rest) = match raw.split_once(';') {
            Some((head, tail)) => (head, Some(tail)),
            None => (raw, None),
        };
        if let Some((k, v)) = first_part.split_once('=') {
            let cname = k.trim();
            out.push_str(cname);
            out.push('=');
            if self.is_cookie_obfuscated(cname) {
                out.push_str(&self.redacted_value);
            } else {
                out.push_str(v.trim());
            }
            if let Some(tail) = rest {
                out.push(';');
                out.push_str(tail);
            }
        } else {
            out.push_str(raw);
        }
    }

    fn push_request_cookies_json(&self, out: &mut String, headers: &HeaderMap) {
        out.push('{');
        let mut first = true;
        for val in headers.get_all(header::COOKIE) {
            let Ok(raw) = val.to_str() else {
                continue;
            };
            for segment in raw.split(';') {
                let trimmed = segment.trim();
                if let Some((k, v)) = trimmed.split_once('=') {
                    let cname = k.trim();
                    if cname.is_empty() {
                        continue;
                    }
                    if !first {
                        out.push(',');
                    }
                    first = false;
                    push_json_escaped(out, cname);
                    out.push(':');
                    if self.is_cookie_obfuscated(cname) {
                        push_json_escaped(out, &self.redacted_value);
                    } else {
                        push_json_escaped(out, v.trim());
                    }
                }
            }
        }
        out.push('}');
    }

    fn push_response_cookies_json(&self, out: &mut String, headers: &HeaderMap) {
        out.push('{');
        let mut first = true;
        for val in headers.get_all(header::SET_COOKIE) {
            let Ok(raw) = val.to_str() else {
                continue;
            };
            let head = raw.split(';').next().unwrap_or(raw).trim();
            if let Some((k, v)) = head.split_once('=') {
                let cname = k.trim();
                if cname.is_empty() {
                    continue;
                }
                if !first {
                    out.push(',');
                }
                first = false;
                push_json_escaped(out, cname);
                out.push(':');
                if self.is_cookie_obfuscated(cname) {
                    push_json_escaped(out, &self.redacted_value);
                } else {
                    push_json_escaped(out, v.trim());
                }
            }
        }
        out.push('}');
    }
}

/// Extract W3C `traceparent` from `headers` using `vertebra_core::telemetry::W3cTraceContext`.
#[inline]
pub fn extract_trace_context(headers: &HeaderMap) -> Option<W3cTraceContext> {
    static HDR_TRACEPARENT: HeaderName = HeaderName::from_static("traceparent");
    headers
        .get(&HDR_TRACEPARENT)
        .and_then(|v| v.to_str().ok())
        .and_then(W3cTraceContext::parse_traceparent)
}

/// Extract `x-request-id` from `headers` when present and non-empty.
#[inline]
pub fn extract_request_id(headers: &HeaderMap) -> Option<&str> {
    static HDR_REQUEST_ID: HeaderName = HeaderName::from_static("x-request-id");
    headers
        .get(&HDR_REQUEST_ID)
        .and_then(|v| v.to_str().ok())
        .map(str::trim)
        .filter(|s| !s.is_empty())
}

fn push_hex_bytes(out: &mut String, bytes: &[u8]) {
    const HEX: &[u8; 16] = b"0123456789abcdef";
    for &b in bytes {
        out.push(HEX[(b >> 4) as usize] as char);
        out.push(HEX[(b & 0x0f) as usize] as char);
    }
}

/// Built-in and custom access log output formats.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum AccessLogFormat {
    /// Apache Common Log Format (`%h - - "%m %U %H" %s %b`).
    Common,
    /// Apache Combined Log Format (`%h - - "%m %U %H" %s %b "%R" "%A" %D`).
    Combined,
    /// Structured single-line JSON log record.
    Json,
    /// Structured single-line `key=value` text log record.
    Text,
    /// Custom format pattern using `%h`, `%m`, `%U`, `%H`, `%s`, `%b`, `%D`, `%R`, `%A`.
    Custom(String),
    /// Concise terminal line (`INFO  GET /items 200 1.4ms`) with optional ANSI styling.
    Tty {
        /// Emit ANSI escape sequences for the level, method, status class, and duration.
        color: bool,
    },
}

#[derive(Debug, Clone)]
enum AccessLogMode {
    Json,
    Text,
    Tty { color: bool },
    Tokens(Vec<LogToken>),
}

#[derive(Debug, Clone)]
enum LogToken {
    Literal(String),
    RemoteAddr,
    Method,
    Path,
    Protocol,
    Status,
    ResponseBytes,
    DurationMicros,
    Referer,
    UserAgent,
}

/// Per-request telemetry fields formatted by `AccessLogger`.
#[derive(Debug, Clone)]
pub struct AccessLogEntry<'a> {
    pub remote_addr: &'a str,
    pub method: &'a str,
    pub path: &'a str,
    pub protocol: &'a str,
    pub status: u16,
    pub response_bytes: usize,
    pub duration_micros: u64,
    pub referer: &'a str,
    pub user_agent: &'a str,
}

/// Pre-compiled access logger backed by a bounded non-blocking `AsyncLogCore` stream.
pub struct AccessLogger {
    mode: AccessLogMode,
    structured: Option<CompiledRequestLogging>,
    core: AsyncLogCore,
}

impl AccessLogger {
    /// Compile an `AccessLogFormat` and stream formatted records to standard error.
    pub fn new(format: AccessLogFormat) -> Self {
        Self::with_writer(format, std::io::stderr())
    }

    /// Compile an `AccessLogFormat` with structured request logging config to standard error.
    pub fn with_request_logging(
        format: AccessLogFormat,
        config: RequestLoggingOffloadConfig,
    ) -> Self {
        Self::with_request_logging_writer(format, config, std::io::stderr())
    }

    /// Compile an `AccessLogFormat` and stream formatted records to a custom `Write` sink.
    pub fn with_writer<W: std::io::Write + Send + 'static>(
        format: AccessLogFormat,
        writer: W,
    ) -> Self {
        Self::build(format, None, writer)
    }

    /// Compile an `AccessLogFormat` with structured request logging config to a custom `Write` sink.
    pub fn with_request_logging_writer<W: std::io::Write + Send + 'static>(
        format: AccessLogFormat,
        config: RequestLoggingOffloadConfig,
        writer: W,
    ) -> Self {
        let compiled = CompiledRequestLogging::compile(&config);
        Self::build(format, Some(compiled), writer)
    }

    fn build<W: std::io::Write + Send + 'static>(
        format: AccessLogFormat,
        structured: Option<CompiledRequestLogging>,
        writer: W,
    ) -> Self {
        let mode = match format {
            AccessLogFormat::Json => AccessLogMode::Json,
            AccessLogFormat::Text => AccessLogMode::Text,
            AccessLogFormat::Tty { color } => AccessLogMode::Tty { color },
            AccessLogFormat::Common => {
                AccessLogMode::Tokens(Self::compile_pattern("%h - - \"%m %U %H\" %s %b"))
            }
            AccessLogFormat::Combined => AccessLogMode::Tokens(Self::compile_pattern(
                "%h - - \"%m %U %H\" %s %b \"%R\" \"%A\" %D",
            )),
            AccessLogFormat::Custom(pattern) => {
                AccessLogMode::Tokens(Self::compile_pattern(&pattern))
            }
        };
        let core = AsyncLogCore::spawn(
            ACCESS_LOG_CAPACITY,
            OverflowPolicy::DropOldest,
            ACCESS_LOG_FLUSH_INTERVAL,
            writer,
        );
        Self {
            mode,
            structured,
            core,
        }
    }

    /// Return the compiled structured logging configuration when enabled.
    #[inline]
    pub fn structured_config(&self) -> Option<&CompiledRequestLogging> {
        self.structured.as_ref()
    }

    /// Return `true` when `path` is excluded by the compiled request logging configuration.
    #[inline]
    pub fn is_path_excluded(&self, path: &str) -> bool {
        self.structured
            .as_ref()
            .is_some_and(|compiled| compiled.is_path_excluded(path))
    }

    /// Format a [`StructuredLogContext`] using compiled structured logging or the fallback access format.
    pub fn format_structured(&self, ctx: &StructuredLogContext<'_>) -> String {
        if let Some(ref compiled) = self.structured {
            if matches!(self.mode, AccessLogMode::Json) {
                return compiled.format_json(ctx);
            }
            if matches!(self.mode, AccessLogMode::Text) {
                return compiled.format_text(ctx);
            }
        }
        let entry = AccessLogEntry {
            remote_addr: ctx.client_ip,
            method: ctx.method,
            path: ctx.path,
            protocol: ctx.protocol,
            status: ctx.status,
            response_bytes: ctx.response_bytes,
            duration_micros: ctx.duration_micros,
            referer: ctx.referer,
            user_agent: ctx.user_agent,
        };
        self.format_entry(&entry)
    }

    /// Enqueue a structured log line into the non-blocking sink unless `ctx.path` is excluded.
    pub fn log_structured(&self, ctx: &StructuredLogContext<'_>) {
        if self.is_path_excluded(ctx.path) {
            return;
        }
        let formatted = self.format_structured(ctx);
        let _ = self.core.write_bytes(formatted.as_bytes());
    }

    fn compile_pattern(pattern: &str) -> Vec<LogToken> {
        let mut tokens = Vec::new();
        let mut literal = String::new();
        let mut chars = pattern.chars().peekable();
        while let Some(ch) = chars.next() {
            if ch == '%'
                && let Some(&spec) = chars.peek()
            {
                chars.next();
                if !literal.is_empty() {
                    tokens.push(LogToken::Literal(std::mem::take(&mut literal)));
                }
                match spec {
                    'h' => tokens.push(LogToken::RemoteAddr),
                    'm' => tokens.push(LogToken::Method),
                    'U' => tokens.push(LogToken::Path),
                    'H' => tokens.push(LogToken::Protocol),
                    's' => tokens.push(LogToken::Status),
                    'b' => tokens.push(LogToken::ResponseBytes),
                    'D' => tokens.push(LogToken::DurationMicros),
                    'R' => tokens.push(LogToken::Referer),
                    'A' => tokens.push(LogToken::UserAgent),
                    other => {
                        literal.push('%');
                        literal.push(other);
                    }
                }
                continue;
            }
            literal.push(ch);
        }
        if !literal.is_empty() {
            tokens.push(LogToken::Literal(literal));
        }
        tokens
    }

    /// Format an `AccessLogEntry` without runtime format-string parsing.
    pub fn format_entry(&self, entry: &AccessLogEntry<'_>) -> String {
        match &self.mode {
            AccessLogMode::Json => Self::format_json(entry),
            AccessLogMode::Text => Self::format_text_entry(entry),
            AccessLogMode::Tty { color } => Self::format_tty(entry, *color),
            AccessLogMode::Tokens(tokens) => Self::format_tokens(tokens, entry),
        }
    }

    fn format_text_entry(entry: &AccessLogEntry<'_>) -> String {
        let mut out = String::with_capacity(192);
        out.push_str("remote_addr=");
        push_token_escaped(&mut out, entry.remote_addr);
        out.push_str(" method=");
        push_token_escaped(&mut out, entry.method);
        out.push_str(" path=");
        push_token_escaped(&mut out, entry.path);
        out.push_str(" protocol=");
        push_token_escaped(&mut out, entry.protocol);
        let _ = write!(
            out,
            " status={} bytes={} duration_us={}",
            entry.status, entry.response_bytes, entry.duration_micros
        );
        out.push_str(" referer=");
        push_token_escaped(&mut out, entry.referer);
        out.push_str(" user_agent=");
        push_token_escaped(&mut out, entry.user_agent);
        out
    }

    fn format_json(entry: &AccessLogEntry<'_>) -> String {
        let mut out = String::with_capacity(256);
        out.push_str("{\"remote_addr\":");
        push_json_escaped(&mut out, entry.remote_addr);
        out.push_str(",\"method\":");
        push_json_escaped(&mut out, entry.method);
        out.push_str(",\"path\":");
        push_json_escaped(&mut out, entry.path);
        out.push_str(",\"protocol\":");
        push_json_escaped(&mut out, entry.protocol);
        let _ = write!(
            out,
            ",\"status\":{},\"bytes\":{},\"duration_us\":{},\"referer\":",
            entry.status, entry.response_bytes, entry.duration_micros
        );
        push_json_escaped(&mut out, entry.referer);
        out.push_str(",\"user_agent\":");
        push_json_escaped(&mut out, entry.user_agent);
        out.push('}');
        out
    }

    fn format_tty(entry: &AccessLogEntry<'_>, color: bool) -> String {
        let mut out = String::with_capacity(96);
        if color {
            let status_color = match entry.status {
                200..=299 => "\x1b[32m",
                300..=399 => "\x1b[36m",
                400..=499 => "\x1b[33m",
                500..=599 => "\x1b[31m",
                _ => "\x1b[37m",
            };
            out.push_str("\x1b[2mINFO \x1b[0m \x1b[1m");
            push_tty_escaped(&mut out, entry.method);
            out.push_str("\x1b[0m ");
            push_tty_escaped(&mut out, entry.path);
            let _ = write!(out, " {}{}\x1b[0m \x1b[2m", status_color, entry.status);
            push_tty_duration(&mut out, entry.duration_micros);
            out.push_str("\x1b[0m");
        } else {
            out.push_str("INFO  ");
            push_tty_escaped(&mut out, entry.method);
            out.push(' ');
            push_tty_escaped(&mut out, entry.path);
            let _ = write!(out, " {} ", entry.status);
            push_tty_duration(&mut out, entry.duration_micros);
        }
        out
    }

    fn format_tokens(tokens: &[LogToken], entry: &AccessLogEntry<'_>) -> String {
        let mut out = String::with_capacity(128);
        for token in tokens {
            match token {
                LogToken::Literal(lit) => out.push_str(lit),
                LogToken::RemoteAddr => push_token_escaped(&mut out, entry.remote_addr),
                LogToken::Method => push_token_escaped(&mut out, entry.method),
                LogToken::Path => push_token_escaped(&mut out, entry.path),
                LogToken::Protocol => push_token_escaped(&mut out, entry.protocol),
                LogToken::Status => {
                    let _ = write!(out, "{}", entry.status);
                }
                LogToken::ResponseBytes => {
                    let _ = write!(out, "{}", entry.response_bytes);
                }
                LogToken::DurationMicros => {
                    let _ = write!(out, "{}", entry.duration_micros);
                }
                LogToken::Referer => push_token_escaped(&mut out, entry.referer),
                LogToken::UserAgent => push_token_escaped(&mut out, entry.user_agent),
            }
        }
        out
    }

    /// Enqueue a formatted access log line into the non-blocking `AsyncLogCore` sink.
    pub fn log(&self, entry: &AccessLogEntry<'_>) {
        let formatted = self.format_entry(entry);
        let _ = self.core.write_bytes(formatted.as_bytes());
    }

    /// Forward an access log entry to [`AccessLogger::log`] for callers migrating off `record`.
    pub fn record(&self, entry: &AccessLogEntry<'_>) {
        self.log(entry);
    }

    /// Block until all enqueued access log lines up to this call are flushed or evicted.
    pub fn flush(&self, timeout: Duration) -> bool {
        self.core.flush(timeout)
    }
}

fn push_tty_duration(out: &mut String, duration_micros: u64) {
    if duration_micros < 1_000 {
        let _ = write!(out, "{duration_micros}us");
    } else if duration_micros < 1_000_000 {
        let _ = write!(out, "{:.1}ms", duration_micros as f64 / 1_000.0);
    } else {
        let _ = write!(out, "{:.2}s", duration_micros as f64 / 1_000_000.0);
    }
}

#[inline]
fn needs_token_escape(b: u8) -> bool {
    b < 0x20 || b == 0x7f || b == b'"' || b == b'\\'
}

/// Append a request-supplied field to a token-formatted log line, escaping ASCII control
/// characters (`0x00..=0x1f`, `0x7f`), `"`, and `\`. Clean inputs are copied directly without
/// extra allocation.
fn push_token_escaped(out: &mut String, value: &str) {
    if !value.bytes().any(needs_token_escape) {
        out.push_str(value);
        return;
    }
    for ch in value.chars() {
        match ch {
            '"' => out.push_str("\\\""),
            '\\' => out.push_str("\\\\"),
            '\r' => out.push_str("\\r"),
            '\n' => out.push_str("\\n"),
            '\t' => out.push_str("\\t"),
            c if (c as u32) < 0x20 || (c as u32) == 0x7f => {
                let _ = write!(out, "\\x{:02x}", c as u32);
            }
            c => out.push(c),
        }
    }
}

/// Append a request-supplied value to a terminal line, rendering control characters as `\xNN`
/// (or `\u{NNNN}`) so a request cannot emit escape sequences or line breaks into the terminal.
fn push_tty_escaped(out: &mut String, value: &str) {
    for ch in value.chars() {
        if ch.is_control() {
            let code = ch as u32;
            if code <= 0xff {
                let _ = write!(out, "\\x{code:02x}");
            } else {
                let _ = write!(out, "\\u{{{code:04x}}}");
            }
        } else {
            out.push(ch);
        }
    }
}

fn push_json_escaped(out: &mut String, value: &str) {
    out.push('"');
    for ch in value.chars() {
        match ch {
            '"' => out.push_str("\\\""),
            '\\' => out.push_str("\\\\"),
            '\u{0008}' => out.push_str("\\b"),
            '\u{000C}' => out.push_str("\\f"),
            '\n' => out.push_str("\\n"),
            '\r' => out.push_str("\\r"),
            '\t' => out.push_str("\\t"),
            c if (c as u32) < 0x20 => {
                let _ = write!(out, "\\u{:04x}", c as u32);
            }
            c => out.push(c),
        }
    }
    out.push('"');
}

/// Format a Unix epoch second timestamp into Apache Common Log Format UTC (`[dd/Mon/yyyy:HH:MM:SS +0000]`)
/// using Howard Hinnant's civil-from-days algorithm without external date crates.
pub fn format_utc_clf_timestamp(epoch_secs: i64) -> String {
    const MONTHS: [&str; 12] = [
        "Jan", "Feb", "Mar", "Apr", "May", "Jun", "Jul", "Aug", "Sep", "Oct", "Nov", "Dec",
    ];
    let days = epoch_secs.div_euclid(86_400);
    let secs_of_day = epoch_secs.rem_euclid(86_400);
    let hour = secs_of_day / 3_600;
    let minute = (secs_of_day % 3_600) / 60;
    let second = secs_of_day % 60;

    let z = days + 719_468;
    let era = if z >= 0 { z } else { z - 146_096 } / 146_097;
    let doe = (z - era * 146_097) as u32;
    let yoe = (doe - doe / 1_460 + doe / 36_524 - doe / 146_096) / 365;
    let y = i64::from(yoe) + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = doy - (153 * mp + 2) / 5 + 1;
    let m = if mp < 10 { mp + 3 } else { mp - 9 };
    let year = if m <= 2 { y + 1 } else { y };
    let month_str = MONTHS[(m as usize).saturating_sub(1).min(11)];

    format!("[{d:02}/{month_str}/{year:04}:{hour:02}:{minute:02}:{second:02} +0000]")
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::{self, Write};
    use std::sync::{Arc, Condvar, Mutex};

    struct SharedBufferWriter(Arc<Mutex<Vec<u8>>>);

    impl Write for SharedBufferWriter {
        fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
            self.0.lock().unwrap().extend_from_slice(buf);
            Ok(buf.len())
        }

        fn flush(&mut self) -> io::Result<()> {
            Ok(())
        }
    }

    struct GateState {
        entered: bool,
        open: bool,
    }

    struct GatedWriter {
        gate: Arc<(Mutex<GateState>, Condvar)>,
        out: Arc<Mutex<Vec<u8>>>,
    }

    impl Write for GatedWriter {
        fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
            let (lock, cv) = &*self.gate;
            let mut state = lock.lock().unwrap();
            if !state.entered {
                state.entered = true;
                cv.notify_all();
            }
            while !state.open {
                state = cv.wait(state).unwrap();
            }
            drop(state);
            self.out.lock().unwrap().extend_from_slice(buf);
            Ok(buf.len())
        }

        fn flush(&mut self) -> io::Result<()> {
            Ok(())
        }
    }

    #[test]
    fn utc_clf_timestamp_formatting() {
        let formatted = format_utc_clf_timestamp(1_700_000_000);
        assert_eq!(formatted, "[14/Nov/2023:22:13:20 +0000]");
    }

    #[test]
    fn with_writer_streams_10k_entries_with_remote_addr_on_flush() {
        let sink = Arc::new(Mutex::new(Vec::new()));
        let logger = AccessLogger::with_writer(
            AccessLogFormat::Combined,
            SharedBufferWriter(Arc::clone(&sink)),
        );

        for idx in 0..10_000 {
            let path = format!("/items/{idx}");
            let entry = AccessLogEntry {
                remote_addr: "203.0.113.42",
                method: "GET",
                path: &path,
                protocol: "HTTP/1.1",
                status: 200,
                response_bytes: 512,
                duration_micros: 42,
                referer: "https://example.test/",
                user_agent: "vertebra-bench/1.0",
            };
            logger.log(&entry);
        }

        assert!(logger.flush(Duration::from_secs(5)));
        let text = String::from_utf8(sink.lock().unwrap().clone()).unwrap();
        let lines: Vec<&str> = text.lines().collect();
        assert!(!lines.is_empty());
        assert!(lines.iter().all(|line| line.starts_with("203.0.113.42 ")));
        assert!(lines.last().unwrap().contains("/items/9999"));
    }

    #[test]
    fn saturated_sink_drops_oldest_and_stays_bounded() {
        let gate = Arc::new((
            Mutex::new(GateState {
                entered: false,
                open: false,
            }),
            Condvar::new(),
        ));
        let sink = Arc::new(Mutex::new(Vec::new()));
        let logger = AccessLogger::with_writer(
            AccessLogFormat::Json,
            GatedWriter {
                gate: Arc::clone(&gate),
                out: Arc::clone(&sink),
            },
        );

        logger.log(&AccessLogEntry {
            remote_addr: "198.51.100.7",
            method: "GET",
            path: "/warmup",
            protocol: "HTTP/2.0",
            status: 200,
            response_bytes: 0,
            duration_micros: 1,
            referer: "-",
            user_agent: "sat-client",
        });

        {
            let (lock, cv) = &*gate;
            let mut state = lock.lock().unwrap();
            while !state.entered {
                state = cv.wait(state).unwrap();
            }
        }

        for idx in 0..10_000 {
            let path = format!("/sat/{idx}");
            let entry = AccessLogEntry {
                remote_addr: "198.51.100.7",
                method: "POST",
                path: &path,
                protocol: "HTTP/2.0",
                status: 201,
                response_bytes: 64,
                duration_micros: 15,
                referer: "-",
                user_agent: "sat-client",
            };
            logger.log(&entry);
        }

        {
            let (lock, cv) = &*gate;
            let mut state = lock.lock().unwrap();
            state.open = true;
            cv.notify_all();
        }

        assert!(logger.flush(Duration::from_secs(5)));
        let text = String::from_utf8(sink.lock().unwrap().clone()).unwrap();
        let line_count = text.lines().count();
        assert!(
            line_count <= ACCESS_LOG_CAPACITY + 1,
            "expected bounded output under saturation, got {line_count} lines"
        );
        assert!(text.contains("\"/sat/9999\""));
        assert!(!text.contains("\"/sat/0\""));
    }

    fn tty_entry(status: u16, duration_micros: u64) -> AccessLogEntry<'static> {
        AccessLogEntry {
            remote_addr: "127.0.0.1",
            method: "GET",
            path: "/items",
            protocol: "HTTP/1.1",
            status,
            response_bytes: 64,
            duration_micros,
            referer: "-",
            user_agent: "vertebra-test/1.0",
        }
    }

    #[test]
    fn access_log_tty_plain_line_is_concise() {
        let logger = AccessLogger::with_writer(AccessLogFormat::Tty { color: false }, io::sink());
        assert_eq!(
            logger.format_entry(&tty_entry(200, 1_400)),
            "INFO  GET /items 200 1.4ms"
        );
    }

    #[test]
    fn access_log_tty_color_line_styles_status_by_class() {
        let logger = AccessLogger::with_writer(AccessLogFormat::Tty { color: true }, io::sink());
        assert_eq!(
            logger.format_entry(&tty_entry(200, 1_400)),
            "\x1b[2mINFO \x1b[0m \x1b[1mGET\x1b[0m /items \x1b[32m200\x1b[0m \x1b[2m1.4ms\x1b[0m"
        );
        for (status, expected) in [
            (200, "\x1b[32m200\x1b[0m"),
            (302, "\x1b[36m302\x1b[0m"),
            (404, "\x1b[33m404\x1b[0m"),
            (500, "\x1b[31m500\x1b[0m"),
            (101, "\x1b[37m101\x1b[0m"),
        ] {
            let line = logger.format_entry(&tty_entry(status, 1_400));
            assert!(line.contains(expected), "status {status}: {line:?}");
        }
    }

    #[test]
    fn access_log_tty_escapes_control_characters_in_method_and_path() {
        let entry = AccessLogEntry {
            method: "GE\x1b[31mT",
            path: "/items\r\n\x1b[2J\u{0085}/ok",
            ..tty_entry(200, 1_400)
        };
        for color in [false, true] {
            let logger = AccessLogger::with_writer(AccessLogFormat::Tty { color }, io::sink());
            let line = logger.format_entry(&entry);
            assert!(line.contains("GE\\x1b[31mT"), "{line:?}");
            assert!(
                line.contains("/items\\x0d\\x0a\\x1b[2J\\x85/ok"),
                "{line:?}"
            );
            assert!(!line.contains('\n') && !line.contains('\r'), "{line:?}");
        }
    }

    #[test]
    fn access_log_tty_duration_units() {
        let logger = AccessLogger::with_writer(AccessLogFormat::Tty { color: false }, io::sink());
        for (micros, expected) in [
            (0, "0us"),
            (420, "420us"),
            (999, "999us"),
            (1_000, "1.0ms"),
            (1_400, "1.4ms"),
            (1_000_000, "1.00s"),
            (1_250_000, "1.25s"),
        ] {
            let line = logger.format_entry(&tty_entry(200, micros));
            assert_eq!(line, format!("INFO  GET /items 200 {expected}"));
        }
    }

    #[test]
    fn access_log_format_equality_distinguishes_tty_color() {
        assert_eq!(
            AccessLogFormat::Tty { color: true },
            AccessLogFormat::Tty { color: true }
        );
        assert_ne!(
            AccessLogFormat::Tty { color: true },
            AccessLogFormat::Tty { color: false }
        );
        assert_ne!(AccessLogFormat::Json, AccessLogFormat::Combined);
    }

    #[test]
    fn json_escaping_handles_quotes_backslashes_and_control_chars() {
        let logger = AccessLogger::new(AccessLogFormat::Json);
        let entry = AccessLogEntry {
            remote_addr: "192.0.2.10",
            method: "GET",
            path: "/search?q=\"a\\b\"\n\t\x00\x1b",
            protocol: "HTTP/1.1",
            status: 400,
            response_bytes: 0,
            duration_micros: 9,
            referer: "https://ref.test/x'y\"z\\",
            user_agent: "agent\x08\x0c\r\n/1.0",
        };
        let line = logger.format_entry(&entry);
        let parsed: serde_json::Value =
            serde_json::from_str(&line).expect("formatted access log must be valid JSON");
        assert_eq!(parsed["remote_addr"], "192.0.2.10");
        assert_eq!(parsed["path"], "/search?q=\"a\\b\"\n\t\x00\x1b");
        assert_eq!(parsed["referer"], "https://ref.test/x'y\"z\\");
        assert_eq!(parsed["user_agent"], "agent\x08\x0c\r\n/1.0");
    }

    #[test]
    fn token_escaping_neutralizes_control_chars_quotes_and_backslashes() {
        let logger = AccessLogger::with_writer(AccessLogFormat::Combined, io::sink());
        let entry = AccessLogEntry {
            remote_addr: "192.0.2.10",
            method: "GET",
            path: "/a\"b\\c\r\n\x00\x1b\x7f",
            protocol: "HTTP/1.1",
            status: 200,
            response_bytes: 12,
            duration_micros: 5,
            referer: "https://ref.test/\"x\"",
            user_agent: "ua\tline\nbreak",
        };
        let line = logger.format_entry(&entry);
        assert!(!line.contains('\r') && !line.contains('\n'));
        assert!(line.contains(r#"/a\"b\\c\r\n\x00\x1b\x7f"#), "{line:?}");
        assert!(line.contains(r#"https://ref.test/\"x\""#), "{line:?}");
        assert!(line.contains(r#"ua\tline\nbreak"#), "{line:?}");
    }

    #[test]
    fn compiled_path_matcher_handles_exact_and_prefix_patterns() {
        let matcher = CompiledPathMatcher::compile(&[
            "/health".to_string(),
            "/metrics*".to_string(),
            "/internal/".to_string(),
        ]);
        assert!(matcher.matches("/health"));
        assert!(!matcher.matches("/health/live"));
        assert!(matcher.matches("/metrics"));
        assert!(matcher.matches("/metrics/prom"));
        assert!(matcher.matches("/internal/status"));
        assert!(!matcher.matches("/internal"));
        assert!(!matcher.matches("/api/v1/items"));
    }

    #[test]
    fn structured_request_logging_formats_fields_redacts_headers_cookies_and_extracts_trace() {
        let sink = Arc::new(Mutex::new(Vec::new()));
        let cfg = RequestLoggingOffloadConfig {
            enabled: true,
            request_fields: vec![
                "method".to_string(),
                "path".to_string(),
                "query".to_string(),
                "headers".to_string(),
                "cookies".to_string(),
                "client_ip".to_string(),
                "scheme".to_string(),
                "host".to_string(),
                "request_id".to_string(),
                "trace_id".to_string(),
                "span_id".to_string(),
            ],
            response_fields: vec![
                "status".to_string(),
                "headers".to_string(),
                "cookies".to_string(),
                "body_size".to_string(),
                "duration_ms".to_string(),
            ],
            obfuscate_headers: vec!["Authorization".to_string(), "X-API-Key".to_string()],
            obfuscate_cookies: vec!["SessionId".to_string()],
            redacted_value: "[REDACTED]".to_string(),
            exclude_paths: vec!["/healthz".to_string(), "/static/*".to_string()],
            format: Some("json".to_string()),
        };
        let logger = AccessLogger::with_request_logging_writer(
            AccessLogFormat::Json,
            cfg,
            SharedBufferWriter(Arc::clone(&sink)),
        );

        let mut req_headers = HeaderMap::new();
        req_headers.insert(
            header::AUTHORIZATION,
            http::HeaderValue::from_static("Bearer super-secret"),
        );
        req_headers.insert("x-api-key", http::HeaderValue::from_static("key-123"));
        req_headers.insert("x-custom", http::HeaderValue::from_static("visible"));
        req_headers.insert(
            header::COOKIE,
            http::HeaderValue::from_static("sessionid=tok-abc; theme=dark"),
        );
        req_headers.insert(
            "traceparent",
            http::HeaderValue::from_static(
                "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01",
            ),
        );
        req_headers.insert("x-request-id", http::HeaderValue::from_static("req-999"));

        let mut resp_headers = HeaderMap::new();
        resp_headers.insert(
            header::CONTENT_TYPE,
            http::HeaderValue::from_static("application/json"),
        );
        resp_headers.insert(
            header::SET_COOKIE,
            http::HeaderValue::from_static("sessionid=new-secret; Path=/; HttpOnly"),
        );

        let excluded_ctx = StructuredLogContext {
            method: "GET",
            path: "/healthz",
            query: None,
            protocol: "HTTP/1.1",
            scheme: "https",
            host: "api.example.com",
            client_ip: "203.0.113.5",
            referer: "-",
            user_agent: "test",
            request_id: Some("req-excluded"),
            trace_context: None,
            request_headers: Some(&req_headers),
            status: 200,
            response_bytes: 2,
            duration_micros: 100,
            response_headers: Some(&resp_headers),
        };
        logger.log_structured(&excluded_ctx);

        let trace_ctx = extract_trace_context(&req_headers);
        let ctx = StructuredLogContext {
            method: "POST",
            path: "/v1/orders",
            query: Some("dry_run=1"),
            protocol: "HTTP/2.0",
            scheme: "https",
            host: "api.example.com",
            client_ip: "203.0.113.5",
            referer: "-",
            user_agent: "test",
            request_id: extract_request_id(&req_headers),
            trace_context: trace_ctx,
            request_headers: Some(&req_headers),
            status: 201,
            response_bytes: 128,
            duration_micros: 1_250,
            response_headers: Some(&resp_headers),
        };
        logger.log_structured(&ctx);

        assert!(logger.flush(Duration::from_secs(5)));
        let text = String::from_utf8(sink.lock().unwrap().clone()).unwrap();
        let lines: Vec<&str> = text.lines().collect();
        assert_eq!(lines.len(), 1, "excluded path must not be logged");

        let parsed: serde_json::Value =
            serde_json::from_str(lines[0]).expect("structured log must be valid JSON");
        assert_eq!(parsed["method"], "POST");
        assert_eq!(parsed["path"], "/v1/orders");
        assert_eq!(parsed["query"], "dry_run=1");
        assert_eq!(parsed["client_ip"], "203.0.113.5");
        assert_eq!(parsed["scheme"], "https");
        assert_eq!(parsed["host"], "api.example.com");
        assert_eq!(parsed["request_id"], "req-999");
        assert_eq!(parsed["trace_id"], "4bf92f3577b34da6a3ce929d0e0e4736");
        assert_eq!(parsed["span_id"], "00f067aa0ba902b7");
        assert_eq!(parsed["status"], 201);
        assert_eq!(parsed["body_size"], 128);
        assert_eq!(parsed["duration_ms"], 1.25);
        assert_eq!(parsed["headers"]["authorization"], "[REDACTED]");
        assert_eq!(parsed["headers"]["x-api-key"], "[REDACTED]");
        assert_eq!(parsed["headers"]["x-custom"], "visible");
        assert_eq!(
            parsed["headers"]["cookie"],
            "sessionid=[REDACTED]; theme=dark"
        );
        assert_eq!(parsed["cookies"]["sessionid"], "[REDACTED]");
        assert_eq!(parsed["cookies"]["theme"], "dark");
        assert_eq!(
            parsed["response_headers"]["set-cookie"],
            "sessionid=[REDACTED]; Path=/; HttpOnly"
        );
        assert_eq!(parsed["response_cookies"]["sessionid"], "[REDACTED]");
    }

    #[test]
    fn request_logging_default_obfuscates_standard_cookies_and_supports_text_format() {
        let defaults = RequestLoggingOffloadConfig::default();
        assert_eq!(
            defaults.obfuscate_cookies,
            vec![
                "session".to_string(),
                "__host-session".to_string(),
                "csrf_token".to_string(),
                "vtb_csrf".to_string(),
                "__host-vtb-session-binding".to_string(),
                "inertia_flash".to_string(),
            ]
        );

        let cfg = RequestLoggingOffloadConfig {
            request_fields: vec![
                "method".to_string(),
                "path".to_string(),
                "client_ip".to_string(),
                "cookies".to_string(),
            ],
            response_fields: vec!["status".to_string(), "body_size".to_string()],
            format: Some("text".to_string()),
            ..RequestLoggingOffloadConfig::default()
        };
        let logger =
            AccessLogger::with_request_logging_writer(AccessLogFormat::Text, cfg, io::sink());
        let mut req_headers = HeaderMap::new();
        req_headers.insert(
            header::COOKIE,
            http::HeaderValue::from_static(
                "session=s1; __host-session=s2; csrf_token=c3; theme=dark",
            ),
        );
        let ctx = StructuredLogContext {
            method: "GET",
            path: "/dashboard",
            query: None,
            protocol: "HTTP/1.1",
            scheme: "https",
            host: "app.example.com",
            client_ip: "203.0.113.5",
            referer: "-",
            user_agent: "test",
            request_id: None,
            trace_context: None,
            request_headers: Some(&req_headers),
            status: 200,
            response_bytes: 42,
            duration_micros: 500,
            response_headers: None,
        };
        let line = logger.format_structured(&ctx);
        assert!(line.contains("method=GET"), "{line}");
        assert!(line.contains("path=/dashboard"), "{line}");
        assert!(line.contains("client_ip=203.0.113.5"), "{line}");
        assert!(line.contains("status=200"), "{line}");
        assert!(line.contains("body_size=42"), "{line}");
        assert!(line.contains("\"session\":\"***\""), "{line}");
        assert!(line.contains("\"__host-session\":\"***\""), "{line}");
        assert!(line.contains("\"csrf_token\":\"***\""), "{line}");
        assert!(line.contains("\"theme\":\"dark\""), "{line}");
        assert!(!line.contains("s1") && !line.contains("s2") && !line.contains("c3"));
    }
}
