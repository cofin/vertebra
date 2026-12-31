//! Zero-GIL CORS preflight and response header engine offloaded from Litestar `CORSConfig`.

use http::{HeaderMap, HeaderValue, StatusCode, header};
use regex::Regex;
use serde::{Deserialize, Serialize};

const PREFLIGHT_VARY: HeaderValue = HeaderValue::from_static(
    "Origin, Access-Control-Request-Method, Access-Control-Request-Headers",
);
const DEFAULT_ALLOW_METHODS: HeaderValue =
    HeaderValue::from_static("GET, POST, PUT, PATCH, DELETE, OPTIONS");

/// Append `token` to `Vary` without overwriting existing tokens or duplicating entries.
pub fn append_vary_token(headers: &mut HeaderMap, token: &'static str) {
    let mut joined = String::new();
    for val in headers.get_all(header::VARY) {
        if let Ok(raw) = val.to_str() {
            for part in raw.split(',').map(str::trim).filter(|p| !p.is_empty()) {
                if part == "*" || part.eq_ignore_ascii_case(token) {
                    return;
                }
                if !joined.is_empty() {
                    joined.push_str(", ");
                }
                joined.push_str(part);
            }
        }
    }
    if joined.is_empty() {
        headers.insert(header::VARY, HeaderValue::from_static(token));
    } else {
        joined.push_str(", ");
        joined.push_str(token);
        if let Ok(combined) = HeaderValue::from_str(&joined) {
            headers.insert(header::VARY, combined);
        }
    }
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(default)]
pub struct CorsOffloadConfig {
    pub allow_origins: Vec<String>,
    pub allow_methods: Vec<String>,
    pub allow_headers: Vec<String>,
    pub allow_credentials: bool,
    pub expose_headers: Vec<String>,
    pub max_age: u32,
    pub allow_origin_regex: Option<String>,
}

/// Startup-compiled CORS offload engine avoiding per-request regex compilation and header formatting.
#[derive(Debug, Clone)]
pub struct CompiledCorsOffload {
    config: CorsOffloadConfig,
    origin_regex: Option<Regex>,
    has_wildcard_origin: bool,
    is_wildcard_with_credentials: bool,
    needs_vary_origin: bool,
    allow_all_methods: bool,
    allow_all_headers: bool,
    allow_methods_header: Option<HeaderValue>,
    allow_headers_header: Option<HeaderValue>,
    expose_headers_header: Option<HeaderValue>,
    max_age_header: HeaderValue,
}

impl CompiledCorsOffload {
    pub fn new(config: CorsOffloadConfig) -> Self {
        let origin_regex = config.allow_origin_regex.as_deref().and_then(|pat| {
            match Regex::new(&format!("^(?:{pat})$")) {
                Ok(re) => Some(re),
                Err(error) => {
                    tracing::warn!(
                        pattern = pat,
                        error = %error,
                        "ignoring invalid CORS allow_origin_regex pattern"
                    );
                    None
                }
            }
        });
        let has_wildcard_origin = config.allow_origins.iter().any(|o| o == "*");
        let is_wildcard_with_credentials = config.allow_credentials && has_wildcard_origin;
        let needs_vary_origin = config.allow_credentials || !has_wildcard_origin;
        let allow_all_methods = config.allow_methods.iter().any(|m| m == "*");
        let allow_all_headers = config.allow_headers.iter().any(|h| h == "*");
        let allow_methods_header = (!allow_all_methods)
            .then(|| HeaderValue::from_str(&config.allow_methods.join(", ")).ok())
            .flatten();
        let allow_headers_header = (!allow_all_headers && !config.allow_headers.is_empty())
            .then(|| {
                let joined = config.allow_headers.join(", ");
                (!joined.is_empty())
                    .then(|| HeaderValue::from_str(&joined).ok())
                    .flatten()
            })
            .flatten();
        let expose_headers_header = (!config.expose_headers.is_empty())
            .then(|| HeaderValue::from_str(&config.expose_headers.join(", ")).ok())
            .flatten();
        let max_age_header = HeaderValue::from(config.max_age);
        Self {
            config,
            origin_regex,
            has_wildcard_origin,
            is_wildcard_with_credentials,
            needs_vary_origin,
            allow_all_methods,
            allow_all_headers,
            allow_methods_header,
            allow_headers_header,
            expose_headers_header,
            max_age_header,
        }
    }

    /// Return `true` when CORS allows wildcard `"*"` origins without credentials.
    pub fn allows_wildcard_origin(&self) -> bool {
        self.has_wildcard_origin && !self.is_wildcard_with_credentials
    }

    pub fn is_origin_allowed(&self, origin: &str) -> bool {
        if self.is_wildcard_with_credentials {
            return false;
        }
        if self
            .config
            .allow_origins
            .iter()
            .any(|o| o == "*" || o == origin)
        {
            return true;
        }
        self.origin_regex
            .as_ref()
            .is_some_and(|re| re.is_match(origin))
    }

    #[inline]
    fn resolve_allow_origin_checked<'a>(&self, origin: &'a str, allowed: bool) -> Option<&'a str> {
        if self.is_wildcard_with_credentials || !allowed {
            return None;
        }
        if self.has_wildcard_origin {
            Some("*")
        } else {
            Some(origin)
        }
    }

    #[inline]
    fn insert_allow_origin(headers: &mut HeaderMap, allowed_origin: &str) {
        if allowed_origin == "*" {
            headers.insert(
                header::ACCESS_CONTROL_ALLOW_ORIGIN,
                HeaderValue::from_static("*"),
            );
        } else if let Ok(val) = HeaderValue::from_str(allowed_origin) {
            headers.insert(header::ACCESS_CONTROL_ALLOW_ORIGIN, val);
        }
    }

    pub fn evaluate_preflight(
        &self,
        origin: &str,
        request_method: Option<&str>,
        request_headers: Option<&str>,
    ) -> (StatusCode, HeaderMap) {
        let mut headers = HeaderMap::new();
        headers.insert(header::VARY, PREFLIGHT_VARY);
        let Some(allowed_origin) =
            self.resolve_allow_origin_checked(origin, self.is_origin_allowed(origin))
        else {
            return (StatusCode::BAD_REQUEST, headers);
        };
        if let Some(req_method) = request_method
            && !self.allow_all_methods
            && !self
                .config
                .allow_methods
                .iter()
                .any(|m| m.eq_ignore_ascii_case(req_method))
        {
            return (StatusCode::BAD_REQUEST, headers);
        }
        if !self.allow_all_headers
            && let Some(req_hdrs) = request_headers
        {
            let all_allowed = req_hdrs
                .split(',')
                .map(str::trim)
                .filter(|h| !h.is_empty())
                .all(|requested| {
                    self.config
                        .allow_headers
                        .iter()
                        .any(|allowed| allowed.trim().eq_ignore_ascii_case(requested))
                });
            if !all_allowed {
                return (StatusCode::BAD_REQUEST, headers);
            }
        }
        Self::insert_allow_origin(&mut headers, allowed_origin);
        if self.config.allow_credentials {
            headers.insert(
                header::ACCESS_CONTROL_ALLOW_CREDENTIALS,
                HeaderValue::from_static("true"),
            );
        }
        if self.allow_all_methods {
            let val = match request_method {
                Some(m) => HeaderValue::from_str(m).ok(),
                None => Some(DEFAULT_ALLOW_METHODS),
            };
            if let Some(val) = val {
                headers.insert(header::ACCESS_CONTROL_ALLOW_METHODS, val);
            }
        } else if let Some(ref val) = self.allow_methods_header {
            headers.insert(header::ACCESS_CONTROL_ALLOW_METHODS, val.clone());
        }
        if self.allow_all_headers {
            let val = match request_headers {
                Some(h) if !h.is_empty() => HeaderValue::from_str(h).ok(),
                Some(_) => None,
                None => Some(HeaderValue::from_static("*")),
            };
            if let Some(val) = val {
                headers.insert(header::ACCESS_CONTROL_ALLOW_HEADERS, val);
            }
        } else if let Some(ref val) = self.allow_headers_header {
            headers.insert(header::ACCESS_CONTROL_ALLOW_HEADERS, val.clone());
        }
        headers.insert(header::ACCESS_CONTROL_MAX_AGE, self.max_age_header.clone());
        (StatusCode::NO_CONTENT, headers)
    }

    pub fn apply_response_headers(&self, origin: &str, headers: &mut HeaderMap) {
        if self.needs_vary_origin {
            append_vary_token(headers, "Origin");
        }
        let Some(allowed_origin) =
            self.resolve_allow_origin_checked(origin, self.is_origin_allowed(origin))
        else {
            return;
        };
        Self::insert_allow_origin(headers, allowed_origin);
        if self.config.allow_credentials {
            headers.insert(
                header::ACCESS_CONTROL_ALLOW_CREDENTIALS,
                HeaderValue::from_static("true"),
            );
        }
        if let Some(ref val) = self.expose_headers_header {
            headers.insert(header::ACCESS_CONTROL_EXPOSE_HEADERS, val.clone());
        }
    }
}

impl CorsOffloadConfig {
    pub fn compile(self) -> CompiledCorsOffload {
        CompiledCorsOffload::new(self)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn wildcard_with_credentials_fails_closed() {
        let cfg = CorsOffloadConfig {
            allow_origins: vec!["*".to_string()],
            allow_methods: vec!["GET".to_string()],
            allow_headers: vec!["*".to_string()],
            allow_credentials: true,
            ..CorsOffloadConfig::default()
        };

        let compiled = cfg.compile();
        assert!(!compiled.is_origin_allowed("https://app.example"));
        let (status, preflight_hdrs) =
            compiled.evaluate_preflight("https://app.example", Some("GET"), None);
        assert_eq!(status, StatusCode::BAD_REQUEST);
        assert!(
            preflight_hdrs
                .get(header::ACCESS_CONTROL_ALLOW_ORIGIN)
                .is_none()
        );
        assert!(preflight_hdrs.get(header::VARY).is_some());

        let mut resp_hdrs = HeaderMap::new();
        compiled.apply_response_headers("https://app.example", &mut resp_hdrs);
        assert!(resp_hdrs.get(header::ACCESS_CONTROL_ALLOW_ORIGIN).is_none());
        assert_eq!(
            resp_hdrs.get(header::VARY).and_then(|v| v.to_str().ok()),
            Some("Origin")
        );
    }

    #[test]
    fn preflight_validates_request_headers_and_emits_vary() {
        let cfg = CorsOffloadConfig {
            allow_origins: vec!["https://app.example".to_string()],
            allow_methods: vec!["POST".to_string()],
            allow_headers: vec!["Content-Type".to_string(), "X-Trace".to_string()],
            allow_credentials: false,
            ..CorsOffloadConfig::default()
        }
        .compile();

        let (ok_status, ok_hdrs) = cfg.evaluate_preflight(
            "https://app.example",
            Some("POST"),
            Some("content-type, x-trace"),
        );
        assert_eq!(ok_status, StatusCode::NO_CONTENT);
        let vary = ok_hdrs.get(header::VARY).unwrap().to_str().unwrap();
        assert!(vary.contains("Origin"));
        assert!(vary.contains("Access-Control-Request-Method"));
        assert!(vary.contains("Access-Control-Request-Headers"));

        let (bad_status, bad_hdrs) = cfg.evaluate_preflight(
            "https://app.example",
            Some("POST"),
            Some("content-type, x-forbidden"),
        );
        assert_eq!(bad_status, StatusCode::BAD_REQUEST);
        assert!(bad_hdrs.get(header::ACCESS_CONTROL_ALLOW_ORIGIN).is_none());

        let mut disallowed_hdrs = HeaderMap::new();
        cfg.apply_response_headers("https://other.example", &mut disallowed_hdrs);
        assert!(
            disallowed_hdrs
                .get(header::ACCESS_CONTROL_ALLOW_ORIGIN)
                .is_none()
        );
        assert_eq!(
            disallowed_hdrs
                .get(header::VARY)
                .and_then(|v| v.to_str().ok()),
            Some("Origin")
        );
    }

    #[test]
    fn precompiled_expose_headers_max_age_and_vary_dedup() {
        let cfg = CorsOffloadConfig {
            allow_origins: vec!["https://app.example".to_string()],
            allow_methods: vec!["GET".to_string(), "POST".to_string()],
            allow_headers: vec!["X-Custom".to_string()],
            allow_credentials: true,
            expose_headers: vec!["X-Request-Id".to_string(), "X-Trace".to_string()],
            max_age: 600,
            allow_origin_regex: None,
        }
        .compile();

        let (status, preflight) =
            cfg.evaluate_preflight("https://app.example", Some("GET"), Some("x-custom"));
        assert_eq!(status, StatusCode::NO_CONTENT);
        assert_eq!(
            preflight.get(header::VARY).and_then(|v| v.to_str().ok()),
            Some("Origin, Access-Control-Request-Method, Access-Control-Request-Headers")
        );
        assert_eq!(
            preflight
                .get(header::ACCESS_CONTROL_ALLOW_METHODS)
                .and_then(|v| v.to_str().ok()),
            Some("GET, POST")
        );
        assert_eq!(
            preflight
                .get(header::ACCESS_CONTROL_ALLOW_HEADERS)
                .and_then(|v| v.to_str().ok()),
            Some("X-Custom")
        );
        assert_eq!(
            preflight
                .get(header::ACCESS_CONTROL_MAX_AGE)
                .and_then(|v| v.to_str().ok()),
            Some("600")
        );

        let mut resp = HeaderMap::new();
        resp.insert(header::VARY, HeaderValue::from_static("Accept-Encoding"));
        cfg.apply_response_headers("https://app.example", &mut resp);
        assert_eq!(
            resp.get(header::VARY).and_then(|v| v.to_str().ok()),
            Some("Accept-Encoding, Origin")
        );
        assert_eq!(
            resp.get(header::ACCESS_CONTROL_EXPOSE_HEADERS)
                .and_then(|v| v.to_str().ok()),
            Some("X-Request-Id, X-Trace")
        );
        append_vary_token(&mut resp, "origin");
        assert_eq!(
            resp.get(header::VARY).and_then(|v| v.to_str().ok()),
            Some("Accept-Encoding, Origin")
        );

        let mut wildcard_vary = HeaderMap::new();
        wildcard_vary.insert(header::VARY, HeaderValue::from_static("*"));
        append_vary_token(&mut wildcard_vary, "Origin");
        assert_eq!(
            wildcard_vary
                .get(header::VARY)
                .and_then(|v| v.to_str().ok()),
            Some("*")
        );
    }

    #[test]
    fn allow_origin_regex_anchors_valid_patterns_and_ignores_invalid_regex() {
        let valid = CorsOffloadConfig {
            allow_origin_regex: Some(r"https://[a-z0-9-]+\.example\.com".to_string()),
            ..CorsOffloadConfig::default()
        }
        .compile();
        assert!(valid.is_origin_allowed("https://app-1.example.com"));
        assert!(!valid.is_origin_allowed("https://app-1.example.com.evil.test"));
        assert!(!valid.allows_wildcard_origin());

        let invalid = CorsOffloadConfig {
            allow_origins: vec!["https://explicit.example.com".to_string()],
            allow_origin_regex: Some("[unclosed".to_string()),
            ..CorsOffloadConfig::default()
        }
        .compile();
        assert!(invalid.origin_regex.is_none());
        assert!(invalid.is_origin_allowed("https://explicit.example.com"));
        assert!(!invalid.is_origin_allowed("https://other.example.com"));

        let wildcard = CorsOffloadConfig {
            allow_origins: vec!["*".to_string()],
            allow_credentials: false,
            ..CorsOffloadConfig::default()
        }
        .compile();
        assert!(wildcard.allows_wildcard_origin());

        let wildcard_creds = CorsOffloadConfig {
            allow_origins: vec!["*".to_string()],
            allow_credentials: true,
            ..CorsOffloadConfig::default()
        }
        .compile();
        assert!(!wildcard_creds.allows_wildcard_origin());
    }
}
