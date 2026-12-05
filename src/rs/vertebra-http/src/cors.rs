//! Zero-GIL CORS preflight and response header engine offloaded from Litestar `CORSConfig`.

use http::{HeaderMap, HeaderName, HeaderValue, StatusCode, header};
use regex::Regex;
use serde::{Deserialize, Serialize};

/// Append `token` to `Vary` without overwriting existing tokens or duplicating entries.
pub fn append_vary_token(headers: &mut HeaderMap, token: &'static str) {
    let mut existing_parts: Vec<String> = Vec::new();
    for val in headers.get_all(header::VARY) {
        if let Ok(raw) = val.to_str() {
            for part in raw.split(',').map(str::trim).filter(|p| !p.is_empty()) {
                if part == "*" || part.eq_ignore_ascii_case(token) {
                    return;
                }
                existing_parts.push(part.to_string());
            }
        }
    }
    if existing_parts.is_empty() {
        headers.insert(header::VARY, HeaderValue::from_static(token));
    } else {
        existing_parts.push(token.to_string());
        if let Ok(combined) = HeaderValue::from_str(&existing_parts.join(", ")) {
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

/// Startup-compiled CORS offload engine avoiding per-request regex compilation.
#[derive(Debug, Clone)]
pub struct CompiledCorsOffload {
    config: CorsOffloadConfig,
    origin_regex: Option<Regex>,
}

impl CompiledCorsOffload {
    pub fn new(config: CorsOffloadConfig) -> Self {
        let origin_regex = config
            .allow_origin_regex
            .as_deref()
            .and_then(|pat| Regex::new(&format!("^(?:{pat})$")).ok());
        Self {
            config,
            origin_regex,
        }
    }

    pub fn is_origin_allowed(&self, origin: &str) -> bool {
        if self.config.is_wildcard_with_credentials() {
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

    pub fn evaluate_preflight(
        &self,
        origin: &str,
        request_method: Option<&str>,
        request_headers: Option<&str>,
    ) -> (StatusCode, HeaderMap) {
        self.config.evaluate_preflight_with_check(
            origin,
            self.is_origin_allowed(origin),
            request_method,
            request_headers,
        )
    }

    pub fn apply_response_headers(&self, origin: &str, headers: &mut HeaderMap) {
        self.config.apply_response_headers_with_check(
            origin,
            self.is_origin_allowed(origin),
            headers,
        );
    }
}

impl CorsOffloadConfig {
    pub fn compile(self) -> CompiledCorsOffload {
        CompiledCorsOffload::new(self)
    }

    #[inline]
    fn has_wildcard_origin(&self) -> bool {
        self.allow_origins.iter().any(|o| o == "*")
    }

    #[inline]
    fn is_wildcard_with_credentials(&self) -> bool {
        self.allow_credentials && self.has_wildcard_origin()
    }

    #[inline]
    fn needs_vary_origin(&self) -> bool {
        self.allow_credentials || !self.has_wildcard_origin()
    }

    pub fn is_origin_allowed(&self, origin: &str) -> bool {
        if self.is_wildcard_with_credentials() {
            return false;
        }
        if self.allow_origins.iter().any(|o| o == "*" || o == origin) {
            return true;
        }
        self.allow_origin_regex
            .as_deref()
            .and_then(|pat| Regex::new(&format!("^(?:{pat})$")).ok())
            .is_some_and(|re| re.is_match(origin))
    }

    pub fn resolve_allow_origin(&self, origin: &str) -> Option<String> {
        self.resolve_allow_origin_checked(origin, self.is_origin_allowed(origin))
    }

    fn resolve_allow_origin_checked(&self, origin: &str, allowed: bool) -> Option<String> {
        if self.is_wildcard_with_credentials() || !allowed {
            return None;
        }
        if self.has_wildcard_origin() {
            Some("*".to_string())
        } else {
            Some(origin.to_string())
        }
    }

    pub fn evaluate_preflight(
        &self,
        origin: &str,
        request_method: Option<&str>,
        request_headers: Option<&str>,
    ) -> (StatusCode, HeaderMap) {
        self.evaluate_preflight_with_check(
            origin,
            self.is_origin_allowed(origin),
            request_method,
            request_headers,
        )
    }

    fn evaluate_preflight_with_check(
        &self,
        origin: &str,
        origin_allowed: bool,
        request_method: Option<&str>,
        request_headers: Option<&str>,
    ) -> (StatusCode, HeaderMap) {
        let mut headers = HeaderMap::new();
        append_vary_token(&mut headers, "Origin");
        append_vary_token(&mut headers, "Access-Control-Request-Method");
        append_vary_token(&mut headers, "Access-Control-Request-Headers");
        let Some(allowed_origin) = self.resolve_allow_origin_checked(origin, origin_allowed) else {
            return (StatusCode::BAD_REQUEST, headers);
        };
        if let Some(req_method) = request_method
            && !self
                .allow_methods
                .iter()
                .any(|m| m == "*" || m.eq_ignore_ascii_case(req_method))
        {
            return (StatusCode::BAD_REQUEST, headers);
        }
        let allow_all_headers = self.allow_headers.iter().any(|h| h == "*");
        if !allow_all_headers && let Some(req_hdrs) = request_headers {
            let all_allowed = req_hdrs
                .split(',')
                .map(str::trim)
                .filter(|h| !h.is_empty())
                .all(|requested| {
                    self.allow_headers
                        .iter()
                        .any(|allowed| allowed.trim().eq_ignore_ascii_case(requested))
                });
            if !all_allowed {
                return (StatusCode::BAD_REQUEST, headers);
            }
        }
        if let Ok(val) = HeaderValue::from_str(&allowed_origin) {
            headers.insert(header::ACCESS_CONTROL_ALLOW_ORIGIN, val);
        }
        if self.allow_credentials {
            headers.insert(
                header::ACCESS_CONTROL_ALLOW_CREDENTIALS,
                HeaderValue::from_static("true"),
            );
        }
        let methods_str = if self.allow_methods.iter().any(|m| m == "*") {
            request_method
                .unwrap_or("GET, POST, PUT, PATCH, DELETE, OPTIONS")
                .to_string()
        } else {
            self.allow_methods.join(", ")
        };
        if let Ok(val) = HeaderValue::from_str(&methods_str) {
            headers.insert(header::ACCESS_CONTROL_ALLOW_METHODS, val);
        }
        let headers_str = if allow_all_headers {
            request_headers.unwrap_or("*").to_string()
        } else {
            self.allow_headers.join(", ")
        };
        if !headers_str.is_empty()
            && let Ok(val) = HeaderValue::from_str(&headers_str)
        {
            headers.insert(header::ACCESS_CONTROL_ALLOW_HEADERS, val);
        }
        if let Ok(val) = HeaderValue::from_str(&self.max_age.to_string()) {
            headers.insert(header::ACCESS_CONTROL_MAX_AGE, val);
        }
        (StatusCode::NO_CONTENT, headers)
    }

    pub fn apply_response_headers(&self, origin: &str, headers: &mut HeaderMap) {
        self.apply_response_headers_with_check(origin, self.is_origin_allowed(origin), headers);
    }

    fn apply_response_headers_with_check(
        &self,
        origin: &str,
        origin_allowed: bool,
        headers: &mut HeaderMap,
    ) {
        if self.needs_vary_origin() {
            append_vary_token(headers, "Origin");
        }
        let Some(allowed_origin) = self.resolve_allow_origin_checked(origin, origin_allowed) else {
            return;
        };
        if let Ok(val) = HeaderValue::from_str(&allowed_origin) {
            headers.insert(header::ACCESS_CONTROL_ALLOW_ORIGIN, val);
        }
        if self.allow_credentials {
            headers.insert(
                header::ACCESS_CONTROL_ALLOW_CREDENTIALS,
                HeaderValue::from_static("true"),
            );
        }
        if !self.expose_headers.is_empty()
            && let Ok(val) = HeaderValue::from_str(&self.expose_headers.join(", "))
        {
            let expose_name = HeaderName::from_static("access-control-expose-headers");
            headers.insert(expose_name, val);
        }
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
        assert!(!cfg.is_origin_allowed("https://app.example"));
        assert_eq!(cfg.resolve_allow_origin("https://app.example"), None);

        let compiled = cfg.clone().compile();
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
}
