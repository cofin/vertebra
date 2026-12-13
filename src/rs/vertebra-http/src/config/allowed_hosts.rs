use crate::access_log::CompiledPathMatcher;
use serde::{Deserialize, Serialize};

fn default_www_redirect() -> bool {
    true
}

/// Allowed `Host` header ingress validation configuration offloaded to Rust.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct AllowedHostsOffloadConfig {
    pub allowed_hosts: Vec<String>,
    pub exclude_paths: Vec<String>,
    #[serde(default = "default_www_redirect")]
    pub www_redirect: bool,
    pub redirect_domains: Vec<String>,
}

impl Default for AllowedHostsOffloadConfig {
    fn default() -> Self {
        Self {
            allowed_hosts: Vec::new(),
            exclude_paths: Vec::new(),
            www_redirect: true,
            redirect_domains: Vec::new(),
        }
    }
}

/// Result of evaluating an incoming request `Host` header against [`CompiledAllowedHosts`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AllowedHostDecision<'a> {
    Allow,
    RedirectWww {
        bare_host: &'a str,
        port: Option<&'a str>,
    },
    Reject,
}

/// Zero-allocation startup-compiled `Host` header validation policy.
#[derive(Debug, Clone)]
pub struct CompiledAllowedHosts {
    allow_all: bool,
    exact_hosts: Vec<(String, Option<String>)>,
    wildcard_suffixes: Vec<(String, Option<String>)>,
    exclude_paths: CompiledPathMatcher,
    www_redirect: bool,
    redirect_domains: Vec<String>,
}

impl CompiledAllowedHosts {
    /// Compile an [`AllowedHostsOffloadConfig`] once at startup.
    pub fn compile(cfg: &AllowedHostsOffloadConfig) -> Self {
        let mut allow_all = false;
        let mut exact_hosts = Vec::new();
        let mut wildcard_suffixes = Vec::new();

        for raw in &cfg.allowed_hosts {
            let trimmed = raw.trim();
            if trimmed.is_empty() {
                continue;
            }
            if trimmed == "*" {
                allow_all = true;
            } else if let Some(suffix_raw) = trimmed.strip_prefix('*') {
                let parsed_suffix = if suffix_raw.contains(':') {
                    split_host_and_port(suffix_raw)
                } else {
                    Some((suffix_raw, None))
                };
                if let Some((suffix_host, suffix_port)) = parsed_suffix
                    && suffix_host.starts_with('.')
                    && suffix_host.len() > 1
                {
                    wildcard_suffixes.push((
                        suffix_host.to_ascii_lowercase(),
                        suffix_port.map(str::to_owned),
                    ));
                }
            } else if let Some((entry_host, entry_port)) = split_host_and_port(trimmed)
                && !entry_host.is_empty()
            {
                exact_hosts.push((
                    entry_host.to_ascii_lowercase(),
                    entry_port.map(str::to_owned),
                ));
            }
        }

        let redirect_domains = cfg
            .redirect_domains
            .iter()
            .map(|d| d.trim().to_ascii_lowercase())
            .filter(|d| !d.is_empty())
            .collect();

        Self {
            allow_all,
            exact_hosts,
            wildcard_suffixes,
            exclude_paths: CompiledPathMatcher::compile(&cfg.exclude_paths),
            www_redirect: cfg.www_redirect,
            redirect_domains,
        }
    }

    #[inline]
    fn is_host_allowed(&self, host: &str, port: Option<&str>) -> bool {
        if self.allow_all {
            return true;
        }
        if self.exact_hosts.iter().any(|(h, entry_port)| {
            h.eq_ignore_ascii_case(host) && (entry_port.is_none() || entry_port.as_deref() == port)
        }) {
            return true;
        }
        if host.starts_with('.') || host.ends_with('.') {
            return false;
        }
        let host_bytes = host.as_bytes();
        for (suffix, suffix_port) in &self.wildcard_suffixes {
            if suffix_port.is_some() && suffix_port.as_deref() != port {
                continue;
            }
            let suffix_bytes = suffix.as_bytes();
            if host_bytes.len() > suffix_bytes.len() {
                let prefix_len = host_bytes.len() - suffix_bytes.len();
                if host_bytes[prefix_len - 1] != b'.'
                    && host_bytes[prefix_len..].eq_ignore_ascii_case(suffix_bytes)
                {
                    return true;
                }
            }
        }
        false
    }

    #[inline]
    fn matches_redirect_domain(&self, host: &str) -> bool {
        self.redirect_domains
            .iter()
            .any(|d| d.eq_ignore_ascii_case(host))
    }

    /// Evaluate `req_path` and `raw_host` without allocating on the hot path.
    pub fn evaluate<'a>(
        &self,
        req_path: &str,
        raw_host: Option<&'a str>,
    ) -> AllowedHostDecision<'a> {
        if self.exclude_paths.matches(req_path) {
            return AllowedHostDecision::Allow;
        }
        if self.allow_all && (!self.www_redirect || self.redirect_domains.is_empty()) {
            return AllowedHostDecision::Allow;
        }
        let Some(raw) = raw_host else {
            return AllowedHostDecision::Reject;
        };
        let Some((host, port)) = split_host_and_port(raw) else {
            return AllowedHostDecision::Reject;
        };
        if self.www_redirect
            && !self.redirect_domains.is_empty()
            && let Some(bare) = strip_www_prefix_ascii(host)
            && !bare.is_empty()
            && (self.matches_redirect_domain(host) || self.matches_redirect_domain(bare))
            && self.is_host_allowed(bare, port)
        {
            return AllowedHostDecision::RedirectWww {
                bare_host: bare,
                port,
            };
        }
        if self.is_host_allowed(host, port) {
            return AllowedHostDecision::Allow;
        }
        if self.www_redirect
            && self.redirect_domains.is_empty()
            && let Some(bare) = strip_www_prefix_ascii(host)
            && !bare.is_empty()
            && self.is_host_allowed(bare, port)
        {
            return AllowedHostDecision::RedirectWww {
                bare_host: bare,
                port,
            };
        }
        AllowedHostDecision::Reject
    }
}

#[inline]
fn strip_www_prefix_ascii(host: &str) -> Option<&str> {
    if host.len() > 4 && host.as_bytes()[..4].eq_ignore_ascii_case(b"www.") {
        Some(&host[4..])
    } else {
        None
    }
}

/// Split an HTTP `Host` header value into `(hostname, optional_port)` without allocating.
///
/// Bracketed IPv6 literals such as `[::1]:8000` return `("::1", Some("8000"))`.
fn split_host_and_port(raw: &str) -> Option<(&str, Option<&str>)> {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return None;
    }
    if trimmed
        .bytes()
        .any(|b| !(0x21..=0x7e).contains(&b) || matches!(b, b'/' | b'\\' | b'@' | b'?' | b'#'))
    {
        return None;
    }
    if let Some(rest) = trimmed.strip_prefix('[') {
        let end = rest.find(']')?;
        let host = &rest[..end];
        if host.is_empty() {
            return None;
        }
        let after = &rest[end + 1..];
        if after.is_empty() {
            return Some((host, None));
        }
        let port = after.strip_prefix(':')?;
        if port.is_empty() || !port.bytes().all(|b| b.is_ascii_digit()) {
            return None;
        }
        return Some((host, Some(port)));
    }
    if let Some(colon_idx) = trimmed.find(':') {
        let after = &trimmed[colon_idx + 1..];
        if after.contains(':') {
            return Some((trimmed, None));
        }
        let host = &trimmed[..colon_idx];
        if host.is_empty() || after.is_empty() || !after.bytes().all(|b| b.is_ascii_digit()) {
            return None;
        }
        return Some((host, Some(after)));
    }
    Some((trimmed, None))
}
