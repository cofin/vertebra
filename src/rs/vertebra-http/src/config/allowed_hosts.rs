use crate::access_log::CompiledPathMatcher;
use serde::{Deserialize, Serialize};
use std::net::Ipv6Addr;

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

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct ParsedHost<'a> {
    host: &'a str,
    port: Option<&'a str>,
    is_ipv6: bool,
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
                if let Some(after_dot) = suffix_raw.strip_prefix('.')
                    && let Some(parsed) = parse_host_and_port(after_dot, false)
                    && !parsed.is_ipv6
                {
                    wildcard_suffixes.push((
                        format!(".{}", parsed.host.to_ascii_lowercase()),
                        parsed.port.map(str::to_owned),
                    ));
                }
            } else if let Some(parsed) = parse_host_and_port(trimmed, true) {
                exact_hosts.push((
                    parsed.host.to_ascii_lowercase(),
                    parsed.port.map(str::to_owned),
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
    fn is_host_allowed(&self, host: &str, port: Option<&str>, is_ipv6: bool) -> bool {
        if self.allow_all {
            return true;
        }
        if self.exact_hosts.iter().any(|(h, entry_port)| {
            h.eq_ignore_ascii_case(host) && (entry_port.is_none() || entry_port.as_deref() == port)
        }) {
            return true;
        }
        if is_ipv6 || host.starts_with('.') || host.ends_with('.') {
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
        let parsed = match raw_host {
            Some(raw) => match parse_host_and_port(raw, false) {
                Some(parsed) => Some(parsed),
                None => return AllowedHostDecision::Reject,
            },
            None => None,
        };
        if self.exclude_paths.matches(req_path) {
            return AllowedHostDecision::Allow;
        }
        if self.allow_all && (!self.www_redirect || self.redirect_domains.is_empty()) {
            return AllowedHostDecision::Allow;
        }
        let Some(parsed) = parsed else {
            return AllowedHostDecision::Reject;
        };
        let host = parsed.host;
        let port = parsed.port;
        if self.www_redirect
            && !parsed.is_ipv6
            && !self.redirect_domains.is_empty()
            && let Some(bare) = strip_www_prefix_ascii(host)
            && !bare.is_empty()
            && (self.matches_redirect_domain(host) || self.matches_redirect_domain(bare))
            && self.is_host_allowed(bare, port, false)
        {
            return AllowedHostDecision::RedirectWww {
                bare_host: bare,
                port,
            };
        }
        if self.is_host_allowed(host, port, parsed.is_ipv6) {
            return AllowedHostDecision::Allow;
        }
        if self.www_redirect
            && !parsed.is_ipv6
            && self.redirect_domains.is_empty()
            && let Some(bare) = strip_www_prefix_ascii(host)
            && !bare.is_empty()
            && self.is_host_allowed(bare, port, false)
        {
            return AllowedHostDecision::RedirectWww {
                bare_host: bare,
                port,
            };
        }
        AllowedHostDecision::Reject
    }
}

/// Return `true` when `raw` is a syntactically valid RFC 9110 `Host` header value.
#[inline]
pub(crate) fn is_valid_host_header(raw: &str) -> bool {
    parse_host_and_port(raw, false).is_some()
}

#[inline]
fn strip_www_prefix_ascii(host: &str) -> Option<&str> {
    if host.len() > 4 && host.as_bytes()[..4].eq_ignore_ascii_case(b"www.") {
        Some(&host[4..])
    } else {
        None
    }
}

#[inline]
fn is_valid_port(port: &str) -> bool {
    !port.is_empty()
        && port.bytes().all(|b| b.is_ascii_digit())
        && matches!(port.parse::<u16>(), Ok(p) if p > 0)
}

#[inline]
fn is_valid_hostname(host: &str) -> bool {
    !host.is_empty()
        && !host.starts_with('.')
        && !host.contains("..")
        && host
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'.' | b'-' | b'_'))
}

/// Split an HTTP `Host` header value into `(hostname, optional_port, is_ipv6)` without allocating.
///
/// Bracketed IPv6 literals such as `[::1]:8000` return `("::1", Some("8000"), true)`.
/// Unbracketed IPv6 addresses are accepted only when `allow_bare_ipv6` is set for config entries.
fn parse_host_and_port(raw: &str, allow_bare_ipv6: bool) -> Option<ParsedHost<'_>> {
    let trimmed = raw.trim_matches(|c| matches!(c, ' ' | '\t'));
    if trimmed.is_empty() {
        return None;
    }
    if let Some(rest) = trimmed.strip_prefix('[') {
        let end = rest.find(']')?;
        let host = &rest[..end];
        if host.parse::<Ipv6Addr>().is_err() {
            return None;
        }
        let after = &rest[end + 1..];
        if after.is_empty() {
            return Some(ParsedHost {
                host,
                port: None,
                is_ipv6: true,
            });
        }
        let port = after.strip_prefix(':')?;
        if !is_valid_port(port) {
            return None;
        }
        return Some(ParsedHost {
            host,
            port: Some(port),
            is_ipv6: true,
        });
    }
    if let Some(colon_idx) = trimmed.find(':') {
        let after = &trimmed[colon_idx + 1..];
        if after.contains(':') {
            if allow_bare_ipv6 && trimmed.parse::<Ipv6Addr>().is_ok() {
                return Some(ParsedHost {
                    host: trimmed,
                    port: None,
                    is_ipv6: true,
                });
            }
            return None;
        }
        let host = &trimmed[..colon_idx];
        if !is_valid_hostname(host) || !is_valid_port(after) {
            return None;
        }
        return Some(ParsedHost {
            host,
            port: Some(after),
            is_ipv6: false,
        });
    }
    if !is_valid_hostname(trimmed) {
        return None;
    }
    Some(ParsedHost {
        host: trimmed,
        port: None,
        is_ipv6: false,
    })
}
