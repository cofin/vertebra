//! TLS acceptor, mTLS `WebPkiClientVerifier`, X.509 client identity extraction,
//! and CIDR-verified trusted-proxy auth header normalization.

use std::net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr};

use http::{HeaderMap, HeaderValue, header::HeaderName};
use serde::{Deserialize, Serialize};
use vertebra_core::util::sha256_hex;

/// Client certificate verification mode for mTLS connections.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum ClientAuthMode {
    /// Do not request or verify client certificates.
    #[default]
    None,
    /// Request a client certificate and verify it if presented, but allow unauthenticated clients.
    Optional,
    /// Require a valid client certificate signed by the configured client CA bundle.
    Required,
}

/// Mutual TLS (mTLS) configuration.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct MtlsConfig {
    /// Client authentication mode.
    pub mode: ClientAuthMode,
    /// Optional path to a PEM-encoded client CA certificate bundle.
    pub client_ca_path: Option<std::path::PathBuf>,
}

/// IPv4 or IPv6 CIDR network block for trusted-proxy verification.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct IpCidr {
    pub network: IpAddr,
    pub prefix_len: u8,
}

impl IpCidr {
    /// Construct a new CIDR range.
    pub const fn new(network: IpAddr, prefix_len: u8) -> Self {
        Self {
            network,
            prefix_len,
        }
    }

    /// Parse an IP address or CIDR specification (e.g. `"10.0.0.0/8"`, `"127.0.0.1"`, `"::1/128"`).
    ///
    /// Bare IP addresses default to `/32` for IPv4 and `/128` for IPv6. Out-of-range prefix
    /// lengths return `None`.
    pub fn parse(raw: &str) -> Option<Self> {
        let trimmed = raw.trim();
        if trimmed.is_empty() {
            return None;
        }
        if let Some((ip_part, prefix_part)) = trimmed.split_once('/') {
            let network: IpAddr = ip_part.trim().parse().ok()?;
            let prefix_len: u8 = prefix_part.trim().parse().ok()?;
            let max_prefix = match network {
                IpAddr::V4(_) => 32,
                IpAddr::V6(_) => 128,
            };
            (prefix_len <= max_prefix).then_some(Self {
                network,
                prefix_len,
            })
        } else {
            let network: IpAddr = trimmed.parse().ok()?;
            let prefix_len = match network {
                IpAddr::V4(_) => 32,
                IpAddr::V6(_) => 128,
            };
            Some(Self {
                network,
                prefix_len,
            })
        }
    }

    /// Return `true` if `addr` falls within this CIDR block.
    ///
    /// IPv4-mapped IPv6 addresses (`::ffff:a.b.c.d`) are matched against IPv4 CIDR blocks so
    /// dual-stack sockets honor IPv4 trusted-proxy rules.
    pub fn contains(&self, addr: IpAddr) -> bool {
        let v4_contains = |net: std::net::Ipv4Addr, ip: std::net::Ipv4Addr| -> bool {
            if self.prefix_len == 0 {
                return true;
            }
            let shift = 32u8.saturating_sub(self.prefix_len.min(32));
            let mask = if shift == 32 { 0 } else { !0u32 << shift };
            (u32::from(net) & mask) == (u32::from(ip) & mask)
        };
        let v6_contains = |net: std::net::Ipv6Addr, ip: std::net::Ipv6Addr| -> bool {
            if self.prefix_len == 0 {
                return true;
            }
            let shift = 128u8.saturating_sub(self.prefix_len.min(128));
            let mask = if shift == 128 { 0 } else { !0u128 << shift };
            (u128::from(net) & mask) == (u128::from(ip) & mask)
        };
        match (self.network, addr) {
            (IpAddr::V4(net), IpAddr::V4(ip)) => v4_contains(net, ip),
            (IpAddr::V4(net), IpAddr::V6(ip)) => {
                ip.to_ipv4_mapped().is_some_and(|v4| v4_contains(net, v4))
            }
            (IpAddr::V6(net), IpAddr::V6(ip)) => v6_contains(net, ip),
            (IpAddr::V6(net), IpAddr::V4(ip)) => {
                net.to_ipv4_mapped().is_some() && v6_contains(net, ip.to_ipv6_mapped())
            }
        }
    }
}

/// Configuration for CIDR-verified reverse proxies permitted to forward identity headers.
#[derive(Debug, Clone, Default)]
pub struct TrustedProxyConfig {
    pub trusted_cidrs: Vec<IpCidr>,
}

impl TrustedProxyConfig {
    /// Return `true` if `ip` belongs to any configured trusted proxy CIDR.
    pub fn is_trusted_ip(&self, ip: IpAddr) -> bool {
        self.trusted_cidrs.iter().any(|cidr| cidr.contains(ip))
    }

    /// Return `true` if `peer` belongs to any configured trusted proxy CIDR.
    pub fn is_trusted(&self, peer: SocketAddr) -> bool {
        self.is_trusted_ip(peer.ip())
    }
}

fn default_strip_untrusted() -> bool {
    true
}

/// Reverse-proxy header stripping and forwarding configuration offloaded to Rust.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct ProxyHeadersOffloadConfig {
    pub trusted_hosts: Vec<String>,
    pub trusted_proxy_hops: Option<usize>,
    #[serde(default = "default_strip_untrusted")]
    pub strip_untrusted: bool,
}

impl Default for ProxyHeadersOffloadConfig {
    fn default() -> Self {
        Self {
            trusted_hosts: Vec::new(),
            trusted_proxy_hops: None,
            strip_untrusted: true,
        }
    }
}

/// Parse a list of CIDR blocks, bare IPs, or `"*"` wildcards into deduplicated [`IpCidr`] entries.
pub fn parse_trusted_host_cidrs(hosts: &[String]) -> Vec<IpCidr> {
    let mut cidrs = Vec::new();
    let mut push_unique = |cidr: IpCidr| {
        if !cidrs.contains(&cidr) {
            cidrs.push(cidr);
        }
    };
    for raw in hosts {
        let trimmed = raw.trim();
        if trimmed.is_empty() {
            continue;
        }
        if trimmed == "*" {
            push_unique(IpCidr::new(IpAddr::V4(Ipv4Addr::UNSPECIFIED), 0));
            push_unique(IpCidr::new(IpAddr::V6(Ipv6Addr::UNSPECIFIED), 0));
        } else if let Some(cidr) = IpCidr::parse(trimmed) {
            push_unique(cidr);
        }
    }
    cidrs
}

/// Effective client socket address and TLS state after trusted-proxy header normalization.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ProxyForwardingOutcome {
    pub effective_peer: SocketAddr,
    pub effective_secure: bool,
}

/// Startup-compiled trusted-proxy forwarding policy.
#[derive(Debug, Clone)]
pub struct CompiledProxyHeaders {
    pub trusted: TrustedProxyConfig,
    pub identity_trusted: TrustedProxyConfig,
    pub trusted_proxy_hops: Option<usize>,
    pub strip_untrusted: bool,
}

impl CompiledProxyHeaders {
    /// Compile a [`ProxyHeadersOffloadConfig`] merged with any extra trusted CIDRs.
    ///
    /// Proxy identity header trust (`identity_trusted`) is populated strictly from
    /// `extra_trusted` (`ServerConfig.trusted_proxies`) so wildcard forwarding configs
    /// such as `trusted_hosts = ["*"]` cannot bypass IAP, XFCC, or mTLS stripping.
    pub fn from_config(
        cfg: &ProxyHeadersOffloadConfig,
        extra_trusted: &TrustedProxyConfig,
    ) -> Self {
        let mut trusted_cidrs = parse_trusted_host_cidrs(&cfg.trusted_hosts);
        for &cidr in &extra_trusted.trusted_cidrs {
            if !trusted_cidrs.contains(&cidr) {
                trusted_cidrs.push(cidr);
            }
        }
        Self {
            trusted: TrustedProxyConfig { trusted_cidrs },
            identity_trusted: extra_trusted.clone(),
            trusted_proxy_hops: cfg.trusted_proxy_hops,
            strip_untrusted: cfg.strip_untrusted,
        }
    }

    /// Strip untrusted proxy headers or resolve effective client IP, scheme, and host from a trusted proxy.
    pub fn apply(
        &self,
        headers: &mut HeaderMap,
        peer: SocketAddr,
        secure: bool,
    ) -> ProxyForwardingOutcome {
        let trusted = self.trusted.is_trusted(peer);
        let identity_trusted = self.identity_trusted.is_trusted(peer);
        if !headers.is_empty() {
            remove_proxy_headers(headers, !identity_trusted, !trusted && self.strip_untrusted);
            if identity_trusted {
                remove_derived_mtls_headers(headers);
            }
        }

        if !trusted {
            return ProxyForwardingOutcome {
                effective_peer: peer,
                effective_secure: secure,
            };
        }

        self.apply_forwarding(headers, peer, secure)
    }

    fn apply_forwarding(
        &self,
        headers: &mut HeaderMap,
        peer: SocketAddr,
        secure: bool,
    ) -> ProxyForwardingOutcome {
        if self.trusted_proxy_hops == Some(0) || headers.is_empty() {
            return ProxyForwardingOutcome {
                effective_peer: peer,
                effective_secure: secure,
            };
        }

        let max_skips = self.trusted_proxy_hops.map(|hops| hops.saturating_sub(1));
        let mut effective_peer = peer;
        let mut effective_secure = secure;

        let xff_entries = collect_csv_header_values(headers, &PROXY_HDR_X_FORWARDED_FOR);
        let forwarded_elements = if xff_entries.is_empty() {
            parse_rfc7239_forwarded_headers(headers)
        } else {
            Vec::new()
        };

        let mut forwarded_target_idx: Option<usize> = None;
        let skipped = if !xff_entries.is_empty() {
            let (resolved_ip, hops_skipped) =
                walk_forwarded_ip_chain(&xff_entries, &self.trusted, max_skips);
            if let Some(ip) = resolved_ip {
                effective_peer = SocketAddr::new(ip, 0);
            }
            hops_skipped
        } else if !forwarded_elements.is_empty() {
            let (for_indices, for_entries): (Vec<usize>, Vec<&str>) = forwarded_elements
                .iter()
                .enumerate()
                .filter_map(|(i, elem)| elem.for_param.as_deref().map(|v| (i, v)))
                .unzip();
            let (resolved_ip, hops_skipped) =
                walk_forwarded_ip_chain(&for_entries, &self.trusted, max_skips);
            if let Some(ip) = resolved_ip {
                effective_peer = SocketAddr::new(ip, 0);
            }
            forwarded_target_idx = if for_indices.is_empty() {
                forwarded_elements.len().checked_sub(1)
            } else {
                Some(for_indices[for_indices.len().saturating_sub(1 + hops_skipped)])
            };
            hops_skipped
        } else {
            0
        };

        let proto_host_skip = self
            .trusted_proxy_hops
            .map_or(0, |hops| skipped.min(hops.saturating_sub(1)));

        let xfp_entries = collect_csv_header_values(headers, &PROXY_HDR_X_FORWARDED_PROTO);
        let resolved_proto = if !xfp_entries.is_empty() {
            let idx = xfp_entries.len().saturating_sub(1 + proto_host_skip);
            Some(xfp_entries[idx])
        } else {
            resolve_forwarded_param(&forwarded_elements, forwarded_target_idx, |e| {
                e.proto.as_deref()
            })
        };
        if let Some(proto) = resolved_proto {
            if proto.eq_ignore_ascii_case("https") || proto.eq_ignore_ascii_case("wss") {
                effective_secure = true;
            } else if proto.eq_ignore_ascii_case("http") || proto.eq_ignore_ascii_case("ws") {
                effective_secure = false;
            }
        }

        let xfh_entries = collect_csv_header_values(headers, &PROXY_HDR_X_FORWARDED_HOST);
        let resolved_host = if !xfh_entries.is_empty() {
            let idx = xfh_entries.len().saturating_sub(1 + proto_host_skip);
            Some(xfh_entries[idx].to_owned())
        } else {
            resolve_forwarded_param(&forwarded_elements, forwarded_target_idx, |e| {
                e.host.as_deref()
            })
            .map(str::to_owned)
        };
        if let Some(host) = resolved_host {
            let trimmed = host.trim();
            if is_valid_forwarded_host(trimmed)
                && let Ok(val) = HeaderValue::from_str(trimmed)
            {
                headers.insert(http::header::HOST, val);
            }
        }

        ProxyForwardingOutcome {
            effective_peer,
            effective_secure,
        }
    }
}

/// Extracted X.509 client certificate identity attributes.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ClientIdentity {
    pub subject_cn: Option<String>,
    pub subject_alt_names: Vec<String>,
    pub sha256_fingerprint: String,
}

/// Extract X.509 subject Common Name (CN), Subject Alternative Names (dNSName / URI),
/// and lowercase hex SHA-256 fingerprint from a DER-encoded certificate.
pub fn extract_client_identity_from_der(der: &[u8]) -> Result<ClientIdentity, String> {
    let tbs =
        extract_tbs_certificate(der).ok_or_else(|| "invalid X.509 DER sequence".to_string())?;
    let sha256_fingerprint = sha256_hex(der);
    let (subject_cn, subject_alt_names) = match parse_tbs_subject_and_extensions(tbs) {
        Some((subject_body, extensions)) => (
            extract_der_common_name_from_subject(subject_body),
            extensions.map_or_else(Vec::new, extract_der_subject_alt_names_from_extensions),
        ),
        None => (None, Vec::new()),
    };

    Ok(ClientIdentity {
        subject_cn,
        subject_alt_names,
        sha256_fingerprint,
    })
}

const PROXY_HDR_IAP_JWT: HeaderName = HeaderName::from_static("x-goog-iap-jwt-assertion");
const PROXY_HDR_XFCC: HeaderName = HeaderName::from_static("x-forwarded-client-cert");
const PROXY_HDR_SUBJECT_DN: HeaderName = HeaderName::from_static("ssl-client-subject-dn");
const PROXY_HDR_SAN_URI: HeaderName = HeaderName::from_static("x-client-ssl-san-uri");
const PROXY_HDR_MTLS_SUBJECT: HeaderName = HeaderName::from_static("x-vertebra-mtls-subject");
const PROXY_HDR_MTLS_SHA256: HeaderName = HeaderName::from_static("x-vertebra-mtls-sha256");
static PROXY_IDENTITY_HEADERS: [HeaderName; 6] = [
    PROXY_HDR_IAP_JWT,
    PROXY_HDR_XFCC,
    PROXY_HDR_SUBJECT_DN,
    PROXY_HDR_SAN_URI,
    PROXY_HDR_MTLS_SUBJECT,
    PROXY_HDR_MTLS_SHA256,
];

const PROXY_HDR_X_FORWARDED_FOR: HeaderName = HeaderName::from_static("x-forwarded-for");
const PROXY_HDR_X_FORWARDED_PROTO: HeaderName = HeaderName::from_static("x-forwarded-proto");
const PROXY_HDR_X_FORWARDED_HOST: HeaderName = HeaderName::from_static("x-forwarded-host");
static PROXY_FORWARDING_HEADERS: [HeaderName; 4] = [
    PROXY_HDR_X_FORWARDED_FOR,
    PROXY_HDR_X_FORWARDED_PROTO,
    PROXY_HDR_X_FORWARDED_HOST,
    http::header::FORWARDED,
];

fn remove_proxy_headers(headers: &mut HeaderMap, identity: bool, forwarding: bool) {
    if !identity && !forwarding {
        return;
    }
    let mut mask = 0u16;
    for name in headers.keys() {
        if !matches!(name.as_str().as_bytes().first(), Some(b'x' | b's' | b'f')) {
            continue;
        }
        if identity && let Some(i) = PROXY_IDENTITY_HEADERS.iter().position(|key| key == name) {
            mask |= 1 << i;
        } else if forwarding
            && let Some(i) = PROXY_FORWARDING_HEADERS.iter().position(|key| key == name)
        {
            mask |= 1 << (PROXY_IDENTITY_HEADERS.len() + i);
        }
    }
    while mask != 0 {
        let i = mask.trailing_zeros() as usize;
        mask &= mask - 1;
        let name = PROXY_IDENTITY_HEADERS
            .get(i)
            .unwrap_or_else(|| &PROXY_FORWARDING_HEADERS[i - PROXY_IDENTITY_HEADERS.len()]);
        headers.remove(name);
    }
}

fn collect_csv_header_values<'a>(headers: &'a HeaderMap, name: &HeaderName) -> Vec<&'a str> {
    let mut out = Vec::new();
    for val in headers.get_all(name) {
        if let Ok(raw) = val.to_str() {
            for part in raw.split(',').map(str::trim).filter(|s| !s.is_empty()) {
                out.push(part);
            }
        }
    }
    out
}

#[derive(Debug, Default)]
struct ForwardedElement {
    for_param: Option<String>,
    proto: Option<String>,
    host: Option<String>,
}

fn parse_rfc7239_forwarded_headers(headers: &HeaderMap) -> Vec<ForwardedElement> {
    let mut out = Vec::new();
    for val in headers.get_all(http::header::FORWARDED) {
        let Ok(raw) = val.to_str() else {
            continue;
        };
        let Some(elements) = split_xfcc_unquoted(raw, ',') else {
            continue;
        };
        for elem_raw in elements {
            let trimmed = elem_raw.trim();
            if trimmed.is_empty() {
                continue;
            }
            let Some(pairs) = split_xfcc_unquoted(trimmed, ';') else {
                continue;
            };
            let mut elem = ForwardedElement::default();
            let mut valid = true;
            for pair in pairs {
                let pair = pair.trim();
                if pair.is_empty() {
                    continue;
                }
                let Some((k, v)) = pair.split_once('=') else {
                    continue;
                };
                let Some(unquoted) = unquote_xfcc_value(v) else {
                    valid = false;
                    break;
                };
                let key = k.trim();
                if key.eq_ignore_ascii_case("for") {
                    elem.for_param = Some(unquoted);
                } else if key.eq_ignore_ascii_case("proto") {
                    elem.proto = Some(unquoted);
                } else if key.eq_ignore_ascii_case("host") {
                    elem.host = Some(unquoted);
                }
            }
            if valid {
                out.push(elem);
            }
        }
    }
    out
}

fn resolve_forwarded_param<'a, F>(
    elements: &'a [ForwardedElement],
    target_idx: Option<usize>,
    extract: F,
) -> Option<&'a str>
where
    F: Fn(&'a ForwardedElement) -> Option<&'a str>,
{
    let idx = target_idx?;
    elements.get(idx).and_then(extract)
}

fn parse_forwarded_ip(raw: &str) -> Option<IpAddr> {
    let trimmed = raw.trim().trim_matches('"').trim();
    if trimmed.is_empty() {
        return None;
    }
    if let Some(rest) = trimmed.strip_prefix('[') {
        let end = rest.find(']')?;
        let ip_str = &rest[..end];
        let after = &rest[end + 1..];
        if !after.is_empty() {
            let port_part = after.strip_prefix(':')?;
            if port_part.is_empty() || !port_part.bytes().all(|b| b.is_ascii_digit()) {
                return None;
            }
        }
        return ip_str.parse::<Ipv6Addr>().ok().map(IpAddr::V6);
    }
    if let Ok(ip) = trimmed.parse::<IpAddr>() {
        return Some(ip);
    }
    if let Ok(sa) = trimmed.parse::<SocketAddr>() {
        return Some(sa.ip());
    }
    None
}

fn walk_forwarded_ip_chain(
    entries: &[&str],
    trusted: &TrustedProxyConfig,
    max_skips: Option<usize>,
) -> (Option<IpAddr>, usize) {
    if entries.is_empty() {
        return (None, 0);
    }
    let mut idx = entries.len() - 1;
    let Some(mut current) = parse_forwarded_ip(entries[idx]) else {
        return (None, 0);
    };
    let mut skipped = 0usize;

    while idx > 0 && trusted.is_trusted_ip(current) && max_skips.is_none_or(|limit| skipped < limit)
    {
        let Some(prev_ip) = parse_forwarded_ip(entries[idx - 1]) else {
            break;
        };
        current = prev_ip;
        skipped += 1;
        idx -= 1;
    }

    (Some(current), skipped)
}

fn is_valid_forwarded_host(host: &str) -> bool {
    host.len() <= 1024 && crate::config::is_valid_host_header(host)
}

fn remove_derived_mtls_headers(headers: &mut HeaderMap) {
    headers.remove(&PROXY_HDR_MTLS_SUBJECT);
    headers.remove(&PROXY_HDR_SAN_URI);
    headers.remove(&PROXY_HDR_MTLS_SHA256);
}

fn escape_rfc4514_value(raw: &str) -> String {
    let mut out = String::with_capacity(raw.len());
    let len = raw.len();
    for (idx, ch) in raw.char_indices() {
        let is_leading = idx == 0 && matches!(ch, ' ' | '#');
        let is_trailing = idx + ch.len_utf8() == len && ch == ' ';
        let is_special = matches!(ch, ',' | '+' | '"' | '\\' | '<' | '>' | ';' | '=');
        if is_leading || is_trailing || is_special {
            out.push('\\');
        }
        out.push(ch);
    }
    out
}

/// Inject verified mTLS client certificate identity attributes into request headers.
///
/// Removes any pre-existing `x-vertebra-mtls-subject`, `x-client-ssl-san-uri`, and
/// `x-vertebra-mtls-sha256` headers first so peer TLS identity always supersedes
/// client-supplied values.
pub fn inject_verified_client_identity_headers(headers: &mut HeaderMap, identity: &ClientIdentity) {
    remove_derived_mtls_headers(headers);

    if let Some(cn) = identity.subject_cn.as_deref()
        && !cn.is_empty()
    {
        let formatted = format!("CN={}", escape_rfc4514_value(cn));
        if let Ok(val) = HeaderValue::from_str(&formatted) {
            headers.insert(PROXY_HDR_MTLS_SUBJECT, val);
        }
    }

    let uri_sans: Vec<&str> = identity
        .subject_alt_names
        .iter()
        .map(String::as_str)
        .filter(|san| san.contains("://"))
        .collect();
    if !uri_sans.is_empty() {
        let joined = uri_sans.join(",");
        if let Ok(val) = HeaderValue::from_str(&joined) {
            headers.insert(PROXY_HDR_SAN_URI, val);
        }
    }

    if !identity.sha256_fingerprint.is_empty()
        && let Ok(val) = HeaderValue::from_str(&identity.sha256_fingerprint)
    {
        headers.insert(PROXY_HDR_MTLS_SHA256, val);
    }
}

/// Strip untrusted proxy headers, inject trusted XFCC identity headers, and resolve effective
/// client forwarding metadata in a single header-stripping pass.
pub fn apply_ingress_proxy_headers(
    headers: &mut HeaderMap,
    raw_tcp_peer: SocketAddr,
    secure: bool,
    trusted_proxies: &TrustedProxyConfig,
    proxy_headers: Option<&CompiledProxyHeaders>,
) -> ProxyForwardingOutcome {
    if let Some(ph) = proxy_headers {
        let identity_trusted = ph.identity_trusted.is_trusted(raw_tcp_peer);
        let forwarding_trusted = ph.trusted.is_trusted(raw_tcp_peer);
        if !headers.is_empty() {
            remove_proxy_headers(
                headers,
                !identity_trusted,
                !forwarding_trusted && ph.strip_untrusted,
            );
            if identity_trusted {
                remove_derived_mtls_headers(headers);
            }
        }
        if identity_trusted {
            inject_xfcc_from_headers(headers);
        }
        if forwarding_trusted {
            return ph.apply_forwarding(headers, raw_tcp_peer, secure);
        }
        return ProxyForwardingOutcome {
            effective_peer: raw_tcp_peer,
            effective_secure: secure,
        };
    }

    if trusted_proxies.is_trusted(raw_tcp_peer) {
        if !headers.is_empty() {
            remove_derived_mtls_headers(headers);
            inject_xfcc_from_headers(headers);
        }
    } else if !headers.is_empty() {
        remove_proxy_headers(headers, true, !trusted_proxies.trusted_cidrs.is_empty());
    }

    ProxyForwardingOutcome {
        effective_peer: raw_tcp_peer,
        effective_secure: secure,
    }
}

fn inject_xfcc_from_headers(headers: &mut HeaderMap) {
    let mut xfcc_raw: Option<&str> = None;
    for value in headers.get_all(&PROXY_HDR_XFCC) {
        if let Ok(raw) = value.to_str() {
            let trimmed = raw.trim();
            if !trimmed.is_empty() {
                xfcc_raw = Some(trimmed);
            }
        }
    }
    let Some(xfcc_raw) = xfcc_raw else {
        return;
    };
    let (subject, uri, hash) = parse_xfcc_fields(xfcc_raw);
    inject_xfcc_fields(headers, subject.as_deref(), uri.as_deref(), hash.as_deref());
}

fn inject_xfcc_fields(
    headers: &mut HeaderMap,
    subject: Option<&str>,
    uri: Option<&str>,
    hash: Option<&str>,
) {
    if let Some(subject) = subject
        && !subject.is_empty()
        && let Ok(val) = HeaderValue::from_str(subject)
    {
        headers.insert(PROXY_HDR_MTLS_SUBJECT, val);
    }

    if let Some(uri) = uri
        && !uri.is_empty()
        && let Ok(val) = HeaderValue::from_str(uri)
    {
        headers.insert(PROXY_HDR_SAN_URI, val);
    }

    if let Some(hash) = hash
        && !hash.is_empty()
        && let Ok(val) = HeaderValue::from_str(hash)
    {
        headers.insert(PROXY_HDR_MTLS_SHA256, val);
    }
}

fn split_xfcc_unquoted(input: &str, delimiter: char) -> Option<Vec<&str>> {
    let mut parts = Vec::new();
    let mut in_quotes = false;
    let mut escaped = false;
    let mut start = 0;

    for (idx, ch) in input.char_indices() {
        if escaped {
            escaped = false;
            continue;
        }
        if in_quotes {
            match ch {
                '\\' => escaped = true,
                '"' => in_quotes = false,
                _ => {}
            }
        } else if ch == '"' {
            in_quotes = true;
        } else if ch == delimiter {
            parts.push(&input[start..idx]);
            start = idx + ch.len_utf8();
        }
    }

    if in_quotes || escaped {
        return None;
    }
    parts.push(&input[start..]);
    Some(parts)
}

fn unquote_xfcc_value(raw: &str) -> Option<String> {
    let trimmed = raw.trim();
    if let Some(inner) = trimmed.strip_prefix('"') {
        let inner = inner.strip_suffix('"')?;
        let mut out = String::with_capacity(inner.len());
        let mut chars = inner.chars();
        while let Some(ch) = chars.next() {
            if ch == '\\' {
                let next = chars.next()?;
                out.push(next);
            } else if ch == '"' {
                return None;
            } else {
                out.push(ch);
            }
        }
        Some(out)
    } else if trimmed.contains('"') {
        None
    } else {
        Some(trimmed.to_string())
    }
}

fn parse_xfcc_fields(raw: &str) -> (Option<String>, Option<String>, Option<String>) {
    let Some(elements) = split_xfcc_unquoted(raw, ',') else {
        return (None, None, None);
    };
    let Some(last_element) = elements.into_iter().map(str::trim).rfind(|e| !e.is_empty()) else {
        return (None, None, None);
    };
    let Some(pairs) = split_xfcc_unquoted(last_element, ';') else {
        return (None, None, None);
    };

    let mut subject = None;
    let mut uri = None;
    let mut hash = None;

    for pair in pairs {
        let pair = pair.trim();
        if pair.is_empty() {
            continue;
        }
        let Some((key, val)) = pair.split_once('=') else {
            continue;
        };
        let key = key.trim();
        let Some(unquoted) = unquote_xfcc_value(val) else {
            return (None, None, None);
        };
        if key.eq_ignore_ascii_case("Subject") {
            subject = Some(unquoted);
        } else if key.eq_ignore_ascii_case("URI") {
            uri = Some(unquoted);
        } else if key.eq_ignore_ascii_case("Hash") {
            hash = Some(unquoted);
        }
    }
    (subject, uri, hash)
}

fn read_der_tlv(input: &[u8]) -> Option<(u8, &[u8], &[u8])> {
    if input.len() < 2 {
        return None;
    }
    let tag = input[0];
    if (tag & 0x1F) == 0x1F {
        return None;
    }
    let first_len = input[1];
    let (len, header_len) = if (first_len & 0x80) == 0 {
        (first_len as usize, 2usize)
    } else {
        let num_bytes = (first_len & 0x7F) as usize;
        if num_bytes == 0 || num_bytes > 4 || input.len() < 2 + num_bytes {
            return None;
        }
        if input[2] == 0 {
            return None;
        }
        let mut acc: usize = 0;
        for &b in &input[2..2 + num_bytes] {
            acc = (acc << 8) | (b as usize);
        }
        if acc < 128 {
            return None;
        }
        (acc, 2 + num_bytes)
    };
    let end = header_len.checked_add(len)?;
    if end > input.len() {
        return None;
    }
    Some((tag, &input[header_len..end], &input[end..]))
}

fn extract_tbs_certificate(der: &[u8]) -> Option<&[u8]> {
    let (cert_tag, cert_body, cert_tail) = read_der_tlv(der)?;
    if cert_tag != 0x30 || !cert_tail.is_empty() {
        return None;
    }
    let (tbs_tag, tbs_body, _) = read_der_tlv(cert_body)?;
    (tbs_tag == 0x30).then_some(tbs_body)
}

fn parse_tbs_subject_and_extensions(tbs: &[u8]) -> Option<(&[u8], Option<&[u8]>)> {
    let (first_tag, _, first_rest) = read_der_tlv(tbs)?;
    let mut cur = if first_tag == 0xA0 { first_rest } else { tbs };

    let (serial_tag, _, rest) = read_der_tlv(cur)?;
    if serial_tag != 0x02 {
        return None;
    }
    cur = rest;

    let (sig_tag, _, rest) = read_der_tlv(cur)?;
    if sig_tag != 0x30 {
        return None;
    }
    cur = rest;

    let (issuer_tag, _, rest) = read_der_tlv(cur)?;
    if issuer_tag != 0x30 {
        return None;
    }
    cur = rest;

    let (validity_tag, _, rest) = read_der_tlv(cur)?;
    if validity_tag != 0x30 {
        return None;
    }
    cur = rest;

    let (subject_tag, subject_body, rest) = read_der_tlv(cur)?;
    if subject_tag != 0x30 {
        return None;
    }
    cur = rest;

    let (spki_tag, _, rest) = read_der_tlv(cur)?;
    if spki_tag != 0x30 {
        return None;
    }
    cur = rest;

    let mut extensions = None;
    while !cur.is_empty() {
        let (tag, val, rest) = read_der_tlv(cur)?;
        match tag {
            0x81 | 0x82 => {}
            0xA3 => {
                let (ext_seq_tag, ext_seq_body, ext_tail) = read_der_tlv(val)?;
                if ext_seq_tag != 0x30 || !ext_tail.is_empty() {
                    return None;
                }
                extensions = Some(ext_seq_body);
            }
            _ => return None,
        }
        cur = rest;
    }

    Some((subject_body, extensions))
}

fn extract_der_common_name_from_subject(mut subject_cur: &[u8]) -> Option<String> {
    const OID_COMMON_NAME_VAL: [u8; 3] = [0x55, 0x04, 0x03];
    let mut last_cn = None;

    while !subject_cur.is_empty() {
        let (rdn_tag, mut rdn_cur, next_subject) = read_der_tlv(subject_cur)?;
        if rdn_tag != 0x31 {
            return None;
        }
        while !rdn_cur.is_empty() {
            let (atv_tag, atv_body, next_rdn) = read_der_tlv(rdn_cur)?;
            if atv_tag != 0x30 {
                return None;
            }
            let (oid_tag, oid_val, atv_rest) = read_der_tlv(atv_body)?;
            if oid_tag != 0x06 {
                return None;
            }
            let (val_tag, val_bytes, atv_tail) = read_der_tlv(atv_rest)?;
            if !atv_tail.is_empty() {
                return None;
            }
            if oid_val == OID_COMMON_NAME_VAL
                && matches!(val_tag, 0x0C | 0x13 | 0x16)
                && let Ok(cn) = std::str::from_utf8(val_bytes)
            {
                last_cn = Some(cn.to_string());
            }
            rdn_cur = next_rdn;
        }
        subject_cur = next_subject;
    }

    last_cn
}

fn extract_der_subject_alt_names_from_extensions(mut exts_cur: &[u8]) -> Vec<String> {
    const OID_SUBJECT_ALT_NAME_VAL: [u8; 3] = [0x55, 0x1D, 0x11];
    let mut sans = Vec::new();

    while !exts_cur.is_empty() {
        let Some((ext_tag, ext_body, next_exts)) = read_der_tlv(exts_cur) else {
            return Vec::new();
        };
        if ext_tag != 0x30 {
            return Vec::new();
        }
        let Some((oid_tag, oid_val, mut ext_rest)) = read_der_tlv(ext_body) else {
            return Vec::new();
        };
        if oid_tag != 0x06 {
            return Vec::new();
        }
        if oid_val == OID_SUBJECT_ALT_NAME_VAL {
            let Some((mut next_tag, mut next_val, mut tail)) = read_der_tlv(ext_rest) else {
                return Vec::new();
            };
            if next_tag == 0x01 {
                ext_rest = tail;
                let Some((t, v, rest)) = read_der_tlv(ext_rest) else {
                    return Vec::new();
                };
                next_tag = t;
                next_val = v;
                tail = rest;
            }
            if next_tag != 0x04 || !tail.is_empty() {
                return Vec::new();
            }
            let Some((gn_seq_tag, mut gn_cur, gn_tail)) = read_der_tlv(next_val) else {
                return Vec::new();
            };
            if gn_seq_tag != 0x30 || !gn_tail.is_empty() {
                return Vec::new();
            }
            while !gn_cur.is_empty() {
                let Some((gn_tag, gn_val, next_gn)) = read_der_tlv(gn_cur) else {
                    return Vec::new();
                };
                if (gn_tag == 0x82 || gn_tag == 0x86)
                    && !gn_val.is_empty()
                    && let Ok(s) = std::str::from_utf8(gn_val)
                    && s.bytes().all(|b| b.is_ascii_graphic())
                {
                    sans.push(s.to_string());
                }
                gn_cur = next_gn;
            }
            break;
        }
        exts_cur = next_exts;
    }

    sans
}

#[cfg(feature = "tls")]
mod rustls_acceptor {
    use std::sync::Arc;

    use rustls::RootCertStore;
    use rustls::ServerConfig as RustlsServerConfig;
    use rustls::crypto::CryptoProvider;
    use rustls::server::WebPkiClientVerifier;
    use tokio::net::TcpStream;
    use tokio_rustls::server::TlsStream;
    use vertebra_core::tls::{TlsProfile, parse_pem_certs, parse_pem_private_key};

    use super::{ClientAuthMode, ClientIdentity, extract_client_identity_from_der};
    use crate::config::TlsConfig;

    /// Wraps a `tokio_rustls::TlsAcceptor` with ALPN (`h2`, `http/1.1`), the configured
    /// `TlsProfile`, and optional mTLS verification.
    #[derive(Clone)]
    pub struct TlsAcceptor {
        inner: tokio_rustls::TlsAcceptor,
        rustls_config: Arc<RustlsServerConfig>,
    }

    impl TlsAcceptor {
        /// Build a `TlsAcceptor` from `TlsConfig`, configuring `WebPkiClientVerifier` when mTLS is enabled.
        ///
        /// Uses `cfg.alpn_protocols` when set, defaulting to `["h2", "http/1.1"]`.
        /// `TlsProfile::Compatible` uses the process-default `CryptoProvider` with the `rustls`
        /// default protocol versions. `TlsProfile::Strict` uses the provider and protocol
        /// versions returned by `TlsProfile`, for every mTLS mode.
        pub fn from_config(
            cfg: &TlsConfig,
        ) -> Result<Self, Box<dyn std::error::Error + Send + Sync>> {
            let alpn = cfg
                .alpn_protocols
                .clone()
                .unwrap_or_else(|| vec![b"h2".to_vec(), b"http/1.1".to_vec()]);
            Self::from_config_with_alpn(cfg, alpn)
        }

        /// Build a `TlsAcceptor` from `TlsConfig` with an explicit ALPN protocol list
        /// (for example empty `vec![]`, `vec![b"h2".to_vec()]`, or `vec![b"postgresql".to_vec()]`).
        pub fn from_config_with_alpn(
            cfg: &TlsConfig,
            alpn_protocols: Vec<Vec<u8>>,
        ) -> Result<Self, Box<dyn std::error::Error + Send + Sync>> {
            let _ = rustls::crypto::aws_lc_rs::default_provider().install_default();
            let cert_pem = std::fs::read(&cfg.cert_path)?;
            let key_pem = std::fs::read(&cfg.key_path)?;

            let certs = parse_pem_certs(&cert_pem)?;
            if certs.is_empty() {
                return Err("no certificates found in cert file".into());
            }
            let key = parse_pem_private_key(&key_pem)?.ok_or("no private key found in key file")?;

            let provider = match cfg.profile {
                TlsProfile::Compatible => CryptoProvider::get_default()
                    .cloned()
                    .ok_or("no process-default rustls CryptoProvider is installed")?,
                TlsProfile::Strict => Arc::new(cfg.profile.crypto_provider()),
            };
            let builder = RustlsServerConfig::builder_with_provider(Arc::clone(&provider))
                .with_protocol_versions(cfg.profile.protocol_versions())?;

            let mut tls_config = match cfg.mtls.mode {
                ClientAuthMode::None => {
                    builder.with_no_client_auth().with_single_cert(certs, key)?
                }
                ClientAuthMode::Optional | ClientAuthMode::Required => {
                    let ca_path = cfg.mtls.client_ca_path.as_ref().ok_or(
                        "client_ca_path is required when mTLS mode is Optional or Required",
                    )?;
                    let ca_pem = std::fs::read(ca_path)?;
                    let ca_certs = parse_pem_certs(&ca_pem)?;
                    if ca_certs.is_empty() {
                        return Err("no CA certificates found in client_ca_path".into());
                    }
                    let mut roots = RootCertStore::empty();
                    for cert in ca_certs {
                        roots.add(cert)?;
                    }
                    let verifier_builder =
                        WebPkiClientVerifier::builder_with_provider(Arc::new(roots), provider);
                    let verifier = if cfg.mtls.mode == ClientAuthMode::Optional {
                        verifier_builder.allow_unauthenticated().build()?
                    } else {
                        verifier_builder.build()?
                    };
                    builder
                        .with_client_cert_verifier(verifier)
                        .with_single_cert(certs, key)?
                }
            };

            tls_config.alpn_protocols = alpn_protocols;
            let arc_cfg = Arc::new(tls_config);
            let acceptor = tokio_rustls::TlsAcceptor::from(Arc::clone(&arc_cfg));
            Ok(Self {
                inner: acceptor,
                rustls_config: arc_cfg,
            })
        }

        /// Return the underlying `rustls::ServerConfig` for reuse by HTTP/3 QUIC endpoints.
        pub fn rustls_config(&self) -> Arc<RustlsServerConfig> {
            Arc::clone(&self.rustls_config)
        }

        /// Perform the TLS handshake on an accepted TCP stream.
        pub async fn accept(
            &self,
            stream: TcpStream,
        ) -> Result<TlsStream<TcpStream>, std::io::Error> {
            self.inner.accept(stream).await
        }

        /// Extract `ClientIdentity` from the peer certificate chain of an established `TlsStream`.
        pub fn peer_identity(stream: &TlsStream<TcpStream>) -> Option<ClientIdentity> {
            let (_, conn) = stream.get_ref();
            let certs = conn.peer_certificates()?;
            let leaf = certs.first()?;
            extract_client_identity_from_der(leaf.as_ref()).ok()
        }
    }
}

#[cfg(feature = "tls")]
pub use rustls_acceptor::TlsAcceptor;

#[cfg(test)]
mod tests {
    use super::*;
    use std::net::{Ipv4Addr, Ipv6Addr};

    fn der_tlv(tag: u8, body: &[u8]) -> Vec<u8> {
        let mut out = vec![tag];
        let len = body.len();
        if len < 128 {
            out.push(len as u8);
        } else if len <= 0xFF {
            out.push(0x81);
            out.push(len as u8);
        } else if len <= 0xFFFF {
            out.push(0x82);
            out.extend_from_slice(&(len as u16).to_be_bytes());
        } else {
            out.push(0x84);
            out.extend_from_slice(&(len as u32).to_be_bytes());
        }
        out.extend_from_slice(body);
        out
    }

    fn der_rdn_cn(cn: &str) -> Vec<u8> {
        let oid = der_tlv(0x06, &[0x55, 0x04, 0x03]);
        let val = der_tlv(0x0C, cn.as_bytes());
        let mut atv = oid;
        atv.extend_from_slice(&val);
        der_tlv(0x31, &der_tlv(0x30, &atv))
    }

    fn build_synthetic_cert(
        issuer_cn: Option<&str>,
        subject_cn: Option<&str>,
        extensions: &[Vec<u8>],
    ) -> Vec<u8> {
        let mut tbs = Vec::new();
        tbs.extend_from_slice(&der_tlv(0xA0, &der_tlv(0x02, &[0x02])));
        tbs.extend_from_slice(&der_tlv(0x02, &[0x01]));
        tbs.extend_from_slice(&der_tlv(0x30, &der_tlv(0x06, &[0x2A, 0x86, 0x48])));
        let issuer_body = issuer_cn.map(der_rdn_cn).unwrap_or_default();
        tbs.extend_from_slice(&der_tlv(0x30, &issuer_body));
        tbs.extend_from_slice(&der_tlv(0x30, &[]));
        let subject_body = subject_cn.map(der_rdn_cn).unwrap_or_default();
        tbs.extend_from_slice(&der_tlv(0x30, &subject_body));
        tbs.extend_from_slice(&der_tlv(0x30, &[]));
        if !extensions.is_empty() {
            let mut exts_body = Vec::new();
            for ext in extensions {
                exts_body.extend_from_slice(ext);
            }
            tbs.extend_from_slice(&der_tlv(0xA3, &der_tlv(0x30, &exts_body)));
        }
        let mut cert_body = der_tlv(0x30, &tbs);
        cert_body.extend_from_slice(&der_tlv(0x30, &[]));
        cert_body.extend_from_slice(&der_tlv(0x03, &[0x00]));
        der_tlv(0x30, &cert_body)
    }

    fn der_extension(oid: &[u8], critical: bool, value: &[u8]) -> Vec<u8> {
        let mut body = der_tlv(0x06, oid);
        if critical {
            body.extend_from_slice(&der_tlv(0x01, &[0xFF]));
        }
        body.extend_from_slice(&der_tlv(0x04, value));
        der_tlv(0x30, &body)
    }

    #[test]
    fn der_parser_ignores_issuer_cn_and_non_san_extension_uris() {
        let crl_dp_uri = der_tlv(0x86, b"http://crl.example.test/root.crl");
        let crl_dp_ext = der_extension(&[0x55, 0x1D, 0x1F], false, &der_tlv(0x30, &crl_dp_uri));
        let aia_uri = der_tlv(0x86, b"http://ocsp.example.test/ca");
        let aia_ext = der_extension(
            &[0x2B, 0x06, 0x01, 0x05, 0x05, 0x07, 0x01, 0x01],
            false,
            &der_tlv(0x30, &aia_uri),
        );

        let cert_without_subject_cn = build_synthetic_cert(
            Some("Issuer CA CN"),
            None,
            &[crl_dp_ext.clone(), aia_ext.clone()],
        );
        let id = extract_client_identity_from_der(&cert_without_subject_cn).expect("valid DER");
        assert_eq!(id.subject_cn, None);
        assert!(id.subject_alt_names.is_empty());

        let long_dns = format!("{}.service.internal.example", "a".repeat(130));
        let mut gn_body = der_tlv(0x82, long_dns.as_bytes());
        gn_body.extend_from_slice(&der_tlv(0x86, b"spiffe://mesh.example/ns/prod/sa/api"));
        let san_ext = der_extension(&[0x55, 0x1D, 0x11], true, &der_tlv(0x30, &gn_body));

        let cert_with_san = build_synthetic_cert(
            Some("Issuer CA CN"),
            Some("leaf-service"),
            &[san_ext, crl_dp_ext, aia_ext],
        );
        let id2 = extract_client_identity_from_der(&cert_with_san).expect("valid DER");
        assert_eq!(id2.subject_cn.as_deref(), Some("leaf-service"));
        assert_eq!(
            id2.subject_alt_names,
            vec![long_dns, "spiffe://mesh.example/ns/prod/sa/api".to_string()]
        );
    }

    #[test]
    fn ip_cidr_matches_ipv4_mapped_ipv6_and_parses_cidrs() {
        let v4_cidr = IpCidr::parse("10.0.0.0/8").expect("v4 cidr");
        assert!(v4_cidr.contains(IpAddr::V4(Ipv4Addr::new(10, 1, 2, 3))));
        assert!(v4_cidr.contains(IpAddr::V6(Ipv4Addr::new(10, 1, 2, 3).to_ipv6_mapped())));
        assert!(!v4_cidr.contains(IpAddr::V6(Ipv4Addr::new(192, 168, 1, 1).to_ipv6_mapped())));

        let bare_v4 = IpCidr::parse("127.0.0.1").expect("bare v4");
        assert_eq!(bare_v4.prefix_len, 32);
        assert!(bare_v4.contains(IpAddr::V6("::ffff:127.0.0.1".parse::<Ipv6Addr>().unwrap())));

        assert!(IpCidr::parse("10.0.0.0/33").is_none());
        assert!(IpCidr::parse("::1/129").is_none());
    }

    #[test]
    fn parse_xfcc_handles_quotes_escapes_and_multi_hop_elements() {
        let raw = r#"By=spiffe://spoof/a;URI=spiffe://spoof/client, By=spiffe://mesh/proxy;Subject="CN=svc;OU=\"a,b\"";Hash=deadbeef;URI="spiffe://mesh/caller""#;
        let (subj, uri, hash) = parse_xfcc_fields(raw);
        assert_eq!(subj.as_deref(), Some(r#"CN=svc;OU="a,b""#));
        assert_eq!(uri.as_deref(), Some("spiffe://mesh/caller"));
        assert_eq!(hash.as_deref(), Some("deadbeef"));

        let quoted_injection = r#"Subject="CN=ok;URI=spiffe://evil";Hash=1234"#;
        let (subj2, uri2, hash2) = parse_xfcc_fields(quoted_injection);
        assert_eq!(subj2.as_deref(), Some("CN=ok;URI=spiffe://evil"));
        assert_eq!(uri2, None);
        assert_eq!(hash2.as_deref(), Some("1234"));

        assert_eq!(
            parse_xfcc_fields(r#"Subject="unterminated"#),
            (None, None, None)
        );
    }

    #[test]
    fn untrusted_peer_strips_all_proxy_identity_headers() {
        let mut headers = HeaderMap::new();
        for name in [
            "x-goog-iap-jwt-assertion",
            "x-forwarded-client-cert",
            "ssl-client-subject-dn",
            "x-client-ssl-san-uri",
            "x-vertebra-mtls-subject",
        ] {
            headers.insert(name, http::HeaderValue::from_static("spoofed"));
        }
        headers.insert(
            http::header::AUTHORIZATION,
            http::HeaderValue::from_static("Bearer ok"),
        );
        let peer = SocketAddr::new(IpAddr::V4(Ipv4Addr::new(203, 0, 113, 9)), 443);
        let outcome = apply_ingress_proxy_headers(
            &mut headers,
            peer,
            false,
            &TrustedProxyConfig::default(),
            None,
        );
        assert_eq!(outcome.effective_peer, peer);
        assert!(!outcome.effective_secure);
        assert_eq!(headers[http::header::AUTHORIZATION], "Bearer ok");
        for name in [
            "x-goog-iap-jwt-assertion",
            "x-forwarded-client-cert",
            "ssl-client-subject-dn",
            "x-client-ssl-san-uri",
            "x-vertebra-mtls-subject",
        ] {
            assert!(!headers.contains_key(name), "expected {name} removed");
        }
    }

    #[test]
    fn unconfigured_proxy_strips_only_identity_headers() {
        let mut headers = HeaderMap::new();
        for name in PROXY_IDENTITY_HEADERS
            .iter()
            .chain(&PROXY_FORWARDING_HEADERS)
        {
            headers.append(name, http::HeaderValue::from_static("one"));
            headers.append(name, http::HeaderValue::from_static("two"));
        }
        apply_ingress_proxy_headers(
            &mut headers,
            "192.0.2.1:8080".parse().unwrap(),
            false,
            &TrustedProxyConfig {
                trusted_cidrs: Vec::new(),
            },
            None,
        );
        for name in &PROXY_IDENTITY_HEADERS {
            assert!(!headers.contains_key(name));
        }
        for name in &PROXY_FORWARDING_HEADERS {
            assert_eq!(headers.get_all(name).iter().count(), 2);
        }
    }

    #[test]
    fn strip_untrusted_proxy_headers_removes_all_proxy_headers_for_untrusted_peer() {
        let mut headers = HeaderMap::new();
        for name in [
            &PROXY_HDR_IAP_JWT,
            &PROXY_HDR_XFCC,
            &PROXY_HDR_SUBJECT_DN,
            &PROXY_HDR_SAN_URI,
            &PROXY_HDR_MTLS_SUBJECT,
        ] {
            headers.append(name, http::HeaderValue::from_static("spoofed-1"));
            headers.append(name, http::HeaderValue::from_static("spoofed-2"));
        }
        headers.insert(
            http::header::AUTHORIZATION,
            http::HeaderValue::from_static("Bearer keep-me"),
        );
        headers.insert(
            HeaderName::from_static("x-request-id"),
            http::HeaderValue::from_static("req-42"),
        );

        let untrusted = SocketAddr::new(IpAddr::V4(Ipv4Addr::new(198, 51, 100, 7)), 443);
        let cfg = TrustedProxyConfig {
            trusted_cidrs: vec![IpCidr::parse("10.0.0.0/8").unwrap()],
        };
        apply_ingress_proxy_headers(&mut headers, untrusted, false, &cfg, None);

        for name in [
            &PROXY_HDR_IAP_JWT,
            &PROXY_HDR_XFCC,
            &PROXY_HDR_SUBJECT_DN,
            &PROXY_HDR_SAN_URI,
            &PROXY_HDR_MTLS_SUBJECT,
        ] {
            assert!(!headers.contains_key(name), "expected {name} removed");
        }
        assert_eq!(headers[http::header::AUTHORIZATION], "Bearer keep-me");
        assert_eq!(headers["x-request-id"], "req-42");

        let mut empty = HeaderMap::new();
        apply_ingress_proxy_headers(&mut empty, untrusted, false, &cfg, None);
        assert!(empty.is_empty());
    }

    #[test]
    fn strip_untrusted_proxy_headers_preserves_headers_for_trusted_peer() {
        let cfg = TrustedProxyConfig {
            trusted_cidrs: vec![
                IpCidr::parse("10.0.0.0/8").unwrap(),
                IpCidr::parse("fd00::/8").unwrap(),
            ],
        };

        for trusted_peer in [
            SocketAddr::new(IpAddr::V4(Ipv4Addr::new(10, 4, 5, 6)), 8443),
            SocketAddr::new(
                IpAddr::V6(Ipv4Addr::new(10, 4, 5, 6).to_ipv6_mapped()),
                8443,
            ),
            SocketAddr::new(IpAddr::V6("fd00::1".parse::<Ipv6Addr>().unwrap()), 8443),
        ] {
            let mut headers = HeaderMap::new();
            for name in [
                &PROXY_HDR_IAP_JWT,
                &PROXY_HDR_XFCC,
                &PROXY_HDR_SUBJECT_DN,
                &PROXY_HDR_SAN_URI,
                &PROXY_HDR_MTLS_SUBJECT,
                &PROXY_HDR_MTLS_SHA256,
            ] {
                headers.insert(name, http::HeaderValue::from_static("verified"));
            }
            apply_ingress_proxy_headers(&mut headers, trusted_peer, false, &cfg, None);
            for name in [&PROXY_HDR_IAP_JWT, &PROXY_HDR_XFCC, &PROXY_HDR_SUBJECT_DN] {
                assert_eq!(
                    headers.get(name).and_then(|v| v.to_str().ok()),
                    Some("verified"),
                    "expected {name} preserved for trusted peer {trusted_peer}"
                );
            }
            for derived in [
                &PROXY_HDR_SAN_URI,
                &PROXY_HDR_MTLS_SUBJECT,
                &PROXY_HDR_MTLS_SHA256,
            ] {
                assert!(
                    !headers.contains_key(derived),
                    "derived mTLS header {derived} must be stripped when not parsed from XFCC"
                );
            }
        }
    }

    #[test]
    fn xfcc_uses_last_non_empty_header_and_strips_spoofed_derived_headers() {
        let cfg = TrustedProxyConfig {
            trusted_cidrs: vec![IpCidr::parse("10.0.0.0/8").unwrap()],
        };
        let trusted_peer: SocketAddr = "10.0.0.5:443".parse().unwrap();
        let mut headers = HeaderMap::new();
        headers.insert(
            &PROXY_HDR_MTLS_SUBJECT,
            HeaderValue::from_static("CN=spoofed-client"),
        );
        headers.insert(&PROXY_HDR_MTLS_SHA256, HeaderValue::from_static("deadbeef"));
        headers.insert(
            &PROXY_HDR_SAN_URI,
            HeaderValue::from_static("spiffe://evil/spoof"),
        );
        headers.append(
            &PROXY_HDR_XFCC,
            HeaderValue::from_static(
                r#"Subject="CN=client-forged";URI=spiffe://evil/first;Hash=1111"#,
            ),
        );
        headers.append(
            &PROXY_HDR_XFCC,
            HeaderValue::from_static(
                r#"Subject="CN=edge-verified";URI=spiffe://prod/real;Hash=2222"#,
            ),
        );
        headers.append(&PROXY_HDR_XFCC, HeaderValue::from_static("   "));

        apply_ingress_proxy_headers(&mut headers, trusted_peer, true, &cfg, None);
        assert_eq!(
            headers
                .get(&PROXY_HDR_MTLS_SUBJECT)
                .and_then(|v| v.to_str().ok()),
            Some("CN=edge-verified")
        );
        assert_eq!(
            headers
                .get(&PROXY_HDR_SAN_URI)
                .and_then(|v| v.to_str().ok()),
            Some("spiffe://prod/real")
        );
        assert_eq!(
            headers
                .get(&PROXY_HDR_MTLS_SHA256)
                .and_then(|v| v.to_str().ok()),
            Some("2222")
        );
    }

    #[test]
    fn strip_untrusted_proxy_headers_strips_forwarding_headers_when_cidrs_configured() {
        let mut headers = HeaderMap::new();
        headers.insert("x-forwarded-for", HeaderValue::from_static("1.2.3.4"));
        headers.insert("x-forwarded-proto", HeaderValue::from_static("https"));
        headers.insert("x-forwarded-host", HeaderValue::from_static("evil.test"));
        headers.insert(
            http::header::FORWARDED,
            HeaderValue::from_static("for=1.2.3.4;proto=https;host=evil.test"),
        );
        headers.insert("x-request-id", HeaderValue::from_static("req-1"));

        let untrusted: SocketAddr = "198.51.100.20:54321".parse().unwrap();
        let cfg = TrustedProxyConfig {
            trusted_cidrs: vec![IpCidr::parse("10.0.0.0/8").unwrap()],
        };
        apply_ingress_proxy_headers(&mut headers, untrusted, false, &cfg, None);

        for name in [
            "x-forwarded-for",
            "x-forwarded-proto",
            "x-forwarded-host",
            "forwarded",
        ] {
            assert!(!headers.contains_key(name), "expected {name} removed");
        }
        assert_eq!(headers["x-request-id"], "req-1");
    }

    #[test]
    fn inject_xfcc_fields_skips_control_characters_and_empty_values() {
        let mut headers = HeaderMap::new();
        inject_xfcc_fields(
            &mut headers,
            Some("CN=bad\r\nvalue"),
            Some(""),
            Some("dead\nbeef"),
        );
        assert!(headers.is_empty());
    }

    #[test]
    fn compiled_proxy_headers_walks_xff_right_to_left_and_normalizes_scheme_and_host() {
        let trusted_peer: SocketAddr = "[::ffff:10.0.2.3]:43210".parse().unwrap();

        // With `trusted_proxy_hops: None`, XFF still walks trusted CIDRs right-to-left while
        // X-Forwarded-Proto and X-Forwarded-Host read strictly the rightmost hop so client
        // prefixes cannot be selected via XFF's hop offset.
        let cfg_unbounded = ProxyHeadersOffloadConfig {
            trusted_hosts: vec!["10.0.0.0/8".to_string(), "127.0.0.1".to_string()],
            trusted_proxy_hops: None,
            strip_untrusted: true,
        };
        let compiled_unbounded =
            CompiledProxyHeaders::from_config(&cfg_unbounded, &TrustedProxyConfig::default());
        let mut headers_unbounded = HeaderMap::new();
        headers_unbounded.insert(
            "x-forwarded-for",
            HeaderValue::from_static("9.9.9.9, 203.0.113.5, 10.0.1.2"),
        );
        headers_unbounded.insert("x-forwarded-proto", HeaderValue::from_static("https, http"));
        headers_unbounded.insert(
            "x-forwarded-host",
            HeaderValue::from_static("spoof.example.com, internal.local"),
        );
        headers_unbounded.insert(
            http::header::HOST,
            HeaderValue::from_static("127.0.0.1:8000"),
        );
        let outcome_unbounded =
            compiled_unbounded.apply(&mut headers_unbounded, trusted_peer, true);
        assert_eq!(
            outcome_unbounded.effective_peer,
            SocketAddr::new(IpAddr::V4(Ipv4Addr::new(203, 0, 113, 5)), 0)
        );
        assert!(!outcome_unbounded.effective_secure);
        assert_eq!(headers_unbounded[http::header::HOST], "internal.local");

        // With explicit `trusted_proxy_hops: Some(2)`, the 2-hop chain resolves the edge hop.
        let cfg_two_hops = ProxyHeadersOffloadConfig {
            trusted_hosts: vec!["10.0.0.0/8".to_string(), "127.0.0.1".to_string()],
            trusted_proxy_hops: Some(2),
            strip_untrusted: true,
        };
        let compiled_two_hops =
            CompiledProxyHeaders::from_config(&cfg_two_hops, &TrustedProxyConfig::default());
        let mut headers = HeaderMap::new();
        headers.insert(
            "x-forwarded-for",
            HeaderValue::from_static("9.9.9.9, 203.0.113.5, 10.0.1.2"),
        );
        headers.insert("x-forwarded-proto", HeaderValue::from_static("https, http"));
        headers.insert(
            "x-forwarded-host",
            HeaderValue::from_static("app.example.com:8443, internal.local"),
        );
        headers.insert(
            http::header::HOST,
            HeaderValue::from_static("127.0.0.1:8000"),
        );
        let outcome = compiled_two_hops.apply(&mut headers, trusted_peer, false);
        assert_eq!(
            outcome.effective_peer,
            SocketAddr::new(IpAddr::V4(Ipv4Addr::new(203, 0, 113, 5)), 0)
        );
        assert!(outcome.effective_secure);
        assert_eq!(headers[http::header::HOST], "app.example.com:8443");
    }

    #[test]
    fn compiled_proxy_headers_respects_hops_and_wildcard_and_rfc7239_forwarded() {
        let cfg = ProxyHeadersOffloadConfig {
            trusted_hosts: vec!["*".to_string()],
            trusted_proxy_hops: Some(2),
            strip_untrusted: true,
        };
        let compiled = CompiledProxyHeaders::from_config(&cfg, &TrustedProxyConfig::default());

        let mut headers = HeaderMap::new();
        headers.insert(
            http::header::FORWARDED,
            HeaderValue::from_static(
                r#"for=9.9.9.9;proto=http, for="[2001:db8:cafe::17]:4711";proto=https;host="api.example.com", for=10.0.0.1;proto=http;host=internal"#,
            ),
        );

        let peer: SocketAddr = "198.51.100.1:1234".parse().unwrap();
        let outcome = compiled.apply(&mut headers, peer, false);
        assert_eq!(
            outcome.effective_peer,
            SocketAddr::new(IpAddr::V6("2001:db8:cafe::17".parse().unwrap()), 0)
        );
        assert!(outcome.effective_secure);
        assert_eq!(headers[http::header::HOST], "api.example.com");

        let mut invalid_host_headers = HeaderMap::new();
        invalid_host_headers.insert(http::header::HOST, HeaderValue::from_static("safe.example"));
        invalid_host_headers.insert(
            "x-forwarded-host",
            HeaderValue::from_static("evil.example/path"),
        );
        compiled.apply(&mut invalid_host_headers, peer, false);
        assert_eq!(invalid_host_headers[http::header::HOST], "safe.example");

        for bad_forwarded_host in [
            r#"for=203.0.113.5;proto=https;host="evil.test,api.example.com""#,
            r#"for=203.0.113.5;proto=https;host="evil.test;api.example.com""#,
            r#"for=203.0.113.5;proto=https;host="api.example.com:99999""#,
            r#"for=203.0.113.5;proto=https;host="[example.com]""#,
        ] {
            let mut bad_fwd = HeaderMap::new();
            bad_fwd.insert(http::header::HOST, HeaderValue::from_static("safe.example"));
            bad_fwd.insert(
                http::header::FORWARDED,
                HeaderValue::from_static(bad_forwarded_host),
            );
            compiled.apply(&mut bad_fwd, peer, false);
            assert_eq!(
                bad_fwd[http::header::HOST],
                "safe.example",
                "bad forwarded host must be ignored: {bad_forwarded_host}"
            );
        }
    }

    #[test]
    fn compiled_proxy_headers_strips_on_untrusted_peer_when_configured() {
        let cfg = ProxyHeadersOffloadConfig {
            trusted_hosts: vec!["10.0.0.0/8".to_string()],
            trusted_proxy_hops: None,
            strip_untrusted: true,
        };
        let compiled = CompiledProxyHeaders::from_config(&cfg, &TrustedProxyConfig::default());
        let mut headers = HeaderMap::new();
        headers.insert("x-forwarded-for", HeaderValue::from_static("203.0.113.9"));
        headers.insert("x-forwarded-proto", HeaderValue::from_static("https"));
        headers.insert("x-forwarded-host", HeaderValue::from_static("spoof.test"));
        headers.insert(http::header::HOST, HeaderValue::from_static("real.test"));

        let untrusted: SocketAddr = "198.51.100.99:9999".parse().unwrap();
        let outcome = compiled.apply(&mut headers, untrusted, false);
        assert_eq!(outcome.effective_peer, untrusted);
        assert!(!outcome.effective_secure);
        assert_eq!(headers[http::header::HOST], "real.test");
        assert!(!headers.contains_key("x-forwarded-for"));
        assert!(!headers.contains_key("x-forwarded-proto"));
        assert!(!headers.contains_key("x-forwarded-host"));
    }

    #[test]
    fn compiled_proxy_headers_does_not_increment_skipped_on_unparseable_xff_entry() {
        let cfg = ProxyHeadersOffloadConfig {
            trusted_hosts: vec!["10.0.0.0/8".to_string()],
            trusted_proxy_hops: None,
            strip_untrusted: true,
        };
        let compiled = CompiledProxyHeaders::from_config(&cfg, &TrustedProxyConfig::default());

        let mut headers = HeaderMap::new();
        headers.insert(
            "x-forwarded-for",
            HeaderValue::from_static("garbage, 10.0.0.1"),
        );
        headers.insert("x-forwarded-proto", HeaderValue::from_static("https, http"));
        headers.insert(
            "x-forwarded-host",
            HeaderValue::from_static("spoof.example.com, edge.example.com"),
        );
        headers.insert(http::header::HOST, HeaderValue::from_static("origin.local"));

        let trusted_peer: SocketAddr = "10.0.0.9:43210".parse().unwrap();
        let outcome = compiled.apply(&mut headers, trusted_peer, true);
        assert_eq!(
            outcome.effective_peer,
            SocketAddr::new(IpAddr::V4(Ipv4Addr::new(10, 0, 0, 1)), 0)
        );
        assert!(!outcome.effective_secure);
        assert_eq!(headers[http::header::HOST], "edge.example.com");
    }
}
