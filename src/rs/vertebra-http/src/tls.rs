//! TLS acceptor, mTLS `WebPkiClientVerifier`, X.509 client identity extraction,
//! and CIDR-verified trusted-proxy auth header normalization.

use std::net::{IpAddr, SocketAddr};

use http::{HeaderMap, header::HeaderName};
use vertebra_core::util::sha256_hex;

/// Client certificate verification mode for mTLS connections.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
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
#[derive(Debug, Clone, Default)]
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
    /// Return `true` if `peer` belongs to any configured trusted proxy CIDR.
    pub fn is_trusted(&self, peer: SocketAddr) -> bool {
        let ip = peer.ip();
        self.trusted_cidrs.iter().any(|cidr| cidr.contains(ip))
    }
}

/// Extracted X.509 client certificate identity attributes.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ClientIdentity {
    pub subject_cn: Option<String>,
    pub subject_alt_names: Vec<String>,
    pub sha256_fingerprint: String,
}

/// Normalized authentication metadata extracted from trusted-proxy headers.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ProxyAuthMetadata {
    pub iap_jwt_assertion: Option<String>,
    pub xfcc_raw: Option<String>,
    pub xfcc_subject: Option<String>,
    pub xfcc_uri: Option<String>,
    pub xfcc_hash: Option<String>,
    pub bearer_token: Option<String>,
}

/// Extract X.509 subject Common Name (CN), Subject Alternative Names (dNSName / URI),
/// and lowercase hex SHA-256 fingerprint from a DER-encoded certificate.
pub fn extract_client_identity_from_der(der: &[u8]) -> Result<ClientIdentity, String> {
    let tbs =
        extract_tbs_certificate(der).ok_or_else(|| "invalid X.509 DER sequence".to_string())?;
    let sha256_fingerprint = sha256_hex(der);
    let subject_cn = extract_der_common_name_from_tbs(tbs);
    let subject_alt_names = extract_der_subject_alt_names_from_tbs(tbs);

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

/// Strip proxy-only identity headers whenever `peer` is outside `proxy_config.trusted_cidrs`.
///
/// Performs no work when `peer` is trusted and allocates nothing when untrusted.
pub fn strip_untrusted_proxy_headers(
    headers: &mut HeaderMap,
    peer: SocketAddr,
    proxy_config: &TrustedProxyConfig,
) {
    if proxy_config.is_trusted(peer) || headers.is_empty() {
        return;
    }
    headers.remove(&PROXY_HDR_IAP_JWT);
    headers.remove(&PROXY_HDR_XFCC);
    headers.remove(&PROXY_HDR_SUBJECT_DN);
    headers.remove(&PROXY_HDR_SAN_URI);
    headers.remove(&PROXY_HDR_MTLS_SUBJECT);
}

/// Normalize proxy-injected identity headers (`x-goog-iap-jwt-assertion`,
/// `x-forwarded-client-cert`, `ssl-client-subject-dn`, `x-client-ssl-san-uri`,
/// `x-vertebra-mtls-subject`) and `authorization` bearer tokens.
///
/// When `peer` does not match `proxy_config.trusted_cidrs`, all proxy-only identity headers
/// are removed from `headers`.
pub fn normalize_trusted_proxy_headers(
    headers: &mut HeaderMap,
    peer: SocketAddr,
    proxy_config: &TrustedProxyConfig,
) -> ProxyAuthMetadata {
    let bearer_token = headers
        .get(http::header::AUTHORIZATION)
        .and_then(|v| v.to_str().ok())
        .and_then(|s| {
            s.strip_prefix("Bearer ")
                .or_else(|| s.strip_prefix("bearer "))
        })
        .map(|s| s.trim().to_string());

    if !proxy_config.is_trusted(peer) {
        headers.remove(&PROXY_HDR_IAP_JWT);
        headers.remove(&PROXY_HDR_XFCC);
        headers.remove(&PROXY_HDR_SUBJECT_DN);
        headers.remove(&PROXY_HDR_SAN_URI);
        headers.remove(&PROXY_HDR_MTLS_SUBJECT);
        return ProxyAuthMetadata {
            bearer_token,
            ..Default::default()
        };
    }

    let iap_jwt_assertion = headers
        .get(&PROXY_HDR_IAP_JWT)
        .and_then(|v| v.to_str().ok())
        .map(|s| s.trim().to_string());

    let xfcc_raw = headers
        .get(&PROXY_HDR_XFCC)
        .and_then(|v| v.to_str().ok())
        .map(|s| s.trim().to_string());

    let (xfcc_subject, xfcc_uri, xfcc_hash) = match xfcc_raw.as_deref() {
        Some(raw) => parse_xfcc_fields(raw),
        None => (None, None, None),
    };

    ProxyAuthMetadata {
        iap_jwt_assertion,
        xfcc_raw,
        xfcc_subject,
        xfcc_uri,
        xfcc_hash,
        bearer_token,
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

fn extract_der_common_name_from_tbs(tbs: &[u8]) -> Option<String> {
    const OID_COMMON_NAME_VAL: [u8; 3] = [0x55, 0x04, 0x03];
    let (mut subject_cur, _) = parse_tbs_subject_and_extensions(tbs)?;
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

fn extract_der_subject_alt_names_from_tbs(tbs: &[u8]) -> Vec<String> {
    const OID_SUBJECT_ALT_NAME_VAL: [u8; 3] = [0x55, 0x1D, 0x11];
    let Some((_, Some(mut exts_cur))) = parse_tbs_subject_and_extensions(tbs) else {
        return Vec::new();
    };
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
    use std::io::BufReader;
    use std::sync::Arc;

    use rustls::RootCertStore;
    use rustls::ServerConfig as RustlsServerConfig;
    use rustls::crypto::CryptoProvider;
    use rustls::server::WebPkiClientVerifier;
    use tokio::net::TcpStream;
    use tokio_rustls::server::TlsStream;
    use vertebra_core::tls::TlsProfile;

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
        /// `TlsProfile::Compatible` uses the process-default `CryptoProvider` with the `rustls`
        /// default protocol versions. `TlsProfile::Strict` uses the provider and protocol
        /// versions returned by `TlsProfile`, for every mTLS mode.
        pub fn from_config(
            cfg: &TlsConfig,
        ) -> Result<Self, Box<dyn std::error::Error + Send + Sync>> {
            let _ = rustls::crypto::aws_lc_rs::default_provider().install_default();
            let cert_file = std::fs::File::open(&cfg.cert_path)?;
            let key_file = std::fs::File::open(&cfg.key_path)?;

            let certs: Vec<_> =
                rustls_pemfile::certs(&mut BufReader::new(cert_file)).collect::<Result<_, _>>()?;
            let key = rustls_pemfile::private_key(&mut BufReader::new(key_file))?
                .ok_or("no private key found in key file")?;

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
                    let ca_file = std::fs::File::open(ca_path)?;
                    let ca_certs: Vec<_> = rustls_pemfile::certs(&mut BufReader::new(ca_file))
                        .collect::<Result<_, _>>()?;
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

            tls_config.alpn_protocols = vec![b"h2".to_vec(), b"http/1.1".to_vec()];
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
        let meta =
            normalize_trusted_proxy_headers(&mut headers, peer, &TrustedProxyConfig::default());
        assert_eq!(meta.bearer_token.as_deref(), Some("ok"));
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
        strip_untrusted_proxy_headers(&mut headers, untrusted, &cfg);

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
        strip_untrusted_proxy_headers(&mut empty, untrusted, &cfg);
        assert!(empty.is_empty());
    }

    #[test]
    fn strip_untrusted_proxy_headers_preserves_headers_for_trusted_peer() {
        let mut headers = HeaderMap::new();
        for name in [
            &PROXY_HDR_IAP_JWT,
            &PROXY_HDR_XFCC,
            &PROXY_HDR_SUBJECT_DN,
            &PROXY_HDR_SAN_URI,
            &PROXY_HDR_MTLS_SUBJECT,
        ] {
            headers.insert(name, http::HeaderValue::from_static("verified"));
        }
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
            strip_untrusted_proxy_headers(&mut headers, trusted_peer, &cfg);
            for name in [
                &PROXY_HDR_IAP_JWT,
                &PROXY_HDR_XFCC,
                &PROXY_HDR_SUBJECT_DN,
                &PROXY_HDR_SAN_URI,
                &PROXY_HDR_MTLS_SUBJECT,
            ] {
                assert_eq!(
                    headers.get(name).and_then(|v| v.to_str().ok()),
                    Some("verified"),
                    "expected {name} preserved for trusted peer {trusted_peer}"
                );
            }
        }
    }
}
