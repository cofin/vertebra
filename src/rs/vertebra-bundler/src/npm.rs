//! Native npm registry resolver, offline content-addressed cache, and lockfile engine.
//!
//! Resolves npm semver ranges directly against HTTP(S) registries using `reqwest`,
//! verifies mandatory SHA-512 SRI digests before unpacking tarballs safely into
//! `node_modules/`, and reads/writes deterministic `vertebra-js.lock` v1 as well as
//! existing `package-lock.json` (v2/v3) and `bun.lock` (JSONC) lockfiles.

use crate::config::{RelativePathError, parse_relative_posix_components};
use crate::errors::{BundlerError, Result};
use base64::Engine as _;
use base64::engine::general_purpose::STANDARD as BASE64_STANDARD;
use flate2::read::GzDecoder;
use pyo3::prelude::*;
use semver::{Version, VersionReq};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256, Sha512};
use std::collections::{BTreeMap, HashSet, VecDeque};
use std::fmt;
use std::fs;
use std::io::{self, Read, Write};
use std::net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{Duration, Instant};
use tar::{Archive, EntryType};
use tokio::task::JoinSet;

const DEFAULT_REGISTRY_URL: &str = "https://registry.npmjs.org";
const MAX_EXTRACT_BYTES: u64 = 256 * 1024 * 1024;
const MAX_EXTRACT_ENTRIES: usize = 50_000;
const MAX_TARBALL_DOWNLOAD_BYTES: u64 = 128 * 1024 * 1024;
const MAX_CONCURRENT_NPM_FETCHES: usize = 8;
const MAX_NPM_REDIRECTS: usize = 5;

#[derive(Clone, PartialEq, Eq)]
struct RegistryOrigin {
    scheme: String,
    host: String,
    port: Option<u16>,
    username: String,
    password: Option<String>,
}

impl fmt::Debug for RegistryOrigin {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("RegistryOrigin")
            .field("scheme", &self.scheme)
            .field("host", &self.host)
            .field("port", &self.port)
            .field(
                "username",
                &if self.username.is_empty() {
                    ""
                } else {
                    "<redacted>"
                },
            )
            .field("password", &self.password.as_ref().map(|_| "<redacted>"))
            .finish()
    }
}

fn parse_registry_origin(raw_url: &str) -> Result<RegistryOrigin> {
    let parsed = reqwest::Url::parse(raw_url).map_err(|e| {
        BundlerError::Npm(format!(
            "Invalid npm registry URL '{}': {e}",
            redact_url(raw_url)
        ))
    })?;
    if !matches!(parsed.scheme(), "http" | "https") {
        return Err(BundlerError::Npm(format!(
            "Unsupported npm registry URL scheme '{}'",
            parsed.scheme()
        )));
    }
    let host = parsed
        .host_str()
        .filter(|h| !h.is_empty())
        .ok_or_else(|| BundlerError::Npm("npm registry URL is missing host".to_string()))?;
    Ok(RegistryOrigin {
        scheme: parsed.scheme().to_string(),
        host: host.to_ascii_lowercase(),
        port: parsed.port_or_known_default(),
        username: parsed.username().to_string(),
        password: parsed.password().map(ToString::to_string),
    })
}

fn url_has_allowed_userinfo(url: &reqwest::Url, origin: &RegistryOrigin) -> bool {
    let has_userinfo = !url.username().is_empty() || url.password().is_some();
    if !has_userinfo {
        return true;
    }
    url.username() == origin.username && url.password() == origin.password.as_deref()
}

fn url_matches_origin(url: &reqwest::Url, origin: &RegistryOrigin) -> bool {
    url.scheme() == origin.scheme
        && url
            .host_str()
            .is_some_and(|h| h.eq_ignore_ascii_case(&origin.host))
        && url.port_or_known_default() == origin.port
        && url_has_allowed_userinfo(url, origin)
}

fn is_public_v4(addr: Ipv4Addr) -> bool {
    let [a, b, c, _] = addr.octets();
    !(addr.is_loopback()
        || addr.is_private()
        || addr.is_link_local()
        || addr.is_unspecified()
        || addr.is_multicast()
        || addr.is_broadcast()
        || addr.is_documentation()
        || a == 0
        || (a == 100 && (64..128).contains(&b))
        || (a == 192 && b == 0 && c == 0)
        || (a == 198 && (b == 18 || b == 19))
        || a >= 240)
}

fn embedded_v4(addr: Ipv6Addr) -> Option<Ipv4Addr> {
    if let Some(v4) = addr.to_ipv4_mapped() {
        return Some(v4);
    }
    let segments = addr.segments();
    if segments[..6].iter().all(|s| *s == 0) && !addr.is_loopback() && !addr.is_unspecified() {
        let [_, _, _, _, _, _, hi, lo] = segments;
        return Some(Ipv4Addr::new(
            (hi >> 8) as u8,
            hi as u8,
            (lo >> 8) as u8,
            lo as u8,
        ));
    }
    None
}

fn is_public_v6(addr: Ipv6Addr) -> bool {
    if let Some(v4) = embedded_v4(addr) {
        return is_public_v4(v4);
    }
    let segments = addr.segments();
    !(addr.is_loopback()
        || addr.is_unspecified()
        || addr.is_multicast()
        || (segments[0] & 0xfe00) == 0xfc00
        || (segments[0] & 0xffc0) == 0xfe80
        || (segments[0] & 0xffc0) == 0xfec0
        || (segments[0] == 0x0100 && segments[1] == 0 && segments[2] == 0 && segments[3] == 0)
        || (segments[0] == 0x2001 && segments[1] == 0x0000)
        || (segments[0] == 0x2001 && segments[1] == 0x0002 && segments[2] == 0)
        || (segments[0] == 0x2001 && (segments[1] & 0xfff0) == 0x0010)
        || (segments[0] == 0x2001 && (segments[1] & 0xfff0) == 0x0020)
        || (segments[0] == 0x2001 && segments[1] == 0x0db8)
        || segments[0] == 0x2002
        || (segments[0] == 0x0064 && segments[1] == 0xff9b))
}

fn is_public_ip(addr: IpAddr) -> bool {
    match addr {
        IpAddr::V4(v4) => is_public_v4(v4),
        IpAddr::V6(v6) => is_public_v6(v6),
    }
}

fn is_public_redirect_target(url: &reqwest::Url) -> bool {
    let Some(host) = url.host_str() else {
        return false;
    };
    let trimmed = host.trim().trim_end_matches('.');
    if trimmed.is_empty() {
        return false;
    }
    let bare = trimmed
        .strip_prefix('[')
        .and_then(|s| s.strip_suffix(']'))
        .unwrap_or(trimmed);
    if bare.eq_ignore_ascii_case("localhost")
        || bare.to_ascii_lowercase().ends_with(".localhost")
        || bare.eq_ignore_ascii_case("metadata.google.internal")
        || bare.eq_ignore_ascii_case("metadata")
    {
        return false;
    }
    if let Ok(ip) = bare.parse::<IpAddr>() {
        return is_public_ip(ip);
    }
    true
}

fn validate_npm_redirect(
    prev: Option<&reqwest::Url>,
    next: &reqwest::Url,
    allowed_origin: &RegistryOrigin,
) -> std::result::Result<(), &'static str> {
    if !matches!(next.scheme(), "http" | "https") {
        return Err("unsupported redirect scheme");
    }
    let prev_is_https = prev.is_some_and(|p| p.scheme() == "https");
    if prev_is_https && next.scheme() == "http" {
        return Err("refusing https to http redirect downgrade");
    }
    let same_host_port_scheme = next.scheme() == allowed_origin.scheme
        && next
            .host_str()
            .is_some_and(|h| h.eq_ignore_ascii_case(&allowed_origin.host))
        && next.port_or_known_default() == allowed_origin.port;
    if same_host_port_scheme {
        if !url_has_allowed_userinfo(next, allowed_origin) {
            return Err("refusing redirect with unexpected URL credentials");
        }
        return Ok(());
    }
    if !prev_is_https || next.scheme() != "https" {
        return Err("refusing cross-origin redirect away from configured npm registry");
    }
    if !next.username().is_empty() || next.password().is_some() {
        return Err("refusing cross-origin redirect with URL credentials");
    }
    if !is_public_redirect_target(next) {
        return Err("refusing cross-origin redirect to non-public host");
    }
    Ok(())
}

struct NpmRedirectDnsResolver {
    allowed_host: String,
}

#[derive(Debug)]
struct NpmAddressDenied(String);

impl fmt::Display for NpmAddressDenied {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "refusing cross-origin npm redirect to non-public address for host '{}'",
            self.0
        )
    }
}

impl std::error::Error for NpmAddressDenied {}

impl reqwest::dns::Resolve for NpmRedirectDnsResolver {
    fn resolve(&self, name: reqwest::dns::Name) -> reqwest::dns::Resolving {
        let host = name.as_str().to_owned();
        let allowed_bare = self
            .allowed_host
            .trim_start_matches('[')
            .trim_end_matches(']');
        let allow_non_public = host.eq_ignore_ascii_case(allowed_bare);
        Box::pin(async move {
            let resolved: Vec<SocketAddr> = tokio::net::lookup_host((host.as_str(), 0))
                .await?
                .filter(|addr| allow_non_public || is_public_ip(addr.ip()))
                .collect();
            if resolved.is_empty() {
                return Err(
                    Box::new(NpmAddressDenied(host)) as Box<dyn std::error::Error + Send + Sync>
                );
            }
            Ok(Box::new(resolved.into_iter()) as reqwest::dns::Addrs)
        })
    }
}

/// Build one `reqwest::Client` scoped to a single `install_npm_packages_internal` runtime so
/// pooled keep-alive/HTTP2 tasks never outlive the per-call Tokio runtime.
///
/// Same-origin redirects (including loopback mock HTTP registries) follow with matching userinfo,
/// while cross-origin redirects are limited to HTTPS-to-HTTPS public CDN targets without URL
/// credentials (`reqwest` strips `Authorization`, `Proxy-Authorization`, and `Cookie` headers on
/// cross-origin redirects, and `download_tarball` verifies mandatory SHA-512 SRI digests).
fn build_npm_http_client(allowed_registry_url: &str) -> Result<reqwest::Client> {
    let allowed_origin = parse_registry_origin(allowed_registry_url)?;
    let dns_resolver = Arc::new(NpmRedirectDnsResolver {
        allowed_host: allowed_origin.host.clone(),
    });
    reqwest::Client::builder()
        .connect_timeout(Duration::from_secs(10))
        .timeout(Duration::from_secs(60))
        .dns_resolver(dns_resolver)
        .redirect(reqwest::redirect::Policy::custom(move |attempt| {
            if attempt.previous().len() >= MAX_NPM_REDIRECTS {
                return attempt.error("too many redirects");
            }
            match validate_npm_redirect(attempt.previous().last(), attempt.url(), &allowed_origin) {
                Ok(()) => attempt.follow(),
                Err(msg) => attempt.error(msg),
            }
        }))
        .build()
        .map_err(|e| BundlerError::Npm(format!("Failed to build HTTP client: {e}")))
}

/// Configuration for native npm dependency installation.
#[pyclass(immutable_type, from_py_object)]
#[derive(Clone, Debug)]
pub struct NpmInstallConfig {
    /// Project root directory containing `node_modules` and lockfile.
    #[pyo3(get, set)]
    pub project_dir: String,

    /// Production dependency name-to-semver-range mapping.
    #[pyo3(get, set)]
    pub dependencies: BTreeMap<String, String>,

    /// Development dependency name-to-semver-range mapping.
    #[pyo3(get, set)]
    pub dev_dependencies: BTreeMap<String, String>,

    /// npm registry base URL (defaults to `https://registry.npmjs.org`).
    #[pyo3(get, set)]
    pub registry_url: String,

    /// Optional directory for content-addressed tarball caching.
    #[pyo3(get, set)]
    pub cache_dir: Option<String>,

    /// Optional explicit lockfile path (defaults to `<project_dir>/vertebra-js.lock`).
    #[pyo3(get, set)]
    pub lockfile_path: Option<String>,

    /// Fail if lockfile is missing or does not satisfy declared dependencies.
    #[pyo3(get, set)]
    pub frozen: bool,

    /// Never issue network requests; fail on any cache or lockfile miss.
    #[pyo3(get, set)]
    pub offline: bool,

    /// Include `dev_dependencies` during resolution and installation.
    #[pyo3(get, set)]
    pub include_dev: bool,
}

#[pymethods]
impl NpmInstallConfig {
    #[new]
    #[pyo3(signature = (
        project_dir,
        dependencies,
        dev_dependencies=None,
        registry_url=DEFAULT_REGISTRY_URL.to_string(),
        cache_dir=None,
        lockfile_path=None,
        frozen=false,
        offline=false,
        include_dev=true
    ))]
    pub fn new(
        project_dir: String,
        dependencies: BTreeMap<String, String>,
        dev_dependencies: Option<BTreeMap<String, String>>,
        registry_url: String,
        cache_dir: Option<String>,
        lockfile_path: Option<String>,
        frozen: bool,
        offline: bool,
        include_dev: bool,
    ) -> Self {
        Self {
            project_dir,
            dependencies,
            dev_dependencies: dev_dependencies.unwrap_or_default(),
            registry_url,
            cache_dir,
            lockfile_path,
            frozen,
            offline,
            include_dev,
        }
    }

    pub fn __repr__(&self) -> String {
        format!(
            "NpmInstallConfig(project_dir='{}', dependencies={}, dev_dependencies={}, frozen={}, offline={}, include_dev={})",
            self.project_dir,
            self.dependencies.len(),
            self.dev_dependencies.len(),
            self.frozen,
            self.offline,
            self.include_dev
        )
    }
}

/// Resolved npm package record persisted in a lockfile and returned from installs.
#[pyclass(frozen, immutable_type, from_py_object)]
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct NpmResolvedPackage {
    /// Package name (unscoped or `@scope/name`).
    #[pyo3(get)]
    pub name: String,

    /// Exact resolved semver version.
    #[pyo3(get)]
    pub version: String,

    /// Subresource Integrity digest (`sha512-<base64>`).
    #[pyo3(get)]
    pub integrity: String,

    /// Tarball download URL.
    #[pyo3(get)]
    pub resolved_url: String,

    /// Direct runtime dependencies of this resolved package.
    #[pyo3(get)]
    pub dependencies: BTreeMap<String, String>,
}

#[pymethods]
impl NpmResolvedPackage {
    #[new]
    #[pyo3(signature = (name, version, integrity, resolved_url, dependencies=None))]
    pub fn new(
        name: String,
        version: String,
        integrity: String,
        resolved_url: String,
        dependencies: Option<BTreeMap<String, String>>,
    ) -> Self {
        Self {
            name,
            version,
            integrity,
            resolved_url,
            dependencies: dependencies.unwrap_or_default(),
        }
    }

    pub fn __repr__(&self) -> String {
        format!(
            "NpmResolvedPackage(name='{}', version='{}')",
            self.name, self.version
        )
    }
}

/// Summary returned by `install_npm_packages`.
#[pyclass(frozen, immutable_type, from_py_object)]
#[derive(Clone, Debug)]
pub struct NpmInstallResult {
    /// Sorted list of resolved and installed packages.
    #[pyo3(get)]
    pub packages: Vec<NpmResolvedPackage>,

    /// Path to the lockfile read or written during installation.
    #[pyo3(get)]
    pub lockfile_path: String,

    /// Number of tarballs served from the local content-addressed cache.
    #[pyo3(get)]
    pub from_cache_count: usize,

    /// Number of tarballs downloaded from the registry.
    #[pyo3(get)]
    pub downloaded_count: usize,

    /// Total wall-clock installation time in milliseconds.
    #[pyo3(get)]
    pub duration_ms: u64,
}

#[pymethods]
impl NpmInstallResult {
    #[new]
    pub fn new(
        packages: Vec<NpmResolvedPackage>,
        lockfile_path: String,
        from_cache_count: usize,
        downloaded_count: usize,
        duration_ms: u64,
    ) -> Self {
        Self {
            packages,
            lockfile_path,
            from_cache_count,
            downloaded_count,
            duration_ms,
        }
    }

    pub fn __repr__(&self) -> String {
        format!(
            "NpmInstallResult(packages={}, from_cache_count={}, downloaded_count={}, duration_ms={})",
            self.packages.len(),
            self.from_cache_count,
            self.downloaded_count,
            self.duration_ms
        )
    }
}

/// Install npm dependencies according to `config`, releasing the Python GIL during I/O.
#[pyfunction]
pub fn install_npm_packages(
    py: Python<'_>,
    config: &NpmInstallConfig,
) -> PyResult<NpmInstallResult> {
    let owned_config = config.clone();
    let result = py.detach(|| install_npm_packages_internal(&owned_config))?;
    Ok(result)
}

/// Read resolved packages from `vertebra-js.lock`, `package-lock.json` (v2/v3), or `bun.lock`.
#[pyfunction]
pub fn read_js_lockfile(py: Python<'_>, path: &str) -> PyResult<Vec<NpmResolvedPackage>> {
    let lock_path = PathBuf::from(path);
    let packages = py.detach(|| read_js_lockfile_internal(&lock_path))?;
    Ok(packages)
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct VertebraLockfile {
    #[serde(rename = "lockfileVersion")]
    lockfile_version: u32,
    packages: BTreeMap<String, VertebraLockPackage>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct VertebraLockPackage {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    name: Option<String>,
    version: String,
    integrity: String,
    resolved: String,
    #[serde(default)]
    dependencies: BTreeMap<String, String>,
}

#[derive(Debug, Deserialize)]
struct RegistryPackument {
    #[serde(rename = "dist-tags", default)]
    dist_tags: BTreeMap<String, String>,
    #[serde(default)]
    versions: BTreeMap<String, RegistryVersionMeta>,
}

#[derive(Debug, Deserialize)]
struct RegistryVersionMeta {
    version: String,
    #[serde(default)]
    dependencies: BTreeMap<String, String>,
    dist: RegistryDist,
}

#[derive(Debug, Deserialize)]
struct RegistryDist {
    tarball: String,
    #[serde(default)]
    integrity: Option<String>,
}

fn is_valid_npm_segment(seg: &str) -> bool {
    !seg.is_empty()
        && !seg.starts_with('.')
        && !seg.starts_with('_')
        && seg != "."
        && seg != ".."
        && !seg.contains("..")
        && seg
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'.' | b'~'))
}

/// Validate an npm package name against strict URL-safe segment rules to prevent traversal and URL injection.
fn validate_package_name(name: &str) -> Result<()> {
    if name.is_empty() || name.len() > 214 {
        return Err(BundlerError::Npm(format!(
            "Invalid npm package name: '{name}'"
        )));
    }
    if let Some(rest) = name.strip_prefix('@') {
        let mut parts = rest.split('/');
        let scope = parts.next().unwrap_or("");
        let pkg = parts.next().unwrap_or("");
        if parts.next().is_some() || !is_valid_npm_segment(scope) || !is_valid_npm_segment(pkg) {
            return Err(BundlerError::Npm(format!(
                "Invalid scoped npm package name: '{name}'"
            )));
        }
    } else if !is_valid_npm_segment(name) {
        return Err(BundlerError::Npm(format!(
            "Invalid npm package name: '{name}'"
        )));
    }
    Ok(())
}

/// Percent-encode a package name for npm registry URLs (`@scope/pkg` -> `@scope%2Fpkg`).
fn encode_registry_package_name(name: &str) -> String {
    name.replace('/', "%2F")
}

/// Strip JSONC comments (`//`, `/* ... */`) and trailing commas outside string literals.
pub(crate) fn strip_jsonc(input: &str) -> String {
    let bytes = input.as_bytes();
    let len = bytes.len();
    let mut no_comments = Vec::with_capacity(len);
    let mut i = 0usize;
    let mut in_string = false;

    while i < len {
        let b = bytes[i];
        if in_string {
            no_comments.push(b);
            i += 1;
            if b == b'\\' && i < len {
                no_comments.push(bytes[i]);
                i += 1;
            } else if b == b'"' {
                in_string = false;
            }
            continue;
        }

        if b == b'"' {
            in_string = true;
            no_comments.push(b'"');
            i += 1;
            continue;
        }

        if b == b'/' && i + 1 < len && bytes[i + 1] == b'/' {
            i += 2;
            while i < len && bytes[i] != b'\n' {
                i += 1;
            }
            continue;
        }

        if b == b'/' && i + 1 < len && bytes[i + 1] == b'*' {
            i += 2;
            while i + 1 < len && !(bytes[i] == b'*' && bytes[i + 1] == b'/') {
                if bytes[i] == b'\n' {
                    no_comments.push(b'\n');
                }
                i += 1;
            }
            if i + 1 < len {
                i += 2;
            } else {
                break;
            }
            continue;
        }

        no_comments.push(b);
        i += 1;
    }

    let clean_len = no_comments.len();
    let mut cleaned = Vec::with_capacity(clean_len);
    let mut idx = 0usize;
    in_string = false;

    while idx < clean_len {
        let b = no_comments[idx];
        if in_string {
            cleaned.push(b);
            idx += 1;
            if b == b'\\' && idx < clean_len {
                cleaned.push(no_comments[idx]);
                idx += 1;
            } else if b == b'"' {
                in_string = false;
            }
            continue;
        }

        if b == b'"' {
            in_string = true;
            cleaned.push(b'"');
            idx += 1;
            continue;
        }

        if b == b',' {
            let mut lookahead = idx + 1;
            while lookahead < clean_len && no_comments[lookahead].is_ascii_whitespace() {
                lookahead += 1;
            }
            if lookahead < clean_len && matches!(no_comments[lookahead], b'}' | b']') {
                idx += 1;
                continue;
            }
        }

        cleaned.push(b);
        idx += 1;
    }

    String::from_utf8(cleaned)
        .unwrap_or_else(|e| String::from_utf8_lossy(e.as_bytes()).into_owned())
}

fn is_wildcard_part(part: &str) -> bool {
    part.is_empty() || part == "*" || part.eq_ignore_ascii_case("x")
}

struct PartialVersion {
    major: u64,
    minor: Option<u64>,
    patch: Option<u64>,
    suffix: Option<String>,
}

/// Parse a partial npm version string (`1`, `1.2`, `1.2.3`, `1.2.x`, `1.2.3-rc.1`).
fn parse_partial_version(raw: &str) -> Result<PartialVersion> {
    let trimmed = raw.trim().trim_start_matches(['v', 'V']);
    if trimmed.is_empty() {
        return Err(BundlerError::Npm(format!("Empty semver token: '{raw}'")));
    }

    let (core, suffix) = match trimmed.find(['-', '+']) {
        Some(pos) => (&trimmed[..pos], Some(trimmed[pos..].to_string())),
        None => (trimmed, None),
    };

    let parts: Vec<&str> = core.split('.').collect();
    if parts.is_empty() || parts.len() > 3 {
        return Err(BundlerError::Npm(format!(
            "Invalid npm semver version: '{raw}'"
        )));
    }

    let major: u64 = parts[0]
        .parse()
        .map_err(|_| BundlerError::Npm(format!("Invalid major version in '{raw}'")))?;

    let minor = if parts.len() >= 2 && !is_wildcard_part(parts[1]) {
        Some(
            parts[1]
                .parse::<u64>()
                .map_err(|_| BundlerError::Npm(format!("Invalid minor version in '{raw}'")))?,
        )
    } else {
        None
    };

    let patch = if parts.len() == 3 && !is_wildcard_part(parts[2]) {
        Some(
            parts[2]
                .parse::<u64>()
                .map_err(|_| BundlerError::Npm(format!("Invalid patch version in '{raw}'")))?,
        )
    } else {
        None
    };

    Ok(PartialVersion {
        major,
        minor,
        patch,
        suffix,
    })
}

fn format_full_version(major: u64, minor: u64, patch: u64, suffix: Option<&str>) -> String {
    match suffix {
        Some(s) => format!("{major}.{minor}.{patch}{s}"),
        None => format!("{major}.{minor}.{patch}"),
    }
}

/// Convert a single npm comparator token into one or more `semver` crate comparator clauses.
fn npm_comparator_to_semver_clauses(token: &str) -> Result<Vec<String>> {
    let trimmed = token.trim();
    if trimmed.is_empty() || is_wildcard_part(trimmed) {
        return Ok(vec!["*".to_string()]);
    }

    let (op, rest) = if let Some(r) = trimmed.strip_prefix(">=") {
        (">=", r.trim())
    } else if let Some(r) = trimmed.strip_prefix("<=") {
        ("<=", r.trim())
    } else if let Some(r) = trimmed.strip_prefix('>') {
        (">", r.trim())
    } else if let Some(r) = trimmed.strip_prefix('<') {
        ("<", r.trim())
    } else if let Some(r) = trimmed.strip_prefix('=') {
        ("=", r.trim())
    } else if let Some(r) = trimmed.strip_prefix('^') {
        ("^", r.trim())
    } else if let Some(r) = trimmed.strip_prefix('~') {
        ("~", r.trim())
    } else {
        ("", trimmed)
    };

    if is_wildcard_part(rest) {
        return Ok(vec!["*".to_string()]);
    }

    let PartialVersion {
        major,
        minor,
        patch,
        suffix,
    } = parse_partial_version(rest)?;
    let suffix_ref = suffix.as_deref();

    let checked_inc = |val: u64, label: &str| -> Result<u64> {
        val.checked_add(1)
            .ok_or_else(|| BundlerError::Npm(format!("Semver {label} component overflow: {val}")))
    };

    let clauses = match op {
        "" | "=" => match (minor, patch) {
            (Some(m), Some(p)) => {
                vec![format!("={}", format_full_version(major, m, p, suffix_ref))]
            }
            (Some(m), None) => vec![
                format!(">={major}.{m}.0"),
                format!("<{major}.{}.0", checked_inc(m, "minor")?),
            ],
            (None, _) => vec![
                format!(">={major}.0.0"),
                format!("<{}.0.0", checked_inc(major, "major")?),
            ],
        },
        "^" => match (minor, patch) {
            (Some(m), Some(p)) => {
                vec![format!("^{}", format_full_version(major, m, p, suffix_ref))]
            }
            (Some(m), None) => {
                if major == 0 {
                    vec![
                        format!(">=0.{m}.0"),
                        format!("<0.{}.0", checked_inc(m, "minor")?),
                    ]
                } else {
                    vec![
                        format!(">={major}.{m}.0"),
                        format!("<{}.0.0", checked_inc(major, "major")?),
                    ]
                }
            }
            (None, _) => vec![
                format!(">={major}.0.0"),
                format!("<{}.0.0", checked_inc(major, "major")?),
            ],
        },
        "~" => match (minor, patch) {
            (Some(m), Some(p)) => {
                vec![format!("~{}", format_full_version(major, m, p, suffix_ref))]
            }
            (Some(m), None) => vec![
                format!(">={major}.{m}.0"),
                format!("<{major}.{}.0", checked_inc(m, "minor")?),
            ],
            (None, _) => vec![
                format!(">={major}.0.0"),
                format!("<{}.0.0", checked_inc(major, "major")?),
            ],
        },
        ">=" => match (minor, patch) {
            (Some(m), Some(p)) => vec![format!(
                ">={}",
                format_full_version(major, m, p, suffix_ref)
            )],
            (Some(m), None) => vec![format!(">={major}.{m}.0")],
            (None, _) => vec![format!(">={major}.0.0")],
        },
        "<=" => match (minor, patch) {
            (Some(m), Some(p)) => vec![format!(
                "<={}",
                format_full_version(major, m, p, suffix_ref)
            )],
            (Some(m), None) => vec![format!("<{major}.{}.0", checked_inc(m, "minor")?)],
            (None, _) => vec![format!("<{}.0.0", checked_inc(major, "major")?)],
        },
        ">" => match (minor, patch) {
            (Some(m), Some(p)) => {
                vec![format!(">{}", format_full_version(major, m, p, suffix_ref))]
            }
            (Some(m), None) => vec![format!(">={major}.{}.0", checked_inc(m, "minor")?)],
            (None, _) => vec![format!(">={}.0.0", checked_inc(major, "major")?)],
        },
        "<" => match (minor, patch) {
            (Some(m), Some(p)) => {
                vec![format!("<{}", format_full_version(major, m, p, suffix_ref))]
            }
            (Some(m), None) => vec![format!("<{major}.{m}.0")],
            (None, _) => vec![format!("<{major}.0.0")],
        },
        _ => unreachable!(),
    };

    Ok(clauses)
}

/// Evaluate whether `version` satisfies an npm semver range expression.
pub(crate) fn matches_npm_range(version: &Version, range: &str) -> Result<bool> {
    let trimmed = range.trim();
    if trimmed.is_empty()
        || trimmed == "*"
        || trimmed.eq_ignore_ascii_case("x")
        || trimmed == "latest"
    {
        return Ok(version.pre.is_empty());
    }

    for branch in trimmed.split("||") {
        let branch = branch.trim();
        if branch.is_empty() {
            continue;
        }

        let mut clauses: Vec<String> = Vec::new();
        if let Some((lhs, rhs)) = branch.split_once(" - ") {
            let l = parse_partial_version(lhs)?;
            clauses.push(format!(
                ">={}",
                format_full_version(
                    l.major,
                    l.minor.unwrap_or(0),
                    l.patch.unwrap_or(0),
                    l.suffix.as_deref(),
                )
            ));
            let r = parse_partial_version(rhs)?;
            match (r.minor, r.patch) {
                (Some(m), Some(p)) => clauses.push(format!(
                    "<={}",
                    format_full_version(r.major, m, p, r.suffix.as_deref())
                )),
                (Some(m), None) => {
                    let next_m = m.checked_add(1).ok_or_else(|| {
                        BundlerError::Npm(format!("Semver minor component overflow: {m}"))
                    })?;
                    clauses.push(format!("<{}.{next_m}.0", r.major));
                }
                (None, _) => {
                    let next_maj = r.major.checked_add(1).ok_or_else(|| {
                        BundlerError::Npm(format!("Semver major component overflow: {}", r.major))
                    })?;
                    clauses.push(format!("<{next_maj}.0.0"));
                }
            }
        } else {
            let raw_tokens: Vec<&str> = branch.split_whitespace().collect();
            let mut merged_tokens: Vec<String> = Vec::new();
            let mut idx = 0;
            while idx < raw_tokens.len() {
                let tok = raw_tokens[idx];
                if matches!(tok, ">=" | "<=" | ">" | "<" | "=" | "^" | "~")
                    && idx + 1 < raw_tokens.len()
                {
                    merged_tokens.push(format!("{tok}{}", raw_tokens[idx + 1]));
                    idx += 2;
                } else {
                    merged_tokens.push(tok.to_string());
                    idx += 1;
                }
            }

            for tok in merged_tokens {
                clauses.extend(npm_comparator_to_semver_clauses(&tok)?);
            }
        }

        let req_str = clauses.join(", ");
        let req = VersionReq::parse(&req_str).map_err(|e| {
            BundlerError::Npm(format!(
                "Invalid semver range '{range}' (normalized '{req_str}'): {e}"
            ))
        })?;
        if req.matches(version) {
            return Ok(true);
        }
    }

    Ok(false)
}

/// Verify a tarball payload against a mandatory SHA-512 SRI integrity string.
pub(crate) fn verify_sri_sha512(bytes: &[u8], expected_integrity: &str) -> Result<()> {
    let trimmed = expected_integrity.trim();
    if !trimmed.starts_with("sha512-") || trimmed.len() <= "sha512-".len() {
        return Err(BundlerError::Npm(format!(
            "Missing or unsupported SRI integrity '{expected_integrity}'; sha512-<base64> is required"
        )));
    }
    let digest = Sha512::digest(bytes);
    let actual = format!("sha512-{}", BASE64_STANDARD.encode(digest));
    if actual != trimmed {
        return Err(BundlerError::Npm(format!(
            "SRI SHA-512 integrity mismatch: expected '{trimmed}', computed '{actual}'"
        )));
    }
    Ok(())
}

/// Safely unpack a gzipped npm tarball into `target_dir`, stripping leading `package/`
/// and rejecting absolute paths, `..` traversal, symlinks, hardlinks, and oversized payloads.
pub(crate) fn extract_tarball_safely(tarball_bytes: &[u8], target_dir: &Path) -> Result<()> {
    extract_tarball_safely_with_limit(tarball_bytes, target_dir, MAX_EXTRACT_BYTES)
}

fn extract_tarball_safely_with_limit(
    tarball_bytes: &[u8],
    target_dir: &Path,
    max_extract_bytes: u64,
) -> Result<()> {
    let parent_dir = target_dir.parent().unwrap_or_else(|| Path::new("."));
    fs::create_dir_all(parent_dir)?;
    let base_name = target_dir
        .file_name()
        .and_then(|n| n.to_str())
        .unwrap_or("pkg");
    let staging_dir = tempfile::Builder::new()
        .prefix(&format!(".{base_name}."))
        .suffix(".tmp")
        .tempdir_in(parent_dir)?;

    extract_tarball_into_dir(tarball_bytes, staging_dir.path(), max_extract_bytes)?;

    if target_dir.exists() {
        fs::remove_dir_all(target_dir)?;
    }
    let staging_path = staging_dir.keep();
    if let Err(err) = fs::rename(&staging_path, target_dir) {
        let _ = fs::remove_dir_all(&staging_path);
        return Err(err.into());
    }
    Ok(())
}

fn extract_tarball_into_dir(
    tarball_bytes: &[u8],
    target_dir: &Path,
    max_extract_bytes: u64,
) -> Result<()> {
    let stream_cap = max_extract_bytes
        .saturating_mul(2)
        .saturating_add(4 * 1024 * 1024);
    let gz = GzDecoder::new(tarball_bytes).take(stream_cap);
    let mut archive = Archive::new(gz);
    let entries = archive
        .entries()
        .map_err(|e| BundlerError::Npm(format!("Failed to read tarball entries: {e}")))?;

    let mut extracted_bytes: u64 = 0;
    let mut entry_count: usize = 0;

    for entry_res in entries {
        entry_count += 1;
        if entry_count > MAX_EXTRACT_ENTRIES {
            return Err(BundlerError::Npm(format!(
                "Tarball entry count limit exceeded ({MAX_EXTRACT_ENTRIES} entries)"
            )));
        }
        let entry =
            entry_res.map_err(|e| BundlerError::Npm(format!("Corrupt tarball entry: {e}")))?;
        let entry_type = entry.header().entry_type();

        if matches!(entry_type, EntryType::Symlink | EntryType::Link) {
            return Err(BundlerError::Npm(format!(
                "Refusing to unpack symlink or hardlink entry in tarball: {:?}",
                entry.path().ok()
            )));
        }
        if !matches!(
            entry_type,
            EntryType::Regular
                | EntryType::Directory
                | EntryType::GNULongName
                | EntryType::GNULongLink
                | EntryType::XHeader
                | EntryType::XGlobalHeader
        ) {
            return Err(BundlerError::Npm(format!(
                "Refusing to unpack unsupported tarball entry type: {entry_type:?}"
            )));
        }
        if matches!(
            entry_type,
            EntryType::GNULongName
                | EntryType::GNULongLink
                | EntryType::XHeader
                | EntryType::XGlobalHeader
        ) {
            continue;
        }

        let raw_path = entry
            .path()
            .map_err(|e| BundlerError::Npm(format!("Invalid tarball entry path: {e}")))?
            .into_owned();
        let raw_str = raw_path.to_string_lossy();
        let mut normal_segments: Vec<String> = match parse_relative_posix_components(&raw_str, true)
        {
            Ok(segs) => segs
                .into_iter()
                .map(|seg| seg.to_string_lossy().into_owned())
                .collect(),
            Err(RelativePathError::Empty) => continue,
            Err(RelativePathError::AbsoluteOrBackslash) => {
                return Err(BundlerError::Npm(format!(
                    "Refusing absolute or non-POSIX tarball path: '{raw_str}'"
                )));
            }
            Err(RelativePathError::InvalidSegment) => {
                return Err(BundlerError::Npm(format!(
                    "Refusing tarball entry with invalid path segment: '{raw_str}'"
                )));
            }
            Err(RelativePathError::Traversal | RelativePathError::CurDir) => {
                return Err(BundlerError::Npm(format!(
                    "Refusing path-traversal tarball entry: '{raw_str}'"
                )));
            }
        };

        if normal_segments.first().map(String::as_str) == Some("package") {
            normal_segments.remove(0);
        }
        if normal_segments.is_empty() {
            continue;
        }

        let mut dest = target_dir.to_path_buf();
        for seg in &normal_segments {
            dest.push(seg);
        }

        if !dest.starts_with(target_dir) {
            return Err(BundlerError::Npm(format!(
                "Tarball entry escapes target directory: '{raw_str}'"
            )));
        }

        if entry_type == EntryType::Directory {
            fs::create_dir_all(&dest)?;
        } else {
            if let Some(parent) = dest.parent() {
                fs::create_dir_all(parent)?;
            }
            let mut out_file = fs::OpenOptions::new()
                .write(true)
                .create_new(true)
                .open(&dest)?;
            let remaining = max_extract_bytes.saturating_sub(extracted_bytes);
            let mut limited = entry.take(remaining.saturating_add(1));
            let written = io::copy(&mut limited, &mut out_file)?;
            extracted_bytes = extracted_bytes.saturating_add(written);
            if extracted_bytes > max_extract_bytes {
                drop(out_file);
                let _ = fs::remove_dir_all(target_dir);
                return Err(BundlerError::Npm(format!(
                    "Tarball extraction limit exceeded ({max_extract_bytes} bytes)"
                )));
            }
        }
    }

    Ok(())
}

fn cache_tarball_path(cache_root: &Path, integrity: &str) -> PathBuf {
    let key_hash = hex::encode(Sha256::digest(integrity.as_bytes()));
    cache_root.join("npm").join(format!("{key_hash}.tgz"))
}

fn default_cache_dir() -> PathBuf {
    if let Ok(home) = std::env::var("HOME")
        && !home.is_empty()
    {
        return PathBuf::from(home).join(".cache").join("vertebra");
    }
    std::env::temp_dir().join("vertebra-cache")
}

fn parse_package_name_from_npm_lock_key(key: &str) -> Option<String> {
    if key.is_empty() {
        return None;
    }
    if let Some((_, tail)) = key.rsplit_once("node_modules/")
        && !tail.is_empty()
    {
        return Some(tail.to_string());
    }
    Some(key.to_string())
}

fn default_npm_tarball_url(registry_url: &str, name: &str, version: &str) -> String {
    let base = registry_url.trim_end_matches('/');
    let tarball_stem = name.rsplit('/').next().unwrap_or(name);
    format!("{base}/{name}/-/{tarball_stem}-{version}.tgz")
}

fn is_foreign_lockfile_path(path: &Path) -> bool {
    path.file_name()
        .and_then(|n| n.to_str())
        .is_some_and(|n| n == "package-lock.json" || n == "bun.lock")
}

fn lockfile_entry_depth(key: &str, pkg_name: &str, is_bun: bool) -> usize {
    let hoisted_npm_key = format!("node_modules/{pkg_name}");
    if key == hoisted_npm_key || (is_bun && key == pkg_name) {
        return 0;
    }
    let nm_segments = key.matches("node_modules/").count();
    if nm_segments > 0 {
        return nm_segments + usize::from(!key.starts_with("node_modules/"));
    }
    key.matches('/').count().max(1)
}

/// Strip userinfo (`user:pass@`), query parameters, and fragments before logging URLs in errors.
pub(crate) fn redact_url(raw: &str) -> String {
    if let Ok(mut parsed) = reqwest::Url::parse(raw) {
        let _ = parsed.set_username("");
        let _ = parsed.set_password(None);
        parsed.set_query(None);
        parsed.set_fragment(None);
        return parsed.to_string();
    }
    let without_qf = raw.split(['?', '#']).next().unwrap_or(raw);
    if let Some((scheme, rest)) = without_qf.split_once("://") {
        let (authority, path) = match rest.find('/') {
            Some(idx) => (&rest[..idx], &rest[idx..]),
            None => (rest, ""),
        };
        let host = authority.rsplit_once('@').map_or(authority, |(_, h)| h);
        return format!("{scheme}://{host}{path}");
    }
    without_qf.to_string()
}

/// Parse resolved packages from `vertebra-js.lock`, `package-lock.json` (v2/v3), or `bun.lock`.
pub(crate) fn read_js_lockfile_internal(path: &Path) -> Result<Vec<NpmResolvedPackage>> {
    read_js_lockfile_with_registry(path, DEFAULT_REGISTRY_URL)
}

fn read_js_lockfile_with_registry(
    path: &Path,
    registry_url: &str,
) -> Result<Vec<NpmResolvedPackage>> {
    let effective_registry = {
        let trimmed = registry_url.trim();
        if trimmed.is_empty() {
            DEFAULT_REGISTRY_URL
        } else {
            trimmed
        }
    };
    let raw = fs::read_to_string(path).map_err(|e| {
        BundlerError::Lockfile(format!("Failed to read lockfile '{}': {e}", path.display()))
    })?;

    let is_bun_lock = path
        .file_name()
        .and_then(|n| n.to_str())
        .is_some_and(|n| n == "bun.lock" || n.ends_with(".jsonc"));

    let json_val: serde_json::Value = if is_bun_lock {
        let stripped = strip_jsonc(&raw);
        serde_json::from_str(&stripped).map_err(|e| {
            BundlerError::Lockfile(format!(
                "Failed to parse JSONC lockfile '{}': {e}",
                path.display()
            ))
        })?
    } else {
        serde_json::from_str(&raw).or_else(|_| {
            let stripped = strip_jsonc(&raw);
            serde_json::from_str(&stripped).map_err(|e| {
                BundlerError::Lockfile(format!(
                    "Failed to parse lockfile '{}': {e}",
                    path.display()
                ))
            })
        })?
    };

    let root = json_val.as_object().ok_or_else(|| {
        BundlerError::Lockfile(format!(
            "Lockfile '{}' must be a JSON object",
            path.display()
        ))
    })?;

    let packages_val = root
        .get("packages")
        .and_then(|v| v.as_object())
        .ok_or_else(|| {
            BundlerError::Lockfile(format!(
                "Lockfile '{}' is missing a 'packages' object",
                path.display()
            ))
        })?;

    let lockfile_version = root
        .get("lockfileVersion")
        .and_then(|v| v.as_u64())
        .unwrap_or(1);

    let looks_like_bun = is_bun_lock || packages_val.values().any(|v| v.is_array());
    let looks_like_npm_lock = !looks_like_bun
        && (lockfile_version == 2
            || lockfile_version == 3
            || packages_val.contains_key("")
            || packages_val.keys().any(|k| k.starts_with("node_modules/")));

    let mut by_name: BTreeMap<String, NpmResolvedPackage> = BTreeMap::new();
    let mut by_name_depth: BTreeMap<String, usize> = BTreeMap::new();

    if looks_like_bun {
        for (key, val) in packages_val {
            if key.is_empty() {
                continue;
            }
            if let Some(arr) = val.as_array() {
                let ident = arr.first().and_then(|v| v.as_str()).ok_or_else(|| {
                    BundlerError::Lockfile(format!(
                        "bun.lock entry '{key}' is missing package identifier"
                    ))
                })?;
                let Some((pkg_name, version)) = ident.rsplit_once('@') else {
                    continue;
                };
                if pkg_name.is_empty() || version.is_empty() || version.starts_with("workspace:") {
                    continue;
                }
                let depth = lockfile_entry_depth(key, pkg_name, true);
                if by_name_depth
                    .get(pkg_name)
                    .is_some_and(|&existing_depth| depth >= existing_depth)
                {
                    continue;
                }
                let resolved_raw = arr.get(1).and_then(|v| v.as_str()).unwrap_or("");
                let resolved_url = if resolved_raw.is_empty() {
                    default_npm_tarball_url(effective_registry, pkg_name, version)
                } else {
                    resolved_raw.to_string()
                };
                let mut dependencies = BTreeMap::new();
                if let Some(meta) = arr.get(2).and_then(|v| v.as_object())
                    && let Some(deps) = meta.get("dependencies").and_then(|v| v.as_object())
                {
                    for (dep_k, dep_v) in deps {
                        if let Some(s) = dep_v.as_str() {
                            dependencies.insert(dep_k.clone(), s.to_string());
                        }
                    }
                }
                let integrity = arr
                    .get(3)
                    .and_then(|v| v.as_str())
                    .unwrap_or("")
                    .to_string();
                by_name_depth.insert(pkg_name.to_string(), depth);
                by_name.insert(
                    pkg_name.to_string(),
                    NpmResolvedPackage {
                        name: pkg_name.to_string(),
                        version: version.to_string(),
                        integrity,
                        resolved_url,
                        dependencies,
                    },
                );
            }
        }
    } else if looks_like_npm_lock {
        if lockfile_version != 2 && lockfile_version != 3 {
            return Err(BundlerError::Lockfile(format!(
                "Unsupported package-lock.json lockfileVersion {lockfile_version}; expected 2 or 3"
            )));
        }
        for (key, val) in packages_val {
            if key.is_empty() {
                continue;
            }
            let Some(obj) = val.as_object() else {
                continue;
            };
            let Some(version) = obj.get("version").and_then(|v| v.as_str()) else {
                continue;
            };
            let pkg_name = obj
                .get("name")
                .and_then(|v| v.as_str())
                .map(ToString::to_string)
                .or_else(|| parse_package_name_from_npm_lock_key(key))
                .ok_or_else(|| {
                    BundlerError::Lockfile(format!(
                        "Cannot determine package name for lockfile key '{key}'"
                    ))
                })?;
            let depth = lockfile_entry_depth(key, &pkg_name, false);
            if by_name_depth
                .get(&pkg_name)
                .is_some_and(|&existing_depth| depth >= existing_depth)
            {
                continue;
            }
            let integrity = obj
                .get("integrity")
                .and_then(|v| v.as_str())
                .unwrap_or("")
                .to_string();
            let resolved_url = obj
                .get("resolved")
                .and_then(|v| v.as_str())
                .filter(|s| !s.is_empty())
                .map(ToString::to_string)
                .unwrap_or_else(|| default_npm_tarball_url(effective_registry, &pkg_name, version));
            let mut dependencies = BTreeMap::new();
            if let Some(deps) = obj.get("dependencies").and_then(|v| v.as_object()) {
                for (dep_k, dep_v) in deps {
                    if let Some(s) = dep_v.as_str() {
                        dependencies.insert(dep_k.clone(), s.to_string());
                    }
                }
            }
            by_name_depth.insert(pkg_name.clone(), depth);
            by_name.insert(
                pkg_name.clone(),
                NpmResolvedPackage {
                    name: pkg_name,
                    version: version.to_string(),
                    integrity,
                    resolved_url,
                    dependencies,
                },
            );
        }
    } else {
        let parsed: VertebraLockfile = serde_json::from_value(json_val).map_err(|e| {
            BundlerError::Lockfile(format!(
                "Invalid vertebra-js.lock format in '{}': {e}",
                path.display()
            ))
        })?;
        if parsed.lockfile_version != 1 {
            return Err(BundlerError::Lockfile(format!(
                "Unsupported vertebra-js.lock lockfileVersion {}; expected 1",
                parsed.lockfile_version
            )));
        }
        for (key, entry) in parsed.packages {
            let pkg_name = entry.name.unwrap_or(key);
            by_name.insert(
                pkg_name.clone(),
                NpmResolvedPackage {
                    name: pkg_name,
                    version: entry.version,
                    integrity: entry.integrity,
                    resolved_url: entry.resolved,
                    dependencies: entry.dependencies,
                },
            );
        }
    }

    Ok(by_name.into_values().collect())
}

fn write_vertebra_lockfile(path: &Path, packages: &[NpmResolvedPackage]) -> Result<()> {
    let mut pkg_map = BTreeMap::new();
    for pkg in packages {
        pkg_map.insert(
            pkg.name.clone(),
            VertebraLockPackage {
                name: None,
                version: pkg.version.clone(),
                integrity: pkg.integrity.clone(),
                resolved: pkg.resolved_url.clone(),
                dependencies: pkg.dependencies.clone(),
            },
        );
    }
    let doc = VertebraLockfile {
        lockfile_version: 1,
        packages: pkg_map,
    };
    let mut serialized = serde_json::to_string_pretty(&doc)
        .map_err(|e| BundlerError::Lockfile(format!("Failed to serialize lockfile: {e}")))?;
    serialized.push('\n');
    if let Some(parent) = path.parent()
        && !parent.as_os_str().is_empty()
    {
        fs::create_dir_all(parent)?;
    }
    fs::write(path, serialized)?;
    Ok(())
}

/// Check whether `locked` satisfies all `root_deps` and their transitive dependencies.
/// Returns `Ok(Some(subset))` containing the exact reachable packages if satisfied, or `Err(reason)` if not.
fn verify_lockfile_satisfies(
    root_deps: &BTreeMap<String, String>,
    locked: &BTreeMap<String, NpmResolvedPackage>,
) -> std::result::Result<BTreeMap<String, NpmResolvedPackage>, String> {
    let mut reachable: BTreeMap<String, NpmResolvedPackage> = BTreeMap::new();
    let mut queue: VecDeque<(String, String)> = root_deps
        .iter()
        .map(|(k, v)| (k.clone(), v.clone()))
        .collect();
    let mut checked: HashSet<(String, String)> = HashSet::new();

    while let Some((name, range)) = queue.pop_front() {
        if !checked.insert((name.clone(), range.clone())) {
            continue;
        }
        let pkg = locked
            .get(&name)
            .ok_or_else(|| format!("Dependency '{name}@{range}' is missing from lockfile"))?;
        let ver = Version::parse(&pkg.version)
            .map_err(|e| format!("Invalid locked version '{}' for '{name}': {e}", pkg.version))?;
        let ok = matches_npm_range(&ver, &range)
            .map_err(|e| format!("Invalid range '{range}' for '{name}': {e}"))?;
        if !ok {
            return Err(format!(
                "Locked version '{}@{}' does not satisfy range '{range}'",
                name, pkg.version
            ));
        }
        reachable.entry(name).or_insert_with(|| {
            for (dep_name, dep_range) in &pkg.dependencies {
                queue.push_back((dep_name.clone(), dep_range.clone()));
            }
            pkg.clone()
        });
    }

    Ok(reachable)
}

async fn fetch_packument(
    client: &reqwest::Client,
    registry_url: &str,
    name: &str,
) -> Result<RegistryPackument> {
    let encoded = encode_registry_package_name(name);
    let url = format!("{}/{}", registry_url.trim_end_matches('/'), encoded);
    let safe_url = redact_url(&url);
    let resp = client
        .get(&url)
        .header(
            reqwest::header::ACCEPT,
            "application/vnd.npm.install-v1+json, application/json",
        )
        .send()
        .await
        .map_err(|e| {
            BundlerError::Npm(format!(
                "Failed to fetch packument for '{name}' from '{safe_url}': {}",
                e.without_url()
            ))
        })?;

    let status = resp.status();
    if !status.is_success() {
        return Err(BundlerError::Npm(format!(
            "Registry returned HTTP {status} for package '{name}' at '{safe_url}'"
        )));
    }

    resp.json::<RegistryPackument>().await.map_err(|e| {
        BundlerError::Npm(format!(
            "Failed to parse packument JSON for '{name}' from '{safe_url}': {}",
            e.without_url()
        ))
    })
}

fn version_satisfies_constraint(
    ver: &Version,
    ver_str: &str,
    constraint: &str,
    packument: Option<&RegistryPackument>,
) -> Result<bool> {
    let trimmed = constraint.trim();
    if let Some(pack) = packument
        && let Some(tag_ver) = pack.dist_tags.get(trimmed)
    {
        return Ok(ver_str == tag_ver || Version::parse(tag_ver).ok().as_ref() == Some(ver));
    }
    matches_npm_range(ver, trimmed)
}

fn version_satisfies_all(
    ver: &Version,
    ver_str: &str,
    constraints: &[String],
    packument: Option<&RegistryPackument>,
) -> Result<bool> {
    for constraint in constraints {
        if !version_satisfies_constraint(ver, ver_str, constraint, packument)? {
            return Ok(false);
        }
    }
    Ok(true)
}

fn select_version_from_packument<'a>(
    name: &str,
    constraints: &[String],
    packument: &'a RegistryPackument,
) -> Result<&'a RegistryVersionMeta> {
    let mut best: Option<(Version, &'a RegistryVersionMeta)> = None;
    for (ver_str, meta) in &packument.versions {
        let Ok(ver) = Version::parse(ver_str) else {
            continue;
        };
        if version_satisfies_all(&ver, ver_str, constraints, Some(packument))? {
            let replace = match &best {
                Some((current_best, _)) => ver > *current_best,
                None => true,
            };
            if replace {
                best = Some((ver, meta));
            }
        }
    }

    best.map(|(_, meta)| meta).ok_or_else(|| {
        if constraints.len() > 1 {
            BundlerError::Npm(format!(
                "Dependency version conflict for '{name}': no published version satisfies all constraints [{}]",
                constraints.join(", ")
            ))
        } else {
            let range = constraints.first().map(String::as_str).unwrap_or("");
            BundlerError::Npm(format!(
                "No published version of '{name}' satisfies range '{range}'"
            ))
        }
    })
}

async fn resolve_dependency_graph(
    client: &reqwest::Client,
    registry_url: &str,
    root_deps: &BTreeMap<String, String>,
    existing_locked: &BTreeMap<String, NpmResolvedPackage>,
) -> Result<BTreeMap<String, NpmResolvedPackage>> {
    let mut resolved: BTreeMap<String, NpmResolvedPackage> = BTreeMap::new();
    let mut packument_cache: BTreeMap<String, RegistryPackument> = BTreeMap::new();
    let mut constraints: BTreeMap<String, BTreeMap<String, String>> = BTreeMap::new();
    let mut queue: VecDeque<(String, String, String)> = root_deps
        .iter()
        .map(|(k, v)| (String::new(), k.clone(), v.clone()))
        .collect();

    while let Some((source, name, range)) = queue.pop_front() {
        validate_package_name(&name)?;
        if !source.is_empty() && !resolved.contains_key(&source) {
            continue;
        }
        if let Some(src_pkg) = resolved.get(&source)
            && src_pkg.dependencies.get(&name) != Some(&range)
        {
            continue;
        }

        let pkg_constraints = constraints.entry(name.clone()).or_default();
        let inserted_or_changed = pkg_constraints.get(&source) != Some(&range);
        pkg_constraints.insert(source, range);
        let mut active_constraints: Vec<String> = Vec::new();
        for c in pkg_constraints.values() {
            if !active_constraints.contains(c) {
                active_constraints.push(c.clone());
            }
        }

        if let Some(already) = resolved.get(&name) {
            if !inserted_or_changed {
                continue;
            }
            let ver = Version::parse(&already.version).map_err(|e| {
                BundlerError::Npm(format!("Invalid version '{}': {e}", already.version))
            })?;
            let cached_pack = packument_cache.get(&name);
            match version_satisfies_all(&ver, &already.version, &active_constraints, cached_pack) {
                Ok(true) => continue,
                Ok(false) => {}
                Err(e) if cached_pack.is_some() => return Err(e),
                Err(_) => {}
            }
        }

        // Reuse locked entry if it satisfies all active constraints and has valid sha512 integrity.
        let selected_pkg = if let Some(locked_pkg) = existing_locked.get(&name)
            && let Ok(ver) = Version::parse(&locked_pkg.version)
            && version_satisfies_all(
                &ver,
                &locked_pkg.version,
                &active_constraints,
                packument_cache.get(&name),
            )
            .unwrap_or(false)
            && locked_pkg.integrity.starts_with("sha512-")
        {
            locked_pkg.clone()
        } else {
            if !packument_cache.contains_key(&name) {
                let mut batch = vec![name.clone()];
                let mut seen_batch: HashSet<String> = HashSet::new();
                seen_batch.insert(name.clone());
                for (q_src, q_name, q_range) in &queue {
                    if batch.len() >= MAX_CONCURRENT_NPM_FETCHES {
                        break;
                    }
                    if validate_package_name(q_name).is_err() {
                        continue;
                    }
                    if !q_src.is_empty() && !resolved.contains_key(q_src) {
                        continue;
                    }
                    if let Some(src_pkg) = resolved.get(q_src)
                        && src_pkg.dependencies.get(q_name) != Some(q_range)
                    {
                        continue;
                    }
                    if packument_cache.contains_key(q_name) || !seen_batch.insert(q_name.clone()) {
                        continue;
                    }
                    let locked_ok = existing_locked.get(q_name).is_some_and(|locked_pkg| {
                        locked_pkg.integrity.starts_with("sha512-")
                            && Version::parse(&locked_pkg.version).is_ok_and(|ver| {
                                version_satisfies_constraint(
                                    &ver,
                                    &locked_pkg.version,
                                    q_range,
                                    None,
                                )
                                .unwrap_or(false)
                            })
                    });
                    if !locked_ok {
                        batch.push(q_name.clone());
                    }
                }
                if batch.len() == 1 {
                    let pack = fetch_packument(client, registry_url, &name).await?;
                    packument_cache.insert(name.clone(), pack);
                } else {
                    let mut join_set = JoinSet::new();
                    for pkg_name in batch {
                        let http = client.clone();
                        let registry = registry_url.to_string();
                        join_set.spawn(async move {
                            let pack = fetch_packument(&http, &registry, &pkg_name).await?;
                            Ok::<_, BundlerError>((pkg_name, pack))
                        });
                    }
                    while let Some(joined) = join_set.join_next().await {
                        match joined {
                            Ok(Ok((pkg_name, pack))) => {
                                packument_cache.insert(pkg_name, pack);
                            }
                            Ok(Err(err)) => {
                                join_set.abort_all();
                                return Err(err);
                            }
                            Err(err) => {
                                join_set.abort_all();
                                return Err(BundlerError::Npm(format!(
                                    "Metadata fetch task failed: {err}"
                                )));
                            }
                        }
                    }
                }
            }

            let packument = &packument_cache[&name];
            let meta = select_version_from_packument(&name, &active_constraints, packument)?;
            let integrity = meta.dist.integrity.clone().unwrap_or_default();
            if !integrity.starts_with("sha512-") {
                return Err(BundlerError::Npm(format!(
                    "Package '{}@{}' is missing a sha512 SRI integrity digest",
                    name, meta.version
                )));
            }

            NpmResolvedPackage {
                name: name.clone(),
                version: meta.version.clone(),
                integrity,
                resolved_url: meta.dist.tarball.clone(),
                dependencies: meta.dependencies.clone(),
            }
        };

        if let Some(prev_pkg) = resolved.get(&name)
            && prev_pkg.version != selected_pkg.version
        {
            for old_dep in prev_pkg.dependencies.keys() {
                if let Some(dep_map) = constraints.get_mut(old_dep) {
                    dep_map.remove(&name);
                }
            }
        }

        for (dep_name, dep_range) in &selected_pkg.dependencies {
            queue.push_back((name.clone(), dep_name.clone(), dep_range.clone()));
        }
        resolved.insert(name, selected_pkg);
    }

    // Retain only packages reachable from root_deps so re-resolved versions do not leave orphans.
    let mut reachable: BTreeMap<String, NpmResolvedPackage> = BTreeMap::new();
    let mut walk: VecDeque<String> = root_deps.keys().cloned().collect();
    while let Some(pkg_name) = walk.pop_front() {
        if reachable.contains_key(&pkg_name) {
            continue;
        }
        if let Some(pkg) = resolved.get(&pkg_name) {
            for dep_name in pkg.dependencies.keys() {
                walk.push_back(dep_name.clone());
            }
            reachable.insert(pkg_name, pkg.clone());
        }
    }

    Ok(reachable)
}

async fn download_tarball(
    client: &reqwest::Client,
    allowed_registry_url: &str,
    pkg: &NpmResolvedPackage,
) -> Result<Vec<u8>> {
    let allowed_origin = parse_registry_origin(allowed_registry_url)?;
    let safe_url = redact_url(&pkg.resolved_url);
    let parsed_url = reqwest::Url::parse(&pkg.resolved_url).map_err(|e| {
        BundlerError::Npm(format!(
            "Invalid tarball URL '{safe_url}' for '{}@{}': {e}",
            pkg.name, pkg.version
        ))
    })?;
    if !matches!(parsed_url.scheme(), "http" | "https") {
        return Err(BundlerError::Npm(format!(
            "Refusing tarball URL with unsupported scheme '{}' for '{}@{}'",
            parsed_url.scheme(),
            pkg.name,
            pkg.version
        )));
    }
    if !url_matches_origin(&parsed_url, &allowed_origin) {
        return Err(BundlerError::Npm(format!(
            "Refusing tarball URL '{safe_url}' outside configured registry origin for '{}@{}'",
            pkg.name, pkg.version
        )));
    }
    let mut resp = client.get(parsed_url).send().await.map_err(|e| {
        BundlerError::Npm(format!(
            "Failed to download tarball for '{}@{}' from '{safe_url}': {}",
            pkg.name,
            pkg.version,
            e.without_url()
        ))
    })?;
    let status = resp.status();
    if !status.is_success() {
        return Err(BundlerError::Npm(format!(
            "Tarball download returned HTTP {status} for '{}@{}' at '{safe_url}'",
            pkg.name, pkg.version
        )));
    }
    if let Some(len) = resp.content_length()
        && len > MAX_TARBALL_DOWNLOAD_BYTES
    {
        return Err(BundlerError::Npm(format!(
            "Tarball for '{}@{}' exceeds download limit ({MAX_TARBALL_DOWNLOAD_BYTES} bytes)",
            pkg.name, pkg.version
        )));
    }
    let mut out = Vec::new();
    while let Some(chunk) = resp.chunk().await.map_err(|e| {
        BundlerError::Npm(format!(
            "Failed reading tarball body for '{}@{}': {}",
            pkg.name,
            pkg.version,
            e.without_url()
        ))
    })? {
        if (out.len() as u64).saturating_add(chunk.len() as u64) > MAX_TARBALL_DOWNLOAD_BYTES {
            return Err(BundlerError::Npm(format!(
                "Tarball for '{}@{}' exceeds download limit ({MAX_TARBALL_DOWNLOAD_BYTES} bytes)",
                pkg.name, pkg.version
            )));
        }
        out.extend_from_slice(&chunk);
    }
    Ok(out)
}

fn write_cache_atomic(cache_path: &Path, bytes: &[u8]) -> Result<()> {
    let parent = cache_path.parent().unwrap_or_else(|| Path::new("."));
    fs::create_dir_all(parent)?;
    let mut tmp = tempfile::NamedTempFile::new_in(parent)?;
    tmp.write_all(bytes)?;
    tmp.flush()?;
    tmp.persist(cache_path)
        .map_err(|err| BundlerError::Io(err.error))?;
    Ok(())
}

fn install_npm_packages_internal(config: &NpmInstallConfig) -> Result<NpmInstallResult> {
    let start = Instant::now();
    let project_dir = PathBuf::from(&config.project_dir);
    let lockfile_path = match &config.lockfile_path {
        Some(p) => PathBuf::from(p),
        None => project_dir.join("vertebra-js.lock"),
    };
    let cache_root = match &config.cache_dir {
        Some(p) => PathBuf::from(p),
        None => default_cache_dir(),
    };

    let mut root_deps = BTreeMap::new();
    if config.include_dev {
        for (name, range) in &config.dev_dependencies {
            validate_package_name(name)?;
            root_deps.insert(name.clone(), range.clone());
        }
    }
    for (name, range) in &config.dependencies {
        validate_package_name(name)?;
        root_deps.insert(name.clone(), range.clone());
    }

    let existing_locked: BTreeMap<String, NpmResolvedPackage> = if lockfile_path.exists() {
        read_js_lockfile_with_registry(&lockfile_path, &config.registry_url)?
            .into_iter()
            .map(|p| (p.name.clone(), p))
            .collect()
    } else if config.frozen {
        return Err(BundlerError::Lockfile(format!(
            "Frozen lockfile mode requires an existing lockfile at '{}'",
            lockfile_path.display()
        )));
    } else {
        BTreeMap::new()
    };

    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .map_err(|e| BundlerError::Npm(format!("Failed to initialize async runtime: {e}")))?;

    let client = if !config.offline {
        Some(build_npm_http_client(&config.registry_url)?)
    } else {
        None
    };

    let resolved_map = match verify_lockfile_satisfies(&root_deps, &existing_locked) {
        Ok(satisfied) => satisfied,
        Err(reason) => {
            if config.frozen {
                return Err(BundlerError::Lockfile(format!(
                    "Frozen lockfile check failed: {reason}"
                )));
            }
            if config.offline {
                return Err(BundlerError::Npm(format!(
                    "Offline mode cannot resolve missing dependencies from registry: {reason}"
                )));
            }
            let http = client.as_ref().ok_or_else(|| {
                BundlerError::Npm("HTTP client unavailable in offline mode".to_string())
            })?;
            rt.block_on(resolve_dependency_graph(
                http,
                &config.registry_url,
                &root_deps,
                &existing_locked,
            ))?
        }
    };

    let node_modules_dir = project_dir.join("node_modules");
    fs::create_dir_all(&node_modules_dir)?;

    let mut from_cache_count = 0usize;
    let mut downloaded_count = 0usize;
    let resolved_packages: Vec<NpmResolvedPackage> = resolved_map.into_values().collect();
    let mut package_tarballs: Vec<Option<Vec<u8>>> = vec![None; resolved_packages.len()];
    let mut pending_downloads: Vec<(usize, NpmResolvedPackage, PathBuf)> = Vec::new();

    for (idx, pkg) in resolved_packages.iter().enumerate() {
        validate_package_name(&pkg.name)?;
        if !pkg.integrity.starts_with("sha512-") {
            return Err(BundlerError::Npm(format!(
                "Package '{}@{}' lacks mandatory sha512 SRI integrity",
                pkg.name, pkg.version
            )));
        }

        let cache_path = cache_tarball_path(&cache_root, &pkg.integrity);
        if cache_path.exists() {
            let mut bytes = Vec::new();
            fs::File::open(&cache_path)?.read_to_end(&mut bytes)?;
            verify_sri_sha512(&bytes, &pkg.integrity)?;
            from_cache_count += 1;
            package_tarballs[idx] = Some(bytes);
        } else {
            if config.offline {
                return Err(BundlerError::Npm(format!(
                    "Offline cache miss for '{}@{}' (expected cache entry '{}')",
                    pkg.name,
                    pkg.version,
                    cache_path.display()
                )));
            }
            pending_downloads.push((idx, pkg.clone(), cache_path));
        }
    }

    if !pending_downloads.is_empty() {
        let http = client.as_ref().ok_or_else(|| {
            BundlerError::Npm("HTTP client unavailable in offline mode".to_string())
        })?;
        let registry_url = config.registry_url.clone();
        let downloaded = rt.block_on(async {
            let mut join_set = JoinSet::new();
            let mut iter = pending_downloads.into_iter();
            let mut results = Vec::new();
            for _ in 0..MAX_CONCURRENT_NPM_FETCHES {
                let Some((idx, pkg, cache_path)) = iter.next() else {
                    break;
                };
                let client = http.clone();
                let allowed_registry = registry_url.clone();
                join_set.spawn(async move {
                    let bytes = download_tarball(&client, &allowed_registry, &pkg).await?;
                    Ok::<_, BundlerError>((idx, pkg, cache_path, bytes))
                });
            }
            while let Some(joined) = join_set.join_next().await {
                match joined {
                    Ok(Ok(item)) => {
                        results.push(item);
                        if let Some((idx, pkg, cache_path)) = iter.next() {
                            let client = http.clone();
                            let allowed_registry = registry_url.clone();
                            join_set.spawn(async move {
                                let bytes =
                                    download_tarball(&client, &allowed_registry, &pkg).await?;
                                Ok::<_, BundlerError>((idx, pkg, cache_path, bytes))
                            });
                        }
                    }
                    Ok(Err(err)) => {
                        join_set.abort_all();
                        return Err(err);
                    }
                    Err(err) => {
                        join_set.abort_all();
                        return Err(BundlerError::Npm(format!(
                            "Tarball download task failed: {err}"
                        )));
                    }
                }
            }
            Ok::<_, BundlerError>(results)
        })?;
        for (idx, pkg, cache_path, bytes) in downloaded {
            verify_sri_sha512(&bytes, &pkg.integrity)?;
            write_cache_atomic(&cache_path, &bytes)?;
            downloaded_count += 1;
            package_tarballs[idx] = Some(bytes);
        }
    }

    for (pkg, maybe_bytes) in resolved_packages.iter().zip(package_tarballs) {
        let Some(tarball_bytes) = maybe_bytes else {
            return Err(BundlerError::Npm(format!(
                "Missing tarball payload for '{}@{}'",
                pkg.name, pkg.version
            )));
        };
        let target_dir = node_modules_dir.join(&pkg.name);
        extract_tarball_safely(&tarball_bytes, &target_dir)?;
    }

    let output_lockfile_path = if !config.frozen && is_foreign_lockfile_path(&lockfile_path) {
        project_dir.join("vertebra-js.lock")
    } else {
        lockfile_path
    };

    if !config.frozen {
        write_vertebra_lockfile(&output_lockfile_path, &resolved_packages)?;
    }

    let duration_ms = start.elapsed().as_millis() as u64;
    Ok(NpmInstallResult {
        packages: resolved_packages,
        lockfile_path: output_lockfile_path.to_string_lossy().into_owned(),
        from_cache_count,
        downloaded_count,
        duration_ms,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use flate2::Compression;
    use flate2::write::GzEncoder;
    use std::collections::HashMap;
    use std::io::{BufRead, BufReader, Write};
    use std::net::TcpListener;
    use std::sync::atomic::{AtomicBool, Ordering};
    use tempfile::TempDir;

    fn build_tgz(files: &[(&str, &[u8])]) -> (Vec<u8>, String) {
        let mut tar_buf = Vec::new();
        {
            let mut builder = tar::Builder::new(&mut tar_buf);
            for (path, content) in files {
                let mut header = tar::Header::new_gnu();
                header.set_size(content.len() as u64);
                header.set_mode(0o644);
                header.set_cksum();
                builder.append_data(&mut header, path, *content).unwrap();
            }
            builder.finish().unwrap();
        }
        let mut gz = GzEncoder::new(Vec::new(), Compression::default());
        gz.write_all(&tar_buf).unwrap();
        let tgz = gz.finish().unwrap();
        let integrity = format!("sha512-{}", BASE64_STANDARD.encode(Sha512::digest(&tgz)));
        (tgz, integrity)
    }

    fn build_malicious_raw_tgz(
        entry_name: &str,
        entry_type: EntryType,
        link_name: Option<&str>,
    ) -> Vec<u8> {
        let mut tar_buf = Vec::new();
        {
            let mut header = tar::Header::new_gnu();
            header.set_entry_type(entry_type);
            let payload: &[u8] = if entry_type == EntryType::Regular {
                b"pwned"
            } else {
                b""
            };
            header.set_size(payload.len() as u64);
            header.set_mode(0o644);
            // Write raw path directly into the 100-byte name field so tar::Builder doesn't reject `..` or `/`.
            let name_bytes = entry_name.as_bytes();
            let raw = header.as_mut_bytes();
            raw[..name_bytes.len()].copy_from_slice(name_bytes);
            if let Some(link) = link_name {
                let link_bytes = link.as_bytes();
                raw[157..157 + link_bytes.len()].copy_from_slice(link_bytes);
            }
            header.set_cksum();
            tar_buf.extend_from_slice(header.as_bytes());
            if !payload.is_empty() {
                tar_buf.extend_from_slice(payload);
                let pad = (512 - (payload.len() % 512)) % 512;
                tar_buf.resize(tar_buf.len() + pad, 0);
            }
            tar_buf.resize(tar_buf.len() + 1024, 0);
        }
        let mut gz = GzEncoder::new(Vec::new(), Compression::default());
        gz.write_all(&tar_buf).unwrap();
        gz.finish().unwrap()
    }

    struct MockRegistry {
        base_url: String,
        stop: Arc<AtomicBool>,
        handle: Option<std::thread::JoinHandle<()>>,
    }

    impl MockRegistry {
        fn start(routes: HashMap<String, (String, Vec<u8>)>) -> Self {
            let listener = TcpListener::bind("127.0.0.1:0").unwrap();
            let addr = listener.local_addr().unwrap();
            listener.set_nonblocking(true).unwrap();
            let stop = Arc::new(AtomicBool::new(false));
            let stop_flag = stop.clone();

            let handle = std::thread::spawn(move || {
                while !stop_flag.load(Ordering::Relaxed) {
                    match listener.accept() {
                        Ok((mut stream, _)) => {
                            stream.set_nonblocking(false).ok();
                            let mut reader = BufReader::new(stream.try_clone().unwrap());
                            let mut req_line = String::new();
                            if reader.read_line(&mut req_line).is_ok() {
                                let path = req_line
                                    .split_whitespace()
                                    .nth(1)
                                    .unwrap_or("/")
                                    .to_string();
                                // Drain headers
                                loop {
                                    let mut line = String::new();
                                    if reader.read_line(&mut line).unwrap_or(0) == 0
                                        || line == "\r\n"
                                    {
                                        break;
                                    }
                                }
                                if let Some((content_type, body)) = routes.get(&path) {
                                    let resp = format!(
                                        "HTTP/1.1 200 OK\r\nContent-Type: {content_type}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                                        body.len()
                                    );
                                    let _ = stream.write_all(resp.as_bytes());
                                    let _ = stream.write_all(body);
                                } else {
                                    let body = b"not found";
                                    let resp = format!(
                                        "HTTP/1.1 404 Not Found\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                                        body.len()
                                    );
                                    let _ = stream.write_all(resp.as_bytes());
                                    let _ = stream.write_all(body);
                                }
                            }
                        }
                        Err(ref e) if e.kind() == io::ErrorKind::WouldBlock => {
                            std::thread::sleep(Duration::from_millis(5));
                        }
                        Err(_) => break,
                    }
                }
            });

            Self {
                base_url: format!("http://{addr}"),
                stop,
                handle: Some(handle),
            }
        }
    }

    impl Drop for MockRegistry {
        fn drop(&mut self) {
            self.stop.store(true, Ordering::Relaxed);
            if let Some(h) = self.handle.take() {
                let _ = h.join();
            }
        }
    }

    #[test]
    fn test_npm_semver_ranges() {
        let v123 = Version::parse("1.2.3").unwrap();
        let v199 = Version::parse("1.9.9").unwrap();
        let v200 = Version::parse("2.0.0").unwrap();
        let v025 = Version::parse("0.2.5").unwrap();

        assert!(matches_npm_range(&v123, "^1.0.0").unwrap());
        assert!(matches_npm_range(&v199, "^1.0.0").unwrap());
        assert!(!matches_npm_range(&v200, "^1.0.0").unwrap());

        assert!(matches_npm_range(&v123, "~1.2.0").unwrap());
        assert!(!matches_npm_range(&v199, "~1.2.0").unwrap());

        assert!(matches_npm_range(&v123, "1.2.3").unwrap());
        assert!(!matches_npm_range(&v199, "1.2.3").unwrap());

        assert!(matches_npm_range(&v123, ">=1.0.0 <2.0.0").unwrap());
        assert!(!matches_npm_range(&v200, ">=1.0.0 <2.0.0").unwrap());

        assert!(matches_npm_range(&v200, "^1.0.0 || >=2.0.0 <3.0.0").unwrap());
        assert!(matches_npm_range(&v123, "1.0.0 - 1.5.0").unwrap());
        assert!(!matches_npm_range(&v199, "1.0.0 - 1.5.0").unwrap());
        assert!(matches_npm_range(&v199, "1.0 - 1.9").unwrap());

        assert!(matches_npm_range(&v025, "*").unwrap());
        assert!(matches_npm_range(&v025, "latest").unwrap());
        assert!(matches_npm_range(&v025, "^0.2.0").unwrap());
        assert!(!matches_npm_range(&v025, "^0.3.0").unwrap());
    }

    #[test]
    fn test_install_from_local_registry_cache_frozen_and_offline() {
        let (dep_tgz, dep_sri) = build_tgz(&[
            (
                "package/package.json",
                br#"{"name":"tiny-util","version":"1.2.4","module":"index.js"}"#,
            ),
            ("package/index.js", b"export const double = (n) => n * 2;\n"),
        ]);
        let (root_tgz, root_sri) = build_tgz(&[
            ("package/package.json", br#"{"name":"@acme/math","version":"2.1.0","module":"index.js"}"#),
            ("package/index.js", b"import { double } from 'tiny-util'; export const quad = (n) => double(double(n));\n"),
        ]);

        // Start a mock registry with dynamic base_url by binding first.
        let mut routes: HashMap<String, (String, Vec<u8>)> = HashMap::new();
        let server_listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = server_listener.local_addr().unwrap();
        let base_url = format!("http://{addr}");

        let dep_packument = serde_json::json!({
            "name": "tiny-util",
            "dist-tags": { "latest": "1.2.4" },
            "versions": {
                "1.2.0": {
                    "version": "1.2.0",
                    "dependencies": {},
                    "dist": {
                        "tarball": format!("{base_url}/tarballs/tiny-util-1.2.0.tgz"),
                        "integrity": dep_sri
                    }
                },
                "1.2.4": {
                    "version": "1.2.4",
                    "dependencies": {},
                    "dist": {
                        "tarball": format!("{base_url}/tarballs/tiny-util-1.2.4.tgz"),
                        "integrity": dep_sri
                    }
                },
                "2.0.0": {
                    "version": "2.0.0",
                    "dependencies": {},
                    "dist": {
                        "tarball": format!("{base_url}/tarballs/tiny-util-2.0.0.tgz"),
                        "integrity": dep_sri
                    }
                }
            }
        });
        let root_packument = serde_json::json!({
            "name": "@acme/math",
            "dist-tags": { "latest": "2.1.0" },
            "versions": {
                "2.1.0": {
                    "version": "2.1.0",
                    "dependencies": { "tiny-util": "^1.2.0" },
                    "dist": {
                        "tarball": format!("{base_url}/tarballs/acme-math-2.1.0.tgz"),
                        "integrity": root_sri
                    }
                }
            }
        });

        routes.insert(
            "/@acme%2Fmath".to_string(),
            (
                "application/json".to_string(),
                serde_json::to_vec(&root_packument).unwrap(),
            ),
        );
        routes.insert(
            "/tiny-util".to_string(),
            (
                "application/json".to_string(),
                serde_json::to_vec(&dep_packument).unwrap(),
            ),
        );
        routes.insert(
            "/tarballs/acme-math-2.1.0.tgz".to_string(),
            ("application/gzip".to_string(), root_tgz),
        );
        routes.insert(
            "/tarballs/tiny-util-1.2.4.tgz".to_string(),
            ("application/gzip".to_string(), dep_tgz),
        );

        server_listener.set_nonblocking(true).unwrap();
        let stop = Arc::new(AtomicBool::new(false));
        let stop_flag = stop.clone();
        let server_handle = std::thread::spawn(move || {
            while !stop_flag.load(Ordering::Relaxed) {
                match server_listener.accept() {
                    Ok((mut stream, _)) => {
                        stream.set_nonblocking(false).ok();
                        let mut reader = BufReader::new(stream.try_clone().unwrap());
                        let mut req_line = String::new();
                        if reader.read_line(&mut req_line).is_ok() {
                            let path = req_line
                                .split_whitespace()
                                .nth(1)
                                .unwrap_or("/")
                                .to_string();
                            loop {
                                let mut line = String::new();
                                if reader.read_line(&mut line).unwrap_or(0) == 0 || line == "\r\n" {
                                    break;
                                }
                            }
                            if let Some((ct, body)) = routes.get(&path) {
                                let resp = format!(
                                    "HTTP/1.1 200 OK\r\nContent-Type: {ct}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                                    body.len()
                                );
                                let _ = stream.write_all(resp.as_bytes());
                                let _ = stream.write_all(body);
                            } else {
                                let _ = stream.write_all(b"HTTP/1.1 404 Not Found\r\nContent-Length: 0\r\nConnection: close\r\n\r\n");
                            }
                        }
                    }
                    Err(ref e) if e.kind() == io::ErrorKind::WouldBlock => {
                        std::thread::sleep(Duration::from_millis(5));
                    }
                    Err(_) => break,
                }
            }
        });

        let tmp = TempDir::new().unwrap();
        let cache_dir = tmp.path().join("cache");
        let project_dir = tmp.path().join("app");
        fs::create_dir_all(&project_dir).unwrap();

        let mut deps = BTreeMap::new();
        deps.insert("@acme/math".to_string(), "^2.0.0".to_string());

        let cfg = NpmInstallConfig::new(
            project_dir.to_string_lossy().into_owned(),
            deps.clone(),
            None,
            base_url.clone(),
            Some(cache_dir.to_string_lossy().into_owned()),
            None,
            false,
            false,
            true,
        );

        let res = install_npm_packages_internal(&cfg).unwrap();
        assert_eq!(res.downloaded_count, 2);
        assert_eq!(res.from_cache_count, 0);
        assert_eq!(res.packages.len(), 2);
        assert!(
            project_dir
                .join("node_modules/@acme/math/index.js")
                .exists()
        );
        assert!(project_dir.join("node_modules/tiny-util/index.js").exists());
        assert!(project_dir.join("vertebra-js.lock").exists());

        // Lockfile roundtrip
        let roundtrip = read_js_lockfile_internal(&project_dir.join("vertebra-js.lock")).unwrap();
        assert_eq!(roundtrip.len(), 2);
        assert_eq!(roundtrip[0].name, "@acme/math");
        assert_eq!(roundtrip[1].name, "tiny-util");
        assert_eq!(roundtrip[1].version, "1.2.4");

        // Stop server completely to prove offline + frozen mode never touches the network
        stop.store(true, Ordering::Relaxed);
        server_handle.join().unwrap();

        fs::remove_dir_all(project_dir.join("node_modules")).unwrap();
        let offline_frozen_cfg = NpmInstallConfig::new(
            project_dir.to_string_lossy().into_owned(),
            deps.clone(),
            None,
            base_url.clone(),
            Some(cache_dir.to_string_lossy().into_owned()),
            None,
            true,
            true,
            true,
        );
        let res2 = install_npm_packages_internal(&offline_frozen_cfg).unwrap();
        assert_eq!(res2.downloaded_count, 0);
        assert_eq!(res2.from_cache_count, 2);
        assert!(
            project_dir
                .join("node_modules/@acme/math/index.js")
                .exists()
        );

        // Frozen fails loudly on unsatisfied dependency
        let mut stale_deps = deps.clone();
        stale_deps.insert("@acme/math".to_string(), "^3.0.0".to_string());
        let bad_frozen = NpmInstallConfig::new(
            project_dir.to_string_lossy().into_owned(),
            stale_deps,
            None,
            base_url.clone(),
            Some(cache_dir.to_string_lossy().into_owned()),
            None,
            true,
            true,
            true,
        );
        assert!(matches!(
            install_npm_packages_internal(&bad_frozen),
            Err(BundlerError::Lockfile(_))
        ));

        // Offline fails loudly on cache miss
        let empty_cache = tmp.path().join("empty-cache");
        let miss_offline = NpmInstallConfig::new(
            project_dir.to_string_lossy().into_owned(),
            deps,
            None,
            base_url,
            Some(empty_cache.to_string_lossy().into_owned()),
            None,
            true,
            true,
            true,
        );
        assert!(matches!(
            install_npm_packages_internal(&miss_offline),
            Err(BundlerError::Npm(_))
        ));
    }

    #[test]
    fn test_sri_tamper_rejection() {
        let (good_tgz, good_sri) = build_tgz(&[("package/index.js", b"export const ok = 1;\n")]);
        let (tampered_tgz, _) = build_tgz(&[("package/index.js", b"export const ok = 666;\n")]);

        assert!(verify_sri_sha512(&good_tgz, &good_sri).is_ok());
        assert!(matches!(
            verify_sri_sha512(&tampered_tgz, &good_sri),
            Err(BundlerError::Npm(_))
        ));
        assert!(matches!(
            verify_sri_sha512(&good_tgz, "sha1-deadbeef"),
            Err(BundlerError::Npm(_))
        ));

        // End-to-end tampered download via MockRegistry fails closed before unpacking
        let mut routes = HashMap::new();
        routes.insert(
            "/tarballs/tampered.tgz".to_string(),
            ("application/gzip".to_string(), tampered_tgz),
        );
        let server = MockRegistry::start(routes);

        let tmp = TempDir::new().unwrap();
        let lock_path = tmp.path().join("vertebra-js.lock");
        let lock_pkg = NpmResolvedPackage::new(
            "tampered".to_string(),
            "1.0.0".to_string(),
            good_sri,
            format!("{}/tarballs/tampered.tgz", server.base_url),
            None,
        );
        write_vertebra_lockfile(&lock_path, &[lock_pkg]).unwrap();

        let mut deps = BTreeMap::new();
        deps.insert("tampered".to_string(), "1.0.0".to_string());
        let cfg = NpmInstallConfig::new(
            tmp.path().to_string_lossy().into_owned(),
            deps,
            None,
            server.base_url.clone(),
            Some(tmp.path().join("cache").to_string_lossy().into_owned()),
            Some(lock_path.to_string_lossy().into_owned()),
            true,
            false,
            true,
        );
        let err = install_npm_packages_internal(&cfg).unwrap_err();
        assert!(matches!(err, BundlerError::Npm(_)));
        assert!(
            err.to_string().contains("integrity mismatch"),
            "Expected SRI integrity mismatch error, got: {err}"
        );
        assert!(!tmp.path().join("node_modules/tampered/index.js").exists());
    }

    #[test]
    fn test_tarball_path_traversal_and_symlink_rejection() {
        let tmp = TempDir::new().unwrap();
        let target = tmp.path().join("node_modules/evil");

        let traversal_tgz =
            build_malicious_raw_tgz("package/../../escape.txt", EntryType::Regular, None);
        assert!(matches!(
            extract_tarball_safely(&traversal_tgz, &target),
            Err(BundlerError::Npm(_))
        ));
        assert!(!tmp.path().join("escape.txt").exists());

        let absolute_tgz = build_malicious_raw_tgz("/etc/evil.txt", EntryType::Regular, None);
        assert!(matches!(
            extract_tarball_safely(&absolute_tgz, &target),
            Err(BundlerError::Npm(_))
        ));

        let symlink_tgz =
            build_malicious_raw_tgz("package/link.js", EntryType::Symlink, Some("../../secret"));
        assert!(matches!(
            extract_tarball_safely(&symlink_tgz, &target),
            Err(BundlerError::Npm(_))
        ));
    }

    #[test]
    fn test_read_package_lock_v2_v3_and_bun_lock_jsonc() {
        let tmp = TempDir::new().unwrap();

        // package-lock.json v3
        let npm_lock = tmp.path().join("package-lock.json");
        fs::write(
            &npm_lock,
            r#"{
              "name": "demo",
              "lockfileVersion": 3,
              "packages": {
                "": { "name": "demo", "version": "0.1.0" },
                "node_modules/zod": {
                  "version": "3.23.8",
                  "resolved": "https://registry.npmjs.org/zod/-/zod-3.23.8.tgz",
                  "integrity": "sha512-abc123==",
                  "dependencies": { "subdep": "^1.0.0" }
                }
              }
            }"#,
        )
        .unwrap();
        let npm_pkgs = read_js_lockfile_internal(&npm_lock).unwrap();
        assert_eq!(npm_pkgs.len(), 1);
        assert_eq!(npm_pkgs[0].name, "zod");
        assert_eq!(npm_pkgs[0].version, "3.23.8");
        assert_eq!(npm_pkgs[0].integrity, "sha512-abc123==");
        assert_eq!(
            npm_pkgs[0].dependencies.get("subdep").map(String::as_str),
            Some("^1.0.0")
        );

        // bun.lock JSONC with line comments, block comments, trailing commas, and https:// URLs
        let bun_lock = tmp.path().join("bun.lock");
        fs::write(
            &bun_lock,
            r#"{
              // Top-level comment
              "lockfileVersion": 1,
              /* block comment */
              "packages": {
                "@scope/ui": [
                  "@scope/ui@1.4.2",
                  "https://registry.npmjs.org/@scope/ui/-/ui-1.4.2.tgz",
                  { "dependencies": { "clsx": "^2.1.0", }, },
                  "sha512-xyz789==",
                ],
                "clsx": ["clsx@2.1.1", "", {}, "sha512-clsx111=="],
              },
            }"#,
        )
        .unwrap();
        let bun_pkgs = read_js_lockfile_internal(&bun_lock).unwrap();
        assert_eq!(bun_pkgs.len(), 2);
        assert_eq!(bun_pkgs[0].name, "@scope/ui");
        assert_eq!(bun_pkgs[0].version, "1.4.2");
        assert_eq!(
            bun_pkgs[0].resolved_url,
            "https://registry.npmjs.org/@scope/ui/-/ui-1.4.2.tgz"
        );
        assert_eq!(bun_pkgs[0].integrity, "sha512-xyz789==");
        assert_eq!(
            bun_pkgs[0].dependencies.get("clsx").map(String::as_str),
            Some("^2.1.0")
        );
        assert_eq!(bun_pkgs[1].name, "clsx");
        assert_eq!(bun_pkgs[1].version, "2.1.1");
        assert_eq!(
            bun_pkgs[1].resolved_url,
            "https://registry.npmjs.org/clsx/-/clsx-2.1.1.tgz"
        );
    }

    #[test]
    fn test_foreign_lockfile_never_overwritten() {
        let (tgz, sri) = build_tgz(&[
            (
                "package/package.json",
                br#"{"name":"demo-lib","version":"1.0.0"}"#,
            ),
            ("package/index.js", b"export const v = 1;\n"),
        ]);
        let mut routes = HashMap::new();
        routes.insert(
            "/tarballs/demo-lib-1.0.0.tgz".to_string(),
            ("application/gzip".to_string(), tgz),
        );
        let server = MockRegistry::start(routes);

        let tmp = TempDir::new().unwrap();
        let project_dir = tmp.path().join("proj");
        fs::create_dir_all(&project_dir).unwrap();

        let original_pkg_lock = format!(
            r#"{{
  "name": "app",
  "lockfileVersion": 3,
  "packages": {{
    "": {{ "name": "app", "version": "0.1.0" }},
    "node_modules/demo-lib": {{
      "version": "1.0.0",
      "resolved": "{}/tarballs/demo-lib-1.0.0.tgz",
      "integrity": "{sri}"
    }}
  }}
}}
"#,
            server.base_url
        );
        let pkg_lock_path = project_dir.join("package-lock.json");
        fs::write(&pkg_lock_path, &original_pkg_lock).unwrap();

        let mut deps = BTreeMap::new();
        deps.insert("demo-lib".to_string(), "^1.0.0".to_string());
        let cfg = NpmInstallConfig::new(
            project_dir.to_string_lossy().into_owned(),
            deps,
            None,
            server.base_url.clone(),
            Some(tmp.path().join("cache").to_string_lossy().into_owned()),
            Some(pkg_lock_path.to_string_lossy().into_owned()),
            false,
            false,
            true,
        );

        let res = install_npm_packages_internal(&cfg).unwrap();
        let expected_vtb_lock = project_dir.join("vertebra-js.lock");
        assert_eq!(
            res.lockfile_path,
            expected_vtb_lock.to_string_lossy().into_owned()
        );
        assert!(expected_vtb_lock.exists());
        assert_eq!(
            fs::read_to_string(&pkg_lock_path).unwrap(),
            original_pkg_lock,
            "package-lock.json must remain untouched when frozen=false"
        );
    }

    #[test]
    fn test_resolve_dependency_graph_conflicts_cycles_and_overlapping_ranges() {
        let (_, sri) = build_tgz(&[("package/index.js", b"export const x = 1;\n")]);

        // 1. Cyclic incompatible dependencies: A@1 -> B@1 -> A@2 -> B@2 -> A@1
        let mut cycle_routes = HashMap::new();
        let a_pack = serde_json::json!({
            "name": "pkg-a",
            "versions": {
                "1.0.0": {
                    "version": "1.0.0",
                    "dependencies": { "pkg-b": "^1.0.0" },
                    "dist": { "tarball": "http://127.0.0.1/a-1.tgz", "integrity": sri }
                },
                "2.0.0": {
                    "version": "2.0.0",
                    "dependencies": { "pkg-b": "^2.0.0" },
                    "dist": { "tarball": "http://127.0.0.1/a-2.tgz", "integrity": sri }
                }
            }
        });
        let b_pack = serde_json::json!({
            "name": "pkg-b",
            "versions": {
                "1.0.0": {
                    "version": "1.0.0",
                    "dependencies": { "pkg-a": "^2.0.0" },
                    "dist": { "tarball": "http://127.0.0.1/b-1.tgz", "integrity": sri }
                },
                "2.0.0": {
                    "version": "2.0.0",
                    "dependencies": { "pkg-a": "^1.0.0" },
                    "dist": { "tarball": "http://127.0.0.1/b-2.tgz", "integrity": sri }
                }
            }
        });
        cycle_routes.insert(
            "/pkg-a".to_string(),
            (
                "application/json".to_string(),
                serde_json::to_vec(&a_pack).unwrap(),
            ),
        );
        cycle_routes.insert(
            "/pkg-b".to_string(),
            (
                "application/json".to_string(),
                serde_json::to_vec(&b_pack).unwrap(),
            ),
        );
        let cycle_server = MockRegistry::start(cycle_routes);

        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        let client = reqwest::Client::builder()
            .timeout(Duration::from_secs(10))
            .build()
            .unwrap();

        let mut cycle_root = BTreeMap::new();
        cycle_root.insert("pkg-a".to_string(), "^1.0.0".to_string());
        let cycle_err = rt
            .block_on(resolve_dependency_graph(
                &client,
                &cycle_server.base_url,
                &cycle_root,
                &BTreeMap::new(),
            ))
            .unwrap_err();
        assert!(matches!(cycle_err, BundlerError::Npm(_)));
        assert!(
            cycle_err.to_string().contains("conflict"),
            "Expected conflict error for incompatible cycle, got: {cycle_err}"
        );

        // 2. Compatible overlapping ranges: ^1.0.0 + ^1.2.0 and ^1.0.0 + ~1.2.0 -> picks 1.2.x
        let mut overlap_routes = HashMap::new();
        let left_pack = serde_json::json!({
            "name": "left",
            "versions": {
                "1.0.0": {
                    "version": "1.0.0",
                    "dependencies": { "shared": "^1.0.0" },
                    "dist": { "tarball": "http://127.0.0.1/left-1.tgz", "integrity": sri }
                }
            }
        });
        let right_pack = serde_json::json!({
            "name": "right",
            "versions": {
                "1.0.0": {
                    "version": "1.0.0",
                    "dependencies": { "shared": "^1.2.0" },
                    "dist": { "tarball": "http://127.0.0.1/right-1.tgz", "integrity": sri }
                }
            }
        });
        let narrow_pack = serde_json::json!({
            "name": "narrow",
            "versions": {
                "1.0.0": {
                    "version": "1.0.0",
                    "dependencies": { "shared": "~1.2.0" },
                    "dist": { "tarball": "http://127.0.0.1/narrow-1.tgz", "integrity": sri }
                }
            }
        });
        let shared_pack = serde_json::json!({
            "name": "shared",
            "versions": {
                "1.0.0": {
                    "version": "1.0.0",
                    "dependencies": {},
                    "dist": { "tarball": "http://127.0.0.1/shared-1.0.0.tgz", "integrity": sri }
                },
                "1.2.4": {
                    "version": "1.2.4",
                    "dependencies": {},
                    "dist": { "tarball": "http://127.0.0.1/shared-1.2.4.tgz", "integrity": sri }
                },
                "1.5.0": {
                    "version": "1.5.0",
                    "dependencies": { "orphan-dep": "1.0.0" },
                    "dist": { "tarball": "http://127.0.0.1/shared-1.5.0.tgz", "integrity": sri }
                }
            }
        });
        let orphan_pack = serde_json::json!({
            "name": "orphan-dep",
            "versions": {
                "1.0.0": {
                    "version": "1.0.0",
                    "dependencies": {},
                    "dist": { "tarball": "http://127.0.0.1/orphan-1.0.0.tgz", "integrity": sri }
                }
            }
        });
        overlap_routes.insert(
            "/left".to_string(),
            (
                "application/json".to_string(),
                serde_json::to_vec(&left_pack).unwrap(),
            ),
        );
        overlap_routes.insert(
            "/right".to_string(),
            (
                "application/json".to_string(),
                serde_json::to_vec(&right_pack).unwrap(),
            ),
        );
        overlap_routes.insert(
            "/narrow".to_string(),
            (
                "application/json".to_string(),
                serde_json::to_vec(&narrow_pack).unwrap(),
            ),
        );
        overlap_routes.insert(
            "/shared".to_string(),
            (
                "application/json".to_string(),
                serde_json::to_vec(&shared_pack).unwrap(),
            ),
        );
        overlap_routes.insert(
            "/orphan-dep".to_string(),
            (
                "application/json".to_string(),
                serde_json::to_vec(&orphan_pack).unwrap(),
            ),
        );
        let overlap_server = MockRegistry::start(overlap_routes);

        // ^1.0.0 + ^1.2.0 with locked 1.0.0 upgrades to highest matching both (1.5.0)
        let mut locked = BTreeMap::new();
        locked.insert(
            "shared".to_string(),
            NpmResolvedPackage::new(
                "shared".to_string(),
                "1.0.0".to_string(),
                sri,
                "http://127.0.0.1/shared-1.0.0.tgz".to_string(),
                None,
            ),
        );
        let mut overlap_root = BTreeMap::new();
        overlap_root.insert("left".to_string(), "^1.0.0".to_string());
        overlap_root.insert("right".to_string(), "^1.0.0".to_string());
        let resolved_upgrade = rt
            .block_on(resolve_dependency_graph(
                &client,
                &overlap_server.base_url,
                &overlap_root,
                &locked,
            ))
            .unwrap();
        assert_eq!(resolved_upgrade["shared"].version, "1.5.0");

        // ^1.0.0 + ^1.2.0 + ~1.2.0 narrows to 1.2.4 and prunes orphan-dep from 1.5.0
        overlap_root.insert("narrow".to_string(), "^1.0.0".to_string());
        let resolved_narrow = rt
            .block_on(resolve_dependency_graph(
                &client,
                &overlap_server.base_url,
                &overlap_root,
                &BTreeMap::new(),
            ))
            .unwrap();
        assert_eq!(resolved_narrow["shared"].version, "1.2.4");
        assert!(
            !resolved_narrow.contains_key("orphan-dep"),
            "Orphaned dependency from superseded version must be pruned"
        );
    }

    #[test]
    fn test_bun_lock_utf8_strings() {
        let tmp = TempDir::new().unwrap();
        let bun_lock = tmp.path().join("bun.lock");
        fs::write(
            &bun_lock,
            r#"{
              // UTF-8 comment: café — 日本語
              "lockfileVersion": 1,
              "packages": {
                "utf8-pkg": [
                  "utf8-pkg@1.0.0",
                  "https://registry.npmjs.org/utf8-pkg/-/utf8-pkg-1.0.0.tgz",
                  { "description": "café — 日本語 \"quoted\"", "dependencies": {}, },
                  "sha512-utf8ok==",
                ],
              },
            }"#,
        )
        .unwrap();

        let stripped = strip_jsonc(&fs::read_to_string(&bun_lock).unwrap());
        assert!(
            stripped.contains("café — 日本語"),
            "strip_jsonc corrupted multi-byte UTF-8 characters: {stripped}"
        );

        let pkgs = read_js_lockfile_internal(&bun_lock).unwrap();
        assert_eq!(pkgs.len(), 1);
        assert_eq!(pkgs[0].name, "utf8-pkg");
        assert_eq!(pkgs[0].version, "1.0.0");
        assert_eq!(pkgs[0].integrity, "sha512-utf8ok==");
    }

    #[test]
    fn test_lockfile_workspace_roots_and_hoisted_precedence() {
        let tmp = TempDir::new().unwrap();

        // bun.lock with workspace roots and nested overrides both before and after hoisted entry
        let bun_lock = tmp.path().join("bun.lock");
        fs::write(
            &bun_lock,
            r#"{
              "lockfileVersion": 1,
              "packages": {
                "": ["my-workspace-root", "", {}, ""],
                "packages/web": ["web@workspace:packages/web", "", {}, ""],
                "root-no-version": ["root-no-version", "", {}, ""],
                "a/clsx": ["clsx@1.0.0", "", {}, "sha512-nested-early=="],
                "clsx": ["clsx@2.1.1", "", {}, "sha512-hoisted=="],
                "zz/clsx": ["clsx@1.1.0", "", {}, "sha512-nested-late=="],
                "node_modules/z/node_modules/clsx": ["clsx@1.2.0", "", {}, "sha512-nested-nm=="],
              },
            }"#,
        )
        .unwrap();
        let bun_pkgs = read_js_lockfile_internal(&bun_lock).unwrap();
        assert_eq!(bun_pkgs.len(), 1);
        assert_eq!(bun_pkgs[0].name, "clsx");
        assert_eq!(bun_pkgs[0].version, "2.1.1");
        assert_eq!(bun_pkgs[0].integrity, "sha512-hoisted==");

        // package-lock.json v3 with nested overrides both before and after hoisted entry
        let npm_lock = tmp.path().join("package-lock.json");
        fs::write(
            &npm_lock,
            r#"{
              "name": "demo",
              "lockfileVersion": 3,
              "packages": {
                "": { "name": "demo", "version": "0.1.0" },
                "node_modules/a/node_modules/zod": {
                  "version": "1.0.0",
                  "integrity": "sha512-nested-early=="
                },
                "node_modules/zod": {
                  "version": "3.23.8",
                  "integrity": "sha512-hoisted-zod=="
                },
                "node_modules/zz/node_modules/zod": {
                  "version": "2.0.0",
                  "integrity": "sha512-nested-late=="
                }
              }
            }"#,
        )
        .unwrap();
        let npm_pkgs = read_js_lockfile_internal(&npm_lock).unwrap();
        assert_eq!(npm_pkgs.len(), 1);
        assert_eq!(npm_pkgs[0].name, "zod");
        assert_eq!(npm_pkgs[0].version, "3.23.8");
        assert_eq!(npm_pkgs[0].integrity, "sha512-hoisted-zod==");
    }

    #[test]
    fn test_write_cache_atomic_concurrent_threads() {
        let tmp = TempDir::new().unwrap();
        let cache_path = tmp.path().join("npm/concurrent.tgz");
        let barrier = Arc::new(std::sync::Barrier::new(16));
        let mut handles = Vec::new();

        for idx in 0..16usize {
            let path = cache_path.clone();
            let bar = barrier.clone();
            handles.push(std::thread::spawn(move || {
                let payload = format!("tarball-payload-{idx:02}");
                bar.wait();
                for _ in 0..8 {
                    write_cache_atomic(&path, payload.as_bytes()).unwrap();
                }
            }));
        }

        for h in handles {
            h.join().unwrap();
        }

        let final_content = fs::read_to_string(&cache_path).unwrap();
        assert!(final_content.starts_with("tarball-payload-"));
        let leftovers: Vec<_> = fs::read_dir(cache_path.parent().unwrap())
            .unwrap()
            .filter_map(|e| e.ok())
            .filter(|e| e.file_name().to_string_lossy().ends_with(".tmp"))
            .collect();
        assert!(
            leftovers.is_empty(),
            "Expected no leftover .tmp files, found: {leftovers:?}"
        );
    }

    #[test]
    fn test_redact_url_credentials_in_errors() {
        let raw = "https://alice:secret@registry.example.com/pkg/-/pkg-1.0.0.tgz?token=xyz#frag";
        let redacted = redact_url(raw);
        assert_eq!(redacted, "https://registry.example.com/pkg/-/pkg-1.0.0.tgz");
        assert!(!redacted.contains("secret"));
        assert!(!redacted.contains("token=xyz"));

        let server = MockRegistry::start(HashMap::new());
        let addr = server.base_url.strip_prefix("http://").unwrap();
        let cred_registry = format!("http://alice:secret@{addr}");
        let cred_tarball = format!("http://alice:secret@{addr}/missing.tgz?token=xyz#sec");

        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        let client = reqwest::Client::builder()
            .timeout(Duration::from_secs(5))
            .build()
            .unwrap();

        let pack_err = rt
            .block_on(fetch_packument(&client, &cred_registry, "missing-pkg"))
            .unwrap_err()
            .to_string();
        assert!(!pack_err.contains("secret"), "Leaked secret: {pack_err}");
        assert!(!pack_err.contains("token=xyz"), "Leaked token: {pack_err}");

        let pkg = NpmResolvedPackage::new(
            "missing-pkg".to_string(),
            "1.0.0".to_string(),
            "sha512-abc==".to_string(),
            cred_tarball,
            None,
        );
        let dl_err = rt
            .block_on(download_tarball(&client, &cred_registry, &pkg))
            .unwrap_err()
            .to_string();
        assert!(!dl_err.contains("secret"), "Leaked secret: {dl_err}");
        assert!(!dl_err.contains("token=xyz"), "Leaked token: {dl_err}");

        // Also exercise reqwest transport-error path (without_url) with matching userinfo
        let closed_listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let closed_addr = closed_listener.local_addr().unwrap();
        drop(closed_listener);
        let closed_registry = format!("http://alice:secret@{closed_addr}");
        let conn_pkg = NpmResolvedPackage::new(
            "conn-pkg".to_string(),
            "1.0.0".to_string(),
            "sha512-abc==".to_string(),
            format!("http://alice:secret@{closed_addr}/pkg.tgz?token=xyz#frag"),
            None,
        );
        let conn_err = rt
            .block_on(download_tarball(&client, &closed_registry, &conn_pkg))
            .unwrap_err()
            .to_string();
        assert!(!conn_err.contains("secret"), "Leaked secret: {conn_err}");
        assert!(!conn_err.contains("token=xyz"), "Leaked token: {conn_err}");
    }

    #[test]
    fn test_lockfile_missing_resolved_uses_configured_registry_and_origin_redirect_checks() {
        let tmp = TempDir::new().unwrap();
        let custom_registry = "https://npm.corp.example.com/registry";

        let bun_lock = tmp.path().join("bun.lock");
        fs::write(
            &bun_lock,
            r#"{
              "lockfileVersion": 1,
              "packages": {
                "clsx": ["clsx@2.1.1", "", {}, "sha512-clsx111=="],
              },
            }"#,
        )
        .unwrap();
        let bun_pkgs = read_js_lockfile_with_registry(&bun_lock, custom_registry).unwrap();
        assert_eq!(
            bun_pkgs[0].resolved_url,
            "https://npm.corp.example.com/registry/clsx/-/clsx-2.1.1.tgz"
        );

        let npm_lock = tmp.path().join("package-lock.json");
        fs::write(
            &npm_lock,
            r#"{
              "name": "demo",
              "lockfileVersion": 3,
              "packages": {
                "": { "name": "demo", "version": "0.1.0" },
                "node_modules/zod": {
                  "version": "3.23.8",
                  "integrity": "sha512-zod111=="
                }
              }
            }"#,
        )
        .unwrap();
        let npm_pkgs = read_js_lockfile_with_registry(&npm_lock, custom_registry).unwrap();
        assert_eq!(
            npm_pkgs[0].resolved_url,
            "https://npm.corp.example.com/registry/zod/-/zod-3.23.8.tgz"
        );

        // Userinfo validation on url_matches_origin
        let plain_origin = parse_registry_origin("https://npm.pkg.github.com").unwrap();
        assert!(url_matches_origin(
            &reqwest::Url::parse("https://npm.pkg.github.com/pkg.tgz").unwrap(),
            &plain_origin
        ));
        assert!(!url_matches_origin(
            &reqwest::Url::parse("https://evil:pw@npm.pkg.github.com/pkg.tgz").unwrap(),
            &plain_origin
        ));
        let auth_origin = parse_registry_origin("https://alice:secret@npm.corp.example").unwrap();
        assert!(url_matches_origin(
            &reqwest::Url::parse("https://npm.corp.example/pkg.tgz").unwrap(),
            &auth_origin
        ));
        assert!(url_matches_origin(
            &reqwest::Url::parse("https://alice:secret@npm.corp.example/pkg.tgz").unwrap(),
            &auth_origin
        ));
        assert!(!url_matches_origin(
            &reqwest::Url::parse("https://bob:secret@npm.corp.example/pkg.tgz").unwrap(),
            &auth_origin
        ));

        // Redirect policy: HTTPS -> HTTPS public CDN allowed; private/loopback/metadata/downgrade/userinfo rejected
        let gh_prev = reqwest::Url::parse("https://npm.pkg.github.com/download/pkg.tgz").unwrap();
        assert!(
            validate_npm_redirect(
                Some(&gh_prev),
                &reqwest::Url::parse("https://objects.githubusercontent.com/tarball.tgz").unwrap(),
                &plain_origin
            )
            .is_ok()
        );
        for blocked in [
            "http://objects.githubusercontent.com/tarball.tgz",
            "https://evil:pw@objects.githubusercontent.com/tarball.tgz",
            "https://evil:pw@npm.pkg.github.com/pkg.tgz",
            "https://127.0.0.1/tarball.tgz",
            "https://10.0.0.1/tarball.tgz",
            "https://169.254.169.254/latest/meta-data",
            "https://[::1]/tarball.tgz",
            "https://[fd00:ec2::254]/latest/meta-data",
            "https://localhost/tarball.tgz",
            "https://sub.localhost/tarball.tgz",
            "https://metadata.google.internal/computeMetadata/v1/",
            "ftp://objects.githubusercontent.com/tarball.tgz",
        ] {
            assert!(
                validate_npm_redirect(
                    Some(&gh_prev),
                    &reqwest::Url::parse(blocked).unwrap(),
                    &plain_origin
                )
                .is_err(),
                "redirect target `{blocked}` must be rejected"
            );
        }

        // Loopback HTTP mock registry still allows same-origin HTTP redirects, rejects cross-origin HTTP
        let local_origin = parse_registry_origin("http://127.0.0.1:4873").unwrap();
        let local_prev = reqwest::Url::parse("http://127.0.0.1:4873/a.tgz").unwrap();
        assert!(
            validate_npm_redirect(
                Some(&local_prev),
                &reqwest::Url::parse("http://127.0.0.1:4873/b.tgz").unwrap(),
                &local_origin
            )
            .is_ok()
        );
        assert!(
            validate_npm_redirect(
                Some(&local_prev),
                &reqwest::Url::parse("https://objects.githubusercontent.com/b.tgz").unwrap(),
                &local_origin
            )
            .is_err()
        );
    }

    #[test]
    fn test_extract_tarball_size_limit() {
        let tmp = TempDir::new().unwrap();
        let target_ok = tmp.path().join("ok");
        let target_over = tmp.path().join("over");

        let payload = vec![b'a'; 1024];
        let (tgz, _) = build_tgz(&[("package/data.bin", &payload)]);

        assert!(extract_tarball_safely_with_limit(&tgz, &target_ok, 1024).is_ok());
        assert_eq!(fs::read(target_ok.join("data.bin")).unwrap().len(), 1024);

        let err = extract_tarball_safely_with_limit(&tgz, &target_over, 512).unwrap_err();
        assert!(matches!(err, BundlerError::Npm(_)));
        assert!(
            err.to_string().contains("extraction limit"),
            "Expected extraction limit error, got: {err}"
        );
        assert!(!target_over.exists());
    }
}
