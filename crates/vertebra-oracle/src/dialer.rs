//! TNS Connect Descriptor resolution, in-memory Autonomous Database Wallet mTLS, and IAM token dialer.

use std::collections::{BTreeMap, HashMap};
use std::fmt;
use std::fs::{self, DirBuilder, OpenOptions};
use std::io::{Cursor, ErrorKind, Read, Write};
use std::net::{Shutdown, TcpListener, TcpStream, ToSocketAddrs};
#[cfg(unix)]
use std::os::unix::fs::{DirBuilderExt, OpenOptionsExt};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, LazyLock, PoisonError, RwLock};
use std::thread;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use sha2::{Digest, Sha256};
use vertebra_core::gcp_auth::{DEFAULT_GCP_SCOPES, GcpTokenCache};
use vertebra_db::oracle::tns::{OracleConnectDescriptor, parse_tnsnames_ora, resolve_tns_alias};
use vertebra_db::runtime::block_on_db;
use zeroize::Zeroize;

use crate::config::{
    DEFAULT_ORACLE_DSN, OracleAuthMode, OracleClientConfig, OracleProtocol, SessionTimezoneAction,
};
use crate::errors::OracleError;

/// In-memory Oracle Autonomous Database Cloud Wallet material (`tnsnames.ora`, `sqlnet.ora`, `ewallet.pem`, `cwallet.sso`).
#[derive(Clone, PartialEq, Eq)]
pub struct OracleWalletMaterial {
    pub tnsnames_ora: String,
    pub sqlnet_ora: String,
    pub ewallet_pem: Vec<u8>,
    pub cwallet_sso: Vec<u8>,
    pub cert_der_count: usize,
    pub has_private_key: bool,
    pub aliases: HashMap<String, OracleConnectDescriptor>,
}

impl fmt::Debug for OracleWalletMaterial {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("OracleWalletMaterial")
            .field("tnsnames_ora_len", &self.tnsnames_ora.len())
            .field("sqlnet_ora_len", &self.sqlnet_ora.len())
            .field(
                "ewallet_pem",
                &if self.ewallet_pem.is_empty() {
                    None
                } else {
                    Some("<redacted>")
                },
            )
            .field(
                "cwallet_sso",
                &if self.cwallet_sso.is_empty() {
                    None
                } else {
                    Some("<redacted>")
                },
            )
            .field("cert_der_count", &self.cert_der_count)
            .field("has_private_key", &self.has_private_key)
            .field("aliases", &self.aliases.keys().collect::<Vec<_>>())
            .finish()
    }
}

impl Drop for OracleWalletMaterial {
    fn drop(&mut self) {
        self.ewallet_pem.zeroize();
        self.cwallet_sso.zeroize();
    }
}

const MAX_WALLET_ZIP_ENTRIES: usize = 64;
const MAX_WALLET_ENTRY_BYTES: usize = 1024 * 1024;
const MAX_WALLET_TOTAL_BYTES: usize = 4 * 1024 * 1024;

fn read_bounded_wallet_file(path: &Path, max_bytes: usize) -> Result<Vec<u8>, OracleError> {
    let file = std::fs::File::open(path).map_err(|e| {
        OracleError::Config(format!(
            "failed to read Oracle wallet file {}: {e}",
            path.display()
        ))
    })?;
    let meta = file.metadata().map_err(|e| {
        OracleError::Config(format!(
            "failed to stat Oracle wallet file {}: {e}",
            path.display()
        ))
    })?;
    if meta.len() > max_bytes as u64 {
        return Err(OracleError::Config(format!(
            "Oracle wallet file {} exceeds maximum size of {max_bytes} bytes",
            path.display()
        )));
    }
    let mut buf = Vec::new();
    file.take((max_bytes + 1) as u64)
        .read_to_end(&mut buf)
        .map_err(|e| {
            OracleError::Config(format!(
                "failed to read Oracle wallet file {}: {e}",
                path.display()
            ))
        })?;
    if buf.len() > max_bytes {
        return Err(OracleError::Config(format!(
            "Oracle wallet file {} exceeds maximum size of {max_bytes} bytes",
            path.display()
        )));
    }
    Ok(buf)
}

fn read_bounded_zip_entry<R: Read>(
    reader: R,
    label: &str,
    total_bytes: &mut usize,
) -> Result<Vec<u8>, OracleError> {
    let mut buf = Vec::new();
    reader
        .take((MAX_WALLET_ENTRY_BYTES + 1) as u64)
        .read_to_end(&mut buf)
        .map_err(|e| OracleError::Config(format!("failed reading {label} from zip: {e}")))?;
    if buf.len() > MAX_WALLET_ENTRY_BYTES {
        return Err(OracleError::Config(format!(
            "Oracle wallet zip entry {label} exceeds maximum uncompressed size of {MAX_WALLET_ENTRY_BYTES} bytes"
        )));
    }
    let next_total = total_bytes.saturating_add(buf.len());
    if next_total > MAX_WALLET_TOTAL_BYTES {
        return Err(OracleError::Config(format!(
            "Oracle wallet zip archive exceeds maximum total uncompressed size of {MAX_WALLET_TOTAL_BYTES} bytes"
        )));
    }
    *total_bytes = next_total;
    Ok(buf)
}

fn drain_bounded_zip_entry<R: Read>(
    reader: R,
    label: &str,
    total_bytes: &mut usize,
) -> Result<(), OracleError> {
    let copied = std::io::copy(
        &mut reader.take((MAX_WALLET_ENTRY_BYTES + 1) as u64),
        &mut std::io::sink(),
    )
    .map_err(|e| OracleError::Config(format!("failed reading {label} from zip: {e}")))?;
    if copied > MAX_WALLET_ENTRY_BYTES as u64 {
        return Err(OracleError::Config(format!(
            "Oracle wallet zip entry {label} exceeds maximum uncompressed size of {MAX_WALLET_ENTRY_BYTES} bytes"
        )));
    }
    let next_total = total_bytes.saturating_add(copied as usize);
    if next_total > MAX_WALLET_TOTAL_BYTES {
        return Err(OracleError::Config(format!(
            "Oracle wallet zip archive exceeds maximum total uncompressed size of {MAX_WALLET_TOTAL_BYTES} bytes"
        )));
    }
    *total_bytes = next_total;
    Ok(())
}

fn validate_pem_bundle(pem_bytes: &[u8]) -> Result<(usize, bool), OracleError> {
    if pem_bytes.is_empty() {
        return Ok((0, false));
    }
    let cert_count = vertebra_core::tls::parse_pem_certs(pem_bytes)
        .map_err(|_| {
            OracleError::Config("invalid X.509 certificate in Oracle ewallet.pem".to_owned())
        })?
        .len();
    let has_key = vertebra_core::tls::parse_pem_private_key(pem_bytes)
        .map_err(|_| OracleError::Config("invalid private key in Oracle ewallet.pem".to_owned()))?
        .is_some();
    if cert_count == 0 && !has_key {
        return Err(OracleError::Config(
            "Oracle ewallet.pem did not contain any valid PEM certificates or private keys"
                .to_owned(),
        ));
    }
    Ok((cert_count, has_key))
}

fn build_alias_map(tnsnames_ora: &str) -> HashMap<String, OracleConnectDescriptor> {
    let raw_map = parse_tnsnames_ora(tnsnames_ora);
    let mut aliases = HashMap::with_capacity(raw_map.len());
    for (alias, desc_str) in raw_map {
        if let Some(desc) = OracleConnectDescriptor::from_descriptor_str(&desc_str) {
            aliases.insert(alias, desc);
        }
    }
    aliases
}

impl OracleWalletMaterial {
    /// Construct [`OracleWalletMaterial`] from raw in-memory buffers and validate PEM contents.
    pub fn from_raw_buffers(
        tnsnames_ora: Option<&str>,
        sqlnet_ora: Option<&str>,
        pem_data: Option<&[u8]>,
        sso_data: Option<&[u8]>,
    ) -> Result<Self, OracleError> {
        let tns_str = tnsnames_ora.unwrap_or("").to_owned();
        let sqlnet_str = sqlnet_ora.unwrap_or("").to_owned();
        let pem_vec = pem_data.unwrap_or(&[]).to_vec();
        let sso_vec = sso_data.unwrap_or(&[]).to_vec();
        let (cert_der_count, has_private_key) = validate_pem_bundle(&pem_vec)?;
        let aliases = build_alias_map(&tns_str);
        Ok(Self {
            tnsnames_ora: tns_str,
            sqlnet_ora: sqlnet_str,
            ewallet_pem: pem_vec,
            cwallet_sso: sso_vec,
            cert_der_count,
            has_private_key,
            aliases,
        })
    }

    /// Extract [`OracleWalletMaterial`] in memory from an Autonomous Database `.zip` archive without writing temporary files.
    pub fn from_zip_bytes(zip_bytes: &[u8]) -> Result<Self, OracleError> {
        let cursor = Cursor::new(zip_bytes);
        let mut archive = zip::ZipArchive::new(cursor)
            .map_err(|e| OracleError::Config(format!("invalid Oracle wallet .zip archive: {e}")))?;
        if archive.len() > MAX_WALLET_ZIP_ENTRIES {
            return Err(OracleError::Config(format!(
                "Oracle wallet zip archive exceeds maximum entry count ({} > {MAX_WALLET_ZIP_ENTRIES})",
                archive.len()
            )));
        }
        let mut tnsnames_ora = String::new();
        let mut sqlnet_ora = String::new();
        let mut ewallet_pem = Vec::new();
        let mut cwallet_sso = Vec::new();
        let mut seen_tnsnames = false;
        let mut seen_sqlnet = false;
        let mut seen_ewallet = false;
        let mut seen_cwallet = false;
        let mut total_bytes: usize = 0;

        for idx in 0..archive.len() {
            let file = archive.by_index(idx).map_err(|e| {
                OracleError::Config(format!("failed to read Oracle wallet zip entry: {e}"))
            })?;
            let (raw_name_owned, entry_name) = {
                let raw_name = file.name().map_err(|e| {
                    OracleError::Config(format!("invalid Oracle wallet zip entry name: {e}"))
                })?;
                let raw_str = raw_name.as_ref();
                if raw_str.contains("..")
                    || raw_str.contains('\\')
                    || raw_str.contains('\0')
                    || file.enclosed_name().is_none()
                {
                    return Err(OracleError::Config(format!(
                        "unsafe Oracle wallet zip entry path: {raw_str:?}"
                    )));
                }
                let base = Path::new(raw_str)
                    .file_name()
                    .and_then(|s| s.to_str())
                    .unwrap_or("")
                    .to_ascii_lowercase();
                (raw_str.to_owned(), base)
            };
            if file.is_dir() {
                continue;
            }
            match entry_name.as_str() {
                "tnsnames.ora" => {
                    if seen_tnsnames {
                        return Err(OracleError::Config(
                            "duplicate Oracle wallet zip entry: tnsnames.ora".to_owned(),
                        ));
                    }
                    seen_tnsnames = true;
                    let buf = read_bounded_zip_entry(file, "tnsnames.ora", &mut total_bytes)?;
                    tnsnames_ora = String::from_utf8_lossy(&buf).into_owned();
                }
                "sqlnet.ora" => {
                    if seen_sqlnet {
                        return Err(OracleError::Config(
                            "duplicate Oracle wallet zip entry: sqlnet.ora".to_owned(),
                        ));
                    }
                    seen_sqlnet = true;
                    let buf = read_bounded_zip_entry(file, "sqlnet.ora", &mut total_bytes)?;
                    sqlnet_ora = String::from_utf8_lossy(&buf).into_owned();
                }
                "ewallet.pem" => {
                    if seen_ewallet {
                        return Err(OracleError::Config(
                            "duplicate Oracle wallet zip entry: ewallet.pem".to_owned(),
                        ));
                    }
                    seen_ewallet = true;
                    ewallet_pem = read_bounded_zip_entry(file, "ewallet.pem", &mut total_bytes)?;
                }
                "cwallet.sso" => {
                    if seen_cwallet {
                        return Err(OracleError::Config(
                            "duplicate Oracle wallet zip entry: cwallet.sso".to_owned(),
                        ));
                    }
                    seen_cwallet = true;
                    cwallet_sso = read_bounded_zip_entry(file, "cwallet.sso", &mut total_bytes)?;
                }
                _ => {
                    drain_bounded_zip_entry(file, &raw_name_owned, &mut total_bytes)?;
                }
            }
        }

        Self::from_raw_buffers(
            Some(&tnsnames_ora),
            Some(&sqlnet_ora),
            (!ewallet_pem.is_empty()).then_some(ewallet_pem.as_slice()),
            (!cwallet_sso.is_empty()).then_some(cwallet_sso.as_slice()),
        )
    }

    /// Load [`OracleWalletMaterial`] from a `.zip` file path or an extracted wallet directory.
    pub fn from_location(path: &Path) -> Result<Self, OracleError> {
        if !path.exists() {
            return Err(OracleError::Config(format!(
                "Oracle wallet_location does not exist: {}",
                path.display()
            )));
        }
        if path.is_file() {
            let bytes = read_bounded_wallet_file(path, MAX_WALLET_TOTAL_BYTES)?;
            if bytes.starts_with(b"PK") {
                return Self::from_zip_bytes(&bytes);
            }
            let ext = path
                .extension()
                .and_then(|s| s.to_str())
                .unwrap_or("")
                .to_ascii_lowercase();
            if ext == "pem" {
                return Self::from_raw_buffers(None, None, Some(&bytes), None);
            }
            if ext == "sso"
                || ext == "p12"
                || bytes.starts_with(&[0xA1, 0xF8, 0x4E, 0x37])
                || bytes.starts_with(&[0x37, 0x4E, 0xF8, 0xA1])
            {
                return Self::from_raw_buffers(None, None, None, Some(&bytes));
            }
            return Self::from_zip_bytes(&bytes);
        }

        let tns_path = path.join("tnsnames.ora");
        let sqlnet_path = path.join("sqlnet.ora");
        let pem_path = path.join("ewallet.pem");
        let sso_path = path.join("cwallet.sso");

        let tnsnames_ora = if tns_path.is_file() {
            let bytes = read_bounded_wallet_file(&tns_path, MAX_WALLET_TOTAL_BYTES)?;
            String::from_utf8(bytes).map_err(|e| {
                OracleError::Config(format!("failed to decode {}: {e}", tns_path.display()))
            })?
        } else {
            String::new()
        };
        let sqlnet_ora = if sqlnet_path.is_file() {
            let bytes = read_bounded_wallet_file(&sqlnet_path, MAX_WALLET_TOTAL_BYTES)?;
            String::from_utf8(bytes).map_err(|e| {
                OracleError::Config(format!("failed to decode {}: {e}", sqlnet_path.display()))
            })?
        } else {
            String::new()
        };
        let ewallet_pem = if pem_path.is_file() {
            read_bounded_wallet_file(&pem_path, MAX_WALLET_TOTAL_BYTES)?
        } else {
            Vec::new()
        };
        let cwallet_sso = if sso_path.is_file() {
            read_bounded_wallet_file(&sso_path, MAX_WALLET_TOTAL_BYTES)?
        } else {
            Vec::new()
        };

        Self::from_raw_buffers(
            Some(&tnsnames_ora),
            Some(&sqlnet_ora),
            (!ewallet_pem.is_empty()).then_some(ewallet_pem.as_slice()),
            (!cwallet_sso.is_empty()).then_some(cwallet_sso.as_slice()),
        )
    }

    /// Resolve a case-insensitive TNS service alias from this wallet's `tnsnames.ora`.
    #[must_use]
    pub fn resolve_alias(&self, alias: &str) -> Option<&OracleConnectDescriptor> {
        let key = alias.trim().to_ascii_uppercase();
        self.aliases.get(&key)
    }
}

/// Resolved endpoint, TLS/wallet material, and authentication parameters ready to dial.
#[derive(Clone, PartialEq, Eq)]
pub struct ResolvedOracleEndpoint {
    pub connect_string: String,
    pub protocol: OracleProtocol,
    pub ssl_server_dn_match: bool,
    pub ssl_server_cert_dn: Option<String>,
    pub wallet: Option<OracleWalletMaterial>,
    pub bearer_token: Option<String>,
}

impl fmt::Debug for ResolvedOracleEndpoint {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ResolvedOracleEndpoint")
            .field("connect_string", &self.connect_string)
            .field("protocol", &self.protocol)
            .field("ssl_server_dn_match", &self.ssl_server_dn_match)
            .field("ssl_server_cert_dn", &self.ssl_server_cert_dn)
            .field("wallet", &self.wallet)
            .field(
                "bearer_token",
                &self.bearer_token.as_ref().map(|_| "<redacted>"),
            )
            .finish()
    }
}

fn normalize_easy_connect_uri(raw: &str) -> String {
    let trimmed = raw.trim();
    for prefix in [
        "oracle+vertebra://",
        "oracle+vertebra_async://",
        "oracle://",
        "tcps://",
        "tcp://",
    ] {
        if let Some(rest) = trimmed
            .get(..prefix.len())
            .filter(|p| p.eq_ignore_ascii_case(prefix))
            .and_then(|_| trimmed.get(prefix.len()..))
        {
            let after_at = match rest.find('@') {
                Some(idx) => &rest[idx + 1..],
                None => rest,
            };
            let without_query = match after_at.find('?') {
                Some(idx) => &after_at[..idx],
                None => after_at,
            };
            if prefix.eq_ignore_ascii_case("tcps://") {
                return format!("tcps:{without_query}");
            }
            return without_query.to_owned();
        }
    }
    trimmed.to_owned()
}

fn looks_like_alias(value: &str) -> bool {
    let trimmed = value.trim();
    !trimmed.is_empty()
        && !trimmed.starts_with('(')
        && !trimmed.contains('/')
        && !trimmed.contains(':')
}

fn lookup_alias_in_sources(
    alias: &str,
    wallet: Option<&OracleWalletMaterial>,
    tns_admin: Option<&str>,
) -> Result<Option<OracleConnectDescriptor>, OracleError> {
    if let Some(w) = wallet
        && let Some(desc) = w.resolve_alias(alias)
    {
        return Ok(Some(desc.clone()));
    }
    if let Some(dir) = tns_admin {
        let tns_path = Path::new(dir).join("tnsnames.ora");
        if tns_path.is_file() {
            let contents = std::fs::read_to_string(&tns_path).map_err(|e| {
                OracleError::Config(format!("failed to read {}: {e}", tns_path.display()))
            })?;
            if let Some(desc) = resolve_tns_alias(&contents, alias) {
                return Ok(Some(desc));
            }
        }
    }
    Ok(None)
}

const ORACLE_TOKEN_CACHE_MAX_ENTRIES: usize = 64;

type TokenCacheKey = [u8; 32];

static ORACLE_TOKEN_CACHES: LazyLock<RwLock<HashMap<TokenCacheKey, Arc<GcpTokenCache>>>> =
    LazyLock::new(|| RwLock::new(HashMap::new()));

fn normalize_token_options(
    opts_btree: &BTreeMap<String, String>,
) -> (TokenCacheKey, BTreeMap<String, String>) {
    let normalized: BTreeMap<String, String> = opts_btree
        .iter()
        .map(|(k, v)| (k.trim().to_owned(), v.trim().to_owned()))
        .collect();
    let mut hasher = Sha256::new();
    for (k, v) in &normalized {
        hasher.update((k.len() as u64).to_le_bytes());
        hasher.update(k.as_bytes());
        hasher.update((v.len() as u64).to_le_bytes());
        hasher.update(v.as_bytes());
    }
    let key: TokenCacheKey = hasher.finalize().into();
    (key, normalized)
}

fn extract_static_token(opts_btree: &BTreeMap<String, String>) -> Option<String> {
    let mut bearer = None;
    for (k, v) in opts_btree {
        let key = k.trim();
        let val = v.trim();
        if val.is_empty() {
            continue;
        }
        if key.eq_ignore_ascii_case("access_token") {
            return Some(val.to_owned());
        }
        if key.eq_ignore_ascii_case("bearer_token") && bearer.is_none() {
            bearer = Some(val.to_owned());
        }
    }
    bearer
}

fn get_or_create_token_cache(opts_btree: &BTreeMap<String, String>) -> Option<Arc<GcpTokenCache>> {
    // Static bearer tokens are returned directly without occupying or evicting global cache slots.
    if extract_static_token(opts_btree).is_some() {
        return None;
    }
    let (key, normalized) = normalize_token_options(opts_btree);
    if let Some(existing) = ORACLE_TOKEN_CACHES
        .read()
        .unwrap_or_else(PoisonError::into_inner)
        .get(&key)
    {
        return Some(Arc::clone(existing));
    }

    let opts_map: HashMap<String, String> = normalized.into_iter().collect();
    let created = GcpTokenCache::from_options(&opts_map, DEFAULT_GCP_SCOPES)?;
    if created.is_static() {
        return Some(created);
    }

    let mut guard = ORACLE_TOKEN_CACHES
        .write()
        .unwrap_or_else(PoisonError::into_inner);
    if let Some(existing) = guard.get(&key) {
        return Some(Arc::clone(existing));
    }
    if guard.len() >= ORACLE_TOKEN_CACHE_MAX_ENTRIES
        && let Some(evict_key) = guard.keys().next().copied()
    {
        guard.remove(&evict_key);
    }
    guard.insert(key, Arc::clone(&created));
    Some(created)
}

fn unix_now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as u64
}

fn resolve_bearer_token(cfg: &OracleClientConfig) -> Result<Option<String>, OracleError> {
    if cfg.auth_mode != OracleAuthMode::Token {
        return Ok(None);
    }
    if let Some(tok) = cfg
        .access_token
        .as_ref()
        .map(|s| s.trim())
        .filter(|s| !s.is_empty())
    {
        return Ok(Some(tok.to_owned()));
    }
    if let Some(ref opts_btree) = cfg.token_auth_options {
        if let Some(tok) = extract_static_token(opts_btree) {
            return Ok(Some(tok));
        }
        if let Some(cache) = get_or_create_token_cache(opts_btree) {
            if let Some(snap) = cache.get_cached(unix_now_ms()) {
                return Ok(Some(snap.access_token.clone()));
            }
            if let Ok(snap) = block_on_db(cache.get_or_refresh()) {
                return Ok(Some(snap.access_token.clone()));
            }
        }
    }
    Err(OracleError::Config(
        "Oracle auth_mode='token' requires a non-empty access_token or valid token_auth_options"
            .to_owned(),
    ))
}

/// Resolve the effective Oracle connect string, wallet mTLS material, and IAM/OAuth2 bearer token.
pub fn resolve_endpoint(cfg: &OracleClientConfig) -> Result<ResolvedOracleEndpoint, OracleError> {
    let mut wallet = if let Some(ref loc) = cfg.wallet_location {
        Some(OracleWalletMaterial::from_location(Path::new(loc))?)
    } else if let Some(ref sso_data) = cfg.cwallet_sso_data
        && sso_data.starts_with(b"PK")
    {
        Some(OracleWalletMaterial::from_zip_bytes(sso_data)?)
    } else if cfg.pem_cert_data.is_some() || cfg.cwallet_sso_data.is_some() {
        Some(OracleWalletMaterial::from_raw_buffers(
            None,
            None,
            cfg.pem_cert_data.as_deref(),
            cfg.cwallet_sso_data.as_deref(),
        )?)
    } else {
        None
    };

    if let (Some(w), Some(pem_override)) = (wallet.as_mut(), cfg.pem_cert_data.as_deref())
        && !pem_override.is_empty()
        && w.ewallet_pem.as_slice() != pem_override
    {
        let (cert_der_count, has_private_key) = validate_pem_bundle(pem_override)?;
        w.ewallet_pem = pem_override.to_vec();
        w.cert_der_count = cert_der_count;
        w.has_private_key = has_private_key;
    }

    let bearer_token = resolve_bearer_token(cfg)?;

    let mut effective_protocol = cfg.protocol;
    let mut effective_cert_dn = cfg.ssl_server_cert_dn.clone();

    let has_non_default_endpoint = cfg.host != "localhost"
        || cfg.port != 1521
        || cfg.service_name != "FREEPDB1"
        || cfg.sid.is_some();

    let connect_string = if let Some(ref explicit_desc) = cfg.connect_descriptor {
        if looks_like_alias(explicit_desc) {
            let resolved =
                lookup_alias_in_sources(explicit_desc, wallet.as_ref(), cfg.tns_admin.as_deref())?
                    .ok_or_else(|| OracleError::Server {
                        code: 12154,
                        message: format!(
                            "ORA-12154: TNS:could not resolve the connect identifier specified: {explicit_desc}"
                        ),
                    })?;
            if resolved.security_cert_dn.is_some() || resolved.port == 1522 {
                effective_protocol = OracleProtocol::Tcps;
            }
            if effective_cert_dn.is_none() {
                effective_cert_dn = resolved.security_cert_dn.clone();
            }
            resolved.to_tns_descriptor()
        } else {
            normalize_easy_connect_uri(explicit_desc)
        }
    } else if let Some(ref dsn) = cfg.dsn
        && (dsn != DEFAULT_ORACLE_DSN || !has_non_default_endpoint)
    {
        if looks_like_alias(dsn) {
            let resolved = lookup_alias_in_sources(dsn, wallet.as_ref(), cfg.tns_admin.as_deref())?
                .ok_or_else(|| OracleError::Server {
                    code: 12154,
                    message: format!(
                        "ORA-12154: TNS:could not resolve the connect identifier specified: {dsn}"
                    ),
                })?;
            if resolved.security_cert_dn.is_some() || resolved.port == 1522 {
                effective_protocol = OracleProtocol::Tcps;
            }
            if effective_cert_dn.is_none() {
                effective_cert_dn = resolved.security_cert_dn.clone();
            }
            resolved.to_tns_descriptor()
        } else {
            if dsn.to_ascii_lowercase().starts_with("tcps://")
                || dsn.to_ascii_uppercase().contains("PROTOCOL=TCPS")
            {
                effective_protocol = OracleProtocol::Tcps;
            }
            normalize_easy_connect_uri(dsn)
        }
    } else if let Some(ref w) = wallet
        && let Some(resolved) = w.resolve_alias(&cfg.service_name)
    {
        if resolved.security_cert_dn.is_some() || resolved.port == 1522 {
            effective_protocol = OracleProtocol::Tcps;
        }
        if effective_cert_dn.is_none() {
            effective_cert_dn = resolved.security_cert_dn.clone();
        }
        resolved.to_tns_descriptor()
    } else if wallet.is_some()
        && cfg.dsn.is_none()
        && cfg.connect_descriptor.is_none()
        && !w_has_empty_aliases(wallet.as_ref())
    {
        return Err(OracleError::Server {
            code: 12154,
            message: format!(
                "ORA-12154: TNS:could not resolve the connect identifier specified: {}",
                cfg.service_name
            ),
        });
    } else {
        let wallet_has_tls = wallet
            .as_ref()
            .is_some_and(|w| w.cert_der_count > 0 || w.has_private_key);
        if wallet_has_tls || effective_cert_dn.is_some() || cfg.port == 1522 {
            effective_protocol = OracleProtocol::Tcps;
        }
        let desc = OracleConnectDescriptor {
            host: cfg.host.clone(),
            port: cfg.port,
            service_name: if cfg.sid.is_some() && cfg.service_name == "FREEPDB1" {
                None
            } else {
                Some(cfg.service_name.clone())
            },
            sid: cfg.sid.clone(),
            security_cert_dn: effective_cert_dn.clone(),
            retry_count: None,
            retry_delay: None,
            transport_connect_timeout: Some(cfg.connect_timeout.as_secs().max(1) as u32),
        };
        let mut rendered = desc.to_tns_descriptor();
        if effective_protocol == OracleProtocol::Tcps && rendered.contains("(PROTOCOL=TCP)") {
            rendered = rendered.replace("(PROTOCOL=TCP)", "(PROTOCOL=TCPS)");
        }
        rendered
    };

    Ok(ResolvedOracleEndpoint {
        connect_string,
        protocol: effective_protocol,
        ssl_server_dn_match: cfg.ssl_server_dn_match,
        ssl_server_cert_dn: effective_cert_dn,
        wallet,
        bearer_token,
    })
}

fn w_has_empty_aliases(wallet: Option<&OracleWalletMaterial>) -> bool {
    wallet.is_none_or(|w| w.aliases.is_empty())
}

const TNS_PACKET_ACCEPT: u8 = 2;
const TNS_PACKET_MARKER: u8 = 12;
const TNS_MARKER_RESET: u8 = 2;
const TNS_MARKER_INTERRUPT: u8 = 3;
const TNS_PROTOCOL_VERSION_32BIT: u16 = 315;
const TNS_MAX_FRAME_BYTES: usize = 16 * 1024 * 1024;
const EPHEMERAL_WALLET_MAX_ATTEMPTS: usize = 128;
const EPHEMERAL_WALLET_ZERO_CHUNK: usize = 4096;

static EPHEMERAL_WALLET_SEQ: AtomicU64 = AtomicU64::new(0);

/// Owner-only temporary wallet directory (`0o700` dir, `0o600` files) required because `oracledb`
/// `26.0.0-beta.7` reads `ewallet.pem` exclusively from a filesystem directory path.
///
/// Every file written into the directory is overwritten with zeros and unlinked before the
/// directory is removed on [`Drop`], including on partial-write or connection error paths.
struct EphemeralWalletDir {
    dir: PathBuf,
    files: Vec<(PathBuf, usize)>,
}

impl EphemeralWalletDir {
    fn from_material(wallet: &OracleWalletMaterial) -> Result<Self, OracleError> {
        if wallet.ewallet_pem.is_empty() {
            return Err(OracleError::Config(
                "ephemeral Oracle wallet directory requires non-empty ewallet.pem".to_owned(),
            ));
        }
        let dir = create_unique_wallet_dir()?;
        let mut guard = Self {
            dir,
            files: Vec::with_capacity(1),
        };
        guard.write_secret_file("ewallet.pem", &wallet.ewallet_pem)?;
        Ok(guard)
    }

    fn write_secret_file(&mut self, name: &str, bytes: &[u8]) -> Result<(), OracleError> {
        let path = self.dir.join(name);
        let mut opts = OpenOptions::new();
        opts.write(true).create_new(true);
        #[cfg(unix)]
        opts.mode(0o600);
        let mut file = opts.open(&path).map_err(|e| {
            OracleError::Config(format!(
                "failed to create ephemeral Oracle wallet file {name}: {e}"
            ))
        })?;
        self.files.push((path, bytes.len()));
        file.write_all(bytes)
            .and_then(|()| file.flush())
            .map_err(|e| {
                OracleError::Config(format!(
                    "failed to write ephemeral Oracle wallet file {name}: {e}"
                ))
            })
    }

    fn path(&self) -> &Path {
        &self.dir
    }
}

impl fmt::Debug for EphemeralWalletDir {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("EphemeralWalletDir")
            .field("dir", &self.dir)
            .field("file_count", &self.files.len())
            .finish()
    }
}

impl Drop for EphemeralWalletDir {
    fn drop(&mut self) {
        for (path, len) in &self.files {
            zeroize_and_unlink_wallet_file(path, *len);
        }
        let _ = fs::remove_dir_all(&self.dir);
    }
}

fn create_unique_wallet_dir() -> Result<PathBuf, OracleError> {
    let base = std::env::temp_dir();
    let pid = std::process::id();
    let mut last_err = None;
    for _ in 0..EPHEMERAL_WALLET_MAX_ATTEMPTS {
        let seq = EPHEMERAL_WALLET_SEQ.fetch_add(1, Ordering::Relaxed);
        let nanos = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map_or(0, |d| d.as_nanos());
        let dir = base.join(format!("vtb-ora-wallet-{pid:x}-{nanos:x}-{seq:x}"));
        let mut builder = DirBuilder::new();
        #[cfg(unix)]
        builder.mode(0o700);
        match builder.create(&dir) {
            Ok(()) => return Ok(dir),
            Err(err) if err.kind() == ErrorKind::AlreadyExists => {
                last_err = Some(err);
            }
            Err(err) => {
                return Err(OracleError::Config(format!(
                    "failed to create ephemeral Oracle wallet directory: {err}"
                )));
            }
        }
    }
    Err(OracleError::Config(format!(
        "failed to allocate unique ephemeral Oracle wallet directory: {}",
        last_err.map_or_else(|| "already exists".to_owned(), |e| e.to_string())
    )))
}

fn zeroize_and_unlink_wallet_file(path: &Path, len: usize) {
    if fs::symlink_metadata(path).is_ok_and(|m| !m.file_type().is_symlink())
        && let Ok(mut file) = OpenOptions::new().write(true).open(path)
    {
        let zeros = [0u8; EPHEMERAL_WALLET_ZERO_CHUNK];
        let mut remaining = len;
        while remaining > 0 {
            let chunk = remaining.min(zeros.len());
            if file.write_all(&zeros[..chunk]).is_err() {
                break;
            }
            remaining -= chunk;
        }
        let _ = file.sync_all();
    }
    let _ = fs::remove_file(path);
}

enum ResolvedTlsWalletLocation {
    None,
    ExistingDir(String),
    Ephemeral(EphemeralWalletDir),
}

fn resolve_tls_wallet_location(
    cfg: &OracleClientConfig,
    resolved: &ResolvedOracleEndpoint,
) -> Result<ResolvedTlsWalletLocation, OracleError> {
    let use_tls_wallet = resolved.protocol == OracleProtocol::Tcps
        || resolved
            .wallet
            .as_ref()
            .is_some_and(|w| w.cert_der_count > 0 || w.has_private_key);
    if !use_tls_wallet {
        return Ok(ResolvedTlsWalletLocation::None);
    }
    let has_pem_override = cfg.pem_cert_data.as_deref().is_some_and(|b| !b.is_empty());
    if !has_pem_override
        && let Some(wallet_dir) = cfg
            .wallet_location
            .as_deref()
            .map(Path::new)
            .filter(|p| p.is_dir())
    {
        if wallet_dir.join("ewallet.pem").is_file() {
            return Ok(ResolvedTlsWalletLocation::ExistingDir(
                wallet_dir.to_string_lossy().into_owned(),
            ));
        }
        return Ok(ResolvedTlsWalletLocation::None);
    }
    if let Some(ref wallet) = resolved.wallet
        && !wallet.ewallet_pem.is_empty()
    {
        let eph = EphemeralWalletDir::from_material(wallet)?;
        return Ok(ResolvedTlsWalletLocation::Ephemeral(eph));
    }
    Ok(ResolvedTlsWalletLocation::None)
}

/// Physical `oracledb::Connection` paired with an optional upstream TCP handle for fallback break shutdown.
pub struct DialedOracleSession {
    pub conn: oracledb::Connection,
    pub upstream_socket: Option<Arc<TcpStream>>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct ParsedTcpTarget {
    host: String,
    port: u16,
    is_descriptor: bool,
    host_val_range: (usize, usize),
    port_val_range: Option<(usize, usize)>,
    easy_suffix: String,
}

fn find_ascii_ci(haystack: &str, needle_upper: &str, from: usize) -> Option<usize> {
    let bytes = haystack.as_bytes();
    let nlen = needle_upper.len();
    if from + nlen > bytes.len() {
        return None;
    }
    bytes[from..]
        .windows(nlen)
        .position(|w| w.eq_ignore_ascii_case(needle_upper.as_bytes()))
        .map(|off| from + off)
}

fn parse_single_tcp_target(connect_string: &str) -> Option<ParsedTcpTarget> {
    let trimmed = connect_string.trim();
    if trimmed.is_empty() {
        return None;
    }
    if trimmed.starts_with('(') {
        if find_ascii_ci(trimmed, "PROTOCOL=TCPS", 0).is_some() {
            return None;
        }
        let first_host_kw = find_ascii_ci(trimmed, "HOST=", 0)?;
        let host_val_start = first_host_kw + "HOST=".len();
        let host_val_end = trimmed[host_val_start..]
            .find(')')
            .map(|i| host_val_start + i)?;
        if find_ascii_ci(trimmed, "HOST=", host_val_end).is_some() {
            return None;
        }
        let host = trimmed[host_val_start..host_val_end].trim().to_owned();
        if host.is_empty() {
            return None;
        }
        let port_kw = find_ascii_ci(trimmed, "PORT=", 0)?;
        let port_val_start = port_kw + "PORT=".len();
        let port_val_end = trimmed[port_val_start..]
            .find(')')
            .map(|i| port_val_start + i)?;
        if find_ascii_ci(trimmed, "PORT=", port_val_end).is_some() {
            return None;
        }
        let port: u16 = trimmed[port_val_start..port_val_end].trim().parse().ok()?;
        return Some(ParsedTcpTarget {
            host,
            port,
            is_descriptor: true,
            host_val_range: (host_val_start, host_val_end),
            port_val_range: Some((port_val_start, port_val_end)),
            easy_suffix: String::new(),
        });
    }

    let lower = trimmed.to_ascii_lowercase();
    if lower.starts_with("tcps:") {
        return None;
    }
    let rest = if let Some(s) = trimmed.strip_prefix("//") {
        s
    } else if lower.starts_with("tcp://") {
        &trimmed[6..]
    } else if lower.starts_with("tcp:") {
        trimmed[4..].strip_prefix("//").unwrap_or(&trimmed[4..])
    } else {
        trimmed
    };

    let (authority, slash_suffix) = match rest.find('/') {
        Some(idx) => (&rest[..idx], &rest[idx..]),
        None => (rest, ""),
    };

    if let Some(after_open) = authority.strip_prefix('[') {
        let close_idx = after_open.find(']')?;
        let host = after_open[..close_idx].to_owned();
        let after_bracket = &after_open[close_idx + 1..];
        let (port, extra) = if after_bracket.is_empty() {
            (1521u16, "")
        } else {
            let p_rest = after_bracket.strip_prefix(':')?;
            match p_rest.find(':') {
                Some(colon2) => (p_rest[..colon2].parse().ok()?, &p_rest[colon2..]),
                None => (p_rest.parse().ok()?, ""),
            }
        };
        return Some(ParsedTcpTarget {
            host,
            port,
            is_descriptor: false,
            host_val_range: (0, 0),
            port_val_range: None,
            easy_suffix: format!("{extra}{slash_suffix}"),
        });
    }

    let parts: Vec<&str> = authority.split(':').collect();
    let (host, port, extra) = match parts.as_slice() {
        [h] if !h.is_empty() => ((*h).to_owned(), 1521u16, String::new()),
        [h, p] if !h.is_empty() => ((*h).to_owned(), p.parse().ok()?, String::new()),
        [h, p, sid] if !h.is_empty() && slash_suffix.is_empty() => {
            ((*h).to_owned(), p.parse().ok()?, format!(":{sid}"))
        }
        _ => return None,
    };
    Some(ParsedTcpTarget {
        host,
        port,
        is_descriptor: false,
        host_val_range: (0, 0),
        port_val_range: None,
        easy_suffix: format!("{extra}{slash_suffix}"),
    })
}

fn rewrite_target_to_local_port(
    connect_string: &str,
    parsed: &ParsedTcpTarget,
    local_port: u16,
) -> String {
    if !parsed.is_descriptor {
        return format!("127.0.0.1:{local_port}{}", parsed.easy_suffix);
    }
    let trimmed = connect_string.trim();
    let mut edits = vec![(
        parsed.host_val_range.0,
        parsed.host_val_range.1,
        "127.0.0.1".to_owned(),
    )];
    if let Some((ps, pe)) = parsed.port_val_range {
        edits.push((ps, pe, local_port.to_string()));
    }
    edits.sort_by_key(|(start, _, _)| *start);
    let mut out = String::with_capacity(trimmed.len() + 16);
    let mut cursor = 0usize;
    for (start, end, rep) in edits {
        out.push_str(&trimmed[cursor..start]);
        out.push_str(&rep);
        cursor = end;
    }
    out.push_str(&trimmed[cursor..]);
    out
}

fn read_tns_packet(
    stream: &mut TcpStream,
    buf: &mut Vec<u8>,
    full_flag: &AtomicBool,
) -> std::io::Result<usize> {
    let mut hdr = [0u8; 8];
    match stream.read_exact(&mut hdr) {
        Ok(()) => {}
        Err(e) if e.kind() == ErrorKind::UnexpectedEof => return Ok(0),
        Err(e) => return Err(e),
    }
    let use_full = full_flag.load(Ordering::Acquire);
    let pkt_len = if use_full {
        u32::from_be_bytes([hdr[0], hdr[1], hdr[2], hdr[3]]) as usize
    } else {
        u16::from_be_bytes([hdr[0], hdr[1]]) as usize
    };
    if !(8..=TNS_MAX_FRAME_BYTES).contains(&pkt_len) {
        return Err(std::io::Error::new(
            ErrorKind::InvalidData,
            format!("invalid Oracle TNS packet length {pkt_len}"),
        ));
    }
    if buf.len() < pkt_len {
        buf.resize(pkt_len, 0);
    }
    buf[..8].copy_from_slice(&hdr);
    if pkt_len > 8 {
        stream.read_exact(&mut buf[8..pkt_len])?;
    }
    Ok(pkt_len)
}

fn relay_tns_connection(csock: TcpStream, usock: TcpStream) {
    let _ = csock.set_nodelay(true);
    let _ = usock.set_nodelay(true);
    let _ = csock.set_read_timeout(None);
    let _ = usock.set_read_timeout(None);

    let Ok(mut csock_tx) = csock.try_clone() else {
        let _ = csock.shutdown(Shutdown::Both);
        let _ = usock.shutdown(Shutdown::Both);
        return;
    };
    let Ok(mut usock_tx) = usock.try_clone() else {
        let _ = csock.shutdown(Shutdown::Both);
        let _ = usock.shutdown(Shutdown::Both);
        return;
    };

    let full_flag = Arc::new(AtomicBool::new(false));
    let client_interrupt = Arc::new(AtomicBool::new(false));

    let full_tx = Arc::clone(&full_flag);
    let interrupt_tx = Arc::clone(&client_interrupt);
    let _ = thread::Builder::new()
        .name("vtb-ora-tns-tx".to_owned())
        .spawn(move || {
            let mut buf = vec![0u8; 8192];
            while let Ok(pkt_len) = read_tns_packet(&mut csock_tx, &mut buf, &full_tx) {
                if pkt_len == 0 {
                    break;
                }
                if full_tx.load(Ordering::Acquire)
                    && pkt_len == 11
                    && buf[4] == TNS_PACKET_MARKER
                    && buf[10] == TNS_MARKER_INTERRUPT
                {
                    interrupt_tx.store(true, Ordering::Release);
                }
                if usock_tx.write_all(&buf[..pkt_len]).is_err() {
                    break;
                }
            }
            let _ = usock_tx.shutdown(Shutdown::Both);
        });

    let mut csock_rx = csock;
    let mut usock_rx = usock;
    let mut buf = vec![0u8; 8192];
    let mut reset_active = false;
    while let Ok(pkt_len) = read_tns_packet(&mut usock_rx, &mut buf, &full_flag) {
        if pkt_len == 0 {
            break;
        }
        let ptype = buf[4];
        let mut is_full = full_flag.load(Ordering::Acquire);
        if !is_full && ptype == TNS_PACKET_ACCEPT && pkt_len >= 10 {
            let proto_ver = u16::from_be_bytes([buf[8], buf[9]]);
            if proto_ver >= TNS_PROTOCOL_VERSION_32BIT {
                full_flag.store(true, Ordering::Release);
                is_full = true;
            }
        }
        if is_full && ptype == TNS_PACKET_MARKER && pkt_len == 11 && buf[10] == TNS_MARKER_RESET {
            if client_interrupt.swap(false, Ordering::AcqRel) {
                if csock_rx.write_all(&buf[..pkt_len]).is_err() {
                    break;
                }
            } else if !reset_active {
                reset_active = true;
                if csock_rx.write_all(&buf[..pkt_len]).is_err()
                    || csock_rx.write_all(&buf[..pkt_len]).is_err()
                {
                    break;
                }
            } else if csock_rx.write_all(&buf[..pkt_len]).is_err() {
                break;
            }
            continue;
        }
        if ptype != TNS_PACKET_MARKER {
            reset_active = false;
        }
        if csock_rx.write_all(&buf[..pkt_len]).is_err() {
            break;
        }
    }
    let _ = csock_rx.shutdown(Shutdown::Both);
    let _ = usock_rx.shutdown(Shutdown::Both);
}

struct RelayAcceptGuard {
    local_port: u16,
    abort_flag: Arc<AtomicBool>,
    armed: bool,
}

impl Drop for RelayAcceptGuard {
    fn drop(&mut self) {
        if self.armed {
            self.abort_flag.store(true, Ordering::Release);
            let _ = TcpStream::connect(("127.0.0.1", self.local_port));
        }
    }
}

fn connect_tcp_with_timeout(
    host: &str,
    port: u16,
    timeout: Duration,
) -> Result<TcpStream, OracleError> {
    let addrs: Vec<_> = (host, port)
        .to_socket_addrs()
        .map_err(|e| {
            OracleError::operational(format!(
                "Oracle TCP address resolution failed for {host}:{port}: {e}"
            ))
        })?
        .collect();
    if addrs.is_empty() {
        return Err(OracleError::operational(format!(
            "Oracle TCP address resolution returned no addresses for {host}:{port}"
        )));
    }
    let mut last_err = None;
    for addr in addrs {
        match TcpStream::connect_timeout(&addr, timeout) {
            Ok(sock) => return Ok(sock),
            Err(e) => last_err = Some(e),
        }
    }
    Err(OracleError::operational(format!(
        "Oracle TCP connect to {host}:{port} failed: {}",
        last_err.map_or_else(|| "unreachable".to_owned(), |e| e.to_string())
    )))
}

fn start_tns_reset_relay(
    connect_string: &str,
    parsed: &ParsedTcpTarget,
    connect_timeout: Duration,
) -> Result<(String, Arc<TcpStream>, RelayAcceptGuard), OracleError> {
    let usock = connect_tcp_with_timeout(&parsed.host, parsed.port, connect_timeout)?;
    let usock_handle =
        Arc::new(usock.try_clone().map_err(|e| {
            OracleError::operational(format!("failed cloning Oracle TCP socket: {e}"))
        })?);
    let listener = TcpListener::bind(("127.0.0.1", 0)).map_err(|e| {
        OracleError::operational(format!("failed binding local Oracle TNS relay socket: {e}"))
    })?;
    let local_port = listener
        .local_addr()
        .map_err(|e| OracleError::operational(format!("failed reading relay local_addr: {e}")))?
        .port();
    let local_connect_str = rewrite_target_to_local_port(connect_string, parsed, local_port);
    let abort_flag = Arc::new(AtomicBool::new(false));
    let abort_for_thread = Arc::clone(&abort_flag);

    thread::Builder::new()
        .name("vtb-ora-tns-rx".to_owned())
        .spawn(move || {
            if let Ok((csock, _)) = listener.accept() {
                drop(listener);
                if abort_for_thread.load(Ordering::Acquire) {
                    let _ = csock.shutdown(Shutdown::Both);
                    let _ = usock.shutdown(Shutdown::Both);
                    return;
                }
                relay_tns_connection(csock, usock);
            } else {
                let _ = usock.shutdown(Shutdown::Both);
            }
        })
        .map_err(|e| {
            OracleError::Interface(format!("failed spawning Oracle TNS relay thread: {e}"))
        })?;

    Ok((
        local_connect_str,
        usock_handle,
        RelayAcceptGuard {
            local_port,
            abort_flag,
            armed: true,
        },
    ))
}

fn relay_target(
    enable_reset_relay: bool,
    protocol: OracleProtocol,
    connect_string: &str,
) -> Option<ParsedTcpTarget> {
    if !enable_reset_relay || protocol != OracleProtocol::Tcp {
        return None;
    }
    parse_single_tcp_target(connect_string)
}

fn dial_oracledb_inner(
    cfg: &OracleClientConfig,
    enable_reset_relay: bool,
) -> Result<DialedOracleSession, OracleError> {
    let resolved = resolve_endpoint(cfg)?;
    let (user_owned, password_owned) =
        if cfg.externalauth || cfg.auth_mode == OracleAuthMode::External {
            let cred = crate::seps::resolve_seps_credentials(cfg, &resolved.connect_string)?;
            (cred.user, cred.password)
        } else {
            let user = cfg.user.as_deref().unwrap_or("system").to_owned();
            let password = resolved
                .bearer_token
                .as_deref()
                .or(cfg.password.as_deref())
                .unwrap_or("")
                .to_owned();
            (user, password)
        };
    let user = user_owned.as_str();
    let password = password_owned.as_str();

    let mut ora_cfg = oracledb::Config::default()
        .set_credentials(user, password)
        .set_stmtcachesize(cfg.stmtcachesize as usize)
        .set_transport_connect_timeout(Some(cfg.connect_timeout));

    if let Some(ref proxy_user) = cfg.proxy_user {
        ora_cfg = ora_cfg.set_proxy_user(proxy_user);
    }
    if let Some(ref dir) = cfg.tns_admin {
        ora_cfg = ora_cfg.set_config_dir(dir);
    }
    if let Some(ref cclass) = cfg.cclass {
        ora_cfg = ora_cfg.set_cclass(cclass.clone());
    }
    let ephemeral_wallet = match resolve_tls_wallet_location(cfg, &resolved)? {
        ResolvedTlsWalletLocation::None => None,
        ResolvedTlsWalletLocation::ExistingDir(wallet_dir) => {
            ora_cfg = ora_cfg.set_wallet_location(wallet_dir);
            if let Some(ref wallet_pw) = cfg.wallet_password {
                ora_cfg = ora_cfg.set_wallet_password(wallet_pw);
            }
            None
        }
        ResolvedTlsWalletLocation::Ephemeral(eph) => {
            ora_cfg = ora_cfg.set_wallet_location(eph.path().to_string_lossy().into_owned());
            if let Some(ref wallet_pw) = cfg.wallet_password {
                ora_cfg = ora_cfg.set_wallet_password(wallet_pw);
            }
            Some(eph)
        }
    };

    let mut relay_bundle = None;
    let effective_connect_str = if let Some(parsed) = relay_target(
        enable_reset_relay,
        resolved.protocol,
        &resolved.connect_string,
    ) {
        let (local_str, upstream_sock, guard) =
            start_tns_reset_relay(&resolved.connect_string, &parsed, cfg.connect_timeout)?;
        relay_bundle = Some((upstream_sock, guard));
        local_str
    } else {
        resolved.connect_string
    };

    ora_cfg = ora_cfg
        .set_connect_string(&effective_connect_str)
        .map_err(|e| OracleError::from_oracledb(&e))?;

    if let Some((_, ref mut guard)) = relay_bundle {
        guard.armed = false;
    }

    let conn_res = oracledb::connect(ora_cfg);
    drop(ephemeral_wallet);
    let conn = match conn_res {
        Ok(c) => c,
        Err(e) => {
            if let Some((ref sock, ref guard)) = relay_bundle {
                guard.abort_flag.store(true, Ordering::Release);
                let _ = sock.shutdown(Shutdown::Both);
                let _ = TcpStream::connect(("127.0.0.1", guard.local_port));
            }
            return Err(OracleError::from_oracledb(&e));
        }
    };

    let upstream_socket = relay_bundle.map(|(sock, _)| sock);

    if let Some(timeout_ms) = cfg.call_timeout_ms {
        conn.set_call_timeout(Some(Duration::from_millis(timeout_ms)))
            .map_err(|e| OracleError::from_oracledb(&e))?;
    }
    if let Some(ref cid) = cfg.client_identifier {
        conn.set_client_identifier(cid)
            .map_err(|e| OracleError::from_oracledb(&e))?;
    }
    if let Some(ref module) = cfg.module {
        conn.set_module(module)
            .map_err(|e| OracleError::from_oracledb(&e))?;
    }
    if let Some(ref action) = cfg.action {
        conn.set_action(action)
            .map_err(|e| OracleError::from_oracledb(&e))?;
    }
    // Upstream blocker (oracledb 26.0.0-beta.7): Connection::set_ecid is not exposed;
    // cfg.ecid remains local-only diagnostic staging on WorkerSession.

    match cfg.session_timezone_action()? {
        SessionTimezoneAction::Inherit => {}
        SessionTimezoneAction::Set(tz) => {
            let alter_sql = format!("ALTER SESSION SET TIME_ZONE = '{tz}'");
            conn.execute(&alter_sql, &[])
                .map_err(|e| OracleError::from_oracledb(&e))?;
        }
    }

    Ok(DialedOracleSession {
        conn,
        upstream_socket,
    })
}

/// Establish a cancellable [`DialedOracleSession`] wrapping TNS `MARKER_TYPE_RESET` recovery over TCP.
pub fn connect_oracledb_session(
    cfg: &OracleClientConfig,
) -> Result<DialedOracleSession, OracleError> {
    dial_oracledb_inner(cfg, cfg.enable_reset_relay)
}

/// Establish a direct physical `oracledb::Connection` from a validated [`OracleClientConfig`].
pub fn connect_oracledb(cfg: &OracleClientConfig) -> Result<oracledb::Connection, OracleError> {
    dial_oracledb_inner(cfg, false).map(|s| s.conn)
}

#[cfg(test)]
mod tests {
    use std::io::{Cursor, Read, Write};
    use std::net::{Shutdown, TcpListener, TcpStream};
    use std::thread;

    use zip::write::SimpleFileOptions;

    use super::{
        OracleWalletMaterial, TNS_MARKER_INTERRUPT, TNS_MARKER_RESET, TNS_PACKET_ACCEPT,
        TNS_PACKET_MARKER, parse_single_tcp_target, relay_target, relay_tns_connection,
        resolve_endpoint, rewrite_target_to_local_port,
    };
    use crate::config::{OracleClientConfig, OracleProtocol, RawOracleOptions};
    use crate::errors::OracleError;

    const SAMPLE_EWALLET_PEM: &[u8] = b"-----BEGIN CERTIFICATE-----\n\
MIIBkTCB+wIJAKHHCgVZU6pJMA0GCSqGSIb3DQEBCwUAMBExDzANBgNVBAMMBnRl\n\
c3RjYTAeFw0yNDAxMDEwMDAwMDBaFw0zNDAxMDEwMDAwMDBaMBExDzANBgNVBAMM\n\
BnRlc3RjYTBcMA0GCSqGSIb3DQEBAQUAA0sAMEgCQQC7o96n3tW2tB6n0vV5b2tM\n\
1rK+4q2f4yH5gR5m0nC2xG7hJ8kL9mN0pQ1rS2tU3vW4xY5zA6bC7dE8fG9hAgMB\n\
AAGjUzBRMB0GA1UdDgQWBBT1234567890abcdef1234567890TAfBgNVHSMEGDAW\n\
gBT1234567890abcdef1234567890TAMBgNVHRMEBTADAQH/MA0GCSqGSIb3DQEB\n\
CwUAA0EAkL9mN0pQ1rS2tU3vW4xY5zA6bC7dE8fG9hI0jK1lM2nO3pQ4rS5tU6vW\n\
7xY8zA9bC0dE1fG2hI3jK4lM5nO6pQ==\n\
-----END CERTIFICATE-----\n\
-----BEGIN PRIVATE KEY-----\n\
MIIBVQIBADANBgkqhkiG9w0BAQEFAASCAT8wggE7AgEAAkEAu6Pep97VtrQep9L1\n\
eW9rTNa9vuKtn+Mh+YEeZtJwtcR+4SfJCy5nTtK1ItbVOO1+MWOcwOmwu3RPHxvo\n\
QIDAQABAkB5b2tM1rK+4q2f4yH5gR5m0nC2xG7hJ8kL9mN0pQ1rS2tU3vW4xY5z\n\
A6bC7dE8fG9hI0jK1lM2nO3pQ4rS5tU5AiEA5tU6vW7xY8zA9bC0dE1fG2hI3jK4\n\
lM5nO6pQ7rS8tU9vAiEA4xY5zA6bC7dE8fG9hI0jK1lM2nO3pQ4rS5tU6vW7xY8C\n\
IQD1rS2tU3vW4xY5zA6bC7dE8fG9hI0jK1lM2nO3pQ4rS5tUQiEAmN0pQ1rS2tU3\n\
vW4xY5zA6bC7dE8fG9hI0jK1lM2nO3pQAiEA2tU3vW4xY5zA6bC7dE8fG9hI0jK1\n\
lM2nO3pQ4rS5tU6v\n\
-----END PRIVATE KEY-----\n";

    fn build_synthetic_wallet_zip() -> Vec<u8> {
        let mut buf = Cursor::new(Vec::new());
        {
            let mut zip = zip::ZipWriter::new(&mut buf);
            let opts = SimpleFileOptions::default();
            zip.start_file("tnsnames.ora", opts).expect("start file");
            zip.write_all(
                b"mydb_high = (DESCRIPTION=(ADDRESS=(PROTOCOL=TCPS)(PORT=1522)(HOST=adb.us-ashburn-1.oraclecloud.com))(CONNECT_DATA=(SERVER=DEDICATED)(SERVICE_NAME=g1_mydb_high.adb.oraclecloud.com))(SECURITY=(SSL_SERVER_CERT_DN=\"CN=adb.us-ashburn-1.oraclecloud.com\")))\n",
            )
            .expect("write tnsnames");
            zip.start_file("ewallet.pem", opts).expect("start pem");
            zip.write_all(SAMPLE_EWALLET_PEM).expect("write pem");
            zip.finish().expect("finish zip");
        }
        buf.into_inner()
    }

    #[test]
    fn wallet_material_extracts_zip_in_memory_and_resolves_alias() {
        let zip_bytes = build_synthetic_wallet_zip();
        let wallet = OracleWalletMaterial::from_zip_bytes(&zip_bytes).expect("valid wallet zip");
        assert_eq!(wallet.cert_der_count, 1);
        assert!(wallet.has_private_key);
        let desc = wallet.resolve_alias("mydb_high").expect("mydb_high alias");
        assert_eq!(desc.host, "adb.us-ashburn-1.oraclecloud.com");
        assert_eq!(desc.port, 1522);
        assert_eq!(
            desc.service_name.as_deref(),
            Some("g1_mydb_high.adb.oraclecloud.com")
        );
    }

    #[test]
    fn resolve_endpoint_handles_wallet_alias_and_ora_12154_on_unknown_alias() {
        let temp_dir =
            std::env::temp_dir().join(format!("vtb-ora-wallet-test-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&temp_dir);
        std::fs::create_dir_all(&temp_dir).expect("create tempdir");
        let zip_path = temp_dir.join("Wallet_MYDB.zip");
        std::fs::write(&zip_path, build_synthetic_wallet_zip()).expect("write zip");

        let cfg = OracleClientConfig::validate(RawOracleOptions {
            dsn: Some("mydb_high".to_owned()),
            wallet_location: Some(zip_path.to_string_lossy().into_owned()),
            ..Default::default()
        })
        .expect("valid cfg");
        let resolved = resolve_endpoint(&cfg).expect("resolved");
        assert_eq!(resolved.protocol, OracleProtocol::Tcps);
        assert!(
            resolved
                .connect_string
                .contains("g1_mydb_high.adb.oraclecloud.com")
        );

        let bad_cfg = OracleClientConfig::validate(RawOracleOptions {
            dsn: Some("unknown_alias".to_owned()),
            wallet_location: Some(zip_path.to_string_lossy().into_owned()),
            ..Default::default()
        })
        .expect("valid cfg");
        let err = resolve_endpoint(&bad_cfg).expect_err("unknown alias must fail");
        assert!(matches!(err, OracleError::Server { code: 12154, .. }));
        let _ = std::fs::remove_dir_all(&temp_dir);
    }

    #[test]
    fn resolve_endpoint_supports_token_auth_and_rejects_empty_token() {
        let ok_cfg = OracleClientConfig::validate(RawOracleOptions {
            auth_mode: "token".to_owned(),
            access_token: Some("mock-oauth-token".to_owned()),
            ..Default::default()
        })
        .expect("valid cfg");
        let resolved = resolve_endpoint(&ok_cfg).expect("resolved");
        assert_eq!(resolved.bearer_token.as_deref(), Some("mock-oauth-token"));

        let missing_cfg = OracleClientConfig::validate(RawOracleOptions {
            auth_mode: "token".to_owned(),
            access_token: None,
            ..Default::default()
        })
        .expect("valid cfg");
        assert!(matches!(
            resolve_endpoint(&missing_cfg),
            Err(OracleError::Config(_))
        ));
    }

    #[test]
    fn parse_and_rewrite_single_tcp_targets_preserves_service_and_skips_tcps() {
        let easy = parse_single_tcp_target("db.internal:5531/FREEPDB1:POOLED")
            .expect("easy connect should parse");
        assert_eq!(easy.host, "db.internal");
        assert_eq!(easy.port, 5531);
        assert_eq!(
            rewrite_target_to_local_port("db.internal:5531/FREEPDB1:POOLED", &easy, 41234),
            "127.0.0.1:41234/FREEPDB1:POOLED"
        );

        let ipv6 = parse_single_tcp_target("//[::1]:1521/FREEPDB1").expect("ipv6 easy connect");
        assert_eq!(ipv6.host, "::1");
        assert_eq!(ipv6.port, 1521);
        assert_eq!(
            rewrite_target_to_local_port("//[::1]:1521/FREEPDB1", &ipv6, 42345),
            "127.0.0.1:42345/FREEPDB1"
        );

        let desc_str = "(DESCRIPTION=(ADDRESS=(PROTOCOL=TCP)(HOST=ora.internal)(PORT=1525))(CONNECT_DATA=(SERVICE_NAME=FREEPDB1)))";
        let desc = parse_single_tcp_target(desc_str).expect("single-host tcp descriptor");
        assert_eq!(desc.host, "ora.internal");
        assert_eq!(desc.port, 1525);
        assert_eq!(
            rewrite_target_to_local_port(desc_str, &desc, 43456),
            "(DESCRIPTION=(ADDRESS=(PROTOCOL=TCP)(HOST=127.0.0.1)(PORT=43456))(CONNECT_DATA=(SERVICE_NAME=FREEPDB1)))"
        );

        assert!(parse_single_tcp_target("tcps://adb.example.com:1522/mydb_high").is_none());
        assert!(parse_single_tcp_target(
            "(DESCRIPTION=(ADDRESS=(PROTOCOL=TCPS)(HOST=adb.example.com)(PORT=1522))(CONNECT_DATA=(SERVICE_NAME=s)))"
        )
        .is_none());
        assert!(parse_single_tcp_target(
            "(DESCRIPTION=(ADDRESS_LIST=(ADDRESS=(PROTOCOL=TCP)(HOST=h1)(PORT=1521))(ADDRESS=(PROTOCOL=TCP)(HOST=h2)(PORT=1521)))(CONNECT_DATA=(SERVICE_NAME=s)))"
        )
        .is_none());
    }

    #[test]
    fn relay_tns_connection_frames_32bit_accept_and_duplicates_unsolicited_reset() {
        let client_listener = TcpListener::bind(("127.0.0.1", 0)).expect("bind client side");
        let upstream_listener = TcpListener::bind(("127.0.0.1", 0)).expect("bind upstream side");
        let client_port = client_listener.local_addr().expect("addr").port();
        let upstream_port = upstream_listener.local_addr().expect("addr").port();

        let mut client_end = TcpStream::connect(("127.0.0.1", client_port)).expect("client conn");
        let (relay_csock, _) = client_listener.accept().expect("accept client");
        let relay_usock = TcpStream::connect(("127.0.0.1", upstream_port)).expect("upstream conn");
        let (mut server_end, _) = upstream_listener.accept().expect("accept upstream");

        let relay_thread = thread::spawn(move || {
            relay_tns_connection(relay_csock, relay_usock);
        });

        // 1. 16-bit CONNECT frame (client -> server) followed by ACCEPT v319 (server -> client).
        let connect_pkt = [0x00, 0x0A, 0x00, 0x00, 0x01, 0x00, 0x00, 0x00, 0xAA, 0xBB];
        client_end.write_all(&connect_pkt).expect("write connect");
        let mut srv_buf = [0u8; 10];
        server_end.read_exact(&mut srv_buf).expect("read connect");
        assert_eq!(srv_buf, connect_pkt);

        let accept_pkt = [
            0x00,
            0x0C,
            0x00,
            0x00,
            TNS_PACKET_ACCEPT,
            0x00,
            0x00,
            0x00,
            0x01,
            0x3F,
            0x00,
            0x00,
        ];
        server_end.write_all(&accept_pkt).expect("write accept");
        let mut cli_accept = [0u8; 12];
        client_end.read_exact(&mut cli_accept).expect("read accept");
        assert_eq!(cli_accept, accept_pkt);

        // 2. Post-ACCEPT 32-bit DATA frame (client -> server) switches framing cleanly after block.
        let data_pkt = [
            0x00, 0x00, 0x00, 0x0C, 0x06, 0x00, 0x00, 0x00, 0x11, 0x22, 0x33, 0x44,
        ];
        client_end.write_all(&data_pkt).expect("write 32-bit data");
        let mut srv_data = [0u8; 12];
        server_end
            .read_exact(&mut srv_data)
            .expect("read 32-bit data");
        assert_eq!(srv_data, data_pkt);

        // 3. Unsolicited server MARKER_TYPE_RESET (OOB ALTER SYSTEM CANCEL SQL) is duplicated once.
        let reset_marker = [
            0x00,
            0x00,
            0x00,
            0x0B,
            TNS_PACKET_MARKER,
            0x20,
            0x00,
            0x00,
            0x01,
            0x00,
            TNS_MARKER_RESET,
        ];
        server_end
            .write_all(&reset_marker)
            .expect("write unsolicited reset");
        let mut doubled = [0u8; 22];
        client_end
            .read_exact(&mut doubled)
            .expect("read duplicated reset");
        assert_eq!(&doubled[..11], &reset_marker);
        assert_eq!(&doubled[11..], &reset_marker);

        // Subsequent server DATA resets `reset_active`.
        server_end.write_all(&data_pkt).expect("write server data");
        let mut cli_data = [0u8; 12];
        client_end
            .read_exact(&mut cli_data)
            .expect("read server data");
        assert_eq!(cli_data, data_pkt);

        // 4. Client-initiated MARKER_TYPE_INTERRUPT -> server MARKER_TYPE_RESET forwarded 1x only, followed by DATA.
        let interrupt_marker = [
            0x00,
            0x00,
            0x00,
            0x0B,
            TNS_PACKET_MARKER,
            0x20,
            0x00,
            0x00,
            0x01,
            0x00,
            TNS_MARKER_INTERRUPT,
        ];
        client_end
            .write_all(&interrupt_marker)
            .expect("write interrupt");
        let mut srv_int = [0u8; 11];
        server_end.read_exact(&mut srv_int).expect("read interrupt");
        assert_eq!(srv_int, interrupt_marker);

        server_end
            .write_all(&reset_marker)
            .expect("write ack reset");
        server_end
            .write_all(&data_pkt)
            .expect("write trailing data");
        let mut single_and_data = [0u8; 23];
        client_end
            .read_exact(&mut single_and_data)
            .expect("read single reset + data");
        assert_eq!(&single_and_data[..11], &reset_marker);
        assert_eq!(&single_and_data[11..], &data_pkt);

        let _ = client_end.shutdown(Shutdown::Both);
        let _ = server_end.shutdown(Shutdown::Both);
        relay_thread.join().expect("relay shuts down cleanly");
    }

    #[test]
    fn relay_target_returns_some_for_single_tcp_target_when_enabled() {
        let target = relay_target(true, OracleProtocol::Tcp, "db.internal:1521/FREEPDB1")
            .expect("single TCP target should enable relay");
        assert_eq!(target.host, "db.internal");
        assert_eq!(target.port, 1521);
    }

    #[test]
    fn relay_target_returns_none_when_disabled() {
        assert!(relay_target(false, OracleProtocol::Tcp, "db.internal:1521/FREEPDB1").is_none());
    }

    #[test]
    fn relay_target_returns_none_for_tcps_protocol() {
        assert!(relay_target(true, OracleProtocol::Tcps, "db.internal:1522/FREEPDB1").is_none());
        assert!(
            relay_target(
                true,
                OracleProtocol::Tcps,
                "tcps://adb.example.com:1522/mydb_high",
            )
            .is_none()
        );
    }

    #[test]
    fn relay_target_returns_none_for_multi_address_descriptor() {
        let address_list = "(DESCRIPTION=(ADDRESS_LIST=(ADDRESS=(PROTOCOL=TCP)(HOST=h1)(PORT=1521))(ADDRESS=(PROTOCOL=TCP)(HOST=h2)(PORT=1521)))(CONNECT_DATA=(SERVICE_NAME=s)))";
        assert!(relay_target(true, OracleProtocol::Tcp, address_list).is_none());
    }

    static TOKEN_CACHE_TEST_LOCK: std::sync::Mutex<()> = std::sync::Mutex::new(());

    #[test]
    fn token_cache_reuses_persistent_entry_and_works_inside_tokio_runtime() {
        use std::collections::BTreeMap;
        use std::io::{Read, Write};
        use std::net::TcpListener;
        use std::sync::Arc;
        use std::sync::atomic::{AtomicUsize, Ordering};

        let _lock = TOKEN_CACHE_TEST_LOCK
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        super::ORACLE_TOKEN_CACHES
            .write()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .clear();

        // Static access_token and bearer_token must bypass ORACLE_TOKEN_CACHES entirely.
        for key in ["access_token", "bearer_token"] {
            let mut static_opts = BTreeMap::new();
            static_opts.insert(key.to_owned(), "  static-secret-tok  ".to_owned());
            assert!(super::get_or_create_token_cache(&static_opts).is_none());
            let cfg = OracleClientConfig::validate(RawOracleOptions {
                auth_mode: "token".to_owned(),
                token_auth_options: Some(static_opts),
                ..Default::default()
            })
            .expect("valid static cfg");
            assert_eq!(
                resolve_endpoint(&cfg)
                    .expect("static resolve")
                    .bearer_token
                    .as_deref(),
                Some("static-secret-tok")
            );
        }
        // Prefixed static tokens (and static-backed impersonation) return a cache without
        // inserting into ORACLE_TOKEN_CACHES.
        for key in ["google_access_token", "gcs_bearer_token"] {
            let mut static_opts = BTreeMap::new();
            static_opts.insert(key.to_owned(), "  static-prefixed-tok  ".to_owned());
            static_opts.insert("allow_ambient_adc".to_owned(), "false".to_owned());
            let cache = super::get_or_create_token_cache(&static_opts)
                .expect("prefixed static token cache");
            assert!(cache.is_static());
            let cfg = OracleClientConfig::validate(RawOracleOptions {
                auth_mode: "token".to_owned(),
                token_auth_options: Some(static_opts),
                ..Default::default()
            })
            .expect("valid prefixed static cfg");
            assert_eq!(
                resolve_endpoint(&cfg)
                    .expect("prefixed static resolve")
                    .bearer_token
                    .as_deref(),
                Some("static-prefixed-tok")
            );
        }
        let mut impersonated_static = BTreeMap::new();
        impersonated_static.insert("google_access_token".to_owned(), "static-base".to_owned());
        impersonated_static.insert(
            "impersonate_service_account".to_owned(),
            "sa@example.iam.gserviceaccount.com".to_owned(),
        );
        impersonated_static.insert("allow_ambient_adc".to_owned(), "false".to_owned());
        let imp_cache = super::get_or_create_token_cache(&impersonated_static)
            .expect("impersonated static token cache");
        assert!(imp_cache.is_static());
        assert_eq!(
            super::ORACLE_TOKEN_CACHES
                .read()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .len(),
            0
        );

        let listener = TcpListener::bind("127.0.0.1:0").expect("bind metadata stub");
        let addr = listener.local_addr().expect("local addr");
        let hits = Arc::new(AtomicUsize::new(0));
        let hits_server = Arc::clone(&hits);
        let server = std::thread::spawn(move || {
            let (mut stream, _) = listener.accept().expect("accept metadata request");
            let mut buf = [0u8; 1024];
            let _ = stream.read(&mut buf);
            hits_server.fetch_add(1, Ordering::AcqRel);
            let body = r#"{"access_token":"meta-tok-1","expires_in":3600,"token_type":"Bearer"}"#;
            let resp = format!(
                "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                body.len()
            );
            stream.write_all(resp.as_bytes()).expect("write response");
        });

        let mut opts1 = BTreeMap::new();
        opts1.insert("use_metadata_server".to_owned(), "true".to_owned());
        opts1.insert("metadata_host".to_owned(), format!("http://{addr}"));
        opts1.insert("allow_ambient_adc".to_owned(), "false".to_owned());
        opts1.insert("proxy_policy".to_owned(), "direct".to_owned());
        opts1.insert("quota_project_id".to_owned(), "proj-a".to_owned());

        let mut opts2 = BTreeMap::new();
        opts2.insert(" quota_project_id ".to_owned(), "proj-a".to_owned());
        opts2.insert("use_metadata_server".to_owned(), " true ".to_owned());
        opts2.insert("metadata_host".to_owned(), format!(" http://{addr} "));
        opts2.insert("allow_ambient_adc".to_owned(), "false".to_owned());
        opts2.insert("proxy_policy".to_owned(), "direct".to_owned());

        let c1 = super::get_or_create_token_cache(&opts1).expect("cache 1");
        let c2 = super::get_or_create_token_cache(&opts2).expect("cache 2");
        assert!(
            Arc::ptr_eq(&c1, &c2),
            "normalized identical options must hit the same persistent GcpTokenCache"
        );
        assert!(
            c1.get_cached(super::unix_now_ms()).is_none(),
            "cache must be cold before calling resolve_endpoint inside Tokio runtime"
        );

        let cfg = OracleClientConfig::validate(RawOracleOptions {
            auth_mode: "token".to_owned(),
            token_auth_options: Some(opts1),
            ..Default::default()
        })
        .expect("valid cfg");

        // Resolve on a cold cache inside an active Tokio runtime to exercise block_on_db.
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .expect("test runtime");
        let nested_resolved = rt
            .block_on(async { resolve_endpoint(&cfg) })
            .expect("nested cold resolve");
        assert_eq!(nested_resolved.bearer_token.as_deref(), Some("meta-tok-1"));
        server.join().expect("metadata server join");
        assert_eq!(hits.load(Ordering::Acquire), 1);

        // Second call reuses the cached snapshot without contacting the closed server.
        let resolved = resolve_endpoint(&cfg).expect("cached sync resolve");
        assert_eq!(resolved.bearer_token.as_deref(), Some("meta-tok-1"));
    }

    #[test]
    fn token_cache_enforces_bounded_capacity() {
        use std::collections::BTreeMap;

        let _lock = TOKEN_CACHE_TEST_LOCK
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        for idx in 0..(super::ORACLE_TOKEN_CACHE_MAX_ENTRIES + 12) {
            let mut opts = BTreeMap::new();
            opts.insert("use_metadata_server".to_owned(), "true".to_owned());
            opts.insert(
                "metadata_host".to_owned(),
                format!("http://127.0.0.1:{}", 10_000 + idx),
            );
            opts.insert("allow_ambient_adc".to_owned(), "false".to_owned());
            opts.insert("proxy_policy".to_owned(), "direct".to_owned());
            assert!(super::get_or_create_token_cache(&opts).is_some());
        }
        let len = super::ORACLE_TOKEN_CACHES
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .len();
        assert!(
            len <= super::ORACLE_TOKEN_CACHE_MAX_ENTRIES,
            "cache size {len} exceeded cap {}",
            super::ORACLE_TOKEN_CACHE_MAX_ENTRIES
        );
    }

    #[test]
    fn resolve_endpoint_extracts_in_memory_zip_bytes_and_merges_pem_override() {
        let zip_bytes = build_synthetic_wallet_zip();
        let cfg = OracleClientConfig::validate(RawOracleOptions {
            dsn: Some("mydb_high".to_owned()),
            cwallet_sso_data: Some(zip_bytes.clone()),
            ..Default::default()
        })
        .expect("valid cfg");
        let resolved = resolve_endpoint(&cfg).expect("resolved from in-memory zip");
        assert_eq!(resolved.protocol, OracleProtocol::Tcps);
        assert!(
            resolved
                .connect_string
                .contains("g1_mydb_high.adb.oraclecloud.com")
        );
        let wallet = resolved.wallet.expect("extracted wallet material");
        assert_eq!(wallet.cert_der_count, 1);
        assert!(wallet.has_private_key);
        assert!(!wallet.ewallet_pem.is_empty());

        let cfg_with_pem = OracleClientConfig::validate(RawOracleOptions {
            dsn: Some("mydb_high".to_owned()),
            cwallet_sso_data: Some(zip_bytes),
            pem_cert_data: Some(SAMPLE_EWALLET_PEM.to_vec()),
            ..Default::default()
        })
        .expect("valid cfg with pem override");
        let resolved_with_pem = resolve_endpoint(&cfg_with_pem).expect("resolved with pem");
        let merged_wallet = resolved_with_pem.wallet.expect("merged wallet");
        assert_eq!(merged_wallet.ewallet_pem, SAMPLE_EWALLET_PEM);
        assert_eq!(merged_wallet.cert_der_count, 1);
        assert!(merged_wallet.has_private_key);
    }

    #[test]
    fn ephemeral_wallet_dir_writes_only_ewallet_pem_enforces_modes_and_zeroizes_on_drop() {
        use std::fs;
        #[cfg(unix)]
        use std::io::{Seek, SeekFrom};
        #[cfg(unix)]
        use std::os::unix::fs::PermissionsExt;

        let wallet = OracleWalletMaterial::from_raw_buffers(
            Some("mydb_high = (DESCRIPTION=(ADDRESS=(PROTOCOL=TCPS)(HOST=h)(PORT=1522))(CONNECT_DATA=(SERVICE_NAME=s)))"),
            Some("WALLET_LOCATION=(SOURCE=(METHOD=file))"),
            Some(SAMPLE_EWALLET_PEM),
            Some(b"FAKE-SSO-SECRET-BYTES"),
        )
        .expect("valid wallet material");

        let eph = super::EphemeralWalletDir::from_material(&wallet).expect("create ephemeral dir");
        let dir_path = eph.path().to_path_buf();
        let pem_path = dir_path.join("ewallet.pem");
        let sso_path = dir_path.join("cwallet.sso");
        let tns_path = dir_path.join("tnsnames.ora");
        let sqlnet_path = dir_path.join("sqlnet.ora");

        assert!(dir_path.is_dir());
        assert_eq!(fs::read(&pem_path).expect("read pem"), SAMPLE_EWALLET_PEM);
        assert!(
            !sso_path.exists(),
            "cwallet.sso must never be written to /tmp"
        );
        assert!(
            !tns_path.exists(),
            "tnsnames.ora must never be written to /tmp"
        );
        assert!(
            !sqlnet_path.exists(),
            "sqlnet.ora must never be written to /tmp"
        );

        #[cfg(unix)]
        {
            let dir_mode = fs::metadata(&dir_path)
                .expect("stat dir")
                .permissions()
                .mode()
                & 0o777;
            assert_eq!(dir_mode, 0o700, "ephemeral wallet dir mode must be 0o700");

            let mode = fs::metadata(&pem_path)
                .expect("stat file")
                .permissions()
                .mode()
                & 0o777;
            assert_eq!(mode, 0o600, "ewallet.pem must be 0o600");
        }

        let debug_str = format!("{eph:?}");
        assert!(debug_str.contains("EphemeralWalletDir"));
        assert!(!debug_str.contains("PRIVATE KEY"));
        assert!(!debug_str.contains("FAKE-SSO-SECRET-BYTES"));

        #[cfg(unix)]
        let mut pem_inode = fs::File::open(&pem_path).expect("open pem inode");

        drop(eph);

        assert!(!dir_path.exists(), "ephemeral wallet dir must be removed");
        assert!(!pem_path.exists(), "ewallet.pem must be unlinked");

        #[cfg(unix)]
        {
            pem_inode.seek(SeekFrom::Start(0)).expect("seek pem");
            let mut pem_after = Vec::new();
            pem_inode.read_to_end(&mut pem_after).expect("read pem");
            assert_eq!(pem_after, vec![0u8; SAMPLE_EWALLET_PEM.len()]);
        }
    }

    #[test]
    fn ephemeral_wallet_dir_error_path_zeroizes_partial_files_and_removes_dir() {
        use std::fs;
        #[cfg(unix)]
        use std::io::{Seek, SeekFrom};

        let dir = super::create_unique_wallet_dir().expect("create dir");
        let pem_path = dir.join("ewallet.pem");
        let dir_clone = dir.clone();

        let err_res = (|| -> Result<super::EphemeralWalletDir, OracleError> {
            let mut guard = super::EphemeralWalletDir {
                dir: dir_clone,
                files: Vec::with_capacity(2),
            };
            guard.write_secret_file("ewallet.pem", SAMPLE_EWALLET_PEM)?;
            guard.write_secret_file("ewallet.pem", b"duplicate-fails-create-new")?;
            Ok(guard)
        })();
        assert!(matches!(err_res, Err(OracleError::Config(_))));
        assert!(
            !dir.exists(),
            "directory must be removed on partial-write error"
        );
        assert!(!pem_path.exists(), "partial ewallet.pem must be unlinked");

        #[cfg(unix)]
        {
            let dir2 = super::create_unique_wallet_dir().expect("create dir2");
            let pem_path2 = dir2.join("ewallet.pem");
            let mut open_inode: Option<fs::File> = None;
            let res = (|| -> Result<super::EphemeralWalletDir, OracleError> {
                let mut guard = super::EphemeralWalletDir {
                    dir: dir2.clone(),
                    files: Vec::with_capacity(2),
                };
                guard.write_secret_file("ewallet.pem", SAMPLE_EWALLET_PEM)?;
                open_inode = Some(fs::File::open(&pem_path2).expect("open inode"));
                guard.write_secret_file("missing_subdir/second.pem", b"fails")?;
                Ok(guard)
            })();
            assert!(matches!(res, Err(OracleError::Config(_))));
            assert!(!dir2.exists());
            let mut inode = open_inode.expect("inode captured before drop");
            inode.seek(SeekFrom::Start(0)).expect("seek");
            let mut after = Vec::new();
            inode.read_to_end(&mut after).expect("read");
            assert_eq!(after, vec![0u8; SAMPLE_EWALLET_PEM.len()]);
        }
    }

    #[test]
    fn resolve_tls_wallet_location_skips_seps_only_zip_and_bypasses_dir_on_pem_override() {
        let mut seps_only_zip = Cursor::new(Vec::new());
        {
            let mut z = zip::ZipWriter::new(&mut seps_only_zip);
            let opts = SimpleFileOptions::default();
            z.start_file("tnsnames.ora", opts).expect("start tns");
            z.write_all(
                b"seps_alias = (DESCRIPTION=(ADDRESS=(PROTOCOL=TCPS)(PORT=1522)(HOST=adb.example.com))(CONNECT_DATA=(SERVICE_NAME=seps_svc)))\n",
            )
            .expect("write tns");
            z.start_file("cwallet.sso", opts).expect("start sso");
            z.write_all(b"SSO-ONLY-PAYLOAD").expect("write sso");
            z.finish().expect("finish zip");
        }
        let seps_cfg = OracleClientConfig::validate(RawOracleOptions {
            dsn: Some("seps_alias".to_owned()),
            cwallet_sso_data: Some(seps_only_zip.into_inner()),
            externalauth: true,
            ..Default::default()
        })
        .expect("valid seps-only cfg");
        let seps_resolved = resolve_endpoint(&seps_cfg).expect("resolve seps-only zip");
        assert_eq!(seps_resolved.protocol, OracleProtocol::Tcps);
        assert!(matches!(
            super::resolve_tls_wallet_location(&seps_cfg, &seps_resolved).expect("wallet loc"),
            super::ResolvedTlsWalletLocation::None
        ));

        let temp_dir =
            std::env::temp_dir().join(format!("vtb-ora-dir-override-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&temp_dir);
        std::fs::create_dir_all(&temp_dir).expect("create tempdir");
        std::fs::write(
            temp_dir.join("tnsnames.ora"),
            "dir_alias = (DESCRIPTION=(ADDRESS=(PROTOCOL=TCPS)(PORT=1522)(HOST=adb.example.com))(CONNECT_DATA=(SERVICE_NAME=dir_svc)))\n",
        )
        .expect("write tnsnames");

        let dir_no_pem_cfg = OracleClientConfig::validate(RawOracleOptions {
            dsn: Some("dir_alias".to_owned()),
            wallet_location: Some(temp_dir.to_string_lossy().into_owned()),
            ..Default::default()
        })
        .expect("valid dir cfg without pem");
        let dir_no_pem_resolved = resolve_endpoint(&dir_no_pem_cfg).expect("resolve dir");
        assert!(matches!(
            super::resolve_tls_wallet_location(&dir_no_pem_cfg, &dir_no_pem_resolved)
                .expect("no pem dir loc"),
            super::ResolvedTlsWalletLocation::None
        ));

        let dir_override_cfg = OracleClientConfig::validate(RawOracleOptions {
            dsn: Some("dir_alias".to_owned()),
            wallet_location: Some(temp_dir.to_string_lossy().into_owned()),
            pem_cert_data: Some(SAMPLE_EWALLET_PEM.to_vec()),
            ..Default::default()
        })
        .expect("valid dir cfg with pem override");
        let dir_override_resolved =
            resolve_endpoint(&dir_override_cfg).expect("resolve dir with pem override");
        assert_eq!(
            dir_override_resolved
                .wallet
                .as_ref()
                .expect("wallet")
                .ewallet_pem,
            SAMPLE_EWALLET_PEM
        );
        let loc_override =
            super::resolve_tls_wallet_location(&dir_override_cfg, &dir_override_resolved)
                .expect("override wallet loc");
        assert!(matches!(
            loc_override,
            super::ResolvedTlsWalletLocation::Ephemeral(_)
        ));
        drop(loc_override);

        std::fs::write(temp_dir.join("ewallet.pem"), SAMPLE_EWALLET_PEM).expect("write pem");
        let dir_with_pem_resolved = resolve_endpoint(&dir_no_pem_cfg).expect("resolve dir pem");
        assert!(matches!(
            super::resolve_tls_wallet_location(&dir_no_pem_cfg, &dir_with_pem_resolved)
                .expect("existing dir loc"),
            super::ResolvedTlsWalletLocation::ExistingDir(_)
        ));
        let _ = std::fs::remove_dir_all(&temp_dir);
    }

    #[test]
    fn wallet_zip_enforces_entry_cap_size_caps_duplicates_and_path_traversal() {
        let mut too_many = Cursor::new(Vec::new());
        {
            let mut z = zip::ZipWriter::new(&mut too_many);
            let opts = SimpleFileOptions::default();
            for idx in 0..=super::MAX_WALLET_ZIP_ENTRIES {
                z.start_file(format!("f_{idx}.txt"), opts).expect("start");
                z.write_all(b"x").expect("write");
            }
            z.finish().expect("finish");
        }
        assert!(matches!(
            OracleWalletMaterial::from_zip_bytes(&too_many.into_inner()),
            Err(OracleError::Config(_))
        ));

        let mut bomb = Cursor::new(Vec::new());
        {
            let mut z = zip::ZipWriter::new(&mut bomb);
            let opts =
                SimpleFileOptions::default().compression_method(zip::CompressionMethod::Deflated);
            z.start_file("tnsnames.ora", opts).expect("start");
            z.write_all(&vec![b'A'; super::MAX_WALLET_ENTRY_BYTES + 1])
                .expect("write");
            z.finish().expect("finish");
        }
        assert!(matches!(
            OracleWalletMaterial::from_zip_bytes(&bomb.into_inner()),
            Err(OracleError::Config(_))
        ));

        let mut total_bomb = Cursor::new(Vec::new());
        {
            let mut z = zip::ZipWriter::new(&mut total_bomb);
            let opts =
                SimpleFileOptions::default().compression_method(zip::CompressionMethod::Deflated);
            for idx in 0..5 {
                z.start_file(format!("part_{idx}.dat"), opts)
                    .expect("start");
                z.write_all(&vec![b'B'; 1_000_000]).expect("write");
            }
            z.finish().expect("finish");
        }
        assert!(matches!(
            OracleWalletMaterial::from_zip_bytes(&total_bomb.into_inner()),
            Err(OracleError::Config(_))
        ));

        let mut dup = Cursor::new(Vec::new());
        {
            let mut z = zip::ZipWriter::new(&mut dup);
            let opts = SimpleFileOptions::default();
            z.start_file("ewallet.pem", opts).expect("start 1");
            z.write_all(SAMPLE_EWALLET_PEM).expect("write 1");
            z.start_file("sub/ewallet.pem", opts).expect("start 2");
            z.write_all(SAMPLE_EWALLET_PEM).expect("write 2");
            z.finish().expect("finish");
        }
        assert!(matches!(
            OracleWalletMaterial::from_zip_bytes(&dup.into_inner()),
            Err(OracleError::Config(_))
        ));

        for bad_path in ["../ewallet.pem", "a/../../cwallet.sso", r"sub\ewallet.pem"] {
            let mut trav = Cursor::new(Vec::new());
            {
                let mut z = zip::ZipWriter::new(&mut trav);
                let opts = SimpleFileOptions::default();
                z.start_file(bad_path, opts).expect("start bad");
                z.write_all(b"evil").expect("write bad");
                z.finish().expect("finish");
            }
            assert!(
                matches!(
                    OracleWalletMaterial::from_zip_bytes(&trav.into_inner()),
                    Err(OracleError::Config(_))
                ),
                "expected traversal rejection for {bad_path:?}"
            );
        }
    }
}
