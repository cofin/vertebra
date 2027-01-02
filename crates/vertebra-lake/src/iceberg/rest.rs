//! Apache Iceberg REST Catalog client supporting OAuth2, Bearer, SigV4, `/v1/config`, and vended credentials.

use std::collections::HashMap;
use std::fmt;
use std::sync::Arc;
use std::time::{Duration, Instant};

use arrow_schema::SchemaRef;
use async_trait::async_trait;
use reqwest::header::{AUTHORIZATION, CONTENT_TYPE, HeaderMap, HeaderName, HeaderValue};
use serde::{Deserialize, Serialize};
use tokio::sync::RwLock;
use url::Url;
use vertebra_core::util::url_is_local_endpoint;
use vertebra_storage::signing::{AwsSigV4HeaderConfig, sign_aws_sigv4_headers};
use vertebra_storage::store::ObjectStoreEngine;

use crate::catalog::{
    LakeCatalog, LakeTable, PartitionSpec, TableIdentifier, normalize_object_key,
};
use crate::error::LakeError;
use crate::iceberg::metadata::{
    IcebergPartitionSpec, IcebergSnapshot, IcebergTableMetadata, arrow_schema_to_iceberg,
};
use crate::iceberg::table::{IcebergCommitter, IcebergTable};

const MAX_REST_RESPONSE_BYTES: usize = 16 * 1024 * 1024;
const DEFAULT_REST_TIMEOUT_SECS: u64 = 30;
const OAUTH_EXPIRY_SAFETY_MARGIN: Duration = Duration::from_secs(30);

/// Authentication strategy for an Apache Iceberg REST Catalog.
#[derive(Clone)]
pub enum IcebergRestAuth {
    None,
    Bearer(String),
    OAuth2ClientCredentials {
        client_id: String,
        client_secret: String,
        scope: Option<String>,
        token_url: Option<String>,
    },
    SigV4(AwsSigV4HeaderConfig),
}

fn redact_url_for_debug(raw: &str) -> String {
    let Ok(mut parsed) = Url::parse(raw) else {
        return "<redacted>".to_string();
    };
    if parsed.password().is_some() || !parsed.username().is_empty() {
        let _ = parsed.set_username("redacted");
        let _ = parsed.set_password(Some("redacted"));
    }
    if parsed.query().is_some() {
        parsed.set_query(Some("redacted"));
    }
    parsed.to_string()
}

fn validate_rest_url(raw_url: &str, allow_http: bool, label: &str) -> Result<Url, LakeError> {
    let parsed = Url::parse(raw_url)
        .map_err(|e| LakeError::InvalidInput(format!("invalid {label}: {e}")))?;
    if parsed.scheme() == "http" && !allow_http && !url_is_local_endpoint(raw_url) {
        return Err(LakeError::InvalidInput(format!(
            "cleartext http:// {label} requires allow_http='true' for non-local endpoints"
        )));
    }
    if !matches!(parsed.scheme(), "http" | "https") {
        return Err(LakeError::InvalidInput(format!(
            "unsupported {label} scheme '{}'",
            parsed.scheme()
        )));
    }
    Ok(parsed)
}

fn validate_rest_prefix(raw: &str) -> Result<String, LakeError> {
    let trimmed = raw.trim().trim_matches('/');
    if trimmed.is_empty() {
        return Ok(String::new());
    }
    if trimmed.contains('\\')
        || trimmed.contains('\0')
        || trimmed.contains('?')
        || trimmed.contains('#')
    {
        return Err(LakeError::InvalidInput(
            "Iceberg REST prefix contains forbidden characters".to_string(),
        ));
    }
    let mut clean_segments = Vec::new();
    for seg in trimmed.split('/') {
        let lower = seg.to_ascii_lowercase();
        if seg.is_empty()
            || seg == "."
            || seg == ".."
            || matches!(lower.as_str(), "%2e" | "%2e%2e" | ".%2e" | "%2e.")
        {
            return Err(LakeError::InvalidInput(format!(
                "Iceberg REST prefix contains invalid segment '{seg}'"
            )));
        }
        clean_segments.push(seg);
    }
    Ok(clean_segments.join("/"))
}

impl fmt::Debug for IcebergRestAuth {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::None => f.write_str("IcebergRestAuth::None"),
            Self::Bearer(_) => f.write_str("IcebergRestAuth::Bearer(<redacted>)"),
            Self::OAuth2ClientCredentials {
                client_id,
                scope,
                token_url,
                ..
            } => f
                .debug_struct("IcebergRestAuth::OAuth2ClientCredentials")
                .field("client_id", client_id)
                .field("client_secret", &"<redacted>")
                .field("scope", scope)
                .field("token_url", &token_url.as_deref().map(redact_url_for_debug))
                .finish(),
            Self::SigV4(cfg) => f.debug_tuple("IcebergRestAuth::SigV4").field(cfg).finish(),
        }
    }
}

/// Configuration for [`IcebergRestCatalog`].
#[derive(Clone)]
pub struct IcebergRestCatalogConfig {
    pub uri: String,
    pub warehouse: Option<String>,
    pub prefix: Option<String>,
    pub auth: IcebergRestAuth,
    pub storage_options: HashMap<String, String>,
    pub headers: HashMap<String, String>,
    pub timeout_secs: Option<u64>,
}

impl fmt::Debug for IcebergRestCatalogConfig {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("IcebergRestCatalogConfig")
            .field("uri", &redact_url_for_debug(&self.uri))
            .field("warehouse", &self.warehouse)
            .field("prefix", &self.prefix)
            .field("auth", &self.auth)
            .field("storage_options", &"<redacted>")
            .field("headers", &"<redacted>")
            .field("timeout_secs", &self.timeout_secs)
            .finish()
    }
}

struct CachedOAuthToken {
    token: String,
    expires_at: Instant,
}

/// Apache Iceberg REST Catalog client (Polaris, Unity Catalog UniForm, BigLake Iceberg, Tabular).
pub struct IcebergRestCatalog {
    config: IcebergRestCatalogConfig,
    base_url: String,
    client: reqwest::Client,
    resolved_prefix: Arc<RwLock<Option<String>>>,
    config_defaults: Arc<RwLock<HashMap<String, String>>>,
    config_overrides: Arc<RwLock<HashMap<String, String>>>,
    oauth_token: Arc<RwLock<Option<CachedOAuthToken>>>,
    override_store: Option<Arc<ObjectStoreEngine>>,
}

impl IcebergRestCatalog {
    /// Construct a new REST catalog client after validating the endpoint URL and headers.
    pub fn new(config: IcebergRestCatalogConfig) -> Result<Self, LakeError> {
        let allow_http = config
            .storage_options
            .get("allow_http")
            .is_some_and(|v| v.eq_ignore_ascii_case("true") || v == "1");
        let _ = validate_rest_url(&config.uri, allow_http, "Iceberg REST catalog URI")?;
        if let IcebergRestAuth::OAuth2ClientCredentials {
            token_url: Some(tu),
            ..
        } = &config.auth
        {
            let _ = validate_rest_url(tu, allow_http, "Iceberg REST OAuth2 token_url")?;
        }
        let initial_prefix = match &config.prefix {
            Some(p) => Some(validate_rest_prefix(p)?),
            None => None,
        };

        let timeout = Duration::from_secs(config.timeout_secs.unwrap_or(DEFAULT_REST_TIMEOUT_SECS));
        let mut builder = reqwest::Client::builder()
            .timeout(timeout)
            .redirect(reqwest::redirect::Policy::none());
        if url_is_local_endpoint(&config.uri) {
            builder = builder.no_proxy();
        }
        let client = builder
            .build()
            .map_err(|e| LakeError::Catalog(format!("failed to build REST HTTP client: {e}")))?;

        let base_url = config.uri.trim_end_matches('/').to_string();

        Ok(Self {
            config,
            base_url,
            client,
            resolved_prefix: Arc::new(RwLock::new(initial_prefix)),
            config_defaults: Arc::new(RwLock::new(HashMap::new())),
            config_overrides: Arc::new(RwLock::new(HashMap::new())),
            oauth_token: Arc::new(RwLock::new(None)),
            override_store: None,
        })
    }

    /// Attach a custom [`ObjectStoreEngine`] override (useful for in-memory or custom tests).
    #[must_use]
    pub fn with_store_override(mut self, store: Arc<ObjectStoreEngine>) -> Self {
        self.override_store = Some(store);
        self
    }

    async fn resolve_prefix(&self) -> Result<String, LakeError> {
        if let Some(existing) = self.resolved_prefix.read().await.as_ref() {
            return Ok(existing.clone());
        }
        let mut url = format!("{}/v1/config", self.base_url);
        if let Some(wh) = &self.config.warehouse {
            let encoded = encode_query_component(wh);
            url.push_str(&format!("?warehouse={encoded}"));
        }
        let bytes = self
            .send_json_request(reqwest::Method::GET, &url, None)
            .await?;
        let resp: CatalogConfigResponse = serde_json::from_slice(&bytes)?;
        let prefix = resp
            .overrides
            .get("prefix")
            .or_else(|| resp.defaults.get("prefix"))
            .cloned()
            .unwrap_or_default();
        let normalized = validate_rest_prefix(&prefix)?;
        *self.config_defaults.write().await = resp.defaults;
        *self.config_overrides.write().await = resp.overrides;
        *self.resolved_prefix.write().await = Some(normalized.clone());
        Ok(normalized)
    }

    async fn v1_path(&self, suffix: &str) -> Result<String, LakeError> {
        let prefix = self.resolve_prefix().await?;
        let clean_suffix = suffix.trim_start_matches('/');
        if prefix.is_empty() {
            Ok(format!("{}/v1/{clean_suffix}", self.base_url))
        } else {
            Ok(format!("{}/v1/{prefix}/{clean_suffix}", self.base_url))
        }
    }

    async fn fetch_oauth_token(&self) -> Result<String, LakeError> {
        if let Some(cached) = self.oauth_token.read().await.as_ref()
            && Instant::now() < cached.expires_at
        {
            return Ok(cached.token.clone());
        }
        let IcebergRestAuth::OAuth2ClientCredentials {
            client_id,
            client_secret,
            scope,
            token_url,
        } = &self.config.auth
        else {
            return Err(LakeError::InvalidInput(
                "OAuth2 token requested without OAuth2 credentials".to_string(),
            ));
        };
        let endpoint = token_url
            .clone()
            .unwrap_or_else(|| format!("{}/v1/oauth/tokens", self.base_url));
        let mut form = vec![
            ("grant_type", "client_credentials".to_string()),
            ("client_id", client_id.clone()),
            ("client_secret", client_secret.clone()),
        ];
        if let Some(sc) = scope {
            form.push(("scope", sc.clone()));
        }
        let form_body = form
            .iter()
            .map(|(k, v)| {
                format!(
                    "{}={}",
                    encode_query_component(k),
                    encode_query_component(v)
                )
            })
            .collect::<Vec<_>>()
            .join("&");
        let resp = self
            .client
            .post(&endpoint)
            .header(
                CONTENT_TYPE,
                HeaderValue::from_static("application/x-www-form-urlencoded"),
            )
            .body(form_body)
            .send()
            .await
            .map_err(|e| {
                LakeError::Catalog(format!("OAuth2 token request failed: {}", e.without_url()))
            })?;
        let status = resp.status();
        let body = read_bounded_body(resp, MAX_REST_RESPONSE_BYTES).await?;
        if !status.is_success() {
            return Err(LakeError::Catalog(format!(
                "OAuth2 token endpoint returned HTTP {}",
                status.as_u16()
            )));
        }
        let parsed: OAuthTokenResponse = serde_json::from_slice(&body)?;
        let ttl = Duration::from_secs(parsed.expires_in.unwrap_or(3600))
            .saturating_sub(OAUTH_EXPIRY_SAFETY_MARGIN);
        let token = parsed.access_token;
        *self.oauth_token.write().await = Some(CachedOAuthToken {
            token: token.clone(),
            expires_at: Instant::now() + ttl,
        });
        Ok(token)
    }

    async fn build_headers(
        &self,
        method: &reqwest::Method,
        url: &str,
        body: &[u8],
    ) -> Result<HeaderMap, LakeError> {
        let mut headers = HeaderMap::new();
        headers.insert(CONTENT_TYPE, HeaderValue::from_static("application/json"));
        for (k, v) in &self.config.headers {
            let name = HeaderName::from_bytes(k.as_bytes()).map_err(|e| {
                LakeError::InvalidInput(format!("invalid REST header name '{k}': {e}"))
            })?;
            let val = HeaderValue::from_str(v).map_err(|e| {
                LakeError::InvalidInput(format!("invalid REST header value for '{k}': {e}"))
            })?;
            headers.insert(name, val);
        }
        match &self.config.auth {
            IcebergRestAuth::None => {}
            IcebergRestAuth::Bearer(tok) => {
                let val = HeaderValue::from_str(&format!("Bearer {tok}")).map_err(|_| {
                    LakeError::InvalidInput("invalid Bearer token header characters".to_string())
                })?;
                headers.insert(AUTHORIZATION, val);
            }
            IcebergRestAuth::OAuth2ClientCredentials { .. } => {
                let tok = self.fetch_oauth_token().await?;
                let val = HeaderValue::from_str(&format!("Bearer {tok}")).map_err(|_| {
                    LakeError::InvalidInput("invalid OAuth2 token header characters".to_string())
                })?;
                headers.insert(AUTHORIZATION, val);
            }
            IcebergRestAuth::SigV4(sig_cfg) => {
                let now = chrono::Utc::now().timestamp();
                let signed = sign_aws_sigv4_headers(
                    sig_cfg,
                    method.as_str(),
                    url,
                    body,
                    "application/json",
                    now,
                )?;
                for (k, v) in signed {
                    let name = HeaderName::from_bytes(k.as_bytes()).map_err(|e| {
                        LakeError::Catalog(format!("invalid SigV4 header '{k}': {e}"))
                    })?;
                    let val = HeaderValue::from_str(&v).map_err(|e| {
                        LakeError::Catalog(format!("invalid SigV4 header value for '{k}': {e}"))
                    })?;
                    headers.insert(name, val);
                }
            }
        }
        Ok(headers)
    }

    async fn send_json_request(
        &self,
        method: reqwest::Method,
        url: &str,
        payload: Option<&[u8]>,
    ) -> Result<Vec<u8>, LakeError> {
        let body_bytes = payload.unwrap_or(&[]);
        let headers = self.build_headers(&method, url, body_bytes).await?;
        let mut req = self.client.request(method, url).headers(headers);
        if let Some(p) = payload {
            req = req.body(p.to_vec());
        }
        let resp = req.send().await.map_err(|e| {
            LakeError::Catalog(format!("Iceberg REST request failed: {}", e.without_url()))
        })?;
        let status = resp.status();
        let bytes = read_bounded_body(resp, MAX_REST_RESPONSE_BYTES).await?;
        match status.as_u16() {
            200..=299 => Ok(bytes),
            404 => Err(LakeError::NotFound(extract_rest_error_message(&bytes, 404))),
            409 => Err(LakeError::Conflict(extract_rest_error_message(&bytes, 409))),
            400 => Err(LakeError::InvalidInput(extract_rest_error_message(
                &bytes, 400,
            ))),
            code => Err(LakeError::Catalog(format!(
                "Iceberg REST catalog HTTP {code}: {}",
                extract_rest_error_message(&bytes, code)
            ))),
        }
    }

    fn resolve_table_store_root(&self, table_location: &str) -> String {
        if let Some(warehouse) = self.config.warehouse.as_deref() {
            let trimmed = warehouse.trim();
            if trimmed.contains("://") && normalize_object_key(trimmed, table_location).is_ok() {
                return trimmed.to_string();
            }
        }
        table_location.to_string()
    }

    async fn build_table_store(
        &self,
        location: &str,
        vended_config: &HashMap<String, String>,
    ) -> Result<Arc<ObjectStoreEngine>, LakeError> {
        if let Some(store) = &self.override_store {
            return Ok(Arc::clone(store));
        }
        let mut merged = HashMap::new();
        {
            let defaults = self.config_defaults.read().await;
            map_vended_iceberg_config(&defaults, &mut merged);
        }
        merged.extend(self.config.storage_options.clone());
        {
            let overrides = self.config_overrides.read().await;
            map_vended_iceberg_config(&overrides, &mut merged);
        }
        map_vended_iceberg_config(vended_config, &mut merged);
        let store = ObjectStoreEngine::from_url(location, Some(&merged))?;
        Ok(Arc::new(store))
    }

    async fn commit_table_snapshot(
        &self,
        id: &TableIdentifier,
        expected_parent_snapshot_id: Option<i64>,
        new_snapshot: IcebergSnapshot,
    ) -> Result<IcebergTableMetadata, LakeError> {
        let ns = encode_namespace(&id.namespace);
        let tbl = encode_path_segment(&id.name);
        let url = self
            .v1_path(&format!("namespaces/{ns}/tables/{tbl}"))
            .await?;

        let commit_req = CommitTableRequest {
            requirements: vec![CommitRequirement::AssertRefSnapshotId {
                ref_name: "main".to_string(),
                snapshot_id: expected_parent_snapshot_id,
            }],
            updates: vec![
                TableUpdate::AddSnapshot {
                    snapshot: new_snapshot.clone(),
                },
                TableUpdate::SetSnapshotRef {
                    ref_name: "main".to_string(),
                    ref_type: "branch".to_string(),
                    snapshot_id: new_snapshot.snapshot_id,
                },
            ],
        };
        let payload = serde_json::to_vec(&commit_req)?;
        let resp_bytes = self
            .send_json_request(reqwest::Method::POST, &url, Some(&payload))
            .await?;
        let resp: CommitTableResponse = serde_json::from_slice(&resp_bytes)?;
        resp.metadata.validate()?;
        Ok(resp.metadata)
    }
}

/// Map Iceberg REST vended credential keys into `vertebra-storage` `ObjectStoreEngine` options
/// without ever logging or exposing secret values.
pub(crate) fn map_vended_iceberg_config(
    vended: &HashMap<String, String>,
    target: &mut HashMap<String, String>,
) {
    for (k, v) in vended {
        match k.as_str() {
            "s3.access-key-id" => {
                target.insert("access_key_id".to_string(), v.clone());
            }
            "s3.secret-access-key" => {
                target.insert("secret_access_key".to_string(), v.clone());
            }
            "s3.session-token" => {
                target.insert("session_token".to_string(), v.clone());
            }
            "s3.region" | "client.region" => {
                target.insert("region".to_string(), v.clone());
            }
            "s3.endpoint" => {
                target.insert("endpoint".to_string(), v.clone());
            }
            "gcs.oauth2.token" => {
                target.insert("access_token".to_string(), v.clone());
            }
            "adls.sas-token" => {
                target.insert("sas_token".to_string(), v.clone());
            }
            _ => {}
        }
    }
}

struct RestTableCommitter {
    catalog: Arc<IcebergRestCatalog>,
    identifier: TableIdentifier,
}

#[async_trait]
impl IcebergCommitter for RestTableCommitter {
    async fn commit_snapshot(
        &self,
        expected_parent_snapshot_id: Option<i64>,
        new_snapshot: IcebergSnapshot,
        _updated_metadata: IcebergTableMetadata,
    ) -> Result<IcebergTableMetadata, LakeError> {
        self.catalog
            .commit_table_snapshot(&self.identifier, expected_parent_snapshot_id, new_snapshot)
            .await
    }
}

#[async_trait]
impl LakeCatalog for IcebergRestCatalog {
    fn as_any(&self) -> &dyn std::any::Any {
        self
    }

    async fn list_namespaces(
        &self,
        parent: Option<&[String]>,
    ) -> Result<Vec<Vec<String>>, LakeError> {
        let mut url = self.v1_path("namespaces").await?;
        if let Some(p) = parent
            && !p.is_empty()
        {
            url.push_str(&format!("?parent={}", encode_namespace(p)));
        }
        let bytes = self
            .send_json_request(reqwest::Method::GET, &url, None)
            .await?;
        let resp: ListNamespacesResponse = serde_json::from_slice(&bytes)?;
        Ok(resp.namespaces)
    }

    async fn create_namespace(
        &self,
        namespace: &[String],
        properties: HashMap<String, String>,
    ) -> Result<(), LakeError> {
        if namespace.is_empty() {
            return Err(LakeError::InvalidInput(
                "namespace must not be empty".to_string(),
            ));
        }
        let url = self.v1_path("namespaces").await?;
        let req = CreateNamespaceRequest {
            namespace: namespace.to_vec(),
            properties,
        };
        let payload = serde_json::to_vec(&req)?;
        let _ = self
            .send_json_request(reqwest::Method::POST, &url, Some(&payload))
            .await?;
        Ok(())
    }

    async fn list_tables(&self, namespace: &[String]) -> Result<Vec<TableIdentifier>, LakeError> {
        if namespace.is_empty() {
            return Err(LakeError::InvalidInput(
                "namespace must not be empty".to_string(),
            ));
        }
        let ns = encode_namespace(namespace);
        let url = self.v1_path(&format!("namespaces/{ns}/tables")).await?;
        let bytes = self
            .send_json_request(reqwest::Method::GET, &url, None)
            .await?;
        let resp: ListTablesResponse = serde_json::from_slice(&bytes)?;
        Ok(resp.identifiers)
    }

    async fn load_table(&self, id: &TableIdentifier) -> Result<Arc<dyn LakeTable>, LakeError> {
        if id.namespace.is_empty() {
            return Err(LakeError::InvalidInput(
                "table namespace must not be empty for Iceberg REST catalog".to_string(),
            ));
        }
        let ns = encode_namespace(&id.namespace);
        let tbl = encode_path_segment(&id.name);
        let url = self
            .v1_path(&format!("namespaces/{ns}/tables/{tbl}"))
            .await?;
        let bytes = self
            .send_json_request(reqwest::Method::GET, &url, None)
            .await?;
        let resp: LoadTableResponse = serde_json::from_slice(&bytes)?;
        resp.metadata.validate()?;
        let store_root = self.resolve_table_store_root(&resp.metadata.location);
        let store = self.build_table_store(&store_root, &resp.config).await?;
        let committer = Arc::new(RestTableCommitter {
            catalog: Arc::new(self.clone_shared()),
            identifier: id.clone(),
        });
        Ok(Arc::new(IcebergTable::new_with_store_root(
            id.clone(),
            resp.metadata,
            store,
            store_root,
            committer,
        )?))
    }

    async fn create_table(
        &self,
        id: &TableIdentifier,
        schema: SchemaRef,
        partition_spec: Option<PartitionSpec>,
        properties: HashMap<String, String>,
    ) -> Result<Arc<dyn LakeTable>, LakeError> {
        if id.namespace.is_empty() {
            return Err(LakeError::InvalidInput(
                "table namespace must not be empty for Iceberg REST catalog".to_string(),
            ));
        }
        let ns = encode_namespace(&id.namespace);
        let url = self.v1_path(&format!("namespaces/{ns}/tables")).await?;
        let iceberg_schema = arrow_schema_to_iceberg(&schema, 1)?;
        let req = CreateTableRequest {
            name: id.name.clone(),
            schema: iceberg_schema,
            partition_spec: partition_spec
                .as_ref()
                .map(IcebergPartitionSpec::from_partition_spec),
            properties,
        };
        let payload = serde_json::to_vec(&req)?;
        let bytes = self
            .send_json_request(reqwest::Method::POST, &url, Some(&payload))
            .await?;
        let resp: LoadTableResponse = serde_json::from_slice(&bytes)?;
        resp.metadata.validate()?;
        let store_root = self.resolve_table_store_root(&resp.metadata.location);
        let store = self.build_table_store(&store_root, &resp.config).await?;
        let committer = Arc::new(RestTableCommitter {
            catalog: Arc::new(self.clone_shared()),
            identifier: id.clone(),
        });
        Ok(Arc::new(IcebergTable::new_with_store_root(
            id.clone(),
            resp.metadata,
            store,
            store_root,
            committer,
        )?))
    }

    async fn drop_table(&self, id: &TableIdentifier) -> Result<(), LakeError> {
        if id.namespace.is_empty() {
            return Err(LakeError::InvalidInput(
                "table namespace must not be empty for Iceberg REST catalog".to_string(),
            ));
        }
        let ns = encode_namespace(&id.namespace);
        let tbl = encode_path_segment(&id.name);
        let url = self
            .v1_path(&format!("namespaces/{ns}/tables/{tbl}"))
            .await?;
        let _ = self
            .send_json_request(reqwest::Method::DELETE, &url, None)
            .await?;
        Ok(())
    }
}

impl IcebergRestCatalog {
    fn clone_shared(&self) -> Self {
        Self {
            config: self.config.clone(),
            base_url: self.base_url.clone(),
            client: self.client.clone(),
            resolved_prefix: Arc::clone(&self.resolved_prefix),
            config_defaults: Arc::clone(&self.config_defaults),
            config_overrides: Arc::clone(&self.config_overrides),
            oauth_token: Arc::clone(&self.oauth_token),
            override_store: self.override_store.clone(),
        }
    }
}

async fn read_bounded_body(
    mut resp: reqwest::Response,
    max_bytes: usize,
) -> Result<Vec<u8>, LakeError> {
    if let Some(len) = resp.content_length()
        && len > max_bytes as u64
    {
        return Err(LakeError::Catalog(format!(
            "Iceberg REST response exceeds {max_bytes}-byte limit"
        )));
    }
    let mut out = Vec::new();
    while let Some(chunk) = resp.chunk().await.map_err(|e| {
        LakeError::Catalog(format!("failed reading REST response: {}", e.without_url()))
    })? {
        if out.len().saturating_add(chunk.len()) > max_bytes {
            return Err(LakeError::Catalog(format!(
                "Iceberg REST response exceeds {max_bytes}-byte limit"
            )));
        }
        out.extend_from_slice(&chunk);
    }
    Ok(out)
}

fn extract_rest_error_message(bytes: &[u8], status_code: u16) -> String {
    if let Ok(env) = serde_json::from_slice::<RestErrorEnvelope>(bytes) {
        return env.error.message;
    }
    format!("HTTP {status_code}")
}

fn encode_namespace(ns: &[String]) -> String {
    // Iceberg REST namespace separator is ASCII Unit Separator (0x1F -> %1F).
    ns.iter()
        .map(|seg| encode_path_segment(seg))
        .collect::<Vec<_>>()
        .join("%1F")
}

fn encode_path_segment(seg: &str) -> String {
    let mut out = String::with_capacity(seg.len());
    for byte in seg.as_bytes() {
        if byte.is_ascii_alphanumeric() || matches!(*byte, b'-' | b'_' | b'.' | b'~') {
            out.push(*byte as char);
        } else {
            out.push_str(&format!("%{byte:02X}"));
        }
    }
    out
}

fn encode_query_component(val: &str) -> String {
    encode_path_segment(val)
}

#[derive(Deserialize)]
struct CatalogConfigResponse {
    #[serde(default)]
    defaults: HashMap<String, String>,
    #[serde(default)]
    overrides: HashMap<String, String>,
}

#[derive(Deserialize)]
struct OAuthTokenResponse {
    access_token: String,
    #[serde(default)]
    expires_in: Option<u64>,
}

#[derive(Deserialize)]
struct ListNamespacesResponse {
    #[serde(default)]
    namespaces: Vec<Vec<String>>,
}

#[derive(Serialize)]
struct CreateNamespaceRequest {
    namespace: Vec<String>,
    properties: HashMap<String, String>,
}

#[derive(Deserialize)]
struct ListTablesResponse {
    #[serde(default)]
    identifiers: Vec<TableIdentifier>,
}

#[derive(Serialize)]
#[serde(rename_all = "kebab-case")]
struct CreateTableRequest {
    name: String,
    schema: crate::iceberg::metadata::IcebergSchema,
    #[serde(skip_serializing_if = "Option::is_none")]
    partition_spec: Option<IcebergPartitionSpec>,
    properties: HashMap<String, String>,
}

#[derive(Deserialize)]
struct LoadTableResponse {
    metadata: IcebergTableMetadata,
    #[serde(default)]
    config: HashMap<String, String>,
}

#[derive(Serialize)]
struct CommitTableRequest {
    requirements: Vec<CommitRequirement>,
    updates: Vec<TableUpdate>,
}

#[derive(Serialize)]
#[serde(tag = "type", rename_all = "kebab-case")]
enum CommitRequirement {
    AssertRefSnapshotId {
        #[serde(rename = "ref")]
        ref_name: String,
        #[serde(rename = "snapshot-id")]
        snapshot_id: Option<i64>,
    },
}

#[derive(Serialize)]
#[serde(tag = "action", rename_all = "kebab-case")]
enum TableUpdate {
    AddSnapshot {
        snapshot: IcebergSnapshot,
    },
    SetSnapshotRef {
        #[serde(rename = "ref-name")]
        ref_name: String,
        #[serde(rename = "type")]
        ref_type: String,
        #[serde(rename = "snapshot-id")]
        snapshot_id: i64,
    },
}

#[derive(Deserialize)]
struct CommitTableResponse {
    metadata: IcebergTableMetadata,
}

#[derive(Deserialize)]
struct RestErrorEnvelope {
    error: RestErrorDetail,
}

#[derive(Deserialize)]
struct RestErrorDetail {
    message: String,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn rest_config_validates_cleartext_http_and_redacts_secrets() {
        let err = IcebergRestCatalog::new(IcebergRestCatalogConfig {
            uri: "http://remote.example.com/catalog".to_string(),
            warehouse: None,
            prefix: None,
            auth: IcebergRestAuth::None,
            storage_options: HashMap::new(),
            headers: HashMap::new(),
            timeout_secs: None,
        })
        .err()
        .expect("remote cleartext http must fail closed");
        assert!(matches!(err, LakeError::InvalidInput(_)));

        let cfg = IcebergRestCatalogConfig {
            uri: "https://polaris.example.com/catalog".to_string(),
            warehouse: Some("wh1".to_string()),
            prefix: Some("p1".to_string()),
            auth: IcebergRestAuth::OAuth2ClientCredentials {
                client_id: "cid".to_string(),
                client_secret: "very-secret-oauth".to_string(),
                scope: None,
                token_url: None,
            },
            storage_options: HashMap::from([(
                "secret_access_key".to_string(),
                "very-secret-s3".to_string(),
            )]),
            headers: HashMap::from([("X-Token".to_string(), "very-secret-hdr".to_string())]),
            timeout_secs: Some(15),
        };
        let debug = format!("{cfg:?}");
        assert!(!debug.contains("very-secret-oauth"));
        assert!(!debug.contains("very-secret-s3"));
        assert!(!debug.contains("very-secret-hdr"));
        assert!(debug.contains("<redacted>"));

        let mut merged = HashMap::new();
        map_vended_iceberg_config(
            &HashMap::from([
                ("s3.access-key-id".to_string(), "AKIA".to_string()),
                ("s3.secret-access-key".to_string(), "SECRET".to_string()),
                ("s3.session-token".to_string(), "TOK".to_string()),
                ("gcs.oauth2.token".to_string(), "GCS_TOK".to_string()),
                ("adls.sas-token".to_string(), "SAS_TOK".to_string()),
            ]),
            &mut merged,
        );
        assert_eq!(
            merged.get("access_key_id").map(String::as_str),
            Some("AKIA")
        );
        assert_eq!(
            merged.get("secret_access_key").map(String::as_str),
            Some("SECRET")
        );
        assert_eq!(merged.get("session_token").map(String::as_str), Some("TOK"));
        assert_eq!(
            merged.get("access_token").map(String::as_str),
            Some("GCS_TOK")
        );
        assert_eq!(merged.get("sas_token").map(String::as_str), Some("SAS_TOK"));

        assert_eq!(
            encode_namespace(&["db".to_string(), "sub schema".to_string()]),
            "db%1Fsub%20schema"
        );

        let rest_cat = IcebergRestCatalog::new(IcebergRestCatalogConfig {
            uri: "https://polaris.example.com/catalog".to_string(),
            warehouse: Some("s3://my-bucket/warehouse".to_string()),
            prefix: None,
            auth: IcebergRestAuth::None,
            storage_options: HashMap::new(),
            headers: HashMap::new(),
            timeout_secs: Some(5),
        })
        .unwrap();
        assert_eq!(
            rest_cat.resolve_table_store_root("s3://my-bucket/warehouse/analytics/orders"),
            "s3://my-bucket/warehouse"
        );
        assert_eq!(
            rest_cat.resolve_table_store_root("s3://my-bucket/other/orders"),
            "s3://my-bucket/other/orders"
        );
        assert_eq!(
            rest_cat.resolve_table_store_root("s3://other-bucket/warehouse/orders"),
            "s3://other-bucket/warehouse/orders"
        );
    }
}
