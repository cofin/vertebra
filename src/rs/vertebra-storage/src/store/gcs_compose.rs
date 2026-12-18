use std::collections::HashMap;
use std::collections::hash_map::RandomState;
use std::hash::BuildHasher;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, LazyLock};

use object_store::gcp::GcpCredentialProvider;
use object_store::path::Path as StorePath;
use object_store::{ObjectStore, ObjectStoreExt};
use serde::Deserialize;
use vertebra_core::TlsProfile;
use vertebra_core::gcp_auth::SharedGcpTokenCacheHandle;
use vertebra_core::util::url_is_local_endpoint;

use super::config::{HttpTimeoutConfig, StoredObjectMeta, build_http_client};
use super::engine::{ObjectStoreEngine, runtime_handle};
use super::error::StorageError;

/// Maximum number of source objects accepted by one GCS JSON `compose` call.
pub(super) const GCS_COMPOSE_MAX_SOURCES: usize = 32;

pub(super) const DEFAULT_GCS_BASE_URL: &str = "https://storage.googleapis.com";

/// Process-wide sequence that makes GCS compose temporary names unique per call.
static COMPOSE_SEQ: AtomicU64 = AtomicU64::new(0);

/// Build a collision-resistant tag combining PID, OS-seeded random entropy, and monotonic sequence.
///
/// Including per-call OS randomness from [`RandomState`] prevents temporary compose object
/// collisions across concurrent containers sharing PID `1`.
fn compose_unique_tag() -> String {
    let pid = std::process::id();
    let seq = COMPOSE_SEQ.fetch_add(1, Ordering::Relaxed);
    let nonce_hi = RandomState::new().hash_one((pid, seq));
    let nonce_lo = RandomState::new().hash_one((seq, pid));
    format!("{pid:x}-{nonce_hi:016x}{nonce_lo:016x}-{seq:012x}")
}

static GCS_LOOPBACK_CLIENT: LazyLock<reqwest::Client> = LazyLock::new(|| {
    build_http_client(
        TlsProfile::Compatible,
        HttpTimeoutConfig::default(),
        true,
        32,
        None,
    )
    .unwrap_or_default()
});

static GCS_HTTP_CLIENT: LazyLock<reqwest::Client> = LazyLock::new(|| {
    build_http_client(
        TlsProfile::Compatible,
        HttpTimeoutConfig::default(),
        false,
        32,
        None,
    )
    .unwrap_or_default()
});

static GCS_STRICT_LOOPBACK_CLIENT: LazyLock<Result<reqwest::Client, String>> =
    LazyLock::new(|| {
        build_http_client(
            TlsProfile::Strict,
            HttpTimeoutConfig::default(),
            true,
            32,
            None,
        )
        .map_err(|e| e.to_string())
    });

static GCS_STRICT_HTTP_CLIENT: LazyLock<Result<reqwest::Client, String>> = LazyLock::new(|| {
    build_http_client(
        TlsProfile::Strict,
        HttpTimeoutConfig::default(),
        false,
        32,
        None,
    )
    .map_err(|e| e.to_string())
});

fn select_gcs_compose_client(
    base_url: &str,
    tls_profile: TlsProfile,
    timeouts: HttpTimeoutConfig,
) -> Result<reqwest::Client, StorageError> {
    let loopback = url_is_local_endpoint(base_url);
    if timeouts == HttpTimeoutConfig::default() {
        return match tls_profile {
            TlsProfile::Compatible => Ok(if loopback {
                GCS_LOOPBACK_CLIENT.clone()
            } else {
                GCS_HTTP_CLIENT.clone()
            }),
            TlsProfile::Strict => {
                let client = if loopback {
                    &*GCS_STRICT_LOOPBACK_CLIENT
                } else {
                    &*GCS_STRICT_HTTP_CLIENT
                };
                client
                    .as_ref()
                    .cloned()
                    .map_err(|msg| StorageError::InvalidInput(msg.clone()))
            }
        };
    }
    build_http_client(tls_profile, timeouts, loopback, 32, None)
}

/// Delete GCS compose temporaries on a detached runtime task when dropped with entries left.
///
/// The happy and error paths delete temporaries inline and then clear the list; entries only
/// remain when the compose future is dropped mid-flight.
struct ComposeTemporariesGuard {
    store: Arc<dyn ObjectStore>,
    temporaries: Vec<String>,
}

impl Drop for ComposeTemporariesGuard {
    fn drop(&mut self) {
        if self.temporaries.is_empty() {
            return;
        }
        let store = Arc::clone(&self.store);
        let temporaries = std::mem::take(&mut self.temporaries);
        drop(runtime_handle().spawn(async move {
            let deletions = temporaries.iter().map(|temp| {
                let store = &store;
                async move {
                    if let Ok(location) = StorePath::parse(temp) {
                        let _ = store.delete(&location).await;
                    }
                }
            });
            futures::future::join_all(deletions).await;
        }));
    }
}

/// Connection and credential state for GCS JSON API calls that `object_store` does not expose.
///
/// `credential_cache` is preferred because its snapshots carry a generation that can be
/// invalidated after a `401`; `credentials` is the provider `object_store` resolved for every
/// other credential source (static token, service account, ADC). `skip_signature` sends no
/// `Authorization` header.
#[derive(Clone, Debug)]
pub(super) struct GcsComposeContext {
    pub(super) bucket: String,
    pub(super) base_url: String,
    pub(super) credential_cache: Option<SharedGcpTokenCacheHandle>,
    pub(super) credentials: Option<GcpCredentialProvider>,
    pub(super) quota_project_id: Option<String>,
    pub(super) kms_key_name: Option<String>,
    pub(super) skip_signature: bool,
    pub(super) client: reqwest::Client,
}

impl GcsComposeContext {
    #[allow(
        clippy::too_many_arguments,
        reason = "internal GCS compose context bundles backend configuration fields"
    )]
    pub(super) fn new(
        bucket: String,
        base_url: String,
        credential_cache: Option<SharedGcpTokenCacheHandle>,
        credentials: Option<GcpCredentialProvider>,
        quota_project_id: Option<String>,
        kms_key_name: Option<String>,
        skip_signature: bool,
        tls_profile: TlsProfile,
        timeouts: HttpTimeoutConfig,
    ) -> Result<Self, StorageError> {
        let client = select_gcs_compose_client(&base_url, tls_profile, timeouts)?;
        Ok(Self {
            bucket,
            base_url,
            credential_cache,
            credentials,
            quota_project_id,
            kms_key_name,
            skip_signature,
            client,
        })
    }
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct GcsComposeResponse {
    name: Option<String>,
    size: Option<String>,
    etag: Option<String>,
    generation: Option<String>,
    content_type: Option<String>,
    updated: Option<String>,
}

impl ObjectStoreEngine {
    pub(super) async fn gcs_compose_tree(
        &self,
        ctx: &GcsComposeContext,
        sources: Vec<String>,
        dst: &str,
        content_type: Option<String>,
    ) -> Result<StoredObjectMeta, StorageError> {
        let mut guard = ComposeTemporariesGuard {
            store: Arc::clone(&self.inner),
            temporaries: Vec::new(),
        };
        let composed = async {
            let mut level = sources;
            if level.len() > GCS_COMPOSE_MAX_SOURCES {
                let unique = compose_unique_tag();
                while level.len() > GCS_COMPOSE_MAX_SOURCES {
                    let mut next =
                        Vec::with_capacity(level.len().div_ceil(GCS_COMPOSE_MAX_SOURCES));
                    for group in level.chunks(GCS_COMPOSE_MAX_SOURCES) {
                        if let [single] = group {
                            next.push(single.clone());
                            continue;
                        }
                        let temp = format!("{dst}.compose-{unique}-{:04}", guard.temporaries.len());
                        guard.temporaries.push(temp.clone());
                        Self::gcs_compose_call(ctx, group, &temp, None).await?;
                        next.push(temp);
                    }
                    level = next;
                }
            }
            let response =
                Self::gcs_compose_call(ctx, &level, dst, content_type.as_deref()).await?;
            // GCS JSON-API `compose` returns an opaque base64 ETag that is incompatible with the
            // XML-API `If-Match` ETag format used by `object_store` (`head`/`put_opts`); fetch
            // canonical XML-API metadata via `head(dst)` and fall back to JSON `content_type`.
            let mut meta = self.head(dst).await?;
            if meta.content_type.is_none() {
                meta.content_type = response.content_type;
            }
            Ok(meta)
        }
        .await;
        let deletions = guard.temporaries.iter().map(|temp| async move {
            if let Ok(location) = StorePath::parse(temp) {
                let _ = self.inner.delete(&location).await;
            }
        });
        futures::future::join_all(deletions).await;
        guard.temporaries.clear();
        composed
    }

    async fn gcs_compose_call(
        ctx: &GcsComposeContext,
        sources: &[String],
        dst: &str,
        content_type: Option<&str>,
    ) -> Result<StoredObjectMeta, StorageError> {
        let mut url = format!(
            "{}/storage/v1/b/{}/o/{}/compose",
            ctx.base_url,
            crate::signing::rfc3986_encode(&ctx.bucket, true),
            crate::signing::rfc3986_encode(dst, true)
        );
        if let Some(ref key) = ctx.kms_key_name {
            url.push_str("?kmsKeyName=");
            url.push_str(&crate::signing::rfc3986_encode(key, true));
        }
        let mut destination = serde_json::Map::new();
        if let Some(ct) = content_type {
            destination.insert(
                "contentType".to_string(),
                serde_json::Value::String(ct.to_string()),
            );
        }
        let body = serde_json::json!({
            "sourceObjects": sources
                .iter()
                .map(|name| serde_json::json!({ "name": name }))
                .collect::<Vec<_>>(),
            "destination": destination,
        });
        let client = &ctx.client;
        let send = |bearer: Option<String>, snapshot_project: Option<String>| {
            let mut req = client.post(&url).json(&body);
            if let Some(token) = bearer.filter(|t| !t.is_empty()) {
                req = req.bearer_auth(token);
            }
            if let Some(project) = ctx.quota_project_id.clone().or(snapshot_project) {
                req = req.header("x-goog-user-project", project);
            }
            req.send()
        };
        let transport_err = |err: reqwest::Error| {
            Self::gcs_generic_error(format!("GCS compose request for '{dst}' failed: {err}"))
        };

        let resp = if ctx.skip_signature {
            send(None, None).await.map_err(transport_err)?
        } else if let Some(ref cache) = ctx.credential_cache {
            let snap = cache
                .get_or_refresh()
                .await
                .map_err(Self::gcs_generic_error)?;
            let first = send(
                Some(snap.access_token.clone()),
                snap.quota_project_id.clone(),
            )
            .await
            .map_err(transport_err)?;
            if first.status() == reqwest::StatusCode::UNAUTHORIZED {
                cache.invalidate(snap.generation);
                let refreshed = cache
                    .get_or_refresh()
                    .await
                    .map_err(Self::gcs_generic_error)?;
                send(
                    Some(refreshed.access_token.clone()),
                    refreshed.quota_project_id.clone(),
                )
                .await
                .map_err(transport_err)?
            } else {
                first
            }
        } else if let Some(ref provider) = ctx.credentials {
            let credential = provider.get_credential().await?;
            send(Some(credential.bearer.clone()), None)
                .await
                .map_err(transport_err)?
        } else {
            send(None, None).await.map_err(transport_err)?
        };

        let status = resp.status();
        if !status.is_success() {
            let text = resp.text().await.unwrap_or_default();
            return Err(match status {
                reqwest::StatusCode::NOT_FOUND => {
                    StorageError::ObjectStore(object_store::Error::NotFound {
                        path: dst.to_string(),
                        source: Box::new(std::io::Error::new(
                            std::io::ErrorKind::NotFound,
                            format!("GCS compose source not found: {text}"),
                        )),
                    })
                }
                reqwest::StatusCode::PRECONDITION_FAILED => StorageError::Precondition {
                    path: dst.to_string(),
                    message: text,
                },
                other => Self::gcs_generic_error(format!(
                    "GCS compose for '{dst}' returned HTTP {other}: {text}"
                )),
            });
        }
        let parsed: GcsComposeResponse = resp.json().await.map_err(|err| {
            Self::gcs_generic_error(format!("invalid GCS compose response for '{dst}': {err}"))
        })?;
        let size = parsed
            .size
            .as_deref()
            .map(|s| {
                s.parse::<u64>().map_err(|err| {
                    Self::gcs_generic_error(format!("invalid GCS compose size '{s}': {err}"))
                })
            })
            .transpose()?
            .unwrap_or(0);
        Ok(StoredObjectMeta {
            path: parsed.name.unwrap_or_else(|| dst.to_string()),
            size,
            last_modified: parsed
                .updated
                .unwrap_or_else(|| chrono::Utc::now().to_rfc3339()),
            etag: parsed.etag,
            version: parsed.generation,
            content_type: parsed
                .content_type
                .or_else(|| content_type.map(str::to_string)),
            attributes: HashMap::new(),
            sha256: None,
            crc32c: None,
            md5: None,
        })
    }

    fn gcs_generic_error(message: String) -> StorageError {
        StorageError::ObjectStore(object_store::Error::Generic {
            store: "GCS",
            source: message.into(),
        })
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use bytes::Bytes;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    use super::*;
    use crate::store::config::{BackendConfig, GCS_KMS_KEY_HEADER, PutConditionalOptions};

    #[tokio::test]
    async fn gcs_cmek_headers_and_compose_query_parameter() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind loopback");
        let addr = listener.local_addr().expect("local addr");
        type RecordedRequest = (String, String, Option<String>);
        let recorded: Arc<std::sync::Mutex<Vec<RecordedRequest>>> =
            Arc::new(std::sync::Mutex::new(Vec::new()));
        let recorded_srv = Arc::clone(&recorded);

        let server = tokio::spawn(async move {
            loop {
                let Ok((mut stream, _)) = listener.accept().await else {
                    break;
                };
                let rec = Arc::clone(&recorded_srv);
                tokio::spawn(async move {
                    let mut buf = Vec::with_capacity(2048);
                    let mut tmp = [0u8; 1024];
                    let header_end = loop {
                        let n = stream.read(&mut tmp).await.unwrap_or(0);
                        if n == 0 {
                            return;
                        }
                        buf.extend_from_slice(&tmp[..n]);
                        if let Some(pos) = buf.windows(4).position(|w| w == b"\r\n\r\n") {
                            break pos + 4;
                        }
                    };
                    let head_text = String::from_utf8_lossy(&buf[..header_end]).to_string();
                    let mut lines = head_text.split("\r\n");
                    let request_line = lines.next().unwrap_or_default();
                    let mut parts = request_line.split_whitespace();
                    let method = parts.next().unwrap_or_default().to_string();
                    let target = parts.next().unwrap_or_default().to_string();
                    let mut content_length: usize = 0;
                    let mut kms_header: Option<String> = None;
                    for line in lines {
                        if let Some((k, v)) = line.split_once(':') {
                            if k.eq_ignore_ascii_case("content-length") {
                                content_length = v.trim().parse().unwrap_or(0);
                            } else if k.eq_ignore_ascii_case(GCS_KMS_KEY_HEADER) {
                                kms_header = Some(v.trim().to_string());
                            }
                        }
                    }
                    while buf.len() < header_end + content_length {
                        let n = stream.read(&mut tmp).await.unwrap_or(0);
                        if n == 0 {
                            break;
                        }
                        buf.extend_from_slice(&tmp[..n]);
                    }
                    rec.lock().expect("lock recorded").push((
                        method.clone(),
                        target.clone(),
                        kms_header,
                    ));

                    let response = if method == "POST" && target.contains("/compose") {
                        let body = r#"{"name":"out.bin","size":"4","etag":"\"etag-c\"","generation":"2","updated":"2026-01-01T00:00:00Z"}"#;
                        format!(
                            "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                            body.len()
                        )
                    } else if method == "POST" && target.contains("uploads") {
                        let body = r#"<?xml version="1.0" encoding="UTF-8"?><InitiateMultipartUploadResult><UploadId>up-1</UploadId></InitiateMultipartUploadResult>"#;
                        format!(
                            "HTTP/1.1 200 OK\r\nContent-Type: application/xml\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                            body.len()
                        )
                    } else if method == "POST" && target.contains("uploadId=") {
                        let body = r#"<?xml version="1.0" encoding="UTF-8"?><CompleteMultipartUploadResult><ETag>"mp-etag"</ETag></CompleteMultipartUploadResult>"#;
                        format!(
                            "HTTP/1.1 200 OK\r\nContent-Type: application/xml\r\nx-goog-generation: 1\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                            body.len()
                        )
                    } else if method == "PUT" {
                        "HTTP/1.1 200 OK\r\nETag: \"put-etag\"\r\nx-goog-generation: 1\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"
                            .to_string()
                    } else if method == "HEAD" {
                        "HTTP/1.1 200 OK\r\nETag: \"put-etag\"\r\nx-goog-generation: 1\r\nLast-Modified: Thu, 01 Jan 2026 00:00:00 GMT\r\nContent-Length: 4\r\nConnection: close\r\n\r\n"
                            .to_string()
                    } else if method == "GET" {
                        "HTTP/1.1 200 OK\r\nETag: \"put-etag\"\r\nx-goog-generation: 1\r\nLast-Modified: Thu, 01 Jan 2026 00:00:00 GMT\r\nContent-Length: 4\r\nConnection: close\r\n\r\ndata"
                            .to_string()
                    } else {
                        "HTTP/1.1 204 No Content\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"
                            .to_string()
                    };
                    let _ = stream.write_all(response.as_bytes()).await;
                    let _ = stream.shutdown().await;
                });
            }
        });

        let default_key = "projects/p/locations/us/keyRings/kr/cryptoKeys/default-key";
        let override_key = "projects/p/locations/us/keyRings/kr/cryptoKeys/override-key";
        let mut opts = HashMap::new();
        opts.insert("endpoint".to_string(), format!("http://{addr}"));
        opts.insert("allow_http".to_string(), "true".to_string());
        opts.insert("skip_signature".to_string(), "true".to_string());
        opts.insert("allow_ambient_adc".to_string(), "false".to_string());
        opts.insert("kms_key_name".to_string(), default_key.to_string());

        let engine = ObjectStoreEngine::from_url("gs://cmek-bucket", Some(&opts))
            .expect("gcs engine with kms_key_name");

        engine
            .put("objbin", Bytes::from_static(b"data"))
            .await
            .expect("default put");
        engine
            .put_opts(
                "overridebin",
                Bytes::from_static(b"data"),
                PutConditionalOptions {
                    kms_key_name: Some(override_key.to_string()),
                    ..Default::default()
                },
            )
            .await
            .expect("override put");

        let mut mp = engine
            .create_multipart(
                "mpbin",
                PutConditionalOptions {
                    kms_key_name: Some(override_key.to_string()),
                    ..Default::default()
                },
            )
            .await
            .expect("create_multipart");
        mp.write_chunk(Bytes::from_static(b"part-body"))
            .await
            .expect("write_chunk");
        mp.complete_with_meta().await.expect("complete multipart");

        engine.copy("objbin", "copybin", false).await.expect("copy");
        let _ = engine.get("objbin").await.expect("get");
        let _ = engine.head("objbin").await.expect("head");
        engine.delete("objbin").await.expect("delete");

        let sources: Vec<String> = (0..33).map(|i| format!("src-{i}.bin")).collect();
        engine
            .compose(
                sources,
                "composed.bin",
                Some("application/octet-stream".to_string()),
            )
            .await
            .expect("compose multi-level");

        server.abort();

        let requests = recorded.lock().expect("lock recorded").clone();
        let find_kms = |method: &str, needle: &str| -> Option<String> {
            requests
                .iter()
                .find(|(m, t, _)| m == method && t.contains(needle))
                .and_then(|(_, _, k)| k.clone())
        };
        assert_eq!(find_kms("PUT", "objbin"), Some(default_key.to_string()));
        assert_eq!(find_kms("PUT", "copybin"), Some(default_key.to_string()));
        assert_eq!(
            find_kms("PUT", "overridebin"),
            Some(override_key.to_string())
        );
        assert_eq!(
            find_kms("POST", "mpbin?uploads"),
            Some(override_key.to_string())
        );
        assert!(
            requests
                .iter()
                .any(|(m, t, k)| m == "PUT" && t.contains("uploadId=up-1") && k.is_none()),
            "put_part must not carry KMS header"
        );
        assert!(
            requests
                .iter()
                .any(|(m, t, k)| m == "POST" && t.contains("uploadId=up-1") && k.is_none()),
            "multipart complete must not carry KMS header"
        );
        for (method, target, kms) in &requests {
            if matches!(method.as_str(), "GET" | "HEAD" | "DELETE") {
                assert!(
                    kms.is_none(),
                    "{method} {target} unexpectedly carried KMS header {kms:?}"
                );
            }
        }
        let encoded_key = crate::signing::rfc3986_encode(default_key, true);
        let compose_targets: Vec<&str> = requests
            .iter()
            .filter(|(m, t, _)| m == "POST" && t.contains("/compose"))
            .map(|(_, t, _)| t.as_str())
            .collect();
        assert_eq!(compose_targets.len(), 2);
        for target in compose_targets {
            assert!(
                target.contains(&format!("?kmsKeyName={encoded_key}")),
                "compose URL missing kmsKeyName: {target}"
            );
        }

        for bad_key in [
            "projects/p bad key",
            "not-a-kms-resource",
            "projects/p/locations/us/keyRings/r",
        ] {
            let mut bad_opts = opts.clone();
            bad_opts.insert("kms_key_name".to_string(), bad_key.to_string());
            assert!(matches!(
                ObjectStoreEngine::from_url("gs://cmek-bucket", Some(&bad_opts)),
                Err(StorageError::InvalidInput(_))
            ));
        }

        let mut s3_kms_opts = HashMap::new();
        s3_kms_opts.insert("kms_key_name".to_string(), default_key.to_string());
        assert!(matches!(
            ObjectStoreEngine::from_url("s3://cmek-bucket", Some(&s3_kms_opts)),
            Err(StorageError::InvalidInput(_))
        ));

        let mem = ObjectStoreEngine::new(BackendConfig::Memory).expect("memory");
        assert!(matches!(
            mem.put_opts(
                "k",
                Bytes::from_static(b"v"),
                PutConditionalOptions {
                    kms_key_name: Some(default_key.to_string()),
                    ..Default::default()
                },
            )
            .await,
            Err(StorageError::InvalidInput(_))
        ));
    }

    #[tokio::test]
    async fn gcs_compose_strict_tls_profile_rejects_tls12_local_endpoint() {
        let certified = rcgen::generate_simple_self_signed(vec![
            "127.0.0.1".to_string(),
            "localhost".to_string(),
        ])
        .expect("generate self-signed cert");
        let cert_der = certified.cert.der().clone();
        let key_der =
            rustls::pki_types::PrivatePkcs8KeyDer::from(certified.signing_key.serialize_der());

        let provider = Arc::new(rustls::crypto::aws_lc_rs::default_provider());
        let server_cfg = rustls::ServerConfig::builder_with_provider(provider)
            .with_protocol_versions(&[&rustls::version::TLS12])
            .expect("tls1.2 server config")
            .with_no_client_auth()
            .with_single_cert(vec![cert_der], key_der.into())
            .expect("server cert");

        let acceptor = tokio_rustls::TlsAcceptor::from(Arc::new(server_cfg));
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind tls12 listener");
        let addr = listener.local_addr().expect("listener addr");

        let accept_task = tokio::spawn(async move {
            let (stream, _) = listener.accept().await.expect("accept tcp");
            acceptor
                .accept(stream)
                .await
                .expect_err("tls12 server must reject tls13-only client")
        });

        let engine = ObjectStoreEngine::new(BackendConfig::Gcs {
            bucket: "cmek-bucket".to_string(),
            service_account_path: None,
            service_account_key: None,
            application_credentials_path: None,
            access_token: None,
            credential_cache: None,
            quota_project_id: None,
            kms_key_name: None,
            endpoint: Some(format!("https://127.0.0.1:{}", addr.port())),
            allow_http: false,
            skip_signature: true,
            allow_ambient_adc: false,
            tls_profile: TlsProfile::Strict,
            timeouts: HttpTimeoutConfig::default(),
        })
        .expect("build strict gcs engine");

        let err = engine
            .compose(
                vec!["a.bin".to_string(), "b.bin".to_string()],
                "out.bin",
                None,
            )
            .await
            .expect_err("strict compose client must reject TLS 1.2 endpoint");
        assert!(matches!(err, StorageError::ObjectStore(_)));

        let server_err = accept_task.await.expect("server accept task");
        let rustls_err = server_err
            .get_ref()
            .and_then(|inner| inner.downcast_ref::<rustls::Error>());
        assert!(
            matches!(rustls_err, Some(rustls::Error::PeerIncompatible(_))),
            "expected TLS protocol incompatibility error from TLS 1.2 server, got: {server_err}"
        );
    }

    #[tokio::test]
    async fn gcs_compose_context_enforces_request_timeout_against_stalling_server() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind stalling listener");
        let addr = listener.local_addr().expect("listener addr");
        let _accept_task = tokio::spawn(async move {
            let mut held = Vec::new();
            while let Ok((mut stream, _)) = listener.accept().await {
                let mut buf = [0u8; 512];
                let _ = stream.read(&mut buf).await;
                held.push(stream);
            }
        });

        let timeouts = HttpTimeoutConfig {
            request_timeout: Some(Duration::from_millis(100)),
            connect_timeout: Some(Duration::from_secs(1)),
        };
        let engine = ObjectStoreEngine::new(BackendConfig::Gcs {
            bucket: "stalling-bucket".to_string(),
            service_account_path: None,
            service_account_key: None,
            application_credentials_path: None,
            access_token: None,
            credential_cache: None,
            quota_project_id: None,
            kms_key_name: None,
            endpoint: Some(format!("http://{addr}")),
            allow_http: true,
            skip_signature: true,
            allow_ambient_adc: false,
            tls_profile: TlsProfile::Compatible,
            timeouts,
        })
        .expect("build gcs engine with custom timeouts");

        let started = std::time::Instant::now();
        let err = engine
            .compose(
                vec!["a.bin".to_string(), "b.bin".to_string()],
                "out.bin",
                None,
            )
            .await
            .expect_err("compose request must time out quickly against stalling server");
        let elapsed = started.elapsed();
        assert!(
            elapsed < Duration::from_secs(2),
            "expected compose timeout under 2s, elapsed: {elapsed:?}"
        );
        assert!(matches!(err, StorageError::ObjectStore(_)));

        let _strict_ctx = GcsComposeContext::new(
            "stalling-bucket".to_string(),
            "https://storage.googleapis.com".to_string(),
            None,
            None,
            None,
            None,
            true,
            TlsProfile::Strict,
            timeouts,
        )
        .expect("strict GcsComposeContext accepts custom timeouts");
    }

    #[test]
    fn compose_unique_tag_includes_random_nonce_beyond_pid_and_seq() {
        let a = compose_unique_tag();
        let b = compose_unique_tag();
        assert_ne!(a, b);
        let parts_a: Vec<&str> = a.split('-').collect();
        let parts_b: Vec<&str> = b.split('-').collect();
        assert_eq!(parts_a.len(), 3);
        assert_eq!(parts_b.len(), 3);
        assert_eq!(parts_a[1].len(), 32);
        assert_eq!(parts_b[1].len(), 32);
        assert_ne!(
            parts_a[1], parts_b[1],
            "each compose call must carry a distinct 128-bit random nonce"
        );
    }
}
