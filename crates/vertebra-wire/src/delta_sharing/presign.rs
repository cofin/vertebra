//! Multi-cloud URL presigning backend for Delta Sharing `FileAction` responses backed by
//! `vertebra-storage` (`S3`, `GCS`, `Azure`, `AzureUserDelegation`, `OCI::{Static, Dynamic}`, `Hmac`).

use std::fmt;
use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};

use _storage::oci::{OciObjectStore, OciParAccessType, OciParConfig, build_oci_par_url};
use _storage::signing::{
    AzureSasConfig, AzureUserDelegationCache, GcsSignConfig, HmacSigner, S3SignConfig,
    sign_gcs_v4_url, validate_expires_in_secs,
};
use url::Url;

use super::protocol::DeltaSharingError;

/// OCI Object Storage presigning strategy: zero-I/O static PAR formatting or dynamic object-scoped PAR creation.
#[derive(Clone)]
pub enum OciPresignConfig {
    /// Format deterministic URLs against a pre-provisioned bucket PAR token.
    Static(OciParConfig),
    /// Issue a fresh object-scoped, time-bounded PAR via `POST /n/{ns}/b/{bucket}/p/`.
    Dynamic(Arc<OciObjectStore>),
}

impl fmt::Debug for OciPresignConfig {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Static(cfg) => f
                .debug_tuple("OciPresignConfig::Static")
                .field(cfg)
                .finish(),
            Self::Dynamic(_) => f.write_str("OciPresignConfig::Dynamic(..)"),
        }
    }
}

/// Multi-cloud presigning backend used by [`crate::delta_sharing::DeltaSharingServer`].
#[derive(Clone)]
pub enum PresignBackend {
    /// AWS S3 / R2 / S3-compatible SigV4 presigner (supports STS `session_token`).
    S3(S3SignConfig),
    /// Google Cloud Storage V4 RSA presigner.
    Gcs(GcsSignConfig),
    /// Azure Blob Storage Shared Key SAS presigner (`sv=2020-12-06`).
    Azure(AzureSasConfig),
    /// Azure Blob Storage Entra ID User Delegation SAS presigner (`sv=2022-11-02`).
    AzureUserDelegation(Arc<AzureUserDelegationCache>),
    /// Oracle Cloud Infrastructure Object Storage static or dynamic PAR presigner.
    Oci(OciPresignConfig),
    /// Deterministic local HMAC-SHA256 presigner (`HmacSigner`).
    Hmac {
        signer: HmacSigner,
        base_url: String,
    },
}

impl fmt::Debug for PresignBackend {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::S3(cfg) => f.debug_tuple("PresignBackend::S3").field(cfg).finish(),
            Self::Gcs(cfg) => f.debug_tuple("PresignBackend::Gcs").field(cfg).finish(),
            Self::Azure(cfg) => f.debug_tuple("PresignBackend::Azure").field(cfg).finish(),
            Self::AzureUserDelegation(_) => f.write_str("PresignBackend::AzureUserDelegation(..)"),
            Self::Oci(cfg) => f.debug_tuple("PresignBackend::Oci").field(cfg).finish(),
            Self::Hmac { signer, base_url } => {
                let sanitized = Url::parse(base_url).ok().map_or_else(
                    || "<redacted>".to_string(),
                    |u| format!("{}://{}", u.scheme(), u.host_str().unwrap_or("")),
                );
                f.debug_struct("PresignBackend::Hmac")
                    .field("signer", signer)
                    .field("base_url", &sanitized)
                    .finish()
            }
        }
    }
}

fn sanitize_object_path(object_path: &str) -> Result<&str, DeltaSharingError> {
    let trimmed = object_path.trim_start_matches('/');
    if trimmed.is_empty() {
        return Err(DeltaSharingError::bad_request(
            "INVALID_OBJECT_PATH",
            "object path must not be empty",
        ));
    }
    if trimmed.chars().any(|c| c.is_control() || c == '\\') {
        return Err(DeltaSharingError::bad_request(
            "INVALID_OBJECT_PATH",
            "object path contains forbidden control or separator characters",
        ));
    }
    for segment in trimmed.split('/') {
        if segment.is_empty() || segment == "." || segment == ".." {
            return Err(DeltaSharingError::bad_request(
                "INVALID_OBJECT_PATH",
                "object path must not contain empty or relative traversal segments",
            ));
        }
    }
    Ok(trimmed)
}

fn now_unix_secs() -> Result<i64, DeltaSharingError> {
    let secs = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_err(|_| DeltaSharingError::Internal("system clock before UNIX epoch".to_string()))?
        .as_secs();
    i64::try_from(secs)
        .map_err(|_| DeltaSharingError::Internal("system clock overflow".to_string()))
}

impl PresignBackend {
    /// Generate a presigned `GET` URL and its UTC expiration timestamp in milliseconds.
    pub async fn presign_get(
        &self,
        object_path: &str,
        expires_in_secs: u64,
    ) -> Result<(String, i64), DeltaSharingError> {
        let now_unix = now_unix_secs()?;
        self.presign_get_at(object_path, expires_in_secs, now_unix)
            .await
    }

    /// Generate a presigned `GET` URL and its UTC expiration timestamp in milliseconds at `now_unix`.
    pub async fn presign_get_at(
        &self,
        object_path: &str,
        expires_in_secs: u64,
        now_unix: i64,
    ) -> Result<(String, i64), DeltaSharingError> {
        validate_expires_in_secs(expires_in_secs).map_err(|err| {
            DeltaSharingError::bad_request("INVALID_PARAMETER_VALUE", err.to_string())
        })?;
        let clean_path = sanitize_object_path(object_path)?;
        let expiry_secs = now_unix
            .checked_add(i64::try_from(expires_in_secs).map_err(|_| {
                DeltaSharingError::bad_request("INVALID_PARAMETER_VALUE", "presign TTL overflow")
            })?)
            .ok_or_else(|| {
                DeltaSharingError::Internal("presign expiration timestamp overflow".to_string())
            })?;
        let expiration_timestamp_ms = expiry_secs.checked_mul(1_000).ok_or_else(|| {
            DeltaSharingError::Internal("presign expiration millisecond overflow".to_string())
        })?;

        let url = match self {
            Self::S3(cfg) => cfg
                .sign_v4_url("GET", clean_path, expires_in_secs, now_unix)
                .map_err(|_| {
                    DeltaSharingError::Internal("S3 presigned URL generation failed".to_string())
                })?,
            Self::Gcs(cfg) => sign_gcs_v4_url(cfg, "GET", clean_path, expires_in_secs, now_unix)
                .map_err(|_| {
                    DeltaSharingError::Internal("GCS presigned URL generation failed".to_string())
                })?,
            Self::Azure(cfg) => cfg
                .sign_sas_url("GET", clean_path, expires_in_secs, now_unix)
                .map_err(|_| {
                    DeltaSharingError::Internal(
                        "Azure SAS presigned URL generation failed".to_string(),
                    )
                })?,
            Self::AzureUserDelegation(cache) => cache
                .sign_sas_url("GET", clean_path, expires_in_secs, now_unix)
                .await
                .map_err(|_| {
                    DeltaSharingError::Internal(
                        "Azure User Delegation SAS generation failed".to_string(),
                    )
                })?,
            Self::Oci(OciPresignConfig::Static(cfg)) => {
                build_oci_par_url(cfg, clean_path, expires_in_secs).map_err(|_| {
                    DeltaSharingError::Internal("OCI static PAR URL generation failed".to_string())
                })?
            }
            Self::Oci(OciPresignConfig::Dynamic(store)) => {
                store
                    .create_par(
                        clean_path,
                        OciParAccessType::ObjectRead,
                        expires_in_secs,
                        now_unix,
                        None,
                    )
                    .await
                    .map_err(|_| {
                        DeltaSharingError::Internal("OCI dynamic PAR creation failed".to_string())
                    })?
                    .url
            }
            Self::Hmac { signer, base_url } => {
                let mut target = Url::parse(base_url).map_err(|_| {
                    DeltaSharingError::Internal("invalid HMAC presign base_url".to_string())
                })?;
                {
                    let mut segs = target.path_segments_mut().map_err(|()| {
                        DeltaSharingError::Internal(
                            "HMAC presign base_url cannot be a base".to_string(),
                        )
                    })?;
                    segs.pop_if_empty();
                    for seg in clean_path.split('/') {
                        segs.push(seg);
                    }
                }
                signer
                    .sign_url(target.as_str(), "GET", expires_in_secs, now_unix)
                    .map_err(|_| {
                        DeltaSharingError::Internal(
                            "HMAC presigned URL generation failed".to_string(),
                        )
                    })?
            }
        };

        Ok((url, expiration_timestamp_ms))
    }
}

#[cfg(test)]
mod tests {
    use _storage::oci::OciCavageCredentials;
    use _storage::signing::AzureEntraUdkConfig;
    use _storage::store::HttpTimeoutConfig;
    use base64::Engine as _;
    use base64::engine::general_purpose::STANDARD as BASE64_STANDARD;
    use rcgen::{KeyPair, PKCS_RSA_SHA256};
    use vertebra_core::TlsProfile;

    use super::*;

    const TEST_NOW: i64 = 1_750_000_000;

    #[tokio::test]
    async fn presign_s3_sts_gcs_azure_oci_static_and_hmac() {
        let s3 = PresignBackend::S3(S3SignConfig {
            bucket: "lakehouse".to_string(),
            region: "us-east-1".to_string(),
            access_key_id: "AKIAIOSFODNN7EXAMPLE".to_string(),
            secret_access_key: "wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY".to_string(),
            session_token: Some("sts-session-token-xyz".to_string()),
            endpoint: None,
            virtual_hosted_style: true,
        });
        let (s3_url, s3_exp) = s3
            .presign_get_at("tables/events/part-000.parquet", 900, TEST_NOW)
            .await
            .unwrap();
        assert_eq!(s3_exp, (TEST_NOW + 900) * 1000);
        assert!(s3_url.contains("X-Amz-Signature="));
        assert!(s3_url.contains("X-Amz-Security-Token=sts-session-token-xyz"));

        let rsa_pair = KeyPair::generate_for(&PKCS_RSA_SHA256).unwrap();
        let gcs = PresignBackend::Gcs(GcsSignConfig {
            bucket: "gcs-lake".to_string(),
            service_account_email: "reader@proj.iam.gserviceaccount.com".to_string(),
            private_key_pem: Some(rsa_pair.serialize_pem()),
            access_token: None,
            endpoint: None,
            kms_key_name: None,
        });
        let (gcs_url, gcs_exp) = gcs
            .presign_get_at("tables/events/part-000.parquet", 600, TEST_NOW)
            .await
            .unwrap();
        assert_eq!(gcs_exp, (TEST_NOW + 600) * 1000);
        assert!(gcs_url.contains("X-Goog-Signature="));

        let azure = PresignBackend::Azure(AzureSasConfig {
            account: "myacct".to_string(),
            container: "delta".to_string(),
            access_key_b64: BASE64_STANDARD.encode(b"0123456789abcdef0123456789abcdef"),
            endpoint: None,
        });
        let (az_url, az_exp) = azure
            .presign_get_at("tables/events/part-000.parquet", 300, TEST_NOW)
            .await
            .unwrap();
        assert_eq!(az_exp, (TEST_NOW + 300) * 1000);
        assert!(az_url.contains("sv=2020-12-06"));
        assert!(az_url.contains("sig="));

        let oci_static = PresignBackend::Oci(OciPresignConfig::Static(OciParConfig {
            region: "us-ashburn-1".to_string(),
            namespace: "ns1".to_string(),
            bucket: "bkt1".to_string(),
            par_token: "static-par-token".to_string(),
            endpoint: None,
        }));
        let (oci_url, oci_exp) = oci_static
            .presign_get_at("tables/events/part-000.parquet", 300, TEST_NOW)
            .await
            .unwrap();
        assert_eq!(oci_exp, (TEST_NOW + 300) * 1000);
        assert!(oci_url.contains("/p/static-par-token/n/ns1/b/bkt1/o/"));

        let signer = HmacSigner::new(b"test-hmac-secret-key-0123456789");
        let hmac = PresignBackend::Hmac {
            signer: signer.clone(),
            base_url: "https://files.example.com/data".to_string(),
        };
        let (hmac_url, hmac_exp) = hmac
            .presign_get_at("tables/events/part-000.parquet", 300, TEST_NOW)
            .await
            .unwrap();
        assert_eq!(hmac_exp, (TEST_NOW + 300) * 1000);
        assert!(signer.verify_url(&hmac_url, "GET", TEST_NOW + 100).unwrap());

        for bad_path in [
            "../etc/passwd",
            "tables/a\0b.parquet",
            "tables/a\tb.parquet",
            "tables/a\x1bb.parquet",
            "tables/a\x7fb.parquet",
            "tables\\a.parquet",
            "a//b.parquet",
            "tables/trailing/",
        ] {
            assert!(
                hmac.presign_get_at(bad_path, 300, TEST_NOW).await.is_err(),
                "expected invalid object path `{bad_path:?}` to be rejected"
            );
        }
        assert!(
            hmac.presign_get_at("tables/a.parquet", 0, TEST_NOW)
                .await
                .is_err()
        );

        let dbg_s3 = format!("{s3:?}");
        assert!(!dbg_s3.contains("wJalrXUtnFEMI"));
        assert!(!dbg_s3.contains("sts-session-token-xyz"));
        let dbg_hmac = format!("{hmac:?}");
        assert!(!dbg_hmac.contains("test-hmac-secret"));
    }

    #[tokio::test]
    async fn loopback_presign_azure_user_delegation_and_oci_dynamic_par() {
        use http_body_util::Full;
        use hyper::body::Incoming;
        use hyper::service::service_fn;
        use hyper::{Request, Response, StatusCode};
        use hyper_util::rt::TokioIo;
        use tokio::net::TcpListener;

        let udk_key_b64 = BASE64_STANDARD.encode(b"delegated-signing-key-32-bytes!!");
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let mock_addr = listener.local_addr().unwrap();
        let mock_base = format!("http://{mock_addr}");

        let udk_val = udk_key_b64.clone();
        let mock_task = tokio::spawn(async move {
            for _ in 0..3 {
                let Ok((stream, _)) = listener.accept().await else {
                    break;
                };
                let udk_inner = udk_val.clone();
                tokio::spawn(async move {
                    let io = TokioIo::new(stream);
                    let svc = service_fn(move |req: Request<Incoming>| {
                        let udk_resp = udk_inner.clone();
                        async move {
                            let method = req.method().clone();
                            let auth_hdr = req
                                .headers()
                                .get("authorization")
                                .and_then(|v| v.to_str().ok())
                                .map(str::to_string);
                            let path = req.uri().path().to_string();
                            let query = req.uri().query().unwrap_or("").to_string();
                            let resp = if path.contains("/oauth2/v2.0/token") {
                                assert_eq!(method, hyper::Method::POST);
                                Response::builder()
                                    .status(StatusCode::OK)
                                    .header("content-type", "application/json")
                                    .body(Full::new(bytes::Bytes::from(
                                        r#"{"access_token":"entra-access-tok","expires_in":3600}"#,
                                    )))
                                    .unwrap()
                            } else if query.contains("comp=userdelegationkey") {
                                assert_eq!(method, hyper::Method::POST);
                                assert_eq!(auth_hdr.as_deref(), Some("Bearer entra-access-tok"));
                                let xml = format!(
                                    "<?xml version=\"1.0\" encoding=\"utf-8\"?>\
                                     <UserDelegationKey>\
                                       <SignedOid>11111111-2222-3333-4444-555555555555</SignedOid>\
                                       <SignedTid>aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee</SignedTid>\
                                       <SignedStart>2025-06-15T10:00:00Z</SignedStart>\
                                       <SignedExpiry>2025-06-16T10:00:00Z</SignedExpiry>\
                                       <SignedService>b</SignedService>\
                                       <SignedVersion>2022-11-02</SignedVersion>\
                                       <Value>{udk_resp}</Value>\
                                     </UserDelegationKey>"
                                );
                                Response::builder()
                                    .status(StatusCode::OK)
                                    .header("content-type", "application/xml")
                                    .body(Full::new(bytes::Bytes::from(xml)))
                                    .unwrap()
                            } else if path.contains("/n/ns1/b/bkt1/p/") {
                                assert_eq!(method, hyper::Method::POST);
                                assert!(
                                    auth_hdr
                                        .as_deref()
                                        .is_some_and(|v| v.starts_with("Signature version=\"1\"")),
                                    "expected Cavage Signature header, got {auth_hdr:?}"
                                );
                                let json = serde_json::json!({
                                    "id": "par-id-1",
                                    "name": "vtb-par-test",
                                    "accessUri": "/p/dyn-tok-999/n/ns1/b/bkt1/o/tables/part-0.parquet",
                                    "objectName": "tables/part-0.parquet",
                                    "accessType": "ObjectRead",
                                    "timeExpires": "2025-06-15T16:30:00Z"
                                })
                                .to_string();
                                Response::builder()
                                    .status(StatusCode::OK)
                                    .header("content-type", "application/json")
                                    .body(Full::new(bytes::Bytes::from(json)))
                                    .unwrap()
                            } else {
                                Response::builder()
                                    .status(StatusCode::NOT_FOUND)
                                    .body(Full::new(bytes::Bytes::new()))
                                    .unwrap()
                            };
                            Ok::<_, std::convert::Infallible>(resp)
                        }
                    });
                    let _ = hyper::server::conn::http1::Builder::new()
                        .serve_connection(io, svc)
                        .await;
                });
            }
        });

        let udk_cache = Arc::new(
            AzureUserDelegationCache::new(AzureEntraUdkConfig {
                account: "myacct".to_string(),
                container: "delta".to_string(),
                tenant_id: Some("aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee".to_string()),
                client_id: Some("client-id".to_string()),
                client_secret: Some("client-secret".to_string()),
                access_token: None,
                endpoint: Some(mock_base.clone()),
                token_endpoint: Some(format!(
                    "{mock_base}/aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee/oauth2/v2.0/token"
                )),
                allow_http: true,
                tls_profile: TlsProfile::Compatible,
                timeouts: HttpTimeoutConfig::default(),
            })
            .unwrap(),
        );
        let az_udk = PresignBackend::AzureUserDelegation(udk_cache);
        let (udk_url, udk_exp) = az_udk
            .presign_get_at("tables/part-0.parquet", 600, TEST_NOW)
            .await
            .unwrap();
        assert_eq!(udk_exp, (TEST_NOW + 600) * 1000);
        assert!(udk_url.contains("sv=2022-11-02"));
        assert!(udk_url.contains("skoid=11111111-2222-3333-4444-555555555555"));
        assert!(udk_url.contains("sktid=aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee"));
        assert!(udk_url.contains("sks=b"));
        assert!(udk_url.contains("skv=2022-11-02"));

        let rsa_pair = KeyPair::generate_for(&PKCS_RSA_SHA256).unwrap();
        let oci_store = Arc::new(
            OciObjectStore::new_with_allow_http(
                "ns1".to_string(),
                "bkt1".to_string(),
                "us-ashburn-1".to_string(),
                Some(mock_base),
                Some(OciCavageCredentials {
                    tenancy_ocid: "ocid1.tenancy.oc1..test".to_string(),
                    user_ocid: "ocid1.user.oc1..test".to_string(),
                    fingerprint: "aa:bb:cc:dd".to_string(),
                    private_key_pem: rsa_pair.serialize_pem(),
                }),
                true,
                TlsProfile::Compatible,
                HttpTimeoutConfig::default(),
            )
            .unwrap(),
        );
        let oci_dyn = PresignBackend::Oci(OciPresignConfig::Dynamic(oci_store));
        let (par_url, par_exp) = oci_dyn
            .presign_get_at("tables/part-0.parquet", 600, TEST_NOW)
            .await
            .unwrap();
        assert_eq!(par_exp, (TEST_NOW + 600) * 1000);
        assert!(par_url.contains("/p/dyn-tok-999/n/ns1/b/bkt1/o/tables/part-0.parquet"));

        mock_task.abort();
    }
}
