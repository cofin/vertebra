#![cfg(feature = "delta-sharing")]

use std::collections::BTreeMap;
use std::net::{IpAddr, Ipv4Addr, SocketAddr};
use std::sync::{Arc, Mutex};

use _storage::signing::HmacSigner;
use async_trait::async_trait;
use bytes::Bytes;
use http::header::{AUTHORIZATION, CONTENT_TYPE, WWW_AUTHENTICATE};
use http::{HeaderMap, HeaderValue, Method, StatusCode, Uri};
use http_body_util::BodyExt;
use rcgen::generate_simple_self_signed;
use tokio::sync::watch;
use vertebra_http::config::TlsConfig;
use vertebra_http::tls::TlsAcceptor;

use _wire::delta_sharing::{
    BearerTokenEntry, DeltaSharingAuth, DeltaSharingConfig, DeltaSharingError,
    DeltaSharingPrincipal, DeltaSharingServer, FormatDescriptor, MetadataAction, PageRequest,
    PageResponse, PresignBackend, ProtocolAction, Schema, Share, ShareProfile, ShareTableProvider,
    Table, TableFileDescriptor, TableMetadataResponse, TableQueryRequest, TableQueryResponse,
};

struct InMemoryProvider {
    last_query: Arc<Mutex<Option<TableQueryRequest>>>,
    last_starting_ts: Arc<Mutex<Option<String>>>,
}

impl InMemoryProvider {
    fn new() -> Self {
        Self {
            last_query: Arc::new(Mutex::new(None)),
            last_starting_ts: Arc::new(Mutex::new(None)),
        }
    }

    fn paginate<T: Clone>(items: &[T], page: &PageRequest) -> PageResponse<T> {
        let start = page
            .page_token
            .as_deref()
            .and_then(|t| t.parse::<usize>().ok())
            .unwrap_or(0);
        let limit = page
            .max_results
            .map_or(items.len(), |n| usize::try_from(n).unwrap_or(items.len()));
        let end = (start + limit).min(items.len());
        let slice = if start < items.len() {
            items[start..end].to_vec()
        } else {
            Vec::new()
        };
        let next_page_token = (end < items.len()).then(|| end.to_string());
        PageResponse {
            items: slice,
            next_page_token,
        }
    }
}

#[async_trait]
impl ShareTableProvider for InMemoryProvider {
    async fn list_shares(
        &self,
        principal: &DeltaSharingPrincipal,
        page: PageRequest,
    ) -> Result<PageResponse<Share>, DeltaSharingError> {
        if principal.subject.as_deref() == Some("denied-user") {
            return Err(DeltaSharingError::Forbidden("access denied".to_string()));
        }
        let shares = vec![
            Share {
                name: "analytics".to_string(),
                id: Some("share-1".to_string()),
            },
            Share {
                name: "finance".to_string(),
                id: Some("share-2".to_string()),
            },
        ];
        Ok(Self::paginate(&shares, &page))
    }

    async fn get_share(
        &self,
        _principal: &DeltaSharingPrincipal,
        share: &str,
    ) -> Result<Share, DeltaSharingError> {
        if share == "analytics" {
            Ok(Share {
                name: "analytics".to_string(),
                id: Some("share-1".to_string()),
            })
        } else {
            Err(DeltaSharingError::NotFound(format!(
                "share `{share}` not found"
            )))
        }
    }

    async fn list_schemas(
        &self,
        _principal: &DeltaSharingPrincipal,
        share: &str,
        page: PageRequest,
    ) -> Result<PageResponse<Schema>, DeltaSharingError> {
        if share != "analytics" {
            return Err(DeltaSharingError::NotFound(format!(
                "share `{share}` not found"
            )));
        }
        let schemas = vec![
            Schema {
                name: "default".to_string(),
                share: share.to_string(),
            },
            Schema {
                name: "metrics".to_string(),
                share: share.to_string(),
            },
        ];
        Ok(Self::paginate(&schemas, &page))
    }

    async fn list_tables(
        &self,
        _principal: &DeltaSharingPrincipal,
        share: &str,
        schema: &str,
        page: PageRequest,
    ) -> Result<PageResponse<Table>, DeltaSharingError> {
        if share != "analytics" || schema != "default" {
            return Err(DeltaSharingError::NotFound("schema not found".to_string()));
        }
        let tables = vec![
            Table {
                name: "events".to_string(),
                share: share.to_string(),
                schema: schema.to_string(),
                share_id: Some("share-1".to_string()),
                id: Some("tbl-1".to_string()),
            },
            Table {
                name: "users".to_string(),
                share: share.to_string(),
                schema: schema.to_string(),
                share_id: Some("share-1".to_string()),
                id: Some("tbl-2".to_string()),
            },
        ];
        Ok(Self::paginate(&tables, &page))
    }

    async fn list_all_tables(
        &self,
        _principal: &DeltaSharingPrincipal,
        share: &str,
        page: PageRequest,
    ) -> Result<PageResponse<Table>, DeltaSharingError> {
        if share != "analytics" {
            return Err(DeltaSharingError::NotFound("share not found".to_string()));
        }
        let tables = vec![
            Table {
                name: "events".to_string(),
                share: share.to_string(),
                schema: "default".to_string(),
                share_id: Some("share-1".to_string()),
                id: Some("tbl-1".to_string()),
            },
            Table {
                name: "daily_kpis".to_string(),
                share: share.to_string(),
                schema: "metrics".to_string(),
                share_id: Some("share-1".to_string()),
                id: Some("tbl-3".to_string()),
            },
        ];
        Ok(Self::paginate(&tables, &page))
    }

    async fn table_version(
        &self,
        _principal: &DeltaSharingPrincipal,
        share: &str,
        schema: &str,
        table: &str,
        starting_timestamp: Option<&str>,
    ) -> Result<u64, DeltaSharingError> {
        if share != "analytics" || schema != "default" || table != "events" {
            return Err(DeltaSharingError::NotFound("table not found".to_string()));
        }
        *self.last_starting_ts.lock().unwrap() = starting_timestamp.map(str::to_string);
        Ok(7)
    }

    async fn table_metadata(
        &self,
        _principal: &DeltaSharingPrincipal,
        share: &str,
        schema: &str,
        table: &str,
    ) -> Result<TableMetadataResponse, DeltaSharingError> {
        if share != "analytics" || schema != "default" || table != "events" {
            return Err(DeltaSharingError::NotFound("table not found".to_string()));
        }
        Ok(TableMetadataResponse {
            version: 7,
            protocol: ProtocolAction {
                min_reader_version: 1,
            },
            metadata: MetadataAction {
                id: "tbl-1".to_string(),
                name: Some("events".to_string()),
                description: Some("Event stream".to_string()),
                format: FormatDescriptor::default(),
                schema_string: r#"{"type":"struct","fields":[{"name":"id","type":"long","nullable":false,"metadata":{}}]}"#.to_string(),
                partition_columns: vec!["dt".to_string()],
                configuration: BTreeMap::new(),
                version: Some(7),
                size: Some(2048),
                num_files: Some(2),
            },
        })
    }

    async fn query_table(
        &self,
        principal: &DeltaSharingPrincipal,
        share: &str,
        schema: &str,
        table: &str,
        request: TableQueryRequest,
    ) -> Result<TableQueryResponse, DeltaSharingError> {
        let meta = self.table_metadata(principal, share, schema, table).await?;
        let version = request.version.unwrap_or(meta.version);
        *self.last_query.lock().unwrap() = Some(request);
        let mut p1 = BTreeMap::new();
        p1.insert("dt".to_string(), "2027-01-01".to_string());
        let mut p2 = BTreeMap::new();
        p2.insert("dt".to_string(), "2027-01-02".to_string());
        Ok(TableQueryResponse {
            version,
            protocol: meta.protocol,
            metadata: meta.metadata,
            files: vec![
                TableFileDescriptor {
                    object_path: "tables/events/part-000.parquet".to_string(),
                    id: "f1".to_string(),
                    partition_values: p1,
                    size: 1024,
                    stats: Some(r#"{"numRecords":100}"#.to_string()),
                    version: Some(version),
                    timestamp: Some(1_750_000_000_000),
                },
                TableFileDescriptor {
                    object_path: "tables/events/part-001.parquet".to_string(),
                    id: "f2".to_string(),
                    partition_values: p2,
                    size: 1024,
                    stats: Some(r#"{"numRecords":50}"#.to_string()),
                    version: Some(version),
                    timestamp: Some(1_750_000_000_000),
                },
            ],
        })
    }
}

fn auth_headers(token: &str) -> HeaderMap {
    let mut h = HeaderMap::new();
    h.insert(
        AUTHORIZATION,
        HeaderValue::from_str(&format!("Bearer {token}")).unwrap(),
    );
    h
}

async fn collect_body(resp: vertebra_http::body::HttpResponse) -> Bytes {
    resp.into_body().collect().await.unwrap().to_bytes()
}

#[tokio::test]
async fn in_process_all_endpoints_pagination_ndjson_and_errors() {
    let provider = Arc::new(InMemoryProvider::new());
    let signer = HmacSigner::new(b"delta-sharing-test-secret-012345");
    let presign = Arc::new(PresignBackend::Hmac {
        signer,
        base_url: "https://files.example.com/warehouse".to_string(),
    });
    let auth = DeltaSharingAuth::StaticTokens(vec![
        BearerTokenEntry {
            token: "good-token".to_string(),
            token_id: Some("t1".to_string()),
            subject: Some("analyst".to_string()),
            expiration_time: None,
        },
        BearerTokenEntry {
            token: "denied-token".to_string(),
            token_id: Some("t2".to_string()),
            subject: Some("denied-user".to_string()),
            expiration_time: None,
        },
    ]);
    let cfg = DeltaSharingConfig {
        path_prefix: "/delta".to_string(),
        max_request_body_bytes: 512,
        ..DeltaSharingConfig::default()
    };
    let svc = DeltaSharingServer::build_service(cfg, auth, provider.clone(), presign).unwrap();

    let unauth = svc
        .handle(
            Method::GET,
            Uri::from_static("/delta/shares"),
            HeaderMap::new(),
            Bytes::new(),
        )
        .await;
    assert_eq!(unauth.status(), StatusCode::UNAUTHORIZED);
    assert_eq!(unauth.headers().get(WWW_AUTHENTICATE).unwrap(), "Bearer");

    let forbidden = svc
        .handle(
            Method::GET,
            Uri::from_static("/delta/shares"),
            auth_headers("denied-token"),
            Bytes::new(),
        )
        .await;
    assert_eq!(forbidden.status(), StatusCode::FORBIDDEN);

    let shares_p1 = svc
        .handle(
            Method::GET,
            Uri::from_static("/delta/shares?maxResults=1"),
            auth_headers("good-token"),
            Bytes::new(),
        )
        .await;
    assert_eq!(shares_p1.status(), StatusCode::OK);
    let p1_json: serde_json::Value =
        serde_json::from_slice(&collect_body(shares_p1).await).unwrap();
    assert_eq!(p1_json["items"].as_array().unwrap().len(), 1);
    assert_eq!(p1_json["items"][0]["name"], "analytics");
    assert_eq!(p1_json["nextPageToken"], "1");

    let shares_p2 = svc
        .handle(
            Method::GET,
            Uri::from_static("/delta/shares?maxResults=1&pageToken=1"),
            auth_headers("good-token"),
            Bytes::new(),
        )
        .await;
    let p2_json: serde_json::Value =
        serde_json::from_slice(&collect_body(shares_p2).await).unwrap();
    assert_eq!(p2_json["items"][0]["name"], "finance");
    assert!(p2_json.get("nextPageToken").is_none());

    let single_share = svc
        .handle(
            Method::GET,
            Uri::from_static("/delta/shares/analytics"),
            auth_headers("good-token"),
            Bytes::new(),
        )
        .await;
    assert_eq!(single_share.status(), StatusCode::OK);
    let share_json: serde_json::Value =
        serde_json::from_slice(&collect_body(single_share).await).unwrap();
    assert_eq!(share_json["share"]["name"], "analytics");

    let missing_share = svc
        .handle(
            Method::GET,
            Uri::from_static("/delta/shares/missing"),
            auth_headers("good-token"),
            Bytes::new(),
        )
        .await;
    assert_eq!(missing_share.status(), StatusCode::NOT_FOUND);

    let schemas = svc
        .handle(
            Method::GET,
            Uri::from_static("/delta/shares/analytics/schemas"),
            auth_headers("good-token"),
            Bytes::new(),
        )
        .await;
    assert_eq!(schemas.status(), StatusCode::OK);
    let schemas_json: serde_json::Value =
        serde_json::from_slice(&collect_body(schemas).await).unwrap();
    assert_eq!(schemas_json["items"].as_array().unwrap().len(), 2);

    let tables = svc
        .handle(
            Method::GET,
            Uri::from_static("/delta/shares/analytics/schemas/default/tables"),
            auth_headers("good-token"),
            Bytes::new(),
        )
        .await;
    assert_eq!(tables.status(), StatusCode::OK);

    let all_tables = svc
        .handle(
            Method::GET,
            Uri::from_static("/delta/shares/analytics/all-tables"),
            auth_headers("good-token"),
            Bytes::new(),
        )
        .await;
    assert_eq!(all_tables.status(), StatusCode::OK);
    let all_json: serde_json::Value =
        serde_json::from_slice(&collect_body(all_tables).await).unwrap();
    assert_eq!(all_json["items"].as_array().unwrap().len(), 2);

    let ver = svc
        .handle(
            Method::GET,
            Uri::from_static(
                "/delta/shares/analytics/schemas/default/tables/events/version?startingTimestamp=2027-01-01T00:00:00Z",
            ),
            auth_headers("good-token"),
            Bytes::new(),
        )
        .await;
    assert_eq!(ver.status(), StatusCode::OK);
    assert_eq!(ver.headers().get("delta-table-version").unwrap(), "7");
    assert_eq!(
        provider.last_starting_ts.lock().unwrap().as_deref(),
        Some("2027-01-01T00:00:00Z")
    );

    let meta = svc
        .handle(
            Method::GET,
            Uri::from_static("/delta/shares/analytics/schemas/default/tables/events/metadata"),
            auth_headers("good-token"),
            Bytes::new(),
        )
        .await;
    assert_eq!(meta.status(), StatusCode::OK);
    assert_eq!(meta.headers().get("delta-table-version").unwrap(), "7");
    assert_eq!(
        meta.headers().get(CONTENT_TYPE).unwrap(),
        "application/x-ndjson; charset=utf-8"
    );
    let meta_body = String::from_utf8(collect_body(meta).await.to_vec()).unwrap();
    let meta_lines: Vec<&str> = meta_body.lines().collect();
    assert_eq!(meta_lines.len(), 2);
    assert!(
        serde_json::from_str::<serde_json::Value>(meta_lines[0]).unwrap()["protocol"].is_object()
    );
    assert!(
        serde_json::from_str::<serde_json::Value>(meta_lines[1]).unwrap()["metaData"].is_object()
    );

    let query_body = serde_json::json!({
        "predicateHints": ["dt = '2027-01-01'"],
        "jsonPredicateHints": "{\"op\":\"equal\"}",
        "limitHint": 100,
        "version": 5
    })
    .to_string();
    let query_resp = svc
        .handle(
            Method::POST,
            Uri::from_static("/delta/shares/analytics/schemas/default/tables/events/query"),
            auth_headers("good-token"),
            Bytes::from(query_body),
        )
        .await;
    assert_eq!(query_resp.status(), StatusCode::OK);
    assert_eq!(
        query_resp.headers().get("delta-table-version").unwrap(),
        "5"
    );
    let ndjson = String::from_utf8(collect_body(query_resp).await.to_vec()).unwrap();
    let lines: Vec<serde_json::Value> = ndjson
        .lines()
        .map(|l| serde_json::from_str(l).unwrap())
        .collect();
    assert_eq!(lines.len(), 4);
    assert_eq!(lines[0]["protocol"]["minReaderVersion"], 1);
    assert_eq!(lines[1]["metaData"]["id"], "tbl-1");
    assert!(
        lines[2]["file"]["url"]
            .as_str()
            .unwrap()
            .contains("X-Vtb-Signature=")
    );
    assert!(lines[2]["file"]["expirationTimestamp"].as_i64().unwrap() > 0);
    let recorded = provider.last_query.lock().unwrap().clone().unwrap();
    assert_eq!(recorded.predicate_hints, vec!["dt = '2027-01-01'"]);
    assert_eq!(
        recorded.json_predicate_hints.as_deref(),
        Some("{\"op\":\"equal\"}")
    );
    assert_eq!(recorded.limit_hint, Some(100));
    assert_eq!(recorded.version, Some(5));

    let zero_limit = svc
        .handle(
            Method::POST,
            Uri::from_static("/delta/shares/analytics/schemas/default/tables/events/query"),
            auth_headers("good-token"),
            Bytes::from_static(br#"{"limitHint":0}"#),
        )
        .await;
    assert_eq!(zero_limit.status(), StatusCode::OK);
    let zero_ndjson = String::from_utf8(collect_body(zero_limit).await.to_vec()).unwrap();
    assert_eq!(zero_ndjson.lines().count(), 2);

    let conflict = svc
        .handle(
            Method::POST,
            Uri::from_static("/delta/shares/analytics/schemas/default/tables/events/query"),
            auth_headers("good-token"),
            Bytes::from_static(br#"{"version":1,"timestamp":"2027-01-01T00:00:00Z"}"#),
        )
        .await;
    assert_eq!(conflict.status(), StatusCode::BAD_REQUEST);

    let too_large = svc
        .handle(
            Method::POST,
            Uri::from_static("/delta/shares/analytics/schemas/default/tables/events/query"),
            auth_headers("good-token"),
            Bytes::from(vec![b' '; 1024]),
        )
        .await;
    assert_eq!(too_large.status(), StatusCode::PAYLOAD_TOO_LARGE);

    for bad_uri in [
        "/delta/shares/bad%2Fshare",
        "/delta/shares/bad%00share",
        "/delta/shares/bad%09share",
        "/delta/shares/bad%1bshare",
        "/delta/shares/bad%7fshare",
        "/delta/shares/%2e%2e",
        "/delta/shares/bad%5cshare",
    ] {
        let bad_segment = svc
            .handle(
                Method::GET,
                bad_uri.parse::<Uri>().unwrap(),
                auth_headers("good-token"),
                Bytes::new(),
            )
            .await;
        assert_eq!(
            bad_segment.status(),
            StatusCode::BAD_REQUEST,
            "expected 400 for path `{bad_uri}`"
        );
    }
}

struct MidStreamFailProvider;

#[async_trait]
impl ShareTableProvider for MidStreamFailProvider {
    async fn list_shares(
        &self,
        _principal: &DeltaSharingPrincipal,
        _page: PageRequest,
    ) -> Result<PageResponse<Share>, DeltaSharingError> {
        Ok(PageResponse {
            items: vec![],
            next_page_token: None,
        })
    }

    async fn get_share(
        &self,
        _principal: &DeltaSharingPrincipal,
        share: &str,
    ) -> Result<Share, DeltaSharingError> {
        Ok(Share {
            name: share.to_string(),
            id: None,
        })
    }

    async fn list_schemas(
        &self,
        _principal: &DeltaSharingPrincipal,
        _share: &str,
        _page: PageRequest,
    ) -> Result<PageResponse<Schema>, DeltaSharingError> {
        Ok(PageResponse {
            items: vec![],
            next_page_token: None,
        })
    }

    async fn list_tables(
        &self,
        _principal: &DeltaSharingPrincipal,
        _share: &str,
        _schema: &str,
        _page: PageRequest,
    ) -> Result<PageResponse<Table>, DeltaSharingError> {
        Ok(PageResponse {
            items: vec![],
            next_page_token: None,
        })
    }

    async fn list_all_tables(
        &self,
        _principal: &DeltaSharingPrincipal,
        _share: &str,
        _page: PageRequest,
    ) -> Result<PageResponse<Table>, DeltaSharingError> {
        Ok(PageResponse {
            items: vec![],
            next_page_token: None,
        })
    }

    async fn table_version(
        &self,
        _principal: &DeltaSharingPrincipal,
        _share: &str,
        _schema: &str,
        _table: &str,
        _starting_timestamp: Option<&str>,
    ) -> Result<u64, DeltaSharingError> {
        Ok(1)
    }

    async fn table_metadata(
        &self,
        _principal: &DeltaSharingPrincipal,
        _share: &str,
        _schema: &str,
        table: &str,
    ) -> Result<TableMetadataResponse, DeltaSharingError> {
        Ok(TableMetadataResponse {
            version: 1,
            protocol: ProtocolAction {
                min_reader_version: 1,
            },
            metadata: MetadataAction {
                id: "tbl-fail".to_string(),
                name: Some(table.to_string()),
                description: None,
                format: FormatDescriptor::default(),
                schema_string: r#"{"type":"struct","fields":[]}"#.to_string(),
                partition_columns: vec![],
                configuration: BTreeMap::new(),
                version: Some(1),
                size: Some(2048),
                num_files: Some(2),
            },
        })
    }

    async fn query_table(
        &self,
        principal: &DeltaSharingPrincipal,
        share: &str,
        schema: &str,
        table: &str,
        _request: TableQueryRequest,
    ) -> Result<TableQueryResponse, DeltaSharingError> {
        let meta = self.table_metadata(principal, share, schema, table).await?;
        Ok(TableQueryResponse {
            version: meta.version,
            protocol: meta.protocol,
            metadata: meta.metadata,
            files: vec![
                TableFileDescriptor {
                    object_path: "tables/events/part-000.parquet".to_string(),
                    id: "f1".to_string(),
                    partition_values: BTreeMap::new(),
                    size: 1024,
                    stats: None,
                    version: Some(1),
                    timestamp: None,
                },
                TableFileDescriptor {
                    object_path: "tables/events//bad-empty-seg.parquet".to_string(),
                    id: "f2".to_string(),
                    partition_values: BTreeMap::new(),
                    size: 1024,
                    stats: None,
                    version: Some(1),
                    timestamp: None,
                },
            ],
        })
    }
}

#[tokio::test]
async fn in_process_mid_stream_presign_error_surfaces_body_error_instead_of_clean_eof() {
    let signer = HmacSigner::new(b"delta-sharing-test-secret-012345");
    let presign = Arc::new(PresignBackend::Hmac {
        signer,
        base_url: "https://files.example.com/warehouse".to_string(),
    });
    let auth = DeltaSharingAuth::StaticTokens(vec![BearerTokenEntry {
        token: "good-token".to_string(),
        token_id: Some("t1".to_string()),
        subject: Some("analyst".to_string()),
        expiration_time: None,
    }]);
    let svc = DeltaSharingServer::build_service(
        DeltaSharingConfig::default(),
        auth,
        Arc::new(MidStreamFailProvider),
        presign,
    )
    .unwrap();

    let resp = svc
        .handle(
            Method::POST,
            Uri::from_static("/shares/analytics/schemas/default/tables/events/query"),
            auth_headers("good-token"),
            Bytes::new(),
        )
        .await;
    assert_eq!(resp.status(), StatusCode::OK);

    let mut body = resp.into_body();
    let mut received_frames = 0usize;
    let mut saw_stream_error = false;
    while let Some(frame_res) = body.frame().await {
        match frame_res {
            Ok(_) => received_frames += 1,
            Err(_) => {
                saw_stream_error = true;
                break;
            }
        }
    }
    assert_eq!(
        received_frames, 2,
        "expected header frame + first valid file frame before presign failure"
    );
    assert!(
        saw_stream_error,
        "mid-stream presign failure must emit a body error instead of clean truncated EOF"
    );
}

#[tokio::test]
async fn loopback_delta_sharing_https_end_to_end() {
    let _ = rustls::crypto::aws_lc_rs::default_provider().install_default();
    let cert = generate_simple_self_signed(vec!["localhost".to_string()]).unwrap();
    let cert_pem = cert.cert.pem();
    let key_pem = cert.signing_key.serialize_pem();
    let dir = tempfile::tempdir().unwrap();
    let cert_path = dir.path().join("delta.crt");
    let key_path = dir.path().join("delta.key");
    std::fs::write(&cert_path, &cert_pem).unwrap();
    std::fs::write(&key_path, &key_pem).unwrap();

    let tls_cfg = TlsConfig {
        cert_path,
        key_path,
        ..TlsConfig::default()
    };
    let acceptor = TlsAcceptor::from_config(&tls_cfg).unwrap();

    let profile = ShareProfile {
        share_credentials_version: 1,
        endpoint: "https://localhost".to_string(),
        bearer_token: "profile-secret-token".to_string(),
        expiration_time: None,
    };
    let provider = Arc::new(InMemoryProvider::new());
    let presign = Arc::new(PresignBackend::Hmac {
        signer: HmacSigner::new(b"https-delta-secret"),
        base_url: "https://files.example.com/data".to_string(),
    });
    let cfg = DeltaSharingConfig {
        bind: SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0),
        tls: Some(acceptor),
        ..DeltaSharingConfig::default()
    };
    let server =
        DeltaSharingServer::bind(cfg, DeltaSharingAuth::Profile(profile), provider, presign)
            .unwrap();
    let addr = server.local_addr().unwrap();
    let (tx, rx) = watch::channel(false);
    let task = tokio::spawn(async move {
        let _ = server.serve(rx).await;
    });

    let reqwest_cert = reqwest::Certificate::from_pem(cert_pem.as_bytes()).unwrap();
    let client = reqwest::Client::builder()
        .add_root_certificate(reqwest_cert)
        .no_proxy()
        .build()
        .unwrap();

    let url = format!(
        "https://localhost:{}/shares/analytics/schemas/default/tables/events/query",
        addr.port()
    );
    let resp = client
        .post(&url)
        .bearer_auth("profile-secret-token")
        .json(&serde_json::json!({"limitHint": 10}))
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    assert_eq!(resp.headers().get("delta-table-version").unwrap(), "7");
    let text = resp.text().await.unwrap();
    assert_eq!(text.lines().count(), 4);

    let _ = tx.send(true);
    let _ = task.await;
}
