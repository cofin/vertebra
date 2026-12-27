use crate::{patterned_payload, percent_decode_path};
use _storage::store::ObjectStoreEngine;
use bytes::Bytes;
use std::collections::HashMap;

#[tokio::test]
async fn test_refreshing_gcp_credential_provider_over_core_token_cache() {
    use _storage::gcp_auth::{GCS_OAUTH_SCOPES, RefreshingGcpCredentialProvider};
    use object_store::CredentialProvider;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use vertebra_core::gcp_auth::{
        DEFAULT_REFRESH_SKEW_MS, GcpAuthSource, GcpTokenCache, ProxyPolicy,
    };

    assert!(GCS_OAUTH_SCOPES.contains(&"https://www.googleapis.com/auth/devstorage.full_control"));
    assert!(GCS_OAUTH_SCOPES.contains(&"https://www.googleapis.com/auth/cloud-platform"));

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind mock oauth");
    let addr = listener.local_addr().expect("local addr");
    let calls = Arc::new(AtomicUsize::new(0));
    let calls_srv = Arc::clone(&calls);

    tokio::spawn(async move {
        while let Ok((mut stream, _)) = listener.accept().await {
            let c = Arc::clone(&calls_srv);
            tokio::spawn(async move {
                let mut buf = [0u8; 2048];
                let _ = stream.read(&mut buf).await;
                let seq = c.fetch_add(1, Ordering::SeqCst) + 1;
                let body = format!(
                    r#"{{"access_token":"tok_{seq}","expires_in":3600,"token_type":"Bearer"}}"#
                );
                let resp = format!(
                    "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                    body.len(),
                    body
                );
                let _ = stream.write_all(resp.as_bytes()).await;
            });
        }
    });

    let cache = Arc::new(GcpTokenCache::with_proxy_policy(
        GcpAuthSource::AuthorizedUser {
            client_id: "cid".to_string(),
            client_secret: "csec".to_string(),
            refresh_token: "rtok".to_string(),
            quota_project_id: Some("proj-storage".to_string()),
            token_uri: format!("http://127.0.0.1:{}/token", addr.port()),
        },
        DEFAULT_REFRESH_SKEW_MS,
        ProxyPolicy::Direct,
    ));
    let provider = RefreshingGcpCredentialProvider::from_arc(Arc::clone(&cache));
    assert_eq!(
        provider.cache().quota_project_id().as_deref(),
        Some("proj-storage")
    );

    let cred1 = provider.get_credential().await.expect("get_credential 1");
    assert_eq!(cred1.bearer, "tok_1");
    let cred2 = provider.get_credential().await.expect("get_credential 2");
    assert_eq!(cred2.bearer, "tok_1");
    assert_eq!(calls.load(Ordering::SeqCst), 1);

    cache.invalidate(1);
    let cred3 = provider
        .get_credential()
        .await
        .expect("get_credential after invalidate");
    assert_eq!(cred3.bearer, "tok_2");
    assert_eq!(calls.load(Ordering::SeqCst), 2);
}

#[tokio::test]
async fn test_gcs_native_plane_if_match_skip_signature_and_capsule_quota_project() {
    use _storage::store::{PutConditionalOptions, StorageError};
    use std::sync::Arc;
    use std::sync::Mutex;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpListener;
    use vertebra_core::gcp_auth::{
        DEFAULT_REFRESH_SKEW_MS, GcpAuthSource, GcpTokenCache, ProxyPolicy,
        SharedGcpTokenCacheHandle,
    };

    let gcs_listener = TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind loopback gcs");
    let gcs_addr = gcs_listener.local_addr().expect("gcs addr");
    let seen_headers: Arc<Mutex<Vec<String>>> = Arc::new(Mutex::new(Vec::new()));
    let seen_srv = Arc::clone(&seen_headers);

    tokio::spawn(async move {
        while let Ok((mut stream, _)) = gcs_listener.accept().await {
            let log = Arc::clone(&seen_srv);
            tokio::spawn(async move {
                let mut buf = vec![0u8; 16384];
                let mut total = 0;
                loop {
                    let n = stream.read(&mut buf[total..]).await.unwrap_or(0);
                    if n == 0 {
                        break;
                    }
                    total += n;
                    if let Some(hdr_end) = buf[..total].windows(4).position(|w| w == b"\r\n\r\n") {
                        let hdr_str = String::from_utf8_lossy(&buf[..hdr_end]);
                        let content_len = hdr_str
                            .lines()
                            .find_map(|l| {
                                let (k, v) = l.split_once(':')?;
                                if k.eq_ignore_ascii_case("content-length") {
                                    v.trim().parse::<usize>().ok()
                                } else {
                                    None
                                }
                            })
                            .unwrap_or(0);
                        if total >= hdr_end + 4 + content_len {
                            break;
                        }
                    }
                }
                let req = String::from_utf8_lossy(&buf[..total]).into_owned();
                let first_line = req.lines().next().unwrap_or_default().to_string();
                log.lock().expect("lock").push(req.clone());

                let lower = req.to_ascii_lowercase();
                let resp = if first_line.starts_with("HEAD ")
                    && (first_line.contains("etag_obj") || first_line.contains("etag%5Fobj"))
                {
                    "HTTP/1.1 200 OK\r\nETag: \"etag-77\"\r\nx-goog-generation: 77\r\nLast-Modified: Sat, 07 Nov 2026 00:00:00 GMT\r\nContent-Length: 2\r\nConnection: close\r\n\r\n".to_string()
                } else if first_line.starts_with("HEAD ")
                    && (first_line.contains("missing_obj") || first_line.contains("missing%5Fobj"))
                {
                    "HTTP/1.1 404 Not Found\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"
                        .to_string()
                } else if first_line.starts_with("PUT ")
                    && lower.contains("x-goog-if-generation-match: 41")
                {
                    let body = "{\"error\":{\"code\":412}}";
                    format!(
                        "HTTP/1.1 412 Precondition Failed\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                        body.len(),
                        body
                    )
                } else if first_line.starts_with("POST ")
                    && first_line.contains("/batch/storage/v1")
                {
                    let req_body = req.split_once("\r\n\r\n").map(|(_, b)| b).unwrap_or("");
                    handle_gcs_batch_delete(req_body, |_| true)
                } else if first_line.starts_with("POST ") && first_line.contains("uploads") {
                    let body = "<InitiateMultipartUploadResult><Bucket>emu-bucket</Bucket><Key>mp.txt</Key><UploadId>up-1</UploadId></InitiateMultipartUploadResult>";
                    format!(
                        "HTTP/1.1 200 OK\r\nContent-Type: application/xml\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                        body.len(),
                        body
                    )
                } else if first_line.starts_with("POST ") && first_line.contains("uploadId=up-1") {
                    let body = "<CompleteMultipartUploadResult><Bucket>emu-bucket</Bucket><Key>mp.txt</Key><ETag>\"etag-mp\"</ETag></CompleteMultipartUploadResult>";
                    format!(
                        "HTTP/1.1 200 OK\r\nx-goog-generation: 43\r\nContent-Type: application/xml\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                        body.len(),
                        body
                    )
                } else if first_line.starts_with("PUT ") || first_line.starts_with("POST ") {
                    let body = r#"{"name":"obj.txt","bucket":"emu-bucket","generation":"42","etag":"etag-42","size":"2"}"#;
                    format!(
                        "HTTP/1.1 200 OK\r\nETag: \"etag-42\"\r\nx-goog-generation: 42\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                        body.len(),
                        body
                    )
                } else if first_line.starts_with("DELETE ") {
                    "HTTP/1.1 204 No Content\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"
                        .to_string()
                } else {
                    "HTTP/1.1 200 OK\r\nContent-Length: 2\r\nConnection: close\r\n\r\nv1"
                        .to_string()
                };
                let _ = stream.write_all(resp.as_bytes()).await;
            });
        }
    });

    let emu_opts = HashMap::from([
        (
            "endpoint".to_string(),
            format!("http://127.0.0.1:{}", gcs_addr.port()),
        ),
        ("allow_http".to_string(), "true".to_string()),
        ("skip_signature".to_string(), "true".to_string()),
    ]);
    let emu_engine =
        ObjectStoreEngine::from_url("gs://emu-bucket", Some(&emu_opts)).expect("emu gcs engine");
    emu_engine
        .put("obj.txt", Bytes::from_static(b"v1"))
        .await
        .expect("emu put without metadata server");
    let mut mp = emu_engine
        .create_multipart("mp.txt", PutConditionalOptions::default())
        .await
        .expect("emu create_multipart");
    mp.write_chunk(Bytes::from_static(b"hello"))
        .await
        .expect("emu write_chunk");
    mp.complete().await.expect("emu complete multipart");
    emu_engine
        .delete("obj.txt")
        .await
        .expect("emu delete without metadata server");

    let gen_ok = emu_engine
        .put_opts(
            "obj.txt",
            Bytes::from_static(b"v2"),
            PutConditionalOptions {
                if_match: Some("42".to_string()),
                ..Default::default()
            },
        )
        .await
        .expect("numeric generation if_match must succeed in 1 RTT");
    assert_eq!(gen_ok.size, 2);

    let gen_mismatch = emu_engine
        .put_opts(
            "obj.txt",
            Bytes::from_static(b"v3"),
            PutConditionalOptions {
                if_match: Some("41".to_string()),
                ..Default::default()
            },
        )
        .await
        .expect_err("412 generation mismatch must fail");
    assert!(gen_mismatch.is_precondition());

    let etag_ok = emu_engine
        .put_opts(
            "etag_obj",
            Bytes::from_static(b"v2"),
            PutConditionalOptions {
                if_match: Some("\"etag-77\"".to_string()),
                ..Default::default()
            },
        )
        .await
        .expect("matching non-numeric ETag on GCS must resolve generation via HEAD");
    assert_eq!(etag_ok.size, 2);

    let etag_bad = emu_engine
        .put_opts(
            "etag_obj",
            Bytes::from_static(b"v3"),
            PutConditionalOptions {
                if_match: Some("\"wrong-etag\"".to_string()),
                ..Default::default()
            },
        )
        .await
        .expect_err("mismatched ETag must return Precondition");
    assert!(matches!(etag_bad, StorageError::Precondition { .. }));

    let etag_missing = emu_engine
        .put_opts(
            "missing_obj",
            Bytes::from_static(b"v3"),
            PutConditionalOptions {
                if_match: Some("\"etag-77\"".to_string()),
                ..Default::default()
            },
        )
        .await
        .expect_err("missing object on ETag if_match must return Precondition");
    assert!(matches!(etag_missing, StorageError::Precondition { .. }));

    let oauth_listener = TcpListener::bind("127.0.0.1:0").await.expect("bind oauth");
    let oauth_addr = oauth_listener.local_addr().expect("oauth addr");
    let oauth_calls = Arc::new(AtomicUsize::new(0));
    let oauth_calls_srv = Arc::clone(&oauth_calls);
    tokio::spawn(async move {
        while let Ok((mut stream, _)) = oauth_listener.accept().await {
            let c = Arc::clone(&oauth_calls_srv);
            tokio::spawn(async move {
                let mut buf = [0u8; 2048];
                let _ = stream.read(&mut buf).await;
                c.fetch_add(1, Ordering::SeqCst);
                let body =
                    r#"{"access_token":"capsule-token-1","expires_in":3600,"token_type":"Bearer"}"#;
                let resp = format!(
                    "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                    body.len(),
                    body
                );
                let _ = stream.write_all(resp.as_bytes()).await;
            });
        }
    });

    let cache = Arc::new(GcpTokenCache::with_proxy_policy(
        GcpAuthSource::AuthorizedUser {
            client_id: "cid".to_string(),
            client_secret: "csec".to_string(),
            refresh_token: "rtok".to_string(),
            quota_project_id: Some("billing-proj-99".to_string()),
            token_uri: format!("http://127.0.0.1:{}/token", oauth_addr.port()),
        },
        DEFAULT_REFRESH_SKEW_MS,
        ProxyPolicy::Direct,
    ));
    let handle = SharedGcpTokenCacheHandle::from_arc(cache);
    let authed_opts = HashMap::from([
        (
            "endpoint".to_string(),
            format!("http://127.0.0.1:{}", gcs_addr.port()),
        ),
        ("allow_http".to_string(), "true".to_string()),
        ("allow_ambient_adc".to_string(), "false".to_string()),
    ]);
    seen_headers.lock().expect("lock").clear();
    let authed_engine =
        ObjectStoreEngine::from_url_with_cache("gs://emu-bucket", Some(authed_opts), Some(handle))
            .expect("from_url_with_cache");
    authed_engine
        .put("authed.txt", Bytes::from_static(b"ok"))
        .await
        .expect("authed put");
    assert_eq!(oauth_calls.load(Ordering::SeqCst), 1);
    let logged = seen_headers.lock().expect("lock");
    let last_req = logged
        .last()
        .expect("captured authed request")
        .to_ascii_lowercase();
    assert!(last_req.contains("authorization: bearer capsule-token-1"));
    assert!(last_req.contains("x-goog-user-project: billing-proj-99"));
}

fn handle_gcs_batch_delete(req_body: &str, mut on_delete: impl FnMut(&str) -> bool) -> String {
    let boundary = "batch_resp";
    let mut resp_body = String::new();
    let mut current_id: Option<String> = None;
    for line in req_body.lines() {
        let trimmed = line.trim();
        if let Some(rest) = trimmed
            .strip_prefix("Content-ID:")
            .or_else(|| trimmed.strip_prefix("content-id:"))
        {
            current_id = Some(
                rest.trim()
                    .trim_matches(|c| c == '<' || c == '>')
                    .to_string(),
            );
        } else if let Some(rest) = trimmed.strip_prefix("DELETE ")
            && let Some(id) = current_id.take()
        {
            let target = rest.split_whitespace().next().unwrap_or_default();
            let decoded = percent_decode_path(target.split('?').next().unwrap_or_default());
            let key = decoded
                .split_once("/o/")
                .map(|(_, k)| k)
                .unwrap_or(decoded.as_str());
            let status = if on_delete(key) {
                "204 No Content"
            } else {
                "404 Not Found"
            };
            resp_body.push_str(&format!(
                "--{boundary}\r\nContent-Type: application/http\r\nContent-ID: <response-{id}>\r\n\r\nHTTP/1.1 {status}\r\n\r\n\r\n"
            ));
        }
    }
    resp_body.push_str(&format!("--{boundary}--\r\n"));
    format!(
        "HTTP/1.1 200 OK\r\nContent-Type: multipart/mixed; boundary={boundary}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{resp_body}",
        resp_body.len()
    )
}

async fn read_http_request(stream: &mut tokio::net::TcpStream) -> (String, Vec<u8>) {
    use tokio::io::AsyncReadExt;
    let mut buf: Vec<u8> = Vec::with_capacity(8192);
    let mut chunk = [0u8; 8192];
    loop {
        let n = stream.read(&mut chunk).await.unwrap_or(0);
        if n == 0 {
            break;
        }
        buf.extend_from_slice(&chunk[..n]);
        if let Some(hdr_end) = buf.windows(4).position(|w| w == b"\r\n\r\n") {
            let head = String::from_utf8_lossy(&buf[..hdr_end]).into_owned();
            let content_len = head
                .lines()
                .find_map(|l| {
                    let (k, v) = l.split_once(':')?;
                    if k.eq_ignore_ascii_case("content-length") {
                        v.trim().parse::<usize>().ok()
                    } else {
                        None
                    }
                })
                .unwrap_or(0);
            if buf.len() >= hdr_end + 4 + content_len {
                let body = buf[hdr_end + 4..hdr_end + 4 + content_len].to_vec();
                return (head, body);
            }
        }
    }
    (String::from_utf8_lossy(&buf).into_owned(), Vec::new())
}

fn http_json_response(status: &str, body: &str) -> String {
    format!(
        "HTTP/1.1 {status}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
        body.len()
    )
}

type EmuObjects = std::sync::Arc<std::sync::Mutex<std::collections::BTreeMap<String, Vec<u8>>>>;

struct GcsComposeEmulator {
    port: u16,
    objects: EmuObjects,
    requests: std::sync::Arc<std::sync::Mutex<Vec<String>>>,
    max_sources_per_call: std::sync::Arc<std::sync::atomic::AtomicUsize>,
}

/// Spawn a loopback GCS emulator serving JSON `compose`, XML `HEAD`, and XML `DELETE`.
///
/// `HEAD` reports an XML-API ETag (`"xml-{size}"`) distinct from the JSON `compose` ETag so
/// tests can tell which API produced returned metadata. When `stall_compose_to` names a
/// destination, compose calls targeting it hang for 30 seconds before responding.
async fn spawn_gcs_compose_emulator(
    reject_bearer: Option<&'static str>,
    stall_compose_to: Option<&'static str>,
) -> GcsComposeEmulator {
    use std::sync::atomic::Ordering;
    use std::sync::{Arc, Mutex};
    use tokio::io::AsyncWriteExt;

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind compose emulator");
    let port = listener.local_addr().expect("emulator addr").port();
    let objects: EmuObjects = Arc::new(Mutex::new(std::collections::BTreeMap::new()));
    let requests = Arc::new(Mutex::new(Vec::new()));
    let max_sources = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let objects_srv = Arc::clone(&objects);
    let requests_srv = Arc::clone(&requests);
    let max_sources_srv = Arc::clone(&max_sources);

    tokio::spawn(async move {
        while let Ok((mut stream, _)) = listener.accept().await {
            let objects = Arc::clone(&objects_srv);
            let requests = Arc::clone(&requests_srv);
            let max_sources = Arc::clone(&max_sources_srv);
            tokio::spawn(async move {
                let (head, body) = read_http_request(&mut stream).await;
                requests.lock().expect("lock").push(head.clone());
                let first_line = head.lines().next().unwrap_or_default().to_string();
                let mut parts = first_line.split_whitespace();
                let method = parts.next().unwrap_or_default().to_string();
                let target = parts.next().unwrap_or_default().to_string();
                let path_only = percent_decode_path(target.split('?').next().unwrap_or_default());
                let lower = head.to_ascii_lowercase();
                if method == "POST"
                    && let Some(stalled) = stall_compose_to
                    && path_only.ends_with(&format!("/o/{stalled}/compose"))
                {
                    tokio::time::sleep(std::time::Duration::from_secs(30)).await;
                }

                let resp = if let Some(rejected) = reject_bearer
                    && lower.contains(&format!("authorization: bearer {rejected}"))
                {
                    http_json_response("401 Unauthorized", r#"{"error":{"code":401}}"#)
                } else if method == "POST"
                    && let Some(rest) = path_only.strip_prefix("/storage/v1/b/emu-bucket/o/")
                    && let Some(dst) = rest.strip_suffix("/compose")
                {
                    let dst = dst.to_string();
                    let parsed: serde_json::Value =
                        serde_json::from_slice(&body).unwrap_or(serde_json::Value::Null);
                    let names: Vec<String> = parsed["sourceObjects"]
                        .as_array()
                        .map(|arr| {
                            arr.iter()
                                .filter_map(|o| o["name"].as_str().map(str::to_string))
                                .collect()
                        })
                        .unwrap_or_default();
                    max_sources.fetch_max(names.len(), Ordering::SeqCst);
                    let content_type = parsed["destination"]["contentType"]
                        .as_str()
                        .unwrap_or("application/octet-stream")
                        .to_string();
                    let mut guard = objects.lock().expect("lock");
                    let mut combined = Vec::new();
                    let mut missing = None;
                    for name in &names {
                        match guard.get(name) {
                            Some(data) => combined.extend_from_slice(data),
                            None => {
                                missing = Some(name.clone());
                                break;
                            }
                        }
                    }
                    if names.is_empty() || names.len() > 32 {
                        http_json_response("400 Bad Request", r#"{"error":{"code":400}}"#)
                    } else if let Some(name) = missing {
                        http_json_response(
                            "404 Not Found",
                            &format!(
                                r#"{{"error":{{"code":404,"message":"No such object: {name}"}}}}"#
                            ),
                        )
                    } else {
                        let size = combined.len();
                        guard.insert(dst.clone(), combined);
                        let generation = guard.len();
                        http_json_response(
                            "200 OK",
                            &format!(
                                r#"{{"kind":"storage#object","name":"{dst}","bucket":"emu-bucket","generation":"{generation}","contentType":"{content_type}","size":"{size}","etag":"etag-{generation}","updated":"2026-11-09T00:00:00.000Z"}}"#
                            ),
                        )
                    }
                } else if method == "HEAD"
                    && let Some(key) = path_only.strip_prefix("/emu-bucket/")
                {
                    match objects.lock().expect("lock").get(key).map(Vec::len) {
                        Some(size) => format!(
                            "HTTP/1.1 200 OK\r\nContent-Length: {size}\r\nETag: \"xml-{size}\"\r\nLast-Modified: Mon, 09 Nov 2026 00:00:00 GMT\r\nx-goog-generation: {size}\r\nConnection: close\r\n\r\n"
                        ),
                        None => "HTTP/1.1 404 Not Found\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"
                            .to_string(),
                    }
                } else if method == "POST" && path_only == "/batch/storage/v1" {
                    let req_body = String::from_utf8_lossy(&body);
                    let mut guard = objects.lock().expect("lock");
                    let mut req_log = requests.lock().expect("lock");
                    handle_gcs_batch_delete(&req_body, |key| {
                        req_log.push(format!("DELETE /storage/v1/b/emu-bucket/o/{key} HTTP/1.1"));
                        guard.remove(key).is_some()
                    })
                } else if method == "DELETE"
                    && let Some(key) = path_only.strip_prefix("/emu-bucket/")
                {
                    if objects.lock().expect("lock").remove(key).is_some() {
                        "HTTP/1.1 204 No Content\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"
                            .to_string()
                    } else {
                        "HTTP/1.1 404 Not Found\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"
                            .to_string()
                    }
                } else {
                    http_json_response("400 Bad Request", r#"{"error":{"code":400}}"#)
                };
                let _ = stream.write_all(resp.as_bytes()).await;
            });
        }
    });

    GcsComposeEmulator {
        port,
        objects,
        requests,
        max_sources_per_call: max_sources,
    }
}

#[tokio::test]
async fn test_gcs_compose_tree_fold_cleans_temporaries_and_retries_401() {
    use _storage::store::StorageError;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use vertebra_core::gcp_auth::{
        DEFAULT_REFRESH_SKEW_MS, GcpAuthSource, GcpTokenCache, ProxyPolicy,
        SharedGcpTokenCacheHandle,
    };

    let emu = spawn_gcs_compose_emulator(None, None).await;
    let mut expected = Vec::new();
    let mut shard_names = Vec::new();
    {
        let mut guard = emu.objects.lock().expect("lock");
        for i in 0..70u8 {
            let name = format!("shards/part-{i:04}.bin");
            let data = patterned_payload(100 + usize::from(i), i);
            expected.extend_from_slice(&data);
            guard.insert(name.clone(), data);
            shard_names.push(name);
        }
    }
    let opts = HashMap::from([
        (
            "endpoint".to_string(),
            format!("http://127.0.0.1:{}", emu.port),
        ),
        ("allow_http".to_string(), "true".to_string()),
        ("skip_signature".to_string(), "true".to_string()),
    ]);
    let engine = ObjectStoreEngine::from_url("gs://emu-bucket", Some(&opts)).expect("gcs engine");

    let meta = engine
        .compose(
            shard_names.clone(),
            "out/combined.bin",
            Some("application/octet-stream".to_string()),
        )
        .await
        .expect("70-shard compose");
    assert_eq!(meta.path, "out/combined.bin");
    assert_eq!(meta.size, expected.len() as u64);
    assert_eq!(
        meta.content_type.as_deref(),
        Some("application/octet-stream")
    );
    let xml_etag = format!("\"xml-{}\"", expected.len());
    assert_eq!(
        meta.etag.as_deref(),
        Some(xml_etag.as_str()),
        "compose metadata must carry the XML-API ETag that head and put_opts use"
    );
    assert_eq!(
        meta.etag,
        engine.head("out/combined.bin").await.expect("head").etag
    );
    assert_eq!(meta.version, Some(expected.len().to_string()));
    assert!(emu.max_sources_per_call.load(Ordering::SeqCst) <= 32);
    {
        let guard = emu.objects.lock().expect("lock");
        assert!(guard.get("out/combined.bin").expect("combined object") == &expected);
        let temps: Vec<_> = guard.keys().filter(|k| k.contains(".compose-")).collect();
        assert!(temps.is_empty(), "temporaries must be deleted: {temps:?}");
    }
    let compose_calls = emu
        .requests
        .lock()
        .expect("lock")
        .iter()
        .filter(|r| r.contains("/compose"))
        .count();
    assert_eq!(compose_calls, 4);

    engine
        .compose(shard_names.clone(), "out/combined.bin", None)
        .await
        .expect("repeat 70-shard compose");
    let temp_names: std::collections::BTreeSet<String> = emu
        .requests
        .lock()
        .expect("lock")
        .iter()
        .filter(|r| r.starts_with("POST "))
        .map(|r| percent_decode_path(r))
        .filter_map(|r| {
            let start = r.find("out/combined.bin.compose-")?;
            let end = r[start..].find("/compose ")? + start;
            Some(r[start..end].to_string())
        })
        .collect();
    assert_eq!(
        temp_names.len(),
        6,
        "each compose call must fold through its own uniquely named temporaries: {temp_names:?}"
    );

    emu.objects
        .lock()
        .expect("lock")
        .remove("shards/part-0050.bin");
    let err = engine
        .compose(shard_names.clone(), "out/broken.bin", None)
        .await
        .expect_err("missing shard must fail compose");
    assert!(
        matches!(
            err,
            StorageError::ObjectStore(object_store::Error::NotFound { .. })
        ),
        "unexpected compose error: {err:?}"
    );
    {
        let guard = emu.objects.lock().expect("lock");
        assert!(!guard.contains_key("out/broken.bin"));
        let temps: Vec<_> = guard.keys().filter(|k| k.contains(".compose-")).collect();
        assert!(
            temps.is_empty(),
            "failed compose must delete temporaries: {temps:?}"
        );
    }
    let deleted_temp = emu.requests.lock().expect("lock").iter().any(|r| {
        let decoded = percent_decode_path(r);
        r.starts_with("DELETE ")
            && decoded.contains("broken.bin.compose-")
            && decoded.contains("-0000 ")
    });
    assert!(
        deleted_temp,
        "temporary from the successful first fold must be deleted"
    );

    let oauth_listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind oauth");
    let oauth_port = oauth_listener.local_addr().expect("oauth addr").port();
    let oauth_calls = Arc::new(AtomicUsize::new(0));
    let oauth_calls_srv = Arc::clone(&oauth_calls);
    tokio::spawn(async move {
        while let Ok((mut stream, _)) = oauth_listener.accept().await {
            let calls = Arc::clone(&oauth_calls_srv);
            tokio::spawn(async move {
                let mut buf = [0u8; 2048];
                let _ = stream.read(&mut buf).await;
                let n = calls.fetch_add(1, Ordering::SeqCst) + 1;
                let body = format!(
                    r#"{{"access_token":"tok_{n}","expires_in":3600,"token_type":"Bearer"}}"#
                );
                let _ = stream
                    .write_all(http_json_response("200 OK", &body).as_bytes())
                    .await;
            });
        }
    });
    let authed_emu = spawn_gcs_compose_emulator(Some("tok_1"), None).await;
    authed_emu.objects.lock().expect("lock").extend([
        ("x/one".to_string(), b"one-".to_vec()),
        ("x/two".to_string(), b"two".to_vec()),
    ]);
    let cache = Arc::new(GcpTokenCache::with_proxy_policy(
        GcpAuthSource::AuthorizedUser {
            client_id: "cid".to_string(),
            client_secret: "csec".to_string(),
            refresh_token: "rtok".to_string(),
            quota_project_id: Some("billing-proj-99".to_string()),
            token_uri: format!("http://127.0.0.1:{oauth_port}/token"),
        },
        DEFAULT_REFRESH_SKEW_MS,
        ProxyPolicy::Direct,
    ));
    let authed_opts = HashMap::from([
        (
            "endpoint".to_string(),
            format!("http://127.0.0.1:{}", authed_emu.port),
        ),
        ("allow_http".to_string(), "true".to_string()),
        ("allow_ambient_adc".to_string(), "false".to_string()),
    ]);
    let authed = ObjectStoreEngine::from_url_with_cache(
        "gs://emu-bucket",
        Some(authed_opts),
        Some(SharedGcpTokenCacheHandle::from_arc(cache)),
    )
    .expect("authed gcs engine");
    let single = authed
        .compose(
            vec!["x/one".to_string(), "x/two".to_string()],
            "x/joined",
            None,
        )
        .await
        .expect("compose retries once after 401 with refreshed token");
    assert_eq!(single.size, 7);
    assert_eq!(oauth_calls.load(Ordering::SeqCst), 2);
    assert_eq!(
        authed_emu
            .objects
            .lock()
            .expect("lock")
            .get("x/joined")
            .map(Vec::as_slice),
        Some(&b"one-two"[..])
    );
    let authed_requests = authed_emu.requests.lock().expect("lock");
    let last = authed_requests
        .iter()
        .rfind(|r| r.contains("/compose"))
        .expect("captured compose request")
        .to_ascii_lowercase();
    assert!(last.contains("authorization: bearer tok_2"));
    assert!(last.contains("x-goog-user-project: billing-proj-99"));
}

#[tokio::test]
async fn test_gcs_compose_cancellation_deletes_temporaries() {
    let emu = spawn_gcs_compose_emulator(None, Some("out/cancelled.bin")).await;
    let mut shard_names = Vec::new();
    {
        let mut guard = emu.objects.lock().expect("lock");
        for i in 0..70u8 {
            let name = format!("shards/part-{i:04}.bin");
            guard.insert(name.clone(), patterned_payload(64, i));
            shard_names.push(name);
        }
    }
    let opts = HashMap::from([
        (
            "endpoint".to_string(),
            format!("http://127.0.0.1:{}", emu.port),
        ),
        ("allow_http".to_string(), "true".to_string()),
        ("skip_signature".to_string(), "true".to_string()),
    ]);
    let engine = ObjectStoreEngine::from_url("gs://emu-bucket", Some(&opts)).expect("gcs engine");
    let task_engine = engine.clone();
    let task = tokio::spawn(async move {
        task_engine
            .compose(shard_names, "out/cancelled.bin", None)
            .await
    });

    let temp_count = || {
        emu.objects
            .lock()
            .expect("lock")
            .keys()
            .filter(|k| k.contains(".compose-"))
            .count()
    };
    let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(10);
    while !emu.requests.lock().expect("lock").iter().any(|r| {
        r.starts_with("POST ") && percent_decode_path(r).contains("/o/out/cancelled.bin/compose ")
    }) {
        assert!(
            tokio::time::Instant::now() < deadline,
            "final compose call never started"
        );
        tokio::time::sleep(std::time::Duration::from_millis(5)).await;
    }
    assert_eq!(
        temp_count(),
        3,
        "three folds must exist before the final compose"
    );

    task.abort();
    assert!(task.await.expect_err("aborted compose").is_cancelled());
    let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(10);
    while temp_count() > 0 {
        assert!(
            tokio::time::Instant::now() < deadline,
            "cancelled compose must delete its temporaries"
        );
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    }
    assert!(
        !emu.objects
            .lock()
            .expect("lock")
            .contains_key("out/cancelled.bin")
    );
}
