//! Behavioral integration tests for static assets (`ETag`, `304`, `Range`, `.zst`/`.br`/`.gz`), compiled access logging, response compression, and pprof endpoints.

use bytes::Bytes;
use http::{HeaderMap, HeaderValue, StatusCode, header};
use http_body_util::BodyExt;
use tempfile::tempdir;
use vertebra_http::access_log::{AccessLogEntry, AccessLogFormat, AccessLogger};
use vertebra_http::assets::{AssetManager, StaticAssetServeConfig};
use vertebra_http::compression::{CompressionBackend, CompressionOffloadConfig};
use vertebra_http::profile::{ProfileConfig, ProfileEndpoint};

#[tokio::test]
async fn static_assets_etag_304_precompressed_sidecars_and_range_206() {
    let dir = tempdir().unwrap();
    let raw_js = b"console.log('vertebra static asset payload 0123456789');";
    std::fs::write(dir.path().join("app.a1b2c3d4.js"), raw_js).unwrap();
    std::fs::write(dir.path().join("app.a1b2c3d4.js.zst"), b"ZSTD_SIDECAR").unwrap();
    std::fs::write(dir.path().join("app.a1b2c3d4.js.br"), b"BROTLI_SIDECAR").unwrap();
    std::fs::write(dir.path().join("video.mp4"), b"0123456789abcdef").unwrap();

    let cfg = StaticAssetServeConfig::default();
    let mgr = AssetManager::with_config(Some(dir.path().to_str().unwrap()), None, cfg);

    let mut headers = HeaderMap::new();
    let first = mgr
        .serve_static_request("/app.a1b2c3d4.js", &headers)
        .await
        .expect("serve hashed js");
    assert_eq!(first.status(), StatusCode::OK);
    assert_eq!(
        first
            .headers()
            .get("cache-control")
            .and_then(|v| v.to_str().ok()),
        Some("public, max-age=31536000, immutable")
    );
    let etag = first
        .headers()
        .get("etag")
        .unwrap()
        .to_str()
        .unwrap()
        .to_string();

    headers.insert("if-none-match", HeaderValue::from_str(&etag).unwrap());
    let not_modified = mgr
        .serve_static_request("/app.a1b2c3d4.js", &headers)
        .await
        .expect("304 response");
    assert_eq!(not_modified.status(), StatusCode::NOT_MODIFIED);
    assert_eq!(
        not_modified
            .headers()
            .get("vary")
            .and_then(|v| v.to_str().ok()),
        Some("Accept-Encoding")
    );

    let mut zst_headers = HeaderMap::new();
    zst_headers.insert(
        "accept-encoding",
        HeaderValue::from_static("gzip, zstd, br"),
    );
    let zst_resp = mgr
        .serve_static_request("/app.a1b2c3d4.js", &zst_headers)
        .await
        .expect("serve zst sidecar");
    assert_eq!(
        zst_resp
            .headers()
            .get("content-encoding")
            .and_then(|v| v.to_str().ok()),
        Some("zstd")
    );
    let zst_etag = zst_resp
        .headers()
        .get("etag")
        .and_then(|v| v.to_str().ok())
        .unwrap()
        .to_string();
    assert!(zst_etag.ends_with("-zstd\""));
    let zst_body = zst_resp.into_body().collect().await.unwrap().to_bytes();
    assert_eq!(zst_body.as_ref(), b"ZSTD_SIDECAR");

    let mut q_zero_headers = HeaderMap::new();
    q_zero_headers.insert(
        "accept-encoding",
        HeaderValue::from_static("zstd;q=0, br;q=1.0"),
    );
    let br_resp = mgr
        .serve_static_request("/app.a1b2c3d4.js", &q_zero_headers)
        .await
        .expect("serve br sidecar when zstd has q=0");
    assert_eq!(
        br_resp
            .headers()
            .get("content-encoding")
            .and_then(|v| v.to_str().ok()),
        Some("br")
    );
    let br_etag = br_resp
        .headers()
        .get("etag")
        .and_then(|v| v.to_str().ok())
        .unwrap()
        .to_string();
    assert!(br_etag.ends_with("-br\""));
    let br_body = br_resp.into_body().collect().await.unwrap().to_bytes();
    assert_eq!(br_body.as_ref(), b"BROTLI_SIDECAR");

    let mut range_headers = HeaderMap::new();
    range_headers.insert("range", HeaderValue::from_static("bytes=4-9"));
    let partial = mgr
        .serve_static_request("/video.mp4", &range_headers)
        .await
        .expect("206 response");
    assert_eq!(partial.status(), StatusCode::PARTIAL_CONTENT);
    assert_eq!(
        partial
            .headers()
            .get("content-range")
            .and_then(|v| v.to_str().ok()),
        Some("bytes 4-9/16")
    );
    let partial_body = partial.into_body().collect().await.unwrap().to_bytes();
    assert_eq!(partial_body.as_ref(), b"456789");

    let mut bad_range_headers = HeaderMap::new();
    bad_range_headers.insert("range", HeaderValue::from_static("bytes=50-60"));
    let invalid_range = mgr
        .serve_static_request("/video.mp4", &bad_range_headers)
        .await
        .expect("416 response");
    assert_eq!(invalid_range.status(), StatusCode::RANGE_NOT_SATISFIABLE);
}

#[test]
fn compiled_access_logger_formats_and_background_channel() {
    use std::io::{self, Write};
    use std::sync::{Arc, Mutex};
    use std::time::Duration;

    struct SharedWriter(Arc<Mutex<Vec<u8>>>);
    impl Write for SharedWriter {
        fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
            self.0.lock().unwrap().extend_from_slice(buf);
            Ok(buf.len())
        }
        fn flush(&mut self) -> io::Result<()> {
            Ok(())
        }
    }

    let sink = Arc::new(Mutex::new(Vec::new()));
    let logger = AccessLogger::with_writer(AccessLogFormat::Json, SharedWriter(Arc::clone(&sink)));
    let entry = AccessLogEntry {
        remote_addr: "127.0.0.1",
        method: "GET",
        path: "/api/health",
        protocol: "HTTP/2.0",
        status: 200,
        response_bytes: 128,
        duration_micros: 420,
        referer: "-",
        user_agent: "vertebra-test/1.0",
    };
    let line = logger.format_entry(&entry);
    assert!(line.contains("\"remote_addr\":\"127.0.0.1\""));
    assert!(line.contains("\"method\":\"GET\""));
    assert!(line.contains("\"path\":\"/api/health\""));
    assert!(line.contains("\"status\":200"));
    assert!(line.contains("\"duration_us\":420"));

    for _ in 0..10_000 {
        logger.log(&entry);
    }
    assert!(logger.flush(Duration::from_secs(5)));
    let output = String::from_utf8(sink.lock().unwrap().clone()).unwrap();
    assert!(!output.is_empty());
    assert!(output.lines().any(|logged| logged == line));
}

#[test]
fn compiled_access_logger_tty_format_streams_concise_lines() {
    use std::io::{self, Write};
    use std::sync::{Arc, Mutex};
    use std::time::Duration;

    struct SharedWriter(Arc<Mutex<Vec<u8>>>);
    impl Write for SharedWriter {
        fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
            self.0.lock().unwrap().extend_from_slice(buf);
            Ok(buf.len())
        }
        fn flush(&mut self) -> io::Result<()> {
            Ok(())
        }
    }

    let entry = AccessLogEntry {
        remote_addr: "127.0.0.1",
        method: "GET",
        path: "/items",
        protocol: "HTTP/1.1",
        status: 200,
        response_bytes: 128,
        duration_micros: 1_400,
        referer: "-",
        user_agent: "vertebra-test/1.0",
    };

    let sink = Arc::new(Mutex::new(Vec::new()));
    let plain = AccessLogger::with_writer(
        AccessLogFormat::Tty { color: false },
        SharedWriter(Arc::clone(&sink)),
    );
    assert_eq!(plain.format_entry(&entry), "INFO  GET /items 200 1.4ms");
    plain.log(&entry);
    assert!(plain.flush(Duration::from_secs(5)));
    let output = String::from_utf8(sink.lock().unwrap().clone()).unwrap();
    assert_eq!(
        output.lines().collect::<Vec<_>>(),
        ["INFO  GET /items 200 1.4ms"]
    );

    let colored = AccessLogger::with_writer(AccessLogFormat::Tty { color: true }, io::sink());
    for (status, expected) in [
        (200, "\x1b[32m200\x1b[0m"),
        (302, "\x1b[36m302\x1b[0m"),
        (404, "\x1b[33m404\x1b[0m"),
        (500, "\x1b[31m500\x1b[0m"),
    ] {
        let line = colored.format_entry(&AccessLogEntry {
            status,
            ..entry.clone()
        });
        assert!(line.contains(expected), "status {status}: {line:?}");
    }
}

#[test]
fn response_compression_negotiation_and_threshold() {
    let config = CompressionOffloadConfig {
        backend: CompressionBackend::Zstd,
        minimum_size: 16,
        ..CompressionOffloadConfig::default()
    };
    let mut headers = HeaderMap::new();
    headers.insert(header::CONTENT_TYPE, HeaderValue::from_static("text/plain"));
    let small = config.compress_if_eligible(
        "/small",
        Some("zstd, br, gzip"),
        &mut headers,
        Bytes::from_static(b"tiny"),
    );
    assert_eq!(small, &b"tiny"[..]);
    assert!(!headers.contains_key(header::CONTENT_ENCODING));

    let payload = Bytes::from_static(
        b"compressible response payload repeated for vertebra http compression test",
    );
    headers.insert(
        header::CONTENT_TYPE,
        HeaderValue::from_static("application/json"),
    );
    let compressed = config.compress_if_eligible(
        "/payload",
        Some("gzip, zstd;q=1.0, br;q=0.9"),
        &mut headers,
        payload.clone(),
    );
    assert_eq!(headers[header::CONTENT_ENCODING], "zstd");
    assert_eq!(headers[header::VARY], "Accept-Encoding");
    let roundtrip = zstd::stream::decode_all(&compressed[..]).unwrap();
    assert_eq!(roundtrip.as_slice(), payload);
}

#[tokio::test]
async fn profile_endpoint_bearer_token_guard() {
    let disabled_endpoint = ProfileEndpoint::new(ProfileConfig {
        enabled: false,
        bearer_token: Some("test-token-placeholder".to_string()),
    });
    assert!(
        disabled_endpoint
            .try_handle_async("/debug/pprof/heap", &HeaderMap::new())
            .await
            .is_none()
    );

    let endpoint = ProfileEndpoint::new(ProfileConfig {
        enabled: true,
        bearer_token: Some("test-token-placeholder".to_string()),
    });

    let no_auth = HeaderMap::new();
    let denied = endpoint
        .try_handle_async("/debug/pprof/profile", &no_auth)
        .await
        .expect("intercept pprof");
    assert_eq!(denied.status(), StatusCode::UNAUTHORIZED);

    let denied_heap = endpoint
        .try_handle_async("/debug/pprof/heap", &no_auth)
        .await
        .expect("intercept heap pprof without auth");
    assert_eq!(denied_heap.status(), StatusCode::UNAUTHORIZED);
    assert_eq!(
        denied_heap
            .headers()
            .get("www-authenticate")
            .and_then(|v| v.to_str().ok()),
        Some("Bearer realm=\"vertebra-pprof\"")
    );

    let mut valid_auth = HeaderMap::new();
    valid_auth.insert(
        "authorization",
        HeaderValue::from_static("Bearer test-token-placeholder"),
    );

    let heap_resp = endpoint
        .try_handle_async("/debug/pprof/heap", &valid_auth)
        .await
        .expect("intercept heap pprof");
    assert_eq!(heap_resp.status(), StatusCode::OK);
    assert_eq!(
        heap_resp
            .headers()
            .get("content-type")
            .and_then(|v| v.to_str().ok()),
        Some("application/json")
    );
    assert_eq!(
        heap_resp
            .headers()
            .get("cache-control")
            .and_then(|v| v.to_str().ok()),
        Some("no-store")
    );
    let heap_body = heap_resp.into_body().collect().await.unwrap().to_bytes();
    let heap_json: serde_json::Value =
        serde_json::from_slice(&heap_body).expect("heap response must be JSON");
    assert_eq!(heap_json["status"], "ok");
    assert!(heap_json["heap"].is_object());
    assert!(heap_json["allocator"].is_object());
    #[cfg(target_os = "linux")]
    assert!(heap_json["rss_bytes"].as_u64().unwrap_or(0) > 0);

    let cpu_resp = endpoint
        .try_handle_async("/debug/pprof/profile?duration_ms=25", &valid_auth)
        .await
        .expect("intercept cpu pprof");

    #[cfg(not(all(unix, feature = "profiling")))]
    {
        assert_eq!(cpu_resp.status(), StatusCode::NOT_FOUND);
        let body = cpu_resp.into_body().collect().await.unwrap().to_bytes();
        assert_eq!(body.as_ref(), b"{\"error\":\"profiling feature disabled\"}");
    }

    #[cfg(all(unix, feature = "profiling"))]
    {
        assert_eq!(cpu_resp.status(), StatusCode::OK);
        let body = cpu_resp.into_body().collect().await.unwrap().to_bytes();
        assert!(!body.is_empty());
    }
}

#[tokio::test]
async fn range_header_keeps_precompressed_sidecar_when_range_requests_are_off() {
    let dir = tempdir().unwrap();
    std::fs::write(dir.path().join("app.js"), b"console.log('plain');").unwrap();
    std::fs::write(dir.path().join("app.js.zst"), b"ZSTD_SIDECAR").unwrap();
    let cfg = StaticAssetServeConfig {
        range_requests: false,
        ..StaticAssetServeConfig::default()
    };
    let mgr = AssetManager::with_config(Some(dir.path().to_str().unwrap()), None, cfg);
    let mut headers = HeaderMap::new();
    headers.insert("accept-encoding", HeaderValue::from_static("zstd"));
    headers.insert("range", HeaderValue::from_static("bytes=0-3"));
    let resp = mgr
        .serve_static_request("/app.js", &headers)
        .await
        .expect("serve sidecar");
    assert_eq!(resp.status(), StatusCode::OK);
    assert_eq!(
        resp.headers()
            .get("content-encoding")
            .and_then(|v| v.to_str().ok()),
        Some("zstd")
    );
    let body = resp.into_body().collect().await.unwrap().to_bytes();
    assert_eq!(body.as_ref(), b"ZSTD_SIDECAR");
}
