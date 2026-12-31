//! Discovery and static asset serving benchmark for the `vertebra-http` ingress.
//!
//! Drives `/.well-known/*` documents and frontend assets through
//! `vertebra_http::response::handle_buffered` with no socket and no Python
//! worker, and reads every response body to its end.
//!
//! Run with:
//!   cd src/rs && cargo bench --package vertebra-http --bench static_serving

use std::fs;
use std::hint::black_box;
use std::path::Path;
use std::sync::Arc;

use bytes::Bytes;
use criterion::{Criterion, criterion_group, criterion_main};
use http::header::{ACCEPT, ACCEPT_ENCODING, ETAG, IF_NONE_MATCH};
use http::{HeaderName, HeaderValue, Method, Request, StatusCode};
use http_body_util::BodyExt;
use tokio::runtime::Runtime;
use vertebra_http::assets::{CrossOriginIsolationMode, CrossOriginIsolationPolicy};
use vertebra_http::config::ServerConfig;
use vertebra_http::discovery::DiscoveryDocumentConfig;
use vertebra_http::dispatcher::Dispatcher;
use vertebra_http::response::handle_buffered;
use vertebra_http::routing::{RouteTable, Router};
use vertebra_http::server::ServerState;

const DISCOVERY_PATH: &str = "/.well-known/mcp.json";
const DISCOVERY_BODY: &str = r#"{"mcpServers":{"vertebra":{"url":"https://example.test/mcp","transport":"streamable-http"}}}"#;
const SCRIPT_PATH: &str = "/site/assets/index-a1b2c3d4.js";
const WASM_PATH: &str = "/site/module.wasm";
const SCRIPT_BYTES: usize = 20 * 1024;
const WASM_BYTES: usize = 4 * 1024 * 1024;
const MANIFEST: &str = r#"{
  "index.html": {
    "file": "assets/index-a1b2c3d4.js",
    "src": "index.html",
    "isEntry": true,
    "imports": ["_vendor-b2c3d4e5.js", "_router-c3d4e5f6.js", "_charts-d4e5f6a7.js"],
    "css": ["assets/index-e5f6a7b8.css", "assets/theme-f6a7b8c9.css"]
  },
  "_vendor-b2c3d4e5.js": {"file": "assets/vendor-b2c3d4e5.js"},
  "_router-c3d4e5f6.js": {"file": "assets/router-c3d4e5f6.js"},
  "_charts-d4e5f6a7.js": {"file": "assets/charts-d4e5f6a7.js"}
}"#;

/// One request shape, the state it runs against, and the status it must produce.
struct Scenario {
    id: &'static str,
    state: Arc<ServerState>,
    method: Method,
    path: &'static str,
    headers: Vec<(HeaderName, HeaderValue)>,
    expected: StatusCode,
}

impl Scenario {
    fn request(&self) -> Request<Bytes> {
        let mut request = Request::new(Bytes::new());
        *request.method_mut() = self.method.clone();
        *request.uri_mut() = http::Uri::from_static(self.path);
        for (name, value) in &self.headers {
            request.headers_mut().insert(name.clone(), value.clone());
        }
        request
    }

    /// Dispatch one request, assert its status, and return the drained body length.
    async fn run(&self) -> usize {
        let response = handle_buffered(self.request(), Arc::clone(&self.state))
            .await
            .unwrap();
        assert_eq!(response.status(), self.expected, "scenario {}", self.id);
        response
            .into_body()
            .collect()
            .await
            .expect("collect response body")
            .to_bytes()
            .len()
    }

    /// Dispatch one request and return the `ETag` the server attaches to it.
    async fn etag(&self) -> HeaderValue {
        handle_buffered(self.request(), Arc::clone(&self.state))
            .await
            .unwrap()
            .headers()
            .get(ETAG)
            .unwrap_or_else(|| panic!("scenario {} returned no etag", self.id))
            .clone()
    }
}

fn filler(len: usize, seed: &[u8]) -> Vec<u8> {
    seed.iter().copied().cycle().take(len).collect()
}

fn write_fixture(root: &Path) {
    fs::create_dir_all(root.join(".vite")).unwrap();
    fs::create_dir_all(root.join("assets")).unwrap();
    fs::write(
        root.join("index.html"),
        "<!doctype html><html><head><script type=\"module\" src=\"/site/assets/index-a1b2c3d4.js\"></script></head><body><div id=\"app\"></div></body></html>",
    )
    .unwrap();
    fs::write(root.join(".vite/manifest.json"), MANIFEST).unwrap();
    let script = root.join("assets/index-a1b2c3d4.js");
    fs::write(&script, filler(SCRIPT_BYTES, b"export const value = 1;\n")).unwrap();
    fs::write(
        script.with_extension("js.br"),
        filler(SCRIPT_BYTES / 5, b"\x1b\x7f\x4f\x00"),
    )
    .unwrap();
    fs::write(
        script.with_extension("js.gz"),
        filler(SCRIPT_BYTES / 4, b"\x1f\x8b\x08\x00"),
    )
    .unwrap();
    fs::write(
        root.join("module.wasm"),
        filler(WASM_BYTES, b"\0asm\x01\0\0\0"),
    )
    .unwrap();
}

fn server_state(config: ServerConfig) -> Arc<ServerState> {
    let (dispatcher, _) = Dispatcher::new_direct(16);
    Arc::new(ServerState::new(
        Arc::new(Router::from_table(RouteTable::new()).unwrap()),
        Arc::new(dispatcher),
        Arc::new(config),
        Vec::new(),
    ))
}

fn isolated_state(root: &Path) -> Arc<ServerState> {
    server_state(ServerConfig {
        dev_mode: false,
        frontend_asset_dir: Some(root.to_string_lossy().into_owned()),
        cross_origin_isolation: CrossOriginIsolationPolicy {
            mode: CrossOriginIsolationMode::RequireCorp,
            frontend_prefix: "/site".into(),
            ..CrossOriginIsolationPolicy::default()
        },
        discovery: vec![DiscoveryDocumentConfig {
            path: DISCOVERY_PATH.to_owned(),
            body: DISCOVERY_BODY.to_owned(),
            headers: vec![("mcp-protocol-version".to_owned(), "2026-07-28".to_owned())],
            ..DiscoveryDocumentConfig::default()
        }],
        ..ServerConfig::default()
    })
}

fn scenarios(runtime: &Runtime, root: &Path) -> Vec<Scenario> {
    let isolated = |id, method, path, headers, expected| Scenario {
        id,
        state: isolated_state(root),
        method,
        path,
        headers,
        expected,
    };
    let brotli = (ACCEPT_ENCODING, HeaderValue::from_static("br"));

    let discovery_get = isolated(
        "discovery_get",
        Method::GET,
        DISCOVERY_PATH,
        Vec::new(),
        StatusCode::OK,
    );
    let asset_fingerprinted = isolated(
        "asset_fingerprinted_200",
        Method::GET,
        SCRIPT_PATH,
        vec![brotli.clone()],
        StatusCode::OK,
    );
    let discovery_etag = runtime.block_on(discovery_get.etag());
    let asset_etag = runtime.block_on(asset_fingerprinted.etag());

    vec![
        discovery_get,
        isolated(
            "discovery_not_modified",
            Method::GET,
            DISCOVERY_PATH,
            vec![(IF_NONE_MATCH, discovery_etag)],
            StatusCode::NOT_MODIFIED,
        ),
        asset_fingerprinted,
        isolated(
            "asset_not_modified",
            Method::GET,
            SCRIPT_PATH,
            vec![brotli, (IF_NONE_MATCH, asset_etag)],
            StatusCode::NOT_MODIFIED,
        ),
        isolated(
            "asset_wasm_200",
            Method::GET,
            WASM_PATH,
            Vec::new(),
            StatusCode::OK,
        ),
        isolated(
            "asset_wasm_head",
            Method::HEAD,
            WASM_PATH,
            Vec::new(),
            StatusCode::OK,
        ),
        isolated(
            "spa_navigation",
            Method::GET,
            "/site/dashboard",
            vec![(ACCEPT, HeaderValue::from_static("text/html"))],
            StatusCode::OK,
        ),
        isolated(
            "frontend_miss",
            Method::GET,
            "/site/missing.json",
            Vec::new(),
            StatusCode::NOT_FOUND,
        ),
        Scenario {
            id: "isolation_off_route_miss",
            state: server_state(ServerConfig::default()),
            method: Method::GET,
            path: "/nothing",
            headers: Vec::new(),
            expected: StatusCode::NOT_FOUND,
        },
    ]
}

fn bench_static_serving(c: &mut Criterion) {
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .unwrap();
    let fixture = tempfile::tempdir().unwrap();
    write_fixture(fixture.path());

    let mut group = c.benchmark_group("static_serving");
    for scenario in scenarios(&runtime, fixture.path()) {
        group.bench_function(scenario.id, |b| {
            b.to_async(&runtime)
                .iter(|| async { black_box(scenario.run().await) });
        });
    }
    group.finish();
}

criterion_group!(benches, bench_static_serving);
criterion_main!(benches);
