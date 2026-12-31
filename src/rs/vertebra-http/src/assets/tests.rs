use super::index::mime_for_path;
use super::streaming::STREAM_STALL_WAIT;
use super::*;
use http::HeaderName;
use std::fs;
use tempfile::tempdir;

#[test]
fn test_manifest_loading_v4() {
    let dir = tempdir().unwrap();
    let json = r#"{
        "src/main.ts": {
            "file": "assets/main.abc123.js",
            "isEntry": true,
            "css": ["assets/main.def456.css"]
        }
    }"#;
    fs::write(dir.path().join("manifest.json"), json).unwrap();

    let mgr = AssetManager::new(Some(dir.path().to_str().unwrap()), None);
    assert!(mgr.manifest.is_some());
    assert_eq!(
        mgr.resolve_entry("src/main.ts"),
        Some("assets/main.abc123.js".to_string())
    );
}

#[test]
fn test_manifest_loading_v5() {
    let dir = tempdir().unwrap();
    let vite_dir = dir.path().join(".vite");
    fs::create_dir(&vite_dir).unwrap();
    let json = r#"{
        "index.html": {
            "file": "assets/index.hash.js",
            "isEntry": true
        }
    }"#;
    fs::write(vite_dir.join("manifest.json"), json).unwrap();

    let mgr = AssetManager::new(Some(dir.path().to_str().unwrap()), None);
    assert!(mgr.manifest.is_some());
    assert_eq!(
        mgr.resolve_entry("index.html"),
        Some("assets/index.hash.js".to_string())
    );
}

#[test]
fn test_no_manifest_when_dir_missing() {
    let mgr = AssetManager::new(Some("/tmp/nonexistent_vertebra_test"), None);
    assert!(mgr.manifest.is_none());
}

#[test]
fn test_mime_types() {
    let cases = [
        ("index.html", "text/html"),
        ("page.htm", "text/html"),
        ("app.js", "application/javascript"),
        ("module.mjs", "application/javascript"),
        ("style.css", "text/css"),
        ("data.json", "application/json"),
        ("app.js.map", "application/json"),
        ("site.webmanifest", "application/manifest+json"),
        ("module.wasm", "application/wasm"),
        ("robots.txt", "text/plain; charset=utf-8"),
        ("sitemap.xml", "application/xml"),
        ("logo.svg", "image/svg+xml"),
        ("image.png", "image/png"),
        ("photo.jpg", "image/jpeg"),
        ("photo.jpeg", "image/jpeg"),
        ("anim.gif", "image/gif"),
        ("image.webp", "image/webp"),
        ("image.avif", "image/avif"),
        ("favicon.ico", "image/x-icon"),
        ("font.woff2", "font/woff2"),
        ("font.woff", "font/woff"),
        ("font.ttf", "font/ttf"),
        ("font.otf", "font/otf"),
        ("clip.mp4", "video/mp4"),
        ("clip.webm", "video/webm"),
        ("track.mp3", "audio/mpeg"),
        ("doc.pdf", "application/pdf"),
        ("APP.JS", "application/javascript"),
        ("Index.HTML", "text/html"),
        ("app.js.br", "application/octet-stream"),
        ("app.js.gz", "application/octet-stream"),
        ("app.js.zst", "application/octet-stream"),
        ("README", "application/octet-stream"),
        ("data.bin", "application/octet-stream"),
        ("archive.verylongextension", "application/octet-stream"),
    ];
    for (path, expected) in cases {
        assert_eq!(mime_for_path(Path::new(path)), expected, "{path}");
    }
}

#[tokio::test]
async fn test_serve_static_file() {
    let dir = tempdir().unwrap();
    fs::write(dir.path().join("hello.txt"), "hello world").unwrap();

    let mgr = AssetManager::new(Some(dir.path().to_str().unwrap()), None);
    let resp = mgr.serve_static("/hello.txt").await;
    assert!(resp.is_some());
    let resp = resp.unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
}

#[tokio::test]
async fn test_serve_index_fallback() {
    let dir = tempdir().unwrap();
    fs::write(dir.path().join("index.html"), "<html></html>").unwrap();

    let mgr = AssetManager::new(Some(dir.path().to_str().unwrap()), None);

    let resp = mgr.serve_static("/").await;
    assert!(resp.is_some());

    let resp = mgr.serve_static("/app/dashboard").await;
    assert!(resp.is_some());
}

#[tokio::test]
async fn test_serve_missing_returns_none() {
    let dir = tempdir().unwrap();
    let mgr = AssetManager::new(Some(dir.path().to_str().unwrap()), None);
    let resp = mgr.serve_static("/missing.txt").await;
    assert!(resp.is_none());
}

const HASHED_MANIFEST: &str = r#"{
    "index.html": {
        "file": "assets/index-AbCdEfGh.js",
        "isEntry": true,
        "imports": ["_shared.js"],
        "css": ["assets/index-B_x-9aQz.css"],
        "assets": ["assets/logo-QwErTyUi.svg"]
    },
    "_shared.js": {"file": "assets/index-B_x-9aQz.js"}
}"#;

fn write_tree(root: &Path, manifest: Option<&str>, files: &[&str]) {
    if let Some(manifest) = manifest {
        fs::create_dir_all(root.join(".vite")).unwrap();
        fs::write(root.join(".vite/manifest.json"), manifest).unwrap();
    }
    for file in files {
        let path = root.join(file);
        fs::create_dir_all(path.parent().unwrap()).unwrap();
        fs::write(path, "payload").unwrap();
    }
}

async fn cache_control(manifest: Option<&str>, file: &str) -> String {
    let dir = tempdir().unwrap();
    write_tree(dir.path(), manifest, &[file]);
    let mgr = AssetManager::new(Some(dir.path().to_str().unwrap()), None);
    let resp = mgr
        .serve_static(&format!("/{file}"))
        .await
        .unwrap_or_else(|| panic!("{file} is served"));
    assert_eq!(resp.status(), StatusCode::OK);
    resp.headers()[header::CACHE_CONTROL]
        .to_str()
        .unwrap()
        .to_owned()
}

#[tokio::test]
async fn serves_names_with_double_dots() {
    let dir = tempdir().unwrap();
    write_tree(dir.path(), None, &["chunk..abc.js"]);
    let mgr = AssetManager::new(Some(dir.path().to_str().unwrap()), None);
    let resp = mgr.serve_static("/chunk..abc.js").await.expect("served");
    assert_eq!(resp.status(), StatusCode::OK);
}

#[tokio::test]
async fn rejects_parent_segments() {
    let dir = tempdir().unwrap();
    write_tree(dir.path(), None, &["secret", "root/b", "root/a/keep"]);
    let root = dir.path().join("root");
    let mgr = AssetManager::new(Some(root.to_str().unwrap()), None);
    assert!(mgr.serve_static("/b").await.is_some());
    for path in ["/../secret", "/a/../b", "/a\\..\\b"] {
        assert!(mgr.serve_static(path).await.is_none(), "{path}");
    }
}

#[tokio::test]
async fn manifest_marks_letter_only_hash_immutable() {
    for file in ["assets/index-AbCdEfGh.js", "assets/logo-QwErTyUi.svg"] {
        let policy = cache_control(Some(HASHED_MANIFEST), file).await;
        assert!(policy.contains("immutable"), "{file}: {policy}");
    }
}

#[tokio::test]
async fn manifest_marks_hash_with_separator_immutable() {
    for file in ["assets/index-B_x-9aQz.js", "assets/index-B_x-9aQz.css"] {
        let policy = cache_control(Some(HASHED_MANIFEST), file).await;
        assert!(policy.contains("immutable"), "{file}: {policy}");
    }
    let unlisted = cache_control(Some(HASHED_MANIFEST), "app.a1b2c3d4.js").await;
    assert!(!unlisted.contains("immutable"), "{unlisted}");
}

#[tokio::test]
async fn heuristic_keeps_digit_rule_without_manifest() {
    for (file, immutable) in [("jquery.plugin.js", false), ("app.a1b2c3d4.js", true)] {
        let policy = cache_control(None, file).await;
        assert_eq!(policy.contains("immutable"), immutable, "{file}: {policy}");
    }
}

#[tokio::test]
async fn preload_links_are_built_once_and_deduplicated() {
    let manifest: Manifest = serde_json::from_str(
        r#"{
            "index.html": {
                "file": "assets/index-a1.js",
                "imports": ["_vendor.js", "_router.js"],
                "css": ["assets/index-a1.css"]
            },
            "_vendor.js": {"file": "assets/vendor-b2.js", "imports": ["_router.js"]},
            "_router.js": {
                "file": "assets/router-c3.js",
                "imports": ["_vendor.js", "index.html"],
                "css": ["assets/index-a1.css", "assets/router-c3.css"]
            }
        }"#,
    )
    .unwrap();
    let mut links: Vec<String> = preload_links(&manifest)
        .iter()
        .map(|value| value.to_str().unwrap().to_owned())
        .collect();
    assert_eq!(
        links[0],
        "</assets/index-a1.js>; rel=modulepreload; as=script"
    );
    links.sort();
    assert_eq!(
        links,
        [
            "</assets/index-a1.css>; rel=preload; as=style",
            "</assets/index-a1.js>; rel=modulepreload; as=script",
            "</assets/router-c3.css>; rel=preload; as=style",
            "</assets/router-c3.js>; rel=modulepreload; as=script",
            "</assets/vendor-b2.js>; rel=modulepreload; as=script",
        ]
    );

    let cors_manifest: Manifest = serde_json::from_str(
        r#"{
            "index.html": {
                "file": "assets/index-a1.js",
                "integrity": "sha384-entry",
                "css": ["assets/index-a1.css"]
            },
            "assets/index-a1.css": {
                "file": "assets/index-a1.css",
                "crossorigin": "anonymous"
            }
        }"#,
    )
    .unwrap();
    let mut cors_links: Vec<String> = preload_links(&cors_manifest)
        .iter()
        .map(|value| value.to_str().unwrap().to_owned())
        .collect();
    cors_links.sort();
    assert_eq!(
        cors_links,
        [
            "</assets/index-a1.css>; rel=preload; as=style; crossorigin=anonymous",
            "</assets/index-a1.js>; rel=modulepreload; as=script; crossorigin=anonymous",
        ]
    );

    let dir = tempdir().unwrap();
    write_tree(
        dir.path(),
        Some(
            &serde_json::to_string(&serde_json::json!({
                "index.html": {"file": "assets/index-a1.js", "css": ["assets/index-a1.css"]}
            }))
            .unwrap(),
        ),
        &["index.html", "assets/index-a1.js"],
    );
    let mgr = AssetManager::new(Some(dir.path().to_str().unwrap()), None);
    for (path, expected) in [("/", 2), ("/dashboard", 2), ("/assets/index-a1.js", 0)] {
        let resp = mgr.serve_static(path).await.expect("served");
        assert_eq!(
            resp.headers().get_all(header::LINK).iter().count(),
            expected,
            "{path}"
        );
    }
}

#[cfg(unix)]
#[tokio::test]
async fn confined_symlink_escape_is_refused() {
    let dir = tempdir().unwrap();
    write_tree(dir.path(), None, &["secret.txt", "root/inside.txt"]);
    let root = dir.path().join("root");
    std::os::unix::fs::symlink(dir.path().join("secret.txt"), root.join("leak.txt")).unwrap();
    std::os::unix::fs::symlink(root.join("inside.txt"), root.join("alias.txt")).unwrap();
    let mgr = AssetManager::new(Some(root.to_str().unwrap()), None);
    let headers = HeaderMap::new();
    for (path, confine, served) in [
        ("/leak.txt", true, false),
        ("/alias.txt", true, true),
        ("/inside.txt", true, true),
        ("/leak.txt", false, true),
    ] {
        let asset = mgr
            .serve_static_representation(path, &headers, false, confine, false)
            .await;
        assert_eq!(asset.is_some(), served, "{path} confine={confine}");
    }
}

#[tokio::test]
async fn confined_root_created_after_startup_is_served() {
    let dir = tempdir().unwrap();
    let root = dir.path().join("late");
    let mgr = AssetManager::new(Some(root.to_str().unwrap()), None);
    let headers = HeaderMap::new();
    assert!(
        mgr.serve_static_representation("/app.js", &headers, false, true, false)
            .await
            .is_none()
    );
    assert!(mgr.canonical_root.get().is_none());

    write_tree(&root, None, &["app.js"]);
    let asset = mgr
        .serve_static_representation("/app.js", &headers, false, true, false)
        .await
        .expect("served once the directory exists");
    assert_eq!(asset.response.status(), StatusCode::OK);
    assert_eq!(
        mgr.canonical_root.get(),
        Some(&Some(fs::canonicalize(&root).unwrap()))
    );
}

fn manager(root: &Path, directory_mode: AssetDirectoryMode) -> AssetManager {
    AssetManager::with_config(
        Some(root.to_str().unwrap()),
        None,
        StaticAssetServeConfig {
            directory_mode,
            ..StaticAssetServeConfig::default()
        },
    )
}

async fn request(
    mgr: &AssetManager,
    path: &str,
    headers: &[(HeaderName, &str)],
    head_only: bool,
) -> Option<StaticAssetResponse> {
    let mut map = HeaderMap::new();
    for (name, value) in headers {
        map.insert(name.clone(), HeaderValue::from_str(value).unwrap());
    }
    mgr.serve_static_representation(path, &map, true, true, head_only)
        .await
}

fn header_text(asset: &StaticAssetResponse, name: HeaderName) -> Option<String> {
    asset
        .response
        .headers()
        .get(name)
        .map(|value| value.to_str().unwrap().to_owned())
}

fn body_bytes(asset: &StaticAssetResponse) -> Bytes {
    match asset.response.body() {
        AssetBody::Bytes(bytes) => bytes.clone(),
        AssetBody::Empty => Bytes::new(),
        AssetBody::File { .. } => panic!("expected an in-memory body"),
    }
}

fn hashed_tree(root: &Path, files: &[(&str, usize)]) {
    let manifest: serde_json::Map<String, serde_json::Value> = files
        .iter()
        .map(|(file, _)| ((*file).to_owned(), serde_json::json!({ "file": file })))
        .collect();
    write_tree(
        root,
        Some(&serde_json::Value::Object(manifest).to_string()),
        &[],
    );
    for (file, len) in files {
        let path = root.join(file);
        fs::create_dir_all(path.parent().unwrap()).unwrap();
        fs::write(path, vec![b'x'; *len]).unwrap();
    }
}

#[tokio::test]
async fn indexed_mode_answers_conditionals_from_memory() {
    let dir = tempdir().unwrap();
    write_tree(dir.path(), None, &["app.js"]);
    let mgr = manager(dir.path(), AssetDirectoryMode::Indexed);
    assert!(mgr.is_indexed());
    let first = request(&mgr, "/app.js", &[], false).await.unwrap();
    let etag = header_text(&first, header::ETAG).unwrap();
    fs::rename(dir.path().join("app.js"), dir.path().join("moved.js")).unwrap();
    let revalidated = request(&mgr, "/app.js", &[(header::IF_NONE_MATCH, &etag)], false)
        .await
        .unwrap();
    assert_eq!(revalidated.response.status(), StatusCode::NOT_MODIFIED);
    assert_eq!(header_text(&revalidated, header::ETAG), Some(etag));
}

#[tokio::test]
async fn indexed_mode_misses_without_filesystem() {
    let dir = tempdir().unwrap();
    write_tree(dir.path(), None, &["app.js"]);
    let indexed = manager(dir.path(), AssetDirectoryMode::Indexed);
    let live = manager(dir.path(), AssetDirectoryMode::Live);
    write_tree(dir.path(), None, &["late.js"]);
    assert!(request(&indexed, "/late.js", &[], false).await.is_none());
    assert!(request(&live, "/late.js", &[], false).await.is_some());
}

#[tokio::test]
async fn indexed_when_manifest_stays_live_without_manifest() {
    let dir = tempdir().unwrap();
    write_tree(dir.path(), None, &["upload.txt"]);
    let mgr = manager(dir.path(), AssetDirectoryMode::IndexedWhenManifest);
    assert!(!mgr.is_indexed());
    write_tree(dir.path(), None, &["later.txt"]);
    assert!(request(&mgr, "/later.txt", &[], false).await.is_some());

    let built = tempdir().unwrap();
    write_tree(built.path(), Some(HASHED_MANIFEST), &["index.html"]);
    assert!(manager(built.path(), AssetDirectoryMode::IndexedWhenManifest).is_indexed());
}

#[tokio::test]
async fn indexed_entry_refreshes_after_in_place_replace() {
    let dir = tempdir().unwrap();
    fs::write(dir.path().join("app.js"), "one").unwrap();
    let mgr = manager(dir.path(), AssetDirectoryMode::Indexed);
    let first = request(&mgr, "/app.js", &[], false).await.unwrap();
    let old_etag = header_text(&first, header::ETAG).unwrap();
    assert_eq!(body_bytes(&first), "one");

    fs::write(dir.path().join("app.js"), "replaced body").unwrap();
    let second = request(&mgr, "/app.js", &[], false).await.unwrap();
    let new_etag = header_text(&second, header::ETAG).unwrap();
    assert_eq!(body_bytes(&second), "replaced body");
    assert_eq!(header_text(&second, header::CONTENT_LENGTH).unwrap(), "13");
    assert_ne!(new_etag, old_etag);
    let revalidated = request(
        &mgr,
        "/app.js",
        &[(header::IF_NONE_MATCH, &new_etag)],
        false,
    )
    .await
    .unwrap();
    assert_eq!(revalidated.response.status(), StatusCode::NOT_MODIFIED);
}

#[tokio::test]
async fn indexed_sidecar_negotiation() {
    let dir = tempdir().unwrap();
    fs::write(dir.path().join("app.js"), "identity").unwrap();
    for (suffix, body) in [
        ("zst", "zstd body"),
        ("br", "brotli body"),
        ("gz", "gzip body"),
    ] {
        fs::write(dir.path().join(format!("app.js.{suffix}")), body).unwrap();
    }
    let indexed = manager(dir.path(), AssetDirectoryMode::Indexed);
    let live = manager(dir.path(), AssetDirectoryMode::Live);
    for (accept, expected) in [
        ("br", Some("br")),
        ("gzip", Some("gzip")),
        ("zstd", Some("zstd")),
        ("", None),
        ("identity", None),
        ("br;q=0, gzip", Some("gzip")),
        ("gzip, br, zstd", Some("zstd")),
        ("br;q=0.5, gzip;q=0.9", Some("gzip")),
        ("zstd;q=0, br;q=0.8, gzip", Some("gzip")),
        ("x-gzip", Some("gzip")),
        ("zstd;q=0, *", Some("br")),
        ("*;q=0", None),
        ("gzip;q=1.5", None),
    ] {
        let mut seen = Vec::new();
        for mgr in [&indexed, &live] {
            let asset = request(mgr, "/app.js", &[(header::ACCEPT_ENCODING, accept)], false)
                .await
                .unwrap();
            assert_eq!(
                header_text(&asset, header::CONTENT_ENCODING).as_deref(),
                expected,
                "{accept:?}"
            );
            seen.push((
                body_bytes(&asset),
                header_text(&asset, header::ETAG),
                header_text(&asset, header::CONTENT_LENGTH),
            ));
        }
        assert_eq!(seen[0], seen[1], "{accept:?}");
    }
}

#[tokio::test]
async fn partial_sidecar_fallback_respects_qvalue_ranking() {
    let dir = tempdir().unwrap();
    fs::write(dir.path().join("app.js"), "identity").unwrap();
    fs::write(dir.path().join("app.js.gz"), "gzip body").unwrap();
    let indexed = manager(dir.path(), AssetDirectoryMode::Indexed);
    let live = manager(dir.path(), AssetDirectoryMode::Live);
    let mut seen = Vec::new();
    for mgr in [&indexed, &live] {
        let asset = request(
            mgr,
            "/app.js",
            &[(header::ACCEPT_ENCODING, "zstd;q=1.0, br;q=0.8, gzip;q=0.2")],
            false,
        )
        .await
        .unwrap();
        assert_eq!(
            header_text(&asset, header::CONTENT_ENCODING).as_deref(),
            Some("gzip")
        );
        seen.push((
            body_bytes(&asset),
            header_text(&asset, header::ETAG),
            header_text(&asset, header::CONTENT_LENGTH),
        ));
    }
    assert_eq!(seen[0], seen[1]);
}

#[cfg(unix)]
#[tokio::test]
async fn indexed_symlink_escape_is_absent() {
    let dir = tempdir().unwrap();
    write_tree(dir.path(), None, &["secret.txt", "root/inside.txt"]);
    let root = dir.path().join("root");
    std::os::unix::fs::symlink(dir.path().join("secret.txt"), root.join("leak.txt")).unwrap();
    std::os::unix::fs::symlink(root.join("inside.txt"), root.join("alias.txt")).unwrap();
    let mgr = manager(&root, AssetDirectoryMode::Indexed);
    assert!(request(&mgr, "/leak.txt", &[], false).await.is_none());
    assert!(request(&mgr, "/alias.txt", &[], false).await.is_some());
    assert!(request(&mgr, "/inside.txt", &[], false).await.is_some());
}

#[tokio::test]
async fn index_limit_keeps_manager_live() {
    let dir = tempdir().unwrap();
    write_tree(dir.path(), None, &["a.js", "b.js", "nested/c.js"]);
    let config = StaticAssetServeConfig {
        directory_mode: AssetDirectoryMode::Indexed,
        ..StaticAssetServeConfig::default()
    };
    let root = dir.path().to_str().unwrap();
    assert!(!AssetManager::build(Some(root), None, config.clone(), 2).is_indexed());
    let indexed = AssetManager::build(Some(root), None, config, 3);
    assert!(indexed.is_indexed());
    assert!(
        request(&indexed, "/nested/c.js", &[], false)
            .await
            .is_some()
    );
}

#[tokio::test]
async fn spa_index_carries_precomputed_links() {
    let dir = tempdir().unwrap();
    write_tree(
        dir.path(),
        Some(r#"{"index.html":{"file":"assets/index-a1.js","css":["assets/index-a1.css"]}}"#),
        &["index.html", "assets/index-a1.js"],
    );
    let mgr = manager(dir.path(), AssetDirectoryMode::Indexed);
    for (path, links) in [("/", 2), ("/dashboard", 2), ("/assets/index-a1.js", 0)] {
        let asset = request(&mgr, path, &[], false).await.unwrap();
        assert_eq!(
            asset
                .response
                .headers()
                .get_all(header::LINK)
                .iter()
                .count(),
            links,
            "{path}"
        );
    }
    let cached = mgr.index.as_ref().unwrap().spa_index.as_ref().unwrap();
    assert!(cached.is_index && !cached.cacheable);
}

#[tokio::test]
async fn head_request_opens_no_file() {
    let dir = tempdir().unwrap();
    fs::write(dir.path().join("module.wasm"), vec![1u8; 4096]).unwrap();
    let mgr = manager(dir.path(), AssetDirectoryMode::Indexed);
    fs::remove_file(dir.path().join("module.wasm")).unwrap();
    let head = request(&mgr, "/module.wasm", &[], true).await.unwrap();
    assert_eq!(head.response.status(), StatusCode::OK);
    assert_eq!(header_text(&head, header::CONTENT_LENGTH).unwrap(), "4096");
    assert!(matches!(head.response.body(), AssetBody::Empty));
    assert!(request(&mgr, "/module.wasm", &[], false).await.is_none());
}

#[tokio::test]
async fn fingerprinted_body_is_cached_once() {
    let dir = tempdir().unwrap();
    hashed_tree(dir.path(), &[("assets/app-a1.js", 2048)]);
    let mgr = manager(dir.path(), AssetDirectoryMode::Indexed);
    let index = mgr.index.as_ref().unwrap();
    let budget = index.cache_remaining.load(Ordering::Acquire);
    let first = body_bytes(
        &request(&mgr, "/assets/app-a1.js", &[], false)
            .await
            .unwrap(),
    );
    let second = body_bytes(
        &request(&mgr, "/assets/app-a1.js", &[], false)
            .await
            .unwrap(),
    );
    assert_eq!(first.as_ptr(), second.as_ptr());
    assert_eq!(index.cache_remaining.load(Ordering::Acquire), budget - 2048);
}

#[tokio::test]
async fn budget_limits_cached_bytes() {
    let dir = tempdir().unwrap();
    hashed_tree(
        dir.path(),
        &[("assets/a-a1.js", 3000), ("assets/b-b2.js", 3000)],
    );
    let mgr = AssetManager::with_config(
        Some(dir.path().to_str().unwrap()),
        None,
        StaticAssetServeConfig {
            directory_mode: AssetDirectoryMode::Indexed,
            body_cache_bytes: 4000,
            ..StaticAssetServeConfig::default()
        },
    );
    for path in ["/assets/a-a1.js", "/assets/b-b2.js"] {
        let asset = request(&mgr, path, &[], false).await.unwrap();
        assert_eq!(body_bytes(&asset).len(), 3000);
    }
    let index = mgr.index.as_ref().unwrap();
    assert!(index.get("assets/a-a1.js").unwrap().body.get().is_some());
    assert!(index.get("assets/b-b2.js").unwrap().body.get().is_none());
    assert_eq!(index.cache_remaining.load(Ordering::Acquire), 1000);
}

#[tokio::test]
async fn large_body_streams_in_frames() {
    use http_body_util::BodyExt;

    let dir = tempdir().unwrap();
    let payload: Vec<u8> = (0..1024 * 1024).map(|index| (index % 253) as u8).collect();
    fs::write(dir.path().join("module.wasm"), &payload).unwrap();
    let mgr = manager(dir.path(), AssetDirectoryMode::Indexed);
    let asset = request(&mgr, "/module.wasm", &[], false).await.unwrap();
    let AssetBody::File { file, start, len } = asset.response.into_body() else {
        panic!("expected a streamed body");
    };
    assert_eq!((start, len), (0, payload.len() as u64));
    let mut body = stream_file(file, start, len);
    let mut collected = Vec::new();
    while let Some(frame) = body.frame().await {
        let data = frame.unwrap().into_data().unwrap();
        assert!(data.len() <= STREAM_FRAME_BYTES);
        collected.extend_from_slice(&data);
    }
    assert_eq!(collected, payload);
}

#[tokio::test]
async fn stalled_stream_resumes_after_reader_returns() {
    use http_body_util::BodyExt;

    let dir = tempdir().unwrap();
    let payload: Vec<u8> = (0..1024 * 1024).map(|index| (index % 251) as u8).collect();
    let path = dir.path().join("module.wasm");
    fs::write(&path, &payload).unwrap();
    let file = fs::File::open(&path).unwrap();
    let mut body = stream_file(file, 0, payload.len() as u64);
    let mut collected = Vec::new();
    let first = body.frame().await.unwrap().unwrap().into_data().unwrap();
    collected.extend_from_slice(&first);
    tokio::time::sleep(STREAM_STALL_WAIT * 5).await;
    while let Some(frame) = body.frame().await {
        collected.extend_from_slice(&frame.unwrap().into_data().unwrap());
    }
    assert_eq!(collected, payload);
}

#[tokio::test]
async fn large_range_streams_from_offset() {
    let dir = tempdir().unwrap();
    fs::write(dir.path().join("video.mp4"), vec![3u8; 1024 * 1024]).unwrap();
    let mgr = manager(dir.path(), AssetDirectoryMode::Indexed);
    let large = request(&mgr, "/video.mp4", &[(header::RANGE, "bytes=1000-")], false)
        .await
        .unwrap();
    assert_eq!(large.response.status(), StatusCode::PARTIAL_CONTENT);
    assert_eq!(
        header_text(&large, header::CONTENT_RANGE).unwrap(),
        "bytes 1000-1048575/1048576"
    );
    assert!(matches!(
        large.response.body(),
        AssetBody::File {
            start: 1000,
            len: 1_047_576,
            ..
        }
    ));
    let small = request(
        &mgr,
        "/video.mp4",
        &[(header::RANGE, "bytes=0-1023")],
        false,
    )
    .await
    .unwrap();
    assert_eq!(body_bytes(&small).len(), 1024);
    assert_eq!(header_text(&small, header::CONTENT_LENGTH).unwrap(), "1024");
}

#[tokio::test]
async fn cached_body_is_dropped_after_in_place_replace() {
    let dir = tempdir().unwrap();
    hashed_tree(dir.path(), &[("assets/app-a1.js", 100)]);
    let mgr = manager(dir.path(), AssetDirectoryMode::Indexed);
    let cached = body_bytes(
        &request(&mgr, "/assets/app-a1.js", &[], false)
            .await
            .unwrap(),
    );
    assert_eq!(cached.len(), 100);
    fs::write(dir.path().join("assets/app-a1.js"), vec![b'y'; 60]).unwrap();
    let range = request(
        &mgr,
        "/assets/app-a1.js",
        &[(header::RANGE, "bytes=0-9")],
        false,
    )
    .await
    .unwrap();
    assert_eq!(body_bytes(&range), vec![b'y'; 10]);
    let fresh = body_bytes(
        &request(&mgr, "/assets/app-a1.js", &[], false)
            .await
            .unwrap(),
    );
    assert_eq!(fresh, vec![b'y'; 60]);
}

#[test]
fn index_build_on_bench_fixture_records_startup_cost() {
    let dir = tempdir().unwrap();
    hashed_tree(dir.path(), &[("assets/index-a1b2c3d4.js", 20 * 1024)]);
    write_tree(
        dir.path(),
        None,
        &[
            "index.html",
            "assets/index-a1b2c3d4.js.br",
            "assets/index-a1b2c3d4.js.gz",
        ],
    );
    fs::write(dir.path().join("module.wasm"), vec![0u8; 4 * 1024 * 1024]).unwrap();
    let started = std::time::Instant::now();
    let mgr = manager(dir.path(), AssetDirectoryMode::Indexed);
    let elapsed = started.elapsed();
    eprintln!("asset index build: {elapsed:?}");
    let index = mgr.index.as_ref().unwrap();
    assert_eq!(
        index
            .get("assets/index-a1b2c3d4.js")
            .unwrap()
            .sidecars
            .len(),
        2
    );
    assert!(index.get(".vite/manifest.json").is_none());
}

#[test]
fn isolation_headers_use_constants() {
    let policy = CrossOriginIsolationPolicy {
        mode: CrossOriginIsolationMode::RequireCorp,
        frontend_prefix: "/site".into(),
        ..CrossOriginIsolationPolicy::default()
    };
    let corp = ("cross-origin-resource-policy", "same-origin");
    let coop = ("cross-origin-opener-policy", "same-origin");
    let coep = ("cross-origin-embedder-policy", "require-corp");
    let vary = ("vary", "Sec-Fetch-Dest");
    let cases = [
        (
            "/site/index.html",
            "text/html",
            None,
            vec![coep, coop, corp],
        ),
        (
            "/site/worker.js",
            "application/javascript",
            Some("worker"),
            vec![coep, corp, vary],
        ),
        (
            "/site/app.js",
            "application/javascript",
            Some("script"),
            vec![corp, vary],
        ),
    ];
    for (path, mime, dest, expected) in cases {
        let mut request = HeaderMap::new();
        if let Some(dest) = dest {
            request.insert("sec-fetch-dest", HeaderValue::from_static(dest));
        }
        let mut headers = HeaderMap::new();
        headers.insert(
            "cross-origin-opener-policy",
            HeaderValue::from_static("stale"),
        );
        headers.insert(
            "cross-origin-embedder-policy",
            HeaderValue::from_static("stale"),
        );
        policy.apply(path, mime, &request, StatusCode::OK, &mut headers);
        let mut actual: Vec<(&str, &str)> = headers
            .iter()
            .map(|(name, value)| (name.as_str(), value.to_str().unwrap()))
            .collect();
        actual.sort();
        assert_eq!(actual, expected, "{path}");
    }
}

#[test]
fn protected_build_metadata_blocks_windows_device_names() {
    for blocked in [
        "CON",
        "assets/nul.txt",
        "com1.js",
        "LPT9",
        "aux ",
        "COM\u{b9}.js",
        "lpt\u{b2}",
        "LPT\u{b3}.txt",
        "CONIN$",
        "conout$.log",
    ] {
        assert!(
            is_protected_build_metadata(blocked),
            "expected blocked: {blocked}"
        );
    }
    for allowed in [
        "com0.js",
        "com10.js",
        "console.js",
        "com\u{2074}.js",
        "conin.js",
        "CON\u{131}N$",
    ] {
        assert!(
            !is_protected_build_metadata(allowed),
            "expected allowed: {allowed}"
        );
    }
}

#[test]
fn protected_build_metadata_blocks_tauri_and_vertebra_and_allows_trailing_slash() {
    for blocked in [
        "tauri.conf.json",
        "TAURI.CONF.JSON",
        "sub/tauri.conf.json.gz",
        "sub/tauri.conf.json.br",
        ".vertebra",
        ".vertebra/foo.json",
        ".vertebra/foo.zst",
        "nested/.vertebra/bar",
        ".VERTEBRA/x",
        ".VERTEBRA/ownership.json",
        "a//b",
    ] {
        assert!(
            is_protected_build_metadata(blocked),
            "expected blocked: {blocked}"
        );
    }
    for allowed in ["assets/app-12345678.wasm", "/dashboard/", "dashboard/", "/"] {
        assert!(
            !is_protected_build_metadata(allowed),
            "expected allowed: {allowed}"
        );
    }
}

#[tokio::test]
async fn non_spa_manager_never_serves_index_html_on_root() {
    let dir = tempdir().unwrap();
    write_tree(
        dir.path(),
        Some(HASHED_MANIFEST),
        &["index.html", "assets/app-12345678.js"],
    );
    let headers = HeaderMap::new();
    for directory_mode in [AssetDirectoryMode::Live, AssetDirectoryMode::Indexed] {
        let mgr = AssetManager::with_config(
            Some(dir.path().to_str().unwrap()),
            None,
            StaticAssetServeConfig {
                spa_fallback: false,
                directory_mode,
                ..StaticAssetServeConfig::default()
            },
        );
        assert!(
            mgr.serve_static_representation("/", &headers, true, true, false)
                .await
                .is_none(),
            "root must return None when spa_fallback is false ({directory_mode:?})"
        );
        let asset = mgr
            .serve_static_representation("/assets/app-12345678.js", &headers, true, true, false)
            .await
            .expect("direct asset still served");
        assert_eq!(asset.response.status(), StatusCode::OK);
    }
}

#[tokio::test]
async fn indexed_select_borrows_cow_paths_and_serves_all_response_paths() {
    let dir = tempdir().unwrap();
    let small = "assets/app-12345678.js";
    let large = "large.bin";
    let large_len = (STREAM_THRESHOLD_BYTES as usize) + 128;
    hashed_tree(dir.path(), &[(small, 64)]);
    fs::write(dir.path().join(large), vec![b'z'; large_len]).unwrap();
    fs::write(dir.path().join(format!("{small}.br")), b"brotli-bytes").unwrap();
    fs::write(dir.path().join("tauri.conf.json"), b"{}").unwrap();
    fs::create_dir_all(dir.path().join(".vertebra")).unwrap();
    fs::write(dir.path().join(".vertebra/ownership.json"), b"{}").unwrap();

    let mgr = manager(dir.path(), AssetDirectoryMode::Indexed);
    let index = mgr.index.as_ref().expect("indexed mode builds index");

    let base_target = mgr
        .select_indexed(index, small, false, "", true)
        .expect("base indexed target");
    assert!(matches!(base_target.read_path, Cow::Borrowed(_)));
    assert_eq!(
        base_target.read_path.as_ref(),
        dir.path().canonicalize().unwrap().join(small)
    );

    let sidecar_target = mgr
        .select_indexed(index, small, false, "br, gzip", true)
        .expect("sidecar indexed target");
    assert!(matches!(sidecar_target.read_path, Cow::Borrowed(_)));
    assert_eq!(
        sidecar_target.read_path.as_ref(),
        dir.path()
            .canonicalize()
            .unwrap()
            .join(format!("{small}.br"))
    );
    assert_eq!(sidecar_target.encoding, Some("br"));

    let live_mgr = manager(dir.path(), AssetDirectoryMode::Live);
    let live_target = live_mgr
        .select_live(LiveResolveRequest {
            clean: small.to_owned(),
            allow_spa_fallback: false,
            confine: true,
            allow_dotfiles: false,
            accept_encoding: String::new(),
            want_sidecar: true,
            if_none_match: Vec::new(),
            range: None,
            head_only: false,
            inline_limit: STREAM_THRESHOLD_BYTES,
        })
        .await
        .expect("live target");
    assert!(live_target.opened.is_some());

    let first = request(&mgr, &format!("/{small}"), &[], false)
        .await
        .expect("initial 200");
    assert_eq!(first.response.status(), StatusCode::OK);
    assert_eq!(
        header_text(&first, header::CONTENT_TYPE).as_deref(),
        Some("application/javascript")
    );
    assert_eq!(
        header_text(&first, header::ACCEPT_RANGES).as_deref(),
        Some("bytes")
    );
    assert_eq!(
        header_text(&first, header::VARY).as_deref(),
        Some("Accept-Encoding")
    );
    assert_eq!(
        header_text(&first, header::CONTENT_LENGTH).as_deref(),
        Some("64")
    );
    let etag = header_text(&first, header::ETAG).expect("etag header");
    assert_eq!(body_bytes(&first).len(), 64);

    let cached = request(&mgr, &format!("/{small}"), &[], false)
        .await
        .expect("cached 200");
    assert_eq!(cached.response.status(), StatusCode::OK);
    assert_eq!(
        header_text(&cached, header::ETAG).as_deref(),
        Some(etag.as_str())
    );
    assert_eq!(body_bytes(&cached).len(), 64);

    let head = request(&mgr, &format!("/{small}"), &[], true)
        .await
        .expect("HEAD 200");
    assert_eq!(head.response.status(), StatusCode::OK);
    assert_eq!(
        header_text(&head, header::CONTENT_LENGTH).as_deref(),
        Some("64")
    );
    assert!(matches!(head.response.body(), AssetBody::Empty));

    let not_modified = request(
        &mgr,
        &format!("/{small}"),
        &[(header::IF_NONE_MATCH, &etag)],
        false,
    )
    .await
    .expect("304 response");
    assert_eq!(not_modified.response.status(), StatusCode::NOT_MODIFIED);
    assert_eq!(
        header_text(&not_modified, header::ETAG).as_deref(),
        Some(etag.as_str())
    );
    assert!(header_text(&not_modified, header::CACHE_CONTROL).is_some());
    assert_eq!(
        header_text(&not_modified, header::VARY).as_deref(),
        Some("Accept-Encoding")
    );
    assert!(matches!(not_modified.response.body(), AssetBody::Empty));

    let partial = request(
        &mgr,
        &format!("/{small}"),
        &[(header::RANGE, "bytes=0-9")],
        false,
    )
    .await
    .expect("206 range response");
    assert_eq!(partial.response.status(), StatusCode::PARTIAL_CONTENT);
    assert_eq!(
        header_text(&partial, header::CONTENT_RANGE).as_deref(),
        Some("bytes 0-9/64")
    );
    assert_eq!(
        header_text(&partial, header::CONTENT_LENGTH).as_deref(),
        Some("10")
    );
    assert_eq!(body_bytes(&partial).len(), 10);

    let streaming = request(&mgr, &format!("/{large}"), &[], false)
        .await
        .expect("streaming 200");
    assert_eq!(streaming.response.status(), StatusCode::OK);
    let expected_large_len = large_len.to_string();
    assert_eq!(
        header_text(&streaming, header::CONTENT_LENGTH).as_deref(),
        Some(expected_large_len.as_str())
    );
    match streaming.response.body() {
        AssetBody::File { file, start, len } => {
            assert_eq!(file.metadata().unwrap().len(), large_len as u64);
            assert_eq!((*start, *len), (0, large_len as u64));
        }
        _ => panic!("expected streaming AssetBody::File"),
    }
    assert_eq!(
        header_text(&streaming, header::X_CONTENT_TYPE_OPTIONS).as_deref(),
        Some("nosniff")
    );

    for blocked in ["/tauri.conf.json", "/.vertebra/ownership.json"] {
        let denied = request(&mgr, blocked, &[], false)
            .await
            .expect("protected metadata returns explicit 404");
        assert_eq!(denied.response.status(), StatusCode::NOT_FOUND);
    }
}

#[tokio::test]
async fn wasm_mime_and_precompressed_sidecars_negotiate_for_live_and_indexed_assets() {
    let dir = tempdir().unwrap();
    let wasm = b"\0asm\x01\x00\x00\x00";
    std::fs::write(dir.path().join("upper.WASM"), wasm).unwrap();
    std::fs::write(dir.path().join("mod.wasm"), wasm).unwrap();
    std::fs::write(dir.path().join("mod.wasm.gz"), b"gz").unwrap();
    std::fs::write(dir.path().join("mod.wasm.br"), b"br").unwrap();
    std::fs::write(dir.path().join("mod.wasm.zst"), b"zst").unwrap();

    for directory_mode in [AssetDirectoryMode::Live, AssetDirectoryMode::Indexed] {
        let mgr = AssetManager::with_config(
            Some(dir.path().to_str().unwrap()),
            None,
            StaticAssetServeConfig {
                directory_mode,
                precompressed: true,
                spa_fallback: false,
                ..StaticAssetServeConfig::default()
            },
        );
        let upper = request(&mgr, "/upper.WASM", &[], false).await.unwrap();
        assert_eq!(upper.mime, "application/wasm");
        assert_eq!(body_bytes(&upper).as_ref(), wasm);

        for (accept, expected_enc, expected_body) in [
            ("zstd, br, gzip", "zstd", b"zst".as_slice()),
            ("br, gzip", "br", b"br".as_slice()),
            ("gzip", "gzip", b"gz".as_slice()),
        ] {
            let resp = request(
                &mgr,
                "/mod.wasm",
                &[(header::ACCEPT_ENCODING, accept)],
                false,
            )
            .await
            .unwrap();
            assert_eq!(resp.mime, "application/wasm");
            assert_eq!(
                header_text(&resp, header::CONTENT_ENCODING).as_deref(),
                Some(expected_enc)
            );
            assert_eq!(body_bytes(&resp).as_ref(), expected_body);
        }
    }
    assert!(is_protected_build_metadata("SUB/MANIFEST.JSON.ZST"));
    assert!(is_protected_build_metadata("nested/TAURI.CONF.JSON.BR.GZ"));
}

#[cfg(unix)]
#[tokio::test]
async fn follow_symlinks_still_blocks_protected_build_metadata_on_canonical_path() {
    use std::os::unix::fs::symlink;

    let base = tempdir().unwrap();
    let root = base.path().join("root");
    let outside = base.path().join("outside");
    fs::create_dir(&root).unwrap();
    fs::create_dir(&outside).unwrap();
    let secret_manifest = outside.join("manifest.json");
    let ok_file = outside.join("public.txt");
    fs::write(&secret_manifest, br#"{"secret":true}"#).unwrap();
    fs::write(&ok_file, b"hello").unwrap();

    symlink(&secret_manifest, root.join("alias.json")).unwrap();
    symlink(&ok_file, root.join("ok.txt")).unwrap();

    let mgr = AssetManager::with_config(
        Some(root.to_str().unwrap()),
        None,
        StaticAssetServeConfig {
            directory_mode: AssetDirectoryMode::Live,
            spa_fallback: false,
            follow_symlinks: true,
            ..StaticAssetServeConfig::default()
        },
    );

    assert!(
        mgr.serve_static_representation("/alias.json", &HeaderMap::new(), false, false, false)
            .await
            .is_none(),
        "symlink targeting protected manifest.json outside root must be blocked"
    );
    let ok = mgr
        .serve_static_representation("/ok.txt", &HeaderMap::new(), false, false, false)
        .await
        .expect("non-protected symlink target should serve when follow_symlinks=true");
    assert_eq!(
        header_text(&ok, header::X_CONTENT_TYPE_OPTIONS).as_deref(),
        Some("nosniff")
    );
    assert_eq!(body_bytes(&ok).as_ref(), b"hello");
}

#[test]
fn canonical_path_protected_ignores_host_ancestors_above_root_and_external_dos_or_colon_dirs() {
    use super::index::is_canonical_path_protected;

    // Inside canonical_root: host ancestors named `con`, `dir:1`, or `.vertebra` must not block files.
    assert!(!is_canonical_path_protected(
        Path::new("/tmp/con/root/app.js"),
        Some(Path::new("/tmp/con/root")),
    ));
    assert!(!is_canonical_path_protected(
        Path::new("/tmp/build:1/root/app.js"),
        Some(Path::new("/tmp/build:1/root")),
    ));
    assert!(!is_canonical_path_protected(
        Path::new("/tmp/.vertebra/site/app.js"),
        Some(Path::new("/tmp/.vertebra/site")),
    ));
    assert!(is_canonical_path_protected(
        Path::new("/tmp/root/.vite/manifest.json"),
        Some(Path::new("/tmp/root")),
    ));
    assert!(is_canonical_path_protected(
        Path::new("/tmp/root/con/file.txt"),
        Some(Path::new("/tmp/root")),
    ));

    // Outside canonical_root (follow_symlinks=true): arbitrary host ancestors (`con`, `dir:1`) are allowed,
    // while protected metadata (`.vertebra`, `.vite/manifest.json`, `manifest.json`, `tauri.conf.json`) is blocked.
    assert!(!is_canonical_path_protected(
        Path::new("/tmp/con/public.txt"),
        Some(Path::new("/tmp/root")),
    ));
    assert!(!is_canonical_path_protected(
        Path::new("/tmp/build:1/public.txt"),
        Some(Path::new("/tmp/root")),
    ));
    assert!(is_canonical_path_protected(
        Path::new("/tmp/outside/.vertebra/importmap.json"),
        Some(Path::new("/tmp/root")),
    ));
    assert!(is_canonical_path_protected(
        Path::new("/tmp/outside/.vite/manifest.json.br"),
        Some(Path::new("/tmp/root")),
    ));
    assert!(is_canonical_path_protected(
        Path::new("/tmp/outside/tauri.conf.json.gz"),
        Some(Path::new("/tmp/root")),
    ));
}

#[cfg(unix)]
#[tokio::test]
async fn live_and_indexed_serve_files_under_host_ancestor_named_con_or_dot_vertebra() {
    let base = tempdir().unwrap();
    for ancestor in ["con", "build:1", ".vertebra"] {
        let root = base.path().join(ancestor).join("site");
        write_tree(&root, None, &["app.js"]);
        for directory_mode in [AssetDirectoryMode::Live, AssetDirectoryMode::Indexed] {
            let mgr = AssetManager::with_config(
                Some(root.to_str().unwrap()),
                None,
                StaticAssetServeConfig {
                    directory_mode,
                    spa_fallback: false,
                    ..StaticAssetServeConfig::default()
                },
            );
            let resp = request(&mgr, "/app.js", &[], false)
                .await
                .unwrap_or_else(|| panic!("ancestor={ancestor} mode={directory_mode:?}"));
            assert_eq!(resp.response.status(), StatusCode::OK);
        }
    }
}

#[tokio::test]
async fn allow_dotfiles_defaults_false_with_root_only_well_known_exemption() {
    let dir = tempdir().unwrap();
    write_tree(
        dir.path(),
        Some(HASHED_MANIFEST),
        &[
            "index.html",
            "public.txt",
            ".env",
            ".git/config",
            "sub/.env",
            ".well-known/acme-challenge/token",
            ".well-known/.secret",
            "foo/.well-known/bar",
        ],
    );

    for directory_mode in [AssetDirectoryMode::Live, AssetDirectoryMode::Indexed] {
        let default_mgr = AssetManager::with_config(
            Some(dir.path().to_str().unwrap()),
            None,
            StaticAssetServeConfig {
                directory_mode,
                spa_fallback: true,
                ..StaticAssetServeConfig::default()
            },
        );
        assert!(!default_mgr.config.allow_dotfiles);

        for blocked in [
            "/.env",
            "/.git/config",
            "/sub/.env",
            "/.well-known/.secret",
            "/foo/.well-known/bar",
        ] {
            assert!(
                request(&default_mgr, blocked, &[], false).await.is_none(),
                "dotfile {blocked} must be blocked without SPA fallback ({directory_mode:?})"
            );
        }

        let well_known = request(
            &default_mgr,
            "/.well-known/acme-challenge/token",
            &[],
            false,
        )
        .await
        .unwrap_or_else(|| panic!("root .well-known must be served ({directory_mode:?})"));
        assert_eq!(well_known.response.status(), StatusCode::OK);

        let allowed_mgr = AssetManager::with_config(
            Some(dir.path().to_str().unwrap()),
            None,
            StaticAssetServeConfig {
                directory_mode,
                spa_fallback: false,
                allow_dotfiles: true,
                ..StaticAssetServeConfig::default()
            },
        );
        for allowed in ["/.env", "/.git/config", "/sub/.env", "/foo/.well-known/bar"] {
            let resp = request(&allowed_mgr, allowed, &[], false)
                .await
                .unwrap_or_else(|| {
                    panic!("{allowed} must be served when allow_dotfiles=true ({directory_mode:?})")
                });
            assert_eq!(resp.response.status(), StatusCode::OK);
        }
        // Protected build metadata remains blocked even when allow_dotfiles=true.
        let manifest_resp = request(&allowed_mgr, "/.vite/manifest.json", &[], false)
            .await
            .expect("protected metadata returns explicit 404");
        assert_eq!(manifest_resp.response.status(), StatusCode::NOT_FOUND);
    }
}

#[cfg(unix)]
#[tokio::test]
async fn allow_dotfiles_blocks_symlinked_dotfiles_and_sidecars_without_tripping_on_dot_ancestor() {
    use std::os::unix::fs::symlink;

    let base = tempdir().unwrap();
    let dot_parent = base.path().join(".pytest");
    let root = dot_parent.join("root");
    let shared = dot_parent.join("shared");
    let repo_git = dot_parent.join("repo").join(".git");
    fs::create_dir_all(&root).unwrap();
    fs::create_dir_all(&shared).unwrap();
    fs::create_dir_all(&repo_git).unwrap();

    fs::write(root.join("app.js"), b"console.log(1);").unwrap();
    fs::write(root.join(".secret"), b"inside-secret").unwrap();
    fs::write(root.join(".secret.gz"), b"inside-secret-gz").unwrap();
    fs::write(shared.join("ok.txt"), b"shared-ok").unwrap();
    fs::write(repo_git.join("config"), b"[core]").unwrap();
    fs::write(dot_parent.join(".env"), b"SECRET=1").unwrap();

    symlink(root.join(".secret"), root.join("alias-inside.txt")).unwrap();
    symlink(root.join(".secret.gz"), root.join("app.js.gz")).unwrap();
    symlink(shared.join("ok.txt"), root.join("ext-ok.txt")).unwrap();
    symlink(repo_git.join("config"), root.join("ext-git.txt")).unwrap();
    symlink(dot_parent.join(".env"), root.join("ext-env.txt")).unwrap();

    // Indexed mode skips symlinks pointing to inside dotfiles and skips dotfile sidecars.
    let indexed = AssetManager::with_config(
        Some(root.to_str().unwrap()),
        None,
        StaticAssetServeConfig {
            directory_mode: AssetDirectoryMode::Indexed,
            spa_fallback: false,
            allow_dotfiles: false,
            ..StaticAssetServeConfig::default()
        },
    );
    assert!(
        request(&indexed, "/alias-inside.txt", &[], false)
            .await
            .is_none()
    );
    let indexed_app = request(
        &indexed,
        "/app.js",
        &[(header::ACCEPT_ENCODING, "gzip")],
        false,
    )
    .await
    .expect("app.js itself still served");
    assert_eq!(header_text(&indexed_app, header::CONTENT_ENCODING), None);

    // Live mode with follow_symlinks=true and allow_dotfiles=false:
    let live_blocked = AssetManager::with_config(
        Some(root.to_str().unwrap()),
        None,
        StaticAssetServeConfig {
            directory_mode: AssetDirectoryMode::Live,
            spa_fallback: false,
            follow_symlinks: true,
            allow_dotfiles: false,
            precompressed: true,
            ..StaticAssetServeConfig::default()
        },
    );
    let empty_hdrs = HeaderMap::new();
    let mut gzip_hdrs = HeaderMap::new();
    gzip_hdrs.insert(header::ACCEPT_ENCODING, HeaderValue::from_static("gzip"));

    assert!(
        live_blocked
            .serve_static_representation("/alias-inside.txt", &empty_hdrs, false, false, false)
            .await
            .is_none(),
        "symlink to inside dotfile must be blocked"
    );
    assert!(
        live_blocked
            .serve_static_representation("/ext-git.txt", &empty_hdrs, false, false, false)
            .await
            .is_none(),
        "external symlink traversing .git after common ancestor must be blocked"
    );
    assert!(
        live_blocked
            .serve_static_representation("/ext-env.txt", &empty_hdrs, false, false, false)
            .await
            .is_none(),
        "external symlink targeting .env after common ancestor must be blocked"
    );
    assert!(
        live_blocked
            .serve_static_representation("/app.js", &gzip_hdrs, false, false, false)
            .await
            .is_none(),
        "symlinked .gz sidecar targeting a dotfile must be blocked on live resolution"
    );

    // External symlink to non-dotfile under shared `.pytest` common ancestor must still work.
    let ext_ok = live_blocked
        .serve_static_representation("/ext-ok.txt", &empty_hdrs, false, false, false)
        .await
        .expect("external symlink under shared .pytest ancestor must not trip dotfile check");
    assert_eq!(body_bytes(&ext_ok).as_ref(), b"shared-ok");

    // With allow_dotfiles=true, symlinked dotfiles and sidecars are permitted.
    let live_allowed = AssetManager::with_config(
        Some(root.to_str().unwrap()),
        None,
        StaticAssetServeConfig {
            directory_mode: AssetDirectoryMode::Live,
            spa_fallback: false,
            follow_symlinks: true,
            allow_dotfiles: true,
            precompressed: true,
            ..StaticAssetServeConfig::default()
        },
    );
    let sidecar_ok = live_allowed
        .serve_static_representation("/app.js", &gzip_hdrs, false, false, false)
        .await
        .expect("sidecar targeting dotfile allowed when allow_dotfiles=true");
    assert_eq!(
        header_text(&sidecar_ok, header::CONTENT_ENCODING).as_deref(),
        Some("gzip")
    );
    assert_eq!(body_bytes(&sidecar_ok).as_ref(), b"inside-secret-gz");
}
