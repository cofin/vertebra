//! Unit tests for the native router.

use vertebra_http::routing::{RouteTable, Router, handler_id};

fn build_router(routes: &[(&str, &str)]) -> Router {
    let mut table = RouteTable::new();
    for (method, path) in routes {
        table.insert(method, path);
    }
    Router::from_table(table).unwrap()
}

#[test]
fn test_static_route() {
    let router = build_router(&[("GET", "/hello")]);
    let m = router.lookup("GET", "/hello").unwrap();
    assert_eq!(m.handler_id, handler_id("GET", "/hello"));
}

#[test]
fn test_parametric_route() {
    let router = build_router(&[("GET", "/users/:id")]);
    let m = router.lookup("GET", "/users/42").unwrap();
    assert_eq!(m.params.get("id"), Some("42"));
}

#[test]
fn test_method_not_matched() {
    let router = build_router(&[("GET", "/hello")]);
    assert!(router.lookup("POST", "/hello").is_err());
}

#[test]
fn test_unknown_path() {
    let router = build_router(&[("GET", "/hello")]);
    assert!(router.lookup("GET", "/world").is_err());
}

#[test]
fn test_handler_id_stability() {
    let id1 = handler_id("GET", "/api/v1/users");
    let id2 = handler_id("GET", "/api/v1/users");
    assert_eq!(id1, id2);
}

#[test]
fn test_handler_id_method_sensitivity() {
    let get_id = handler_id("GET", "/resource");
    let post_id = handler_id("POST", "/resource");
    assert_ne!(get_id, post_id);
}

#[test]
fn test_case_insensitive_method_lookup() {
    let router = build_router(&[("GET", "/hello")]);
    let m = router.lookup("get", "/hello").unwrap();
    assert_eq!(m.handler_id, handler_id("GET", "/hello"));
}

#[test]
fn test_multi_segment_param() {
    let router = build_router(&[("DELETE", "/orgs/:org/repos/:repo")]);
    let m = router.lookup("DELETE", "/orgs/acme/repos/widget").unwrap();
    assert_eq!(m.params.get("org"), Some("acme"));
    assert_eq!(m.params.get("repo"), Some("widget"));
}

#[test]
fn test_encoded_params_skip_mount_catch_alls() {
    use vertebra_core::transport::iter_raw_headers;

    let mut table = RouteTable::new();
    table.insert("GET", "/rest/{tenant}/tasks/{task_id}");
    table.insert_mount_prefix("/app");
    let router = Router::from_table(table).unwrap();

    let matched = router.lookup("GET", "/rest/red/tasks/t%2F1").unwrap();
    let encoded = matched.encoded_params();
    let decoded: Vec<(&[u8], &[u8])> = iter_raw_headers(&encoded).collect();
    assert_eq!(
        decoded,
        vec![
            (&b"tenant"[..], &b"red"[..]),
            (&b"task_id"[..], &b"t%2F1"[..])
        ]
    );
    assert!(
        router
            .lookup("GET", "/app/a/b")
            .unwrap()
            .encoded_params()
            .is_empty()
    );
    assert!(
        build_router(&[("GET", "/hello")])
            .lookup("GET", "/hello")
            .unwrap()
            .encoded_params()
            .is_empty()
    );
}

#[test]
fn test_mount_shadows_a_catch_all_at_its_prefix() {
    use vertebra_http::routing::mount_handler_id;

    let cases: &[(&str, &str, &str, bool)] = &[
        ("/admin", "/admin/{rest:path}", "/admin/users", false),
        ("/admin", "/admin/{rest:path}", "/admin", false),
        ("/admin", "/admin/{rest:path}", "/admin/", false),
        ("/admin/", "/admin/{tail:path}", "/admin/a/b", false),
        ("/admin", "/admin/*rest", "/admin/users", false),
        ("/", "/{rest:path}", "/users", false),
        ("/admin", "/{rest:path}", "/admin/users", false),
        ("/admin", "/{rest:path}", "/other/z", true),
        ("/admin", "/admin/static", "/admin/static", true),
        ("/admin", "/admin/static", "/admin/users", false),
        ("/admin", "/admin/x/{rest:path}", "/admin/x/y", true),
        ("/admin", "/admin/x/{rest:path}", "/admin/users", false),
        ("/admin", "/admin", "/admin", true),
    ];
    for &(prefix, parent, path, parent_wins) in cases {
        let mut table = RouteTable::new();
        table.insert("GET", parent);
        table.insert("POST", parent);
        table.insert_mount_prefix(prefix);
        let router = Router::from_table(table)
            .unwrap_or_else(|e| panic!("{parent} with mount {prefix}: {e}"));
        for method in ["GET", "POST"] {
            let expected = if parent_wins {
                handler_id(method, parent)
            } else {
                mount_handler_id(0)
            };
            assert_eq!(
                router.lookup(method, path).unwrap().handler_id,
                expected,
                "{method} {path} with {parent} and mount {prefix}"
            );
        }
    }
}

#[test]
fn test_first_mount_keeps_a_repeated_prefix() {
    use vertebra_http::routing::mount_handler_id;

    let mut table = RouteTable::new();
    table.insert_mount_prefix("/admin");
    table.insert_mount_prefix("/admin/");
    let router = Router::from_table(table).unwrap();
    for path in ["/admin", "/admin/", "/admin/users"] {
        assert_eq!(
            router.lookup("GET", path).unwrap().handler_id,
            mount_handler_id(0),
            "{path}"
        );
    }
}

#[derive(Debug, PartialEq)]
enum Outcome {
    Handler(u64),
    NotFound,
    NotAllowed(Vec<String>),
}

fn parent(method: &str, path: &str) -> Outcome {
    Outcome::Handler(handler_id(method, path))
}

fn mount(index: usize) -> Outcome {
    Outcome::Handler(vertebra_http::routing::mount_handler_id(index))
}

fn not_allowed(methods: &[&str]) -> Outcome {
    Outcome::NotAllowed(methods.iter().map(|m| (*m).to_owned()).collect())
}

fn compile(routes: &[(&str, &str)], mounts: &[&str]) -> Router {
    let mut table = RouteTable::new();
    for (method, path) in routes {
        table.insert(method, path);
    }
    for prefix in mounts {
        table.insert_mount_prefix(prefix);
    }
    Router::from_table(table)
        .unwrap_or_else(|e| panic!("routes {routes:?} with mounts {mounts:?}: {e}"))
}

fn outcome(router: &Router, method: &str, path: &str) -> Outcome {
    use vertebra_http::routing::{RouteResolution, RouterError};

    let by_str = match router.lookup(method, path) {
        Ok(matched) => Outcome::Handler(matched.handler_id),
        Err(RouterError::NotFound { .. }) => Outcome::NotFound,
        Err(RouterError::MethodNotAllowed { allowed, .. }) => Outcome::NotAllowed(allowed),
    };
    let parsed = http::Method::from_bytes(method.as_bytes()).unwrap();
    let by_method = match router.resolve_method(&parsed, path) {
        RouteResolution::Matched(matched) => Outcome::Handler(matched.handler_id),
        RouteResolution::NotFound => Outcome::NotFound,
        RouteResolution::MethodNotAllowed(allowed) => Outcome::NotAllowed(allowed),
    };
    assert_eq!(
        by_str, by_method,
        "{method} {path}: lookup and resolve_method disagree"
    );
    by_str
}

fn assert_routes(router: &Router, cases: &[(&str, &str, Outcome)]) {
    for (method, path, expected) in cases {
        assert_eq!(&outcome(router, method, path), expected, "{method} {path}");
    }
}

#[test]
fn test_parent_keeps_its_methods_at_the_mount_prefix() {
    let router = compile(&[("GET", "/admin")], &["/admin"]);
    assert_routes(
        &router,
        &[
            ("GET", "/admin", parent("GET", "/admin")),
            ("GET", "/admin/", parent("GET", "/admin")),
            ("POST", "/admin", mount(0)),
            ("POST", "/admin/", mount(0)),
            ("HEAD", "/admin", mount(0)),
            ("HEAD", "/admin/", mount(0)),
            ("OPTIONS", "/admin/", mount(0)),
            ("GET", "/admin/users", mount(0)),
            ("GET", "/administrator", Outcome::NotFound),
            ("TRACE", "/admin/", mount(0)),
            ("PURGE", "/admin", mount(0)),
        ],
    );
}

#[test]
fn test_mount_alone_serves_its_prefix_with_a_trailing_slash() {
    let router = compile(&[], &["/admin"]);
    assert_routes(
        &router,
        &[
            ("GET", "/admin", mount(0)),
            ("GET", "/admin/", mount(0)),
            ("GET", "/admin/a/b", mount(0)),
            ("GET", "/adminx", Outcome::NotFound),
        ],
    );
}

#[test]
fn test_parent_parameter_routes_sit_beside_a_mount() {
    let router = compile(
        &[("GET", "/admin/{id}"), ("GET", "/admin/{id}/edit")],
        &["/admin"],
    );
    assert_routes(
        &router,
        &[
            ("GET", "/admin/5", parent("GET", "/admin/{id}")),
            ("GET", "/admin/5/", parent("GET", "/admin/{id}")),
            ("GET", "/admin/5/edit", parent("GET", "/admin/{id}/edit")),
            ("GET", "/admin/5/edit/", parent("GET", "/admin/{id}/edit")),
            ("GET", "/admin/5/x", mount(0)),
            ("GET", "/admin", mount(0)),
            ("GET", "/admin/", mount(0)),
            ("POST", "/admin/5", mount(0)),
            ("HEAD", "/admin/5", mount(0)),
            ("TRACE", "/admin/5", mount(0)),
        ],
    );
    let matched = router.lookup("GET", "/admin/5/").unwrap();
    assert_eq!(matched.params.get("id"), Some("5"));
    assert!(
        router
            .lookup("POST", "/admin/5")
            .unwrap()
            .encoded_params()
            .is_empty()
    );
}

#[test]
fn test_parent_parameter_route_sits_beside_a_root_mount() {
    let router = compile(&[("GET", "/{slug}")], &["/"]);
    assert_routes(
        &router,
        &[
            ("GET", "/foo", parent("GET", "/{slug}")),
            ("GET", "/foo/", parent("GET", "/{slug}")),
            ("GET", "/", mount(0)),
            ("GET", "/a/b", mount(0)),
            ("POST", "/foo", mount(0)),
            ("HEAD", "/foo", mount(0)),
            ("TRACE", "/foo", mount(0)),
            ("CONNECT", "/foo", mount(0)),
        ],
    );
}

#[test]
fn test_longest_mount_prefix_wins() {
    let router = compile(&[("GET", "/a/{rest:path}")], &["/a", "/a/b"]);
    assert_routes(
        &router,
        &[
            ("GET", "/a", mount(0)),
            ("GET", "/a/", mount(0)),
            ("GET", "/a/bc", mount(0)),
            ("GET", "/a/b", mount(1)),
            ("GET", "/a/b/", mount(1)),
            ("GET", "/a/b/c", mount(1)),
            ("GET", "/ab", Outcome::NotFound),
        ],
    );
}

#[test]
fn test_root_catch_all_yields_to_a_mount() {
    let router = compile(
        &[
            ("GET", "/{rest:path}"),
            ("POST", "/{rest:path}"),
            ("GET", "/admin"),
        ],
        &["/admin"],
    );
    assert_routes(
        &router,
        &[
            ("GET", "/admin/x", mount(0)),
            ("POST", "/admin/x", mount(0)),
            ("GET", "/admin", parent("GET", "/admin")),
            ("GET", "/admin/", parent("GET", "/admin")),
            ("POST", "/admin/", mount(0)),
            ("GET", "/other", parent("GET", "/{rest:path}")),
            ("POST", "/other/", parent("POST", "/{rest:path}")),
            ("TRACE", "/other", not_allowed(&["GET", "POST"])),
        ],
    );
}

#[test]
fn test_deeper_parent_catch_all_beats_a_shallower_mount() {
    let router = compile(
        &[("GET", "/admin/{id}"), ("GET", "/admin/{id}/{rest:path}")],
        &["/admin"],
    );
    assert_routes(
        &router,
        &[
            (
                "GET",
                "/admin/5/q",
                parent("GET", "/admin/{id}/{rest:path}"),
            ),
            ("GET", "/admin/5", parent("GET", "/admin/{id}")),
            ("POST", "/admin/5/q", mount(0)),
        ],
    );
}

#[test]
fn test_mount_takes_every_method_its_parent_routes_do_not_serve() {
    let router = compile(&[("TRACE", "/admin/{id}")], &["/admin"]);
    assert_routes(
        &router,
        &[
            ("TRACE", "/admin/a", parent("TRACE", "/admin/{id}")),
            ("TRACE", "/admin/a/b", mount(0)),
            ("GET", "/admin/a", mount(0)),
            ("CONNECT", "/admin/a", mount(0)),
            ("PURGE", "/admin/a", mount(0)),
            ("PURGE", "/admin", mount(0)),
            ("TRACE", "/other", Outcome::NotFound),
            ("PURGE", "/other", Outcome::NotFound),
        ],
    );
}

#[test]
fn test_root_mount_skips_a_target_without_a_leading_slash() {
    let router = compile(&[], &["/"]);
    assert_routes(
        &router,
        &[
            ("CONNECT", "", Outcome::NotFound),
            ("CONNECT", "example.com:443", Outcome::NotFound),
            ("OPTIONS", "*", Outcome::NotFound),
            ("CONNECT", "/", mount(0)),
        ],
    );
}

#[test]
fn test_trailing_slashes_fold_onto_the_route_without_them() {
    let router = compile(
        &[
            ("GET", "/users"),
            ("GET", "/p/{x:int}"),
            ("GET", "/files/{rest:path}"),
            ("GET", "/files/readme"),
            ("POST", "/postonly"),
            ("GET", "/strict/"),
            ("GET", "/strict"),
            ("GET", "/onlyslash/"),
        ],
        &[],
    );
    assert_routes(
        &router,
        &[
            ("GET", "/users", parent("GET", "/users")),
            ("GET", "/users/", parent("GET", "/users")),
            ("GET", "/users//", parent("GET", "/users")),
            ("GET", "/users///", parent("GET", "/users")),
            ("GET", "/p/1/", parent("GET", "/p/{x:int}")),
            ("GET", "/p/1//", parent("GET", "/p/{x:int}")),
            ("GET", "/files/a/b/", parent("GET", "/files/{rest:path}")),
            ("GET", "/files/readme/", parent("GET", "/files/readme")),
            ("GET", "/files/", Outcome::NotFound),
            ("GET", "/files//", Outcome::NotFound),
            ("GET", "/", Outcome::NotFound),
            ("GET", "//", Outcome::NotFound),
            ("GET", "/nope/", Outcome::NotFound),
            ("POST", "/users/", not_allowed(&["GET"])),
            ("HEAD", "/users/", not_allowed(&["GET"])),
            ("GET", "/postonly/", not_allowed(&["POST"])),
            ("POST", "/postonly/", parent("POST", "/postonly")),
            ("POST", "/files/", Outcome::NotFound),
            ("GET", "/strict", parent("GET", "/strict")),
            ("GET", "/strict/", parent("GET", "/strict/")),
            ("GET", "/strict//", parent("GET", "/strict/")),
            ("GET", "/onlyslash", Outcome::NotFound),
            ("GET", "/onlyslash//", parent("GET", "/onlyslash/")),
            ("OPTIONS", "*", Outcome::NotFound),
        ],
    );
    let param = router.lookup("GET", "/p/7//").unwrap();
    assert_eq!(param.params.get("x"), Some("7"));
    let rest = router.lookup("GET", "/files/a/b//").unwrap();
    assert_eq!(rest.params.get("rest"), Some("a/b"));
    let exact_rest = router.lookup("GET", "/files/a/b").unwrap();
    assert_eq!(exact_rest.params.get("rest"), Some("a/b"));
}

#[test]
fn test_slashes_alone_fold_onto_the_root_route() {
    let router = compile(&[("GET", "/")], &[]);
    assert_routes(
        &router,
        &[
            ("GET", "/", parent("GET", "/")),
            ("GET", "//", parent("GET", "/")),
            ("GET", "///", parent("GET", "/")),
            ("POST", "//", not_allowed(&["GET"])),
        ],
    );
}

#[test]
fn test_trailing_slash_fold_keeps_mount_precedence() {
    let router = compile(
        &[
            ("GET", "/admin"),
            ("GET", "/{rest:path}"),
            ("GET", "/deep/{id}/{rest:path}"),
        ],
        &["/admin", "/deep"],
    );
    assert_routes(
        &router,
        &[
            ("GET", "/admin//", parent("GET", "/admin")),
            ("GET", "/admin/x/", mount(0)),
            ("POST", "/admin//", mount(0)),
            ("GET", "/other//", parent("GET", "/{rest:path}")),
            ("GET", "/deep/1/q/", parent("GET", "/deep/{id}/{rest:path}")),
            ("GET", "/deep/1/", mount(1)),
        ],
    );
    let rest = router.lookup("GET", "/other/a//").unwrap();
    assert_eq!(rest.params.get("rest"), Some("other/a"));
}

#[test]
fn test_parameterized_mount_prefixes_and_precedence() {
    use vertebra_core::transport::iter_raw_headers;
    use vertebra_http::routing::mount_handler_id;

    let mut table = RouteTable::new();
    table.insert("GET", "/tenants/{id:int}/page");
    table.insert_mount_prefix("/tenants/{tenant_id:int}");
    table.insert_mount_prefix("/tenants/admin");
    table.insert_mount_prefix("/orgs/{org}/teams/{team}");
    table.insert_mount_prefix("/");
    let router = Router::from_table(table).unwrap();

    assert_eq!(
        router.lookup("GET", "/tenants/42/page").unwrap().handler_id,
        handler_id("GET", "/tenants/{id:int}/page")
    );

    for path in ["/tenants/42", "/tenants/42/", "/tenants/42/orders"] {
        let matched = router.lookup("GET", path).unwrap();
        assert_eq!(matched.handler_id, mount_handler_id(0), "{path}");
        assert_eq!(matched.matched_prefix_len, Some(11), "{path}");
        assert_eq!(matched.params.get("tenant_id"), Some("42"), "{path}");
        let encoded = matched.encoded_params();
        assert_eq!(&encoded[..], b"\x09tenant_id\x02\x0042", "{path}");
        let decoded: Vec<(&[u8], &[u8])> = iter_raw_headers(&encoded).collect();
        assert_eq!(decoded, vec![(&b"tenant_id"[..], &b"42"[..])], "{path}");
    }

    assert_eq!(
        router
            .lookup("GET", "/tenants/abc/orders")
            .unwrap()
            .handler_id,
        mount_handler_id(3)
    );
    assert_eq!(
        router
            .lookup("GET", "/tenants/420extra")
            .unwrap()
            .handler_id,
        mount_handler_id(3)
    );

    let admin = router.lookup("GET", "/tenants/admin/dashboard").unwrap();
    assert_eq!(admin.handler_id, mount_handler_id(1));
    assert_eq!(admin.matched_prefix_len, Some("/tenants/admin".len()));
    assert!(admin.params.is_empty());

    let nested = router
        .lookup("GET", "/orgs/acme/teams/core/members")
        .unwrap();
    assert_eq!(nested.handler_id, mount_handler_id(2));
    assert_eq!(
        nested.matched_prefix_len,
        Some("/orgs/acme/teams/core".len())
    );
    assert_eq!(nested.params.get("org"), Some("acme"));
    assert_eq!(nested.params.get("team"), Some("core"));

    let mut no_root = RouteTable::new();
    no_root.insert_mount_prefix("/tenants/{tenant_id:int}");
    let no_root_router = Router::from_table(no_root).unwrap();
    assert_routes(
        &no_root_router,
        &[
            ("GET", "/tenants/abc/orders", Outcome::NotFound),
            ("GET", "/tenants/420extra", Outcome::NotFound),
        ],
    );
}

#[test]
fn test_invalid_mount_prefix_syntax_is_rejected() {
    for invalid in ["/t/{}", "/t/{id", "/t/id}", "/t/{id:}", "/t/{id:bad type}"] {
        let mut table = RouteTable::new();
        table.insert_mount_prefix(invalid);
        assert!(
            Router::from_table(table).is_err(),
            "expected invalid mount prefix {invalid:?} to fail"
        );
    }
}

#[test]
fn test_path_normalization_and_owned_params_via_http_routing() {
    use std::borrow::Cow;
    use vertebra_core::transport::iter_raw_headers;
    use vertebra_http::routing::{
        MatchedParams, collapse_repeated_slashes, normalize_request_path,
    };

    assert_eq!(normalize_request_path(""), "/");
    assert_eq!(normalize_request_path("///"), "/");
    assert_eq!(normalize_request_path("/users//42/"), "/users/42");
    assert!(matches!(
        normalize_request_path("/users/42"),
        Cow::Borrowed("/users/42")
    ));
    assert_eq!(collapse_repeated_slashes("/a//b/"), "/a/b/");

    let router = compile(&[("GET", "/strict/"), ("GET", "/users/{id}")], &[]);
    assert_routes(
        &router,
        &[
            ("GET", "/strict/", parent("GET", "/strict/")),
            ("GET", "/strict//", parent("GET", "/strict/")),
            ("GET", "/strict", Outcome::NotFound),
            ("GET", "/users/42", parent("GET", "/users/{id}")),
            ("GET", "/users/42/", parent("GET", "/users/{id}")),
            ("GET", "/users//42/", parent("GET", "/users/{id}")),
        ],
    );

    let m = router.lookup("GET", "/users//42/").unwrap();
    assert!(matches!(m.params, MatchedParams::OwnedPairs(_)));
    assert_eq!(m.params.get("id"), Some("42"));
    let mut compact = Vec::new();
    m.params.encode_compact_into(&mut compact);
    let decoded: Vec<(&[u8], &[u8])> = iter_raw_headers(&compact).collect();
    assert_eq!(decoded, vec![(&b"id"[..], &b"42"[..])]);
}

#[test]
fn test_custom_methods_and_reserved_handler_ids_reexported() {
    use vertebra_http::routing::{
        DISCOVERY_HANDLER_ID, REALTIME_HANDLER_ID, WEBSOCKET_HANDLER_ID, ZPAGES_HANDLER_ID,
    };

    assert_eq!(ZPAGES_HANDLER_ID, 0xFFFE_0000_0000_0001);
    assert_eq!(REALTIME_HANDLER_ID, 0xFFFE_0000_0000_0002);
    assert_eq!(WEBSOCKET_HANDLER_ID, 0xFFFE_0000_0000_0003);
    assert_eq!(DISCOVERY_HANDLER_ID, 0xFFFE_0000_0000_0004);

    let router = compile(
        &[("PROPFIND", "/dav/{item}"), ("PURGE", "/dav/{item}")],
        &[],
    );
    assert_routes(
        &router,
        &[
            ("PROPFIND", "/dav/file", parent("PROPFIND", "/dav/{item}")),
            ("PURGE", "/dav/file", parent("PURGE", "/dav/{item}")),
            ("GET", "/dav/file", not_allowed(&["PROPFIND", "PURGE"])),
        ],
    );
}

#[tokio::test]
async fn test_ingress_hands_matched_params_to_the_worker() {
    use std::sync::Arc;
    use std::time::Duration;

    use bytes::Bytes;
    use vertebra_http::batcher::{BatchLimit, PendingResponse, RequestBatcher};
    use vertebra_http::config::ServerConfig;
    use vertebra_http::dispatcher::Dispatcher;
    use vertebra_http::server;

    let mut table = RouteTable::new();
    table.insert("GET", "/rest/{tenant}/tasks/{task_id}");
    let router = Arc::new(Router::from_table(table).unwrap());
    let (dispatcher, mut direct_rx) = Dispatcher::new_direct(8);
    let dispatcher = Arc::new(dispatcher);
    let (collector, collector_tx) =
        RequestBatcher::new(Arc::clone(&dispatcher), BatchLimit::default(), 16);
    let collector_handle = tokio::spawn(collector.run());
    let worker = tokio::spawn(async move {
        let mut batch = direct_rx.recv().await.expect("worker batch");
        let request = batch.requests.pop().expect("one request");
        let params = request.path_params.clone();
        let _ = request
            .reply
            .send(PendingResponse::unary(200, Bytes::new(), Bytes::new()));
        params
    });

    let listener = server::bind_listener("127.0.0.1:0".parse().unwrap(), false).unwrap();
    let addr = listener.local_addr().unwrap();
    let config = Arc::new(ServerConfig {
        bind: addr,
        drain_timeout: Duration::from_millis(200),
        ..ServerConfig::default()
    });
    let (shutdown_tx, shutdown_rx) = tokio::sync::oneshot::channel::<()>();
    let server_handle = tokio::spawn(async move {
        server::run_with_listener(
            listener,
            config,
            router,
            dispatcher,
            vec![collector_tx],
            async move {
                let _ = shutdown_rx.await;
            },
        )
        .await
        .unwrap();
    });

    let response = reqwest::Client::builder()
        .no_proxy()
        .build()
        .unwrap()
        .get(format!(
            "http://127.0.0.1:{}/rest/red/tasks/t%3A1?view=full",
            addr.port()
        ))
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), 200);

    let params = worker.await.unwrap();
    let decoded: Vec<(&[u8], &[u8])> =
        vertebra_core::transport::iter_raw_headers(&params).collect();
    assert_eq!(
        decoded,
        vec![
            (&b"tenant"[..], &b"red"[..]),
            (&b"task_id"[..], &b"t%3A1"[..])
        ]
    );
    let _ = shutdown_tx.send(());
    server_handle.await.unwrap();
    collector_handle.abort();
}
