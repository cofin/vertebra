use super::*;
use crate::compression::CompressionBackend;

#[test]
fn apply_offload_json_parses_litestar_offload_plan_payload() {
    let payload = r#"{
        "compression": {
            "backend": "zstd",
            "minimum_size": 256,
            "gzip_compress_level": 6,
            "brotli_quality": 4,
            "zstd_level": 3,
            "exclude_patterns": ["/healthz"],
            "excluded_paths": ["/raw"]
        },
        "cors": {
            "allow_origins": ["https://app.example.com"],
            "allow_methods": ["GET", "POST"],
            "allow_headers": ["Authorization"],
            "allow_credentials": true,
            "expose_headers": ["X-Trace-Id"],
            "max_age": 600,
            "allow_origin_regex": null
        },
        "static_mounts": [
            {
                "path_prefix": "/static",
                "directories": ["/var/www/static"],
                "html_mode": true,
                "send_as_attachment": false,
                "headers": {"cache-control": "public, max-age=3600"}
            }
        ],
        "openapi": {
            "schema_path": "/schema/openapi.json",
            "body": "{\"openapi\":\"3.1.0\"}",
            "etag": "\"abc123\"",
            "content_type": "application/vnd.oai.openapi+json"
        }
    }"#;

    let mut cfg = ServerConfig::default();
    cfg.apply_offload_json(payload)
        .expect("valid offload payload");

    let comp = cfg.compression.expect("compression populated");
    assert_eq!(comp.backend, CompressionBackend::Zstd);
    assert_eq!(comp.minimum_size, 256);
    assert_eq!(comp.excluded_paths, vec!["/raw".to_string()]);

    let cors = cfg.cors.expect("cors populated");
    assert_eq!(
        cors.allow_origins,
        vec!["https://app.example.com".to_string()]
    );
    assert!(cors.allow_credentials);
    assert_eq!(cors.max_age, 600);

    assert_eq!(cfg.static_mounts.len(), 1);
    assert_eq!(cfg.static_mounts[0].path_prefix, "/static");
    assert!(cfg.static_mounts[0].html_mode);
    assert!(cfg.static_mounts[0].exclude_prefixes.is_empty());
    assert!(cfg.static_mounts[0].precompressed);
    assert_eq!(cfg.static_mounts[0].immutable_max_age_secs, 31_536_000);
    assert_eq!(cfg.static_mounts[0].default_max_age_secs, 0);

    let openapi = cfg.openapi_cache.expect("openapi cache populated");
    assert_eq!(openapi.schema_path, "/schema/openapi.json");
    assert_eq!(openapi.etag, "\"abc123\"");
}

#[test]
fn apply_offload_json_parses_static_mount_options_and_defaults() {
    let payload = r#"{
        "static_mounts": [
            {
                "path_prefix": "/",
                "directories": ["/var/www/dist"],
                "html_mode": true,
                "allow_dotfiles": true,
                "exclude_prefixes": ["/api", "/index.html"],
                "precompressed": false,
                "immutable_max_age_secs": 86400,
                "default_max_age_secs": 120
            },
            {
                "path_prefix": "/assets",
                "directories": ["/var/www/assets"]
            }
        ]
    }"#;

    let mut cfg = ServerConfig::default();
    cfg.apply_offload_json(payload)
        .expect("valid static mount payload");

    assert_eq!(cfg.static_mounts.len(), 2);
    let explicit = &cfg.static_mounts[0];
    assert_eq!(explicit.path_prefix, "/");
    assert!(explicit.html_mode);
    assert!(explicit.allow_dotfiles);
    assert_eq!(explicit.exclude_prefixes, vec!["/api", "/index.html"]);
    assert!(!explicit.precompressed);
    assert_eq!(explicit.immutable_max_age_secs, 86_400);
    assert_eq!(explicit.default_max_age_secs, 120);

    let defaulted = &cfg.static_mounts[1];
    assert_eq!(defaulted.path_prefix, "/assets");
    assert!(!defaulted.html_mode);
    assert!(!defaulted.allow_dotfiles);
    assert!(defaulted.exclude_prefixes.is_empty());
    assert!(defaulted.precompressed);
    assert_eq!(defaulted.immutable_max_age_secs, 31_536_000);
    assert_eq!(defaulted.default_max_age_secs, 0);
}

fn realtime_mount_json(prefix: &str) -> String {
    format!(
        r#"{{
            "path_prefix": "{prefix}",
            "audience": "app",
            "origins": ["https://app.test"],
            "protocols": ["app.v2", "vertebra.livestate.v1"],
            "socket_credentials": true,
            "cookie_credentials": false,
            "recheck_ms": 30000,
            "max_pending": 64,
            "allow_insecure_loopback": true
        }}"#
    )
}

#[test]
fn apply_offload_json_parses_realtime_mounts() {
    let payload = format!(
        r#"{{"realtime_mounts": [{}]}}"#,
        realtime_mount_json("/live")
    );
    let mut cfg = ServerConfig::default();
    cfg.apply_offload_json(&payload)
        .expect("valid realtime mount");
    assert_eq!(
        cfg.realtime_mounts,
        vec![RealtimeMountConfig {
            path_prefix: "/live".to_owned(),
            audience: "app".to_owned(),
            origins: vec!["https://app.test".to_owned()],
            protocols: vec!["app.v2".to_owned(), "vertebra.livestate.v1".to_owned()],
            socket_credentials: true,
            cookie_credentials: false,
            recheck_ms: 30_000,
            max_pending: 64,
            allow_insecure_loopback: true,
        }]
    );

    let mut untouched = ServerConfig::default();
    untouched.apply_offload_json("{}").expect("empty payload");
    assert!(untouched.realtime_mounts.is_empty());
}

#[test]
fn apply_offload_json_rejects_invalid_realtime_mount() {
    let valid = realtime_mount_json("/live");
    let cases = [
        valid.replace(r#"["https://app.test"]"#, "[]"),
        valid.replace(r#""app.v2""#, r#""wsct.abc""#),
        valid.replace(r#""app.v2""#, r#""wsct.""#),
        realtime_mount_json("/live/"),
        realtime_mount_json("live"),
        valid.replace(r#""recheck_ms": 30000"#, r#""recheck_ms": 0"#),
        valid.replace(r#""max_pending": 64"#, r#""max_pending": 0"#),
        valid.replace(r#""audience": "app""#, r#""audience": """#),
        format!("{valid}, {valid}"),
    ];
    for entries in cases {
        let payload = format!(r#"{{"realtime_mounts": [{entries}]}}"#);
        let mut cfg = ServerConfig::default();
        assert!(
            cfg.apply_offload_json(&payload).is_err(),
            "accepted {entries}"
        );
        assert!(cfg.realtime_mounts.is_empty());
    }
}

#[test]
fn apply_offload_json_parses_discovery_documents() {
    let payload = r#"{
        "discovery": [
            {
                "path": "/mcp/server-card",
                "body": "{\"name\":\"vertebra\"}",
                "content_type": "application/mcp-server-card+json",
                "etag": "\"card-1\"",
                "headers": [["cache-control", "public, max-age=120"], ["vary", "origin"]],
                "preflight_headers": [["allow", "GET, HEAD, OPTIONS"]]
            },
            {"path": "/.well-known/mcp.json", "body": "{}"}
        ]
    }"#;

    let mut cfg = ServerConfig::default();
    cfg.discovery.push(DiscoveryDocumentConfig {
        path: "/.well-known/agent-card.json".into(),
        ..DiscoveryDocumentConfig::default()
    });
    cfg.apply_offload_json(payload)
        .expect("valid offload payload");

    let paths: Vec<&str> = cfg.discovery.iter().map(|doc| doc.path.as_str()).collect();
    assert_eq!(
        paths,
        [
            "/.well-known/agent-card.json",
            "/mcp/server-card",
            "/.well-known/mcp.json"
        ]
    );
    let card = &cfg.discovery[1];
    assert_eq!(card.body, r#"{"name":"vertebra"}"#);
    assert_eq!(card.content_type, "application/mcp-server-card+json");
    assert_eq!(card.etag, "\"card-1\"");
    assert_eq!(
        card.headers,
        [
            (
                "cache-control".to_string(),
                "public, max-age=120".to_string()
            ),
            ("vary".to_string(), "origin".to_string())
        ]
    );
    assert_eq!(
        card.preflight_headers,
        [("allow".to_string(), "GET, HEAD, OPTIONS".to_string())]
    );
    let manifest = &cfg.discovery[2];
    assert!(manifest.content_type.is_empty() && manifest.etag.is_empty());
    assert!(manifest.headers.is_empty() && manifest.preflight_headers.is_empty());
}

#[test]
fn http3_env_parsing_and_validation() {
    let mut cfg = ServerConfig::default();
    assert!(!cfg.enable_http3());
    assert!(!cfg.http3.enable_webtransport);
    assert_eq!(cfg.http3.keep_alive_interval_ms, 0);
    assert_eq!(cfg.http3.max_webtransport_sessions, 64);
    assert!(cfg.validate_http3().is_ok());

    cfg.apply_http3_env(|key| match key {
        "VERTEBRA_HTTP3" => Some("true".to_string()),
        "VERTEBRA_HTTP3_ALT_SVC_MAX_AGE" => Some("3600".to_string()),
        "VERTEBRA_HTTP3_MAX_STREAMS" => Some("512".to_string()),
        "VERTEBRA_HTTP3_KEEP_ALIVE_MS" => Some("2500".to_string()),
        "VERTEBRA_WEBTRANSPORT" => Some("true".to_string()),
        "VERTEBRA_WEBTRANSPORT_MAX_SESSIONS" => Some("128".to_string()),
        _ => None,
    });
    assert!(cfg.enable_http3());
    assert_eq!(cfg.http3.alt_svc_max_age, 3600);
    assert_eq!(cfg.http3.max_concurrent_bidi_streams, 512);
    assert_eq!(cfg.http3.keep_alive_interval_ms, 2500);
    assert!(cfg.http3.enable_webtransport);
    assert_eq!(cfg.http3.max_webtransport_sessions, 128);

    cfg.apply_http3_env(|key| match key {
        "VERTEBRA_HTTP3" => Some("1".to_string()),
        "VERTEBRA_HTTP3_ALT_SVC_MAX_AGE" => Some("not-a-number".to_string()),
        "VERTEBRA_HTTP3_MAX_STREAMS" => Some("0".to_string()),
        "VERTEBRA_HTTP3_KEEP_ALIVE_MS" => Some("invalid".to_string()),
        "VERTEBRA_WEBTRANSPORT" => Some("false".to_string()),
        "VERTEBRA_WEBTRANSPORT_MAX_SESSIONS" => Some("0".to_string()),
        _ => None,
    });
    assert!(cfg.enable_http3());
    assert_eq!(cfg.http3.alt_svc_max_age, 3600);
    assert_eq!(cfg.http3.max_concurrent_bidi_streams, 512);
    assert_eq!(cfg.http3.keep_alive_interval_ms, 2500);
    assert!(!cfg.http3.enable_webtransport);
    assert_eq!(cfg.http3.max_webtransport_sessions, 128);

    cfg.apply_http3_env(|key| match key {
        "VERTEBRA_HTTP3" => Some("false".to_string()),
        _ => None,
    });
    assert!(!cfg.enable_http3());
    assert!(cfg.validate_http3().is_ok());

    cfg.apply_http3_env(|key| match key {
        "VERTEBRA_HTTP3" => Some("invalid".to_string()),
        _ => None,
    });
    assert!(!cfg.enable_http3());

    cfg.http3.enabled = true;
    let err = cfg
        .validate_http3()
        .expect_err("http3 without tls must fail loud");
    assert!(err.contains("TLS"));

    cfg.tls = Some(TlsConfig::default());
    #[cfg(feature = "http3")]
    assert!(cfg.validate_http3().is_ok());
    #[cfg(not(feature = "http3"))]
    assert!(
        cfg.validate_http3()
            .expect_err("http3 without feature must fail loud")
            .contains("http3")
    );
}

#[test]
fn tls_env_defaults_to_the_compatible_profile() {
    let mut cfg = ServerConfig::default();
    cfg.apply_tls_env(|_| None).unwrap();
    assert!(cfg.tls.is_none());

    cfg.apply_tls_env(|key| match key {
        "VERTEBRA_TLS_CERT" => Some("/certs/server.pem".to_string()),
        "VERTEBRA_TLS_KEY" => Some("/certs/server.key".to_string()),
        _ => None,
    })
    .unwrap();
    let tls = cfg.tls.as_ref().expect("cert and key enable TLS");
    assert_eq!(tls.cert_path, std::path::PathBuf::from("/certs/server.pem"));
    assert_eq!(tls.key_path, std::path::PathBuf::from("/certs/server.key"));
    assert_eq!(tls.profile, TlsProfile::Compatible);

    let mut blank = ServerConfig::default();
    blank
        .apply_tls_env(|key| match key {
            "VERTEBRA_TLS_CERT" => Some("/certs/server.pem".to_string()),
            "VERTEBRA_TLS_KEY" => Some("/certs/server.key".to_string()),
            "VERTEBRA_TLS_PROFILE" => Some("  ".to_string()),
            _ => None,
        })
        .unwrap();
    assert_eq!(blank.tls.unwrap().profile, TlsProfile::Compatible);

    let mut plaintext = ServerConfig::default();
    plaintext
        .apply_tls_env(|key| match key {
            "VERTEBRA_TLS_PROFILE" => Some("compatible".to_string()),
            _ => None,
        })
        .unwrap();
    assert!(plaintext.tls.is_none());

    let mut cert_only = ServerConfig::default();
    let err = cert_only
        .apply_tls_env(|key| match key {
            "VERTEBRA_TLS_CERT" => Some("/certs/server.pem".to_string()),
            _ => None,
        })
        .expect_err("partial TLS cert without key must fail closed");
    assert!(err.contains("VERTEBRA_TLS_CERT") && err.contains("VERTEBRA_TLS_KEY"));
    assert!(cert_only.tls.is_none());
}

#[test]
fn tls_env_selects_the_strict_profile_in_any_case() {
    for raw in ["strict", "Strict", " STRICT "] {
        let mut cfg = ServerConfig::default();
        cfg.apply_tls_env(|key| match key {
            "VERTEBRA_TLS_CERT" => Some("/certs/server.pem".to_string()),
            "VERTEBRA_TLS_KEY" => Some("/certs/server.key".to_string()),
            "VERTEBRA_TLS_PROFILE" => Some(raw.to_string()),
            _ => None,
        })
        .unwrap();
        assert_eq!(cfg.tls.unwrap().profile, TlsProfile::Strict, "{raw:?}");
    }
}

#[test]
fn tls_env_rejects_an_unknown_profile() {
    for with_cert in [false, true] {
        let mut cfg = ServerConfig::default();
        let err = cfg
            .apply_tls_env(|key| match key {
                "VERTEBRA_TLS_CERT" if with_cert => Some("/certs/server.pem".to_string()),
                "VERTEBRA_TLS_KEY" if with_cert => Some("/certs/server.key".to_string()),
                "VERTEBRA_TLS_PROFILE" => Some("modern".to_string()),
                _ => None,
            })
            .expect_err("an unknown profile must not fall back to compatible");
        assert!(err.contains("VERTEBRA_TLS_PROFILE"), "{err}");
        assert!(err.contains("\"modern\""), "{err}");
        assert!(
            err.contains("`compatible`") && err.contains("`strict`"),
            "{err}"
        );
        assert!(cfg.tls.is_none());
    }
}

#[test]
fn tls_env_rejects_strict_without_certificate_and_key() {
    for (cert, key) in [(false, false), (true, false), (false, true)] {
        let mut cfg = ServerConfig::default();
        let err = cfg
            .apply_tls_env(|name| match name {
                "VERTEBRA_TLS_CERT" if cert => Some("/certs/server.pem".to_string()),
                "VERTEBRA_TLS_KEY" if key => Some("/certs/server.key".to_string()),
                "VERTEBRA_TLS_PROFILE" => Some("strict".to_string()),
                _ => None,
            })
            .expect_err("strict without a certificate and key must not start plaintext");
        assert!(err.contains("VERTEBRA_TLS_PROFILE=strict"), "{err}");
        assert!(err.contains("VERTEBRA_TLS_CERT"), "{err}");
        assert!(err.contains("VERTEBRA_TLS_KEY"), "{err}");
        assert!(cfg.tls.is_none());
    }
}

#[test]
fn limits_and_drain_defaults_and_env_parsing() {
    let mut cfg = ServerConfig::default();
    assert_eq!(cfg.h2_max_header_list_size, Some(65_536));
    assert_eq!(cfg.header_read_timeout, Duration::from_secs(10));
    assert_eq!(cfg.drain_timeout, Duration::from_secs(15));
    assert_eq!(cfg.stream_queue_depth, 64);

    cfg.apply_limits_env(|key| match key {
        "VERTEBRA_H2_MAX_HEADER_LIST_SIZE" => Some("131072".to_string()),
        "VERTEBRA_HEADER_READ_TIMEOUT_MS" => Some("2500".to_string()),
        "VERTEBRA_DRAIN_TIMEOUT_MS" => Some("4500".to_string()),
        "VERTEBRA_STREAM_QUEUE_DEPTH" => Some("128".to_string()),
        _ => None,
    });
    assert_eq!(cfg.h2_max_header_list_size, Some(131_072));
    assert_eq!(cfg.header_read_timeout, Duration::from_millis(2500));
    assert_eq!(cfg.drain_timeout, Duration::from_millis(4500));
    assert_eq!(cfg.stream_queue_depth, 128);

    cfg.apply_limits_env(|key| match key {
        "VERTEBRA_H2_MAX_HEADER_LIST_SIZE" => Some("0".to_string()),
        "VERTEBRA_HEADER_READ_TIMEOUT_MS" => Some("invalid".to_string()),
        "VERTEBRA_DRAIN_TIMEOUT_MS" => Some("invalid".to_string()),
        "VERTEBRA_STREAM_QUEUE_DEPTH" => Some("0".to_string()),
        _ => None,
    });
    assert_eq!(cfg.h2_max_header_list_size, Some(131_072));
    assert_eq!(cfg.header_read_timeout, Duration::from_millis(2500));
    assert_eq!(cfg.drain_timeout, Duration::from_millis(4500));
    assert_eq!(cfg.stream_queue_depth, 128);
}

#[test]
fn validate_stream_queue_depth_requires_at_least_one() {
    let mut cfg = ServerConfig::default();
    assert!(cfg.validate_stream_queue_depth().is_ok());

    cfg.stream_queue_depth = 1;
    assert!(cfg.validate_stream_queue_depth().is_ok());

    cfg.stream_queue_depth = 0;
    assert_eq!(
        cfg.validate_stream_queue_depth(),
        Err("stream_queue_depth must be >= 1".to_string())
    );
}

#[test]
fn zpages_defaults_and_env_parsing() {
    let mut cfg = ServerConfig::default();
    assert!(!cfg.zpages.enabled);
    assert_eq!(cfg.zpages.bearer_token, None);

    cfg.apply_zpages_env(|_| None);
    assert!(!cfg.zpages.enabled);
    assert_eq!(cfg.zpages.bearer_token, None);

    cfg.apply_zpages_env(|key| match key {
        "VERTEBRA_ZPAGES_ENABLED" => Some("1".to_string()),
        "VERTEBRA_ZPAGES_TOKEN" => Some(" my-secret ".to_string()),
        _ => None,
    });
    assert!(cfg.zpages.enabled);
    assert_eq!(cfg.zpages.bearer_token.as_deref(), Some("my-secret"));

    cfg.apply_zpages_env(|key| match key {
        "VERTEBRA_ZPAGES_ENABLED" => Some("TRUE".to_string()),
        "VERTEBRA_ZPAGES_TOKEN" => Some("   ".to_string()),
        _ => None,
    });
    assert!(cfg.zpages.enabled);
    assert_eq!(cfg.zpages.bearer_token, Some(String::new()));

    cfg.apply_zpages_env(|key| match key {
        "VERTEBRA_ZPAGES_ENABLED" => Some("0".to_string()),
        _ => None,
    });
    assert!(!cfg.zpages.enabled);
}

#[test]
fn trusted_proxies_env_parses_cidrs_and_bare_ips() {
    let mut cfg = ServerConfig::default();
    assert!(cfg.trusted_proxies.trusted_cidrs.is_empty());
    assert!(!cfg.enable_public_realtime);

    cfg.apply_trusted_proxies_env(|key| match key {
        "VERTEBRA_TRUSTED_PROXIES" => {
            Some("10.0.0.0/8, 127.0.0.1, ::1/128, invalid/99, ".to_string())
        }
        _ => None,
    });
    assert_eq!(cfg.trusted_proxies.trusted_cidrs.len(), 3);
    assert!(
        cfg.trusted_proxies
            .is_trusted("10.5.6.7:1234".parse().unwrap())
    );
    assert!(
        cfg.trusted_proxies
            .is_trusted("[::ffff:10.5.6.7]:1234".parse().unwrap())
    );
    assert!(
        cfg.trusted_proxies
            .is_trusted("127.0.0.1:8080".parse().unwrap())
    );
    assert!(
        cfg.trusted_proxies
            .is_trusted("[::1]:8080".parse().unwrap())
    );
    assert!(
        !cfg.trusted_proxies
            .is_trusted("203.0.113.1:443".parse().unwrap())
    );
}

fn resolve_access_log_env(
    stderr_is_tty: bool,
    no_color: bool,
    vars: &[(&str, &str)],
) -> Option<AccessLogFormat> {
    let mut cfg = ServerConfig::default();
    cfg.apply_access_log_env(stderr_is_tty, no_color, |key| {
        vars.iter()
            .find(|(name, _)| *name == key)
            .map(|(_, value)| (*value).to_string())
    });
    cfg.access_log
}

#[test]
fn access_log_env_defaults_follow_stderr_tty() {
    assert_eq!(ServerConfig::default().access_log, None);
    assert_eq!(
        resolve_access_log_env(true, false, &[]),
        Some(AccessLogFormat::Tty { color: true })
    );
    assert_eq!(
        resolve_access_log_env(true, true, &[]),
        Some(AccessLogFormat::Tty { color: false })
    );
    assert_eq!(resolve_access_log_env(false, false, &[]), None);
    assert_eq!(
        resolve_access_log_env(true, false, &[("VERTEBRA_ACCESS_LOG", "  ")]),
        Some(AccessLogFormat::Tty { color: true })
    );
    assert_eq!(
        resolve_access_log_env(true, false, &[("VERTEBRA_LOG_FORMAT", "json")]),
        Some(AccessLogFormat::Json)
    );
    assert_eq!(
        resolve_access_log_env(true, false, &[("VERTEBRA_ACCESS_LOG_FORMAT", "common")]),
        Some(AccessLogFormat::Common)
    );
    assert_eq!(
        resolve_access_log_env(false, false, &[("VERTEBRA_ACCESS_LOG_FORMAT", "json")]),
        None
    );
}

#[test]
fn access_log_env_opt_out_disables_on_tty() {
    for value in ["0", "false", "FALSE", "off", "Off", "no", "NO", " 0 "] {
        assert_eq!(
            resolve_access_log_env(true, false, &[("VERTEBRA_ACCESS_LOG", value)]),
            None,
            "value {value:?}"
        );
    }
    let mut cfg = ServerConfig {
        access_log: Some(AccessLogFormat::Json),
        ..ServerConfig::default()
    };
    cfg.apply_access_log_env(true, false, |key| match key {
        "VERTEBRA_ACCESS_LOG" => Some("0".to_string()),
        _ => None,
    });
    assert_eq!(cfg.access_log, None);
}

#[test]
fn access_log_env_opt_in_resolves_format() {
    for value in ["1", "true", "TRUE", "on", "yes"] {
        assert_eq!(
            resolve_access_log_env(false, false, &[("VERTEBRA_ACCESS_LOG", value)]),
            Some(AccessLogFormat::Combined),
            "value {value:?}"
        );
    }
    assert_eq!(
        resolve_access_log_env(true, false, &[("VERTEBRA_ACCESS_LOG", "1")]),
        Some(AccessLogFormat::Tty { color: true })
    );
    assert_eq!(
        resolve_access_log_env(true, true, &[("VERTEBRA_ACCESS_LOG", "1")]),
        Some(AccessLogFormat::Tty { color: false })
    );
    assert_eq!(
        resolve_access_log_env(
            false,
            false,
            &[
                ("VERTEBRA_ACCESS_LOG", "1"),
                ("VERTEBRA_LOG_FORMAT", "json")
            ]
        ),
        Some(AccessLogFormat::Json)
    );
    assert_eq!(
        resolve_access_log_env(
            false,
            false,
            &[
                ("VERTEBRA_ACCESS_LOG", "1"),
                ("VERTEBRA_ACCESS_LOG_FORMAT", "auto"),
                ("VERTEBRA_LOG_FORMAT", "JSON")
            ]
        ),
        Some(AccessLogFormat::Json)
    );
    for (format, expected) in [
        ("json", AccessLogFormat::Json),
        ("common", AccessLogFormat::Common),
        ("combined", AccessLogFormat::Combined),
        ("tty", AccessLogFormat::Tty { color: false }),
        ("pretty", AccessLogFormat::Tty { color: false }),
        ("%m %U %s", AccessLogFormat::Custom("%m %U %s".to_string())),
    ] {
        assert_eq!(
            resolve_access_log_env(
                false,
                false,
                &[
                    ("VERTEBRA_ACCESS_LOG", "1"),
                    ("VERTEBRA_ACCESS_LOG_FORMAT", format),
                    ("VERTEBRA_LOG_FORMAT", "json")
                ]
            ),
            Some(expected),
            "format {format:?}"
        );
    }
    assert_eq!(
        resolve_access_log_env(
            true,
            false,
            &[
                ("VERTEBRA_ACCESS_LOG", "1"),
                ("VERTEBRA_ACCESS_LOG_FORMAT", "tty")
            ]
        ),
        Some(AccessLogFormat::Tty { color: true })
    );
    assert_eq!(
        resolve_access_log_env(
            true,
            true,
            &[
                ("VERTEBRA_ACCESS_LOG", "1"),
                ("VERTEBRA_ACCESS_LOG_FORMAT", "tty")
            ]
        ),
        Some(AccessLogFormat::Tty { color: false })
    );
}

#[test]
fn access_log_env_direct_format_values_stay_supported() {
    for (value, expected) in [
        ("json", AccessLogFormat::Json),
        ("JSON", AccessLogFormat::Json),
        ("common", AccessLogFormat::Common),
        ("combined", AccessLogFormat::Combined),
        ("tty", AccessLogFormat::Tty { color: false }),
        ("%m %U %s", AccessLogFormat::Custom("%m %U %s".to_string())),
    ] {
        assert_eq!(
            resolve_access_log_env(false, false, &[("VERTEBRA_ACCESS_LOG", value)]),
            Some(expected),
            "value {value:?}"
        );
    }
    assert_eq!(
        resolve_access_log_env(true, false, &[("VERTEBRA_ACCESS_LOG", "tty")]),
        Some(AccessLogFormat::Tty { color: true })
    );
}

#[test]
fn runtime_thread_env_defaults_embedded_gil_and_honors_overrides() {
    let mut gil_embedded = ServerConfig {
        topology: Topology::Embedded,
        ..ServerConfig::default()
    };
    gil_embedded.apply_runtime_thread_env(12, false, |_| None);
    assert_eq!(gil_embedded.worker_threads, 2);

    let mut gil_single_core = ServerConfig {
        topology: Topology::Embedded,
        ..ServerConfig::default()
    };
    gil_single_core.apply_runtime_thread_env(1, false, |_| None);
    assert_eq!(gil_single_core.worker_threads, 1);

    let mut gil_with_threads = ServerConfig {
        topology: Topology::Embedded,
        ..ServerConfig::default()
    };
    gil_with_threads.apply_runtime_thread_env(12, false, |k| match k {
        "VERTEBRA_THREADS" => Some("8".to_string()),
        _ => None,
    });
    assert_eq!(gil_with_threads.worker_threads, 2);
    assert_eq!(gil_with_threads.thread_count, 8);

    let mut gil_explicit_tokio = ServerConfig {
        topology: Topology::Embedded,
        ..ServerConfig::default()
    };
    gil_explicit_tokio.apply_runtime_thread_env(12, false, |k| match k {
        "VERTEBRA_TOKIO_THREADS" => Some("1".to_string()),
        _ => None,
    });
    assert_eq!(gil_explicit_tokio.worker_threads, 1);

    let mut ft_embedded = ServerConfig {
        topology: Topology::Embedded,
        worker_threads: 12,
        ..ServerConfig::default()
    };
    ft_embedded.apply_runtime_thread_env(12, true, |_| None);
    assert_eq!(ft_embedded.worker_threads, 12);

    let mut shm_4w = ServerConfig {
        topology: Topology::Shm,
        ..ServerConfig::default()
    };
    shm_4w.workers.count = 4;
    shm_4w.apply_runtime_thread_env(12, false, |_| None);
    assert_eq!(shm_4w.worker_threads, 4);
}

#[test]
fn topology_and_workers_env_selects_shm_for_multi_worker_unless_embedded_or_free_threaded() {
    let mut multi_worker = ServerConfig::default();
    multi_worker.apply_topology_and_workers_env(false, |k| match k {
        "VERTEBRA_WORKERS" => Some("2".to_string()),
        _ => None,
    });
    assert_eq!(multi_worker.workers.count, 2);
    assert_eq!(multi_worker.topology, Topology::Shm);
    assert!(!multi_worker.reuse_port);

    let mut explicit_embedded = ServerConfig::default();
    explicit_embedded.apply_topology_and_workers_env(false, |k| match k {
        "VERTEBRA_WORKERS" => Some("2".to_string()),
        "VERTEBRA_TOPOLOGY" => Some("embedded".to_string()),
        _ => None,
    });
    assert_eq!(explicit_embedded.workers.count, 2);
    assert_eq!(explicit_embedded.topology, Topology::Embedded);
    assert_eq!(explicit_embedded.reuse_port, cfg!(unix));

    let mut free_threaded = ServerConfig::default();
    free_threaded.apply_topology_and_workers_env(true, |k| match k {
        "VERTEBRA_WORKERS" => Some("2".to_string()),
        _ => None,
    });
    assert_eq!(free_threaded.workers.count, 2);
    assert_eq!(free_threaded.topology, Topology::Embedded);

    let mut explicit_shm = ServerConfig::default();
    explicit_shm.apply_topology_and_workers_env(true, |k| match k {
        "VERTEBRA_TOPOLOGY" => Some("shm".to_string()),
        _ => None,
    });
    assert_eq!(explicit_shm.topology, Topology::Shm);

    let mut explicit_shm_with_workers = ServerConfig::default();
    explicit_shm_with_workers.apply_topology_and_workers_env(false, |k| match k {
        "VERTEBRA_WORKERS" => Some("1".to_string()),
        "VERTEBRA_TOPOLOGY" => Some("shm".to_string()),
        _ => None,
    });
    assert_eq!(explicit_shm_with_workers.workers.count, 1);
    assert_eq!(explicit_shm_with_workers.topology, Topology::Shm);
}

#[test]
fn compute_batcher_shard_count_aligns_with_active_consumers() {
    assert_eq!(compute_batcher_shard_count(Topology::Embedded, 1, 1), 1);
    assert_eq!(compute_batcher_shard_count(Topology::Embedded, 1, 12), 8);
    assert_eq!(compute_batcher_shard_count(Topology::Embedded, 1, 0), 1);
    assert_eq!(compute_batcher_shard_count(Topology::Shm, 4, 0), 4);
    assert_eq!(compute_batcher_shard_count(Topology::Shm, 0, 0), 1);
    assert_eq!(compute_batcher_shard_count(Topology::Shm, 16, 0), 8);
    let available = std::thread::available_parallelism()
        .map(|n| n.get())
        .unwrap_or(1);
    let cpus = num_cpus();
    assert!(cpus >= 1 && cpus <= available);
}

#[test]
fn apply_offload_json_parses_proxy_headers_allowed_hosts_and_request_logging() {
    let payload = r#"{
        "compression": {
            "backend": "zstd",
            "minimum_size": 256,
            "exclude_content_types": ["application/json", "text/csv"]
        },
        "proxy_headers": {
            "trusted_hosts": ["10.0.0.0/8", "127.0.0.1"],
            "trusted_proxy_hops": 2,
            "strip_untrusted": true
        },
        "allowed_hosts": {
            "allowed_hosts": ["example.com", "*.api.example.com", "[::1]"],
            "exclude_paths": ["/health", "/internal/*"],
            "www_redirect": true,
            "redirect_domains": []
        },
        "request_logging": {
            "enabled": true,
            "request_fields": ["method", "path", "query", "headers", "trace_id", "span_id"],
            "response_fields": ["status", "duration_ms"],
            "obfuscate_headers": ["Authorization", "X-Secret"],
            "redacted_value": "[MASKED]",
            "exclude_paths": ["/healthz"],
            "format": "text"
        }
    }"#;

    let mut cfg = ServerConfig::default();
    cfg.apply_offload_json(payload)
        .expect("valid offload payload");

    let compression = cfg.compression.expect("compression populated");
    assert_eq!(
        compression.exclude_content_types,
        vec!["application/json", "text/csv"]
    );

    let proxy = cfg.proxy_headers.expect("proxy_headers populated");
    assert_eq!(proxy.trusted_hosts, vec!["10.0.0.0/8", "127.0.0.1"]);
    assert_eq!(proxy.trusted_proxy_hops, Some(2));
    assert!(proxy.strip_untrusted);
    assert!(
        !cfg.trusted_proxies
            .is_trusted("10.1.2.3:8080".parse().unwrap())
    );
    let compiled_proxy =
        crate::tls::CompiledProxyHeaders::from_config(&proxy, &cfg.trusted_proxies);
    assert!(
        compiled_proxy
            .trusted
            .is_trusted("10.1.2.3:8080".parse().unwrap())
    );
    assert!(
        compiled_proxy
            .trusted
            .is_trusted("127.0.0.1:8080".parse().unwrap())
    );
    assert!(
        !compiled_proxy
            .identity_trusted
            .is_trusted("10.1.2.3:8080".parse().unwrap())
    );

    let hosts = cfg.allowed_hosts.expect("allowed_hosts populated");
    assert_eq!(
        hosts.allowed_hosts,
        vec!["example.com", "*.api.example.com", "[::1]"]
    );
    assert_eq!(hosts.exclude_paths, vec!["/health", "/internal/*"]);
    assert!(hosts.www_redirect);

    let logging = cfg.request_logging.expect("request_logging populated");
    assert!(logging.enabled);
    assert_eq!(
        logging.obfuscate_cookies,
        vec![
            "session",
            "__host-session",
            "csrf_token",
            "vtb_csrf",
            "__host-vtb-session-binding",
            "inertia_flash",
        ]
    );
    assert_eq!(logging.redacted_value, "[MASKED]");
    assert_eq!(logging.exclude_paths, vec!["/healthz"]);
    assert_eq!(logging.format.as_deref(), Some("text"));
}

#[test]
fn compiled_allowed_hosts_validates_exact_wildcards_ipv6_exclusions_and_www_redirect() {
    let compiled = CompiledAllowedHosts::compile(&AllowedHostsOffloadConfig {
        allowed_hosts: vec![
            "example.com".to_string(),
            "*.sub.example.com".to_string(),
            "[::1]".to_string(),
        ],
        exclude_paths: vec!["/health".to_string(), "/probes/*".to_string()],
        www_redirect: true,
        redirect_domains: Vec::new(),
    });

    assert_eq!(
        compiled.evaluate("/api", Some("EXAMPLE.COM:8443")),
        AllowedHostDecision::Allow
    );
    assert_eq!(
        compiled.evaluate("/api", Some("v1.sub.example.com")),
        AllowedHostDecision::Allow
    );
    assert_eq!(
        compiled.evaluate("/api", Some("[::1]:8000")),
        AllowedHostDecision::Allow
    );
    assert_eq!(
        compiled.evaluate("/api", Some("[::1]")),
        AllowedHostDecision::Allow
    );
    assert_eq!(
        compiled.evaluate("/health", Some("evil.test")),
        AllowedHostDecision::Allow
    );
    assert_eq!(
        compiled.evaluate("/probes/ready", Some("evil.test")),
        AllowedHostDecision::Allow
    );
    assert_eq!(
        compiled.evaluate("/api", Some("www.example.com:8443")),
        AllowedHostDecision::RedirectWww {
            bare_host: "example.com",
            port: Some("8443"),
        }
    );
    assert_eq!(
        compiled.evaluate("/api", Some("sub.example.com")),
        AllowedHostDecision::Reject
    );
    assert_eq!(
        compiled.evaluate("/api", Some("evil.test")),
        AllowedHostDecision::Reject
    );
    assert_eq!(compiled.evaluate("/api", None), AllowedHostDecision::Reject);
    for malformed in [
        "example.com:badport",
        "example.com:0",
        "example.com:99999",
        "example.com:+80",
        "[::1]:0",
        "[::1]:99999",
        "::1",
        "evil.test,v1.sub.example.com",
        "evil.test;v1.sub.example.com",
        "evil.test:80:v1.sub.example.com",
        "[example.com]",
        "[[v1.sub.example.com]:8000",
        "[www.::1]",
        "example.com\r\n",
        "example.com evil.test",
        "",
    ] {
        assert_eq!(
            compiled.evaluate("/api", Some(malformed)),
            AllowedHostDecision::Reject,
            "expected Reject for malformed host {malformed:?}"
        );
        assert_eq!(
            compiled.evaluate("/health", Some(malformed)),
            AllowedHostDecision::Reject,
            "expected Reject on excluded path for malformed host {malformed:?}"
        );
    }

    let wildcard_all = CompiledAllowedHosts::compile(&AllowedHostsOffloadConfig {
        allowed_hosts: vec!["*".to_string()],
        exclude_paths: Vec::new(),
        www_redirect: false,
        redirect_domains: Vec::new(),
    });
    assert_eq!(
        wildcard_all.evaluate("/api", Some("anything.example.com")),
        AllowedHostDecision::Allow
    );
    assert_eq!(
        wildcard_all.evaluate("/api", Some("evil.test,v1.sub.example.com")),
        AllowedHostDecision::Reject
    );
    assert_eq!(
        wildcard_all.evaluate("/api", Some("evil.test:80:v1.sub.example.com")),
        AllowedHostDecision::Reject
    );

    let bare_ipv6_cfg = CompiledAllowedHosts::compile(&AllowedHostsOffloadConfig {
        allowed_hosts: vec!["::1".to_string()],
        exclude_paths: Vec::new(),
        www_redirect: true,
        redirect_domains: Vec::new(),
    });
    assert_eq!(
        bare_ipv6_cfg.evaluate("/api", Some("[::1]:8000")),
        AllowedHostDecision::Allow
    );
    assert_eq!(
        bare_ipv6_cfg.evaluate("/api", Some("::1")),
        AllowedHostDecision::Reject
    );

    let no_redirect = CompiledAllowedHosts::compile(&AllowedHostsOffloadConfig {
        allowed_hosts: vec!["example.com".to_string()],
        exclude_paths: Vec::new(),
        www_redirect: false,
        redirect_domains: Vec::new(),
    });
    assert_eq!(
        no_redirect.evaluate("/api", Some("www.example.com")),
        AllowedHostDecision::Reject
    );
}

#[test]
fn tls_env_parses_mtls_modes_and_rejects_invalid_or_incomplete_settings() {
    for raw in ["", "   ", "none", "NONE"] {
        let mut cfg = ServerConfig::default();
        cfg.apply_tls_env(|key| match key {
            "VERTEBRA_TLS_CERT" => Some("/certs/server.pem".to_string()),
            "VERTEBRA_TLS_KEY" => Some("/certs/server.key".to_string()),
            "VERTEBRA_TLS_CLIENT_AUTH" => Some(raw.to_string()),
            _ => None,
        })
        .unwrap();
        let tls = cfg.tls.expect("tls configured");
        assert_eq!(tls.mtls.mode, ClientAuthMode::None, "{raw:?}");
        assert_eq!(tls.mtls.client_ca_path, None);
    }

    for (raw, expected_mode) in [
        ("optional", ClientAuthMode::Optional),
        ("Optional", ClientAuthMode::Optional),
        ("required", ClientAuthMode::Required),
        (" REQUIRED ", ClientAuthMode::Required),
    ] {
        let mut cfg = ServerConfig::default();
        cfg.apply_tls_env(|key| match key {
            "VERTEBRA_TLS_CERT" => Some("/certs/server.pem".to_string()),
            "VERTEBRA_TLS_KEY" => Some("/certs/server.key".to_string()),
            "VERTEBRA_TLS_CLIENT_AUTH" => Some(raw.to_string()),
            "VERTEBRA_TLS_CLIENT_CA" => Some("/certs/ca.pem".to_string()),
            _ => None,
        })
        .unwrap();
        let tls = cfg.tls.expect("tls configured");
        assert_eq!(tls.mtls.mode, expected_mode, "{raw:?}");
        assert_eq!(
            tls.mtls.client_ca_path,
            Some(std::path::PathBuf::from("/certs/ca.pem"))
        );
    }

    for mode in ["optional", "required"] {
        let mut missing_ca = ServerConfig::default();
        let err = missing_ca
            .apply_tls_env(|key| match key {
                "VERTEBRA_TLS_CERT" => Some("/certs/server.pem".to_string()),
                "VERTEBRA_TLS_KEY" => Some("/certs/server.key".to_string()),
                "VERTEBRA_TLS_CLIENT_AUTH" => Some(mode.to_string()),
                _ => None,
            })
            .expect_err("mTLS mode without CA must fail loud");
        assert!(err.contains("VERTEBRA_TLS_CLIENT_CA"), "{err}");
        assert!(missing_ca.tls.is_none());

        let mut missing_cert = ServerConfig::default();
        let err = missing_cert
            .apply_tls_env(|key| match key {
                "VERTEBRA_TLS_CLIENT_AUTH" => Some(mode.to_string()),
                "VERTEBRA_TLS_CLIENT_CA" => Some("/certs/ca.pem".to_string()),
                _ => None,
            })
            .expect_err("mTLS mode without cert/key must fail loud");
        assert!(err.contains("VERTEBRA_TLS_CERT"), "{err}");
        assert!(err.contains("VERTEBRA_TLS_KEY"), "{err}");
        assert!(missing_cert.tls.is_none());
    }

    let mut invalid = ServerConfig::default();
    let err = invalid
        .apply_tls_env(|key| match key {
            "VERTEBRA_TLS_CERT" => Some("/certs/server.pem".to_string()),
            "VERTEBRA_TLS_KEY" => Some("/certs/server.key".to_string()),
            "VERTEBRA_TLS_CLIENT_AUTH" => Some("bogus".to_string()),
            "VERTEBRA_TLS_CLIENT_CA" => Some("/certs/ca.pem".to_string()),
            _ => None,
        })
        .expect_err("unknown VERTEBRA_TLS_CLIENT_AUTH must fail loud");
    assert!(err.contains("VERTEBRA_TLS_CLIENT_AUTH"), "{err}");
    assert!(err.contains("\"bogus\""), "{err}");
    assert!(invalid.tls.is_none());
}

#[test]
fn ws_env_parses_comma_separated_origins_and_subprotocols() {
    let mut cfg = ServerConfig::default();
    assert!(cfg.ws_allowed_origins.is_empty());
    assert!(cfg.ws_supported_subprotocols.is_empty());

    cfg.apply_ws_env(|key| match key {
        "VERTEBRA_WS_ALLOWED_ORIGINS" => Some("https://a.test, ,  https://b.test  ,".to_string()),
        "VERTEBRA_WS_SUPPORTED_SUBPROTOCOLS" => Some(" json.v1 , , msgpack.v1 ".to_string()),
        _ => None,
    });
    assert_eq!(
        cfg.ws_allowed_origins,
        vec!["https://a.test".to_string(), "https://b.test".to_string()]
    );
    assert_eq!(
        cfg.ws_supported_subprotocols,
        vec!["json.v1".to_string(), "msgpack.v1".to_string()]
    );
}

#[test]
fn apply_offload_json_parses_ws_mounts_and_mtls_while_accepting_minimal_payloads() {
    let mut minimal = ServerConfig::default();
    minimal.apply_offload_json("{}").unwrap();
    assert!(minimal.ws_mounts.is_empty());
    assert!(minimal.ws_allowed_origins.is_empty());
    assert!(minimal.ws_supported_subprotocols.is_empty());

    let mut cfg = ServerConfig {
        tls: Some(TlsConfig {
            cert_path: "/certs/server.pem".into(),
            key_path: "/certs/server.key".into(),
            ..Default::default()
        }),
        ..Default::default()
    };
    let payload = r#"{
        "ws_allowed_origins": ["https://a.test"],
        "ws_supported_subprotocols": ["json.v1"],
        "ws_mounts": [
            {
                "path_prefix": "/ws/chat/",
                "topic": "chat.room",
                "ping_interval_secs": 10,
                "idle_timeout_secs": 40,
                "fast_connect": true
            }
        ],
        "mtls": {
            "mode": "required",
            "client_ca_path": "/certs/client-ca.pem"
        }
    }"#;
    cfg.apply_offload_json(payload).unwrap();

    assert_eq!(cfg.ws_allowed_origins, vec!["https://a.test".to_string()]);
    assert_eq!(cfg.ws_supported_subprotocols, vec!["json.v1".to_string()]);
    assert_eq!(cfg.ws_mounts.len(), 1);
    let mount = cfg.ws_mounts[0].into_ws_mount(
        &cfg.ws_config,
        &cfg.ws_allowed_origins,
        &cfg.ws_supported_subprotocols,
    );
    assert_eq!(mount.path_prefix, "/ws/chat");
    assert_eq!(mount.topic.as_deref(), Some("chat.room"));
    assert_eq!(mount.allowed_origins, vec!["https://a.test".to_string()]);
    assert_eq!(mount.supported_subprotocols, vec!["json.v1".to_string()]);
    assert_eq!(mount.config.ping_interval, Duration::from_secs(10));
    assert_eq!(mount.config.idle_timeout, Duration::from_secs(40));
    assert!(mount.config.fast_connect);

    let tls = cfg.tls.expect("tls configured");
    assert_eq!(tls.mtls.mode, ClientAuthMode::Required);
    assert_eq!(
        tls.mtls.client_ca_path,
        Some(std::path::PathBuf::from("/certs/client-ca.pem"))
    );

    // When TLS is not configured, mtls in offload JSON is ignored cleanly.
    let mut plaintext = ServerConfig::default();
    plaintext.apply_offload_json(payload).unwrap();
    assert!(plaintext.tls.is_none());
    assert_eq!(plaintext.ws_mounts.len(), 1);
}

#[test]
fn apply_offload_json_and_env_parse_jwks_config() {
    let mut default_cfg = ServerConfig::default();
    assert!(default_cfg.jwks.is_none());
    default_cfg.apply_jwks_env(|_| None);
    assert!(default_cfg.jwks.is_none());

    let offload_payload = r#"{
        "jwks": {
            "jwks_uri": "https://auth.example.com/.well-known/jwks.json",
            "issuers": ["https://auth.example.com"],
            "audiences": ["https://api.example.com"],
            "algorithms": ["RS256", "ES256"],
            "cache_ttl_secs": 120,
            "refresh_cooldown_secs": 5,
            "leeway_secs": 30,
            "protected_prefixes": ["/api"],
            "exclude_paths": ["/healthz", "/metrics"],
            "claims_header": "x-jwt-claims",
            "subject_header": "x-jwt-sub",
            "required": true
        }
    }"#;
    let mut json_cfg = ServerConfig::default();
    json_cfg
        .apply_offload_json(offload_payload)
        .expect("valid jwks offload json");
    let jwks = json_cfg.jwks.expect("jwks populated");
    assert_eq!(
        jwks.jwks_uri.as_deref(),
        Some("https://auth.example.com/.well-known/jwks.json")
    );
    assert_eq!(jwks.issuers, vec!["https://auth.example.com".to_string()]);
    assert_eq!(jwks.audiences, vec!["https://api.example.com".to_string()]);
    assert_eq!(
        jwks.algorithms,
        vec!["RS256".to_string(), "ES256".to_string()]
    );
    assert_eq!(jwks.cache_ttl_secs, 120);
    assert_eq!(jwks.refresh_cooldown_secs, 5);
    assert_eq!(jwks.leeway_secs, 30);
    assert_eq!(jwks.protected_prefixes, vec!["/api".to_string()]);
    assert_eq!(
        jwks.exclude_paths,
        vec!["/healthz".to_string(), "/metrics".to_string()]
    );
    assert_eq!(jwks.claims_header, "x-jwt-claims");
    assert_eq!(jwks.subject_header, "x-jwt-sub");
    assert!(jwks.required);

    let mut env_cfg = ServerConfig::default();
    env_cfg.apply_jwks_env(|key| match key {
        "VERTEBRA_JWKS_URI" => Some("https://idp.test/jwks".to_string()),
        "VERTEBRA_JWKS_ISSUER" => Some("https://idp.test, https://idp2.test".to_string()),
        "VERTEBRA_JWKS_AUDIENCE" => Some("svc-a, svc-b".to_string()),
        "VERTEBRA_JWKS_ALGORITHMS" => Some("ES256, EdDSA".to_string()),
        "VERTEBRA_JWKS_CACHE_TTL_SECS" => Some("600".to_string()),
        "VERTEBRA_JWKS_REFRESH_COOLDOWN_SECS" => Some("15".to_string()),
        "VERTEBRA_JWKS_LEEWAY_SECS" => Some("45".to_string()),
        "VERTEBRA_JWKS_EXCLUDE_PATHS" => Some("/healthz, /public/*".to_string()),
        "VERTEBRA_JWKS_PROTECTED_PREFIXES" => Some("/v1, /v2".to_string()),
        "VERTEBRA_JWKS_CLAIMS_HEADER" => Some("X-Custom-Claims".to_string()),
        "VERTEBRA_JWKS_STATIC_JSON" => Some(r#"{"keys":[]}"#.to_string()),
        _ => None,
    });
    let env_jwks = env_cfg.jwks.expect("env jwks populated");
    assert_eq!(env_jwks.jwks_uri.as_deref(), Some("https://idp.test/jwks"));
    assert_eq!(
        env_jwks.issuers,
        vec![
            "https://idp.test".to_string(),
            "https://idp2.test".to_string()
        ]
    );
    assert_eq!(
        env_jwks.audiences,
        vec!["svc-a".to_string(), "svc-b".to_string()]
    );
    assert_eq!(
        env_jwks.algorithms,
        vec!["ES256".to_string(), "EdDSA".to_string()]
    );
    assert_eq!(env_jwks.cache_ttl_secs, 600);
    assert_eq!(env_jwks.refresh_cooldown_secs, 15);
    assert_eq!(env_jwks.leeway_secs, 45);
    assert_eq!(
        env_jwks.exclude_paths,
        vec!["/healthz".to_string(), "/public/*".to_string()]
    );
    assert_eq!(
        env_jwks.protected_prefixes,
        vec!["/v1".to_string(), "/v2".to_string()]
    );
    assert_eq!(env_jwks.claims_header, "x-custom-claims");
    assert_eq!(env_jwks.static_jwks_json.as_deref(), Some(r#"{"keys":[]}"#));
}

#[test]
fn server_header_and_h1_pipeline_flush_defaults_and_env_parsing() {
    let default_cfg = ServerConfig::default();
    assert!(default_cfg.server_header.is_none());
    assert!(!default_cfg.h1_pipeline_flush);

    let mut cfg = ServerConfig::default();
    cfg.apply_ingress_env(|key| match key {
        "VERTEBRA_SERVER_HEADER" => Some("  vertebra  ".to_string()),
        "VERTEBRA_H1_PIPELINE_FLUSH" => Some("1".to_string()),
        _ => None,
    });
    assert_eq!(
        cfg.server_header.as_ref().and_then(|v| v.to_str().ok()),
        Some("vertebra")
    );
    assert!(cfg.h1_pipeline_flush);

    for invalid in ["", "   ", "vertebra\r\nX-Evil: 1", "bad\x07val", "vért"] {
        let mut invalid_cfg = ServerConfig {
            server_header: Some(http::HeaderValue::from_static("vertebra")),
            ..ServerConfig::default()
        };
        invalid_cfg.apply_ingress_env(|key| match key {
            "VERTEBRA_SERVER_HEADER" => Some(invalid.to_string()),
            "VERTEBRA_H1_PIPELINE_FLUSH" => Some("false".to_string()),
            _ => None,
        });
        assert!(
            invalid_cfg.server_header.is_none(),
            "expected None for {invalid:?}"
        );
        assert!(!invalid_cfg.h1_pipeline_flush);
    }
}

#[test]
fn apply_server_header_injects_only_when_configured_and_absent() {
    let configured = http::HeaderValue::from_static("vertebra");

    let mut empty_headers = http::HeaderMap::new();
    crate::response::apply_server_header(&mut empty_headers, None);
    assert!(!empty_headers.contains_key(http::header::SERVER));

    crate::response::apply_server_header(&mut empty_headers, Some(&configured));
    assert_eq!(empty_headers[http::header::SERVER], "vertebra");

    let mut handler_headers = http::HeaderMap::new();
    handler_headers.insert(
        http::header::SERVER,
        http::HeaderValue::from_static("custom-handler"),
    );
    crate::response::apply_server_header(&mut handler_headers, Some(&configured));
    assert_eq!(handler_headers[http::header::SERVER], "custom-handler");
}

#[tokio::test]
async fn dispatch_request_injects_server_header_on_error_and_routed_responses() {
    use crate::batcher::PendingResponse;
    use crate::dispatcher::Dispatcher;
    use crate::response::handle_buffered;
    use crate::routing::{RouteTable, Router};
    use crate::server::ServerState;
    use bytes::Bytes;
    use std::sync::Arc;

    let mut table = RouteTable::new();
    table.insert("GET", "/hello");
    let router = Arc::new(Router::from_table(table).unwrap());
    let (dispatcher, _) = Dispatcher::new_direct(8);
    let dispatcher = Arc::new(dispatcher);
    let (collector_tx, mut collector_rx) = tokio::sync::mpsc::channel(8);

    let default_state = Arc::new(ServerState::new(
        Arc::clone(&router),
        Arc::clone(&dispatcher),
        Arc::new(ServerConfig::default()),
        vec![collector_tx.clone()],
    ));
    let default_404 = handle_buffered(
        hyper::Request::get("/missing")
            .body(Bytes::new())
            .expect("request"),
        default_state,
    )
    .await
    .unwrap();
    assert_eq!(default_404.status(), http::StatusCode::NOT_FOUND);
    assert!(!default_404.headers().contains_key(http::header::SERVER));

    let state = Arc::new(ServerState::new(
        router,
        dispatcher,
        Arc::new(ServerConfig {
            server_header: Some(http::HeaderValue::from_static("vertebra")),
            ..ServerConfig::default()
        }),
        vec![collector_tx],
    ));

    let error_resp = handle_buffered(
        hyper::Request::get("/missing")
            .body(Bytes::new())
            .expect("request"),
        Arc::clone(&state),
    )
    .await
    .unwrap();
    assert_eq!(error_resp.status(), http::StatusCode::NOT_FOUND);
    assert_eq!(error_resp.headers()[http::header::SERVER], "vertebra");

    let task = tokio::spawn(handle_buffered(
        hyper::Request::get("/hello")
            .body(Bytes::new())
            .expect("request"),
        Arc::clone(&state),
    ));
    let pending = collector_rx.recv().await.expect("routed request");
    pending
        .reply
        .send(PendingResponse::unary(
            200,
            Bytes::new(),
            Bytes::from_static(b"ok"),
        ))
        .unwrap();
    let routed_resp = task.await.unwrap().unwrap();
    assert_eq!(routed_resp.status(), http::StatusCode::OK);
    assert_eq!(routed_resp.headers()[http::header::SERVER], "vertebra");

    let raw_headers =
        vertebra_core::transport::encode_headers_compact(&[("server", "handler-server")]);
    let override_task = tokio::spawn(handle_buffered(
        hyper::Request::get("/hello")
            .body(Bytes::new())
            .expect("request"),
        state,
    ));
    let pending_override = collector_rx.recv().await.expect("routed override");
    pending_override
        .reply
        .send(PendingResponse::unary(
            200,
            Bytes::from(raw_headers),
            Bytes::from_static(b"ok"),
        ))
        .unwrap();
    let override_resp = override_task.await.unwrap().unwrap();
    assert_eq!(
        override_resp.headers()[http::header::SERVER],
        "handler-server"
    );
}

#[test]
fn h2_max_concurrent_streams_defaults_to_200_and_limits_env_parses_connection_and_h2_knobs() {
    let mut cfg = ServerConfig::default();
    assert_eq!(cfg.h2_max_concurrent_streams, Some(200));

    cfg.apply_limits_env(|key| match key {
        "VERTEBRA_MAX_CONNECTIONS" => Some("1024".to_string()),
        "VERTEBRA_H2_MAX_CONCURRENT_STREAMS" => Some("512".to_string()),
        "VERTEBRA_KEEPALIVE_TIMEOUT_MS" => Some("45000".to_string()),
        _ => None,
    });
    assert_eq!(cfg.max_connections, 1024);
    assert_eq!(cfg.h2_max_concurrent_streams, Some(512));
    assert_eq!(cfg.keepalive_timeout, Duration::from_millis(45_000));

    cfg.apply_limits_env(|key| match key {
        "VERTEBRA_H2_MAX_CONCURRENT_STREAMS" => Some("0".to_string()),
        _ => None,
    });
    assert_eq!(cfg.h2_max_concurrent_streams, Some(512));
}

#[test]
fn lame_duck_duration_defaults_to_zero_and_parses_env() {
    let mut cfg = ServerConfig::default();
    assert_eq!(cfg.lame_duck_duration, Duration::ZERO);

    cfg.apply_limits_env(|key| match key {
        "VERTEBRA_LAME_DUCK_DURATION_MS" => Some("2500".to_string()),
        _ => None,
    });
    assert_eq!(cfg.lame_duck_duration, Duration::from_millis(2500));

    cfg.apply_limits_env(|key| match key {
        "VERTEBRA_LAME_DUCK_DURATION_MS" => Some("0".to_string()),
        _ => None,
    });
    assert_eq!(cfg.lame_duck_duration, Duration::ZERO);

    let mut invalid_cfg = ServerConfig::default();
    invalid_cfg.apply_limits_env(|key| match key {
        "VERTEBRA_LAME_DUCK_DURATION_MS" => Some("not-a-number".to_string()),
        _ => None,
    });
    assert_eq!(invalid_cfg.lame_duck_duration, Duration::ZERO);

    let mut negative_cfg = ServerConfig::default();
    negative_cfg.apply_limits_env(|key| match key {
        "VERTEBRA_LAME_DUCK_DURATION_MS" => Some("-500".to_string()),
        _ => None,
    });
    assert_eq!(negative_cfg.lame_duck_duration, Duration::ZERO);

    let mut unset_cfg = ServerConfig::default();
    unset_cfg.apply_limits_env(|_| None);
    assert_eq!(unset_cfg.lame_duck_duration, Duration::ZERO);
}
