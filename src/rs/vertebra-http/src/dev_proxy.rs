//! Loopback-only Vite HTTP forwarding for the opted-in frontend.

use std::net::SocketAddr;
use std::path::Path;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use bytes::Bytes;
use http::{
    HeaderMap, HeaderName, HeaderValue, Method, Request, Response, StatusCode, Uri, header,
};
use http_body_util::{BodyExt, Empty, Limited};
use hyper_util::client::legacy::{Client, connect::HttpConnector};
use hyper_util::rt::TokioExecutor;

use crate::assets::{
    AssetBody, CrossOriginIsolationPolicy, StaticAssetResponse, is_protected_build_metadata,
};

const MAX_BODY: usize = 64 * 1024 * 1024;
const REQUEST_TIMEOUT: Duration = Duration::from_secs(15);
const ISOLATION_HEADERS: [&str; 3] = [
    "cross-origin-opener-policy",
    "cross-origin-embedder-policy",
    "cross-origin-resource-policy",
];

pub(crate) struct DevAssetProxy {
    address: SocketAddr,
    client: Client<HttpConnector, Empty<Bytes>>,
    warned_isolation_conflict: AtomicBool,
}

impl DevAssetProxy {
    pub(crate) fn parse_target(target: &str) -> Option<SocketAddr> {
        let address = target.strip_prefix("http://")?.parse::<SocketAddr>().ok()?;
        (address.ip().is_loopback() && address.port() != 0).then_some(address)
    }

    pub(crate) fn new(address: SocketAddr) -> Self {
        Self {
            address,
            client: Client::builder(TokioExecutor::new()).build_http(),
            warned_isolation_conflict: AtomicBool::new(false),
        }
    }

    pub(crate) async fn serve(
        &self,
        request: &http::request::Parts,
        relative: &str,
        document_navigation: bool,
        policy: &CrossOriginIsolationPolicy,
    ) -> Option<StaticAssetResponse> {
        let path = request.uri.path();
        if !matches!(request.method, Method::GET | Method::HEAD)
            || request.headers.contains_key(header::UPGRADE)
            || ["/__vertebra", "/.well-known"]
                .into_iter()
                .any(|namespace| {
                    path == namespace
                        || path
                            .strip_prefix(namespace)
                            .is_some_and(|suffix| suffix.starts_with('/'))
                })
            || is_protected_build_metadata(relative.trim_start_matches('/'))
            || (!document_navigation && !looks_like_asset(relative) && !policy.is_shared(path))
        {
            return None;
        }

        let forwarded = tokio::time::timeout(REQUEST_TIMEOUT, self.forward(request)).await;
        let (mut response, mut mime) = match forwarded {
            Ok(Some(response)) => response,
            _ => {
                return Some(StaticAssetResponse {
                    response: Response::builder()
                        .status(StatusCode::BAD_GATEWAY)
                        .body(AssetBody::Bytes(Bytes::from_static(
                            b"Frontend development server unavailable",
                        )))
                        .unwrap(),
                    mime: "text/plain",
                });
            }
        };
        let status = response.status();
        if status == StatusCode::NOT_FOUND {
            return None;
        }

        let headers = response.headers_mut();
        if status == StatusCode::NOT_MODIFIED && !headers.contains_key(header::CONTENT_TYPE) {
            mime = match Path::new(relative)
                .extension()
                .and_then(|extension| extension.to_str())
            {
                Some("html" | "htm") => "text/html",
                Some("js" | "mjs" | "jsx" | "ts" | "mts" | "tsx") => "application/javascript",
                _ if document_navigation => "text/html",
                _ => mime,
            };
        }
        if (status.is_success() || status == StatusCode::NOT_MODIFIED)
            && is_wasm_representation(request, mime, headers)
        {
            mime = "application/wasm";
            if status != StatusCode::NOT_MODIFIED {
                headers.insert(header::CONTENT_TYPE, HeaderValue::from_static(mime));
            }
        }
        if matches!(mime, "text/html")
            && !document_navigation
            && !relative.ends_with(".html")
            && !relative.ends_with(".htm")
        {
            return None;
        }

        if policy.enabled() {
            let before = ISOLATION_HEADERS
                .map(|name| headers.get_all(name).iter().cloned().collect::<Vec<_>>());
            policy.apply(path, mime, &request.headers, status, headers);
            if before
                .iter()
                .zip(ISOLATION_HEADERS)
                .any(|(original, name)| {
                    !original.is_empty() && !original.iter().eq(headers.get_all(name).iter())
                })
                && !self.warned_isolation_conflict.swap(true, Ordering::Relaxed)
            {
                eprintln!(
                    "[vertebra] warning: replaced conflicting development frontend isolation headers with the Vertebra policy"
                );
            }
        }

        let (parts, body) = response.into_parts();
        Some(StaticAssetResponse {
            response: Response::from_parts(parts, AssetBody::Bytes(body)),
            mime,
        })
    }

    async fn forward(
        &self,
        request: &http::request::Parts,
    ) -> Option<(Response<Bytes>, &'static str)> {
        let target = format!("http://{}{}", self.address, request.uri.path_and_query()?)
            .parse::<Uri>()
            .ok()?;
        let mut outbound = Request::builder()
            .method(request.method.clone())
            .uri(target)
            .body(Empty::new())
            .ok()?;
        for name in [
            header::ACCEPT,
            header::ACCEPT_ENCODING,
            header::CACHE_CONTROL,
            header::IF_MODIFIED_SINCE,
            header::IF_NONE_MATCH,
            header::IF_RANGE,
            header::RANGE,
            SEC_FETCH_DEST,
        ] {
            for value in request.headers.get_all(&name) {
                outbound.headers_mut().append(name.clone(), value.clone());
            }
        }
        let (mut parts, body) = self.client.request(outbound).await.ok()?.into_parts();
        sanitize_response(&mut parts.headers);
        if let Some(target) = parts.headers.get(header::LOCATION) {
            let target = target.to_str().ok()?;
            if !target.starts_with('/')
                || target.starts_with("//")
                || target.contains('\\')
                || target.bytes().any(|byte| byte.is_ascii_control())
            {
                return None;
            }
        }
        let mime = normalized_mime(&parts.headers);
        let bytes = if request.method == Method::HEAD || parts.status == StatusCode::NOT_MODIFIED {
            Bytes::new()
        } else {
            Limited::new(body, MAX_BODY)
                .collect()
                .await
                .ok()?
                .to_bytes()
        };
        Some((Response::from_parts(parts, bytes), mime))
    }
}

const SEC_FETCH_DEST: HeaderName = HeaderName::from_static("sec-fetch-dest");

fn looks_like_asset(relative: &str) -> bool {
    relative.starts_with("/@")
        || relative.starts_with("/node_modules/")
        || Path::new(relative).extension().is_some()
}

fn normalized_mime(headers: &HeaderMap) -> &'static str {
    let supplied = headers
        .get(header::CONTENT_TYPE)
        .and_then(|value| value.to_str().ok())
        .and_then(|value| value.split(';').next())
        .map(str::trim)
        .unwrap_or("");
    if supplied.eq_ignore_ascii_case("text/html") {
        "text/html"
    } else if supplied.eq_ignore_ascii_case("application/javascript")
        || supplied.eq_ignore_ascii_case("text/javascript")
    {
        "application/javascript"
    } else if supplied.eq_ignore_ascii_case("application/wasm") {
        "application/wasm"
    } else {
        "application/octet-stream"
    }
}

fn ends_with_ascii_ci(value: &str, suffix: &str) -> bool {
    let vb = value.as_bytes();
    let sb = suffix.as_bytes();
    vb.len() >= sb.len() && vb[vb.len() - sb.len()..].eq_ignore_ascii_case(sb)
}

fn is_wasm_representation(request: &http::request::Parts, mime: &str, headers: &HeaderMap) -> bool {
    if matches!(mime, "text/html" | "application/javascript") {
        return false;
    }
    if mime == "application/wasm" {
        return true;
    }
    let path = request.uri.path();
    if ends_with_ascii_ci(path, ".wasm") {
        return true;
    }
    let encoding = headers
        .get(header::CONTENT_ENCODING)
        .and_then(|value| value.to_str().ok());
    [
        (".wasm.gz", "gzip"),
        (".wasm.br", "br"),
        (".wasm.zst", "zstd"),
    ]
    .iter()
    .any(|(suffix, compression)| {
        ends_with_ascii_ci(path, suffix)
            && encoding.is_some_and(|enc| enc.eq_ignore_ascii_case(compression))
    })
}

fn sanitize_response(headers: &mut HeaderMap) {
    let hop_by_hop = headers
        .get_all(header::CONNECTION)
        .iter()
        .filter_map(|value| value.to_str().ok())
        .flat_map(|value| value.split(','))
        .filter_map(|name| HeaderName::from_bytes(name.trim().as_bytes()).ok())
        .collect::<Vec<_>>();
    for name in hop_by_hop {
        headers.remove(name);
    }
    for name in [
        header::CONNECTION,
        header::TRANSFER_ENCODING,
        header::TE,
        header::TRAILER,
        header::UPGRADE,
        header::PROXY_AUTHENTICATE,
        header::SET_COOKIE,
        HeaderName::from_static("keep-alive"),
        HeaderName::from_static("proxy-connection"),
    ] {
        headers.remove(name);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_explicit_loopback_http_origins_are_accepted() {
        assert!(DevAssetProxy::parse_target("http://127.0.0.1:5173").is_some());
        assert!(DevAssetProxy::parse_target("http://[::1]:5173").is_some());
        for target in [
            "http://localhost:5173",
            "http://0.0.0.0:5173",
            "http://192.168.0.2:5173",
            "http://127.0.0.1:0",
            "http://127.0.0.1:5173/site",
            "http://user@127.0.0.1:5173",
            "https://127.0.0.1:5173",
        ] {
            assert!(DevAssetProxy::parse_target(target).is_none(), "{target}");
        }
    }

    #[test]
    fn keeps_content_encoding_and_prevents_proxy_hop_or_cookie_forwarding() {
        let mut headers = HeaderMap::new();
        headers.insert(
            header::CONNECTION,
            HeaderValue::from_static("keep-alive, x-remove"),
        );
        headers.insert("x-remove", HeaderValue::from_static("ignored"));
        headers.append(header::SET_COOKIE, HeaderValue::from_static("vite=cookie"));
        headers.insert(header::CONTENT_ENCODING, HeaderValue::from_static("gzip"));
        sanitize_response(&mut headers);
        assert_eq!(headers.len(), 1);
        assert_eq!(headers[header::CONTENT_ENCODING], "gzip");
    }

    #[test]
    fn detects_real_wasm_and_leaves_vite_import_wrappers_as_javascript() {
        let request = |path: &str| {
            Request::builder()
                .uri(path)
                .body(())
                .unwrap()
                .into_parts()
                .0
        };
        let mut headers = HeaderMap::new();
        let mime = "application/octet-stream";
        assert!(is_wasm_representation(
            &request("/src/module.wasm"),
            mime,
            &headers
        ));
        assert!(!is_wasm_representation(
            &request("/src/module.wasm?import"),
            "application/javascript",
            &headers,
        ));
        assert!(!is_wasm_representation(
            &request("/src/module.wasm.gz"),
            mime,
            &headers
        ));
        headers.insert(header::CONTENT_ENCODING, HeaderValue::from_static("gzip"));
        assert!(is_wasm_representation(
            &request("/src/module.wasm.gz"),
            mime,
            &headers
        ));
        assert!(is_wasm_representation(
            &request("/src/MODULE.WASM"),
            mime,
            &HeaderMap::new(),
        ));
        let mut br_headers = HeaderMap::new();
        br_headers.insert(header::CONTENT_ENCODING, HeaderValue::from_static("BR"));
        assert!(is_wasm_representation(
            &request("/src/module.wasm.br"),
            mime,
            &br_headers,
        ));
        assert!(is_wasm_representation(
            &request("/src/module.WASM.BR"),
            mime,
            &br_headers,
        ));
        let mut zst_headers = HeaderMap::new();
        zst_headers.insert(header::CONTENT_ENCODING, HeaderValue::from_static("zstd"));
        assert!(is_wasm_representation(
            &request("/src/module.WASM.ZST"),
            mime,
            &zst_headers,
        ));

        let mut wasm_ct = HeaderMap::new();
        wasm_ct.insert(
            header::CONTENT_TYPE,
            HeaderValue::from_static("Application/WASM; charset=binary"),
        );
        let resolved_mime = normalized_mime(&wasm_ct);
        assert_eq!(resolved_mime, "application/wasm");
        assert!(is_wasm_representation(
            &request("/api/compile"),
            resolved_mime,
            &wasm_ct,
        ));

        let mut isolation = HeaderMap::new();
        isolation.insert(
            "cross-origin-opener-policy",
            HeaderValue::from_static("same-origin"),
        );
        isolation.insert(
            "cross-origin-embedder-policy",
            HeaderValue::from_static("require-corp"),
        );
        isolation.insert(
            "cross-origin-resource-policy",
            HeaderValue::from_static("same-origin"),
        );
        sanitize_response(&mut isolation);
        assert_eq!(isolation["cross-origin-opener-policy"], "same-origin");
        assert_eq!(isolation["cross-origin-embedder-policy"], "require-corp");
        assert_eq!(isolation["cross-origin-resource-policy"], "same-origin");
    }
}
