use http::{HeaderMap, HeaderName, HeaderValue, StatusCode, header};
use serde::Deserialize;

const CROSS_ORIGIN_RESOURCE_POLICY: HeaderName =
    HeaderName::from_static("cross-origin-resource-policy");
const CROSS_ORIGIN_OPENER_POLICY: HeaderName =
    HeaderName::from_static("cross-origin-opener-policy");
const CROSS_ORIGIN_EMBEDDER_POLICY: HeaderName =
    HeaderName::from_static("cross-origin-embedder-policy");
const SEC_FETCH_DEST: HeaderName = HeaderName::from_static("sec-fetch-dest");

/// Cross-origin embedder policy selected for a frontend deployment.
#[derive(Debug, Default, Clone, Copy, Eq, PartialEq, Deserialize, serde::Serialize)]
#[serde(rename_all = "kebab-case")]
pub enum CrossOriginIsolationMode {
    #[default]
    Off,
    RequireCorp,
    Credentialless,
}

/// Isolation policy for the explicitly selected private frontend mount.
#[derive(Debug, Clone, Deserialize, serde::Serialize)]
#[serde(default, deny_unknown_fields)]
pub struct CrossOriginIsolationPolicy {
    pub mode: CrossOriginIsolationMode,
    pub frontend_prefix: String,
    pub worker_paths: Vec<String>,
    pub shared_asset_prefixes: Vec<String>,
}

impl Default for CrossOriginIsolationPolicy {
    fn default() -> Self {
        Self {
            mode: CrossOriginIsolationMode::Off,
            frontend_prefix: "/".into(),
            worker_paths: Vec::new(),
            shared_asset_prefixes: Vec::new(),
        }
    }
}

impl CrossOriginIsolationPolicy {
    /// Validate the canonical paths carried by the Python offload plan.
    pub fn validate(&self) -> Result<(), String> {
        if !valid_isolation_path(&self.frontend_prefix) {
            return Err(
                "cross-origin isolation requires an absolute, unescaped frontend prefix".into(),
            );
        }
        for path in &self.shared_asset_prefixes {
            if !valid_isolation_path(path)
                || *path == self.frontend_prefix
                || self.relative_path(path).is_none()
            {
                return Err(format!(
                    "shared asset path {path:?} must be below the frontend prefix"
                ));
            }
        }
        for path in &self.worker_paths {
            if !valid_isolation_path(path)
                || path == "/"
                || self.relative_path(path).is_none()
                || self.is_shared(path)
            {
                return Err(format!(
                    "worker path {path:?} must be inside the private frontend scope"
                ));
            }
        }
        Ok(())
    }

    /// Return whether any isolation headers are enabled.
    pub fn enabled(&self) -> bool {
        self.mode != CrossOriginIsolationMode::Off
    }

    /// Match the configured scope at a path segment boundary.
    pub fn relative_path<'a>(&self, path: &'a str) -> Option<&'a str> {
        relative_to_prefix(path, &self.frontend_prefix)
    }

    /// True for an explicitly shared subtree inside the frontend.
    pub fn is_shared(&self, path: &str) -> bool {
        self.shared_asset_prefixes
            .iter()
            .any(|prefix| relative_to_prefix(path, prefix).is_some())
    }

    /// Apply the frontend policy after any static mount headers have been merged.
    pub(crate) fn apply(
        &self,
        path: &str,
        mime: &str,
        request_headers: &HeaderMap,
        status: StatusCode,
        headers: &mut HeaderMap,
    ) {
        if !self.enabled()
            || self.relative_path(path).is_none()
            || self.is_shared(path)
            || !(status.is_success() || status == StatusCode::NOT_MODIFIED)
        {
            return;
        }
        let document = mime == "text/html";
        let explicit_worker = self.worker_paths.iter().any(|worker| worker == path);
        let script = mime == "application/javascript";
        let worker = explicit_worker
            || (script
                && request_headers
                    .get(SEC_FETCH_DEST)
                    .and_then(|value| value.to_str().ok())
                    .is_some_and(|dest| {
                        matches!(dest, "worker" | "sharedworker" | "serviceworker")
                    }));
        if script && !explicit_worker && !varies_on_fetch_destination(headers) {
            headers.append(header::VARY, HeaderValue::from_static("Sec-Fetch-Dest"));
        }
        headers.insert(
            CROSS_ORIGIN_RESOURCE_POLICY,
            HeaderValue::from_static("same-origin"),
        );
        if document {
            headers.insert(
                CROSS_ORIGIN_OPENER_POLICY,
                HeaderValue::from_static("same-origin"),
            );
        } else {
            headers.remove(CROSS_ORIGIN_OPENER_POLICY);
        }
        if document || worker {
            let coep = match self.mode {
                CrossOriginIsolationMode::RequireCorp => "require-corp",
                CrossOriginIsolationMode::Credentialless => "credentialless",
                CrossOriginIsolationMode::Off => return,
            };
            headers.insert(CROSS_ORIGIN_EMBEDDER_POLICY, HeaderValue::from_static(coep));
        } else {
            headers.remove(CROSS_ORIGIN_EMBEDDER_POLICY);
        }
    }
}

fn valid_isolation_path(path: &str) -> bool {
    path == "/"
        || (path.starts_with('/')
            && !path.ends_with('/')
            && !path.contains("//")
            && !path.split('/').any(|segment| matches!(segment, "." | ".."))
            && path
                .bytes()
                .all(|byte| byte.is_ascii_alphanumeric() || b"/._~!$&'()*+,;=:@-".contains(&byte)))
}

fn relative_to_prefix<'a>(path: &'a str, prefix: &str) -> Option<&'a str> {
    if prefix == "/" {
        return Some(path);
    }
    if path == prefix {
        return Some("/");
    }
    path.strip_prefix(prefix)
        .filter(|suffix| suffix.starts_with('/'))
}

fn varies_on_fetch_destination(headers: &HeaderMap) -> bool {
    headers.get_all(header::VARY).iter().any(|value| {
        value.to_str().is_ok_and(|value| {
            value.split(',').any(|field| {
                let field = field.trim();
                field == "*" || field.eq_ignore_ascii_case("sec-fetch-dest")
            })
        })
    })
}
