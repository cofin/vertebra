//! Token-guarded CPU and heap diagnostic profiling endpoints (`profile.rs`).

use std::time::Duration;

use bytes::Bytes;
use http::{HeaderMap, Method, Response, StatusCode};
use http_body_util::Full;
use vertebra_core::util::constant_time_eq;

const MIN_PROFILE_DURATION: Duration = Duration::from_millis(10);
const MAX_PROFILE_DURATION: Duration = Duration::from_millis(5_000);
const DEFAULT_PROFILE_DURATION: Duration = Duration::from_millis(1_000);

/// Configuration for opt-in `/debug/pprof/*` diagnostic endpoints.
#[derive(Debug, Clone, Default)]
pub struct ProfileConfig {
    /// Whether `/debug/pprof/profile` and `/debug/pprof/heap` are active.
    pub enabled: bool,
    /// Required `Authorization: Bearer <token>` secret when `enabled` is true.
    pub bearer_token: Option<String>,
}

impl ProfileConfig {
    /// Verify whether the incoming `Authorization` header matches the configured bearer token in constant time.
    pub fn is_authorized(&self, headers: &HeaderMap) -> bool {
        let Some(ref expected) = self.bearer_token else {
            return false;
        };
        if expected.is_empty() {
            return false;
        }
        let Some(raw_auth) = headers.get("authorization").and_then(|v| v.to_str().ok()) else {
            return false;
        };
        raw_auth
            .strip_prefix("Bearer ")
            .is_some_and(|token| constant_time_eq(token.trim().as_bytes(), expected.as_bytes()))
    }
}

/// Matched `/debug/pprof/*` diagnostic endpoint variant returned by [`ProfileEndpoint::preflight`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ProfileKind {
    /// CPU sampling profile for the requested duration.
    Cpu(Duration),
    /// Heap and process memory snapshot.
    Heap,
}

/// Zero-GIL profiling endpoint handler for `/debug/pprof/profile` and `/debug/pprof/heap`.
pub struct ProfileEndpoint {
    config: ProfileConfig,
}

impl ProfileEndpoint {
    pub fn new(config: ProfileConfig) -> Self {
        Self { config }
    }

    fn is_authorized(&self, headers: &HeaderMap) -> bool {
        self.config.is_authorized(headers)
    }

    /// Match, authorize, and classify `/debug/pprof/*` requests before sampling.
    pub fn preflight(
        &self,
        method: &Method,
        uri_str: &str,
        headers: &HeaderMap,
    ) -> Option<Result<ProfileKind, Response<Full<Bytes>>>> {
        if !self.config.enabled {
            return None;
        }
        let (path, query) = match uri_str.split_once('?') {
            Some((p, q)) => (p, Some(q)),
            None => (uri_str, None),
        };
        let norm_path = vertebra_core::router::collapse_repeated_slashes(path);
        let is_heap = match norm_path.as_ref() {
            "/debug/pprof/profile" => false,
            "/debug/pprof/heap" => true,
            _ => return None,
        };
        if !self.is_authorized(headers) {
            return Some(Err(json_error_response(
                StatusCode::UNAUTHORIZED,
                b"{\"error\":\"unauthorized\"}",
                Some("Bearer realm=\"vertebra-pprof\""),
                None,
            )));
        }
        if *method != Method::GET {
            return Some(Err(json_error_response(
                StatusCode::METHOD_NOT_ALLOWED,
                b"{\"error\":\"method_not_allowed\"}",
                None,
                Some("GET"),
            )));
        }
        if is_heap {
            Some(Ok(ProfileKind::Heap))
        } else {
            Some(Ok(ProfileKind::Cpu(parse_profile_duration(query))))
        }
    }

    /// Asynchronously intercept `/debug/pprof/profile` or `/debug/pprof/heap` requests,
    /// offloading blocking `pprof` CPU sampling and process heap snapshots off the Tokio reactor.
    pub async fn try_handle_async(
        &self,
        uri_str: &str,
        headers: &HeaderMap,
    ) -> Option<Response<Full<Bytes>>> {
        let kind = match self.preflight(&Method::GET, uri_str, headers)? {
            Ok(kind) => kind,
            Err(resp) => return Some(resp),
        };
        Some(match kind {
            ProfileKind::Cpu(duration) => handle_cpu_profile_async(duration).await,
            ProfileKind::Heap => handle_heap_profile_async().await,
        })
    }
}

fn json_error_response(
    status: StatusCode,
    body: &'static [u8],
    www_authenticate: Option<&'static str>,
    allow: Option<&'static str>,
) -> Response<Full<Bytes>> {
    let mut builder = Response::builder()
        .status(status)
        .header("content-type", "application/json")
        .header("cache-control", "no-store");
    if let Some(auth_header) = www_authenticate {
        builder = builder.header("www-authenticate", auth_header);
    }
    if let Some(allow_header) = allow {
        builder = builder.header("allow", allow_header);
    }
    builder
        .body(Full::new(Bytes::from_static(body)))
        .expect("build pprof error response")
}

fn parse_profile_duration(query: Option<&str>) -> Duration {
    let Some(query) = query else {
        return DEFAULT_PROFILE_DURATION;
    };
    let mut selected = None;
    for pair in query.split('&') {
        let Some((key, value)) = pair.split_once('=') else {
            continue;
        };
        match key {
            "duration_ms" => {
                if let Ok(ms) = value.parse::<u64>() {
                    selected = Some(Duration::from_millis(ms));
                }
            }
            "seconds" => {
                if let Ok(secs) = value.parse::<f64>()
                    && secs.is_finite()
                {
                    let ms = (secs.max(0.0) * 1000.0).round().clamp(
                        MIN_PROFILE_DURATION.as_millis() as f64,
                        MAX_PROFILE_DURATION.as_millis() as f64,
                    ) as u64;
                    selected = Some(Duration::from_millis(ms));
                }
            }
            _ => {}
        }
    }
    selected
        .unwrap_or(DEFAULT_PROFILE_DURATION)
        .clamp(MIN_PROFILE_DURATION, MAX_PROFILE_DURATION)
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
struct ProcessMemoryInfo {
    rss_bytes: Option<u64>,
    vm_size_bytes: Option<u64>,
    shared_bytes: Option<u64>,
    data_bytes: Option<u64>,
    page_size_bytes: Option<u64>,
}

#[cfg(target_os = "linux")]
fn parse_linux_statm(statm: &str, page_size_bytes: u64) -> ProcessMemoryInfo {
    let mut fields = statm
        .split_whitespace()
        .filter_map(|part| part.parse::<u64>().ok());
    let vm_pages = fields.next();
    let rss_pages = fields.next();
    let shared_pages = fields.next();
    let _text_pages = fields.next();
    let _lib_pages = fields.next();
    let data_pages = fields.next();
    ProcessMemoryInfo {
        rss_bytes: rss_pages.and_then(|p| p.checked_mul(page_size_bytes)),
        vm_size_bytes: vm_pages.and_then(|p| p.checked_mul(page_size_bytes)),
        shared_bytes: shared_pages.and_then(|p| p.checked_mul(page_size_bytes)),
        data_bytes: data_pages.and_then(|p| p.checked_mul(page_size_bytes)),
        page_size_bytes: Some(page_size_bytes),
    }
}

#[cfg(target_os = "linux")]
fn collect_process_memory_info() -> ProcessMemoryInfo {
    // SAFETY: `sysconf(_SC_PAGESIZE)` is thread-safe and reads an immutable kernel page-size constant.
    let raw_page_size = unsafe { libc::sysconf(libc::_SC_PAGESIZE) };
    let Some(page_size_bytes) = u64::try_from(raw_page_size).ok().filter(|&p| p > 0) else {
        return ProcessMemoryInfo::default();
    };
    let Ok(statm) = std::fs::read_to_string("/proc/self/statm") else {
        return ProcessMemoryInfo {
            page_size_bytes: Some(page_size_bytes),
            ..ProcessMemoryInfo::default()
        };
    };
    parse_linux_statm(&statm, page_size_bytes)
}

#[cfg(target_os = "macos")]
fn collect_process_memory_info() -> ProcessMemoryInfo {
    // SAFETY: `libc::mach_task_basic_info` is a C POD struct whose fields accept any zeroed bit
    // pattern, and `task_info` populates it before any field is read.
    let mut info: libc::mach_task_basic_info = unsafe { std::mem::zeroed() };
    let mut count = libc::MACH_TASK_BASIC_INFO_COUNT;
    // SAFETY: `mach_task_self()` yields the current task port and `info` matches `MACH_TASK_BASIC_INFO_COUNT`.
    #[allow(
        deprecated,
        reason = "macOS task_info uses libc::mach_task_self without adding a mach2 dependency"
    )]
    let kr = unsafe {
        libc::task_info(
            libc::mach_task_self(),
            libc::MACH_TASK_BASIC_INFO,
            (&raw mut info).cast::<libc::integer_t>(),
            &raw mut count,
        )
    };
    if kr != libc::KERN_SUCCESS {
        return ProcessMemoryInfo::default();
    }
    let resident_size = info.resident_size;
    let virtual_size = info.virtual_size;
    ProcessMemoryInfo {
        rss_bytes: Some(resident_size),
        vm_size_bytes: Some(virtual_size),
        shared_bytes: None,
        data_bytes: None,
        page_size_bytes: None,
    }
}

#[cfg(not(any(target_os = "linux", target_os = "macos")))]
fn collect_process_memory_info() -> ProcessMemoryInfo {
    ProcessMemoryInfo::default()
}

/// Capture an on-demand process heap and memory snapshot without global allocation hooks.
pub fn collect_heap_profile() -> serde_json::Value {
    let mem = collect_process_memory_info();
    let allocator_name = if cfg!(feature = "mimalloc") {
        "mimalloc"
    } else {
        "system"
    };
    serde_json::json!({
        "status": "ok",
        "pid": std::process::id(),
        "rss_bytes": mem.rss_bytes,
        "vm_size_bytes": mem.vm_size_bytes,
        "heap": {
            "rss_bytes": mem.rss_bytes,
            "vm_size_bytes": mem.vm_size_bytes,
            "shared_bytes": mem.shared_bytes,
            "data_bytes": mem.data_bytes,
            "page_size_bytes": mem.page_size_bytes,
        },
        "allocator": {
            "name": allocator_name,
            "mimalloc_enabled": cfg!(feature = "mimalloc"),
        },
        "process": {
            "pid": std::process::id(),
            "os": std::env::consts::OS,
            "arch": std::env::consts::ARCH,
        },
    })
}

pub(crate) fn heap_json_response(payload: &serde_json::Value) -> Response<Full<Bytes>> {
    let Ok(body) = serde_json::to_vec(payload) else {
        return json_error_response(
            StatusCode::INTERNAL_SERVER_ERROR,
            b"{\"error\":\"heap profile serialization failed\"}",
            None,
            None,
        );
    };
    Response::builder()
        .status(StatusCode::OK)
        .header("content-type", "application/json")
        .header("x-content-type-options", "nosniff")
        .header("cache-control", "no-store")
        .body(Full::new(Bytes::from(body)))
        .expect("build pprof heap response")
}

pub(crate) async fn handle_heap_profile_async() -> Response<Full<Bytes>> {
    match tokio::task::spawn_blocking(collect_heap_profile).await {
        Ok(payload) => heap_json_response(&payload),
        Err(_) => json_error_response(
            StatusCode::INTERNAL_SERVER_ERROR,
            b"{\"error\":\"heap profile capture failed\"}",
            None,
            None,
        ),
    }
}

#[cfg(not(all(unix, feature = "profiling")))]
pub(crate) async fn handle_cpu_profile_async(_duration: Duration) -> Response<Full<Bytes>> {
    json_error_response(
        StatusCode::NOT_FOUND,
        b"{\"error\":\"profiling feature disabled\"}",
        None,
        None,
    )
}

#[cfg(all(unix, feature = "profiling"))]
enum CpuProfileError {
    Busy,
    Failed,
}

#[cfg(all(unix, feature = "profiling"))]
pub(crate) async fn handle_cpu_profile_async(duration: Duration) -> Response<Full<Bytes>> {
    match tokio::task::spawn_blocking(move || collect_cpu_profile(duration)).await {
        Ok(Ok(bytes)) => Response::builder()
            .status(StatusCode::OK)
            .header("content-type", "application/octet-stream")
            .header("x-content-type-options", "nosniff")
            .header("cache-control", "no-store")
            .body(Full::new(Bytes::from(bytes)))
            .expect("build pprof 200 response"),
        Ok(Err(CpuProfileError::Busy)) => json_error_response(
            StatusCode::CONFLICT,
            b"{\"error\":\"profile_already_in_progress\"}",
            None,
            None,
        ),
        Ok(Err(CpuProfileError::Failed)) | Err(_) => json_error_response(
            StatusCode::INTERNAL_SERVER_ERROR,
            b"{\"error\":\"cpu profile capture failed\"}",
            None,
            None,
        ),
    }
}

#[cfg(all(unix, feature = "profiling"))]
fn collect_cpu_profile(duration: Duration) -> Result<Vec<u8>, CpuProfileError> {
    use pprof::protos::Message;
    use std::sync::{Mutex, TryLockError};

    static PROFILE_LOCK: Mutex<()> = Mutex::new(());
    let _lock = match PROFILE_LOCK.try_lock() {
        Ok(guard) => guard,
        Err(TryLockError::Poisoned(poisoned)) => poisoned.into_inner(),
        Err(TryLockError::WouldBlock) => return Err(CpuProfileError::Busy),
    };

    let builder = pprof::ProfilerGuardBuilder::default().frequency(99);
    #[cfg(any(
        target_arch = "x86_64",
        target_arch = "aarch64",
        target_arch = "riscv64",
        target_arch = "loongarch64"
    ))]
    let builder = builder.blocklist(&["libc", "libgcc", "pthread", "vdso"]);

    let guard = builder.build().map_err(|_| CpuProfileError::Failed)?;
    std::thread::sleep(duration);
    let report = guard
        .report()
        .build()
        .map_err(|_| CpuProfileError::Failed)?;
    let profile = report.pprof().map_err(|_| CpuProfileError::Failed)?;
    let mut encoded = Vec::new();
    profile
        .write_to_vec(&mut encoded)
        .map_err(|_| CpuProfileError::Failed)?;
    Ok(encoded)
}

#[cfg(test)]
mod tests {
    use super::*;
    use http::HeaderValue;
    use http_body_util::BodyExt;

    fn endpoint_with_token(token: &str, enabled: bool) -> ProfileEndpoint {
        ProfileEndpoint::new(ProfileConfig {
            enabled,
            bearer_token: Some(token.to_string()),
        })
    }

    fn auth_headers(token: &str) -> HeaderMap {
        let mut headers = HeaderMap::new();
        headers.insert(
            "authorization",
            HeaderValue::from_str(&format!("Bearer {token}")).unwrap(),
        );
        headers
    }

    #[tokio::test]
    async fn disabled_and_unmatched_paths_return_none() {
        let disabled = endpoint_with_token("secret", false);
        assert!(
            disabled
                .try_handle_async("/debug/pprof/profile", &HeaderMap::new())
                .await
                .is_none()
        );
        assert!(
            disabled
                .try_handle_async("/debug/pprof/heap", &HeaderMap::new())
                .await
                .is_none()
        );

        let enabled = endpoint_with_token("secret", true);
        assert!(
            enabled
                .try_handle_async("/health", &HeaderMap::new())
                .await
                .is_none()
        );
    }

    #[tokio::test]
    async fn auth_checked_before_heap_or_feature_gating() {
        let endpoint = endpoint_with_token("secret-token", true);
        let missing = HeaderMap::new();
        let unauth_profile = endpoint
            .try_handle_async("/debug/pprof/profile", &missing)
            .await
            .expect("intercept profile");
        assert_eq!(unauth_profile.status(), StatusCode::UNAUTHORIZED);
        assert_eq!(
            unauth_profile
                .headers()
                .get("www-authenticate")
                .and_then(|v| v.to_str().ok()),
            Some("Bearer realm=\"vertebra-pprof\"")
        );

        let unauth_heap = endpoint
            .try_handle_async("/debug/pprof/heap", &missing)
            .await
            .expect("intercept heap");
        assert_eq!(unauth_heap.status(), StatusCode::UNAUTHORIZED);
        assert_eq!(
            unauth_heap
                .headers()
                .get("www-authenticate")
                .and_then(|v| v.to_str().ok()),
            Some("Bearer realm=\"vertebra-pprof\"")
        );

        let empty_token = endpoint_with_token("", true);
        let empty_bearer = auth_headers("");
        assert!(!empty_token.config.is_authorized(&empty_bearer));
        assert!(!empty_token.config.is_authorized(&missing));
    }

    #[test]
    fn preflight_distinguishes_cpu_and_heap_kinds() {
        let endpoint = endpoint_with_token("secret-token", true);
        let headers = auth_headers("secret-token");
        assert_eq!(
            endpoint
                .preflight(&Method::GET, "/debug/pprof/heap", &headers)
                .expect("heap matched")
                .expect("heap authorized"),
            ProfileKind::Heap
        );
        assert_eq!(
            endpoint
                .preflight(
                    &Method::GET,
                    "/debug/pprof/profile?duration_ms=75",
                    &headers
                )
                .expect("cpu matched")
                .expect("cpu authorized"),
            ProfileKind::Cpu(Duration::from_millis(75))
        );
        let method_err = endpoint
            .preflight(&Method::POST, "/debug/pprof/profile", &headers)
            .expect("matched")
            .expect_err("POST must be rejected");
        assert_eq!(method_err.status(), StatusCode::METHOD_NOT_ALLOWED);
        assert_eq!(
            method_err
                .headers()
                .get("allow")
                .and_then(|v| v.to_str().ok()),
            Some("GET")
        );
    }

    #[tokio::test]
    async fn authorized_heap_returns_200_json_snapshot() {
        let endpoint = endpoint_with_token("secret-token", true);
        let headers = auth_headers("secret-token");
        let async_resp = endpoint
            .try_handle_async("/debug/pprof/heap", &headers)
            .await
            .expect("intercept heap async");
        assert_eq!(async_resp.status(), StatusCode::OK);
        assert_eq!(
            async_resp
                .headers()
                .get("content-type")
                .and_then(|v| v.to_str().ok()),
            Some("application/json")
        );
        assert_eq!(
            async_resp
                .headers()
                .get("cache-control")
                .and_then(|v| v.to_str().ok()),
            Some("no-store")
        );
        let body = async_resp.into_body().collect().await.unwrap().to_bytes();
        let json: serde_json::Value = serde_json::from_slice(&body).expect("valid heap json");
        assert_eq!(json["status"], "ok");
        assert!(json["heap"].is_object());
        assert!(json["allocator"].is_object());
        #[cfg(target_os = "linux")]
        {
            assert!(json["rss_bytes"].as_u64().unwrap_or(0) > 0);
            assert!(json["vm_size_bytes"].as_u64().unwrap_or(0) > 0);
            assert_eq!(json["heap"]["rss_bytes"], json["rss_bytes"]);
        }
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn parse_linux_statm_converts_pages_to_bytes() {
        let parsed = parse_linux_statm("100 25 10 2 0 15 0\n", 4096);
        assert_eq!(parsed.vm_size_bytes, Some(409_600));
        assert_eq!(parsed.rss_bytes, Some(102_400));
        assert_eq!(parsed.shared_bytes, Some(40_960));
        assert_eq!(parsed.data_bytes, Some(61_440));
        assert_eq!(parsed.page_size_bytes, Some(4096));

        let empty = parse_linux_statm("", 4096);
        assert_eq!(empty.rss_bytes, None);
        assert_eq!(empty.vm_size_bytes, None);
    }

    #[test]
    fn duration_query_is_clamped_between_10ms_and_5000ms() {
        assert_eq!(parse_profile_duration(None), DEFAULT_PROFILE_DURATION);
        assert_eq!(
            parse_profile_duration(Some("duration_ms=1")),
            Duration::from_millis(10)
        );
        assert_eq!(
            parse_profile_duration(Some("duration_ms=99999")),
            Duration::from_millis(5_000)
        );
        assert_eq!(
            parse_profile_duration(Some("duration_ms=250")),
            Duration::from_millis(250)
        );
        assert_eq!(
            parse_profile_duration(Some("seconds=0")),
            Duration::from_millis(10)
        );
        assert_eq!(
            parse_profile_duration(Some("seconds=30")),
            Duration::from_millis(5_000)
        );
        assert_eq!(
            parse_profile_duration(Some("seconds=0.25")),
            Duration::from_millis(250)
        );
        assert_eq!(
            parse_profile_duration(Some("seconds=NaN")),
            DEFAULT_PROFILE_DURATION
        );
    }

    #[cfg(not(all(unix, feature = "profiling")))]
    #[tokio::test]
    async fn unfeatured_profile_returns_404_json() {
        let endpoint = endpoint_with_token("secret-token", true);
        let headers = auth_headers("secret-token");
        let resp = endpoint
            .try_handle_async("/debug/pprof/profile?duration_ms=20", &headers)
            .await
            .expect("intercept profile");
        assert_eq!(resp.status(), StatusCode::NOT_FOUND);
        let body = resp.into_body().collect().await.unwrap().to_bytes();
        assert_eq!(body.as_ref(), b"{\"error\":\"profiling feature disabled\"}");
    }

    #[cfg(all(unix, feature = "profiling"))]
    #[tokio::test]
    async fn featured_profile_captures_non_empty_protobuf_off_reactor() {
        use pprof::protos::Message;

        let endpoint = endpoint_with_token("secret-token", true);
        let headers = auth_headers("secret-token");
        let resp = endpoint
            .try_handle_async("/debug/pprof/profile?duration_ms=30", &headers)
            .await
            .expect("intercept profile");
        assert_eq!(resp.status(), StatusCode::OK);
        assert_eq!(
            resp.headers()
                .get("content-type")
                .and_then(|v| v.to_str().ok()),
            Some("application/octet-stream")
        );
        let body = resp.into_body().collect().await.unwrap().to_bytes();
        assert!(!body.is_empty());
        let decoded = pprof::protos::Profile::parse_from_bytes(&body)
            .expect("response body must be valid pprof protobuf");
        assert!(!decoded.string_table.is_empty());
    }
}
