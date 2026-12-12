//! Matchit-based native HTTP routing with method-tag indexed dispatch.
//!
//! Provides `Router` indexed by standard HTTP method tags `0..=8` plus an
//! extension vector for custom methods, and `RouteTable` for route collection.
//! Mounted sub-application prefixes sit beside the matchit trees and resolve
//! by longest literal prefix, so parent routes of any shape can share a prefix
//! with a mount.

use fnv::FnvHasher;
use matchit::Router as MatchitRouter;
use std::hash::{Hash, Hasher};
use tracing::debug;

/// Stable identifier for a route handler derived via FNV-1a.
pub type HandlerId = u64;

/// High-bit tag identifying pre-indexed mounted sub-application routes in O(1).
pub const MOUNT_HANDLER_BASE: HandlerId = 0xFFFF_0000_0000_0000;

/// Reserved internal handler ID for HTTP diagnostic Z-Pages (`/taskz`, `/statusz`, `/varz`, `/rpcz`, `/brokerz`).
pub const ZPAGES_HANDLER_ID: HandlerId = 0xFFFE_0000_0000_0001;

/// Reserved internal handler ID for the `open`, `frame`, `recheck`, and `close` realtime operations.
pub const REALTIME_HANDLER_ID: HandlerId = 0xFFFE_0000_0000_0002;

/// Reserved internal handler ID for general ASGI 3.0 WebSocket ingress operations.
pub const WEBSOCKET_HANDLER_ID: HandlerId = 0xFFFE_0000_0000_0003;

/// Encode a 0-based mount index into a reserved `HandlerId`.
#[inline]
pub const fn mount_handler_id(mount_index: usize) -> HandlerId {
    MOUNT_HANDLER_BASE | ((mount_index as u64) & 0x0000_FFFF_FFFF_FFFF)
}

/// Standard HTTP method names in tag order (0..=8).
pub const STANDARD_METHODS: [&str; 9] = [
    "GET", "POST", "PUT", "DELETE", "PATCH", "HEAD", "OPTIONS", "TRACE", "CONNECT",
];

/// Map a standard HTTP method name to its tag (0..=8), or 255 for custom.
#[inline]
pub fn standard_method_tag(method: &str) -> u8 {
    match method {
        "GET" | "get" => 0,
        "POST" | "post" => 1,
        "PUT" | "put" => 2,
        "DELETE" | "delete" => 3,
        "PATCH" | "patch" => 4,
        "HEAD" | "head" => 5,
        "OPTIONS" | "options" => 6,
        "TRACE" | "trace" => 7,
        "CONNECT" | "connect" => 8,
        _ => 255,
    }
}

/// Compute a stable `HandlerId` for a (method, path_pattern) pair matching Python `_make_handler_id`.
#[inline]
pub fn handler_id(method: &str, path: &str) -> HandlerId {
    let mut h = FnvHasher::default();
    method.to_ascii_uppercase().hash(&mut h);
    b' '.hash(&mut h);
    path.hash(&mut h);
    h.finish()
}

/// A single route entry ready for insertion into `matchit::Router`.
#[derive(Debug, Clone)]
struct RouteEntry {
    method: String,
    path: String,
    handler_id: HandlerId,
}

/// A mounted sub-application prefix.
#[derive(Debug, Clone)]
struct MountPrefix {
    /// Normalized prefix: empty for the root, otherwise `/segment...` without a trailing slash.
    prefix: Box<str>,
    /// Number of path segments in `prefix`.
    depth: u32,
    handler_id: HandlerId,
}

impl MountPrefix {
    /// Report whether `path` equals the prefix or continues it at a segment boundary.
    ///
    /// A target without a leading slash, such as the empty path of an authority-form `CONNECT`
    /// or the `*` of `OPTIONS *`, falls under no mount.
    #[inline]
    fn covers(&self, path: &str) -> bool {
        path.starts_with('/')
            && path
                .strip_prefix(&*self.prefix)
                .is_some_and(|rest| rest.is_empty() || rest.starts_with('/'))
    }
}

/// Builder for collecting routes prior to compiling into `Router`.
#[derive(Debug, Default)]
pub struct RouteTable {
    entries: Vec<RouteEntry>,
    mounts: Vec<MountPrefix>,
    next_mount_index: usize,
}

impl RouteTable {
    /// Create an empty route table.
    pub fn new() -> Self {
        Self::default()
    }

    /// Register a route, returning its stable `HandlerId`.
    pub fn insert(&mut self, method: &str, path: &str) -> HandlerId {
        let id = handler_id(method, path);
        self.entries.push(RouteEntry {
            method: method.to_ascii_uppercase(),
            path: path.to_owned(),
            handler_id: id,
        });
        id
    }

    /// Register a route with an explicit `HandlerId`.
    pub fn insert_with_id(&mut self, method: &str, path: &str, id: HandlerId) {
        let upper = method.to_ascii_uppercase();
        if self
            .entries
            .iter()
            .any(|e| e.method == upper && e.path == path)
        {
            return;
        }
        self.entries.push(RouteEntry {
            method: upper,
            path: path.to_owned(),
            handler_id: id,
        });
    }

    /// Register a mounted sub-application prefix using the next mount index.
    pub fn insert_mount_prefix(&mut self, prefix: &str) -> HandlerId {
        let idx = self.next_mount_index;
        self.next_mount_index += 1;
        self.insert_mount_prefix_indexed(prefix, idx)
    }

    /// Register a mounted sub-application prefix with an explicit 0-based `mount_index`.
    ///
    /// For every HTTP method, the mount serves the prefix, the prefix with a trailing slash, and
    /// every path below it, longest prefix first. A parent route matching the path takes
    /// precedence, also when only a trailing slash separates them, except a catch-all route whose
    /// fixed part has no more segments than the prefix. A prefix registered twice keeps its first
    /// mount. [`Router::from_table`] rejects a prefix with a path parameter.
    pub fn insert_mount_prefix_indexed(&mut self, prefix: &str, mount_index: usize) -> HandlerId {
        let id = mount_handler_id(mount_index);
        let prefix = normalize_mount_prefix(prefix);
        if !self.mounts.iter().any(|m| *m.prefix == *prefix) {
            self.mounts.push(MountPrefix {
                depth: segment_count(&prefix),
                prefix: prefix.into_boxed_str(),
                handler_id: id,
            });
        }
        id
    }
}

/// Error returned by `Router::lookup` or `Router::lookup_method`.
#[derive(Debug, thiserror::Error)]
pub enum RouterError {
    #[error("no route matched: method={method} path={path}")]
    NotFound { method: String, path: String },
    #[error("method not allowed for path {path}")]
    MethodNotAllowed { path: String, allowed: Vec<String> },
}

/// Outcome of [`Router::resolve_method`].
#[derive(Debug)]
pub enum RouteResolution<'a> {
    /// A route serves the method and path.
    Matched(RouteMatch<'a>),
    /// No route serves the path under any method.
    NotFound,
    /// Other methods serve the path; holds them sorted.
    MethodNotAllowed(Vec<String>),
}

/// Result of a successful route match.
#[derive(Debug)]
pub struct RouteMatch<'a> {
    pub handler_id: HandlerId,
    pub params: matchit::Params<'a, 'a>,
}

impl RouteMatch<'_> {
    /// Encode the matched path parameters for the worker transport.
    ///
    /// Mount matches carry no parameters: the mounted protocol adapter reads the path itself.
    #[inline]
    pub fn encoded_params(&self) -> bytes::Bytes {
        if self.params.is_empty() {
            return bytes::Bytes::new();
        }
        vertebra_core::transport::encode_path_params(self.params.iter())
    }
}

/// Value stored in the matchit trees for a parent route.
#[derive(Debug, Clone, Copy)]
struct RouteTarget {
    handler_id: HandlerId,
    /// Number of segments ahead of the route's catch-all parameter, or `None` without one.
    catch_all_depth: Option<u32>,
}

type MatchedTarget<'r> = matchit::Match<'r, 'r, &'r RouteTarget>;

#[inline]
fn matched(found: MatchedTarget<'_>) -> RouteResolution<'_> {
    RouteResolution::Matched(RouteMatch {
        handler_id: found.value.handler_id,
        params: found.params,
    })
}

/// Method-tag-indexed immutable router.
pub struct Router {
    standard: [Option<MatchitRouter<RouteTarget>>; 9],
    custom: Vec<(Box<str>, MatchitRouter<RouteTarget>)>,
    /// Mount prefixes, longest first and in registration order on ties.
    mounts: Box<[MountPrefix]>,
}

impl Router {
    /// Compile a `Router` from a route table, keeping its mounts.
    ///
    /// # Errors
    ///
    /// Fails when a route path is malformed, two parent routes conflict, or a mount prefix
    /// holds a path parameter.
    pub fn from_table(table: RouteTable) -> Result<Self, Box<dyn std::error::Error + Send + Sync>> {
        let RouteTable {
            entries,
            mut mounts,
            ..
        } = table;
        for mount in &mounts {
            if normalize_typed_path(&mount.prefix)?.contains('{') {
                return Err(format!(
                    "mount prefix {:?} has a path parameter; mount prefixes must be literal paths",
                    &*mount.prefix
                )
                .into());
            }
        }
        mounts.sort_by_key(|mount| std::cmp::Reverse(mount.prefix.len()));

        let mut standard: [Option<MatchitRouter<RouteTarget>>; 9] = Default::default();
        let mut custom: Vec<(Box<str>, MatchitRouter<RouteTarget>)> = Vec::new();

        for entry in entries {
            let normalized = normalize_typed_path(entry.path.as_str())?;
            let target = RouteTarget {
                handler_id: entry.handler_id,
                catch_all_depth: catch_all_depth(&normalized),
            };
            let tag = standard_method_tag(&entry.method);
            if (tag as usize) < 9 {
                let mr = standard[tag as usize].get_or_insert_with(MatchitRouter::new);
                mr.insert(normalized.as_str(), target)?;
            } else {
                let existing = custom
                    .iter_mut()
                    .find(|(m, _)| m.eq_ignore_ascii_case(&entry.method));
                if let Some((_, mr)) = existing {
                    mr.insert(normalized.as_str(), target)?;
                } else {
                    let mut mr = MatchitRouter::new();
                    mr.insert(normalized.as_str(), target)?;
                    custom.push((entry.method.to_ascii_uppercase().into_boxed_str(), mr));
                }
            }
            debug!(
                method = %entry.method,
                path = %entry.path,
                id = entry.handler_id,
                "registered route"
            );
        }

        Ok(Self {
            standard,
            custom,
            mounts: mounts.into_boxed_slice(),
        })
    }

    /// Return sorted HTTP methods whose parent routes match `path`, trailing slashes folded.
    pub fn allowed_methods(&self, path: &str) -> Vec<String> {
        let mut methods: Vec<String> = Vec::new();
        for (idx, slot) in self.standard.iter().enumerate() {
            if let Some(router) = slot
                && find(router, path).is_some()
            {
                methods.push(STANDARD_METHODS[idx].to_owned());
            }
        }
        for (custom_m, router) in &self.custom {
            if find(router, path).is_some() {
                methods.push(custom_m.to_string());
            }
        }
        methods.sort();
        methods
    }

    /// Resolve a route using an `http::Method` without allocating on a miss.
    ///
    /// The ingress hot path calls this so a 404 builds no error strings.
    #[inline]
    pub fn resolve_method<'r>(
        &'r self,
        method: &http::Method,
        path: &'r str,
    ) -> RouteResolution<'r> {
        let m_str = method.as_str();
        self.resolve(standard_method_tag(m_str), m_str, path)
    }

    /// Look up a route using an `http::Method` directly.
    #[inline]
    pub fn lookup_method<'r>(
        &'r self,
        method: &http::Method,
        path: &'r str,
    ) -> Result<RouteMatch<'r>, RouterError> {
        match self.resolve_method(method, path) {
            RouteResolution::Matched(matched) => Ok(matched),
            RouteResolution::NotFound => Err(RouterError::NotFound {
                method: method.as_str().to_owned(),
                path: path.to_owned(),
            }),
            RouteResolution::MethodNotAllowed(allowed) => Err(RouterError::MethodNotAllowed {
                path: path.to_owned(),
                allowed,
            }),
        }
    }

    /// Look up a route by method string and path.
    #[inline]
    pub fn lookup<'r>(
        &'r self,
        method: &str,
        path: &'r str,
    ) -> Result<RouteMatch<'r>, RouterError> {
        match self.resolve(standard_method_tag(method), method, path) {
            RouteResolution::Matched(matched) => Ok(matched),
            RouteResolution::NotFound => Err(RouterError::NotFound {
                method: method.to_ascii_uppercase(),
                path: path.to_owned(),
            }),
            RouteResolution::MethodNotAllowed(allowed) => Err(RouterError::MethodNotAllowed {
                path: path.to_owned(),
                allowed,
            }),
        }
    }

    /// Return the parent route tree for a method.
    #[inline]
    fn tree(&self, tag: u8, method: &str) -> Option<&MatchitRouter<RouteTarget>> {
        if (tag as usize) < 9 {
            self.standard[tag as usize].as_ref()
        } else {
            self.custom
                .iter()
                .find(|(custom_m, _)| custom_m.eq_ignore_ascii_case(method))
                .map(|(_, router)| router)
        }
    }

    /// Return the longest mount whose prefix covers `path`.
    #[inline]
    fn mount_for(&self, path: &str) -> Option<&MountPrefix> {
        self.mounts.iter().find(|mount| mount.covers(path))
    }

    /// Resolve a method tag and path against parent routes, then mounts.
    ///
    /// A parent hit without a catch-all returns before any fold or mount work, and an app
    /// without mounts never scans them. A path ending in slashes that misses, or that reaches a
    /// catch-all, resolves as the path without them, so `/users/` serves `/users`.
    #[inline]
    fn resolve<'r>(&'r self, tag: u8, method: &str, path: &'r str) -> RouteResolution<'r> {
        let tree = self.tree(tag, method);
        let parent = tree.and_then(|router| router.at(path).ok());
        if let Some(found) = parent {
            if found.value.catch_all_depth.is_none() {
                return matched(found);
            }
            if !path.ends_with('/') {
                if self.mounts.is_empty() {
                    return matched(found);
                }
                return self.settle(Some(found), path);
            }
        }
        self.resolve_folded(tree, path)
    }

    /// Fold the trailing slashes of a missed or catch-all path, then settle it against mounts.
    #[inline(never)]
    fn resolve_folded<'r>(
        &'r self,
        tree: Option<&'r MatchitRouter<RouteTarget>>,
        path: &'r str,
    ) -> RouteResolution<'r> {
        let folded = tree.and_then(|router| find_folded(router, path));
        self.settle(folded, path)
    }

    /// Resolve the folded parent outcome against the mount covering `path`.
    ///
    /// A parent route without a catch-all wins. A parent catch-all wins only over a mount whose
    /// prefix has fewer segments than the catch-all's fixed part. Without a parent route, the
    /// mount serves the path, else the other methods that serve it make a 405, or none a 404.
    #[inline(never)]
    fn settle<'r>(
        &'r self,
        parent: Option<MatchedTarget<'r>>,
        path: &'r str,
    ) -> RouteResolution<'r> {
        let mount = if self.mounts.is_empty() {
            None
        } else {
            self.mount_for(path)
        };
        match (parent, mount) {
            (Some(found), Some(mount))
                if found
                    .value
                    .catch_all_depth
                    .is_some_and(|depth| depth <= mount.depth) =>
            {
                mount_match(mount)
            }
            (Some(found), _) => matched(found),
            (None, Some(mount)) => mount_match(mount),
            (None, None) => {
                let allowed = self.allowed_methods(path);
                if allowed.is_empty() {
                    RouteResolution::NotFound
                } else {
                    RouteResolution::MethodNotAllowed(allowed)
                }
            }
        }
    }
}

#[inline]
fn mount_match(mount: &MountPrefix) -> RouteResolution<'_> {
    RouteResolution::Matched(RouteMatch {
        handler_id: mount.handler_id,
        params: matchit::Params::new(),
    })
}

/// Match `path` in one parent tree, folding trailing slashes on a miss or a catch-all hit.
#[inline]
fn find<'r>(router: &'r MatchitRouter<RouteTarget>, path: &'r str) -> Option<MatchedTarget<'r>> {
    match router.at(path) {
        Ok(found) if found.value.catch_all_depth.is_none() || !path.ends_with('/') => Some(found),
        _ => find_folded(router, path),
    }
}

/// Match the forms of `path` without its trailing slashes; see [`trailing_slash_forms`].
///
/// The single-slash form serves only a route without a catch-all, so a catch-all never
/// captures a trailing slash.
#[inline(never)]
fn find_folded<'r>(
    router: &'r MatchitRouter<RouteTarget>,
    path: &'r str,
) -> Option<MatchedTarget<'r>> {
    let (single, bare) = trailing_slash_forms(path)?;
    if let Some(single) = single
        && let Ok(found) = router.at(single)
        && found.value.catch_all_depth.is_none()
    {
        return Some(found);
    }
    router.at(bare).ok()
}

/// Return the forms a request path ending in slashes folds onto, as slices of `path`.
///
/// Returns `None` unless `path` starts with `/`, ends with `/`, and is longer than `/`.
/// Otherwise returns the path cut to one trailing slash when it ends with several, then the
/// path without trailing slashes, which is `/` when only slashes remain.
#[inline]
pub(crate) fn trailing_slash_forms(path: &str) -> Option<(Option<&str>, &str)> {
    if path.len() < 2 || !path.starts_with('/') || !path.ends_with('/') {
        return None;
    }
    let bare_len = path.trim_end_matches('/').len();
    if bare_len == 0 {
        return Some((None, &path[..1]));
    }
    let single = (bare_len + 1 < path.len()).then(|| &path[..=bare_len]);
    Some((single, &path[..bare_len]))
}

/// Normalize path parameters into matchit syntax.
pub fn normalize_typed_path(
    path: &str,
) -> Result<String, Box<dyn std::error::Error + Send + Sync>> {
    vertebra_core::router::normalize_typed_path(path)
        .map_err(|e| Box::new(e) as Box<dyn std::error::Error + Send + Sync>)
}

/// Normalize a mount prefix to `""` for the root or `/segment...` without a trailing slash.
fn normalize_mount_prefix(prefix: &str) -> String {
    let trimmed = prefix.trim().trim_end_matches('/');
    if trimmed.is_empty() || trimmed.starts_with('/') {
        trimmed.to_owned()
    } else {
        format!("/{trimmed}")
    }
}

/// Count the segments of a normalized path or prefix that carries no trailing slash.
fn segment_count(path: &str) -> u32 {
    u32::try_from(path.matches('/').count()).unwrap_or(u32::MAX)
}

/// Return the number of segments ahead of the catch-all of a normalized route path.
fn catch_all_depth(normalized: &str) -> Option<u32> {
    let (head, last) = normalized.rsplit_once('/')?;
    last.starts_with("{*").then(|| segment_count(head))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn handler_id_reference_values() {
        assert_eq!(handler_id("GET", "/users/{id}"), 12798828550840791120);
        assert_eq!(handler_id("POST", "/api/v1/items"), 1576413124061346619);
        assert_eq!(handler_id("DELETE", "/healthz"), 17830759806517673951);
    }

    #[test]
    fn resolve_method_distinguishes_miss_and_wrong_method() {
        let mut table = RouteTable::new();
        table.insert_with_id("GET", "/items/{id}", 7);
        let router = Router::from_table(table).unwrap();
        assert!(matches!(
            router.resolve_method(&http::Method::GET, "/items/3"),
            RouteResolution::Matched(RouteMatch { handler_id: 7, .. })
        ));
        assert!(matches!(
            router.resolve_method(&http::Method::GET, "/nothing"),
            RouteResolution::NotFound
        ));
        match router.resolve_method(&http::Method::POST, "/items/3") {
            RouteResolution::MethodNotAllowed(allowed) => assert_eq!(allowed, ["GET"]),
            other => panic!("expected MethodNotAllowed, got {other:?}"),
        }
    }

    #[test]
    fn zpages_handler_id_is_distinct_from_mount_range() {
        assert_ne!(ZPAGES_HANDLER_ID, MOUNT_HANDLER_BASE);
        assert_ne!(ZPAGES_HANDLER_ID & MOUNT_HANDLER_BASE, MOUNT_HANDLER_BASE);
        assert_ne!(REALTIME_HANDLER_ID, ZPAGES_HANDLER_ID);
        assert_ne!(REALTIME_HANDLER_ID & MOUNT_HANDLER_BASE, MOUNT_HANDLER_BASE);
        assert_ne!(WEBSOCKET_HANDLER_ID, ZPAGES_HANDLER_ID);
        assert_ne!(WEBSOCKET_HANDLER_ID, REALTIME_HANDLER_ID);
        assert_ne!(
            WEBSOCKET_HANDLER_ID & MOUNT_HANDLER_BASE,
            MOUNT_HANDLER_BASE
        );
    }
}
