//! Matchit-based native HTTP routing with method-tag indexed dispatch.
//!
//! Provides `Router` indexed by standard HTTP method tags `0..=9`, an `ANY`
//! wildcard tree, and an extension vector for custom methods, along with
//! `RouteTable` for route collection. Mounted sub-application prefixes sit
//! beside the matchit trees and resolve by specificity, supporting both static
//! and typed parameterized mount prefixes.

use crate::util::{FNV_OFFSET_BASIS, FNV_PRIME, fnv1a_64_extend};
use matchit::Router as MatchitRouter;
use std::borrow::Cow;
use std::cmp::Reverse;
use std::fmt;

/// Syntax error returned by [`normalize_typed_path`] or invalid mount prefix parsing.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PathSyntaxError {
    InvalidParam { segment: String },
    InvalidParamType { segment: String, param_type: String },
}

impl fmt::Display for PathSyntaxError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            PathSyntaxError::InvalidParam { segment } => {
                write!(f, "invalid typed param segment: {segment}")
            }
            PathSyntaxError::InvalidParamType {
                segment,
                param_type,
            } => write!(
                f,
                "invalid typed param type '{param_type}' in segment: {segment}"
            ),
        }
    }
}

impl std::error::Error for PathSyntaxError {}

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

/// Reserved internal handler ID for discovery endpoints.
pub const DISCOVERY_HANDLER_ID: HandlerId = 0xFFFE_0000_0000_0004;

/// Reserved internal handler ID for HTTP/3 WebTransport SHM worker operations.
pub const WEBTRANSPORT_HANDLER_ID: HandlerId = 0xFFFE_0000_0000_0005;

/// Return `true` if `id` is one of the reserved internal handler IDs.
#[inline]
pub const fn is_reserved_handler_id(id: HandlerId) -> bool {
    matches!(
        id,
        ZPAGES_HANDLER_ID
            | REALTIME_HANDLER_ID
            | WEBSOCKET_HANDLER_ID
            | DISCOVERY_HANDLER_ID
            | WEBTRANSPORT_HANDLER_ID
    )
}

/// Encode a 0-based mount index into a reserved `HandlerId`.
#[inline]
pub const fn mount_handler_id(mount_index: usize) -> HandlerId {
    MOUNT_HANDLER_BASE | ((mount_index as u64) & 0x0000_FFFF_FFFF_FFFF)
}

/// Standard HTTP method names in tag order (0..=9).
pub const STANDARD_METHODS: [&str; 10] = [
    "GET", "POST", "PUT", "DELETE", "PATCH", "HEAD", "OPTIONS", "TRACE", "CONNECT", "QUERY",
];

/// Map a standard HTTP method name to its tag (0..=9), or 255 for custom.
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
        "QUERY" | "query" => 9,
        _ if method.eq_ignore_ascii_case("QUERY") => 9,
        _ => 255,
    }
}

/// Compute a stable `HandlerId` for a (method, path_pattern) pair matching Python `make_handler_id`.
#[inline]
pub fn handler_id(method: &str, path: &str) -> HandlerId {
    let mut hash = FNV_OFFSET_BASIS;
    for b in method.bytes() {
        hash ^= u64::from(b.to_ascii_uppercase());
        hash = hash.wrapping_mul(FNV_PRIME);
    }
    hash = fnv1a_64_extend(hash, &[0xff, b' ']);
    hash = fnv1a_64_extend(hash, path.as_bytes());
    fnv1a_64_extend(hash, &[0xff])
}

/// Collapse any run of two or more `/` characters into a single `/`.
///
/// Preserves a single trailing `/` when the input ended with `/`. Returns
/// [`Cow::Borrowed`] when no `//` exists to keep the clean-path hot path
/// allocation-free.
#[inline]
pub fn collapse_repeated_slashes(path: &str) -> Cow<'_, str> {
    if !path.contains("//") {
        return Cow::Borrowed(path);
    }
    let mut out = String::with_capacity(path.len());
    let mut prev_slash = false;
    for ch in path.chars() {
        if ch == '/' {
            if !prev_slash {
                out.push('/');
                prev_slash = true;
            }
        } else {
            out.push(ch);
            prev_slash = false;
        }
    }
    Cow::Owned(out)
}

/// Normalize a request path following Litestar path normalization rules.
///
/// Returns `Cow::Borrowed("/")` when `path` is empty; otherwise collapses
/// repeated slashes and strips a trailing `/` when `len > 1`, keeping `"/"`
/// for the root path.
#[inline]
pub fn normalize_request_path(path: &str) -> Cow<'_, str> {
    if path.is_empty() {
        return Cow::Borrowed("/");
    }
    match collapse_repeated_slashes(path) {
        Cow::Borrowed(s) => {
            if s.len() > 1 && s.ends_with('/') {
                Cow::Borrowed(&s[..s.len() - 1])
            } else {
                Cow::Borrowed(s)
            }
        }
        Cow::Owned(mut s) => {
            if s.len() > 1 && s.ends_with('/') {
                s.pop();
            }
            Cow::Owned(s)
        }
    }
}

/// Normalize typed path parameters (`:name`, `*rest`, `{id:int}`, `{rest:path}`) into matchit syntax.
pub fn normalize_typed_path(path: &str) -> Result<String, PathSyntaxError> {
    if !path.contains('{') && !path.contains(':') && !path.contains('*') {
        return Ok(path.to_string());
    }

    let mut segments = Vec::new();
    for segment in path.split('/') {
        if let Some(normalized) = normalize_typed_segment(segment)? {
            segments.push(normalized);
        } else {
            segments.push(segment.to_string());
        }
    }

    Ok(segments.join("/"))
}

fn normalize_typed_segment(segment: &str) -> Result<Option<String>, PathSyntaxError> {
    if let Some(name) = segment.strip_prefix(':') {
        let name = name.trim();
        if name.is_empty() {
            return Err(PathSyntaxError::InvalidParam {
                segment: segment.to_string(),
            });
        }
        return Ok(Some(format!("{{{name}}}")));
    }
    if let Some(name) = segment.strip_prefix('*') {
        let name = name.trim();
        if name.is_empty() {
            return Err(PathSyntaxError::InvalidParam {
                segment: segment.to_string(),
            });
        }
        return Ok(Some(format!("{{*{name}}}")));
    }
    if segment.contains('{') || segment.contains('}') {
        if !(segment.starts_with('{') && segment.ends_with('}')) {
            return Err(PathSyntaxError::InvalidParam {
                segment: segment.to_string(),
            });
        }
        let inner = &segment[1..segment.len() - 1];
        if inner.contains('{') || inner.contains('}') {
            return Err(PathSyntaxError::InvalidParam {
                segment: segment.to_string(),
            });
        }
        let mut parts = inner.splitn(2, ':');
        let name = parts.next().unwrap_or("").trim();
        if name.is_empty() {
            return Err(PathSyntaxError::InvalidParam {
                segment: segment.to_string(),
            });
        }

        if let Some(param_type) = parts.next() {
            let param_type = param_type.trim();
            if param_type.eq_ignore_ascii_case("path") {
                return Ok(Some(format!("{{*{name}}}")));
            }
            if !is_valid_param_type(param_type) {
                return Err(PathSyntaxError::InvalidParamType {
                    segment: segment.to_string(),
                    param_type: param_type.to_string(),
                });
            }
        }

        return Ok(Some(format!("{{{name}}}")));
    }

    Ok(None)
}

fn is_valid_param_type(param_type: &str) -> bool {
    !param_type.is_empty()
        && param_type
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || byte == b'_' || byte == b'-')
}

/// Matched path parameters supporting zero-copy borrowed views and owned storage
/// for collapsed paths.
#[derive(Debug, Default)]
pub enum MatchedParams<'a> {
    #[default]
    Empty,
    Matchit(matchit::Params<'a, 'a>),
    BorrowedPairs(Vec<(&'a str, &'a str)>),
    OwnedPairs(Vec<(String, String)>),
}

impl<'a> MatchedParams<'a> {
    /// Return `true` when no path parameters were captured.
    #[inline]
    pub fn is_empty(&self) -> bool {
        match self {
            MatchedParams::Empty => true,
            MatchedParams::Matchit(params) => params.is_empty(),
            MatchedParams::BorrowedPairs(pairs) => pairs.is_empty(),
            MatchedParams::OwnedPairs(pairs) => pairs.is_empty(),
        }
    }

    /// Return the number of captured path parameters.
    #[inline]
    pub fn len(&self) -> usize {
        match self {
            MatchedParams::Empty => 0,
            MatchedParams::Matchit(params) => params.len(),
            MatchedParams::BorrowedPairs(pairs) => pairs.len(),
            MatchedParams::OwnedPairs(pairs) => pairs.len(),
        }
    }

    /// Look up a captured parameter value by name.
    #[inline]
    pub fn get(&self, key: &str) -> Option<&str> {
        match self {
            MatchedParams::Empty => None,
            MatchedParams::Matchit(params) => params.get(key),
            MatchedParams::BorrowedPairs(pairs) => {
                pairs.iter().find(|(k, _)| *k == key).map(|(_, v)| *v)
            }
            MatchedParams::OwnedPairs(pairs) => pairs
                .iter()
                .find(|(k, _)| k.as_str() == key)
                .map(|(_, v)| v.as_str()),
        }
    }

    /// Iterate over captured `(name, value)` pairs.
    #[inline]
    pub fn iter(&self) -> MatchedParamsIter<'_> {
        let inner = match self {
            MatchedParams::Empty => MatchedParamsIterInner::Empty,
            MatchedParams::Matchit(params) => MatchedParamsIterInner::Matchit(params.iter()),
            MatchedParams::BorrowedPairs(pairs) => MatchedParamsIterInner::Borrowed(pairs.iter()),
            MatchedParams::OwnedPairs(pairs) => MatchedParamsIterInner::Owned(pairs.iter()),
        };
        MatchedParamsIter { inner }
    }

    /// Append all captured parameters into `out` in canonical compact wire format:
    /// `[name_len: u8][name][value_len: u16 LE][value]`.
    #[inline]
    pub fn encode_compact_into(&self, out: &mut Vec<u8>) {
        for (k, v) in self.iter() {
            let _ = crate::transport::push_compact_pair(out, k.as_bytes(), v.as_bytes());
        }
    }

    fn into_owned_pairs<'out>(self) -> MatchedParams<'out> {
        match self {
            MatchedParams::Empty => MatchedParams::Empty,
            MatchedParams::Matchit(params) => {
                if params.is_empty() {
                    MatchedParams::Empty
                } else {
                    MatchedParams::OwnedPairs(
                        params
                            .iter()
                            .map(|(k, v)| (k.to_owned(), v.to_owned()))
                            .collect(),
                    )
                }
            }
            MatchedParams::BorrowedPairs(pairs) => {
                if pairs.is_empty() {
                    MatchedParams::Empty
                } else {
                    MatchedParams::OwnedPairs(
                        pairs
                            .into_iter()
                            .map(|(k, v)| (k.to_owned(), v.to_owned()))
                            .collect(),
                    )
                }
            }
            MatchedParams::OwnedPairs(pairs) => {
                if pairs.is_empty() {
                    MatchedParams::Empty
                } else {
                    MatchedParams::OwnedPairs(pairs)
                }
            }
        }
    }
}

/// Iterator over [`MatchedParams`] yielding `(&str, &str)` pairs.
pub struct MatchedParamsIter<'a> {
    inner: MatchedParamsIterInner<'a>,
}

enum MatchedParamsIterInner<'a> {
    Empty,
    Matchit(matchit::ParamsIter<'a, 'a, 'a>),
    Borrowed(std::slice::Iter<'a, (&'a str, &'a str)>),
    Owned(std::slice::Iter<'a, (String, String)>),
}

impl<'a> Iterator for MatchedParamsIter<'a> {
    type Item = (&'a str, &'a str);

    #[inline]
    fn next(&mut self) -> Option<Self::Item> {
        match &mut self.inner {
            MatchedParamsIterInner::Empty => None,
            MatchedParamsIterInner::Matchit(iter) => iter.next(),
            MatchedParamsIterInner::Borrowed(iter) => iter.next().copied(),
            MatchedParamsIterInner::Owned(iter) => {
                iter.next().map(|(k, v)| (k.as_str(), v.as_str()))
            }
        }
    }
}

/// A single route entry ready for insertion into `matchit::Router`.
#[derive(Debug, Clone)]
struct RouteEntry {
    method: String,
    path: String,
    handler_id: HandlerId,
}

/// A raw mount registration stored in [`RouteTable`] prior to compilation.
#[derive(Debug, Clone)]
struct MountEntry {
    prefix: Box<str>,
    handler_id: HandlerId,
    registration_order: usize,
}

/// Parameter validation predicate for a parameterized mount segment.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum MountParamType {
    Str,
    Int,
    U64,
    Float,
    Bool,
    Uuid,
}

impl MountParamType {
    #[inline]
    fn matches(self, value: &str) -> bool {
        match self {
            MountParamType::Str => !value.is_empty(),
            MountParamType::Int => value.parse::<i64>().is_ok(),
            MountParamType::U64 => value.parse::<u64>().is_ok(),
            MountParamType::Float => value.parse::<f64>().is_ok_and(f64::is_finite),
            MountParamType::Bool => matches!(value, "true" | "false" | "1" | "0"),
            MountParamType::Uuid => is_valid_uuid(value),
        }
    }
}

#[inline]
fn is_valid_uuid(s: &str) -> bool {
    let b = s.as_bytes();
    match b.len() {
        32 => b.iter().all(u8::is_ascii_hexdigit),
        36 => {
            b[8] == b'-'
                && b[13] == b'-'
                && b[18] == b'-'
                && b[23] == b'-'
                && b.iter()
                    .enumerate()
                    .all(|(i, byte)| matches!(i, 8 | 13 | 18 | 23) || byte.is_ascii_hexdigit())
        }
        _ => false,
    }
}

/// A single segment in a parameterized mount prefix.
#[derive(Debug, Clone)]
enum MountSegment {
    Static(Box<str>),
    Param {
        name: Box<str>,
        param_type: MountParamType,
    },
}

/// Compiled representation of a mount prefix.
#[derive(Debug, Clone)]
enum MountKind {
    Static,
    Parameterized(Box<[MountSegment]>),
}

/// A compiled mounted sub-application prefix.
#[derive(Debug, Clone)]
struct MountPrefix {
    /// Normalized prefix: empty for the root, otherwise `/segment...` without a trailing slash.
    prefix: Box<str>,
    /// Total number of path segments in `prefix`.
    depth: u32,
    /// Number of literal (non-parameter) segments in `prefix`.
    static_segments: u32,
    /// Zero-based registration order for deterministic tie-breaking.
    registration_order: usize,
    handler_id: HandlerId,
    kind: MountKind,
}

impl MountPrefix {
    #[inline]
    fn is_static(&self) -> bool {
        matches!(self.kind, MountKind::Static)
    }

    #[inline]
    fn static_byte_len(&self) -> usize {
        if self.is_static() {
            self.prefix.len()
        } else {
            0
        }
    }

    /// Report whether a static prefix covers `path` at a segment boundary.
    ///
    /// A target without a leading slash, such as the empty path of an authority-form `CONNECT`
    /// or the `*` of `OPTIONS *`, falls under no mount.
    #[inline]
    fn covers_static(&self, path: &str) -> bool {
        path.starts_with('/')
            && path
                .strip_prefix(&*self.prefix)
                .is_some_and(|rest| rest.is_empty() || rest.starts_with('/'))
    }

    /// Match `path` against this mount prefix, returning captured parameters and
    /// the matched prefix length in bytes.
    #[inline]
    fn match_path<'r>(&'r self, path: &'r str) -> Option<(MatchedParams<'r>, usize)> {
        match &self.kind {
            MountKind::Static => {
                if self.covers_static(path) {
                    Some((MatchedParams::Empty, self.prefix.len()))
                } else {
                    None
                }
            }
            MountKind::Parameterized(segments) => match_param_segments(segments, path),
        }
    }
}

fn match_param_segments<'r>(
    segments: &'r [MountSegment],
    path: &'r str,
) -> Option<(MatchedParams<'r>, usize)> {
    if !path.starts_with('/') {
        return None;
    }
    let bytes = path.as_bytes();
    let mut pos = 0usize;
    let mut params: Vec<(&'r str, &'r str)> = Vec::new();

    for segment in segments {
        if bytes.get(pos) != Some(&b'/') {
            return None;
        }
        let seg_start = pos + 1;
        let seg_end = match path[seg_start..].find('/') {
            Some(rel) => seg_start + rel,
            None => path.len(),
        };
        let seg_val = &path[seg_start..seg_end];
        if seg_val.is_empty() {
            return None;
        }
        match segment {
            MountSegment::Static(expected) => {
                if seg_val != &**expected {
                    return None;
                }
            }
            MountSegment::Param { name, param_type } => {
                if !param_type.matches(seg_val) {
                    return None;
                }
                params.push((name, seg_val));
            }
        }
        pos = seg_end;
    }

    Some((MatchedParams::BorrowedPairs(params), pos))
}

fn compile_mount(
    normalized_prefix: &str,
    handler_id: HandlerId,
    registration_order: usize,
) -> Result<MountPrefix, PathSyntaxError> {
    if normalized_prefix.is_empty() {
        return Ok(MountPrefix {
            prefix: Box::from(""),
            depth: 0,
            static_segments: 0,
            registration_order,
            handler_id,
            kind: MountKind::Static,
        });
    }

    let mut segments = Vec::new();
    let mut static_segments: u32 = 0;
    let mut has_param = false;

    for raw_seg in normalized_prefix[1..].split('/') {
        if raw_seg.contains('{') || raw_seg.contains('}') {
            if !(raw_seg.starts_with('{') && raw_seg.ends_with('}')) {
                return Err(PathSyntaxError::InvalidParam {
                    segment: raw_seg.to_owned(),
                });
            }
            let inner = &raw_seg[1..raw_seg.len() - 1];
            if inner.contains('{') || inner.contains('}') {
                return Err(PathSyntaxError::InvalidParam {
                    segment: raw_seg.to_owned(),
                });
            }
            let mut parts = inner.splitn(2, ':');
            let name = parts.next().unwrap_or("").trim();
            if name.is_empty() || name.starts_with('*') {
                return Err(PathSyntaxError::InvalidParam {
                    segment: raw_seg.to_owned(),
                });
            }
            let param_type = match parts.next().map(str::trim) {
                None | Some("str" | "string") => MountParamType::Str,
                Some("int" | "i64") => MountParamType::Int,
                Some("u64") => MountParamType::U64,
                Some("float" | "f64") => MountParamType::Float,
                Some("bool") => MountParamType::Bool,
                Some("uuid") => MountParamType::Uuid,
                Some("decimal" | "date" | "datetime" | "time" | "timedelta") => MountParamType::Str,
                Some(p) if p.eq_ignore_ascii_case("path") => {
                    return Err(PathSyntaxError::InvalidParamType {
                        segment: raw_seg.to_owned(),
                        param_type: p.to_owned(),
                    });
                }
                Some(other) if is_valid_param_type(other) => MountParamType::Str,
                Some(other) => {
                    return Err(PathSyntaxError::InvalidParamType {
                        segment: raw_seg.to_owned(),
                        param_type: other.to_owned(),
                    });
                }
            };
            has_param = true;
            segments.push(MountSegment::Param {
                name: name.to_owned().into_boxed_str(),
                param_type,
            });
        } else {
            static_segments = static_segments.saturating_add(1);
            segments.push(MountSegment::Static(raw_seg.to_owned().into_boxed_str()));
        }
    }

    let depth = u32::try_from(segments.len()).unwrap_or(u32::MAX);
    let kind = if has_param {
        MountKind::Parameterized(segments.into_boxed_slice())
    } else {
        MountKind::Static
    };

    Ok(MountPrefix {
        prefix: normalized_prefix.to_owned().into_boxed_str(),
        depth,
        static_segments,
        registration_order,
        handler_id,
        kind,
    })
}

fn sort_mounts(mounts: &mut [MountPrefix]) {
    mounts.sort_by_key(|mount| {
        (
            Reverse(mount.static_segments),
            Reverse(mount.depth),
            Reverse(mount.is_static()),
            Reverse(mount.static_byte_len()),
            mount.registration_order,
        )
    });
}

/// Builder for collecting routes prior to compiling into [`Router`].
#[derive(Debug, Default)]
pub struct RouteTable {
    entries: Vec<RouteEntry>,
    mounts: Vec<MountEntry>,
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
    /// every path below it, most specific prefix first. A parent route matching the path takes
    /// precedence, also when only a trailing slash separates them, except a catch-all route whose
    /// fixed part has no more segments than the prefix. A prefix registered twice keeps its first
    /// mount. Both static prefixes and typed parameterized prefixes (such as
    /// `/tenants/{tenant_id:int}`) are supported.
    pub fn insert_mount_prefix_indexed(&mut self, prefix: &str, mount_index: usize) -> HandlerId {
        let id = mount_handler_id(mount_index);
        let prefix = normalize_mount_prefix(prefix);
        if !self.mounts.iter().any(|m| *m.prefix == *prefix) {
            let registration_order = self.mounts.len();
            self.mounts.push(MountEntry {
                prefix: prefix.into_boxed_str(),
                handler_id: id,
                registration_order,
            });
        }
        id
    }
}

/// Error returned by [`Router::lookup`].
#[derive(Debug, thiserror::Error)]
pub enum RouterError {
    #[error("no route matched: method={method} path={path}")]
    NotFound { method: String, path: String },
    #[error("method not allowed for path {path}")]
    MethodNotAllowed { path: String, allowed: Vec<String> },
}

/// Outcome of [`Router::resolve_method`] or [`Router::resolve_str`].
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
    pub params: MatchedParams<'a>,
    pub matched_prefix_len: Option<usize>,
}

impl RouteMatch<'_> {
    /// Encode the matched path parameters for the worker transport.
    ///
    /// Static mount matches carry no parameters; parameterized mount matches
    /// encode their captured prefix parameters in canonical compact wire format.
    #[inline]
    pub fn encoded_params(&self) -> bytes::Bytes {
        if self.params.is_empty() {
            return bytes::Bytes::new();
        }
        crate::transport::encode_path_params(self.params.iter())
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
        params: MatchedParams::Matchit(found.params),
        matched_prefix_len: None,
    })
}

/// Method-tag-indexed HTTP router with `ANY` wildcard fallback and mount support.
#[derive(Default)]
pub struct Router {
    standard: [Option<MatchitRouter<RouteTarget>>; 10],
    custom: Vec<(Box<str>, MatchitRouter<RouteTarget>)>,
    any: Option<MatchitRouter<RouteTarget>>,
    /// Mount prefixes, sorted by specificity and registration order on ties.
    mounts: Vec<MountPrefix>,
    route_count: usize,
}

impl Router {
    /// Create an empty router.
    pub fn new() -> Self {
        Self::default()
    }

    /// Register a route incrementally on this router.
    ///
    /// Supports standard HTTP methods, `"ANY"` wildcard matching, and custom HTTP methods.
    pub fn add_route(
        &mut self,
        method: &str,
        path: &str,
        handler_id: HandlerId,
    ) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
        let normalized = normalize_typed_path(path)?;
        let target = RouteTarget {
            handler_id,
            catch_all_depth: catch_all_depth(&normalized),
        };
        if method.eq_ignore_ascii_case("ANY") {
            let mr = self.any.get_or_insert_with(MatchitRouter::new);
            mr.insert(normalized.as_str(), target)?;
        } else {
            let tag = standard_method_tag(method);
            if (tag as usize) < STANDARD_METHODS.len() {
                let mr = self.standard[tag as usize].get_or_insert_with(MatchitRouter::new);
                mr.insert(normalized.as_str(), target)?;
            } else {
                let existing = self
                    .custom
                    .iter_mut()
                    .find(|(m, _)| m.eq_ignore_ascii_case(method));
                if let Some((_, mr)) = existing {
                    mr.insert(normalized.as_str(), target)?;
                } else {
                    let mut mr = MatchitRouter::new();
                    mr.insert(normalized.as_str(), target)?;
                    self.custom
                        .push((method.to_ascii_uppercase().into_boxed_str(), mr));
                }
            }
        }
        self.route_count += 1;
        Ok(())
    }

    /// Register a static or parameterized mount prefix incrementally on this router.
    pub fn add_mount(
        &mut self,
        prefix: &str,
        mount_index: usize,
    ) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
        let normalized = normalize_mount_prefix(prefix);
        let compiled = compile_mount(
            &normalized,
            mount_handler_id(mount_index),
            self.mounts.len(),
        )?;
        if self.mounts.iter().any(|m| *m.prefix == *compiled.prefix) {
            return Ok(());
        }
        self.mounts.push(compiled);
        sort_mounts(&mut self.mounts);
        Ok(())
    }

    /// Return the number of registered non-mount routes.
    #[inline]
    pub fn route_count(&self) -> usize {
        self.route_count
    }

    /// Return the number of registered mounts.
    #[inline]
    pub fn mount_count(&self) -> usize {
        self.mounts.len()
    }

    /// Compile a `Router` from a route table, keeping its mounts.
    ///
    /// # Errors
    ///
    /// Fails when a route path is malformed, two parent routes conflict, or a mount prefix
    /// has invalid parameter syntax.
    pub fn from_table(table: RouteTable) -> Result<Self, Box<dyn std::error::Error + Send + Sync>> {
        let RouteTable {
            entries, mounts, ..
        } = table;
        let mut compiled_mounts = Vec::with_capacity(mounts.len());
        for mount in mounts {
            compiled_mounts.push(compile_mount(
                &mount.prefix,
                mount.handler_id,
                mount.registration_order,
            )?);
        }
        sort_mounts(&mut compiled_mounts);

        let mut router = Self {
            standard: Default::default(),
            custom: Vec::new(),
            any: None,
            mounts: compiled_mounts,
            route_count: 0,
        };

        for entry in entries {
            router.add_route(&entry.method, &entry.path, entry.handler_id)?;
        }

        Ok(router)
    }

    /// Return sorted HTTP methods whose parent routes match `path`, with repeated and
    /// trailing slashes normalized.
    pub fn allowed_methods(&self, path: &str) -> Vec<String> {
        let collapsed = collapse_repeated_slashes(path);
        let p = collapsed.as_ref();
        let mut methods: Vec<String> = Vec::new();
        for (idx, slot) in self.standard.iter().enumerate() {
            if let Some(router) = slot
                && find(router, p).is_some()
            {
                methods.push(STANDARD_METHODS[idx].to_owned());
            }
        }
        for (custom_m, router) in &self.custom {
            if find(router, p).is_some() {
                methods.push(custom_m.to_string());
            }
        }
        if let Some(any_router) = &self.any
            && find(any_router, p).is_some()
        {
            for standard_m in STANDARD_METHODS {
                methods.push(standard_m.to_owned());
            }
        }
        methods.sort();
        methods.dedup();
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
        self.resolve_str(method.as_str(), path)
    }

    /// Resolve a route using a method string without allocating on a miss.
    #[inline]
    pub fn resolve_str<'r>(&'r self, method: &str, path: &'r str) -> RouteResolution<'r> {
        self.resolve(standard_method_tag(method), method, path)
    }

    /// Look up a route by method string and path.
    #[inline]
    pub fn lookup<'r>(
        &'r self,
        method: &str,
        path: &'r str,
    ) -> Result<RouteMatch<'r>, RouterError> {
        match self.resolve_str(method, path) {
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
        if (tag as usize) < STANDARD_METHODS.len() {
            self.standard[tag as usize].as_ref()
        } else {
            self.custom
                .iter()
                .find(|(custom_m, _)| custom_m.eq_ignore_ascii_case(method))
                .map(|(_, router)| router)
        }
    }

    /// Return the most specific mount whose prefix matches `path`, together with
    /// captured parameters and concrete matched prefix byte length.
    #[inline]
    fn mount_for<'r>(
        &'r self,
        path: &'r str,
    ) -> Option<(&'r MountPrefix, MatchedParams<'r>, usize)> {
        for mount in &self.mounts {
            if let Some((params, prefix_len)) = mount.match_path(path) {
                return Some((mount, params, prefix_len));
            }
        }
        None
    }

    /// Resolve a method tag and raw request path against parent routes, `ANY`, and mounts.
    #[inline]
    fn resolve<'r>(&'r self, tag: u8, method: &str, path: &'r str) -> RouteResolution<'r> {
        match collapse_repeated_slashes(path) {
            Cow::Borrowed(p) => self.resolve_collapsed(tag, method, p),
            Cow::Owned(owned) => self.resolve_owned(tag, method, owned),
        }
    }

    #[inline(never)]
    fn resolve_owned<'r>(&'r self, tag: u8, method: &str, owned: String) -> RouteResolution<'r> {
        match self.resolve_collapsed(tag, method, &owned) {
            RouteResolution::Matched(m) => RouteResolution::Matched(RouteMatch {
                handler_id: m.handler_id,
                params: m.params.into_owned_pairs(),
                matched_prefix_len: m.matched_prefix_len,
            }),
            RouteResolution::NotFound => RouteResolution::NotFound,
            RouteResolution::MethodNotAllowed(allowed) => {
                RouteResolution::MethodNotAllowed(allowed)
            }
        }
    }

    /// Resolve a method tag and slash-collapsed path against parent routes, `ANY`, then mounts.
    ///
    /// A parent hit without a catch-all returns before any fold or mount work, and an app
    /// without mounts never scans them. A path ending in slashes that misses, or that reaches a
    /// catch-all, resolves as the path without them, so `/users/` serves `/users`.
    #[inline]
    fn resolve_collapsed<'r>(
        &'r self,
        tag: u8,
        method: &str,
        path: &'r str,
    ) -> RouteResolution<'r> {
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

    /// Fold trailing slashes on the method tree, fall back to `ANY`, then settle against mounts.
    #[inline(never)]
    fn resolve_folded<'r>(
        &'r self,
        tree: Option<&'r MatchitRouter<RouteTarget>>,
        path: &'r str,
    ) -> RouteResolution<'r> {
        let folded = tree.and_then(|router| find_folded(router, path));
        let parent = folded.or_else(|| self.any.as_ref().and_then(|router| find(router, path)));
        self.settle(parent, path)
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
            (Some(found), Some((mount, params, prefix_len)))
                if found
                    .value
                    .catch_all_depth
                    .is_some_and(|depth| depth <= mount.depth) =>
            {
                mount_match(mount, params, prefix_len)
            }
            (Some(found), _) => matched(found),
            (None, Some((mount, params, prefix_len))) => mount_match(mount, params, prefix_len),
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
fn mount_match<'r>(
    mount: &MountPrefix,
    params: MatchedParams<'r>,
    matched_prefix_len: usize,
) -> RouteResolution<'r> {
    RouteResolution::Matched(RouteMatch {
        handler_id: mount.handler_id,
        params,
        matched_prefix_len: Some(matched_prefix_len),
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
pub fn trailing_slash_forms(path: &str) -> Option<(Option<&str>, &str)> {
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

/// Normalize a mount prefix to `""` for the root or `/segment...` without a trailing slash.
fn normalize_mount_prefix(prefix: &str) -> String {
    let collapsed = collapse_repeated_slashes(prefix.trim());
    let trimmed = collapsed.trim_end_matches('/');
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
    use crate::transport::iter_raw_headers;

    #[test]
    fn test_normalize_typed_path() {
        assert_eq!(
            normalize_typed_path("/user/{id:int}").unwrap(),
            "/user/{id}"
        );
        assert_eq!(
            normalize_typed_path("/static/{path:path}").unwrap(),
            "/static/{*path}"
        );
        assert_eq!(
            normalize_typed_path("/static/{rest:PATH}").unwrap(),
            "/static/{*rest}"
        );
        assert_eq!(
            normalize_typed_path("/static/{rest:Path}").unwrap(),
            "/static/{*rest}"
        );
        assert_eq!(
            normalize_typed_path("/simple/path").unwrap(),
            "/simple/path"
        );
        assert_eq!(
            normalize_typed_path("/items/{slug:slug}").unwrap(),
            "/items/{slug}"
        );
        assert_eq!(
            normalize_typed_path("/items/{id:ulid}").unwrap(),
            "/items/{id}"
        );
        assert_eq!(
            normalize_typed_path("/items/{code:custom_type-1}").unwrap(),
            "/items/{code}"
        );
        assert_eq!(
            normalize_typed_path("/bad/{id:}"),
            Err(PathSyntaxError::InvalidParamType {
                segment: "{id:}".to_owned(),
                param_type: String::new(),
            })
        );
        assert_eq!(
            normalize_typed_path("/bad/{id:bad type}"),
            Err(PathSyntaxError::InvalidParamType {
                segment: "{id:bad type}".to_owned(),
                param_type: "bad type".to_owned(),
            })
        );
        assert_eq!(
            normalize_typed_path("/bad/{id:bad!type}"),
            Err(PathSyntaxError::InvalidParamType {
                segment: "{id:bad!type}".to_owned(),
                param_type: "bad!type".to_owned(),
            })
        );
        assert_eq!(
            normalize_typed_path("/bad/{id:foo/bar}"),
            Err(PathSyntaxError::InvalidParam {
                segment: "{id:foo".to_owned(),
            })
        );
        assert_eq!(
            normalize_typed_path("/bad/{id:{nested}}"),
            Err(PathSyntaxError::InvalidParam {
                segment: "{id:{nested}}".to_owned(),
            })
        );
        assert_eq!(
            normalize_typed_path("/bad/{}"),
            Err(PathSyntaxError::InvalidParam {
                segment: "{}".to_owned(),
            })
        );
    }

    #[test]
    fn test_collapse_and_normalize_request_path_table() {
        let collapse_cases: &[(&str, &str, bool)] = &[
            ("", "", true),
            ("/", "/", true),
            ("//", "/", false),
            ("///", "/", false),
            ("/a/b", "/a/b", true),
            ("/a/b/", "/a/b/", true),
            ("/a//b/", "/a/b/", false),
            ("/a//b///c", "/a/b/c", false),
            ("/strict//", "/strict/", false),
        ];
        for &(input, expected, expect_borrowed) in collapse_cases {
            let actual = collapse_repeated_slashes(input);
            assert_eq!(actual.as_ref(), expected, "collapse({input:?})");
            assert_eq!(
                matches!(actual, Cow::Borrowed(_)),
                expect_borrowed,
                "collapse borrowed({input:?})"
            );
        }

        let norm_cases: &[(&str, &str, bool)] = &[
            ("", "/", true),
            ("/", "/", true),
            ("///", "/", false),
            ("/users/42", "/users/42", true),
            ("/users/42/", "/users/42", true),
            ("/users//42/", "/users/42", false),
            ("/a//b/", "/a/b", false),
        ];
        for &(input, expected, expect_borrowed) in norm_cases {
            let actual = normalize_request_path(input);
            assert_eq!(actual.as_ref(), expected, "normalize({input:?})");
            assert_eq!(
                matches!(actual, Cow::Borrowed(_)),
                expect_borrowed,
                "normalize borrowed({input:?})"
            );
        }
    }

    #[test]
    fn handler_id_reference_values() {
        assert_eq!(handler_id("GET", "/users/{id}"), 12798828550840791120);
        assert_eq!(handler_id("POST", "/api/v1/items"), 1576413124061346619);
        assert_eq!(handler_id("DELETE", "/healthz"), 17830759806517673951);
    }

    #[test]
    fn reserved_handler_ids_are_distinct_from_mount_range() {
        assert_eq!(DISCOVERY_HANDLER_ID, 0xFFFE_0000_0000_0004);
        assert_eq!(WEBTRANSPORT_HANDLER_ID, 0xFFFE_0000_0000_0005);
        let ids = [
            ZPAGES_HANDLER_ID,
            REALTIME_HANDLER_ID,
            WEBSOCKET_HANDLER_ID,
            DISCOVERY_HANDLER_ID,
            WEBTRANSPORT_HANDLER_ID,
        ];
        for (i, &id) in ids.iter().enumerate() {
            assert_ne!(id, MOUNT_HANDLER_BASE);
            assert_ne!(id & MOUNT_HANDLER_BASE, MOUNT_HANDLER_BASE);
            for &other in &ids[i + 1..] {
                assert_ne!(id, other);
            }
        }
    }

    #[test]
    fn resolve_method_distinguishes_miss_and_wrong_method() {
        let mut table = RouteTable::new();
        table.insert_with_id("GET", "/items/{id}", 7);
        let router = Router::from_table(table).unwrap();
        assert!(matches!(
            router.resolve_method(&http::Method::GET, "/items/3"),
            RouteResolution::Matched(RouteMatch {
                handler_id: 7,
                matched_prefix_len: None,
                ..
            })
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
    fn test_owned_params_and_strict_trailing_slash_preservation() {
        let mut router = Router::new();
        router.add_route("GET", "/strict/", 10).unwrap();
        router.add_route("GET", "/users/{id}", 20).unwrap();
        assert_eq!(router.route_count(), 2);

        assert_eq!(router.lookup("GET", "/strict/").unwrap().handler_id, 10);
        assert_eq!(router.lookup("GET", "/strict//").unwrap().handler_id, 10);
        assert!(matches!(
            router.resolve_str("GET", "/strict"),
            RouteResolution::NotFound
        ));

        for path in ["/users/42", "/users/42/", "/users//42/"] {
            let m = router.lookup("GET", path).unwrap();
            assert_eq!(m.handler_id, 20, "path={path}");
            assert_eq!(m.params.get("id"), Some("42"), "path={path}");
            assert_eq!(m.params.len(), 1);
            assert!(!m.params.is_empty());
            assert_eq!(m.matched_prefix_len, None);
            if path.contains("//") {
                assert!(matches!(m.params, MatchedParams::OwnedPairs(_)));
            } else {
                assert!(matches!(m.params, MatchedParams::Matchit(_)));
            }
        }
    }

    #[test]
    fn test_matched_params_compact_encoding_roundtrip() {
        let mut router = Router::new();
        router.add_mount("/tenants/{tenant_id:int}", 0).unwrap();
        assert_eq!(router.mount_count(), 1);

        let m = router.lookup("GET", "/tenants/42/orders").unwrap();
        assert_eq!(m.handler_id, mount_handler_id(0));
        assert_eq!(m.matched_prefix_len, Some(11));
        assert_eq!(m.params.get("tenant_id"), Some("42"));

        let mut buf = Vec::new();
        m.params.encode_compact_into(&mut buf);
        assert_eq!(buf, b"\x09tenant_id\x02\x0042");

        let encoded = m.encoded_params();
        assert_eq!(&encoded[..], &buf[..]);
        let decoded: Vec<(&[u8], &[u8])> = iter_raw_headers(&encoded).collect();
        assert_eq!(decoded, vec![(&b"tenant_id"[..], &b"42"[..])]);
    }

    #[test]
    fn test_parameterized_mount_predicates_and_precedence() {
        let mut router = Router::new();
        router.add_mount("/tenants/{tenant_id:int}", 0).unwrap();
        router.add_mount("/tenants/admin", 1).unwrap();
        router.add_mount("/orgs/{org}/teams/{team}", 2).unwrap();
        router.add_mount("/items/{id:u64}", 3).unwrap();
        router.add_mount("/ratios/{val:float}", 4).unwrap();
        router.add_mount("/flags/{enabled:bool}", 5).unwrap();
        router.add_mount("/objects/{uid:uuid}", 6).unwrap();

        for path in ["/tenants/42", "/tenants/42/", "/tenants/42/orders"] {
            let m = router.lookup("GET", path).unwrap();
            assert_eq!(m.handler_id, mount_handler_id(0), "path={path}");
            assert_eq!(m.matched_prefix_len, Some(11), "path={path}");
            assert_eq!(m.params.get("tenant_id"), Some("42"), "path={path}");
        }
        assert!(router.lookup("GET", "/tenants/abc/orders").is_err());
        assert!(router.lookup("GET", "/tenants/420extra").is_err());
        assert!(router.lookup("GET", "/tenants/").is_err());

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

        assert_eq!(
            router.lookup("GET", "/items/99/view").unwrap().handler_id,
            mount_handler_id(3)
        );
        assert!(router.lookup("GET", "/items/-1/view").is_err());

        assert_eq!(
            router.lookup("GET", "/ratios/3.14/x").unwrap().handler_id,
            mount_handler_id(4)
        );
        assert!(router.lookup("GET", "/ratios/NaN/x").is_err());

        for b in ["true", "false", "1", "0"] {
            assert_eq!(
                router
                    .lookup("GET", &format!("/flags/{b}/x"))
                    .unwrap()
                    .handler_id,
                mount_handler_id(5)
            );
        }
        assert!(router.lookup("GET", "/flags/yes/x").is_err());

        for uid in [
            "550e8400-e29b-41d4-a716-446655440000",
            "550e8400e29b41d4a716446655440000",
        ] {
            let path = format!("/objects/{uid}/info");
            let m = router.lookup("GET", &path).unwrap();
            assert_eq!(m.handler_id, mount_handler_id(6));
            assert_eq!(m.params.get("uid"), Some(uid));
        }
        assert!(router.lookup("GET", "/objects/not-a-uuid/info").is_err());
    }

    #[test]
    fn test_invalid_mount_prefixes_rejected() {
        for bad in [
            "/tenants/{}",
            "/tenants/{id",
            "/tenants/id}",
            "/tenants/{id:}",
            "/tenants/{id:bad type}",
            "/tenants/{id:bad!type}",
            "/tenants/{rest:path}",
            "/tenants/{rest:PATH}",
            "/tenants/{rest:Path}",
            "/tenants/{*rest}",
            "/tenants/pre{id}",
        ] {
            let mut router = Router::new();
            assert!(
                router.add_mount(bad, 0).is_err(),
                "expected error for mount prefix {bad:?}"
            );
        }
        assert_eq!(
            compile_mount("/tenants/{rest:PATH}", 0, 0).unwrap_err(),
            PathSyntaxError::InvalidParamType {
                segment: "{rest:PATH}".to_owned(),
                param_type: "PATH".to_owned(),
            }
        );
    }

    #[test]
    fn test_custom_converter_routes_and_mounts() {
        let mut router = Router::new();
        router.add_route("GET", "/items/{id:ulid}", 10).unwrap();
        router.add_mount("/tenants/{slug:slug}", 7).unwrap();

        let route_match = router
            .lookup("GET", "/items/01ARZ3NDEKTSV4RRFFQ69G5FAV")
            .unwrap();
        assert_eq!(route_match.handler_id, 10);
        assert_eq!(
            route_match.params.get("id"),
            Some("01ARZ3NDEKTSV4RRFFQ69G5FAV")
        );

        let mount_match = router.lookup("GET", "/tenants/acme-corp/orders").unwrap();
        assert_eq!(mount_match.handler_id, mount_handler_id(7));
        assert_eq!(
            mount_match.matched_prefix_len,
            Some("/tenants/acme-corp".len())
        );
        assert_eq!(mount_match.params.get("slug"), Some("acme-corp"));
    }

    #[test]
    fn test_any_and_custom_methods() {
        let mut router = Router::new();
        router.add_route("PROPFIND", "/dav/{item}", 101).unwrap();
        router.add_route("PURGE", "/dav/{item}", 102).unwrap();
        router.add_route("ANY", "/health", 200).unwrap();

        let propfind = router.lookup("PROPFIND", "/dav/doc").unwrap();
        assert_eq!(propfind.handler_id, 101);
        assert_eq!(propfind.params.get("item"), Some("doc"));

        let purge = router.lookup("purge", "/dav/doc/").unwrap();
        assert_eq!(purge.handler_id, 102);

        match router.resolve_str("GET", "/dav/doc") {
            RouteResolution::MethodNotAllowed(allowed) => {
                assert_eq!(allowed, vec!["PROPFIND", "PURGE"]);
            }
            other => panic!("expected MethodNotAllowed, got {other:?}"),
        }

        for method in ["GET", "POST", "DELETE", "PATCH", "CUSTOM"] {
            assert_eq!(router.lookup(method, "/health").unwrap().handler_id, 200);
        }
        let health_allowed = router.allowed_methods("/health");
        assert_eq!(health_allowed.len(), STANDARD_METHODS.len());
    }

    #[test]
    fn test_query_standard_method() {
        assert_eq!(standard_method_tag("QUERY"), 9);
        assert_eq!(standard_method_tag("query"), 9);
        assert_eq!(standard_method_tag("Query"), 9);

        let mut router = Router::new();
        router.add_route("QUERY", "/search/{scope}", 301).unwrap();
        router.add_route("GET", "/search/{scope}", 302).unwrap();

        assert!(router.custom.is_empty());

        let matched = router.lookup("QUERY", "/search/docs").unwrap();
        assert_eq!(matched.handler_id, 301);
        assert_eq!(matched.params.get("scope"), Some("docs"));

        let matched_mixed = router.lookup("Query", "/search/docs").unwrap();
        assert_eq!(matched_mixed.handler_id, 301);

        match router.resolve_str("POST", "/search/docs") {
            RouteResolution::MethodNotAllowed(allowed) => {
                assert_eq!(allowed, vec!["GET", "QUERY"]);
            }
            other => panic!("expected MethodNotAllowed, got {other:?}"),
        }
    }

    #[test]
    fn test_handler_id_matches_uppercase_fnv1a_framing() {
        for (method, path) in [
            ("get", "/items/{id}"),
            ("GET", "/items/{id}"),
            ("post", "/"),
            ("pAtCh", "/v1/users"),
            ("custom-verb", "/dav/{item}"),
        ] {
            let mut raw = Vec::new();
            raw.extend_from_slice(method.to_ascii_uppercase().as_bytes());
            raw.push(0xff);
            raw.push(b' ');
            raw.extend_from_slice(path.as_bytes());
            raw.push(0xff);
            let mut expected: u64 = 0xcbf2_9ce4_8422_2325;
            for b in raw {
                expected ^= u64::from(b);
                expected = expected.wrapping_mul(0x0100_0000_01b3);
            }
            assert_eq!(handler_id(method, path), expected);
        }
    }
}
