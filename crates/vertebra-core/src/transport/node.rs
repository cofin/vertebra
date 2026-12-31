use super::{TransportError, fast_utf8_str};

/// Method tag value indicating a non-standard HTTP method stored in the data slab.
pub const METHOD_TAG_CUSTOM: u8 = 255;

/// Maximum byte length of a custom HTTP method stored in the request data slab.
pub const MAX_CUSTOM_METHOD_LEN: usize = 64;

/// Map an HTTP method name to its wire tag (`0..=9` for standard methods, `255` for custom).
#[inline]
pub fn method_tag_from_str(method: &str) -> u8 {
    match method.len() {
        3 if method.eq_ignore_ascii_case("GET") => 0,
        3 if method.eq_ignore_ascii_case("PUT") => 2,
        4 if method.eq_ignore_ascii_case("POST") => 1,
        4 if method.eq_ignore_ascii_case("HEAD") => 5,
        5 if method.eq_ignore_ascii_case("PATCH") => 4,
        5 if method.eq_ignore_ascii_case("TRACE") => 7,
        5 if method.eq_ignore_ascii_case("QUERY") => 9,
        6 if method.eq_ignore_ascii_case("DELETE") => 3,
        7 if method.eq_ignore_ascii_case("OPTIONS") => 6,
        7 if method.eq_ignore_ascii_case("CONNECT") => 8,
        _ => METHOD_TAG_CUSTOM,
    }
}

/// Compact request descriptor with slab offsets (no raw pointers).
///
/// All variable-length data (path, query, headers, body, path parameters, peer address,
/// custom HTTP method) lives in the batch payload buffer. This struct holds only u32 offsets and
/// lengths. Path parameter bytes sit directly after the body, peer address bytes follow
/// path parameters, and custom method bytes follow the peer address.
#[derive(Debug, Clone, Copy, Default)]
#[repr(C)]
pub struct TransportNode {
    /// HTTP method as a compact byte tag (0=GET, 1=POST, …, 7=TRACE, 8=CONNECT, 9=QUERY, 255=custom).
    pub method_tag: u8,
    /// HTTP version tag (0=1.0, 1=1.1, 2=2, 3=3).
    pub http_version_tag: u8,
    /// Per-request flags ([`NODE_FLAG_TLS`]).
    pub request_flags: u8,
    /// Encoded peer socket address byte length (`0`, `6` for IPv4+port, `18` for IPv6+port),
    /// stored in the slab immediately after the path parameters.
    pub peer_addr_len: u8,
    /// Length of the router-matched path parameter bytes ([`encode_path_params`](super::encode_path_params) format).
    pub path_params_len: u32,
    /// Handler ID from the native router (FNV-1a hash).
    pub handler_id: u64,
    /// Monotonic correlation ID for request/response matching.
    pub correlation_id: u64,
    /// Offset of path bytes in the data slab.
    pub path_offset: u32,
    /// Length of path bytes.
    pub path_len: u32,
    /// Offset of query string bytes in the data slab.
    pub query_offset: u32,
    /// Length of query string bytes (0 = no query).
    pub query_len: u32,
    /// Offset of encoded header bytes in the data slab.
    pub headers_offset: u32,
    /// Length of encoded header bytes.
    pub headers_len: u32,
    /// Offset of body bytes in the data slab.
    pub body_offset: u32,
    /// Length of body bytes.
    pub body_len: u32,
    /// Byte length of the custom HTTP method stored after the peer address (`0..=64`).
    pub custom_method_len: u8,
    /// Reserved alignment padding bytes (must be zero).
    pub _reserved: [u8; 7],
}

/// [`TransportNode::request_flags`] bit: the request arrived over TLS (HTTPS, WSS, or HTTP/3).
pub const NODE_FLAG_TLS: u8 = 1 << 0;

/// Map ingress request flags ([`crate::protocol::flags`]) to [`TransportNode::request_flags`].
#[inline]
pub const fn node_request_flags(request_flags: u32) -> u8 {
    if request_flags & crate::protocol::flags::TLS != 0 {
        NODE_FLAG_TLS
    } else {
        0
    }
}

/// Encoded byte length of an IPv4 peer socket address (`[4 octets][port: u16 BE]`).
pub const PEER_ADDR_V4_LEN: usize = 6;

/// Encoded byte length of an IPv6 peer socket address (`[16 octets][port: u16 BE]`).
pub const PEER_ADDR_V6_LEN: usize = 18;

/// Encode an optional peer `SocketAddr` into a fixed stack buffer and return `(buf, len)`.
#[inline]
pub fn encode_peer_addr(addr: Option<std::net::SocketAddr>) -> ([u8; PEER_ADDR_V6_LEN], u8) {
    let mut buf = [0u8; PEER_ADDR_V6_LEN];
    match addr {
        None => (buf, 0),
        Some(std::net::SocketAddr::V4(v4)) => {
            buf[..4].copy_from_slice(&v4.ip().octets());
            buf[4..6].copy_from_slice(&v4.port().to_be_bytes());
            (buf, PEER_ADDR_V4_LEN as u8)
        }
        Some(std::net::SocketAddr::V6(v6)) => {
            buf[..16].copy_from_slice(&v6.ip().octets());
            buf[16..18].copy_from_slice(&v6.port().to_be_bytes());
            (buf, PEER_ADDR_V6_LEN as u8)
        }
    }
}

/// Decode a compact binary peer socket address written by [`encode_peer_addr`].
#[inline]
pub fn decode_peer_addr(bytes: &[u8]) -> Option<std::net::SocketAddr> {
    match bytes.len() {
        PEER_ADDR_V4_LEN => {
            let ip = std::net::Ipv4Addr::new(bytes[0], bytes[1], bytes[2], bytes[3]);
            let port = u16::from_be_bytes([bytes[4], bytes[5]]);
            Some(std::net::SocketAddr::V4(std::net::SocketAddrV4::new(
                ip, port,
            )))
        }
        PEER_ADDR_V6_LEN => {
            let mut octets = [0u8; 16];
            octets.copy_from_slice(&bytes[..16]);
            let ip = std::net::Ipv6Addr::from(octets);
            let port = u16::from_be_bytes([bytes[16], bytes[17]]);
            Some(std::net::SocketAddr::V6(std::net::SocketAddrV6::new(
                ip, port, 0, 0,
            )))
        }
        _ => None,
    }
}

impl TransportNode {
    /// Return `true` when the request arrived over TLS.
    #[inline]
    pub const fn is_tls(&self) -> bool {
        self.request_flags & NODE_FLAG_TLS != 0
    }

    /// Slab offset of the path parameter bytes, which follow the body.
    #[inline]
    pub const fn path_params_offset(&self) -> u32 {
        self.body_offset.wrapping_add(self.body_len)
    }

    /// Slab offset of the encoded peer socket address bytes, which follow path parameters.
    #[inline]
    pub const fn peer_addr_offset(&self) -> u32 {
        self.body_offset
            .wrapping_add(self.body_len)
            .wrapping_add(self.path_params_len)
    }

    /// Slab offset of the custom HTTP method bytes, which follow the peer socket address.
    #[inline]
    pub const fn custom_method_offset(&self) -> u32 {
        self.peer_addr_offset()
            .wrapping_add(self.peer_addr_len as u32)
    }

    /// Convert the method tag to its string representation.
    pub fn method_name(&self) -> &'static str {
        match self.method_tag {
            0 => "GET",
            1 => "POST",
            2 => "PUT",
            3 => "DELETE",
            4 => "PATCH",
            5 => "HEAD",
            6 => "OPTIONS",
            7 => "TRACE",
            8 => "CONNECT",
            9 => "QUERY",
            _ => "UNKNOWN",
        }
    }

    /// Convert the HTTP version tag to its string representation.
    pub fn http_version(&self) -> &'static str {
        match self.http_version_tag {
            0 => "1.0",
            1 => "1.1",
            2 => "2",
            3 => "3",
            _ => "1.1",
        }
    }
}

#[derive(Debug, Clone)]
enum InProcessPathQuery {
    Uri(http::uri::PathAndQuery),
    Bytes {
        path: bytes::Bytes,
        query: bytes::Bytes,
    },
}

/// Zero-copy in-process request payload backed directly by [`http::uri::PathAndQuery`] or [`bytes::Bytes`].
///
/// Used by embedded topologies to pass HTTP request components from Hyper into
/// Python workers without copying through a fixed payload buffer or acquiring a mutex.
#[derive(Debug, Clone)]
pub struct InProcessRequest {
    pub node: TransportNode,
    path_query: InProcessPathQuery,
    pub headers_raw: bytes::Bytes,
    pub body: bytes::Bytes,
    pub path_params_raw: bytes::Bytes,
    peer_addr_raw: [u8; PEER_ADDR_V6_LEN],
    pub custom_method: bytes::Bytes,
}

impl InProcessRequest {
    /// Construct a zero-copy in-process request directly from Hyper's `PathAndQuery`.
    pub fn from_path_and_query(
        method_tag: u8,
        http_version_tag: u8,
        handler_id: u64,
        correlation_id: u64,
        path_and_query: http::uri::PathAndQuery,
        headers_raw: bytes::Bytes,
        body: bytes::Bytes,
        path_params_raw: bytes::Bytes,
    ) -> Self {
        let path_len = path_and_query.path().len().min(u32::MAX as usize) as u32;
        let query_len = path_and_query
            .query()
            .map_or(0, |q| q.len().min(u32::MAX as usize) as u32);
        Self {
            node: TransportNode {
                method_tag,
                http_version_tag,
                request_flags: 0,
                peer_addr_len: 0,
                path_params_len: path_params_raw.len().min(u32::MAX as usize) as u32,
                handler_id,
                correlation_id,
                path_offset: 0,
                path_len,
                query_offset: 0,
                query_len,
                headers_offset: 0,
                headers_len: headers_raw.len().min(u32::MAX as usize) as u32,
                body_offset: 0,
                body_len: body.len().min(u32::MAX as usize) as u32,
                custom_method_len: 0,
                _reserved: [0; 7],
            },
            path_query: InProcessPathQuery::Uri(path_and_query),
            headers_raw,
            body,
            path_params_raw,
            peer_addr_raw: [0u8; PEER_ADDR_V6_LEN],
            custom_method: bytes::Bytes::new(),
        }
    }

    /// Construct a zero-copy in-process request entry from owned `Bytes` buffers.
    pub fn new(
        method_tag: u8,
        http_version_tag: u8,
        handler_id: u64,
        correlation_id: u64,
        path: bytes::Bytes,
        query: bytes::Bytes,
        headers_raw: bytes::Bytes,
        body: bytes::Bytes,
        path_params_raw: bytes::Bytes,
    ) -> Self {
        Self {
            node: TransportNode {
                method_tag,
                http_version_tag,
                request_flags: 0,
                peer_addr_len: 0,
                path_params_len: path_params_raw.len().min(u32::MAX as usize) as u32,
                handler_id,
                correlation_id,
                path_offset: 0,
                path_len: path.len().min(u32::MAX as usize) as u32,
                query_offset: 0,
                query_len: query.len().min(u32::MAX as usize) as u32,
                headers_offset: 0,
                headers_len: headers_raw.len().min(u32::MAX as usize) as u32,
                body_offset: 0,
                body_len: body.len().min(u32::MAX as usize) as u32,
                custom_method_len: 0,
                _reserved: [0; 7],
            },
            path_query: InProcessPathQuery::Bytes { path, query },
            headers_raw,
            body,
            path_params_raw,
            peer_addr_raw: [0u8; PEER_ADDR_V6_LEN],
            custom_method: bytes::Bytes::new(),
        }
    }

    /// Attach a custom HTTP method, rejecting lengths above [`MAX_CUSTOM_METHOD_LEN`].
    pub fn try_with_custom_method(mut self, method: bytes::Bytes) -> Result<Self, TransportError> {
        if method.len() > MAX_CUSTOM_METHOD_LEN {
            return Err(TransportError::InvalidRequest(
                "custom method exceeds max length",
            ));
        }
        self.node.custom_method_len = method.len() as u8;
        self.custom_method = method;
        Ok(self)
    }

    /// Attach a custom HTTP method, clamping to [`MAX_CUSTOM_METHOD_LEN`].
    pub fn with_custom_method(mut self, method: bytes::Bytes) -> Self {
        let len = method.len().min(MAX_CUSTOM_METHOD_LEN);
        self.node.custom_method_len = len as u8;
        self.custom_method = method.slice(..len);
        self
    }

    /// Attach a peer socket address using the compact stack encoding (`0`, `6`, or `18` bytes).
    #[inline]
    pub fn with_peer_addr(mut self, peer_addr: Option<std::net::SocketAddr>) -> Self {
        let (buf, len) = encode_peer_addr(peer_addr);
        self.peer_addr_raw = buf;
        self.node.peer_addr_len = len;
        self
    }

    /// Return the encoded peer socket address bytes (`0`, `6`, or `18` bytes).
    #[inline]
    pub fn peer_addr_bytes(&self) -> &[u8] {
        let len = (self.node.peer_addr_len as usize).min(PEER_ADDR_V6_LEN);
        &self.peer_addr_raw[..len]
    }

    /// Decode the attached peer socket address, if present.
    #[inline]
    pub fn peer_addr(&self) -> Option<std::net::SocketAddr> {
        decode_peer_addr(self.peer_addr_bytes())
    }

    /// Borrow request path bytes without copying.
    #[inline]
    pub fn path_bytes(&self) -> &[u8] {
        match &self.path_query {
            InProcessPathQuery::Uri(pq) => pq.path().as_bytes(),
            InProcessPathQuery::Bytes { path, .. } => path.as_ref(),
        }
    }

    /// Borrow request path as `&str` (zero UTF-8 validation on `PathAndQuery`).
    #[inline]
    pub fn path_str(&self) -> &str {
        match &self.path_query {
            InProcessPathQuery::Uri(pq) => pq.path(),
            InProcessPathQuery::Bytes { path, .. } => fast_utf8_str(path),
        }
    }

    /// Borrow non-empty request query bytes without copying.
    #[inline]
    pub fn query_bytes(&self) -> Option<&[u8]> {
        match &self.path_query {
            InProcessPathQuery::Uri(pq) => pq.query().filter(|q| !q.is_empty()).map(str::as_bytes),
            InProcessPathQuery::Bytes { query, .. } => {
                if query.is_empty() {
                    None
                } else {
                    Some(query.as_ref())
                }
            }
        }
    }

    /// Borrow non-empty request query as `&str` (zero UTF-8 validation on `PathAndQuery`).
    #[inline]
    pub fn query_str(&self) -> Option<&str> {
        match &self.path_query {
            InProcessPathQuery::Uri(pq) => pq.query().filter(|q| !q.is_empty()),
            InProcessPathQuery::Bytes { query, .. } => {
                if query.is_empty() {
                    None
                } else {
                    Some(fast_utf8_str(query))
                }
            }
        }
    }
}

// Compile-time layout assertions keeping `TransportNode` compact and 8-byte aligned.
const _: () = {
    assert!(std::mem::size_of::<TransportNode>() == 64);
    assert!(std::mem::align_of::<TransportNode>() == 8);
};
