//! Shared synthetic batch builder for standalone request proxies and protocol scopes.

use std::sync::Arc;
use vertebra_core::transport::{
    BatchSnapshot, MAX_CUSTOM_METHOD_LEN, METHOD_TAG_CUSTOM, TransportNode, method_tag_from_str,
};

pub struct SyntheticRequest;

impl SyntheticRequest {
    #[inline]
    pub fn method_tag(method: &str) -> u8 {
        method_tag_from_str(method)
    }

    #[inline]
    pub fn http_version_tag(http_version: &str) -> u8 {
        match http_version {
            "1.0" => 0,
            "1.1" => 1,
            "2" | "2.0" => 2,
            "3" | "3.0" => 3,
            _ => 1,
        }
    }

    pub fn build(
        method: &str,
        path: &str,
        query: Option<&str>,
        headers_raw: &[u8],
        body: &[u8],
        correlation_id: u64,
        handler_id: u64,
        http_version: &str,
    ) -> Arc<BatchSnapshot> {
        Self::build_with_path_params(
            method,
            path,
            query,
            headers_raw,
            body,
            correlation_id,
            handler_id,
            http_version,
            0,
            b"",
        )
    }

    /// Build a one-node batch that also carries encoded router path parameters
    /// ([`vertebra_core::transport::encode_path_params`] format).
    pub fn build_with_path_params(
        method: &str,
        path: &str,
        query: Option<&str>,
        headers_raw: &[u8],
        body: &[u8],
        correlation_id: u64,
        handler_id: u64,
        http_version: &str,
        request_flags: u8,
        path_params_raw: &[u8],
    ) -> Arc<BatchSnapshot> {
        let (clean_path, clean_query) = match query {
            Some(q) => (path, q),
            None => path.split_once('?').unwrap_or((path, "")),
        };
        let path_bytes = clean_path.as_bytes();
        let query_bytes = clean_query.as_bytes();
        let method_tag = Self::method_tag(method);
        let custom_method_bytes: &[u8] = if method_tag == METHOD_TAG_CUSTOM {
            let raw = method.as_bytes();
            &raw[..raw.len().min(MAX_CUSTOM_METHOD_LEN)]
        } else {
            b""
        };
        let mut slab = Vec::with_capacity(
            path_bytes.len()
                + query_bytes.len()
                + headers_raw.len()
                + body.len()
                + path_params_raw.len()
                + custom_method_bytes.len(),
        );

        let path_offset = 0u32;
        let path_len = path_bytes.len() as u32;
        slab.extend_from_slice(path_bytes);

        let query_offset = slab.len() as u32;
        let query_len = query_bytes.len() as u32;
        slab.extend_from_slice(query_bytes);

        let headers_offset = slab.len() as u32;
        let headers_len = headers_raw.len() as u32;
        slab.extend_from_slice(headers_raw);

        let body_offset = slab.len() as u32;
        let body_len = body.len() as u32;
        slab.extend_from_slice(body);
        slab.extend_from_slice(path_params_raw);
        slab.extend_from_slice(custom_method_bytes);

        let node = TransportNode {
            method_tag,
            http_version_tag: Self::http_version_tag(http_version),
            request_flags,
            peer_addr_len: 0,
            path_params_len: path_params_raw.len() as u32,
            handler_id,
            correlation_id,
            path_offset,
            path_len,
            query_offset,
            query_len,
            headers_offset,
            headers_len,
            body_offset,
            body_len,
            custom_method_len: custom_method_bytes.len() as u8,
            _reserved: [0; 7],
        };

        Arc::new(BatchSnapshot::new(slab, vec![node]))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn synthetic_request_encodes_custom_method() {
        let snap = SyntheticRequest::build("PROPFIND", "/dav/doc", None, b"", b"", 1, 7, "1.1");
        let node = snap.node(0);
        assert_eq!(node.method_tag, METHOD_TAG_CUSTOM);
        assert_eq!(node.custom_method_len, 8);
        assert_eq!(node._reserved, [0; 7]);
        assert_eq!(snap.method(0), "PROPFIND");
    }

    #[test]
    fn synthetic_request_preserves_standard_trace_and_connect_tags() {
        let trace = SyntheticRequest::build("TRACE", "/diag", None, b"", b"", 1, 1, "1.1");
        assert_eq!(trace.node(0).method_tag, 7);
        assert_eq!(trace.node(0).custom_method_len, 0);
        assert_eq!(trace.method(0), "TRACE");

        let connect = SyntheticRequest::build("CONNECT", "/tunnel", None, b"", b"", 2, 1, "1.1");
        assert_eq!(connect.node(0).method_tag, 8);
        assert_eq!(connect.node(0).custom_method_len, 0);
        assert_eq!(connect.method(0), "CONNECT");
    }

    #[test]
    fn synthetic_request_clamps_overlong_custom_method() {
        let long_method = "X".repeat(MAX_CUSTOM_METHOD_LEN + 1);
        let snap = SyntheticRequest::build(&long_method, "/dav", None, b"", b"", 3, 1, "1.1");
        let node = snap.node(0);
        assert_eq!(node.method_tag, METHOD_TAG_CUSTOM);
        assert_eq!(node.custom_method_len as usize, MAX_CUSTOM_METHOD_LEN);
        assert_eq!(snap.method(0).len(), MAX_CUSTOM_METHOD_LEN);
    }
}
