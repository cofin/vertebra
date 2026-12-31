//! Native Hyper gRPC 5-byte Length-Prefixed Message (LPM) wire framing,
//! `grpc-timeout` parsing, percent-encoded `grpc-message` trailers, and
//! `FLAG_TRAILERS` HTTP/2 trailer emission.
use std::collections::VecDeque;

use bytes::{Bytes, BytesMut};
use http::{HeaderMap, HeaderValue, Method, Request, Response, StatusCode};
use hyper::body::Frame;

pub use vertebra_core::grpc::{
    DEFAULT_MAX_GRPC_MESSAGE_SIZE, GRPC_HEADER_LEN, GrpcError, GrpcFrame, GrpcStatus,
    decode_grpc_frames, encode_grpc_frame, parse_grpc_timeout, percent_decode_grpc_message,
    percent_encode_grpc_message,
};
pub use vertebra_core::ipc::FLAG_TRAILERS;
pub use vertebra_core::vector::{
    decode_batch_embed_grpc_response_into_slab, encode_batch_embed_grpc_request,
    encode_batch_embed_grpc_response_from_slab,
};
/// Wire payload codec negotiated via `content-type`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum GrpcWireFormat {
    /// `application/grpc+msgpack`
    Msgpack,
    /// `application/grpc+json`
    Json,
    /// `application/grpc+proto` or `application/grpc`
    #[default]
    Proto,
}

impl GrpcWireFormat {
    /// Inspect a `content-type` string to determine the gRPC wire format.
    pub fn from_content_type(ct: &str) -> Self {
        let media_type = ct.split(';').next().unwrap_or("").trim();
        if let Some((_, suffix)) = media_type.split_once('+') {
            if suffix.eq_ignore_ascii_case("msgpack") {
                return Self::Msgpack;
            }
            if suffix.eq_ignore_ascii_case("json") {
                return Self::Json;
            }
        }
        Self::Proto
    }

    /// Inspect a request `HeaderMap` to determine the gRPC wire format.
    pub fn from_headers(headers: &HeaderMap) -> Self {
        headers
            .get(http::header::CONTENT_TYPE)
            .and_then(|v| v.to_str().ok())
            .map(Self::from_content_type)
            .unwrap_or_default()
    }

    /// Return the `content-type` header value for this wire format.
    pub const fn content_type_str(self) -> &'static str {
        match self {
            Self::Msgpack => "application/grpc+msgpack",
            Self::Json => "application/grpc+json",
            Self::Proto => "application/grpc+proto",
        }
    }
}
/// Return `true` if `value` names a native gRPC media type (`application/grpc` or
/// `application/grpc+<subtype>`), excluding `application/grpc-web` and
/// `application/grpc-web-text` (ignoring parameters, case, and surrounding whitespace).
pub fn is_native_grpc_content_type(value: &str) -> bool {
    let media_type = value.split(';').next().unwrap_or("").trim();
    let Some(rest) = media_type
        .get(..16)
        .filter(|prefix| prefix.eq_ignore_ascii_case("application/grpc"))
        .and_then(|_| media_type.get(16..))
    else {
        return false;
    };
    if rest.is_empty() {
        return true;
    }
    if rest
        .get(..9)
        .is_some_and(|prefix| prefix.eq_ignore_ascii_case("-web-text"))
        || rest
            .get(..4)
            .is_some_and(|prefix| prefix.eq_ignore_ascii_case("-web"))
    {
        return false;
    }
    if let Some(suffix) = rest.strip_prefix('+') {
        return !suffix.is_empty()
            && !suffix
                .bytes()
                .any(|byte| byte.is_ascii_whitespace() || byte == b'/');
    }
    false
}

/// Return `true` if `req` is an HTTP `POST` request with a native gRPC `content-type`.
pub fn is_grpc_request<B>(req: &Request<B>) -> bool {
    req.method() == Method::POST
        && req
            .headers()
            .get(http::header::CONTENT_TYPE)
            .and_then(|v| v.to_str().ok())
            .is_some_and(is_native_grpc_content_type)
}
/// Build an HTTP/2 trailing `HeaderMap` containing `grpc-status` and optional
/// percent-encoded `grpc-message`.
pub fn build_grpc_trailers(status: GrpcStatus, message: Option<&str>) -> HeaderMap {
    let mut trailers = HeaderMap::new();
    trailers.insert(
        "grpc-status",
        HeaderValue::from_static(status.as_code_str()),
    );
    if let Some(msg) = message
        && !msg.is_empty()
    {
        let encoded = percent_encode_grpc_message(msg);
        if let Ok(val) = HeaderValue::from_str(&encoded) {
            trailers.insert("grpc-message", val);
        }
    }
    trailers
}
/// Build an HTTP/2 gRPC response that streams `frames` as 5-byte LPM data chunks
/// and emits `Frame::trailers` when `flags & FLAG_TRAILERS != 0`.
pub fn build_grpc_response_with_trailers(
    wire_format: GrpcWireFormat,
    frames: Vec<GrpcFrame>,
    status: GrpcStatus,
    message: Option<&str>,
    flags: u16,
) -> Response<crate::body::FrameReceiver> {
    let has_trailers = (flags & FLAG_TRAILERS) != 0;
    let mut out_frames = VecDeque::with_capacity(frames.len() + usize::from(has_trailers));
    if !frames.is_empty() {
        let total_bytes: usize = frames
            .iter()
            .map(|frame| GRPC_HEADER_LEN + frame.payload.len())
            .sum();
        let mut buf = BytesMut::with_capacity(total_bytes);
        for frame in frames {
            encode_grpc_frame(&frame.payload, frame.compressed, &mut buf);
            out_frames.push_back(Frame::data(buf.split().freeze()));
        }
    }
    if has_trailers {
        out_frames.push_back(Frame::trailers(build_grpc_trailers(status, message)));
    }

    Response::builder()
        .status(StatusCode::OK)
        .header(http::header::CONTENT_TYPE, wire_format.content_type_str())
        .body(crate::body::FrameReceiver::from_frames(out_frames))
        .expect("gRPC response must build")
}

/// Build an immediate trailers-only gRPC response (where `grpc-status` and
/// `grpc-message` are placed directly in the initial HTTP/2 response headers).
pub fn build_grpc_trailers_only_response(
    wire_format: GrpcWireFormat,
    status: GrpcStatus,
    message: Option<&str>,
) -> Response<http_body_util::Full<Bytes>> {
    let mut builder = Response::builder()
        .status(StatusCode::OK)
        .header(http::header::CONTENT_TYPE, wire_format.content_type_str())
        .header("grpc-status", status.as_code_str());

    if let Some(msg) = message
        && !msg.is_empty()
    {
        builder = builder.header("grpc-message", percent_encode_grpc_message(msg));
    }

    builder
        .body(http_body_util::Full::new(Bytes::new()))
        .expect("trailers-only gRPC response must build")
}

#[cfg(test)]
mod tests {
    use super::*;
    use vertebra_core::vector::{VectorDtype, VectorSlab};

    #[test]
    fn test_batch_embed_grpc_packed_float_reexport_and_mrl_norm() {
        let texts = vec!["doc one".to_string(), "doc two".to_string()];
        let titles = vec![Some("Title 1".to_string()), None];
        let req_frame = encode_batch_embed_grpc_request(
            "models/gemini-embedding-001",
            &texts,
            Some(2),
            Some(&titles),
            Some(4),
        )
        .expect("encode_batch_embed_grpc_request must succeed");
        assert_eq!(req_frame[0], 0);
        let mut src_slab = VectorSlab::new_in_memory(2, 8, VectorDtype::Float32, false).unwrap();
        for i in 0..2 {
            let row = src_slab.row_f32_mut(i).unwrap();
            for (j, v) in row.iter_mut().enumerate() {
                *v = ((i + 1) * (j + 1)) as f32;
            }
        }
        let resp_frame = encode_batch_embed_grpc_response_from_slab(&src_slab).unwrap();
        let decoded = decode_batch_embed_grpc_response_into_slab(&resp_frame, Some(4), true)
            .expect("decode must succeed");
        assert_eq!(decoded.count(), 2);
        assert_eq!(decoded.dimensions(), 4);
        let r0 = decoded.row_f32(0).unwrap();
        let norm0: f32 = r0.iter().map(|v| v * v).sum::<f32>().sqrt();
        assert!((norm0 - 1.0).abs() < 1e-5);
    }

    #[test]
    fn build_grpc_response_with_trailers_streams_inline_without_tokio_runtime() {
        use hyper::body::Body as _;
        use std::pin::Pin;
        use std::task::{Context, Poll, Waker};

        // Runs on a plain #[test] thread with no Tokio runtime to prove zero tokio::spawn.
        let frames = vec![
            GrpcFrame {
                compressed: false,
                payload: Bytes::from_static(b"hello"),
            },
            GrpcFrame {
                compressed: true,
                payload: Bytes::from_static(b"world!"),
            },
        ];
        let resp = build_grpc_response_with_trailers(
            GrpcWireFormat::Proto,
            frames,
            GrpcStatus::Ok,
            Some("all good"),
            FLAG_TRAILERS,
        );
        assert_eq!(resp.status(), StatusCode::OK);
        assert_eq!(
            resp.headers().get(http::header::CONTENT_TYPE).unwrap(),
            "application/grpc+proto"
        );

        let mut body = resp.into_body();
        let waker = Waker::noop();
        let mut cx = Context::from_waker(waker);
        let next_frame =
            |b: &mut crate::body::FrameReceiver, cx: &mut Context<'_>| match Pin::new(b)
                .poll_frame(cx)
            {
                Poll::Ready(item) => item,
                Poll::Pending => panic!("inline FrameReceiver must never return Pending"),
            };

        let f1 = next_frame(&mut body, &mut cx)
            .expect("first data frame")
            .unwrap()
            .into_data()
            .expect("data frame");
        let f2 = next_frame(&mut body, &mut cx)
            .expect("second data frame")
            .unwrap()
            .into_data()
            .expect("data frame");
        let tr = next_frame(&mut body, &mut cx)
            .expect("trailers frame")
            .unwrap()
            .into_trailers()
            .expect("trailers frame");
        assert!(next_frame(&mut body, &mut cx).is_none());

        let mut combined = BytesMut::new();
        combined.extend_from_slice(&f1);
        combined.extend_from_slice(&f2);
        let decoded = decode_grpc_frames(&mut combined, DEFAULT_MAX_GRPC_MESSAGE_SIZE).unwrap();
        assert_eq!(decoded.len(), 2);
        assert!(!decoded[0].compressed);
        assert_eq!(decoded[0].payload, Bytes::from_static(b"hello"));
        assert!(decoded[1].compressed);
        assert_eq!(decoded[1].payload, Bytes::from_static(b"world!"));
        assert_eq!(tr.get("grpc-status").unwrap(), "0");
        assert_eq!(tr.get("grpc-message").unwrap(), "all%20good");
    }

    #[test]
    fn build_grpc_response_without_trailers_and_into_inner_bridge() {
        let resp = build_grpc_response_with_trailers(
            GrpcWireFormat::Json,
            vec![GrpcFrame {
                compressed: false,
                payload: Bytes::from_static(b"{}"),
            }],
            GrpcStatus::Ok,
            None,
            0,
        );
        let mut rx = resp.into_body().into_inner();
        let first = rx
            .try_recv()
            .expect("inline frame bridged to channel")
            .unwrap()
            .into_data()
            .unwrap();
        let mut first_mut = BytesMut::from(first.as_ref());
        let decoded = decode_grpc_frames(&mut first_mut, DEFAULT_MAX_GRPC_MESSAGE_SIZE).unwrap();
        assert_eq!(decoded.len(), 1);
        assert_eq!(decoded[0].payload, Bytes::from_static(b"{}"));
        assert!(matches!(
            rx.try_recv(),
            Err(tokio::sync::mpsc::error::TryRecvError::Disconnected)
        ));

        // Empty frames + empty trailers
        let empty_resp = build_grpc_response_with_trailers(
            GrpcWireFormat::Msgpack,
            Vec::new(),
            GrpcStatus::Ok,
            None,
            0,
        );
        assert!(empty_resp.into_body().try_into_channel().is_none());
    }
}
