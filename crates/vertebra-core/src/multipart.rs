//! Zero-GIL streaming `multipart/form-data` parser (`multipart.rs`) powered by `multer 3.1.0`.

use std::convert::Infallible;
use std::future::Future;
use std::pin::pin;
use std::task::{Context, Poll, Waker};

use bytes::{Bytes, BytesMut};
use futures_util::stream;
use http::StatusCode;
use multer::Multipart;

/// Size and field count limits for `multipart/form-data` uploads.
#[derive(Debug, Clone, Copy)]
pub struct MultipartLimits {
    /// Maximum number of multipart fields allowed in a single request (default: 128).
    pub max_fields: usize,
    /// Maximum size in bytes of any single uploaded file field (default: 16 MiB).
    pub max_file_size: usize,
    /// Maximum cumulative bytes across all parts (default: 32 MiB).
    pub max_total_size: usize,
}

impl Default for MultipartLimits {
    fn default() -> Self {
        Self {
            max_fields: 128,
            max_file_size: 16 * 1024 * 1024,
            max_total_size: 32 * 1024 * 1024,
        }
    }
}

/// Decoded value of a single multipart field.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum MultipartPartValue {
    /// UTF-8 text form field.
    Text(String),
    /// Binary file upload payload.
    File(Bytes),
}

/// A single parsed part from a `multipart/form-data` body.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MultipartPart {
    pub name: String,
    pub filename: Option<String>,
    pub content_type: Option<String>,
    pub value: MultipartPartValue,
}

/// Complete parsed `multipart/form-data` payload.
#[derive(Debug, Clone, Default)]
pub struct ParsedMultipart {
    pub parts: Vec<MultipartPart>,
}

/// Errors raised during `multipart/form-data` boundary parsing.
#[derive(Debug, thiserror::Error)]
pub enum MultipartError {
    #[error("missing or invalid multipart boundary in Content-Type")]
    MissingBoundary,
    #[error("multipart field count exceeds limit {limit}")]
    TooManyFields { limit: usize },
    #[error("multipart file size exceeds limit {limit}")]
    FileTooLarge { limit: usize },
    #[error("multipart total size exceeds limit {limit}")]
    TotalSizeTooLarge { limit: usize },
    #[error("malformed multipart stream: {0}")]
    Malformed(String),
}

impl MultipartError {
    /// Map the multipart error to its HTTP status code.
    pub fn status_code(&self) -> StatusCode {
        match self {
            Self::TooManyFields { .. }
            | Self::FileTooLarge { .. }
            | Self::TotalSizeTooLarge { .. } => StatusCode::PAYLOAD_TOO_LARGE,
            Self::MissingBoundary | Self::Malformed(_) => StatusCode::BAD_REQUEST,
        }
    }

    /// Map the multipart error to its numeric HTTP status code.
    pub fn status_code_u16(&self) -> u16 {
        self.status_code().as_u16()
    }
}

async fn drive_multipart<const COLLECT: bool>(
    body: Bytes,
    content_type_header: &str,
    limits: &MultipartLimits,
) -> Result<Vec<MultipartPart>, MultipartError> {
    if body.len() > limits.max_total_size {
        return Err(MultipartError::TotalSizeTooLarge {
            limit: limits.max_total_size,
        });
    }
    let boundary =
        multer::parse_boundary(content_type_header).map_err(|_| MultipartError::MissingBoundary)?;
    if body.is_empty() {
        return Ok(Vec::new());
    }
    let byte_stream = stream::once(async move { Ok::<Bytes, Infallible>(body) });
    let mut multipart = Multipart::new(byte_stream, boundary);

    let mut parts = Vec::new();
    let mut field_count = 0usize;
    let mut total_bytes = 0usize;

    while let Some(mut field) = multipart
        .next_field()
        .await
        .map_err(|e| MultipartError::Malformed(e.to_string()))?
    {
        if field_count >= limits.max_fields {
            return Err(MultipartError::TooManyFields {
                limit: limits.max_fields,
            });
        }
        field_count += 1;

        let meta = if COLLECT {
            Some((
                field.name().unwrap_or("").to_string(),
                field.file_name().map(str::to_string),
                field.content_type().map(|m| m.to_string()),
            ))
        } else {
            None
        };

        let mut first_chunk: Option<Bytes> = None;
        let mut buf: Option<BytesMut> = None;
        let mut field_bytes = 0usize;
        while let Some(chunk) = field
            .chunk()
            .await
            .map_err(|e| MultipartError::Malformed(e.to_string()))?
        {
            total_bytes = total_bytes.saturating_add(chunk.len());
            if total_bytes > limits.max_total_size {
                return Err(MultipartError::TotalSizeTooLarge {
                    limit: limits.max_total_size,
                });
            }
            field_bytes = field_bytes.saturating_add(chunk.len());
            if field_bytes > limits.max_file_size {
                return Err(MultipartError::FileTooLarge {
                    limit: limits.max_file_size,
                });
            }
            if COLLECT && !chunk.is_empty() {
                match (&mut first_chunk, &mut buf) {
                    (None, None) => first_chunk = Some(chunk),
                    (Some(head), None) => {
                        let mut joined = BytesMut::with_capacity(head.len() + chunk.len());
                        joined.extend_from_slice(head);
                        joined.extend_from_slice(&chunk);
                        buf = Some(joined);
                        first_chunk = None;
                    }
                    (_, Some(joined)) => joined.extend_from_slice(&chunk),
                }
            }
        }

        if let Some((name, filename, content_type)) = meta {
            let frozen = buf
                .map(BytesMut::freeze)
                .or(first_chunk)
                .unwrap_or_default();
            let value = if filename.is_some() {
                MultipartPartValue::File(frozen)
            } else {
                match std::str::from_utf8(&frozen) {
                    Ok(text) => MultipartPartValue::Text(text.to_string()),
                    Err(_) => MultipartPartValue::File(frozen),
                }
            };
            parts.push(MultipartPart {
                name,
                filename,
                content_type,
                value,
            });
        }
    }

    Ok(parts)
}

/// Parse a `multipart/form-data` payload in Rust using `multer 3.1.0` while enforcing field and byte limits.
pub async fn parse_multipart_body(
    body: Bytes,
    content_type_header: &str,
    limits: &MultipartLimits,
) -> Result<ParsedMultipart, MultipartError> {
    let parts = drive_multipart::<true>(body, content_type_header, limits).await?;
    Ok(ParsedMultipart { parts })
}

/// Validate a `multipart/form-data` payload against size, field count, and syntax limits
/// without buffering field payloads or allocating parsed part structs.
pub async fn validate_multipart_body(
    body: Bytes,
    content_type_header: &str,
    limits: &MultipartLimits,
) -> Result<(), MultipartError> {
    let _ = drive_multipart::<false>(body, content_type_header, limits).await?;
    Ok(())
}

/// Synchronously parse a `multipart/form-data` payload without requiring a Tokio runtime.
pub fn parse_multipart_body_sync(
    body: Bytes,
    content_type_header: &str,
    limits: &MultipartLimits,
) -> Result<ParsedMultipart, MultipartError> {
    let mut fut = pin!(parse_multipart_body(body, content_type_header, limits));
    let mut cx = Context::from_waker(Waker::noop());
    match fut.as_mut().poll(&mut cx) {
        Poll::Ready(result) => result,
        Poll::Pending => Err(MultipartError::Malformed(
            "in-memory multipart parser yielded pending".to_string(),
        )),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn block_on<F: Future>(fut: F) -> F::Output {
        let mut fut = pin!(fut);
        let mut cx = Context::from_waker(Waker::noop());
        match fut.as_mut().poll(&mut cx) {
            Poll::Ready(out) => out,
            Poll::Pending => panic!("in-memory future unexpectedly yielded pending"),
        }
    }

    fn sample_body(boundary: &str) -> Vec<u8> {
        let mut out = Vec::new();
        out.extend_from_slice(
            format!(
                "--{boundary}\r\n\
                 Content-Disposition: form-data; name=\"title\"\r\n\r\n\
                 quarterly-report\r\n\
                 --{boundary}\r\n\
                 Content-Disposition: form-data; name=\"document\"; filename=\"report.bin\"\r\n\
                 Content-Type: application/octet-stream\r\n\r\n"
            )
            .as_bytes(),
        );
        out.extend_from_slice(&[0xff, 0x00, 0xfe, 0x42]);
        out.extend_from_slice(format!("\r\n--{boundary}--\r\n").as_bytes());
        out
    }

    #[test]
    fn parse_multipart_mixed_text_and_binary_file() {
        let boundary = "----VertebraCoreBoundary123";
        let ct = format!("multipart/form-data; boundary=\"{boundary}\"; charset=utf-8");
        let parsed = parse_multipart_body_sync(
            Bytes::from(sample_body(boundary)),
            &ct,
            &MultipartLimits::default(),
        )
        .expect("mixed multipart should parse");

        assert_eq!(parsed.parts.len(), 2);
        assert_eq!(parsed.parts[0].name, "title");
        assert_eq!(parsed.parts[0].filename, None);
        assert_eq!(parsed.parts[0].content_type, None);
        assert_eq!(
            parsed.parts[0].value,
            MultipartPartValue::Text("quarterly-report".to_string())
        );

        assert_eq!(parsed.parts[1].name, "document");
        assert_eq!(parsed.parts[1].filename.as_deref(), Some("report.bin"));
        assert_eq!(
            parsed.parts[1].content_type.as_deref(),
            Some("application/octet-stream")
        );
        assert_eq!(
            parsed.parts[1].value,
            MultipartPartValue::File(Bytes::from_static(&[0xff, 0x00, 0xfe, 0x42]))
        );
    }

    #[test]
    fn parse_multipart_non_utf8_text_field_falls_back_to_file_bytes() {
        let boundary = "----VertebraRawField";
        let ct = format!("multipart/form-data; boundary={boundary}");
        let mut body = Vec::new();
        body.extend_from_slice(
            format!(
                "--{boundary}\r\n\
                 Content-Disposition: form-data; name=\"blob\"\r\n\r\n"
            )
            .as_bytes(),
        );
        body.extend_from_slice(&[0x80, 0x81, 0xff]);
        body.extend_from_slice(format!("\r\n--{boundary}--\r\n").as_bytes());

        let parsed = parse_multipart_body_sync(Bytes::from(body), &ct, &MultipartLimits::default())
            .expect("non-utf8 field should fall back to File");

        assert_eq!(parsed.parts.len(), 1);
        assert_eq!(parsed.parts[0].filename, None);
        assert_eq!(
            parsed.parts[0].value,
            MultipartPartValue::File(Bytes::from_static(&[0x80, 0x81, 0xff]))
        );
    }

    #[test]
    fn parse_multipart_empty_body_and_missing_boundary() {
        let parsed = parse_multipart_body_sync(
            Bytes::new(),
            "multipart/form-data; boundary=----EmptyBoundary",
            &MultipartLimits::default(),
        )
        .expect("empty body with valid boundary should return empty parts");
        assert!(parsed.parts.is_empty());

        let missing = parse_multipart_body_sync(
            Bytes::new(),
            "multipart/form-data",
            &MultipartLimits::default(),
        )
        .expect_err("missing boundary must fail");
        assert!(matches!(missing, MultipartError::MissingBoundary));
        assert_eq!(missing.status_code(), StatusCode::BAD_REQUEST);
        assert_eq!(missing.status_code_u16(), 400);

        let malformed = parse_multipart_body_sync(
            Bytes::from_static(b"not-a-multipart-stream"),
            "multipart/form-data; boundary=----ValidBoundary",
            &MultipartLimits::default(),
        )
        .expect_err("corrupt stream must fail");
        assert!(matches!(malformed, MultipartError::Malformed(_)));
        assert_eq!(malformed.status_code(), StatusCode::BAD_REQUEST);
    }

    #[test]
    fn parse_multipart_enforces_field_file_and_total_limits() {
        let boundary = "----VertebraLimitBoundary";
        let ct = format!("multipart/form-data; boundary={boundary}");
        let body = Bytes::from(sample_body(boundary));

        let too_many_fields = parse_multipart_body_sync(
            body.clone(),
            &ct,
            &MultipartLimits {
                max_fields: 1,
                max_file_size: 1024,
                max_total_size: 4096,
            },
        )
        .expect_err("exceeding max_fields must fail");
        assert!(matches!(
            too_many_fields,
            MultipartError::TooManyFields { limit: 1 }
        ));
        assert_eq!(too_many_fields.status_code(), StatusCode::PAYLOAD_TOO_LARGE);

        let file_too_large = parse_multipart_body_sync(
            body.clone(),
            &ct,
            &MultipartLimits {
                max_fields: 8,
                max_file_size: 2,
                max_total_size: 4096,
            },
        )
        .expect_err("exceeding max_file_size must fail");
        assert!(matches!(
            file_too_large,
            MultipartError::FileTooLarge { limit: 2 }
        ));
        assert_eq!(file_too_large.status_code(), StatusCode::PAYLOAD_TOO_LARGE);

        let total_too_large = parse_multipart_body_sync(
            body,
            &ct,
            &MultipartLimits {
                max_fields: 8,
                max_file_size: 1024,
                max_total_size: 16,
            },
        )
        .expect_err("exceeding max_total_size must fail");
        assert!(matches!(
            total_too_large,
            MultipartError::TotalSizeTooLarge { limit: 16 }
        ));
        assert_eq!(total_too_large.status_code(), StatusCode::PAYLOAD_TOO_LARGE);
    }

    #[test]
    fn validate_multipart_matches_parse_limits_and_malformed_inputs() {
        let boundary = "----VertebraValidateBoundary";
        let ct = format!("multipart/form-data; boundary={boundary}");
        let body = Bytes::from(sample_body(boundary));

        // Valid body
        block_on(validate_multipart_body(
            body.clone(),
            &ct,
            &MultipartLimits::default(),
        ))
        .expect("valid multipart body should validate");

        // Empty body with valid boundary
        block_on(validate_multipart_body(
            Bytes::new(),
            &ct,
            &MultipartLimits::default(),
        ))
        .expect("empty body with valid boundary should validate");

        // Missing boundary -> 400
        let missing = block_on(validate_multipart_body(
            body.clone(),
            "multipart/form-data",
            &MultipartLimits::default(),
        ))
        .expect_err("missing boundary must fail");
        assert!(matches!(missing, MultipartError::MissingBoundary));
        assert_eq!(missing.status_code_u16(), 400);

        // Truncated / malformed body -> 400
        let truncated = Bytes::from(format!(
            "--{boundary}\r\nContent-Disposition: form-data; name=\"a\"\r\n\r\npartial"
        ));
        let malformed = block_on(validate_multipart_body(
            truncated.clone(),
            &ct,
            &MultipartLimits::default(),
        ))
        .expect_err("truncated stream must fail");
        let parsed_malformed =
            parse_multipart_body_sync(truncated, &ct, &MultipartLimits::default())
                .expect_err("parse must also fail on truncated stream");
        assert!(matches!(malformed, MultipartError::Malformed(_)));
        assert_eq!(malformed.status_code_u16(), 400);
        assert_eq!(
            malformed.status_code_u16(),
            parsed_malformed.status_code_u16()
        );

        // Too many fields -> 413
        let too_many_fields = block_on(validate_multipart_body(
            body.clone(),
            &ct,
            &MultipartLimits {
                max_fields: 1,
                max_file_size: 1024,
                max_total_size: 4096,
            },
        ))
        .expect_err("exceeding max_fields must fail");
        assert!(matches!(
            too_many_fields,
            MultipartError::TooManyFields { limit: 1 }
        ));
        assert_eq!(too_many_fields.status_code_u16(), 413);

        // Oversized field -> 413
        let file_too_large = block_on(validate_multipart_body(
            body.clone(),
            &ct,
            &MultipartLimits {
                max_fields: 8,
                max_file_size: 2,
                max_total_size: 4096,
            },
        ))
        .expect_err("exceeding max_file_size must fail");
        assert!(matches!(
            file_too_large,
            MultipartError::FileTooLarge { limit: 2 }
        ));
        assert_eq!(file_too_large.status_code_u16(), 413);

        // Oversized total -> 413
        let total_too_large = block_on(validate_multipart_body(
            body,
            &ct,
            &MultipartLimits {
                max_fields: 8,
                max_file_size: 1024,
                max_total_size: 16,
            },
        ))
        .expect_err("exceeding max_total_size must fail");
        assert!(matches!(
            total_too_large,
            MultipartError::TotalSizeTooLarge { limit: 16 }
        ));
        assert_eq!(total_too_large.status_code_u16(), 413);
    }
}
