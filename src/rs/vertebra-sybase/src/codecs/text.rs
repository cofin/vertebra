//! Sybase TDS 5.0 character, UTF-16LE unicode, LOB (`TEXT`/`UNITEXT`/`IMAGE`), and binary codecs.

use crate::codecs::{SybaseCellValue, SybaseColumnMeta, SybaseTypeId};
use crate::errors::SybaseError;

/// Decode strict UTF-8 character bytes (`CHAR`, `VARCHAR`, `LONGCHAR`, `TEXT`).
///
/// An empty slice represents a TDS 5.0 null value; a single space (`b" "`) stays `" "`.
pub fn decode_utf8(raw: &[u8]) -> Result<SybaseCellValue, SybaseError> {
    if raw.is_empty() {
        return Ok(SybaseCellValue::Null);
    }
    let s = std::str::from_utf8(raw)
        .map_err(|e| SybaseError::data(format!("invalid UTF-8 in Sybase character value: {e}")))?;
    Ok(SybaseCellValue::String(s.to_string()))
}

/// Decode non-null UTF-8 character bytes (preserving empty string `""`).
pub fn decode_utf8_non_null(raw: &[u8]) -> Result<SybaseCellValue, SybaseError> {
    let s = std::str::from_utf8(raw)
        .map_err(|e| SybaseError::data(format!("invalid UTF-8 in Sybase character value: {e}")))?;
    Ok(SybaseCellValue::String(s.to_string()))
}

/// Decode UTF-16LE bytes (`UNICHAR`, `UNIVARCHAR`, `UNITEXT`), rejecting odd byte counts
/// and unpaired surrogates with [`SybaseError::data`].
pub fn decode_utf16le(raw: &[u8]) -> Result<SybaseCellValue, SybaseError> {
    if raw.is_empty() {
        return Ok(SybaseCellValue::Null);
    }
    decode_utf16le_non_null(raw)
}

/// Decode non-null UTF-16LE bytes (preserving empty string `""`).
pub fn decode_utf16le_non_null(raw: &[u8]) -> Result<SybaseCellValue, SybaseError> {
    if !raw.len().is_multiple_of(2) {
        return Err(SybaseError::data(format!(
            "invalid Sybase UTF-16LE byte length {}: must be even",
            raw.len()
        )));
    }
    let (chunks, _) = raw.as_chunks::<2>();
    let units = chunks.iter().map(|chunk| u16::from_le_bytes(*chunk));
    let mut out = String::with_capacity(raw.len() / 2);
    for decoded in char::decode_utf16(units) {
        let ch = decoded.map_err(|e| {
            SybaseError::data(format!(
                "invalid UTF-16LE surrogate in Sybase unicode value: {e}"
            ))
        })?;
        out.push(ch);
    }
    Ok(SybaseCellValue::String(out))
}

/// Decode raw binary bytes (`BINARY`, `VARBINARY`, non-unicode `LONGBINARY`, `IMAGE`).
pub fn decode_binary(raw: &[u8]) -> SybaseCellValue {
    if raw.is_empty() {
        SybaseCellValue::Null
    } else {
        SybaseCellValue::Bytes(raw.to_vec())
    }
}

/// Decode a `LONGBINARY` payload, interpreting usertypes `34` (`unichar`) and `35`
/// (`univarchar`) as UTF-16LE strings and all other usertypes as raw bytes.
pub fn decode_long_binary(
    col: &SybaseColumnMeta,
    raw: &[u8],
) -> Result<SybaseCellValue, SybaseError> {
    if col.is_unicode_binary() {
        decode_utf16le(raw)
    } else {
        Ok(decode_binary(raw))
    }
}

/// Decode an already-extracted LOB payload (`TEXT`, `UNITEXT`, or `IMAGE`).
pub fn decode_lob_payload(
    col: &SybaseColumnMeta,
    raw: &[u8],
) -> Result<SybaseCellValue, SybaseError> {
    match col.data_type {
        SybaseTypeId::Text => decode_utf8(raw),
        SybaseTypeId::UniText => decode_utf16le(raw),
        SybaseTypeId::Image if col.is_unitext_image() => decode_utf16le(raw),
        SybaseTypeId::Image => Ok(decode_binary(raw)),
        other => Err(SybaseError::protocol(format!(
            "decode_lob_payload called for non-LOB type {other:?}"
        ))),
    }
}

/// Decode a wire-framed Sybase LOB (`TEXT`, `UNITEXT`, `IMAGE`) from a cursor:
/// 1-byte text pointer length (`0` is null), text pointer, 8-byte timestamp, 4-byte LE data length,
/// and payload bytes.
pub fn decode_lob_from_cursor(
    cursor: &mut &[u8],
    col: &SybaseColumnMeta,
) -> Result<SybaseCellValue, SybaseError> {
    let Some((&txtptr_len, rest)) = cursor.split_first() else {
        return Err(SybaseError::protocol("truncated Sybase LOB textptr length"));
    };
    *cursor = rest;
    if txtptr_len == 0 {
        return Ok(SybaseCellValue::Null);
    }

    let skip_len = usize::from(txtptr_len) + 8;
    if cursor.len() < skip_len + 4 {
        return Err(SybaseError::protocol(
            "truncated Sybase LOB textptr, timestamp, or data length",
        ));
    }
    *cursor = &cursor[skip_len..];

    let data_len = u32::from_le_bytes([cursor[0], cursor[1], cursor[2], cursor[3]]) as usize;
    *cursor = &cursor[4..];

    if cursor.len() < data_len {
        return Err(SybaseError::protocol(format!(
            "truncated Sybase LOB payload: expected {data_len} bytes, got {}",
            cursor.len()
        )));
    }
    let payload = &cursor[..data_len];
    *cursor = &cursor[data_len..];

    match col.data_type {
        SybaseTypeId::Text => decode_utf8_non_null(payload),
        SybaseTypeId::UniText => decode_utf16le_non_null(payload),
        SybaseTypeId::Image if col.is_unitext_image() => decode_utf16le_non_null(payload),
        SybaseTypeId::Image => Ok(SybaseCellValue::Bytes(payload.to_vec())),
        other => Err(SybaseError::protocol(format!(
            "decode_lob_from_cursor called for non-LOB type {other:?}"
        ))),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::errors::SybaseErrorKind;

    fn col(data_type: SybaseTypeId, usertype: u32) -> SybaseColumnMeta {
        SybaseColumnMeta {
            name: "c".to_string(),
            label: "c".to_string(),
            catalog: String::new(),
            schema: String::new(),
            table: String::new(),
            status: 0,
            usertype,
            data_type,
            max_len: 0,
            precision: 0,
            scale: 0,
            nullable: true,
        }
    }

    fn utf16le_bytes(s: &str) -> Vec<u8> {
        s.encode_utf16().flat_map(u16::to_le_bytes).collect()
    }

    #[test]
    fn unichar_over_longbinary_decodes_utf16le() {
        let meta = col(SybaseTypeId::LongBinary, 34);
        assert!(meta.is_unicode_binary());
        let raw = utf16le_bytes("hé");
        assert_eq!(
            decode_long_binary(&meta, &raw).unwrap(),
            SybaseCellValue::String("hé".to_string())
        );
    }

    #[test]
    fn odd_length_univarchar_and_unpaired_surrogate_return_data_error() {
        let meta = col(SybaseTypeId::LongBinary, 35);
        let err = decode_long_binary(&meta, &[0x61, 0x00, 0x62]).unwrap_err();
        assert_eq!(err.kind, SybaseErrorKind::Data);

        let unpaired = [0x00, 0xD8];
        let err2 = decode_long_binary(&meta, &unpaired).unwrap_err();
        assert_eq!(err2.kind, SybaseErrorKind::Data);
    }

    #[test]
    fn lob_text_null_when_pointer_length_zero() {
        let meta = col(SybaseTypeId::Text, 0);
        let raw = [0x00_u8];
        let mut cursor = &raw[..];
        assert_eq!(
            decode_lob_from_cursor(&mut cursor, &meta).unwrap(),
            SybaseCellValue::Null
        );
        assert!(cursor.is_empty());
    }

    #[test]
    fn unitext_and_unitext_as_image_decode_utf16le() {
        let payload = utf16le_bytes("ok");
        let mut wire = Vec::new();
        wire.push(16);
        wire.extend_from_slice(&[0x11; 16]);
        wire.extend_from_slice(&[0x22; 8]);
        wire.extend_from_slice(&(payload.len() as u32).to_le_bytes());
        wire.extend_from_slice(&payload);

        let unitext_meta = col(SybaseTypeId::UniText, 36);
        let mut c1 = &wire[..];
        assert_eq!(
            decode_lob_from_cursor(&mut c1, &unitext_meta).unwrap(),
            SybaseCellValue::String("ok".to_string())
        );

        let image_unitext_meta = col(SybaseTypeId::Image, 36);
        assert!(image_unitext_meta.is_unitext_image());
        let mut c2 = &wire[..];
        assert_eq!(
            decode_lob_from_cursor(&mut c2, &image_unitext_meta).unwrap(),
            SybaseCellValue::String("ok".to_string())
        );
    }

    #[test]
    fn invalid_utf8_and_single_space_behavior() {
        let err = decode_utf8(&[0xFF]).unwrap_err();
        assert_eq!(err.kind, SybaseErrorKind::Data);

        assert_eq!(
            decode_utf8(b" ").unwrap(),
            SybaseCellValue::String(" ".to_string())
        );
        assert_eq!(decode_utf8(b"").unwrap(), SybaseCellValue::Null);
    }
}
