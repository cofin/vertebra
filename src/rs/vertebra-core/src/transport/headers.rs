/// Zero-allocation iterator over raw encoded headers.
///
/// Format per header: `[name_len: u8][name: bytes][value_len: u16 LE][value: bytes]`
pub fn iter_raw_headers(data: &[u8]) -> impl Iterator<Item = (&[u8], &[u8])> + '_ {
    let mut pos = 0;
    std::iter::from_fn(move || {
        if pos >= data.len() {
            return None;
        }
        let name_len = data[pos] as usize;
        pos += 1;
        if pos + name_len > data.len() {
            pos = data.len();
            return None;
        }
        let name = &data[pos..pos + name_len];
        pos += name_len;

        if pos + 2 > data.len() {
            pos = data.len();
            return None;
        }
        let value_len = u16::from_le_bytes([data[pos], data[pos + 1]]) as usize;
        pos += 2;
        if pos + value_len > data.len() {
            pos = data.len();
            return None;
        }
        let value = &data[pos..pos + value_len];
        pos += value_len;

        Some((name, value))
    })
}

/// Decode request text, treating malformed bytes as an empty field.
#[inline]
pub fn fast_utf8_str(bytes: &[u8]) -> &str {
    if bytes.is_ascii() {
        // SAFETY: Every ASCII byte is a complete one-byte UTF-8 code point.
        unsafe { std::str::from_utf8_unchecked(bytes) }
    } else {
        std::str::from_utf8(bytes).unwrap_or("")
    }
}

/// Encoded size including the two length fields, or `0` when the pair exceeds wire limits
/// (`name.len() > u8::MAX` or `value.len() > u16::MAX`).
#[inline]
pub fn compact_pair_len(name: &[u8], value: &[u8]) -> usize {
    if name.len() > u8::MAX as usize || value.len() > u16::MAX as usize {
        return 0;
    }
    3 + name.len() + value.len()
}

/// Append one `[name_len: u8][name][value_len: u16 LE][value]` pair in the compact header format.
///
/// Returns `false` without mutating `buf` when `name.len() > u8::MAX` or `value.len() > u16::MAX`,
/// avoiding silent wire truncation.
#[inline]
#[must_use]
pub fn push_compact_pair(buf: &mut Vec<u8>, name: &[u8], value: &[u8]) -> bool {
    let (Ok(name_len), Ok(value_len)) = (u8::try_from(name.len()), u16::try_from(value.len()))
    else {
        return false;
    };
    buf.push(name_len);
    buf.extend_from_slice(name);
    buf.extend_from_slice(&value_len.to_le_bytes());
    buf.extend_from_slice(value);
    true
}

/// Encode headers from an arbitrary iterator into the compact binary format without an
/// intermediate `Vec` of owned header pairs.
///
/// Format per header: `[name_len: u8][name: bytes][value_len: u16 LE][value: bytes]`
pub fn encode_headers_compact_iter<I, K, V>(headers: I) -> Vec<u8>
where
    I: IntoIterator<Item = (K, V)>,
    K: AsRef<[u8]>,
    V: AsRef<[u8]>,
{
    let iter = headers.into_iter();
    let (lower, _) = iter.size_hint();
    let mut buf = if lower == 0 {
        Vec::new()
    } else {
        Vec::with_capacity(lower.saturating_mul(32))
    };
    for (name, value) in iter {
        let _ = push_compact_pair(&mut buf, name.as_ref(), value.as_ref());
    }
    buf
}

/// Encode headers into the compact binary format.
///
/// Format per header: `[name_len: u8][name: bytes][value_len: u16 LE][value: bytes]`
pub fn encode_headers_compact<K: AsRef<[u8]>, V: AsRef<[u8]>>(headers: &[(K, V)]) -> Vec<u8> {
    if headers.is_empty() {
        return Vec::new();
    }
    let size: usize = headers
        .iter()
        .map(|(k, v)| compact_pair_len(k.as_ref(), v.as_ref()))
        .sum();
    let mut buf = Vec::with_capacity(size);
    for (name, value) in headers {
        let _ = push_compact_pair(&mut buf, name.as_ref(), value.as_ref());
    }
    buf
}

/// Encode router-matched path parameters in the compact header format.
///
/// Format per parameter: `[name_len: u8][name: bytes][value_len: u16 LE][value: bytes]`;
/// [`iter_raw_headers`] decodes it. Values stay percent-encoded as matched. Returns an
/// empty buffer, without allocating, when there are no parameters.
pub fn encode_path_params<'a>(
    params: impl IntoIterator<Item = (&'a str, &'a str)>,
) -> bytes::Bytes {
    encode_path_params_vec(params).into()
}

pub(super) fn encode_path_params_vec<'a>(
    params: impl IntoIterator<Item = (&'a str, &'a str)>,
) -> Vec<u8> {
    let mut params = params.into_iter();
    let mut inline = [("", ""); 4];
    for i in 0..inline.len() {
        let Some(pair) = params.next() else {
            return encode_headers_compact(&inline[..i]);
        };
        inline[i] = pair;
    }
    let Some(next) = params.next() else {
        return encode_headers_compact(&inline);
    };
    let mut pairs = Vec::with_capacity(inline.len() + 1 + params.size_hint().0);
    pairs.extend(inline);
    pairs.push(next);
    pairs.extend(params);
    encode_headers_compact(&pairs)
}

/// Decode headers from the compact binary format.
///
/// Format per header: `[name_len: u8][name: bytes][value_len: u16 LE][value: bytes]`
pub fn decode_headers_raw(data: &[u8]) -> Vec<(Vec<u8>, Vec<u8>)> {
    iter_raw_headers(data)
        .map(|(k, v)| (k.to_vec(), v.to_vec()))
        .collect()
}
