//! Fastpath agentic JSON-RPC classification and schema digest caching.

use std::collections::BTreeMap;
use std::fmt;
use std::sync::{PoisonError, RwLock};

use pyo3::prelude::*;
use pyo3::types::PyBytes;
use serde::de::{self, Deserialize, Deserializer, IgnoredAny, MapAccess, SeqAccess, Visitor};

pub const FRAME_KIND_NOTIFICATION: u8 = 0;
pub const FRAME_KIND_SINGLE_REQUEST: u8 = 1;
pub const FRAME_KIND_BATCH_REQUEST: u8 = 2;
pub const FRAME_KIND_RESPONSE: u8 = 3;

/// Payload size at which frame classification releases the GIL.
const DETACH_MIN_BYTES: usize = 64 * 1024;

/// 64-bit FNV-1a hash offset basis and prime.
const FNV_OFFSET_BASIS: u64 = 0xcbf29ce484222325;
const FNV_PRIME: u64 = 0x100000001b3;

fn fnv1a_extend(mut hash: u64, bytes: &[u8]) -> u64 {
    for &b in bytes {
        hash ^= b as u64;
        hash = hash.wrapping_mul(FNV_PRIME);
    }
    hash
}

pub fn fnv1a_64(bytes: &[u8]) -> u64 {
    fnv1a_extend(FNV_OFFSET_BASIS, bytes)
}

type FrameClass = (u8, Option<String>, Option<String>);

/// Envelope keys the classifier reads; every other key maps to `Other`.
enum EnvelopeKey {
    Method,
    Id,
    Result,
    Error,
    Other,
}

impl<'de> Deserialize<'de> for EnvelopeKey {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        struct KeyVisitor;

        impl Visitor<'_> for KeyVisitor {
            type Value = EnvelopeKey;

            fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                f.write_str("a JSON-RPC member name")
            }

            fn visit_str<E: de::Error>(self, key: &str) -> Result<EnvelopeKey, E> {
                Ok(match key {
                    "method" => EnvelopeKey::Method,
                    "id" => EnvelopeKey::Id,
                    "result" => EnvelopeKey::Result,
                    "error" => EnvelopeKey::Error,
                    _ => EnvelopeKey::Other,
                })
            }
        }

        deserializer.deserialize_str(KeyVisitor)
    }
}

/// JSON-RPC `id` rendered as text: a string as-is, a number as JSON text, `null` as `"null"`.
struct IdText(String);

impl<'de> Deserialize<'de> for IdText {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        struct IdVisitor;

        impl Visitor<'_> for IdVisitor {
            type Value = IdText;

            fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                f.write_str("a string, number, or null JSON-RPC id")
            }

            fn visit_str<E: de::Error>(self, v: &str) -> Result<IdText, E> {
                Ok(IdText(v.to_owned()))
            }

            fn visit_string<E: de::Error>(self, v: String) -> Result<IdText, E> {
                Ok(IdText(v))
            }

            fn visit_u64<E: de::Error>(self, v: u64) -> Result<IdText, E> {
                Ok(IdText(v.to_string()))
            }

            fn visit_i64<E: de::Error>(self, v: i64) -> Result<IdText, E> {
                Ok(IdText(v.to_string()))
            }

            fn visit_f64<E: de::Error>(self, v: f64) -> Result<IdText, E> {
                serde_json::Number::from_f64(v)
                    .map(|n| IdText(n.to_string()))
                    .ok_or_else(|| E::custom("JSON-RPC id is not a finite number"))
            }

            fn visit_unit<E: de::Error>(self) -> Result<IdText, E> {
                Ok(IdText("null".to_owned()))
            }
        }

        deserializer.deserialize_any(IdVisitor)
    }
}

/// A `method` value: the string when it is one, else `None` with the value skipped.
///
/// A non-string method still classifies, so callers answer Invalid Request with the id.
struct MethodText(Option<String>);

impl<'de> Deserialize<'de> for MethodText {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        struct MethodVisitor;

        impl<'de> Visitor<'de> for MethodVisitor {
            type Value = MethodText;

            fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                f.write_str("a JSON value")
            }

            fn visit_str<E: de::Error>(self, v: &str) -> Result<MethodText, E> {
                Ok(MethodText(Some(v.to_owned())))
            }

            fn visit_string<E: de::Error>(self, v: String) -> Result<MethodText, E> {
                Ok(MethodText(Some(v)))
            }

            fn visit_bool<E: de::Error>(self, _: bool) -> Result<MethodText, E> {
                Ok(MethodText(None))
            }

            fn visit_i64<E: de::Error>(self, _: i64) -> Result<MethodText, E> {
                Ok(MethodText(None))
            }

            fn visit_u64<E: de::Error>(self, _: u64) -> Result<MethodText, E> {
                Ok(MethodText(None))
            }

            fn visit_f64<E: de::Error>(self, _: f64) -> Result<MethodText, E> {
                Ok(MethodText(None))
            }

            fn visit_unit<E: de::Error>(self) -> Result<MethodText, E> {
                Ok(MethodText(None))
            }

            fn visit_seq<A: SeqAccess<'de>>(self, mut seq: A) -> Result<MethodText, A::Error> {
                while seq.next_element::<IgnoredAny>()?.is_some() {}
                Ok(MethodText(None))
            }

            fn visit_map<A: MapAccess<'de>>(self, mut map: A) -> Result<MethodText, A::Error> {
                while map.next_entry::<IgnoredAny, IgnoredAny>()?.is_some() {}
                Ok(MethodText(None))
            }
        }

        deserializer.deserialize_any(MethodVisitor)
    }
}

/// Envelope fields of one JSON-RPC object, read without building a value tree.
struct FrameProbe {
    method: Option<String>,
    id: Option<String>,
    has_result: bool,
    has_error: bool,
}

impl<'de> Deserialize<'de> for FrameProbe {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        struct ProbeVisitor;

        impl<'de> Visitor<'de> for ProbeVisitor {
            type Value = FrameProbe;

            fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                f.write_str("a JSON-RPC object")
            }

            fn visit_map<A: MapAccess<'de>>(self, mut map: A) -> Result<FrameProbe, A::Error> {
                let mut probe = FrameProbe {
                    method: None,
                    id: None,
                    has_result: false,
                    has_error: false,
                };
                let mut has_method = false;
                while let Some(key) = map.next_key::<EnvelopeKey>()? {
                    match key {
                        EnvelopeKey::Method => {
                            if has_method {
                                return Err(de::Error::duplicate_field("method"));
                            }
                            has_method = true;
                            probe.method = map.next_value::<MethodText>()?.0;
                        }
                        EnvelopeKey::Id => {
                            if probe.id.is_some() {
                                return Err(de::Error::duplicate_field("id"));
                            }
                            probe.id = Some(map.next_value::<IdText>()?.0);
                        }
                        EnvelopeKey::Result => {
                            if probe.has_result {
                                return Err(de::Error::duplicate_field("result"));
                            }
                            probe.has_result = true;
                            map.next_value::<IgnoredAny>()?;
                        }
                        EnvelopeKey::Error => {
                            if probe.has_error {
                                return Err(de::Error::duplicate_field("error"));
                            }
                            probe.has_error = true;
                            map.next_value::<IgnoredAny>()?;
                        }
                        EnvelopeKey::Other => {
                            map.next_value::<IgnoredAny>()?;
                        }
                    }
                }
                Ok(probe)
            }
        }

        deserializer.deserialize_map(ProbeVisitor)
    }
}

fn classify_frame(payload: &[u8]) -> Result<FrameClass, String> {
    let trimmed = payload.trim_ascii();
    if trimmed.starts_with(b"[") {
        return Ok((FRAME_KIND_BATCH_REQUEST, None, None));
    }
    if !trimmed.starts_with(b"{") {
        return Err("Invalid JSON-RPC frame: must start with { or [".to_owned());
    }

    let probe: FrameProbe =
        serde_json::from_slice(trimmed).map_err(|e| format!("JSON-RPC parse error: {e}"))?;

    Ok(match probe.method {
        Some(method) if probe.id.is_some() => (FRAME_KIND_SINGLE_REQUEST, Some(method), probe.id),
        Some(method) => (FRAME_KIND_NOTIFICATION, Some(method), None),
        None if probe.has_result || probe.has_error => (FRAME_KIND_RESPONSE, None, probe.id),
        None => (FRAME_KIND_SINGLE_REQUEST, None, probe.id),
    })
}

/// Return `(frame_kind, method, id)` for a raw JSON-RPC payload.
///
/// For individual messages, read `method` and `id` and check for `result` or `error`.
/// A missing or non-string method yields `None`. Batches return `None` for both fields.
/// Parsing detaches from Python for payloads of at least `DETACH_MIN_BYTES` bytes.
#[pyfunction]
pub fn classify_jsonrpc_frame(py: Python<'_>, payload: &[u8]) -> PyResult<FrameClass> {
    let classified = if payload.len() >= DETACH_MIN_BYTES {
        py.detach(|| classify_frame(payload))
    } else {
        classify_frame(payload)
    };
    classified.map_err(pyo3::exceptions::PyValueError::new_err)
}

type CachedSchemaEntry = (u64, String, Vec<u8>);

/// One entry's share of the combined digest: FNV-1a over the key and the little-endian digest.
fn contribution(key: &str, digest: u64) -> u64 {
    fnv1a_extend(fnv1a_64(key.as_bytes()), &digest.to_le_bytes())
}

fn format_combined(combined: u64) -> String {
    format!("\"W/{:016x}\"", combined)
}

/// Cached entries with the order-independent combined digest kept current on insert.
struct DigestState {
    entries: BTreeMap<String, CachedSchemaEntry>,
    combined: u64,
    etag: String,
}

impl DigestState {
    fn new() -> Self {
        Self {
            entries: BTreeMap::new(),
            combined: 0,
            etag: format_combined(0),
        }
    }

    fn insert(&mut self, key: &str, entry: CachedSchemaEntry) {
        let added = contribution(key, entry.0);
        let removed = self
            .entries
            .insert(key.to_owned(), entry)
            .map_or(0, |(old_digest, _, _)| contribution(key, old_digest));
        self.combined = self.combined.wrapping_sub(removed).wrapping_add(added);
        self.etag = format_combined(self.combined);
    }
}

/// Thread-safe digest and byte cache for tool and skill JSON Schema payloads.
#[pyclass(name = "SchemaDigestCache", frozen, immutable_type)]
pub struct SchemaDigestCache {
    inner: RwLock<DigestState>,
}

impl Default for SchemaDigestCache {
    fn default() -> Self {
        Self::new()
    }
}

#[pymethods]
impl SchemaDigestCache {
    #[new]
    pub fn new() -> Self {
        Self {
            inner: RwLock::new(DigestState::new()),
        }
    }

    #[staticmethod]
    pub fn compute_schema_digest(bytes: &[u8]) -> u64 {
        fnv1a_64(bytes)
    }

    pub fn put(&self, key: &str, json_bytes: &[u8]) -> (u64, String) {
        let digest = fnv1a_64(json_bytes);
        let etag = format!("\"{:016x}\"", digest);
        let entry = (digest, etag.clone(), json_bytes.to_vec());
        self.inner
            .write()
            .unwrap_or_else(PoisonError::into_inner)
            .insert(key, entry);
        (digest, etag)
    }

    pub fn get_etag(&self, key: &str) -> Option<String> {
        let state = self.inner.read().unwrap_or_else(PoisonError::into_inner);
        state.entries.get(key).map(|(_, etag, _)| etag.clone())
    }

    pub fn get_bytes<'py>(&self, py: Python<'py>, key: &str) -> Option<Bound<'py, PyBytes>> {
        let state = self.inner.read().unwrap_or_else(PoisonError::into_inner);
        state
            .entries
            .get(key)
            .map(|(_, _, bytes)| PyBytes::new(py, bytes))
    }

    pub fn combined_etag(&self) -> String {
        self.inner
            .read()
            .unwrap_or_else(PoisonError::into_inner)
            .etag
            .clone()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn state_of(entries: &[(&str, &[u8])]) -> DigestState {
        let mut state = DigestState::new();
        for (key, bytes) in entries {
            let digest = fnv1a_64(bytes);
            state.insert(key, (digest, format!("\"{digest:016x}\""), bytes.to_vec()));
        }
        state
    }

    #[test]
    fn contribution_is_stable_for_a_fixed_key_and_digest() {
        let mut bytes = b"tool:search".to_vec();
        bytes.extend_from_slice(&0x0123_4567_89ab_cdef_u64.to_le_bytes());
        assert_eq!(
            contribution("tool:search", 0x0123_4567_89ab_cdef),
            fnv1a_64(&bytes)
        );
        assert_eq!(contribution("", 0), fnv1a_64(&[0; 8]));
        assert_ne!(
            contribution("tool:search", 1),
            contribution("tool:search", 2)
        );
        assert_ne!(contribution("tool:a", 1), contribution("tool:b", 1));
    }

    #[test]
    fn empty_state_has_the_zero_etag() {
        let state = DigestState::new();
        assert_eq!(state.combined, 0);
        assert_eq!(state.etag, "\"W/0000000000000000\"");
    }

    #[test]
    fn combined_digest_ignores_insertion_order() {
        let forward = state_of(&[("tool:a", b"{}"), ("tool:b", b"[1]"), ("skill:c", b"null")]);
        let reverse = state_of(&[("skill:c", b"null"), ("tool:b", b"[1]"), ("tool:a", b"{}")]);
        assert_eq!(forward.combined, reverse.combined);
        assert_eq!(forward.etag, reverse.etag);
        assert_ne!(forward.combined, 0);
    }

    #[test]
    fn replacing_a_key_matches_a_fresh_state() {
        let replaced = state_of(&[
            ("tool:a", b"{}"),
            ("tool:b", b"[1]"),
            ("tool:a", b"{\"type\":\"object\"}"),
            ("tool:b", b"[1]"),
        ]);
        let fresh = state_of(&[("tool:b", b"[1]"), ("tool:a", b"{\"type\":\"object\"}")]);
        assert_eq!(replaced.combined, fresh.combined);
        assert_eq!(replaced.etag, fresh.etag);
        assert_eq!(replaced.entries.len(), 2);
    }

    #[test]
    fn classify_frame_reads_only_the_envelope() {
        let request = |id: &str| {
            (
                FRAME_KIND_SINGLE_REQUEST,
                Some("m".to_owned()),
                Some(id.to_owned()),
            )
        };
        let cases: &[(&[u8], FrameClass)] = &[
            (b" [1, 2", (FRAME_KIND_BATCH_REQUEST, None, None)),
            (
                br#"{"method":"m","id":"a","params":{"id":[1]}}"#,
                request("a"),
            ),
            (
                br#"{"params":[{"method":"x"}],"id":7,"method":"m"}"#,
                request("7"),
            ),
            (br#"{"method":"m","id":-3}"#, request("-3")),
            (br#"{"method":"m","id":1.0}"#, request("1.0")),
            (br#"{"method":"m","id":null}"#, request("null")),
            (
                br#"{"method":"m"}"#,
                (FRAME_KIND_NOTIFICATION, Some("m".to_owned()), None),
            ),
            (
                br#"{"id":"r","result":null}"#,
                (FRAME_KIND_RESPONSE, None, Some("r".to_owned())),
            ),
            (
                br#"{"error":{"code":1}}"#,
                (FRAME_KIND_RESPONSE, None, None),
            ),
            (
                br#"{"id":4}"#,
                (FRAME_KIND_SINGLE_REQUEST, None, Some("4".to_owned())),
            ),
            (b"{}", (FRAME_KIND_SINGLE_REQUEST, None, None)),
            (
                br#"{"method":1,"id":2}"#,
                (FRAME_KIND_SINGLE_REQUEST, None, Some("2".to_owned())),
            ),
            (
                br#"{"method":null,"id":"x"}"#,
                (FRAME_KIND_SINGLE_REQUEST, None, Some("x".to_owned())),
            ),
            (
                br#"{"id":3,"method":{"name":["m"]}}"#,
                (FRAME_KIND_SINGLE_REQUEST, None, Some("3".to_owned())),
            ),
            (
                br#"{"method":["m"],"id":4}"#,
                (FRAME_KIND_SINGLE_REQUEST, None, Some("4".to_owned())),
            ),
            (
                br#"{"method":true}"#,
                (FRAME_KIND_SINGLE_REQUEST, None, None),
            ),
        ];
        for (payload, expected) in cases {
            assert_eq!(
                classify_frame(payload).as_ref(),
                Ok(expected),
                "{}",
                String::from_utf8_lossy(payload)
            );
        }
    }

    #[test]
    fn classify_frame_rejects_invalid_envelopes() {
        let cases: &[&[u8]] = &[
            b"",
            b"\"text\"",
            b"{",
            br#"{"method":"m"} x"#,
            br#"{"method":"m","id":[1]}"#,
            br#"{"method":"m","id":{"a":1}}"#,
            br#"{"method":"m","id":true}"#,
            br#"{"method":"m","method":"n"}"#,
            br#"{"method":1,"method":"n"}"#,
            br#"{"id":1,"id":1}"#,
            br#"{"result":1,"result":2}"#,
            br#"{"error":null,"error":null}"#,
        ];
        for payload in cases {
            assert!(
                classify_frame(payload).is_err(),
                "{}",
                String::from_utf8_lossy(payload)
            );
        }
    }
}
