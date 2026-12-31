//! Model provider streams: one connection, framing, and typed extraction per request.

use std::borrow::Cow;

use serde_json::value::RawValue;

use super::client::OutboundError;
use super::lines::FrameError;

mod anthropic;
mod bedrock;
mod gemini;
mod ollama;
mod openai_chat;
mod responses;
mod stream;

pub use stream::{Batch, ProviderStreamHandle, ProviderStreamOptions};

/// Wire dialect of a provider stream.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Dialect {
    OpenAiChat,
    Responses,
    Anthropic,
    OllamaNdjson,
    BedrockEventStream,
    GeminiGenerateContent,
    GeminiInteractions,
}

/// Body framing used by a dialect.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Framing {
    Sse,
    Ndjson,
    EventStream,
}

impl Dialect {
    /// Parse a dialect name.
    pub fn parse(name: &str) -> Option<Self> {
        Some(match name {
            "openai_chat" => Self::OpenAiChat,
            "responses" => Self::Responses,
            "anthropic" => Self::Anthropic,
            "ollama_ndjson" => Self::OllamaNdjson,
            "bedrock_eventstream" => Self::BedrockEventStream,
            "gemini_generate_content" => Self::GeminiGenerateContent,
            "gemini_interactions" => Self::GeminiInteractions,
            _ => return None,
        })
    }

    /// The framing this dialect's body uses.
    pub fn framing(self) -> Framing {
        match self {
            Self::OllamaNdjson => Framing::Ndjson,
            Self::BedrockEventStream => Framing::EventStream,
            _ => Framing::Sse,
        }
    }

    /// A fresh per-request state machine. `variant` selects a profile where the dialect has one.
    pub fn state(self, variant: Option<&str>) -> Result<Box<dyn DialectState>, ProviderError> {
        Ok(match self {
            Self::OllamaNdjson => Box::new(ollama::OllamaState::default()),
            Self::OpenAiChat => Box::new(openai_chat::OpenAiChatState::new(variant)),
            Self::Responses => Box::new(responses::ResponsesState::default()),
            Self::Anthropic => Box::new(anthropic::AnthropicState::default()),
            Self::BedrockEventStream => Box::new(bedrock::BedrockState::default()),
            Self::GeminiGenerateContent => Box::new(gemini::GeminiGenerateContentState::default()),
            Self::GeminiInteractions => Box::new(gemini::GeminiInteractionsState::default()),
        })
    }
}

/// Kind of visible text delta.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum DeltaKind {
    Text,
    Thought,
}

/// One upstream text fragment.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Delta {
    pub kind: DeltaKind,
    pub text: String,
}

impl Delta {
    pub(crate) fn text(text: impl Into<String>) -> Self {
        Self {
            kind: DeltaKind::Text,
            text: text.into(),
        }
    }

    pub(crate) fn thought(text: impl Into<String>) -> Self {
        Self {
            kind: DeltaKind::Thought,
            text: text.into(),
        }
    }
}

/// A completed tool call; `arguments` holds JSON object bytes.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ToolCall {
    pub call_id: String,
    pub name: String,
    pub arguments: Vec<u8>,
}

/// Token accounting normalized the way each adapter reports it.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Usage {
    pub input_tokens: u64,
    pub output_tokens: u64,
    pub thought_tokens: u64,
    pub cached_input_tokens: u64,
    pub cache_write_input_tokens: Option<u64>,
}

/// Terminal result of one provider stream.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct Summary {
    pub finish_reason: Option<String>,
    pub response_model: Option<String>,
    pub usage: Option<Usage>,
    pub cost_usd: Option<f64>,
    pub complete: bool,
    pub tool_calls: Vec<ToolCall>,
    pub replay: Option<Vec<u8>>,
    /// Token that resumes generation in a follow-up request, when the dialect supports it.
    pub continuation_token: Option<String>,
}

/// Whether the stream continues after an event.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Flow {
    Continue,
    Terminal,
}

/// Provider stream failure.
#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
pub enum ProviderError {
    #[error("Model provider returned HTTP {0}")]
    Status(u16),
    #[error("{0}")]
    Stream(&'static str),
    #[error(transparent)]
    Frame(#[from] FrameError),
    #[error(transparent)]
    Transport(#[from] OutboundError),
}

/// Per-request dialect state machine.
pub trait DialectState: Send {
    /// Handle one framed event and push visible deltas into `out`.
    fn on_event(
        &mut self,
        event: Option<&str>,
        data: &[u8],
        out: &mut Vec<Delta>,
    ) -> Result<Flow, ProviderError>;

    /// Build the summary once the body ends or a terminal event arrives.
    fn finish(self: Box<Self>) -> Result<Summary, ProviderError>;

    /// HTTP status that replaces a non-2xx status after reading the error body.
    fn error_status(
        &self,
        _status: u16,
        _headers: &[(String, String)],
        _body: &[u8],
    ) -> Option<u16> {
        None
    }

    /// Whether the driver reads a non-2xx body for [`error_status`](Self::error_status).
    fn reads_error_body(&self) -> bool {
        false
    }
}

/// JSON object that keeps member order and stores member values as raw JSON.
#[derive(Clone, Debug, Default)]
pub(crate) struct OrderedObject(pub(crate) Vec<(String, Box<RawValue>)>);

impl OrderedObject {
    pub(crate) fn get(&self, key: &str) -> Option<&RawValue> {
        self.0
            .iter()
            .find(|(name, _)| name == key)
            .map(|(_, value)| value.as_ref())
    }

    pub(crate) fn str(&self, key: &str) -> Option<Cow<'_, str>> {
        raw_str(self.get(key))
    }

    /// Replace `key` in place, or append it when absent.
    pub(crate) fn insert(&mut self, key: &str, value: Box<RawValue>) {
        match self.0.iter_mut().find(|(name, _)| name == key) {
            Some((_, slot)) => *slot = value,
            None => self.0.push((key.to_owned(), value)),
        }
    }

    pub(crate) fn insert_str(&mut self, key: &str, value: &str) {
        if let Ok(raw) = RawValue::from_string(serde_json::to_string(value).unwrap_or_default()) {
            self.insert(key, raw);
        }
    }
}

impl<'de> serde::Deserialize<'de> for OrderedObject {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        struct Visitor;
        impl<'de> serde::de::Visitor<'de> for Visitor {
            type Value = OrderedObject;

            fn expecting(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                f.write_str("a JSON object")
            }

            fn visit_map<A: serde::de::MapAccess<'de>>(
                self,
                mut map: A,
            ) -> Result<OrderedObject, A::Error> {
                let mut members = Vec::with_capacity(map.size_hint().unwrap_or(4));
                while let Some((key, value)) = map.next_entry::<String, Box<RawValue>>()? {
                    members.push((key, value));
                }
                Ok(OrderedObject(members))
            }
        }
        deserializer.deserialize_map(Visitor)
    }
}

impl serde::Serialize for OrderedObject {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        use serde::ser::SerializeMap;
        let mut map = serializer.serialize_map(Some(self.0.len()))?;
        for (key, value) in &self.0 {
            map.serialize_entry(key, value)?;
        }
        map.end()
    }
}

/// A non-negative exact integer; booleans, floats, and negatives give `None`.
pub(crate) fn token_count(raw: Option<&RawValue>) -> Option<u64> {
    parse_raw(raw)
}

/// Deserialize an optional raw JSON slice, returning `None` when absent or malformed.
pub(crate) fn parse_raw<'a, T: serde::Deserialize<'a>>(raw: Option<&'a RawValue>) -> Option<T> {
    serde_json::from_str(raw?.get()).ok()
}

/// Deserialize an optional raw JSON object into a `serde_json::Map`, defaulting to empty.
pub(crate) fn json_obj(raw: Option<&RawValue>) -> serde_json::Map<String, serde_json::Value> {
    parse_raw(raw).unwrap_or_default()
}

/// A JSON string value, borrowed when it has no escapes.
pub(crate) fn raw_str(raw: Option<&RawValue>) -> Option<Cow<'_, str>> {
    let text = raw?.get();
    if !text.starts_with('"') {
        return None;
    }
    if let Ok(borrowed) = serde_json::from_str::<&str>(text) {
        return Some(Cow::Borrowed(borrowed));
    }
    serde_json::from_str::<String>(text).ok().map(Cow::Owned)
}

/// A non-empty JSON string value.
pub(crate) fn non_empty_str(raw: Option<&RawValue>) -> Option<Cow<'_, str>> {
    raw_str(raw).filter(|s| !s.is_empty())
}

/// Look up a string field on a JSON object.
pub(crate) fn map_str<'a>(
    map: &'a serde_json::Map<String, serde_json::Value>,
    key: &str,
) -> Option<&'a str> {
    map.get(key).and_then(serde_json::Value::as_str)
}

/// Look up an exact unsigned integer field on a JSON object.
pub(crate) fn map_u64(map: &serde_json::Map<String, serde_json::Value>, key: &str) -> Option<u64> {
    map.get(key).and_then(serde_json::Value::as_u64)
}

/// Reject duplicate tool call IDs in a completed call list.
pub(crate) fn ensure_unique_call_ids(
    calls: &[ToolCall],
    err: &'static str,
) -> Result<(), ProviderError> {
    let mut seen = std::collections::HashSet::with_capacity(calls.len());
    if calls.iter().all(|c| seen.insert(c.call_id.as_str())) {
        Ok(())
    } else {
        Err(ProviderError::Stream(err))
    }
}

/// Validate that `text` is a JSON object and return its raw bytes.
pub(crate) fn parse_object_args(text: &str, err: &'static str) -> Result<Vec<u8>, ProviderError> {
    let parsed: &RawValue = serde_json::from_str(text).map_err(|_| ProviderError::Stream(err))?;
    if !is_object(parsed.get().as_bytes()) {
        return Err(ProviderError::Stream(err));
    }
    Ok(parsed.get().as_bytes().to_vec())
}

/// Whether a raw value is present and not JSON `null`.
pub(crate) fn is_set(raw: Option<&RawValue>) -> bool {
    raw.is_some_and(|r| r.get() != "null")
}

/// Whether the value is JSON `true`.
pub(crate) fn is_true(raw: Option<&RawValue>) -> bool {
    raw.is_some_and(|r| r.get() == "true")
}

/// Python truthiness of a JSON value: `null`, `false`, zero, `""`, `[]`, and `{}` are false.
///
/// The provider adapters this module replaces branched on Python truthiness, so the dialects
/// keep those semantics for every field they test.
pub(crate) fn truthy(value: &serde_json::Value) -> bool {
    use serde_json::Value;
    match value {
        Value::Null => false,
        Value::Bool(b) => *b,
        Value::Number(n) => n.as_f64().is_some_and(|f| f != 0.0),
        Value::String(s) => !s.is_empty(),
        Value::Array(a) => !a.is_empty(),
        Value::Object(o) => !o.is_empty(),
    }
}

/// [`truthy`] for a raw value without parsing it into a [`serde_json::Value`]; absent is false.
pub(crate) fn truthy_raw(raw: Option<&RawValue>) -> bool {
    let Some(text) = raw.map(RawValue::get) else {
        return false;
    };
    match text.as_bytes().first() {
        Some(b'-' | b'0'..=b'9') => text.parse::<f64>().is_ok_and(|f| f != 0.0),
        Some(b'[' | b'{') => !text[1..text.len() - 1].trim().is_empty(),
        _ => !matches!(text, "null" | "false" | "\"\""),
    }
}

/// Whether `data` holds a JSON object.
pub(crate) fn is_object(data: &[u8]) -> bool {
    data.iter()
        .find(|b| !b.is_ascii_whitespace())
        .is_some_and(|b| *b == b'{')
}

/// Append `value` to `out` as a JSON string.
pub(crate) fn push_json_str(out: &mut String, value: &str) {
    out.push_str(&serde_json::to_string(value).unwrap_or_else(|_| "\"\"".into()));
}

/// Join raw JSON values into a JSON array.
pub(crate) fn push_json_array<'a>(out: &mut String, items: impl IntoIterator<Item = &'a str>) {
    out.push('[');
    for (index, item) in items.into_iter().enumerate() {
        if index > 0 {
            out.push(',');
        }
        out.push_str(item);
    }
    out.push(']');
}

/// Sixteen random hex characters for generated call IDs.
pub(crate) fn random_hex16() -> String {
    let mut bytes = [0_u8; 8];
    crate::id::fill_random(&mut bytes);
    hex::encode(bytes)
}

#[cfg(test)]
pub(crate) mod test_support {
    use super::*;

    /// Run SSE events through a dialect and return deltas and the summary.
    pub(crate) fn run_events(
        dialect: Dialect,
        variant: Option<&str>,
        events: &[(Option<&str>, &str)],
    ) -> (Vec<Delta>, Result<Summary, ProviderError>) {
        let mut state = dialect.state(variant).expect("state");
        let mut out = Vec::new();
        for (event, data) in events {
            match state.on_event(*event, data.as_bytes(), &mut out) {
                Ok(Flow::Continue) => {}
                Ok(Flow::Terminal) => return (out, state.finish()),
                Err(err) => return (out, Err(err)),
            }
        }
        (out, state.finish())
    }

    /// Run `data:` payloads with no event names.
    pub(crate) fn run_data(
        dialect: Dialect,
        variant: Option<&str>,
        frames: &[&str],
    ) -> (Vec<Delta>, Result<Summary, ProviderError>) {
        let events: Vec<(Option<&str>, &str)> = frames.iter().map(|f| (None, *f)).collect();
        run_events(dialect, variant, &events)
    }

    pub(crate) fn texts(deltas: &[Delta]) -> Vec<&str> {
        deltas.iter().map(|d| d.text.as_str()).collect()
    }

    pub(crate) fn replay_json(summary: &Summary) -> serde_json::Value {
        serde_json::from_slice(summary.replay.as_deref().expect("replay")).expect("replay json")
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn truthy_raw_matches_python_truthiness() {
        let cases = [
            ("null", false),
            ("false", false),
            ("true", true),
            ("0", false),
            ("-0", false),
            ("0.0", false),
            ("0e5", false),
            ("1", true),
            ("-0.5", true),
            ("\"\"", false),
            ("\"0\"", true),
            ("[]", false),
            ("[ ]", false),
            ("[0]", true),
            ("{}", false),
            ("{ }", false),
            ("{\"a\":null}", true),
        ];
        for (text, expected) in cases {
            let raw = RawValue::from_string(text.to_owned()).expect("raw json");
            let value: serde_json::Value = serde_json::from_str(text).expect("json");
            assert_eq!(truthy_raw(Some(&raw)), expected, "{text}");
            assert_eq!(truthy(&value), expected, "{text}");
        }
        assert!(!truthy_raw(None));
    }
}
