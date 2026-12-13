//! `anthropic`: Anthropic Messages streams with signed content replay.

use std::borrow::Cow;
use std::collections::{BTreeMap, BTreeSet};

use serde::Deserialize;
use serde_json::value::RawValue;
use serde_json::{Map, Value};

use super::{
    Delta, DialectState, Flow, OrderedObject, ProviderError, Summary, ToolCall, Usage, is_object,
    raw_str,
};

const STREAM_ERROR: &str = "Anthropic returned a stream error";

#[derive(Deserialize)]
struct Event<'a> {
    #[serde(borrow, rename = "type")]
    kind: Option<&'a RawValue>,
    #[serde(borrow)]
    index: Option<&'a RawValue>,
    #[serde(borrow)]
    delta: Option<&'a RawValue>,
    #[serde(borrow)]
    message: Option<&'a RawValue>,
    #[serde(borrow)]
    content_block: Option<&'a RawValue>,
    #[serde(borrow)]
    usage: Option<&'a RawValue>,
    #[serde(borrow)]
    error: Option<&'a RawValue>,
}

#[derive(Deserialize)]
struct MessageStart {
    model: Option<Box<RawValue>>,
    usage: Option<Box<RawValue>>,
    content: Option<Vec<OrderedObject>>,
}

#[derive(Deserialize)]
struct BlockDelta<'a> {
    #[serde(borrow, rename = "type")]
    kind: Option<&'a RawValue>,
    #[serde(borrow)]
    text: Option<&'a RawValue>,
    #[serde(borrow)]
    thinking: Option<&'a RawValue>,
    #[serde(borrow)]
    signature: Option<&'a RawValue>,
    #[serde(borrow)]
    partial_json: Option<&'a RawValue>,
}

#[derive(Default)]
struct Block {
    fields: OrderedObject,
    text: Option<String>,
    thinking: Option<String>,
    signature: Option<String>,
    arguments: String,
}

impl Block {
    fn kind(&self) -> Option<Cow<'_, str>> {
        self.fields.str("type")
    }

    fn buffer(&mut self, field: &str) -> &mut String {
        let Self {
            fields,
            text,
            thinking,
            signature,
            ..
        } = self;
        let slot = match field {
            "text" => text,
            "thinking" => thinking,
            _ => signature,
        };
        slot.get_or_insert_with(|| fields.str(field).unwrap_or_default().into_owned())
    }

    fn close(&mut self) -> Result<(), ProviderError> {
        for (field, value) in [
            ("text", self.text.take()),
            ("thinking", self.thinking.take()),
            ("signature", self.signature.take()),
        ] {
            if let Some(value) = value {
                self.fields.insert_str(field, &value);
            }
        }
        if !self.arguments.is_empty() {
            let input =
                RawValue::from_string(std::mem::take(&mut self.arguments)).map_err(|_| {
                    ProviderError::Stream("Anthropic returned an invalid or incomplete tool call")
                })?;
            self.fields.insert("input", input);
        }
        Ok(())
    }
}

#[derive(Default)]
pub(super) struct AnthropicState {
    blocks: BTreeMap<i64, Block>,
    open: BTreeSet<i64>,
    usage: Map<String, Value>,
    model: Option<String>,
    stop_reason: Option<String>,
    stopped: bool,
}

fn index_of(raw: Option<&RawValue>) -> Result<i64, ProviderError> {
    raw.and_then(|r| serde_json::from_str::<i64>(r.get()).ok())
        .ok_or(ProviderError::Stream(STREAM_ERROR))
}

fn object(raw: Option<&RawValue>) -> Map<String, Value> {
    raw.and_then(|r| serde_json::from_str(r.get()).ok())
        .unwrap_or_default()
}

fn merge_usage(target: &mut Map<String, Value>, raw: Option<&RawValue>) {
    target.extend(object(raw));
}

fn usage(data: &Map<String, Value>) -> Option<Usage> {
    let input = data.get("input_tokens")?.as_u64()?;
    let output = data.get("output_tokens")?.as_u64()?;
    let cached = data
        .get("cache_read_input_tokens")
        .and_then(Value::as_u64)
        .unwrap_or(0);
    let created = data
        .get("cache_creation_input_tokens")
        .and_then(Value::as_u64);
    Some(Usage {
        input_tokens: input + cached + created.unwrap_or(0),
        output_tokens: output,
        thought_tokens: 0,
        cached_input_tokens: cached,
        cache_write_input_tokens: created,
    })
}

impl DialectState for AnthropicState {
    fn on_event(
        &mut self,
        event: Option<&str>,
        data: &[u8],
        out: &mut Vec<Delta>,
    ) -> Result<Flow, ProviderError> {
        let parsed: Event<'_> =
            serde_json::from_slice(data).map_err(|_| ProviderError::Stream(STREAM_ERROR))?;
        let kind_owned = raw_str(parsed.kind);
        match kind_owned.as_deref().or(event).unwrap_or("") {
            "content_block_delta" => {
                let index = index_of(parsed.index)?;
                if !self.open.contains(&index) {
                    return Err(ProviderError::Stream(
                        "Anthropic returned a delta for a closed or unknown block",
                    ));
                }
                let delta: BlockDelta<'_> = parsed
                    .delta
                    .and_then(|d| serde_json::from_str(d.get()).ok())
                    .ok_or(ProviderError::Stream(STREAM_ERROR))?;
                let block = self
                    .blocks
                    .get_mut(&index)
                    .ok_or(ProviderError::Stream(STREAM_ERROR))?;
                match raw_str(delta.kind).as_deref() {
                    Some("input_json_delta") => {
                        if block.kind().as_deref() != Some("tool_use") {
                            return Err(ProviderError::Stream(
                                "Anthropic returned arguments for a non-tool block",
                            ));
                        }
                        if let Some(partial) = raw_str(delta.partial_json) {
                            block.arguments.push_str(&partial);
                        }
                    }
                    Some("text_delta") => {
                        let value =
                            raw_str(delta.text).ok_or(ProviderError::Stream(STREAM_ERROR))?;
                        block.buffer("text").push_str(&value);
                        if !value.is_empty() {
                            out.push(Delta::text(value));
                        }
                    }
                    Some("thinking_delta") => {
                        let value =
                            raw_str(delta.thinking).ok_or(ProviderError::Stream(STREAM_ERROR))?;
                        block.buffer("thinking").push_str(&value);
                        if !value.is_empty() {
                            out.push(Delta::thought(value));
                        }
                    }
                    Some("signature_delta") => {
                        let value =
                            raw_str(delta.signature).ok_or(ProviderError::Stream(STREAM_ERROR))?;
                        block.buffer("signature").push_str(&value);
                    }
                    _ => {}
                }
            }
            "message_start" => {
                let message: MessageStart = parsed
                    .message
                    .and_then(|m| serde_json::from_str(m.get()).ok())
                    .ok_or(ProviderError::Stream(STREAM_ERROR))?;
                self.model = raw_str(message.model.as_deref()).map(Cow::into_owned);
                merge_usage(&mut self.usage, message.usage.as_deref());
                for (index, fields) in message.content.unwrap_or_default().into_iter().enumerate() {
                    if fields.str("type").as_deref() == Some("text")
                        && let Some(text) = fields.str("text").filter(|t| !t.is_empty())
                    {
                        out.push(Delta::text(text));
                    }
                    self.blocks.insert(
                        index as i64,
                        Block {
                            fields,
                            ..Block::default()
                        },
                    );
                }
            }
            "content_block_start" => {
                let index = index_of(parsed.index)?;
                let fields: OrderedObject = parsed
                    .content_block
                    .and_then(|b| serde_json::from_str(b.get()).ok())
                    .unwrap_or_default();
                let kind = fields.str("type");
                if self.blocks.contains_key(&index)
                    || !matches!(
                        kind.as_deref(),
                        Some("text" | "thinking" | "redacted_thinking" | "tool_use")
                    )
                {
                    return Err(ProviderError::Stream(
                        "Anthropic returned an invalid or unsupported content block",
                    ));
                }
                if kind.as_deref() == Some("text")
                    && let Some(text) = fields.str("text").filter(|t| !t.is_empty())
                {
                    out.push(Delta::text(text));
                }
                drop(kind);
                self.blocks.insert(
                    index,
                    Block {
                        fields,
                        ..Block::default()
                    },
                );
                self.open.insert(index);
            }
            "content_block_stop" => {
                let index = index_of(parsed.index)?;
                if !self.open.remove(&index) {
                    return Err(ProviderError::Stream(
                        "Anthropic returned a stop for a closed or unknown block",
                    ));
                }
                if let Some(block) = self.blocks.get_mut(&index) {
                    block.close()?;
                }
            }
            "message_delta" => {
                let delta = object(parsed.delta);
                if let Some(reason) = delta
                    .get("stop_reason")
                    .and_then(Value::as_str)
                    .filter(|r| !r.is_empty())
                {
                    self.stop_reason = Some(reason.to_owned());
                }
                merge_usage(&mut self.usage, parsed.usage);
            }
            "message_stop" => {
                self.stopped = true;
                return Ok(Flow::Terminal);
            }
            "error" => {
                let error = object(parsed.error);
                let status = match error.get("type").and_then(Value::as_str) {
                    Some("rate_limit_error") => 429,
                    Some("api_error") => 500,
                    Some("timeout_error") => 504,
                    Some("overloaded_error") => 529,
                    _ => return Err(ProviderError::Stream(STREAM_ERROR)),
                };
                return Err(ProviderError::Status(status));
            }
            _ => {}
        }
        Ok(Flow::Continue)
    }

    fn finish(self: Box<Self>) -> Result<Summary, ProviderError> {
        if !self.stopped {
            return Err(ProviderError::Stream(
                "Anthropic stream ended without message_stop",
            ));
        }
        let mut tool_calls = Vec::new();
        for block in self.blocks.values() {
            if block.kind().as_deref() != Some("tool_use") {
                continue;
            }
            let fields = &block.fields;
            let call_id = fields.str("id").filter(|v| !v.is_empty());
            let name = fields.str("name").filter(|v| !v.is_empty());
            match (call_id, name, fields.get("input")) {
                (Some(call_id), Some(name), Some(input)) if is_object(input.get().as_bytes()) => {
                    tool_calls.push(ToolCall {
                        call_id: call_id.into_owned(),
                        name: name.into_owned(),
                        arguments: input.get().as_bytes().to_vec(),
                    });
                }
                _ => {
                    return Err(ProviderError::Stream(
                        "Anthropic returned an invalid or incomplete tool call",
                    ));
                }
            }
        }
        let reason = self.stop_reason.as_deref();
        let complete = self.open.is_empty()
            && matches!(reason, Some("end_turn" | "stop_sequence" | "tool_use"))
            && tool_calls.is_empty() == (reason != Some("tool_use"));
        let replay = (complete && !self.blocks.is_empty()).then(|| {
            let content: Vec<&OrderedObject> = self.blocks.values().map(|b| &b.fields).collect();
            let mut json = b"{\"content\":".to_vec();
            json.extend(serde_json::to_vec(&content).unwrap_or_default());
            json.push(b'}');
            json
        });
        Ok(Summary {
            finish_reason: self.stop_reason,
            response_model: self.model,
            usage: usage(&self.usage),
            cost_usd: None,
            complete,
            tool_calls: if complete { tool_calls } else { Vec::new() },
            replay,
            continuation_token: None,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::super::Dialect;
    use super::super::test_support::{replay_json, run_data};
    use super::*;

    fn run(frames: &[&str]) -> (Vec<Delta>, Result<Summary, ProviderError>) {
        run_data(Dialect::Anthropic, None, frames)
    }

    const START: &str = r#"{"type":"message_start","message":{"model":"claude-x","usage":{"input_tokens":10,"output_tokens":1,"cache_read_input_tokens":2,"cache_creation_input_tokens":3}}}"#;

    #[test]
    fn signed_thinking_text_and_tool_use_round_trip() {
        let (deltas, summary) = run(&[
            START,
            r#"{"type":"content_block_start","index":0,"content_block":{"type":"thinking","thinking":""}}"#,
            r#"{"type":"content_block_delta","index":0,"delta":{"type":"thinking_delta","thinking":"hmm"}}"#,
            r#"{"type":"content_block_delta","index":0,"delta":{"type":"signature_delta","signature":"sig"}}"#,
            r#"{"type":"content_block_stop","index":0}"#,
            r#"{"type":"content_block_start","index":1,"content_block":{"type":"text","text":""}}"#,
            r#"{"type":"content_block_delta","index":1,"delta":{"type":"text_delta","text":"Hi"}}"#,
            r#"{"type":"content_block_stop","index":1}"#,
            r#"{"type":"content_block_start","index":2,"content_block":{"type":"tool_use","id":"t1","name":"f","input":{}}}"#,
            r#"{"type":"content_block_delta","index":2,"delta":{"type":"input_json_delta","partial_json":"{\"a\":"}}"#,
            r#"{"type":"content_block_delta","index":2,"delta":{"type":"input_json_delta","partial_json":"1}"}}"#,
            r#"{"type":"content_block_stop","index":2}"#,
            r#"{"type":"message_delta","delta":{"stop_reason":"tool_use"},"usage":{"output_tokens":9}}"#,
            r#"{"type":"message_stop"}"#,
        ]);
        assert_eq!(deltas, vec![Delta::thought("hmm"), Delta::text("Hi")]);
        let summary = summary.unwrap();
        assert!(summary.complete);
        assert_eq!(summary.tool_calls[0].arguments, br#"{"a":1}"#);
        assert_eq!(
            summary.usage,
            Some(Usage {
                input_tokens: 15,
                output_tokens: 9,
                thought_tokens: 0,
                cached_input_tokens: 2,
                cache_write_input_tokens: Some(3),
            })
        );
        let replay = replay_json(&summary);
        assert_eq!(replay["content"][0]["signature"], "sig");
        assert_eq!(replay["content"][0]["thinking"], "hmm");
        assert_eq!(replay["content"][2]["input"]["a"], 1);
    }

    #[test]
    fn redacted_thinking_block_is_preserved() {
        let (_, summary) = run(&[
            START,
            r#"{"type":"content_block_start","index":0,"content_block":{"type":"redacted_thinking","data":"opaque"}}"#,
            r#"{"type":"content_block_stop","index":0}"#,
            r#"{"type":"message_delta","delta":{"stop_reason":"end_turn"}}"#,
            r#"{"type":"message_stop"}"#,
        ]);
        let replay = replay_json(&summary.unwrap());
        assert_eq!(
            replay["content"][0],
            serde_json::json!({"type":"redacted_thinking","data":"opaque"})
        );
    }

    #[test]
    fn errors_and_incomplete_streams() {
        let (_, s) = run(&[r#"{"type":"error","error":{"type":"overloaded_error"}}"#]);
        assert_eq!(s.unwrap_err(), ProviderError::Status(529));
        let (_, s) = run(&[r#"{"type":"error","error":{"type":"invalid_request_error"}}"#]);
        assert_eq!(s.unwrap_err(), ProviderError::Stream(STREAM_ERROR));
        let (_, s) = run(&[
            START,
            r#"{"type":"content_block_delta","index":0,"delta":{"type":"text_delta","text":"x"}}"#,
        ]);
        assert_eq!(
            s.unwrap_err(),
            ProviderError::Stream("Anthropic returned a delta for a closed or unknown block")
        );
        let (_, s) = run(&[
            START,
            r#"{"type":"content_block_start","index":0,"content_block":{"type":"text","text":""}}"#,
            r#"{"type":"content_block_delta","index":0,"delta":{"type":"input_json_delta","partial_json":"{}"}}"#,
        ]);
        assert_eq!(
            s.unwrap_err(),
            ProviderError::Stream("Anthropic returned arguments for a non-tool block")
        );
        let (_, s) = run(&[
            START,
            r#"{"type":"message_delta","delta":{"stop_reason":"tool_use"}}"#,
            r#"{"type":"message_stop"}"#,
        ]);
        let summary = s.unwrap();
        assert!(!summary.complete);
        assert!(summary.replay.is_none());
        let (_, s) = run(&[START]);
        assert_eq!(
            s.unwrap_err(),
            ProviderError::Stream("Anthropic stream ended without message_stop")
        );
    }

    #[test]
    fn long_stream_appends_text_without_rebuilding_each_prefix() {
        const COUNT: usize = 64_000;
        let mut state = Box::<AnthropicState>::default();
        let mut out = Vec::new();
        let start = br#"{"type":"content_block_start","index":0,"content_block":{"type":"text","text":""}}"#;
        state.on_event(None, START.as_bytes(), &mut out).unwrap();
        state.on_event(None, start, &mut out).unwrap();

        let delta = br#"{"type":"content_block_delta","index":0,"delta":{"type":"text_delta","text":"token "}}"#;
        let mut previous = std::ptr::null();
        let mut moved_bytes = 0;
        for i in 0..COUNT {
            state.on_event(None, delta, &mut out).unwrap();
            let text = state.blocks[&0].text.as_ref().unwrap();
            if text.as_ptr() != previous {
                moved_bytes += i * "token ".len();
                previous = text.as_ptr();
            }
        }
        // Even if every growth moves the allocation, geometric growth copies a linear amount.
        assert!(moved_bytes <= 2 * COUNT * "token ".len());
        for frame in [
            r#"{"type":"content_block_stop","index":0}"#,
            r#"{"type":"message_delta","delta":{"stop_reason":"end_turn"}}"#,
            r#"{"type":"message_stop"}"#,
        ] {
            state.on_event(None, frame.as_bytes(), &mut out).unwrap();
        }
        let expected = Delta::text("token ");
        assert_eq!(out.len(), COUNT);
        assert!(out.iter().all(|fragment| fragment == &expected));
        let summary = state.finish().unwrap();
        assert!(summary.complete);
        assert_eq!(
            replay_json(&summary)["content"][0]["text"],
            "token ".repeat(COUNT)
        );
    }
}
