//! `openai_chat`: Chat Completions streams for OpenAI-compatible endpoints.

use std::collections::{BTreeMap, HashSet};

use serde::Deserialize;
use serde_json::value::RawValue;
use serde_json::{Map, Value};

use super::{
    Delta, DialectState, Flow, ProviderError, Summary, ToolCall, Usage, is_object, is_set,
    push_json_array, push_json_str, raw_str, token_count,
};

const STREAM_ERROR: &str = "Chat Completions returned a stream error";

#[derive(Deserialize)]
struct Frame<'a> {
    #[serde(borrow)]
    error: Option<&'a RawValue>,
    #[serde(borrow)]
    model: Option<&'a RawValue>,
    #[serde(borrow)]
    provider: Option<&'a RawValue>,
    #[serde(borrow)]
    usage: Option<&'a RawValue>,
    #[serde(borrow)]
    x_groq: Option<&'a RawValue>,
    #[serde(borrow)]
    choices: Option<&'a RawValue>,
}

#[derive(Deserialize)]
struct Choice<'a> {
    #[serde(borrow)]
    index: Option<&'a RawValue>,
    #[serde(borrow)]
    delta: Option<&'a RawValue>,
    #[serde(borrow)]
    finish_reason: Option<&'a RawValue>,
}

#[derive(Deserialize, Default)]
struct ChoiceDelta<'a> {
    #[serde(borrow)]
    content: Option<&'a RawValue>,
    #[serde(borrow)]
    refusal: Option<&'a RawValue>,
    #[serde(borrow)]
    tool_calls: Option<&'a RawValue>,
    #[serde(borrow)]
    reasoning: Option<&'a RawValue>,
    #[serde(borrow)]
    reasoning_content: Option<&'a RawValue>,
    #[serde(borrow)]
    reasoning_details: Option<&'a RawValue>,
}

#[derive(Deserialize)]
struct CallFragment<'a> {
    #[serde(borrow, rename = "type")]
    kind: Option<&'a RawValue>,
    #[serde(borrow)]
    index: Option<&'a RawValue>,
    #[serde(borrow)]
    id: Option<&'a RawValue>,
    #[serde(borrow)]
    function: Option<&'a RawValue>,
}

#[derive(Deserialize, Default)]
struct FunctionFragment<'a> {
    #[serde(borrow)]
    name: Option<&'a RawValue>,
    #[serde(borrow)]
    arguments: Option<&'a RawValue>,
}

#[derive(Default)]
struct Call {
    id: String,
    name: String,
    fragments: String,
    has_fragments: bool,
    native_arguments: Option<Box<RawValue>>,
}

fn truthy_raw(raw: Option<&RawValue>) -> bool {
    raw.is_some_and(|r| {
        !matches!(
            r.get(),
            "null" | "false" | "0" | "\"\"" | "[]" | "{}" | "0.0"
        )
    })
}

fn truthy(value: &Value) -> bool {
    match value {
        Value::Null => false,
        Value::Bool(b) => *b,
        Value::Number(n) => n.as_f64().is_some_and(|f| f != 0.0),
        Value::String(s) => !s.is_empty(),
        Value::Array(a) => !a.is_empty(),
        Value::Object(o) => !o.is_empty(),
    }
}

fn exact_count(value: Option<&Value>) -> Option<u64> {
    value.and_then(Value::as_u64)
}

impl Call {
    fn append(&mut self, item: &CallFragment<'_>, native: bool) -> Result<(), ProviderError> {
        if let Some(kind) = item.kind.filter(|k| k.get() != "null")
            && raw_str(Some(kind)).as_deref() != Some("function")
        {
            return Err(ProviderError::Stream(
                "Chat Completions returned an unsupported tool call",
            ));
        }
        if truthy_raw(item.id) {
            match raw_str(item.id) {
                Some(id) if self.id.is_empty() || self.id == id => self.id = id.into_owned(),
                _ => {
                    return Err(ProviderError::Stream(
                        "Chat Completions returned an invalid tool call ID",
                    ));
                }
            }
        }
        let function: FunctionFragment<'_> = match item.function.filter(|f| truthy_raw(Some(f))) {
            Some(f) => serde_json::from_str(f.get()).map_err(|_| {
                ProviderError::Stream("Chat Completions returned invalid tool arguments")
            })?,
            None => FunctionFragment::default(),
        };
        if truthy_raw(function.name) {
            match raw_str(function.name) {
                Some(name) if self.name.is_empty() || self.name == name => {
                    self.name = name.into_owned();
                }
                _ => {
                    return Err(ProviderError::Stream(
                        "Chat Completions returned an invalid tool name",
                    ));
                }
            }
        }
        if let Some(arguments) = function.arguments.filter(|a| a.get() != "null") {
            if native
                && is_object(arguments.get().as_bytes())
                && !self.has_fragments
                && self.native_arguments.is_none()
            {
                self.native_arguments = Some(arguments.to_owned());
            } else if let (Some(text), None) = (raw_str(Some(arguments)), &self.native_arguments) {
                self.fragments.push_str(&text);
                self.has_fragments = true;
            } else {
                return Err(ProviderError::Stream(
                    "Chat Completions returned invalid tool arguments",
                ));
            }
        }
        Ok(())
    }

    fn complete(self) -> Result<(ToolCall, String), ProviderError> {
        if self.id.is_empty()
            || self.name.is_empty()
            || (!self.has_fragments && self.native_arguments.is_none())
        {
            return Err(ProviderError::Stream(
                "Chat Completions returned an incomplete tool call",
            ));
        }
        let not_object =
            || ProviderError::Stream("Chat Completions tool arguments must be a JSON object");
        let (arguments, wire_arguments) = match self.native_arguments {
            Some(native) => (native.get().as_bytes().to_vec(), native.get().to_owned()),
            None => {
                let parsed: &RawValue =
                    serde_json::from_str(&self.fragments).map_err(|_| not_object())?;
                if !is_object(parsed.get().as_bytes()) {
                    return Err(not_object());
                }
                let mut wire = String::new();
                push_json_str(&mut wire, &self.fragments);
                (parsed.get().as_bytes().to_vec(), wire)
            }
        };
        let mut json = String::from("{\"id\":");
        push_json_str(&mut json, &self.id);
        json.push_str(",\"type\":\"function\",\"function\":{\"name\":");
        push_json_str(&mut json, &self.name);
        json.push_str(",\"arguments\":");
        json.push_str(&wire_arguments);
        json.push_str("}}");
        Ok((
            ToolCall {
                call_id: self.id,
                name: self.name,
                arguments,
            },
            json,
        ))
    }
}

pub(super) struct OpenAiChatState {
    reasoning_field: Option<&'static str>,
    openrouter: bool,
    mistral: bool,
    calls: BTreeMap<u64, Call>,
    reasoning_details: Vec<Box<RawValue>>,
    reasoning: String,
    reasoning_seen: bool,
    content_parts: Vec<Value>,
    mistral_text: String,
    mistral_text_seen: bool,
    accounting: Map<String, Value>,
    finish_reason: Option<String>,
    response_model: Option<String>,
    routed_provider: Option<String>,
    done: bool,
}

impl OpenAiChatState {
    pub(super) fn new(variant: Option<&str>) -> Self {
        let reasoning_field = match variant {
            Some("deepseek") => Some("reasoning_content"),
            Some("openrouter") => Some("reasoning"),
            _ => None,
        };
        Self {
            reasoning_field,
            openrouter: variant == Some("openrouter"),
            mistral: variant == Some("mistral"),
            calls: BTreeMap::new(),
            reasoning_details: Vec::new(),
            reasoning: String::new(),
            reasoning_seen: false,
            content_parts: Vec::new(),
            mistral_text: String::new(),
            mistral_text_seen: false,
            accounting: Map::new(),
            finish_reason: None,
            response_model: None,
            routed_provider: None,
            done: false,
        }
    }

    fn flush_mistral_text(&mut self) {
        if self.mistral_text_seen {
            let text = std::mem::take(&mut self.mistral_text);
            self.content_parts
                .push(serde_json::json!({"type": "text", "text": text}));
            self.mistral_text_seen = false;
        }
    }

    fn append_mistral_part(&mut self, mut part: Map<String, Value>) {
        if let Some(Value::Object(previous)) = self.content_parts.last_mut()
            && part.get("type").and_then(Value::as_str) == Some("thinking")
            && previous.get("type").and_then(Value::as_str) == Some("thinking")
            && previous.get("closed") == Some(&Value::Bool(false))
        {
            let mut thinking = match previous.remove("thinking") {
                Some(Value::Array(items)) => items,
                _ => Vec::new(),
            };
            if let Some(Value::Array(more)) = part.get("thinking") {
                thinking.extend(more.iter().cloned());
            }
            let closed = part.remove("closed").unwrap_or(Value::Bool(true));
            for (key, value) in part {
                previous.insert(key, value);
            }
            previous.insert("thinking".into(), Value::Array(thinking));
            previous.insert("closed".into(), closed);
            return;
        }
        self.content_parts.push(Value::Object(part));
    }

    fn consume(&mut self, frame: Frame<'_>, out: &mut Vec<Delta>) -> Result<(), ProviderError> {
        if let Some(model) = raw_str(frame.model).filter(|m| !m.is_empty()) {
            self.response_model = Some(model.into_owned());
        }
        if self.reasoning_field == Some("reasoning")
            && let Some(provider) = raw_str(frame.provider)
        {
            self.routed_provider = Some(provider.into_owned());
        }
        let accounting: Option<Map<String, Value>> = if truthy_raw(frame.usage) {
            frame.usage.and_then(|u| serde_json::from_str(u.get()).ok())
        } else {
            frame
                .x_groq
                .and_then(|g| serde_json::from_str::<Map<String, Value>>(g.get()).ok())
                .and_then(|mut g| match g.remove("usage") {
                    Some(Value::Object(map)) => Some(map),
                    _ => None,
                })
        };
        if let Some(map) = accounting {
            self.accounting.extend(map);
        }
        if !truthy_raw(frame.choices) {
            return Ok(());
        }
        let choices: Vec<Choice<'_>> = frame
            .choices
            .and_then(|c| serde_json::from_str(c.get()).ok())
            .ok_or(ProviderError::Stream(STREAM_ERROR))?;
        let multiple =
            ProviderError::Stream("Chat Completions returned multiple choices for one agent step");
        if choices.len() != 1 {
            return Err(multiple);
        }
        let choice = &choices[0];
        if choice.index.is_some_and(|i| i.get() != "0") {
            return Err(multiple);
        }
        let delta_raw = choice.delta.filter(|d| truthy_raw(Some(d)));
        let delta: ChoiceDelta<'_> = match delta_raw {
            Some(raw) => {
                serde_json::from_str(raw.get()).map_err(|_| ProviderError::Stream(STREAM_ERROR))?
            }
            None => ChoiceDelta::default(),
        };
        let finish = choice.finish_reason.filter(|f| f.get() != "null");
        if let Some(previous) = &self.finish_reason {
            let changed = finish.is_some_and(|f| raw_str(Some(f)).as_deref() != Some(previous));
            let output = delta_raw
                .and_then(|d| serde_json::from_str::<Map<String, Value>>(d.get()).ok())
                .is_some_and(|map| map.iter().any(|(k, v)| k != "role" && truthy(v)));
            if changed || output {
                return Err(ProviderError::Stream(
                    "Chat Completions sent output after its finished choice",
                ));
            }
        }
        if let Some(finish) = finish {
            let reason = raw_str(Some(finish)).ok_or(ProviderError::Stream(
                "Chat Completions returned an invalid finish reason",
            ))?;
            self.finish_reason = Some(reason.into_owned());
        }
        if truthy_raw(delta.tool_calls) {
            let fragments: Vec<CallFragment<'_>> = delta
                .tool_calls
                .and_then(|c| serde_json::from_str(c.get()).ok())
                .ok_or(ProviderError::Stream(
                    "Chat Completions returned an unsupported tool call",
                ))?;
            for (position, fragment) in fragments.iter().enumerate() {
                let index = match fragment.index {
                    None if self.mistral => Some(position as u64),
                    None => None,
                    Some(raw) => token_count(Some(raw)),
                }
                .ok_or(ProviderError::Stream(
                    "Chat Completions returned a tool call without a valid index",
                ))?;
                self.calls
                    .entry(index)
                    .or_default()
                    .append(fragment, self.mistral)?;
            }
        }
        if let Some(field) = self.reasoning_field {
            let mut reasoning = if field == "reasoning" {
                delta.reasoning
            } else {
                delta.reasoning_content
            };
            if field == "reasoning" {
                if !truthy_raw(reasoning) {
                    reasoning = delta.reasoning_content;
                }
                if let Some(details) = delta.reasoning_details
                    && let Ok(items) = serde_json::from_str::<Vec<Box<RawValue>>>(details.get())
                {
                    self.reasoning_details.extend(items);
                }
            }
            if let Some(text) = raw_str(reasoning) {
                self.reasoning.push_str(&text);
                self.reasoning_seen = true;
            }
        }
        if let Some(content) = delta.content {
            let text = content.get();
            if text.starts_with('"') {
                if let Some(value) = raw_str(Some(content)).filter(|t| !t.is_empty()) {
                    if self.mistral {
                        self.mistral_text.push_str(&value);
                        self.mistral_text_seen = true;
                    }
                    out.push(Delta::text(value));
                }
            } else if text.starts_with('[') {
                let parts: Vec<Value> = serde_json::from_str(text).unwrap_or_default();
                let parts: Vec<Map<String, Value>> = parts
                    .into_iter()
                    .filter_map(|p| match p {
                        Value::Object(map) => Some(map),
                        _ => None,
                    })
                    .collect();
                for part in &parts {
                    if matches!(
                        part.get("type").and_then(Value::as_str),
                        Some("text" | "refusal")
                    ) && let Some(Value::String(text)) = part.get("text")
                    {
                        out.push(Delta::text(text.clone()));
                    }
                }
                if self.mistral && !parts.is_empty() {
                    self.flush_mistral_text();
                    for part in parts {
                        self.append_mistral_part(part);
                    }
                }
            }
        }
        if let Some(refusal) = raw_str(delta.refusal).filter(|r| !r.is_empty()) {
            out.push(Delta::text(refusal));
        }
        Ok(())
    }

    fn usage(&self) -> Option<Usage> {
        let data = &self.accounting;
        let input_tokens = exact_count(data.get("prompt_tokens"))?;
        let completion = exact_count(data.get("completion_tokens"))?;
        let completion_details = data
            .get("completion_tokens_details")
            .and_then(Value::as_object);
        let prompt_details = data.get("prompt_tokens_details").and_then(Value::as_object);
        let thoughts = completion.min(
            exact_count(completion_details.and_then(|d| d.get("reasoning_tokens"))).unwrap_or(0),
        );
        let cached = exact_count(prompt_details.and_then(|d| d.get("cached_tokens")))
            .or_else(|| exact_count(data.get("prompt_cache_hit_tokens")))
            .unwrap_or(0);
        Some(Usage {
            input_tokens,
            output_tokens: completion - thoughts,
            thought_tokens: thoughts,
            cached_input_tokens: cached,
            cache_write_input_tokens: exact_count(
                prompt_details.and_then(|d| d.get("cache_write_tokens")),
            ),
        })
    }

    fn cost(&self) -> Option<f64> {
        match self.accounting.get("cost") {
            Some(Value::Number(n)) => n.as_f64().filter(|c| *c >= 0.0 && c.is_finite()),
            _ => None,
        }
    }
}

impl DialectState for OpenAiChatState {
    fn on_event(
        &mut self,
        event: Option<&str>,
        data: &[u8],
        out: &mut Vec<Delta>,
    ) -> Result<Flow, ProviderError> {
        if data == b"[DONE]" && event != Some("error") {
            self.done = true;
            return Ok(Flow::Terminal);
        }
        if event == Some("error") || !is_object(data) {
            return Err(ProviderError::Stream(STREAM_ERROR));
        }
        let frame: Frame<'_> =
            serde_json::from_slice(data).map_err(|_| ProviderError::Stream(STREAM_ERROR))?;
        if is_set(frame.error) {
            return Err(ProviderError::Stream(STREAM_ERROR));
        }
        self.consume(frame, out)?;
        Ok(Flow::Continue)
    }

    fn finish(mut self: Box<Self>) -> Result<Summary, ProviderError> {
        let Some(finish) = self.finish_reason.clone().filter(|_| self.done) else {
            return Err(ProviderError::Stream(
                "Chat Completions stream ended without a terminal event",
            ));
        };
        let has_calls = !self.calls.is_empty();
        let complete = (finish == "stop" && !has_calls) || (finish == "tool_calls" && has_calls);
        let usage = self.usage();
        let cost_usd = if self.openrouter { self.cost() } else { None };
        let mut tool_calls = Vec::new();
        let mut wires = Vec::new();
        if complete {
            for (_, call) in std::mem::take(&mut self.calls) {
                let (call, wire) = call.complete()?;
                tool_calls.push(call);
                wires.push(wire);
            }
            let mut seen = HashSet::new();
            if !tool_calls.iter().all(|c| seen.insert(c.call_id.clone())) {
                return Err(ProviderError::Stream(
                    "Chat Completions returned duplicate tool call IDs",
                ));
            }
        }
        let mut fields: Vec<(&str, String)> = Vec::new();
        if complete {
            if !self.reasoning_details.is_empty() {
                let mut json = String::new();
                push_json_array(&mut json, self.reasoning_details.iter().map(|d| d.get()));
                fields.push(("reasoning_details", json));
            } else if let Some(field) = self.reasoning_field
                && self.reasoning_seen
            {
                let mut json = String::new();
                push_json_str(&mut json, &self.reasoning);
                fields.push((field, json));
            }
            if let Some(provider) = &self.routed_provider {
                let mut json = String::new();
                push_json_str(&mut json, provider);
                fields.push(("routed_provider", json));
            }
            if !self.content_parts.is_empty() {
                self.flush_mistral_text();
                fields.push((
                    "content",
                    serde_json::to_string(&self.content_parts).unwrap_or_else(|_| "[]".into()),
                ));
            }
        }
        if !wires.is_empty() {
            let mut json = String::new();
            push_json_array(&mut json, wires.iter().map(String::as_str));
            fields.push(("tool_calls", json));
        }
        let replay = (!fields.is_empty()).then(|| {
            let mut json = String::from("{");
            for (index, (key, value)) in fields.iter().enumerate() {
                if index > 0 {
                    json.push(',');
                }
                push_json_str(&mut json, key);
                json.push(':');
                json.push_str(value);
            }
            json.push('}');
            json.into_bytes()
        });
        Ok(Summary {
            finish_reason: Some(finish),
            response_model: self.response_model,
            usage,
            cost_usd,
            complete,
            tool_calls,
            replay,
            continuation_token: None,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::super::Dialect;
    use super::super::test_support::{replay_json, run_data, run_events, texts};
    use super::*;

    fn run(variant: &str, frames: &[&str]) -> (Vec<Delta>, Result<Summary, ProviderError>) {
        run_data(Dialect::OpenAiChat, Some(variant), frames)
    }

    #[test]
    fn openrouter_reasoning_details_and_fragmented_arguments() {
        let (deltas, summary) = run(
            "openrouter",
            &[
                r#"{"model":"anthropic/claude","provider":"Anthropic","choices":[{"delta":{"reasoning":"Think","reasoning_details":[{"type":"reasoning.text","text":"Think","signature":"sig1"}]}}]}"#,
                r#"{"choices":[{"delta":{"reasoning_details":[{"type":"reasoning.encrypted","data":"enc"}],"content":"Hi"}}]}"#,
                r#"{"choices":[{"delta":{"tool_calls":[{"index":0,"id":"call_1","type":"function","function":{"name":"lookup","arguments":"{\"q\": "}}]}}]}"#,
                r#"{"choices":[{"delta":{"tool_calls":[{"index":0,"function":{"arguments":"\"x\"}"}}]},"finish_reason":"tool_calls"}]}"#,
                r#"{"choices":[],"usage":{"prompt_tokens":20,"completion_tokens":8,"completion_tokens_details":{"reasoning_tokens":3},"cost":0.1}}"#,
                "[DONE]",
            ],
        );
        assert_eq!(texts(&deltas), vec!["Hi"]);
        let summary = summary.unwrap();
        assert!(summary.complete);
        assert_eq!(summary.cost_usd, Some(0.1));
        assert_eq!(
            summary.usage,
            Some(Usage {
                input_tokens: 20,
                output_tokens: 5,
                thought_tokens: 3,
                ..Usage::default()
            })
        );
        assert_eq!(summary.tool_calls[0].arguments, br#"{"q": "x"}"#);
        let replay = replay_json(&summary);
        assert_eq!(replay["reasoning_details"].as_array().unwrap().len(), 2);
        assert_eq!(replay["routed_provider"], "Anthropic");
        assert_eq!(
            replay["tool_calls"][0]["function"]["arguments"],
            "{\"q\": \"x\"}"
        );
    }

    #[test]
    fn usage_frame_after_finish_counts_once() {
        let (_, summary) = run(
            "openrouter",
            &[
                r#"{"choices":[{"delta":{"content":"a"},"finish_reason":"stop"}]}"#,
                r#"{"choices":[{"delta":{},"finish_reason":"stop"}],"usage":{"prompt_tokens":20,"completion_tokens":8,"completion_tokens_details":{"reasoning_tokens":3},"cost":0.1}}"#,
                "[DONE]",
            ],
        );
        let summary = summary.unwrap();
        assert_eq!(summary.usage.unwrap().output_tokens, 5);
        assert_eq!(summary.cost_usd, Some(0.1));
    }

    #[test]
    fn mistral_native_arguments_and_content_parts() {
        let (deltas, summary) = run(
            "mistral",
            &[
                r#"{"choices":[{"delta":{"content":[{"type":"thinking","thinking":[{"type":"text","text":"a"}],"closed":false}]}}]}"#,
                r#"{"choices":[{"delta":{"content":[{"type":"thinking","thinking":[{"type":"text","text":"b"}]}]}}]}"#,
                r#"{"choices":[{"delta":{"content":"Answer"}}]}"#,
                r#"{"choices":[{"delta":{"tool_calls":[{"id":"abcdefghi","function":{"name":"f","arguments":{"x":1}}}]},"finish_reason":"tool_calls"}]}"#,
                "[DONE]",
            ],
        );
        assert_eq!(texts(&deltas), vec!["Answer"]);
        let summary = summary.unwrap();
        assert_eq!(summary.tool_calls[0].arguments, br#"{"x":1}"#);
        let replay = replay_json(&summary);
        let content = replay["content"].as_array().unwrap();
        assert_eq!(content.len(), 2);
        assert_eq!(content[0]["thinking"].as_array().unwrap().len(), 2);
        assert_eq!(content[0]["closed"], true);
        assert_eq!(content[1]["text"], "Answer");
        assert_eq!(replay["tool_calls"][0]["function"]["arguments"]["x"], 1);
    }

    #[test]
    fn deepseek_reasoning_content_in_replay_and_groq_usage() {
        let (_, summary) = run(
            "deepseek",
            &[
                r#"{"choices":[{"delta":{"reasoning_content":"r1"}}]}"#,
                r#"{"choices":[{"delta":{"content":"x"},"finish_reason":"stop"}],"usage":{"prompt_tokens":4,"completion_tokens":2,"prompt_cache_hit_tokens":1}}"#,
                "[DONE]",
            ],
        );
        let summary = summary.unwrap();
        assert_eq!(replay_json(&summary)["reasoning_content"], "r1");
        assert_eq!(summary.usage.unwrap().cached_input_tokens, 1);
        let (_, summary) = run(
            "groq",
            &[
                r#"{"choices":[{"delta":{"content":"x"},"finish_reason":"stop"}],"x_groq":{"usage":{"prompt_tokens":3,"completion_tokens":1}}}"#,
                "[DONE]",
            ],
        );
        assert_eq!(summary.unwrap().usage.unwrap().input_tokens, 3);
    }

    #[test]
    fn error_messages() {
        let cases: &[(&[&str], &str)] = &[
            (&[r#"{"error":{"message":"x"}}"#], STREAM_ERROR),
            (
                &[r#"{"choices":[{"delta":{}},{"delta":{}}]}"#],
                "Chat Completions returned multiple choices for one agent step",
            ),
            (
                &[
                    r#"{"choices":[{"delta":{},"finish_reason":"stop"}]}"#,
                    r#"{"choices":[{"delta":{"content":"late"}}]}"#,
                ],
                "Chat Completions sent output after its finished choice",
            ),
            (
                &[r#"{"choices":[{"delta":{},"finish_reason":5}]}"#],
                "Chat Completions returned an invalid finish reason",
            ),
            (
                &[r#"{"choices":[{"delta":{"tool_calls":[{"id":"a"}]}}]}"#],
                "Chat Completions returned a tool call without a valid index",
            ),
            (
                &[r#"{"choices":[{"delta":{"tool_calls":[{"index":0,"type":"code"}]}}]}"#],
                "Chat Completions returned an unsupported tool call",
            ),
            (
                &[
                    r#"{"choices":[{"delta":{"tool_calls":[{"index":0,"id":"a"}]}}]}"#,
                    r#"{"choices":[{"delta":{"tool_calls":[{"index":0,"id":"b"}]}}]}"#,
                ],
                "Chat Completions returned an invalid tool call ID",
            ),
            (
                &[
                    r#"{"choices":[{"delta":{"tool_calls":[{"index":0,"function":{"name":"a"}}]}}]}"#,
                    r#"{"choices":[{"delta":{"tool_calls":[{"index":0,"function":{"name":"b"}}]}}]}"#,
                ],
                "Chat Completions returned an invalid tool name",
            ),
            (
                &[
                    r#"{"choices":[{"delta":{"tool_calls":[{"index":0,"function":{"arguments":{"x":1}}}]}}]}"#,
                ],
                "Chat Completions returned invalid tool arguments",
            ),
            (
                &[
                    r#"{"choices":[{"delta":{"tool_calls":[{"index":0,"id":"a","function":{"arguments":"{}"}}]},"finish_reason":"tool_calls"}]}"#,
                    "[DONE]",
                ],
                "Chat Completions returned an incomplete tool call",
            ),
            (
                &[
                    r#"{"choices":[{"delta":{"tool_calls":[{"index":0,"id":"a","function":{"name":"f","arguments":"[1]"}}]},"finish_reason":"tool_calls"}]}"#,
                    "[DONE]",
                ],
                "Chat Completions tool arguments must be a JSON object",
            ),
            (
                &[
                    r#"{"choices":[{"delta":{"tool_calls":[{"index":0,"id":"a","function":{"name":"f","arguments":"{}"}},{"index":1,"id":"a","function":{"name":"g","arguments":"{}"}}]},"finish_reason":"tool_calls"}]}"#,
                    "[DONE]",
                ],
                "Chat Completions returned duplicate tool call IDs",
            ),
            (
                &[r#"{"choices":[{"delta":{"content":"x"}}]}"#],
                "Chat Completions stream ended without a terminal event",
            ),
        ];
        for (frames, message) in cases {
            let (_, summary) = run("openai", frames);
            assert_eq!(
                summary.unwrap_err(),
                ProviderError::Stream(message),
                "{message}"
            );
        }
        let (_, summary) = run_events(
            Dialect::OpenAiChat,
            Some("openai"),
            &[(Some("error"), "[DONE]")],
        );
        assert_eq!(summary.unwrap_err(), ProviderError::Stream(STREAM_ERROR));
    }

    #[test]
    fn text_fragments_are_not_coalesced() {
        let frames: Vec<String> = (0..10)
            .map(|i| format!(r#"{{"choices":[{{"delta":{{"content":"t{i}"}}}}]}}"#))
            .collect();
        let mut all: Vec<&str> = frames.iter().map(String::as_str).collect();
        all.push(r#"{"choices":[{"delta":{},"finish_reason":"stop"}]}"#);
        all.push("[DONE]");
        let (deltas, summary) = run("openai", &all);
        assert_eq!(deltas.len(), 10);
        assert!(summary.unwrap().complete);
    }
}
