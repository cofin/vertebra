//! `gemini_generate_content` and `gemini_interactions`: Gemini REST streams.

use std::collections::{BTreeMap, BTreeSet, HashMap};

use serde::Deserialize;
use serde_json::value::RawValue;
use serde_json::{Map, Value};

use super::{
    Delta, DialectState, Flow, ProviderError, Summary, ToolCall, Usage, is_object, is_set, is_true,
    push_json_str, random_hex16, raw_str,
};

#[derive(Deserialize)]
struct Chunk<'a> {
    #[serde(borrow)]
    error: Option<&'a RawValue>,
    #[serde(borrow, rename = "usageMetadata")]
    usage_metadata: Option<&'a RawValue>,
    #[serde(borrow, rename = "modelVersion")]
    model_version: Option<&'a RawValue>,
    #[serde(borrow, rename = "promptFeedback")]
    prompt_feedback: Option<&'a RawValue>,
    #[serde(borrow)]
    candidates: Option<Vec<&'a RawValue>>,
}

#[derive(Deserialize)]
struct Candidate<'a> {
    #[serde(borrow, rename = "finishReason")]
    finish_reason: Option<&'a RawValue>,
    #[serde(borrow, rename = "continuationToken")]
    continuation_token: Option<&'a RawValue>,
    #[serde(borrow)]
    content: Option<&'a RawValue>,
}

#[derive(Deserialize)]
struct Content<'a> {
    #[serde(borrow)]
    parts: Option<Vec<&'a RawValue>>,
}

#[derive(Deserialize)]
struct FunctionCall<'a> {
    #[serde(borrow)]
    id: Option<&'a RawValue>,
    #[serde(borrow)]
    name: Option<&'a RawValue>,
    #[serde(borrow)]
    args: Option<&'a RawValue>,
    #[serde(borrow, rename = "partialArgs")]
    partial_args: Option<&'a RawValue>,
    #[serde(borrow, rename = "willContinue")]
    will_continue: Option<&'a RawValue>,
}

enum StoredPart {
    Plain { text: String, thought: bool },
    Raw(Box<RawValue>),
}

#[derive(Default)]
pub(super) struct GeminiGenerateContentState {
    usage: Option<Map<String, Value>>,
    model: Option<String>,
    finish_reason: Option<String>,
    parts: Vec<StoredPart>,
    calls: Vec<ToolCall>,
    call_ids: Vec<(String, Option<String>)>,
    continuation_token: Option<String>,
}

fn truthy_raw(raw: Option<&RawValue>) -> bool {
    raw.is_some_and(|r| !matches!(r.get(), "null" | "false" | "0" | "\"\"" | "[]" | "{}"))
}

fn stream_error_status(raw: Option<&RawValue>, message: &'static str) -> ProviderError {
    let code = raw
        .and_then(|r| serde_json::from_str::<Map<String, Value>>(r.get()).ok())
        .and_then(|m| m.get("code").and_then(Value::as_u64));
    match code {
        Some(code @ 400..=599) => ProviderError::Status(code as u16),
        _ => ProviderError::Stream(message),
    }
}

impl GeminiGenerateContentState {
    fn store_part(&mut self, raw: &RawValue, fields: &HashMap<&str, &RawValue>) {
        let plain =
            fields.contains_key("text") && fields.keys().all(|k| matches!(*k, "text" | "thought"));
        if plain {
            let thought = is_true(fields.get("thought").copied());
            let text = raw_str(fields.get("text").copied()).unwrap_or_default();
            if let Some(StoredPart::Plain {
                text: previous,
                thought: previous_thought,
            }) = self.parts.last_mut()
                && *previous_thought == thought
            {
                previous.push_str(&text);
                return;
            }
            self.parts.push(StoredPart::Plain {
                text: text.into_owned(),
                thought,
            });
        } else {
            self.parts.push(StoredPart::Raw(raw.to_owned()));
        }
    }
}

impl DialectState for GeminiGenerateContentState {
    fn on_event(
        &mut self,
        _event: Option<&str>,
        data: &[u8],
        out: &mut Vec<Delta>,
    ) -> Result<Flow, ProviderError> {
        let invalid = || ProviderError::Stream("Gemini returned a stream error");
        if !is_object(data) {
            return Err(invalid());
        }
        let chunk: Chunk<'_> = serde_json::from_slice(data).map_err(|_| invalid())?;
        if is_set(chunk.error) {
            return Err(stream_error_status(
                chunk.error,
                "Gemini returned a stream error",
            ));
        }
        if let Some(usage) = chunk.usage_metadata.filter(|u| u.get() != "null") {
            self.usage = serde_json::from_str(usage.get()).ok();
        }
        if let Some(model) = raw_str(chunk.model_version).filter(|m| !m.is_empty()) {
            self.model = Some(model.into_owned());
        }
        if let Some(feedback) = chunk.prompt_feedback
            && let Ok(feedback) = serde_json::from_str::<HashMap<&str, &RawValue>>(feedback.get())
            && let Some(reason) = raw_str(feedback.get("blockReason").copied())
        {
            self.finish_reason = Some(reason.into_owned());
        }
        let Some(candidate) = chunk.candidates.as_ref().and_then(|c| c.first()) else {
            return Ok(Flow::Continue);
        };
        let candidate: Candidate<'_> =
            serde_json::from_str(candidate.get()).map_err(|_| invalid())?;
        if let Some(reason) = raw_str(candidate.finish_reason) {
            self.finish_reason = Some(reason.into_owned());
        }
        if let Some(token) = raw_str(candidate.continuation_token).filter(|t| !t.is_empty()) {
            self.continuation_token = Some(token.into_owned());
        }
        let Some(content) = candidate.content.filter(|c| c.get() != "null") else {
            return Ok(Flow::Continue);
        };
        let content: Content<'_> = serde_json::from_str(content.get()).map_err(|_| invalid())?;
        for raw in content.parts.unwrap_or_default() {
            let fields: HashMap<&str, &RawValue> =
                serde_json::from_str(raw.get()).map_err(|_| invalid())?;
            self.store_part(raw, &fields);
            if let Some(text) = raw_str(fields.get("text").copied()).filter(|t| !t.is_empty()) {
                out.push(if is_true(fields.get("thought").copied()) {
                    Delta::thought(text)
                } else {
                    Delta::text(text)
                });
            }
            if let Some(call) = fields.get("functionCall").filter(|c| c.get() != "null") {
                let incomplete =
                    || ProviderError::Stream("Gemini returned an incomplete function call");
                let call: FunctionCall<'_> =
                    serde_json::from_str(call.get()).map_err(|_| incomplete())?;
                let name = raw_str(call.name)
                    .filter(|n| !n.is_empty())
                    .ok_or_else(incomplete)?;
                if truthy_raw(call.partial_args) || truthy_raw(call.will_continue) {
                    return Err(incomplete());
                }
                let native_id = raw_str(call.id)
                    .filter(|i| !i.is_empty())
                    .map(|i| i.into_owned());
                let call_id = native_id
                    .clone()
                    .unwrap_or_else(|| format!("google-{}", random_hex16()));
                let arguments = call
                    .args
                    .filter(|a| is_object(a.get().as_bytes()))
                    .map_or_else(|| b"{}".to_vec(), |a| a.get().as_bytes().to_vec());
                self.call_ids.push((call_id.clone(), native_id));
                self.calls.push(ToolCall {
                    call_id,
                    name: name.into_owned(),
                    arguments,
                });
            }
        }
        Ok(Flow::Continue)
    }

    fn finish(self: Box<Self>) -> Result<Summary, ProviderError> {
        let continuation_token = self
            .continuation_token
            .filter(|_| self.finish_reason.as_deref() == Some("CONTINUATION"));
        let complete =
            self.finish_reason.as_deref() == Some("STOP") || continuation_token.is_some();
        let usage = self.usage.as_ref().and_then(|u| {
            let count = |key: &str| u.get(key).and_then(Value::as_u64);
            let input = count("promptTokenCount")? + count("toolUsePromptTokenCount").unwrap_or(0);
            Some(Usage {
                input_tokens: input,
                output_tokens: count("candidatesTokenCount")?,
                thought_tokens: count("thoughtsTokenCount").unwrap_or(0),
                cached_input_tokens: count("cachedContentTokenCount").unwrap_or(0),
                cache_write_input_tokens: None,
            })
        });
        let replay = (complete && !self.parts.is_empty()).then(|| {
            let mut json = String::from("{\"parts\":[");
            for (index, part) in self.parts.iter().enumerate() {
                if index > 0 {
                    json.push(',');
                }
                match part {
                    StoredPart::Raw(raw) => json.push_str(raw.get()),
                    StoredPart::Plain { text, thought } => {
                        json.push_str("{\"text\":");
                        push_json_str(&mut json, text);
                        if *thought {
                            json.push_str(",\"thought\":true");
                        }
                        json.push('}');
                    }
                }
            }
            json.push_str("],\"call_ids\":{");
            for (index, (call_id, native)) in self.call_ids.iter().enumerate() {
                if index > 0 {
                    json.push(',');
                }
                push_json_str(&mut json, call_id);
                json.push(':');
                match native {
                    Some(native) => push_json_str(&mut json, native),
                    None => json.push_str("null"),
                }
            }
            json.push_str("}}");
            json.into_bytes()
        });
        Ok(Summary {
            finish_reason: self.finish_reason,
            response_model: self.model,
            usage,
            cost_usd: None,
            complete,
            tool_calls: if complete { self.calls } else { Vec::new() },
            replay,
            continuation_token,
        })
    }
}

#[derive(Deserialize)]
struct InteractionEvent<'a> {
    #[serde(borrow)]
    event_type: Option<&'a RawValue>,
    index: Option<i64>,
    #[serde(borrow)]
    step: Option<&'a RawValue>,
    #[serde(borrow)]
    delta: Option<&'a RawValue>,
    #[serde(borrow)]
    interaction: Option<&'a RawValue>,
}

#[derive(Deserialize)]
struct StepDelta<'a> {
    #[serde(borrow, rename = "type")]
    kind: Option<&'a RawValue>,
    #[serde(borrow)]
    text: Option<&'a RawValue>,
    #[serde(borrow)]
    signature: Option<&'a RawValue>,
    #[serde(borrow)]
    content: Option<&'a RawValue>,
    #[serde(borrow)]
    arguments: Option<&'a RawValue>,
}

#[derive(Default)]
pub(super) struct GeminiInteractionsState {
    steps: BTreeMap<i64, Map<String, Value>>,
    arguments: BTreeMap<i64, String>,
    text_fragments: BTreeMap<i64, String>,
    open: BTreeSet<i64>,
    ordered: Vec<Value>,
    usage_snapshots: Vec<Option<Usage>>,
    streamed: String,
    terminal: Option<Map<String, Value>>,
    response_model: Option<String>,
}

fn interaction_text<'a>(steps: impl IntoIterator<Item = &'a Map<String, Value>>) -> String {
    let mut text = String::new();
    for step in steps {
        if step.get("type").and_then(Value::as_str) != Some("model_output") {
            continue;
        }
        for part in step
            .get("content")
            .and_then(Value::as_array)
            .into_iter()
            .flatten()
        {
            if part.get("type").and_then(Value::as_str) == Some("text") {
                text.push_str(part.get("text").and_then(Value::as_str).unwrap_or(""));
            }
        }
    }
    text
}

const INTERACTIONS_ERROR: &str = "Gemini Interactions returned a stream error";

impl GeminiInteractionsState {
    fn completed(
        &mut self,
        interaction: Map<String, Value>,
        out: &mut Vec<Delta>,
    ) -> Result<(), ProviderError> {
        let terminal_steps = interaction.get("steps").and_then(Value::as_array);
        if !self.open.is_empty() && terminal_steps.is_none() {
            return Err(ProviderError::Stream(
                "Gemini Interactions completed with unfinished steps",
            ));
        }
        let hop: Vec<Map<String, Value>> = match terminal_steps {
            Some(items) => items
                .iter()
                .filter_map(Value::as_object)
                .filter(|s| s.get("type").and_then(Value::as_str) != Some("user_input"))
                .cloned()
                .collect(),
            None => std::mem::take(&mut self.steps).into_values().collect(),
        };
        if terminal_steps.is_some() {
            let complete = interaction_text(&hop);
            if !complete.starts_with(&self.streamed) {
                return Err(ProviderError::Stream(
                    "Gemini Interactions terminal text differs from streamed text",
                ));
            }
            if complete.len() > self.streamed.len() {
                out.push(Delta::text(&complete[self.streamed.len()..]));
            }
        }
        self.ordered.extend(hop.into_iter().map(Value::Object));
        let usage = interaction.get("usage").and_then(Value::as_object);
        self.usage_snapshots.push(usage.and_then(|u| {
            let count = |key: &str| u.get(key).and_then(Value::as_u64);
            Some(Usage {
                input_tokens: count("total_input_tokens")?,
                output_tokens: count("total_output_tokens")?,
                thought_tokens: count("total_thought_tokens").unwrap_or(0),
                cached_input_tokens: count("total_cached_tokens").unwrap_or(0),
                cache_write_input_tokens: None,
            })
        }));
        self.steps.clear();
        self.arguments.clear();
        self.text_fragments.clear();
        self.open.clear();
        self.streamed.clear();
        self.terminal = Some(interaction);
        Ok(())
    }
}

impl DialectState for GeminiInteractionsState {
    fn on_event(
        &mut self,
        event: Option<&str>,
        data: &[u8],
        out: &mut Vec<Delta>,
    ) -> Result<Flow, ProviderError> {
        let invalid = || ProviderError::Stream(INTERACTIONS_ERROR);
        if !is_object(data) {
            return Err(invalid());
        }
        let parsed: InteractionEvent<'_> = serde_json::from_slice(data).map_err(|_| invalid())?;
        let kind_owned = raw_str(parsed.event_type);
        let kind = kind_owned.as_deref().or(event).unwrap_or("");
        match kind {
            "step.delta" => {
                let index = parsed.index.ok_or_else(invalid)?;
                let delta: StepDelta<'_> = parsed
                    .delta
                    .and_then(|d| serde_json::from_str(d.get()).ok())
                    .ok_or_else(invalid)?;
                let step = self.steps.get_mut(&index).ok_or_else(invalid)?;
                match raw_str(delta.kind).as_deref() {
                    Some("text") => {
                        if let Some(text) = raw_str(delta.text).filter(|t| !t.is_empty()) {
                            let fragments = match self.text_fragments.entry(index) {
                                std::collections::btree_map::Entry::Occupied(entry) => {
                                    entry.into_mut()
                                }
                                std::collections::btree_map::Entry::Vacant(entry) => {
                                    let content = step
                                        .entry("content")
                                        .or_insert_with(|| Value::Array(Vec::new()));
                                    let Value::Array(content) = content else {
                                        return Err(invalid());
                                    };
                                    let seed = match content.last() {
                                        Some(Value::Object(last))
                                            if last.get("type").and_then(Value::as_str)
                                                == Some("text") =>
                                        {
                                            last.get("text")
                                                .and_then(Value::as_str)
                                                .unwrap_or("")
                                                .to_owned()
                                        }
                                        _ => {
                                            content.push(
                                                serde_json::json!({"type": "text", "text": ""}),
                                            );
                                            String::new()
                                        }
                                    };
                                    entry.insert(seed)
                                }
                            };
                            fragments.push_str(&text);
                            self.streamed.push_str(&text);
                            out.push(Delta::text(text));
                        }
                    }
                    Some("thought_signature") => {
                        let signature = delta
                            .signature
                            .and_then(|s| serde_json::from_str::<Value>(s.get()).ok())
                            .unwrap_or(Value::Null);
                        step.insert("signature".into(), signature);
                    }
                    Some("thought_summary") => {
                        if let Some(content) = delta.content.filter(|c| c.get() != "null") {
                            let content: Value =
                                serde_json::from_str(content.get()).map_err(|_| invalid())?;
                            let summary = step
                                .entry("summary")
                                .or_insert_with(|| Value::Array(Vec::new()));
                            if content.get("type").and_then(Value::as_str) == Some("text")
                                && let Some(text) = content.get("text").and_then(Value::as_str)
                                && !text.is_empty()
                            {
                                out.push(Delta::thought(text));
                            }
                            if let Value::Array(items) = summary {
                                items.push(content);
                            }
                        }
                    }
                    Some("arguments_delta") => {
                        let piece = raw_str(delta.arguments).unwrap_or_default();
                        self.arguments.entry(index).or_default().push_str(&piece);
                    }
                    _ => {}
                }
            }
            "step.start" => {
                let index = parsed.index.ok_or_else(invalid)?;
                let step: Map<String, Value> = parsed
                    .step
                    .and_then(|s| serde_json::from_str(s.get()).ok())
                    .ok_or_else(invalid)?;
                self.text_fragments.remove(&index);
                self.open.insert(index);
                let initial = interaction_text([&step]);
                self.steps.insert(index, step);
                if !initial.is_empty() {
                    self.streamed.push_str(&initial);
                    out.push(Delta::text(initial));
                }
            }
            "step.stop" => {
                let index = parsed.index.ok_or_else(invalid)?;
                if !self.open.remove(&index) {
                    return Err(invalid());
                }
                let step = self.steps.get_mut(&index).ok_or_else(invalid)?;
                if let Some(fragments) = self.text_fragments.remove(&index)
                    && let Some(Value::Array(content)) = step.get_mut("content")
                    && let Some(Value::Object(last)) = content.last_mut()
                {
                    last.insert("text".into(), Value::String(fragments));
                }
                if let Some(arguments) = self.arguments.remove(&index) {
                    let text = if arguments.is_empty() {
                        "{}"
                    } else {
                        arguments.as_str()
                    };
                    let decoded: Value = serde_json::from_str(text).map_err(|_| {
                        ProviderError::Stream(
                            "Gemini Interactions function arguments must be a JSON object",
                        )
                    })?;
                    if !decoded.is_object() {
                        return Err(ProviderError::Stream(
                            "Gemini Interactions function arguments must be a JSON object",
                        ));
                    }
                    step.insert("arguments".into(), decoded);
                }
            }
            "interaction.created" => {
                let interaction: Map<String, Value> = parsed
                    .interaction
                    .and_then(|i| serde_json::from_str(i.get()).ok())
                    .unwrap_or_default();
                self.response_model = interaction
                    .get("model")
                    .and_then(Value::as_str)
                    .map(str::to_owned);
            }
            "interaction.completed" => {
                let interaction: Map<String, Value> = parsed
                    .interaction
                    .and_then(|i| serde_json::from_str(i.get()).ok())
                    .ok_or_else(invalid)?;
                self.completed(interaction, out)?;
            }
            "error" => return Err(invalid()),
            _ => {}
        }
        Ok(Flow::Continue)
    }

    fn finish(self: Box<Self>) -> Result<Summary, ProviderError> {
        let Some(terminal) = self.terminal else {
            return Err(ProviderError::Stream(
                "Gemini Interactions stream ended before completion",
            ));
        };
        let calls: Vec<&Value> = self
            .ordered
            .iter()
            .filter(|s| s.get("type").and_then(Value::as_str) == Some("function_call"))
            .collect();
        let status = terminal
            .get("status")
            .and_then(Value::as_str)
            .map(str::to_owned);
        let expected = if calls.is_empty() {
            "completed"
        } else {
            "requires_action"
        };
        let continuation_token = terminal
            .get("continuation_token")
            .and_then(Value::as_str)
            .filter(|t| !t.is_empty() && status.as_deref() == Some("requires_continuation"))
            .map(str::to_owned);
        let complete = self.open.is_empty()
            && (status.as_deref() == Some(expected) || continuation_token.is_some());
        let usage = if self.usage_snapshots.iter().all(Option::is_some) {
            Some(
                self.usage_snapshots
                    .iter()
                    .flatten()
                    .fold(Usage::default(), |a, u| Usage {
                        input_tokens: a.input_tokens + u.input_tokens,
                        output_tokens: a.output_tokens + u.output_tokens,
                        thought_tokens: a.thought_tokens + u.thought_tokens,
                        cached_input_tokens: a.cached_input_tokens + u.cached_input_tokens,
                        cache_write_input_tokens: None,
                    }),
            )
        } else {
            None
        };
        let mut tool_calls = Vec::new();
        if complete {
            for call in &calls {
                let invalid = || ProviderError::Stream(INTERACTIONS_ERROR);
                let call_id = call.get("id").and_then(Value::as_str).ok_or_else(invalid)?;
                let name = call
                    .get("name")
                    .and_then(Value::as_str)
                    .ok_or_else(invalid)?;
                let arguments = call.get("arguments").filter(|a| a.is_object()).ok_or(
                    ProviderError::Stream(
                        "Gemini Interactions function arguments must be a JSON object",
                    ),
                )?;
                tool_calls.push(ToolCall {
                    call_id: call_id.to_owned(),
                    name: name.to_owned(),
                    arguments: serde_json::to_vec(arguments).map_err(|_| invalid())?,
                });
            }
        }
        let replay = (complete && !self.ordered.is_empty()).then(|| {
            serde_json::to_vec(&serde_json::json!({ "steps": self.ordered })).unwrap_or_default()
        });
        Ok(Summary {
            finish_reason: status,
            response_model: terminal
                .get("model")
                .and_then(Value::as_str)
                .map(str::to_owned)
                .or(self.response_model),
            usage,
            cost_usd: None,
            complete,
            tool_calls,
            replay,
            continuation_token,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::super::Dialect;
    use super::super::test_support::{replay_json, run_data, texts};
    use super::*;

    fn gc(frames: &[&str]) -> (Vec<Delta>, Result<Summary, ProviderError>) {
        run_data(Dialect::GeminiGenerateContent, None, frames)
    }

    fn ix(frames: &[&str]) -> (Vec<Delta>, Result<Summary, ProviderError>) {
        run_data(Dialect::GeminiInteractions, None, frames)
    }

    #[test]
    fn generate_content_signed_calls_and_usage() {
        let (deltas, summary) = gc(&[
            r#"{"candidates":[{"content":{"parts":[{"text":"Thinking","thought":true}]}}],"modelVersion":"gemini-x"}"#,
            r#"{"candidates":[{"content":{"parts":[{"functionCall":{"name":"f","args":{"a":1}},"thoughtSignature":"c2ln"},{"functionCall":{"id":"n2","name":"g"}}]},"finishReason":"STOP"}],"usageMetadata":{"promptTokenCount":10,"toolUsePromptTokenCount":2,"candidatesTokenCount":5,"thoughtsTokenCount":3,"cachedContentTokenCount":1}}"#,
        ]);
        assert_eq!(deltas, vec![Delta::thought("Thinking")]);
        let summary = summary.unwrap();
        assert!(summary.complete);
        assert_eq!(summary.usage.unwrap().input_tokens, 12);
        assert_eq!(summary.tool_calls.len(), 2);
        assert!(summary.tool_calls[0].call_id.starts_with("google-"));
        assert_eq!(summary.tool_calls[1].arguments, b"{}");
        let replay = replay_json(&summary);
        assert_eq!(replay["parts"][1]["thoughtSignature"], "c2ln");
        assert_eq!(replay["call_ids"]["n2"], "n2");
        assert!(replay["call_ids"][&summary.tool_calls[0].call_id].is_null());
    }

    #[test]
    fn generate_content_coalesces_plain_text_only() {
        let mut frames: Vec<String> = (0..200)
            .map(|i| {
                format!(r#"{{"candidates":[{{"content":{{"parts":[{{"text":"t{i} "}}]}}}}]}}"#)
            })
            .collect();
        frames.push(r#"{"candidates":[{"content":{"parts":[{"text":"signed","thoughtSignature":"s"}]},"finishReason":"STOP"}]}"#.to_string());
        let refs: Vec<&str> = frames.iter().map(String::as_str).collect();
        let (deltas, summary) = gc(&refs);
        assert_eq!(deltas.len(), 201);
        let replay = replay_json(&summary.unwrap());
        let parts = replay["parts"].as_array().unwrap();
        assert_eq!(parts.len(), 2);
        assert!(parts[0]["text"].as_str().unwrap().starts_with("t0 t1 "));
    }

    #[test]
    fn generate_content_blocked_prompt_and_errors() {
        let (_, summary) = gc(&[r#"{"promptFeedback":{"blockReason":"SAFETY"}}"#]);
        let summary = summary.unwrap();
        assert!(!summary.complete);
        assert_eq!(summary.finish_reason.as_deref(), Some("SAFETY"));
        let (_, summary) = gc(&[
            r#"{"candidates":[{"content":{"parts":[{"functionCall":{"name":"f","willContinue":true}}]}}]}"#,
        ]);
        assert_eq!(
            summary.unwrap_err(),
            ProviderError::Stream("Gemini returned an incomplete function call")
        );
        let (_, summary) = gc(&[r#"{"error":{"code":429,"message":"slow"}}"#]);
        assert_eq!(summary.unwrap_err(), ProviderError::Status(429));
        let (_, summary) = gc(&[r#"{"error":{"code":"x"}}"#]);
        assert_eq!(
            summary.unwrap_err(),
            ProviderError::Stream("Gemini returned a stream error")
        );
    }

    #[test]
    fn interactions_fragmented_arguments_and_signature() {
        let (deltas, summary) = ix(&[
            r#"{"event_type":"interaction.created","interaction":{"model":"gemini-y"}}"#,
            r#"{"event_type":"step.start","index":0,"step":{"type":"thought"}}"#,
            r#"{"event_type":"step.delta","index":0,"delta":{"type":"thought_summary","content":{"type":"text","text":"plan"}}}"#,
            r#"{"event_type":"step.delta","index":0,"delta":{"type":"thought_signature","signature":"sig"}}"#,
            r#"{"event_type":"step.stop","index":0}"#,
            r#"{"event_type":"step.start","index":1,"step":{"type":"function_call","id":"c1","name":"f"}}"#,
            r#"{"event_type":"step.delta","index":1,"delta":{"type":"arguments_delta","arguments":"{\"a\":"}}"#,
            r#"{"event_type":"step.delta","index":1,"delta":{"type":"arguments_delta","arguments":"1}"}}"#,
            r#"{"event_type":"step.stop","index":1}"#,
            r#"{"event_type":"interaction.completed","interaction":{"status":"requires_action","usage":{"total_input_tokens":4,"total_output_tokens":2}}}"#,
        ]);
        assert_eq!(deltas, vec![Delta::thought("plan")]);
        let summary = summary.unwrap();
        assert!(summary.complete);
        assert_eq!(summary.response_model.as_deref(), Some("gemini-y"));
        assert_eq!(summary.tool_calls[0].arguments, br#"{"a":1}"#);
        let replay = replay_json(&summary);
        assert_eq!(replay["steps"][0]["signature"], "sig");
    }

    #[test]
    fn interactions_terminal_steps_supply_missing_text_and_two_hops_sum_usage() {
        let (deltas, summary) = ix(&[
            r#"{"event_type":"step.start","index":0,"step":{"type":"model_output"}}"#,
            r#"{"event_type":"step.delta","index":0,"delta":{"type":"text","text":"Hel"}}"#,
            r#"{"event_type":"interaction.completed","interaction":{"status":"in_progress","steps":[{"type":"user_input"},{"type":"model_output","content":[{"type":"text","text":"Hello"}]}],"usage":{"total_input_tokens":1,"total_output_tokens":1}}}"#,
            r#"{"event_type":"step.start","index":0,"step":{"type":"model_output","content":[{"type":"text","text":"!"}]}}"#,
            r#"{"event_type":"step.stop","index":0}"#,
            r#"{"event_type":"interaction.completed","interaction":{"status":"completed","usage":{"total_input_tokens":2,"total_output_tokens":3}}}"#,
        ]);
        assert_eq!(texts(&deltas), vec!["Hel", "lo", "!"]);
        let summary = summary.unwrap();
        assert!(summary.complete);
        assert_eq!(summary.usage.unwrap().input_tokens, 3);
        assert_eq!(summary.usage.unwrap().output_tokens, 4);
    }

    #[test]
    fn interactions_unfinished_steps_and_missing_completion() {
        let (_, summary) = ix(&[
            r#"{"event_type":"step.start","index":0,"step":{"type":"model_output"}}"#,
            r#"{"event_type":"interaction.completed","interaction":{"status":"completed"}}"#,
        ]);
        assert_eq!(
            summary.unwrap_err(),
            ProviderError::Stream("Gemini Interactions completed with unfinished steps")
        );
        let (_, summary) =
            ix(&[r#"{"event_type":"step.start","index":0,"step":{"type":"model_output"}}"#]);
        assert_eq!(
            summary.unwrap_err(),
            ProviderError::Stream("Gemini Interactions stream ended before completion")
        );
        let (_, summary) = ix(&[r#"{"event_type":"error","error":{}}"#]);
        assert_eq!(
            summary.unwrap_err(),
            ProviderError::Stream(INTERACTIONS_ERROR)
        );
    }
}
