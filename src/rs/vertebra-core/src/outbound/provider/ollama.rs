//! `ollama_ndjson`: Ollama's native NDJSON chat stream.

use std::borrow::Cow;

use serde::Deserialize;
use serde_json::value::RawValue;

use super::{
    Delta, DialectState, Flow, ProviderError, Summary, ToolCall, Usage, is_object, is_set, is_true,
    push_json_array, push_json_str, random_hex16, raw_str, token_count,
};

#[derive(Deserialize)]
struct Frame<'a> {
    #[serde(borrow)]
    error: Option<&'a RawValue>,
    #[serde(borrow)]
    model: Option<&'a RawValue>,
    #[serde(borrow)]
    message: Option<&'a RawValue>,
    #[serde(borrow)]
    done: Option<&'a RawValue>,
    #[serde(borrow)]
    done_reason: Option<&'a RawValue>,
    #[serde(borrow)]
    prompt_eval_count: Option<&'a RawValue>,
    #[serde(borrow)]
    eval_count: Option<&'a RawValue>,
    #[serde(borrow)]
    prompt_eval_cached_count: Option<&'a RawValue>,
}

#[derive(Deserialize)]
struct Message<'a> {
    #[serde(borrow)]
    thinking: Option<&'a RawValue>,
    #[serde(borrow)]
    content: Option<&'a RawValue>,
    #[serde(borrow)]
    tool_calls: Option<&'a RawValue>,
}

#[derive(Deserialize)]
struct OllamaToolCall<'a> {
    #[serde(borrow)]
    id: Option<&'a RawValue>,
    #[serde(borrow)]
    function: Option<&'a RawValue>,
}

#[derive(Deserialize)]
struct Function<'a> {
    #[serde(borrow)]
    name: Option<&'a RawValue>,
    #[serde(borrow)]
    arguments: Option<&'a RawValue>,
}

#[derive(Default)]
enum DoneReason {
    #[default]
    Absent,
    Text(String),
    Other,
}

#[derive(Default)]
pub(super) struct OllamaState {
    thinking: String,
    raw_tool_calls: Vec<Box<RawValue>>,
    response_model: Option<String>,
    done: bool,
    done_reason: DoneReason,
    usage: Option<Usage>,
}

const STREAM_ERROR: &str = "Ollama returned a stream error";
const INVALID_CALL: &str = "Ollama returned an invalid tool call";

fn build_call(raw: &RawValue) -> Result<ToolCall, ProviderError> {
    let invalid = ProviderError::Stream(INVALID_CALL);
    if !is_object(raw.get().as_bytes()) {
        return Err(invalid);
    }
    let call: OllamaToolCall<'_> = serde_json::from_str(raw.get()).map_err(|_| invalid.clone())?;
    let function: Function<'_> = match call.function.filter(|f| f.get() != "null") {
        Some(f) if is_object(f.get().as_bytes()) => {
            serde_json::from_str(f.get()).map_err(|_| invalid.clone())?
        }
        Some(_) => return Err(invalid),
        None => Function {
            name: None,
            arguments: None,
        },
    };
    let name = raw_str(function.name)
        .filter(|n| !n.is_empty())
        .ok_or(invalid.clone())?;
    let arguments = function
        .arguments
        .filter(|a| is_object(a.get().as_bytes()))
        .ok_or(invalid.clone())?;
    let call_id = match call
        .id
        .filter(|id| !matches!(id.get(), "null" | "\"\"" | "false" | "0" | "[]" | "{}"))
    {
        None => Cow::Owned(format!("ollama-{}", random_hex16())),
        Some(id) => raw_str(Some(id)).ok_or(invalid)?,
    };
    Ok(ToolCall {
        call_id: call_id.into_owned(),
        name: name.into_owned(),
        arguments: arguments.get().as_bytes().to_vec(),
    })
}

impl DialectState for OllamaState {
    fn on_event(
        &mut self,
        _event: Option<&str>,
        data: &[u8],
        out: &mut Vec<Delta>,
    ) -> Result<Flow, ProviderError> {
        if !is_object(data) {
            return Err(ProviderError::Stream(STREAM_ERROR));
        }
        let frame: Frame<'_> =
            serde_json::from_slice(data).map_err(|_| ProviderError::Stream(STREAM_ERROR))?;
        if is_set(frame.error) {
            return Err(ProviderError::Stream(STREAM_ERROR));
        }
        if let Some(model) = raw_str(frame.model).filter(|m| !m.is_empty()) {
            self.response_model = Some(model.into_owned());
        }
        if let Some(message) = frame.message.filter(|m| is_object(m.get().as_bytes())) {
            let message: Message<'_> = serde_json::from_str(message.get())
                .map_err(|_| ProviderError::Stream(STREAM_ERROR))?;
            if let Some(thinking) = raw_str(message.thinking) {
                self.thinking.push_str(&thinking);
            }
            if let Some(calls) = message.tool_calls.filter(|c| c.get() != "null") {
                let calls: Vec<Box<RawValue>> = serde_json::from_str(calls.get())
                    .map_err(|_| ProviderError::Stream(INVALID_CALL))?;
                self.raw_tool_calls.extend(calls);
            }
            if let Some(text) = raw_str(message.content).filter(|t| !t.is_empty()) {
                out.push(Delta::text(text));
            }
        }
        if !is_true(frame.done) {
            return Ok(Flow::Continue);
        }
        self.done = true;
        self.done_reason = match frame.done_reason {
            None => DoneReason::Absent,
            Some(raw) if raw.get() == "null" => DoneReason::Absent,
            Some(raw) => raw_str(Some(raw))
                .map(|r| DoneReason::Text(r.into_owned()))
                .unwrap_or(DoneReason::Other),
        };
        let input = token_count(frame.prompt_eval_count);
        let output = token_count(frame.eval_count);
        if let (Some(input_tokens), Some(output_tokens)) = (input, output) {
            let cached = token_count(frame.prompt_eval_cached_count).unwrap_or(0);
            self.usage = Some(Usage {
                input_tokens,
                output_tokens,
                cached_input_tokens: if cached <= input_tokens { cached } else { 0 },
                ..Usage::default()
            });
        }
        Ok(Flow::Terminal)
    }

    fn finish(self: Box<Self>) -> Result<Summary, ProviderError> {
        if !self.done {
            return Err(ProviderError::Stream(
                "Ollama stream ended without a done frame",
            ));
        }
        let complete = match &self.done_reason {
            DoneReason::Absent => true,
            DoneReason::Text(reason) => matches!(reason.as_str(), "stop" | "tool_calls"),
            DoneReason::Other => false,
        };
        let mut tool_calls = Vec::new();
        if complete {
            for raw in &self.raw_tool_calls {
                tool_calls.push(build_call(raw)?);
            }
            let mut seen = std::collections::HashSet::new();
            if !tool_calls.iter().all(|c| seen.insert(c.call_id.as_str())) {
                return Err(ProviderError::Stream(
                    "Ollama returned duplicate tool call IDs",
                ));
            }
        }
        let mut replay = None;
        if complete && (!self.thinking.is_empty() || !self.raw_tool_calls.is_empty()) {
            let mut json = String::from("{");
            if !self.thinking.is_empty() {
                json.push_str("\"thinking\":");
                push_json_str(&mut json, &self.thinking);
            }
            if !self.raw_tool_calls.is_empty() {
                if json.len() > 1 {
                    json.push(',');
                }
                json.push_str("\"tool_calls\":");
                push_json_array(&mut json, self.raw_tool_calls.iter().map(|c| c.get()));
            }
            json.push('}');
            replay = Some(json.into_bytes());
        }
        Ok(Summary {
            finish_reason: match self.done_reason {
                DoneReason::Text(reason) => Some(reason),
                _ => None,
            },
            response_model: self.response_model,
            usage: self.usage,
            cost_usd: None,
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
    use super::super::test_support::{replay_json, run_data, texts};
    use super::*;

    #[test]
    fn ollama_text_thinking_and_tool_calls() {
        let (deltas, summary) = run_data(
            Dialect::OllamaNdjson,
            None,
            &[
                r#"{"model":"qwen3","message":{"role":"assistant","thinking":"Need ","content":""}}"#,
                r#"{"model":"qwen3","message":{"thinking":"weather","content":"Checking"}}"#,
                r#"{"model":"qwen3","message":{"content":"","tool_calls":[{"function":{"name":"weather","arguments":{"city":"Paris"}}}]}}"#,
                r#"{"model":"qwen3","done":true,"done_reason":"stop","prompt_eval_count":12,"eval_count":7,"prompt_eval_cached_count":4}"#,
            ],
        );
        assert_eq!(texts(&deltas), vec!["Checking"]);
        let summary = summary.unwrap();
        assert!(summary.complete);
        assert_eq!(summary.response_model.as_deref(), Some("qwen3"));
        assert_eq!(summary.finish_reason.as_deref(), Some("stop"));
        assert_eq!(
            summary.usage,
            Some(Usage {
                input_tokens: 12,
                output_tokens: 7,
                cached_input_tokens: 4,
                ..Usage::default()
            })
        );
        assert_eq!(summary.tool_calls.len(), 1);
        assert!(summary.tool_calls[0].call_id.starts_with("ollama-"));
        assert_eq!(summary.tool_calls[0].arguments, br#"{"city":"Paris"}"#);
        let replay = replay_json(&summary);
        assert_eq!(replay["thinking"], "Need weather");
        assert_eq!(
            replay["tool_calls"][0]["function"]["arguments"]["city"],
            "Paris"
        );
    }

    #[test]
    fn ollama_error_frame() {
        let (_, summary) = run_data(Dialect::OllamaNdjson, None, &[r#"{"error":"boom"}"#]);
        assert_eq!(summary.unwrap_err(), ProviderError::Stream(STREAM_ERROR));
        let (_, summary) = run_data(Dialect::OllamaNdjson, None, &["[1]"]);
        assert_eq!(summary.unwrap_err(), ProviderError::Stream(STREAM_ERROR));
    }

    #[test]
    fn ollama_missing_done() {
        let (_, summary) = run_data(
            Dialect::OllamaNdjson,
            None,
            &[r#"{"message":{"content":"hi"}}"#],
        );
        assert_eq!(
            summary.unwrap_err(),
            ProviderError::Stream("Ollama stream ended without a done frame")
        );
    }

    #[test]
    fn ollama_unsuccessful_done_reason_has_no_calls() {
        let (_, summary) = run_data(
            Dialect::OllamaNdjson,
            None,
            &[
                r#"{"message":{"tool_calls":[{"function":{"name":"x","arguments":{}}}]}}"#,
                r#"{"done":true,"done_reason":"length"}"#,
            ],
        );
        let summary = summary.unwrap();
        assert!(!summary.complete);
        assert!(summary.tool_calls.is_empty());
        assert!(summary.replay.is_none());
        assert_eq!(summary.finish_reason.as_deref(), Some("length"));
    }

    #[test]
    fn ollama_cached_tokens_clamped_and_duplicates_rejected() {
        let (_, summary) = run_data(
            Dialect::OllamaNdjson,
            None,
            &[r#"{"done":true,"prompt_eval_count":2,"eval_count":1,"prompt_eval_cached_count":5}"#],
        );
        assert_eq!(summary.unwrap().usage.unwrap().cached_input_tokens, 0);
        let (_, summary) = run_data(
            Dialect::OllamaNdjson,
            None,
            &[
                r#"{"message":{"tool_calls":[{"id":"a","function":{"name":"x","arguments":{}}},{"id":"a","function":{"name":"y","arguments":{}}}]}}"#,
                r#"{"done":true}"#,
            ],
        );
        assert_eq!(
            summary.unwrap_err(),
            ProviderError::Stream("Ollama returned duplicate tool call IDs")
        );
        let (_, summary) = run_data(
            Dialect::OllamaNdjson,
            None,
            &[
                r#"{"message":{"tool_calls":[{"function":{"name":"x","arguments":"{}"}}]}}"#,
                r#"{"done":true}"#,
            ],
        );
        assert_eq!(summary.unwrap_err(), ProviderError::Stream(INVALID_CALL));
    }
}
