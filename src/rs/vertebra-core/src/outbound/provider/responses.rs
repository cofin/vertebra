//! `responses`: OpenAI Responses API streams.

use std::collections::BTreeMap;

use serde::Deserialize;
use serde_json::value::RawValue;
use serde_json::{Map, Value};

use super::{
    Delta, DialectState, Flow, ProviderError, Summary, ToolCall, Usage, is_object, raw_str,
};

#[derive(Deserialize)]
struct Event<'a> {
    #[serde(borrow, rename = "type")]
    kind: Option<&'a RawValue>,
    #[serde(borrow)]
    delta: Option<&'a RawValue>,
    #[serde(borrow)]
    output_index: Option<&'a RawValue>,
    #[serde(borrow)]
    item: Option<&'a RawValue>,
    #[serde(borrow)]
    response: Option<&'a RawValue>,
}

#[derive(Default)]
pub(super) struct ResponsesState {
    items: BTreeMap<i64, Value>,
    published: String,
    summary: Option<Summary>,
}

fn usage(value: Option<&Value>) -> Option<Usage> {
    let usage = value?.as_object()?;
    let input = usage.get("input_tokens")?.as_u64()?;
    let output = usage.get("output_tokens")?.as_u64()?;
    let detail = |outer: &str, inner: &str| {
        usage
            .get(outer)
            .and_then(Value::as_object)
            .and_then(|d| d.get(inner))
            .and_then(Value::as_u64)
            .unwrap_or(0)
    };
    let reasoning = detail("output_tokens_details", "reasoning_tokens");
    Some(Usage {
        input_tokens: input,
        output_tokens: output.saturating_sub(reasoning),
        thought_tokens: reasoning,
        cached_input_tokens: detail("input_tokens_details", "cached_tokens"),
        cache_write_input_tokens: None,
    })
}

fn str_field<'a>(map: &'a Map<String, Value>, key: &str) -> Option<&'a str> {
    map.get(key).and_then(Value::as_str)
}

fn restore_reasoning(output: Vec<Value>, completed: &BTreeMap<i64, Value>) -> Vec<Value> {
    output
        .into_iter()
        .enumerate()
        .map(|(index, mut item)| {
            let done = completed.get(&(index as i64)).and_then(Value::as_object);
            if let (Value::Object(map), Some(done)) = (&mut item, done)
                && str_field(map, "type") == Some("reasoning")
                && str_field(done, "type") == Some("reasoning")
                && map.get("id") == done.get("id")
                && !map.get("encrypted_content").is_some_and(truthy)
                && let Some(encrypted) = done.get("encrypted_content").filter(|v| truthy(v))
            {
                map.insert("encrypted_content".into(), encrypted.clone());
            }
            item
        })
        .collect()
}

fn truthy(value: &Value) -> bool {
    !matches!(value, Value::Null | Value::Bool(false))
        && value.as_str() != Some("")
        && value.as_array().is_none_or(|a| !a.is_empty())
        && value.as_object().is_none_or(|o| !o.is_empty())
}

fn output_text(items: &[Value]) -> String {
    let mut text = String::new();
    for item in items.iter().filter_map(Value::as_object) {
        if str_field(item, "type") != Some("message") {
            continue;
        }
        let Some(contents) = item.get("content").and_then(Value::as_array) else {
            continue;
        };
        for content in contents.iter().filter_map(Value::as_object) {
            match str_field(content, "type") {
                Some("output_text") => text.push_str(str_field(content, "text").unwrap_or("")),
                Some("refusal") => text.push_str(str_field(content, "refusal").unwrap_or("")),
                _ => {}
            }
        }
    }
    text
}

fn tool_call(item: &Map<String, Value>) -> Result<ToolCall, ProviderError> {
    if let Some(status) = item.get("status")
        && status.as_str() != Some("completed")
    {
        return Err(ProviderError::Stream(
            "Responses returned an incomplete function call",
        ));
    }
    let invalid = || ProviderError::Stream("Responses returned an invalid function call");
    let call_id = str_field(item, "call_id")
        .filter(|v| !v.is_empty())
        .ok_or_else(invalid)?;
    let name = str_field(item, "name")
        .filter(|v| !v.is_empty())
        .ok_or_else(invalid)?;
    let arguments = str_field(item, "arguments").ok_or_else(invalid)?;
    let not_object = || ProviderError::Stream("Responses function arguments must be a JSON object");
    let parsed: &RawValue = serde_json::from_str(arguments).map_err(|_| not_object())?;
    if !is_object(parsed.get().as_bytes()) {
        return Err(not_object());
    }
    Ok(ToolCall {
        call_id: call_id.to_owned(),
        name: name.to_owned(),
        arguments: parsed.get().as_bytes().to_vec(),
    })
}

impl ResponsesState {
    fn terminal(
        &mut self,
        kind: &str,
        response: Option<&RawValue>,
        out: &mut Vec<Delta>,
    ) -> Result<Summary, ProviderError> {
        let response: Map<String, Value> = response
            .and_then(|r| serde_json::from_str(r.get()).ok())
            .unwrap_or_default();
        let status = str_field(&response, "status")
            .filter(|s| !s.is_empty())
            .map(str::to_owned)
            .unwrap_or_else(|| kind.rsplit('.').next().unwrap_or(kind).to_owned());
        let usage = usage(response.get("usage"));
        let model = str_field(&response, "model").map(str::to_owned);
        if kind != "response.completed" || status != "completed" {
            return Ok(Summary {
                finish_reason: Some(status),
                response_model: model,
                usage,
                complete: false,
                ..Summary::default()
            });
        }
        let output = match response.get("output") {
            None | Some(Value::Null) => std::mem::take(&mut self.items).into_values().collect(),
            Some(Value::Array(items)) => restore_reasoning(items.clone(), &self.items),
            Some(_) => return Err(ProviderError::Stream("Responses returned a stream error")),
        };
        let mut calls = Vec::new();
        for item in output.iter().filter_map(Value::as_object) {
            if str_field(item, "type") == Some("function_call") {
                calls.push(tool_call(item)?);
            }
        }
        let confirmed = output_text(&output);
        if !confirmed.is_empty() && !confirmed.starts_with(&self.published) {
            return Err(ProviderError::Stream(
                "Responses terminal text differs from streamed text",
            ));
        }
        if confirmed.len() > self.published.len() {
            out.push(Delta::text(&confirmed[self.published.len()..]));
        }
        let replay = (!output.is_empty()).then(|| {
            serde_json::to_vec(&serde_json::json!({ "output": output })).unwrap_or_default()
        });
        Ok(Summary {
            finish_reason: Some(if calls.is_empty() {
                status
            } else {
                "tool_calls".to_owned()
            }),
            response_model: model,
            usage,
            cost_usd: None,
            complete: true,
            tool_calls: calls,
            replay,
            continuation_token: None,
        })
    }
}

impl DialectState for ResponsesState {
    fn on_event(
        &mut self,
        event: Option<&str>,
        data: &[u8],
        out: &mut Vec<Delta>,
    ) -> Result<Flow, ProviderError> {
        if data == b"[DONE]" {
            return Ok(Flow::Terminal);
        }
        let parsed: Event<'_> = serde_json::from_slice(data)
            .map_err(|_| ProviderError::Stream("Responses returned a stream error"))?;
        let kind_owned = raw_str(parsed.kind);
        let kind = kind_owned.as_deref().or(event).unwrap_or("");
        match kind {
            "response.output_text.delta" | "response.refusal.delta" => {
                if let Some(delta) = raw_str(parsed.delta).filter(|d| !d.is_empty()) {
                    self.published.push_str(&delta);
                    out.push(Delta::text(delta));
                }
            }
            "response.reasoning_summary_text.delta" => {
                if let Some(delta) = raw_str(parsed.delta).filter(|d| !d.is_empty()) {
                    out.push(Delta::thought(delta));
                }
            }
            "response.output_item.done" => {
                let index = parsed
                    .output_index
                    .and_then(|i| serde_json::from_str::<i64>(i.get()).ok())
                    .ok_or(ProviderError::Stream("Responses returned a stream error"))?;
                let item = parsed
                    .item
                    .and_then(|i| serde_json::from_str::<Value>(i.get()).ok())
                    .unwrap_or(Value::Null);
                self.items.insert(index, item);
            }
            "error" => return Err(ProviderError::Stream("Responses returned a stream error")),
            "response.completed" | "response.failed" | "response.incomplete" => {
                let kind = kind.to_owned();
                self.summary = Some(self.terminal(&kind, parsed.response, out)?);
                return Ok(Flow::Terminal);
            }
            _ => {}
        }
        Ok(Flow::Continue)
    }

    fn finish(self: Box<Self>) -> Result<Summary, ProviderError> {
        self.summary.ok_or(ProviderError::Stream(
            "Responses stream ended without a terminal event",
        ))
    }
}

#[cfg(test)]
mod tests {
    use super::super::Dialect;
    use super::super::test_support::{replay_json, run_data, texts};
    use super::*;

    fn run(frames: &[&str]) -> (Vec<Delta>, Result<Summary, ProviderError>) {
        run_data(Dialect::Responses, None, frames)
    }

    #[test]
    fn text_reasoning_and_function_call_round_trip() {
        let (deltas, summary) = run(&[
            r#"{"type":"response.reasoning_summary_text.delta","delta":"plan"}"#,
            r#"{"type":"response.output_item.done","output_index":0,"item":{"type":"reasoning","id":"rs_1","encrypted_content":"enc"}}"#,
            r#"{"type":"response.output_text.delta","delta":"Hel"}"#,
            r#"{"type":"response.output_text.delta","delta":"lo"}"#,
            r#"{"type":"response.completed","response":{"status":"completed","model":"gpt-5","usage":{"input_tokens":10,"output_tokens":6,"output_tokens_details":{"reasoning_tokens":2},"input_tokens_details":{"cached_tokens":3}},"output":[{"type":"reasoning","id":"rs_1"},{"type":"message","content":[{"type":"output_text","text":"Hello"}]},{"type":"function_call","call_id":"c1","name":"f","arguments":"{\"a\":1}","status":"completed"}]}}"#,
        ]);
        assert_eq!(deltas[0], Delta::thought("plan"));
        assert_eq!(texts(&deltas[1..]), vec!["Hel", "lo"]);
        let summary = summary.unwrap();
        assert!(summary.complete);
        assert_eq!(summary.finish_reason.as_deref(), Some("tool_calls"));
        assert_eq!(summary.tool_calls[0].arguments, br#"{"a":1}"#);
        assert_eq!(summary.usage.unwrap().output_tokens, 4);
        assert_eq!(summary.usage.unwrap().cached_input_tokens, 3);
        assert_eq!(
            replay_json(&summary)["output"][0]["encrypted_content"],
            "enc"
        );
    }

    #[test]
    fn terminal_output_absent_uses_done_items() {
        let (_, summary) = run(&[
            r#"{"type":"response.output_item.done","output_index":1,"item":{"type":"message","content":[]}}"#,
            r#"{"type":"response.output_item.done","output_index":0,"item":{"type":"reasoning","id":"r"}}"#,
            r#"{"type":"response.completed","response":{"status":"completed"}}"#,
        ]);
        let replay = replay_json(&summary.unwrap());
        assert_eq!(replay["output"][0]["type"], "reasoning");
        assert_eq!(replay["output"][1]["type"], "message");
    }

    #[test]
    fn terminal_suffix_is_emitted_once() {
        let (deltas, summary) = run(&[
            r#"{"type":"response.output_text.delta","delta":"He"}"#,
            r#"{"type":"response.completed","response":{"status":"completed","output":[{"type":"message","content":[{"type":"output_text","text":"Hello"}]}]}}"#,
        ]);
        assert_eq!(texts(&deltas), vec!["He", "llo"]);
        assert_eq!(summary.unwrap().finish_reason.as_deref(), Some("completed"));
    }

    #[test]
    fn failure_messages_and_incomplete_status() {
        let (_, summary) = run(&[
            r#"{"type":"response.output_text.delta","delta":"Hx"}"#,
            r#"{"type":"response.completed","response":{"status":"completed","output":[{"type":"message","content":[{"type":"output_text","text":"Hello"}]}]}}"#,
        ]);
        assert_eq!(
            summary.unwrap_err(),
            ProviderError::Stream("Responses terminal text differs from streamed text")
        );
        let (_, summary) = run(&[
            r#"{"type":"response.failed","response":{"usage":{"input_tokens":1,"output_tokens":0}}}"#,
        ]);
        let summary = summary.unwrap();
        assert!(!summary.complete);
        assert_eq!(summary.finish_reason.as_deref(), Some("failed"));
        assert!(summary.usage.is_some());
        let (_, summary) = run(&[
            r#"{"type":"response.completed","response":{"status":"completed","output":[{"type":"function_call","call_id":"c","name":"f","arguments":"{}","status":"in_progress"}]}}"#,
        ]);
        assert_eq!(
            summary.unwrap_err(),
            ProviderError::Stream("Responses returned an incomplete function call")
        );
        let (_, summary) = run(&[r#"{"type":"error","message":"x"}"#]);
        assert_eq!(
            summary.unwrap_err(),
            ProviderError::Stream("Responses returned a stream error")
        );
        let (_, summary) = run(&[r#"{"type":"response.output_text.delta","delta":"a"}"#]);
        assert_eq!(
            summary.unwrap_err(),
            ProviderError::Stream("Responses stream ended without a terminal event")
        );
        let (_, summary) = run(&["[DONE]"]);
        assert_eq!(
            summary.unwrap_err(),
            ProviderError::Stream("Responses stream ended without a terminal event")
        );
        let (_, summary) = run(&[
            r#"{"type":"response.completed","response":{"status":"completed","output":[{"type":"function_call","call_id":"c","name":"f","arguments":"[1]"}]}}"#,
        ]);
        assert_eq!(
            summary.unwrap_err(),
            ProviderError::Stream("Responses function arguments must be a JSON object")
        );
    }
}
