//! `bedrock_eventstream`: Amazon Bedrock ConverseStream over the AWS event-stream encoding.

use std::collections::BTreeMap;

use base64::Engine;
use base64::engine::general_purpose::STANDARD as BASE64;
use serde::Deserialize;
use serde_json::value::RawValue;
use serde_json::{Map, Value};

use super::{Delta, DialectState, Flow, ProviderError, Summary, ToolCall, Usage, raw_str};

const STREAM_ERROR: &str = "Bedrock returned a stream error";

fn error_code(name: &str) -> Option<u16> {
    Some(match name.to_ascii_lowercase().as_str() {
        "internalserverexception" => 500,
        "modelstreamerrorexception" => 502,
        "serviceunavailableexception" => 503,
        "throttlingexception" => 429,
        "validationexception" => 400,
        _ => return None,
    })
}

#[derive(Deserialize)]
struct BlockEvent<'a> {
    #[serde(rename = "contentBlockIndex")]
    index: Option<i64>,
    #[serde(borrow)]
    start: Option<&'a RawValue>,
    #[serde(borrow)]
    delta: Option<&'a RawValue>,
}

#[derive(Deserialize)]
struct BlockDelta<'a> {
    #[serde(borrow)]
    text: Option<&'a RawValue>,
    #[serde(borrow, rename = "toolUse")]
    tool_use: Option<&'a RawValue>,
    #[serde(borrow, rename = "reasoningContent")]
    reasoning: Option<&'a RawValue>,
}

#[derive(Deserialize)]
struct ReasoningDelta<'a> {
    #[serde(borrow)]
    text: Option<&'a RawValue>,
    #[serde(borrow)]
    signature: Option<&'a RawValue>,
    #[serde(borrow, rename = "redactedContent")]
    redacted: Option<&'a RawValue>,
}

#[derive(Default)]
struct Block {
    text: String,
    arguments: String,
    reasoning: String,
    has_reasoning: bool,
    redacted: Vec<u8>,
    has_redacted: bool,
    signature: Option<String>,
    tool: Option<Map<String, Value>>,
    finished: bool,
}

impl Block {
    fn build(&self) -> Result<(Value, Option<ToolCall>), ProviderError> {
        if let Some(tool) = &self.tool {
            let invalid = || ProviderError::Stream("Bedrock returned an invalid tool call");
            let arguments: Value = serde_json::from_str(&self.arguments).map_err(|_| invalid())?;
            let call_id = tool
                .get("toolUseId")
                .and_then(Value::as_str)
                .filter(|v| !v.is_empty());
            let name = tool
                .get("name")
                .and_then(Value::as_str)
                .filter(|v| !v.is_empty());
            let (Value::Object(_), Some(call_id), Some(name)) = (&arguments, call_id, name) else {
                return Err(invalid());
            };
            let call = ToolCall {
                call_id: call_id.to_owned(),
                name: name.to_owned(),
                arguments: serde_json::to_vec(&arguments).map_err(|_| invalid())?,
            };
            let mut part = tool.clone();
            part.insert("input".into(), arguments);
            return Ok((serde_json::json!({ "toolUse": part }), Some(call)));
        }
        if self.has_redacted {
            return Ok((
                serde_json::json!({"reasoningContent": {"redactedContent": BASE64.encode(&self.redacted)}}),
                None,
            ));
        }
        if self.has_reasoning || self.signature.is_some() {
            let signature = self.signature.as_deref().filter(|s| !s.is_empty()).ok_or(
                ProviderError::Stream("Bedrock returned an unsigned reasoning block"),
            )?;
            return Ok((
                serde_json::json!({"reasoningContent": {"reasoningText": {"text": self.reasoning, "signature": signature}}}),
                None,
            ));
        }
        Ok((serde_json::json!({ "text": self.text }), None))
    }
}

#[derive(Default)]
pub(super) struct BedrockState {
    blocks: BTreeMap<i64, Block>,
    stop_reason: Option<String>,
    usage: Option<Usage>,
}

fn usage(raw: Option<&RawValue>) -> Option<Usage> {
    let value: Map<String, Value> = serde_json::from_str(raw?.get()).ok()?;
    let usage = value.get("usage")?.as_object()?;
    Some(Usage {
        input_tokens: usage.get("inputTokens")?.as_u64()?,
        output_tokens: usage.get("outputTokens")?.as_u64()?,
        thought_tokens: 0,
        cached_input_tokens: usage
            .get("cacheReadInputTokens")
            .and_then(Value::as_u64)
            .unwrap_or(0),
        cache_write_input_tokens: usage.get("cacheWriteInputTokens").and_then(Value::as_u64),
    })
}

impl DialectState for BedrockState {
    fn on_event(
        &mut self,
        event: Option<&str>,
        data: &[u8],
        out: &mut Vec<Delta>,
    ) -> Result<Flow, ProviderError> {
        let name = event.unwrap_or("");
        if let Some(exception) = name.strip_prefix(":exception:") {
            return Err(match error_code(exception) {
                Some(status) => ProviderError::Status(status),
                None => ProviderError::Stream(STREAM_ERROR),
            });
        }
        if let Some(status) = error_code(name) {
            return Err(ProviderError::Status(status));
        }
        if self.stop_reason.is_some() && name != "metadata" {
            return Err(ProviderError::Stream(
                "Bedrock sent a generation event after the terminal stop",
            ));
        }
        let invalid = || ProviderError::Stream(STREAM_ERROR);
        if name.starts_with("contentBlock") {
            let value: BlockEvent<'_> = serde_json::from_slice(data).map_err(|_| invalid())?;
            let block = self
                .blocks
                .entry(value.index.ok_or_else(invalid)?)
                .or_default();
            if block.finished {
                return Err(ProviderError::Stream(
                    "Bedrock sent a content event after closing the block",
                ));
            }
            match name {
                "contentBlockStart" => {
                    let start: Map<String, Value> = value
                        .start
                        .and_then(|s| serde_json::from_str(s.get()).ok())
                        .unwrap_or_default();
                    block.tool = match start.get("toolUse") {
                        Some(Value::Object(tool)) => Some(tool.clone()),
                        _ => None,
                    };
                }
                "contentBlockDelta" => {
                    let delta: BlockDelta<'_> = value
                        .delta
                        .and_then(|d| serde_json::from_str(d.get()).ok())
                        .ok_or_else(invalid)?;
                    if let Some(text) = raw_str(delta.text) {
                        block.text.push_str(&text);
                        if !text.is_empty() {
                            out.push(Delta::text(text));
                        }
                        return Ok(Flow::Continue);
                    }
                    if let Some(tool) = delta.tool_use {
                        let tool: Map<String, Value> =
                            serde_json::from_str(tool.get()).map_err(|_| invalid())?;
                        match tool.get("input") {
                            Some(Value::String(input)) => block.arguments.push_str(input),
                            _ => return Err(invalid()),
                        }
                    }
                    if let Some(reasoning) = delta.reasoning {
                        let reasoning: ReasoningDelta<'_> =
                            serde_json::from_str(reasoning.get()).map_err(|_| invalid())?;
                        if let Some(text) = raw_str(reasoning.text) {
                            block.reasoning.push_str(&text);
                            block.has_reasoning = true;
                        }
                        if let Some(signature) = raw_str(reasoning.signature) {
                            block.signature = Some(signature.into_owned());
                        }
                        if let Some(redacted) = raw_str(reasoning.redacted) {
                            let bytes =
                                BASE64.decode(redacted.as_bytes()).map_err(|_| invalid())?;
                            block.redacted.extend_from_slice(&bytes);
                            block.has_redacted = true;
                        }
                    }
                }
                "contentBlockStop" => block.finished = true,
                _ => {}
            }
            return Ok(Flow::Continue);
        }
        match name {
            "messageStop" => {
                let value: Map<String, Value> =
                    serde_json::from_slice(data).map_err(|_| invalid())?;
                self.stop_reason = Some(
                    value
                        .get("stopReason")
                        .and_then(Value::as_str)
                        .ok_or_else(invalid)?
                        .to_owned(),
                );
            }
            "metadata" => {
                let raw: &RawValue = serde_json::from_slice(data).map_err(|_| invalid())?;
                self.usage = usage(Some(raw));
                return Ok(Flow::Terminal);
            }
            _ => {}
        }
        Ok(Flow::Continue)
    }

    fn finish(self: Box<Self>) -> Result<Summary, ProviderError> {
        let complete = matches!(
            self.stop_reason.as_deref(),
            Some("end_turn" | "stop_sequence" | "tool_use")
        ) && self.blocks.values().all(|b| b.finished);
        if !complete {
            return Ok(Summary {
                finish_reason: self.stop_reason,
                usage: self.usage,
                complete: false,
                ..Summary::default()
            });
        }
        let mut content = Vec::with_capacity(self.blocks.len());
        let mut tool_calls = Vec::new();
        for block in self.blocks.values() {
            let (part, call) = block.build()?;
            content.push(part);
            tool_calls.extend(call);
        }
        if (self.stop_reason.as_deref() == Some("tool_use")) != !tool_calls.is_empty() {
            return Err(ProviderError::Stream(
                "Bedrock tool calls did not match the terminal stop reason",
            ));
        }
        Ok(Summary {
            finish_reason: self.stop_reason,
            response_model: None,
            usage: self.usage,
            cost_usd: None,
            complete: true,
            tool_calls,
            replay: Some(
                serde_json::to_vec(&serde_json::json!({ "content": content })).unwrap_or_default(),
            ),
            continuation_token: None,
        })
    }

    fn reads_error_body(&self) -> bool {
        true
    }

    fn error_status(&self, _status: u16, headers: &[(String, String)], body: &[u8]) -> Option<u16> {
        let from_header = headers
            .iter()
            .find(|(name, _)| name == "x-amzn-errortype")
            .and_then(|(_, value)| value.split(':').next())
            .and_then(error_code);
        from_header.or_else(|| {
            let body: Map<String, Value> = serde_json::from_slice(body).ok()?;
            let kind = body.get("__type")?.as_str()?;
            error_code(kind.rsplit('#').next().unwrap_or(kind))
        })
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use tokio::runtime::Handle;

    use super::super::{Dialect, ProviderStreamHandle, ProviderStreamOptions};
    use super::*;
    use crate::outbound::testing::{Step, chunk, chunked_head, event_message, last_chunk, serve};
    use crate::outbound::{OutboundClient, OutboundClientConfig, OutboundRequest};

    fn run(events: &[(&str, &str)]) -> (Vec<Delta>, Result<Summary, ProviderError>) {
        super::super::test_support::run_events(
            Dialect::BedrockEventStream,
            None,
            &events
                .iter()
                .map(|(n, d)| (Some(*n), *d))
                .collect::<Vec<_>>(),
        )
    }

    #[test]
    fn text_reasoning_and_tool_use_round_trip() {
        let (deltas, summary) = run(&[
            ("messageStart", r#"{"role":"assistant"}"#),
            (
                "contentBlockDelta",
                r#"{"contentBlockIndex":0,"delta":{"reasoningContent":{"text":"think"}}}"#,
            ),
            (
                "contentBlockDelta",
                r#"{"contentBlockIndex":0,"delta":{"reasoningContent":{"signature":"sig"}}}"#,
            ),
            ("contentBlockStop", r#"{"contentBlockIndex":0}"#),
            (
                "contentBlockDelta",
                r#"{"contentBlockIndex":1,"delta":{"text":"Hi"}}"#,
            ),
            ("contentBlockStop", r#"{"contentBlockIndex":1}"#),
            (
                "contentBlockStart",
                r#"{"contentBlockIndex":2,"start":{"toolUse":{"toolUseId":"t1","name":"f"}}}"#,
            ),
            (
                "contentBlockDelta",
                r#"{"contentBlockIndex":2,"delta":{"toolUse":{"input":"{\"a\":"}}}"#,
            ),
            (
                "contentBlockDelta",
                r#"{"contentBlockIndex":2,"delta":{"toolUse":{"input":"1}"}}}"#,
            ),
            ("contentBlockStop", r#"{"contentBlockIndex":2}"#),
            ("messageStop", r#"{"stopReason":"tool_use"}"#),
            (
                "metadata",
                r#"{"usage":{"inputTokens":5,"outputTokens":3,"cacheReadInputTokens":1}}"#,
            ),
        ]);
        assert_eq!(deltas, vec![Delta::text("Hi")]);
        let summary = summary.unwrap();
        assert!(summary.complete);
        assert_eq!(summary.tool_calls[0].call_id, "t1");
        assert_eq!(summary.usage.unwrap().cached_input_tokens, 1);
        let replay: Value = serde_json::from_slice(summary.replay.as_deref().unwrap()).unwrap();
        assert_eq!(
            replay["content"][0]["reasoningContent"]["reasoningText"]["signature"],
            "sig"
        );
        assert_eq!(replay["content"][2]["toolUse"]["input"]["a"], 1);
    }

    #[test]
    fn redacted_content_chunks_are_rejoined() {
        let a = BASE64.encode(b"abc");
        let b = BASE64.encode(b"def");
        let first = format!(
            r#"{{"contentBlockIndex":0,"delta":{{"reasoningContent":{{"redactedContent":"{a}"}}}}}}"#
        );
        let second = format!(
            r#"{{"contentBlockIndex":0,"delta":{{"reasoningContent":{{"redactedContent":"{b}"}}}}}}"#
        );
        let (_, summary) = run(&[
            ("contentBlockDelta", &first),
            ("contentBlockDelta", &second),
            ("contentBlockStop", r#"{"contentBlockIndex":0}"#),
            ("messageStop", r#"{"stopReason":"end_turn"}"#),
        ]);
        let replay: Value =
            serde_json::from_slice(summary.unwrap().replay.as_deref().unwrap()).unwrap();
        assert_eq!(
            replay["content"][0]["reasoningContent"]["redactedContent"],
            BASE64.encode(b"abcdef")
        );
    }

    #[test]
    fn errors() {
        let (_, s) = run(&[(":exception:throttlingException", r#"{"message":"slow"}"#)]);
        assert_eq!(s.unwrap_err(), ProviderError::Status(429));
        let (_, s) = run(&[(":exception:accessDeniedException", "{}")]);
        assert_eq!(s.unwrap_err(), ProviderError::Stream(STREAM_ERROR));
        let (_, s) = run(&[
            ("messageStop", r#"{"stopReason":"end_turn"}"#),
            (
                "contentBlockDelta",
                r#"{"contentBlockIndex":0,"delta":{"text":"x"}}"#,
            ),
        ]);
        assert_eq!(
            s.unwrap_err(),
            ProviderError::Stream("Bedrock sent a generation event after the terminal stop")
        );
        let (_, s) = run(&[
            ("contentBlockStop", r#"{"contentBlockIndex":0}"#),
            (
                "contentBlockDelta",
                r#"{"contentBlockIndex":0,"delta":{"toolUse":{"input":"{}"}}}"#,
            ),
        ]);
        assert_eq!(
            s.unwrap_err(),
            ProviderError::Stream("Bedrock sent a content event after closing the block")
        );
        let (_, s) = run(&[
            (
                "contentBlockDelta",
                r#"{"contentBlockIndex":0,"delta":{"reasoningContent":{"text":"x"}}}"#,
            ),
            ("contentBlockStop", r#"{"contentBlockIndex":0}"#),
            ("messageStop", r#"{"stopReason":"end_turn"}"#),
        ]);
        assert_eq!(
            s.unwrap_err(),
            ProviderError::Stream("Bedrock returned an unsigned reasoning block")
        );
        let (_, s) = run(&[
            (
                "contentBlockDelta",
                r#"{"contentBlockIndex":0,"delta":{"text":"x"}}"#,
            ),
            ("messageStop", r#"{"stopReason":"end_turn"}"#),
        ]);
        assert!(!s.unwrap().complete);
    }

    #[test]
    fn missing_metadata_still_terminates() {
        let (_, s) = run(&[
            (
                "contentBlockDelta",
                r#"{"contentBlockIndex":0,"delta":{"text":"x"}}"#,
            ),
            ("contentBlockStop", r#"{"contentBlockIndex":0}"#),
            ("messageStop", r#"{"stopReason":"end_turn"}"#),
        ]);
        let summary = s.unwrap();
        assert!(summary.complete);
        assert!(summary.usage.is_none());
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn http_error_type_header_maps_status_and_stream_decodes() {
        let server = serve(vec![
            Step::Respond(b"HTTP/1.1 400 Bad\r\nx-amzn-errortype: ThrottlingException:http://x\r\ncontent-length: 2\r\n\r\n{}".to_vec()),
            Step::Respond(chunked_head(200, "application/vnd.amazon.eventstream")),
            Step::Write(chunk(&[
                event_message("contentBlockDelta", br#"{"contentBlockIndex":0,"delta":{"text":"Hi"}}"#),
                event_message("contentBlockStop", br#"{"contentBlockIndex":0}"#),
                event_message("messageStop", br#"{"stopReason":"end_turn"}"#),
            ].concat()[..])),
            Step::Write(chunk(&event_message("metadata", br#"{"usage":{"inputTokens":1,"outputTokens":1}}"#))),
            Step::Write(last_chunk()),
        ])
        .await;
        let client = OutboundClient::new(OutboundClientConfig {
            trust_env: false,
            ..OutboundClientConfig::default()
        })
        .unwrap();
        let open = || {
            ProviderStreamHandle::start(
                Arc::clone(&client),
                OutboundRequest::new(http::Method::POST, server.url("/model/m/converse-stream")),
                ProviderStreamOptions {
                    dialect: Dialect::BedrockEventStream,
                    variant: None,
                    max_frame_bytes: 1 << 20,
                    max_buffered_bytes: 1 << 20,
                },
                &Handle::current(),
            )
        };
        let first = open();
        let batch = first.wait().await;
        assert_eq!(
            batch.outcome.unwrap().unwrap_err(),
            ProviderError::Status(429)
        );
        let second = open();
        let mut deltas = Vec::new();
        let summary = loop {
            let mut batch = second.wait().await;
            deltas.append(&mut batch.deltas);
            if let Some(outcome) = batch.outcome {
                break outcome;
            }
        };
        assert!(summary.unwrap().complete);
        assert_eq!(deltas.len(), 1);
    }
}
