use super::HttpResponse;
use super::intercepts::{error_response, rejection_response};
use crate::backpressure::BackpressureController;
use crate::body::ResponseBody;
use crate::pubsub::is_private_topic;
use crate::server::ServerState;
use crate::ws_mount::{
    WebSocketHandshakeDecision, WsConfig, WsIncoming, WsOutgoing, build_h2_handshake_response,
    build_handshake_response, negotiate_subprotocol, run_ws_connection, validate_origin,
};
use bytes::Bytes;
use http::{StatusCode, header};
use hyper::upgrade::OnUpgrade;
use hyper_util::rt::TokioIo;
use std::sync::Arc;
use tokio_tungstenite::WebSocketStream;
use tokio_tungstenite::tungstenite::protocol::Role;
use tracing::debug;

pub(super) struct ResolvedWsMount<'a> {
    topic: &'a str,
    allowed_origins: &'a [String],
    supported_subprotocols: &'a [String],
    config: &'a WsConfig,
}

/// Return `true` when a raw or percent-encoded request topic names the private namespace.
pub(super) fn names_private_topic(topic: &str) -> bool {
    is_private_topic(topic)
        || topic
            .get(..3)
            .is_some_and(|escape| escape.eq_ignore_ascii_case("%00"))
}

pub(super) fn is_blocked_ws_mount_path(req_path: &str, state: &ServerState) -> bool {
    if let Some(topic) = req_path.strip_prefix("/__vertebra/ws/")
        && !topic.is_empty()
    {
        return !state.config.enable_public_realtime || names_private_topic(topic);
    }
    state
        .ws_mounts
        .iter()
        .any(|mount| mount.match_topic(req_path).is_some_and(names_private_topic))
}

pub(super) fn match_ws_mount<'a>(
    req_path: &'a str,
    state: &'a ServerState,
) -> Option<ResolvedWsMount<'a>> {
    if state.config.enable_public_realtime
        && let Some(topic) = req_path.strip_prefix("/__vertebra/ws/")
        && !topic.is_empty()
    {
        if names_private_topic(topic) {
            return None;
        }
        return Some(ResolvedWsMount {
            topic,
            allowed_origins: &state.ws_allowed_origins,
            supported_subprotocols: &state.ws_supported_subprotocols,
            config: &state.ws_config,
        });
    }
    for mount in &state.ws_mounts {
        if let Some(topic) = mount.match_topic(req_path) {
            if names_private_topic(topic) {
                return None;
            }
            return Some(ResolvedWsMount {
                topic,
                allowed_origins: &mount.allowed_origins,
                supported_subprotocols: &mount.supported_subprotocols,
                config: &mount.config,
            });
        }
    }
    None
}

fn payload_to_ws_outgoing(payload: Bytes) -> WsOutgoing {
    match std::str::from_utf8(&payload) {
        Ok(text) => WsOutgoing::Text(text.to_owned()),
        Err(_) => WsOutgoing::Binary(payload.to_vec()),
    }
}

pub(super) async fn handle_ws_upgrade(
    parts: &http::request::Parts,
    on_upgrade: Option<OnUpgrade>,
    ws_mount: ResolvedWsMount<'_>,
    is_h2_connect: bool,
    bp: Option<&Arc<BackpressureController>>,
    state: &Arc<ServerState>,
) -> HttpResponse {
    let req_path = vertebra_core::router::collapse_repeated_slashes(parts.uri.path());
    let _handshake_permit = if let Some(controller) = bp {
        match controller.try_acquire_for_path(req_path.as_ref()).await {
            Ok(permit) => Some(permit),
            Err(reason) => return rejection_response(reason, bp),
        }
    } else {
        None
    };
    let stream_guard = if let Some(controller) = bp {
        match controller.acquire_stream() {
            Ok(guard) => Some(guard),
            Err(reason) => return rejection_response(reason, bp),
        }
    } else {
        None
    };

    let allowed_refs: Vec<&str> = ws_mount
        .allowed_origins
        .iter()
        .map(String::as_str)
        .collect();
    if !validate_origin(&parts.headers, &allowed_refs) {
        return build_handshake_response(
            "",
            false,
            WebSocketHandshakeDecision::Reject {
                status: StatusCode::FORBIDDEN.as_u16(),
                headers: vec![(
                    "content-type".to_string(),
                    "text/plain; charset=utf-8".to_string(),
                )],
                body: Bytes::from_static(b"Origin not allowed"),
            },
        )
        .map(ResponseBody::Full);
    }

    let subprotocol_refs: Vec<&str> = ws_mount
        .supported_subprotocols
        .iter()
        .map(String::as_str)
        .collect();
    let subprotocol = negotiate_subprotocol(&parts.headers, &subprotocol_refs);
    let sec_key = if is_h2_connect {
        ""
    } else {
        match parts
            .headers
            .get(header::SEC_WEBSOCKET_KEY)
            .and_then(|v| v.to_str().ok())
        {
            Some(key) if !key.is_empty() => key,
            _ => return error_response(StatusCode::BAD_REQUEST, "Missing Sec-WebSocket-Key"),
        }
    };
    let Some(on_upgrade) = on_upgrade else {
        return error_response(
            StatusCode::UPGRADE_REQUIRED,
            "WebSocket upgrade requires HTTP/1.1 or HTTP/2 connection",
        );
    };

    let last_event_id = parts
        .headers
        .get("last-event-id")
        .and_then(|v| v.to_str().ok())
        .and_then(|raw| raw.trim().parse::<u64>().ok());
    let topic_owned = ws_mount.topic.to_owned();
    let req_path_owned = req_path.into_owned();
    let ws_config = ws_mount.config.clone();
    let broker = Arc::clone(&state.pubsub_broker);
    let Some((replayed, mut envelope_rx)) =
        broker.try_subscribe_with_replay(&topic_owned, last_event_id)
    else {
        return error_response(
            StatusCode::SERVICE_UNAVAILABLE,
            "Pub/Sub topic capacity exhausted",
        );
    };
    let is_pattern = topic_owned.contains('*');
    let mut pattern_rx = if is_pattern {
        let Some(rx) = broker.try_subscribe_pattern(&topic_owned) else {
            return error_response(
                StatusCode::SERVICE_UNAVAILABLE,
                "Pub/Sub pattern capacity exhausted",
            );
        };
        Some(rx)
    } else {
        None
    };

    let accept = WebSocketHandshakeDecision::Accept {
        subprotocol: subprotocol.clone(),
        headers: Vec::new(),
    };
    let resp = if is_h2_connect {
        build_h2_handshake_response(accept)
    } else {
        build_handshake_response(sec_key, false, accept)
    }
    .map(ResponseBody::Full);

    let registry = Arc::clone(&state.ws_registry);
    tokio::spawn(async move {
        let _stream_guard = stream_guard;
        let upgraded = match on_upgrade.await {
            Ok(upgraded) => upgraded,
            Err(err) => {
                debug!(path = %req_path_owned, error = %err, "websocket upgrade failed");
                return;
            }
        };
        let ws_stream = WebSocketStream::from_raw_socket(
            TokioIo::new(upgraded),
            Role::Server,
            Some(ws_config.to_tungstenite_config()),
        )
        .await;

        let (incoming_tx, mut incoming_rx) = tokio::sync::mpsc::channel::<WsIncoming>(64);
        let (outgoing_tx, outgoing_rx) = tokio::sync::mpsc::channel::<WsOutgoing>(64);

        let forward_topic = topic_owned.clone();
        let forward_broker = Arc::clone(&broker);
        let forward_task = tokio::spawn(async move {
            for env in replayed {
                if outgoing_tx
                    .send(payload_to_ws_outgoing(env.payload))
                    .await
                    .is_err()
                {
                    return;
                }
            }
            loop {
                tokio::select! {
                    recv = envelope_rx.recv() => {
                        match recv {
                            Ok(env) => {
                                if outgoing_tx
                                    .send(payload_to_ws_outgoing(env.payload))
                                    .await
                                    .is_err()
                                {
                                    break;
                                }
                            }
                            Err(tokio::sync::broadcast::error::RecvError::Lagged(skipped)) => {
                                debug!(skipped, topic = %forward_topic, "websocket pubsub subscriber lagged");
                            }
                            Err(tokio::sync::broadcast::error::RecvError::Closed) => break,
                        }
                    }
                    pat_recv = async {
                        match pattern_rx.as_mut() {
                            Some(rx) => rx.recv().await,
                            None => std::future::pending().await,
                        }
                    } => {
                        match pat_recv {
                            Ok(payload) => {
                                if outgoing_tx
                                    .send(payload_to_ws_outgoing(payload))
                                    .await
                                    .is_err()
                                {
                                    break;
                                }
                            }
                            Err(tokio::sync::broadcast::error::RecvError::Lagged(skipped)) => {
                                debug!(skipped, pattern = %forward_topic, "websocket pattern subscriber lagged");
                            }
                            Err(tokio::sync::broadcast::error::RecvError::Closed) => break,
                        }
                    }
                    inc = incoming_rx.recv() => {
                        match inc {
                            Some(WsIncoming::Text(text)) => {
                                forward_broker.pubsub_publish(
                                    &forward_topic,
                                    Bytes::from(text.into_bytes()),
                                    None,
                                );
                            }
                            Some(WsIncoming::Binary(data)) => {
                                forward_broker.pubsub_publish(
                                    &forward_topic,
                                    Bytes::from(data),
                                    None,
                                );
                            }
                            Some(WsIncoming::Close(_, _)) | None => break,
                        }
                    }
                }
            }
        });

        run_ws_connection(
            ws_stream,
            req_path_owned,
            subprotocol,
            ws_config,
            registry,
            incoming_tx,
            outgoing_rx,
        )
        .await;

        forward_task.abort();
        let _ = forward_task.await;
        if is_pattern {
            broker.prune_empty_patterns();
        }
    });

    resp
}
