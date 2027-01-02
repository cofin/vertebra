use super::HttpResponse;
use crate::batcher::{PendingRequest, PendingResponse};
use crate::body::ResponseBody;
use crate::dispatcher::{BridgeCorrelation, DispatchBackend, ShmDispatcher, ShmTargetError};
use crate::routing::ZPAGES_HANDLER_ID;
use crate::server::ServerState;
use crate::zpages::{
    WorkerZPageOutcome, ZPAGES_REQUEST_TIMEOUT, ZPagesRequest, json_response,
    merge_shm_zpages_responses,
};
use bytes::Bytes;
use http::StatusCode;
use http::uri::PathAndQuery;
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::oneshot;

fn build_zpage_pending(path: &'static str) -> (PendingRequest, oneshot::Receiver<PendingResponse>) {
    let (tx, rx) = oneshot::channel();
    let pending = PendingRequest {
        handler_id: ZPAGES_HANDLER_ID,
        method_tag: 0,
        http_version_tag: 1,
        flags: vertebra_core::protocol::flags::NONE,
        path_and_query: PathAndQuery::from_static(path),
        headers_mp: Bytes::new(),
        body: Bytes::new(),
        path_params: Bytes::new(),
        peer_addr: None,
        custom_method: Bytes::new(),
        reply: tx,
    };
    (pending, rx)
}

enum CancelTarget<'a> {
    Bridge(&'a BridgeCorrelation),
    Shm(&'a ShmDispatcher),
}

/// Cancels an in-flight correlation on drop unless disarmed after its reply arrives.
pub(crate) struct CorrelationCancelGuard<'a> {
    target: CancelTarget<'a>,
    cid: Option<u64>,
}

impl<'a> CorrelationCancelGuard<'a> {
    pub(crate) fn bridge(corr: &'a BridgeCorrelation, cid: u64) -> Self {
        Self {
            target: CancelTarget::Bridge(corr),
            cid: Some(cid),
        }
    }

    pub(crate) fn shm(shm: &'a ShmDispatcher, cid: u64) -> Self {
        Self {
            target: CancelTarget::Shm(shm),
            cid: Some(cid),
        }
    }

    pub(crate) fn disarm(&mut self) {
        self.cid = None;
    }
}

impl Drop for CorrelationCancelGuard<'_> {
    fn drop(&mut self) {
        if let Some(cid) = self.cid.take() {
            match self.target {
                CancelTarget::Bridge(corr) => {
                    let _ = corr.cancel_correlation(cid);
                }
                CancelTarget::Shm(shm) => {
                    let _ = shm.cancel_correlation(cid);
                }
            }
        }
    }
}

pub(super) async fn handle_zpages_request(
    zreq: ZPagesRequest,
    state: &Arc<ServerState>,
) -> HttpResponse {
    handle_zpages_request_with_timeout(zreq, state, ZPAGES_REQUEST_TIMEOUT).await
}

pub(super) async fn handle_zpages_request_with_timeout(
    zreq: ZPagesRequest,
    state: &Arc<ServerState>,
    timeout: Duration,
) -> HttpResponse {
    match state.dispatcher.backend() {
        DispatchBackend::Bridge(corr) => {
            if let Some(id) = zreq.target_worker
                && id > 0
            {
                let body = format!(
                    "{{\"error\":\"worker_not_found\",\"worker_id\":{id},\"worker_count\":1}}"
                );
                return json_response(StatusCode::NOT_FOUND, Bytes::from(body), zreq.is_head)
                    .map(ResponseBody::Full);
            }
            let (pending, reply_rx) = build_zpage_pending(zreq.path);
            let Some(cid) = corr.dispatch_single(pending) else {
                return json_response(
                    StatusCode::SERVICE_UNAVAILABLE,
                    Bytes::from_static(b"{\"error\":\"zpages_unavailable\"}"),
                    zreq.is_head,
                )
                .map(ResponseBody::Full);
            };
            let mut guard = CorrelationCancelGuard::bridge(corr, cid);
            match tokio::time::timeout(timeout, reply_rx).await {
                Ok(Ok(resp)) => {
                    guard.disarm();
                    let status = StatusCode::from_u16(resp.status)
                        .unwrap_or(StatusCode::INTERNAL_SERVER_ERROR);
                    json_response(status, resp.body, zreq.is_head).map(ResponseBody::Full)
                }
                Ok(Err(_)) => json_response(
                    StatusCode::SERVICE_UNAVAILABLE,
                    Bytes::from_static(b"{\"error\":\"zpages_unavailable\"}"),
                    zreq.is_head,
                )
                .map(ResponseBody::Full),
                Err(_) => json_response(
                    StatusCode::GATEWAY_TIMEOUT,
                    Bytes::from_static(b"{\"error\":\"zpages_timeout\"}"),
                    zreq.is_head,
                )
                .map(ResponseBody::Full),
            }
        }
        DispatchBackend::Direct(_) => {
            if let Some(id) = zreq.target_worker
                && id > 0
            {
                let body = format!(
                    "{{\"error\":\"worker_not_found\",\"worker_id\":{id},\"worker_count\":1}}"
                );
                return json_response(StatusCode::NOT_FOUND, Bytes::from(body), zreq.is_head)
                    .map(ResponseBody::Full);
            }
            let (pending, reply_rx) = build_zpage_pending(zreq.path);
            let mut reqs = vec![pending];
            if state.dispatcher.dispatch_requests(&mut reqs) == 0 {
                return json_response(
                    StatusCode::SERVICE_UNAVAILABLE,
                    Bytes::from_static(b"{\"error\":\"zpages_unavailable\"}"),
                    zreq.is_head,
                )
                .map(ResponseBody::Full);
            }
            match tokio::time::timeout(timeout, reply_rx).await {
                Ok(Ok(resp)) => {
                    let status = StatusCode::from_u16(resp.status)
                        .unwrap_or(StatusCode::INTERNAL_SERVER_ERROR);
                    json_response(status, resp.body, zreq.is_head).map(ResponseBody::Full)
                }
                Ok(Err(_)) => json_response(
                    StatusCode::SERVICE_UNAVAILABLE,
                    Bytes::from_static(b"{\"error\":\"zpages_unavailable\"}"),
                    zreq.is_head,
                )
                .map(ResponseBody::Full),
                Err(_) => json_response(
                    StatusCode::GATEWAY_TIMEOUT,
                    Bytes::from_static(b"{\"error\":\"zpages_timeout\"}"),
                    zreq.is_head,
                )
                .map(ResponseBody::Full),
            }
        }
        DispatchBackend::Shm(shm) => {
            if let Some(worker_id) = zreq.target_worker {
                let (pending, reply_rx) = build_zpage_pending(zreq.path);
                let cid = match shm.dispatch_to_worker(worker_id, pending) {
                    Ok(cid) => cid,
                    Err(ShmTargetError::NotFound) => {
                        let body = format!(
                            "{{\"error\":\"worker_not_found\",\"worker_id\":{worker_id},\"worker_count\":{}}}",
                            shm.worker_count()
                        );
                        return json_response(
                            StatusCode::NOT_FOUND,
                            Bytes::from(body),
                            zreq.is_head,
                        )
                        .map(ResponseBody::Full);
                    }
                    Err(ShmTargetError::Unhealthy) => {
                        let body =
                            format!("{{\"error\":\"worker_unhealthy\",\"worker_id\":{worker_id}}}");
                        return json_response(
                            StatusCode::SERVICE_UNAVAILABLE,
                            Bytes::from(body),
                            zreq.is_head,
                        )
                        .map(ResponseBody::Full);
                    }
                    Err(
                        ShmTargetError::RingFull
                        | ShmTargetError::CorrelationFull
                        | ShmTargetError::SendFailed,
                    ) => {
                        let body = format!(
                            "{{\"error\":\"worker_unavailable\",\"worker_id\":{worker_id}}}"
                        );
                        return json_response(
                            StatusCode::SERVICE_UNAVAILABLE,
                            Bytes::from(body),
                            zreq.is_head,
                        )
                        .map(ResponseBody::Full);
                    }
                };
                let mut guard = CorrelationCancelGuard::shm(shm, cid);
                return match tokio::time::timeout(timeout, reply_rx).await {
                    Ok(Ok(resp)) => {
                        guard.disarm();
                        let status = StatusCode::from_u16(resp.status)
                            .unwrap_or(StatusCode::INTERNAL_SERVER_ERROR);
                        json_response(status, resp.body, zreq.is_head).map(ResponseBody::Full)
                    }
                    Ok(Err(_)) => {
                        let body = format!(
                            "{{\"error\":\"worker_unavailable\",\"worker_id\":{worker_id}}}"
                        );
                        json_response(
                            StatusCode::SERVICE_UNAVAILABLE,
                            Bytes::from(body),
                            zreq.is_head,
                        )
                        .map(ResponseBody::Full)
                    }
                    Err(_) => {
                        let body =
                            format!("{{\"error\":\"zpages_timeout\",\"worker_id\":{worker_id}}}");
                        json_response(StatusCode::GATEWAY_TIMEOUT, Bytes::from(body), zreq.is_head)
                            .map(ResponseBody::Full)
                    }
                };
            }

            let healthy_ids = shm.healthy_worker_ids();
            if healthy_ids.is_empty() {
                return json_response(
                    StatusCode::SERVICE_UNAVAILABLE,
                    Bytes::from_static(b"{\"error\":\"no_healthy_workers\"}"),
                    zreq.is_head,
                )
                .map(ResponseBody::Full);
            }

            let futs = healthy_ids.into_iter().map(|worker_id| {
                let (pending, reply_rx) = build_zpage_pending(zreq.path);
                let guard_res = shm
                    .dispatch_to_worker(worker_id, pending)
                    .map(|cid| CorrelationCancelGuard::shm(shm, cid));
                async move {
                    let mut guard = match guard_res {
                        Ok(guard) => guard,
                        Err(ShmTargetError::NotFound) => {
                            return WorkerZPageOutcome::Error {
                                worker_id,
                                message: "worker_not_found".to_string(),
                            };
                        }
                        Err(ShmTargetError::Unhealthy) => {
                            return WorkerZPageOutcome::Error {
                                worker_id,
                                message: "worker_unhealthy".to_string(),
                            };
                        }
                        Err(
                            ShmTargetError::RingFull
                            | ShmTargetError::CorrelationFull
                            | ShmTargetError::SendFailed,
                        ) => {
                            return WorkerZPageOutcome::Error {
                                worker_id,
                                message: "worker_unavailable".to_string(),
                            };
                        }
                    };
                    match tokio::time::timeout(timeout, reply_rx).await {
                        Ok(Ok(resp)) => {
                            guard.disarm();
                            if resp.status != StatusCode::OK.as_u16() {
                                return WorkerZPageOutcome::Error {
                                    worker_id,
                                    message: format!("worker_status_{}", resp.status),
                                };
                            }
                            match serde_json::from_slice::<serde_json::Value>(&resp.body) {
                                Ok(payload) => WorkerZPageOutcome::Ok { worker_id, payload },
                                Err(_) => WorkerZPageOutcome::Error {
                                    worker_id,
                                    message: "invalid_json".to_string(),
                                },
                            }
                        }
                        Ok(Err(_)) => WorkerZPageOutcome::Error {
                            worker_id,
                            message: "worker_unavailable".to_string(),
                        },
                        Err(_) => WorkerZPageOutcome::Timeout { worker_id },
                    }
                }
            });

            let outcomes = futures_util::future::join_all(futs).await;
            let (status, body) = merge_shm_zpages_responses(zreq.path, outcomes);
            json_response(status, body, zreq.is_head).map(ResponseBody::Full)
        }
    }
}
