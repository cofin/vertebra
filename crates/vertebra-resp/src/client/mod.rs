//! Core RESP client engine, cluster/sentinel routing, L1 tracking, Lua fallback,
//! streams, sorted sets, pipelines, and optional PyO3 argument/value helpers.

mod commands;
mod engine;
mod idle_watcher;
mod mux;
#[cfg(feature = "pyo3")]
pub mod py_helpers;
#[cfg(test)]
mod tests;

use std::sync::Arc;
use std::sync::atomic::AtomicBool;

use tokio::sync::OwnedSemaphorePermit;
use tokio::task::JoinHandle;

use crate::transport::RespConnection;

pub use commands::{
    build_hset_cmd, build_scan_cmd, build_script_exec_cmd, build_set_cmd, classify_generic_command,
};
pub use engine::RespEngine;
pub use mux::SharedResp3PubSubMux;
pub(crate) use mux::{PubSubSubKind, SharedListenerSink};

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub(crate) enum PoolRoute {
    Standalone,
    Endpoint {
        host: String,
        port: u16,
        is_replica: bool,
    },
}

/// Reply decoder tag for queued pipeline commands.
#[derive(Debug, Clone)]
pub enum PipelineDecoder {
    BoolOk,
    Int,
    BytesOrNone,
    HGetAllDict,
    IntList,
    StringOrBytes,
    GenericPy,
}

/// Queued command entry executed in a batch pipeline.
#[derive(Debug, Clone)]
pub struct QueuedCommand {
    pub args: Vec<Vec<u8>>,
    pub keys: Vec<Vec<u8>>,
    pub read_only: bool,
    pub decoder: PipelineDecoder,
}

pub(crate) struct CheckedOutConnection {
    pub(crate) conn: RespConnection,
    pub(crate) permit: OwnedSemaphorePermit,
}

pub(crate) struct Resp2RedirectHandle {
    pub(crate) client_id: u64,
    pub(crate) generation: u64,
    pub(crate) alive: Arc<AtomicBool>,
    pub(crate) task: JoinHandle<()>,
}
