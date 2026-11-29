//! Provider stream driver: one reader task, a bounded delta queue, and cancellation.

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};

use tokio::runtime::Handle;
use tokio::sync::Notify;
use tokio::task::AbortHandle;

use super::{Delta, Dialect, DialectState, Flow, Framing, ProviderError, Summary};
use crate::outbound::client::{OutboundClient, OutboundError, OutboundRequest};
use crate::outbound::eventstream::EventStreamDecoder;
use crate::outbound::lines::{FrameError, LineSplitter, SseDecoder};

const ERROR_BODY_LIMIT: usize = 64 * 1024;

/// Options for one provider stream.
#[derive(Clone, Debug)]
pub struct ProviderStreamOptions {
    pub dialect: Dialect,
    pub variant: Option<String>,
    pub max_frame_bytes: usize,
    pub max_buffered_bytes: usize,
}

/// Every delta ready at one wake, plus the outcome once the stream ends.
#[derive(Debug, Default)]
pub struct Batch {
    pub deltas: Vec<Delta>,
    pub first: bool,
    pub outcome: Option<Result<Summary, ProviderError>>,
}

#[derive(Default)]
struct Queue {
    deltas: Vec<Delta>,
    buffered: usize,
    first_pending: bool,
    outcome: Option<Result<Summary, ProviderError>>,
    delivered: bool,
}

struct Shared {
    state: Mutex<Queue>,
    ready: Notify,
    drained: Notify,
    closed: AtomicBool,
}

impl Shared {
    fn lock(&self) -> std::sync::MutexGuard<'_, Queue> {
        self.state.lock().unwrap_or_else(|e| e.into_inner())
    }
}

/// Deltas and the first-chunk flag the reader decoded but has not yet queued.
#[derive(Default)]
struct Pending {
    deltas: Vec<Delta>,
    first: bool,
}

impl Pending {
    fn is_empty(&self) -> bool {
        !self.first && self.deltas.is_empty()
    }

    /// Move every pending delta and the first-chunk flag into `queue`.
    fn publish(&mut self, queue: &mut Queue) {
        queue.first_pending |= std::mem::take(&mut self.first);
        queue.buffered += self.deltas.iter().map(|d| d.text.len()).sum::<usize>();
        if queue.deltas.is_empty() {
            std::mem::swap(&mut queue.deltas, &mut self.deltas);
        } else {
            queue.deltas.append(&mut self.deltas);
        }
    }
}

/// Handle to a running provider stream. Dropping it aborts the reader.
pub struct ProviderStreamHandle {
    shared: Arc<Shared>,
    abort: AbortHandle,
}

enum Framer {
    Sse(SseDecoder),
    Ndjson(LineSplitter),
    EventStream(EventStreamDecoder),
}

impl Framer {
    fn new(framing: Framing, max_frame_bytes: usize) -> Self {
        match framing {
            Framing::Sse => Self::Sse(SseDecoder::new(max_frame_bytes)),
            Framing::Ndjson => Self::Ndjson(LineSplitter::new(max_frame_bytes)),
            Framing::EventStream => Self::EventStream(EventStreamDecoder::new(max_frame_bytes)),
        }
    }

    /// Feed one chunk; returns `true` once the dialect reports a terminal event.
    fn feed(
        &mut self,
        chunk: &[u8],
        state: &mut dyn DialectState,
        out: &mut Vec<Delta>,
    ) -> Result<bool, ProviderError> {
        let mut terminal = false;
        let mut failure: Option<ProviderError> = None;
        let mut dispatch = |event: Option<&str>, data: &[u8]| -> Result<(), FrameError> {
            if terminal {
                return Ok(());
            }
            match state.on_event(event, data, out) {
                Ok(Flow::Continue) => Ok(()),
                Ok(Flow::Terminal) => {
                    terminal = true;
                    Ok(())
                }
                Err(err) => {
                    failure = Some(err);
                    Err(FrameError::Truncated)
                }
            }
        };
        let result = match self {
            Self::Sse(decoder) => decoder.feed(chunk, &mut dispatch),
            Self::Ndjson(lines) => lines.feed(chunk, &mut |line| {
                if line.iter().all(u8::is_ascii_whitespace) {
                    return Ok(());
                }
                dispatch(None, line)
            }),
            Self::EventStream(decoder) => decoder.feed(chunk, &mut |message| {
                if message.message_type == "event" {
                    dispatch(Some(message.event_type), message.payload)
                } else {
                    let name = format!(":exception:{}", message.exception_type);
                    dispatch(Some(&name), message.payload)
                }
            }),
        };
        if let Some(err) = failure {
            return Err(err);
        }
        result?;
        Ok(terminal)
    }

    /// Flush framing state at the end of the body.
    fn finish(
        &mut self,
        state: &mut dyn DialectState,
        out: &mut Vec<Delta>,
    ) -> Result<bool, ProviderError> {
        match self {
            Self::Sse(_) => Ok(false),
            Self::EventStream(decoder) => {
                decoder.finish()?;
                Ok(false)
            }
            Self::Ndjson(lines) => {
                let mut terminal = false;
                let mut failure = None;
                lines.finish(&mut |line| {
                    if line.iter().all(u8::is_ascii_whitespace) {
                        return Ok(());
                    }
                    match state.on_event(None, line, out) {
                        Ok(flow) => {
                            terminal = flow == Flow::Terminal;
                            Ok(())
                        }
                        Err(err) => {
                            failure = Some(err);
                            Err(FrameError::Truncated)
                        }
                    }
                })?;
                match failure {
                    Some(err) => Err(err),
                    None => Ok(terminal),
                }
            }
        }
    }
}

/// Read the response into the shared queue until the stream ends.
///
/// Deltas decoded from the final chunk stay in `pending` so the caller queues them in
/// the same critical section as the outcome; a consumer that wakes on them then sees
/// the outcome in the same batch.
async fn drive(
    client: Arc<OutboundClient>,
    request: OutboundRequest,
    options: ProviderStreamOptions,
    shared: &Shared,
    pending: &mut Pending,
) -> Result<Summary, ProviderError> {
    let mut state = options.dialect.state(options.variant.as_deref())?;
    let mut response = client.open(request).await?;
    if !(200..300).contains(&response.status) {
        let mut status = response.status;
        if state.reads_error_body() {
            let mut body = Vec::new();
            while body.len() < ERROR_BODY_LIMIT {
                match response.chunk().await {
                    Ok(Some(chunk)) => body.extend_from_slice(&chunk),
                    _ => break,
                }
            }
            body.truncate(ERROR_BODY_LIMIT);
            if let Some(mapped) = state.error_status(status, &response.headers, &body) {
                status = mapped;
            }
        }
        return Err(ProviderError::Status(status));
    }
    let mut framer = Framer::new(options.dialect.framing(), options.max_frame_bytes);
    let mut started = false;
    loop {
        loop {
            if shared.lock().buffered < options.max_buffered_bytes {
                break;
            }
            shared.drained.notified().await;
        }
        let Some(chunk) = response.chunk().await? else {
            break;
        };
        if chunk.is_empty() {
            continue;
        }
        let terminal = framer.feed(&chunk, state.as_mut(), &mut pending.deltas)?;
        if !started {
            pending.first = true;
            started = true;
        }
        if terminal {
            return state.finish();
        }
        if !pending.is_empty() {
            pending.publish(&mut shared.lock());
            shared.ready.notify_one();
        }
    }
    framer.finish(state.as_mut(), &mut pending.deltas)?;
    state.finish()
}

impl ProviderStreamHandle {
    /// Start the reader task for `request` on `runtime`.
    pub fn start(
        client: Arc<OutboundClient>,
        request: OutboundRequest,
        options: ProviderStreamOptions,
        runtime: &Handle,
    ) -> Self {
        let shared = Arc::new(Shared {
            state: Mutex::new(Queue::default()),
            ready: Notify::new(),
            drained: Notify::new(),
            closed: AtomicBool::new(false),
        });
        let reader = Arc::clone(&shared);
        let task = runtime.spawn(async move {
            let mut pending = Pending::default();
            let outcome = drive(client, request, options, &reader, &mut pending).await;
            let mut queue = reader.lock();
            if queue.outcome.is_none() && !queue.delivered {
                pending.publish(&mut queue);
                queue.outcome = Some(outcome);
            }
            drop(queue);
            reader.ready.notify_one();
        });
        Self {
            shared,
            abort: task.abort_handle(),
        }
    }

    /// Take every queued delta and the outcome if one is ready.
    pub fn try_take(&self) -> Option<Batch> {
        let mut queue = self.shared.lock();
        if queue.delivered {
            return Some(Batch {
                outcome: Some(Err(ProviderError::Stream("Provider stream is finished"))),
                ..Batch::default()
            });
        }
        if queue.deltas.is_empty() && !queue.first_pending && queue.outcome.is_none() {
            return None;
        }
        let outcome = if queue.deltas.is_empty() || matches!(queue.outcome, Some(Ok(_))) {
            queue.outcome.take()
        } else {
            None
        };
        queue.delivered = outcome.is_some();
        let batch = Batch {
            deltas: std::mem::take(&mut queue.deltas),
            first: std::mem::take(&mut queue.first_pending),
            outcome,
        };
        queue.buffered = 0;
        drop(queue);
        self.shared.drained.notify_one();
        Some(batch)
    }

    /// Wait for the next batch.
    pub async fn wait(&self) -> Batch {
        loop {
            if let Some(batch) = self.try_take() {
                return batch;
            }
            self.shared.ready.notified().await;
        }
    }

    /// Whether [`close`](Self::close) was called.
    pub fn is_closed(&self) -> bool {
        self.shared.closed.load(Ordering::Acquire)
    }

    /// Abort the reader, drop the response, and release its permit.
    pub fn close(&self) {
        if self.shared.closed.swap(true, Ordering::AcqRel) {
            return;
        }
        self.abort.abort();
        let mut queue = self.shared.lock();
        if queue.outcome.is_none() && !queue.delivered {
            queue.outcome = Some(Err(ProviderError::Transport(OutboundError::Closed)));
        }
        drop(queue);
        self.shared.ready.notify_one();
    }
}

impl Drop for ProviderStreamHandle {
    fn drop(&mut self) {
        self.abort.abort();
    }
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::Ordering;
    use std::time::Duration;

    use super::*;
    use crate::outbound::client::{OutboundClientConfig, TimeoutPhase};
    use crate::outbound::testing::{Step, chunk, chunked_head, last_chunk, serve};

    fn client(config: OutboundClientConfig) -> Arc<OutboundClient> {
        OutboundClient::new(OutboundClientConfig {
            trust_env: false,
            ..config
        })
        .unwrap()
    }

    fn start(client: &Arc<OutboundClient>, url: String, buffered: usize) -> ProviderStreamHandle {
        ProviderStreamHandle::start(
            Arc::clone(client),
            OutboundRequest::new(http::Method::POST, url),
            ProviderStreamOptions {
                dialect: Dialect::OllamaNdjson,
                variant: None,
                max_frame_bytes: 128,
                max_buffered_bytes: buffered,
            },
            &Handle::current(),
        )
    }

    fn line(text: &str) -> String {
        format!("{{\"model\":\"m\",\"message\":{{\"content\":\"{text}\"}}}}\n")
    }

    const DONE: &str =
        "{\"done\":true,\"done_reason\":\"stop\",\"prompt_eval_count\":3,\"eval_count\":2}\n";

    async fn drain(handle: &ProviderStreamHandle) -> (Vec<Batch>, Result<Summary, ProviderError>) {
        let mut batches = Vec::new();
        loop {
            let mut batch = handle.wait().await;
            if let Some(outcome) = batch.outcome.take() {
                batches.push(batch);
                return (batches, outcome);
            }
            batches.push(batch);
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn stream_delivers_all_ready_deltas_in_one_batch() {
        let body: String = (0..50).map(|i| line(&format!("t{i}"))).collect::<String>() + DONE;
        let server = serve(vec![
            Step::Respond(chunked_head(200, "application/x-ndjson")),
            Step::Write(chunk(body.as_bytes())),
            Step::Write(last_chunk()),
        ])
        .await;
        let client = client(OutboundClientConfig::default());
        let handle = ProviderStreamHandle::start(
            Arc::clone(&client),
            OutboundRequest::new(http::Method::POST, server.url("/api/chat")),
            ProviderStreamOptions {
                dialect: Dialect::OllamaNdjson,
                variant: None,
                max_frame_bytes: 1 << 20,
                max_buffered_bytes: 1 << 20,
            },
            &Handle::current(),
        );
        let (batches, outcome) = drain(&handle).await;
        assert_eq!(batches.len(), 1);
        assert_eq!(batches[0].deltas.len(), 50);
        assert!(batches[0].first);
        assert!(outcome.unwrap().complete);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn stream_paced_lines_arrive_one_batch_each_and_first_flag_is_set_once() {
        let server = serve(vec![
            Step::Respond(chunked_head(200, "application/x-ndjson")),
            Step::Write(chunk(line("a").as_bytes())),
            Step::Sleep(Duration::from_millis(60)),
            Step::Write(chunk(line("b").as_bytes())),
            Step::Sleep(Duration::from_millis(60)),
            Step::Write(chunk(DONE.as_bytes())),
            Step::Write(last_chunk()),
        ])
        .await;
        let client = client(OutboundClientConfig::default());
        let handle = start(&client, server.url("/"), 1 << 20);
        let (batches, outcome) = drain(&handle).await;
        assert!(outcome.is_ok());
        let firsts = batches.iter().filter(|b| b.first).count();
        assert_eq!(firsts, 1);
        assert!(batches[0].first);
        let with_text: Vec<_> = batches.iter().filter(|b| !b.deltas.is_empty()).collect();
        assert_eq!(with_text.len(), 2);
        let after = handle.wait().await;
        assert_eq!(
            after.outcome.unwrap().unwrap_err(),
            ProviderError::Stream("Provider stream is finished")
        );
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn status_error_skips_body() {
        let server = serve(vec![Step::Respond(
            b"HTTP/1.1 429 Too Many\r\ncontent-length: 7\r\n\r\nprivate".to_vec(),
        )])
        .await;
        let client = client(OutboundClientConfig::default());
        let handle = start(&client, server.url("/"), 1024);
        let (_, outcome) = drain(&handle).await;
        assert_eq!(outcome.unwrap_err(), ProviderError::Status(429));
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn connect_error_is_transport() {
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let port = listener.local_addr().unwrap().port();
        drop(listener);
        let client = client(OutboundClientConfig::default());
        let handle = start(&client, format!("http://127.0.0.1:{port}/"), 1024);
        let (_, outcome) = drain(&handle).await;
        assert!(matches!(
            outcome,
            Err(ProviderError::Transport(OutboundError::Connect(_)))
        ));
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn read_timeout_is_transport_timeout() {
        let server = serve(vec![
            Step::Respond(chunked_head(200, "application/x-ndjson")),
            Step::Hold,
        ])
        .await;
        let client = client(OutboundClientConfig {
            read_timeout: Duration::from_millis(100),
            ..OutboundClientConfig::default()
        });
        let handle = start(&client, server.url("/"), 1024);
        let (_, outcome) = drain(&handle).await;
        assert_eq!(
            outcome.unwrap_err(),
            ProviderError::Transport(OutboundError::Timeout(TimeoutPhase::Read))
        );
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn oversize_line_is_frame_error() {
        let long = format!("{{\"message\":{{\"content\":\"{}\"}}}}\n", "x".repeat(200));
        let server = serve(vec![
            Step::Respond(chunked_head(200, "application/x-ndjson")),
            Step::Write(chunk(long.as_bytes())),
            Step::Hold,
        ])
        .await;
        let client = client(OutboundClientConfig::default());
        let handle = start(&client, server.url("/"), 1024);
        let (_, outcome) = drain(&handle).await;
        assert_eq!(
            outcome.unwrap_err(),
            ProviderError::Frame(FrameError::LineTooLarge)
        );
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn backpressure_pauses_reader() {
        let mut steps = vec![Step::Respond(chunked_head(200, "application/x-ndjson"))];
        for i in 0..20 {
            steps.push(Step::Write(chunk(line(&format!("{i:02}")).as_bytes())));
        }
        steps.push(Step::Write(chunk(DONE.as_bytes())));
        steps.push(Step::Write(last_chunk()));
        let server = serve(steps).await;
        let client = client(OutboundClientConfig::default());
        let depth = 4;
        let handle = start(&client, server.url("/"), depth);
        tokio::time::timeout(Duration::from_secs(5), async {
            while handle.shared.lock().buffered < depth {
                handle.shared.ready.notified().await;
            }
        })
        .await
        .expect("reader fills the queue to its depth");
        let first = handle.try_take().expect("batch");
        let queued: usize = first.deltas.iter().map(|d| d.text.len()).sum();
        assert!(queued <= depth, "{queued} bytes queued past depth {depth}");
        assert!(first.deltas.len() < 20);
        assert!(first.outcome.is_none());
        let (rest, outcome) = drain(&handle).await;
        let total: usize = first.deltas.len() + rest.iter().map(|b| b.deltas.len()).sum::<usize>();
        assert_eq!(total, 20);
        assert!(outcome.is_ok());
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn close_aborts_reader_and_server_sees_disconnect() {
        let server = serve(vec![
            Step::Respond(chunked_head(200, "application/x-ndjson")),
            Step::Write(chunk(line("a").as_bytes())),
            Step::Hold,
        ])
        .await;
        let client = client(OutboundClientConfig::default());
        let handle = start(&client, server.url("/"), 1024);
        let batch = handle.wait().await;
        assert_eq!(batch.deltas.len(), 1);
        handle.close();
        let after = handle.wait().await;
        assert_eq!(
            after.outcome.unwrap().unwrap_err(),
            ProviderError::Transport(OutboundError::Closed)
        );
        for _ in 0..50 {
            if server.disconnects.load(Ordering::SeqCst) == 1 {
                break;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        assert_eq!(server.disconnects.load(Ordering::SeqCst), 1);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn drop_handle_releases_permit() {
        let server = serve(vec![
            Step::Respond(chunked_head(200, "application/x-ndjson")),
            Step::Hold,
            Step::Respond(chunked_head(200, "application/x-ndjson")),
            Step::Write(chunk(DONE.as_bytes())),
            Step::Write(last_chunk()),
        ])
        .await;
        let client = client(OutboundClientConfig {
            max_connections: 1,
            pool_timeout: Duration::from_secs(2),
            ..OutboundClientConfig::default()
        });
        let handle = start(&client, server.url("/"), 1024);
        tokio::time::sleep(Duration::from_millis(100)).await;
        drop(handle);
        let second = start(&client, server.url("/"), 1024);
        let (_, outcome) = drain(&second).await;
        assert!(outcome.is_ok(), "{outcome:?}");
    }
}
