//! Publish cost of the ingress SSE hub for scoped and public topics.
//!
//! Each sample applies one event while subscriber tasks drain their streams on
//! the runtime's worker threads.
//!
//! Run with:
//!   cd src/rs && cargo bench --package vertebra-http --bench sse_hub

use std::time::Duration;

use bytes::Bytes;
use criterion::{BenchmarkId, Criterion, Throughput, criterion_group, criterion_main};
use vertebra_core::sse_control::{AttachRequest, TopicOp, TopicOpKind};
use vertebra_http::sse::{AttachOutcome, SseEvent, SseHub, SseHubConfig};

const PAYLOADS: [(&str, usize); 2] = [("200B", 200), ("20KiB", 20 * 1024)];

fn scoped_hub(runtime: &tokio::runtime::Runtime, topic: &str, subscribers: usize) -> SseHub {
    let _guard = runtime.enter();
    let hub = SseHub::with_config(SseHubConfig {
        heartbeat_interval: Duration::from_secs(3600),
        subscriber_queue: 4096,
        ..SseHubConfig::default()
    });
    for _ in 0..subscribers {
        let AttachOutcome::Stream(mut rx) = hub.attach(AttachRequest::new(topic)) else {
            panic!("attach failed");
        };
        runtime.spawn(async move { while rx.recv().await.is_some() {} });
    }
    hub
}

fn bench_scoped(c: &mut Criterion) {
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(4)
        .enable_all()
        .build()
        .unwrap();
    let mut group = c.benchmark_group("sse_hub");
    group.throughput(Throughput::Elements(1));
    for subscribers in [1usize, 100] {
        let hub = scoped_hub(&runtime, "bench", subscribers);
        for (label, size) in PAYLOADS {
            let data = Bytes::from(vec![b'x'; size]);
            group.bench_with_input(
                BenchmarkId::new(format!("scoped_publish_{subscribers}_subscriber"), label),
                &data,
                |b, data| {
                    b.iter(|| {
                        let mut op = TopicOp::new(TopicOpKind::Event, "bench");
                        op.assign_id = true;
                        hub.apply(op, data.clone());
                    });
                },
            );
        }
    }
    let _guard = runtime.enter();
    let public = SseHub::new(256, Duration::from_secs(3600));
    let response = public
        .try_subscribe_response_with_guard("bench", None, None)
        .expect("subscribe");
    runtime.spawn(async move {
        use http_body_util::BodyExt;
        let mut body = response.into_body();
        while body.frame().await.is_some() {}
    });
    for (label, size) in PAYLOADS {
        let data = "x".repeat(size);
        group.bench_with_input(
            BenchmarkId::new("public_publish_1_subscriber", label),
            &data,
            |b, data| b.iter(|| public.publish("bench", SseEvent::new(data.clone()))),
        );
    }
    group.finish();
}

criterion_group!(benches, bench_scoped);
criterion_main!(benches);
