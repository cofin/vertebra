#[test]
fn closed_stream_ring_round_trip_and_overflow() {
    use vertebra_core::transport::ring_pair::{
        CLOSED_STREAM_RING_CAPACITY, RingPair, RingPairConfig,
    };

    let pair = RingPair::create(RingPairConfig::compact()).expect("ring pair");
    let mut drained = Vec::new();
    pair.drain_closed_streams(&mut drained);
    assert!(drained.is_empty());

    assert!(pair.push_closed_stream(7));
    assert!(pair.push_closed_stream(u64::MAX));
    assert!(pair.push_closed_stream(9));
    pair.drain_closed_streams(&mut drained);
    assert_eq!(drained, vec![7, u64::MAX, 9]);
    assert!(pair.closed_streams.is_empty());

    for id in 0..CLOSED_STREAM_RING_CAPACITY as u64 {
        assert!(pair.push_closed_stream(id), "push {id} must fit");
    }
    assert!(!pair.push_closed_stream(1_024_000));

    drained.clear();
    pair.drain_closed_streams(&mut drained);
    assert_eq!(drained.len(), CLOSED_STREAM_RING_CAPACITY);
    assert_eq!(drained.first(), Some(&0));
    assert_eq!(
        drained.last(),
        Some(&(CLOSED_STREAM_RING_CAPACITY as u64 - 1))
    );
    assert!(pair.push_closed_stream(1_024_000));
    drained.clear();
    pair.drain_closed_streams(&mut drained);
    assert_eq!(drained, vec![1_024_000]);
}

#[cfg(unix)]
#[test]
fn closed_stream_ring_is_shared_with_the_inherited_worker_view() {
    use vertebra_core::transport::ring_pair::{RingPair, RingPairConfig};

    let config = RingPairConfig::compact();
    let supervisor = RingPair::create(config.clone()).expect("ring pair");
    let fds = supervisor.fd_set();
    // SAFETY: every descriptor comes from `supervisor`, which stays alive for the test.
    let worker = unsafe {
        RingPair::from_inherited(
            config,
            fds.req_ring_fd,
            fds.resp_small_fd,
            fds.resp_medium_fd,
            fds.resp_large_fd,
            fds.resp_xlarge_fd,
            fds.req_notify_fd,
            fds.resp_notify_fd,
            #[cfg(not(target_os = "linux"))]
            fds.req_notify_write_fd,
            #[cfg(not(target_os = "linux"))]
            fds.resp_notify_write_fd,
        )
    }
    .expect("worker view");
    assert!(supervisor.push_closed_stream(41));
    let mut drained = Vec::new();
    worker.drain_closed_streams(&mut drained);
    assert_eq!(drained, vec![41]);
    std::mem::forget(worker);
}
