use bruit_client::{
    book,
    market::Books,
    metrics::{Metrics, StageTiming},
};
use std::time::{Duration, Instant};

#[test]
fn stage_trace_pairs_events_sums_boundaries_and_reports_overflow() {
    let metrics = Metrics::default();
    metrics.enable_stage_trace(1);
    let mut books = Books::new(&["TEST/USD".into()], 10).unwrap();
    let mut view = books
        .apply(
            book::decode(include_bytes!("../../../fixtures/snapshot.json")).unwrap(),
            0,
            7,
        )
        .unwrap();
    let t0 = Instant::now();
    view.received_at = t0;
    view.stages = Some(StageTiming {
        frame_id: 3,
        decode_started: t0 + Duration::from_nanos(10),
        decoded: t0 + Duration::from_nanos(30),
        applied: t0 + Duration::from_nanos(60),
        publishing: t0 + Duration::from_nanos(100),
    });
    metrics
        .trace_dequeue(&view, t0 + Duration::from_nanos(150))
        .unwrap();
    assert!(
        metrics
            .trace_dequeue(&view, t0 + Duration::from_nanos(150))
            .is_err()
    );
    let samples = metrics.take_stage_trace().unwrap();
    let s = &samples[0];
    assert_eq!((s.generation, s.sequence, s.frame_id), (7, 1, 3));
    assert_eq!(
        (
            s.preparation_ns,
            s.decode_ns,
            s.book_view_ns,
            s.publish_preparation_ns,
            s.handoff_ns,
            s.total_ns
        ),
        (10, 20, 30, 40, 50, 150)
    );
    view.stages = None;
    assert!(metrics.trace_dequeue(&view, t0).is_ok());
}

#[test]
fn connection_latency_trace_is_bounded_and_reports_overflow() {
    use bruit_client::latency::{Sample, Trace};
    let trace = Trace::default();
    trace.enable(1);
    trace
        .push(Sample::Connected {
            generation: 1,
            elapsed_ns: 100,
        })
        .unwrap();
    assert!(
        trace
            .push(Sample::Connected {
                generation: 2,
                elapsed_ns: 200
            })
            .is_err()
    );
    assert_eq!(trace.take().unwrap().len(), 1);
}

#[cfg(any(target_os = "macos", target_os = "linux"))]
#[test]
fn self_resource_high_water_and_cpu_counters_are_monotonic() {
    let before = bruit_client::resources::snapshot().unwrap();
    let allocation = vec![1u8; 1024 * 1024];
    std::hint::black_box(&allocation);
    let after = bruit_client::resources::snapshot().unwrap();
    assert!(after.peak_rss_bytes > 0);
    assert!(after.peak_rss_bytes >= before.peak_rss_bytes);
    assert!(after.user_cpu_us >= before.user_cpu_us);
    assert!(after.system_cpu_us >= before.system_cpu_us);
}
