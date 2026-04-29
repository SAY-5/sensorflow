//! v1 tests: buffer enqueue/drain, flush by watermark, drop-on-full,
//! end-to-end ingest → sink.

use sensord::{Buffer, Ingest, MemSink, Reading};
use std::sync::Arc;

fn ingest_with(cap: usize, max_batch: usize, hwm: usize) -> (Ingest, Arc<MemSink>) {
    let buf = Buffer::with_capacity(cap);
    let sink = Arc::new(MemSink::new());
    let cfg = sensord::ingest::IngestConfig {
        max_batch,
        flush_high_watermark: hwm,
    };
    (Ingest::new(buf, sink.clone(), cfg), sink)
}

#[test]
fn pushes_and_flushes_one_batch() {
    let (ingest, sink) = ingest_with(1024, 100, 50);
    for i in 0..30 {
        assert!(ingest.push(Reading::new(0, 1000 + i as u64, i as f64)));
    }
    assert_eq!(ingest.buffered(), 30);
    assert_eq!(ingest.flush_once(), 30);
    assert_eq!(ingest.buffered(), 0);
    assert_eq!(sink.total_readings(), 30);
}

#[test]
fn tick_flushes_only_above_watermark() {
    let (ingest, sink) = ingest_with(1024, 100, 50);
    for i in 0..40 {
        ingest.push(Reading::new(0, 1000 + i as u64, i as f64));
    }
    // Below watermark — tick does nothing.
    assert_eq!(ingest.tick(), 0);
    assert_eq!(sink.total_readings(), 0);

    // Cross watermark.
    for i in 40..70 {
        ingest.push(Reading::new(0, 1000 + i as u64, i as f64));
    }
    let n = ingest.tick();
    assert!(n > 0, "expected flush above watermark, got {}", n);
    assert!(sink.total_readings() >= 50);
}

#[test]
fn drops_when_full_and_counts() {
    let (ingest, _) = ingest_with(10, 100, 100);
    for i in 0..15 {
        ingest.push(Reading::new(0, 1000 + i as u64, i as f64));
    }
    assert_eq!(ingest.buffered(), 10);
    assert_eq!(ingest.dropped(), 5);
}

#[test]
fn batches_split_correctly_when_max_batch_lt_buffered() {
    let (ingest, sink) = ingest_with(1024, 7, 100);
    for i in 0..20 {
        ingest.push(Reading::new(0, 1000 + i as u64, i as f64));
    }
    assert_eq!(ingest.flush_once(), 7);
    assert_eq!(ingest.flush_once(), 7);
    assert_eq!(ingest.flush_once(), 6);
    assert_eq!(ingest.flush_once(), 0);
    let batches = sink.snapshot();
    assert_eq!(batches.len(), 3);
    assert_eq!(batches[0].len(), 7);
    assert_eq!(batches[2].len(), 6);
}
