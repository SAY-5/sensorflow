//! Standalone sensord daemon (smoke binary). For dev only — production
//! builds use the library wired into a Kafka producer.
//!
//! Usage: sensord  -- generate 1k synthetic readings and print the
//! batched JSON-line export.

use sensord::{Buffer, Ingest, MemSink, Reading};
use std::sync::Arc;

fn main() {
    let buf = Buffer::with_capacity(8192);
    let sink = Arc::new(MemSink::new());
    let ingest = Ingest::new(buf, sink.clone(), Default::default());

    for i in 0..1000 {
        let r = Reading::new(
            (i % 8) as u32,
            1_700_000_000_000 + i as u64,
            21.5 + (i as f64).sin(),
        );
        ingest.push(r);
    }
    let written = ingest.flush_once();
    eprintln!("wrote {written} readings; buffered={}", ingest.buffered());
    for batch in sink.snapshot() {
        for r in batch {
            println!("{}", serde_json::to_string(&r).unwrap());
        }
    }
}
