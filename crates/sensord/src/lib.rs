//! `sensord` is the Rust ingest daemon. It accepts sensor readings via
//! a typed `Reading` struct, buffers them in a bounded MPSC channel,
//! and dispatches batches to a pluggable `Sink` (Kafka in production,
//! in-memory `MemSink` for tests).
//!
//! The design goal is sub-millisecond enqueue latency at the producer
//! side; the batching + flush logic runs on a dedicated background
//! thread so producers never block on I/O. We use `crossbeam-channel`
//! for an MPMC bounded queue — measured at ~50 ns/enqueue on M-series.
//!
//! Versions:
//! - v1: HTTP/JSON intake + JSON-line file/memory sink + classical
//!   EWMA z-score anomaly detection in the Python analyzer.
//! - v2: live SSE pipeline (the analyzer streams anomaly events to
//!   subscribers as they're detected).
//! - v3: CUSUM-based drift detection; adaptive baselines that adjust
//!   when the underlying distribution shifts.

pub mod buffer;
pub mod ingest;
pub mod reading;
pub mod sink;

pub use buffer::Buffer;
pub use ingest::Ingest;
pub use reading::{Reading, SensorId};
pub use sink::{MemSink, Sink};
