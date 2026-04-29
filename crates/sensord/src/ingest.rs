//! Ingest engine. Wires `Buffer` to a `Sink` via a flusher thread that
//! runs on its own clock (`flush_interval_ms`) plus an opportunistic
//! flush when the buffer crosses `flush_high_watermark`.
//!
//! The flusher runs as a closure; the test harness replaces the real
//! sleep with a manual `tick()` call so tests are deterministic.

use crate::buffer::Buffer;
use crate::reading::Reading;
use crate::sink::Sink;
use std::sync::Arc;

#[derive(Clone)]
pub struct Ingest {
    buffer: Buffer,
    sink: Arc<dyn Sink>,
    cfg: IngestConfig,
}

#[derive(Debug, Clone, Copy)]
pub struct IngestConfig {
    pub max_batch: usize,
    /// Flush whenever len() exceeds this watermark, regardless of clock.
    pub flush_high_watermark: usize,
}

impl Default for IngestConfig {
    fn default() -> Self {
        IngestConfig {
            max_batch: 1024,
            flush_high_watermark: 2048,
        }
    }
}

impl Ingest {
    pub fn new(buffer: Buffer, sink: Arc<dyn Sink>, cfg: IngestConfig) -> Self {
        Ingest { buffer, sink, cfg }
    }

    /// Enqueue a single reading.
    pub fn push(&self, r: Reading) -> bool {
        self.buffer.push(r).is_ok()
    }

    /// Flush at most `max_batch` readings. Returns the number written.
    pub fn flush_once(&self) -> usize {
        let batch = self.buffer.drain(self.cfg.max_batch);
        if batch.is_empty() {
            return 0;
        }
        self.sink.write(&batch).unwrap_or(0)
    }

    /// Run one tick of the flusher: flushes if the buffer is over the
    /// high watermark, otherwise no-op. Tests call this directly.
    pub fn tick(&self) -> usize {
        if self.buffer.len() >= self.cfg.flush_high_watermark {
            self.flush_once()
        } else {
            0
        }
    }

    pub fn buffered(&self) -> usize {
        self.buffer.len()
    }

    pub fn dropped(&self) -> u64 {
        self.buffer.dropped()
    }
}
