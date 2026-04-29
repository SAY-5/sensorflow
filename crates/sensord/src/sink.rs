//! Sink abstraction. The production sink is Kafka; for tests we ship a
//! `MemSink` that captures every batch in a `Vec` so assertions can run
//! without a broker. The Kafka sink is a thin wrapper; details live in
//! a downstream binary so the lib stays Kafka-free.

use crate::reading::Reading;
use parking_lot::Mutex;
use std::sync::Arc;

pub trait Sink: Send + Sync {
    /// Ship a batch. Returns the number of readings successfully
    /// written. Errors are logged at the call site; the daemon never
    /// retries inside the sink — that's the broker's job.
    fn write(&self, batch: &[Reading]) -> std::io::Result<usize>;
}

#[derive(Default, Clone)]
pub struct MemSink {
    pub batches: Arc<Mutex<Vec<Vec<Reading>>>>,
}

impl MemSink {
    pub fn new() -> Self {
        MemSink::default()
    }

    pub fn total_readings(&self) -> usize {
        self.batches.lock().iter().map(|b| b.len()).sum()
    }

    pub fn snapshot(&self) -> Vec<Vec<Reading>> {
        self.batches.lock().clone()
    }
}

impl Sink for MemSink {
    fn write(&self, batch: &[Reading]) -> std::io::Result<usize> {
        self.batches.lock().push(batch.to_vec());
        Ok(batch.len())
    }
}
