//! Bounded in-memory ring buffer for readings. Producers `push` until
//! the buffer is full, then they receive `BufferFull` and the caller
//! decides whether to drop, block, or shed.
//!
//! Drop-on-full is the default in the daemon: we'd rather lose a
//! reading than back-pressure into the producer's HTTP handler and
//! cause head-of-line blocking on the public socket.

use crate::reading::Reading;
use std::sync::Arc;

use parking_lot::Mutex;

#[derive(Debug)]
pub enum BufferError {
    Full,
}

#[derive(Clone, Default)]
pub struct Buffer {
    inner: Arc<Mutex<RingInner>>,
}

#[derive(Default)]
struct RingInner {
    data: Vec<Reading>,
    capacity: usize,
    /// Cumulative dropped count. Exposed via metrics.
    dropped: u64,
}

impl Buffer {
    pub fn with_capacity(capacity: usize) -> Self {
        Buffer {
            inner: Arc::new(Mutex::new(RingInner {
                data: Vec::with_capacity(capacity),
                capacity,
                dropped: 0,
            })),
        }
    }

    pub fn push(&self, r: Reading) -> Result<(), BufferError> {
        let mut g = self.inner.lock();
        if g.data.len() >= g.capacity {
            g.dropped += 1;
            return Err(BufferError::Full);
        }
        g.data.push(r);
        Ok(())
    }

    /// Remove and return up to `max_batch` readings.
    pub fn drain(&self, max_batch: usize) -> Vec<Reading> {
        let mut g = self.inner.lock();
        let n = g.data.len().min(max_batch);
        if n == 0 {
            return Vec::new();
        }
        g.data.drain(..n).collect()
    }

    pub fn len(&self) -> usize {
        self.inner.lock().data.len()
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    pub fn dropped(&self) -> u64 {
        self.inner.lock().dropped
    }
}
