//! Sensor reading record. The on-wire format is a single JSON object;
//! we keep the struct flat (no nested data) because the analyzer treats
//! each field as a column for time-series aggregation.

use serde::{Deserialize, Serialize};

pub type SensorId = u32;

#[derive(Debug, Clone, Copy, PartialEq, Serialize, Deserialize)]
pub struct Reading {
    /// Sensor that produced this reading.
    pub sensor_id: SensorId,
    /// Unix epoch milliseconds. Producers are responsible for clock
    /// skew correction — we do NOT rewrite timestamps in the daemon.
    pub ts_ms: u64,
    /// Primary measurement (temperature °C, voltage V, etc).
    pub value: f64,
    /// Optional secondary channel (humidity, current, etc). NaN is
    /// treated as "absent" by the analyzer.
    #[serde(default = "f64_nan")]
    pub aux: f64,
}

fn f64_nan() -> f64 {
    f64::NAN
}

impl Reading {
    pub fn new(sensor_id: SensorId, ts_ms: u64, value: f64) -> Self {
        Reading {
            sensor_id,
            ts_ms,
            value,
            aux: f64::NAN,
        }
    }
}
