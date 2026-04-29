# sensorflow

Real-time environmental sensor pipeline. Rust ingest daemon (`sensord`)
buffers and batches readings; a Python analyzer applies online
anomaly + drift detection and streams events to subscribers over SSE.

```
producers ──▶ sensord ──(JSON-line batches)──▶ analyzer ──▶ SSE / Postgres
            (ring-buffered,                  (EWMA z-score
             bounded, drop-on-full)            + CUSUM drift)
```

## Versions

| Version | Capability | Status |
|---|---|---|
| v1 | Bounded buffer, batched export, EWMA z-score anomaly detection | shipped |
| v2 | Live SSE streaming of anomaly events | shipped |
| v3 | CUSUM drift detection for small persistent shifts | shipped |

## Quickstart

### Rust ingest

```bash
cargo build --release --bin sensord
target/release/sensord  # writes 1k synthetic readings as JSON-line
```

### Python analyzer

```bash
cd python
pip install -e ".[dev]"
pytest
```

### End-to-end smoke

```bash
# Pipe ingest output into the analyzer; events appear on stdout.
target/release/sensord | python -m sensorflow
```

## Why CUSUM?

EWMA z-score is great at flagging **spikes** but bad at **slow shifts**:
a sensor that drifts 0.5 stddev over 200 readings will be absorbed by
EWMA and never trigger. CUSUM accumulates signed deviation from a
baseline so even small persistent shifts cross the threshold and emit
a `DriftEvent`. We reset the baseline after each drift to avoid
double-counting.

See `ARCHITECTURE.md` for the full pipeline and tuning notes.
