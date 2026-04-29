# Architecture

## Pipeline

```
┌─────────────┐    HTTP/JSON     ┌──────────┐   batch    ┌───────────┐
│  producers  │ ────────────────▶│ sensord  │ ──────────▶│   sink    │
│  (devices)  │                  │  (Rust)  │  (≤1024)   │ (Kafka /  │
└─────────────┘                  └──────────┘            │  MemSink) │
                                                         └─────┬─────┘
                                                               │ JSON-line
                                                               ▼
                                                       ┌───────────────┐
                                                       │   analyzer    │
                                                       │   (Python)    │
                                                       │  EWMA + CUSUM │
                                                       └──────┬────────┘
                                                              │ SSE
                                                              ▼
                                                       ┌──────────────┐
                                                       │ subscribers  │
                                                       │ (UI, alerts) │
                                                       └──────────────┘
```

## Rust ingest (sensord)

- `Buffer` — bounded `Vec<Reading>` behind a `parking_lot::Mutex`.
  Drop-on-full so a backed-up sink never blocks the public socket.
- `Sink` trait — `MemSink` for tests, Kafka writer for production
  (lives in a downstream binary so the lib has no Kafka dependency).
- `Ingest` — wires Buffer to Sink. The flusher runs on a high-water
  mark (`tick()`) plus a periodic clock; both call `flush_once`.

Throughput target: 50ns/enqueue at the Buffer level on M-series. Real
load is dominated by JSON parse on the HTTP path, ~3 µs/reading.

## Python analyzer

State per sensor:

```
mean, var       EWMA — exponential moving average / variance
n               sample count, used for warmup gate
cusum_pos/neg   running CUSUM totals (positive- and negative-shift)
baseline        anchor for CUSUM, reset on drift event
```

### Why test against the *prior* distribution

If we updated EWMA with the incoming reading first, an extreme reading
would pull the mean toward itself and shrink its own z-score. The fix
is straightforward: compute z against `(mean, var)` *before* the EWMA
absorbs the reading, then update.

### Tuning notes

- `alpha` — EWMA smoothing factor. 0.1 ≈ 10-sample memory.
- `z_threshold` — typical 3.0 (≈0.27% expected false-positive rate
  on Gaussian noise).
- `cusum_k` — reference value, typically 0.5 stddev. Captures shifts
  ≥1 stddev efficiently.
- `cusum_h` — alarm threshold, typically 4.0–5.0 stddev. Lower = more
  sensitive, more false alarms.
- `warmup` — minimum samples before any event fires. Set to ≥30 to
  ensure the variance estimate has converged.

## Streaming layer (v2)

`Stream.feed(r)` calls `analyzer.observe(r)`, drains the analyzer's
pending events, and queues them as SSE frames in `_outbox`. The HTTP
handler (FastAPI/Starlette in production; not part of this lib)
iterates `events()` to drain the outbox once per long-poll tick.

The Stream layer is framework-free on purpose: testing the SSE frame
format doesn't require a server.

## Drift detection (v3)

CUSUM tracks two cumulative sums:
```
cusum_pos[t] = max(0, cusum_pos[t-1] + z[t] - k)
cusum_neg[t] = max(0, cusum_neg[t-1] - z[t] - k)
```
where `z[t] = (x[t] - baseline) / stddev`. When either crosses `h` we
emit a `DriftEvent` and reset the baseline to the current EWMA mean.
This catches the class of shifts that EWMA z-score absorbs silently.
