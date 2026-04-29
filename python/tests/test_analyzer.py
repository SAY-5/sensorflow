"""v1 + v3 tests:
- EWMA z-score detects an obvious spike but ignores normal noise.
- CUSUM detects a small persistent shift that z-score misses.
- Cold-start period suppresses events.
"""

from __future__ import annotations

import math
import random

from sensorflow import Analyzer, Reading


def _normal(mean: float, sd: float, rng: random.Random) -> float:
    return rng.gauss(mean, sd)


def test_z_score_flags_spike() -> None:
    a = Analyzer(alpha=0.1, z_threshold=3.0, warmup=30)
    rng = random.Random(0)
    for i in range(200):
        a.observe(Reading(sensor_id=1, ts_ms=1000 + i, value=_normal(20.0, 0.5, rng)))
    # Spike well outside the distribution.
    a.observe(Reading(sensor_id=1, ts_ms=2000, value=99.0))
    events = a.detect_anomalies()
    assert any(e.value == 99.0 for e in events), events


def test_no_anomaly_during_warmup() -> None:
    a = Analyzer(alpha=0.1, z_threshold=3.0, warmup=30)
    a.observe(Reading(sensor_id=1, ts_ms=1000, value=20.0))
    a.observe(Reading(sensor_id=1, ts_ms=1001, value=99.0))  # would be anomaly post-warmup
    assert a.detect_anomalies() == []


def test_normal_noise_does_not_anomaly() -> None:
    a = Analyzer(alpha=0.1, z_threshold=3.0, warmup=30)
    rng = random.Random(7)
    for i in range(500):
        a.observe(Reading(sensor_id=1, ts_ms=1000 + i, value=_normal(20.0, 0.5, rng)))
    events = a.detect_anomalies()
    # Random noise: at z=3 we expect about 0.27% events ≈ 1.3 per 500
    # samples. Allow up to 5 to keep the test stable across seeds.
    assert len(events) < 5, events


def test_cusum_detects_persistent_shift() -> None:
    a = Analyzer(alpha=0.1, z_threshold=3.0, cusum_k=0.5, cusum_h=4.0, warmup=30)
    rng = random.Random(3)
    # Settled period.
    for i in range(300):
        a.observe(Reading(sensor_id=1, ts_ms=1000 + i, value=_normal(20.0, 1.0, rng)))
    a.detect_anomalies()  # drain
    a.drifts()
    # Persistent +0.8 stddev shift (inside the EWMA absorption band but
    # CUSUM should still catch it).
    for i in range(300, 600):
        a.observe(Reading(sensor_id=1, ts_ms=1000 + i, value=_normal(20.8, 1.0, rng)))
    drifts = a.drifts()
    assert any(d.direction == "up" for d in drifts), drifts


def test_stats_track_running_mean() -> None:
    a = Analyzer(alpha=0.1, warmup=10)
    for i in range(100):
        a.observe(Reading(sensor_id=2, ts_ms=1000 + i, value=10.0))
    mean, std, n = a.stats(2)
    assert math.isclose(mean, 10.0, abs_tol=1e-3)
    assert n == 100
    assert std > 0
