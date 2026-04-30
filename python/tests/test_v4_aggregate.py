"""v4 tests: tumbling + sliding windows."""

from __future__ import annotations

from sensorflow import Reading
from sensorflow.aggregate import SlidingWindow, TumblingWindow


def test_tumbling_window_groups_by_bucket() -> None:
    w = TumblingWindow(width_ms=1000)
    # Readings at t=0, 500, 1500, 1800 → buckets 0, 0, 1, 1.
    w.observe(Reading(sensor_id=1, ts_ms=0, value=10.0))
    w.observe(Reading(sensor_id=1, ts_ms=500, value=20.0))
    w.observe(Reading(sensor_id=1, ts_ms=1500, value=30.0))
    w.observe(Reading(sensor_id=1, ts_ms=1800, value=40.0))
    stats = w.query(1, 0, 2000)
    assert len(stats) == 2
    assert stats[0].mean == 15.0
    assert stats[1].mean == 35.0


def test_tumbling_window_isolates_sensors() -> None:
    w = TumblingWindow(width_ms=1000)
    w.observe(Reading(sensor_id=1, ts_ms=0, value=10.0))
    w.observe(Reading(sensor_id=2, ts_ms=0, value=99.0))
    s1 = w.query(1, 0, 1000)
    s2 = w.query(2, 0, 1000)
    assert s1[0].mean == 10.0
    assert s2[0].mean == 99.0


def test_sliding_window_drops_old_readings() -> None:
    w = SlidingWindow(window_ms=1000)
    w.observe(Reading(sensor_id=1, ts_ms=0, value=10.0))
    w.observe(Reading(sensor_id=1, ts_ms=500, value=20.0))
    # ts_ms=2000 is 2s after the first reading; window is 1s, so
    # the first one drops out; observe trims it.
    w.observe(Reading(sensor_id=1, ts_ms=2000, value=30.0))
    s = w.summary(1, now_ms=2000)
    assert s is not None
    assert s.count == 1
    assert s.mean == 30.0


def test_sliding_window_summary_none_when_empty() -> None:
    w = SlidingWindow(window_ms=1000)
    assert w.summary(99, now_ms=0) is None


def test_tumbling_window_returns_min_max_per_bucket() -> None:
    w = TumblingWindow(width_ms=1000)
    for v in [5.0, 1.0, 10.0, 7.0]:
        w.observe(Reading(sensor_id=1, ts_ms=0, value=v))
    stats = w.query(1, 0, 999)
    assert len(stats) == 1
    assert stats[0].min_value == 1.0
    assert stats[0].max_value == 10.0
