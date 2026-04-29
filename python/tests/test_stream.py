"""v2 tests: SSE streaming layer wraps the analyzer correctly.

Each anomaly + drift event must land in the outbox as a properly
formatted SSE frame ('event: <type>\\ndata: <json>\\n\\n').
"""

from __future__ import annotations

import json

from sensorflow import Reading, Stream


def test_sse_frame_format_for_anomaly() -> None:
    s = Stream()
    # Warm up at a steady value.
    for i in range(60):
        s.feed(Reading(sensor_id=1, ts_ms=1000 + i, value=20.0))
    s.drain()
    # Spike.
    s.feed(Reading(sensor_id=1, ts_ms=2000, value=200.0))
    frames = s.drain()
    assert any(f.startswith("event: anomaly\ndata: ") for f in frames), frames
    # The data line must be valid JSON.
    payload_line = next(f for f in frames if "anomaly" in f).splitlines()[1]
    body = json.loads(payload_line.removeprefix("data: "))
    assert body["sensor_id"] == 1
    assert body["value"] == 200.0


def test_drain_is_idempotent() -> None:
    s = Stream()
    s.drain()
    assert s.drain() == []


def test_events_iterator_yields_each_frame_once() -> None:
    s = Stream()
    for i in range(60):
        s.feed(Reading(sensor_id=1, ts_ms=1000 + i, value=20.0))
    s.drain()
    s.feed(Reading(sensor_id=1, ts_ms=2000, value=200.0))
    first_pass = list(s.events())
    second_pass = list(s.events())
    assert len(first_pass) >= 1
    assert second_pass == []
