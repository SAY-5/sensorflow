"""v4: windowed aggregation queries.

The streaming analyzer (v2) emits anomaly events. v4 adds the
*query* side: 'what was the average reading on sensor 7 over the
last 5 minutes?', 'how many anomalies fired per sensor today?'.

We implement two windowed aggregators:

- TumblingWindow: fixed-width non-overlapping buckets ("daily
  averages"). Cheap to compute, cheap to store.
- SlidingWindow: a rolling time window that recomputes on each
  query ("last 5 minutes of readings"). More expensive but
  exact.

Both consume Reading objects directly so they slot into the same
ingest pipeline as the analyzer.
"""

from __future__ import annotations

from collections import defaultdict, deque
from dataclasses import dataclass, field

from sensorflow.reading import Reading


@dataclass(frozen=True, slots=True)
class WindowStat:
    sensor_id: int
    bucket_start_ms: int
    count: int
    mean: float
    min_value: float
    max_value: float


@dataclass
class TumblingWindow:
    """Fixed-width non-overlapping buckets keyed on (sensor_id,
    bucket_index = floor(ts_ms / width_ms)).

    Memory bound is one entry per (sensor, bucket) pair. Old
    buckets are kept in memory; production pages to time-series
    storage (TimescaleDB, ClickHouse) every N buckets.
    """

    width_ms: int = 60_000  # 1 minute default

    _buckets: dict[tuple[int, int], list[float]] = field(default_factory=lambda: defaultdict(list))

    def observe(self, r: Reading) -> None:
        idx = r.ts_ms // self.width_ms
        self._buckets[(r.sensor_id, idx)].append(r.value)

    def query(self, sensor_id: int, since_ms: int, until_ms: int) -> list[WindowStat]:
        """Return one WindowStat per bucket overlapping [since_ms, until_ms]."""
        start_idx = since_ms // self.width_ms
        end_idx = until_ms // self.width_ms
        out: list[WindowStat] = []
        for idx in range(start_idx, end_idx + 1):
            values = self._buckets.get((sensor_id, idx))
            if not values:
                continue
            out.append(
                WindowStat(
                    sensor_id=sensor_id,
                    bucket_start_ms=idx * self.width_ms,
                    count=len(values),
                    mean=sum(values) / len(values),
                    min_value=min(values),
                    max_value=max(values),
                )
            )
        return out


@dataclass
class SlidingWindow:
    """Per-sensor deque of recent readings. `summary(now_ms)`
    returns the windowed mean / min / max over the last
    `window_ms` ms.

    Memory bound: at most one Reading per ingestion per sensor in
    the window. We trim old readings on every observe.
    """

    window_ms: int = 300_000  # 5 minutes default
    _per_sensor: dict[int, deque[Reading]] = field(default_factory=lambda: defaultdict(deque))

    def observe(self, r: Reading) -> None:
        dq = self._per_sensor[r.sensor_id]
        dq.append(r)
        cutoff = r.ts_ms - self.window_ms
        while dq and dq[0].ts_ms < cutoff:
            dq.popleft()

    def summary(self, sensor_id: int, now_ms: int) -> WindowStat | None:
        dq = self._per_sensor.get(sensor_id)
        if not dq:
            return None
        cutoff = now_ms - self.window_ms
        values = [r.value for r in dq if r.ts_ms >= cutoff]
        if not values:
            return None
        return WindowStat(
            sensor_id=sensor_id,
            bucket_start_ms=cutoff,
            count=len(values),
            mean=sum(values) / len(values),
            min_value=min(values),
            max_value=max(values),
        )
