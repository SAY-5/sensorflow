"""Per-sensor running statistics + anomaly/drift detection.

v1: EWMA mean and EWMA-variance with a z-score threshold.
    The EWMA estimator is online (constant memory) which matches our
    streaming model — we never store the full history.

v3: CUSUM drift detection layered on top. CUSUM tracks two cumulative
    sums of (x - mean - k) and (mean - k - x); when either crosses h
    we emit a `DriftEvent` and reset the baseline. This catches small
    persistent shifts that z-score will miss because EWMA absorbs them.

References:
    EWMA Z: https://en.wikipedia.org/wiki/EWMA_chart
    CUSUM:  Page (1954), "Continuous Inspection Schemes"
"""

from __future__ import annotations

import math
from dataclasses import dataclass, field

from sensorflow.reading import Reading


@dataclass
class _SensorState:
    mean: float = 0.0
    var: float = 1.0
    n: int = 0
    # CUSUM running sums (positive- and negative-shift detectors).
    cusum_pos: float = 0.0
    cusum_neg: float = 0.0
    # Baseline anchor used by CUSUM. Reset on every drift event.
    baseline: float = 0.0


@dataclass(frozen=True, slots=True)
class AnomalyEvent:
    sensor_id: int
    ts_ms: int
    value: float
    z: float


@dataclass(frozen=True, slots=True)
class DriftEvent:
    sensor_id: int
    ts_ms: int
    direction: str  # "up" | "down"
    statistic: float


@dataclass
class Analyzer:
    """Online anomaly + drift analyzer.

    Parameters
    ----------
    alpha : EWMA smoothing factor in (0, 1]. 0.1 ≈ 10-sample memory.
    z_threshold : z-score cutoff for AnomalyEvent (typical: 3.0).
    cusum_k : reference value for CUSUM (typical: 0.5 stddev).
    cusum_h : threshold for CUSUM (typical: 4.0-5.0 stddev).
    warmup : minimum samples before any event is emitted; suppresses
             cold-start noise where EWMA hasn't converged.
    """

    alpha: float = 0.1
    z_threshold: float = 3.0
    cusum_k: float = 0.5
    cusum_h: float = 5.0
    warmup: int = 30

    _state: dict[int, _SensorState] = field(default_factory=dict)
    _pending_anomalies: list[AnomalyEvent] = field(default_factory=list)
    _pending_drifts: list[DriftEvent] = field(default_factory=list)

    def observe(self, r: Reading) -> None:
        """Update running stats with `r` and possibly emit events.

        Events are queued and exposed via `detect_anomalies` / `drifts`.
        We don't return them inline because the streaming layer (v2)
        wants to drain pending events on its own clock.
        """
        s = self._state.setdefault(r.sensor_id, _SensorState())

        # Test the reading against the *prior* distribution so that the
        # reading doesn't smooth itself out before being judged.
        if s.n >= self.warmup:
            std_prior = math.sqrt(max(s.var, 1e-9))
            z = (r.value - s.mean) / std_prior
            if abs(z) >= self.z_threshold:
                self._pending_anomalies.append(
                    AnomalyEvent(sensor_id=r.sensor_id, ts_ms=r.ts_ms, value=r.value, z=z)
                )

            # v3: CUSUM uses the prior distribution as well.
            x = (r.value - s.baseline) / std_prior
            s.cusum_pos = max(0.0, s.cusum_pos + x - self.cusum_k)
            s.cusum_neg = max(0.0, s.cusum_neg - x - self.cusum_k)

            if s.cusum_pos > self.cusum_h:
                self._pending_drifts.append(
                    DriftEvent(
                        sensor_id=r.sensor_id,
                        ts_ms=r.ts_ms,
                        direction="up",
                        statistic=s.cusum_pos,
                    )
                )
                s.baseline = s.mean
                s.cusum_pos = 0.0
                s.cusum_neg = 0.0
            elif s.cusum_neg > self.cusum_h:
                self._pending_drifts.append(
                    DriftEvent(
                        sensor_id=r.sensor_id,
                        ts_ms=r.ts_ms,
                        direction="down",
                        statistic=s.cusum_neg,
                    )
                )
                s.baseline = s.mean
                s.cusum_pos = 0.0
                s.cusum_neg = 0.0

        # v1: EWMA update. Cold-start: seed mean with the first sample
        # and clamp the variance floor to 1.0 so warmup readings don't
        # produce a spurious near-zero std once we cross the warmup
        # gate.
        if s.n == 0:
            s.mean = r.value
            s.var = 1.0
            s.baseline = r.value
        else:
            delta = r.value - s.mean
            s.mean += self.alpha * delta
            s.var = (1.0 - self.alpha) * (s.var + self.alpha * delta * delta)
        s.n += 1

    def detect_anomalies(self) -> list[AnomalyEvent]:
        out, self._pending_anomalies = self._pending_anomalies, []
        return out

    def drifts(self) -> list[DriftEvent]:
        out, self._pending_drifts = self._pending_drifts, []
        return out

    def stats(self, sensor_id: int) -> tuple[float, float, int] | None:
        s = self._state.get(sensor_id)
        if s is None:
            return None
        return (s.mean, math.sqrt(max(s.var, 1e-9)), s.n)
