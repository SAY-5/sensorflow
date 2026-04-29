"""Reading record. Mirrors the Rust `Reading` struct so the same JSON
payload deserializes on both sides without translation."""

from __future__ import annotations

import math
from dataclasses import dataclass


@dataclass(frozen=True, slots=True)
class Reading:
    sensor_id: int
    ts_ms: int
    value: float
    aux: float = math.nan

    @classmethod
    def from_json(cls, obj: dict) -> Reading:
        return cls(
            sensor_id=int(obj["sensor_id"]),
            ts_ms=int(obj["ts_ms"]),
            value=float(obj["value"]),
            aux=float(obj.get("aux", math.nan)),
        )
