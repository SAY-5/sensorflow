"""sensorflow analyzer — anomaly + drift detection on sensor time series.

Public API:
    Analyzer  — per-sensor running stats + anomaly detector (v1)
    AnomalyEvent — emitted when a reading exceeds the EWMA z-score threshold
    DriftEvent — emitted when CUSUM crosses the drift threshold (v3)
    Reading — input record (mirrors the Rust struct)
    Stream — SSE-style streaming layer (v2)
"""

from sensorflow.analyzer import Analyzer, AnomalyEvent, DriftEvent
from sensorflow.reading import Reading
from sensorflow.stream import Stream

__all__ = ["Analyzer", "AnomalyEvent", "DriftEvent", "Reading", "Stream"]
__version__ = "0.1.0"
