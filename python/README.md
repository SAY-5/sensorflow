# sensorflow (Python analyzer)

Time-series anomaly + drift detection for the SensorFlow pipeline.

```python
from sensorflow import Analyzer, Reading

a = Analyzer()
a.observe(Reading(sensor_id=1, ts_ms=1_700_000_000_000, value=21.5))
events = a.detect_anomalies()
```

See top-level `README.md` for the end-to-end pipeline.
