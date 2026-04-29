"""v2: SSE-style live streaming layer for analyzer events.

`Stream` wraps an `Analyzer` and exposes a generator-based API. The
caller pushes readings into `feed()`; subscribers iterate over `events()`
to get `data: <json>\\n\\n` SSE-formatted strings.

This module deliberately avoids any web framework — the server side is
a thin wrapper that forwards the generator into a Starlette/FastAPI/
WSGI response. Keeping the streaming logic framework-free makes it
trivial to unit test (see tests/test_stream.py).
"""

from __future__ import annotations

import json
from collections.abc import Iterator
from dataclasses import asdict, dataclass, field

from sensorflow.analyzer import Analyzer, AnomalyEvent, DriftEvent
from sensorflow.reading import Reading


@dataclass
class Stream:
    analyzer: Analyzer = field(default_factory=Analyzer)
    _outbox: list[str] = field(default_factory=list)

    def feed(self, r: Reading) -> None:
        """Ingest a reading and queue any resulting SSE frames."""
        self.analyzer.observe(r)
        for ev in self.analyzer.detect_anomalies():
            self._outbox.append(self._frame("anomaly", ev))
        for ev in self.analyzer.drifts():
            self._outbox.append(self._frame("drift", ev))

    def feed_many(self, readings: list[Reading]) -> None:
        for r in readings:
            self.feed(r)

    def drain(self) -> list[str]:
        out, self._outbox = self._outbox, []
        return out

    def events(self) -> Iterator[str]:
        """Yield queued frames once. Used by SSE handlers as the body
        iterator. The caller is responsible for re-invoking on each
        long-poll tick.
        """
        out = self.drain()
        yield from out

    @staticmethod
    def _frame(event_type: str, payload: AnomalyEvent | DriftEvent) -> str:
        body = json.dumps(asdict(payload), separators=(",", ":"))
        return f"event: {event_type}\ndata: {body}\n\n"
