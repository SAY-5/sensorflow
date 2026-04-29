"""Smoke entrypoint: read JSON-line readings from stdin and emit
SSE-formatted anomaly/drift events on stdout. Used by the Dockerfile
ENTRYPOINT and by integration tests.
"""

from __future__ import annotations

import json
import sys

from sensorflow import Reading, Stream


def main() -> int:
    s = Stream()
    for line in sys.stdin:
        line = line.strip()
        if not line:
            continue
        try:
            obj = json.loads(line)
        except json.JSONDecodeError as e:
            print(f"# parse error: {e}", file=sys.stderr)
            continue
        s.feed(Reading.from_json(obj))
        for frame in s.events():
            sys.stdout.write(frame)
            sys.stdout.flush()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
