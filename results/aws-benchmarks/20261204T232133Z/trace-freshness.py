"""Record local observation times for an existing AWS broker telemetry stream."""
from datetime import datetime, timezone
import json
from pathlib import Path
from time import monotonic, sleep
import sys

path = Path(sys.argv[1])
seconds = int(sys.argv[2])
with path.open("rb") as stream:
    stream.seek(0, 2)
    deadline = monotonic() + seconds
    last_seen = monotonic()
    while monotonic() < deadline:
        start = stream.tell()
        row = stream.readline()
        if not row.endswith(b"\n"):
            stream.seek(start)
            sleep(0.03)
            continue
        record = json.loads(row)
        read_monotonic = monotonic()
        read_utc = datetime.now(timezone.utc)
        produced = datetime.fromisoformat(record["utc"])
        print(json.dumps({"receivedUtc": read_utc.isoformat(), "readMonotonic": read_monotonic,
                          "brokerUtc": record["utc"], "endToEndAgeMs": (read_utc-produced).total_seconds()*1000,
                          "localObservationIntervalMs": (read_monotonic-last_seen)*1000,
                          "offset": start}), flush=True)
        last_seen = read_monotonic
