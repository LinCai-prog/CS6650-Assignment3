"""Compute signed timing distributions at each AWS telemetry boundary."""
from datetime import datetime
import json
from math import ceil
from pathlib import Path
import sys

HERE = Path(__file__).resolve().parent


def records(file):
    if not file.is_file():
        return []
    with file.open() as stream:
        return [json.loads(line) for line in stream if line.startswith("{") and line.endswith("}\n")]


def timestamp(value):
    return datetime.fromisoformat(value)


def millis(value):
    return value.total_seconds() * 1000


def summarize(values):
    if not values:
        return None
    data = sorted(values)
    return {"samples": len(data), "p50Ms": data[ceil(.50*len(data))-1],
            "p95Ms": data[ceil(.95*len(data))-1], "p99Ms": data[ceil(.99*len(data))-1],
            "maxMs": max(data), "minMs": min(data), "exceeds1s": sum(v>1000 for v in data),
            "exceeds3s": sum(v>3000 for v in data), "exceeds5s": sum(v>5000 for v in data)}


def compare(directory):
    queue = records(directory / "queues.jsonl")
    sent = [timestamp(row["utc"]) for row in queue]
    guard = records(directory / "guard/telemetry-observations.jsonl")
    forward = {timestamp(row["utc"]): timestamp(row["receivedUtc"])
               for row in queue if "receivedUtc" in row}
    matches = [(row, forward[timestamp(row["brokerUtc"])])
               for row in guard if timestamp(row["brokerUtc"]) in forward]
    result = {
        "brokerSampleInterval": summarize([millis(b-a) for a,b in zip(sent,sent[1:])]),
        "brokerToLocalWriter": summarize([millis(arrival-broker) for broker,arrival in forward.items()]),
        "localWriterToGuard": summarize([millis(timestamp(row["clientObservedUtc"])-arrived) for row,arrived in matches]),
        "brokerToGuardObservationAge": summarize([row["ageMs"] for row in guard]),
        "clientObservationInterval": summarize([1000*(b["clientMonotonicSeconds"]-a["clientMonotonicSeconds"])
                                                for a,b in zip(guard,guard[1:])]),
        "sourceSamples": len(sent), "guardObservations": len(guard), "matchedSamples": len(matches),
    }
    if matches:
        row, arrived = max(matches, key=lambda item:item[0]["ageMs"])
        result["maximumPairedAge"] = {"brokerUtc": row["brokerUtc"], "localWriterUtc": arrived.isoformat(),
            "clientObservedUtc": row["clientObservedUtc"], "ageMs": row["ageMs"],
            "brokerToLocalWriterMs": millis(arrived-timestamp(row["brokerUtc"])),
            "localWriterToGuardMs": millis(timestamp(row["clientObservedUtc"])-arrived)}
    cause = directory / "guard/stale-telemetry-trigger.json"
    if cause.is_file():
        result["staleStop"] = json.loads(cause.read_text())
    return result


def main():
    roots = [Path(value) for value in sys.argv[1:]] if len(sys.argv)>1 else sorted(
        file.parent for file in HERE.glob("*/queues.jsonl"))
    timing = {}
    for folder in roots:
        timing[folder.name] = compare(folder)
        (folder / "telemetry-timing-summary.json").write_text(json.dumps(timing[folder.name],indent=2)+"\n")
    (HERE / "telemetry-timing-summary.json").write_text(json.dumps(timing,indent=2)+"\n")
    print(f"Recorded telemetry timing distributions for {len(timing)} cases")


if __name__ == "__main__":
    main()
