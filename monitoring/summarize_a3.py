"""Summarize one generation's A3 consumer and PostgreSQL samples for a recorded interval."""

import argparse
from datetime import datetime
import json
from pathlib import Path


def timestamp(value):
    return datetime.fromisoformat(value.replace("Z", "+00:00"))


def delta(before, after, key):
    if before.get(key) is None or after.get(key) is None:
        return None
    value = after[key] - before[key]
    if value < 0:
        raise ValueError(f"{key} counter was reset")
    return value


def percentiles(bins):
    result = {}
    total = sum(bins)
    for percentile in (50, 95, 99):
        seen = 0
        for index, count in enumerate(bins):
            seen += count
            if total and seen * 100 >= total * percentile:
                result[f"p{percentile}UpperMs"] = (2 ** index) / 1000
                break
    return result


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--consumer", type=Path, required=True)
    parser.add_argument("--postgres", type=Path)
    parser.add_argument("--generation", type=int)
    args = parser.parse_args()
    marker = "SKITRAK_METRICS "
    samples = [json.loads(line.split(marker, 1)[1]) for line in args.consumer.read_text().splitlines() if marker in line]
    if not samples:
        parser.error("No consumer samples")
    generation = samples[-1]["generation"] if args.generation is None else args.generation
    samples = [sample for sample in samples if sample["generation"] == generation]
    if len(samples) < 2:
        parser.error("Need two samples from the same owner generation")
    first, last = samples[0], samples[-1]
    before, after = first["batch"], last["batch"]
    seconds = (timestamp(last["timestamp"]) - timestamp(first["timestamp"])).total_seconds()
    inserted = delta(before, after, "confirmedEvents") - delta(before, after, "alreadyPresentEvents")
    bins = [stop - start for start, stop in zip(before["transactionLatencyBins"], after["transactionLatencyBins"])]
    if seconds <= 0 or any(count < 0 for count in bins):
        parser.error("Consumer sample window was reset or is out of order")
    summary = {
        "generation": generation, "seconds": seconds, "newPersistedSwipes": inserted,
        "newPersistedPerSecond": inserted / seconds, "jdbcTransactionSamples": sum(bins),
        "jdbcTransactionLatencyBounds": percentiles(bins),
        "batchSizes": {key: value - before["batchesBySize"].get(key, 0) for key, value in after["batchesBySize"].items()},
        "batchTriggers": {key: value - before["batchesByTrigger"].get(key, 0)
                          for key, value in after["batchesByTrigger"].items()},
        "maxPoolWaiters": max(sample["jdbcPool"]["waiting"] for sample in samples),
        "unresolvedAtEnd": after["unresolvedEvents"],
    }
    if args.postgres:
        pg = [json.loads(line) for line in args.postgres.read_text().splitlines() if line.strip()]
        if len(pg) < 2:
            parser.error("Need at least two PostgreSQL samples")
        if pg[0]["statsReset"] != pg[-1]["statsReset"]:
            parser.error("PostgreSQL statistics reset in this window")
        pg_seconds = (timestamp(pg[-1]["utc"]) - timestamp(pg[0]["utc"])).total_seconds()
        if pg_seconds <= 0:
            parser.error("PostgreSQL samples are out of order")
        calls = delta(pg[0], pg[-1], "statementCalls")
        hits = delta(pg[0], pg[-1], "blocksHit")
        reads = delta(pg[0], pg[-1], "blocksRead")
        summary["postgres"] = {
            "sampleSeconds": pg_seconds, "queriesPerSecond": None if calls is None else calls / pg_seconds,
            "bufferHitRatio": hits / (hits + reads) if hits + reads else None,
            "peakActiveConnections": max(row["activeConnections"] for row in pg),
            "peakLockWaiters": max(row["lockWaiters"] for row in pg),
            "instanceReadBytes": delta(pg[0], pg[-1], "instanceReadBytes"),
            "instanceWriteBytes": delta(pg[0], pg[-1], "instanceWriteBytes"),
        }
    print(json.dumps(summary, indent=2))


if __name__ == "__main__":
    main()
