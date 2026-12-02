"""Derive local benchmark metrics and the batch choice from saved raw evidence."""

import argparse
from array import array
from collections import Counter
import csv
from datetime import datetime
import gzip
import json
from math import ceil
from pathlib import Path
import re
from statistics import mean, median


def read(path):
    return json.loads(path.read_text())


def lines(path):
    return [json.loads(line) for line in path.read_text().splitlines() if line.strip()]


def write(path, value):
    path.write_text(json.dumps(value, indent=2) + "\n")


def timestamp(value):
    return datetime.fromisoformat(value.replace("Z", "+00:00")).timestamp()


def latency(values):
    if not values:
        return {}
    data = sorted(values)
    return {"n": len(data), **{f"p{p}Ms": data[ceil(len(data) * p / 100) - 1] for p in (50, 95, 99)},
            "maxMs": data[-1]}


def histogram(bins, unit="Ms"):
    count = sum(bins.values())
    values = list(sorted(bins.items()))
    result = {"n": count}
    for percentile in (50, 95, 99):
        seen = 0
        for value, frequency in values:
            seen += frequency
            if seen * 100 >= count * percentile:
                result[f"p{percentile}{unit}"] = value
                break
    return result


def number(match, default=0):
    return float(match[-1]) if match else default


def growth_rate(times, values):
    if len(values) < 2:
        return 0
    xbar, ybar = mean(times), mean(values)
    return sum((x - xbar) * (y - ybar) for x, y in zip(times, values)) / sum((x - xbar)**2 for x in times)


def last_window(log):
    final = log.rsplit("========== WEBSOCKET: AFTER DRAIN ==========", 1)[-1]
    counters = {
        "updates": "Total Leaderboard Updates Delivered", "invalid": "Invalid leaderboard payloads",
        "olderVersions": "Duplicate or older versions received", "duplicates": "Same-version duplicates received",
        "gaps": "Version gaps seen within live subscription intervals", "recoverySnapshots": "Recovery snapshots received",
        "reconnections": "Reconnections",
    }
    result = {key: int(number(re.findall(rf"(?m)^{label}: (\d+)", final))) for key, label in counters.items()}
    for key, name in (("ingestToClient", "Source-to-client"), ("aggregateToClient", "Aggregate-to-client")):
        values = re.findall(rf"{name} latency: (\d+) samples, p95 ([\d.]+) ms, p99 ([\d.]+) ms", final)
        if values:
            result[key] = {"n": int(values[0][0]), "p95Ms": float(values[0][1]), "p99Ms": float(values[0][2])}
    push = re.search(r"Total Push Latency Samples: (\d+)\nMean: +[\d.]+ ms\nMedian: +([\d.]+) ms\n"
                     r"P95: +([\d.]+) ms\nP99: +([\d.]+) ms", final)
    if push:
        result["push"] = dict(zip(("n", "p50Ms", "p95Ms", "p99Ms"), map(float, push.groups())))
    return result


def memory_mib(raw):
    match = re.fullmatch(r"([\d.]+)([KMGT]?i?B)", raw)
    unit = match[2]
    scale = 1024 if "i" in unit else 1000
    return float(match[1]) * ({"B": 1, "K": scale, "M": scale**2, "G": scale**3, "T": scale**4}[unit[0]]) / 2**20


def between(samples, lo, hi):
    return [row for row in samples if "error" not in row and lo <= timestamp(row["utc"]) <= hi]


def summarize(directory):
    workload = read(directory / "workload.json")
    verification = read(directory / "result.json")
    main = verification["phases"]["MAIN"]
    lo, hi = main["firstSendMs"] / 1000, main["lastResponseMs"] / 1000
    warm = min(phase["firstSendMs"] for phase in verification["phases"].values()) / 1000
    wanted = main["count"]
    seconds = hi - lo
    code = directory / "swipe_metrics_full.csv.gz"
    values = {"MAIN": array("d"), "WARMUP": array("d")}
    with gzip.open(code, "rt") as stream:
        for row in csv.DictReader(stream):
            if row["statusCode"] == "201":
                values[row["phase"]].append(float(row["latency"]))
    log = (directory / "client.log").read_text()
    assert len(values["MAIN"]) == wanted
    http = {name: latency(group) for name, group in values.items()}
    http["all"] = latency(array("d", values["WARMUP"]) + values["MAIN"])
    consumer = []
    for line in (directory / "consumer.log").read_text().splitlines():
        if "SKITRAK_METRICS " in line:
            row = json.loads(line.split("SKITRAK_METRICS ", 1)[1])
            consumer.append({**row, "utc": row["timestamp"]})
    # Use complete 2s sample intervals contained in the main-phase HTTP window.
    window = between(consumer, lo + 2, hi)
    assert len(window) > 3, "Too few steady-phase commit samples"
    first, last = window[0], window[-1]
    before, after = first["batch"], last["batch"]
    all_batch = consumer[-1]["batch"]
    assert all_batch["confirmedEvents"] == verification["persisted"], all_batch
    assert all_batch["outstandingEvents"] == 0 and all_batch["unresolvedEvents"] == 0
    txn_bins = {2**idx / 1000: new - old for idx, (old, new) in enumerate(
        zip(before["transactionLatencyBins"], after["transactionLatencyBins"]))}
    assert min(txn_bins.values()) >= 0
    timings = {}
    for kind, timing in after["timings"].items():
        start = before["timings"].get(kind, {"samples": 0, "totalNanos": 0})
        samples = timing["samples"] - start["samples"]
        timings[kind] = {"n": samples, "meanMs": (timing["totalNanos"] - start["totalNanos"]) / samples / 1e6,
                         "runMaxMs": all_batch["timings"][kind]["maxNanos"] / 1e6}
    sizes = Counter({int(size): count - before["batchesBySize"].get(size, 0)
                     for size, count in after["batchesBySize"].items()})
    sizes = +sizes
    triggers = {trigger: count - before["batchesByTrigger"].get(trigger, 0)
                for trigger, count in after["batchesByTrigger"].items()}
    rate = (after["confirmedEvents"] - before["confirmedEvents"] - after["alreadyPresentEvents"]
            + before["alreadyPresentEvents"]) / (timestamp(last["utc"]) - timestamp(first["utc"]))
    completed = consumer[-1]
    ack_slots = [ack for row in window for ack in row["acks"].values()]
    final_acks = completed["acks"].values()
    ack = {"frames": sum(data["ackFramesSent"] for data in final_acks),
           "deliveries": sum(data["ackDeliveriesSent"] for data in final_acks),
           "maxGapMs": max(data["maxResolvedGapNanos"] for data in final_acks) / 1e6,
           "maxCompletedUnacked": max(data["completedUnacknowledged"] for data in ack_slots),
           "peakPrefetchFraction": max(data["trackedDeliveries"] / data["prefetch"] for data in ack_slots)}
    ack["meanAckBatch"] = ack["deliveries"] / ack["frames"]
    brokers = lines(directory / "queues.jsonl")
    queues = between(brokers, lo, hi)
    assert len(queues) > 3, "Too few broker samples"
    totals, maxima, ready, unack, times = [], [], [], [], []
    for sample in queues:
        resort = [q for q in sample["queues"] if q["name"].startswith("resort.")]
        depth = [q["messages_ready"] + q["messages_unacknowledged"] for q in resort]
        totals.append(sum(depth)); maxima.append(max(depth))
        ready.append(sum(q["messages_ready"] for q in resort))
        unack.append(sum(q["messages_unacknowledged"] for q in resort))
        times.append(timestamp(sample["utc"]) - lo)
    width = max(1, len(totals) // 4)
    queue = {"samples": len(queues), "peakTotal": max(totals), "peakSingleResort": max(maxima),
             "peakReady": max(ready), "peakUnacked": max(unack), "p95Total": latency(totals)["p95Ms"],
             "medianFirstQuarter": median(totals[:width]), "medianLastQuarter": median(totals[-width:]),
             "depthTrendEventsPerSecond": growth_rate(times, totals),
             "declaredDlqDuringRun": any(row.get("dlqDeclared", False) for row in brokers),
             "final": read(directory / "rabbit-queues.json")}
    assert all(value["ready"] == value["unacknowledged"] == 0 for value in queue["final"].values())
    pg_samples = lines(directory / "postgres.jsonl")
    pg = between(pg_samples, lo, hi)
    assert len(pg) > 3 and pg[0]["statsReset"] == pg[-1]["statsReset"]
    elapsed = timestamp(pg[-1]["utc"]) - timestamp(pg[0]["utc"])
    pg_delta = {key: pg[-1][key] - pg[0][key] for key in (
        "statementCalls", "blocksHit", "blocksRead", "instanceReadBytes", "instanceWriteBytes", "databaseReadMs",
        "databaseWriteMs", "instanceReadMs", "instanceWriteMs", "commitCount", "rollbackCount", "deadlocks")}
    blocks = pg_delta["blocksHit"] + pg_delta["blocksRead"]
    database = {**pg_delta, "queryCallsPerSec": pg_delta["statementCalls"] / elapsed,
                "bufferHitRatio": pg_delta["blocksHit"] / blocks, "maxConnections": max(r["connections"] for r in pg),
                "maxActiveConnections": max(r["activeConnections"] for r in pg),
                "lockSamplerHits": sum(r["lockWaiters"] > 0 for r in pg),
                "peakLockWaiters": max(r["lockWaiters"] for r in pg),
                "maxSampledWaitingQueryAgeMs": max(r["maxWaitingQueryAgeMs"] for r in pg)}
    pg_log = (directory / "postgres.log").read_text()
    database["loggedLockWaitMs"] = [float(v) for v in re.findall(r"still waiting for .* after ([\d.]+) ms", pg_log)]
    docker_samples = lines(directory / "containers.jsonl")
    containers = between(docker_samples, lo, hi)
    resources = {}
    for service in ("postgres", "rabbit", "consumer", "edge", "ingest-a", "ingest-b"):
        matching = [(timestamp(item["utc"]), c) for item in containers for c in item["containers"] if c["service"] == service]
        rss = [memory_mib(c["MemUsage"].split(" / ")[0]) for _, c in matching]
        cpu = [float(c["CPUPerc"].rstrip("%")) for _, c in matching]
        if matching:
            band = max(1, len(rss) // 10)
            resources[service] = {"samples": len(rss), "cpuMean": mean(cpu), "cpuP95": latency(cpu)["p95Ms"],
                                  "cpuPeak": max(cpu), "ramPeakMiB": max(rss), "ramFirstMiB": median(rss[:band]),
                                  "ramLastMiB": median(rss[-band:]), "blockIOFirst": matching[0][1]["BlockIO"],
                                  "blockIOLast": matching[-1][1]["BlockIO"], "netIOLast": matching[-1][1]["NetIO"]}
    java = between(lines(directory / "client-resources.jsonl"), lo, hi)
    result = {
        "run": directory.name, "workload": workload, "verification": verification,
        "window": {"warmupEpoch": warm, "startEpoch": lo, "endEpoch": hi, "seconds": seconds},
        "httpPerSec": wanted / seconds, "commitPerSec": rate, "httpLatency": http, "websocket": last_window(log),
        "transactionLatencyUpperBound": histogram(txn_bins), "timing": timings,
        "batch": {"count": sizes.total(), "mean": sum(size * count for size, count in sizes.items()) / sizes.total(),
                  "max": max(sizes), "sizePercentiles": histogram(sizes, "Events"), "distribution": sizes,
                  "triggerCounts": triggers, "totalTriggersWithWarmupAndDrain": all_batch["batchesByTrigger"]},
        "countersAtEnd": all_batch, "recoveryAtEnd": completed["recovery"], "ack": ack, "queue": queue,
        "pool": {"maxActive": max(r["jdbcPool"]["active"] for r in window),
                 "maxIdle": max(r["jdbcPool"]["idle"] for r in window),
                 "maxTotal": max(r["jdbcPool"]["total"] for r in window),
                 "maxWaiting": max(r["jdbcPool"]["waiting"] for r in window)},
        "postgres": database, "containerResources": resources,
        "samplerErrors": {"queue": sum("error" in row for row in brokers), "postgres": sum("error" in row for row in pg_samples),
                          "containers": sum("error" in row for row in docker_samples)},
        "disk": [row for row in lines(directory / "disk.jsonl") if "pg" in row][-1],
        "clientResources": {"peakMiB": max((j["rssKiB"] / 1024 for j in java), default=0),
                            "peakCpu": max((j["cpuPercent"] for j in java), default=0)},
        "httpRetryLogLines": len(re.findall(r"(?m)^(?:HTTP (?:429|5\d\d) on attempt|Request attempt \d+ failed:)", log)),
    }
    query = directory / "queries/summary.json"
    if query.is_file():
        result["queries"] = read(query)
    return result


def sustainable(row):
    target = row["workload"]["target"]
    queue = row["queue"]
    return (row["window"]["seconds"] >= 60 and row["commitPerSec"] >= .98 * target
            and row["httpPerSec"] >= .98 * target and row["httpRetryLogLines"] == 0
            and queue["medianLastQuarter"] - queue["medianFirstQuarter"] <= max(100, queue["p95Total"] * .1)
            and not row["recoveryAtEnd"]["circuitOpens"] and not row["recoveryAtEnd"]["writeRetries"])


def choose(tuning):
    assert len(tuning) == len({row["workload"]["profile"]["id"] for row in tuning}) == 5
    eligible = [row for row in tuning if sustainable(row)]
    if not eligible:
        raise RuntimeError("No candidate met the sustainable-load criteria")
    fastest = max(candidate["commitPerSec"] for candidate in eligible)
    near_fastest = [candidate for candidate in eligible if candidate["commitPerSec"] >= .98 * fastest]

    def latency_score(row):
        return row["timing"]["BUFFER_WAIT"]["meanMs"] + row["transactionLatencyUpperBound"]["p95Ms"]

    selected = min(near_fastest, key=lambda row: (latency_score(row), row["batch"]["count"]))
    return {"id": selected["workload"]["profile"]["id"], "run": selected["run"],
            "sustainableCandidates": [row["run"] for row in eligible],
            "nearFastest": [row["run"] for row in near_fastest],
            "scoresMs": {row["run"]: latency_score(row) for row in near_fastest},
            "rule": "Meet sustainable-load gates, retain runs within 2% of fastest commits/s, minimize mean buffer wait plus upper p95 JDBC transaction latency. Tie by fewer batches."}


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("session", type=Path)
    p.add_argument("--select", action="store_true")
    p.add_argument("--recompute", action="store_true")
    args = p.parse_args()
    rows = []
    for path in sorted(args.session.glob("*/result.json")):
        if read(path)["status"] == "PASS":
            summary_path = path.parent / "summary.json"
            row = read(summary_path) if summary_path.exists() and not args.recompute else summarize(path.parent)
            write(summary_path, row)
            rows.append(row)
    write(args.session / "summaries.json", rows)
    if args.select:
        decision = choose([row for row in rows if row["workload"]["suite"] == "tuning"])
        write(args.session / "batch-choice.json", decision)
        print(decision["id"])


if __name__ == "__main__":
    main()
