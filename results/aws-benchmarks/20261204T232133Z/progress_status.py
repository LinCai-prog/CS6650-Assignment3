"""Create a timestamped live checkpoint from benchmark telemetry."""
from datetime import datetime
import json
from pathlib import Path
import sys

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE.parents[2] / "monitoring"))
from summarize_a3 import percentiles


def samples(path, marker=""):
    if not path.is_file():
        return []
    with path.open() as stream:
        return [json.loads(line.split(marker, 1)[1] if marker else line)
                for line in stream if line.endswith("}\n") and (not marker or marker in line)]


def date(value):
    return datetime.fromisoformat(value)


def show(path):
    cfg_path = path / "client-config.json"
    if not cfg_path.exists():
        return None
    cfg = json.loads(cfg_path.read_text())
    result = path / "result.json"
    if result.exists():
        row = json.loads(result.read_text())
        return {"case": path.name, "sealed": row["status"], "total": row.get("verification", {}).get("persisted")}
    c = samples(path / "consumer.log", "SKITRAK_METRICS ")
    q = samples(path / "queues.jsonl")
    pg = samples(path / "postgres.jsonl")[-31:]
    if len(c) < 2 or not q:
        return {"case": path.name, "sealed": "BOOTSTRAPPING"}
    oldest, previous, latest = c[0], c[max(0, len(c)-31)], c[-1]
    a, b = previous["batch"], latest["batch"]
    elapsed = (date(latest["timestamp"]) - date(previous["timestamp"])).total_seconds()

    def commits(item):
        return item["confirmedEvents"] - item["alreadyPresentEvents"]

    def queue_peak(items):
        return max((r["messages_ready"] + r["messages_unacknowledged"] for item in items for r in item["queues"]
                    if r["name"].startswith("resort.")), default=0)

    total = int(cfg["env"]["LOAD_TOTAL_EVENTS"])
    seen = commits(b) - commits(oldest["batch"])
    n = b["timings"]["TRANSACTION"]["samples"] - a["timings"]["TRANSACTION"]["samples"]
    last_rate = (commits(b)-commits(a))/elapsed
    bounds = percentiles([y-x for x,y in zip(a["transactionLatencyBins"],b["transactionLatencyBins"])])
    checkpoint = {"case": path.name, "sealed": "RUNNING", "utc": latest["timestamp"], "acceptedVolumeTarget": total,
                  "newCommitsObserved": seen, "recentSeconds": round(elapsed,1), "recentCommitsPerSecond": round(last_rate,1),
                  "remainingSendSecondsAtRecentRate": round((total-seen)/last_rate) if last_rate > 0 else None,
                  "transactionSamples": n, "transactionLatencyBoundsMs": bounds,
                  "meanTransactionMs": round((b["timings"]["TRANSACTION"]["totalNanos"]-
                      a["timings"]["TRANSACTION"]["totalNanos"])/n/1e6, 2) if n else None,
                  "largestResortQueuePeak": queue_peak(q), "largestResortQueueLatest": queue_peak(q[-1:]),
                  "poolWaitersLatest": latest["jdbcPool"]["waiting"]}
    trace = samples(path / "guard/telemetry-observations.jsonl")
    if trace:
        checkpoint["guardSamples"] = len(trace)
        checkpoint["guardAgeMaxMs"] = round(max(row["ageMs"] for row in trace), 1)
        checkpoint["guardFreshSamples"] = sum(row["fresh"] for row in trace)
    if len(pg)>1:
        dt = (date(pg[-1]["utc"])-date(pg[0]["utc"])).total_seconds()
        checkpoint["pgQueriesPerSecond"] = round((pg[-1]["statementCalls"]-pg[0]["statementCalls"])/dt,1)
        checkpoint["pgPeakActiveConnections"] = max(item["activeConnections"] for item in pg)
    return checkpoint


def main():
    values = [item for name in ("baseline","stress","rate-check","endurance","stress-retry","stress-retry-2","baseline-retry") if (item := show(HERE / name))]
    for path in sorted(HERE.glob("tuning-*")):
        if checkpoint := show(path):
            values.append(checkpoint)
    current = next((value for value in reversed(values) if value["sealed"] == "RUNNING"), {})
    if current:
        with (HERE / "live-checkpoints.jsonl").open("a") as stream:
            stream.write(json.dumps(current)+"\n")
    print(json.dumps(values,indent=2))


if __name__ == "__main__":
    main()
