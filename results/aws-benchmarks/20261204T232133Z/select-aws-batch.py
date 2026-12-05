"""Apply the original local selection rule to the isolated five AWS tuning runs."""
from collections import Counter
from datetime import datetime
import importlib.util
import json
from pathlib import Path
import re
from statistics import median
import sys

HERE = Path(__file__).resolve().parent
ROOT = HERE.parents[2]
sys.path.insert(0, str(ROOT / "load-tests"))
from analyze_local import histogram, latency, choose, sustainable, write

PROFILES = json.loads((HERE / "profiles.json").read_text())["batchTuning"]
resource_spec = importlib.util.spec_from_file_location("aws_resources", HERE / "analyze-aws.py")
resources = importlib.util.module_from_spec(resource_spec)
resource_spec.loader.exec_module(resources)


def read(path):
    return json.loads(path.read_text())


def epoch(value):
    return datetime.fromisoformat(value).timestamp()


def summarize(profile):
    directory = HERE / ("tuning-" + profile["id"])
    result = read(directory / "result.json")
    assert result["status"] == "PASS"
    assert result["verification"]["persisted"] == 100000
    assert result["verification"]["payloadMatch"] and result["verification"]["aggregatesMatch"]
    assert result["verification"]["metricsApiPersisted"] == 100000
    main = result["verification"]["phases"]["MAIN"]
    lo, hi = main["firstSendMs"] / 1000, main["lastResponseMs"] / 1000
    seconds = hi - lo
    logs = (directory / "consumer.log").read_text().splitlines()
    all_consumer = [json.loads(line.split("SKITRAK_METRICS ", 1)[1]) for line in logs
                    if "SKITRAK_METRICS " in line and line.endswith("}")]
    assert all(sample["generation"] == 1 for sample in all_consumer)
    window = [sample for sample in all_consumer if lo + 2 <= epoch(sample["timestamp"]) <= hi]
    assert len(window) > 3
    first, last = window[0], window[-1]
    before, after = first["batch"], last["batch"]
    elapsed = epoch(last["timestamp"]) - epoch(first["timestamp"])
    rate = (after["confirmedEvents"] - before["confirmedEvents"] -
            after["alreadyPresentEvents"] + before["alreadyPresentEvents"]) / elapsed

    def changes(field):
        return Counter({key: value - before[field].get(key, 0) for key, value in after[field].items()})

    sizes = {int(size): count for size, count in (+changes("batchesBySize")).items()}
    totals = sum(sizes.values())
    triggers = {key: count for key, count in (+changes("batchesByTrigger")).items()}
    assert sum(triggers.values()) == totals
    bins = {2**idx / 1000: new - old for idx,(old,new) in enumerate(
            zip(before["transactionLatencyBins"], after["transactionLatencyBins"]))}
    assert min(bins.values()) >= 0
    assert sum(bins.values()) == totals
    timing = {}
    for key, final in after["timings"].items():
        start = before["timings"].get(key, {"samples": 0, "totalNanos": 0})
        count = final["samples"] - start["samples"]
        timing[key] = {"n": count, "meanMs": (final["totalNanos"] - start["totalNanos"]) / count / 1e6 if count else None}

    q_rows = [json.loads(line) for line in (directory / "queues.jsonl").read_text().splitlines() if line.endswith("}")]
    depths = [[q["messages_ready"] + q["messages_unacknowledged"] for q in row["queues"]
               if q["name"].startswith("resort.")] for row in q_rows if lo <= epoch(row["utc"]) <= hi]
    assert depths and all(len(sample) == 10 for sample in depths)
    totals_depth = list(map(sum, depths))
    band = max(1, len(totals_depth) // 4)
    log = (directory / "client.log").read_text()
    recovery = all_consumer[-1]["recovery"]
    summary = {
        "run": directory.name, "workload": {"suite": "tuning", "target": 600, "profile": profile},
        "window": {"seconds": seconds}, "commitPerSec": rate, "httpPerSec": main["count"] / seconds,
        "timing": timing, "transactionLatencyUpperBound": histogram(bins),
        "batch": {"count": totals, "mean": sum(key * count for key,count in sizes.items()) / totals,
                  "max": max(sizes), "sizePercentiles": histogram(sizes, "Events"),
                  "distribution": sizes, "triggerCounts": triggers},
        "queue": {"medianFirstQuarter": median(totals_depth[:band]), "medianLastQuarter": median(totals_depth[-band:]),
                  "p95Total": latency(totals_depth)["p95Ms"], "peakTotal": max(totals_depth),
                  "peakSingleResort": max(map(max,depths)), "sampleCount": len(depths)},
        "httpRetryLogLines": len(re.findall(r"(?m)^(?:HTTP (?:429|5\d\d) on attempt|Request attempt \d+ failed:)", log)),
        "recoveryAtEnd": recovery,
        "sqlTimingAvailable": (directory / "queries/summary.json").is_file(),
    }
    summary["selectionGatePass"] = sustainable(summary)
    summary["resources"] = {
        "host": {role: resources.host_stats(resources.slice_between(
            resources.rows(directory / f"{role}-host.jsonl"), lo, hi),role) for role in resources.HOST_TYPES},
        "postgres": resources.pg_stats(resources.slice_between(resources.rows(directory/"postgres.jsonl"),lo,hi)),
        "rabbitDocker": resources.accesses(directory/"rabbit-docker.log",{"lo":lo,"hi":hi}),
        "writerPoolPeakActive": max(row["jdbcPool"]["active"] for row in window),
        "writerPoolPeakWaiting": max(row["jdbcPool"]["waiting"] for row in window),
    }
    write(directory / "tuning-summary.json",summary)
    return summary


def graph(rows):
    import matplotlib
    matplotlib.use("Agg")
    import matplotlib.pyplot as plt

    local = read(HERE / "local-batch-comparison-verified.json")["profiles"]
    labels = [f'{row["batchSize"]:,}/{row["flushMs"]}' for row in local]
    x = list(range(len(rows)))
    fig, axes = plt.subplots(2, 2, figsize=(9.1, 5.1))
    metrics = (
        ("Unique commits per second", [row["sustainedCommitsPerSecond"] for row in local],
         [row["commitPerSec"] for row in rows]),
        ("Actual mean batch size", [row["actualMeanBatch"] for row in local], [row["batch"]["mean"] for row in rows]),
        ("Mean buffer wait (ms)", [row["meanBufferWaitingMs"] for row in local],
         [row["timing"]["BUFFER_WAIT"]["meanMs"] for row in rows]),
        ("JDBC p95 bucket upper bound (ms)", [row["jdbcLatencyUpperBoundsMs"]["p95Ms"] for row in local],
         [row["transactionLatencyUpperBound"]["p95Ms"] for row in rows]),
    )
    for panel, (title, old, new) in zip(axes.ravel(), metrics):
        panel.bar([i-.18 for i in x],old,.36,label="Local",color="#a5bccc")
        panel.bar([i+.18 for i in x],new,.36,label="AWS",color="#1f6089")
        panel.set_title(title,fontsize=10)
        panel.set_xticks(x,labels=labels,fontsize=8)
        panel.grid(axis="y",alpha=.20)
    axes[0,0].legend(frameon=False,fontsize=9)
    fig.supxlabel("Target event count / flush interval in milliseconds",fontsize=9)
    fig.tight_layout()
    output = HERE / "graphs"
    output.mkdir(exist_ok=True)
    fig.savefig(output / "local-vs-aws-batch.png",dpi=175)


def main():
    summaries = [summarize(profile) for profile in PROFILES]
    gates = [summary["run"] for summary in summaries if summary["selectionGatePass"]]
    if gates:
        decision = choose(summaries)
        state = "SELECTED"
    else:
        decision = None
        state = "NO_AWS_CANDIDATE_MET_SUSTAINABILITY_GATES"
    choice = {"status": state, "baselineProductionSetting": "b100-f100", "preferredAws": decision,
              "gatePassingRuns": gates, "methodology": "Identical persisted-count, rates, timing windows and selection rule as local",
              "profiles": summaries}
    write(HERE / "aws-batch-choice.json", choice)
    graph(summaries)
    print(json.dumps({"status": state, "preferredAws": choice["preferredAws"]}, indent=2))


if __name__ == "__main__":
    main()
