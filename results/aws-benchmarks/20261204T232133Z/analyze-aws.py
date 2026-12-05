"""Derive AWS report metrics and graphs from saved run evidence."""
from collections import defaultdict
from datetime import datetime
import csv
import gzip
import json
import math
from pathlib import Path
import re
from statistics import mean, median
import sys

HERE = Path(__file__).resolve().parent
ROOT = HERE.parents[2]
sys.path.insert(0, str(ROOT / "load-tests"))
from analyze_local import last_window, latency, memory_mib, write

CASES = ("baseline", "stress", "rate-check", "endurance", "stress-retry", "stress-retry-2", "baseline-retry")
HOST_TYPES = {"db": ("t3.large", 36), "processing": ("t3.large", 36),
              "ingest1": ("t3.medium", 24), "ingest2": ("t3.medium", 24)}


def read(path):
    return json.loads(path.read_text())


def rows(path):
    with path.open() as stream:
        return [json.loads(line) for line in stream if line.endswith("\n") and line.startswith("{")]


def epoch(value):
    return datetime.fromisoformat(value).timestamp()


def mac_resource_samples():
    samples = {}
    for name in ("load-client-resources.jsonl", "load-client-resources-later.jsonl"):
        path = HERE / name
        if path.is_file():
            for sample in rows(path):
                samples[(sample["utc"], sample["pid"])] = sample
    return sorted(samples.values(), key=lambda sample: epoch(sample["utc"]))


def graph_bounds(summary, part):
    return summary["window"][part] if summary["window"] else None


def slice_between(data, lo, hi, field="utc"):
    if lo is None or hi is None:
        return data
    return [row for row in data if lo <= epoch(row[field]) <= hi]


def linux_cpu(raw):
    fields = list(map(int, raw.splitlines()[0].split()[1:9]))
    return sum(fields), sum(fields[i] for i in (0, 1, 2, 5, 6)), fields[4], fields[7]


def cpu_pair(previous, row):
    a = linux_cpu(previous["procStat"])
    b = linux_cpu(row["procStat"])
    ticks = b[0] - a[0]
    return [(b[i] - a[i]) / ticks if ticks > 0 else 0 for i in (1, 2, 3)]


def ram(row):
    value = re.search(r"(?m)^MemAvailable:\s+(\d+) kB", row["meminfo"])
    return int(value[1]) / 1024


def service_mem(row):
    value = row.get("service", {}).get("MemoryCurrent", "")
    return int(value) / 2**20 if value.isdecimal() else None


def block_devices(sample):
    values = {}
    for line in sample["diskstats"].splitlines():
        fields = line.split()
        if len(fields) >= 14 and re.fullmatch(r"(?:nvme\d+n\d+|[sx]vd[a-z]+|sd[a-z]+)", fields[2]):
            values[fields[2]] = [int(fields[i]) for i in (3, 5, 6, 7, 9, 10, 12)]
    return values


def interface_bytes(sample):
    values = {}
    for line in sample["netDev"].splitlines():
        if ":" not in line:
            continue
        name, _, counts = line.partition(":")
        if name.strip().startswith(("en", "eth")):
            fields = counts.split()
            values[name.strip()] = int(fields[0]), int(fields[8])
    return values


def io_stats(data, window):
    start, end = block_devices(data[0]), block_devices(data[-1])
    totals = defaultdict(int)
    for name in start.keys() & end.keys():
        for i, (before, after) in enumerate(zip(start[name], end[name])):
            totals[i] += after - before
    fields = ["reads", "readSectors", "readTotalMs", "writes", "writeSectors", "writeTotalMs", "busyMs"]
    block = dict(zip(fields, [totals[i] for i in range(7)]))
    seconds = window * 60
    block["readMiBPerSecond"] = block["readSectors"] * 512 / 2**20 / seconds
    block["writeMiBPerSecond"] = block["writeSectors"] * 512 / 2**20 / seconds
    block["meanReadMs"] = block["readTotalMs"] / block["reads"] if block["reads"] else None
    block["meanWriteMs"] = block["writeTotalMs"] / block["writes"] if block["writes"] else None
    first, last = interface_bytes(data[0]), interface_bytes(data[-1])
    net = {name: {"rxMiBPerSecond": (last[name][0]-first[name][0])/2**20/seconds,
                  "txMiBPerSecond": (last[name][1]-first[name][1])/2**20/seconds}
           for name in first.keys() & last.keys()}
    return block, net


def host_stats(data, name):
    if len(data) < 2:
        return {}
    pairs = list(zip(data, data[1:]))
    series = [cpu_pair(a, b) for a, b in pairs]
    window = (epoch(data[-1]["utc"]) - epoch(data[0]["utc"])) / 60
    instance, earned_per_hour = HOST_TYPES[name]
    busy, iowait, steal = zip(*series)
    mem = [service_mem(r) for r in data if service_mem(r) is not None]
    decile = max(len(mem) // 10, 1)
    used = sum((epoch(b["utc"]) - epoch(a["utc"])) / 60 * v * 2 for (a, b), v in zip(pairs, busy))
    free = [next(iter(row["diskSpace"].values()))["free"] / 2**30 for row in data]
    block, net = io_stats(data, window)
    return {"guestBlockDevices": block, "guestNetworkInterfaces": net, "instanceType": instance, "samples": len(data), "meanCpuBusyPct": 100 * mean(busy),
            "p95CpuBusyPct": latency([100 * p for p in busy])["p95Ms"],
            "peakCpuBusyPct": 100 * max(busy), "meanIoWaitPct": 100 * mean(iowait),
            "peakIoWaitPct": 100 * max(iowait), "peakStealPct": 100 * max(steal),
            "guestCreditEstimateUsed": used, "theoreticalCreditsEarned": earned_per_hour * window / 60,
            "minMemAvailableMiB": min(ram(row) for row in data), "minRootFreeGiB": min(free),
            "servicePeakMiB": max(mem) if mem else None,
            "serviceFirstDecileMiB": median(mem[:decile]) if mem else None,
            "serviceLastDecileMiB": median(mem[-decile:]) if mem else None,
            "rootFreeDeltaGiB": free[-1] - free[0],
            "serviceRestartsObserved": sorted({r["service"].get("NRestarts") for r in data if r["service"].get("NRestarts")})}


def pg_stats(samples):
    if len(samples) < 2:
        return {}
    assert samples[0]["statsReset"] == samples[-1]["statsReset"], "PostgreSQL counters were reset"
    dt = epoch(samples[-1]["utc"]) - epoch(samples[0]["utc"])
    delta = {key: samples[-1][key] - samples[0][key] for key in (
        "statementCalls", "blocksHit", "blocksRead", "lockWaiters", "instanceReadBytes", "instanceWriteBytes",
        "instanceReadMs", "instanceWriteMs", "databaseReadMs", "databaseWriteMs", "deadlocks", "rollbackCount")}
    window_blocks = delta["blocksHit"] + delta["blocksRead"]
    return {**delta, "samples": len(samples), "queriesPerSecond": delta["statementCalls"] / dt,
            "databaseBlockHitPct": 100 * delta["blocksHit"] / window_blocks if window_blocks else None,
            "peakActiveConnections": max(row["activeConnections"] for row in samples),
            "peakConnections": max(row["connections"] for row in samples),
            "peakLockWaiters": max(row["lockWaiters"] for row in samples),
            "maximumSampledLockWaitAgeMs": max(row["maxWaitingQueryAgeMs"] for row in samples),
            "instanceReadMiBPerSec": delta["instanceReadBytes"] / 2**20 / dt,
            "instanceWriteMiBPerSec": delta["instanceWriteBytes"] / 2**20 / dt}


def accesses(path, window):
    if not path.exists():
        return {}
    pages = []
    stamp = None
    for line in path.read_text().splitlines():
        if line.endswith("Z"):
            stamp = line
        elif line.startswith("{") and stamp:
            entry = json.loads(line)
            pages.append({"utc": stamp, "cpu": float(entry["CPUPerc"].rstrip("%")),
                          "memory": memory_mib(entry["MemUsage"].split(" / ")[0].strip())})
    pages = slice_between(pages, window["lo"], window["hi"]) if window else pages
    if not pages:
        return {}
    return {"samples": len(pages), "meanOneCoreCpuPct": mean(p["cpu"] for p in pages),
            "peakOneCoreCpuPct": max(p["cpu"] for p in pages), "peakMemoryMiB": max(p["memory"] for p in pages)}


def summarize(directory):
    result = read(directory / "result.json")
    if "verification" not in result:
        return result
    main = result["verification"].get("phases", {}).get("MAIN")
    window = {"lo": main["firstSendMs"] / 1000, "hi": main["lastResponseMs"] / 1000} if main else None
    flattened_log = (directory / "client.log").read_text()
    status = result["status"]
    resource = {}
    for name in HOST_TYPES:
        local = rows(directory / (name + "-host.jsonl"))
        resource[name] = host_stats(slice_between(local, window["lo"], window["hi"]) if window else local, name)
    pg = rows(directory / "postgres.jsonl")
    pg = slice_between(pg, window["lo"], window["hi"]) if window else pg
    with (directory / "http-response-latencies.csv").open("w") as output:
        log_csv = csv.writer(output)
        log_csv.writerow(("phase", "status", "samples", "p50Ms", "p95Ms", "p99Ms", "maxMs"))
        measured = defaultdict(list)
        files = [directory / "swipe_metrics_full.csv.gz", directory / "swipe_metrics_full_partial.csv.gz"]
        from itertools import chain
        for file in files:
            if file.exists():
                with gzip.open(file, "rt") as stream:
                    for row in csv.DictReader(stream):
                        measured[(row["phase"], row["statusCode"])].append(float(row["latency"]))
        for (phase, code), times in measured.items():
            q = latency(times)
            log_csv.writerow((phase, code, *(q[key] for key in ("n", "p50Ms", "p95Ms", "p99Ms", "maxMs"))))
    http = {f"{phase}/{code}": latency(times) for (phase, code), times in measured.items()}
    seconds = window["hi"] - window["lo"] if window else None
    summary = {**result, "window": window, "clientMainSeconds": seconds,
               "verifiedHttpRps": main["count"]/seconds if main and seconds else None,
               "latencies": http, "websocket": last_window(flattened_log),
               "httpRetryLogLines": len(re.findall(r"(?m)^(?:HTTP (?:429|5\d\d) on attempt|Request attempt \d+ failed:)", flattened_log)),
               "postgres": pg_stats(pg), "ec2Linux": resource,
               "rabbitDocker": accesses(directory / "rabbit-docker.log", window)}
    if window:
        client = slice_between(mac_resource_samples(), window["lo"], window["hi"])
        if client:
            summary["localLoadClient"] = {"samples": len(client),
                "peakRssMiB": max(row["rssKiB"] for row in client) / 1024,
                "peakOneCoreCpuPct": max(row["cpuOneCorePct"] for row in client)}
    consumer = [json.loads(line.split("SKITRAK_METRICS ", 1)[1]) for line in (directory / "consumer.log").read_text().splitlines()
                if "SKITRAK_METRICS " in line and line.endswith("}")]
    consumer_main = slice_between(consumer, window["lo"], window["hi"], "timestamp") if window else consumer
    trace_path = directory / "guard/telemetry-observations.jsonl"
    if trace_path.is_file():
        observations = rows(trace_path)
        if observations:
            source_intervals = [(epoch(b["brokerUtc"])-epoch(a["brokerUtc"]))*1000 for a,b in zip(observations, observations[1:])]
            client_intervals = [(b["clientMonotonicSeconds"]-a["clientMonotonicSeconds"])*1000
                                for a,b in zip(observations, observations[1:])]
            summary["guardTelemetry"] = {"implementation": "buffer-aware guard with source and client timestamps",
                "staleTimeoutSeconds": 5, "queueThreshold": 1000, "samples": len(observations),
                "staleObservations": sum(not row["fresh"] for row in observations),
                "brokerIntervalMaxMs": max(source_intervals, default=0),
                "clientIntervalMaxMs": max(client_intervals, default=0),
                "observationAgeMs": latency([row["ageMs"] for row in observations]),
                "lastBrokerUtc": observations[-1]["brokerUtc"], "lastClientObservedUtc": observations[-1]["clientObservedUtc"]}
            forwarded = {epoch(row["utc"]): epoch(row["receivedUtc"]) for row in rows(directory / "queues.jsonl")
                         if "receivedUtc" in row}
            matches = [(row, forwarded[epoch(row["brokerUtc"])]) for row in observations
                       if epoch(row["brokerUtc"]) in forwarded]
            if matches:
                broker_to_forwarder = [1000*(arrival-epoch(row["brokerUtc"])) for row,arrival in matches]
                forwarder_to_guard = [1000*(epoch(row["clientObservedUtc"])-arrival) for row,arrival in matches]
                row, arrival = max(matches, key=lambda pair: pair[0]["ageMs"])
                summary["guardTelemetry"]["transportSplit"] = {"pairedSamples": len(matches),
                    "brokerToLocalWriterMs": latency(broker_to_forwarder),
                    "localWriterToGuardMs": latency(forwarder_to_guard),
                    "largestObservation": {"brokerUtc": row["brokerUtc"], "totalMs": row["ageMs"],
                        "brokerToLocalWriterMs": 1000*(arrival-epoch(row["brokerUtc"])),
                        "localWriterToGuardMs": 1000*(epoch(row["clientObservedUtc"])-arrival)}}
    else:
        summary["guardTelemetry"] = {"implementation": "original one-row guard",
            "staleTimeoutSeconds": 5, "queueThreshold": 1000, "samples": None}
    summary["queueDepthLast"] = read(directory / "rabbit-queues.json")
    if len(consumer_main) >= 2:
        first, last = consumer_main[0]["acks"], consumer_main[-1]["acks"]
        frames = sum(v["ackFramesSent"] - first[key]["ackFramesSent"] for key, v in last.items())
        deliveries = sum(v["ackDeliveriesSent"] - first[key]["ackDeliveriesSent"] for key, v in last.items())
        flat = [slot for row in consumer_main for slot in row["acks"].values()]
        summary["rabbitAcks"] = {"meanAckBatch": deliveries / frames if frames else None,
                                "peakCompletedUnacked": max(r["completedUnacknowledged"] for r in flat),
                                "peakPrefetchFraction": max(r["trackedDeliveries"] / r["prefetch"] for r in flat)}
    write(directory / "summary.json", summary)
    return summary


def plots(summaries):
    import matplotlib
    matplotlib.use("Agg")
    import matplotlib.pyplot as plt

    output = HERE / "graphs"
    output.mkdir(exist_ok=True)
    for name, summary in summaries.items():
        window = summary.get("window")
        if not window:
            continue
        directory = HERE / name
        lo, hi = window["lo"], window["hi"]
        fig, axes = plt.subplots(2, 2, figsize=(9.5, 4.65), sharex=True)
        qs = slice_between(rows(directory / "queues.jsonl"), lo, hi)
        queue_max = [max(q["messages_ready"] + q["messages_unacknowledged"] for q in row["queues"]
                     if q["name"].startswith("resort.")) for row in qs]
        queues_all = [sum(q["messages_ready"] + q["messages_unacknowledged"] for q in row["queues"]
                      if q["name"].startswith("resort.")) for row in qs]
        x = [(epoch(row["utc"]) - lo) / 60 for row in qs]
        axes[0, 0].plot(x, queues_all, color="#7995a9", label="Total")
        axes[0, 0].plot(x, queue_max, color="#1b5b87", label="Largest resort")
        axes[0, 0].set_ylabel("RabbitMQ messages")
        axes[0, 0].legend(fontsize=7)
        for label in HOST_TYPES:
            linux = slice_between(rows(directory / (label + "-host.jsonl")), lo, hi)
            pairs = list(zip(linux, linux[1:]))
            axes[0, 1].plot([(epoch(b["utc"]) - lo)/60 for _, b in pairs], [100*cpu_pair(a,b)[0] for a,b in pairs],
                            label=label)
            axes[1, 1].plot([(epoch(row["utc"]) - lo)/60 for row in linux], [service_mem(row) for row in linux],
                            label=label)
        axes[0, 1].set_ylabel("Guest CPU busy (%)")
        axes[0, 1].legend(fontsize=7, ncol=2)
        axes[1, 1].set_ylabel("Service memory (MiB)")
        pg = slice_between(rows(directory / "postgres.jsonl"), lo, hi)
        pairs = list(zip(pg, pg[1:]))
        for key, label in (("instanceReadBytes","Read"), ("instanceWriteBytes","Write")):
            rates = [(b[key] - a[key]) / ((epoch(b["utc"]) - epoch(a["utc"])) * 2**20) for a, b in pairs]
            axes[1, 0].plot([(epoch(b["utc"])-lo)/60 for _,b in pairs], rates, label=label)
        axes[1, 0].set_ylabel("PG I/O (MiB/s)")
        axes[1, 0].legend(fontsize=7)
        for ax in axes[1]:
            ax.set_xlabel("Minutes in main phase")
        for ax in axes.ravel():
            ax.grid(alpha=0.2)
        fig.suptitle(f"Assignment 3 AWS {name} - main phase")
        fig.tight_layout()
        fig.savefig(output / f"{name}-resources.png", dpi=165)
        plt.close(fig)
    good = [(name, result) for name, result in summaries.items() if result["status"] == "PASS"]
    if good:
        fig, ax = plt.subplots(figsize=(8.4, 3))
        x = range(len(good))
        ax.bar([i-.17 for i in x], [r["targetRps"] for _,r in good], .34, label="Offered", color="#a1bdca")
        ax.bar([i+.17 for i in x], [r["writePath"]["meanSustainedMainCommitsPerSecond"] for _,r in good],
               .34, label="Unique commits/s", color="#1b5b87")
        ax.set_xticks(list(x), labels=[name.title() for name,_ in good])
        ax.set_ylabel("Events per second")
        ax.legend(frameon=False)
        ax.grid(axis="y", alpha=0.2)
        fig.tight_layout()
        fig.savefig(output / "throughput.png", dpi=165)
        plt.close(fig)

    points = sorted(((row["targetRps"], row) for row in summaries.values()
                     if row["status"] == "PASS" and "writePath" in row and "MAIN/201" in row["latencies"]),
                    key=lambda point: point[0])
    if len(points) >= 2:
        offered = [rate for rate, _ in points]
        figure, (ax, depth) = plt.subplots(1, 2, figsize=(8.4, 3))
        ax.plot(offered, [r["latencies"]["MAIN/201"]["p95Ms"] for _, r in points],
                marker="o", color="#1b5b87", label="HTTP p95")
        ax.plot(offered, [r["writePath"]["transactionLatencyUpperMs"]["p95UpperMs"] for _, r in points],
                marker="o", color="#b38648", label="JDBC p95 upper")
        depth.plot(offered, [r["writePath"]["peakResortQueueDepth"] for _, r in points],
                   marker="o", color="#1b5b87")
        ax.set_ylabel("Latency (ms)")
        ax.legend(frameon=False, fontsize=8)
        depth.set_ylabel("Peak messages in one resort")
        for panel in (ax, depth):
            panel.set_xlabel("Offered swipes/s")
            panel.set_xticks(offered)
            panel.grid(alpha=0.2)
        figure.tight_layout()
        figure.savefig(output / "degradation.png", dpi=165)
        plt.close(figure)


def main():
    snapshots = {name: summarize(HERE / name) for name in CASES if (HERE / name / "result.json").exists()}
    write(HERE / "aws-summary.json", snapshots)
    if "--no-graphs" not in sys.argv:
        plots(snapshots)


if __name__ == "__main__":
    main()
