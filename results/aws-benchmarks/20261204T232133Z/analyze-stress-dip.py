"""Compare matched AWS stress intervals around the 370K checkpoint."""
from collections import Counter
import csv
from datetime import datetime, timezone
import gzip
import importlib.util
import json
from pathlib import Path
from statistics import mean

HERE = Path(__file__).resolve().parent
CASE = HERE / "stress-retry-2"
SPEC = importlib.util.spec_from_file_location("aws_audit", HERE / "analyze-aws.py")
audit = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(audit)
INTERVALS = (
    ("Before", "01:51:15", "01:52:15"),
    ("Dip", "01:52:15", "01:53:15"),
    ("After", "01:53:15", "01:54:15"),
)
CREDIT_HOSTS = {"i-086546c293df6a149": "db", "i-07532ccc443446e07": "processing",
                "i-0d702ca66b7832ef6": "ingest1", "i-0083b51aece3b1e2c": "ingest2"}


def stamp(value):
    return audit.epoch("2026-12-05T" + value + "+00:00")


def interval_rates(path, ranges):
    counters = {label: Counter() for label in ranges}
    outcomes = {label: [] for label in ranges}
    active = {label: Counter() for label in ranges}
    if not path:
        return {}, {}, {}
    opener = gzip.open if path.suffix == ".gz" else open
    with opener(path, "rt", newline="") as stream:
        for row in csv.DictReader(stream):
            sent = audit.epoch(row["timestamp"])
            responded = audit.epoch(row["responseTimestamp"])
            for label, (lo, hi) in ranges.items():
                start = max(lo,sent)
                finish = min(hi,responded)
                if finish > start:
                    active[label][start] += 1
                    active[label][finish] -= 1
                if lo <= sent < hi:
                    counters[label]["logicalSends"] += 1
                if lo <= responded < hi:
                    counters[label]["observedHttp" + row["statusCode"]] += 1
                    if row["statusCode"] == "201":
                        outcomes[label].append(float(row["latency"]))
    concurrency = {}
    for label,changes in active.items():
        lo, hi = ranges[label]
        occupied = 0
        peak = 0
        area = 0
        saturation_seconds = 0
        previous = lo
        for at, number in sorted(changes.items()):
            area += occupied * (at - previous)
            if occupied == 96:
                saturation_seconds += at - previous
            occupied += number
            peak = max(peak,occupied)
            previous = at
        assert occupied == 0 and peak <= 96
        concurrency[label] = {"mean":area/(hi-lo), "peak":peak, "all96Seconds":saturation_seconds}
    return counters, {label: audit.latency(values) for label,values in outcomes.items() if values}, concurrency


def rabbit_deltas(queues, lo, hi):
    data = {}
    for key in ("publish", "deliver", "ack", "redeliver"):
        rows = []
        for queue in queues:
            samples = queue["message_stats"][key + "_details"]["samples"]
            by_time = {row["timestamp"]: row["sample"] for row in samples}
            rows.append(by_time[round(hi * 1000)] - by_time[round(lo * 1000)])
        assert min(rows) >= 0, (key, lo, hi)
        data[key] = sum(rows)
    return data


def consumer_deltas(records, lo, hi):
    pair = [min(records, key=lambda row: abs(audit.epoch(row["timestamp"])-time))
            for time in (lo, hi)]
    first,last = pair
    elapsed = audit.epoch(last["timestamp"]) - audit.epoch(first["timestamp"])
    a,b = first["batch"], last["batch"]
    new = (b["confirmedEvents"] - a["confirmedEvents"]) - (b["alreadyPresentEvents"] - a["alreadyPresentEvents"])
    consumer_rows = audit.slice_between(records, lo, hi, "timestamp")
    jdbc = {
        "peakWaiting": max(row["jdbcPool"]["waiting"] for row in consumer_rows),
        "peakActive": max(row["jdbcPool"]["active"] for row in consumer_rows),
    }
    registered = 0
    sent = 0
    for resort, later in last["acks"].items():
        earlier = first["acks"][resort]
        assert earlier["channelOpen"] and later["channelOpen"]
        assert later["channelGeneration"] == earlier["channelGeneration"]
        acked = later["ackDeliveriesSent"] - earlier["ackDeliveriesSent"]
        assert acked >= 0
        sent += acked
        registered += acked + sum(later[key]-earlier[key] for key in ("trackedDeliveries","inFlightAckDeliveries"))
    bins = [b-a for a,b in zip(a["transactionLatencyBins"],b["transactionLatencyBins"])]
    return {"sampleStart": first["timestamp"], "sampleEnd": last["timestamp"], "seconds": elapsed,
            "newSwipeRows": new, "newSwipeRowsPerSecond": new / elapsed,
            "ackDeliveriesSent": sent, "registeredDeliveries": registered, "registeredPerSecond": registered/elapsed,
            "jdbc": jdbc, "txP95UpperMs": audit.latency([2**i / 1000 for i,count in enumerate(bins) for _ in range(count)])["p95Ms"]}


def host_window(role, lo, hi):
    data = audit.slice_between(audit.rows(CASE / (role + "-host.jsonl")), lo, hi)
    guest = audit.host_stats(data, role)
    return {key: guest[key] for key in ("meanCpuBusyPct","meanIoWaitPct","peakStealPct")}


def credit_window(lo,hi):
    path = HERE / "cloudwatch/credit-samples-normalized.csv"
    metrics = {}
    if not path.is_file():
        return metrics
    with path.open() as stream:
        for row in csv.DictReader(stream):
            start = audit.epoch(row["timestamp"])
            if start < hi and start + 300 > lo:
                metrics.setdefault(CREDIT_HOSTS[row["instanceId"]],{}).setdefault(row["metric"],[]).append(
                    {"bucketStart": row["timestamp"], "value": float(row["value"])})
    return metrics


def main():
    ranges = {label: (stamp(start),stamp(end)) for label,start,end in INTERVALS}
    peak = stamp("01:51:56")
    recovered = stamp("01:53:16")
    broker = audit.read(HERE / "stress-370k-broker-queue-history.json")["queues"]
    assert len(broker) == 10
    raw_csv = next(iter(sorted(CASE.glob("swipe_metrics_full.csv*"))),None)
    client, latencies, concurrency = interval_rates(raw_csv, ranges)
    access_path = CASE / "per-ingest-access.json"
    access = audit.read(access_path)["targets"] if access_path.is_file() else {}
    queues = audit.rows(CASE / "queues.jsonl")
    recovery = []
    for sample in queues:
        t = audit.epoch(sample["utc"])
        if peak - 5 <= t <= peak + 7 or recovered-2 <= t <= recovered+1:
            resort = next(row for row in sample["queues"] if row["name"]=="resort.4")
            depths = [row["messages_ready"]+row["messages_unacknowledged"] for row in sample["queues"]]
            recovery.append({"brokerUtc":sample["utc"],"writerUtc":sample["receivedUtc"],
                             "resort4":resort,"maxResort":max(depths),"allResorts":sum(depths)})
    consumers = [json.loads(line.split("SKITRAK_METRICS ",1)[1]) for line in (CASE/"consumer.log").read_text().splitlines()
                 if "SKITRAK_METRICS " in line and line.endswith("}")]
    ids = {"01:51:56.130Z","01:51:57.128Z","01:53:16.232Z"}
    selected_samples = [row for row in recovery if row["brokerUtc"].split("T")[1] in ids]
    assert [row["maxResort"] for row in selected_samples] == [141,8,10]
    postgres = audit.rows(CASE / "postgres.jsonl")
    mac = audit.mac_resource_samples()
    intervals = {}
    for label,(lo,hi) in ranges.items():
        hosts = {role:host_window(role,lo,hi) for role in audit.HOST_TYPES}
        pg = audit.pg_stats(audit.slice_between(postgres,lo,hi))
        client_resources = audit.slice_between(mac,lo,hi)
        targets = {name:sum(row.get("201",0) for point,row in info["bySecond"].items() if lo<=audit.epoch(point)<hi)
                   for name,info in access.items()}
        intervals[label] = {"startUtc":datetime.fromtimestamp(lo,timezone.utc).isoformat(),
                            "endUtc":datetime.fromtimestamp(hi,timezone.utc).isoformat(),
                            "client": client.get(label), "client201": latencies.get(label),
                            "clientOccupiedWorkers":concurrency.get(label),
                            "tomcat201Counts":targets, "broker":rabbit_deltas(broker,lo,hi),
                            "consumer":consumer_deltas(consumers,lo,hi),
                            "postgres":pg,"host":hosts,
                            "clientMeanPctOneCore":mean(row["cpuOneCorePct"] for row in client_resources) if client_resources else None,
                            "cloudWatchOverlappingBuckets":credit_window(lo,hi)}
    context = {"intervals":intervals,"queueRecoverySamples":recovery,
               "stageDefinitions":{"logicalSends":"timestamp before SwipeSender, per unique logical request including any retries",
                  "observedHttp201":"client responseTimestamp, status 201",
                  "Tomcat201":"Tomcat 9.0.124 AccessLogValve %t response-end time in whole seconds, with final status 201",
                  "broker":"deltas of ten resort queue management cumulative counters, 5-second grid with delayed step changes",
                  "consumer":"nearest two-second cumulative durable-confirmation samples, minus already-present events",
                  "transactions":"PostgreSQL xact_commit is database-wide and includes reads; consumer totals measure newly persisted swipes"}}
    (HERE/"stress-370k-dip.json").write_text(json.dumps(context,indent=2)+"\n")
    print(json.dumps(intervals,indent=2))


if __name__ == "__main__":
    main()
