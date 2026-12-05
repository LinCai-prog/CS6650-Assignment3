"""Relate existing target, processing, database, client, and transport samples."""
from collections import defaultdict
import importlib.util
import json
from pathlib import Path
import re
import sys

HERE = Path(__file__).resolve().parent
spec = importlib.util.spec_from_file_location("audit", HERE / "analyze-aws.py")
audit = importlib.util.module_from_spec(spec)
spec.loader.exec_module(audit)


def cgroup_cpu(first, last):
    before, after = (row.get("service",{}).get("CPUUsageNSec", "") for row in (first,last))
    seconds = audit.epoch(last["utc"]) - audit.epoch(first["utc"])
    if before.isdecimal() and after.isdecimal() and int(after) >= int(before) and seconds > 0:
        return (int(after)-int(before))/1e9/seconds*100
    return None


def summarize_case(directory, mac):
    summary_file = directory / "summary.json"
    known = json.loads(summary_file.read_text()) if summary_file.is_file() else {}
    window = known.get("window")
    resources = {}
    for role in audit.HOST_TYPES:
        data = audit.rows(directory / f"{role}-host.jsonl")
        current = audit.slice_between(data, window["lo"], window["hi"]) if window else data[24:]
        if len(current) < 2:
            continue
        resources[role] = {**audit.host_stats(current,role),
                           "cgroupMeanCpuOneCorePct": cgroup_cpu(current[0],current[-1])}
    gc = [float(value) for value in re.findall(r"Pause.*? ([\d.]+)ms", (directory/"client-gc.log").read_text())]
    consumers = [json.loads(row.split("SKITRAK_METRICS ",1)[1]) for row in (directory/"consumer.log").read_text().splitlines()
                 if row.startswith("SKITRAK_METRICS ") and row.endswith("}")]
    conn = [row["jdbcPool"] for row in consumers]
    transport = directory / "telemetry-timing-summary.json"
    access = directory / "per-ingest-access.json"
    client = audit.slice_between(mac, window["lo"], window["hi"]) if window else []
    return {"case":directory.name, "measurementWindow":"main phase" if window else "live after warmup",
            "guestResources":resources,
            "rabbitDocker":audit.accesses(directory/"rabbit-docker.log",window),
            "writerPoolPeakActive":max((row["active"] for row in conn),default=None),
            "writerPoolPeakWaiting":max((row["waiting"] for row in conn),default=None),
            "httpClientLatencyOverall":known.get("latencies",{}).get("MAIN/201"),
            "clientCPUAndRSS": {"samples":len(client),
               "peakOneCorePct":max((row["cpuOneCorePct"] for row in client),default=None),
               "peakRssMiB":max((row["rssKiB"]/1024 for row in client),default=None)},
            "clientGC":audit.latency(gc),
            "transport":json.loads(transport.read_text()) if transport.is_file() else {},
            "perTargetAccess":json.loads(access.read_text())["statusCounts"] if access.is_file() else {},
            "perTargetHttpLatencyAvailable":False,"tomcatBusyThreadsAvailable":False,"brokerConfirmLatencyAvailable":False}


def main():
    mac = audit.mac_resource_samples()
    cases = sorted({path.parent for path in HERE.glob("*/db-host.jsonl")})
    # A benchmark folder only qualifies once all four initial streams and the sender log exist.
    available = [case for case in cases if (case/"client-gc.log").is_file() and
                 all((case/(role+"-host.jsonl")).is_file() for role in audit.HOST_TYPES)]
    summary = {case.name:summarize_case(case,mac) for case in available}
    (HERE/"infrastructure-layer-summary.json").write_text(json.dumps(summary,indent=2)+"\n")
    print(f"Compared observability from {len(summary)} AWS cases")


if __name__=="__main__":
    main()
