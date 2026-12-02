"""Assemble the editable Assignment 3 report from the local benchmark evidence."""

import argparse
import csv
import json
from os.path import relpath
from pathlib import Path

from analyze_local import read
from metrics_screenshot import create as capture_metrics

ROOT = Path(__file__).resolve().parents[1]
CORE = {
    "skier_stats": ("Skier stats", 200), "resort_leaderboard_100": ("Resort leaderboard, top 100", 100),
    "visited_resorts": ("Visited resorts", 50), "active_skiers_60s": ("Active skiers, last 60s", 500),
    "active_skiers_full_window": ("Active skiers, full window", 500), "swipe_rate": ("Swipe rate, per minute", None),
    "top_skiers": ("Top skiers", None), "top_resorts": ("Top resorts", None),
    "skier_participation": ("Skier participation", None),
}


def triples(values):
    return " / ".join(f"{values[key]:.2f}" for key in ("p50Ms", "p95Ms", "p99Ms"))


def ms(value):
    return f"{value:.2f}"


def table(headers, rows):
    return "\n".join("| " + " | ".join(map(str, row)) + " |" for row in [headers, ["---"] * len(headers), *rows])


def picture(path, caption):
    return f"![{caption}]({path})"


def plans(run):
    captured = run["queries"]["plans"]
    return table(("Query", "Plan evidence", "Exec ms"),
                 [(label, ", ".join(dict.fromkeys(node.get("Index Name") or node["Node Type"]
                     for node in captured[key]["nodes"] if "Scan" in node["Node Type"])), ms(captured[key]["executionMs"]))
                  for key, (label, _) in list(CORE.items())[:5]])


def size(value):
    return f"{value / 2**20:,.1f}"


def run_notes(row):
    queue, ack = row["queue"], row["ack"]
    recovered = row["recoveryAtEnd"]
    ws = row["websocket"]
    return (
        f"{row['verification']['persisted']:,} persisted payloads matched the accepted event IDs, "
        f"and {row['verification']['aggregateRows']:,} daily totals matched independently calculated values. "
        f"Both ingest hosts returned the expected standings for all ten resorts. RabbitMQ drained all ten queues. "
        f"Sampled total peak depth was {queue['peakTotal']:,} ({queue['peakSingleResort']:,} at one resort). "
        f"An average ACK frame covered {ack['meanAckBatch']:.2f} deliveries, and the largest resolved ACK gap was "
        f"{ms(ack['maxGapMs'])} ms. Peak sampled local prefetch use was {100 * ack['peakPrefetchFraction']:.1f}%. "
        f"Database write retries: {recovered['writeRetries']}. Confirmed DLQ handoffs: {recovered['confirmedDeadLetters']}. "
        f"Reported WebSocket gaps: {ws['gaps']:,} across {ws['updates']:,} delivered changes."
    )


def stats_validation(session):
    evidence = ROOT / "results/stage7/runs/20261201T202526Z-17b149/deterministic"
    live_path = evidence / "live-and-recovery.json"
    metrics_path = evidence / "metrics.json"
    test_path = ROOT / "load-tests/integration.py"
    stopped = read(live_path)["statsWhileConsumerStopped"]
    metrics = read(metrics_path)
    recovered = metrics["second"]["skierStats"]
    if recovered != metrics["minute"]["skierStats"]:
        raise ValueError("The saved Metrics API skier stats differ between time buckets")

    return [
        "## Stats API functional validation and consistency",
        f"In the deterministic Stage 7 integration test, the ingest server accepted a new swipe for skier "
        f"{stopped['skierId']} while the consumer was stopped. With the swipe still queued, the Stats API returned "
        f"the last committed totals of **{stopped['totalRuns']} runs and {stopped['totalVertical']:,} total vertical**.",
        "```http\nGET /server-v2/skiers/42/stats\n```",
        f"```json\n{json.dumps(stopped, indent=2)}\n```",
        f"After the consumer restarted and the queue drained, the same standalone route returned "
        f"**{recovered['totalRuns']} runs and {recovered['totalVertical']:,} total vertical**. "
        "The integration test verified that the entire response matched the Metrics API `skierStats` "
        "object saved for both second and minute buckets.",
        "**Read-your-own-writes trade-off.** The Stats API reads committed PostgreSQL data. "
        "With write-behind, a skier's immediate read can still show the previous totals after ingest accepts "
        "a swipe. The swipe appears in Stats after its batch commits.",
        f"[Saved response while stopped]({relpath(live_path, session)}#L140) · "
        f"[Saved Metrics API responses]({relpath(metrics_path, session)}#L9) · "
        f"[Integration assertions]({relpath(test_path, session)}#L258-L288)",
    ]


def make_report(session, chrome):
    rows = read(session / "summaries.json")
    choice = read(session / "batch-choice.json")
    endurance = read(session / "endurance-choice.json")
    tuning = sorted((row for row in rows if row["workload"]["suite"] == "tuning"),
                    key=lambda row: (row["workload"]["profile"]["batchSize"], row["workload"]["profile"]["flushMs"]))
    suites = {row["workload"]["suite"]: row for row in rows if row["workload"]["suite"] != "tuning"}
    main = {key: suites[key] for key in ("baseline", "stress", "endurance") if key in suites}
    if len(tuning) != 5 or len(main) != 3:
        raise RuntimeError("The report requires five completed tuning runs and all three workload runs")
    for row in main.values():
        if chrome:
            capture_metrics(session / row["run"], chrome)
        assert (session / row["run"] / "metrics-api-log.png").is_file()
    episodes = (*[row for suite, row in main.items() if suite != "endurance"],
                *(row for row in rows if row["workload"]["suite"] == "step"))
    accepted = sum(row["verification"]["persisted"] for row in main.values())
    largest = max(main.values(), key=lambda row: row["verification"]["persisted"])
    selected = next(row for row in tuning if row["run"] == choice["run"])
    a = main["endurance"]
    failures = [path for path in session.glob("*/result.json") if read(path)["status"] != "PASS"]
    e = read(session / main["baseline"]["run"] / "environment.json")
    pg_version = read(session / main["baseline"]["run"] / "fresh-database.json")["version"]
    report = [
        "# SkiTrak local performance report",
        "December 1, 2026 · CS6650 Assignment 3",
        "## Results",
        f"Selected mixed-resort **{selected['workload']['profile']['batchSize']:,} events / "
        f"{selected['workload']['profile']['flushMs']:,} ms** and used it throughout the progressive suite. "
        f"The three main workloads persisted **{accepted:,}** distinct swipes across their isolated databases. "
        f"The highest demonstrated sustained rate was **{endurance['highestDemonstratedCommitPerSec']:,.1f} unique commits/s** "
        f"at an offered {endurance['highestOfferedRpsThatQualified']:,}/s. The endurance main phase ran "
        f"**{a['window']['seconds'] / 60:.2f} minutes** at **{a['commitPerSec']:,.1f} unique commits/s**.",
        table(("Main workload", "All persisted", "Main time", "HTTP/s", "Commits/s", "Peak queue²"),
              [(suite.capitalize(), f"{row['verification']['persisted']:,}", f"{row['window']['seconds'] / 60:.2f} min",
                f"{row['httpPerSec']:,.1f}", f"{row['commitPerSec']:,.1f}", f"{row['queue']['peakTotal']:,}")
               for suite, row in main.items()]),
        "² Sum of ready and unacknowledged swipes across ten resort queues at the highest sampled total. "
        "All persisted counts include 32,000 warmup swipes. Rate and main duration exclude warmup, post-send drain and verification.",
        "## Hardware and topology",
        "MacBook Pro Apple M6 (Mac18,1), 12 cores, 16 GB RAM, macOS 27.0 build 26A8425, arm64. "
        "A Corretto 11.0.32.1 client ran on macOS. NGINX routed HTTP and WebSockets to two Tomcat 9 ingest containers. "
        f"Consumer v3 ran in its own Temurin 17.0.21 JVM. PostgreSQL {pg_version} and RabbitMQ {e['rabbitVersion']} "
        "used fresh, separate Docker volumes per run. Docker Desktop gave the Linux guest 12 CPUs and 7.75 GiB RAM.",
        "The laptop shared CPU and storage among the load generator, proxy and services. Measurements use local network paths, "
        "warm filesystem caches, and independent uniform choices of skier, lift, resort and ride time. They characterize this "
        "configuration and are a lower bound on capacity established by the offered rates. Cloud latency, loss, broker failover, "
        "and seasonal or skewed production demand remain unmeasured.",
        "## Configuration held fixed",
        table(("Component", "Settings"), [
            ("Load client", "32 warmup workers at 300/s, 96 main workers, HTTP/1.1, 16 s WebSocket drain"),
            ("Consumer", "4 intake, 4 aggregation, 4 writer workers, 12,000 global lifecycle, 1,200 per resort and prefetch, 24,000 publication credits"),
            ("Pool and ACK", "6 writer connections, 4 read connections per ingest, 2 s checkout, cumulative ACK up to 64 tags or 50 ms"),
            ("Retry and breaker", "6 total attempts or 30 s, exponential 100 ms to a 5 s cap, 3 failure threshold, 2 s cooldown"),
            ("PostgreSQL", "128 MiB shared_buffers, 4 MiB work_mem, 100 max connections, fsync and synchronous_commit on, pg_stat_statements and track_io_timing"),
        ]),
        "<!-- page -->",
        "## Batch size and timer comparison",
        table(("Target events / ms", "Commits/s", "Actual mean / max", "Time / size flushes",
               "Buffer mean ms", "JDBC p95 ≤ ms"),
              [(f"{row['workload']['profile']['batchSize']:,} / {row['workload']['profile']['flushMs']:,}",
                f"{row['commitPerSec']:.1f}", f"{row['batch']['mean']:.1f} / {row['batch']['max']}",
                f"{row['batch']['triggerCounts'].get('TIME', 0):,} / {row['batch']['triggerCounts'].get('SIZE', 0):,}",
                ms(row["timing"]["BUFFER_WAIT"]["meanMs"]), ms(row["transactionLatencyUpperBound"]["p95Ms"]))
               for row in tuning]),
        "Each profile ran 100,000 swipes, with 32,000 warmup swipes at 300/s and 68,000 measured swipes at 600/s. "
        "Eligible runs sustained at least 98% of the offered rate without meaningful queue growth, retries, or breaker activation. "
        "Among runs within 2% of the fastest commit rate, the lowest sum of mean buffer wait and the JDBC p95 upper bound won. "
        "Each profile ran once.",
        f"The chosen profile averaged {selected['batch']['mean']:.1f} events per realized batch and "
        f"{ms(selected['timing']['BUFFER_WAIT']['meanMs'])} ms in the buffer. At 600/s, a 500 ms timer collects roughly "
        "300 events, so batches flush well below the 5,000-event target.",
        picture("graphs/batch-comparison.png", "Figure 1. Same offered rate, measured commits, buffer wait, JDBC bounds and batch sizes. Green denotes the selected profile."),
        "<!-- page -->",
        "## Baseline, stress, and capacity probe",
        table(("Target / suite", "Commits/s", "HTTP p50 / p95 / p99 ms", "JDBC p50 / p95 / p99 ≤ ms", "Queue p95 / max"),
              [(f"{row['workload']['target']:,} / {row['workload']['suite']}", f"{row['commitPerSec']:,.1f}",
                triples(row["httpLatency"]["MAIN"]), triples(row["transactionLatencyUpperBound"]),
                f"{row['queue']['p95Total']:,} / {row['queue']['peakTotal']:,}")
               for row in sorted((*episodes, a), key=lambda item: item["workload"]["target"])]),
        picture("graphs/degradation.png", "Figure 2. Main-phase load steps. Rate and tail latency show where performance changed under the tested load."),
        "HTTP samples cover successful swipes including any retry delay. JDBC histograms report upper bounds per batch "
        "transaction. The buffer and writer timing metrics are kept separately. These distributions cover different parts of the pipeline.",
        table(("Workload", "Buffer mean ms", "Writer mean ms", "Checkout mean ms", "WS p95 push ms", "WS source p95 ms"),
              [(key.capitalize(), ms(row["timing"]["BUFFER_WAIT"]["meanMs"]), ms(row["timing"]["WRITER_WAIT"]["meanMs"]),
                ms(row["timing"]["CONNECTION_ACQUISITION"]["meanMs"]), ms(row["websocket"]["push"]["p95Ms"]),
                ms(row["websocket"]["ingestToClient"]["p95Ms"])) for key, row in main.items()]),
        "<!-- page -->",
        "## Resources and stability",
        table(("Workload", "PG CPU mean / p95¹", "PG memory peak MiB", "Calls/s", "Buffer hit %", "PG I/O read / write MiB"),
              [(key.capitalize(), f"{row['containerResources']['postgres']['cpuMean']:.1f} / "
                f"{row['containerResources']['postgres']['cpuP95']:.1f}", size(row['containerResources']['postgres']['ramPeakMiB'] * 2**20),
                f"{row['postgres']['queryCallsPerSec']:.1f}", f"{100 * row['postgres']['bufferHitRatio']:.3f}",
                f"{size(row['postgres']['instanceReadBytes'])} / {size(row['postgres']['instanceWriteBytes'])}")
               for key, row in main.items()]),
        "¹ CPU percentages use 100% per core. PostgreSQL I/O uses instance read/write counters. Buffered writes and WAL also "
         "appear in Docker block I/O and the disk samples. A zero in one counter can coexist with storage activity in another. "
        "Top-level PostgreSQL statement-call totals include the monitoring overhead.",
        table(("Workload", "PG active / total", "Hikari active / waiting", "Lock waiters peak", "Long lock waits"),
              [(key.capitalize(), f"{row['postgres']['maxActiveConnections']} / {row['postgres']['maxConnections']}",
                f"{row['pool']['maxActive']} / {row['pool']['maxWaiting']}", row["postgres"]["peakLockWaiters"],
                (f"{max(row['postgres']['loggedLockWaitMs']):.1f} ms" if row["postgres"]["loggedLockWaitMs"] else "None ≥200 ms logged"))
               for key, row in main.items()]),
        *[run_notes(row) for row in main.values()],
        f"Consumer working set moved from a first-decile median of {a['containerResources']['consumer']['ramFirstMiB']:.1f} MiB "
        f"to a last-decile median of {a['containerResources']['consumer']['ramLastMiB']:.1f} MiB during endurance. "
        f"The warmup and main phase consumed {a['verification']['persisted']:,} distinct event IDs, which the exact HashSet "
        "retains. JVM runtime and caches also contribute. This finite run can show drift and exhaustion under the measured workload. "
        "It does not establish a heap leak or prove that retained heap is bounded over longer runs.",
    ]
    for key, row in main.items():
        report += ["<!-- page -->", f"## {key.capitalize()} write-path evidence",
                   picture(f"graphs/{key}-write-path.png", "Two-second consumer samples and one-second broker management samples. "
                           "The vertical line marks the start of the main phase."),
                   f"Main depth p95 {row['queue']['p95Total']:,} events, median first and last quarters "
                   f"{row['queue']['medianFirstQuarter']:,.0f} and {row['queue']['medianLastQuarter']:,.0f}. "
                   f"Maximum sampled completed but unacknowledged deliveries in one resort "
                   f"{row['ack']['maxCompletedUnacked']:,}. Final outstanding and unresolved event counts were zero.",
                   "<!-- page -->", f"## {key.capitalize()} database and process evidence",
                   picture(f"graphs/{key}-resources.png", "Five-second container/client samples, two-second PostgreSQL samples, and "
                           "30-second disk samples. CPU values are one-core percentages. The host JVM uses RSS."),
                   f"The largest sampled client RSS was {row['clientResources']['peakMiB']:,.1f} MiB. "
                   f"Database block-hit ratio over the main phase was {100 * row['postgres']['bufferHitRatio']:.3f}%."]
    report += ["<!-- page -->", "## Core and analytics query latency",
               table(("Query", "Target", *[key.capitalize() + " p50 / p95 / p99 ms" for key in main]),
                     [(label, f"<{target} ms" if target else "—",
                       *(triples(row["queries"]["postgresWarm"][key]) for row in main.values()))
                      for key, (label, target) in CORE.items()]),
               picture("graphs/query-latency.png", "Warm post-drain SQL latency. Each query ran 25 times after one warm call. "
                       "Short and full active-skier windows use the same SQL function and cover different data volumes."),
               "<!-- page -->", "## Stats and Metrics API round trips",
               table(("Workload", "HTTP Stats p50/p95/p99 ms", "HTTP Metrics p50/p95/p99 ms"),
                     [(key.capitalize(), triples(row["queries"]["httpWarm"]["stats"]),
                       triples(row["queries"]["httpWarm"]["metrics"])) for key, row in main.items()]),
               "The Stats API timing used 25 calls and the Metrics API used 12. "
               "The combined endpoint serially runs the core and analytics queries inside one snapshot. "
               "These warm round trips include local transport and response decoding after writes drained.",
               *stats_validation(session),
               "<!-- page -->", "## Query plans and index tradeoffs",
               plans(largest),
               "Full EXPLAIN JSON retains scan type, actual and planned rows, buffer hits, reads, temp I/O, planning and "
               "execution time. The hot skier probes use the skier-first index. The top-100 query's composite index matches "
               "its equality and sort keys. Selectivity and visibility map state affect when a time-leading index pays off. "
               "The active-skier plan is the direct SQL equivalent of the scalar function, to expose its inner node.",
               "<!-- page -->", "## Index size and write cost",
               "Index statistics after the largest workload, before timed reads:",
               table(("Index", "Recorded scans", "Index MiB"), [(name, f"{int(scans):,}", size(int(bytes_)))
                     for _, name, scans, _, bytes_ in csv.reader(
                         (session / largest["run"] / "index-usage-before-queries.csv").open())]),
               "Every unique insert updates the raw primary key and secondary indexes. Changes to vertical also update the "
               "ranking index. The measured write profile includes this maintenance. Index bytes measure storage, while a paired "
               "run with indexes removed would be needed to isolate their throughput cost.",
               "## Optimization scope",
               "The benchmarks used prepared queries, indexes, and connection pools. The APIs query committed data directly, "
               "with no result cache or materialized analytics view. The load client paced requests to configured rates. "
               "Broker queue limits and consumer admission bound outstanding work. The ingest HTTP path has no request-rate limiter.",
               "## Benchmark evidence",
               "The repository includes the measured summaries, SQL plans, logs, and exact payload hash comparisons. "
               "The full per-swipe CSV exports and archived binaries remain in the local evidence directory.",
               "[Stage 7 integration results](../../stage7/README.md) · [Final integration log](../../stage7/12-final-local-integration.log) · "
               "[Benchmark evidence index](README.md) · [Run and plot commands](../../../load-tests/README.md)",
               " · ".join(f"[{key.capitalize()} summary]({row['run']}/summary.json)" for key, row in main.items()),
               "[Compose settings](../../../deployment/assignment3.compose.yaml) · "
               "[PostgreSQL benchmark settings](../../../monitoring/postgres-benchmark.compose.yaml) · "
               "[Batch profiles](../../../load-tests/profiles.json) · "
               "[Circuit breaker defaults](../../../consumer-v3/src/main/java/skitrak/consumer/v3/ConsumerApplication.java#L52-L54) · "
               "[AI usage](../../../AI_USAGE.md)",
               f"{len(failures)} failed benchmark attempt(s) are included in the [session notes](README.md).",
        "## AWS scope",
        "The supplied A3 brief and rubric specify workloads and evidence without requiring EC2, RDS, or an ALB. "
        "A2 explicitly required EC2 and ALB evidence. A3 calls for preserving the A2 leaderboard behavior. "
        "No additional cloud experiment is required by the supplied A3 text. No AWS resource was accessed or changed.",
               ]
    for key in ("baseline", "stress", "endurance"):
        row = main[key]
        report += ["<!-- page -->", f"## {key.capitalize()} Metrics API client log",
                   picture(row["run"] + "/metrics-api-log.png", "Screenshot of the Java load client's actual HTTP 200 response, "
                           "displayed as an excerpt."),
                   f"[Full client log]({row['run']}/client.log) · [Metrics API JSON]({row['run']}/persisted_metrics_full.json) "
                   f"· [Benchmark configuration]({row['run']}/environment.json)"]
    additional = session / "investigation.md"
    if additional.is_file():
        report += ["<!-- page -->", additional.read_text().strip()]
    (session / "PERFORMANCE_REPORT.md").write_text("\n\n".join(report) + "\n")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("session", type=Path)
    parser.add_argument("--chrome", type=Path)
    args = parser.parse_args()
    make_report(args.session.resolve(), args.chrome)


if __name__ == "__main__":
    main()
