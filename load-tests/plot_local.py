"""Produce publication-ready figures from a saved local benchmark session."""

import argparse
from pathlib import Path
import json
import matplotlib
matplotlib.use("Agg")
from matplotlib import pyplot as plt

from analyze_local import lines, memory_mib, read, timestamp

INK = "#172d40"
NAVY = "#225b87"
TEAL = "#117c6f"
ORANGE = "#ad5621"
LAVENDER = "#674ba0"
FAINT = "#d7e2ec"
PALETTE = [NAVY, TEAL, ORANGE, LAVENDER, "#76853b", "#475e70"]
plt.rcParams.update({
    "font.family": "DejaVu Sans", "font.size": 9, "text.color": INK, "axes.labelcolor": INK,
    "axes.titleweight": "semibold", "axes.titlelocation": "left", "axes.edgecolor": "#a6b8c8",
    "axes.spines.top": False, "axes.spines.right": False, "axes.grid": True,
    "axes.axisbelow": True, "grid.color": FAINT, "grid.linewidth": .55,
    "xtick.color": INK, "ytick.color": INK, "legend.frameon": False, "figure.facecolor": "white",
})


def finish(fig, base):
    fig.savefig(base.with_suffix(".png"), dpi=190, bbox_inches="tight", facecolor="white")
    fig.savefig(base.with_suffix(".pdf"), bbox_inches="tight", facecolor="white")
    plt.close(fig)


def legend(axis):
    if axis.get_legend_handles_labels()[0]:
        axis.legend(loc="best", fontsize=7, ncols=2)


def tuning(rows, choice, output):
    candidates = sorted(rows, key=lambda row: (row["workload"]["profile"]["batchSize"],
                                                row["workload"]["profile"]["flushMs"]))
    names = [row["workload"]["profile"]["id"] for row in candidates]
    palette = [TEAL if name == choice["id"] else NAVY for name in names]
    fig, axes = plt.subplots(2, 2, figsize=(10, 6.9), layout="constrained")
    fig.suptitle("Batch tuning at a fixed 600 swipes/s", fontsize=16, fontweight="bold", x=.03, ha="left")
    for axis in axes.flat:
        axis.tick_params(axis="x", labelrotation=15)
    axes[0, 0].bar(names, [row["commitPerSec"] for row in candidates], color=palette)
    axes[0, 0].axhline(600, color=INK, linewidth=.8, linestyle="--", label="Offered rate")
    axes[0, 0].set(title="Unique commits per second", ylabel="Swipes/s")
    legend(axes[0, 0])
    for key, label, color in (("p95Ms", "p95 bound", ORANGE), ("p99Ms", "p99 bound", LAVENDER)):
        axes[0, 1].plot(names, [row["transactionLatencyUpperBound"][key] for row in candidates], "o-",
                        color=color, label=label)
    axes[0, 1].set(title="JDBC write transaction latency", ylabel="Milliseconds")
    legend(axes[0, 1])
    axes[1, 0].bar(names, [row["timing"]["BUFFER_WAIT"]["meanMs"] for row in candidates], color=palette)
    axes[1, 0].set(title="Mean buffer wait per event", ylabel="Milliseconds")
    axes[1, 1].bar(names, [row["batch"]["mean"] for row in candidates], color=palette, label="Mean")
    axes[1, 1].plot(names, [row["batch"]["max"] for row in candidates], "o-", color=ORANGE, label="Maximum")
    axes[1, 1].set(title="Realized batch size", ylabel="Events per batch")
    legend(axes[1, 1])
    finish(fig, output / "batch-comparison")


def degradation(rows, output):
    rows = sorted(rows, key=lambda row: row["workload"]["target"])
    rate = [row["workload"]["target"] for row in rows]
    fig, axes = plt.subplots(1, 3, figsize=(10.5, 4), layout="constrained")
    fig.suptitle("Load versus throughput, response time and queue depth", fontsize=14,
                 fontweight="bold", x=.02, ha="left")
    axes[0].plot(rate, rate, "--", color=INK, label="Offered")
    axes[0].plot(rate, [row["commitPerSec"] for row in rows], "o-", color=TEAL, label="Committed")
    axes[0].set(title="Throughput", xlabel="Offered swipes/s", ylabel="Swipes/s")
    legend(axes[0])
    for key, color in (("p95Ms", ORANGE), ("p99Ms", LAVENDER)):
        axes[1].plot(rate, [row["httpLatency"]["MAIN"][key] for row in rows], "o-", color=color,
                     label=key.replace("Ms", ""))
    axes[1].set(title="HTTP 201 latency", xlabel="Offered swipes/s", ylabel="Milliseconds")
    legend(axes[1])
    axes[2].plot(rate, [row["queue"]["p95Total"] for row in rows], "o-", color=NAVY, label="Total p95")
    axes[2].plot(rate, [row["queue"]["peakTotal"] for row in rows], "o-", color=ORANGE, label="Total max")
    axes[2].set(title="RabbitMQ depth", xlabel="Offered swipes/s", ylabel="Events across queues")
    legend(axes[2])
    finish(fig, output / "degradation")


def run_plots(session, row, output):
    directory = session / row["run"]
    suite = row["workload"]["suite"]
    warm, start, end = (row["window"][key] for key in ("warmupEpoch", "startEpoch", "endEpoch"))
    consumer = [json.loads(line.split("SKITRAK_METRICS ", 1)[1])
                for line in (directory / "consumer.log").read_text().splitlines() if "SKITRAK_METRICS " in line]
    consumer = [{**sample, "utc": sample["timestamp"]} for sample in consumer]
    def window(samples):
        return [sample for sample in samples if "error" not in sample
                and warm - 4 <= timestamp(sample["utc"]) <= end + 18]

    def xs(samples):
        return [(timestamp(sample["utc"]) - start) / 60 for sample in samples]

    consumer = window(consumer)
    queues = window(lines(directory / "queues.jsonl"))
    containers = window(lines(directory / "containers.jsonl"))
    pg = window(lines(directory / "postgres.jsonl"))
    disks = window(lines(directory / "disk.jsonl"))
    client = window(lines(directory / "client-resources.jsonl"))
    fig, axes = plt.subplots(2, 2, figsize=(10, 6.85), layout="constrained")
    fig.suptitle(f"{suite.capitalize()} | write path and queue stability",
                 fontsize=16, fontweight="bold", x=.025, ha="left")
    commits = [s["batch"]["confirmedEvents"] - s["batch"]["alreadyPresentEvents"] for s in consumer]
    cx = xs(consumer)
    rates = [(after - before) / ((t1 - t0) * 60)
             for t0, t1, before, after in zip(cx, cx[1:], commits, commits[1:])]
    axes[0, 0].plot(cx[1:], rates, color=TEAL, linewidth=.95, label="Unique commits")
    axes[0, 0].step([(warm - start) / 60, 0, (end - start) / 60],
                   [min(300, row["workload"]["target"]), row["workload"]["target"], 0], where="post",
                   color=INK, linewidth=.8, linestyle="--", label="Target")
    axes[0, 0].set(title="Commit rate per two-second sample", ylabel="Swipes/s")
    for key, color, label in (("messages_ready", ORANGE, "Ready"), ("messages_unacknowledged", NAVY, "Unacked")):
        axes[0, 1].plot(xs(queues), [sum(q[key] for q in s["queues"] if q["name"].startswith("resort."))
                                   for s in queues], color=color, linewidth=.9, label=label)
    axes[0, 1].set(title="RabbitMQ depth across ten queues", ylabel="Swipes")
    for key, color, label in (("bufferedEvents", NAVY, "Buffered"), ("inFlightEvents", TEAL, "Writing"),
                              ("unresolvedEvents", ORANGE, "Unresolved"), ("outstandingEvents", LAVENDER, "Outstanding")):
        axes[1, 0].plot(cx, [s["batch"][key] for s in consumer], linewidth=.85, color=color, label=label)
    axes[1, 0].set(title="Consumer v3 lifecycle", ylabel="Events")
    for key, color in (("active", NAVY), ("idle", TEAL), ("waiting", ORANGE), ("total", LAVENDER)):
        axes[1, 1].step(cx, [s["jdbcPool"][key] for s in consumer], where="post", color=color, linewidth=.85, label=key)
    axes[1, 1].set(title="Hikari writer pool", ylabel="Connections / waiting threads", ylim=(-.2, 6.4))
    for axis in axes.flat:
        axis.axvline(0, color="#909fa8", linewidth=.7)
        axis.set_xlabel("Minutes from main-phase start")
        legend(axis)
    finish(fig, output / f"{suite}-write-path")

    fig, axes = plt.subplots(2, 2, figsize=(10, 6.85), layout="constrained")
    fig.suptitle(f"{suite.capitalize()} | database and host resources",
                 fontsize=16, fontweight="bold", x=.025, ha="left")
    for name, color in zip(("postgres", "consumer", "rabbit", "ingest-a", "ingest-b", "edge"), PALETTE):
        series = [next(c for c in s["containers"] if c["service"] == name) for s in containers]
        axes[0, 0].plot(xs(containers), [float(s["CPUPerc"][:-1]) for s in series], color=color, linewidth=.8, label=name)
        axes[0, 1].plot(xs(containers), [memory_mib(s["MemUsage"].split(" / ")[0]) for s in series],
                        color=color, linewidth=.8, label=name)
    if client:
        axes[0, 1].plot(xs(client), [s["rssKiB"] / 1024 for s in client], "--", color=INK, linewidth=.75, label="client RSS")
    axes[0, 0].set(title="Container CPU", ylabel="Percent of one core")
    axes[0, 1].set(title="Container working set and client RSS", ylabel="MiB")
    timestamps = xs(pg)
    span = [(b - a) * 60 for a, b in zip(timestamps, timestamps[1:])]
    qps = [(b["statementCalls"] - a["statementCalls"]) / t for a, b, t in zip(pg, pg[1:], span)]
    hits = [b["blocksHit"] - a["blocksHit"] for a, b in zip(pg, pg[1:])]
    reads = [b["blocksRead"] - a["blocksRead"] for a, b in zip(pg, pg[1:])]
    hit = [100 * h / (h + r) if h+r else float("nan") for h, r in zip(hits, reads)]
    axes[1, 0].plot(timestamps[1:], qps, linewidth=.8, color=NAVY, label="Queries/s")
    second = axes[1, 0].twinx()
    second.grid(False)
    second.plot(timestamps[1:], hit, linewidth=.65, color=TEAL, alpha=.65)
    second.set_ylim(max(0, min((x for x in hit if x == x), default=0) - 2), 100.3)
    second.set_ylabel("Buffer hit % (green)", color=TEAL)
    axes[1, 0].set(title="PostgreSQL activity and cache hits", ylabel="SQL calls/s")
    for key, color in (("instanceReadBytes", NAVY), ("instanceWriteBytes", ORANGE)):
        rate = [(b[key] - a[key]) / t / 2**20 for a, b, t in zip(pg, pg[1:], span)]
        axes[1, 1].plot(timestamps[1:], rate, linewidth=.75, color=color,
                        label="Read MiB/s" if key.endswith("ReadBytes") else "Write MiB/s")
    if disks:
        size = axes[1, 1].twinx()
        size.grid(False)
        size.plot(xs(disks), [json.loads(x["pg"])["databaseBytes"] / 2**20 for x in disks],
                  color=TEAL, linewidth=.9)
        size.set_ylabel("Database MiB (green)", color=TEAL)
    axes[1, 1].set(title="PostgreSQL I/O and database size", ylabel="MiB/s")
    for axis in axes.flat:
        axis.axvline(0, color="#909fa8", linewidth=.7)
        axis.set_xlabel("Minutes from main-phase start")
        legend(axis)
    finish(fig, output / f"{suite}-resources")


def query_plot(rows, output):
    source = [(row["workload"]["suite"], row["queries"]["postgresWarm"]) for row in rows if "queries" in row]
    if not source:
        return
    labels = ["Skier stats", "Top 100", "Visited resorts", "Active 60 s", "Active full", "Swipe rate",
              "Top skiers", "Top resorts", "Participation"]
    keys = ("skier_stats", "resort_leaderboard_100", "visited_resorts", "active_skiers_60s",
            "active_skiers_full_window", "swipe_rate", "top_skiers", "top_resorts", "skier_participation")
    fig, axis = plt.subplots(figsize=(9.9, 4.65), layout="constrained")
    for index, (suite, latencies) in enumerate(source):
        axis.plot(labels, [latencies[key]["p95Ms"] for key in keys], "o-", linewidth=1.35,
                  label=suite.capitalize(), color=PALETTE[index])
    axis.plot(labels[:5], [200, 100, 50, 500, 500], "x", label="Rubric targets", color=INK, markersize=8)
    axis.set_yscale("log")
    axis.tick_params(axis="x", labelrotation=18)
    axis.set(title="Warm PostgreSQL query p95", ylabel="Milliseconds (log scale)")
    legend(axis)
    finish(fig, output / "query-latency")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("session", type=Path)
    args = parser.parse_args()
    session = args.session
    output = session / "graphs"
    output.mkdir(exist_ok=True)
    rows = read(session / "summaries.json")
    batch = [row for row in rows if row["workload"]["suite"] == "tuning"]
    if len(batch) == 5:
        tuning(batch, read(session / "batch-choice.json"), output)
    by_suite = {row["workload"]["suite"]: row for row in rows}
    main = [by_suite[key] for key in ("baseline", "stress", "endurance") if key in by_suite]
    points = [row for row in rows if row["workload"]["suite"] in ("baseline", "stress", "step")]
    if len(points) > 1:
        degradation(points, output)
    for row in main:
        run_plots(session, row, output)
    query_plot(main, output)


if __name__ == "__main__":
    main()
