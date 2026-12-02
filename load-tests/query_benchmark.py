"""Measure warm read latency and capture PostgreSQL plans on the loaded benchmark database."""

from datetime import datetime, timedelta, timezone
import csv
import json
import re
import subprocess
from time import perf_counter_ns

from integration import api, now, save


def quantiles(samples):
    ordered = sorted(samples)
    return {"n": len(ordered), "p50Ms": ordered[(len(ordered) * 50 + 99) // 100 - 1],
            "p95Ms": ordered[(len(ordered) * 95 + 99) // 100 - 1],
            "p99Ms": ordered[(len(ordered) * 99 + 99) // 100 - 1], "maxMs": ordered[-1]}


def rows(stack, *extra, script):
    return subprocess.run([*stack.command, "exec", "-T", "postgres", "psql", "-XqAt", "-v",
                           "ON_ERROR_STOP=1", "-U", "skitrak", "-d", "skitrak", *extra],
                          input=script, text=True, env=stack.env, check=True, capture_output=True,
                          timeout=180).stdout


def collect(stack, directory, verification, day):
    earliest = min(stage["firstSendMs"] for stage in verification["phases"].values())
    start = datetime.fromtimestamp(earliest / 1000, timezone.utc) - timedelta(seconds=2)
    end = now()
    broad = f"TIMESTAMPTZ '{start.isoformat()}', TIMESTAMPTZ '{end.isoformat()}'"
    last_send = datetime.fromtimestamp(verification["phases"]["MAIN"]["lastResponseMs"] / 1000,
                                      timezone.utc)
    selective = f"TIMESTAMPTZ '{(last_send - timedelta(seconds=60)).isoformat()}', TIMESTAMPTZ '{end.isoformat()}'"
    records = rows(stack, script="SELECT skier_id FROM skitrak.skier_daily_totals GROUP BY skier_id "
                   "ORDER BY sum(run_count) DESC, skier_id LIMIT 25;").splitlines()
    skiers = [skier for skier in records if skier.isdecimal()]
    assert len(skiers) >= 10
    queries = {
        "skier_stats": [f"SELECT * FROM skitrak.skier_stats('{skier}')" for skier in skiers],
        "resort_leaderboard_100": [f"SELECT * FROM skitrak.resort_leaderboard('{1 + i % 10}', '{day}', 100)"
                                  for i in range(25)],
        "visited_resorts": [f"SELECT * FROM skitrak.visited_resorts('{skier}')" for skier in skiers],
        "active_skiers_60s": [f"SELECT skitrak.active_skier_count({selective})"] * 25,
        "active_skiers_full_window": [f"SELECT skitrak.active_skier_count({broad})"] * 25,
        "swipe_rate": [f"SELECT * FROM skitrak.swipe_rate({broad}, INTERVAL '1 minute')"] * 25,
        "top_skiers": [f"SELECT * FROM skitrak.top_skiers({broad}, 10)"] * 25,
        "top_resorts": [f"SELECT * FROM skitrak.top_resorts({broad}, 10)"] * 25,
        "skier_participation": [f"SELECT * FROM skitrak.skier_participation({broad})"] * 25,
    }
    bench = directory / "queries"
    bench.mkdir()
    parts = ["SET default_transaction_read_only = on;", "SET statement_timeout = '10s';"]
    parts.extend(variants[0] + ";" for variants in queries.values())
    parts.append(r"\timing on")
    # Interleave calls so every query sees the same warm server state.
    for i in range(25):
        for name, variants in queries.items():
            parts.extend((f"\\echo SAMPLE {name} {i + 1}", variants[i] + ";"))
    script = "\n".join(parts) + "\n"
    (bench / "timings.sql").write_text(script)
    output = rows(stack, script=script)
    (bench / "timings.log").write_text(output)
    results = {}
    for name in queries:
        samples = [float(value) for value in re.findall(rf"(?m)^SAMPLE {name} \d+\n.*?^Time: ([\d.]+) ms",
                                                        output, re.DOTALL)]
        assert len(samples) == 25, (name, len(samples))
        results[name] = quantiles(samples)

    # EXPLAIN can't show the nested SQL plan for a scalar SQL function. Capture its actual equivalent.
    plan_queries = {name: variants[0] for name, variants in queries.items()}
    for name, predicate in (("active_skiers_60s", selective), ("active_skiers_full_window", broad)):
        lo, hi = predicate.split(", ")
        plan_queries[name] = ("SELECT count(DISTINCT skier_id) FROM skitrak.swipe_events "
                              f"WHERE event_time >= {lo} AND event_time < {hi}")
    plan_summary = {}
    for name, query in plan_queries.items():
        sql = f"EXPLAIN (ANALYZE, BUFFERS, SETTINGS, FORMAT JSON) {query};"
        (bench / f"{name}.sql").write_text(sql + "\n")
        plan = rows(stack, script=sql)
        (bench / f"{name}.json").write_text(plan)
        root = json.loads(plan)[0]
        plan_summary[name] = {"planningMs": root["Planning Time"], "executionMs": root["Execution Time"],
                              "nodes": []}

        def visit(node):
            plan_summary[name]["nodes"].append({key: node[key] for key in (
                "Node Type", "Index Name", "Relation Name", "Plan Rows", "Actual Rows", "Actual Loops",
                "Shared Hit Blocks", "Shared Read Blocks", "Temp Read Blocks", "Temp Written Blocks",
                "Sort Method", "Sort Space Type") if key in node})
            for child in node.get("Plans", []):
                visit(child)
        visit(root["Plan"])
    # Diagnose broad DISTINCT and grouping costs without changing the deployed setting.
    for name in ("active_skiers_full_window", "skier_participation"):
        sql = ("BEGIN READ ONLY; SET LOCAL work_mem = '32MB'; "
               f"EXPLAIN (ANALYZE, BUFFERS, SETTINGS, FORMAT JSON) {plan_queries[name]}; ROLLBACK;")
        plan = rows(stack, script=sql)
        (bench / f"{name}-diagnostic-work-mem-32mb.json").write_text(plan)
        (bench / f"{name}-diagnostic-work-mem-32mb.sql").write_text(sql + "\n")
        diagnostic = json.loads(plan)[0]
        plan_summary[name]["diagnosticWorkMem32MiB"] = {
            "executionMs": diagnostic["Execution Time"],
            "tempReadBlocks": diagnostic["Plan"].get("Temp Read Blocks", 0),
            "tempWrittenBlocks": diagnostic["Plan"].get("Temp Written Blocks", 0),
        }
    http = {"stats": [], "metrics": []}
    selected_host = stack.edge
    for i, skier in enumerate(skiers):
        before = perf_counter_ns()
        body = api(selected_host, f"/skiers/{skier}/stats")
        assert body["totalRuns"] > 0
        http["stats"].append((perf_counter_ns() - before) / 1_000_000)
        if i < 12:
            before = perf_counter_ns()
            body = api(selected_host, "/metrics", skierId=skier, resortId=1 + i % 10, dayId=day,
                       startTime=start.isoformat(), endTime=end.isoformat(), limit=100, bucket="minute")
            assert body["persistedSwipes"] == verification["persisted"], body["persistedSwipes"]
            http["metrics"].append((perf_counter_ns() - before) / 1_000_000)
    with (bench / "http.csv").open("w") as stream:
        writer = csv.writer(stream)
        writer.writerow(("query", "ms"))
        writer.writerows((name, value) for name, values in http.items() for value in values)
    save(bench, "summary.json", {"postgresWarm": results, "httpWarm": {name: quantiles(samples)
         for name, samples in http.items()}, "window": {"start": start.isoformat(), "end": end.isoformat(),
         "selectiveStart": (last_send - timedelta(seconds=60)).isoformat()}, "plans": plan_summary})
