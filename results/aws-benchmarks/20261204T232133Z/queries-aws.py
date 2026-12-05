"""Record AWS query latency and plans after the paced sender and broker have drained."""
import argparse
import csv
from datetime import datetime, timedelta, timezone
import importlib.util
import json
from pathlib import Path
import re
import subprocess
import sys
from tempfile import TemporaryDirectory
from time import perf_counter_ns, sleep
from urllib.error import HTTPError, URLError

HERE = Path(__file__).resolve().parent
spec = importlib.util.spec_from_file_location("aws_bench", HERE / "benchmark-aws.py")
bench = importlib.util.module_from_spec(spec)
spec.loader.exec_module(bench)
it = bench.it


def query_session(directory, database, compact, ssh_options):
    if not re.fullmatch(r"[a-z][a-z0-9_]{0,62}", database):
        raise ValueError("Unsafe database identifier")
    directory = directory.resolve()
    directory.relative_to(HERE)
    name = directory.name
    result = json.loads((directory / "result.json").read_text())
    assert result["status"] == "PASS", result["status"]
    out = directory / "queries"
    out.mkdir()

    def execute(statement):
        command = [*ssh_options, "ec2-user@" + bench.deploy.DATABASE,
                   "sudo -n -u postgres psql -XqAt -v ON_ERROR_STOP=1 -d " + database]
        for attempt in range(3):
            process = subprocess.run(command, input=statement, text=True, capture_output=True, timeout=120)
            if process.stderr:
                with (out / "ssh-and-psql.log").open("a") as log:
                    log.write(process.stderr)
            if process.returncode == 0:
                return process.stdout
            if process.returncode != 255 or attempt == 2:
                process.check_returncode()
            sleep(2 ** (attempt+1))
        raise RuntimeError("PostgreSQL SSH connection retries exhausted")
    v = result["verification"]
    day = result["day"]
    lo = datetime.fromtimestamp(min(x["firstSendMs"] for x in v["phases"].values()) / 1000, timezone.utc) - timedelta(seconds=0.3)
    hi = datetime.fromtimestamp(max(x["lastResponseMs"] for x in v["phases"].values()) / 1000, timezone.utc) + timedelta(seconds=2)
    broad = f"TIMESTAMPTZ '{lo.isoformat()}', TIMESTAMPTZ '{hi.isoformat()}'"
    selective = f"TIMESTAMPTZ '{(hi - timedelta(seconds=60)).isoformat()}', TIMESTAMPTZ '{hi.isoformat()}'"
    users = execute(f"SELECT skier_id FROM skitrak.skier_daily_totals WHERE day_id='{day}' "
                    "GROUP BY skier_id ORDER BY sum(run_count) DESC, skier_id LIMIT 20;\n").splitlines()
    assert len(users) == 20 and all(value.isdecimal() for value in users)
    sql = {
        "skier_stats": [f"SELECT * FROM skitrak.skier_stats('{skier}')" for skier in users],
        "resort_leaderboard": [f"SELECT * FROM skitrak.resort_leaderboard('{1+i % 10}', '{day}', 100)" for i in range(12)],
        "visited_resorts": [f"SELECT * FROM skitrak.visited_resorts('{skier}')" for skier in users],
        "active_skiers_60s": [f"SELECT skitrak.active_skier_count({selective})"] * 12,
        "active_skiers_full": [f"SELECT skitrak.active_skier_count({broad})"] * 7,
        "swipe_rate": [f"SELECT * FROM skitrak.swipe_rate({broad}, INTERVAL '1 minute')"] * 5,
        "top_skiers": [f"SELECT * FROM skitrak.top_skiers({broad}, 10)"] * 5,
        "top_resorts": [f"SELECT * FROM skitrak.top_resorts({broad}, 10)"] * 5,
        "skier_participation": [f"SELECT * FROM skitrak.skier_participation({broad})"] * 5,
    }
    read_mode = "SET default_transaction_read_only=on; SET statement_timeout='12s';\n"
    if compact:
        sql = {name: variants[:5] for name,variants in sql.items()}
    summary = {"workload": name, "database": database, "day": day, "start": lo.isoformat(), "end": hi.isoformat(),
               "sql": {}, "http": {}, "errors": {}}
    with (out / "http.csv").open("w", buffering=1) as http:
        writer = csv.writer(http)
        writer.writerow(("route", "status", "latencyMs", "verified"))
        for route, samples in (("stats", users[:10] if compact else users), ("metrics", users[:2] if compact else users[:5])):
            observed = []
            for index, skier in enumerate(samples, 1):
                start = perf_counter_ns()
                try:
                    if route == "stats":
                        body = it.api(bench.EDGE, f"/skiers/{skier}/stats")
                        verified = body["totalRuns"] > 0
                    else:
                        body = it.api(bench.EDGE, "/metrics", dayId=day, skierId=skier, resortId=index,
                                      startTime=it.iso(lo), endTime=it.iso(hi), limit=100, bucket="minute")
                        verified = body["persistedSwipes"] == v["persisted"]
                    elapsed = (perf_counter_ns() - start) / 1e6
                    writer.writerow((route, 200, elapsed, verified))
                    if verified:
                        observed.append(elapsed)
                    else:
                        summary["errors"][f"{route}-{index}"] = f"response values did not match {body.get('persistedSwipes')}"
                    it.save(out, f"{route}-{index:02}.json", body)
                except (HTTPError, URLError, TimeoutError) as error:
                    writer.writerow((route, getattr(error, "code", ""), (perf_counter_ns() - start) / 1e6, False))
                    detail = error.read(512).decode(errors="replace") if isinstance(error, HTTPError) else ""
                    summary["errors"][f"{route}-{index}"] = {"error": str(error), "responseExcerpt": detail}
            if observed:
                summary["http"][route] = bench.quantiles(observed)
            it.save(out, "summary.json", summary)
    for name, statements in sql.items():
        script = (read_mode + statements[0] + ";\n" + r"\timing on" + "\n" +
                  "".join(query + ";\n" for query in statements))
        (out / (name + ".sql")).write_text(script)
        try:
            output = execute(script)
            (out / (name + ".log")).write_text(output)
            values = [float(number) for number in re.findall(r"(?m)^Time: ([\d.]+) ms", output)]
            assert len(values) == len(statements), (name, values)
            summary["sql"][name] = bench.quantiles(values)
            plan = statements[0]
            if name in ("active_skiers_60s", "active_skiers_full"):
                low, high = (selective if name.endswith("60s") else broad).split(", ")
                plan = f"SELECT count(DISTINCT skier_id) FROM skitrak.swipe_events WHERE event_time >= {low} AND event_time < {high}"
            raw = execute(read_mode + "EXPLAIN (ANALYZE, BUFFERS, SETTINGS, FORMAT JSON) " + plan + ";\n")
            it.save(out, f"{name}-plan.json", json.loads(raw))
        except (ValueError, TimeoutError, RuntimeError, AssertionError, bench.subprocess.SubprocessError) as error:
            summary["errors"][name] = repr(error)
        it.save(out, "summary.json", summary)
    print(json.dumps(summary, indent=2), flush=True)


def run(directory, database, compact=False):
    with TemporaryDirectory(prefix="a3-query-",dir="/private/tmp") as temporary:
        args = [*bench.deploy.SSH, "-o", "ControlMaster=auto", "-o", f"ControlPath={temporary}/%C",
                "-o", "ControlPersist=60"]
        try:
            query_session(directory, database, compact, args)
        finally:
            subprocess.run([*args, "-O", "exit", "ec2-user@" + bench.deploy.DATABASE],
                           capture_output=True, timeout=8, check=False)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--case", required=True, type=Path, help="Completed AWS run directory")
    parser.add_argument("--database", default="skitrak")
    parser.add_argument("--compact", action="store_true", help="Use the bounded sampling budget per tuning run")
    args = parser.parse_args()
    run(args.case, args.database, args.compact)
