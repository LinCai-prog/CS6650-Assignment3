"""Run the repository's paced Java client and queue guard against the authorized AWS stack."""
import argparse
from collections import defaultdict
from datetime import datetime
from functools import partial
import importlib.util
import json
import math
import os
from pathlib import Path
import re
import shlex
import signal
import subprocess
import sys
from time import monotonic, sleep
from zoneinfo import ZoneInfo

HERE = Path(__file__).resolve().parent
ROOT = HERE.parents[2]
sys.path[:0] = [str(ROOT / "load-tests"), str(ROOT / "monitoring")]
from benchmark_local import load_expected, digest
from sample_queues import EXPR
from summarize_a3 import percentiles
from query_benchmark import quantiles

spec = importlib.util.spec_from_file_location("aws_deploy", ROOT / "results/aws-deployment/20261204T224450Z/aws-integration.py")
deploy = importlib.util.module_from_spec(spec)
spec.loader.exec_module(deploy)
it = deploy.integration
EDGE = "http://cs6650-a3-alb-1711730961.us-west-2.elb.amazonaws.com/server-v2"
JAVA = "/Library/Java/JavaVirtualMachines/amazon-corretto-11.jdk/Contents/Home/bin/java"
PACIFIC = ZoneInfo("America/Los_Angeles")
PROFILES = json.loads((HERE / "profiles.json").read_text())
WARMUP = PROFILES["defaults"]["warmupCount"]
RESORTS = {f"resort.{i}" for i in range(1, 11)}
STOP = None


def retry_ssh_read(operation):
    for attempt in range(3):
        try:
            return operation()
        except subprocess.CalledProcessError as error:
            if error.returncode != 255 or attempt == 2:
                raise
            print(f"Transient SSH read failure, retry {attempt+1} of 2", file=sys.stderr, flush=True)
            sleep(2 ** (attempt+1))


class AwsBenchmarkStack(deploy.AwsStack):
    def __init__(self, directory, password, database="skitrak", vhost="skitrak-a3"):
        super().__init__(directory, password)
        self.database = database
        self.env["A3_RABBIT_VHOST"] = vhost
        self.edge = EDGE

    def sql(self, statement):
        command = "sudo -n -u postgres psql -XAt -v ON_ERROR_STOP=1 -d " + shlex.quote(self.database)
        return retry_ssh_read(lambda: deploy.remote(
            deploy.DATABASE, command, stdin=statement + "\n")).stdout.strip()


def kill(process):
    if process.poll() is None:
        process.terminate()
        try:
            process.wait(timeout=8)
        except subprocess.TimeoutExpired:
            process.kill()
            process.wait()


def broker(command, check=True):
    return deploy.remote(deploy.PROCESSING, "sudo -n docker exec cs6650-a3-rabbitmq " + command, check=check).stdout


class Telemetry:
    def __init__(self, directory, database="skitrak", vhost="skitrak-a3"):
        self.directory = directory
        self.database = database
        self.vhost = vhost
        self.jobs = []
        self.queue_stop = f"/tmp/aws-a3-sample-{directory.parent.name}-{directory.name}.stop"

    def ssh_job(self, host, command, filename, source=None, transform=None):
        output = (self.directory / filename).open("w", buffering=1)
        errors = (self.directory / (filename + ".stderr")).open("w", buffering=1)
        process = subprocess.Popen([*deploy.SSH, "ec2-user@" + host, command],
                                   stdin=subprocess.PIPE if source else subprocess.DEVNULL,
                                   stdout=subprocess.PIPE if transform else output, stderr=errors, text=True)
        from threading import Thread
        thread = None
        if transform:
            def redirect():
                with process.stdout:
                    for line in process.stdout:
                        result = transform(line)
                        if result:
                            output.write(result)
            thread = Thread(target=redirect, daemon=True)
            thread.start()
        self.jobs.append((process, thread, output, errors))
        if source:
            with process.stdin:
                process.stdin.write(source)

    def __enter__(self):
        return self

    def start(self):
        expr = EXPR.replace("SAMPLES", "4200").replace("STOP_PATH", json.dumps(self.queue_stop))
        expr = expr.replace("VHOST_TEXT", json.dumps(self.vhost))

        def queue_row(line):
            if "FAST_QUEUE " in line:
                result = json.loads(line.split("FAST_QUEUE ", 1)[1])
                result["receivedUtc"] = it.iso(it.now())
                return json.dumps(result) + "\n"
            return None

        self.ssh_job(deploy.PROCESSING, "sudo -n docker exec cs6650-a3-rabbitmq rabbitmqctl -t 4230 eval " + shlex.quote(expr),
                     "queues.jsonl", transform=queue_row)
        self.ssh_job(deploy.PROCESSING, "sudo -n journalctl -u consumer-v3.service -f -n0 --no-pager -o cat",
                     "consumer.log")
        pg = (ROOT / "monitoring/postgres_sample.sql").read_text()
        pg_source = f"""import subprocess, time
statement={pg!r}
database={self.database!r}
for count in range(2200):
    tick=time.monotonic()
    value=subprocess.run(['sudo','-n','-u','postgres','psql','-XqAt','-v','ON_ERROR_STOP=1','-d',database],
                          input=statement,text=True,capture_output=True,timeout=12,check=True)
    print(value.stdout.strip(),flush=True)
    time.sleep(max(0,2-(time.monotonic()-tick)))
"""
        self.ssh_job(deploy.DATABASE, "python3 -u -", "postgres.jsonl", source=pg_source)
        host_source = (ROOT / "monitoring/sample_host.py").read_text()
        services = (("db", deploy.DATABASE, "postgresql.service"),
                    ("processing", deploy.PROCESSING, "consumer-v3.service"),
                    ("ingest1", deploy.INGEST[0][0], "tomcat9.service"),
                    ("ingest2", deploy.INGEST[1][0], "tomcat9.service"))
        for label, host, service in services:
            self.ssh_job(host, f"python3 -u - --samples 900 --interval 5 --service {service}",
                         label + "-host.jsonl", source=host_source)
        self.ssh_job(deploy.PROCESSING,
                     """for i in $(seq 1 420); do date -u +%FT%TZ; sudo -n docker stats --no-stream --format '{{json .}}' cs6650-a3-rabbitmq; sleep 10; done""",
                     "rabbit-docker.log")
        it.wait("first fast broker queue sample", lambda: (self.directory / "queues.jsonl").stat().st_size, timeout=30)
        it.wait("first consumer metrics sample", lambda: (self.directory / "consumer.log").stat().st_size, timeout=18)

    def __exit__(self, *_):
        broker("touch " + shlex.quote(self.queue_stop), check=False)
        for process, thread, out, err in self.jobs:
            kill(process)
            if thread:
                thread.join(timeout=3)
            out.close()
            err.close()


def database_export(stack, sql, output):
    command = "sudo -n -u postgres psql -XqAt -v ON_ERROR_STOP=1 -d " + shlex.quote(stack.database)
    def export():
        with output.open("w") as stream:
            subprocess.run([*deploy.SSH, "ec2-user@" + deploy.DATABASE, command],
                           input=f"COPY ({sql}) TO STDOUT CSV;\n", text=True, stdout=stream, check=True, timeout=150)
    retry_ssh_read(export)


def queue_rows(directory):
    return [json.loads(line) for line in (directory / "queues.jsonl").read_text().splitlines() if line.endswith("}")]


def quiet(stack):
    state = stack.queue_state()
    assert RESORTS <= state.keys(), state
    return state if all(q["ready"] == q["unacknowledged"] == 0 for q in state.values()) else None


def measure(directory, accepted, generation):
    samples = [json.loads(line.split("SKITRAK_METRICS ", 1)[1])
               for line in (directory / "consumer.log").read_text().splitlines() if "SKITRAK_METRICS " in line and line.endswith("}")]
    samples = [sample for sample in samples if sample["generation"] == generation]
    assert len(samples) >= 2, f"Too few metrics samples {len(samples)}"
    before, after = samples[0], samples[-1]
    b, a = before["batch"], after["batch"]
    bins = [last - first for first, last in zip(b["transactionLatencyBins"], a["transactionLatencyBins"])]
    confirmed = a["confirmedEvents"] - b["confirmedEvents"]
    prior = a["alreadyPresentEvents"] - b["alreadyPresentEvents"]
    depths = defaultdict(int)
    rows = queue_rows(directory)
    assert len(rows) >= 2
    for row in rows:
        for q in row["queues"]:
            depths[q["name"]] = max(depths[q["name"]], q["messages_ready"] + q["messages_unacknowledged"])

    def rediscover(needle, old):
        return {k: value - old.get(k, 0) for k, value in needle.items() if value > old.get(k, 0)}

    first_main = accepted.get("phases", {}).get("MAIN", {}).get("firstSendMs")
    end_main = accepted.get("phases", {}).get("MAIN", {}).get("lastResponseMs")
    main = [s for s in samples if first_main is not None and first_main / 1000 <= datetime.fromisoformat(
                s["timestamp"]).timestamp() <= end_main / 1000]
    main_rates = []
    if len(main) >= 2:
        for period in range(1, len(main)):
            previous = main[period-1]
            current = main[period]
            seconds = (datetime.fromisoformat(current["timestamp"]) - datetime.fromisoformat(previous["timestamp"])).total_seconds()
            commits = (current["batch"]["confirmedEvents"] - previous["batch"]["confirmedEvents"] -
                       current["batch"]["alreadyPresentEvents"] + previous["batch"]["alreadyPresentEvents"])
            main_rates.append(commits / seconds)
        main_span = (datetime.fromisoformat(main[-1]["timestamp"]) - datetime.fromisoformat(main[0]["timestamp"])).total_seconds()
        first_c, last_c = main[0]["batch"], main[-1]["batch"]
        main_rate = (last_c["confirmedEvents"] - first_c["confirmedEvents"] - last_c["alreadyPresentEvents"] + first_c["alreadyPresentEvents"]) / main_span
    else:
        main_rate = None
    intervals = {}
    for name, timing in a["timings"].items():
        first = b["timings"].get(name, {"samples": 0, "totalNanos": 0})
        n = timing["samples"] - first["samples"]
        intervals[name] = {"samples": n, "meanMs": ((timing["totalNanos"] - first["totalNanos"]) / n / 1e6 if n else None)}
    result = {"newCommits": confirmed - prior, "previouslyCommitted": prior,
              "transactionLatencyUpperMs": percentiles(bins), "transactionSamples": sum(bins),
              "meanSustainedMainCommitsPerSecond": main_rate,
              "intervalCommitRates": quantiles(main_rates) if main_rates else None,
              "peakResortQueueDepth": max((d for q, d in depths.items() if q in RESORTS), default=None),
              "queueSamples": len(rows), "maxQueues": dict(depths),
              "batchSizes": rediscover(a["batchesBySize"], b["batchesBySize"]),
              "batchTriggers": rediscover(a["batchesByTrigger"], b["batchesByTrigger"]),
              "timings": intervals, "peakPoolWaiters": max(s["jdbcPool"]["waiting"] for s in samples),
              "peakPoolActive": max(s["jdbcPool"]["active"] for s in samples), "unresolvedAtEnd": a["unresolvedEvents"],
              "sampleStart": before["timestamp"], "sampleEnd": after["timestamp"]}
    it.save(directory, "write-path.json", result)
    return result


def verify(stack, directory, day, total, client_code, generation):
    csv_path = next((directory / name for name in ("swipe_metrics_full.csv", "swipe_metrics_full_partial.csv")
                     if (directory / name).is_file()), None)
    if csv_path is None:
        count = int(stack.sql(f"SELECT count(*) FROM skitrak.swipe_events WHERE day_id='{day}'"))
        return {"expected": total, "persisted": count, "clientExit": client_code, "csvPresent": False,
                "complete": False}
    unsorted = directory / "accepted-payloads.unsorted"
    counts, phases, aggregates = load_expected(csv_path, unsorted, day)
    accepted = counts["201"]
    actual = directory / "postgres-payloads.csv"
    totals = directory / "postgres-totals.csv"
    expected = directory / "accepted-payloads.csv"
    database_export(stack, f"SELECT event_id,resort_id,day_id,skier_id,lift_id,ride_time,vertical FROM skitrak.swipe_events "
                    f"WHERE day_id='{day}' ORDER BY event_id", actual)
    database_export(stack, "SELECT resort_id,day_id,skier_id,run_count,total_vertical FROM skitrak.skier_daily_totals "
                    f"WHERE day_id='{day}' ORDER BY resort_id,day_id,skier_id", totals)
    with expected.open("w") as stream:
        subprocess.run(["sort", "-T", str(directory), str(unsorted)], env={**os.environ, "LC_ALL": "C"},
                       stdout=stream, check=True, timeout=150)
    unsorted.unlink()
    import csv
    with totals.open() as stream:
        db_totals = {(r, d, s): [int(n), int(v)] for r, d, s, n, v in csv.reader(stream)}
    accepted_sha, database_sha = digest(expected), digest(actual)
    db_count, unique = map(int, stack.sql(f"SELECT count(*), count(DISTINCT event_id) FROM skitrak.swipe_events WHERE day_id='{day}'").split("|"))
    saved = directory / "persisted_metrics_full.json"
    metrics = json.loads(saved.read_text()) if saved.is_file() else {}
    result = {"httpStatus": dict(counts), "accepted": accepted, "persisted": db_count, "distinctEventIds": unique,
              "expected": total, "clientExit": client_code, "payloadMatch": accepted_sha == database_sha,
              "acceptedSortedSha256": accepted_sha, "databaseSortedSha256": database_sha,
              "aggregatesMatch": db_totals == aggregates, "aggregateRows": len(db_totals),
              "metricsApiPersisted": metrics.get("persistedSwipes"), "phases": phases}
    complete = not client_code and db_count == unique == accepted == sum(counts.values()) == total == metrics.get("persistedSwipes")
    complete = complete and result["payloadMatch"] and result["aggregatesMatch"]
    result["complete"] = complete
    it.save(directory, "verification.json", result)
    if complete:
        expected_top = defaultdict(list)
        for (resort, _, skier), (_, vertical) in aggregates.items():
            expected_top[resort].append((skier, vertical))
        with it.websocket(stack.edge) as ws:
            frames = [it.subscribe(ws, resort, day) for resort in range(1, 11)]
        for resort, frame in enumerate(frames, 1):
            top = sorted(expected_top[str(resort)], key=lambda item: (-item[1], item[0]))[:10]
            assert frame["generation"] == generation and frame["top10"] == [
                {"rank": rank, "skierId": skier, "totalVertical": vertical}
                for rank, (skier, vertical) in enumerate(top, 1)], frame
        it.save(directory, "websocket-snapshots.json", frames)
    for path in (expected, actual, totals, csv_path):
        subprocess.run(["gzip", "-1", str(path)], check=True, timeout=120)
    return result


def run(stack, name, suffix, day, total, target, generation, stop_at=None, profile=None, ws_drain=None):
    global STOP
    out = HERE / (name + suffix)
    out.mkdir()
    warm = min(target, PROFILES["defaults"]["warmupRps"])
    estimate = WARMUP / warm + (total - WARMUP) / target
    remaining = (stop_at - it.now()).total_seconds() if stop_at else None
    if remaining is not None and remaining < estimate + 90:
        result = {"status": "NOT RUN", "reason": "Insufficient time before benchmark cutoff",
                  "minimumSeconds": estimate + 90, "secondsRemaining": remaining}
        it.save(out, "result.json", result)
        return result
    assert 32000 < total <= 2000000 and int(stack.sql(f"SELECT count(*) FROM skitrak.swipe_events WHERE day_id='{day}'")) == 0
    assert int(stack.sql("SELECT generation FROM skitrak.consumer_owner")) == generation
    it.wait("zero starting queue depth", partial(quiet, stack), timeout=90)
    settings = {"HTTP_BASE_URL": stack.edge, "WS_BASE_URL": stack.edge.replace("http://", "ws://") + "/leaderboard",
                "LOAD_DAY_ID": str(day), "SKITRAK_REPORT_METRICS": "true", "LOAD_TOTAL_EVENTS": str(total),
                "TARGET_RPS": str(target), "WARMUP_TARGET_RPS": str(warm)}
    command = [sys.executable, str(ROOT / "monitoring/guarded_client.py"), "--queues", str(out / "queues.jsonl"),
               "--output-dir", str(out / "guard"), "--stale-seconds", "5", "--", JAVA,
               "-Xms256m", "-Xmx1400m", "-Xlog:gc:file=client-gc.log",
               "-cp", str(ROOT / "client-part2/target/classes"), "LoadClient", "full",
               str(ws_drain or PROFILES["defaults"]["wsDrainSeconds"]), str(PROFILES["defaults"]["mainThreads"]),
               str(PROFILES["defaults"]["warmupThreads"])]
    it.save(out, "client-config.json", {"command": command, "env": settings, "started": it.iso(it.now()),
                                        "idealSendSeconds": estimate, "batchSize": (profile or {}).get("batchSize",100),
                                        "flushMs": (profile or {}).get("flushMs",100), "profile": profile,
                                        "database": stack.database, "rabbitVhost": stack.env["A3_RABBIT_VHOST"],
                                        "queueGuardSourceSha256": digest(ROOT / "monitoring/guarded_client.py")})
    env = {key: value for key, value in os.environ.items() if not key.startswith("LOAD_METRICS_")}
    try:
        print(f"START {name}{suffix}: day={day}, target={target}/s, total={total}, ideal={estimate:.1f}s", flush=True)
        with Telemetry(out, stack.database, stack.env["A3_RABBIT_VHOST"]) as telemetry:
            telemetry.start()
            with (out / "client.log").open("w") as log:
                STOP = subprocess.Popen(command, env={**env, **settings}, cwd=out, stdout=log, stderr=subprocess.STDOUT)
                try:
                    remaining = max(2, (stop_at - it.now()).total_seconds()) if stop_at else None
                    client_code = STOP.wait(timeout=remaining)
                except subprocess.TimeoutExpired:
                    STOP.send_signal(signal.SIGINT)
                    client_code = STOP.wait(timeout=25)
                    it.save(out, "deadline-stop.json", {"deadline": it.iso(stop_at)})
                finally:
                    if STOP and STOP.poll() is None:
                        STOP.send_signal(signal.SIGINT)
                        STOP.wait(timeout=25)
                    STOP = None
            stack.drained(out)
            sleep(3)
            outcome = verify(stack, out, day, total, client_code, generation)
            stats = measure(out, outcome, generation)
        result = {"status": "PASS" if outcome["complete"] else "FAIL", "workload": name, "targetRps": target,
                  "day": day, "verification": outcome, "writePath": stats, "finished": it.iso(it.now())}
        it.save(out, "result.json", result)
        print(f"{result['status']} {name}{suffix}: persisted={outcome.get('persisted')}, client={client_code}, "
              f"queue peak={stats['peakResortQueueDepth']}, commit/s={stats['meanSustainedMainCommitsPerSecond']}", flush=True)
        return result
    except Exception as error:
        result = {"status": "FAIL", "workload": name, "targetRps": target, "day": day, "error": repr(error)}
        it.save(out, "result.json", result)
        raise


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--cutoff", help="Optional sender cutoff in Pacific time")
    parser.add_argument("--cases", nargs="+", choices=("baseline", "stress", "rate-check", "endurance"), default=("baseline", "stress", "endurance"))
    parser.add_argument("--baseline-retry", action="store_true", help="Use the fresh day 43 and retain day 40 evidence")
    parser.add_argument("--stress-retry", action="store_true", help="Use a fresh day for a formal stress rerun")
    parser.add_argument("--stress-retry-number", type=int, default=1)
    args = parser.parse_args()
    if args.baseline_retry and args.cases != ["baseline"]:
        parser.error("--baseline-retry requires --cases baseline")
    if args.stress_retry and args.cases != ["stress"]:
        parser.error("--stress-retry requires --cases stress")
    if args.stress_retry_number < 1 or (args.stress_retry_number != 1 and not args.stress_retry):
        parser.error("A stress retry number greater than one requires --stress-retry")
    stop_at = datetime.fromisoformat(args.cutoff).replace(tzinfo=PACIFIC) if args.cutoff else None
    smoke = json.loads((HERE / "alb-validation/result.json").read_text())
    assert smoke["status"] == "PASS", smoke
    stack = AwsBenchmarkStack(HERE, Path(os.environ["A3_BROKER_PASSWORD_FILE"]).read_text().strip())
    try:
        stack.rabbit = stack.tunnel("benchmark-rabbit-management", deploy.PROCESSING, "127.0.0.1", 15672)
        generation = int(stack.sql("SELECT generation FROM skitrak.consumer_owner"))
        for name in args.cases:
            if name == "rate-check":
                target = PROFILES["workloads"]["stress"]["targetRps"]
                run(stack, name, "", 44, WARMUP + target * 60, target, generation, stop_at)
                continue
            workload = PROFILES["workloads"][name]
            if name != "endurance":
                suffix = "-retry" if args.baseline_retry or args.stress_retry else ""
                if args.stress_retry and args.stress_retry_number > 1:
                    suffix = f"-retry-{args.stress_retry_number}"
                day = (43 if args.baseline_retry else 40) if name == "baseline" else (
                    44+args.stress_retry_number if args.stress_retry else 41)
                run(stack, name, suffix, day, workload["total"], workload["targetRps"], generation,
                    stop_at)
                continue
            sustainable = []
            for previous in ("baseline", "stress", "rate-check"):
                path = HERE / previous / "result.json"
                if not path.exists():
                    continue
                result = json.loads(path.read_text())
                if result["status"] == "PASS" and result["writePath"]["meanSustainedMainCommitsPerSecond"]:
                    sustainable.append((result["targetRps"], result["writePath"]["meanSustainedMainCommitsPerSecond"], previous))
            if not sustainable:
                (HERE / "endurance").mkdir()
                it.save(HERE / "endurance", "result.json", {"status": "NOT RUN", "reason": "No passing sustained AWS rate"})
                continue
            offered, committed, previous = max(sustainable)
            target = math.floor(workload["fractionOfMeasuredMax"] * min(offered, committed))
            it.save(HERE, "endurance-rate.json", {"passingWorkload": previous, "offeredRps": offered,
                "measuredSustainedCommitsPerSecond": committed, "targetRps": target, "mainSeconds": workload["mainSeconds"]})
            run(stack, name, "", 42, WARMUP + target * workload["mainSeconds"], target, generation, stop_at)
    finally:
        stack.close()


if __name__ == "__main__":
    main()
