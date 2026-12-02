"""Run report workloads against isolated local PostgreSQL, RabbitMQ and two ingest nodes."""

import argparse
from collections import Counter, defaultdict
from concurrent.futures import ThreadPoolExecutor
import csv
from datetime import datetime
import hashlib
import json
import os
from pathlib import Path
import subprocess
from threading import Event, Thread
from time import monotonic, sleep
from urllib.parse import quote
from uuid import uuid4

from integration import COMPOSE, LIFTS, ROOT, Stack, api, iso, now, save, subscribe, wait, websocket
from query_benchmark import collect as collect_queries

PROFILES = json.loads((ROOT / "load-tests/profiles.json").read_text())
RESORTS = {f"resort.{index}" for index in range(1, 11)}
PG_SAMPLE = ROOT / "monitoring/postgres_sample.sql"
ARTIFACTS = ("server-v2/target/ski-servlet-1.0-SNAPSHOT.war",
             "consumer-v3/target/consumer-v3-1.0-SNAPSHOT-all.jar",
             "client-part2/target/classes/LoadClient.class")


def write_line(stream, row):
    stream.write(json.dumps(row, separators=(",", ":")) + "\n")
    stream.flush()


class BenchmarkStack(Stack):
    def __init__(self, directory, profile):
        super().__init__(directory)
        self.command = ["docker", "compose", "-f", str(COMPOSE),
                        "-f", str(ROOT / "monitoring/postgres-benchmark.compose.yaml"),
                        "-f", str(ROOT / "load-tests/local-benchmark.compose.yaml"),
                        "-p", "a3-bench-" + uuid4().hex[:12]]
        self.env.update(A3_BATCH_SIZE=str(profile["batchSize"]), A3_FLUSH_MS=str(profile["flushMs"]),
                        A3_BATCH_MODE="MIXED", A3_GENERATION_PROBE_MS="5000", A3_REPORT_MS="2000")
        for name in ("A3_INGEST_CHANNEL_POOL", "A3_READ_CONNECTIONS", "A3_GLOBAL_CAPACITY",
                     "A3_RESORT_CAPACITY", "A3_PREFETCH", "A3_INTAKE_THREADS", "A3_AGGREGATION_THREADS",
                     "A3_WRITERS", "A3_WRITE_CONNECTIONS"):
            self.env.pop(name, None)

    def start(self):
        super().start()
        self.sql("CREATE EXTENSION pg_stat_statements")
        self.run("up", "-d", "edge")
        self.edge = f"http://127.0.0.1:{self.port('edge', 8080)}/server-v2"
        wait("edge health", lambda: api(self.edge, "/health")["leaderboardReady"])
        self.containers = self.run("ps", "-q", capture=True).split()
        identities = subprocess.check_output(["docker", "inspect", "--format",
            '{{index .Config.Labels "com.docker.compose.service"}} {{.Name}} {{.Image}} {{.Config.Image}}',
            *self.containers], text=True).splitlines()
        self.services = {line.split()[1].lstrip("/"): line.split()[0] for line in identities}
        save(self.directory, "environment.json", {
            "containers": identities, "endpoints": [self.edge, *self.hosts],
            "docker": subprocess.check_output(["docker", "info", "--format",
                "{{.NCPU}} CPUs, {{.MemTotal}} bytes, {{.KernelVersion}}, {{.OperatingSystem}}"], text=True).strip(),
            "serviceSettings": [
                [name, key] for name, port in (("consumer", "SKITRAK_"), ("ingest-a", "SKITRAK_"))
                for key in self.run("exec", "-T", name, "printenv", capture=True).splitlines()
                if key.startswith(port) and "PASSWORD=" not in key and "USER=" not in key
            ],
            "postgresSettings": self.sql("SELECT name,setting,unit FROM pg_settings WHERE name IN "
                "('max_connections','shared_buffers','work_mem','effective_cache_size','wal_level','synchronous_commit',"
                "'fsync','track_io_timing','max_wal_size','checkpoint_timeout','deadlock_timeout',"
                "'shared_preload_libraries','autovacuum','log_lock_waits') ORDER BY name"),
            "rabbitVersion": self.run("exec", "-T", "rabbit", "rabbitmqctl", "version", capture=True).strip(),
            "serverJava": subprocess.check_output([*self.command, "exec", "-T", "consumer", "java", "-version"],
                                                   env=self.env, text=True, stderr=subprocess.STDOUT),
        })

    def pg_sample(self):
        result = subprocess.run([*self.command, "exec", "-T", "postgres", "psql", "-XqAt", "-v",
            "ON_ERROR_STOP=1", "-U", "skitrak", "-d", "skitrak"],
            input=PG_SAMPLE.read_text(), capture_output=True, text=True, env=self.env, check=True, timeout=15)
        return json.loads(result.stdout)

    def container_sample(self):
        lines = subprocess.check_output(["docker", "stats", "--no-stream", "--format", "{{json .}}",
                                         *self.containers], text=True, timeout=15).splitlines()
        rows = [json.loads(line) for line in lines]
        for row in rows:
            row["service"] = self.services[row["Name"]]
        return {"utc": iso(now()), "containers": rows}

    def disk_sample(self):
        return {"utc": iso(now()), "pg": self.sql("SELECT json_build_object('databaseBytes', "
                "pg_database_size(current_database()), 'swipeBytes', pg_total_relation_size('skitrak.swipe_events'), "
                "'totalsBytes', pg_total_relation_size('skitrak.skier_daily_totals'), "
                "'walBytes', (SELECT wal_bytes FROM pg_stat_wal))"),
                "pgDisk": self.run("exec", "-T", "postgres", "df", "-Pk", "/var/lib/postgresql/data", capture=True),
                "rabbitDisk": self.run("exec", "-T", "rabbit", "df", "-Pk", "/var/lib/rabbitmq", capture=True)}

    def queue_sample(self):
        state = self.queue_state()
        if not RESORTS <= state.keys():
            raise RuntimeError("Incomplete resort queue sample")
        dlq_declared = "skitrak.swipes.dlq" in state
        if not dlq_declared:
            # Consumer v3 declares this queue on the first dead-letter publication.
            state["skitrak.swipes.dlq"] = {"ready": 0, "unacknowledged": 0, "consumers": 0}
        if any(type(q[k]) is not int for q in state.values() for k in ("ready", "unacknowledged")):
            raise RuntimeError("Queue totals unavailable")
        return {"utc": iso(now()), "dlqDeclared": dlq_declared, "queues": [{"name": name, "messages_ready": q["ready"],
                "messages_unacknowledged": q["unacknowledged"], "consumers": q["consumers"]}
                for name, q in sorted(state.items())]}


def sampler(directory, name, period, operation, stop):
    with (directory / f"{name}.jsonl").open("w") as stream:
        while not stop.is_set():
            started = monotonic()
            try:
                write_line(stream, operation())
            except Exception as error:
                write_line(stream, {"utc": iso(now()), "error": repr(error)})
            stop.wait(max(0, period - (monotonic() - started)))


def inspect_client(pid):
    usage = subprocess.check_output(["ps", "-o", "rss=,pcpu=", "-p", str(pid)], text=True).split()
    return {"utc": iso(now()), "rssKiB": int(usage[0]), "cpuPercent": float(usage[1])}


def run_client(stack, directory, args, total, target, day):
    settings = {"HTTP_BASE_URL": stack.edge, "WS_BASE_URL": stack.edge.replace("http://", "ws://") + "/leaderboard",
                "LOAD_DAY_ID": str(day), "SKITRAK_REPORT_METRICS": "true", "LOAD_TOTAL_EVENTS": str(total),
                "TARGET_RPS": str(target), "WARMUP_TARGET_RPS": str(min(target, 300))}
    command = [args.java, "-Xms256m", "-Xmx1400m", "-Xlog:gc:file=client-gc.log",
               "-cp", str(ROOT / "client-part2/target/classes"), "LoadClient", "full", "16", "96", "32"]
    save(directory, "client-config.json", {"command": command, "env": settings})
    env = {key: value for key, value in os.environ.items() if not key.startswith("LOAD_METRICS_")}
    with (directory / "client.log").open("w") as log:
        client = subprocess.Popen(command, cwd=directory, env={**env, **settings},
                                  stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True)
        stop = Event()
        resources = Thread(target=sampler, args=(directory, "client-resources", 5,
                           lambda: inspect_client(client.pid), stop), daemon=True)

        def collect_output():
            with (directory / "client-timeline.jsonl").open("w") as timeline, client.stdout:
                for line in client.stdout:
                    log.write(line)
                    log.flush()
                    if line.startswith("==========") or line.startswith("PERSISTED_METRICS"):
                        write_line(timeline, {"utc": iso(now()), "line": line.strip().split(" {", 1)[0]})

        reader = Thread(target=collect_output, daemon=True)
        reader.start()
        resources.start()
        last_valid = monotonic()
        deadline = last_valid + 150 + 2 * (32000 / min(target, 300) + (total - 32000) / target)
        reason = None
        try:
            with (directory / "queues.jsonl").open() as samples:
                while client.poll() is None:
                    offset = samples.tell()
                    line = samples.readline()
                    if line.endswith("\n"):
                        sample = json.loads(line)
                        if "queues" in sample:
                            age = (now() - datetime.fromisoformat(sample["utc"])).total_seconds()
                            if age < 5:
                                last_valid = monotonic()
                                maximum = max(q["messages_ready"] + q["messages_unacknowledged"]
                                              for q in sample["queues"] if q["name"] in RESORTS)
                                dlq = next(q for q in sample["queues"] if q["name"] == "skitrak.swipes.dlq")
                                if maximum > 1000 or dlq["messages_ready"] or dlq["messages_unacknowledged"]:
                                    reason = {"queueSample": sample, "maxResortDepth": maximum}
                    else:
                        samples.seek(offset)
                        sleep(.1)
                    if reason or monotonic() - last_valid > 8 or monotonic() > deadline:
                        save(directory, "client-guard-stop.json", reason or {"error": "telemetry stale or run deadline"})
                        break
        finally:
            if client.poll() is None:
                client.terminate()
                try:
                    client.wait(timeout=25)
                except subprocess.TimeoutExpired:
                    client.kill()
                    client.wait()
            stop.set()
            resources.join()
            reader.join()
    return client.returncode


def load_expected(csv_path, pairs, day):
    aggregates = defaultdict(lambda: [0, 0])
    phases = {}
    counts = Counter()
    with csv_path.open() as stream, pairs.open("w") as payloads:
        for row in csv.DictReader(stream):
            status = row["statusCode"]
            counts[status] += 1
            if status != "201":
                continue
            assert row["dayID"] == str(day)
            identity = row["resortID"], row["dayID"], row["skierID"]
            vertical = int(LIFTS[row["liftID"]])
            payloads.write(",".join((row["eventId"], *identity, row["liftID"], row["rideTime"], str(vertical))) + "\n")
            aggregates[identity][0] += 1
            aggregates[identity][1] += vertical
            sent = round(datetime.fromisoformat(row["timestamp"]).timestamp() * 1000)
            returned = round(datetime.fromisoformat(row["responseTimestamp"]).timestamp() * 1000)
            phase = phases.setdefault(row["phase"], {"count": 0, "firstSendMs": sent, "lastResponseMs": returned})
            phase["count"] += 1
            phase["firstSendMs"] = min(phase["firstSendMs"], sent)
            phase["lastResponseMs"] = max(phase["lastResponseMs"], returned)
    return counts, phases, aggregates


def copy_csv(stack, sql, path):
    with path.open("w") as stream:
        subprocess.run([*stack.command, "exec", "-T", "postgres", "psql", "-XqAt", "-v", "ON_ERROR_STOP=1",
                        "-U", "skitrak", "-d", "skitrak", "-c", f"COPY ({sql}) TO STDOUT CSV"],
                       stdout=stream, env=stack.env, check=True, timeout=150)


def digest(path):
    with path.open("rb") as stream:
        return hashlib.file_digest(stream, "sha256").hexdigest()


def verify(stack, directory, expected, day, client_code):
    csv_path = directory / "swipe_metrics_full.csv"
    if not csv_path.exists():
        csv_path = directory / "swipe_metrics_full_partial.csv"
    expected_payloads = directory / "accepted-payloads.unsorted"
    counts, phases, aggregates = load_expected(csv_path, expected_payloads, day)
    accepted = counts["201"]
    actual = directory / "postgres-payloads.csv"
    copy_csv(stack, f"SELECT event_id,resort_id,day_id,skier_id,lift_id,ride_time,vertical FROM skitrak.swipe_events "
                    f"WHERE day_id='{day}' ORDER BY event_id", actual)
    sorted_file = directory / "accepted-payloads.csv"
    with sorted_file.open("w") as stream:
        subprocess.run(["sort", "-T", str(directory), str(expected_payloads)], stdout=stream,
                       env={**os.environ, "LC_ALL": "C"}, check=True, timeout=150)
    digests = {"acceptedSortedSha256": digest(sorted_file), "databaseSortedSha256": digest(actual)}
    expected_payloads.unlink()
    persisted = int(stack.sql("SELECT count(*) FROM skitrak.swipe_events"))
    totals = directory / "postgres-totals.csv"
    copy_csv(stack, "SELECT resort_id,day_id,skier_id,run_count,total_vertical FROM skitrak.skier_daily_totals "
                    "ORDER BY resort_id,day_id,skier_id", totals)
    with totals.open() as stream:
        db_totals = {(r, d, s): [int(n), int(v)] for r, d, s, n, v in csv.reader(stream)}
    saved = directory / "persisted_metrics_full.json"
    metrics = json.loads(saved.read_text()) if saved.exists() else {}
    result = {"httpStatus": counts, "accepted": accepted, "persisted": persisted, "expected": expected,
              "clientExit": client_code, "payloadMatch": len(set(digests.values())) == 1, **digests,
              "aggregatesMatch": db_totals == aggregates, "aggregateRows": len(db_totals),
              "metricsApiPersisted": metrics.get("persistedSwipes"), "phases": phases}
    save(directory, "verification.json", result)
    assert result["payloadMatch"] and result["aggregatesMatch"] and persisted == accepted, result
    if client_code or accepted != expected or sum(counts.values()) != expected or metrics.get("persistedSwipes") != expected:
        raise RuntimeError(f"Workload did not finish as configured: {result}")
    snapshots = {}
    expected_top = defaultdict(list)
    for (resort, _, skier), (_, vertical) in aggregates.items():
        expected_top[resort].append((skier, vertical))
    for host in stack.hosts:
        with websocket(host) as ws:
            frames = [subscribe(ws, resort, day) for resort in range(1, 11)]
        for resort, frame in enumerate(frames, 1):
            top = sorted(expected_top[str(resort)], key=lambda item: (-item[1], item[0]))[:10]
            assert frame["generation"] == 1 and frame["top10"] == [
                {"rank": rank, "skierId": skier, "totalVertical": vertical}
                for rank, (skier, vertical) in enumerate(top, 1)], frame
        snapshots[host] = frames
    save(directory, "websocket-snapshots.json", snapshots)
    for path in (sorted_file, actual, totals, csv_path):
        subprocess.run(["gzip", "-1", str(path)], check=True, timeout=150)
    return result


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--suite", choices=("tuning", "baseline", "stress", "endurance", "pilot", "step"), required=True)
    parser.add_argument("--batch", choices=[row["id"] for row in PROFILES["batchTuning"]])
    parser.add_argument("--session", type=Path, required=True)
    parser.add_argument("--target", type=int)
    parser.add_argument("--total", type=int)
    parser.add_argument("--java", required=True)
    args = parser.parse_args()
    args.session = args.session.resolve()
    args.session.mkdir(parents=True, exist_ok=True)
    for artifact in ARTIFACTS:
        if not (ROOT / artifact).is_file():
            parser.error(f"Build the JDK 11 artifacts first. Missing {artifact}")
    # Resolve Docker only through Docker Desktop's local socket.
    endpoint = subprocess.check_output(["docker", "context", "inspect", "--format",
                                       "{{.Endpoints.docker.Host}}"], text=True).strip()
    if not endpoint.startswith("unix:") or os.environ.get("DOCKER_HOST"):
        parser.error("Set the active Docker context to the local Docker Desktop Unix socket")
    if args.suite != "tuning" and not args.batch:
        parser.error("Select a --batch for this workload")
    if args.suite in ("pilot", "step", "endurance") and not args.target:
        parser.error("Provide a --target")
    if args.suite in ("pilot", "step") and not args.total:
        parser.error("Provide a --total")
    settings = PROFILES["workloads"].get(args.suite, {})
    target = args.target or settings.get("targetRps")
    total = args.total or (32000 + target * settings["mainSeconds"] if args.suite == "endurance" else settings["total"])
    if target < 1 or not 32001 <= total <= 2000000:
        parser.error("Workload outside client bounds")
    for index, profile in enumerate(PROFILES["batchTuning"], 31):
        if args.batch and profile["id"] != args.batch:
            continue
        day = index if args.suite == "tuning" else {"pilot": 30, "baseline": 40, "stress": 41,
                                                  "endurance": 42, "step": 43}[args.suite]
        directory = args.session / (args.suite + "-" + profile["id"] + "-" + now().strftime("%H%M%S")
                                    + "-" + uuid4().hex[:4])
        directory.mkdir()
        print(f"{iso(now())} START {directory.name} total={total} target={target}", flush=True)
        save(directory, "workload.json", {"profile": profile, "suite": args.suite, "total": total,
             "target": target, "day": day, "start": iso(now()),
             "artifacts": {artifact: digest(ROOT / artifact) for artifact in ARTIFACTS}})
        stack = BenchmarkStack(directory, profile)
        stop = Event()
        try:
            stack.start()
            stack.drained(directory)
            with ThreadPoolExecutor(max_workers=4) as workers:
                operations = [("queues", 1, stack.queue_sample), ("postgres", 2, stack.pg_sample),
                              ("containers", 5, stack.container_sample), ("disk", 30, stack.disk_sample)]
                for name, seconds, fn in operations:
                    workers.submit(sampler, directory, name, seconds, fn, stop)
                try:
                    wait("initial database and queue sample",
                         lambda: all(path.exists() and keyword in path.read_text() for path, keyword in
                                     ((directory / "queues.jsonl", '"queues"'),
                                      (directory / "postgres.jsonl", '"statementCalls"'))))
                    client_code = run_client(stack, directory, args, total, target, day)
                    stack.drained(directory)
                    # Keep the consumer alive for a subsequent metrics sample with final counters.
                    sleep(2.2)
                finally:
                    stop.set()
            log = stack.run("logs", "--no-color", "--timestamps", "consumer", capture=True)
            (directory / "consumer.log").write_text(log)
            result = verify(stack, directory, total, day, client_code)
            if args.suite in ("baseline", "stress", "endurance"):
                save(directory, "disk-after-drain.json", stack.disk_sample())
                copy_csv(stack, "SELECT server_id,count(*) FROM skitrak.swipe_events GROUP BY server_id ORDER BY server_id",
                         directory / "ingest-distribution.csv")
                copy_csv(stack, "SELECT relname,indexrelname,idx_scan,idx_tup_read,pg_relation_size(indexrelid) "
                         "FROM pg_stat_user_indexes WHERE schemaname='skitrak' ORDER BY relname,indexrelname",
                         directory / "index-usage-before-queries.csv")
                copy_csv(stack, "SELECT calls,total_exec_time,mean_exec_time,shared_blks_hit,shared_blks_read,"
                         "temp_blks_written,query FROM pg_stat_statements WHERE toplevel ORDER BY total_exec_time DESC LIMIT 30",
                         directory / "postgres-top-statements-before-queries.csv")
                collect_queries(stack, directory, result, day)
            save(directory, "result.json", {"status": "PASS", "end": iso(now()), **result})
            print(f"{iso(now())} PASS {directory.name}", flush=True)
        except BaseException as error:
            save(directory, "result.json", {"status": "FAIL", "end": iso(now()), "error": repr(error)})
            print(f"{iso(now())} FAIL {directory.name} {error!r}", flush=True)
            raise
        finally:
            stop.set()
            try:
                stack.run("stop", "consumer", check=False)
                stack.save_logs()
            finally:
                stack.close()


if __name__ == "__main__":
    main()
