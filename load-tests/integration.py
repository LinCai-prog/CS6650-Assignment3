"""Run only the deterministic, 1K and 10K checks on disposable local Docker services."""

import argparse
import base64
from collections import Counter, defaultdict
import csv
from datetime import datetime, timedelta, timezone
from http.client import HTTPException
import io
import json
import os
from pathlib import Path
import re
import secrets
import subprocess
from time import monotonic, sleep
from urllib.error import HTTPError, URLError
from urllib.parse import quote, urlencode
from urllib.request import Request, urlopen
from uuid import UUID, uuid4

from websockets.sync.client import connect

ROOT = Path(__file__).resolve().parents[1]
COMPOSE = ROOT / "deployment/assignment3.compose.yaml"
LIFTS = json.loads((ROOT / "server-v2/src/main/resources/lift_vertical.json").read_text())["lifts"]


def now():
    return datetime.now(timezone.utc)


def iso(value):
    return value.isoformat().replace("+00:00", "Z")


def wait(label, check, timeout=90):
    deadline = monotonic() + timeout
    last = None
    while monotonic() < deadline:
        try:
            result = check()
            if result:
                return result
        except (URLError, HTTPException, ConnectionError, subprocess.CalledProcessError, TimeoutError) as error:
            last = error
        sleep(0.25)
    raise AssertionError(f"Timed out waiting for {label}. Last transient error: {last}")


def save(directory, filename, value):
    (directory / filename).write_text(json.dumps(value, indent=2) + "\n")


def request(url, data=None, headers=None):
    with urlopen(Request(url, data=data, headers=headers or {}), timeout=15) as response:
        return response.status, json.load(response)


class Stack:
    def __init__(self, directory):
        self.directory = directory
        self.env = {**os.environ, "A3_POSTGRES_PASSWORD": secrets.token_hex(24),
                    "A3_RABBIT_PASSWORD": secrets.token_hex(24), "A3_GENERATION_PROBE_MS": "500",
                    "A3_RABBIT_VHOST": "skitrak-a3"}
        self.command = ["docker", "compose", "-f", str(COMPOSE), "-p", "a3-it-" + uuid4().hex[:10]]

    def run(self, *arguments, capture=False, check=True):
        return subprocess.run([*self.command, *arguments], cwd=ROOT, env=self.env,
                              text=True, check=check, capture_output=capture, timeout=150).stdout

    def sql(self, sql):
        return self.run("exec", "-T", "postgres", "psql", "-XAt", "-v", "ON_ERROR_STOP=1", "-U", "skitrak",
                        "-d", "skitrak", "-c", sql, capture=True).strip()

    def port(self, service, port):
        return int(self.run("port", service, str(port), capture=True).strip().rsplit(":", 1)[1])

    def start(self):
        self.run("up", "-d", "--wait", "postgres", "rabbit")
        initial = self.sql("SELECT (SELECT generation FROM skitrak.consumer_owner), "
                           "(SELECT last_generation FROM skitrak.consumer_recovery_probe), "
                           "(SELECT count(*) FROM skitrak.swipe_events), "
                           "(SELECT count(*) FROM skitrak.skier_daily_totals)")
        assert initial == "0|0|0|0", initial
        save(self.directory, "fresh-database.json", {"version": self.sql("SHOW server_version"),
             "ownerGeneration": 0, "probeGeneration": 0, "swipeCount": 0, "dailyTotalsCount": 0})
        self.run("up", "-d", "ingest-a", "ingest-b")
        self.hosts = [f"http://127.0.0.1:{self.port(ingest, 8080)}/server-v2" for ingest in ("ingest-a", "ingest-b")]
        self.rabbit = f"http://127.0.0.1:{self.port('rabbit', 15672)}"
        for host in self.hosts:
            # SkierServlet initializes lazily. This GET opens its publisher and declares the swipe queues.
            wait("swipe topology", lambda: request(host + "/skiers/stats")[0] == 200)
        self.run("up", "-d", "consumer")
        wait("consumer ownership", lambda: self.sql("SELECT generation FROM skitrak.consumer_owner") == "1")
        for host in self.hosts:
            wait("ingest health", lambda: request(host + "/health")[1]["leaderboardReady"])

    def queue_state(self):
        auth = base64.b64encode(("skitrak:" + self.env["A3_RABBIT_PASSWORD"]).encode()).decode()
        vhost = quote(self.env["A3_RABBIT_VHOST"], safe="")
        queues = request(self.rabbit + "/api/queues/" + vhost, headers={"Authorization": "Basic " + auth})[1]
        return {q["name"]: {"ready": q.get("messages_ready"), "unacknowledged": q.get("messages_unacknowledged"),
                           "consumers": q.get("consumers")}
                for q in queues if q["name"].startswith("resort.") or q["name"] == "skitrak.swipes.dlq"}

    def drained(self, directory):
        def empty():
            state = self.queue_state()
            if len([q for q in state if q.startswith("resort.")]) != 10:
                return None
            if all(q["ready"] == q["unacknowledged"] == 0 for q in state.values()):
                return state
            return None
        data = wait("ready and unacknowledged queue counts to reach zero", empty)
        save(directory, "rabbit-queues.json", data)

    def consumer_metrics(self, generation):
        output = self.run("logs", "--no-color", "--tail", "30", "consumer", capture=True)
        for line in reversed(output.splitlines()):
            if "SKITRAK_METRICS " in line:
                sample = json.loads(line.split("SKITRAK_METRICS ", 1)[1])
                if sample["generation"] == generation:
                    return sample
        return None

    def duplicate_observed(self, generation, previous):
        sample = self.consumer_metrics(generation)
        return sample if sample and sample["batch"]["duplicateDeliveries"] > previous else None

    def save_logs(self):
        for name in ("postgres", "rabbit", "ingest-a", "ingest-b", "consumer"):
            output = self.run("logs", "--no-color", name, capture=True, check=False)
            (self.directory / (name + ".log")).write_text(output or "")

    def close(self):
        self.run("down", "--volumes", "--remove-orphans")


def swipe(number, resort, day, skier, lift, ride):
    return dict(event_id=str(UUID(int=number)), resort_id=str(resort), day_id=str(day), skier_id=str(skier),
                lift_id=str(lift), ride_time=str(ride), vertical=str(LIFTS[str(lift)]))


def post(host, event):
    endpoint = (f"{host}/skiers/{event['resort_id']}/seasons/2026/days/{event['day_id']}"
                f"/skiers/{event['skier_id']}")
    status, _ = request(endpoint, json.dumps({"liftID": int(event["lift_id"]),
                        "time": int(event["ride_time"])}).encode(),
                        {"Content-Type": "application/json", "X-Event-ID": event["event_id"]})
    assert status == 201, (status, event)


def top10(events, resort, day):
    totals = Counter()
    for event in events:
        if event["resort_id"] == str(resort) and event["day_id"] == str(day):
            totals[event["skier_id"]] += int(event["vertical"])
    return [{"rank": rank, "skierId": skier, "totalVertical": vertical}
            for rank, (skier, vertical) in enumerate(sorted(totals.items(), key=lambda row: (-row[1], row[0]))[:10], 1)]


def compare_database(stack, events, directory):
    days = ",".join("'" + day + "'" for day in sorted({e["day_id"] for e in events}))
    restriction = f"WHERE day_id IN ({days})"
    wait("all accepted swipes persisted",
         lambda: int(stack.sql(f"SELECT count(*) FROM skitrak.swipe_events {restriction}")) >= len(events))
    recorded = stack.sql("COPY (SELECT event_id,resort_id,day_id,skier_id,lift_id,ride_time,vertical "
                         f"FROM skitrak.swipe_events {restriction} ORDER BY event_id) TO STDOUT CSV HEADER")
    (directory / "postgres-swipes.csv").write_text(recorded + "\n")
    rows = list(csv.DictReader(io.StringIO(recorded)))
    assert len(rows) == len(events), (len(rows), len(events))
    assert {row["event_id"]: row for row in rows} == {row["event_id"]: row for row in events}, "Stored payload mismatch"
    aggregates = defaultdict(lambda: [0, 0])
    for event in events:
        value = aggregates[(event["resort_id"], event["day_id"], event["skier_id"])]
        value[0] += 1
        value[1] += int(event["vertical"])
    totals = stack.sql("COPY (SELECT resort_id,day_id,skier_id,run_count,total_vertical "
                       f"FROM skitrak.skier_daily_totals {restriction} ORDER BY resort_id,day_id,skier_id)"
                       " TO STDOUT CSV HEADER")
    (directory / "postgres-totals.csv").write_text(totals + "\n")
    assert {(row["resort_id"], row["day_id"], row["skier_id"]):
            [int(row["run_count"]), int(row["total_vertical"])]
            for row in csv.DictReader(io.StringIO(totals))} == dict(aggregates), "Aggregate mismatch"
    print(f"PASS persisted payloads and daily aggregates for {len(events)} unique event IDs", flush=True)


def websocket(host):
    return connect(host.replace("http://", "ws://") + "/leaderboard", open_timeout=10, proxy=None)


def receive(ws, predicate, timeout=20):
    deadline = monotonic() + timeout
    while deadline > monotonic():
        frame = json.loads(ws.recv(timeout=deadline - monotonic()))
        if predicate(frame):
            return frame
    raise AssertionError("Expected WebSocket frame did not arrive")


def subscribe(ws, resort, day):
    ws.send(json.dumps({"action": "subscribe", "resortId": str(resort), "dayId": str(day)}))
    return receive(ws, lambda frame: frame.get("type") == "leaderboard_snapshot"
                   and frame.get("resortId") == str(resort) and frame.get("dayId") == str(day))


def verify_boards(stack, events, directory, day, generation):
    snapshots = {}
    for host in stack.hosts:
        with websocket(host) as ws:
            frames = [subscribe(ws, resort, day) for resort in range(1, 11)]
        for resort, frame in enumerate(frames, 1):
            assert frame["generation"] == generation and frame["top10"] == top10(events, resort, day), frame
        snapshots[host] = frames
    save(directory, "websocket-snapshots.json", snapshots)
    print(f"PASS top 10 for all resorts on both ingest hosts at generation {generation}", flush=True)


def api(host, path, **parameters):
    query = "?" + urlencode(parameters) if parameters else ""
    return request(host + path + query)[1]


def expect_bad_request(host, path, **parameters):
    try:
        api(host, path, **parameters)
    except HTTPError as error:
        assert error.code == 400 and "error" in json.load(error), error
    else:
        raise AssertionError(f"Expected HTTP 400 for {path}")


def deterministic(stack, directory):
    start = now() - timedelta(seconds=2)
    expect_bad_request(stack.hosts[0], "/skiers/+42/stats")
    expect_bad_request(stack.hosts[1], "/metrics", startTime="invalid", endTime=iso(now()))
    expect_bad_request(stack.hosts[1], "/metrics", startTime=iso(start), endTime=iso(start))
    events = [swipe(1, 1, 17, 42, 1, 1), swipe(2, 1, 17, 42, 2, 2), swipe(3, 1, 17, 42, 1, 3),
              swipe(4, 1, 17, 7, 1, 4), swipe(5, 1, 17, 7, 2, 5), swipe(6, 2, 18, 42, 3, 6)]
    later = swipe(7, 3, 18, 42, 4, 7)
    with websocket(stack.hosts[1]) as ws:
        snapshot = subscribe(ws, 1, 17)
        assert snapshot["generation"] == 1 and snapshot["top10"] == [], snapshot
        updates = []
        for index, event in enumerate(events):
            post(stack.hosts[index % 2], event)
            if event["resort_id"] == "1":
                frame = receive(ws, lambda message: message.get("type") == "leaderboard_update")
                assert frame["eventId"] == event["event_id"]
                assert frame["version"] == snapshot["version"] + len(updates) + 1
                assert frame["top10"] == top10(events[:index + 1], 1, 17)
                updates.append(frame)
        post(stack.hosts[1], events[0])
        compare_database(stack, events, directory)
        wait("original owner handling the duplicate", lambda: stack.duplicate_observed(1, 0))
        stack.drained(directory)
        stack.run("stop", "consumer")
        post(stack.hosts[0], later)
        post(stack.hosts[1], events[0])
        stale = api(stack.hosts[0], "/skiers/42/stats")
        assert stale["totalRuns"] == 4 and stale["totalVertical"] == 752, stale
        wait("both accepted deliveries in RabbitMQ while consumer is stopped",
             lambda: stack.queue_state()["resort.3"]["ready"] == 1 and stack.queue_state()["resort.1"]["ready"] == 1)
        stack.run("start", "consumer")
        recovered = receive(ws, lambda message: message.get("type") == "leaderboard_snapshot"
                            and message.get("generation") == 2 and message.get("resortId") == "1")
        assert recovered["top10"] == top10(events, 1, 17), recovered
        events.append(later)
        save(directory, "live-and-recovery.json", {"initial": snapshot, "updates": updates, "recovered": recovered,
                                                    "statsWhileConsumerStopped": stale})
    compare_database(stack, events, directory)
    save(directory, "consumer-after-replay.json",
         wait("recovered owner handling the duplicate", lambda: stack.duplicate_observed(2, 0)))
    stack.drained(directory)
    verify_boards(stack, events, directory, 17, 2)
    stats = api(stack.hosts[1], "/skiers/42/stats")
    assert stats["totalRuns"] == 5 and stats["totalVertical"] == 1025, stats
    assert stats["perResortDay"][0] == {"resortId": "1", "dayId": "17", "totalRuns": 3,
                                      "totalVertical": 408, "favoriteLift": 1}
    assert api(stack.hosts[0], "/skiers/7/stats")["perResortDay"][0]["favoriteLift"] == 1
    assert api(stack.hosts[0], "/skiers/999999/stats")["perResortDay"] == []
    metrics = {}
    for bucket in ("second", "minute"):
        body = api(stack.hosts[0], "/metrics", startTime=iso(start), endTime=iso(now() + timedelta(seconds=2)),
                   dayId=17, skierId=42, bucket=bucket)
        assert body["persistedSwipes"] == 7 and body["activeSkierCount"] == 2, body
        assert body["skierStats"] == stats
        assert body["resortLeaderboard"] == [{"skierId": "42", "totalVertical": 408},
                                             {"skierId": "7", "totalVertical": 241}]
        assert {row["resortId"] for row in body["visitedResorts"]} == {"1", "2", "3"}
        assert body["topSkiers"] == [{"skierId": "42", "totalVertical": 1025},
                                    {"skierId": "7", "totalVertical": 241}]
        assert body["topResorts"] == [{"resortId": "1", "swipeCount": 5}, {"resortId": "2", "swipeCount": 1},
                                    {"resortId": "3", "swipeCount": 1}]
        assert sum(row["swipeCount"] for row in body["skierParticipation"]) == 7
        metrics[bucket] = body
    save(directory, "metrics.json", metrics)
    print("PASS deterministic HTTP, eight query results, live frame versions, duplicate replay and quiet-subscriber restart", flush=True)


def run_load(stack, directory, java, mode, day, expected_count, generation):
    ingest = 0 if mode == "smoke" else 1
    env = {**os.environ, "HTTP_BASE_URL": stack.hosts[ingest],
           "WS_BASE_URL": stack.hosts[1 - ingest].replace("http://", "ws://") + "/leaderboard",
           "LOAD_DAY_ID": str(day), "SKITRAK_REPORT_METRICS": "true",
           "TARGET_RPS": "400" if mode == "medium" else "250"}
    for key in ("LOAD_TOTAL_EVENTS", "WARMUP_TARGET_RPS", "LOAD_METRICS_START_TIME", "LOAD_METRICS_END_TIME"):
        env.pop(key, None)
    with (directory / "client.log").open("w") as log:
        subprocess.run([java, "-cp", str(ROOT / "client-part2/target/classes"), "LoadClient",
                        mode, "5", "24", "12"], cwd=directory, env=env, stdout=log, stderr=subprocess.STDOUT,
                       timeout=240, check=True)
    with (directory / f"swipe_metrics_{mode}.csv").open() as csv_file:
        rows = list(csv.DictReader(csv_file))
    assert len(rows) == expected_count and all(row["statusCode"] == "201" for row in rows), Counter(
        row["statusCode"] for row in rows)
    events = [dict(event_id=row["eventId"], resort_id=row["resortID"], day_id=row["dayID"],
                   skier_id=row["skierID"], lift_id=row["liftID"], ride_time=row["rideTime"],
                   vertical=str(LIFTS[row["liftID"]])) for row in rows]
    assert len({event["event_id"] for event in events}) == expected_count
    body = json.loads((directory / f"persisted_metrics_{mode}.json").read_text())
    assert body["persistedSwipes"] == expected_count, body["persistedSwipes"]
    client_log = (directory / "client.log").read_text()
    subscribers = re.findall(r"Resort (\d+): (\d+) updates, last received version (\d+)", client_log)
    assert {int(resort) for resort, updates, version in subscribers
            if int(updates) > 0 and int(version) // 1_000_000_000 == generation} == set(range(1, 11)), subscribers
    compare_database(stack, events, directory)
    stack.drained(directory)
    baseline = wait("consumer metrics snapshot", lambda: stack.consumer_metrics(generation))["batch"]["duplicateDeliveries"]
    post(stack.hosts[1 - ingest], events[0])
    save(directory, "consumer-after-replay.json",
         wait("load replay observed by the consumer", lambda: stack.duplicate_observed(generation, baseline)))
    stack.drained(directory)
    assert int(stack.sql(f"SELECT count(*) FROM skitrak.swipe_events WHERE day_id = '{day}'")) == expected_count
    verify_boards(stack, events, directory, day, generation)
    save(directory, "summary.json", {"case": mode, "accepted": expected_count, "persisted": body["persistedSwipes"],
                                    "duplicateHttpReplays": 1, "generation": generation})
    print(f"PASS {mode} integration for {expected_count} accepted swipes and one deliberate duplicate", flush=True)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--case", choices=("all", "deterministic", "smoke", "medium"), default="all")
    parser.add_argument("--java", default=str(Path(os.environ["JAVA_HOME"]) / "bin/java") if "JAVA_HOME" in os.environ else "java")
    args = parser.parse_args()
    for artifact in ("server-v2/target/ski-servlet-1.0-SNAPSHOT.war", "consumer-v3/target/consumer-v3-1.0-SNAPSHOT-all.jar",
                     "client-part2/target/classes/LoadClient.class"):
        if not (ROOT / artifact).is_file():
            parser.error(f"Build the Maven reactor first. Missing {artifact}")
    directory = ROOT / "results/stage7/runs" / (now().strftime("%Y%m%dT%H%M%SZ") + "-" + uuid4().hex[:6])
    directory.mkdir(parents=True)
    print(f"Local integration evidence: {directory}", flush=True)
    stack = Stack(directory)
    try:
        stack.start()
        selected = ("deterministic", "smoke", "medium") if args.case == "all" else (args.case,)
        generation = 1
        for case in selected:
            evidence = directory / case
            evidence.mkdir()
            if case == "deterministic":
                deterministic(stack, evidence)
                generation = 2
            else:
                run_load(stack, evidence, args.java, case, 21 if case == "smoke" else 22,
                         1000 if case == "smoke" else 10000, generation)
        save(directory, "result.json", {"status": "PASS", "cases": selected})
    except BaseException as error:
        save(directory, "result.json", {"status": "FAIL", "error": repr(error)})
        raise
    finally:
        try:
            stack.run("stop", "consumer", check=False)
            stack.save_logs()
        finally:
            stack.close()


if __name__ == "__main__":
    main()
