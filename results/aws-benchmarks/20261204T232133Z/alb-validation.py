"""Exercise both ALB targets, HTTP APIs, live updates and recovery with the Stage 7 checks."""
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from datetime import timedelta
from pathlib import Path
import os
import importlib.util
import re
import sys
from urllib.error import HTTPError

HERE = Path(__file__).resolve().parent
ROOT = HERE.parents[2]
spec = importlib.util.spec_from_file_location("aws_deploy", ROOT / "results/aws-deployment/20261204T224450Z/aws-integration.py")
deploy = importlib.util.module_from_spec(spec)
spec.loader.exec_module(deploy)
AwsStack, INGEST, PROCESSING, it = deploy.AwsStack, deploy.INGEST, deploy.PROCESSING, deploy.integration

EDGE = "http://cs6650-a3-alb-1711730961.us-west-2.elb.amazonaws.com/server-v2"
JAVA = "/Library/Java/JavaVirtualMachines/amazon-corretto-11.jdk/Contents/Home/bin/java"


def service_counters(host):
    message = it.api(host, "/skiers/stats")["message"]
    return dict((name, int(value)) for name, value in re.findall(r"(GET|POST|Total): (\d+)", message))


def main():
    out = HERE / "alb-validation"
    out.mkdir()
    stack = AwsStack(out, Path(os.environ["A3_BROKER_PASSWORD_FILE"]).read_text().strip())
    try:
        stack.hosts = [stack.tunnel(f"ingest{index}", ip, private, 8080) + "/server-v2"
                      for index, (ip, private) in enumerate(INGEST, 1)]
        stack.rabbit = stack.tunnel("rabbit-management", PROCESSING, "127.0.0.1", 15672)
        ids = [it.wait("private target health", lambda: it.api(host, "/health"))["serverId"] for host in stack.hosts]
        try:
            it.request(EDGE.removesuffix("/server-v2"))
            raise AssertionError("Root returned a successful response")
        except HTTPError as error:
            assert error.code == 404
        with ThreadPoolExecutor(max_workers=8) as executor:
            health = list(executor.map(lambda _: it.request(EDGE + "/health"), range(40)))
        routed = Counter(body["serverId"] for status, body in health if status == 200 and body["leaderboardReady"])
        assert set(routed) == set(ids) and sum(routed.values()) == 40, routed
        it.save(out, "target-health.json", {"responses": routed, "rootHttpStatus": 404})
        print("PASS 40 ALB health requests reached both targets", dict(routed), flush=True)

        stats = it.api(EDGE, "/skiers/42/stats")
        assert (stats["totalRuns"], stats["totalVertical"]) == (5, 1025), stats
        it.save(out, "skier-42-stats.json", stats)
        generation = int(stack.sql("SELECT generation FROM skitrak.consumer_owner"))
        assert stack.sql("SELECT count(*) FROM skitrak.swipe_events WHERE day_id IN ('23','24')") == "0"
        stack.drained(out)
        before = [service_counters(host) for host in stack.hosts]
        started = it.now() - timedelta(seconds=2)
        event = it.swipe(83, 1, 23, 900023, 1, 5)
        with it.websocket(EDGE) as ws:
            snapshot = it.subscribe(ws, 1, 23)
            assert snapshot["generation"] == generation and snapshot["top10"] == [], snapshot
            it.post(EDGE, event)
            live = it.receive(ws, lambda frame: frame.get("type") == "leaderboard_update")
            assert live["eventId"] == event["event_id"] and live["version"] == snapshot["version"] + 1
            assert live["generation"] == generation and live["top10"] == it.top10([event], 1, 23)
        with it.websocket(EDGE) as replacement:
            reconnected = it.subscribe(replacement, 1, 23)
        assert reconnected["generation"] == generation and reconnected["version"] == live["version"]
        assert reconnected["top10"] == live["top10"]
        it.save(out, "websocket-live-and-reconnect.json", dict(initial=snapshot, live=live, reconnect=reconnected))
        it.compare_database(stack, [event], out)
        metrics = it.api(EDGE, "/metrics", startTime=it.iso(started), endTime=it.iso(it.now()+timedelta(seconds=1)),
                         resortId=1, dayId=23, skierId=900023, bucket="second")
        assert metrics["persistedSwipes"] == 1
        assert metrics["skierStats"] == it.api(EDGE, "/skiers/900023/stats")
        it.save(out, "metrics.json", metrics)
        print("PASS public Stats, Metrics, WebSocket live update and reconnect", flush=True)

        smoke = out / "1k"
        smoke.mkdir()
        direct = stack.hosts
        stack.hosts = [EDGE, EDGE]
        it.run_load(stack, smoke, JAVA, "smoke", 24, 1000, generation)
        events = []
        import csv
        with (smoke / "swipe_metrics_smoke.csv").open() as rows:
            for row in csv.DictReader(rows):
                events.append(dict(resort_id=row["resortID"], day_id=row["dayID"],
                                   skier_id=row["skierID"], vertical=str(it.LIFTS[row["liftID"]])))
        stack.hosts = direct
        it.verify_boards(stack, events, smoke, 24, generation)
        after = [service_counters(host) for host in stack.hosts]
        delta = {host: after[i]["POST"] - before[i]["POST"] for i, host in enumerate(ids)}
        assert sum(delta.values()) == 1002 and all(value > 0 for value in delta.values()), (delta, before, after)
        it.save(out, "ingest-post-distribution.json", dict(before=before, after=after, postDeltas=delta))
        stack.drained(out)
        it.save(out, "result.json", {"status": "PASS", "generation": generation, "runDay": 24,
                                     "accepted": 1000, "persisted": 1000, "replays": 1, "postDeltas": delta})
        print("PASS both ingest instances processed POST traffic through the ALB", delta, flush=True)
    except BaseException as error:
        it.save(out, "result.json", {"status": "FAIL", "error": repr(error)})
        raise
    finally:
        stack.close()


if __name__ == "__main__":
    main()
