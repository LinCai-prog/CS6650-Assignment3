"""Drive the real guard with a dummy sender and controlled file deliveries."""
import argparse
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta, timezone
import json
import os
from pathlib import Path
import signal
import subprocess
import sys
from time import monotonic, sleep

ROOT = Path(__file__).resolve().parents[3]
TIMEOUT = 5


def eventually(check, seconds=5):
    end = monotonic()+seconds
    while monotonic()<end:
        if check():
            return
        sleep(.02)
    raise AssertionError("expected condition was not reached")


def moment():
    return datetime.now(timezone.utc)


def test(suite, guard, name, old):
    directory = suite / name
    directory.mkdir()
    samples, ready, done = (directory / x for x in ("queues.jsonl","child-ready","child-done"))
    destination = directory / "guard"
    samples.touch()
    cmd = [sys.executable, str(guard), "--queues", str(samples), "--output-dir", str(destination),
           "--stale-seconds", str(TIMEOUT), "--", sys.executable, "-c",
           "from pathlib import Path; import sys,time; a,b=map(Path,sys.argv[1:]); a.touch();\nwhile not b.exists(): time.sleep(.02)",
           str(ready), str(done)]
    env = {**os.environ, "PYTHONPATH": str(ROOT / "monitoring")}
    def line(timestamp, depth=0):
        return json.dumps({"utc": timestamp.isoformat(), "queues": [{"name": f"resort.{i}",
                           "messages_ready": depth if i==1 else 0,"messages_unacknowledged": 0}
                           for i in range(1,11)]})+"\n"
    def append(value):
        with samples.open("a") as stream:
            stream.write(value)
    with (directory / "guard.log").open("w") as log:
        child = subprocess.Popen(cmd, stdin=subprocess.DEVNULL, stdout=log, stderr=subprocess.STDOUT, env=env)
        paused = False
        try:
            eventually(destination.exists)
            # The guard seeks to EOF on startup, so continue until the dummy sender confirms start.
            until = monotonic()+4
            while not ready.exists() and monotonic()<until:
                append(line(moment()))
                sleep(.1)
            assert ready.exists(), "dummy sender did not start"
            if name == "genuinely-stale":
                assert child.wait(timeout=TIMEOUT+2) == 2
            elif name == "threshold-boundary":
                append(line(moment(), 1000))
                sleep(.12)
                assert child.poll() is None, "1000 is an allowed boundary"
                append(line(moment(), 1001))
                assert child.wait(timeout=2) == 2
                signal_evidence = json.loads((destination / "queue-threshold-trigger.json").read_text())
                assert signal_evidence["breachedResortQueues"] == {"resort.1":1001}
            elif name == "timestamp-validation":
                append(line(moment()+timedelta(seconds=20), 1001))
                append(line(moment()-timedelta(seconds=20), 1001))
                append("{\n")
                append(line(moment().astimezone(timezone(timedelta(hours=-8)))))
                sleep(.12)
                assert child.poll() is None, "future and out-of-order samples must not be treated as timely"
                done.touch()
                assert child.wait(timeout=2) == 0
            elif name == "partial-line":
                row = line(moment())
                append(row[:len(row)//2])
                sleep(.12)
                assert child.poll() is None
                append(row[len(row)//2:])
                sleep(.12)
                done.touch()
                assert child.wait(timeout=2) == 0
            else:
                child.send_signal(signal.SIGSTOP)
                paused = True
                earlier = moment()
                append(line(earlier, 1001 if name=="buffered-breach" else 0))
                sleep(TIMEOUT+.25)
                append(line(moment()))
                child.send_signal(signal.SIGCONT)
                paused = False
                if old or name=="buffered-breach":
                    assert child.wait(timeout=2) == 2
                    if not old:
                        proof=json.loads((destination/"queue-threshold-trigger.json").read_text())
                        assert proof["breachedResortQueues"] == {"resort.1":1001}
                else:
                    sleep(.15)
                    assert child.poll() is None, "fresh buffered sample did not preserve the dummy sender"
                    done.touch()
                    assert child.wait(timeout=2) == 0
        finally:
            if paused:
                child.send_signal(signal.SIGCONT)
            if child.poll() is None:
                child.send_signal(signal.SIGINT)
                child.wait(timeout=3)
    if not old:
        captures = [json.loads(row) for row in (destination/"telemetry-observations.jsonl").read_text().splitlines()]
        assert all(datetime.fromisoformat(item["brokerUtc"]).tzinfo is not None and
                   datetime.fromisoformat(item["clientObservedUtc"]).tzinfo is not None
                   for item in captures)
        if name == "buffered-recovery":
            assert len(captures) >= 3 and any(not item["fresh"] for item in captures)
            assert captures[-1]["fresh"]
            assert captures[-1]["clientMonotonicSeconds"] >= captures[-2]["clientMonotonicSeconds"]
    print(f"PASS {name} (original guard={old})", flush=True)


def main():
    parser=argparse.ArgumentParser()
    parser.add_argument("--guard",type=Path,required=True)
    parser.add_argument("--output",type=Path,required=True)
    parser.add_argument("--original",action="store_true")
    args=parser.parse_args()
    args.output.mkdir()
    cases=("buffered-recovery",) if args.original else ("buffered-recovery","buffered-breach",
          "genuinely-stale","threshold-boundary","partial-line","timestamp-validation")
    with ThreadPoolExecutor(max_workers=5) as workers:
        jobs=[workers.submit(test,args.output,args.guard,case,args.original) for case in cases]
        for job in jobs:
            job.result()


if __name__ == "__main__":
    main()
