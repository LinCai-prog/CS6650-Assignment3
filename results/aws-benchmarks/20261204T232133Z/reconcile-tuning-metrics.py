"""Recompute the first tuning profile report from the sealed, already verified workload."""
from datetime import datetime, timezone
import importlib.util
import json
from pathlib import Path

HERE = Path(__file__).resolve().parent
spec = importlib.util.spec_from_file_location("benchmark", HERE / "benchmark-aws.py")
bench = importlib.util.module_from_spec(spec)
spec.loader.exec_module(bench)
case = HERE / "tuning-b100-f100"
failed = case / "result-before-metrics-reconciliation.json"
result = case / "result.json"
previous = json.loads(result.read_text())
assert previous["status"] == "FAIL" and previous["error"] == "KeyError('BUFFER_WAIT')"
assert not failed.exists()
verified = json.loads((case/"verification.json").read_text())
assert verified["complete"] and verified["payloadMatch"] and verified["aggregatesMatch"]
assert verified["persisted"] == verified["distinctEventIds"] == verified["metricsApiPersisted"] == 100_000
queues = json.loads((case/"rabbit-queues.json").read_text())
assert len(queues) == 10 and all(q["ready"] == q["unacknowledged"] == 0 for q in queues.values())
frames = json.loads((case/"websocket-snapshots.json").read_text())
assert len(frames) == 10 and all(x["generation"] == 1 for x in frames)
finished = datetime.fromtimestamp(result.stat().st_mtime, timezone.utc).isoformat()
metrics = bench.measure(case, verified, 1)
assert metrics["newCommits"] == 100_000 and metrics["unresolvedAtEnd"] == 0
assert metrics["timings"]["BUFFER_WAIT"]["samples"] > 0
result.rename(failed)
bench.it.save(case, "result.json", {"status": "PASS", "workload": previous["workload"],
    "targetRps": previous["targetRps"], "day": previous["day"], "verification": verified,
    "writePath": metrics, "finished": finished,
    "reconciledFrom": failed.name, "maintenance": "Offline calculation from the original verified workload"})
print("PASS original 100K workload and recovered metrics. The original report failure is preserved.")
