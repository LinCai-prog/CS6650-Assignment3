"""Print a reproducible benchmark plan and command without running a load client."""

import argparse
import json
from pathlib import Path
import shlex

HERE = Path(__file__).resolve().parent
ROOT = HERE.parent


def main():
    profiles = json.loads((HERE / "profiles.json").read_text())
    workloads = profiles["workloads"]
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("workload", choices=workloads)
    parser.add_argument("--batch", choices=[value["id"] for value in profiles["batchTuning"]], default="b500-f100")
    parser.add_argument("--day", type=int, required=True, help="Unused day ID for this run")
    parser.add_argument("--max-rps", type=int, help="Measured sustainable RPS, required for endurance")
    parser.add_argument("--target-rps", type=int, help="Override the baseline, stress, or tuning target")
    parser.add_argument("--queues", required=True, type=Path, help="Live queue sampler JSONL")
    parser.add_argument("--output", required=True, type=Path, help="New evidence directory")
    args = parser.parse_args()
    batch = next(value for value in profiles["batchTuning"] if value["id"] == args.batch)
    workload = workloads[args.workload]
    defaults = profiles["defaults"]
    if args.workload == "endurance":
        if not args.max_rps or args.max_rps < 2 or args.target_rps is not None:
            parser.error("Endurance requires measured --max-rps >= 2")
        target = int(workload["fractionOfMeasuredMax"] * args.max_rps)
        total = target * workload["mainSeconds"] + defaults["warmupCount"]
    else:
        target = args.target_rps if args.target_rps is not None else workload["targetRps"]
        total = workload["total"]
    if target < 1 or total > 2_000_000 or not 1 <= args.day <= 999_999_999:
        parser.error("The target, volume, or day is outside LoadClient limits")
    output = args.output.resolve()
    guard = ROOT / "monitoring/guarded_client.py"
    command = ["python3", str(guard), "--queues", str(args.queues.resolve()), "--output-dir", str(output / "guard"),
               "--", "java", "-cp", str(ROOT / "client-part2/target/classes"), "LoadClient", "full",
               str(defaults["wsDrainSeconds"]), str(defaults["mainThreads"]), str(defaults["warmupThreads"])]
    env = {"LOAD_DAY_ID": str(args.day), "LOAD_TOTAL_EVENTS": str(total), "TARGET_RPS": str(target),
           "WARMUP_TARGET_RPS": str(min(target, defaults["warmupRps"])), "SKITRAK_REPORT_METRICS": "true"}
    seconds = defaults["warmupCount"] / min(target, defaults["warmupRps"]) + (total - defaults["warmupCount"]) / target
    print(json.dumps({"client": env, "total": total, "idealPacedSeconds": round(seconds, 1), "batch": batch}, indent=2))
    print(f"Configure SKITRAK_BATCH_SIZE={batch['batchSize']} SKITRAK_FLUSH_MS={batch['flushMs']} on the consumer.")
    print("Set HTTP_BASE_URL and WS_BASE_URL explicitly, confirm fresh queue samples and an empty test window.")
    print(f"mkdir {shlex.quote(str(output))} && cd {shlex.quote(str(output))}")
    print('test -n "$HTTP_BASE_URL" && test -n "$WS_BASE_URL" && '
          + " ".join(f"{key}={shlex.quote(value)}" for key, value in env.items()) + " " + shlex.join(command)
          + " > client.log 2>&1")


if __name__ == "__main__":
    main()
