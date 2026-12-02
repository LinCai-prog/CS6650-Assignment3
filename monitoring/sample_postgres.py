"""Emit a PostgreSQL 17 monitoring sample per line. Connection parameters come from PG*."""

import argparse
import json
from pathlib import Path
import subprocess
from time import monotonic, sleep

HERE = Path(__file__).resolve().parent


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--samples", type=int, default=300)
    parser.add_argument("--interval", type=float, default=2.0)
    parser.add_argument("--compose-project", help="Read from this existing local Compose project")
    args = parser.parse_args()
    if args.samples < 1 or args.interval < 0.25:
        parser.error("Provide a positive sample count and interval of at least 0.25 seconds")
    command = ["psql", "-XqAt", "-v", "ON_ERROR_STOP=1"]
    if args.compose_project:
        command = ["docker", "compose", "-f", str(HERE.parent / "deployment/assignment3.compose.yaml"),
                   "-p", args.compose_project, "exec", "-T", "postgres", *command, "-U", "skitrak", "-d", "skitrak"]
    sql = (HERE / "postgres_sample.sql").read_text()
    deadline = monotonic()
    for index in range(args.samples):
        result = subprocess.run(command, text=True, input=sql, capture_output=True, timeout=20)
        if result.returncode:
            raise SystemExit(result.stderr)
        print(json.dumps(json.loads(result.stdout)), flush=True)
        if index + 1 < args.samples:
            deadline += args.interval
            sleep(max(0, deadline - monotonic()))


if __name__ == "__main__":
    main()
