#!/bin/bash
set -euo pipefail
evidence=$(cd -- "$(dirname -- "$0")" && pwd)
: "${A3_BROKER_PASSWORD_FILE:?Set A3_BROKER_PASSWORD_FILE to a protected file path}"

sealed_pass() {
    python3 - "$1" <<'PY'
import json,sys
from pathlib import Path
data=json.loads(Path(sys.argv[1]).read_text())
assert data["status"] == "PASS", (sys.argv[1], data["status"])
print("Verified",sys.argv[1])
PY
}

measure_queries() {
    local case_name=$1
    if ! python3 -u "$evidence/queries-aws.py" --case "$evidence/$case_name"         > "$evidence/$case_name/post-drain-queries.log" 2>&1; then
        printf '%s\n' "Post-drain query verification had a failure for $case_name. The executed log is retained."
    fi
}

printf '%s\n' 'Waiting for endurance before baseline. No submission-clock cutoff is applied to the queued reruns.'
while [[ ! -s "$evidence/endurance/result.json" ]]; do sleep 2; done
sealed_pass "$evidence/endurance/result.json"
measure_queries endurance
python3 -u "$evidence/benchmark-aws.py" --cases baseline --baseline-retry
sealed_pass "$evidence/baseline-retry/result.json"
measure_queries baseline-retry
python3 -u "$evidence/benchmark-aws.py" --cases stress --stress-retry
sealed_pass "$evidence/stress-retry/result.json"
measure_queries stress-retry
