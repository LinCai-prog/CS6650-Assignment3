#!/usr/bin/env bash
set -euo pipefail

root="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
session="${1:?Pass the existing local tuning evidence directory}"
java="${2:?Pass a JDK 11 java executable}"
session="$(cd "$session" && pwd)"
cd "$root"

batch="$(python3 load-tests/analyze_local.py "$session" --select)"
run() {
  local suite="$1"
  shift
  local label="${A3_BENCH_LABEL:-$suite}"
  local log="$session/$label.log"
  if [[ -e "$log" ]]; then
    printf 'Evidence already exists at %s\n' "$log" >&2
    return 2
  fi
  printf 'Running %s with %s. Log at %s\n' "$label" "$batch" "$log"
  python3 -u load-tests/benchmark_local.py --suite "$suite" --session "$session" \
    --batch "$batch" --java "$java" "$@" > "$log" 2>&1
}

run baseline
run stress

# One extra steady plateau above the stress send rate gives an additional degradation-curve point.
# At 1,300/s, 80% can fit a 30-minute endurance run and 32K warmup inside the client limit.
if ! A3_BENCH_LABEL=step-1300 run step --target 1300 --total 162000; then
  printf 'Additional rate step did not complete. Its evidence is preserved at %s/step-1300.log\n' "$session"
fi

python3 load-tests/analyze_local.py "$session"
target="$(PYTHONPATH=load-tests python3 - "$session" <<'PY'
import json
from pathlib import Path
import sys
from analyze_local import sustainable, write
folder = Path(sys.argv[1])
runs = json.loads((folder / "summaries.json").read_text())
eligible = [run for run in runs if run["workload"]["suite"] in ("baseline", "stress", "step") and sustainable(run)]
if not eligible:
    raise SystemExit("No sustained local rate established")
best = max(eligible, key=lambda run: run["commitPerSec"])
rate = round(best["commitPerSec"] * 0.8)
write(folder / "endurance-choice.json", {"sourceRun": best["run"], "highestDemonstratedCommitPerSec": best["commitPerSec"],
      "highestOfferedRpsThatQualified": best["workload"]["target"], "fraction": 0.8, "target": rate,
      "isCeiling": False})
print(rate)
PY
)"
run endurance --target "$target"
python3 load-tests/analyze_local.py "$session"
