#!/bin/bash
set -euo pipefail
evidence=$(cd -- "$(dirname -- "$0")" && pwd)
preflight=$1
: "${A3_BROKER_PASSWORD_FILE:?Set A3_BROKER_PASSWORD_FILE to a protected path}"

for iteration in $(seq 1 310); do
    [[ -s "$preflight/result.json" ]] && break
    sleep 2
done
python3 - "$preflight/result.json" <<'PY'
import json,sys
from pathlib import Path
p=Path(sys.argv[1])
r=json.loads(p.read_text())
assert r["seconds"]>=300 and len(r["readyTargetIds"])==2
assert r["publicIpStable"] and not any(r[key] for key in ("httpFailures", "sshFailures", "wifiRouteFailures"))
assert r["maxWriterGapSeconds"] < 5 and r["maxBrokerToLocalWriterAgeMs"] < 5000
if r["status"] != "PASS":
    review = json.loads(p.with_name("reviewed-result.json").read_text())
    assert review["status"] == "PASS" and review["automatedStatus"] == r["status"]
    assert review["durationSeconds"] == r["seconds"] and review["guardFreshnessSeconds"] == 5
    assert r["wifiDownOrDisassociate"] and all(
        event["eventLabels"] == ["disassociated"] and not event["mentionsActiveInterface"]
        for event in r["wifiDownOrDisassociate"]
    )
    print("Native Wi-Fi diagnostic reviewed independently of connectivity measurements", flush=True)
assert not p.parent.joinpath("wifi-monitor.stderr").read_text().strip(), "Review native Wi-Fi monitor output first"
print("Approved Wi-Fi preflight passed",p)
PY
python3 -u "$evidence/observe-wifi-aws.py" "$evidence/stress-third-source-network" --     python3 -u "$evidence/benchmark-aws.py" --cases stress --stress-retry --stress-retry-number 2
python3 - "$evidence/stress-retry-2/result.json" <<'PY'
import json,sys
from pathlib import Path
result=json.loads(Path(sys.argv[1]).read_text())
assert result["status"]=="PASS",result["status"]
PY
if ! python3 -u "$evidence/queries-aws.py" --case "$evidence/stress-retry-2"     > "$evidence/stress-retry-2/post-drain-queries.log" 2>&1; then
    printf '%s\n' 'Post-drain query check has a retained error log.'
fi
python3 -u "$evidence/observe-wifi-aws.py" "$evidence/tuning-source-network" --     python3 -u "$evidence/tuning-aws.py"
