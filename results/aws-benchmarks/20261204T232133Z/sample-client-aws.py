"""Capture only Java LoadClient CPU and RSS on the Mac."""
from datetime import datetime,timezone
import json
import os
from pathlib import Path
import subprocess
import time

ROOT = Path(__file__).resolve().parent
STOP = ROOT / "client-resource-sampling.stop"
DEADLINE = time.monotonic()+14400
command = ["/bin/ps","-axo","pid=,pcpu=,rss=,ucomm=,args="]
while not STOP.exists() and time.monotonic() < DEADLINE:
    snapshot = subprocess.run(command, env={**os.environ,"LC_ALL":"C"}, capture_output=True, timeout=3, check=True)
    now = datetime.now(timezone.utc).isoformat()
    for process in snapshot.stdout.decode(errors="replace").splitlines():
        fields = process.split(maxsplit=4)
        if len(fields)!=5:
            continue
        pid,cpu,rss,comm,args = fields
        if comm=="java" and "LoadClient full " in args:
            print(json.dumps({"utc":now,"pid":int(pid),"cpuOneCorePct":float(cpu),"rssKiB":int(rss)}), flush=True)
    time.sleep(10)
