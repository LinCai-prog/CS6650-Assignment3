"""Check the existing broker stream and public ALB concurrently without sending swipes."""
import argparse
from concurrent.futures import ThreadPoolExecutor
import importlib.util
import json
from pathlib import Path
import shlex
import subprocess
from time import monotonic,sleep
from urllib.error import HTTPError, URLError
from urllib.request import urlopen

HERE = Path(__file__).resolve().parent
spec = importlib.util.spec_from_file_location("bench", HERE / "benchmark-aws.py")
bench=importlib.util.module_from_spec(spec)
spec.loader.exec_module(bench)
it=bench.it
def queue(out, seconds):
    expr = bench.EXPR.replace("SAMPLES", str(seconds)).replace("STOP_PATH", json.dumps("/tmp/" + out.name))
    expr = expr.replace("VHOST_TEXT", json.dumps("skitrak-a3"))
    remote=f"sudo -n docker exec cs6650-a3-rabbitmq rabbitmqctl -t {seconds+30} eval " + shlex.quote(expr)
    rows=[]
    with (out/"queue.stderr").open("w") as errors, (out/"queue-arrivals.jsonl").open("w",buffering=1) as raw:
        with subprocess.Popen([*bench.deploy.SSH,"ec2-user@"+bench.deploy.PROCESSING,remote],
                              stdin=subprocess.DEVNULL, stdout=subprocess.PIPE, stderr=errors,text=True) as process:
            for line in process.stdout:
                if "FAST_QUEUE " in line:
                    row=json.loads(line.split("FAST_QUEUE ",1)[1])
                    depth = {q["name"]: q["messages_ready"] + q["messages_unacknowledged"] for q in row["queues"]}
                    assert bench.RESORTS <= depth.keys()
                    now=it.now()
                    age=(now - bench.datetime.fromisoformat(row["utc"])).total_seconds()
                    record={"brokerUtc":row["utc"],"writerUtc":it.iso(now),"writerMonotonic":monotonic(),
                            "brokerToWriterAgeMs":1000*age, "maximumResortDepth":max(depth[key] for key in bench.RESORTS)}
                    raw.write(json.dumps(record)+"\n")
                    rows.append(record)
            assert process.wait(timeout=110)==0
    return rows


def http(out, seconds):
    end=monotonic()+seconds
    result=[]
    with (out/"http-health.jsonl").open("w",buffering=1) as log:
        while monotonic()<end:
            start=monotonic()
            try:
                with urlopen(bench.EDGE+"/health",timeout=3) as response:
                    data=json.load(response)
                    record={"utc":it.iso(it.now()),"status":response.status,"leaderboardReady":data["leaderboardReady"],
                            "serverId":data["serverId"],"latencyMs":(monotonic()-start)*1000}
            except (HTTPError,URLError,OSError,TimeoutError,ValueError) as error:
                record={"utc":it.iso(it.now()),"error":repr(error)}
            log.write(json.dumps(record)+"\n")
            result.append(record)
            sleep(max(0,1-(monotonic()-start)))
    return result


def main():
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--seconds",type=int,default=75)
    parser.add_argument("--ethernet",action="store_true")
    args=parser.parse_args()
    assert 10 <= args.seconds <= 900
    prefix="ethernet-preflight-" if args.ethernet else "transport-check-"
    out=HERE/(prefix+it.now().strftime("%H%M%S"))
    out.mkdir()
    with ThreadPoolExecutor(max_workers=2) as pool:
        q=pool.submit(queue,out,args.seconds)
        h=pool.submit(http,out,args.seconds)
        received=q.result()
        requests=h.result()
    maximum_gap=max(b["writerMonotonic"]-a["writerMonotonic"] for a,b in zip(received,received[1:]))
    errors=[row for row in requests if row.get("status")!=200 or not row.get("leaderboardReady")]
    servers=sorted({row["serverId"] for row in requests if "serverId" in row})
    peak_age=max(row["brokerToWriterAgeMs"] for row in received)
    peak_depth=max(row["maximumResortDepth"] for row in received)
    healthy=len(received)==args.seconds and maximum_gap<5 and peak_age<5000 and peak_depth==0 and not errors and len(servers)==2
    result={"requestedSeconds":args.seconds,"queueSamples":len(received),"maxLocalWriterGapSeconds":maximum_gap,
            "maxBrokerToWriterAgeMs":peak_age,"maxResortDepth":peak_depth,
            "httpSamples":len(requests),"httpFailures":errors,"servers":servers,
            "status":"PASS" if healthy else "FAIL"}
    it.save(out,"result.json",result)
    print(json.dumps(result,indent=2))
    if result["status"]!="PASS":
        raise SystemExit(2)


if __name__=="__main__":
    main()
