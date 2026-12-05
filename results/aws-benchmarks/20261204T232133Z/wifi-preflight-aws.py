"""Check Wi-Fi, the existing AWS routes and paired broker arrivals before another load run."""
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime
from hashlib import sha256
import importlib.util
from ipaddress import ip_address
import json
from pathlib import Path
import re
import socket
import subprocess
from tempfile import TemporaryFile
from time import monotonic,sleep
from urllib.request import urlopen

HERE = Path(__file__).resolve().parent
spec = importlib.util.spec_from_file_location("transport",HERE/"verify-transport-aws.py")
transport = importlib.util.module_from_spec(spec)
spec.loader.exec_module(transport)
bench = transport.bench
it = bench.it
SECONDS = 480
ALB = "cs6650-a3-alb-1711730961.us-west-2.elb.amazonaws.com"
HOSTS = {"postgres":bench.deploy.DATABASE, "processing":bench.deploy.PROCESSING,
         "ingest1":bench.deploy.INGEST[0][0],"ingest2":bench.deploy.INGEST[1][0]}


def command(*args):
    return subprocess.check_output(args,text=True,timeout=8)


def interface(destination):
    result=command("/sbin/route","-n","get",destination)
    match=re.search(r"(?m)^\s*interface:\s*(\S+)",result)
    if not match:
        raise RuntimeError(f"No interface found for {destination}")
    return match[1]


def public_ip():
    with urlopen("https://checkip.amazonaws.com",timeout=8) as response:
        value=response.read(128).decode().strip()
    assert ip_address(value).is_global
    return value


def paths_snapshot():
    network=command("/usr/sbin/networksetup","-listallhardwareports")
    records={name:device for name,device in re.findall(r"Hardware Port:\s*([^\n]+)\nDevice:\s*(\S+)",network)}
    wifi=records["Wi-Fi"]
    power=command("/usr/sbin/networksetup","-getairportpower",wifi)
    assert re.search(r":\s*On\s*$",power), "Wi-Fi was not enabled"
    status=command("/sbin/ifconfig",wifi)
    assert re.search(r"status:\s*active",status), "Wi-Fi has no active link"
    dns=sorted({value[4][0] for value in socket.getaddrinfo(ALB,None,family=socket.AF_INET)})
    routes={destination:interface(destination) for destination in [*HOSTS.values(),*dns]}
    assert dns and all(device==wifi for device in routes.values()), (wifi,routes)
    return wifi,routes


def wifi_and_ssh(out, wifi):
    time_limit=monotonic()+SECONDS
    sequence=0
    checks=[]
    ssh=[]
    current_host=iter(HOSTS.items())
    next_ssh=0
    with (out/"route-and-ssh.jsonl").open("w", buffering=1) as log:
        while monotonic()<time_limit:
            tick=monotonic()
            try:
                status=command("/sbin/ifconfig",wifi)
                observation={"kind":"wifi", "utc":it.iso(it.now()),"interface":interface(HOSTS["processing"]),
                             "active":bool(re.search(r"status:\s*active",status))}
            except (RuntimeError,subprocess.SubprocessError) as error:
                observation={"kind":"wifi","utc":it.iso(it.now()),"error":str(error)}
            checks.append(observation)
            log.write(json.dumps(observation)+"\n")
            if tick>=next_ssh:
                try:
                    name,host=next(current_host)
                except StopIteration:
                    current_host=iter(HOSTS.items())
                    name,host=next(current_host)
                before=monotonic()
                process=subprocess.run([*bench.deploy.SSH,"ec2-user@"+host,"true"],
                                       stdin=subprocess.DEVNULL,capture_output=True,text=True,timeout=12)
                trace={"kind":"ssh","utc":it.iso(it.now()),"host":name,"exit":process.returncode,
                       "milliseconds":(monotonic()-before)*1000}
                if process.returncode:
                    trace["error"]=process.stderr[-600:]
                ssh.append(trace)
                log.write(json.dumps(trace)+"\n")
                next_ssh=tick+25
            sequence+=1
            sleep(max(0,5-(monotonic()-tick)))
    return checks,ssh


def link_events(raw,wifi):
    raw.seek(0)
    patterns={"link_down":r"\blink[ _:-]*down\b","link_up":r"\blink[ _:-]*up\b",
              "disassociated":r"\bdisassoc(?:iated|iation)?\b","roam":r"\broam(?:ing|ed|start|complete)?\b"}
    events=[]
    for line in raw:
        try:
            row=json.loads(line)
        except ValueError:
            continue
        message=row.get("eventMessage","")
        labels=[label for label,pattern in patterns.items() if re.search(pattern,message,re.I)]
        if labels:
            events.append({"timestamp":row.get("timestamp"),"subsystem":row.get("subsystem"),
                           "eventLabels":labels,"mentionsActiveInterface":wifi in message})
    return events


def main():
    out=HERE/("wifi-preflight-"+it.now().strftime("%H%M%S"))
    out.mkdir()
    wifi,routes=paths_snapshot()
    public=public_ip()
    it.save(out,"route-start.json",{"utc":it.iso(it.now()),"source":"Mac Wi-Fi","routes":routes,
                                    "publicIpVerified":True,"publicIpFingerprint":sha256(public.encode()).hexdigest()})
    with TemporaryFile(mode="w+t",dir="/private/tmp") as native_output, (out/"wifi-monitor.stderr").open("w") as errors:
        monitor=subprocess.Popen(["/usr/bin/log","stream","--level","info","--style","ndjson","--predicate",
                                  '(subsystem BEGINSWITH[c] "com.apple.wifi")'],
                                 stdout=native_output,stderr=errors)
        try:
            with ThreadPoolExecutor(max_workers=3) as executor:
                c_queue=executor.submit(transport.queue,out,SECONDS)
                c_http=executor.submit(transport.http,out,SECONDS)
                c_path=executor.submit(wifi_and_ssh,out,wifi)
                queue,http,(checks,ssh)=c_queue.result(),c_http.result(),c_path.result()
        finally:
            if monitor.poll() is None:
                monitor.terminate()
                monitor.wait(timeout=8)
        native_events=link_events(native_output,wifi)
    it.save(out,"wifi-events.json",native_events)
    wifi_after,routes_after=paths_snapshot()
    same_public=public==public_ip()
    qgap=max(b["writerMonotonic"]-a["writerMonotonic"] for a,b in zip(queue,queue[1:]))
    qage=max(row["brokerToWriterAgeMs"] for row in queue)
    depth=max(row["maximumResortDepth"] for row in queue)
    failures=[row for row in http if row.get("status")!=200 or not row.get("leaderboardReady")]
    servers=sorted({row["serverId"] for row in http if "serverId" in row})
    rejected_wifi=[row for row in checks if row.get("interface")!=wifi or not row.get("active")]
    critical_events=[row for row in native_events if "link_down" in row["eventLabels"] or "disassociated" in row["eventLabels"]]
    healthy=(len(queue)==SECONDS and qgap<5 and qage<5000 and depth==0 and not failures and len(servers)==2
             and not rejected_wifi and all(row["exit"]==0 for row in ssh) and not critical_events
             and wifi_after==wifi and same_public)
    result={"status":"PASS" if healthy else "FAIL","seconds":SECONDS,"wifi":wifi,"routeAfter":routes_after,
            "publicIpStable":same_public,"sshChecks":len(ssh),"sshFailures":[row for row in ssh if row["exit"]!=0],
            "wifiChecks":len(checks),"wifiRouteFailures":rejected_wifi,"linkDiagnostics":len(native_events),
            "wifiDownOrDisassociate":critical_events,"queueSamples":len(queue),"maxWriterGapSeconds":qgap,
            "maxBrokerToLocalWriterAgeMs":qage,"peakResortDepth":depth,"httpSamples":len(http),
            "httpFailures":failures,"readyTargetIds":servers}
    it.save(out,"result.json",result)
    print(json.dumps(result,indent=2))
    if not healthy:
        raise SystemExit(2)


if __name__=="__main__":
    main()
