"""Aggregate existing Tomcat access logs on each host without collecting client IPs."""
import argparse
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta, timezone
import importlib.util
import json
from pathlib import Path
import sys

HERE = Path(__file__).resolve().parent
spec = importlib.util.spec_from_file_location("aws_bench", HERE / "benchmark-aws.py")
bench = importlib.util.module_from_spec(spec)
spec.loader.exec_module(bench)

AGGREGATE = r"""
import collections, datetime, json, re, sys
from pathlib import Path
day,low,high,tail_mode=sys.argv[1:]
low=datetime.datetime.fromisoformat(low)
high=datetime.datetime.fromisoformat(high)
needle=f"/days/{day}/skiers/".encode()
pattern=re.compile(rb'\[([^]]+)\] "POST (\S+) HTTP/[^"]+" ([0-9]{3})')
counts=collections.Counter()
by_second=collections.defaultdict(collections.Counter)
matched_files=[]
for file in sorted(Path("/opt/tomcat9/logs").glob("localhost_access_log.*.txt")):
    stamp=file.name.split(".")[1]
    if not low.date().isoformat() <= stamp <= high.date().isoformat():
        continue
    matched_files.append(file.name)
    with file.open("rb") as stream:
        if tail_mode=="yes" and file.stat().st_size>12*1024**2:
            stream.seek(-12*1024**2,2)
            stream.readline()
        for line in stream:
            if needle not in line:
                continue
            found=pattern.search(line)
            if not found:
                continue
            moment=datetime.datetime.strptime(found[1].decode(),"%d/%b/%Y:%H:%M:%S %z")
            if low <= moment < high:
                code=found[3].decode()
                counts[code]+=1
                by_second[moment.isoformat()][code]+=1
print(json.dumps({"statusCounts":counts,"files":matched_files,"bySecond":by_second}))
"""


def collect(label, day, start, end, output, recent=False):
    def remote(node):
        hostname, ip = node
        command = f"sudo -n python3 - {day} {start.isoformat()} {end.isoformat()} {'yes' if recent else 'no'}"
        process = bench.deploy.remote(ip, command, stdin=AGGREGATE)
        return hostname, json.loads(process.stdout)

    nodes = tuple((f"ingest{i}", address[0]) for i,address in enumerate(bench.deploy.INGEST,1))
    with ThreadPoolExecutor(max_workers=2) as pool:
        results=dict(pool.map(remote,nodes))
    counts = {node: values["statusCounts"] for node,values in results.items()}
    data = {"workload": label, "day": day, "start":start.isoformat(),"end":end.isoformat(),
            "statusCounts":counts,"targets":results,
            "latencyAvailable":False, "method":"Tomcat existing access log. Counts are HTTP status by target and by UTC second."}
    output.write_text(json.dumps(data,indent=2)+"\n")
    print(json.dumps({"workload":label,"start":start.isoformat(),"end":end.isoformat(),"targets":counts},indent=2))


def full(case):
    directory=(HERE/case).resolve()
    directory.relative_to(HERE)
    value=json.loads((directory/"result.json").read_text())
    phase=value["verification"]["phases"]
    start_ts=min(row["firstSendMs"] for row in phase.values()) / 1000
    end_ts=max(row["lastResponseMs"] for row in phase.values()) / 1000
    start=datetime.fromtimestamp(start_ts,timezone.utc)-timedelta(seconds=2)
    end=datetime.fromtimestamp(end_ts,timezone.utc)+timedelta(seconds=10)
    collect(case,int(value["day"]),start,end,directory/"per-ingest-access.json")


AGGREGATE_ALL = r"""
import collections, datetime, json, re, sys
from pathlib import Path
requests=json.loads(sys.argv[1])
windows={day:(datetime.datetime.fromisoformat(row["start"]),datetime.datetime.fromisoformat(row["end"]))
         for day,row in requests.items()}
minimum=min(window[0] for window in windows.values()).date().isoformat()
maximum=max(window[1] for window in windows.values()).date().isoformat()
pattern=re.compile(rb'\[([^]]+)\] "POST /server-v2/skiers/[^ ]+/days/([0-9]+)/skiers/[0-9]+ HTTP/[^"]+" ([0-9]{3})')
counts=collections.defaultdict(collections.Counter)
by_second=collections.defaultdict(lambda:collections.defaultdict(collections.Counter))
parsed_seconds={}
files=[]
for file in sorted(Path("/opt/tomcat9/logs").glob("localhost_access_log.*.txt")):
    date=file.name.split(".")[1]
    if not minimum<=date<=maximum:
        continue
    files.append(file.name)
    with file.open("rb") as stream:
        for line in stream:
            fetched=pattern.search(line)
            if not fetched:
                continue
            raw_timestamp,day,status=fetched.groups()
            day=day.decode("ascii")
            if day not in windows:
                continue
            moment=parsed_seconds.get(raw_timestamp)
            if moment is None:
                moment=datetime.datetime.strptime(raw_timestamp.decode(),"%d/%b/%Y:%H:%M:%S %z")
                parsed_seconds[raw_timestamp]=moment
            start,end=windows[day]
            if start <= moment < end:
                code=status.decode("ascii")
                counts[day][code]+=1
                by_second[day][moment.isoformat()][code]+=1
print(json.dumps({"files":files,"counts":counts,"bySecond":by_second}))
"""


def collect_all():
    import shlex
    work = {}
    for file in sorted(HERE.glob("*/result.json")):
        row = json.loads(file.read_text())
        check = row.get("verification",{})
        if not check.get("phases"):
            continue
        day = str(row["day"])
        assert day not in work, f"Two case windows share day {day}"
        start = min(p["firstSendMs"] for p in check["phases"].values()) / 1000
        end = max(p["lastResponseMs"] for p in check["phases"].values()) / 1000
        work[day] = {"case":file.parent.name,
            "start":(datetime.fromtimestamp(start,timezone.utc)-timedelta(seconds=2)).isoformat(),
            "end":(datetime.fromtimestamp(end,timezone.utc)+timedelta(seconds=10)).isoformat()}
    assert work, "No completed or partial run with HTTP timing"
    requests=json.dumps(work)

    def remote(node):
        name,address=node
        command=shlex.join(["sudo","-n","python3","-",requests])
        result=bench.deploy.remote(address,command,stdin=AGGREGATE_ALL)
        return name,json.loads(result.stdout)

    hosts=((f"ingest{i}", address[0]) for i,address in enumerate(bench.deploy.INGEST,1))
    with ThreadPoolExecutor(max_workers=2) as pool:
        targets=dict(pool.map(remote,hosts))
    summary={}
    for day,case in work.items():
        split={name:row["counts"].get(day,{}) for name,row in targets.items()}
        values={**case,"day":int(day),"statusCounts":split,"latencyAvailable":False,"targets":{
            name:{"files":row["files"],"bySecond":row["bySecond"].get(day,{})} for name,row in targets.items()}}
        (HERE/case["case"]/"per-ingest-access.json").write_text(json.dumps(values,indent=2)+"\n")
        summary[case["case"]]=split
    (HERE/"ingest-access-distribution.json").write_text(json.dumps(summary,indent=2)+"\n")
    print(json.dumps(summary,indent=2))


def main():
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--case")
    parser.add_argument("--all",action="store_true")
    parser.add_argument("--recent-day",type=int)
    args=parser.parse_args()
    if args.all:
        collect_all()
    elif args.case:
        full(args.case)
    elif args.recent_day:
        end=datetime.now(timezone.utc).replace(microsecond=0)-timedelta(seconds=2)
        collect("live sixty-second observation",args.recent_day,end-timedelta(seconds=60),end,
                HERE/"ingest-recent-access.json",recent=True)
    else:
        parser.error("Provide --case or --recent-day")


if __name__=="__main__":
    main()
