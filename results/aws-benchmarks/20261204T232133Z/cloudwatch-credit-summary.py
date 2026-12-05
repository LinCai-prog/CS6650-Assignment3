"""Align exported EC2 CloudWatch CSVs with benchmark and incident windows."""
from collections import defaultdict
import argparse
import csv
from datetime import datetime, timedelta, timezone
from hashlib import sha256
import json
from pathlib import Path
import re
from statistics import mean
from zoneinfo import ZoneInfo

HERE = Path(__file__).resolve().parent
PACIFIC = ZoneInfo("America/Los_Angeles")
PERIOD = timedelta(minutes=5)
HOSTS = {"i-0d702ca66b7832ef6":"Ingest 1","i-0083b51aece3b1e2c":"Ingest 2",
         "i-086546c293df6a149":"PostgreSQL","i-07532ccc443446e07":"Processing"}
STATS = {"CPUUtilization":"Average", "CPUCreditBalance":"Average", "CPUCreditUsage":"Sum",
         "CPUSurplusCreditBalance":"Average", "CPUSurplusCreditsCharged":"Sum",
         "StatusCheckFailed":"Maximum", "StatusCheckFailed_AttachedEBS":"Maximum",
         "StatusCheckFailed_Instance":"Maximum", "StatusCheckFailed_System":"Maximum"}


def when(raw):
    return datetime.fromisoformat(raw).astimezone(timezone.utc)


def parse_time(raw, zone):
    try:
        value = datetime.strptime(raw, "%Y/%m/%d %H:%M:%S")
    except ValueError:
        value = datetime.fromisoformat(re.sub(r"\s+UTC$", "+00:00", raw, flags=re.IGNORECASE))
    if value.tzinfo is None:
        value = value.replace(tzinfo=zone)
    return value.astimezone(timezone.utc)


def read_export(path, zone):
    with path.open(encoding="utf-8-sig", newline="") as stream:
        values = list(csv.reader(stream))
    labels = next(row[1:] for row in values if row[0] == "Full label")
    statuses = next(row[1:] for row in values if row[0] == "StatusCode")
    if not all(status == "Complete" for status in statuses):
        raise ValueError(f"Incomplete CloudWatch status metadata in {path.name}")
    schema = []
    for label in labels:
        found = re.fullmatch(r"us-west-2:AWS/EC2 InstanceId:(i-[a-f0-9]+) (\w+) (\w+) (\d+)", label)
        if not found:
            raise ValueError(f"Unrecognized CloudWatch header in {path.name}: {label}")
        host,metric,statistic,seconds = found.groups()
        if host not in HOSTS or STATS.get(metric) != statistic or seconds != "300":
            raise ValueError(f"Unexpected series or aggregation in {path.name}: {label}")
        schema.append((host,metric))
    assert len(schema) == len(statuses) == len(set(schema))
    observed = {}
    for row in values:
        if not row or row[0] in {"Id","StatusCode","Messages","Full label","Label"}:
            continue
        stamp = parse_time(row[0],zone)
        for (host,metric),value in zip(schema,row[1:]):
            if value.strip():
                point = (stamp,host,metric)
                assert point not in observed
                observed[point] = float(value)
    if not observed:
        raise ValueError(f"No observations in {path.name}")
    return observed, schema


def overlap(stamps,lo,hi):
    return [stamp for stamp in stamps if stamp < hi and stamp + PERIOD > lo]


def observed_windows():
    out = {}
    for path in sorted(HERE.glob("*/result.json")):
        config = path.with_name("client-config.json")
        if not config.is_file():
            continue
        result = json.loads(path.read_text())
        windows = result.get("verification", {}).get("phases", {})
        if not windows:
            continue
        start = when(json.loads(config.read_text())["started"])
        end = datetime.fromtimestamp(max(row["lastResponseMs"] for row in windows.values())/1000, timezone.utc)
        out[path.parent.name] = (start,end)
    focus = {"initial stress stop": (when("2026-12-04T23:55:45+00:00"), when("2026-12-04T23:56:10+00:00")),
             "corrected stress outage": (when("2026-12-05T01:11:28+00:00"), when("2026-12-05T01:11:54+00:00")),
             "successful stress dip": (when("2026-12-05T01:52:15+00:00"), when("2026-12-05T01:53:15+00:00"))}
    return out,focus


def summarize(series, windows):
    output = {}
    for case,(lo,hi) in windows.items():
        output[case] = {"startUtc": lo.isoformat(),"endUtc":hi.isoformat(),"hosts":{}}
        for host,name in HOSTS.items():
            data = {}
            for metric,stat in STATS.items():
                samples = series[(host,metric)]
                times = sorted(overlap(samples,lo,hi))
                values = [samples[stamp] for stamp in times]
                data[metric] = {"buckets":[time.isoformat() for time in times],"values":values,
                                "statistic":stat, "minimum":min(values,default=None),
                                "maximum":max(values,default=None), "sum":sum(values) if values else None,
                                "mean":mean(values) if values else None}
            output[case]["hosts"][name] = data
    return output


def plots(series, runs, focus):
    import matplotlib
    matplotlib.use("Agg")
    import matplotlib.dates as mdates
    import matplotlib.pyplot as plt
    from matplotlib.lines import Line2D

    selected = ("CPUCreditBalance","CPUUtilization","CPUCreditUsage","CPUSurplusCreditBalance","CPUSurplusCreditsCharged")
    known = {
        "CPUCreditBalance": "Credit balance (credits)",
        "CPUUtilization": "CPU utilization (%)",
        "CPUCreditUsage": "Credit usage (credits / 5 min)",
        "CPUSurplusCreditBalance": "Surplus balance (credits)",
        "CPUSurplusCreditsCharged": "Surplus charged (credits / 5 min)",
    }
    colors = ["#428f8a", "#aa6951", "#476fa4", "#171e36"]
    fig,axes = plt.subplots(3,2,figsize=(10,8),sharex=True)
    for name,ax in zip(selected,axes.flat):
        for (host,_),color in zip(HOSTS.items(),colors):
            rows=sorted(series[(host,name)].items())
            if rows:
                ax.plot([x for x,_ in rows],[y for _,y in rows],color=color,linewidth=1.5)
        ax.set_ylabel(known[name],fontsize=9)
        if name.startswith("CPUSurplus") and all(value == 0 for host in HOSTS for value in series[(host,name)].values()):
            ax.set_ylim(-.018,.22)
            ax.set_yticks([0,.2])
            ax.text(.05,.74,"All observed hosts at zero",transform=ax.transAxes,color="#4b6576",fontsize=8)
    health = axes.flat[-1]
    health_streams=[series[(host,metric)] for host in HOSTS for metric in STATS if metric.startswith("StatusCheck")]
    times=sorted({stamp for stream in health_streams for stamp in stream})
    values=[sum(stream.get(stamp,0)>0 for stream in health_streams) if all(stamp in stream for stream in health_streams)
            else float("nan") for stamp in times]
    health.plot(times,values,color="#171e36",linewidth=1.4)
    health.set_yticks([0,1])
    health.set_ylabel("Failed health series\n(out of 16)",fontsize=9)
    for ax in axes.flat:
        for index,(lo,hi) in enumerate(focus.values(),1):
            ax.axvspan(lo,hi,color="#d47627",alpha=.23)
            if ax is axes.flat[0]:
                ax.annotate(str(index),(lo+(hi-lo)/2,.98),xycoords=("data","axes fraction"),
                            ha="center",va="top",color="#9d4310",fontsize=8)
        for lo,hi in runs.values():
            ax.axvspan(lo,hi,color="#547991",alpha=.055)
        ax.xaxis.set_major_formatter(mdates.DateFormatter("%H:%M",tz=PACIFIC))
        ax.grid(alpha=.18)
    fig.legend([Line2D([],[],color=color) for color in colors],HOSTS.values(),ncol=4,loc="upper center",
               bbox_to_anchor=(.5,.96),frameon=False)
    fig.suptitle("AWS EC2 CloudWatch metrics · five-minute buckets",y=.988,fontsize=13)
    fig.supxlabel("December 4, 2026 · Pacific Standard Time",y=.025,fontsize=9)
    fig.subplots_adjust(top=.89,bottom=.085,left=.10,hspace=.25,wspace=.32)
    path=HERE/"graphs/aws-cloudwatch-ec2.png"
    fig.savefig(path,dpi=160)
    plt.close(fig)


def main():
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument("csvs",nargs="+",type=Path)
    parser.add_argument("--naive-zone",default="America/Los_Angeles")
    parser.add_argument("--plot",action="store_true")
    args=parser.parse_args()
    series=defaultdict(dict)
    inputs=[]
    for file in args.csvs:
        observed,schema=read_export(file,ZoneInfo(args.naive_zone))
        stamps=[point[0] for point in observed]
        inputs.append({"file":file.name,"dataPoints":len(observed),"series":schema,"sha256":sha256(file.read_bytes()).hexdigest(),
                       "first":min(stamps).isoformat(),"last":max(stamps).isoformat()})
        for (stamp,host,metric),value in observed.items():
            data=series[(host,metric)]
            if stamp in data and data[stamp]!=value:
                raise ValueError(f"Conflicting export points for {host} {metric} {stamp}")
            data[stamp]=value
    output=HERE/"cloudwatch"
    output.mkdir(exist_ok=True)
    with (output/"credit-samples-normalized.csv").open("w") as stream:
        writer=csv.writer(stream)
        writer.writerow(("timestamp","instanceId","metric","value"))
        for host,metric in sorted(series):
            for stamp,value in sorted(series[(host,metric)].items()):
                writer.writerow((stamp.isoformat(),host,metric,value))
    runs,focus=observed_windows()
    results={"sourceFiles":inputs,"timezone":args.naive_zone,"bucketSeconds":300,
             "runs":summarize(series,runs),"incidentWindows":summarize(series,focus)}
    (output/"raw-coverage.json").write_text(json.dumps(results,indent=2)+"\n")
    if args.plot:
        plots(series,runs,focus)
    print(f"Validated {len(inputs)} source files with {sum(len(data) for data in series.values())} points in "
          f"{sum(bool(data) for data in series.values())} EC2 series")


if __name__=="__main__":
    main()
