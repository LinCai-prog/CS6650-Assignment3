"""Build an AWS-first Canvas PDF with the original design and a local appendix."""
import json
import sys
from tempfile import NamedTemporaryFile
from datetime import datetime
from hashlib import sha256
from io import BytesIO
from pathlib import Path
from zipfile import ZipFile, ZIP_DEFLATED
from zoneinfo import ZoneInfo

from pypdf import PdfReader, PdfWriter
from reportlab.lib.pagesizes import letter
from reportlab.platypus import SimpleDocTemplate, Spacer

HERE = Path(__file__).resolve().parent
ROOT = HERE.parents[2]
sys.path.insert(0, str(ROOT / "load-tests"))
import report_pdf
from report_pdf import create

original_image = report_pdf.image

def size_aws_figure(path, max_height=508):
    if path.name.endswith("-resources.png") and "aws-benchmarks" in str(path):
        max_height = 175
    elif path.name in ("throughput.png", "degradation.png") and "aws-benchmarks" in str(path):
        max_height = 160
    return original_image(path, max_height)

report_pdf.image = size_aws_figure

OUTPUT = ROOT / "output/pdf"
LOCAL = OUTPUT / "CS6650_Assignment_3.pdf"
DESIGN = OUTPUT / "A3_Database_Design.pdf"
PDF = OUTPUT / "A3_AWS_Performance_Report.pdf"
APPENDIX = OUTPUT / "A3_Local_Performance_Appendix.pdf"
LOCAL_SOURCE = ROOT / "results/local-benchmarks/20261201-local/PERFORMANCE_REPORT.md"
CANVAS = OUTPUT / "CS6650_Assignment_3_AWS.pdf"
REPORT = HERE / "PERFORMANCE_REPORT.md"
PACIFIC = ZoneInfo("America/Los_Angeles")
REPOSITORY = "https://github.com/LinCai-prog/CS6650-Assignment3"
EVIDENCE = f"{REPOSITORY}/tree/main/results/aws-benchmarks/{HERE.name}"
LOCAL_EVIDENCE = f"{REPOSITORY}/tree/main/results/local-benchmarks/20261201-local"
CASES = ("baseline", "stress", "rate-check", "endurance", "stress-retry", "stress-retry-2", "baseline-retry")
NAMES = {"baseline":"Initial 500K attempt", "stress":"Initial 1M attempt", "rate-check":"Rate qualification",
         "endurance":"30-minute endurance", "stress-retry":"First corrected 1M attempt",
         "stress-retry-2":"Third 1M attempt", "baseline-retry":"Fresh 500K baseline"}


def case_label(name):
    return NAMES.get(name, name.replace("tuning-", "Tuning "))


def read(path, default):
    return json.loads(path.read_text()) if path.is_file() else default


def fmt(value, digits=2):
    return f"{value:,.{digits}f}" if isinstance(value, (float, int)) else "—"


def stamp(value):
    return datetime.fromisoformat(value).astimezone(PACIFIC).strftime("%-I:%M:%S %p %Z")


def pctl(values, suffix="Ms"):
    return " / ".join(fmt(values.get(f"p{i}{suffix}"), 1) for i in (50, 95, 99))


def resource_section(name, run):
    wp = run["writePath"]
    pg = run["postgres"]
    ws = run["websocket"]
    config = read(HERE / name / "client-config.json", {})
    lines = ["", "<!-- page -->", f"## {case_label(name)} resource utilization on AWS"]
    if config and run.get("finished"):
        seconds = (run.get("clientMainSeconds") or 0) / 60
        lines.append(f"Recorded {stamp(config['started'])} to {stamp(run['finished'])}, including drain and verification. "
                     f"The main HTTP phase ran {seconds:.2f} minutes.")
    guard = run.get("guardTelemetry", {})
    if guard.get("samples"):
        lines.append(f"The corrected queue guard recorded {guard['samples']:,} paired broker and client timestamps. "
                     f"The p95 age at observation was {fmt(guard['observationAgeMs']['p95Ms'],1)} ms "
                     f"and maximum age was {fmt(guard['observationAgeMs']['maxMs'],1)} ms. Timeout remained 5 s.")
    elif guard:
        lines.append("This case used the original one-row guard with a 5 s freshness timeout. Its source logs do not "
                     "contain paired guard observation timestamps.")
    bins = wp["batchSizes"]
    count = sum(bins.values())
    if count:
        avg = sum(int(size)*n for size,n in bins.items())/count
        triggers = ", ".join(f"{key.lower()} {value:,}" for key,value in wp["batchTriggers"].items())
        lines.append(f"The consumer wrote {count:,} batches averaging {avg:.1f} events. Largest batch size was "
                     f"{max(map(int,bins))}. Flush triggers were {triggers}. The write pool peaked at "
                     f"{wp['peakPoolActive']} active connections and {wp['peakPoolWaiters']} waiters.")
    timings = wp["timings"]
    pieces = [f"{role} {fmt(timings.get(key,{}).get('meanMs'))} ms" for role,key in (
        ("buffer wait", "BUFFER_WAIT"), ("writer wait", "WRITER_WAIT"),
        ("connection acquisition", "CONNECTION_ACQUISITION"), ("transaction", "TRANSACTION"))]
    lines.append("Mean write-path timing was " + ", ".join(pieces) + ".")
    acks = run.get("rabbitAcks", {})
    if acks:
        lines.append(f"RabbitMQ cumulative ACKs covered {fmt(acks.get('meanAckBatch'),1)} deliveries per frame on average. "
                     f"The peak completed-but-unacknowledged count was {fmt(acks.get('peakCompletedUnacked'),0)} "
                     f"on one channel and the peak tracked prefetch fraction was {fmt(100*acks['peakPrefetchFraction'],1)}%. "
                     f"The consumer ended with {wp['unresolvedAtEnd']} unresolved events.")
    if ws.get("push"):
        lines.append(f"The subscriber logged {ws['updates']:,} live updates. Push p95 was "
                     f"{fmt(ws['push'].get('p95Ms'),1)} ms and source-to-client p95 was "
                     f"{fmt(ws.get('ingestToClient',{}).get('p95Ms'),1)} ms. "
                     f"The client recorded {ws['gaps']:,} live version gaps and {ws['reconnections']:,} reconnections.")
    if pg:
        lines.append(f"PostgreSQL averaged {fmt(pg.get('queriesPerSecond'),1)} calls/s and a "
                     f"{fmt(pg.get('databaseBlockHitPct'),2)}% database buffer hit ratio. "
                     f"Peak active connections were {pg['peakActiveConnections']} and peak lock waiters were "
                     f"{pg['peakLockWaiters']}. The longest sampled waiting query age was "
                     f"{fmt(pg['maximumSampledLockWaitAgeMs'],1)} ms. PostgreSQL I/O counters averaged "
                     f"{fmt(pg['instanceReadMiBPerSec'])} MiB/s reads and {fmt(pg['instanceWriteMiBPerSec'])} MiB/s writes.")
    lines += ["| EC2 host | Guest CPU mean / p95 % | Peak service memory MiB | Min root free GiB |",
              "| --- | --- | --- | --- |"]
    for host, stats in run["ec2Linux"].items():
        lines.append(f"| {host} | {fmt(stats.get('meanCpuBusyPct'),1)} / {fmt(stats.get('p95CpuBusyPct'),1)} | "
                     f"{fmt(stats.get('servicePeakMiB'),0)} | {fmt(stats.get('minRootFreeGiB'),2)} |")
    if run.get("localLoadClient"):
        client = run["localLoadClient"]
        lines.append(f"On the Mac, the load-client process peaked at {fmt(client.get('peakRssMiB'),0)} MiB RSS and "
                     f"{fmt(client.get('peakOneCoreCpuPct'),1)}% of one core over {client['samples']:,} observations.")
    rabbit = run.get("rabbitDocker", {})
    if rabbit:
        lines.append(f"RabbitMQ averaged {fmt(rabbit['meanOneCoreCpuPct'],1)}% of one core and peaked at "
                     f"{fmt(rabbit['peakMemoryMiB'],1)} MiB of memory.")
    if (HERE / "graphs" / f"{name}-resources.png").exists():
        lines += ["", f"![RabbitMQ queue, Linux host, and PostgreSQL samples.](graphs/{name}-resources.png)"]
    return lines


def aws_tuning_sections(choice):
    lines = ["", "<!-- page -->", "## AWS batch configuration comparison",
        "The five AWS profiles use the same Mac-based sender methodology as the local comparisons. Each run sends "
        "100,000 events, including 32,000 warmup events paced at 300/s and 68,000 main events paced at 600/s. "
        "Both sets use 32 warmup workers, 96 main workers, mixed-resort batches and a 16 s WebSocket drain. "
        "AWS keeps the EC2, ALB, writer and read pools, RabbitMQ and PostgreSQL resources fixed. Each profile starts "
        "a fresh PostgreSQL database and RabbitMQ vhost on those same services, while the underlying hosts and caches remain shared.",
        "All AWS tuning runs use the corrected one-second queue sampling and five-second freshness guard. "
        "Only target batch size and flush interval vary. Timings and flush counts are calculated from steady main-phase windows."]
    if not choice:
        lines.append("The AWS batch sweep is pending in this version. The complete validated local comparison appears in Appendix A.")
        return lines
    profiles = choice["profiles"]
    lines += ["| AWS events / ms | Commits/s | Actual mean / max | Time / size / forced flushes | Buffer mean ms |",
              "| --- | --- | --- | --- | --- |"]
    for row in profiles:
        profile = row["workload"]["profile"]
        t = row["batch"]["triggerCounts"]
        lines.append(f"| {profile['batchSize']:,} / {profile['flushMs']} | {fmt(row['commitPerSec'],1)} | "
                     f"{fmt(row['batch']['mean'],1)} / {row['batch']['max']} | "
                     f"{t.get('TIME',0):,} / {t.get('SIZE',0):,} / {t.get('FORCED',0):,} | "
                     f"{fmt(row['timing']['BUFFER_WAIT']['meanMs'],2)} |")
    lines += ["", "| AWS events / ms | JDBC p50/p95/p99 upper ms | HTTP main swipes/s | Peak resort queue | Eligibility |",
              "| --- | --- | --- | --- | --- |"]
    for row in profiles:
        profile = row["workload"]["profile"]
        label = "Passed" if row["selectionGatePass"] else "Below selection gate"
        lines.append(f"| {profile['batchSize']:,} / {profile['flushMs']} | {pctl(row['transactionLatencyUpperBound'])} | "
                     f"{fmt(row['httpPerSec'],1)} | {row['queue']['peakSingleResort']} | {label} |")
    chosen = choice["preferredAws"]
    if chosen:
        winner = chosen["id"]
        detail = next(x for x in profiles if x["workload"]["profile"]["id"] == winner)
        selected_score = chosen["scoresMs"][chosen["run"]]
        lines.append(f"The same sustainability and latency criteria selected {winner} on AWS with a measured score of {selected_score:.2f} ms. "
                     f"Its AWS main-phase commit rate was {detail['commitPerSec']:.1f}/s. "
                     "The existing production benchmark configuration was restored to 100/100 after tuning.")
        if len(choice.get("gatePassingRuns", [])) == 1:
            lines.append("Only this profile met the original sustainability gate of 98% realized sends and commits, "
                         "with stable queues and no observed HTTP retries, write retries or breaker openings. "
                         "The other four completed and passed integrity checks. Their observed paced rates fell below the gate.")
    else:
        lines.append("No AWS profile passed the preregistered sustainability gates. The measured results can compare overhead and latency "
                     "within the observed load. There is no qualifying AWS replacement for 100/100 from this experiment.")
    lines.append("The score combines a mean buffer wait and a JDBC p95 histogram bound as a ranking heuristic. "
                 "It does not estimate the p95 of the combined end-to-end latency. Both environments used one completed trial per profile.")
    if (HERE / "graphs/local-vs-aws-batch.png").is_file():
        lines += ["", "<!-- page -->", "## Local and AWS batch comparison",
                  "![The two measurement environments are labeled on all four metrics.](graphs/local-vs-aws-batch.png)"]
    lines += ["## AWS tuning resource utilization",
              "| AWS events / ms | PG CPU / memory MiB | Processing CPU / memory MiB | Rabbit CPU / memory MiB | Pool active / waiting max |",
              "| --- | --- | --- | --- | --- |"]
    for row in profiles:
        profile = row["workload"]["profile"]
        observed = row.get("resources", {})
        machines = observed.get("host", {})
        rabbit = observed.get("rabbitDocker", {})
        columns = []
        for role in ("db", "processing"):
            host = machines.get(role,{})
            columns.append(f"{fmt(host.get('meanCpuBusyPct'),1)}% / {fmt(host.get('servicePeakMiB'),0)}")
        columns.append(f"{fmt(rabbit.get('meanOneCoreCpuPct'),1)}% / {fmt(rabbit.get('peakMemoryMiB'),0)}")
        columns.append(f"{fmt(observed.get('writerPoolPeakActive'),0)} / {fmt(observed.get('writerPoolPeakWaiting'),0)}")
        lines.append(f"| {profile['batchSize']:,} / {profile['flushMs']} | " + " | ".join(columns) + " |")
    lines.append("The database and Processing CPU values are Linux host percentages across both vCPUs. RabbitMQ CPU uses one core as 100%. "
                 "Processing memory in the table is Consumer v3 service memory observed on the shared host. "
                 "Separate per-run records include both ingest hosts, PostgreSQL I/O and warm SQL/API timing.")
    return lines


def monitoring_sections():
    metrics = read(HERE / "telemetry-timing-summary.json", {})
    layers = read(HERE / "infrastructure-layer-summary.json", {})
    labels = {
        "brokerSampleInterval": "Broker interval",
        "brokerToLocalWriter": "Broker to local writer",
        "localWriterToGuard": "Local writer to guard",
        "brokerToGuardObservationAge": "Broker to guard total",
    }
    lines = ["", "## AWS monitoring reliability",
        "Broker sampling intervals use RabbitMQ's source UTC timestamps. Broker-to-writer measures the interval from "
        "source creation to the local forwarding process. Writer-to-guard measures the remaining local interval. "
        "A timing measured before the local writer does not by itself distinguish network, SSH process buffering, or scheduling.",
        "Observation threshold counts overlap. A sample over five seconds also counts against the three- and one-second thresholds. "
        "The original baseline and stress telemetry carries source intervals only. Historical end-to-end delay attribution remains unverified.",
        "| AWS run / timing boundary | Samples | p50 / p95 / p99 ms | Max ms | Above 1 / 3 / 5 s |",
        "| --- | --- | --- | --- | --- |"]
    for case, by_boundary in metrics.items():
        for boundary, label in labels.items():
            row = by_boundary.get(boundary)
            if row:
                lines.append(f"| {case_label(case)} · {label} | {row['samples']:,} | {pctl(row)} | {fmt(row['maxMs'],1)} | "
                             f"{row['exceeds1s']} / {row['exceeds3s']} / {row['exceeds5s']} |")
    lines += ["", "## AWS infrastructure bottleneck analysis"]
    subset = [(case, layers[case]) for case in ("baseline-retry", "stress-retry-2", "endurance", "stress-retry") if case in layers]
    if subset:
        lines += ["| AWS run | Ingest 1 / 2 HTTP 201 | Ingest 1 / 2 host CPU % | Processing host CPU % | DB writer active / waiting peak |",
                  "| --- | --- | --- | --- | --- |"]
        for name, info in subset:
            target = info.get("perTargetAccess", {})
            hits = " / ".join(fmt(target.get(ingest,{}).get("201"),0) for ingest in ("ingest1","ingest2"))
            host = info["guestResources"]
            cpus = " / ".join(fmt(host.get(ingest,{}).get("meanCpuBusyPct"),1) for ingest in ("ingest1","ingest2"))
            lines.append(f"| {case_label(name)} | {hits} | {cpus} | {fmt(host.get('processing',{}).get('meanCpuBusyPct'),1)} | "
                         f"{fmt(info.get('writerPoolPeakActive'),0)} / {fmt(info.get('writerPoolPeakWaiting'),0)} |")
    if subset:
        lines += ["", "| AWS run | Ingest 1 / 2 peak Tomcat MiB | Processing peak Consumer MiB | Aggregate POST p95 ms |",
                  "| --- | --- | --- | --- |"]
        for name, info in subset:
            hosts = info["guestResources"]
            memory = " / ".join(fmt(hosts.get(ingest, {}).get("servicePeakMiB"), 0) for ingest in ("ingest1", "ingest2"))
            processing = fmt(hosts.get("processing", {}).get("servicePeakMiB"), 0)
            post_latency = fmt((info.get("httpClientLatencyOverall") or {}).get("p95Ms"), 1)
            lines.append(f"| {case_label(name)} | {memory} | {processing} | {post_latency} |")
    lines.append("A one-minute endurance sample counted 21,954 HTTP 201 responses on Ingest 1 and 21,955 on Ingest 2. "
                 "The existing target access logs record response status and no request duration. The OS snapshots "
                 "showed 50 and 49 connector-named threads. These are thread counts, and the busy-thread utilization is unverified.")
    lines.append("Per-target HTTP latency and RabbitMQ publish-to-confirm latency are unverified. The publisher returns HTTP 201 "
                 "after a confirm and the aggregate client latency includes that time. Available logs cannot separate confirm time "
                 "from HTTP routing, channel checkout, server time and WAN latency.")
    lines.append("Telemetry goes directly from Processing to the Mac and does not traverse the ALB or either ingest node. "
                 "CPU and scheduling pressure were more visible on Processing than on the individual ingest hosts, "
                 "and the sampled target distribution showed no imbalance. These runs provide no evidence that adding two more "
                 "ingest instances would resolve the observed telemetry stops or improve sustained throughput at the measured offers.")
    return lines


def write_report():
    summary = read(HERE / "aws-summary.json", {})
    smoke = read(HERE / "alb-validation/result.json", {})
    query_sets = {name: read(HERE / name / "queries/summary.json", {})
                  for name in ("baseline-retry", "stress-retry", "stress-retry-2", "endurance")}
    tuning_choice = read(HERE / "aws-batch-choice.json", {})
    routes = read(HERE / "alb-validation/target-health.json", {}).get("responses", {})
    counts = smoke.get("postDeltas", {})
    credits = HERE / "cloudwatch" / "credit-summary.md"
    findings = HERE / "FINDINGS.md"
    parts = [
        "# AWS performance evaluation",
        f"December 4, 2026 · US West (Oregon) · [Assignment 3 repository]({REPOSITORY})",
        "The instructor confirmed that the 500K baseline, 1M stress, and 30-minute endurance tests must be run on AWS. "
        "Completed local tests are reported separately. The five batch comparisons were run locally and selected "
        "the mixed-resort 100-event / 100-ms profile used for the AWS progressive tests. The AWS tuning comparison uses the same five profiles and workload as the local comparison.",
        "## Public ALB validation",
    ]
    if smoke.get("status") == "PASS":
        request_counts = [(routes[k], counts[k]) for k in sorted(routes)]
        parts += [
            f"Health returned HTTP 200 with leaderboard readiness on all {sum(routes.values())} requests across both targets. "
            f"Ingest 1 served {request_counts[0][0]} GETs and {request_counts[0][1]} POSTs. Ingest 2 served "
            f"{request_counts[1][0]} GETs and {request_counts[1][1]} POSTs. The ALB root returned HTTP 404.",
            "An ALB WebSocket subscriber saw an ordered live update, then reconnected to the matching generation-2 snapshot. "
            "The 1K test returned 1,000 HTTP 201 responses, matched every stored payload and daily total, matched top tens on both "
            "ingest targets, and drained all ten swipe queues. A replay received HTTP 201 and did not add another stored event. "
            "The target POST counts include that replay and one separate WebSocket probe.",
            "Public Stats returned 5 runs and 1,025 vertical for skier 42. The separate probe's Stats response matched the "
            "Metrics API skierStats object, and the corresponding Metrics window contained one persisted swipe.",
        ]
    else:
        parts.append("No completed ALB validation is recorded in this evidence directory.")
    parts += [
        "## AWS architecture and test setup",
        "The Mac load client sends HTTP and WebSocket traffic to the public Oregon Application Load Balancer, "
        "which routes to two Tomcat ingest targets. Ingest sends swipes to RabbitMQ on the private Processing host. "
        "Consumer v3 updates the in-memory leaderboard, publishes updates back through RabbitMQ and asynchronously "
        "persists batches in PostgreSQL. Ingest serves committed Stats and Metrics from PostgreSQL over verified TLS.",
        "PostgreSQL 17.12 runs on a t3.large. RabbitMQ 4.4.1 and Consumer v3 share another t3.large. "
        "Two t3.medium instances run Tomcat 9.0.124. A Mac with Corretto 11 sent HTTP and WebSocket traffic through the ALB. "
        "PostgreSQL uses private TLS. Each ingest had four read connections. Consumer v3 had four intake threads, four aggregation "
        "threads, four writers, six database connections, per-resort prefetch and capacity of 1,200, and global capacity of 12,000. "
        "The circuit breaker had a three-failure threshold and 2 s cooldown. The retry budget was six attempts and 30 s, "
        "with 100 ms initial backoff and a 5 s cap.",
        f"[Effective Consumer settings]({EVIDENCE.replace('/tree/', '/blob/')}/processing-runtime.log) · "
        f"[PostgreSQL settings]({EVIDENCE.replace('/tree/', '/blob/')}/postgres-effective-settings.log) · "
        f"[Workload profiles]({EVIDENCE.replace('/tree/', '/blob/')}/profiles.json)",
        "Each AWS case used a distinct fresh day and drained the same running stack. Counts include a 32,000-event warmup at 300/s. "
        "The one-second broker guard stopped traffic if any resort exceeded 1,000 ready plus unacknowledged deliveries or if samples became stale. "
        "Verification matched exact SQL payloads and daily totals, checked the Metrics count, and compared ALB snapshots with independent top tens.",
        "",
        "<!-- page -->",
        "## AWS progressive results",
        "| Workload | Result | Offered/s | Unique commits/s | HTTP 201 / distinct persisted |",
        "| --- | --- | --- | --- | --- |",
    ]
    for case in ("baseline-retry", "stress-retry-2", "endurance", "baseline", "stress", "stress-retry", "rate-check"):
        run = summary.get(case, {})
        if not run and "-retry" in case and not (HERE / case / "client-config.json").is_file():
            continue
        if "verification" in run:
            v = run["verification"]
            count = f"{fmt(v.get('accepted'),0)} / {fmt(v.get('distinctEventIds', v.get('persisted')),0)}"
            parts.append(f"| {case_label(case)} | {run['status']} | {fmt(run.get('targetRps'),0)} | "
                         f"{fmt(run['writePath']['meanSustainedMainCommitsPerSecond'],1)} | {count} |")
        else:
            parts.append(f"| {case_label(case)} | {run.get('status', 'PENDING')} | — | — | — |")
    records = {name: row for name,row in summary.items() if "writePath" in row}
    parts += ["## Local batch tuning carried forward",
              "Appendix A preserves the complete five-configuration local table and graph. "
              "The comparison used one completed run per configuration at 600 swipes/s, with 32,000 warmup and 68,000 main swipes. "
              "The profiles measured 599.5 to 601.1 commits/s. Every sampled main-phase flush was timer-triggered, with zero size or forced flushes.",
              "We selected 100 events / 100 ms using mean buffer wait plus the JDBC p95 upper bound among the qualified rates. "
              "It averaged 61.3 events per realized batch, 50.52 ms in the buffer, and an 8.19 ms JDBC p95 bound. "
              "The 500 events / 100 ms profile had nearly identical batch sizes and JDBC p95. The selection scores differed by about 0.09 ms. "
              "The longer timers averaged 250.61 to 500.96 ms of buffer wait without materially improving throughput at the paced rate.",
              "A target of 5,000 does not guarantee 5,000 arrivals before the timer. At 600/s, a 500 ms window yields roughly 300 events. "
              "This workload neither measured a repeated-run difference between the two 100 ms settings nor compared size-trigger behavior at saturation. "
              "The AWS consumer was independently verified at MIXED / 100 events / 100 ms for the progressive tests."]
    parts.append("Commit throughput uses complete Consumer v3 sample intervals in the main send window. Persistence counts come from PostgreSQL after drain.")
    parts.append("The short AWS rate check qualified a steady offered rate for endurance after the original baseline and stress attempts stopped. "
                 "It used the same application settings and the corrected guard as a qualification step. Early attempts are included as failures "
                 "and excluded from completed workload comparisons.")
    endurance = read(HERE / "endurance-rate.json", {})
    if endurance:
        parts.append(f"The planned endurance main phase was {endurance['mainSeconds']/60:.0f} minutes at "
                     f"{endurance['targetRps']:,}/s. The target was 80% of the highest passing steady AWS commit rate, capped at the offered rate.")
    if records:
        parts += ["## AWS write latency and queue stability",
                  "| Workload | POST p50/p95/p99 ms | JDBC transaction p50/p95/p99 ms | Peak resort queue |",
                  "| --- | --- | --- | --- |"]
        for name, run in records.items():
            wp = run["writePath"]
            parts.append(f"| {case_label(name)} | {pctl(run['latencies'].get('MAIN/201',{}))} | "
                         f"{pctl(wp['transactionLatencyUpperMs'],'UpperMs')} | {fmt(wp['peakResortQueueDepth'],0)} |")
        parts.append("JDBC percentiles are transaction histogram bucket upper bounds and exclude RabbitMQ and HTTP time.")
    if (HERE / "graphs/throughput.png").exists():
        parts += ["", "## AWS rate and latency charts",
                  "![AWS offered and achieved write throughput.](graphs/throughput.png)"]
        if (HERE / "graphs/degradation.png").exists():
            parts += ["", "![Change in p95 request and transaction latency and peak queue depth.](graphs/degradation.png)"]
    parts.extend(aws_tuning_sections(tuning_choice))
    for name, run in records.items():
        if name != "rate-check":
            parts.extend(resource_section(name, run))
    parts += ["", "<!-- page -->", "## Infrastructure and data limits"]
    if findings.is_file():
        parts.extend(findings.read_text().splitlines())
    if (HERE / "TELEMETRY_INVESTIGATION.md").is_file():
        parts.append("A controlled replay reproduced the old guard reading an expired buffered row and stopping before it reached a queued fresh sample. "
                     "A subsequent 90-second stress observation had a maximum local observation age of 79 ms. The actual historical delay was unverified. "
                     "The tested guard correction keeps the five-second freshness timeout and the 1,000-message per-resort limit.")
    if credits.is_file():
        parts += ["", "<!-- page -->"]
        credit_lines = credits.read_text().splitlines()
        table_start = next(i for i, line in enumerate(credit_lines) if line.startswith("| "))
        table_end = next(i for i, line in enumerate(credit_lines[table_start:], table_start) if not line.startswith("| "))
        credit = read(HERE / "cloudwatch/raw-coverage.json", {})
        windows = credit.get("incidentWindows", {})
        parts.extend(credit_lines[:table_start])
        parts += ["| AWS host | Initial stop · 15:55 | Corrected outage · 17:10 | Successful dip · 17:50 |",
                  "| --- | --- | --- | --- |"]
        for host in ("Ingest 1", "Ingest 2", "PostgreSQL", "Processing"):
            fields = []
            for window in windows.values():
                sample = window["hosts"][host]
                cpu = sample["CPUUtilization"]["mean"]
                balance = sample["CPUCreditBalance"]["minimum"]
                use = sample["CPUCreditUsage"]["sum"]
                fields.append(" / ".join(fmt(value) for value in (cpu,balance,use)))
            assert len(fields) == 3
            parts.append(f"| {host} | " + " | ".join(fields) + " |")
        parts.append("Cells show CPU percent, available CPU credits, and credits used in the five-minute PST bucket.")
        parts.extend(credit_lines[table_end:])
        if (HERE / "graphs/aws-cloudwatch-ec2.png").is_file():
            parts += ["", "<!-- page -->", "## AWS CloudWatch reference charts",
                      "![Markers 1–3 show the initial stress stop, corrected stress outage, and third-attempt throughput dip.](graphs/aws-cloudwatch-ec2.png)",
                      f"[CloudWatch normalized CSV and metadata]({EVIDENCE}/cloudwatch)"]
    else:
        parts.append("CloudWatch CPU credit balances, usage, and credit mode were unverified. "
                     "No authenticated CLI profile was available, and native browser control was unavailable. "
                     "Guest CPU and steal samples cannot establish credit balance or charges. "
                     "[EC2 credit definitions](https://docs.aws.amazon.com/AWSEC2/latest/UserGuide/viewing_metrics_with_cloudwatch.html)")
    if (HERE / "STRESS_RERUN_INCIDENT.md").is_file():
        parts.append("The first corrected stress attempt recorded a genuine 25.60 s gap at the local writer, while the broker sampled "
                     "on schedule and the client logged 78 HTTP timeouts. Consumer confirmed counters advanced by 22 during the gap. "
                     "Processing CPU fell during this period, and the Mac recorded Wi-Fi link and disassociation events. "
                     "The evidence identifies a connectivity disturbance in this measured interval and leaves its first cause and earlier failures unresolved.")
    if (HERE / "wifi-preflight-013250/reviewed-result.json").is_file():
        parts.append("Before the third 1M attempt, the user confirmed the Mac would stay stationary and plugged in "
                     "on the same Wi-Fi. The eight-minute preflight logged 479 healthy ALB observations, 20 successful "
                     "SSH checks, and a 1.12 s maximum writer sample gap. One diagnostic burst did not identify the active "
                     "interface and showed no simultaneous transport interruption. Both the automatic flag and reviewed "
                     "result are preserved. The guarded run used the original 1,000/s offer and five-second timeout.")
    dip = HERE / "STRESS_370K_THROUGHPUT_DIP.md"
    if dip.is_file():
        parts += ["", "<!-- page -->"]
        parts.extend(dip.read_text().replace("# AWS stress throughput dip", "## AWS stress throughput dip", 1).splitlines())
        parts.append(f"[Aligned AWS stress evidence]({EVIDENCE.replace('/tree/', '/blob/')}/STRESS_370K_THROUGHPUT_DIP.md)")
    parts.extend(monitoring_sections())
    for case, q in query_sets.items():
        if not q:
            continue
        parts += ["", "<!-- page -->", f"## {case_label(case)} post-drain query timings on AWS",
                  "| AWS route or query | Samples | p50 / p95 / p99 ms |", "| --- | --- | --- |"]
        for group in ("http", "sql"):
            for name, values in q.get(group,{}).items():
                parts.append(f"| {group.upper()} {name.replace('_',' ')} | {values['n']} | {pctl(values)} |")
        if q.get("errors"):
            parts.append("Individual query and response errors appear in the saved measurement outputs.")
        parts.append("SQL measures psql timing on the AWS database host. HTTP includes the round trip from the Mac to the AWS ALB. "
                     "Post-drain API measurements use the associated swipe-ingest time window.")
        if case == "endurance":
            parts.append("The 20 standalone HTTP Stats probes had a p95 of 98.86 ms. At the SQL layer, skier stats, resort top 100, "
                         "visited resorts and the 60-second active count met their respective targets. The full-window active count "
                         "was 954.99 ms p95 against a 500 ms target.")
            parts.append("Combined Metrics p95 was 7.79 s from five requests. With five observations, it is also the sampled maximum. "
                         "Standalone participation had the largest analytics SQL p95 at 4.58 s. One EXPLAIN measured 4.34 s "
                         "and 7,397 temp blocks written. Independent SQL percentiles do not form a single HTTP timing trace.")
            parts.append("The first query harness used a percent-encoded UTC offset. Java 11 rejected the decoded +00:00 timestamp. "
                         "The same request with Z succeeded. The corrected harness ran read-only queries unchanged, and both attempts remain in the evidence.")
    scalability = read(HERE / "query-scalability.json", {})
    if scalability:
        parts += ["", "<!-- page -->", "## AWS active-skier query scalability",
                  "Each full-window timing uses the same exact distinct-skier query on the associated workload's "
                  "warmup and main window. Each case also measures a 60-second window after drain. "
                  "Plans are the analyzed SQL equivalent, recorded separately from the repeated timings.",
                  "| AWS case / window | Matched events | p50/p95/p99 ms | Shared hit / read | Temp read / write |",
                  "| --- | --- | --- | --- | --- |"]
        for case in scalability.values():
            for key, window_name in (("full","full"),("narrow","60 s")):
                interval = case[key]
                plan = interval["plan"]
                parts.append(f"| {case['label']} {window_name} | {interval['matchingRows']:,} | {pctl(interval['timing'])} | "
                             f"{plan['sharedHitBlocks']:,} / {plan['sharedReadBlocks']:,} | "
                             f"{plan['tempReadBlocks']:,} / {plan['tempWrittenBlocks']:,} |")
        for case in scalability.values():
            full = case["full"]
            plan = full["plan"]
            scan = ", ".join(plan["scanTypes"]).replace("swipe_events_", "")
            sorts = "with a sort node" if plan["sortNodes"] else "with no sort node in the saved plan"
            parts.append(f"{case['label']} used {scan} {sorts}. The full window was "
                         f"{full['windowSeconds']/60:.2f} minutes and the single analyzed plan ran in {plan['executionMs']:.1f} ms.")
        full_targets = [(case["label"],case["full"]["timing"]["p95Ms"]) for case in scalability.values()]
        if len(full_targets) == 3:
            status = ", ".join(f"{label} {p95:.2f} ms ({'met' if p95 < 500 else 'missed'})"
                               for label,p95 in full_targets)
            parts.append("Full-window SQL p95 against the 500 ms target was " + status + ". "
                         "The three measured 60-second windows met the target.")
        parts.append("Metrics verifies the full-window matching counts. The narrow rows show actual scan output. "
                     "All I/O counts are PostgreSQL blocks. The AWS experiments reused one database with earlier days retained. "
                     "Different matched counts, window lengths, cache states and plan choices limit this comparison to the tested windows.")
    if query_sets.get("endurance"):
        parts += ["", "<!-- page -->", "## AWS query bottlenecks and optimization trade-offs",
                  "The 60-second active count scanned 40,040 matching entries through the time/skier index and completed "
                  "at 27.75 ms SQL p95. The full endurance window scanned 1,369,400 matching rows through the skier-first index "
                  "and reached 954.99 ms p95. It missed the 500 ms target. The plan's ordered index scan removed the explicit sort "
                  "and still had to traverse the broad range. The actual scanned scope and the number of distinct-ID operations explain the different latencies.",
                  "Participation's largest plan cost was a sort feeding a distinct aggregate over 1,369,400 matching swipes. "
                  "The saved AWS plan wrote 7,397 temporary blocks and returned ten activity-date/resort groups, "
                  "compared with about 1.28 million estimated groups.",
                  "Session-level work_mem is a candidate for a later read-only experiment. More memory can reduce temporary I/O, "
                  "while concurrent sessions and multiple sort or hash operators can multiply memory consumption. "
                  "[PostgreSQL memory settings](https://www.postgresql.org/docs/17/runtime-config-resource.html)",
                  "A participation ordering index on UTC activity date, resort and skier could reduce sort work for broadly aligned windows. "
                  "Timestamp selectivity and range boundaries may favor existing indexes. Additional index maintenance increases storage, WAL and write work. "
                  "[PostgreSQL indexes](https://www.postgresql.org/docs/17/indexes-intro.html)",
                  "A rollup keyed by UTC date, resort and skier can remove raw-swipe processing for full-day participation. Arbitrary boundaries "
                  "need exact membership or raw boundary rows, and distinct counts across dates cannot be added because skiers repeat. "
                  "Synchronous maintenance adds writes and asynchronous maintenance adds read staleness.",
                  "A materialized view can make repeated dashboards quicker between refreshes. Refreshes consume database I/O, "
                  "and cached results are only current as of the last refresh. Concurrent refresh needs a qualifying unique index. "
                  "[PostgreSQL materialized view refresh](https://www.postgresql.org/docs/17/sql-refreshmaterializedview.html)",
                  "These proposals are for later review. All reported benchmark measurements used the existing schema, indexes and database settings."]
    parts += ["", "## Stats API functional validation and consistency",
              "The deterministic local integration test accepted a swipe while the Consumer was stopped. "
              "GET /server-v2/skiers/42/stats returned four committed runs and 752 total vertical. After restart "
              "and drain, the same route returned five runs and 1,025 total vertical. The test compared the entire "
              "response with the Metrics API skierStats object. Appendix A includes the actual HTTP request and JSON.",
              "The public AWS Stats check also returned five runs and 1,025 vertical for skier 42. HTTP 201 acknowledges "
              "RabbitMQ acceptance. Stats becomes current after the PostgreSQL batch transaction commits, so a Stats "
              "request immediately following a swipe can show the previous totals.",
              f"[Local deterministic test]({REPOSITORY}/blob/main/results/stage7/runs/20261201T202526Z-17b149/deterministic/live-and-recovery.json) · "
              f"[AWS Stats result]({EVIDENCE.replace('/tree/', '/blob/')}/alb-validation/skier-42-stats.json)"]
    if (HERE / "CACHE_DECISION.md").is_file():
        parts += ["", "<!-- page -->", "## Existing state and the cache decision",
                  "Consumer v3 keeps the live leaderboard, pending-event claims and exact committed-event membership in memory. "
                  "Ingest stores subscriber state and requests generation-aware recovery snapshots. PostgreSQL atomically maintains "
                  "skier_daily_totals alongside each new swipe. Stats reads these totals and calculates favorite lifts from indexed history. "
                  "The top 100 uses durable pre-aggregated totals, and visited resorts reads indexed swipe history.",
                  "AWS PostgreSQL uses 128 MiB of shared buffers and also benefits from the Linux page cache. Existing composite indexes "
                  "keep selective reads small. Query plans record hits, reads and temporary blocks. The 4 GiB effective_cache_size value "
                  "is a planning estimate.",
                  "No external application result cache was added. Skier stats, top 100 and visited resorts were well within their measured AWS targets. "
                  "The Stats API reads committed data and can lag a broker-accepted swipe during write-behind. A separate cache would need "
                  "commit-aware invalidation or versioning, a defined freshness contract, and operational policies for expiry, failover, and refill.",
                  "Repeated dashboard windows could justify bounded caching with explicit TTL or a committed watermark. "
                  "Arbitrary start and end timestamps and filters generate many distinct keys. Cache hits depend on actual repeated keys. "
                  "A future project could measure reuse and then compare caching repeat queries with durable rollups and materialized summaries. "
                  "Caching does not remove the broad scan cost for the first request for each new window."]
    parts += ["## Evidence",
              "The AWS benchmark session is 20261204T232133Z. Its evidence includes configurations, PostgreSQL and HTTP exports, "
              "query plans, RabbitMQ samples, EC2 host samples, Consumer v3 metrics, and all guarded run outcomes. "
              "A compact evidence ZIP is embedded in the combined Canvas PDF for viewers that support opening attachments.",
              f"[AWS evidence index]({EVIDENCE}) · [Local evidence index]({LOCAL_EVIDENCE})"]
    for case in ("baseline-retry","stress-retry","stress-retry-2","endurance"):
        if (HERE / case / "metrics-api-log.png").is_file():
            parts += ["", "<!-- page -->", f"## AWS Metrics API · {case_label(case)}",
                      f"![Actual HTTP 200 response excerpt from the AWS Java load client.]({case}/metrics-api-log.png)"]
    REPORT.write_text("\n".join(parts) + "\n")


def pack():
    paths = [REPORT, HERE / "final-assertions.json", HERE / "SUBMISSION_CHECKLIST.md", HERE / "DEADLINE_PLAN.md", HERE / "aws-summary.json", HERE / "aws-cli-availability.txt", HERE / "endurance-rate.json",
             HERE / "benchmark-aws.py", HERE / "analyze-aws.py", HERE / "queries-aws.py", HERE / "FINDINGS.md",
             HERE / "profiles.json", HERE / "load-test-guard.json", HERE / "post-drain-queries/summary.json",
             HERE / "TELEMETRY_INVESTIGATION.md", HERE / "guard-original-controlled.log",
             HERE / "guard-candidate-final.log", HERE / "guard-candidate-observation.log", HERE / "test-guard-freshness.py",
             HERE / "baseline/partial-integrity.json", HERE / "stress/partial-integrity.json", HERE / "guarded_client.candidate.py",
             HERE / "local-batch-comparison-verified.json", HERE / "live-aws-batch-settings.log"]
    for name in ("result.json", "target-health.json", "websocket-live-and-reconnect.json", "skier-42-stats.json",
                 "metrics.json", "ingest-post-distribution.json"):
        paths.append(HERE / "alb-validation" / name)
    for case in CASES:
        paths.extend(HERE / case / name for name in ("result.json", "verification.json", "summary.json",
                     "client-config.json", "persisted_metrics_full.json", "websocket-snapshots.json",
                     "rabbit-queues.json", "http-response-latencies.csv", "write-path.json", "guard/telemetry-observations.jsonl"))
    paths.extend(HERE.glob("*-runtime.log"))
    paths.append(HERE / "postgres-effective-settings.log")
    paths.extend((HERE / "cloudwatch").glob("*"))
    paths.append(HERE / "graphs/aws-cloudwatch-ec2.png")
    paths.extend([HERE / "telemetry-timing-summary.json", HERE / "telemetry-timing.py",
                  HERE / "MONITORING_RELIABILITY.md", HERE / "ENDURANCE_QUERY_REVIEW.md", HERE / "timestamp-parser-jdk11.log",
                  HERE / "QUERY_SCALABILITY.md", HERE / "query-scalability.json", HERE / "compare-query-scalability.py",
                  HERE / "STRESS_RERUN_INCIDENT.md", HERE / "wifi-preflight-aws.py", HERE / "CACHE_DECISION.md",
                  HERE / "STRESS_370K_THROUGHPUT_DIP.md", HERE / "stress-370k-dip.json",
                  HERE / "stress-370k-broker-queue-history.json", HERE / "analyze-stress-dip.py",
                  HERE / "stress-retry/transport-incident.json", HERE / "mac-wifi-link-timeline.json",
                  HERE / "stress-retry/incident-tomcat-responses.json", HERE / "stress-retry/incident-postgres-events.log",
                  HERE / "endurance/queries-first-attempt/summary.json", HERE / "infrastructure-layer-summary.json",
                  HERE / "ingest-recent-access.json", HERE / "analyze-layers.py", HERE / "ingest-access-counts.py",
                  HERE / "aws-batch-choice.json", HERE / "select-aws-batch.py",
                  HERE / "tuning-aws.py", HERE / "tuning-hba.py", HERE / "progressive-aws.sh",
                  HERE / "tuning-operations/restored.json", HERE / "tuning-operations/before.json"])
    paths.extend((HERE / "tuning-operations").glob("*-effective-processes.json"))
    for case in (*CASES, *(path.name for path in HERE.glob("tuning-b*") if path.is_dir())):
        paths.extend(HERE / case / name for name in ("tuning-summary.json", "result.json", "verification.json",
                     "queries/summary.json", "client-config.json", "persisted_metrics_full.json", 
                     "per-ingest-access.json", "telemetry-timing-summary.json"))
    for case in ("baseline-retry","stress-retry","stress-retry-2","endurance"):
        paths.extend((HERE / case / "queries").glob("*-plan.json"))
    paths.extend(path for case in HERE.glob("wifi-preflight-*") if case.is_dir()
                 for path in (case/"result.json",case/"reviewed-result.json",case/"wifi-events.json"))
    paths = list(dict.fromkeys(paths))
    archive = HERE / "AWS_Grader_Evidence.zip"
    with ZipFile(archive, "w", compression=ZIP_DEFLATED) as output:
        for path in paths:
            if path.is_file():
                output.write(path, path.relative_to(HERE))
    return archive


def main():
    write_report()
    archive = pack()
    create(REPORT, PDF, "AWS performance and ALB validation", None, "main")
    old = PdfReader(LOCAL)
    design = PdfReader(DESIGN)
    assert len(design.pages) == 2
    appendix_source = LOCAL_SOURCE.read_text()
    marker = "## AWS scope"
    assert appendix_source.count(marker) == 1
    before, after = appendix_source.split(marker, 1)
    previous, page_break, remaining = after.partition("<!-- page -->")
    assert page_break and "No additional cloud experiment is required" in previous
    appendix_source = (
        before + "## Measurement environment" + chr(10)*2 +
        "This appendix records the local benchmark suite. The instructor-confirmed AWS requirement "
        "and all AWS results are documented in the primary performance report." + chr(10)*2 +
        page_break + remaining
    )
    appendix_source = appendix_source.replace("# SkiTrak local performance report", "# Appendix A · Local performance evaluation", 1)
    with NamedTemporaryFile(mode="w", suffix=".md", dir=LOCAL_SOURCE.parent, encoding="utf-8") as source:
        source.write(appendix_source)
        source.flush()
        create(Path(source.name), APPENDIX, "Appendix A · Local performance", REPOSITORY, "main")
    appendix = PdfReader(APPENDIX)
    appendix_text = "\n".join(page.extract_text() for page in appendix.pages)
    assert "No additional cloud experiment is required" not in appendix_text
    assert "Batch size and timer comparison" in appendix_text
    assert "1,000 / 500" in appendix_text and "5,000 / 1,000" in appendix_text
    runs = read(HERE / "aws-summary.json", {})
    def workload_status(name):
        choices = [runs.get(name + suffix, {}).get("status") for suffix in ("", "-retry", "-retry-2")]
        if "PASS" in choices:
            return "Completed and verified on AWS"
        if any((HERE / (name+suffix) / "client-config.json").is_file() and
               not runs.get(name+suffix) for suffix in ("-retry","-retry-2")):
            return "Fresh AWS rerun in progress. Earlier attempt failed."
        if (HERE / name / "client-config.json").is_file() and choices[0] is None:
            return "AWS workload in progress or awaiting verification"
        if "FAIL" in choices:
            return "Incomplete on AWS. Failed attempt documented."
        return "No completed AWS result"
    cover = BytesIO()
    doc = SimpleDocTemplate(cover, pagesize=letter, leftMargin=48, rightMargin=48, topMargin=72)
    para = report_pdf.paragraph
    cover_content = [
        para("CS6650 Assignment 3", "title"),
        para("SkiTrak Persistence, Stats, and Analytics", "heading"),
        Spacer(1, 14),
        para("GitHub repository", "section"),
        para(f"[{REPOSITORY}]({REPOSITORY})"),
        para(f"[AWS benchmark evidence]({EVIDENCE}) · [Local benchmark evidence]({LOCAL_EVIDENCE})"),
        Spacer(1, 14),
        para("AWS submission status", "section"),
        para("The instructor confirmed the three progressive workloads must be completed in AWS. "
             "The primary report evaluates AWS. Appendix A records the earlier local performance measurements."),
    ]
    for name, label in (("baseline", "500K baseline"), ("stress", "1M stress"), ("endurance", "30-minute endurance")):
        cover_content.append(para(f"**{label}**. {workload_status(name)}"))
    cover_content.append(para(f"Evidence current as of {datetime.now(PACIFIC):%B %d, %Y at %-I:%M %p %Z}."))
    doc.build(cover_content)
    cover.seek(0)
    combined = PdfWriter()
    combined.append(PdfReader(cover), outline_item="Submission cover and AWS status")
    combined.append(design, outline_item="Database design")
    combined.append(PDF, outline_item="AWS performance evaluation")
    combined.append(appendix, outline_item="Appendix A · Local performance evaluation")
    combined.add_attachment(archive.name, archive.read_bytes())
    combined.add_metadata({"/Title": "CS6650 Assignment 3 | SkiTrak", "/Subject": "Database design, local and AWS performance"})
    with CANVAS.open("wb") as output:
        combined.write(output)
    check = PdfReader(CANVAS)
    aws_pages = len(PdfReader(PDF).pages)
    assert len(check.pages) == 1 + len(design.pages) + aws_pages + len(appendix.pages)
    assert "AWS performance evaluation" in check.pages[3].extract_text()
    assert "Appendix A" in check.pages[3+aws_pages].extract_text()
    for index in range(len(design.pages)):
        assert design.pages[index].extract_text() == check.pages[index+1].extract_text()
    assert len(old.pages) == 21, "Unexpected validated local original"
    assert sha256(check.attachments[archive.name][0]).digest() == sha256(archive.read_bytes()).digest()
    print(f"Verified the AWS-first structure, original two-page design, {len(appendix.pages)} labeled local appendix pages, and evidence attachment")


if __name__ == "__main__":
    main()
