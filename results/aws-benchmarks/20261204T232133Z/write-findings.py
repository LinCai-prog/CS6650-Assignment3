"""Build the AWS findings and Canvas checklist from verified case summaries."""
import json
from pathlib import Path
import sys

HERE = Path(__file__).resolve().parent
ROOT = HERE.parents[2]
CASES = ("baseline", "stress", "rate-check", "endurance", "stress-retry", "stress-retry-2", "baseline-retry")
LOCAL = "../../../output/pdf/CS6650_Assignment_3.pdf"
COMBINED = "../../../output/pdf/CS6650_Assignment_3_AWS.pdf"
AWSONLY = "../../../output/pdf/A3_AWS_Performance_Report.pdf"


def get(path, default):
    return json.loads(path.read_text()) if path.is_file() else default


def fmt(value, digits=1):
    return f"{value:,.{digits}f}" if value is not None else "unavailable"


def findings(results):
    complete = {name: row for name,row in results.items() if row["status"] == "PASS"}
    qualified = [row for row in complete.values() if row.get("writePath", {}).get("meanSustainedMainCommitsPerSecond")]
    output = []
    if qualified:
        fastest = max(qualified, key=lambda row: row["writePath"]["meanSustainedMainCommitsPerSecond"])
        rate = fastest["writePath"]["meanSustainedMainCommitsPerSecond"]
        name = fastest["workload"].title()
        output.append(f"The highest demonstrated AWS commit rate was {fmt(rate)} unique swipes/s in the {name} case. "
                      "The offered rates were bounded by the planned profiles, so the results do not determine the system's maximum capacity.")
    baseline = complete.get("baseline-retry", complete.get("baseline"))
    stress = complete.get("stress-retry-2", complete.get("stress-retry", complete.get("stress")))
    if baseline and stress:
        lo, hi = baseline, stress
        low = lo["latencies"]["MAIN/201"]["p95Ms"]
        high = hi["latencies"]["MAIN/201"]["p95Ms"]
        low_tx = lo["writePath"]["transactionLatencyUpperMs"]["p95UpperMs"]
        high_tx = hi["writePath"]["transactionLatencyUpperMs"]["p95UpperMs"]
        q1, q2 = (value["writePath"]["peakResortQueueDepth"] for value in (lo,hi))
        output.append(f"From baseline to stress, POST p95 moved from {fmt(low)} to {fmt(high)} ms. JDBC transaction p95 "
                      f"upper bounds were {fmt(low_tx)} and {fmt(high_tx)} ms. Peak single-resort queue depth moved from "
                      f"{q1} to {q2} messages. The measurements separate client response time from database transaction latency.")
    targets = [row for row in complete.values() if row.get("ec2Linux",{}).get("db")]
    if targets:
        heaviest = (stress or complete.get("endurance") or targets[-1])
        hosts = heaviest["ec2Linux"]
        name = max(hosts, key=lambda role: hosts[role].get("meanCpuBusyPct",0))
        host = hosts[name]
        db = hosts["db"]
        p = heaviest["writePath"]
        output.append(f"In the {heaviest['workload']} case, {name} was the busiest sampled Linux guest at "
                      f"{fmt(host['meanCpuBusyPct'])}% mean CPU. The database guest averaged {fmt(db['meanCpuBusyPct'])}% "
                      f"CPU and {fmt(db['meanIoWaitPct'])}% iowait. The write pool peaked at {p['peakPoolWaiters']} waiters. "
                      "These samples help locate pressure, but do not establish a CPU ceiling or attribute steal time to credit exhaustion.")
        blocks = db.get("guestBlockDevices",{})
        if blocks:
            output.append(f"The database guest block-device counters averaged {fmt(blocks['readMiBPerSecond'],2)} MiB/s reads and "
                          f"{fmt(blocks['writeMiBPerSecond'],2)} MiB/s writes in that case. The PostgreSQL I/O counters are "
                          "reported separately from guest device I/O.")
    if "endurance" in complete:
        run=complete["endurance"]
        process=run["ec2Linux"]["processing"]
        first=process.get("serviceFirstDecileMiB")
        last=process.get("serviceLastDecileMiB")
        output.append(f"In endurance, Consumer v3 service memory went from {fmt(first,0)} MiB in the first-decile median "
                      f"to {fmt(last,0)} MiB in the last-decile median. The same process retained exact committed event IDs from prior cases. "
                      "The sampled growth does not establish a memory leak or a long-term upper bound.")
        output.append(f"Processing retained at least {fmt(process.get('minRootFreeGiB'),2)} GiB of root filesystem free space. "
                      f"The database retained at least {fmt(run['ec2Linux']['db'].get('minRootFreeGiB'),2)} GiB. "
                      f"The consumer ended with {run['writePath']['unresolvedAtEnd']} unresolved events.")
    for name in ("baseline", "stress"):
        failed = results.get(name, {})
        proof = get(HERE / name / "partial-integrity.json", {})
        if failed.get("status") == "FAIL" and proof:
            output.append(f"The first {name} stopped on the original five-second stale-telemetry guard. Broker samples stayed "
                          f"about one second apart at their source, with a {failed['writePath']['peakResortQueueDepth']}-message "
                          f"maximum resort depth. PostgreSQL contained exactly {proof['matched']:,} matching recorded HTTP 201 "
                          f"payloads and {proof['databaseOnly']} further committed event IDs at shutdown. The "
                          f"{name} did not reach the required volume and the interrupted CSV cannot verify the remaining in-flight responses.")
    if not qualified:
        output.append("The currently saved evidence contains no completed AWS performance case.")
    (HERE / "FINDINGS.md").write_text("\n\n".join(output)+"\n")


def checklist(results):
    validation=get(HERE/"alb-validation/result.json",{})
    primary = ("baseline-retry", "stress-retry-2", "endurance")
    queries = [case for case in primary if get(HERE/case/"queries/summary.json", {})]
    screenshots = [case for case in primary if (HERE/case/"metrics-api-log.png").is_file()]
    tuning = get(HERE/"aws-batch-choice.json", {})
    restored = get(HERE/"tuning-operations/restored.json", {}).get("status") == "PASS"
    csv_credit=(HERE/"cloudwatch"/"credit-summary.md").is_file()
    if validation.get("status") == "PASS":
        functional="PASS. Both targets served client POSTs. Stats, Metrics, WebSocket live update and reconnect, 1K persistence, replay, top tens and drainage all passed."
    else:
        functional="UNVERIFIED from the saved ALB validation."
    rows=[
        "# Assignment 3 submission checklist",
        "",
        "## Canvas upload",
        "",
        f"- [ ] Upload the [combined Canvas PDF]({COMBINED}). It contains the two-page design, primary AWS report and labeled local appendix.",
        f"- [x] The [two-page database design](../../../output/pdf/A3_Database_Design.pdf), [AWS report]({AWSONLY}) and original [local submission]({LOCAL}) are also available separately.",
        "- [ ] Confirm the grader can open the [GitHub repository](https://github.com/LinCai-prog/CS6650-Assignment3). The original PDF already links to the repository. The combined PDF includes a compact AWS evidence attachment.",
        "",
        "## Rubric check",
        "",
        "| Area | Evidence |",
        "| --- | --- |",
        "| Database implementation (10) | PostgreSQL schema, composite indexes, idempotent atomic upserts, bounded retry, write-behind, circuit breaker, and recovery. See the saved [database validation](../../database-validation/DATABASE_VALIDATION_REPORT.md). |",
        "| Database design (5) | Two-page design includes storage choice, schema, indexing, committed Stats consistency, scale, backup, and recovery. |",
        "| Stats and Metrics APIs (5) | " + functional + " [ALB validation](alb-validation/result.json) · [Stage 7](../../stage7/runs/20261201T202526Z-17b149/deterministic/live-and-recovery.json) |",
        "| Performance (15) | The instructor requires the 500K baseline, 1M stress, and 30-minute endurance on AWS. The comparative tuning and resource evidence appears in the AWS report. [Local checklist](../../local-benchmarks/20261201-local/SUBMISSION_CHECKLIST.md) |",
        "| Reproduction | [Batch profiles](profiles.json), [guard](load-test-guard.json), [consumer/thread pool and breaker](processing-runtime.log), [PostgreSQL configuration](postgres-effective-settings.log) and [load/client configuration](initial-benchmark-plan.txt). |",
        "| Build and regression evidence | [Deployed JDK 11 build](../../aws-deployment/20261204T224450Z/jdk11-build.log), [local JDK 11 verification](../../local-benchmarks/20261201-local/jdk11-verify-with-agent.log) and [queue guard regression](guard-candidate-final.log). Integration profiles documented as skipped in the local reactor log have separate stage evidence. |",
        "| AI usage (5) | [Reflection](../../../AI_USAGE.md) and [transcript](../../../transcripts/README.md). |",
        "",
        "## AWS evidence",
        "",
    ]
    for name in CASES:
        result=results.get(name,{})
        label=result.get("status","PENDING")
        path=HERE/name/"result.json"
        evidence=f" [Result]({name}/result.json)" if path.is_file() else ""
        rows.append(f"- {name.title()} **{label}**.{evidence}")
    rows += [
        f"- Five AWS tuning profiles **{'RECORDED' if len(tuning.get('profiles', [])) == 5 else 'PENDING'}**." + (
            " [AWS comparison and selection](aws-batch-choice.json)" if tuning else " [Methodology](TUNING_METHODOLOGY.md)"),
        f"- Original deployment settings after tuning **{'RESTORED' if restored else 'UNVERIFIED'}**." + (
            " [Verification](tuning-operations/restored.json)" if restored else ""),
        "- AWS post-drain timings " + (" · ".join(f"[{case}]({case}/queries/summary.json)" for case in queries) or "**UNVERIFIED**") + ".",
        "- AWS Metrics API screenshots " + (" · ".join(f"[{case}]({case}/metrics-api-log.png)" for case in screenshots) or "**UNVERIFIED**") + ".",
        "- Review the [full-window active-skier target miss and query plans](QUERY_SCALABILITY.md) and the [monitoring limitations](MONITORING_RELIABILITY.md).",
        f"- T3 CloudWatch credit measurements **{'RECORDED' if csv_credit else 'UNVERIFIED'}**." + (
             " [Credit summary](cloudwatch/credit-summary.md)" if csv_credit else
             " Linux guest CPU, I/O, memory, and steal samples were collected independently. Credit balance, mode, and charges require Console evidence."),
        "- [Final integrity, backlog, guard and restoration assertions](final-assertions.json)",
        "- [Raw AWS evidence index](README.md) · [AWS benchmark settings](initial-benchmark-plan.txt) · [Compact evidence archive](AWS_Grader_Evidence.zip)",
        "",
        "The AWS and local tuning results use the same five pacing profiles and remain separately labeled. [Tuning protocol](TUNING_METHODOLOGY.md)",
    ]
    (HERE/"SUBMISSION_CHECKLIST.md").write_text("\n".join(rows)+"\n")


def main():
    results=get(HERE/"aws-summary.json",{})
    findings(results)
    checklist(results)


if __name__ == "__main__":
    main()
