# Assignment 3 AWS integration and performance evidence

This session uses the existing Oregon EC2 instances and the manually configured Application Load Balancer. It keeps AWS measurements distinct from the published local suite. The instructor confirmed that the 500K baseline, 1M stress test and 30-minute endurance test must be completed on AWS. The local suite and the comparable AWS tuning suite are separately documented. The original two-page design and validated local metrics are retained.

## Evidence

- [ALB validation](alb-validation/result.json) · [Target GET distribution](alb-validation/target-health.json) · [Target POST counters](alb-validation/ingest-post-distribution.json) · [Public Stats](alb-validation/skier-42-stats.json) · [Public Metrics](alb-validation/metrics.json) · [WebSocket frames](alb-validation/websocket-live-and-reconnect.json)
- [ALB smoke client](alb-validation/1k/client.log) · [Exact payload/aggregate SQL checks](alb-validation/1k) · [Preserved first adapter attempt](alb-validation-first-attempt.log)
- [Paced profile definitions](profiles.json) · [Initial time estimate and exact planned settings](initial-benchmark-plan.txt) · [Queue guard configuration](load-test-guard.json) · [AWS runner](benchmark-aws.py) · [Combined run log](benchmark-aws.log)
- [AWS host/database deployment](../../aws-deployment/20261204T224450Z/DEPLOYMENT_REPORT.md) · [Consumer settings](processing-runtime.log) · [PostgreSQL settings and samples](postgres-runtime.log) · [Ingest 1](ingest1-runtime.log) · [Ingest 2](ingest2-runtime.log)
- [CloudWatch analysis](cloudwatch/credit-summary.md) · [Normalized metrics](cloudwatch/credit-samples-normalized.csv)
- [Guard failure and controlled tests](TELEMETRY_INVESTIGATION.md) · [Corrected stress interruption](STRESS_RERUN_INCIDENT.md) · [Third stress 370K rate dip](STRESS_370K_THROUGHPUT_DIP.md) · [Stationary Wi-Fi preflight](wifi-preflight-013250/reviewed-result.json) · [Monitoring limitations](MONITORING_RELIABILITY.md)
- [AWS report source](PERFORMANCE_REPORT.md) · [Metrics derivation and charts](analyze-aws.py) · [Post-drain SQL and HTTP query harness](queries-aws.py) · [Query scalability](QUERY_SCALABILITY.md) · [Five batch profiles](TUNING_METHODOLOGY.md) · [Canvas submission checklist](SUBMISSION_CHECKLIST.md) · [Report generator](render-aws-report.py)

## Reproduce

Use the JDK 11 LoadClient already built by the Maven reactor. The small check imports the existing integration suite and uses local SSH forwards for authenticated RabbitMQ management and private per-target counters. The public ALB handles all of its client HTTP and WebSocket traffic. Run the adapter only after confirming that it points to the intended A3 stack and the test day IDs are unused. It halts before writing on a day that already has data.

The full runner reuses the existing profile JSON, JDK 11 LoadClient, broker-local one-second queue sampler expression, guarded client, and expected CSV payload calculations. The port forwards are local-only and use the protected broker credential via a file path. For a new run, copy the session adapters, profiles, and guard settings into a new directory at the same depth and select unused day IDs. Do not re-run the recorded day IDs or remove old records to make them available.

```bash
A3_BROKER_PASSWORD_FILE=/protected/broker-password python3 -u alb-validation.py
A3_BROKER_PASSWORD_FILE=/protected/broker-password python3 -u benchmark-aws.py --cases stress --stress-retry --stress-retry-number 2
python3 -u queries-aws.py --case stress-retry-2
python3 -u tuning-aws.py --preflight
A3_BROKER_PASSWORD_FILE=/protected/broker-password python3 -u tuning-aws.py
python3 telemetry-timing.py
python3 -u ingest-access-counts.py --all
python3 analyze-aws.py
python3 analyze-layers.py
python3 select-aws-batch.py
python3 compare-query-scalability.py
python3 cloudwatch-credit-summary.py --plot path/to/cloudwatch-exports/*.csv
python3 analyze-stress-dip.py
python3 write-findings.py
python3 render-aws-report.py
```

These commands record the actual third stress and tuning sequence. To reproduce later, update the runner's pinned session label and approved target identifiers, use a fresh evidence directory and unused day IDs and scratch names, and save the resulting settings with the run. Read the [tuning protocol](TUNING_METHODOLOGY.md) before enabling switchovers. Generation, effective process configuration, and queue drainage are verified before each workload. The scripts use the existing AWS infrastructure. The report generation steps consume the saved evidence and can run independently of the AWS services.

Each case directory records the client configuration and logs, GC log, raw compressed HTTP and PostgreSQL payload files, database totals, exact hash comparisons, final RabbitMQ queue state, Consumer v3 metrics, PostgreSQL counters, RabbitMQ container use, and four Linux host sample streams. Raw files can be large. The combined Canvas PDF includes the report and a compact evidence attachment. Retain the original files separately for deeper verification and publish only the approved subset.
