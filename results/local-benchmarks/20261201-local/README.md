# Local Assignment 3 benchmark session

This directory contains report workloads on real PostgreSQL and RabbitMQ, with a local NGINX edge and two Tomcat ingest services. The session identifier follows Pacific time. Per-run JSON and process logs retain UTC timestamps, which crossed midnight during the Pacific evening.

- [Methodology and selection rule](methodology.md)
- [Original tuning attempt](tuning.log)
- [Tuning rerun](tuning-rerun.log)
- [Progressive run launcher](progressive.log)
- [Host and JDK inventory](host-environment.log)
- [Reproduction commands](../../../load-tests/README.md#reproduce-the-report-quality-local-benchmark)

Each run has its configuration, artifacts and container image IDs, client records, sorted database export, independent aggregate and WebSocket checks, PostgreSQL and broker samples, service logs, and the final status. Use the result status and run phase when comparing data. The existing A2, Stage 7, and any future AWS measurements belong in separate directories.

The first tuning attempt aborted when the preflight expected the lazily declared DLQ to exist, marked the queue samples invalid, and allowed the sender to start anyway. The CSV captured 2,308 completed HTTP 201 responses. All 2,308 payloads appear in the 2,315 persisted rows, and seven more durable rows lack captured client outcomes. The termination report leaves the seven outcomes unclassified. This run is excluded from performance comparisons. The corrected sampler records DLQ existence separately and the guard requires a valid sample before launching the sender. [Partial attempt evidence](tuning-b100-f100-000955-726f/)

The nominal main-phase targets are 600/s (tuning and baseline), 1,000/s (stress), and 1,300/s (additional rate probe). The endurance pace is selected from demonstrated rates. The unmodified A3 application settings hold all retry, transaction, admission, ACK, and ownership settings constant across performance experiments. A separate report screenshot and render step runs after measurement.

## Measured results

All five complete 100K trials passed. The local selection was mixed batches of 100 events with a 100 ms timer. At 600/s, all five profiles were timer-triggered. The selected trial averaged 61.3 actual events per batch and 50.5 ms of buffer wait, with 599.8 commits/s. The 500/100 trial was effectively tied. The 5,000/1,000 trial reached 606 events in its largest sampled batch.

| Workload | Persisted | Main phase | Unique commits/s | Combined sampled queue peak |
| --- | ---: | ---: | ---: | ---: |
| 500K baseline | 500,000 | 13 min | 600.1 | 71 |
| 1M stress | 1,000,000 | 16.14 min | 999.6 | 125 |
| Capacity probe | 162,000 | 100 s | 1,300.2 | 116 |
| Endurance at 1,040/s | 1,904,000 | 30 min | 1,040.0 | 130 |

All successful workloads reconciled payload hashes, daily totals and final top tens on both ingest hosts. The ten resort queues drained. There were no observed dead letters, consumer write retries, sampled Hikari waiters or PostgreSQL lock waiters in the progressive main phases. All four core query latency targets passed locally, and the largest run's full-window analytics made the combined Metrics API slower. [Performance report](PERFORMANCE_REPORT.md) · [Bottleneck investigation](investigation.md) · [Batch choice](batch-choice.json) · [Endurance choice](endurance-choice.json) · [Machine-readable summaries](summaries.json)

The JDK 11 build rerun passed 142 Maven tests and all four standalone client assertions. Twenty service-gated Maven tests were skipped in that default verify run. Previous service-gated regression evidence lives under Stage 7 and the local benchmarks use real PostgreSQL and RabbitMQ. The first offline Maven invocation failed because the JVM could not self-attach Mockito's agent. Supplying the cached Byte Buddy agent at JVM startup fixed it without changing project code. All 53 original A2 consumer files matched the A2 copy byte for byte. [Initial regression](jdk11-verify.log) · [Passing regression](jdk11-verify-with-agent.log) · [Client assertions](jdk11-client-assertions.log) · [A2 comparison](a2-comparison.json)

The prepared design and performance PDFs are ready for review. The design occupies two pages. Actual client response screenshots appear in the report, and each workload directory has its full JSON. [PDF for Canvas](../../../output/pdf/CS6650_Assignment_3.pdf) · [Database design PDF](../../../output/pdf/A3_Database_Design.pdf) · [Performance report PDF](../../../output/pdf/A3_Local_Performance_Report.pdf) · [Submission checklist](SUBMISSION_CHECKLIST.md)

No AWS resources were accessed. Both provided copies of the A3 brief specify no AWS benchmark requirement. The earlier A2 requirements explicitly named EC2 and an ALB.

The archived WAR, Consumer v3 JAR, and client class archive reproduce the exact mounted binaries. The final check rehashed both compressed payload exports for every successful run and verified the submissions' PDF page counts. [Archived checksums](build-artifacts.sha256) · [Final evidence checks](final-evidence-check.log)

The GitHub source repository includes benchmark summaries, figures, reports, screenshots, SQL plans and execution logs. The exact per-swipe CSV exports and archived build binaries are kept in the original local evidence directory. Re-run the linked benchmark commands to regenerate these files from the source checkout.
