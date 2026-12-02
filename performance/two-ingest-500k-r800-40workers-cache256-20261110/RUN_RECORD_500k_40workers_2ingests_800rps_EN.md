# Two Ingests: 500K Swipes at 800/s, 40 Consumer Workers

**Result: PASS for the configured rate-controlled workload.** Every sampled resort queue stayed below 1,000, mean consumer lag was 58.612 ms, all 500,000 unique events were aggregated, and no new dead letters appeared. Maximum lag is recorded separately and is not the acceptance gate.

## Configuration and scope

- Run: `two-ingest-500k-r800-40workers-cache256-20261110`; traffic start 2026-11-10T12:11:50.823165-08:00; persistence verification 2026-11-10T12:22:38.729307-08:00, America/Los_Angeles.
- 500,000 swipes: 32,000 warmup with 64 client threads, then 468,000 main with 512 threads.
- Global input limit: 800 swipes/s across both ingests. Actual main offered rate 797.160/s; overall HTTP throughput 793.140/s.
- Client → ALB → ingest-1 and ingest-2 → ten resort queues → one processing host → RabbitMQ broadcast backplane → subscribers connected to ingest hosts.
- 40 configured consumer workers; ten ordered resort subscriptions feed a single SQLite writer. Worker count does not equal database writer count.
- SQLite cache: 256 MiB (SQLITE_CACHE_KIB=262144).
- Prefetch 50; DB batch size 50 / wait 5 ms; ACK batch 25 / flush 5 ms; ingest channel pool 32. SQLite FULL durability retained.
- Existing database and dead letters retained; pre-run database backup saved. Services were checked before/after, with code and tuning unchanged during traffic.
- Direct queue monitoring every second; first observed per-resort Ready + Unacked >1,000 stops the producer. No trigger occurred.
- This rate-controlled run does not establish unlimited capacity or complete the four-ingest/1M test matrix.

## Client output

| Metric | Result |
|---|---:|
| Recorded requests | 500,000 |
| Final statuses | {'201': 500000} |
| HTTP runtime, excluding subscription startup and drain | 630.40 seconds |
| HTTP mean / P95 / P99 | 62.485 / 111.119 / 203.234 ms |
| Logged retry triggers | 4 |
| Intermediate HTTP retry statuses | {'502': 4} |
| Duplicate deliveries skipped | 0 |

[Unedited client output](/Users/lincai/Desktop/CS6650/Assignment2/performance/two-ingest-500k-r800-40workers-cache256-20261110/client-output_500k_40workers_2ingests_800rps.log); [per-request CSV](/Users/lincai/Desktop/CS6650/Assignment2/performance/two-ingest-500k-r800-40workers-cache256-20261110/swipe_metrics_full.csv). Client output SHA-256: `8e76eb1218eb37e17e31fa430ae95d5e9b855314fcec77e2b3ca38433ae3a40b`.

![Queue depth and cumulative average lag](/Users/lincai/Desktop/CS6650/Assignment2/performance/two-ingest-500k-r800-40workers-cache256-20261110/queue-and-average-lag.png)

## Queue depth and rates

Depth is Ready + Unacked. One-second samples cover all HTTP traffic; maximum observed sample gap 1.013 seconds. Sampling does not establish an unsampled instantaneous maximum. Means use a time-weighted zero-order hold through persistence verification, including drain.

| Resort | Sampled peak | Time-weighted mean |
|---|---:|---:|
| resort.1 | 171 | 5.466 |
| resort.2 | 181 | 5.775 |
| resort.3 | 157 | 5.333 |
| resort.4 | 177 | 5.690 |
| resort.5 | 154 | 5.331 |
| resort.6 | 170 | 5.608 |
| resort.7 | 179 | 5.476 |
| resort.8 | 179 | 5.636 |
| resort.9 | 174 | 5.562 |
| resort.10 | 205 | 5.549 |

Aggregate queue peak 1,714; mean 55.426. The 1,000 limit applies separately to each resort, not the aggregate. Final resort queues and pending outbox are all zero.

RabbitMQ management rate estimates below are summed across resorts; their approximately five-second windows differ from the direct depth sampling.

| Broker rate | Weighted mean messages/s | Sampled peak messages/s |
|---|---:|---:|
| producerRate | 776.739 | 871.600 |
| consumerAckRate | 776.741 | 1017.000 |
| deliveryRate | 776.740 | 923.000 |

## Consumer lag and event completeness

| Metric | Result |
|---|---:|
| Mean consumer lag | **58.612 ms** |
| P95 / P99 histogram upper bounds | 321 / 1269 ms |
| Maximum consumer lag, reference | 2738 ms |
| Lag / histogram samples | 500,000 / 500,000 |
| Database unique events | 5,886,973 → 6,386,973 |
| Event IDs independently matched to database | 500,000 / 500,000 |
| New dead letters | 0 |

Consumer lag measures ingest event creation to the start of the event's SQL, counted after successful commit for fresh IDs. It includes queueing and writer waiting; subsequent commit, ACK and WebSocket transmission are outside this metric.

| Stage | Samples | Mean ms | Maximum ms | Invalid |
|---|---:|---:|---:|---:|
| source-to-receive | 500,000 | 20.967 | 2247.469 | 0 |
| receive-to-sql | 500,000 | 38.144 | 2737.966 | 0 |

Source-to-receive uses cross-host wall clocks and ends at the application delivery callback. Receive-to-SQL uses a monotonic clock and includes scheduling, parsing, batch and writer waiting. Missing receipt samples: 0. Stage maxima can belong to different events and must not be added. Legacy lag truncates to integer milliseconds; split stages retain submillisecond precision.

## Routing and real leaderboard evidence

Thirty-two independent cookie-free ALB health connections observed both ingest-1 and ingest-2, 16 each. Actual backend access logs show the swipe distribution below. AWS target configuration and native CloudWatch metrics were not exported through an authenticated API.

| Host | Swipe POST attempts | Status counts |
|---|---:|---|
| ingest-1 | 249,999 | {'201': 249999} |
| ingest-2 | 250,001 | {'201': 250001} |
| ingest-4 | 0 | {} |
| ingest-3 | 0 | {} |

Attempts include retries and can exceed unique event count. Ingest-3 and ingest-4 remained running but received no swipe POSTs for this test.

- Database standings changes: 133; subscriber update frames: 133; distinct versions: 133; counts match: True.
- Invalid payloads: 0; duplicate/older versions: 0.
- Post-load read-only WebSocket subscriptions received actual snapshots for all ten resorts. Each version and top-10 skier/vertical value matched an independent SQL query. Recorded connection owners: ['ingest@ip-172-31-33-9.us-west-2.compute.internal', 'ingest@ip-172-31-42-103.us-west-2.compute.internal'].
- Raw frames and expected database standings are retained. These checks created no additional swipes. Previous-run screenshots are not relabeled as this run.

## System output

| Host | Mean CPU busy | Mean I/O wait | Peak process RSS MiB | RX / TX MiB |
|---|---:|---:|---:|---:|
| ingest-1 | 6.81% | 0.03% | 217.1 | 151.2 / 173.3 |
| rabbitmq | 39.47% | 0.04% | 177.7 | 239.8 / 274.2 |
| consumer | 23.13% | 19.08% | 379.3 | 212.1 / 41.1 |
| ingest-2 | 10.36% | 0.03% | 209.2 | 151.2 / 173.3 |
| ingest-4 | 0.25% | 0.02% | 128.1 | 0.2 / 0.9 |
| ingest-3 | 0.26% | 0.02% | 129.5 | 0.2 / 0.9 |

Host summaries include setup and drain; exact per-host windows are retained. Processing NVMe limit-counter increases: volume IOPS 58.575917 s; volume throughput 0.845235 s; instance IOPS 0.000000 s; instance throughput 0.000000 s. These cumulative counters do not attribute individual lag spikes.

## User-provided console screenshots

Original PNGs were copied byte-for-byte from the temporary capture locations and retained permanently. Capture timestamps use America/Los_Angeles; source paths and SHA-256 checksums are recorded in screenshots/manifest.json. This run sent traffic from 12:11:50 to approximately 12:22, with persistence verified at 12:22:38 on November 10, 2026.

### RabbitMQ resort.1 — 12:29:07

The last-ten-minute window shows the end of the workload and the following idle period, approximately 12:19–12:29. At capture, Ready=0, Unacked=0, Total=0; publish/delivery/ACK rates were 0/s. This documents the drained queue after the test. It covers only resort.1 and part of the run; full-run peaks across all ten resorts come from the retained direct samples. The screenshot's visible peak is not substituted for the full-run resort.1 peak of 171 or the largest per-resort peak of 205.

![RabbitMQ resort.1 original screenshot](/Users/lincai/Desktop/CS6650/Assignment2/performance/two-ingest-500k-r800-40workers-cache256-20261110/screenshots/rabbitmq-resort1-20261110-122907.png)

### ALB CloudWatch — 12:30:45

The screenshot is labeled RequestCountPerTarget, shows a local-time window of approximately 11:30–12:24, and includes time outside this run. Its statistic and period are not visible and its plotted values are 0–0.5. It is retained as the user-provided console image; those values are not interpreted as numerical request counts, healthy target count, or per-host request shares.

Actual swipe distribution is established independently by retained backend access logs: ingest-1 handled 249,999 successful POSTs and ingest-2 handled 250,001, approximately 50% each; the other two ingests handled zero test swipe POSTs.

![ALB CloudWatch original screenshot](/Users/lincai/Desktop/CS6650/Assignment2/performance/two-ingest-500k-r800-40workers-cache256-20261110/screenshots/alb-cloudwatch-20261110-123045.png)

## Evidence retained

Machine-readable metrics, all request rows/event IDs, queue depth/rate CSVs, stage metrics, CPU/memory/network/disk samples, service journals, time synchronization output, RabbitMQ state, backend access logs, per-ID verification, and received WebSocket frames are stored beside this report and in the hashed evidence archive. The user-provided RabbitMQ and ALB screenshots are retained in screenshots/ with original-file checksums and the interpretation limits described above.
